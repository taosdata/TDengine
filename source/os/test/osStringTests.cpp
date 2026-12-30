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
#include <cstring>
#include <iostream>
#include <thread>

#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wwrite-strings"
#pragma GCC diagnostic ignored "-Wunused-function"
#pragma GCC diagnostic ignored "-Wunused-variable"
#pragma GCC diagnostic ignored "-Wsign-compare"
#pragma GCC diagnostic ignored "-Wsign-compare"
#pragma GCC diagnostic ignored "-Wformat"
#pragma GCC diagnostic ignored "-Wint-to-pointer-cast"
#pragma GCC diagnostic ignored "-Wpointer-arith"

#include "os.h"
#include "tconv.h"
#include "tlog.h"

TEST(osStringTests, zeroCharacterOffsetDoesNotRequireConversion) {
  int32_t bytes = -1;
  ASSERT_EQ(0, taosMbsCharOffset("", 0, 0, nullptr, &bytes));
  EXPECT_EQ(0, bytes);
  bytes = -1;
  ASSERT_EQ(0, taosMbsCharOffset("x", 1, 0, nullptr, &bytes));
  EXPECT_EQ(0, bytes);
  EXPECT_EQ(TSDB_CODE_CHARSET_CONVERT_ERROR, taosMbsCharOffset("", 0, 1, nullptr, &bytes));
}

#ifdef WINDOWS
TEST(osStringTests, strsepNormalInput) {
  char       str[] = "This is a test string.";
  char*      ptr = str;
  char*      tok = NULL;
  const char delim[] = " ";

  while ((tok = strsep(&ptr, delim)) != NULL) {
    printf("%s\n", tok);
  }
  EXPECT_STREQ(tok, nullptr);
  EXPECT_EQ(ptr, nullptr);
}

TEST(osStringTests, strsepEmptyInput) {
  char*      str = "";
  char*      ptr = str;
  char*      tok = NULL;
  const char delim[] = " ";

  while ((tok = strsep(&ptr, delim)) != NULL) {
    printf("%s\n", tok);
  }

  EXPECT_STREQ(tok, nullptr);
  EXPECT_EQ(ptr, nullptr);
}

TEST(osStringTests, strsepNullInput) {
  char*      str = NULL;
  char*      ptr = str;
  char*      tok = NULL;
  const char delim[] = " ";

  while ((tok = strsep(&ptr, delim)) != NULL) {
    printf("%s\n", tok);
  }

  EXPECT_STREQ(tok, nullptr);
  EXPECT_EQ(ptr, nullptr);
}

TEST(osStringTests, strndupNormalInput) {
  const char s[] = "This is a test string.";
  int        size = strlen(s) + 1;
  char*      s2 = taosStrndup(s, size);

  EXPECT_STREQ(s, s2);

  free(s2);
}
#endif

TEST(osStringTests, osUcs4Tests1) {
  TdUcs4 f1_ucs4[] = {0x0048, 0x0065, 0x006C, 0x006C, 0x006F, 0x0000};
  TdUcs4 f2_ucs4[] = {0x0048, 0x0065, 0x006C, 0x006C, 0x006F, 0x0000};

  EXPECT_EQ(taosUcs4Compare(f1_ucs4, f2_ucs4, sizeof(f1_ucs4)), 0);

  TdUcs4 f3_ucs4[] = {0x0048, 0x0065, 0x006C, 0x006C, 0x006F, 0x0020, 0x0077,
                      0x006F, 0x0072, 0x006C, 0x0064, 0x0021, 0x0000};
  TdUcs4 f4_ucs4[] = {0x0048, 0x0065, 0x006C, 0x006C, 0x006F, 0x0000};

  EXPECT_GT(taosUcs4Compare(f3_ucs4, f4_ucs4, sizeof(f3_ucs4)), 0);

  TdUcs4 f5_ucs4[] = {0x0048, 0x0065, 0x006C, 0x006C, 0x006F, 0x0000};
  TdUcs4 f6_ucs4[] = {0x0048, 0x0065, 0x006C, 0x006C, 0x006F, 0x0020, 0x0077,
                      0x006F, 0x0072, 0x006C, 0x0064, 0x0021, 0x0000};

  EXPECT_LT(taosUcs4Compare(f5_ucs4, f6_ucs4, sizeof(f5_ucs4)), 0);
}

TEST(osStringTests, osUcs4lenTests2) {
  TdUcs4 ucs4_1[] = {'H', 'e', 'l', 'l', 'o', '\0'};
  EXPECT_EQ(taosUcs4len(ucs4_1), 5);

  TdUcs4 ucs4_2[] = {'\0'};
  EXPECT_EQ(taosUcs4len(ucs4_2), 0);

  TdUcs4 ucs4_3[] = {'C', 'h', 'i', 'n', 'a', 0x4E2D, 0x6587, '\0'};
  EXPECT_EQ(taosUcs4len(ucs4_3), 7);
}

TEST(osStringTests, ostsnprintfTests) {
  char    buffer[50] = {0};
  int64_t ret;

  ret = tsnprintf(buffer, sizeof(buffer), "Hello, %s!", "World");
  EXPECT_EQ(ret, 13);
  EXPECT_STREQ(buffer, "Hello, World!");

  memset(buffer, 0, sizeof(buffer));
  ret = tsnprintf(buffer, 10, "Hello, %s!", "World");
  EXPECT_EQ(ret, 9);
  EXPECT_EQ(strncmp(buffer, "Hello, Wo", 9), 0);

  memset(buffer, 0, sizeof(buffer));
  ret = tsnprintf(buffer, 10, "Hello%s", "World");
  EXPECT_EQ(ret, 9);
  EXPECT_EQ(strncmp(buffer, "HelloWorl", 9), 0);

  memset(buffer, 0, sizeof(buffer));
  ret = tsnprintf(buffer, 0, "Hello, %s!", "World");
  EXPECT_EQ(ret, 0);

  memset(buffer, 0, sizeof(buffer));
  ret = tsnprintf(buffer, SIZE_MAX + 1, "Hello, %s!", "World");
  EXPECT_EQ(ret, 0);

  memset(buffer, 0, sizeof(buffer));
  ret = tsnprintf(buffer, sizeof(buffer), "");
  EXPECT_EQ(ret, 0);
  EXPECT_STREQ(buffer, "");

  memset(buffer, 0, sizeof(buffer));
  ret = tsnprintf(buffer, sizeof(buffer), "Number: %d", 42);
  EXPECT_EQ(ret, 10);
  EXPECT_STREQ(buffer, "Number: 42");

  memset(buffer, 0, sizeof(buffer));
  ret = tsnprintf(buffer, sizeof(buffer), "Float: %.2f", 3.14);
  EXPECT_EQ(ret, 11);
  EXPECT_STREQ(buffer, "Float: 3.14");
}
TEST(osStringTests, osStr2Int64) {
  int64_t val;
  int32_t result;

  // 测试空指针输入
  result = taosStr2int64(NULL, &val);
  TD_ALWAYS_ASSERT(result == TSDB_CODE_INVALID_PARA);

  result = taosStr2int64("123", NULL);
  ASSERT_NE(result, 0);

  // 测试无效输入
  result = taosStr2int64("abc", &val);
  ASSERT_NE(result, 0);

  result = taosStr2int64("", &val);
  ASSERT_NE(result, 0);

  char large_num[50];
  snprintf(large_num, sizeof(large_num), "%lld", LLONG_MAX);
  result = taosStr2int64(large_num, &val);
  TD_ALWAYS_ASSERT(result == 0);
  TD_ALWAYS_ASSERT(val == LLONG_MAX);

  snprintf(large_num, sizeof(large_num), "%lld", LLONG_MIN);
  result = taosStr2int64(large_num, &val);
  TD_ALWAYS_ASSERT(result == 0);
  TD_ALWAYS_ASSERT(val == LLONG_MIN);

  result = taosStr2int64("123abc", &val);
  ASSERT_EQ(result, 0);
  ASSERT_EQ(val, 123);

  result = taosStr2int64("abc123", &val);
  ASSERT_NE(result, 0);
  // 测试有效的整数字符串
  result = taosStr2int64("12345", &val);
  TD_ALWAYS_ASSERT(result == 0);
  TD_ALWAYS_ASSERT(val == 12345);

  result = taosStr2int64("-12345", &val);
  TD_ALWAYS_ASSERT(result == 0);
  TD_ALWAYS_ASSERT(val == -12345);

  result = taosStr2int64("0", &val);
  TD_ALWAYS_ASSERT(result == 0);
  TD_ALWAYS_ASSERT(val == 0);

  // 测试带空格的字符串
  result = taosStr2int64("  12345", &val);
  TD_ALWAYS_ASSERT(result == 0);
  TD_ALWAYS_ASSERT(val == 12345);

  result = taosStr2int64("12345  ", &val);
  TD_ALWAYS_ASSERT(result == 0);
  TD_ALWAYS_ASSERT(val == 12345);
}
TEST(osStringTests, osStr2int32) {
  int32_t val;
  int32_t result;

  // 测试空指针输入
  result = taosStr2int32(NULL, &val);
  ASSERT_EQ(result, TSDB_CODE_INVALID_PARA);

  result = taosStr2int32("123", NULL);
  ASSERT_EQ(result, TSDB_CODE_INVALID_PARA);

  // 测试无效输入
  result = taosStr2int32("abc", &val);
  ASSERT_NE(result, 0);

  result = taosStr2int32("", &val);
  ASSERT_NE(result, 0);

  // 测试超出范围的值
  char large_num[50];
  snprintf(large_num, sizeof(large_num), "%d", INT_MAX);
  result = taosStr2int32(large_num, &val);
  ASSERT_EQ(result, 0);
  ASSERT_EQ(val, INT_MAX);

  snprintf(large_num, sizeof(large_num), "%d", INT_MIN);
  result = taosStr2int32(large_num, &val);
  ASSERT_EQ(result, 0);
  ASSERT_EQ(val, INT_MIN);

  // 测试大于 INT32 范围的值
  snprintf(large_num, sizeof(large_num), "%lld", (long long)INT_MAX + 1);
  result = taosStr2int32(large_num, &val);
  ASSERT_EQ(result, TAOS_SYSTEM_ERROR(ERANGE));

  snprintf(large_num, sizeof(large_num), "%lld", (long long)INT_MIN - 1);
  result = taosStr2int32(large_num, &val);
  ASSERT_EQ(result, TAOS_SYSTEM_ERROR(ERANGE));

  result = taosStr2int32("123abc", &val);
  ASSERT_EQ(result, 0);
  ASSERT_EQ(val, 123);

  result = taosStr2int32("abc123", &val);
  ASSERT_NE(result, 0);

  // 测试有效的整数字符串
  result = taosStr2int32("12345", &val);
  ASSERT_EQ(result, 0);
  ASSERT_EQ(val, 12345);

  result = taosStr2int32("-12345", &val);
  ASSERT_EQ(result, 0);
  ASSERT_EQ(val, -12345);

  result = taosStr2int32("0", &val);
  ASSERT_EQ(result, 0);
  ASSERT_EQ(val, 0);

  // 测试带空格的字符串
  result = taosStr2int32("  12345", &val);
  ASSERT_EQ(result, 0);
  ASSERT_EQ(val, 12345);

  result = taosStr2int32("12345  ", &val);
  ASSERT_EQ(result, 0);
  ASSERT_EQ(val, 12345);
}

TEST(osStringTests, taosStr2int16) {
  int16_t val;
  int32_t result;

  // 测试空指针输入
  result = taosStr2int16(NULL, &val);
  ASSERT_EQ(result, TSDB_CODE_INVALID_PARA);

  result = taosStr2int16("123", NULL);
  ASSERT_EQ(result, TSDB_CODE_INVALID_PARA);

  // 测试无效输入
  result = taosStr2int16("abc", &val);
  ASSERT_NE(result, 0);

  result = taosStr2int16("", &val);
  ASSERT_NE(result, 0);

  // 测试超出范围的值
  char large_num[50];
  snprintf(large_num, sizeof(large_num), "%d", INT16_MAX);
  result = taosStr2int16(large_num, &val);
  ASSERT_EQ(result, 0);
  ASSERT_EQ(val, INT16_MAX);

  snprintf(large_num, sizeof(large_num), "%d", INT16_MIN);
  result = taosStr2int16(large_num, &val);
  ASSERT_EQ(result, 0);
  ASSERT_EQ(val, INT16_MIN);

  // 测试大于 INT16 范围的值
  snprintf(large_num, sizeof(large_num), "%lld", (long long)INT16_MAX + 1);
  result = taosStr2int16(large_num, &val);
  ASSERT_EQ(result, TAOS_SYSTEM_ERROR(ERANGE));

  snprintf(large_num, sizeof(large_num), "%lld", (long long)INT16_MIN - 1);
  result = taosStr2int16(large_num, &val);
  ASSERT_EQ(result, TAOS_SYSTEM_ERROR(ERANGE));

  result = taosStr2int16("123abc", &val);
  ASSERT_EQ(result, 0);
  ASSERT_EQ(val, 123);

  result = taosStr2int16("abc123", &val);
  ASSERT_NE(result, 0);
  // 测试有效的整数字符串
  result = taosStr2int16("12345", &val);
  ASSERT_EQ(result, 0);
  ASSERT_EQ(val, 12345);

  result = taosStr2int16("-12345", &val);
  ASSERT_EQ(result, 0);
  ASSERT_EQ(val, -12345);

  result = taosStr2int16("0", &val);
  ASSERT_EQ(result, 0);
  ASSERT_EQ(val, 0);

  // 测试带空格的字符串
  result = taosStr2int16("  12345", &val);
  ASSERT_EQ(result, 0);
  ASSERT_EQ(val, 12345);

  result = taosStr2int16("12345  ", &val);
  ASSERT_EQ(result, 0);
  ASSERT_EQ(val, 12345);
}

TEST(osStringTests, taosStr2int8) {
  int8_t  val;
  int32_t result;

  // 测试空指针输入
  result = taosStr2int8(NULL, &val);
  ASSERT_EQ(result, TSDB_CODE_INVALID_PARA);

  result = taosStr2int8("123", NULL);
  ASSERT_EQ(result, TSDB_CODE_INVALID_PARA);

  // 测试无效输入
  result = taosStr2int8("abc", &val);
  ASSERT_NE(result, 0);

  result = taosStr2int8("", &val);
  ASSERT_NE(result, 0);

  // 测试超出范围的值
  char large_num[50];
  snprintf(large_num, sizeof(large_num), "%d", INT8_MAX);
  result = taosStr2int8(large_num, &val);
  ASSERT_EQ(result, 0);
  ASSERT_EQ(val, INT8_MAX);

  snprintf(large_num, sizeof(large_num), "%d", INT8_MIN);
  result = taosStr2int8(large_num, &val);
  ASSERT_EQ(result, 0);
  ASSERT_EQ(val, INT8_MIN);

  // 测试大于 INT8 范围的值
  snprintf(large_num, sizeof(large_num), "%lld", (long long)INT8_MAX + 1);
  result = taosStr2int8(large_num, &val);
  ASSERT_EQ(result, TAOS_SYSTEM_ERROR(ERANGE));

  snprintf(large_num, sizeof(large_num), "%lld", (long long)INT8_MIN - 1);
  result = taosStr2int8(large_num, &val);
  ASSERT_EQ(result, TAOS_SYSTEM_ERROR(ERANGE));

  result = taosStr2int8("123abc", &val);
  ASSERT_EQ(result, 0);
  ASSERT_EQ(val, 123);

  result = taosStr2int8("abc123", &val);
  ASSERT_NE(result, 0);

  // 测试有效的整数字符串
  result = taosStr2int8("123", &val);
  ASSERT_EQ(result, 0);
  ASSERT_EQ(val, 123);

  result = taosStr2int8("-123", &val);
  ASSERT_EQ(result, 0);
  ASSERT_EQ(val, -123);

  result = taosStr2int8("0", &val);
  ASSERT_EQ(result, 0);
  ASSERT_EQ(val, 0);

  // 测试带空格的字符串
  result = taosStr2int8("  123", &val);
  ASSERT_EQ(result, 0);
  ASSERT_EQ(val, 123);

  result = taosStr2int8("123  ", &val);
  ASSERT_EQ(result, 0);
  ASSERT_EQ(val, 123);
}

TEST(osStringTests, osStr2Uint64) {
  uint64_t val;
  int32_t  result;

  // 测试空指针输入
  result = taosStr2Uint64(NULL, &val);
  ASSERT_EQ(result, TSDB_CODE_INVALID_PARA);

  result = taosStr2Uint64("123", NULL);
  ASSERT_EQ(result, TSDB_CODE_INVALID_PARA);

  // 测试无效输入
  result = taosStr2Uint64("abc", &val);
  ASSERT_NE(result, 0);

  result = taosStr2Uint64("", &val);
  ASSERT_NE(result, 0);

  char large_num[50];
  snprintf(large_num, sizeof(large_num), "%llu", ULLONG_MAX);
  result = taosStr2Uint64(large_num, &val);
  ASSERT_EQ(result, 0);
  ASSERT_EQ(val, ULLONG_MAX);

  result = taosStr2Uint64("123abc", &val);
  ASSERT_EQ(result, 0);
  ASSERT_EQ(val, 123);

  result = taosStr2Uint64("abc123", &val);
  ASSERT_NE(result, 0);
  // 测试有效的整数字符串
  result = taosStr2Uint64("12345", &val);
  ASSERT_EQ(result, 0);
  ASSERT_EQ(val, 12345);

  result = taosStr2Uint64("0", &val);
  ASSERT_EQ(result, 0);
  ASSERT_EQ(val, 0);

  // 测试带空格的字符串
  result = taosStr2Uint64("  12345", &val);
  ASSERT_EQ(result, 0);
  ASSERT_EQ(val, 12345);

  result = taosStr2Uint64("12345  ", &val);
  ASSERT_EQ(result, 0);
  ASSERT_EQ(val, 12345);
}

TEST(osStringTests, taosStr2Uint32) {
  uint32_t val;
  int32_t  result;

  // 测试空指针输入
  result = taosStr2Uint32(NULL, &val);
  ASSERT_EQ(result, TSDB_CODE_INVALID_PARA);

  result = taosStr2Uint32("123", NULL);
  ASSERT_EQ(result, TSDB_CODE_INVALID_PARA);

  // 测试无效输入
  result = taosStr2Uint32("abc", &val);
  ASSERT_NE(result, 0);

  result = taosStr2Uint32("", &val);
  ASSERT_NE(result, 0);

  // 测试超出范围的值
  char large_num[50];
  snprintf(large_num, sizeof(large_num), "%u", UINT32_MAX);
  result = taosStr2Uint32(large_num, &val);
  ASSERT_EQ(result, 0);
  ASSERT_EQ(val, UINT32_MAX);

  // 测试大于 UINT32 范围的值
  snprintf(large_num, sizeof(large_num), "%llu", (unsigned long long)UINT32_MAX + 1);
  result = taosStr2Uint32(large_num, &val);
  ASSERT_EQ(result, TAOS_SYSTEM_ERROR(ERANGE));

  result = taosStr2Uint32("123abc", &val);
  ASSERT_EQ(result, 0);
  ASSERT_EQ(val, 123);

  result = taosStr2Uint32("abc123", &val);
  ASSERT_NE(result, 0);
  // 测试有效的整数字符串
  result = taosStr2Uint32("12345", &val);
  ASSERT_EQ(result, 0);
  ASSERT_EQ(val, 12345);

  result = taosStr2Uint32("0", &val);
  ASSERT_EQ(result, 0);
  ASSERT_EQ(val, 0);

  // 测试带空格的字符串
  result = taosStr2Uint32("  12345", &val);
  ASSERT_EQ(result, 0);
  ASSERT_EQ(val, 12345);

  result = taosStr2Uint32("12345  ", &val);
  ASSERT_EQ(result, 0);
  ASSERT_EQ(val, 12345);
}

TEST(osStringTests, taosStr2Uint16) {
  uint16_t val;
  int32_t  result;

  // 测试空指针输入
  result = taosStr2Uint16(NULL, &val);
  ASSERT_EQ(result, TSDB_CODE_INVALID_PARA);

  result = taosStr2Uint16("123", NULL);
  ASSERT_EQ(result, TSDB_CODE_INVALID_PARA);

  // 测试无效输入
  result = taosStr2Uint16("abc", &val);
  ASSERT_NE(result, 0);

  result = taosStr2Uint16("", &val);
  ASSERT_NE(result, 0);

  // 测试超出范围的值
  char large_num[50];
  snprintf(large_num, sizeof(large_num), "%u", UINT16_MAX);
  result = taosStr2Uint16(large_num, &val);
  ASSERT_EQ(result, 0);
  ASSERT_EQ(val, UINT16_MAX);

  // 测试大于 UINT16 范围的值
  snprintf(large_num, sizeof(large_num), "%llu", (unsigned long long)UINT16_MAX + 1);
  result = taosStr2Uint16(large_num, &val);
  ASSERT_EQ(result, TAOS_SYSTEM_ERROR(ERANGE));

  result = taosStr2Uint16("123abc", &val);
  ASSERT_EQ(result, 0);
  ASSERT_EQ(val, 123);

  result = taosStr2Uint16("abc123", &val);
  ASSERT_NE(result, 0);
  // 测试有效的整数字符串
  result = taosStr2Uint16("12345", &val);
  ASSERT_EQ(result, 0);
  ASSERT_EQ(val, 12345);

  result = taosStr2Uint16("0", &val);
  ASSERT_EQ(result, 0);
  ASSERT_EQ(val, 0);

  // 测试带空格的字符串
  result = taosStr2Uint16("  12345", &val);
  ASSERT_EQ(result, 0);
  ASSERT_EQ(val, 12345);

  result = taosStr2Uint16("12345  ", &val);
  ASSERT_EQ(result, 0);
  ASSERT_EQ(val, 12345);
}

TEST(osStringTests, taosStr2Uint8) {
  uint8_t val;
  int32_t result;

  // 测试空指针输入
  result = taosStr2Uint8(NULL, &val);
  ASSERT_EQ(result, TSDB_CODE_INVALID_PARA);

  result = taosStr2Uint8("123", NULL);
  ASSERT_EQ(result, TSDB_CODE_INVALID_PARA);

  // 测试无效输入
  result = taosStr2Uint8("abc", &val);
  ASSERT_NE(result, 0);

  result = taosStr2Uint8("", &val);
  ASSERT_NE(result, 0);

  // 测试超出范围的值
  char large_num[50];
  snprintf(large_num, sizeof(large_num), "%u", UINT8_MAX);
  result = taosStr2Uint8(large_num, &val);
  ASSERT_EQ(result, 0);
  ASSERT_EQ(val, UINT8_MAX);

  // 测试大于 UINT8 范围的值
  snprintf(large_num, sizeof(large_num), "%llu", (unsigned long long)UINT8_MAX + 1);
  result = taosStr2Uint8(large_num, &val);
  ASSERT_EQ(result, TAOS_SYSTEM_ERROR(ERANGE));

  result = taosStr2Uint8("123abc", &val);
  ASSERT_EQ(result, 0);
  ASSERT_EQ(val, 123);

  result = taosStr2Uint8("abc123", &val);
  ASSERT_NE(result, 0);
  // 测试有效的整数字符串
  result = taosStr2Uint8("123", &val);
  ASSERT_EQ(result, 0);
  ASSERT_EQ(val, 123);

  result = taosStr2Uint8("0", &val);
  ASSERT_EQ(result, 0);
  ASSERT_EQ(val, 0);

  // 测试带空格的字符串
  result = taosStr2Uint8("  123", &val);
  ASSERT_EQ(result, 0);
  ASSERT_EQ(val, 123);

  result = taosStr2Uint8("123  ", &val);
  ASSERT_EQ(result, 0);
  ASSERT_EQ(val, 123);
}

TEST(osStringTests, strint2) {
  const char* ret = tstrdup(NULL);
  EXPECT_EQ(ret, nullptr);

  ret = taosStrndupi(NULL, 0);
  EXPECT_EQ(ret, nullptr);

  char buf[12] = "12345";
  ret = tstrndup(buf, 4);
  EXPECT_NE(ret, nullptr);

  int64_t val = 0;
  int32_t ret32 = taosStr2int64(NULL, &val);
  EXPECT_NE(ret32, 0);
  ret32 = taosStr2int64(buf, NULL);
  EXPECT_NE(ret32, 0);

  TdUcs4  p1, p2;
  int32_t val32 = 0;
  ret32 = taosUcs4Compare(&p1, NULL, val32);
  EXPECT_NE(ret32, 0);
  ret32 = taosUcs4Compare(NULL, &p2, val32);
  EXPECT_NE(ret32, 0);

  void* retptr = taosAcquireConv(NULL, M2C, NULL);
  EXPECT_EQ(retptr, nullptr);

  ret32 = taosUcs4ToMbs(NULL, 0, NULL, NULL);
  EXPECT_EQ(ret32, 0);
  ret32 = taosUcs4ToMbs(NULL, -1, NULL, NULL);
  EXPECT_NE(ret32, 0);
  ret32 = taosUcs4ToMbs(NULL, 1, NULL, NULL);
  EXPECT_NE(ret32, 0);
  ret32 = taosUcs4ToMbs(&p1, 1, NULL, NULL);
  EXPECT_NE(ret32, 0);

  bool retb = taosValidateEncodec(NULL);
  EXPECT_FALSE(retb);

  ret32 = taosUcs4len(NULL);
  EXPECT_EQ(ret32, 0);

  unsigned char src[24] = "1234";
  char          dst[24] = {0};
  int32_t       len = 5;
  int32_t       bufSize = 24;
  ret32 = taosHexEncode(NULL, NULL, len, -1);
  EXPECT_NE(ret32, 0);
  ret32 = taosHexEncode(src, NULL, len, -1);
  EXPECT_NE(ret32, 0);
  ret32 = taosHexEncode(src, dst, len, -1);
  EXPECT_NE(ret32, 0);
  ret32 = taosHexEncode(src, dst, len, bufSize);
  EXPECT_EQ(ret32, 0);

  char dst2[24] = {0};
  ret32 = taosHexDecode(NULL, NULL, 0);
  EXPECT_NE(ret32, 0);
  ret32 = taosHexDecode(NULL, dst2, 0);
  EXPECT_NE(ret32, 0);
  ret32 = taosHexDecode(dst, NULL, 0);
  EXPECT_NE(ret32, 0);
  ret32 = taosHexDecode(dst, dst2, 24);
  EXPECT_EQ(ret32, 0);
  EXPECT_STREQ((char*)src, dst2);
}

TEST(osStringTests, wchartest) {
  char    src[24] = "1234";
  TdWchar dst[24] = {0};

  int32_t ret32 = taosWcharsWidth(NULL, 0);
  EXPECT_LT(ret32, 0);
  ret32 = taosWcharsWidth(dst, 0);
  EXPECT_LT(ret32, 0);

  ret32 = taosMbToWchar(NULL, NULL, 0);
  EXPECT_LT(ret32, 0);
  ret32 = taosMbToWchar(dst, NULL, 0);
  EXPECT_LT(ret32, 0);
  ret32 = taosMbToWchar(dst, src, 0);
  EXPECT_LT(ret32, 0);
  ret32 = taosMbToWchar(dst, src, 4);
  EXPECT_GT(ret32, 0);
  ret32 = taosWcharsWidth(dst, ret32);
  EXPECT_GT(ret32, 0);

  ret32 = taosMbsToWchars(NULL, NULL, 0);
  EXPECT_LT(ret32, 0);
  ret32 = taosMbsToWchars(dst, NULL, 0);
  EXPECT_LT(ret32, 0);
  ret32 = taosMbsToWchars(dst, src, 0);
  EXPECT_LT(ret32, 0);
  ret32 = taosMbsToWchars(dst, src, 4);
  EXPECT_GT(ret32, 0);
  ret32 = taosWcharsWidth(dst, ret32);
  EXPECT_GT(ret32, 0);

  ret32 = taosWcharsWidth(NULL, dst[0]);
  EXPECT_NE(ret32, 0);
  ret32 = taosWcharToMb(src, dst[0]);
  EXPECT_NE(ret32, 0);
}

TEST(osStringTests, strtransform) {
  char src[12] = "12";

  void* retptr = taosStrCaseStr(NULL, NULL);
  EXPECT_EQ(retptr, nullptr);
  retptr = taosStrCaseStr(src, NULL);
  EXPECT_NE(retptr, nullptr);

  int64_t ret64 = taosStr2Int64(NULL, NULL, 0);
  EXPECT_EQ(ret64, 0);
  uint64_t retu64 = taosStr2UInt64(NULL, NULL, 0);
  EXPECT_EQ(retu64, 0);
  int32_t ret32 = taosStr2Int32(NULL, NULL, 0);
  EXPECT_EQ(ret32, 0);
  uint32_t retu32 = taosStr2UInt32(NULL, NULL, 0);
  EXPECT_EQ(retu32, 0);
  ret32 = taosStr2Int16(NULL, NULL, 0);
  EXPECT_EQ(ret32, 0);
  ret32 = taosStr2UInt16(NULL, NULL, 0);
  EXPECT_EQ(ret32, 0);
  ret32 = taosStr2Int8(NULL, NULL, 0);
  EXPECT_EQ(ret32, 0);
  ret32 = taosStr2UInt8(NULL, NULL, 0);
  EXPECT_EQ(ret32, 0);

  double retd = taosStr2Double(NULL, NULL);
  EXPECT_EQ((int32_t)retd, 0);
  float retf = taosStr2Float(NULL, NULL);
  EXPECT_EQ((int32_t)retf, 0);

  bool retb = isValidateHex(NULL, 0);
  EXPECT_FALSE(retb);

  char z[12] = {0};
  ret32 = taosHex2Ascii(NULL, 0, NULL, NULL);
  EXPECT_NE(ret32, 0);
  ret32 = taosHex2Ascii(z, 0, NULL, NULL);
  EXPECT_NE(ret32, 0);
  ret32 = taosHex2Ascii(z, 0, (void**)&z, NULL);
  EXPECT_NE(ret32, 0);

  ret64 = tsnprintf(NULL, 0, NULL);
  EXPECT_EQ(ret64, 0);
  ret64 = tsnprintf(z, 4, NULL);
  EXPECT_EQ(ret64, 0);
  ret64 = tsnprintf(z, 0, "ab");
  EXPECT_EQ(ret64, 0);
  ret64 = tsnprintf(z, 1, "ab");
  EXPECT_EQ(ret64, 0);
}

TEST(osStringTests, truncateTimezoneStringRemovesAllLeadingSlashes) {
  char tz[] = "///Asia/Shanghai CST";

  truncateTimezoneString(tz);

  EXPECT_STREQ(tz, "Asia/Shanghai");
}

namespace {

class ConvCacheGuard {
 public:
  ConvCacheGuard() = default;
  ConvCacheGuard(const ConvCacheGuard&) = delete;
  ConvCacheGuard& operator=(const ConvCacheGuard&) = delete;
  ~ConvCacheGuard() { taosConvDestroy(); }
};

class TsCharsetCxtGuard {
 public:
  TsCharsetCxtGuard() : previous_(atomic_load_ptr(&tsCharsetCxt)) {}
  TsCharsetCxtGuard(const TsCharsetCxtGuard&) = delete;
  TsCharsetCxtGuard& operator=(const TsCharsetCxtGuard&) = delete;
  ~TsCharsetCxtGuard() { atomic_store_ptr(&tsCharsetCxt, previous_); }

 private:
  void* previous_;
};

}  // namespace

TEST(osStringTests, mbsToMbsConvertsBetweenCharsetContexts) {
  ConvCacheGuard guard;
  void          *gbk = taosConvInit("GBK");
  if (gbk == nullptr) {
    GTEST_SKIP() << "GBK is not supported by this iconv";
  }
  void          *utf8 = taosConvInit("UTF-8");
  ASSERT_NE(utf8, nullptr);

  const char gbkText[] = "\xd6\xd0\xce\xc4";
  char      *utf8Text = nullptr;
  int32_t    utf8Len = 0;
  ASSERT_EQ(taosMbsToMbs(gbkText, sizeof(gbkText) - 1, gbk, utf8,
                         &utf8Text, &utf8Len),
            TSDB_CODE_SUCCESS);
  ASSERT_NE(utf8Text, nullptr);
  EXPECT_EQ(utf8Len, 6);
  EXPECT_EQ(memcmp(utf8Text, "中文", utf8Len), 0);
  EXPECT_EQ(utf8Text[utf8Len], '\0');
  taosMemoryFree(utf8Text);
}

TEST(osStringTests, mbsToMbsRejectsCharsetOverFourBytesPerCodePoint) {
  ConvCacheGuard guard;
  void          *utf8 = taosConvInit("UTF-8");
  void          *iso2022Jp = taosConvInit("ISO-2022-JP");
  ASSERT_NE(utf8, nullptr);
  if (iso2022Jp == nullptr) {
    GTEST_SKIP() << "ISO-2022-JP is not supported by this iconv";
  }

  char   *output = nullptr;
  int32_t outputLen = -1;
  terrno = TSDB_CODE_SUCCESS;
  EXPECT_EQ(taosMbsToMbs("日", strlen("日"), utf8, iso2022Jp, &output,
                         &outputLen),
            TSDB_CODE_CHARSET_CONVERT_ERROR);
  EXPECT_EQ(output, nullptr);
  EXPECT_EQ(outputLen, 0);
  EXPECT_EQ(terrno, TSDB_CODE_CHARSET_CONVERT_ERROR);
}

TEST(osStringTests, truncatedPrefixResetsDecoderForStrictConversion) {
  ConvCacheGuard guard;
  void* charset = taosConvInit("ISO-2022-JP");
  if (charset == nullptr) {
    GTEST_SKIP() << "ISO-2022-JP is not supported by this iconv";
  }

  // Enter JIS X 0208 and supply two copies of U+3042 without shifting back.
  const char input[] = "\x1b$B\x24\x22\x24\x22";
  TdUcs4 output = 0;
  int32_t len = 0;
  char* bytes = reinterpret_cast<char*>(&output);
  ASSERT_TRUE(taosMbsToUcs4Prefix(input, sizeof(input) - 1, bytes,
                                  sizeof(output), &len, charset));
  ASSERT_EQ(len, static_cast<int32_t>(sizeof(output)));
  ASSERT_EQ(output, 0x3042u);

  // The next value can be decoded independently on the same pool slot.
  ASSERT_TRUE(taosMbsToUcs4("A", 1, &output, sizeof(output), &len, charset));
  EXPECT_EQ(len, static_cast<int32_t>(sizeof(output)));
  EXPECT_EQ(output, 0x41u);
}

TEST(osStringTests, validatePrefixHandlesStatefulAndBufferedCharsets) {
  ConvCacheGuard guard;
  void* charset = taosConvInit("ISO-2022-JP");
  if (charset == nullptr) {
    GTEST_SKIP() << "ISO-2022-JP is not supported by this iconv";
  }
  const char input[] = "\x1b$B\x24\x22\x1b(B";
  int32_t prefix = -1;
  ASSERT_EQ(TSDB_CODE_SUCCESS, taosMbsValidatePrefix(input, sizeof(input) - 1, 5, charset, &prefix));
  EXPECT_EQ(5, prefix);
  ASSERT_EQ(TSDB_CODE_SUCCESS, taosMbsValidatePrefix(input, sizeof(input) - 1, 7, charset, &prefix));
  EXPECT_EQ(5, prefix);
  ASSERT_EQ(TSDB_CODE_SUCCESS, taosMbsValidatePrefix(input, sizeof(input) - 1, 8, charset, &prefix));
  EXPECT_EQ(8, prefix);

  charset = taosConvInit("WINDOWS-1258");
  if (charset == nullptr) {
    GTEST_SKIP() << "WINDOWS-1258 is not supported by this iconv";
  }
  ASSERT_EQ(TSDB_CODE_SUCCESS, taosMbsValidatePrefix("AB", 2, 1, charset, &prefix));
  EXPECT_EQ(1, prefix);
  charset = taosConvInit("UTF-8");
  ASSERT_NE(nullptr, charset);
  const char utf8[] = "A\xe4\xb8\xad";
  ASSERT_EQ(TSDB_CODE_SUCCESS, taosMbsValidatePrefix(utf8, sizeof(utf8) - 1, 3, charset, &prefix));
  EXPECT_EQ(1, prefix);
  EXPECT_EQ(TSDB_CODE_CHARSET_CONVERT_ERROR, taosMbsValidatePrefix("A\xff", 2, 1, charset, &prefix));
  const std::string longInput = std::string(512, 'a') + "\xe4\xb8\xad";
  ASSERT_EQ(TSDB_CODE_SUCCESS, taosMbsValidatePrefix(longInput.data(), longInput.size(), 514, charset, &prefix));
  EXPECT_EQ(512, prefix);
  const std::string invalidTail = std::string(512, 'a') + "\xff";
  EXPECT_EQ(TSDB_CODE_CHARSET_CONVERT_ERROR,
            taosMbsValidatePrefix(invalidTail.data(), invalidTail.size(), 1, charset, &prefix));
}

TEST(osStringTests, strictDecoderResetsStateAcrossThreads) {
  ConvCacheGuard guard;
  void* charset = taosConvInit("ISO-2022-JP");
  if (charset == nullptr) {
    GTEST_SKIP() << "ISO-2022-JP is not supported by this iconv";
  }

  const char input[] = "\x1b$B\x24\x22";
  TdUcs4 output = 0;
  int32_t len = 0;
  ASSERT_TRUE(taosMbsToUcs4(input, sizeof(input) - 1, &output,
                            sizeof(output), &len, charset));
  ASSERT_EQ(output, 0x3042u);

  bool ok = false;
  std::thread next([&] {
    ok = taosMbsToUcs4("A", 1, &output, sizeof(output), &len, charset);
  });
  next.join();
  ASSERT_TRUE(ok);
  EXPECT_EQ(len, static_cast<int32_t>(sizeof(output)));
  EXPECT_EQ(output, 0x41u);
}

TEST(osStringTests, encodersResetStateForEachResultValue) {
  ConvCacheGuard guard;
  void* charset = taosConvInit("ISO-2022-JP");
  if (charset == nullptr) {
    GTEST_SKIP() << "ISO-2022-JP is not supported by this iconv";
  }

  TdUcs4 japanese[] = {0x3042, 0x3042, 0x3042, 0x3042};
  TdUcs4 ascii = 'A';
  char output[sizeof(japanese)] = {};
  ASSERT_GT(taosUcs4ToMbs(japanese, sizeof(japanese), output, charset), 0);
  EXPECT_EQ(1, taosUcs4ToMbs(&ascii, sizeof(ascii), output, charset));
  EXPECT_EQ('A', output[0]);

  SConvBorrow borrow;
  iconv_t conv = taosAcquireConv(&borrow, C2M, charset);
  ASSERT_NE((iconv_t)-1, conv);
  EXPECT_GT(taosUcs4ToMbsEx(japanese, sizeof(japanese), output,
                             sizeof(output), conv), 0);
  EXPECT_EQ(1, taosUcs4ToMbsEx(&ascii, sizeof(ascii), output,
                               sizeof(output), conv));
  EXPECT_EQ('A', output[0]);
  taosReleaseConv(borrow, conv, C2M);
}

TEST(osStringTests, releaseUsesPoolSelectedBeforeDefaultCharsetChange) {
  ConvCacheGuard cache;
  TsCharsetCxtGuard restoreDefault;
  auto *utf8 = static_cast<SConvInfo *>(taosConvInit("UTF-8"));
  auto *gbk = static_cast<SConvInfo *>(taosConvInit("GBK"));
  ASSERT_NE(nullptr, utf8);
  ASSERT_NE(nullptr, gbk);

  atomic_store_ptr(&tsCharsetCxt, utf8);
  SConvBorrow original;
  iconv_t handle = taosAcquireConv(&original, M2C, nullptr);
  ASSERT_NE((iconv_t)-1, handle);
  atomic_store_ptr(&tsCharsetCxt, gbk);
  taosReleaseConv(original, handle, M2C);
  EXPECT_EQ(0, utf8->convUsed[M2C]);
  EXPECT_EQ(0, gbk->convUsed[M2C]);

  SConvBorrow first, second;
  iconv_t h1 = taosAcquireConv(&first, M2C, nullptr);
  ASSERT_NE((iconv_t)-1, h1);
  iconv_t h2 = taosAcquireConv(&second, M2C, nullptr);
  ASSERT_NE((iconv_t)-1, h2);
  EXPECT_NE(h1, h2);
  taosReleaseConv(second, h2, M2C);
  taosReleaseConv(first, h1, M2C);
}

TEST(osStringTests, strictDecoderWritesBufferedFinalCharacter) {
  ConvCacheGuard cache;
  void *charset = taosConvInit("WINDOWS-1258");
  if (charset == nullptr) GTEST_SKIP() << "WINDOWS-1258 unavailable";

  for (char ch : {'A', 'B'}) {
    TdUcs4 out = 0;
    int32_t len = 0;
    ASSERT_TRUE(taosMbsToUcs4(&ch, 1, &out, sizeof(out), &len, charset));
    EXPECT_EQ(sizeof(out), len);
    EXPECT_EQ(ch, out);
  }
}

TEST(osStringTests, encodersWriteBufferedFinalCharacter) {
  ConvCacheGuard cache;
  void *charset = taosConvInit("EUC-JISX0213");
  if (charset == nullptr) GTEST_SKIP() << "EUC-JISX0213 unavailable";

  TdUcs4 kana = 0x304b;
  char out[sizeof(kana)] = {};
  ASSERT_EQ(2, taosUcs4ToMbs(&kana, sizeof(kana), out, charset));
  EXPECT_EQ(0, memcmp(out, "\xa4\xab", 2));

  SConvBorrow borrow;
  iconv_t conv = taosAcquireConv(&borrow, C2M, charset);
  ASSERT_NE((iconv_t)-1, conv);
  memset(out, 0, sizeof(out));
  EXPECT_EQ(2, taosUcs4ToMbsEx(&kana, sizeof(kana), out, sizeof(out), conv));
  EXPECT_EQ(0, memcmp(out, "\xa4\xab", 2));
  taosReleaseConv(borrow, conv, C2M);
}

TEST(osStringTests, encodersReportInsufficientRoomForFinalShift) {
  ConvCacheGuard cache;
  void *charset = taosConvInit("ISO-2022-JP");
  if (charset == nullptr) GTEST_SKIP() << "ISO-2022-JP unavailable";

  // The shift and two characters fit in eight bytes. Returning to ASCII
  // requires a further three bytes.
  TdUcs4 kana[] = {0x3042, 0x3042};
  TdUcs4 ascii = 'A';
  char out[sizeof(kana)] = {};
  EXPECT_EQ(TAOS_SYSTEM_ERROR(E2BIG),
            taosUcs4ToMbs(kana, sizeof(kana), out, charset));

  SConvBorrow borrow;
  iconv_t conv = taosAcquireConv(&borrow, C2M, charset);
  ASSERT_NE((iconv_t)-1, conv);
  EXPECT_EQ(TAOS_SYSTEM_ERROR(E2BIG),
            taosUcs4ToMbsEx(kana, sizeof(kana), out, sizeof(out), conv));
  char shifted[10];
  ASSERT_EQ(10, taosUcs4ToMbsEx(kana, sizeof(kana), shifted, sizeof(shifted),
                                conv));
  EXPECT_EQ(0, memcmp(shifted, "\x1b$B$\"$\"\x1b(B", sizeof(shifted)));
  EXPECT_EQ(1, taosUcs4ToMbsEx(&ascii, sizeof(ascii), out, sizeof(out), conv));
  EXPECT_EQ('A', out[0]);
  taosReleaseConv(borrow, conv, C2M);
}

TEST(osStringTests, convCharsetMirrorsAcquireConvFallbackChain) {
  SConvInfo explicitCxt = {0};
  tstrncpy(explicitCxt.charset, "GB18030", sizeof(explicitCxt.charset));
  EXPECT_STREQ(taosConvCharset(&explicitCxt), "GB18030");

  SConvInfo globalCxt = {0};
  tstrncpy(globalCxt.charset, "GBK", sizeof(globalCxt.charset));
  TsCharsetCxtGuard guard;
  atomic_store_ptr(&tsCharsetCxt, &globalCxt);
  EXPECT_STREQ(taosConvCharset(NULL), "GBK");

  atomic_store_ptr(&tsCharsetCxt, NULL);
  EXPECT_STREQ(taosConvCharset(NULL), "UTF-8");
}

// taosResolveCharsetCxt is the sole owner of the explicit-then-process
// fallback; callers outside this file (the executor's system-table scan, the
// client's request/parse/plan contexts) resolve through it rather than
// re-deriving the rule, so its three cases are pinned here.
TEST(osStringTests, resolveCharsetCxtPrefersExplicitThenProcess) {
  SConvInfo explicitCxt = {0};
  SConvInfo globalCxt = {0};
  TsCharsetCxtGuard guard;

  atomic_store_ptr(&tsCharsetCxt, &globalCxt);
  EXPECT_EQ(&explicitCxt, taosResolveCharsetCxt(&explicitCxt));
  EXPECT_EQ(&globalCxt, taosResolveCharsetCxt(NULL));

  // Neither set: stays NULL so conversion sites fall through to
  // DEFAULT_MBS_ENCODEC rather than dereferencing a missing context.
  atomic_store_ptr(&tsCharsetCxt, NULL);
  EXPECT_EQ(nullptr, taosResolveCharsetCxt(NULL));
}

TEST(osStringTests, acquireConvLazyOpenFailureReleasesBorrow) {
  SConv     slots[1] = {0};
  SConvInfo info = {0};
  SConvBorrow borrow;

  info.state = CONV_POOL_READY;
  info.gConv[M2C] = slots;
  info.gConvMaxNum[M2C] = 1;
  tstrncpy(info.charset, "NOT-A-REAL-CHARSET", sizeof(info.charset));
  terrno = TSDB_CODE_SUCCESS;

  EXPECT_EQ((iconv_t)-1, taosAcquireConv(&borrow, M2C, &info));
  EXPECT_EQ(nullptr, borrow.slot);
  EXPECT_EQ(info.convUsed[M2C], 0);
  EXPECT_NE(terrno, TSDB_CODE_SUCCESS);
}

TEST(osStringTests, acquireConvReusesIdleHandleBeforeRetryingFailedSlot) {
  ConvCacheGuard guard;
  auto *info = static_cast<SConvInfo *>(taosConvInit("UTF-8"));
  ASSERT_NE(nullptr, info);
  SConvBorrow firstBorrow;
  iconv_t first = taosAcquireConv(&firstBorrow, M2C, info);
  ASSERT_NE((iconv_t)-1, first);

  // Keep the probe borrowed and force only new opens to fail.
  tstrncpy(info->charset, "NOT-A-REAL-CHARSET", sizeof(info->charset));
  SConvBorrow borrow;
  EXPECT_EQ((iconv_t)-1, taosAcquireConv(&borrow, M2C, info));
  EXPECT_EQ(nullptr, borrow.slot);
  EXPECT_EQ(1, info->convUsed[M2C]);
  EXPECT_EQ(nullptr, info->freeList[M2C]);

  taosReleaseConv(firstBorrow, first, M2C);
  iconv_t reused = taosAcquireConv(&borrow, M2C, info);
  EXPECT_EQ(first, reused);
  EXPECT_EQ(firstBorrow.slot, borrow.slot);

  // Hold the reusable handle so the next borrow must retry the failed slot.
  tstrncpy(info->charset, "UTF-8", sizeof(info->charset));
  SConvBorrow retryBorrow;
  iconv_t retry = taosAcquireConv(&retryBorrow, M2C, info);
  EXPECT_NE((iconv_t)-1, retry);
  EXPECT_EQ(&info->gConv[M2C][1], retryBorrow.slot);
  EXPECT_EQ(2, info->openCount[M2C]);
  if (retry != (iconv_t)-1) taosReleaseConv(retryBorrow, retry, M2C);
  if (reused != (iconv_t)-1) taosReleaseConv(borrow, reused, M2C);
}

// Verify the non-ASCII NCHAR-to-GBK conversion used by query-charset-sensitive
// server paths. '中'=U+4E2D and '文'=U+6587 encode as GBK D6D0 CEC4.
TEST(osStringTests, ucs4ToMbsGbkNonAscii) {
  TdUcs4 input[] = {0x4E2D, 0x6587};
  char   output[32] = {0};
  ConvCacheGuard guard;
  void          *gbk = taosConvInit("GBK");
  if (gbk == nullptr) {
    GTEST_SKIP() << "GBK is not supported by this iconv";
  }
  terrno = TSDB_CODE_SUCCESS;

  int32_t n = taosUcs4ToMbs(input, sizeof(input), output, gbk);
  EXPECT_EQ(n, 4)
      << "GBK of 中文 is 4 bytes; got n=" << n << " terrno=" << terrno;
  EXPECT_EQ((unsigned char)output[0], 0xD6);
  EXPECT_EQ((unsigned char)output[1], 0xD0);
  EXPECT_EQ((unsigned char)output[2], 0xCE);
  EXPECT_EQ((unsigned char)output[3], 0xC4);
}

TEST(osStringTests, explicitCharsetRoundTripIgnoresProcessCharset) {
  ConvCacheGuard cacheGuard;
  TsCharsetCxtGuard charsetGuard;
  void *gbk = taosConvInit("GBK");
  void *utf8 = taosConvInit("UTF-8");
  ASSERT_NE(nullptr, gbk);
  ASSERT_NE(nullptr, utf8);
  atomic_store_ptr(&tsCharsetCxt, utf8);
  const char encoded[] = "\xd6\xd0\xce\xc4";
  TdUcs4 decoded[4] = {0};
  int32_t length = 0;
  ASSERT_TRUE(taosMbsToUcs4(encoded, sizeof(encoded) - 1, decoded, sizeof(decoded), &length, gbk));
  EXPECT_EQ(8, length);
  EXPECT_EQ(0x4e2d, decoded[0]);
  EXPECT_EQ(0x6587, decoded[1]);
  char output[16] = {0};
  ASSERT_EQ(4, taosUcs4ToMbs(decoded, length, output, gbk));
  EXPECT_EQ(0, memcmp(encoded, output, 4));
  ASSERT_EQ(6, taosUcs4ToMbs(decoded, length, output, utf8));
}

TEST(osStringTests, characterBoundariesUseExplicitCharsetAndResetAfterError) {
  ConvCacheGuard cacheGuard;
  TsCharsetCxtGuard charsetGuard;
  void *gbk = taosConvInit("GBK");
  void *utf8 = taosConvInit("UTF-8");
  ASSERT_NE(nullptr, gbk);
  ASSERT_NE(nullptr, utf8);
  atomic_store_ptr(&tsCharsetCxt, utf8);
  const char gbkText[] = {(char)0x81, '@', '@', '\0', 'x'};
  uint8_t boundaries[sizeof(gbkText) + 1] = {};
  const uint8_t expected[] = {1, 0, 1, 1, 1, 1};
  ASSERT_EQ(0, taosMbsCharBoundaries(gbkText, sizeof(gbkText), gbk, boundaries));
  EXPECT_EQ(0, memcmp(expected, boundaries, sizeof(expected)));
  EXPECT_NE(0, taosMbsCharBoundaries(gbkText, 1, gbk, boundaries));
  ASSERT_EQ(0, taosMbsCharBoundaries(gbkText, sizeof(gbkText), gbk, boundaries));
  EXPECT_EQ(0, memcmp(expected, boundaries, sizeof(expected)));
  atomic_store_ptr(&tsCharsetCxt, gbk);
  const char utf8Text[] = "\xf0\x9f\x98\x80";
  ASSERT_EQ(0, taosMbsCharBoundaries(utf8Text, 4, utf8, boundaries));
  EXPECT_EQ(1, boundaries[0]);
  EXPECT_EQ(0, boundaries[1]);
  EXPECT_EQ(0, boundaries[2]);
  EXPECT_EQ(0, boundaries[3]);
  EXPECT_EQ(1, boundaries[4]);
  ASSERT_EQ(0, taosMbsCharBoundaries("", 0, utf8, boundaries));
  EXPECT_EQ(1, boundaries[0]);
}
