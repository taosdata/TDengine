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

#ifndef _TD_OS_STRING_H_
#define _TD_OS_STRING_H_

#include "osAtomic.h"

#ifdef __cplusplus
extern "C" {
#endif

#ifdef TD_ASTRA
#define DISALLOW_NCHAR_WITHOUT_ICONV
#endif

typedef wchar_t TdWchar;
typedef int32_t TdUcs4;
#if !defined(DISALLOW_NCHAR_WITHOUT_ICONV)// && defined(DARWIN)
#include "iconv.h"
#else
typedef void *iconv_t;
#endif
typedef enum { M2C = 0, C2M, CM_NUM } ConvType;

typedef struct SConv {
  iconv_t conv;
  struct SConv *next;
} SConv;

// Lifecycle of the converter slot array behind one SConvInfo. The entry itself
// stays in the process-wide cache for the whole process lifetime -- callers
// hold SConvInfo* with no release API -- so LRU may only reclaim the slot
// array; a later borrow rebuilds it. See tconv.c.
typedef enum {
  CONV_POOL_EMPTY = 0,  // no slot array; rebuilt on demand
  CONV_POOL_READY,      // slot array available for borrowing
  CONV_POOL_CLOSING     // being reclaimed; borrowers must back off
} EConvPoolState;

typedef struct {
  SConv  *gConv[CM_NUM];
  int32_t convUsed[CM_NUM];
  int32_t gConvMaxNum[CM_NUM];
  char    charset[TD_CHARSET_LEN];
  // Cache bookkeeping, always accessed through the atomic_* helpers.
  int32_t state;    // EConvPoolState
  int64_t lastUse;  // LRU stamp
  // freeLock protects both lists and the next unused slot index.
  SConv  *freeList[CM_NUM];   // Open handles ready for reuse.
  SConv  *retryList[CM_NUM];  // Reserved slots whose open failed.
  int32_t openCount[CM_NUM];
  int32_t freeLock;
} SConvInfo;

// Windows atomic_load_32 is volatile only. Borrow and eviction require a
// sequentially consistent read after publishing their claim or closing state.
static inline int32_t taosConvLoad32(int32_t *value) {
#ifdef WINDOWS
  return atomic_add_fetch_32(value, 0);
#else
  return atomic_load_32(value);
#endif
}

// Keep the owning pool even if the process default changes before release.
typedef struct {
  SConvInfo *pool;
  SConv     *slot;
} SConvBorrow;

// If the error is in a third-party library, place this header file under the third-party library header file.
// When you want to use this feature, you should find or add the same function in the following section.
#ifndef ALLOW_FORBID_FUNC
#define iconv_open  ICONV_OPEN_FUNC_TAOS_FORBID
#define iconv_close ICONV_CLOSE_FUNC_TAOS_FORBID
#define iconv       ICONV_FUNC_TAOS_FORBID
#define wcwidth     WCWIDTH_FUNC_TAOS_FORBID
#define wcswidth    WCSWIDTH_FUNC_TAOS_FORBID
#define mbtowc      MBTOWC_FUNC_TAOS_FORBID
#define mbstowcs    MBSTOWCS_FUNC_TAOS_FORBID
#define wctomb      WCTOMB_FUNC_TAOS_FORBID
#define wcstombs    WCSTOMBS_FUNC_TAOS_FORBID
#define wcsncpy     WCSNCPY_FUNC_TAOS_FORBID
#if !defined(WINDOWS)
#define wchar_t     WCHAR_T_TYPE_TAOS_FORBID
#endif
#define strcasestr  STR_CASE_STR_FORBID
#define strtoll     STR_TO_LL_FUNC_TAOS_FORBID
#define strtoull    STR_TO_ULL_FUNC_TAOS_FORBID
#define strtol      STR_TO_L_FUNC_TAOS_FORBID
#define strtoul     STR_TO_UL_FUNC_TAOS_FORBID
#define strtod      STR_TO_LD_FUNC_TAOS_FORBID
#define strtold     STR_TO_D_FUNC_TAOS_FORBID
#define strtof      STR_TO_F_FUNC_TAOS_FORBID

#ifdef strndup
#undef strndup
#endif
#define strndup STR_TO_F_FUNC_TAOS_FORBID

#endif

#define tstrncpy(dst, src, size)      \
  do {                                \
    int32_t _sz = (int32_t)(size);    \
    (void)strncpy((dst), (src), _sz); \
    (dst)[_sz - 1] = 0;               \
  } while (0)

int64_t tsnprintf(char *dst, int64_t size, const char *format, ...);
#define TAOS_STRCPY(_dst, _src)         ((void)strcpy(_dst, _src))
#define TAOS_STRNCPY(_dst, _src, _size) ((void)strncpy(_dst, _src, _size))
#define TAOS_STRCAT(_dst, _src)         ((void)strcat(_dst, _src))
#define TAOS_STRNCAT(_dst, _src, len)   ((void)strncat(_dst, _src, len))

char   *tstrdup(const char *src);
char   *tstrndup(const char *str, int64_t size);
int32_t taosUcs4len(TdUcs4 *ucs4);
int32_t taosStr2int64(const char *str, int64_t *val);
int32_t taosStr2int32(const char *str, int32_t *val);
int32_t taosStr2int16(const char *str, int16_t *val);
int32_t taosStr2int8(const char *str, int8_t *val);

int32_t taosStr2Uint64(const char *str, uint64_t *val);
int32_t taosStr2Uint32(const char *str, uint32_t *val);
int32_t taosStr2Uint16(const char *str, uint16_t *val);
int32_t taosStr2Uint8(const char *str, uint8_t *val);

void   *taosResolveCharsetCxt(const void *charsetCxt);
iconv_t taosAcquireConv(SConvBorrow *borrow, ConvType type, void *charsetCxt);
void    taosReleaseConv(SConvBorrow borrow, iconv_t conv, ConvType type);
// Rebuilds the converter slot array of a charset context whose pool was
// reclaimed by LRU. Keep the convUsed claim across rebuild and slot selection
// so the newly opened pool cannot be evicted before the caller borrows a slot.
int32_t taosConvEnsurePool(SConvInfo *info);
// Drops a borrow claim and reclaims idle pools when over budget.
void taosConvReleaseClaim(SConvInfo *info, ConvType type);
const char *taosConvCharset(const void *charsetCxt);
// Validate native-endian UCS-4 without an output charset; returns 0 or an errno value.
int32_t taosValidateUcs4(const void *ucs4, int32_t ucs4Len);
int32_t taosUcs4ToMbs(TdUcs4 *ucs4, int32_t ucs4_max_len, char *mbs, void* charsetCxt);
int32_t taosUcs4ToMbsEx(TdUcs4 *ucs4, int32_t inputLen, char *mbs,
                        int32_t capacity, iconv_t conv);
bool    taosMbsToUcs4(const char *mbs, size_t mbs_len, TdUcs4 *ucs4, int32_t ucs4_max_len, int32_t *len, void* charsetCxt);
bool    taosMbsToUcs4Prefix(const char *mbs, size_t mbsLength, char *ucs4,
                            int32_t ucs4Capacity, int32_t *len,
                            void *charsetCxt);
// Validate the full input and optionally locate a complete prefix within maxBytes.
int32_t taosMbsValidatePrefix(const char *string, int32_t length, int32_t maxBytes,
                              void *charsetCxt, int32_t *prefixBytes);
// Mark character boundaries in a caller-owned length + 1 byte buffer.
int32_t taosMbsCharBoundaries(const char *string, int32_t length,
                              void *charsetCxt, uint8_t *boundaries);
int32_t taosMbsCharOffset(const char *string, size_t length, size_t characters,
                          void *charsetCxt, int32_t *bytes);
int32_t taosMbsToMbs(const char *src, int32_t srcLen, void *srcCharsetCxt,
                     void *dstCharsetCxt, char **ppDst, int32_t *pDstLen);
// Convert a bounded prefix to UTF-8, dropping an incomplete trailing character.
int32_t taosMbsToUtf8Prefix(const char *src, size_t srcLen, void *charsetCxt, char *dst, size_t capacity);
int32_t taosUcs4Compare(TdUcs4 *f1_ucs4, TdUcs4 *f2_ucs4, int32_t bytes);
int32_t taosUcs4Copy(TdUcs4 *target_ucs4, TdUcs4 *source_ucs4, int32_t len_ucs4);
bool    taosValidateEncodec(const char *encodec);
int32_t taosHexEncode(const unsigned char *src, char *dst, int32_t len, int32_t bufSize);
int32_t taosHexDecode(const char *src, char *dst, int32_t len);

int32_t taosWcharWidth(TdWchar wchar);
int32_t taosWcharsWidth(TdWchar *pWchar, int32_t size);
int32_t taosMbToWchar(TdWchar *pWchar, const char *pStr, int32_t size);
int32_t taosMbsToWchars(TdWchar *pWchars, const char *pStrs, int32_t size);
int32_t taosWcharToMb(char *pStr, TdWchar wchar);

char *taosStrCaseStr(const char *str, const char *pattern);

int64_t  taosStr2Int64(const char *str, char **pEnd, int32_t radix);
uint64_t taosStr2UInt64(const char *str, char **pEnd, int32_t radix);
int32_t  taosStr2Int32(const char *str, char **pEnd, int32_t radix);
uint32_t taosStr2UInt32(const char *str, char **pEnd, int32_t radix);
int16_t  taosStr2Int16(const char *str, char **pEnd, int32_t radix);
uint16_t taosStr2UInt16(const char *str, char **pEnd, int32_t radix);
int8_t   taosStr2Int8(const char *str, char **pEnd, int32_t radix);
uint8_t  taosStr2UInt8(const char *str, char **pEnd, int32_t radix);
double   taosStr2Double(const char *str, char **pEnd);
float    taosStr2Float(const char *str, char **pEnd);
int32_t  taosHex2Ascii(const char *z, uint32_t n, void **data, uint32_t *size);
int32_t  taosAscii2Hex(const char *z, uint32_t n, void **data, uint32_t *size);
// int32_t  taosBin2Ascii(const char *z, uint32_t n, void** data, uint32_t* size);
bool isHex(const char *z, uint32_t n);
bool isValidateHex(const char *z, uint32_t n);

typedef struct {
  char   *buf;
  int32_t len;
  int32_t cap;
} TSlice;

void    sliceInit(TSlice *p, char *buf, int32_t cap);
int32_t sliceAppend(TSlice *p, const char *src, int32_t len);
char   *sliceGet(TSlice *p, int32_t *len);

#ifdef TD_ASTRA
static FORCE_INLINE size_t strnlen(const char *s, size_t maxlen) {
  const char *end = (const char *)memchr(s, '\0', maxlen);
  return end ? (size_t)(end - s) : maxlen;
}
#endif

#ifdef __cplusplus
}
#endif

#endif /*_TD_OS_STRING_H_*/
