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

#define ALLOW_FORBID_FUNC
#define _DEFAULT_SOURCE
#include "os.h"

#ifndef DISALLOW_NCHAR_WITHOUT_ICONV
#include "iconv.h"

// Throttles the LRU recency stamp in taosAcquireConv: a clock read per
// converted value is measurable, and coarse recency is enough for eviction.
static threadlocal uint32_t tConvTouch = 0;
#endif

extern int wcwidth(wchar_t c);
extern int wcswidth(const wchar_t *s, size_t n);

char *tstrdup(const char *str) {
  if (str == NULL) {
    terrno = TSDB_CODE_INVALID_PARA;
    return NULL;
  }
#ifdef WINDOWS
  return _strdup(str);
#else
  char *p = strdup(str);
  if (NULL == p) {
    terrno = TSDB_CODE_OUT_OF_MEMORY;
  }
  return p;

#endif
}

#ifdef WINDOWS

// No errors are expected to occur
char *strsep(char **stringp, const char *delim) {
  if (stringp == NULL) {
    terrno = TSDB_CODE_INVALID_PARA;
    return NULL;
  }
  char       *s;
  const char *spanp;
  int32_t     c, sc;
  char       *tok;
  if ((s = *stringp) == NULL) return (NULL);
  if (delim == NULL) {
    terrno = TSDB_CODE_INVALID_PARA;
    return NULL;
  }
  for (tok = s;;) {
    c = *s++;
    spanp = delim;
    do {
      if ((sc = *spanp++) == c) {
        if (c == 0)
          s = NULL;
        else
          s[-1] = 0;
        *stringp = s;
        return (tok);
      }
    } while (sc != 0);
  }
  /* NOTREACHED */
}
/* Duplicate a string, up to at most size characters */
char *taosStrndupi(const char *s, int64_t size) {
  if (s == NULL) return NULL;
  size_t l;
  char  *s2;
  l = strlen(s);
  if (l > size) l = size;
  s2 = malloc(l + 1);
  if (s2) {
    tstrncpy(s2, s, l + 1);
    s2[l] = '\0';
  } else {
    terrno = TSDB_CODE_OUT_OF_MEMORY;
  }
  return s2;
}
/* Copy no more than N characters of SRC to DEST, returning the address of
   the terminating '\0' in DEST, if any, or else DEST + N.  */
char *stpncpy(char *dest, const char *src, int n) {
  if (dest == NULL || src == NULL) {
    terrno = TSDB_CODE_INVALID_PARA;
    return NULL;
  }
  size_t size = strnlen(src, n);
  memcpy(dest, src, size);
  dest += size;
  if (size == n) return dest;
  return memset(dest, '\0', n - size);
}
#elif defined(TD_ASTRA)
/* Copy no more than N characters of SRC to DEST, returning the address of
   the terminating '\0' in DEST, if any, or else DEST + N.  */
char *stpncpy(char *dest, const char *src, int n) {
  if (dest == NULL || src == NULL) { 
    terrno = TSDB_CODE_INVALID_PARA;
    return NULL;
  }
  if (n == 0) {
    return dest;
  }
  char *orig_dest = dest;
  const char *end = (const char *)memchr(src, '\0', n);
  size_t      len = (end != NULL) ? (size_t)(end - src) : n;
  memcpy(dest, src, len);
  if (len < n) {
    memset(dest + len, '\0', n - len);
  }
  return orig_dest + len;
}
char *taosStrndupi(const char *s, int64_t size) {
  if (s == NULL) {
    terrno = TSDB_CODE_INVALID_PARA;
    return NULL;
  }

  const char *end = (const char *)memchr(s, '\0', size);
  size_t      actual_len = (end != NULL) ? (size_t)(end - s) : (size_t)size;

  char *p = (char *)malloc(actual_len + 1);
  if (p == NULL) {
    terrno = TSDB_CODE_OUT_OF_MEMORY;
    return NULL;
  }

  memcpy(p, s, actual_len);
  p[actual_len] = '\0';

  return p;
}
#else
char *taosStrndupi(const char *s, int64_t size) {
  if (s == NULL) {
    return NULL;
  }
  char *p = strndup(s, size);
  if (NULL == p) {
    terrno = TSDB_CODE_OUT_OF_MEMORY;
  }
  return p;
}
#endif

char *tstrndup(const char *str, int64_t size) {
#if defined(WINDOWS) || defined(TD_ASTRA)
  return taosStrndupi(str, size);
#else
  char *p = strndup(str, size);
  if (str != NULL && NULL == p) {
    terrno = TSDB_CODE_OUT_OF_MEMORY;
  }
  return p;

#endif
}

int32_t taosStr2int64(const char *str, int64_t *val) {
  if (str == NULL || val == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  SET_ERRNO(0);
  char   *endptr = NULL;
  int64_t ret = strtoll(str, &endptr, 10);
  if (ERRNO != 0) {
    return TAOS_SYSTEM_ERROR(ERRNO);
  } else {
    if (endptr == str) {
      return TSDB_CODE_INVALID_PARA;
    }
    *val = ret;
    return 0;
  }
}

int32_t taosStr2int32(const char *str, int32_t *val) {
  OS_PARAM_CHECK(str);
  OS_PARAM_CHECK(val);
  int64_t tmp = 0;
  int32_t code = taosStr2int64(str, &tmp);
  if (code) {
    return code;
  } else if (tmp > INT32_MAX || tmp < INT32_MIN) {
    return TAOS_SYSTEM_ERROR(ERANGE);
  } else {
    *val = (int32_t)tmp;
    return 0;
  }
}
int32_t taosStr2int16(const char *str, int16_t *val) {
  OS_PARAM_CHECK(str);
  OS_PARAM_CHECK(val);
  int64_t tmp = 0;
  int32_t code = taosStr2int64(str, &tmp);
  if (code) {
    return code;
  } else if (tmp > INT16_MAX || tmp < INT16_MIN) {
    return TAOS_SYSTEM_ERROR(ERANGE);
  } else {
    *val = (int16_t)tmp;
    return 0;
  }
}

int32_t taosStr2int8(const char *str, int8_t *val) {
  OS_PARAM_CHECK(str);
  OS_PARAM_CHECK(val);
  int64_t tmp = 0;
  int32_t code = taosStr2int64(str, &tmp);
  if (code) {
    return code;
  } else if (tmp > INT8_MAX || tmp < INT8_MIN) {
    return TAOS_SYSTEM_ERROR(ERANGE);
  } else {
    *val = (int8_t)tmp;
    return 0;
  }
}

int32_t taosStr2Uint64(const char *str, uint64_t *val) {
  if (str == NULL || val == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  char *endptr = NULL;
  SET_ERRNO(0);
  uint64_t ret = strtoull(str, &endptr, 10);

  if (ERRNO != 0) {
    return TAOS_SYSTEM_ERROR(ERRNO);
  } else {
    if (endptr == str) {
      return TSDB_CODE_INVALID_PARA;
    }
    *val = ret;
    return 0;
  }
}

int32_t taosStr2Uint32(const char *str, uint32_t *val) {
  OS_PARAM_CHECK(str);
  OS_PARAM_CHECK(val);
  uint64_t tmp = 0;
  int32_t  code = taosStr2Uint64(str, &tmp);
  if (code) {
    return code;
  } else if (tmp > UINT32_MAX) {
    return TAOS_SYSTEM_ERROR(ERANGE);
  } else {
    *val = (int32_t)tmp;
    return 0;
  }
}

int32_t taosStr2Uint16(const char *str, uint16_t *val) {
  OS_PARAM_CHECK(str);
  OS_PARAM_CHECK(val);
  uint64_t tmp = 0;
  int32_t  code = taosStr2Uint64(str, &tmp);
  if (code) {
    return code;
  } else if (tmp > UINT16_MAX) {
    return TAOS_SYSTEM_ERROR(ERANGE);
  } else {
    *val = (int16_t)tmp;
    return 0;
  }
}

int32_t taosStr2Uint8(const char *str, uint8_t *val) {
  OS_PARAM_CHECK(str);
  OS_PARAM_CHECK(val);
  uint64_t tmp = 0;
  int32_t  code = taosStr2Uint64(str, &tmp);
  if (code) {
    return code;
  } else if (tmp > UINT8_MAX) {
    return TAOS_SYSTEM_ERROR(ERANGE);
  } else {
    *val = (int8_t)tmp;
    return 0;
  }
}

int32_t taosUcs4Compare(TdUcs4 *f1_ucs4, TdUcs4 *f2_ucs4, int32_t bytes) {
  if ((f1_ucs4 == NULL || f2_ucs4 == NULL)) {
    return TSDB_CODE_INVALID_PARA;
  }
  for (int32_t i = 0; i + (int32_t)sizeof(TdUcs4) <= bytes; i += sizeof(TdUcs4)) {
    int32_t f1 = *(int32_t *)((char *)f1_ucs4 + i);
    int32_t f2 = *(int32_t *)((char *)f2_ucs4 + i);

    if ((f1 == 0 && f2 != 0) || (f1 != 0 && f2 == 0)) {
      return f1 - f2;
    } else if (f1 == 0 && f2 == 0) {
      return 0;
    }

    if (f1 != f2) {
      return f1 - f2;
    }
  }

  return 0;

  //#if 0
  //  int32_t ucs4_max_len = bytes + 4;
  //  char *f1_mbs = taosMemoryCalloc(bytes, 1);
  //  char *f2_mbs = taosMemoryCalloc(bytes, 1);
  //  if (taosUcs4ToMbs(f1_ucs4, ucs4_max_len, f1_mbs) < 0) {
  //    return -1;
  //  }
  //  if (taosUcs4ToMbs(f2_ucs4, ucs4_max_len, f2_mbs) < 0) {
  //    return -1;
  //  }
  //  int32_t ret = strcmp(f1_mbs, f2_mbs);
  //  taosMemoryFree(f1_mbs);
  //  taosMemoryFree(f2_mbs);
  //  return ret;
  //#endif
}

#if 0
int32_t tasoUcs4Copy(TdUcs4 *target_ucs4, TdUcs4 *source_ucs4, int32_t len_ucs4) {
  if (target_ucs4 == NULL || source_ucs4 == NULL || len_ucs4 <= 0) {
    return TSDB_CODE_INVALID_PARA;
  }
#ifndef TD_ASTRA
  if (taosMemorySize(target_ucs4) < len_ucs4 * sizeof(TdUcs4)) {
    terrno = TSDB_CODE_INVALID_PARA;
    return terrno;
  }

  (void)memcpy(target_ucs4, source_ucs4, len_ucs4 * sizeof(TdUcs4));

  return TSDB_CODE_SUCCESS;
#else
  return TSDB_CODE_APP_ERROR;
#endif
}
#endif 

// The single owner of the charset-context fallback rule: an explicit context
// wins, otherwise the process-wide tsCharsetCxt is used. A NULL result means
// conversion sites fall back to DEFAULT_MBS_ENCODEC.
void *taosResolveCharsetCxt(const void *charsetCxt) {
  return charsetCxt ? (void *)charsetCxt : atomic_load_ptr(&tsCharsetCxt);
}

static inline void taosConvFreeLock(SConvInfo *info) {
  for (uint32_t i = 1;
       atomic_val_compare_exchange_32(&info->freeLock, 0, 1) != 0; ++i) {
    if (i % 1000 == 0) {
      (void)sched_yield();
    }
  }
}

static inline void taosConvFreeUnlock(SConvInfo *info) {
  (void)atomic_exchange_32(&info->freeLock, 0);
}

static inline void taosConvFreePushLocked(SConv **head, SConv *slot) {
  slot->next = *head;
  *head = slot;
}

#ifndef DISALLOW_NCHAR_WITHOUT_ICONV
static iconv_t taosOpenConvHandle(ConvType type, const char *charset) {
  return type == M2C ? iconv_open(DEFAULT_UNICODE_ENCODEC, charset)
                     : iconv_open(charset, DEFAULT_UNICODE_ENCODEC);
}
#endif

iconv_t taosAcquireConv(SConvBorrow *borrow, ConvType type, void *charsetCxt) {
  if (borrow == NULL) {
    terrno = TSDB_CODE_INVALID_PARA;
    return (iconv_t)NULL;
  }

  borrow->pool = NULL;
  borrow->slot = NULL;

#ifndef DISALLOW_NCHAR_WITHOUT_ICONV
  int32_t retryLimit = 100, i = 0;

  SConvInfo *info = (SConvInfo *)taosResolveCharsetCxt(charsetCxt);
  if (info == NULL) {
    iconv_t conv = taosOpenConvHandle(type, DEFAULT_MBS_ENCODEC);
    if (conv == (iconv_t)-1) {
      terrno = TAOS_SYSTEM_ERROR(ERRNO);
    }
    return conv;
  }

retry:
  while (true) {
    if (i++ >= retryLimit) {
      uError("taosAcquireConv retry limit reached");
      terrno = TSDB_CODE_APP_ERROR;
      return (iconv_t)-1;
    }

    // Claim a slot before reading the pool state. LRU eviction only reclaims a
    // pool while both convUsed counters are zero, so the claim doubles as the
    // acquire window: the evictor stores CLOSING before loading the counters,
    // while this thread loads the state after claiming. Both sides use full
    // barriers (atomic_add_fetch / atomic_exchange), so either the evictor sees
    // the claim or this thread sees CLOSING -- they cannot both pass.
    int32_t used = atomic_add_fetch_32(&info->convUsed[type], 1);
    // Keep the claim across rebuild so the new pool cannot be evicted before
    // this borrower reaches its slot.
    if (taosConvLoad32(&info->state) != CONV_POOL_READY) {
      int32_t code = taosConvEnsurePool(info);
      if (code != TSDB_CODE_SUCCESS) {
        taosConvReleaseClaim(info, type);
        terrno = code;
        return (iconv_t)-1;
      }
    }
    if (used > info->gConvMaxNum[type]) {
      taosConvReleaseClaim(info, type);
      (void)sched_yield();
      continue;
    }

    break;
  }

  taosConvFreeLock(info);
  SConv **head = &info->freeList[type];
  if (*head == NULL) {
    head = &info->retryList[type];
  }
  SConv *slot = *head;
  if (slot != NULL) {
    *head = slot->next;
  } else if (info->openCount[type] < info->gConvMaxNum[type]) {
    slot = &info->gConv[type][info->openCount[type]++];
  }
  taosConvFreeUnlock(info);

  if (slot == NULL) {
    taosConvReleaseClaim(info, type);
    goto retry;
  }

  if (slot->conv == NULL) {
    iconv_t conv = taosOpenConvHandle(type, info->charset);
    if ((iconv_t)-1 == conv) {
      int32_t code = TAOS_SYSTEM_ERROR(ERRNO);
      taosConvFreeLock(info);
      taosConvFreePushLocked(&info->retryList[type], slot);
      taosConvFreeUnlock(info);
      taosConvReleaseClaim(info, type);
      terrno = code;
      return (iconv_t)-1;
    }
    slot->conv = conv;
  }

  // A per-value clock read is measurable on the insert path; LRU only needs
  // coarse recency, so refresh at most once every 64 borrows per thread.
  if ((++tConvTouch & 0x3F) == 0) {
    atomic_store_64(&info->lastUse, taosGetTimestampUs());
  }
  borrow->pool = info;
  borrow->slot = slot;
  return slot->conv;
#else
  terrno = TSDB_CODE_APP_ERROR;
  return (iconv_t)-1;
#endif
}

void taosReleaseConv(SConvBorrow borrow, iconv_t conv, ConvType type) {
#ifndef DISALLOW_NCHAR_WITHOUT_ICONV
  if (borrow.pool == NULL) {
    (void)iconv_close(conv);
    return;
  }

  SConvInfo *info = borrow.pool;

  // Return the converter to the idle free list (O(1)).
  taosConvFreeLock(info);
  taosConvFreePushLocked(&info->freeList[type], borrow.slot);
  taosConvFreeUnlock(info);

  taosConvReleaseClaim(info, type);
#endif
}

#define CONV_ERROR_BYTES 16

const char *taosConvCharset(const void *charsetCxt) {
  // Keep diagnostic charset names aligned with taosAcquireConv's fallback.
  const SConvInfo *info = (SConvInfo *)taosResolveCharsetCxt(charsetCxt);
  return info != NULL ? info->charset : DEFAULT_MBS_ENCODEC;
}

// Log every conversion failure with its direction, charset, and an input
// prefix to make malformed data diagnosable.
static void taosLogConvError(ConvType type, void *charsetCxt,
                             const void *input, size_t inputLen) {
  static const char hex[] = "0123456789ABCDEF";
  char              bytes[CONV_ERROR_BYTES * 3] = {0};
  const uint8_t    *src = (const uint8_t *)input;
  size_t            num = TMIN(inputLen, CONV_ERROR_BYTES);
  size_t            pos = 0;

  for (size_t i = 0; i < num; ++i) {
    if (i > 0) bytes[pos++] = ' ';
    bytes[pos++] = hex[src[i] >> 4];
    bytes[pos++] = hex[src[i] & 0x0F];
  }
  bytes[pos] = 0;

  uError("charset conversion failed, direction:%s, charset:%s, "
         "bytes:%s%s",
         type == M2C ? "VARCHAR->NCHAR" : "NCHAR->VARCHAR",
         taosConvCharset(charsetCxt), bytes,
         inputLen > num ? " ..." : "");
}

int32_t taosValidateUcs4(const void *ucs4, int32_t ucs4Len) {
  if (ucs4Len < 0 || (ucs4 == NULL && ucs4Len != 0) || ucs4Len % (int32_t)sizeof(TdUcs4) != 0) {
    return EINVAL;
  }

  const char *bytes = ucs4;
  int32_t numOfCodePoints = ucs4Len / (int32_t)sizeof(TdUcs4);
  for (int32_t i = 0; i < numOfCodePoints; ++i) {
    uint32_t codePoint = 0;
    (void)memcpy(&codePoint, bytes + i * sizeof(TdUcs4), sizeof(codePoint));
    if (codePoint > 0x10FFFF || (codePoint >= 0xD800 && codePoint <= 0xDFFF)) {
      return EILSEQ;
    }
  }

  return 0;
}

static bool taosMbsToUcs4Impl(const char *mbs, size_t mbsLength, char *ucs4,
                              int32_t ucs4Capacity, int32_t *len,
                              void *charsetCxt, bool truncate) {
  if (ucs4Capacity == 0 || (truncate && mbsLength == 0)) {
    if (truncate && len != NULL) {
      *len = 0;
    }
    return true;
  }
  if (ucs4Capacity < 0 || mbs == NULL || ucs4 == NULL) {
    terrno = TSDB_CODE_INVALID_PARA;
    return false;
  }
#ifdef DISALLOW_NCHAR_WITHOUT_ICONV
  printf("Nchar cannot be read and written without iconv, please install iconv library and recompile.\n");
  terrno = TSDB_CODE_APP_ERROR;
  return false;
#else
  if (!truncate) {
    (void)memset(ucs4, 0, ucs4Capacity);
  }

  SConvBorrow borrow;
  iconv_t conv = taosAcquireConv(&borrow, M2C, charsetCxt);
  if ((iconv_t)-1 == conv) {
    return false;
  }

  // Each value starts in the initial state, regardless of the last borrower.
  (void)iconv(conv, NULL, NULL, NULL, NULL);
  char  *in = (char *)mbs;
  char  *out = ucs4;
  size_t inLeft = mbsLength;
  size_t outLeft = ucs4Capacity;
  size_t result = iconv(conv, &in, &inLeft, &out, &outLeft);
  int32_t osError = result == (size_t)-1 ? ERRNO : 0;
  const bool flush = truncate ? outLeft != 0 : osError == 0;
  if (flush) {
    // A decoder can buffer a valid character while inspecting the suffix.
    result = iconv(conv, NULL, NULL, &out, &outLeft);
    if (result == (size_t)-1 && osError == 0) {
      osError = ERRNO;
    }
  }

  // Some iconv implementations inspect the next byte before reporting E2BIG.
  bool failed = osError != 0 && (!truncate || outLeft != 0);
  if (failed) {
    terrno = TAOS_SYSTEM_ERROR(osError);
    taosLogConvError(M2C, charsetCxt, in, inLeft);
  }
  if (truncate && (!flush || result == (size_t)-1)) {
    (void)iconv(conv, NULL, NULL, NULL, NULL);
  }

  taosReleaseConv(borrow, conv, M2C);
  if (failed) {
    return false;
  }
  int32_t convertedLen = (int32_t)(ucs4Capacity - outLeft);
  if (truncate) {
    // Some iconv implementations write values outside the Unicode range.
    int32_t errnoCode = taosValidateUcs4(ucs4, convertedLen);
    if (errnoCode != 0) {
      terrno = TAOS_SYSTEM_ERROR(errnoCode);
      taosLogConvError(M2C, charsetCxt, mbs, mbsLength - inLeft);
      return false;
    }
  }
  if (len != NULL) {
    *len = convertedLen;
    if (*len < 0) {
      // can not happen
      terrno = TSDB_CODE_APP_ERROR;
      return false;
    }
  }

  return true;
#endif
}

bool taosMbsToUcs4(const char *mbs, size_t mbsLength, TdUcs4 *ucs4,
                   int32_t ucs4Capacity, int32_t *len, void *charsetCxt) {
  return taosMbsToUcs4Impl(mbs, mbsLength, (char *)ucs4, ucs4Capacity, len,
                           charsetCxt, false);
}

// Decode only as many complete UCS-4 characters as fit in the destination.
bool taosMbsToUcs4Prefix(const char *mbs, size_t mbsLength, char *ucs4,
                         int32_t ucs4Capacity, int32_t *len, void *charsetCxt) {
  if (ucs4Capacity < 0 || ucs4Capacity % (int32_t)sizeof(TdUcs4) != 0) {
    terrno = TSDB_CODE_INVALID_PARA;
    return false;
  }
  return taosMbsToUcs4Impl(mbs, mbsLength, ucs4, ucs4Capacity, len, charsetCxt,
                           true);
}

int32_t taosMbsValidatePrefix(const char *string, int32_t length, int32_t maxBytes,
                              void *charsetCxt, int32_t *prefixBytes) {
  if (string == NULL || length < 0 || maxBytes < 0) return TSDB_CODE_INVALID_PARA;
  if (prefixBytes != NULL) *prefixBytes = 0;
  if (length == 0) return TSDB_CODE_SUCCESS;
#ifdef DISALLOW_NCHAR_WITHOUT_ICONV
  return TSDB_CODE_CHARSET_CONVERT_ERROR;
#else
  SConvBorrow borrow;
  iconv_t conv = taosAcquireConv(&borrow, M2C, charsetCxt);
  if (conv == (iconv_t)-1) return terrno;
  (void)iconv(conv, NULL, NULL, NULL, NULL);
  char *cursor = (char *)string;
  size_t remaining = length;
  int32_t code = TSDB_CODE_SUCCESS;
  bool flush = false;
  for (;;) {
    TdUcs4 buffer[64];
    char *out = (char *)buffer;
    size_t space = sizeof(buffer);
    size_t before = remaining;
    size_t result = flush ? iconv(conv, NULL, NULL, &out, &space)
                          : iconv(conv, &cursor, &remaining, &out, &space);
    int32_t error = result == (size_t)-1 ? ERRNO : 0;
    int32_t written = sizeof(buffer) - space;
    if (taosValidateUcs4(buffer, written) != 0 ||
        (error != 0 && error != E2BIG) ||
        (error == 0 && !flush && remaining > 0) ||
        (error == E2BIG && written == 0 && before == remaining)) {
      code = TSDB_CODE_CHARSET_CONVERT_ERROR;
      break;
    }
    if (flush && error == 0) break;
    if (!flush && remaining == 0) flush = true;
  }
  if (code == TSDB_CODE_SUCCESS && prefixBytes != NULL) {
    (void)iconv(conv, NULL, NULL, NULL, NULL);
    cursor = (char *)string;
    remaining = TMIN(length, maxBytes);
    while (remaining > 0) {
      TdUcs4 buffer[64];
      char *out = (char *)buffer;
      size_t space = sizeof(buffer);
      size_t before = remaining;
      size_t result = iconv(conv, &cursor, &remaining, &out, &space);
      int32_t error = result == (size_t)-1 ? ERRNO : 0;
      if (error == EINVAL) break;
      if ((error != 0 && error != E2BIG) ||
          (before == remaining && space == sizeof(buffer))) {
        code = TSDB_CODE_CHARSET_CONVERT_ERROR;
        break;
      }
    }
    *prefixBytes = cursor - string;
  }
  (void)iconv(conv, NULL, NULL, NULL, NULL);
  taosReleaseConv(borrow, conv, M2C);
  return code;
#endif
}

// if success, return the number of bytes written to mbs ( >= 0)
// otherwise return error code ( < 0)
static int32_t taosUcs4ToMbsImpl(TdUcs4 *ucs4, int32_t ucs4_max_len,
                                  char *mbs, void *charsetCxt,
                                  bool logError) {
  if (ucs4_max_len == 0) {
    return 0;
  }
  if (ucs4_max_len < 0 || ucs4 == NULL || mbs == NULL) {
    terrno = TSDB_CODE_INVALID_PARA;
    return terrno;
  }
#ifdef DISALLOW_NCHAR_WITHOUT_ICONV
  printf("Nchar cannot be read and written without iconv, please install iconv library and recompile.\n");
  terrno = TSDB_CODE_APP_ERROR;
  return terrno;
#else

  int32_t errnoCode = taosValidateUcs4(ucs4, ucs4_max_len);
  if (errnoCode != 0) {
    terrno = TAOS_SYSTEM_ERROR(errnoCode);
    return terrno;
  }

  SConvBorrow borrow;
  int32_t code = 0;
  iconv_t conv = taosAcquireConv(&borrow, C2M, charsetCxt);
  if ((iconv_t)-1 == conv) {
    return terrno;
  }

  (void)iconv(conv, NULL, NULL, NULL, NULL);
  size_t ucs4_input_len = ucs4_max_len;
  size_t outLen = ucs4_max_len;
  if (iconv(conv, (char **)&ucs4, &ucs4_input_len, &mbs, &outLen) == -1 ||
      iconv(conv, NULL, NULL, &mbs, &outLen) == -1) {
    int32_t osError = ERRNO;
    code = TAOS_SYSTEM_ERROR(osError);
    if (logError) {
      taosLogConvError(C2M, charsetCxt, ucs4, ucs4_input_len);
    }
    taosReleaseConv(borrow, conv, C2M);
    terrno = code;
    return code;
  }

  taosReleaseConv(borrow, conv, C2M);

  return (int32_t)(ucs4_max_len - outLen);
#endif
}

int32_t taosUcs4ToMbs(TdUcs4 *ucs4, int32_t ucs4_max_len, char *mbs,
                       void *charsetCxt) {
  return taosUcs4ToMbsImpl(ucs4, ucs4_max_len, mbs, charsetCxt, true);
}

// Locate a character boundary in the original byte stream, preserving alternate
// and stateful encodings instead of computing offsets by re-encoding a prefix.
int32_t taosMbsCharBoundaries(const char *string, int32_t length,
                              void *charsetCxt, uint8_t *boundaries) {
  if (string == NULL || boundaries == NULL || length < 0) {
    return TSDB_CODE_INVALID_PARA;
  }
  memset(boundaries, 0, (size_t)length + 1);
  boundaries[0] = 1;
  if (length == 0) return TSDB_CODE_SUCCESS;
#ifdef DISALLOW_NCHAR_WITHOUT_ICONV
  return TSDB_CODE_CHARSET_CONVERT_ERROR;
#else
  SConvBorrow borrow;
  iconv_t conv = taosAcquireConv(&borrow, M2C, charsetCxt);
  if (conv == (iconv_t)-1) return TSDB_CODE_CHARSET_CONVERT_ERROR;
  (void)iconv(conv, NULL, NULL, NULL, NULL);
  char *cursor = (char *)string;
  size_t remaining = length;
  int32_t code = TSDB_CODE_SUCCESS;
  while (remaining > 0) {
    TdUcs4 scalar = 0;
    char *out = (char *)&scalar;
    size_t space = sizeof(scalar);
    size_t before = remaining;
    size_t result = iconv(conv, &cursor, &remaining, &out, &space);
    if (space != 0 || remaining == before ||
        (result == (size_t)-1 && ERRNO != E2BIG)) {
      code = TSDB_CODE_CHARSET_CONVERT_ERROR;
      break;
    }
    boundaries[cursor - string] = 1;
  }
  (void)iconv(conv, NULL, NULL, NULL, NULL);
  taosReleaseConv(borrow, conv, M2C);
  return code;
#endif
}

int32_t taosMbsCharOffset(const char *string, size_t length, size_t characters,
                          void *charsetCxt, int32_t *bytes) {
  if (string == NULL || bytes == NULL || length > INT32_MAX) return TSDB_CODE_INVALID_PARA;
  if (characters == 0) {
    *bytes = 0;
    return TSDB_CODE_SUCCESS;
  }
  if (length == 0) return TSDB_CODE_CHARSET_CONVERT_ERROR;
#ifdef DISALLOW_NCHAR_WITHOUT_ICONV
  return TSDB_CODE_CHARSET_CONVERT_ERROR;
#else
  SConvBorrow borrow;
  iconv_t conv = taosAcquireConv(&borrow, M2C, charsetCxt);
  if (conv == (iconv_t)-1) return TSDB_CODE_CHARSET_CONVERT_ERROR;
  (void)iconv(conv, NULL, NULL, NULL, NULL);
  char *cursor = (char *)string;
  size_t remaining = length;
  int32_t code = 0;
  for (size_t i = 0; i < characters; ++i) {
    TdUcs4 scalar = 0;
    char *out = (char *)&scalar;
    size_t space = sizeof(scalar);
    size_t result = iconv(conv, &cursor, &remaining, &out, &space);
    if (space != 0 || (result == (size_t)-1 && ERRNO != E2BIG)) {
      code = TSDB_CODE_CHARSET_CONVERT_ERROR;
      break;
    }
  }
  *bytes = (int32_t)(cursor - string);
  (void)iconv(conv, NULL, NULL, NULL, NULL);
  taosReleaseConv(borrow, conv, M2C);
  return code;
#endif
}

int32_t taosMbsToUtf8Prefix(const char *src, size_t srcLen, void *charsetCxt, char *dst, size_t capacity) {
  if (src == NULL || dst == NULL || capacity == 0 || capacity > INT32_MAX) return TSDB_CODE_INVALID_PARA;
  dst[0] = '\0';
  const char *charset = taosConvCharset(charsetCxt);
  if (strcasecmp(charset, "UTF-8") == 0 || strcasecmp(charset, "UTF8") == 0) {
    size_t len = 0;
    while (len < srcLen && len < capacity - 1) {
      const uint8_t *next = (const uint8_t *)src + len;
      uint8_t first = next[0];
      size_t width = first < 0x80 ? 1 : (first >= 0xc2 && first <= 0xdf ? 2 :
                     (first >= 0xe0 && first <= 0xef ? 3 : (first >= 0xf0 && first <= 0xf4 ? 4 : 0)));
      if (width == 0 || width > srcLen - len || width > capacity - 1 - len) break;
      bool valid = true;
      for (size_t i = 1; i < width; ++i) {
        if (next[i] < 0x80 || next[i] > 0xbf) valid = false;
      }
      // Reject overlong sequences, surrogates and values above U+10FFFF.
      if (width >= 3 && ((first == 0xe0 && next[1] < 0xa0) || (first == 0xed && next[1] >= 0xa0) ||
                        (first == 0xf0 && next[1] < 0x90) || (first == 0xf4 && next[1] >= 0x90))) valid = false;
      if (!valid) break;
      memcpy(dst + len, next, width);
      len += width;
    }
    dst[len] = '\0';
    return (int32_t)len;
  }
#ifdef DISALLOW_NCHAR_WITHOUT_ICONV
  // Without charset conversion support, retain only the safe ASCII prefix.
  size_t len = 0;
  while (len < srcLen && len < capacity - 1 && (uint8_t)src[len] < 0x80) {
    dst[len] = src[len];
    ++len;
  }
  dst[len] = '\0';
  return (int32_t)len;
#else
  iconv_t conv = iconv_open("UTF-8", charset);
  if (conv == (iconv_t)-1) return TSDB_CODE_CHARSET_CONVERT_ERROR;
  char *input = (char *)src;
  char *output = dst;
  size_t available = capacity - 1;
  size_t result = iconv(conv, &input, &srcLen, &output, &available);
  int32_t error = result == (size_t)-1 ? ERRNO : 0;
  if (available > 0 && (error == 0 || error == EINVAL || error == E2BIG || error == EILSEQ)) {
    result = iconv(conv, NULL, NULL, &output, &available);
    if (result == (size_t)-1 && ERRNO != E2BIG) error = ERRNO;
  }
  (void)iconv_close(conv);
  *output = '\0';
  // Both input and output limits may end within a character. iconv leaves
  // that character unconsumed, so the converted prefix is still valid UTF-8.
  if (error != 0 && error != EINVAL && error != E2BIG && error != EILSEQ) {
    dst[0] = '\0';
    return TSDB_CODE_CHARSET_CONVERT_ERROR;
  }
  return (int32_t)(output - dst);
#endif
}

// Convert MBS between charset contexts through UCS-4. On success, *ppDst is a
// newly allocated NUL-terminated buffer owned by the caller and *pDstLen, when
// provided, excludes the terminator. The fixed destination capacity supports
// charsets encoding each code point in at most four bytes; overflow is logged.
int32_t taosMbsToMbs(const char *src, int32_t srcLen, void *srcCharsetCxt,
                     void *dstCharsetCxt, char **ppDst, int32_t *pDstLen) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t ucs4Len = 0;
  int32_t dstLen = 0;
  TdUcs4 *ucs4 = NULL;
  char   *dst = NULL;

  if (ppDst == NULL) {
    code = TSDB_CODE_INVALID_PARA;
    goto _exit;
  }

  *ppDst = NULL;
  if (pDstLen != NULL) {
    *pDstLen = 0;
  }
  if (src == NULL || srcLen < 0 ||
      srcLen > INT32_MAX / (int32_t)sizeof(TdUcs4) - 1) {
    code = TSDB_CODE_INVALID_PARA;
    goto _exit;
  }

  int32_t ucs4Cap = (srcLen + 1) * (int32_t)sizeof(TdUcs4);
  ucs4 = taosMemoryMalloc(ucs4Cap);
  if (ucs4 == NULL) {
    code = terrno != TSDB_CODE_SUCCESS ? terrno : TSDB_CODE_OUT_OF_MEMORY;
    goto _exit;
  }

  if (!taosMbsToUcs4(src, srcLen, ucs4, ucs4Cap, &ucs4Len,
                     srcCharsetCxt)) {
    code = TSDB_CODE_CHARSET_CONVERT_ERROR;
    goto _exit;
  }

  // UCS-4 uses 4 bytes per code point. This fixed-size destination therefore
  // supports only charsets whose encoded representation has the same maximum.
  dst = taosMemoryMalloc(ucs4Len + 1);
  if (dst == NULL) {
    code = terrno != TSDB_CODE_SUCCESS ? terrno : TSDB_CODE_OUT_OF_MEMORY;
    goto _exit;
  }

  dstLen = taosUcs4ToMbsImpl(ucs4, ucs4Len, dst, dstCharsetCxt, false);
  if (dstLen < 0) {
    taosLogConvError(C2M, dstCharsetCxt, ucs4, ucs4Len);
    code = TSDB_CODE_CHARSET_CONVERT_ERROR;
    goto _exit;
  }

  dst[dstLen] = '\0';
  *ppDst = dst;
  dst = NULL;
  if (pDstLen != NULL) {
    *pDstLen = dstLen;
  }

_exit:
  taosMemoryFree(ucs4);
  taosMemoryFree(dst);
  if (code != TSDB_CODE_SUCCESS) {
    terrno = code;
  }
  return code;
}


// if success, return the number of bytes written to mbs ( >= 0)
// otherwise return error code ( < 0)
int32_t taosUcs4ToMbsEx(TdUcs4 *ucs4, int32_t inputLen, char *mbs,
                        int32_t capacity, iconv_t conv) {
  if (inputLen == 0) {
    return 0;
  }
  if (inputLen < 0 || capacity < 0 || ucs4 == NULL || mbs == NULL) {
    terrno = TSDB_CODE_INVALID_PARA;
    return terrno;
  }
#ifdef DISALLOW_NCHAR_WITHOUT_ICONV
  printf("Nchar cannot be read and written without iconv, please install iconv library and recompile.\n");
  terrno = TSDB_CODE_APP_ERROR;
  return terrno;
#else

  int32_t errnoCode = taosValidateUcs4(ucs4, inputLen);
  if (errnoCode != 0) {
    terrno = TAOS_SYSTEM_ERROR(errnoCode);
    return terrno;
  }

  // The client can hold one descriptor while converting multiple rows.
  (void)iconv(conv, NULL, NULL, NULL, NULL);
  size_t ucs4_input_len = inputLen;
  size_t outLen = capacity;
  if (iconv(conv, (char **)&ucs4, &ucs4_input_len, &mbs, &outLen) == -1 ||
      iconv(conv, NULL, NULL, &mbs, &outLen) == -1) {
    terrno = TAOS_SYSTEM_ERROR(ERRNO);
    return terrno;
  }

  return capacity - (int32_t)outLen;
#endif
}

bool taosValidateEncodec(const char *encodec) {
  if (encodec == NULL) {
    terrno = TSDB_CODE_INVALID_PARA;
    return false;
  }
#ifdef DISALLOW_NCHAR_WITHOUT_ICONV
  printf("Nchar cannot be read and written without iconv, please install iconv library and recompile.\n");
  terrno = TSDB_CODE_APP_ERROR;
  return false;
#else
  iconv_t cd = iconv_open(encodec, DEFAULT_UNICODE_ENCODEC);
  if (cd == (iconv_t)(-1)) {
    terrno = TAOS_SYSTEM_ERROR(ERRNO);
    return false;
  }

  (void)iconv_close(cd);
  return true;
#endif
}

int32_t taosUcs4len(TdUcs4 *ucs4) {
  TdUcs4 *wstr = (TdUcs4 *)ucs4;
  if (NULL == wstr) {
    return 0;
  }

  int32_t n = 0;
  while (1) {
    if (0 == *wstr++) {
      break;
    }
    n++;
  }

  return n;
}

// dst buffer size should be at least 2*len + 1
int32_t taosHexEncode(const unsigned char *src, char *dst, int32_t len, int32_t bufSize) {
  if (!dst || !src || bufSize <= 0) {
    terrno = TSDB_CODE_INVALID_PARA;
    return terrno;
  }

  for (int32_t i = 0; i < len; ++i) {
    (void)snprintf(dst + i * 2, bufSize - i * 2, "%02x", src[i]);
  }

  return 0;
}

int32_t taosHexDecode(const char *src, char *dst, int32_t len) {
  if (!src || !dst || len <= 0) {
    terrno = TSDB_CODE_INVALID_PARA;
    return terrno;
  }

  uint8_t hn, ln, out;
  for (int i = 0, j = 0; i < len * 2; i += 2, ++j) {
    hn = src[i] > '9' ? src[i] - 'a' + 10 : src[i] - '0';
    ln = src[i + 1] > '9' ? src[i + 1] - 'a' + 10 : src[i + 1] - '0';

    out = (hn << 4) | ln;
    (void)memcpy(dst + j, &out, 1);
  }

  return 0;
}

#ifdef TD_ASTRA
#include <wchar.h>
#include <stdbool.h>
#include <stdint.h>

typedef struct {
    uint32_t start;
    uint32_t end;
} SUnicodeRange;

static const SUnicodeRange __eaw_ranges[] = {
    {0x1100, 0x115F},   {0x2329, 0x232A}, {0x2E80, 0x303E}, {0x3040, 0xA4CF},
    {0xAC00, 0xD7AF},   {0xF900, 0xFAFF}, {0xFE10, 0xFE19}, {0x20000, 0x2FFFD},
    {0x30000, 0x3FFFD}, {0xFF00, 0xFFEF}, {0xA000, 0xA48F}, {0x13A0, 0x13FF}
};

static const int __n_eaw_ranges = sizeof(__eaw_ranges) / sizeof(__eaw_ranges[0]);

static bool isEawWideChar(wchar_t code_point) {
    int low = 0;
    int high = __n_eaw_ranges - 1;

    while (low <= high) {
        int mid = (low + high) / 2;
        if (code_point < __eaw_ranges[mid].start) {
            high = mid - 1;
        } else if (code_point > __eaw_ranges[mid].end) {
            low = mid + 1;
        } else {
            return true;
        }
    }
    return false;
}

int wcwidth(wchar_t c) {
    if (c < 0x20 || (c >= 0x7F && c <= 0x9F)) {
        return 0;
    }
    if (isEawWideChar(c)) {
        return 2;
    }
    if (c >= 0x0300 && c <= 0x036F) {
        return 0;
    }
    return 1;
}

#endif

int32_t taosWcharWidth(TdWchar wchar) { return wcwidth(wchar); }

int32_t taosWcharsWidth(TdWchar *pWchar, int32_t size) {
  if (pWchar == NULL || size <= 0) {
    terrno = TSDB_CODE_INVALID_PARA;
    return terrno;
  }
#ifndef TD_ASTRA
  return wcswidth(pWchar, size);
#else
  int32_t width = 0;
  for (int32_t i = 0; i < size; ++i) {
    width += wcwidth(pWchar[i]);
  }
  return width;
#endif
}

int32_t taosMbToWchar(TdWchar *pWchar, const char *pStr, int32_t size) {
  if (pWchar == NULL || pStr == NULL || size <= 0) {
    terrno = TSDB_CODE_INVALID_PARA;
    return terrno;
  }
#ifndef TD_ASTRA
  return mbtowc(pWchar, pStr, size);
#else
  return mbrtowc(pWchar, &pStr, size, NULL);
#endif
}

#ifdef TD_ASTRA
size_t mbstowcs(wchar_t *dest, const char *src, size_t n) {
  if (src == NULL) {
    return 0;
  }

  size_t count = 0;
  int    result;
  while (*src && count < n) {
    result = mbrtowc(dest, src, MB_CUR_MAX, NULL);
    if (result == -1 || result == 0) {
      return -1;
    }
    src += result;
    dest++;
    count++;
  }

  if (count < n) {
    *dest = L'\0';
  }
  return count;
}
#endif

int32_t taosMbsToWchars(TdWchar *pWchars, const char *pStrs, int32_t size) {
  if (pWchars == NULL || pStrs == NULL || size <= 0) {
    terrno = TSDB_CODE_INVALID_PARA;
    return terrno;
  }
  return mbstowcs(pWchars, pStrs, size);
}

int32_t taosWcharToMb(char *pStr, TdWchar wchar) {
  OS_PARAM_CHECK(pStr);
#ifndef TD_ASTRA
  return wctomb(pStr, wchar);
#else
  return wcrtomb(pStr, wchar, NULL);
#endif
}

char *taosStrCaseStr(const char *str, const char *pattern) {
  if (str == NULL) {
    terrno = TSDB_CODE_INVALID_PARA;
    return NULL;
  }
  if (!pattern || !*pattern) return (char *)str;

  size_t i;
  for (; *str; str++) {
    if (toupper(*str) == toupper(*pattern)) {
      for (i = 1;; i++) {
        if (!pattern[i]) return (char *)str;
        if (toupper(str[i]) != toupper(pattern[i])) break;
      }
    }
  }
  return NULL;
}

int64_t taosStr2Int64(const char *str, char **pEnd, int32_t radix) {
  if (str == NULL) {
    terrno = TSDB_CODE_INVALID_PARA;
    return 0;
  }
  int64_t tmp = strtoll(str, pEnd, radix);
#if defined(DARWIN) || defined(_ALPINE)
  if (ERRNO == EINVAL) SET_ERRNO(0);
#endif
  return tmp;
}

uint64_t taosStr2UInt64(const char *str, char **pEnd, int32_t radix) {
  if (str == NULL) {
    terrno = TSDB_CODE_INVALID_PARA;
    return 0;
  }
  uint64_t tmp = strtoull(str, pEnd, radix);
#if defined(DARWIN) || defined(_ALPINE)
  if (ERRNO == EINVAL) SET_ERRNO(0);
#endif
  return tmp;
}

int32_t taosStr2Int32(const char *str, char **pEnd, int32_t radix) {
  if (str == NULL) {
    terrno = TSDB_CODE_INVALID_PARA;
    return 0;
  }
  /* Parse through 64 bits: on Windows (LLP64) strtol() is a 32-bit parse, so a
   * value such as the connection id 0xcb03f7f1 saturated to LONG_MAX instead of
   * keeping its bit pattern. */
  int64_t tmp = strtoll(str, pEnd, radix);
#if defined(DARWIN) || defined(_ALPINE)
  if (ERRNO == EINVAL) SET_ERRNO(0);
#endif
  return (int32_t)tmp;
}

uint32_t taosStr2UInt32(const char *str, char **pEnd, int32_t radix) {
  if (str == NULL) {
    terrno = TSDB_CODE_INVALID_PARA;
    return 0;
  }
  uint64_t tmp = strtoull(str, pEnd, radix);
#if defined(DARWIN) || defined(_ALPINE)
  if (ERRNO == EINVAL) SET_ERRNO(0);
#endif
  return (uint32_t)tmp;
}

int16_t taosStr2Int16(const char *str, char **pEnd, int32_t radix) {
  if (str == NULL) {
    terrno = TSDB_CODE_INVALID_PARA;
    return 0;
  }
  int32_t tmp = strtol(str, pEnd, radix);
#if defined(DARWIN) || defined(_ALPINE)
  if (ERRNO == EINVAL) SET_ERRNO(0);
#endif
  return (int16_t)tmp;
}

uint16_t taosStr2UInt16(const char *str, char **pEnd, int32_t radix) {
  if (str == NULL) {
    terrno = TSDB_CODE_INVALID_PARA;
    return 0;
  }
  uint32_t tmp = strtoul(str, pEnd, radix);
#if defined(DARWIN) || defined(_ALPINE)
  if (ERRNO == EINVAL) SET_ERRNO(0);
#endif
  return (uint16_t)tmp;
}

int8_t taosStr2Int8(const char *str, char **pEnd, int32_t radix) {
  if (str == NULL) {
    terrno = TSDB_CODE_INVALID_PARA;
    return 0;
  }
  int32_t tmp = strtol(str, pEnd, radix);
  return tmp;
}

uint8_t taosStr2UInt8(const char *str, char **pEnd, int32_t radix) {
  if (str == NULL) {
    terrno = TSDB_CODE_INVALID_PARA;
    return 0;
  }
  uint32_t tmp = strtoul(str, pEnd, radix);
#if defined(DARWIN) || defined(_ALPINE)
  if (ERRNO == EINVAL) SET_ERRNO(0);
#endif
  return tmp;
}

double taosStr2Double(const char *str, char **pEnd) {
  if (str == NULL) {
    terrno = TSDB_CODE_INVALID_PARA;
    return 0;
  }
  double tmp = strtod(str, pEnd);
  return tmp;
}

float taosStr2Float(const char *str, char **pEnd) {
  if (str == NULL) {
    terrno = TSDB_CODE_INVALID_PARA;
    return 0;
  }
  float tmp = strtof(str, pEnd);
  return tmp;
}

#define HEX_PREFIX_LEN 2  // \x
bool isHex(const char *z, uint32_t n) {
  if (n < HEX_PREFIX_LEN) return false;
  if (z[0] == '\\' && z[1] == 'x') return true;
  return false;
}

bool isValidateHex(const char *z, uint32_t n) {
  if (!z) {
    terrno = TSDB_CODE_INVALID_PARA;
    return false;
  }
  if ((n & 1) != 0) return false;
  for (size_t i = HEX_PREFIX_LEN; i < n; i++) {
    if (isxdigit(z[i]) == 0) {
      return false;
    }
  }
  return true;
}

int32_t taosHex2Ascii(const char *z, uint32_t n, void **data, uint32_t *size) {
  OS_PARAM_CHECK(z);
  OS_PARAM_CHECK(data);
  OS_PARAM_CHECK(size);
  n -= HEX_PREFIX_LEN;  // remove 0x
  z += HEX_PREFIX_LEN;
  *size = n / HEX_PREFIX_LEN;
  if (*size == 0) {
    if (!(*data = taosStrdup(""))) {
      return terrno;
    }
    return 0;
  }

  uint8_t *tmp = (uint8_t *)taosMemoryCalloc(*size, 1);
  if (tmp == NULL) {
    return terrno;
  }

  int8_t   num = 0;
  uint8_t *byte = tmp + *size - 1;

  for (int i = n - 1; i >= 0; i--) {
    if (z[i] >= 'a') {
      *byte |= ((uint8_t)(10 + (z[i] - 'a')) << (num * 4));
    } else if (z[i] >= 'A') {
      *byte |= ((uint8_t)(10 + (z[i] - 'A')) << (num * 4));
    } else {
      *byte |= ((uint8_t)(z[i] - '0') << (num * 4));
    }
    if (num == 1) {
      byte--;
      num = 0;
    } else {
      num++;
    }
  }
  *data = tmp;

  return 0;
}

// int32_t taosBin2Ascii(const char *z, uint32_t n, void** data, uint32_t* size){
//
//   for (i = 2; isdigit(z[i]) || (z[i] >= 'a' && z[i] <= 'f') || (z[i] >= 'A' && z[i] <= 'F'); ++i) {
//   }
//
//   n -= 2;   // remove 0b
//   z += 2;
//   *size = n%8 == 0 ? n/8 : n/8 + 1;
//   uint8_t* tmp = (uint8_t*)taosMemoryCalloc(*size, 1);
//   if(tmp == NULL) return -1;
//   int8_t   num = 0;
//   uint8_t *byte = tmp + *size - 1;
//
//   for (int i = n - 1; i >= 0; i--) {
//     *byte |= ((uint8_t)(z[i] - '0') << num);
//     if (num == 7) {
//       byte--;
//       num = 0;
//     } else {
//       num++;
//     }
//   }
//   *data = tmp;
//   return 0;
// }

static char valueOf(uint8_t symbol) {
  switch (symbol) {
    case 0:
      return '0';
    case 1:
      return '1';
    case 2:
      return '2';
    case 3:
      return '3';
    case 4:
      return '4';
    case 5:
      return '5';
    case 6:
      return '6';
    case 7:
      return '7';
    case 8:
      return '8';
    case 9:
      return '9';
    case 10:
      return 'A';
    case 11:
      return 'B';
    case 12:
      return 'C';
    case 13:
      return 'D';
    case 14:
      return 'E';
    case 15:
      return 'F';
    default: {
      return -1;
    }
  }
}

int32_t taosAscii2Hex(const char *z, uint32_t n, void **data, uint32_t *size) {
  *size = n * 2 + HEX_PREFIX_LEN;
  uint8_t *tmp = (uint8_t *)taosMemoryCalloc(*size + 1, 1);
  if (tmp == NULL) {
    return terrno;
  }

  *data = tmp;
  *(tmp++) = '\\';
  *(tmp++) = 'x';
  for (int i = 0; i < n; i++) {
    uint8_t val = z[i];
    tmp[i * 2] = valueOf(val >> 4);
    tmp[i * 2 + 1] = valueOf(val & 0x0F);
  }

  return 0;
}

int64_t tsnprintf(char *dst, int64_t size, const char *format, ...) {
  if (dst == NULL || format == NULL) {
    terrno = TSDB_CODE_INVALID_PARA;
    return 0;
  }
  if (size <= 0) return 0;
  if (size == 1) {
    dst[0] = '\0';
    return 0;
  }
  if (size > SIZE_MAX) {
    size = SIZE_MAX;
  }

  int64_t ret;
  va_list args;
  va_start(args, format);
  ret = vsnprintf(dst, size, format, args);
  va_end(args);
  if (ret >= size) {
    return size - 1;
  } else {
    return ret;
  }
}

/* optimized for performance */
#ifndef likely
#if defined(__GNUC__) || defined(__clang__)
#define likely(x)   __builtin_expect(!!(x), 1)
#define unlikely(x) __builtin_expect(!!(x), 0)
#else
/* Fallback for MSVC and other compilers without __builtin_expect */
#define likely(x)   (x)
#define unlikely(x) (x)
#endif
#endif

void sliceInit(TSlice *p, char *buf, int32_t cap) {
  if (unlikely(p == NULL || buf == NULL || cap <= 0)) {
    terrno = TSDB_CODE_INVALID_PARA;
    return;
  }

  p->buf = buf;
  p->len = 0;
  p->cap = cap;
  p->buf[0] = '\0';
}

int32_t sliceAppend(TSlice *p, const char *src, int32_t len) {
  if (unlikely(p == NULL || src == NULL || len < 0)) {
    terrno = TSDB_CODE_INVALID_PARA;
    return terrno;
  }

  char *buf = p->buf;
  if (unlikely(buf == NULL || p->cap <= 0)) {
    terrno = TSDB_CODE_INVALID_PARA;
    return terrno;
  }

  if (unlikely(len == 0)) return TSDB_CODE_INVALID_PARA;

  /* use local copies to minimize memory accesses */
  int32_t cap = p->cap;
  int32_t cur = p->len;
  int32_t avail = cap - cur - 1; /* space for terminating NUL */

  if (unlikely(avail < len)) {
    return TSDB_CODE_OUT_OF_RANGE;
  }

  /* single memcpy and single update of struct members */
  memcpy(buf + cur, src, (size_t)len);
  cur += len;
  p->len = cur;
  buf[cur] = '\0';

  return 0;
}

char *sliceGet(TSlice *p, int32_t *len) {
  if (unlikely(p == NULL)) {
    terrno = TSDB_CODE_INVALID_PARA;
    return NULL;
  }
  if (len) *len = p->len;
  return p->buf;
}
