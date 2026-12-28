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

#ifndef _TD_UTIL_COMPARE_H_
#define _TD_UTIL_COMPARE_H_

#include "os.h"
#include "taos.h"

#ifdef __cplusplus
extern "C" {
#endif

#define TSDB_PATTERN_MATCH              0
#define TSDB_PATTERN_NOMATCH            1
#define TSDB_PATTERN_NOWILDCARDMATCH    2
#define TSDB_PATTERN_STRING_DEFAULT_LEN 100
#define TSDB_REGEX_STRING_DEFAULT_LEN   128

// Compile options derived from the match_type of REGEXP_LIKE / REGEXP_SUBSTR / REGEXP_INSTR / REGEXP_REPLACE.
#define TD_REGEX_ICASE     0x01  // match_type contains 'i'
#define TD_REGEX_MULTILINE 0x02  // match_type contains 'm'
#define TD_REGEX_DOTALL    0x04  // match_type contains 'n'
// Upper bound on the capture group index accepted by taosRegexMatcherGroups.
// Matches the REGEXP_EXTRACT group index limit (REGEXP_EXTRACT_MAX_GROUP_IDX).
#define TSDB_REGEX_MAX_GROUP_IDX 512

#define FLT_COMPAR_TOL_FACTOR    4
#define FLT_EQUAL(_x, _y)        (fabs((_x) - (_y)) <= (FLT_COMPAR_TOL_FACTOR * FLT_EPSILON))
#define FLT_GREATER(_x, _y)      (!FLT_EQUAL((_x), (_y)) && ((_x) > (_y)))
#define FLT_LESS(_x, _y)         (!FLT_EQUAL((_x), (_y)) && ((_x) < (_y)))
#define FLT_GREATEREQUAL(_x, _y) (FLT_EQUAL((_x), (_y)) || ((_x) > (_y)))
#define FLT_LESSEQUAL(_x, _y)    (FLT_EQUAL((_x), (_y)) || ((_x) < (_y)))

#define DBL_EQUAL(_x, _y)        (fabs((_x) - (_y)) <= (FLT_COMPAR_TOL_FACTOR * DBL_EPSILON))
#define DBL_GREATER(_x, _y)      (!DBL_EQUAL((_x), (_y)) && ((_x) > (_y)))
#define DBL_LESS(_x, _y)         (!DBL_EQUAL((_x), (_y)) && ((_x) < (_y)))
#define DBL_GREATEREQUAL(_x, _y) (DBL_EQUAL((_x), (_y)) || ((_x) > (_y)))
#define DBL_LESSEQUAL(_x, _y)    (DBL_EQUAL((_x), (_y)) || ((_x) < (_y)))

#define PATTERN_COMPARE_INFO_INITIALIZER { '%', '_', L'%', L'_' }

typedef struct SPatternCompareInfo {
  char matchAll;       // symbol for match all wildcard, default: '%'
  char matchOne;       // symbol for match one wildcard, default: '_'
  TdUcs4 umatchAll;    // unicode version matchAll
  TdUcs4 umatchOne;    // unicode version matchOne
} SPatternCompareInfo;

int32_t InitRegexCache();
void    DestroyRegexCache();
int32_t rawStrPatternMatch(const char *pattern, const char *str);
int32_t patternMatch(const char *pattern, size_t psize, const char *str, size_t ssize, const SPatternCompareInfo *pInfo);
int32_t checkRegexPattern(const char *pPattern, void *charsetCxt);

// Same as checkRegexPattern(), but compiles the pattern with the engine that
// will execute it (PCRE2 on Windows, POSIX ERE elsewhere) and writes the engine
// diagnostic into errBuf. Returns TSDB_CODE_SUCCESS when the pattern is usable.
int32_t checkRegexPatternEx(const char *pPattern, char *errBuf, int32_t errLen, void *charsetCxt);
// Same as checkRegexPatternEx(), but compiles with the match options in opts (TD_REGEX_*).
int32_t checkRegexPatternOptsEx(const char *pPattern, int32_t opts, char *errBuf, int32_t errLen, void *charsetCxt);
int32_t threadGetRegComp(regex_t **regex, const char *pPattern);
void    DestoryThreadLocalRegComp();

// Query-aware POSIX matching. REG_EXTENDED is fixed. The locale and borrowed
// pool slot are restored/released before returning, including on engine errors.
// Applies to newly compiled pools only; existing pools retain their slot count.
// Values below one select a single slot. Cache destruction requires all users to stop.
void    taosRegexSetPoolSize(int32_t threads);
// Resolve and cache the query's locale without compiling a pattern. Windows
// uses PCRE2 and returns success without a POSIX locale lookup.
// A missing POSIX locale returns TSDB_CODE_CHARSET_CONVERT_ERROR. Use the same
// query charset for validation and execution; validation cannot rule out later
// allocation or engine errors. NULL charsetCxt selects the process default.
int32_t taosCheckRegexLocale(void *charsetCxt);
// Matching returns 0 for a match, 1 for no match, or a TSDB error code.
int32_t taosExecRegexMatchCharset(const char *string, const char *pattern, void *charsetCxt);
// group < 0 skips capture extraction. Otherwise start and len must be non-NULL
// and receive byte offsets/lengths; start=-1 and len=0 indicate no participating
// capture. The return convention is the same as taosExecRegexMatchCharset.
int32_t taosExecRegexGroupsCharset(const char *string, const char *pattern, int32_t group,
                                  int32_t *start, int32_t *len, void *charsetCxt);
int32_t taosExecRegexCapturesCharset(const char *string, const char *pattern, size_t count,
                                    regmatch_t *matches, int32_t flags, void *charsetCxt);
// Same as taosExecRegexCapturesCharset with compile options (TD_REGEX_*). opts == 0 is identical to the
// original interface. The return convention is the same as taosExecRegexMatchCharset.
int32_t taosExecRegexCapturesOptsCharset(const char *string, const char *pattern, size_t count,
                                         regmatch_t *matches, int32_t flags, int32_t opts, void *charsetCxt);
// Match only, no captures. An empty pattern returns 1 (no match), as MATCH does.
int32_t taosExecRegexMatchOptsCharset(const char *string, const char *pattern, int32_t opts, void *charsetCxt);
// Number of capture groups the engine actually compiled for pattern (0 for an empty pattern). Uses the same
// compilation (locale pool, options) as matching, so it agrees with the offsets returned by the captures API.
int32_t taosExecRegexGroupCount(const char *pattern, int32_t opts, void *charsetCxt, int32_t *groups);
int32_t taosCheckRegexOptsCharset(const char *pattern, int32_t opts, void *charsetCxt);
int32_t taosCheckRegexValue(const void *value, int32_t type, void *charsetCxt);
int32_t taosCheckRegexCharset(const char *pattern, void *charsetCxt);
// Returns a TSDB status; on success *result is 0 for a match or 1 for no match.
int32_t taosCompareRegexCharset(const void *left, int32_t leftType, const void *right, int32_t rightType,
                               void *charsetCxt, int32_t *result);

// Session matcher for a constant pattern used across many rows. Acquire once
// per pattern, run the match APIs for every row, then release. Acquire resolves
// the pool entry (and locale) once and keeps its reference alive until release,
// so matching rows does not rebuild the pool key, take the global pool lock or
// recompile the pattern. Empty patterns keep the per-API historical semantics:
// Match returns 1 (no match), Captures yields a zero-width match, Groups
// returns 1 and GroupCount reports 0. NULL matcher or string is rejected with
// TSDB_CODE_INVALID_PARA.
// The handle (and its pool reference) belongs to the caller until Release.
// Unlike a single acquire/match/release call, it stays held across calls, so
// callers on cancellable threads must release it before any cancellation point
// or arrange cleanup for the published handle.
typedef struct SRegexMatcher SRegexMatcher;
int32_t taosRegexMatcherAcquire(const char *pattern, int32_t opts, void *charsetCxt, SRegexMatcher **matcher);
// Same as taosRegexMatcherAcquire for a MATCH value (varData/BLOB/NCHAR).
int32_t taosRegexMatcherAcquireValue(const void *value, int32_t type, int32_t opts, void *charsetCxt,
                                     SRegexMatcher **matcher);
void    taosRegexMatcherRelease(SRegexMatcher *matcher);
int32_t taosRegexMatcherMatch(SRegexMatcher *matcher, const char *string);
int32_t taosRegexMatcherCaptures(SRegexMatcher *matcher, const char *string, size_t count,
                                 regmatch_t *matches, int32_t flags);
int32_t taosRegexMatcherGroups(SRegexMatcher *matcher, const char *string, int32_t group,
                               int32_t *start, int32_t *len);
int32_t taosRegexMatcherGroupCount(SRegexMatcher *matcher, int32_t *groups);
// Converts value like taosCompareRegexCharset's left operand and matches it;
// *result is 0 for a match or 1 for no match.
int32_t taosRegexMatcherCompareValue(SRegexMatcher *matcher, const void *value, int32_t type,
                                     void *charsetCxt, int32_t *result);

#ifdef BUILD_TEST_SEAM
// Test-only: number of live SRegexMatcher handles. Cancellation and error-path
// tests use it to verify every acquired handle and pool reference is released.
int32_t taosRegexMatcherTestLiveCount(void);
// Test-only: monotonic count of successful taosRegexMatcherAcquire calls.
// Lets a test prove a constant pattern was compiled once and reused across
// rows (acquire count grows by one, not once per row), or that an earlier
// filter unit really acquired a handle before a later unit failed.
int32_t taosRegexMatcherTestAcquireCount(void);
// Test-only: invoked inside taosRegexMatcherAcquire after the handle is
// published to the caller and before the thread cancellation guard is
// restored. Lets a test verify that a pending asynchronous cancellation cannot
// lose an acquired handle.
void taosRegexMatcherTestSetBeforeCancelRestoreHook(void (*hook)(void *), void *arg);
#endif

int32_t wcsPatternMatch(const TdUcs4 *pattern, size_t psize, const TdUcs4 *str, size_t ssize, const SPatternCompareInfo *pInfo);

int32_t taosArrayCompareString(const void *a, const void *b);

int32_t setChkInBytes1(const void *pLeft, const void *pRight);
int32_t setChkInBytes2(const void *pLeft, const void *pRight);
int32_t setChkInBytes4(const void *pLeft, const void *pRight);
int32_t setChkInBytes8(const void *pLeft, const void *pRight);
int32_t setChkInDecimalHash(const void* pLeft, const void* pRight);

int32_t setChkNotInBytes1(const void *pLeft, const void *pRight);
int32_t setChkNotInBytes2(const void *pLeft, const void *pRight);
int32_t setChkNotInBytes4(const void *pLeft, const void *pRight);
int32_t setChkNotInBytes8(const void *pLeft, const void *pRight);
int32_t setChkNotInDecimalHash(const void* pLeft, const void* pRight);

int32_t compareChkInString(const void *pLeft, const void *pRight);
int32_t compareChkNotInString(const void *pLeft, const void *pRight);
int32_t compareChkInBlob(const void *pLeft, const void *pRight);
int32_t compareChkNotInBlob(const void *pLeft, const void *pRight);

int32_t compareInt8Val(const void *pLeft, const void *pRight);
int32_t compareInt16Val(const void *pLeft, const void *pRight);
int32_t compareInt32Val(const void *pLeft, const void *pRight);
int32_t compareInt64Val(const void *pLeft, const void *pRight);

int32_t compareUint8Val(const void *pLeft, const void *pRight);
int32_t compareUint16Val(const void *pLeft, const void *pRight);
int32_t compareUint32Val(const void *pLeft, const void *pRight);
int32_t compareUint64Val(const void *pLeft, const void *pRight);

int32_t compareFloatVal(const void *pLeft, const void *pRight);
int32_t compareDoubleVal(const void *pLeft, const void *pRight);

int32_t compareLenPrefixedStr(const void *pLeft, const void *pRight);
int32_t compareLenPrefixedWStr(const void *pLeft, const void *pRight);
int32_t compareLenBinaryVal(const void *pLeft, const void *pRight);
int32_t compareBlobVal(const void *pLeft, const void *pRight);

int32_t compareDecimal64(const void* pleft, const void* pright);
int32_t compareDecimal128(const void* pleft, const void* pright);

int32_t compareDecimal64SameScale(const void* pleft, const void* pright);
int32_t compareDecimal128SameScale(const void* pleft, const void* pright);



int32_t compareInt8ValDesc(const void *pLeft, const void *pRight);
int32_t compareInt16ValDesc(const void *pLeft, const void *pRight);
int32_t compareInt32ValDesc(const void *pLeft, const void *pRight);
int32_t compareInt64ValDesc(const void *pLeft, const void *pRight);

int32_t compareFloatValDesc(const void *pLeft, const void *pRight);
int32_t compareDoubleValDesc(const void *pLeft, const void *pRight);

int32_t compareUint8ValDesc(const void *pLeft, const void *pRight);
int32_t compareUint16ValDesc(const void *pLeft, const void *pRight);
int32_t compareUint32ValDesc(const void *pLeft, const void *pRight);
int32_t compareUint64ValDesc(const void *pLeft, const void *pRight);

int32_t compareLenPrefixedStrDesc(const void *pLeft, const void *pRight);
int32_t compareLenPrefixedWStrDesc(const void *pLeft, const void *pRight);
int32_t compareLenBinaryValDesc(const void *pLeft, const void *pRight);
int32_t compareBlobValDesc(const void *pLeft, const void *pRight);

int32_t comparestrPatternMatch(const void *pLeft, const void *pRight);
int32_t comparestrPatternNMatch(const void *pLeft, const void *pRight);
int32_t compareBlobPatternMatch(const void *pLeft, const void *pRight);
int32_t compareBlobPatternNMatch(const void *pLeft, const void *pRight);

int32_t comparewcsPatternMatch(const void *pLeft, const void *pRight);
int32_t comparewcsPatternNMatch(const void *pLeft, const void *pRight);

int32_t compareInt8Int16(const void *pLeft, const void *pRight);
int32_t compareInt8Int32(const void *pLeft, const void *pRight);
int32_t compareInt8Int64(const void *pLeft, const void *pRight);
int32_t compareInt8Float(const void *pLeft, const void *pRight);
int32_t compareInt8Double(const void *pLeft, const void *pRight);
int32_t compareInt8Uint8(const void *pLeft, const void *pRight);
int32_t compareInt8Uint16(const void *pLeft, const void *pRight);
int32_t compareInt8Uint32(const void *pLeft, const void *pRight);
int32_t compareInt8Uint64(const void *pLeft, const void *pRight);
int32_t compareInt16Int8(const void *pLeft, const void *pRight);
int32_t compareInt16Int32(const void *pLeft, const void *pRight);
int32_t compareInt16Int64(const void *pLeft, const void *pRight);
int32_t compareInt16Float(const void *pLeft, const void *pRight);
int32_t compareInt16Double(const void *pLeft, const void *pRight);
int32_t compareInt16Uint8(const void *pLeft, const void *pRight);
int32_t compareInt16Uint16(const void *pLeft, const void *pRight);
int32_t compareInt16Uint32(const void *pLeft, const void *pRight);
int32_t compareInt16Uint64(const void *pLeft, const void *pRight);
int32_t compareInt32Int8(const void *pLeft, const void *pRight);
int32_t compareInt32Int16(const void *pLeft, const void *pRight);
int32_t compareInt32Int64(const void *pLeft, const void *pRight);
int32_t compareInt32Float(const void *pLeft, const void *pRight);
int32_t compareInt32Double(const void *pLeft, const void *pRight);
int32_t compareInt32Uint8(const void *pLeft, const void *pRight);
int32_t compareInt32Uint16(const void *pLeft, const void *pRight);
int32_t compareInt32Uint32(const void *pLeft, const void *pRight);
int32_t compareInt32Uint64(const void *pLeft, const void *pRight);
int32_t compareInt64Int8(const void *pLeft, const void *pRight);
int32_t compareInt64Int16(const void *pLeft, const void *pRight);
int32_t compareInt64Int32(const void *pLeft, const void *pRight);
int32_t compareInt64Float(const void *pLeft, const void *pRight);
int32_t compareInt64Double(const void *pLeft, const void *pRight);
int32_t compareInt64Uint8(const void *pLeft, const void *pRight);
int32_t compareInt64Uint16(const void *pLeft, const void *pRight);
int32_t compareInt64Uint32(const void *pLeft, const void *pRight);
int32_t compareInt64Uint64(const void *pLeft, const void *pRight);
int32_t compareFloatInt8(const void *pLeft, const void *pRight);
int32_t compareFloatInt16(const void *pLeft, const void *pRight);
int32_t compareFloatInt32(const void *pLeft, const void *pRight);
int32_t compareFloatInt64(const void *pLeft, const void *pRight);
int32_t compareFloatDouble(const void *pLeft, const void *pRight);
int32_t compareFloatUint8(const void *pLeft, const void *pRight);
int32_t compareFloatUint16(const void *pLeft, const void *pRight);
int32_t compareFloatUint32(const void *pLeft, const void *pRight);
int32_t compareFloatUint64(const void *pLeft, const void *pRight);
int32_t compareDoubleInt8(const void *pLeft, const void *pRight);
int32_t compareDoubleInt16(const void *pLeft, const void *pRight);
int32_t compareDoubleInt32(const void *pLeft, const void *pRight);
int32_t compareDoubleInt64(const void *pLeft, const void *pRight);
int32_t compareDoubleFloat(const void *pLeft, const void *pRight);
int32_t compareDoubleUint8(const void *pLeft, const void *pRight);
int32_t compareDoubleUint16(const void *pLeft, const void *pRight);
int32_t compareDoubleUint32(const void *pLeft, const void *pRight);
int32_t compareDoubleUint64(const void *pLeft, const void *pRight);
int32_t compareUint8Int8(const void *pLeft, const void *pRight);
int32_t compareUint8Int16(const void *pLeft, const void *pRight);
int32_t compareUint8Int32(const void *pLeft, const void *pRight);
int32_t compareUint8Int64(const void *pLeft, const void *pRight);
int32_t compareUint8Float(const void *pLeft, const void *pRight);
int32_t compareUint8Double(const void *pLeft, const void *pRight);
int32_t compareUint8Uint16(const void *pLeft, const void *pRight);
int32_t compareUint8Uint32(const void *pLeft, const void *pRight);
int32_t compareUint8Uint64(const void *pLeft, const void *pRight);
int32_t compareUint16Int8(const void *pLeft, const void *pRight);
int32_t compareUint16Int16(const void *pLeft, const void *pRight);
int32_t compareUint16Int32(const void *pLeft, const void *pRight);
int32_t compareUint16Int64(const void *pLeft, const void *pRight);
int32_t compareUint16Float(const void *pLeft, const void *pRight);
int32_t compareUint16Double(const void *pLeft, const void *pRight);
int32_t compareUint16Uint8(const void *pLeft, const void *pRight);
int32_t compareUint16Uint32(const void *pLeft, const void *pRight);
int32_t compareUint16Uint64(const void *pLeft, const void *pRight);
int32_t compareUint32Int8(const void *pLeft, const void *pRight);
int32_t compareUint32Int16(const void *pLeft, const void *pRight);
int32_t compareUint32Int32(const void *pLeft, const void *pRight);
int32_t compareUint32Int64(const void *pLeft, const void *pRight);
int32_t compareUint32Float(const void *pLeft, const void *pRight);
int32_t compareUint32Double(const void *pLeft, const void *pRight);
int32_t compareUint32Uint8(const void *pLeft, const void *pRight);
int32_t compareUint32Uint16(const void *pLeft, const void *pRight);
int32_t compareUint32Uint64(const void *pLeft, const void *pRight);
int32_t compareUint64Int8(const void *pLeft, const void *pRight);
int32_t compareUint64Int16(const void *pLeft, const void *pRight);
int32_t compareUint64Int32(const void *pLeft, const void *pRight);
int32_t compareUint64Int64(const void *pLeft, const void *pRight);
int32_t compareUint64Float(const void *pLeft, const void *pRight);
int32_t compareUint64Double(const void *pLeft, const void *pRight);
int32_t compareUint64Uint8(const void *pLeft, const void *pRight);
int32_t compareUint64Uint16(const void *pLeft, const void *pRight);
int32_t compareUint64Uint32(const void *pLeft, const void *pRight);

// For string MATCH/NMATCH, this returns NULL. Use taosCompareRegexCharset with the connection charset.
__compar_fn_t getComparFunc(int32_t type, int32_t optr);
__compar_fn_t getKeyComparFunc(int32_t keyType, int32_t order);
__compar_fn_t getWindowKeyComparFunc(int32_t keyType, int32_t order);

#ifdef __cplusplus
}
#endif

#endif /*_TD_UTIL_COMPARE_H_*/
