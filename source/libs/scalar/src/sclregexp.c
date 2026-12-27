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

// REGEXP_LIKE / REGEXP_SUBSTR / REGEXP_INSTR / REGEXP_REPLACE. See "MySQL RLIKE DS" section 6.

#include <string.h>
#include <wchar.h>

#include "functionMgt.h"
#include "os.h"
#include "scalar.h"
#include "sclInt.h"
#include "taoserror.h"
#include "tcompare.h"
#include "tconv.h"
#include "tdatablock.h"
#include "tlog.h"

#define REGEXP_MAX_CAPTURES 10  // $0 - $9

// ---------------------------------------------------------------------------------------------
// growable byte buffer

typedef struct SRegexBuf {
  char   *p;
  int32_t len;
  int32_t cap;
  int32_t limit;  // maximum content length; <= 0 means unlimited
} SRegexBuf;

static int32_t regexBufReserve(SRegexBuf *b, int32_t need) {
  if (need <= b->cap) return TSDB_CODE_SUCCESS;
  int32_t newCap = TMAX(need, b->cap * 2);
  if (newCap < 64) newCap = 64;
  char *tmp = taosMemoryRealloc(b->p, newCap);
  if (tmp == NULL) return terrno;
  b->p = tmp;
  b->cap = newCap;
  return TSDB_CODE_SUCCESS;
}

static int32_t regexBufAppend(SRegexBuf *b, const char *data, int32_t n) {
  if (n <= 0) return TSDB_CODE_SUCCESS;
  if (b->limit > 0 && (int64_t)b->len + n > b->limit) return TSDB_CODE_QRY_NOT_ENOUGH_BUFFER;
  int32_t code = regexBufReserve(b, b->len + n + 1);
  if (code != TSDB_CODE_SUCCESS) return code;
  (void)memcpy(b->p + b->len, data, n);
  b->len += n;
  b->p[b->len] = '\0';
  return TSDB_CODE_SUCCESS;
}

// ---------------------------------------------------------------------------------------------
// character helpers

// Character boundaries of a string in the connection charset. The matcher compiles and runs each pattern
// under a locale selected for that same charset (see regexPoolAcquire), so positions must be resolved with
// the same encoding; the thread's ambient locale has no relation to the client charset.
// The scan is lazy: REGEXP_LIKE, and the common pos = 1 non-empty match, never need it.
typedef struct SRegexChars {
  const char *s;
  int32_t     len;
  int32_t     state;       // 0: not inspected, 1: ASCII (one byte per character), 2: boundaries ready
  uint8_t    *boundaries;  // boundaries[i] != 0 when a character starts at byte i; boundaries[len] is the end
  int32_t     cap;         // allocated size of boundaries
  int32_t     err;         // sticky decode/alloc error of the referenced string; cleared when the reference changes
} SRegexChars;

static void regexCharsFree(SRegexChars *c) {
  taosMemoryFreeClear(c->boundaries);
  c->cap = 0;
}

// Point at a new value. Keeps the buffer (and any cached boundaries), but a previous failure is retried.
static void regexCharsSet(SRegexChars *c, const char *s, int32_t len) {
  c->s = s;
  c->len = len;
  c->state = 0;
  c->err = TSDB_CODE_SUCCESS;
}

static int32_t regexCharsEnsure(SRegexChars *c, void *cs) {
  if (c->err != TSDB_CODE_SUCCESS) return c->err;
  if (c->state != 0) return TSDB_CODE_SUCCESS;
  bool ascii = true;
  for (int32_t i = 0; i < c->len; ++i) {
    if ((unsigned char)c->s[i] >= 0x80) {
      ascii = false;
      break;
    }
  }
  if (ascii) {
    c->state = 1;
    return TSDB_CODE_SUCCESS;
  }
  // Reused across rows; taosMbsCharBoundaries clears the prefix it fills.
  if (c->cap < c->len + 1) {
    uint8_t *tmp = taosMemoryRealloc(c->boundaries, (size_t)c->len + 1);
    if (tmp == NULL) {
      c->err = terrno;
      return c->err;
    }
    c->boundaries = tmp;
    c->cap = c->len + 1;
  }
  // Same decoding path as SUBSTR / CHAR_LENGTH, so positions agree with them for the same value.
  int32_t code = taosMbsCharBoundaries(c->s, c->len, cs, c->boundaries);
  if (code != TSDB_CODE_SUCCESS) {
    c->err = code;
    return code;
  }
  c->state = 2;
  return TSDB_CODE_SUCCESS;
}

// Byte offset of character position pos (1 based). *off is -1 when pos is beyond the searchable range
// 1..chars+1, which callers treat as "nothing to search".
static int32_t regexCharsOffset(SRegexChars *c, int64_t pos, void *cs, int32_t *off) {
  *off = 0;
  if (pos <= 1) return TSDB_CODE_SUCCESS;
  int32_t code = regexCharsEnsure(c, cs);
  if (code != TSDB_CODE_SUCCESS) return code;
  if (c->state == 1) {
    *off = pos - 1 <= c->len ? (int32_t)(pos - 1) : -1;
    return TSDB_CODE_SUCCESS;
  }
  int64_t seen = 1;  // positions[0] is character 1
  *off = -1;
  for (int32_t i = 1; i <= c->len; ++i) {
    if (c->boundaries[i] && ++seen == pos) {
      *off = i;
      break;
    }
  }
  return TSDB_CODE_SUCCESS;
}

// Number of characters in the first bytes bytes of the string.
static int32_t regexCharsCount(SRegexChars *c, int32_t bytes, void *cs, int64_t *count) {
  *count = 0;
  if (bytes <= 0) return TSDB_CODE_SUCCESS;
  if (bytes > c->len) bytes = c->len;
  int32_t code = regexCharsEnsure(c, cs);
  if (code != TSDB_CODE_SUCCESS) return code;
  if (c->state == 1) {
    *count = bytes;
    return TSDB_CODE_SUCCESS;
  }
  int64_t n = 0;
  for (int32_t i = 0; i < bytes; ++i) n += c->boundaries[i] != 0;
  *count = n;
  return TSDB_CODE_SUCCESS;
}

// Byte offset of the first character start after off, clamped to the end of the string.
static int32_t regexCharsNext(SRegexChars *c, int32_t off, void *cs, int32_t *next) {
  int32_t code = regexCharsEnsure(c, cs);
  if (code != TSDB_CODE_SUCCESS) return code;
  int32_t i = off + 1;
  if (i > c->len) i = c->len;
  if (c->state == 2) {
    while (i < c->len && !c->boundaries[i]) ++i;
  }
  *next = i;
  return TSDB_CODE_SUCCESS;
}

// Byte width of the character starting at off (at least 1). A byte inside a multi-byte character is not a
// character start, so callers that scan byte by byte must use this instead of assuming width 1.
static int32_t regexCharsWidth(SRegexChars *c, int32_t off, void *cs, int32_t *width) {
  *width = 1;
  if (off < 0 || off >= c->len) return TSDB_CODE_SUCCESS;
  int32_t code = regexCharsEnsure(c, cs);
  if (code != TSDB_CODE_SUCCESS) return code;
  if (c->state == 1) return TSDB_CODE_SUCCESS;
  int32_t next = 0;
  code = regexCharsNext(c, off, cs, &next);
  if (code != TSDB_CODE_SUCCESS) return code;
  *width = TMAX(next - off, 1);
  return TSDB_CODE_SUCCESS;
}

// ---------------------------------------------------------------------------------------------
// match search

// Find the first match at or after byte offset off. m[] receives captures relative to str + off.
static int32_t regexpNextMatch(const SRegexChars *str, SRegexMatcher *matcher, const char *pat, int32_t opts,
                               int32_t off, bool *found, regmatch_t *m, size_t count) {
  int32_t flags = 0;
  int32_t base = off;
  // ^ must not match at a search start that is in the middle of the string, unless the previous
  // character is a newline and multi-line mode is on.
  if (off > 0 && !((opts & TD_REGEX_MULTILINE) && str->s[off - 1] == '\n')) flags |= REG_NOTBOL;
#if defined(REG_STARTEND) && !defined(WINDOWS)
  // Word assertions need the character before off. Empty patterns bypass
  // regexec in tcompare and always return a relative zero-width match.
  if (off > 0 && pat[0] != '\0') {
    base = 0;
    flags |= REG_STARTEND;
    m[0].rm_so = off;
    m[0].rm_eo = str->len;
  }
#endif
  int32_t code = taosRegexMatcherCaptures(matcher, str->s + base, count, m, flags);
  if (code == 0) {
    if (base != off) {
      for (size_t i = 0; i < count; ++i) {
        if (m[i].rm_so < 0) continue;
        m[i].rm_so -= off;
        m[i].rm_eo -= off;
      }
    }
    *found = true;
    return TSDB_CODE_SUCCESS;
  }
  *found = false;
  return code == 1 ? TSDB_CODE_SUCCESS : code;
}

// Nth match starting from character position pos. so / eo are byte offsets into str.
static int32_t regexpFindNth(SRegexChars *str, SRegexMatcher *matcher, const char *pat, int32_t opts, int64_t pos,
                             int64_t occurrence, void *cs, bool *found, int32_t *so, int32_t *eo) {
  *found = false;
  int32_t off = 0;
  int32_t code = regexCharsOffset(str, pos, cs, &off);
  if (code != TSDB_CODE_SUCCESS) return code;
  if (off < 0) return TSDB_CODE_SUCCESS;  // pos is beyond the searchable range
  for (int64_t k = 1; k <= occurrence; ++k) {
    regmatch_t m[1];
    bool       hit = false;
    code = regexpNextMatch(str, matcher, pat, opts, off, &hit, m, 1);
    if (code != TSDB_CODE_SUCCESS) return code;
    if (!hit) return TSDB_CODE_SUCCESS;
    int32_t s = off + (int32_t)m[0].rm_so;
    int32_t e = off + (int32_t)m[0].rm_eo;
    if (k == occurrence) {
      *so = s;
      *eo = e;
      *found = true;
      return TSDB_CODE_SUCCESS;
    }
    off = e;
    if (s == e) {  // zero-width: step over one character so the same spot is not matched again
      if (off >= str->len) return TSDB_CODE_SUCCESS;
      code = regexCharsNext(str, off, cs, &off);
      if (code != TSDB_CODE_SUCCESS) return code;
    }
  }
  return TSDB_CODE_SUCCESS;
}

// ---------------------------------------------------------------------------------------------
// repl handling


// Walk repl one character at a time. '\' and a '$' followed by a digit are only special as standalone
// characters: in a multi-byte encoding such as GBK their 0x5C / 0x24 byte can be the trailing byte of an
// ordinary character, which must be copied whole. If onSpecial is NULL the walk only validates: it returns
// TSDB_CODE_FUNC_FUNTION_PARA_VALUE for a reference to a group that does not exist, without expanding
// anything.
typedef int32_t (*SRegexReplHandler)(SRegexBuf *out, void *ctx, const char *str, int32_t base, const regmatch_t *m,
                                     const char *piece, int32_t pieceLen, int32_t group);

static int32_t regexpReplWalk(SRegexChars *repl, void *cs, const char *str, int32_t base, const regmatch_t *m,
                              int32_t groups, SRegexBuf *out, void *ctx, SRegexReplHandler onSpecial) {
  int32_t code = TSDB_CODE_SUCCESS;
  for (int32_t i = 0; i < repl->len && code == TSDB_CODE_SUCCESS;) {
    // Always step by whole characters, so a continuation byte is never mistaken for '\' or '$'.
    int32_t width = 1;
    code = regexCharsWidth(repl, i, cs, &width);
    if (code != TSDB_CODE_SUCCESS) return code;
    char c = repl->s[i];
    if (width == 1 && c == '\\') {
      // The escaped character is the next whole character; a trailing '\' is a literal backslash.
      if (i + 1 < repl->len) {
        int32_t escapedWidth = 1;
        code = regexCharsWidth(repl, i + 1, cs, &escapedWidth);
        if (code != TSDB_CODE_SUCCESS) return code;
        if (onSpecial != NULL) code = onSpecial(out, ctx, NULL, 0, NULL, repl->s + i + 1, escapedWidth, -1);
        i += 1 + escapedWidth;
      } else {
        if (onSpecial != NULL) code = onSpecial(out, ctx, NULL, 0, NULL, "\\", 1, -1);
        ++i;
      }
      continue;
    }
    // '$' followed by a digit is a group reference; anything else is a literal '$'.
    if (width == 1 && c == '$' && i + 1 < repl->len && repl->s[i + 1] >= '0' && repl->s[i + 1] <= '9') {
      int32_t group = repl->s[i + 1] - '0';
      if (group > groups) return TSDB_CODE_FUNC_FUNTION_PARA_VALUE;
      if (onSpecial != NULL) code = onSpecial(out, ctx, str, base, m, NULL, 0, group);
      i += 2;
      continue;
    }
    if (onSpecial != NULL) {
      code = onSpecial(out, ctx, NULL, 0, NULL, repl->s + i, width, -1);
      if (code != TSDB_CODE_SUCCESS) return code;
    }
    i += width;
  }
  return code;
}

static int32_t regexpReplValidate(SRegexChars *repl, int32_t groups, void *cs) {
  // Validation only counts references; it never expands, so no match offsets are needed.
  return regexpReplWalk(repl, cs, NULL, 0, NULL, groups, NULL, NULL, NULL);
}

static int32_t regexpReplEmit(SRegexBuf *out, void *ctx, const char *str, int32_t base, const regmatch_t *m,
                              const char *piece, int32_t pieceLen, int32_t group) {
  (void)ctx;
  if (group < 0) return regexBufAppend(out, piece, pieceLen);
  if (m[group].rm_so < 0) return TSDB_CODE_SUCCESS;  // a group that did not take part expands to ''
  return regexBufAppend(out, str + base + m[group].rm_so, (int32_t)(m[group].rm_eo - m[group].rm_so));
}

// Expand repl for one match. base is the byte offset that the offsets in m[] are relative to.
static int32_t regexpReplExpand(SRegexChars *repl, SRegexBuf *out, const char *str, int32_t base,
                                const regmatch_t *m, void *cs) {
  return regexpReplWalk(repl, cs, str, base, m, REGEXP_MAX_CAPTURES - 1, out, NULL, regexpReplEmit);
}

static int32_t regexpReplaceRow(SRegexChars *str, SRegexMatcher *matcher, const char *pat, int32_t opts, int64_t pos,
                                int64_t occurrence, SRegexChars *repl, void *cs, SRegexBuf *out) {
  out->len = 0;
  if (regexBufReserve(out, 1) != TSDB_CODE_SUCCESS) return terrno;
  out->p[0] = '\0';

  int32_t off = 0;
  int32_t copied = 0;
  int32_t code = regexCharsOffset(str, pos, cs, &off);
  if (code != TSDB_CODE_SUCCESS) return code;
  bool inRange = off >= 0;
  int64_t count = 0;
  while (inRange) {
    regmatch_t m[REGEXP_MAX_CAPTURES];
    bool       hit = false;
    code = regexpNextMatch(str, matcher, pat, opts, off, &hit, m, REGEXP_MAX_CAPTURES);
    if (code != TSDB_CODE_SUCCESS) return code;
    if (!hit) break;
    int32_t s = off + (int32_t)m[0].rm_so;
    int32_t e = off + (int32_t)m[0].rm_eo;
    ++count;
    if (occurrence == 0 || count == occurrence) {
      code = regexBufAppend(out, str->s + copied, s - copied);
      if (code == TSDB_CODE_SUCCESS) code = regexpReplExpand(repl, out, str->s, off, m, cs);
      if (code != TSDB_CODE_SUCCESS) return code;
      copied = e;
      if (occurrence != 0) break;
    }
    off = e;
    if (s == e) {
      if (off >= str->len) break;
      code = regexCharsNext(str, off, cs, &off);
      if (code != TSDB_CODE_SUCCESS) return code;
    }
  }
  return regexBufAppend(out, str->s + copied, str->len - copied);
}

// ---------------------------------------------------------------------------------------------
// parameter access

typedef struct SRegexStr {
  char   *p;
  int32_t len;
  int32_t cap;
} SRegexStr;

static inline int32_t regexRow(const SScalarParam *p, int32_t i) { return p->numOfRows == 1 ? 0 : i; }

static bool regexParamIsNull(const SScalarParam *p, int32_t i) {
  return IS_NULL_TYPE(GET_PARAM_TYPE(p)) || colDataIsNull_s(p->columnData, regexRow(p, i));
}

// Convert a string parameter into a NUL-terminated byte string in the connection charset.
static int32_t regexGetStr(const SScalarParam *p, int32_t i, void *cs, SRegexStr *s) {
  char   *raw = colDataGetData(p->columnData, regexRow(p, i));
  int32_t rawLen = varDataLen(raw);
  if (s->cap < rawLen + 1) {
    char *tmp = taosMemoryRealloc(s->p, rawLen + 1);
    if (tmp == NULL) return terrno;
    s->p = tmp;
    s->cap = rawLen + 1;
  }
  if (GET_PARAM_TYPE(p) == TSDB_DATA_TYPE_NCHAR) {
    s->len = rawLen == 0 ? 0 : taosUcs4ToMbs((TdUcs4 *)varDataVal(raw), rawLen, s->p, cs);
    if (s->len < 0) return TSDB_CODE_SCALAR_CONVERT_NCHAR_ERROR;
  } else {
    (void)memcpy(s->p, varDataVal(raw), rawLen);
    s->len = rawLen;
  }
  s->p[s->len] = '\0';
  return TSDB_CODE_SUCCESS;
}

// Integer parameter as int64. *tooBig is set for unsigned values above INT64_MAX.
static int64_t regexGetInt(const SScalarParam *p, int32_t i, bool *tooBig) {
  int32_t type = GET_PARAM_TYPE(p);
  void   *data = colDataGetData(p->columnData, regexRow(p, i));
  *tooBig = false;
  if (type == TSDB_DATA_TYPE_UBIGINT) {
    uint64_t u = *(uint64_t *)data;
    if (u > (uint64_t)INT64_MAX) {
      *tooBig = true;
      return INT64_MAX;
    }
    return (int64_t)u;
  }
  int64_t v = 0;
  GET_TYPED_DATA(v, int64_t, type, data, typeGetTypeModFromColInfo(&p->columnData->info));
  return v;
}

// match_type is a constant: parse once. Only lower case c, i, m, n, u are accepted.
static int32_t regexParseMatchType(const char *mt, int32_t *opts) {
  *opts = 0;
  for (const char *c = mt; *c; ++c) {
    switch (*c) {
      case 'c': *opts &= ~TD_REGEX_ICASE; break;
      case 'i': *opts |= TD_REGEX_ICASE; break;
      case 'm': *opts |= TD_REGEX_MULTILINE; break;
      case 'n': *opts |= TD_REGEX_DOTALL; break;
      case 'u': break;
      default: return TSDB_CODE_FUNC_FUNTION_PARA_VALUE;
    }
  }
  return TSDB_CODE_SUCCESS;
}

// ---------------------------------------------------------------------------------------------
// driver

typedef struct SRegexLayout {
  int32_t repl, pos, occ, ret, mt;  // parameter index, -1 when the function has no such parameter
} SRegexLayout;

static SRegexLayout regexLayout(int32_t funcType) {
  switch (funcType) {
    case FUNCTION_TYPE_REGEXP_LIKE:    return (SRegexLayout){-1, -1, -1, -1, 2};
    case FUNCTION_TYPE_REGEXP_SUBSTR:  return (SRegexLayout){-1, 2, 3, -1, 4};
    case FUNCTION_TYPE_REGEXP_INSTR:   return (SRegexLayout){-1, 2, 3, 4, 5};
    default:                           return (SRegexLayout){2, 3, 4, -1, 5};  // REGEXP_REPLACE
  }
}

static int32_t regexpDo(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput, int32_t funcType) {
  int32_t          code = TSDB_CODE_SUCCESS;
  void            *cs = pInput[0].charsetCxt;
  SColumnInfoData *pOut = pOutput->columnData;
  SRegexLayout     lay = regexLayout(funcType);
  SRegexStr        str = {0}, pat = {0}, repl = {0}, mtStr = {0};
  SRegexBuf        buf = {0};
  int32_t          opts = 0;
  SRegexMatcher   *constMatcher = NULL;
  SRegexMatcher   *rowMatcher = NULL;
  SRegexMatcher   *matcher = NULL;
  // Declared before the first goto _exit: the cleanup there releases them unconditionally.
  SRegexChars      chars = {0}, replChars = {0};

  int32_t numOfRows = 0;
  for (int32_t j = 0; j < inputNum; ++j) numOfRows = TMAX(numOfRows, pInput[j].numOfRows);
  pOutput->numOfRows = numOfRows;
  if (numOfRows == 0) return TSDB_CODE_SUCCESS;

  // A NULL-typed argument makes every row NULL.
  for (int32_t j = 0; j < inputNum; ++j) {
    if (IS_NULL_TYPE(GET_PARAM_TYPE(&pInput[j]))) {
      colDataSetNNULL(pOut, 0, numOfRows);
      return TSDB_CODE_SUCCESS;
    }
  }

  // match_type, if present, is constant: NULL makes everything NULL, otherwise parse it once.
  if (lay.mt >= 0 && inputNum > lay.mt) {
    if (colDataIsNull_s(pInput[lay.mt].columnData, 0)) {
      colDataSetNNULL(pOut, 0, numOfRows);
      return TSDB_CODE_SUCCESS;
    }
    code = regexGetStr(&pInput[lay.mt], 0, cs, &mtStr);
    if (code == TSDB_CODE_SUCCESS) code = regexParseMatchType(mtStr.p, &opts);
    if (code != TSDB_CODE_SUCCESS) goto _exit;
  }

  bool    isNchar = GET_PARAM_TYPE(&pInput[0]) == TSDB_DATA_TYPE_NCHAR;
  int32_t maxBytes = 0;
  if (funcType == FUNCTION_TYPE_REGEXP_REPLACE) {
    isNchar = isNchar || GET_PARAM_TYPE(&pInput[2]) == TSDB_DATA_TYPE_NCHAR;
    // info.bytes includes the varstr header. The connection-charset buffer is capped at the column's
    // content bytes; for NCHAR the exact UCS-4 size is checked again after conversion.
    maxBytes = pOut->info.bytes - (int32_t)VARSTR_HEADER_SIZE;
    buf.limit = maxBytes;
  }

  bool    patConst = pInput[1].numOfRows == 1;
  int32_t patGroups = 0;
  bool    patReady = false;
  char   *out = NULL;
  int32_t outCap = 0;

  for (int32_t i = 0; i < numOfRows && code == TSDB_CODE_SUCCESS; ++i) {
    bool isNull = false;
    for (int32_t j = 0; j < inputNum && !isNull; ++j) isNull = regexParamIsNull(&pInput[j], i);
    if (isNull) {
      colDataSetNULL(pOut, i);
      continue;
    }

    // numeric arguments and their range checks
    int64_t pos = 1, occ = funcType == FUNCTION_TYPE_REGEXP_REPLACE ? 0 : 1, ret = 0;
    bool    big = false;
    if (lay.pos >= 0 && inputNum > lay.pos) {
      pos = regexGetInt(&pInput[lay.pos], i, &big);
      if (big || pos < 1) { code = TSDB_CODE_FUNC_FUNTION_PARA_VALUE; break; }
    }
    if (lay.occ >= 0 && inputNum > lay.occ) {
      occ = regexGetInt(&pInput[lay.occ], i, &big);
      int64_t minOcc = funcType == FUNCTION_TYPE_REGEXP_REPLACE ? 0 : 1;
      if (big || occ < minOcc) { code = TSDB_CODE_FUNC_FUNTION_PARA_VALUE; break; }
    }
    if (lay.ret >= 0 && inputNum > lay.ret) {
      ret = regexGetInt(&pInput[lay.ret], i, &big);
      if (big || (ret != 0 && ret != 1)) { code = TSDB_CODE_FUNC_FUNTION_PARA_VALUE; break; }
    }

    code = regexGetStr(&pInput[0], i, cs, &str);
    if (code != TSDB_CODE_SUCCESS) break;
    // Positions are resolved against the same value the matcher scans.
    regexCharsSet(&chars, str.p, str.len);
    if (!(patConst && patReady)) {
      code = regexGetStr(&pInput[1], i, cs, &pat);
      if (code != TSDB_CODE_SUCCESS) break;
      if (patConst) {
        patReady = true;
        code = taosRegexMatcherAcquire(pat.p, opts, cs, &constMatcher);
      } else {
        if (rowMatcher != NULL) {
          taosRegexMatcherRelease(rowMatcher);
          rowMatcher = NULL;
        }
        code = taosRegexMatcherAcquire(pat.p, opts, cs, &rowMatcher);
      }
      if (code != TSDB_CODE_SUCCESS) break;
      matcher = patConst ? constMatcher : rowMatcher;
      // Only the replacement references capture groups. Ask the engine that will run the pattern: a
      // hand-written parser disagrees with it on POSIX character classes such as [[:digit:]()], where the
      // parentheses are plain characters.
      if (funcType == FUNCTION_TYPE_REGEXP_REPLACE) {
        code = taosRegexMatcherGroupCount(matcher, &patGroups);
        if (code != TSDB_CODE_SUCCESS) break;
      }
    }

    switch (funcType) {
      case FUNCTION_TYPE_REGEXP_LIKE: {
        int32_t r = taosRegexMatcherMatch(matcher, str.p);
        if (r != 0 && r != 1) { code = r; break; }
        bool v = (r == 0);
        code = colDataSetVal(pOut, i, (const char *)&v, false);
        break;
      }
      case FUNCTION_TYPE_REGEXP_INSTR: {
        bool    found = false;
        int32_t so = 0, eo = 0;
        code = regexpFindNth(&chars, matcher, pat.p, opts, pos, occ, cs, &found, &so, &eo);
        if (code != TSDB_CODE_SUCCESS) break;
        int64_t v = 0;
        if (found) {
          int64_t charsBeforeMatch = 0;
          code = regexCharsCount(&chars, ret == 0 ? so : eo, cs, &charsBeforeMatch);
          if (code != TSDB_CODE_SUCCESS) break;
          v = charsBeforeMatch + 1;
        }
        code = colDataSetVal(pOut, i, (const char *)&v, false);
        break;
      }
      case FUNCTION_TYPE_REGEXP_SUBSTR:
      case FUNCTION_TYPE_REGEXP_REPLACE: {
        const char *res = NULL;
        int32_t     resLen = 0;
        if (funcType == FUNCTION_TYPE_REGEXP_SUBSTR) {
          bool    found = false;
          int32_t so = 0, eo = 0;
          code = regexpFindNth(&chars, matcher, pat.p, opts, pos, occ, cs, &found, &so, &eo);
          if (code != TSDB_CODE_SUCCESS) break;
          if (!found) {
            colDataSetNULL(pOut, i);
            break;
          }
          res = chars.s + so;
          resLen = eo - so;
        } else {
          code = regexGetStr(&pInput[2], i, cs, &repl);
          if (code != TSDB_CODE_SUCCESS) break;
          regexCharsSet(&replChars, repl.p, repl.len);
          code = regexpReplValidate(&replChars, patGroups, cs);
          if (code != TSDB_CODE_SUCCESS) break;
          code = regexpReplaceRow(&chars, matcher, pat.p, opts, pos, occ, &replChars, cs, &buf);
          if (code != TSDB_CODE_SUCCESS) break;
          res = buf.p;
          resLen = buf.len;
        }

        // publish: header + content, UCS-4 for NCHAR results
        int32_t need = (int32_t)VARSTR_HEADER_SIZE + (isNchar ? resLen * TSDB_NCHAR_SIZE : resLen);
        if (need > outCap) {
          char *tmp = taosMemoryRealloc(out, need);
          if (tmp == NULL) { code = terrno; break; }
          out = tmp;
          outCap = need;
        }
        if (isNchar) {
          // taosMbsToUcs4 reports *bytes* written, not a character count.
          int32_t ucs4Bytes = 0;
          if (resLen > 0 &&
              !taosMbsToUcs4(res, resLen, (TdUcs4 *)(out + VARSTR_HEADER_SIZE), outCap - VARSTR_HEADER_SIZE, &ucs4Bytes,
                             cs)) {
            code = TSDB_CODE_SCALAR_CONVERT_NCHAR_ERROR;
            break;
          }
          if (funcType == FUNCTION_TYPE_REGEXP_REPLACE && ucs4Bytes > maxBytes) {
            code = TSDB_CODE_QRY_NOT_ENOUGH_BUFFER;
            break;
          }
          varDataSetLen(out, ucs4Bytes);
        } else {
          (void)memcpy(out + VARSTR_HEADER_SIZE, res, resLen);
          varDataSetLen(out, resLen);
        }
        code = colDataSetVal(pOut, i, out, false);
        break;
      }
      default:
        code = TSDB_CODE_INTERNAL_ERROR;
        break;
    }
  }
  taosMemoryFree(out);

_exit:
  if (code != TSDB_CODE_SUCCESS) {
    qDebug("regexp function type %d failed, code:%d", funcType, code);
  }
  taosMemoryFree(str.p);
  taosMemoryFree(pat.p);
  taosMemoryFree(repl.p);
  taosMemoryFree(mtStr.p);
  taosMemoryFree(buf.p);
  regexCharsFree(&chars);
  regexCharsFree(&replChars);
  taosRegexMatcherRelease(rowMatcher);
  taosRegexMatcherRelease(constMatcher);
  return code;
}

int32_t regexpLikeFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  return regexpDo(pInput, inputNum, pOutput, FUNCTION_TYPE_REGEXP_LIKE);
}

int32_t regexpSubstrFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  return regexpDo(pInput, inputNum, pOutput, FUNCTION_TYPE_REGEXP_SUBSTR);
}

int32_t regexpInstrFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  return regexpDo(pInput, inputNum, pOutput, FUNCTION_TYPE_REGEXP_INSTR);
}

int32_t regexpReplaceFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  return regexpDo(pInput, inputNum, pOutput, FUNCTION_TYPE_REGEXP_REPLACE);
}
