/*
 * Copyright (c) 2019 TAOS Data, Inc. <jhtao@taosdata.com>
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

/*
 * Timestamp shifting for repeatable replays (DS 6.23).
 *
 * Replaying a recording twice writes the same primary keys, so the second pass
 * updates the first instead of adding data. Shifting every replayed write forward by
 * a whole repetition period makes each round new data.
 *
 * Only writes are rewritten. A recorded SELECT keeps its own time window: replay
 * reproduces what the client asked for, and silently moving a query would change the
 * question rather than re-asking it.
 *
 * The rewrite is deliberately conservative -- it only touches a timestamp that is
 * unambiguously one:
 *   - `INSERT ... VALUES` : the first field of each value row, either a quoted
 *     date-time literal ('YYYY-MM-DD[ T]HH:MM:SS[.frac][Z|+hh:mm]') or a bare epoch
 *     integer (10/13/16/19 digits = s/ms/us/ns);
 *   - line-protocol payloads : the trailing timestamp of each line, scaled by the
 *     recorded precision.
 * `now` / `now-1d` style expressions, tag literals and non-timestamp columns are
 * copied verbatim, so the rewrite cannot silently corrupt unrelated data.
 */

#include <ctype.h>
#include <stdio.h>
#include <string.h>

#include "replayInt.h"
#include "taos.h"

#define SHIFT_US_PER_SEC  INT64_C(1000000)
#define SHIFT_NS_PER_US   INT64_C(1000)
#define SHIFT_SQL_MAX_TS_LITERAL 40

static bool shiftIsSpace(char c) { return c == ' ' || c == '\t' || c == '\n' || c == '\r'; }
static bool shiftIsDigit(char c) { return c >= '0' && c <= '9'; }

/* ------------------------------------------------------------------ buffer */

typedef struct {
  char   *data;
  int32_t len;
  int32_t cap;
  bool    oom;
} SShiftBuf;

static void shiftBufInit(SShiftBuf *b, int32_t cap) {
  b->data = (char *)taosMemoryMalloc((size_t)cap);
  b->len = 0;
  b->cap = (b->data != NULL) ? cap : 0;
  b->oom = (b->data == NULL);
}

static bool shiftBufReserve(SShiftBuf *b, int32_t extra) {
  if (b->oom) return false;
  if (b->len + extra <= b->cap) return true;
  int32_t cap = (b->cap > 0) ? b->cap : 256;
  while (b->len + extra > cap) {
    if (cap > INT32_MAX / 2) {
      b->oom = true;
      return false;
    }
    cap *= 2;
  }
  char *p = (char *)taosMemoryRealloc(b->data, (size_t)cap);
  if (p == NULL) {
    b->oom = true;
    return false;
  }
  b->data = p;
  b->cap = cap;
  return true;
}

static void shiftBufPut(SShiftBuf *b, const char *p, int32_t n) {
  if (n <= 0 || !shiftBufReserve(b, n)) return;
  memcpy(b->data + b->len, p, (size_t)n);
  b->len += n;
}

static void shiftBufPutc(SShiftBuf *b, char c) { shiftBufPut(b, &c, 1); }

static void shiftBufDestroy(SShiftBuf *b) {
  taosMemoryFree(b->data);
  b->data = NULL;
  b->len = b->cap = 0;
}

static char *shiftBufFinish(SShiftBuf *b, int32_t *outLen) {
  if (b->oom || !shiftBufReserve(b, 1)) {
    shiftBufDestroy(b);
    return NULL;
  }
  b->data[b->len] = '\0';
  if (outLen != NULL) *outLen = b->len;
  char *data = b->data;
  b->data = NULL;
  b->len = b->cap = 0;
  return data;
}

/* -------------------------------------------------------------- civil time */

/* Days since 1970-01-01 for a proleptic Gregorian date (Howard Hinnant's algorithm). */
static int64_t shiftDaysFromCivil(int64_t y, int64_t m, int64_t d) {
  y -= (m <= 2) ? 1 : 0;
  int64_t era = (y >= 0 ? y : y - 399) / 400;
  int64_t yoe = y - era * 400;                             /* [0, 399] */
  int64_t doy = (153 * (m + (m > 2 ? -3 : 9)) + 2) / 5 + d - 1; /* [0, 365] */
  int64_t doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;     /* [0, 146096] */
  return era * 146097 + doe - 719468;
}

static void shiftCivilFromDays(int64_t z, int64_t *y, int64_t *m, int64_t *d) {
  z += 719468;
  int64_t era = (z >= 0 ? z : z - 146096) / 146097;
  int64_t doe = z - era * 146097;                                   /* [0, 146096] */
  int64_t yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365; /* [0, 399] */
  int64_t yy = yoe + era * 400;
  int64_t doy = doe - (365 * yoe + yoe / 4 - yoe / 100);            /* [0, 365] */
  int64_t mp = (5 * doy + 2) / 153;                                  /* [0, 11] */
  int64_t dd = doy - (153 * mp + 2) / 5 + 1;                         /* [1, 31] */
  int64_t mm = mp + (mp < 10 ? 3 : -9);                              /* [1, 12] */
  *y = yy + (mm <= 2 ? 1 : 0);
  *m = mm;
  *d = dd;
}

typedef struct {
  int64_t y, mo, d, h, mi, s;
  int64_t fracUs;    /* fractional second in microseconds */
  int32_t fracDigits; /* digits as written, 0 when absent */
  char    dtSep;     /* ' ' or 'T' between date and time */
  bool    hasTz;
  char    tz[8];     /* "Z" or "+08:00" / "-05:30" */
} SShiftTs;

static bool shiftReadFixed(const char *p, int32_t n, int32_t *idx, int32_t digits, int64_t *out) {
  if (*idx + digits > n) return false;
  int64_t v = 0;
  for (int32_t i = 0; i < digits; ++i) {
    char c = p[*idx + i];
    if (!shiftIsDigit(c)) return false;
    v = v * 10 + (c - '0');
  }
  *idx += digits;
  *out = v;
  return true;
}

static bool shiftParseTimestamp(const char *p, int32_t n, SShiftTs *ts) {
  int32_t idx = 0;
  memset(ts, 0, sizeof(*ts));
  if (!shiftReadFixed(p, n, &idx, 4, &ts->y)) return false;
  if (idx >= n || p[idx] != '-') return false;
  ++idx;
  if (!shiftReadFixed(p, n, &idx, 2, &ts->mo)) return false;
  if (idx >= n || p[idx] != '-') return false;
  ++idx;
  if (!shiftReadFixed(p, n, &idx, 2, &ts->d)) return false;
  if (idx >= n) {
    /* A bare date is a complete timestamp: local midnight (or, for a literal inside a
     * recording, the same wall clock the writer used). The range checks below still
     * apply, so '2026-13-01' stays rejected. */
    ts->dtSep = 0;
    ts->h = ts->mi = ts->s = 0;
    return ts->y >= 1970 && ts->y <= 2400 && ts->mo >= 1 && ts->mo <= 12 && ts->d >= 1 && ts->d <= 31;
  }
  char sep = p[idx];
  /* Keep the space-only case explicit so a truncated date-time is not mistaken for a
   * bare date. */
  if (sep != ' ' && sep != 'T') return false;
  ts->dtSep = sep;
  ++idx;
  if (!shiftReadFixed(p, n, &idx, 2, &ts->h)) return false;
  if (idx >= n || p[idx] != ':') return false;
  ++idx;
  if (!shiftReadFixed(p, n, &idx, 2, &ts->mi)) return false;
  if (idx >= n || p[idx] != ':') return false;
  ++idx;
  if (!shiftReadFixed(p, n, &idx, 2, &ts->s)) return false;

  if (idx < n && p[idx] == '.') {
    ++idx;
    int32_t digits = 0;
    int64_t frac = 0;
    while (idx < n && shiftIsDigit(p[idx])) {
      if (digits < 6) frac = frac * 10 + (p[idx] - '0');
      ++digits;
      ++idx;
    }
    if (digits == 0) return false;
    for (int32_t i = digits; i < 6; ++i) frac *= 10;
    ts->fracUs = frac;
    ts->fracDigits = digits;
  }

  if (idx < n) {
    char c = p[idx];
    if (c == 'Z' || c == 'z') {
      ts->hasTz = true;
      ts->tz[0] = 'Z';
      ts->tz[1] = '\0';
      ++idx;
    } else if (c == '+' || c == '-') {
      int32_t start = idx;
      ++idx;
      if (idx + 2 > n) return false;
      idx += 2;
      if (idx < n && p[idx] == ':') {
        ++idx;
        if (idx + 2 > n) return false;
        idx += 2;
      } else if (idx + 1 < n && shiftIsDigit(p[idx]) && shiftIsDigit(p[idx + 1])) {
        /* ISO 8601 basic format: '+hhmm'. Operators type it, and a recorded literal may
         * carry it too; the offset itself is parsed the same way either way. */
        idx += 2;
      }
      int32_t w = idx - start;
      if (w >= (int32_t)sizeof(ts->tz)) return false;
      memcpy(ts->tz, p + start, (size_t)w);
      ts->tz[w] = '\0';
      ts->hasTz = true;
    }
  }

  if (idx != n) return false;
  if (ts->mo < 1 || ts->mo > 12 || ts->d < 1 || ts->d > 31) return false;
  if (ts->h > 23 || ts->mi > 59 || ts->s > 59) return false;
  if (ts->y < 1970 || ts->y > 2400) return false;
  return true;
}

/* Shift a parsed wall-clock timestamp and reformat it with the same shape. The
 * timezone suffix is preserved verbatim, so shifting the wall clock by N seconds
 * shifts the instant by N seconds regardless of the recorded offset. */
static bool shiftFormatTimestamp(const SShiftTs *ts, int64_t shiftUs, char *out, size_t outCap) {
  int64_t days = shiftDaysFromCivil(ts->y, ts->mo, ts->d);
  int64_t sec = days * 86400 + ts->h * 3600 + ts->mi * 60 + ts->s;

  int64_t totalUs = sec * SHIFT_US_PER_SEC + ts->fracUs + shiftUs;
  int64_t newSec = totalUs / SHIFT_US_PER_SEC;
  int64_t frac = totalUs - newSec * SHIFT_US_PER_SEC;
  if (newSec < 0) return false;

  int64_t yy, mm, dd;
  shiftCivilFromDays(newSec / 86400, &yy, &mm, &dd);
  int64_t rem = newSec % 86400;
  if (rem < 0) {
    rem += 86400;
    shiftCivilFromDays(newSec / 86400 - 1, &yy, &mm, &dd);
  }
  int64_t hh = rem / 3600;
  int64_t mi = (rem % 3600) / 60;
  int64_t ss = rem % 60;

  char fracBuf[16];
  fracBuf[0] = '\0';
  if (ts->fracDigits > 0 || frac != 0) {
    int32_t digits = ts->fracDigits > 6 ? 6 : ts->fracDigits;
    if (frac != 0) {
      /* A fractional shift must not be dropped just because the recorded literal had
       * no fraction; extend the output precision to the microseconds actually used. */
      int32_t need = 6;
      int64_t probe = frac;
      while (need > 1 && probe % 10 == 0) {
        probe /= 10;
        --need;
      }
      if (ts->fracDigits == 0 && need < 3) need = 3;
      if (need > digits) digits = need;
    }
    int64_t scaled = frac;
    for (int32_t i = digits; i < 6; ++i) scaled /= 10;
    (void)snprintf(fracBuf, sizeof(fracBuf), ".%0*lld", digits, (long long)scaled);
  }

  if (ts->dtSep == 0) {
    return snprintf(out, outCap, "%04lld-%02lld-%02lld%s", (long long)yy, (long long)mm, (long long)dd,
                    ts->hasTz ? ts->tz : "") > 0;
  }
  return snprintf(out, outCap, "%04lld-%02lld-%02lld%c%02lld:%02lld:%02lld%s%s", (long long)yy, (long long)mm,
                  (long long)dd, ts->dtSep, (long long)hh, (long long)mi, (long long)ss, fracBuf,
                  ts->hasTz ? ts->tz : "") > 0;
}

/* Quoted literal -> shifted literal. Returns false when the literal is not a date. */
static bool shiftQuotedLiteral(const char *lit, int32_t n, int64_t shiftUs, char *out, size_t outCap) {
  SShiftTs ts;
  if (n <= 0 || n >= SHIFT_SQL_MAX_TS_LITERAL) return false;
  if (!shiftParseTimestamp(lit, n, &ts)) return false;
  return shiftFormatTimestamp(&ts, shiftUs, out, outCap);
}

/* ----------------------------------------------------------------- epoch us */

/* Offset in seconds carried by a '+hh[:mm]' / '-hh[:mm]' / 'Z' suffix. */
static bool shiftTzOffsetSec(const SShiftTs *ts, int64_t *outSec) {
  if (!ts->hasTz) return false;
  const char *z = ts->tz;
  if (z[0] == 'Z' || z[0] == 'z') {
    *outSec = 0;
    return true;
  }
  if (z[0] != '+' && z[0] != '-') return false;
  if (!shiftIsDigit(z[1]) || !shiftIsDigit(z[2])) return false;
  int32_t hh = (z[1] - '0') * 10 + (z[2] - '0');
  int32_t mm = 0;
  if (z[3] == ':' && shiftIsDigit(z[4]) && shiftIsDigit(z[5])) {
    mm = (z[4] - '0') * 10 + (z[5] - '0');
  } else if (z[3] != '\0' && shiftIsDigit(z[3]) && shiftIsDigit(z[4])) {
    mm = (z[3] - '0') * 10 + (z[4] - '0');
  }
  int64_t off = (int64_t)hh * 3600 + (int64_t)mm * 60;
  *outSec = (z[0] == '-') ? -off : off;
  return true;
}

/*
 * One parsed timestamp -> microseconds since the epoch. An explicit offset makes the
 * instant unambiguous; without one the literal is a local wall clock, which is what a
 * browser or a CLI produces by default, so the C library owns the conversion.
 */
static bool shiftTsToEpochUs(const SShiftTs *ts, int64_t *outUs) {
  int64_t days = shiftDaysFromCivil(ts->y, ts->mo, ts->d);
  int64_t sec = days * 86400 + ts->h * 3600 + ts->mi * 60 + ts->s;
  int64_t off = 0;
  if (shiftTzOffsetSec(ts, &off)) {
    *outUs = (sec - off) * SHIFT_US_PER_SEC + ts->fracUs;
    return true;
  }
  struct tm tm;
  memset(&tm, 0, sizeof(tm));
  tm.tm_year = (int)(ts->y - 1900);
  tm.tm_mon = (int)(ts->mo - 1);
  tm.tm_mday = (int)ts->d;
  tm.tm_hour = (int)ts->h;
  tm.tm_min = (int)ts->mi;
  tm.tm_sec = (int)ts->s;
  tm.tm_isdst = -1;
  time_t t = taosMktime(&tm, NULL);
  if (t == (time_t)-1) return false;
  *outUs = (int64_t)t * SHIFT_US_PER_SEC + ts->fracUs;
  return true;
}

/* Bare epoch integer of 10/13/16/19 digits (s/ms/us/ns) -> microseconds. */
static bool shiftEpochDigitsToUs(const char *p, int32_t n, int64_t *outUs) {
  if (p == NULL || (n != 10 && n != 13 && n != 16 && n != 19)) return false;
  int64_t v = 0;
  for (int32_t i = 0; i < n; ++i) {
    if (!shiftIsDigit(p[i])) return false;
    v = v * 10 + (p[i] - '0');
  }
  if (n == 10) {
    v *= SHIFT_US_PER_SEC;
  } else if (n == 13) {
    v *= SHIFT_NS_PER_US;
  } else if (n == 19) {
    v /= SHIFT_NS_PER_US;
  }
  *outUs = v;
  return true;
}

static bool shiftQuotedLiteralToUs(const char *lit, int32_t n, int64_t *outUs) {
  SShiftTs ts;
  if (n <= 0 || n >= SHIFT_SQL_MAX_TS_LITERAL) return false;
  if (!shiftParseTimestamp(lit, n, &ts)) return false;
  return shiftTsToEpochUs(&ts, outUs);
}

bool replayParseStartTime(const char *text, int64_t *outUs, bool *isNow) {
  if (isNow != NULL) *isNow = false;
  if (text == NULL || outUs == NULL) return false;
  const char *p = text;
  while (shiftIsSpace(*p)) ++p;
  size_t n = strlen(p);
  while (n > 0 && shiftIsSpace(p[n - 1])) --n;
  if (n == 0) return false;

  /* "now" stays symbolic: the caller resolves it once the input is loaded, so a long
   * load does not push the requested start into the past. */
  if (n == 3 && (p[0] | 0x20) == 'n' && (p[1] | 0x20) == 'o' && (p[2] | 0x20) == 'w') {
    if (isNow != NULL) *isNow = true;
    *outUs = 0;
    return true;
  }

  if (shiftEpochDigitsToUs(p, (int32_t)n, outUs)) return true;

  SShiftTs ts;
  if (n < (size_t)SHIFT_SQL_MAX_TS_LITERAL && shiftParseTimestamp(p, (int32_t)n, &ts)) {
    return shiftTsToEpochUs(&ts, outUs);
  }
  return false;
}

/* Local-time offset, in seconds, in effect at one UTC instant. */
static int64_t shiftLocalOffsetSec(int64_t utcSec) {
  time_t    t = (time_t)utcSec;
  struct tm lt;
  memset(&lt, 0, sizeof(lt));
  if (taosLocalTime(&t, &lt, NULL, 0, NULL) == NULL) return 0;
  int64_t local = shiftDaysFromCivil(lt.tm_year + 1900, lt.tm_mon + 1, lt.tm_mday) * 86400 +
                  lt.tm_hour * 3600 + lt.tm_min * 60 + lt.tm_sec;
  return local - utcSec;
}

bool replayResolveRepeat(bool haveStartTime, int32_t requested, int32_t *out) {
  if (out == NULL) return false;
  if (requested < 0) return false;
  if (!haveStartTime && requested > 1) return false;
  *out = (requested == 0) ? (haveStartTime ? REPLAY_REPEAT_DEFAULT : 1) : requested;
  return true;
}

int64_t replayRoundCycleUs(int64_t spanUs) {
  return (spanUs > 0 ? spanUs : 0) + REPLAY_ROUND_GAP_US;
}

int64_t replayRoundShiftUs(int64_t startTimeUs, int64_t anchorUs, int64_t spanUs, int32_t round) {
  /* anchorUs is the recorded instant that maps onto startTimeUs: usually the wall
   * clock at the timeline origin, so every write keeps (data_ts - write_wall_ts). */
  return startTimeUs - anchorUs + (int64_t)round * replayRoundCycleUs(spanUs);
}

bool replayParseAlignInterval(const char *text, int64_t *outUs) {
  if (text == NULL || outUs == NULL) return false;
  const char *p = text;
  while (shiftIsSpace(*p)) ++p;
  if (!shiftIsDigit(*p)) return false;
  int64_t value = 0;
  while (shiftIsDigit(*p)) {
    int32_t digit = *p - '0';
    if (value > (INT64_MAX - digit) / 10) return false;
    value = value * 10 + digit;
    ++p;
  }
  while (shiftIsSpace(*p)) ++p;
  int64_t multiplier = SHIFT_US_PER_SEC;
  if (*p != '\0') {
    const char *unit = p;
    while (*p != '\0' && !shiftIsSpace(*p)) ++p;
    size_t unitLen = (size_t)(p - unit);
    while (shiftIsSpace(*p)) ++p;
    if (*p != '\0') return false;
    if (unitLen == 2 && (unit[1] == 's' || unit[1] == 'S')) {
      if (unit[0] == 'u' || unit[0] == 'U') {
        multiplier = 1;
      } else if (unit[0] == 'm' || unit[0] == 'M') {
        multiplier = 1000;
      } else {
        return false;
      }
    } else if (unitLen == 1) {
      if (unit[0] == 's' || unit[0] == 'S') {
        multiplier = SHIFT_US_PER_SEC;
      } else if (unit[0] == 'm' || unit[0] == 'M') {
        multiplier = SHIFT_US_PER_SEC * 60;
      } else if (unit[0] == 'h' || unit[0] == 'H') {
        multiplier = SHIFT_US_PER_SEC * 3600;
      } else {
        return false;
      }
    } else {
      return false;
    }
  }
  if (value <= 0 || value > INT64_MAX / multiplier) return false;
  *outUs = value * multiplier;
  return true;
}

static int64_t shiftFloorMod(int64_t value, int64_t intervalUs) {
  int64_t remainder = value % intervalUs;
  if (remainder < 0) remainder += intervalUs;
  return remainder;
}

int64_t replayAlignShiftUs(int64_t shiftUs, int64_t intervalUs) {
  if (intervalUs <= 0) return shiftUs;
  int64_t remainder = shiftFloorMod(shiftUs, intervalUs);
  if (remainder == 0) return shiftUs;
  if (remainder <= intervalUs / 2) return shiftUs - remainder;
  if (shiftUs > INT64_MAX - (intervalUs - remainder)) return shiftUs - remainder;
  return shiftUs + (intervalUs - remainder);
}

int64_t replayAlignShiftUpUs(int64_t shiftUs, int64_t intervalUs) {
  if (intervalUs <= 0) return shiftUs;
  int64_t remainder = shiftFloorMod(shiftUs, intervalUs);
  if (remainder == 0) return shiftUs;
  if (shiftUs > INT64_MAX - (intervalUs - remainder)) return INT64_MAX;
  return shiftUs + (intervalUs - remainder);
}

int64_t replayAlignCycleUs(int64_t cycleUs, int64_t intervalUs) {
  if (intervalUs <= 0) return cycleUs;
  if (cycleUs <= 0) return intervalUs;
  int64_t remainder = cycleUs % intervalUs;
  if (remainder == 0) return cycleUs;
  if (cycleUs > INT64_MAX - (intervalUs - remainder)) return INT64_MAX;
  return cycleUs + (intervalUs - remainder);
}

bool replayCheckedAddI64(int64_t a, int64_t b, int64_t *out) {
  if (out == NULL) return false;
  if (b > 0 && a > INT64_MAX - b) return false;
  if (b < 0 && a < INT64_MIN - b) return false;
  *out = a + b;
  return true;
}

bool replayCheckedSubI64(int64_t a, int64_t b, int64_t *out) {
  if (out == NULL) return false;
  if (b > 0 && a < INT64_MIN + b) return false;
  if (b < 0 && a > INT64_MAX + b) return false;
  *out = a - b;
  return true;
}

bool replayCheckedMulI64(int64_t a, int64_t b, int64_t *out) {
  if (out == NULL) return false;
  if (a == 0 || b == 0) {
    *out = 0;
    return true;
  }
  if (a > 0) {
    if (b > 0) {
      if (a > INT64_MAX / b) return false;
    } else if (b < INT64_MIN / a) {
      return false;
    }
  } else {
    if (b > 0) {
      if (a < INT64_MIN / b) return false;
    } else if (b < INT64_MAX / a) {
      return false;
    }
  }
  *out = a * b;
  return true;
}

bool replayPlanAlignedStart(int64_t rawStartUs, int64_t anchorUs, int64_t intervalUs, bool isNow,
                            int64_t *alignedStartUs, int64_t *alignedShiftUs,
                            bool *waitForAlignedStart) {
  if (alignedStartUs == NULL || alignedShiftUs == NULL) return false;
  int64_t rawShiftUs = 0;
  if (!replayCheckedSubI64(rawStartUs, anchorUs, &rawShiftUs)) return false;
  int64_t alignedShiftUsValue = isNow ? replayAlignShiftUpUs(rawShiftUs, intervalUs)
                                      : replayAlignShiftUs(rawShiftUs, intervalUs);
  int64_t alignedStartUsValue = 0;
  if (!replayCheckedAddI64(anchorUs, alignedShiftUsValue, &alignedStartUsValue)) return false;
  *alignedStartUs = alignedStartUsValue;
  *alignedShiftUs = alignedShiftUsValue;
  if (waitForAlignedStart != NULL) {
    *waitForAlignedStart = isNow && alignedStartUsValue > rawStartUs;
  }
  return true;
}

int64_t replayWallClockWaitUs(int64_t startTimeUs, int64_t cycleUs, int32_t round, int64_t nowUs) {
  /* Round r starts at startTimeUs + r * cycleUs. A round paced by --time-scale
   * can finish well before that instant, so the caller waits out the difference
   * before starting the round; that keeps the replay timeline from drifting
   * further ahead from one round to the next. Timestamps within the round still
   * follow --time-scale and may lead the local clock by up to the recorded span. */
  int64_t plannedUs = startTimeUs + (int64_t)round * cycleUs;
  return plannedUs > nowUs ? plannedUs - nowUs : 0;
}

bool replayFormatLocalTime(int64_t us, char *out, size_t outCap) {
  if (out == NULL || outCap == 0) return false;
  int64_t sec = us / SHIFT_US_PER_SEC;
  int64_t fracUs = us % SHIFT_US_PER_SEC;
  if (fracUs < 0) {
    fracUs += SHIFT_US_PER_SEC;
    --sec;
  }
  int64_t local = sec + shiftLocalOffsetSec(sec);
  int64_t days = local / 86400;
  int64_t rem = local % 86400;
  if (rem < 0) {
    rem += 86400;
    --days;
  }
  int64_t y, mo, d;
  shiftCivilFromDays(days, &y, &mo, &d);
  int32_t n = snprintf(out, outCap, "%04lld-%02lld-%02lld %02lld:%02lld:%02lld.%03lld", (long long)y,
                       (long long)mo, (long long)d, (long long)(rem / 3600), (long long)((rem % 3600) / 60),
                       (long long)(rem % 60), (long long)(fracUs / 1000));
  return n > 0 && (size_t)n < outCap;
}

/* Bare integer -> shifted integer, keeping the recorded unit (s/ms/us/ns). */
static bool shiftEpochLiteral(const char *lit, int32_t n, int64_t shiftUs, char *out, size_t outCap) {
  if (n != 10 && n != 13 && n != 16 && n != 19) return false;
  int64_t v = 0;
  for (int32_t i = 0; i < n; ++i) {
    if (!shiftIsDigit(lit[i])) return false;
    v = v * 10 + (lit[i] - '0');
  }
  int64_t unitNs = 1;
  if (n == 10) {
    unitNs = INT64_C(1000000000);
  } else if (n == 13) {
    unitNs = INT64_C(1000000);
  } else if (n == 16) {
    unitNs = INT64_C(1000);
  }
  int64_t ns = v * unitNs;
  ns += shiftUs * SHIFT_NS_PER_US;
  if (ns < 0) return false;
  int64_t shifted = ns / unitNs;
  (void)snprintf(out, outCap, "%lld", (long long)shifted);
  return true;
}

/* ------------------------------------------------------------------ INSERT */

static bool shiftStartsWithInsert(const char *sql, int32_t len) {
  int32_t i = 0;
  while (i < len && shiftIsSpace(sql[i])) ++i;
  static const char kw[] = "insert";
  for (int32_t k = 0; k < 6; ++k, ++i) {
    if (i >= len) return false;
    char c = sql[i];
    if (c >= 'A' && c <= 'Z') c = (char)(c - 'A' + 'a');
    if (c != kw[k]) return false;
  }
  return true;
}

/* Index just past the VALUES keyword, or -1. Quote-aware so a '\''value\'' token or a
 * `values` identifier cannot be mistaken for the clause. */
static int32_t shiftFindValuesKeyword(const char *sql, int32_t len) {
  int32_t i = 0;
  while (i < len) {
    char c = sql[i];
    if (c == '\'' || c == '`' || c == '"') {
      char q = c;
      ++i;
      while (i < len) {
        if (sql[i] == q) {
          if (q == '\'' && i + 1 < len && sql[i + 1] == '\'') {
            i += 2;
            continue;
          }
          ++i;
          break;
        }
        ++i;
      }
      continue;
    }
    char lowered = c;
    if (lowered >= 'A' && lowered <= 'Z') lowered = (char)(lowered - 'A' + 'a');
    if (lowered == 'v' && i + 5 <= len) {
      bool match = true;
      static const char kw[] = "values";
      for (int32_t k = 0; k < 6; ++k) {
        char ch = sql[i + k];
        if (ch >= 'A' && ch <= 'Z') ch = (char)(ch - 'A' + 'a');
        if (ch != kw[k]) {
          match = false;
          break;
        }
      }
      if (match) {
        bool leftBoundary = (i == 0) || !(isalnum((unsigned char)sql[i - 1]) || sql[i - 1] == '_');
        bool rightBoundary = (i + 6 >= len) || !(isalnum((unsigned char)sql[i + 6]) || sql[i + 6] == '_');
        if (leftBoundary && rightBoundary) return i + 6;
      }
    }
    ++i;
  }
  return -1;
}

char *replayShiftSqlTimestamps(const char *sql, int32_t len, int64_t shiftUs, int32_t *outLen) {
  if (outLen != NULL) *outLen = 0;
  if (sql == NULL || len <= 0 || shiftUs == 0) return NULL;
  if (!shiftStartsWithInsert(sql, len)) return NULL;

  int32_t valuesEnd = shiftFindValuesKeyword(sql, len);
  if (valuesEnd < 0) return NULL;

  SShiftBuf out;
  shiftBufInit(&out, len + 128);
  shiftBufPut(&out, sql, valuesEnd);

  int32_t i = valuesEnd;
  int32_t depth = 0;
  bool    rowStart = false;
  bool    changed = false;

  while (i < len && !out.oom) {
    char c = sql[i];
    if (c == '`' || c == '"') {
      char q = c;
      shiftBufPutc(&out, c);
      ++i;
      while (i < len) {
        char d = sql[i];
        shiftBufPutc(&out, d);
        ++i;
        if (d == q) break;
      }
      continue;
    }
    if (c == '(') {
      shiftBufPutc(&out, c);
      ++i;
      ++depth;
      if (depth == 1) rowStart = true;
      continue;
    }
    if (c == ')') {
      shiftBufPutc(&out, c);
      ++i;
      if (depth > 0) --depth;
      continue;
    }
    if (depth == 1 && rowStart) {
      /* Leading spaces belong to the row, the field starts after them. */
      int32_t s0 = i;
      while (i < len && shiftIsSpace(sql[i])) ++i;
      shiftBufPut(&out, sql + s0, i - s0);
      if (i >= len) break;

      if (sql[i] == '\'') {
        int32_t q0 = i;
        ++i;
        while (i < len) {
          if (sql[i] == '\'') {
            if (i + 1 < len && sql[i + 1] == '\'') {
              i += 2;
              continue;
            }
            ++i;
            break;
          }
          ++i;
        }
        int32_t q1 = i; /* exclusive */
        char    buf[80];
        if (q1 - q0 >= 2 &&
            shiftQuotedLiteral(sql + q0 + 1, q1 - q0 - 2, shiftUs, buf, sizeof(buf))) {
          /* The literal keeps its quotes: an unquoted date-time is not valid here. */
          shiftBufPutc(&out, '\'');
          shiftBufPut(&out, buf, (int32_t)strlen(buf));
          shiftBufPutc(&out, '\'');
          changed = true;
        } else {
          shiftBufPut(&out, sql + q0, q1 - q0);
        }
        rowStart = false;
        continue;
      }

      int32_t t0 = i;
      while (i < len && sql[i] != ',' && sql[i] != ')') ++i;
      int32_t t1 = i;
      int32_t te = t1;
      while (te > t0 && shiftIsSpace(sql[te - 1])) --te;
      char numBuf[32];
      if (shiftEpochLiteral(sql + t0, te - t0, shiftUs, numBuf, sizeof(numBuf))) {
        shiftBufPut(&out, numBuf, (int32_t)strlen(numBuf));
        shiftBufPut(&out, sql + te, t1 - te);
        changed = true;
      } else {
        shiftBufPut(&out, sql + t0, t1 - t0);
      }
      rowStart = false;
      continue;
    }
    shiftBufPutc(&out, c);
    ++i;
  }

  if (out.oom || !changed) {
    shiftBufDestroy(&out);
    return NULL;
  }
  return shiftBufFinish(&out, outLen);
}

/* --------------------------------------------------------------------- SML */

static int64_t shiftSmlUnitNs(int32_t precision) {
  switch (precision) {
    case TSDB_SML_TIMESTAMP_HOURS:
      return INT64_C(3600) * INT64_C(1000000000);
    case TSDB_SML_TIMESTAMP_MINUTES:
      return INT64_C(60) * INT64_C(1000000000);
    case TSDB_SML_TIMESTAMP_SECONDS:
      return INT64_C(1000000000);
    case TSDB_SML_TIMESTAMP_MILLI_SECONDS:
      return INT64_C(1000000);
    case TSDB_SML_TIMESTAMP_MICRO_SECONDS:
      return INT64_C(1000);
    case TSDB_SML_TIMESTAMP_NANO_SECONDS:
      return INT64_C(1);
    default:
      /* Not configured: the server would interpret the number with the database
       * precision, which the replayer cannot know here. Leave the payload alone
       * rather than guess and shift by the wrong factor. */
      return 0;
  }
}

/* Locate the trailing timestamp token of one line-protocol entry. Trailing blanks and
 * the CR of a CRLF pair belong to the line, not to the token. */
static bool shiftSmlTokenBounds(const char *line, int32_t len, int32_t *tokStart, int32_t *tokEnd) {
  int32_t end = len;
  while (end > 0 && (line[end - 1] == '\r' || line[end - 1] == ' ' || line[end - 1] == '\t')) --end;
  int32_t start = end;
  while (start > 0 && line[start - 1] != ' ' && line[start - 1] != '\t') --start;
  if (start == end) return false;
  *tokStart = start;
  *tokEnd = end;
  return true;
}

/* Trailing token -> epoch integer in the recorded unit. Shared by the rewrite and the
 * probe so the two can never disagree about which token is the timestamp. */
static bool shiftSmlTokenValue(const char *line, int32_t len, int32_t precision, int32_t *tokStart,
                               int32_t *tokEnd, int64_t *value) {
  if (shiftSmlUnitNs(precision) <= 0) return false;
  int32_t start = 0;
  int32_t end = 0;
  if (!shiftSmlTokenBounds(line, len, &start, &end)) return false;
  int32_t digits = end - start;
  if (digits <= 0 || digits > 19) return false;
  int64_t v = 0;
  for (int32_t i = start; i < end; ++i) {
    if (!shiftIsDigit(line[i])) return false;
    v = v * 10 + (line[i] - '0');
  }
  if (tokStart != NULL) *tokStart = start;
  if (tokEnd != NULL) *tokEnd = end;
  *value = v;
  return true;
}

char *replayShiftSmlLine(const char *line, int32_t len, int32_t precision, int64_t shiftUs,
                         int32_t *outLen) {
  if (outLen != NULL) *outLen = 0;
  if (line == NULL || len <= 0 || shiftUs == 0) return NULL;

  int32_t tokStart = 0;
  int32_t tokEnd = 0;
  int64_t v = 0;
  if (!shiftSmlTokenValue(line, len, precision, &tokStart, &tokEnd, &v)) return NULL;
  int64_t unitNs = shiftSmlUnitNs(precision);

  int64_t ns = v * unitNs + shiftUs * SHIFT_NS_PER_US;
  if (ns < 0) return NULL;
  int64_t shifted = ns / unitNs;

  char num[32];
  int32_t numLen = snprintf(num, sizeof(num), "%lld", (long long)shifted);
  if (numLen <= 0) return NULL;

  SShiftBuf out;
  shiftBufInit(&out, len + numLen);
  shiftBufPut(&out, line, tokStart);
  shiftBufPut(&out, num, numLen);
  shiftBufPut(&out, line + tokEnd, len - tokEnd);
  return shiftBufFinish(&out, outLen);
}

char *replayShiftSmlTimestamps(const char *payload, int32_t len, int32_t precision, int64_t shiftUs,
                               int32_t *outLen) {
  if (outLen != NULL) *outLen = 0;
  if (payload == NULL || len <= 0 || shiftUs == 0) return NULL;
  if (shiftSmlUnitNs(precision) <= 0) return NULL;

  SShiftBuf out;
  shiftBufInit(&out, len + 64);
  int32_t start = 0;
  bool    changed = false;
  while (start <= len && !out.oom) {
    int32_t end = start;
    while (end < len && payload[end] != '\n') ++end;
    int32_t lineLen = end - start;
    int32_t shiftedLen = 0;
    char   *shifted = replayShiftSmlLine(payload + start, lineLen, precision, shiftUs, &shiftedLen);
    if (shifted != NULL) {
      shiftBufPut(&out, shifted, shiftedLen);
      taosMemoryFree(shifted);
      changed = true;
    } else if (lineLen > 0) {
      shiftBufPut(&out, payload + start, lineLen);
    }
    if (end < len) shiftBufPutc(&out, '\n');
    if (end >= len) break;
    start = end + 1;
  }

  if (out.oom || !changed) {
    shiftBufDestroy(&out);
    return NULL;
  }
  return shiftBufFinish(&out, outLen);
}

/* ------------------------------------------------------------------- probe */

/*
 * The probe walks the same payloads as the rewrite above and keeps only the resulting
 * instants. --start-time anchors the recording on its earliest *written* timestamp, so
 * one pass is what tells the caller where that is; the rewrite itself then stays a
 * constant offset, which is why the two cannot drift as long as both use these helpers.
 */
static void shiftProbeUpdate(int64_t us, int64_t *minUs, int64_t *maxUs) {
  if (us < *minUs) *minUs = us;
  if (us > *maxUs) *maxUs = us;
}

void replayProbeSqlTimestamps(const char *sql, int32_t len, int64_t *minUs, int64_t *maxUs) {
  if (sql == NULL || len <= 0 || minUs == NULL || maxUs == NULL) return;
  if (!shiftStartsWithInsert(sql, len)) return;
  int32_t valuesEnd = shiftFindValuesKeyword(sql, len);
  if (valuesEnd < 0) return;

  int32_t i = valuesEnd;
  int32_t depth = 0;
  bool    rowStart = false;
  while (i < len) {
    char c = sql[i];
    if (c == '`' || c == '"') {
      char q = c;
      ++i;
      while (i < len) {
        char d = sql[i];
        ++i;
        if (d == q) break;
      }
      continue;
    }
    if (c == '(') {
      ++i;
      ++depth;
      if (depth == 1) rowStart = true;
      continue;
    }
    if (c == ')') {
      ++i;
      if (depth > 0) --depth;
      continue;
    }
    if (depth == 1 && rowStart) {
      while (i < len && shiftIsSpace(sql[i])) ++i;
      if (i >= len) break;
      int64_t us = 0;
      if (sql[i] == '\'') {
        int32_t q0 = i;
        ++i;
        while (i < len) {
          if (sql[i] == '\'') {
            if (i + 1 < len && sql[i + 1] == '\'') {
              i += 2;
              continue;
            }
            ++i;
            break;
          }
          ++i;
        }
        int32_t q1 = i;
        if (q1 - q0 >= 2 && shiftQuotedLiteralToUs(sql + q0 + 1, q1 - q0 - 2, &us)) {
          shiftProbeUpdate(us, minUs, maxUs);
        }
      } else {
        int32_t t0 = i;
        while (i < len && sql[i] != ',' && sql[i] != ')') ++i;
        int32_t t1 = i;
        int32_t te = t1;
        while (te > t0 && shiftIsSpace(sql[te - 1])) --te;
        if (shiftEpochDigitsToUs(sql + t0, te - t0, &us)) shiftProbeUpdate(us, minUs, maxUs);
      }
      rowStart = false;
      continue;
    }
    ++i;
  }
}

void replayProbeSmlLine(const char *line, int32_t len, int32_t precision, int64_t *minUs, int64_t *maxUs) {
  if (line == NULL || len <= 0 || minUs == NULL || maxUs == NULL) return;
  int64_t v = 0;
  if (!shiftSmlTokenValue(line, len, precision, NULL, NULL, &v)) return;
  int64_t unitNs = shiftSmlUnitNs(precision);
  shiftProbeUpdate((v * unitNs) / SHIFT_NS_PER_US, minUs, maxUs);
}

void replayProbeSmlTimestamps(const char *payload, int32_t len, int32_t precision, int64_t *minUs,
                              int64_t *maxUs) {
  if (payload == NULL || len <= 0 || minUs == NULL || maxUs == NULL) return;
  int32_t start = 0;
  while (start <= len) {
    int32_t end = start;
    while (end < len && payload[end] != '\n') ++end;
    replayProbeSmlLine(payload + start, end - start, precision, minUs, maxUs);
    if (end >= len) break;
    start = end + 1;
  }
}
/* ------------------------------------------------------- session-wide probe */

void replayProbeWriteTimestamps(const SReplaySession *session, int64_t *minUs, int64_t *maxUs) {
  if (session == NULL || minUs == NULL || maxUs == NULL) return;
  for (int32_t i = 0; i < session->eventCount; ++i) {
    const SReplayEvent *e = &session->events[i];
    if (e->sql != NULL && e->sqlLen > 0) {
      replayProbeSqlTimestamps(e->sql, (int32_t)e->sqlLen, minUs, maxUs);
    }
    if (e->smlPayload == NULL || e->smlPayloadLen == 0) continue;
    if (replaySmlEventIsRaw(e->apiType)) {
      replayProbeSmlTimestamps((const char *)e->smlPayload, (int32_t)e->smlPayloadLen, e->smlPrecision,
                               minUs, maxUs);
      continue;
    }
    int32_t lineCount = 0;
    if (wlrDecodeSmlLines(e->smlPayload, (uint32_t)e->smlPayloadLen, NULL, 0, &lineCount) != WLR_DECODE_OK ||
        lineCount <= 0) {
      continue;
    }
    SWlrSmlLine *lines = (SWlrSmlLine *)taosMemoryMalloc((size_t)lineCount * sizeof(*lines));
    if (lines == NULL) continue;
    if (wlrDecodeSmlLines(e->smlPayload, (uint32_t)e->smlPayloadLen, lines, lineCount, &lineCount) ==
        WLR_DECODE_OK) {
      for (int32_t li = 0; li < lineCount; ++li) {
        replayProbeSmlLine((const char *)lines[li].bytes, (int32_t)lines[li].length, e->smlPrecision, minUs,
                           maxUs);
      }
    }
    taosMemoryFree(lines);
  }
}

/* ------------------------------------------------------------ STMT binds */

/*
 * Bound parameters carry no precision, so the unit is inferred from the magnitude of a
 * column's first non-null value. Only the epoch shapes the SQL rewriter already accepts
 * are considered; anything else means "this column is not an epoch timestamp" and the
 * caller leaves it untouched instead of shifting by a guessed factor.
 */
static int64_t shiftEpochDigitsUnitNs(int32_t digits) {
  switch (digits) {
    case 10:
      return INT64_C(1000000000);
    case 13:
      return INT64_C(1000000);
    case 16:
      return INT64_C(1000);
    case 19:
      return 1;
    default:
      return 0;
  }
}

static int32_t shiftDigitCount(int64_t value) {
  int64_t v = value < 0 ? -value : value;
  int32_t digits = 0;
  while (v > 0) {
    v /= 10;
    ++digits;
  }
  return digits;
}

uint8_t *replayShiftBindTimestamps(const uint8_t *blob, uint32_t blobLen, int64_t shiftUs,
                                   uint32_t *outLen) {
  if (outLen != NULL) *outLen = 0;
  if (blob == NULL || blobLen == 0 || shiftUs == 0) return NULL;

  int32_t count = 0;
  if (wlrDecodeBind(blob, blobLen, NULL, 0, &count) != WLR_DECODE_OK || count <= 0) return NULL;
  if (count > 1024) return NULL;

  SWlrBindCol       *cols = (SWlrBindCol *)taosMemoryCalloc((size_t)count, sizeof(*cols));
  SWlrBindEncodeCol *enc = (SWlrBindEncodeCol *)taosMemoryCalloc((size_t)count, sizeof(*enc));
  int32_t          **lengths = (int32_t **)taosMemoryCalloc((size_t)count, sizeof(*lengths));
  uint8_t          **values = (uint8_t **)taosMemoryCalloc((size_t)count, sizeof(*values));
  uint8_t           *out = NULL;
  if (cols == NULL || enc == NULL || lengths == NULL || values == NULL) goto cleanup;
  if (wlrDecodeBind(blob, blobLen, cols, count, &count) != WLR_DECODE_OK) goto cleanup;

  bool changed = false;
  for (int32_t i = 0; i < count; ++i) {
    enc[i].type = cols[i].type;
    enc[i].flags = cols[i].flags;
    enc[i].elemCount = cols[i].elemCount;
    enc[i].isNull = cols[i].isNull;
    enc[i].values = cols[i].values;
    enc[i].valueBytes = cols[i].valueBytes;

    if (cols[i].elemCount > 0 && wlrTypeIsVarLen(cols[i].type)) {
      lengths[i] = (int32_t *)taosMemoryCalloc((size_t)cols[i].elemCount, sizeof(int32_t));
      if (lengths[i] == NULL) goto cleanup;
      for (int32_t e = 0; e < cols[i].elemCount; ++e) {
        lengths[i][e] = (int32_t)wlrBindColLength(&cols[i], e);
      }
      enc[i].lengths = lengths[i];
    }

    if (cols[i].type != TSDB_DATA_TYPE_TIMESTAMP) continue;
    uint32_t width = wlrTypeFixedWidth(cols[i].type);
    if (width != sizeof(int64_t) || cols[i].elemCount <= 0) continue;

    int64_t unitNs = 0;
    for (int32_t e = 0; e < cols[i].elemCount; ++e) {
      if (cols[i].isNull[e] != 0) continue;
      int64_t v = 0;
      memcpy(&v, cols[i].values + (size_t)e * width, sizeof(v));
      unitNs = shiftEpochDigitsUnitNs(shiftDigitCount(v));
      break;
    }
    if (unitNs <= 0) continue;

    uint8_t *copy = (uint8_t *)taosMemoryMalloc(cols[i].valueBytes);
    if (copy == NULL) goto cleanup;
    values[i] = copy;
    if (cols[i].valueBytes > 0) memcpy(copy, cols[i].values, cols[i].valueBytes);
    enc[i].values = copy;

    for (int32_t e = 0; e < cols[i].elemCount; ++e) {
      if (cols[i].isNull[e] != 0) continue;
      int64_t v = 0;
      memcpy(&v, copy + (size_t)e * width, sizeof(v));
      int64_t ns = v * unitNs + shiftUs * SHIFT_NS_PER_US;
      if (ns < 0) continue; /* shifting this element would move it before the epoch */
      int64_t shifted = ns / unitNs;
      memcpy(copy + (size_t)e * width, &shifted, sizeof(shifted));
      changed = true;
    }
  }

  if (changed) {
    uint32_t need = wlrBindEncodedSize(enc, count);
    if (need != UINT32_MAX) {
      out = (uint8_t *)taosMemoryMalloc(need);
      if (out != NULL) {
        int32_t written = wlrEncodeBind(out, need, enc, count);
        if (written < 0) {
          taosMemoryFree(out);
          out = NULL;
        } else if (outLen != NULL) {
          *outLen = (uint32_t)written;
        }
      }
    }
  }

cleanup:
  for (int32_t i = 0; i < count; ++i) {
    taosMemoryFree(lengths != NULL ? lengths[i] : NULL);
    taosMemoryFree(values != NULL ? values[i] : NULL);
  }
  taosMemoryFree(lengths);
  taosMemoryFree(values);
  taosMemoryFree(cols);
  taosMemoryFree(enc);
  return out;
}
