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

#ifdef DARWIN
#define _XOPEN_SOURCE
#else
#define _XOPEN_SOURCE 500
#endif

#define _BSD_SOURCE
#define _DEFAULT_SOURCE
#include "ttime.h"
#include "taoserror.h"
#include "tcommon.h"
#include "tlog.h"

/* taosMktime clears errno before calling mktime and returns (time_t)-1 on failure.
 * But (time_t)-1 is also the valid epoch 1969-12-31 23:59:59 UTC, so a genuine
 * failure is distinguished only by errno being set. */
#define TAOS_MKTIME_FAILED(_r) ((_r) == (time_t)-1 && ERRNO != TSDB_CODE_SUCCESS)

static int32_t parseFraction(char* str, char** end, int32_t timePrec, int64_t* pFraction);
static int32_t parseTimeWithTz(const char* timestr, int64_t* time, int32_t timePrec, char delim);
static int32_t parseLocaltimeDst(char* timestr, int32_t len, int64_t* utime, int32_t timePrec, char delim, timezone_t tz);
static char*   forwardToTimeStringEnd(char* str);
static bool    checkTzPresent(const char* str, int32_t len);
static int32_t parseTimezone(char* str, int64_t* tzOffset);
static int64_t taosDaysFromCivil(int64_t y, int32_t m, int32_t d);
static bool convertSecondsToTicks(int64_t seconds, int64_t fraction,
                                 int64_t factor, int64_t* ticks);

static int32_t tzallocErrorCode(void) {
  int32_t errnoCode = ERRNO;
  switch (errnoCode) {
    case 0:
    case ENOENT:  // ENOENT means the requested zoneinfo file does not exist
      return TSDB_CODE_PAR_INVALID_TIMEZONE;
    case EMFILE:  // EMFILE means this process reached its file descriptor limit
    case ENFILE:  // ENFILE means the system-wide file table is exhausted
    default:
      return TAOS_SYSTEM_ERROR(errnoCode);
  }
}

// Build the user-visible detail for a rejected timezone and log the failure.
static void tzReportError(const char *func, int32_t lino, int32_t code,
                          const char *tzStr) {
  if (code == TSDB_CODE_PAR_INVALID_TIMEZONE) {
    SET_ERROR_MSG("Invalid or unsupported timezone: '%s'",
                  tzStr == NULL ? "" : tzStr);
    uError("%s failed at line %d since %s", func, lino, terrMsg);
    return;
  }
  uError("%s failed at line %d since %s", func, lino, tstrerror(code));
}

// Reject the input when `cond` holds, keeping the guard wording readable.
#define TZ_REJECT_IF(cond)                        \
  TSDB_CHECK_CONDITION(!(cond), code, lino, _end, \
                       TSDB_CODE_PAR_INVALID_TIMEZONE)

int32_t taosParseTime(const char* timestr, int64_t* utime, int32_t len, int32_t timePrec, timezone_t tz) {
  /* parse datatime string in with tz */
  if (strnchr(timestr, 'T', len, false) != NULL) {
    if (checkTzPresent(timestr, len)) {
      return parseTimeWithTz(timestr, utime, timePrec, 'T');
    } else {
      return parseLocaltimeDst((char*)timestr, len, utime, timePrec, 'T', tz);
    }
  } else {
    if (checkTzPresent(timestr, len)) {
      return parseTimeWithTz(timestr, utime, timePrec, 0);
    } else {
      return parseLocaltimeDst((char*)timestr, len, utime, timePrec, 0, tz);
    }
  }
}

bool checkTzPresent(const char* str, int32_t len) {
  char*   seg = forwardToTimeStringEnd((char*)str);
  int32_t seg_len = len - (int32_t)(seg - str);

  char* c = &seg[seg_len - 1];
  for (int32_t i = 0; i < seg_len; ++i) {
    if (0 == *c) {
      break;
    }
    if (*c == 'Z' || *c == 'z' || *c == '+' || *c == '-') {
      return true;
    }
    c--;
  }

  return false;
}

char* forwardToTimeStringEnd(char* str) {
  int32_t i = 0;
  int32_t numOfSep = 0;

  while (str[i] != 0 && numOfSep < 2) {
    if (str[i++] == ':') {
      numOfSep++;
    }
  }

  while (str[i] >= '0' && str[i] <= '9') {
    i++;
  }

  return &str[i];
}

int32_t parseFraction(char* str, char** end, int32_t timePrec, int64_t* pFraction) {
  int32_t i = 0;
  int64_t fraction = 0;

  const int32_t MILLI_SEC_FRACTION_LEN = 3;
  const int32_t MICRO_SEC_FRACTION_LEN = 6;
  const int32_t NANO_SEC_FRACTION_LEN = 9;

  int32_t factor[9] = {1, 10, 100, 1000, 10000, 100000, 1000000, 10000000, 100000000};
  int32_t times = 1;

  while (str[i] >= '0' && str[i] <= '9') {
    i++;
  }

  int32_t totalLen = i;
  if (totalLen <= 0) {
    TAOS_RETURN(TSDB_CODE_INVALID_PARA);
  }

  /* parse the fraction */
  if (timePrec == TSDB_TIME_PRECISION_MILLI) {
    /* only use the initial 3 bits */
    if (i >= MILLI_SEC_FRACTION_LEN) {
      i = MILLI_SEC_FRACTION_LEN;
    }

    times = MILLI_SEC_FRACTION_LEN - i;
  } else if (timePrec == TSDB_TIME_PRECISION_MICRO) {
    if (i >= MICRO_SEC_FRACTION_LEN) {
      i = MICRO_SEC_FRACTION_LEN;
    }
    times = MICRO_SEC_FRACTION_LEN - i;
  } else if (timePrec == TSDB_TIME_PRECISION_NANO) {
    if (i >= NANO_SEC_FRACTION_LEN) {
      i = NANO_SEC_FRACTION_LEN;
    }
    times = NANO_SEC_FRACTION_LEN - i;
  } else {
    TAOS_RETURN(TSDB_CODE_INVALID_PARA);
  }

  fraction = strnatoi(str, i) * factor[times];
  *end = str + totalLen;
  *pFraction = fraction;

  TAOS_RETURN(TSDB_CODE_SUCCESS);
}


int32_t parseTimezone(char* str, int64_t* tzOffset) {
  if (str[0] != '+' && str[0] != '-') {
    TAOS_RETURN(TSDB_CODE_INVALID_PARA);
  }

  char h1 = str[1];
  if (h1 != '0' && h1 != '1') {
    TAOS_RETURN(TSDB_CODE_INVALID_PARA);
  }

  char h2 = str[2];
  if (h2 < '0' || h2 > '9') {
    TAOS_RETURN(TSDB_CODE_INVALID_PARA);
  }

  char m1 = '0', m2 = '0';
  if (str[3] != 0) {
    const char *p = (str[3] == ':') ? (str + 4) : (str + 3);

    m1 = p[0];
    if (m1 < '0' || m1 > '5') {
      TAOS_RETURN(TSDB_CODE_INVALID_PARA);
    }

    m2 = p[1];
    if (m2 < '0' || m2 > '9') {
      TAOS_RETURN(TSDB_CODE_INVALID_PARA);
    }

    if (p[2] != 0) {
      TAOS_RETURN(TSDB_CODE_INVALID_PARA);
    }
  }

  int64_t h = (h1 - '0') * 10 + (h2 - '0');
  int64_t m = (m1 - '0') * 10 + (m2 - '0');
  if (h > 14 || m > 59 || (h == 14 && m != 0)) {
    TAOS_RETURN(TSDB_CODE_INVALID_PARA);
  }

  *tzOffset = (h * 3600 + m * 60) * (str[0] == '+' ? -1 : 1);
  TAOS_RETURN(TSDB_CODE_SUCCESS);
}

int32_t offsetOfTimezone(char* tzStr, int64_t* offset) {
  if (tzStr && (tzStr[0] == 'z' || tzStr[0] == 'Z')) {
    *offset = 0;
    return TSDB_CODE_SUCCESS;
  }
  return parseTimezone(tzStr, offset);
}

/*
 * Normalize a fixed-offset timezone string to POSIX TZ format for tzalloc().
 * Handles: Z, +HH, +HHMM, +HH:MM, -HH, -HHMM, -HH:MM.
 * Two-digit hours required; single-digit (+8) is rejected.
 */
static bool normalizeOffsetTzCommon(const char *val, char *buf, int32_t bufLen) {
  if (val == NULL || val[0] == '\0') return false;

  if ((val[0] == 'Z' || val[0] == 'z') && val[1] == '\0') {
    tstrncpy(buf, "UTC", bufLen);
    return true;
  }

  if (val[0] != '+' && val[0] != '-') return false;

  char        sign = val[0];
  const char *p = val + 1;
  if (!(p[0] >= '0' && p[0] <= '9') || !(p[1] >= '0' && p[1] <= '9')) return false;
  int hours = (p[0] - '0') * 10 + (p[1] - '0');
  p += 2;

  int minutes = 0;
  if (*p == ':') {
    p++;
    if (!(p[0] >= '0' && p[0] <= '9') || !(p[1] >= '0' && p[1] <= '9')) return false;
    minutes = (p[0] - '0') * 10 + (p[1] - '0');
    p += 2;
  } else if (p[0] >= '0' && p[0] <= '9' && p[1] >= '0' && p[1] <= '9') {
    minutes = (p[0] - '0') * 10 + (p[1] - '0');
    p += 2;
  }
  if (*p != '\0') return false;
  if (hours > 14 || minutes > 59 || (hours == 14 && minutes > 0)) return false;

  /* Zero offset is always UTC regardless of input format (+0000, -00:00, etc.) */
  if (hours == 0 && minutes == 0) {
    tstrncpy(buf, "UTC", bufLen);
    return true;
  }

  /* Use "UTC" as the abbreviation for all fixed-offset timezones.
   * POSIX sign convention: + = west, - = east.
   *
   * The documented behaviour, and what every existing test asserts
   * (test_tz_config_display, test_tz_scalar_functions), is the POSIX reading: a
   * bare "+08:00" means UTC-8.  The sign is carried through unchanged so that
   * every platform backend - including the Windows one, whose
   * parseTimezoneOffset() treats a "<abbr>+N" suffix as east-negative - decodes
   * the same offset.  Flipping it on one platform only would make "+08:00" mean
   * UTC+8 on Windows and UTC-8 on Linux, a 16 hour divergence. */
  if (minutes == 0) {
    snprintf(buf, bufLen, "<UTC>%c%d", sign, hours);
  } else {
    snprintf(buf, bufLen, "<UTC>%c%d:%02d", sign, hours, minutes);
  }
  return true;
}

// Normalize an unsigned POSIX UTC offset, such as UTC0 or UTC8:30, to the
// signed form already accepted by all platform backends.
static bool normalizeUnsignedUtcOffset(const char *val, char *buf,
                                       int32_t bufLen) {
  if (val == NULL || strncasecmp(val, "UTC", 3) != 0) {
    return false;
  }

  const char *p = val + 3;
  int32_t     hours = 0;
  int32_t     digits = 0;
  while (*p >= '0' && *p <= '9' && digits < 2) {
    hours = hours * 10 + (*p - '0');
    p++;
    digits++;
  }
  if (digits == 0 || (*p >= '0' && *p <= '9')) {
    return false;
  }

  int32_t minutes = 0;
  if (*p == ':') {
    p++;
    if (p[0] < '0' || p[0] > '9' || p[1] < '0' || p[1] > '9' ||
        p[2] != '\0') {
      return false;
    }
    minutes = (p[0] - '0') * 10 + (p[1] - '0');
  } else if (*p != '\0') {
    return false;
  }

  if (hours > 14 || minutes > 59 || (hours == 14 && minutes != 0)) {
    return false;
  }

  int32_t written;
  if (minutes == 0) {
    written = snprintf(buf, bufLen, "UTC+%d", hours);
  } else {
    written = snprintf(buf, bufLen, "UTC+%d:%02d", hours, minutes);
  }
  return written >= 0 && written < bufLen;
}

// Rewrite the leading "UTC" of a UTC-prefixed literal in uppercase, keeping
// the offset suffix untouched, so tzalloc() and the normalized config value
// never carry a lowercase abbreviation.
static void canonicalizeUtcPrefix(const char *val, char *buf, int32_t bufLen) {
  (void)snprintf(buf, bufLen, "UTC%s", val + 3);
}

bool taosIsNamedTimezoneLiteral(const char *tzStr) {
  return tzStr != NULL && (strchr(tzStr, '/') != NULL ||
                           strncasecmp(tzStr, "UTC", 3) == 0 ||
                           strncasecmp(tzStr, "GMT", 3) == 0);
}

int32_t taosValidateTimezone(const char *tzStr, timezone_t *pTz) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;

  TZ_REJECT_IF(tzStr == NULL || tzStr[0] == '\0');

  char posixBuf[TD_TIMEZONE_LEN] = {0};
  bool isUnsignedUtc =
      normalizeUnsignedUtcOffset(tzStr, posixBuf, sizeof(posixBuf));
  bool isUtcOnly = strcasecmp(tzStr, "UTC") == 0;

  /* Reject ambiguous abbreviations: 2-6 uppercase letters, no slash, not UTC */
  {
    const char *p = tzStr;
    bool        allUpper = true;
    bool        hasSlash = false;
    int32_t     len = 0;
    while (*p) {
      if (*p == '/') hasSlash = true;
      if (*p < 'A' || *p > 'Z') allUpper = false;
      p++;
      len++;
    }
    TZ_REJECT_IF(allUpper && len >= 2 && !isUtcOnly);
    TZ_REJECT_IF(!hasSlash && tzStr[0] != '+' && tzStr[0] != '-'
                 && !isUtcOnly
                 && strncasecmp(tzStr, "UTC+", 4) != 0
                 && strncasecmp(tzStr, "UTC-", 4) != 0
                 && !isUnsignedUtc
                 && !(tzStr[0] == 'Z' && tzStr[1] == '\0')
                 && !(tzStr[0] == 'z' && tzStr[1] == '\0'));
  }

  /* Normalize fixed-offset for tzalloc */
  const char *tzName = tzStr;
  if (isUtcOnly) {
    // Canonicalize the case so tzalloc() always sees "UTC".
    tzName = "UTC";
  } else if (tzStr[0] == '+' || tzStr[0] == '-') {
    TZ_REJECT_IF(!normalizeOffsetTzCommon(tzStr, posixBuf, sizeof(posixBuf)));
    tzName = posixBuf;
  } else if (strncasecmp(tzStr, "UTC+", 4) == 0 ||
             strncasecmp(tzStr, "UTC-", 4) == 0) {
    /*
     * All UTC offset formats use POSIX sign convention (+ = west, - = east).
     *  - "UTC+8", "UTC-10" -> short form, only the prefix case is normalized.
     *  - "UTC+08:00", "UTC+0530" -> long form, strip the "UTC" prefix
     *    and convert to angle-bracket format (sign preserved).
     */
    const char *off = tzStr + 4;       /* digits after 'UTC+' or 'UTC-' */
    bool isIso = false;
    for (const char *q = off; *q; q++) {
      if (*q == ':' || (q - off >= 2 && *q >= '0' && *q <= '9')) {
        isIso = true;
        break;
      }
    }
    if (isIso) {
      const char *src = tzStr + 3;     /* "+08:00" or "-0530" etc. */
      char padded[TD_TIMEZONE_LEN];
      if (src[1] >= '0' && src[1] <= '9' && !(src[2] >= '0' && src[2] <= '9')) {
        snprintf(padded, sizeof(padded), "%c0%s", src[0], src + 1);
        src = padded;
      }
      TZ_REJECT_IF(!normalizeOffsetTzCommon(src, posixBuf, sizeof(posixBuf)));
      tzName = posixBuf;
    } else {
      // Pure POSIX "UTC+8" / "UTC-10": the offset is already canonical.
      canonicalizeUtcPrefix(tzStr, posixBuf, sizeof(posixBuf));
      tzName = posixBuf;
    }
  } else if (isUnsignedUtc) {
    tzName = posixBuf;
  } else if (normalizeOffsetTzCommon(tzStr, posixBuf, sizeof(posixBuf))) {
    tzName = posixBuf;
  }

  timezone_t tz = tzalloc(tzName);
  TSDB_CHECK_NULL(tz, code, lino, _end, tzallocErrorCode());

  if (pTz != NULL) {
    *pTz = tz;
  } else {
    tzfree(tz);
  }

_end:
  if (code != TSDB_CODE_SUCCESS) {
    tzReportError(__func__, lino, code, tzStr);
  }
  TAOS_RETURN(code);
}

/*
 * Normalize a fixed-offset string to POSIX UTC+h[:mm] format.
 * Input: sign + digits (+08:00, +0800, +08, -05:30, -0530, -05)
 * All offsets use POSIX sign convention: + = west, - = east.
 * Output: "UTC+8", "UTC-5:30", etc. (sign preserved, format simplified)
 * Returns true on success.
 */
static bool normalizeOffsetToPosixUtc(const char *val, char *buf, int32_t bufLen) {
  if (val == NULL || (val[0] != '+' && val[0] != '-')) return false;

  char        sign = val[0];
  const char *p = val + 1;
  if (!(p[0] >= '0' && p[0] <= '9') || !(p[1] >= '0' && p[1] <= '9')) return false;
  int hours = (p[0] - '0') * 10 + (p[1] - '0');
  p += 2;

  int minutes = 0;
  if (*p == ':') {
    p++;
    if (!(p[0] >= '0' && p[0] <= '9') || !(p[1] >= '0' && p[1] <= '9')) return false;
    minutes = (p[0] - '0') * 10 + (p[1] - '0');
    p += 2;
  } else if (p[0] >= '0' && p[0] <= '9' && p[1] >= '0' && p[1] <= '9') {
    minutes = (p[0] - '0') * 10 + (p[1] - '0');
    p += 2;
  }
  if (*p != '\0') return false;
  if (hours > 14 || minutes > 59 || (hours == 14 && minutes > 0)) return false;

  /* All offset formats use POSIX sign convention: + = west, - = east */
  if (minutes == 0) {
    snprintf(buf, bufLen, "UTC%c%d", sign, hours);
  } else {
    snprintf(buf, bufLen, "UTC%c%d:%02d", sign, hours, minutes);
  }
  return true;
}

int32_t taosValidateAndNormalizeTimezone(const char *tzStr,
                                         char *normBuf, int32_t normBufLen,
                                         timezone_t *pTz) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;

  TZ_REJECT_IF(tzStr == NULL || tzStr[0] == '\0' || normBufLen < 8);

  // Custom DST rules are reserved for internally generated Windows rules.
  TZ_REJECT_IF(strchr(tzStr, ',') != NULL);

  /* Z/z -> UTC */
  if ((tzStr[0] == 'Z' || tzStr[0] == 'z') && tzStr[1] == '\0') {
    tstrncpy(normBuf, "UTC", normBufLen);
    goto validate;
  }

  /* Reject GMT series explicitly */
  TZ_REJECT_IF(strncasecmp(tzStr, "GMT", 3) == 0
               && (tzStr[3] == '\0' || tzStr[3] == '+' || tzStr[3] == '-'));

  /* UTC alone */
  if (strcasecmp(tzStr, "UTC") == 0) {
    tstrncpy(normBuf, "UTC", normBufLen);
    goto validate;
  }

  // Unsigned POSIX form: UTC0, UTC8, UTC8:30.
  if (normalizeUnsignedUtcOffset(tzStr, normBuf, normBufLen)) {
    goto validate;
  }

  /* UTC offset prefix: all formats use POSIX sign convention (+ = west, - = east). */
  if (strncasecmp(tzStr, "UTC", 3) == 0 && (tzStr[3] == '+' || tzStr[3] == '-')) {
    const char *off = tzStr + 4;
    bool isIso = false;
    for (const char *q = off; *q; q++) {
      if (*q == ':' || (q - off >= 2 && *q >= '0' && *q <= '9')) {
        isIso = true;
        break;
      }
    }
    if (isIso) {
      /* Long form: UTC+08:00, UTC+0530 -> simplify to UTC+h[:mm]. */
      const char *src = tzStr + 3; /* "+08:00" or "-0530" etc. */
      char padded[TD_TIMEZONE_LEN];
      if (src[1] >= '0' && src[1] <= '9' && !(src[2] >= '0' && src[2] <= '9')) {
        /* single digit hour like "+8:00" -> pad to "+08:00" */
        snprintf(padded, sizeof(padded), "%c0%s", src[0], src + 1);
        src = padded;
      }
      TZ_REJECT_IF(!normalizeOffsetToPosixUtc(src, normBuf, normBufLen));
    } else {
      /* Short form: UTC-8, UTC+10 - keep the offset and canonicalize the case. */
      canonicalizeUtcPrefix(tzStr, normBuf, normBufLen);
    }
    goto validate;
  }

  /* Bare fixed offset: +08:00, +0800, +08, -05:30, etc. -> POSIX UTC+h[:mm]. */
  if (tzStr[0] == '+' || tzStr[0] == '-') {
    /* Require 2-digit hours */
    TZ_REJECT_IF(!(tzStr[1] >= '0' && tzStr[1] <= '9')
                 || !(tzStr[2] >= '0' && tzStr[2] <= '9'));
    TZ_REJECT_IF(!normalizeOffsetToPosixUtc(tzStr, normBuf, normBufLen));
    goto validate;
  }

  /* IANA name (contains '/') - pass through. */
  {
    const char *p = tzStr;
    bool hasSlash = false;
    while (*p) {
      if (*p == '/') { hasSlash = true; break; }
      p++;
    }
    if (hasSlash) {
      tstrncpy(normBuf, tzStr, normBufLen);
      goto validate;
    }
  }

  /* Windows canonical name - try mapping to IANA. */
  {
    const char *ianaName = taosWindowsNameToIana(tzStr);
    if (ianaName != NULL) {
      tstrncpy(normBuf, ianaName, normBufLen);
      goto validate;
    }
  }

  /* Reject ambiguous abbreviations and anything else without a slash */
  code = TSDB_CODE_PAR_INVALID_TIMEZONE;
  lino = __LINE__;
  goto _end;

validate:
  {
    timezone_t tz = tzalloc(normBuf);
    TSDB_CHECK_NULL(tz, code, lino, _end, tzallocErrorCode());
    if (pTz != NULL) {
      *pTz = tz;
    } else {
      tzfree(tz);
    }
  }

_end:
  if (code != TSDB_CODE_SUCCESS) {
    tzReportError(__func__, lino, code, tzStr);
  }
  TAOS_RETURN(code);
}

#undef TZ_REJECT_IF

/*
 * rfc3339 format:
 * 2013-04-12T15:52:01+08:00
 * 2013-04-12T15:52:01.123+08:00
 *
 * 2013-04-12T15:52:01Z
 * 2013-04-12T15:52:01.123Z
 *
 * iso-8601 format:
 * 2013-04-12T15:52:01+0800
 * 2013-04-12T15:52:01.123+0800
 */
int32_t parseTimeWithTz(const char* timestr, int64_t* time, int32_t timePrec, char delim) {
  int64_t factor = TSDB_TICK_PER_SECOND(timePrec);
  int64_t tzOffset = 0;

  struct tm tm = {0};

  char* str;
  if (delim == 'T') {
    str = taosStrpTime(timestr, "%Y-%m-%dT%H:%M:%S", &tm);
  } else if (delim == 0) {
    str = taosStrpTime(timestr, "%Y-%m-%d %H:%M:%S", &tm);
  } else {
    str = NULL;
  }

  if (str == NULL) {
    TAOS_RETURN(TSDB_CODE_INVALID_PARA);
  }

#if defined(WINDOWS) || defined(TD_ASTRA)
  int64_t seconds = user_mktime64(tm.tm_year + 1900, tm.tm_mon + 1, tm.tm_mday,
                                  tm.tm_hour, tm.tm_min, tm.tm_sec, 0);
#else
  errno = 0;
  int64_t seconds = taosTimeGm(&tm);
  if (TAOS_MKTIME_FAILED(seconds)) {
    TAOS_RETURN(TAOS_SYSTEM_ERROR(ERRNO));
  }
#endif

  int64_t fraction = 0;
  str = forwardToTimeStringEnd((char*)timestr);

  if (str[0] == '.') {
    str += 1;
    TAOS_CHECK_RETURN(parseFraction(str, &str, timePrec, &fraction));
  }
  if (str[0] == '+' || str[0] == '-') {
    TAOS_CHECK_RETURN(parseTimezone(str, &tzOffset));
  } else if ((str[0] != 'Z' && str[0] != 'z') || str[1] != '\0') {
    TAOS_RETURN(TSDB_CODE_INVALID_PARA);
  }
  if (!convertSecondsToTicks(seconds + tzOffset, fraction, factor, time)) {
    TAOS_RETURN(TSDB_CODE_INVALID_PARA);
  }

  TAOS_RETURN(TSDB_CODE_SUCCESS);
}

static FORCE_INLINE bool validateTm(struct tm* pTm) {
  if (pTm == NULL) {
    return false;
  }

  int32_t dayOfMonth[12] = {31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31};

  int32_t leapYearMonthDay = 29;
  int32_t year = pTm->tm_year + 1900;
  bool    isLeapYear = ((year % 100) == 0) ? ((year % 400) == 0) : ((year % 4) == 0);

  if (isLeapYear && (pTm->tm_mon == 1)) {
    if (pTm->tm_mday > leapYearMonthDay) {
      return false;
    }
  } else {
    if (pTm->tm_mday > dayOfMonth[pTm->tm_mon]) {
      return false;
    }
  }

  return true;
}

int32_t parseLocaltimeDst(char* timestr, int32_t len, int64_t* utime, int32_t timePrec, char delim, timezone_t tz) {
  *utime = 0;
  struct tm tm = {0};
  tm.tm_isdst = -1;

  char* str;
  if (delim == 'T') {
    str = taosStrpTime(timestr, "%Y-%m-%dT%H:%M:%S", &tm);
  } else if (delim == 0) {
    str = taosStrpTime(timestr, "%Y-%m-%d %H:%M:%S", &tm);
  } else {
    str = NULL;
  }

  if (str == NULL || (((str - timestr) < len) && (*str != '.')) || !validateTm(&tm)) {
    // if parse failed, try "%Y-%m-%d" format
    str = taosStrpTime(timestr, "%Y-%m-%d", &tm);
    if (str == NULL || (((str - timestr) < len) && (*str != '.')) || !validateTm(&tm)) {
      TAOS_RETURN(TSDB_CODE_INVALID_PARA);
    }
  }

  errno = 0;
  time_t seconds = taosMktime(&tm, tz);
  if (TAOS_MKTIME_FAILED(seconds)) {
    TAOS_RETURN(TAOS_SYSTEM_ERROR(ERRNO));
  }

  int64_t fraction = 0;
  if (*str == '.') {
    /* parse the second fraction part */
    TAOS_CHECK_RETURN(parseFraction(str + 1, &str, timePrec, &fraction));
  }

  if (!convertSecondsToTicks((int64_t)seconds, fraction,
                             TSDB_TICK_PER_SECOND(timePrec), utime)) {
    TAOS_RETURN(TSDB_CODE_INVALID_PARA);
  }
  TAOS_RETURN(TSDB_CODE_SUCCESS);
}

char getPrecisionUnit(int32_t precision) {
  static char units[3] = {TIME_UNIT_MILLISECOND, TIME_UNIT_MICROSECOND, TIME_UNIT_NANOSECOND};
  switch (precision) {
    case TSDB_TIME_PRECISION_MILLI:
    case TSDB_TIME_PRECISION_MICRO:
    case TSDB_TIME_PRECISION_NANO:
      return units[precision];
    default:
      return 0;
  }
}

int64_t convertTimeAlignBound(int64_t ts, int8_t from, int8_t to, bool upper) {
  if (from == to || ts == TSKEY_MIN || ts == TSKEY_MAX) return ts;
  const int64_t factor = (from - to == 2 || to - from == 2) ? 1000000 : 1000;
  if (from > to) {
    int64_t rem = ts % factor;
    return ts / factor + (upper && rem > 0) - (!upper && rem < 0);
  }
  if (ts > INT64_MAX / factor) return TSKEY_MAX;
  if (ts < INT64_MIN / factor) return TSKEY_MIN;
  int64_t base = ts * factor;
  // Truncation toward zero maps ticks on both sides of zero to zero.
  if (upper && ts >= 0) return base > INT64_MAX - (factor - 1) ? TSKEY_MAX : base + factor - 1;
  if (!upper && ts <= 0) return base < INT64_MIN + (factor - 1) ? TSKEY_MIN : base - (factor - 1);
  return base;
}

int64_t convertVtableScanBound(int64_t ts, uint8_t vtablePrecision, uint8_t sourcePrecision, bool upper) {
  if (ts == TSKEY_MIN || ts == TSKEY_MAX || vtablePrecision > TSDB_TIME_PRECISION_NANO ||
      sourcePrecision > TSDB_TIME_PRECISION_NANO || vtablePrecision == sourcePrecision) {
    return ts;
  }
  if (vtablePrecision < sourcePrecision) {
    // A finer source truncates into the virtual-table tick. Cover the complete
    // source interval that maps to this inclusive virtual bound.
    return convertTimeAlignBound(ts, (int8_t)vtablePrecision, (int8_t)sourcePrecision, upper);
  }
  // On a coarser source, only ticks inside the closed range are valid.
  // Reverse TIME_ALIGN's outward rounding to ceil the lower bound and
  // floor the upper bound, including for pre-epoch timestamps.
  return convertTimeAlignBound(ts, (int8_t)vtablePrecision,
                               (int8_t)sourcePrecision, !upper);
}

int32_t makeTimestampKey(int64_t ts, int32_t precision, STimestampKey* key) {
  if (NULL == key || precision < TSDB_TIME_PRECISION_MILLI || precision > TSDB_TIME_PRECISION_NANO) {
    return TSDB_CODE_INVALID_PARA;
  }
  int64_t ticksPerSecond = TSDB_TICK_PER_SECOND(precision);
  int64_t remainder = ts % ticksPerSecond;
  key->seconds = ts / ticksPerSecond;
  if (remainder < 0) {
    --key->seconds;
    remainder += ticksPerSecond;
  }
  key->nanoseconds = remainder * (1000000000 / ticksPerSecond);
  return TSDB_CODE_SUCCESS;
}

int32_t compareTimestampPrecision(int64_t left, int32_t leftPrecision, int64_t right, int32_t rightPrecision,
                                  int32_t* result) {
  if (NULL == result) return TSDB_CODE_INVALID_PARA;
  if (leftPrecision < TSDB_TIME_PRECISION_MILLI || leftPrecision > TSDB_TIME_PRECISION_NANO ||
      rightPrecision < TSDB_TIME_PRECISION_MILLI || rightPrecision > TSDB_TIME_PRECISION_NANO) {
    return TSDB_CODE_INVALID_PARA;
  }
  if (leftPrecision == rightPrecision) {
    *result = (left > right) - (left < right);
    return TSDB_CODE_SUCCESS;
  }
  STimestampKey leftKey = {0};
  STimestampKey rightKey = {0};
  TAOS_CHECK_RETURN(makeTimestampKey(left, leftPrecision, &leftKey));
  TAOS_CHECK_RETURN(makeTimestampKey(right, rightPrecision, &rightKey));
  *result = (leftKey.seconds > rightKey.seconds) - (leftKey.seconds < rightKey.seconds);
  if (*result == 0) {
    *result = (leftKey.nanoseconds > rightKey.nanoseconds) - (leftKey.nanoseconds < rightKey.nanoseconds);
  }
  return TSDB_CODE_SUCCESS;
}

int32_t convertTimePrecisionChecked(int64_t ts, int32_t fromPrecision, int32_t toPrecision, int64_t* result) {
  if (result == NULL || fromPrecision < TSDB_TIME_PRECISION_MILLI || fromPrecision > TSDB_TIME_PRECISION_NANO ||
      toPrecision < TSDB_TIME_PRECISION_MILLI || toPrecision > TSDB_TIME_PRECISION_NANO) {
    return TSDB_CODE_INVALID_PARA;
  }
  int32_t difference = toPrecision - fromPrecision;
  int64_t factor = (difference == 2 || difference == -2) ? 1000000 : 1000;
  if (difference > 0) {
    if (ts > INT64_MAX / factor || ts < INT64_MIN / factor) {
      uError("timestamp precision conversion out of range, value:%" PRId64 " precision:%d->%d", ts,
             fromPrecision, toPrecision);
      return TSDB_CODE_OUT_OF_RANGE;
    }
    *result = ts * factor;
  } else if (difference < 0) {
    *result = ts / factor;
  } else {
    *result = ts;
  }
  return TSDB_CODE_SUCCESS;
}

int64_t convertTimePrecision(int64_t utime, int32_t fromPrecision, int32_t toPrecision) {
  switch (fromPrecision) {
    case TSDB_TIME_PRECISION_MILLI: {
      switch (toPrecision) {
        case TSDB_TIME_PRECISION_MILLI:
          return utime;
        case TSDB_TIME_PRECISION_MICRO:
          if (utime > INT64_MAX / 1000) {
            return INT64_MAX;
          }
          if (utime < INT64_MIN / 1000) {
            return INT64_MIN;
          }
          return utime * 1000;
        case TSDB_TIME_PRECISION_NANO:
          if (utime > INT64_MAX / 1000000) {
            return INT64_MAX;
          }
          if (utime < INT64_MIN / 1000000) {
            return INT64_MIN;
          }
          return utime * 1000000;
        default:
          return utime;
      }
    }  // end from milli
    case TSDB_TIME_PRECISION_MICRO: {
      switch (toPrecision) {
        case TSDB_TIME_PRECISION_MILLI:
          return utime / 1000;
        case TSDB_TIME_PRECISION_MICRO:
          return utime;
        case TSDB_TIME_PRECISION_NANO:
          if (utime > INT64_MAX / 1000) {
            return INT64_MAX;
          }
          if (utime < INT64_MIN / 1000) {
            return INT64_MIN;
          }
          return utime * 1000;
        default:
          return utime;
      }
    }  // end from micro
    case TSDB_TIME_PRECISION_NANO: {
      switch (toPrecision) {
        case TSDB_TIME_PRECISION_MILLI:
          return utime / 1000000;
        case TSDB_TIME_PRECISION_MICRO:
          return utime / 1000;
        case TSDB_TIME_PRECISION_NANO:
          return utime;
        default:
          return utime;
      }
    }  // end from nano
    default: {
      return utime;  // only to pass windows compilation
    }
  }  // end switch fromPrecision

  return utime;
}

// !!!!notice:there are precision problems, double lose precison if time is too large, for example:
// 1626006833631000000*1.0 = double = 1626006833631000064
// int64_t convertTimePrecision(int64_t time, int32_t fromPrecision, int32_t toPrecision) {
//  static double factors[3][3] = {{1., 1000., 1000000.}, {1.0 / 1000, 1., 1000.}, {1.0 / 1000000, 1.0 / 1000, 1.}};
//  ((double)time * factors[fromPrecision][toPrecision]);
//}

int32_t convertTimeFromPrecisionToUnit(int64_t time, int32_t fromPrecision, char toUnit, int64_t* pRes) {
  if (NULL == pRes || fromPrecision < TSDB_TIME_PRECISION_MILLI || fromPrecision > TSDB_TIME_PRECISION_NANO) {
    return TSDB_CODE_INVALID_PARA;
  }
  int64_t seconds = 0;
  switch (toUnit) {
    case 'a': return convertTimePrecisionChecked(time, fromPrecision, TSDB_TIME_PRECISION_MILLI, pRes);
    case 'u': return convertTimePrecisionChecked(time, fromPrecision, TSDB_TIME_PRECISION_MICRO, pRes);
    case 'b': return convertTimePrecisionChecked(time, fromPrecision, TSDB_TIME_PRECISION_NANO, pRes);
    case 's': seconds = 1; break;
    case 'm': seconds = 60; break;
    case 'h': seconds = 3600; break;
    case 'd': seconds = 86400; break;
    case 'w': seconds = 604800; break;
    default: return TSDB_CODE_INVALID_PARA;
  }
  *pRes = time / (seconds * TSDB_TICK_PER_SECOND(fromPrecision));
  return TSDB_CODE_SUCCESS;
}

// Minimum days in N consecutive months (N = 0..12).
// Index 0 represents zero months.
static const int32_t MIN_DAYS_IN_N_MONTHS[13] = {
    0,    // 0
    28,   // 1
    59,   // 2
    89,   // 3
    120,  // 4
    150,  // 5
    181,  // 6
    212,  // 7
    242,  // 8
    273,  // 9
    303,  // 10
    334,  // 11
    365   // 12
};

/**
 * Convert a calendar-based duration (year or month) into the minimal possible
 * continuous time length with the specified time precision.
 *
 * This function is used to compare calendar intervals (such as INTERVAL and
 * SLIDING windows) against timestamp-based durations. Since calendar units
 * (months / years) do not have a fixed length in days, the conversion follows
 * a **minimum-duration strategy** to avoid overestimating the time range.
 *
 * Conversion rules:
 * - Month ('n' / 'N'):
 *   Interpreted as a count of consecutive calendar months. The result is the
 *   **minimum possible number of days** among all valid continuous-month
 *   windows, based on the real Gregorian calendar month lengths
 *   (28 / 30 / 31 days). A precomputed constant table is used.
 *
 * - Year ('y' / 'Y'):
 *   Interpreted as a count of consecutive calendar years. Each year is treated
 *   as 365 days. Leap years are intentionally ignored; the +/-1 day deviation is
 *   acceptable for window comparison purposes.
 *
 * General notes:
 * - The start month/year is not specified.
 * - Cross-year month sequences are allowed.
 * - The returned value represents the **minimum continuous duration** and is
 *   therefore safe for interval and sliding-window comparisons.
 *
 * @param time        Number of calendar units (months or years).
 * @param fromUnit    Calendar unit:
 *                    'n' or 'N' for month,
 *                    'y' or 'Y' for year.
 * @param toPrecision Target time precision:
 *                    TSDB_TIME_PRECISION_MILLI,
 *                    TSDB_TIME_PRECISION_MICRO,
 *                    TSDB_TIME_PRECISION_NANO.
 * @param pRes        Output parameter. On success, stores the converted duration
 *                    expressed in the specified precision.
 *
 * @return TSDB_CODE_SUCCESS on success,
 *         TSDB_CODE_INVALID_PARA if parameters are invalid.
 */

int32_t convertCalendarTimeFromUnitToPrecision(
    int64_t time,
    char fromUnit,
    int32_t toPrecision,
    int64_t* pRes
) {
    if (pRes == NULL) {
        return TSDB_CODE_INVALID_PARA;
    }

    if (toPrecision != TSDB_TIME_PRECISION_MILLI &&
        toPrecision != TSDB_TIME_PRECISION_MICRO &&
        toPrecision != TSDB_TIME_PRECISION_NANO) {
        return TSDB_CODE_INVALID_PARA;
    }

    static const int64_t factors[] = {
        NANOSECOND_PER_MSEC,  // milli
        NANOSECOND_PER_USEC,  // micro
        1                     // nano
    };

    int64_t totalDays = 0;

    switch (fromUnit) {
        case 'n':   // month
        case 'N': {
            if (time < 0) {
                return TSDB_CODE_INVALID_PARA;
            }

            int64_t years = time / 12;
            int32_t rem   = (int32_t)(time % 12);

            if (years > (INT64_MAX - MIN_DAYS_IN_N_MONTHS[rem]) / 365) {
              return TSDB_CODE_INVALID_PARA;
            }
            totalDays = years * 365 + MIN_DAYS_IN_N_MONTHS[rem];
            break;
        }

        case 'y':   // year
        case 'Y': {
            if (time < 0) {
                return TSDB_CODE_INVALID_PARA;
            }

            if (time > INT64_MAX / 365) {
              return TSDB_CODE_INVALID_PARA;
            }
            // Minimum days in consecutive time years (leap years ignored).
            totalDays = time * 365;
            break;
        }

        default:
            return TSDB_CODE_INVALID_PARA;
    }

    int64_t ticksPerDay = NANOSECOND_PER_DAY / factors[toPrecision];
    if (totalDays > INT64_MAX / ticksPerDay) {
      return TSDB_CODE_INVALID_PARA;
    }
    *pRes = totalDays * ticksPerDay;

    return TSDB_CODE_SUCCESS;
}

int32_t convertStringToTimestamp(int16_t type, char* inputData, int64_t timePrec, int64_t* timeVal, timezone_t tz, void* charsetCxt) {
  if (NULL == inputData || NULL == timeVal) {
    return TSDB_CODE_INVALID_PARA;
  }

  int32_t charLen = 0;
  char*   dataVal = NULL;

  if (IS_STR_DATA_BLOB(type)) {
    charLen = blobDataLen(inputData);
    dataVal = blobDataVal(inputData);
  } else {
    charLen = varDataLen(inputData);
    dataVal = varDataVal(inputData);
  }

  char* newColData;
  if (type == TSDB_DATA_TYPE_BINARY || type == TSDB_DATA_TYPE_VARBINARY || IS_STR_DATA_BLOB(type)) {
    newColData = taosMemoryCalloc(1, charLen + 1);
    if (NULL == newColData) {
      TAOS_RETURN(terrno);
    }
    (void)memcpy(newColData, dataVal, charLen);
    int32_t ret = taosParseTime(newColData, timeVal, charLen, (int32_t)timePrec, tz);
    if (ret != TSDB_CODE_SUCCESS) {
      taosMemoryFree(newColData);
      TAOS_RETURN(TSDB_CODE_INVALID_TIMESTAMP);
    }
    taosMemoryFree(newColData);
  } else if (type == TSDB_DATA_TYPE_NCHAR) {
    newColData = taosMemoryCalloc(1, charLen + TSDB_NCHAR_SIZE);
    if (NULL == newColData) {
      TAOS_RETURN(terrno);
    }
    int len = taosUcs4ToMbs((TdUcs4*)dataVal, charLen, newColData, charsetCxt);
    if (len < 0) {
      taosMemoryFree(newColData);
      TAOS_RETURN(TSDB_CODE_FAILED);
    }
    newColData[len] = 0;
    int32_t ret = taosParseTime(newColData, timeVal, len, (int32_t)timePrec, tz);
    if (ret != TSDB_CODE_SUCCESS) {
      taosMemoryFree(newColData);
      TAOS_RETURN(ret);
    }
    taosMemoryFree(newColData);
  } else {
    TAOS_RETURN(TSDB_CODE_FAILED);
  }
  TAOS_RETURN(TSDB_CODE_SUCCESS);
}

int32_t getDuration(int64_t val, char unit, int64_t* result, int32_t timePrecision) {
  int64_t milliseconds = 0;
  switch (unit) {
    case 'a': return convertTimePrecisionChecked(val, TSDB_TIME_PRECISION_MILLI, timePrecision, result);
    case 'u': return convertTimePrecisionChecked(val, TSDB_TIME_PRECISION_MICRO, timePrecision, result);
    case 'b': return convertTimePrecisionChecked(val, TSDB_TIME_PRECISION_NANO, timePrecision, result);
    case 's': milliseconds = MILLISECOND_PER_SECOND; break;
    case 'm': milliseconds = MILLISECOND_PER_MINUTE; break;
    case 'h': milliseconds = MILLISECOND_PER_HOUR; break;
    case 'd': milliseconds = MILLISECOND_PER_DAY; break;
    case 'w': milliseconds = MILLISECOND_PER_WEEK; break;
    default: return TSDB_CODE_OUT_OF_RANGE;
  }
  if (val > INT64_MAX / milliseconds || val < INT64_MIN / milliseconds) {
    return TSDB_CODE_OUT_OF_RANGE;
  }
  return convertTimePrecisionChecked(val * milliseconds, TSDB_TIME_PRECISION_MILLI, timePrecision, result);
}

/**
 * @brief Align timestamp to natural calendar boundary (week start/Month start/Year start)
 *
 * @param timestamp Input timestamp in specified precision
 * @param unit Time unit: 'w' (week), 'n' (month), 'y' (year)
 * @param value Period multiplier (e.g., 2 for 2 weeks)
 * @param offset Offset from boundary in same precision as timestamp
 * @param precision Time precision (TSDB_TIME_PRECISION_MILLI/MICRO/NANO)
 * @param firstDayOfWeek Week start (0=Sunday through 6=Saturday)
 * @param tz Timezone for calendar calculations
 * @return Aligned timestamp at natural boundary + offset
 *
 * Examples:
 * - alignToNaturalBoundary(ts, 'w', 1, 0, ..., 1, ...) -> Monday 00:00:00
 * - alignToNaturalBoundary(ts, 'n', 1, 0, ...) -> 1st of month 00:00:00
 * - alignToNaturalBoundary(ts, 'y', 1, 0, ...) -> Jan 1st 00:00:00
 */
int64_t alignToNaturalBoundary(int64_t timestamp, char unit, int64_t value, int64_t offset, int32_t precision,
                               int8_t firstDayOfWeek, timezone_t tz) {
  if (firstDayOfWeek < 0 || firstDayOfWeek > 6) {
    uError("%s invalid first day of week:%d", __FUNCTION__, firstDayOfWeek);
    return timestamp;
  }

  // Convert timestamp to seconds for calendar calculations
  int64_t   precisionFactor = TSDB_TICK_PER_SECOND(precision);
  time_t    t = timestamp / precisionFactor;
  struct tm tm;
  if (taosLocalTime(&t, &tm, NULL, 0,  tz) == NULL){
    uError("%s failed to get local time, code:%d", __FUNCTION__, ERRNO);
    return timestamp;
  }

  int64_t aligned = 0;

  switch (unit) {
    case 'w': {
      // Align to the configured week start at 00:00:00
      int daysSinceFirstDayOfWeek = (tm.tm_wday - firstDayOfWeek + 7) % 7;
      tm.tm_hour = 0;
      tm.tm_min = 0;
      tm.tm_sec = 0;
      tm.tm_isdst = -1;

      // For multi-week periods, align based on epoch
      if (value > 1) {
        if (value > INT64_MAX / 7) {
          return timestamp;
        }
        int64_t periodDays = value * 7;
        int32_t epochAnchorDay = (firstDayOfWeek - UNIX_EPOCH_WDAY + 7) % 7;
        int64_t currentDay = taosDaysFromCivil(tm.tm_year + 1900, tm.tm_mon + 1, tm.tm_mday);
        int64_t epochDay = taosDaysFromCivil(1970, 1, 1 + epochAnchorDay);
        int64_t daysBack = (currentDay - epochDay) % periodDays;
        if (daysBack < 0) {
          daysBack += periodDays;
        }
        if (daysBack > INT32_MAX) {
          return timestamp;
        }
        tm.tm_mday -= (int32_t)daysBack;
      } else {
        tm.tm_mday -= daysSinceFirstDayOfWeek;
      }

      time_t weekStartTime = taosMktime(&tm, tz);
      if (TAOS_MKTIME_FAILED(weekStartTime) ||
          !convertSecondsToTicks((int64_t)weekStartTime, 0, precisionFactor, &aligned)) {
        uError("%s failed to align week boundary, code:%d", __FUNCTION__, ERRNO);
        return timestamp;
      }
      break;
    }

    case 'n': {
      // Align to 1st of month 00:00:00
      tm.tm_mday = 1;
      tm.tm_hour = 0;
      tm.tm_min = 0;
      tm.tm_sec = 0;

      // For multi-month periods, align based on epoch
      if (value > 1) {
        int monthsSinceEpoch = (tm.tm_year - 70) * 12 + tm.tm_mon;
        int alignedMonths = (monthsSinceEpoch / value) * value;
        tm.tm_year = 70 + alignedMonths / 12;
        tm.tm_mon = alignedMonths % 12;
      }

      tm.tm_isdst = -1;
      aligned = (int64_t)taosMktime(&tm, tz) * precisionFactor;
      break;
    }

    case 'y': {
      // Align to Jan 1st 00:00:00
      tm.tm_mon = 0;
      tm.tm_mday = 1;
      tm.tm_hour = 0;
      tm.tm_min = 0;
      tm.tm_sec = 0;

      // For multi-year periods, align based on epoch
      if (value > 1) {
        int yearsSinceEpoch = tm.tm_year - 70;
        int alignedYears = (yearsSinceEpoch / value) * value;
        tm.tm_year = 70 + alignedYears;
      }

      tm.tm_isdst = -1;
      aligned = (int64_t)taosMktime(&tm, tz) * precisionFactor;
      break;
    }

    default:
      // For other units, return timestamp as-is
      return timestamp;
  }

  // Apply offset to the aligned boundary
  // Offset is already in the same precision as the timestamp
  // Example: PERIOD(1w, 1d) -> Monday 00:00:00 + 1 day = Tuesday 00:00:00
  return aligned + offset;
}

/*
 * n - months
 * y - Years
 * is not allowed, since the duration of month or year are both variable.
 *
 * b - nanoseconds;
 * u - microseconds;
 * a - Millionseconds
 * s - Seconds
 * m - Minutes
 * h - Hours
 * d - Days (24 hours)
 * w - Weeks (7 days)
 */
int32_t parseAbsoluteDuration(const char* token, int32_t tokenlen, int64_t* duration, char* unit,
                              int32_t timePrecision) {
  SET_ERRNO(0);
  char* endPtr = NULL;

  /* get the basic numeric value */
  int64_t timestamp = taosStr2Int64(token, &endPtr, 10);
  if ((timestamp == 0 && token[0] != '0') || ERRNO != 0) {
    TAOS_RETURN(TAOS_SYSTEM_ERROR(ERRNO));
  }

  /* natural month/year/quarter are not allowed in absolute duration */
  *unit = token[tokenlen - 1];
  if (IS_CALENDAR_TIME_DURATION(*unit)) {
    TAOS_RETURN(TSDB_CODE_INVALID_PARA);
  }

  return getDuration(timestamp, *unit, duration, timePrecision);
}

int32_t parseNatualDuration(const char* token, int32_t tokenLen, int64_t* duration, char* unit, int32_t timePrecision,
                            bool negativeAllow) {
  SET_ERRNO(0);

  /* get the basic numeric value */
  *duration = taosStr2Int64(token, NULL, 10);
  if ((*duration < 0 && !negativeAllow) || ERRNO != 0) {
    TAOS_RETURN(TAOS_SYSTEM_ERROR(ERRNO));
  }

  *unit = token[tokenLen - 1];
  if (*unit == 'N') {
    *unit = 'n';
  } else if (*unit == 'Y') {
    *unit = 'y';
  }
  if (*unit == 'q' || *unit == 'Q') {
    if (*duration > INT64_MAX / 3 || *duration < INT64_MIN / 3) {
      TAOS_RETURN(TSDB_CODE_INVALID_PARA);
    }
    *duration *= 3;
    *unit = 'n';
  }
  if (IS_CALENDAR_TIME_DURATION(*unit)) {
    TAOS_RETURN(TSDB_CODE_SUCCESS);
  }
  if (isdigit(*unit)) {
    *unit = getPrecisionUnit(timePrecision);
  }

  return getDuration(*duration, *unit, duration, timePrecision);
}

static bool taosIsLeapYear(int64_t year) { return (year % 4 == 0 && (year % 100 != 0 || year % 400 == 0)); }

static bool convertSecondsToTicks(int64_t seconds, int64_t fraction,
                                 int64_t factor, int64_t* ticks) {
  // Align signs before multiplication so valid boundary values still fit.
  if (seconds < 0 && fraction > 0) {
    ++seconds;
    fraction -= factor;
  } else if (seconds > 0 && fraction < 0) {
    --seconds;
    fraction += factor;
  }
  if (seconds > INT64_MAX / factor || seconds < INT64_MIN / factor) {
    return false;
  }

  int64_t value = seconds * factor;
  if ((fraction > 0 && value > INT64_MAX - fraction) ||
      (fraction < 0 && value < INT64_MIN - fraction)) {
    return false;
  }

  *ticks = value + fraction;
  return true;
}

/*
 * Days since 1970-01-01 for a proleptic Gregorian civil date (Howard Hinnant's
 * algorithm).  Counts whole local calendar days between two instants in a
 * DST-independent way, mirroring taosTimeAdd's calendar-day stepping.
 */
static int64_t taosDaysFromCivil(int64_t y, int32_t m, int32_t d) {
  y -= (m <= 2);
  int64_t era = (y >= 0 ? y : y - 399) / 400;
  int32_t yoe = (int32_t)(y - era * 400);                          // [0, 399]
  int32_t doy = (153 * (m > 2 ? m - 3 : m + 9) + 2) / 5 + d - 1;   // [0, 365]
  int32_t doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;             // [0, 146096]
  return era * 146097 + doe - 719468;
}

/* Inverse of taosDaysFromCivil. */
static void taosCivilFromDays(int64_t z, int64_t* y, int32_t* m, int32_t* d) {
  z += 719468;
  int64_t era = (z >= 0 ? z : z - 146096) / 146097;
  int64_t doe = z - era * 146097;                                   // [0, 146096]
  int64_t yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;  // [0, 399]
  int64_t year = yoe + era * 400;
  int64_t doy = doe - (365 * yoe + yoe / 4 - yoe / 100);            // [0, 365]
  int64_t mp = (5 * doy + 2) / 153;                                 // [0, 11]

  *d = (int32_t)(doy - (153 * mp + 2) / 5 + 1);
  *m = (int32_t)(mp + (mp < 10 ? 3 : -9));
  *y = year + (*m <= 2);
}

/*
 * Move pTm forward/backward by numOfDays whole calendar days.
 *
 * No range check is needed: numOfDays comes from taosIsCalendarDayDuration(),
 * so |numOfDays| <= INT64_MAX / (86400 * 1000) ~ 1.1e11, and the civil day of
 * a time_t is bounded by the same order, hence currentDay + numOfDays cannot
 * leave int64 and the resulting year stays inside the int32 range of tm_year.
 * Results that do not fit time_t/ticks are rejected further down by
 * taosMktime() and convertSecondsToTicks().
 */
static void taosAddDaysToTm(struct tm* pTm, int64_t numOfDays) {
  int64_t currentDay = taosDaysFromCivil(1900LL + pTm->tm_year, pTm->tm_mon + 1, pTm->tm_mday);

  int64_t targetYear = 0;
  int32_t targetMonth = 0;
  int32_t targetDay = 0;
  taosCivilFromDays(currentDay + numOfDays, &targetYear, &targetMonth, &targetDay);

  pTm->tm_year = (int32_t)(targetYear - 1900);
  pTm->tm_mon = targetMonth - 1;
  pTm->tm_mday = targetDay;
}

static bool taosIsCalendarDayDuration(int64_t duration, char unit,
                                      int32_t precision, int64_t* pDays) {
  int64_t factor = TSDB_TICK_PER_SECOND(precision);
  int64_t dayTicks = 86400LL * factor;
  int64_t unitTicks = 0;

  if (!IS_CALENDAR_DAY_DURATION(unit)) {
    return false;
  }
  unitTicks = (unit == 'w') ? 7LL * dayTicks : dayTicks;

  if (duration % unitTicks != 0) {
    return false;
  }

  if (pDays != NULL) {
    *pDays = (duration / dayTicks);
  }
  return true;
}

STimeWindow taosOffsetTimeWindow(STimeWindow window, int64_t startOffset,
                                 int64_t endOffset) {
  if (window.skey > window.ekey ||
      (startOffset > 0 && window.skey > TSKEY_MAX - startOffset) ||
      (endOffset < 0 && window.ekey < TSKEY_MIN - endOffset)) {
    return TSWINDOW_DESC_INITIALIZER;
  }
  window.skey = startOffset < 0 && window.skey < TSKEY_MIN - startOffset
                    ? TSKEY_MIN : window.skey + startOffset;
  window.ekey = endOffset > 0 && window.ekey > TSKEY_MAX - endOffset
                    ? TSKEY_MAX : window.ekey + endOffset;
  return window;
}

int64_t taosTimeAdd(int64_t t, int64_t duration, char unit, int32_t precision, timezone_t tz) {
  if (duration == 0) {
    return t;
  }

  int64_t numOfDays = 0;
  if (taosIsCalendarDayDuration(duration, unit, precision, &numOfDays)) {
    int64_t fraction = t % TSDB_TICK_PER_SECOND(precision);

    struct tm  tm;
    time_t     tt = (time_t)(t / TSDB_TICK_PER_SECOND(precision));
    if(taosLocalTime(&tt, &tm, NULL, 0, tz) == NULL) {
      uError("failed to convert time to local time, code:%d", ERRNO);
      return t;
    }

    taosAddDaysToTm(&tm, numOfDays);
    tm.tm_isdst = -1;

    tt = taosMktime(&tm, tz);
    if (TAOS_MKTIME_FAILED(tt)) {
      uError("failed to convert local time to time, code:%d", ERRNO);
      return t;
    }
    int64_t result = 0;
    if (!convertSecondsToTicks((int64_t)tt, fraction, TSDB_TICK_PER_SECOND(precision), &result)) {
      uError("time overflow, t:%" PRId64 ", duration:%" PRId64 ", unit:%c, precision:%d", t, duration, unit, precision);
      return t;
    }
    return result;
  }

  if (!IS_CALENDAR_TIME_DURATION(unit)) {
    double tmp = t;
    if (tmp + duration >= (double)INT64_MAX || tmp + duration <= (double)INT64_MIN) {
      uError("time overflow, t:%" PRId64 ", duration:%" PRId64 ", unit:%c, precision:%d", t, duration, unit, precision);
      return t;
    } else {
      return t + duration;
    }
  }

  int64_t end = t;
  int32_t code = taosTimeAddCalendarMonths(t, duration, unit, precision, tz, &end);
  if (code != TSDB_CODE_SUCCESS) {
    uError("failed to add calendar duration, t:%" PRId64 ", duration:%" PRId64 ", unit:%c, precision:%d, code:%s", t,
           duration, unit, precision, tstrerror(code));
  }
  return end;
}

// A missing local time maps forward by the actual offset change. Verify that
// interpreting the wall clock with either offset lands on the opposite side
// of the transition before accepting the pre-transition offset.
static int32_t calendarGapEnd(const struct tm* local, timezone_t tz, time_t* end) {
  int64_t wall = taosDaysFromCivil(1900LL + local->tm_year, local->tm_mon + 1, local->tm_mday) * 86400 +
                 local->tm_hour * 3600 + local->tm_min * 60 + local->tm_sec;
  int64_t before, after, other;
  // Two days cover UTC offsets on either side of an IANA skipped date.
  TAOS_CHECK_RETURN(taosGetTimezoneOffsetAtSeconds(wall - 2 * 86400, tz, &before));
  TAOS_CHECK_RETURN(taosGetTimezoneOffsetAtSeconds(wall - before, tz, &after));
  if (after <= before) return TSDB_CODE_INVALID_PARA;
  TAOS_CHECK_RETURN(taosGetTimezoneOffsetAtSeconds(wall - after, tz, &other));
  if (other != before) return TSDB_CODE_INVALID_PARA;
  *end = (time_t)(wall - before);
  return TSDB_CODE_SUCCESS;
}

int32_t taosTimeAddCalendarMonths(int64_t t, int64_t duration, char unit, int32_t precision, timezone_t tz,
                                  int64_t* end) {
  *end = t;
  if (duration == 0) return TSDB_CODE_SUCCESS;
  int64_t numOfMonth = duration;
  if (unit == 'y' || unit == 'Y') {
    if (duration > INT64_MAX / 12 || duration < INT64_MIN / 12) {
      return TSDB_CODE_OUT_OF_RANGE;
    }
    numOfMonth *= 12;
  }
  int64_t seconds, fraction;
  taosTsSplit(t, precision, &seconds, &fraction);
  struct tm tm;
  time_t    tt = (time_t)seconds;
  if(taosLocalTime(&tt, &tm, NULL, 0, tz) == NULL) {
    uError("failed to convert time to gm time, code:%d", ERRNO);
    return TSDB_CODE_INVALID_PARA;
  }
  int64_t currentMonth = (int64_t)tm.tm_year * 12 + tm.tm_mon;
  if ((numOfMonth > 0 && currentMonth > INT64_MAX - numOfMonth) ||
      (numOfMonth < 0 && currentMonth < INT64_MIN - numOfMonth)) {
    return TSDB_CODE_OUT_OF_RANGE;
  }
  int64_t mon = currentMonth + numOfMonth;
  int64_t y = mon / 12;
  int32_t m = (int32_t)(mon % 12);
  if (m < 0) {
    m += 12;
    y -= 1;
  }
  if (y < INT32_MIN || y > INT32_MAX) {
    return TSDB_CODE_OUT_OF_RANGE;
  }
  tm.tm_year = (int32_t)y;
  tm.tm_mon = m;
  int daysOfMonth[] = {31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31};
  if (taosIsLeapYear(1900LL + tm.tm_year)) {
    daysOfMonth[1] = 29;
  }
  if (tm.tm_mday > daysOfMonth[tm.tm_mon]) {
    tm.tm_mday = daysOfMonth[tm.tm_mon];
  }
  tm.tm_isdst = -1;

  struct tm target = tm;
  tt = taosMktime(&target, tz);
  if (TAOS_MKTIME_FAILED(tt)) {
    if (ERRNO != EINVAL && ERRNO != EOVERFLOW) return TAOS_SYSTEM_ERROR(ERRNO);
    TAOS_CHECK_RETURN(calendarGapEnd(&tm, tz, &tt));
    terrno = TSDB_CODE_SUCCESS;
  }
  if (!convertSecondsToTicks((int64_t)tt, fraction, TSDB_TICK_PER_SECOND(precision), end)) {
    return TSDB_CODE_OUT_OF_RANGE;
  }
  return TSDB_CODE_SUCCESS;
}

/**
 * @brief calc how many windows after filling between skey and ekey
 * @notes for asc order
 *     skey      --->       ekey
 *      ^                    ^
 * _____!_____.........._____|_____..
 *      |__1__)
 *            |__2__)...-->|_ret+1_)
 *      skey + ret * interval <= ekey
 *      skey + ret * interval + interval > ekey
 * ======> (ekey - skey - interval) / interval < ret <= (ekey - skey) / interval
 * For keys from blocks which do not need filling, skey + ret * interval == ekey.
 * For keys need filling, skey + ret * interval <= ekey.
 * Total num of windows is ret + 1(the last window)
 *
 *        for desc order
 *     skey       <---      ekey
 *      ^                    ^
 * _____|____..........______!____...
 *                           |_first_)
 *                     |__1__)
 *  |_ret_)<--...|__2__)
 *      skey >= ekey - ret * interval
 *      skey < ekey - ret * interval + interval
 *=======> (ekey - skey) / interval <= ret < (ekey - skey + interval) / interval
 * For keys from blocks which do not need filling, skey == ekey - ret * interval.
 * For keys need filling, skey >= ekey - ret * interval.
 * Total num of windows is ret + 1(the first window)
 */
int32_t taosTimeCountIntervalForFill(int64_t skey, int64_t ekey,
                                     int64_t interval, char unit,
                                     int32_t precision, int32_t order,
                                     timezone_t tz) {
  if (ekey < skey) {
    int64_t tmp = ekey;
    ekey = skey;
    skey = tmp;
  }
  int32_t ret = 0;

  if (IS_CALENDAR_DAY_DURATION(unit)) {
    /*
     * d/w are stored as ticks; count whole local calendar days (DST-aware) so the
     * estimate matches taosTimeAdd's 23h/25h calendar-day stepping, instead of a
     * fixed (ekey-skey)/interval that drifts by +/-1h across each DST transition.
     */
    int64_t factor = (int64_t)(TSDB_TICK_PER_SECOND(precision));
    int64_t stepDays = interval / (86400LL * factor);
    if (stepDays <= 0) {
      stepDays = 1;
    }

    struct tm stm, etm;
    time_t    st = (time_t)(skey / factor);
    time_t    et = (time_t)(ekey / factor);
    if (taosLocalTime(&st, &stm, NULL, 0, tz) == NULL || taosLocalTime(&et, &etm, NULL, 0, tz) == NULL) {
      uError("%s failed to convert time to local time, code:%d", __FUNCTION__, ERRNO);
      return ret;
    }
    int64_t dayDiff = taosDaysFromCivil(etm.tm_year + 1900, etm.tm_mon + 1, etm.tm_mday) -
                      taosDaysFromCivil(stm.tm_year + 1900, stm.tm_mon + 1, stm.tm_mday);
    ret = (int32_t)(dayDiff / stepDays);
    if (order == TSDB_ORDER_DESC && (int64_t)ret * stepDays < dayDiff) ret += 1;
  } else if (unit != 'n' && unit != 'y') {
    ret = (int32_t)((ekey - skey) / interval);
    if (order == TSDB_ORDER_DESC && ret * interval < (ekey - skey)) ret += 1;
  } else {
    skey /= (int64_t)(TSDB_TICK_PER_SECOND(precision));
    ekey /= (int64_t)(TSDB_TICK_PER_SECOND(precision));

    struct tm  tm;
    time_t     t = (time_t)skey;
    if (taosLocalTime(&t, &tm, NULL, 0, tz) == NULL) {
      uError("%s failed to convert time to local time, code:%d", __FUNCTION__, ERRNO);
      return ret;
    }
    int32_t    smon = tm.tm_year * 12 + tm.tm_mon;

    t = (time_t)ekey;
    if (taosLocalTime(&t, &tm, NULL, 0, tz) == NULL) {
      uError("%s failed to convert time to local time, code:%d", __FUNCTION__, ERRNO);
      return ret;
    }
    int32_t emon = tm.tm_year * 12 + tm.tm_mon;

    if (unit == 'y') {
      interval *= 12;
    }
    ret = (emon - smon) / (int32_t)interval;
    if (order == TSDB_ORDER_DESC && ret * interval < (smon - emon)) ret += 1;
  }
  return ret + 1;
}

bool taosTimeCanReuseWindowEnd(const SInterval* pInterval, TSKEY start,
                               TSKEY end, int32_t order) {
#ifdef TD_ASTRA
  // The conversion uses the mutable process timezone even with a handle.
  return false;
#else
  if (order != TSDB_ORDER_ASC || pInterval->timezone == NULL ||
      pInterval->intervalUnit != pInterval->slidingUnit ||
      pInterval->interval <= 0 || pInterval->interval != pInterval->sliding ||
      pInterval->precision < TSDB_MIN_PRECISION ||
      pInterval->precision > TSDB_MAX_PRECISION ||
      start == TSKEY_MIN || end <= start || end == TSKEY_MAX) {
    return false;
  }

  char unit = pInterval->intervalUnit;
  return IS_CALENDAR_TIME_DURATION(unit) ||
         (IS_CALENDAR_DAY_DURATION(unit) &&
          taosIsCalendarDayDuration(pInterval->interval, unit,
                                    pInterval->precision, NULL));
#endif
}

static int64_t floorMod(int64_t value, int64_t divisor) {
  int64_t remainder = value % divisor;
  return (remainder < 0) ? remainder + divisor : remainder;
}

static bool calendarDayWindow(const SInterval* iv, int64_t* width,
                              int64_t* step) {
  return iv->intervalUnit == 'd' && iv->slidingUnit == 'd' &&
         iv->offset == 0 && iv->sliding > 0 && iv->interval >= iv->sliding &&
         iv->precision >= TSDB_MIN_PRECISION &&
         iv->precision <= TSDB_MAX_PRECISION &&
         taosIsCalendarDayDuration(iv->interval, 'd', iv->precision, width) &&
         taosIsCalendarDayDuration(iv->sliding, 'd', iv->precision, step);
}

static bool localDay(const SInterval* iv, TSKEY ts, int64_t* day) {
  int64_t seconds, fraction;
  taosTsSplit(ts, iv->precision, &seconds, &fraction);
  time_t    t = (time_t)seconds;
  struct tm tm;
  if ((int64_t)t != seconds ||
      taosLocalTime(&t, &tm, NULL, 0, iv->timezone) == NULL) {
    return false;
  }
  *day = taosDaysFromCivil(1900LL + tm.tm_year, tm.tm_mon + 1, tm.tm_mday);
  return true;
}

static bool dayOffset(timezone_t tz, int64_t sec, int64_t* offset) {
  time_t    t = (time_t)sec;
  struct tm tm;
  if ((int64_t)t != sec || taosLocalTime(&t, &tm, NULL, 0, tz) == NULL) {
    return false;
  }
  // The local fields already describe the wall clock. Avoid a second
  // conversion through timegm on every offset probe.
  int64_t day = taosDaysFromCivil(1900LL + tm.tm_year, tm.tm_mon + 1,
                                  tm.tm_mday);
  *offset = day * 86400 + tm.tm_hour * 3600 + tm.tm_min * 60 + tm.tm_sec - sec;
  return true;
}

// Resolve each boundary from its nominal date. Carrying a normalized 01:00
// into the next day would shift every subsequent window.
static bool dayBoundary(const SInterval* iv, int64_t day, TSKEY* result) {
  // Day numbers come from millisecond or finer ticks, including the step.
  int64_t    wall = day * 86400;
  timezone_t tz = iv->timezone;
  int64_t    before, after;
  if (!dayOffset(tz, wall - 86400, &before) ||
      !dayOffset(tz, wall + 86400, &after)) {
    return false;
  }

  int64_t start = wall - before;
  if (before != after) {
    int64_t other = wall - after;
    int64_t left, right;
    if (!dayOffset(tz, start, &left) || !dayOffset(tz, other, &right)) {
      return false;
    }
    if (left == before && right == after) {
      // A fold normally starts at the first midnight. If the clock goes
      // back into yesterday, keep that brief first visit with yesterday.
      int64_t prev;
      if (!dayOffset(tz, other - 1, &prev)) return false;
      if (other - 1 + prev < wall) start = other;
    } else if (right == after) {
      start = other;
    } else if (left != before) {
      // Missing midnight. Find the transition itself, even for a partial
      // hour gap or a date skipped in its entirety.
      if (other >= start || left != after || right != before) return false;
      while (start - other > 1) {
        int64_t mid = other + (start - other) / 2;
        int64_t offset;
        if (!dayOffset(tz, mid, &offset)) return false;
        if (mid + offset < wall) {
          other = mid;
        } else {
          start = mid;
        }
      }
    }
  }
  return convertSecondsToTicks(start, 0, TSDB_TICK_PER_SECOND(iv->precision),
                               result);
}

static TSKEY truncateDayWindow(TSKEY ts, const SInterval* iv, int64_t width,
                               int64_t step) {
  int64_t day;
  TSKEY   midnight;
  if (!localDay(iv, ts, &day) || !dayBoundary(iv, day, &midnight)) return ts;
  if (ts < midnight) {
    --day;
  } else if (width == 1) {
    return midnight;
  }

  // Round the earliest covering date up to the epoch-based slide grid.
  int64_t first = day - width + 1;
  first += floorMod(-first, step);
  TSKEY start;
  if (!dayBoundary(iv, first, &start) || start > ts) return ts;
  return start;
}

static bool shiftDayWindow(const SInterval* iv, TSKEY start, int32_t direction,
                           TSKEY* result) {
  int64_t width, step, day;
  if (!calendarDayWindow(iv, &width, &step) || !localDay(iv, start, &day)) {
    return false;
  }

  // A skipped date can share its instant with the next date. Recover the
  // latest aligned date so multi-day steps keep their original phase.
  day -= floorMod(day, step);
  TSKEY aligned;
  if (!dayBoundary(iv, day, &aligned) || aligned != start) return false;

  int64_t target = day + (direction == 0 ? width : direction * step);
  if (!dayBoundary(iv, target, result)) return false;
  if (*result == start && direction != 0 &&
      !dayBoundary(iv, target + direction * step, result)) {
    return false;
  }
  return direction < 0 ? *result < start : *result > start;
}

TSKEY getNextTimeWindowStart(const SInterval* pInterval, TSKEY start,
                             int32_t order) {
  int32_t factor = GET_FORWARD_DIRECTION_FACTOR(order);
  TSKEY   next;
  if (shiftDayWindow(pInterval, start, factor, &next)) return next;
  return taosTimeAdd(start, factor * pInterval->sliding, pInterval->slidingUnit,
                     pInterval->precision, pInterval->timezone);
}

// used together with taosTimeTruncate. when offset is great than zero, slide-start/slide-end is the anchor point
int64_t taosTimeGetIntervalEnd(int64_t intervalStart, const SInterval* pInterval) {
  TSKEY end;
  if (!shiftDayWindow(pInterval, intervalStart, 0, &end)) {
    end = taosTimeAdd(intervalStart, pInterval->interval,
                      pInterval->intervalUnit, pInterval->precision,
                      pInterval->timezone);
  }
  return end == INT64_MIN ? end : end - 1;
}

/*
 * Resolve the east-positive UTC offset that is in effect at `timeSec`.
 *
 * This is intentionally different from taosGetTZOffsetSeconds(), which has no
 * timestamp input and therefore returns only the timezone's current/default
 * offset.  Use this helper whenever the caller needs the offset for a target
 * instant and DST/history can change the answer.
 */
int32_t taosGetTimezoneOffsetAtSeconds(time_t timeSec, timezone_t tz,
                                       int64_t *pOffsetSeconds) {
  if (pOffsetSeconds == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }

  struct tm tmLocal;

  if (taosLocalTime(&timeSec, &tmLocal, NULL, 0, tz) == NULL) {
    uError("%s failed to get local time for ts:%" PRId64 ", code:%d",
           __FUNCTION__, (int64_t)timeSec, ERRNO);
    return TSDB_CODE_TIME_ERROR;
  }

  *pOffsetSeconds = (int64_t)(taosTimeGm(&tmLocal) - timeSec);
  return TSDB_CODE_SUCCESS;
}

int64_t taosTimeTruncateIANA(int64_t ts, int64_t truncateUnit, int8_t fdow,
                             int32_t precision, timezone_t tz) {
  int64_t factor = TSDB_TICK_PER_SECOND(precision);
  int64_t weekUnit = 604800LL * factor;
  bool    isWeek = (truncateUnit == weekUnit);
  time_t  t = (time_t)(ts / factor);
  if (ts < 0 && ts % factor != 0) {
    t--;
  }
  struct tm tmInfo;
  if (taosLocalTime(&t, &tmInfo, NULL, 0, tz) == NULL) {
    return ts;
  }
  if (isWeek) {
    int32_t daysBack = (tmInfo.tm_wday - (int32_t)fdow + 7) % 7;
    tmInfo.tm_mday -= daysBack;
  }
  tmInfo.tm_hour = 0;
  tmInfo.tm_min  = 0;
  tmInfo.tm_sec  = 0;
  tmInfo.tm_isdst = -1;
  time_t truncated = taosMktime(&tmInfo, tz);
  /*
   * -1 is also the valid epoch 1969-12-31 23:59:59 UTC;
   * ERRNO disambiguates a real failure.
   */
  return (!TAOS_MKTIME_FAILED(truncated)) ? truncated * factor : ts;
}

/*
  getTZOffsetAtTicks - return the east-positive UTC offset (in ticks) that is
  in effect at the given timestamp.

  Unlike taosGetTZOffsetSeconds() which queries the offset for "now", this
  function resolves the offset for the *target* instant, so DST-sensitive
  callers do not accidentally reuse the current offset.

  On conversion failure 0 is returned (UTC fallback).
 */
static int64_t getTZOffsetAtTicks(int64_t ticks, int32_t precision, timezone_t tz) {
  int64_t   factor = TSDB_TICK_PER_SECOND(precision);
  int64_t   t_sec_ticks = ticks / factor;
  if (ticks < 0 && ticks % factor != 0) {
    t_sec_ticks -= 1;
  }
  time_t    t_sec = (time_t)t_sec_ticks;
  int64_t   offsetSec = 0;

  if (taosGetTimezoneOffsetAtSeconds(t_sec, tz, &offsetSec) != TSDB_CODE_SUCCESS) {
    uWarn("%s failed to convert ticks:%" PRId64 " to local time, code:%d",
          __FUNCTION__, ticks, ERRNO);
    return 0;
  }

  return offsetSec * factor;
}

static int64_t floorModDiff(int64_t value, int64_t anchor, int64_t divisor) {
  int64_t valueMod = floorMod(value, divisor);
  int64_t anchorMod = floorMod(anchor, divisor);
  return (valueMod >= anchorMod) ? valueMod - anchorMod : divisor - (anchorMod - valueMod);
}

static int64_t truncateWeekSliding(int64_t ts, const SInterval* pInterval) {
  int64_t factor = TSDB_TICK_PER_SECOND(pInterval->precision);
  int32_t firstDayOfWeek = pInterval->firstDayOfWeek;
  if (firstDayOfWeek < 0 || firstDayOfWeek > 6) {
    firstDayOfWeek = UNIX_EPOCH_WDAY;
  }

  int32_t   epochAnchorDay = (firstDayOfWeek - UNIX_EPOCH_WDAY + 7) % 7;
  struct tm anchorTm = {.tm_year = 70, .tm_mon = 0, .tm_mday = 1 + epochAnchorDay, .tm_isdst = -1};
  int64_t   slidingDays = 0;
  bool      calendarSliding =
      taosIsCalendarDayDuration(pInterval->sliding, pInterval->slidingUnit, pInterval->precision, &slidingDays);
  int64_t anchor = 0;
  if (!calendarSliding || pInterval->offset > 0) {
    time_t anchorTime = taosMktime(&anchorTm, pInterval->timezone);
    if (TAOS_MKTIME_FAILED(anchorTime) || !convertSecondsToTicks((int64_t)anchorTime, 0, factor, &anchor)) {
      return ts;
    }

    if (pInterval->offset > 0) {
      int64_t shifted =
          taosTimeAdd(anchor, pInterval->offset, pInterval->offsetUnit, pInterval->precision, pInterval->timezone);
      if (shifted == anchor) {
        return ts;
      }
      anchor = shifted;
    }
  }

  int64_t start = ts;
  if (calendarSliding) {
    int64_t seconds = ts / factor;
    if (ts < 0 && ts % factor != 0) {
      --seconds;
    }

    time_t    time = (time_t)seconds;
    struct tm tm;
    if ((int64_t)time != seconds || taosLocalTime(&time, &tm, NULL, 0, pInterval->timezone) == NULL) {
      return ts;
    }

    int64_t anchorFraction = 0;
    if (pInterval->offset > 0) {
      int64_t anchorSeconds = anchor / factor;
      if (anchor < 0 && anchor % factor != 0) {
        --anchorSeconds;
      }
      anchorFraction = anchor - anchorSeconds * factor;
      time_t anchorTime = (time_t)anchorSeconds;
      if ((int64_t)anchorTime != anchorSeconds ||
          taosLocalTime(&anchorTime, &anchorTm, NULL, 0, pInterval->timezone) == NULL) {
        return ts;
      }
    }

    int64_t currentDay = taosDaysFromCivil(tm.tm_year + 1900, tm.tm_mon + 1, tm.tm_mday);
    int64_t anchorDay = taosDaysFromCivil(anchorTm.tm_year + 1900, anchorTm.tm_mon + 1, anchorTm.tm_mday);
    int64_t daysBack = floorMod(currentDay - anchorDay, slidingDays);
    if (daysBack > INT32_MAX) {
      return ts;
    }

    tm.tm_mday -= (int32_t)daysBack;
    tm.tm_hour = anchorTm.tm_hour;
    tm.tm_min = anchorTm.tm_min;
    tm.tm_sec = anchorTm.tm_sec;
    tm.tm_isdst = -1;
    time_t truncated = taosMktime(&tm, pInterval->timezone);
    if (TAOS_MKTIME_FAILED(truncated) || !convertSecondsToTicks((int64_t)truncated, anchorFraction, factor, &start)) {
      return ts;
    }

    if (start > ts) {
      int64_t prev = getNextTimeWindowStart(pInterval, start, TSDB_ORDER_DESC);
      if (prev >= start) {
        return ts;
      }
      start = prev;
    }
  } else {
    int64_t remainder = floorModDiff(ts, anchor, pInterval->sliding);
    if (ts < INT64_MIN + remainder) {
      return ts;
    }
    start = ts - remainder;
  }

  while (true) {
    int64_t prev = getNextTimeWindowStart(pInterval, start, TSDB_ORDER_DESC);
    if (prev >= start) {
      break;
    }
    if (start <= ts && taosTimeGetIntervalEnd(prev, pInterval) < ts) {
      break;
    }
    start = prev;
  }

  return start;
}

int64_t taosTimeTruncate(int64_t ts, const SInterval* pInterval) {
  if (ts <= INT64_MIN || ts >= INT64_MAX) {
    return ts;
  }
  if (pInterval->sliding <= 0) {
    return ts;
  }

  int64_t start = ts;
  int32_t precision = pInterval->precision;

  if (IS_CALENDAR_TIME_DURATION(pInterval->slidingUnit)) {
    start /= (int64_t)(TSDB_TICK_PER_SECOND(precision));
    struct tm tm;
    time_t    tt = (time_t)start;
    if (taosLocalTime(&tt, &tm, NULL, 0, pInterval->timezone) == NULL) {
      uError("%s failed to convert time to local time, code:%d", __FUNCTION__, ERRNO);
      return ts;
    }
    tm.tm_sec = 0;
    tm.tm_min = 0;
    tm.tm_hour = 0;
    tm.tm_mday = 1;

    if (pInterval->slidingUnit == 'y') {
      tm.tm_mon = 0;
      tm.tm_year = (int32_t)(tm.tm_year / pInterval->sliding * pInterval->sliding);
    } else {
      int32_t mon = tm.tm_year * 12 + tm.tm_mon;
      mon = (int32_t)(mon / pInterval->sliding * pInterval->sliding);
      tm.tm_year = mon / 12;
      tm.tm_mon = mon % 12;
    }

    tm.tm_isdst = -1;
    tt = taosMktime(&tm, pInterval->timezone);
    if (TAOS_MKTIME_FAILED(tt)) {
      uError("%s failed to convert local time to time, code:%d", __FUNCTION__, ERRNO);
      return ts;
    }
    start = (int64_t)(tt * TSDB_TICK_PER_SECOND(precision));
  } else {
    if (IS_CALENDAR_TIME_DURATION(pInterval->intervalUnit)) {
      int64_t news = (ts / pInterval->sliding) * pInterval->sliding;
      if (pInterval->slidingUnit == 'd' || pInterval->slidingUnit == 'w') {
        news -= getTZOffsetAtTicks(news, precision, pInterval->timezone);
      }

      start = news;
      if (news <= ts) {
        int64_t prev = news;
        int64_t newe = taosTimeGetIntervalEnd(news, pInterval);

        if (newe < ts) {  // move towards the greater endpoint
          while (newe < ts && news < ts) {
            int64_t prevNews = news;
            news = taosTimeAdd(news, pInterval->sliding, pInterval->slidingUnit, precision, pInterval->timezone);
            if (news == prevNews) break;  // taosTimeAdd made no progress (tz/mktime error); avoid infinite loop
            newe = taosTimeGetIntervalEnd(news, pInterval);
          }

          prev = news;
        } else {
          while (newe >= ts) {
            prev = news;
            news = taosTimeAdd(news, -pInterval->sliding, pInterval->slidingUnit, precision, pInterval->timezone);
            if (news == prev) break;  // taosTimeAdd made no progress (tz/mktime error); avoid infinite loop
            newe = taosTimeGetIntervalEnd(news, pInterval);
          }
        }

        start = prev;
      }
    } else {
      if (pInterval->intervalUnit == 'w') {
        return truncateWeekSliding(ts, pInterval);
      } else {
        int64_t width, step;
        if (calendarDayWindow(pInterval, &width, &step)) {
          return truncateDayWindow(ts, pInterval, width, step);
        }
        if (pInterval->intervalUnit == 'd' && pInterval->interval > 0 &&
            ts < INT64_MIN + pInterval->interval) {
          return ts;
        }
        int64_t delta = ts - pInterval->interval;
        start = (delta / pInterval->sliding) * pInterval->sliding;

        if (pInterval->intervalUnit == 'd') {
          int64_t offset =
              getTZOffsetAtTicks(start, precision, pInterval->timezone);
          if ((offset > 0 && start < INT64_MIN + offset) ||
              (offset < 0 && start > INT64_MAX + offset)) {
            return ts;
          }
          start -= offset;
          // Truncation toward zero can put local midnight after ts.
          // Shifted windows already step back after applying the offset.
          if (start > ts && pInterval->offset == 0) {
            start = getNextTimeWindowStart(pInterval, start, TSDB_ORDER_DESC);
            if (start > ts) return ts;
          }
        }

        int64_t end = 0;

        // not enough time range
        if (start < 0 || INT64_MAX - start > pInterval->interval - 1) {
          end = taosTimeGetIntervalEnd(start, pInterval);
          while (end < ts) {  // move forward to the correct time window
            int64_t prevStart = start;
            start = taosTimeNextFromEnd(pInterval, start, end, TSDB_ORDER_ASC);
            if (start == prevStart) break;  // taosTimeAdd made no progress (tz/mktime error); avoid infinite loop

            if (start < 0 || INT64_MAX - start > pInterval->interval - 1) {
              end = taosTimeGetIntervalEnd(start, pInterval);
            } else {
              end = INT64_MAX;
              break;
            }
          }
        } else {
          end = INT64_MAX;
        }
      }
    }
  }

  if (pInterval->offset > 0) {
    // try to move current window to the left-hande-side, due to the offset effect.
    start = taosTimeAdd(start, pInterval->offset, pInterval->offsetUnit, precision, pInterval->timezone);
    int64_t end = taosTimeGetIntervalEnd(start, pInterval);
    int64_t nextStart = start;

    while (end >= ts) {
      start = nextStart;
      nextStart = getNextTimeWindowStart(pInterval, start, TSDB_ORDER_DESC);
      if (nextStart == start) {
        // taosTimeAdd made no progress (tz/mktime error); avoid infinite loop
        uError("%s offset window made no progress, ts[%" PRId64 "], start[%" PRId64
               "], offset[%" PRId64 "(%c)], slid[%" PRId64 "(%c)], precision[%d]",
               __func__, ts, start, pInterval->offset, pInterval->offsetUnit, pInterval->sliding,
               pInterval->slidingUnit, precision);
        break;
      }
      end = taosTimeGetIntervalEnd(nextStart, pInterval);
    }
  }

  return start;
}

void calcIntervalAutoOffset(SInterval* interval) {
  if (!interval || interval->offset != AUTO_DURATION_VALUE) {
    return;
  }

  interval->offset = 0;

  // No anchor to align to: an unbounded start (INT64_MIN, full range) or an
  // empty time range (TSWINDOW_DESC_INITIALIZER, skey == INT64_MAX).
  if (interval->timeRange.skey == INT64_MIN ||
      interval->timeRange.skey == INT64_MAX) {
    return;
  }

  TSKEY skey = interval->timeRange.skey;
  TSKEY start = taosTimeTruncate(skey, interval);
  TSKEY news = start;
  while (news <= skey) {
    start = news;
    news = getNextTimeWindowStart(interval, start, TSDB_ORDER_ASC);
    if (news <= start) {
      // Stop if conversion or overflow prevents the next step.
      uError("%s failed and skip, skey [%" PRId64 "], inter[%" PRId64 "(%c)], "
             "slid[%" PRId64 "(%c)], precision[%d]", __func__, skey,
             interval->interval, interval->intervalUnit, interval->sliding,
             interval->slidingUnit, interval->precision);
      return;
    }
  }
  interval->offset = skey - start;
}

// internal function, when program is paused in debugger,
// one can call this function from debugger to print a
// timestamp as human readable string, for example (gdb):
//     p fmtts(1593769722)
// outputs:
//     2020-07-03 17:48:42
// and the parameter can also be a variable.
const char* fmtts(int64_t ts) {
  static char buf[TD_TIME_STR_LEN] = {0};
  size_t      pos = 0;
  struct tm   tm;

  if (ts > -62135625943 && ts < 32503651200) {
    time_t t = (time_t)ts;
    if (taosLocalTime(&t, &tm, buf, sizeof(buf), NULL) == NULL) {
      return buf;
    }
    pos += taosStrfTime(buf + pos, sizeof(buf), "s=%Y-%m-%d %H:%M:%S", &tm);
  }

  if (ts > -62135625943000 && ts < 32503651200000) {
    time_t t = (time_t)(ts / 1000);
    if (taosLocalTime(&t, &tm, buf, sizeof(buf), NULL) == NULL) {
      return buf;
    }
    if (pos > 0) {
      buf[pos++] = ' ';
      buf[pos++] = '|';
      buf[pos++] = ' ';
    }
    pos += taosStrfTime(buf + pos, sizeof(buf) - pos, "ms=%Y-%m-%d %H:%M:%S", &tm);
    pos += snprintf(buf + pos, sizeof(buf) - (pos), ".%03d", (int32_t)(ts % 1000));
  }

  {
    time_t t = (time_t)(ts / 1000000);
    if (taosLocalTime(&t, &tm, buf, sizeof(buf), NULL) == NULL) {
      return buf;
    }
    if (pos > 0) {
      buf[pos++] = ' ';
      buf[pos++] = '|';
      buf[pos++] = ' ';
    }
    pos += taosStrfTime(buf + pos, sizeof(buf), "us=%Y-%m-%d %H:%M:%S", &tm);
    pos += snprintf(buf + pos, sizeof(buf) - (pos), ".%06d", (int32_t)(ts % 1000000));
  }

  return buf;
}

int32_t taosFormatUtcTime(char* buf, int32_t bufLen, int64_t t, int32_t precision) {
  char      ts[40] = {0};

  int32_t fractionLen;
  char*   format = NULL;
  time_t  quot = 0;
  long    mod = 0;

  switch (precision) {
    case TSDB_TIME_PRECISION_MILLI: {
      quot = t / 1000;
      fractionLen = 5;
      format = ".%03" PRId64;
      mod = t % 1000;
      break;
    }

    case TSDB_TIME_PRECISION_MICRO: {
      quot = t / 1000000;
      fractionLen = 8;
      format = ".%06" PRId64;
      mod = t % 1000000;
      break;
    }

    case TSDB_TIME_PRECISION_NANO: {
      quot = t / 1000000000;
      fractionLen = 11;
      format = ".%09" PRId64;
      mod = t % 1000000000;
      break;
    }

    default:
      fractionLen = 0;
      TAOS_RETURN(TSDB_CODE_INVALID_PARA);
  }

  char timeFormat[40] = "%Y-%m-%dT%H:%M:%S";
  int32_t length = (int32_t)strlen(timeFormat);
  length += snprintf(timeFormat + length, fractionLen, format, mod);
  tstrncpy(timeFormat + length, "%z", sizeof(timeFormat) - length);
  if (taosStrfTimeAt(ts, sizeof(ts), timeFormat, &quot, NULL) == 0) {
    TAOS_RETURN(TAOS_SYSTEM_ERROR(ERRNO));
  }

  tstrncpy(buf, ts, bufLen);
  TAOS_RETURN(TSDB_CODE_SUCCESS);
}

char* formatTimestampLocal(char* buf, int32_t cap, int64_t val, int precision) {
  time_t tt;
  if (precision == TSDB_TIME_PRECISION_MICRO) {
    tt = (time_t)(val / 1000000);
  } else if (precision == TSDB_TIME_PRECISION_NANO) {
    tt = (time_t)(val / 1000000000);
  } else {
    tt = (time_t)(val / 1000);
  }

  struct tm tm;
  if (taosLocalTime(&tt, &tm, NULL, 0, NULL) == NULL) {
    return NULL;
  }
  size_t pos = taosStrfTime(buf, 32, "%Y-%m-%d %H:%M:%S", &tm);

  if (precision == TSDB_TIME_PRECISION_MICRO) {
    snprintf(buf + pos, cap - (pos), ".%06d", (int)(val % 1000000));
  } else if (precision == TSDB_TIME_PRECISION_NANO) {
    snprintf(buf + pos, cap - (pos), ".%09d", (int)(val % 1000000000));
  } else {
    snprintf(buf + pos, cap - (pos), ".%03d", (int)(val % 1000));
  }

  return buf;
}

char* formatTimestampTz(char* buf, int32_t cap, int64_t val, int precision, timezone_t tz) {
  time_t tt;
  if (precision == TSDB_TIME_PRECISION_MICRO) {
    tt = (time_t)(val / 1000000);
  } else if (precision == TSDB_TIME_PRECISION_NANO) {
    tt = (time_t)(val / 1000000000);
  } else {
    tt = (time_t)(val / 1000);
  }

  struct tm tm;
  if (taosLocalTime(&tt, &tm, NULL, 0, tz) == NULL) {
    return NULL;
  }
  size_t pos = taosStrfTime(buf, 32, "%Y-%m-%d %H:%M:%S", &tm);

  if (precision == TSDB_TIME_PRECISION_MICRO) {
    int frac = (int)(val % 1000000);
    if (frac < 0) frac += 1000000;
    snprintf(buf + pos, cap - (pos), ".%06d", frac);
  } else if (precision == TSDB_TIME_PRECISION_NANO) {
    int frac = (int)(val % 1000000000);
    if (frac < 0) frac += 1000000000;
    snprintf(buf + pos, cap - (pos), ".%09d", frac);
  } else {
    int frac = (int)(val % 1000);
    if (frac < 0) frac += 1000;
    snprintf(buf + pos, cap - (pos), ".%03d", frac);
  }

  return buf;
}

// TICK_PER_SECOND[] has zero entries (HOUR/MINUTE) and only six slots; precision may come from a query plan, so it
// must be milli/micro/nano (or seconds, used internally for whitelist ranges) before it is used as index and divisor.
#define TS_PRECISION_VALID(_p)                                                                    \
  (((_p) >= TSDB_TIME_PRECISION_MILLI && (_p) <= TSDB_TIME_PRECISION_NANO) ||                     \
   (_p) == TSDB_TIME_PRECISION_SECONDS)

/* Split ts into whole seconds and a fraction in the precision's tick units.
 * C's / and % truncate toward zero, so a negative ts must be floored to keep
 * the fraction non-negative: -1 ms -> -1 s + 999 ms. */
void taosTsSplit(int64_t ts, int32_t precision, int64_t* wholeSeconds, int64_t* fraction) {
  if (!TS_PRECISION_VALID(precision)) {
    // HOUR/MINUTE have a zero tick factor and out-of-range values index past
    // TICK_PER_SECOND; fall back to whole seconds rather than divide by zero.
    *wholeSeconds = ts;
    *fraction = 0;
    return;
  }
  int64_t factor = TICK_PER_SECOND[precision];
  *wholeSeconds = ts / factor;
  *fraction = ts % factor;
  if (*fraction < 0) {
    --*wholeSeconds;
    *fraction += factor;
  }
}

static time_t timestampWholeSeconds(int64_t ts, int32_t precision) {
  int64_t wholeSeconds = 0;
  int64_t fraction = 0;
  taosTsSplit(ts, precision, &wholeSeconds, &fraction);
  return (time_t)wholeSeconds;
}

int32_t taosTs2Tm(int64_t ts, int32_t precision, struct STm *tm,
                  timezone_t tz) {
  if (!TS_PRECISION_VALID(precision)) {
    uError("%s:%d invalid timestamp precision:%d", __func__, __LINE__, precision);
    TAOS_RETURN(TSDB_CODE_INVALID_PARA);
  }
  int64_t factor = TICK_PER_SECOND[precision];
  int64_t wholeSeconds = 0;
  int64_t fraction = 0;
  taosTsSplit(ts, precision, &wholeSeconds, &fraction);
  tm->fsec = fraction * (1000000000LL / factor);
  time_t seconds = (time_t)wholeSeconds;
  if (taosLocalTime(&seconds, &tm->tm, NULL, 0, tz) == NULL) {
    TAOS_RETURN(TAOS_SYSTEM_ERROR(ERRNO));
  }
  return TSDB_CODE_SUCCESS;
}

int32_t taosTm2Ts(struct STm* tm, int64_t* ts, int32_t precision, timezone_t tz) {
  if (!TS_PRECISION_VALID(precision)) {
    uError("%s:%d invalid timestamp precision:%d", __func__, __LINE__, precision);
    TAOS_RETURN(TSDB_CODE_INVALID_PARA);
  }
  errno = 0;
  time_t seconds = taosMktime(&tm->tm, tz);
  if (TAOS_MKTIME_FAILED(seconds)) {
    TAOS_RETURN(TAOS_SYSTEM_ERROR(ERRNO));
  }
  int64_t factor = TICK_PER_SECOND[precision];
  int64_t fraction = tm->fsec / (TICK_PER_SECOND[TSDB_TIME_PRECISION_NANO] /
                                factor);
  if (!convertSecondsToTicks((int64_t)seconds, fraction, factor, ts)) {
    TAOS_RETURN(TSDB_CODE_INVALID_PARA);
  }
  return TSDB_CODE_SUCCESS;
}

typedef struct {
  const char* name;
  int         len;
  int         id;
  bool        isDigit;
} TSFormatKeyWord;

typedef enum {
  // TSFKW_AD,   // BC AD
  // TSFKW_A_D,  // A.D. B.C.
  TSFKW_AM,   // AM, PM
  TSFKW_A_M,  // A.M., P.M.
  // TSFKW_BC,   // BC AD
  // TSFKW_B_C,  // B.C. A.D.
  TSFKW_DAY,  // MONDAY, TUESDAY ...
  TSFKW_DDD,  // Day of year 001-366
  TSFKW_DD,   // Day of month 01-31
  TSFKW_Day,  // Sunday, Monday
  TSFKW_DY,   // MON, TUE
  TSFKW_Dy,   // Mon, Tue
  TSFKW_D,    // 1-7 -> Sunday(1) -> Saturday(7)
  TSFKW_HH24,
  TSFKW_HH12,
  TSFKW_HH,
  TSFKW_MI,  // minute
  TSFKW_MM,
  TSFKW_MONTH,  // JANUARY, FEBRUARY
  TSFKW_MON,
  TSFKW_Month,
  TSFKW_Mon,
  TSFKW_MS,
  TSFKW_NS,
  // TSFKW_OF,
  TSFKW_PM,
  TSFKW_P_M,
  TSFKW_SS,
  TSFKW_TZH,
  // TSFKW_TZM,
  TSFKW_TZ,
  TSFKW_US,
  TSFKW_YYYY,
  TSFKW_YYY,
  TSFKW_YY,
  TSFKW_Y,
  // TSFKW_a_d,
  // TSFKW_ad,
  TSFKW_am,
  TSFKW_a_m,
  // TSFKW_b_c,
  // TSFKW_bc,
  TSFKW_day,
  TSFKW_ddd,
  TSFKW_dd,
  TSFKW_dy,  // mon, tue
  TSFKW_d,
  TSFKW_hh24,
  TSFKW_hh12,
  TSFKW_hh,
  TSFKW_mi,
  TSFKW_mm,
  TSFKW_month,
  TSFKW_mon,
  TSFKW_ms,
  TSFKW_ns,
  TSFKW_pm,
  TSFKW_p_m,
  TSFKW_ss,
  TSFKW_tzh,
  // TSFKW_tzm,
  TSFKW_tz,
  TSFKW_us,
  TSFKW_yyyy,
  TSFKW_yyy,
  TSFKW_yy,
  TSFKW_y,
  TSFKW_last_
} TSFormatKeywordId;

// clang-format off
static const TSFormatKeyWord formatKeyWords[] = {
  //{"AD", 2, TSFKW_AD, false},
  //{"A.D.", 4, TSFKW_A_D},
  {"AM", 2, TSFKW_AM, false},
  {"A.M.", 4, TSFKW_A_M, false},
  //{"BC", 2, TSFKW_BC, false},
  //{"B.C.", 4, TSFKW_B_C, false},
  {"DAY", 3, TSFKW_DAY, false},
  {"DDD", 3, TSFKW_DDD, true},
  {"DD", 2, TSFKW_DD, true},
  {"Day", 3, TSFKW_Day, false},
  {"DY", 2, TSFKW_DY, false},
  {"Dy", 2, TSFKW_Dy, false},
  {"D", 1, TSFKW_D, true},
  {"HH24", 4, TSFKW_HH24, true},
  {"HH12", 4, TSFKW_HH12, true},
  {"HH", 2, TSFKW_HH, true},
  {"MI", 2, TSFKW_MI, true},
  {"MM", 2, TSFKW_MM, true},
  {"MONTH", 5, TSFKW_MONTH, false},
  {"MON", 3, TSFKW_MON, false},
  {"Month", 5, TSFKW_Month, false},
  {"Mon", 3, TSFKW_Mon, false},
  {"MS", 2, TSFKW_MS, true},
  {"NS", 2, TSFKW_NS, true},
  //{"OF", 2, TSFKW_OF, false},
  {"PM", 2, TSFKW_PM, false},
  {"P.M.", 4, TSFKW_P_M, false},
  {"SS", 2, TSFKW_SS, true},
  {"TZH", 3, TSFKW_TZH, false},
  //{"TZM", 3, TSFKW_TZM},
  {"TZ", 2, TSFKW_TZ, false},
  {"US", 2, TSFKW_US, true},
  {"YYYY", 4, TSFKW_YYYY, true},
  {"YYY", 3, TSFKW_YYY, true},
  {"YY", 2, TSFKW_YY, true},
  {"Y", 1, TSFKW_Y, true},
  //{"a.d.", 4, TSFKW_a_d, false},
  //{"ad", 2, TSFKW_ad, false},
  {"am", 2, TSFKW_am, false},
  {"a.m.", 4, TSFKW_a_m, false},
  //{"b.c.", 4, TSFKW_b_c, false},
  //{"bc", 2, TSFKW_bc, false},
  {"day", 3, TSFKW_day, false},
  {"ddd", 3, TSFKW_DDD, true},
  {"dd", 2, TSFKW_DD, true},
  {"dy", 2, TSFKW_dy, false},
  {"d", 1, TSFKW_D, true},
  {"hh24", 4, TSFKW_HH24, true},
  {"hh12", 4, TSFKW_HH12, true},
  {"hh", 2, TSFKW_HH, true},
  {"mi", 2, TSFKW_MI, true},
  {"mm", 2, TSFKW_MM, true},
  {"month", 5, TSFKW_month, false},
  {"mon", 3, TSFKW_mon, false},
  {"ms", 2, TSFKW_MS, true},
  {"ns", 2, TSFKW_NS, true},
  //{"of", 2, TSFKW_OF, false},
  {"pm", 2, TSFKW_pm, false},
  {"p.m.", 4, TSFKW_p_m, false},
  {"ss", 2, TSFKW_SS, true},
  {"tzh", 3, TSFKW_TZH, false},
  //{"tzm", 3, TSFKW_TZM},
  {"tz", 2, TSFKW_TZ, false},
  {"us", 2, TSFKW_US, true},
  {"yyyy", 4, TSFKW_YYYY, true},
  {"yyy", 3, TSFKW_YYY, true},
  {"yy", 2, TSFKW_YY, true},
  {"y", 1, TSFKW_Y, true},
  {NULL, 0, 0}
};
// clang-format on

#define TS_FROMAT_KEYWORD_INDEX_SIZE ('z' - 'A' + 1)
static const int TSFormatKeywordIndex[TS_FROMAT_KEYWORD_INDEX_SIZE] = {
    /*A*/ TSFKW_AM,     -1, -1,
    /*D*/ TSFKW_DAY,    -1, -1, -1,
    /*H*/ TSFKW_HH24,   -1, -1, -1, -1,
    /*M*/ TSFKW_MI,
    /*N*/ TSFKW_NS,     -1,
    /*P*/ TSFKW_PM,     -1, -1,
    /*S*/ TSFKW_SS,
    /*T*/ TSFKW_TZH,
    /*U*/ TSFKW_US,     -1, -1, -1,
    /*Y*/ TSFKW_YYYY,   -1,
    /*[ \ ] ^ _ `*/ -1, -1, -1, -1, -1, -1,
    /*a*/ TSFKW_am,     -1, -1,
    /*d*/ TSFKW_day,    -1, -1, -1,
    /*h*/ TSFKW_hh24,   -1, -1, -1, -1,
    /*m*/ TSFKW_mi,
    /*n*/ TSFKW_ns,     -1,
    /*p*/ TSFKW_pm,     -1, -1,
    /*s*/ TSFKW_ss,
    /*t*/ TSFKW_tzh,
    /*u*/ TSFKW_us,     -1, -1, -1,
    /*y*/ TSFKW_yyyy,   -1};

typedef struct {
  uint8_t                type;
  const char*            c;
  int32_t                len;
  const TSFormatKeyWord* key;
} TSFormatNode;

static const char* const weekDays[] = {"Sunday",   "Monday", "Tuesday",  "Wednesday",
                                       "Thursday", "Friday", "Saturday", "NULL"};
static const char* const shortWeekDays[] = {"Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "NULL"};
static const char* const fullMonths[] = {"January", "February",  "March",   "April",    "May",      "June", "July",
                                         "August",  "September", "October", "November", "December", NULL};
static const char* const months[] = {"Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul",
                                     "Aug", "Sep", "Oct", "Nov", "Dec", NULL};
#define A_M_STR "A.M."
#define a_m_str "a.m."
#define AM_STR  "AM"
#define am_str  "am"
#define P_M_STR "P.M."
#define p_m_str "p.m."
#define PM_STR  "PM"
#define pm_str  "pm"
static const char* const apms[] = {AM_STR, PM_STR, am_str, pm_str, NULL};
static const char* const long_apms[] = {A_M_STR, P_M_STR, a_m_str, p_m_str, NULL};

#define TS_FORMAT_NODE_TYPE_KEYWORD   1
#define TS_FORMAT_NODE_TYPE_SEPARATOR 2
#define TS_FORMAT_NODE_TYPE_CHAR      3

static const TSFormatKeyWord* keywordSearch(const char* str) {
  if (*str < 'A' || *str > 'z' || (*str > 'Z' && *str < 'a')) return NULL;
  int32_t idx = TSFormatKeywordIndex[str[0] - 'A'];
  if (idx < 0) return NULL;
  const TSFormatKeyWord* key = &formatKeyWords[idx++];
  while (key->name && str[0] == key->name[0]) {
    if (0 == strncmp(key->name, str, key->len)) {
      return key;
    }
    key = &formatKeyWords[idx++];
  }
  return NULL;
}

static bool isSeperatorChar(char c) {
  return (c > 0x20 && c < 0x7F && !(c >= 'A' && c <= 'Z') && !(c >= 'a' && c <= 'z') && !(c >= '0' && c <= '9'));
}

static int32_t parseTsFormat(const char* formatStr, SArray* formats) {
  TSFormatNode* lastOtherFormat = NULL;
  while (*formatStr) {
    const TSFormatKeyWord* key = keywordSearch(formatStr);
    if (key) {
      TSFormatNode format = {.key = key, .type = TS_FORMAT_NODE_TYPE_KEYWORD};
      if (NULL == taosArrayPush(formats, &format)) TAOS_RETURN(terrno);
      formatStr += key->len;
      lastOtherFormat = NULL;
    } else {
      if (*formatStr == '"') {
        lastOtherFormat = NULL;
        // for double quoted string
        formatStr++;
        TSFormatNode* last = NULL;
        while (*formatStr) {
          if (*formatStr == '"') {
            formatStr++;
            break;
          }
          if (*formatStr == '\\' && *(formatStr + 1)) {
            formatStr++;
            last = NULL;  // stop expanding last format, create new format
          }
          if (last) {
            // expand
            last->len++;
            formatStr++;
          } else {
            // create new
            TSFormatNode format = {.type = TS_FORMAT_NODE_TYPE_CHAR, .key = NULL};
            format.c = formatStr;
            format.len = 1;
            if (NULL == taosArrayPush(formats, &format)) TAOS_RETURN(terrno);
            formatStr++;
            last = taosArrayGetLast(formats);
          }
        }
      } else {
        // for other strings
        if (*formatStr == '\\' && *(formatStr + 1)) {
          formatStr++;
          lastOtherFormat = NULL;  // stop expanding
        } else {
          if (lastOtherFormat && !isSeperatorChar(*formatStr)) {
            // expanding
          } else {
            // create new
            lastOtherFormat = NULL;
          }
        }
        if (lastOtherFormat) {
          lastOtherFormat->len++;
          formatStr++;
        } else {
          TSFormatNode format = {
              .type = isSeperatorChar(*formatStr) ? TS_FORMAT_NODE_TYPE_SEPARATOR : TS_FORMAT_NODE_TYPE_CHAR,
              .key = NULL};
          format.c = formatStr;
          format.len = 1;
          if (NULL == taosArrayPush(formats, &format)) TAOS_RETURN(terrno);
          formatStr++;
          if (format.type == TS_FORMAT_NODE_TYPE_CHAR) lastOtherFormat = taosArrayGetLast(formats);
        }
      }
    }
  }
  TAOS_RETURN(TSDB_CODE_SUCCESS);
}

static int32_t tmUtcOffsetAt(const struct tm *value, time_t stamp) {
#ifdef WINDOWS
  struct tm local = *value;
  return (int32_t)(taosTimeGm(&local) - stamp);
#elif defined(TD_ASTRA)
  return -timezone;
#else
  return (int32_t)value->tm_gmtoff;
#endif
}

static int32_t tm2char(const SArray *formats, const struct STm *tm, char *s,
                       int32_t outLen, time_t stamp) {
  int32_t     size = taosArrayGetSize(formats);
  const char* start = s;
  bool hasOffset = false;
  int32_t utcOffset = 0;
  for (int32_t i = 0; i < size; ++i) {
    TSFormatNode* format = taosArrayGet(formats, i);
    if (format->type != TS_FORMAT_NODE_TYPE_KEYWORD) {
      if (s - start + format->len + 1 > outLen) break;
      (void)TAOS_STRNCPY(s, format->c, format->len);
      s += format->len;
      continue;
    }
    if (s - start + 16 > outLen) break;

    switch (format->key->id) {
      case TSFKW_AM:
      case TSFKW_PM:
        (void)snprintf(s, outLen - (s - start), tm->tm.tm_hour % 24 >= 12 ? "PM" : "AM");
        s += 2;
        break;
      case TSFKW_A_M:
      case TSFKW_P_M:
        (void)snprintf(s, outLen - (s - start), tm->tm.tm_hour % 24 >= 12 ? "P.M." : "A.M.");
        s += 4;
        break;
      case TSFKW_am:
      case TSFKW_pm:
        (void)snprintf(s, outLen - (s - start), tm->tm.tm_hour % 24 >= 12 ? "pm" : "am");
        s += 2;
        break;
      case TSFKW_a_m:
      case TSFKW_p_m:
        (void)snprintf(s, outLen - (s - start), tm->tm.tm_hour % 24 >= 12 ? "p.m." : "a.m.");
        s += 4;
        break;
      case TSFKW_DDD:
        (void)snprintf(s, outLen - (s - start), "%03d", tm->tm.tm_yday + 1);
        s += strlen(s);
        break;
      case TSFKW_DD:
        (void)snprintf(s, outLen - (s - start), "%02d", tm->tm.tm_mday);
        s += 2;
        break;
      case TSFKW_D:
        (void)snprintf(s, outLen - (s - start), "%d", tm->tm.tm_wday + 1);
        s += 1;
        break;
      case TSFKW_DAY: {
        // MONDAY, TUESDAY...
        const char* wd = weekDays[tm->tm.tm_wday];
        char        buf[10] = {0};
        for (int32_t i = 0; i < strlen(wd); ++i) buf[i] = toupper(wd[i]);
        (void)snprintf(s, outLen - (s - start), "%-9s", buf);
        s += strlen(s);
        break;
      }
      case TSFKW_Day:
        // Monday, TuesDay...
        (void)snprintf(s, outLen - (s - start), "%-9s", weekDays[tm->tm.tm_wday]);
        s += strlen(s);
        break;
      case TSFKW_day: {
        const char* wd = weekDays[tm->tm.tm_wday];
        char        buf[10] = {0};
        for (int32_t i = 0; i < strlen(wd); ++i) buf[i] = tolower(wd[i]);
        (void)snprintf(s, outLen - (s - start)  , "%-9s", buf);
        s += strlen(s);
        break;
      }
      case TSFKW_DY: {
        // MON, TUE
        const char* wd = shortWeekDays[tm->tm.tm_wday];
        char        buf[8] = {0};
        for (int32_t i = 0; i < strlen(wd); ++i) buf[i] = toupper(wd[i]);
        (void)snprintf(s, outLen - (s - start), "%3s", buf);
        s += 3;
        break;
      }
      case TSFKW_Dy:
        // Mon, Tue
        (void)snprintf(s, outLen - (s - start), "%3s", shortWeekDays[tm->tm.tm_wday]);
        s += 3;
        break;
      case TSFKW_dy: {
        // mon, tue
        const char* wd = shortWeekDays[tm->tm.tm_wday];
        char        buf[8] = {0};
        for (int32_t i = 0; i < strlen(wd); ++i) buf[i] = tolower(wd[i]);
        (void)snprintf(s, outLen - (s - start), "%3s", buf);
        s += 3;
        break;
      }
      case TSFKW_HH24:
        (void)snprintf(s, outLen - (s - start), "%02d", tm->tm.tm_hour);
        s += 2;
        break;
      case TSFKW_HH:
      case TSFKW_HH12:
        // 0 or 12 o'clock in 24H coresponds to 12 o'clock (AM/PM) in 12H
        (void)snprintf(s, outLen - (s - start), "%02d", tm->tm.tm_hour % 12 == 0 ? 12 : tm->tm.tm_hour % 12);
        s += 2;
        break;
      case TSFKW_MI:
        (void)snprintf(s, outLen - (s - start), "%02d", tm->tm.tm_min);
        s += 2;
        break;
      case TSFKW_MM:
        (void)snprintf(s, outLen - (s - start), "%02d", tm->tm.tm_mon + 1);
        s += 2;
        break;
      case TSFKW_MONTH: {
        const char* mon = fullMonths[tm->tm.tm_mon];
        char        buf[10] = {0};
        for (int32_t i = 0; i < strlen(mon); ++i) buf[i] = toupper(mon[i]);
        (void)snprintf(s, outLen - (s - start), "%-9s", buf);
        s += strlen(s);
        break;
      }
      case TSFKW_MON: {
        const char* mon = months[tm->tm.tm_mon];
        char        buf[10] = {0};
        for (int32_t i = 0; i < strlen(mon); ++i) buf[i] = toupper(mon[i]);
        (void)snprintf(s, outLen - (s - start), "%s", buf);
        s += strlen(s);
        break;
      }
      case TSFKW_Month:
        (void)snprintf(s, outLen - (s - start), "%-9s", fullMonths[tm->tm.tm_mon]);
        s += strlen(s);
        break;
      case TSFKW_month: {
        const char* mon = fullMonths[tm->tm.tm_mon];
        char        buf[10] = {0};
        for (int32_t i = 0; i < strlen(mon); ++i) buf[i] = tolower(mon[i]);
        (void)snprintf(s, outLen - (s - start), "%-9s", buf);
        s += strlen(s);
        break;
      }
      case TSFKW_Mon:
        (void)snprintf(s, outLen - (s - start), "%s", months[tm->tm.tm_mon]);
        s += strlen(s);
        break;
      case TSFKW_mon: {
        const char* mon = months[tm->tm.tm_mon];
        char        buf[10] = {0};
        for (int32_t i = 0; i < strlen(mon); ++i) buf[i] = tolower(mon[i]);
        (void)snprintf(s, outLen - (s - start), "%s", buf);
        s += strlen(s);
        break;
      }
      case TSFKW_SS:
        (void)snprintf(s, outLen - (s - start), "%02d", tm->tm.tm_sec);
        s += 2;
        break;
      case TSFKW_MS:
        (void)snprintf(s, outLen - (s - start), "%03" PRId64, tm->fsec / 1000000L);
        s += 3;
        break;
      case TSFKW_US:
        (void)snprintf(s, outLen - (s - start), "%06" PRId64, tm->fsec / 1000L);
        s += 6;
        break;
      case TSFKW_NS:
        (void)snprintf(s, outLen - (s - start), "%09" PRId64, tm->fsec);
        s += 9;
        break;
      case TSFKW_TZH:
      case TSFKW_TZ: {
        if (!hasOffset) {
          utcOffset = tmUtcOffsetAt(&tm->tm, stamp);
          hasOffset = true;
        }
        char sign = utcOffset >= 0 ? '+' : '-';
        int32_t absolute = abs(utcOffset);
        if (format->key->id == TSFKW_TZH) {
          (void)snprintf(s, outLen - (s - start), "%c%02d",
                         sign, absolute / 3600);
        } else {
          (void)snprintf(s, outLen - (s - start), "%c%02d:%02d",
                         sign, absolute / 3600, absolute % 3600 / 60);
        }
        s += strlen(s);
        break;
      }
      case TSFKW_YYYY:
        (void)snprintf(s, outLen - (s - start), "%04d", tm->tm.tm_year + 1900);
        s += strlen(s);
        break;
      case TSFKW_YYY:
        (void)snprintf(s, outLen - (s - start), "%03d", (tm->tm.tm_year + 1900) % 1000);
        s += strlen(s);
        break;
      case TSFKW_YY:
        (void)snprintf(s, outLen - (s - start), "%02d", (tm->tm.tm_year + 1900) % 100);
        s += strlen(s);
        break;
      case TSFKW_Y:
        (void)snprintf(s, outLen - (s - start), "%01d", (tm->tm.tm_year + 1900) % 10);
        s += strlen(s);
        break;
      default:
        break;
    }
  }
  *s = '\0';
  return TSDB_CODE_SUCCESS;
}

/// @brief find s in arr case insensitively
/// @retval the index in arr if found, -1 if not found
static int32_t strArrayCaseSearch(const char* const* arr, const char* s) {
  if (!*s) return -1;
  const char* const* fmt = arr;
  for (; *fmt; ++fmt) {
    const char *l, *r;
    for (l = fmt[0], r = s;; l++, r++) {
      if (*l == '\0') return fmt - arr;
      if (*r == '\0' || tolower(*l) != tolower(*r)) break;
    }
  }
  return -1;
}

static const char* tsFormatStr2Int32(int32_t* dest, const char* str, int32_t len, bool needMoreDigit) {
  char*       last;
  int64_t     res;
  const char* s = str;
  if ('\0' == str[0]) return NULL;
  SET_ERRNO(0);  // strtoll leaves errno unchanged on success.
  if (len <= 0) {
    res = taosStr2Int64(s, &last, 10);
    s = last;
  } else {
    char buf[24] = {0};
    tstrncpy(buf, s, (len + 1 < sizeof(buf)) ? len + 1 : sizeof(buf));
    int32_t copiedLen = strlen(buf);
    if (copiedLen < len) {
      if (!needMoreDigit) {
        // digits not enough, that's ok, cause we do not need more digits
        // '2023-1' 'YYYY-MM'
        // '202a' 'YYYY' -> 202
        res = taosStr2Int64(s, &last, 10);
        s += copiedLen;
      } else {
        // bytes not enough, and there are other digit formats to match
        // '2023-1' 'YYYY-MMDD'
        return NULL;
      }
    } else {
      if (needMoreDigit) {
        res = taosStr2Int64(buf, &last, 10);
        // bytes enough, but digits not enough, like '202a12' 'YYYYMM', YYYY needs four digits
        if (last - buf < len) return NULL;
        s += last - buf;
      } else {
        res = taosStr2Int64(s, &last, 10);
        s = last;
      }
    }
  }
  if (s == str) {
    // no integers found
    return NULL;
  }
  if (ERRNO == ERANGE || res > INT32_MAX || res < INT32_MIN) {
    // out of range
    return NULL;
  }
  *dest = res;
  return s;
}

static int32_t adjustYearTo2020(int32_t year) {
  if (year < 70) return year + 2000;    // 2000 - 2069
  if (year < 100) return year + 1900;   // 1970 - 1999
  if (year < 520) return year + 2000;   // 2100 - 2519
  if (year < 1000) return year + 1000;  // 1520 - 1999
  return year;
}

static bool checkTm(const struct tm* tm) {
  if (tm->tm_mon < 0 || tm->tm_mon > 11) return false;
  if (tm->tm_wday < 0 || tm->tm_wday > 6) return false;
  if (tm->tm_yday < 0 || tm->tm_yday > 365) return false;
  if (tm->tm_mday < 0 || tm->tm_mday > 31) return false;
  if (tm->tm_hour < 0 || tm->tm_hour > 23) return false;
  if (tm->tm_min < 0 || tm->tm_min > 59) return false;
  if (tm->tm_sec < 0 || tm->tm_sec > 60) return false;
  return true;
}

static bool needMoreDigits(SArray* formats, int32_t curIdx) {
  if (curIdx == taosArrayGetSize(formats) - 1) return false;
  TSFormatNode* pNextNode = taosArrayGet(formats, curIdx + 1);
  if (pNextNode->type == TS_FORMAT_NODE_TYPE_SEPARATOR) {
    return false;
  } else if (pNextNode->type == TS_FORMAT_NODE_TYPE_KEYWORD) {
    return pNextNode->key->isDigit;
  } else {
    return isdigit(pNextNode->c[0]);
  }
}

/// @brief convert a formatted time str to timestamp
/// @param[in] s the formatted timestamp str
/// @param[in] formats array of TSFormatNode, output of parseTsFormat
/// @param[out] ts output timestamp
/// @param precision the timestamp precision to convert to, sec/milli/micro/nano
/// @param[out] sErrPos if not NULL, when err occured, points to the failed position of s, only set when ret is -1
/// @param[out] fErrIdx if not NULL, when err occured, the idx of the failed format idx, only set when ret is -1
/// @retval 0 for success
/// @retval -1 for format and s mismatch error
/// @retval -2 if datetime err, like 2023-13-32 25:61:69
/// @retval -3 if not supported
static int32_t char2ts(const char* s, SArray* formats, int64_t* ts, int32_t precision, const char** sErrPos,
                       int32_t* fErrIdx, timezone_t tz) {
  int32_t size = taosArrayGetSize(formats);
  int32_t pm = 0;      // default am
  int32_t hour12 = 0;  // default HH24
  int32_t year = 0, mon = 0, yd = 0, md = 1, wd = 0;
  int32_t hour = 0, min = 0, sec = 0, us = 0, ms = 0, ns = 0;
  int32_t tzHour = 0;
  int32_t tzMinute = 0;
  bool    hasTZ = false;
  int32_t err = 0;
  bool    withYD = false, withMD = false;

  for (int32_t i = 0; i < size && *s != '\0'; ++i) {
    while (isspace(*s) && *s != '\0') {
      s++;
    }
    if (!s) break;
    TSFormatNode* node = taosArrayGet(formats, i);
    if (node->type == TS_FORMAT_NODE_TYPE_SEPARATOR) {
      // separator matches any character
      if (isSeperatorChar(s[0])) s += node->len;
      continue;
    }
    if (node->type == TS_FORMAT_NODE_TYPE_CHAR) {
      int32_t pos = 0;
      // skip leading spaces
      while (isspace(node->c[pos]) && node->len > 0) pos++;
      while (pos < node->len && *s != '\0') {
        if (!isspace(node->c[pos++])) {
          while (isspace(*s) && *s != '\0') s++;
          if (*s != '\0') s++;  // forward together
        }
      }
      continue;
    }
    switch (node->key->id) {
      case TSFKW_A_M:
      case TSFKW_P_M:
      case TSFKW_a_m:
      case TSFKW_p_m: {
        int32_t idx = strArrayCaseSearch(long_apms, s);
        if (idx >= 0) {
          s += 4;
          pm = idx % 2;
          hour12 = 1;
        } else {
          err = -1;
        }
      } break;
      case TSFKW_AM:
      case TSFKW_PM:
      case TSFKW_am:
      case TSFKW_pm: {
        int32_t idx = strArrayCaseSearch(apms, s);
        if (idx >= 0) {
          s += 2;
          pm = idx % 2;
          hour12 = 1;
        } else {
          err = -1;
        }
      } break;
      case TSFKW_HH:
      case TSFKW_HH12: {
        const char* newPos = tsFormatStr2Int32(&hour, s, 2, needMoreDigits(formats, i));
        if (NULL == newPos || hour > 12 || hour <= 0) {
          err = -1;
        } else {
          hour12 = 1;
          s = newPos;
        }
      } break;
      case TSFKW_HH24: {
        const char* newPos = tsFormatStr2Int32(&hour, s, 2, needMoreDigits(formats, i));
        if (NULL == newPos) {
          err = -1;
        } else {
          hour12 = 0;
          s = newPos;
        }
      } break;
      case TSFKW_MI: {
        const char* newPos = tsFormatStr2Int32(&min, s, 2, needMoreDigits(formats, i));
        if (NULL == newPos) {
          err = -1;
        } else {
          s = newPos;
        }
      } break;
      case TSFKW_SS: {
        const char* newPos = tsFormatStr2Int32(&sec, s, 2, needMoreDigits(formats, i));
        if (NULL == newPos)
          err = -1;
        else
          s = newPos;
      } break;
      case TSFKW_MS: {
        const char* newPos = tsFormatStr2Int32(&ms, s, 3, needMoreDigits(formats, i));
        if (NULL == newPos)
          err = -1;
        else {
          int32_t len = newPos - s;
          ms *= len == 1 ? 100 : len == 2 ? 10 : 1;
          s = newPos;
        }
      } break;
      case TSFKW_US: {
        const char* newPos = tsFormatStr2Int32(&us, s, 6, needMoreDigits(formats, i));
        if (NULL == newPos)
          err = -1;
        else {
          int32_t len = newPos - s;
          us *= len == 1 ? 100000 : len == 2 ? 10000 : len == 3 ? 1000 : len == 4 ? 100 : len == 5 ? 10 : 1;
          s = newPos;
        }
      } break;
      case TSFKW_NS: {
        const char* newPos = tsFormatStr2Int32(&ns, s, 9, needMoreDigits(formats, i));
        if (NULL == newPos)
          err = -1;
        else {
          int32_t len = newPos - s;
          ns *= len == 1   ? 100000000
                : len == 2 ? 10000000
                : len == 3 ? 1000000
                : len == 4 ? 100000
                : len == 5 ? 10000
                : len == 6 ? 1000
                : len == 7 ? 100
                : len == 8 ? 10
                           : 1;
          s = newPos;
        }
      } break;
      case TSFKW_TZH: {
        const char* newPos = tsFormatStr2Int32(&tzHour, s, -1, needMoreDigits(formats, i));
        if (NULL == newPos)
          err = -1;
        else {
          hasTZ = true;
          s = newPos;
        }
      } break;
      case TSFKW_TZ: {
        // parse full timezone: Z, +HH, +HH:MM, +HHMM
        if (*s == 'Z' || *s == 'z') {
          tzHour = 0;
          tzMinute = 0;
          hasTZ = true;
          s++;
        } else if (*s == '+' || *s == '-') {
          int32_t tzSign = (*s == '+') ? 1 : -1;
          s++;
          // parse hour (2 digits)
          int32_t h = 0;
          const char* newPos = tsFormatStr2Int32(&h, s, 2, true);
          if (NULL == newPos || h < 0 || h > 14) {
            err = -1;
          } else {
            s = newPos;
            int32_t m = 0;
            if (*s == ':') {
              s++;  // skip colon
              newPos = tsFormatStr2Int32(&m, s, 2, false);
              if (NULL == newPos || m < 0 || m > 59) {
                err = -1;
              } else {
                s = newPos;
              }
            } else if (isdigit((unsigned char)*s)) {
              newPos = tsFormatStr2Int32(&m, s, 2, false);
              if (NULL == newPos || m < 0 || m > 59) {
                err = -1;
              } else {
                s = newPos;
              }
            }
            if (!err) {
              if (h == 14 && m != 0) {
                err = -1;
              } else {
                tzHour = tzSign * h;
                tzMinute = tzSign * m;
                hasTZ = true;
              }
            }
          }
        } else {
          err = -1;
        }
      } break;
      case TSFKW_MONTH:
      case TSFKW_Month:
      case TSFKW_month: {
        int32_t idx = strArrayCaseSearch(fullMonths, s);
        if (idx >= 0) {
          s += strlen(fullMonths[idx]);
          mon = idx;
        } else {
          err = -1;
        }
      } break;
      case TSFKW_MON:
      case TSFKW_Mon:
      case TSFKW_mon: {
        int32_t idx = strArrayCaseSearch(months, s);
        if (idx >= 0) {
          s += strlen(months[idx]);
          mon = idx;
        } else {
          err = -1;
        }
      } break;
      case TSFKW_MM: {
        const char* newPos = tsFormatStr2Int32(&mon, s, 2, needMoreDigits(formats, i));
        if (NULL == newPos) {
          err = -1;
        } else {
          s = newPos;
          mon -= 1;
        }
      } break;
      case TSFKW_DAY:
      case TSFKW_Day:
      case TSFKW_day: {
        int32_t idx = strArrayCaseSearch(weekDays, s);
        if (idx >= 0) {
          s += strlen(weekDays[idx]);
          wd = idx;
        } else {
          err = -1;
        }
      } break;
      case TSFKW_DY:
      case TSFKW_Dy:
      case TSFKW_dy: {
        int32_t idx = strArrayCaseSearch(shortWeekDays, s);
        if (idx >= 0) {
          s += strlen(shortWeekDays[idx]);
          wd = idx;
        } else {
          err = -1;
        }
      } break;
      case TSFKW_DDD: {
        const char* newPos = tsFormatStr2Int32(&yd, s, 3, needMoreDigits(formats, i));
        if (NULL == newPos) {
          err = -1;
        } else {
          s = newPos;
        }
        withYD = true;
      } break;
      case TSFKW_DD: {
        const char* newPos = tsFormatStr2Int32(&md, s, 2, needMoreDigits(formats, i));
        if (NULL == newPos) {
          err = -1;
        } else {
          s = newPos;
        }
        withMD = true;
      } break;
      case TSFKW_D: {
        const char* newPos = tsFormatStr2Int32(&wd, s, 1, needMoreDigits(formats, i));
        if (NULL == newPos) {
          err = -1;
        } else {
          s = newPos;
        }
      } break;
      case TSFKW_YYYY: {
        const char* newPos = tsFormatStr2Int32(&year, s, 4, needMoreDigits(formats, i));
        if (NULL == newPos) {
          err = -1;
        } else {
          s = newPos;
        }
      } break;
      case TSFKW_YYY: {
        const char* newPos = tsFormatStr2Int32(&year, s, 3, needMoreDigits(formats, i));
        if (NULL == newPos) {
          err = -1;
        } else {
          year = adjustYearTo2020(year);
          s = newPos;
        }
      } break;
      case TSFKW_YY: {
        const char* newPos = tsFormatStr2Int32(&year, s, 2, needMoreDigits(formats, i));
        if (NULL == newPos) {
          err = -1;
        } else {
          year = adjustYearTo2020(year);
          s = newPos;
        }
      } break;
      case TSFKW_Y: {
        const char* newPos = tsFormatStr2Int32(&year, s, 1, needMoreDigits(formats, i));
        if (NULL == newPos) {
          err = -1;
        } else {
          year = adjustYearTo2020(year);
          s = newPos;
        }
      } break;
      default:
        break;
    }
    if (err) {
      if (sErrPos) *sErrPos = s;
      if (fErrIdx) *fErrIdx = i;
      return err;
    }
  }
  if (!withMD) {
    // yyyy-mm-DDD, currently, the c api can't convert to correct timestamp, return not supported
    if (withYD) return -3;
  }
  struct STm tm = {0};
  tm.tm.tm_year = year - 1900;
  tm.tm.tm_mon = mon;
  tm.tm.tm_yday = yd;
  tm.tm.tm_mday = md;
  tm.tm.tm_wday = wd;
  if (hour12) {
    if (pm && hour < 12)
      tm.tm.tm_hour = hour + 12;
    else if (!pm && hour == 12)
      tm.tm.tm_hour = 0;
    else
      tm.tm.tm_hour = hour;
  } else {
    tm.tm.tm_hour = hour;
  }
  tm.tm.tm_min = min;
  tm.tm.tm_sec = sec;
  if (!checkTm(&tm.tm)) return -2;
  if (tzHour < -14 || tzHour > 14) return -2;
  tm.fsec = ms * 1000000 + us * 1000 + ns;
  if (hasTZ) {
    // An explicit ISO offset defines the instant independently of DST.
    errno = 0;
    time_t seconds = taosTimeGm(&tm.tm);
    if (TAOS_MKTIME_FAILED(seconds)) return -2;
    int64_t factor = TICK_PER_SECOND[precision];
    int64_t fraction = tm.fsec / (1000000000LL / factor);
    int64_t utc = (int64_t)seconds - tzHour * 3600 - tzMinute * 60;
    return convertSecondsToTicks(utc, fraction, factor, ts) ? 0 : -2;
  }
  tm.tm.tm_isdst = -1;
  return taosTm2Ts(&tm, ts, precision, tz) == TSDB_CODE_SUCCESS ? 0 : -2;
}

int32_t taosTs2Char(const char* format, SArray** formats, int64_t ts, int32_t precision, char* out, int32_t outLen, timezone_t tz) {
  if (!*formats) {
    *formats = taosArrayInit(8, sizeof(TSFormatNode));
    if (!*formats) {
      TAOS_RETURN(terrno);
    }
    TAOS_CHECK_RETURN(parseTsFormat(format, *formats));
  }
  struct STm tm;
  TAOS_CHECK_RETURN(taosTs2Tm(ts, precision, &tm, tz));
  return tm2char(*formats, &tm, out, outLen,
                  timestampWholeSeconds(ts, precision));
}

int32_t taosChar2Ts(const char* format, SArray** formats, const char* tsStr, int64_t* ts, int32_t precision,
                    char* errMsg, int32_t errMsgLen, timezone_t tz) {
  const char* sErrPos;
  int32_t     fErrIdx;
  if (!*formats) {
    *formats = taosArrayInit(4, sizeof(TSFormatNode));
    if (!*formats) {
      TAOS_RETURN(terrno);
    }
    TAOS_CHECK_RETURN(parseTsFormat(format, *formats));
  }
  if (!TS_PRECISION_VALID(precision)) {
    uError("%s:%d invalid timestamp precision:%d", __func__, __LINE__, precision);
    TAOS_RETURN(TSDB_CODE_INVALID_PARA);
  }
  int32_t code = char2ts(tsStr, *formats, ts, precision, &sErrPos, &fErrIdx, tz);
  if (code == -1) {
    TSFormatNode* fNode = (taosArrayGet(*formats, fErrIdx));
    snprintf(errMsg, errMsgLen, "mismatch format for: %s and %s", sErrPos,
             fErrIdx < taosArrayGetSize(*formats) ? ((TSFormatNode*)taosArrayGet(*formats, fErrIdx))->key->name : "");
    code = TSDB_CODE_FUNC_TO_TIMESTAMP_FAILED_FORMAT_ERR;
  } else if (code == -2) {
    snprintf(errMsg, errMsgLen, "timestamp format error: %s -> %s", tsStr, format);
    code = TSDB_CODE_FUNC_TO_TIMESTAMP_FAILED_TS_ERR;
  } else if (code == -3) {
    snprintf(errMsg, errMsgLen, "timestamp format not supported");
    code = TSDB_CODE_FUNC_TO_TIMESTAMP_FAILED_NOT_SUPPORTED;
  }
  TAOS_RETURN(code);
}

int32_t TEST_ts2char(const char *format, int64_t ts, int32_t precision,
                     char *out, int32_t outLen) {
  SArray *formats = NULL;
  int32_t code = taosTs2Char(format, &formats, ts, precision,
                            out, outLen, NULL);
  taosArrayDestroy(formats);
  return code;
}

int32_t TEST_char2ts(const char* format, int64_t* ts, int32_t precision, const char* tsStr) {
  const char* sErrPos;
  int32_t     fErrIdx;
  SArray*     formats = taosArrayInit(4, sizeof(TSFormatNode));
  TAOS_CHECK_RETURN(parseTsFormat(format, formats));
  int32_t code = char2ts(tsStr, formats, ts, precision, &sErrPos, &fErrIdx, NULL);
  if (code == -1) {
    (void)printf("failed position: %s\n", sErrPos);
    (void)printf("failed format: %s\n", ((TSFormatNode*)taosArrayGet(formats, fErrIdx))->key->name);
  }
  taosArrayDestroy(formats);
  return code;
}

static int8_t UNIT_INDEX[26] = {/*a*/ 2,  0,  -1, 6,  -1, -1, -1,
                                /*h*/ 5,  -1, -1, -1, -1, 4,  8,
                                /*o*/ -1, -1, -1, -1, 3,  -1,
                                /*u*/ 1,  -1, 7,  -1, 9,  -1};

#define GET_UNIT_INDEX(idx) UNIT_INDEX[(idx)-97]

// clang-format off
static int64_t UNIT_MATRIX[10][11] = {     /*  ns,   us,   ms,    s,   min,   h,   d,   w, month, y*/
                                /*ns*/ {   1, 1000,    0},
                                /*us*/ {1000,    1, 1000,    0},
                                /*ms*/ {   0, 1000,    1, 1000,    0},
                                 /*s*/ {   0,    0, 1000,    1,   60,    0},
                               /*min*/ {   0,    0,    0,   60,    1,   60,   0},
                                 /*h*/ {   0,    0,    0,    0,   60,    1,   1,   0},
                                 /*d*/ {   0,    0,    0,    0,    0,   24,   1,   7,   1,   0},
                                 /*w*/ {   0,    0,    0,    0,    0,    0,   7,   1,  -1,   0},
                               /*mon*/ {   0,    0,    0,    0,    0,    0,   0,   0,   1,  12,  0},
                                 /*y*/ {   0,    0,    0,    0,    0,    0,   0,   0,   12,   1,  0}};
// clang-format on

static bool recursiveTsmaCheckRecursive(int64_t baseInterval, int8_t baseIdx, int64_t interval, int8_t idx,
                                        bool checkEq) {
  if (UNIT_MATRIX[baseIdx][idx] == -1) return false;
  if (baseIdx == idx) {
    if (interval < baseInterval) return false;
    if (checkEq && interval == baseInterval) return false;
    return interval % baseInterval == 0;
  }
  int8_t  next = baseIdx + 1;
  int64_t val = UNIT_MATRIX[baseIdx][next];
  while (val != 0 && next <= idx) {
    if (val == -1) {
      next++;
      val = UNIT_MATRIX[baseIdx][next];
      continue;
    }
    if (val % baseInterval == 0 || baseInterval % val == 0) {
      int8_t extra = baseInterval >= val ? 0 : 1;
      bool   needCheckEq = baseInterval >= val && !(baseIdx < next && val == 1);
      if (!recursiveTsmaCheckRecursive(baseInterval / val + extra, next, interval, idx, needCheckEq && checkEq)) {
        next++;
        val = UNIT_MATRIX[baseIdx][next];
        continue;
      } else {
        return true;
      }
    } else {
      return false;
    }
  }
  return false;
}

static bool recursiveTsmaCheckRecursiveReverse(int64_t baseInterval, int8_t baseIdx, int64_t interval, int8_t idx,
                                               bool checkEq) {
  if (UNIT_MATRIX[baseIdx][idx] == -1) return false;

  if (baseIdx == idx) {
    if (interval < baseInterval) return false;
    if (checkEq && interval == baseInterval) return false;
    return interval % baseInterval == 0;
  }

  int8_t  next = baseIdx - 1;
  int64_t val = UNIT_MATRIX[baseIdx][next];
  while (val != 0 && next >= 0) {
    return recursiveTsmaCheckRecursiveReverse(baseInterval * val, next, interval, idx, checkEq);
  }
  return false;
}

/*
 * @breif check if tsma with param [interval], [unit] can create based on base tsma with baseInterval and baseUnit
 * @param baseInterval, baseUnit, interval/unit of base tsma
 * @param interval the tsma interval going to create. Not that if unit is not calander unit, then interval has already
 * been translated to TICKS of [precision]
 * @param unit the tsma unit going to create
 * @param precision the precision of this db
 * @param checkEq pass true if same interval is not acceptable, false if acceptable.
 * @ret true the tsma can be created, else cannot
 * */
bool checkRecursiveTsmaInterval(int64_t baseInterval, int8_t baseUnit, int64_t interval, int8_t unit, int8_t precision,
                                bool checkEq) {
  bool baseIsCalendarDuration = IS_CALENDAR_TIME_DURATION(baseUnit);
  if (!baseIsCalendarDuration) {
    if (TSDB_CODE_SUCCESS != convertTimeFromPrecisionToUnit(baseInterval, precision, baseUnit, &baseInterval)) {
      return false;
    }
  }
  bool isCalendarDuration = IS_CALENDAR_TIME_DURATION(unit);
  if (!isCalendarDuration) {
    if (TSDB_CODE_SUCCESS != convertTimeFromPrecisionToUnit(interval, precision, unit, &interval)) {
      return false;
    }
  }

  bool needCheckEq = baseIsCalendarDuration == isCalendarDuration && checkEq;

  int8_t baseIdx = GET_UNIT_INDEX(baseUnit), idx = GET_UNIT_INDEX(unit);
  if (baseIdx <= idx) {
    return recursiveTsmaCheckRecursive(baseInterval, baseIdx, interval, idx, needCheckEq);
  } else {
    return recursiveTsmaCheckRecursiveReverse(baseInterval, baseIdx, interval, idx, checkEq);
  }
  return true;
}

int64_t taosGetTimestampToday(int32_t precision, timezone_t tz) {
  int64_t   factor =  (precision == TSDB_TIME_PRECISION_SECONDS) ? 1
                    : (precision == TSDB_TIME_PRECISION_MILLI)   ? 1000
                    : (precision == TSDB_TIME_PRECISION_MICRO)   ? 1000000
                    : 1000000000;
  time_t    t;
  int32_t code = taosTime(&t);
  if (code != 0) {
    return -1;
  }
  struct tm tm;
  if (taosLocalTime(&t, &tm, NULL, 0,  tz) == NULL){
    uError("%s failed to get local time, code:%d", __FUNCTION__, ERRNO);
    return t;
  }
  tm.tm_hour = 0;
  tm.tm_min = 0;
  tm.tm_sec = 0;

  time_t tmp = taosMktime(&tm, tz);
  if (tmp == (time_t)-1) {
    uError("%s failed to get timestamp of today, code:%d", __FUNCTION__, ERRNO);
    return t;
  }
  return (int64_t)tmp * factor;
}

int32_t taosParseShortWeekday(const char* str) {
  for (int32_t i = 0; i < 7; i++) {
    if (strcasecmp(shortWeekDays[i], str) == 0) {
      return i;
    }
  }
  return -1;
}
