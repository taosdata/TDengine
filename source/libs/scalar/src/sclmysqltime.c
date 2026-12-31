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

#include <float.h>
#include <limits.h>
#include <math.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#ifndef WINDOWS
#include <strings.h>
#endif

#include "decimal.h"
#include "functionMgt.h"
#include "osDef.h"
#include "osTime.h"
#include "scalar.h"
#include "sclInt.h"
#include "tdatablock.h"
#include "tmysqltime.h"
#include "ttime.h"

#define MYSQL_TEXT_CAP (MYSQL_TIME_MAX_TEXT_BYTES + 1)
#define MYSQL_VAR_CAP  (MYSQL_TIME_MAX_TEXT_BYTES + VARSTR_HEADER_SIZE)

typedef struct {
  char*   formatBuffer;
  int32_t formatCapacity;
  char*   textBuffer;
  int32_t textCapacity;
  char*   ncharBuffer;
  int32_t ncharCapacity;
  // CONVERT_TZ timezone cache slots: from-zone (index 0) and to-zone (index 1). The cache key is the
  // raw timezone argument text; a constant column hits the same slot on every row instead of
  // re-opening /usr/share/zoneinfo for IANA names.
  char       zoneName[2][64];
  bool       zoneCached[2];
  bool       zoneResolved[2];
  bool       zoneIsFixed[2];
  int64_t    zoneFixedOffset[2];
  timezone_t zoneZone[2];
} SMySqlTimeScratch;

typedef struct {
  bool    parsed;
  int64_t ticks;
} SMySqlOffsetInstant;

// A resolved timezone argument of CONVERT_TZ. Fixed offsets are consumed arithmetically; IANA names
// are consumed through the OS zoneinfo handle. `resolved=false` means the caller must emit row NULL.
typedef struct {
  bool       resolved;
  bool       isFixed;
  int64_t    fixedOffset;  // seconds, east-positive convention matching offsetOfTimezone() return
  timezone_t zone;         // non-NULL only when isFixed == false
} SMySqlResolvedZone;

static int32_t mysqlGrowBuffer(char** buffer, int32_t* capacity, int32_t required) {
  if (*capacity >= required) return TSDB_CODE_SUCCESS;
  char* resized = *buffer ? taosMemoryRealloc(*buffer, (size_t)required) : taosMemoryMalloc((size_t)required);
  if (resized == NULL) return terrno != TSDB_CODE_SUCCESS ? terrno : TSDB_CODE_OUT_OF_MEMORY;
  *buffer = resized;
  *capacity = required;
  return TSDB_CODE_SUCCESS;
}

static int32_t mysqlRow(const SScalarParam* param, int32_t row) { return param->numOfRows == 1 ? 0 : row; }

static int64_t mysqlInteger(const SScalarParam* param, int32_t row) {
  int64_t value = 0;
  GET_TYPED_DATA(value, int64_t, GET_PARAM_TYPE(param), colDataGetData(param->columnData, mysqlRow(param, row)),
                 typeGetTypeModFromColInfo(&param->columnData->info));
  return value;
}

static bool mysqlText(const SScalarParam* param, int32_t row, char* text, int32_t capacity, int32_t* length,
                      SMySqlTimeScratch* scratch, int32_t* code) {
  char*   data = colDataGetData(param->columnData, mysqlRow(param, row));
  int32_t bytes = varDataLen(data);
  if (GET_PARAM_TYPE(param) == TSDB_DATA_TYPE_NCHAR) {
    char* converted = text;
    if (bytes >= capacity) {
      *code = mysqlGrowBuffer(&scratch->ncharBuffer, &scratch->ncharCapacity, bytes);
      if (*code != TSDB_CODE_SUCCESS) return false;
      converted = scratch->ncharBuffer;
    }
    int32_t convertedBytes = taosUcs4ToMbs((TdUcs4*)varDataVal(data), bytes, converted, param->charsetCxt);
    if (convertedBytes == TSDB_CODE_OUT_OF_MEMORY) *code = convertedBytes;
    if (convertedBytes >= 0 && convertedBytes < capacity && converted != text) {
      memcpy(text, converted, (size_t)convertedBytes);
    }
    bytes = convertedBytes;
    if (bytes < 0 || bytes >= capacity) return false;
  } else {
    if (bytes >= capacity) return false;
    memcpy(text, varDataVal(data), (size_t)bytes);
  }
  text[bytes] = '\0';
  *length = bytes;
  return true;
}

static bool mysqlInputText(const SScalarParam* param, int32_t row, const char** text, int32_t* length,
                          SMySqlTimeScratch* scratch, int32_t* code) {
  char* data = colDataGetData(param->columnData, mysqlRow(param, row));
  *length = varDataLen(data);
  *text = varDataVal(data);
  // Date input is length-delimited and is not subject to the format-string limit.
  // Keep NCHAR conversion independent of the format buffer.
  if (GET_PARAM_TYPE(param) == TSDB_DATA_TYPE_NCHAR) {
    *code = mysqlGrowBuffer(&scratch->textBuffer, &scratch->textCapacity, *length + 1);
    if (*code != TSDB_CODE_SUCCESS) return false;
    if (!mysqlText(param, row, scratch->textBuffer, scratch->textCapacity, length, scratch, code)) return false;
    *text = scratch->textBuffer;
  }
  return true;
}

static bool mysqlFromTicksExact(int64_t ticks, int32_t precision, timezone_t zone, SMySqlCivilTime* civil,
                            int32_t* subMicroNanos) {
  if (precision < TSDB_TIME_PRECISION_MILLI || precision > TSDB_TIME_PRECISION_NANO) return false;
  int64_t ticksPerSecond = TICK_PER_SECOND[precision];
  int64_t seconds = ticks / ticksPerSecond;
  int64_t fraction = ticks % ticksPerSecond;
  if (fraction < 0) {
    --seconds;
    fraction += ticksPerSecond;
  }
  time_t epochSeconds = (time_t)seconds;
  struct tm converted = {0};
  if (taosLocalTime(&epochSeconds, &converted, NULL, 0, zone) == NULL) return false;
  if (converted.tm_year < -1900 || converted.tm_year > 8099) return false;
  int64_t totalNs = fraction * (1000000000LL / ticksPerSecond);
  if (subMicroNanos != NULL) *subMicroNanos = (int32_t)(totalNs % 1000);
  *civil = (SMySqlCivilTime){.year = converted.tm_year + 1900,
                             .month = converted.tm_mon + 1,
                             .day = converted.tm_mday,
                             .hour = converted.tm_hour,
                             .minute = converted.tm_min,
                             .second = converted.tm_sec,
                             .microsecond = (int32_t)(totalNs / 1000),
                             .hasDate = true,
                             .hasTime = true};
  return true;
}

static bool mysqlFromTicks(int64_t ticks, int32_t precision, timezone_t zone, SMySqlCivilTime* civil) {
  return mysqlFromTicksExact(ticks, precision, zone, civil, NULL);
}

static bool mysqlWallSeconds(const SMySqlCivilTime* civil, int64_t* seconds) {
  int64_t day = tMysqlDayNumber(civil->year, civil->month, civil->day);
  if (day < 0) return false;
  *seconds = (day - tMysqlDayNumber(1970, 1, 1)) * 86400 + civil->hour * 3600 + civil->minute * 60 + civil->second;
  return true;
}

static bool mysqlLocalWallSeconds(int64_t seconds, timezone_t zone, int64_t* wallSeconds) {
  SMySqlCivilTime local = {0};
  return mysqlFromTicks(seconds * 1000, TSDB_TIME_PRECISION_MILLI, zone, &local) &&
         mysqlWallSeconds(&local, wallSeconds);
}

static bool mysqlSelectPreferredOffset(int64_t wallSeconds, int32_t precision, int32_t microsecond,
                                       timezone_t zone, bool hasPreferredOffset, int64_t preferredOffset,
                                       int64_t* ticks) {
  if (!hasPreferredOffset) return true;
  int64_t ticksPerSecond = TICK_PER_SECOND[precision];
  int64_t baseSecond = *ticks / ticksPerSecond;
  if (*ticks % ticksPerSecond < 0) --baseSecond;
  int64_t fractionTicks = (int64_t)microsecond * ticksPerSecond / 1000000;
  static const int64_t probes[] = {-2 * 86400, -86400, 0, 86400, 2 * 86400};
  for (int32_t i = 0; i < (int32_t)(sizeof(probes) / sizeof(probes[0])); ++i) {
    int64_t probe = baseSecond + probes[i];
    int64_t probeWall = 0;
    if (!mysqlLocalWallSeconds(probe, zone, &probeWall)) continue;
    int64_t offset = probeWall - probe;
    if (offset != preferredOffset) continue;
    int64_t candidate = wallSeconds - offset;
    int64_t candidateWall = 0;
    if (!mysqlLocalWallSeconds(candidate, zone, &candidateWall) || candidateWall != wallSeconds) continue;
    if (candidate > (INT64_MAX - fractionTicks) / ticksPerSecond ||
        candidate < (INT64_MIN + fractionTicks) / ticksPerSecond) {
      continue;
    }
    *ticks = candidate * ticksPerSecond + fractionTicks;
    return true;
  }
  return true;
}

static bool mysqlToTicksExact(const SMySqlCivilTime* civil, int32_t precision, timezone_t zone,
                              bool hasPreferredOffset, int64_t preferredOffset, int64_t* ticks) {
  if (civil->year < 0 || civil->year > 9999 || precision < TSDB_TIME_PRECISION_MILLI ||
      precision > TSDB_TIME_PRECISION_NANO) {
    return false;
  }
  int64_t wallSeconds = 0;
  if (!mysqlWallSeconds(civil, &wallSeconds)) return false;
  struct STm converted = {.tm = {.tm_year = civil->year - 1900,
                                 .tm_mon = civil->month - 1,
                                 .tm_mday = civil->day,
                                 .tm_hour = civil->hour,
                                 .tm_min = civil->minute,
                                 .tm_sec = civil->second,
                                 .tm_isdst = -1},
                          .fsec = (int64_t)civil->microsecond * 1000};
  int64_t actualWall = 0;
  if (taosTm2Ts(&converted, ticks, precision, zone) == TSDB_CODE_SUCCESS) {
    SMySqlCivilTime actual = {0};
    if (mysqlFromTicks(*ticks, precision, zone, &actual) && mysqlWallSeconds(&actual, &actualWall) &&
        actualWall == wallSeconds) {
      return mysqlSelectPreferredOffset(wallSeconds, precision, civil->microsecond, zone, hasPreferredOffset,
                                        preferredOffset, ticks);
    }
  }

  // mktime may reject a spring gap or normalize it differently across platforms.
  // MySQL maps the whole missing interval to its first valid instant, retaining
  // microseconds. Two days on each side cover IANA offsets and skipped dates.
  int64_t low = wallSeconds - 2 * 86400;
  int64_t high = wallSeconds + 2 * 86400;
  int64_t lowWall = 0;
  int64_t highWall = 0;
  if (!mysqlLocalWallSeconds(low, zone, &lowWall) || !mysqlLocalWallSeconds(high, zone, &highWall) ||
      lowWall >= wallSeconds || highWall <= wallSeconds) return false;
  while (high - low > 1) {
    int64_t middle = low + (high - low) / 2;
    if (!mysqlLocalWallSeconds(middle, zone, &actualWall)) return false;
    if (actualWall < wallSeconds) {
      low = middle;
      lowWall = actualWall;
    } else {
      high = middle;
      highWall = actualWall;
    }
  }
  if (lowWall >= wallSeconds || highWall <= wallSeconds || highWall - lowWall <= 1) return false;
  int64_t ticksPerSecond = TICK_PER_SECOND[precision];
  int64_t fractionTicks = (int64_t)civil->microsecond * ticksPerSecond / 1000000;
  if (high > (INT64_MAX - fractionTicks) / ticksPerSecond ||
      high < (INT64_MIN + fractionTicks) / ticksPerSecond) {
    return false;
  }
  *ticks = high * ticksPerSecond + fractionTicks;
  return true;
}

static bool mysqlToTicks(const SMySqlCivilTime* civil, int32_t precision, timezone_t zone, int64_t* ticks) {
  return mysqlToTicksExact(civil, precision, zone, false, 0, ticks);
}

static bool mysqlOffsetAtTicks(int64_t ticks, int32_t precision, const SMySqlCivilTime* civil, int32_t* offset) {
  int64_t ticksPerSecond = TICK_PER_SECOND[precision];
  int64_t seconds = ticks / ticksPerSecond;
  if (ticks % ticksPerSecond < 0) --seconds;
  int64_t wallSeconds = 0;
  if (!mysqlWallSeconds(civil, &wallSeconds)) return false;
  int64_t delta = wallSeconds - seconds;
  if (delta < INT32_MIN || delta > INT32_MAX) return false;
  *offset = (int32_t)delta;
  return true;
}

// Parses date-time text. Text with an explicit 'Z' or numeric offset suffix is located as an absolute instant and then
// converted to the calendar fields of the connection time zone 'zone'.
static bool mysqlParseCivilText(const char* text, int32_t length, bool allowTimeOnly, timezone_t zone,
                                SMySqlCivilTime* civil, SMySqlOffsetInstant* offsetInstant) {
  EMySqlTimeParseResult status = tMysqlParseCivil(text, length, allowTimeOnly, civil);
  if (status == MYSQL_TIME_PARSE_OK) return true;
  if (status == MYSQL_TIME_PARSE_INVALID_COMPLETE_DATE || length < 11) return false;
  int32_t offsetPos = text[length - 1] == 'Z' || text[length - 1] == 'z' ? length - 1 : -1;
  if (offsetPos < 0) {
    for (int32_t i = length - 1; i >= 10 && i >= length - 7; --i) {
      if (text[i] == '+' || text[i] == '-') {
        offsetPos = i;
        break;
      }
    }
  }
  if (offsetPos < 0) return false;
  if (tMysqlParseCivil(text, offsetPos, false, civil) != MYSQL_TIME_PARSE_OK) return false;
  int32_t offsetLen = length - offsetPos;
  bool    utc = text[offsetPos] == 'Z' || text[offsetPos] == 'z';
  if ((utc ? offsetLen != 1 : (offsetLen != 3 && offsetLen != 5 && offsetLen != 6)) ||
      memchr(text + offsetPos, '\0', (size_t)offsetLen) != NULL) return false;
  char zoneText[7];
  memcpy(zoneText, text + offsetPos, (size_t)offsetLen);
  zoneText[offsetLen] = '\0';
  int64_t offset = 0;
  int64_t seconds = 0;
  if (offsetOfTimezone(zoneText, &offset) != TSDB_CODE_SUCCESS || !mysqlWallSeconds(civil, &seconds)) {
    return false;
  }
  // Preserve parsed two-digit years and valid epoch second -1. MySQL's year-zero
  // day numbers are one ahead of the native Gregorian calendar in January/February.
  if (civil->year == 0 && civil->month <= 2) seconds -= 86400;
  int64_t ticks = (seconds + offset) * 1000000 + civil->microsecond;
  if (!mysqlFromTicks(ticks, TSDB_TIME_PRECISION_MICRO, zone, civil)) return false;
  if (offsetInstant != NULL) {
    offsetInstant->parsed = true;
    offsetInstant->ticks = ticks;
  }
  return true;
}

static bool mysqlCivil(const SScalarParam* param, int32_t row, bool allowTimeOnly, SMySqlCivilTime* civil,
                       SMySqlTimeScratch* scratch, int32_t* code, SMySqlOffsetInstant* offsetInstant) {
  if (GET_PARAM_TYPE(param) == TSDB_DATA_TYPE_TIMESTAMP) {
    int64_t ticks = mysqlInteger(param, row);
    return mysqlFromTicks(ticks, param->columnData->info.precision, param->tz, civil);
  }
  const char* text = NULL;
  int32_t     length = 0;
  if (!mysqlInputText(param, row, &text, &length, scratch, code)) return false;
  return mysqlParseCivilText(text, length, allowTimeOnly, param->tz, civil, offsetInstant);
}

static int32_t mysqlWriteText(SScalarParam* output, int32_t row, const char* text, int32_t length,
                              SMySqlTimeScratch* scratch) {
  if (length < 0 || length > MYSQL_TIME_MAX_FORMAT_RESULT_BYTES) return TSDB_CODE_FUNC_FUNTION_PARA_VALUE;
  char  smallData[MYSQL_VAR_CAP];
  char* data = smallData;
  if (length > MYSQL_TIME_MAX_TEXT_BYTES) {
    int32_t code = mysqlGrowBuffer(&scratch->textBuffer, &scratch->textCapacity, length + VARSTR_HEADER_SIZE);
    if (code != TSDB_CODE_SUCCESS) return code;
    data = scratch->textBuffer;
  }
  varDataSetLen(data, length);
  memcpy(varDataVal(data), text, (size_t)length);
  return colDataSetVal(output->columnData, row, data, false);
}

// Parse a MySQL TIME expression for TIMESTAMP(expr1, expr2). Pure time text only;
// tMysqlParseCivil clips durations beyond 838:59:59 the same way MySQL does.
// For NCHAR input, mysqlInputText decodes into scratch->textBuffer and returns a pointer to it;
// the caller must copy/consume the parsed delta before writing anything into that buffer.
static bool mysqlTimestampDelta(const SScalarParam* param, int32_t row, int64_t* deltaUs,
                                SMySqlTimeScratch* scratch, int32_t* code) {
  const char* text = NULL;
  int32_t     length = 0;
  if (!mysqlInputText(param, row, &text, &length, scratch, code)) return false;
  if (length <= 0) return false;
  SMySqlCivilTime time = {0};
  if (tMysqlParseCivil(text, length, true, &time) != MYSQL_TIME_PARSE_OK || time.hasDate) return false;
  int64_t seconds = (int64_t)time.hour * 3600 + (int64_t)time.minute * 60 + time.second;
  int64_t micros = seconds * 1000000LL + time.microsecond;
  *deltaUs = time.negativeTime ? -micros : micros;
  return true;
}

// Add microsecond delta to a wall-clock datetime without Unix epoch or timezone conversion.
// The result must fit the MySQL DATETIME range 1000-01-01 .. 9999-12-31 23:59:59.999999.
static bool mysqlTimestampResult(const SMySqlCivilTime* expr1, int64_t deltaUs, SMySqlCivilTime* result) {
  if (!expr1->hasDate || expr1->year < 1000 || expr1->year > 9999 || expr1->month < 1 ||
      expr1->month > 12 || expr1->day < 1 || expr1->hour < 0 || expr1->hour >= 24 ||
      expr1->minute < 0 || expr1->minute >= 60 || expr1->second < 0 || expr1->second >= 60 ||
      expr1->microsecond < 0 || expr1->microsecond >= 1000000) {
    return false;
  }
  int64_t dayNumber = tMysqlDayNumber(expr1->year, expr1->month, expr1->day);
  if (dayNumber < 0) return false;
  const int64_t usPerDay = 86400LL * 1000000LL;
  // MySQL TIME is capped at 838:59:59.999999 (< 35 days); bound deltaUs explicitly so this helper
  // cannot silently overflow int64_t even if the upstream parser later relaxes that cap.
  const int64_t maxDeltaUs = 40LL * usPerDay;
  if (deltaUs > maxDeltaUs || deltaUs < -maxDeltaUs) return false;
  int64_t       dayUs = ((int64_t)expr1->hour * 3600 + expr1->minute * 60 + expr1->second) * 1000000LL +
                        expr1->microsecond;
  int64_t total = dayUs + deltaUs;
  int64_t carry = total / usPerDay;
  int64_t rem = total % usPerDay;
  if (rem < 0) {
    rem += usPerDay;
    --carry;
  }
  int64_t resultDay = dayNumber + carry;
  if (resultDay < tMysqlDayNumber(1000, 1, 1) || resultDay > tMysqlDayNumber(9999, 12, 31)) return false;
  if (!tMysqlFromDayNumber(resultDay, result)) return false;
  result->hour = (int32_t)(rem / 3600000000LL);
  rem %= 3600000000LL;
  result->minute = (int32_t)(rem / 60000000LL);
  rem %= 60000000LL;
  result->second = (int32_t)(rem / 1000000LL);
  result->microsecond = (int32_t)(rem % 1000000LL);
  result->hasTime = true;
  return true;
}

// Format YYYY-MM-DD HH:MM:SS[.ffffff] with trailing fractional zeros trimmed.
// Uses a local buffer so scratch->textBuffer (which may hold NCHAR expr2 text) is never overwritten.
static int32_t mysqlWriteTimestamp(SScalarParam* output, int32_t row, const SMySqlCivilTime* civil,
                                   SMySqlTimeScratch* scratch) {
  char    buffer[32];
  int32_t length = snprintf(buffer, sizeof(buffer), "%04d-%02d-%02d %02d:%02d:%02d", civil->year, civil->month,
                            civil->day, civil->hour, civil->minute, civil->second);
  // Worst case adds '.' plus 6 fractional digits; reject any truncation or encoding error before indexing buffer.
  if (length < 0 || length + 8 > (int32_t)sizeof(buffer)) return TSDB_CODE_FUNC_FUNTION_PARA_VALUE;
  if (civil->microsecond > 0) {
    char    fraction[8];
    int32_t digits = 6;
    snprintf(fraction, sizeof(fraction), "%06d", civil->microsecond);
    while (digits > 0 && fraction[digits - 1] == '0') --digits;
    buffer[length++] = '.';
    memcpy(buffer + length, fraction, (size_t)digits);
    length += digits;
  }
  return mysqlWriteText(output, row, buffer, length, scratch);
}

static int32_t mysqlWriteFormat(SScalarParam* output, int32_t row, const SMySqlCivilTime* civil, const char* format,
                                int32_t length, SMySqlTimeScratch* scratch) {
  if (length < 0 || length > MYSQL_TIME_MAX_TEXT_BYTES) return TSDB_CODE_FUNC_FUNTION_PARA_VALUE;
  if (length == 0) {
    colDataSetNULL(output->columnData, row);
    return TSDB_CODE_SUCCESS;
  }
  int32_t capacity = (length / 2) * 11 + length % 2 + 1;
  char    smallResult[MYSQL_TEXT_CAP];
  char*   result = smallResult;
  if (capacity > MYSQL_TEXT_CAP) {
    int32_t code = mysqlGrowBuffer(&scratch->formatBuffer, &scratch->formatCapacity, capacity);
    if (code != TSDB_CODE_SUCCESS) return code;
    result = scratch->formatBuffer;
  }
  int32_t size = tMysqlFormatCivil(civil, format, length, result, capacity);
  if (size == MYSQL_TIME_FORMAT_NULL) {
    colDataSetNULL(output->columnData, row);
    return TSDB_CODE_SUCCESS;
  }
  return size < 0 ? TSDB_CODE_FUNC_FUNTION_PARA_VALUE : mysqlWriteText(output, row, result, size, scratch);
}

static int32_t mysqlWriteTimeFormat(SScalarParam* output, int32_t row, const SMySqlCivilTime* civil,
                                    const char* format, int32_t length, SMySqlTimeScratch* scratch) {
  if (length < 0 || length > MYSQL_TIME_MAX_TEXT_BYTES) return TSDB_CODE_FUNC_FUNTION_PARA_VALUE;
  if (length == 0) {
    colDataSetNULL(output->columnData, row);
    return TSDB_CODE_SUCCESS;
  }
  int32_t capacity = (length / 2) * 11 + length % 2 + 2;
  char    smallResult[MYSQL_TEXT_CAP];
  char*   result = smallResult;
  if (capacity > MYSQL_TEXT_CAP) {
    int32_t code = mysqlGrowBuffer(&scratch->formatBuffer, &scratch->formatCapacity, capacity);
    if (code != TSDB_CODE_SUCCESS) return code;
    result = scratch->formatBuffer;
  }
  int32_t size = tMysqlFormatTimeCivil(civil, format, length, result, capacity);
  if (size == MYSQL_TIME_FORMAT_NULL) {
    colDataSetNULL(output->columnData, row);
    return TSDB_CODE_SUCCESS;
  }
  return size < 0 ? TSDB_CODE_FUNC_FUNTION_PARA_VALUE : mysqlWriteText(output, row, result, size, scratch);
}

static bool mysqlUnixFloatSeconds(double value, int64_t* microseconds) {
  if (!isfinite(value) || value < 0 || value >= 32536771200.0) return false;
  // Values this small round to zero; avoid the decimal parser's scale limit.
  if (value < 0.0000001) {
    *microseconds = 0;
    return true;
  }
  char    text[64];
  int32_t length = 0;
  // Keep a round-trip decimal without first rounding the binary value to six
  // places. Prefer fewer significant digits to avoid exposing binary noise.
  for (int32_t digits = DBL_DIG; digits <= DBL_DIG + 2; ++digits) {
    length = snprintf(text, sizeof(text), "%.*g", digits, value);
    if (taosStr2Double(text, NULL) == value) break;
  }
  Decimal128 rounded;
  if (decimal128FromStr(text, length, 17, 6, &rounded) != TSDB_CODE_SUCCESS) return false;
  *microseconds = (int64_t)DECIMAL128_LOW_WORD(&rounded);
  return *microseconds <= 32536771199999999LL;
}

static bool mysqlUnixSeconds(const SScalarParam* param, int32_t row, int64_t* microseconds, int32_t* fractionDigits,
                             bool* secondCarry) {
  *secondCarry = false;
  int8_t type = GET_PARAM_TYPE(param);
  if (IS_INTEGER_TYPE(type)) {
    int64_t seconds = mysqlInteger(param, row);
    if (seconds < 0 || seconds > 32536771199LL) return false;
    *microseconds = seconds * 1000000;
    *fractionDigits = 0;
    return true;
  }
  char  text[128] = {0};
  char* data = colDataGetData(param->columnData, mysqlRow(param, row));
  if (IS_DECIMAL_TYPE(type)) {
    int32_t code = decimalToStr((DecimalType*)data, type, param->columnData->info.precision,
                                param->columnData->info.scale, text, sizeof(text));
    if (code != TSDB_CODE_SUCCESS) return false;
    *fractionDigits = param->columnData->info.scale < 6 ? param->columnData->info.scale : 6;
  } else {
    double value = 0;
    GET_TYPED_DATA(value, double, type, data, typeGetTypeModFromColInfo(&param->columnData->info));
    *fractionDigits = 6;
    if (!mysqlUnixFloatSeconds(value, microseconds)) return false;
    *secondCarry = *microseconds / 1000000 > (int64_t)value;
    return true;
  }
  const char* cursor = text;
  if (*cursor == '+') ++cursor;
  if (*cursor < '0' || *cursor > '9') return false;
  int64_t seconds = 0;
  while (*cursor >= '0' && *cursor <= '9') {
    if (seconds > 32536771199LL / 10) return false;
    seconds = seconds * 10 + *cursor++ - '0';
    if (seconds > 32536771199LL) return false;
  }
  int64_t fraction = 0;
  int32_t digits = 0;
  bool    roundUp = false;
  if (*cursor == '.') {
    ++cursor;
    while (*cursor >= '0' && *cursor <= '9') {
      if (digits < 6)
        fraction = fraction * 10 + *cursor - '0';
      else if (digits == 6)
        roundUp = *cursor >= '5';
      ++digits;
      ++cursor;
    }
  }
  if (*cursor != '\0') return false;
  while (digits++ < 6) fraction *= 10;
  *microseconds = seconds * 1000000 + fraction + (roundUp ? 1 : 0);
  if (*microseconds > 32536771199999999LL) return false;
  *secondCarry = fraction == 999999 && roundUp;
  return true;
}

static bool mysqlCarryCivilSecond(SMySqlCivilTime* civil) {
  if (++civil->second < 60) return true;
  civil->second = 0;
  if (++civil->minute < 60) return true;
  civil->minute = 0;
  if (++civil->hour < 24) return true;
  civil->hour = 0;
  SMySqlCivilTime nextDay = {0};
  int64_t day = tMysqlDayNumber(civil->year, civil->month, civil->day);
  if (day < 0 || !tMysqlFromDayNumber(day + 1, &nextDay)) return false;
  civil->year = nextDay.year;
  civil->month = nextDay.month;
  civil->day = nextDay.day;
  return true;
}

// EXTRACT units that read only the date part of the operand; the others need a time part.
static bool mysqlUnitIsDate(EMySqlTimeUnit unit) {
  return (unit >= MYSQL_UNIT_DAY && unit <= MYSQL_UNIT_YEAR) || unit == MYSQL_UNIT_YEAR_MONTH;
}

static bool mysqlUnitValue(EMySqlTimeUnit unit, const SMySqlCivilTime* civil, int64_t* value) {
  int64_t day = civil->day;
  int64_t hour = civil->hour;
  int64_t minute = civil->minute;
  int64_t second = civil->second;
  int64_t micro = civil->microsecond;
  switch (unit) {
    case MYSQL_UNIT_YEAR:
      *value = civil->year;
      break;
    case MYSQL_UNIT_QUARTER:
      *value = (civil->month + 2) / 3;
      break;
    case MYSQL_UNIT_MONTH:
      *value = civil->month;
      break;
    case MYSQL_UNIT_DAY:
      *value = day;
      break;
    case MYSQL_UNIT_HOUR:
      *value = hour;
      break;
    case MYSQL_UNIT_MINUTE:
      *value = minute;
      break;
    case MYSQL_UNIT_SECOND:
      *value = second;
      break;
    case MYSQL_UNIT_MICROSECOND:
      *value = micro;
      break;
    case MYSQL_UNIT_YEAR_MONTH:
      *value = civil->year * 100 + civil->month;
      break;
    case MYSQL_UNIT_DAY_HOUR:
      *value = day * 100 + hour;
      break;
    case MYSQL_UNIT_DAY_MINUTE:
      *value = (day * 100 + hour) * 100 + minute;
      break;
    case MYSQL_UNIT_DAY_SECOND:
      *value = ((day * 100 + hour) * 100 + minute) * 100 + second;
      break;
    case MYSQL_UNIT_DAY_MICROSECOND:
      *value = (((day * 100 + hour) * 100 + minute) * 100 + second) * 1000000 + micro;
      break;
    case MYSQL_UNIT_HOUR_MINUTE:
      *value = hour * 100 + minute;
      break;
    case MYSQL_UNIT_HOUR_SECOND:
      *value = (hour * 100 + minute) * 100 + second;
      break;
    case MYSQL_UNIT_HOUR_MICROSECOND:
      *value = ((hour * 100 + minute) * 100 + second) * 1000000 + micro;
      break;
    case MYSQL_UNIT_MINUTE_SECOND:
      *value = minute * 100 + second;
      break;
    case MYSQL_UNIT_MINUTE_MICROSECOND:
      *value = (minute * 100 + second) * 1000000 + micro;
      break;
    case MYSQL_UNIT_SECOND_MICROSECOND:
      *value = second * 1000000 + micro;
      break;
    case MYSQL_UNIT_WEEK: {
      int32_t year = 0;
      int32_t week = 0;
      // Keep the all-zero date NULL, but allow nonzero dates with a zero month/day.
      if (civil->year == 0 && civil->month == 0 && civil->day == 0) return false;
      if (!tMysqlWeekYearAndNumber(civil, 0, &year, &week)) return false;
      *value = week;
      break;
    }
    default:
      return false;
  }
  if (civil->negativeTime) *value = -*value;
  return true;
}

static int32_t mysqlWriteDecimal(SScalarParam* output, int32_t row, int64_t microseconds) {
  Decimal128 value;
  // The caller bounds nonnegative microseconds; they are the DECIMAL(17,6) coefficient.
  makeDecimal128(&value, 0, (uint64_t)microseconds);
  return colDataSetVal(output->columnData, row, (char*)&value, false);
}

static int32_t mysqlWriteUnixTimestamp(SScalarParam* output, int32_t row, int64_t microseconds) {
  if (microseconds < 0 || microseconds > 32536771199999999LL) {
    colDataSetNULL(output->columnData, row);
    return TSDB_CODE_SUCCESS;
  }
  if (GET_PARAM_TYPE(output) == TSDB_DATA_TYPE_DECIMAL) return mysqlWriteDecimal(output, row, microseconds);
  int64_t seconds = microseconds / 1000000;
  return colDataSetVal(output->columnData, row, (char*)&seconds, false);
}

// EMySqlTimeUnit and the unit word table are in tmysqltime.h; the enum order indexes the tables below.
static const int64_t kMysqlUnitMicros[] = {1LL, 1000000LL, 60000000LL, 3600000000LL, 86400000000LL, 604800000000LL};
static const int32_t kMysqlUnitMonths[] = {1, 3, 12};  // MONTH, QUARTER, YEAR

#define MYSQL_MICROS_PER_DAY    86400000000LL
#define MYSQL_TIME_MAX_MICROS   ((838LL * 3600 + 59 * 60 + 59) * 1000000LL)  // 838:59:59

// Round half away from zero (MySQL), unlike rint() which rounds ties to even.
// Halves round away from zero. MySQL 9.7.4 does this for DECIMAL; it rounds FLOAT/DOUBLE halves to even, but a plain
// literal such as 2.5 is DOUBLE in TDengine and DECIMAL in MySQL, so away-from-zero keeps literals identical.
static bool mysqlRoundInteger(double value, int64_t* result) {
  if (!isfinite(value)) return false;
  double rounded = round(value);
  if (rounded >= 9223372036854775808.0 || rounded < -9223372036854775808.0) return false;
  *result = (int64_t)rounded;
  return true;
}

// Reads a numeric column cell as an integer. Floating point and DECIMAL values are rounded.
static bool mysqlNumericInteger(const SScalarParam* param, int32_t row, int64_t* result) {
  int8_t type = GET_PARAM_TYPE(param);
  char*  data = colDataGetData(param->columnData, mysqlRow(param, row));
  if (type == TSDB_DATA_TYPE_UBIGINT) {
    uint64_t unsignedValue = *(uint64_t*)data;
    if (unsignedValue > (uint64_t)INT64_MAX) return false;
    *result = (int64_t)unsignedValue;
    return true;
  }
  if (IS_DECIMAL_TYPE(type)) {
    // Round from the exact fixed-point digits, half away from zero, without converting to DOUBLE.
    // DECIMAL max precision is 38; text length = precision + sign + decimal point + NUL <= 41.
    // Fixed size with margin; avoids a VLA sized from an unvalidated runtime field.
    char    text[48] = {0};
    int32_t code = decimalToStr((DecimalType*)data, type, param->columnData->info.precision,
                                param->columnData->info.scale, text, sizeof(text));
    if (code != TSDB_CODE_SUCCESS) return false;
    const char* p = text;
    bool        negative = false;
    if (*p == '-') {
      negative = true;
      ++p;
    }
    uint64_t magnitude = 0;
    for (; *p >= '0' && *p <= '9'; ++p) {
      uint64_t digit = (uint64_t)(*p - '0');
      if (magnitude > (UINT64_MAX - digit) / 10) return false;
      magnitude = magnitude * 10 + digit;
    }
    if (*p == '.' && p[1] >= '5' && p[1] <= '9') {
      if (magnitude == UINT64_MAX) return false;
      ++magnitude;
    }
    if (negative) {
      if (magnitude > (uint64_t)INT64_MAX + 1) return false;
      *result = (int64_t)(0 - magnitude);
    } else {
      if (magnitude > (uint64_t)INT64_MAX) return false;
      *result = (int64_t)magnitude;
    }
    return true;
  }
  if (type == TSDB_DATA_TYPE_FLOAT || type == TSDB_DATA_TYPE_DOUBLE) {
    double numeric = 0;
    GET_TYPED_DATA(numeric, double, type, data, typeGetTypeModFromColInfo(&param->columnData->info));
    return mysqlRoundInteger(numeric, result);
  }
  *result = mysqlInteger(param, row);
  return true;
}

static bool mysqlAddChecked(int64_t a, int64_t b, int64_t* result) {
  if ((b > 0 && a > INT64_MAX - b) || (b < 0 && a < INT64_MIN - b)) return false;
  *result = a + b;
  return true;
}

static bool mysqlMulChecked(int64_t a, int64_t b, int64_t* result) {
  if (a == 0 || b == 0) {
    *result = 0;
    return true;
  }
  if ((a == -1 && b == INT64_MIN) || (b == -1 && a == INT64_MIN)) return false;
  if (a > 0) {
    if (b > 0 ? a > INT64_MAX / b : b < INT64_MIN / a) return false;
  } else {
    if (b > 0 ? a < INT64_MIN / b : b < INT64_MAX / a) return false;
  }
  *result = a * b;
  return true;
}

static int64_t mysqlFloorDiv(int64_t a, int64_t b) {
  int64_t q = a / b;
  return (a % b != 0 && ((a < 0) != (b < 0))) ? q - 1 : q;
}

static int64_t mysqlFloorMod(int64_t a, int64_t b) { return a - mysqlFloorDiv(a, b) * b; }

// Calendar fields to microseconds since MySQL day number 0. Year <= 9999 keeps every product far below INT64_MAX.
static bool mysqlAbsMicros(const SMySqlCivilTime* civil, int64_t* micros) {
  int64_t day = tMysqlDayNumber(civil->year, civil->month, civil->day);
  if (day < 0) return false;
  int64_t seconds = day * 86400 + (int64_t)civil->hour * 3600 + civil->minute * 60 + civil->second;
  *micros = seconds * 1000000 + civil->microsecond;
  return true;
}

static bool mysqlFromAbsMicros(int64_t micros, SMySqlCivilTime* civil) {
  int64_t day = mysqlFloorDiv(micros, MYSQL_MICROS_PER_DAY);
  int64_t rest = mysqlFloorMod(micros, MYSQL_MICROS_PER_DAY);
  SMySqlCivilTime date = {0};
  if (day < 1 || !tMysqlFromDayNumber(day, &date) || date.year < 0 || date.year > 9999) return false;
  int64_t seconds = rest / 1000000;
  *civil = (SMySqlCivilTime){.year = date.year,
                             .month = date.month,
                             .day = date.day,
                             .hour = (int32_t)(seconds / 3600),
                             .minute = (int32_t)(seconds % 3600 / 60),
                             .second = (int32_t)(seconds % 60),
                             .microsecond = (int32_t)(rest % 1000000),
                             .hasDate = true,
                             .hasTime = true};
  return true;
}

static int32_t mysqlDaysInMonth(int32_t year, int32_t month) {
  static const int32_t days[] = {31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31};
  // MySQL treats year 0 as a non-leap year.
  bool leap = year != 0 && year % 4 == 0 && (year % 100 != 0 || year % 400 == 0);
  return month == 2 && leap ? 29 : days[month - 1];
}

// Moves by whole months and clamps the day to the target month's last day.
static bool mysqlMonthShift(const SMySqlCivilTime* civil, int64_t deltaMonths, SMySqlCivilTime* result) {
  int64_t total = 0;
  if (!mysqlAddChecked((int64_t)civil->year * 12 + civil->month - 1, deltaMonths, &total)) return false;
  int64_t year = mysqlFloorDiv(total, 12);
  if (year < 0 || year > 9999) return false;
  *result = *civil;
  result->year = (int32_t)year;
  result->month = (int32_t)mysqlFloorMod(total, 12) + 1;
  int32_t lastDay = mysqlDaysInMonth(result->year, result->month);
  if (result->day > lastDay) result->day = lastDay;
  return true;
}

// Local-time text. withTime=false prints the date only. A nonzero microsecond appends '.ffffff'.
static int32_t mysqlFormatLocal(const SMySqlCivilTime* civil, bool withTime, char* buffer, int32_t capacity) {
  int32_t length = snprintf(buffer, (size_t)capacity, "%04d-%02d-%02d", civil->year, civil->month, civil->day);
  if (!withTime || length < 0 || length >= capacity) return length;
  int32_t written = snprintf(buffer + length, (size_t)(capacity - length), " %02d:%02d:%02d", civil->hour, civil->minute,
                             civil->second);
  if (written < 0 || written >= capacity - length) return -1;
  length += written;
  if (civil->microsecond != 0) {
    written = snprintf(buffer + length, (size_t)(capacity - length), ".%06d", civil->microsecond);
    if (written < 0 || written >= capacity - length) return -1;
    length += written;
  }
  return length;
}

// '[-]HH:MM:SS[.ffffff]', at least two hour digits.
static int32_t mysqlFormatTimeValue(int64_t micros, char* buffer, int32_t capacity) {
  bool negative = micros < 0;
  if (negative) micros = -micros;
  int64_t seconds = micros / 1000000;
  int32_t length = snprintf(buffer, (size_t)capacity, "%s%02d:%02d:%02d", negative ? "-" : "",
                            (int32_t)(seconds / 3600), (int32_t)(seconds % 3600 / 60), (int32_t)(seconds % 60));
  if (length < 0 || length >= capacity) return -1;
  if (micros % 1000000 != 0) {
    int32_t written = snprintf(buffer + length, (size_t)(capacity - length), ".%06d", (int32_t)(micros % 1000000));
    if (written < 0 || written >= capacity - length) return -1;
    length += written;
  }
  return length;
}

// MySQL number_to_datetime: reads an integer as YYMMDD, YYYYMMDD, YYMMDDhhmmss or YYYYMMDDhhmmss. Two-digit years use the
// 70..99 -> 19xx, 00..69 -> 20xx split. Numbers in the gaps between the forms are invalid, and so is the window
// 691231235960..700101000000. Zero month and day are accepted here; the field ranges are the loose month <= 12, day <= 31.
#define MYSQL_DATETIME_NUMBER_MIN 10000000000ULL
static bool mysqlNumberToDateTime(uint64_t nr, SMySqlCivilTime* civil) {
  if (nr == 0 || nr >= 10000101000000ULL) {
    if (nr > 99991231235959ULL) return false;
  } else if (nr < 101) {
    return false;
  } else if (nr <= 691231ULL) {
    nr = (nr + 20000000ULL) * 1000000ULL;
  } else if (nr < 700101ULL) {
    return false;
  } else if (nr <= 991231ULL) {
    nr = (nr + 19000000ULL) * 1000000ULL;
  } else if (nr < 10000101ULL) {
    return false;
  } else if (nr <= 99991231ULL) {
    nr *= 1000000ULL;
  } else if (nr < 101000000ULL) {
    return false;
  } else if (nr <= 691231235959ULL) {
    nr += 20000000000000ULL;
  } else if (nr < 700101000000ULL) {
    return false;
  } else if (nr <= 991231235959ULL) {
    nr += 19000000000000ULL;
  }  // anything else is already YYYYMMDDhhmmss, including the 13 digit numbers that read as year 100..999
  uint64_t date = nr / 1000000;
  uint64_t time = nr % 1000000;
  *civil = (SMySqlCivilTime){.year = (int32_t)(date / 10000),
                             .month = (int32_t)(date / 100 % 100),
                             .day = (int32_t)(date % 100),
                             .hour = (int32_t)(time / 10000),
                             .minute = (int32_t)(time / 100 % 100),
                             .second = (int32_t)(time % 100),
                             .hasDate = true,
                             .hasTime = true};
  return civil->month <= 12 && civil->day <= 31 && civil->hour <= 23 && civil->minute <= 59 && civil->second <= 59;
}

// MySQL reads a number as [-]HHMMSS[.ffffff]: 10000 is 01:00:00 and 3600 is 00:36:00. Minutes or seconds >= 60 make
// the value invalid (NULL). Above 838:59:59 a text operand clips to 838:59:59, while a numeric operand is invalid
// (MySQL 9.7.4: ADDTIME('10:00:00', 8390000) is NULL but ADDTIME('10:00:00', '8390000') is 838:59:59).
// 'fracMicros' may be 1000000 after rounding, which carries into the total instead of the seconds field
// (59.9999995 is one minute).
static bool mysqlHhmmssMicros(uint64_t intPart, int32_t fracMicros, bool negative, bool clip, int64_t* micros) {
  uint64_t seconds = intPart % 100;
  uint64_t minutes = intPart / 100 % 100;
  uint64_t hours = intPart / 10000;
  if (seconds >= 60 || minutes >= 60) return false;
  int64_t total = MYSQL_TIME_MAX_MICROS;
  if (hours <= 838) {
    total = ((int64_t)hours * 3600 + (int64_t)minutes * 60 + (int64_t)seconds) * 1000000 + fracMicros;
    if (total > MYSQL_TIME_MAX_MICROS) {
      if (!clip) return false;
      total = MYSQL_TIME_MAX_MICROS;
    }
  } else if (!clip) {
    return false;
  }
  *micros = negative ? -total : total;
  return true;
}

// Reads unsigned decimal text "digits[.digits]": whole part saturating at UINT64_MAX, fraction rounded half up to
// microseconds. A rounded fraction may reach 1000000; callers add it to the total microseconds.
static void mysqlParseNumberText(const char* p, uint64_t* intPart, int32_t* fracMicros) {
  *intPart = 0;
  *fracMicros = 0;
  for (; *p >= '0' && *p <= '9'; ++p) {
    uint64_t digit = (uint64_t)(*p - '0');
    if (*intPart > (UINT64_MAX - digit) / 10) {
      *intPart = UINT64_MAX;
    } else {
      *intPart = *intPart * 10 + digit;
    }
  }
  if (*p == '.') {
    int32_t scale = 100000;
    for (++p; *p >= '0' && *p <= '9'; ++p) {
      if (scale > 0) {
        *fracMicros += (*p - '0') * scale;
      } else if (scale == 0 && *p >= '5') {
        ++*fracMicros;
      }
      scale = scale > 0 ? scale / 10 : -1;
    }
  }
}

// Whole part and microseconds of a number. DECIMAL is read from its exact digits. FLOAT and DOUBLE use the shortest
// decimal text that round-trips, so 20240101120000.4 keeps its decimal fraction and .125 stays exact (MySQL reads
// such literals as an exact DECIMAL).
static bool mysqlNumberParts(const SScalarParam* param, int32_t row, uint64_t* intPart, int32_t* fracMicros,
                             bool* negative) {
  int8_t type = GET_PARAM_TYPE(param);
  char*  data = colDataGetData(param->columnData, mysqlRow(param, row));
  *intPart = 0;
  *fracMicros = 0;
  *negative = false;
  if (type == TSDB_DATA_TYPE_UBIGINT) {
    *intPart = *(uint64_t*)data;
  } else if (IS_DECIMAL_TYPE(type)) {
    // Exact fixed-point digits, no binary conversion.
    // DECIMAL max precision is 38; text length = precision + sign + decimal point + NUL <= 41.
    // Fixed size with margin; avoids a VLA sized from an unvalidated runtime field.
    char    text[48] = {0};
    int32_t code = decimalToStr((DecimalType*)data, type, param->columnData->info.precision,
                                param->columnData->info.scale, text, sizeof(text));
    if (code != TSDB_CODE_SUCCESS) return false;
    const char* p = text;
    if (*p == '-') {
      *negative = true;
      ++p;
    }
    mysqlParseNumberText(p, intPart, fracMicros);
  } else if (type == TSDB_DATA_TYPE_FLOAT || type == TSDB_DATA_TYPE_DOUBLE) {
    double numeric = 0;
    GET_TYPED_DATA(numeric, double, type, data, typeGetTypeModFromColInfo(&param->columnData->info));
    if (!isfinite(numeric)) return false;
    *negative = numeric < 0;
    numeric = fabs(numeric);
    if (numeric >= 18446744073709551615.0) {
      *intPart = UINT64_MAX;
      return true;
    }
    // Shortest decimal text that round-trips the double: a literal such as 20240101120000.4 keeps its decimal fraction,
    // and an exactly representable fraction such as .125 is kept in full.
    char digits[48];
    for (int32_t n = DBL_DIG; n <= DBL_DIG + 2; ++n) {
      snprintf(digits, sizeof(digits), "%.*g", n, numeric);
      if (taosStr2Double(digits, NULL) == numeric) break;
    }
    if (strchr(digits, 'e') == NULL) {
      mysqlParseNumberText(digits, intPart, fracMicros);
    } else {
      double whole = floor(numeric);
      *intPart = (uint64_t)whole;
      *fracMicros = (int32_t)llround((numeric - whole) * 1000000.0);
    }
  } else {
    int64_t value = mysqlInteger(param, row);
    *negative = value < 0;
    *intPart = *negative ? (uint64_t)0 - (uint64_t)value : (uint64_t)value;
  }
  return true;
}

// Number as the second operand: a value up to 838:59:59 is HHMMSS, a value of at least 10^10 is a date-time number whose
// time part is used (ADDTIME('10:00:00', 20240101120000) is 22:00:00), anything in between is invalid.
static bool mysqlTimeOperandNumber(const SScalarParam* param, int32_t row, int64_t* micros) {
  uint64_t intPart = 0;
  int32_t  fracMicros = 0;
  bool     negative = false;
  if (!mysqlNumberParts(param, row, &intPart, &fracMicros, &negative)) return false;
  if (intPart >= MYSQL_DATETIME_NUMBER_MIN) {
    SMySqlCivilTime civil = {0};
    if (negative || !mysqlNumberToDateTime(intPart, &civil)) return false;
    *micros = ((int64_t)civil.hour * 3600 + (int64_t)civil.minute * 60 + civil.second) * 1000000 + fracMicros;
    return true;
  }
  return mysqlHhmmssMicros(intPart, fracMicros, negative, false, micros);
}

// MySQL 9.7.4 accepts a bare trailing dot after 11 digits; no fractional digits are required.
// A run of 12 or more digits (or 11 digits followed by a dot) is read as a date-time number and only its
// time part is used: two-digit year for 11..13 digits, four-digit year from 14 digits, then month, day, hour, minute and
// second in pairs. Digits beyond the fields are ignored together with any fraction. The fields only need to be in range
// (month <= 12, day <= 31), so zero month and day are fine. MySQL 9.7.4: '20240101120000' and '240101120000' are 12:00:00.
static bool mysqlDigitsDateTimeMicros(const char* digits, int32_t count, int32_t fracMicros, int64_t* micros) {
  int32_t pos = count >= 14 ? 4 : 2;
  int32_t field[5] = {0};  // month, day, hour, minute, second
  for (int32_t k = 0; k < 5; ++k) {
    for (int32_t n = 0; n < 2 && pos < count; ++n) field[k] = field[k] * 10 + (digits[pos++] - '0');
  }
  if (field[0] > 12 || field[1] > 31 || field[2] > 23 || field[3] > 59 || field[4] > 59) return false;
  bool keepFraction = count == 11 || count == 12 || count == 14;
  *micros = ((int64_t)field[2] * 3600 + (int64_t)field[3] * 60 + field[4]) * 1000000 + (keepFraction ? fracMicros : 0);
  return true;
}

// Text operand: a plain number is read like a numeric HHMMSS value; otherwise a full TIME or date-time text (date part
// ignored); otherwise 'H:M' / 'HH:MM' meaning H:M:00. A date-only text is invalid. Date-time text follows the general
// rules, so an explicit 'Z' or numeric offset suffix is converted to the calendar fields of the connection time zone
// before the time part is taken (ADDTIME('10:00:00', '2024-01-01T12:00:00Z') is 20:00:00 at UTC+08:00).
static bool mysqlTimeOperandText(const char* text, int32_t length, timezone_t zone, int64_t* micros) {
  int32_t i = 0;
  bool    negative = false;
  while (i < length && (text[i] == ' ' || text[i] == '\t')) ++i;
  if (i < length && text[i] == '-') negative = text[i++] == '-';
  int32_t digitsStart = i;
  while (i < length && text[i] >= '0' && text[i] <= '9') ++i;
  int32_t intDigits = i - digitsStart;
  int32_t wholeDigits = intDigits;
  bool    hasDot = false;
  int32_t fracMicros = 0;
  // MySQL also reads '.5' / '-.5' as fractional seconds.
  if (i < length && text[i] == '.' && (intDigits > 0 || (i + 1 < length && text[i + 1] >= '0' && text[i + 1] <= '9'))) {
    ++intDigits;
    hasDot = true;
    int32_t scale = 100000;
    for (++i; i < length && text[i] >= '0' && text[i] <= '9'; ++i) {
      if (scale > 0) {
        fracMicros += (text[i] - '0') * scale;
      } else if (scale == 0 && text[i] >= '5') {
        ++fracMicros;  // round half up on the seventh digit, like MySQL
      }
      scale = scale > 0 ? scale / 10 : -1;
    }
  }
  if (intDigits > 0 && i == length) {
    if (wholeDigits >= 12 || (wholeDigits == 11 && hasDot)) {
      return !negative && mysqlDigitsDateTimeMicros(text + digitsStart, wholeDigits, fracMicros, micros);
    }
    // The integer part is read into an unsigned 32 bit value: '4300000000' is invalid while '4200000000' clips.
    uint32_t intPart = 0;
    for (int32_t k = 0; k < wholeDigits; ++k) {
      uint32_t digit = (uint32_t)(text[digitsStart + k] - '0');
      if (intPart > (UINT32_MAX - digit) / 10) return false;
      intPart = intPart * 10 + digit;
    }
    return mysqlHhmmssMicros(intPart, fracMicros, negative, true, micros);
  }

  SMySqlCivilTime civil = {0};
  if (mysqlParseCivilText(text, length, true, zone, &civil, NULL)) {
    if (civil.hasDate && !civil.hasTime) return false;
    int64_t total = ((int64_t)civil.hour * 3600 + civil.minute * 60 + civil.second) * 1000000 + civil.microsecond;
    if (total > MYSQL_TIME_MAX_MICROS) total = MYSQL_TIME_MAX_MICROS;
    *micros = civil.negativeTime ? -total : total;
    return true;
  }

  // 'H:M' abbreviation.
  i = 0;
  negative = false;
  if (i < length && (text[i] == '-' || text[i] == '+')) negative = text[i++] == '-';
  int64_t hours = 0;
  int64_t minutes = 0;
  int32_t hourDigits = 0;
  int32_t minuteDigits = 0;
  for (; i < length && text[i] >= '0' && text[i] <= '9' && hourDigits < 6; ++i, ++hourDigits) {
    hours = hours * 10 + (text[i] - '0');
  }
  if (hourDigits == 0 || i >= length || text[i] != ':') return false;
  for (++i; i < length && text[i] >= '0' && text[i] <= '9' && minuteDigits < 3; ++i, ++minuteDigits) {
    minutes = minutes * 10 + (text[i] - '0');
  }
  if (minuteDigits == 0 || i != length || minutes >= 60) return false;
  int64_t total = hours > 838 ? MYSQL_TIME_MAX_MICROS : (hours * 3600 + minutes * 60) * 1000000;
  if (total > MYSQL_TIME_MAX_MICROS) total = MYSQL_TIME_MAX_MICROS;
  *micros = negative ? -total : total;
  return true;
}

// Row handlers: *valid = false means the row result is NULL; the return value is an error code for the statement.
static bool mysqlParseDateTimeOperand(const SScalarParam* param, int32_t row, SMySqlCivilTime* civil,
                                      SMySqlTimeScratch* scratch, int32_t* code) {
  if (!mysqlCivil(param, row, false, civil, scratch, code, NULL)) return false;
  return civil->hasDate && civil->month != 0 && civil->day != 0;
}

static int32_t mysqlTimestampDiffRow(const SScalarParam* input, int32_t row, EMySqlTimeUnit unit,
                                     SScalarParam* output, SMySqlTimeScratch* scratch, bool* valid) {
  int32_t         code = TSDB_CODE_SUCCESS;
  SMySqlCivilTime first = {0};
  SMySqlCivilTime second = {0};
  int64_t         t1 = 0;
  int64_t         t2 = 0;
  *valid = mysqlParseDateTimeOperand(&input[1], row, &first, scratch, &code) &&
           mysqlParseDateTimeOperand(&input[2], row, &second, scratch, &code) && mysqlAbsMicros(&first, &t1) &&
           mysqlAbsMicros(&second, &t2);
  if (!*valid) return code;
  int64_t value = 0;
  if (unit <= MYSQL_UNIT_WEEK) {
    value = (t2 - t1) / kMysqlUnitMicros[unit];
  } else {
    int64_t sign = 1;
    if (t2 < t1) {
      SMySqlCivilTime swap = first;
      first = second;
      second = swap;
      sign = -1;
    }
    int64_t months = ((int64_t)second.year * 12 + second.month) - ((int64_t)first.year * 12 + first.month);
    int64_t dayMicros1 = t1 % MYSQL_MICROS_PER_DAY;
    int64_t dayMicros2 = t2 % MYSQL_MICROS_PER_DAY;
    if (sign < 0) {
      int64_t swapMicros = dayMicros1;
      dayMicros1 = dayMicros2;
      dayMicros2 = swapMicros;
    }
    if (second.day < first.day || (second.day == first.day && dayMicros2 < dayMicros1)) --months;
    value = sign * (months / kMysqlUnitMonths[unit - MYSQL_UNIT_MONTH]);
  }
  return colDataSetVal(output->columnData, row, (char*)&value, false);
}

static int32_t mysqlTimestampAddRow(const SScalarParam* input, int32_t row, EMySqlTimeUnit unit, SScalarParam* output,
                                    SMySqlTimeScratch* scratch, bool* valid) {
  int32_t         code = TSDB_CODE_SUCCESS;
  int64_t         interval = 0;
  SMySqlCivilTime source = {0};
  SMySqlCivilTime result = {0};
  *valid = mysqlNumericInteger(&input[1], row, &interval) &&
           mysqlParseDateTimeOperand(&input[2], row, &source, scratch, &code);
  if (!*valid) return code;
  if (unit >= MYSQL_UNIT_MONTH) {
    int64_t delta = 0;
    *valid = mysqlMulChecked(interval, kMysqlUnitMonths[unit - MYSQL_UNIT_MONTH], &delta) &&
             mysqlMonthShift(&source, delta, &result);
  } else {
    int64_t base = 0;
    int64_t delta = 0;
    int64_t total = 0;
    *valid = mysqlAbsMicros(&source, &base) && mysqlMulChecked(interval, kMysqlUnitMicros[unit], &delta) &&
             mysqlAddChecked(base, delta, &total) && mysqlFromAbsMicros(total, &result);
  }
  if (!*valid) return code;
  // A date-only text with a date unit stays a date; everything else is a date-time.
  bool dateOnly = GET_PARAM_TYPE(&input[2]) != TSDB_DATA_TYPE_TIMESTAMP && !source.hasTime && unit >= MYSQL_UNIT_DAY;
  char text[32];
  int32_t length = mysqlFormatLocal(&result, !dateOnly, text, sizeof(text));
  return mysqlWriteText(output, row, text, length, scratch);
}

// First operand written as a digit run ('120101', '20140101', '20140101121212.5'): MySQL cuts it into year, month, day,
// hour, minute and second (a four digit year for 8 digits and from 14 digits, otherwise two digits), a '.' starts the
// next field (or the fraction after the second). Fields out of range (month > 12, hour > 23, ...) make it a TIME text
// instead, but a zero month or day, or a day the month does not have, is invalid. Digits beyond the fields are ignored.
// Returns 0 when the text is not read this way, 1 when 'civil' is set, -1 when the value is invalid.
static int32_t mysqlDigitsDateTimeFirst(const char* text, int32_t length, SMySqlCivilTime* civil) {
  int32_t i = 0;
  while (i < length && (text[i] == ' ' || text[i] == '\t')) ++i;
  const char* digits = text + i;
  int32_t     count = 0;
  while (i + count < length && digits[count] >= '0' && digits[count] <= '9') ++count;
  if (count < 5) return 0;
  const char* frac = digits + count;
  int32_t     fracCount = 0;
  if (i + count < length) {
    if (*frac != '.') return 0;
    ++frac;
    while (i + count + 1 + fracCount < length && frac[fracCount] >= '0' && frac[fracCount] <= '9') ++fracCount;
    if (fracCount == 0 || i + count + 1 + fracCount != length) return 0;
  }
  int32_t field[6] = {0};  // year, month, day, hour, minute, second
  int32_t yearLen = (count == 8 || count >= 14) ? 4 : 2;
  int32_t pos = 0;
  int32_t next = 0;
  for (; next < 6 && pos < count; ++next) {
    for (int32_t n = 0, width = next == 0 ? yearLen : 2; n < width && pos < count; ++n) {
      field[next] = field[next] * 10 + (digits[pos++] - '0');
    }
  }
  int32_t micros = 0;
  if (pos == count && fracCount > 0) {
    if (next < 6) {
      if (fracCount > 2) return 0;
      for (int32_t n = 0; n < fracCount; ++n) field[next] = field[next] * 10 + (frac[n] - '0');
    } else {
      int32_t scale = 100000;
      for (int32_t n = 0; n < fracCount; ++n) {
        if (scale > 0) {
          micros += (frac[n] - '0') * scale;
        } else if (scale == 0 && frac[n] >= '5') {
          ++micros;
        }
        scale = scale > 0 ? scale / 10 : -1;
      }
    }
  }
  if (field[1] > 12 || field[2] > 31 || field[3] > 23 || field[4] > 59 || field[5] > 59) return 0;
  if (yearLen == 2) field[0] += field[0] < 70 ? 2000 : 1900;
  if (field[1] == 0 || field[2] == 0 || field[2] > mysqlDaysInMonth(field[0], field[1])) return -1;
  *civil = (SMySqlCivilTime){.year = field[0], .month = field[1], .day = field[2], .hour = field[3],
                             .minute = field[4], .second = field[5], .microsecond = micros, .hasDate = true,
                             .hasTime = true};
  return 1;
}

static int32_t mysqlAddTimeRow(const SScalarParam* input, int32_t row, bool subtract, SScalarParam* output,
                               SMySqlTimeScratch* scratch, bool* valid) {
  int32_t code = TSDB_CODE_SUCCESS;
  int64_t delta = 0;
  int8_t  type = GET_PARAM_TYPE(&input[1]);
  if (type == TSDB_DATA_TYPE_VARCHAR || type == TSDB_DATA_TYPE_BINARY || type == TSDB_DATA_TYPE_NCHAR) {
    const char* text = NULL;
    int32_t     length = 0;
    *valid = mysqlInputText(&input[1], row, &text, &length, scratch, &code) &&
             mysqlTimeOperandText(text, length, input[1].tz, &delta);
  } else {
    *valid = mysqlTimeOperandNumber(&input[1], row, &delta);
  }
  if (!*valid) return code;
  if (subtract) delta = -delta;
  SMySqlCivilTime first = {0};
  char            text[32];
  int32_t         length = 0;
  int64_t         firstFraction = 0;  // microseconds of a numeric first operand, added after the date is resolved
  int8_t          firstType = GET_PARAM_TYPE(&input[0]);
  bool            firstNumber = !(firstType == TSDB_DATA_TYPE_VARCHAR || firstType == TSDB_DATA_TYPE_BINARY ||
                                  firstType == TSDB_DATA_TYPE_NCHAR || firstType == TSDB_DATA_TYPE_TIMESTAMP);
  if (firstNumber) {
    // A number up to 838:59:59 is a TIME read as HHMMSS; larger ones are dates: YYYYMMDD (10000101..99991231, time
    // 00:00:00 and no fraction) or a date-time number. Unlike the second operand the date must be a real calendar date.
    uint64_t intPart = 0;
    int32_t  fracMicros = 0;
    bool     negative = false;
    *valid = mysqlNumberParts(&input[0], row, &intPart, &fracMicros, &negative);
    if (!*valid) return code;
    int64_t firstMicros = 0;
    if (negative || intPart <= 8385959ULL) {
      *valid = mysqlHhmmssMicros(intPart, fracMicros, negative, false, &firstMicros);
      if (!*valid) return code;
      int64_t value = firstMicros + delta;
      if (value > MYSQL_TIME_MAX_MICROS) value = MYSQL_TIME_MAX_MICROS;
      if (value < -MYSQL_TIME_MAX_MICROS) value = -MYSQL_TIME_MAX_MICROS;
      length = mysqlFormatTimeValue(value, text, sizeof(text));
      return mysqlWriteText(output, row, text, length, scratch);
    }
    *valid = mysqlNumberToDateTime(intPart, &first) && first.month != 0 && first.day != 0 &&
             first.day <= mysqlDaysInMonth(first.year, first.month);
    if (!*valid) return code;
    if (intPart > 99991231ULL) firstFraction = fracMicros;
  } else {
    int32_t digitsResult = 0;
    if (firstType != TSDB_DATA_TYPE_TIMESTAMP) {
      const char* digitsText = NULL;
      int32_t     digitsLength = 0;
      if (mysqlInputText(&input[0], row, &digitsText, &digitsLength, scratch, &code)) {
        digitsResult = mysqlDigitsDateTimeFirst(digitsText, digitsLength, &first);
      } else if (code != TSDB_CODE_SUCCESS) {
        *valid = false;
        return code;
      }
    }
    if (digitsResult < 0) {
      *valid = false;
      return code;
    }
    *valid = digitsResult > 0 || mysqlCivil(&input[0], row, true, &first, scratch, &code, NULL);
  }
  if (!*valid) {
    if (code != TSDB_CODE_SUCCESS || GET_PARAM_TYPE(&input[0]) == TSDB_DATA_TYPE_TIMESTAMP) return code;
    // MySQL also accepts the abbreviated TIME texts that are valid ADDTIME operands ('10:00', '.5', '1000').
    const char* firstText = NULL;
    int32_t     firstLength = 0;
    int64_t     firstMicros = 0;
    *valid = mysqlInputText(&input[0], row, &firstText, &firstLength, scratch, &code) &&
             mysqlTimeOperandText(firstText, firstLength, input[0].tz, &firstMicros);
    if (!*valid) return code;
    int64_t value = firstMicros + delta;
    if (value > MYSQL_TIME_MAX_MICROS) value = MYSQL_TIME_MAX_MICROS;
    if (value < -MYSQL_TIME_MAX_MICROS) value = -MYSQL_TIME_MAX_MICROS;
    length = mysqlFormatTimeValue(value, text, sizeof(text));
    return mysqlWriteText(output, row, text, length, scratch);
  }
  if (first.hasDate) {
    SMySqlCivilTime result = {0};
    int64_t         base = 0;
    *valid = first.month != 0 && first.day != 0 && mysqlAbsMicros(&first, &base) &&
             mysqlFromAbsMicros(base + delta + firstFraction, &result);
    if (!*valid) return code;
    length = mysqlFormatLocal(&result, true, text, sizeof(text));
  } else {
    int64_t value = ((int64_t)first.hour * 3600 + first.minute * 60 + first.second) * 1000000 + first.microsecond;
    if (first.negativeTime) value = -value;
    value += delta;
    if (value > MYSQL_TIME_MAX_MICROS) value = MYSQL_TIME_MAX_MICROS;
    if (value < -MYSQL_TIME_MAX_MICROS) value = -MYSQL_TIME_MAX_MICROS;
    length = mysqlFormatTimeValue(value, text, sizeof(text));
  }
  return mysqlWriteText(output, row, text, length, scratch);
}

#define MYSQL_DAY_USEC 86400000000LL

typedef struct {
  bool    isMonth;
  bool    dateOnly;
  int32_t fields;
  int64_t weights[5];
  bool    lastMicro;
} SMySqlIntervalSpec;

static const SMySqlIntervalSpec kMySqlIntervalSpecs[] = {
    {false, false, 1, {1}, false},
    {false, false, 1, {1000000}, false},
    {false, false, 1, {60000000}, false},
    {false, false, 1, {3600000000LL}, false},
    {false, true, 1, {MYSQL_DAY_USEC}, false},
    {false, true, 1, {7 * MYSQL_DAY_USEC}, false},
    {true, true, 1, {1}, false},
    {true, true, 1, {3}, false},
    {true, true, 1, {12}, false},
    {false, false, 2, {1000000, 1}, true},
    {false, false, 3, {60000000, 1000000, 1}, true},
    {false, false, 2, {60000000, 1000000}, false},
    {false, false, 4, {3600000000LL, 60000000, 1000000, 1}, true},
    {false, false, 3, {3600000000LL, 60000000, 1000000}, false},
    {false, false, 2, {3600000000LL, 60000000}, false},
    {false, false, 5, {MYSQL_DAY_USEC, 3600000000LL, 60000000, 1000000, 1}, true},
    {false, false, 4, {MYSQL_DAY_USEC, 3600000000LL, 60000000, 1000000}, false},
    {false, false, 3, {MYSQL_DAY_USEC, 3600000000LL, 60000000}, false},
    {false, false, 2, {MYSQL_DAY_USEC, 3600000000LL}, false},
    {true, true, 2, {12, 1}, false},
};

static uint64_t mysqlAbsU64(int64_t value) {
  return value < 0 ? (uint64_t)(-(value + 1)) + 1ULL : (uint64_t)value;
}

static bool mysqlCheckedAdd(int64_t left, int64_t right, int64_t* result) {
  if ((right > 0 && left > INT64_MAX - right) || (right < 0 && left < INT64_MIN - right)) return false;
  *result = left + right;
  return true;
}

static bool mysqlCheckedNeg(int64_t value, int64_t* result) {
  if (value == INT64_MIN) return false;
  *result = -value;
  return true;
}

static bool mysqlCheckedMul(int64_t left, int64_t right, int64_t* result) {
  bool     negative = (left < 0) != (right < 0);
  uint64_t ul = mysqlAbsU64(left);
  uint64_t ur = mysqlAbsU64(right);
  uint64_t limit = negative ? (uint64_t)INT64_MAX + 1ULL : (uint64_t)INT64_MAX;
  if (ul != 0 && ur > limit / ul) return false;
  uint64_t product = ul * ur;
  if (negative) {
    if (product == (uint64_t)INT64_MAX + 1ULL) {
      *result = INT64_MIN;
    } else {
      *result = -(int64_t)product;
    }
  } else {
    *result = (int64_t)product;
  }
  return true;
}

static bool mysqlNumericInt64(const SScalarParam* param, int32_t row, int64_t* value) {
  int8_t type = GET_PARAM_TYPE(param);
  char*  data = colDataGetData(param->columnData, mysqlRow(param, row));
  STypeMod typeMod = typeGetTypeModFromColInfo(&param->columnData->info);
  if (IS_SIGNED_NUMERIC_TYPE(type) || type == TSDB_DATA_TYPE_BOOL) {
    GET_TYPED_DATA(*value, int64_t, type, data, typeMod);
    return true;
  }
  if (IS_UNSIGNED_NUMERIC_TYPE(type)) {
    uint64_t unsignedValue = 0;
    GET_TYPED_DATA(unsignedValue, uint64_t, type, data, typeMod);
    *value = unsignedValue > (uint64_t)INT64_MAX ? INT64_MAX : (int64_t)unsignedValue;
    return true;
  }
  if (type == TSDB_DATA_TYPE_FLOAT || type == TSDB_DATA_TYPE_DOUBLE) {
    double number = 0;
    GET_TYPED_DATA(number, double, type, data, typeMod);
    if (!isfinite(number)) return false;
    if (number >= 9223372036854775808.0) {
      *value = INT64_MAX;
    } else if (number <= -9223372036854775808.0) {
      *value = INT64_MIN;
    } else {
      *value = (int64_t)number;
    }
    return true;
  }
  if (IS_DECIMAL_TYPE(type)) {
    *value = decimalToInt64(data, type, param->columnData->info.precision, param->columnData->info.scale);
    return true;
  }
  return false;
}

static bool mysqlNumericInRange(const SScalarParam* param, int32_t row, int64_t minValue, int64_t maxValue) {
  int8_t type = GET_PARAM_TYPE(param);
  char*  data = colDataGetData(param->columnData, mysqlRow(param, row));
  STypeMod typeMod = typeGetTypeModFromColInfo(&param->columnData->info);
  if (type == TSDB_DATA_TYPE_FLOAT || type == TSDB_DATA_TYPE_DOUBLE) {
    double number = 0;
    GET_TYPED_DATA(number, double, type, data, typeMod);
    return isfinite(number) && number >= (double)minValue && number <= (double)maxValue;
  }
  if (IS_DECIMAL_TYPE(type)) {
    char    text[160];
    int32_t written = decimalToStr((DecimalType*)data, type, param->columnData->info.precision,
                                   param->columnData->info.scale, text, (int32_t)sizeof(text));
    if (written != TSDB_CODE_SUCCESS) return false;
    // Compare the exact decimal text instead of converting to double, which can
    // round values just outside the range back onto an integer boundary.
    const char* cursor = text;
    while (*cursor == ' ') ++cursor;
    bool negative = false;
    if (*cursor == '+' || *cursor == '-') {
      negative = *cursor == '-';
      ++cursor;
    }
    uint64_t intPart = 0;
    bool     intOverflow = false;
    int32_t  digits = 0;
    while (isdigit((unsigned char)*cursor)) {
      uint64_t digit = (uint64_t)(*cursor++ - '0');
      if (intPart > (UINT64_MAX - digit) / 10) {
        intOverflow = true;
      } else {
        intPart = intPart * 10 + digit;
      }
      ++digits;
    }
    bool fractionalNonZero = false;
    if (*cursor == '.') {
      ++cursor;
      while (isdigit((unsigned char)*cursor)) {
        if (*cursor != '0') fractionalNonZero = true;
        ++cursor;
      }
    }
    if (*cursor != '\0' || digits == 0) return false;
    if (negative) {
      // All current ranges start at 0 or above; only negative zero is in range.
      return minValue <= 0 && maxValue >= 0 && intPart == 0 && !intOverflow && !fractionalNonZero;
    }
    if (intOverflow || (int64_t)intPart < minValue || (int64_t)intPart > maxValue) return false;
    return (int64_t)intPart != maxValue || !fractionalNonZero;
  }
  int64_t value = 0;
  if (!mysqlNumericInt64(param, row, &value)) return false;
  return value >= minValue && value <= maxValue;
}

static bool mysqlDoubleToFixed(double value, char* output, int32_t capacity, int32_t* length) {
  if (!isfinite(value) || capacity <= 0) return false;
  if (value == 0) {
    if (capacity < 2) return false;
    output[0] = '0';
    output[1] = '\0';
    *length = 1;
    return true;
  }
  char    text[128];
  int32_t count = 0;
  for (int32_t digits = DBL_DIG; digits <= DBL_DIG + 2; ++digits) {
    count = snprintf(text, sizeof(text), "%.*g", digits, value);
    if (count > 0 && count < (int32_t)sizeof(text) && taosStr2Double(text, NULL) == value) break;
  }
  if (count <= 0 || count >= (int32_t)sizeof(text)) return false;
  char* exponentText = strpbrk(text, "eE");
  if (exponentText == NULL) {
    if (count >= capacity) return false;
    memcpy(output, text, (size_t)count);
    output[count] = '\0';
    *length = count;
    return true;
  }
  int32_t exponent = atoi(exponentText + 1);
  *exponentText = '\0';
  const char* cursor = text;
  bool        negative = false;
  if (*cursor == '-') {
    negative = true;
    ++cursor;
  } else if (*cursor == '+') {
    ++cursor;
  }
  char    digits[64];
  int32_t digitCount = 0;
  int32_t integerDigits = 0;
  bool    seenDot = false;
  for (; *cursor != '\0'; ++cursor) {
    if (*cursor == '.') {
      seenDot = true;
    } else if (isdigit((unsigned char)*cursor)) {
      if (digitCount >= (int32_t)sizeof(digits)) return false;
      digits[digitCount++] = *cursor;
      if (!seenDot) ++integerDigits;
    }
  }
  if (digitCount == 0) return false;
  int32_t decimalPos = integerDigits + exponent;
  char    result[512];
  int32_t pos = 0;
  if (negative) result[pos++] = '-';
  if (decimalPos <= 0) {
    result[pos++] = '0';
    result[pos++] = '.';
    for (int32_t i = 0; i < -decimalPos; ++i) {
      if (pos >= (int32_t)sizeof(result)) return false;
      result[pos++] = '0';
    }
    for (int32_t i = 0; i < digitCount; ++i) {
      if (pos >= (int32_t)sizeof(result)) return false;
      result[pos++] = digits[i];
    }
  } else if (decimalPos >= digitCount) {
    for (int32_t i = 0; i < digitCount; ++i) {
      if (pos >= (int32_t)sizeof(result)) return false;
      result[pos++] = digits[i];
    }
    for (int32_t i = digitCount; i < decimalPos; ++i) {
      if (pos >= (int32_t)sizeof(result)) return false;
      result[pos++] = '0';
    }
  } else {
    for (int32_t i = 0; i < decimalPos; ++i) {
      if (pos >= (int32_t)sizeof(result)) return false;
      result[pos++] = digits[i];
    }
    if (pos >= (int32_t)sizeof(result)) return false;
    result[pos++] = '.';
    for (int32_t i = decimalPos; i < digitCount; ++i) {
      if (pos >= (int32_t)sizeof(result)) return false;
      result[pos++] = digits[i];
    }
  }
  if (pos >= capacity) return false;
  memcpy(output, result, (size_t)pos);
  output[pos] = '\0';
  *length = pos;
  return true;
}

static bool mysqlIntervalExprText(const SScalarParam* param, int32_t row, char* output, int32_t capacity,
                                  int32_t* length, SMySqlTimeScratch* scratch, int32_t* code) {
  int8_t type = GET_PARAM_TYPE(param);
  if (type == TSDB_DATA_TYPE_VARCHAR || type == TSDB_DATA_TYPE_NCHAR || type == TSDB_DATA_TYPE_BINARY) {
    return mysqlText(param, row, output, capacity, length, scratch, code);
  }
  if (IS_SIGNED_NUMERIC_TYPE(type)) {
    int64_t value = 0;
    GET_TYPED_DATA(value, int64_t, type, colDataGetData(param->columnData, mysqlRow(param, row)),
                   typeGetTypeModFromColInfo(&param->columnData->info));
    int32_t written = snprintf(output, capacity, "%lld", (long long)value);
    if (written < 0 || written >= capacity) return false;
    *length = written;
    return true;
  }
  if (IS_UNSIGNED_NUMERIC_TYPE(type)) {
    uint64_t value = 0;
    GET_TYPED_DATA(value, uint64_t, type, colDataGetData(param->columnData, mysqlRow(param, row)),
                   typeGetTypeModFromColInfo(&param->columnData->info));
    int32_t written = snprintf(output, capacity, "%llu", (unsigned long long)value);
    if (written < 0 || written >= capacity) return false;
    *length = written;
    return true;
  }
  if (IS_DECIMAL_TYPE(type)) {
    int32_t written = decimalToStr((DecimalType*)colDataGetData(param->columnData, mysqlRow(param, row)), type,
                                   param->columnData->info.precision, param->columnData->info.scale, output,
                                   capacity);
    if (written != TSDB_CODE_SUCCESS) return false;
    *length = (int32_t)strlen(output);
    return true;
  }
  if (type == TSDB_DATA_TYPE_FLOAT || type == TSDB_DATA_TYPE_DOUBLE) {
    double value = 0;
    GET_TYPED_DATA(value, double, type, colDataGetData(param->columnData, mysqlRow(param, row)),
                   typeGetTypeModFromColInfo(&param->columnData->info));
    return mysqlDoubleToFixed(value, output, capacity, length);
  }
  return false;
}

static bool mysqlParseTextInt64(const char* text, int32_t length, int64_t* result) {
  int32_t pos = 0;
  while (pos < length && isspace((unsigned char)text[pos])) ++pos;
  bool negative = false;
  if (pos < length && (text[pos] == '+' || text[pos] == '-')) {
    negative = text[pos] == '-';
    ++pos;
  }
  uint64_t value = 0;
  int32_t  digits = 0;
  uint64_t limit = negative ? (uint64_t)INT64_MAX + 1ULL : (uint64_t)INT64_MAX;
  while (pos < length && isdigit((unsigned char)text[pos])) {
    uint64_t digit = (uint64_t)(text[pos++] - '0');
    if (value > (limit - digit) / 10) return false;
    value = value * 10 + digit;
    ++digits;
  }
  if (digits == 0) return false;
  if (negative) {
    *result = value == (uint64_t)INT64_MAX + 1ULL ? INT64_MIN : -(int64_t)value;
  } else {
    *result = (int64_t)value;
  }
  return true;
}

static bool mysqlParseTextSecondsMicros(const char* text, int32_t length, int64_t* result) {
  int32_t pos = 0;
  while (pos < length && isspace((unsigned char)text[pos])) ++pos;
  bool negative = false;
  if (pos < length && (text[pos] == '+' || text[pos] == '-')) {
    negative = text[pos] == '-';
    ++pos;
  }
  uint64_t seconds = 0;
  int32_t  digits = 0;
  while (pos < length && isdigit((unsigned char)text[pos])) {
    uint64_t digit = (uint64_t)(text[pos++] - '0');
    if (seconds > ((uint64_t)INT64_MAX - digit) / 10) return false;
    seconds = seconds * 10 + digit;
    ++digits;
  }
  uint64_t micros = 0;
  if (pos < length && text[pos] == '.') {
    ++pos;
    int32_t count = 0;
    int32_t fractionDigits = 0;
    while (pos < length && isdigit((unsigned char)text[pos])) {
      if (count < 6) {
        micros = micros * 10 + (uint64_t)(text[pos] - '0');
      }
      ++count;
      ++fractionDigits;
      ++pos;
    }
    int32_t padded = count;
    while (padded++ < 6) micros *= 10;
    digits += fractionDigits;
  }
  if (digits == 0) return false;
  uint64_t maxMicros = negative ? (uint64_t)INT64_MAX + 1ULL : (uint64_t)INT64_MAX;
  if (seconds > maxMicros / 1000000ULL) return false;
  uint64_t total = seconds * 1000000ULL;
  if (micros > maxMicros - total) return false;
  total += micros;
  if (negative) {
    *result = total == (uint64_t)INT64_MAX + 1ULL ? INT64_MIN : -(int64_t)total;
  } else {
    *result = (int64_t)total;
  }
  return true;
}

// Clips a signed seconds value plus microsecond fraction to the MySQL TIME range [-838:59:59, 838:59:59].
// fracMicros may reach 1000000 after rounding and then carries into the boundary check. A zero result is always
// non-negative so that '-0' never formats as '-00:00:00'.
static void mysqlSecondsClipMicros(uint64_t seconds, int32_t fracMicros, bool negative, int64_t* micros) {
  const uint64_t maxSeconds = (uint64_t)(MYSQL_TIME_MAX_MICROS / 1000000LL);
  int64_t        total = MYSQL_TIME_MAX_MICROS;
  if (seconds <= maxSeconds) {
    total = (int64_t)seconds * 1000000LL + fracMicros;
    if (total > MYSQL_TIME_MAX_MICROS) total = MYSQL_TIME_MAX_MICROS;
  }
  *micros = negative && total != 0 ? -total : total;
}

// SEC_TO_TIME: reads a MySQL string-to-number prefix as signed seconds and rounds half away from zero to
// microseconds. Leading whitespace and an optional sign are accepted; trailing characters are ignored. A rounded
// fraction may carry 1000000 into whole seconds. Values beyond the TIME range clip to +/-MYSQL_TIME_MAX_MICROS;
// returns false only when no digit is present.
static bool mysqlSecondsTextMicros(const char* text, int32_t length, int64_t* micros) {
  int32_t pos = 0;
  while (pos < length && isspace((unsigned char)text[pos])) ++pos;
  bool negative = false;
  if (pos < length && (text[pos] == '+' || text[pos] == '-')) {
    negative = text[pos] == '-';
    ++pos;
  }
  uint64_t seconds = 0;
  int32_t  digits = 0;
  bool     overflow = false;
  for (; pos < length && isdigit((unsigned char)text[pos]); ++pos) {
    uint64_t digit = (uint64_t)(text[pos] - '0');
    if (seconds > ((uint64_t)INT64_MAX - digit) / 10) {
      // Record overflow and let the single digits/clip exit below handle it.
      overflow = true;
      break;
    }
    seconds = seconds * 10 + digit;
    ++digits;
  }
  int32_t fracMicros = 0;
  if (!overflow && pos < length && text[pos] == '.') {
    ++pos;
    int32_t scale = 100000;  // 10^5 down to 1, then 0 for the rounding digit, then -1 (ignore the rest).
    for (; pos < length && isdigit((unsigned char)text[pos]); ++pos) {
      if (scale > 0) {
        fracMicros += (text[pos] - '0') * scale;
      } else if (scale == 0 && text[pos] >= '5') {
        ++fracMicros;
      }
      scale = scale > 0 ? scale / 10 : -1;
      ++digits;
    }
  }
  if (digits == 0) return false;
  // An overflowed integer part is far beyond the TIME boundary, so its exact magnitude is irrelevant.
  mysqlSecondsClipMicros(overflow ? UINT64_MAX : seconds, overflow ? 0 : fracMicros, negative, micros);
  return true;
}

// SEC_TO_TIME(seconds): numeric inputs reuse mysqlNumberParts (exact DECIMAL / shortest round-trip float text, with
// microsecond rounding); text inputs use mysqlSecondsTextMicros. Both paths clip to [-838:59:59, 838:59:59] AFTER
// rounding so that a carried fraction cannot bypass the boundary. Returns false on unparseable input; the caller
// writes the row-level NULL.
static bool mysqlSecondsToMicros(const SScalarParam* param, int32_t row, SMySqlTimeScratch* scratch,
                                 int32_t* code, int64_t* micros) {
  int8_t type = GET_PARAM_TYPE(param);
  // Explicit type dispatch: reserved or literal types (e.g. VARBINARY, BOOL) must never fall through into
  // mysqlNumberParts/mysqlInteger and be interpreted as raw 8-byte integers.
  if (IS_STR_DATA_TYPE(type)) {
    const char* text = NULL;
    int32_t     length = 0;
    if (!mysqlInputText(param, row, &text, &length, scratch, code)) return false;
    return mysqlSecondsTextMicros(text, length, micros);
  }
  if (!IS_NUMERIC_TYPE(type)) return false;
  uint64_t intPart = 0;
  int32_t  fracMicros = 0;
  bool     negative = false;
  if (!mysqlNumberParts(param, row, &intPart, &fracMicros, &negative)) return false;
  mysqlSecondsClipMicros(intPart, fracMicros, negative, micros);
  return true;
}

static bool mysqlScaleIntervalValue(int64_t raw, EMySqlTimeUnit unit, int64_t* result) {
  int64_t factor = 1;
  switch (unit) {
    case MYSQL_UNIT_MINUTE: factor = 60000000LL; break;
    case MYSQL_UNIT_HOUR: factor = 3600000000LL; break;
    case MYSQL_UNIT_DAY: factor = MYSQL_DAY_USEC; break;
    case MYSQL_UNIT_WEEK: factor = 7 * MYSQL_DAY_USEC; break;
    case MYSQL_UNIT_QUARTER: factor = 3; break;
    case MYSQL_UNIT_YEAR: factor = 12; break;
    case MYSQL_UNIT_MICROSECOND:
    case MYSQL_UNIT_MONTH: factor = 1; break;
    default: return false;
  }
  return mysqlCheckedMul(raw, factor, result);
}

static bool mysqlSingleIntervalValue(const SScalarParam* param, int32_t row, EMySqlTimeUnit unit,
                                     SMySqlTimeScratch* scratch, int32_t* code, int64_t* result) {
  int8_t type = GET_PARAM_TYPE(param);
  bool   isSecond = unit == MYSQL_UNIT_SECOND;
  int64_t raw = 0;
  if (type == TSDB_DATA_TYPE_VARCHAR || type == TSDB_DATA_TYPE_NCHAR || type == TSDB_DATA_TYPE_BINARY) {
    char    text[MYSQL_TEXT_CAP];
    int32_t length = 0;
    if (!mysqlText(param, row, text, sizeof(text), &length, scratch, code)) return false;
    if (!(isSecond ? mysqlParseTextSecondsMicros(text, length, &raw)
                   : mysqlParseTextInt64(text, length, &raw))) {
      return false;
    }
    if (isSecond) {
      *result = raw;
      return true;
    }
    return mysqlScaleIntervalValue(raw, unit, result);
  }
  if (isSecond) {
    if (IS_DECIMAL_TYPE(type)) {
      char    text[160];
      int32_t written = decimalToStr((DecimalType*)colDataGetData(param->columnData, mysqlRow(param, row)), type,
                                     param->columnData->info.precision, param->columnData->info.scale, text,
                                     (int32_t)sizeof(text));
      if (written != TSDB_CODE_SUCCESS) return false;
      if (!mysqlParseTextSecondsMicros(text, (int32_t)strlen(text), &raw)) return false;
      *result = raw;
      return true;
    }
    if (type == TSDB_DATA_TYPE_FLOAT || type == TSDB_DATA_TYPE_DOUBLE) {
      double value = 0;
      GET_TYPED_DATA(value, double, type, colDataGetData(param->columnData, mysqlRow(param, row)),
                     typeGetTypeModFromColInfo(&param->columnData->info));
      char    text[512];
      int32_t length = 0;
      if (!mysqlDoubleToFixed(value, text, (int32_t)sizeof(text), &length)) return false;
      if (!mysqlParseTextSecondsMicros(text, length, &raw)) return false;
      *result = raw;
      return true;
    }
    if (!mysqlNumericInt64(param, row, &raw)) return false;
    if (!mysqlCheckedMul(raw, 1000000LL, &raw)) return false;
    *result = raw;
    return true;
  }
  if (!mysqlNumericInt64(param, row, &raw)) return false;
  return mysqlScaleIntervalValue(raw, unit, result);
}

static bool mysqlParseCompositeInterval(const char* text, int32_t length, const SMySqlIntervalSpec* spec,
                                        int64_t* result) {
  int32_t pos = 0;
  while (pos < length && isspace((unsigned char)text[pos])) ++pos;
  bool negative = false;
  if (pos < length && (text[pos] == '-' || text[pos] == '+')) {
    negative = text[pos] == '-';
    ++pos;
  }
  int64_t values[8];
  int32_t digitCounts[8];
  char    previous[8];
  int32_t count = 0;
  while (pos < length) {
    while (pos < length && !isdigit((unsigned char)text[pos])) ++pos;
    if (pos >= length) break;
    if (count >= 8) return false;
    previous[count] = pos > 0 ? text[pos - 1] : '\0';
    uint64_t value = 0;
    int32_t  digits = 0;
    while (pos < length && isdigit((unsigned char)text[pos])) {
      uint64_t digit = (uint64_t)(text[pos++] - '0');
      if (value > ((uint64_t)INT64_MAX - digit) / 10) return false;
      value = value * 10 + digit;
      ++digits;
    }
    values[count] = (int64_t)value;
    digitCounts[count] = digits;
    ++count;
  }
  if (count == 0 || count > spec->fields) return false;
  int32_t start = spec->fields - count;
  int64_t total = 0;
  for (int32_t i = 0; i < count; ++i) {
    int32_t field = start + i;
    int64_t value = values[i];
    if (field == spec->fields - 1 && spec->lastMicro && previous[i] == '.') {
      int32_t digits = digitCounts[i];
      if (digits <= 6) {
        int64_t scale = 1;
        for (int32_t j = digits; j < 6; ++j) scale *= 10;
        if (!mysqlCheckedMul(value, scale, &value)) return false;
      } else {
        int64_t first = value;
        for (int32_t j = 0; j < digits - 7; ++j) first /= 10;
        int64_t keep = first / 10;
        if (first % 10 >= 5) ++keep;
        value = keep;
      }
    }
    int64_t term = 0;
    if (!mysqlCheckedMul(value, spec->weights[field], &term)) return false;
    if (!mysqlCheckedAdd(total, term, &total)) return false;
  }
  if (negative) return mysqlCheckedNeg(total, result);
  *result = total;
  return true;
}

static bool mysqlIsLeapYear(int32_t year) {
  return year != 0 && year % 4 == 0 && (year % 100 != 0 || year % 400 == 0);
}

static int32_t mysqlDaysInMonthValue(int32_t year, int32_t month) {
  static const int8_t daysByMonth[] = {0, 31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31};
  if (month < 1 || month > 12) return 0;
  return daysByMonth[month] + (month == 2 && mysqlIsLeapYear(year));
}

static bool mysqlCivilCompleteDate(const SMySqlCivilTime* civil) {
  if (!civil->hasDate || civil->year < 0 || civil->year > 9999 || civil->month < 1 || civil->month > 12 ||
      civil->day < 1) {
    return false;
  }
  return civil->day <= mysqlDaysInMonthValue(civil->year, civil->month);
}

// ---------------------------------------------------------------------------
// CONVERT_TZ(dt, from_tz, to_tz) helpers.
//
// Pipeline per row: civil under from_tz -> absolute UTC (seconds + micros) -> civil under to_tz.
// Fixed-offset zones (+08:00, -5) use the arithmetic shortcut; IANA names (America/New_York) reuse
// the framework's mysqlToTicksExact / mysqlFromTicksExact which already encode DST gap/overlap
// semantics matching MySQL (spring gap falls back to pre-transition offset; autumn overlap takes
// the first occurrence).
// ---------------------------------------------------------------------------

// Resolve a timezone argument text into a reusable SMySqlResolvedZone. Fixed offsets are detected
// via offsetOfTimezone() (east-positive: +08 -> -28800, i.e. utc = wall + offset). Anything else
// is treated as an IANA name and opened via tzalloc(). Returns false (caller emits row NULL) when
// neither path succeeds. The cache slot (0=from, 1=to) is reused when the same name repeats.
static bool mysqlResolveZone(const char* text, int32_t length, int32_t slot, SMySqlTimeScratch* scratch,
                             SMySqlResolvedZone* out) {
  if (length <= 0 || length >= (int32_t)sizeof(scratch->zoneName[slot])) {
    return false;
  }
  if (scratch->zoneCached[slot] && strncmp(scratch->zoneName[slot], text, (size_t)length) == 0 &&
      scratch->zoneName[slot][length] == '\0') {
    if (!scratch->zoneResolved[slot]) return false;
    *out = (SMySqlResolvedZone){.resolved = true,
                                .isFixed = scratch->zoneIsFixed[slot],
                                .fixedOffset = scratch->zoneFixedOffset[slot],
                                .zone = scratch->zoneZone[slot]};
    return true;
  }
  char name[64];
  if (length >= (int32_t)sizeof(name)) return false;
  memcpy(name, text, (size_t)length);
  name[length] = '\0';

  int64_t offset = 0;
  bool    resolved = false;
  bool    isFixed = false;
  if (offsetOfTimezone(name, &offset) == TSDB_CODE_SUCCESS) {
    resolved = true;
    isFixed = true;
  } else {
    timezone_t zone = tzalloc(name);
    if (zone != NULL) {
      resolved = true;
      isFixed = false;
      out->zone = zone;
    }
  }
  // Release any IANA zone cached in this slot before overwriting. The cache slot is reused across
  // rows; switching from one IANA name to another (or from an IANA name to a fixed offset) would
  // otherwise leak the previously tzalloc'd timezone_t.
  if (scratch->zoneZone[slot] != NULL) {
    tzfree(scratch->zoneZone[slot]);
    scratch->zoneZone[slot] = NULL;
  }
  // Update the cache slot unconditionally so a repeated invalid name does not re-open zoneinfo.
  memcpy(scratch->zoneName[slot], name, (size_t)length + 1);
  scratch->zoneCached[slot] = true;
  scratch->zoneResolved[slot] = resolved;
  scratch->zoneIsFixed[slot] = isFixed;
  scratch->zoneFixedOffset[slot] = offset;
  scratch->zoneZone[slot] = isFixed ? NULL : (resolved ? out->zone : NULL);
  if (!resolved) return false;
  *out = (SMySqlResolvedZone){
      .resolved = true, .isFixed = isFixed, .fixedOffset = offset, .zone = isFixed ? NULL : out->zone};
  return true;
}

// Wall-clock civil under `zone` -> absolute UTC seconds + microseconds. Fixed-offset zones use the
// arithmetic shortcut (utcSeconds = wallSeconds + offset, east-positive convention). IANA zones
// go through mysqlToTicksExact at MICRO precision; DST gap/overlap is decided by the framework.
static bool mysqlCivilToUtc(const SMySqlCivilTime* civil, const SMySqlResolvedZone* zone, int64_t* utcSeconds,
                            int32_t* utcMicros) {
  if (zone->isFixed) {
    int64_t wallSeconds = 0;
    if (!mysqlWallSeconds(civil, &wallSeconds)) return false;
    *utcSeconds = wallSeconds + zone->fixedOffset;
    *utcMicros = civil->microsecond;
    return true;
  }
  int64_t ticks = 0;
  if (!mysqlToTicksExact(civil, TSDB_TIME_PRECISION_MICRO, zone->zone, false, 0, &ticks)) {
    return false;
  }
  *utcSeconds = ticks / 1000000LL;
  int32_t micro = (int32_t)(ticks % 1000000LL);
  if (micro < 0) {
    *utcSeconds -= 1;
    micro += 1000000;
  }
  *utcMicros = micro;
  return true;
}

// Absolute UTC seconds + microseconds -> wall-clock civil under `zone`. Fixed-offset zones invert
// the arithmetic shortcut (wallSeconds = utcSeconds - offset). IANA zones go through
// mysqlFromTicksExact at MICRO precision.
static bool mysqlUtcToCivil(int64_t utcSeconds, int32_t utcMicros, const SMySqlResolvedZone* zone,
                            SMySqlCivilTime* out) {
  if (zone->isFixed) {
    int64_t wallSeconds = utcSeconds - zone->fixedOffset;
    int64_t dayBase = tMysqlDayNumber(1970, 1, 1);
    int64_t totalDays = wallSeconds / 86400LL;
    int64_t remainder = wallSeconds % 86400LL;
    if (wallSeconds < 0 && remainder != 0) {
      --totalDays;
      remainder += 86400LL;
    }
    if (!tMysqlFromDayNumber(dayBase + totalDays, out)) return false;
    out->hour = (int32_t)(remainder / 3600);
    out->minute = (int32_t)((remainder % 3600) / 60);
    out->second = (int32_t)(remainder % 60);
    out->microsecond = utcMicros;
    out->hasDate = true;
    out->hasTime = true;
    return true;
  }
  int64_t ticks = utcSeconds * 1000000LL + utcMicros;
  return mysqlFromTicksExact(ticks, TSDB_TIME_PRECISION_MICRO, zone->zone, out, NULL);
}

// CONVERT_TZ row pipeline. Any failure returns valid=false so the caller emits row-level NULL
// (MySQL semantics: invalid dt, invalid timezone, year out of [1000,9999], overflow -> NULL).
static int32_t mysqlConvertTzRow(SScalarParam* input, int32_t row, SScalarParam* output, SMySqlTimeScratch* scratch,
                                 bool* valid) {
  int32_t code = TSDB_CODE_SUCCESS;
  *valid = false;

  SMySqlCivilTime civil = {0};
  if (!mysqlCivil(&input[0], row, false, &civil, scratch, &code, NULL)) {
    return code == TSDB_CODE_SUCCESS ? TSDB_CODE_SUCCESS : code;
  }
  if (!mysqlCivilCompleteDate(&civil) || civil.year < 1000 || civil.year > 9999) {
    return TSDB_CODE_SUCCESS;
  }

  char    fromText[64] = {0};
  char    toText[64] = {0};
  int32_t fromLen = 0;
  int32_t toLen = 0;
  if (!mysqlText(&input[1], row, fromText, (int32_t)sizeof(fromText), &fromLen, scratch, &code)) {
    return code == TSDB_CODE_SUCCESS ? TSDB_CODE_SUCCESS : code;
  }
  if (!mysqlText(&input[2], row, toText, (int32_t)sizeof(toText), &toLen, scratch, &code)) {
    return code == TSDB_CODE_SUCCESS ? TSDB_CODE_SUCCESS : code;
  }

  SMySqlResolvedZone fromZone = {0};
  SMySqlResolvedZone toZone = {0};
  if (!mysqlResolveZone(fromText, fromLen, 0, scratch, &fromZone)) return TSDB_CODE_SUCCESS;
  if (!mysqlResolveZone(toText, toLen, 1, scratch, &toZone)) return TSDB_CODE_SUCCESS;

  int64_t utcSeconds = 0;
  int32_t utcMicros = 0;
  if (!mysqlCivilToUtc(&civil, &fromZone, &utcSeconds, &utcMicros)) return TSDB_CODE_SUCCESS;

  SMySqlCivilTime outCivil = {0};
  if (!mysqlUtcToCivil(utcSeconds, utcMicros, &toZone, &outCivil)) return TSDB_CODE_SUCCESS;
  if (!mysqlCivilCompleteDate(&outCivil) || outCivil.year < 1000 || outCivil.year > 9999) {
    return TSDB_CODE_SUCCESS;
  }

  char    buffer[32] = {0};
  int32_t length = snprintf(buffer, sizeof(buffer), "%04d-%02d-%02d %02d:%02d:%02d", outCivil.year, outCivil.month,
                            outCivil.day, outCivil.hour, outCivil.minute, outCivil.second);
  if (outCivil.microsecond > 0) {
    length += snprintf(buffer + length, sizeof(buffer) - (size_t)length, ".%06d", outCivil.microsecond);
  }
  *valid = true;
  return mysqlWriteText(output, row, buffer, length, scratch);
}

static bool mysqlCivilAddMonths(SMySqlCivilTime* civil, int64_t deltaMonths) {
  int64_t base = (int64_t)civil->year * 12 + (civil->month - 1);
  int64_t total = 0;
  if (!mysqlCheckedAdd(base, deltaMonths, &total)) return false;
  int64_t year = total / 12;
  int64_t monthIndex = total % 12;
  if (monthIndex < 0) {
    monthIndex += 12;
    --year;
  }
  if (year < 0 || year > 9999) return false;
  int32_t month = (int32_t)monthIndex + 1;
  int32_t days = mysqlDaysInMonthValue((int32_t)year, month);
  int32_t day = civil->day;
  if (day < 1) return false;
  if (day > days) day = days;
  civil->year = (int32_t)year;
  civil->month = month;
  civil->day = day;
  civil->hasDate = true;
  return true;
}

static bool mysqlCivilAddMicros(SMySqlCivilTime* civil, int64_t deltaMicros) {
  int64_t dayNumber = tMysqlDayNumber(civil->year, civil->month, civil->day);
  if (dayNumber < 0) return false;
  int64_t base = 0;
  if (!mysqlCheckedMul(dayNumber, MYSQL_DAY_USEC, &base)) return false;
  int64_t timeMicros = (int64_t)civil->hour * 3600000000LL + (int64_t)civil->minute * 60000000LL +
                       (int64_t)civil->second * 1000000LL + civil->microsecond;
  int64_t total = 0;
  if (!mysqlCheckedAdd(base, timeMicros, &total)) return false;
  if (!mysqlCheckedAdd(total, deltaMicros, &total)) return false;
  int64_t minDay = tMysqlDayNumber(1, 1, 1);
  int64_t maxDay = tMysqlDayNumber(9999, 12, 31);
  int64_t minTotal = 0;
  int64_t maxTotal = 0;
  if (!mysqlCheckedMul(minDay, MYSQL_DAY_USEC, &minTotal) ||
      !mysqlCheckedMul(maxDay, MYSQL_DAY_USEC, &maxTotal)) {
    return false;
  }
  maxTotal += MYSQL_DAY_USEC - 1;
  if (total < minTotal || total > maxTotal) return false;
  int64_t newDay = total / MYSQL_DAY_USEC;
  int64_t remainder = total % MYSQL_DAY_USEC;
  SMySqlCivilTime result = {0};
  if (!tMysqlFromDayNumber(newDay, &result)) return false;
  civil->year = result.year;
  civil->month = result.month;
  civil->day = result.day;
  civil->hour = (int32_t)(remainder / 3600000000LL);
  remainder %= 3600000000LL;
  civil->minute = (int32_t)(remainder / 60000000LL);
  remainder %= 60000000LL;
  civil->second = (int32_t)(remainder / 1000000LL);
  civil->microsecond = (int32_t)(remainder % 1000000LL);
  civil->hasDate = true;
  civil->hasTime = true;
  return true;
}

static const char* mysqlGetFormatLookup(const char* type, const char* region) {
  static const char* const formats[3][5] = {
      {"%m.%d.%Y", "%Y-%m-%d", "%Y-%m-%d", "%d.%m.%Y", "%Y%m%d"},
      {"%h:%i:%s %p", "%H:%i:%s", "%H:%i:%s", "%H.%i.%s", "%H%i%s"},
      {"%Y-%m-%d %H.%i.%s", "%Y-%m-%d %H:%i:%s", "%Y-%m-%d %H:%i:%s", "%Y-%m-%d %H.%i.%s", "%Y%m%d%H%i%s"},
  };
  static const char* const regions[] = {"USA", "JIS", "ISO", "EUR", "INTERNAL"};
  int32_t typeIndex = -1;
  if (strcasecmp(type, "DATE") == 0) {
    typeIndex = 0;
  } else if (strcasecmp(type, "TIME") == 0) {
    typeIndex = 1;
  } else if (strcasecmp(type, "DATETIME") == 0 || strcasecmp(type, "TIMESTAMP") == 0) {
    typeIndex = 2;
  } else {
    return NULL;
  }
  for (int32_t i = 0; i < 5; ++i) {
    if (strcasecmp(region, regions[i]) == 0) return formats[typeIndex][i];
  }
  return NULL;
}

static bool mysqlParseSecondText(const char* text, int32_t length, int64_t* whole, int32_t* micro,
                                 bool* negative, bool* carry) {
  int32_t pos = 0;
  while (pos < length && isspace((unsigned char)text[pos])) ++pos;
  bool neg = false;
  if (pos < length && (text[pos] == '+' || text[pos] == '-')) {
    neg = text[pos] == '-';
    ++pos;
  }
  uint64_t value = 0;
  int32_t  digits = 0;
  while (pos < length && isdigit((unsigned char)text[pos])) {
    uint64_t digit = (uint64_t)(text[pos++] - '0');
    if (value > ((uint64_t)INT64_MAX - digit) / 10) return false;
    value = value * 10 + digit;
    ++digits;
  }
  int32_t fraction = 0;
  if (pos < length && text[pos] == '.') {
    ++pos;
    int32_t count = 0;
    bool    roundUp = false;
    while (pos < length && isdigit((unsigned char)text[pos])) {
      if (count < 6) {
        fraction = fraction * 10 + (text[pos] - '0');
      } else if (count == 6) {
        roundUp = text[pos] >= '5';
      }
      ++count;
      ++pos;
      ++digits;
    }
    while (count++ < 6) fraction *= 10;
    if (roundUp) ++fraction;
  }
  if (digits == 0) return false;
  int64_t resultWhole = (int64_t)value;
  bool    roundedCarry = false;
  if (fraction >= 1000000) {
    fraction = 0;
    if (!mysqlCheckedAdd(resultWhole, 1, &resultWhole)) return false;
    roundedCarry = true;
  }
  *whole = resultWhole;
  *micro = fraction;
  *negative = neg;
  if (carry != NULL) *carry = roundedCarry;
  return true;
}

static bool mysqlMakeTimeValue(const SScalarParam* input, int32_t row, int64_t* hour, int64_t* minute,
                               int64_t* second, int32_t* microsecond, bool* secondCarry) {
  if (!mysqlNumericInRange(&input[0], row, 0, 23) || !mysqlNumericInRange(&input[1], row, 0, 59)) return false;
  if (!mysqlNumericInt64(&input[0], row, hour) || !mysqlNumericInt64(&input[1], row, minute)) return false;
  *secondCarry = false;
  int8_t type = GET_PARAM_TYPE(&input[2]);
  if (type == TSDB_DATA_TYPE_FLOAT || type == TSDB_DATA_TYPE_DOUBLE) {
    double value = 0;
    GET_TYPED_DATA(value, double, type, colDataGetData(input[2].columnData, mysqlRow(&input[2], row)),
                   typeGetTypeModFromColInfo(&input[2].columnData->info));
    char    text[512];
    int32_t length = 0;
    if (!mysqlDoubleToFixed(value, text, (int32_t)sizeof(text), &length)) return false;
    bool negative = false;
    return mysqlParseSecondText(text, length, second, microsecond, &negative, secondCarry) && !negative;
  }
  if (IS_DECIMAL_TYPE(type)) {
    char    text[160];
    int32_t written = decimalToStr((DecimalType*)colDataGetData(input[2].columnData, mysqlRow(&input[2], row)), type,
                                   input[2].columnData->info.precision, input[2].columnData->info.scale, text,
                                   (int32_t)sizeof(text));
    if (written != TSDB_CODE_SUCCESS) return false;
    bool negative = false;
    return mysqlParseSecondText(text, (int32_t)strlen(text), second, microsecond, &negative, secondCarry) &&
           !negative;
  }
  if (IS_SIGNED_NUMERIC_TYPE(type) || IS_UNSIGNED_NUMERIC_TYPE(type)) {
    int64_t value = 0;
    if (!mysqlNumericInt64(&input[2], row, &value) || value < 0) return false;
    *second = value;
    *microsecond = 0;
    return true;
  }
  return false;
}

static int32_t mysqlTimeFunctionImpl(SScalarParam* input, int32_t inputNum, SScalarParam* output,
                                     SMySqlTimeScratch* scratch) {
  if (inputNum < 3) return TSDB_CODE_FUNC_FUNTION_PARA_VALUE;
  int32_t argumentCount = inputNum - 3;
  int32_t rows = 1;
  for (int32_t i = 0; i < argumentCount; ++i) {
    // Hidden one-row constants do not turn an empty user column into a result row.
    if (input[i].numOfRows == 0) {
      output->numOfRows = 0;
      return TSDB_CODE_SUCCESS;
    }
    if (input[i].numOfRows > rows) rows = input[i].numOfRows;
  }
  int32_t op = (int32_t)mysqlInteger(&input[inputNum - 2], 0) + FUNCTION_TYPE_MYSQL_CURDATE;
  int32_t precision = (int32_t)mysqlInteger(&input[inputNum - 3], 0);
  int64_t nowUs = mysqlInteger(&input[inputNum - 1], 0);
  // TIMESTAMPDIFF / TIMESTAMPADD: a constant unit (one-row input) is the same for every row, so it is parsed once, on
  // the first row that reaches it. Parsing lazily keeps the error timing of an invalid unit unchanged: NULL rows
  // return before the unit is looked at.
  bool           unitCached = false;
  EMySqlTimeUnit cachedUnit = MYSQL_UNIT_INVALID;
  for (int32_t row = 0; row < rows; ++row) {
    bool nullValue = false;
    for (int32_t i = 0; i < argumentCount; ++i) {
      if (GET_PARAM_TYPE(&input[i]) == TSDB_DATA_TYPE_NULL ||
          colDataIsNull_s(input[i].columnData, mysqlRow(&input[i], row))) {
        nullValue = true;
      }
    }
    if (nullValue) {
      colDataSetNULL(output->columnData, row);
      continue;
    }
    SMySqlCivilTime civil = {0};
    SMySqlOffsetInstant offsetInstant = {0};
    int32_t         code = TSDB_CODE_SUCCESS;
    int64_t         value = 0;
    bool            valid = true;
    switch (op) {
      case FUNCTION_TYPE_MYSQL_CURDATE:
      case FUNCTION_TYPE_MYSQL_CURRENT_DATE:
      case FUNCTION_TYPE_MYSQL_CURTIME:
      case FUNCTION_TYPE_MYSQL_CURRENT_TIME:
      case FUNCTION_TYPE_MYSQL_CURRENT_TIMESTAMP:
      case FUNCTION_TYPE_MYSQL_UNIX_TIMESTAMP:
        if (argumentCount == 0 || op <= FUNCTION_TYPE_MYSQL_CURRENT_TIMESTAMP) {
          valid = mysqlFromTicks(nowUs, TSDB_TIME_PRECISION_MICRO, input[0].tz, &civil);
          if (!valid) break;
          if (op == FUNCTION_TYPE_MYSQL_CURDATE || op == FUNCTION_TYPE_MYSQL_CURRENT_DATE) {
            code = mysqlWriteFormat(output, row, &civil, "%Y-%m-%d", 8, scratch);
          } else if (op == FUNCTION_TYPE_MYSQL_CURTIME || op == FUNCTION_TYPE_MYSQL_CURRENT_TIME) {
            int32_t fsp = argumentCount ? (int32_t)mysqlInteger(&input[0], row) : 0;
            if (fsp < 0 || fsp > 6) return TSDB_CODE_FUNC_FUNTION_PARA_VALUE;
            char    buffer[32];
            int32_t length = snprintf(buffer, sizeof(buffer), "%02d:%02d:%02d", civil.hour, civil.minute, civil.second);
            if (fsp > 0) {
              char micro[8];
              snprintf(micro, sizeof(micro), "%06d", civil.microsecond);
              buffer[length++] = '.';
              memcpy(buffer + length, micro, (size_t)fsp);
              length += fsp;
            }
            code = mysqlWriteText(output, row, buffer, length, scratch);
          } else if (op == FUNCTION_TYPE_MYSQL_CURRENT_TIMESTAMP) {
            static const int64_t quantum[] = {1000000, 100000, 10000, 1000, 100, 10, 1};
            int32_t fsp = argumentCount ? (int32_t)mysqlInteger(&input[0], row) : 0;
            if (fsp < 0 || fsp > 6) return TSDB_CODE_FUNC_FUNTION_PARA_VALUE;
            int64_t truncatedUs = nowUs - nowUs % quantum[fsp];
            int64_t ticks = 0;
            TAOS_CHECK_RETURN(convertTimePrecisionChecked(truncatedUs, TSDB_TIME_PRECISION_MICRO, precision, &ticks));
            code = colDataSetVal(output->columnData, row, (char*)&ticks, false);
          } else {
            value = nowUs / 1000000;
            code = colDataSetVal(output->columnData, row, (char*)&value, false);
          }
          break;
        }
        if (GET_PARAM_TYPE(&input[0]) == TSDB_DATA_TYPE_TIMESTAMP) {
          int64_t rawTicks = mysqlInteger(&input[0], row);
          // Reject negative sub-microsecond values before precision conversion can truncate them to zero.
          if (rawTicks < 0) {
            valid = false;
            break;
          }
          int64_t micros = 0;
          TAOS_CHECK_RETURN(convertTimePrecisionChecked(rawTicks, input[0].columnData->info.precision,
                                                       TSDB_TIME_PRECISION_MICRO, &micros));
          code = mysqlWriteUnixTimestamp(output, row, micros);
          break;
        }
        /* Text UNIX_TIMESTAMP arguments follow the general date path below. */
        goto mysql_date_path;
      case FUNCTION_TYPE_MYSQL_FROM_DAYS:
        valid = mysqlNumericInteger(&input[0], row, &value) && tMysqlFromDayNumber(value, &civil);
        if (valid) code = mysqlWriteFormat(output, row, &civil, "%Y-%m-%d", 8, scratch);
        break;
      case FUNCTION_TYPE_MYSQL_FROM_UNIXTIME: {
        int64_t microseconds = 0;
        int32_t digits = 0;
        bool    secondCarry = false;
        valid = mysqlUnixSeconds(&input[0], row, &microseconds, &digits, &secondCarry);
        if (!valid) break;
        // MySQL rounds after converting integer seconds to local time. Carrying in
        // UTC instead would cross a DST transition and select a different offset.
        int64_t localTicks = microseconds - (secondCarry ? 1000000 : 0);
        valid = mysqlFromTicks(localTicks, TSDB_TIME_PRECISION_MICRO, input[0].tz, &civil);
        if (valid && secondCarry) valid = mysqlCarryCivilSecond(&civil);
        if (!valid) break;
        if (argumentCount == 2) {
          char    format[MYSQL_TEXT_CAP];
          int32_t length = 0;
          valid = mysqlText(&input[1], row, format, sizeof(format), &length, scratch, &code);
          if (valid) code = mysqlWriteFormat(output, row, &civil, format, length, scratch);
        } else {
          char    result[64];
          int32_t length = snprintf(result, sizeof(result), "%04d-%02d-%02d %02d:%02d:%02d", civil.year, civil.month,
                                    civil.day, civil.hour, civil.minute, civil.second);
          if (digits > 0) {
            char micro[8];
            snprintf(micro, sizeof(micro), "%06d", civil.microsecond);
            result[length++] = '.';
            memcpy(result + length, micro, (size_t)digits);
            length += digits;
          }
          code = mysqlWriteText(output, row, result, length, scratch);
        }
        break;
      }
      case FUNCTION_TYPE_MYSQL_STR_TO_DATE: {
        const char* text = NULL;
        int32_t textLen = 0;
        char    format[MYSQL_TEXT_CAP];
        int32_t formatLen = 0;
        valid = mysqlInputText(&input[0], row, &text, &textLen, scratch, &code);
        if (!valid) break;
        valid = mysqlText(&input[1], row, format, sizeof(format), &formatLen, scratch, &code);
        if (!valid) break;
        EMySqlTimeParseResult status = tMysqlParseCivilFormat(text, textLen, format, formatLen, &civil);
        valid = status == MYSQL_TIME_PARSE_OK;
        if (!valid) break;
        bool hasFraction = false;
        for (int32_t i = 0; i + 1 < formatLen; ++i) {
          if (format[i] == '%') {
            hasFraction |= format[i + 1] == 'f';
            ++i;
          }
        }
        const char* outputFormat =
            civil.hasDate ? (civil.hasTime ? (hasFraction ? "%Y-%m-%d %H:%i:%s.%f" : "%Y-%m-%d %H:%i:%s") : "%Y-%m-%d")
                          : (hasFraction ? "%H:%i:%s.%f" : "%H:%i:%s");
        code = mysqlWriteFormat(output, row, &civil, outputFormat, (int32_t)strlen(outputFormat), scratch);
        break;
      }
      case FUNCTION_TYPE_MYSQL_TIMESTAMPDIFF:
      case FUNCTION_TYPE_MYSQL_TIMESTAMPADD: {
        EMySqlTimeUnit unit = cachedUnit;
        if (!unitCached) {
          char    unitText[32];
          int32_t unitLength = 0;
          valid = mysqlText(&input[0], row, unitText, sizeof(unitText), &unitLength, scratch, &code);
          if (code != TSDB_CODE_SUCCESS) return code;
          unit = valid ? tMysqlParseTimeStampUnit(unitText) : MYSQL_UNIT_INVALID;
          if (unit == MYSQL_UNIT_INVALID) {
            valid = false;
            break;
          }
          if (input[0].numOfRows == 1) {
            unitCached = true;
            cachedUnit = unit;
          }
        }
        code = op == FUNCTION_TYPE_MYSQL_TIMESTAMPDIFF
                   ? mysqlTimestampDiffRow(input, row, unit, output, scratch, &valid)
                   : mysqlTimestampAddRow(input, row, unit, output, scratch, &valid);
        break;
      }
      case FUNCTION_TYPE_MYSQL_ADDTIME:
      case FUNCTION_TYPE_MYSQL_SUBTIME:
        code = mysqlAddTimeRow(input, row, op == FUNCTION_TYPE_MYSQL_SUBTIME, output, scratch, &valid);
        break;
      case FUNCTION_TYPE_MYSQL_SEC_TO_TIME: {
        int64_t secondsMicros = 0;
        valid = mysqlSecondsToMicros(&input[0], row, scratch, &code, &secondsMicros);
        if (valid) {
          char    buffer[32];
          int32_t length = mysqlFormatTimeValue(secondsMicros, buffer, sizeof(buffer));
          // Defensive: buffer[32] always fits the longest 19-byte TIME text, so a negative length is
          // unreachable; keep row-loop error semantics (row-level NULL) instead of aborting the query.
          if (length < 0) {
            valid = false;
            break;
          }
          code = mysqlWriteText(output, row, buffer, length, scratch);
        }
        break;
      }
      case FUNCTION_TYPE_MYSQL_CONVERT_TZ:
        // MySQL CONVERT_TZ: dt civil under from_tz -> UTC -> civil under to_tz. Any invalid input
        // (NULL argument, illegal dt, illegal timezone, year out of [1000,9999], overflow) yields
        // row-level NULL; only genuine resource errors propagate via `code`.
        code = mysqlConvertTzRow(input, row, output, scratch, &valid);
        break;
      case FUNCTION_TYPE_MYSQL_EXTRACT: {
        // Same lazy cache as TIMESTAMPDIFF: a constant unit is parsed once. An unknown unit stays INVALID, which
        // mysqlUnitValue turns into NULL, as before.
        EMySqlTimeUnit extractUnit = cachedUnit;
        if (!unitCached) {
          char    unitText[64];
          int32_t length = 0;
          valid = mysqlText(&input[0], row, unitText, sizeof(unitText), &length, scratch, &code);
          if (!valid) break;
          extractUnit = tMysqlParseTimeUnit(unitText);
          if (input[0].numOfRows == 1) {
            unitCached = true;
            cachedUnit = extractUnit;
          }
        }
        valid = mysqlCivil(&input[1], row, !mysqlUnitIsDate(extractUnit), &civil, scratch, &code, NULL) &&
                mysqlUnitValue(extractUnit, &civil, &value);
        if (valid) code = colDataSetVal(output->columnData, row, (char*)&value, false);
        break;
      }
      case FUNCTION_TYPE_MYSQL_TIME_FORMAT: {
        char    format[MYSQL_TEXT_CAP];
        int32_t formatLen = 0;
        valid = mysqlCivil(&input[0], row, true, &civil, scratch, &code, NULL);
        if (valid) valid = mysqlText(&input[1], row, format, sizeof(format), &formatLen, scratch, &code);
        if (valid) code = mysqlWriteTimeFormat(output, row, &civil, format, formatLen, scratch);
        break;
      }
      case FUNCTION_TYPE_MYSQL_GET_FORMAT: {
        char    typeText[32];
        char    regionText[64];
        int32_t typeLen = 0;
        int32_t regionLen = 0;
        valid = mysqlText(&input[0], row, typeText, sizeof(typeText), &typeLen, scratch, &code) &&
                mysqlText(&input[1], row, regionText, sizeof(regionText), &regionLen, scratch, &code);
        if (valid) {
          const char* format = mysqlGetFormatLookup(typeText, regionText);
          if (format == NULL) {
            valid = false;
          } else {
            code = mysqlWriteText(output, row, format, (int32_t)strlen(format), scratch);
          }
        }
        break;
      }
      case FUNCTION_TYPE_MYSQL_MAKETIME: {
        int64_t hour = 0;
        int64_t minute = 0;
        int64_t second = 0;
        int32_t microsecond = 0;
        bool    secondCarry = false;
        valid = mysqlMakeTimeValue(input, row, &hour, &minute, &second, &microsecond, &secondCarry);
        if (valid && (second < 0 || second > 60)) valid = false;
        if (valid && second == 60 && !secondCarry) valid = false;
        if (valid) {
          SMySqlCivilTime timeCivil = {.year = 1970, .month = 1, .day = 1, .hasDate = true, .hasTime = true};
          int64_t         timeMicros = ((hour * 3600 + minute * 60 + second) * 1000000LL) + microsecond;
          valid = mysqlCivilAddMicros(&timeCivil, timeMicros);
          int64_t ticks = 0;
          if (valid) valid = mysqlToTicks(&timeCivil, precision, input[0].tz, &ticks);
          if (valid) code = colDataSetVal(output->columnData, row, (char*)&ticks, false);
        }
        break;
      }
      case FUNCTION_TYPE_MYSQL_MAKEDATE: {
        int64_t year = 0;
        int64_t dayOfYear = 0;
        valid = mysqlNumericInRange(&input[0], row, 0, 9999) &&
                mysqlNumericInt64(&input[0], row, &year) && mysqlNumericInt64(&input[1], row, &dayOfYear);
        if (valid && (year < 0 || year > 9999 || dayOfYear <= 0)) valid = false;
        if (valid) {
          int32_t y = (int32_t)year;
          if (y < 100) y += y < 70 ? 2000 : 1900;
          int64_t base = tMysqlDayNumber(y, 1, 1);
          int64_t maxDay = tMysqlDayNumber(9999, 12, 31);
          if (base < 0 || dayOfYear > maxDay - base + 1 || !tMysqlFromDayNumber(base + dayOfYear - 1, &civil)) {
            valid = false;
          } else {
            int64_t ticks = 0;
            valid = mysqlToTicks(&civil, precision, input[0].tz, &ticks);
            if (valid) code = colDataSetVal(output->columnData, row, (char*)&ticks, false);
          }
        }
        break;
      }
      case FUNCTION_TYPE_MYSQL_DATE_ADD:
      case FUNCTION_TYPE_MYSQL_DATE_SUB:
      case FUNCTION_TYPE_MYSQL_SUBDATE:
      case FUNCTION_TYPE_MYSQL_ADDDATE: {
        bool     isTimestamp = GET_PARAM_TYPE(&input[0]) == TSDB_DATA_TYPE_TIMESTAMP;
        bool     hasInputTime = false;
        int32_t  subMicroNanos = 0;
        bool     hasPreferredOffset = false;
        int32_t  preferredOffset = 0;
        if (isTimestamp) {
          int64_t rawTicks = mysqlInteger(&input[0], row);
          int32_t inPrecision = input[0].columnData->info.precision;
          valid = mysqlFromTicksExact(rawTicks, inPrecision, input[0].tz, &civil, &subMicroNanos);
          if (valid) {
            hasPreferredOffset = mysqlOffsetAtTicks(rawTicks, inPrecision, &civil, &preferredOffset);
          }
        } else {
          valid = mysqlCivil(&input[0], row, false, &civil, scratch, &code, NULL);
          hasInputTime = civil.hasTime;
        }
        if (valid && !mysqlCivilCompleteDate(&civil)) valid = false;
        if (valid) {
          char     unitBuffer[32];
          const char* unitName = NULL;
          bool     daysForm = (op == FUNCTION_TYPE_MYSQL_SUBDATE || op == FUNCTION_TYPE_MYSQL_ADDDATE) && argumentCount == 2;
          if (daysForm) {
            unitName = "DAY";
          } else {
            int32_t unitLen = 0;
            valid = mysqlText(&input[2], row, unitBuffer, sizeof(unitBuffer), &unitLen, scratch, &code);
            if (valid) unitName = unitBuffer;
          }
          EMySqlTimeUnit unit = tMysqlParseTimeUnit(unitName);
          if (valid && unit == MYSQL_UNIT_INVALID) valid = false;
          if (valid) {
            const SMySqlIntervalSpec* spec = &kMySqlIntervalSpecs[unit];
            int64_t months = 0;
            int64_t micros = 0;
            int64_t value = 0;
            if (spec->fields > 1) {
              char    text[MYSQL_TEXT_CAP];
              int32_t textLen = 0;
              valid = mysqlIntervalExprText(&input[1], row, text, sizeof(text), &textLen, scratch, &code);
              if (valid) valid = mysqlParseCompositeInterval(text, textLen, spec, &value);
              if (valid) {
                if (spec->isMonth) {
                  months = value;
                } else {
                  micros = value;
                }
              }
            } else {
              valid = mysqlSingleIntervalValue(&input[1], row, unit, scratch, &code, &value);
              if (valid) {
                if (spec->isMonth) {
                  months = value;
                } else {
                  micros = value;
                }
              }
            }
            if (valid && (op == FUNCTION_TYPE_MYSQL_DATE_SUB || op == FUNCTION_TYPE_MYSQL_SUBDATE)) {
              if (spec->isMonth) {
                valid = mysqlCheckedNeg(months, &months);
              } else {
                valid = mysqlCheckedNeg(micros, &micros);
              }
            }
            if (valid) {
              if (spec->isMonth) {
                valid = mysqlCivilAddMonths(&civil, months);
              } else {
                valid = mysqlCivilAddMicros(&civil, micros);
              }
            }
            if (valid) {
              if (isTimestamp) {
                int32_t outPrecision = input[0].columnData->info.precision;
                int64_t ticks = 0;
                valid = mysqlToTicksExact(&civil, outPrecision, input[0].tz, hasPreferredOffset, preferredOffset,
                                          &ticks);
                if (valid && subMicroNanos != 0) {
                  if (ticks > INT64_MAX - subMicroNanos) {
                    valid = false;
                  } else {
                    ticks += subMicroNanos;
                  }
                }
                if (valid) code = colDataSetVal(output->columnData, row, (char*)&ticks, false);
              } else {
                bool    dateOnly = !hasInputTime && spec->dateOnly;
                char    result[64];
                int32_t len = 0;
                if (dateOnly) {
                  len = snprintf(result, sizeof(result), "%04d-%02d-%02d", civil.year, civil.month, civil.day);
                } else {
                  len = snprintf(result, sizeof(result), "%04d-%02d-%02d %02d:%02d:%02d", civil.year, civil.month,
                                 civil.day, civil.hour, civil.minute, civil.second);
                  if (len > 0 && civil.microsecond != 0) {
                    len += snprintf(result + len, sizeof(result) - len, ".%06d", civil.microsecond);
                  }
                }
                if (len < 0 || len >= (int32_t)sizeof(result)) {
                  valid = false;
                } else {
                  code = mysqlWriteText(output, row, result, len, scratch);
                }
              }
            }
          }
        }
        break;
      }
      case FUNCTION_TYPE_MYSQL_TIMESTAMP: {
        // Reject time-only expr1; TIMESTAMP columns, DATE/DATETIME text and offsets go through mysqlCivil.
        valid = mysqlCivil(&input[0], row, false, &civil, scratch, &code, NULL);
        if (!valid) break;
        int64_t deltaUs = 0;
        if (argumentCount == 2) {
          valid = mysqlTimestampDelta(&input[1], row, &deltaUs, scratch, &code);
          if (!valid) break;
        }
        SMySqlCivilTime result = {0};
        valid = mysqlTimestampResult(&civil, deltaUs, &result);
        if (valid) code = mysqlWriteTimestamp(output, row, &result, scratch);
        break;
      }
      default:
      mysql_date_path:
        valid = mysqlCivil(&input[0], row,
                           op == FUNCTION_TYPE_MYSQL_HOUR || op == FUNCTION_TYPE_MYSQL_MINUTE ||
                               op == FUNCTION_TYPE_MYSQL_SECOND || op == FUNCTION_TYPE_MYSQL_MICROSECOND ||
                               // TIME_TO_SEC must accept '[-]HH:MM:SS[.ffffff]' where hours can
                               // exceed 23; the shared parser already clips at +/-838:59:59.
                               op == FUNCTION_TYPE_MYSQL_TIME_TO_SEC,
                           &civil, scratch, &code,
                           op == FUNCTION_TYPE_MYSQL_UNIX_TIMESTAMP ? &offsetInstant : NULL);
        if (!valid) break;
        int64_t dayNumber = tMysqlDayNumber(civil.year, civil.month, civil.day);
        switch (op) {
          case FUNCTION_TYPE_MYSQL_DATEDIFF: {
            SMySqlCivilTime second;
            valid = mysqlCivil(&input[1], row, false, &second, scratch, &code, NULL);
            if (!valid) break;
            int64_t secondNumber = tMysqlDayNumber(second.year, second.month, second.day);
            valid = dayNumber >= 0 && secondNumber >= 0;
            value = dayNumber - secondNumber;
            break;
          }
          case FUNCTION_TYPE_MYSQL_DATE_FORMAT: {
            char    format[MYSQL_TEXT_CAP];
            int32_t length = 0;
            valid = mysqlText(&input[1], row, format, sizeof(format), &length, scratch, &code);
            if (valid) code = mysqlWriteFormat(output, row, &civil, format, length, scratch);
            break;
          }
          case FUNCTION_TYPE_MYSQL_DAY:
          case FUNCTION_TYPE_MYSQL_DAYOFMONTH:
            value = civil.day;
            break;
          case FUNCTION_TYPE_MYSQL_DAYNAME:
            valid = dayNumber >= 0;
            if (valid) code = mysqlWriteFormat(output, row, &civil, "%W", 2, scratch);
            break;
          case FUNCTION_TYPE_MYSQL_DAYOFYEAR:
            valid = dayNumber >= 0;
            value = dayNumber - tMysqlDayNumber(civil.year, 1, 1) + 1;
            break;
          case FUNCTION_TYPE_MYSQL_LAST_DAY: {
            // Return the last calendar day of the input month as 'YYYY-MM-DD'. mysqlDaysInMonth already
            // encodes the leap-year rule (year 0 is non-leap). Invalid dates (day > daysInMonth) are
            // rejected by mysqlCivil above and surface as a row NULL via the !valid path at loop end.
            char    result[16];
            int32_t len = snprintf(result, sizeof(result), "%04d-%02d-%02d", civil.year, civil.month,
                                   mysqlDaysInMonth(civil.year, civil.month));
            code = mysqlWriteText(output, row, result, len, scratch);
            break;
          }
          case FUNCTION_TYPE_MYSQL_HOUR:
            value = civil.hour;
            break;
          case FUNCTION_TYPE_MYSQL_MICROSECOND:
            value = civil.microsecond;
            break;
          case FUNCTION_TYPE_MYSQL_MINUTE:
            value = civil.minute;
            break;
          case FUNCTION_TYPE_MYSQL_MONTH:
            value = civil.month;
            break;
          case FUNCTION_TYPE_MYSQL_MONTHNAME:
            valid = civil.month >= 1 && civil.month <= 12;
            if (valid) code = mysqlWriteFormat(output, row, &civil, "%M", 2, scratch);
            break;
          case FUNCTION_TYPE_MYSQL_QUARTER:
            value = (civil.month + 2) / 3;
            break;
          case FUNCTION_TYPE_MYSQL_SECOND:
            value = civil.second;
            break;
          case FUNCTION_TYPE_MYSQL_TO_DAYS:
            valid = dayNumber >= 0;
            value = dayNumber;
            break;
          case FUNCTION_TYPE_MYSQL_TO_SECONDS:
            valid = dayNumber >= 0;
            value = dayNumber * 86400 + civil.hour * 3600 + civil.minute * 60 + civil.second;
            break;
          case FUNCTION_TYPE_MYSQL_TIME_TO_SEC:
            // MySQL TIME_TO_SEC converts only the time portion; a DATETIME input
            // ignores its date part. The declared return type is BIGINT, so the
            // parsed microseconds are intentionally discarded here.
            value = civil.hour * 3600 + civil.minute * 60 + civil.second;
            // The parser stores a leading '-' in negativeTime instead of negating
            // the fields, so apply the sign to the total seconds explicitly.
            if (civil.negativeTime) value = -value;
            break;
          case FUNCTION_TYPE_MYSQL_UNIX_TIMESTAMP: {
            int64_t ticks = 0;
            if (offsetInstant.parsed) {
              ticks = offsetInstant.ticks;
            } else {
              bool    hasPreferredOffset = false;
              int32_t preferredOffset = 0;
              if (GET_PARAM_TYPE(&input[0]) == TSDB_DATA_TYPE_TIMESTAMP) {
                int64_t rawTicks = mysqlInteger(&input[0], row);
                hasPreferredOffset = mysqlOffsetAtTicks(rawTicks, input[0].columnData->info.precision, &civil,
                                                        &preferredOffset);
              }
              valid = mysqlToTicksExact(&civil, TSDB_TIME_PRECISION_MICRO, input[0].tz, hasPreferredOffset,
                                        preferredOffset, &ticks);
            }
            if (valid) code = mysqlWriteUnixTimestamp(output, row, ticks);
            break;
          }
          case FUNCTION_TYPE_MYSQL_YEAR:
            value = civil.year;
            break;
          case FUNCTION_TYPE_MYSQL_YEARWEEK: {
            int64_t modeValue = argumentCount == 2 ? mysqlInteger(&input[1], row) : 0;
            int32_t year = 0;
            int32_t week = 0;
            if (modeValue < 0 || modeValue > 7) return TSDB_CODE_FUNC_FUNTION_PARA_VALUE;
            int32_t mode = (int32_t)modeValue;
            valid = dayNumber >= 0 && tMysqlWeekYearAndNumber(&civil, mode | 2, &year, &week);
            value = year < 0 ? (int64_t)(uint32_t)(year * 100 + week) : year * 100 + week;
            break;
          }
          default:
            return TSDB_CODE_FUNC_FUNTION_PARA_VALUE;
        }
        if (!valid || code != TSDB_CODE_SUCCESS) break;
        if (op != FUNCTION_TYPE_MYSQL_DATE_FORMAT && op != FUNCTION_TYPE_MYSQL_DAYNAME &&
            op != FUNCTION_TYPE_MYSQL_MONTHNAME && op != FUNCTION_TYPE_MYSQL_LAST_DAY &&
            op != FUNCTION_TYPE_MYSQL_UNIX_TIMESTAMP) {
          code = colDataSetVal(output->columnData, row, (char*)&value, false);
        }
        break;
    }
    if (code != TSDB_CODE_SUCCESS) return code;
    if (!valid) colDataSetNULL(output->columnData, row);
  }
  output->numOfRows = rows;
  return TSDB_CODE_SUCCESS;
}

int32_t mysqlTimeFunction(SScalarParam* input, int32_t inputNum, SScalarParam* output) {
  SMySqlTimeScratch scratch = {0};
  int32_t           code = mysqlTimeFunctionImpl(input, inputNum, output, &scratch);
  taosMemoryFree(scratch.formatBuffer);
  taosMemoryFree(scratch.textBuffer);
  taosMemoryFree(scratch.ncharBuffer);
  // The scratch is stack-allocated; release any IANA timezone_t cached by CONVERT_TZ so the
  // tzalloc'd memory does not leak across function invocations.
  if (scratch.zoneZone[0] != NULL) {
    tzfree(scratch.zoneZone[0]);
    scratch.zoneZone[0] = NULL;
  }
  if (scratch.zoneZone[1] != NULL) {
    tzfree(scratch.zoneZone[1]);
    scratch.zoneZone[1] = NULL;
  }
  return code;
}

// Period YYMM / YYYYMM to a month ordinal (year * 12 + month - 1).
// Returns false for a period MySQL rejects: 0, a negative value, or a month part outside 1..12. Those fail the
// statement. A year above 9999 is a valid period (MySQL 9.7.4: PERIOD_DIFF(1000001, 202401) is 95712); period <= INT64_MAX
// keeps year * 12 below INT64_MAX, so it needs no cap here.
static bool mysqlPeriodToMonths(int64_t period, int64_t* months) {
  if (period <= 0) return false;
  int64_t year = period / 100;
  int64_t month = period % 100;
  if (month < 1 || month > 12) return false;
  if (year < 70) {
    year += 2000;
  } else if (year < 100) {
    year += 1900;
  }
  *months = year * 12 + month - 1;
  return true;
}

// Month ordinal back to YYYYMM; years below 100 fall into the same two-digit mapping MySQL uses.
static bool mysqlMonthsToPeriod(int64_t months, int64_t* period) {
  if (months < 0) return false;
  if (months == 0) {
    *period = 0;  // MySQL: month ordinal 0 maps back to period 0, not 200001
    return true;
  }
  int64_t year = months / 12;
  if (year > 9999) return false;
  if (year < 100) year += year < 70 ? 2000 : 1900;
  *period = year * 100 + months % 12 + 1;
  return true;
}

// PERIOD_ADD(P, N) and PERIOD_DIFF(P1, P2). No hidden runtime parameters.
// An invalid period makes the statement fail, as MySQL error 1210 does. A value that cannot be read as an integer, and a
// PERIOD_ADD result outside the supported range (month ordinal below 0, year above 9999, or N outside INT32), only
// makes that row NULL: the inputs are valid, the result just does not fit.
static int32_t mysqlPeriodFunction(SScalarParam* input, int32_t inputNum, SScalarParam* output, bool diff) {
  if (inputNum != 2) return TSDB_CODE_FUNC_FUNTION_PARA_NUM;
  int32_t rows = 1;
  for (int32_t i = 0; i < 2; ++i) {
    if (input[i].numOfRows == 0) {
      output->numOfRows = 0;
      return TSDB_CODE_SUCCESS;
    }
    if (input[i].numOfRows > rows) rows = input[i].numOfRows;
  }
  for (int32_t row = 0; row < rows; ++row) {
    if (colDataIsNull_s(input[0].columnData, mysqlRow(&input[0], row)) ||
        colDataIsNull_s(input[1].columnData, mysqlRow(&input[1], row))) {
      colDataSetNULL(output->columnData, row);
      continue;
    }
    int64_t first = 0;
    int64_t second = 0;
    if (!mysqlNumericInteger(&input[0], row, &first) || !mysqlNumericInteger(&input[1], row, &second)) {
      colDataSetNULL(output->columnData, row);
      continue;
    }
    // An invalid period fails the whole statement. Past that check, a PERIOD_ADD result that does not fit is a row NULL.
    int64_t months = 0;
    int64_t otherMonths = 0;
    if (!mysqlPeriodToMonths(first, &months)) return TSDB_CODE_FUNC_FUNTION_PARA_VALUE;
    if (diff && !mysqlPeriodToMonths(second, &otherMonths)) return TSDB_CODE_FUNC_FUNTION_PARA_VALUE;
    int64_t value = 0;
    if (diff) {
      value = months - otherMonths;
    } else if (second < INT32_MIN || second > INT32_MAX || !mysqlMonthsToPeriod(months + second, &value)) {
      colDataSetNULL(output->columnData, row);
      continue;
    }
    int32_t code = colDataSetVal(output->columnData, row, (char*)&value, false);
    if (code != TSDB_CODE_SUCCESS) return code;
  }
  output->numOfRows = rows;
  return TSDB_CODE_SUCCESS;
}

int32_t mysqlPeriodAddFunction(SScalarParam* input, int32_t inputNum, SScalarParam* output) {
  return mysqlPeriodFunction(input, inputNum, output, false);
}

int32_t mysqlPeriodDiffFunction(SScalarParam* input, int32_t inputNum, SScalarParam* output) {
  return mysqlPeriodFunction(input, inputNum, output, true);
}

int32_t sysdateFunction(SScalarParam* input, int32_t inputNum, SScalarParam* output) {
  if (inputNum < 1 || inputNum > 3) return TSDB_CODE_FUNC_FUNTION_PARA_NUM;
  int32_t precision = (int32_t)mysqlInteger(&input[inputNum - 1], 0);
  // Parameters are [fsp?] [pseudo column] precision; the pseudo column has no data type.
  int32_t fsp = 0;
  int32_t rows = input[inputNum - 1].numOfRows;
  if (inputNum >= 2) {
    if (GET_PARAM_TYPE(&input[0]) != TSDB_DATA_TYPE_NULL) {
      fsp = (int32_t)mysqlInteger(&input[0], 0);
      rows = input[inputNum - 2].numOfRows;
    } else {
      rows = input[0].numOfRows;
    }
  }
  if (fsp < 0 || fsp > 6) return TSDB_CODE_FUNC_FUNTION_PARA_VALUE;

  int32_t digits = 9;
  if (precision == TSDB_TIME_PRECISION_MILLI) {
    digits = 3;
  } else if (precision == TSDB_TIME_PRECISION_MICRO) {
    digits = 6;
  }
  int64_t quantum = 1;
  for (int32_t i = fsp; i < digits; ++i) quantum *= 10;

  // SYSDATE reads the clock on every row; it must not share the statement snapshot.
  for (int32_t row = 0; row < rows; ++row) {
    int64_t ts = taosGetTimestamp(precision);
    if (quantum > 1) ts -= ts % quantum;
    int32_t code = colDataSetVal(output->columnData, row, (char*)&ts, false);
    if (code != TSDB_CODE_SUCCESS) return code;
  }
  output->numOfRows = rows;
  return TSDB_CODE_SUCCESS;
}