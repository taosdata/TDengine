/*
 * Copyright (c) 2021 TAOS Data, Inc. <jhtao@taosdata.com>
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

#include <math.h>
#include <stdint.h>
#include "cJSON.h"
#include "crypt.h"
#include "decimal.h"
#include "filter.h"
#include "function.h"
#include "functionMgt.h"
#include "osSocket.h"
#include "osThread.h"
#include "scalar.h"
#include "sclInt.h"
#include "sclvector.h"
#include "streamMsg.h"
#include "tbase64.h"
#include "tcompare.h"
#include "tdatablock.h"
#include "tdef.h"
#include "tjson.h"
#include "tglobal.h"
#include "thash.h"
#include "totp.h"
#include "ttime.h"

typedef float (*_float_fn)(float);
typedef float (*_float_fn_2)(float, float);
typedef double (*_double_fn)(double);
typedef double (*_double_fn_2)(double, double);
typedef int (*_conv_fn)(int);
typedef void (*_trim_space_fn)(char *, char *, int32_t, int32_t, void *);
typedef int32_t (*_trim_fn)(char *, char *, char *, int32_t, int32_t, void *);
typedef int32_t (*_len_fn)(char *, int32_t, void *, void *);

enum { SCALAR_HISTOGRAM_MAX_BINS_NUM = 1000 };

static uint32_t streamDerivativeDurationChar(const char *data, int32_t width, int32_t index) {
  if (width == 1) return (uint8_t)varDataVal(data)[index];
  uint32_t ch = 0;
  memcpy(&ch, varDataVal(data) + index * width, width);
  return ch;
}

// Return source-precision ticks without truncation, calendar units or overflow.
const char* scalarStreamDerivativeDuration(const char *data, int8_t type, int32_t precision, int64_t *ticks) {
  if (IS_INTEGER_TYPE(type)) {
    if (IS_UNSIGNED_NUMERIC_TYPE(type)) {
      uint64_t value = 0;
      GET_TYPED_DATA(value, uint64_t, type, data, 0);
      if (value > INT64_MAX) return "duration overflows INT64 ticks";
      *ticks = (int64_t)value;
    } else {
      GET_TYPED_DATA(*ticks, int64_t, type, data, 0);
    }
    return *ticks >= TSDB_TICK_PER_SECOND(precision) ? NULL : "duration is less than one second";
  }

  int32_t width = type == TSDB_DATA_TYPE_NCHAR ? TSDB_NCHAR_SIZE : 1;
  int32_t bytes = varDataLen(data);
  int32_t length = bytes / width;
  if (bytes % width != 0 || length < 2) return "expected a positive integer and fixed duration unit";
  int64_t nanos = 0;
  switch (streamDerivativeDurationChar(data, width, length - 1)) {
    case 'b':
      nanos = 1;
      break;
    case 'u':
      nanos = 1000;
      break;
    case 'a':
      nanos = 1000000;
      break;
    case 's':
      nanos = 1000000000;
      break;
    case 'm':
      nanos = INT64_C(60) * 1000000000;
      break;
    case 'h':
      nanos = INT64_C(3600) * 1000000000;
      break;
    case 'd':
      nanos = INT64_C(86400) * 1000000000;
      break;
    case 'w':
      nanos = INT64_C(604800) * 1000000000;
      break;
    default:
      return "unsupported duration unit";
  }
  int64_t nanosPerTick = INT64_C(1000000000) / TSDB_TICK_PER_SECOND(precision);
  int32_t digits = length - 1;
  // Discard only exact trailing zeroes when the unit is finer than the DB.
  // This also accepts large decimal nanosecond strings whose final ticks fit.
  for (int64_t divisor = nanosPerTick / nanos; divisor > 1; divisor /= 10) {
    if (digits == 0 || streamDerivativeDurationChar(data, width, digits - 1) != '0') {
      return "duration is not exactly representable at source precision";
    }
    --digits;
  }
  int64_t multiplier = TMAX(INT64_C(1), nanos / nanosPerTick);
  int64_t value = 0;
  for (int32_t i = 0; i < digits; ++i) {
    uint32_t ch = streamDerivativeDurationChar(data, width, i);
    if (ch < '0' || ch > '9') return "expected a positive integer before the unit";
    if (value > (INT64_MAX / multiplier - (ch - '0')) / 10) return "duration overflows INT64 ticks";
    value = value * 10 + ch - '0';
  }
  *ticks = value * multiplier;
  return *ticks >= TSDB_TICK_PER_SECOND(precision) ? NULL : "duration is less than one second";
}

// Escape the source value so malformed tags cannot inject extra log lines.
static void streamDerivativeValueText(SColumnInfoData* pCol, int32_t row, char* buf, int32_t size) {
  if (colDataIsNull_s(pCol, row)) {
    tstrncpy(buf, "NULL", size);
    return;
  }
  const char* data = colDataGetData(pCol, row);
  int8_t type = pCol->info.type;
  if (IS_UNSIGNED_NUMERIC_TYPE(type)) {
    uint64_t value = 0;
    GET_TYPED_DATA(value, uint64_t, type, data, 0);
    (void)snprintf(buf, size, "%" PRIu64, value);
  } else if (IS_INTEGER_TYPE(type)) {
    int64_t value = 0;
    GET_TYPED_DATA(value, int64_t, type, data, 0);
    (void)snprintf(buf, size, "%" PRId64, value);
  } else {
    int32_t width = type == TSDB_DATA_TYPE_NCHAR ? TSDB_NCHAR_SIZE : 1;
    int32_t count = varDataLen(data) / width;
    int32_t offset = 0;
    for (int32_t i = 0; i < count && offset + 12 < size; ++i) {
      uint32_t ch = streamDerivativeDurationChar(data, width, i);
      if (ch >= ' ' && ch <= '~' && ch != '\\') {
        buf[offset++] = (char)ch;
      } else {
        int32_t written = snprintf(buf + offset, size - offset, "\\u%04x", ch);
        if (written < 0 || written >= size - offset) break;
        offset += written;
      }
      if (i + 1 < count && offset + 12 >= size) {
        tstrncpy(buf + offset, "...", size - offset);
        return;
      }
    }
    buf[offset] = 0;
  }
}

static void logStreamDerivativeTag(SScalarParam* pInput, int32_t inputNum, int32_t row, const char* reason) {
  char value[256] = {0};
  streamDerivativeValueText(pInput[0].columnData, row, value, sizeof(value));
  if (inputNum >= 6) {
    const char* tag = colDataGetData(pInput[3].columnData, 0);
    const char* stream = colDataGetData(pInput[4].columnData, 0);
    const char* point = colDataGetData(pInput[5].columnData, pInput[5].numOfRows == 1 ? 0 : row);
    sclError("stream DERIVATIVE invalid time_interval, stream:%.*s, point:%.*s, tag:%.*s, value:%s, reason:%s; returning NULL",
             (int)varDataLen(stream), varDataVal(stream), (int)varDataLen(point), varDataVal(point),
             (int)varDataLen(tag), varDataVal(tag), value, reason);
  } else {
    // Retain execution compatibility with plans created before diagnostic arguments.
    sclError("stream DERIVATIVE invalid time_interval, value:%s, reason:%s; returning NULL", value, reason);
  }
}

struct SStreamDerivativeLogState {
  TdThreadMutex lock;
  SHashObj*     pInvalidTags;
};

enum { STREAM_DERIVATIVE_LOG_MAX_ENTRIES = 1024 };

int32_t scalarCreateStreamDerivativeLogState(SStreamDerivativeLogState** ppState) {
  SStreamDerivativeLogState* pState = taosMemoryCalloc(1, sizeof(*pState));
  if (pState == NULL) return terrno;
  pState->pInvalidTags = taosHashInit(16, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), true, HASH_NO_LOCK);
  if (pState->pInvalidTags == NULL) {
    taosMemoryFree(pState);
    return terrno;
  }
  int32_t code = taosThreadMutexInit(&pState->lock, NULL);
  if (code != TSDB_CODE_SUCCESS) {
    taosHashCleanup(pState->pInvalidTags);
    taosMemoryFree(pState);
    return code;
  }
  *ppState = pState;
  return TSDB_CODE_SUCCESS;
}

void scalarDestroyStreamDerivativeLogState(SStreamDerivativeLogState* pState) {
  if (pState == NULL) return;
  taosHashCleanup(pState->pInvalidTags);
  (void)taosThreadMutexDestroy(&pState->lock);
  taosMemoryFree(pState);
}

// Bound diagnostic retention when points retire without a subsequent valid
// calculation. Evicted configurations can report again if encountered later.
// History rounds and realtime snapshots have independent keys; execution slots
// share the lock and neither values nor keys are borrowed.
static bool streamDerivativeShouldLog(SScalarParam* pInput, int32_t inputNum, int32_t row, bool invalid) {
  const SStreamRuntimeFuncInfo* pRuntime = pInput[0].param;
  if (inputNum < 6 || pRuntime == NULL || pRuntime->pDerivativeLogState == NULL) return invalid;
  SStreamDerivativeLogState* pState = pRuntime->pDerivativeLogState;
  struct {
    char sessionId[sizeof(pRuntime->sessionId)];
    char epoch[sizeof(pRuntime->derivativeLogEpoch)];
    char point[TSDB_TABLE_NAME_LEN];
    char tag[TSDB_COL_NAME_LEN];
  } key = {0};
  memcpy(key.sessionId, &pRuntime->sessionId, sizeof(key.sessionId));
  int64_t epoch = tStreamDerivativeLogEpoch(pRuntime);
  memcpy(key.epoch, &epoch, sizeof(key.epoch));
  const char* tag = colDataGetData(pInput[3].columnData, 0);
  const char* point = colDataGetData(pInput[5].columnData, pInput[5].numOfRows == 1 ? 0 : row);
  if (tag == NULL || point == NULL || varDataLen(tag) >= sizeof(key.tag) || varDataLen(point) >= sizeof(key.point)) {
    return invalid;
  }
  memcpy(key.tag, varDataVal(tag), varDataLen(tag));
  memcpy(key.point, varDataVal(point), varDataLen(point));
  if (taosThreadMutexLock(&pState->lock) != TSDB_CODE_SUCCESS) return invalid;
  char* pOld = taosHashGet(pState->pInvalidTags, &key, sizeof(key));
  bool report = invalid;
  if (!invalid) {
    if (pOld != NULL) {
      int32_t code = taosHashRemove(pState->pInvalidTags, &key, sizeof(key));
      if (code != TSDB_CODE_SUCCESS) {
        sclError("failed to remove stream DERIVATIVE diagnostic, code:%s", tstrerror(code));
      }
    }
  } else {
    SColumnInfoData* pCol = pInput[0].columnData;
    bool isNull = colDataIsNull_s(pCol, row);
    const char* data = isNull ? NULL : colDataGetData(pCol, row);
    int32_t bytes = isNull ? 0 : (IS_VAR_DATA_TYPE(pCol->info.type) ? varDataTLen(data) : pCol->info.bytes);
    if (pOld != NULL && taosHashGetValueSize(pOld) == bytes + 2 && pOld[0] == pCol->info.type &&
        pOld[1] == isNull && (bytes == 0 || memcmp(pOld + 2, data, bytes) == 0)) {
      report = false;
    } else {
      char* pValue = taosMemoryMalloc(bytes + 2);
      if (pValue != NULL) {
        pValue[0] = pCol->info.type;
        pValue[1] = isNull;
        if (bytes > 0) memcpy(pValue + 2, data, bytes);
        int32_t code = TSDB_CODE_SUCCESS;
        if (pOld == NULL && taosHashGetSize(pState->pInvalidTags) >= STREAM_DERIVATIVE_LOG_MAX_ENTRIES) {
          void* pVictim = taosHashIterate(pState->pInvalidTags, NULL);
          if (pVictim != NULL) {
            char victimKey[sizeof(key)];
            memcpy(victimKey, taosHashGetKey(pVictim, NULL), sizeof(victimKey));
            taosHashCancelIterate(pState->pInvalidTags, pVictim);
            code = taosHashRemove(pState->pInvalidTags, victimKey, sizeof(victimKey));
            if (code != TSDB_CODE_SUCCESS) {
              sclError("failed to evict stream DERIVATIVE diagnostic, code:%s", tstrerror(code));
            }
          }
        }
        // Cache admission failures are diagnostic-only; the SQL result does
        // not depend on retaining this configuration.
        if (code == TSDB_CODE_SUCCESS) {
          code = taosHashPut(pState->pInvalidTags, &key, sizeof(key), pValue, bytes + 2);
          if (code != TSDB_CODE_SUCCESS) {
            sclError("failed to cache stream DERIVATIVE diagnostic, code:%s", tstrerror(code));
          }
        }
        taosMemoryFree(pValue);
      }
    }
  }
  (void)taosThreadMutexUnlock(&pState->lock);
  return report;
}

// Only generated for stream DERIVATIVE tag arguments. Ordinary DERIVATIVE is unchanged.
int32_t streamDerivativeFactorFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  if (pInput[2].numOfRows == 0) {
    pOutput->numOfRows = 0;
    return TSDB_CODE_SUCCESS;
  }
  int32_t precision = 0;
  GET_TYPED_DATA(precision, int32_t, pInput[1].columnData->info.type, pInput[1].columnData->pData, 0);
  if (precision < TSDB_TIME_PRECISION_MILLI || precision > TSDB_TIME_PRECISION_NANO) {
    return TSDB_CODE_FUNC_FUNTION_PARA_VALUE;
  }
  bool preScaled = false;
  if (inputNum == 7) {
    int32_t flag = 0;
    GET_TYPED_DATA(flag, int32_t, pInput[6].columnData->info.type, pInput[6].columnData->pData, 0);
    preScaled = flag != 0;
  }
  SColumnInfoData *input = pInput[0].columnData;
  SColumnInfoData *rates = pInput[2].columnData;
  int32_t          rows = TMAX(pInput[0].numOfRows, pInput[2].numOfRows);
  bool             reported = false;
  int64_t          ticks = 0;
  const char*      reason = NULL;
  for (int32_t i = 0; i < rows; ++i) {
    int32_t tagRow = pInput[0].numOfRows == 1 ? 0 : i;
    int32_t rateRow = pInput[2].numOfRows == 1 ? 0 : i;
    bool report = false;
    // A single-row tag is broadcast over the rate vector; parse it only once.
    if (i == 0 || pInput[0].numOfRows != 1) {
      ticks = 0;
      reason = colDataIsNull_s(input, tagRow)
                   ? "NULL duration tag"
                   : scalarStreamDerivativeDuration(colDataGetData(input, tagRow), input->info.type, precision, &ticks);
      report = streamDerivativeShouldLog(pInput, inputNum, tagRow, reason != NULL);
    }
    if (reason != NULL) {
      colDataSetNULL(pOutput->columnData, i);
      if (!reported && report) {
        logStreamDerivativeTag(pInput, inputNum, tagRow, reason);
        reported = true;
      }
    } else if (colDataIsNull_s(rates, rateRow)) {
      colDataSetNULL(pOutput->columnData, i);
    } else {
      double rate = 0;
      GET_TYPED_DATA(rate, double, rates->info.type, colDataGetData(rates, rateRow), 0);
      // Older stored plans supply a per-second rate. New plans apply the
      // frozen unit inside DERIVATIVE, before rounding and negative filtering.
      if (!preScaled) rate *= (double)ticks / TSDB_TICK_PER_SECOND(precision);
      if (isinf(rate) || isnan(rate)) {
        colDataSetNULL(pOutput->columnData, i);
        continue;
      }
      int32_t code = colDataSetVal(pOutput->columnData, i, (const char *)&rate, false);
      if (code != TSDB_CODE_SUCCESS) return code;
    }
  }
  pOutput->numOfRows = rows;
  return TSDB_CODE_SUCCESS;
}

/** Math functions **/
static double tlog(double v) { return log(v); }

static double tlog2(double v, double base) {
  double a = log(v);
  double b = log(base);
  if (isnan(a) || isinf(a)) {
    return a;
  } else if (isnan(b) || isinf(b)) {
    return b;
  } else if (b == 0) {
    return INFINITY;
  } else {
    return a / b;
  }
}

// Use the C library log10() rather than log(v)/log(10.0): the latter loses the
// last bit for powers of ten (e.g. 2.9999999999999996 instead of 3.0), which
// diverges from MySQL's LOG10(). NULL handling for 0/negative/NaN/Inf is done
// by doScalarFunctionUnique() via isinf()/isnan() checks.
static double tlog10(double v) { return log10(v); }

static double degrees(double v) { return v * M_1_PI * 180.0; }

static double radians(double v) { return v / 180.0 * M_PI; }

int32_t absFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  SColumnInfoData *pInputData = pInput->columnData;
  SColumnInfoData *pOutputData = pOutput->columnData;

  int32_t type = GET_PARAM_TYPE(pInput);

  switch (type) {
    case TSDB_DATA_TYPE_FLOAT: {
      float *in = (float *)pInputData->pData;
      float *out = (float *)pOutputData->pData;
      for (int32_t i = 0; i < pInput->numOfRows; ++i) {
        if (colDataIsNull_s(pInputData, i)) {
          colDataSetNULL(pOutputData, i);
          continue;
        }
        out[i] = (in[i] >= 0) ? in[i] : -in[i];
      }
      break;
    }

    case TSDB_DATA_TYPE_DOUBLE: {
      double *in = (double *)pInputData->pData;
      double *out = (double *)pOutputData->pData;
      for (int32_t i = 0; i < pInput->numOfRows; ++i) {
        if (colDataIsNull_s(pInputData, i)) {
          colDataSetNULL(pOutputData, i);
          continue;
        }
        out[i] = (in[i] >= 0) ? in[i] : -in[i];
      }
      break;
    }

    case TSDB_DATA_TYPE_TINYINT: {
      int8_t *in = (int8_t *)pInputData->pData;
      int8_t *out = (int8_t *)pOutputData->pData;
      for (int32_t i = 0; i < pInput->numOfRows; ++i) {
        if (colDataIsNull_s(pInputData, i)) {
          colDataSetNULL(pOutputData, i);
          continue;
        }
        out[i] = (in[i] >= 0) ? in[i] : -in[i];
      }
      break;
    }

    case TSDB_DATA_TYPE_SMALLINT: {
      int16_t *in = (int16_t *)pInputData->pData;
      int16_t *out = (int16_t *)pOutputData->pData;
      for (int32_t i = 0; i < pInput->numOfRows; ++i) {
        if (colDataIsNull_s(pInputData, i)) {
          colDataSetNULL(pOutputData, i);
          continue;
        }
        out[i] = (in[i] >= 0) ? in[i] : -in[i];
      }
      break;
    }

    case TSDB_DATA_TYPE_INT: {
      int32_t *in = (int32_t *)pInputData->pData;
      int32_t *out = (int32_t *)pOutputData->pData;
      for (int32_t i = 0; i < pInput->numOfRows; ++i) {
        if (colDataIsNull_s(pInputData, i)) {
          colDataSetNULL(pOutputData, i);
          continue;
        }
        out[i] = (in[i] >= 0) ? in[i] : -in[i];
      }
      break;
    }

    case TSDB_DATA_TYPE_BIGINT: {
      int64_t *in = (int64_t *)pInputData->pData;
      int64_t *out = (int64_t *)pOutputData->pData;
      for (int32_t i = 0; i < pInput->numOfRows; ++i) {
        if (colDataIsNull_s(pInputData, i)) {
          colDataSetNULL(pOutputData, i);
          continue;
        }
        out[i] = (in[i] >= 0) ? in[i] : -in[i];
      }
      break;
    }

    case TSDB_DATA_TYPE_NULL: {
      for (int32_t i = 0; i < pInput->numOfRows; ++i) {
        colDataSetNULL(pOutputData, i);
      }
      break;
    }

    default: {
      SCL_ERR_RET(colDataAssign(pOutputData, pInputData, pInput->numOfRows, NULL));
    }
  }

  pOutput->numOfRows = pInput->numOfRows;
  return TSDB_CODE_SUCCESS;
}

// 2^63, the first magnitude that a signed 64-bit integer cannot represent.
#define BIT_COUNT_INT64_EXCLUSIVE_ABS 9223372036854775808.0

// Portable population count: compiler emits a single POPCNT instruction where available.
static int32_t bitCountPopcount(uint64_t v) {
  v = v - ((v >> 1) & UINT64_C(0x5555555555555555));
  v = (v & UINT64_C(0x3333333333333333)) + ((v >> 2) & UINT64_C(0x3333333333333333));
  v = (v + (v >> 4)) & UINT64_C(0x0F0F0F0F0F0F0F0F);
  return (int32_t)((v * UINT64_C(0x0101010101010101)) >> 56);
}

// Round half away from zero, the conversion MySQL applies to floating point and
// fixed point values used in an integer context.
static bool bitCountFloatToInt64(double v, int64_t *pValue) {
  if (isnan(v) || isinf(v)) {
    return false;
  }
  double rounded = round(v);
  if (rounded >= BIT_COUNT_INT64_EXCLUSIVE_ABS || rounded < -BIT_COUNT_INT64_EXCLUSIVE_ABS) {
    return false;
  }
  *pValue = (int64_t)rounded;
  return true;
}

// Round the textual representation of a DECIMAL value to the nearest integer
// (half away from zero) without losing precision through a double round trip.
static bool bitCountDecimalTextToInt64(const char *text, int64_t *pValue) {
  const char *p = text;
  bool        negative = false;
  while (*p == ' ') {
    ++p;
  }
  if (*p == '+' || *p == '-') {
    negative = (*p == '-');
    ++p;
  }

  uint64_t limit = negative ? (uint64_t)INT64_MAX + 1 : (uint64_t)INT64_MAX;
  uint64_t magnitude = 0;
  bool     overflow = false;
  while (*p >= '0' && *p <= '9') {
    uint64_t digit = (uint64_t)(*p - '0');
    if (!overflow) {
      if (magnitude > (limit - digit) / 10) {
        overflow = true;
      } else {
        magnitude = magnitude * 10 + digit;
      }
    }
    ++p;
  }

  if (*p == '.' && p[1] >= '5' && p[1] <= '9') {
    if (overflow || magnitude == limit) {
      overflow = true;
    } else {
      magnitude += 1;
    }
  }
  if (overflow) {
    return false;
  }

  if (negative) {
    *pValue = (magnitude == (uint64_t)INT64_MAX + 1) ? INT64_MIN : -(int64_t)magnitude;
  } else {
    *pValue = (int64_t)magnitude;
  }
  return true;
}

static bool bitCountDecimalToInt64(const void *data, int8_t type, int8_t precision, int8_t scale,
                                   int64_t *pValue) {
  // Each digit, the sign and the decimal point fit well below this bound, which
  // also matches the fixed buffer used by decimalToStr internally.
  char text[64] = {0};
  if (precision < 0 || precision > TSDB_DECIMAL_MAX_PRECISION) {
    return false;
  }
  if (decimalToStr((const DecimalType *)data, type, precision, scale, text, (int32_t)sizeof(text)) != 0) {
    return false;
  }
  return bitCountDecimalTextToInt64(text, pValue);
}

// MySQL treats a temporal value in a numeric context as YYYYMMDDHHMMSS in the
// session time zone, with the fractional second rounded half away from zero.
static bool bitCountTimestampToInt64(int64_t ticks, int32_t precision, timezone_t tz, int64_t *pValue) {
  int64_t ticksPerSecond = TSDB_TICK_PER_SECOND(precision);
  int64_t seconds = ticks / ticksPerSecond;
  int64_t fraction = ticks % ticksPerSecond;
  if (fraction < 0) {
    --seconds;
    fraction += ticksPerSecond;
  }
  if (fraction * 2 >= ticksPerSecond) {
    ++seconds;
  }

  time_t    epochSeconds = (time_t)seconds;
  struct tm local = {0};
  if (taosLocalTime(&epochSeconds, &local, NULL, 0, tz) == NULL) {
    return false;
  }
  int64_t year = (int64_t)local.tm_year + 1900;
  if (year < 0 || year > 9999) {
    return false;
  }

  int64_t value = year;
  value = value * 100 + (local.tm_mon + 1);
  value = value * 100 + local.tm_mday;
  value = value * 100 + local.tm_hour;
  value = value * 100 + local.tm_min;
  value = value * 100 + local.tm_sec;
  *pValue = value;
  return true;
}

static int64_t bitCountBytes(const uint8_t *data, int64_t len) {
  int64_t bits = 0;
  for (int64_t i = 0; i < len; ++i) {
    bits += bitCountPopcount(data[i]);
  }
  return bits;
}

static int32_t bitCountParseString(int8_t inputType, char *input, char **pBuf, int32_t *pBufLen,
                                   void *charsetCxt, int64_t *pValue) {
  int32_t len = (int32_t)varDataLen(input);
  int32_t need = len + 1;
  if (*pBufLen < need) {
    char *tmp = taosMemoryRealloc(*pBuf, need);
    if (tmp == NULL) {
      return terrno;
    }
    *pBuf = tmp;
    *pBufLen = need;
  }

  if (inputType == TSDB_DATA_TYPE_NCHAR) {
    int32_t mbsLen = taosUcs4ToMbs((TdUcs4 *)varDataVal(input), len, *pBuf, charsetCxt);
    if (mbsLen < 0) {
      return TSDB_CODE_SCALAR_CONVERT_NCHAR_ERROR;
    }
    (*pBuf)[mbsLen] = 0;
  } else {
    (void)memcpy(*pBuf, varDataVal(input), len);
    (*pBuf)[len] = 0;
  }

  // strtoll skips leading blanks, accepts an optional sign, stops at the first
  // non-digit and saturates on overflow: the conversion contract of this function.
  *pValue = taosStr2Int64(*pBuf, NULL, 10);
  return TSDB_CODE_SUCCESS;
}

int32_t bitCountFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  SColumnInfoData *pInputData = pInput->columnData;
  SColumnInfoData *pOutputData = pOutput->columnData;
  int8_t           inputType = (int8_t)GET_PARAM_TYPE(&pInput[0]);
  int64_t         *out = (int64_t *)pOutputData->pData;

  int32_t    timePrecision = pInputData->info.precision;
  int8_t     decimalPrecision = GET_PARAM_PRECISON(&pInput[0]);
  int8_t     decimalScale = GET_PARAM_SCALE(&pInput[0]);
  timezone_t tz = pInput->tz;

  int32_t code = TSDB_CODE_SUCCESS;
  char   *convBuf = NULL;
  int32_t convBufLen = 0;

  for (int32_t i = 0; i < pInput->numOfRows; ++i) {
    if (colDataIsNull_s(pInputData, i)) {
      colDataSetNULL(pOutputData, i);
      continue;
    }

    char    *input = colDataGetData(pInputData, i);
    uint64_t bits = 0;
    int64_t  result = 0;

    switch (inputType) {
      case TSDB_DATA_TYPE_BOOL:
      case TSDB_DATA_TYPE_TINYINT:
      case TSDB_DATA_TYPE_SMALLINT:
      case TSDB_DATA_TYPE_INT:
      case TSDB_DATA_TYPE_BIGINT:
      case TSDB_DATA_TYPE_UTINYINT:
      case TSDB_DATA_TYPE_USMALLINT:
      case TSDB_DATA_TYPE_UINT:
      case TSDB_DATA_TYPE_UBIGINT:
        GET_TYPED_DATA(bits, uint64_t, inputType, input, 0);
        result = bitCountPopcount(bits);
        break;

      case TSDB_DATA_TYPE_TIMESTAMP: {
        int64_t ticks = 0;
        GET_TYPED_DATA(ticks, int64_t, inputType, input, 0);
        int64_t value = 0;
        if (!bitCountTimestampToInt64(ticks, timePrecision, tz, &value)) {
          colDataSetNULL(pOutputData, i);
          continue;
        }
        result = bitCountPopcount((uint64_t)value);
        break;
      }

      case TSDB_DATA_TYPE_FLOAT:
      case TSDB_DATA_TYPE_DOUBLE: {
        double  val = (inputType == TSDB_DATA_TYPE_FLOAT) ? (double)GET_FLOAT_VAL(input) : GET_DOUBLE_VAL(input);
        int64_t ival = 0;
        if (!bitCountFloatToInt64(val, &ival)) {
          colDataSetNULL(pOutputData, i);
          continue;
        }
        result = bitCountPopcount((uint64_t)ival);
        break;
      }

      case TSDB_DATA_TYPE_DECIMAL64:
      case TSDB_DATA_TYPE_DECIMAL: {
        int64_t ival = 0;
        if (!bitCountDecimalToInt64(input, inputType, decimalPrecision, decimalScale, &ival)) {
          colDataSetNULL(pOutputData, i);
          continue;
        }
        result = bitCountPopcount((uint64_t)ival);
        break;
      }

      case TSDB_DATA_TYPE_VARCHAR:
      case TSDB_DATA_TYPE_NCHAR: {
        int64_t ival = 0;
        code = bitCountParseString(inputType, input, &convBuf, &convBufLen, pInput->charsetCxt, &ival);
        if (code != TSDB_CODE_SUCCESS) {
          goto _return;
        }
        result = bitCountPopcount((uint64_t)ival);
        break;
      }

      case TSDB_DATA_TYPE_VARBINARY:
        result = bitCountBytes((const uint8_t *)varDataVal(input), (int64_t)varDataLen(input));
        break;

      case TSDB_DATA_TYPE_BLOB:
      case TSDB_DATA_TYPE_MEDIUMBLOB:
        result = bitCountBytes((const uint8_t *)blobDataVal(input), (int64_t)blobDataLen(input));
        break;

      default:
        // Translate-time validation is the primary gate, but do not degrade to
        // per-row NULL if the whitelist and this switch ever diverge.
        code = TSDB_CODE_FUNC_FUNTION_PARA_TYPE;
        goto _return;
    }

    out[i] = result;
  }

  pOutput->numOfRows = pInput->numOfRows;

_return:
  taosMemoryFree(convBuf);
  return code;
}

/* BIN(N): MySQL-compatible binary string of a 64-bit integer value.
 * The bitCount* conversion helpers above are shared with BIT_COUNT; they
 * implement MySQL's numeric-context rules so both functions agree on edge
 * cases. BIN deliberately does not accept binary types, unlike BIT_COUNT. */
#define BIN_OUTPUT_BYTES (BIN_MAX_DIGITS + VARSTR_HEADER_SIZE)

static void binFormatBits(char *output, uint64_t bits) {
  // `output` starts with the VarDataLenT header; digits go after it. Writing
  // the length anywhere else leaves the header uninitialized, and colDataSetVal
  // would then read a garbage length from it during constant folding.
  char *out = output + VARSTR_HEADER_SIZE;
  if (bits == 0) {
    out[0] = '0';
    varDataSetLen(output, 1);
    return;
  }

  // Single pass from the most significant bit: skip leading zeros, then emit
  // every remaining bit. No leading-zero padding is added.
  int32_t pos = 0;
  bool    started = false;
  for (int32_t bit = BIN_MAX_DIGITS - 1; bit >= 0; --bit) {
    bool one = (bits >> bit) & UINT64_C(1);
    if (!started && !one) {
      continue;
    }
    started = true;
    out[pos++] = one ? '1' : '0';
  }
  varDataSetLen(output, pos);
}

int32_t binFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  int32_t          code = TSDB_CODE_SUCCESS;
  SColumnInfoData *pInputData = pInput->columnData;
  SColumnInfoData *pOutputData = pOutput->columnData;
  int8_t           inputType = (int8_t)GET_PARAM_TYPE(&pInput[0]);
  int32_t          timePrecision = pInputData->info.precision;
  int8_t           decimalPrecision = GET_PARAM_PRECISON(&pInput[0]);
  int8_t           decimalScale = GET_PARAM_SCALE(&pInput[0]);
  timezone_t       tz = pInput->tz;

  char *output = taosMemoryMalloc(BIN_OUTPUT_BYTES);
  if (output == NULL) {
    qError("BIN: failed to allocate %d bytes for output buffer", (int32_t)BIN_OUTPUT_BYTES);
    SCL_ERR_RET(terrno);
  }

  // Reused across rows for VARCHAR/NCHAR conversion, as in bitCountFunction.
  char   *convBuf = NULL;
  int32_t convBufLen = 0;

  qDebug("BIN: start, rows:%d, inputType:%d, precision:%d, scale:%d",
         pInput->numOfRows, (int32_t)inputType, (int32_t)decimalPrecision, (int32_t)decimalScale);

  for (int32_t i = 0; i < pInput->numOfRows; ++i) {
    if (colDataIsNull_s(pInputData, i)) {
      colDataSetNULL(pOutputData, i);
      continue;
    }

    char    *input = colDataGetData(pInputData, i);
    uint64_t bits = 0;

    switch (inputType) {
      case TSDB_DATA_TYPE_BOOL:
      case TSDB_DATA_TYPE_TINYINT:
      case TSDB_DATA_TYPE_SMALLINT:
      case TSDB_DATA_TYPE_INT:
      case TSDB_DATA_TYPE_BIGINT:
      case TSDB_DATA_TYPE_UTINYINT:
      case TSDB_DATA_TYPE_USMALLINT:
      case TSDB_DATA_TYPE_UINT:
      case TSDB_DATA_TYPE_UBIGINT:
        // GET_TYPED_DATA sign-extends signed inputs and zero-extends unsigned
        // ones directly into the 64-bit pattern that must be printed.
        GET_TYPED_DATA(bits, uint64_t, inputType, input, 0);
        break;

      case TSDB_DATA_TYPE_TIMESTAMP: {
        int64_t ticks = 0;
        int64_t ival = 0;
        GET_TYPED_DATA(ticks, int64_t, inputType, input, 0);
        if (!bitCountTimestampToInt64(ticks, timePrecision, tz, &ival)) {
          qDebug("BIN: TIMESTAMP conversion failed at row %d", i);
          colDataSetNULL(pOutputData, i);
          continue;
        }
        bits = (uint64_t)ival;
        break;
      }

      case TSDB_DATA_TYPE_FLOAT:
      case TSDB_DATA_TYPE_DOUBLE: {
        double val = (inputType == TSDB_DATA_TYPE_FLOAT) ? (double)GET_FLOAT_VAL(input) : GET_DOUBLE_VAL(input);
        int64_t ival = 0;
        if (!bitCountFloatToInt64(val, &ival)) {
          qDebug("BIN: floating point conversion failed at row %d", i);
          colDataSetNULL(pOutputData, i);
          continue;
        }
        bits = (uint64_t)ival;
        break;
      }

      case TSDB_DATA_TYPE_DECIMAL64:
      case TSDB_DATA_TYPE_DECIMAL: {
        int64_t ival = 0;
        if (!bitCountDecimalToInt64(input, inputType, decimalPrecision, decimalScale, &ival)) {
          qDebug("BIN: DECIMAL conversion failed at row %d", i);
          colDataSetNULL(pOutputData, i);
          continue;
        }
        bits = (uint64_t)ival;
        break;
      }

      case TSDB_DATA_TYPE_VARCHAR:
      case TSDB_DATA_TYPE_NCHAR: {
        int64_t ival = 0;
        code = bitCountParseString(inputType, input, &convBuf, &convBufLen, pInput->charsetCxt, &ival);
        if (code != TSDB_CODE_SUCCESS) {
          qError("BIN: string conversion failed at row %d, code:%s", i, tstrerror(code));
          goto _return;
        }
        bits = (uint64_t)ival;
        break;
      }

      default:
        // Translate-time validation is the primary gate; keep a defensive
        // runtime check in case the whitelist and this switch ever diverge.
        qError("BIN: unsupported parameter type %d", (int32_t)inputType);
        code = TSDB_CODE_FUNC_FUNTION_PARA_TYPE;
        goto _return;
    }

    binFormatBits(output, bits);
    SCL_ERR_JRET(colDataSetVal(pOutputData, i, output, false));
  }

  pOutput->numOfRows = pInput->numOfRows;
  qDebug("BIN: completed, rows:%d", pInput->numOfRows);

_return:
  // Keep failure semantics explicit: callers must not observe a partial row
  // count when this function returns an error.
  if (code != TSDB_CODE_SUCCESS) {
    pOutput->numOfRows = 0;
  }
  taosMemoryFree(convBuf);
  taosMemoryFree(output);
  return code;
}

// MySQL's OCT(N) is CONV(N,10,8). CONV treats N as unsigned whenever from_base
// is positive, so negative arguments wrap into their 64-bit two's-complement
// octal form -- OCT(-1) = '1777777777777777777777' -- and the result never
// carries a sign. Argument normalization is shared with bitCountFunction above
// on purpose: OCT(x) and BIT_COUNT(x) must agree on rounding, two's complement
// and text-prefix parsing for the same x, otherwise the two MySQL-compatible
// numeric-context functions drift apart as soon as one of them is adjusted.
// VARBINARY and BLOB are rejected rather than read as raw bytes, because octal
// has no byte-level meaning and MySQL's OCT() exposes no binary-string form.
int32_t octFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  SColumnInfoData *pInputData = pInput->columnData;
  SColumnInfoData *pOutputData = pOutput->columnData;
  int8_t           inputType = (int8_t)GET_PARAM_TYPE(&pInput[0]);

  int32_t    timePrecision = pInputData->info.precision;
  int8_t     decimalPrecision = GET_PARAM_PRECISON(&pInput[0]);
  int8_t     decimalScale = GET_PARAM_SCALE(&pInput[0]);
  timezone_t tz = pInput->tz;

  int32_t code = TSDB_CODE_SUCCESS;
  char   *convBuf = NULL;
  int32_t convBufLen = 0;

  // The extra byte holds the snprintf terminator; varDataSetLen excludes it.
  char *outBuf = taosMemoryCalloc(OCT_MAX_DIGITS + VARSTR_HEADER_SIZE + 1, 1);
  if (outBuf == NULL) {
    qError("oct function alloc memory failed");
    SCL_ERR_RET(terrno);
  }

  for (int32_t i = 0; i < pInput->numOfRows; ++i) {
    if (colDataIsNull_s(pInputData, i)) {
      colDataSetNULL(pOutputData, i);
      continue;
    }

    char    *input = colDataGetData(pInputData, i);
    uint64_t value = 0;

    switch (inputType) {
      case TSDB_DATA_TYPE_BOOL:
      case TSDB_DATA_TYPE_TINYINT:
      case TSDB_DATA_TYPE_SMALLINT:
      case TSDB_DATA_TYPE_INT:
      case TSDB_DATA_TYPE_BIGINT:
      case TSDB_DATA_TYPE_UTINYINT:
      case TSDB_DATA_TYPE_USMALLINT:
      case TSDB_DATA_TYPE_UINT:
      case TSDB_DATA_TYPE_UBIGINT:
        // Reading a signed column into uint64_t performs the two's-complement
        // wrap here, which is exactly MySQL's unsigned CONV behaviour. GET_TYPED_DATA
        // expands to (_v) = (_finalType)GET_INTxx_VAL(_data), and C defines a
        // negative-to-unsigned conversion as modulo 2^64.
        GET_TYPED_DATA(value, uint64_t, inputType, input, 0);
        break;

      case TSDB_DATA_TYPE_TIMESTAMP: {
        int64_t ticks = 0;
        GET_TYPED_DATA(ticks, int64_t, inputType, input, 0);
        int64_t number = 0;
        if (!bitCountTimestampToInt64(ticks, timePrecision, tz, &number)) {
          colDataSetNULL(pOutputData, i);
          continue;
        }
        value = (uint64_t)number;
        break;
      }

      case TSDB_DATA_TYPE_FLOAT:
      case TSDB_DATA_TYPE_DOUBLE: {
        double  number = (inputType == TSDB_DATA_TYPE_FLOAT) ? (double)GET_FLOAT_VAL(input) : GET_DOUBLE_VAL(input);
        int64_t ival = 0;
        if (!bitCountFloatToInt64(number, &ival)) {
          colDataSetNULL(pOutputData, i);
          continue;
        }
        value = (uint64_t)ival;
        break;
      }

      case TSDB_DATA_TYPE_DECIMAL64:
      case TSDB_DATA_TYPE_DECIMAL: {
        int64_t ival = 0;
        if (!bitCountDecimalToInt64(input, inputType, decimalPrecision, decimalScale, &ival)) {
          colDataSetNULL(pOutputData, i);
          continue;
        }
        value = (uint64_t)ival;
        break;
      }

      case TSDB_DATA_TYPE_VARCHAR:
      case TSDB_DATA_TYPE_NCHAR: {
        int64_t ival = 0;
        code = bitCountParseString(inputType, input, &convBuf, &convBufLen, pInput->charsetCxt, &ival);
        if (code != TSDB_CODE_SUCCESS) {
          // Not a hot path: the first failure aborts the whole batch, so the extra
          // row index and type are free and make an NCHAR conversion failure
          // attributable without a debugger.
          qError("oct function parse string failed, row %d, inputType %d, code:%s", i, inputType, tstrerror(code));
          goto _return;
        }
        value = (uint64_t)ival;
        break;
      }

      default:
        // Translate-time validation is the primary gate, but do not degrade to
        // per-row NULL if the whitelist and this switch ever diverge.
        qError("oct function unexpected input type %d at row %d", inputType, i);
        code = TSDB_CODE_FUNC_FUNTION_PARA_TYPE;
        goto _return;
    }

    // PRIo64 mirrors the PRIu64 formatting already used in this file.
    int32_t len = snprintf(varDataVal(outBuf), OCT_MAX_DIGITS + 1, "%" PRIo64, value);
    if (len < 1 || len > OCT_MAX_DIGITS) {
      // Reaching this means the 22-digit bound no longer holds for uint64.
      qError("oct function rendered %d digits, expected 1..%d for value %" PRIu64, len, OCT_MAX_DIGITS, value);
      code = TSDB_CODE_OUT_OF_RANGE;
      goto _return;
    }
    varDataSetLen(outBuf, len);
    SCL_ERR_JRET(colDataSetVal(pOutputData, i, outBuf, false));
  }

  pOutput->numOfRows = pInput->numOfRows;

_return:
  taosMemoryFree(outBuf);
  taosMemoryFree(convBuf);
  return code;
}

// ---------------------------------------------------------------------------
// MySQL-compatible CONV(N, from_base, to_base) helpers
// ---------------------------------------------------------------------------

// CONV_MAX_DIGITS and CONV_MAX_OUTPUT_LEN are shared with builtins.c through
// scalar.h so the declared VARCHAR width and this file's buffer bound stay in
// sync (CONV_MAX_DIGITS=64, CONV_MAX_OUTPUT_LEN=65 for 64 digits plus sign).

// Valid bases for CONV: [-36, -2] U [2, 36].
static bool convBaseIsValid(int64_t base) {
  return (base >= 2 && base <= 36) || (base <= -2 && base >= -36);
}

// MySQL truncates non-integer base arguments toward zero before validation.
// Only values whose truncation can be a valid base are accepted here; this
// also avoids undefined float/double -> int64 casts for huge inputs. Validity
// of the truncated base is checked by the shared convBaseIsValid() path at the
// end of convGetBaseArg so every input type uses one validation point.
static bool convTruncBase(double v, int64_t *outBase) {
  if (!isfinite(v) || v >= 37.0 || v <= -37.0) {
    return false;
  }
  *outBase = (int64_t)v;  // C cast truncates toward zero.
  return true;
}

// Read and validate a from_base/to_base argument for one row.
// Sets *isNull=true (and returns success) for NULL or invalid bases so the
// caller can produce a NULL row, matching MySQL CONV semantics.
static int32_t convGetBaseArg(SScalarParam *pParam, int32_t rowIndex, char **pBuf, int32_t *pBufLen,
                              void *charsetCxt, int64_t *outBase, bool *isNull) {
  SColumnInfoData *pCol = pParam->columnData;
  int32_t          row = (pParam->numOfRows == 1) ? 0 : rowIndex;
  int8_t           type = (int8_t)GET_PARAM_TYPE(pParam);
  *isNull = false;

  // NULL-typed columns are normally short-circuited in convFunction; keep a
  // defensive branch so the source whitelist and this switch stay in sync.
  if (IS_NULL_TYPE(type)) {
    *isNull = true;
    return TSDB_CODE_SUCCESS;
  }

  if (colDataIsNull_s(pCol, row)) {
    *isNull = true;
    return TSDB_CODE_SUCCESS;
  }

  char   *input = colDataGetData(pCol, row);
  int64_t base = 0;

  switch (type) {
    case TSDB_DATA_TYPE_NULL:
      *isNull = true;
      return TSDB_CODE_SUCCESS;

    case TSDB_DATA_TYPE_BOOL:
    case TSDB_DATA_TYPE_TINYINT:
    case TSDB_DATA_TYPE_SMALLINT:
    case TSDB_DATA_TYPE_INT:
    case TSDB_DATA_TYPE_BIGINT:
      GET_TYPED_DATA(base, int64_t, type, input, 0);
      break;

    case TSDB_DATA_TYPE_UTINYINT:
    case TSDB_DATA_TYPE_USMALLINT:
    case TSDB_DATA_TYPE_UINT:
    case TSDB_DATA_TYPE_UBIGINT: {
      uint64_t u = 0;
      GET_TYPED_DATA(u, uint64_t, type, input, 0);
      if (u > (uint64_t)INT64_MAX) {
        qDebug("convFunction: unsigned base %" PRIu64 " out of range at row %d", u, rowIndex);
        *isNull = true;
        return TSDB_CODE_SUCCESS;
      }
      base = (int64_t)u;
      break;
    }

    case TSDB_DATA_TYPE_FLOAT: {
      double d = (double)GET_FLOAT_VAL(input);
      if (!convTruncBase(d, &base)) {
        qDebug("convFunction: invalid float base %f at row %d", d, rowIndex);
        *isNull = true;
        return TSDB_CODE_SUCCESS;
      }
      break;
    }

    case TSDB_DATA_TYPE_DOUBLE: {
      double d = GET_DOUBLE_VAL(input);
      if (!convTruncBase(d, &base)) {
        qDebug("convFunction: invalid double base %f at row %d", d, rowIndex);
        *isNull = true;
        return TSDB_CODE_SUCCESS;
      }
      break;
    }

    case TSDB_DATA_TYPE_DECIMAL64:
    case TSDB_DATA_TYPE_DECIMAL: {
      char   text[64] = {0};
      int8_t precision = GET_PARAM_PRECISON(pParam);
      int8_t scale = GET_PARAM_SCALE(pParam);
      if (precision < 0 || precision > TSDB_DECIMAL_MAX_PRECISION ||
          decimalToStr((const DecimalType *)input, type, precision, scale, text, (int32_t)sizeof(text)) != 0) {
        qDebug("convFunction: failed to render decimal base at row %d", rowIndex);
        *isNull = true;
        return TSDB_CODE_SUCCESS;
      }
      double dv = taosStr2Double(text, NULL);
      if (!convTruncBase(dv, &base)) {
        qDebug("convFunction: invalid decimal base %s at row %d", text, rowIndex);
        *isNull = true;
        return TSDB_CODE_SUCCESS;
      }
      break;
    }

    case TSDB_DATA_TYPE_VARCHAR:
    case TSDB_DATA_TYPE_NCHAR: {
      // For NCHAR, varDataLen is the UCS-4 byte length (4 bytes per character).
      // taosUcs4ToMbs writes at most the same number of UTF-8 bytes (UTF-8 is
      // at most 4 bytes per code point), so len + 1 bytes suffice for output
      // plus the NUL terminator.
      int32_t len = (int32_t)varDataLen(input);
      int32_t need = len + 1;
      if (*pBufLen < need) {
        char *tmp = taosMemoryRealloc(*pBuf, need);
        if (tmp == NULL) {
          qError("convFunction: failed to allocate %d bytes for base string at row %d", need, rowIndex);
          return TSDB_CODE_OUT_OF_MEMORY;
        }
        *pBuf = tmp;
        *pBufLen = need;
      }
      if (type == TSDB_DATA_TYPE_NCHAR) {
        int32_t mbsLen = taosUcs4ToMbs((TdUcs4 *)varDataVal(input), len, *pBuf, charsetCxt);
        if (mbsLen < 0) {
          qError("convFunction: NCHAR base conversion failed at row %d", rowIndex);
          return TSDB_CODE_SCALAR_CONVERT_NCHAR_ERROR;
        }
        (*pBuf)[mbsLen] = 0;
      } else {
        (void)memcpy(*pBuf, varDataVal(input), (size_t)len);
        (*pBuf)[len] = 0;
      }
      // String bases are parsed like numeric expressions in TDengine:
      // taosStr2Double (strtod-style) accepts signed, fractional and exponent
      // forms, then convTruncBase truncates toward zero before validation.
      // MySQL parses string bases with val_int() instead (integer prefix only);
      // this difference is documented in the Functional Spec.
      double dv = taosStr2Double(*pBuf, NULL);
      if (!convTruncBase(dv, &base)) {
        qDebug("convFunction: invalid string base '%s' at row %d", *pBuf, rowIndex);
        *isNull = true;
        return TSDB_CODE_SUCCESS;
      }
      break;
    }

    default:
      qError("convFunction: unsupported base argument type %d at row %d", (int32_t)type, rowIndex);
      return TSDB_CODE_FUNC_FUNTION_PARA_TYPE;
  }

  // Single validation point for every integer, floating, decimal and string
  // base path; convTruncBase only guarantees a lossless int64 conversion here.
  if (!convBaseIsValid(base)) {
    qDebug("convFunction: base %" PRId64 " out of valid range at row %d", base, rowIndex);
    *isNull = true;
    return TSDB_CODE_SUCCESS;
  }

  *outBase = base;
  return TSDB_CODE_SUCCESS;
}

// Parse a C string as a base-N number following MySQL CONV rules: skip leading
// whitespace, accept an optional '+'/'-' sign, consume [0-9a-zA-Z] digits
// whose value is < abs(from_base), and truncate at the first invalid character.
// MySQL's my_strntoll (from_base < 0) and my_strntoull (from_base > 0) both
// accept a leading sign, so from_base's sign does not reject '-'; it only
// selects signed versus unsigned parsing/overflow semantics, while to_base's
// sign controls how the 64-bit result is formatted. No valid digit yields 0.
// Accumulation wraps modulo 2^64.
static void convParseStringByBase(const char *s, int64_t fromBase, uint64_t *outValue) {
  const char *p = s;
  while (*p == ' ' || *p == '\t' || *p == '\n' || *p == '\r' || *p == '\f' || *p == '\v') {
    ++p;
  }

  bool negative = false;
  if (*p == '-') {
    negative = true;
    ++p;
  } else if (*p == '+') {
    ++p;
  }

  int32_t  base = (int32_t)((fromBase < 0) ? -fromBase : fromBase);
  uint64_t acc = 0;
  bool     hasDigit = false;

  while (*p != '\0') {
    char    c = *p;
    int32_t digit = -1;
    if (c >= '0' && c <= '9') {
      digit = c - '0';
    } else if (c >= 'A' && c <= 'Z') {
      digit = c - 'A' + 10;
    } else if (c >= 'a' && c <= 'z') {
      digit = c - 'a' + 10;
    } else {
      break;  // Stop at the first illegal character (MySQL truncation).
    }

    if (digit < 0 || digit >= base) {
      break;  // Digit is not valid for this base; truncate here.
    }

    hasDigit = true;
    // Unsigned 64-bit arithmetic wraps naturally, matching MySQL 64-bit CONV.
    acc = acc * (uint64_t)base + (uint64_t)digit;
    ++p;
  }

  if (!hasDigit) {
    *outValue = 0;
    return;
  }

  // Apply the sign with unsigned two's-complement arithmetic to avoid signed overflow.
  *outValue = negative ? (UINT64_C(0) - acc) : acc;
}

// Format a 64-bit value in base abs(toBase). When toBase is negative the value
// is interpreted as signed 64-bit and a '-' prefix is emitted when negative.
// Caller contract: outCap should be at least CONV_MAX_OUTPUT_LEN + 1 (64 digits
// + optional '-' + NUL). The function still bounds every write by outCap and
// keeps the output NUL-terminated for any outCap > 0.
static void convFormatByBase(uint64_t value, int64_t toBase, char *out, int32_t outCap) {
  static const char kDigits[] = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ";
  char              rev[CONV_MAX_DIGITS + 1];
  int32_t           pos = 0;
  int32_t           base = (int32_t)((toBase < 0) ? -toBase : toBase);
  bool              negative = false;
  uint64_t          magnitude = value;

  if (outCap <= 0) {
    return;
  }

  if (toBase < 0) {
    // Sign-bit test avoids implementation-defined uint64_t -> int64_t conversion.
    if ((value & (UINT64_C(1) << 63)) != 0) {
      negative = true;
      magnitude = UINT64_C(0) - value;  // INT64_MIN yields 2^63 without overflow.
    }
  }

  if (magnitude == 0) {
    if (outCap >= 2) {
      out[0] = '0';
      out[1] = '\0';
    } else {
      // Defensive: even a one-byte buffer is left NUL-terminated so callers
      // using strlen() never read past the buffer.
      out[0] = '\0';
    }
    return;
  }

  while (magnitude > 0 && pos < (int32_t)sizeof(rev)) {
    rev[pos++] = kDigits[magnitude % (uint64_t)base];
    magnitude /= (uint64_t)base;
  }

  int32_t outPos = 0;
  if (negative && outPos < outCap - 1) {
    out[outPos++] = '-';
  }
  while (pos > 0 && outPos < outCap - 1) {
    out[outPos++] = rev[--pos];
  }
  out[outPos] = '\0';
}

// Normalize the first CONV argument N to its 64-bit unsigned bit pattern.
// Numeric types reuse the same conversion helpers as OCT/BIT_COUNT so rounding
// (half away from zero), two's-complement wraparound and TIMESTAMP numeric
// normalization agree across TDengine scalar functions. This is an intentional
// TDengine deviation from MySQL 8.0, which stringifies numeric N and parses
// that text in from_base; the deviation and concrete examples are recorded in
// the Functional Spec.
static int32_t convGetNValue(SScalarParam *pParam, int32_t row, int8_t inputType, int64_t fromBase,
                             int32_t timePrecision, int8_t decimalPrecision, int8_t decimalScale, timezone_t tz,
                             char **pBuf, int32_t *pBufLen, uint64_t *pValue, bool *pIsNull) {
  SColumnInfoData *pData = pParam->columnData;
  char            *input = colDataGetData(pData, row);
  *pIsNull = false;

  switch (inputType) {
    case TSDB_DATA_TYPE_NULL:
      // Defensive branch for a NULL-typed column; convFunction already
      // short-circuits NULL-typed arguments before the row loop.
      *pIsNull = true;
      return TSDB_CODE_SUCCESS;

    case TSDB_DATA_TYPE_BOOL:
    case TSDB_DATA_TYPE_TINYINT:
    case TSDB_DATA_TYPE_SMALLINT:
    case TSDB_DATA_TYPE_INT:
    case TSDB_DATA_TYPE_BIGINT:
    case TSDB_DATA_TYPE_UTINYINT:
    case TSDB_DATA_TYPE_USMALLINT:
    case TSDB_DATA_TYPE_UINT:
    case TSDB_DATA_TYPE_UBIGINT:
      // Negative signed values wrap into the 64-bit two's-complement pattern.
      GET_TYPED_DATA(*pValue, uint64_t, inputType, input, 0);
      return TSDB_CODE_SUCCESS;

    case TSDB_DATA_TYPE_TIMESTAMP: {
      int64_t ticks = 0;
      int64_t ival = 0;
      GET_TYPED_DATA(ticks, int64_t, inputType, input, 0);
      if (!bitCountTimestampToInt64(ticks, timePrecision, tz, &ival)) {
        qDebug("convFunction: TIMESTAMP conversion failed at row %d", row);
        *pIsNull = true;
        return TSDB_CODE_SUCCESS;
      }
      *pValue = (uint64_t)ival;
      return TSDB_CODE_SUCCESS;
    }

    case TSDB_DATA_TYPE_FLOAT:
    case TSDB_DATA_TYPE_DOUBLE: {
      double  d = (inputType == TSDB_DATA_TYPE_FLOAT) ? (double)GET_FLOAT_VAL(input) : GET_DOUBLE_VAL(input);
      int64_t ival = 0;
      if (!bitCountFloatToInt64(d, &ival)) {
        qDebug("convFunction: float conversion failed at row %d", row);
        *pIsNull = true;
        return TSDB_CODE_SUCCESS;
      }
      *pValue = (uint64_t)ival;
      return TSDB_CODE_SUCCESS;
    }

    case TSDB_DATA_TYPE_DECIMAL64:
    case TSDB_DATA_TYPE_DECIMAL: {
      int64_t ival = 0;
      if (!bitCountDecimalToInt64(input, inputType, decimalPrecision, decimalScale, &ival)) {
        qDebug("convFunction: decimal conversion failed at row %d", row);
        *pIsNull = true;
        return TSDB_CODE_SUCCESS;
      }
      *pValue = (uint64_t)ival;
      return TSDB_CODE_SUCCESS;
    }

    case TSDB_DATA_TYPE_VARCHAR:
    case TSDB_DATA_TYPE_NCHAR: {
      // For NCHAR, varDataLen is the UCS-4 byte length (4 bytes per character).
      // taosUcs4ToMbs writes at most the same number of UTF-8 bytes, so
      // len + 1 bytes suffice for the converted text plus its NUL terminator.
      int32_t len = (int32_t)varDataLen(input);
      int32_t need = len + 1;
      if (*pBufLen < need) {
        char *tmp = taosMemoryRealloc(*pBuf, need);
        if (tmp == NULL) {
          qError("convFunction: failed to allocate %d bytes for N string at row %d", need, row);
          return TSDB_CODE_OUT_OF_MEMORY;
        }
        *pBuf = tmp;
        *pBufLen = need;
      }
      if (inputType == TSDB_DATA_TYPE_NCHAR) {
        int32_t mbsLen = taosUcs4ToMbs((TdUcs4 *)varDataVal(input), len, *pBuf, pParam->charsetCxt);
        if (mbsLen < 0) {
          qError("convFunction: NCHAR conversion failed at row %d", row);
          return TSDB_CODE_SCALAR_CONVERT_NCHAR_ERROR;
        }
        (*pBuf)[mbsLen] = 0;
      } else {
        (void)memcpy(*pBuf, varDataVal(input), (size_t)len);
        (*pBuf)[len] = 0;
      }
      convParseStringByBase(*pBuf, fromBase, pValue);
      return TSDB_CODE_SUCCESS;
    }

    default:
      qError("convFunction: unsupported input type %d at row %d", (int32_t)inputType, row);
      return TSDB_CODE_FUNC_FUNTION_PARA_TYPE;
  }
}

// MySQL CONV(N,from_base,to_base): convert N between bases with 64-bit precision.
// - Any NULL argument, or an invalid from_base/to_base, yields NULL.
// - from_base sign selects signed/unsigned interpretation of N.
// - to_base sign selects signed/unsigned formatting of the 64-bit result.
// - String N parsing truncates at the first digit invalid for from_base.
// - Arithmetic wraps modulo 2^64, matching MySQL and OCT().
int32_t convFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  if (pInput == NULL || pOutput == NULL || inputNum != 3) {
    qError("convFunction: invalid arguments inputNum=%d", inputNum);
    return TSDB_CODE_FUNC_FUNTION_PARA_NUM;
  }

  SColumnInfoData *pNData = pInput[0].columnData;
  SColumnInfoData *pOutputData = pOutput->columnData;
  int8_t           inputType = (int8_t)GET_PARAM_TYPE(&pInput[0]);

  int32_t    timePrecision = pNData->info.precision;
  int8_t     decimalPrecision = GET_PARAM_PRECISON(&pInput[0]);
  int8_t     decimalScale = GET_PARAM_SCALE(&pInput[0]);
  timezone_t tz = pInput[0].tz;

  int32_t numOfRows = 0;
  for (int32_t i = 0; i < inputNum; ++i) {
    numOfRows = TMAX(pInput[i].numOfRows, numOfRows);
  }

  if (numOfRows <= 0) {
    // Empty input block: publish zero rows and avoid allocating buffers or
    // entering per-row indexing on zero-row columns.
    qDebug("convFunction: empty input block, rows=%d", numOfRows);
    pOutput->numOfRows = 0;
    return TSDB_CODE_SUCCESS;
  }

  // Any NULL-typed argument (for example a NULL literal such as CONV(null,10,2))
  // makes every row NULL. Short-circuit at entry like exportSetFunction and
  // concat so the typed switches below never receive TSDB_DATA_TYPE_NULL.
  for (int32_t i = 0; i < inputNum; ++i) {
    if (IS_NULL_TYPE(GET_PARAM_TYPE(&pInput[i]))) {
      qDebug("convFunction: argument %d has NULL type, rows=%d all NULL", i, numOfRows);
      colDataSetNNULL(pOutputData, 0, numOfRows);
      pOutput->numOfRows = numOfRows;
      return TSDB_CODE_SUCCESS;
    }
  }

  int32_t code = TSDB_CODE_SUCCESS;
  char   *convBuf = NULL;
  int32_t convBufLen = 0;
  // Header + max content bytes (CONV_MAX_OUTPUT_LEN) + NUL terminator;
  // varDataSetLen() excludes the header and terminator from the payload.
  char *outBuf = taosMemoryCalloc(VARSTR_HEADER_SIZE + CONV_MAX_OUTPUT_LEN + 1, 1);
  if (outBuf == NULL) {
    qError("convFunction: failed to allocate output buffer");
    SCL_ERR_RET(terrno);
  }

  qDebug("convFunction: start, rows=%d, inputType=%d", numOfRows, (int32_t)inputType);

  for (int32_t i = 0; i < numOfRows; ++i) {
    int32_t nRow = (pInput[0].numOfRows == 1) ? 0 : i;
    if (colDataIsNull_s(pNData, nRow)) {
      colDataSetNULL(pOutputData, i);
      continue;
    }

    int64_t fromBase = 0;
    int64_t toBase = 0;
    bool    baseNull = false;
    code = convGetBaseArg(&pInput[1], i, &convBuf, &convBufLen, pInput[1].charsetCxt, &fromBase, &baseNull);
    if (code != TSDB_CODE_SUCCESS) {
      qError("convFunction: failed to parse from_base at row %d, code=%s", i, tstrerror(code));
      goto _return;
    }
    if (baseNull) {
      colDataSetNULL(pOutputData, i);
      continue;
    }
    code = convGetBaseArg(&pInput[2], i, &convBuf, &convBufLen, pInput[2].charsetCxt, &toBase, &baseNull);
    if (code != TSDB_CODE_SUCCESS) {
      qError("convFunction: failed to parse to_base at row %d, code=%s", i, tstrerror(code));
      goto _return;
    }
    if (baseNull) {
      colDataSetNULL(pOutputData, i);
      continue;
    }

    uint64_t nValue = 0;
    bool     nNull = false;
    code = convGetNValue(&pInput[0], nRow, inputType, fromBase, timePrecision, decimalPrecision, decimalScale, tz,
                         &convBuf, &convBufLen, &nValue, &nNull);
    if (code != TSDB_CODE_SUCCESS) {
      qError("convFunction: failed to parse N at row %d, from_base=%" PRId64 ", code=%s", i, fromBase, tstrerror(code));
      goto _return;
    }
    if (nNull) {
      colDataSetNULL(pOutputData, i);
      continue;
    }

    convFormatByBase(nValue, toBase, varDataVal(outBuf), CONV_MAX_OUTPUT_LEN + 1);
    int32_t len = (int32_t)strlen(varDataVal(outBuf));
    varDataSetLen(outBuf, len);
    SCL_ERR_JRET(colDataSetVal(pOutputData, i, outBuf, false));
  }

  pOutput->numOfRows = numOfRows;
  qDebug("convFunction: completed, rows=%d", numOfRows);

_return:
  // On failure rows i..numOfRows-1 were never written. Publishing the full
  // input count would expose uninitialized cells, so leave numOfRows unset and
  // let the caller discard the block (same convention as formatFunction in
  // sclmysqlformat.c and sysdateFunction in sclfunc.c).
  taosMemoryFree(outBuf);
  taosMemoryFree(convBuf);
  return code;
}

// ---------------------------------------------------------------------------
// EXPORT_SET(bits, on, off[, separator[, number_of_bits]])
// ---------------------------------------------------------------------------

#define EXPORT_SET_MAX_BITS            64
#define EXPORT_SET_INT64_EXCLUSIVE_ABS 9223372036854775808.0

typedef struct SExportSetBuf {
  char   *data;  // varstr buffer including the length header
  int32_t cap;   // payload capacity in bytes
  int32_t len;   // current payload length in bytes
} SExportSetBuf;

typedef struct SExportSetCharParam {
  const char *data;     // bytes appended to the result
  int32_t     len;      // payload length in bytes
  char       *convBuf;  // UCS-4LE buffer used when the result is NCHAR
  int32_t     convCap;
} SExportSetCharParam;

// Round half away from zero and saturate to the BIGINT range; NaN becomes 0.
static int64_t exportSetFloatToInt64(double v) {
  if (isnan(v)) {
    return 0;
  }
  double rounded = round(v);
  if (rounded >= EXPORT_SET_INT64_EXCLUSIVE_ABS) {
    return INT64_MAX;
  }
  if (rounded <= -EXPORT_SET_INT64_EXCLUSIVE_ABS) {
    return INT64_MIN;
  }
  return (int64_t)rounded;
}

// Round the textual form of a DECIMAL value half away from zero and saturate
// to the BIGINT range instead of failing.
static int64_t exportSetDecimalTextToInt64(const char *text) {
  const char *p = text;
  bool        negative = false;
  while (*p == ' ' || *p == '\t') {
    ++p;
  }
  if (*p == '+' || *p == '-') {
    negative = (*p == '-');
    ++p;
  }

  uint64_t limit = negative ? (uint64_t)INT64_MAX + 1 : (uint64_t)INT64_MAX;
  uint64_t magnitude = 0;
  bool     overflow = false;
  while (*p >= '0' && *p <= '9') {
    uint64_t digit = (uint64_t)(*p - '0');
    if (!overflow) {
      if (magnitude > (limit - digit) / 10) {
        overflow = true;
      } else {
        magnitude = magnitude * 10 + digit;
      }
    }
    ++p;
  }

  if (*p == '.' && p[1] >= '5' && p[1] <= '9') {
    if (overflow || magnitude == limit) {
      overflow = true;
    } else {
      magnitude += 1;
    }
  }
  if (overflow) {
    return negative ? INT64_MIN : INT64_MAX;
  }

  if (negative) {
    return (magnitude == (uint64_t)INT64_MAX + 1) ? INT64_MIN : -(int64_t)magnitude;
  }
  return (int64_t)magnitude;
}

static int64_t exportSetDecimalToInt64(const void *data, int8_t type, int8_t precision, int8_t scale) {
  char text[64] = {0};
  if (precision < 0 || precision > TSDB_DECIMAL_MAX_PRECISION) {
    return 0;
  }
  if (decimalToStr((const DecimalType *)data, type, precision, scale, text, (int32_t)sizeof(text)) != 0) {
    return 0;
  }
  return exportSetDecimalTextToInt64(text);
}

// Parse the decimal integer prefix.  Positive overflow keeps the all-ones bit
// pattern (UINT64_MAX), negative overflow takes the INT64_MIN bit pattern.
static uint64_t exportSetParseStringInt(const char *s, int32_t len) {
  const char *p = s;
  const char *end = s + len;

  while (p < end && (*p == ' ' || *p == '\t' || *p == '\n' || *p == '\r' || *p == '\f' || *p == '\v')) {
    ++p;
  }

  bool negative = false;
  if (p < end && (*p == '+' || *p == '-')) {
    negative = (*p == '-');
    ++p;
  }

  uint64_t magnitude = 0;
  bool     overflow = false;
  bool     hasDigit = false;
  while (p < end && *p >= '0' && *p <= '9') {
    uint64_t digit = (uint64_t)(*p - '0');
    hasDigit = true;
    if (!overflow) {
      if (magnitude > (UINT64_MAX - digit) / 10) {
        overflow = true;
      } else {
        magnitude = magnitude * 10 + digit;
      }
    }
    ++p;
  }

  // Empty string, or a lone sign: MySQL yields 0.
  if (!hasDigit) {
    return 0;
  }
  if (overflow) {
    return negative ? (uint64_t)INT64_MIN : UINT64_MAX;
  }
  if (negative) {
    if (magnitude >= (uint64_t)INT64_MAX + 1) {
      return (uint64_t)INT64_MIN;
    }
    return (uint64_t)(-(int64_t)magnitude);
  }
  return magnitude;
}

// Read the index-th UCS-4LE code point from a value payload.  The payload
// follows a two-byte VARSTR header and is not guaranteed to be 4-byte aligned,
// so the bytes are assembled explicitly instead of dereferencing a TdUcs4
// pointer, which would be undefined behaviour on strict-alignment platforms.
static TdUcs4 exportSetUcs4At(const char *data, int32_t index) {
  const uint8_t *p = (const uint8_t *)data + (int32_t)(index * TSDB_NCHAR_SIZE);
  return (TdUcs4)((uint32_t)p[0] | ((uint32_t)p[1] << 8) | ((uint32_t)p[2] << 16) | ((uint32_t)p[3] << 24));
}

// Parse the decimal integer prefix of an NCHAR value directly from its UCS-4LE
// code points.  Only ASCII blanks, signs and digits are recognized and any
// other code point stops the scan.  Decoding through the connection character
// set first would fail for code points that charset cannot represent, while the
// design requires the ASCII prefix to be parsed regardless.
static uint64_t exportSetParseUcs4Int(const char *s, int32_t byteLen) {
  int32_t numChars = byteLen / TSDB_NCHAR_SIZE;
  int32_t i = 0;

  while (i < numChars) {
    TdUcs4 c = exportSetUcs4At(s, i);
    if (c != ' ' && c != '\t' && c != '\n' && c != '\r' && c != '\f' && c != '\v') {
      break;
    }
    ++i;
  }

  bool negative = false;
  if (i < numChars) {
    TdUcs4 c = exportSetUcs4At(s, i);
    if (c == '+' || c == '-') {
      negative = (c == '-');
      ++i;
    }
  }

  uint64_t magnitude = 0;
  bool     overflow = false;
  bool     hasDigit = false;
  while (i < numChars) {
    TdUcs4 c = exportSetUcs4At(s, i);
    if (c < '0' || c > '9') {
      break;
    }
    uint64_t digit = (uint64_t)(c - '0');
    hasDigit = true;
    if (!overflow) {
      if (magnitude > (UINT64_MAX - digit) / 10) {
        overflow = true;
      } else {
        magnitude = magnitude * 10 + digit;
      }
    }
    ++i;
  }

  if (!hasDigit) {
    return 0;
  }
  if (overflow) {
    return negative ? (uint64_t)INT64_MIN : UINT64_MAX;
  }
  if (negative) {
    if (magnitude >= (uint64_t)INT64_MAX + 1) {
      return (uint64_t)INT64_MIN;
    }
    return (uint64_t)(-(int64_t)magnitude);
  }
  return magnitude;
}

// Interpret an integer-like scalar value as a 64-bit bit pattern, following the
// implicit conversion rules of the design document.
static int32_t exportSetIntegerValue(SScalarParam *p, int32_t rowIdx, uint64_t *pValue) {
  int8_t type = (int8_t)GET_PARAM_TYPE(p);
  char  *data = colDataGetData(p->columnData, rowIdx);

  switch (type) {
    case TSDB_DATA_TYPE_BOOL:
    case TSDB_DATA_TYPE_TINYINT:
    case TSDB_DATA_TYPE_SMALLINT:
    case TSDB_DATA_TYPE_INT:
    case TSDB_DATA_TYPE_BIGINT:
    case TSDB_DATA_TYPE_UTINYINT:
    case TSDB_DATA_TYPE_USMALLINT:
    case TSDB_DATA_TYPE_UINT:
    case TSDB_DATA_TYPE_UBIGINT:
      GET_TYPED_DATA(*pValue, uint64_t, type, data, 0);
      break;

    case TSDB_DATA_TYPE_FLOAT:
      *pValue = (uint64_t)exportSetFloatToInt64((double)GET_FLOAT_VAL(data));
      break;
    case TSDB_DATA_TYPE_DOUBLE:
      *pValue = (uint64_t)exportSetFloatToInt64(GET_DOUBLE_VAL(data));
      break;

    case TSDB_DATA_TYPE_DECIMAL64:
    case TSDB_DATA_TYPE_DECIMAL:
      *pValue = (uint64_t)exportSetDecimalToInt64(data, type, GET_PARAM_PRECISON(p), GET_PARAM_SCALE(p));
      break;

    case TSDB_DATA_TYPE_VARCHAR:
      *pValue = exportSetParseStringInt(varDataVal(data), (int32_t)varDataLen(data));
      break;
    case TSDB_DATA_TYPE_NCHAR:
      *pValue = exportSetParseUcs4Int(varDataVal(data), (int32_t)varDataLen(data));
      break;

    default:
      // Translate-time validation is the primary gate; never degrade silently.
      return TSDB_CODE_FUNC_FUNTION_PARA_TYPE;
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t exportSetBufInit(SExportSetBuf *pBuf) {
  pBuf->cap = 64;
  pBuf->len = 0;
  pBuf->data = taosMemoryCalloc(1, VARSTR_HEADER_SIZE + pBuf->cap);
  if (pBuf->data == NULL) {
    return terrno;
  }
  return TSDB_CODE_SUCCESS;
}

// Prepare one on/off/separator value for the current row.  When the result is
// NCHAR, a VARCHAR value is decoded to UCS-4LE once per row, so the conversion
// is reused by every emitted item and parameters that the bit pattern never
// selects are validated as well.
static int32_t exportSetPrepareCharParam(SScalarParam *p, int32_t rowIdx, bool nchar,
                                         SExportSetCharParam *pParam) {
  char   *row = colDataGetData(p->columnData, rowIdx);
  int8_t  type = (int8_t)GET_PARAM_TYPE(p);
  int32_t len = (int32_t)varDataLen(row);

  pParam->data = varDataVal(row);
  pParam->len = (len > 0) ? len : 0;

  if (!nchar || type == TSDB_DATA_TYPE_NCHAR || pParam->len == 0) {
    return TSDB_CODE_SUCCESS;
  }

  int64_t need = ((int64_t)pParam->len + 1) * TSDB_NCHAR_SIZE;
  if (need > pParam->convCap) {
    char *tmp = taosMemoryRealloc(pParam->convBuf, (size_t)need);
    if (tmp == NULL) {
      return terrno;
    }
    pParam->convBuf = tmp;
    pParam->convCap = (int32_t)need;
  }

  int32_t outLen = 0;
  if (!taosMbsToUcs4(pParam->data, pParam->len, (TdUcs4 *)pParam->convBuf, pParam->convCap, &outLen,
                     p->charsetCxt)) {
    return TSDB_CODE_SCALAR_CONVERT_NCHAR_ERROR;
  }
  pParam->data = pParam->convBuf;
  pParam->len = outLen;
  return TSDB_CODE_SUCCESS;
}

static int32_t exportSetBufAppend(SExportSetBuf *pBuf, const char *data, int32_t dataLen) {
  if (dataLen <= 0) {
    return TSDB_CODE_SUCCESS;
  }

  const int32_t maxPayload = TSDB_MAX_FIELD_LEN - (int32_t)VARSTR_HEADER_SIZE;
  if (dataLen > maxPayload || pBuf->len > maxPayload - dataLen) {
    qError("export_set result needs %d bytes, buffer capacity is %d", pBuf->len + dataLen, maxPayload);
    return TSDB_CODE_QRY_NOT_ENOUGH_BUFFER;
  }
  if (pBuf->len + dataLen > pBuf->cap) {
    int32_t newCap = pBuf->cap;
    while (newCap < pBuf->len + dataLen) {
      newCap *= 2;
    }
    char *tmp = taosMemoryRealloc(pBuf->data, VARSTR_HEADER_SIZE + newCap);
    if (tmp == NULL) {
      return terrno;
    }
    pBuf->data = tmp;
    pBuf->cap = newCap;
  }
  (void)memcpy(varDataVal(pBuf->data) + pBuf->len, data, dataLen);
  pBuf->len += dataLen;
  return TSDB_CODE_SUCCESS;
}

int32_t exportSetFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  int32_t          code = TSDB_CODE_SUCCESS;
  SColumnInfoData *pOutputData = pOutput->columnData;
  bool             nchar = (GET_PARAM_TYPE(pOutput) == TSDB_DATA_TYPE_NCHAR) ? true : false;

  int32_t numOfRows = 0;
  for (int32_t i = 0; i < inputNum; ++i) {
    numOfRows = TMAX(pInput[i].numOfRows, numOfRows);
  }

  // Any NULL constant makes every row NULL and skips all bit expansion.
  for (int32_t i = 0; i < inputNum; ++i) {
    if (IS_NULL_TYPE(GET_PARAM_TYPE(&pInput[i]))) {
      colDataSetNNULL(pOutputData, 0, numOfRows);
      pOutput->numOfRows = numOfRows;
      return TSDB_CODE_SUCCESS;
    }
  }

  SExportSetBuf       buf = {0};
  SExportSetCharParam on = {0};
  SExportSetCharParam off = {0};
  SExportSetCharParam sep = {0};
  TdUcs4              defaultSep = ',';  // a NCHAR result stores UCS-4LE

  code = exportSetBufInit(&buf);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }

  int32_t sepIdx = (inputNum >= 4) ? 3 : -1;
  int32_t numBitsIdx = (inputNum >= 5) ? 4 : -1;

  for (int32_t k = 0; k < numOfRows; ++k) {
    bool isNull = false;

    int32_t bitsRow = (pInput[0].numOfRows == 1) ? 0 : k;
    if (colDataIsNull_s(pInput[0].columnData, bitsRow)) {
      isNull = true;
    }
    for (int32_t i = 1; i < inputNum && !isNull; ++i) {
      if (i == numBitsIdx) {
        continue;
      }
      int32_t row = (pInput[i].numOfRows == 1) ? 0 : k;
      if (colDataIsNull_s(pInput[i].columnData, row)) {
        isNull = true;
      }
    }
    if (!isNull && numBitsIdx >= 0) {
      int32_t row = (pInput[numBitsIdx].numOfRows == 1) ? 0 : k;
      if (colDataIsNull_s(pInput[numBitsIdx].columnData, row)) {
        isNull = true;
      }
    }
    if (isNull) {
      colDataSetNULL(pOutputData, k);
      continue;
    }

    int32_t numBits = EXPORT_SET_MAX_BITS;
    if (numBitsIdx >= 0) {
      int32_t  numBitsRow = (pInput[numBitsIdx].numOfRows == 1) ? 0 : k;
      uint64_t requested = 0;
      code = exportSetIntegerValue(&pInput[numBitsIdx], numBitsRow, &requested);
      if (code != TSDB_CODE_SUCCESS) {
        goto _return;
      }
      // Unsigned interpretation: any value above 64, including negative
      // integers reinterpreted as unsigned, is clipped to 64.
      numBits = (requested > EXPORT_SET_MAX_BITS) ? EXPORT_SET_MAX_BITS : (int32_t)requested;
    }

    // N=0 emits the empty string without decoding any character parameter, so
    // an invalid encoding in on/off/separator cannot turn it into an error.
    if (numBits == 0) {
      buf.len = 0;
      varDataSetLen(buf.data, 0);
      code = colDataSetVal(pOutputData, k, buf.data, false);
      if (code != TSDB_CODE_SUCCESS) {
        goto _return;
      }
      continue;
    }

    uint64_t bits = 0;
    code = exportSetIntegerValue(&pInput[0], bitsRow, &bits);
    if (code != TSDB_CODE_SUCCESS) {
      goto _return;
    }

    // Decode every character parameter once per row: the conversion is reused
    // by all items and values the bit pattern never selects are also validated.
    int32_t onRow = (pInput[1].numOfRows == 1) ? 0 : k;
    code = exportSetPrepareCharParam(&pInput[1], onRow, nchar, &on);
    if (code != TSDB_CODE_SUCCESS) {
      goto _return;
    }
    int32_t offRow = (pInput[2].numOfRows == 1) ? 0 : k;
    code = exportSetPrepareCharParam(&pInput[2], offRow, nchar, &off);
    if (code != TSDB_CODE_SUCCESS) {
      goto _return;
    }
    if (sepIdx >= 0) {
      int32_t sepRow = (pInput[sepIdx].numOfRows == 1) ? 0 : k;
      code = exportSetPrepareCharParam(&pInput[sepIdx], sepRow, nchar, &sep);
      if (code != TSDB_CODE_SUCCESS) {
        goto _return;
      }
    } else if (nchar) {
      sep.data = (const char *)&defaultSep;
      sep.len = TSDB_NCHAR_SIZE;
    } else {
      sep.data = ",";
      sep.len = 1;
    }

    buf.len = 0;
    for (int32_t i = 0; i < numBits; ++i) {
      const SExportSetCharParam *item = (bits & (UINT64_C(1) << i)) ? &on : &off;
      code = exportSetBufAppend(&buf, item->data, item->len);
      if (code != TSDB_CODE_SUCCESS) {
        goto _return;
      }

      if (i + 1 < numBits) {
        code = exportSetBufAppend(&buf, sep.data, sep.len);
        if (code != TSDB_CODE_SUCCESS) {
          goto _return;
        }
      }
    }

    varDataSetLen(buf.data, buf.len);
    code = colDataSetVal(pOutputData, k, buf.data, false);
    if (code != TSDB_CODE_SUCCESS) {
      goto _return;
    }
  }

  pOutput->numOfRows = numOfRows;

_return:
  taosMemoryFree(on.convBuf);
  taosMemoryFree(off.convBuf);
  taosMemoryFree(sep.convBuf);
  taosMemoryFree(buf.data);
  return code;
}

static const int64_t kFactorialTable[21] = {
    1LL,
    1LL,
    2LL,
    6LL,
    24LL,
    120LL,
    720LL,
    5040LL,
    40320LL,
    362880LL,
    3628800LL,
    39916800LL,
    479001600LL,
    6227020800LL,
    87178291200LL,
    1307674368000LL,
    20922789888000LL,
    355687428096000LL,
    6402373705728000LL,
    121645100408832000LL,
    2432902008176640000LL,
};

static bool factorialResultFromInt64(int64_t value, int64_t *pResult) {
  if (value < 0 || value > 20) {
    return false;
  }
  *pResult = kFactorialTable[value];
  return true;
}

static bool factorialResultFromUInt64(uint64_t value, int64_t *pResult) {
  if (value > 20) {
    return false;
  }
  *pResult = kFactorialTable[value];
  return true;
}

static bool factorialResultFromDouble(double value, int64_t *pResult) {
  if (isnan(value) || isinf(value)) {
    return false;
  }
  if (value < 0.0 || value >= 21.0) {
    return false;
  }
  return factorialResultFromInt64((int64_t)value, pResult);
}

static bool factorialResultFromDecimal(const char *text, int64_t *pResult) {
  const char *p = text;
  bool        negative = false;
  if (*p == '-') {
    negative = true;
    ++p;
  } else if (*p == '+') {
    ++p;
  }

  uint64_t whole = 0;
  bool     nonzeroFraction = false;
  while (*p >= '0' && *p <= '9') {
    if (whole <= 20) {
      whole = whole * 10 + (uint64_t)(*p - '0');
    }
    ++p;
  }

  if (*p != '\0') {
    if (*p != '.') {
      return false;
    }
    ++p;
    while (*p != '\0') {
      if (*p != '0') {
        nonzeroFraction = true;
      }
      ++p;
    }
  }

  if (negative && (whole != 0 || nonzeroFraction)) {
    return false;
  }
  if (whole > 20) {
    return false;
  }
  *pResult = kFactorialTable[whole];
  return true;
}

int32_t factorialFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  SColumnInfoData *pInputData = pInput->columnData;
  SColumnInfoData *pOutputData = pOutput->columnData;
  int8_t           type = (int8_t)GET_PARAM_TYPE(pInput);
  int64_t         *out = (int64_t *)pOutputData->pData;

  if (IS_NULL_TYPE(type)) {
    for (int32_t i = 0; i < pInput->numOfRows; ++i) {
      colDataSetNULL(pOutputData, i);
    }
    pOutput->numOfRows = pInput->numOfRows;
    return TSDB_CODE_SUCCESS;
  }

  int8_t precision = 0;
  int8_t scale = 0;
  if (IS_DECIMAL_TYPE(type)) {
    precision = (int8_t)GET_PARAM_PRECISON(pInput);
    scale = (int8_t)GET_PARAM_SCALE(pInput);
    if (precision <= 0 || precision > TSDB_DECIMAL_MAX_PRECISION || scale < 0 || scale > precision) {
      SCL_ERR_RET(TSDB_CODE_INVALID_PARA);
    }
  }

  for (int32_t i = 0; i < pInput->numOfRows; ++i) {
    if (colDataIsNull_s(pInputData, i)) {
      colDataSetNULL(pOutputData, i);
      continue;
    }

    const char *data = (const char *)colDataGetData(pInputData, i);
    int64_t     result = 0;
    bool        valid = false;
    if (IS_SIGNED_NUMERIC_TYPE(type)) {
      int64_t value = 0;
      GET_TYPED_DATA(value, int64_t, type, data, 0);
      valid = factorialResultFromInt64(value, &result);
    } else if (IS_UNSIGNED_NUMERIC_TYPE(type)) {
      uint64_t value = 0;
      GET_TYPED_DATA(value, uint64_t, type, data, 0);
      valid = factorialResultFromUInt64(value, &result);
    } else if (IS_FLOAT_TYPE(type)) {
      double value = (type == TSDB_DATA_TYPE_FLOAT) ? (double)GET_FLOAT_VAL(data) : GET_DOUBLE_VAL(data);
      valid = factorialResultFromDouble(value, &result);
    } else if (IS_DECIMAL_TYPE(type)) {
      char text[64] = {0};
      SCL_ERR_RET(decimalToStr((const DecimalType *)data, type, precision, scale, text, (int32_t)sizeof(text)));
      text[sizeof(text) - 1] = '\0';
      valid = factorialResultFromDecimal(text, &result);
    } else {
      SCL_ERR_RET(TSDB_CODE_FUNC_FUNTION_PARA_TYPE);
    }

    if (valid) {
      out[i] = result;
    } else {
      colDataSetNULL(pOutputData, i);
    }
  }

  pOutput->numOfRows = pInput->numOfRows;
  return TSDB_CODE_SUCCESS;
}

int32_t signFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  SColumnInfoData *pInputData = pInput->columnData;
  SColumnInfoData *pOutputData = pOutput->columnData;

  int32_t type = GET_PARAM_TYPE(pInput);

  switch (type) {
    case TSDB_DATA_TYPE_FLOAT: {
      float *in = (float *)pInputData->pData;
      float *out = (float *)pOutputData->pData;
      for (int32_t i = 0; i < pInput->numOfRows; ++i) {
        if (colDataIsNull_s(pInputData, i)) {
          colDataSetNULL(pOutputData, i);
          continue;
        }
        out[i] = (float)(in[i] < 0.0 ? -1 : (in[i] > 0.0 ? 1 : 0));
      }
      break;
    }

    case TSDB_DATA_TYPE_DOUBLE: {
      double *in = (double *)pInputData->pData;
      double *out = (double *)pOutputData->pData;
      for (int32_t i = 0; i < pInput->numOfRows; ++i) {
        if (colDataIsNull_s(pInputData, i)) {
          colDataSetNULL(pOutputData, i);
          continue;
        }
        out[i] = (double)(in[i] < 0.0 ? -1 : (in[i] > 0.0 ? 1 : 0));
      }
      break;
    }

    case TSDB_DATA_TYPE_TINYINT: {
      int8_t *in = (int8_t *)pInputData->pData;
      int8_t *out = (int8_t *)pOutputData->pData;
      for (int32_t i = 0; i < pInput->numOfRows; ++i) {
        if (colDataIsNull_s(pInputData, i)) {
          colDataSetNULL(pOutputData, i);
          continue;
        }
        out[i] = (int8_t)(in[i] < 0 ? -1 : (in[i] > 0 ? 1 : 0));
      }
      break;
    }

    case TSDB_DATA_TYPE_SMALLINT: {
      int16_t *in = (int16_t *)pInputData->pData;
      int16_t *out = (int16_t *)pOutputData->pData;
      for (int32_t i = 0; i < pInput->numOfRows; ++i) {
        if (colDataIsNull_s(pInputData, i)) {
          colDataSetNULL(pOutputData, i);
          continue;
        }
        out[i] = (int16_t)(in[i] < 0 ? -1 : (in[i] > 0 ? 1 : 0));
      }
      break;
    }

    case TSDB_DATA_TYPE_INT: {
      int32_t *in = (int32_t *)pInputData->pData;
      int32_t *out = (int32_t *)pOutputData->pData;
      for (int32_t i = 0; i < pInput->numOfRows; ++i) {
        if (colDataIsNull_s(pInputData, i)) {
          colDataSetNULL(pOutputData, i);
          continue;
        }
        out[i] = (int32_t)(in[i] < 0 ? -1 : (in[i] > 0 ? 1 : 0));
      }
      break;
    }

    case TSDB_DATA_TYPE_BIGINT: {
      int64_t *in = (int64_t *)pInputData->pData;
      int64_t *out = (int64_t *)pOutputData->pData;
      for (int32_t i = 0; i < pInput->numOfRows; ++i) {
        if (colDataIsNull_s(pInputData, i)) {
          colDataSetNULL(pOutputData, i);
          continue;
        }
        out[i] = (int64_t)(in[i] < 0 ? -1 : (in[i] > 0 ? 1 : 0));
      }
      break;
    }

    case TSDB_DATA_TYPE_UTINYINT: {
      uint8_t *in = (uint8_t *)pInputData->pData;
      uint8_t *out = (uint8_t *)pOutputData->pData;
      for (int32_t i = 0; i < pInput->numOfRows; ++i) {
        if (colDataIsNull_s(pInputData, i)) {
          colDataSetNULL(pOutputData, i);
          continue;
        }
        out[i] = (uint8_t)(in[i] > 0 ? 1 : 0);
      }
      break;
    }
    case TSDB_DATA_TYPE_USMALLINT: {
      uint16_t *in = (uint16_t *)pInputData->pData;
      uint16_t *out = (uint16_t *)pOutputData->pData;
      for (int32_t i = 0; i < pInput->numOfRows; ++i) {
        if (colDataIsNull_s(pInputData, i)) {
          colDataSetNULL(pOutputData, i);
          continue;
        }
        out[i] = (uint16_t)(in[i] > 0 ? 1 : 0);
      }
      break;
    }
    case TSDB_DATA_TYPE_UINT: {
      uint32_t *in = (uint32_t *)pInputData->pData;
      uint32_t *out = (uint32_t *)pOutputData->pData;
      for (int32_t i = 0; i < pInput->numOfRows; ++i) {
        if (colDataIsNull_s(pInputData, i)) {
          colDataSetNULL(pOutputData, i);
          continue;
        }
        out[i] = (uint32_t)(in[i] > 0 ? 1 : 0);
      }
      break;
    }
    case TSDB_DATA_TYPE_UBIGINT: {
      uint64_t *in = (uint64_t *)pInputData->pData;
      uint64_t *out = (uint64_t *)pOutputData->pData;
      for (int32_t i = 0; i < pInput->numOfRows; ++i) {
        if (colDataIsNull_s(pInputData, i)) {
          colDataSetNULL(pOutputData, i);
          continue;
        }
        out[i] = (uint64_t)(in[i] > 0 ? 1 : 0);
      }
      break;
    }
    case TSDB_DATA_TYPE_NULL: {
      for (int32_t i = 0; i < pInput->numOfRows; ++i) {
        colDataSetNULL(pOutputData, i);
      }
      break;
    }

    default: {
      SCL_ERR_RET(TSDB_CODE_FUNC_FUNTION_PARA_TYPE);
    }
  }

  pOutput->numOfRows = pInput->numOfRows;
  return TSDB_CODE_SUCCESS;
}

static int32_t doScalarFunctionUnique(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput, _double_fn valFn) {
  int32_t type = GET_PARAM_TYPE(pInput);

  SColumnInfoData *pInputData = pInput->columnData;
  SColumnInfoData *pOutputData = pOutput->columnData;

  _getDoubleValue_fn_t getValueFn;
  SCL_ERR_RET(getVectorDoubleValueFn(type, &getValueFn));

  double *out = (double *)pOutputData->pData;

  for (int32_t i = 0; i < pInput->numOfRows; ++i) {
    if (colDataIsNull_s(pInputData, i) || IS_NULL_TYPE(type)) {
      colDataSetNULL(pOutputData, i);
      continue;
    }
    double tmp = 0;
    SCL_ERR_RET(getValueFn(pInputData->pData, i, &tmp, pInput[0].charsetCxt));
    double result = valFn(tmp);
    if (isinf(result) || isnan(result)) {
      colDataSetNULL(pOutputData, i);
    } else {
      out[i] = result;
    }
  }

  pOutput->numOfRows = pInput->numOfRows;
  return TSDB_CODE_SUCCESS;
}

static int32_t doScalarFunctionUnique2(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput,
                                       _double_fn_2 valFn) {
  SColumnInfoData     *pInputData[2];
  SColumnInfoData     *pOutputData = pOutput->columnData;
  _getDoubleValue_fn_t getValueFn[2];

  for (int32_t i = 0; i < inputNum; ++i) {
    pInputData[i] = pInput[i].columnData;
    SCL_ERR_RET(getVectorDoubleValueFn(GET_PARAM_TYPE(&pInput[i]), &getValueFn[i]));
  }

  double *out = (double *)pOutputData->pData;
  double  result;

  bool hasNullType = (IS_NULL_TYPE(GET_PARAM_TYPE(&pInput[0])) || IS_NULL_TYPE(GET_PARAM_TYPE(&pInput[1])));

  int32_t numOfRows = TMAX(pInput[0].numOfRows, pInput[1].numOfRows);
  if (pInput[0].numOfRows == pInput[1].numOfRows) {
    for (int32_t i = 0; i < numOfRows; ++i) {
      if (colDataIsNull_s(pInputData[0], i) || colDataIsNull_s(pInputData[1], i) || hasNullType) {
        colDataSetNULL(pOutputData, i);
        continue;
      }
      double val1 = 0;
      double val2 = 0;
      SCL_ERR_RET(getValueFn[0](pInputData[0]->pData, i, &val1, pInput[0].charsetCxt));
      SCL_ERR_RET(getValueFn[1](pInputData[1]->pData, i, &val2, pInput[1].charsetCxt));
      result = valFn(val1, val2);
      if (isinf(result) || isnan(result)) {
        colDataSetNULL(pOutputData, i);
      } else {
        out[i] = result;
      }
    }
  } else if (pInput[0].numOfRows == 1) {  // left operand is constant
    if (colDataIsNull_s(pInputData[0], 0) || hasNullType) {
      colDataSetNNULL(pOutputData, 0, pInput[1].numOfRows);
    } else {
      for (int32_t i = 0; i < numOfRows; ++i) {
        if (colDataIsNull_s(pInputData[1], i)) {
          colDataSetNULL(pOutputData, i);
          continue;
        }
        double val1 = 0;
        double val2 = 0;
        SCL_ERR_RET(getValueFn[0](pInputData[0]->pData, 0, &val1, pInput[0].charsetCxt));
        SCL_ERR_RET(getValueFn[1](pInputData[1]->pData, i, &val2, pInput[1].charsetCxt));
        result = valFn(val1, val2);
        if (isinf(result) || isnan(result)) {
          colDataSetNULL(pOutputData, i);
          continue;
        }

        out[i] = result;
      }
    }
  } else if (pInput[1].numOfRows == 1) {
    if (colDataIsNull_s(pInputData[1], 0) || hasNullType) {
      colDataSetNNULL(pOutputData, 0, pInput[0].numOfRows);
    } else {
      for (int32_t i = 0; i < numOfRows; ++i) {
        if (colDataIsNull_s(pInputData[0], i)) {
          colDataSetNULL(pOutputData, i);
          continue;
        }
        double val1 = 0;
        double val2 = 0;
        SCL_ERR_RET(getValueFn[0](pInputData[0]->pData, i, &val1, pInput[0].charsetCxt));
        SCL_ERR_RET(getValueFn[1](pInputData[1]->pData, 0, &val2, pInput[1].charsetCxt));
        result = valFn(val1, val2);
        if (isinf(result) || isnan(result)) {
          colDataSetNULL(pOutputData, i);
          continue;
        }

        out[i] = result;
      }
    }
  }

  pOutput->numOfRows = numOfRows;
  return TSDB_CODE_SUCCESS;
}

static int32_t doScalarFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput, _float_fn f1,
                                _double_fn d1) {
  int32_t type = GET_PARAM_TYPE(pInput);

  SColumnInfoData *pInputData = pInput->columnData;
  SColumnInfoData *pOutputData = pOutput->columnData;

  switch (type) {
    case TSDB_DATA_TYPE_FLOAT: {
      float *in = (float *)pInputData->pData;
      float *out = (float *)pOutputData->pData;

      for (int32_t i = 0; i < pInput->numOfRows; ++i) {
        if (colDataIsNull_s(pInputData, i)) {
          colDataSetNULL(pOutputData, i);
          continue;
        }
        out[i] = f1(in[i]) + 0;
      }
      break;
    }

    case TSDB_DATA_TYPE_DOUBLE: {
      double *in = (double *)pInputData->pData;
      double *out = (double *)pOutputData->pData;

      for (int32_t i = 0; i < pInput->numOfRows; ++i) {
        if (colDataIsNull_s(pInputData, i)) {
          colDataSetNULL(pOutputData, i);
          continue;
        }
        out[i] = d1(in[i]) + 0;
      }
      break;
    }

    case TSDB_DATA_TYPE_NULL: {
      for (int32_t i = 0; i < pInput->numOfRows; ++i) {
        colDataSetNULL(pOutputData, i);
      }
      break;
    }

    default: {
      SCL_ERR_RET(colDataAssign(pOutputData, pInputData, pInput->numOfRows, NULL));
    }
  }

  pOutput->numOfRows = pInput->numOfRows;
  return TSDB_CODE_SUCCESS;
}

/** String functions **/
static int32_t tlength(char *input, int32_t type, void *len, void *charsetCxt) {
  if (IS_STR_DATA_BLOB(type)) {
    *(BlobDataLenT *)len = blobDataLen(input);
  } else {
    *(VarDataLenT *)len = varDataLen(input);
  }
  return TSDB_CODE_SUCCESS;
}

// Byte offsets remain in the original encoding, including reverse searches.
static int32_t scalarCharBoundaries(const char *str, int32_t len, bool isNchar,
                                     void *charsetCxt, uint8_t **boundaries) {
  *boundaries = taosMemoryCalloc((size_t)len + 1, 1);
  if (*boundaries == NULL) return terrno;
  int32_t code = TSDB_CODE_SUCCESS;
  if (isNchar) {
    for (int32_t i = 0; i <= len; i += TSDB_NCHAR_SIZE) (*boundaries)[i] = 1;
  } else {
    code = taosMbsCharBoundaries(str, len, charsetCxt, *boundaries);
  }
  if (code != TSDB_CODE_SUCCESS) taosMemoryFreeClear(*boundaries);
  return code;
}

// BIT_LENGTH is OCTET_LENGTH * 8: one byte per character for binary strings and
// the stored byte count for VARCHAR/NCHAR.  The whole int64 slot is written.
static int32_t tbitlength(char *input, int32_t type, void *len, void *charsetCxt) {
  if (IS_STR_DATA_BLOB(type)) {
    *(int64_t *)len = ((int64_t)blobDataLen(input)) << 3;
  } else {
    *(int64_t *)len = ((int64_t)varDataLen(input)) << 3;
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t tcharlength(char *input, int32_t type, void *len, void *charsetCxt) {
  if (type == TSDB_DATA_TYPE_VARCHAR) {
    uint8_t *boundaries = NULL;
    SCL_ERR_RET(scalarCharBoundaries(varDataVal(input), varDataLen(input), false,
                                     charsetCxt, &boundaries));
    VarDataLenT count = 0;
    for (int32_t i = 0; i < varDataLen(input); ++i) count += boundaries[i];
    taosMemoryFree(boundaries);
    *(VarDataLenT *)len = count;
    return TSDB_CODE_SUCCESS;
  } else if (type == TSDB_DATA_TYPE_VARBINARY) {
    // Binary strings count one byte per character
    *(VarDataLenT *)len = varDataLen(input);
  } else if (type == TSDB_DATA_TYPE_GEOMETRY) {
    *(VarDataLenT *)len = varDataLen(input);
  } else if (IS_STR_DATA_BLOB(type)) {
    // For BLOB types, return the raw byte length.
    *(BlobDataLenT *)len = blobDataLen(input);
  } else {
    // for nchar, we assume each character is 4 bytes
    if (type != TSDB_DATA_TYPE_NCHAR) {
      return TSDB_CODE_FUNC_FUNTION_PARA_TYPE;
    } else {  // NCHAR
      *(VarDataLenT *)len = varDataLen(input) / TSDB_NCHAR_SIZE;
    }
  }
  return TSDB_CODE_SUCCESS;
}

static void tltrimspace(char *input, char *output, int32_t type, int32_t charLen, void *charsetCxt) {
  int32_t numOfSpaces = 0;
  if (type == TSDB_DATA_TYPE_VARCHAR) {
    for (int32_t i = 0; i < charLen; ++i) {
      if (!isspace(*(varDataVal(input) + i))) {
        break;
      }
      numOfSpaces++;
    }
  } else {  // NCHAR
    for (int32_t i = 0; i < charLen; ++i) {
      if (!iswspace(*((uint32_t *)varDataVal(input) + i))) {
        break;
      }
      numOfSpaces++;
    }
  }

  int32_t resLen;
  if (type == TSDB_DATA_TYPE_VARCHAR) {
    resLen = charLen - numOfSpaces;
    (void)memcpy(varDataVal(output), varDataVal(input) + numOfSpaces, resLen);
  } else {
    resLen = (charLen - numOfSpaces) * TSDB_NCHAR_SIZE;
    (void)memcpy(varDataVal(output), varDataVal(input) + numOfSpaces * TSDB_NCHAR_SIZE, resLen);
  }

  varDataSetLen(output, resLen);
}

static void tlrtrimspace(char *input, char *output, int32_t type, int32_t charLen, void *charsetCxt) {
  int32_t numOfLeftSpaces = 0;
  int32_t numOfRightSpaces = 0;
  if (type == TSDB_DATA_TYPE_VARCHAR) {
    for (int32_t i = 0; i < charLen; ++i) {
      if (!isspace(*(varDataVal(input) + i))) {
        break;
      }
      numOfLeftSpaces++;
    }
  } else {  // NCHAR
    for (int32_t i = 0; i < charLen; ++i) {
      if (!iswspace(*((uint32_t *)varDataVal(input) + i))) {
        break;
      }
      numOfLeftSpaces++;
    }
  }

  if (type == TSDB_DATA_TYPE_VARCHAR) {
    for (int32_t i = charLen - 1; i >= 0; --i) {
      if (!isspace(*(varDataVal(input) + i))) {
        break;
      }
      numOfRightSpaces++;
    }
  } else {  // NCHAR
    for (int32_t i = charLen - 1; i >= 0; --i) {
      if (!iswspace(*((uint32_t *)varDataVal(input) + i))) {
        break;
      }
      numOfRightSpaces++;
    }
  }

  int32_t resLen;
  if (type == TSDB_DATA_TYPE_VARCHAR) {
    resLen = charLen - (numOfLeftSpaces + numOfRightSpaces);
    if (resLen < 0) {
      resLen = 0;
    }

    (void)memcpy(varDataVal(output), varDataVal(input) + numOfLeftSpaces, resLen);
  } else {
    resLen = (charLen - (numOfLeftSpaces + numOfRightSpaces)) * TSDB_NCHAR_SIZE;
    if (resLen < 0) {
      resLen = 0;
    }

    (void)memcpy(varDataVal(output), varDataVal(input) + numOfLeftSpaces * TSDB_NCHAR_SIZE, resLen);
  }

  varDataSetLen(output, resLen);
}

static int32_t trimHelper(char *orgStr, char *remStr, int32_t orgLen,
                            int32_t remLen, bool trimLeft, bool isNchar,
                            void *charsetCxt) {
  uint8_t *boundaries = NULL;
  SCL_ERR_RET(scalarCharBoundaries(orgStr, orgLen, isNchar, charsetCxt, &boundaries));
  int32_t pos = trimLeft ? 0 : orgLen;
  if (trimLeft) {
    while (pos <= orgLen - remLen && boundaries[pos + remLen] &&
           memcmp(orgStr + pos, remStr, remLen) == 0) pos += remLen;
  } else {
    while (pos >= remLen && boundaries[pos - remLen] &&
           memcmp(orgStr + pos - remLen, remStr, remLen) == 0) pos -= remLen;
  }
  taosMemoryFree(boundaries);
  return pos;
}

static int32_t convVarcharToNchar(char *input, char **output, int32_t inputLen, int32_t *outputLen, void *charsetCxt) {
  // allocate at least one byte so an empty input never depends on calloc(0, 1) returning non-NULL
  *output = taosMemoryCalloc(inputLen > 0 ? inputLen * TSDB_NCHAR_SIZE : 1, 1);
  if (NULL == *output) {
    return terrno;
  }
  bool ret = taosMbsToUcs4(input, inputLen, (TdUcs4 *)*output, inputLen * TSDB_NCHAR_SIZE, outputLen, charsetCxt);
  if (!ret) {
    taosMemoryFreeClear(*output);
    return TSDB_CODE_SCALAR_CONVERT_NCHAR_ERROR;
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t convNcharToVarchar(char *input, char **output, int32_t inputLen, int32_t *outputLen, void *charsetCxt) {
  *output = taosMemoryCalloc(inputLen, 1);
  if (NULL == *output) {
    return terrno;
  }
  *outputLen = taosUcs4ToMbs((TdUcs4 *)input, inputLen, *output, charsetCxt);
  if (*outputLen < 0) {
    // Clear the pointer so a caller that frees its conversion buffer on every exit path does not
    // free it twice.
    taosMemoryFreeClear(*output);
    return TSDB_CODE_SCALAR_CONVERT_NCHAR_ERROR;
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t convBetweenNcharAndVarchar(char *input, char **output, int32_t inputLen, int32_t *outputLen,
                                          int32_t wantType, void *charsetCxt) {
  if (wantType == TSDB_DATA_TYPE_NCHAR) {
    return convVarcharToNchar(input, output, inputLen, outputLen, charsetCxt);
  } else {
    return convNcharToVarchar(input, output, inputLen, outputLen, charsetCxt);
  }
}
static int32_t tltrim(char *input, char *remInput, char *output, int32_t inputType, int32_t remType, void *charsetCxt) {
  int32_t orgLen = varDataLen(input);
  char   *orgStr = varDataVal(input);
  int32_t remLen = varDataLen(remInput);
  char   *remStr = varDataVal(remInput);
  if (orgLen == 0) {
    varDataSetLen(output, 0);
    return TSDB_CODE_SUCCESS;
  }
  int32_t pos = 0;

  bool needFree = false;
  if (inputType != remType) {
    SCL_ERR_RET(convBetweenNcharAndVarchar(varDataVal(remInput), &remStr, varDataLen(remInput), &remLen, inputType,
                                           charsetCxt));
    needFree = true;
  }

  if (remLen == 0 || remLen > orgLen) {
    (void)memcpy(varDataVal(output), orgStr, orgLen);
    varDataSetLen(output, orgLen);
    if (needFree) taosMemoryFree(remStr);
    return TSDB_CODE_SUCCESS;
  }

  pos = trimHelper(orgStr, remStr, orgLen, remLen, true, inputType == TSDB_DATA_TYPE_NCHAR, charsetCxt);

  if (needFree) {
    taosMemoryFree(remStr);
  }

  if (pos < 0) return pos;

  int32_t resLen = orgLen - pos;
  (void)memcpy(varDataVal(output), orgStr + pos, resLen);
  varDataSetLen(output, resLen);
  return TSDB_CODE_SUCCESS;
}

static void trtrimspace(char *input, char *output, int32_t type, int32_t charLen, void *charsetCxt) {
  int32_t numOfSpaces = 0;
  if (type == TSDB_DATA_TYPE_VARCHAR) {
    for (int32_t i = charLen - 1; i >= 0; --i) {
      if (!isspace(*(varDataVal(input) + i))) {
        break;
      }
      numOfSpaces++;
    }
  } else {  // NCHAR
    for (int32_t i = charLen - 1; i >= 0; --i) {
      if (!iswspace(*((uint32_t *)varDataVal(input) + i))) {
        break;
      }
      numOfSpaces++;
    }
  }

  int32_t resLen;
  if (type == TSDB_DATA_TYPE_VARCHAR) {
    resLen = charLen - numOfSpaces;
  } else {
    resLen = (charLen - numOfSpaces) * TSDB_NCHAR_SIZE;
  }
  (void)memcpy(varDataVal(output), varDataVal(input), resLen);

  varDataSetLen(output, resLen);
}

static int32_t trtrim(char *input, char *remInput, char *output, int32_t inputType, int32_t remType, void *charsetCxt) {
  int32_t orgLen = varDataLen(input);
  char   *orgStr = varDataVal(input);
  int32_t remLen = varDataLen(remInput);
  char   *remStr = varDataVal(remInput);
  if (orgLen == 0) {
    varDataSetLen(output, 0);
    return TSDB_CODE_SUCCESS;
  }
  int32_t pos = 0;
  bool    needFree = false;

  if (inputType != remType) {
    SCL_ERR_RET(convBetweenNcharAndVarchar(varDataVal(remInput), &remStr, varDataLen(remInput), &remLen, inputType,
                                           charsetCxt));
    needFree = true;
  }

  if (remLen == 0 || remLen > orgLen) {
    (void)memcpy(varDataVal(output), orgStr, orgLen);
    varDataSetLen(output, orgLen);
    if (needFree) taosMemoryFree(remStr);
    return TSDB_CODE_SUCCESS;
  }

  pos = trimHelper(orgStr, remStr, orgLen, remLen, false, inputType == TSDB_DATA_TYPE_NCHAR, charsetCxt);

  if (needFree) {
    taosMemoryFree(remStr);
  }

  if (pos < 0) return pos;

  (void)memcpy(varDataVal(output), orgStr, pos);
  varDataSetLen(output, pos);
  return TSDB_CODE_SUCCESS;
}

static int32_t tlrtrim(char *input, char *remInput, char *output, int32_t inputType, int32_t remType,
                       void *charsetCxt) {
  int32_t orgLen = varDataLen(input);
  char   *orgStr = varDataVal(input);
  int32_t remLen = varDataLen(remInput);
  char   *remStr = varDataVal(remInput);
  if (orgLen == 0) {
    varDataSetLen(output, 0);
    return TSDB_CODE_SUCCESS;
  }

  bool needFree = false;

  if (inputType != remType) {
    SCL_ERR_RET(convBetweenNcharAndVarchar(varDataVal(remInput), &remStr, varDataLen(remInput), &remLen, inputType,
                                           charsetCxt));
    needFree = true;
  }

  if (remLen == 0 || remLen > orgLen) {
    (void)memcpy(varDataVal(output), orgStr, orgLen);
    varDataSetLen(output, orgLen);
    if (needFree) {
      taosMemoryFree(remStr);
    }
    return TSDB_CODE_SUCCESS;
  }

  int32_t leftPos = trimHelper(orgStr, remStr, orgLen, remLen, true, inputType == TSDB_DATA_TYPE_NCHAR, charsetCxt);
  int32_t rightPos = trimHelper(orgStr, remStr, orgLen, remLen, false, inputType == TSDB_DATA_TYPE_NCHAR, charsetCxt);

  if (needFree) {
    taosMemoryFree(remStr);
  }

  if (leftPos < 0) return leftPos;
  if (rightPos < 0) return rightPos;

  if (leftPos >= rightPos) {
    varDataSetLen(output, 0);
    return TSDB_CODE_SUCCESS;
  }
  (void)memcpy(varDataVal(output), orgStr + leftPos, rightPos - leftPos);
  varDataSetLen(output, rightPos - leftPos);
  return TSDB_CODE_SUCCESS;
}

static int32_t doLengthFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput, _len_fn lenFn) {
  int32_t type = GET_PARAM_TYPE(pInput);

  SColumnInfoData *pInputData = pInput->columnData;
  SColumnInfoData *pOutputData = pOutput->columnData;

  int64_t *out = (int64_t *)pOutputData->pData;

  for (int32_t i = 0; i < pInput->numOfRows; ++i) {
    if (colDataIsNull_s(pInputData, i)) {
      colDataSetNULL(pOutputData, i);
      continue;
    }

    char *in = colDataGetData(pInputData, i);
    if (IS_STR_DATA_BLOB(type)) {
      SCL_ERR_RET(lenFn(in, type, (BlobDataLenT *)&(out[i]), pInput->charsetCxt));
    } else {
      SCL_ERR_RET(lenFn(in, type, (VarDataLenT *)&(out[i]), pInput->charsetCxt));
    }
  }

  pOutput->numOfRows = pInput->numOfRows;
  return TSDB_CODE_SUCCESS;
}

static int32_t concatCopyHelper(const char *input, char **outputBuf, bool hasNchar, int32_t type, VarDataLenT *dataLen,
                                void *charsetCxt, int32_t *payloadCap) {
  // The scratch buffer is initially sized by the declared column widths; a virtual table
  // column may carry a value wider than declared (full source value by design), so grow the
  // buffer on demand instead of overrunning it.  The accumulated length feeds a uint16
  // varstr length prefix, so bound the growth by the maximum payload it can express.
  const int32_t maxPayload = TSDB_MAX_FIELD_LEN - (int32_t)VARSTR_HEADER_SIZE;
  if (hasNchar && type == TSDB_DATA_TYPE_VARCHAR) {
    TdUcs4 *newBuf = taosMemoryCalloc((varDataLen(input) + 1) * TSDB_NCHAR_SIZE, 1);
    if (NULL == newBuf) {
      return terrno;
    }
    int32_t len = varDataLen(input);
    bool    ret =
        taosMbsToUcs4(varDataVal(input), len, newBuf, (varDataLen(input) + 1) * TSDB_NCHAR_SIZE, &len, charsetCxt);
    if (!ret) {
      taosMemoryFree(newBuf);
      return TSDB_CODE_SCALAR_CONVERT_NCHAR_ERROR;
    }
    if ((int32_t)*dataLen + len > maxPayload) {
      qError("concat result needs %d bytes, buffer capacity is %d", (int32_t)*dataLen + len, maxPayload);
      taosMemoryFree(newBuf);
      return TSDB_CODE_QRY_NOT_ENOUGH_BUFFER;
    }
    if (*dataLen + len > *payloadCap) {
      int32_t newCap = *dataLen + len;
      char   *tmp = taosMemoryRealloc(*outputBuf, newCap + VARSTR_HEADER_SIZE);
      if (NULL == tmp) {
        taosMemoryFree(newBuf);
        return terrno;
      }
      *outputBuf = tmp;
      *payloadCap = newCap;
    }
    (void)memcpy(varDataVal(*outputBuf) + *dataLen, newBuf, len);
    *dataLen += len;
    taosMemoryFree(newBuf);
  } else {
    if ((int32_t)*dataLen + (int32_t)varDataLen(input) > maxPayload) {
      qError("concat result needs %d bytes, buffer capacity is %d",
             (int32_t)*dataLen + (int32_t)varDataLen(input), maxPayload);
      return TSDB_CODE_QRY_NOT_ENOUGH_BUFFER;
    }
    if (*dataLen + varDataLen(input) > *payloadCap) {
      int32_t newCap = *dataLen + varDataLen(input);
      char   *tmp = taosMemoryRealloc(*outputBuf, newCap + VARSTR_HEADER_SIZE);
      if (NULL == tmp) {
        return terrno;
      }
      *outputBuf = tmp;
      *payloadCap = newCap;
    }
    (void)memcpy(varDataVal(*outputBuf) + *dataLen, varDataVal(input), varDataLen(input));
    *dataLen += varDataLen(input);
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t getNumOfNullEntries(SColumnInfoData *pColumnInfoData, int32_t numOfRows) {
  int32_t numOfNulls = 0;
  if (!pColumnInfoData->hasNull) {
    return numOfNulls;
  }
  for (int i = 0; i < numOfRows; ++i) {
    if (pColumnInfoData->varmeta.offset[i] == -1) {
      numOfNulls++;
    }
  }
  return numOfNulls;
}

int32_t concatFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  int32_t           code = TSDB_CODE_SUCCESS;
  SColumnInfoData **pInputData = taosMemoryCalloc(inputNum, sizeof(SColumnInfoData *));
  SColumnInfoData  *pOutputData = pOutput->columnData;
  char            **input = taosMemoryCalloc(inputNum, POINTER_BYTES);
  char             *outputBuf = NULL;

  if (NULL == pInputData) {
    SCL_ERR_JRET(terrno);
  }
  if (NULL == input) {
    SCL_ERR_JRET(terrno);
  }

  int32_t inputLen = 0;
  int32_t numOfRows = 0;
  bool    hasNchar = (GET_PARAM_TYPE(pOutput) == TSDB_DATA_TYPE_NCHAR) ? true : false;
  for (int32_t i = 0; i < inputNum; ++i) {
    numOfRows = TMAX(pInput[i].numOfRows, numOfRows);
  }
  int32_t outputLen = VARSTR_HEADER_SIZE;
  for (int32_t i = 0; i < inputNum; ++i) {
    if (IS_NULL_TYPE(GET_PARAM_TYPE(&pInput[i]))) {
      colDataSetNNULL(pOutputData, 0, numOfRows);
      pOutput->numOfRows = numOfRows;
      goto _return;
    }
    pInputData[i] = pInput[i].columnData;
    int32_t factor = 1;
    if (hasNchar && (GET_PARAM_TYPE(&pInput[i]) == TSDB_DATA_TYPE_VARCHAR)) {
      factor = TSDB_NCHAR_SIZE;
    }
    outputLen += pInputData[i]->info.bytes * factor;
  }

  outputBuf = taosMemoryCalloc(outputLen, 1);
  if (NULL == outputBuf) {
    SCL_ERR_JRET(terrno);
  }
  int32_t payloadCap = outputLen - VARSTR_HEADER_SIZE;

  for (int32_t k = 0; k < numOfRows; ++k) {
    bool hasNull = false;
    for (int32_t i = 0; i < inputNum; ++i) {
      if (colDataIsNull_s(pInputData[i], k) || IS_NULL_TYPE(GET_PARAM_TYPE(&pInput[i]))) {
        colDataSetNULL(pOutputData, k);
        hasNull = true;
        break;
      }
    }

    if (hasNull) {
      continue;
    }

    VarDataLenT dataLen = 0;
    for (int32_t i = 0; i < inputNum; ++i) {
      int32_t rowIdx = (pInput[i].numOfRows == 1) ? 0 : k;
      input[i] = colDataGetData(pInputData[i], rowIdx);

      SCL_ERR_JRET(concatCopyHelper(input[i], &outputBuf, hasNchar, GET_PARAM_TYPE(&pInput[i]), &dataLen,
                                    pInput->charsetCxt, &payloadCap));
    }
    varDataSetLen(outputBuf, dataLen);
    SCL_ERR_JRET(colDataSetVal(pOutputData, k, outputBuf, false));
  }

  pOutput->numOfRows = numOfRows;

_return:
  taosMemoryFree(input);
  taosMemoryFree(outputBuf);
  taosMemoryFree(pInputData);
  SCL_RET(code);
}

int32_t concatWsFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  int32_t           code = TSDB_CODE_SUCCESS;
  SColumnInfoData **pInputData = taosMemoryCalloc(inputNum, sizeof(SColumnInfoData *));
  SColumnInfoData  *pOutputData = pOutput->columnData;
  char             *outputBuf = NULL;

  if (NULL == pInputData) {
    SCL_ERR_JRET(terrno);
  }

  int32_t inputLen = 0;
  int32_t numOfRows = 0;
  bool    hasNchar = (GET_PARAM_TYPE(pOutput) == TSDB_DATA_TYPE_NCHAR) ? true : false;
  for (int32_t i = 0; i < inputNum; ++i) {
    numOfRows = TMAX(pInput[i].numOfRows, numOfRows);
  }
  int32_t outputLen = VARSTR_HEADER_SIZE;
  for (int32_t i = 0; i < inputNum; ++i) {
    if (IS_NULL_TYPE(GET_PARAM_TYPE(&pInput[i]))) {
      colDataSetNNULL(pOutputData, 0, numOfRows);
      pOutput->numOfRows = numOfRows;
      goto _return;
    }
    pInputData[i] = pInput[i].columnData;
    int32_t factor = 1;
    if (hasNchar && (GET_PARAM_TYPE(&pInput[i]) == TSDB_DATA_TYPE_VARCHAR)) {
      factor = TSDB_NCHAR_SIZE;
    }

    if (i == 0) {
      // calculate required separator space
      outputLen += pInputData[i]->info.bytes * factor * (inputNum - 2);
    } else {
      outputLen += pInputData[i]->info.bytes * factor;
    }
  }

  outputBuf = taosMemoryCalloc(outputLen, 1);
  if (NULL == outputBuf) {
    SCL_ERR_JRET(terrno);
  }
  int32_t payloadCap = outputLen - VARSTR_HEADER_SIZE;

  for (int32_t k = 0; k < numOfRows; ++k) {
    if (colDataIsNull_s(pInputData[0], k) || IS_NULL_TYPE(GET_PARAM_TYPE(&pInput[0]))) {
      colDataSetNULL(pOutputData, k);
      continue;
    }

    VarDataLenT dataLen = 0;
    bool        hasNull = false;
    for (int32_t i = 1; i < inputNum; ++i) {
      if (colDataIsNull_s(pInputData[i], k) || IS_NULL_TYPE(GET_PARAM_TYPE(&pInput[i]))) {
        hasNull = true;
        break;
      }

      int32_t rowIdx = (pInput[i].numOfRows == 1) ? 0 : k;

      SCL_ERR_JRET(concatCopyHelper(colDataGetData(pInputData[i], rowIdx), &outputBuf, hasNchar,
                                    GET_PARAM_TYPE(&pInput[i]), &dataLen, pInput->charsetCxt, &payloadCap));

      if (i < inputNum - 1) {
        // insert the separator
        char *sep = (pInput[0].numOfRows == 1) ? colDataGetData(pInputData[0], 0) : colDataGetData(pInputData[0], k);
        SCL_ERR_JRET(concatCopyHelper(sep, &outputBuf, hasNchar, GET_PARAM_TYPE(&pInput[0]), &dataLen,
                                      pInput->charsetCxt, &payloadCap));
      }
    }

    if (hasNull) {
      colDataSetNULL(pOutputData, k);
      (void)memset(outputBuf, 0, dataLen);
    } else {
      varDataSetLen(outputBuf, dataLen);
      SCL_ERR_JRET(colDataSetVal(pOutputData, k, outputBuf, false));
    }
  }

  pOutput->numOfRows = numOfRows;

_return:
  taosMemoryFree(outputBuf);
  taosMemoryFree(pInputData);

  return code;
}

static int32_t doCaseConvFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput, _conv_fn convFn) {
  int32_t type = GET_PARAM_TYPE(pInput);

  SColumnInfoData *pInputData = pInput->columnData;
  SColumnInfoData *pOutputData = pOutput->columnData;

  int32_t outputLen = colDataGetLength(pInputData, pInput->numOfRows);
  char   *outputBuf = taosMemoryCalloc(outputLen, 1);
  if (outputBuf == NULL) {
    SCL_ERR_RET(terrno);
  }

  char *output = outputBuf;

  for (int32_t i = 0; i < pInput->numOfRows; ++i) {
    if (colDataIsNull_s(pInputData, i)) {
      colDataSetNULL(pOutputData, i);
      continue;
    }

    char   *input = colDataGetData(pInput[0].columnData, i);
    int32_t len = varDataLen(input);
    if (type == TSDB_DATA_TYPE_VARCHAR) {
      for (int32_t j = 0; j < len; ++j) {
        *(varDataVal(output) + j) = convFn(*(varDataVal(input) + j));
      }
    } else {  // NCHAR
      for (int32_t j = 0; j < len / TSDB_NCHAR_SIZE; ++j) {
        *((uint32_t *)varDataVal(output) + j) = convFn(*((uint32_t *)varDataVal(input) + j));
      }
    }
    varDataSetLen(output, len);
    int32_t code = colDataSetVal(pOutputData, i, output, false);
    if (TSDB_CODE_SUCCESS != code) {
      taosMemoryFree(outputBuf);
      SCL_ERR_RET(code);
    }
    output += varDataTLen(output);
  }

  pOutput->numOfRows = pInput->numOfRows;
  taosMemoryFree(outputBuf);

  return TSDB_CODE_SUCCESS;
}

static int32_t doTrimFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput, _trim_space_fn trimSpaceFn,
                              _trim_fn trimFn) {
  int32_t          code = TSDB_CODE_SUCCESS;
  SColumnInfoData *pInputData[2];
  SColumnInfoData *pOutputData = pOutput[0].columnData;
  int32_t          outputLen;
  int32_t          numOfRows;
  pInputData[0] = pInput[0].columnData;
  if (inputNum == 3) {
    pInputData[1] = pInput[1].columnData;
    outputLen = pInputData[1]->info.bytes;
    numOfRows = TMAX(pInput[0].numOfRows, pInput[1].numOfRows);
  } else {
    outputLen = pInputData[0]->info.bytes;
    numOfRows = pInput[0].numOfRows;
  }
  int32_t bufLen = outputLen;
  char   *outputBuf = taosMemoryCalloc(bufLen, 1);
  if (outputBuf == NULL) {
    SCL_ERR_RET(terrno);
  }

  if (inputNum == 3) {
    bool hasNullType = (IS_NULL_TYPE(GET_PARAM_TYPE(&pInput[0])) || IS_NULL_TYPE(GET_PARAM_TYPE(&pInput[1])));

    if (hasNullType || (pInput[0].numOfRows == 1 && colDataIsNull_s(pInputData[0], 0)) ||
        (pInput[1].numOfRows == 1 && colDataIsNull_s(pInputData[1], 0))) {
      colDataSetNNULL(pOutputData, 0, numOfRows);
    }

    for (int32_t i = 0; i < numOfRows; ++i) {
      int32_t colIdx1 = (pInput[0].numOfRows == 1) ? 0 : i;
      int32_t colIdx2 = (pInput[1].numOfRows == 1) ? 0 : i;
      if (colDataIsNull_s(pInputData[0], colIdx1) || colDataIsNull_s(pInputData[1], colIdx2)) {
        colDataSetNULL(pOutputData, i);
        continue;
      }
      char *input = colDataGetData(pInputData[1], colIdx2);
      // The output buffer is sized by the declared column width; a virtual table column may
      // carry a value wider than declared (full source value by design) -- grow it per row.
      if (bufLen < varDataLen(input) + VARSTR_HEADER_SIZE) {
        bufLen = varDataLen(input) + VARSTR_HEADER_SIZE;
        char *tmp = taosMemoryRealloc(outputBuf, bufLen);
        if (tmp == NULL) {
          SCL_ERR_JRET(terrno);
        }
        outputBuf = tmp;
      }
      char *output = outputBuf;
      SCL_ERR_JRET(trimFn(input, colDataGetData(pInputData[0], colIdx1), output, GET_PARAM_TYPE(&pInput[1]),
                          GET_PARAM_TYPE(&pInput[0]), pInput->charsetCxt));
      SCL_ERR_JRET(colDataSetVal(pOutputData, i, output, false));
    }
  } else {
    for (int32_t i = 0; i < numOfRows; ++i) {
      if (colDataIsNull_s(pInputData[0], i)) {
        colDataSetNULL(pOutputData, i);
        continue;
      }
      int32_t type = GET_PARAM_TYPE(pInput);
      char   *input = colDataGetData(pInputData[0], i);
      // The output buffer is sized by the declared column width; a virtual table column may
      // carry a value wider than declared (full source value by design) -- grow it per row.
      if (bufLen < varDataLen(input) + VARSTR_HEADER_SIZE) {
        bufLen = varDataLen(input) + VARSTR_HEADER_SIZE;
        char *tmp = taosMemoryRealloc(outputBuf, bufLen);
        if (tmp == NULL) {
          SCL_ERR_JRET(terrno);
        }
        outputBuf = tmp;
      }
      char   *output = outputBuf;
      int32_t len = varDataLen(input);
      int32_t charLen = (type == TSDB_DATA_TYPE_VARCHAR) ? len : len / TSDB_NCHAR_SIZE;
      trimSpaceFn(input, output, type, charLen, pInput->charsetCxt);
      SCL_ERR_JRET(colDataSetVal(pOutputData, i, output, false));
    }
  }
  pOutput->numOfRows = numOfRows;
_return:
  taosMemoryFree(outputBuf);
  return code;
}

static int32_t findPosBytes(char *orgStr, char *delimStr, int32_t orgLen,
                            int32_t delimLen, int32_t charNums, bool isNchar,
                            void *charsetCxt) {
  uint8_t *boundaries = NULL;
  SCL_ERR_RET(scalarCharBoundaries(orgStr, orgLen, isNchar, charsetCxt, &boundaries));
  int64_t count = charNums > 0 ? (int64_t)charNums : -(int64_t)charNums;
  int32_t result = charNums > 0 ? orgLen : 0;
  int32_t pos = charNums > 0 ? 0 : orgLen - (delimStr ? delimLen : 1);
  int32_t step = charNums > 0 ? 1 : -1;
  for (; pos >= 0 && pos < orgLen; pos += step) {
    if (!boundaries[pos]) continue;
    if (delimStr && (pos + delimLen > orgLen || !boundaries[pos + delimLen] ||
                     memcmp(orgStr + pos, delimStr, delimLen) != 0)) continue;
    if (--count == 0) {
      result = pos + (charNums < 0 && delimStr ? delimLen : 0);
      break;
    }
    if (delimStr) pos += step * (delimLen - 1);
  }
  taosMemoryFree(boundaries);
  return result;
}

// Negative positions outside the int32 range cannot address any TDengine
// string (the maximum field length is far below 2^31), and remote dialects
// such as MySQL return an empty string for them.  Map them to position 0 so
// local evaluation returns an empty string as well.
static int32_t substrParamToInt32(const SScalarParam *pParam, SColumnInfoData *pData, int32_t row) {
  int16_t    type = GET_PARAM_TYPE(pParam);
  const void *data = colDataGetData(pData, row);
  STypeMod   typeMod = typeGetTypeModFromColInfo(&pData->info);

  if (type == TSDB_DATA_TYPE_FLOAT || type == TSDB_DATA_TYPE_DOUBLE) {
    double v = (type == TSDB_DATA_TYPE_FLOAT) ? (double)GET_FLOAT_VAL(data) : GET_DOUBLE_VAL(data);
    if (isnan(v)) return 0;
    if (v >= (double)INT32_MAX) return INT32_MAX;
    if (v <= (double)INT32_MIN) return 0;
    return (int32_t)v;
  }

  if (IS_DECIMAL_TYPE(type)) {
    uint8_t prec = 0, scale = 0;
    extractTypeFromTypeMod((uint8_t)type, typeMod, &prec, &scale, NULL);
    char buf[64] = {0};
    if (decimalToStr((const DecimalType *)data, (int8_t)type, (int8_t)prec, (int8_t)scale, buf,
                     (int32_t)sizeof(buf)) != TSDB_CODE_SUCCESS) {
      return 0;
    }
    int64_t v = taosStr2Int64(buf, NULL, 10);
    if (v > INT32_MAX) return INT32_MAX;
    if (v <= INT32_MIN) return 0;
    return (int32_t)v;
  }

  if (IS_UNSIGNED_NUMERIC_TYPE(type)) {
    uint64_t v = 0;
    GET_TYPED_DATA(v, uint64_t, type, data, typeMod);
    return v > (uint64_t)INT32_MAX ? INT32_MAX : (int32_t)v;
  }

  int64_t v = 0;
  GET_TYPED_DATA(v, int64_t, type, data, typeMod);
  if (v > INT32_MAX) return INT32_MAX;
  if (v <= INT32_MIN) return 0;
  return (int32_t)v;
}

int32_t substrFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  int32_t          code = TSDB_CODE_SUCCESS;
  SColumnInfoData *pInputData[3];
  SColumnInfoData *pOutputData = pOutput->columnData;

  for (int32_t i = 0; i < inputNum; ++i) {
    pInputData[i] = pInput[i].columnData;
  }

  // Determine buffer size based on input/output types
  int16_t inputType = GET_PARAM_TYPE(&pInput[0]);
  int16_t outputType = GET_PARAM_TYPE(&pOutput[0]);
  bool    isBlob = IS_STR_DATA_BLOB(inputType) || IS_STR_DATA_BLOB(outputType);

  // For BLOB: TSDB_MAX_BLOB_LEN is the total on-disk size including the 4-byte
  // BLOBSTR_HEADER_SIZE, so it is exactly the output buffer capacity.
  // For non-BLOB: use original approach with input data size
  int32_t outputLen = isBlob ? TSDB_MAX_BLOB_LEN : pInputData[0]->info.bytes;
  char   *outputBuf = taosMemoryMalloc(outputLen);
  if (outputBuf == NULL) {
    qError("substr function memory allocation failure. size: %d", outputLen);
    return terrno;
  }

  int32_t numOfRows = 0;
  for (int32_t i = 0; i < inputNum; ++i) {
    numOfRows = TMAX(pInput[i].numOfRows, numOfRows);
  }

  bool hasNullType = (IS_NULL_TYPE(GET_PARAM_TYPE(&pInput[0])) || IS_NULL_TYPE(GET_PARAM_TYPE(&pInput[1])) ||
                      (inputNum == 3 && IS_NULL_TYPE(GET_PARAM_TYPE(&pInput[2]))));

  if (hasNullType || (pInput[0].numOfRows == 1 && colDataIsNull_s(pInputData[0], 0)) ||
      (pInput[1].numOfRows == 1 && colDataIsNull_s(pInputData[1], 0)) ||
      (inputNum == 3 && (pInput[2].numOfRows == 1 && colDataIsNull_s(pInputData[2], 0)))) {
    colDataSetNNULL(pOutputData, 0, numOfRows);
    pOutput->numOfRows = numOfRows;
    goto _return;
  }

  int32_t colIdx[3];
  for (int32_t i = 0; i < numOfRows; ++i) {
    colIdx[0] = (pInput[0].numOfRows == 1) ? 0 : i;
    colIdx[1] = (pInput[1].numOfRows == 1) ? 0 : i;
    if (inputNum == 3) {
      colIdx[2] = (pInput[2].numOfRows == 1) ? 0 : i;
    }

    if (colDataIsNull_s(pInputData[0], colIdx[0]) || colDataIsNull_s(pInputData[1], colIdx[1]) ||
        (inputNum == 3 && colDataIsNull_s(pInputData[2], colIdx[2]))) {
      colDataSetNULL(pOutputData, i);
      continue;
    }

    int32_t subPos = substrParamToInt32(&pInput[1], pInputData[1], colIdx[1]);
    int32_t subLen = INT16_MAX;
    if (inputNum == 3) {
      subLen = substrParamToInt32(&pInput[2], pInputData[2], colIdx[2]);
    }

    if (subPos == 0 || subLen < 1) {
      int32_t outputType = GET_PARAM_TYPE(pOutput);
      if (IS_STR_DATA_BLOB(outputType)) {
        *(BlobDataLenT *)(outputBuf) = 0;
      } else {
        *(VarDataLenT *)(outputBuf) = 0;
      }
      SCL_ERR_JRET(colDataSetVal(pOutputData, i, outputBuf, false));
      continue;
    }

    char   *input = colDataGetData(pInputData[0], colIdx[0]);
    int32_t inputType = GET_PARAM_TYPE(&pInput[0]);
    int32_t len;
    char   *dataStart;

    // Get data length and start position based on type
    if (IS_STR_DATA_BLOB(inputType)) {
      len = blobDataLen(input);
      dataStart = blobDataVal(input);
    } else {
      len = varDataLen(input);
      dataStart = varDataVal(input);
    }

    int32_t startPosBytes;
    int32_t endPosBytes = len;

    if (IS_STR_DATA_BLOB(inputType)) {
      // BLOB uses byte positions (similar to VARCHAR)
      if (subPos > 0) {
        startPosBytes = (int32_t)TMIN((int64_t)subPos - 1, (int64_t)len);
      } else {
        startPosBytes = (int32_t)TMAX((int64_t)len + subPos, 0);
      }

      if (inputNum == 3) {
        endPosBytes = (int32_t)TMIN((int64_t)startPosBytes + subLen, (int64_t)len);
      }
    } else {
      // VARCHAR/NCHAR character position logic
      if (subPos > 0) {
        if (inputType == TSDB_DATA_TYPE_VARCHAR) {
          startPosBytes = findPosBytes(dataStart, NULL, len, -1, subPos, false, pInput->charsetCxt);
          if (startPosBytes < 0) SCL_ERR_JRET(startPosBytes);
          startPosBytes = TMIN(startPosBytes, len);
        } else {
          startPosBytes = (int32_t)TMIN(((int64_t)subPos - 1) * TSDB_NCHAR_SIZE, (int64_t)len);
        }
      } else {
        if (inputType == TSDB_DATA_TYPE_VARCHAR) {
          startPosBytes = findPosBytes(dataStart, NULL, len, -1, subPos, false, pInput->charsetCxt);
          if (startPosBytes < 0) SCL_ERR_JRET(startPosBytes);
          startPosBytes = TMAX(startPosBytes, 0);
        } else {
          startPosBytes = (int32_t)TMAX((int64_t)len + (int64_t)subPos * TSDB_NCHAR_SIZE, 0);
        }
      }
      if (inputNum == 3) {
        if (inputType == TSDB_DATA_TYPE_VARCHAR) {
          int32_t remaining = len - startPosBytes;
          if (subLen >= remaining) {
            endPosBytes = len;
          } else {
            int32_t bytes = findPosBytes(dataStart + startPosBytes, NULL,
                                         remaining, -1, subLen + 1,
                                         false, pInput->charsetCxt);
            if (bytes < 0) SCL_ERR_JRET(bytes);
            endPosBytes = TMIN(startPosBytes + bytes, len);
          }
        } else {
          endPosBytes = (int32_t)TMIN((int64_t)startPosBytes + (int64_t)subLen * TSDB_NCHAR_SIZE, (int64_t)len);
        }
      }
    }

    char   *output = outputBuf;
    int32_t resLen = endPosBytes - startPosBytes;
    int32_t outputType = GET_PARAM_TYPE(pOutput);

    // Safety check: ensure result fits in output buffer
    int32_t maxDataLen = !(IS_STR_DATA_BLOB(outputType)) ? TSDB_MAX_FIELD_LEN
                                                         : TSDB_MAX_BLOB_LEN - BLOBSTR_HEADER_SIZE;
    if (resLen > maxDataLen) {
      qError("substr result too large: %d, max allowed: %d", resLen, maxDataLen);
      resLen = maxDataLen;
    }

    // The output buffer is sized by the declared column width; a virtual table column may
    // carry a value wider than declared (full source value by design) -- refuse to overrun.
    int32_t headerSize = IS_STR_DATA_BLOB(outputType) ? BLOBSTR_HEADER_SIZE : VARSTR_HEADER_SIZE;
    if (resLen + headerSize > outputLen) {
      qError("substr result needs %d bytes, buffer width is %d", resLen + headerSize, outputLen);
      SCL_ERR_JRET(TSDB_CODE_QRY_NOT_ENOUGH_BUFFER);
    }

    // Additional safety: ensure startPosBytes is within input data bounds
    if (startPosBytes < 0 || startPosBytes > len) {
      qError("substr startPos out of bounds: %d, data len: %d", startPosBytes, len);
      colDataSetNULL(pOutputData, i);
      continue;
    }

    if (resLen > 0) {
      if (IS_STR_DATA_BLOB(outputType)) {
        // BLOB: 4-byte header
        memcpy(output + BLOBSTR_HEADER_SIZE , dataStart + startPosBytes, resLen);
        *(BlobDataLenT *)(output) = resLen;
      } else {
        // VARCHAR/NCHAR: 2-byte header
        memcpy(output + VARSTR_HEADER_SIZE, dataStart + startPosBytes, resLen);
        *(VarDataLenT *)(output) = resLen;
      }
    } else {
      if (IS_STR_DATA_BLOB(outputType)) {
        *(BlobDataLenT *)(output) = 0;
      } else {
        *(VarDataLenT *)(output) = 0;
      }
    }

    SCL_ERR_JRET(colDataSetVal(pOutputData, i, outputBuf, false));
  }

  pOutput->numOfRows = numOfRows;
_return:
  taosMemoryFree(outputBuf);

  return code;
}

static int32_t matchInSetFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput,
                                  bool (*compare)(const char *, int32_t, const char *, int32_t)) {
  int32_t code = TSDB_CODE_SUCCESS;

  SColumnInfoData *pats = pInput[0].columnData, *sets = pInput[1].columnData, *seps = NULL;
  char            *patstr = NULL, *setstr = NULL, *sepstr = ",";  // "," is the default seperator
  int32_t          patLen = 0, setLen = 0, sepLen = 1;
  int32_t          patNum = pInput[0].numOfRows, setNum = pInput[1].numOfRows, sepNum = 0;
  bool             needFreePat = false, needFreeSep = false;

  if (inputNum == 3) {
    sepNum = pInput[2].numOfRows;
    seps = pInput[2].columnData;
  }
  int32_t numOfRows = TMAX(TMAX(patNum, setNum), sepNum);

  int32_t setType = GET_PARAM_TYPE(&pInput[1]);

  if ((IS_NULL_TYPE(GET_PARAM_TYPE(&pInput[0])) || IS_NULL_TYPE(setType)) ||
      (patNum == 1 && colDataIsNull_s(pats, 0)) || (setNum == 1 && colDataIsNull_s(sets, 0))) {
    colDataSetNNULL(pOutput->columnData, 0, numOfRows);
    pOutput->numOfRows = numOfRows;
    return code;
  }

  // if there's only one pat/set/sep, get it now to improve performance
  if (patNum == 1) {
    patLen = varDataLen(colDataGetData(pats, 0));
    patstr = varDataVal(colDataGetData(pats, 0));
    if (GET_PARAM_TYPE(&pInput[0]) != setType) {
      SCL_ERR_JRET(convBetweenNcharAndVarchar(patstr, &patstr, patLen, &patLen, setType, pInput[0].charsetCxt));
      needFreePat = true;
    }
  }

  if (setNum == 1) {
    setLen = varDataLen(colDataGetData(sets, 0));
    setstr = varDataVal(colDataGetData(sets, 0));
  }

  if (sepNum == 0) {
    // use default seperator if was not provided, but we may need to convert it to nchar.
    if (setType == TSDB_DATA_TYPE_NCHAR) {
      SCL_ERR_JRET(convVarcharToNchar(sepstr, &sepstr, 1, &sepLen, pInput->charsetCxt));
      needFreeSep = true;
    }
  } else if (sepNum > 1) {
    // do nothing in this case
  } else if (colDataIsNull_s(seps, 0)) {
    // treat null seperator as empty
    sepstr = NULL;
    sepLen = 0;
  } else {
    sepLen = varDataLen(colDataGetData(seps, 0));
    sepstr = varDataVal(colDataGetData(seps, 0));
    if (sepLen > 0 && GET_PARAM_TYPE(&pInput[2]) != setType) {
      SCL_ERR_JRET(convBetweenNcharAndVarchar(sepstr, &sepstr, sepLen, &sepLen, setType, pInput[2].charsetCxt));
      needFreeSep = true;
    }
  }

  bool utf8 = strcasecmp(taosConvCharset(pInput[1].charsetCxt),
                         DEFAULT_MBS_ENCODEC) == 0;

  for (int32_t i = 0; i < numOfRows; ++i) {
    int64_t offset = 0;

    // get set first is better for performance because some alloc/free of pat & sep can be avoided.
    if (setNum > 1) {
      if (colDataIsNull_s(sets, i)) {
        colDataSetNULL(pOutput->columnData, i);
        continue;
      }
      setstr = varDataVal(colDataGetData(sets, i));
      setLen = varDataLen(colDataGetData(sets, i));
    }

    if (patNum > 1) {
      if (colDataIsNull_s(pats, i)) {
        colDataSetNULL(pOutput->columnData, i);
        continue;
      }
      if (needFreePat) {
        taosMemoryFree(patstr);
        needFreePat = false;
      }
      patstr = varDataVal(colDataGetData(pats, i));
      patLen = varDataLen(colDataGetData(pats, i));
      if (patLen > 0 && GET_PARAM_TYPE(&pInput[0]) != setType) {
        SCL_ERR_JRET(convBetweenNcharAndVarchar(patstr, &patstr, patLen, &patLen, setType, pInput[0].charsetCxt));
        needFreePat = true;
      }
    }

    if (sepNum > 1) {
      if (needFreeSep) {
        taosMemoryFree(sepstr);
        needFreeSep = false;
      }
      if (colDataIsNull_s(seps, i)) {
        sepstr = NULL;
        sepLen = 0;
      } else {
        sepLen = varDataLen(colDataGetData(seps, i));
        sepstr = varDataVal(colDataGetData(seps, i));
        if (sepLen > 0 && GET_PARAM_TYPE(&pInput[2]) != setType) {
          SCL_ERR_JRET(convBetweenNcharAndVarchar(sepstr, &sepstr, sepLen, &sepLen, setType, pInput[2].charsetCxt));
          needFreeSep = true;
        }
      }
    }

    // compare pat & set directly when seperator is empty
    if (sepLen == 0) {
      if (compare(patstr, patLen, setstr, setLen)) {
        offset = 1;
      }
      colDataSetInt64(pOutput->columnData, i, &offset);
      continue;
    }

    char *start = setstr;
    for (int32_t j = 0; start < setstr + setLen; j++) {
      char *end = start;

      while (true) {
        // set [end] to the end of [setstr] if not enough characters for a seperator
        if (end + sepLen > setstr + setLen) {
          end = setstr + setLen;
          break;
        }
        // a seperator is found
        if (memcmp(end, sepstr, sepLen) == 0) {
          break;
        }
        // not a seperator, advance one character
        if (setType == TSDB_DATA_TYPE_NCHAR) {
          end += TSDB_NCHAR_SIZE;
        } else if (utf8) {
          for (end++; end - setstr < setLen && ((*end & 0xC0) == 0x80); end++)
            ;
        } else {
          end++;
        }
      }

      if (compare(patstr, patLen, start, end - start)) {
        offset = j + 1;
        break;
      }

      start = end + sepLen;
    }

    colDataSetInt64(pOutput->columnData, i, &offset);
  }

  pOutput->numOfRows = numOfRows;

_return:
  if (needFreePat) {
    taosMemoryFree(patstr);
  }
  if (needFreeSep) {
    taosMemoryFree(sepstr);
  }

  return code;
}

static bool findInSetCompare(const char *a, int32_t aLen, const char *b, int32_t bLen) {
  return (aLen == bLen) && (memcmp(a, b, aLen) == 0);
}

int32_t findInSetFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  return matchInSetFunction(pInput, inputNum, pOutput, findInSetCompare);
}

static bool likeInSetCompare(const char *a, int32_t aLen, const char *b, int32_t bLen) {
  // a = pattern, b = input string from set
  SPatternCompareInfo pInfo = PATTERN_COMPARE_INFO_INITIALIZER;
  return patternMatch(a, aLen, b, bLen, &pInfo) == TSDB_PATTERN_MATCH;
}

static bool wcsLikeInSetCompare(const char *a, int32_t aLen, const char *b, int32_t bLen) {
  // a = pattern, b = input string from set
  SPatternCompareInfo pInfo = PATTERN_COMPARE_INFO_INITIALIZER;
  return wcsPatternMatch((TdUcs4 *)a, aLen / TSDB_NCHAR_SIZE, (TdUcs4 *)b, bLen / TSDB_NCHAR_SIZE, &pInfo) ==
         TSDB_PATTERN_MATCH;
}

int32_t likeInSetFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  if (GET_PARAM_TYPE(&pInput[1]) == TSDB_DATA_TYPE_NCHAR) {
    return matchInSetFunction(pInput, inputNum, pOutput, wcsLikeInSetCompare);
  }
  return matchInSetFunction(pInput, inputNum, pOutput, likeInSetCompare);
}

// to improve performance, the implementation of regexp_in_set is a little different from
// find_in_set & like_in_set.

static int32_t regexpInSetCompare(const char *a, int32_t aLen, const char *b, int32_t bLen, void *charsetCxt,
                                  bool *matched) {
  // a = regex pattern, b = input string from set
  char patBuf[256], strBuf[256];
  *matched = false;

  // An empty pattern matches nothing. Linux returns the same result because the
  // shared regex cache refuses zero-length keys; without this guard engines
  // that accept "" (e.g. the MSVC build) report a match on the first element.
  if (aLen <= 0) {
    return TSDB_CODE_SUCCESS;
  }

  char *pattern = patBuf, *str = strBuf;
  if (aLen >= sizeof(patBuf)) {
    pattern = taosMemoryMalloc(aLen + 1);
    if (NULL == pattern) {
      return terrno;  // terrno has been set
    }
  }
  (void)memcpy(pattern, a, aLen);
  pattern[aLen] = 0;

  if (bLen >= sizeof(strBuf)) {
    str = taosMemoryMalloc(bLen + 1);
    if (NULL == str) {
      if (pattern != patBuf) {
        taosMemoryFree(pattern);
      }
      return terrno;  // terrno has been set
    }
  }
  (void)memcpy(str, b, bLen);
  str[bLen] = 0;

  // taosExecRegexMatchCharset() picks the engine: PCRE2 in UTF mode on Windows (the CRT
  // engine there is byte oriented) and the POSIX engine everywhere else.
  int32_t ret = taosExecRegexMatchCharset(str, pattern, charsetCxt);

_return:
  if (str != strBuf) {
    taosMemoryFree(str);
  }
  if (pattern != patBuf) {
    taosMemoryFree(pattern);
  }

  if (ret == 0) {
    *matched = true;
  } else if (ret != 1) {
    return ret;  // regex error
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t regexpInSetToUcs4(const SScalarParam *pParam, int32_t row,
                                 char **ppUcs4, int32_t *pUcs4Len) {
  *ppUcs4 = NULL;
  *pUcs4Len = 0;
  char   *value = colDataGetData(pParam->columnData, row);
  char   *input = varDataVal(value);
  int32_t inputLen = varDataLen(value);
  int32_t cap = GET_PARAM_TYPE(pParam) == TSDB_DATA_TYPE_NCHAR
                    ? inputLen
                    : inputLen * TSDB_NCHAR_SIZE;

  *ppUcs4 = taosMemoryCalloc(cap > 0 ? cap : 1, 1);
  if (*ppUcs4 == NULL) {
    return terrno;
  }

  if (GET_PARAM_TYPE(pParam) == TSDB_DATA_TYPE_NCHAR) {
    if (inputLen % TSDB_NCHAR_SIZE != 0) {
      taosMemoryFreeClear(*ppUcs4);
      return TSDB_CODE_SCALAR_CONVERT_NCHAR_ERROR;
    }
    memcpy(*ppUcs4, input, inputLen);
    *pUcs4Len = inputLen;
    return TSDB_CODE_SUCCESS;
  }

  if (!taosMbsToUcs4(input, inputLen, (TdUcs4 *)*ppUcs4, cap, pUcs4Len,
                     pParam->charsetCxt)) {
    taosMemoryFreeClear(*ppUcs4);
    return TSDB_CODE_SCALAR_CONVERT_NCHAR_ERROR;
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t regexpInSetUcs4ToMbs(const char *pUcs4, int32_t ucs4Len,
                                    char **ppMbs, int32_t *pMbsLen, void *charsetCxt) {
  *ppMbs = taosMemoryCalloc((size_t)ucs4Len + 1, 1);
  if (*ppMbs == NULL) {
    return terrno;
  }
  *pMbsLen = taosUcs4ToMbs((TdUcs4 *)pUcs4, ucs4Len, *ppMbs, charsetCxt);
  if (*pMbsLen < 0) {
    taosMemoryFreeClear(*ppMbs);
    return TSDB_CODE_SCALAR_CONVERT_NCHAR_ERROR;
  }
  return TSDB_CODE_SUCCESS;
}

static bool regexpInSetNextToken(const char* setUcs4, int32_t setLen,
                                 const char* sepUcs4, int32_t sepLen,
                                 int32_t* pNext, const char** ppToken,
                                 int32_t* pTokenLen) {
  if (*pNext < 0) {
    return false;
  }
  if (setLen == 0 && sepLen != 0) {
    return false;
  }
  if (setLen != 0 && *pNext == setLen) {
    return false;
  }

  *ppToken = setUcs4 + *pNext;
  int32_t end = *pNext;
  if (sepLen == 0) {
    end = setLen;
  } else {
    while (end + sepLen <= setLen &&
           memcmp(setUcs4 + end, sepUcs4, sepLen) != 0) {
      end += TSDB_NCHAR_SIZE;
    }
    if (end + sepLen > setLen) {
      end = setLen;
    }
  }

  *pTokenLen = end - *pNext;
  *pNext = sepLen == 0 || end == setLen ? -1 : end + sepLen;
  return true;
}

// Match one row after converting it once. Separators are first compacted to
// NUL UCS-4 code points, which remain safe MBS token boundaries after iconv.
static int32_t regexpInSetMatchUcs4Tokens(const char* patMbs, int32_t patMbsLen,
                                          char* setUcs4, int32_t setLen,
                                          const char* sepUcs4, int32_t sepLen,
                                          int64_t* pOffset, void *charsetCxt) {
  *pOffset = 0;
  if (sepLen != 0) {
    int32_t next = 0;
    int32_t write = 0;
    const char* tokenUcs4 = NULL;
    int32_t tokenLen = 0;

    while (regexpInSetNextToken(setUcs4, setLen, sepUcs4, sepLen, &next,
                                &tokenUcs4, &tokenLen)) {
      memmove(setUcs4 + write, tokenUcs4, tokenLen);
      write += tokenLen;
      if (next >= 0) {
        memset(setUcs4 + write, 0, TSDB_NCHAR_SIZE);
        write += TSDB_NCHAR_SIZE;
      }
    }
    setLen = write;
  }

  char* setMbs = NULL;
  int32_t setMbsLen = 0;
  int32_t code = regexpInSetUcs4ToMbs(setUcs4, setLen, &setMbs, &setMbsLen, charsetCxt);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }

  if (sepLen == 0) {
    bool matched = false;
    int32_t ret = regexpInSetCompare(patMbs, patMbsLen, setMbs, setMbsLen, charsetCxt, &matched);
    if (ret != TSDB_CODE_SUCCESS) code = ret;
    *pOffset = matched ? 1 : 0;
  } else {
    int32_t start = 0;
    int32_t tokenIndex = 0;
    while (start < setMbsLen) {
      int32_t end = start;
      while (end < setMbsLen && setMbs[end] != '\0') {
        ++end;
      }
      bool matched = false;
      int32_t ret = regexpInSetCompare(patMbs, patMbsLen, setMbs + start, end - start, charsetCxt, &matched);
      if (ret != TSDB_CODE_SUCCESS) { code = ret; break; }
      if (matched) {
        *pOffset = tokenIndex + 1;
        break;
      }
      ++tokenIndex;
      start = end + 1;
    }
  }

  taosMemoryFree(setMbs);
  return code;
}

int32_t regexpInSetFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  void *regexCharset = pInput[0].charsetCxt;

  int32_t code = TSDB_CODE_SUCCESS;

  SColumnInfoData *pats = pInput[0].columnData;
  SColumnInfoData *sets = pInput[1].columnData;
  SColumnInfoData *seps = inputNum == 3 ? pInput[2].columnData : NULL;
  int32_t patNum = pInput[0].numOfRows;
  int32_t setNum = pInput[1].numOfRows;
  int32_t sepNum = inputNum == 3 ? pInput[2].numOfRows : 0;
  int32_t numOfRows = TMAX(TMAX(patNum, setNum), sepNum);

  if (IS_NULL_TYPE(GET_PARAM_TYPE(&pInput[0])) ||
      IS_NULL_TYPE(GET_PARAM_TYPE(&pInput[1]))) {
    colDataSetNNULL(pOutput->columnData, 0, numOfRows);
    pOutput->numOfRows = numOfRows;
    return code;
  }

  TdUcs4 defaultSep = ',';

  for (int32_t i = 0; i < numOfRows; ++i) {
    int32_t patRow = patNum == 1 ? 0 : i;
    int32_t setRow = setNum == 1 ? 0 : i;
    int32_t sepRow = sepNum == 1 ? 0 : i;
    int64_t offset = 0;
    char   *patUcs4 = NULL;
    char   *setUcs4 = NULL;
    char   *sepUcs4 = inputNum == 3 ? NULL : (char *)&defaultSep;
    char   *patMbs = NULL;
    int32_t patLen = 0;
    int32_t setLen = 0;
    int32_t sepLen = inputNum == 3 ? 0 : TSDB_NCHAR_SIZE;
    int32_t patMbsLen = 0;

    if (colDataIsNull_s(pats, patRow) || colDataIsNull_s(sets, setRow)) {
      colDataSetNULL(pOutput->columnData, i);
      continue;
    }

    code = regexpInSetToUcs4(&pInput[0], patRow, &patUcs4, &patLen);
    if (code != TSDB_CODE_SUCCESS) {
      goto _row_return;
    }
    code = regexpInSetUcs4ToMbs(patUcs4, patLen, &patMbs, &patMbsLen, regexCharset);
    if (code != TSDB_CODE_SUCCESS) {
      goto _row_return;
    }
    code = regexpInSetToUcs4(&pInput[1], setRow, &setUcs4, &setLen);
    if (code != TSDB_CODE_SUCCESS) {
      goto _row_return;
    }

    if (inputNum == 3 && !colDataIsNull_s(seps, sepRow)) {
      code = regexpInSetToUcs4(&pInput[2], sepRow, &sepUcs4, &sepLen);
      if (code != TSDB_CODE_SUCCESS) {
        goto _row_return;
      }
    }

    // setUcs4 is private to this row, so token compaction cannot affect a
    // broadcast value used by another row.
    code = regexpInSetMatchUcs4Tokens(patMbs, patMbsLen, setUcs4, setLen,
                                      sepUcs4, sepLen, &offset, regexCharset);

    if (code == TSDB_CODE_SUCCESS) {
      colDataSetInt64(pOutput->columnData, i, &offset);
    }

_row_return:
    taosMemoryFree(patUcs4);
    taosMemoryFree(patMbs);
    taosMemoryFree(setUcs4);
    if (sepUcs4 != (char *)&defaultSep) {
      taosMemoryFree(sepUcs4);
    }
    if (code != TSDB_CODE_SUCCESS) {
      break;
    }
  }

  pOutput->numOfRows = numOfRows;
  return code;
}

static int32_t base32Encode(const uint8_t *in, int32_t inLen, char *out) {
  int buffer = 0, bits = 0;
  int outLen = 0;

  // process all input bytes
  for (int i = 0; i < inLen; i++) {
    buffer = (buffer << 8) | in[i];
    bits += 8;

    while (bits >= 5) {
      int v = (buffer >> (bits - 5)) & 0x1F;
      out[outLen++] = (v >= 26) ? (v - 26 + '2') : (v + 'A');
      bits -= 5;
    }
  }

  // process remaining bits
  if (bits > 0) {
    int v = (buffer << (5 - bits)) & 0x1F;
    out[outLen++] = (v >= 26) ? (v - 26 + '2') : (v + 'A');
  }

  out[outLen] = '\0';
  return outLen;
}

int32_t regexpExtractFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  void *regexCharset = pInput[0].charsetCxt;

  int32_t code = TSDB_CODE_SUCCESS;

  int32_t          numOfRows  = pInput[0].numOfRows;
  SColumnInfoData *pStrData   = pInput[0].columnData;
  SColumnInfoData *pPatData   = pInput[1].columnData;
  SColumnInfoData *pOutputData = pOutput->columnData;
  SRegexMatcher   *matcher = NULL;
  regmatch_t       localMatches[16];
  regmatch_t      *matchBuf = localMatches;
  regmatch_t      *heapMatches = NULL;

  if (numOfRows == 0) {
    pOutput->numOfRows = 0;
    return TSDB_CODE_SUCCESS;
  }

  if (IS_NULL_TYPE(GET_PARAM_TYPE(&pInput[0])) || IS_NULL_TYPE(GET_PARAM_TYPE(&pInput[1]))) {
    colDataSetNNULL(pOutputData, 0, numOfRows);
    pOutput->numOfRows = numOfRows;
    return TSDB_CODE_SUCCESS;
  }

  if (colDataIsNull_s(pPatData, 0)) {
    colDataSetNNULL(pOutputData, 0, numOfRows);
    pOutput->numOfRows = numOfRows;
    return TSDB_CODE_SUCCESS;
  }

  // Get group_idx (default 1; param[2] is an optional integer constant).
  // Read into int64_t first to avoid silent truncation/wrap for BIGINT/UBIGINT
  // placeholder values before the range check, then cast after validation.
  // An explicit SQL NULL group_idx propagates NULL to all output rows.
  int64_t groupIdxRaw = 1;
  if (inputNum == 3) {
    if (IS_NULL_TYPE(GET_PARAM_TYPE(&pInput[2])) || colDataIsNull_s(pInput[2].columnData, 0)) {
      colDataSetNNULL(pOutputData, 0, numOfRows);
      pOutput->numOfRows = numOfRows;
      return TSDB_CODE_SUCCESS;
    }
    GET_TYPED_DATA(groupIdxRaw, int64_t, GET_PARAM_TYPE(&pInput[2]),
                   colDataGetData(pInput[2].columnData, 0),
                   typeGetTypeModFromColInfo(&pInput[2].columnData->info));
  }
  if (groupIdxRaw < 0 || groupIdxRaw > REGEXP_EXTRACT_MAX_GROUP_IDX) {
    pOutput->numOfRows = numOfRows;
    SCL_ERR_RET(TSDB_CODE_FUNC_FUNTION_PARA_VALUE);
  }
  int32_t groupIdx = (int32_t)groupIdxRaw;

  // Build the pattern in the query charset used by the matching locale.
  char    patBuf[512];
  char   *patStr     = patBuf;
  int32_t patLen     = 0;
  bool    needFreePat = false;
  {
    char   *rawPat    = varDataVal(colDataGetData(pPatData, 0));
    int32_t rawPatLen = varDataLen(colDataGetData(pPatData, 0));
    if (GET_PARAM_TYPE(&pInput[1]) == TSDB_DATA_TYPE_NCHAR) {
      if (rawPatLen == 0) {
        patLen = 0;
        patStr = patBuf;
        patStr[0] = '\0';
      } else {
        patStr = NULL;  // ensure the conversion helper always mallocs a fresh heap buffer
        code = convNcharToVarchar(rawPat, &patStr, rawPatLen, &patLen, regexCharset);
        if (code != TSDB_CODE_SUCCESS) goto _exit;
        needFreePat = true;
        // The conversion helper allocates rawPatLen bytes (no +1 for NUL); when the
        // MBS output fills the buffer entirely there is no room for a terminator.
        // The regex engine requires a NUL-terminated string - grow by one byte.
        char *tmp = taosMemoryRealloc(patStr, patLen + 1);
        if (tmp == NULL) {
          taosMemoryFree(patStr);
          needFreePat = false;
          code = terrno;
          goto _exit;
        }
        patStr = tmp;
        patStr[patLen] = '\0';
      }
    } else {
      patLen = rawPatLen;
      if (patLen >= (int32_t)sizeof(patBuf)) {
        patStr = taosMemoryMalloc(patLen + 1);
        if (patStr == NULL) {
          code = terrno;
          goto _exit;
        }
        needFreePat = true;
      }
      (void)memcpy(patStr, rawPat, patLen);
      patStr[patLen] = '\0';
    }
  }

  // Validate and compile the constant pattern once: a malformed pattern fails
  // the statement before any row is visited, and every row reuses the matcher.
  code = taosRegexMatcherAcquire(patStr, 0, regexCharset, &matcher);
  if (code != TSDB_CODE_SUCCESS) {
    terrno = code;
    goto _exit;
  }

  size_t matchCount = (size_t)groupIdx + 1;
  if (matchCount > tListLen(localMatches)) {
    heapMatches = taosMemoryCalloc(matchCount, sizeof(*heapMatches));
    if (heapMatches == NULL) {
      code = terrno;
      goto _exit;
    }
    matchBuf = heapMatches;
  }

  // Each output cell is a VarData value, and for var-length types info.bytes
  // already includes the VARSTR_HEADER_SIZE length prefix plus payload space.
  int32_t outBufLen = pStrData->info.bytes;
  char   *outBuf    = taosMemoryMalloc(outBufLen);
  if (outBuf == NULL) {
    code = terrno;
    goto _exit;
  }

  int32_t strType = GET_PARAM_TYPE(&pInput[0]);
  bool    isNchar = (strType == TSDB_DATA_TYPE_NCHAR);

  // Null-termination buffer shared across rows  -  grown via realloc only when needed
  char   *strNt    = NULL;
  int32_t strNtCap = 0;

  for (int32_t i = 0; i < numOfRows; i++) {
    if (colDataIsNull_s(pStrData, i)) {
      colDataSetNULL(pOutputData, i);
      continue;
    }

    char   *strRaw = colDataGetData(pStrData, i);
    char   *strVal = varDataVal(strRaw);
    int32_t strLen = varDataLen(strRaw);

    // Grow the null-termination buffer only when the current row needs more space.
    // For NCHAR: MBS output is at most strLen bytes (UCS-4 byte count >= MBS byte count),
    // so strLen + 1 is a safe upper bound for both NCHAR and VARCHAR paths.
    if (strLen + 1 > strNtCap) {
      char *tmp = taosMemoryRealloc(strNt, strLen + 1);
      if (tmp == NULL) {
        code = terrno;
        break;
      }
      strNt    = tmp;
      strNtCap = strLen + 1;
    }

    // Convert input into a NUL-terminated scratch buffer in the query charset.
    // For NCHAR: convert UCS-4 directly into strNt - avoids per-row malloc/free.
    // For VARCHAR: preserve its raw byte semantics and just copy it.
    int32_t strMbsLen;
    if (isNchar) {
      strMbsLen = taosUcs4ToMbs((TdUcs4 *)strVal, strLen, strNt, regexCharset);
      if (strMbsLen < 0) {
        code = TSDB_CODE_SCALAR_CONVERT_NCHAR_ERROR;
        terrno = code;
        break;
      }
    } else {
      (void)memcpy(strNt, strVal, strLen);
      strMbsLen = strLen;
    }
    strNt[strMbsLen] = '\0';

    // The matcher keeps the code point semantics: on Windows the CRT engine counts
    // bytes, so a group like '(.)' would return a single byte of a multi byte
    // character and the UCS-4 conversion below would fail.
    int32_t matchStart = -1;
    int32_t matchLen   = 0;
    int     ret        = 0;
    if (patStr[0] == '\0') {
      // Same as taosExecRegexGroupsCharset(): an empty pattern never matches.
      ret = 1;
    } else {
      ret = taosRegexMatcherCaptures(matcher, strNt, matchCount, matchBuf, 0);
      if (ret == 0 && matchBuf[groupIdx].rm_so >= 0) {
        matchStart = matchBuf[groupIdx].rm_so;
        matchLen   = matchBuf[groupIdx].rm_eo - matchBuf[groupIdx].rm_so;
      }
    }
    if (ret == 1 || (ret == 0 && matchStart < 0)) {
      // no match, or the requested capture group did not participate
      colDataSetNULL(pOutputData, i);
    } else if (ret != 0) {
      qDebug("REGEXP_EXTRACT: match failed for pattern '%s', code: %d", patStr, ret);
      code = ret;
      terrno = code;
      break;
    } else {

      if (isNchar) {
        // Convert matched query-charset bytes back to NCHAR (UCS-4) directly into outBuf
        // to avoid a per-row malloc/free cycle.  The ucs4 output needs up to
        // matchLen * TSDB_NCHAR_SIZE bytes; outBuf is sized by the input column's declared
        // width, and a virtual table column may carry a value wider than declared (full
        // source value by design) -- grow the buffer to fit instead of overrunning it.
        if (matchLen * TSDB_NCHAR_SIZE + (int32_t)VARSTR_HEADER_SIZE > outBufLen) {
          int32_t newLen = matchLen * TSDB_NCHAR_SIZE + (int32_t)VARSTR_HEADER_SIZE;
          char   *tmp = taosMemoryRealloc(outBuf, newLen);
          if (NULL == tmp) {
            code = terrno;
            break;
          }
          outBuf = tmp;
          outBufLen = newLen;
        }
        int32_t matchedNcharLen = 0;
        bool    ok = taosMbsToUcs4(strNt + matchStart, matchLen,
                                                      (TdUcs4 *)(outBuf + VARSTR_HEADER_SIZE),
                                                      outBufLen - VARSTR_HEADER_SIZE,
                                                      &matchedNcharLen, regexCharset);
        if (!ok) {
          code = TSDB_CODE_SCALAR_CONVERT_NCHAR_ERROR;
          terrno = code;
          break;
        }
        *(VarDataLenT *)outBuf = matchedNcharLen;
        code = colDataSetVal(pOutputData, i, outBuf, false);
        if (code != TSDB_CODE_SUCCESS) terrno = code;
      } else {
        // outBuf is sized by the input column's declared width; a virtual table column
        // may carry a value wider than declared (full source value by design) -- grow the
        // buffer to fit the actual match instead of overrunning it.
        if (matchLen + (int32_t)VARSTR_HEADER_SIZE > outBufLen) {
          int32_t newLen = matchLen + (int32_t)VARSTR_HEADER_SIZE;
          char   *tmp = taosMemoryRealloc(outBuf, newLen);
          if (NULL == tmp) {
            code = terrno;
            break;
          }
          outBuf = tmp;
          outBufLen = newLen;
        }
        *(VarDataLenT *)outBuf = matchLen;
        (void)memcpy(outBuf + VARSTR_HEADER_SIZE, strNt + matchStart, matchLen);
        code = colDataSetVal(pOutputData, i, outBuf, false);
        if (code != TSDB_CODE_SUCCESS) terrno = code;
      }
    }

    if (code != TSDB_CODE_SUCCESS) break;
  }

  taosMemoryFree(strNt);
  taosMemoryFree(outBuf);
_exit:
  if (heapMatches != NULL) taosMemoryFree(heapMatches);
  taosRegexMatcherRelease(matcher);
  if (needFreePat) taosMemoryFree(patStr);
  pOutput->numOfRows = numOfRows;
  return code;
}

int32_t generateTotpSecretFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  SColumnInfoData *pInputData = pInput->columnData;
  SColumnInfoData *pOutputData = pOutput->columnData;

  char    secret[64] = {0};
  int32_t bufLen = (sizeof(secret) * 8) / 5 + 4 + VARSTR_HEADER_SIZE + 1;
  char   *pOutputBuf = taosMemoryMalloc(bufLen);
  if (!pOutputBuf) {
    qError("generate_totp_secret function alloc memory failed");
    return terrno;
  }
  for (int32_t i = 0; i < pInput->numOfRows; ++i) {
    if (colDataIsNull_s(pInputData, i)) {
      colDataSetNULL(pOutputData, i);
      continue;
    }
    char *input = colDataGetData(pInput[0].columnData, i);

    int len = taosGenerateTotpSecret(varDataVal(input), varDataLen(input), secret, sizeof(secret));
    if (len < 0) {
      taosMemoryFree(pOutputBuf);
      SCL_ERR_RET(TSDB_CODE_INTERNAL_ERROR);
    }

    char *output = pOutputBuf;
    len = base32Encode(secret, len, varDataVal(output));

    varDataSetLen(output, len);
    int32_t code = colDataSetVal(pOutputData, i, output, false);

    if (TSDB_CODE_SUCCESS != code) {
      taosMemoryFree(pOutputBuf);
      SCL_ERR_RET(code);
    }
  }

  pOutput->numOfRows = pInput->numOfRows;
  taosMemoryFree(pOutputBuf);

  return TSDB_CODE_SUCCESS;
}

static int32_t base32Decode(const char *in, int32_t inLen, uint8_t *out) {
  int     buffer = 0, bits = 0;
  int32_t outLen = 0;

  for (int32_t i = 0; i < inLen; i++) {
    char c = in[i];

    if (c >= 'a' && c <= 'z') {
      c -= 'a';
    } else if (c >= 'A' && c <= 'Z') {
      c -= 'A';
    } else if (c >= '2' && c <= '7') {
      c = c - '2' + 26;
    } else if (c == '=') {
      break;  // padding character
    } else {
      return -1;  // invalid character
    }
    buffer = (buffer << 5) | c;
    bits += 5;
    if (bits >= 8) {
      out[outLen++] = (buffer >> (bits - 8)) & 0xFF;
      bits -= 8;
    }
  }

  return outLen;  // success
}

// this function generates TOTP code based on the TOTP secret,
// it is not documented and only used for testing purpose to verify the correctness of
// TOTP code generation.
int32_t generateTotpCodeFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  SColumnInfoData *pInputData = pInput->columnData;
  SColumnInfoData *pOutputData = pOutput->columnData;
  char            *output = taosMemoryMalloc(VARSTR_HEADER_SIZE + 6 + 1);
  if (!output) {
    qError("generate_totp code function alloc memory failed");
    return terrno;
  }

  uint8_t secret[64] = {0};
  int32_t secretLen = 0;

  for (int32_t i = 0; i < pInput->numOfRows; ++i) {
    if (colDataIsNull_s(pInputData, i)) {
      colDataSetNULL(pOutputData, i);
      continue;
    }

    char *in = colDataGetData(pInput[0].columnData, i);
    if (varDataLen(in) > 100) {
      colDataSetNULL(pOutputData, i);
      qError("the %d secret is too long", i);
      continue;
    }

    secretLen = base32Decode(varDataVal(in), varDataLen(in), secret);
    if (secretLen <= 0) {
      qError("failed to decode the %d base32 secret", i);
      colDataSetNULL(pOutputData, i);
      continue;
    }

    int64_t totp = taosGenerateTotpCode(secret, secretLen, 6);
    if (totp < 0) {
      qError("failed to generate the %d totp code", i);
      colDataSetNULL(pOutputData, i);
      continue;
    }

    int len = taosFormatTotp(totp, 6, varDataVal(output), 7);
    varDataSetLen(output, len);
    int32_t code = colDataSetVal(pOutputData, i, output, false);
    if (TSDB_CODE_SUCCESS != code) {
      taosMemoryFree(output);
      SCL_ERR_RET(code);
    }
  }

  pOutput->numOfRows = pInput->numOfRows;
  taosMemoryFree(output);
  return TSDB_CODE_SUCCESS;
}

int32_t md5Function(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  SColumnInfoData *pInputData = pInput->columnData;
  SColumnInfoData *pOutputData = pOutput->columnData;
  int32_t          bufLen = TMAX(MD5_OUTPUT_LEN + VARSTR_HEADER_SIZE + 1, pInputData->info.bytes);
  char            *pOutputBuf = taosMemoryMalloc(bufLen);
  if (!pOutputBuf) {
    qError("md5 function alloc memory failed");
    return terrno;
  }
  for (int32_t i = 0; i < pInput->numOfRows; ++i) {
    if (colDataIsNull_s(pInputData, i)) {
      colDataSetNULL(pOutputData, i);
      continue;
    }
    char *input = colDataGetData(pInput[0].columnData, i);
    if (bufLen < varDataLen(input) + VARSTR_HEADER_SIZE) {
      bufLen = varDataLen(input) + VARSTR_HEADER_SIZE;
      // realloc failure leaves the original pOutputBuf intact; free it before bailing.
      char *tmp = taosMemoryRealloc(pOutputBuf, bufLen);
      if (!tmp) {
        taosMemoryFree(pOutputBuf);
        qError("md5 function alloc memory failed");
        return terrno;
      }
      pOutputBuf = tmp;
    }
    char *output = pOutputBuf;
    (void)memcpy(varDataVal(output), varDataVal(input), varDataLen(input));
    int32_t len = taosCreateMD5Hash(varDataVal(output), varDataLen(input), bufLen);
    varDataSetLen(output, len);
    int32_t code = colDataSetVal(pOutputData, i, output, false);
    if (TSDB_CODE_SUCCESS != code) {
      taosMemoryFree(pOutputBuf);
      SCL_ERR_RET(code);
    }
  }
  pOutput->numOfRows = pInput->numOfRows;
  taosMemoryFree(pOutputBuf);
  return TSDB_CODE_SUCCESS;
}

int32_t shaFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  SColumnInfoData *pInputData = pInput->columnData;
  SColumnInfoData *pOutputData = pOutput->columnData;
  int32_t          bufLen = TMAX(SHA1_OUTPUT_LEN + VARSTR_HEADER_SIZE + 1, pInputData->info.bytes);
  char            *pOutputBuf = taosMemoryMalloc(bufLen);
  if (!pOutputBuf) {
    qError("sha function alloc memory failed");
    return terrno;
  }
  for (int32_t i = 0; i < pInput->numOfRows; ++i) {
    if (colDataIsNull_s(pInputData, i)) {
      colDataSetNULL(pOutputData, i);
      continue;
    }
    char *input = colDataGetData(pInput[0].columnData, i);
    if (bufLen < varDataLen(input) + VARSTR_HEADER_SIZE) {
      bufLen = varDataLen(input) + VARSTR_HEADER_SIZE;
      // realloc failure leaves the original pOutputBuf intact; free it before bailing.
      char *tmp = taosMemoryRealloc(pOutputBuf, bufLen);
      if (!tmp) {
        taosMemoryFree(pOutputBuf);
        qError("sha function alloc memory failed");
        return terrno;
      }
      pOutputBuf = tmp;
    }
    char *output = pOutputBuf;
    (void)memcpy(varDataVal(output), varDataVal(input), varDataLen(input));
    int32_t len = taosCreateSHA1Hash(varDataVal(output), varDataLen(input), bufLen - VARSTR_HEADER_SIZE);
    varDataSetLen(output, len);
    int32_t code = colDataSetVal(pOutputData, i, output, false);
    if (TSDB_CODE_SUCCESS != code) {
      taosMemoryFree(pOutputBuf);
      SCL_ERR_RET(code);
    }
  }
  pOutput->numOfRows = pInput->numOfRows;
  taosMemoryFree(pOutputBuf);
  return TSDB_CODE_SUCCESS;
}

int32_t sha2Function(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  SColumnInfoData *pInputData = pInput->columnData;
  SColumnInfoData *pOutputData = pOutput->columnData;
  int32_t          numOfRows = TMAX(pInput[0].numOfRows, pInput[1].numOfRows);
  int32_t          bufLen = TMAX(SHA2_OUTPUT_LEN + VARSTR_HEADER_SIZE + 1, pInputData->info.bytes);
  char            *pOutputBuf = taosMemoryMalloc(bufLen);
  if (!pOutputBuf) {
    qError("sha2 function alloc memory failed");
    return terrno;
  }
  for (int32_t i = 0; i < numOfRows; ++i) {
    int32_t inputIdx = pInput[0].numOfRows == 1 ? 0 : i;
    int32_t digestIdx = pInput[1].numOfRows == 1 ? 0 : i;
    if (colDataIsNull_s(pInputData, inputIdx) || colDataIsNull_s(pInput[1].columnData, digestIdx)) {
      colDataSetNULL(pOutputData, i);
      continue;
    }
    char *input = colDataGetData(pInput[0].columnData, inputIdx);
    if (bufLen < varDataLen(input) + VARSTR_HEADER_SIZE) {
      bufLen = varDataLen(input) + VARSTR_HEADER_SIZE;
      // realloc failure leaves the original pOutputBuf intact; free it before bailing.
      char *tmp = taosMemoryRealloc(pOutputBuf, bufLen);
      if (!tmp) {
        taosMemoryFree(pOutputBuf);
        qError("sha2 function alloc memory failed");
        return terrno;
      }
      pOutputBuf = tmp;
    }
    char *output = pOutputBuf;
    (void)memcpy(varDataVal(output), varDataVal(input), varDataLen(input));

    uint32_t digestLen = SHA512_DIGEST_SIZE;
    GET_TYPED_DATA(digestLen, uint32_t, GET_PARAM_TYPE(&pInput[1]), colDataGetData(pInput[1].columnData, digestIdx),
                   typeGetTypeModFromColInfo(&pInput[1].columnData->info));

    int32_t len = taosCreateSHA2Hash(varDataVal(output), varDataLen(input), digestLen, bufLen - VARSTR_HEADER_SIZE);
    varDataSetLen(output, len);
    int32_t code = colDataSetVal(pOutputData, i, output, false);
    if (TSDB_CODE_SUCCESS != code) {
      taosMemoryFree(pOutputBuf);
      SCL_ERR_RET(code);
    }
  }
  pOutput->numOfRows = numOfRows;
  taosMemoryFree(pOutputBuf);
  return TSDB_CODE_SUCCESS;
}

/* pre-calculated table for 32-bit CRC */
static uint32_t crc32_table[] = {
    0x00000000, 0x77073096, 0xEE0E612C, 0x990951BA, 0x076DC419, 0x706AF48F, 0xE963A535, 0x9E6495A3, 0x0EDB8832,
    0x79DCB8A4, 0xE0D5E91E, 0x97D2D988, 0x09B64C2B, 0x7EB17CBD, 0xE7B82D07, 0x90BF1D91, 0x1DB71064, 0x6AB020F2,
    0xF3B97148, 0x84BE41DE, 0x1ADAD47D, 0x6DDDE4EB, 0xF4D4B551, 0x83D385C7, 0x136C9856, 0x646BA8C0, 0xFD62F97A,
    0x8A65C9EC, 0x14015C4F, 0x63066CD9, 0xFA0F3D63, 0x8D080DF5, 0x3B6E20C8, 0x4C69105E, 0xD56041E4, 0xA2677172,
    0x3C03E4D1, 0x4B04D447, 0xD20D85FD, 0xA50AB56B, 0x35B5A8FA, 0x42B2986C, 0xDBBBC9D6, 0xACBCF940, 0x32D86CE3,
    0x45DF5C75, 0xDCD60DCF, 0xABD13D59, 0x26D930AC, 0x51DE003A, 0xC8D75180, 0xBFD06116, 0x21B4F4B5, 0x56B3C423,
    0xCFBA9599, 0xB8BDA50F, 0x2802B89E, 0x5F058808, 0xC60CD9B2, 0xB10BE924, 0x2F6F7C87, 0x58684C11, 0xC1611DAB,
    0xB6662D3D, 0x76DC4190, 0x01DB7106, 0x98D220BC, 0xEFD5102A, 0x71B18589, 0x06B6B51F, 0x9FBFE4A5, 0xE8B8D433,
    0x7807C9A2, 0x0F00F934, 0x9609A88E, 0xE10E9818, 0x7F6A0DBB, 0x086D3D2D, 0x91646C97, 0xE6635C01, 0x6B6B51F4,
    0x1C6C6162, 0x856530D8, 0xF262004E, 0x6C0695ED, 0x1B01A57B, 0x8208F4C1, 0xF50FC457, 0x65B0D9C6, 0x12B7E950,
    0x8BBEB8EA, 0xFCB9887C, 0x62DD1DDF, 0x15DA2D49, 0x8CD37CF3, 0xFBD44C65, 0x4DB26158, 0x3AB551CE, 0xA3BC0074,
    0xD4BB30E2, 0x4ADFA541, 0x3DD895D7, 0xA4D1C46D, 0xD3D6F4FB, 0x4369E96A, 0x346ED9FC, 0xAD678846, 0xDA60B8D0,
    0x44042D73, 0x33031DE5, 0xAA0A4C5F, 0xDD0D7CC9, 0x5005713C, 0x270241AA, 0xBE0B1010, 0xC90C2086, 0x5768B525,
    0x206F85B3, 0xB966D409, 0xCE61E49F, 0x5EDEF90E, 0x29D9C998, 0xB0D09822, 0xC7D7A8B4, 0x59B33D17, 0x2EB40D81,
    0xB7BD5C3B, 0xC0BA6CAD, 0xEDB88320, 0x9ABFB3B6, 0x03B6E20C, 0x74B1D29A, 0xEAD54739, 0x9DD277AF, 0x04DB2615,
    0x73DC1683, 0xE3630B12, 0x94643B84, 0x0D6D6A3E, 0x7A6A5AA8, 0xE40ECF0B, 0x9309FF9D, 0x0A00AE27, 0x7D079EB1,
    0xF00F9344, 0x8708A3D2, 0x1E01F268, 0x6906C2FE, 0xF762575D, 0x806567CB, 0x196C3671, 0x6E6B06E7, 0xFED41B76,
    0x89D32BE0, 0x10DA7A5A, 0x67DD4ACC, 0xF9B9DF6F, 0x8EBEEFF9, 0x17B7BE43, 0x60B08ED5, 0xD6D6A3E8, 0xA1D1937E,
    0x38D8C2C4, 0x4FDFF252, 0xD1BB67F1, 0xA6BC5767, 0x3FB506DD, 0x48B2364B, 0xD80D2BDA, 0xAF0A1B4C, 0x36034AF6,
    0x41047A60, 0xDF60EFC3, 0xA867DF55, 0x316E8EEF, 0x4669BE79, 0xCB61B38C, 0xBC66831A, 0x256FD2A0, 0x5268E236,
    0xCC0C7795, 0xBB0B4703, 0x220216B9, 0x5505262F, 0xC5BA3BBE, 0xB2BD0B28, 0x2BB45A92, 0x5CB36A04, 0xC2D7FFA7,
    0xB5D0CF31, 0x2CD99E8B, 0x5BDEAE1D, 0x9B64C2B0, 0xEC63F226, 0x756AA39C, 0x026D930A, 0x9C0906A9, 0xEB0E363F,
    0x72076785, 0x05005713, 0x95BF4A82, 0xE2B87A14, 0x7BB12BAE, 0x0CB61B38, 0x92D28E9B, 0xE5D5BE0D, 0x7CDCEFB7,
    0x0BDBDF21, 0x86D3D2D4, 0xF1D4E242, 0x68DDB3F8, 0x1FDA836E, 0x81BE16CD, 0xF6B9265B, 0x6FB077E1, 0x18B74777,
    0x88085AE6, 0xFF0F6A70, 0x66063BCA, 0x11010B5C, 0x8F659EFF, 0xF862AE69, 0x616BFFD3, 0x166CCF45, 0xA00AE278,
    0xD70DD2EE, 0x4E048354, 0x3903B3C2, 0xA7672661, 0xD06016F7, 0x4969474D, 0x3E6E77DB, 0xAED16A4A, 0xD9D65ADC,
    0x40DF0B66, 0x37D83BF0, 0xA9BCAE53, 0xDEBB9EC5, 0x47B2CF7F, 0x30B5FFE9, 0xBDBDF21C, 0xCABAC28A, 0x53B39330,
    0x24B4A3A6, 0xBAD03605, 0xCDD70693, 0x54DE5729, 0x23D967BF, 0xB3667A2E, 0xC4614AB8, 0x5D681B02, 0x2A6F2B94,
    0xB40BBE37, 0xC30C8EA1, 0x5A05DF1B, 0x2D02EF8D};

#define CRC32_TRUE  2212294583U
#define CRC32_FALSE 4108050209U

static uint32_t crc32(const uint8_t *data, size_t length) {
  const uint8_t *p = data;
  uint32_t       crc = 0xFFFFFFFF;

  while (length--) {
    crc = crc32_table[(crc ^ (*p++)) & 0xFF] ^ (crc >> 8);
  }

  return crc ^ 0xFFFFFFFF;
}

int32_t crc32Function(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  SColumnInfoData *pInputData = pInput->columnData;
  SColumnInfoData *pOutputData = pOutput->columnData;
  int16_t          inputType = GET_PARAM_TYPE(&pInput[0]);
  uint32_t        *out = (uint32_t *)pOutputData->pData;
  int32_t          precision = pInputData->info.precision;

  int32_t code = TSDB_CODE_SUCCESS;
  // A DECIMAL can expand to 38 digits plus sign, decimal point and the NUL terminator,
  // which is longer than the declared column width.
  int32_t bufLen = TMAX((int32_t)(TSDB_DECIMAL_MAX_PRECISION + 4), pInputData->info.bytes);
  char   *pOutputBuf = taosMemoryMalloc(bufLen);
  if (!pOutputBuf) {
    qError("crc32 function alloc memory failed");
    SCL_ERR_JRET(terrno);
  }

  for (int32_t i = 0; i < pInput->numOfRows; ++i) {
    if (colDataIsNull_s(pInputData, i)) {
      colDataSetNULL(pOutputData, i);
      continue;
    }

    char *input = colDataGetData(pInput[0].columnData, i);

    if (inputType == TSDB_DATA_TYPE_BOOL) {
      out[i] = *(int8_t *)input ? CRC32_TRUE : CRC32_FALSE;
      continue;
    }

    if (IS_NUMERIC_TYPE(inputType)) {
      if (IS_DECIMAL_TYPE(inputType)) {
        uint8_t inputPrec = GET_PARAM_PRECISON(&pInput[0]), inputScale = GET_PARAM_SCALE(&pInput[0]);
        SCL_ERR_JRET(decimalToStr(input, inputType, inputPrec, inputScale, pOutputBuf, bufLen));
      } else {
        NUM_TO_STRING(inputType, input, bufLen, pOutputBuf);
      }
      out[i] = crc32((const uint8_t *)pOutputBuf, strnlen(pOutputBuf, bufLen));
    } else if (inputType == TSDB_DATA_TYPE_TIMESTAMP) {
      /* The format used by MySQL in the conversion from timestamp to string */
      char   *format = "yyyy-mm-dd hh24:mi:ss";
      SArray *formats = NULL;
      SCL_ERR_JRET(taosTs2Char(format, &formats, *(int64_t *)input, precision, pOutputBuf, bufLen, pInput->tz));
      out[i] = crc32((const uint8_t *)pOutputBuf, strlen(pOutputBuf));
      taosArrayDestroy(formats);
    } else if (IS_STR_DATA_BLOB(inputType)) {
      out[i] = crc32((const uint8_t *)blobDataVal(input), blobDataLen(input));
    } else {
      out[i] = crc32((const uint8_t *)varDataVal(input), varDataLen(input));
    }
  }

_return:
  taosMemoryFree(pOutputBuf);
  pOutput->numOfRows = pInput->numOfRows;
  return code;
}

static void getAsciiChar(int32_t num, char **output) {
  if (num & 0xFF000000L) {
    INT4TOCHAR(*output, num);
  } else if (num & 0xFF0000L) {
    INT3TOCHAR(*output, num);
  } else if (num & 0xFF00L) {
    INT2TOCHAR(*output, num);
  } else {
    INT1TOCHAR(*output, num);
  }
}
int32_t charFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t outputLen = inputNum * 4 + 2;
  char   *outputBuf = taosMemoryCalloc(outputLen, 1);
  if (outputBuf == NULL) {
    SCL_ERR_RET(terrno);
  }
  int32_t numOfRows = 0;
  for (int32_t i = 0; i < inputNum; ++i) {
    numOfRows = TMAX(numOfRows, pInput[i].numOfRows);
  }
  for (int32_t i = 0; i < numOfRows; ++i) {
    char *output = varDataVal(outputBuf);
    for (int32_t j = 0; j < inputNum; ++j) {
      int32_t colIdx = (pInput[j].numOfRows == 1) ? 0 : i;
      int32_t num;
      if (colDataIsNull_s(pInput[j].columnData, i)) {
        continue;
      } else if (IS_NUMERIC_TYPE(GET_PARAM_TYPE(&pInput[j]))) {
        GET_TYPED_DATA(num, int32_t, GET_PARAM_TYPE(&pInput[j]), colDataGetData(pInput[j].columnData, colIdx),
                       typeGetTypeModFromColInfo(&pInput[j].columnData->info));
        getAsciiChar(num, &output);
      } else if (TSDB_DATA_TYPE_BINARY == GET_PARAM_TYPE(&pInput[j])) {
        num = taosStr2Int32(varDataVal(colDataGetData(pInput[j].columnData, colIdx)), NULL, 10);
        getAsciiChar(num, &output);
      } else if (TSDB_DATA_TYPE_NCHAR == GET_PARAM_TYPE(&pInput[j])) {
        char *ncharData = colDataGetData(pInput[j].columnData, colIdx);
        // The conversion buffer is sized by the declared column width; a virtual table
        // column may carry a value wider than declared (full source value by design) --
        // grow it to the actual value length before ucs4-to-mbs conversion.
        int32_t convLen = varDataLen(ncharData) + 1;
        char   *convBuf = taosMemoryMalloc(TMAX(GET_PARAM_BYTES(&pInput[j]), convLen));
        if (convBuf == NULL) {
          SCL_ERR_RET(terrno);
        }
        int32_t len =
            taosUcs4ToMbs((TdUcs4 *)varDataVal(ncharData), varDataLen(ncharData), convBuf, pInput->charsetCxt);
        if (len < 0) {
          taosMemoryFree(convBuf);
          code = TSDB_CODE_SCALAR_CONVERT_NCHAR_ERROR;
          goto _return;
        }
        convBuf[len] = 0;
        num = taosStr2Int32(convBuf, NULL, 10);
        getAsciiChar(num, &output);
        taosMemoryFree(convBuf);
      } else {
        code = TSDB_CODE_FUNC_FUNTION_PARA_TYPE;
        goto _return;
      }
    }
    varDataSetLen(outputBuf, output - varDataVal(outputBuf));
    SCL_ERR_JRET(colDataSetVal(pOutput->columnData, i, outputBuf, false));
  }
  pOutput->numOfRows = pInput->numOfRows;

_return:
  taosMemoryFree(outputBuf);
  return code;
}

int32_t asciiFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  int32_t type = GET_PARAM_TYPE(pInput);

  SColumnInfoData *pInputData = pInput->columnData;
  SColumnInfoData *pOutputData = pOutput->columnData;

  int64_t *out = (int64_t *)pOutputData->pData;

  for (int32_t i = 0; i < pInput->numOfRows; ++i) {
    if (colDataIsNull_s(pInputData, i)) {
      colDataSetNULL(pOutputData, i);
      continue;
    }
    if (type == TSDB_DATA_TYPE_NCHAR) {
      char   *in = varDataVal(colDataGetData(pInputData, i));
      int32_t inLen = varDataLen(colDataGetData(pInputData, i));
      SCL_ERR_RET(convBetweenNcharAndVarchar(varDataVal(colDataGetData(pInputData, i)), &in,
                                             varDataLen(colDataGetData(pInputData, i)), &inLen,
                                             TSDB_DATA_TYPE_VARBINARY, pInput->charsetCxt));
      out[i] = (uint8_t)(in)[0];
      taosMemoryFree(in);
    } else {
      char *in = colDataGetData(pInputData, i);
      out[i] = (uint8_t)(varDataVal(in))[0];
    }
  }

  pOutput->numOfRows = pInput->numOfRows;
  return TSDB_CODE_SUCCESS;
}

static int32_t findPosChars(char *orgStr, char *delimStr, int32_t orgLen,
                            int32_t delimLen, bool isNchar, void *charsetCxt) {
  uint8_t *boundaries = NULL;
  SCL_ERR_RET(scalarCharBoundaries(orgStr, orgLen, isNchar, charsetCxt, &boundaries));
  int32_t charCount = 0;
  int32_t result = 0;
  for (int32_t pos = 0; pos + delimLen <= orgLen; ++pos) {
    if (!boundaries[pos]) continue;
    ++charCount;
    if (boundaries[pos + delimLen] && memcmp(orgStr + pos, delimStr, delimLen) == 0) {
      result = charCount;
      break;
    }
  }
  taosMemoryFree(boundaries);
  return result;
}

int32_t positionFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  int32_t          code = TSDB_CODE_SUCCESS;
  int32_t          numOfRows = 0;
  SColumnInfoData *pInputData[2];
  SColumnInfoData *pOutputData = pOutput[0].columnData;

  pInputData[0] = pInput[0].columnData;
  pInputData[1] = pInput[1].columnData;
  numOfRows = TMAX(pInput[0].numOfRows, pInput[1].numOfRows);

  bool hasNullType = (IS_NULL_TYPE(GET_PARAM_TYPE(&pInput[0])) || IS_NULL_TYPE(GET_PARAM_TYPE(&pInput[1])));

  if (hasNullType || (pInput[0].numOfRows == 1 && colDataIsNull_s(pInputData[0], 0)) ||
      (pInput[1].numOfRows == 1 && colDataIsNull_s(pInputData[1], 0))) {
    colDataSetNNULL(pOutputData, 0, numOfRows);
  }

  for (int32_t i = 0; i < numOfRows; ++i) {
    int32_t colIdx1 = (pInput[0].numOfRows == 1) ? 0 : i;
    int32_t colIdx2 = (pInput[1].numOfRows == 1) ? 0 : i;
    if (colDataIsNull_s(pInputData[0], colIdx1) || colDataIsNull_s(pInputData[1], colIdx2)) {
      colDataSetNULL(pOutputData, i);
      continue;
    }
    int64_t offset = 0;
    if (varDataLen(colDataGetData(pInputData[0], colIdx1)) == 0) {
      offset = 1;
      colDataSetInt64(pOutputData, i, &offset);
      continue;
    }

    char   *substr = varDataVal(colDataGetData(pInputData[0], colIdx1));
    char   *orgstr = varDataVal(colDataGetData(pInputData[1], colIdx2));
    int32_t subLen = varDataLen(colDataGetData(pInputData[0], colIdx1));
    int32_t orgLen = varDataLen(colDataGetData(pInputData[1], colIdx2));
    bool    needFreeSub = false;
    if (GET_PARAM_TYPE(&pInput[1]) != GET_PARAM_TYPE(&pInput[0])) {
      SCL_ERR_RET(convBetweenNcharAndVarchar(varDataVal(colDataGetData(pInputData[0], colIdx1)), &substr,
                                             varDataLen(colDataGetData(pInputData[0], colIdx1)), &subLen,
                                             GET_PARAM_TYPE(&pInput[1]), pInput->charsetCxt));
      needFreeSub = true;
    }

    offset = findPosChars(orgstr, substr, orgLen, subLen, GET_PARAM_TYPE(&pInput[1]) == TSDB_DATA_TYPE_NCHAR, pInput->charsetCxt);
    if (needFreeSub) {
      taosMemoryFree(substr);
    }
    if (offset < 0) return (int32_t)offset;
    colDataSetInt64(pOutput->columnData, i, &offset);
  }

  pOutput->numOfRows = numOfRows;
  return code;
}

static int32_t strcmpBytes(const char *a, int32_t aLen, const char *b, int32_t bLen) {
  int32_t minLen = TMIN(aLen, bLen);
  int32_t r = (minLen > 0) ? memcmp(a, b, minLen) : 0;
  if (r == 0) {
    r = (aLen < bLen) ? -1 : ((aLen > bLen) ? 1 : 0);
  }
  return r < 0 ? -1 : (r > 0 ? 1 : 0);
}

static int32_t strcmpUcs4(const TdUcs4 *a, int32_t aLen, const TdUcs4 *b, int32_t bLen) {
  int32_t minLen = TMIN(aLen, bLen);
  for (int32_t i = 0; i < minLen; ++i) {
    if (a[i] != b[i]) {
      return (uint32_t)a[i] < (uint32_t)b[i] ? -1 : 1;
    }
  }
  return (aLen < bLen) ? -1 : ((aLen > bLen) ? 1 : 0);
}

int32_t strcmpFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  int32_t          code = TSDB_CODE_SUCCESS;
  SColumnInfoData *pOutputData = pOutput[0].columnData;
  int32_t          numOfRows = TMAX(pInput[0].numOfRows, pInput[1].numOfRows);
  int32_t          type0 = GET_PARAM_TYPE(&pInput[0]);
  int32_t          type1 = GET_PARAM_TYPE(&pInput[1]);

  if (IS_NULL_TYPE(type0) || IS_NULL_TYPE(type1)) {
    colDataSetNNULL(pOutputData, 0, numOfRows);
    pOutput->numOfRows = numOfRows;
    return TSDB_CODE_SUCCESS;
  }

  SColumnInfoData *pData0 = pInput[0].columnData;
  SColumnInfoData *pData1 = pInput[1].columnData;
  bool             mixed = (type0 != type1);

  for (int32_t i = 0; i < numOfRows; ++i) {
    int32_t idx0 = (pInput[0].numOfRows == 1) ? 0 : i;
    int32_t idx1 = (pInput[1].numOfRows == 1) ? 0 : i;
    if (colDataIsNull_s(pData0, idx0) || colDataIsNull_s(pData1, idx1)) {
      colDataSetNULL(pOutputData, i);
      continue;
    }

    char   *p0 = colDataGetData(pData0, idx0);
    char   *p1 = colDataGetData(pData1, idx1);
    char   *s0 = varDataVal(p0);
    char   *s1 = varDataVal(p1);
    int32_t l0 = varDataLen(p0);
    int32_t l1 = varDataLen(p1);
    char   *conv = NULL;
    int32_t res = 0;

    if (mixed) {
      // convert the VARCHAR side to NCHAR, then compare by code point
      // a zero-length VARCHAR is an empty NCHAR, no conversion needed
      if (type0 == TSDB_DATA_TYPE_NCHAR) {
        if (l1 > 0) {
          code = convVarcharToNchar(s1, &conv, l1, &l1, pInput[1].charsetCxt);
          s1 = conv;
        }
      } else {
        if (l0 > 0) {
          code = convVarcharToNchar(s0, &conv, l0, &l0, pInput[0].charsetCxt);
          s0 = conv;
        }
      }
      SCL_ERR_RET(code);
    }

    if (type0 == TSDB_DATA_TYPE_NCHAR || type1 == TSDB_DATA_TYPE_NCHAR) {
      res = strcmpUcs4((TdUcs4 *)s0, l0 / TSDB_NCHAR_SIZE, (TdUcs4 *)s1, l1 / TSDB_NCHAR_SIZE);
    } else {
      res = strcmpBytes(s0, l0, s1, l1);
    }
    taosMemoryFree(conv);
    colDataSetInt32(pOutputData, i, &res);
  }

  pOutput->numOfRows = numOfRows;
  return code;
}

int32_t trimFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  // trim space
  uint8_t trimType = 0;
  GET_TYPED_DATA(trimType, int32_t, GET_PARAM_TYPE(&pInput[inputNum - 1]), pInput[inputNum - 1].columnData->pData,
                 typeGetTypeModFromColInfo(&pInput[inputNum - 1].columnData->info));
  switch (trimType) {
    case TRIM_TYPE_LEADING: {
      SCL_ERR_RET(doTrimFunction(pInput, inputNum, pOutput, tltrimspace, tltrim));
      break;
    }
    case TRIM_TYPE_TRAILING: {
      SCL_ERR_RET(doTrimFunction(pInput, inputNum, pOutput, trtrimspace, trtrim));
      break;
    }
    case TRIM_TYPE_BOTH: {
      SCL_ERR_RET(doTrimFunction(pInput, inputNum, pOutput, tlrtrimspace, tlrtrim));
      break;
    }
  }
  return TSDB_CODE_SUCCESS;
}

int32_t replaceFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  int32_t          code = TSDB_CODE_SUCCESS;
  SColumnInfoData *pInputData[3];
  SColumnInfoData *pOutputData = pOutput[0].columnData;
  int32_t          outputLen;
  int32_t          numOfRows = 0;

  pInputData[0] = pInput[0].columnData;
  pInputData[1] = pInput[1].columnData;
  pInputData[2] = pInput[2].columnData;

  for (int i = 0; i < 3; i++) {
    numOfRows = TMAX(numOfRows, pInput[i].numOfRows);
  }

  int8_t  orgType = pInputData[0]->info.type;
  int8_t  toType = pInputData[2]->info.type;
  int32_t orgLength = pInputData[0]->info.bytes - VARSTR_HEADER_SIZE;
  int32_t toLength = pInputData[2]->info.bytes - VARSTR_HEADER_SIZE;

  if (orgType == TSDB_DATA_TYPE_NCHAR && toType != orgType) {
    toLength = toLength * TSDB_NCHAR_SIZE;
  }
  const int32_t maxPayload = TSDB_MAX_FIELD_LEN - VARSTR_HEADER_SIZE;
  outputLen = toLength == 0
                  ? TMIN(orgLength, maxPayload)
                  : (int32_t)TMIN((int64_t)maxPayload, (int64_t)orgLength * toLength);

  if (GET_PARAM_TYPE(&pInput[0]) == TSDB_DATA_TYPE_NULL || GET_PARAM_TYPE(&pInput[1]) == TSDB_DATA_TYPE_NULL ||
      GET_PARAM_TYPE(&pInput[2]) == TSDB_DATA_TYPE_NULL ||
      (pInput[0].numOfRows == 1 && colDataIsNull_s(pInputData[0], 0)) ||
      (pInput[1].numOfRows == 1 && colDataIsNull_s(pInputData[1], 0)) ||
      (pInput[2].numOfRows == 1 && colDataIsNull_s(pInputData[2], 0))) {
    colDataSetNNULL(pOutputData, 0, numOfRows);
    pOutput->numOfRows = numOfRows;
    return TSDB_CODE_SUCCESS;
  }

  char *outputBuf = taosMemoryCalloc(outputLen + VARSTR_HEADER_SIZE, 1);
  if (NULL == outputBuf) {
    SCL_ERR_RET(terrno);
  }

  uint8_t *boundaries = NULL;
  for (int32_t i = 0; i < numOfRows; ++i) {
    taosMemoryFreeClear(boundaries);
    int32_t colIdx1 = (pInput[0].numOfRows == 1) ? 0 : i;
    int32_t colIdx2 = (pInput[1].numOfRows == 1) ? 0 : i;
    int32_t colIdx3 = (pInput[2].numOfRows == 1) ? 0 : i;
    if (colDataIsNull_s(pInputData[0], colIdx1) || colDataIsNull_s(pInputData[1], colIdx2) ||
        colDataIsNull_s(pInputData[2], colIdx3)) {
      colDataSetNULL(pOutputData, i);
      continue;
    }
    char   *output = outputBuf + VARSTR_HEADER_SIZE;
    int32_t totalLen = 0;

    char   *orgStr = varDataVal(colDataGetData(pInputData[0], colIdx1));
    int32_t orgLen = varDataLen(colDataGetData(pInputData[0], colIdx1));
    char   *fromStr = varDataVal(colDataGetData(pInputData[1], colIdx2));
    int32_t fromLen = varDataLen(colDataGetData(pInputData[1], colIdx2));
    char   *toStr = varDataVal(colDataGetData(pInputData[2], colIdx3));
    int32_t toLen = varDataLen(colDataGetData(pInputData[2], colIdx3));
    bool    needFreeFrom = false;
    bool    needFreeTo = false;

    if (fromLen == 0 || orgLen == 0) {
      // The output buffer is sized by the declared column widths; a virtual table column
      // may carry a value wider than declared (full source value by design) -- refuse to
      // overrun it.
      if (orgLen > outputLen) {
        qError("replace result needs %d bytes, buffer width is %d", orgLen, outputLen);
        SCL_ERR_JRET(TSDB_CODE_FUNC_INVALID_RES_LENGTH);
      }
      (void)memcpy(output, orgStr, orgLen);
      totalLen = orgLen;
      varDataSetLen(outputBuf, totalLen);
      SCL_ERR_JRET(colDataSetVal(pOutputData, i, outputBuf, false));
      continue;
    }

    SCL_ERR_JRET(scalarCharBoundaries(orgStr, orgLen, orgType == TSDB_DATA_TYPE_NCHAR,
                                      pInput->charsetCxt, &boundaries));
    if (GET_PARAM_TYPE(&pInput[1]) != GET_PARAM_TYPE(&pInput[0])) {
      SCL_ERR_JRET(convBetweenNcharAndVarchar(varDataVal(colDataGetData(pInputData[1], colIdx2)), &fromStr,
                                              varDataLen(colDataGetData(pInputData[1], colIdx2)), &fromLen,
                                              GET_PARAM_TYPE(&pInput[0]), pInput->charsetCxt));
      needFreeFrom = true;
    }
    if (GET_PARAM_TYPE(&pInput[2]) != GET_PARAM_TYPE(&pInput[0])) {
      code = convBetweenNcharAndVarchar(varDataVal(colDataGetData(pInputData[2], colIdx3)), &toStr,
                                        varDataLen(colDataGetData(pInputData[2], colIdx3)), &toLen,
                                        GET_PARAM_TYPE(&pInput[0]), pInput->charsetCxt);
      if (TSDB_CODE_SUCCESS != code) {
        if (needFreeFrom) {
          taosMemoryFree(fromStr);
        }
        goto _return;
      }
      needFreeTo = true;
    }

    int32_t pos = 0;
    // The output buffer is sized by the declared column widths; a virtual table column may
    // carry a value wider than declared (full source value by design) -- check every
    // accumulating copy and refuse to overrun it.
    while (pos < orgLen) {
      if (orgLen - pos < fromLen) {
        if (totalLen + (orgLen - pos) > outputLen) {
          qError("replace result needs %d bytes, buffer width is %d", totalLen + (orgLen - pos), outputLen);
          if (needFreeTo) {
            taosMemoryFree(toStr);
          }
          if (needFreeFrom) {
            taosMemoryFree(fromStr);
          }
          SCL_ERR_JRET(TSDB_CODE_FUNC_INVALID_RES_LENGTH);
        }
        (void)memcpy(output, orgStr + pos, orgLen - pos);
        output += orgLen - pos;
        totalLen += orgLen - pos;
        break;
      }
      if (memcmp(orgStr + pos, fromStr, fromLen) == 0 &&
          boundaries[pos + fromLen]) {
        if (totalLen + toLen > outputLen) {
          qError("replace result needs %d bytes, buffer width is %d", totalLen + toLen, outputLen);
          if (needFreeTo) {
            taosMemoryFree(toStr);
          }
          if (needFreeFrom) {
            taosMemoryFree(fromStr);
          }
          SCL_ERR_JRET(TSDB_CODE_FUNC_INVALID_RES_LENGTH);
        }
        (void)memcpy(output, toStr, toLen);
        output += toLen;
        pos += fromLen;
        totalLen += toLen;
      } else {
        int32_t charLen = 1;
        while (pos + charLen < orgLen && !boundaries[pos + charLen]) ++charLen;
        if (totalLen + charLen > outputLen) {
          qError("replace result needs %d bytes, buffer width is %d", totalLen + charLen, outputLen);
          if (needFreeTo) {
            taosMemoryFree(toStr);
          }
          if (needFreeFrom) {
            taosMemoryFree(fromStr);
          }
          SCL_ERR_JRET(TSDB_CODE_FUNC_INVALID_RES_LENGTH);
        }
        (void)memcpy(output, orgStr + pos, charLen);
        output += charLen;
        totalLen += charLen;
        pos += charLen;
      }
    }
    if (needFreeTo) {
      taosMemoryFree(toStr);
    }
    if (needFreeFrom) {
      taosMemoryFree(fromStr);
    }
    varDataSetLen(outputBuf, totalLen);
    SCL_ERR_JRET(colDataSetVal(pOutputData, i, outputBuf, false));
  }
  pOutput->numOfRows = numOfRows;
_return:
  taosMemoryFree(boundaries);
  taosMemoryFree(outputBuf);
  return code;
}

int32_t maskFullFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  int32_t          code = TSDB_CODE_SUCCESS;
  int32_t          numOfRows = TMAX(pInput[0].numOfRows, pInput[1].numOfRows);
  SColumnInfoData *pOutputData = pOutput[0].columnData;
  SColumnInfoData *pInputData[2];

  pInputData[0] = pInput[0].columnData;
  pInputData[1] = pInput[1].columnData;
  int8_t  orgType = pInputData[0]->info.type;
  int8_t  maskType = pInputData[1]->info.type;
  int32_t orgLength = pInputData[0]->info.bytes - VARSTR_HEADER_SIZE;
  int32_t maskLen = pInputData[1]->info.bytes - VARSTR_HEADER_SIZE;

  if (GET_PARAM_TYPE(&pInput[0]) == TSDB_DATA_TYPE_NULL || GET_PARAM_TYPE(&pInput[1]) == TSDB_DATA_TYPE_NULL ||
      (pInput[0].numOfRows == 1 && colDataIsNull_s(pInputData[0], 0)) ||
      (pInput[1].numOfRows == 1 && colDataIsNull_s(pInputData[1], 0))) {
    colDataSetNNULL(pOutputData, 0, numOfRows);
    pOutput->numOfRows = numOfRows;
    return TSDB_CODE_SUCCESS;
  }

  if (orgType == TSDB_DATA_TYPE_NCHAR && maskType != orgType) {
    maskLen = maskLen * TSDB_NCHAR_SIZE;
  }

  int32_t outputLen = !maskLen ? orgLength : TMIN(TSDB_MAX_FIELD_LEN, TMAX(orgLength, maskLen));
  char   *outputBuf = taosMemoryCalloc(outputLen + VARSTR_HEADER_SIZE, 1);
  if (NULL == outputBuf) {
    SCL_ERR_RET(terrno);
  }

  for (int32_t i = 0; i < numOfRows; ++i) {
    int32_t colIdx1 = (pInput[0].numOfRows == 1) ? 0 : i;
    int32_t colIdx2 = (pInput[1].numOfRows == 1) ? 0 : i;

    if (colDataIsNull_s(pInputData[0], colIdx1) || colDataIsNull_s(pInputData[1], colIdx2)) {
      colDataSetNULL(pOutputData, i);
      continue;
    }

    char   *output = outputBuf + VARSTR_HEADER_SIZE;
    char   *orgStr = varDataVal(colDataGetData(pInputData[0], colIdx1));
    int32_t orgLen = varDataLen(colDataGetData(pInputData[0], colIdx1));
    char   *fromStr = varDataVal(colDataGetData(pInputData[1], colIdx2));
    int32_t fromLen = varDataLen(colDataGetData(pInputData[1], colIdx2));
    bool    needFreeFrom = false;

    if (fromLen == 0 || orgLen == 0) {
      // The output buffer is sized by the declared column widths; a virtual table column
      // may carry a value wider than declared (full source value by design) -- refuse to
      // overrun it.
      if (fromLen > outputLen) {
        qError("mask output needs %d bytes, buffer width is %d", fromLen, outputLen);
        SCL_ERR_JRET(TSDB_CODE_QRY_NOT_ENOUGH_BUFFER);
      }
      (void)memcpy(output, fromStr, fromLen);
      varDataSetLen(outputBuf, fromLen);
      SCL_ERR_JRET(colDataSetVal(pOutputData, i, outputBuf, false));
      continue;
    }

    if (GET_PARAM_TYPE(&pInput[1]) != GET_PARAM_TYPE(&pInput[0])) {
      SCL_ERR_JRET(convBetweenNcharAndVarchar(varDataVal(colDataGetData(pInputData[1], colIdx2)), &fromStr,
                                              varDataLen(colDataGetData(pInputData[1], colIdx2)), &fromLen,
                                              GET_PARAM_TYPE(&pInput[0]), pInput->charsetCxt));
      needFreeFrom = true;
    }

    // The output buffer is sized by the declared column widths; a virtual table column
    // may carry a value wider than declared (full source value by design) -- refuse to
    // overrun it.
    if (fromLen > outputLen) {
      qError("mask output needs %d bytes, buffer width is %d", fromLen, outputLen);
      if (needFreeFrom) {
        taosMemoryFree(fromStr);
      }
      SCL_ERR_JRET(TSDB_CODE_QRY_NOT_ENOUGH_BUFFER);
    }

    (void)memcpy(output, fromStr, fromLen);

    if (needFreeFrom) {
      taosMemoryFree(fromStr);
    }
    varDataSetLen(outputBuf, fromLen);
    SCL_ERR_JRET(colDataSetVal(pOutputData, i, outputBuf, false));
  }
  pOutput->numOfRows = numOfRows;
_return:
  taosMemoryFree(outputBuf);
  return code;
}

int32_t maskPartialFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  int32_t          code = TSDB_CODE_SUCCESS;
  int32_t          numOfRows = TMAX(pInput[0].numOfRows, pInput[1].numOfRows);
  SColumnInfoData *pOutputData = pOutput[0].columnData;
  SColumnInfoData *pInputData[2];

  int32_t initialLen = 0;
  int32_t finalLen = 0;

  GET_TYPED_DATA(initialLen, int32_t, GET_PARAM_TYPE(&pInput[1]), colDataGetData(pInput[1].columnData, 0),
                 typeGetTypeModFromColInfo(&pInput[1].columnData->info));
  GET_TYPED_DATA(finalLen, int32_t, GET_PARAM_TYPE(&pInput[2]), colDataGetData(pInput[2].columnData, 0),
                 typeGetTypeModFromColInfo(&pInput[2].columnData->info));
  if (initialLen < 0 || finalLen < 0) {
    return TSDB_CODE_FUNC_FUNTION_PARA_VALUE;
  }

  pInputData[0] = pInput[0].columnData;
  pInputData[1] = pInput[3].columnData;
  int8_t  orgType = pInputData[0]->info.type;
  int8_t  maskType = pInputData[1]->info.type;
  int32_t orgLength = pInputData[0]->info.bytes - VARSTR_HEADER_SIZE;
  // int32_t maskLen = pInputData[1]->info.bytes - VARSTR_HEADER_SIZE;
  int32_t maskLen = 1;

  if (GET_PARAM_TYPE(&pInput[0]) == TSDB_DATA_TYPE_NULL || GET_PARAM_TYPE(&pInput[3]) == TSDB_DATA_TYPE_NULL ||
      (pInput[0].numOfRows == 1 && colDataIsNull_s(pInputData[0], 0)) ||
      (pInput[3].numOfRows == 1 && colDataIsNull_s(pInputData[1], 0))) {
    colDataSetNNULL(pOutputData, 0, numOfRows);
    pOutput->numOfRows = numOfRows;
    return TSDB_CODE_SUCCESS;
  }

  if (orgType == TSDB_DATA_TYPE_NCHAR && maskType != orgType) {
    maskLen = maskLen * TSDB_NCHAR_SIZE;
  }

  int32_t outLen = TMAX(orgLength, maskLen);
  char   *outputBuf = taosMemoryCalloc(outLen + VARSTR_HEADER_SIZE, 1);
  if (NULL == outputBuf) {
    SCL_ERR_RET(terrno);
  }

  for (int32_t i = 0; i < numOfRows; ++i) {
    int32_t colIdx1 = (pInput[0].numOfRows == 1) ? 0 : i;
    int32_t colIdx2 = (pInput[3].numOfRows == 1) ? 0 : i;

    if (colDataIsNull_s(pInputData[0], colIdx1) || colDataIsNull_s(pInputData[1], colIdx2)) {
      colDataSetNULL(pOutputData, i);
      continue;
    }

    char   *output = outputBuf + VARSTR_HEADER_SIZE;
    char   *orgStr = varDataVal(colDataGetData(pInputData[0], colIdx1));
    int32_t orgLen = varDataLen(colDataGetData(pInputData[0], colIdx1));
    // Convert byte length to character count (maskLen > 1 only for NCHAR where each char = 4 bytes)
    int32_t orgLenChars = (maskLen > 1) ? (orgLen / maskLen) : orgLen;
    char   *fromStr = varDataVal(colDataGetData(pInputData[1], colIdx2));
    int32_t fromLen = varDataLen(colDataGetData(pInputData[1], colIdx2));
    bool    needFreeFrom = false;

    if (fromLen == 0 || orgLen == 0) {
      int32_t resultLen = TMIN(fromLen, maskLen);
      (void)memcpy(output, fromStr, resultLen);
      varDataSetLen(outputBuf, resultLen);
      SCL_ERR_JRET(colDataSetVal(pOutputData, i, outputBuf, false));
      continue;
    }

    if (GET_PARAM_TYPE(&pInput[3]) != GET_PARAM_TYPE(&pInput[0])) {
      SCL_ERR_JRET(convBetweenNcharAndVarchar(varDataVal(colDataGetData(pInputData[1], colIdx2)), &fromStr,
                                              varDataLen(colDataGetData(pInputData[1], colIdx2)), &fromLen,
                                              GET_PARAM_TYPE(&pInput[0]), pInput->charsetCxt));
      needFreeFrom = true;
    }
    if (fromLen < maskLen) {
      if (needFreeFrom) {
        taosMemoryFree(fromStr);
      }
      SCL_ERR_JRET(TSDB_CODE_FUNC_FUNTION_PARA_VALUE);
    }

    // The output buffer is sized by the declared column width; a virtual table column may
    // carry a value wider than declared (full source value by design) -- refuse to overrun
    // it (same guard as maskFullFunction/maskNoneFunction).
    if (orgLen > orgLength) {
      qError("mask_partial result needs %d bytes, buffer width is %d", orgLen, orgLength);
      if (needFreeFrom) {
        taosMemoryFree(fromStr);
      }
      SCL_ERR_JRET(TSDB_CODE_QRY_NOT_ENOUGH_BUFFER);
    }

    int32_t prefixEnd = TMIN(initialLen, orgLenChars);
    int32_t suffixStart = TMAX(prefixEnd, orgLenChars - TMIN(finalLen, orgLenChars));
    for (int32_t charIndex = 0; charIndex < prefixEnd; ++charIndex) {
      (void)memcpy(output + charIndex * maskLen, fromStr, maskLen);
    }
    for (int32_t charIndex = prefixEnd; charIndex < suffixStart; ++charIndex) {
      (void)memcpy(output + charIndex * maskLen, orgStr + charIndex * maskLen, maskLen);
    }
    for (int32_t charIndex = suffixStart; charIndex < orgLenChars; ++charIndex) {
      (void)memcpy(output + charIndex * maskLen, fromStr, maskLen);
    }

    if (needFreeFrom) {
      taosMemoryFree(fromStr);
    }
    varDataSetLen(outputBuf, orgLen);
    SCL_ERR_JRET(colDataSetVal(pOutputData, i, outputBuf, false));
  }
  pOutput->numOfRows = numOfRows;
_return:
  taosMemoryFree(outputBuf);
  return code;
}

int32_t maskNoneFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  int32_t          code = TSDB_CODE_SUCCESS;
  int32_t          numOfRows = pInput[0].numOfRows;
  SColumnInfoData *pOutputData = pOutput[0].columnData;
  SColumnInfoData *pInputData[1];

  pInputData[0] = pInput[0].columnData;
  int8_t  orgType = pInputData[0]->info.type;
  int32_t orgLen = pInputData[0]->info.bytes - VARSTR_HEADER_SIZE;

  if (GET_PARAM_TYPE(&pInput[0]) == TSDB_DATA_TYPE_NULL ||
      (pInput[0].numOfRows == 1 && colDataIsNull_s(pInputData[0], 0))) {
    colDataSetNNULL(pOutputData, 0, numOfRows);
    pOutput->numOfRows = numOfRows;
    return TSDB_CODE_SUCCESS;
  }

  int32_t outputLen = orgLen;
  char   *outputBuf = taosMemoryCalloc(outputLen + VARSTR_HEADER_SIZE, 1);
  if (NULL == outputBuf) {
    SCL_ERR_RET(terrno);
  }

  for (int32_t i = 0; i < numOfRows; ++i) {
    int32_t colIdx1 = (pInput[0].numOfRows == 1) ? 0 : i;

    if (colDataIsNull_s(pInputData[0], colIdx1)) {
      colDataSetNULL(pOutputData, i);
      continue;
    }

    char   *output = outputBuf + VARSTR_HEADER_SIZE;
    char   *orgStr = varDataVal(colDataGetData(pInputData[0], colIdx1));
    int32_t orgLen = varDataLen(colDataGetData(pInputData[0], colIdx1));

    if (orgLen == 0) {
      (void)memcpy(output, orgStr, orgLen);
      varDataSetLen(outputBuf, orgLen);
      SCL_ERR_JRET(colDataSetVal(pOutputData, i, outputBuf, false));
      continue;
    }

    // The output buffer is sized by the declared column width; a virtual table column may
    // carry a value wider than declared (full source value by design) -- refuse to overrun.
    if (orgLen > outputLen) {
      qError("mask output needs %d bytes, buffer width is %d", orgLen, outputLen);
      SCL_ERR_JRET(TSDB_CODE_QRY_NOT_ENOUGH_BUFFER);
    }

    (void)memcpy(output, orgStr, orgLen);

    varDataSetLen(outputBuf, orgLen);
    SCL_ERR_JRET(colDataSetVal(pOutputData, i, outputBuf, false));
  }

  pOutput->numOfRows = numOfRows;
_return:
  taosMemoryFree(outputBuf);
  return code;
}

static int32_t sclCryptFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput,
                                bool sm4, bool decrypt) {
  int32_t numOfRows = 0;
  for (int32_t i = 0; i < inputNum; ++i) {
    numOfRows = TMAX(numOfRows, pInput[i].numOfRows);
  }
  bool legacyIv = false;
  if (!sm4 && decrypt && inputNum == 4) {
    if (GET_PARAM_TYPE(&pInput[3]) != TSDB_DATA_TYPE_VARCHAR || pInput[3].numOfRows != 1) {
      return TSDB_CODE_FUNC_FUNTION_PARA_TYPE;
    }
    if (colDataIsNull_s(pInput[3].columnData, 0)) return TSDB_CODE_FUNC_FUNTION_PARA_VALUE;
    char *mode = colDataGetData(pInput[3].columnData, 0);
    if (varDataLen(mode) == 6 && strncasecmp(varDataVal(mode), "legacy", 6) == 0) {
      legacyIv = true;
    } else if (varDataLen(mode) != 3 || strncasecmp(varDataVal(mode), "raw", 3) != 0) {
      return TSDB_CODE_FUNC_FUNTION_PARA_VALUE;
    }
  }
  int32_t dataParams = sm4 ? 2 : TMIN(inputNum, 3);
  for (int32_t i = 0; i < dataParams; ++i) {
    int8_t type = GET_PARAM_TYPE(&pInput[i]);
    if (type == TSDB_DATA_TYPE_NULL) {
      colDataSetNNULL(pOutput->columnData, 0, numOfRows);
      pOutput->numOfRows = numOfRows;
      return TSDB_CODE_SUCCESS;
    }
    if (!IS_VAR_DATA_TYPE(type)) return TSDB_CODE_FUNC_FUNTION_PARA_TYPE;
  }

  int32_t code = TSDB_CODE_SUCCESS;
  uint32_t capacity = 0;
  char *buffer = NULL;
  for (int32_t row = 0; row < numOfRows; ++row) {
    char *values[3] = {NULL};
    bool isNull = false;
    for (int32_t i = 0; i < dataParams; ++i) {
      int32_t sourceRow = pInput[i].numOfRows == 1 ? 0 : row;
      if (colDataIsNull_s(pInput[i].columnData, sourceRow)) {
        isNull = true;
        break;
      }
      values[i] = colDataGetData(pInput[i].columnData, sourceRow);
    }
    if (isNull) {
      colDataSetNULL(pOutput->columnData, row);
      continue;
    }
    int32_t inputLength = varDataLen(values[0]);
    int32_t keyLength = varDataLen(values[1]);
    int32_t blockLength = sm4 ? TAOS_SM4_BLOCK_LEN : TAOS_AES_BLOCK_LEN;
    if (keyLength == 0 || (decrypt && (inputLength == 0 || inputLength % blockLength != 0)) ||
        (dataParams == 3 && varDataLen(values[2]) != TAOS_AES_BLOCK_LEN)) {
      code = TSDB_CODE_FUNC_FUNTION_PARA_VALUE;
      goto done;
    }
    uint32_t outputLength = decrypt ? (uint32_t)inputLength
                                    : (sm4 ? tsm4_encrypt_len(inputLength) : taes_encrypt_len(inputLength));
    if (outputLength == 0 || outputLength > TSDB_MAX_BINARY_LEN - VARSTR_HEADER_SIZE) {
      code = TSDB_CODE_FUNC_INVALID_RES_LENGTH;
      goto done;
    }
    if (outputLength > capacity) {
      char *newBuffer = taosMemoryRealloc(buffer, outputLength + VARSTR_HEADER_SIZE);
      if (newBuffer == NULL) {
        code = terrno;
        goto done;
      }
      buffer = newBuffer;
      capacity = outputLength;
    }
    memcpy(varDataVal(buffer), varDataVal(values[0]), inputLength);
    char *key = varDataVal(values[1]);
    char *iv = dataParams == 3 ? varDataVal(values[2]) : NULL;
    int32_t length;
    if (sm4) {
      length = decrypt ? taosSm4Decrypt(key, keyLength, varDataVal(buffer), inputLength)
                       : taosSm4Encrypt(key, keyLength, varDataVal(buffer), inputLength);
    } else if (!decrypt) {
      length = taosAesEncrypt(key, keyLength, varDataVal(buffer), inputLength, iv);
    } else if (legacyIv) {
      length = taosAesDecryptLegacyVarDataIv(key, keyLength, varDataVal(buffer), inputLength, values[2]);
    } else {
      length = taosAesDecrypt(key, keyLength, varDataVal(buffer), inputLength, iv);
    }
    if (length < 0) {
      code = TSDB_CODE_FUNC_FUNTION_PARA_VALUE;
      goto done;
    }
    varDataSetLen(buffer, length);
    code = colDataSetVal(pOutput->columnData, row, buffer, false);
    if (code != TSDB_CODE_SUCCESS) goto done;
  }
  pOutput->numOfRows = numOfRows;
done:
  taosMemoryFree(buffer);
  return code;
}

int32_t aesFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  return sclCryptFunction(pInput, inputNum, pOutput, false, false);
}

int32_t aesDeFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  if (inputNum < 2 || inputNum > 4) return TSDB_CODE_FUNC_FUNTION_PARA_NUM;
  return sclCryptFunction(pInput, inputNum, pOutput, false, true);
}

int32_t sm4Function(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  return sclCryptFunction(pInput, inputNum, pOutput, true, false);
}

int32_t sm4DeFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  return sclCryptFunction(pInput, inputNum, pOutput, true, true);
}

int32_t substrIdxFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  int32_t          code = TSDB_CODE_SUCCESS;
  SColumnInfoData *pInputData[3];
  SColumnInfoData *pOutputData = pOutput[0].columnData;
  int32_t          outputLen;
  int32_t          numOfRows = 0;

  pInputData[0] = pInput[0].columnData;
  pInputData[1] = pInput[1].columnData;
  pInputData[2] = pInput[2].columnData;

  for (int32_t i = 0; i < inputNum; ++i) {
    numOfRows = TMAX(numOfRows, pInput[i].numOfRows);
  }

  outputLen = pInputData[0]->info.bytes;
  if (GET_PARAM_TYPE(&pInput[0]) == TSDB_DATA_TYPE_NULL || GET_PARAM_TYPE(&pInput[1]) == TSDB_DATA_TYPE_NULL ||
      GET_PARAM_TYPE(&pInput[2]) == TSDB_DATA_TYPE_NULL) {
    colDataSetNNULL(pOutputData, 0, numOfRows);
    pOutput->numOfRows = numOfRows;
    return TSDB_CODE_SUCCESS;
  }
  char *outputBuf = taosMemoryCalloc(outputLen + VARSTR_HEADER_SIZE, 1);
  if (NULL == outputBuf) {
    SCL_ERR_RET(terrno);
  }

  for (int32_t k = 0; k < numOfRows; ++k) {
    bool hasNull = false;
    for (int32_t i = 0; i < inputNum; ++i) {
      if (colDataIsNull_s(pInputData[i], k) || IS_NULL_TYPE(GET_PARAM_TYPE(&pInput[i]))) {
        colDataSetNULL(pOutputData, k);
        hasNull = true;
        break;
      }
    }
    if (hasNull) {
      continue;
    }

    int32_t colIdx1 = (pInput[0].numOfRows == 1) ? 0 : k;
    int32_t colIdx2 = (pInput[1].numOfRows == 1) ? 0 : k;
    int32_t count = 0;
    char   *orgStr = varDataVal(colDataGetData(pInputData[0], colIdx1));
    int32_t orgLen = varDataLen(colDataGetData(pInputData[0], colIdx1));
    char   *delimStr = varDataVal(colDataGetData(pInputData[1], colIdx2));
    int32_t delimLen = varDataLen(colDataGetData(pInputData[1], colIdx2));
    bool    needFreeDelim = false;
    GET_TYPED_DATA(count, int32_t, GET_PARAM_TYPE(&pInput[2]),
                   colDataGetData(pInputData[2], (pInput[2].numOfRows == 1) ? 0 : k),
                   typeGetTypeModFromColInfo(&pInputData[2]->info));

    int32_t startPosBytes;
    int32_t endPosBytes;
    if (GET_PARAM_TYPE(&pInput[0]) != GET_PARAM_TYPE(&pInput[1])) {
      SCL_ERR_JRET(convBetweenNcharAndVarchar(varDataVal(colDataGetData(pInputData[1], colIdx2)), &delimStr,
                                              varDataLen(colDataGetData(pInputData[1], colIdx2)), &delimLen,
                                              GET_PARAM_TYPE(&pInput[0]), pInput->charsetCxt));
      needFreeDelim = true;
    }

    if (count > 0) {
      startPosBytes = 0;
      endPosBytes =
          findPosBytes(orgStr, delimStr, orgLen, delimLen, count, GET_PARAM_TYPE(&pInput[0]) == TSDB_DATA_TYPE_NCHAR, pInput->charsetCxt);
    } else if (count < 0) {
      startPosBytes =
          findPosBytes(orgStr, delimStr, orgLen, delimLen, count, GET_PARAM_TYPE(&pInput[0]) == TSDB_DATA_TYPE_NCHAR, pInput->charsetCxt);
      endPosBytes = orgLen;
    } else {
      startPosBytes = endPosBytes = 0;
    }

    if (startPosBytes < 0 || endPosBytes < 0) {
      if (needFreeDelim) taosMemoryFree(delimStr);
      SCL_ERR_JRET(startPosBytes < 0 ? startPosBytes : endPosBytes);
    }

    char   *output = outputBuf;
    int32_t resLen = endPosBytes - startPosBytes;
    // The output buffer is sized by the declared column width; a virtual table column may
    // carry a value wider than declared (full source value by design) -- refuse to overrun.
    int32_t resTotalLen = resLen + (int32_t)VARSTR_HEADER_SIZE;
    // The buffer holds outputLen payload bytes (allocated as outputLen + VARSTR_HEADER),
    // so the payload itself is the bound -- do not subtract the header twice.
    if (resLen > 0 && resLen > outputLen) {
      qError("substr index result needs %d bytes, buffer width is %d", resTotalLen, outputLen);
      if (needFreeDelim) {
        taosMemoryFree(delimStr);
      }
      SCL_ERR_JRET(TSDB_CODE_QRY_NOT_ENOUGH_BUFFER);
    }
    if (resLen > 0) {
      (void)memcpy(varDataVal(output), orgStr + startPosBytes, resLen);
      varDataSetLen(output, resLen);
    } else {
      varDataSetLen(output, 0);
    }
    if (needFreeDelim) {
      taosMemoryFree(delimStr);
    }

    SCL_ERR_JRET(colDataSetVal(pOutputData, k, output, false));
  }
  pOutput->numOfRows = numOfRows;
_return:
  taosMemoryFree(outputBuf);
  return code;
}

/* Maximum input bytes whose base64 encoding fits in TSDB_MAX_FIELD_LEN (65519):
   tbase64_encode_len(n) = 4*((n+2)/3) <= 65519  =>  n <= 49137 */
#define BASE64_MAX_INPUT_LEN 49137

#define BASE64_TRUE  "MQ=="
#define BASE64_FALSE "MA=="

int32_t base64Function(SScalarParam* pInput, int32_t inputNum, SScalarParam* pOutput) {
  int32_t code = TSDB_CODE_SUCCESS;
  SColumnInfoData *pInputData = pInput->columnData;
  SColumnInfoData *pOutputData = pOutput->columnData;
  int16_t inputType = GET_PARAM_TYPE(&pInput[0]);
  char stringBuf[512];
  char *output = taosMemoryMalloc(tbase64_encode_len(BASE64_MAX_INPUT_LEN) + VARSTR_HEADER_SIZE);
  SArray *formats = NULL;
  timezone_t utcTz = NULL;

  if (!output) {
    SCL_ERR_RET(terrno);
  }

  char *out = output + VARSTR_HEADER_SIZE;

  for (int32_t i = 0; i < pInput->numOfRows; ++i) {
    if (colDataIsNull_s(pInputData, i)) {
      colDataSetNULL(pOutputData, i);
      continue;
    }

    char *input = colDataGetData(pInput[0].columnData, i);
    const uint8_t *pSrc = NULL;
    size_t srcLen = 0;

    if (inputType == TSDB_DATA_TYPE_BOOL) {
      memcpy(out, *(int8_t *)input ? BASE64_TRUE : BASE64_FALSE, 4);
      varDataSetLen(output, 4);
      SCL_ERR_JRET(colDataSetVal(pOutputData, i, output, false));
      continue;
    }

    if (IS_NUMERIC_TYPE(inputType)) {
      if (IS_DECIMAL_TYPE(inputType)) {
        uint8_t inputPrec = GET_PARAM_PRECISON(&pInput[0]), inputScale = GET_PARAM_SCALE(&pInput[0]);
        SCL_ERR_JRET(decimalToStr(input, inputType, inputPrec, inputScale, stringBuf, sizeof(stringBuf)));
      } else {
        stringBuf[0] = '\0';
        NUM_TO_STRING(inputType, input, (size_t)sizeof(stringBuf), stringBuf);
      }
      srcLen = strlen(stringBuf);
      pSrc = (const uint8_t *)stringBuf;
    } else if (inputType == TSDB_DATA_TYPE_TIMESTAMP) {
      const char *format;
      int32_t precision = pInput[0].columnData->info.precision;
      switch (precision) {
        case TSDB_TIME_PRECISION_MICRO: format = "yyyy-mm-dd hh24:mi:ss.us+00"; break;
        case TSDB_TIME_PRECISION_NANO:  format = "yyyy-mm-dd hh24:mi:ss.ns+00"; break;
        default:                        format = "yyyy-mm-dd hh24:mi:ss.ms+00"; break;
      }
      if (!utcTz) {
        utcTz = tzalloc("UTC");
        if (!utcTz) {
          code = TSDB_CODE_OUT_OF_MEMORY;
          goto _return;
        }
      }
      SCL_ERR_JRET(taosTs2Char(format, &formats, *(int64_t *)input, precision, stringBuf, sizeof(stringBuf), utcTz));
      srcLen = strlen(stringBuf);
      pSrc = (const uint8_t *)stringBuf;
    } else {
      srcLen = varDataLen(input);
      pSrc = (const uint8_t *)varDataVal(input);
    }

    if (srcLen > BASE64_MAX_INPUT_LEN) {
      code = TSDB_CODE_FUNC_INVALID_RES_LENGTH;
      goto _return;
    }

    VarDataLenT outputLength = (VarDataLenT)tbase64_encode_len(srcLen);
    tbase64_encode((uint8_t *)out, pSrc, srcLen, outputLength);
    varDataSetLen(output, outputLength);
    SCL_ERR_JRET(colDataSetVal(pOutputData, i, output, false));
  }

  pOutput->numOfRows = pInput->numOfRows;

_return:
  taosArrayDestroy(formats);
  if (utcTz) tzfree(utcTz);
  taosMemoryFree(output);
  return code;
}

int32_t base64FunctionFrom(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  int32_t          code = TSDB_CODE_SUCCESS;
  SColumnInfoData *pInputData = pInput->columnData;
  SColumnInfoData *pOutputData = pOutput->columnData;
  char            *outputBuf = taosMemoryMalloc(TSDB_MAX_FIELD_LEN + VARSTR_HEADER_SIZE);
  if (outputBuf == NULL) {
    SCL_ERR_RET(terrno);
  }

  for (int32_t i = 0; i < pInput->numOfRows; ++i) {
    if (colDataIsNull_s(pInputData, i)) {
      colDataSetNULL(pOutputData, i);
      continue;
    }

    char       *input = colDataGetData(pInputData, i);
    size_t      inputLen = varDataLen(colDataGetData(pInputData, i));
    char       *out = outputBuf + VARSTR_HEADER_SIZE;
    VarDataLenT outputLength = tbase64_decode_len(inputLen);

    if (TSDB_CODE_SUCCESS != tbase64_decode(out, varDataVal(input), inputLen, &outputLength)) {
      colDataSetNULL(pOutputData, i);
      continue;
    }
    varDataSetLen(outputBuf, outputLength);

    SCL_ERR_JRET(colDataSetVal(pOutputData, i, outputBuf, false));
  }

  pOutput->numOfRows = pInput->numOfRows;
_return:
  taosMemoryFree(outputBuf);
  return code;
}

/* Byte-level constants shared by HEX() and UNHEX(). */
#define HEX_DIGITS_PER_BYTE 2
#define HEX_BIGINT_DIGITS   16
#define HEX_NIBBLE_SHIFT    4
#define HEX_LOW_MASK        0x0F
/* Reserve the varstr header inside the output buffer: the usable payload is
   TSDB_MAX_FIELD_LEN - VARSTR_HEADER_SIZE bytes after the header is written. */
#define HEX_MAX_SRC_BYTES ((TSDB_MAX_FIELD_LEN - VARSTR_HEADER_SIZE) / HEX_DIGITS_PER_BYTE)

static const char kHexUpperDigits[] = "0123456789ABCDEF";

/* MySQL interprets a numeric HEX(N) argument as a signed BIGINT value.
   Returns false when the value has no BIGINT representation (NaN). */
static bool scalarHexNumericToInt64(const SScalarParam *pInput, int32_t row, int64_t *pValue) {
  int8_t      type = GET_PARAM_TYPE(pInput);
  const char *data = colDataGetData(pInput->columnData, row);

  if (type == TSDB_DATA_TYPE_BOOL) {
    *pValue = GET_INT8_VAL(data) != 0 ? 1 : 0;
    return true;
  }
  if (IS_DECIMAL_TYPE(type)) {
    uint8_t prec = GET_PARAM_PRECISON(pInput), scale = GET_PARAM_SCALE(pInput);
    *pValue = decimalToInt64(data, type, prec, scale);
    return true;
  }
  if (type == TSDB_DATA_TYPE_FLOAT || type == TSDB_DATA_TYPE_DOUBLE) {
    double value = (type == TSDB_DATA_TYPE_FLOAT) ? (double)GET_FLOAT_VAL(data) : GET_DOUBLE_VAL(data);
    if (isnan(value)) {
      return false;
    }
    /* Out-of-range values, including +/-Inf, saturate to the BIGINT bounds. */
    if (value >= (double)INT64_MAX) {
      *pValue = INT64_MAX;
    } else if (value <= (double)INT64_MIN) {
      *pValue = INT64_MIN;
    } else {
      /* CAST AS SIGNED rounds half away from zero instead of truncating. */
      *pValue = (int64_t)round(value);
    }
    return true;
  }

  GET_TYPED_DATA(*pValue, int64_t, type, data, 0);
  return true;
}

/* Negative values keep all 16 two's-complement digits; positive values drop
   leading zeroes but always keep one digit, so HEX(0) returns a single "0"
   with length 1 rather than an empty string. */
static int32_t scalarHexFormatInt64(char *out, int64_t value) {
  char     tmp[HEX_BIGINT_DIGITS] = {0};
  uint64_t bits = (uint64_t)value;
  for (int32_t i = HEX_BIGINT_DIGITS - 1; i >= 0; --i) {
    tmp[i] = kHexUpperDigits[bits & HEX_LOW_MASK];
    bits >>= HEX_NIBBLE_SHIFT;
  }
  if (value < 0) {
    memcpy(out, tmp, HEX_BIGINT_DIGITS);
    return HEX_BIGINT_DIGITS;
  }

  int32_t first = 0;
  while (first < HEX_BIGINT_DIGITS - 1 && tmp[first] == '0') {
    ++first;
  }
  int32_t len = HEX_BIGINT_DIGITS - first;
  memmove(out, tmp + first, len);
  return len;
}

/* Grow the varstr scratch buffer to hold payloadLen bytes. Sizing follows the
   longest row seen so far instead of always reserving TSDB_MAX_FIELD_LEN. */
static int32_t scalarHexReserveBuffer(char **pBuffer, int32_t *pCapacity, int32_t payloadLen) {
  int32_t required = payloadLen + VARSTR_HEADER_SIZE;
  if (required <= *pCapacity) {
    return TSDB_CODE_SUCCESS;
  }
  char *buffer = taosMemoryRealloc(*pBuffer, required);
  if (buffer == NULL) {
    return terrno;
  }
  *pBuffer = buffer;
  *pCapacity = required;
  return TSDB_CODE_SUCCESS;
}

/* Render every input byte as two uppercase hexadecimal characters. */
static void scalarHexFormatBytes(char *out, const uint8_t *src, int32_t len) {
  for (int32_t i = 0; i < len; ++i) {
    out[i * HEX_DIGITS_PER_BYTE] = kHexUpperDigits[src[i] >> HEX_NIBBLE_SHIFT];
    out[i * HEX_DIGITS_PER_BYTE + 1] = kHexUpperDigits[src[i] & HEX_LOW_MASK];
  }
}

int32_t hexFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  int32_t code = TSDB_CODE_SUCCESS;

  /* The scalar framework always builds these objects, but guard direct calls
     (for example from unit tests) so a bad parameter cannot crash the server. */
  if (inputNum != 1 || pInput == NULL || pOutput == NULL || pInput->columnData == NULL ||
      pOutput->columnData == NULL) {
    sclDebug("hexFunction: invalid parameters, inputNum:%d", inputNum);
    return TSDB_CODE_INVALID_PARA;
  }

  SColumnInfoData *pIn = pInput->columnData;
  SColumnInfoData *pOut = pOutput->columnData;
  int8_t           type = GET_PARAM_TYPE(pInput);
  char            *buffer = NULL;
  int32_t          capacity = 0;
  sclDebug("hexFunction: type:%d rows:%d", (int32_t)type, pInput->numOfRows);

  for (int32_t i = 0; i < pInput->numOfRows; ++i) {
    if (colDataIsNull_s(pIn, i)) {
      colDataSetNULL(pOut, i);
      continue;
    }

    int32_t outLen = 0;
    if (type == TSDB_DATA_TYPE_BOOL || IS_NUMERIC_TYPE(type) || IS_DECIMAL_TYPE(type)) {
      int64_t value = 0;
      if (!scalarHexNumericToInt64(pInput, i, &value)) {
        sclDebug("hexFunction: NaN has no BIGINT value row:%d", i);
        colDataSetNULL(pOut, i);
        continue;
      }
      SCL_ERR_JRET(scalarHexReserveBuffer(&buffer, &capacity, HEX_BIGINT_DIGITS));
      outLen = scalarHexFormatInt64(buffer + VARSTR_HEADER_SIZE, value);
    } else if (IS_VAR_DATA_TYPE(type)) {
      const char *data = colDataGetData(pIn, i);
      const char *bytes = varDataVal(data);
      int32_t     bytesLen = varDataLen(data);
      char       *utf8 = NULL;

      if (type == TSDB_DATA_TYPE_NCHAR) {
        int32_t utf8Len = 0;
        code = convBetweenNcharAndVarchar((char *)bytes, &utf8, bytesLen, &utf8Len,
                                          TSDB_DATA_TYPE_VARBINARY, pInput->charsetCxt);
        if (code != TSDB_CODE_SUCCESS) {
          sclDebug("hexFunction: nchar convert failed row:%d code:0x%x", i, code);
          colDataSetNULL(pOut, i);
          /* convNcharToVarchar freed utf8 on failure but left the pointer
             dangling; never free it again here. */
          utf8 = NULL;
          code = TSDB_CODE_SUCCESS;
          continue;
        }
        bytes = utf8;
        bytesLen = utf8Len;
      }

      /* Like MySQL, a result that cannot fit in the output type yields NULL for
         that row instead of failing the whole query. */
      if (bytesLen < 0 || bytesLen > HEX_MAX_SRC_BYTES) {
        sclDebug("hexFunction: result too long row:%d bytes:%d", i, bytesLen);
        taosMemoryFree(utf8);
        colDataSetNULL(pOut, i);
        continue;
      }
      outLen = bytesLen * HEX_DIGITS_PER_BYTE;
      code = scalarHexReserveBuffer(&buffer, &capacity, outLen);
      if (code != TSDB_CODE_SUCCESS) {
        taosMemoryFree(utf8);
        goto _return;
      }
      scalarHexFormatBytes(buffer + VARSTR_HEADER_SIZE, (const uint8_t *)bytes, bytesLen);
      taosMemoryFree(utf8);
    } else {
      /* Fixed-length non-numeric types (e.g. TIMESTAMP) are rejected by the
         function registry; keep the execution path defensive as well. */
      sclDebug("hexFunction: unsupported type:%d row:%d", (int32_t)type, i);
      code = TSDB_CODE_FUNC_FUNTION_PARA_TYPE;
      goto _return;
    }

    varDataSetLen(buffer, outLen);
    SCL_ERR_JRET(colDataSetVal(pOut, i, buffer, false));
  }

_return:
  /* Report the number of processed rows even when a later row fails, so the
     caller never sees a stale/zero row count with partially filled output. */
  pOutput->numOfRows = pInput->numOfRows;
  taosMemoryFree(buffer);
  return code;
}

/* Return the numeric value of one hex digit, or -1 for any other character. */
static int32_t scalarUnhexNibble(char c) {
  if (c >= '0' && c <= '9') {
    return c - '0';
  }
  if (c >= 'A' && c <= 'F') {
    return c - 'A' + 10;
  }
  if (c >= 'a' && c <= 'f') {
    return c - 'a' + 10;
  }
  return -1;
}

int32_t unhexFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  int32_t code = TSDB_CODE_SUCCESS;

  /* Same defensive parameter check as hexFunction; see the comment there. */
  if (inputNum != 1 || pInput == NULL || pOutput == NULL || pInput->columnData == NULL ||
      pOutput->columnData == NULL) {
    sclDebug("unhexFunction: invalid parameters, inputNum:%d", inputNum);
    return TSDB_CODE_INVALID_PARA;
  }

  SColumnInfoData *pIn = pInput->columnData;
  SColumnInfoData *pOut = pOutput->columnData;
  int8_t           type = GET_PARAM_TYPE(pInput);
  char            *buffer = NULL;
  int32_t          capacity = 0;
  sclDebug("unhexFunction: type:%d rows:%d", (int32_t)type, pInput->numOfRows);

  /* UNHEX only reads varstr payloads. Reading varDataVal() from a fixed-length
     column would interpret ordinary data as a varstr header and overrun. */
  if (!IS_VAR_DATA_TYPE(type) && type != TSDB_DATA_TYPE_NULL) {
    sclDebug("unhexFunction: unsupported type:%d", (int32_t)type);
    code = TSDB_CODE_FUNC_FUNTION_PARA_TYPE;
    goto _return;
  }

  for (int32_t i = 0; i < pInput->numOfRows; ++i) {
    if (colDataIsNull_s(pIn, i)) {
      colDataSetNULL(pOut, i);
      continue;
    }

    const char *data = colDataGetData(pIn, i);
    const char *bytes = varDataVal(data);
    int32_t     bytesLen = varDataLen(data);
    char       *utf8 = NULL;

    if (type == TSDB_DATA_TYPE_NCHAR) {
      int32_t utf8Len = 0;
      code = convBetweenNcharAndVarchar((char *)bytes, &utf8, bytesLen, &utf8Len,
                                        TSDB_DATA_TYPE_VARBINARY, pInput->charsetCxt);
      if (code != TSDB_CODE_SUCCESS) {
        sclDebug("unhexFunction: nchar convert failed row:%d code:0x%x", i, code);
        colDataSetNULL(pOut, i);
        /* convNcharToVarchar freed utf8 on failure; do not free it twice. */
        utf8 = NULL;
        code = TSDB_CODE_SUCCESS;
        continue;
      }
      bytes = utf8;
      bytesLen = utf8Len;
    }

    /* Each output byte consumes exactly two hex digits; an odd or negative
       length cannot be decoded. */
    if (bytesLen < 0 || bytesLen % HEX_DIGITS_PER_BYTE != 0) {
      sclDebug("unhexFunction: odd digits row:%d len:%d", i, bytesLen);
      colDataSetNULL(pOut, i);
      taosMemoryFree(utf8);
      continue;
    }
    int32_t outLen = bytesLen / HEX_DIGITS_PER_BYTE;
    if (outLen > TSDB_MAX_FIELD_LEN - VARSTR_HEADER_SIZE) {
      sclDebug("unhexFunction: result too long row:%d len:%d", i, outLen);
      taosMemoryFree(utf8);
      colDataSetNULL(pOut, i);
      continue;
    }
    code = scalarHexReserveBuffer(&buffer, &capacity, outLen);
    if (code != TSDB_CODE_SUCCESS) {
      taosMemoryFree(utf8);
      goto _return;
    }

    char *out = buffer + VARSTR_HEADER_SIZE;
    bool  valid = true;
    for (int32_t j = 0; j < outLen; ++j) {
      int32_t high = scalarUnhexNibble(bytes[j * HEX_DIGITS_PER_BYTE]);
      int32_t low = scalarUnhexNibble(bytes[j * HEX_DIGITS_PER_BYTE + 1]);
      if (high < 0 || low < 0) {
        sclDebug("unhexFunction: invalid digit row:%d byte:%d", i, j);
        valid = false;
        break;
      }
      out[j] = (char)((high << HEX_NIBBLE_SHIFT) | low);
    }
    taosMemoryFree(utf8);
    if (!valid) {
      colDataSetNULL(pOut, i);
      continue;
    }

    varDataSetLen(buffer, outLen);
    SCL_ERR_JRET(colDataSetVal(pOut, i, buffer, false));
  }

_return:
  /* Same row-count convention as hexFunction, including error paths. */
  pOutput->numOfRows = pInput->numOfRows;
  taosMemoryFree(buffer);
  return code;
}

static int32_t repeatResultLength(int32_t inputLen, uint64_t count, int32_t *resultLen) {
  if (resultLen == NULL || inputLen < 0) return TSDB_CODE_INVALID_PARA;
  if (count == 0 || inputLen == 0) {
    *resultLen = 0;
    return TSDB_CODE_SUCCESS;
  }
  if (count > (TSDB_MAX_FIELD_LEN - VARSTR_HEADER_SIZE) / inputLen) {
    return TSDB_CODE_FUNC_INVALID_RES_LENGTH;
  }
  *resultLen = inputLen * count;
  return TSDB_CODE_SUCCESS;
}

int32_t repeatFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  int32_t code = TSDB_CODE_SUCCESS;
  SColumnInfoData *pStrings = pInput[0].columnData;
  SColumnInfoData *pCounts = pInput[1].columnData;
  int32_t numOfRows = TMAX(pInput[0].numOfRows, pInput[1].numOfRows);
  int32_t capacity = 0;
  char *outputBuf = NULL;
  bool hasNullType = IS_NULL_TYPE(GET_PARAM_TYPE(&pInput[0])) ||
                     IS_NULL_TYPE(GET_PARAM_TYPE(&pInput[1]));

  for (int32_t i = 0; i < numOfRows; ++i) {
    int32_t stringRow = pInput[0].numOfRows == 1 ? 0 : i;
    int32_t countRow = pInput[1].numOfRows == 1 ? 0 : i;
    if (hasNullType || colDataIsNull_s(pStrings, stringRow) ||
        colDataIsNull_s(pCounts, countRow)) {
      colDataSetNULL(pOutput->columnData, i);
      continue;
    }

    uint64_t count = 0;
    if (IS_UNSIGNED_NUMERIC_TYPE(GET_PARAM_TYPE(&pInput[1]))) {
      GET_TYPED_DATA(count, uint64_t, GET_PARAM_TYPE(&pInput[1]),
                     colDataGetData(pCounts, countRow),
                     typeGetTypeModFromColInfo(&pCounts->info));
    } else {
      int64_t signedCount = 0;
      GET_TYPED_DATA(signedCount, int64_t, GET_PARAM_TYPE(&pInput[1]),
                     colDataGetData(pCounts, countRow),
                     typeGetTypeModFromColInfo(&pCounts->info));
      count = signedCount > 0 ? (uint64_t)signedCount : 0;
    }

    char *orgStr = colDataGetData(pStrings, stringRow);
    int32_t inputLen = varDataLen(orgStr);
    int32_t resultLen = 0;
    // Check actual payload bytes before allocation, multiplication or copying.
    SCL_ERR_JRET(repeatResultLength(inputLen, count, &resultLen));
    int32_t needed = resultLen + VARSTR_HEADER_SIZE;
    if (needed > capacity) {
      char *newBuf = taosMemoryRealloc(outputBuf, needed);
      if (newBuf == NULL) {
        code = terrno;
        goto _return;
      }
      outputBuf = newBuf;
      capacity = needed;
    }
    varDataSetLen(outputBuf, resultLen);
    // Empty strings must not loop over a potentially enormous repeat count.
    for (int32_t offset = 0; offset < resultLen; offset += inputLen) {
      memcpy(varDataVal(outputBuf) + offset, varDataVal(orgStr), inputLen);
    }
    SCL_ERR_JRET(colDataSetVal(pOutput->columnData, i, outputBuf, false));
  }

  pOutput->numOfRows = numOfRows;
_return:
  taosMemoryFree(outputBuf);
  return code;
}

/* --------------------- MySQL compatible string functions --------------------- */

/* VARSTR_HEADER_SIZE is a sizeof expression, so the limit is cast explicitly: comparing a signed
 * length against an unsigned limit would turn a negative value into a huge one. */
#define SCL_MAX_STR_PAYLOAD ((int32_t)(TSDB_MAX_FIELD_LEN - VARSTR_HEADER_SIZE))

// Reusable buffer for the character start flags of one value.  A function allocates it lazily and
// keeps it for the whole call, so the per-row work never allocates memory.
typedef struct {
  uint8_t *buf;
  int32_t  cap;
} SStrScratch;

static void strScratchFree(SStrScratch *pScratch) {
  taosMemoryFreeClear(pScratch->buf);
  pScratch->cap = 0;
}

// Character layout of one VARCHAR/NCHAR value.  When every character has the same width (NCHAR, or
// plain ASCII in an ASCII compatible charset) offsets are computed arithmetically and no boundary
// table is built; otherwise boundaries points into an SStrScratch and stays valid until that
// scratch buffer is used for another value.
typedef struct {
  int32_t  bytes;
  int32_t  chars;
  int32_t  unit;        // bytes per character for fixed width values, 0 when boundaries is used
  uint8_t *boundaries;  // bytes + 1 flags, set at the byte offset where each character starts
} SStrLayout;

// Case insensitive ASCII prefix test.  The length is a compiled-in constant, so no strlen runs per
// candidate and a shorter name simply stops at its terminator.
#define SCL_STR_STARTS_WITH(name, literal) (strncasecmp((name), (literal), sizeof(literal) - 1) == 0)

// Charsets in which a byte below 0x80 is always a complete single-byte ASCII character: their
// multi-byte sequences only start with a byte of 0x80 or above.  Stateful encodings (ISO-2022-*) and
// ASCII incompatible ones (UTF-7, UTF-16, UTF-32) are not listed, so they keep using iconv.
// Dispatch on the first letter, so a call performs one comparison (three at most) instead of testing
// every prefix.  This runs once per function call, not per row.
static bool strCharsetAsciiCompatible(void *charsetCxt) {
  const char *name = taosConvCharset(charsetCxt);
  if (name == NULL) {
    return false;
  }

  // Canonical names are upper case, but both spellings are labelled so the dispatch stays
  // locale independent without mutating the character first.
  switch ((unsigned char)name[0]) {
    case 'A':
    case 'a':
      return SCL_STR_STARTS_WITH(name, "ASCII");
    case 'B':
    case 'b':
      return SCL_STR_STARTS_WITH(name, "BIG5");
    case 'C':
    case 'c':
      return SCL_STR_STARTS_WITH(name, "CP936");
    case 'E':
    case 'e':
      return SCL_STR_STARTS_WITH(name, "EUC-CN");
    case 'G':
    case 'g':
      return SCL_STR_STARTS_WITH(name, "GBK") || SCL_STR_STARTS_WITH(name, "GB18030") ||
             SCL_STR_STARTS_WITH(name, "GB2312");
    case 'I':
    case 'i':
      return SCL_STR_STARTS_WITH(name, "ISO-8859") || SCL_STR_STARTS_WITH(name, "ISO8859");
    case 'L':
    case 'l':
      return SCL_STR_STARTS_WITH(name, "LATIN");
    case 'U':
    case 'u':
      return SCL_STR_STARTS_WITH(name, "UTF-8") || SCL_STR_STARTS_WITH(name, "US-ASCII") ||
             SCL_STR_STARTS_WITH(name, "UTF8");
    default:
      return false;
  }
}

// Computes the character layout of a value.  VARCHAR characters are split in the connection charset
// (the same boundaries CHAR_LENGTH uses); NCHAR characters are 4-byte units.  asciiCompatible is the
// result of strCharsetAsciiCompatible(charsetCxt), evaluated once per function call.
static int32_t strLayoutInit(const char *payload, int32_t bytes, bool isNchar, bool asciiCompatible,
                             void *charsetCxt, SStrScratch *pScratch, SStrLayout *pLayout) {
  pLayout->bytes = TMAX(bytes, 0);
  pLayout->boundaries = NULL;
  if (isNchar) {
    pLayout->unit = TSDB_NCHAR_SIZE;
    pLayout->chars = pLayout->bytes / TSDB_NCHAR_SIZE;
    return TSDB_CODE_SUCCESS;
  }

  bytes = pLayout->bytes;
  if (bytes == 0) {
    // An empty value has no characters in any charset: no boundary table, no iconv call.
    pLayout->unit = 1;
    pLayout->chars = 0;
    return TSDB_CODE_SUCCESS;
  }
  if (asciiCompatible) {
    int32_t i = 0;
    while (i < bytes && (uint8_t)payload[i] < 0x80) {
      ++i;
    }
    if (i == bytes) {
      pLayout->unit = 1;
      pLayout->chars = bytes;
      return TSDB_CODE_SUCCESS;
    }
  }

  if (pScratch->cap < bytes + 1) {
    int32_t  cap = TMAX(bytes + 1, pScratch->cap * 2);
    uint8_t *buf = taosMemoryRealloc(pScratch->buf, cap);
    if (buf == NULL) {
      return terrno;
    }
    pScratch->buf = buf;
    pScratch->cap = cap;
  }
  SCL_ERR_RET(taosMbsCharBoundaries(payload, bytes, charsetCxt, pScratch->buf));

  int32_t count = 0;
  for (int32_t i = 0; i < bytes; ++i) {
    count += pScratch->buf[i];
  }
  pLayout->unit = 0;
  pLayout->chars = count;
  pLayout->boundaries = pScratch->buf;
  return TSDB_CODE_SUCCESS;
}

// Byte offset of the index-th (0 based) character, clamped to the value length so that an index
// beyond the last character never reads past the end.
static int32_t strLayoutOffset(const SStrLayout *pLayout, int32_t index) {
  if (index <= 0 || pLayout->bytes <= 0) {
    return 0;
  }
  if (pLayout->unit > 0) {
    return (int32_t)TMIN((int64_t)index * pLayout->unit, (int64_t)pLayout->bytes);
  }
  int32_t seen = 0;
  for (int32_t i = 0; i < pLayout->bytes; ++i) {
    if (pLayout->boundaries[i]) {
      if (seen == index) {
        return i;
      }
      seen++;
    }
  }
  return pLayout->bytes;
}

// Byte offset of the character that follows the one starting at pos.
static int32_t strLayoutNext(const SStrLayout *pLayout, int32_t pos) {
  if (pLayout->unit > 0) {
    return pos + pLayout->unit;
  }
  do {
    pos++;
  } while (pos < pLayout->bytes && !pLayout->boundaries[pos]);
  return pos;
}

// Byte offset of the character that ends at end (exclusive), i.e. the start of the previous one.
static int32_t strLayoutPrev(const SStrLayout *pLayout, int32_t end) {
  if (pLayout->unit > 0) {
    return TMAX(end - pLayout->unit, 0);
  }
  int32_t start = end - 1;
  while (start > 0 && !pLayout->boundaries[start]) {
    start--;
  }
  return start;
}

static TdUcs4 strGetUcs4(const char *payload, int32_t offset) {
  TdUcs4 value = 0;
  memcpy(&value, payload + offset, TSDB_NCHAR_SIZE);
  return value;
}

static void strPutUcs4(char *payload, int32_t offset, TdUcs4 value) {
  memcpy(payload + offset, &value, TSDB_NCHAR_SIZE);
}

// Reads an integer parameter as a signed 64 bit value.  Unsigned values above INT64_MAX are
// saturated so that the range checks always see an out-of-range value.
static void strGetParamInt(SColumnInfoData *pCol, int32_t row, int8_t type, int64_t *pValue) {
  char *data = colDataGetData(pCol, row);
  if (IS_UNSIGNED_NUMERIC_TYPE(type)) {
    uint64_t value = 0;
    GET_TYPED_DATA(value, uint64_t, type, data, typeGetTypeModFromColInfo(&pCol->info));
    *pValue = value > (uint64_t)INT64_MAX ? INT64_MAX : (int64_t)value;
  } else {
    GET_TYPED_DATA(*pValue, int64_t, type, data, typeGetTypeModFromColInfo(&pCol->info));
  }
}

int32_t spaceFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  int32_t          code = TSDB_CODE_SUCCESS;
  SColumnInfoData *pCounts = pInput[0].columnData;
  int32_t          numOfRows = pInput[0].numOfRows;
  bool             hasNullType = IS_NULL_TYPE(GET_PARAM_TYPE(&pInput[0]));
  char            *outputBuf = NULL;

  if (!hasNullType && numOfRows > 0) {
    outputBuf = taosMemoryMalloc(TSDB_MAX_FIELD_LEN);
    if (outputBuf == NULL) {
      return terrno;
    }
  }

  for (int32_t i = 0; i < numOfRows; ++i) {
    if (hasNullType || colDataIsNull_s(pCounts, i)) {
      colDataSetNULL(pOutput->columnData, i);
      continue;
    }

    int8_t   type = GET_PARAM_TYPE(&pInput[0]);
    uint64_t spaceCount = 0;
    if (IS_UNSIGNED_NUMERIC_TYPE(type)) {
      GET_TYPED_DATA(spaceCount, uint64_t, type, colDataGetData(pCounts, i),
                     typeGetTypeModFromColInfo(&pCounts->info));
      if (spaceCount > (uint64_t)SCL_MAX_STR_PAYLOAD) {
        code = TSDB_CODE_FUNC_INVALID_RES_LENGTH;
        goto _return;
      }
    } else {
      int64_t signedCount = 0;
      GET_TYPED_DATA(signedCount, int64_t, type, colDataGetData(pCounts, i),
                     typeGetTypeModFromColInfo(&pCounts->info));
      if (signedCount > SCL_MAX_STR_PAYLOAD) {
        code = TSDB_CODE_FUNC_INVALID_RES_LENGTH;
        goto _return;
      }
      spaceCount = signedCount > 0 ? (uint64_t)signedCount : 0;
    }

    varDataSetLen(outputBuf, (VarDataLenT)spaceCount);
    if (spaceCount > 0) {
      memset(varDataVal(outputBuf), ' ', (size_t)spaceCount);
    }
    SCL_ERR_JRET(colDataSetVal(pOutput->columnData, i, outputBuf, false));
  }

  pOutput->numOfRows = numOfRows;
_return:
  taosMemoryFree(outputBuf);
  return code;
}

int32_t reverseFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  int32_t          code = TSDB_CODE_SUCCESS;
  SColumnInfoData *pStrings = pInput[0].columnData;
  int32_t          numOfRows = pInput[0].numOfRows;
  bool             hasNullType = IS_NULL_TYPE(GET_PARAM_TYPE(&pInput[0]));
  bool             isNchar = GET_PARAM_TYPE(&pInput[0]) == TSDB_DATA_TYPE_NCHAR;
  bool             asciiCompatible = !isNchar && strCharsetAsciiCompatible(pInput[0].charsetCxt);
  char            *outputBuf = NULL;
  SStrScratch      scratch = {0};

  if (!hasNullType && numOfRows > 0) {
    outputBuf = taosMemoryMalloc(TSDB_MAX_FIELD_LEN);
    if (outputBuf == NULL) {
      return terrno;
    }
  }

  for (int32_t i = 0; i < numOfRows; ++i) {
    if (hasNullType || colDataIsNull_s(pStrings, i)) {
      colDataSetNULL(pOutput->columnData, i);
      continue;
    }

    char   *data = colDataGetData(pStrings, i);
    char   *payload = varDataVal(data);
    int32_t bytes = varDataLen(data);
    char   *out = varDataVal(outputBuf);

    if (isNchar) {
      int32_t units = bytes / TSDB_NCHAR_SIZE;
      for (int32_t k = 0; k < units; ++k) {
        memcpy(out + k * TSDB_NCHAR_SIZE, payload + (units - 1 - k) * TSDB_NCHAR_SIZE, TSDB_NCHAR_SIZE);
      }
      // A malformed NCHAR value may carry trailing partial bytes; keep them at the end.
      int32_t tail = bytes - units * TSDB_NCHAR_SIZE;
      if (tail > 0) {
        memcpy(out + units * TSDB_NCHAR_SIZE, payload + units * TSDB_NCHAR_SIZE, tail);
      }
    } else {
      // Split the VARCHAR value on real character boundaries in the connection
      // charset, like LEFT/RIGHT/LOCATE, instead of assuming UTF-8 continuation
      // bytes.  A GBK/GB18030 trail byte may look like a leading byte otherwise.
      SStrLayout layout = {0};
      SCL_ERR_JRET(strLayoutInit(payload, bytes, false, asciiCompatible, pInput[0].charsetCxt, &scratch, &layout));
      int32_t outPos = 0;
      int32_t end = bytes;
      while (end > 0) {
        int32_t start = strLayoutPrev(&layout, end);
        int32_t charBytes = end - start;
        memcpy(out + outPos, payload + start, charBytes);
        outPos += charBytes;
        end = start;
      }
    }

    varDataSetLen(outputBuf, (VarDataLenT)bytes);
    SCL_ERR_JRET(colDataSetVal(pOutput->columnData, i, outputBuf, false));
  }

  pOutput->numOfRows = numOfRows;
_return:
  strScratchFree(&scratch);
  taosMemoryFree(outputBuf);
  return code;
}

int32_t quoteFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  int32_t          code = TSDB_CODE_SUCCESS;
  SColumnInfoData *pStrings = pInput[0].columnData;
  int32_t          numOfRows = pInput[0].numOfRows;
  bool             hasNullType = IS_NULL_TYPE(GET_PARAM_TYPE(&pInput[0]));
  bool             isNchar = GET_PARAM_TYPE(&pInput[0]) == TSDB_DATA_TYPE_NCHAR;
  bool             asciiCompatible = !isNchar && strCharsetAsciiCompatible(pInput[0].charsetCxt);
  char            *outputBuf = NULL;
  SStrScratch      scratch = {0};

  if (numOfRows > 0) {
    outputBuf = taosMemoryMalloc(TSDB_MAX_FIELD_LEN);
    if (outputBuf == NULL) {
      return terrno;
    }
  }

  for (int32_t i = 0; i < numOfRows; ++i) {
    char *out = varDataVal(outputBuf);

    if (hasNullType || colDataIsNull_s(pStrings, i)) {
      // MySQL returns the unquoted four character string NULL for a NULL input.
      if (isNchar) {
        strPutUcs4(out, 0, (TdUcs4)'N');
        strPutUcs4(out, TSDB_NCHAR_SIZE, (TdUcs4)'U');
        strPutUcs4(out, 2 * TSDB_NCHAR_SIZE, (TdUcs4)'L');
        strPutUcs4(out, 3 * TSDB_NCHAR_SIZE, (TdUcs4)'L');
        varDataSetLen(outputBuf, 4 * TSDB_NCHAR_SIZE);
      } else {
        memcpy(out, "NULL", 4);
        varDataSetLen(outputBuf, 4);
      }
      SCL_ERR_JRET(colDataSetVal(pOutput->columnData, i, outputBuf, false));
      continue;
    }

    char   *data = colDataGetData(pStrings, i);
    char   *payload = varDataVal(data);
    int32_t bytes = varDataLen(data);
    int32_t pos = 0;

    if (isNchar) {
      int32_t chars = bytes / TSDB_NCHAR_SIZE;
      strPutUcs4(out, pos, (TdUcs4)'\'');
      pos += TSDB_NCHAR_SIZE;
      for (int32_t k = 0; k < chars; ++k) {
        TdUcs4 c = strGetUcs4(payload, k * TSDB_NCHAR_SIZE);
        TdUcs4 esc = 0;
        switch (c) {
          case '\\': esc = '\\'; break;
          case '\'': esc = '\''; break;
          case 0x00: esc = '0'; break;
          case 0x1A: esc = 'Z'; break;
          default: break;
        }
        int32_t need = esc != 0 ? 2 : 1;
        if (pos + (need + 1) * TSDB_NCHAR_SIZE > SCL_MAX_STR_PAYLOAD) {
          code = TSDB_CODE_FUNC_INVALID_RES_LENGTH;
          goto _return;
        }
        if (esc != 0) {
          strPutUcs4(out, pos, (TdUcs4)'\\');
          pos += TSDB_NCHAR_SIZE;
          strPutUcs4(out, pos, esc);
        } else {
          strPutUcs4(out, pos, c);
        }
        pos += TSDB_NCHAR_SIZE;
      }
    } else {
      // Escape by character in the connection charset, not by byte: in GBK/GB18030
      // a double-byte character's trail byte can be 0x5C, 0x27 or 0x1A and must not
      // be treated as a special ASCII character.
      SStrLayout layout = {0};
      SCL_ERR_JRET(strLayoutInit(payload, bytes, false, asciiCompatible, pInput[0].charsetCxt, &scratch, &layout));
      out[pos++] = '\'';
      int32_t k = 0;
      while (k < bytes) {
        int32_t next = strLayoutNext(&layout, k);
        int32_t charBytes = next - k;
        char    esc = 0;
        if (charBytes == 1) {
          unsigned char c = (unsigned char)payload[k];
          switch (c) {
            case '\\': esc = '\\'; break;
            case '\'': esc = '\''; break;
            case 0x00: esc = '0'; break;
            case 0x1A: esc = 'Z'; break;
            default: break;
          }
        }
        int32_t need = esc != 0 ? 2 : charBytes;
        if (pos + need + 1 > SCL_MAX_STR_PAYLOAD) {
          code = TSDB_CODE_FUNC_INVALID_RES_LENGTH;
          goto _return;
        }
        if (esc != 0) {
          out[pos++] = '\\';
          out[pos++] = esc;
        } else {
          memcpy(out + pos, payload + k, charBytes);
          pos += charBytes;
        }
        k = next;
      }
    }

    if (isNchar) {
      strPutUcs4(out, pos, (TdUcs4)'\'');
      pos += TSDB_NCHAR_SIZE;
    } else {
      out[pos++] = '\'';
    }
    varDataSetLen(outputBuf, (VarDataLenT)pos);
    SCL_ERR_JRET(colDataSetVal(pOutput->columnData, i, outputBuf, false));
  }

  pOutput->numOfRows = numOfRows;
_return:
  strScratchFree(&scratch);
  taosMemoryFree(outputBuf);
  return code;
}

// Shared implementation of RPAD (padRight) and LPAD (!padRight).
static int32_t padFunctionImpl(SScalarParam *pInput, SScalarParam *pOutput, bool padRight) {
  int32_t          code = TSDB_CODE_SUCCESS;
  SColumnInfoData *pStrings = pInput[0].columnData;
  SColumnInfoData *pLengths = pInput[1].columnData;
  SColumnInfoData *pPads = pInput[2].columnData;
  int32_t          numOfRows = TMAX(TMAX(pInput[0].numOfRows, pInput[1].numOfRows), pInput[2].numOfRows);
  bool             hasNullType = IS_NULL_TYPE(GET_PARAM_TYPE(&pInput[0])) ||
                                 IS_NULL_TYPE(GET_PARAM_TYPE(&pInput[1])) ||
                                 IS_NULL_TYPE(GET_PARAM_TYPE(&pInput[2]));
  bool isNchar = GET_PARAM_TYPE(&pOutput[0]) == TSDB_DATA_TYPE_NCHAR;
  bool strAscii = !isNchar && strCharsetAsciiCompatible(pInput[0].charsetCxt);
  bool padAscii = !isNchar && strCharsetAsciiCompatible(pInput[2].charsetCxt);
  char *outputBuf = NULL;
  // Conversion buffers are owned here and released on every exit path through _return.
  char       *convStr = NULL;
  char       *convPad = NULL;
  SStrScratch strScratch = {0};
  SStrScratch padScratch = {0};
  // padstr is usually a constant: its conversion and layout are kept until the pad row changes.
  int32_t     cachedPadRow = -1;
  char       *pad = NULL;
  int32_t     padBytes = 0;
  SStrLayout  padLayout = {0};

  if (!hasNullType && numOfRows > 0) {
    outputBuf = taosMemoryMalloc(TSDB_MAX_FIELD_LEN);
    if (outputBuf == NULL) {
      return terrno;
    }
  }

  for (int32_t i = 0; i < numOfRows; ++i) {
    int32_t strRow = pInput[0].numOfRows == 1 ? 0 : i;
    int32_t lenRow = pInput[1].numOfRows == 1 ? 0 : i;
    int32_t padRow = pInput[2].numOfRows == 1 ? 0 : i;
    if (hasNullType || colDataIsNull_s(pStrings, strRow) || colDataIsNull_s(pLengths, lenRow) ||
        colDataIsNull_s(pPads, padRow)) {
      colDataSetNULL(pOutput->columnData, i);
      continue;
    }

    int64_t padLen = 0;
    strGetParamInt(pLengths, lenRow, GET_PARAM_TYPE(&pInput[1]), &padLen);
    if (padLen < 0) {
      // MySQL returns NULL for a negative target length.
      colDataSetNULL(pOutput->columnData, i);
      continue;
    }
    if (padLen > SCL_MAX_STR_PAYLOAD) {
      code = TSDB_CODE_FUNC_INVALID_RES_LENGTH;
      goto _return;
    }

    if (padLen == 0) {
      // The result is the empty string whatever str and padstr are: skip conversions and layouts.
      varDataSetLen(outputBuf, 0);
      SCL_ERR_JRET(colDataSetVal(pOutput->columnData, i, outputBuf, false));
      continue;
    }

    // The result is NCHAR only when one of the inputs is NCHAR, so only VARCHAR to NCHAR
    // conversions are required here.
    if (padRow != cachedPadRow) {
      cachedPadRow = -1;
      taosMemoryFreeClear(convPad);
      char *padData = colDataGetData(pPads, padRow);
      pad = varDataVal(padData);
      padBytes = varDataLen(padData);
      if (isNchar && GET_PARAM_TYPE(&pInput[2]) == TSDB_DATA_TYPE_VARCHAR) {
        SCL_ERR_JRET(convBetweenNcharAndVarchar(pad, &convPad, padBytes, &padBytes, TSDB_DATA_TYPE_NCHAR,
                                                pInput[2].charsetCxt));
        pad = convPad;
      }
      SCL_ERR_JRET(strLayoutInit(pad, padBytes, isNchar, padAscii, pInput[2].charsetCxt, &padScratch, &padLayout));
      cachedPadRow = padRow;
    }

    char   *strData = colDataGetData(pStrings, strRow);
    char   *str = varDataVal(strData);
    int32_t strBytes = varDataLen(strData);
    taosMemoryFreeClear(convStr);
    if (isNchar && GET_PARAM_TYPE(&pInput[0]) == TSDB_DATA_TYPE_VARCHAR) {
      SCL_ERR_JRET(convBetweenNcharAndVarchar(str, &convStr, strBytes, &strBytes, TSDB_DATA_TYPE_NCHAR,
                                              pInput[0].charsetCxt));
      str = convStr;
    }

    SStrLayout strLayout = {0};
    SCL_ERR_JRET(strLayoutInit(str, strBytes, isNchar, strAscii, pInput[0].charsetCxt, &strScratch, &strLayout));
    int32_t strChars = strLayout.chars;
    int32_t padChars = padLayout.chars;
    char   *out = varDataVal(outputBuf);
    int32_t outPos = 0;

    if (strChars >= padLen) {
      // Both RPAD and LPAD keep the leftmost len characters when the value is too long.
      outPos = strLayoutOffset(&strLayout, (int32_t)padLen);
      // A VARCHAR converted to NCHAR may need up to 4x bytes, so check the converted size.
      if (outPos > SCL_MAX_STR_PAYLOAD) {
        code = TSDB_CODE_FUNC_INVALID_RES_LENGTH;
        goto _return;
      }
      memcpy(out, str, outPos);
    } else if (padChars == 0) {
      // Padding is required but padstr is empty.  MySQL 9.7.4 returns str unchanged (8.0.46 returns the empty
      // string, 8.0.0/8.0.11 returned NULL); follow the latest behavior.
      if (strBytes > SCL_MAX_STR_PAYLOAD) {
        code = TSDB_CODE_FUNC_INVALID_RES_LENGTH;
        goto _return;
      }
      memcpy(out, str, strBytes);
      outPos = strBytes;
    } else {
      int32_t fillChars = (int32_t)padLen - strChars;
      int32_t cycles = fillChars / padChars;
      int32_t remainder = fillChars % padChars;
      int32_t remainderBytes = strLayoutOffset(&padLayout, remainder);
      int64_t total = (int64_t)strBytes + (int64_t)cycles * padBytes + remainderBytes;
      if (total > SCL_MAX_STR_PAYLOAD) {
        code = TSDB_CODE_FUNC_INVALID_RES_LENGTH;
        goto _return;
      }

      if (padRight) {
        memcpy(out, str, strBytes);
        outPos = strBytes;
      }
      for (int32_t c = 0; c < cycles; ++c) {
        memcpy(out + outPos, pad, padBytes);
        outPos += padBytes;
      }
      memcpy(out + outPos, pad, remainderBytes);
      outPos += remainderBytes;
      if (!padRight) {
        memcpy(out + outPos, str, strBytes);
        outPos += strBytes;
      }
    }

    varDataSetLen(outputBuf, (VarDataLenT)outPos);
    SCL_ERR_JRET(colDataSetVal(pOutput->columnData, i, outputBuf, false));
  }

  pOutput->numOfRows = numOfRows;
_return:
  taosMemoryFree(convStr);
  taosMemoryFree(convPad);
  strScratchFree(&strScratch);
  strScratchFree(&padScratch);
  taosMemoryFree(outputBuf);
  return code;
}

int32_t rpadFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  return padFunctionImpl(pInput, pOutput, true);
}

int32_t lpadFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  return padFunctionImpl(pInput, pOutput, false);
}

int32_t locateFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  int32_t          code = TSDB_CODE_SUCCESS;
  SColumnInfoData *pSubs = pInput[0].columnData;
  SColumnInfoData *pStrings = pInput[1].columnData;
  SColumnInfoData *pPositions = inputNum == 3 ? pInput[2].columnData : NULL;
  int32_t          numOfRows = TMAX(pInput[0].numOfRows, pInput[1].numOfRows);
  if (inputNum == 3) {
    numOfRows = TMAX(numOfRows, pInput[2].numOfRows);
  }
  bool hasNullType = IS_NULL_TYPE(GET_PARAM_TYPE(&pInput[0])) ||
                     IS_NULL_TYPE(GET_PARAM_TYPE(&pInput[1])) ||
                     (inputNum == 3 && IS_NULL_TYPE(GET_PARAM_TYPE(&pInput[2])));
  bool isNchar = GET_PARAM_TYPE(&pInput[1]) == TSDB_DATA_TYPE_NCHAR;
  // The haystack is pInput[1]; its charset context decides the character boundaries.
  bool        strAscii = !isNchar && strCharsetAsciiCompatible(pInput[1].charsetCxt);
  SStrScratch scratch = {0};
  // The needle is usually a constant: its conversion is kept until the needle row changes.
  int32_t     cachedSubRow = -1;
  char       *convSub = NULL;
  char       *sub = NULL;
  int32_t     subBytes = 0;

  for (int32_t i = 0; i < numOfRows; ++i) {
    int32_t subRow = pInput[0].numOfRows == 1 ? 0 : i;
    int32_t strRow = pInput[1].numOfRows == 1 ? 0 : i;
    int32_t posRow = (inputNum == 3 && pInput[2].numOfRows != 1) ? i : 0;
    if (hasNullType || colDataIsNull_s(pSubs, subRow) || colDataIsNull_s(pStrings, strRow) ||
        (inputNum == 3 && colDataIsNull_s(pPositions, posRow))) {
      colDataSetNULL(pOutput->columnData, i);
      continue;
    }

    int64_t startPos = 1;
    if (inputNum == 3) {
      strGetParamInt(pPositions, posRow, GET_PARAM_TYPE(&pInput[2]), &startPos);
    }

    int64_t    result = 0;
    char      *strData = colDataGetData(pStrings, strRow);
    char      *str = varDataVal(strData);
    int32_t    strBytes = varDataLen(strData);
    SStrLayout layout = {0};
    SCL_ERR_JRET(strLayoutInit(str, strBytes, isNchar, strAscii, pInput[1].charsetCxt, &scratch, &layout));

    if (startPos < 1 || startPos > (int64_t)layout.chars + 1) {
      colDataSetInt64(pOutput->columnData, i, &result);
      continue;
    }

    if (subRow != cachedSubRow) {
      cachedSubRow = -1;
      taosMemoryFreeClear(convSub);
      char *subData = colDataGetData(pSubs, subRow);
      sub = varDataVal(subData);
      subBytes = varDataLen(subData);
      if (GET_PARAM_TYPE(&pInput[1]) != GET_PARAM_TYPE(&pInput[0])) {
        SCL_ERR_JRET(convBetweenNcharAndVarchar(sub, &convSub, subBytes, &subBytes, GET_PARAM_TYPE(&pInput[1]),
                                                pInput[0].charsetCxt));
        sub = convSub;
      }
      cachedSubRow = subRow;
    }

    if (subBytes == 0) {
      // An empty needle is found at every character boundary, including the end of the string.
      result = startPos;
    } else {
      int32_t charIdx = (int32_t)startPos - 1;
      int32_t bytePos = strLayoutOffset(&layout, charIdx);
      if (layout.unit == 1) {
        // One byte per character: every byte offset is a character boundary, so jump from one
        // occurrence of the needle's first byte to the next instead of comparing at each position.
        int32_t last = strBytes - subBytes;
        while (bytePos <= last) {
          const char *hit = memchr(str + bytePos, sub[0], (size_t)(last - bytePos + 1));
          if (hit == NULL) {
            break;
          }
          int32_t hitPos = (int32_t)(hit - str);
          if (memcmp(hit, sub, subBytes) == 0) {
            result = hitPos + 1;
            break;
          }
          bytePos = hitPos + 1;
        }
      } else {
        while (bytePos < strBytes && bytePos + subBytes <= strBytes) {
          if (memcmp(str + bytePos, sub, subBytes) == 0) {
            result = charIdx + 1;
            break;
          }
          // Advance to the next character boundary of the connection charset.
          bytePos = strLayoutNext(&layout, bytePos);
          charIdx++;
        }
      }
    }

    colDataSetInt64(pOutput->columnData, i, &result);
  }

  pOutput->numOfRows = numOfRows;
_return:
  taosMemoryFree(convSub);
  strScratchFree(&scratch);
  return code;
}

// Shared implementation of LEFT (isLeft) and RIGHT (!isLeft).
static int32_t leftRightImpl(SScalarParam *pInput, SScalarParam *pOutput, bool isLeft) {
  int32_t          code = TSDB_CODE_SUCCESS;
  SColumnInfoData *pStrings = pInput[0].columnData;
  SColumnInfoData *pLengths = pInput[1].columnData;
  int32_t          numOfRows = TMAX(pInput[0].numOfRows, pInput[1].numOfRows);
  bool             hasNullType =
      IS_NULL_TYPE(GET_PARAM_TYPE(&pInput[0])) || IS_NULL_TYPE(GET_PARAM_TYPE(&pInput[1]));
  bool        isNchar = GET_PARAM_TYPE(&pInput[0]) == TSDB_DATA_TYPE_NCHAR;
  bool        asciiCompatible = !isNchar && strCharsetAsciiCompatible(pInput[0].charsetCxt);
  char       *outputBuf = NULL;
  SStrScratch scratch = {0};

  if (!hasNullType && numOfRows > 0) {
    outputBuf = taosMemoryMalloc(TSDB_MAX_FIELD_LEN);
    if (outputBuf == NULL) {
      return terrno;
    }
  }

  for (int32_t i = 0; i < numOfRows; ++i) {
    int32_t strRow = pInput[0].numOfRows == 1 ? 0 : i;
    int32_t lenRow = pInput[1].numOfRows == 1 ? 0 : i;
    if (hasNullType || colDataIsNull_s(pStrings, strRow) || colDataIsNull_s(pLengths, lenRow)) {
      colDataSetNULL(pOutput->columnData, i);
      continue;
    }

    int64_t subLen = 0;
    strGetParamInt(pLengths, lenRow, GET_PARAM_TYPE(&pInput[1]), &subLen);

    char   *strData = colDataGetData(pStrings, strRow);
    char   *str = varDataVal(strData);
    int32_t strBytes = varDataLen(strData);
    int32_t outPos = 0;
    int32_t outStart = 0;

    if (subLen > 0) {
      SStrLayout layout = {0};
      SCL_ERR_JRET(strLayoutInit(str, strBytes, isNchar, asciiCompatible, pInput[0].charsetCxt, &scratch, &layout));
      int32_t strChars = layout.chars;
      if (subLen >= strChars) {
        outStart = 0;
        outPos = strBytes;
      } else if (isLeft) {
        outStart = 0;
        outPos = strLayoutOffset(&layout, (int32_t)subLen);
      } else {
        outStart = strLayoutOffset(&layout, strChars - (int32_t)subLen);
        outPos = strBytes - outStart;
      }
    }

    memcpy(varDataVal(outputBuf), str + outStart, outPos);
    varDataSetLen(outputBuf, (VarDataLenT)outPos);
    SCL_ERR_JRET(colDataSetVal(pOutput->columnData, i, outputBuf, false));
  }

  pOutput->numOfRows = numOfRows;
_return:
  strScratchFree(&scratch);
  taosMemoryFree(outputBuf);
  return code;
}

int32_t leftFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  return leftRightImpl(pInput, pOutput, true);
}

int32_t rightFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  return leftRightImpl(pInput, pOutput, false);
}

// INSTR(str, substr): 1-based character position of the first occurrence of substr in str, 0 if not found,
// 1 for an empty substr, NULL if any argument is NULL.  Implemented on its own (not through POSITION) so the
// two functions cannot be confused; the character matching itself is shared through findPosChars.
int32_t instrFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  SColumnInfoData *pStrData = pInput[0].columnData;
  SColumnInfoData *pSubData = pInput[1].columnData;
  SColumnInfoData *pOutData = pOutput[0].columnData;
  int32_t          numOfRows = TMAX(pInput[0].numOfRows, pInput[1].numOfRows);
  int32_t          strType = GET_PARAM_TYPE(&pInput[0]);
  int32_t          subType = GET_PARAM_TYPE(&pInput[1]);

  if (IS_NULL_TYPE(strType) || IS_NULL_TYPE(subType)) {
    colDataSetNNULL(pOutData, 0, numOfRows);
    pOutput->numOfRows = numOfRows;
    return TSDB_CODE_SUCCESS;
  }

  for (int32_t i = 0; i < numOfRows; ++i) {
    int32_t strIdx = (pInput[0].numOfRows == 1) ? 0 : i;
    int32_t subIdx = (pInput[1].numOfRows == 1) ? 0 : i;
    if (colDataIsNull_s(pStrData, strIdx) || colDataIsNull_s(pSubData, subIdx)) {
      colDataSetNULL(pOutData, i);
      continue;
    }

    char   *pStr = colDataGetData(pStrData, strIdx);
    char   *pSub = colDataGetData(pSubData, subIdx);
    int64_t pos = 0;
    if (varDataLen(pSub) == 0) {
      pos = 1;
      colDataSetInt64(pOutData, i, &pos);
      continue;
    }

    char   *subVal = varDataVal(pSub);
    int32_t subLen = varDataLen(pSub);
    bool    needFreeSub = false;
    if (strType != subType) {
      // Bring substr to the type of str before comparing characters.
      SCL_ERR_RET(convBetweenNcharAndVarchar(varDataVal(pSub), &subVal, varDataLen(pSub), &subLen, strType,
                                             pInput->charsetCxt));
      needFreeSub = true;
    }

    pos = findPosChars(varDataVal(pStr), subVal, varDataLen(pStr), subLen, strType == TSDB_DATA_TYPE_NCHAR,
                       pInput->charsetCxt);
    if (needFreeSub) {
      taosMemoryFree(subVal);
    }
    if (pos < 0) return (int32_t)pos;
    colDataSetInt64(pOutData, i, &pos);
  }

  pOutput->numOfRows = numOfRows;
  return TSDB_CODE_SUCCESS;
}

int32_t insertFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  int32_t          code = TSDB_CODE_SUCCESS;
  SColumnInfoData *pStrings = pInput[0].columnData;
  SColumnInfoData *pPositions = pInput[1].columnData;
  SColumnInfoData *pLengths = pInput[2].columnData;
  SColumnInfoData *pNews = pInput[3].columnData;
  int32_t          numOfRows = TMAX(TMAX(pInput[0].numOfRows, pInput[1].numOfRows),
                                    TMAX(pInput[2].numOfRows, pInput[3].numOfRows));
  bool hasNullType = IS_NULL_TYPE(GET_PARAM_TYPE(&pInput[0])) || IS_NULL_TYPE(GET_PARAM_TYPE(&pInput[1])) ||
                     IS_NULL_TYPE(GET_PARAM_TYPE(&pInput[2])) || IS_NULL_TYPE(GET_PARAM_TYPE(&pInput[3]));
  bool isNchar = GET_PARAM_TYPE(&pOutput[0]) == TSDB_DATA_TYPE_NCHAR;
  bool strAscii = !isNchar && strCharsetAsciiCompatible(pInput[0].charsetCxt);
  char *outputBuf = NULL;
  // Conversion buffers are owned here and released on every exit path through _return.
  char       *convStr = NULL;
  char       *convNew = NULL;
  SStrScratch scratch = {0};

  if (!hasNullType && numOfRows > 0) {
    outputBuf = taosMemoryMalloc(TSDB_MAX_FIELD_LEN);
    if (outputBuf == NULL) {
      return terrno;
    }
  }

  for (int32_t i = 0; i < numOfRows; ++i) {
    int32_t strRow = pInput[0].numOfRows == 1 ? 0 : i;
    int32_t posRow = pInput[1].numOfRows == 1 ? 0 : i;
    int32_t lenRow = pInput[2].numOfRows == 1 ? 0 : i;
    int32_t newRow = pInput[3].numOfRows == 1 ? 0 : i;
    if (hasNullType || colDataIsNull_s(pStrings, strRow) || colDataIsNull_s(pPositions, posRow) ||
        colDataIsNull_s(pLengths, lenRow) || colDataIsNull_s(pNews, newRow)) {
      colDataSetNULL(pOutput->columnData, i);
      continue;
    }

    int64_t pos = 0;
    int64_t subLen = 0;
    strGetParamInt(pPositions, posRow, GET_PARAM_TYPE(&pInput[1]), &pos);
    strGetParamInt(pLengths, lenRow, GET_PARAM_TYPE(&pInput[2]), &subLen);

    char   *strData = colDataGetData(pStrings, strRow);
    char   *newData = colDataGetData(pNews, newRow);
    char   *str = varDataVal(strData);
    char   *newStr = varDataVal(newData);
    int32_t strBytes = varDataLen(strData);
    int32_t newBytes = varDataLen(newData);
    taosMemoryFreeClear(convStr);
    taosMemoryFreeClear(convNew);

    if (isNchar && GET_PARAM_TYPE(&pInput[0]) == TSDB_DATA_TYPE_VARCHAR) {
      SCL_ERR_JRET(convBetweenNcharAndVarchar(str, &convStr, strBytes, &strBytes, TSDB_DATA_TYPE_NCHAR,
                                              pInput[0].charsetCxt));
      str = convStr;
    }
    if (isNchar && GET_PARAM_TYPE(&pInput[3]) == TSDB_DATA_TYPE_VARCHAR) {
      SCL_ERR_JRET(convBetweenNcharAndVarchar(newStr, &convNew, newBytes, &newBytes, TSDB_DATA_TYPE_NCHAR,
                                              pInput[3].charsetCxt));
      newStr = convNew;
    }

    SStrLayout layout = {0};
    SCL_ERR_JRET(strLayoutInit(str, strBytes, isNchar, strAscii, pInput[0].charsetCxt, &scratch, &layout));
    int32_t strChars = layout.chars;
    int32_t outStart = 0;
    int32_t outEnd = strBytes;
    int32_t outPos = 0;
    char   *out = varDataVal(outputBuf);

    if (pos >= 1 && pos <= strChars) {
      int32_t startChar = (int32_t)pos - 1;
      int32_t endChar = strChars;
      // Compare against the remaining characters first so a huge len cannot overflow int64.
      if (subLen >= 0 && subLen < (int64_t)(strChars - startChar)) {
        endChar = startChar + (int32_t)subLen;
      }
      outStart = strLayoutOffset(&layout, startChar);
      outEnd = strLayoutOffset(&layout, endChar);

      int64_t total = (int64_t)outStart + newBytes + (strBytes - outEnd);
      if (total > SCL_MAX_STR_PAYLOAD) {
        code = TSDB_CODE_FUNC_INVALID_RES_LENGTH;
        goto _return;
      }
      memcpy(out, str, outStart);
      outPos = outStart;
      memcpy(out + outPos, newStr, newBytes);
      outPos += newBytes;
      memcpy(out + outPos, str + outEnd, strBytes - outEnd);
      outPos += strBytes - outEnd;
    } else {
      // A position outside the value leaves it untouched.
      if (strBytes > SCL_MAX_STR_PAYLOAD) {
        code = TSDB_CODE_FUNC_INVALID_RES_LENGTH;
        goto _return;
      }
      memcpy(out, str, strBytes);
      outPos = strBytes;
    }

    varDataSetLen(outputBuf, (VarDataLenT)outPos);
    SCL_ERR_JRET(colDataSetVal(pOutput->columnData, i, outputBuf, false));
  }

  pOutput->numOfRows = numOfRows;
_return:
  taosMemoryFree(convStr);
  taosMemoryFree(convNew);
  strScratchFree(&scratch);
  taosMemoryFree(outputBuf);
  return code;
}

// Reads one FIELD/ELT string argument as a double.  Strings that cannot be converted are treated as
// zero, matching the CAST rules MySQL applies in a numeric comparison.
static double fieldStringToDouble(char *payload, int32_t bytes, bool isNchar, char *scratch,
                                  int32_t scratchSize, void *charsetCxt) {
  if (isNchar) {
    char   *mbs = NULL;
    int32_t mbsLen = 0;
    if (convBetweenNcharAndVarchar(payload, &mbs, bytes, &mbsLen, TSDB_DATA_TYPE_VARCHAR, charsetCxt) !=
        TSDB_CODE_SUCCESS) {
      return 0;
    }
    if (mbsLen > scratchSize) {
      mbsLen = scratchSize;
    }
    memcpy(scratch, mbs, mbsLen);
    taosMemoryFree(mbs);
    scratch[mbsLen] = '\0';
    return taosStr2Double(scratch, NULL);
  }

  int32_t len = TMIN(bytes, scratchSize);
  memcpy(scratch, payload, len);
  scratch[len] = '\0';
  return taosStr2Double(scratch, NULL);
}

// Reads one FIELD/ELT argument as a double for the mixed numeric/string comparison mode.
static double fieldValueToDoubleForCompare(SColumnInfoData *pCol, int32_t row, int8_t type, char *scratch,
                                           void *charsetCxt) {
  char *data = colDataGetData(pCol, row);
  if (type == TSDB_DATA_TYPE_VARCHAR || type == TSDB_DATA_TYPE_NCHAR) {
    return fieldStringToDouble(varDataVal(data), varDataLen(data), type == TSDB_DATA_TYPE_NCHAR, scratch,
                               SCL_MAX_STR_PAYLOAD, charsetCxt);
  }

  double value = 0;
  GET_TYPED_DATA(value, double, type, data, typeGetTypeModFromColInfo(&pCol->info));
  return value;
}

// Compares two string arguments of possibly different character types.
static bool fieldStringsEqual(int8_t leftType, char *leftData, int8_t rightType, char *rightData,
                              void *charsetCxt) {
  char   *left = varDataVal(leftData);
  char   *right = varDataVal(rightData);
  int32_t leftLen = varDataLen(leftData);
  int32_t rightLen = varDataLen(rightData);

  if (leftType == rightType) {
    return leftLen == rightLen && memcmp(left, right, leftLen) == 0;
  }

  // Mixed VARCHAR/NCHAR comparison is carried out on NCHAR values.
  char   *conv = NULL;
  int32_t convLen = 0;
  char   *other = right;
  int32_t otherLen = rightLen;
  if (leftType == TSDB_DATA_TYPE_NCHAR) {
    if (convBetweenNcharAndVarchar(right, &conv, rightLen, &convLen, TSDB_DATA_TYPE_NCHAR, charsetCxt) !=
        TSDB_CODE_SUCCESS) {
      return false;
    }
    other = conv;
    otherLen = convLen;
    bool equal = leftLen == otherLen && memcmp(left, other, leftLen) == 0;
    taosMemoryFree(conv);
    return equal;
  }

  if (convBetweenNcharAndVarchar(left, &conv, leftLen, &convLen, TSDB_DATA_TYPE_NCHAR, charsetCxt) !=
      TSDB_CODE_SUCCESS) {
    return false;
  }
  bool equal = convLen == otherLen && memcmp(conv, other, convLen) == 0;
  taosMemoryFree(conv);
  return equal;
}

// Exact equality of two integer arguments of any signedness. A negative signed value never equals an
// unsigned one, so the comparison does not wrap around and does not go through double.
static bool fieldIntegersEqual(int8_t leftType, char *leftData, int8_t rightType, char *rightData) {
  bool     leftUnsigned = IS_UNSIGNED_NUMERIC_TYPE(leftType);
  bool     rightUnsigned = IS_UNSIGNED_NUMERIC_TYPE(rightType);
  int64_t  leftSigned = 0, rightSigned = 0;
  uint64_t leftUnsignedVal = 0, rightUnsignedVal = 0;

  if (leftUnsigned) {
    GET_TYPED_DATA(leftUnsignedVal, uint64_t, leftType, leftData, 0);
  } else {
    GET_TYPED_DATA(leftSigned, int64_t, leftType, leftData, 0);
  }
  if (rightUnsigned) {
    GET_TYPED_DATA(rightUnsignedVal, uint64_t, rightType, rightData, 0);
  } else {
    GET_TYPED_DATA(rightSigned, int64_t, rightType, rightData, 0);
  }

  if (leftUnsigned && rightUnsigned) {
    return leftUnsignedVal == rightUnsignedVal;
  }
  if (!leftUnsigned && !rightUnsigned) {
    return leftSigned == rightSigned;
  }
  int64_t  s = leftUnsigned ? rightSigned : leftSigned;
  uint64_t u = leftUnsigned ? leftUnsignedVal : rightUnsignedVal;
  return s >= 0 && (uint64_t)s == u;
}

// Builds a DECIMAL compare context for one FIELD argument. DECIMAL arguments are used in place; integer
// arguments are widened into *tmp as a scale-0 Decimal128, which is exact for every 64-bit integer.
static void fieldMakeDecimalCtx(SColumnInfoData *pCol, int32_t row, int8_t type, Decimal128 *tmp,
                                SDecimalCompareCtx *ctx) {
  char *data = colDataGetData(pCol, row);
  if (IS_DECIMAL_TYPE(type)) {
    ctx->pData = data;
    ctx->type = type;
    ctx->typeMod = typeGetTypeModFromColInfo(&pCol->info);
    return;
  }

  if (IS_UNSIGNED_NUMERIC_TYPE(type)) {
    uint64_t u = 0;
    GET_TYPED_DATA(u, uint64_t, type, data, 0);
    makeDecimal128(tmp, 0, u);
  } else {
    int64_t s = 0;
    GET_TYPED_DATA(s, int64_t, type, data, 0);
    makeDecimal128(tmp, s < 0 ? -1 : 0, (uint64_t)s);
  }
  ctx->pData = tmp;
  ctx->type = TSDB_DATA_TYPE_DECIMAL;
  ctx->typeMod = decimalCalcTypeMod(TSDB_DECIMAL_MAX_PRECISION, 0);
}

int32_t fieldFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t numOfRows = 0;
  bool    hasString = false;
  bool    hasNumeric = false;
  bool    hasDecimal = false;
  bool    hasFloat = false;
  bool    anyUnsigned = false;
  bool    anySigned = false;

  for (int32_t i = 0; i < inputNum; ++i) {
    numOfRows = TMAX(numOfRows, pInput[i].numOfRows);
    int8_t type = GET_PARAM_TYPE(&pInput[i]);
    if (IS_NULL_TYPE(type)) {
      continue;
    }
    if (type == TSDB_DATA_TYPE_VARCHAR || type == TSDB_DATA_TYPE_NCHAR) {
      hasString = true;
    } else if (IS_UNSIGNED_NUMERIC_TYPE(type)) {
      hasNumeric = true;
      anyUnsigned = true;
    } else {
      hasNumeric = true;
      anySigned = true;
      if (IS_DECIMAL_TYPE(type)) {
        hasDecimal = true;
      } else if (type == TSDB_DATA_TYPE_FLOAT || type == TSDB_DATA_TYPE_DOUBLE) {
        hasFloat = true;
      }
    }
  }

  // Comparison type aggregation follows MySQL:
  //   0: string comparison
  //   1: signed integer
  //   2: unsigned integer
  //   3: double (any string mixed with numbers, or any FLOAT/DOUBLE)
  //   4: exact DECIMAL (integers and DECIMALs only, at least one DECIMAL)
  //   5: exact integer, signed and unsigned mixed (no wrap-around, no precision loss above 2^53)
  int32_t mode = 0;
  if (hasString && hasNumeric) {
    mode = 3;
  } else if (hasString) {
    mode = 0;
  } else if (hasFloat) {
    mode = 3;
  } else if (hasDecimal) {
    mode = 4;
  } else if (anyUnsigned && anySigned) {
    mode = 5;
  } else if (anyUnsigned) {
    mode = 2;
  } else {
    mode = 1;
  }

  char *scratch = NULL;
  if (mode == 3 && hasString) {
    scratch = taosMemoryMalloc(TSDB_MAX_FIELD_LEN + 1);
    if (scratch == NULL) {
      return terrno;
    }
  }

  for (int32_t i = 0; i < numOfRows; ++i) {
    int32_t firstRow = pInput[0].numOfRows == 1 ? 0 : i;
    int64_t result = 0;

    bool firstNull = IS_NULL_TYPE(GET_PARAM_TYPE(&pInput[0])) ||
                     colDataIsNull_s(pInput[0].columnData, firstRow);
    if (!firstNull) {
      for (int32_t j = 1; j < inputNum; ++j) {
        int32_t row = pInput[j].numOfRows == 1 ? 0 : i;
        if (IS_NULL_TYPE(GET_PARAM_TYPE(&pInput[j])) || colDataIsNull_s(pInput[j].columnData, row)) {
          continue;
        }

        bool equal = false;
        if (mode == 0) {
          equal = fieldStringsEqual(GET_PARAM_TYPE(&pInput[0]), colDataGetData(pInput[0].columnData, firstRow),
                                    GET_PARAM_TYPE(&pInput[j]), colDataGetData(pInput[j].columnData, row),
                                    pInput[0].charsetCxt);
        } else if (mode == 3) {
          int8_t firstType = GET_PARAM_TYPE(&pInput[0]);
          int8_t otherType = GET_PARAM_TYPE(&pInput[j]);
          double firstVal = fieldValueToDoubleForCompare(pInput[0].columnData, firstRow, firstType, scratch,
                                                         pInput[0].charsetCxt);
          double otherVal = fieldValueToDoubleForCompare(pInput[j].columnData, row, otherType, scratch,
                                                         pInput[j].charsetCxt);
          equal = (firstVal == otherVal);
        } else if (mode == 4) {
          Decimal128         firstDec = DECIMAL128_ZERO;
          Decimal128         otherDec = DECIMAL128_ZERO;
          SDecimalCompareCtx firstCtx = {0};
          SDecimalCompareCtx otherCtx = {0};
          fieldMakeDecimalCtx(pInput[0].columnData, firstRow, GET_PARAM_TYPE(&pInput[0]), &firstDec, &firstCtx);
          fieldMakeDecimalCtx(pInput[j].columnData, row, GET_PARAM_TYPE(&pInput[j]), &otherDec, &otherCtx);
          equal = decimalCompare(OP_TYPE_EQUAL, &firstCtx, &otherCtx);
        } else if (mode == 5) {
          equal = fieldIntegersEqual(GET_PARAM_TYPE(&pInput[0]), colDataGetData(pInput[0].columnData, firstRow),
                                     GET_PARAM_TYPE(&pInput[j]), colDataGetData(pInput[j].columnData, row));
        } else {
          char *firstData = colDataGetData(pInput[0].columnData, firstRow);
          char *otherData = colDataGetData(pInput[j].columnData, row);
          if (mode == 1) {
            int64_t firstVal = 0;
            int64_t otherVal = 0;
            GET_TYPED_DATA(firstVal, int64_t, GET_PARAM_TYPE(&pInput[0]), firstData,
                           typeGetTypeModFromColInfo(&pInput[0].columnData->info));
            GET_TYPED_DATA(otherVal, int64_t, GET_PARAM_TYPE(&pInput[j]), otherData,
                           typeGetTypeModFromColInfo(&pInput[j].columnData->info));
            equal = (firstVal == otherVal);
          } else {
            uint64_t firstVal = 0;
            uint64_t otherVal = 0;
            GET_TYPED_DATA(firstVal, uint64_t, GET_PARAM_TYPE(&pInput[0]), firstData,
                           typeGetTypeModFromColInfo(&pInput[0].columnData->info));
            GET_TYPED_DATA(otherVal, uint64_t, GET_PARAM_TYPE(&pInput[j]), otherData,
                           typeGetTypeModFromColInfo(&pInput[j].columnData->info));
            equal = (firstVal == otherVal);
          }
        }

        if (equal) {
          result = j;
          break;
        }
      }
    }

    colDataSetInt64(pOutput->columnData, i, &result);
  }

  pOutput->numOfRows = numOfRows;
_return:
  taosMemoryFree(scratch);
  return code;
}

int32_t eltFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t numOfRows = 0;
  for (int32_t i = 0; i < inputNum; ++i) {
    numOfRows = TMAX(numOfRows, pInput[i].numOfRows);
  }

  bool    isNchar = GET_PARAM_TYPE(&pOutput[0]) == TSDB_DATA_TYPE_NCHAR;
  int32_t numOfStrings = inputNum - 1;
  char   *outputBuf = NULL;
  if (numOfRows > 0) {
    outputBuf = taosMemoryMalloc(TSDB_MAX_FIELD_LEN);
    if (outputBuf == NULL) {
      return terrno;
    }
  }

  for (int32_t i = 0; i < numOfRows; ++i) {
    int32_t idxRow = pInput[0].numOfRows == 1 ? 0 : i;
    if (IS_NULL_TYPE(GET_PARAM_TYPE(&pInput[0])) || colDataIsNull_s(pInput[0].columnData, idxRow)) {
      colDataSetNULL(pOutput->columnData, i);
      continue;
    }

    int64_t idx = 0;
    strGetParamInt(pInput[0].columnData, idxRow, GET_PARAM_TYPE(&pInput[0]), &idx);
    if (idx < 1 || idx > numOfStrings) {
      colDataSetNULL(pOutput->columnData, i);
      continue;
    }

    int32_t pick = (int32_t)idx;
    int32_t row = pInput[pick].numOfRows == 1 ? 0 : i;
    if (IS_NULL_TYPE(GET_PARAM_TYPE(&pInput[pick])) || colDataIsNull_s(pInput[pick].columnData, row)) {
      colDataSetNULL(pOutput->columnData, i);
      continue;
    }

    char   *data = colDataGetData(pInput[pick].columnData, row);
    char   *payload = varDataVal(data);
    int32_t bytes = varDataLen(data);
    char   *conv = NULL;
    if (GET_PARAM_TYPE(&pInput[pick]) != GET_PARAM_TYPE(&pOutput[0])) {
      SCL_ERR_JRET(convBetweenNcharAndVarchar(payload, &conv, bytes, &bytes, GET_PARAM_TYPE(&pOutput[0]),
                                              pInput[pick].charsetCxt));
      payload = conv;
    }

    if (bytes > SCL_MAX_STR_PAYLOAD) {
      taosMemoryFree(conv);
      code = TSDB_CODE_FUNC_INVALID_RES_LENGTH;
      goto _return;
    }
    varDataSetLen(outputBuf, (VarDataLenT)bytes);
    memcpy(varDataVal(outputBuf), payload, bytes);
    taosMemoryFree(conv);
    SCL_ERR_JRET(colDataSetVal(pOutput->columnData, i, outputBuf, false));
  }

  pOutput->numOfRows = numOfRows;
_return:
  taosMemoryFree(outputBuf);
  return code;
}

/** Conversion functions **/
// Decode a JSON cell into the scalar type stored inside it so CAST can reuse the
// regular type conversion paths. Values produced by the JSON `->` operator carry
// a one-byte inner type followed by the encoded payload; a JSON tag/object keeps
// the STag blob layout. JSON null maps to SQL NULL; non-empty JSON objects have
// no scalar representation and are rejected.
static int32_t castDecodeJsonInput(const char *data, int16_t *pType, const char **ppData, bool *pIsNull) {
  if (NULL == data) {
    return TSDB_CODE_SCALAR_CONVERT_ERROR;
  }

  switch ((uint8_t)*data) {
    case TSDB_DATA_TYPE_NULL:
      *pIsNull = true;
      return TSDB_CODE_SUCCESS;
    case TSDB_DATA_TYPE_BOOL:
    case TSDB_DATA_TYPE_DOUBLE:
    case TSDB_DATA_TYPE_NCHAR:
      *pType = (int16_t)(uint8_t)*data;
      *ppData = data + CHAR_BYTES;
      return TSDB_CODE_SUCCESS;
    default:
      break;
  }

  if (tTagIsJson(data)) {
    if (tTagIsJsonNull((void *)data)) {
      *pIsNull = true;
      return TSDB_CODE_SUCCESS;
    }
    sclError("cast failed: JSON object cannot be cast to a scalar type");
    return TSDB_CODE_QRY_JSON_NOT_SUPPORT_ERROR;
  }

  sclError("cast failed: invalid JSON inner type:%d", (int32_t)(uint8_t)*data);
  return TSDB_CODE_QRY_JSON_NOT_SUPPORT_ERROR;
}

#define CAST_FIXED_SRC_TYPES(X) \
  X(TSDB_DATA_TYPE_BOOL, bool) \
  X(TSDB_DATA_TYPE_TINYINT, int8_t) \
  X(TSDB_DATA_TYPE_UTINYINT, uint8_t) \
  X(TSDB_DATA_TYPE_SMALLINT, int16_t) \
  X(TSDB_DATA_TYPE_USMALLINT, uint16_t) \
  X(TSDB_DATA_TYPE_INT, int32_t) \
  X(TSDB_DATA_TYPE_UINT, uint32_t) \
  X(TSDB_DATA_TYPE_BIGINT, int64_t) \
  X(TSDB_DATA_TYPE_UBIGINT, uint64_t) \
  X(TSDB_DATA_TYPE_TIMESTAMP, int64_t) \
  X(TSDB_DATA_TYPE_FLOAT, float) \
  X(TSDB_DATA_TYPE_DOUBLE, double)

#define CAST_FIXED_DST_TYPES(X, SRC_C) \
  X(TSDB_DATA_TYPE_BOOL, bool, SRC_C) \
  X(TSDB_DATA_TYPE_TINYINT, int8_t, SRC_C) \
  X(TSDB_DATA_TYPE_UTINYINT, uint8_t, SRC_C) \
  X(TSDB_DATA_TYPE_SMALLINT, int16_t, SRC_C) \
  X(TSDB_DATA_TYPE_USMALLINT, uint16_t, SRC_C) \
  X(TSDB_DATA_TYPE_INT, int32_t, SRC_C) \
  X(TSDB_DATA_TYPE_UINT, uint32_t, SRC_C) \
  X(TSDB_DATA_TYPE_BIGINT, int64_t, SRC_C) \
  X(TSDB_DATA_TYPE_UBIGINT, uint64_t, SRC_C) \
  X(TSDB_DATA_TYPE_TIMESTAMP, int64_t, SRC_C) \
  X(TSDB_DATA_TYPE_FLOAT, float, SRC_C) \
  X(TSDB_DATA_TYPE_DOUBLE, double, SRC_C)

#define CAST_FIXED_OUT(DST_ENUM, DST_C, SRC_C) \
  case DST_ENUM: { \
    if ((int32_t)sizeof(DST_C) != out->info.bytes) break; \
    const SRC_C* src = (const SRC_C*)in->pData; \
    DST_C*       dst = (DST_C*)out->pData; \
    if (!inNull) { \
      for (int32_t i = 0; i < rows; ++i) { \
        dst[i] = (DST_C)src[i]; \
      } \
    } else { \
      for (int32_t i = 0; i < rows; ++i) { \
        if (BMIsNull(inBm, i)) { \
          BMCharPos(outBm, i) |= (uint8_t)(1u << (7u - BitPos(i))); \
          memset((char*)out->pData + out->info.bytes * i, 0, out->info.bytes); \
          out->hasNull = true; \
        } else { \
          dst[i] = (DST_C)src[i]; \
        } \
      } \
    } \
    handled = true; \
  } break;

#define CAST_FIXED_SRC_CASE(SRC_ENUM, SRC_C) \
  case SRC_ENUM: { \
    if ((int32_t)sizeof(SRC_C) != in->info.bytes) break; \
    switch (outType) { \
      CAST_FIXED_DST_TYPES(CAST_FIXED_OUT, SRC_C) \
      default: break; \
    } \
  } break;

static bool castFixedNumericFast(SScalarParam *pInput, SScalarParam *pOutput, int16_t inType,
                                 int16_t outType) {
  const SColumnInfoData *in = pInput[0].columnData;
  SColumnInfoData       *out = pOutput->columnData;
  int32_t                rows = pInput[0].numOfRows;
  if (in == NULL || out == NULL || in->pData == NULL || out->pData == NULL || out->nullbitmap == NULL) {
    return false;
  }
  if (rows <= 0) {
    return rows == 0;
  }
  bool                   inNull = in->hasNull && in->nullbitmap != NULL;
  const unsigned char   *inBm = (const unsigned char*)in->nullbitmap;
  unsigned char         *outBm = (unsigned char*)out->nullbitmap;
  memset(outBm, 0, BitmapLen(rows));

  bool handled = false;
  switch (inType) {
    CAST_FIXED_SRC_TYPES(CAST_FIXED_SRC_CASE)
    default: break;
  }
  if (!handled) {
    return false;
  }
  pOutput->numOfRows = rows;
  return true;
}

#undef CAST_FIXED_SRC_CASE
#undef CAST_FIXED_OUT
#undef CAST_FIXED_DST_TYPES
#undef CAST_FIXED_SRC_TYPES

int32_t castFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  int16_t colInputType = GET_PARAM_TYPE(&pInput[0]);
  int32_t inputLen = GET_PARAM_BYTES(&pInput[0]);
  int16_t outputType = GET_PARAM_TYPE(&pOutput[0]);
  int64_t outputLen = GET_PARAM_BYTES(&pOutput[0]);

  if (castFixedNumericFast(pInput, pOutput, colInputType, outputType)) {
    return TSDB_CODE_SUCCESS;
  }

  int32_t code = TSDB_CODE_SUCCESS;
  char   *convBuf = taosMemoryMalloc(inputLen);
  int32_t convBufLen = inputLen;
  int32_t bufSize = TSDB_MAX_FIELD_LEN + 1;
  int32_t allocLen = outputLen + TSDB_NCHAR_SIZE;
  if (IS_STR_DATA_BLOB(outputType)) {
    // TSDB_MAX_BLOB_LEN already includes BLOBSTR_HEADER_SIZE, so it is the full capacity.
    allocLen = TSDB_MAX_BLOB_LEN;
  }
  char   *output = taosMemoryCalloc(1, allocLen);
  char   *buf = taosMemoryMalloc(bufSize);
  if (convBuf == NULL || output == NULL || buf == NULL) {
    code = terrno;
    goto _end;
  }

  for (int32_t i = 0; i < pInput[0].numOfRows; ++i) {
    if (colDataIsNull_s(pInput[0].columnData, i)) {
      colDataSetNULL(pOutput->columnData, i);
      continue;
    }

    char   *input = colDataGetData(pInput[0].columnData, i);
    int16_t inputType = colInputType;
    if (TSDB_DATA_TYPE_JSON == inputType) {
      bool        isNull = false;
      int16_t     innerType = TSDB_DATA_TYPE_NULL;
      const char *innerData = NULL;
      code = castDecodeJsonInput(input, &innerType, &innerData, &isNull);
      if (TSDB_CODE_SUCCESS != code) {
        goto _end;
      }
      if (isNull) {
        colDataSetNULL(pOutput->columnData, i);
        continue;
      }
      inputType = innerType;
      input = (char *)innerData;
    }

    // The conversion buffer is sized by the declared column width; a virtual table column
    // may carry a value wider than declared (full source value by design) -- grow it per
    // row; taosUcs4ToMbs plus the NUL terminator needs varDataLen + 1 bytes.
    if (inputType == TSDB_DATA_TYPE_NCHAR && convBufLen < varDataLen(input) + 1) {
      convBufLen = varDataLen(input) + 1;
      char *tmp = taosMemoryRealloc(convBuf, convBufLen);
      if (tmp == NULL) {
        code = terrno;
        goto _end;
      }
      convBuf = tmp;
    }

    switch (outputType) {
      case TSDB_DATA_TYPE_TINYINT: {
        if (inputType == TSDB_DATA_TYPE_BINARY) {
          // The parse buffer is a fixed TSDB_MAX_FIELD_LEN block; a virtual table column
          // may carry a value wider than declared -- reject instead of overrunning it
          // (same guard as the BLOB branch below).
          if ((int32_t)varDataLen(input) >= bufSize) {
            code = TSDB_CODE_SCALAR_CONVERT_ERROR;
            goto _end;
          }
          (void)memcpy(buf, varDataVal(input), varDataLen(input));
          buf[varDataLen(input)] = 0;
          *(int8_t *)output = taosStr2Int8(buf, NULL, 10);
        } else if (IS_STR_DATA_BLOB(inputType)) {
          BlobDataLenT bLen = blobDataLen(input);

          /* A BLOB can be far larger than buf; only a leading part of it could be parsed as a
             number, and a value that does not fit must be rejected, not truncated. */
          if (bLen >= (BlobDataLenT)bufSize) {
            code = TSDB_CODE_SCALAR_CONVERT_ERROR;
            goto _end;
          }
          (void)memcpy(buf, blobDataVal(input), bLen);
          buf[bLen] = 0;
          *(int8_t *)output = taosStr2Int8(buf, NULL, 10);
        } else if (inputType == TSDB_DATA_TYPE_NCHAR) {
          int32_t len = taosUcs4ToMbs((TdUcs4 *)varDataVal(input), varDataLen(input), convBuf, pInput->charsetCxt);
          if (len < 0) {
            code = TSDB_CODE_SCALAR_CONVERT_NCHAR_ERROR;
            goto _end;
          }

          convBuf[len] = 0;
          *(int8_t *)output = taosStr2Int8(convBuf, NULL, 10);
        } else {
          GET_TYPED_DATA(*(int8_t *)output, int8_t, inputType, input,
                         typeGetTypeModFromColInfo(&pInput[0].columnData->info));
        }
        break;
      }
      case TSDB_DATA_TYPE_SMALLINT: {
        if (inputType == TSDB_DATA_TYPE_BINARY) {
          // The parse buffer is a fixed TSDB_MAX_FIELD_LEN block; a virtual table column
          // may carry a value wider than declared -- reject instead of overrunning it
          // (same guard as the BLOB branch below).
          if ((int32_t)varDataLen(input) >= bufSize) {
            code = TSDB_CODE_SCALAR_CONVERT_ERROR;
            goto _end;
          }
          (void)memcpy(buf, varDataVal(input), varDataLen(input));
          buf[varDataLen(input)] = 0;
          *(int16_t *)output = taosStr2Int16(buf, NULL, 10);
        } else if (IS_STR_DATA_BLOB(inputType)) {
          BlobDataLenT bLen = blobDataLen(input);
          if (bLen >= (BlobDataLenT)bufSize) {
            code = TSDB_CODE_SCALAR_CONVERT_ERROR;
            goto _end;
          }
          (void)memcpy(buf, blobDataVal(input), bLen);
          buf[bLen] = 0;
          *(int16_t *)output = taosStr2Int16(buf, NULL, 10);
        } else if (inputType == TSDB_DATA_TYPE_NCHAR) {
          int32_t len = taosUcs4ToMbs((TdUcs4 *)varDataVal(input), varDataLen(input), convBuf, pInput->charsetCxt);
          if (len < 0) {
            code = TSDB_CODE_SCALAR_CONVERT_NCHAR_ERROR;
            goto _end;
          }
          convBuf[len] = 0;
          *(int16_t *)output = taosStr2Int16(convBuf, NULL, 10);
        } else {
          GET_TYPED_DATA(*(int16_t *)output, int16_t, inputType, input,
                         typeGetTypeModFromColInfo(&pInput[0].columnData->info));
        }
        break;
      }
      case TSDB_DATA_TYPE_INT: {
        if (inputType == TSDB_DATA_TYPE_BINARY) {
          // The parse buffer is a fixed TSDB_MAX_FIELD_LEN block; a virtual table column
          // may carry a value wider than declared -- reject instead of overrunning it
          // (same guard as the BLOB branch below).
          if ((int32_t)varDataLen(input) >= bufSize) {
            code = TSDB_CODE_SCALAR_CONVERT_ERROR;
            goto _end;
          }
          (void)memcpy(buf, varDataVal(input), varDataLen(input));
          buf[varDataLen(input)] = 0;
          *(int32_t *)output = taosStr2Int32(buf, NULL, 10);
        } else if (IS_STR_DATA_BLOB(inputType)) {
          BlobDataLenT bLen = blobDataLen(input);
          if (bLen >= (BlobDataLenT)bufSize) {
            code = TSDB_CODE_SCALAR_CONVERT_ERROR;
            goto _end;
          }
          (void)memcpy(buf, blobDataVal(input), bLen);
          buf[bLen] = 0;
          *(int32_t *)output = taosStr2Int32(buf, NULL, 10);
        } else if (inputType == TSDB_DATA_TYPE_NCHAR) {
          int32_t len = taosUcs4ToMbs((TdUcs4 *)varDataVal(input), varDataLen(input), convBuf, pInput->charsetCxt);
          if (len < 0) {
            code = TSDB_CODE_SCALAR_CONVERT_NCHAR_ERROR;
            goto _end;
          }

          convBuf[len] = 0;
          *(int32_t *)output = taosStr2Int32(convBuf, NULL, 10);
        } else {
          GET_TYPED_DATA(*(int32_t *)output, int32_t, inputType, input,
                         typeGetTypeModFromColInfo(&pInput[0].columnData->info));
        }
        break;
      }
      case TSDB_DATA_TYPE_BIGINT: {
        if (inputType == TSDB_DATA_TYPE_BINARY) {
          // The parse buffer is a fixed TSDB_MAX_FIELD_LEN block; a virtual table column
          // may carry a value wider than declared -- reject instead of overrunning it
          // (same guard as the BLOB branch below).
          if ((int32_t)varDataLen(input) >= bufSize) {
            code = TSDB_CODE_SCALAR_CONVERT_ERROR;
            goto _end;
          }
          (void)memcpy(buf, varDataVal(input), varDataLen(input));
          buf[varDataLen(input)] = 0;
          *(int64_t *)output = taosStr2Int64(buf, NULL, 10);
        } else if (IS_STR_DATA_BLOB(inputType)) {
          BlobDataLenT bLen = blobDataLen(input);
          if (bLen >= (BlobDataLenT)bufSize) {
            code = TSDB_CODE_SCALAR_CONVERT_ERROR;
            goto _end;
          }
          (void)memcpy(buf, blobDataVal(input), bLen);
          buf[bLen] = 0;
          *(int64_t *)output = taosStr2Int64(buf, NULL, 10);
        } else if (inputType == TSDB_DATA_TYPE_NCHAR) {
          int32_t len = taosUcs4ToMbs((TdUcs4 *)varDataVal(input), varDataLen(input), convBuf, pInput->charsetCxt);
          if (len < 0) {
            code = TSDB_CODE_SCALAR_CONVERT_NCHAR_ERROR;
            goto _end;
          }
          convBuf[len] = 0;
          *(int64_t *)output = taosStr2Int64(convBuf, NULL, 10);
        } else {
          GET_TYPED_DATA(*(int64_t *)output, int64_t, inputType, input,
                         typeGetTypeModFromColInfo(&pInput[0].columnData->info));
        }
        break;
      }
      case TSDB_DATA_TYPE_UTINYINT: {
        if (inputType == TSDB_DATA_TYPE_BINARY) {
          // The parse buffer is a fixed TSDB_MAX_FIELD_LEN block; a virtual table column
          // may carry a value wider than declared -- reject instead of overrunning it
          // (same guard as the BLOB branch below).
          if ((int32_t)varDataLen(input) >= bufSize) {
            code = TSDB_CODE_SCALAR_CONVERT_ERROR;
            goto _end;
          }
          (void)memcpy(buf, varDataVal(input), varDataLen(input));
          buf[varDataLen(input)] = 0;
          *(uint8_t *)output = taosStr2UInt8(buf, NULL, 10);
        } else if (IS_STR_DATA_BLOB(inputType)) {
          BlobDataLenT bLen = blobDataLen(input);
          if (bLen >= (BlobDataLenT)bufSize) {
            code = TSDB_CODE_SCALAR_CONVERT_ERROR;
            goto _end;
          }
          (void)memcpy(buf, blobDataVal(input), bLen);
          buf[bLen] = 0;
          *(uint8_t *)output = taosStr2UInt8(buf, NULL, 10);
        } else if (inputType == TSDB_DATA_TYPE_NCHAR) {
          int32_t len = taosUcs4ToMbs((TdUcs4 *)varDataVal(input), varDataLen(input), convBuf, pInput->charsetCxt);
          if (len < 0) {
            code = TSDB_CODE_SCALAR_CONVERT_NCHAR_ERROR;
            goto _end;
          }
          convBuf[len] = 0;
          *(uint8_t *)output = taosStr2UInt8(convBuf, NULL, 10);
        } else {
          GET_TYPED_DATA(*(uint8_t *)output, uint8_t, inputType, input,
                         typeGetTypeModFromColInfo(&pInput[0].columnData->info));
        }
        break;
      }
      case TSDB_DATA_TYPE_USMALLINT: {
        if (inputType == TSDB_DATA_TYPE_BINARY) {
          // The parse buffer is a fixed TSDB_MAX_FIELD_LEN block; a virtual table column
          // may carry a value wider than declared -- reject instead of overrunning it
          // (same guard as the BLOB branch below).
          if ((int32_t)varDataLen(input) >= bufSize) {
            code = TSDB_CODE_SCALAR_CONVERT_ERROR;
            goto _end;
          }
          (void)memcpy(buf, varDataVal(input), varDataLen(input));
          buf[varDataLen(input)] = 0;
          *(uint16_t *)output = taosStr2UInt16(buf, NULL, 10);
        } else if (IS_STR_DATA_BLOB(inputType)) {
          BlobDataLenT bLen = blobDataLen(input);
          if (bLen >= (BlobDataLenT)bufSize) {
            code = TSDB_CODE_SCALAR_CONVERT_ERROR;
            goto _end;
          }
          (void)memcpy(buf, blobDataVal(input), bLen);
          buf[bLen] = 0;
          *(uint16_t *)output = taosStr2UInt16(buf, NULL, 10);
        } else if (inputType == TSDB_DATA_TYPE_NCHAR) {
          int32_t len = taosUcs4ToMbs((TdUcs4 *)varDataVal(input), varDataLen(input), convBuf, pInput->charsetCxt);
          if (len < 0) {
            code = TSDB_CODE_SCALAR_CONVERT_NCHAR_ERROR;
            goto _end;
          }
          convBuf[len] = 0;
          *(uint16_t *)output = taosStr2UInt16(convBuf, NULL, 10);
        } else {
          GET_TYPED_DATA(*(uint16_t *)output, uint16_t, inputType, input,
                         typeGetTypeModFromColInfo(&pInput[0].columnData->info));
        }
        break;
      }
      case TSDB_DATA_TYPE_UINT: {
        if (inputType == TSDB_DATA_TYPE_BINARY) {
          // The parse buffer is a fixed TSDB_MAX_FIELD_LEN block; a virtual table column
          // may carry a value wider than declared -- reject instead of overrunning it
          // (same guard as the BLOB branch below).
          if ((int32_t)varDataLen(input) >= bufSize) {
            code = TSDB_CODE_SCALAR_CONVERT_ERROR;
            goto _end;
          }
          (void)memcpy(buf, varDataVal(input), varDataLen(input));
          buf[varDataLen(input)] = 0;
          *(uint32_t *)output = taosStr2UInt32(buf, NULL, 10);
        } else if (IS_STR_DATA_BLOB(inputType)) {
          BlobDataLenT bLen = blobDataLen(input);
          if (bLen >= (BlobDataLenT)bufSize) {
            code = TSDB_CODE_SCALAR_CONVERT_ERROR;
            goto _end;
          }
          (void)memcpy(buf, blobDataVal(input), bLen);
          buf[bLen] = 0;
          *(uint32_t *)output = taosStr2UInt32(buf, NULL, 10);
        } else if (inputType == TSDB_DATA_TYPE_NCHAR) {
          int32_t len = taosUcs4ToMbs((TdUcs4 *)varDataVal(input), varDataLen(input), convBuf, pInput->charsetCxt);
          if (len < 0) {
            code = TSDB_CODE_SCALAR_CONVERT_NCHAR_ERROR;
            goto _end;
          }
          convBuf[len] = 0;
          *(uint32_t *)output = taosStr2UInt32(convBuf, NULL, 10);
        } else {
          GET_TYPED_DATA(*(uint32_t *)output, uint32_t, inputType, input,
                         typeGetTypeModFromColInfo(&pInput[0].columnData->info));
        }
        break;
      }
      case TSDB_DATA_TYPE_UBIGINT: {
        if (inputType == TSDB_DATA_TYPE_BINARY) {
          // The parse buffer is a fixed TSDB_MAX_FIELD_LEN block; a virtual table column
          // may carry a value wider than declared -- reject instead of overrunning it
          // (same guard as the BLOB branch below).
          if ((int32_t)varDataLen(input) >= bufSize) {
            code = TSDB_CODE_SCALAR_CONVERT_ERROR;
            goto _end;
          }
          (void)memcpy(buf, varDataVal(input), varDataLen(input));
          buf[varDataLen(input)] = 0;
          *(uint64_t *)output = taosStr2UInt64(buf, NULL, 10);
        } else if (IS_STR_DATA_BLOB(inputType)) {
          BlobDataLenT bLen = blobDataLen(input);
          if (bLen >= (BlobDataLenT)bufSize) {
            code = TSDB_CODE_SCALAR_CONVERT_ERROR;
            goto _end;
          }
          (void)memcpy(buf, blobDataVal(input), bLen);
          buf[bLen] = 0;
          *(uint64_t *)output = taosStr2UInt64(buf, NULL, 10);
        } else if (inputType == TSDB_DATA_TYPE_NCHAR) {
          int32_t len = taosUcs4ToMbs((TdUcs4 *)varDataVal(input), varDataLen(input), convBuf, pInput->charsetCxt);
          if (len < 0) {
            code = TSDB_CODE_SCALAR_CONVERT_NCHAR_ERROR;
            goto _end;
          }

          convBuf[len] = 0;
          *(uint64_t *)output = taosStr2UInt64(convBuf, NULL, 10);
        } else {
          GET_TYPED_DATA(*(uint64_t *)output, uint64_t, inputType, input,
                         typeGetTypeModFromColInfo(&pInput[0].columnData->info));
        }
        break;
      }
      case TSDB_DATA_TYPE_FLOAT: {
        if (inputType == TSDB_DATA_TYPE_BINARY) {
          // The parse buffer is a fixed TSDB_MAX_FIELD_LEN block; a virtual table column
          // may carry a value wider than declared -- reject instead of overrunning it
          // (same guard as the BLOB branch below).
          if ((int32_t)varDataLen(input) >= bufSize) {
            code = TSDB_CODE_SCALAR_CONVERT_ERROR;
            goto _end;
          }
          (void)memcpy(buf, varDataVal(input), varDataLen(input));
          buf[varDataLen(input)] = 0;
          *(float *)output = taosStr2Float(buf, NULL);
        } else if (IS_STR_DATA_BLOB(inputType)) {
          BlobDataLenT bLen = blobDataLen(input);
          if (bLen >= (BlobDataLenT)bufSize) {
            code = TSDB_CODE_SCALAR_CONVERT_ERROR;
            goto _end;
          }
          (void)memcpy(buf, blobDataVal(input), bLen);
          buf[bLen] = 0;
          *(float *)output = taosStr2Float(buf, NULL);
        } else if (inputType == TSDB_DATA_TYPE_NCHAR) {
          int32_t len = taosUcs4ToMbs((TdUcs4 *)varDataVal(input), varDataLen(input), convBuf, pInput->charsetCxt);
          if (len < 0) {
            code = TSDB_CODE_SCALAR_CONVERT_NCHAR_ERROR;
            goto _end;
          }
          convBuf[len] = 0;
          *(float *)output = taosStr2Float(convBuf, NULL);
        } else {
          GET_TYPED_DATA(*(float *)output, float, inputType, input,
                         typeGetTypeModFromColInfo(&pInput[0].columnData->info));
        }
        break;
      }
      case TSDB_DATA_TYPE_DOUBLE: {
        if (inputType == TSDB_DATA_TYPE_BINARY) {
          // The parse buffer is a fixed TSDB_MAX_FIELD_LEN block; a virtual table column
          // may carry a value wider than declared -- reject instead of overrunning it
          // (same guard as the BLOB branch below).
          if ((int32_t)varDataLen(input) >= bufSize) {
            code = TSDB_CODE_SCALAR_CONVERT_ERROR;
            goto _end;
          }
          (void)memcpy(buf, varDataVal(input), varDataLen(input));
          buf[varDataLen(input)] = 0;
          *(double *)output = taosStr2Double(buf, NULL);
        } else if (IS_STR_DATA_BLOB(inputType)) {
          BlobDataLenT bLen = blobDataLen(input);
          if (bLen >= (BlobDataLenT)bufSize) {
            code = TSDB_CODE_SCALAR_CONVERT_ERROR;
            goto _end;
          }
          (void)memcpy(buf, blobDataVal(input), bLen);
          buf[bLen] = 0;
          *(double *)output = taosStr2Double(buf, NULL);
        } else if (inputType == TSDB_DATA_TYPE_NCHAR) {
          int32_t len = taosUcs4ToMbs((TdUcs4 *)varDataVal(input), varDataLen(input), convBuf, pInput->charsetCxt);
          if (len < 0) {
            code = TSDB_CODE_SCALAR_CONVERT_NCHAR_ERROR;
            goto _end;
          }
          convBuf[len] = 0;
          *(double *)output = taosStr2Double(convBuf, NULL);
        } else {
          GET_TYPED_DATA(*(double *)output, double, inputType, input,
                         typeGetTypeModFromColInfo(&pInput[0].columnData->info));
        }
        break;
      }
      case TSDB_DATA_TYPE_BOOL: {
        if (inputType == TSDB_DATA_TYPE_BINARY) {
          // The parse buffer is a fixed TSDB_MAX_FIELD_LEN block; a virtual table column
          // may carry a value wider than declared -- reject instead of overrunning it
          // (same guard as the BLOB branch below).
          if ((int32_t)varDataLen(input) >= bufSize) {
            code = TSDB_CODE_SCALAR_CONVERT_ERROR;
            goto _end;
          }
          (void)memcpy(buf, varDataVal(input), varDataLen(input));
          buf[varDataLen(input)] = 0;
          *(bool *)output = taosStr2Int8(buf, NULL, 10);
        } else if (IS_STR_DATA_BLOB(inputType)) {
          BlobDataLenT bLen = blobDataLen(input);
          if (bLen >= (BlobDataLenT)bufSize) {
            code = TSDB_CODE_SCALAR_CONVERT_ERROR;
            goto _end;
          }
          (void)memcpy(buf, blobDataVal(input), bLen);
          buf[bLen] = 0;
          *(bool *)output = taosStr2Int8(buf, NULL, 10);
        } else if (inputType == TSDB_DATA_TYPE_NCHAR) {
          int32_t len = taosUcs4ToMbs((TdUcs4 *)varDataVal(input), varDataLen(input), convBuf, pInput->charsetCxt);
          if (len < 0) {
            code = TSDB_CODE_SCALAR_CONVERT_NCHAR_ERROR;
            goto _end;
          }
          convBuf[len] = 0;
          *(bool *)output = taosStr2Int8(convBuf, NULL, 10);
        } else {
          GET_TYPED_DATA(*(bool *)output, bool, inputType, input,
                         typeGetTypeModFromColInfo(&pInput[0].columnData->info));
        }
        break;
      }
      case TSDB_DATA_TYPE_TIMESTAMP: {
        int64_t timeVal;
        if (inputType == TSDB_DATA_TYPE_BINARY || inputType == TSDB_DATA_TYPE_NCHAR ||
            IS_STR_DATA_BLOB(inputType)) {
          int64_t timePrec;
          GET_TYPED_DATA(timePrec, int64_t, GET_PARAM_TYPE(&pInput[1]), pInput[1].columnData->pData,
                         typeGetTypeModFromColInfo(&pInput[1].columnData->info));
          int32_t ret = convertStringToTimestamp(inputType, input, timePrec, &timeVal, pInput->tz, pInput->charsetCxt);
          if (ret != TSDB_CODE_SUCCESS) {
            *(int64_t *)output = 0;
          } else {
            *(int64_t *)output = timeVal;
          }
        } else {
          GET_TYPED_DATA(*(int64_t *)output, int64_t, inputType, input,
                         typeGetTypeModFromColInfo(&pInput[0].columnData->info));
        }
        break;
      }
      case TSDB_DATA_TYPE_BINARY:
      case TSDB_DATA_TYPE_GEOMETRY: {
        if (inputType == TSDB_DATA_TYPE_BOOL) {
          // NOTE: snprintf will append '\0' at the end of string
          int32_t len = snprintf(varDataVal(output), outputLen + TSDB_NCHAR_SIZE - VARSTR_HEADER_SIZE, "%.*s",
                                 (int32_t)(outputLen - VARSTR_HEADER_SIZE), *(int8_t *)input ? "true" : "false");
          varDataSetLen(output, len);
        } else if (inputType == TSDB_DATA_TYPE_BINARY) {
          int32_t len = TMIN(varDataLen(input), outputLen - VARSTR_HEADER_SIZE);
          (void)memcpy(varDataVal(output), varDataVal(input), len);
          varDataSetLen(output, len);
        } else if (IS_STR_DATA_BLOB(inputType)) {
          BlobDataLenT bLen = blobDataLen(input);
          int32_t copyLen = TMIN((int32_t)bLen, (int32_t)(outputLen - VARSTR_HEADER_SIZE));
          if (copyLen < 0) copyLen = 0;
          (void)memcpy(varDataVal(output), blobDataVal(input), copyLen);
          varDataSetLen(output, copyLen);
        } else if (inputType == TSDB_DATA_TYPE_NCHAR) {
          int32_t len = taosUcs4ToMbs((TdUcs4 *)varDataVal(input), varDataLen(input), convBuf, pInput->charsetCxt);
          if (len < 0) {
            code = TSDB_CODE_SCALAR_CONVERT_NCHAR_ERROR;
            goto _end;
          }
          len = TMIN(len, outputLen - VARSTR_HEADER_SIZE);
          (void)memcpy(varDataVal(output), convBuf, len);
          varDataSetLen(output, len);
        } else {
          // outputSize reserves one byte for the NUL terminator added below; the truncated
          // value still fills the full target width.
          int32_t outputSize =
              (outputLen - VARSTR_HEADER_SIZE) < bufSize ? (outputLen - VARSTR_HEADER_SIZE + 1) : bufSize;
          if (outputSize < 1) {
            outputSize = 1;
          }
          if (IS_DECIMAL_TYPE(inputType)) {
            if (outputType == TSDB_DATA_TYPE_GEOMETRY) return TSDB_CODE_FUNC_FUNTION_PARA_TYPE;
            uint8_t inputPrec = GET_PARAM_PRECISON(&pInput[0]), inputScale = GET_PARAM_SCALE(&pInput[0]);
            code = decimalToStr(input, inputType, inputPrec, inputScale, buf, outputSize);
            if (code != 0) goto _end;
            // decimalToStr copies the truncated prefix without a terminator when the value
            // does not fit; terminate it here before the strlen below reads the buffer.
            buf[outputSize - 1] = 0;
          } else {
            NUM_TO_STRING(inputType, input, outputSize, buf);
          }
          int32_t len = (int32_t)strlen(buf);
          len = (outputLen - VARSTR_HEADER_SIZE) > len ? len : (outputLen - VARSTR_HEADER_SIZE);
          (void)memcpy(varDataVal(output), buf, len);
          varDataSetLen(output, len);
        }
        break;
      }
      case TSDB_DATA_TYPE_VARBINARY: {
        if (inputType == TSDB_DATA_TYPE_BINARY) {
          int32_t len = TMIN(varDataLen(input), outputLen - VARSTR_HEADER_SIZE);
          (void)memcpy(varDataVal(output), varDataVal(input), len);
          varDataSetLen(output, len);
        } else if (IS_STR_DATA_BLOB(inputType)) {
          BlobDataLenT bLen = blobDataLen(input);
          int32_t len = TMIN((int32_t)bLen, (int32_t)(outputLen - VARSTR_HEADER_SIZE));
          if (len < 0) len = 0;
          (void)memcpy(varDataVal(output), blobDataVal(input), len);
          varDataSetLen(output, len);
        } else {
          code = TSDB_CODE_FUNC_FUNTION_PARA_TYPE;
          goto _end;
        }
        break;
      }
      case TSDB_DATA_TYPE_NCHAR: {
        int32_t outputCharLen = (outputLen - VARSTR_HEADER_SIZE) / TSDB_NCHAR_SIZE;
        int32_t len;
        if (inputType == TSDB_DATA_TYPE_BOOL) {
          char tmp[8] = {0};
          len = snprintf(tmp, sizeof(tmp), "%.*s", outputCharLen, *(int8_t *)input ? "true" : "false");
          bool ret = taosMbsToUcs4(tmp, len, (TdUcs4 *)varDataVal(output), outputLen - VARSTR_HEADER_SIZE, &len,
                                   pInput->charsetCxt);
          if (!ret) {
            code = TSDB_CODE_SCALAR_CONVERT_NCHAR_ERROR;
            goto _end;
          }

          varDataSetLen(output, len);
        } else if (inputType == TSDB_DATA_TYPE_BINARY) {
          int32_t ucs4Capacity = outputCharLen * TSDB_NCHAR_SIZE;
          if (!taosMbsToUcs4Prefix(varDataVal(input), varDataLen(input),
                                   varDataVal(output), ucs4Capacity, &len,
                                   pInput->charsetCxt)) {
            code = TSDB_CODE_SCALAR_CONVERT_NCHAR_ERROR;
            goto _end;
          }
          varDataSetLen(output, len);
        } else if (IS_STR_DATA_BLOB(inputType)) {
          BlobDataLenT bLen = blobDataLen(input);
          len = outputCharLen > (int32_t)bLen ? (int32_t)bLen : outputCharLen;
          bool ret = taosMbsToUcs4(blobDataVal(input), len, (TdUcs4 *)varDataVal(output),
                                   outputLen - VARSTR_HEADER_SIZE, &len, pInput->charsetCxt);
          if (!ret) {
            code = TSDB_CODE_SCALAR_CONVERT_NCHAR_ERROR;
            goto _end;
          }
          varDataSetLen(output, len);
        } else if (inputType == TSDB_DATA_TYPE_NCHAR) {
          len = TMIN(outputLen - VARSTR_HEADER_SIZE, varDataLen(input));
          (void)memcpy(output, input, len + VARSTR_HEADER_SIZE);
          varDataSetLen(output, len);
        } else {
          if (IS_DECIMAL_TYPE(inputType)) {
            uint8_t inputPrec = GET_PARAM_PRECISON(&pInput[0]), inputScale = GET_PARAM_SCALE(&pInput[0]);
            code = decimalToStr(input, inputType, inputPrec, inputScale, buf, bufSize);
            if (code != 0) goto _end;
          } else {
            NUM_TO_STRING(inputType, input, bufSize, buf);
          }
          len = (int32_t)strlen(buf);
          len = outputCharLen > len ? len : outputCharLen;
          bool ret = taosMbsToUcs4(buf, len, (TdUcs4 *)varDataVal(output), outputLen - VARSTR_HEADER_SIZE, &len,
                                   pInput->charsetCxt);
          if (!ret) {
            code = TSDB_CODE_SCALAR_CONVERT_NCHAR_ERROR;
            goto _end;
          }
          varDataSetLen(output, len);
        }

        // for constant conversion, need to set proper length of pOutput description
        if (len < outputLen) {
          pOutput->columnData->info.bytes = len + VARSTR_HEADER_SIZE;
        }

        break;
      }
      case TSDB_DATA_TYPE_DECIMAL64:
      case TSDB_DATA_TYPE_DECIMAL: {
        SDataType iT = GET_COL_DATA_TYPE(pInput[0].columnData->info), oT = GET_COL_DATA_TYPE(pOutput->columnData->info);
        if (inputType != iT.type) {
          // A JSON input was decoded into its inner scalar type; describe that type
          // instead of the JSON column type so convertToDecimal dispatches on it.
          iT.type = (uint8_t)inputType;
          iT.precision = 0;
          iT.scale = 0;
          iT.bytes = tDataTypes[inputType].bytes;
        }
        if (inputType == TSDB_DATA_TYPE_NCHAR) {
          int32_t len = taosUcs4ToMbs((TdUcs4 *)(varDataVal(input)), varDataLen(input), convBuf, pInput->charsetCxt);
          if (len < 0) {
            code = TSDB_CODE_SCALAR_CONVERT_NCHAR_ERROR;
            goto _end;
          }
          convBuf[len] = 0;
          iT.bytes = len;
          code = convertToDecimal(convBuf, &iT, output, &oT);
        } else if (IS_VAR_DATA_TYPE(inputType)) {
          if (IS_STR_DATA_BLOB(inputType)) {
            iT.bytes = blobDataLen(input);
            code = convertToDecimal(blobDataVal(input), &iT, output, &oT);
          } else {
            iT.bytes = varDataLen(input);
            code = convertToDecimal(varDataVal(input), &iT, output, &oT);
          }
        } else if (pInput[0].columnData->info.type == TSDB_DATA_TYPE_JSON) {
          // A decoded JSON fixed-width scalar sits right after the one-byte inner
          // type tag, which is not naturally aligned; copy it out before reading.
          union {
            double   d;
            int64_t  i;
            uint64_t u;
            uint8_t  raw[16];
          } alignedScalar;
          memcpy(&alignedScalar, input, tDataTypes[inputType].bytes);
          code = convertToDecimal(&alignedScalar, &iT, output, &oT);
        } else {
          code = convertToDecimal(input, &iT, output, &oT);
        }
        if (code != TSDB_CODE_SUCCESS) {
          terrno = code;
          goto _end;
        }
      } break;
      case TSDB_DATA_TYPE_BLOB: {
        BlobDataLenT blobLen = 0;
        if (inputType == TSDB_DATA_TYPE_BINARY || inputType == TSDB_DATA_TYPE_VARCHAR ||
            inputType == TSDB_DATA_TYPE_VARBINARY) {
          VarDataLenT varLen = varDataLen(input);
          blobLen = TMIN((BlobDataLenT)varLen, TSDB_MAX_BLOB_LEN - BLOBSTR_HEADER_SIZE);
          blobDataSetLen(output, blobLen);
          if (blobLen > 0) {
            (void)memcpy(blobDataVal(output), varDataVal(input), blobLen);
          }
        } else if (IS_STR_DATA_BLOB(inputType)) {
          BlobDataLenT srcLen = blobDataLen(input);
          blobLen = TMIN(srcLen, TSDB_MAX_BLOB_LEN - BLOBSTR_HEADER_SIZE);
          blobDataSetLen(output, blobLen);
          if (blobLen > 0) {
            (void)memmove(blobDataVal(output), blobDataVal(input), blobLen);
          }
        } else if (inputType == TSDB_DATA_TYPE_NCHAR) {
          VarDataLenT varLen = varDataLen(input);
          blobLen = TMIN((BlobDataLenT)varLen, TSDB_MAX_BLOB_LEN - BLOBSTR_HEADER_SIZE);
          blobDataSetLen(output, blobLen);
          if (blobLen > 0) {
            (void)memcpy(blobDataVal(output), varDataVal(input), blobLen);
          }
        } else {
          int32_t outputSize = bufSize;
          if (IS_DECIMAL_TYPE(inputType)) {
            uint8_t inputPrec = GET_PARAM_PRECISON(&pInput[0]), inputScale = GET_PARAM_SCALE(&pInput[0]);
            code = decimalToStr(input, inputType, inputPrec, inputScale, buf, outputSize);
            if (code != 0) goto _end;
          } else if (inputType == TSDB_DATA_TYPE_BOOL) {
            // NUM_TO_STRING only covers the numeric types; BOOL has no case in it and would
            // fall into its default, which reads a 4-byte integer out of a 1-byte value.
            // Format it the same way the VARCHAR/NCHAR branches do.
            snprintf(buf, outputSize, "%s", *(int8_t *)input ? "true" : "false");
          } else {
            NUM_TO_STRING(inputType, input, outputSize, buf);
          }
          int32_t len = (int32_t)strlen(buf);
          blobLen = TMIN((BlobDataLenT)len, TSDB_MAX_BLOB_LEN - BLOBSTR_HEADER_SIZE);
          blobDataSetLen(output, blobLen);
          if (blobLen > 0) {
            (void)memcpy(blobDataVal(output), buf, blobLen);
          }
        }
        pOutput->columnData->info.bytes = blobLen + BLOBSTR_HEADER_SIZE;
        break;
      }
      default: {
        code = TSDB_CODE_SCALAR_CONVERT_ERROR;
        goto _end;
      }
    }

    code = colDataSetVal(pOutput->columnData, i, output, false);
    if (TSDB_CODE_SUCCESS != code) {
      goto _end;
    }
  }

  pOutput->numOfRows = pInput->numOfRows;

_end:
  taosMemoryFree(buf);
  taosMemoryFree(output);
  taosMemoryFree(convBuf);
  return code;
}

static int32_t extractTimezoneParamString(SScalarParam *pInput, int32_t idx, char *tzBuf, int32_t bufLen) {
  if (bufLen <= 0) {
    sclError("%s failed at line %d, timezone buffer is unavailable, idx:%d, "
             "bufLen:%d", __func__, __LINE__, idx, bufLen);
    SCL_ERR_RET(TSDB_CODE_INTERNAL_ERROR);
  }

  int32_t tzLen = varDataLen(pInput[idx].columnData->pData);
  if (tzLen <= 0 || tzLen >= bufLen) {
    sclError("%s failed at line %d, invalid timezone parameter length: %d, idx: %d",
             __func__, __LINE__, tzLen, idx);
    SCL_ERR_RET(TSDB_CODE_QRY_INVALID_INPUT);
  }

  (void)memcpy(tzBuf, varDataVal(pInput[idx].columnData->pData), tzLen);
  tzBuf[tzLen] = '\0';
  return TSDB_CODE_SUCCESS;
}

static int32_t resolveTimezoneParam(SScalarParam *pInput, int32_t idx, char *tzBuf, int32_t bufLen, timezone_t *pTz) {
  int32_t code = extractTimezoneParamString(pInput, idx, tzBuf, bufLen);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }

  return taosValidateTimezone(tzBuf, pTz);
}

int32_t toISO8601Function(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  int32_t    code = TSDB_CODE_SUCCESS;
  int32_t    type = GET_PARAM_TYPE(pInput);

  /*
   * Translator always injects a second parameter: either the user-supplied
   * timezone string or the connection timezone IANA name.  So inputNum is
   * always 2 here.  We parse the timezone from that parameter uniformly.
   *
   * Two code paths exist depending on the timezone parameter format:
   *  - Fixed offset (e.g. "+0800"): output offset is constant, NOT DST-aware.
   *  - IANA name (e.g. "Asia/Shanghai"): output offset is DST-aware for the
   *    target timestamp.  This is the default path when connection timezone
   *    is injected as an IANA name.
   */
  bool       hasTzParam = (inputNum == 2);
  char       tzStr[TD_TIMEZONE_LEN] = {0};
  timezone_t explicitTz = NULL;
  bool       useFixedOffset = false;
  int64_t    fixedOffset = 0;

  if (hasTzParam) {
    code = extractTimezoneParamString(pInput, 1, tzStr, sizeof(tzStr));
    if (code != TSDB_CODE_SUCCESS) {
      goto _return;
    }

    /*
     * TO_ISO8601 uses ISO 8601 sign convention for fixed offsets:
     *   local_time = UTC + offset   ('+08:00' = east-8 = Beijing)
     *
     * All fixed-offset forms  -  bare ('+0800') and UTC-prefixed
     * ('UTC+8', 'UTC+0800', 'UTC+08:00')  -  are parsed identically.
     * For UTC-prefixed forms, the 'UTC' prefix is stripped so the
     * offset suffix in the output follows ISO 8601 (e.g. '+0800').
     */
    char *offStr = tzStr;

    /* strip 'UTC' prefix if present, keeping the sign character */
    if ((strncasecmp(tzStr, "UTC+", 4) == 0 || strncasecmp(tzStr, "UTC-", 4) == 0)) {
      offStr = tzStr + 3;
      /* single-digit hour (UTC+8): strip 'UTC' prefix and pad hour to two
       * digits: '+8'  ->  '+08'.  No minutes suffix is added  -  UTC-prefixed
       * forms without an explicit minute part output +/-HH only. */
      if (offStr[1] >= '0' && offStr[1] <= '9' && offStr[2] == '\0') {
        char padded[TD_TIMEZONE_LEN];
        snprintf(padded, sizeof(padded), "%c0%c", offStr[0], offStr[1]);
        memmove(tzStr, padded, strlen(padded) + 1);
        offStr = tzStr;
      } else {
        memmove(tzStr, offStr, strlen(offStr) + 1);
        offStr = tzStr;
      }
    }

    if (strcmp(offStr, "z") == 0 || strcmp(offStr, "Z") == 0) {
      useFixedOffset = true;
      fixedOffset = 0;
    } else if (offStr[0] == '+' || offStr[0] == '-') {
      /* fixed-offset format  -  parse offset for time adjustment,
       * and preserve the (possibly normalized) string for the ISO8601 suffix */
      int64_t parsedOffset = 0;
      if (offsetOfTimezone(offStr, &parsedOffset) == 0) {
        useFixedOffset = true;
        fixedOffset = parsedOffset;
      } else {
        /* unparseable offset string; try as IANA name */
        code = taosValidateTimezone(offStr, &explicitTz);
        if (code != TSDB_CODE_SUCCESS) {
          goto _return;
        }
      }
    } else {
      /* IANA name or other format  -  try to validate and use DST-aware conversion */
      code = taosValidateTimezone(tzStr, &explicitTz);
      if (code != TSDB_CODE_SUCCESS) {
        goto _return;
      }
    }
  }

  timezone_t activeTz = hasTzParam ? explicitTz : pInput->tz;

  for (int32_t i = 0; i < pInput[0].numOfRows; ++i) {
    if (colDataIsNull_s(pInput[0].columnData, i)) {
      colDataSetNULL(pOutput->columnData, i);
      continue;
    }

    char *input = colDataGetData(pInput[0].columnData, i);
    int32_t fractionLen;

    char    buf[TD_TIME_STR_LEN] = {0};
    int64_t timeVal;
    char   *format = NULL;
    int64_t quot = 0;
    int64_t mod = 0;

    GET_TYPED_DATA(timeVal, int64_t, type, input, typeGetTypeModFromColInfo(&pInput[0].columnData->info));

    switch (pInput->columnData[0].info.precision) {
      case TSDB_TIME_PRECISION_MILLI: {
        fractionLen = 5;
        format = ".%03" PRId64;
        break;
      }

      case TSDB_TIME_PRECISION_MICRO: {
        fractionLen = 8;
        format = ".%06" PRId64;
        break;
      }

      case TSDB_TIME_PRECISION_NANO: {
        fractionLen = 11;
        format = ".%09" PRId64;
        break;
      }

      default: {
        colDataSetNULL(pOutput->columnData, i);
        continue;
      }
    }

    taosTsSplit(timeVal, pInput->columnData[0].info.precision, &quot, &mod);

    struct tm tmInfo;
    int32_t   len = 0;

    if (hasTzParam && useFixedOffset) {
      /* fixed offset: existing logic */
      int64_t adjQuot = quot - fixedOffset;
      if (taosGmTimeR((const time_t *)&adjQuot, &tmInfo) == NULL) {
        goto _end;
      }
      len = (int32_t)taosStrfTime(buf, sizeof(buf), "%Y-%m-%dT%H:%M:%S", &tmInfo);
      len += snprintf(buf + len, fractionLen, format, mod);
      /* append user-provided timezone string directly to preserve original format */
      len += snprintf(buf + len, sizeof(buf) - len, "%s", tzStr);
    } else {
      /* IANA timezone (explicit or connection)  -  DST-aware */
      int64_t gmtoff = 0;

      if (taosLocalTime((const time_t *)&quot, &tmInfo, NULL, 0, activeTz) == NULL) {
        goto _end;
      }
      /* derive offset from the already-populated tmInfo instead of calling
       * taosGetTimezoneOffsetAtSeconds (which would repeat the localtime_rz). */
      gmtoff = (int64_t)(taosTimeGm(&tmInfo) - quot);
      len = (int32_t)taosStrfTime(buf, sizeof(buf), "%Y-%m-%dT%H:%M:%S", &tmInfo);
      len += snprintf(buf + len, fractionLen, format, mod);
      /* build offset suffix from the target instant's UTC offset */
      if (gmtoff == 0) {
        len += snprintf(buf + len, sizeof(buf) - len, "+0000");
      } else {
        char    sign = (gmtoff >= 0) ? '+' : '-';
        int64_t absOff = (gmtoff >= 0) ? gmtoff : -gmtoff;
        int     offH = (int)(absOff / 3600);
        int     offM = (int)((absOff % 3600) / 60);
        len += snprintf(buf + len, sizeof(buf) - len, "%c%02d%02d", sign, offH, offM);
      }
    }

    memmove(buf + VARSTR_HEADER_SIZE, buf, len);
    varDataSetLen(buf, len);

  _end:
    code = colDataSetVal(pOutput->columnData, i, buf, false);
    if (code != TSDB_CODE_SUCCESS) {
      terrno = code;
      goto _return;
    }
  }

  pOutput->numOfRows = pInput->numOfRows;

_return:
  if (explicitTz != NULL) {
    tzfree(explicitTz);
  }
  return code;
}

int32_t toUnixtimestampFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  int32_t type = GET_PARAM_TYPE(pInput);

  /* TIMESTAMP is already a unix timestamp (int64) -- pass through directly */
  if (IS_TIMESTAMP_TYPE(type)) {
    for (int32_t i = 0; i < pInput[0].numOfRows; ++i) {
      if (colDataIsNull_s(pInput[0].columnData, i)) {
        colDataSetNULL(pOutput->columnData, i);
        continue;
      }
      int64_t tsVal;
      GET_TYPED_DATA(tsVal, int64_t, type, colDataGetData(pInput[0].columnData, i),
                     typeGetTypeModFromColInfo(&pInput[0].columnData->info));
      SCL_ERR_RET(colDataSetVal(pOutput->columnData, i, (char *)&tsVal, false));
    }
    pOutput->numOfRows = pInput[0].numOfRows;
    return TSDB_CODE_SUCCESS;
  }

  int64_t timePrec;
  int32_t idx = (inputNum == 2) ? 1 : 2;
  GET_TYPED_DATA(timePrec, int64_t, GET_PARAM_TYPE(&pInput[idx]), pInput[idx].columnData->pData,
                 typeGetTypeModFromColInfo(&pInput[idx].columnData->info));

  for (int32_t i = 0; i < pInput[0].numOfRows; ++i) {
    if (colDataIsNull_s(pInput[0].columnData, i)) {
      colDataSetNULL(pOutput->columnData, i);
      continue;
    }
    char *input = colDataGetData(pInput[0].columnData, i);

    int64_t timeVal = 0;
    int32_t ret = convertStringToTimestamp(type, input, timePrec, &timeVal, pInput->tz, pInput->charsetCxt);
    if (ret != TSDB_CODE_SUCCESS) {
      colDataSetNULL(pOutput->columnData, i);
    } else {
      SCL_ERR_RET(colDataSetVal(pOutput->columnData, i, (char *)&timeVal, false));
    }
  }

  pOutput->numOfRows = pInput->numOfRows;

  return TSDB_CODE_SUCCESS;
}

int32_t toJsonFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  int32_t type = GET_PARAM_TYPE(pInput);

  char    tmp[TSDB_MAX_JSON_TAG_LEN] = {0};
  int32_t code = TSDB_CODE_SUCCESS;
  for (int32_t i = 0; i < pInput[0].numOfRows; ++i) {
    SArray *pTagVals = taosArrayInit(8, sizeof(STagVal));
    if (NULL == pTagVals) {
      return terrno;
    }
    STag *pTag = NULL;

    if (colDataIsNull_s(pInput[0].columnData, i)) {
      code = tTagNew(pTagVals, 1, true, &pTag);
      if (TSDB_CODE_SUCCESS != code) {
        tTagFree(pTag);
        taosArrayDestroy(pTagVals);
        SCL_ERR_RET(code);
      }
    } else {
      char *input = pInput[0].columnData->pData + pInput[0].columnData->varmeta.offset[i];
      if (varDataLen(input) > (TSDB_MAX_JSON_TAG_LEN - VARSTR_HEADER_SIZE) / TSDB_NCHAR_SIZE) {
        taosArrayDestroy(pTagVals);
        return TSDB_CODE_FAILED;
      }
      (void)memcpy(tmp, varDataVal(input), varDataLen(input));
      tmp[varDataLen(input)] = 0;
      if (parseJsontoTagData(tmp, pTagVals, &pTag, NULL, pInput->charsetCxt)) {
        code = tTagNew(pTagVals, 1, true, &pTag);
        if (TSDB_CODE_SUCCESS != code) {
          tTagFree(pTag);
          taosArrayDestroy(pTagVals);
          SCL_ERR_RET(code);
        }
      }
    }

    code = colDataSetVal(pOutput->columnData, i, (const char *)pTag, false);
    tTagFree(pTag);
    taosArrayDestroy(pTagVals);
    if (TSDB_CODE_SUCCESS != code) {
      SCL_ERR_RET(code);
    }
  }

  pOutput->numOfRows = pInput->numOfRows;
  return TSDB_CODE_SUCCESS;
}

#define TS_FORMAT_MAX_LEN 4096
int32_t toTimestampFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  int64_t ts;
  char   *tsStr = taosMemoryMalloc(TS_FORMAT_MAX_LEN);
  char   *format = taosMemoryMalloc(TS_FORMAT_MAX_LEN);
  int32_t len, code = TSDB_CODE_SUCCESS;
  SArray *formats = NULL;
  bool    inputIsNchar = (GET_PARAM_TYPE(pInput) == TSDB_DATA_TYPE_NCHAR);
  int32_t tsStrCap = TS_FORMAT_MAX_LEN;

  if (tsStr == NULL || format == NULL) {
    SCL_ERR_JRET(terrno);
  }
  for (int32_t i = 0; i < pInput[0].numOfRows; ++i) {
    if (colDataIsNull_s(pInput[1].columnData, i) || colDataIsNull_s(pInput[0].columnData, i)) {
      colDataSetNULL(pOutput->columnData, i);
      continue;
    }

    char *tsData = colDataGetData(pInput[0].columnData, i);
    char *formatData = colDataGetData(pInput[1].columnData, pInput[1].numOfRows > 1 ? i : 0);

    if (inputIsNchar) {
      // NCHAR data is UCS-4; convert to UTF-8 so taosChar2Ts can parse the string.
      // taosUcs4ToMbs takes no output capacity and its MBS output never exceeds the
      // UCS-4 input byte count; a virtual table column may carry a value wider than
      // declared (full source value by design), so grow the buffer to the actual value
      // length before converting.
      int32_t needLen = varDataLen(tsData) + 1;
      if (needLen > tsStrCap) {
        char *tmp = taosMemoryRealloc(tsStr, needLen);
        if (NULL == tmp) {
          SCL_ERR_JRET(terrno);
        }
        tsStr = tmp;
        tsStrCap = needLen;
      }
      int32_t mbsLen = taosUcs4ToMbs((TdUcs4 *)varDataVal(tsData), varDataLen(tsData), tsStr, pInput->charsetCxt);
      if (mbsLen < 0) {
        SCL_ERR_JRET(TSDB_CODE_SCALAR_CONVERT_NCHAR_ERROR);
      }
      len = TMIN(tsStrCap - 1, mbsLen);
      tsStr[len] = '\0';
    } else {
      len = TMIN(TS_FORMAT_MAX_LEN - 1, varDataLen(tsData));
      (void)TAOS_STRNCPY(tsStr, varDataVal(tsData), len);  // No need to handle the return value.
      tsStr[len] = '\0';
    }

    len = TMIN(TS_FORMAT_MAX_LEN - 1, varDataLen(formatData));
    if (pInput[1].numOfRows > 1 || i == 0) {
      (void)TAOS_STRNCPY(format, varDataVal(formatData), len);  // No need to handle the return value.
      format[len] = '\0';
      if (formats) {
        taosArrayDestroy(formats);
        formats = NULL;
      }
    }
    int32_t precision = pOutput->columnData->info.precision;
    char    errMsg[128] = {0};
    code = taosChar2Ts(format, &formats, tsStr, &ts, precision, errMsg, 128, pInput->tz);
    if (code) {
      qError("func to_timestamp failed %s", errMsg);
      SCL_ERR_JRET(code);
    }
    SCL_ERR_JRET(colDataSetVal(pOutput->columnData, i, (char *)&ts, false));
  }

_return:
  if (formats) taosArrayDestroy(formats);
  taosMemoryFree(tsStr);
  taosMemoryFree(format);
  return code;
}

static bool timeFuncIsSpaceChar(char c) {
  return c == ' ' || c == '\t' || c == '\n' || c == '\r' || c == '\f' || c == '\v';
}

static bool timeFuncIsDigitChar(char c) { return c >= '0' && c <= '9'; }

// Parse pure TIME strings for TIME() only: HH:MM:SS[.fraction].
// This fallback is intentionally local to TIME() so global timestamp parsing semantics remain unchanged.
static int32_t parsePureTimeStringForTimeFunc(const char *input, int32_t len, int32_t *hour, int32_t *minute,
                                              int32_t *second, int64_t *fsecNano) {
  if (input == NULL || len <= 0 || hour == NULL || minute == NULL || second == NULL || fsecNano == NULL) {
    return TSDB_CODE_INVALID_TIMESTAMP;
  }

  const char *p = input;
  const char *end = input + len;
  while (p < end && timeFuncIsSpaceChar(*p)) ++p;
  while (end > p && timeFuncIsSpaceChar(*(end - 1))) --end;
  if (p >= end) {
    return TSDB_CODE_INVALID_TIMESTAMP;
  }

  // Reject datetime-like strings here; datetime strings should be parsed by convertStringToTimestamp().
  for (const char *q = p; q < end; ++q) {
    if (*q == '-' || *q == 'T' || *q == 't' || timeFuncIsSpaceChar(*q)) {
      return TSDB_CODE_INVALID_TIMESTAMP;
    }
  }

  const char *c = p;
  const char *hStart = c;
  while (c < end && timeFuncIsDigitChar(*c)) ++c;
  if (c == hStart || c >= end || *c != ':' || (int32_t)(c - hStart) > 2) {
    return TSDB_CODE_INVALID_TIMESTAMP;
  }

  int32_t h = 0;
  int32_t m = 0;
  int32_t s = 0;
  for (const char *t = hStart; t < c; ++t) {
    h = h * 10 + (*t - '0');
  }
  ++c;

  const char *mStart = c;
  while (c < end && timeFuncIsDigitChar(*c)) ++c;
  if ((int32_t)(c - mStart) != 2 || c >= end || *c != ':') {
    return TSDB_CODE_INVALID_TIMESTAMP;
  }
  for (const char *t = mStart; t < c; ++t) {
    m = m * 10 + (*t - '0');
  }
  if (m < 0 || m > 59) {
    return TSDB_CODE_INVALID_TIMESTAMP;
  }
  ++c;

  const char *sStart = c;
  while (c < end && timeFuncIsDigitChar(*c)) ++c;
  if ((int32_t)(c - sStart) != 2) {
    return TSDB_CODE_INVALID_TIMESTAMP;
  }
  for (const char *t = sStart; t < c; ++t) {
    s = s * 10 + (*t - '0');
  }
  if (s < 0 || s > 59) {
    return TSDB_CODE_INVALID_TIMESTAMP;
  }

  int64_t frac = 0;
  int32_t fracDigits = 0;
  if (c < end) {
    if (*c != '.') {
      return TSDB_CODE_INVALID_TIMESTAMP;
    }
    ++c;
    const char *fStart = c;
    while (c < end && timeFuncIsDigitChar(*c)) {
      if (fracDigits < 9) {
        frac = frac * 10 + (*c - '0');
      }
      ++fracDigits;
      ++c;
    }
    if (c != end || c == fStart) {
      return TSDB_CODE_INVALID_TIMESTAMP;
    }
    int32_t keepDigits = fracDigits > 9 ? 9 : fracDigits;
    while (keepDigits < 9) {
      frac *= 10;
      ++keepDigits;
    }
  }

  // Match the timestamp-path (taosTs2Tm) clock-time range: hours must be 00..23.
  // MySQL's duration range (up to 838:59:59) is not used here to avoid inconsistent output
  // between pure time strings and timestamp inputs.
  if (h < 0 || h > 23) {
    return TSDB_CODE_INVALID_TIMESTAMP;
  }

  *hour = h;
  *minute = m;
  *second = s;
  *fsecNano = frac;
  return TSDB_CODE_SUCCESS;
}

// Append fractional seconds to "HH:MM:SS" output. fsecNano is non-negative nanoseconds
// from taosTs2Tm() or the pure TIME string parser; digits is 3 (ms) or 6 (us, ns truncated).
// Trailing zeros are trimmed, and zero fraction omits the decimal point entirely.
static int32_t appendTimeFuncFraction(char *buf, int32_t bufLen, int32_t lenOut, int64_t fsecNano, int32_t digits) {
  if (digits != 3 && digits != 6) {
    return lenOut;
  }
  if (fsecNano <= 0 || buf == NULL || lenOut < 0 || lenOut >= bufLen) {
    return lenOut;
  }

  // 1 ms = 1000000 ns, 1 us = 1000 ns. Division truncates (M6: no rounding).
  int64_t frac = (digits == 3) ? fsecNano / 1000000 : fsecNano / 1000;
  if (frac <= 0) {
    return lenOut;
  }

  char fracBuf[16] = {0};
  (void)snprintf(fracBuf, sizeof(fracBuf), "%0*" PRId64, digits, frac);
  int32_t end = (int32_t)strlen(fracBuf);
  while (end > 0 && fracBuf[end - 1] == '0') --end;
  if (end > 0) {
    lenOut += tsnprintf(buf + lenOut, bufLen - lenOut, ".%.*s", end, fracBuf);
  }
  return lenOut;
}

int32_t timeFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  int32_t code = 0;
  // Input type is constant across all rows of the block; initialize before any goto _return.
  int32_t type = GET_PARAM_TYPE(&pInput[0]);
  char   *out = taosMemoryCalloc(1, 64 + VARSTR_HEADER_SIZE);
  char   *tmp = NULL;  // NCHAR -> MBS scratch buffer, reclaimed at _return
  if (out == NULL) {
    SCL_ERR_JRET(terrno);
  }

  int64_t precision = 0;
  GET_TYPED_DATA(precision, int64_t, GET_PARAM_TYPE(&pInput[1]), pInput[1].columnData->pData,
                 typeGetTypeModFromColInfo(&pInput[1].columnData->info));

  for (int32_t rowIdx = 0; rowIdx < pInput[0].numOfRows; ++rowIdx) {
    if (colDataIsNull_s(pInput[0].columnData, rowIdx)) {
      colDataSetNULL(pOutput->columnData, rowIdx);
      continue;
    }

    char   *data = colDataGetData(pInput[0].columnData, rowIdx);
    int64_t ts = 0;
    // Timestamp/integer inputs keep the trailing statement/column precision.
    // Datetime strings are parsed at nanoseconds so TIME() can keep up to 6
    // fractional digits even when the statement precision is milliseconds.
    int64_t evalPrec = precision;

    if (IS_VAR_DATA_TYPE(type)) {
      int32_t convertCode = convertStringToTimestamp(
          type, data, TSDB_TIME_PRECISION_NANO, &ts, pInput->tz,
          pInput->charsetCxt);
      if (convertCode == TSDB_CODE_SUCCESS) {
        evalPrec = TSDB_TIME_PRECISION_NANO;
      }
      if (convertCode != TSDB_CODE_SUCCESS) {
        // Fallback for pure TIME strings (e.g. "12:34:56.123456") which are valid for TIME() but may not be
        // accepted by convertStringToTimestamp().
        int32_t     h = 0;
        int32_t     m = 0;
        int32_t     s = 0;
        int64_t     fsecNano = 0;
        const char *str = NULL;
        int32_t     strLen = 0;

        if (type == TSDB_DATA_TYPE_NCHAR) {
          int32_t bytes = varDataLen(data);
          tmp = taosMemoryCalloc(1, bytes + TSDB_NCHAR_SIZE);
          if (tmp == NULL) {
            SCL_ERR_JRET(terrno);
          }
          int32_t len = taosUcs4ToMbs((TdUcs4 *)varDataVal(data), bytes, tmp, pInput->charsetCxt);
          if (len < 0) {
            qDebug("timeFunction: invalid nchar input, row=%d, type=%d, code=%d", rowIdx, type, len);
            taosMemoryFree(tmp);
            tmp = NULL;
            colDataSetNULL(pOutput->columnData, rowIdx);
            continue;
          }
          tmp[len] = 0;
          str = tmp;
          strLen = len;
        } else {
          str = varDataVal(data);
          strLen = varDataLen(data);
        }

        int32_t parseCode = parsePureTimeStringForTimeFunc(str, strLen, &h, &m, &s, &fsecNano);
        taosMemoryFree(tmp);
        tmp = NULL;
        if (parseCode != TSDB_CODE_SUCCESS) {
          qDebug("timeFunction: invalid string input, row=%d, type=%d, convertCode=%d, parseCode=%d", rowIdx, type,
                 convertCode, parseCode);
          colDataSetNULL(pOutput->columnData, rowIdx);
          continue;
        }

        // Pure TIME string has no date component; format directly with microsecond precision (M6).
        char   *buf = varDataVal(out);
        int32_t lenOut = tsnprintf(buf, 64, "%02d:%02d:%02d", h, m, s);
        lenOut = appendTimeFuncFraction(buf, 64, lenOut, fsecNano, 6);
        varDataSetLen(out, lenOut);
        SCL_ERR_JRET(colDataSetVal(pOutput->columnData, rowIdx, out, false));
        continue;
      }
    } else if (IS_INTEGER_TYPE(type) || IS_TIMESTAMP_TYPE(type)) {
      // All integer types are allowed by FUNC_PARAM_SUPPORT_INTEGER_TYPE at translate time.
      GET_TYPED_DATA(ts, int64_t, type, data, typeGetTypeModFromColInfo(&pInput[0].columnData->info));
    } else {
      // Type validation should reject unsupported types earlier (A1). Keep defensive logging.
      qError("timeFunction: unsupported input type, row=%d, type=%d", rowIdx, type);
      SCL_ERR_JRET(TSDB_CODE_FUNC_FUNTION_PARA_TYPE);
    }

    struct STm tm = {0};
    code = taosTs2Tm(ts, (int32_t)evalPrec, &tm, pInput->tz);
    if (code != TSDB_CODE_SUCCESS) {
      qDebug("timeFunction: taosTs2Tm failed, row=%d, ts=%" PRId64 ", precision=%" PRId64 ", code=%d", rowIdx, ts,
             evalPrec, code);
      colDataSetNULL(pOutput->columnData, rowIdx);
      code = TSDB_CODE_SUCCESS;
      continue;
    }

    // Map precision explicitly: ms -> 3 digits; us/ns -> 6 digits (ns truncated);
    // seconds -> no fractional part; unknown precision -> no fractional part with a debug log.
    int32_t fracDigits = 0;
    switch ((int32_t)evalPrec) {
      case TSDB_TIME_PRECISION_MILLI:
        fracDigits = 3;
        break;
      case TSDB_TIME_PRECISION_MICRO:
      case TSDB_TIME_PRECISION_NANO:
        fracDigits = 6;
        break;
      case TSDB_TIME_PRECISION_SECONDS:
        fracDigits = 0;
        break;
      default:
        qDebug("timeFunction: unknown precision=%" PRId64 ", omit fractional seconds", evalPrec);
        fracDigits = 0;
        break;
    }

    char   *buf = varDataVal(out);
    int32_t lenOut = tsnprintf(buf, 64, "%02d:%02d:%02d", tm.tm.tm_hour, tm.tm.tm_min, tm.tm.tm_sec);
    lenOut = appendTimeFuncFraction(buf, 64, lenOut, tm.fsec, fracDigits);

    varDataSetLen(out, lenOut);
    SCL_ERR_JRET(colDataSetVal(pOutput->columnData, rowIdx, out, false));
  }

_return:
  if (code) {
    qError("timeFunction failed since %s, inputType=%d, rows=%d", tstrerror(code), type, pInput[0].numOfRows);
  }
  taosMemoryFree(tmp);
  taosMemoryFree(out);
  return code;
}

int32_t dateFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  int32_t code = 0;
  char   *format = "yyyy-mm-dd";
  char   *out = taosMemoryCalloc(1, TS_FORMAT_MAX_LEN + VARSTR_HEADER_SIZE);
  SArray *formats = NULL;
  if (out == NULL) {
    SCL_ERR_JRET(terrno);
  }
  int64_t precision = 0;
  GET_TYPED_DATA(precision, int64_t, GET_PARAM_TYPE(&pInput[1]), pInput[1].columnData->pData,
                 typeGetTypeModFromColInfo(&pInput[1].columnData->info));

  for (int32_t rowIdx = 0; rowIdx < pInput[0].numOfRows; ++rowIdx) {
    if (colDataIsNull_s(pInput[0].columnData, rowIdx)) {
      colDataSetNULL(pOutput->columnData, rowIdx);
      continue;
    }

    int32_t type = GET_PARAM_TYPE(&pInput[0]);
    char   *data = colDataGetData(pInput[0].columnData, rowIdx);
    int64_t ts = 0;
    if (IS_VAR_DATA_TYPE(type)) {  // datetime format strings
      int32_t ret = convertStringToTimestamp(type, data, precision, &ts, pInput->tz, pInput->charsetCxt);
      if (ret != TSDB_CODE_SUCCESS) {
        colDataSetNULL(pOutput->columnData, rowIdx);
        continue;
      }
    } else if (type == TSDB_DATA_TYPE_TIMESTAMP || type == TSDB_DATA_TYPE_BIGINT || type == TSDB_DATA_TYPE_INT) {
      GET_TYPED_DATA(ts, int64_t, type, data, typeGetTypeModFromColInfo(&pInput[0].columnData->info));
    }

    SCL_ERR_JRET(taosTs2Char(format, &formats, ts, precision, varDataVal(out), TS_FORMAT_MAX_LEN, pInput->tz));
    varDataSetLen(out, strlen(varDataVal(out)));
    SCL_ERR_JRET(colDataSetVal(pOutput->columnData, rowIdx, out, false));
  }

_return:
  if (code) {
    qError("dateFunction failed since %s", tstrerror(code));
  }
  if (formats) taosArrayDestroy(formats);
  taosMemoryFree(out);
  return code;
}

int32_t toCharFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  char   *format = taosMemoryMalloc(TS_FORMAT_MAX_LEN);
  char   *out = taosMemoryCalloc(1, TS_FORMAT_MAX_LEN + VARSTR_HEADER_SIZE);
  int32_t len;
  SArray *formats = NULL;
  int32_t code = 0;
  timezone_t explicitTz = NULL;

  if (format == NULL || out == NULL) {
    SCL_ERR_JRET(terrno);
  }

  /* resolve timezone: explicit (param 3) or connection (pInput->tz) */
  timezone_t activeTz = pInput->tz;
  if (inputNum == 3) {
    char tzBuf[TD_TIMEZONE_LEN] = {0};
    code = resolveTimezoneParam(pInput, 2, tzBuf, sizeof(tzBuf), &explicitTz);
    if (code != TSDB_CODE_SUCCESS) {
      SCL_ERR_JRET(code);
    }
    activeTz = explicitTz;
  }

  for (int32_t i = 0; i < pInput[0].numOfRows; ++i) {
    if (colDataIsNull_s(pInput[1].columnData, i) || colDataIsNull_s(pInput[0].columnData, i)) {
      colDataSetNULL(pOutput->columnData, i);
      continue;
    }

    char *ts = colDataGetData(pInput[0].columnData, i);
    char *formatData = colDataGetData(pInput[1].columnData, pInput[1].numOfRows > 1 ? i : 0);
    len = TMIN(TS_FORMAT_MAX_LEN - VARSTR_HEADER_SIZE, varDataLen(formatData));
    if (pInput[1].numOfRows > 1 || i == 0) {
      (void)TAOS_STRNCPY(format, varDataVal(formatData), len);
      format[len] = '\0';
      if (formats) {
        taosArrayDestroy(formats);
        formats = NULL;
      }
    }
    int32_t precision = pInput[0].columnData->info.precision;
    SCL_ERR_JRET(
        taosTs2Char(format, &formats, *(int64_t *)ts, precision, varDataVal(out), TS_FORMAT_MAX_LEN, activeTz));
    varDataSetLen(out, strlen(varDataVal(out)));
    SCL_ERR_JRET(colDataSetVal(pOutput->columnData, i, out, false));
  }

_return:
  if (formats) taosArrayDestroy(formats);
  taosMemoryFree(format);
  taosMemoryFree(out);
  if (explicitTz != NULL) {
    tzfree(explicitTz);
  }
  return code;
}

/** Time functions **/
int64_t offsetFromTz(char *timezoneStr, int64_t factor) {
  char   *minStr = &timezoneStr[3];
  int64_t minutes = taosStr2Int64(minStr, NULL, 10);
  (void)memset(minStr, 0, strlen(minStr));
  int64_t hours = taosStr2Int64(timezoneStr, NULL, 10);
  int64_t seconds = hours * 3600 + minutes * 60;

  return seconds * factor;
}

static bool isFixedOffsetTimezoneLiteral(const char *timezoneStr) {
  if (timezoneStr == NULL) {
    return false;
  }

  char buf[TD_TIMEZONE_LEN] = {0};
  tstrncpy(buf, timezoneStr, sizeof(buf));
  int64_t offset = 0;
  return offsetOfTimezone(buf, &offset) == TSDB_CODE_SUCCESS;
}

static int64_t offsetFromTimezoneLiteral(const char *timezoneStr, int64_t factor) {
  char buf[TD_TIMEZONE_LEN] = {0};
  tstrncpy(buf, timezoneStr, sizeof(buf));

  // Bare TIMETRUNCATE offsets follow the POSIX sign convention used by taosValidateTimezone.
  int64_t offsetSeconds = 0;
  if (offsetOfTimezone(buf, &offsetSeconds) != TSDB_CODE_SUCCESS) {
    return 0;
  }

  return offsetSeconds * factor;
}

static int32_t offsetFromTimezoneHandle(timezone_t tz, int64_t timeVal, int32_t timePrec, int64_t *pOffset) {
  int64_t factor = TSDB_TICK_PER_SECOND(timePrec);
  int64_t tSec = timeVal / factor;

  if (timeVal < 0 && timeVal % factor != 0) {
    tSec -= 1;
  }

  int64_t offsetSeconds = 0;
  int32_t code = taosGetTimezoneOffsetAtSeconds((time_t)tSec, tz, &offsetSeconds);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }

  *pOffset = offsetSeconds * factor;
  return TSDB_CODE_SUCCESS;
}

/*
 * --- timeTruncateFunction helper: convert timeVal to seconds with floor division ---
 */
static time_t timeTruncTicksToSec(int64_t timeVal, int64_t timePrec) {
  time_t t = (time_t)(timeVal / TSDB_TICK_PER_SECOND(timePrec));
  if (timeVal < 0 && timeVal % TSDB_TICK_PER_SECOND(timePrec) != 0) {
    t--;
  }
  return t;
}

/*
 * --- timeTruncateFunction helper: calendar unit truncation (n/y) ---
 * Returns true if truncation succeeded (timeVal updated); false  ->  set NULL.
 */
static bool truncateCalendarUnit(int64_t *pTimeVal, int64_t timeUnit, char unitCh,
                                 int64_t timePrec, timezone_t tz) {
  time_t    t = timeTruncTicksToSec(*pTimeVal, timePrec);
  struct tm tmInfo;
  if (taosLocalTime(&t, &tmInfo, NULL, 0, tz) == NULL) {
    return false;
  }
  tmInfo.tm_sec = 0;
  tmInfo.tm_min = 0;
  tmInfo.tm_hour = 0;
  tmInfo.tm_mday = 1;

  int32_t totalMonths = (unitCh == 'y' || unitCh == 'Y')
                        ? (int32_t)timeUnit * 12
                        : (int32_t)timeUnit;
  int32_t absMonth = tmInfo.tm_year * 12 + tmInfo.tm_mon;
  int32_t epochMonth = 70 * 12 + 0;
  int32_t relMonth = absMonth - epochMonth;
  int32_t alignedRel = (relMonth / totalMonths) * totalMonths;
  if (relMonth < 0 && relMonth % totalMonths != 0) {
    alignedRel -= totalMonths;
  }
  int32_t alignedAbs = epochMonth + alignedRel;
  tmInfo.tm_year = alignedAbs / 12;
  tmInfo.tm_mon  = alignedAbs % 12;
  if (tmInfo.tm_mon < 0) {
    tmInfo.tm_mon += 12;
    tmInfo.tm_year--;
  }

  tmInfo.tm_isdst = -1;
  time_t truncated = taosMktime(&tmInfo, tz);
  if (truncated == (time_t)-1) {
    return false;
  }
  *pTimeVal = truncated * TSDB_TICK_PER_SECOND(timePrec);
  return true;
}

/*
 * --- timeTruncateFunction helper: week truncation (1w) using firstDayOfWeek ---
 * Returns true if truncation succeeded (timeVal updated); false  ->  set NULL.
 */
static bool truncateWeekUnit(int64_t *pTimeVal, int64_t timePrec, int8_t fdow, timezone_t tz) {
  time_t    t = timeTruncTicksToSec(*pTimeVal, timePrec);
  struct tm tmInfo;
  if (taosLocalTime(&t, &tmInfo, NULL, 0, tz) == NULL) {
    return false;
  }
  int32_t daysBack = (tmInfo.tm_wday - (int32_t)fdow + 7) % 7;
  tmInfo.tm_mday -= daysBack;
  tmInfo.tm_hour = 0;
  tmInfo.tm_min  = 0;
  tmInfo.tm_sec  = 0;
  tmInfo.tm_isdst = -1;
  time_t truncated = taosMktime(&tmInfo, tz);
  if (truncated == (time_t)-1) {
    return false;
  }
  *pTimeVal = truncated * TSDB_TICK_PER_SECOND(timePrec);
  return true;
}

/*
 * --- timeTruncateFunction helper: day truncation (1d) to local midnight ---
 * Returns true if truncation succeeded (timeVal updated); false  ->  set NULL.
 */
static bool truncateDayUnit(int64_t *pTimeVal, int64_t timePrec, timezone_t tz) {
  time_t    t = timeTruncTicksToSec(*pTimeVal, timePrec);
  struct tm tmInfo;
  if (taosLocalTime(&t, &tmInfo, NULL, 0, tz) == NULL) {
    return false;
  }
  tmInfo.tm_hour = 0;
  tmInfo.tm_min  = 0;
  tmInfo.tm_sec  = 0;
  tmInfo.tm_isdst = -1;
  time_t truncated = taosMktime(&tmInfo, tz);
  if (truncated == (time_t)-1) {
    return false;
  }
  *pTimeVal = truncated * TSDB_TICK_PER_SECOND(timePrec);
  return true;
}

static bool truncateTimeWithOffset(int64_t *pTimeVal, int64_t timeUnit,
                                   int64_t offset) {
  // Reduce before shifting so boundary timestamps cannot overflow.
  int64_t rem = *pTimeVal % timeUnit;
  int64_t offsetRem = offset % timeUnit;
  if (rem < 0) rem += timeUnit;
  if (offsetRem < 0) offsetRem += timeUnit;
  int64_t distance = timeUnit - offsetRem;
  rem = rem >= distance ? rem - distance : rem + offsetRem;
  if (*pTimeVal < INT64_MIN + rem) return false;
  *pTimeVal -= rem;
  return true;
}

/*
 * Unified 7-parameter layout (always inputNum == 7):
 *   [0] ts, [1] unit, [2] use_curr_tz, [3] precision,
 *   [4] tz_name, [5] fdow, [6] unitCh
 */
int32_t timeTruncateFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  int32_t    code = TSDB_CODE_SUCCESS;
  int32_t    type = GET_PARAM_TYPE(&pInput[0]);

  int64_t    timeUnit, timePrec, timeVal = 0;
  bool       useCurrentTz = true;
  char       timezoneStr[TD_TIMEZONE_LEN] = {0};
  bool       hasStringTz = false;
  bool       hasFixedOffsetTz = false;
  int64_t    fixedOffset = 0;
  timezone_t explicitTz = NULL;
  timezone_t fallbackTz = NULL;

  GET_TYPED_DATA(timeUnit, int64_t, GET_PARAM_TYPE(&pInput[1]), pInput[1].columnData->pData,
                 typeGetTypeModFromColInfo(&pInput[1].columnData->info));

  /* [2] use_curr_tz */
  GET_TYPED_DATA(useCurrentTz, bool, GET_PARAM_TYPE(&pInput[2]), pInput[2].columnData->pData,
                 typeGetTypeModFromColInfo(&pInput[2].columnData->info));

  /* [6] unitCh */
  int64_t unitChRaw = 0;
  GET_TYPED_DATA(unitChRaw, int64_t, GET_PARAM_TYPE(&pInput[6]), pInput[6].columnData->pData,
                 typeGetTypeModFromColInfo(&pInput[6].columnData->info));
  char unitCh = (char)(unitChRaw & 0xFF);

  /* [5] fdow */
  int8_t fdow = (int8_t)tsDefaultFirstDayOfWeek;
  {
    int64_t fdowRaw = tsDefaultFirstDayOfWeek;
    GET_TYPED_DATA(fdowRaw, int64_t, GET_PARAM_TYPE(&pInput[5]), pInput[5].columnData->pData,
                   typeGetTypeModFromColInfo(&pInput[5].columnData->info));
    fdow = (int8_t)(fdowRaw & 0x07);
  }

  /* [3] precision */
  GET_TYPED_DATA(timePrec, int64_t, GET_PARAM_TYPE(&pInput[3]), pInput[3].columnData->pData,
                 typeGetTypeModFromColInfo(&pInput[3].columnData->info));

  /* [4] tz_name */
  code = extractTimezoneParamString(pInput, 4, timezoneStr, sizeof(timezoneStr));
  if (code != TSDB_CODE_SUCCESS) {
    goto _return;
  }

  /*
   * Resolve explicit timezone strings before row evaluation. IANA/UTC/GMT
   * names use a timezone handle; bare offsets (+0800 / -0530) use fixed
   * offset arithmetic.
   *
   * Skip when user explicitly set use_current_timezone=0,
   * which means truncate by UTC epoch.
   */
  if (useCurrentTz && isFixedOffsetTimezoneLiteral(timezoneStr)) {
    hasFixedOffsetTz = true;
    fixedOffset = offsetFromTimezoneLiteral(timezoneStr, TSDB_TICK_PER_SECOND(timePrec));
  } else if (useCurrentTz && taosIsNamedTimezoneLiteral(timezoneStr)) {
    int32_t tzCode = taosValidateTimezone(timezoneStr, &explicitTz);
    if (tzCode == TSDB_CODE_SUCCESS) {
      hasStringTz = true;
    }
  }

  /* Determine effective timezone for calendar unit computation */
  timezone_t activeTz = hasStringTz ? explicitTz : pInput->tz;

  /* Calendar units: n=month, y=year ('q' is converted to 'n' by parseNatualDuration) */
  bool isCalendarUnit = (unitCh == 'n' || unitCh == 'y' ||
                         unitCh == 'N' || unitCh == 'Y');

  /* Calendar units require a valid timezone; fall back to server tz if no session tz */
  if (isCalendarUnit && activeTz == NULL && timezoneStr[0] != '\0') {
    if (taosValidateTimezone(timezoneStr, &fallbackTz) == TSDB_CODE_SUCCESS) {
      activeTz = fallbackTz;
    }
  }

  for (int32_t i = 0; i < pInput[0].numOfRows; ++i) {
    if (colDataIsNull_s(pInput[0].columnData, i)) {
      colDataSetNULL(pOutput->columnData, i);
      continue;
    }

    char *input = colDataGetData(pInput[0].columnData, i);

    if (IS_VAR_DATA_TYPE(type)) {
      int32_t ret = convertStringToTimestamp(type, input, timePrec, &timeVal, pInput->tz, pInput->charsetCxt);
      if (ret != TSDB_CODE_SUCCESS) {
        colDataSetNULL(pOutput->columnData, i);
        continue;
      }
    } else {
      GET_TYPED_DATA(timeVal, int64_t, type, input, typeGetTypeModFromColInfo(&pInput[0].columnData->info));
      if (type == TSDB_DATA_TYPE_TIMESTAMP &&
          pInput[0].columnData->info.precision != timePrec) {
        timeVal = convertTimePrecision(timeVal,
                                       pInput[0].columnData->info.precision,
                                       timePrec);
      }
    }

    if (type == TSDB_DATA_TYPE_TIMESTAMP && pInput[0].columnData->info.precision != timePrec) {
      code = convertTimePrecisionChecked(timeVal, pInput[0].columnData->info.precision, timePrec, &timeVal);
      if (code != TSDB_CODE_SUCCESS) goto _return;
    }

    int64_t seconds = (isCalendarUnit ? 0 : timeUnit / TSDB_TICK_PER_SECOND(timePrec));

    if (isCalendarUnit && activeTz != NULL) {
      if (!truncateCalendarUnit(&timeVal, timeUnit, unitCh, timePrec, activeTz)) {
        colDataSetNULL(pOutput->columnData, i);
        continue;
      }
    } else if (hasFixedOffsetTz && seconds == 604800) {
      int64_t weekShift = ((int64_t)fdow - 4) * 86400LL * TSDB_TICK_PER_SECOND(timePrec);
      int64_t rem = (timeVal + fixedOffset - weekShift) % timeUnit;
      if (rem < 0) {
        rem += timeUnit;
      }
      timeVal -= rem;
    } else if (hasFixedOffsetTz) {
      int64_t rem = (timeVal + fixedOffset) % timeUnit;
      if (rem < 0) {
        rem += timeUnit;
      }
      timeVal -= rem;
    } else if (hasStringTz && seconds == 604800) {
      if (!truncateWeekUnit(&timeVal, timePrec, fdow, explicitTz)) {
        colDataSetNULL(pOutput->columnData, i);
        continue;
      }
    } else if (hasStringTz && seconds == 86400) {
      if (!truncateDayUnit(&timeVal, timePrec, explicitTz)) {
        colDataSetNULL(pOutput->columnData, i);
        continue;
      }
    } else if (hasStringTz) {
      /* generic DST-aware offset truncation for sub-day units */
      int64_t tzOffset = 0;
      if (offsetFromTimezoneHandle(explicitTz, timeVal, (int32_t)timePrec, &tzOffset) != TSDB_CODE_SUCCESS) {
        colDataSetNULL(pOutput->columnData, i);
        continue;
      }
      if (!truncateTimeWithOffset(&timeVal, timeUnit, tzOffset)) {
        colDataSetNULL(pOutput->columnData, i);
        continue;
      }
    } else if (useCurrentTz && seconds == 604800) {
      /* week truncation using connection-level timezone */
      timezone_t weekTz = pInput->tz;
      if (weekTz != NULL) {
        if (!truncateWeekUnit(&timeVal, timePrec, fdow, weekTz)) {
          colDataSetNULL(pOutput->columnData, i);
          continue;
        }
      } else {
        /*
         * Fallback path (notably on Windows where session tz handle can be NULL):
         * keep fixed-offset alignment but honor firstDayOfWeek instead of
         * implicit epoch-Thursday alignment.
         */
        char tzOffsetStr[TD_TIMEZONE_LEN] = {0};
        tstrncpy(tzOffsetStr, timezoneStr, sizeof(tzOffsetStr));
        int64_t tzOffset = offsetFromTz(tzOffsetStr, TSDB_TICK_PER_SECOND(timePrec));
        int64_t weekShift = ((int64_t)fdow - 4) * 86400LL * TSDB_TICK_PER_SECOND(timePrec);
        int64_t rem = (timeVal + tzOffset - weekShift) % timeUnit;
        if (rem < 0) {
          rem += timeUnit;
        }
        timeVal -= rem;
      }
    } else if (useCurrentTz && seconds == 86400) {
      timezone_t dayTz = pInput->tz;
      if (dayTz != NULL) {
        if (!truncateDayUnit(&timeVal, timePrec, dayTz)) {
          colDataSetNULL(pOutput->columnData, i);
          continue;
        }
      } else {
        char tzOffsetStr[TD_TIMEZONE_LEN] = {0};
        tstrncpy(tzOffsetStr, timezoneStr, sizeof(tzOffsetStr));
        int64_t offset = offsetFromTz(tzOffsetStr,
                                      TSDB_TICK_PER_SECOND(timePrec));
        if (!truncateTimeWithOffset(&timeVal, timeUnit, offset)) {
          colDataSetNULL(pOutput->columnData, i);
          continue;
        }
      }
    } else if (seconds == 604800) {
      /* Week truncation without timezone: align to UTC week boundary honoring firstDayOfWeek.
       * Epoch (1970-01-01) is Thursday (wday=4); shift so that FDOW becomes the boundary. */
      int64_t weekShift = ((int64_t)fdow - 4) * 86400LL * TSDB_TICK_PER_SECOND(timePrec);
      int64_t rem = (timeVal - weekShift) % timeUnit;
      if (rem < 0) {
        rem += timeUnit;
      }
      timeVal -= rem;
    } else {
      timeVal = timeVal / timeUnit * timeUnit;
    }

    code = colDataSetVal(pOutput->columnData, i, (char *)&timeVal, false);
    if (code != TSDB_CODE_SUCCESS) {
      terrno = code;
      goto _return;
    }
  }

  pOutput->numOfRows = pInput->numOfRows;

_return:
  if (fallbackTz != NULL) {
    tzfree(fallbackTz);
  }
  if (explicitTz != NULL) {
    tzfree(explicitTz);
  }
  return code;
}

static int32_t timestampDiffWide(const int64_t* values, const int32_t* precisions, int32_t targetPrecision,
                                 int64_t unit, int64_t* result) {
  const SDecimalOps* ops = getDecimalOps(TSDB_DATA_TYPE_DECIMAL);
  Decimal128 converted[2] = {0};
  for (int32_t index = 0; index < 2; ++index) {
    if (precisions[index] < TSDB_TIME_PRECISION_MILLI || precisions[index] > TSDB_TIME_PRECISION_NANO) {
      return TSDB_CODE_INVALID_PARA;
    }
    makeDecimal128(&converted[index], values[index] < 0 ? -1 : 0, (uint64_t)values[index]);
    int32_t difference = TSDB_TIME_PRECISION_NANO - precisions[index];
    if (difference != 0) {
      Decimal128 factor = {0};
      makeDecimal128(&factor, 0, difference == 2 ? 1000000 : 1000);
      ops->multiply(&converted[index], &factor, DECIMAL_WORD_NUM(Decimal128));
    }
  }
  ops->subtract(&converted[0], &converted[1], DECIMAL_WORD_NUM(Decimal128));
  Decimal128 divisor = {0}, nanosPerTick = {0};
  makeDecimal128(&divisor, 0, unit > 0 ? unit : 1);
  makeDecimal128(&nanosPerTick, 0, 1000000000 / TSDB_TICK_PER_SECOND(targetPrecision));
  ops->multiply(&divisor, &nanosPerTick, DECIMAL_WORD_NUM(Decimal128));
  ops->divide(&converted[0], &divisor, DECIMAL_WORD_NUM(Decimal128), NULL);
  Decimal128 minimum = {0}, maximum = {0};
  makeDecimal128(&minimum, -1, (uint64_t)INT64_MIN);
  makeDecimal128(&maximum, 0, INT64_MAX);
  if (ops->lt(&converted[0], &minimum, DECIMAL_WORD_NUM(Decimal128)) ||
      ops->gt(&converted[0], &maximum, DECIMAL_WORD_NUM(Decimal128))) {
    qError("TIMEDIFF result out of range, left:%" PRId64 " precision:%d right:%" PRId64 " precision:%d target:%d unit:%" PRId64,
           values[0], precisions[0], values[1], precisions[1], targetPrecision, unit);
    return TSDB_CODE_OUT_OF_RANGE;
  }
  *result = (int64_t)DECIMAL128_LOW_WORD(&converted[0]);
  return TSDB_CODE_SUCCESS;
}

int32_t timeDiffFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  int64_t timeUnit = -1, timePrec, timeVal[2] = {0};
  if (inputNum == 4) {
    GET_TYPED_DATA(timeUnit, int64_t, GET_PARAM_TYPE(&pInput[2]), pInput[2].columnData->pData,
                   typeGetTypeModFromColInfo(&pInput[2].columnData->info));
    GET_TYPED_DATA(timePrec, int64_t, GET_PARAM_TYPE(&pInput[3]), pInput[3].columnData->pData,
                   typeGetTypeModFromColInfo(&pInput[3].columnData->info));
  } else {
    GET_TYPED_DATA(timePrec, int64_t, GET_PARAM_TYPE(&pInput[2]), pInput[2].columnData->pData,
                   typeGetTypeModFromColInfo(&pInput[2].columnData->info));
  }

  int32_t numOfRows = TMAX(pInput[0].numOfRows, pInput[1].numOfRows);

  char *input[2];
  for (int32_t i = 0; i < numOfRows; ++i) {
    bool hasNull = false;
    int32_t precisions[2] = {(int32_t)timePrec, (int32_t)timePrec};
    for (int32_t k = 0; k < 2; ++k) {
      int32_t rowIdx = (pInput[k].numOfRows == numOfRows) ? i : 0;
      if (colDataIsNull_s(pInput[k].columnData, rowIdx)) {
        hasNull = true;
        break;
      }

      input[k] = colDataGetData(pInput[k].columnData, rowIdx);

      int32_t type = GET_PARAM_TYPE(&pInput[k]);
      if (IS_VAR_DATA_TYPE(type)) { /* datetime format strings */
        int32_t code = convertStringToTimestamp(type, input[k], timePrec, &timeVal[k], pInput->tz, pInput->charsetCxt);
        if (code != TSDB_CODE_SUCCESS) {
          hasNull = true;
          break;
        }
      } else if (type == TSDB_DATA_TYPE_TIMESTAMP) {
        GET_TYPED_DATA(timeVal[k], int64_t, type, input[k], typeGetTypeModFromColInfo(&pInput[k].columnData->info));
        precisions[k] = pInput[k].columnData->info.precision;
      } else if (type == TSDB_DATA_TYPE_BIGINT) { /* unix timestamp */
        GET_TYPED_DATA(timeVal[k], int64_t, type, input[k], typeGetTypeModFromColInfo(&pInput[k].columnData->info));
      }
    }

    if (hasNull) {
      colDataSetNULL(pOutput->columnData, i);
      continue;
    }

    int64_t result = 0;
    bool subtractionOverflow = (timeVal[1] > 0 && timeVal[0] < INT64_MIN + timeVal[1]) ||
                               (timeVal[1] < 0 && timeVal[0] > INT64_MAX + timeVal[1]);
    if (precisions[0] != timePrec || precisions[1] != timePrec || subtractionOverflow) {
      SCL_ERR_RET(timestampDiffWide(timeVal, precisions, timePrec, timeUnit, &result));
    } else {
      result = timeVal[0] - timeVal[1];
      if (timeUnit > 0) result /= timeUnit;
    }

    SCL_ERR_RET(colDataSetVal(pOutput->columnData, i, (char *)&result, false));
  }

  pOutput->numOfRows = numOfRows;

  return TSDB_CODE_SUCCESS;
}

int32_t nowFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  // Parameters are [fsp?] followed by the statement precision. NOW is normally rewritten
  // to the shared statement clock at translation; this runtime path keeps the same
  // truncation rule for any plan that still carries the function.
  SScalarParam *pPrecision = &pInput[inputNum - 1];
  int64_t       timePrec;
  GET_TYPED_DATA(timePrec, int64_t, GET_PARAM_TYPE(pPrecision), pPrecision->columnData->pData,
                 typeGetTypeModFromColInfo(&pPrecision->columnData->info));

  int64_t ts = taosGetTimestamp(timePrec);
  if (inputNum > 1) {
    SScalarParam *pFsp = &pInput[0];
    int64_t       fsp;
    GET_TYPED_DATA(fsp, int64_t, GET_PARAM_TYPE(pFsp), pFsp->columnData->pData,
                   typeGetTypeModFromColInfo(&pFsp->columnData->info));
    int32_t digits = 9;
    if (timePrec == TSDB_TIME_PRECISION_MILLI) {
      digits = 3;
    } else if (timePrec == TSDB_TIME_PRECISION_MICRO) {
      digits = 6;
    }
    int64_t quantum = 1;
    for (int32_t d = (int32_t)fsp; d < digits; ++d) quantum *= 10;
    if (quantum > 1) ts -= ts % quantum;
  }
  int32_t rows = pPrecision->numOfRows;
  for (int32_t i = 0; i < rows; ++i) {
    colDataSetInt64(pOutput->columnData, i, &ts);
  }
  pOutput->numOfRows = rows;
  return TSDB_CODE_SUCCESS;
}

int32_t todayFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  int64_t timePrec;
  GET_TYPED_DATA(timePrec, int64_t, GET_PARAM_TYPE(&pInput[0]), pInput[0].columnData->pData,
                 typeGetTypeModFromColInfo(&pInput[0].columnData->info));

  int64_t ts = taosGetTimestampToday(timePrec, pInput->tz);
  for (int32_t i = 0; i < pInput->numOfRows; ++i) {
    colDataSetInt64(pOutput->columnData, i, &ts);
  }
  pOutput->numOfRows = pInput->numOfRows;
  return TSDB_CODE_SUCCESS;
}

int32_t timezoneFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  char  output[TD_TIMEZONE_LEN + VARSTR_HEADER_SIZE] = {0};
  char *tmp = NULL;
  // Stored displays carry the abbreviation and offset of when they were
  // formatted; re-render them so they follow DST transitions.
  if (pInput->tz == NULL) {
    if (taosRefreshTimezoneStr(tsTimezoneStr, NULL, varDataVal(output)) != TSDB_CODE_SUCCESS) {
      (void)memcpy(varDataVal(output), tsTimezoneStr, TD_TIMEZONE_LEN);
    }
  } else {
    char *tzName = (char *)taosHashGet(pTimezoneNameMap, &pInput->tz, sizeof(timezone_t));
    if (tzName != NULL) {
      if (taosRefreshTimezoneStr(tzName, pInput->tz, varDataVal(output)) != TSDB_CODE_SUCCESS) {
        tstrncpy(varDataVal(output), tzName, TD_TIMEZONE_LEN);
      }
    } else {
      // pTimezoneNameMap is only populated on the client side; on taosd, fall back to
      // rebuilding the formatted string from the IANA name carried in pInput->tzName.
      if (pInput->tzName[0] != '\0') {
        time_t tx1 = taosGetTimestampSec();
        char   tmpBuf[TD_TIMEZONE_LEN] = {0};
        (void)taosFormatTimezoneStr(tx1, pInput->tzName, pInput->tz, tmpBuf);
        if (tmpBuf[0] != '\0') {
          tstrncpy(varDataVal(output), tmpBuf, TD_TIMEZONE_LEN);
        } else {
          tstrncpy(varDataVal(output), pInput->tzName, strlen(pInput->tzName) + 1);
        }
      } else {
        tzName = TZ_UNKNOWN;
        tstrncpy(varDataVal(output), tzName, strlen(tzName) + 1);
      }
    }
  }

  int32_t outLen = (int32_t)strlen(varDataVal(output));
  // The column width was sized at translation; a DST transition in between
  // can change the abbreviation length.
  int32_t maxLen = pOutput->columnData->info.bytes - VARSTR_HEADER_SIZE;
  if (maxLen > 0 && outLen > maxLen) {
    outLen = maxLen;
  }
  varDataSetLen(output, outLen);
  for (int32_t i = 0; i < pInput->numOfRows; ++i) {
    SCL_ERR_RET(colDataSetVal(pOutput->columnData, i, output, false));
  }
  pOutput->numOfRows = pInput->numOfRows;
  return TSDB_CODE_SUCCESS;
}

int32_t firstDayOfWeekFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  int64_t fdow = (pInput->firstDayOfWeek >= 0 && pInput->firstDayOfWeek <= 6) ? pInput->firstDayOfWeek :
                 tsFirstDayOfWeek;

  for (int32_t i = 0; i < pInput->numOfRows; ++i) {
    colDataSetInt64(pOutput->columnData, i, &fdow);
  }

  pOutput->numOfRows = pInput->numOfRows;
  return TSDB_CODE_SUCCESS;
}

int32_t weekdayFunctionImpl(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput, bool startFromZero) {
  int32_t type = GET_PARAM_TYPE(&pInput[0]);

  int64_t timePrec, timeVal = 0;

  GET_TYPED_DATA(timePrec, int64_t, GET_PARAM_TYPE(&pInput[1]), pInput[1].columnData->pData,
                 typeGetTypeModFromColInfo(&pInput[1].columnData->info));

  for (int32_t i = 0; i < pInput[0].numOfRows; ++i) {
    if (colDataIsNull_s(pInput[0].columnData, i)) {
      colDataSetNULL(pOutput->columnData, i);
      continue;
    }

    char *input = colDataGetData(pInput[0].columnData, i);

    if (IS_VAR_DATA_TYPE(type)) { /* datetime format strings */
      int32_t ret = convertStringToTimestamp(type, input, timePrec, &timeVal, pInput->tz, pInput->charsetCxt);
      if (ret != TSDB_CODE_SUCCESS) {
        colDataSetNULL(pOutput->columnData, i);
        continue;
      }
    } else if (type == TSDB_DATA_TYPE_BIGINT) { /* unix timestamp */
      GET_TYPED_DATA(timeVal, int64_t, type, input, typeGetTypeModFromColInfo(&pInput[0].columnData->info));
    } else if (type == TSDB_DATA_TYPE_TIMESTAMP) { /* timestamp column*/
      GET_TYPED_DATA(timeVal, int64_t, type, input, typeGetTypeModFromColInfo(&pInput[0].columnData->info));
    }
    struct STm tm;
    TAOS_CHECK_RETURN(taosTs2Tm(timeVal, timePrec, &tm, pInput->tz));
    int64_t ret = startFromZero ? (tm.tm.tm_wday + 6) % 7 : tm.tm.tm_wday + 1;
    colDataSetInt64(pOutput->columnData, i, &ret);
  }

  pOutput->numOfRows = pInput->numOfRows;

  return TSDB_CODE_SUCCESS;
}

int32_t weekdayFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  return weekdayFunctionImpl(pInput, inputNum, pOutput, true);
}

int32_t dayofweekFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  return weekdayFunctionImpl(pInput, inputNum, pOutput, false);
}

// calculate day number from 0000-00-00
static int32_t getDayNum(int32_t year, int32_t month, int32_t day) {
  int32_t delsum;
  int32_t temp;
  int32_t y = year;

  if (y == 0 && month == 0) {
    return 0;
  }

  delsum = 365 * y + 31 * (month - 1) + day;
  if (month <= 2)
    y--;
  else
    delsum -= (month * 4 + 23) / 10;
  temp = ((y / 100 + 1) * 3) / 4;
  return (delsum + y / 4 - temp);
}

static int32_t getDaysInYear(int32_t year) {
  return (((year % 100) == 0) ? ((year % 400) == 0) : ((year % 4) == 0)) ? 366 : 365;
}

static int32_t getWeekday(int32_t daynr, bool sundayFirstDay) { return (daynr + 5 + (sundayFirstDay ? 1 : 0)) % 7; }

static int32_t calculateWeekNum(struct tm date, int32_t weekFlag) {
  int32_t days;
  int32_t year = date.tm_year + 1900;
  int32_t month = date.tm_mon + 1;
  int32_t day = date.tm_mday;
  int32_t dayNum = getDayNum(year, month, day);
  int32_t firstDayNum = getDayNum(year, 1, 1);
  bool    mondayFirst = (weekFlag & WEEK_FLAG_MONDAY_FIRST);
  bool    weekStartFromOne = (weekFlag & WEEK_FLAG_FROM_ONE);
  bool    firstWeekday = (weekFlag & WEEK_FLAG_INCLUDE_FIRST_DAY);

  int32_t weekday = getWeekday(firstDayNum, !mondayFirst);
  if (month == 1 && day <= 7 - weekday) {
    if (!weekStartFromOne && ((firstWeekday && weekday != 0) || (!firstWeekday && weekday >= 4))) {
      return 0;
    }
    weekStartFromOne = true;
    days = getDaysInYear(--year);
    firstDayNum -= days;
    weekday = (weekday + 53 * 7 - days) % 7;
  }

  if ((firstWeekday && weekday != 0) || (!firstWeekday && weekday >= 4))
    days = dayNum - (firstDayNum + (7 - weekday));
  else
    days = dayNum - (firstDayNum - weekday);

  if (weekStartFromOne && days >= 52 * 7) {
    weekday = (weekday + getDaysInYear(year)) % 7;
    if ((!firstWeekday && weekday < 4) || (firstWeekday && weekday == 0)) {
      return 1;
    }
  }
  return days / 7 + 1;
}

static int32_t weekMode(int32_t mode) {
  return mode & WEEK_FLAG_MONDAY_FIRST ? mode : mode ^ WEEK_FLAG_INCLUDE_FIRST_DAY;
}

int32_t weekFunctionImpl(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput, int64_t prec, int32_t mode) {
  int32_t type = GET_PARAM_TYPE(&pInput[0]);

  int64_t timeVal = 0;

  for (int32_t i = 0; i < pInput[0].numOfRows; ++i) {
    if (colDataIsNull_s(pInput[0].columnData, i)) {
      colDataSetNULL(pOutput->columnData, i);
      continue;
    }

    char *input = colDataGetData(pInput[0].columnData, i);

    if (IS_VAR_DATA_TYPE(type)) { /* datetime format strings */
      int32_t ret = convertStringToTimestamp(type, input, prec, &timeVal, pInput->tz, pInput->charsetCxt);
      if (ret != TSDB_CODE_SUCCESS) {
        colDataSetNULL(pOutput->columnData, i);
        continue;
      }
    } else if (type == TSDB_DATA_TYPE_BIGINT) { /* unix timestamp */
      GET_TYPED_DATA(timeVal, int64_t, type, input, typeGetTypeModFromColInfo(&pInput[0].columnData->info));
    } else if (type == TSDB_DATA_TYPE_TIMESTAMP) { /* timestamp column*/
      GET_TYPED_DATA(timeVal, int64_t, type, input, typeGetTypeModFromColInfo(&pInput[0].columnData->info));
    }
    struct STm tm;
    SCL_ERR_RET(taosTs2Tm(timeVal, prec, &tm, pInput->tz));
    int64_t ret = calculateWeekNum(tm.tm, weekMode(mode));
    colDataSetInt64(pOutput->columnData, i, &ret);
  }

  pOutput->numOfRows = pInput->numOfRows;

  return TSDB_CODE_SUCCESS;
}

int32_t weekFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  int64_t timePrec;
  int32_t mode = 0;
  if (inputNum == 2) {
    GET_TYPED_DATA(timePrec, int64_t, GET_PARAM_TYPE(&pInput[1]), pInput[1].columnData->pData,
                   typeGetTypeModFromColInfo(&pInput[1].columnData->info));
    return weekFunctionImpl(pInput, inputNum, pOutput, timePrec, mode);
  } else {
    GET_TYPED_DATA(mode, int32_t, GET_PARAM_TYPE(&pInput[1]), pInput[1].columnData->pData,
                   typeGetTypeModFromColInfo(&pInput[1].columnData->info));
    GET_TYPED_DATA(timePrec, int64_t, GET_PARAM_TYPE(&pInput[2]), pInput[2].columnData->pData,
                   typeGetTypeModFromColInfo(&pInput[2].columnData->info));
    return weekFunctionImpl(pInput, inputNum, pOutput, timePrec, mode);
  }
}

int32_t weekofyearFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  int64_t timePrec;
  GET_TYPED_DATA(timePrec, int64_t, GET_PARAM_TYPE(&pInput[1]), pInput[1].columnData->pData,
                 typeGetTypeModFromColInfo(&pInput[1].columnData->info));
  /* WEEKOFYEAR is always equivalent to MySQL WEEK(date,3): Monday-first, ISO
   * week numbering.  It must not be affected by the firstDayOfWeek setting. */
  return weekFunctionImpl(pInput, inputNum, pOutput, timePrec, 3);
}

int32_t atanFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  return inputNum == 1 ? doScalarFunctionUnique(pInput, inputNum, pOutput, atan)
                       : doScalarFunctionUnique2(pInput, inputNum, pOutput, atan2);
}

int32_t sinFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  return doScalarFunctionUnique(pInput, inputNum, pOutput, sin);
}

int32_t cosFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  return doScalarFunctionUnique(pInput, inputNum, pOutput, cos);
}

int32_t tanFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  return doScalarFunctionUnique(pInput, inputNum, pOutput, tan);
}

int32_t cotFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  int32_t type = GET_PARAM_TYPE(pInput);
  SColumnInfoData *input = pInput->columnData;
  SColumnInfoData *output = pOutput->columnData;
  _getDoubleValue_fn_t getValueFn = NULL;
  if (!IS_DECIMAL_TYPE(type) && !IS_NULL_TYPE(type)) {
    SCL_ERR_RET(getVectorDoubleValueFn(type, &getValueFn));
  }

  for (int32_t row = 0; row < pInput->numOfRows; ++row) {
    if (IS_NULL_TYPE(type) || colDataIsNull_s(input, row)) {
      colDataSetNULL(output, row);
      continue;
    }
    double value = 0;
    if (IS_DECIMAL_TYPE(type)) {
      char text[64] = {0};
      if (input->info.precision == 0 || input->info.precision > TSDB_DECIMAL_MAX_PRECISION ||
          input->info.scale > input->info.precision) {
        SCL_ERR_RET(TSDB_CODE_INVALID_PARA);
      }
      SCL_ERR_RET(decimalToStr((const DecimalType *)colDataGetData(input, row), type, input->info.precision,
                               input->info.scale, text, sizeof(text)));
      text[sizeof(text) - 1] = '\0';
      value = taosStr2Double(text, NULL);
    } else {
      SCL_ERR_RET(getValueFn(input->pData, row, &value, pInput->charsetCxt));
    }
    if (value == 0.0) {
      SCL_ERR_RET(TSDB_CODE_OUT_OF_RANGE);
    }
    double result = 1.0 / tan(value);
    if (isinf(result) || isnan(result)) {
      colDataSetNULL(output, row);
    } else {
      ((double *)output->pData)[row] = result;
    }
  }
  pOutput->numOfRows = pInput->numOfRows;
  return TSDB_CODE_SUCCESS;
}

int32_t asinFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  return doScalarFunctionUnique(pInput, inputNum, pOutput, asin);
}

int32_t acosFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  return doScalarFunctionUnique(pInput, inputNum, pOutput, acos);
}

int32_t powFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  return doScalarFunctionUnique2(pInput, inputNum, pOutput, pow);
}

int32_t logFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  if (inputNum == 1) {
    return doScalarFunctionUnique(pInput, inputNum, pOutput, tlog);
  } else {
    return doScalarFunctionUnique2(pInput, inputNum, pOutput, tlog2);
  }
}

// Use the C library log2() rather than log(v)/log(2): the latter loses the last
// bit for powers of two (e.g. 29.000000000000004 instead of 29.0), which
// diverges from MySQL's LOG2(). NULL handling for 0/negative/NaN/Inf is done by
// doScalarFunctionUnique() via isinf()/isnan() checks.
static double tlogBase2(double value) { return log2(value); }

int32_t log2Function(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  return doScalarFunctionUnique(pInput, inputNum, pOutput, tlogBase2);
}

int32_t log10Function(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  return doScalarFunctionUnique(pInput, inputNum, pOutput, tlog10);
}

int32_t sqrtFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  return doScalarFunctionUnique(pInput, inputNum, pOutput, sqrt);
}

int32_t ceilFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  return doScalarFunction(pInput, inputNum, pOutput, ceilf, ceil);
}

int32_t floorFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  return doScalarFunction(pInput, inputNum, pOutput, floorf, floor);
}

int64_t scalarRandSeed(const SScalarParam *input, int32_t row) {
  int32_t i = input->numOfRows == 1 ? 0 : row;
  if (IS_NULL_TYPE(GET_PARAM_TYPE(input)) || colDataIsNull_s(input->columnData, i)) return INT64_MIN;
  int32_t seed;
  GET_TYPED_DATA(seed, int32_t, GET_PARAM_TYPE(input), colDataGetData(input->columnData, i),
                 typeGetTypeModFromColInfo(&input->columnData->info));
  return seed;
}

int32_t randFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  int32_t numOfRows = inputNum == 1 ? pInput[0].numOfRows : TMAX(pInput[0].numOfRows, pInput[1].numOfRows);
  for (int32_t i = 0; i < numOfRows; ++i) {
    // for constant seed, only set seed once
    if ((pInput[0].numOfRows == 1 && i == 0) || (pInput[0].numOfRows != 1)) {
      int64_t seed = scalarRandSeed(pInput, i);
      if (seed != INT64_MIN) taosSeedRand((int32_t)seed);
    }
    double random_value = (double)(taosRand() % RAND_MAX) / RAND_MAX;
    colDataSetDouble(pOutput->columnData, i, &random_value);
  }
  pOutput->numOfRows = numOfRows;
  return TSDB_CODE_SUCCESS;
}

int32_t sleepFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  int32_t numOfRows = pInput[0].numOfRows;
  if (numOfRows == 0) {
    pOutput->numOfRows = 0;
    return TSDB_CODE_SUCCESS;
  }

  for (int32_t i = 0; i < numOfRows; i++) {
    if (colDataIsNull_s(pInput[0].columnData, i)) {
      int32_t zero = 0;
      colDataSetInt32(pOutput->columnData, i, &zero);
      continue;
    }

    double sleepSec;
    GET_TYPED_DATA(sleepSec, double, GET_PARAM_TYPE(&pInput[0]), colDataGetData(pInput[0].columnData, i),
                   typeGetTypeModFromColInfo(&pInput[0].columnData->info));

    int32_t result = 0;
    if (sleepSec > 0) {
      int64_t totalMs = (int64_t)(TMIN(sleepSec, (double)(INT64_MAX / 1000 - 1)) * 1000);
      int64_t elapsed = 0;
      while (elapsed < totalMs) {
        if (gTaskScalarExtra.isTaskKilled && gTaskScalarExtra.isTaskKilled(gTaskScalarExtra.pTaskInfo)) {
          result = 1;
          break;
        }
        int32_t chunk = (int32_t)TMIN(100LL, totalMs - elapsed);
        taosMsleep(chunk);
        elapsed += chunk;
      }
    }
    colDataSetInt32(pOutput->columnData, i, &result);
  }

  pOutput->numOfRows = numOfRows;
  return TSDB_CODE_SUCCESS;
}

static double decimalFn(double val1, double val2, _double_fn fn) {
  if (val1 > DBL_MAX || val1 < -DBL_MAX) {
    return val1;
  }

  double scale = pow(10, val2);

  if (val2 < 0) {
    return fn(val1 * scale) / scale;
  } else {
    double scaled_number = val1 * scale;

    if (scaled_number > DBL_MAX || scaled_number < -DBL_MAX) {
      return val1;
    }

    return fn(scaled_number) / scale;
  }
}

static float decimalfFn(float val1, float val2, _float_fn fn) {
  if (val1 > FLT_MAX || val1 < -FLT_MAX) {
    return val1;
  }

  float scale = powf(10, val2);

  if (val2 < 0) {
    return fn(val1 * scale) / scale;
  } else {
    float scaled_number = val1 * scale;

    if (scaled_number > FLT_MAX || scaled_number < -FLT_MAX) {
      return val1;
    }

    return fn(scaled_number) / scale;
  }
}

static double roundFn(double val1, double val2) { return decimalFn(val1, val2, round); }

static float roundfFn(float val1, float val2) { return decimalfFn(val1, val2, roundf); }

static double truncFn(double val1, double val2) { return decimalFn(val1, val2, trunc); }

static float truncfFn(float val1, float val2) { return decimalfFn(val1, val2, truncf); }

static int32_t doScalarFunction2(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput, _float_fn_2 f1,
                                 _double_fn_2 d1) {
  SColumnInfoData     *pInputData[2];
  SColumnInfoData     *pOutputData = pOutput->columnData;
  _getDoubleValue_fn_t getValueFn[2];

  for (int32_t i = 0; i < inputNum; ++i) {
    pInputData[i] = pInput[i].columnData;
    SCL_ERR_RET(getVectorDoubleValueFn(GET_PARAM_TYPE(&pInput[i]), &getValueFn[i]));
  }

  bool hasNullType = (IS_NULL_TYPE(GET_PARAM_TYPE(&pInput[0])) || IS_NULL_TYPE(GET_PARAM_TYPE(&pInput[1])));

  int32_t numOfRows = TMAX(pInput[0].numOfRows, pInput[1].numOfRows);
  for (int32_t i = 0; i < numOfRows; ++i) {
    int32_t colIdx1 = (pInput[0].numOfRows == 1) ? 0 : i;
    int32_t colIdx2 = (pInput[1].numOfRows == 1) ? 0 : i;
    if (colDataIsNull_s(pInputData[0], colIdx1) || colDataIsNull_s(pInputData[1], colIdx2) || hasNullType) {
      colDataSetNULL(pOutputData, i);
      continue;
    }
    double in2;
    GET_TYPED_DATA(in2, double, GET_PARAM_TYPE(&pInput[1]), colDataGetData(pInputData[1], colIdx2),
                   typeGetTypeModFromColInfo(&pInputData[1]->info));
    switch (GET_PARAM_TYPE(&pInput[0])) {
      case TSDB_DATA_TYPE_DOUBLE: {
        double *in = (double *)pInputData[0]->pData;
        double *out = (double *)pOutputData->pData;
        double  result = d1(in[colIdx1], in2);
        if (isinf(result) || isnan(result)) {
          colDataSetNULL(pOutputData, i);
        } else {
          out[i] = result;
        }
        break;
      }
      case TSDB_DATA_TYPE_FLOAT: {
        float *in = (float *)pInputData[0]->pData;
        float *out = (float *)pOutputData->pData;
        float  result = f1(in[colIdx1], (float)in2);
        if (isinf(result) || isnan(result)) {
          colDataSetNULL(pOutputData, i);
        } else {
          out[i] = result;
        }
        break;
      }
      case TSDB_DATA_TYPE_TINYINT: {
        int8_t *in = (int8_t *)pInputData[0]->pData;
        int8_t *out = (int8_t *)pOutputData->pData;
        int8_t  result = (int8_t)d1((double)in[colIdx1], in2);
        out[i] = result;
        break;
      }
      case TSDB_DATA_TYPE_SMALLINT: {
        int16_t *in = (int16_t *)pInputData[0]->pData;
        int16_t *out = (int16_t *)pOutputData->pData;
        int16_t  result = (int16_t)d1((double)in[colIdx1], in2);
        out[i] = result;
        break;
      }
      case TSDB_DATA_TYPE_INT: {
        int32_t *in = (int32_t *)pInputData[0]->pData;
        int32_t *out = (int32_t *)pOutputData->pData;
        int32_t  result = (int32_t)d1((double)in[colIdx1], in2);
        out[i] = result;
        break;
      }
      case TSDB_DATA_TYPE_BIGINT: {
        int64_t *in = (int64_t *)pInputData[0]->pData;
        int64_t *out = (int64_t *)pOutputData->pData;
        int64_t  result = (int64_t)d1((double)in[colIdx1], in2);
        out[i] = result;
        break;
      }
      case TSDB_DATA_TYPE_UTINYINT: {
        uint8_t *in = (uint8_t *)pInputData[0]->pData;
        uint8_t *out = (uint8_t *)pOutputData->pData;
        uint8_t  result = (uint8_t)d1((double)in[colIdx1], in2);
        out[i] = result;
        break;
      }
      case TSDB_DATA_TYPE_USMALLINT: {
        uint16_t *in = (uint16_t *)pInputData[0]->pData;
        uint16_t *out = (uint16_t *)pOutputData->pData;
        uint16_t  result = (uint16_t)d1((double)in[colIdx1], in2);
        out[i] = result;
        break;
      }
      case TSDB_DATA_TYPE_UINT: {
        uint32_t *in = (uint32_t *)pInputData[0]->pData;
        uint32_t *out = (uint32_t *)pOutputData->pData;
        uint32_t  result = (uint32_t)d1((double)in[colIdx1], in2);
        out[i] = result;
        break;
      }
      case TSDB_DATA_TYPE_UBIGINT: {
        uint64_t *in = (uint64_t *)pInputData[0]->pData;
        uint64_t *out = (uint64_t *)pOutputData->pData;
        uint64_t  result = (uint64_t)d1((double)in[colIdx1], in2);
        out[i] = result;
        break;
      }
    }
  }

  pOutput->numOfRows = numOfRows;
  return TSDB_CODE_SUCCESS;
}

// Read D for one row. The caller resolves broadcast, so pIsNull only reports
// NULL values and unsupported D types.
static int32_t sclGetRoundD(SScalarParam* pD, int32_t idx, bool* pIsNull) {
  *pIsNull = false;
  if (pD == NULL || IS_NULL_TYPE(GET_PARAM_TYPE(pD))) {
    *pIsNull = true;
    return 0;
  }
  if (colDataIsNull_s(pD->columnData, idx)) {
    *pIsNull = true;
    return 0;
  }
  int8_t      type = GET_PARAM_TYPE(pD);
  const void* data = colDataGetData(pD->columnData, idx);
  int64_t     value = 0;
  if (IS_DECIMAL_TYPE(type)) {
    uint8_t prec = (uint8_t)GET_PARAM_PRECISON(pD);
    if (prec == 0) {
      prec = GET_DEICMAL_MAX_PRECISION(type);
    }
    value = decimalToInt64(data, type, prec, (uint8_t)GET_PARAM_SCALE(pD));
  } else {
    double dv = 0;
    GET_TYPED_DATA(dv, double, type, data, typeGetTypeModFromColInfo(&pD->columnData->info));
    // Clamp before narrowing: NaN fails both comparisons, infinities and huge
    // unsigned values are saturated, so the cast stays well-defined.
    if (dv > 30.0) {
      value = 30;
    } else if (dv < -30.0) {
      value = -30;
    } else if (dv == dv) {
      value = (int64_t)dv;
    }
  }
  value = TMIN(TMAX(value, -30LL), 30LL);
  return (int32_t)value;
}

// DECIMAL inputs never go through the double conversion path: it would lose
// precision for 38-digit values and change the .5 boundary semantics.
static int32_t roundDecimalFunction(SScalarParam* pInput, int32_t inputNum, SScalarParam* pOutput) {
  SScalarParam* pD = (inputNum == 2) ? &pInput[1] : NULL;
  int32_t       numOfRows = (pD == NULL) ? pInput->numOfRows : TMAX(pInput->numOfRows, pD->numOfRows);
  int8_t        inType = GET_PARAM_TYPE(pInput);
  int8_t        outType = GET_PARAM_TYPE(pOutput);
  uint8_t       inScale = (uint8_t)GET_PARAM_SCALE(pInput);
  uint8_t       outPrec = (uint8_t)GET_PARAM_PRECISON(pOutput);
  uint8_t       outScale = (uint8_t)GET_PARAM_SCALE(pOutput);

  for (int32_t i = 0; i < numOfRows; ++i) {
    int32_t xIdx = (pInput->numOfRows == 1) ? 0 : i;
    if (colDataIsNull_s(pInput->columnData, xIdx)) {
      colDataSetNULL(pOutput->columnData, i);
      continue;
    }
    bool    dNull = false;
    int32_t d = 0;
    if (pD != NULL) {
      // Resolve broadcast here so X and D each use their own row mapping;
      // one side can be a constant while the other has multiple rows.
      int32_t dIdx = (pD->numOfRows == 1) ? 0 : i;
      d = sclGetRoundD(pD, dIdx, &dNull);
      if (dNull) {
        colDataSetNULL(pOutput->columnData, i);
        continue;
      }
    }
    if (d >= inScale && outScale == inScale) {
      // translateRound only changes the declared scale for a constant D, and
      // in that case d < inScale. With a non-constant D the scales are equal,
      // so copying the stored value keeps both the value and its scale.
      colDataSetVal(pOutput->columnData, i,
                    (const char*)colDataGetData(pInput->columnData, xIdx), false);
      continue;
    }

    // If the scales ever differ, round to the declared output scale instead of
    // copying an unscaled value into a column with a different scale.
    int32_t    targetScale = (d >= inScale) ? (int32_t)outScale : d;
    Decimal128 result = DECIMAL128_ZERO;
    int32_t    code = decimalRound(colDataGetData(pInput->columnData, xIdx), inType,
                                   inScale, targetScale, outPrec, outScale, &result);
    if (code != TSDB_CODE_SUCCESS) {
      sclWarn("ROUND decimal failed, inType:%d scale:%d d:%d targetScale:%d outPrec:%d outScale:%d code:%d",
              inType, inScale, d, targetScale, outPrec, outScale, code);
      colDataSetNULL(pOutput->columnData, i);
      continue;
    }
    if (outType == TSDB_DATA_TYPE_DECIMAL64) {
      // decimalRound validates the result against outPrecision (<= 38), but a
      // DECIMAL64 column can only hold 18 digits. translateRound enforces that
      // for constant D; check it here too so a malformed typeMod cannot make
      // the low-word cast below silently truncate the high word.
      if (outPrec > TSDB_DECIMAL64_MAX_PRECISION) {
        sclWarn("ROUND decimal64 precision overflow, outPrec:%d outScale:%d", outPrec, outScale);
        colDataSetNULL(pOutput->columnData, i);
        continue;
      }
      Decimal64 dec64 = DECIMAL64_ZERO;
      DECIMAL64_SET_VALUE(&dec64, DECIMAL128_LOW_WORD(&result));
      colDataSetVal(pOutput->columnData, i, (const char*)&dec64, false);
    } else {
      colDataSetVal(pOutput->columnData, i, (const char*)&result, false);
    }
  }
  pOutput->numOfRows = numOfRows;
  return TSDB_CODE_SUCCESS;
}

int32_t roundFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  if (IS_DECIMAL_TYPE(GET_PARAM_TYPE(&pInput[0]))) {
    return roundDecimalFunction(pInput, inputNum, pOutput);
  }
  if (inputNum == 1) {
    return doScalarFunction(pInput, inputNum, pOutput, roundf, round);
  } else {
    return doScalarFunction2(pInput, inputNum, pOutput, roundfFn, roundFn);
  }
}

int32_t truncFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  return doScalarFunction2(pInput, inputNum, pOutput, truncfFn, truncFn);
}

int32_t piFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  double_t value = M_PI;
  for (int32_t i = 0; i < pInput->numOfRows; ++i) {
    colDataSetDouble(pOutput->columnData, i, &value);
  }
  pOutput->numOfRows = pInput->numOfRows;
  return TSDB_CODE_SUCCESS;
}

int32_t expFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  return doScalarFunctionUnique(pInput, inputNum, pOutput, exp);
}

int32_t lnFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  return doScalarFunctionUnique(pInput, inputNum, pOutput, tlog);
}

int32_t modFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  if (IS_DECIMAL_TYPE(GET_PARAM_TYPE(&pInput[0])) || IS_DECIMAL_TYPE(GET_PARAM_TYPE(&pInput[1]))) {
    if (IS_NULL_TYPE(GET_PARAM_TYPE(&pInput[0])) || IS_NULL_TYPE(GET_PARAM_TYPE(&pInput[1]))) {
      pOutput->numOfRows = TMAX(pInput[0].numOfRows, pInput[1].numOfRows);
      colDataSetNNULL(pOutput->columnData, 0, pOutput->numOfRows);
      return TSDB_CODE_SUCCESS;
    }
    // Share the operator's decimal and mixed floating-point execution paths.
    return getBinScalarOperatorFn(OP_TYPE_REM)(&pInput[0], &pInput[1], pOutput, TSDB_ORDER_ASC);
  }
  return doScalarFunctionUnique2(pInput, inputNum, pOutput, fmod);
}

int32_t degreesFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  return doScalarFunctionUnique(pInput, inputNum, pOutput, degrees);
}

int32_t radiansFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  return doScalarFunctionUnique(pInput, inputNum, pOutput, radians);
}

int32_t lowerFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
#ifdef WINDOWS
  return doCaseConvFunction(pInput, inputNum, pOutput, towlower);
#else
  return doCaseConvFunction(pInput, inputNum, pOutput, tolower);
#endif
}

int32_t upperFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
#ifdef WINDOWS
  return doCaseConvFunction(pInput, inputNum, pOutput, towupper);
#else
  return doCaseConvFunction(pInput, inputNum, pOutput, toupper);
#endif
}

int32_t ltrimFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  return doTrimFunction(pInput, inputNum, pOutput, tltrimspace, tltrim);
}

int32_t rtrimFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  return doTrimFunction(pInput, inputNum, pOutput, trtrimspace, tltrim);
}

int32_t lengthFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  return doLengthFunction(pInput, inputNum, pOutput, tlength);
}

int32_t charLengthFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  return doLengthFunction(pInput, inputNum, pOutput, tcharlength);
}

int32_t bitLengthFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  return doLengthFunction(pInput, inputNum, pOutput, tbitlength);
}

bool getTimePseudoFuncEnv(SFunctionNode *UNUSED_PARAM(pFunc), SFuncExecEnv *pEnv) {
  pEnv->calcMemSize = sizeof(int64_t);
  return true;
}

bool getMarkPseudoFuncEnv(SFunctionNode *UNUSED_PARAM(pFunc), SFuncExecEnv *pEnv) {
  pEnv->calcMemSize = sizeof(int32_t);
  return true;
}

#ifdef BUILD_NO_CALL
int32_t qStartTsFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  colDataSetInt64(pOutput->columnData, pOutput->numOfRows, (int64_t *)colDataGetData(pInput->columnData, 0));
  return TSDB_CODE_SUCCESS;
}

int32_t qEndTsFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  colDataSetInt64(pOutput->columnData, pOutput->numOfRows, (int64_t *)colDataGetData(pInput->columnData, 1));
  return TSDB_CODE_SUCCESS;
}
#endif

int32_t winDurFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  colDataSetInt64(pOutput->columnData, pOutput->numOfRows, (int64_t *)colDataGetData(pInput->columnData, 2));
  return TSDB_CODE_SUCCESS;
}

int32_t winStartTsFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  colDataSetInt64(pOutput->columnData, pOutput->numOfRows, (int64_t *)colDataGetData(pInput->columnData, 3));
  return TSDB_CODE_SUCCESS;
}

int32_t winEndTsFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  colDataSetInt64(pOutput->columnData, pOutput->numOfRows, (int64_t *)colDataGetData(pInput->columnData, 4));
  return TSDB_CODE_SUCCESS;
}

int32_t anomalyCheckMarkFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  int32_t p = *(int64_t *)colDataGetData(pInput->columnData, 5);
  colDataSetInt32(pOutput->columnData, pOutput->numOfRows, (int32_t *)&p);
  return TSDB_CODE_SUCCESS;
}

int32_t isWinFilledFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  int8_t data = 0;
  colDataSetInt8(pOutput->columnData, pOutput->numOfRows, &data);
  return TSDB_CODE_SUCCESS;
}

int32_t qPseudoTagFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  char*       p = NULL;
  const char* tbName = NULL;
  int32_t     numOfRows = 0;
  char        tbNameBuf[TSDB_TABLE_FNAME_LEN + VARSTR_HEADER_SIZE] = {0};

  if (inputNum > 0 && pInput != NULL) {
    numOfRows = pInput->numOfRows;
    if (pInput->columnData != NULL) {
      p = colDataGetData(pInput->columnData, 0);
    } else if (pInput->param != NULL) {
      tbName = (const char*)pInput->param;
    }
  }

  if (tbName == NULL && pOutput != NULL && pOutput->param != NULL) {
    tbName = (const char*)pOutput->param;
  }
  if (numOfRows <= 0 && pOutput != NULL) {
    numOfRows = pOutput->numOfRows;
  }

  if (p == NULL && tbName != NULL) {
    STR_TO_VARSTR(tbNameBuf, tbName);
    p = tbNameBuf;
  }

  if (p == NULL || numOfRows <= 0) {
    qError("qPseudoTagFunction invalid inputNum:%d inRows:%d outRows:%d inParam:%p outParam:%p tbName:%s",
           inputNum, pInput ? pInput->numOfRows : -1, pOutput ? pOutput->numOfRows : -1,
           pInput ? pInput->param : NULL, pOutput ? pOutput->param : NULL,
           tbName ? tbName : "(null)");
    return TSDB_CODE_QRY_INVALID_INPUT;
  }

  int32_t code = colDataSetNItems(pOutput->columnData, pOutput->numOfRows, p, numOfRows, 1, true);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }

  pOutput->numOfRows += numOfRows;
  return TSDB_CODE_SUCCESS;
}

/** Aggregation functions **/
int32_t countScalarFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  SColumnInfoData *pInputData = pInput->columnData;
  SColumnInfoData *pOutputData = pOutput->columnData;
  int32_t          code = TSDB_CODE_SUCCESS;

  code = colInfoDataEnsureCapacity(pOutputData, 1, false);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }

  int64_t *out = (int64_t *)pOutputData->pData;
  *out = 0;
  for (int32_t i = 0; i < pInput->numOfRows; ++i) {
    if (colDataIsNull_s(pInputData, i)) {
      continue;
    }
    (*out)++;
  }

  pOutput->numOfRows = 1;
  return TSDB_CODE_SUCCESS;
}

// Single-group bitwise aggregate used by the scalar (constant input, no FROM) execution path.
// The supported-type check, the neutral value, the bitwise combination and the function name are
// shared with the vectorized aggregate path through functionMgt.h.
static int32_t bitsAggScalarImpl(SScalarParam *pInput, SScalarParam *pOutput, EFunctionType funcType) {
  if (!fmBitsAggIsSupported(funcType)) {
    return TSDB_CODE_FUNC_FUNTION_PARA_TYPE;
  }

  SColumnInfoData *pInputData = pInput != NULL ? pInput->columnData : NULL;
  SColumnInfoData *pOutputData = pOutput->columnData;
  int32_t          numOfRows = pInput != NULL ? pInput->numOfRows : 0;
  int32_t          type = pInputData != NULL ? pInputData->info.type : TSDB_DATA_TYPE_NULL;
  int32_t          code = colInfoDataEnsureCapacity(pOutputData, 1, false);
  SCL_ERR_RET(code);

  if (pInputData == NULL || IS_NULL_TYPE(type)) {
    uint64_t bits = fmBitsAggNeutralValue(funcType);
    code = colDataSetVal(pOutputData, 0, (const char *)&bits, false);
    SCL_ERR_RET(code);
    pOutput->numOfRows = 1;
    return TSDB_CODE_SUCCESS;
  }

  if (type == TSDB_DATA_TYPE_VARBINARY || IS_STR_DATA_BLOB(type)) {
    int32_t  headerSize = IS_STR_DATA_BLOB(type) ? (int32_t)BLOBSTR_HEADER_SIZE : (int32_t)VARSTR_HEADER_SIZE;
    uint8_t *buf = NULL;
    int32_t  len = 0;

    for (int32_t i = 0; i < numOfRows; ++i) {
      if (colDataIsNull_s(pInputData, i)) {
        continue;
      }

      char    *data = colDataGetData(pInputData, i);
      int32_t  curLen = IS_STR_DATA_BLOB(type) ? (int32_t)blobDataLen((void *)data) : (int32_t)varDataLen(data);
      uint8_t *value = (uint8_t *)data + headerSize;

      if (buf == NULL) {
        buf = taosMemoryMalloc(curLen > 0 ? curLen : 1);
        if (buf == NULL) {
          return terrno;
        }
        len = curLen;
        if (curLen > 0) {
          (void)memcpy(buf, value, curLen);
        }
        continue;
      }

      if (curLen != len) {
        taosMemoryFree(buf);
        qError("%s: binary operands of bitwise operators must be of equal length, lengths %d and %d",
               fmBitsAggFuncName(funcType), len, curLen);
        return TSDB_CODE_FUNC_FUNTION_PARA_VALUE;
      }

      for (int32_t j = 0; j < len; ++j) {
        buf[j] = (uint8_t)fmBitsAggCombine(buf[j], value[j], funcType);
      }
    }

    // Binary mode has no neutral value: without a non-NULL input the length is unknown, so the
    // result is NULL.
    code = varColSetVarData(pOutputData, 0, (const char *)buf, len, buf == NULL);
    taosMemoryFree(buf);
    SCL_ERR_RET(code);
  } else if (IS_INTEGER_TYPE(type) || type == TSDB_DATA_TYPE_BOOL) {
    int32_t  typeMod = typeGetTypeModFromColInfo(&pInputData->info);
    uint64_t bits = fmBitsAggNeutralValue(funcType);
    for (int32_t i = 0; i < numOfRows; ++i) {
      if (colDataIsNull_s(pInputData, i)) {
        continue;
      }

      uint64_t value = 0;
      GET_TYPED_DATA(value, uint64_t, type, colDataGetData(pInputData, i), typeMod);
      bits = fmBitsAggCombine(bits, value, funcType);
    }

    code = colDataSetVal(pOutputData, 0, (const char *)&bits, false);
    SCL_ERR_RET(code);
  } else {
    return TSDB_CODE_FUNC_FUNTION_PARA_TYPE;
  }

  pOutput->numOfRows = 1;
  return TSDB_CODE_SUCCESS;
}

int32_t bitAndScalarFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  return bitsAggScalarImpl(pInput, pOutput, FUNCTION_TYPE_BIT_AND);
}

int32_t bitOrScalarFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  return bitsAggScalarImpl(pInput, pOutput, FUNCTION_TYPE_BIT_OR);
}

int32_t bitXorScalarFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  return bitsAggScalarImpl(pInput, pOutput, FUNCTION_TYPE_BIT_XOR);
}

int32_t sumScalarFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  SColumnInfoData *pInputData = pInput->columnData;
  SColumnInfoData *pOutputData = pOutput->columnData;

  int32_t type = GET_PARAM_TYPE(pInput);
  bool    hasNull = false;
  for (int32_t i = 0; i < pInput->numOfRows; ++i) {
    if (colDataIsNull_s(pInputData, i)) {
      hasNull = true;
      break;
    }

    if (IS_SIGNED_NUMERIC_TYPE(type) || type == TSDB_DATA_TYPE_BOOL) {
      int64_t *out = (int64_t *)pOutputData->pData;
      if (type == TSDB_DATA_TYPE_TINYINT || type == TSDB_DATA_TYPE_BOOL) {
        int8_t *in = (int8_t *)pInputData->pData;
        *out += in[i];
      } else if (type == TSDB_DATA_TYPE_SMALLINT) {
        int16_t *in = (int16_t *)pInputData->pData;
        *out += in[i];
      } else if (type == TSDB_DATA_TYPE_INT) {
        int32_t *in = (int32_t *)pInputData->pData;
        *out += in[i];
      } else if (type == TSDB_DATA_TYPE_BIGINT) {
        int64_t *in = (int64_t *)pInputData->pData;
        *out += in[i];
      }
    } else if (IS_UNSIGNED_NUMERIC_TYPE(type)) {
      uint64_t *out = (uint64_t *)pOutputData->pData;
      if (type == TSDB_DATA_TYPE_UTINYINT) {
        uint8_t *in = (uint8_t *)pInputData->pData;
        *out += in[i];
      } else if (type == TSDB_DATA_TYPE_USMALLINT) {
        uint16_t *in = (uint16_t *)pInputData->pData;
        *out += in[i];
      } else if (type == TSDB_DATA_TYPE_UINT) {
        uint32_t *in = (uint32_t *)pInputData->pData;
        *out += in[i];
      } else if (type == TSDB_DATA_TYPE_UBIGINT) {
        uint64_t *in = (uint64_t *)pInputData->pData;
        *out += in[i];
      }
    } else if (IS_FLOAT_TYPE(type)) {
      double *out = (double *)pOutputData->pData;
      if (type == TSDB_DATA_TYPE_FLOAT) {
        float *in = (float *)pInputData->pData;
        *out += in[i];
      } else if (type == TSDB_DATA_TYPE_DOUBLE) {
        double *in = (double *)pInputData->pData;
        *out += in[i];
      }
    } else if (type == TSDB_DATA_TYPE_DECIMAL) {
      Decimal128 *pOut = (Decimal128 *)pOutputData->pData;
      if (type == TSDB_DATA_TYPE_DECIMAL64) {
        const Decimal64   *pIn = (Decimal64 *)pInputData->pData;
        const SDecimalOps *pOps = getDecimalOps(type);
        pOps->add(pOut, pIn + i, DECIMAL_WORD_NUM(Decimal64));
      } else if (type == TSDB_DATA_TYPE_DECIMAL) {
        const Decimal128  *pIn = (Decimal128 *)pInputData->pData;
        const SDecimalOps *pOps = getDecimalOps(type);
        pOps->add(pOut, pIn + i, DECIMAL_WORD_NUM(Decimal128));
      }
    }
  }

  if (hasNull) {
    colDataSetNULL(pOutputData, 0);
  }

  pOutput->numOfRows = 1;
  return TSDB_CODE_SUCCESS;
}

static int32_t doMinMaxScalarFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput, bool isMinFunc) {
  SColumnInfoData *pInputData = pInput->columnData;
  SColumnInfoData *pOutputData = pOutput->columnData;

  int32_t type = GET_PARAM_TYPE(pInput);

  bool hasNull = false;
  if (isMinFunc) {
    SET_TYPED_DATA_MAX(pOutputData->pData, type);
  } else {
    SET_TYPED_DATA_MIN(pOutputData->pData, type);
  }

  for (int32_t i = 0; i < pInput->numOfRows; ++i) {
    if (colDataIsNull_s(pInputData, i)) {
      hasNull = true;
      break;
    }

    switch (type) {
      case TSDB_DATA_TYPE_BOOL:
      case TSDB_DATA_TYPE_TINYINT: {
        int8_t *in = (int8_t *)pInputData->pData;
        int8_t *out = (int8_t *)pOutputData->pData;
        if ((in[i] > *out) ^ isMinFunc) {
          *out = in[i];
        }
        break;
      }
      case TSDB_DATA_TYPE_SMALLINT: {
        int16_t *in = (int16_t *)pInputData->pData;
        int16_t *out = (int16_t *)pOutputData->pData;
        if ((in[i] > *out) ^ isMinFunc) {
          *out = in[i];
        }
        break;
      }
      case TSDB_DATA_TYPE_INT: {
        int32_t *in = (int32_t *)pInputData->pData;
        int32_t *out = (int32_t *)pOutputData->pData;
        if ((in[i] > *out) ^ isMinFunc) {
          *out = in[i];
        }
        break;
      }
      case TSDB_DATA_TYPE_BIGINT:
      case TSDB_DATA_TYPE_TIMESTAMP: {
        int64_t *in = (int64_t *)pInputData->pData;
        int64_t *out = (int64_t *)pOutputData->pData;
        if ((in[i] > *out) ^ isMinFunc) {
          *out = in[i];
        }
        break;
      }
      case TSDB_DATA_TYPE_UTINYINT: {
        uint8_t *in = (uint8_t *)pInputData->pData;
        uint8_t *out = (uint8_t *)pOutputData->pData;
        if ((in[i] > *out) ^ isMinFunc) {
          *out = in[i];
        }
        break;
      }
      case TSDB_DATA_TYPE_USMALLINT: {
        uint16_t *in = (uint16_t *)pInputData->pData;
        uint16_t *out = (uint16_t *)pOutputData->pData;
        if ((in[i] > *out) ^ isMinFunc) {
          *out = in[i];
        }
        break;
      }
      case TSDB_DATA_TYPE_UINT: {
        uint32_t *in = (uint32_t *)pInputData->pData;
        uint32_t *out = (uint32_t *)pOutputData->pData;
        if ((in[i] > *out) ^ isMinFunc) {
          *out = in[i];
        }
        break;
      }
      case TSDB_DATA_TYPE_UBIGINT: {
        uint64_t *in = (uint64_t *)pInputData->pData;
        uint64_t *out = (uint64_t *)pOutputData->pData;
        if ((in[i] > *out) ^ isMinFunc) {
          *out = in[i];
        }
        break;
      }
      case TSDB_DATA_TYPE_FLOAT: {
        float *in = (float *)pInputData->pData;
        float *out = (float *)pOutputData->pData;
        if ((in[i] > *out) ^ isMinFunc) {
          *out = in[i];
        }
        break;
      }
      case TSDB_DATA_TYPE_DOUBLE: {
        double *in = (double *)pInputData->pData;
        double *out = (double *)pOutputData->pData;
        if ((in[i] > *out) ^ isMinFunc) {
          *out = in[i];
        }
        break;
      }
      case TSDB_DATA_TYPE_DECIMAL64: {
        Decimal64         *p1 = (Decimal64 *)pInputData->pData;
        Decimal64         *p2 = (Decimal64 *)pOutputData->pData;
        const SDecimalOps *pOps = getDecimalOps(type);
        if (pOps->gt(p1 + i, p2, DECIMAL_WORD_NUM(Decimal64)) ^ isMinFunc) {
          *p2 = p1[i];
        }
        break;
      }
      case TSDB_DATA_TYPE_DECIMAL: {
        Decimal128        *p1 = (Decimal128 *)pInputData->pData;
        Decimal128        *p2 = (Decimal128 *)pOutputData->pData;
        const SDecimalOps *pOps = getDecimalOps(type);
        if (pOps->gt(p1 + i, p2, DECIMAL_WORD_NUM(Decimal128)) ^ isMinFunc) {
          *p2 = p1[i];
        }
        break;
      }
    }
  }

  if (hasNull) {
    colDataSetNULL(pOutputData, 0);
  }

  pOutput->numOfRows = 1;
  return TSDB_CODE_SUCCESS;
}

int32_t minScalarFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  return doMinMaxScalarFunction(pInput, inputNum, pOutput, true);
}

int32_t maxScalarFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  return doMinMaxScalarFunction(pInput, inputNum, pOutput, false);
}

int32_t avgScalarFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  SColumnInfoData *pInputData = pInput->columnData;
  SColumnInfoData *pOutputData = pOutput->columnData;

  int32_t type = GET_PARAM_TYPE(pInput);
  int64_t count = 0;
  bool    hasNull = false;

  for (int32_t i = 0; i < pInput->numOfRows; ++i) {
    if (colDataIsNull_s(pInputData, i)) {
      hasNull = true;
      break;
    }

    switch (type) {
      case TSDB_DATA_TYPE_TINYINT: {
        int8_t  *in = (int8_t *)pInputData->pData;
        int64_t *out = (int64_t *)pOutputData->pData;
        *out += in[i];
        count++;
        break;
      }
      case TSDB_DATA_TYPE_SMALLINT: {
        int16_t *in = (int16_t *)pInputData->pData;
        int64_t *out = (int64_t *)pOutputData->pData;
        *out += in[i];
        count++;
        break;
      }
      case TSDB_DATA_TYPE_INT: {
        int32_t *in = (int32_t *)pInputData->pData;
        int64_t *out = (int64_t *)pOutputData->pData;
        *out += in[i];
        count++;
        break;
      }
      case TSDB_DATA_TYPE_BIGINT: {
        int64_t *in = (int64_t *)pInputData->pData;
        int64_t *out = (int64_t *)pOutputData->pData;
        *out += in[i];
        count++;
        break;
      }
      case TSDB_DATA_TYPE_UTINYINT: {
        uint8_t  *in = (uint8_t *)pInputData->pData;
        uint64_t *out = (uint64_t *)pOutputData->pData;
        *out += in[i];
        count++;
        break;
      }
      case TSDB_DATA_TYPE_USMALLINT: {
        uint16_t *in = (uint16_t *)pInputData->pData;
        uint64_t *out = (uint64_t *)pOutputData->pData;
        *out += in[i];
        count++;
        break;
      }
      case TSDB_DATA_TYPE_UINT: {
        uint32_t *in = (uint32_t *)pInputData->pData;
        uint64_t *out = (uint64_t *)pOutputData->pData;
        *out += in[i];
        count++;
        break;
      }
      case TSDB_DATA_TYPE_UBIGINT: {
        uint64_t *in = (uint64_t *)pInputData->pData;
        uint64_t *out = (uint64_t *)pOutputData->pData;
        *out += in[i];
        count++;
        break;
      }
      case TSDB_DATA_TYPE_FLOAT: {
        float  *in = (float *)pInputData->pData;
        double *out = (double *)pOutputData->pData;
        *out += in[i];
        count++;
        break;
      }
      case TSDB_DATA_TYPE_DOUBLE: {
        double *in = (double *)pInputData->pData;
        double *out = (double *)pOutputData->pData;
        *out += in[i];
        count++;
        break;
      }
      case TSDB_DATA_TYPE_DECIMAL64: {
        const Decimal64   *in = (Decimal64 *)pInputData->pData;
        Decimal128        *out = (Decimal128 *)pOutputData->pData;
        const SDecimalOps *pOps = getDecimalOps(type);
        // check overflow
        pOps->add(out, in + i, DECIMAL_WORD_NUM(Decimal64));
        count++;
      } break;
      case TSDB_DATA_TYPE_DECIMAL: {
        const Decimal128  *in = (Decimal128 *)pInputData->pData;
        Decimal128        *out = (Decimal128 *)pOutputData->pData;
        const SDecimalOps *pOps = getDecimalOps(type);
        // check overflow
        pOps->add(out, in + i, DECIMAL_WORD_NUM(Decimal128));
        count++;
      } break;
    }
  }

  if (hasNull || (count == 0)) {
    colDataSetNULL(pOutputData, 0);
  } else {
    if (IS_SIGNED_NUMERIC_TYPE(type)) {
      int64_t *out = (int64_t *)pOutputData->pData;
      *(double *)out = *out / (double)count;
    } else if (IS_UNSIGNED_NUMERIC_TYPE(type)) {
      uint64_t *out = (uint64_t *)pOutputData->pData;
      *(double *)out = *out / (double)count;
    } else if (IS_FLOAT_TYPE(type)) {
      double *out = (double *)pOutputData->pData;
      *(double *)out = *out / (double)count;
    } else if (IS_DECIMAL_TYPE(type)) {
      Decimal128 *out = (Decimal128 *)pOutputData->pData;
      SDataType   sumDt = {.type = TSDB_DATA_TYPE_DECIMAL,
                           .bytes = DECIMAL128_BYTES,
                           .precision = TSDB_DECIMAL128_MAX_PRECISION,
                           .scale = pInputData->info.scale};
      SDataType   countDt = {
            .type = TSDB_DATA_TYPE_BIGINT, .bytes = tDataTypes[TSDB_DATA_TYPE_BIGINT].bytes, .precision = 0, .scale = 0};
      SDataType avgDt = {.type = TSDB_DATA_TYPE_DECIMAL,
                         .bytes = tDataTypes[TSDB_DATA_TYPE_DECIMAL].bytes,
                         .precision = pOutputData->info.precision,
                         .scale = pOutputData->info.scale};
      int32_t   code = decimalOp(OP_TYPE_DIV, &sumDt, &countDt, &avgDt, out, &count, out);
      if (code != 0) return code;
    }
  }

  pOutput->numOfRows = 1;
  return TSDB_CODE_SUCCESS;
}

int32_t stdScalarFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  SColumnInfoData *pInputData = pInput->columnData;
  SColumnInfoData *pOutputData = pOutput->columnData;

  int32_t type = GET_PARAM_TYPE(pInput);
  bool    hasNull = false;

  for (int32_t i = 0; i < pInput->numOfRows; ++i) {
    if (colDataIsNull_s(pInputData, i)) {
      hasNull = true;
      break;
    }
  }

  double *out = (double *)pOutputData->pData;
  if (hasNull) {
    colDataSetNULL(pOutputData, 0);
  } else {
    *out = 0;
  }

  pOutput->numOfRows = 1;
  return TSDB_CODE_SUCCESS;
}

int32_t corrScalarFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  SColumnInfoData *pInputData1 = pInput[0].columnData;
  SColumnInfoData *pInputData2 = pInput[1].columnData;
  SColumnInfoData *pOutputData = pOutput->columnData;

  int32_t type = GET_PARAM_TYPE(pInput);
  bool    hasNull = false;

  for (int32_t i = 0; i < pInput->numOfRows; ++i) {
    if (colDataIsNull_f(pInputData1, i) || colDataIsNull_f(pInputData2, i)) {
      hasNull = true;
      break;
    }
  }

  double *out = (double *)pOutputData->pData;
  if (hasNull) {
    colDataSetNULL(pOutputData, 0);
  } else {
    *out = 0;
  }

  pOutput->numOfRows = 1;
  return TSDB_CODE_SUCCESS;
}

#define LEASTSQR_CAL(p, x, y, index, step) \
  do {                                     \
    (p)[0][0] += (double)(x) * (x);        \
    (p)[0][1] += (double)(x);              \
    (p)[0][2] += (double)(x) * (y)[index]; \
    (p)[1][2] += (y)[index];               \
    (x) += step;                           \
  } while (0)

int32_t leastSQRScalarFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  SColumnInfoData *pInputData = pInput->columnData;
  SColumnInfoData *pOutputData = pOutput->columnData;

  double startVal, stepVal;
  double matrix[2][3] = {0};
  GET_TYPED_DATA(startVal, double, GET_PARAM_TYPE(&pInput[1]), pInput[1].columnData->pData,
                 typeGetTypeModFromColInfo(&pInput[1].columnData->info));
  GET_TYPED_DATA(stepVal, double, GET_PARAM_TYPE(&pInput[2]), pInput[2].columnData->pData,
                 typeGetTypeModFromColInfo(&pInput[2].columnData->info));

  int32_t type = GET_PARAM_TYPE(pInput);
  int64_t count = 0;

  switch (type) {
    case TSDB_DATA_TYPE_TINYINT: {
      int8_t *in = (int8_t *)pInputData->pData;
      for (int32_t i = 0; i < pInput->numOfRows; ++i) {
        if (colDataIsNull_s(pInputData, i)) {
          continue;
        }

        count++;
        LEASTSQR_CAL(matrix, startVal, in, i, stepVal);
      }
      break;
    }
    case TSDB_DATA_TYPE_SMALLINT: {
      int16_t *in = (int16_t *)pInputData->pData;
      for (int32_t i = 0; i < pInput->numOfRows; ++i) {
        if (colDataIsNull_s(pInputData, i)) {
          continue;
        }

        count++;
        LEASTSQR_CAL(matrix, startVal, in, i, stepVal);
      }
      break;
    }
    case TSDB_DATA_TYPE_INT: {
      int32_t *in = (int32_t *)pInputData->pData;
      for (int32_t i = 0; i < pInput->numOfRows; ++i) {
        if (colDataIsNull_s(pInputData, i)) {
          continue;
        }

        count++;
        LEASTSQR_CAL(matrix, startVal, in, i, stepVal);
      }
      break;
    }
    case TSDB_DATA_TYPE_BIGINT: {
      int64_t *in = (int64_t *)pInputData->pData;
      for (int32_t i = 0; i < pInput->numOfRows; ++i) {
        if (colDataIsNull_s(pInputData, i)) {
          continue;
        }

        count++;
        LEASTSQR_CAL(matrix, startVal, in, i, stepVal);
      }
      break;
    }
    case TSDB_DATA_TYPE_UTINYINT: {
      uint8_t *in = (uint8_t *)pInputData->pData;
      for (int32_t i = 0; i < pInput->numOfRows; ++i) {
        if (colDataIsNull_s(pInputData, i)) {
          continue;
        }

        count++;
        LEASTSQR_CAL(matrix, startVal, in, i, stepVal);
      }
      break;
    }
    case TSDB_DATA_TYPE_USMALLINT: {
      uint16_t *in = (uint16_t *)pInputData->pData;
      for (int32_t i = 0; i < pInput->numOfRows; ++i) {
        if (colDataIsNull_s(pInputData, i)) {
          continue;
        }

        count++;
        LEASTSQR_CAL(matrix, startVal, in, i, stepVal);
      }
      break;
    }
    case TSDB_DATA_TYPE_UINT: {
      uint32_t *in = (uint32_t *)pInputData->pData;
      for (int32_t i = 0; i < pInput->numOfRows; ++i) {
        if (colDataIsNull_s(pInputData, i)) {
          continue;
        }

        count++;
        LEASTSQR_CAL(matrix, startVal, in, i, stepVal);
      }
      break;
    }
    case TSDB_DATA_TYPE_UBIGINT: {
      uint64_t *in = (uint64_t *)pInputData->pData;
      for (int32_t i = 0; i < pInput->numOfRows; ++i) {
        if (colDataIsNull_s(pInputData, i)) {
          continue;
        }

        count++;
        LEASTSQR_CAL(matrix, startVal, in, i, stepVal);
      }
      break;
    }
    case TSDB_DATA_TYPE_FLOAT: {
      float *in = (float *)pInputData->pData;
      for (int32_t i = 0; i < pInput->numOfRows; ++i) {
        if (colDataIsNull_s(pInputData, i)) {
          continue;
        }

        count++;
        LEASTSQR_CAL(matrix, startVal, in, i, stepVal);
      }
      break;
    }
    case TSDB_DATA_TYPE_DOUBLE: {
      double *in = (double *)pInputData->pData;
      for (int32_t i = 0; i < pInput->numOfRows; ++i) {
        if (colDataIsNull_s(pInputData, i)) {
          continue;
        }

        count++;
        LEASTSQR_CAL(matrix, startVal, in, i, stepVal);
      }
      break;
    }
  }

  if (count == 0) {
    colDataSetNULL(pOutputData, 0);
  } else {
    matrix[1][1] = (double)count;
    matrix[1][0] = matrix[0][1];

    double matrix00 = matrix[0][0] - matrix[1][0] * (matrix[0][1] / matrix[1][1]);
    double matrix02 = matrix[0][2] - matrix[1][2] * (matrix[0][1] / matrix[1][1]);
    double matrix12 = matrix[1][2] - matrix02 * (matrix[1][0] / matrix00);
    matrix02 /= matrix00;

    matrix12 /= matrix[1][1];

    char buf[LEASTSQUARES_BUFF_LENGTH] = {0};
    char slopBuf[64] = {0};
    char interceptBuf[64] = {0};
    int  n = snprintf(slopBuf, 64, "%.6lf", matrix02);
    if (n > LEASTSQUARES_DOUBLE_ITEM_LENGTH) {
      (void)snprintf(slopBuf, 64, "%." DOUBLE_PRECISION_DIGITS, matrix02);
    }
    n = snprintf(interceptBuf, 64, "%.6lf", matrix12);
    if (n > LEASTSQUARES_DOUBLE_ITEM_LENGTH) {
      (void)snprintf(interceptBuf, 64, "%." DOUBLE_PRECISION_DIGITS, matrix12);
    }

    // For '%f' (or '%F') in 'printf' functions, the C99 standard states:
    //   A double argument representing an infinity is converted in one of the styles [-]inf
    //   or [-]infinity  -  which style is implementation-defined. A double argument representing
    //   a NaN is converted in one of the styles [-]nan or [-]nan(n-char-sequence)  -  which style,
    //   and the meaning of any n-char-sequence, is implementation-defined.
    //
    // To make the behavior consistent across different compilers and avoid issues like TD-37674,
    // we truncate the output when necessary.
    if (isinf(matrix02) || isnan(matrix02)) {
      slopBuf[(slopBuf[0] == '-') ? 4 : 3] = 0;
    }
    if (isinf(matrix12) || isnan(matrix12)) {
      interceptBuf[(interceptBuf[0] == '-') ? 4 : 3] = 0;
    }

    size_t len =
        snprintf(varDataVal(buf), sizeof(buf) - VARSTR_HEADER_SIZE, "{slop:%s, intercept:%s}", slopBuf, interceptBuf);
    varDataSetLen(buf, len);
    SCL_ERR_RET(colDataSetVal(pOutputData, 0, buf, false));
  }

  pOutput->numOfRows = 1;
  return TSDB_CODE_SUCCESS;
}

int32_t percentileScalarFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  SColumnInfoData *pInputData = pInput->columnData;
  SColumnInfoData *pOutputData = pOutput->columnData;

  int32_t type = GET_PARAM_TYPE(pInput);

  double val;
  bool   hasNull = false;
  for (int32_t i = 0; i < pInput->numOfRows; ++i) {
    if (colDataIsNull_s(pInputData, i)) {
      hasNull = true;
      break;
    }
    char *in = pInputData->pData;
    GET_TYPED_DATA(val, double, type, in, typeGetTypeModFromColInfo(&pInputData->info));
  }

  if (hasNull) {
    colDataSetNULL(pOutputData, 0);
  } else {
    SCL_ERR_RET(colDataSetVal(pOutputData, 0, (char *)&val, false));
  }

  pOutput->numOfRows = 1;
  return TSDB_CODE_SUCCESS;
}

int32_t apercentileScalarFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  return percentileScalarFunction(pInput, inputNum, pOutput);
}

int32_t spreadScalarFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  SColumnInfoData *pInputData = pInput->columnData;
  SColumnInfoData *pOutputData = pOutput->columnData;

  int32_t type = GET_PARAM_TYPE(pInput);

  double min, max;
  SET_DOUBLE_VAL(&min, DBL_MAX);
  SET_DOUBLE_VAL(&max, -DBL_MAX);

  bool hasNull = false;
  for (int32_t i = 0; i < pInput->numOfRows; ++i) {
    if (colDataIsNull_s(pInputData, i)) {
      hasNull = true;
      break;
    }

    char *in = pInputData->pData;

    double val = 0;
    GET_TYPED_DATA(val, double, type, in, typeGetTypeModFromColInfo(&pInputData->info));

    if (val < GET_DOUBLE_VAL(&min)) {
      SET_DOUBLE_VAL(&min, val);
    }

    if (val > GET_DOUBLE_VAL(&max)) {
      SET_DOUBLE_VAL(&max, val);
    }
  }

  if (hasNull) {
    colDataSetNULL(pOutputData, 0);
  } else {
    double result = max - min;
    SCL_ERR_RET(colDataSetVal(pOutputData, 0, (char *)&result, false));
  }

  pOutput->numOfRows = 1;
  return TSDB_CODE_SUCCESS;
}

int32_t nonCalcScalarFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  SColumnInfoData *pInputData = pInput->columnData;
  SColumnInfoData *pOutputData = pOutput->columnData;

  int32_t type = GET_PARAM_TYPE(pInput);
  bool    hasNull = false;

  for (int32_t i = 0; i < pInput->numOfRows; ++i) {
    if (colDataIsNull_s(pInputData, i)) {
      hasNull = true;
      break;
    }
  }

  double *out = (double *)pOutputData->pData;
  if (hasNull) {
    colDataSetNULL(pOutputData, 0);
  } else {
    *out = 0;
  }

  pOutput->numOfRows = 1;
  return TSDB_CODE_SUCCESS;
}

int32_t derivativeScalarFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  return nonCalcScalarFunction(pInput, inputNum, pOutput);
}

int32_t irateScalarFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  return nonCalcScalarFunction(pInput, inputNum, pOutput);
}

int32_t diffScalarFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  return nonCalcScalarFunction(pInput, inputNum, pOutput);
}

int32_t fillforwardScalarFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  return nonCalcScalarFunction(pInput, inputNum, pOutput);
}

int32_t forecastScalarFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  return nonCalcScalarFunction(pInput, inputNum, pOutput);
}

int32_t twaScalarFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  return avgScalarFunction(pInput, inputNum, pOutput);
}

int32_t mavgScalarFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  return avgScalarFunction(pInput, inputNum, pOutput);
}

int32_t hllScalarFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  return countScalarFunction(pInput, inputNum, pOutput);
}

int32_t csumScalarFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  return sumScalarFunction(pInput, inputNum, pOutput);
  // SColumnInfoData *pInputData = pInput->columnData;
  // SColumnInfoData *pOutputData = pOutput->columnData;

  // int32_t type = GET_PARAM_TYPE(pInput);

  // union {
  //   int64_t    d;
  //   uint64_t   u;
  //   double     dub;
  //   Decimal128 dec;
  // } csumVal;

  // memset(&csumVal, 0, sizeof(csumVal));
  // for (int32_t i = 0; i < pInput->numOfRows; ++i) {
  //   if (colDataIsNull_s(pInputData, i)) {
  //     colDataSetNULL(pOutputData, i);
  //     continue;
  //   }

  //   if (IS_SIGNED_NUMERIC_TYPE(type) || type == TSDB_DATA_TYPE_BOOL) {
  //     if (type == TSDB_DATA_TYPE_TINYINT || type == TSDB_DATA_TYPE_BOOL) {
  //       int8_t *in = (int8_t *)pInputData->pData;
  //       csumVal.d += in[i];
  //     } else if (type == TSDB_DATA_TYPE_SMALLINT) {
  //       int16_t *in = (int16_t *)pInputData->pData;
  //       csumVal.d += in[i];
  //     } else if (type == TSDB_DATA_TYPE_INT) {
  //       int32_t *in = (int32_t *)pInputData->pData;
  //       csumVal.d += in[i];
  //     } else if (type == TSDB_DATA_TYPE_BIGINT) {
  //       int64_t *in = (int64_t *)pInputData->pData;
  //       csumVal.d += in[i];
  //     }
  //     SCL_ERR_RET(colDataSetVal(pOutput->columnData, i, (const char *)&csumVal.d, false));
  //   } else if (IS_UNSIGNED_NUMERIC_TYPE(type)) {
  //     if (type == TSDB_DATA_TYPE_UTINYINT) {
  //       uint8_t *in = (uint8_t *)pInputData->pData;
  //       csumVal.u += in[i];
  //     } else if (type == TSDB_DATA_TYPE_USMALLINT) {
  //       uint16_t *in = (uint16_t *)pInputData->pData;
  //       csumVal.u += in[i];
  //     } else if (type == TSDB_DATA_TYPE_UINT) {
  //       uint32_t *in = (uint32_t *)pInputData->pData;
  //       csumVal.u += in[i];
  //     } else if (type == TSDB_DATA_TYPE_UBIGINT) {
  //       uint64_t *in = (uint64_t *)pInputData->pData;
  //       csumVal.u += in[i];
  //     }
  //     SCL_ERR_RET(colDataSetVal(pOutput->columnData, i, (const char *)&csumVal.u, false));
  //   } else if (IS_FLOAT_TYPE(type)) {
  //     if (type == TSDB_DATA_TYPE_FLOAT) {
  //       float *in = (float *)pInputData->pData;
  //       csumVal.dub += in[i];
  //     } else if (type == TSDB_DATA_TYPE_DOUBLE) {
  //       double *in = (double *)pInputData->pData;
  //       csumVal.dub += in[i];
  //     }
  //     SCL_ERR_RET(colDataSetVal(pOutput->columnData, i, (const char *)&csumVal.dub, false));
  //   } else if (type == TSDB_DATA_TYPE_DECIMAL) {
  //     Decimal128 out = {0};
  //     if (type == TSDB_DATA_TYPE_DECIMAL64) {
  //       const Decimal64   *pIn = (Decimal64 *)pInputData->pData;
  //       const SDecimalOps *pOps = getDecimalOps(type);
  //       pOps->add(&csumVal.dec, pIn + i, DECIMAL_WORD_NUM(Decimal64));
  //     } else if (type == TSDB_DATA_TYPE_DECIMAL) {
  //       const Decimal128  *pIn = (Decimal128 *)pInputData->pData;
  //       const SDecimalOps *pOps = getDecimalOps(type);
  //       pOps->add(&csumVal.dec, pIn + i, DECIMAL_WORD_NUM(Decimal128));
  //     }
  //     SCL_ERR_RET(colDataSetVal(pOutput->columnData, i, (const char *)&csumVal.dec, false));
  //   }
  // }

  // pOutput->numOfRows = pInput->numOfRows;
  // return TSDB_CODE_SUCCESS;
}

typedef enum {
  STATE_OPER_INVALID = 0,
  STATE_OPER_LT,
  STATE_OPER_GT,
  STATE_OPER_LE,
  STATE_OPER_GE,
  STATE_OPER_NE,
  STATE_OPER_EQ,
} EStateOperType;

#define STATE_COMP(_op, _lval, _rval, _rtype) STATE_COMP_IMPL(_op, _lval, GET_STATE_VAL(_rval, _rtype))

#define GET_STATE_VAL(_val, _type) ((_type == TSDB_DATA_TYPE_BIGINT) ? (*(int64_t *)_val) : (*(double *)_val))

#define STATE_COMP_IMPL(_op, _lval, _rval) \
  do {                                     \
    switch (_op) {                         \
      case STATE_OPER_LT:                  \
        return ((_lval) < (_rval));        \
        break;                             \
      case STATE_OPER_GT:                  \
        return ((_lval) > (_rval));        \
        break;                             \
      case STATE_OPER_LE:                  \
        return ((_lval) <= (_rval));       \
        break;                             \
      case STATE_OPER_GE:                  \
        return ((_lval) >= (_rval));       \
        break;                             \
      case STATE_OPER_NE:                  \
        return ((_lval) != (_rval));       \
        break;                             \
      case STATE_OPER_EQ:                  \
        return ((_lval) == (_rval));       \
        break;                             \
      default:                             \
        break;                             \
    }                                      \
  } while (0)

static int8_t getStateOpType(char *opStr) {
  int8_t opType;
  if (strncasecmp(opStr, "LT", 2) == 0) {
    opType = STATE_OPER_LT;
  } else if (strncasecmp(opStr, "GT", 2) == 0) {
    opType = STATE_OPER_GT;
  } else if (strncasecmp(opStr, "LE", 2) == 0) {
    opType = STATE_OPER_LE;
  } else if (strncasecmp(opStr, "GE", 2) == 0) {
    opType = STATE_OPER_GE;
  } else if (strncasecmp(opStr, "NE", 2) == 0) {
    opType = STATE_OPER_NE;
  } else if (strncasecmp(opStr, "EQ", 2) == 0) {
    opType = STATE_OPER_EQ;
  } else {
    opType = STATE_OPER_INVALID;
  }

  return opType;
}

static bool checkStateOp(int8_t op, SColumnInfoData *pCol, int32_t index, SScalarParam *pCondParam) {
  char   *data = colDataGetData(pCol, index);
  char   *param = pCondParam->columnData->pData;
  int32_t paramType = GET_PARAM_TYPE(pCondParam);
  switch (pCol->info.type) {
    case TSDB_DATA_TYPE_TINYINT: {
      int8_t v = *(int8_t *)data;
      STATE_COMP(op, v, param, paramType);
      break;
    }
    case TSDB_DATA_TYPE_UTINYINT: {
      uint8_t v = *(uint8_t *)data;
      STATE_COMP(op, v, param, paramType);
      break;
    }
    case TSDB_DATA_TYPE_SMALLINT: {
      int16_t v = *(int16_t *)data;
      STATE_COMP(op, v, param, paramType);
      break;
    }
    case TSDB_DATA_TYPE_USMALLINT: {
      uint16_t v = *(uint16_t *)data;
      STATE_COMP(op, v, param, paramType);
      break;
    }
    case TSDB_DATA_TYPE_INT: {
      int32_t v = *(int32_t *)data;
      STATE_COMP(op, v, param, paramType);
      break;
    }
    case TSDB_DATA_TYPE_UINT: {
      uint32_t v = *(uint32_t *)data;
      STATE_COMP(op, v, param, paramType);
      break;
    }
    case TSDB_DATA_TYPE_BIGINT: {
      int64_t v = *(int64_t *)data;
      STATE_COMP(op, v, param, paramType);
      break;
    }
    case TSDB_DATA_TYPE_UBIGINT: {
      uint64_t v = *(uint64_t *)data;
      STATE_COMP(op, v, param, paramType);
      break;
    }
    case TSDB_DATA_TYPE_FLOAT: {
      float v = *(float *)data;
      STATE_COMP(op, v, param, paramType);
      break;
    }
    case TSDB_DATA_TYPE_DOUBLE: {
      double v = *(double *)data;
      STATE_COMP(op, v, param, paramType);
      break;
    }
    default: {
      return false;
    }
  }
  return false;
}

int32_t stateCountScalarFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  SColumnInfoData *pInputData = pInput->columnData;
  SColumnInfoData *pOutputData = pOutput->columnData;

  int8_t  op = getStateOpType(varDataVal(pInput[1].columnData->pData));
  int64_t count = 0;

  for (int32_t i = 0; i < pInput->numOfRows; ++i) {
    if (colDataIsNull_s(pInputData, i)) {
      colDataSetNULL(pOutputData, i);
      continue;
    }

    bool    ret = checkStateOp(op, pInputData, i, &pInput[2]);
    int64_t out = -1;
    if (ret) {
      out = ++count;
    } else {
      count = 0;
    }
    SCL_ERR_RET(colDataSetVal(pOutputData, i, (char *)&out, false));
  }

  pOutput->numOfRows = pInput->numOfRows;
  return TSDB_CODE_SUCCESS;
}

int32_t stateDurationScalarFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  SColumnInfoData *pInputData = pInput->columnData;
  SColumnInfoData *pOutputData = pOutput->columnData;

  int8_t op = getStateOpType(varDataVal(pInput[1].columnData->pData));

  for (int32_t i = 0; i < pInput->numOfRows; ++i) {
    if (colDataIsNull_s(pInputData, i)) {
      colDataSetNULL(pOutputData, i);
      continue;
    }

    bool    ret = checkStateOp(op, pInputData, i, &pInput[2]);
    int64_t out = -1;
    if (ret) {
      out = 0;
    }
    SCL_ERR_RET(colDataSetVal(pOutputData, i, (char *)&out, false));
  }

  pOutput->numOfRows = pInput->numOfRows;
  return TSDB_CODE_SUCCESS;
}

typedef enum { UNKNOWN_BIN = 0, USER_INPUT_BIN, LINEAR_BIN, LOG_BIN } EHistoBinType;

static int8_t getHistogramBinType(char *binTypeStr) {
  int8_t binType;
  if (strcasecmp(binTypeStr, "user_input") == 0) {
    binType = USER_INPUT_BIN;
  } else if (strcasecmp(binTypeStr, "linear_bin") == 0) {
    binType = LINEAR_BIN;
  } else if (strcasecmp(binTypeStr, "log_bin") == 0) {
    binType = LOG_BIN;
  } else {
    binType = UNKNOWN_BIN;
  }

  return binType;
}

typedef struct SHistoFuncBin {
  double  lower;
  double  upper;
  int64_t count;
  double  percentage;
} SHistoFuncBin;

static int32_t getHistogramBinDesc(SHistoFuncBin **bins, int32_t *binNum, char *binDescStr, int8_t binType,
                                   bool normalized) {
  cJSON  *binDesc = cJSON_Parse(binDescStr);
  int32_t numOfBins;
  double *intervals;
  if (cJSON_IsObject(binDesc)) { /* linaer/log bins */
    int32_t numOfParams = cJSON_GetArraySize(binDesc);
    int32_t startIndex;
    if (numOfParams != 4) {
      cJSON_Delete(binDesc);
      SCL_ERR_RET(TSDB_CODE_FAILED);
    }

    cJSON *start = cJSON_GetObjectItem(binDesc, "start");
    cJSON *factor = cJSON_GetObjectItem(binDesc, "factor");
    cJSON *width = cJSON_GetObjectItem(binDesc, "width");
    cJSON *count = cJSON_GetObjectItem(binDesc, "count");
    cJSON *infinity = cJSON_GetObjectItem(binDesc, "infinity");

    if (!cJSON_IsNumber(start) || !cJSON_IsNumber(count) || !cJSON_IsBool(infinity)) {
      cJSON_Delete(binDesc);
      SCL_RET(TSDB_CODE_SUCCESS);
    }

    if (count->valueint <= 0 || count->valueint > 1000) {  // limit count to 1000
      cJSON_Delete(binDesc);
      SCL_ERR_RET(TSDB_CODE_FAILED);
    }

    if (isinf(start->valuedouble) || (width != NULL && isinf(width->valuedouble)) ||
        (factor != NULL && isinf(factor->valuedouble)) || (count != NULL && isinf(count->valuedouble))) {
      cJSON_Delete(binDesc);
      SCL_ERR_RET(TSDB_CODE_FAILED);
    }

    int32_t counter = (int32_t)count->valueint;
    if (infinity->valueint == false) {
      startIndex = 0;
      numOfBins = counter + 1;
    } else {
      startIndex = 1;
      numOfBins = counter + 3;
    }

    intervals = taosMemoryCalloc(numOfBins, sizeof(double));
    if (NULL == intervals) {
      cJSON_Delete(binDesc);
      SCL_ERR_RET(terrno);
    }
    if (cJSON_IsNumber(width) && factor == NULL && binType == LINEAR_BIN) {
      // linear bin process
      if (width->valuedouble == 0) {
        taosMemoryFree(intervals);
        cJSON_Delete(binDesc);
        SCL_ERR_RET(TSDB_CODE_FAILED);
      }
      for (int i = 0; i < counter + 1; ++i) {
        intervals[startIndex] = start->valuedouble + i * width->valuedouble;
        if (isinf(intervals[startIndex])) {
          taosMemoryFree(intervals);
          cJSON_Delete(binDesc);
          SCL_ERR_RET(TSDB_CODE_FAILED);
        }
        startIndex++;
      }
    } else if (cJSON_IsNumber(factor) && width == NULL && binType == LOG_BIN) {
      // log bin process
      if (start->valuedouble == 0) {
        taosMemoryFree(intervals);
        cJSON_Delete(binDesc);
        SCL_ERR_RET(TSDB_CODE_FAILED);
      }
      if (factor->valuedouble < 0 || factor->valuedouble == 0 || factor->valuedouble == 1) {
        taosMemoryFree(intervals);
        cJSON_Delete(binDesc);
        SCL_ERR_RET(TSDB_CODE_FAILED);
      }
      for (int i = 0; i < counter + 1; ++i) {
        intervals[startIndex] = start->valuedouble * pow(factor->valuedouble, i * 1.0);
        if (isinf(intervals[startIndex])) {
          taosMemoryFree(intervals);
          cJSON_Delete(binDesc);
          SCL_ERR_RET(TSDB_CODE_FAILED);
        }
        startIndex++;
      }
    } else {
      taosMemoryFree(intervals);
      cJSON_Delete(binDesc);
      SCL_ERR_RET(TSDB_CODE_FAILED);
    }

    if (infinity->valueint == true) {
      intervals[0] = -INFINITY;
      intervals[numOfBins - 1] = INFINITY;
      // in case of desc bin orders, -inf/inf should be swapped
      if (numOfBins < 4) {
        SCL_ERR_RET(TSDB_CODE_FAILED);
      }
      if (intervals[1] > intervals[numOfBins - 2]) {
        TSWAP(intervals[0], intervals[numOfBins - 1]);
      }
    }
  } else if (cJSON_IsArray(binDesc)) { /* user input bins */
    if (binType != USER_INPUT_BIN) {
      cJSON_Delete(binDesc);
      SCL_ERR_RET(TSDB_CODE_FAILED);
    }
    numOfBins = cJSON_GetArraySize(binDesc);
    if (numOfBins < 2 || numOfBins > SCALAR_HISTOGRAM_MAX_BINS_NUM + 1) {
      cJSON_Delete(binDesc);
      SCL_ERR_RET(TSDB_CODE_FAILED);
    }
    intervals = taosMemoryCalloc(numOfBins, sizeof(double));
    if (NULL == intervals) {
      cJSON_Delete(binDesc);
      SCL_ERR_RET(terrno);
    }
    cJSON *bin = binDesc->child;
    if (bin == NULL) {
      taosMemoryFree(intervals);
      cJSON_Delete(binDesc);
      SCL_ERR_RET(TSDB_CODE_FAILED);
    }
    int i = 0;
    while (bin) {
      intervals[i] = bin->valuedouble;
      if (!cJSON_IsNumber(bin)) {
        taosMemoryFree(intervals);
        cJSON_Delete(binDesc);
        SCL_ERR_RET(TSDB_CODE_FAILED);
      }
      if (i != 0 && intervals[i] <= intervals[i - 1]) {
        taosMemoryFree(intervals);
        cJSON_Delete(binDesc);
        SCL_ERR_RET(TSDB_CODE_FAILED);
      }
      bin = bin->next;
      i++;
    }
  } else {
    cJSON_Delete(binDesc);
    SCL_RET(TSDB_CODE_FAILED);
  }

  *binNum = numOfBins - 1;
  *bins = taosMemoryCalloc(numOfBins, sizeof(SHistoFuncBin));
  if (NULL == bins) {
    SCL_ERR_RET(terrno);
  }
  for (int32_t i = 0; i < *binNum; ++i) {
    (*bins)[i].lower = intervals[i] < intervals[i + 1] ? intervals[i] : intervals[i + 1];
    (*bins)[i].upper = intervals[i + 1] > intervals[i] ? intervals[i + 1] : intervals[i];
    (*bins)[i].count = 0;
  }

  taosMemoryFree(intervals);
  cJSON_Delete(binDesc);

  SCL_RET(TSDB_CODE_SUCCESS);
}

int32_t histogramScalarFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  SColumnInfoData *pInputData = pInput->columnData;
  SColumnInfoData *pOutputData = pOutput->columnData;

  SHistoFuncBin *bins;
  int32_t        numOfBins = 0;
  int32_t        totalCount = 0;

  char *binTypeStr = taosStrndup(varDataVal(pInput[1].columnData->pData), varDataLen(pInput[1].columnData->pData));
  if (NULL == binTypeStr) {
    SCL_ERR_RET(terrno);
  }
  int8_t binType = getHistogramBinType(binTypeStr);
  taosMemoryFree(binTypeStr);

  char *binDesc = taosStrndup(varDataVal(pInput[2].columnData->pData), varDataLen(pInput[2].columnData->pData));
  if (NULL == binDesc) {
    SCL_ERR_RET(terrno);
  }
  int64_t normalized = *(int64_t *)(pInput[3].columnData->pData);

  int32_t type = GET_PARAM_TYPE(pInput);
  int32_t code = getHistogramBinDesc(&bins, &numOfBins, binDesc, binType, (bool)normalized);
  if (TSDB_CODE_SUCCESS != code) {
    taosMemoryFree(binDesc);
    return code;
  }
  taosMemoryFree(binDesc);

  for (int32_t i = 0; i < pInput->numOfRows; ++i) {
    if (colDataIsNull_s(pInputData, i)) {
      continue;
    }

    char  *data = colDataGetData(pInputData, i);
    double v;
    GET_TYPED_DATA(v, double, type, data, typeGetTypeModFromColInfo(&pInputData->info));

    for (int32_t k = 0; k < numOfBins; ++k) {
      if (v > bins[k].lower && v <= bins[k].upper) {
        bins[k].count++;
        totalCount++;
        break;
      }
    }
  }

  if (normalized) {
    for (int32_t k = 0; k < numOfBins; ++k) {
      if (totalCount != 0) {
        bins[k].percentage = bins[k].count / (double)totalCount;
      } else {
        bins[k].percentage = 0;
      }
    }
  }

  SCL_ERR_JRET(colInfoDataEnsureCapacity(pOutputData, numOfBins, false));

  for (int32_t k = 0; k < numOfBins; ++k) {
    int32_t len;
    char    buf[512] = {0};
    if (!normalized) {
      len = snprintf(varDataVal(buf), sizeof(buf) - VARSTR_HEADER_SIZE,
                     "{\"lower_bin\":%g, \"upper_bin\":%g, \"count\":%" PRId64 "}", bins[k].lower, bins[k].upper,
                     bins[k].count);
    } else {
      len = snprintf(varDataVal(buf), sizeof(buf) - VARSTR_HEADER_SIZE,
                     "{\"lower_bin\":%g, \"upper_bin\":%g, \"count\":%lf}", bins[k].lower, bins[k].upper,
                     bins[k].percentage);
    }
    varDataSetLen(buf, len);
    SCL_ERR_JRET(colDataSetVal(pOutputData, k, buf, false));
  }
  pOutput->numOfRows = numOfBins;

_return:
  taosMemoryFree(bins);
  return code;
}

int32_t selectScalarFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  SColumnInfoData *pInputData = pInput->columnData;
  SColumnInfoData *pOutputData = pOutput->columnData;

  int32_t type = GET_PARAM_TYPE(pInput);

  for (int32_t i = 0; i < pInput->numOfRows; ++i) {
    if (colDataIsNull_s(pInputData, i)) {
      colDataSetNULL(pOutputData, 0);
      continue;
    }

    char *data = colDataGetData(pInputData, i);
    SCL_ERR_RET(colDataSetVal(pOutputData, i, data, false));
  }

  pOutput->numOfRows = 1;
  return TSDB_CODE_SUCCESS;
}

int32_t topBotScalarFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  return selectScalarFunction(pInput, inputNum, pOutput);
}

int32_t firstLastScalarFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  return selectScalarFunction(pInput, inputNum, pOutput);
}

int32_t sampleScalarFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  return selectScalarFunction(pInput, inputNum, pOutput);
}

int32_t tailScalarFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  return selectScalarFunction(pInput, inputNum, pOutput);
}

int32_t uniqueScalarFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  return selectScalarFunction(pInput, inputNum, pOutput);
}

int32_t modeScalarFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  return selectScalarFunction(pInput, inputNum, pOutput);
}

typedef struct SCovertScarlarParam {
  SScalarParam  covertParam;
  SScalarParam *param;
  bool          converted;
} SCovertScarlarParam;

void freeSCovertScarlarParams(SCovertScarlarParam *pCovertParams, int32_t num) {
  if (pCovertParams == NULL) {
    return;
  }
  for (int32_t i = 0; i < num; i++) {
    if (pCovertParams[i].converted) {
      sclFreeParam(pCovertParams[i].param);
    }
  }
  taosMemoryFree(pCovertParams);
}

static int32_t vectorCompareAndSelect(SCovertScarlarParam *pParams, int32_t numOfRows, int32_t numOfCols,
                                      int32_t *resultColIndex, EOperatorType optr, bool ignoreNull) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t type = GET_PARAM_TYPE(pParams[0].param);

  __compar_fn_t fp = NULL;
  code = filterGetCompFunc(&fp, type, optr);
  if (code != TSDB_CODE_SUCCESS) {
    qError("failed to get compare function, func:%s type:%d, optr:%d", __FUNCTION__, type, optr);
    return code;
  }

  for (int32_t i = 0; i < numOfRows; i++) {
    int32_t selectIndex = -1;
    for (int32_t j = 0; j < numOfCols; j++) {
      // Constant inputs (numOfRows==1, e.g. CAST(NULL AS <type>) or any
      // literal) only have slot 0 populated; reading slot i would walk
      // past their null bitmap / varmeta.  Compute the broadcast index
      // once and reuse it for both the NULL check and the data read.
      int32_t rowNo = pParams[j].param->numOfRows == 1 ? 0 : i;
      if (colDataIsNull_s(pParams[j].param->columnData, rowNo)) {
        if (ignoreNull) {
          // Skip NULL inputs and keep scanning the remaining columns; result
          // is NULL only when every column on this row is NULL.
          continue;
        }
        selectIndex = -1;
        break;
      }
      if (selectIndex < 0) {
        selectIndex = j;
        continue;
      }
      int32_t leftRowNo = pParams[selectIndex].param->numOfRows == 1 ? 0 : i;
      char   *pLeftData = colDataGetData(pParams[selectIndex].param->columnData, leftRowNo);
      char   *pRightData = colDataGetData(pParams[j].param->columnData, rowNo);
      bool    pRes = false;
      if (type == TSDB_DATA_TYPE_TIMESTAMP &&
          pParams[selectIndex].param->columnData->info.precision != pParams[j].param->columnData->info.precision) {
        int64_t left = 0, right = 0;
        int32_t comparison = 0;
        TAOS_MEMCPY(&left, pLeftData, sizeof(left));
        TAOS_MEMCPY(&right, pRightData, sizeof(right));
        SCL_ERR_RET(compareTimestampPrecision(left, pParams[selectIndex].param->columnData->info.precision, right,
                                              pParams[j].param->columnData->info.precision, &comparison));
        pRes = optr == OP_TYPE_GREATER_THAN ? comparison > 0 : comparison < 0;
      } else {
        pRes = filterDoCompare(fp, optr, pLeftData, pRightData);
      }
      if (!pRes) {
        selectIndex = j;
      }
    }
    resultColIndex[i] = selectIndex;
  }

  return code;
}

static int32_t greatestLeastImpl(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput, EOperatorType order) {
  int32_t          code = TSDB_CODE_SUCCESS;
  SColumnInfoData *pOutputData = pOutput[0].columnData;
  int16_t          outputType = GET_PARAM_TYPE(&pOutput[0]);
  SCovertScarlarParam *pCovertParams = NULL;
  int32_t             *resultColIndex = NULL;
  uint8_t              ignoreNullFlag = 0;

  if (pInput[inputNum - 1].columnData == NULL ||
      pInput[inputNum - 1].columnData->pData == NULL) {
    qError("greatestLeast: ignoreNullInGreatest flag column missing, func:%s", __FUNCTION__);
    code = TSDB_CODE_TSC_INTERNAL_ERROR;
    goto _return;
  }
  GET_TYPED_DATA(ignoreNullFlag, uint8_t, GET_PARAM_TYPE(&pInput[inputNum - 1]),
                 pInput[inputNum - 1].columnData->pData,
                 typeGetTypeModFromColInfo(&pInput[inputNum - 1].columnData->info));
  bool    ignoreNull = ignoreNullFlag != 0;
  int32_t dataInputNum = inputNum - 1;
  int32_t numOfRows = 0;
  int32_t effectiveNum = 0;  // number of non-NULL-typed input columns
  bool    IsNullType = outputType == TSDB_DATA_TYPE_NULL ? true : false;
  // Always compute numOfRows from the data inputs, even when the
  // output type was already pinned to NULL by the translator (e.g.,
  // ignoreNullInGreatest=0 with a NULL literal).  Otherwise the
  // IsNullType short-circuit below would mark zero rows NULL while
  // the caller has allocated `rowNum` slots in the output column.
  for (int32_t i = 0; i < dataInputNum; i++) {
    if (numOfRows != 0 && numOfRows != pInput[i].numOfRows && pInput[i].numOfRows != 1 && numOfRows != 1) {
      qError("input rows do not match, func:%s, rows:%d, %d", __FUNCTION__, numOfRows, pInput[i].numOfRows);
      code = TSDB_CODE_TSC_INTERNAL_ERROR;
      goto _return;
    }
    numOfRows = TMAX(numOfRows, pInput[i].numOfRows);
    if (IsNullType) {
      // Still walk the loop to keep numOfRows correct, but skip the
      // per-input bookkeeping that only matters for the live path.
      continue;
    }
    if (IS_NULL_TYPE(GET_PARAM_TYPE(&pInput[i]))) {
      if (!ignoreNull) {
        IsNullType = true;
      }
    } else {
      effectiveNum++;
    }
  }
  // ignoreNullInGreatest=1: every input was a NULL literal.
  if (ignoreNull && effectiveNum == 0) {
    IsNullType = true;
  }

  if (IsNullType) {
    colDataSetNNULL(pOutputData, 0, numOfRows);
    pOutput->numOfRows = numOfRows;
    return TSDB_CODE_SUCCESS;
  }

  if (!ignoreNull) {
    effectiveNum = dataInputNum;
  }
  if (numOfRows == 0) {
    pOutput->numOfRows = 0;
    return TSDB_CODE_SUCCESS;
  }

  pCovertParams = taosMemoryCalloc(effectiveNum, sizeof(SCovertScarlarParam));
  if (pCovertParams == NULL) {
    SCL_ERR_JRET(terrno);
  }
  int32_t outIdx = 0;
  for (int32_t j = 0; j < dataInputNum; j++) {
    if (ignoreNull && IS_NULL_TYPE(GET_PARAM_TYPE(&pInput[j]))) {
      continue;
    }
    SScalarParam *pParam = &pInput[j];
    int16_t       oldType = GET_PARAM_TYPE(&pInput[j]);
    if (oldType != outputType) {
      pCovertParams[outIdx].covertParam = (SScalarParam){0};
      setTzCharset(&pCovertParams[outIdx].covertParam, pParam->tz, pParam->charsetCxt);
      SCL_ERR_JRET(vectorConvertSingleColWithPrec(
          pParam, &pCovertParams[outIdx].covertParam, outputType, 0,
          pOutputData->info.precision, 0, pParam->numOfRows));
      pCovertParams[outIdx].param = &pCovertParams[outIdx].covertParam;
      pCovertParams[outIdx].converted = true;
    } else {
      pCovertParams[outIdx].param = pParam;
      pCovertParams[outIdx].converted = false;
    }
    outIdx++;
  }

  resultColIndex = taosMemoryCalloc(numOfRows, sizeof(int32_t));
  if (resultColIndex == NULL) {
    SCL_ERR_JRET(terrno);
  }
  SCL_ERR_JRET(vectorCompareAndSelect(pCovertParams, numOfRows, effectiveNum, resultColIndex, order, ignoreNull));

  for (int32_t i = 0; i < numOfRows; i++) {
    int32_t index = resultColIndex[i];
    if (index == -1) {
      colDataSetNULL(pOutputData, i);
      continue;
    }
    int32_t rowNo = pCovertParams[index].param->numOfRows == 1 ? 0 : i;
    char   *data = colDataGetData(pCovertParams[index].param->columnData, rowNo);
    int64_t timestamp = 0;
    if (outputType == TSDB_DATA_TYPE_TIMESTAMP &&
        pCovertParams[index].param->columnData->info.precision != pOutputData->info.precision) {
      TAOS_MEMCPY(&timestamp, data, sizeof(timestamp));
      SCL_ERR_JRET(convertTimePrecisionChecked(timestamp, pCovertParams[index].param->columnData->info.precision,
                                               pOutputData->info.precision, &timestamp));
      data = (char*)&timestamp;
    }
    SCL_ERR_JRET(colDataSetVal(pOutputData, i, data, false));
  }

  pOutput->numOfRows = numOfRows;

_return:
  freeSCovertScarlarParams(pCovertParams, effectiveNum);
  taosMemoryFree(resultColIndex);
  return code;
}

int32_t greatestFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  return greatestLeastImpl(pInput, inputNum, pOutput, OP_TYPE_GREATER_THAN);
}

int32_t leastFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  return greatestLeastImpl(pInput, inputNum, pOutput, OP_TYPE_LOWER_THAN);
}

int32_t streamPseudoScalarFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  TSWAP(pInput->columnData, pOutput->columnData);
  return 0;
}

static int32_t calcStreamWinRange(STimeRangeNode *node, void *pStRtFuncInfo, STimeWindow *pWinRange,
                                  bool *boundedEnd, int32_t type, bool closed) {
  SStreamTSRangeParas timeStartParas = {.eType = SCL_VALUE_TYPE_START, .timeValue = INT64_MIN};
  SStreamTSRangeParas timeEndParas = {.eType = SCL_VALUE_TYPE_END, .timeValue = INT64_MAX};
  int32_t             code = 0, lino = 0;
  if ((type & 0x1) && node->pStart) {
    gTaskScalarExtra.pStreamInfo = pStRtFuncInfo;
    gTaskScalarExtra.pStreamRange = &timeStartParas;
    TAOS_CHECK_EXIT(scalarCalculate(node->pStart, NULL, NULL, &gTaskScalarExtra));

    if (timeStartParas.isNull) goto _empty;

    if (timeStartParas.opType == OP_TYPE_GREATER_THAN) {
      // For greater than or lower than, used different param, rigth or left.
      if (closed && timeStartParas.timeValue == INT64_MAX) goto _empty;
      TAOS_CHECK_EXIT(timeStartParas.timeValue == INT64_MAX ? TSDB_CODE_OUT_OF_RANGE : TSDB_CODE_SUCCESS);
      pWinRange->skey = timeStartParas.timeValue + 1;
    } else if (timeStartParas.opType == OP_TYPE_GREATER_EQUAL ||
               timeStartParas.opType == OP_TYPE_IS_NOT_NULL) {
      pWinRange->skey = timeStartParas.timeValue;
    } else {
      qError("start time range error, opType:%d", timeStartParas.opType);
      TAOS_CHECK_EXIT(TSDB_CODE_STREAM_INTERNAL_ERROR);
    }
  } else {
    pWinRange->skey = INT64_MIN;
  }

  if ((type & 0x2) && node->pEnd) {
    gTaskScalarExtra.pStreamInfo = pStRtFuncInfo;
    gTaskScalarExtra.pStreamRange = &timeEndParas;
    TAOS_CHECK_EXIT(scalarCalculate(node->pEnd, NULL, NULL, &gTaskScalarExtra));

    if (timeEndParas.isNull) goto _empty;

    if (boundedEnd) *boundedEnd = timeEndParas.opType != OP_TYPE_IS_NOT_NULL;
    if (timeEndParas.opType == OP_TYPE_LOWER_THAN) {
      if (closed && timeEndParas.timeValue == INT64_MIN) goto _empty;
      pWinRange->ekey = timeEndParas.timeValue - (closed ? 1 : 0);
    } else if (timeEndParas.opType == OP_TYPE_IS_NOT_NULL) {
      pWinRange->ekey = INT64_MAX;
    } else if (timeEndParas.opType == OP_TYPE_LOWER_EQUAL) {
      TAOS_CHECK_EXIT(!closed && timeEndParas.timeValue == INT64_MAX ? TSDB_CODE_OUT_OF_RANGE : TSDB_CODE_SUCCESS);
      pWinRange->ekey = timeEndParas.timeValue + (closed ? 0 : 1);
    } else {
      qError("end time range error, opType:%d", timeEndParas.opType);
      TAOS_CHECK_EXIT(TSDB_CODE_STREAM_INTERNAL_ERROR);
    }
  } else {
    pWinRange->ekey = INT64_MAX;
    if (boundedEnd) *boundedEnd = false;
  }

  goto _done;

_empty:
  // A complete predicate with a NULL bound has no input. Keep it valid and
  // explicitly empty; false validity restores the original reader range.
  // Partial bounds build a batch envelope from different windows: a NULL in
  // the first/last window must not exclude other windows in that batch.
  if (boundedEnd) *boundedEnd = type == 3;
  *pWinRange = type == 3 ? (STimeWindow){.skey = INT64_MAX, .ekey = INT64_MIN + (closed ? 0 : 1)}
                         : (STimeWindow){.skey = INT64_MIN, .ekey = INT64_MAX};
_done:
  qDebug("%s, stream curr win calc range, skey:%" PRId64 ", ekey:%" PRId64, __func__, pWinRange->skey, pWinRange->ekey);

_exit:

  if (code) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }

  return code;
}

int32_t streamCalcCurrWinTimeRange(STimeRangeNode *node, void *runtime, STimeWindow *window, bool *valid,
                                   int32_t type) {
  TAOS_CHECK_RETURN(calcStreamWinRange(node, runtime, window, NULL, type,
                                       false));
  if (valid) *valid = true;
  return TSDB_CODE_SUCCESS;
}

int32_t streamCalcReaderWinTimeRange(STimeRangeNode *node, void *runtime,
                                      STimeWindow *window, bool *valid,
                                      int32_t type) {
  // A strict upper bound can equal INT64_MAX. Only a missing bound or
  // a full-domain comparison should keep MAX as the inclusive end.
  bool boundedEnd = false;
  TAOS_CHECK_RETURN(calcStreamWinRange(node, runtime, window, &boundedEnd,
                                       type, false));
  *valid = !boundedEnd || window->ekey != INT64_MIN;
  if (*valid && boundedEnd) --window->ekey;
  return TSDB_CODE_SUCCESS;
}

int32_t streamCalcClosedWinTimeRange(STimeRangeNode *node, void *runtime, STimeWindow *window) {
  return calcStreamWinRange(node, runtime, window, NULL, 3, true);
}

int32_t timestampJoinKeyFunction(SScalarParam *pInput, int32_t inputNum,
                               SScalarParam *pOutput) {
  if (inputNum != 2 || !pInput || !pOutput || !pOutput->columnData ||
      !pInput[0].columnData || !pInput[1].columnData ||
      GET_PARAM_TYPE(&pInput[0]) != TSDB_DATA_TYPE_TIMESTAMP ||
      GET_PARAM_TYPE(&pInput[1]) != TSDB_DATA_TYPE_TINYINT ||
      pInput[1].numOfRows != 1 || colDataIsNull_s(pInput[1].columnData, 0)) {
    return TSDB_CODE_INVALID_PARA;
  }
  SColumnInfoData *input = pInput[0].columnData;
  int8_t prec = *(int8_t *)colDataGetData(pInput[1].columnData, 0);
  if (prec < TSDB_TIME_PRECISION_MILLI || prec > TSDB_TIME_PRECISION_NANO) {
    return TSDB_CODE_INVALID_PARA;
  }
  int64_t ticks = TSDB_TICK_PER_SECOND(prec);
  int64_t nanosPerTick = 1000000000 / ticks;
  struct {
    VarDataLenT len;
    char data[sizeof(int64_t) + sizeof(int32_t)];
  } key = {.len = sizeof(key.data)};
  for (int32_t i = 0; i < pInput[0].numOfRows; ++i) {
    if (colDataIsNull_s(input, i)) {
      colDataSetNULL(pOutput->columnData, i);
      continue;
    }
    // Split before scaling so the fractional part always fits in 32 bits.
    int64_t ts = *(int64_t *)colDataGetData(input, i);
    int64_t seconds = ts / ticks;
    int32_t nanos = (int32_t)((ts % ticks) * nanosPerTick);
    // Bias signed fields and store big-endian for bytewise time ordering.
    uint64_t secKey = htobe64((uint64_t)seconds ^ (UINT64_C(1) << 63));
    uint32_t nsKey = htonl((uint32_t)nanos ^ (UINT32_C(1) << 31));
    memcpy(key.data, &secKey, sizeof(secKey));
    memcpy(key.data + sizeof(secKey), &nsKey, sizeof(nsKey));
    int32_t code = colDataSetVal(pOutput->columnData, i, (char *)&key, false);
    if (code != TSDB_CODE_SUCCESS) return code;
  }
  pOutput->numOfRows = pInput[0].numOfRows;
  return TSDB_CODE_SUCCESS;
}

// __timestamp_scale(expr, target_precision)  -  internal scalar function
// Scales a TIMESTAMP column from its source precision to target precision
int32_t timestampScaleFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput) {
  SColumnInfoData *pInputData  = pInput[0].columnData;
  SColumnInfoData *pOutputData = pOutput->columnData;

  // Second parameter is a constant: the target precision (0=ms, 1=micros, 2=ns)
  int8_t targetPrec = 0;
  if (pInput[1].numOfRows == 1 && !colDataIsNull_s(pInput[1].columnData, 0)) {
    targetPrec = *(int8_t *)colDataGetData(pInput[1].columnData, 0);
  }

  int8_t srcPrec = pInputData->info.precision;
  pOutputData->info.precision = targetPrec;
  bool checkRange = inputNum == 3 && pInput[2].numOfRows == 1 &&
                    !colDataIsNull_s(pInput[2].columnData, 0) &&
                    *(bool *)colDataGetData(pInput[2].columnData, 0);

  int64_t *in  = (int64_t *)pInputData->pData;
  int64_t *out = (int64_t *)pOutputData->pData;

  for (int32_t i = 0; i < pInput[0].numOfRows; ++i) {
    if (colDataIsNull_s(pInputData, i)) {
      colDataSetNULL(pOutputData, i);
      continue;
    }
    int32_t code = convertTimePrecisionChecked(in[i], srcPrec, targetPrec,
                                               &out[i]);
    if (checkRange && code == TSDB_CODE_OUT_OF_RANGE) {
      return TSDB_CODE_TDB_TIMESTAMP_OUT_OF_RANGE;
    }
    SCL_ERR_RET(code);
  }

  pOutput->numOfRows = pInput[0].numOfRows;
  return TSDB_CODE_SUCCESS;
}
