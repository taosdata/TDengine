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

#include <math.h>
#include <stdio.h>
#include <string.h>
#ifndef WINDOWS
#include <strings.h>
#endif

#include "decimal.h"
#include "functionMgt.h"
#include "os.h"
#include "scalar.h"
#include "sclInt.h"
#include "taoserror.h"
#include "tdatablock.h"
#include "tlog.h"

// MySQL FORMAT caps the decimal count at 30. A finite double's fixed-point
// form is at most 309 integer digits (DBL_MAX is about 1.8e308), plus sign,
// dot, 30 fraction digits, one extra digit for a leading carry of '1', and
// NUL. The grouped buffer adds one separator per three integer digits.
// FORMAT_OUT_CONTENT is the longest string actually published; translate
// declares the BINARY result as this many content bytes (schema adds the
// varstr header on top).
#define FORMAT_MAX_DECIMALS 30
#define FORMAT_NUM_BUF      400
#define FORMAT_OUT_BUF      (FORMAT_OUT_CONTENT + 1)

// Both supported locales group by 3. en_US is index 0 and the fallback.
typedef struct {
  const char* name;
  char        thousandsSep;
  char        decimalSep;
} SFormatLocale;

static const SFormatLocale formatLocales[] = {
    {"en_US", ',', '.'},
    {"de_DE", '.', ','},
};

// True only for a known locale name. NULL is not a supported name; the
// translate path treats a NULL constant as "fall back at runtime".
bool formatLocaleSupported(const char* locale) {
  if (locale == NULL) return false;
  for (size_t i = 0; i < sizeof(formatLocales) / sizeof(formatLocales[0]); ++i) {
    if (strcasecmp(locale, formatLocales[i].name) == 0) return true;
  }
  return false;
}

// Unknown or NULL locale falls back to en_US. A non-NULL miss is logged so a
// runtime (non-constant) locale that slipped past translate is visible.
static const SFormatLocale* formatLocaleLookup(const char* locale) {
  if (locale != NULL) {
    for (size_t i = 0; i < sizeof(formatLocales) / sizeof(formatLocales[0]); ++i) {
      if (strcasecmp(locale, formatLocales[i].name) == 0) return &formatLocales[i];
    }
    uWarn("format function: unknown locale '%s', fallback to en_US", locale);
  }
  return &formatLocales[0];
}

// MySQL: negative D counts as 0, D above 30 is capped, non-integers round
// half away from zero. NaN has no meaningful place count, so it becomes 0.
// Range is decided on the double BEFORE the int32_t cast: D is an integer
// family (including BIGINT), and casting a value >= 2^31 to int32_t is
// undefined. floor(d + 0.5) is half-away-from-zero for non-negative d.
static int32_t formatNormalizeD(double d) {
  if (!isfinite(d) || d < 0) return 0;
  if (d > FORMAT_MAX_DECIMALS) return FORMAT_MAX_DECIMALS;
  return (int32_t)floor(d + 0.5);
}

// Insert thousandsSep every 3 integer digits from the right. If decimals > 0,
// emit decimalSep and exactly `decimals` already-padded fraction digits.
// Bounds-check each byte before writing so a short buffer never overflows.
static int32_t formatApplyGrouping(const char* pNum, int32_t decimals, const SFormatLocale* pLocale, char* pOut,
                                   int32_t outLen) {
  if (pNum == NULL || pLocale == NULL || pOut == NULL || outLen <= 0) {
    return TSDB_CODE_INVALID_PARA;
  }

  bool        negative = (pNum[0] == '-');
  const char* digits = negative ? pNum + 1 : pNum;
  const char* dot = strchr(digits, '.');
  int32_t     intLen = dot != NULL ? (int32_t)(dot - digits) : (int32_t)strlen(digits);
  int32_t     pos = 0;

  if (negative) {
    if (pos + 1 >= outLen) return TSDB_CODE_OUT_OF_MEMORY;
    pOut[pos++] = '-';
  }
  for (int32_t i = 0; i < intLen; ++i) {
    // A separator is due when the remaining integer digits (including this
    // one) are a positive multiple of 3, but never before the first digit.
    if (i > 0 && (intLen - i) % 3 == 0) {
      if (pos + 1 >= outLen) return TSDB_CODE_OUT_OF_MEMORY;
      pOut[pos++] = pLocale->thousandsSep;
    }
    if (pos + 1 >= outLen) return TSDB_CODE_OUT_OF_MEMORY;
    pOut[pos++] = digits[i];
  }
  if (decimals > 0 && dot != NULL) {
    if (pos + 1 >= outLen) return TSDB_CODE_OUT_OF_MEMORY;
    pOut[pos++] = pLocale->decimalSep;
    for (int32_t i = 0; i < decimals && dot[1 + i] != '\0'; ++i) {
      if (pos + 1 >= outLen) return TSDB_CODE_OUT_OF_MEMORY;
      pOut[pos++] = dot[1 + i];
    }
  }
  pOut[pos] = '\0';
  return TSDB_CODE_SUCCESS;
}

// Carry into the digit at pText[idx]. Walk left, skipping '.'. A leading '-'
// is never a digit: if the leftmost digit overflows, shift the buffer right
// by one and insert '1', keeping the sign in front. Callers pass a
// FORMAT_NUM_BUF so there is room for that extra character.
// Returns an error instead of leaving a half-updated buffer: once digits have
// been turned into '0', failing to insert the leading '1' would publish a
// value that is orders of magnitude too small.
static int32_t formatCarry(char* pText, int32_t idx) {
  if (pText == NULL) {
    uError("formatCarry: null text");
    return TSDB_CODE_INVALID_PARA;
  }
  int32_t len = (int32_t)strlen(pText);
  if (idx < 0 || idx >= len || pText[idx] < '0' || pText[idx] > '9') {
    uError("formatCarry: index %d is not a digit in '%s'", idx, pText);
    return TSDB_CODE_INVALID_PARA;
  }

  while (idx >= 0) {
    char ch = pText[idx];
    if (ch == '.') {
      --idx;
      continue;
    }
    // Stop at the sign. The overflow is handled by inserting '1' below.
    if (ch < '0' || ch > '9') break;
    if (ch < '9') {
      pText[idx] = (char)(ch + 1);
      return TSDB_CODE_SUCCESS;
    }
    pText[idx] = '0';
    --idx;
  }

  // Every digit to the left overflowed. Need one extra byte plus the NUL.
  // Check room BEFORE zeroing is no longer possible (the walk already wrote),
  // so a failure here is reported and the caller must not publish pText.
  if (len + 1 >= FORMAT_NUM_BUF) {
    uError("formatCarry: no room to insert leading 1 into '%s'", pText);
    return TSDB_CODE_OUT_OF_MEMORY;
  }
  int32_t insertAt = (idx >= 0 && pText[idx] == '-') ? idx + 1 : 0;
  (void)memmove(pText + insertAt + 1, pText + insertAt, (size_t)(len - insertAt + 1));
  pText[insertAt] = '1';
  return TSDB_CODE_SUCCESS;
}

// Round a NUL-terminated decimal text in place, half away from zero.
// A dropped digit >= '5' increases the absolute value; formatCarry does that
// for both signs because it skips '-'. After a carry the dot may have moved
// (a leading '1' was inserted), so it is located again before truncation.
static int32_t formatRoundDecimalText(char* pText, int32_t decimals) {
  int32_t code = TSDB_CODE_SUCCESS;
  if (pText == NULL || decimals < 0) return TSDB_CODE_INVALID_PARA;

  int32_t len = (int32_t)strlen(pText);
  char*   dot = strchr(pText, '.');

  if (decimals == 0) {
    if (dot == NULL) return TSDB_CODE_SUCCESS;
    // First fraction digit is the one being dropped. Carry into the last
    // integer digit, which is the character immediately before the dot.
    // Guard a leading '-' ("-.5" is not produced by decimalToStr, but a
    // carry into the sign would corrupt the buffer).
    if (dot[1] >= '5') {
      int32_t carryIdx = (int32_t)(dot - pText) - 1;
      // ".5" (carryIdx < 0) and "-.5" both have no integer digit. Neither is
      // produced by decimalToStr or snprintf("%f"); reject both rather than
      // cutting the dot and publishing an empty string.
      if (carryIdx < 0 || pText[carryIdx] == '-') {
        uError("formatRoundDecimalText: no integer digit before dot in '%s'", pText);
        return TSDB_CODE_INVALID_PARA;
      }
      code = formatCarry(pText, carryIdx);
      if (code != TSDB_CODE_SUCCESS) return code;
      dot = strchr(pText, '.');
      if (dot == NULL) return TSDB_CODE_SUCCESS;
    }
    *dot = '\0';
    return TSDB_CODE_SUCCESS;
  }

  if (dot == NULL) {
    // No fraction yet: append '.' and exactly `decimals` zeros.
    if (len + 1 + decimals >= FORMAT_NUM_BUF) return TSDB_CODE_OUT_OF_MEMORY;
    pText[len++] = '.';
    for (int32_t i = 0; i < decimals; ++i) pText[len++] = '0';
    pText[len] = '\0';
    return TSDB_CODE_SUCCESS;
  }

  int32_t fracLen = (int32_t)strlen(dot + 1);
  if (fracLen > decimals) {
    // dot[1 + decimals] is the first dropped digit. The last kept digit is
    // one position to its left: index (dot - pText) + decimals.
    // Plan snippet used the same index; it already points at the kept digit,
    // not the dropped one. Example: "9.999", decimals 2 -> index of the
    // second '9', carry yields "10.009", then truncate to "10.00".
    if (dot[1 + decimals] >= '5') {
      code = formatCarry(pText, (int32_t)(dot - pText) + decimals);
      if (code != TSDB_CODE_SUCCESS) return code;
      // Carry may have inserted a leading '1' and moved the dot.
      dot = strchr(pText, '.');
      if (dot == NULL) return TSDB_CODE_SUCCESS;
    }
    dot[1 + decimals] = '\0';
    return TSDB_CODE_SUCCESS;
  }

  if (len + (decimals - fracLen) >= FORMAT_NUM_BUF) return TSDB_CODE_OUT_OF_MEMORY;
  for (int32_t i = fracLen; i < decimals; ++i) {
    int32_t cur = (int32_t)strlen(pText);
    pText[cur] = '0';
    pText[cur + 1] = '\0';
  }
  return TSDB_CODE_SUCCESS;
}

// snprintf("%f") of -0.0 can keep the sign ("-0.00"). MySQL FORMAT of a value
// that rounds to zero is unsigned, so drop a leading '-' when every digit is 0.
static void formatStripNegativeZero(char* pText) {
  if (pText == NULL || pText[0] != '-') return;
  for (const char* p = pText + 1; *p != '\0'; ++p) {
    if (*p >= '1' && *p <= '9') return;
  }
  (void)memmove(pText, pText + 1, strlen(pText + 1) + 1);
}

// Copy a locale cell into a NUL-terminated UTF-8 buffer. NCHAR is UCS4 and
// must not be passed to strcasecmp. Returns false after logging on failure;
// the caller sets that output row to NULL.
static bool formatLocaleText(const SScalarParam* pParam, int32_t row, char* buf, int32_t bufLen) {
  char*   data = colDataGetData(pParam->columnData, row);
  int32_t bytes = varDataLen(data);
  if (GET_PARAM_TYPE(pParam) == TSDB_DATA_TYPE_NCHAR) {
    int32_t converted = taosUcs4ToMbs((TdUcs4*)varDataVal(data), bytes, buf, pParam->charsetCxt);
    if (converted < 0 || converted >= bufLen) {
      uError("formatFunction: locale NCHAR to UTF-8 failed, bytes:%d converted:%d", bytes, converted);
      return false;
    }
    buf[converted] = '\0';
    return true;
  }
  // varDataLen is unsigned, so a negative check is dead. A non-positive
  // buffer would make bufLen - 1 wrap in the log; reject it explicitly.
  if (bufLen <= 0 || bytes >= bufLen) {
    uError("formatFunction: locale text length %d exceeds buffer %d", (int32_t)bytes, bufLen);
    return false;
  }
  if (bytes > 0) (void)memcpy(buf, varDataVal(data), (size_t)bytes);
  buf[bytes] = '\0';
  return true;
}

int32_t formatFunction(SScalarParam* pInput, int32_t inputNum, SScalarParam* pOutput) {
  int32_t          code = TSDB_CODE_SUCCESS;
  SColumnInfoData* pOutputData = pOutput->columnData;
  int8_t           xType = GET_PARAM_TYPE(&pInput[0]);
  int8_t           dType = GET_PARAM_TYPE(&pInput[1]);
  int32_t          numOfRows = TMAX(pInput[0].numOfRows, pInput[1].numOfRows);
  char*            out = NULL;

  if (inputNum == 3) numOfRows = TMAX(numOfRows, pInput[2].numOfRows);

  // One reusable varstr slot. Freed on every return path below.
  out = taosMemoryCalloc(1, FORMAT_OUT_BUF + VARSTR_HEADER_SIZE);
  if (out == NULL) return terrno;

  // A NULL-typed argument makes the whole result NULL.
  if (IS_NULL_TYPE(xType) || IS_NULL_TYPE(dType) || (inputNum == 3 && IS_NULL_TYPE(GET_PARAM_TYPE(&pInput[2])))) {
    colDataSetNNULL(pOutputData, 0, numOfRows);
    pOutput->numOfRows = numOfRows;
    taosMemoryFree(out);
    return TSDB_CODE_SUCCESS;
  }

  for (int32_t i = 0; i < numOfRows; ++i) {
    int32_t xRow = (pInput[0].numOfRows == 1) ? 0 : i;
    int32_t dRow = (pInput[1].numOfRows == 1) ? 0 : i;
    bool    rowNull = colDataIsNull_s(pInput[0].columnData, xRow) || colDataIsNull_s(pInput[1].columnData, dRow);
    if (!rowNull && inputNum == 3) {
      int32_t lRow = (pInput[2].numOfRows == 1) ? 0 : i;
      rowNull = colDataIsNull_s(pInput[2].columnData, lRow);
    }
    if (rowNull) {
      colDataSetNULL(pOutputData, i);
      continue;
    }

    double  dValue = 0;
    int32_t decimals = 0;
    GET_TYPED_DATA(dValue, double, dType, colDataGetData(pInput[1].columnData, dRow),
                   typeGetTypeModFromColInfo(&pInput[1].columnData->info));
    decimals = formatNormalizeD(dValue);

    const SFormatLocale* pLocale = &formatLocales[0];
    if (inputNum == 3) {
      int32_t lRow = (pInput[2].numOfRows == 1) ? 0 : i;
      char    localeBuf[FORMAT_LOCALE_BUF] = {0};
      if (!formatLocaleText(&pInput[2], lRow, localeBuf, (int32_t)sizeof(localeBuf))) {
        colDataSetNULL(pOutputData, i);
        continue;
      }
      pLocale = formatLocaleLookup(localeBuf);
    }

    char numBuf[FORMAT_NUM_BUF] = {0};
    if (IS_DECIMAL_TYPE(xType)) {
      // DECIMAL stays exact: decimalToStr then text rounding. Never double.
      char* pData = colDataGetData(pInput[0].columnData, xRow);
      code = decimalToStr((DecimalType*)pData, xType, pInput[0].columnData->info.precision,
                          pInput[0].columnData->info.scale, numBuf, (int32_t)sizeof(numBuf));
      if (code != TSDB_CODE_SUCCESS) break;
      code = formatRoundDecimalText(numBuf, decimals);
      if (code != TSDB_CODE_SUCCESS) break;
    } else {
      double xValue = 0;
      GET_TYPED_DATA(xValue, double, xType, colDataGetData(pInput[0].columnData, xRow),
                     typeGetTypeModFromColInfo(&pInput[0].columnData->info));
      if (isnan(xValue) || isinf(xValue)) {
        colDataSetNULL(pOutputData, i);
        continue;
      }
      // %f already rounds half away from zero on glibc; do not round again.
      // A truncated %f would publish a wrong number. The buffer is sized for
      // every finite double, so overflow here is a bug, not a user error.
      int32_t written = snprintf(numBuf, sizeof(numBuf), "%.*f", decimals, xValue);
      if (written < 0 || written >= (int32_t)sizeof(numBuf)) {
        uError("formatFunction: numeric text truncated, written:%d buf:%d", written, (int32_t)sizeof(numBuf));
        code = TSDB_CODE_FUNC_FUNTION_ERROR;
        break;
      }
    }

    formatStripNegativeZero(numBuf);

    char grouped[FORMAT_OUT_BUF] = {0};
    code = formatApplyGrouping(numBuf, decimals, pLocale, grouped, (int32_t)sizeof(grouped));
    if (code != TSDB_CODE_SUCCESS) break;

    int32_t outLen = (int32_t)strlen(grouped);
    (void)memcpy(varDataVal(out), grouped, (size_t)outLen);
    varDataSetLen(out, outLen);
    code = colDataSetVal(pOutputData, i, out, false);
    if (code != TSDB_CODE_SUCCESS) break;
  }

  taosMemoryFree(out);
  // On failure rows i..numOfRows-1 were never written. Publishing the full
  // input count would expose uninitialized cells, so leave numOfRows unset
  // and let the caller discard the block. Same convention as sysdateFunction.
  if (code != TSDB_CODE_SUCCESS) {
    uError("formatFunction failed, code:0x%" PRIx32, (uint32_t)code);
    return code;
  }
  if (pOutput != NULL) {
    pOutput->numOfRows = numOfRows;
  }
  return code;
}
