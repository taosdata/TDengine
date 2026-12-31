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

#include "builtins.h"
#include "builtinsimpl.h"
#include "cJSON.h"
#include "crypt.h"
#include "decimal.h"
#include "functionMgt.h"
#include "functionMgtInt.h"
#include "geomFunc.h"
#include "nodes.h"
#include "querynodes.h"
#include "scalar.h"
#include "taes.h"
#include "tanalytics.h"
#include "taoserror.h"
#include "tbase64.h"
#include "tcompare.h"
#include "tglobal.h"
#include "tlog.h"
#include "tmysqltime.h"
#include "ttime.h"
#include "ttypes.h"
#include "tvariant.h"

static int32_t buildFuncErrMsg(char* pErrBuf, int32_t len, int32_t errCode, const char* pFormat, ...) {
  va_list vArgList;
  va_start(vArgList, pFormat);
  (void)vsnprintf(pErrBuf, len, pFormat, vArgList);
  va_end(vArgList);
  return errCode;
}

static int32_t invaildFuncParaNumErrMsg(char* pErrBuf, int32_t len, const char* pFuncName) {
  return buildFuncErrMsg(pErrBuf, len, TSDB_CODE_FUNC_FUNTION_PARA_NUM, "Invalid number of parameters : %s", pFuncName);
}

static int32_t invaildFuncParaTypeErrMsg(char* pErrBuf, int32_t len, const char* pFuncName) {
  return buildFuncErrMsg(pErrBuf, len, TSDB_CODE_FUNC_FUNTION_PARA_TYPE, "Invalid parameter data type : %s", pFuncName);
}

static int32_t invaildFuncParaValueErrMsg(char* pErrBuf, int32_t len, const char* pFuncName) {
  return buildFuncErrMsg(pErrBuf, len, TSDB_CODE_FUNC_FUNTION_PARA_VALUE, "Invalid parameter value : %s", pFuncName);
}

#if !defined(TD_ENTERPRISE) && !defined(TD_ASTRA)
static int32_t enterpriseOnlyFuncErrMsg(char* pErrBuf, int32_t len, const char* pFuncName) {
  return buildFuncErrMsg(pErrBuf, len, TSDB_CODE_OPS_NOT_SUPPORT,
                         "%s is only supported in TDengine Enterprise edition", pFuncName);
}
#endif

static int32_t validateTimeUnitParam(uint8_t dbPrec, const SValueNode* pVal) {
  if (!IS_DURATION_VAL(pVal->flag)) {
    return TSDB_CODE_FUNC_TIME_UNIT_INVALID;
  }

  if (TSDB_TIME_PRECISION_MILLI == dbPrec &&
      (0 == strcasecmp(pVal->literal, "1u") || 0 == strcasecmp(pVal->literal, "1b"))) {
    return TSDB_CODE_FUNC_TIME_UNIT_TOO_SMALL;
  }

  if (TSDB_TIME_PRECISION_MICRO == dbPrec && 0 == strcasecmp(pVal->literal, "1b")) {
    return TSDB_CODE_FUNC_TIME_UNIT_TOO_SMALL;
  }

  if (pVal->literal[0] != '1' ||
      (pVal->literal[1] != 'u' && pVal->literal[1] != 'a' && pVal->literal[1] != 's' && pVal->literal[1] != 'm' &&
       pVal->literal[1] != 'h' && pVal->literal[1] != 'd' && pVal->literal[1] != 'w' && pVal->literal[1] != 'b')) {
    return TSDB_CODE_FUNC_TIME_UNIT_INVALID;
  }

  return TSDB_CODE_SUCCESS;
}

/*
 * Extended time-unit validator for TIMETRUNCATE only.
 * Identical to validateTimeUnitParam but also accepts 1n/1q/1y
 * (natural calendar units: month, quarter, year).
 * All units still require a multiplier of exactly 1; Nx (N>1) is invalid.
 */
static int32_t validateTimeUnitParamEx(uint8_t dbPrec, const SValueNode* pVal) {
  if (!IS_DURATION_VAL(pVal->flag)) {
    return TSDB_CODE_FUNC_TIME_UNIT_INVALID;
  }

  if (TSDB_TIME_PRECISION_MILLI == dbPrec &&
      (0 == strcasecmp(pVal->literal, "1u") || 0 == strcasecmp(pVal->literal, "1b"))) {
    return TSDB_CODE_FUNC_TIME_UNIT_TOO_SMALL;
  }

  if (TSDB_TIME_PRECISION_MICRO == dbPrec && 0 == strcasecmp(pVal->literal, "1b")) {
    return TSDB_CODE_FUNC_TIME_UNIT_TOO_SMALL;
  }

  if (pVal->literal[0] != '1' ||
      (pVal->literal[1] != 'u' && pVal->literal[1] != 'a' && pVal->literal[1] != 's' && pVal->literal[1] != 'm' &&
       pVal->literal[1] != 'h' && pVal->literal[1] != 'd' && pVal->literal[1] != 'w' && pVal->literal[1] != 'b' &&
       pVal->literal[1] != 'n' && pVal->literal[1] != 'q' && pVal->literal[1] != 'y')) {
    return TSDB_CODE_FUNC_TIME_UNIT_INVALID;
  }

  return TSDB_CODE_SUCCESS;
}

/* Following are valid ISO-8601 timezone format:
 * 1 z/Z
 * 2 +/-hh:mm
 * 3 +/-hhmm
 * 4 +/-hh
 */
static bool validateTimezoneFormat(const SValueNode* pVal) {
  if (TSDB_DATA_TYPE_BINARY != pVal->node.resType.type) {
    return false;
  }

  char*   tz = varDataVal(pVal->datum.p);
  int32_t len = varDataLen(pVal->datum.p);

  if (len <= 0 || len == 2 || len == 4 || len > 6) {
    return false;
  }

  if (len == 1) {
    return (tz[0] == 'z' || tz[0] == 'Z');
  }

  if (tz[0] != '+' && tz[0] != '-') {
    return false;
  }

  char h1 = tz[1], h2 = tz[2], m1, m2;
  if (len == 3) {
    m1 = '0';
    m2 = '0';
  } else if (len == 5) {
    m1 = tz[3];
    m2 = tz[4];
  } else if (tz[3] != ':') {
    return false;
  } else {
    m1 = tz[4];
    m2 = tz[5];
  }

  if (h1 < '0' || h1 > '1' || h2 < '0' || h2 > '9' || m1 < '0' || m1 > '5' || m2 < '0' || m2 > '9') {
    return false;
  }

  int h = (h1 - '0') * 10 + (h2 - '0');
  int m = (m1 - '0') * 10 + (m2 - '0');
  return (h < 14 && m < 60) || (h == 14 && m == 0);
}

static int32_t countTrailingSpaces(const SValueNode* pVal, bool isLtrim) {
  int32_t numOfSpaces = 0;
  int32_t len = varDataLen(pVal->datum.p);
  char*   str = varDataVal(pVal->datum.p);

  int32_t startPos = isLtrim ? 0 : len - 1;
  int32_t step = isLtrim ? 1 : -1;
  for (int32_t i = startPos; i < len || i >= 0; i += step) {
    if (!isspace(str[i])) {
      break;
    }
    numOfSpaces++;
  }

  return numOfSpaces;
}

/*
 * Extract fixed UTC offset (+HHMM/-HHMM) from timezone display text.
 *
 * Inputs come from pTimezoneNameMap or tsTimezoneStr and are generated by
 * taosFormatTimezoneStr() or equivalent platform-specific formatting. The
 * display string as a whole is not ISO 8601, but its trailing offset uses ISO
 * 8601 sign semantics (local time = UTC + offset). Callers that pass the
 * extracted value to a POSIX TZ parser must flip its sign.
 *
 * Expected display examples:
 *   "Asia/Shanghai (CST, +0800)"
 *   "US/Eastern (EST, -0500)"
 *   "System (UTC, +0000)"
 *
 * Searches for ", +" or ", -" to locate the offset, so any abbreviation
 * (CST, EST, UTC, ...) is handled uniformly.
 *
 * Returns true and writes a 5-byte offset string when found, otherwise false.
 */
static bool extractUtcOffsetFromTzDisplay(const char* display, char* out, int32_t outLen) {
  if (display == NULL || out == NULL || outLen < 6) {
    return false;
  }

  /* Find ", +" or ", -"  -  the comma-space before the sign of the offset */
  const char* p = strstr(display, ", +");
  if (p == NULL) {
    p = strstr(display, ", -");
  }
  if (p == NULL) {
    return false;
  }

  p += 2; /* skip ", " to point at '+' or '-' */
  if (!isdigit((unsigned char)p[1]) || !isdigit((unsigned char)p[2]) ||
      !isdigit((unsigned char)p[3]) || !isdigit((unsigned char)p[4])) {
    return false;
  }

  (void)memcpy(out, p, 5);
  out[5] = '\0';
  return true;
}

// Flip the leading sign in place when converting between ISO 8601 and POSIX
// timezone offset conventions. NULL pointers and strings without a leading
// sign are left unchanged.
static void flipTimezoneOffsetSign(char* offset) {
  if (offset == NULL) {
    return;
  }
  if (offset[0] == '+') {
    offset[0] = '-';
  } else if (offset[0] == '-') {
    offset[0] = '+';
  }
}

/*
 * Heuristic: treat a timezone name as an IANA region-based name iff it
 * contains '/'.  Examples: "Asia/Shanghai", "America/New_York", "Europe/London".
 * Everything else  -  "+0800", "UTC-2", "GMT+5", "CST", etc.  -  is treated as
 * non-IANA and uses POSIX sign convention which must be converted for ISO 8601.
 *
 * Known limitations of the '/' test (acceptable because inputs come from the
 * tz database name map, not arbitrary user strings):
 *  - Bare UTC-equivalent abbreviations ("UTC", "GMT", "Z") have no '/', so they
 *    are classified non-IANA.  That is fine: they carry no sign, so the POSIX
 *    sign-flip below is a no-op for them, and isUtcZeroOffsetName() guards the
 *    flip explicitly so a zero offset is never inverted.
 *  - A malformed name that happens to contain '/' (e.g. "UTC+8/DST") would be
 *    misclassified as IANA and passed through unconverted.  Such strings do not
 *    occur in the tz name map, so this is left as a documented edge case.
 */
static bool isIANATimezoneName(const char *name) {
  if (name == NULL || name[0] == '\0') return false;
  return (strchr(name, '/') != NULL);
}

/*
 * Well-known UTC-equivalent zone names that carry a zero offset and therefore
 * need no POSIX->ISO sign conversion.  Matched case-insensitively as the whole
 * token, so offset-bearing forms like "UTC+8" / "GMT-5" are intentionally NOT
 * matched and still get converted.
 */
static bool isUtcZeroOffsetName(const char *name) {
  return strcasecmp(name, "UTC") == 0 || strcasecmp(name, "GMT") == 0 ||
         strcasecmp(name, "UT") == 0 || strcasecmp(name, "Z") == 0 ||
         strcasecmp(name, "Zulu") == 0;
}

// Return the full token length so callers can reject truncated rule names.
static int32_t copyTimezoneNameFromDisplay(const char *display, char *out,
                                           int32_t outLen) {
  if (display == NULL || out == NULL || outLen <= 0) {
    return 0;
  }
  const char *space = strchr(display, ' ');
  int32_t nameLen = space ? (int32_t)(space - display) :
                           (int32_t)strlen(display);
  int32_t copyLen = TMIN(nameLen, outLen - 1);
  (void)memcpy(out, display, copyLen);
  out[copyLen] = '\0';
  return nameLen;
}

// Preserve each row's historical/DST rules instead of the display's offset.
static bool extractRuleNameFromTzDisplay(const char *display, char *out,
                                         int32_t outLen) {
  if (display == NULL || out == NULL || outLen <= 0) {
    return false;
  }
  int32_t nameLen = copyTimezoneNameFromDisplay(display, out, outLen);
  if (nameLen <= 0 || nameLen >= outLen) {
    out[0] = '\0';
    return false;
  }
  if (!isIANATimezoneName(out) ||
      nodesValidateTimezoneName(out) != TSDB_CODE_SUCCESS) {
    out[0] = '\0';
    return false;
  }
  return true;
}

// Inject the timezone string as a parameter. For non-IANA timezones,
// useISOOffset selects ISO signs for TO_ISO8601 or POSIX signs for consumers
// that load rules through taosValidateTimezone(). If the display mapping is
// unavailable, prefer a non-ISO session name before the process default.
static int32_t addTimezoneNameParamEx(SNodeList* pList, timezone_t tz,
                                      bool useISOOffset,
                                      const char* sessionTzName) {
  char    buf[TD_TIMEZONE_LEN] = {0};
  char    origTzName[TD_TIMEZONE_LEN] = {0};
  int32_t code = TSDB_CODE_SUCCESS;

  /*
   * Preferred path: use connection/session timezone name map so downstream
   * scalar functions can preserve IANA semantics (DST-aware when applicable).
   */
  if (tz != NULL && pTimezoneNameMap != NULL) {
    char *tzName = (char *)taosHashGet(pTimezoneNameMap, &tz, sizeof(timezone_t));
    if (tzName != NULL) {
      (void)copyTimezoneNameFromDisplay(tzName, buf, sizeof(buf));

      if (!isIANATimezoneName(buf)) {
        if (useISOOffset) {
          /*
           * TO_ISO8601 path: save original tz name for format matching,
           * then extract ISO 8601 offset from display string so the sign
           * is consistent with what the scalar function expects
           * (local = UTC + offset).  E.g. session "UTC-8"  ->  inject "+0800".
           */
          tstrncpy(origTzName, buf, sizeof(origTzName));
          char isoBuf[8] = {0};
          if (extractUtcOffsetFromTzDisplay(tzName, isoBuf, sizeof(isoBuf))) {
            (void)memcpy(buf, isoBuf, strlen(isoBuf) + 1);
          } else {
            /*
             * Display extraction failed: convert the POSIX offset string to ISO
             * in place by flipping its sign (POSIX +H = west = ISO -H).  Without
             * this the scalar function would parse a POSIX offset with the ISO
             * convention and invert the rendered local time.  UTC-equivalent
             * names ("UTC"/"GMT"/"Z") are skipped: they have no sign to flip and
             * must stay zero-offset (the loop would already be a no-op, but the
             * guard makes the intent explicit).
             */
            if (!isUtcZeroOffsetName(buf)) {
              for (char *s = buf; *s != '\0'; ++s) {
                if (*s == '+') {
                  *s = '-';
                  break;
                } else if (*s == '-') {
                  *s = '+';
                  break;
                }
              }
            }
          }
        } else if (buf[0] == '+' || buf[0] == '-') {
          /*
           * TIMETRUNCATE / TO_CHAR path: bare offsets ("+0800") are ambiguous.
           * Prepend "UTC" to make POSIX convention explicit for
           * taosValidateTimezone().
           */
          int slen = (int)strlen(buf);
          if (slen + 3 < TD_TIMEZONE_LEN) {
            memmove(buf + 3, buf, slen + 1);
            memcpy(buf, "UTC", 3);
          }
        } else if (!taosIsNamedTimezoneLiteral(buf)) {
          /* buf has no '/' here (guarded by !isIANATimezoneName above), so
           * this reduces to "neither UTC- nor GMT-prefixed". */
          char offsetBuf[8] = {0};
          if (extractUtcOffsetFromTzDisplay(tzName, offsetBuf, sizeof(offsetBuf))) {
            flipTimezoneOffsetSign(offsetBuf);
            (void)memcpy(buf, offsetBuf, strlen(offsetBuf) + 1);
          }
        }
      }
    }
  }

  // ISO injection still needs the display's offset and format conversion.
  if (!useISOOffset && buf[0] == '\0' && sessionTzName != NULL &&
      sessionTzName[0] != '\0' &&
      sessionTzName[0] != '+' && sessionTzName[0] != '-') {
    tstrncpy(buf, sessionTzName, sizeof(buf));
  }

  if (buf[0] == '\0') {
    /*
     * Fallback when the session timezone handle or its display mapping is
     * unavailable, e.g. when the default snapshot failed.
     *
     * Prefer the default rule name, e.g. "America/New_York" from
     * "America/New_York (EDT, -0400)": the offset in the display is the one
     * in effect when it was formatted, and applying it to every row breaks
     * the other DST season and historical dates.
     *
     * Non-IANA defaults ("UTC-8", "System (UTC, +0800)") have a fixed offset,
     * so extract it from the display for scalar offsetFromTz().  If that also
     * fails, keep legacy behavior and use the leading token.
     */
    if (extractRuleNameFromTzDisplay(tsTimezoneStr, buf, sizeof(buf))) {
      // The scalar layer loads the rules and resolves each row's offset.
    } else if (extractUtcOffsetFromTzDisplay(tsTimezoneStr, buf, sizeof(buf))) {
      if (!useISOOffset) {
        flipTimezoneOffsetSign(buf);
      }
    } else {
      (void)copyTimezoneNameFromDisplay(tsTimezoneStr, buf, sizeof(buf));
    }
  }

  /* Normalize bare +HH / -HH (3 chars) to +HHMM so the ISO8601 suffix is
   * canonical when the connection timezone was set with a short form like
   * SET TIMEZONE '+08'.  Explicit user-supplied params in to_iso8601(ts, '+06')
   * are NOT injected here and are preserved as-is by the scalar function. */
  {
    size_t blen = strlen(buf);
    if (blen == 3 && (buf[0] == '+' || buf[0] == '-') &&
        buf[1] >= '0' && buf[1] <= '9' && buf[2] >= '0' && buf[2] <= '9') {
      buf[3] = '0';
      buf[4] = '0';
      buf[5] = '\0';
    }
  }

  /* For TO_ISO8601: match output offset format to the original SET TIMEZONE
   * input format.  The scalar function's fixed-offset path echoes tzStr
   * verbatim, so Z and colon must already be present in the injected param.
   * - Z/z input   ->  output Z/z
   * - colon input (e.g. +08:00)  ->  insert colon into +/-HHMM  ->  +/-HH:MM
   * - otherwise   ->  keep +/-HHMM as-is */
  if (useISOOffset && origTzName[0] != '\0') {
    if (origTzName[0] == 'Z' || origTzName[0] == 'z') {
      buf[0] = origTzName[0];
      buf[1] = '\0';
    } else if (strchr(origTzName, ':') != NULL) {
      size_t blen = strlen(buf);
      if (blen == 5 && (buf[0] == '+' || buf[0] == '-')) {
        char m0 = buf[3], m1 = buf[4];
        buf[3] = ':';
        buf[4] = m0;
        buf[5] = m1;
        buf[6] = '\0';
      }
    }
  }

  int32_t len = (int32_t)strlen(buf);
  SValueNode* pVal = NULL;
  code = nodesMakeNode(QUERY_NODE_VALUE, (SNode**)&pVal);
  if (pVal == NULL) {
    return code;
  }

  pVal->literal = taosStrndup(buf, len);
  if (pVal->literal == NULL) {
    nodesDestroyNode((SNode*)pVal);
    return terrno;
  }
  pVal->translate = true;
  pVal->node.resType.type = TSDB_DATA_TYPE_BINARY;
  pVal->node.resType.bytes = len + VARSTR_HEADER_SIZE;
  pVal->node.resType.precision = TSDB_TIME_PRECISION_MILLI;
  pVal->datum.p = taosMemoryCalloc(1, len + VARSTR_HEADER_SIZE + 1);
  if (pVal->datum.p == NULL) {
    nodesDestroyNode((SNode*)pVal);
    return terrno;
  }
  varDataSetLen(pVal->datum.p, len);
  tstrncpy(varDataVal(pVal->datum.p), pVal->literal, len + 1);

  code = nodesListAppend(pList, (SNode*)pVal);
  if (TSDB_CODE_SUCCESS != code) {
    nodesDestroyNode((SNode*)pVal);
    return code;
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t addTimezoneNameParam(SNodeList* pList, timezone_t tz, bool useISOOffset) {
  return addTimezoneNameParamEx(pList, tz, useISOOffset, NULL);
}

static int32_t validateTimezoneValueNode(const SValueNode* pValue, char* pErrBuf, int32_t len) {
  if (TSDB_DATA_TYPE_BINARY != pValue->node.resType.type) {
    return buildFuncErrMsg(pErrBuf, len, TSDB_CODE_PAR_INVALID_TIMEZONE,
                           "Invalid or unsupported timezone format");
  }

  char*   tz = varDataVal(pValue->datum.p);
  int32_t tzLen = varDataLen(pValue->datum.p);
  char    tzBuf[TD_TIMEZONE_LEN] = {0};
  int32_t cpLen = TMIN(tzLen, TD_TIMEZONE_LEN - 1);
  (void)memcpy(tzBuf, tz, cpLen);
  tzBuf[cpLen] = '\0';

  int32_t code = taosValidateTimezone(tzBuf, NULL);
  if (code != TSDB_CODE_SUCCESS) {
    // Only a rejected name is the user's fault; a tzalloc() system failure
    // such as EMFILE keeps its own code and message.
    bool isInvalidTzName = (code == TSDB_CODE_PAR_INVALID_TIMEZONE);
    const char* format = isInvalidTzName ?
        "Invalid or unsupported timezone: '%s'" : "%s";
    return buildFuncErrMsg(pErrBuf, len, code, format,
                           isInvalidTzName ? tzBuf : tstrerror(code));
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t addUint8Param(SNodeList** pList, uint8_t param) {
  SValueNode* pVal = NULL;
  int32_t     code = nodesMakeNode(QUERY_NODE_VALUE, (SNode**)&pVal);
  if (pVal == NULL) {
    return code;
  }

  pVal->literal = NULL;
  pVal->translate = true;
  pVal->notReserved = true;
  pVal->node.resType.type = TSDB_DATA_TYPE_TINYINT;
  pVal->node.resType.bytes = tDataTypes[TSDB_DATA_TYPE_TINYINT].bytes;
  pVal->node.resType.precision = param;
  pVal->datum.i = (int64_t)param;
  pVal->typeData = (int64_t)param;

  code = nodesListMakeAppend(pList, (SNode*)pVal);
  if (TSDB_CODE_SUCCESS != code) {
    nodesDestroyNode((SNode*)pVal);
    return code;
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t addPseudoParam(SNodeList** pList) {
  SNode*  pseudoNode = NULL;
  int32_t code = nodesMakeNode(QUERY_NODE_LEFT_VALUE, &pseudoNode);
  if (pseudoNode == NULL) {
    return code;
  }

  code = nodesListMakeAppend(pList, pseudoNode);
  if (TSDB_CODE_SUCCESS != code) {
    nodesDestroyNode(pseudoNode);
    return code;
  }
  return TSDB_CODE_SUCCESS;
}

static SDataType* getSDataTypeFromNode(SNode* pNode) {
  if (pNode == NULL) return NULL;
  if (nodesIsExprNode(pNode)) {
    return &((SExprNode*)pNode)->resType;
  } else {
    return NULL;
  }
}

static bool paramSupportNull(uint64_t typeFlag) {
  return FUNC_MGT_TEST_MASK(typeFlag, FUNC_PARAM_SUPPORT_NULL_TYPE) ||
         FUNC_MGT_TEST_MASK(typeFlag, FUNC_PARAM_SUPPORT_ALL_TYPE);
}

static bool paramSupportBool(uint64_t typeFlag) {
  return FUNC_MGT_TEST_MASK(typeFlag, FUNC_PARAM_SUPPORT_BOOL_TYPE) ||
         FUNC_MGT_TEST_MASK(typeFlag, FUNC_PARAM_SUPPORT_ALL_TYPE);
}

static bool paramSupportTinyint(uint64_t typeFlag) {
  return FUNC_MGT_TEST_MASK(typeFlag, FUNC_PARAM_SUPPORT_TINYINT_TYPE) ||
         FUNC_MGT_TEST_MASK(typeFlag, FUNC_PARAM_SUPPORT_ALL_TYPE) ||
         FUNC_MGT_TEST_MASK(typeFlag, FUNC_PARAM_SUPPORT_NUMERIC_TYPE) ||
         FUNC_MGT_TEST_MASK(typeFlag, FUNC_PARAM_SUPPORT_INTEGER_TYPE) ||
         FUNC_MGT_TEST_MASK(typeFlag, FUNC_PARAM_SUPPORT_UNIX_TS_TYPE);
}

static bool paramSupportSmallint(uint64_t typeFlag) {
  return FUNC_MGT_TEST_MASK(typeFlag, FUNC_PARAM_SUPPORT_SMALLINT_TYPE) ||
         FUNC_MGT_TEST_MASK(typeFlag, FUNC_PARAM_SUPPORT_ALL_TYPE) ||
         FUNC_MGT_TEST_MASK(typeFlag, FUNC_PARAM_SUPPORT_NUMERIC_TYPE) ||
         FUNC_MGT_TEST_MASK(typeFlag, FUNC_PARAM_SUPPORT_INTEGER_TYPE) ||
         FUNC_MGT_TEST_MASK(typeFlag, FUNC_PARAM_SUPPORT_UNIX_TS_TYPE);
}

static bool paramSupportInt(uint64_t typeFlag) {
  return FUNC_MGT_TEST_MASK(typeFlag, FUNC_PARAM_SUPPORT_INT_TYPE) ||
         FUNC_MGT_TEST_MASK(typeFlag, FUNC_PARAM_SUPPORT_ALL_TYPE) ||
         FUNC_MGT_TEST_MASK(typeFlag, FUNC_PARAM_SUPPORT_NUMERIC_TYPE) ||
         FUNC_MGT_TEST_MASK(typeFlag, FUNC_PARAM_SUPPORT_INTEGER_TYPE) ||
         FUNC_MGT_TEST_MASK(typeFlag, FUNC_PARAM_SUPPORT_UNIX_TS_TYPE);
}

static bool paramSupportBigint(uint64_t typeFlag) {
  return FUNC_MGT_TEST_MASK(typeFlag, FUNC_PARAM_SUPPORT_BIGINT_TYPE) ||
         FUNC_MGT_TEST_MASK(typeFlag, FUNC_PARAM_SUPPORT_ALL_TYPE) ||
         FUNC_MGT_TEST_MASK(typeFlag, FUNC_PARAM_SUPPORT_NUMERIC_TYPE) ||
         FUNC_MGT_TEST_MASK(typeFlag, FUNC_PARAM_SUPPORT_INTEGER_TYPE) ||
         FUNC_MGT_TEST_MASK(typeFlag, FUNC_PARAM_SUPPORT_UNIX_TS_TYPE);
}

static bool paramSupportFloat(uint64_t typeFlag) {
  return FUNC_MGT_TEST_MASK(typeFlag, FUNC_PARAM_SUPPORT_FLOAT_TYPE) ||
         FUNC_MGT_TEST_MASK(typeFlag, FUNC_PARAM_SUPPORT_ALL_TYPE) ||
         FUNC_MGT_TEST_MASK(typeFlag, FUNC_PARAM_SUPPORT_NUMERIC_TYPE);
}

static bool paramSupportDouble(uint64_t typeFlag) {
  return FUNC_MGT_TEST_MASK(typeFlag, FUNC_PARAM_SUPPORT_DOUBLE_TYPE) ||
         FUNC_MGT_TEST_MASK(typeFlag, FUNC_PARAM_SUPPORT_ALL_TYPE) ||
         FUNC_MGT_TEST_MASK(typeFlag, FUNC_PARAM_SUPPORT_NUMERIC_TYPE);
}

static bool paramSupportVarchar(uint64_t typeFlag) {
  return FUNC_MGT_TEST_MASK(typeFlag, FUNC_PARAM_SUPPORT_VARCHAR_TYPE) ||
         FUNC_MGT_TEST_MASK(typeFlag, FUNC_PARAM_SUPPORT_ALL_TYPE) ||
         FUNC_MGT_TEST_MASK(typeFlag, FUNC_PARAM_SUPPORT_STRING_TYPE) ||
         FUNC_MGT_TEST_MASK(typeFlag, FUNC_PARAM_SUPPORT_VAR_TYPE) ||
         FUNC_MGT_TEST_MASK(typeFlag, FUNC_PARAM_SUPPORT_UNIX_TS_TYPE);
}

static bool paramSupportTimestamp(uint64_t typeFlag) {
  return FUNC_MGT_TEST_MASK(typeFlag, FUNC_PARAM_SUPPORT_TIMESTAMP_TYPE) ||
         FUNC_MGT_TEST_MASK(typeFlag, FUNC_PARAM_SUPPORT_ALL_TYPE) ||
         FUNC_MGT_TEST_MASK(typeFlag, FUNC_PARAM_SUPPORT_UNIX_TS_TYPE);
}

static bool paramSupportNchar(uint64_t typeFlag) {
  return FUNC_MGT_TEST_MASK(typeFlag, FUNC_PARAM_SUPPORT_NCHAR_TYPE) ||
         FUNC_MGT_TEST_MASK(typeFlag, FUNC_PARAM_SUPPORT_ALL_TYPE) ||
         FUNC_MGT_TEST_MASK(typeFlag, FUNC_PARAM_SUPPORT_STRING_TYPE) ||
         FUNC_MGT_TEST_MASK(typeFlag, FUNC_PARAM_SUPPORT_VAR_TYPE) ||
         FUNC_MGT_TEST_MASK(typeFlag, FUNC_PARAM_SUPPORT_UNIX_TS_TYPE);
}

static bool paramSupportUTinyInt(uint64_t typeFlag) {
  return FUNC_MGT_TEST_MASK(typeFlag, FUNC_PARAM_SUPPORT_UTINYINT_TYPE) ||
         FUNC_MGT_TEST_MASK(typeFlag, FUNC_PARAM_SUPPORT_ALL_TYPE) ||
         FUNC_MGT_TEST_MASK(typeFlag, FUNC_PARAM_SUPPORT_NUMERIC_TYPE) ||
         FUNC_MGT_TEST_MASK(typeFlag, FUNC_PARAM_SUPPORT_INTEGER_TYPE) ||
         FUNC_MGT_TEST_MASK(typeFlag, FUNC_PARAM_SUPPORT_UNIX_TS_TYPE);
}

static bool paramSupportUSmallInt(uint64_t typeFlag) {
  return FUNC_MGT_TEST_MASK(typeFlag, FUNC_PARAM_SUPPORT_USMALLINT_TYPE) ||
         FUNC_MGT_TEST_MASK(typeFlag, FUNC_PARAM_SUPPORT_ALL_TYPE) ||
         FUNC_MGT_TEST_MASK(typeFlag, FUNC_PARAM_SUPPORT_NUMERIC_TYPE) ||
         FUNC_MGT_TEST_MASK(typeFlag, FUNC_PARAM_SUPPORT_INTEGER_TYPE) ||
         FUNC_MGT_TEST_MASK(typeFlag, FUNC_PARAM_SUPPORT_UNIX_TS_TYPE);
}

static bool paramSupportUInt(uint64_t typeFlag) {
  return FUNC_MGT_TEST_MASK(typeFlag, FUNC_PARAM_SUPPORT_UINT_TYPE) ||
         FUNC_MGT_TEST_MASK(typeFlag, FUNC_PARAM_SUPPORT_ALL_TYPE) ||
         FUNC_MGT_TEST_MASK(typeFlag, FUNC_PARAM_SUPPORT_NUMERIC_TYPE) ||
         FUNC_MGT_TEST_MASK(typeFlag, FUNC_PARAM_SUPPORT_INTEGER_TYPE) ||
         FUNC_MGT_TEST_MASK(typeFlag, FUNC_PARAM_SUPPORT_UNIX_TS_TYPE);
}

static bool paramSupportUBigInt(uint64_t typeFlag) {
  return FUNC_MGT_TEST_MASK(typeFlag, FUNC_PARAM_SUPPORT_UBIGINT_TYPE) ||
         FUNC_MGT_TEST_MASK(typeFlag, FUNC_PARAM_SUPPORT_ALL_TYPE) ||
         FUNC_MGT_TEST_MASK(typeFlag, FUNC_PARAM_SUPPORT_NUMERIC_TYPE) ||
         FUNC_MGT_TEST_MASK(typeFlag, FUNC_PARAM_SUPPORT_INTEGER_TYPE) ||
         FUNC_MGT_TEST_MASK(typeFlag, FUNC_PARAM_SUPPORT_UNIX_TS_TYPE);
}

static bool paramSupportJSON(uint64_t typeFlag) {
  return FUNC_MGT_TEST_MASK(typeFlag, FUNC_PARAM_SUPPORT_JSON_TYPE) ||
         FUNC_MGT_TEST_MASK(typeFlag, FUNC_PARAM_SUPPORT_ALL_TYPE) ||
         FUNC_MGT_TEST_MASK(typeFlag, FUNC_PARAM_SUPPORT_VAR_TYPE);
}

static bool paramSupportVarBinary(uint64_t typeFlag) {
  return FUNC_MGT_TEST_MASK(typeFlag, FUNC_PARAM_SUPPORT_VARB_TYPE) ||
         FUNC_MGT_TEST_MASK(typeFlag, FUNC_PARAM_SUPPORT_ALL_TYPE) ||
         FUNC_MGT_TEST_MASK(typeFlag, FUNC_PARAM_SUPPORT_VAR_TYPE) ||
         FUNC_MGT_TEST_MASK(typeFlag, FUNC_PARAM_SUPPORT_STRING_TYPE);
}

static bool paramSupportGeometry(uint64_t typeFlag) {
  return FUNC_MGT_TEST_MASK(typeFlag, FUNC_PARAM_SUPPORT_GEOMETRY_TYPE) ||
         FUNC_MGT_TEST_MASK(typeFlag, FUNC_PARAM_SUPPORT_ALL_TYPE) ||
         FUNC_MGT_TEST_MASK(typeFlag, FUNC_PARAM_SUPPORT_VAR_TYPE);
}

static bool paramSupportDecimal(uint64_t typeFlag) {
  return FUNC_MGT_TEST_MASK(typeFlag, FUNC_PARAM_SUPPORT_DECIMAL_TYPE) ||
         FUNC_MGT_TEST_MASK(typeFlag, FUNC_PARAM_SUPPORT_ALL_TYPE);
}

static bool paramSupportBlob(uint64_t typeFlag) {
  return FUNC_MGT_TEST_MASK(typeFlag, FUNC_PARAM_SUPPORT_BLOB_TYPE) ||
         FUNC_MGT_TEST_MASK(typeFlag, FUNC_PARAM_SUPPORT_ALL_TYPE);
}

static bool paramSupportValueNode(uint64_t typeFlag) {
  return FUNC_MGT_TEST_MASK(typeFlag, FUNC_PARAM_SUPPORT_VALUE_NODE) ||
         FUNC_MGT_TEST_MASK(typeFlag, FUNC_PARAM_SUPPORT_EXPR_NODE);
}

static bool paramSupportOperatorNode(uint64_t typeFlag) {
  return FUNC_MGT_TEST_MASK(typeFlag, FUNC_PARAM_SUPPORT_EXPR_NODE) ||
         FUNC_MGT_TEST_MASK(typeFlag, FUNC_PARAM_SUPPORT_OPERATOR_NODE) ||
         FUNC_MGT_TEST_MASK(typeFlag, FUNC_PARAM_SUPPORT_NOT_VALUE_NODE);
}

static bool paramSupportFunctionNode(uint64_t typeFlag) {
  return FUNC_MGT_TEST_MASK(typeFlag, FUNC_PARAM_SUPPORT_EXPR_NODE) ||
         FUNC_MGT_TEST_MASK(typeFlag, FUNC_PARAM_SUPPORT_FUNCTION_NODE) ||
         FUNC_MGT_TEST_MASK(typeFlag, FUNC_PARAM_SUPPORT_NOT_VALUE_NODE);
}

static bool paramSupportLogicConNode(uint64_t typeFlag) {
  return FUNC_MGT_TEST_MASK(typeFlag, FUNC_PARAM_SUPPORT_EXPR_NODE) ||
         FUNC_MGT_TEST_MASK(typeFlag, FUNC_PARAM_SUPPORT_LOGIC_CONDITION_NODE) ||
         FUNC_MGT_TEST_MASK(typeFlag, FUNC_PARAM_SUPPORT_NOT_VALUE_NODE);
}

static bool paramSupportCaseWhenNode(uint64_t typeFlag) {
  return FUNC_MGT_TEST_MASK(typeFlag, FUNC_PARAM_SUPPORT_EXPR_NODE) ||
         FUNC_MGT_TEST_MASK(typeFlag, FUNC_PARAM_SUPPORT_CASE_WHEN_NODE) ||
         FUNC_MGT_TEST_MASK(typeFlag, FUNC_PARAM_SUPPORT_NOT_VALUE_NODE);
}

static bool paramSupportColumnNode(uint64_t typeFlag) {
  return FUNC_MGT_TEST_MASK(typeFlag, FUNC_PARAM_SUPPORT_EXPR_NODE) ||
         FUNC_MGT_TEST_MASK(typeFlag, FUNC_PARAM_SUPPORT_COLUMN_NODE) ||
         FUNC_MGT_TEST_MASK(typeFlag, FUNC_PARAM_SUPPORT_NOT_VALUE_NODE);
}

static bool paramSupportRemoteValueNode(uint64_t typeFlag) {
  return FUNC_MGT_TEST_MASK(typeFlag, FUNC_PARAM_SUPPORT_REMOTE_VALUE_NODE) ||
         FUNC_MGT_TEST_MASK(typeFlag, FUNC_PARAM_SUPPORT_EXPR_NODE) ||
         FUNC_MGT_TEST_MASK(typeFlag, FUNC_PARAM_SUPPORT_NOT_VALUE_NODE);
}

static bool paramSupportNodeType(SNode* pNode, uint64_t typeFlag) {
  switch (pNode->type) {
    case QUERY_NODE_VALUE:
      return paramSupportValueNode(typeFlag);
    case QUERY_NODE_OPERATOR:
      return paramSupportOperatorNode(typeFlag);
    case QUERY_NODE_FUNCTION:
      return paramSupportFunctionNode(typeFlag);
    case QUERY_NODE_LOGIC_CONDITION:
      return paramSupportLogicConNode(typeFlag);
    case QUERY_NODE_CASE_WHEN:
      return paramSupportCaseWhenNode(typeFlag);
    case QUERY_NODE_COLUMN:
    case QUERY_NODE_OUTER_REF:
      return paramSupportColumnNode(typeFlag);
    case QUERY_NODE_REMOTE_VALUE:
    case QUERY_NODE_CORRELATED_SUBQUERY:
      return paramSupportRemoteValueNode(typeFlag);
    default:
      return false;
  }
}

static bool paramSupportDataType(SDataType* pDataType, uint64_t typeFlag) {
  switch (pDataType->type) {
    case TSDB_DATA_TYPE_NULL:
      return paramSupportNull(typeFlag);
    case TSDB_DATA_TYPE_BOOL:
      return paramSupportBool(typeFlag);
    case TSDB_DATA_TYPE_TINYINT:
      return paramSupportTinyint(typeFlag);
    case TSDB_DATA_TYPE_SMALLINT:
      return paramSupportSmallint(typeFlag);
    case TSDB_DATA_TYPE_INT:
      return paramSupportInt(typeFlag);
    case TSDB_DATA_TYPE_BIGINT:
      return paramSupportBigint(typeFlag);
    case TSDB_DATA_TYPE_FLOAT:
      return paramSupportFloat(typeFlag);
    case TSDB_DATA_TYPE_DOUBLE:
      return paramSupportDouble(typeFlag);
    case TSDB_DATA_TYPE_VARCHAR:
      return paramSupportVarchar(typeFlag);
    case TSDB_DATA_TYPE_TIMESTAMP:
      return paramSupportTimestamp(typeFlag);
    case TSDB_DATA_TYPE_NCHAR:
      return paramSupportNchar(typeFlag);
    case TSDB_DATA_TYPE_UTINYINT:
      return paramSupportUTinyInt(typeFlag);
    case TSDB_DATA_TYPE_USMALLINT:
      return paramSupportUSmallInt(typeFlag);
    case TSDB_DATA_TYPE_UINT:
      return paramSupportUInt(typeFlag);
    case TSDB_DATA_TYPE_UBIGINT:
      return paramSupportUBigInt(typeFlag);
    case TSDB_DATA_TYPE_JSON:
      return paramSupportJSON(typeFlag);
    case TSDB_DATA_TYPE_VARBINARY:
      return paramSupportVarBinary(typeFlag);
    case TSDB_DATA_TYPE_GEOMETRY:
      return paramSupportGeometry(typeFlag);
    case TSDB_DATA_TYPE_DECIMAL64:
    case TSDB_DATA_TYPE_DECIMAL:
      return paramSupportDecimal(typeFlag);
    case TSDB_DATA_TYPE_BLOB:
    case TSDB_DATA_TYPE_MEDIUMBLOB:
      return paramSupportBlob(typeFlag);
    default:

      return false;
  }
}

typedef enum { UNKNOWN_BIN = 0, USER_INPUT_BIN, LINEAR_BIN, LOG_BIN } EHistoBinType;

static int8_t validateHistogramBinType(char* binTypeStr) {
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

static int32_t validateHistogramBinDesc(char* binDescStr, int8_t binType, char* errMsg, int32_t msgLen) {
  const char* msg1 = "HISTOGRAM function requires four parameters";
  const char* msg3 = "HISTOGRAM function invalid format for binDesc parameter";
  const char* msg4 = "HISTOGRAM function binDesc parameter \"count\" should be in range [1, 1000]";
  const char* msg5 = "HISTOGRAM function bin/parameter should be in range [-DBL_MAX, DBL_MAX]";
  const char* msg6 = "HISTOGRAM function binDesc parameter \"width\" cannot be 0";
  const char* msg7 = "HISTOGRAM function binDesc parameter \"start\" cannot be 0 with \"log_bin\" type";
  const char* msg8 = "HISTOGRAM function binDesc parameter \"factor\" cannot be negative or equal to 0/1";
  const char* msg9 = "HISTOGRAM function out of memory";
  char msg10[96] = {0};
  TAOS_UNUSED(snprintf(msg10, sizeof(msg10), "HISTOGRAM user_input requires 2 to %d boundary values",
                       HISTOGRAM_MAX_BINS_NUM + 1));

  cJSON*  binDesc = cJSON_Parse(binDescStr);
  int32_t numOfBins;
  double* intervals;
  if (cJSON_IsObject(binDesc)) { /* linaer/log bins */
    int32_t numOfParams = cJSON_GetArraySize(binDesc);
    int32_t startIndex;
    if (numOfParams < 3 || numOfParams > 4) {
      (void)snprintf(errMsg, msgLen, "%s", msg1);
      cJSON_Delete(binDesc);
      return TSDB_CODE_FUNC_HISTOGRAM_ERROR;
    }

    cJSON* start = cJSON_GetObjectItem(binDesc, "start");
    cJSON* factor = cJSON_GetObjectItem(binDesc, "factor");
    cJSON* width = cJSON_GetObjectItem(binDesc, "width");
    cJSON* count = cJSON_GetObjectItem(binDesc, "count");
    cJSON* infinity = cJSON_GetObjectItem(binDesc, "infinity");
    /* infinity is optional - treat absent as false */
    bool infinityVal = (cJSON_IsBool(infinity) && infinity->valueint != 0);

    /* A four-key object without "infinity" carries an unknown key (e.g. "withnull"), which must be
     * rejected instead of silently ignored; the three-key form (infinity omitted) stays valid. */
    if (numOfParams == 4 && infinity == NULL) {
      (void)snprintf(errMsg, msgLen, "%s", msg3);
      cJSON_Delete(binDesc);
      return TSDB_CODE_FUNC_HISTOGRAM_ERROR;
    }

    if (!cJSON_IsNumber(start) || !cJSON_IsNumber(count) ||
        (infinity != NULL && !cJSON_IsBool(infinity))) {
      (void)snprintf(errMsg, msgLen, "%s", msg3);
      cJSON_Delete(binDesc);
      return TSDB_CODE_FUNC_HISTOGRAM_ERROR;
    }

    if (count->valueint <= 0 || count->valueint > 1000) {  // limit count to 1000
      (void)snprintf(errMsg, msgLen, "%s", msg4);
      cJSON_Delete(binDesc);
      return TSDB_CODE_FUNC_HISTOGRAM_ERROR;
    }

    if (isinf(start->valuedouble) || (width != NULL && isinf(width->valuedouble)) ||
        (factor != NULL && isinf(factor->valuedouble)) || (count != NULL && isinf(count->valuedouble))) {
      (void)snprintf(errMsg, msgLen, "%s", msg5);
      cJSON_Delete(binDesc);
      return TSDB_CODE_FUNC_HISTOGRAM_ERROR;
    }

    int32_t counter = (int32_t)count->valueint;
    if (infinityVal == false) {
      startIndex = 0;
      numOfBins = counter + 1;
    } else {
      startIndex = 1;
      numOfBins = counter + 3;
    }

    intervals = taosMemoryCalloc(numOfBins, sizeof(double));
    if (intervals == NULL) {
      (void)snprintf(errMsg, msgLen, "%s", msg9);
      cJSON_Delete(binDesc);
      return TSDB_CODE_FUNC_HISTOGRAM_ERROR;
    }
    if (cJSON_IsNumber(width) && factor == NULL && binType == LINEAR_BIN) {
      // linear bin process
      if (width->valuedouble == 0) {
        (void)snprintf(errMsg, msgLen, "%s", msg6);
        taosMemoryFree(intervals);
        cJSON_Delete(binDesc);
        return TSDB_CODE_FUNC_HISTOGRAM_ERROR;
      }
      for (int i = 0; i < counter + 1; ++i) {
        intervals[startIndex] = start->valuedouble + i * width->valuedouble;
        if (isinf(intervals[startIndex])) {
          (void)snprintf(errMsg, msgLen, "%s", msg5);
          taosMemoryFree(intervals);
          cJSON_Delete(binDesc);
          return TSDB_CODE_FUNC_HISTOGRAM_ERROR;
        }
        startIndex++;
      }
    } else if (cJSON_IsNumber(factor) && width == NULL && binType == LOG_BIN) {
      // log bin process
      if (start->valuedouble == 0) {
        (void)snprintf(errMsg, msgLen, "%s", msg7);
        taosMemoryFree(intervals);
        cJSON_Delete(binDesc);
        return TSDB_CODE_FUNC_HISTOGRAM_ERROR;
      }
      if (factor->valuedouble < 0 || factor->valuedouble == 0 || factor->valuedouble == 1) {
        (void)snprintf(errMsg, msgLen, "%s", msg8);
        taosMemoryFree(intervals);
        cJSON_Delete(binDesc);
        return TSDB_CODE_FUNC_HISTOGRAM_ERROR;
      }
      for (int i = 0; i < counter + 1; ++i) {
        intervals[startIndex] = start->valuedouble * pow(factor->valuedouble, i * 1.0);
        if (isinf(intervals[startIndex])) {
          (void)snprintf(errMsg, msgLen, "%s", msg5);
          taosMemoryFree(intervals);
          cJSON_Delete(binDesc);
          return TSDB_CODE_FUNC_HISTOGRAM_ERROR;
        }
        startIndex++;
      }
    } else {
      (void)snprintf(errMsg, msgLen, "%s", msg3);
      taosMemoryFree(intervals);
      cJSON_Delete(binDesc);
      return TSDB_CODE_FUNC_HISTOGRAM_ERROR;
    }

    if (infinityVal == true) {
      intervals[0] = -INFINITY;
      intervals[numOfBins - 1] = INFINITY;
      // in case of desc bin orders, -inf/inf should be swapped
      if (numOfBins < 4) {
        return TSDB_CODE_FUNC_HISTOGRAM_ERROR;
      }

      if (intervals[1] > intervals[numOfBins - 2]) {
        TSWAP(intervals[0], intervals[numOfBins - 1]);
      }
    }
  } else if (cJSON_IsArray(binDesc)) { /* user input bins */
    if (binType != USER_INPUT_BIN) {
      (void)snprintf(errMsg, msgLen, "%s", msg3);
      cJSON_Delete(binDesc);
      return TSDB_CODE_FUNC_HISTOGRAM_ERROR;
    }
    numOfBins = cJSON_GetArraySize(binDesc);
    if (numOfBins < 2 || numOfBins > HISTOGRAM_MAX_BINS_NUM + 1) {
      (void)snprintf(errMsg, msgLen, "%s", msg10);
      cJSON_Delete(binDesc);
      return TSDB_CODE_FUNC_HISTOGRAM_ERROR;
    }
    intervals = taosMemoryCalloc(numOfBins, sizeof(double));
    if (intervals == NULL) {
      (void)snprintf(errMsg, msgLen, "%s", msg9);
      cJSON_Delete(binDesc);
      return terrno;
    }
    cJSON* bin = binDesc->child;
    if (bin == NULL) {
      (void)snprintf(errMsg, msgLen, "%s", msg3);
      taosMemoryFree(intervals);
      cJSON_Delete(binDesc);
      return TSDB_CODE_FUNC_HISTOGRAM_ERROR;
    }
    int i = 0;
    while (bin) {
      if (!cJSON_IsNumber(bin)) {
        (void)snprintf(errMsg, msgLen, "%s", msg3);
        taosMemoryFree(intervals);
        cJSON_Delete(binDesc);
        return TSDB_CODE_FUNC_HISTOGRAM_ERROR;
      }
      intervals[i] = bin->valuedouble;
      if (i != 0 && intervals[i] <= intervals[i - 1]) {
        (void)snprintf(errMsg, msgLen, "%s", msg3);
        taosMemoryFree(intervals);
        cJSON_Delete(binDesc);
        return TSDB_CODE_FUNC_HISTOGRAM_ERROR;
      }
      bin = bin->next;
      i++;
    }
  } else {
    (void)snprintf(errMsg, msgLen, "%s", msg3);
    cJSON_Delete(binDesc);
    return TSDB_CODE_FUNC_HISTOGRAM_ERROR;
  }

  // Reject specs that would produce more than HISTOGRAM_MAX_BINS_NUM bins before they reach
  // execution: the linear/log form with "infinity":true makes numOfBins = count + 3, so the
  // aggregate's fixed interbuf (sized for HISTOGRAM_MAX_BINS_NUM bins) would be overrun.
  if (numOfBins - 1 > HISTOGRAM_MAX_BINS_NUM) {
    (void)snprintf(errMsg, msgLen, "HISTOGRAM function generates too many bins, reduce \"count\"");
    cJSON_Delete(binDesc);
    taosMemoryFree(intervals);
    return TSDB_CODE_FUNC_HISTOGRAM_ERROR;
  }

  cJSON_Delete(binDesc);
  taosMemoryFree(intervals);
  return TSDB_CODE_SUCCESS;
}

static int32_t checkRangeValue(SNode* pNode, SParamRange range, bool* isMatch) {
  int32_t code = TSDB_CODE_SUCCESS;
  if (pNode->type == QUERY_NODE_VALUE) {
    SValueNode* pVal = (SValueNode*)pNode;
    if (IS_INTEGER_TYPE(getSDataTypeFromNode(pNode)->type)) {
      if (pVal->datum.i < range.iMinVal || pVal->datum.i > range.iMaxVal) {
        code = TSDB_CODE_FUNC_FUNTION_PARA_RANGE;
        *isMatch = false;
      }
    } else {
      if ((int64_t)pVal->datum.d < range.iMinVal || (int64_t)pVal->datum.d > range.iMaxVal) {
        code = TSDB_CODE_FUNC_FUNTION_PARA_RANGE;
        *isMatch = false;
      }
    }
  } else {
    // for other node type, range check should be done in process function
  }
  return code;
}

static int32_t checkFixedValue(SNode* pNode, const SParamInfo* paramPattern, int32_t paramIdx, bool* isMatch) {
  int32_t code = TSDB_CODE_SUCCESS;
  bool    checkStr = paramSupportVarBinary(paramPattern->validDataType) ||
                  paramSupportVarchar(paramPattern->validDataType) || paramSupportNchar(paramPattern->validDataType);
  if (pNode->type == QUERY_NODE_VALUE) {
    SValueNode* pVal = (SValueNode*)pNode;
    if (!checkStr) {
      for (int32_t k = 0; k < paramPattern->fixedValueSize; k++) {
        if (pVal->datum.i == paramPattern->fixedNumValue[k]) {
          code = TSDB_CODE_SUCCESS;
          *isMatch = true;
          break;
        } else {
          code = TSDB_CODE_FUNC_FUNTION_PARA_VALUE;
          *isMatch = false;
        }
      }
    } else {
      for (int32_t k = 0; k < paramPattern->fixedValueSize; k++) {
        if (taosStrcasecmp(pVal->literal, paramPattern->fixedStrValue[k]) == 0) {
          code = TSDB_CODE_SUCCESS;
          *isMatch = true;
          break;
        } else {
          code = TSDB_CODE_FUNC_FUNTION_PARA_VALUE;
          *isMatch = false;
        }
      }
    }
  } else {
    // for other node type, fixed value check should be done in process function
  }
  return code;
}

static int32_t checkPrimTS(SNode* pNode, bool* isMatch) {
  int32_t code = TSDB_CODE_SUCCESS;
  if (nodeType(pNode) != QUERY_NODE_COLUMN || !IS_TIMESTAMP_TYPE(getSDataTypeFromNode(pNode)->type) ||
      !((SColumnNode*)pNode)->isPrimTs) {
    code = TSDB_CODE_FUNC_FUNTION_PARA_PRIMTS;
    *isMatch = false;
  }
  return code;
}

// Check that pNode is any TIMESTAMP column (not necessarily the primary key).
// Used by elapsed() to support timeline-fallback subqueries.
static int32_t checkTSColumn(SNode* pNode, bool* isMatch) {
  int32_t code = TSDB_CODE_SUCCESS;
  if (nodeType(pNode) != QUERY_NODE_COLUMN || !IS_TIMESTAMP_TYPE(getSDataTypeFromNode(pNode)->type) ||
      ((SColumnNode*)pNode)->colType == COLUMN_TYPE_TAG) {
    code = TSDB_CODE_FUNC_FUNTION_PARA_TYPE;
    *isMatch = false;
  }
  return code;
}

static int32_t checkPrimaryKey(SNode* pNode, bool* isMatch) {
  int32_t code = TSDB_CODE_SUCCESS;
  if (nodeType(pNode) != QUERY_NODE_COLUMN ||
      !((SColumnNode*)pNode)->isPk) {
    code = TSDB_CODE_FUNC_FUNTION_PARA_PK;
    *isMatch = false;
  }
  return code;
}

static int32_t checkHasColumn(SNode* pNode, bool* isMatch) {
  int32_t code = TSDB_CODE_SUCCESS;
  if (!nodesExprHasColumn(pNode)) {
    code = TSDB_CODE_FUNC_FUNTION_PARA_HAS_COL;
    *isMatch = false;
  }
  return code;
}

static int32_t checkValueNodeNotNull(SNode* pNode, bool* isMatch) {
  int32_t code = TSDB_CODE_SUCCESS;
  if (IS_NULL_TYPE(getSDataTypeFromNode(pNode)->type) && QUERY_NODE_VALUE == nodeType(pNode)) {
    code = TSDB_CODE_FUNC_FUNTION_PARA_TYPE;
    *isMatch = false;
  }
  return code;
}

static int32_t checkTimeUnit(SNode* pNode, int32_t precision, bool* isMatch) {
  if (nodeType(pNode) != QUERY_NODE_VALUE || !IS_INTEGER_TYPE(getSDataTypeFromNode(pNode)->type)) {
    *isMatch = false;
    return TSDB_CODE_FUNC_FUNTION_PARA_TYPE;
  }

  if (IS_NULL_TYPE(getSDataTypeFromNode(pNode)->type)) {
    *isMatch = true;
    return TSDB_CODE_SUCCESS;
  }

  int32_t code = validateTimeUnitParam(precision, (SValueNode*)pNode);
  if (TSDB_CODE_SUCCESS != code) {
    *isMatch = false;
  }
  return code;
}

static int32_t checkTimeUnitOrCalendar(SNode* pNode, int32_t precision, bool* isMatch) {
  if (nodeType(pNode) != QUERY_NODE_VALUE || !IS_INTEGER_TYPE(getSDataTypeFromNode(pNode)->type)) {
    *isMatch = false;
    return TSDB_CODE_FUNC_FUNTION_PARA_TYPE;
  }

  if (IS_NULL_TYPE(getSDataTypeFromNode(pNode)->type)) {
    *isMatch = true;
    return TSDB_CODE_SUCCESS;
  }

  int32_t code = validateTimeUnitParamEx(precision, (SValueNode*)pNode);
  if (TSDB_CODE_SUCCESS != code) {
    *isMatch = false;
  }
  return code;
}

static int32_t validateParam(SFunctionNode* pFunc, char* pErrBuf, int32_t len) {
  int32_t    code = TSDB_CODE_SUCCESS;
  SNodeList* paramList = pFunc->pParameterList;
  char       errMsg[128] = {0};

  // check param num
  if ((funcMgtBuiltins[pFunc->funcId].parameters.maxParamNum != -1 &&
       LIST_LENGTH(paramList) > funcMgtBuiltins[pFunc->funcId].parameters.maxParamNum) ||
      LIST_LENGTH(paramList) < funcMgtBuiltins[pFunc->funcId].parameters.minParamNum) {
    return invaildFuncParaNumErrMsg(pErrBuf, len, pFunc->functionName);
  }

  // no need to check
  if (funcMgtBuiltins[pFunc->funcId].parameters.paramInfoPattern == 0) {
    return TSDB_CODE_SUCCESS;
  }

  // check each param
  for (int32_t i = 0; i < funcMgtBuiltins[pFunc->funcId].parameters.paramInfoPattern; i++) {
    bool              isMatch = true;
    int32_t           paramIdx = 0;
    const SParamInfo* paramPattern = funcMgtBuiltins[pFunc->funcId].parameters.inputParaInfo[i];

    while (1) {
      SListCell* pParamCell = nodesListGetCell(paramList, paramPattern[paramIdx].startParam - 1);
      // one table can have at most 4096 columns, int32_t is enough.
      for (int32_t j = paramPattern[paramIdx].startParam;
           j <= (paramPattern[paramIdx].endParam == -1 ? INT32_MAX - 1 : paramPattern[paramIdx].endParam);
           j++, pParamCell = (NULL != pParamCell ? pParamCell->pNext : NULL)) {
        if (j > LIST_LENGTH(paramList)) {
          code = TSDB_CODE_SUCCESS;
          isMatch = true;
          break;
        }
        SNode* pNode = NULL != pParamCell ? pParamCell->pNode : NULL;
        if (NULL == pNode) {
          code = TSDB_CODE_FUNC_FUNTION_PARA_NUM;
          isMatch = false;
          break;
        }
        // check node type
        if (!paramSupportNodeType(pNode, paramPattern[paramIdx].validNodeType)) {
          code = TSDB_CODE_FUNC_FUNTION_PARA_TYPE;
          isMatch = false;
          break;
        }
        // check data type
        if (!paramSupportDataType(getSDataTypeFromNode(pNode), paramPattern[paramIdx].validDataType)) {
          uError("the %dth param for func %s has invalid param type %d", j - 1, funcMgtBuiltins[pFunc->funcId].name, ((SExprNode*)pNode)->resType.type);
          code = TSDB_CODE_FUNC_FUNTION_PARA_TYPE;
          isMatch = false;
          break;
        }
        if (paramPattern[paramIdx].validNodeType == FUNC_PARAM_SUPPORT_VALUE_NODE) {
          SValueNode* pVal = (SValueNode*)pNode;
          pVal->notReserved = true;
        }
        switch (paramPattern[paramIdx].valueRangeFlag) {
          case FUNC_PARAM_NO_SPECIFIC_VALUE:
            break;
          case FUNC_PARAM_HAS_RANGE:
            code = checkRangeValue(pNode, paramPattern[paramIdx].range, &isMatch);
            break;
          case FUNC_PARAM_HAS_FIXED_VALUE:
            code = checkFixedValue(pNode, &paramPattern[paramIdx], paramIdx, &isMatch);
            break;
          default:
            break;
        }
        if (!isMatch) {
          break;
        }
        switch (paramPattern[paramIdx].paramAttribute) {
          case FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE:
            break;
          case FUNC_PARAM_MUST_BE_PRIMTS:
            code = checkPrimTS(pNode, &isMatch);
            break;
          case FUNC_PARAM_MUST_BE_TS_COLUMN:
            code = checkTSColumn(pNode, &isMatch);
            break;
          case FUNC_PARAM_MUST_BE_PK:
            code = checkPrimaryKey(pNode, &isMatch);
            break;
          case FUNC_PARAM_MUST_HAVE_COLUMN:
            code = checkHasColumn(pNode, &isMatch);
            break;
          case FUNC_PARAM_VALUE_NODE_NOT_NULL:
            code = checkValueNodeNotNull(pNode, &isMatch);
            break;
          case FUNC_PARAM_MUST_BE_TIME_UNIT:
            code = checkTimeUnit(pNode, pFunc->node.resType.precision, &isMatch);
            break;
          case FUNC_PARAM_MUST_BE_TIME_UNIT_OR_CALENDAR:
            code = checkTimeUnitOrCalendar(pNode, pFunc->node.resType.precision, &isMatch);
            break;
          default:
            break;
        }
        if (!isMatch) {
          break;
        }
      }

      if (paramPattern[paramIdx].isLastParam || !isMatch) {
        break;
      }
      paramIdx++;
    }
    if (isMatch) {
      return TSDB_CODE_SUCCESS;
    }
  }
  switch (code) {
    case TSDB_CODE_FUNC_FUNTION_PARA_NUM:
      return invaildFuncParaNumErrMsg(pErrBuf, len, pFunc->functionName);
    case TSDB_CODE_FUNC_FUNTION_PARA_TYPE:
      return invaildFuncParaTypeErrMsg(pErrBuf, len, pFunc->functionName);
    case TSDB_CODE_FUNC_FUNTION_PARA_VALUE:
      return invaildFuncParaValueErrMsg(pErrBuf, len, pFunc->functionName);
    case TSDB_CODE_FUNC_FUNTION_PARA_RANGE:
      return buildFuncErrMsg(pErrBuf, len, TSDB_CODE_FUNC_FUNTION_PARA_RANGE, "Invalid parameter range : %s",
                             pFunc->functionName);
    case TSDB_CODE_FUNC_FUNTION_PARA_PRIMTS:
      return buildFuncErrMsg(pErrBuf, len, TSDB_CODE_FUNC_FUNTION_PARA_PRIMTS,
                             "Parameter should be primary timestamp : %s", pFunc->functionName);
    case TSDB_CODE_FUNC_FUNTION_PARA_PK:
      return buildFuncErrMsg(pErrBuf, len, TSDB_CODE_FUNC_FUNTION_PARA_PK, "Parameter should be primary key : %s",
                             pFunc->functionName);
    case TSDB_CODE_FUNC_FUNTION_PARA_HAS_COL:
      return buildFuncErrMsg(pErrBuf, len, TSDB_CODE_FUNC_FUNTION_PARA_HAS_COL, "Parameter should have column : %s",
                             pFunc->functionName);
    case TSDB_CODE_FUNC_TIME_UNIT_INVALID:
      return buildFuncErrMsg(pErrBuf, len, TSDB_CODE_FUNC_TIME_UNIT_INVALID, "Invalid time unit : %s",
                             pFunc->functionName);
    case TSDB_CODE_FUNC_TIME_UNIT_TOO_SMALL:
      return buildFuncErrMsg(pErrBuf, len, TSDB_CODE_FUNC_TIME_UNIT_TOO_SMALL, "Time unit is too small : %s",
                             pFunc->functionName);
    case TSDB_CODE_FUNC_FUNCTION_HISTO_TYPE:
      return buildFuncErrMsg(pErrBuf, len, TSDB_CODE_FUNC_FUNCTION_HISTO_TYPE, "Invalid histogram bin type : %s",
                             pFunc->functionName);
    case TSDB_CODE_FUNC_HISTOGRAM_ERROR:
      return buildFuncErrMsg(pErrBuf, len, TSDB_CODE_FUNC_HISTOGRAM_ERROR, errMsg, pFunc->functionName);
    default:
      return buildFuncErrMsg(pErrBuf, len, TSDB_CODE_FUNC_FUNTION_ERROR, "Function check parameter failed : %s",
                             pFunc->functionName);
  }
}

int32_t validateBuiltinFuncParams(SFunctionNode* pFunc, char* pErrBuf, int32_t len) {
  return validateParam(pFunc, pErrBuf, len);
}

static int32_t validateBuiltinFuncInputTypesImpl(int32_t funcId, const int8_t* pTypes, int8_t* pResolved,
                                                 int32_t numOfParams) {
  if (funcId < 0 || funcId >= funcMgtBuiltinsNum || numOfParams < 0 ||
      (numOfParams > 0 && pTypes == NULL)) {
    return TSDB_CODE_QRY_INVALID_INPUT;
  }

  const SFunctionParaInfo* pParameters = &funcMgtBuiltins[funcId].parameters;
  if (numOfParams < pParameters->minParamNum) {
    return TSDB_CODE_FUNC_FUNTION_PARA_NUM;
  }
  if (pParameters->maxParamNum >= 0 && numOfParams > pParameters->maxParamNum) {
    return TSDB_CODE_FUNC_FUNTION_PARA_NUM;
  }
  if (pParameters->paramInfoPattern == 0) {
    if (pResolved != NULL) {
      for (int32_t i = 0; i < numOfParams; ++i) {
        pResolved[i] = pTypes[i] == TSDB_DATA_TYPE_MAX ? TSDB_DATA_TYPE_VARBINARY : pTypes[i];
      }
    }
    return TSDB_CODE_SUCCESS;
  }
  for (int32_t i = 0; i < numOfParams; ++i) {
    if (pTypes[i] < TSDB_DATA_TYPE_NULL || pTypes[i] > TSDB_DATA_TYPE_MAX ||
        (pTypes[i] == TSDB_DATA_TYPE_MAX && pResolved == NULL)) {
      return TSDB_CODE_QRY_INVALID_INPUT;
    }
  }

  // Every pattern is declared in strictly increasing startParam order.
  int32_t validatedParams = pParameters->maxParamNum < 0
                                ? numOfParams
                                : TMIN(numOfParams, pParameters->maxParamNum);
  for (int32_t patternIndex = 0; patternIndex < pParameters->paramInfoPattern; ++patternIndex) {
    const SParamInfo* pPattern = pParameters->inputParaInfo[patternIndex];
    bool              matches = true;
    int32_t           paramInfoIndex = 0;
    for (int32_t paramIndex = 1; paramIndex <= validatedParams; ++paramIndex) {
      while (paramInfoIndex + 1 < MAX_FUNC_INPUT_PARA_NUM &&
             !pPattern[paramInfoIndex].isLastParam &&
             paramIndex >= pPattern[paramInfoIndex + 1].startParam) {
        ++paramInfoIndex;
      }
      if (paramInfoIndex >= MAX_FUNC_INPUT_PARA_NUM ||
          paramIndex < pPattern[paramInfoIndex].startParam ||
          (pPattern[paramInfoIndex].endParam != -1 &&
           paramIndex > pPattern[paramInfoIndex].endParam)) {
        matches = false;
        break;
      }

      bool binaryLiteral = pResolved != NULL && pTypes[paramIndex - 1] == TSDB_DATA_TYPE_MAX;
      SDataType type = {.type = binaryLiteral ? TSDB_DATA_TYPE_VARBINARY : pTypes[paramIndex - 1]};
      if (binaryLiteral && !paramSupportDataType(&type, pPattern[paramInfoIndex].validDataType)) {
        type.type = TSDB_DATA_TYPE_UBIGINT;
      }
      if (!paramSupportDataType(&type, pPattern[paramInfoIndex].validDataType)) {
        matches = false;
        break;
      }
      if (pResolved != NULL) pResolved[paramIndex - 1] = type.type;
    }
    if (matches) {
      return TSDB_CODE_SUCCESS;
    }
  }
  return TSDB_CODE_FUNC_FUNTION_PARA_TYPE;
}

int32_t validateBuiltinFuncInputTypes(int32_t funcId, const int8_t* pTypes, int32_t numOfParams) {
  return validateBuiltinFuncInputTypesImpl(funcId, pTypes, NULL, numOfParams);
}

int32_t fmResolveBinaryLiteralInputTypes(int32_t funcId, const int8_t* pTypes, int8_t* pResolved,
                                         int32_t numOfParams) {
  if (numOfParams > 0 && pResolved == NULL) return TSDB_CODE_QRY_INVALID_INPUT;
  return validateBuiltinFuncInputTypesImpl(funcId, pTypes, pResolved, numOfParams);
}

// There is only one parameter of numeric type, and the return type is parameter type
static int32_t translateOutNum(SFunctionNode* pFunc, char* pErrBuf, int32_t len) {
  FUNC_ERR_RET(validateParam(pFunc, pErrBuf, len));
  uint8_t paraType = getSDataTypeFromNode(nodesListGetNode(pFunc->pParameterList, 0))->type;
  if (IS_NULL_TYPE(paraType)) {
    paraType = TSDB_DATA_TYPE_BIGINT;
  }
  pFunc->node.resType = (SDataType){.bytes = tDataTypes[paraType].bytes, .type = paraType};
  return TSDB_CODE_SUCCESS;
}

// Read the integer value of a constant D argument. DECIMAL literals use
// MySQL's exact-value conversion (half away from zero); floating-point
// literals are truncated toward zero just like a C cast.
static int32_t roundConstD(SValueNode* pD) {
  int8_t  type = pD->node.resType.type;
  int64_t value = 0;
  switch (type) {
    case TSDB_DATA_TYPE_TINYINT:
    case TSDB_DATA_TYPE_SMALLINT:
    case TSDB_DATA_TYPE_INT:
    case TSDB_DATA_TYPE_BIGINT:
      value = pD->datum.i;
      break;
    case TSDB_DATA_TYPE_UTINYINT:
    case TSDB_DATA_TYPE_USMALLINT:
    case TSDB_DATA_TYPE_UINT:
    case TSDB_DATA_TYPE_UBIGINT:
      // Saturate before narrowing so a huge unsigned D clamps to +30 instead
      // of wrapping to a negative value.
      value = pD->datum.u > (uint64_t)INT64_MAX ? INT64_MAX : (int64_t)pD->datum.u;
      break;
    case TSDB_DATA_TYPE_FLOAT:
    case TSDB_DATA_TYPE_DOUBLE:
      // NaN fails both comparisons; infinities clamp before the cast, which
      // keeps the conversion to int64 well-defined.
      if (pD->datum.d > 30.0) {
        value = 30;
      } else if (pD->datum.d < -30.0) {
        value = -30;
      } else if (pD->datum.d == pD->datum.d) {
        value = (int64_t)pD->datum.d;
      }
      break;
    default:
      if (type == TSDB_DATA_TYPE_DECIMAL64) {
        // DECIMAL64 literals are stored in typeData, not in datum.p.
        Decimal64 dec64 = DECIMAL64_ZERO;
        DECIMAL64_SET_VALUE(&dec64, pD->typeData);
        value = decimalToInt64(&dec64, type, pD->node.resType.precision,
                               pD->node.resType.scale);
      } else if (type == TSDB_DATA_TYPE_DECIMAL && pD->datum.p != NULL) {
        value = decimalToInt64(pD->datum.p, type, pD->node.resType.precision,
                               pD->node.resType.scale);
      }
      break;
  }
  // MySQL truncates any |D| beyond 30.
  value = TMIN(TMAX(value, -30LL), 30LL);
  return (int32_t)value;
}

// MySQL 8.0.21+ return type rules for ROUND(). Non-DECIMAL inputs keep the
// legacy translateOutNum behaviour. For DECIMAL inputs, attributes are
// copied unless D is a constant that requires fewer decimal places.
static int32_t translateRound(SFunctionNode* pFunc, char* pErrBuf, int32_t len) {
  SDataType* pX = getSDataTypeFromNode(nodesListGetNode(pFunc->pParameterList, 0));
  if (pX == NULL || !IS_DECIMAL_TYPE(pX->type)) {
    return translateOutNum(pFunc, pErrBuf, len);
  }
  FUNC_ERR_RET(validateParam(pFunc, pErrBuf, len));

  bool    hasConstD = false;
  int32_t d = 0;
  SNode*  pDNode = nodesListGetNode(pFunc->pParameterList, 1);
  if (pDNode == NULL) {
    hasConstD = true;  // ROUND(X) is ROUND(X, 0) with a constant D.
  } else if (nodeType(pDNode) == QUERY_NODE_VALUE) {
    SValueNode* pD = (SValueNode*)pDNode;
    // Placeholders and unset literals may change between executions, so they
    // cannot be used to derive a fixed result type.
    if (pD->translate && pD->placeholderNo == 0 && !IS_VAL_UNSET(pD->flag) &&
        !pD->isNull && !IS_NULL_TYPE(pD->node.resType.type)) {
      d = roundConstD(pD);
      hasConstD = true;
    }
  }

  // Upstream nodes may leave precision unset. Fall back to the type maximum
  // so integerDigits cannot go negative and produce an invalid result type.
  int32_t inPrecision = pX->precision;
  int32_t inScale = pX->scale;
  if (inPrecision <= 0) {
    inPrecision = GET_DEICMAL_MAX_PRECISION(pX->type);
  }
  if (inScale > inPrecision) {
    inScale = inPrecision;
  }
  int32_t integerDigits = inPrecision - inScale;
  int32_t precisionOut = inPrecision;
  int32_t scaleOut = inScale;
  uint8_t typeOut = pX->type;

  if (hasConstD) {
    if (d >= inScale) {
      // ROUND never pads zeros: value and type attributes stay unchanged.
    } else if (d >= 0) {
      scaleOut = d;
      // ROUND (unlike TRUNCATE) gains one extra integer digit for carry.
      precisionOut = integerDigits + 1 + d;
    } else {
      scaleOut = 0;
      precisionOut = integerDigits + (-d);
    }

    if (precisionOut > TSDB_DECIMAL_MAX_PRECISION) {
      int32_t delta = precisionOut - TSDB_DECIMAL_MAX_PRECISION;
      precisionOut = TSDB_DECIMAL_MAX_PRECISION;
      scaleOut = TMAX(0, scaleOut - delta);
    }
    if (precisionOut < 1) {
      precisionOut = 1;
    }
    // The max-precision truncation above reduces scale as well; make sure the
    // final SDataType still satisfies scale <= precision.
    scaleOut = TMIN(scaleOut, precisionOut);
    // Keep a DECIMAL64 result while it fits; promote to DECIMAL128 otherwise.
    if (pX->type == TSDB_DATA_TYPE_DECIMAL64 &&
        precisionOut <= TSDB_DECIMAL64_MAX_PRECISION) {
      typeOut = TSDB_DATA_TYPE_DECIMAL64;
    } else {
      typeOut = TSDB_DATA_TYPE_DECIMAL;
    }
  } else {
    // A non-constant D cannot change the declared type. A negative runtime D
    // may need more integer digits than the input declares; decimalRound then
    // reports overflow and the affected row becomes NULL.
  }

  uTrace("ROUND result type:%d precision:%d scale:%d input type:%d d:%d constant:%d",
         typeOut, precisionOut, scaleOut, pX->type, d, hasConstD);
  pFunc->node.resType = (SDataType){.type = typeOut,
                                    .bytes = tDataTypes[typeOut].bytes,
                                    .precision = (uint8_t)precisionOut,
                                    .scale = (uint8_t)scaleOut};
  return TSDB_CODE_SUCCESS;
}

// There is only one parameter, and the return type is parameter type
static int32_t translateMinMax(SFunctionNode* pFunc, char* pErrBuf, int32_t len) {
  FUNC_ERR_RET(validateParam(pFunc, pErrBuf, len));

  SDataType* dataType = getSDataTypeFromNode(nodesListGetNode(pFunc->pParameterList, 0));
  uint8_t    paraType = IS_NULL_TYPE(dataType->type) ? TSDB_DATA_TYPE_BIGINT : dataType->type;
  int32_t    bytes = IS_STR_DATA_TYPE(paraType) ? dataType->bytes : tDataTypes[paraType].bytes;
  bool keepPrecision = IS_DECIMAL_TYPE(paraType) || IS_TIMESTAMP_TYPE(paraType);
  uint8_t prec = keepPrecision ? dataType->precision
                               : pFunc->node.resType.precision;
  pFunc->node.resType = (SDataType){.bytes = bytes, .type = paraType, .precision = prec, .scale = dataType->scale};
  return TSDB_CODE_SUCCESS;
}

static int32_t translateAvg(SFunctionNode* pFunc, char* pErrBuf, int32_t len) {
  FUNC_ERR_RET(validateParam(pFunc, pErrBuf, len));

  uint8_t dt = TSDB_DATA_TYPE_DOUBLE, prec = 0, scale = 0;

  bool isMergeFunc = pFunc->funcType == FUNCTION_TYPE_AVG_MERGE || pFunc->funcType == FUNCTION_TYPE_AVG_STATE_MERGE;
  SDataType* pInputDt = getSDataTypeFromNode(
      nodesListGetNode(isMergeFunc ? pFunc->pSrcFuncRef->pParameterList : pFunc->pParameterList, 0));
  pFunc->srcFuncInputType = *pInputDt;
  if (IS_DECIMAL_TYPE(pInputDt->type)) {
    SDataType sumDt = {.type = TSDB_DATA_TYPE_DECIMAL,
                       .bytes = tDataTypes[TSDB_DATA_TYPE_DECIMAL].bytes,
                       .precision = TSDB_DECIMAL_MAX_PRECISION,
                       .scale = pInputDt->scale};
    SDataType countDt = {
        .type = TSDB_DATA_TYPE_BIGINT, .bytes = tDataTypes[TSDB_DATA_TYPE_BIGINT].bytes, .precision = 0, .scale = 0};
    SDataType avgDt = {0};
    int32_t   code = decimalGetRetType(&sumDt, &countDt, OP_TYPE_DIV, &avgDt);
    if (code != 0) return code;
    dt = TSDB_DATA_TYPE_DECIMAL;
    prec = TSDB_DECIMAL_MAX_PRECISION;
    scale = avgDt.scale;
  }
  pFunc->node.resType = (SDataType){.bytes = tDataTypes[dt].bytes, .type = dt, .precision = prec, .scale = scale};
  return TSDB_CODE_SUCCESS;
}

// The return type is DOUBLE type
static int32_t translateOutDouble(SFunctionNode* pFunc, char* pErrBuf, int32_t len) {
  FUNC_ERR_RET(validateParam(pFunc, pErrBuf, len));
  pFunc->node.resType = (SDataType){.bytes = tDataTypes[TSDB_DATA_TYPE_DOUBLE].bytes, .type = TSDB_DATA_TYPE_DOUBLE};
  return TSDB_CODE_SUCCESS;
}

static int32_t translateMod(SFunctionNode* pFunc, char* pErrBuf, int32_t len) {
  FUNC_ERR_RET(validateParam(pFunc, pErrBuf, len));
  SDataType* left = getSDataTypeFromNode(nodesListGetNode(pFunc->pParameterList, 0));
  SDataType* right = getSDataTypeFromNode(nodesListGetNode(pFunc->pParameterList, 1));
  if (IS_DECIMAL_TYPE(left->type) || IS_DECIMAL_TYPE(right->type)) {
    // Match the remainder operator's precision, scale and mixed-type rules.
    return decimalGetRetType(left, right, OP_TYPE_REM, &pFunc->node.resType);
  }
  pFunc->node.resType = (SDataType){.bytes = tDataTypes[TSDB_DATA_TYPE_DOUBLE].bytes, .type = TSDB_DATA_TYPE_DOUBLE};
  return TSDB_CODE_SUCCESS;
}

static int32_t translateBase64(SFunctionNode* pFunc, char* pErrBuf, int32_t len) {
  FUNC_ERR_RET(validateParam(pFunc, pErrBuf, len));

  SDataType* pRestType1 = getSDataTypeFromNode(nodesListGetNode(pFunc->pParameterList, 0));
  int32_t    inputBytes = pRestType1->bytes;

  /* For non-string types, bytes is the binary storage size, not the max string length.
     Use a conservative upper bound: DECIMAL can be up to sign + 38 digits + dot = 40 chars. */
  if (!IS_VAR_DATA_TYPE(pRestType1->type) && pRestType1->type != TSDB_DATA_TYPE_NULL) {
    inputBytes = TSDB_DECIMAL_MAX_PRECISION + 2;
  }

  int32_t outputLength = tbase64_encode_len(inputBytes) + VARSTR_HEADER_SIZE;
  if (outputLength > TSDB_MAX_FIELD_LEN + VARSTR_HEADER_SIZE) {
    outputLength = TSDB_MAX_FIELD_LEN + VARSTR_HEADER_SIZE;
  }

  pFunc->node.resType = (SDataType){.bytes = outputLength, .type = TSDB_DATA_TYPE_VARCHAR};
  return TSDB_CODE_SUCCESS;
}

static int32_t translateBase64From(SFunctionNode* pFunc, char* pErrBuf, int32_t len) {
  FUNC_ERR_RET(validateParam(pFunc, pErrBuf, len));

  SDataType* pRestType1 = getSDataTypeFromNode(nodesListGetNode(pFunc->pParameterList, 0));
  int32_t    outputLength = tbase64_decode_len(pRestType1->bytes) + VARSTR_HEADER_SIZE;

  pFunc->node.resType = (SDataType){.bytes = outputLength, .type = TSDB_DATA_TYPE_VARCHAR};
  return TSDB_CODE_SUCCESS;
}

static int32_t translateBin(SFunctionNode* pFunc, char* pErrBuf, int32_t len) {
  FUNC_ERR_RET(validateParam(pFunc, pErrBuf, len));

  // Use the shared width so the result schema and the runtime output buffer
  // cannot drift apart when the binary digit bound changes.
  pFunc->node.resType =
      (SDataType){.bytes = BIN_MAX_DIGITS + VARSTR_HEADER_SIZE, .type = TSDB_DATA_TYPE_VARCHAR};
  return TSDB_CODE_SUCCESS;
}

/* HEX(str) needs two output characters per input byte; numeric inputs are
   formatted as a signed BIGINT, so their textual width is the upper bound. */
static int32_t translateHex(SFunctionNode* pFunc, char* pErrBuf, int32_t len) {
  FUNC_ERR_RET(validateParam(pFunc, pErrBuf, len));

  SDataType* pType = getSDataTypeFromNode(nodesListGetNode(pFunc->pParameterList, 0));
  int32_t    inputBytes = pType->bytes;
  if (!IS_VAR_DATA_TYPE(pType->type) && pType->type != TSDB_DATA_TYPE_NULL) {
    inputBytes = TSDB_DECIMAL_MAX_PRECISION + 2;
  }
  /* NCHAR holds UCS-4; UTF-8 never needs more bytes per code point than UCS-4. */
  int64_t outputLength = (int64_t)inputBytes * 2 + VARSTR_HEADER_SIZE;
  if (outputLength > TSDB_MAX_FIELD_LEN) {
    outputLength = TSDB_MAX_FIELD_LEN;
  }

  pFunc->node.resType = (SDataType){.bytes = (int32_t)outputLength, .type = TSDB_DATA_TYPE_VARCHAR};
  return TSDB_CODE_SUCCESS;
}

/* UNHEX(str) consumes two hex digits per output byte and yields VARBINARY. */
static int32_t translateUnhex(SFunctionNode* pFunc, char* pErrBuf, int32_t len) {
  FUNC_ERR_RET(validateParam(pFunc, pErrBuf, len));

  SDataType* pType = getSDataTypeFromNode(nodesListGetNode(pFunc->pParameterList, 0));
  int32_t    outputLength = pType->bytes / 2 + VARSTR_HEADER_SIZE;
  if (outputLength > TSDB_MAX_FIELD_LEN + VARSTR_HEADER_SIZE) {
    outputLength = TSDB_MAX_FIELD_LEN + VARSTR_HEADER_SIZE;
  }

  pFunc->node.resType = (SDataType){.bytes = outputLength, .type = TSDB_DATA_TYPE_VARBINARY};
  return TSDB_CODE_SUCCESS;
}

static int32_t translateTrimStr(SFunctionNode* pFunc, char* pErrBuf, int32_t len, bool isLtrim) {
  FUNC_ERR_RET(validateParam(pFunc, pErrBuf, len));

  SDataType* pRestType1 = getSDataTypeFromNode(nodesListGetNode(pFunc->pParameterList, 0));

  int32_t numOfSpaces = 0;
  SNode*  pParamNode1 = nodesListGetNode(pFunc->pParameterList, 0);
  // for select trim functions with constant value from table,
  // need to set the proper result result schema bytes to avoid
  // trailing garbage characters
  if (nodeType(pParamNode1) == QUERY_NODE_VALUE) {
    SValueNode* pValue = (SValueNode*)pParamNode1;
    numOfSpaces = countTrailingSpaces(pValue, isLtrim);
  }

  int32_t resBytes = pRestType1->bytes - numOfSpaces;
  pFunc->node.resType = (SDataType){.bytes = resBytes, .type = pRestType1->type};
  return TSDB_CODE_SUCCESS;
}

static int32_t translateLtrim(SFunctionNode* pFunc, char* pErrBuf, int32_t len) {
  return translateTrimStr(pFunc, pErrBuf, len, true);
}

static int32_t translateRtrim(SFunctionNode* pFunc, char* pErrBuf, int32_t len) {
  return translateTrimStr(pFunc, pErrBuf, len, false);
}

// The return type is BIGINT type
static int32_t translateOutBigInt(SFunctionNode* pFunc, char* pErrBuf, int32_t len) {
  FUNC_ERR_RET(validateParam(pFunc, pErrBuf, len));
  pFunc->node.resType = (SDataType){.bytes = tDataTypes[TSDB_DATA_TYPE_BIGINT].bytes, .type = TSDB_DATA_TYPE_BIGINT};
  return TSDB_CODE_SUCCESS;
}

static int32_t translateOutInt(SFunctionNode* pFunc, char* pErrBuf, int32_t len) {
  FUNC_ERR_RET(validateParam(pFunc, pErrBuf, len));
  pFunc->node.resType = (SDataType){.bytes = tDataTypes[TSDB_DATA_TYPE_INT].bytes, .type = TSDB_DATA_TYPE_INT};
  return TSDB_CODE_SUCCESS;
}

static int32_t translateSqlWindowValue(SFunctionNode* pFunc, char* pErrBuf, int32_t len) {
  FUNC_ERR_RET(validateParam(pFunc, pErrBuf, len));
  pFunc->node.resType = ((SExprNode*)nodesListGetNode(pFunc->pParameterList, 0))->resType;
  return TSDB_CODE_SUCCESS;
}

static int32_t translateOutUnsignedInt(SFunctionNode* pFunc, char* pErrBuf, int32_t len) {
  FUNC_ERR_RET(validateParam(pFunc, pErrBuf, len));
  pFunc->node.resType = (SDataType){.bytes = tDataTypes[TSDB_DATA_TYPE_UINT].bytes, .type = TSDB_DATA_TYPE_UINT};
  return TSDB_CODE_SUCCESS;
}

// BIT_AND/BIT_OR/BIT_XOR: integer-family, BOOL and NULL inputs aggregate as 64-bit unsigned
// values; VARBINARY/BLOB/MEDIUMBLOB inputs aggregate byte-wise and keep the input type and width.
static int32_t translateBitAgg(SFunctionNode* pFunc, char* pErrBuf, int32_t len) {
  FUNC_ERR_RET(validateParam(pFunc, pErrBuf, len));

  SDataType* pInType = getSDataTypeFromNode(nodesListGetNode(pFunc->pParameterList, 0));
  if (pInType->type == TSDB_DATA_TYPE_VARBINARY || IS_STR_DATA_BLOB(pInType->type)) {
    pFunc->node.resType = *pInType;
  } else if (IS_INTEGER_TYPE(pInType->type) || pInType->type == TSDB_DATA_TYPE_BOOL ||
             IS_NULL_TYPE(pInType->type)) {
    pFunc->node.resType =
        (SDataType){.bytes = tDataTypes[TSDB_DATA_TYPE_UBIGINT].bytes, .type = TSDB_DATA_TYPE_UBIGINT};
  } else {
    return invaildFuncParaTypeErrMsg(pErrBuf, len, pFunc->functionName);
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t translateSum(SFunctionNode* pFunc, char* pErrBuf, int32_t len) {
  FUNC_ERR_RET(validateParam(pFunc, pErrBuf, len));

  uint8_t paraType = getSDataTypeFromNode(nodesListGetNode(pFunc->pParameterList, 0))->type;
  uint8_t resType = 0;
  uint8_t prec = 0, scale = 0;
  if (IS_SIGNED_NUMERIC_TYPE(paraType) || TSDB_DATA_TYPE_BOOL == paraType || IS_NULL_TYPE(paraType)) {
    resType = TSDB_DATA_TYPE_BIGINT;
  } else if (IS_UNSIGNED_NUMERIC_TYPE(paraType)) {
    resType = TSDB_DATA_TYPE_UBIGINT;
  } else if (IS_FLOAT_TYPE(paraType)) {
    resType = TSDB_DATA_TYPE_DOUBLE;
  } else if (IS_DECIMAL_TYPE(paraType)) {
    resType = TSDB_DATA_TYPE_DECIMAL;
    prec = TSDB_DECIMAL_MAX_PRECISION;
    scale = ((SExprNode*)nodesListGetNode(pFunc->pParameterList, 0))->resType.scale;
  }

  pFunc->node.resType =
      (SDataType){.bytes = tDataTypes[resType].bytes, .type = resType, .precision = prec, .scale = scale};
  return TSDB_CODE_SUCCESS;
}

static int32_t translateWduration(SFunctionNode* pFunc, char* pErrBuf, int32_t len) {
  // pseudo column do not need to check parameters
  pFunc->node.resType = (SDataType){.bytes = tDataTypes[TSDB_DATA_TYPE_BIGINT].bytes,
                                    .type = TSDB_DATA_TYPE_BIGINT,
                                    .precision = pFunc->node.resType.precision};
  return TSDB_CODE_SUCCESS;
}

static int32_t validateFspValue(SFunctionNode* pFunc, char* pErrBuf, int32_t len) {
  if (LIST_LENGTH(pFunc->pParameterList) < 1) {
    return TSDB_CODE_SUCCESS;
  }
  SNode* arg = nodesListGetNode(pFunc->pParameterList, 0);
  bool   valid = nodeType(arg) == QUERY_NODE_VALUE;
  if (valid) {
    SValueNode* pVal = (SValueNode*)arg;
    // fsp must be a literal 0..6; bound parameters and computed values are rejected.
    valid = pVal->placeholderNo == 0 && !pVal->isNull && pVal->datum.i >= 0 && pVal->datum.i <= 6;
  }
  return valid ? TSDB_CODE_SUCCESS : invaildFuncParaTypeErrMsg(pErrBuf, len, pFunc->functionName);
}

static int32_t translateNowToday(SFunctionNode* pFunc, char* pErrBuf, int32_t len) {
  FUNC_ERR_RET(validateParam(pFunc, pErrBuf, len));
  if (FUNCTION_TYPE_NOW == pFunc->funcType) {
    FUNC_ERR_RET(validateFspValue(pFunc, pErrBuf, len));
  }

  // add database precision as param
  // pFunc->node.resType.precision is set by getFuncInfo() from pSelect->precision before this
  // callback runs, so it already reflects the FROM table's precision (e.g. NANO for InfluxDB).
  uint8_t dbPrec = pFunc->node.resType.precision;
  SValueNode* pVal = NULL;
  int32_t code = nodesMakeNode(QUERY_NODE_VALUE, (SNode**)&pVal);
  if (NULL == pVal) {
    return code;
  }
  pVal->literal = NULL;
  pVal->translate = true;
  pVal->notReserved = true;
  pVal->node.resType.type = TSDB_DATA_TYPE_TINYINT;
  pVal->node.resType.bytes = tDataTypes[TSDB_DATA_TYPE_TINYINT].bytes;
  pVal->node.resType.precision = dbPrec;
  pVal->datum.i = (int64_t)dbPrec;
  pVal->typeData = (int64_t)dbPrec;
  code = nodesListMakeAppend(&pFunc->pParameterList, (SNode*)pVal);
  if (TSDB_CODE_SUCCESS != code) {
    nodesDestroyNode((SNode*)pVal);
    return code;
  }

  pFunc->node.resType =
      (SDataType){.bytes = tDataTypes[TSDB_DATA_TYPE_TIMESTAMP].bytes, .type = TSDB_DATA_TYPE_TIMESTAMP, .precision = dbPrec};
  return TSDB_CODE_SUCCESS;
}

static int32_t translateSysdate(SFunctionNode* pFunc, char* pErrBuf, int32_t len) {
  FUNC_ERR_RET(validateParam(pFunc, pErrBuf, len));
  FUNC_ERR_RET(validateFspValue(pFunc, pErrBuf, len));

  uint8_t dbPrec = pFunc->node.resType.precision;
  // SYSDATE evaluates once per input row, so it needs the row count of the source block.
  if (!pFunc->dual) {
    FUNC_ERR_RET(addPseudoParam(&pFunc->pParameterList));
  }
  FUNC_ERR_RET(addUint8Param(&pFunc->pParameterList, dbPrec));
  pFunc->node.resType = (SDataType){.bytes = tDataTypes[TSDB_DATA_TYPE_TIMESTAMP].bytes,
                                    .type = TSDB_DATA_TYPE_TIMESTAMP,
                                    .precision = dbPrec};
  return TSDB_CODE_SUCCESS;
}

static int32_t translateRand(SFunctionNode* pFunc, char* pErrBuf, int32_t len) {
  FUNC_ERR_RET(validateParam(pFunc, pErrBuf, len));

  if (!pFunc->dual) {
    int32_t code = addPseudoParam(&pFunc->pParameterList);
    if (code != TSDB_CODE_SUCCESS) {
      return code;
    }
  }

  pFunc->node.resType = (SDataType){.bytes = tDataTypes[TSDB_DATA_TYPE_DOUBLE].bytes, .type = TSDB_DATA_TYPE_DOUBLE};
  return TSDB_CODE_SUCCESS;
}

static int32_t translateSleep(SFunctionNode* pFunc, char* pErrBuf, int32_t len) {
  FUNC_ERR_RET(validateParam(pFunc, pErrBuf, len));
  pFunc->node.resType = (SDataType){.bytes = tDataTypes[TSDB_DATA_TYPE_INT].bytes, .type = TSDB_DATA_TYPE_INT};

  return TSDB_CODE_SUCCESS;
}

static bool isAsciiPattern(const char* pattern, int32_t len) {
  for (int32_t i = 0; i < len; ++i) {
    if ((uint8_t)pattern[i] >= 0x80) return false;
  }
  return true;
}

static int32_t translateRegexpExtract(SFunctionNode* pFunc, char* pErrBuf, int32_t len) {
  FUNC_ERR_RET(validateParam(pFunc, pErrBuf, len));
  int32_t numOfParams = LIST_LENGTH(pFunc->pParameterList);

  // param[1]: pattern must be a literal/parameter constant VALUE node.
  // Constant expressions are not accepted here because regexp_extract
  // currently validates only VALUE nodes.
  SNode* pPatNode = nodesListGetNode(pFunc->pParameterList, 1);
  if (QUERY_NODE_VALUE != nodeType(pPatNode)) {
    return invaildFuncParaTypeErrMsg(
        pErrBuf, len, "regexp_extract: pattern must be a literal or parameter constant");
  }

  // Validate the regex pattern with the engine that will execute it - PCRE2 on
  // Windows, POSIX ERE elsewhere - so a pattern is never rejected by one engine
  // and accepted by the other.  For prepared-statement placeholders, literal may
  // contain the placeholder token (for example "?") instead of the bound
  // pattern. Prefer the materialized datum when available, and otherwise defer
  // validation to runtime for placeholders. NCHAR validation is also deferred
  // because the engine consumes bytes under the executing process locale: the
  // client translator cannot reliably validate the pattern for a remote server's
  // charset. regexpExtractFunction performs the authoritative validation.
  SValueNode* pPatVal = (SValueNode*)pPatNode;
  {
    // NULL intentionally skips client-side validation; the pattern remains on
    // the value node and is validated under the server locale at runtime.
    const char* regPattern = NULL;
    char*       patternBuf = NULL;
    bool        deferValidation = pPatVal->node.resType.type == TSDB_DATA_TYPE_NCHAR ||
                                  (pPatVal->placeholderNo != 0 && pPatVal->datum.p == NULL);

    if (!deferValidation) {
      if (pPatVal->datum.p != NULL) {
        // datum.p is a length-prefixed vardata buffer - not NUL-terminated.
        // Build a NUL-terminated copy for regcomp().
        int32_t patBytes = varDataLen(pPatVal->datum.p);
        patternBuf = taosMemoryMalloc(patBytes + 1);
        if (patternBuf == NULL) return terrno;
        (void)memcpy(patternBuf, varDataVal(pPatVal->datum.p), patBytes);
        patternBuf[patBytes] = '\0';
        // Non-ASCII VARCHAR bytes are interpreted under the process locale;
        // defer those patterns to the authoritative server-side validation.
        if (isAsciiPattern(patternBuf, patBytes)) regPattern = patternBuf;
      } else if (pPatVal->literal != NULL) {
        int32_t patBytes = strlen(pPatVal->literal);
        if (isAsciiPattern(pPatVal->literal, patBytes))
            regPattern = pPatVal->literal;
      }
    }

    if (regPattern != NULL) {
      char    msgbuf[256] = {0};
      int32_t code = checkRegexPatternEx(regPattern, msgbuf, sizeof(msgbuf), pFunc->charsetCxt);
      if (code != TSDB_CODE_SUCCESS) {
        taosMemoryFree(patternBuf);
        return buildFuncErrMsg(pErrBuf, len, code, "Invalid regex pattern for regexp_extract: %s", msgbuf);
      }
    }
    taosMemoryFree(patternBuf);
  }

  // param[2]: group_idx (optional) must be a non-negative integer constant.
  // NULL is also allowed by the builtin signature and should propagate like
  // other scalar functions, so accept NULL-typed value nodes here and rely
  // on runtime to return a NULL result.
  if (numOfParams == 3) {
    SNode* pIdxNode = nodesListGetNode(pFunc->pParameterList, 2);
    if (QUERY_NODE_VALUE != nodeType(pIdxNode)) {
      return invaildFuncParaTypeErrMsg(pErrBuf, len, "regexp_extract: group_idx must be a constant integer");
    }

    SValueNode* pIdxVal = (SValueNode*)pIdxNode;
    int32_t idxType = pIdxVal->node.resType.type;

    if (TSDB_DATA_TYPE_NULL != idxType) {
      if (!IS_INTEGER_TYPE(idxType)) {
        return invaildFuncParaTypeErrMsg(pErrBuf, len, "regexp_extract: group_idx must be an integer");
      }
      // Skip range validation for prepared-statement placeholders  -  the bound value
      // is not yet known; the runtime check in regexpExtractFunction applies instead.
      if (pIdxVal->placeholderNo == 0) {
        int64_t groupIdx = pIdxVal->datum.i;
        if (groupIdx < 0 || groupIdx > REGEXP_EXTRACT_MAX_GROUP_IDX) {
          char errmsg[64];
          (void)snprintf(errmsg, sizeof(errmsg),
                         "regexp_extract: group_idx must be between 0 and %d",
                         REGEXP_EXTRACT_MAX_GROUP_IDX);
          return invaildFuncParaValueErrMsg(pErrBuf, len, errmsg);
        }
      }
    }
  }

  // Return type matches str (param[0]): same VARCHAR/NCHAR type and byte width
  pFunc->node.resType = *getSDataTypeFromNode(nodesListGetNode(pFunc->pParameterList, 0));

  return TSDB_CODE_SUCCESS;
}

// ---- MySQL regular expression functions: REGEXP_LIKE / REGEXP_SUBSTR / REGEXP_INSTR / REGEXP_REPLACE ----

// match_type is a constant made of the lower case letters c, i, m, n, u. Parses the SValueNode when its value is
// known at translate time; a NULL constant or an unbound placeholder yields opts == 0 and is checked at runtime.
static int32_t regexpParseMatchTypeNode(SNode* pNode, int32_t* pOpts, char* pErrBuf, int32_t len, const char* pFunc) {
  *pOpts = 0;
  if (QUERY_NODE_VALUE != nodeType(pNode)) {
    return buildFuncErrMsg(pErrBuf, len, TSDB_CODE_FUNC_FUNTION_PARA_TYPE, "%s: match_type must be a constant", pFunc);
  }
  SValueNode* pVal = (SValueNode*)pNode;
  if (pVal->isNull || pVal->node.resType.type == TSDB_DATA_TYPE_NULL || pVal->datum.p == NULL) return TSDB_CODE_SUCCESS;

  bool    nchar = pVal->node.resType.type == TSDB_DATA_TYPE_NCHAR;
  int32_t n = varDataLen(pVal->datum.p);
  int32_t step = nchar ? (int32_t)TSDB_NCHAR_SIZE : 1;
  for (int32_t i = 0; i + step <= n; i += step) {
    int32_t c = nchar ? (int32_t) * (TdUcs4*)(varDataVal(pVal->datum.p) + i) : (uint8_t)varDataVal(pVal->datum.p)[i];
    switch (c) {
      case 'c': *pOpts &= ~TD_REGEX_ICASE; break;
      case 'i': *pOpts |= TD_REGEX_ICASE; break;
      case 'm': *pOpts |= TD_REGEX_MULTILINE; break;
      case 'n': *pOpts |= TD_REGEX_DOTALL; break;
      case 'u': break;
      default:
        return buildFuncErrMsg(pErrBuf, len, TSDB_CODE_FUNC_FUNTION_PARA_VALUE,
                               "%s: match_type only accepts the characters c, i, m, n, u", pFunc);
    }
  }
  return TSDB_CODE_SUCCESS;
}

// Validate a constant pattern with the engine that executes it. Same deferral rules as regexp_extract:
// NCHAR, unbound placeholders and (non Windows) non-ASCII patterns are validated at the 1st runtime compile.
static int32_t regexpCheckConstPattern(SNode* pPatNode, int32_t opts, char* pErrBuf, int32_t len, const char* pFunc,
                                       void* charsetCxt) {
  SValueNode* pVal = (SValueNode*)pPatNode;
  if (pVal->isNull || pVal->node.resType.type == TSDB_DATA_TYPE_NULL) return TSDB_CODE_SUCCESS;
  if (pVal->node.resType.type == TSDB_DATA_TYPE_NCHAR || (pVal->placeholderNo != 0 && pVal->datum.p == NULL)) {
    return TSDB_CODE_SUCCESS;
  }

  char*       buf = NULL;
  const char* pat = NULL;
  if (pVal->datum.p != NULL) {
    int32_t n = varDataLen(pVal->datum.p);
    buf = taosMemoryMalloc(n + 1);
    if (buf == NULL) return terrno;
    (void)memcpy(buf, varDataVal(pVal->datum.p), n);
    buf[n] = '\0';
    pat = buf;
  } else if (pVal->literal != NULL) {
    pat = pVal->literal;
  }
  int32_t code = TSDB_CODE_SUCCESS;
  if (pat != NULL) {
    char msg[256] = {0};
    code = checkRegexPatternOptsEx(pat, opts, msg, sizeof(msg), charsetCxt);
    if (code != TSDB_CODE_SUCCESS) {
      code = buildFuncErrMsg(pErrBuf, len, code, "Invalid regex pattern for %s: %s", pFunc, msg);
    }
  }
  taosMemoryFree(buf);
  return code;
}

// idxPat: index of pat, idxMt: index of match_type (-1 if absent). patMustBeConst: all functions but regexp_like.
static int32_t translateRegexpCommon(SFunctionNode* pFunc, char* pErrBuf, int32_t len, int32_t idxMt,
                                     bool patMustBeConst) {
  FUNC_ERR_RET(validateParam(pFunc, pErrBuf, len));
  int32_t numOfParams = LIST_LENGTH(pFunc->pParameterList);

  int32_t opts = 0;
  if (idxMt >= 0 && numOfParams > idxMt) {
    FUNC_ERR_RET(regexpParseMatchTypeNode(nodesListGetNode(pFunc->pParameterList, idxMt), &opts, pErrBuf, len,
                                          pFunc->functionName));
  }
  SNode* pPat = nodesListGetNode(pFunc->pParameterList, 1);
  if (QUERY_NODE_VALUE == nodeType(pPat)) {
    FUNC_ERR_RET(regexpCheckConstPattern(pPat, opts, pErrBuf, len, pFunc->functionName, pFunc->charsetCxt));
  } else if (patMustBeConst) {
    return buildFuncErrMsg(pErrBuf, len, TSDB_CODE_FUNC_FUNTION_PARA_TYPE, "%s: pattern must be a constant",
                           pFunc->functionName);
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t translateRegexpLike(SFunctionNode* pFunc, char* pErrBuf, int32_t len) {
  FUNC_ERR_RET(translateRegexpCommon(pFunc, pErrBuf, len, 2, false));
  pFunc->node.resType = (SDataType){.bytes = tDataTypes[TSDB_DATA_TYPE_BOOL].bytes, .type = TSDB_DATA_TYPE_BOOL};
  return TSDB_CODE_SUCCESS;
}

static int32_t translateRegexpInstr(SFunctionNode* pFunc, char* pErrBuf, int32_t len) {
  FUNC_ERR_RET(translateRegexpCommon(pFunc, pErrBuf, len, 5, true));
  pFunc->node.resType = (SDataType){.bytes = tDataTypes[TSDB_DATA_TYPE_BIGINT].bytes, .type = TSDB_DATA_TYPE_BIGINT};
  return TSDB_CODE_SUCCESS;
}

static int32_t translateRegexpSubstr(SFunctionNode* pFunc, char* pErrBuf, int32_t len) {
  FUNC_ERR_RET(translateRegexpCommon(pFunc, pErrBuf, len, 4, true));
  SDataType dt = *getSDataTypeFromNode(nodesListGetNode(pFunc->pParameterList, 0));
  if (dt.type != TSDB_DATA_TYPE_VARCHAR && dt.type != TSDB_DATA_TYPE_NCHAR) {  // NULL literal: every row is NULL
    dt = (SDataType){.type = TSDB_DATA_TYPE_VARCHAR, .bytes = VARSTR_HEADER_SIZE + 1};
  }
  pFunc->node.resType = dt;
  return TSDB_CODE_SUCCESS;
}

static int32_t translateRegexpReplace(SFunctionNode* pFunc, char* pErrBuf, int32_t len) {
  FUNC_ERR_RET(translateRegexpCommon(pFunc, pErrBuf, len, 5, true));
  bool nchar = TSDB_DATA_TYPE_NCHAR == getSDataTypeFromNode(nodesListGetNode(pFunc->pParameterList, 0))->type ||
               TSDB_DATA_TYPE_NCHAR == getSDataTypeFromNode(nodesListGetNode(pFunc->pParameterList, 2))->type;
  // Replacement can grow the string without a bound derived from the declared lengths: reserve the maximum.
  // resType.bytes counts the content only, so the widest row stays within TSDB_MAX_FIELD_LEN once the varstr
  // header is added; the runtime limit uses info.bytes, which already contains that header.
  if (nchar) {
    pFunc->node.resType = (SDataType){
        .type = TSDB_DATA_TYPE_NCHAR,
        .bytes = ((TSDB_MAX_FIELD_LEN - VARSTR_HEADER_SIZE) / TSDB_NCHAR_SIZE) * TSDB_NCHAR_SIZE};
  } else {
    pFunc->node.resType = (SDataType){.type = TSDB_DATA_TYPE_VARCHAR, .bytes = TSDB_MAX_FIELD_LEN - VARSTR_HEADER_SIZE};
  }
  return TSDB_CODE_SUCCESS;
}

// return type is same as first input parameter's type
static int32_t translateOutFirstIn(SFunctionNode* pFunc, char* pErrBuf, int32_t len) {
  FUNC_ERR_RET(validateParam(pFunc, pErrBuf, len));
  pFunc->node.resType = *getSDataTypeFromNode(nodesListGetNode(pFunc->pParameterList, 0));
  return TSDB_CODE_SUCCESS;
}

static int32_t translatePlaceHolderPseudoColumn(SFunctionNode* pFunc, char* pErrBuf, int32_t len) {
  // pseudo column do not need to check parameters
  switch (pFunc->funcType) {
    case FUNCTION_TYPE_TPREV_TS:
    case FUNCTION_TYPE_TCURRENT_TS:
    case FUNCTION_TYPE_TNEXT_TS:
    case FUNCTION_TYPE_TWSTART:
    case FUNCTION_TYPE_TWEND:
    case FUNCTION_TYPE_TPREV_WSTART:
    case FUNCTION_TYPE_TPREV_WEND: {
      pFunc->node.resType = (SDataType){.bytes = tDataTypes[TSDB_DATA_TYPE_TIMESTAMP].bytes,
                                        .type = TSDB_DATA_TYPE_TIMESTAMP,
                                        .precision = pFunc->node.resType.precision};
      break;
    }
    // Wall clock values arrive in nanoseconds regardless of the FROM clause.
    case FUNCTION_TYPE_TLOCALTIME:
    case FUNCTION_TYPE_TIDLESTART:
    case FUNCTION_TYPE_TIDLEEND:
    case FUNCTION_TYPE_TPREV_LOCALTIME:
    case FUNCTION_TYPE_TNEXT_LOCALTIME: {
      pFunc->node.resType = (SDataType){.bytes = tDataTypes[TSDB_DATA_TYPE_TIMESTAMP].bytes,
                                        .type = TSDB_DATA_TYPE_TIMESTAMP,
                                        .precision = TSDB_TIME_PRECISION_NANO};
      break;
    }
    case FUNCTION_TYPE_TWDURATION:
    case FUNCTION_TYPE_TWROWNUM:
    case FUNCTION_TYPE_TGRPID: {
      pFunc->node.resType = (SDataType){.bytes = tDataTypes[TSDB_DATA_TYPE_BIGINT].bytes,
                                        .type = TSDB_DATA_TYPE_BIGINT,
                                        .precision = pFunc->node.resType.precision};
      break;
    }
    case FUNCTION_TYPE_TEVENT_CONDITION_PATH: {
      pFunc->node.resType = (SDataType){.bytes = TSDB_COL_NAME_LEN + VARSTR_HEADER_SIZE, .type = TSDB_DATA_TYPE_BINARY};
      break;
    }
    case FUNCTION_TYPE_PLACEHOLDER_TBNAME: {
      pFunc->node.resType =
          (SDataType){.bytes = TSDB_TABLE_FNAME_LEN - 1 + VARSTR_HEADER_SIZE, .type = TSDB_DATA_TYPE_BINARY};
      break;
    }
    case FUNCTION_TYPE_PLACEHOLDER_ROLLUP_TAG: {
      break;
    }
    case FUNCTION_TYPE_PLACEHOLDER_ROLLUP_TBCOUNT: {
      pFunc->node.resType = (SDataType){.bytes = tDataTypes[TSDB_DATA_TYPE_INT].bytes, .type = TSDB_DATA_TYPE_INT};
      break;
    }
    case FUNCTION_TYPE_PLACEHOLDER_COLUMN: {
      break;
    }
    default:
      return TSDB_CODE_FUNC_FUNTION_ERROR;
  }

  return TSDB_CODE_SUCCESS;
}

static int32_t translateExternalWindowColumnFunc(SFunctionNode* pFunc, char* pErrBuf, int32_t len) {
  return TSDB_CODE_SUCCESS;
}

static int32_t translateTimePseudoColumn(SFunctionNode* pFunc, char* pErrBuf, int32_t len) {
  // pseudo column do not need to check parameters

  pFunc->node.resType = (SDataType){.bytes = tDataTypes[TSDB_DATA_TYPE_TIMESTAMP].bytes,
                                    .type = TSDB_DATA_TYPE_TIMESTAMP,
                                    .precision = pFunc->node.resType.precision};
  return TSDB_CODE_SUCCESS;
}

static int32_t translateMarkPseudoColumn(SFunctionNode* pFunc, char* pErrBuf, int32_t len) {
  // pseudo column do not need to check parameters

  pFunc->node.resType = (SDataType){.bytes = tDataTypes[TSDB_DATA_TYPE_INT].bytes,
                                    .type = TSDB_DATA_TYPE_INT,
                                    .precision = pFunc->node.resType.precision};
  return TSDB_CODE_SUCCESS;
}

static int32_t checkCorrParamHelper(SFunctionNode* pFunc, char* pErrBuf, int32_t len) {
  int32_t numOfParams = LIST_LENGTH(pFunc->pParameterList);

  if (numOfParams >= 2) {
    uint8_t optionType = getSDataTypeFromNode(nodesListGetNode(pFunc->pParameterList, numOfParams - 1))->type;
    if (TSDB_DATA_TYPE_VARCHAR != optionType) {
      return invaildFuncParaTypeErrMsg(pErrBuf, len, "correlation function option should be varchar");
    }

    SNode* pOption = nodesListGetNode(pFunc->pParameterList, numOfParams - 1);
    if (QUERY_NODE_VALUE != nodeType(pOption)) {
      return invaildFuncParaTypeErrMsg(pErrBuf, len, "correlation function option should be value");
    }

    SValueNode* pValue = (SValueNode*)pOption;
    if (taosAnalyGetOptStr(pValue->literal, "algo", NULL, 0) != 0) {
      return invaildFuncParaValueErrMsg(pErrBuf, len, "correlation function option should not include algo field");
    }

    pValue->notReserved = true;
  }

  return TSDB_CODE_SUCCESS;
}

static int32_t translateDtwPseudoColumn(SFunctionNode* pFunc, char* pErrBuf, int32_t len) {
  // pseudo column do not need to check parameters
  pFunc->node.resType = (SDataType){.bytes = tDataTypes[TSDB_DATA_TYPE_DOUBLE].bytes,
                                    .type = TSDB_DATA_TYPE_DOUBLE,
                                    .precision = pFunc->node.resType.precision};

  return checkCorrParamHelper(pFunc, pErrBuf, len);
}

static int32_t translateDtwPathPseudoColumn(SFunctionNode* pFunc, char* pErrBuf, int32_t len) {
  // pseudo column do not need to check parameters
  pFunc->node.resType =
      (SDataType){.bytes = 64, .type = TSDB_DATA_TYPE_VARCHAR, .precision = pFunc->node.resType.precision};
  return checkCorrParamHelper(pFunc, pErrBuf, len);
}

static int32_t translateIsFilledPseudoColumn(SFunctionNode* pFunc, char* pErrBuf, int32_t len) {
  // pseudo column do not need to check parameters
  pFunc->node.resType = (SDataType){.bytes = tDataTypes[TSDB_DATA_TYPE_BOOL].bytes, .type = TSDB_DATA_TYPE_BOOL};
  return TSDB_CODE_SUCCESS;
}

static int32_t translatePercentile(SFunctionNode* pFunc, char* pErrBuf, int32_t len) {
  FUNC_ERR_RET(validateParam(pFunc, pErrBuf, len));
  int32_t numOfParams = LIST_LENGTH(pFunc->pParameterList);

  // set result type
  if (numOfParams > 2) {
    pFunc->node.resType = (SDataType){.bytes = 3200, .type = TSDB_DATA_TYPE_VARCHAR};
  } else {
    pFunc->node.resType = (SDataType){.bytes = tDataTypes[TSDB_DATA_TYPE_DOUBLE].bytes, .type = TSDB_DATA_TYPE_DOUBLE};
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t translateVgIdColumn(SFunctionNode* pFunc, char* pErrBuf, int32_t len) {
  // pseudo column do not need to check parameters
  pFunc->node.resType = (SDataType){.bytes = tDataTypes[TSDB_DATA_TYPE_INT].bytes, .type = TSDB_DATA_TYPE_INT};
  return TSDB_CODE_SUCCESS;
}

static int32_t reserveFirstMergeParam(SNodeList* pRawParameters, SNode* pPartialRes, SNodeList** pParameters) {
  int32_t code = nodesListMakeAppend(pParameters, pPartialRes);
  if (TSDB_CODE_SUCCESS == code) {
    SNode* pNew = NULL;
    code = nodesCloneNode(nodesListGetNode(pRawParameters, 1), &pNew);
    if (TSDB_CODE_SUCCESS == code) {
      code = nodesListStrictAppend(*pParameters, pNew);
    }
  }
  return code;
}

int32_t topBotCreateMergeParam(SNodeList* pRawParameters, SNode* pPartialRes, SNodeList** pParameters) {
  return reserveFirstMergeParam(pRawParameters, pPartialRes, pParameters);
}

int32_t apercentileCreateMergeParam(SNodeList* pRawParameters, SNode* pPartialRes, SNodeList** pParameters) {
  int32_t code = reserveFirstMergeParam(pRawParameters, pPartialRes, pParameters);
  if (TSDB_CODE_SUCCESS == code && pRawParameters->length >= 3) {
    SNode* pNew = NULL;
    code = nodesCloneNode(nodesListGetNode(pRawParameters, 2), &pNew);
    if (TSDB_CODE_SUCCESS == code) {
      code = nodesListStrictAppend(*pParameters, pNew);
    }
  }
  return code;
}

static int32_t gconcatCreateMergeParam(SNodeList* pRawParameters, SNode* pPartialRes, SNodeList** pParameters) {
  int32_t code = nodesListMakeAppend(pParameters, pPartialRes);
  if (TSDB_CODE_SUCCESS == code) {
    SNode* pNew = NULL;
    code = nodesCloneNode(nodesListGetNode(pRawParameters, pRawParameters->length - 1), &pNew);
    if (TSDB_CODE_SUCCESS == code) {
      code = nodesListStrictAppend(*pParameters, pNew);
    }
  }
  /*
  code = nodesCloneNode(nodesListGetNode(pRawParameters, 0), &pNew);
  if (TSDB_CODE_SUCCESS == code) {
    code = nodesListMakeAppend(pParameters, pNew);

    if (TSDB_CODE_SUCCESS == code) {
      code = nodesListStrictAppend(*pParameters, pPartialRes);
    }
  }
  */
  return code;
}

static int32_t translateElapsedPartial(SFunctionNode* pFunc, char* pErrBuf, int32_t len) { return 0; }

static int32_t translateElapsedMerge(SFunctionNode* pFunc, char* pErrBuf, int32_t len) { return 0; }

static int32_t translateCsum(SFunctionNode* pFunc, char* pErrBuf, int32_t len) {
  FUNC_ERR_RET(validateParam(pFunc, pErrBuf, len));
  uint8_t colType = getSDataTypeFromNode(nodesListGetNode(pFunc->pParameterList, 0))->type;
  uint8_t resType;
  if (IS_SIGNED_NUMERIC_TYPE(colType)) {
    resType = TSDB_DATA_TYPE_BIGINT;
  } else if (IS_UNSIGNED_NUMERIC_TYPE(colType)) {
    resType = TSDB_DATA_TYPE_UBIGINT;
  } else if (IS_FLOAT_TYPE(colType)) {
    resType = TSDB_DATA_TYPE_DOUBLE;
  } else {
    return invaildFuncParaTypeErrMsg(pErrBuf, len, pFunc->functionName);
  }
  pFunc->node.resType = (SDataType){.bytes = tDataTypes[resType].bytes, .type = resType};
  return TSDB_CODE_SUCCESS;
}

static EFuncReturnRows csumEstReturnRows(SFunctionNode* pFunc) { return FUNC_RETURN_ROWS_N; }

static int32_t translateSampleTail(SFunctionNode* pFunc, char* pErrBuf, int32_t len) {
  FUNC_ERR_RET(validateParam(pFunc, pErrBuf, len));

  SDataType* pSDataType = getSDataTypeFromNode(nodesListGetNode(pFunc->pParameterList, 0));
  uint8_t    colType = pSDataType->type;

  // sample()/tail() keep `num` values inline in the result buffer at a fixed stride taken
  // from the column's declared width.  A BLOB column's declared width is only the 4-byte
  // length-header placeholder, so there is no usable stride: reserving the real maximum
  // would require num * TSDB_MAX_BLOB_LEN bytes (up to 16GB) and each stored value would
  // still be truncated to the placeholder width.  Reject BLOB explicitly instead of
  // returning silently wrong rows (other multi-value pickers such as min/max/top/bottom
  // reject BLOB the same way).
  if (IS_STR_DATA_BLOB(colType)) {
    return invaildFuncParaTypeErrMsg(pErrBuf, len, pFunc->functionName);
  }

  bool variable = fmIsSampleM4(pFunc) ? IS_VAR_DATA_TYPE(colType)
                                      : IS_STR_DATA_TYPE(colType);
  pFunc->node.resType = (SDataType){
      .bytes = variable ? pSDataType->bytes : tDataTypes[colType].bytes,
      .type = colType,
      .precision = pSDataType->precision,
      .scale = pSDataType->scale};
  return TSDB_CODE_SUCCESS;
}

static int32_t translateSampleM4(SFunctionNode* pFunc, char* pErrBuf,
                                  int32_t len) {
  FUNC_ERR_RET(translateSampleTail(pFunc, pErrBuf, len));
  SNodeList* args = pFunc->pParameterList;
  if (LIST_LENGTH(args) == 1) {
    SValueNode* selector = NULL;
    FUNC_ERR_RET(nodesMakeValueNodeFromString("m4", &selector));
    selector->notReserved = true;
    FUNC_ERR_RET(nodesListStrictAppend(args, (SNode*)selector));
  }
  SValueNode* val = (SValueNode*)nodesListGetNode(args, 1);
  int32_t selectors = fmSampleSelectors(val->isNull ? NULL : val->datum.p);
  if (selectors == SAMPLE_SELECT_INVALID) {
    return invaildFuncParaValueErrMsg(pErrBuf, len, pFunc->functionName);
  }
  if ((selectors & (SAMPLE_SELECT_MIN | SAMPLE_SELECT_MAX)) &&
      (pFunc->node.resType.type == TSDB_DATA_TYPE_JSON ||
       pFunc->node.resType.type == TSDB_DATA_TYPE_GEOMETRY)) {
    return invaildFuncParaTypeErrMsg(pErrBuf, len, pFunc->functionName);
  }
  if (LIST_LENGTH(args) == 2) {
    SValueNode* pred = NULL;
    FUNC_ERR_RET(nodesMakeValueNodeFromBool(false, &pred));
    FUNC_ERR_RET(nodesListStrictAppend(args, (SNode*)pred));
  }
  return TSDB_CODE_SUCCESS;
}

static EFuncReturnRows derivativeEstReturnRows(SFunctionNode* pFunc) {
  return 1 == ((SValueNode*)nodesListGetNode(pFunc->pParameterList, 2))->datum.i ? FUNC_RETURN_ROWS_INDEFINITE
                                                                                 : FUNC_RETURN_ROWS_N_MINUS_1;
}

static int32_t translateAddPrecOutDouble(SFunctionNode* pFunc, char* pErrBuf, int32_t len) {
  FUNC_ERR_RET(validateParam(pFunc, pErrBuf, len));
  // add database precision as param
  uint8_t dbPrec = pFunc->node.resType.precision;
  int32_t code = addUint8Param(&pFunc->pParameterList, dbPrec);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }

  pFunc->node.resType =
      (SDataType){.bytes = tDataTypes[TSDB_DATA_TYPE_DOUBLE].bytes, .type = TSDB_DATA_TYPE_DOUBLE, .precision = dbPrec};
  return TSDB_CODE_SUCCESS;
}

static int32_t translateInterp(SFunctionNode* pFunc, char* pErrBuf, int32_t len) {
  FUNC_ERR_RET(validateParam(pFunc, pErrBuf, len));
  pFunc->node.resType = ((SExprNode*)nodesListGetNode(pFunc->pParameterList, 0))->resType;
  return TSDB_CODE_SUCCESS;
}

static EFuncReturnRows interpEstReturnRows(SFunctionNode* pFunc) {
  int32_t numOfParams = LIST_LENGTH(pFunc->pParameterList);
  if (1 < numOfParams && 1 == ((SValueNode*)nodesListGetNode(pFunc->pParameterList, 1))->datum.i) {
    return FUNC_RETURN_ROWS_INDEFINITE;
  } else {
    return FUNC_RETURN_ROWS_N;
  }
}

static int32_t translateForecast(SFunctionNode* pFunc, char* pErrBuf, int32_t len) {
  int32_t numOfParams = LIST_LENGTH(pFunc->pParameterList);
  if (numOfParams < 1) {
    return invaildFuncParaNumErrMsg(pErrBuf, len, "FORECAST require at least one parameter");
  }

  uint8_t valType = 0;

  // check all input parameters
  int32_t num = numOfParams - 1;
  if (numOfParams > 1) {
    SListCell* pParameterCell = NULL != pFunc->pParameterList ? pFunc->pParameterList->pHead : NULL;
    for (int32_t i = 0; i < num;
         ++i, pParameterCell = (NULL != pParameterCell ? pParameterCell->pNext : NULL)) {
      valType = getSDataTypeFromNode((NULL != pParameterCell ? pParameterCell->pNode : NULL))->type;
      if (!IS_MATHABLE_TYPE(valType)) {
        return invaildFuncParaTypeErrMsg(pErrBuf, len, "FORECAST only support mathable column");
      }
    }
  } else {
    valType = getSDataTypeFromNode(nodesListGetNode(pFunc->pParameterList, 0))->type;
    if (!IS_MATHABLE_TYPE(valType)) {
      return invaildFuncParaTypeErrMsg(pErrBuf, len, "FORECAST only support mathable column");
    }
  }

  if (numOfParams >= 2) {
    uint8_t optionType = getSDataTypeFromNode(nodesListGetNode(pFunc->pParameterList, numOfParams - 1))->type;
    if (TSDB_DATA_TYPE_VARCHAR != optionType) {
      return invaildFuncParaTypeErrMsg(pErrBuf, len, "FORECAST option should be varchar");
    }

    SNode* pOption = nodesListGetNode(pFunc->pParameterList, numOfParams - 1);
    if (QUERY_NODE_VALUE != nodeType(pOption)) {
      return invaildFuncParaTypeErrMsg(pErrBuf, len, "FORECAST option should be value");
    }

    SValueNode* pValue = (SValueNode*)pOption;
    if (!taosAnalyGetOptStr(pValue->literal, "algo", NULL, 0) != 0) {
      return invaildFuncParaValueErrMsg(pErrBuf, len, "FORECAST option should include algo field");
    }

    pValue->notReserved = true;
  }

  pFunc->node.resType = (SDataType){.bytes = tDataTypes[TSDB_DATA_TYPE_DOUBLE].bytes, .type = TSDB_DATA_TYPE_DOUBLE};
  return TSDB_CODE_SUCCESS;
}

static int32_t translateForecastConf(SFunctionNode* pFunc, char* pErrBuf, int32_t len) {
  pFunc->node.resType = (SDataType){.bytes = tDataTypes[TSDB_DATA_TYPE_DOUBLE].bytes, .type = TSDB_DATA_TYPE_DOUBLE};
  return TSDB_CODE_SUCCESS;
}

static EFuncReturnRows forecastEstReturnRows(SFunctionNode* pFunc) { return FUNC_RETURN_ROWS_N; }

static int32_t translateImputation(SFunctionNode* pFunc, char* pErrBuf, int32_t len) {
  int32_t numOfParams = LIST_LENGTH(pFunc->pParameterList);
  if (numOfParams < 1) {
    return invaildFuncParaNumErrMsg(pErrBuf, len, "IMPUTATION require at least one parameter");
  }

  uint8_t valType = 0;

  // check all input parameters
  int32_t num = numOfParams - 1;
  if (numOfParams > 1) {
    SListCell* pParameterCell = NULL != pFunc->pParameterList ? pFunc->pParameterList->pHead : NULL;
    for (int32_t i = 0; i < num;
         ++i, pParameterCell = (NULL != pParameterCell ? pParameterCell->pNext : NULL)) {
      valType = getSDataTypeFromNode((NULL != pParameterCell ? pParameterCell->pNode : NULL))->type;
      if (!IS_MATHABLE_TYPE(valType)) {
        return invaildFuncParaTypeErrMsg(pErrBuf, len, "IMPUTATION only support mathable column");
      }
    }
  } else {
    valType = getSDataTypeFromNode(nodesListGetNode(pFunc->pParameterList, 0))->type;
    if (!IS_MATHABLE_TYPE(valType)) {
      return invaildFuncParaTypeErrMsg(pErrBuf, len, "IMPUTATION only support mathable column");
    }
  }

  if (numOfParams >= 2) {
    uint8_t optionType = getSDataTypeFromNode(nodesListGetNode(pFunc->pParameterList, numOfParams - 1))->type;
    if (TSDB_DATA_TYPE_VARCHAR != optionType) {
      return invaildFuncParaTypeErrMsg(pErrBuf, len, "IMPUTATION option should be varchar");
    }

    SNode* pOption = nodesListGetNode(pFunc->pParameterList, numOfParams - 1);
    if (QUERY_NODE_VALUE != nodeType(pOption)) {
      return invaildFuncParaTypeErrMsg(pErrBuf, len, "IMPUTATION option should be value");
    }

    SValueNode* pValue = (SValueNode*)pOption;
    if (!taosAnalyGetOptStr(pValue->literal, "algo", NULL, 0) != 0) {
      return invaildFuncParaValueErrMsg(pErrBuf, len, "IMPUTATION option should include algo field");
    }

    pValue->notReserved = true;
  }

  pFunc->node.resType = (SDataType){.bytes = tDataTypes[valType].bytes, .type = valType};
  return TSDB_CODE_SUCCESS;
}

static EFuncReturnRows imputationEstReturnRows(SFunctionNode* pFunc) { return FUNC_RETURN_ROWS_INDEFINITE; }

static int32_t translateAnomalyCheck(SFunctionNode* pFunc, char* pErrBuf, int32_t len) {
  FUNC_ERR_RET(validateParam(pFunc, pErrBuf, len));
  pFunc->node.resType = (SDataType){.bytes = tDataTypes[TSDB_DATA_TYPE_INT].bytes, .type = TSDB_DATA_TYPE_INT};
  return TSDB_CODE_SUCCESS;
}

bool getAnomalyCheckFuncEnv(SFunctionNode* UNUSED_PARAM(pFunc), SFuncExecEnv* pEnv) {
  pEnv->calcMemSize = sizeof(int64_t);
  return true;
}

static int32_t translateDiff(SFunctionNode* pFunc, char* pErrBuf, int32_t len) {
  FUNC_ERR_RET(validateParam(pFunc, pErrBuf, len));
  uint8_t colType = getSDataTypeFromNode(nodesListGetNode(pFunc->pParameterList, 0))->type;

  uint8_t resType;
  if (IS_SIGNED_NUMERIC_TYPE(colType) || IS_TIMESTAMP_TYPE(colType) || TSDB_DATA_TYPE_BOOL == colType) {
    resType = TSDB_DATA_TYPE_BIGINT;
  } else if (IS_UNSIGNED_NUMERIC_TYPE(colType)) {
    resType = TSDB_DATA_TYPE_BIGINT;
  } else {
    resType = TSDB_DATA_TYPE_DOUBLE;
  }
  pFunc->node.resType = (SDataType){.bytes = tDataTypes[resType].bytes, .type = resType};
  return TSDB_CODE_SUCCESS;
}

static EFuncReturnRows diffEstReturnRows(SFunctionNode* pFunc) {
  if (1 == LIST_LENGTH(pFunc->pParameterList)) {
    return FUNC_RETURN_ROWS_N_MINUS_1;
  }
  return 1 < ((SValueNode*)nodesListGetNode(pFunc->pParameterList, 1))->datum.i ? FUNC_RETURN_ROWS_INDEFINITE
                                                                                : FUNC_RETURN_ROWS_N_MINUS_1;
}

/*
 * Narrow unsigned value nodes may carry a sign-extended datum (nodesSetValueNodeValue stores
 * them through the signed type of the same width), while the executor reads the low-order
 * bytes of typeData. Normalize to the source type width so both agree.
 */
static uint64_t lagLeadUnsignedDefaultValue(const SValueNode* pDefault) {
  uint64_t value = pDefault->datum.u;
  switch (pDefault->node.resType.type) {
    case TSDB_DATA_TYPE_UTINYINT:
      return (uint8_t)value;
    case TSDB_DATA_TYPE_USMALLINT:
      return (uint16_t)value;
    case TSDB_DATA_TYPE_UINT:
      return (uint32_t)value;
    default:
      return value;
  }
}

/*
 * Non-strict literal conversion saturates integer literals that exceed the 64-bit bounds and
 * swallows the conversion failure, so validate plain decimal literals against the bounds.
 */
static bool lagLeadIntegerLiteralInRange(const SValueNode* pDefault) {
  const char* pLiteral = pDefault->literal;
  if (NULL == pLiteral || pLiteral[0] == '\0') {
    return true;
  }

  const char* p = pLiteral;
  if ('+' == *p || '-' == *p) {
    ++p;
  }
  if ('\0' == *p) {
    return true;
  }
  for (const char* c = p; *c != '\0'; ++c) {
    if (*c < '0' || *c > '9') {
      return true;  // hex/binary/duration and other literal forms keep the existing handling
    }
  }

  int32_t len = (int32_t)strlen(pLiteral);
  if (IS_UNSIGNED_NUMERIC_TYPE(pDefault->node.resType.type)) {
    uint64_t value = 0;
    return TSDB_CODE_SUCCESS == toUInteger(pLiteral, len, 10, &value);
  }

  int64_t value = 0;
  return TSDB_CODE_SUCCESS == toInteger(pLiteral, len, 10, &value);
}

static bool lagLeadIntegerDefaultInRange(const SValueNode* pDefault, uint8_t inputType) {
  if (!IS_INTEGER_TYPE(pDefault->node.resType.type)) {
    return true;
  }

  if (IS_SIGNED_NUMERIC_TYPE(pDefault->node.resType.type)) {
    int64_t value = pDefault->datum.i;
    switch (inputType) {
      case TSDB_DATA_TYPE_TINYINT:
        return IS_VALID_TINYINT(value);
      case TSDB_DATA_TYPE_SMALLINT:
        return IS_VALID_SMALLINT(value);
      case TSDB_DATA_TYPE_INT:
        return IS_VALID_INT(value);
      case TSDB_DATA_TYPE_BIGINT:
        return true;
      case TSDB_DATA_TYPE_UTINYINT:
        return value >= 0 && value <= UINT8_MAX;
      case TSDB_DATA_TYPE_USMALLINT:
        return value >= 0 && value <= UINT16_MAX;
      case TSDB_DATA_TYPE_UINT:
        return value >= 0 && value <= UINT32_MAX;
      case TSDB_DATA_TYPE_UBIGINT:
        return value >= 0;
      default:
        return true;
    }
  }

  uint64_t value = lagLeadUnsignedDefaultValue(pDefault);
  switch (inputType) {
    case TSDB_DATA_TYPE_TINYINT:
      return value <= INT8_MAX;
    case TSDB_DATA_TYPE_SMALLINT:
      return value <= INT16_MAX;
    case TSDB_DATA_TYPE_INT:
      return value <= INT32_MAX;
    case TSDB_DATA_TYPE_BIGINT:
      return value <= INT64_MAX;
    case TSDB_DATA_TYPE_UTINYINT:
      return value <= UINT8_MAX;
    case TSDB_DATA_TYPE_USMALLINT:
      return value <= UINT16_MAX;
    case TSDB_DATA_TYPE_UINT:
      return value <= UINT32_MAX;
    case TSDB_DATA_TYPE_UBIGINT:
      return true;
    default:
      return true;
  }
}

static int32_t validateLagLeadDefaultType(SFunctionNode* pFunc, char* pErrBuf, int32_t len) {
  int32_t numOfParams = LIST_LENGTH(pFunc->pParameterList);
  if (numOfParams < 3) {
    return TSDB_CODE_SUCCESS;
  }

  SDataType* pInputType = getSDataTypeFromNode(nodesListGetNode(pFunc->pParameterList, 0));
  SDataType* pDefaultType = getSDataTypeFromNode(nodesListGetNode(pFunc->pParameterList, 2));
  if (pInputType == NULL || pDefaultType == NULL) {
    return invaildFuncParaTypeErrMsg(pErrBuf, len, pFunc->functionName);
  }

  if (IS_NULL_TYPE(pDefaultType->type)) {
    return TSDB_CODE_SUCCESS;
  }

  if (IS_TIMESTAMP_TYPE(pInputType->type)) {
    bool tsCompatible = IS_TIMESTAMP_TYPE(pDefaultType->type) || IS_INTEGER_TYPE(pDefaultType->type) ||
                        IS_STR_DATA_TYPE(pDefaultType->type);
    if (!tsCompatible) {
      return invaildFuncParaTypeErrMsg(pErrBuf, len, pFunc->functionName);
    }
    return TSDB_CODE_SUCCESS;
  }

  if (pInputType->type == TSDB_DATA_TYPE_GEOMETRY) {
    bool geomCompatible = (pDefaultType->type == TSDB_DATA_TYPE_GEOMETRY) || IS_STR_DATA_TYPE(pDefaultType->type);
    if (!geomCompatible) {
      return invaildFuncParaTypeErrMsg(pErrBuf, len, pFunc->functionName);
    }
    return TSDB_CODE_SUCCESS;
  }

  bool compatible = (pDefaultType->type == pInputType->type);
  if (!compatible) {
    if ((IS_SIGNED_NUMERIC_TYPE(pInputType->type) || IS_UNSIGNED_NUMERIC_TYPE(pInputType->type)) &&
        (IS_SIGNED_NUMERIC_TYPE(pDefaultType->type) || IS_UNSIGNED_NUMERIC_TYPE(pDefaultType->type))) {
      compatible = true;
    } else if (IS_FLOAT_TYPE(pInputType->type) &&
               (IS_INTEGER_TYPE(pDefaultType->type) || IS_FLOAT_TYPE(pDefaultType->type))) {
      compatible = true;
    } else if (IS_DECIMAL_TYPE(pInputType->type) && IS_NUMERIC_TYPE(pDefaultType->type)) {
      compatible = true;
    }
  }

  if (!compatible) {
    return invaildFuncParaTypeErrMsg(pErrBuf, len, pFunc->functionName);
  }

  SValueNode* pDefault = (SValueNode*)nodesListGetNode(pFunc->pParameterList, 2);
  if (pDefault->placeholderNo == 0 && IS_INTEGER_TYPE(pInputType->type) && IS_INTEGER_TYPE(pDefaultType->type) &&
      (!lagLeadIntegerLiteralInRange(pDefault) || !lagLeadIntegerDefaultInRange(pDefault, pInputType->type))) {
    return invaildFuncParaValueErrMsg(pErrBuf, len, pFunc->functionName);
  }

  return TSDB_CODE_SUCCESS;
}

static int32_t validateSqlWindowLagLeadParam(SFunctionNode* pFunc, char* pErrBuf, int32_t len) {
  int32_t numOfParams = LIST_LENGTH(pFunc->pParameterList);
  if (numOfParams < 1 || numOfParams > 3) {
    return invaildFuncParaNumErrMsg(pErrBuf, len, pFunc->functionName);
  }

  if (numOfParams >= 2) {
    SNode* pOffset = nodesListGetNode(pFunc->pParameterList, 1);
    if (pOffset == NULL || QUERY_NODE_VALUE != nodeType(pOffset) ||
        !IS_INTEGER_TYPE(getSDataTypeFromNode(pOffset)->type)) {
      return invaildFuncParaTypeErrMsg(pErrBuf, len, pFunc->functionName);
    }
    ((SValueNode*)pOffset)->notReserved = true;
    if (((SValueNode*)pOffset)->datum.i < 0) {
      return invaildFuncParaValueErrMsg(pErrBuf, len, pFunc->functionName);
    }
  }

  if (numOfParams >= 3) {
    SNode* pDefault = nodesListGetNode(pFunc->pParameterList, 2);
    if (pDefault == NULL || QUERY_NODE_VALUE != nodeType(pDefault)) {
      return invaildFuncParaTypeErrMsg(pErrBuf, len, pFunc->functionName);
    }
    ((SValueNode*)pDefault)->notReserved = true;
  }

  FUNC_ERR_RET(validateLagLeadDefaultType(pFunc, pErrBuf, len));
  return TSDB_CODE_SUCCESS;
}

static int32_t translateLag(SFunctionNode* pFunc, char* pErrBuf, int32_t len) {
  FUNC_ERR_RET(validateSqlWindowLagLeadParam(pFunc, pErrBuf, len));
  pFunc->node.resType = ((SExprNode*)nodesListGetNode(pFunc->pParameterList, 0))->resType;
  return TSDB_CODE_SUCCESS;
}

static EFuncReturnRows lagEstReturnRows(SFunctionNode* pFunc) { return FUNC_RETURN_ROWS_N; }

static int32_t translateLead(SFunctionNode* pFunc, char* pErrBuf, int32_t len) {
  FUNC_ERR_RET(validateSqlWindowLagLeadParam(pFunc, pErrBuf, len));
  pFunc->node.resType = ((SExprNode*)nodesListGetNode(pFunc->pParameterList, 0))->resType;
  return TSDB_CODE_SUCCESS;
}

static EFuncReturnRows leadEstReturnRows(SFunctionNode* pFunc) { return FUNC_RETURN_ROWS_N; }

static EFuncReturnRows stateCountEstReturnRows(SFunctionNode* pFunc) { return FUNC_RETURN_ROWS_N; }

static EFuncReturnRows stateDurationEstReturnRows(SFunctionNode* pFunc) { return FUNC_RETURN_ROWS_N; }

static EFuncReturnRows mavgEstReturnRows(SFunctionNode* pFunc) { return FUNC_RETURN_ROWS_INDEFINITE; }

static EFuncReturnRows tailEstReturnRows(SFunctionNode* pFunc) { return FUNC_RETURN_ROWS_N; }

static EFuncReturnRows fillforwardEstReturnRows(SFunctionNode* pFunc) { return FUNC_RETURN_ROWS_N; }

static EFuncReturnRows fillnextEstReturnRows(SFunctionNode* pFunc) { return FUNC_RETURN_ROWS_N; }
static EFuncReturnRows filllinearEstReturnRows(SFunctionNode* pFunc) { return FUNC_RETURN_ROWS_N; }

static int32_t translateConcatImpl(SFunctionNode* pFunc, char* pErrBuf, int32_t len, int32_t minParaNum,
                                   int32_t maxParaNum, bool hasSep) {
  FUNC_ERR_RET(validateParam(pFunc, pErrBuf, len));
  int32_t numOfParams = LIST_LENGTH(pFunc->pParameterList);

  uint8_t resultType = TSDB_DATA_TYPE_BINARY;
  int32_t resultBytes = 0;
  int32_t sepBytes = 0;

  /* For concat/concat_ws function, if params have NCHAR type, promote the final result to NCHAR */
  SNode* pPara = NULL;
  FOREACH(pPara, pFunc->pParameterList) {
    uint8_t paraType = getSDataTypeFromNode(pPara)->type;
    if (TSDB_DATA_TYPE_NCHAR == paraType) {
      resultType = paraType;
    }
  }

  SListCell* pParameterCell = NULL != pFunc->pParameterList ? pFunc->pParameterList->pHead : NULL;
  for (int32_t i = 0; i < numOfParams;
       ++i, pParameterCell = (NULL != pParameterCell ? pParameterCell->pNext : NULL)) {
    SNode*  pPara = (NULL != pParameterCell ? pParameterCell->pNode : NULL);
    uint8_t paraType = getSDataTypeFromNode(pPara)->type;
    int32_t paraBytes = getSDataTypeFromNode(pPara)->bytes;
    int32_t factor = 1;
    if (IS_NULL_TYPE(paraType)) {
      resultType = TSDB_DATA_TYPE_VARCHAR;
      resultBytes = VARSTR_HEADER_SIZE;
      sepBytes = 0;
      break;
    }
    if (TSDB_DATA_TYPE_NCHAR == resultType && TSDB_DATA_TYPE_VARCHAR == paraType) {
      factor *= TSDB_NCHAR_SIZE;
    }
    resultBytes += paraBytes * factor;

    if (i == 0) {
      sepBytes = paraBytes * factor;
    }
  }

  if (hasSep) {
    resultBytes += sepBytes * (numOfParams - 3);
  }

  // The summed argument widths are only an upper bound used to size the output column and the
  // scalar scratch buffer. Unbounded CAST(... AS VARCHAR) parameters each declare the maximum
  // field width, so a few of them make the sum exceed TSDB_MAX_FIELD_LEN; the result type would
  // then be rejected when CASE WHEN unifies branch types with an implicit CAST. Saturate the
  // metadata instead -- the scalar function grows the buffer on demand and rejects any result
  // that does not actually fit (see concatCopyHelper).
  int32_t maxResultBytes = TSDB_MAX_FIELD_LEN;
  if (TSDB_DATA_TYPE_NCHAR == resultType) {
    maxResultBytes = ((TSDB_MAX_FIELD_LEN - VARSTR_HEADER_SIZE) / TSDB_NCHAR_SIZE) * TSDB_NCHAR_SIZE +
                     VARSTR_HEADER_SIZE;
  }
  resultBytes = TMIN(resultBytes, maxResultBytes);

  pFunc->node.resType = (SDataType){.bytes = resultBytes, .type = resultType};
  return TSDB_CODE_SUCCESS;
}

static int32_t translateConcat(SFunctionNode* pFunc, char* pErrBuf, int32_t len) {
  return translateConcatImpl(pFunc, pErrBuf, len, 2, 8, false);
}

static int32_t translateConcatWs(SFunctionNode* pFunc, char* pErrBuf, int32_t len) {
  return translateConcatImpl(pFunc, pErrBuf, len, 3, 9, true);
}

static int32_t exportSetParamPayloadBytes(const SDataType* pType, bool resultNchar) {
  int32_t payload = pType->bytes - VARSTR_HEADER_SIZE;
  if (payload < 0) {
    payload = 0;
  }
  // A VARCHAR parameter promoted into an NCHAR result occupies up to
  // TSDB_NCHAR_SIZE bytes per source byte once decoded to UCS-4LE.
  if (resultNchar && pType->type == TSDB_DATA_TYPE_VARCHAR) {
    return payload * TSDB_NCHAR_SIZE;
  }
  return payload;
}

static int32_t translateExportSet(SFunctionNode* pFunc, char* pErrBuf, int32_t len) {
  FUNC_ERR_RET(validateParam(pFunc, pErrBuf, len));

  SNodeList* paramList = pFunc->pParameterList;
  int32_t    numOfParams = LIST_LENGTH(paramList);

  // Only on/off/separator take part in the result type promotion; bits and
  // number_of_bits may be NCHAR without changing the result type.
  uint8_t resultType = TSDB_DATA_TYPE_VARCHAR;
  for (int32_t i = 1; i < numOfParams && i < 4; ++i) {
    if (TSDB_DATA_TYPE_NCHAR == getSDataTypeFromNode(nodesListGetNode(paramList, i))->type) {
      resultType = TSDB_DATA_TYPE_NCHAR;
    }
  }
  bool resultNchar = (TSDB_DATA_TYPE_NCHAR == resultType);

  int32_t onBytes = exportSetParamPayloadBytes(getSDataTypeFromNode(nodesListGetNode(paramList, 1)), resultNchar);
  int32_t offBytes = exportSetParamPayloadBytes(getSDataTypeFromNode(nodesListGetNode(paramList, 2)), resultNchar);
  int32_t sepBytes;
  if (numOfParams >= 4) {
    sepBytes = exportSetParamPayloadBytes(getSDataTypeFromNode(nodesListGetNode(paramList, 3)), resultNchar);
  } else {
    sepBytes = resultNchar ? TSDB_NCHAR_SIZE : 1;  // default separator ','
  }

  // The widest result checks 64 bits, so reserve for that many items even when
  // number_of_bits is a constant or a column (see FS 4.4.4 and section 10).
  int64_t maxItemBytes = TMAX(onBytes, offBytes);
  int64_t resultPayload = 64 * maxItemBytes + 63 * (int64_t)sepBytes;
  int64_t resultBytes = VARSTR_HEADER_SIZE + resultPayload;

  int32_t maxResultBytes = TSDB_MAX_FIELD_LEN;
  if (resultNchar) {
    maxResultBytes = ((TSDB_MAX_FIELD_LEN - VARSTR_HEADER_SIZE) / TSDB_NCHAR_SIZE) * TSDB_NCHAR_SIZE +
                     VARSTR_HEADER_SIZE;
  }
  resultBytes = TMIN(resultBytes, (int64_t)maxResultBytes);
  if (resultBytes < VARSTR_HEADER_SIZE) {
    resultBytes = VARSTR_HEADER_SIZE;
  }

  pFunc->node.resType = (SDataType){.bytes = (int32_t)resultBytes, .type = resultType};
  return TSDB_CODE_SUCCESS;
}

static int32_t translateGroupConcat(SFunctionNode* pFunc, char* pErrBuf, int32_t len) {
  FUNC_ERR_RET(validateParam(pFunc, pErrBuf, len));

  int32_t resultBytes = TSDB_MAX_FIELD_LEN - VARSTR_HEADER_SIZE;
  uint8_t resultType = TSDB_DATA_TYPE_BINARY;

  /* if params have NCHAR type, promote the final result to NCHAR */
  SNode* pPara = NULL;
  FOREACH(pPara, pFunc->pParameterList) {
    uint8_t paraType = getSDataTypeFromNode(pPara)->type;
    if (TSDB_DATA_TYPE_NCHAR == paraType) {
      resultType = paraType;
    }
  }

  pFunc->node.resType = (SDataType){.bytes = resultBytes, .type = resultType};
  return TSDB_CODE_SUCCESS;
}

static int32_t translateChar(SFunctionNode* pFunc, char* pErrBuf, int32_t len) {
  FUNC_ERR_RET(validateParam(pFunc, pErrBuf, len));
  int32_t numOfParams = LIST_LENGTH(pFunc->pParameterList);
  pFunc->node.resType = (SDataType){.bytes = 4 * numOfParams + 2, .type = TSDB_DATA_TYPE_VARCHAR};
  return TSDB_CODE_SUCCESS;
}

static int32_t translateAscii(SFunctionNode* pFunc, char* pErrBuf, int32_t len) {
  FUNC_ERR_RET(validateParam(pFunc, pErrBuf, len));
  pFunc->node.resType =
      (SDataType){.bytes = tDataTypes[TSDB_DATA_TYPE_BIGINT].bytes, .type = TSDB_DATA_TYPE_BIGINT};
  return TSDB_CODE_SUCCESS;
}

static int32_t translateTrim(SFunctionNode* pFunc, char* pErrBuf, int32_t len) {
  FUNC_ERR_RET(validateParam(pFunc, pErrBuf, len));

  uint8_t para0Type = getSDataTypeFromNode(nodesListGetNode(pFunc->pParameterList, 0))->type;
  int32_t resLen = getSDataTypeFromNode(nodesListGetNode(pFunc->pParameterList, 0))->bytes;
  uint8_t type = para0Type;

  if (2 == LIST_LENGTH(pFunc->pParameterList)) {
    uint8_t para1Type = getSDataTypeFromNode(nodesListGetNode(pFunc->pParameterList, 1))->type;
    resLen = getSDataTypeFromNode(nodesListGetNode(pFunc->pParameterList, 1))->bytes;
    type = para1Type;
  }
  // Input resType bytes are already storage-packed: NCHAR widths include both TSDB_NCHAR_SIZE and
  // VARSTR_HEADER_SIZE. Scaling NCHAR again here turned NCHAR(1017) into 16280 bytes and made
  // createStreamCheckOutCols reject matching output columns, e.g. trim(last(nchar_col)).
  uint8_t trimType = pFunc->trimType;
  int32_t code = addUint8Param(&pFunc->pParameterList, trimType);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }
  pFunc->node.resType = (SDataType){.bytes = resLen, .type = type};
  return TSDB_CODE_SUCCESS;
}

static int32_t translateReplace(SFunctionNode* pFunc, char* pErrBuf, int32_t len) {
  FUNC_ERR_RET(validateParam(pFunc, pErrBuf, len));

  uint8_t orgType = getSDataTypeFromNode(nodesListGetNode(pFunc->pParameterList, 0))->type;
  uint8_t fromType = getSDataTypeFromNode(nodesListGetNode(pFunc->pParameterList, 1))->type;
  uint8_t toType = getSDataTypeFromNode(nodesListGetNode(pFunc->pParameterList, 2))->type;
  int32_t orgLen = getSDataTypeFromNode(nodesListGetNode(pFunc->pParameterList, 0))->bytes;
  int32_t fromLen = getSDataTypeFromNode(nodesListGetNode(pFunc->pParameterList, 1))->bytes;
  int32_t toLen = getSDataTypeFromNode(nodesListGetNode(pFunc->pParameterList, 2))->bytes;

  int32_t resLen;
  // Since we don't know the accurate length of result, estimate the maximum length here.
  // To make the resLen bigger, we should make fromLen smaller and toLen bigger.
  if (orgType == TSDB_DATA_TYPE_VARBINARY && fromType != orgType) {
    fromLen = fromLen / TSDB_NCHAR_SIZE;
  }
  if (orgType == TSDB_DATA_TYPE_NCHAR && toType != orgType) {
    toLen = toLen * TSDB_NCHAR_SIZE;
  }
  resLen = TMAX(orgLen, orgLen + orgLen / fromLen * (toLen - fromLen));
  pFunc->node.resType = (SDataType){.bytes = resLen, .type = orgType};
  return TSDB_CODE_SUCCESS;
}

static int32_t translateMaskFull(SFunctionNode* pFunc, char* pErrBuf, int32_t len) {
  FUNC_ERR_RET(validateParam(pFunc, pErrBuf, len));

  uint8_t orgType = getSDataTypeFromNode(nodesListGetNode(pFunc->pParameterList, 0))->type;
  uint8_t maskType = getSDataTypeFromNode(nodesListGetNode(pFunc->pParameterList, 1))->type;
  int32_t orgLen = getSDataTypeFromNode(nodesListGetNode(pFunc->pParameterList, 0))->bytes;
  int32_t maskLen = getSDataTypeFromNode(nodesListGetNode(pFunc->pParameterList, 1))->bytes;

  if (orgType == TSDB_DATA_TYPE_NCHAR && maskType != orgType) {
    maskLen = maskLen * TSDB_NCHAR_SIZE;
  }

  int32_t resLen = TMAX(orgLen, maskLen);

  resLen += VARSTR_HEADER_SIZE;
  pFunc->node.resType = (SDataType){.bytes = resLen, .type = orgType};

  return TSDB_CODE_SUCCESS;
}

static int32_t translateMaskAsInputStr(SFunctionNode* pFunc, char* pErrBuf, int32_t len) {
  FUNC_ERR_RET(validateParam(pFunc, pErrBuf, len));

  uint8_t orgType = getSDataTypeFromNode(nodesListGetNode(pFunc->pParameterList, 0))->type;
  int32_t orgLen = getSDataTypeFromNode(nodesListGetNode(pFunc->pParameterList, 0))->bytes;

  orgLen += VARSTR_HEADER_SIZE;
  pFunc->node.resType = (SDataType){.bytes = orgLen, .type = orgType};

  return TSDB_CODE_SUCCESS;
}

static int32_t translateOutAes(SFunctionNode* pFunc, char* pErrBuf, int32_t len) {
  FUNC_ERR_RET(validateParam(pFunc, pErrBuf, len));

  uint8_t orgType = getSDataTypeFromNode(nodesListGetNode(pFunc->pParameterList, 0))->type;
  int32_t orgLen = getSDataTypeFromNode(nodesListGetNode(pFunc->pParameterList, 0))->bytes;

  orgLen = taes_encrypt_len(orgLen) + VARSTR_HEADER_SIZE;

  int32_t numOfParams = LIST_LENGTH(pFunc->pParameterList);
  if (numOfParams > 2) {
    int32_t ivlen = getSDataTypeFromNode(nodesListGetNode(pFunc->pParameterList, 2))->bytes;
    if (ivlen < 16) {
      return invaildFuncParaValueErrMsg(pErrBuf, len, pFunc->functionName);
    }
  }

  pFunc->node.resType = (SDataType){.bytes = orgLen, .type = orgType};

  return TSDB_CODE_SUCCESS;
}

static int32_t translateOutAesDe(SFunctionNode* pFunc, char* pErrBuf, int32_t len) {
  FUNC_ERR_RET(validateParam(pFunc, pErrBuf, len));

  uint8_t orgType = getSDataTypeFromNode(nodesListGetNode(pFunc->pParameterList, 0))->type;
  int32_t orgLen = getSDataTypeFromNode(nodesListGetNode(pFunc->pParameterList, 0))->bytes;

  int32_t numOfParams = LIST_LENGTH(pFunc->pParameterList);
  if (numOfParams > 2) {
    int32_t ivlen = getSDataTypeFromNode(nodesListGetNode(pFunc->pParameterList, 2))->bytes;
    if (ivlen < 16) {
      return invaildFuncParaValueErrMsg(pErrBuf, len, pFunc->functionName);
    }
  }

  orgLen += VARSTR_HEADER_SIZE;
  pFunc->node.resType = (SDataType){.bytes = orgLen, .type = orgType};

  return TSDB_CODE_SUCCESS;
}

static int32_t translateOutSm4(SFunctionNode* pFunc, char* pErrBuf, int32_t len) {
#if !defined(TD_ENTERPRISE) && !defined(TD_ASTRA)
  return enterpriseOnlyFuncErrMsg(pErrBuf, len, pFunc->functionName);
#endif

  FUNC_ERR_RET(validateParam(pFunc, pErrBuf, len));

  uint8_t orgType = getSDataTypeFromNode(nodesListGetNode(pFunc->pParameterList, 0))->type;
  int32_t orgLen = getSDataTypeFromNode(nodesListGetNode(pFunc->pParameterList, 0))->bytes;

  orgLen = tsm4_encrypt_len(orgLen) + VARSTR_HEADER_SIZE;

  pFunc->node.resType = (SDataType){.bytes = orgLen, .type = orgType};

  return TSDB_CODE_SUCCESS;
}

static int32_t translateOutSm4De(SFunctionNode* pFunc, char* pErrBuf, int32_t len) {
#if !defined(TD_ENTERPRISE) && !defined(TD_ASTRA)
  return enterpriseOnlyFuncErrMsg(pErrBuf, len, pFunc->functionName);
#endif

  FUNC_ERR_RET(validateParam(pFunc, pErrBuf, len));

  uint8_t orgType = getSDataTypeFromNode(nodesListGetNode(pFunc->pParameterList, 0))->type;
  int32_t orgLen = getSDataTypeFromNode(nodesListGetNode(pFunc->pParameterList, 0))->bytes;

  orgLen += VARSTR_HEADER_SIZE;
  pFunc->node.resType = (SDataType){.bytes = orgLen, .type = orgType};

  return TSDB_CODE_SUCCESS;
}

static int32_t translateRepeat(SFunctionNode* pFunc, char* pErrBuf, int32_t len) {
  FUNC_ERR_RET(validateParam(pFunc, pErrBuf, len));

  uint8_t type = getSDataTypeFromNode(nodesListGetNode(pFunc->pParameterList, 0))->type;
  int32_t orgLen = getSDataTypeFromNode(nodesListGetNode(pFunc->pParameterList, 0))->bytes;
  int32_t resLen = TSDB_MAX_FIELD_LEN;
  if (nodeType(nodesListGetNode(pFunc->pParameterList, 1)) == QUERY_NODE_VALUE) {
    SValueNode* pCount = (SValueNode*)nodesListGetNode(pFunc->pParameterList, 1);
    uint64_t repeatCount = IS_UNSIGNED_NUMERIC_TYPE(pCount->node.resType.type)
                               ? pCount->datum.u : (uint64_t)TMAX(pCount->datum.i, 0);
    if (orgLen < 0) return TSDB_CODE_FUNC_INVALID_RES_LENGTH;
    int32_t payloadLen = TMAX(orgLen - (int32_t)VARSTR_HEADER_SIZE, 0);
    // A column's declared capacity does not determine its actual value length.
    // Saturate metadata; the scalar function checks each result before copying.
    if (repeatCount == 0 || payloadLen == 0) {
      resLen = VARSTR_HEADER_SIZE;
    } else if (repeatCount <= (TSDB_MAX_FIELD_LEN - VARSTR_HEADER_SIZE) / payloadLen) {
      resLen = payloadLen * repeatCount + VARSTR_HEADER_SIZE;
    }
  }
  pFunc->node.resType = (SDataType){.bytes = resLen, .type = type};
  return TSDB_CODE_SUCCESS;
}

/* Maximum payload in bytes of a VARCHAR result and maximum character count of an NCHAR result.
 * VARSTR_HEADER_SIZE is a sizeof expression, so the result is cast explicitly: an unsigned
 * comparison would turn a negative length or position into a huge value. */
#define FUNC_MAX_VARCHAR_PAYLOAD ((int32_t)(TSDB_MAX_FIELD_LEN - VARSTR_HEADER_SIZE))
#define FUNC_MAX_NCHAR_CHARS     ((int32_t)((TSDB_MAX_FIELD_LEN - VARSTR_HEADER_SIZE) / TSDB_NCHAR_SIZE))

// Reads a constant integer parameter used as a length or position argument.  Returns false when the
// node is not a constant, so the caller keeps the metadata at the maximum width and the scalar
// function checks each row.  Unsigned values are saturated to INT64_MAX so that the callers'
// range checks always see an out-of-range value instead of a wrapped negative one.
static bool funcGetConstIntParam(SNode* pNode, bool* pIsNull, int64_t* pValue) {
  if (nodeType(pNode) != QUERY_NODE_VALUE) {
    return false;
  }
  SValueNode* pVal = (SValueNode*)pNode;
  if (IS_NULL_TYPE(pVal->node.resType.type)) {
    *pIsNull = true;
    *pValue = 0;
    return true;
  }
  *pIsNull = false;
  if (IS_UNSIGNED_NUMERIC_TYPE(pVal->node.resType.type)) {
    *pValue = pVal->datum.u > (uint64_t)INT64_MAX ? INT64_MAX : (int64_t)pVal->datum.u;
  } else {
    *pValue = pVal->datum.i;
  }
  return true;
}

// Result type is the type of the first parameter, with NULL type promoted to VARCHAR so that the
// output column always has a concrete type.  Only makes sense for single string parameters.
static int32_t translateOutStrFirstIn(SFunctionNode* pFunc, char* pErrBuf, int32_t len) {
  FUNC_ERR_RET(validateParam(pFunc, pErrBuf, len));

  SDataType dataType = *getSDataTypeFromNode(nodesListGetNode(pFunc->pParameterList, 0));
  if (IS_NULL_TYPE(dataType.type)) {
    dataType = (SDataType){.bytes = VARSTR_HEADER_SIZE, .type = TSDB_DATA_TYPE_VARCHAR};
  }
  pFunc->node.resType = dataType;
  return TSDB_CODE_SUCCESS;
}

static int32_t translateSpace(SFunctionNode* pFunc, char* pErrBuf, int32_t len) {
  FUNC_ERR_RET(validateParam(pFunc, pErrBuf, len));

  int32_t resLen = TSDB_MAX_FIELD_LEN;
  bool    isNull = false;
  int64_t count = 0;
  if (funcGetConstIntParam(nodesListGetNode(pFunc->pParameterList, 0), &isNull, &count)) {
    if (isNull) {
      resLen = VARSTR_HEADER_SIZE;
    } else {
      if (count > FUNC_MAX_VARCHAR_PAYLOAD) {
        return buildFuncErrMsg(pErrBuf, len, TSDB_CODE_FUNC_INVALID_RES_LENGTH,
                               "Function result exceed max length : %s", pFunc->functionName);
      }
      resLen = (int32_t)TMAX(count, 0) + VARSTR_HEADER_SIZE;
    }
  }

  pFunc->node.resType = (SDataType){.bytes = resLen, .type = TSDB_DATA_TYPE_VARCHAR};
  return TSDB_CODE_SUCCESS;
}

static int32_t translateQuote(SFunctionNode* pFunc, char* pErrBuf, int32_t len) {
  FUNC_ERR_RET(validateParam(pFunc, pErrBuf, len));

  SDataType dataType = *getSDataTypeFromNode(nodesListGetNode(pFunc->pParameterList, 0));
  if (IS_NULL_TYPE(dataType.type)) {
    // QUOTE(NULL) is the four byte string 'NULL'.
    pFunc->node.resType = (SDataType){.bytes = VARSTR_HEADER_SIZE + 4, .type = TSDB_DATA_TYPE_VARCHAR};
    return TSDB_CODE_SUCCESS;
  }

  int32_t resBytes = TSDB_MAX_FIELD_LEN;
  // The worst case escapes every character, so the result can be twice the input plus the quotes.
  if (dataType.type == TSDB_DATA_TYPE_NCHAR) {
    int32_t chars = TMAX((dataType.bytes - VARSTR_HEADER_SIZE) / TSDB_NCHAR_SIZE, 0);
    resBytes = TMIN(2 * chars + 2, FUNC_MAX_NCHAR_CHARS) * TSDB_NCHAR_SIZE + VARSTR_HEADER_SIZE;
  } else {
    int32_t chars = TMAX(dataType.bytes - VARSTR_HEADER_SIZE, 0);
    resBytes = TMIN(2 * chars + 2, FUNC_MAX_VARCHAR_PAYLOAD) + VARSTR_HEADER_SIZE;
  }

  pFunc->node.resType = (SDataType){.bytes = resBytes, .type = dataType.type};
  return TSDB_CODE_SUCCESS;
}

// RPAD and LPAD share the result type rule: NCHAR if either string parameter is NCHAR, otherwise
// VARCHAR.  The declared width follows the requested character count when it is a constant.
static int32_t translatePad(SFunctionNode* pFunc, char* pErrBuf, int32_t len) {
  FUNC_ERR_RET(validateParam(pFunc, pErrBuf, len));

  SNode*    pStrNode = nodesListGetNode(pFunc->pParameterList, 0);
  SNode*    pPadNode = nodesListGetNode(pFunc->pParameterList, 2);
  SDataType strType = *getSDataTypeFromNode(pStrNode);
  SDataType padType = *getSDataTypeFromNode(pPadNode);

  uint8_t resType = TSDB_DATA_TYPE_VARCHAR;
  if (strType.type == TSDB_DATA_TYPE_NCHAR || padType.type == TSDB_DATA_TYPE_NCHAR) {
    resType = TSDB_DATA_TYPE_NCHAR;
  }

  int32_t resBytes = TSDB_MAX_FIELD_LEN;
  bool    isNull = false;
  int64_t padLen = 0;
  if (!IS_NULL_TYPE(strType.type) && !IS_NULL_TYPE(padType.type) &&
      funcGetConstIntParam(nodesListGetNode(pFunc->pParameterList, 1), &isNull, &padLen)) {
    if (isNull || padLen <= 0) {
      // NULL or empty result: only the length header is needed.
      resBytes = VARSTR_HEADER_SIZE;
    } else if (resType == TSDB_DATA_TYPE_NCHAR) {
      if (padLen > FUNC_MAX_NCHAR_CHARS) {
        return buildFuncErrMsg(pErrBuf, len, TSDB_CODE_FUNC_INVALID_RES_LENGTH,
                               "Function result exceed max length : %s", pFunc->functionName);
      }
      resBytes = (int32_t)padLen * TSDB_NCHAR_SIZE + VARSTR_HEADER_SIZE;
    } else {
      if (padLen > FUNC_MAX_VARCHAR_PAYLOAD) {
        return buildFuncErrMsg(pErrBuf, len, TSDB_CODE_FUNC_INVALID_RES_LENGTH,
                               "Function result exceed max length : %s", pFunc->functionName);
      }
      // A UTF-8 character takes up to four bytes, so the character count alone does not bound the
      // byte width.  Declare the widest possible value and let the scalar function reject the rows
      // that actually exceed the limit.
      resBytes = (int32_t)TMIN(padLen * TSDB_NCHAR_SIZE, (int64_t)FUNC_MAX_VARCHAR_PAYLOAD) + VARSTR_HEADER_SIZE;
    }
  }

  pFunc->node.resType = (SDataType){.bytes = resBytes, .type = resType};
  return TSDB_CODE_SUCCESS;
}

// INSERT(str, pos, len, newstr) and RPAD/LPAD share the same result type promotion rule.
static int32_t translateInsert(SFunctionNode* pFunc, char* pErrBuf, int32_t len) {
  FUNC_ERR_RET(validateParam(pFunc, pErrBuf, len));

  SDataType strType = *getSDataTypeFromNode(nodesListGetNode(pFunc->pParameterList, 0));
  SDataType newType = *getSDataTypeFromNode(nodesListGetNode(pFunc->pParameterList, 3));

  uint8_t resType = TSDB_DATA_TYPE_VARCHAR;
  if (strType.type == TSDB_DATA_TYPE_NCHAR || newType.type == TSDB_DATA_TYPE_NCHAR) {
    resType = TSDB_DATA_TYPE_NCHAR;
  }

  int32_t resBytes = TSDB_MAX_FIELD_LEN;
  if (IS_NULL_TYPE(strType.type) || IS_NULL_TYPE(newType.type)) {
    resBytes = VARSTR_HEADER_SIZE;
  } else {
    // The result holds at most the characters of str plus the characters of newstr.  An NCHAR parameter is
    // already declared at four bytes per character; only a VARCHAR parameter that is converted to UCS-4
    // (when the result is NCHAR) must be widened, the same way as in translateElt.  The result carries a
    // single length header, so sum the payloads and add the header once.
    int64_t payload = 0;
    for (int32_t i = 0; i < 2; ++i) {
      const SDataType* pType = (i == 0) ? &strType : &newType;
      int64_t          bytes = TMAX((int64_t)pType->bytes - VARSTR_HEADER_SIZE, 0);
      if (resType == TSDB_DATA_TYPE_NCHAR && pType->type != TSDB_DATA_TYPE_NCHAR) {
        bytes *= TSDB_NCHAR_SIZE;
      }
      payload += bytes;
    }
    resBytes = (int32_t)TMIN(payload + VARSTR_HEADER_SIZE, (int64_t)TSDB_MAX_FIELD_LEN);
  }

  pFunc->node.resType = (SDataType){.bytes = resBytes, .type = resType};
  return TSDB_CODE_SUCCESS;
}

// ELT(N, str1, str2, ...) returns one of its string parameters, so the type is NCHAR as soon as one of
// them is NCHAR.  When the result is NCHAR, a selected VARCHAR parameter is converted to UCS-4 at run
// time (up to four bytes per character), so its declared width must be scaled the same way as in
// translatePad/translateInsert.  The type therefore has to be settled before the widths are computed.
static int32_t translateElt(SFunctionNode* pFunc, char* pErrBuf, int32_t len) {
  FUNC_ERR_RET(validateParam(pFunc, pErrBuf, len));

  uint8_t resType = TSDB_DATA_TYPE_VARCHAR;
  int32_t resBytes = VARSTR_HEADER_SIZE;

  int32_t numOfParams = LIST_LENGTH(pFunc->pParameterList);
  for (int32_t i = 1; i < numOfParams; ++i) {
    SDataType dataType = *getSDataTypeFromNode(nodesListGetNode(pFunc->pParameterList, i));
    if (dataType.type == TSDB_DATA_TYPE_NCHAR) {
      resType = TSDB_DATA_TYPE_NCHAR;
    }
  }

  for (int32_t i = 1; i < numOfParams; ++i) {
    SDataType dataType = *getSDataTypeFromNode(nodesListGetNode(pFunc->pParameterList, i));
    if (IS_NULL_TYPE(dataType.type)) {
      continue;
    }
    int64_t width = dataType.bytes;
    if (resType == TSDB_DATA_TYPE_NCHAR && dataType.type != TSDB_DATA_TYPE_NCHAR) {
      width = ((int64_t)dataType.bytes - VARSTR_HEADER_SIZE) * TSDB_NCHAR_SIZE + VARSTR_HEADER_SIZE;
    }
    resBytes = (int32_t)TMAX((int64_t)resBytes, TMIN(width, (int64_t)TSDB_MAX_FIELD_LEN));
  }

  pFunc->node.resType = (SDataType){.bytes = resBytes, .type = resType};
  return TSDB_CODE_SUCCESS;
}

// __timestamp_scale(expr, target_precision): internal function for cross-precision TIMESTAMP scaling
static int32_t translateTimestampJoinKey(SFunctionNode* pFunc, char* pErrBuf,
                                       int32_t len) {
  FUNC_ERR_RET(validateParam(pFunc, pErrBuf, len));
  SValueNode* prec = (SValueNode*)nodesListGetNode(pFunc->pParameterList, 1);
  if (prec == NULL || nodeType(prec) != QUERY_NODE_VALUE || prec->isNull ||
      prec->datum.i < TSDB_TIME_PRECISION_MILLI ||
      prec->datum.i > TSDB_TIME_PRECISION_NANO) {
    return invaildFuncParaValueErrMsg(pErrBuf, len, pFunc->functionName);
  }
  pFunc->node.resType = (SDataType){.type = TSDB_DATA_TYPE_VARBINARY,
      .bytes = VARSTR_HEADER_SIZE + sizeof(int64_t) + sizeof(int32_t)};
  return TSDB_CODE_SUCCESS;
}

static int32_t translateTimestampScale(SFunctionNode* pFunc, char* pErrBuf, int32_t len) {
  FUNC_ERR_RET(validateParam(pFunc, pErrBuf, len));

  // TIMESTAMP expr, TINYINT target precision, optional BOOL range check.
  SNode* pPrecNode = nodesListGetNode(pFunc->pParameterList, 1);
  if (QUERY_NODE_VALUE != nodeType(pPrecNode)) {
    return buildFuncErrMsg(pErrBuf, len, TSDB_CODE_FUNC_FUNTION_PARA_TYPE,
                           "__timestamp_scale 2nd parameter must be a constant");
  }
  int8_t targetPrec = ((SValueNode*)pPrecNode)->datum.i;
  pFunc->node.resType = (SDataType){.bytes = tDataTypes[TSDB_DATA_TYPE_TIMESTAMP].bytes,
                                    .type = TSDB_DATA_TYPE_TIMESTAMP,
                                    .precision = targetPrec};
  return TSDB_CODE_SUCCESS;
}

static int32_t translateCast(SFunctionNode* pFunc, char* pErrBuf, int32_t len) {
  int32_t numOfParams = LIST_LENGTH(pFunc->pParameterList);
  if (numOfParams <= 0) {
    return invaildFuncParaNumErrMsg(pErrBuf, len, pFunc->functionName);
  }

  // The number of parameters has been limited by the syntax definition

  SExprNode* pPara0 = (SExprNode*)nodesListGetNode(pFunc->pParameterList, 0);
  uint8_t    para0Type = pPara0->resType.type;
  bool pendingBinaryLiteral = nodeType(pPara0) == QUERY_NODE_VALUE &&
                              (((SValueNode*)pPara0)->flag & VALUE_FLAG_BINARY_LITERAL) &&
                              !((SValueNode*)pPara0)->translate && ((SValueNode*)pPara0)->placeholderNo == 0;
  if (TSDB_DATA_TYPE_VARBINARY == para0Type && !pendingBinaryLiteral) {
    return invaildFuncParaTypeErrMsg(pErrBuf, len, pFunc->functionName);
  }

  // The function return type has been set during syntax parsing
  uint8_t para2Type = pFunc->node.resType.type;

  if (TSDB_DATA_TYPE_JSON == para2Type) {
    return buildFuncErrMsg(pErrBuf, len, TSDB_CODE_FUNC_FUNTION_ERROR,
                           "CAST function does not support casting to JSON type");
  }

  if (IS_STR_DATA_BLOB(para2Type)) {
    // TSDB_MAX_BLOB_LEN is the maximum on-disk BLOB size including BLOBSTR_HEADER_SIZE.
    pFunc->node.resType.bytes = TSDB_MAX_BLOB_LEN;
  } else {
    int32_t para2Bytes = pFunc->node.resType.bytes;
    if (IS_STR_DATA_TYPE(para2Type)) {
      para2Bytes -= VARSTR_HEADER_SIZE;
    }
    if (para2Bytes <= 0 || para2Bytes > TSDB_MAX_BINARY_LEN - VARSTR_HEADER_SIZE) {
      if (TSDB_DATA_TYPE_NCHAR == para2Type) {
        return buildFuncErrMsg(pErrBuf, len, TSDB_CODE_FUNC_FUNTION_ERROR,
                               "CAST function converted length should be in range (0, %d] NCHARS",
                               (TSDB_MAX_BINARY_LEN - VARSTR_HEADER_SIZE) / TSDB_NCHAR_SIZE);
      } else {
        return buildFuncErrMsg(pErrBuf, len, TSDB_CODE_FUNC_FUNTION_ERROR,
                               "CAST function converted length should be in range (0, %d] bytes",
                               TSDB_MAX_BINARY_LEN - VARSTR_HEADER_SIZE);
      }
    }
  }

  if (IS_TIMESTAMP_TYPE(para0Type) && IS_TIMESTAMP_TYPE(para2Type)) {
    pFunc->node.resType.precision = pPara0->resType.precision;
  }

  // String inputs use the database precision.
  uint8_t dbPrec = pFunc->node.resType.precision;
  int32_t code = addUint8Param(&pFunc->pParameterList, dbPrec);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }

  return TSDB_CODE_SUCCESS;
}

static int32_t translateToIso8601(SFunctionNode* pFunc, char* pErrBuf, int32_t len) {
  FUNC_ERR_RET(validateParam(pFunc, pErrBuf, len));
  int32_t numOfParams = LIST_LENGTH(pFunc->pParameterList);
  // param1
  if (numOfParams == 2) {
    SValueNode* pValue = (SValueNode*)nodesListGetNode(pFunc->pParameterList, 1);
    int32_t code = validateTimezoneValueNode(pValue, pErrBuf, len);
    if (code != TSDB_CODE_SUCCESS) {
      return code;
    }
  } else {
    /* inject connection timezone as ISO offset for TO_ISO8601 */
    int32_t code = addTimezoneNameParam(pFunc->pParameterList, pFunc->tz, true);
    if (code != TSDB_CODE_SUCCESS) {
      return code;
    }
  }

  // set result type
  pFunc->node.resType = (SDataType){.bytes = 64, .type = TSDB_DATA_TYPE_BINARY};
  return TSDB_CODE_SUCCESS;
}

static uint8_t timeInputPrecision(SFunctionNode* pFunc) {
  SNode* input = nodesListGetNode(pFunc->pParameterList, 0);
  SDataType* type = getSDataTypeFromNode(input);
  return IS_TIMESTAMP_TYPE(type->type) ? type->precision
                                       : pFunc->node.resType.precision;
}

static int32_t translateToUnixtimestamp(SFunctionNode* pFunc, char* pErrBuf, int32_t len) {
  FUNC_ERR_RET(validateParam(pFunc, pErrBuf, len));
  SNode* pParam = nodesListGetNode(pFunc->pParameterList, 0);
  // A source-less stream retains its statement clock as a TIMESTAMP expression.
  if (!pFunc->dual && QUERY_NODE_FUNCTION == nodeType(pParam)) {
    int32_t funcType = ((SFunctionNode*)pParam)->funcType;
    if (FUNCTION_TYPE_NOW == funcType || FUNCTION_TYPE_TODAY == funcType) {
      return invaildFuncParaTypeErrMsg(pErrBuf, len, pFunc->functionName);
    }
  }
  int32_t numOfParams = LIST_LENGTH(pFunc->pParameterList);
  int16_t resType = TSDB_DATA_TYPE_BIGINT;
  if (2 == numOfParams) {
    SValueNode* pValue = (SValueNode*)nodesListGetNode(pFunc->pParameterList, 1);
    if (pValue->datum.i == 1) {
      resType = TSDB_DATA_TYPE_TIMESTAMP;
    } else if (pValue->datum.i == 0) {
      resType = TSDB_DATA_TYPE_BIGINT;
    } else {
      return buildFuncErrMsg(pErrBuf, len, TSDB_CODE_FUNC_FUNTION_ERROR,
                             "TO_UNIXTIMESTAMP function second parameter should be 0/1");
    }
  }

  // add database precision as param
  uint8_t dbPrec = pFunc->node.resType.precision;
  // When returning TIMESTAMP (2nd arg == 1), string inputs are parsed at
  // dbPrec while TIMESTAMP inputs pass through untouched at their own
  // precision.
  uint8_t resPrec = (resType == TSDB_DATA_TYPE_TIMESTAMP) ? timeInputPrecision(pFunc) : 0;
  int32_t code = addUint8Param(&pFunc->pParameterList, dbPrec);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }

  pFunc->node.resType = (SDataType){.bytes = tDataTypes[resType].bytes, .type = resType, .precision = resPrec};
  return TSDB_CODE_SUCCESS;
}

static int32_t translateToTimestamp(SFunctionNode* pFunc, char* pErrBuf, int32_t len) {
  FUNC_ERR_RET(validateParam(pFunc, pErrBuf, len));
  uint8_t precision = pFunc->node.resType.precision;
  pFunc->node.resType =
      (SDataType){.bytes = tDataTypes[TSDB_DATA_TYPE_TIMESTAMP].bytes,
                  .type = TSDB_DATA_TYPE_TIMESTAMP,
                  .precision = precision};
  return TSDB_CODE_SUCCESS;
}

/*
 * Emit a unified 7-parameter layout for TIMETRUNCATE so that all
 * downstream consumers (sclfunc, hash join, merge join) can use
 * fixed indices:
 *
 *   [0] ts            -  the timestamp expression
 *   [1] unit          -  truncation interval (ticks)
 *   [2] use_curr_tz   -  integer 0 or 1
 *   [3] precision     -  database time precision
 *   [4] tz_name       -  timezone IANA name / offset string
 *   [5] fdow          -  firstDayOfWeek (0-6)
 *   [6] unitCh        -  unit character (n/y/w/d/...)
 */
static int32_t translateTimeTruncate(SFunctionNode* pFunc, char* pErrBuf, int32_t len) {
  FUNC_ERR_RET(validateParam(pFunc, pErrBuf, len));
  int32_t numOfParams = LIST_LENGTH(pFunc->pParameterList);

  bool   hasStringTz = false;
  SNode* pSavedTzNode = NULL;   /* saved user timezone node for re-insertion */

  if (numOfParams == 3) {
    SValueNode* pValue = (SValueNode*)nodesListGetNode(pFunc->pParameterList, 2);
    if (TSDB_DATA_TYPE_BINARY == pValue->node.resType.type) {
      int32_t code = validateTimezoneValueNode(pValue, pErrBuf, len);
      if (code != TSDB_CODE_SUCCESS) {
        return code;
      }
      hasStringTz = true;
      /*
       * Save the user timezone node from position 2 and replace it
       * with use_curr_tz=1 so position 2 is always the integer flag.
       * The saved node will be re-appended at position 4 (tz_name).
       */
      SListCell* pCell = nodesListGetCell(pFunc->pParameterList, 2);
      pSavedTzNode = pCell->pNode;

      SValueNode* pNewVal = NULL;
      code = nodesMakeNode(QUERY_NODE_VALUE, (SNode**)&pNewVal);
      if (pNewVal == NULL) {
        return code;
      }
      pNewVal->literal = NULL;
      pNewVal->translate = true;
      pNewVal->notReserved = true;
      pNewVal->node.resType.type = TSDB_DATA_TYPE_TINYINT;
      pNewVal->node.resType.bytes = tDataTypes[TSDB_DATA_TYPE_TINYINT].bytes;
      pNewVal->datum.i = 1;
      pNewVal->typeData = 1;
      pCell->pNode = (SNode*)pNewVal;
    } else if (IS_INTEGER_TYPE(pValue->node.resType.type)) {
      /* integer 0/1  -  validate value */
      if (pValue->datum.i != 0 && pValue->datum.i != 1) {
        return buildFuncErrMsg(pErrBuf, len, TSDB_CODE_FUNC_FUNTION_ERROR,
                               "TIMETRUNCATE third parameter should be 0/1 or a timezone string");
      }
    } else {
      return buildFuncErrMsg(pErrBuf, len, TSDB_CODE_FUNC_FUNTION_ERROR,
                             "TIMETRUNCATE third parameter should be 0/1 or a timezone string");
    }
  }

  /* [2] use_curr_tz  -  when user provided only 2 params, default to 1 */
  int32_t code = TSDB_CODE_SUCCESS;
  if (numOfParams == 2) {
    code = addUint8Param(&pFunc->pParameterList, 1);
    if (code != TSDB_CODE_SUCCESS) {
      nodesDestroyNode(pSavedTzNode);
      return code;
    }
  }

  /* [3] precision */
  uint8_t dbPrec = pFunc->node.resType.precision;
  code = addUint8Param(&pFunc->pParameterList, dbPrec);
  if (code != TSDB_CODE_SUCCESS) {
    nodesDestroyNode(pSavedTzNode);
    return code;
  }

  /* [4] tz_name  -  re-use saved user string or inject connection timezone */
  if (hasStringTz && pSavedTzNode != NULL) {
    code = nodesListMakeAppend(&pFunc->pParameterList, pSavedTzNode);
    if (code != TSDB_CODE_SUCCESS) {
      nodesDestroyNode(pSavedTzNode);
      return code;
    }
    pSavedTzNode = NULL;  /* ownership transferred to list */
  } else {
    code = addTimezoneNameParam(pFunc->pParameterList, pFunc->tz, false);
    if (code != TSDB_CODE_SUCCESS) {
      return code;
    }
  }

  /* [5] fdow  -  firstDayOfWeek (0-6) */
  code = addUint8Param(&pFunc->pParameterList, (uint8_t)pFunc->firstDayOfWeek);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }

  /* [6] unitCh  -  unit character for calendar-unit detection */
  {
    SValueNode* pUnitNode = (SValueNode*)nodesListGetNode(pFunc->pParameterList, 1);
    uint8_t unitCh = (uint8_t)(pUnitNode != NULL ? (uint8_t)pUnitNode->unit : 0);
    code = addUint8Param(&pFunc->pParameterList, unitCh);
    if (code != TSDB_CODE_SUCCESS) {
      return code;
    }
  }

  /*
   * TIMETRUNCATE preserves the timestamp precision of the surrounding query
   * context.  The runtime receives the same precision in parameter[3], and the
   * expression metadata must stay aligned with it so result decoders do not
   * misinterpret the returned epoch unit.
   */
  pFunc->node.resType = (SDataType){.bytes = tDataTypes[TSDB_DATA_TYPE_TIMESTAMP].bytes,
                                    .type = TSDB_DATA_TYPE_TIMESTAMP,
                                    .precision = dbPrec};
  return TSDB_CODE_SUCCESS;
}

static int32_t translateAddPrecOutBigint(SFunctionNode* pFunc, char* pErrBuf, int32_t len) {
  FUNC_ERR_RET(validateParam(pFunc, pErrBuf, len));

  uint8_t precision = pFunc->funcType == FUNCTION_TYPE_TIMEDIFF
                          ? pFunc->node.resType.precision
                          : timeInputPrecision(pFunc);
  int32_t code = addUint8Param(&pFunc->pParameterList, precision);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }

  pFunc->node.resType = (SDataType){.bytes = tDataTypes[TSDB_DATA_TYPE_BIGINT].bytes, .type = TSDB_DATA_TYPE_BIGINT};
  return TSDB_CODE_SUCCESS;
}

static int32_t translateToJson(SFunctionNode* pFunc, char* pErrBuf, int32_t len) {
  FUNC_ERR_RET(validateParam(pFunc, pErrBuf, len));
  SNode* pParam = nodesListGetNode(pFunc->pParameterList, 0);
  if (NULL != pParam && QUERY_NODE_REMOTE_VALUE == nodeType(pParam)) {
    return invaildFuncParaTypeErrMsg(pErrBuf, len, pFunc->functionName);
  }
  pFunc->node.resType = (SDataType){.bytes = tDataTypes[TSDB_DATA_TYPE_JSON].bytes, .type = TSDB_DATA_TYPE_JSON};
  return TSDB_CODE_SUCCESS;
}

static int32_t translateOutGeom(SFunctionNode* pFunc, char* pErrBuf, int32_t len) {
  FUNC_ERR_RET(validateParam(pFunc, pErrBuf, len));
  SDataType dt = *getSDataTypeFromNode(nodesListGetNode(pFunc->pParameterList, 0));
  pFunc->node.resType = (SDataType){.bytes = dt.bytes, .type = TSDB_DATA_TYPE_GEOMETRY};

  return TSDB_CODE_SUCCESS;
}

static int32_t translateInGeomOutStr(SFunctionNode* pFunc, char* pErrBuf, int32_t len) {
  FUNC_ERR_RET(validateParam(pFunc, pErrBuf, len));
  SDataType dt = *getSDataTypeFromNode(nodesListGetNode(pFunc->pParameterList, 0));
  pFunc->node.resType = (SDataType){.bytes = dt.bytes, .type = TSDB_DATA_TYPE_VARCHAR};

  return TSDB_CODE_SUCCESS;
}

static int32_t translateIn2GeomOutBool(SFunctionNode* pFunc, char* pErrBuf, int32_t len) {
  FUNC_ERR_RET(validateParam(pFunc, pErrBuf, len));
  pFunc->node.resType = (SDataType){.bytes = tDataTypes[TSDB_DATA_TYPE_BOOL].bytes, .type = TSDB_DATA_TYPE_BOOL};

  return TSDB_CODE_SUCCESS;
}

static int32_t translateSelectValue(SFunctionNode* pFunc, char* pErrBuf, int32_t len) {
  int32_t numOfParams = LIST_LENGTH(pFunc->pParameterList);
  if (numOfParams <= 0) {
    return invaildFuncParaNumErrMsg(pErrBuf, len, pFunc->functionName);
  }

  pFunc->node.resType = ((SExprNode*)nodesListGetNode(pFunc->pParameterList, 0))->resType;
  return TSDB_CODE_SUCCESS;
}

static int32_t translateHasNull(SFunctionNode* pFunc, char* pErrBuf, int32_t len) {
  pFunc->node.resType = (SDataType){.bytes = tDataTypes[TSDB_DATA_TYPE_BOOL].bytes, .type = TSDB_DATA_TYPE_BOOL};
  return TSDB_CODE_SUCCESS;
}

static int32_t translateBlockDistFunc(SFunctionNode* pFunc, char* pErrBuf, int32_t len) {
  pFunc->node.resType = (SDataType){.bytes = 128, .type = TSDB_DATA_TYPE_VARCHAR};
  return TSDB_CODE_SUCCESS;
}

static bool getBlockDistFuncEnv(SFunctionNode* UNUSED_PARAM(pFunc), SFuncExecEnv* pEnv) {
  pEnv->calcMemSize = sizeof(STableBlockDistInfo);
  return true;
}
static bool getBlockDBUsageFuncEnv(SFunctionNode* UNUSED_PARAM(pFunc), SFuncExecEnv* pEnv) {
  pEnv->calcMemSize = sizeof(SDBBlockUsageInfo);
  return true;
}

static int32_t translateGroupKey(SFunctionNode* pFunc, char* pErrBuf, int32_t len) {
  if (1 != LIST_LENGTH(pFunc->pParameterList)) {
    return TSDB_CODE_SUCCESS;
  }
  pFunc->node.resType = *getSDataTypeFromNode(nodesListGetNode(pFunc->pParameterList, 0));
  return TSDB_CODE_SUCCESS;
}

static int32_t translateServerStatusFunc(SFunctionNode* pFunc, char* pErrBuf, int32_t len) {
  pFunc->node.resType = (SDataType){.bytes = tDataTypes[TSDB_DATA_TYPE_INT].bytes, .type = TSDB_DATA_TYPE_INT};
  return TSDB_CODE_SUCCESS;
}

static int32_t translateTagsPseudoColumn(SFunctionNode* pFunc, char* pErrBuf, int32_t len) {
  // The _tags pseudo-column will be expanded to the actual tags on the client side
  return TSDB_CODE_SUCCESS;
}

static int32_t translateToChar(SFunctionNode* pFunc, char* pErrBuf, int32_t len) {
  FUNC_ERR_RET(validateParam(pFunc, pErrBuf, len));
  int32_t numOfParams = LIST_LENGTH(pFunc->pParameterList);
  if (numOfParams == 3) {
    SValueNode* pValue = (SValueNode*)nodesListGetNode(pFunc->pParameterList, 2);
    int32_t code = validateTimezoneValueNode(pValue, pErrBuf, len);
    if (code != TSDB_CODE_SUCCESS) {
      return code;
    }
  } else {
    // Keep the session name if its display mapping is unavailable.
    int32_t code = addTimezoneNameParamEx(pFunc->pParameterList,
                                          pFunc->tz, false, pFunc->tzName);
    if (code != TSDB_CODE_SUCCESS) {
      return code;
    }
  }
  /* when numOfParams == 2 (no explicit tz), scalar layer uses pInput->tz directly */
  pFunc->node.resType = (SDataType){.bytes = 4096, .type = TSDB_DATA_TYPE_BINARY};
  return TSDB_CODE_SUCCESS;
}

// MySQL FORMAT(X, D[, locale]) translation.
// D is normalized at runtime (negative -> 0, >30 -> 30, non-integer rounded),
// so only the locale constant is rejected here.
static int32_t translateMySqlFormat(SFunctionNode* pFunc, char* pErrBuf, int32_t len) {
  FUNC_ERR_RET(validateParam(pFunc, pErrBuf, len));
  int32_t numOfParams = LIST_LENGTH(pFunc->pParameterList);
  if (numOfParams == 3) {
    SNode* pNode = nodesListGetNode(pFunc->pParameterList, 2);
    if (nodeType(pNode) == QUERY_NODE_VALUE) {
      SValueNode* pValue = (SValueNode*)pNode;
      // NULL locale falls back to en_US at runtime. A placeholder is not a
      // locale yet (placeholderNo != 0), so it must not be validated here.
      // NCHAR constants are UCS4; runtime converts them. Only BINARY constants
      // are checked, and only when the whole name fits FORMAT_LOCALE_BUF.
      if (pValue->placeholderNo == 0 && !pValue->isNull && pValue->datum.p != NULL &&
          (pValue->node.resType.type == TSDB_DATA_TYPE_BINARY || pValue->node.resType.type == TSDB_DATA_TYPE_VARCHAR)) {
        int32_t localeLen = (int32_t)varDataLen(pValue->datum.p);
        if (localeLen >= FORMAT_LOCALE_BUF) {
          return buildFuncErrMsg(pErrBuf, len, TSDB_CODE_FUNC_FUNTION_PARA_VALUE, "locale name length %d exceeds %d",
                                 localeLen, FORMAT_LOCALE_BUF - 1);
        }
        char locale[FORMAT_LOCALE_BUF] = {0};
        (void)memcpy(locale, varDataVal(pValue->datum.p), (size_t)localeLen);
        locale[localeLen] = '\0';
        if (!formatLocaleSupported(locale)) {
          return buildFuncErrMsg(pErrBuf, len, TSDB_CODE_FUNC_FUNTION_PARA_VALUE, "Unknown locale: '%s'", locale);
        }
      }
    }
  }
  // Content length only. calcSchemaBytesFromTypeBytes adds the varstr header.
  // 4096 was the TO_CHAR width and inflated projection rowSize for no reason:
  // the longest published string is FORMAT_OUT_CONTENT bytes.
  pFunc->node.resType = (SDataType){.bytes = FORMAT_OUT_CONTENT, .type = TSDB_DATA_TYPE_BINARY};
  return TSDB_CODE_SUCCESS;
}

static int32_t translateOutVarchar(SFunctionNode* pFunc, char* pErrBuf, int32_t len) {
  FUNC_ERR_RET(validateParam(pFunc, pErrBuf, len));
  int32_t bytes = 0;
  switch (pFunc->funcType) {
    case FUNCTION_TYPE_MD5:
      bytes = MD5_OUTPUT_LEN + VARSTR_HEADER_SIZE;
      break;
    case FUNCTION_TYPE_SHA1:
      bytes = SHA1_OUTPUT_LEN + VARSTR_HEADER_SIZE;
      break;
    case FUNCTION_TYPE_SHA2:
      bytes = SHA2_OUTPUT_LEN + VARSTR_HEADER_SIZE;
      break;
    case FUNCTION_TYPE_USER:
    case FUNCTION_TYPE_CURRENT_USER:
      bytes = TSDB_USER_LEN;
      break;
    case FUNCTION_TYPE_SERVER_VERSION:
    case FUNCTION_TYPE_CLIENT_VERSION:
      bytes = TSDB_VERSION_LEN;
      break;
    case FUNCTION_TYPE_DATABASE:
      bytes = TSDB_DB_NAME_LEN;
      break;
    case FUNCTION_TYPE_BLOCK_DIST:
    case FUNCTION_TYPE_BLOCK_DIST_INFO:
      bytes = sizeof(STableBlockDistInfo);
      break;
    case FUNCTION_TYPE_OCT:
      // UINT64_MAX renders as 22 octal digits; the bound is fixed, not input-derived.
      bytes = OCT_MAX_DIGITS + VARSTR_HEADER_SIZE;
      break;
    case FUNCTION_TYPE_CONV:
      // CONV renders at most 64 binary digits plus a '-' sign when to_base is
      // negative; reuse the shared bound so the declared VARCHAR width always
      // matches the buffer bound used in sclfunc.c.
      bytes = CONV_MAX_OUTPUT_LEN + VARSTR_HEADER_SIZE;
      break;
    case FUNCTION_TYPE_TO_CHAR:
    case FUNCTION_TYPE_DATE:
      bytes = 4096;
      break;
    case FUNCTION_TYPE_HYPERLOGLOG_STATE_MERGE:
    case FUNCTION_TYPE_HYPERLOGLOG_PARTIAL:
    case FUNCTION_TYPE_HYPERLOGLOG_STATE:
      bytes = getHistogramInfoSize() + VARSTR_HEADER_SIZE;
      break;
    case FUNCTION_TYPE_SPREAD_PARTIAL:
    case FUNCTION_TYPE_SPREAD_STATE:
    case FUNCTION_TYPE_SPREAD_STATE_MERGE:
      bytes = getSpreadInfoSize() + VARSTR_HEADER_SIZE;
      break;
    case FUNCTION_TYPE_APERCENTILE_PARTIAL:
      bytes = getApercentileMaxSize() + VARSTR_HEADER_SIZE;
      break;
    case FUNCTION_TYPE_STD_STATE:
    case FUNCTION_TYPE_STD_STATE_MERGE:
    case FUNCTION_TYPE_STD_PARTIAL:
      bytes = getStdInfoSize() + VARSTR_HEADER_SIZE;
      break;
    case FUNCTION_TYPE_CORR_MERGE:
    case FUNCTION_TYPE_CORR_PARTIAL:
      bytes = getCorrInfoSize() + VARSTR_HEADER_SIZE;
      break;
    case FUNCTION_TYPE_AVG_PARTIAL:
    case FUNCTION_TYPE_AVG_STATE:
      pFunc->srcFuncInputType = ((SExprNode*)pFunc->pParameterList->pHead->pNode)->resType;
      bytes = getAvgInfoSize(pFunc) + VARSTR_HEADER_SIZE;
      break;
    case FUNCTION_TYPE_AVG_STATE_MERGE:
      if (pFunc->pSrcFuncRef) pFunc->srcFuncInputType = pFunc->pSrcFuncRef->srcFuncInputType;
      bytes = getAvgInfoSize(pFunc) + VARSTR_HEADER_SIZE;
      break;
    case FUNCTION_TYPE_HISTOGRAM_PARTIAL:
      bytes = getHistogramInfoSize() + VARSTR_HEADER_SIZE;
      break;
    case FUNCTION_TYPE_HISTOGRAM:
    case FUNCTION_TYPE_HISTOGRAM_MERGE:
      bytes = 512;
      break;
    case FUNCTION_TYPE_LEASTSQUARES:
      bytes = LEASTSQUARES_BUFF_LENGTH;
      break;
    case FUNCTION_TYPE_TBNAME:
      bytes = TSDB_TABLE_FNAME_LEN - 1 + VARSTR_HEADER_SIZE;
      break;
    case FUNCTION_TYPE_TIMEZONE: {
      // Match timezoneFunction(), which re-renders the display at the current instant.
      const char* tzName = tsTimezoneStr;
      bool        known = true;
      if (pFunc->tz != NULL) {
        tzName = (char*)taosHashGet(pTimezoneNameMap, &pFunc->tz, sizeof(timezone_t));
        if (tzName == NULL) {
          tzName = TZ_UNKNOWN;
          known = false;
        }
      }
      char refreshed[TD_TIMEZONE_LEN] = {0};
      if (known && taosRefreshTimezoneStr(tzName, pFunc->tz, refreshed) == TSDB_CODE_SUCCESS) {
        tzName = refreshed;
      }
      bytes = strlen(tzName) + VARSTR_HEADER_SIZE;
      break;
    }
    case FUNCTION_TYPE_IRATE_PARTIAL:
      bytes = getIrateInfoSize((pFunc->hasPk) ? pFunc->pkBytes : 0) + VARSTR_HEADER_SIZE;
      break;
    case FUNCTION_TYPE_FIRST_PARTIAL:
    case FUNCTION_TYPE_LAST_PARTIAL:
    case FUNCTION_TYPE_FIRST_STATE:
    case FUNCTION_TYPE_LAST_STATE: {
      SDataType* pParamDt = getSDataTypeFromNode(nodesListGetNode(pFunc->pParameterList, 0));
      bytes = getFirstLastInfoSize(getMaxValueBytes(pParamDt->type, pParamDt->bytes),
                                   (pFunc->hasPk) ? pFunc->pkBytes : 0) +
              VARSTR_HEADER_SIZE;
      break;
    }
    case FUNCTION_TYPE_FIRST_STATE_MERGE:
    case FUNCTION_TYPE_LAST_STATE_MERGE:
      bytes = getSDataTypeFromNode(nodesListGetNode(pFunc->pParameterList, 0))->bytes;
      break;
    case FUNCTION_TYPE_DB_USAGE:
    case FUNCTION_TYPE_DB_USAGE_INFO:
      bytes = 128;
      break;
    default:
      bytes = 0;
      break;
  }
  pFunc->node.resType = (SDataType){.bytes = bytes, .type = TSDB_DATA_TYPE_VARCHAR};
  return TSDB_CODE_SUCCESS;
}

static int32_t invalidColsFunction(SFunctionNode* pFunc, char* pErrBuf, int32_t len) {
  return TSDB_CODE_PAR_INVALID_COLS_FUNCTION;
}

static int32_t translateHistogramImpl(SFunctionNode* pFunc, char* pErrBuf, int32_t len) {
  FUNC_ERR_RET(validateParam(pFunc, pErrBuf, len));
  int32_t numOfParams = LIST_LENGTH(pFunc->pParameterList);
  int8_t  binType;
  char*   binDesc;
  SListCell* pParameterCell = nodesListGetCell(pFunc->pParameterList, 1);
  for (int32_t i = 1; i < numOfParams;
       ++i, pParameterCell = (NULL != pParameterCell ? pParameterCell->pNext : NULL)) {
    SValueNode* pValue = (SValueNode*)(NULL != pParameterCell ? pParameterCell->pNode : NULL);
    if (i == 1) {
      binType = validateHistogramBinType(varDataVal(pValue->datum.p));
      if (binType == UNKNOWN_BIN) {
        return buildFuncErrMsg(pErrBuf, len, TSDB_CODE_FUNC_FUNTION_ERROR,
                               "HISTOGRAM function binType parameter should be "
                               "\"user_input\", \"log_bin\" or \"linear_bin\"");
      }
    }

    if (i == 2) {
      char errMsg[128] = {0};
      binDesc = varDataVal(pValue->datum.p);
      if (TSDB_CODE_SUCCESS != validateHistogramBinDesc(binDesc, binType, errMsg, (int32_t)sizeof(errMsg))) {
        return buildFuncErrMsg(pErrBuf, len, TSDB_CODE_FUNC_FUNTION_ERROR, errMsg);
      }
    }
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t translateHitogram(SFunctionNode* pFunc, char* pErrBuf, int32_t len) {
  FUNC_ERR_RET(translateHistogramImpl(pFunc, pErrBuf, len));
  pFunc->node.resType = (SDataType){.bytes = 512, .type = TSDB_DATA_TYPE_BINARY};
  return TSDB_CODE_SUCCESS;
}
static int32_t translateHistogramPartial(SFunctionNode* pFunc, char* pErrBuf, int32_t len) {
  FUNC_ERR_RET(translateHistogramImpl(pFunc, pErrBuf, len));
  pFunc->node.resType =
      (SDataType){.bytes = getHistogramInfoSize() + VARSTR_HEADER_SIZE, .type = TSDB_DATA_TYPE_BINARY};
  return TSDB_CODE_SUCCESS;
}

#define NUMERIC_TO_STRINGS_LEN 25
static int32_t translateGreatestleast(SFunctionNode* pFunc, char* pErrBuf, int32_t len) {
  FUNC_ERR_RET(validateParam(pFunc, pErrBuf, len));

  bool mixTypeToStrings = tsCompareAsStrInGreatest;
  bool ignoreNull = tsIgnoreNullInGreatest;

  SDataType res = {.type = 0};
  bool      resInit = false;
  int32_t   nullLitCount = 0;
  uint8_t   tsPrecision = 0;
  bool      hasTimestampArg = false;
  SNode* pParameterNode = NULL;
  FOREACH(pParameterNode, pFunc->pParameterList) {
    SDataType* para = getSDataTypeFromNode(pParameterNode);

    if (IS_NULL_TYPE(para->type)) {
      if (ignoreNull) {
        // Skip NULL literal params from result-type derivation; they are also
        // ignored at runtime in greatestLeastImpl/vectorCompareAndSelect.
        nullLitCount++;
        continue;
      }
      res.type = TSDB_DATA_TYPE_NULL;
      res.bytes = tDataTypes[TSDB_DATA_TYPE_NULL].bytes;
      break;
    }

    if (TSDB_DATA_TYPE_TIMESTAMP == para->type) {
      tsPrecision = hasTimestampArg ? TMAX(tsPrecision, para->precision) : para->precision;
      hasTimestampArg = true;
    }

    if (!resInit) {
      res.type = para->type;
      res.bytes = para->bytes;
      res.precision = para->precision;
      resInit = true;
      continue;
    }

    if (IS_MATHABLE_TYPE(para->type)) {
      if (res.type == para->type) {
        continue;
      } else if (IS_MATHABLE_TYPE(res.type) || !mixTypeToStrings) {
        int32_t resType = vectorGetConvertType(res.type, para->type);
        res.type = resType == 0 ? res.type : resType;
        res.bytes = tDataTypes[res.type].bytes;
      } else {
        // last res is strings, para is numeric and mixTypeToStrings is true
        res.bytes = TMAX(res.bytes, NUMERIC_TO_STRINGS_LEN);
      }
    } else {
      if (IS_COMPARE_STR_DATA_TYPE(res.type)) {
        int32_t resType = vectorGetConvertType(res.type, para->type);
        res.type = resType == 0 ? res.type : resType;
        res.bytes = TMAX(res.bytes, para->bytes);
      } else if (mixTypeToStrings) {
        // last res is numeric, para is string, and mixTypeToStrings is true
        res.type = para->type;
        res.bytes = TMAX(para->bytes, NUMERIC_TO_STRINGS_LEN);
      } else {
        // last res is numeric, para is string, and mixTypeToStrings is false
        int32_t resType = vectorGetConvertType(res.type, para->type);
        res.type = resType == 0 ? res.type : resType;
        res.bytes = tDataTypes[resType].bytes;
      }
    }
  }
  // ignoreNullInGreatest=1: if every param was a NULL literal the output is
  // still NULL type (matches default behavior; FS section 4.5).
  if (ignoreNull && !resInit && nullLitCount > 0) {
    res.type = TSDB_DATA_TYPE_NULL;
    res.bytes = tDataTypes[TSDB_DATA_TYPE_NULL].bytes;
  }
  if (TSDB_DATA_TYPE_TIMESTAMP == res.type && hasTimestampArg) {
    /*
     * GREATEST/LEAST returns one of the input timestamp values.  When multiple
     * timestamp precisions participate, the result metadata must preserve the
     * widest precision so downstream decoders interpret the raw epoch unit
     * correctly.
     */
    res.precision = tsPrecision;
  }
  pFunc->node.resType = res;

  // tsIgnoreNullInGreatest is a CFG_SCOPE_CLIENT flag, so the runtime
  // (which executes per-vnode) must receive its value via the param list.
  // The flag is appended as a trailing TINYINT and stripped at runtime by
  // greatestLeastImpl.  Mirrors the addUint8Param pattern used by trim,
  // translateDate, and similar builtins.
  FUNC_ERR_RET(addUint8Param(&pFunc->pParameterList, ignoreNull ? 1 : 0));
  return TSDB_CODE_SUCCESS;
}

static int32_t translateDate(SFunctionNode* pFunc, char* pErrBuf, int32_t len) {
  FUNC_ERR_RET(validateParam(pFunc, pErrBuf, len));

  int32_t code = addUint8Param(&pFunc->pParameterList,
                               timeInputPrecision(pFunc));
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }

  int32_t bytes = 4096;
  pFunc->node.resType = (SDataType){.bytes = bytes, .type = TSDB_DATA_TYPE_VARCHAR};
  return TSDB_CODE_SUCCESS;
}

static int32_t translateTime(SFunctionNode* pFunc, char* pErrBuf, int32_t len) {
  // TIME(expr): extract time part from datetime/time expression and return VARCHAR.
  // Reuse DATE()'s input validation and precision propagation to keep behavior consistent.
  FUNC_ERR_RET(validateParam(pFunc, pErrBuf, len));

  int32_t code = addUint8Param(&pFunc->pParameterList,
                               timeInputPrecision(pFunc));
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }

  // Hours are restricted to 00..23, so the widest result is "HH:MM:SS.ffffff" (15 bytes).
  // Keep 32 bytes to cover VARSTR_HEADER_SIZE, NUL terminator and future headroom.
  int32_t bytes = 32;
  pFunc->node.resType = (SDataType){.bytes = bytes, .type = TSDB_DATA_TYPE_VARCHAR};
  return TSDB_CODE_SUCCESS;
}

static bool mysqlTimeStringType(int8_t type) {
  return type == TSDB_DATA_TYPE_VARCHAR || type == TSDB_DATA_TYPE_BINARY ||
         type == TSDB_DATA_TYPE_NCHAR || type == TSDB_DATA_TYPE_NULL;
}

// EXTRACT accepts all twenty units. The word table lives in tmysqltime.c, shared with the executor.
static bool mysqlTimeUnitValid(const char* unit) {
  return tMysqlParseTimeUnit(unit) != MYSQL_UNIT_INVALID;
}

static bool mysqlGetFormatTypeValid(const char* type) {
  if (type == NULL) return false;
  return strcasecmp(type, "DATE") == 0 || strcasecmp(type, "TIME") == 0 ||
         strcasecmp(type, "DATETIME") == 0 || strcasecmp(type, "TIMESTAMP") == 0;
}

static int32_t mysqlTimeFormatBytes(SNode* format) {
  if (nodeType(format) != QUERY_NODE_VALUE) return MYSQL_TIME_MAX_FORMAT_RESULT_BYTES;
  SValueNode* value = (SValueNode*)format;
  // A bound format may change on the next execution of a prepared statement.
  if (value->placeholderNo > 0) return MYSQL_TIME_MAX_FORMAT_RESULT_BYTES;
  if (value->isNull || value->node.resType.type == TSDB_DATA_TYPE_NULL) return 1;
  if (value->datum.p == NULL) return MYSQL_TIME_MAX_FORMAT_RESULT_BYTES;

  // Each two format bytes expand to at most eleven result bytes (%r).
  // NCHAR's UCS-4 storage length also bounds the converted format byte length.
  int32_t bytes = TMIN(varDataLen(value->datum.p), MYSQL_TIME_MAX_TEXT_BYTES);
  return TMAX(1, (bytes / 2) * 11 + bytes % 2);
}

// The nine units of TIMESTAMPDIFF / TIMESTAMPADD. The parser has already upper-cased the unit word and removed
// an SQL_TSI_ prefix (rewriteMysqlTimeUnitParam in parAstCreater.c).
static bool mysqlTimeStampUnitValid(const char* unit) {
  // Same table as the executor (sclmysqltime.c), so translation and execution cannot disagree.
  return tMysqlParseTimeStampUnit(unit) != MYSQL_UNIT_INVALID;
}

static int32_t translateMySqlPeriod(SFunctionNode* pFunc, char* pErrBuf, int32_t len) {
  FUNC_ERR_RET(validateParam(pFunc, pErrBuf, len));
  pFunc->node.resType = (SDataType){.type = TSDB_DATA_TYPE_BIGINT, .bytes = tDataTypes[TSDB_DATA_TYPE_BIGINT].bytes};
  return TSDB_CODE_SUCCESS;
}

static int32_t translateMySqlTime(SFunctionNode* pFunc, char* pErrBuf, int32_t len) {
  int32_t op = pFunc->funcType - FUNCTION_TYPE_MYSQL_CURDATE;
  int32_t count = LIST_LENGTH(pFunc->pParameterList);
  if ((pFunc->funcType == FUNCTION_TYPE_MYSQL_DATE_ADD || pFunc->funcType == FUNCTION_TYPE_MYSQL_DATE_SUB) &&
      count == 2) {
    return buildFuncErrMsg(pErrBuf, len, TSDB_CODE_PAR_SYNTAX_ERROR, "Invalid parameter syntax : %s",
                           pFunc->functionName);
  }
  if (pFunc->funcType == FUNCTION_TYPE_MYSQL_GET_FORMAT && count == 2) {
    SNode* arg = nodesListGetNode(pFunc->pParameterList, 0);
    SValueNode* type = nodeType(arg) == QUERY_NODE_VALUE ? (SValueNode*)arg : NULL;
    if (type == NULL || type->isNull || type->placeholderNo > 0 || !type->notReserved ||
        !mysqlGetFormatTypeValid(type->literal)) {
      return buildFuncErrMsg(pErrBuf, len, TSDB_CODE_PAR_SYNTAX_ERROR, "Invalid parameter syntax : %s",
                             pFunc->functionName);
    }
    type->notReserved = false;
  }
  // Share the declared type/arity contract with deserialized-plan validation.
  FUNC_ERR_RET(validateParam(pFunc, pErrBuf, len));
  for (int32_t i = 0; i < count; ++i) {
    SNode* arg = nodesListGetNode(pFunc->pParameterList, i);
    bool valid = true;
    bool valueError = false;
    if (pFunc->funcType == FUNCTION_TYPE_MYSQL_CURTIME ||
        pFunc->funcType == FUNCTION_TYPE_MYSQL_CURRENT_TIME ||
        pFunc->funcType == FUNCTION_TYPE_MYSQL_CURRENT_TIMESTAMP) {
      // Keep the released behavior: a bound placeholder is still accepted here.
      valid = nodeType(arg) == QUERY_NODE_VALUE && ((SValueNode*)arg)->datum.i >= 0 &&
              ((SValueNode*)arg)->datum.i <= 6;
    } else if (pFunc->funcType == FUNCTION_TYPE_MYSQL_EXTRACT && i == 0) {
      valid = nodeType(arg) == QUERY_NODE_VALUE &&
              mysqlTimeUnitValid(((SValueNode*)arg)->literal);
    } else if ((pFunc->funcType == FUNCTION_TYPE_MYSQL_TIMESTAMPDIFF ||
                pFunc->funcType == FUNCTION_TYPE_MYSQL_TIMESTAMPADD) && i == 0) {
      // A word that is not a unit is a value error; anything that is not a unit constant is a type error.
      if (nodeType(arg) != QUERY_NODE_VALUE) return invaildFuncParaTypeErrMsg(pErrBuf, len, pFunc->functionName);
      if (!mysqlTimeStampUnitValid(((SValueNode*)arg)->literal)) {
        return invaildFuncParaValueErrMsg(pErrBuf, len, pFunc->functionName);
      }
    } else if ((pFunc->funcType == FUNCTION_TYPE_MYSQL_DATE_ADD ||
                pFunc->funcType == FUNCTION_TYPE_MYSQL_DATE_SUB ||
                pFunc->funcType == FUNCTION_TYPE_MYSQL_SUBDATE) &&
               count == 3 && i == 2) {
      valid = nodeType(arg) == QUERY_NODE_VALUE && ((SValueNode*)arg)->literal != NULL &&
              mysqlTimeUnitValid(((SValueNode*)arg)->literal);
      valueError = !valid;
    }
    if (!valid) {
      return valueError ? invaildFuncParaValueErrMsg(pErrBuf, len, pFunc->functionName)
                        : invaildFuncParaTypeErrMsg(pErrBuf, len, pFunc->functionName);
    }
  }

  int16_t resultType = TSDB_DATA_TYPE_BIGINT;
  // Maximum content bytes; the variable-length header is added below.
  int32_t textBytes = 0;
  uint8_t precision = pFunc->node.resType.precision;
  switch (pFunc->funcType) {
    case FUNCTION_TYPE_MYSQL_CURDATE:
    case FUNCTION_TYPE_MYSQL_CURRENT_DATE:
    case FUNCTION_TYPE_MYSQL_FROM_DAYS:
      textBytes = sizeof("YYYY-MM-DD") - 1;
      break;
    case FUNCTION_TYPE_MYSQL_CURTIME:
    case FUNCTION_TYPE_MYSQL_CURRENT_TIME:
      textBytes = sizeof("HH:MM:SS.ffffff") - 1;
      break;
    case FUNCTION_TYPE_MYSQL_MAKETIME:
      resultType = TSDB_DATA_TYPE_TIMESTAMP;
      break;
    case FUNCTION_TYPE_MYSQL_SEC_TO_TIME:
      // Longest result is '-838:59:59.ffffff' (17 bytes); VARSTR_HEADER_SIZE is added below.
      textBytes = sizeof("-838:59:59.ffffff") - 1;
      break;
    case FUNCTION_TYPE_MYSQL_TIME_FORMAT: {
      int32_t bytes = mysqlTimeFormatBytes(nodesListGetNode(pFunc->pParameterList, 1));
      textBytes = bytes < MYSQL_TIME_MAX_FORMAT_RESULT_BYTES ? bytes + 1 : MYSQL_TIME_MAX_FORMAT_RESULT_BYTES;
      break;
    }
    case FUNCTION_TYPE_MYSQL_GET_FORMAT:
      textBytes = sizeof("%Y-%m-%d %H.%i.%s") - 1;
      break;
    case FUNCTION_TYPE_MYSQL_DAYNAME:
    case FUNCTION_TYPE_MYSQL_MONTHNAME:
      textBytes = sizeof("September") - 1;  // Wednesday has the same maximum length.
      break;
    case FUNCTION_TYPE_MYSQL_STR_TO_DATE:
      textBytes = sizeof("YYYY-MM-DD HH:MM:SS.ffffff") - 1;
      break;
    case FUNCTION_TYPE_MYSQL_TIMESTAMPADD:
    case FUNCTION_TYPE_MYSQL_ADDTIME:
    case FUNCTION_TYPE_MYSQL_SUBTIME: {
      // 'YYYY-MM-DD HH:MM:SS.ffffff' is 26 bytes; '-838:59:59.ffffff' is 17 bytes. 32 covers both with margin.
      textBytes = 32;
      break;
    }
    case FUNCTION_TYPE_MYSQL_FROM_UNIXTIME:
      textBytes = count == 2 ? mysqlTimeFormatBytes(nodesListGetNode(pFunc->pParameterList, 1))
                             : (int32_t)sizeof("YYYY-MM-DD HH:MM:SS.ffffff") - 1;
      break;
    case FUNCTION_TYPE_MYSQL_DATE_FORMAT:
      textBytes = mysqlTimeFormatBytes(nodesListGetNode(pFunc->pParameterList, 1));
      break;
    case FUNCTION_TYPE_MYSQL_DATE_ADD:
    case FUNCTION_TYPE_MYSQL_DATE_SUB:
    case FUNCTION_TYPE_MYSQL_SUBDATE: {
      SDataType* dateType = getSDataTypeFromNode(nodesListGetNode(pFunc->pParameterList, 0));
      if (dateType != NULL && dateType->type == TSDB_DATA_TYPE_TIMESTAMP) {
        resultType = TSDB_DATA_TYPE_TIMESTAMP;
        if (dateType->precision >= TSDB_TIME_PRECISION_MILLI &&
            dateType->precision <= TSDB_TIME_PRECISION_NANO) {
          precision = dateType->precision;
        }
      } else {
        textBytes = sizeof("YYYY-MM-DD HH:MM:SS.ffffff") - 1;
      }
      break;
    }
    case FUNCTION_TYPE_MYSQL_CURRENT_TIMESTAMP:
    case FUNCTION_TYPE_MYSQL_MAKEDATE:
      resultType = TSDB_DATA_TYPE_TIMESTAMP;
      break;
    case FUNCTION_TYPE_MYSQL_UNIX_TIMESTAMP:
      if (count > 0) {
        int8_t type = getSDataTypeFromNode(nodesListGetNode(pFunc->pParameterList, 0))->type;
        if (mysqlTimeStringType(type) || type == TSDB_DATA_TYPE_TIMESTAMP || IS_DECIMAL_TYPE(type)) {
          resultType = TSDB_DATA_TYPE_DECIMAL;
        }
      }
      break;
    default:
      break;
  }
  if (textBytes > 0) resultType = TSDB_DATA_TYPE_VARCHAR;
  FUNC_ERR_RET(addUint8Param(&pFunc->pParameterList, precision));
  FUNC_ERR_RET(addUint8Param(&pFunc->pParameterList, (uint8_t)op));
  pFunc->node.resType = (SDataType){.type = resultType,
                                    .bytes = resultType == TSDB_DATA_TYPE_VARCHAR
                                                 ? textBytes + VARSTR_HEADER_SIZE
                                                 : tDataTypes[resultType].bytes,
                                    .precision = resultType == TSDB_DATA_TYPE_DECIMAL ? 17 : precision,
                                    .scale = resultType == TSDB_DATA_TYPE_DECIMAL ? 6 : 0};
  return TSDB_CODE_SUCCESS;
}

#define MYSQL_TIME_STRING_TYPES \
  (FUNC_PARAM_SUPPORT_VARCHAR_TYPE | FUNC_PARAM_SUPPORT_NCHAR_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE)
#define MYSQL_TIME_DATE_TYPES (MYSQL_TIME_STRING_TYPES | FUNC_PARAM_SUPPORT_TIMESTAMP_TYPE)
#define MYSQL_TIME_NUMBER_TYPES \
  (FUNC_PARAM_SUPPORT_NUMERIC_TYPE | FUNC_PARAM_SUPPORT_DECIMAL_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE)
#define MYSQL_TIME_MODE_TYPES (FUNC_PARAM_SUPPORT_INTEGER_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE)
// ADDTIME / SUBTIME: the second operand is TIME text, date-time text or a number read as HHMMSS (not TIMESTAMP).
#define MYSQL_TIME_OPERAND_TYPES \
  (MYSQL_TIME_STRING_TYPES | FUNC_PARAM_SUPPORT_NUMERIC_TYPE | FUNC_PARAM_SUPPORT_DECIMAL_TYPE)
// The first operand may also be a number: HHMMSS up to 838:59:59, YYYYMMDD or a date-time number.
#define MYSQL_TIME_ADDTIME_FIRST_TYPES (MYSQL_TIME_DATE_TYPES | FUNC_PARAM_SUPPORT_NUMERIC_TYPE | FUNC_PARAM_SUPPORT_DECIMAL_TYPE)
#define MYSQL_TIME_INTERVAL_EXPR_TYPES \
  (MYSQL_TIME_NUMBER_TYPES | FUNC_PARAM_SUPPORT_VARCHAR_TYPE | FUNC_PARAM_SUPPORT_NCHAR_TYPE)
#define MYSQL_TIME_BUILTIN(funcName, funcType, minArgs, maxArgs, firstTypes, secondTypes) \
  { .name = funcName, .type = funcType, .classification = FUNC_MGT_SCALAR_FUNC, \
    .fqPushCap = FQ_CAP_NONE, \
    .parameters = {.minParamNum = minArgs, .maxParamNum = maxArgs, .paramInfoPattern = 1, \
                   .inputParaInfo = {{{.startParam = 1, .endParam = 1, .validDataType = firstTypes, \
                                       .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE}, \
                                      {.isLastParam = true, .startParam = 2, .endParam = 2, \
                                       .validDataType = secondTypes, \
                                       .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE}}}}, \
    .translateFunc = translateMySqlTime, .sprocessFunc = mysqlTimeFunction }
#define MYSQL_TIME_BUILTIN3(funcName, funcType, minArgs, maxArgs, firstTypes, secondTypes, thirdTypes) \
  { .name = funcName, .type = funcType, .classification = FUNC_MGT_SCALAR_FUNC, \
    .fqPushCap = FQ_CAP_NONE, \
    .parameters = {.minParamNum = minArgs, .maxParamNum = maxArgs, .paramInfoPattern = 1, \
                   .inputParaInfo = {{{.startParam = 1, .endParam = 1, .validDataType = firstTypes, \
                                       .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE}, \
                                      {.startParam = 2, .endParam = 2, .validDataType = secondTypes, \
                                       .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE}, \
                                      {.isLastParam = true, .startParam = 3, .endParam = 3, \
                                       .validDataType = thirdTypes, \
                                       .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE}}}}, \
    .translateFunc = translateMySqlTime, .sprocessFunc = mysqlTimeFunction }

// TIMESTAMPDIFF / TIMESTAMPADD: unit (parser-normalised string constant), then two operands. The unit is only ever
// produced by rewriteMysqlTimeUnitParam (parAstCreater.c), which stores it as TSDB_DATA_TYPE_BINARY. That is an alias of
// TSDB_DATA_TYPE_VARCHAR (taos.h), and it is the type parameter 1 declares here, so the build of the node and the mask
// stay consistent: do not widen or narrow this mask without changing what the parser builds.
#define MYSQL_TIME_UNIT_BUILTIN(funcName, funcType, secondTypes, thirdTypes) \
  { .name = funcName, .type = funcType, .classification = FUNC_MGT_SCALAR_FUNC, \
    .fqPushCap = FQ_CAP_NONE, \
    .parameters = {.minParamNum = 3, .maxParamNum = 3, .paramInfoPattern = 1, \
                   .inputParaInfo = {{{.startParam = 1, .endParam = 1, \
                                       .validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE, \
                                       .validNodeType = FUNC_PARAM_SUPPORT_VALUE_NODE | FUNC_PARAM_SUPPORT_EXPR_NODE}, \
                                      {.startParam = 2, .endParam = 2, .validDataType = secondTypes, \
                                       .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE}, \
                                      {.isLastParam = true, .startParam = 3, .endParam = 3, \
                                       .validDataType = thirdTypes, \
                                       .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE}}}}, \
    .translateFunc = translateMySqlTime, .sprocessFunc = mysqlTimeFunction }

// PERIOD_ADD / PERIOD_DIFF: plain integer functions without the hidden time-context parameters.
#define MYSQL_PERIOD_BUILTIN(funcName, funcType, sprocess) \
  { .name = funcName, .type = funcType, .classification = FUNC_MGT_SCALAR_FUNC, \
    .fqPushCap = FQ_CAP_NONE, \
    .parameters = {.minParamNum = 2, .maxParamNum = 2, .paramInfoPattern = 1, \
                   .inputParaInfo = {{{.startParam = 1, .endParam = 1, .validDataType = MYSQL_TIME_NUMBER_TYPES, \
                                       .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE}, \
                                      {.isLastParam = true, .startParam = 2, .endParam = 2, \
                                       .validDataType = MYSQL_TIME_NUMBER_TYPES, \
                                       .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE}}}}, \
    .translateFunc = translateMySqlPeriod, .sprocessFunc = sprocess }

// clang-format off
const SBuiltinFuncDefinition funcMgtBuiltins[] = {
  {
    .name = "count",
    .type = FUNCTION_TYPE_COUNT,
    .classification = FUNC_MGT_AGG_FUNC | FUNC_MGT_SPECIAL_DATA_REQUIRED |
                      FUNC_MGT_IGNORE_NULL_FUNC | FUNC_MGT_TSMA_FUNC |
                      FUNC_MGT_COUNT_LIKE_FUNC | FUNC_MGT_SQL_WINDOW_AGG_FUNC |
                      FUNC_MGT_PARTITION_FIRST_AGG,
    .fqPushCap = 0x7 | FQ_CAP_SQLSERVER | FQ_CAP_ORACLE | FQ_CAP_INFLUX_1_8,  // FQ_CAP_ALL + SQL Server + Oracle
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_ALL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_BIGINT_TYPE}},
    .translateFunc = translateOutBigInt,
    .dataRequiredFunc = countDataRequired,
    .getEnvFunc   = getCountFuncEnv,
    .initFunc     = functionSetup,
    .processFunc  = countFunction,
    .sprocessFunc = countScalarFunction,
    .finalizeFunc = countDistinctFinalize,
    .combineFunc  = combineFunction,
    .cleanupFunc  = countFunctionCleanup,
    .pPartialFunc = "count",
    .pStateFunc = "count",
    .pMergeFunc   = "sum"
  },
  {
    .name = "sum",
    .type = FUNCTION_TYPE_SUM,
    .classification = FUNC_MGT_AGG_FUNC | FUNC_MGT_SPECIAL_DATA_REQUIRED |
                      FUNC_MGT_IGNORE_NULL_FUNC | FUNC_MGT_TSMA_FUNC |
                      FUNC_MGT_RSMA_FUNC | FUNC_MGT_SQL_WINDOW_AGG_FUNC |
                      FUNC_MGT_PARTITION_FIRST_AGG,
    .fqPushCap = 0x7 | FQ_CAP_SQLSERVER | FQ_CAP_ORACLE | FQ_CAP_INFLUX_1_8,  // FQ_CAP_ALL + SQL Server + Oracle
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_NUMERIC_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE | FUNC_PARAM_SUPPORT_DECIMAL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_BIGINT_TYPE | FUNC_PARAM_SUPPORT_DOUBLE_TYPE | FUNC_PARAM_SUPPORT_UBIGINT_TYPE | FUNC_PARAM_SUPPORT_DECIMAL_TYPE}},
    .translateFunc = translateSum,
    .dataRequiredFunc = distinctStatisDataRequired,
    .getEnvFunc   = getSumFuncEnv,
    .initFunc     = functionSetup,
    .processFunc  = sumFunction,
    .sprocessFunc = sumScalarFunction,
    .finalizeFunc = sumDistinctFinalize,
    .combineFunc  = sumCombine,
    .cleanupFunc  = sumFunctionCleanup,
    .pPartialFunc = "sum",
    .pStateFunc = "sum",
    .pMergeFunc   = "sum"
  },
  {
    .name = "min",
    .type = FUNCTION_TYPE_MIN,
    .classification = FUNC_MGT_AGG_FUNC | FUNC_MGT_SPECIAL_DATA_REQUIRED |
                      FUNC_MGT_SELECT_FUNC | FUNC_MGT_IGNORE_NULL_FUNC |
                      FUNC_MGT_TSMA_FUNC | FUNC_MGT_RSMA_FUNC |
                      FUNC_MGT_KEEP_ORDER_FUNC | FUNC_MGT_SQL_WINDOW_AGG_FUNC |
                      FUNC_MGT_PARTITION_FIRST_AGG,
    .fqPushCap = 0x7 | FQ_CAP_SQLSERVER | FQ_CAP_ORACLE | FQ_CAP_INFLUX_1_8,  // FQ_CAP_ALL + SQL Server + Oracle
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_NUMERIC_TYPE | FUNC_PARAM_SUPPORT_STRING_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE | FUNC_PARAM_SUPPORT_DECIMAL_TYPE | FUNC_PARAM_SUPPORT_BOOL_TYPE | FUNC_PARAM_SUPPORT_TIMESTAMP_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_NUMERIC_TYPE | FUNC_PARAM_SUPPORT_STRING_TYPE | FUNC_PARAM_SUPPORT_DECIMAL_TYPE | FUNC_PARAM_SUPPORT_BOOL_TYPE | FUNC_PARAM_SUPPORT_TIMESTAMP_TYPE}},
    .translateFunc = translateMinMax,
    .dataRequiredFunc = statisDataRequired,
    .getEnvFunc   = getMinmaxFuncEnv,
    .initFunc     = minmaxFunctionSetup,
    .processFunc  = minFunction,
    .sprocessFunc = minScalarFunction,
    .finalizeFunc = minmaxFunctionFinalize,
    .combineFunc  = minCombine,
    .pPartialFunc = "min",
    .pStateFunc = "min",
    .pMergeFunc   = "min",
  },
  {
    .name = "max",
    .type = FUNCTION_TYPE_MAX,
    .classification = FUNC_MGT_AGG_FUNC | FUNC_MGT_SPECIAL_DATA_REQUIRED |
                      FUNC_MGT_SELECT_FUNC | FUNC_MGT_IGNORE_NULL_FUNC |
                      FUNC_MGT_TSMA_FUNC | FUNC_MGT_RSMA_FUNC |
                      FUNC_MGT_KEEP_ORDER_FUNC | FUNC_MGT_SQL_WINDOW_AGG_FUNC |
                      FUNC_MGT_PARTITION_FIRST_AGG,
    .fqPushCap = 0x7 | FQ_CAP_SQLSERVER | FQ_CAP_ORACLE | FQ_CAP_INFLUX_1_8,  // FQ_CAP_ALL + SQL Server + Oracle
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_NUMERIC_TYPE | FUNC_PARAM_SUPPORT_STRING_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE | FUNC_PARAM_SUPPORT_DECIMAL_TYPE | FUNC_PARAM_SUPPORT_BOOL_TYPE | FUNC_PARAM_SUPPORT_TIMESTAMP_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_NUMERIC_TYPE | FUNC_PARAM_SUPPORT_STRING_TYPE | FUNC_PARAM_SUPPORT_DECIMAL_TYPE | FUNC_PARAM_SUPPORT_BOOL_TYPE | FUNC_PARAM_SUPPORT_TIMESTAMP_TYPE}},
    .translateFunc = translateMinMax,
    .dataRequiredFunc = statisDataRequired,
    .dynDataRequiredFunc = maxDynDataReq,
    .getEnvFunc   = getMinmaxFuncEnv,
    .initFunc     = minmaxFunctionSetup,
    .processFunc  = maxFunction,
    .sprocessFunc = maxScalarFunction,
    .finalizeFunc = minmaxFunctionFinalize,
    .combineFunc  = maxCombine,
    .pPartialFunc = "max",
    .pStateFunc = "max",
    .pMergeFunc   = "max",
  },
  {
    .name = "stddev",
    .type = FUNCTION_TYPE_STDDEV,
    .classification = FUNC_MGT_AGG_FUNC | FUNC_MGT_TSMA_FUNC |
                      FUNC_MGT_PARTITION_FIRST_AGG,
    .fqPushCap = 0x7 | FQ_CAP_SQLSERVER,  // FQ_CAP_ALL + SQL Server (phase-2 M2)
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_NUMERIC_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_DOUBLE_TYPE}},
    .translateFunc = translateOutDouble,
    .getEnvFunc   = getStdFuncEnv,
    .initFunc     = stdFunctionSetup,
    .processFunc  = stdFunction,
    .sprocessFunc = stdScalarFunction,
    .finalizeFunc = stddevFinalize,
    .combineFunc  = stdCombine,
    .pPartialFunc = "_std_partial",
    .pStateFunc = "_std_state",
    .pMergeFunc   = "_stddev_merge"
  },
  {
    .name = "_std_partial",
    .type = FUNCTION_TYPE_STD_PARTIAL,
    .classification = FUNC_MGT_AGG_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_NUMERIC_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE}},
    .translateFunc = translateOutVarchar,
    .getEnvFunc   = getStdFuncEnv,
    .initFunc     = stdFunctionSetup,
    .processFunc  = stdFunction,
    .finalizeFunc = stdPartialFinalize,
    .combineFunc  = stdCombine,
  },
  {
    .name = "_stddev_merge",
    .type = FUNCTION_TYPE_STDDEV_MERGE,
    .classification = FUNC_MGT_AGG_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_DOUBLE_TYPE}},
    .translateFunc = translateOutDouble,
    .getEnvFunc   = getStdFuncEnv,
    .initFunc     = stdFunctionSetup,
    .processFunc  = stdFunctionMerge,
    .finalizeFunc = stddevFinalize,
    .combineFunc  = stdCombine,
    .pPartialFunc = "_std_state_merge",
    .pMergeFunc = "_stddev_merge",
  },
  {
    .name = "leastsquares",
    .type = FUNCTION_TYPE_LEASTSQUARES,
    .classification = FUNC_MGT_AGG_FUNC | FUNC_MGT_FORBID_SYSTABLE_FUNC |
                      FUNC_MGT_KEEP_ORDER_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 3,
                   .maxParamNum = 3,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = false,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_NUMERIC_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .inputParaInfo[0][1] = {.isLastParam = true,
                                           .startParam = 2,
                                           .endParam = 3,
                                           .validDataType = FUNC_PARAM_SUPPORT_NUMERIC_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_VALUE_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE}},
    .translateFunc = translateOutVarchar,
    .getEnvFunc   = getLeastSQRFuncEnv,
    .initFunc     = leastSQRFunctionSetup,
    .processFunc  = leastSQRFunction,
    .sprocessFunc = leastSQRScalarFunction,
    .finalizeFunc = leastSQRFinalize,
    .combineFunc  = leastSQRCombine,
  },
  {
    .name = "avg",
    .type = FUNCTION_TYPE_AVG,
    .classification = FUNC_MGT_AGG_FUNC | FUNC_MGT_SPECIAL_DATA_REQUIRED |
                      FUNC_MGT_IGNORE_NULL_FUNC | FUNC_MGT_TSMA_FUNC |
                      FUNC_MGT_RSMA_FUNC | FUNC_MGT_SQL_WINDOW_AGG_FUNC |
                      FUNC_MGT_PARTITION_FIRST_AGG,
    .fqPushCap = 0x7 | FQ_CAP_SQLSERVER | FQ_CAP_INFLUX_1_8,  // FQ_CAP_ALL + SQL Server (phase-2 M2)
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_NUMERIC_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE | FUNC_PARAM_SUPPORT_DECIMAL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_DOUBLE_TYPE | FUNC_PARAM_SUPPORT_DECIMAL_TYPE}},
    .translateFunc = translateAvg,
    .dataRequiredFunc = distinctStatisDataRequired,
    .getEnvFunc   = getAvgFuncEnv,
    .initFunc     = avgFunctionSetup,
    .processFunc  = avgFunction,
    .sprocessFunc = avgScalarFunction,
    .finalizeFunc = avgDistinctFinalize,
    .combineFunc  = avgCombine,
    .cleanupFunc  = avgFunctionCleanup,
    .pPartialFunc = "_avg_partial",
    .pMiddleFunc  = "_avg_middle",
    .pMergeFunc   = "_avg_merge",
    .pStateFunc = "_avg_state",
  },
  {
    .name = "_avg_partial",
    .type = FUNCTION_TYPE_AVG_PARTIAL,
    .classification = FUNC_MGT_AGG_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_NUMERIC_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE | FUNC_PARAM_SUPPORT_DECIMAL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE}},
    .translateFunc = translateOutVarchar,
    .dataRequiredFunc = statisDataRequired,
    .getEnvFunc   = getAvgFuncEnv,
    .initFunc     = avgFunctionSetup,
    .processFunc  = avgFunction,
    .finalizeFunc = avgPartialFinalize,
    .combineFunc  = avgCombine,
  },
  {
    .name = "_avg_merge",
    .type = FUNCTION_TYPE_AVG_MERGE,
    .classification = FUNC_MGT_AGG_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_DOUBLE_TYPE}},
    .translateFunc = translateAvg,
    .getEnvFunc   = getAvgFuncEnv,
    .initFunc     = avgFunctionSetup,
    .processFunc  = avgFunctionMerge,
    .finalizeFunc = avgFinalize,
    .combineFunc  = avgCombine,
    .pPartialFunc = "_avg_state_merge",
    .pMergeFunc = "_avg_merge",
  },
  {
    .name = "percentile",
    .type = FUNCTION_TYPE_PERCENTILE,
    .classification = FUNC_MGT_AGG_FUNC | FUNC_MGT_REPEAT_SCAN_FUNC | FUNC_MGT_SPECIAL_DATA_REQUIRED |
                      FUNC_MGT_SQL_WINDOW_AGG_FUNC,
    .fqPushCap = 0x2,  // FQ_CAP_PG
    .parameters = {.minParamNum = 2,
                   .maxParamNum = 11,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = false,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_NUMERIC_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .inputParaInfo[0][1] = {.isLastParam = true,
                                           .startParam = 2,
                                           .endParam = 11,
                                           .validDataType = FUNC_PARAM_SUPPORT_NUMERIC_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_VALUE_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_HAS_RANGE,
                                           .range = {.iMinVal = 0, .iMaxVal = 100}},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE | FUNC_PARAM_SUPPORT_DOUBLE_TYPE}},
    .translateFunc = translatePercentile,
    .dataRequiredFunc = statisDataRequired,
    .getEnvFunc   = getPercentileFuncEnv,
    .initFunc     = percentileFunctionSetup,
    .processFunc  = percentileFunction,
    .sprocessFunc = percentileScalarFunction,
    .finalizeFunc = percentileFinalize,
    .cleanupFunc  = percentileFunctionCleanupExt,
    .combineFunc  = NULL,
  },
  {
    .name = "apercentile",
    .type = FUNCTION_TYPE_APERCENTILE,
    .classification = FUNC_MGT_AGG_FUNC | FUNC_MGT_PARTITION_FIRST_AGG,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 2,
                   .maxParamNum = 3,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = false,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_NUMERIC_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .inputParaInfo[0][1] = {.isLastParam = false,
                                           .startParam = 2,
                                           .endParam = 2,
                                           .validDataType = FUNC_PARAM_SUPPORT_INTEGER_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_VALUE_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_HAS_RANGE,
                                           .range = {.iMinVal = 0, .iMaxVal = 100}},
                   .inputParaInfo[0][2] = {.isLastParam = true,
                                           .startParam = 3,
                                           .endParam = 3,
                                           .validDataType = FUNC_PARAM_SUPPORT_STRING_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_VALUE_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_HAS_FIXED_VALUE,
                                           .fixedValueSize = 2,
                                           .fixedStrValue = {"default", "t-digest"}},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_DOUBLE_TYPE}},
    .translateFunc = translateOutDouble,
    .getEnvFunc   = getApercentileFuncEnv,
    .initFunc     = apercentileFunctionSetup,
    .processFunc  = apercentileFunction,
    .sprocessFunc = apercentileScalarFunction,
    .finalizeFunc = apercentileFinalize,
    .combineFunc  = apercentileCombine,
    .pPartialFunc = "_apercentile_partial",
    .pMergeFunc   = "_apercentile_merge",
    .createMergeParaFuc = apercentileCreateMergeParam
  },
  {
    .name = "_apercentile_partial",
    .type = FUNCTION_TYPE_APERCENTILE_PARTIAL,
    .classification = FUNC_MGT_AGG_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 2,
                   .maxParamNum = 3,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = false,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_NUMERIC_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .inputParaInfo[0][1] = {.isLastParam = false,
                                           .startParam = 2,
                                           .endParam = 2,
                                           .validDataType = FUNC_PARAM_SUPPORT_INTEGER_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_VALUE_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_HAS_RANGE,
                                           .range = {.iMinVal = 0, .iMaxVal = 100}},
                   .inputParaInfo[0][2] = {.isLastParam = true,
                                           .startParam = 3,
                                           .endParam = 3,
                                           .validDataType = FUNC_PARAM_SUPPORT_STRING_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_VALUE_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_HAS_FIXED_VALUE,
                                           .fixedValueSize = 2,
                                           .fixedStrValue = {"default", "t-digest"}},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE}},
    .translateFunc = translateOutVarchar,
    .getEnvFunc   = getApercentileFuncEnv,
    .initFunc     = apercentileFunctionSetup,
    .processFunc  = apercentileFunction,
    .finalizeFunc = apercentilePartialFinalize,
    .combineFunc = apercentileCombine,
  },
  {
    .name = "_apercentile_merge",
    .type = FUNCTION_TYPE_APERCENTILE_MERGE,
    .classification = FUNC_MGT_AGG_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 2,
                   .maxParamNum = 3,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = false,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .inputParaInfo[0][1] = {.isLastParam = false,
                                           .startParam = 2,
                                           .endParam = 2,
                                           .validDataType = FUNC_PARAM_SUPPORT_INTEGER_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_VALUE_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_HAS_RANGE,
                                           .range = {.iMinVal = 0, .iMaxVal = 100}},
                   .inputParaInfo[0][2] = {.isLastParam = true,
                                           .startParam = 3,
                                           .endParam = 3,
                                           .validDataType = FUNC_PARAM_SUPPORT_STRING_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_VALUE_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_HAS_FIXED_VALUE,
                                           .fixedValueSize = 2,
                                           .fixedStrValue = {"default", "t-digest"}},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_DOUBLE_TYPE}},
    .translateFunc = translateOutDouble,
    .getEnvFunc   = getApercentileFuncEnv,
    .initFunc     = apercentileFunctionSetup,
    .processFunc  = apercentileFunctionMerge,
    .finalizeFunc = apercentileFinalize,
    .combineFunc = apercentileCombine,
  },
  {
    .name = "top",
    .type = FUNCTION_TYPE_TOP,
    .classification = FUNC_MGT_AGG_FUNC | FUNC_MGT_SELECT_FUNC |
                      FUNC_MGT_MULTI_ROWS_FUNC | FUNC_MGT_FORBID_FILL_FUNC |
                      FUNC_MGT_IGNORE_NULL_FUNC | FUNC_MGT_PARTITION_FIRST_AGG,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 2,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = false,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_NUMERIC_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .inputParaInfo[0][1] = {.isLastParam = true,
                                           .startParam = 2,
                                           .endParam = 2,
                                           .validDataType = FUNC_PARAM_SUPPORT_INTEGER_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_VALUE_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_HAS_RANGE,
                                           .range = {.iMinVal = 1, .iMaxVal = TOP_BOTTOM_QUERY_LIMIT}},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_NUMERIC_TYPE}},
    .translateFunc = translateOutFirstIn,
    .dynDataRequiredFunc = topDynDataReq,
    .getEnvFunc   = getTopBotFuncEnv,
    .initFunc     = topBotFunctionSetup,
    .processFunc  = topFunction,
    .sprocessFunc = topBotScalarFunction,
    .finalizeFunc = topBotFinalize,
    .combineFunc  = topCombine,
    .pPartialFunc = "top",
    .pMergeFunc   = "top",
    .createMergeParaFuc = topBotCreateMergeParam
  },
  {
    .name = "bottom",
    .type = FUNCTION_TYPE_BOTTOM,
    .classification = FUNC_MGT_AGG_FUNC | FUNC_MGT_SELECT_FUNC |
                      FUNC_MGT_MULTI_ROWS_FUNC | FUNC_MGT_FORBID_FILL_FUNC |
                      FUNC_MGT_IGNORE_NULL_FUNC | FUNC_MGT_PARTITION_FIRST_AGG,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 2,
                   .maxParamNum = 2,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = false,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_NUMERIC_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .inputParaInfo[0][1] = {.isLastParam = true,
                                           .startParam = 2,
                                           .endParam = 2,
                                           .validDataType = FUNC_PARAM_SUPPORT_INTEGER_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_VALUE_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_HAS_RANGE,
                                           .range = {.iMinVal = 1, .iMaxVal = TOP_BOTTOM_QUERY_LIMIT}},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_NUMERIC_TYPE}},
    .translateFunc = translateOutFirstIn,
    .dynDataRequiredFunc = bottomDynDataReq,
    .getEnvFunc   = getTopBotFuncEnv,
    .initFunc     = topBotFunctionSetup,
    .processFunc  = bottomFunction,
    .sprocessFunc = topBotScalarFunction,
    .finalizeFunc = topBotFinalize,
    .combineFunc  = bottomCombine,
    .pPartialFunc = "bottom",
    .pMergeFunc   = "bottom",
    .createMergeParaFuc = topBotCreateMergeParam
  },
  {
    .name = "spread",
    .type = FUNCTION_TYPE_SPREAD,
    .classification = FUNC_MGT_AGG_FUNC | FUNC_MGT_SPECIAL_DATA_REQUIRED |
                      FUNC_MGT_TSMA_FUNC | FUNC_MGT_PARTITION_FIRST_AGG,
    .fqPushCap = 0x7 | FQ_CAP_SQLSERVER | FQ_CAP_ORACLE | FQ_CAP_INFLUX_1_8,  // FQ_CAP_ALL + SQL Server + Oracle
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_NUMERIC_TYPE | FUNC_PARAM_SUPPORT_TIMESTAMP_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_DOUBLE_TYPE}},
    .translateFunc = translateOutDouble,
    .dataRequiredFunc = statisDataRequired,
    .getEnvFunc   = getSpreadFuncEnv,
    .initFunc     = spreadFunctionSetup,
    .processFunc  = spreadFunction,
    .sprocessFunc = spreadScalarFunction,
    .finalizeFunc = spreadFinalize,
    .combineFunc  = spreadCombine,
    .pPartialFunc = "_spread_partial",
    .pStateFunc = "_spread_state",
    .pMergeFunc   = "_spread_merge"
  },
  {
    .name = "_spread_partial",
    .type = FUNCTION_TYPE_SPREAD_PARTIAL,
    .classification = FUNC_MGT_AGG_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_NUMERIC_TYPE | FUNC_PARAM_SUPPORT_TIMESTAMP_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE}},
    .translateFunc = translateOutVarchar,
    .dataRequiredFunc = statisDataRequired,
    .getEnvFunc   = getSpreadFuncEnv,
    .initFunc     = spreadFunctionSetup,
    .processFunc  = spreadFunction,
    .finalizeFunc = spreadPartialFinalize,
    .combineFunc  = spreadCombine,
  },
  {
    .name = "_spread_merge",
    .type = FUNCTION_TYPE_SPREAD_MERGE,
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_DOUBLE_TYPE}},
    .classification = FUNC_MGT_AGG_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .translateFunc = translateOutDouble,
    .dataRequiredFunc = statisDataRequired,
    .getEnvFunc   = getSpreadFuncEnv,
    .initFunc     = spreadFunctionSetup,
    .processFunc  = spreadFunctionMerge,
    .finalizeFunc = spreadFinalize,
    .combineFunc  = spreadCombine,
    .pPartialFunc = "_spread_state_merge",
    .pMergeFunc = "_spread_merge",
  },
  {
    .name = "elapsed",
    .type = FUNCTION_TYPE_ELAPSED,
    .classification = FUNC_MGT_AGG_FUNC | FUNC_MGT_TIMELINE_FUNC | FUNC_MGT_INTERVAL_INTERPO_FUNC |
                      FUNC_MGT_FORBID_SYSTABLE_FUNC | FUNC_MGT_SPECIAL_DATA_REQUIRED,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 2,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = false,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_TIMESTAMP_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_COLUMN_NODE,
                                           .paramAttribute = FUNC_PARAM_MUST_BE_TS_COLUMN,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .inputParaInfo[0][1] = {.isLastParam = true,
                                           .startParam = 2,
                                           .endParam = 2,
                                           .validDataType = FUNC_PARAM_SUPPORT_INTEGER_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_VALUE_NODE,
                                           .paramAttribute = FUNC_PARAM_MUST_BE_TIME_UNIT,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_DOUBLE_TYPE}},
    .dataRequiredFunc = statisDataRequired,
    .translateFunc = translateOutDouble,
    .getEnvFunc   = getElapsedFuncEnv,
    .initFunc     = elapsedFunctionSetup,
    .processFunc  = elapsedFunction,
    .finalizeFunc = elapsedFinalize,
    .combineFunc  = elapsedCombine,
  },
  {
    .name = "_elapsed_partial",
    .type = FUNCTION_TYPE_ELAPSED,
    .classification = FUNC_MGT_AGG_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .dataRequiredFunc = statisDataRequired,
    .translateFunc = translateElapsedPartial,
    .getEnvFunc   = getElapsedFuncEnv,
    .initFunc     = elapsedFunctionSetup,
    .processFunc  = elapsedFunction,
    .finalizeFunc = elapsedPartialFinalize,
    .combineFunc  = elapsedCombine,
  },
  {
    .name = "_elapsed_merge",
    .type = FUNCTION_TYPE_ELAPSED,
    .classification = FUNC_MGT_AGG_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .dataRequiredFunc = statisDataRequired,
    .translateFunc = translateElapsedMerge,
    .getEnvFunc   = getElapsedFuncEnv,
    .initFunc     = elapsedFunctionSetup,
    .processFunc  = elapsedFunctionMerge,
    .finalizeFunc = elapsedFinalize,
    .combineFunc  = elapsedCombine,
  },
  {
    .name = "interp",
    .type = FUNCTION_TYPE_INTERP,
    .classification = FUNC_MGT_TIMELINE_FUNC | FUNC_MGT_INTERVAL_INTERPO_FUNC | FUNC_MGT_IMPLICIT_TS_FUNC |
                      FUNC_MGT_FORBID_SYSTABLE_FUNC | FUNC_MGT_KEEP_ORDER_FUNC | FUNC_MGT_PRIMARY_KEY_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 2,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = false,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_NUMERIC_TYPE | FUNC_PARAM_SUPPORT_BOOL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_NOT_VALUE_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .inputParaInfo[0][1] = {.isLastParam = true,
                                           .startParam = 2,
                                           .endParam = 2,
                                           .validDataType = FUNC_PARAM_SUPPORT_INTEGER_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_VALUE_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_HAS_FIXED_VALUE,
                                           .fixedValueSize = 2,
                                           .fixedNumValue = {0, 1}},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_NUMERIC_TYPE}},
    .translateFunc = translateOutFirstIn,
    .getEnvFunc    = getSelectivityFuncEnv,
    .initFunc      = functionSetup,
    .processFunc   = NULL,
    .finalizeFunc  = NULL,
    .estimateReturnRowsFunc = interpEstReturnRows,
  },
  {
    .name = "derivative",
    .type = FUNCTION_TYPE_DERIVATIVE,
    .classification = FUNC_MGT_INDEFINITE_ROWS_FUNC | FUNC_MGT_SELECT_FUNC | FUNC_MGT_TIMELINE_FUNC | FUNC_MGT_IMPLICIT_TS_FUNC | FUNC_MGT_PROCESS_BY_ROW |
                      FUNC_MGT_KEEP_ORDER_FUNC | FUNC_MGT_CUMULATIVE_FUNC | FUNC_MGT_FORBID_SYSTABLE_FUNC | FUNC_MGT_PRIMARY_KEY_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 3,
                   .maxParamNum = 3,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = false,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_NUMERIC_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .inputParaInfo[0][1] = {.isLastParam = false,
                                           .startParam = 2,
                                           .endParam = 2,
                                           .validDataType = FUNC_PARAM_SUPPORT_NUMERIC_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_VALUE_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_HAS_RANGE,
                                           .range = {.iMinVal = 1, .iMaxVal = INT64_MAX}},
                   .inputParaInfo[0][2] = {.isLastParam = true,
                                           .startParam = 3,
                                           .endParam = 3,
                                           .validDataType = FUNC_PARAM_SUPPORT_INTEGER_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_VALUE_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_HAS_FIXED_VALUE,
                                           .fixedValueSize = 2,
                                           .fixedNumValue = {0, 1}},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_DOUBLE_TYPE}},
    .translateFunc = translateOutDouble,
    .getEnvFunc   = getDerivativeFuncEnv,
    .initFunc     = derivativeFuncSetup,
    .processFunc  = derivativeFunction,
    .sprocessFunc = derivativeScalarFunction,
    .finalizeFunc = functionFinalize,
    .estimateReturnRowsFunc = derivativeEstReturnRows,
    .processFuncByRow  = derivativeFunctionByRow,
  },
  {
    .name = "irate",
    .type = FUNCTION_TYPE_IRATE,
    .classification = FUNC_MGT_AGG_FUNC | FUNC_MGT_TIMELINE_FUNC | FUNC_MGT_IMPLICIT_TS_FUNC |
                      FUNC_MGT_FORBID_SYSTABLE_FUNC | FUNC_MGT_PRIMARY_KEY_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_NUMERIC_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_DOUBLE_TYPE}},
    .translateFunc = translateAddPrecOutDouble,
    .getEnvFunc   = getIrateFuncEnv,
    .initFunc     = irateFuncSetup,
    .processFunc  = irateFunction,
    .sprocessFunc = irateScalarFunction,
    .finalizeFunc = irateFinalize,
    .pPartialFunc = "_irate_partial",
    .pMergeFunc   = "_irate_merge",
  },
  {
    .name = "_irate_partial",
    .type = FUNCTION_TYPE_IRATE_PARTIAL,
    .classification = FUNC_MGT_AGG_FUNC | FUNC_MGT_TIMELINE_FUNC | FUNC_MGT_IMPLICIT_TS_FUNC |
                      FUNC_MGT_FORBID_SYSTABLE_FUNC | FUNC_MGT_PRIMARY_KEY_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 3,
                   .maxParamNum = 4,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = false,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_NUMERIC_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .inputParaInfo[0][1] = {.isLastParam = false,
                                           .startParam = 2,
                                           .endParam = 2,
                                           .validDataType = FUNC_PARAM_SUPPORT_TINYINT_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_VALUE_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .inputParaInfo[0][2] = {.isLastParam = false,
                                           .startParam = 3,
                                           .endParam = 3,
                                           .validDataType = FUNC_PARAM_SUPPORT_TIMESTAMP_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_COLUMN_NODE,
                                           .paramAttribute = FUNC_PARAM_MUST_BE_PRIMTS,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .inputParaInfo[0][3] = {.isLastParam = true,
                                           .startParam = 4,
                                           .endParam = 4,
                                           .validDataType =
                                              FUNC_PARAM_SUPPORT_INTEGER_TYPE |
                                              FUNC_PARAM_SUPPORT_VARCHAR_TYPE |
                                              FUNC_PARAM_SUPPORT_TIMESTAMP_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_COLUMN_NODE,
                                           .paramAttribute = FUNC_PARAM_MUST_BE_PK,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE}},
    .translateFunc = translateOutVarchar,
    .getEnvFunc   = getIrateFuncEnv,
    .initFunc     = irateFuncSetup,
    .processFunc  = irateFunction,
    .sprocessFunc = irateScalarFunction,
    .finalizeFunc = iratePartialFinalize,
  },
  {
    .name = "_irate_merge",
    .type = FUNCTION_TYPE_IRATE_MERGE,
    .classification = FUNC_MGT_AGG_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_DOUBLE_TYPE}},
    .translateFunc = translateAddPrecOutDouble,
    .getEnvFunc   = getIrateFuncEnv,
    .initFunc     = irateFuncSetup,
    .processFunc  = irateFunctionMerge,
    .sprocessFunc = irateScalarFunction,
    .finalizeFunc = irateFinalize,
  },
  {
    .name = "last_row",
    .type = FUNCTION_TYPE_LAST_ROW,
    .classification = FUNC_MGT_AGG_FUNC | FUNC_MGT_MULTI_RES_FUNC | FUNC_MGT_SELECT_FUNC | FUNC_MGT_IMPLICIT_TS_FUNC |
                      FUNC_MGT_KEEP_ORDER_FUNC | FUNC_MGT_FORBID_SYSTABLE_FUNC | FUNC_MGT_PRIMARY_KEY_FUNC |
                      FUNC_MGT_SQL_WINDOW_AGG_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 1,
                   .maxParamNum = -1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = -1,
                                           .validDataType = FUNC_PARAM_SUPPORT_ALL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_VALUE_NODE_NOT_NULL,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_ALL_TYPE}},
    .translateFunc = translateOutFirstIn,
    .dynDataRequiredFunc = lastRowDynDataReq,
    .getEnvFunc   = getFirstLastFuncEnv,
    .initFunc     = functionSetup,
    .processFunc  = lastRowFunction,
    .sprocessFunc = firstLastScalarFunction,
    .pPartialFunc = "_last_row_partial",
    .pMergeFunc   = "_last_row_merge",
    .finalizeFunc = firstLastFinalize,
    .combineFunc  = lastCombine,
  },
  {
    .name = "_cache_last_row",
    .type = FUNCTION_TYPE_CACHE_LAST_ROW,
    .classification = FUNC_MGT_AGG_FUNC | FUNC_MGT_MULTI_RES_FUNC | FUNC_MGT_SELECT_FUNC | FUNC_MGT_IMPLICIT_TS_FUNC |
                      FUNC_MGT_FORBID_SYSTABLE_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 1,
                   .maxParamNum = -1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = -1,
                                           .validDataType = FUNC_PARAM_SUPPORT_ALL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_VALUE_NODE_NOT_NULL,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_ALL_TYPE}},
    .translateFunc = translateOutFirstIn,
    .getEnvFunc   = getFirstLastFuncEnv,
    .initFunc     = functionSetup,
    .processFunc  = cachedLastRowFunction,
    .finalizeFunc = firstLastFinalize,
  },
  {
    .name = "_cache_last",
    .type = FUNCTION_TYPE_CACHE_LAST,
    .classification = FUNC_MGT_AGG_FUNC | FUNC_MGT_MULTI_RES_FUNC | FUNC_MGT_SELECT_FUNC | FUNC_MGT_IMPLICIT_TS_FUNC | FUNC_MGT_FORBID_SYSTABLE_FUNC | FUNC_MGT_IGNORE_NULL_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 1,
                   .maxParamNum = -1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = -1,
                                           .validDataType = FUNC_PARAM_SUPPORT_ALL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_VALUE_NODE_NOT_NULL,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_ALL_TYPE}},
    .translateFunc = translateOutFirstIn,
    .getEnvFunc   = getFirstLastFuncEnv,
    .initFunc     = functionSetup,
    .processFunc  = lastFunction,
    .finalizeFunc = firstLastFinalize,
  },
  {
    .name = "_last_row_partial",
    .type = FUNCTION_TYPE_LAST_PARTIAL,
    .classification = FUNC_MGT_AGG_FUNC | FUNC_MGT_SELECT_FUNC | FUNC_MGT_MULTI_RES_FUNC | FUNC_MGT_IMPLICIT_TS_FUNC |
                      FUNC_MGT_FORBID_SYSTABLE_FUNC | FUNC_MGT_PRIMARY_KEY_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 1,
                   .maxParamNum = -1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = -1,
                                           .validDataType = FUNC_PARAM_SUPPORT_ALL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_VALUE_NODE_NOT_NULL,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE}},
    .translateFunc = translateOutVarchar,
    .dynDataRequiredFunc = lastRowDynDataReq,
    .getEnvFunc   = getFirstLastFuncEnv,
    .initFunc     = functionSetup,
    .processFunc  = lastRowFunction,
    .finalizeFunc = firstLastPartialFinalize,
  },
  {
    .name = "_last_row_merge",
    .type = FUNCTION_TYPE_LAST_MERGE,
    .classification = FUNC_MGT_AGG_FUNC | FUNC_MGT_SELECT_FUNC | FUNC_MGT_MULTI_RES_FUNC | FUNC_MGT_IMPLICIT_TS_FUNC |
                      FUNC_MGT_FORBID_SYSTABLE_FUNC | FUNC_MGT_PRIMARY_KEY_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = -1,
                                           .validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_VALUE_NODE_NOT_NULL,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_ALL_TYPE}},
    .translateFunc = translateOutFirstIn,
    .getEnvFunc   = getFirstLastFuncEnv,
    .initFunc     = functionSetup,
    .processFunc  = lastFunctionMerge,
    .finalizeFunc = firstLastFinalize,
  },
  {
    .name = "first",
    .type = FUNCTION_TYPE_FIRST,
    .classification = FUNC_MGT_AGG_FUNC | FUNC_MGT_SELECT_FUNC | FUNC_MGT_MULTI_RES_FUNC | FUNC_MGT_IMPLICIT_TS_FUNC |
                      FUNC_MGT_KEEP_ORDER_FUNC | FUNC_MGT_FORBID_SYSTABLE_FUNC | FUNC_MGT_IGNORE_NULL_FUNC |
                      FUNC_MGT_PRIMARY_KEY_FUNC | FUNC_MGT_TSMA_FUNC | FUNC_MGT_RSMA_FUNC | FUNC_MGT_SQL_WINDOW_AGG_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 1,
                   .maxParamNum = -1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = -1,
                                           .validDataType = FUNC_PARAM_SUPPORT_ALL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_VALUE_NODE_NOT_NULL,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_ALL_TYPE}},
    .translateFunc = translateOutFirstIn,
    .dynDataRequiredFunc = firstDynDataReq,
    .getEnvFunc   = getFirstLastFuncEnv,
    .initFunc     = firstLastFunctionSetup,
    .processFunc  = firstFunction,
    .sprocessFunc = firstLastScalarFunction,
    .finalizeFunc = firstLastFinalize,
    .pPartialFunc = "_first_partial",
    .pStateFunc = "_first_state",
    .pMergeFunc   = "_first_merge",
    .combineFunc  = firstCombine,
  },
  {
    .name = "_first_partial",
    .type = FUNCTION_TYPE_FIRST_PARTIAL,
    .classification = FUNC_MGT_AGG_FUNC | FUNC_MGT_SELECT_FUNC | FUNC_MGT_MULTI_RES_FUNC | FUNC_MGT_IMPLICIT_TS_FUNC |
                      FUNC_MGT_FORBID_SYSTABLE_FUNC | FUNC_MGT_IGNORE_NULL_FUNC | FUNC_MGT_PRIMARY_KEY_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 1,
                   .maxParamNum = -1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = -1,
                                           .validDataType = FUNC_PARAM_SUPPORT_ALL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE}},
    .translateFunc = translateOutVarchar,
    .dynDataRequiredFunc = firstDynDataReq,
    .getEnvFunc   = getFirstLastFuncEnv,
    .initFunc     = functionSetup,
    .processFunc  = firstFunction,
    .finalizeFunc = firstLastPartialFinalize,
    .combineFunc  = firstCombine,
  },
  {
    .name = "_first_merge",
    .type = FUNCTION_TYPE_FIRST_MERGE,
    .classification = FUNC_MGT_AGG_FUNC | FUNC_MGT_SELECT_FUNC | FUNC_MGT_MULTI_RES_FUNC | FUNC_MGT_IMPLICIT_TS_FUNC |
                      FUNC_MGT_FORBID_SYSTABLE_FUNC | FUNC_MGT_IGNORE_NULL_FUNC | FUNC_MGT_PRIMARY_KEY_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = -1,
                                           .validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_ALL_TYPE}},
    .translateFunc = translateOutFirstIn,
    .getEnvFunc   = getFirstLastFuncEnv,
    .initFunc     = functionSetup,
    .processFunc  = firstFunctionMerge,
    .finalizeFunc = firstLastFinalize,
    .combineFunc  = firstCombine,
    .pPartialFunc = "_first_state_merge",
    .pMergeFunc = "_first_merge",
  },
  {
    .name = "last",
    .type = FUNCTION_TYPE_LAST,
    .classification = FUNC_MGT_AGG_FUNC | FUNC_MGT_SELECT_FUNC | FUNC_MGT_MULTI_RES_FUNC | FUNC_MGT_IMPLICIT_TS_FUNC |
                      FUNC_MGT_KEEP_ORDER_FUNC | FUNC_MGT_FORBID_SYSTABLE_FUNC | FUNC_MGT_IGNORE_NULL_FUNC |
                      FUNC_MGT_PRIMARY_KEY_FUNC | FUNC_MGT_TSMA_FUNC | FUNC_MGT_RSMA_FUNC | FUNC_MGT_SQL_WINDOW_AGG_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 1,
                   .maxParamNum = -1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = -1,
                                           .validDataType = FUNC_PARAM_SUPPORT_ALL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_VALUE_NODE_NOT_NULL,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_ALL_TYPE}},
    .translateFunc = translateOutFirstIn,
    .dynDataRequiredFunc = lastDynDataReq,
    .getEnvFunc   = getFirstLastFuncEnv,
    .initFunc     = firstLastFunctionSetup,
    .processFunc  = lastFunction,
    .sprocessFunc = firstLastScalarFunction,
    .finalizeFunc = firstLastFinalize,
    .pPartialFunc = "_last_partial",
    .pStateFunc = "_last_state",
    .pMergeFunc   = "_last_merge",
    .combineFunc  = lastCombine,
  },
  {
    .name = "_last_partial",
    .type = FUNCTION_TYPE_LAST_PARTIAL,
    .classification = FUNC_MGT_AGG_FUNC | FUNC_MGT_SELECT_FUNC | FUNC_MGT_MULTI_RES_FUNC | FUNC_MGT_IMPLICIT_TS_FUNC |
                      FUNC_MGT_FORBID_SYSTABLE_FUNC | FUNC_MGT_IGNORE_NULL_FUNC | FUNC_MGT_PRIMARY_KEY_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 1,
                   .maxParamNum = -1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = -1,
                                           .validDataType = FUNC_PARAM_SUPPORT_ALL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_VALUE_NODE_NOT_NULL,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE}},
    .translateFunc = translateOutVarchar,
    .dynDataRequiredFunc = lastDynDataReq,
    .getEnvFunc   = getFirstLastFuncEnv,
    .initFunc     = functionSetup,
    .processFunc  = lastFunction,
    .finalizeFunc = firstLastPartialFinalize,
    .combineFunc  = lastCombine,
  },
  {
    .name = "_last_merge",
    .type = FUNCTION_TYPE_LAST_MERGE,
    .classification = FUNC_MGT_AGG_FUNC | FUNC_MGT_SELECT_FUNC | FUNC_MGT_MULTI_RES_FUNC | FUNC_MGT_IMPLICIT_TS_FUNC |
                      FUNC_MGT_FORBID_SYSTABLE_FUNC | FUNC_MGT_IGNORE_NULL_FUNC | FUNC_MGT_PRIMARY_KEY_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 1,
                   .maxParamNum = -1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = -1,
                                           .validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_ALL_TYPE}},
    .translateFunc = translateOutFirstIn,
    .getEnvFunc   = getFirstLastFuncEnv,
    .initFunc     = functionSetup,
    .processFunc  = lastFunctionMerge,
    .finalizeFunc = firstLastFinalize,
    .combineFunc  = lastCombine,
    .pPartialFunc = "_last_state_merge",
    .pMergeFunc = "_last_merge",
  },
  {
    .name = "twa",
    .type = FUNCTION_TYPE_TWA,
    .classification = FUNC_MGT_AGG_FUNC | FUNC_MGT_TIMELINE_FUNC | FUNC_MGT_INTERVAL_INTERPO_FUNC |
                      FUNC_MGT_IMPLICIT_TS_FUNC | FUNC_MGT_FORBID_SYSTABLE_FUNC | FUNC_MGT_PRIMARY_KEY_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_NUMERIC_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_DOUBLE_TYPE}},
    .translateFunc = translateOutDouble,
    .dataRequiredFunc = statisDataRequired,
    .getEnvFunc    = getTwaFuncEnv,
    .initFunc      = twaFunctionSetup,
    .processFunc   = twaFunction,
    .sprocessFunc  = twaScalarFunction,
    .finalizeFunc  = twaFinalize,
  },
  {
    .name = "histogram",
    .type = FUNCTION_TYPE_HISTOGRAM,
    .classification = FUNC_MGT_AGG_FUNC | FUNC_MGT_MULTI_ROWS_FUNC |
                      FUNC_MGT_FORBID_FILL_FUNC | FUNC_MGT_PARTITION_FIRST_AGG,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 4,
                   .maxParamNum = 4,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = false,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_NUMERIC_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .inputParaInfo[0][1] = {.isLastParam = false,
                                           .startParam = 2,
                                           .endParam = 2,
                                           .validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_VALUE_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_HAS_FIXED_VALUE,
                                           .fixedValueSize = 3,
                                           .fixedStrValue = {"user_input", "linear_bin", "log_bin"}},
                   .inputParaInfo[0][2] = {.isLastParam = false,
                                           .startParam = 3,
                                           .endParam = 3,
                                           .validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_VALUE_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .inputParaInfo[0][3] = {.isLastParam = true,
                                           .startParam = 4,
                                           .endParam = 4,
                                           .validDataType = FUNC_PARAM_SUPPORT_INTEGER_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_VALUE_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_HAS_FIXED_VALUE,
                                           .fixedValueSize = 2,
                                           .fixedNumValue = {0, 1}},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE}},
    .translateFunc = translateHitogram,
    .getEnvFunc   = getHistogramFuncEnv,
    .initFunc     = histogramFunctionSetup,
    .processFunc  = histogramFunction,
    .sprocessFunc = histogramScalarFunction,
    .finalizeFunc = histogramFinalize,
    .combineFunc  = histogramCombine,
    .pPartialFunc = "_histogram_partial",
    .pMergeFunc   = "_histogram_merge",
  },
  {
    .name = "_histogram_partial",
    .type = FUNCTION_TYPE_HISTOGRAM_PARTIAL,
    .classification = FUNC_MGT_AGG_FUNC | FUNC_MGT_MULTI_ROWS_FUNC | FUNC_MGT_FORBID_FILL_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 4,
                   .maxParamNum = 4,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = false,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_NUMERIC_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .inputParaInfo[0][1] = {.isLastParam = false,
                                           .startParam = 2,
                                           .endParam = 2,
                                           .validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_VALUE_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_HAS_FIXED_VALUE,
                                           .fixedValueSize = 3,
                                           .fixedStrValue = {"user_input", "linear_bin", "log_bin"}},
                   .inputParaInfo[0][2] = {.isLastParam = false,
                                           .startParam = 3,
                                           .endParam = 3,
                                           .validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_VALUE_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .inputParaInfo[0][3] = {.isLastParam = true,
                                           .startParam = 4,
                                           .endParam = 4,
                                           .validDataType = FUNC_PARAM_SUPPORT_INTEGER_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_VALUE_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_HAS_FIXED_VALUE,
                                           .fixedValueSize = 2,
                                           .fixedNumValue = {0, 1}},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE}},
    .translateFunc = translateHistogramPartial,
    .getEnvFunc   = getHistogramFuncEnv,
    .initFunc     = histogramFunctionSetup,
    .processFunc  = histogramFunctionPartial,
    .finalizeFunc = histogramPartialFinalize,
    .combineFunc  = histogramCombine,
  },
  {
    .name = "_histogram_merge",
    .type = FUNCTION_TYPE_HISTOGRAM_MERGE,
    .classification = FUNC_MGT_AGG_FUNC | FUNC_MGT_MULTI_ROWS_FUNC | FUNC_MGT_FORBID_FILL_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE}},
    .translateFunc = translateOutVarchar,
    .getEnvFunc   = getHistogramFuncEnv,
    .initFunc     = functionSetup,
    .processFunc  = histogramFunctionMerge,
    .finalizeFunc = histogramFinalize,
    .combineFunc  = histogramCombine,
  },
  {
    .name = "hyperloglog",
    .type = FUNCTION_TYPE_HYPERLOGLOG,
    .classification = FUNC_MGT_AGG_FUNC | FUNC_MGT_COUNT_LIKE_FUNC |
                      FUNC_MGT_PARTITION_FIRST_AGG,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_ALL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_BIGINT_TYPE}},
    .translateFunc = translateOutBigInt,
    .getEnvFunc   = getHLLFuncEnv,
    .initFunc     = functionSetup,
    .processFunc  = hllFunction,
    .sprocessFunc = hllScalarFunction,
    .finalizeFunc = hllFinalize,
    .combineFunc  = hllCombine,
    .pPartialFunc = "_hyperloglog_partial",
    .pMergeFunc   = "_hyperloglog_merge",
  },
  {
    .name = "_hyperloglog_partial",
    .type = FUNCTION_TYPE_HYPERLOGLOG_PARTIAL,
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_ALL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE}},
    .classification = FUNC_MGT_AGG_FUNC | FUNC_MGT_COUNT_LIKE_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .translateFunc = translateOutVarchar,
    .getEnvFunc   = getHLLFuncEnv,
    .initFunc     = functionSetup,
    .processFunc  = hllFunction,
    .finalizeFunc = hllPartialFinalize,
    .combineFunc  = hllCombine,
  },
  {
    .name = "_hyperloglog_merge",
    .type = FUNCTION_TYPE_HYPERLOGLOG_MERGE,
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_BIGINT_TYPE}},
    .classification = FUNC_MGT_AGG_FUNC | FUNC_MGT_COUNT_LIKE_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .translateFunc = translateOutBigInt,
    .getEnvFunc   = getHLLFuncEnv,
    .initFunc     = functionSetup,
    .processFunc  = hllFunctionMerge,
    .finalizeFunc = hllFinalize,
    .combineFunc  = hllCombine,
    .pMergeFunc = "_hyperloglog_merge",
  },
  {
    .name = "diff",
    .type = FUNCTION_TYPE_DIFF,
    .classification = FUNC_MGT_INDEFINITE_ROWS_FUNC | FUNC_MGT_SELECT_FUNC | FUNC_MGT_TIMELINE_FUNC | FUNC_MGT_IMPLICIT_TS_FUNC | FUNC_MGT_PROCESS_BY_ROW |
                      FUNC_MGT_KEEP_ORDER_FUNC | FUNC_MGT_CUMULATIVE_FUNC | FUNC_MGT_FORBID_SYSTABLE_FUNC | FUNC_MGT_PRIMARY_KEY_FUNC |
                      FUNC_MGT_DEGRADED_TIMELINE_ROW_ORDER_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 2,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = false,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_NUMERIC_TYPE | FUNC_PARAM_SUPPORT_TIMESTAMP_TYPE | FUNC_PARAM_SUPPORT_BOOL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .inputParaInfo[0][1] = {.isLastParam = true,
                                           .startParam = 2,
                                           .endParam = 2,
                                           .validDataType = FUNC_PARAM_SUPPORT_INTEGER_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_VALUE_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_HAS_FIXED_VALUE,
                                           .fixedValueSize = 4,
                                           .fixedNumValue = {0, 1, 2, 3}},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_BIGINT_TYPE | FUNC_PARAM_SUPPORT_DOUBLE_TYPE}},
    .translateFunc = translateDiff,
    .getEnvFunc   = getDiffFuncEnv,
    .initFunc     = diffFunctionSetup,
    .processFunc  = diffFunction,
    .sprocessFunc = diffScalarFunction,
    .finalizeFunc = functionFinalize,
    .estimateReturnRowsFunc = diffEstReturnRows,
    .processFuncByRow  = diffFunctionByRow,
  },
  {
    .name = "statecount",
    .type = FUNCTION_TYPE_STATE_COUNT,
    .classification = FUNC_MGT_INDEFINITE_ROWS_FUNC | FUNC_MGT_SELECT_FUNC | FUNC_MGT_TIMELINE_FUNC |
                      FUNC_MGT_IMPLICIT_TS_FUNC | FUNC_MGT_KEEP_ORDER_FUNC | FUNC_MGT_CUMULATIVE_FUNC |
                      FUNC_MGT_FORBID_SYSTABLE_FUNC | FUNC_MGT_DEGRADED_TIMELINE_ROW_ORDER_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 3,
                   .maxParamNum = 3,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = false,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_NUMERIC_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .inputParaInfo[0][1] = {.isLastParam = false,
                                           .startParam = 2,
                                           .endParam = 2,
                                           .validDataType = FUNC_PARAM_SUPPORT_STRING_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_VALUE_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_HAS_FIXED_VALUE,
                                           .fixedValueSize = 6,
                                           .fixedStrValue = {"LT", "GT", "LE", "GE", "NE", "EQ"}},
                   .inputParaInfo[0][2] = {.isLastParam = true,
                                           .startParam = 3,
                                           .endParam = 3,
                                           .validDataType = FUNC_PARAM_SUPPORT_DOUBLE_TYPE | FUNC_PARAM_SUPPORT_BIGINT_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_VALUE_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_BIGINT_TYPE}},
    .translateFunc = translateOutBigInt,
    .getEnvFunc   = getStateFuncEnv,
    .initFunc     = functionSetup,
    .processFunc  = stateCountFunction,
    .sprocessFunc = stateCountScalarFunction,
    .finalizeFunc = NULL,
    .estimateReturnRowsFunc = stateCountEstReturnRows,
  },
  {
    .name = "stateduration",
    .type = FUNCTION_TYPE_STATE_DURATION,
    .classification = FUNC_MGT_INDEFINITE_ROWS_FUNC | FUNC_MGT_SELECT_FUNC | FUNC_MGT_TIMELINE_FUNC |
                      FUNC_MGT_IMPLICIT_TS_FUNC | FUNC_MGT_KEEP_ORDER_FUNC | FUNC_MGT_CUMULATIVE_FUNC |
                      FUNC_MGT_FORBID_SYSTABLE_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 3,
                   .maxParamNum = 4,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = false,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_NUMERIC_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .inputParaInfo[0][1] = {.isLastParam = false,
                                           .startParam = 2,
                                           .endParam = 2,
                                           .validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_VALUE_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_HAS_FIXED_VALUE,
                                           .fixedValueSize = 6,
                                           .fixedStrValue = {"LT", "GT", "LE", "GE", "NE", "EQ"}},
                   .inputParaInfo[0][2] = {.isLastParam = false,
                                           .startParam = 3,
                                           .endParam = 3,
                                           .validDataType = FUNC_PARAM_SUPPORT_DOUBLE_TYPE | FUNC_PARAM_SUPPORT_BIGINT_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_VALUE_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .inputParaInfo[0][3] = {.isLastParam = true,
                                           .startParam = 4,
                                           .endParam = 4,
                                           .validDataType = FUNC_PARAM_SUPPORT_BIGINT_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_VALUE_NODE,
                                           .paramAttribute = FUNC_PARAM_MUST_BE_TIME_UNIT,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_BIGINT_TYPE}},
    .translateFunc = translateOutBigInt,
    .getEnvFunc   = getStateFuncEnv,
    .initFunc     = functionSetup,
    .processFunc  = stateDurationFunction,
    .sprocessFunc = stateDurationScalarFunction,
    .finalizeFunc = NULL,
    .estimateReturnRowsFunc = stateDurationEstReturnRows,
  },
  {
    .name = "csum",
    .type = FUNCTION_TYPE_CSUM,
    .classification = FUNC_MGT_INDEFINITE_ROWS_FUNC | FUNC_MGT_SELECT_FUNC | FUNC_MGT_TIMELINE_FUNC | FUNC_MGT_IMPLICIT_TS_FUNC |
                      FUNC_MGT_CUMULATIVE_FUNC | FUNC_MGT_KEEP_ORDER_FUNC | FUNC_MGT_FORBID_SYSTABLE_FUNC |
                      FUNC_MGT_DEGRADED_TIMELINE_ROW_ORDER_FUNC | FUNC_MGT_SQL_WINDOW_ORDER_FUNC |
                      FUNC_MGT_SQL_WINDOW_AGG_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_NUMERIC_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_BIGINT_TYPE | FUNC_PARAM_SUPPORT_DOUBLE_TYPE | FUNC_PARAM_SUPPORT_UBIGINT_TYPE}},
    .translateFunc = translateCsum,
    .getEnvFunc   = getCsumFuncEnv,
    .initFunc     = functionSetup,
    .processFunc  = csumFunction,
    .sprocessFunc = csumScalarFunction,
    .finalizeFunc = NULL,
    .estimateReturnRowsFunc = csumEstReturnRows,
  },
  {
    .name = "mavg",
    .type = FUNCTION_TYPE_MAVG,
    .classification = FUNC_MGT_INDEFINITE_ROWS_FUNC | FUNC_MGT_SELECT_FUNC | FUNC_MGT_TIMELINE_FUNC |
                      FUNC_MGT_IMPLICIT_TS_FUNC | FUNC_MGT_KEEP_ORDER_FUNC | FUNC_MGT_CUMULATIVE_FUNC |
                      FUNC_MGT_FORBID_SYSTABLE_FUNC | FUNC_MGT_DEGRADED_TIMELINE_ROW_ORDER_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 2,
                   .maxParamNum = 2,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = false,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_NUMERIC_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .inputParaInfo[0][1] = {.isLastParam = true,
                                           .startParam = 2,
                                           .endParam = 2,
                                           .validDataType = FUNC_PARAM_SUPPORT_INTEGER_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_VALUE_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_HAS_RANGE,
                                           .range = {.iMinVal = 1, .iMaxVal = SAMPLE_QUERY_LIMIT}},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_DOUBLE_TYPE}},
    .translateFunc = translateOutDouble,
    .getEnvFunc   = getMavgFuncEnv,
    .initFunc     = mavgFunctionSetup,
    .processFunc  = mavgFunction,
    .sprocessFunc = mavgScalarFunction,
    .finalizeFunc = NULL,
    .estimateReturnRowsFunc = mavgEstReturnRows,
  },
  {
    .name = "sample",
    .type = FUNCTION_TYPE_SAMPLE,
    .classification = FUNC_MGT_AGG_FUNC | FUNC_MGT_SELECT_FUNC | FUNC_MGT_MULTI_ROWS_FUNC |
                      FUNC_MGT_FORBID_FILL_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 2,
                   .maxParamNum = 2,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = false,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_ALL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .inputParaInfo[0][1] = {
                       .isLastParam = true, .startParam = 2, .endParam = 2,
                       .validDataType = FUNC_PARAM_SUPPORT_INTEGER_TYPE,
                       .validNodeType = FUNC_PARAM_SUPPORT_VALUE_NODE,
                       .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                       .valueRangeFlag = FUNC_PARAM_HAS_RANGE,
                       .range = {.iMinVal = 1, .iMaxVal = SAMPLE_QUERY_LIMIT}},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_ALL_TYPE}},
    .translateFunc = translateSampleTail,
    .getEnvFunc   = getSampleFuncEnv,
    .initFunc     = sampleFunctionSetup,
    .processFunc  = sampleFunction,
    .sprocessFunc = sampleScalarFunction,
    .finalizeFunc = sampleFinalize,
  },
  {
    .name = "tail",
    .type = FUNCTION_TYPE_TAIL,
    .classification = FUNC_MGT_SELECT_FUNC | FUNC_MGT_INDEFINITE_ROWS_FUNC | FUNC_MGT_IMPLICIT_TS_FUNC | FUNC_MGT_KEEP_ORDER_FUNC |
                      FUNC_MGT_FORBID_FILL_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 2,
                   .maxParamNum = 3,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = false,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_ALL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .inputParaInfo[0][1] = {.isLastParam = false,
                                           .startParam = 2,
                                           .endParam = 2,
                                           .validDataType = FUNC_PARAM_SUPPORT_INTEGER_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_VALUE_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_HAS_RANGE,
                                           .range = {.iMinVal = 1, .iMaxVal = 100}},
                   .inputParaInfo[0][2] = {.isLastParam = true,
                                           .startParam = 3,
                                           .endParam = 3,
                                           .validDataType = FUNC_PARAM_SUPPORT_INTEGER_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_VALUE_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_HAS_RANGE,
                                           .range = {.iMinVal = 0, .iMaxVal = 100}},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_ALL_TYPE}},
    .translateFunc = translateSampleTail,
    .getEnvFunc   = getTailFuncEnv,
    .initFunc     = tailFunctionSetup,
    .processFunc  = tailFunction,
    .sprocessFunc = tailScalarFunction,
    .finalizeFunc = tailFinalize,
    .estimateReturnRowsFunc = tailEstReturnRows,
  },
  {
    .name = "unique",
    .type = FUNCTION_TYPE_UNIQUE,
    .classification = FUNC_MGT_SELECT_FUNC | FUNC_MGT_INDEFINITE_ROWS_FUNC | FUNC_MGT_IMPLICIT_TS_FUNC |
                      FUNC_MGT_FORBID_SYSTABLE_FUNC | FUNC_MGT_PRIMARY_KEY_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_ALL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_MUST_HAVE_COLUMN,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_ALL_TYPE}},
    .translateFunc = translateOutFirstIn,
    .getEnvFunc   = getUniqueFuncEnv,
    .initFunc     = uniqueFunctionSetup,
    .processFunc  = uniqueFunction,
    .sprocessFunc = uniqueScalarFunction,
    .finalizeFunc = NULL,
  },
  {
    .name = "mode",
    .type = FUNCTION_TYPE_MODE,
    .classification = FUNC_MGT_AGG_FUNC | FUNC_MGT_SELECT_FUNC | FUNC_MGT_KEEP_ORDER_FUNC,
    .fqPushCap = 0x2,  // FQ_CAP_PG
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_ALL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_MUST_HAVE_COLUMN,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_ALL_TYPE}},
    .translateFunc = translateOutFirstIn,
    .getEnvFunc   = getModeFuncEnv,
    .initFunc     = modeFunctionSetup,
    .processFunc  = modeFunction,
    .sprocessFunc = modeScalarFunction,
    .finalizeFunc = modeFinalize,
    .cleanupFunc  = modeFunctionCleanupExt,
  },
  {
    .name = "abs",
    .type = FUNCTION_TYPE_ABS,
    .classification = FUNC_MGT_SCALAR_FUNC,
    .fqPushCap = 0x7 | FQ_CAP_SQLSERVER | FQ_CAP_ORACLE,  // FQ_CAP_ALL + SQL Server + Oracle
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_NUMERIC_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_NUMERIC_TYPE}},
    .translateFunc = translateOutNum,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = absFunction,
    .finalizeFunc = NULL,
  },
  {
    .name = "log",
    .type = FUNCTION_TYPE_LOG,
    .classification = FUNC_MGT_SCALAR_FUNC,
    .fqPushCap = 0x7 | FQ_CAP_SQLSERVER | FQ_CAP_ORACLE,  // FQ_CAP_ALL + SQL Server + Oracle
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 2,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = false,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_NUMERIC_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .inputParaInfo[0][1] = {.isLastParam = true,
                                           .startParam = 2,
                                           .endParam = 2,
                                           .validDataType = FUNC_PARAM_SUPPORT_NUMERIC_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_DOUBLE_TYPE}},
    .translateFunc = translateOutDouble,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = logFunction,
    .finalizeFunc = NULL,
  },
  {
    .name = "pow",
    .type = FUNCTION_TYPE_POW,
    .classification = FUNC_MGT_SCALAR_FUNC,
    .fqPushCap = 0x7 | FQ_CAP_SQLSERVER | FQ_CAP_ORACLE,  // FQ_CAP_ALL + SQL Server + Oracle
    .parameters = {.minParamNum = 2,
                   .maxParamNum = 2,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = false,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_NUMERIC_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .inputParaInfo[0][1] = {.isLastParam = true,
                                           .startParam = 2,
                                           .endParam = 2,
                                           .validDataType = FUNC_PARAM_SUPPORT_NUMERIC_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_DOUBLE_TYPE}},
    .translateFunc = translateOutDouble,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = powFunction,
    .finalizeFunc = NULL,
  },
  {
    .name = "sqrt",
    .type = FUNCTION_TYPE_SQRT,
    .classification = FUNC_MGT_SCALAR_FUNC,
    .fqPushCap = 0x7 | FQ_CAP_SQLSERVER | FQ_CAP_ORACLE,  // FQ_CAP_ALL + SQL Server + Oracle
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_NUMERIC_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_DOUBLE_TYPE}},
    .translateFunc = translateOutDouble,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = sqrtFunction,
    .finalizeFunc = NULL,
  },
  {
    .name = "ceil",
    .type = FUNCTION_TYPE_CEIL,
    .classification = FUNC_MGT_SCALAR_FUNC,
    .fqPushCap = 0x7 | FQ_CAP_SQLSERVER | FQ_CAP_ORACLE,  // FQ_CAP_ALL + SQL Server + Oracle
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_NUMERIC_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_NUMERIC_TYPE}},
    .translateFunc = translateOutNum,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = ceilFunction,
    .finalizeFunc = NULL,
  },
  {
    .name = "floor",
    .type = FUNCTION_TYPE_FLOOR,
    .classification = FUNC_MGT_SCALAR_FUNC,
    .fqPushCap = 0x7 | FQ_CAP_SQLSERVER | FQ_CAP_ORACLE,  // FQ_CAP_ALL + SQL Server + Oracle
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_NUMERIC_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_NUMERIC_TYPE}},
    .translateFunc = translateOutNum,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = floorFunction,
    .finalizeFunc = NULL,
  },
  {
    .name = "round",
    .type = FUNCTION_TYPE_ROUND,
    .classification = FUNC_MGT_SCALAR_FUNC,
    .fqPushCap = 0x7 | FQ_CAP_SQLSERVER | FQ_CAP_ORACLE,  // FQ_CAP_ALL + SQL Server + Oracle
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 2,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = false,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_NUMERIC_TYPE | FUNC_PARAM_SUPPORT_DECIMAL_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .inputParaInfo[0][1] = {.isLastParam = true,
                                           .startParam = 2,
                                           .endParam = 2,
                                           .validDataType = FUNC_PARAM_SUPPORT_NUMERIC_TYPE | FUNC_PARAM_SUPPORT_DECIMAL_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_DOUBLE_TYPE | FUNC_PARAM_SUPPORT_DECIMAL_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE}},
    .translateFunc = translateRound,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = roundFunction,
    .finalizeFunc = NULL,
  },
  {
    .name = "sin",
    .type = FUNCTION_TYPE_SIN,
    .classification = FUNC_MGT_SCALAR_FUNC,
    .fqPushCap = 0x7 | FQ_CAP_SQLSERVER | FQ_CAP_ORACLE,  // FQ_CAP_ALL + SQL Server + Oracle
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_NUMERIC_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_DOUBLE_TYPE}},
    .translateFunc = translateOutDouble,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = sinFunction,
    .finalizeFunc = NULL,
  },
  {
    .name = "cos",
    .type = FUNCTION_TYPE_COS,
    .classification = FUNC_MGT_SCALAR_FUNC,
    .fqPushCap = 0x7 | FQ_CAP_SQLSERVER | FQ_CAP_ORACLE,  // FQ_CAP_ALL + SQL Server + Oracle
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_NUMERIC_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_DOUBLE_TYPE}},
    .translateFunc = translateOutDouble,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = cosFunction,
    .finalizeFunc = NULL,
  },
  {
    .name = "tan",
    .type = FUNCTION_TYPE_TAN,
    .classification = FUNC_MGT_SCALAR_FUNC,
    .fqPushCap = 0x7 | FQ_CAP_SQLSERVER | FQ_CAP_ORACLE,  // FQ_CAP_ALL + SQL Server + Oracle
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_NUMERIC_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_DOUBLE_TYPE}},
    .translateFunc = translateOutDouble,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = tanFunction,
    .finalizeFunc = NULL,
  },
  {
    .name = "asin",
    .type = FUNCTION_TYPE_ASIN,
    .classification = FUNC_MGT_SCALAR_FUNC,
    .fqPushCap = 0x7 | FQ_CAP_SQLSERVER | FQ_CAP_ORACLE,  // FQ_CAP_ALL + SQL Server + Oracle
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_NUMERIC_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_DOUBLE_TYPE}},
    .translateFunc = translateOutDouble,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = asinFunction,
    .finalizeFunc = NULL,
  },
  {
    .name = "acos",
    .type = FUNCTION_TYPE_ACOS,
    .classification = FUNC_MGT_SCALAR_FUNC,
    .fqPushCap = 0x7 | FQ_CAP_SQLSERVER | FQ_CAP_ORACLE,  // FQ_CAP_ALL + SQL Server + Oracle
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_NUMERIC_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_DOUBLE_TYPE}},
    .translateFunc = translateOutDouble,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = acosFunction,
    .finalizeFunc = NULL,
  },
  {
    .name = "atan",
    .type = FUNCTION_TYPE_ATAN,
    .classification = FUNC_MGT_SCALAR_FUNC,
    .fqPushCap = 0x7 | FQ_CAP_SQLSERVER | FQ_CAP_ORACLE,  // FQ_CAP_ALL + SQL Server + Oracle
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 2,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = false,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_NUMERIC_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .inputParaInfo[0][1] = {.isLastParam = true,
                                           .startParam = 2,
                                           .endParam = 2,
                                           .validDataType = FUNC_PARAM_SUPPORT_NUMERIC_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_DOUBLE_TYPE}},
    .translateFunc = translateOutDouble,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = atanFunction,
    .finalizeFunc = NULL,
  },
  {
    .name = "length",
    .type = FUNCTION_TYPE_LENGTH,
    .classification = FUNC_MGT_SCALAR_FUNC | FUNC_MGT_STRING_FUNC,
    .fqPushCap = 0x7 | FQ_CAP_SQLSERVER | FQ_CAP_ORACLE,  // FQ_CAP_ALL + SQL Server + Oracle
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_STRING_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE | FUNC_PARAM_SUPPORT_BLOB_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_BIGINT_TYPE}},
    .translateFunc = translateOutBigInt,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = lengthFunction,
    .finalizeFunc = NULL,
  },
  {
    .name = "char_length",
    .type = FUNCTION_TYPE_CHAR_LENGTH,
    .classification = FUNC_MGT_SCALAR_FUNC | FUNC_MGT_STRING_FUNC,
    .fqPushCap = 0x7 | FQ_CAP_SQLSERVER | FQ_CAP_ORACLE,  // FQ_CAP_ALL + SQL Server + Oracle
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE |
                                                            FUNC_PARAM_SUPPORT_NCHAR_TYPE |
                                                            FUNC_PARAM_SUPPORT_VARB_TYPE |
                                                            FUNC_PARAM_SUPPORT_BLOB_TYPE |
                                                            FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_BIGINT_TYPE}},
    .translateFunc = translateOutBigInt,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = charLengthFunction,
    .finalizeFunc = NULL,
  },
  {
    .name = "concat",
    .type = FUNCTION_TYPE_CONCAT,
    .classification = FUNC_MGT_SCALAR_FUNC | FUNC_MGT_STRING_FUNC,
    .fqPushCap = 0x7 | FQ_CAP_SQLSERVER | FQ_CAP_ORACLE,  // FQ_CAP_ALL + SQL Server + Oracle
    .parameters = {.minParamNum = 2,
                   .maxParamNum = 8,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 8,
                                           .validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE | FUNC_PARAM_SUPPORT_NCHAR_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE | FUNC_PARAM_SUPPORT_NCHAR_TYPE}},
    .translateFunc = translateConcat,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = concatFunction,
    .finalizeFunc = NULL,
  },
  {
    .name = "concat_ws",
    .type = FUNCTION_TYPE_CONCAT_WS,
    .classification = FUNC_MGT_SCALAR_FUNC | FUNC_MGT_STRING_FUNC,
    .fqPushCap = 0x7 | FQ_CAP_SQLSERVER,  // FQ_CAP_ALL + SQL Server (phase-2 M2)
    .parameters = {.minParamNum = 3,
                   .maxParamNum = 9,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = false,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE | FUNC_PARAM_SUPPORT_NCHAR_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_VALUE_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .inputParaInfo[0][1] = {.isLastParam = true,
                                           .startParam = 2,
                                           .endParam = 9,
                                           .validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE | FUNC_PARAM_SUPPORT_NCHAR_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE | FUNC_PARAM_SUPPORT_NCHAR_TYPE}},
    .translateFunc = translateConcatWs,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = concatWsFunction,
    .finalizeFunc = NULL,
  },
  {
    .name = "lower",
    .type = FUNCTION_TYPE_LOWER,
    .classification = FUNC_MGT_SCALAR_FUNC | FUNC_MGT_STRING_FUNC,
    .fqPushCap = 0x7 | FQ_CAP_SQLSERVER | FQ_CAP_ORACLE,  // FQ_CAP_ALL + SQL Server + Oracle
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE | FUNC_PARAM_SUPPORT_NCHAR_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE | FUNC_PARAM_SUPPORT_NCHAR_TYPE}},
    .translateFunc = translateOutFirstIn,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = lowerFunction,
    .finalizeFunc = NULL,
  },
  {
    .name = "upper",
    .type = FUNCTION_TYPE_UPPER,
    .classification = FUNC_MGT_SCALAR_FUNC | FUNC_MGT_STRING_FUNC,
    .fqPushCap = 0x7 | FQ_CAP_SQLSERVER | FQ_CAP_ORACLE,  // FQ_CAP_ALL + SQL Server + Oracle
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE | FUNC_PARAM_SUPPORT_NCHAR_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE | FUNC_PARAM_SUPPORT_NCHAR_TYPE}},
    .translateFunc = translateOutFirstIn,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = upperFunction,
    .finalizeFunc = NULL,
  },
  {
    .name = "ltrim",
    .type = FUNCTION_TYPE_LTRIM,
    .classification = FUNC_MGT_SCALAR_FUNC | FUNC_MGT_STRING_FUNC,
    .fqPushCap = 0x7 | FQ_CAP_SQLSERVER | FQ_CAP_ORACLE,  // FQ_CAP_ALL + SQL Server + Oracle
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE | FUNC_PARAM_SUPPORT_NCHAR_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE | FUNC_PARAM_SUPPORT_NCHAR_TYPE}},
    .translateFunc = translateLtrim,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = ltrimFunction,
    .finalizeFunc = NULL,
  },
  {
    .name = "rtrim",
    .type = FUNCTION_TYPE_RTRIM,
    .classification = FUNC_MGT_SCALAR_FUNC | FUNC_MGT_STRING_FUNC,
    .fqPushCap = 0x7 | FQ_CAP_SQLSERVER | FQ_CAP_ORACLE,  // FQ_CAP_ALL + SQL Server + Oracle
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE | FUNC_PARAM_SUPPORT_NCHAR_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE | FUNC_PARAM_SUPPORT_NCHAR_TYPE}},
    .translateFunc = translateRtrim,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = rtrimFunction,
    .finalizeFunc = NULL,
  },
  {
    .name = "substr",
    .type = FUNCTION_TYPE_SUBSTR,
    .classification = FUNC_MGT_SCALAR_FUNC | FUNC_MGT_STRING_FUNC,
    .fqPushCap = 0x7 | FQ_CAP_SQLSERVER | FQ_CAP_ORACLE,  // FQ_CAP_ALL + SQL Server + Oracle
    .parameters = {.minParamNum = 2,
                   .maxParamNum = 3,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = false,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE | FUNC_PARAM_SUPPORT_NCHAR_TYPE | FUNC_PARAM_SUPPORT_BLOB_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .inputParaInfo[0][1] = {.isLastParam = true,
                                           .startParam = 2,
                                           .endParam = 3,
                                           .validDataType = FUNC_PARAM_SUPPORT_INTEGER_TYPE | FUNC_PARAM_SUPPORT_NUMERIC_TYPE | FUNC_PARAM_SUPPORT_DECIMAL_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE | FUNC_PARAM_SUPPORT_NCHAR_TYPE | FUNC_PARAM_SUPPORT_BLOB_TYPE}},
    .translateFunc = translateOutFirstIn,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = substrFunction,
    .finalizeFunc = NULL,
  },
  {
    .name = "cast",
    .type = FUNCTION_TYPE_CAST,
    .classification = FUNC_MGT_SCALAR_FUNC,
    .fqPushCap = FQ_CAP_ALL | FQ_CAP_CAST_TS_INT_PG | FQ_CAP_SQLSERVER | FQ_CAP_ORACLE,  // All dialects support CAST; but only PG supports CAST(timestamp->int) (SQL Server and Oracle keep that sub-capability off, DS 5.3.13 cast row)
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_NUMERIC_TYPE | FUNC_PARAM_SUPPORT_DECIMAL_TYPE | FUNC_PARAM_SUPPORT_BOOL_TYPE | FUNC_PARAM_SUPPORT_VARCHAR_TYPE | FUNC_PARAM_SUPPORT_NCHAR_TYPE | FUNC_PARAM_SUPPORT_GEOMETRY_TYPE | FUNC_PARAM_SUPPORT_BLOB_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE | FUNC_PARAM_SUPPORT_TIMESTAMP_TYPE | FUNC_PARAM_SUPPORT_JSON_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_ALL_TYPE}},
    .translateFunc = translateCast,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = castFunction,
    .finalizeFunc = NULL,
  },
  {
    .name = "to_iso8601",
    .type = FUNCTION_TYPE_TO_ISO8601,
    .classification = FUNC_MGT_SCALAR_FUNC,
    // DS 5.3.13 to_iso8601 row / judged item 7: the Oracle rewrite is only
    // worth pushing if its text is byte-identical to TDengine's.  It is not:
    // toISO8601Function (sclfunc.c) renders the local wall clock plus an
    // `+HHMM` suffix for an IANA session zone, and for a fixed-offset argument
    // it appends the user's string verbatim (`+06`, `Z`), while Oracle's
    // TZH:TZM form spells the offset `+08:00` and its zone-less TO_CHAR form
    // cannot carry a suffix at all.  No dialect pushes this function today;
    // keep it that way rather than shipping an approximation.
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 2,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = false,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_INTEGER_TYPE | FUNC_PARAM_SUPPORT_TIMESTAMP_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .inputParaInfo[0][1] = {.isLastParam = true,
                                           .startParam = 2,
                                           .endParam = 2,
                                           .validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_VALUE_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE}},
    .translateFunc = translateToIso8601,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = toISO8601Function,
    .finalizeFunc = NULL,
  },
  {
    .name = "to_unixtimestamp",
    .type = FUNCTION_TYPE_TO_UNIXTIMESTAMP,
    .classification = FUNC_MGT_SCALAR_FUNC,
    .fqPushCap = 0x7 | FQ_CAP_SQLSERVER | FQ_CAP_ORACLE,  // + SQL Server (phase-2 M4) + Oracle
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 2,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = false,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE | FUNC_PARAM_SUPPORT_NCHAR_TYPE | FUNC_PARAM_SUPPORT_TIMESTAMP_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .inputParaInfo[0][1] = {.isLastParam = true,
                                           .startParam = 2,
                                           .endParam = 2,
                                           .validDataType = FUNC_PARAM_SUPPORT_INTEGER_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_VALUE_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_HAS_FIXED_VALUE,
                                           .fixedValueSize = 2,
                                           .fixedNumValue = {0, 1}},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_BIGINT_TYPE | FUNC_PARAM_SUPPORT_TIMESTAMP_TYPE}},
    .translateFunc = translateToUnixtimestamp,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = toUnixtimestampFunction,
    .finalizeFunc = NULL,
  },
  {
    .name = "timetruncate",
    .type = FUNCTION_TYPE_TIMETRUNCATE,
    .classification = FUNC_MGT_SCALAR_FUNC,
    // PG/InfluxDB only.  Oracle stays local (DS 5.3.13 timetruncate row and
    // judged item 2, which defaults this entry to local): the scalar function
    // truncates the *local wall clock* in the session timezone
    // (sclfunc.c timeTruncateFunction - timeVal - (timeVal + tzOffset) % unit)
    // while the only Oracle form available is an absolute-epoch bucket, and
    // the two disagree by the zone offset for every non-UTC client.  The
    // use_current_timezone=0 form truncates toward zero rather than flooring,
    // which is a different rewrite again.  Day/week/month/year units follow a
    // calendar and are already local on every dialect.
    .fqPushCap = 0x6,  // FQ_CAP_PG_INFLUX
    .parameters = {.minParamNum = 2,
                   .maxParamNum = 3,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = false,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE | FUNC_PARAM_SUPPORT_NCHAR_TYPE | FUNC_PARAM_SUPPORT_TIMESTAMP_TYPE | FUNC_PARAM_SUPPORT_INTEGER_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .inputParaInfo[0][1] = {.isLastParam = false,
                                           .startParam = 2,
                                           .endParam = 2,
                                           .validDataType = FUNC_PARAM_SUPPORT_INTEGER_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_VALUE_NODE,
                                           .paramAttribute = FUNC_PARAM_MUST_BE_TIME_UNIT_OR_CALENDAR,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .inputParaInfo[0][2] = {.isLastParam = true,
                                           .startParam = 3,
                                           .endParam = 3,
                                           .validDataType = FUNC_PARAM_SUPPORT_INTEGER_TYPE | FUNC_PARAM_SUPPORT_VARCHAR_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_VALUE_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_TIMESTAMP_TYPE}},
    .translateFunc = translateTimeTruncate,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = timeTruncateFunction,
    .finalizeFunc = NULL,
  },
  {
    .name = "timediff",
    .type = FUNCTION_TYPE_TIMEDIFF,
    .classification = FUNC_MGT_SCALAR_FUNC,
    .fqPushCap = 0x7 | FQ_CAP_SQLSERVER | FQ_CAP_ORACLE,  // + SQL Server (phase-2 M4) + Oracle
    .parameters = {.minParamNum = 2,
                   .maxParamNum = 3,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = false,
                                           .startParam = 1,
                                           .endParam = 2,
                                           .validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE | FUNC_PARAM_SUPPORT_NCHAR_TYPE | FUNC_PARAM_SUPPORT_TIMESTAMP_TYPE | FUNC_PARAM_SUPPORT_INTEGER_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .inputParaInfo[0][1] = {.isLastParam = true,
                                           .startParam = 3,
                                           .endParam = 3,
                                           .validDataType = FUNC_PARAM_SUPPORT_INTEGER_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_VALUE_NODE,
                                           .paramAttribute = FUNC_PARAM_MUST_BE_TIME_UNIT,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_BIGINT_TYPE}},
    .translateFunc = translateAddPrecOutBigint,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = timeDiffFunction,
    .finalizeFunc = NULL,
  },
  {
    .name = "now",
    .type = FUNCTION_TYPE_NOW,
    .classification = FUNC_MGT_SCALAR_FUNC | FUNC_MGT_DATETIME_FUNC | FUNC_MGT_KEEP_ORDER_FUNC,
    .fqPushCap = 0x7 | FQ_CAP_SQLSERVER | FQ_CAP_ORACLE,  // + SQL Server (phase-2 M4) + Oracle
    .parameters = {.minParamNum = 0,
                   .maxParamNum = 1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_INTEGER_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_VALUE_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_TIMESTAMP_TYPE}},
    .translateFunc = translateNowToday,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = nowFunction,
    .finalizeFunc = NULL,
  },
  {
    .name = "today",
    .type = FUNCTION_TYPE_TODAY,
    .classification = FUNC_MGT_SCALAR_FUNC | FUNC_MGT_DATETIME_FUNC | FUNC_MGT_KEEP_ORDER_FUNC,
    .fqPushCap = 0x7 | FQ_CAP_SQLSERVER | FQ_CAP_ORACLE,  // + SQL Server (phase-2 M4) + Oracle
    .parameters = {.minParamNum = 0,
                   .maxParamNum = 0,
                   .paramInfoPattern = 0,
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_TIMESTAMP_TYPE}},
    .translateFunc = translateNowToday,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = todayFunction,
    .finalizeFunc = NULL,
  },
  {
    .name = "timezone",
    .type = FUNCTION_TYPE_TIMEZONE,
    .classification = FUNC_MGT_SYSTEM_INFO_FUNC | FUNC_MGT_SCALAR_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 0,
                   .maxParamNum = 0,
                   .paramInfoPattern = 0,
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE}},
    .translateFunc = translateOutVarchar,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = timezoneFunction,
    .finalizeFunc = NULL,
  },
  {
    .name = "tbname",
    .type = FUNCTION_TYPE_TBNAME,
    .classification = FUNC_MGT_PSEUDO_COLUMN_FUNC | FUNC_MGT_SCAN_PC_FUNC | FUNC_MGT_KEEP_ORDER_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 0,
                   .maxParamNum = 0,
                   .paramInfoPattern = 0,
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE}},
    .translateFunc = translateOutVarchar,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = qPseudoTagFunction,
    .finalizeFunc = NULL,
  },
  {
    .name = "_qstart",
    .type = FUNCTION_TYPE_QSTART,
    .classification = FUNC_MGT_PSEUDO_COLUMN_FUNC | FUNC_MGT_CLIENT_PC_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 0,
                   .maxParamNum = 0,
                   .paramInfoPattern = 0,
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_TIMESTAMP_TYPE}},
    .translateFunc = translateTimePseudoColumn,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = NULL,
    .finalizeFunc = NULL,
  },
  {
    .name = "_qend",
    .type = FUNCTION_TYPE_QEND,
    .classification = FUNC_MGT_PSEUDO_COLUMN_FUNC | FUNC_MGT_CLIENT_PC_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 0,
                   .maxParamNum = 0,
                   .paramInfoPattern = 0,
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_TIMESTAMP_TYPE}},
    .translateFunc = translateTimePseudoColumn,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = NULL,
    .finalizeFunc = NULL,
  },
  {
    .name = "_qduration",
    .type = FUNCTION_TYPE_QDURATION,
    .classification = FUNC_MGT_PSEUDO_COLUMN_FUNC | FUNC_MGT_CLIENT_PC_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 0,
                   .maxParamNum = 0,
                   .paramInfoPattern = 0,
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_BIGINT_TYPE}},
    .translateFunc = translateWduration,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = NULL,
    .finalizeFunc = NULL,
  },
  {
    .name = "_wstart",
    .type = FUNCTION_TYPE_WSTART,
    .classification = FUNC_MGT_PSEUDO_COLUMN_FUNC | FUNC_MGT_WINDOW_PC_FUNC | FUNC_MGT_KEEP_ORDER_FUNC | FUNC_MGT_SKIP_SCAN_CHECK_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 0,
                   .maxParamNum = 0,
                   .paramInfoPattern = 0,
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_TIMESTAMP_TYPE}},
    .translateFunc = translateTimePseudoColumn,
    .getEnvFunc   = getTimePseudoFuncEnv,
    .initFunc     = NULL,
    .sprocessFunc = winStartTsFunction,
    .finalizeFunc = NULL,
  },
  {
    .name = "_wend",
    .type = FUNCTION_TYPE_WEND,
    .classification = FUNC_MGT_PSEUDO_COLUMN_FUNC | FUNC_MGT_WINDOW_PC_FUNC | FUNC_MGT_KEEP_ORDER_FUNC | FUNC_MGT_SKIP_SCAN_CHECK_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 0,
                   .maxParamNum = 0,
                   .paramInfoPattern = 0,
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_TIMESTAMP_TYPE}},
    .translateFunc = translateTimePseudoColumn,
    .getEnvFunc   = getTimePseudoFuncEnv,
    .initFunc     = NULL,
    .sprocessFunc = winEndTsFunction,
    .finalizeFunc = NULL,
  },
  {
    .name = "_wduration",
    .type = FUNCTION_TYPE_WDURATION,
    .classification = FUNC_MGT_PSEUDO_COLUMN_FUNC | FUNC_MGT_WINDOW_PC_FUNC | FUNC_MGT_KEEP_ORDER_FUNC | FUNC_MGT_SKIP_SCAN_CHECK_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 0,
                   .maxParamNum = 0,
                   .paramInfoPattern = 0,
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_BIGINT_TYPE}},
    .translateFunc = translateWduration,
    .getEnvFunc   = getTimePseudoFuncEnv,
    .initFunc     = NULL,
    .sprocessFunc = winDurFunction,
    .finalizeFunc = NULL,
  },
  {
    .name = "to_json",
    .type = FUNCTION_TYPE_TO_JSON,
    .classification = FUNC_MGT_SCALAR_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE | FUNC_PARAM_SUPPORT_NCHAR_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_JSON_TYPE}},
    .translateFunc = translateToJson,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = toJsonFunction,
    .finalizeFunc = NULL,
  },
  {
    .name = "_select_value",
    .type = FUNCTION_TYPE_SELECT_VALUE,
    .classification = FUNC_MGT_AGG_FUNC | FUNC_MGT_SELECT_FUNC | FUNC_MGT_KEEP_ORDER_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .translateFunc = translateSelectValue,
    .getEnvFunc   = getSelectivityFuncEnv,  // todo remove this function later.
    .initFunc     = functionSetup,
    .processFunc  = NULL,
    .finalizeFunc = NULL,
    .pPartialFunc = "_select_value",
    .pMergeFunc   = "_select_value",
  },
  {
    .name = "_block_dist",
    .type = FUNCTION_TYPE_BLOCK_DIST,
    .classification = FUNC_MGT_AGG_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE}},
    .translateFunc = translateOutVarchar,
    .getEnvFunc   = getBlockDistFuncEnv,
    .initFunc     = blockDistSetup,
    .processFunc  = blockDistFunction,
    .finalizeFunc = blockDistFinalize
  },
  {
    .name = "_block_dist_info",
    .type = FUNCTION_TYPE_BLOCK_DIST_INFO,
    .classification = FUNC_MGT_PSEUDO_COLUMN_FUNC | FUNC_MGT_SCAN_PC_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 0,
                   .maxParamNum = 0,
                   .paramInfoPattern = 0,
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE}},
    .translateFunc = translateOutVarchar,
  },
  {
    .name = "_group_key",
    .type = FUNCTION_TYPE_GROUP_KEY,
    .classification = FUNC_MGT_AGG_FUNC | FUNC_MGT_KEEP_ORDER_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .translateFunc = translateGroupKey,
    .getEnvFunc   = getGroupKeyFuncEnv,
    .initFunc     = functionSetup,
    .processFunc  = groupKeyFunction,
    .finalizeFunc = groupKeyFinalize,
    .combineFunc  = groupKeyCombine,
    .pPartialFunc = "_group_key",
    .pMergeFunc   = "_group_key"
  },
  {
    .name = "database",
    .type = FUNCTION_TYPE_DATABASE,
    .classification = FUNC_MGT_SYSTEM_INFO_FUNC | FUNC_MGT_SCALAR_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 0,
                   .maxParamNum = 0,
                   .paramInfoPattern = 0,
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE}},
    .translateFunc = translateOutVarchar,
  },
  {
    .name = "client_version",
    .type = FUNCTION_TYPE_CLIENT_VERSION,
    .classification = FUNC_MGT_SYSTEM_INFO_FUNC | FUNC_MGT_SCALAR_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 0,
                   .maxParamNum = 0,
                   .paramInfoPattern = 0,
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE}},
    .translateFunc = translateOutVarchar,
  },
  {
    .name = "server_version",
    .type = FUNCTION_TYPE_SERVER_VERSION,
    .classification = FUNC_MGT_SYSTEM_INFO_FUNC | FUNC_MGT_SCALAR_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 0,
                   .maxParamNum = 0,
                   .paramInfoPattern = 0,
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE}},
    .translateFunc = translateOutVarchar,
  },
  {
    .name = "server_status",
    .type = FUNCTION_TYPE_SERVER_STATUS,
    .classification = FUNC_MGT_SYSTEM_INFO_FUNC | FUNC_MGT_SCALAR_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 0,
                   .maxParamNum = 0,
                   .paramInfoPattern = 0,
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE}},
    .translateFunc = translateServerStatusFunc,
  },
  {
    .name = "current_user",
    .type = FUNCTION_TYPE_CURRENT_USER,
    .classification = FUNC_MGT_SYSTEM_INFO_FUNC | FUNC_MGT_SCALAR_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 0,
                   .maxParamNum = 0,
                   .paramInfoPattern = 0,
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE}},
    .translateFunc = translateOutVarchar,
  },
  {
    .name = "user",
    .type = FUNCTION_TYPE_USER,
    .classification = FUNC_MGT_SYSTEM_INFO_FUNC | FUNC_MGT_SCALAR_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 0,
                   .maxParamNum = 0,
                   .paramInfoPattern = 0,
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE}},
    .translateFunc = translateOutVarchar,
  },
  {
    .name = "_irowts",
    .type = FUNCTION_TYPE_IROWTS,
    .classification = FUNC_MGT_PSEUDO_COLUMN_FUNC | FUNC_MGT_INTERP_PC_FUNC | FUNC_MGT_KEEP_ORDER_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 0,
                   .maxParamNum = 0,
                   .paramInfoPattern = 0,
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_TIMESTAMP_TYPE}},
    .translateFunc = translateTimePseudoColumn,
    .getEnvFunc   = getTimePseudoFuncEnv,
    .initFunc     = NULL,
    .sprocessFunc = NULL,
    .finalizeFunc = NULL
  },
  {
    .name = "_isfilled",
    .type = FUNCTION_TYPE_ISFILLED,
    .classification = FUNC_MGT_PSEUDO_COLUMN_FUNC | FUNC_MGT_INTERP_PC_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 0,
                   .maxParamNum = 0,
                   .paramInfoPattern = 0,
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_BOOL_TYPE}},
    .translateFunc = translateIsFilledPseudoColumn,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = NULL,
    .finalizeFunc = NULL
  },
  {
    .name = "_tags",
    .type = FUNCTION_TYPE_TAGS,
    .classification = FUNC_MGT_PSEUDO_COLUMN_FUNC | FUNC_MGT_MULTI_RES_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .translateFunc = translateTagsPseudoColumn,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = NULL,
    .finalizeFunc = NULL
  },
  {
    .name = "_table_count",
    .type = FUNCTION_TYPE_TABLE_COUNT,
    .classification = FUNC_MGT_PSEUDO_COLUMN_FUNC | FUNC_MGT_SCAN_PC_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 0,
                   .maxParamNum = 0,
                   .paramInfoPattern = 0,
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_BIGINT_TYPE}},
    .translateFunc = translateOutBigInt,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = NULL,
    .finalizeFunc = NULL
  },
  #ifdef USE_GEOS
  {
    .name = "st_geomfromtext",
    .type = FUNCTION_TYPE_GEOM_FROM_TEXT,
    .classification = FUNC_MGT_SCALAR_FUNC | FUNC_MGT_GEOMETRY_FUNC,
    .fqPushCap = 0x3,  // FQ_CAP_MYSQL_PG
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_STRING_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_GEOMETRY_TYPE}},
    .translateFunc = translateOutGeom,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = geomFromTextFunction,
    .finalizeFunc = NULL
  },
  {
    .name = "st_astext",
    .type = FUNCTION_TYPE_AS_TEXT,
    .classification = FUNC_MGT_SCALAR_FUNC | FUNC_MGT_GEOMETRY_FUNC,
    .fqPushCap = 0x3,  // FQ_CAP_MYSQL_PG
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_GEOMETRY_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_STRING_TYPE}},
    .translateFunc = translateInGeomOutStr,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = asTextFunction,
    .finalizeFunc = NULL
  },
  {
    .name = "st_makepoint",
    .type = FUNCTION_TYPE_MAKE_POINT,
    .classification = FUNC_MGT_SCALAR_FUNC | FUNC_MGT_GEOMETRY_FUNC,
    .fqPushCap = 0x3,  // FQ_CAP_MYSQL_PG
    .parameters = {.minParamNum = 2,
                   .maxParamNum = 2,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 2,
                                           .validDataType = FUNC_PARAM_SUPPORT_NUMERIC_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_GEOMETRY_TYPE}},
    .translateFunc = translateOutGeom,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = makePointFunction,
    .finalizeFunc = NULL
  },
  {
    .name = "st_intersects",
    .type = FUNCTION_TYPE_INTERSECTS,
    .classification = FUNC_MGT_SCALAR_FUNC | FUNC_MGT_GEOMETRY_FUNC,
    .fqPushCap = 0x3,  // FQ_CAP_MYSQL_PG
    .parameters = {.minParamNum = 2,
                   .maxParamNum = 2,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 2,
                                           .validDataType = FUNC_PARAM_SUPPORT_GEOMETRY_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_BOOL_TYPE}},
    .translateFunc = translateIn2GeomOutBool,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = intersectsFunction,
    .finalizeFunc = NULL
  },
  {
    .name = "st_equals",
    .type = FUNCTION_TYPE_EQUALS,
    .classification = FUNC_MGT_SCALAR_FUNC | FUNC_MGT_GEOMETRY_FUNC,
    .fqPushCap = 0x3,  // FQ_CAP_MYSQL_PG
    .parameters = {.minParamNum = 2,
                   .maxParamNum = 2,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 2,
                                           .validDataType = FUNC_PARAM_SUPPORT_GEOMETRY_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_BOOL_TYPE}},
    .translateFunc = translateIn2GeomOutBool,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = equalsFunction,
    .finalizeFunc = NULL
  },
  {
    .name = "st_touches",
    .type = FUNCTION_TYPE_TOUCHES,
    .classification = FUNC_MGT_SCALAR_FUNC | FUNC_MGT_GEOMETRY_FUNC,
    .fqPushCap = 0x3,  // FQ_CAP_MYSQL_PG
    .parameters = {.minParamNum = 2,
                   .maxParamNum = 2,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 2,
                                           .validDataType = FUNC_PARAM_SUPPORT_GEOMETRY_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_BOOL_TYPE}},
    .translateFunc = translateIn2GeomOutBool,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = touchesFunction,
    .finalizeFunc = NULL
  },
  {
    .name = "st_covers",
    .type = FUNCTION_TYPE_COVERS,
    .classification = FUNC_MGT_SCALAR_FUNC | FUNC_MGT_GEOMETRY_FUNC,
    .fqPushCap = 0x2,  // FQ_CAP_PG
    .parameters = {.minParamNum = 2,
                   .maxParamNum = 2,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 2,
                                           .validDataType = FUNC_PARAM_SUPPORT_GEOMETRY_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_BOOL_TYPE}},
    .translateFunc = translateIn2GeomOutBool,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = coversFunction,
    .finalizeFunc = NULL
  },
  {
    .name = "st_contains",
    .type = FUNCTION_TYPE_CONTAINS,
    .classification = FUNC_MGT_SCALAR_FUNC | FUNC_MGT_GEOMETRY_FUNC,
    .fqPushCap = 0x3,  // FQ_CAP_MYSQL_PG
    .parameters = {.minParamNum = 2,
                   .maxParamNum = 2,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 2,
                                           .validDataType = FUNC_PARAM_SUPPORT_GEOMETRY_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_BOOL_TYPE}},
    .translateFunc = translateIn2GeomOutBool,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = containsFunction,
    .finalizeFunc = NULL
  },
  {
    .name = "st_containsproperly",
    .type = FUNCTION_TYPE_CONTAINS_PROPERLY,
    .classification = FUNC_MGT_SCALAR_FUNC | FUNC_MGT_GEOMETRY_FUNC,
    .fqPushCap = 0x2,  // FQ_CAP_PG
    .parameters = {.minParamNum = 2,
                   .maxParamNum = 2,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 2,
                                           .validDataType = FUNC_PARAM_SUPPORT_GEOMETRY_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_BOOL_TYPE}},
    .translateFunc = translateIn2GeomOutBool,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = containsProperlyFunction,
    .finalizeFunc = NULL
  },
#endif
  {
    .name = "_tbuid",
    .type = FUNCTION_TYPE_TBUID,
    .classification = FUNC_MGT_PSEUDO_COLUMN_FUNC | FUNC_MGT_SCAN_PC_FUNC | FUNC_MGT_KEEP_ORDER_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 0,
                   .maxParamNum = 0,
                   .paramInfoPattern = 0,
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_BIGINT_TYPE}},
    .translateFunc = translateOutBigInt,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = qPseudoTagFunction,
    .finalizeFunc = NULL
  },
  {
    .name = "_vgid",
    .type = FUNCTION_TYPE_VGID,
    .classification = FUNC_MGT_PSEUDO_COLUMN_FUNC | FUNC_MGT_SCAN_PC_FUNC | FUNC_MGT_KEEP_ORDER_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 0,
                   .maxParamNum = 0,
                   .paramInfoPattern = 0,
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_INT_TYPE}},
    .translateFunc = translateVgIdColumn,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = qPseudoTagFunction,
    .finalizeFunc = NULL
  },
  {
    .name = "to_timestamp",
    .type = FUNCTION_TYPE_TO_TIMESTAMP,
    .classification = FUNC_MGT_SCALAR_FUNC | FUNC_MGT_DATETIME_FUNC,
    .fqPushCap = 0x7 | FQ_CAP_ORACLE,  // FQ_CAP_ALL
    .parameters = {.minParamNum = 2,
                   .maxParamNum = 2,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 2,
                                           .validDataType = FUNC_PARAM_SUPPORT_STRING_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_TIMESTAMP_TYPE}},
    .translateFunc = translateToTimestamp,
    .getEnvFunc = NULL,
    .initFunc = NULL,
    .sprocessFunc = toTimestampFunction,
    .finalizeFunc = NULL
  },
  {
    .name = "to_char",
    .type = FUNCTION_TYPE_TO_CHAR,
    .classification = FUNC_MGT_SCALAR_FUNC,
    .fqPushCap = 0x7 | FQ_CAP_SQLSERVER | FQ_CAP_ORACLE,  // + SQL Server (phase-2 M4) + Oracle
    .parameters = {.minParamNum = 2,
                   .maxParamNum = 3,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = false,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_TIMESTAMP_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .inputParaInfo[0][1] = {.isLastParam = false,
                                           .startParam = 2,
                                           .endParam = 2,
                                           .validDataType = FUNC_PARAM_SUPPORT_STRING_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .inputParaInfo[0][2] = {.isLastParam = true,
                                           .startParam = 3,
                                           .endParam = 3,
                                           .validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_VALUE_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE}},
    .translateFunc = translateToChar,
    .getEnvFunc = NULL,
    .initFunc = NULL,
    .sprocessFunc = toCharFunction,
    .finalizeFunc = NULL
  },
  {
    .name = "_avg_middle",
    .type = FUNCTION_TYPE_AVG_PARTIAL,
    .classification = FUNC_MGT_AGG_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE}},
    .translateFunc = translateOutVarchar,
    .dataRequiredFunc = statisDataRequired,
    .getEnvFunc   = getAvgFuncEnv,
    .initFunc     = avgFunctionSetup,
    .processFunc  = avgFunctionMerge,
    .finalizeFunc = avgPartialFinalize,
    .combineFunc  = avgCombine,
  },
  {
    .name = "_vgver",
    .type = FUNCTION_TYPE_VGVER,
    .classification = FUNC_MGT_PSEUDO_COLUMN_FUNC | FUNC_MGT_SCAN_PC_FUNC | FUNC_MGT_KEEP_ORDER_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 0,
                   .maxParamNum = 0,
                   .paramInfoPattern = 0,
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_BIGINT_TYPE}},
    .translateFunc = translateOutBigInt,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = qPseudoTagFunction,
    .finalizeFunc = NULL
  },
  {
    .name = "_std_state",
    .type = FUNCTION_TYPE_STD_STATE,
    .classification = FUNC_MGT_AGG_FUNC | FUNC_MGT_TSMA_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_NUMERIC_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE}},
    .translateFunc = translateOutVarchar,
    .getEnvFunc   = getStdFuncEnv,
    .initFunc     = stdFunctionSetup,
    .processFunc  = stdFunction,
    .finalizeFunc = stdPartialFinalize,
    .pPartialFunc = "_std_partial",
    .pMergeFunc   = "_std_state_merge",
  },
  {
    .name = "_std_state_merge",
    .type = FUNCTION_TYPE_STD_STATE_MERGE,
    .classification = FUNC_MGT_AGG_FUNC | FUNC_MGT_TSMA_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE}},
    .translateFunc = translateOutVarchar,
    .getEnvFunc = getStdFuncEnv,
    .initFunc = stdFunctionSetup,
    .processFunc = stdFunctionMerge,
    .finalizeFunc = stdPartialFinalize,
  },
  {
    .name = "_avg_state",
    .type = FUNCTION_TYPE_AVG_STATE,
    .classification = FUNC_MGT_AGG_FUNC | FUNC_MGT_TSMA_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_NUMERIC_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE | FUNC_PARAM_SUPPORT_DECIMAL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE}},
    .translateFunc = translateOutVarchar,
    .getEnvFunc = getAvgFuncEnv,
    .initFunc = avgFunctionSetup,
    .processFunc = avgFunction,
    .finalizeFunc = avgPartialFinalize,
    .pPartialFunc = "_avg_partial",
    .pMergeFunc = "_avg_state_merge"
  },
  {
    .name = "_avg_state_merge",
    .type = FUNCTION_TYPE_AVG_STATE_MERGE,
    .classification = FUNC_MGT_AGG_FUNC | FUNC_MGT_TSMA_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE}},
    .translateFunc = translateOutVarchar,
    .getEnvFunc = getAvgFuncEnv,
    .initFunc = avgFunctionSetup,
    .processFunc = avgFunctionMerge,
    .finalizeFunc = avgPartialFinalize,
  },
  {
    .name = "_spread_state",
    .type = FUNCTION_TYPE_SPREAD_STATE,
    .classification = FUNC_MGT_AGG_FUNC | FUNC_MGT_SPECIAL_DATA_REQUIRED | FUNC_MGT_TSMA_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_NUMERIC_TYPE | FUNC_PARAM_SUPPORT_TIMESTAMP_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE}},
    .translateFunc = translateOutVarchar,
    .getEnvFunc = getSpreadFuncEnv,
    .initFunc = spreadFunctionSetup,
    .processFunc = spreadFunction,
    .finalizeFunc = spreadPartialFinalize,
    .pPartialFunc = "_spread_partial",
    .pMergeFunc = "_spread_state_merge"
  },
  {
    .name = "_spread_state_merge",
    .type = FUNCTION_TYPE_SPREAD_STATE_MERGE,
    .classification = FUNC_MGT_AGG_FUNC | FUNC_MGT_TSMA_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE}},
    .translateFunc = translateOutVarchar,
    .getEnvFunc = getSpreadFuncEnv,
    .initFunc = spreadFunctionSetup,
    .processFunc = spreadFunctionMerge,
    .finalizeFunc = spreadPartialFinalize,
  },
  {
    .name = "_first_state",
    .type = FUNCTION_TYPE_FIRST_STATE,
    .classification = FUNC_MGT_AGG_FUNC | FUNC_MGT_SELECT_FUNC | FUNC_MGT_MULTI_RES_FUNC | FUNC_MGT_IMPLICIT_TS_FUNC |
                      FUNC_MGT_KEEP_ORDER_FUNC | FUNC_MGT_FORBID_SYSTABLE_FUNC | FUNC_MGT_TSMA_FUNC | FUNC_MGT_PRIMARY_KEY_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 1,
                   .maxParamNum = -1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = -1,
                                           .validDataType = FUNC_PARAM_SUPPORT_ALL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_VALUE_NODE_NOT_NULL,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE}},
    .translateFunc = translateOutVarchar,
    .getEnvFunc = getFirstLastFuncEnv,
    .initFunc = functionSetup,
    .processFunc = firstFunction,
    .finalizeFunc = firstLastPartialFinalize,
    .pPartialFunc = "_first_partial",
    .pMergeFunc = "_first_state_merge"
  },
  {
    .name = "_first_state_merge",
    .type = FUNCTION_TYPE_FIRST_STATE_MERGE,
    .classification = FUNC_MGT_AGG_FUNC | FUNC_MGT_SELECT_FUNC | FUNC_MGT_MULTI_RES_FUNC | FUNC_MGT_IMPLICIT_TS_FUNC |
                      FUNC_MGT_KEEP_ORDER_FUNC | FUNC_MGT_FORBID_SYSTABLE_FUNC | FUNC_MGT_TSMA_FUNC | FUNC_MGT_PRIMARY_KEY_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE}},
    .translateFunc = translateOutVarchar,
    .getEnvFunc = getFirstLastFuncEnv,
    .initFunc = functionSetup,
    .processFunc = firstFunctionMerge,
    .finalizeFunc = firstLastPartialFinalize,
  },
  {
    .name = "_last_state",
    .type = FUNCTION_TYPE_LAST_STATE,
    .classification = FUNC_MGT_AGG_FUNC | FUNC_MGT_SELECT_FUNC | FUNC_MGT_MULTI_RES_FUNC | FUNC_MGT_IMPLICIT_TS_FUNC |
                      FUNC_MGT_KEEP_ORDER_FUNC | FUNC_MGT_FORBID_SYSTABLE_FUNC | FUNC_MGT_TSMA_FUNC | FUNC_MGT_PRIMARY_KEY_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 1,
                   .maxParamNum = -1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = -1,
                                           .validDataType = FUNC_PARAM_SUPPORT_ALL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_VALUE_NODE_NOT_NULL,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE}},
    .translateFunc = translateOutVarchar,
    .getEnvFunc = getFirstLastFuncEnv,
    .initFunc = functionSetup,
    .processFunc = lastFunction,
    .finalizeFunc = firstLastPartialFinalize,
    .pPartialFunc = "_last_partial",
    .pMergeFunc = "_last_state_merge"
  },
  {
    .name = "_last_state_merge",
    .type = FUNCTION_TYPE_LAST_STATE_MERGE,
    .classification = FUNC_MGT_AGG_FUNC | FUNC_MGT_SELECT_FUNC | FUNC_MGT_MULTI_RES_FUNC | FUNC_MGT_IMPLICIT_TS_FUNC |
                      FUNC_MGT_KEEP_ORDER_FUNC | FUNC_MGT_FORBID_SYSTABLE_FUNC | FUNC_MGT_TSMA_FUNC | FUNC_MGT_PRIMARY_KEY_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE}},
    .translateFunc = translateOutVarchar,
    .getEnvFunc = getFirstLastFuncEnv,
    .initFunc = functionSetup,
    .processFunc = lastFunctionMerge,
    .finalizeFunc = firstLastPartialFinalize,
  },
  {
    .name = "_hyperloglog_state",
    .type = FUNCTION_TYPE_HYPERLOGLOG_STATE,
    .classification = FUNC_MGT_AGG_FUNC | FUNC_MGT_COUNT_LIKE_FUNC | FUNC_MGT_TSMA_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_ALL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE}},
    .translateFunc = translateOutVarchar,
    .getEnvFunc = getHLLFuncEnv,
    .initFunc = functionSetup,
    .processFunc = hllFunction,
    .finalizeFunc = hllPartialFinalize,
    .pPartialFunc = "_hyperloglog_partial",
    .pMergeFunc = "_hyperloglog_state_merge",
  },
  {
    .name = "_hyperloglog_state_merge",
    .type = FUNCTION_TYPE_HYPERLOGLOG_STATE_MERGE,
    .classification = FUNC_MGT_AGG_FUNC | FUNC_MGT_COUNT_LIKE_FUNC | FUNC_MGT_TSMA_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE}},
    .translateFunc = translateOutVarchar,
    .getEnvFunc = getHLLFuncEnv,
    .initFunc = functionSetup,
    .processFunc = hllFunctionMerge,
    .finalizeFunc = hllPartialFinalize,
  },
  {
    .name = "md5",
    .type = FUNCTION_TYPE_MD5,
    .classification = FUNC_MGT_SCALAR_FUNC,
    .fqPushCap = 0x7 | FQ_CAP_SQLSERVER,  // FQ_CAP_ALL + SQL Server (phase-2 M2)
    .fqArg0NcharPushCapSet = true,
    .fqArg0NcharPushCap = FQ_CAP_NONE,
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_VAR_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE}},
    .translateFunc = translateOutVarchar,
    .getEnvFunc = NULL,
    .initFunc = NULL,
    .sprocessFunc = md5Function,
    .finalizeFunc = NULL
  },
  {
    .name = "_group_const_value",
    .type = FUNCTION_TYPE_GROUP_CONST_VALUE,
    .classification = FUNC_MGT_AGG_FUNC | FUNC_MGT_KEEP_ORDER_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 0,
                   .maxParamNum = 0,
                   .paramInfoPattern = 0,
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_ALL_TYPE}},
    .translateFunc = translateSelectValue,
    .getEnvFunc   = getGroupKeyFuncEnv,
    .initFunc     = functionSetup,
    .processFunc  = groupConstValueFunction,
    .finalizeFunc = groupConstValueFinalize,
  },
  {
    .name = "stddev_pop",
    .type = FUNCTION_TYPE_STDDEV,
    .classification = FUNC_MGT_AGG_FUNC | FUNC_MGT_TSMA_FUNC |
                      FUNC_MGT_PARTITION_FIRST_AGG,
    .fqPushCap = 0x7 | FQ_CAP_SQLSERVER,  // FQ_CAP_ALL + SQL Server (phase-2 M2)
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_NUMERIC_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_DOUBLE_TYPE}},
    .translateFunc = translateOutDouble,
    .getEnvFunc   = getStdFuncEnv,
    .initFunc     = stdFunctionSetup,
    .processFunc  = stdFunction,
    .sprocessFunc = stdScalarFunction,
    .finalizeFunc = stddevFinalize,
    .combineFunc  = stdCombine,
    .pPartialFunc = "_std_partial",
    .pStateFunc = "_std_state",
    .pMergeFunc   = "_stddev_merge"
  },
  {
    .name = "var_pop",
    .type = FUNCTION_TYPE_STDVAR,
    .classification = FUNC_MGT_AGG_FUNC | FUNC_MGT_TSMA_FUNC |
                      FUNC_MGT_PARTITION_FIRST_AGG,
    .fqPushCap = 0x7 | FQ_CAP_SQLSERVER,  // FQ_CAP_ALL + SQL Server (phase-2 M2)
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_NUMERIC_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_DOUBLE_TYPE}},
    .translateFunc = translateOutDouble,
    .getEnvFunc   = getStdFuncEnv,
    .initFunc     = stdFunctionSetup,
    .processFunc  = stdFunction,
    .sprocessFunc = stdScalarFunction,
    .finalizeFunc = stdvarFinalize,
    .combineFunc  = stdCombine,
    .pPartialFunc = "_std_partial",
    .pStateFunc = "_std_state",
    .pMergeFunc   = "_stdvar_merge"
  },
  {
    .name = "crc32",
    .type = FUNCTION_TYPE_CRC32,
    .classification = FUNC_MGT_SCALAR_FUNC,
    .fqPushCap = 0x1,  // FQ_CAP_MYSQL
    .fqArg0NcharPushCapSet = true,
    .fqArg0NcharPushCap = FQ_CAP_NONE,
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_ALL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_UINT_TYPE}},
    .translateFunc = translateOutUnsignedInt,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = crc32Function,
    .finalizeFunc = NULL
  },
  {
    .name = "_stdvar_merge",
    .type = FUNCTION_TYPE_STDVAR_MERGE,
    .classification = FUNC_MGT_AGG_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_DOUBLE_TYPE}},
    .translateFunc = translateOutDouble,
    .getEnvFunc   = getStdFuncEnv,
    .initFunc     = stdFunctionSetup,
    .processFunc  = stdFunctionMerge,
    .finalizeFunc = stdvarFinalize,
    .combineFunc  = stdCombine,
    .pPartialFunc = "_std_state_merge",
    .pMergeFunc = "_stdvar_merge",
  },
  {
    .name = "pi",
    .type = FUNCTION_TYPE_PI,
    .classification = FUNC_MGT_SCALAR_FUNC,
    .fqPushCap = 0x7 | FQ_CAP_SQLSERVER | FQ_CAP_ORACLE,  // FQ_CAP_ALL + SQL Server + Oracle
    .parameters = {.minParamNum = 0,
                   .maxParamNum = 0,
                   .paramInfoPattern = 0,
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_DOUBLE_TYPE}},
    .translateFunc = translateOutDouble,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = piFunction,
    .finalizeFunc = NULL
  },
  {
    .name = "exp",
    .type = FUNCTION_TYPE_EXP,
    .classification = FUNC_MGT_SCALAR_FUNC,
    .fqPushCap = 0x7 | FQ_CAP_SQLSERVER | FQ_CAP_ORACLE,  // FQ_CAP_ALL + SQL Server + Oracle
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_NUMERIC_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_DOUBLE_TYPE}},
    .translateFunc = translateOutDouble,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = expFunction,
    .finalizeFunc = NULL
  },
  {
    .name = "ln",
    .type = FUNCTION_TYPE_LN,
    .classification = FUNC_MGT_SCALAR_FUNC,
    .fqPushCap = 0x7 | FQ_CAP_SQLSERVER | FQ_CAP_ORACLE,  // FQ_CAP_ALL + SQL Server + Oracle
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_NUMERIC_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_DOUBLE_TYPE}},
    .translateFunc = translateOutDouble,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = lnFunction,
    .finalizeFunc = NULL
  },
  {
    .name = "mod",
    .type = FUNCTION_TYPE_MOD,
    .classification = FUNC_MGT_SCALAR_FUNC,
    .fqPushCap = 0x7 | FQ_CAP_SQLSERVER | FQ_CAP_ORACLE,  // FQ_CAP_ALL + SQL Server + Oracle
    .parameters = {.minParamNum = 2,
                   .maxParamNum = 2,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = false,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_NUMERIC_TYPE | FUNC_PARAM_SUPPORT_DECIMAL_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .inputParaInfo[0][1] = {.isLastParam = true,
                                           .startParam = 2,
                                           .endParam = 2,
                                           .validDataType = FUNC_PARAM_SUPPORT_NUMERIC_TYPE | FUNC_PARAM_SUPPORT_DECIMAL_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_DOUBLE_TYPE | FUNC_PARAM_SUPPORT_DECIMAL_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE}},
    .translateFunc = translateMod,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = modFunction,
    .finalizeFunc = NULL
  },
  {
    .name = "sign",
    .type = FUNCTION_TYPE_SIGN,
    .classification = FUNC_MGT_SCALAR_FUNC,
    .fqPushCap = 0x7 | FQ_CAP_SQLSERVER | FQ_CAP_ORACLE,  // FQ_CAP_ALL + SQL Server + Oracle
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_NUMERIC_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_NUMERIC_TYPE}},
    .translateFunc = translateOutNum,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = signFunction,
    .finalizeFunc = NULL
  },
  {
    .name = "degrees",
    .type = FUNCTION_TYPE_DEGREES,
    .classification = FUNC_MGT_SCALAR_FUNC,
    // Oracle has no DEGREES function (ORA-00904), so the call must stay local
    // (Oracle DS 5.3.4.1.1).
    .fqPushCap = 0x7 | FQ_CAP_SQLSERVER,  // FQ_CAP_ALL + SQL Server
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_NUMERIC_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_DOUBLE_TYPE}},
    .translateFunc = translateOutDouble,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = degreesFunction,
    .finalizeFunc = NULL
  },
  {
    .name = "radians",
    .type = FUNCTION_TYPE_RADIANS,
    .classification = FUNC_MGT_SCALAR_FUNC,
    // Oracle has no RADIANS function (ORA-00904), so the call must stay local
    // (Oracle DS 5.3.4.1.1).
    .fqPushCap = 0x7 | FQ_CAP_SQLSERVER,  // FQ_CAP_ALL + SQL Server
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_NUMERIC_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_DOUBLE_TYPE}},
    .translateFunc = translateOutDouble,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = radiansFunction,
    .finalizeFunc = NULL
  },
  {
    .name = "truncate",
    .type = FUNCTION_TYPE_TRUNCATE,
    .classification = FUNC_MGT_SCALAR_FUNC,
    .fqPushCap = 0x7 | FQ_CAP_SQLSERVER | FQ_CAP_ORACLE,  // FQ_CAP_ALL + SQL Server + Oracle
    .parameters = {.minParamNum = 2,
                   .maxParamNum = 2,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = false,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_NUMERIC_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .inputParaInfo[0][1] = {.isLastParam = true,
                                           .startParam = 2,
                                           .endParam = 2,
                                           .validDataType = FUNC_PARAM_SUPPORT_NUMERIC_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_DOUBLE_TYPE}},
    .translateFunc = translateOutFirstIn,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = truncFunction,
    .finalizeFunc = NULL
  },
  {
    .name = "trunc",
    .type = FUNCTION_TYPE_TRUNCATE,
    .classification = FUNC_MGT_SCALAR_FUNC,
    .fqPushCap = 0x7 | FQ_CAP_SQLSERVER | FQ_CAP_ORACLE,  // FQ_CAP_ALL + SQL Server + Oracle
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 2,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = false,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_NUMERIC_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .inputParaInfo[0][1] = {.isLastParam = true,
                                           .startParam = 2,
                                           .endParam = 2,
                                           .validDataType = FUNC_PARAM_SUPPORT_NUMERIC_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_DOUBLE_TYPE}},
    .translateFunc = translateOutFirstIn,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = truncFunction,
    .finalizeFunc = NULL
  },
  {
    .name = "substring",
    .type = FUNCTION_TYPE_SUBSTR,
    .classification = FUNC_MGT_SCALAR_FUNC | FUNC_MGT_STRING_FUNC,
    .fqPushCap = 0x7 | FQ_CAP_SQLSERVER | FQ_CAP_ORACLE,  // FQ_CAP_ALL + SQL Server + Oracle
    .parameters = {.minParamNum = 2,
                   .maxParamNum = 3,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = false,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE | FUNC_PARAM_SUPPORT_NCHAR_TYPE | FUNC_PARAM_SUPPORT_BLOB_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .inputParaInfo[0][1] = {.isLastParam = false,
                                           .startParam = 2,
                                           .endParam = 2,
                                           .validDataType = FUNC_PARAM_SUPPORT_INTEGER_TYPE | FUNC_PARAM_SUPPORT_NUMERIC_TYPE | FUNC_PARAM_SUPPORT_DECIMAL_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .inputParaInfo[0][2] = {.isLastParam = true,
                                           .startParam = 3,
                                           .endParam = 3,
                                           .validDataType = FUNC_PARAM_SUPPORT_INTEGER_TYPE | FUNC_PARAM_SUPPORT_NUMERIC_TYPE | FUNC_PARAM_SUPPORT_DECIMAL_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE | FUNC_PARAM_SUPPORT_NCHAR_TYPE | FUNC_PARAM_SUPPORT_BLOB_TYPE}},
    .translateFunc = translateOutFirstIn,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = substrFunction,
    .finalizeFunc = NULL
  },
  {
    .name = "substring_index",
    .type = FUNCTION_TYPE_SUBSTR_IDX,
    .classification = FUNC_MGT_SCALAR_FUNC | FUNC_MGT_STRING_FUNC,
    .fqPushCap = 0x1,  // FQ_CAP_MYSQL
    .parameters = {.minParamNum = 3,
                   .maxParamNum = 3,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = false,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE | FUNC_PARAM_SUPPORT_NCHAR_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .inputParaInfo[0][1] = {.isLastParam = false,
                                           .startParam = 2,
                                           .endParam = 2,
                                           .validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE | FUNC_PARAM_SUPPORT_NCHAR_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .inputParaInfo[0][2] = {.isLastParam = true,
                                           .startParam = 3,
                                           .endParam = 3,
                                           .validDataType = FUNC_PARAM_SUPPORT_INTEGER_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE | FUNC_PARAM_SUPPORT_NCHAR_TYPE}},
    .translateFunc = translateOutFirstIn,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = substrIdxFunction,
    .finalizeFunc = NULL
  },
  {
    .name = "to_base64",
    .type = FUNCTION_TYPE_BASE64,
    .classification = FUNC_MGT_SCALAR_FUNC | FUNC_MGT_STRING_FUNC,
    .fqPushCap = 0x3,  // FQ_CAP_MYSQL_PG
    .fqArg0NcharPushCapSet = true,
    .fqArg0NcharPushCap = FQ_CAP_NONE,
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_BOOL_TYPE | FUNC_PARAM_SUPPORT_NUMERIC_TYPE | FUNC_PARAM_SUPPORT_DECIMAL_TYPE | FUNC_PARAM_SUPPORT_TIMESTAMP_TYPE | FUNC_PARAM_SUPPORT_VARCHAR_TYPE | FUNC_PARAM_SUPPORT_NCHAR_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE}},
    .translateFunc = translateBase64,
    .getEnvFunc = NULL,
    .initFunc = NULL,
    .sprocessFunc = base64Function,
    .finalizeFunc = NULL
  },
  {
    .name = "char",
    .type = FUNCTION_TYPE_CHAR,
    .classification = FUNC_MGT_SCALAR_FUNC | FUNC_MGT_STRING_FUNC,
    .fqPushCap = 0x7,  // FQ_CAP_ALL
    .parameters = {.minParamNum = 1,
                   .maxParamNum = -1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = -1,
                                           .validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE | FUNC_PARAM_SUPPORT_NCHAR_TYPE | FUNC_PARAM_SUPPORT_NUMERIC_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE}},
    .translateFunc = translateChar,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = charFunction,
    .finalizeFunc = NULL
  },
  {
    .name = "ascii",
    .type = FUNCTION_TYPE_ASCII,
    .classification = FUNC_MGT_SCALAR_FUNC | FUNC_MGT_STRING_FUNC,
    .fqPushCap = 0x7 | FQ_CAP_SQLSERVER | FQ_CAP_ORACLE,  // FQ_CAP_ALL + SQL Server + Oracle
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE | FUNC_PARAM_SUPPORT_NCHAR_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_BIGINT_TYPE}},
    .translateFunc = translateAscii,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = asciiFunction,
    .finalizeFunc = NULL
  },
  {
    .name = "position",
    .type = FUNCTION_TYPE_POSITION,
    .classification = FUNC_MGT_SCALAR_FUNC | FUNC_MGT_STRING_FUNC,
    .fqPushCap = 0x7 | FQ_CAP_SQLSERVER | FQ_CAP_ORACLE,  // FQ_CAP_ALL + SQL Server + Oracle
    .parameters = {.minParamNum = 2,
                   .maxParamNum = 2,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 2,
                                           .validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE | FUNC_PARAM_SUPPORT_NCHAR_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_BIGINT_TYPE}},
    .translateFunc = translateOutBigInt,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = positionFunction,
    .finalizeFunc = NULL
  },
  {
    .name = "trim",
    .type = FUNCTION_TYPE_TRIM,
    .classification = FUNC_MGT_SCALAR_FUNC | FUNC_MGT_STRING_FUNC,
    .fqPushCap = 0x7 | FQ_CAP_SQLSERVER | FQ_CAP_ORACLE,  // FQ_CAP_ALL + SQL Server + Oracle
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 2,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 2,
                                           .validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE | FUNC_PARAM_SUPPORT_NCHAR_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE | FUNC_PARAM_SUPPORT_NCHAR_TYPE}},
    .translateFunc = translateTrim,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = trimFunction,
    .finalizeFunc = NULL
  },
  {
    .name = "replace",
    .type = FUNCTION_TYPE_REPLACE,
    .classification = FUNC_MGT_SCALAR_FUNC | FUNC_MGT_STRING_FUNC,
    .fqPushCap = 0x7 | FQ_CAP_SQLSERVER | FQ_CAP_ORACLE,  // FQ_CAP_ALL + SQL Server + Oracle
    .parameters = {.minParamNum = 3,
                   .maxParamNum = 3,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 3,
                                           .validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE | FUNC_PARAM_SUPPORT_NCHAR_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE | FUNC_PARAM_SUPPORT_NCHAR_TYPE}},
    .translateFunc = translateReplace,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = replaceFunction,
    .finalizeFunc = NULL
  },
  {
    .name = "repeat",
    .type = FUNCTION_TYPE_REPEAT,
    .classification = FUNC_MGT_SCALAR_FUNC | FUNC_MGT_STRING_FUNC,
    .fqPushCap = 0x7 | FQ_CAP_SQLSERVER | FQ_CAP_ORACLE,  // FQ_CAP_ALL + SQL Server + Oracle (RPAD rewrite)
    .parameters = {.minParamNum = 2,
                   .maxParamNum = 2,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = false,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE | FUNC_PARAM_SUPPORT_NCHAR_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .inputParaInfo[0][1] = {.isLastParam = true,
                                           .startParam = 2,
                                           .endParam = 2,
                                           .validDataType = FUNC_PARAM_SUPPORT_INTEGER_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE | FUNC_PARAM_SUPPORT_NCHAR_TYPE}},
    .translateFunc = translateRepeat,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = repeatFunction,
    .finalizeFunc = NULL
  },
  {
    .name = "weekday",
    .type = FUNCTION_TYPE_WEEKDAY,
    .classification = FUNC_MGT_SCALAR_FUNC,
    .fqPushCap = 0x3 | FQ_CAP_SQLSERVER | FQ_CAP_ORACLE,  // + SQL Server (phase-2 M4) + Oracle
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_UNIX_TS_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_BIGINT_TYPE}},
    .translateFunc = translateAddPrecOutBigint,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = weekdayFunction,
    .finalizeFunc = NULL
  },
  {
    .name = "dayofweek",
    .type = FUNCTION_TYPE_DAYOFWEEK,
    .classification = FUNC_MGT_SCALAR_FUNC,
    .fqPushCap = 0x7 | FQ_CAP_SQLSERVER | FQ_CAP_ORACLE,  // + SQL Server (phase-2 M4) + Oracle
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_UNIX_TS_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_BIGINT_TYPE}},
    .translateFunc = translateAddPrecOutBigint,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = dayofweekFunction,
    .finalizeFunc = NULL
  },
  {
    .name = "week",
    .type = FUNCTION_TYPE_WEEK,
    .classification = FUNC_MGT_SCALAR_FUNC,
    .fqPushCap = 0x7 | FQ_CAP_SQLSERVER | FQ_CAP_ORACLE,  // + SQL Server (phase-2 M4) + Oracle
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 2,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = false,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_UNIX_TS_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .inputParaInfo[0][1] = {.isLastParam = true,
                                           .startParam = 2,
                                           .endParam = 2,
                                           .validDataType = FUNC_PARAM_SUPPORT_INTEGER_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_HAS_FIXED_VALUE,
                                           .fixedValueSize = 8,
                                           .fixedNumValue = {0, 1, 2, 3, 4, 5, 6, 7}},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_BIGINT_TYPE}},
    .translateFunc = translateAddPrecOutBigint,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = weekFunction,
    .finalizeFunc = NULL
  },
  {
    .name = "weekofyear",
    .type = FUNCTION_TYPE_WEEKOFYEAR,
    .classification = FUNC_MGT_SCALAR_FUNC,
    .fqPushCap = 0x7 | FQ_CAP_SQLSERVER | FQ_CAP_ORACLE,  // + SQL Server (phase-2 M4) + Oracle
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_UNIX_TS_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_BIGINT_TYPE}},
    .translateFunc = translateAddPrecOutBigint,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = weekofyearFunction,
    .finalizeFunc = NULL
  },
  {
    .name = "rand",
    .type = FUNCTION_TYPE_RAND,
    .classification = FUNC_MGT_SCALAR_FUNC,
    .fqPushCap = 0x7 | FQ_CAP_SQLSERVER,  // FQ_CAP_ALL + SQL Server (phase-2 M2)
    .parameters = {.minParamNum = 0,
                   .maxParamNum = 1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_INTEGER_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_DOUBLE_TYPE}},
    .translateFunc = translateRand,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = randFunction,
    .finalizeFunc = NULL
  },
  {
    .name = "forecast",
    .type = FUNCTION_TYPE_FORECAST,
    .classification = FUNC_MGT_TIMELINE_FUNC | FUNC_MGT_IMPLICIT_TS_FUNC |
                      FUNC_MGT_FORBID_SYSTABLE_FUNC | FUNC_MGT_KEEP_ORDER_FUNC | FUNC_MGT_PRIMARY_KEY_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 1,
                   .maxParamNum = -1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_NUMERIC_TYPE | FUNC_PARAM_SUPPORT_DECIMAL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_BIGINT_TYPE | FUNC_PARAM_SUPPORT_DOUBLE_TYPE | FUNC_PARAM_SUPPORT_UBIGINT_TYPE | FUNC_PARAM_SUPPORT_DECIMAL_TYPE}},
    .translateFunc = translateForecast,
    .getEnvFunc    = getSelectivityFuncEnv,
    .initFunc      = functionSetup,
    .processFunc   = NULL,
    .finalizeFunc  = NULL,
    .estimateReturnRowsFunc = forecastEstReturnRows,
  },
  {
    .name = "_frowts",
    .type = FUNCTION_TYPE_FORECAST_ROWTS,
    .classification = FUNC_MGT_PSEUDO_COLUMN_FUNC | FUNC_MGT_ANALYTICS_PC_FUNC | FUNC_MGT_KEEP_ORDER_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .translateFunc = translateTimePseudoColumn,
    .getEnvFunc   = getTimePseudoFuncEnv,
    .initFunc     = NULL,
    .sprocessFunc = NULL,
    .finalizeFunc = NULL
  },
  {
    .name = "_flow",
    .type = FUNCTION_TYPE_FORECAST_LOW,
    .classification = FUNC_MGT_PSEUDO_COLUMN_FUNC | FUNC_MGT_ANALYTICS_PC_FUNC | FUNC_MGT_KEEP_ORDER_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .translateFunc = translateForecastConf,
    .getEnvFunc   = getForecastConfEnv,
    .initFunc     = NULL,
    .sprocessFunc = NULL,
    .finalizeFunc = NULL
  },
  {
    .name = "_fhigh",
    .type = FUNCTION_TYPE_FORECAST_HIGH,
    .classification = FUNC_MGT_PSEUDO_COLUMN_FUNC | FUNC_MGT_ANALYTICS_PC_FUNC | FUNC_MGT_KEEP_ORDER_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .translateFunc = translateForecastConf,
    .getEnvFunc   = getForecastConfEnv,
    .initFunc     = NULL,
    .sprocessFunc = NULL,
    .finalizeFunc = NULL
  },
  {
    .name = "_irowts_origin",
    .type = FUNCTION_TYPE_IROWTS_ORIGIN,
    .classification = FUNC_MGT_PSEUDO_COLUMN_FUNC | FUNC_MGT_INTERP_PC_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 0,
                   .maxParamNum = 0,
                   .paramInfoPattern = 0,
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_TIMESTAMP_TYPE}},
    .translateFunc = translateTimePseudoColumn,
    .getEnvFunc   = getTimePseudoFuncEnv,
    .initFunc     = NULL,
    .sprocessFunc = NULL,
    .finalizeFunc = NULL
  },
  {
    .name = "_db_usage",
    .type = FUNCTION_TYPE_DB_USAGE,
    .classification = FUNC_MGT_AGG_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE}},
    .translateFunc = translateOutVarchar,
    .getEnvFunc   = getBlockDBUsageFuncEnv,
    .initFunc     = blockDBUsageSetup,
    .processFunc  = blockDBUsageFunction,
    .finalizeFunc = blockDBUsageFinalize
  },
  {
    .name = "_db_usage_info",
    .type = FUNCTION_TYPE_DB_USAGE_INFO,
    .classification = FUNC_MGT_PSEUDO_COLUMN_FUNC | FUNC_MGT_SCAN_PC_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 0,
                   .maxParamNum = 0,
                   .paramInfoPattern = 0,
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE}},
    .translateFunc = translateOutVarchar,
  },
  {
    .name = "cols",
    .fqPushCap = 0x0000,  // FQ_CAP_NONE - TDengine internal
    .translateFunc = invalidColsFunction,
  },
  {
    .name = "greatest",
    .type = FUNCTION_TYPE_GREATEST,
    .classification = FUNC_MGT_SCALAR_FUNC,
    .fqPushCap = 0x7,  // FQ_CAP_ALL
    .parameters = {.minParamNum = 2,
      .maxParamNum = -1,
      .paramInfoPattern = 1,
      .inputParaInfo[0][0] = {.isLastParam = true,
                              .startParam = 1,
                              .endParam = -1,
                              .validDataType = FUNC_PARAM_SUPPORT_NUMERIC_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE | FUNC_PARAM_SUPPORT_BOOL_TYPE | FUNC_PARAM_SUPPORT_TIMESTAMP_TYPE | FUNC_PARAM_SUPPORT_VARCHAR_TYPE | FUNC_PARAM_SUPPORT_NCHAR_TYPE,
                              .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                              .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                              .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
      .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_ALL_TYPE}},
    .translateFunc = translateGreatestleast,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = greatestFunction,
    .finalizeFunc = NULL
  },
  {
    .name = "least",
    .type = FUNCTION_TYPE_LEAST,
    .classification = FUNC_MGT_SCALAR_FUNC,
    .fqPushCap = 0x7,  // FQ_CAP_ALL
    .parameters = {.minParamNum = 2,
      .maxParamNum = -1,
      .paramInfoPattern = 1,
      .inputParaInfo[0][0] = {.isLastParam = true,
                              .startParam = 1,
                              .endParam = -1,
                              .validDataType = FUNC_PARAM_SUPPORT_NUMERIC_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE | FUNC_PARAM_SUPPORT_BOOL_TYPE | FUNC_PARAM_SUPPORT_TIMESTAMP_TYPE | FUNC_PARAM_SUPPORT_VARCHAR_TYPE | FUNC_PARAM_SUPPORT_NCHAR_TYPE,
                              .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                              .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                              .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
      .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_ALL_TYPE}},
    .translateFunc = translateGreatestleast,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = leastFunction,
    .finalizeFunc = NULL
  },
  {
    .name = "_group_id",
    .type = FUNCTION_TYPE_GROUP_ID,
    .classification = FUNC_MGT_PSEUDO_COLUMN_FUNC | FUNC_MGT_WINDOW_PC_FUNC | FUNC_MGT_SKIP_SCAN_CHECK_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 0,
                   .maxParamNum = 0,
                   .paramInfoPattern = 0,
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_BIGINT_TYPE}},
    .translateFunc = translateOutBigInt,
    .getEnvFunc   = getTimePseudoFuncEnv,
    .initFunc     = NULL,
    .sprocessFunc = NULL,
    .finalizeFunc = NULL,
  },
  {
    .name = "_iswindowfilled",
    .type = FUNCTION_TYPE_IS_WINDOW_FILLED,
    .classification = FUNC_MGT_PSEUDO_COLUMN_FUNC | FUNC_MGT_WINDOW_PC_FUNC | FUNC_MGT_SKIP_SCAN_CHECK_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 0,
                   .maxParamNum = 0,
                   .paramInfoPattern = 0,
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_BOOL_TYPE}},
    .translateFunc = translateIsFilledPseudoColumn,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = isWinFilledFunction,
    .finalizeFunc = NULL,
  },
  {
    .name = "_tprev_ts",
    .type = FUNCTION_TYPE_TPREV_TS,
    .classification = FUNC_MGT_PSEUDO_COLUMN_FUNC | FUNC_MGT_PLACE_HOLDER_FUNC | FUNC_MGT_SKIP_SCAN_CHECK_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 0,
                   .maxParamNum = 0,
                   .paramInfoPattern = 0,
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_TIMESTAMP_TYPE}},
    .translateFunc = translatePlaceHolderPseudoColumn,
    .getEnvFunc   = getTimePseudoFuncEnv,
    .initFunc     = NULL,
    .sprocessFunc = streamPseudoScalarFunction,
    .finalizeFunc = NULL,
  },
  {
    .name = "_tcurrent_ts",
    .type = FUNCTION_TYPE_TCURRENT_TS,
    .classification = FUNC_MGT_PSEUDO_COLUMN_FUNC | FUNC_MGT_PLACE_HOLDER_FUNC | FUNC_MGT_SKIP_SCAN_CHECK_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 0,
                   .maxParamNum = 0,
                   .paramInfoPattern = 0,
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_TIMESTAMP_TYPE}},
    .translateFunc = translatePlaceHolderPseudoColumn,
    .getEnvFunc   = getTimePseudoFuncEnv,
    .initFunc     = NULL,
    .sprocessFunc = streamPseudoScalarFunction,
    .finalizeFunc = NULL,
  },
  {
    .name = "_tnext_ts",
    .type = FUNCTION_TYPE_TNEXT_TS,
    .classification = FUNC_MGT_PSEUDO_COLUMN_FUNC | FUNC_MGT_PLACE_HOLDER_FUNC | FUNC_MGT_SKIP_SCAN_CHECK_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 0,
                   .maxParamNum = 0,
                   .paramInfoPattern = 0,
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_TIMESTAMP_TYPE}},
    .translateFunc = translatePlaceHolderPseudoColumn,
    .getEnvFunc   = getTimePseudoFuncEnv,
    .initFunc     = NULL,
    .sprocessFunc = streamPseudoScalarFunction,
    .finalizeFunc = NULL,
  },
  {
    .name = "_twstart",
    .type = FUNCTION_TYPE_TWSTART,
    .classification = FUNC_MGT_PSEUDO_COLUMN_FUNC | FUNC_MGT_PLACE_HOLDER_FUNC | FUNC_MGT_SKIP_SCAN_CHECK_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 0,
                   .maxParamNum = 0,
                   .paramInfoPattern = 0,
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_TIMESTAMP_TYPE}},
    .translateFunc = translatePlaceHolderPseudoColumn,
    .getEnvFunc   = getTimePseudoFuncEnv,
    .initFunc     = NULL,
    .sprocessFunc = streamPseudoScalarFunction,
    .finalizeFunc = NULL,
  },
  {
    .name = "_twend",
    .type = FUNCTION_TYPE_TWEND,
    .classification = FUNC_MGT_PSEUDO_COLUMN_FUNC | FUNC_MGT_PLACE_HOLDER_FUNC | FUNC_MGT_SKIP_SCAN_CHECK_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 0,
                   .maxParamNum = 0,
                   .paramInfoPattern = 0,
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_TIMESTAMP_TYPE}},
    .translateFunc = translatePlaceHolderPseudoColumn,
    .getEnvFunc   = getTimePseudoFuncEnv,
    .initFunc     = NULL,
    .sprocessFunc = streamPseudoScalarFunction,
    .finalizeFunc = NULL,
  },
  {
    .name = "_twduration",
    .type = FUNCTION_TYPE_TWDURATION,
    .classification = FUNC_MGT_PSEUDO_COLUMN_FUNC | FUNC_MGT_PLACE_HOLDER_FUNC | FUNC_MGT_SKIP_SCAN_CHECK_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 0,
                   .maxParamNum = 0,
                   .paramInfoPattern = 0,
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_INTEGER_TYPE}},
    .translateFunc = translatePlaceHolderPseudoColumn,
    .getEnvFunc   = getTimePseudoFuncEnv,
    .initFunc     = NULL,
    .sprocessFunc = streamPseudoScalarFunction,
    .finalizeFunc = NULL,
  },
  {
    .name = "_twrownum",
    .type = FUNCTION_TYPE_TWROWNUM,
    .classification = FUNC_MGT_PSEUDO_COLUMN_FUNC | FUNC_MGT_PLACE_HOLDER_FUNC | FUNC_MGT_SKIP_SCAN_CHECK_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 0,
                   .maxParamNum = 0,
                   .paramInfoPattern = 0,
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_INTEGER_TYPE}},
    .translateFunc = translatePlaceHolderPseudoColumn,
    .getEnvFunc   = getTimePseudoFuncEnv,
    .initFunc     = NULL,
    .sprocessFunc = streamPseudoScalarFunction,
    .finalizeFunc = NULL,
  },
  {
    .name = "_tprev_localtime",
    .type = FUNCTION_TYPE_TPREV_LOCALTIME,
    .classification = FUNC_MGT_PSEUDO_COLUMN_FUNC | FUNC_MGT_PLACE_HOLDER_FUNC | FUNC_MGT_SKIP_SCAN_CHECK_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 0,
                   .maxParamNum = 0,
                   .paramInfoPattern = 0,
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_TIMESTAMP_TYPE}},
    .translateFunc = translatePlaceHolderPseudoColumn,
    .getEnvFunc   = getTimePseudoFuncEnv,
    .initFunc     = NULL,
    .sprocessFunc = streamPseudoScalarFunction,
    .finalizeFunc = NULL,
  },
  {
    .name = "_tnext_localtime",
    .type = FUNCTION_TYPE_TNEXT_LOCALTIME,
    .classification = FUNC_MGT_PSEUDO_COLUMN_FUNC | FUNC_MGT_PLACE_HOLDER_FUNC | FUNC_MGT_SKIP_SCAN_CHECK_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 0,
                   .maxParamNum = 0,
                   .paramInfoPattern = 0,
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_TIMESTAMP_TYPE}},
    .translateFunc = translatePlaceHolderPseudoColumn,
    .getEnvFunc   = getTimePseudoFuncEnv,
    .initFunc     = NULL,
    .sprocessFunc = streamPseudoScalarFunction,
    .finalizeFunc = NULL,
  },
  {
    .name = "_tlocaltime",
    .type = FUNCTION_TYPE_TLOCALTIME,
    .classification = FUNC_MGT_PSEUDO_COLUMN_FUNC | FUNC_MGT_PLACE_HOLDER_FUNC | FUNC_MGT_SKIP_SCAN_CHECK_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 0,
                   .maxParamNum = 0,
                   .paramInfoPattern = 0,
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_TIMESTAMP_TYPE}},
    .translateFunc = translatePlaceHolderPseudoColumn,
    .getEnvFunc   = getTimePseudoFuncEnv,
    .initFunc     = NULL,
    .sprocessFunc = streamPseudoScalarFunction,
    .finalizeFunc = NULL,
  },
  {
    .name = "_tgrpid",
    .type = FUNCTION_TYPE_TGRPID,
    .classification = FUNC_MGT_PSEUDO_COLUMN_FUNC | FUNC_MGT_PLACE_HOLDER_FUNC | FUNC_MGT_SKIP_SCAN_CHECK_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 0,
                   .maxParamNum = 0,
                   .paramInfoPattern = 0,
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_BIGINT_TYPE}},
    .translateFunc = translatePlaceHolderPseudoColumn,
    .getEnvFunc   = getTimePseudoFuncEnv,
    .initFunc     = NULL,
    .sprocessFunc = streamPseudoScalarFunction,
    .finalizeFunc = NULL,
  },
  {
    .name = "_placeholder_column",
    .type = FUNCTION_TYPE_PLACEHOLDER_COLUMN,
    .classification = FUNC_MGT_PSEUDO_COLUMN_FUNC | FUNC_MGT_PLACE_HOLDER_FUNC | FUNC_MGT_SKIP_SCAN_CHECK_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 0,
                   .maxParamNum = 0,
                   .paramInfoPattern = 0,
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_ALL_TYPE},},
    .translateFunc = translatePlaceHolderPseudoColumn,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = streamPseudoScalarFunction,
    .finalizeFunc = NULL,
  },
  {
    .name = "_placeholder_tbname",
    .type = FUNCTION_TYPE_PLACEHOLDER_TBNAME,
    .classification = FUNC_MGT_PSEUDO_COLUMN_FUNC | FUNC_MGT_PLACE_HOLDER_FUNC | FUNC_MGT_SKIP_SCAN_CHECK_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 0,
                   .maxParamNum = 0,
                   .paramInfoPattern = 0,
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE},},
    .translateFunc = translatePlaceHolderPseudoColumn,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = streamPseudoScalarFunction,
    .finalizeFunc = NULL,
  },
  {
    .name = "_tidlestart",
    .type = FUNCTION_TYPE_TIDLESTART,
    .classification = FUNC_MGT_PSEUDO_COLUMN_FUNC | FUNC_MGT_PLACE_HOLDER_FUNC | FUNC_MGT_SKIP_SCAN_CHECK_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 0,
                   .maxParamNum = 0,
                   .paramInfoPattern = 0,
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_TIMESTAMP_TYPE}},
    .translateFunc = translatePlaceHolderPseudoColumn,
    .getEnvFunc   = getTimePseudoFuncEnv,
    .initFunc     = NULL,
    .sprocessFunc = streamPseudoScalarFunction,
    .finalizeFunc = NULL,
  },
  {
    .name = "_tidleend",
    .type = FUNCTION_TYPE_TIDLEEND,
    .classification = FUNC_MGT_PSEUDO_COLUMN_FUNC | FUNC_MGT_PLACE_HOLDER_FUNC | FUNC_MGT_SKIP_SCAN_CHECK_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 0,
                   .maxParamNum = 0,
                   .paramInfoPattern = 0,
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_TIMESTAMP_TYPE}},
    .translateFunc = translatePlaceHolderPseudoColumn,
    .getEnvFunc   = getTimePseudoFuncEnv,
    .initFunc     = NULL,
    .sprocessFunc = streamPseudoScalarFunction,
    .finalizeFunc = NULL,
  },
  {
    .name = "_placeholder_rollup_tag",
    .type = FUNCTION_TYPE_PLACEHOLDER_ROLLUP_TAG,
    .classification = FUNC_MGT_PSEUDO_COLUMN_FUNC | FUNC_MGT_PLACE_HOLDER_FUNC | FUNC_MGT_SKIP_SCAN_CHECK_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 0,
                   .maxParamNum = 0,
                   .paramInfoPattern = 0,
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE | FUNC_PARAM_SUPPORT_NCHAR_TYPE},},
    .translateFunc = translatePlaceHolderPseudoColumn,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = streamPseudoScalarFunction,
    .finalizeFunc = NULL,
  },
  {
    .name = "_trollup_tbcount",
    .type = FUNCTION_TYPE_PLACEHOLDER_ROLLUP_TBCOUNT,
    .classification = FUNC_MGT_PSEUDO_COLUMN_FUNC | FUNC_MGT_PLACE_HOLDER_FUNC | FUNC_MGT_SKIP_SCAN_CHECK_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 0,
                   .maxParamNum = 0,
                   .paramInfoPattern = 0,
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_INT_TYPE},},
    .translateFunc = translatePlaceHolderPseudoColumn,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = streamPseudoScalarFunction,
    .finalizeFunc = NULL,
  },
  {
    .name = "date",
    .type = FUNCTION_TYPE_DATE,
    .classification = FUNC_MGT_SCALAR_FUNC,
    .fqPushCap = 0x7 | FQ_CAP_SQLSERVER | FQ_CAP_ORACLE,  // + SQL Server (phase-2 M4) + Oracle
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE | FUNC_PARAM_SUPPORT_NCHAR_TYPE | FUNC_PARAM_SUPPORT_TIMESTAMP_TYPE | FUNC_PARAM_SUPPORT_INTEGER_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE}},
    .translateFunc = translateDate,
    .getEnvFunc = NULL,
    .initFunc = NULL,
    .sprocessFunc = dateFunction,
    .finalizeFunc = NULL
  },
    {
    .name = "find_in_set",
    .type = FUNCTION_TYPE_FIND_IN_SET,
    .classification = FUNC_MGT_SCALAR_FUNC | FUNC_MGT_STRING_FUNC,
    .fqPushCap = 0x1,  // FQ_CAP_MYSQL
    .parameters = {.minParamNum = 2,
                   .maxParamNum = 3,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = false,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE | FUNC_PARAM_SUPPORT_NCHAR_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .inputParaInfo[0][1] = {.isLastParam = true,
                                           .startParam = 2,
                                           .endParam = 3,
                                           .validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE | FUNC_PARAM_SUPPORT_NCHAR_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_BIGINT_TYPE}},
    .translateFunc = translateOutBigInt,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = findInSetFunction,
    .finalizeFunc = NULL,
  },
  {
    .name = "like_in_set",
    .type = FUNCTION_TYPE_LIKE_IN_SET,
    .classification = FUNC_MGT_SCALAR_FUNC | FUNC_MGT_STRING_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 2,
                   .maxParamNum = 3,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = false,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE | FUNC_PARAM_SUPPORT_NCHAR_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .inputParaInfo[0][1] = {.isLastParam = true,
                                           .startParam = 2,
                                           .endParam = 3,
                                           .validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE | FUNC_PARAM_SUPPORT_NCHAR_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_BIGINT_TYPE}},
    .translateFunc = translateOutBigInt,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = likeInSetFunction,
    .finalizeFunc = NULL,
  },
  {
    .name = "regexp_in_set",
    .type = FUNCTION_TYPE_REGEXP_IN_SET,
    .classification = FUNC_MGT_SCALAR_FUNC | FUNC_MGT_STRING_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 2,
                   .maxParamNum = 3,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = false,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE | FUNC_PARAM_SUPPORT_NCHAR_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .inputParaInfo[0][1] = {.isLastParam = true,
                                           .startParam = 2,
                                           .endParam = 3,
                                           .validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE | FUNC_PARAM_SUPPORT_NCHAR_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_BIGINT_TYPE}},
    .translateFunc = translateOutBigInt,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = regexpInSetFunction,
    .finalizeFunc = NULL,
  },
  {
    .name = "imputation",
    .type = FUNCTION_TYPE_IMPUTATION,
    .classification = FUNC_MGT_TIMELINE_FUNC | FUNC_MGT_IMPLICIT_TS_FUNC |
                      FUNC_MGT_FORBID_SYSTABLE_FUNC | FUNC_MGT_KEEP_ORDER_FUNC | FUNC_MGT_PRIMARY_KEY_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 1,
                   .maxParamNum = -1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_NUMERIC_TYPE | FUNC_PARAM_SUPPORT_DECIMAL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_BIGINT_TYPE | FUNC_PARAM_SUPPORT_DOUBLE_TYPE | FUNC_PARAM_SUPPORT_UBIGINT_TYPE | FUNC_PARAM_SUPPORT_DECIMAL_TYPE}},
    .translateFunc = translateImputation,
    .getEnvFunc    = getSelectivityFuncEnv,
    .initFunc      = functionSetup,
    .processFunc   = NULL,
    .finalizeFunc  = NULL,
    .estimateReturnRowsFunc = imputationEstReturnRows,
  },
  {
    .name = "_improwts",
    .type = FUNCTION_TYPE_IMPUTATION_ROWTS,
    .classification = FUNC_MGT_PSEUDO_COLUMN_FUNC | FUNC_MGT_ANALYTICS_PC_FUNC | FUNC_MGT_KEEP_ORDER_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .translateFunc = translateTimePseudoColumn,
    .getEnvFunc   = getTimePseudoFuncEnv,
    .initFunc     = NULL,
    .sprocessFunc = NULL,
    .finalizeFunc = NULL
  },
  {
    .name = "_impmark",
    .type = FUNCTION_TYPE_IMPUTATION_MARK,
    .classification = FUNC_MGT_PSEUDO_COLUMN_FUNC | FUNC_MGT_ANALYTICS_PC_FUNC | FUNC_MGT_KEEP_ORDER_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .translateFunc = translateMarkPseudoColumn,
    .getEnvFunc   = getMarkPseudoFuncEnv,
    .initFunc     = NULL,
    .sprocessFunc = NULL,
    .finalizeFunc = NULL
  },
  {
    .name = "anomalycheck",
    .type = FUNCTION_TYPE_ANOMALYCHECK,
    .classification = FUNC_MGT_TIMELINE_FUNC | FUNC_MGT_IMPLICIT_TS_FUNC |
                      FUNC_MGT_FORBID_SYSTABLE_FUNC | FUNC_MGT_KEEP_ORDER_FUNC | FUNC_MGT_PRIMARY_KEY_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 1,
                   .maxParamNum = -1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_NUMERIC_TYPE | FUNC_PARAM_SUPPORT_DECIMAL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_BIGINT_TYPE | FUNC_PARAM_SUPPORT_DOUBLE_TYPE | FUNC_PARAM_SUPPORT_UBIGINT_TYPE | FUNC_PARAM_SUPPORT_DECIMAL_TYPE}},
    .translateFunc = translateAnomalyCheck,
    .getEnvFunc    = getAnomalyCheckFuncEnv,
    .initFunc      = functionSetup,
    .processFunc   = NULL,
    .finalizeFunc  = NULL,
    .estimateReturnRowsFunc = forecastEstReturnRows,
  },
  {
    .name = "corr",
    .type = FUNCTION_TYPE_CORR,
    .classification = FUNC_MGT_AGG_FUNC | FUNC_MGT_SPECIAL_DATA_REQUIRED | FUNC_MGT_IGNORE_NULL_FUNC,
    .fqPushCap = 0x6,  // FQ_CAP_PG_INFLUX
    .parameters = {.minParamNum = 2,
                   .maxParamNum = 2,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = false,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_NUMERIC_TYPE | FUNC_PARAM_SUPPORT_DECIMAL_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .inputParaInfo[0][1] = {.isLastParam = true,
                                           .startParam = 2,
                                           .endParam = 2,
                                           .validDataType = FUNC_PARAM_SUPPORT_NUMERIC_TYPE | FUNC_PARAM_SUPPORT_DECIMAL_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_DOUBLE_TYPE}},

    .translateFunc = translateOutDouble,
    .getEnvFunc   = getCorrFuncEnv,
    .initFunc     = corrFuncSetup,
    .processFunc  = corrFunction,
    .sprocessFunc = corrScalarFunction,
    .finalizeFunc = corrFinalize,
    .pPartialFunc = "_corr_partial",
    .pMergeFunc   = "_corr_merge"
  },
  {
    .name = "_corr_partial",
    .type = FUNCTION_TYPE_CORR_PARTIAL,
    .classification = FUNC_MGT_AGG_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 2,
                   .maxParamNum = 2,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_NUMERIC_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE}},
    .translateFunc = translateOutVarchar,
    .getEnvFunc   = getCorrFuncEnv,
    .initFunc     = corrFuncSetup,
    .processFunc  = corrFunction,
    .finalizeFunc = corrPartialFinalize,
  },
  {
    .name = "_corr_merge",
    .type = FUNCTION_TYPE_CORR_MERGE,
    .classification = FUNC_MGT_AGG_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_DOUBLE_TYPE}},
    .translateFunc = translateOutDouble,
    .getEnvFunc   = getCorrFuncEnv,
    .initFunc     = corrFuncSetup,
    .processFunc  = corrFuncMerge,
    .finalizeFunc = corrFinalize,
    .pMergeFunc = "_corr_merge",
  },
  {
    .name = "std",
    .type = FUNCTION_TYPE_STDDEV,
    .classification = FUNC_MGT_AGG_FUNC | FUNC_MGT_TSMA_FUNC |
                      FUNC_MGT_PARTITION_FIRST_AGG,
    .fqPushCap = 0x7 | FQ_CAP_SQLSERVER | FQ_CAP_ORACLE,  // FQ_CAP_ALL + SQL Server + Oracle
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_NUMERIC_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_DOUBLE_TYPE}},
    .translateFunc = translateOutDouble,
    .getEnvFunc   = getStdFuncEnv,
    .initFunc     = stdFunctionSetup,
    .processFunc  = stdFunction,
    .sprocessFunc = stdScalarFunction,
    .finalizeFunc = stddevFinalize,
  #ifdef BUILD_NO_CALL
    .invertFunc   = stdInvertFunction,
  #endif
    .combineFunc  = stdCombine,
    .pPartialFunc = "_std_partial",
    .pStateFunc = "_std_state",
    .pMergeFunc   = "_stddev_merge"
  },
  {
    .name = "variance",
    .type = FUNCTION_TYPE_STDVAR,
    .classification = FUNC_MGT_AGG_FUNC | FUNC_MGT_TSMA_FUNC |
                      FUNC_MGT_PARTITION_FIRST_AGG,
    .fqPushCap = 0x7 | FQ_CAP_SQLSERVER,  // FQ_CAP_ALL + SQL Server (phase-2 M2)
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_NUMERIC_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_DOUBLE_TYPE}},
    .translateFunc = translateOutDouble,
    .getEnvFunc   = getStdFuncEnv,
    .initFunc     = stdFunctionSetup,
    .processFunc  = stdFunction,
    .sprocessFunc = stdScalarFunction,
    .finalizeFunc = stdvarFinalize,
  #ifdef BUILD_NO_CALL
    .invertFunc   = stdInvertFunction,
  #endif
    .combineFunc  = stdCombine,
    .pPartialFunc = "_std_partial",
    .pStateFunc = "_std_state",
    .pMergeFunc   = "_stdvar_merge"
  },
  {
    .name = "var_samp",
    .type = FUNCTION_TYPE_STDVAR_SAMP,
    .classification = FUNC_MGT_AGG_FUNC | FUNC_MGT_TSMA_FUNC |
                      FUNC_MGT_PARTITION_FIRST_AGG,
    .fqPushCap = 0x7 | FQ_CAP_SQLSERVER,  // FQ_CAP_ALL + SQL Server (phase-2 M2)
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_NUMERIC_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_DOUBLE_TYPE}},
    .translateFunc = translateOutDouble,
    .getEnvFunc   = getStdFuncEnv,
    .initFunc     = stdFunctionSetup,
    .processFunc  = stdFunction,
    .sprocessFunc = stdScalarFunction,
    .finalizeFunc = stdvarsampFinalize,
  #ifdef BUILD_NO_CALL
    .invertFunc   = stdInvertFunction,
  #endif
    .combineFunc  = stdCombine,
    .pPartialFunc = "_std_partial",
    .pStateFunc = "_std_state",
    .pMergeFunc   = "_stdvar_samp_merge"
  },
  {
    .name = "stddev_samp",
    .type = FUNCTION_TYPE_STDDEV_SAMP,
    .classification = FUNC_MGT_AGG_FUNC | FUNC_MGT_TSMA_FUNC |
                      FUNC_MGT_PARTITION_FIRST_AGG,
    .fqPushCap = 0x7 | FQ_CAP_SQLSERVER | FQ_CAP_INFLUX_1_8,  // FQ_CAP_ALL + SQL Server (phase-2 M2)
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_NUMERIC_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_DOUBLE_TYPE}},
    .translateFunc = translateOutDouble,
    .getEnvFunc   = getStdFuncEnv,
    .initFunc     = stdFunctionSetup,
    .processFunc  = stdFunction,
    .sprocessFunc = stdScalarFunction,
    .finalizeFunc = stddevsampFinalize,
  #ifdef BUILD_NO_CALL
    .invertFunc   = stdInvertFunction,
  #endif
    .combineFunc  = stdCombine,
    .pPartialFunc = "_std_partial",
    .pStateFunc = "_std_state",
    .pMergeFunc   = "_stddev_samp_merge"
  },
  {
    .name = "_stddev_samp_merge",
    .type = FUNCTION_TYPE_STDDEV_SAMP_MERGE,
    .classification = FUNC_MGT_AGG_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_DOUBLE_TYPE}},
    .translateFunc = translateOutDouble,
    .getEnvFunc   = getStdFuncEnv,
    .initFunc     = stdFunctionSetup,
    .processFunc  = stdFunctionMerge,
    .finalizeFunc = stddevsampFinalize,
#ifdef BUILD_NO_CALL
    .invertFunc   = stdInvertFunction,
#endif
    .combineFunc  = stdCombine,
    .pPartialFunc = "_std_state_merge",
    .pMergeFunc = "_stddev_samp_merge",
  },
  {
    .name = "_stdvar_samp_merge",
    .type = FUNCTION_TYPE_STDVAR_SAMP_MERGE,
    .classification = FUNC_MGT_AGG_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_DOUBLE_TYPE}},
    .translateFunc = translateOutDouble,
    .getEnvFunc   = getStdFuncEnv,
    .initFunc     = stdFunctionSetup,
    .processFunc  = stdFunctionMerge,
    .finalizeFunc = stdvarsampFinalize,
  #ifdef BUILD_NO_CALL
    .invertFunc   = stdInvertFunction,
  #endif
    .combineFunc  = stdCombine,
    .pPartialFunc = "_std_state_merge",
    .pMergeFunc = "_stdvar_samp_merge",
  },
  {
    .name = "group_concat",
    .type = FUNCTION_TYPE_GROUP_CONCAT,
    .classification = FUNC_MGT_AGG_FUNC | FUNC_MGT_KEEP_ORDER_FUNC, // | FUNC_MGT_TSMA_FUNC,
    .fqPushCap = 0x7 | FQ_CAP_SQLSERVER,  // FQ_CAP_ALL + SQL Server (phase-2 M2)
    .parameters = {.minParamNum = 1,
                   .maxParamNum = -1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = -1,
                                           .validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE | FUNC_PARAM_SUPPORT_NCHAR_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE | FUNC_PARAM_SUPPORT_NCHAR_TYPE}},
    .translateFunc = translateGroupConcat,
    .sprocessFunc = NULL,
    .getEnvFunc   = gconcatGetFuncEnv,
    .initFunc     = gconcatFunctionSetup,
    .processFunc  = gconcatFunction,
    .finalizeFunc = gconcatFinalize,
    .cleanupFunc  = gconcatFunctionCleanup,
    /*
    .combineFunc  = gconcatCombine, // stream
    .pStateFunc = "group_concat",   // tsma

    .pMiddleFunc  = "group_concat",
    .pPartialFunc = "_gconcat_partial",
    .pMergeFunc   = "_gconcat_merge",
    */
    .pPartialFunc = "group_concat",
    .pMergeFunc   = "group_concat",
    .createMergeParaFuc = gconcatCreateMergeParam
  },
  {
    .name = "_anomalymark",
    .type = FUNCTION_TYPE_ANOMALY_MARK,
    .classification = FUNC_MGT_PSEUDO_COLUMN_FUNC | FUNC_MGT_ANALYTICS_PC_FUNC | FUNC_MGT_WINDOW_PC_FUNC | FUNC_MGT_KEEP_ORDER_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .translateFunc = translateMarkPseudoColumn,
    .getEnvFunc   = getMarkPseudoFuncEnv,
    .initFunc     = NULL,
    .sprocessFunc = anomalyCheckMarkFunction,
    .finalizeFunc = NULL
  },
  {
    .name = "dtw",
    .type = FUNCTION_TYPE_DTW,
    .classification = FUNC_MGT_TIMELINE_FUNC | 
                      FUNC_MGT_FORBID_SYSTABLE_FUNC | FUNC_MGT_KEEP_ORDER_FUNC | FUNC_MGT_PRIMARY_KEY_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 2,
                   .maxParamNum = 3,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = -1,
                                           .validDataType = FUNC_PARAM_SUPPORT_NUMERIC_TYPE | FUNC_PARAM_SUPPORT_DECIMAL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_VALUE_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_DOUBLE_TYPE}},
    .translateFunc = translateDtwPseudoColumn,
    .getEnvFunc   = getMarkPseudoFuncEnv,
    .initFunc     = NULL,
    .sprocessFunc = NULL,
    .finalizeFunc = NULL
  },
      {
    .name = "dtw_path",
    .type = FUNCTION_TYPE_DTW_PATH,
    .classification = FUNC_MGT_TIMELINE_FUNC | FUNC_MGT_FORBID_SYSTABLE_FUNC | FUNC_MGT_KEEP_ORDER_FUNC | 
                      FUNC_MGT_PRIMARY_KEY_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 2,
                   .maxParamNum = 3,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = -1,
                                           .validDataType = FUNC_PARAM_SUPPORT_NUMERIC_TYPE | FUNC_PARAM_SUPPORT_DECIMAL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_VALUE_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_DOUBLE_TYPE}},
    .translateFunc = translateDtwPathPseudoColumn,
    .getEnvFunc   = getMarkPseudoFuncEnv,
    .initFunc     = NULL,
    .sprocessFunc = NULL,
    .finalizeFunc = NULL
  },
    {
    .name = "tlcc",
    .type = FUNCTION_TYPE_TLCC,
    .classification = FUNC_MGT_TIMELINE_FUNC | FUNC_MGT_FORBID_SYSTABLE_FUNC | FUNC_MGT_KEEP_ORDER_FUNC | 
                      FUNC_MGT_PRIMARY_KEY_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .translateFunc = translateDtwPathPseudoColumn,
    .getEnvFunc   = getMarkPseudoFuncEnv,
    .initFunc     = NULL,
    .sprocessFunc = NULL,
    .finalizeFunc = NULL
  },
  {
    // this function is deprecated and not documented,
    .name = "generate_totp_secret",
    .type = FUNCTION_TYPE_GENERATE_TOTP_SECRET,
    .classification = FUNC_MGT_SCALAR_FUNC | FUNC_MGT_STRING_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE | FUNC_PARAM_SUPPORT_NCHAR_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE | FUNC_PARAM_SUPPORT_NCHAR_TYPE}},
    .translateFunc = translateOutFirstIn,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = generateTotpSecretFunction,
    .finalizeFunc = NULL,
  },
  {
    // this function generates TOTP code based on the TOTP secret,
    // it is not documented and only used for testing purpose to verify the correctness of TOTP code generation.
    .name = "generate_totp_code",
    .type = FUNCTION_TYPE_GENERATE_TOTP_CODE,
    .classification = FUNC_MGT_SCALAR_FUNC | FUNC_MGT_STRING_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE | FUNC_PARAM_SUPPORT_NCHAR_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE}},
    .translateFunc = translateOutFirstIn,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = generateTotpCodeFunction,
    .finalizeFunc = NULL,
  },
  {
    .name = "from_base64",
    .type = FUNCTION_TYPE_FROM_BASE64,
    .classification = FUNC_MGT_SCALAR_FUNC | FUNC_MGT_STRING_FUNC,
    .fqPushCap = 0x3,  // FQ_CAP_MYSQL_PG
    .fqArg0NcharPushCapSet = true,
    .fqArg0NcharPushCap = FQ_CAP_NONE,
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE | FUNC_PARAM_SUPPORT_NCHAR_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE}},
    .translateFunc = translateBase64From,
    .getEnvFunc = NULL,
    .initFunc = NULL,
    .sprocessFunc = base64FunctionFrom,
    .finalizeFunc = NULL
  },
  {
    .name = "sha",
    .type = FUNCTION_TYPE_SHA1,
    .classification = FUNC_MGT_SCALAR_FUNC,
    .fqPushCap = 0x1 | FQ_CAP_SQLSERVER,  // MySQL + SQL Server (HASHBYTES)
    .fqArg0NcharPushCapSet = true,
    .fqArg0NcharPushCap = FQ_CAP_NONE,
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_VAR_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE}},
    .translateFunc = translateOutVarchar,
    .getEnvFunc = NULL,
    .initFunc = NULL,
    .sprocessFunc = shaFunction,
    .finalizeFunc = NULL
  },
  {
    .name = "sha1",
    .type = FUNCTION_TYPE_SHA1,
    .classification = FUNC_MGT_SCALAR_FUNC,
    .fqPushCap = 0x1 | FQ_CAP_SQLSERVER,  // MySQL + SQL Server (HASHBYTES)
    .fqArg0NcharPushCapSet = true,
    .fqArg0NcharPushCap = FQ_CAP_NONE,
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_VAR_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE}},
    .translateFunc = translateOutVarchar,
    .getEnvFunc = NULL,
    .initFunc = NULL,
    .sprocessFunc = shaFunction,
    .finalizeFunc = NULL
  },
  {
    .name = "sha2",
    .type = FUNCTION_TYPE_SHA2,
    .classification = FUNC_MGT_SCALAR_FUNC,
    .fqPushCap = 0x5 | FQ_CAP_SQLSERVER,  // MySQL/Influx + SQL Server (HASHBYTES SHA2_256/512)
    .fqArg0NcharPushCapSet = true,
    .fqArg0NcharPushCap = FQ_CAP_NONE,
    .parameters = {.minParamNum = 2,
                   .maxParamNum = 2,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = false,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_VAR_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .inputParaInfo[0][1] = {.isLastParam = true,
                                           .startParam = 2,
                                           .endParam = 2,
                                           .validDataType = FUNC_PARAM_SUPPORT_INTEGER_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE}},
    .translateFunc = translateOutVarchar,
    .getEnvFunc = NULL,
    .initFunc = NULL,
    .sprocessFunc = sha2Function,
    .finalizeFunc = NULL
  },
  {
    .name = "mask_full",
    .type = FUNCTION_TYPE_MASK_FULL,
    .classification = FUNC_MGT_SCALAR_FUNC | FUNC_MGT_STRING_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 2,
                   .maxParamNum = 2,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 2,
                                           .validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE | FUNC_PARAM_SUPPORT_NCHAR_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE | FUNC_PARAM_SUPPORT_NCHAR_TYPE}},
    .translateFunc = translateMaskFull,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = maskFullFunction,
    .finalizeFunc = NULL
  },
  {
    .name = "mask_partial",
    .type = FUNCTION_TYPE_MASK_PARTIAL,
    .classification = FUNC_MGT_SCALAR_FUNC | FUNC_MGT_STRING_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 4,
                   .maxParamNum = 4,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = false,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE | FUNC_PARAM_SUPPORT_NCHAR_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .inputParaInfo[0][1] = {.isLastParam = false,
                                           .startParam = 2,
                                           .endParam = 3,
                                           .validDataType = FUNC_PARAM_SUPPORT_INTEGER_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .inputParaInfo[0][2] = {.isLastParam = true,
                                           .startParam = 4,
                                           .endParam = 4,
                                           .validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE | FUNC_PARAM_SUPPORT_NCHAR_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE | FUNC_PARAM_SUPPORT_NCHAR_TYPE}},
    .translateFunc = translateMaskAsInputStr,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = maskPartialFunction,
    .finalizeFunc = NULL
  },
  {
    .name = "mask_none",
    .type = FUNCTION_TYPE_MASK_NONE,
    .classification = FUNC_MGT_SCALAR_FUNC | FUNC_MGT_STRING_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE | FUNC_PARAM_SUPPORT_NCHAR_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE | FUNC_PARAM_SUPPORT_NCHAR_TYPE}},
    .translateFunc = translateMaskAsInputStr,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = maskNoneFunction,
    .finalizeFunc = NULL
  },
  {
    .name = "aes_encrypt",
    .type = FUNCTION_TYPE_AES_ENCRYPT,
    .classification = FUNC_MGT_SCALAR_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 2,
                   .maxParamNum = 3,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = false,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_VAR_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .inputParaInfo[0][1] = {.isLastParam = false,
                                           .startParam = 2,
                                           .endParam = 2,
                                           .validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .inputParaInfo[0][2] = {.isLastParam = true,
                                           .startParam = 3,
                                           .endParam = 3,
                                           .validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE}},
    .translateFunc = translateOutAes,
    .getEnvFunc = NULL,
    .initFunc = NULL,
    .sprocessFunc = aesFunction,
    .finalizeFunc = NULL
  },
  {
    .name = "aes_decrypt",
    .type = FUNCTION_TYPE_AES_DECRYPT,
    .classification = FUNC_MGT_SCALAR_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 2,
                   .maxParamNum = 4,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = false,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_VAR_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .inputParaInfo[0][1] = {.isLastParam = false,
                                           .startParam = 2,
                                           .endParam = 2,
                                           .validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .inputParaInfo[0][2] = {.isLastParam = false,
                                           .startParam = 3,
                                           .endParam = 3,
                                           .validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .inputParaInfo[0][3] = {.isLastParam = true,
                                           .startParam = 4,
                                           .endParam = 4,
                                           .validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_VALUE_NODE,
                                           .paramAttribute = FUNC_PARAM_VALUE_NODE_NOT_NULL,
                                           .valueRangeFlag = FUNC_PARAM_HAS_FIXED_VALUE,
                                           .fixedValueSize = 2,
                                           .fixedStrValue = {"raw", "legacy"}},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE}},
    .translateFunc = translateOutAesDe,
    .getEnvFunc = NULL,
    .initFunc = NULL,
    .sprocessFunc = aesDeFunction,
    .finalizeFunc = NULL
  },
  {
    .name = "sm4_encrypt",
    .type = FUNCTION_TYPE_SM4_ENCRYPT,
    .classification = FUNC_MGT_SCALAR_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 2,
                   .maxParamNum = 2,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = false,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_VAR_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .inputParaInfo[0][1] = {.isLastParam = true,
                                           .startParam = 2,
                                           .endParam = 2,
                                           .validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE}},
    .translateFunc = translateOutSm4,
    .getEnvFunc = NULL,
    .initFunc = NULL,
    .sprocessFunc = sm4Function,
    .finalizeFunc = NULL
  },
  {
    .name = "sm4_decrypt",
    .type = FUNCTION_TYPE_SM4_DECRYPT,
    .classification = FUNC_MGT_SCALAR_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 2,
                   .maxParamNum = 2,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = false,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_VAR_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .inputParaInfo[0][1] = {.isLastParam = true,
                                           .startParam = 2,
                                           .endParam = 2,
                                           .validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE}},
    .translateFunc = translateOutSm4De,
    .getEnvFunc = NULL,
    .initFunc = NULL,
    .sprocessFunc = sm4DeFunction,
    .finalizeFunc = NULL
  },
  {
    .name = "lag",
    .type = FUNCTION_TYPE_LAG,
    .classification = FUNC_MGT_INDEFINITE_ROWS_FUNC | FUNC_MGT_SELECT_FUNC | FUNC_MGT_TIMELINE_FUNC | FUNC_MGT_IMPLICIT_TS_FUNC | FUNC_MGT_PROCESS_BY_ROW |
                      FUNC_MGT_KEEP_ORDER_FUNC | FUNC_MGT_CUMULATIVE_FUNC | FUNC_MGT_FORBID_SYSTABLE_FUNC | FUNC_MGT_PRIMARY_KEY_FUNC |
                      FUNC_MGT_SQL_WINDOW_FUNC | FUNC_MGT_SQL_WINDOW_ORDER_FUNC | FUNC_MGT_DEGRADED_TIMELINE_ROW_ORDER_FUNC,
    .fqPushCap = 0x7 | FQ_CAP_SQLSERVER | FQ_CAP_ORACLE,  // FQ_CAP_ALL + SQL Server (phase-2 M3) + Oracle
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 3,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = false,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_ALL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .inputParaInfo[0][1] = {.isLastParam = false,
                                           .startParam = 2,
                                           .endParam = 2,
                                           .validDataType = FUNC_PARAM_SUPPORT_INTEGER_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_VALUE_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_HAS_RANGE,
                                           .range = {.iMinVal = 0, .iMaxVal = INT64_MAX}},
                   .inputParaInfo[0][2] = {.isLastParam = true,
                                           .startParam = 3,
                                           .endParam = 3,
                                           .validDataType = FUNC_PARAM_SUPPORT_ALL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_VALUE_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_ALL_TYPE}},
    .translateFunc = translateLag,
    .getEnvFunc   = getLagFuncEnv,
    .initFunc     = lagFunctionSetup,
    .processFunc  = lagFunction,
    .finalizeFunc = functionFinalize,
    .cleanupFunc  = lagLeadFunctionCleanupExt,
    .estimateReturnRowsFunc = lagEstReturnRows,
    .processFuncByRow  = lagFunctionByRow,
  },
  {
    .name = "lead",
    .type = FUNCTION_TYPE_LEAD,
    .classification = FUNC_MGT_INDEFINITE_ROWS_FUNC | FUNC_MGT_SELECT_FUNC | FUNC_MGT_TIMELINE_FUNC | FUNC_MGT_IMPLICIT_TS_FUNC | FUNC_MGT_PROCESS_BY_ROW |
                      FUNC_MGT_KEEP_ORDER_FUNC | FUNC_MGT_CUMULATIVE_FUNC | FUNC_MGT_FORBID_SYSTABLE_FUNC | FUNC_MGT_PRIMARY_KEY_FUNC |
                      FUNC_MGT_SQL_WINDOW_FUNC | FUNC_MGT_SQL_WINDOW_ORDER_FUNC | FUNC_MGT_DEGRADED_TIMELINE_ROW_ORDER_FUNC,
    .fqPushCap = 0x7 | FQ_CAP_SQLSERVER | FQ_CAP_ORACLE,  // FQ_CAP_ALL + SQL Server (phase-2 M3) + Oracle
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 3,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = false,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_ALL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .inputParaInfo[0][1] = {.isLastParam = false,
                                           .startParam = 2,
                                           .endParam = 2,
                                           .validDataType = FUNC_PARAM_SUPPORT_INTEGER_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_VALUE_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_HAS_RANGE,
                                           .range = {.iMinVal = 0, .iMaxVal = INT64_MAX}},
                   .inputParaInfo[0][2] = {.isLastParam = true,
                                           .startParam = 3,
                                           .endParam = 3,
                                           .validDataType = FUNC_PARAM_SUPPORT_ALL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_VALUE_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_ALL_TYPE}},
    .translateFunc = translateLead,
    .getEnvFunc   = getLeadFuncEnv,
    .initFunc     = leadFunctionSetup,
    .processFunc  = leadFunction,
    .finalizeFunc = functionFinalize,
    .cleanupFunc  = lagLeadFunctionCleanupExt,
    .estimateReturnRowsFunc = leadEstReturnRows,
    .processFuncByRow  = leadFunctionByRow,
  },
  {
    .name = "row_number",
    .type = FUNCTION_TYPE_ROW_NUMBER,
    .classification = FUNC_MGT_SQL_WINDOW_FUNC | FUNC_MGT_SQL_WINDOW_ORDER_FUNC,
    .parameters = {.minParamNum = 0,
                   .maxParamNum = 0,
                   .paramInfoPattern = 0,
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_BIGINT_TYPE}},
    .translateFunc = translateOutBigInt,
  },
  {
    .name = "rank",
    .type = FUNCTION_TYPE_RANK,
    .classification = FUNC_MGT_SQL_WINDOW_FUNC | FUNC_MGT_SQL_WINDOW_ORDER_FUNC,
    .parameters = {.minParamNum = 0,
                   .maxParamNum = 0,
                   .paramInfoPattern = 0,
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_BIGINT_TYPE}},
    .translateFunc = translateOutBigInt,
  },
  {
    .name = "dense_rank",
    .type = FUNCTION_TYPE_DENSE_RANK,
    .classification = FUNC_MGT_SQL_WINDOW_FUNC | FUNC_MGT_SQL_WINDOW_ORDER_FUNC,
    .parameters = {.minParamNum = 0,
                   .maxParamNum = 0,
                   .paramInfoPattern = 0,
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_BIGINT_TYPE}},
    .translateFunc = translateOutBigInt,
  },
  {
    .name = "percent_rank",
    .type = FUNCTION_TYPE_PERCENT_RANK,
    .classification = FUNC_MGT_SQL_WINDOW_FUNC | FUNC_MGT_SQL_WINDOW_ORDER_FUNC,
    .parameters = {.minParamNum = 0,
                   .maxParamNum = 0,
                   .paramInfoPattern = 0,
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_DOUBLE_TYPE}},
    .translateFunc = translateOutDouble,
  },
  {
    .name = "cume_dist",
    .type = FUNCTION_TYPE_CUME_DIST,
    .classification = FUNC_MGT_SQL_WINDOW_FUNC | FUNC_MGT_SQL_WINDOW_ORDER_FUNC,
    .parameters = {.minParamNum = 0,
                   .maxParamNum = 0,
                   .paramInfoPattern = 0,
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_DOUBLE_TYPE}},
    .translateFunc = translateOutDouble,
  },
  {
    .name = "first_value",
    .type = FUNCTION_TYPE_FIRST_VALUE,
    .classification = FUNC_MGT_SQL_WINDOW_FUNC | FUNC_MGT_SQL_WINDOW_ORDER_FUNC,
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_ALL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_ALL_TYPE}},
    .translateFunc = translateSqlWindowValue,
  },
  {
    .name = "last_value",
    .type = FUNCTION_TYPE_LAST_VALUE,
    .classification = FUNC_MGT_SQL_WINDOW_FUNC | FUNC_MGT_SQL_WINDOW_ORDER_FUNC,
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_ALL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_ALL_TYPE}},
    .translateFunc = translateSqlWindowValue,
  },
  {
    .name = "nth_value",
    .type = FUNCTION_TYPE_NTH_VALUE,
    .classification = FUNC_MGT_SQL_WINDOW_FUNC | FUNC_MGT_SQL_WINDOW_ORDER_FUNC,
    .parameters = {.minParamNum = 2,
                   .maxParamNum = 2,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = false,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_ALL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .inputParaInfo[0][1] = {.isLastParam = true,
                                           .startParam = 2,
                                           .endParam = 2,
                                           .validDataType = FUNC_PARAM_SUPPORT_INTEGER_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_VALUE_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_HAS_RANGE,
                                           .range = {.iMinVal = 1, .iMaxVal = INT64_MAX}},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_ALL_TYPE}},
    .translateFunc = translateSqlWindowValue,
  },
  {
    .name = "fill_forward",
    .type = FUNCTION_TYPE_FILL_FORWARD,
    .classification = FUNC_MGT_INDEFINITE_ROWS_FUNC | FUNC_MGT_SELECT_FUNC | FUNC_MGT_TIMELINE_FUNC | FUNC_MGT_IMPLICIT_TS_FUNC | FUNC_MGT_PROCESS_BY_ROW |
                      FUNC_MGT_KEEP_ORDER_FUNC | FUNC_MGT_CUMULATIVE_FUNC | FUNC_MGT_FORBID_SYSTABLE_FUNC | FUNC_MGT_PRIMARY_KEY_FUNC |
                      FUNC_MGT_DEGRADED_TIMELINE_ROW_ORDER_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 6,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = false,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_NUMERIC_TYPE |
                                                             FUNC_PARAM_SUPPORT_STRING_TYPE |
                                                             FUNC_PARAM_SUPPORT_NULL_TYPE |
                                                             FUNC_PARAM_SUPPORT_DECIMAL_TYPE |
                                                             FUNC_PARAM_SUPPORT_FLOAT_TYPE |
                                                             FUNC_PARAM_SUPPORT_DOUBLE_TYPE |
                                                             FUNC_PARAM_SUPPORT_BOOL_TYPE |
                                                             FUNC_PARAM_SUPPORT_TIMESTAMP_TYPE |
                                                             FUNC_PARAM_SUPPORT_GEOMETRY_TYPE |
                                                             FUNC_PARAM_SUPPORT_BLOB_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .inputParaInfo[0][1] = {.isLastParam = false,
                                           .startParam = 2,
                                           .endParam = 2,
                                           .validDataType = FUNC_PARAM_SUPPORT_TIMESTAMP_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .inputParaInfo[0][2] = {.isLastParam = false,
                                           .startParam = 3,
                                           .endParam = 3,
                                           .validDataType = FUNC_PARAM_SUPPORT_INTEGER_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_VALUE_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .inputParaInfo[0][3] = {.isLastParam = false,
                                           .startParam = 4,
                                           .endParam = 4,
                                           .validDataType = FUNC_PARAM_SUPPORT_INTEGER_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_VALUE_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .inputParaInfo[0][4] = {.isLastParam = false,
                                           .startParam = 5,
                                           .endParam = 5,
                                           .validDataType = FUNC_PARAM_SUPPORT_STRING_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_VALUE_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .inputParaInfo[0][5] = {.isLastParam = true,
                                           .startParam = 6,
                                           .endParam = 6,
                                           .validDataType = FUNC_PARAM_SUPPORT_INTEGER_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_VALUE_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_ALL_TYPE}},
    .translateFunc = translateSelectValue,
    .getEnvFunc   = getFillforwardFuncEnv,
    .initFunc     = fillforwardFunctionSetup,
    .processFunc  = fillforwardFunction,
    .sprocessFunc = fillforwardScalarFunction,
    .finalizeFunc = functionFinalize,
    .cleanupFunc  = fillforwardFunctionCleanupExt,
    .estimateReturnRowsFunc = fillforwardEstReturnRows,
    .processFuncByRow  = fillforwardFunctionByRow,
  },
  {
    .name = "fill_next",
    .type = FUNCTION_TYPE_FILL_NEXT,
    .classification = FUNC_MGT_INDEFINITE_ROWS_FUNC | FUNC_MGT_SELECT_FUNC | FUNC_MGT_TIMELINE_FUNC | FUNC_MGT_IMPLICIT_TS_FUNC | FUNC_MGT_PROCESS_BY_ROW |
                      FUNC_MGT_KEEP_ORDER_FUNC | FUNC_MGT_CUMULATIVE_FUNC | FUNC_MGT_FORBID_SYSTABLE_FUNC | FUNC_MGT_PRIMARY_KEY_FUNC |
                      FUNC_MGT_DEGRADED_TIMELINE_ROW_ORDER_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 6,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = false,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_NUMERIC_TYPE |
                                                             FUNC_PARAM_SUPPORT_STRING_TYPE |
                                                             FUNC_PARAM_SUPPORT_NULL_TYPE |
                                                             FUNC_PARAM_SUPPORT_DECIMAL_TYPE |
                                                             FUNC_PARAM_SUPPORT_FLOAT_TYPE |
                                                             FUNC_PARAM_SUPPORT_DOUBLE_TYPE |
                                                             FUNC_PARAM_SUPPORT_BOOL_TYPE |
                                                             FUNC_PARAM_SUPPORT_TIMESTAMP_TYPE |
                                                             FUNC_PARAM_SUPPORT_GEOMETRY_TYPE |
                                                             FUNC_PARAM_SUPPORT_BLOB_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .inputParaInfo[0][1] = {.isLastParam = false,
                                           .startParam = 2,
                                           .endParam = 2,
                                           .validDataType = FUNC_PARAM_SUPPORT_TIMESTAMP_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .inputParaInfo[0][2] = {.isLastParam = false,
                                           .startParam = 3,
                                           .endParam = 3,
                                           .validDataType = FUNC_PARAM_SUPPORT_INTEGER_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_VALUE_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .inputParaInfo[0][3] = {.isLastParam = false,
                                           .startParam = 4,
                                           .endParam = 4,
                                           .validDataType = FUNC_PARAM_SUPPORT_INTEGER_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_VALUE_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .inputParaInfo[0][4] = {.isLastParam = false,
                                           .startParam = 5,
                                           .endParam = 5,
                                           .validDataType = FUNC_PARAM_SUPPORT_STRING_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_VALUE_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .inputParaInfo[0][5] = {.isLastParam = true,
                                           .startParam = 6,
                                           .endParam = 6,
                                           .validDataType = FUNC_PARAM_SUPPORT_INTEGER_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_VALUE_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_ALL_TYPE}},
    .translateFunc = translateSelectValue,
    .getEnvFunc   = getFillnextFuncEnv,
    .initFunc     = fillnextFunctionSetup,
    .processFunc  = fillnextFunction,
    .finalizeFunc = functionFinalize,
    .cleanupFunc  = fillnextFunctionCleanupExt,
    .estimateReturnRowsFunc = fillnextEstReturnRows,
    .processFuncByRow  = fillnextFunctionByRow,
    .hasPending   = fillnextHasPending,
  },
  {
    .name = "fill_linear",
    .type = FUNCTION_TYPE_FILL_LINEAR,
    .classification = FUNC_MGT_INDEFINITE_ROWS_FUNC | FUNC_MGT_SELECT_FUNC | FUNC_MGT_TIMELINE_FUNC | FUNC_MGT_IMPLICIT_TS_FUNC | FUNC_MGT_PROCESS_BY_ROW |
                      FUNC_MGT_KEEP_ORDER_FUNC | FUNC_MGT_CUMULATIVE_FUNC | FUNC_MGT_FORBID_SYSTABLE_FUNC | FUNC_MGT_PRIMARY_KEY_FUNC |
                      FUNC_MGT_DEGRADED_TIMELINE_ROW_ORDER_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 6,
                   .maxParamNum = 6,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = false,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_NUMERIC_TYPE |
                                                             FUNC_PARAM_SUPPORT_STRING_TYPE |
                                                             FUNC_PARAM_SUPPORT_NULL_TYPE |
                                                             FUNC_PARAM_SUPPORT_DECIMAL_TYPE |
                                                             FUNC_PARAM_SUPPORT_FLOAT_TYPE |
                                                             FUNC_PARAM_SUPPORT_DOUBLE_TYPE |
                                                             FUNC_PARAM_SUPPORT_BOOL_TYPE |
                                                             FUNC_PARAM_SUPPORT_TIMESTAMP_TYPE |
                                                             FUNC_PARAM_SUPPORT_GEOMETRY_TYPE |
                                                             FUNC_PARAM_SUPPORT_BLOB_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .inputParaInfo[0][1] = {.isLastParam = false,
                                           .startParam = 2,
                                           .endParam = 2,
                                           .validDataType = FUNC_PARAM_SUPPORT_TIMESTAMP_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .inputParaInfo[0][2] = {.isLastParam = false,
                                           .startParam = 3,
                                           .endParam = 3,
                                           .validDataType = FUNC_PARAM_SUPPORT_INTEGER_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_VALUE_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .inputParaInfo[0][3] = {.isLastParam = false,
                                           .startParam = 4,
                                           .endParam = 4,
                                           .validDataType = FUNC_PARAM_SUPPORT_INTEGER_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_VALUE_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .inputParaInfo[0][4] = {.isLastParam = false,
                                           .startParam = 5,
                                           .endParam = 5,
                                           .validDataType = FUNC_PARAM_SUPPORT_STRING_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_VALUE_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .inputParaInfo[0][5] = {.isLastParam = true,
                                           .startParam = 6,
                                           .endParam = 6,
                                           .validDataType = FUNC_PARAM_SUPPORT_INTEGER_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_VALUE_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_ALL_TYPE}},
    .translateFunc = translateSelectValue,
    .getEnvFunc   = getFilllinearFuncEnv,
    .initFunc     = filllinearFunctionSetup,
    .processFunc  = filllinearFunction,
    .finalizeFunc = functionFinalize,
    .cleanupFunc  = filllinearFunctionCleanupExt,
    .estimateReturnRowsFunc = filllinearEstReturnRows,
    .processFuncByRow  = filllinearFunctionByRow,
    .hasPending   = filllinearHasPending,
  },
  {
    .name = "_has_null",
    .type = FUNCTION_TYPE_HAS_NULL,
    .classification = FUNC_MGT_AGG_FUNC | FUNC_MGT_SPECIAL_DATA_REQUIRED,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .translateFunc = translateHasNull,
    .getEnvFunc   = getHasNullFuncEnv,
    .initFunc     = functionSetup,
    .processFunc  = hasNullFunction,
    .finalizeFunc = functionFinalize,
    .pPartialFunc = "_has_null",
    .pMergeFunc   = "max",
  },  
  {
    .name = "_external_window_column",
    .type = FUNCTION_TYPE_EXTERNAL_WINDOW_COLUMN,
    .classification = FUNC_MGT_PSEUDO_COLUMN_FUNC | FUNC_MGT_PLACE_HOLDER_FUNC | FUNC_MGT_SKIP_SCAN_CHECK_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 2,
                   .maxParamNum = 2,
                   .paramInfoPattern = 0,
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_ALL_TYPE},},
    .translateFunc = translateExternalWindowColumnFunc,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = streamPseudoScalarFunction,
    .finalizeFunc = NULL,
  },
  {
    .name = "sleep",
    .type = FUNCTION_TYPE_SLEEP,
    .classification = FUNC_MGT_SCALAR_FUNC | FUNC_MGT_VOLATILE_FUNC | FUNC_MGT_NO_PUSHDOWN_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_NUMERIC_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_INTEGER_TYPE}},
    .translateFunc = translateSleep,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = sleepFunction,
    .finalizeFunc = NULL
  },
  {
    .name = "regexp_extract",
    .type = FUNCTION_TYPE_REGEXP_EXTRACT,
    .classification = FUNC_MGT_SCALAR_FUNC | FUNC_MGT_STRING_FUNC,
    .fqPushCap = FQ_CAP_ORACLE,  // Oracle only: REGEXP_SUBSTR (DS 5.3.13)
    .parameters = {.minParamNum = 2,
                   .maxParamNum = 3,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = false,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE | FUNC_PARAM_SUPPORT_NCHAR_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .inputParaInfo[0][1] = {.isLastParam = false,
                                           .startParam = 2,
                                           .endParam = 2,
                                           .validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE | FUNC_PARAM_SUPPORT_NCHAR_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_VALUE_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .inputParaInfo[0][2] = {.isLastParam = true,
                                           .startParam = 3,
                                           .endParam = 3,
                                           .validDataType = FUNC_PARAM_SUPPORT_INTEGER_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_VALUE_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE | FUNC_PARAM_SUPPORT_NCHAR_TYPE}},
    .translateFunc = translateRegexpExtract,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = regexpExtractFunction,
    .finalizeFunc = NULL,
  },
  {
    .name = "__timestamp_scale",
    .type = FUNCTION_TYPE_TIMESTAMP_SCALE,
    .classification = FUNC_MGT_SCALAR_FUNC | FUNC_MGT_DATETIME_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 2,
                   .maxParamNum = 3,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = false,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_TIMESTAMP_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .inputParaInfo[0][1] = {.isLastParam = false,
                                           .startParam = 2,
                                           .endParam = 2,
                                           .validDataType = FUNC_PARAM_SUPPORT_INTEGER_TYPE | FUNC_PARAM_SUPPORT_TINYINT_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_VALUE_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .inputParaInfo[0][2] = {
                       .isLastParam = true,
                       .startParam = 3,
                       .endParam = 3,
                       .validDataType = FUNC_PARAM_SUPPORT_BOOL_TYPE,
                       .validNodeType = FUNC_PARAM_SUPPORT_VALUE_NODE,
                       .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                       .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,
                   },
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_TIMESTAMP_TYPE}},
    .translateFunc = translateTimestampScale,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = timestampScaleFunction,
  },
  {
    .name = "_tidlestart",
    .type = FUNCTION_TYPE_TIDLESTART,
    .classification = FUNC_MGT_PSEUDO_COLUMN_FUNC | FUNC_MGT_PLACE_HOLDER_FUNC | FUNC_MGT_SKIP_SCAN_CHECK_FUNC,
    .parameters = {.minParamNum = 0,
                   .maxParamNum = 0,
                   .paramInfoPattern = 0,
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_TIMESTAMP_TYPE}},
    .translateFunc = translatePlaceHolderPseudoColumn,
    .getEnvFunc   = getTimePseudoFuncEnv,
    .initFunc     = NULL,
    .sprocessFunc = streamPseudoScalarFunction,
    .finalizeFunc = NULL,
  },
  {
    .name = "_tidleend",
    .type = FUNCTION_TYPE_TIDLEEND,
    .classification = FUNC_MGT_PSEUDO_COLUMN_FUNC | FUNC_MGT_PLACE_HOLDER_FUNC | FUNC_MGT_SKIP_SCAN_CHECK_FUNC,
    .parameters = {.minParamNum = 0,
                   .maxParamNum = 0,
                   .paramInfoPattern = 0,
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_TIMESTAMP_TYPE}},
    .translateFunc = translatePlaceHolderPseudoColumn,
    .getEnvFunc   = getTimePseudoFuncEnv,
    .initFunc     = NULL,
    .sprocessFunc = streamPseudoScalarFunction,
    .finalizeFunc = NULL,
  },
  {
    .name = "_placeholder_rollup_tag",
    .type = FUNCTION_TYPE_PLACEHOLDER_ROLLUP_TAG,
    .classification = FUNC_MGT_PSEUDO_COLUMN_FUNC | FUNC_MGT_PLACE_HOLDER_FUNC | FUNC_MGT_SKIP_SCAN_CHECK_FUNC,
    .parameters = {.minParamNum = 0,
                   .maxParamNum = 0,
                   .paramInfoPattern = 0,
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE | FUNC_PARAM_SUPPORT_NCHAR_TYPE},},
    .translateFunc = translatePlaceHolderPseudoColumn,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = streamPseudoScalarFunction,
    .finalizeFunc = NULL,
  },
  {
    .name = "_trollup_tbcount",
    .type = FUNCTION_TYPE_PLACEHOLDER_ROLLUP_TBCOUNT,
    .classification = FUNC_MGT_PSEUDO_COLUMN_FUNC | FUNC_MGT_PLACE_HOLDER_FUNC | FUNC_MGT_SKIP_SCAN_CHECK_FUNC,
    .parameters = {.minParamNum = 0,
                   .maxParamNum = 0,
                   .paramInfoPattern = 0,
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_INT_TYPE},},
    .translateFunc = translatePlaceHolderPseudoColumn,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = streamPseudoScalarFunction,
    .finalizeFunc = NULL,
  },
  {
    .name = "_event_condition_path",
    .type = FUNCTION_TYPE_TEVENT_CONDITION_PATH,
    .classification = FUNC_MGT_PSEUDO_COLUMN_FUNC | FUNC_MGT_PLACE_HOLDER_FUNC | FUNC_MGT_SKIP_SCAN_CHECK_FUNC,
    .parameters = {.minParamNum = 0,
                   .maxParamNum = 0,
                   .paramInfoPattern = 0,
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE}},
    .translateFunc = translatePlaceHolderPseudoColumn,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = streamPseudoScalarFunction,
    .finalizeFunc = NULL,
  },
  {
    .name = "first_day_of_week",
    .type = FUNCTION_TYPE_FIRST_DAY_OF_WEEK,
    .classification = FUNC_MGT_SYSTEM_INFO_FUNC | FUNC_MGT_SCALAR_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 0,
                   .maxParamNum = 0,
                   .paramInfoPattern = 0,
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_BIGINT_TYPE}},
    .translateFunc = translateOutBigInt,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = firstDayOfWeekFunction,
    .finalizeFunc = NULL,
  },
  // Time-weighted aggregate family (twavg/twsum/twvar, linear/locf). Registered at the END
  // of the array so existing entries keep their funcId (array index) for cross-version
  // compatibility. twavg_linear is bit-identical to twa (shares its lifecycle functions).
  {
    .name = "twavg_linear",
    .type = FUNCTION_TYPE_TWAVG_LINEAR,
    .classification = FUNC_MGT_AGG_FUNC | FUNC_MGT_TIMELINE_FUNC | FUNC_MGT_INTERVAL_INTERPO_FUNC |
                      FUNC_MGT_IMPLICIT_TS_FUNC | FUNC_MGT_FORBID_SYSTABLE_FUNC | FUNC_MGT_PRIMARY_KEY_FUNC,
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_NUMERIC_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE | FUNC_PARAM_SUPPORT_DECIMAL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_DOUBLE_TYPE}},
    .translateFunc = translateOutDouble,
    .dataRequiredFunc = statisDataRequired,
    .getEnvFunc    = getTwaFuncEnv,
    .initFunc      = twaFunctionSetup,
    .processFunc   = twaFunction,
    .sprocessFunc  = twaScalarFunction,
    .finalizeFunc  = twaFinalize,
  },
  {
    .name = "twavg_locf",
    .type = FUNCTION_TYPE_TWAVG_LOCF,
    .classification = FUNC_MGT_AGG_FUNC | FUNC_MGT_TIMELINE_FUNC | FUNC_MGT_INTERVAL_INTERPO_FUNC |
                      FUNC_MGT_IMPLICIT_TS_FUNC | FUNC_MGT_FORBID_SYSTABLE_FUNC | FUNC_MGT_PRIMARY_KEY_FUNC,
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_NUMERIC_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE | FUNC_PARAM_SUPPORT_DECIMAL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_DOUBLE_TYPE}},
    .translateFunc = translateOutDouble,
    .dataRequiredFunc = statisDataRequired,
    .getEnvFunc    = getTwaFuncEnv,
    .initFunc      = twaFunctionSetup,
    .processFunc   = twavgLocfFunction,
    .sprocessFunc  = twaScalarFunction,
    .finalizeFunc  = twaFinalize,
  },
  {
    .name = "twsum_linear",
    .type = FUNCTION_TYPE_TWSUM_LINEAR,
    .classification = FUNC_MGT_AGG_FUNC | FUNC_MGT_TIMELINE_FUNC | FUNC_MGT_INTERVAL_INTERPO_FUNC |
                      FUNC_MGT_IMPLICIT_TS_FUNC | FUNC_MGT_FORBID_SYSTABLE_FUNC | FUNC_MGT_PRIMARY_KEY_FUNC,
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 2,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = false,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_NUMERIC_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE | FUNC_PARAM_SUPPORT_DECIMAL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .inputParaInfo[0][1] = {.isLastParam = true,
                                           .startParam = 2,
                                           .endParam = 2,
                                           .validDataType = FUNC_PARAM_SUPPORT_INTEGER_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_VALUE_NODE,
                                           .paramAttribute = FUNC_PARAM_MUST_BE_TIME_UNIT,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_DOUBLE_TYPE}},
    .translateFunc = translateAddPrecOutDouble,
    .dataRequiredFunc = statisDataRequired,
    .getEnvFunc    = getTwsumFuncEnv,
    .initFunc      = twsumFunctionSetup,
    .processFunc   = twsumFunction,
    .sprocessFunc  = sumScalarFunction,
    .finalizeFunc  = twsumFinalize,
  },
  {
    .name = "twsum_locf",
    .type = FUNCTION_TYPE_TWSUM_LOCF,
    .classification = FUNC_MGT_AGG_FUNC | FUNC_MGT_TIMELINE_FUNC | FUNC_MGT_INTERVAL_INTERPO_FUNC |
                      FUNC_MGT_IMPLICIT_TS_FUNC | FUNC_MGT_FORBID_SYSTABLE_FUNC | FUNC_MGT_PRIMARY_KEY_FUNC,
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 2,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = false,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_NUMERIC_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE | FUNC_PARAM_SUPPORT_DECIMAL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .inputParaInfo[0][1] = {.isLastParam = true,
                                           .startParam = 2,
                                           .endParam = 2,
                                           .validDataType = FUNC_PARAM_SUPPORT_INTEGER_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_VALUE_NODE,
                                           .paramAttribute = FUNC_PARAM_MUST_BE_TIME_UNIT,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_DOUBLE_TYPE}},
    .translateFunc = translateAddPrecOutDouble,
    .dataRequiredFunc = statisDataRequired,
    .getEnvFunc    = getTwsumFuncEnv,
    .initFunc      = twsumFunctionSetup,
    .processFunc   = twsumFunction,
    .sprocessFunc  = sumScalarFunction,
    .finalizeFunc  = twsumFinalize,
  },
  {
    .name = "twvar_linear",
    .type = FUNCTION_TYPE_TWVAR_LINEAR,
    .classification = FUNC_MGT_AGG_FUNC | FUNC_MGT_TIMELINE_FUNC | FUNC_MGT_INTERVAL_INTERPO_FUNC |
                      FUNC_MGT_IMPLICIT_TS_FUNC | FUNC_MGT_FORBID_SYSTABLE_FUNC | FUNC_MGT_PRIMARY_KEY_FUNC,
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_NUMERIC_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE | FUNC_PARAM_SUPPORT_DECIMAL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_DOUBLE_TYPE}},
    .translateFunc = translateOutDouble,
    .dataRequiredFunc = statisDataRequired,
    .getEnvFunc    = getTwvarFuncEnv,
    .initFunc      = twvarFunctionSetup,
    .processFunc   = twvarFunction,
    .sprocessFunc  = stdScalarFunction,
    .finalizeFunc  = twvarFinalize,
  },
  {
    .name = "twvar_locf",
    .type = FUNCTION_TYPE_TWVAR_LOCF,
    .classification = FUNC_MGT_AGG_FUNC | FUNC_MGT_TIMELINE_FUNC | FUNC_MGT_INTERVAL_INTERPO_FUNC |
                      FUNC_MGT_IMPLICIT_TS_FUNC | FUNC_MGT_FORBID_SYSTABLE_FUNC | FUNC_MGT_PRIMARY_KEY_FUNC,
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_NUMERIC_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE | FUNC_PARAM_SUPPORT_DECIMAL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_DOUBLE_TYPE}},
    .translateFunc = translateOutDouble,
    .dataRequiredFunc = statisDataRequired,
    .getEnvFunc    = getTwvarFuncEnv,
    .initFunc      = twvarFunctionSetup,
    .processFunc   = twvarFunction,
    .sprocessFunc  = stdScalarFunction,
    .finalizeFunc  = twvarFinalize,
  },
  {
    .name = "value_changes",
    .type = FUNCTION_TYPE_VALUE_CHANGES,
    .classification = FUNC_MGT_AGG_FUNC | FUNC_MGT_TIMELINE_FUNC | FUNC_MGT_IMPLICIT_TS_FUNC |
                      FUNC_MGT_FORBID_SYSTABLE_FUNC | FUNC_MGT_PRIMARY_KEY_FUNC |
                      FUNC_MGT_DEGRADED_TIMELINE_ROW_ORDER_FUNC,
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 2,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = false,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_ALL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .inputParaInfo[0][1] = {.isLastParam = true,
                                           .startParam = 2,
                                           .endParam = 2,
                                           .validDataType = FUNC_PARAM_SUPPORT_INTEGER_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_VALUE_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_HAS_FIXED_VALUE,
                                           .fixedValueSize = 2,
                                           .fixedNumValue = {0, 1}},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_BIGINT_TYPE}},
    .translateFunc = translateOutBigInt,
    .getEnvFunc   = getValueChangesFuncEnv,
    .initFunc     = valueChangesFunctionSetup,
    .processFunc  = valueChangesFunction,
    .finalizeFunc = valueChangesFinalize,
  },
  {
    .name = "bit_changes",
    .type = FUNCTION_TYPE_BIT_CHANGES,
    .classification = FUNC_MGT_AGG_FUNC | FUNC_MGT_TIMELINE_FUNC | FUNC_MGT_IMPLICIT_TS_FUNC |
                      FUNC_MGT_FORBID_SYSTABLE_FUNC |
                      FUNC_MGT_DEGRADED_TIMELINE_ROW_ORDER_FUNC,
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 3,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = false,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_INTEGER_TYPE | FUNC_PARAM_SUPPORT_BOOL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .inputParaInfo[0][1] = {.isLastParam = false,
                                           .startParam = 2,
                                           .endParam = 2,
                                           .validDataType = FUNC_PARAM_SUPPORT_INTEGER_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_VALUE_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_HAS_RANGE,
                                           .range = {.iMinVal = 0, .iMaxVal = INT64_MAX}},
                   .inputParaInfo[0][2] = {.isLastParam = true,
                                           .startParam = 3,
                                           .endParam = 3,
                                           .validDataType = FUNC_PARAM_SUPPORT_INTEGER_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_VALUE_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_HAS_FIXED_VALUE,
                                           .fixedValueSize = 3,
                                           .fixedNumValue = {0, 1, 2}},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_BIGINT_TYPE}},
    .translateFunc = translateOutBigInt,
    .getEnvFunc   = getBitChangesFuncEnv,
    .initFunc     = bitChangesFunctionSetup,
    .processFunc  = bitChangesFunction,
    .finalizeFunc = bitChangesFinalize,
  },
  {
    .name = "bit_duration",
    .type = FUNCTION_TYPE_BIT_DURATION,
    .classification = FUNC_MGT_AGG_FUNC | FUNC_MGT_TIMELINE_FUNC | FUNC_MGT_INTERVAL_INTERPO_FUNC |
                      FUNC_MGT_IMPLICIT_TS_FUNC | FUNC_MGT_FORBID_SYSTABLE_FUNC | FUNC_MGT_PRIMARY_KEY_FUNC |
                      FUNC_MGT_DEGRADED_TIMELINE_ROW_ORDER_FUNC,
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 3,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = false,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_INTEGER_TYPE | FUNC_PARAM_SUPPORT_BOOL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .inputParaInfo[0][1] = {.isLastParam = false,
                                           .startParam = 2,
                                           .endParam = 2,
                                           .validDataType = FUNC_PARAM_SUPPORT_INTEGER_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_VALUE_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_HAS_RANGE,
                                           .range = {.iMinVal = 1, .iMaxVal = INT64_MAX}},
                   .inputParaInfo[0][2] = {.isLastParam = true,
                                           .startParam = 3,
                                           .endParam = 3,
                                           .validDataType = FUNC_PARAM_SUPPORT_INTEGER_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_VALUE_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_HAS_FIXED_VALUE,
                                           .fixedValueSize = 3,
                                           .fixedNumValue = {BIT_DURATION_FLAG_NONZERO, BIT_DURATION_FLAG_ZERO,
                                                             BIT_DURATION_FLAG_TOTAL}},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_BIGINT_TYPE}},
    .translateFunc = translateOutBigInt,
    .getEnvFunc   = getBitDurationFuncEnv,
    .initFunc     = bitDurationFunctionSetup,
    .processFunc  = bitDurationFunction,
    .finalizeFunc = bitDurationFinalize,
  },
  // Keep newly added entries at the end: a builtin's array index is its funcId.
  {
    .name = "_tpre_wstart",
    .type = FUNCTION_TYPE_TPREV_WSTART,
    .classification = FUNC_MGT_PSEUDO_COLUMN_FUNC | FUNC_MGT_PLACE_HOLDER_FUNC | FUNC_MGT_SKIP_SCAN_CHECK_FUNC,
    .fqPushCap = 0x0,
    .parameters = {.minParamNum = 0, .maxParamNum = 0,
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_TIMESTAMP_TYPE}},
    .translateFunc = translatePlaceHolderPseudoColumn,
    .getEnvFunc = getTimePseudoFuncEnv,
    .sprocessFunc = streamPseudoScalarFunction,
  },
  {
    .name = "_tpre_wend",
    .type = FUNCTION_TYPE_TPREV_WEND,
    .classification = FUNC_MGT_PSEUDO_COLUMN_FUNC | FUNC_MGT_PLACE_HOLDER_FUNC | FUNC_MGT_SKIP_SCAN_CHECK_FUNC,
    .fqPushCap = 0x0,
    .parameters = {.minParamNum = 0, .maxParamNum = 0,
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_TIMESTAMP_TYPE}},
    .translateFunc = translatePlaceHolderPseudoColumn,
    .getEnvFunc = getTimePseudoFuncEnv,
    .sprocessFunc = streamPseudoScalarFunction,
  },
  {
    .name = "_stream_derivative_factor",
    .type = FUNCTION_TYPE_STREAM_DERIVATIVE_FACTOR,
    .classification = FUNC_MGT_SCALAR_FUNC,
    .fqPushCap = 0x0,
    .parameters = {.minParamNum = 3,
                   .maxParamNum = 7,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.startParam = 1, .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_INTEGER_TYPE |
                                                            FUNC_PARAM_SUPPORT_VARCHAR_TYPE | FUNC_PARAM_SUPPORT_NCHAR_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE},
                   .inputParaInfo[0][1] = {.startParam = 2, .endParam = 2,
                                           .validDataType = FUNC_PARAM_SUPPORT_INTEGER_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_VALUE_NODE,
                                           .valueRangeFlag = FUNC_PARAM_HAS_RANGE,
                                           .range = {.iMinVal = 0, .iMaxVal = 2}},
                   .inputParaInfo[0][2] = {.startParam = 3, .endParam = 3,
                                           .validDataType = FUNC_PARAM_SUPPORT_NUMERIC_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE},
                   .inputParaInfo[0][3] = {.startParam = 4, .endParam = 6,
                                           .validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE},
                   .inputParaInfo[0][4] = {.isLastParam = true, .startParam = 7, .endParam = 7,
                                           .validDataType = FUNC_PARAM_SUPPORT_INTEGER_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_VALUE_NODE,
                                           .valueRangeFlag = FUNC_PARAM_HAS_RANGE,
                                           .range = {.iMinVal = 0, .iMaxVal = 1}},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_DOUBLE_TYPE}},
    .translateFunc = translateOutDouble,
    .sprocessFunc = streamDerivativeFactorFunction,
  },
  {
    .name = "_stream_derivative",
    .type = FUNCTION_TYPE_DERIVATIVE,
    .classification = FUNC_MGT_INDEFINITE_ROWS_FUNC | FUNC_MGT_SELECT_FUNC | FUNC_MGT_TIMELINE_FUNC | FUNC_MGT_IMPLICIT_TS_FUNC | FUNC_MGT_PROCESS_BY_ROW |
                      FUNC_MGT_KEEP_ORDER_FUNC | FUNC_MGT_CUMULATIVE_FUNC | FUNC_MGT_FORBID_SYSTABLE_FUNC | FUNC_MGT_PRIMARY_KEY_FUNC,
    .fqPushCap = 0x0,  // FQ_CAP_NONE
    .parameters = {.minParamNum = 4,
                   .maxParamNum = 4,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = false,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_NUMERIC_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .inputParaInfo[0][1] = {.isLastParam = false,
                                           .startParam = 2,
                                           .endParam = 2,
                                           .validDataType = FUNC_PARAM_SUPPORT_INTEGER_TYPE |
                                                            FUNC_PARAM_SUPPORT_VARCHAR_TYPE | FUNC_PARAM_SUPPORT_NCHAR_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE},
                   .inputParaInfo[0][2] = {.isLastParam = false,
                                           .startParam = 3,
                                           .endParam = 3,
                                           .validDataType = FUNC_PARAM_SUPPORT_INTEGER_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_VALUE_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_HAS_FIXED_VALUE,
                                           .fixedValueSize = 2,
                                           .fixedNumValue = {0, 1}},
                   .inputParaInfo[0][3] = {.isLastParam = true, .startParam = 4, .endParam = 4,
                                           .validDataType = FUNC_PARAM_SUPPORT_INTEGER_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_VALUE_NODE,
                                           .valueRangeFlag = FUNC_PARAM_HAS_RANGE,
                                           .range = {.iMinVal = 0, .iMaxVal = 2}},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_DOUBLE_TYPE}},
    .translateFunc = translateOutDouble,
    .getEnvFunc   = getDerivativeFuncEnv,
    .initFunc     = derivativeFuncSetup,
    .processFunc  = derivativeFunction,
    .sprocessFunc = derivativeScalarFunction,
    .finalizeFunc = functionFinalize,
    .estimateReturnRowsFunc = derivativeEstReturnRows,
    .processFuncByRow  = streamDerivativeFunctionByRow,
  },
  // Append new functions: persisted plans store the registry index as funcId.
  MYSQL_TIME_BUILTIN("curdate", FUNCTION_TYPE_MYSQL_CURDATE, 0, 0,
                     0, 0),
  MYSQL_TIME_BUILTIN("current_date", FUNCTION_TYPE_MYSQL_CURRENT_DATE, 0, 0,
                     0, 0),
  MYSQL_TIME_BUILTIN("curtime", FUNCTION_TYPE_MYSQL_CURTIME, 0, 1,
                     FUNC_PARAM_SUPPORT_INTEGER_TYPE, 0),
  MYSQL_TIME_BUILTIN("current_time", FUNCTION_TYPE_MYSQL_CURRENT_TIME, 0, 1,
                     FUNC_PARAM_SUPPORT_INTEGER_TYPE, 0),
  MYSQL_TIME_BUILTIN("current_timestamp", FUNCTION_TYPE_MYSQL_CURRENT_TIMESTAMP, 0, 1,
                     FUNC_PARAM_SUPPORT_INTEGER_TYPE, 0),
  MYSQL_TIME_BUILTIN("datediff", FUNCTION_TYPE_MYSQL_DATEDIFF, 2, 2,
                     MYSQL_TIME_DATE_TYPES, MYSQL_TIME_DATE_TYPES),
  MYSQL_TIME_BUILTIN("date_format", FUNCTION_TYPE_MYSQL_DATE_FORMAT, 2, 2,
                     MYSQL_TIME_DATE_TYPES, MYSQL_TIME_STRING_TYPES),
  MYSQL_TIME_BUILTIN("day", FUNCTION_TYPE_MYSQL_DAY, 1, 1,
                     MYSQL_TIME_DATE_TYPES, 0),
  MYSQL_TIME_BUILTIN("dayname", FUNCTION_TYPE_MYSQL_DAYNAME, 1, 1,
                     MYSQL_TIME_DATE_TYPES, 0),
  MYSQL_TIME_BUILTIN("dayofmonth", FUNCTION_TYPE_MYSQL_DAYOFMONTH, 1, 1,
                     MYSQL_TIME_DATE_TYPES, 0),
  MYSQL_TIME_BUILTIN("dayofyear", FUNCTION_TYPE_MYSQL_DAYOFYEAR, 1, 1,
                     MYSQL_TIME_DATE_TYPES, 0),
  MYSQL_TIME_BUILTIN("extract", FUNCTION_TYPE_MYSQL_EXTRACT, 2, 2,
                     MYSQL_TIME_STRING_TYPES, MYSQL_TIME_DATE_TYPES),
  MYSQL_TIME_BUILTIN("from_days", FUNCTION_TYPE_MYSQL_FROM_DAYS, 1, 1,
                     MYSQL_TIME_NUMBER_TYPES, 0),
  MYSQL_TIME_BUILTIN("from_unixtime", FUNCTION_TYPE_MYSQL_FROM_UNIXTIME, 1, 2,
                     MYSQL_TIME_NUMBER_TYPES, MYSQL_TIME_STRING_TYPES),
  MYSQL_TIME_BUILTIN("hour", FUNCTION_TYPE_MYSQL_HOUR, 1, 1,
                     MYSQL_TIME_DATE_TYPES, 0),
  MYSQL_TIME_BUILTIN("microsecond", FUNCTION_TYPE_MYSQL_MICROSECOND, 1, 1,
                     MYSQL_TIME_DATE_TYPES, 0),
  MYSQL_TIME_BUILTIN("minute", FUNCTION_TYPE_MYSQL_MINUTE, 1, 1,
                     MYSQL_TIME_DATE_TYPES, 0),
  MYSQL_TIME_BUILTIN("month", FUNCTION_TYPE_MYSQL_MONTH, 1, 1,
                     MYSQL_TIME_DATE_TYPES, 0),
  MYSQL_TIME_BUILTIN("monthname", FUNCTION_TYPE_MYSQL_MONTHNAME, 1, 1,
                     MYSQL_TIME_DATE_TYPES, 0),
  MYSQL_TIME_BUILTIN("quarter", FUNCTION_TYPE_MYSQL_QUARTER, 1, 1,
                     MYSQL_TIME_DATE_TYPES, 0),
  MYSQL_TIME_BUILTIN("second", FUNCTION_TYPE_MYSQL_SECOND, 1, 1,
                     MYSQL_TIME_DATE_TYPES, 0),
  MYSQL_TIME_BUILTIN("str_to_date", FUNCTION_TYPE_MYSQL_STR_TO_DATE, 2, 2,
                     MYSQL_TIME_STRING_TYPES, MYSQL_TIME_STRING_TYPES),
  MYSQL_TIME_BUILTIN("to_days", FUNCTION_TYPE_MYSQL_TO_DAYS, 1, 1,
                     MYSQL_TIME_DATE_TYPES, 0),
  MYSQL_TIME_BUILTIN("to_seconds", FUNCTION_TYPE_MYSQL_TO_SECONDS, 1, 1,
                     MYSQL_TIME_DATE_TYPES, 0),
  MYSQL_TIME_BUILTIN("unix_timestamp", FUNCTION_TYPE_MYSQL_UNIX_TIMESTAMP, 0, 1,
                     MYSQL_TIME_DATE_TYPES, 0),
  MYSQL_TIME_BUILTIN("year", FUNCTION_TYPE_MYSQL_YEAR, 1, 1,
                     MYSQL_TIME_DATE_TYPES, 0),
  MYSQL_TIME_BUILTIN("yearweek", FUNCTION_TYPE_MYSQL_YEARWEEK, 1, 2,
                     MYSQL_TIME_DATE_TYPES, MYSQL_TIME_MODE_TYPES),
  {
    .name = "strcmp",
    .type = FUNCTION_TYPE_STRCMP,
    .classification = FUNC_MGT_SCALAR_FUNC | FUNC_MGT_STRING_FUNC,
    // Intentionally not pushed down: STRCMP uses binary comparison, while remote
    // MySQL STRCMP follows the column collation, so results could differ.
    .fqPushCap = FQ_CAP_NONE,
    .parameters = {.minParamNum = 2,
                   .maxParamNum = 2,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 2,
                                           .validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE | FUNC_PARAM_SUPPORT_NCHAR_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_INT_TYPE}},
    .translateFunc = translateOutInt,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = strcmpFunction,
    .finalizeFunc = NULL
  },
  {
    .name = "bit_count",
    .type = FUNCTION_TYPE_BIT_COUNT,
    .classification = FUNC_MGT_SCALAR_FUNC,
    .fqPushCap = FQ_CAP_NONE,
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_NUMERIC_TYPE |
                                                            FUNC_PARAM_SUPPORT_BOOL_TYPE |
                                                            FUNC_PARAM_SUPPORT_VARCHAR_TYPE |
                                                            FUNC_PARAM_SUPPORT_NCHAR_TYPE |
                                                            FUNC_PARAM_SUPPORT_TIMESTAMP_TYPE |
                                                            FUNC_PARAM_SUPPORT_DECIMAL_TYPE |
                                                            FUNC_PARAM_SUPPORT_VARB_TYPE |
                                                            FUNC_PARAM_SUPPORT_BLOB_TYPE |
                                                            FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_BIGINT_TYPE}},
    .translateFunc = translateOutBigInt,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = bitCountFunction,
    .finalizeFunc = NULL,
  },
  {
    .name = "format",
    .type = FUNCTION_TYPE_MYSQL_FORMAT,
    .classification = FUNC_MGT_SCALAR_FUNC,
    // Not pushed down: remote engines format numbers with their own locale rules.
    .fqPushCap = FQ_CAP_NONE,
    .parameters = {.minParamNum = 2,
                   .maxParamNum = 3,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = false,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_NUMERIC_TYPE |
                                                            FUNC_PARAM_SUPPORT_DECIMAL_TYPE |
                                                            FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   // D is numeric, not integer-only: MySQL rounds a non-integer D
                   // half away from zero (format(1.5, 0.5) = '1.5'). NUMERIC covers
                   // the integer and floating families; DECIMAL is not accepted.
                   .inputParaInfo[0][1] = {.isLastParam = false,
                                           .startParam = 2,
                                           .endParam = 2,
                                           .validDataType = FUNC_PARAM_SUPPORT_NUMERIC_TYPE |
                                                            FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .inputParaInfo[0][2] = {.isLastParam = true,
                                           .startParam = 3,
                                           .endParam = 3,
                                           .validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE |
                                                            FUNC_PARAM_SUPPORT_NCHAR_TYPE |
                                                            FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_VALUE_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE}},
    .translateFunc = translateMySqlFormat,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = formatFunction,
    .finalizeFunc = NULL,
  },
  {
    .name = "localtime",
    .type = FUNCTION_TYPE_NOW,
    .classification = FUNC_MGT_SCALAR_FUNC | FUNC_MGT_DATETIME_FUNC | FUNC_MGT_KEEP_ORDER_FUNC,
    .fqPushCap = FQ_CAP_NONE,
    .parameters = {.minParamNum = 0,
                   .maxParamNum = 1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_INTEGER_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_VALUE_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_TIMESTAMP_TYPE}},
    .translateFunc = translateNowToday,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = nowFunction,
    .finalizeFunc = NULL,
  },
  {
    .name = "localtimestamp",
    .type = FUNCTION_TYPE_NOW,
    .classification = FUNC_MGT_SCALAR_FUNC | FUNC_MGT_DATETIME_FUNC | FUNC_MGT_KEEP_ORDER_FUNC,
    .fqPushCap = FQ_CAP_NONE,
    .parameters = {.minParamNum = 0,
                   .maxParamNum = 1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_INTEGER_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_VALUE_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_TIMESTAMP_TYPE}},
    .translateFunc = translateNowToday,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = nowFunction,
    .finalizeFunc = NULL,
  },
  {
    .name = "sysdate",
    .type = FUNCTION_TYPE_SYSDATE,
    .classification = FUNC_MGT_SCALAR_FUNC | FUNC_MGT_DATETIME_FUNC | FUNC_MGT_VOLATILE_FUNC |
                      FUNC_MGT_NO_PUSHDOWN_FUNC,
    .fqPushCap = FQ_CAP_NONE,
    .parameters = {.minParamNum = 0,
                   .maxParamNum = 1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_INTEGER_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_VALUE_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_TIMESTAMP_TYPE}},
    .translateFunc = translateSysdate,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = sysdateFunction,
    .finalizeFunc = NULL,
  },
  {
    .name = "octet_length",
    .type = FUNCTION_TYPE_LENGTH,
    .classification = FUNC_MGT_SCALAR_FUNC | FUNC_MGT_STRING_FUNC,
    .fqPushCap = 0x7 | FQ_CAP_SQLSERVER | FQ_CAP_ORACLE,  // same as length
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_STRING_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE | FUNC_PARAM_SUPPORT_BLOB_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_BIGINT_TYPE}},
    .translateFunc = translateOutBigInt,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = lengthFunction,
    .finalizeFunc = NULL,
  },
  {
    .name = "character_length",
    .type = FUNCTION_TYPE_CHAR_LENGTH,
    .classification = FUNC_MGT_SCALAR_FUNC | FUNC_MGT_STRING_FUNC,
    .fqPushCap = 0x7 | FQ_CAP_SQLSERVER | FQ_CAP_ORACLE,  // same as char_length
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE | FUNC_PARAM_SUPPORT_NCHAR_TYPE | FUNC_PARAM_SUPPORT_VARB_TYPE | FUNC_PARAM_SUPPORT_BLOB_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_BIGINT_TYPE}},
    .translateFunc = translateOutBigInt,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = charLengthFunction,
    .finalizeFunc = NULL,
  },
  {
    .name = "bit_length",
    .type = FUNCTION_TYPE_BIT_LENGTH,
    .classification = FUNC_MGT_SCALAR_FUNC | FUNC_MGT_STRING_FUNC,
    .fqPushCap = FQ_CAP_NONE,
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_STRING_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE | FUNC_PARAM_SUPPORT_BLOB_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_BIGINT_TYPE}},
    .translateFunc = translateOutBigInt,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = bitLengthFunction,
    .finalizeFunc = NULL,
  },
  // fmGetFuncId() returns the index of this table, so new entries MUST be appended.
  // Inserting in the middle would renumber every following function and break
  // serialized plans that store function IDs (e.g. parserTest golden data).
  {
    .name = "log2",
    .type = FUNCTION_TYPE_LOG2,
    .classification = FUNC_MGT_SCALAR_FUNC,
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_NUMERIC_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_DOUBLE_TYPE}},
    .translateFunc = translateOutDouble,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = log2Function,
    .finalizeFunc = NULL,
  },
  {
    .name = "log10",
    .type = FUNCTION_TYPE_LOG10,
    .classification = FUNC_MGT_SCALAR_FUNC,
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_NUMERIC_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_DOUBLE_TYPE}},
    .translateFunc = translateOutDouble,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = log10Function,
    .finalizeFunc = NULL,
  },
  {
    .name = "bit_and",
    .type = FUNCTION_TYPE_BIT_AND,
    .classification = FUNC_MGT_AGG_FUNC | FUNC_MGT_IGNORE_NULL_FUNC | FUNC_MGT_COUNT_LIKE_FUNC,
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_INTEGER_TYPE | FUNC_PARAM_SUPPORT_BOOL_TYPE |
                                                             FUNC_PARAM_SUPPORT_NULL_TYPE | FUNC_PARAM_SUPPORT_VARB_TYPE |
                                                             FUNC_PARAM_SUPPORT_BLOB_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_UBIGINT_TYPE | FUNC_PARAM_SUPPORT_VARB_TYPE |
                                                       FUNC_PARAM_SUPPORT_BLOB_TYPE}},
    .translateFunc = translateBitAgg,
    .getEnvFunc = getBitsAggFuncEnv,
    .initFunc = bitsAggFunctionSetup,
    .processFunc = bitsAggFunction,
    .sprocessFunc = bitAndScalarFunction,
    .finalizeFunc = bitsAggFinalize,
    .cleanupFunc = bitsAggFunctionCleanup,
    .pPartialFunc = "bit_and",
    .pMergeFunc = "bit_and",
  },
  {
    .name = "bit_or",
    .type = FUNCTION_TYPE_BIT_OR,
    .classification = FUNC_MGT_AGG_FUNC | FUNC_MGT_IGNORE_NULL_FUNC | FUNC_MGT_COUNT_LIKE_FUNC,
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_INTEGER_TYPE | FUNC_PARAM_SUPPORT_BOOL_TYPE |
                                                             FUNC_PARAM_SUPPORT_NULL_TYPE | FUNC_PARAM_SUPPORT_VARB_TYPE |
                                                             FUNC_PARAM_SUPPORT_BLOB_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_UBIGINT_TYPE | FUNC_PARAM_SUPPORT_VARB_TYPE |
                                                       FUNC_PARAM_SUPPORT_BLOB_TYPE}},
    .translateFunc = translateBitAgg,
    .getEnvFunc = getBitsAggFuncEnv,
    .initFunc = bitsAggFunctionSetup,
    .processFunc = bitsAggFunction,
    .sprocessFunc = bitOrScalarFunction,
    .finalizeFunc = bitsAggFinalize,
    .cleanupFunc = bitsAggFunctionCleanup,
    .pPartialFunc = "bit_or",
    .pMergeFunc = "bit_or",
  },
  {
    .name = "bit_xor",
    .type = FUNCTION_TYPE_BIT_XOR,
    .classification = FUNC_MGT_AGG_FUNC | FUNC_MGT_IGNORE_NULL_FUNC | FUNC_MGT_COUNT_LIKE_FUNC,
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_INTEGER_TYPE | FUNC_PARAM_SUPPORT_BOOL_TYPE |
                                                             FUNC_PARAM_SUPPORT_NULL_TYPE | FUNC_PARAM_SUPPORT_VARB_TYPE |
                                                             FUNC_PARAM_SUPPORT_BLOB_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_UBIGINT_TYPE | FUNC_PARAM_SUPPORT_VARB_TYPE |
                                                       FUNC_PARAM_SUPPORT_BLOB_TYPE}},
    .translateFunc = translateBitAgg,
    .getEnvFunc = getBitsAggFuncEnv,
    .initFunc = bitsAggFunctionSetup,
    .processFunc = bitsAggFunction,
    .sprocessFunc = bitXorScalarFunction,
    .finalizeFunc = bitsAggFinalize,
    .cleanupFunc = bitsAggFunctionCleanup,
    .pPartialFunc = "bit_xor",
    .pMergeFunc = "bit_xor",
  },
  // CEILING is appended at the end of the array on purpose: inserting it in the
  // middle would shift every later funcId and break persisted plans and tests.
  {
    .name = "ceiling",
    .type = FUNCTION_TYPE_CEIL,
    .classification = FUNC_MGT_SCALAR_FUNC,
    .fqPushCap = 0x7 | FQ_CAP_SQLSERVER | FQ_CAP_ORACLE,  // FQ_CAP_ALL + SQL Server + Oracle
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_NUMERIC_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_NUMERIC_TYPE}},
    .translateFunc = translateOutNum,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = ceilFunction,
    .finalizeFunc = NULL,
  },
  // POWER is a synonym of POW (MySQL-compatible). It reuses the exact same function type,
  // translate function, and scalar execution function as POW; only the registered name differs.
  // Reusing FUNCTION_TYPE_POW also keeps federated-query SQL dialect rendering (PostgreSQL,
  // SQL Server, Oracle, InfluxQL emit POWER) working without any extra changes.
  //
  // This entry MUST stay at the end of funcMgtBuiltins[]. fmGetFuncId() returns the index
  // of this table, so inserting a new entry in the middle would renumber every following
  // function and break serialized plans that store function IDs (e.g. parserTest golden data).
  {
    .name = "power",
    .type = FUNCTION_TYPE_POW,
    .classification = FUNC_MGT_SCALAR_FUNC,
    .fqPushCap = 0x7 | FQ_CAP_SQLSERVER | FQ_CAP_ORACLE,  // FQ_CAP_ALL + SQL Server + Oracle
    .parameters = {.minParamNum = 2,
                   .maxParamNum = 2,
                   .paramInfoPattern = 1,
                   // POWER(X, Y): both arguments accept numeric types or NULL, same as POW.
                   .inputParaInfo[0][0] = {.isLastParam = false,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_NUMERIC_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .inputParaInfo[0][1] = {.isLastParam = true,
                                           .startParam = 2,
                                           .endParam = 2,
                                           .validDataType = FUNC_PARAM_SUPPORT_NUMERIC_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   // The result of POWER is always DOUBLE, identical to POW.
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_DOUBLE_TYPE}},
    .translateFunc = translateOutDouble,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    // Directly reuse powFunction (libm pow() with NULL propagation and Inf/NaN -> NULL).
    .sprocessFunc = powFunction,
    .finalizeFunc = NULL,
  },
  // Append new functions: persisted plans store the registry index as funcId.
  // Keep newly appended functions at the tail so existing function IDs stay stable.
  //
  // Input whitelist note: the validDataType mask below MUST list the concrete
  // string type bits (VARCHAR_TYPE, NCHAR_TYPE) rather than the composite
  // FUNC_PARAM_SUPPORT_VAR_TYPE / FUNC_PARAM_SUPPORT_STRING_TYPE bits.
  // paramSupportDataType dispatches each data type to its own paramSupport*
  // predicate, and those predicates already accept the wide bits implicitly:
  //   paramSupportVarBinary accepts VARB_TYPE / ALL_TYPE / VAR_TYPE / STRING_TYPE
  //   paramSupportJSON      accepts JSON_TYPE / ALL_TYPE / VAR_TYPE
  //   paramSupportGeometry  accepts GEOMETRY_TYPE / ALL_TYPE / VAR_TYPE
  // So a whitelist containing VAR_TYPE would let VARBINARY, JSON and GEOMETRY all
  // bypass the rejection logic. Likewise FUNC_PARAM_SUPPORT_BLOB_TYPE covers both
  // BLOB and MEDIUMBLOB (they share paramSupportBlob); omitting it rejects both.
  {
    .name = "oct",
    .type = FUNCTION_TYPE_OCT,
    .classification = FUNC_MGT_SCALAR_FUNC,
    .fqPushCap = FQ_CAP_NONE,
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_NUMERIC_TYPE |
                                                            FUNC_PARAM_SUPPORT_BOOL_TYPE |
                                                            FUNC_PARAM_SUPPORT_VARCHAR_TYPE |
                                                            FUNC_PARAM_SUPPORT_NCHAR_TYPE |
                                                            FUNC_PARAM_SUPPORT_TIMESTAMP_TYPE |
                                                            FUNC_PARAM_SUPPORT_DECIMAL_TYPE |
                                                            FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE}},
    .translateFunc = translateOutVarchar,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = octFunction,
    .finalizeFunc = NULL,
  },
  {
    .name = "cot",
    .type = FUNCTION_TYPE_COT,
    .classification = FUNC_MGT_SCALAR_FUNC,
    .fqPushCap = 0,
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_NUMERIC_TYPE | FUNC_PARAM_SUPPORT_DECIMAL_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_DOUBLE_TYPE}},
    .translateFunc = translateOutDouble,
    .getEnvFunc = NULL,
    .initFunc = NULL,
    .sprocessFunc = cotFunction,
    .finalizeFunc = NULL,
  },
  {
    .name = "export_set",
    .type = FUNCTION_TYPE_EXPORT_SET,
    .classification = FUNC_MGT_SCALAR_FUNC | FUNC_MGT_STRING_FUNC,
    .fqPushCap = FQ_CAP_NONE,
    .parameters = {.minParamNum = 3,
                   .maxParamNum = 5,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = false,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_NUMERIC_TYPE |
                                                            FUNC_PARAM_SUPPORT_BOOL_TYPE |
                                                            FUNC_PARAM_SUPPORT_DECIMAL_TYPE |
                                                            FUNC_PARAM_SUPPORT_VARCHAR_TYPE |
                                                            FUNC_PARAM_SUPPORT_NCHAR_TYPE |
                                                            FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .inputParaInfo[0][1] = {.isLastParam = false,
                                           .startParam = 2,
                                           .endParam = 2,
                                           .validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE | FUNC_PARAM_SUPPORT_NCHAR_TYPE |
                                                            FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .inputParaInfo[0][2] = {.isLastParam = false,
                                           .startParam = 3,
                                           .endParam = 3,
                                           .validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE | FUNC_PARAM_SUPPORT_NCHAR_TYPE |
                                                            FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .inputParaInfo[0][3] = {.isLastParam = false,
                                           .startParam = 4,
                                           .endParam = 4,
                                           .validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE | FUNC_PARAM_SUPPORT_NCHAR_TYPE |
                                                            FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .inputParaInfo[0][4] = {.isLastParam = true,
                                           .startParam = 5,
                                           .endParam = 5,
                                           .validDataType = FUNC_PARAM_SUPPORT_NUMERIC_TYPE |
                                                            FUNC_PARAM_SUPPORT_BOOL_TYPE |
                                                            FUNC_PARAM_SUPPORT_DECIMAL_TYPE |
                                                            FUNC_PARAM_SUPPORT_VARCHAR_TYPE |
                                                            FUNC_PARAM_SUPPORT_NCHAR_TYPE |
                                                            FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE | FUNC_PARAM_SUPPORT_NCHAR_TYPE}},
    .translateFunc = translateExportSet,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = exportSetFunction,
    .finalizeFunc = NULL,
  },
  // Appended after all existing entries so existing funcIds (array indices)
  // stay stable for plans serialized by older clients/servers.
  {
    .name = "hex",
    .type = FUNCTION_TYPE_HEX,
    .classification = FUNC_MGT_SCALAR_FUNC | FUNC_MGT_STRING_FUNC,
    .fqPushCap = 0x3,  // FQ_CAP_MYSQL_PG
    .fqArg0NcharPushCapSet = true,
    .fqArg0NcharPushCap = FQ_CAP_NONE,
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_BOOL_TYPE | FUNC_PARAM_SUPPORT_NUMERIC_TYPE | FUNC_PARAM_SUPPORT_DECIMAL_TYPE | FUNC_PARAM_SUPPORT_VARCHAR_TYPE | FUNC_PARAM_SUPPORT_VARB_TYPE | FUNC_PARAM_SUPPORT_NCHAR_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE}},
    .translateFunc = translateHex,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = hexFunction,
    .finalizeFunc = NULL
  },
  {
    .name = "unhex",
    .type = FUNCTION_TYPE_UNHEX,
    .classification = FUNC_MGT_SCALAR_FUNC | FUNC_MGT_STRING_FUNC,
    .fqPushCap = 0x3,  // FQ_CAP_MYSQL_PG
    .fqArg0NcharPushCapSet = true,
    .fqArg0NcharPushCap = FQ_CAP_NONE,
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE | FUNC_PARAM_SUPPORT_VARB_TYPE | FUNC_PARAM_SUPPORT_NCHAR_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_VARB_TYPE}},
    .translateFunc = translateUnhex,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = unhexFunction,
    .finalizeFunc = NULL
  },
  // BIN is appended after the dev-added functions: funcId is this array index,
  // so inserting it earlier would renumber existing functions.
  {
    .name = "bin",
    .type = FUNCTION_TYPE_BIN,
    .classification = FUNC_MGT_SCALAR_FUNC | FUNC_MGT_STRING_FUNC,
    .fqPushCap = FQ_CAP_NONE,
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_BOOL_TYPE | FUNC_PARAM_SUPPORT_NUMERIC_TYPE | FUNC_PARAM_SUPPORT_DECIMAL_TYPE | FUNC_PARAM_SUPPORT_TIMESTAMP_TYPE | FUNC_PARAM_SUPPORT_VARCHAR_TYPE | FUNC_PARAM_SUPPORT_NCHAR_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE}},
    .translateFunc = translateBin,
    .getEnvFunc = NULL,
    .initFunc = NULL,
    .sprocessFunc = binFunction,
    .finalizeFunc = NULL
  },
  {
    .name = "__timestamp_join_key",
    .type = FUNCTION_TYPE_TIMESTAMP_JOIN_KEY,
    .classification = FUNC_MGT_SCALAR_FUNC | FUNC_MGT_DATETIME_FUNC,
    .parameters = {
      .minParamNum = 2, .maxParamNum = 2, .paramInfoPattern = 1,
      .inputParaInfo[0][0] = {
        .startParam = 1, .endParam = 1,
        .validDataType = FUNC_PARAM_SUPPORT_TIMESTAMP_TYPE,
        .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE},
      .inputParaInfo[0][1] = {
        .isLastParam = true, .startParam = 2, .endParam = 2,
        .validDataType = FUNC_PARAM_SUPPORT_TINYINT_TYPE,
        .validNodeType = FUNC_PARAM_SUPPORT_VALUE_NODE},
      .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_VARB_TYPE}},
    .translateFunc = translateTimestampJoinKey,
    .sprocessFunc = timestampJoinKeyFunction,
  },
  {
    .name = "sample_m4",
    .type = FUNCTION_TYPE_SAMPLE_M4,
    .classification = FUNC_MGT_AGG_FUNC | FUNC_MGT_SELECT_FUNC |
                      FUNC_MGT_MULTI_ROWS_FUNC | FUNC_MGT_FORBID_FILL_FUNC,
    .fqPushCap = FQ_CAP_NONE,
    .parameters = {
      .minParamNum = 1,
      .maxParamNum = 3,
      .paramInfoPattern = 1,
      .inputParaInfo[0][0] = {
        .startParam = 1, .endParam = 1,
        .validDataType = FUNC_PARAM_SUPPORT_ALL_TYPE,
        .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
      },
      .inputParaInfo[0][1] = {
        .startParam = 2, .endParam = 2,
        .validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE,
        .validNodeType = FUNC_PARAM_SUPPORT_VALUE_NODE,
      },
      .inputParaInfo[0][2] = {
        .isLastParam = true, .startParam = 3, .endParam = 3,
        .validDataType = FUNC_PARAM_SUPPORT_BOOL_TYPE |
                         FUNC_PARAM_SUPPORT_NULL_TYPE,
        .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
      },
      .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_ALL_TYPE},
    },
    .translateFunc = translateSampleM4,
    .getEnvFunc = getSampleM4FuncEnv,
    .initFunc = sampleM4FunctionSetup,
    .processFunc = sampleM4Function,
    .sprocessFunc = sampleScalarFunction,
    .finalizeFunc = sampleM4Finalize,
  },
  // MySQL-compatible string functions are appended after every existing entry so
  // that their funcIds do not renumber the builtins that follow them in plans
  // serialized by older clients, servers, or stream tasks.
  {
    .name = "space",
    .type = FUNCTION_TYPE_SPACE,
    .classification = FUNC_MGT_SCALAR_FUNC | FUNC_MGT_STRING_FUNC,
    .fqPushCap = FQ_CAP_NONE,
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_INTEGER_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE}},
    .translateFunc = translateSpace,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = spaceFunction,
    .finalizeFunc = NULL
  },
  {
    .name = "reverse",
    .type = FUNCTION_TYPE_REVERSE,
    .classification = FUNC_MGT_SCALAR_FUNC | FUNC_MGT_STRING_FUNC,
    .fqPushCap = FQ_CAP_NONE,
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE | FUNC_PARAM_SUPPORT_NCHAR_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE | FUNC_PARAM_SUPPORT_NCHAR_TYPE}},
    .translateFunc = translateOutStrFirstIn,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = reverseFunction,
    .finalizeFunc = NULL
  },
  {
    .name = "quote",
    .type = FUNCTION_TYPE_QUOTE,
    .classification = FUNC_MGT_SCALAR_FUNC | FUNC_MGT_STRING_FUNC,
    .fqPushCap = FQ_CAP_NONE,
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE | FUNC_PARAM_SUPPORT_NCHAR_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE | FUNC_PARAM_SUPPORT_NCHAR_TYPE}},
    .translateFunc = translateQuote,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = quoteFunction,
    .finalizeFunc = NULL
  },
  {
    .name = "mid",
    .type = FUNCTION_TYPE_SUBSTR,
    .classification = FUNC_MGT_SCALAR_FUNC | FUNC_MGT_STRING_FUNC,
    .fqPushCap = FQ_CAP_NONE,
    .parameters = {.minParamNum = 2,
                   .maxParamNum = 3,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = false,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE | FUNC_PARAM_SUPPORT_NCHAR_TYPE | FUNC_PARAM_SUPPORT_BLOB_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .inputParaInfo[0][1] = {.isLastParam = true,
                                           .startParam = 2,
                                           .endParam = 3,
                                           .validDataType = FUNC_PARAM_SUPPORT_INTEGER_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE | FUNC_PARAM_SUPPORT_NCHAR_TYPE | FUNC_PARAM_SUPPORT_BLOB_TYPE}},
    .translateFunc = translateOutStrFirstIn,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = substrFunction,
    .finalizeFunc = NULL
  },
  {
    .name = "rpad",
    .type = FUNCTION_TYPE_RPAD,
    .classification = FUNC_MGT_SCALAR_FUNC | FUNC_MGT_STRING_FUNC,
    .fqPushCap = FQ_CAP_NONE,
    .parameters = {.minParamNum = 3,
                   .maxParamNum = 3,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = false,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE | FUNC_PARAM_SUPPORT_NCHAR_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .inputParaInfo[0][1] = {.isLastParam = false,
                                           .startParam = 2,
                                           .endParam = 2,
                                           .validDataType = FUNC_PARAM_SUPPORT_INTEGER_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .inputParaInfo[0][2] = {.isLastParam = true,
                                           .startParam = 3,
                                           .endParam = 3,
                                           .validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE | FUNC_PARAM_SUPPORT_NCHAR_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE | FUNC_PARAM_SUPPORT_NCHAR_TYPE}},
    .translateFunc = translatePad,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = rpadFunction,
    .finalizeFunc = NULL
  },
  {
    .name = "lpad",
    .type = FUNCTION_TYPE_LPAD,
    .classification = FUNC_MGT_SCALAR_FUNC | FUNC_MGT_STRING_FUNC,
    .fqPushCap = FQ_CAP_NONE,
    .parameters = {.minParamNum = 3,
                   .maxParamNum = 3,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = false,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE | FUNC_PARAM_SUPPORT_NCHAR_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .inputParaInfo[0][1] = {.isLastParam = false,
                                           .startParam = 2,
                                           .endParam = 2,
                                           .validDataType = FUNC_PARAM_SUPPORT_INTEGER_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .inputParaInfo[0][2] = {.isLastParam = true,
                                           .startParam = 3,
                                           .endParam = 3,
                                           .validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE | FUNC_PARAM_SUPPORT_NCHAR_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE | FUNC_PARAM_SUPPORT_NCHAR_TYPE}},
    .translateFunc = translatePad,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = lpadFunction,
    .finalizeFunc = NULL
  },
  {
    .name = "locate",
    .type = FUNCTION_TYPE_LOCATE,
    .classification = FUNC_MGT_SCALAR_FUNC | FUNC_MGT_STRING_FUNC,
    .fqPushCap = FQ_CAP_NONE,
    .parameters = {.minParamNum = 2,
                   .maxParamNum = 3,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = false,
                                           .startParam = 1,
                                           .endParam = 2,
                                           .validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE | FUNC_PARAM_SUPPORT_NCHAR_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .inputParaInfo[0][1] = {.isLastParam = true,
                                           .startParam = 3,
                                           .endParam = 3,
                                           .validDataType = FUNC_PARAM_SUPPORT_INTEGER_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_BIGINT_TYPE}},
    .translateFunc = translateOutBigInt,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = locateFunction,
    .finalizeFunc = NULL
  },
  {
    .name = "right",
    .type = FUNCTION_TYPE_RIGHT,
    .classification = FUNC_MGT_SCALAR_FUNC | FUNC_MGT_STRING_FUNC,
    .fqPushCap = FQ_CAP_NONE,
    .parameters = {.minParamNum = 2,
                   .maxParamNum = 2,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = false,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE | FUNC_PARAM_SUPPORT_NCHAR_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .inputParaInfo[0][1] = {.isLastParam = true,
                                           .startParam = 2,
                                           .endParam = 2,
                                           .validDataType = FUNC_PARAM_SUPPORT_INTEGER_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE | FUNC_PARAM_SUPPORT_NCHAR_TYPE}},
    .translateFunc = translateOutStrFirstIn,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = rightFunction,
    .finalizeFunc = NULL
  },
  {
    .name = "left",
    .type = FUNCTION_TYPE_LEFT,
    .classification = FUNC_MGT_SCALAR_FUNC | FUNC_MGT_STRING_FUNC,
    .fqPushCap = FQ_CAP_NONE,
    .parameters = {.minParamNum = 2,
                   .maxParamNum = 2,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = false,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE | FUNC_PARAM_SUPPORT_NCHAR_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .inputParaInfo[0][1] = {.isLastParam = true,
                                           .startParam = 2,
                                           .endParam = 2,
                                           .validDataType = FUNC_PARAM_SUPPORT_INTEGER_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE | FUNC_PARAM_SUPPORT_NCHAR_TYPE}},
    .translateFunc = translateOutStrFirstIn,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = leftFunction,
    .finalizeFunc = NULL
  },
  {
    .name = "ucase",
    .type = FUNCTION_TYPE_UPPER,
    .classification = FUNC_MGT_SCALAR_FUNC | FUNC_MGT_STRING_FUNC,
    .fqPushCap = FQ_CAP_NONE,
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE | FUNC_PARAM_SUPPORT_NCHAR_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE | FUNC_PARAM_SUPPORT_NCHAR_TYPE}},
    .translateFunc = translateOutStrFirstIn,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = upperFunction,
    .finalizeFunc = NULL
  },
  {
    .name = "lcase",
    .type = FUNCTION_TYPE_LOWER,
    .classification = FUNC_MGT_SCALAR_FUNC | FUNC_MGT_STRING_FUNC,
    .fqPushCap = FQ_CAP_NONE,
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE | FUNC_PARAM_SUPPORT_NCHAR_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE | FUNC_PARAM_SUPPORT_NCHAR_TYPE}},
    .translateFunc = translateOutStrFirstIn,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = lowerFunction,
    .finalizeFunc = NULL
  },
  {
    .name = "instr",
    .type = FUNCTION_TYPE_INSTR,
    .classification = FUNC_MGT_SCALAR_FUNC | FUNC_MGT_STRING_FUNC,
    .fqPushCap = FQ_CAP_NONE,
    .parameters = {.minParamNum = 2,
                   .maxParamNum = 2,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 2,
                                           .validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE | FUNC_PARAM_SUPPORT_NCHAR_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_BIGINT_TYPE}},
    .translateFunc = translateOutBigInt,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = instrFunction,
    .finalizeFunc = NULL
  },
  {
    .name = "insert",
    .type = FUNCTION_TYPE_INSERT,
    .classification = FUNC_MGT_SCALAR_FUNC | FUNC_MGT_STRING_FUNC,
    .fqPushCap = FQ_CAP_NONE,
    .parameters = {.minParamNum = 4,
                   .maxParamNum = 4,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = false,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE | FUNC_PARAM_SUPPORT_NCHAR_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .inputParaInfo[0][1] = {.isLastParam = false,
                                           .startParam = 2,
                                           .endParam = 3,
                                           .validDataType = FUNC_PARAM_SUPPORT_INTEGER_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .inputParaInfo[0][2] = {.isLastParam = true,
                                           .startParam = 4,
                                           .endParam = 4,
                                           .validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE | FUNC_PARAM_SUPPORT_NCHAR_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE | FUNC_PARAM_SUPPORT_NCHAR_TYPE}},
    .translateFunc = translateInsert,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = insertFunction,
    .finalizeFunc = NULL
  },
  {
    .name = "field",
    .type = FUNCTION_TYPE_FIELD,
    .classification = FUNC_MGT_SCALAR_FUNC | FUNC_MGT_STRING_FUNC,
    .fqPushCap = FQ_CAP_NONE,
    .parameters = {.minParamNum = 2,
                   .maxParamNum = 64,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 64,
                                           .validDataType = FUNC_PARAM_SUPPORT_NUMERIC_TYPE | FUNC_PARAM_SUPPORT_DECIMAL_TYPE | FUNC_PARAM_SUPPORT_VARCHAR_TYPE | FUNC_PARAM_SUPPORT_NCHAR_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_BIGINT_TYPE}},
    .translateFunc = translateOutBigInt,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = fieldFunction,
    .finalizeFunc = NULL
  },
  {
    .name = "elt",
    .type = FUNCTION_TYPE_ELT,
    .classification = FUNC_MGT_SCALAR_FUNC | FUNC_MGT_STRING_FUNC,
    .fqPushCap = FQ_CAP_NONE,
    .parameters = {.minParamNum = 2,
                   .maxParamNum = 64,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = false,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_INTEGER_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .inputParaInfo[0][1] = {.isLastParam = true,
                                           .startParam = 2,
                                           .endParam = 64,
                                           .validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE | FUNC_PARAM_SUPPORT_NCHAR_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE | FUNC_PARAM_SUPPORT_NCHAR_TYPE}},
    .translateFunc = translateElt,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = eltFunction,
    .finalizeFunc = NULL
  },
  {
    .name = "atan2",
    .type = FUNCTION_TYPE_ATAN2,
    .classification = FUNC_MGT_SCALAR_FUNC,
    .fqPushCap = FQ_CAP_NONE,
    .parameters = {.minParamNum = 2,
                   .maxParamNum = 2,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = false,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_NUMERIC_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .inputParaInfo[0][1] = {.isLastParam = true,
                                           .startParam = 2,
                                           .endParam = 2,
                                           .validDataType = FUNC_PARAM_SUPPORT_NUMERIC_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_DOUBLE_TYPE}},
    .translateFunc = translateOutDouble,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = atanFunction,
    .finalizeFunc = NULL,
  },
  MYSQL_TIME_UNIT_BUILTIN("timestampdiff", FUNCTION_TYPE_MYSQL_TIMESTAMPDIFF, MYSQL_TIME_DATE_TYPES,
                          MYSQL_TIME_DATE_TYPES),
  MYSQL_TIME_UNIT_BUILTIN("timestampadd", FUNCTION_TYPE_MYSQL_TIMESTAMPADD, MYSQL_TIME_NUMBER_TYPES,
                          MYSQL_TIME_DATE_TYPES),
  MYSQL_TIME_BUILTIN("addtime", FUNCTION_TYPE_MYSQL_ADDTIME, 2, 2, MYSQL_TIME_ADDTIME_FIRST_TYPES,
                     MYSQL_TIME_OPERAND_TYPES),
  MYSQL_TIME_BUILTIN("subtime", FUNCTION_TYPE_MYSQL_SUBTIME, 2, 2, MYSQL_TIME_ADDTIME_FIRST_TYPES,
                     MYSQL_TIME_OPERAND_TYPES),
  MYSQL_PERIOD_BUILTIN("period_add", FUNCTION_TYPE_MYSQL_PERIOD_ADD, mysqlPeriodAddFunction),
  MYSQL_PERIOD_BUILTIN("period_diff", FUNCTION_TYPE_MYSQL_PERIOD_DIFF, mysqlPeriodDiffFunction),
  MYSQL_TIME_BUILTIN3("time_format", FUNCTION_TYPE_MYSQL_TIME_FORMAT, 2, 2,
                      MYSQL_TIME_DATE_TYPES, MYSQL_TIME_STRING_TYPES, 0),
  MYSQL_TIME_BUILTIN3("get_format", FUNCTION_TYPE_MYSQL_GET_FORMAT, 2, 2,
                      MYSQL_TIME_STRING_TYPES, MYSQL_TIME_STRING_TYPES, 0),
  MYSQL_TIME_BUILTIN3("makedate", FUNCTION_TYPE_MYSQL_MAKEDATE, 2, 2,
                      MYSQL_TIME_NUMBER_TYPES, MYSQL_TIME_NUMBER_TYPES, 0),
  MYSQL_TIME_BUILTIN3("maketime", FUNCTION_TYPE_MYSQL_MAKETIME, 3, 3,
                      MYSQL_TIME_NUMBER_TYPES, MYSQL_TIME_NUMBER_TYPES, MYSQL_TIME_NUMBER_TYPES),
  MYSQL_TIME_BUILTIN3("date_add", FUNCTION_TYPE_MYSQL_DATE_ADD, 3, 3,
                      MYSQL_TIME_DATE_TYPES, MYSQL_TIME_INTERVAL_EXPR_TYPES, MYSQL_TIME_STRING_TYPES),
  MYSQL_TIME_BUILTIN3("date_sub", FUNCTION_TYPE_MYSQL_DATE_SUB, 3, 3,
                      MYSQL_TIME_DATE_TYPES, MYSQL_TIME_INTERVAL_EXPR_TYPES, MYSQL_TIME_STRING_TYPES),
  MYSQL_TIME_BUILTIN3("subdate", FUNCTION_TYPE_MYSQL_SUBDATE, 2, 3,
                      MYSQL_TIME_DATE_TYPES, MYSQL_TIME_INTERVAL_EXPR_TYPES, MYSQL_TIME_STRING_TYPES),
  // MySQL CONV(N, from_base, to_base):
  // - N accepts numeric, bool, timestamp, varchar, nchar, decimal and NULL.
  //   BINARY/VARBINARY/BLOB are intentionally excluded because CONV parses
  //   text or numeric values, not raw byte strings.
  // - from_base/to_base accept numeric, bool, varchar, nchar, decimal and NULL.
  //   TIMESTAMP is intentionally rejected at translate time: a temporal value
  //   in numeric context is never a valid base in [-36,-2] U [2,36], so there
  //   is no useful runtime path to support here.
  {
    .name = "conv",
    .type = FUNCTION_TYPE_CONV,
    .classification = FUNC_MGT_SCALAR_FUNC,
    .fqPushCap = FQ_CAP_NONE,
    .parameters = {.minParamNum = 3,
                   .maxParamNum = 3,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = false,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_NUMERIC_TYPE |
                                                            FUNC_PARAM_SUPPORT_BOOL_TYPE |
                                                            FUNC_PARAM_SUPPORT_VARCHAR_TYPE |
                                                            FUNC_PARAM_SUPPORT_NCHAR_TYPE |
                                                            FUNC_PARAM_SUPPORT_TIMESTAMP_TYPE |
                                                            FUNC_PARAM_SUPPORT_DECIMAL_TYPE |
                                                            FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .inputParaInfo[0][1] = {.isLastParam = false,
                                           .startParam = 2,
                                           .endParam = 2,
                                           .validDataType = FUNC_PARAM_SUPPORT_NUMERIC_TYPE |
                                                            FUNC_PARAM_SUPPORT_BOOL_TYPE |
                                                            FUNC_PARAM_SUPPORT_VARCHAR_TYPE |
                                                            FUNC_PARAM_SUPPORT_NCHAR_TYPE |
                                                            FUNC_PARAM_SUPPORT_DECIMAL_TYPE |
                                                            FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .inputParaInfo[0][2] = {.isLastParam = true,
                                           .startParam = 3,
                                           .endParam = 3,
                                           .validDataType = FUNC_PARAM_SUPPORT_NUMERIC_TYPE |
                                                            FUNC_PARAM_SUPPORT_BOOL_TYPE |
                                                            FUNC_PARAM_SUPPORT_VARCHAR_TYPE |
                                                            FUNC_PARAM_SUPPORT_NCHAR_TYPE |
                                                            FUNC_PARAM_SUPPORT_DECIMAL_TYPE |
                                                            FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE}},
    .translateFunc = translateOutVarchar,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = convFunction,
    .finalizeFunc = NULL,
  },
  // Append TIME() at the very end: funcId is the index in funcMgtBuiltins and
  // persisted plans store that index, so inserting earlier would shift existing IDs.
  {
    .name = "time",
    .type = FUNCTION_TYPE_TIME,
    .classification = FUNC_MGT_SCALAR_FUNC,
    .fqPushCap = FQ_CAP_NONE,  // no cross-dialect remote SQL rendering; same as other new MySQL time functions
    .parameters = {.minParamNum = 1,
                   .maxParamNum = 1,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = true,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE | FUNC_PARAM_SUPPORT_NCHAR_TYPE | FUNC_PARAM_SUPPORT_TIMESTAMP_TYPE | FUNC_PARAM_SUPPORT_INTEGER_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE}},
    .translateFunc = translateTime,
    .getEnvFunc = NULL,
    .initFunc = NULL,
    .sprocessFunc = timeFunction,
    .finalizeFunc = NULL
  },
  // SEC_TO_TIME: seconds may be numeric (integer/float/DECIMAL) or a VARCHAR/NCHAR numeric prefix, or NULL,
  // which is exactly the existing numeric-or-text interval expression type set.
  MYSQL_TIME_BUILTIN("sec_to_time", FUNCTION_TYPE_MYSQL_SEC_TO_TIME, 1, 1, MYSQL_TIME_INTERVAL_EXPR_TYPES, 0),
  // MySQL regular expression functions: appended last so existing function IDs stay unchanged.
  {
    .name = "regexp_like",
    .type = FUNCTION_TYPE_REGEXP_LIKE,
    .classification = FUNC_MGT_SCALAR_FUNC | FUNC_MGT_STRING_FUNC,
    .fqPushCap = FQ_CAP_NONE,  // not pushed down: remote engines have different regex dialects
    .parameters = {.minParamNum = 2,
                   .maxParamNum = 3,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = false,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE | FUNC_PARAM_SUPPORT_NCHAR_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .inputParaInfo[0][1] = {.isLastParam = false,
                                           .startParam = 2,
                                           .endParam = 2,
                                           .validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE | FUNC_PARAM_SUPPORT_NCHAR_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .inputParaInfo[0][2] = {.isLastParam = true,
                                           .startParam = 3,
                                           .endParam = 3,
                                           .validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE | FUNC_PARAM_SUPPORT_NCHAR_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_VALUE_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_BOOL_TYPE}},
    .translateFunc = translateRegexpLike,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = regexpLikeFunction,
    .finalizeFunc = NULL,
  },
  {
    .name = "regexp_substr",
    .type = FUNCTION_TYPE_REGEXP_SUBSTR,
    .classification = FUNC_MGT_SCALAR_FUNC | FUNC_MGT_STRING_FUNC,
    .fqPushCap = FQ_CAP_NONE,  // not pushed down: remote engines have different regex dialects
    .parameters = {.minParamNum = 2,
                   .maxParamNum = 5,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = false,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE | FUNC_PARAM_SUPPORT_NCHAR_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .inputParaInfo[0][1] = {.isLastParam = false,
                                           .startParam = 2,
                                           .endParam = 2,
                                           .validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE | FUNC_PARAM_SUPPORT_NCHAR_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_VALUE_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .inputParaInfo[0][2] = {.isLastParam = false,
                                           .startParam = 3,
                                           .endParam = 3,
                                           .validDataType = FUNC_PARAM_SUPPORT_INTEGER_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .inputParaInfo[0][3] = {.isLastParam = false,
                                           .startParam = 4,
                                           .endParam = 4,
                                           .validDataType = FUNC_PARAM_SUPPORT_INTEGER_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .inputParaInfo[0][4] = {.isLastParam = true,
                                           .startParam = 5,
                                           .endParam = 5,
                                           .validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE | FUNC_PARAM_SUPPORT_NCHAR_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_VALUE_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE | FUNC_PARAM_SUPPORT_NCHAR_TYPE}},
    .translateFunc = translateRegexpSubstr,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = regexpSubstrFunction,
    .finalizeFunc = NULL,
  },
  {
    .name = "regexp_instr",
    .type = FUNCTION_TYPE_REGEXP_INSTR,
    .classification = FUNC_MGT_SCALAR_FUNC | FUNC_MGT_STRING_FUNC,
    .fqPushCap = FQ_CAP_NONE,  // not pushed down: remote engines have different regex dialects
    .parameters = {.minParamNum = 2,
                   .maxParamNum = 6,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = false,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE | FUNC_PARAM_SUPPORT_NCHAR_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .inputParaInfo[0][1] = {.isLastParam = false,
                                           .startParam = 2,
                                           .endParam = 2,
                                           .validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE | FUNC_PARAM_SUPPORT_NCHAR_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_VALUE_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .inputParaInfo[0][2] = {.isLastParam = false,
                                           .startParam = 3,
                                           .endParam = 3,
                                           .validDataType = FUNC_PARAM_SUPPORT_INTEGER_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .inputParaInfo[0][3] = {.isLastParam = false,
                                           .startParam = 4,
                                           .endParam = 4,
                                           .validDataType = FUNC_PARAM_SUPPORT_INTEGER_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .inputParaInfo[0][4] = {.isLastParam = false,
                                           .startParam = 5,
                                           .endParam = 5,
                                           .validDataType = FUNC_PARAM_SUPPORT_INTEGER_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .inputParaInfo[0][5] = {.isLastParam = true,
                                           .startParam = 6,
                                           .endParam = 6,
                                           .validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE | FUNC_PARAM_SUPPORT_NCHAR_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_VALUE_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_BIGINT_TYPE}},
    .translateFunc = translateRegexpInstr,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = regexpInstrFunction,
    .finalizeFunc = NULL,
  },
  {
    .name = "regexp_replace",
    .type = FUNCTION_TYPE_REGEXP_REPLACE,
    .classification = FUNC_MGT_SCALAR_FUNC | FUNC_MGT_STRING_FUNC,
    .fqPushCap = FQ_CAP_NONE,  // not pushed down: remote engines have different regex dialects
    .parameters = {.minParamNum = 3,
                   .maxParamNum = 6,
                   .paramInfoPattern = 1,
                   .inputParaInfo[0][0] = {.isLastParam = false,
                                           .startParam = 1,
                                           .endParam = 1,
                                           .validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE | FUNC_PARAM_SUPPORT_NCHAR_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .inputParaInfo[0][1] = {.isLastParam = false,
                                           .startParam = 2,
                                           .endParam = 2,
                                           .validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE | FUNC_PARAM_SUPPORT_NCHAR_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_VALUE_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .inputParaInfo[0][2] = {.isLastParam = false,
                                           .startParam = 3,
                                           .endParam = 3,
                                           .validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE | FUNC_PARAM_SUPPORT_NCHAR_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .inputParaInfo[0][3] = {.isLastParam = false,
                                           .startParam = 4,
                                           .endParam = 4,
                                           .validDataType = FUNC_PARAM_SUPPORT_INTEGER_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .inputParaInfo[0][4] = {.isLastParam = false,
                                           .startParam = 5,
                                           .endParam = 5,
                                           .validDataType = FUNC_PARAM_SUPPORT_INTEGER_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_EXPR_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .inputParaInfo[0][5] = {.isLastParam = true,
                                           .startParam = 6,
                                           .endParam = 6,
                                           .validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE | FUNC_PARAM_SUPPORT_NCHAR_TYPE | FUNC_PARAM_SUPPORT_NULL_TYPE,
                                           .validNodeType = FUNC_PARAM_SUPPORT_VALUE_NODE,
                                           .paramAttribute = FUNC_PARAM_NO_SPECIFIC_ATTRIBUTE,
                                           .valueRangeFlag = FUNC_PARAM_NO_SPECIFIC_VALUE,},
                   .outputParaInfo = {.validDataType = FUNC_PARAM_SUPPORT_VARCHAR_TYPE | FUNC_PARAM_SUPPORT_NCHAR_TYPE}},
    .translateFunc = translateRegexpReplace,
    .getEnvFunc   = NULL,
    .initFunc     = NULL,
    .sprocessFunc = regexpReplaceFunction,
    .finalizeFunc = NULL,
  },
  // Append-only: persisted plans store the registry index as funcId.
  MYSQL_TIME_BUILTIN("time_to_sec", FUNCTION_TYPE_MYSQL_TIME_TO_SEC, 1, 1,
                     MYSQL_TIME_DATE_TYPES, 0),
};

// clang-format on
#undef MYSQL_TIME_BUILTIN
#undef MYSQL_TIME_UNIT_BUILTIN
#undef MYSQL_PERIOD_BUILTIN
#undef MYSQL_TIME_OPERAND_TYPES
#undef MYSQL_TIME_ADDTIME_FIRST_TYPES
#undef MYSQL_TIME_BUILTIN3
#undef MYSQL_TIME_STRING_TYPES
#undef MYSQL_TIME_DATE_TYPES
#undef MYSQL_TIME_NUMBER_TYPES
#undef MYSQL_TIME_MODE_TYPES
#undef MYSQL_TIME_INTERVAL_EXPR_TYPES

const int32_t funcMgtBuiltinsNum = (sizeof(funcMgtBuiltins) / sizeof(SBuiltinFuncDefinition));
