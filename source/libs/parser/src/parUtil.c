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

#include "parUtil.h"
#include "cJSON.h"
#include "decimal.h"
#include "extConnector.h"
#include "functionMgt.h"
#include "querynodes.h"
#include "tarray.h"
#include "tlog.h"
#include "ttime.h"

#define USER_AUTH_KEY_MAX_LEN TSDB_USER_LEN + TSDB_TABLE_FNAME_LEN + 2

const void* nullPointer = NULL;

static char* getSyntaxErrFormat(int32_t errCode) {
  switch (errCode) {
    case TSDB_CODE_PAR_SYNTAX_ERROR:
      return "syntax error near \"%s\"";
    case TSDB_CODE_PAR_INCOMPLETE_SQL:
      return "Incomplete SQL statement";
    case TSDB_CODE_PAR_INVALID_COLUMN:
      return "Invalid column name: %s";
    case TSDB_CODE_PAR_TABLE_NOT_EXIST:
      return "Table does not exist: %s";
    case TSDB_CODE_PAR_GET_META_ERROR:
      return "Failed to get table info, error: %s";
    case TSDB_CODE_PAR_AMBIGUOUS_COLUMN:
      return "Column is ambiguous: %s";
    case TSDB_CODE_PAR_WRONG_VALUE_TYPE:
      return "Invalid value type: %s";
    case TSDB_CODE_PAR_INVALID_VARBINARY:
      return "Invalid varbinary value: %s";
    case TSDB_CODE_PAR_ILLEGAL_USE_AGG_FUNCTION:
      return "Aggregation is not allowed here";
    case TSDB_CODE_PAR_WRONG_NUMBER_OF_SELECT:
      return "ORDER BY / GROUP BY item must be the number of a SELECT-list expression";
    case TSDB_CODE_PAR_GROUPBY_LACK_EXPRESSION:
      return "Not a GROUP BY expression";
    case TSDB_CODE_PAR_NOT_SELECT_EXPRESSION:
      return "Not a SELECT expression";
    case TSDB_CODE_PAR_NOT_SINGLE_GROUP:
      return "Not a single-group group function, '%s' is used incorrectly";
    case TSDB_CODE_PAR_TAGS_NOT_MATCHED:
      return "Tag count does not match";
    case TSDB_CODE_PAR_INVALID_TAG_NAME:
      return "Invalid tag name: %s";
    case TSDB_CODE_PAR_NAME_OR_PASSWD_TOO_LONG:
      return "Name or password too long";
    case TSDB_CODE_PAR_ALGR_ID_TOO_LONG:
      return "Algorithm ID too long, max length is 63 characters";
    case TSDB_CODE_PAR_ALGR_NAME_TOO_LONG:
      return "Algorithm name too long, max length is 63 characters";
    case TSDB_CODE_PAR_ALGR_DESC_TOO_LONG:
      return "Algorithm description too long, max length is 127 characters";
    case TSDB_CODE_PAR_ALGR_TYPE_TOO_LONG:
      return "Algorithm type too long, max length is 63 characters";
    case TSDB_CODE_PAR_ALGR_OSSL_NAME_TOO_LONG:
      return "Algorithm OpenSSL name too long, max length is 63 characters";
    case TSDB_CODE_PAR_PASSWD_TOO_SHORT_OR_EMPTY:
      return "Password too short or empty";
    case TSDB_CODE_PAR_INVALID_PORT:
      return "Port should be an integer that is less than 65535 and greater than 0";
    case TSDB_CODE_PAR_INVALID_ENDPOINT:
      return "Endpoint should be in the format of 'fqdn:port'";
    case TSDB_CODE_PAR_EXPRIE_STATEMENT:
      return "This statement is no longer supported";
    case TSDB_CODE_PAR_INTER_VALUE_TOO_SMALL:
      return "Interval cannot be less than %d %s";
    case TSDB_CODE_PAR_INTER_VALUE_TOO_BIG:
      return "Interval cannot be more than %d %s";
    case TSDB_CODE_PAR_DB_NOT_SPECIFIED:
      return "Database not specified";
    case TSDB_CODE_PAR_INVALID_IDENTIFIER_NAME:
      return "Invalid identifier name: %s";
    case TSDB_CODE_PAR_CORRESPONDING_STABLE_ERR:
      return "Corresponding super table not in this db";
    case TSDB_CODE_PAR_GROUPBY_WINDOW_COEXIST:
      return "GROUP BY and WINDOW-clause cannot be used together";
    case TSDB_CODE_PAR_AGG_FUNC_NESTING:
      return "Aggregate functions do not support nesting";
    case TSDB_CODE_PAR_INVALID_STATE_WIN_TYPE:
      return "STATE_WINDOW is only supported on integer/bool/varchar columns";
    case TSDB_CODE_PAR_INVALID_STATE_WIN_COL:
      return "Invalid STATE_WINDOW column specification";
    case TSDB_CODE_PAR_INVALID_STATE_WIN_TABLE:
      return "STATE_WINDOW is not supported for super table queries";
    case TSDB_CODE_PAR_INVALID_STATE_WIN_EXTEND:
      return "Invalid state window extend option";
    case TSDB_CODE_PAR_INTER_SESSION_GAP:
      return "SESSION gap should be fixed time window, and greater than 0";
    case TSDB_CODE_PAR_INTER_SESSION_COL:
      return "SESSION is only supported on the primary timestamp column";
    case TSDB_CODE_PAR_INTER_OFFSET_NEGATIVE:
      return "Interval offset cannot be negative";
    case TSDB_CODE_PAR_INTER_OFFSET_UNIT:
      return "Cannot use 'year' as offset when interval is 'month'";
    case TSDB_CODE_PAR_INTER_OFFSET_TOO_BIG:
      return "Interval offset should be shorter than interval";
    case TSDB_CODE_PAR_INTER_SLIDING_UNIT:
      return "Sliding is not supported when the interval is a natural month/year";
    case TSDB_CODE_PAR_INTER_SLIDING_TOO_BIG:
      return "sliding value must not be larger than the interval value";
    case TSDB_CODE_PAR_INTER_SLIDING_TOO_SMALL:
      /* This text is used as the format string of vsnprintf() in generateSyntaxErrMsg(),
       * so a literal '%' has to be escaped as '%%'. */
      return "sliding value cannot be less than 1%% of interval value";
    case TSDB_CODE_PAR_ONLY_ONE_JSON_TAG:
      return "Only one tag if there is a json tag";
    case TSDB_CODE_PAR_INCORRECT_NUM_OF_COL:
      return "Query block has incorrect number of result columns";
    case TSDB_CODE_PAR_INCORRECT_TIMESTAMP_VAL:
      return "Incorrect TIMESTAMP value: %s";
    case TSDB_CODE_PAR_OFFSET_LESS_ZERO:
      return "soffset/offset cannot be less than 0";
    case TSDB_CODE_PAR_LIMIT_LESS_ZERO:
      return "limit cannot be less than 0";
    case TSDB_CODE_PAR_SLIMIT_LEAK_PARTITION_GROUP_BY:
      return "slimit/soffset are only available for PARTITION/GROUP BY query";
    case TSDB_CODE_PAR_INVALID_TOPIC_QUERY:
      return "Invalid topic query";
    case TSDB_CODE_PAR_INVALID_DROP_STABLE:
      return "Cannot drop super table in batch";
    case TSDB_CODE_PAR_INVALID_FILL_TIME_RANGE:
      return "Start(end) time of query range required or time range too large";
    case TSDB_CODE_PAR_DUPLICATED_COLUMN:
      return "Duplicated column names";
    case TSDB_CODE_PAR_INVALID_TAGS_LENGTH:
      return "Tags length exceeds max length %d";
    case TSDB_CODE_PAR_INVALID_ROW_LENGTH:
      return "Row length exceeds max length %d";
    case TSDB_CODE_PAR_INVALID_COLUMNS_NUM:
      return "Illegal number of columns";
    case TSDB_CODE_PAR_TOO_MANY_COLUMNS:
      return "Too many columns";
    case TSDB_CODE_PAR_INVALID_FIRST_COLUMN:
      return "First column must be timestamp";
    case TSDB_CODE_PAR_INVALID_VAR_COLUMN_LEN:
      return "Invalid column length for var length type";
    case TSDB_CODE_PAR_INVALID_TAGS_NUM:
      return "Invalid number of tag columns";
    case TSDB_CODE_PAR_INVALID_INTERNAL_PK:
      return "Invalid _c0 or _rowts expression";
    case TSDB_CODE_PAR_INVALID_TIMELINE_FUNC:
      return "Invalid timeline function";
    case TSDB_CODE_PAR_INVALID_PASSWD:
      return "Invalid password";
    case TSDB_CODE_PAR_INVALID_ALTER_TABLE:
      return "Invalid alter table statement";
    case TSDB_CODE_PAR_CANNOT_DROP_PRIMARY_KEY:
      return "Primary timestamp column cannot be dropped";
    case TSDB_CODE_PAR_COL_TAG_REF_BY_STM:
      return "Col/Tag referenced by stream";
    case TSDB_CODE_PAR_INVALID_MODIFY_COL:
      return "Only varbinary/binary/nchar/geometry column length could be modified, and the length can only be "
             "increased, not decreased";
    case TSDB_CODE_PAR_INVALID_TBNAME:
      return "Invalid tbname pseudo column";
    case TSDB_CODE_PAR_INVALID_FUNCTION_NAME:
      return "Invalid function name";
    case TSDB_CODE_PAR_COMMENT_TOO_LONG:
      return "Comment too long";
    case TSDB_CODE_PAR_NOT_ALLOWED_FUNC:
      return "Some functions are allowed only in the SELECT list of a query. "
             "And, cannot be mixed with other non scalar functions or columns.";
    case TSDB_CODE_PAR_NOT_ALLOWED_WIN_QUERY:
      return "Window query is not supported because the primary timestamp column is not valid";
    case TSDB_CODE_PAR_INVALID_DROP_COL:
      return "No columns can be dropped";
    case TSDB_CODE_PAR_INVALID_COL_JSON:
      return "Only tags can be of the JSON type";
    case TSDB_CODE_PAR_VALUE_TOO_LONG:
      return "Value too long for column/tag: %s";
    case TSDB_CODE_PAR_INVALID_DELETE_WHERE:
      return "The DELETE statement must only have a definite time window range";
    case TSDB_CODE_PAR_DELETE_FILTER_INVALID_EXPR:
      return "The DELETE column filter only supports simple comparison predicates on a single column";
    case TSDB_CODE_PAR_DELETE_WHERE_OR_NOT_SUPPORT:
      return "The DELETE statement does not support OR between time range, tag and column filter conditions";
    case TSDB_CODE_PAR_DELETE_FILTER_PK_NOT_SUPPORT:
      return "The DELETE column filter is not supported on tables with composite primary key";
    case TSDB_CODE_PAR_DELETE_FILTER_TOO_MANY_RANGES:
      return "Too many discrete ranges generated by the DELETE column filter, please narrow the condition";
    case TSDB_CODE_PAR_INVALID_REDISTRIBUTE_VG:
      return "The REDISTRIBUTE VGROUP statement only supports 1 to 3 dnodes";
    case TSDB_CODE_PAR_FILL_NOT_ALLOWED_FUNC:
      return "%s function is not supported in fill query";
    case TSDB_CODE_PAR_INVALID_WINDOW_PC:
      return "_WSTART, _WEND, _WDURATION, and _ANOMALYMARK can only be used in a window query";
    case TSDB_CODE_PAR_INVALID_TAGS_PC:
      return "Tags can only be applied to super tables and child tables";
    case TSDB_CODE_PAR_WINDOW_NOT_ALLOWED_FUNC:
      return "%s function is not supported in time window query";
    case TSDB_CODE_PAR_INVALID_WINDOW_FUNC:
      return "Window function is not allowed in this clause";
    case TSDB_CODE_PAR_WINDOW_NOT_DEFINED:
      return "Referenced window name is not defined";
    case TSDB_CODE_PAR_STREAM_NOT_ALLOWED_FUNC:
      return "%s function is not supported in stream query";
    case TSDB_CODE_PAR_GROUP_BY_NOT_ALLOWED_FUNC:
      return "%s function is not supported in group query";
    case TSDB_CODE_PAR_SYSTABLE_NOT_ALLOWED_FUNC:
      return "%s function is not supported in system table query";
    case TSDB_CODE_PAR_SYSTABLE_NOT_ALLOWED:
      return "%s is not supported in system table query";
    case TSDB_CODE_PAR_INVALID_INTERP_CLAUSE:
      return "Invalid usage of RANGE clause, EVERY clause or FILL clause";
    case TSDB_CODE_PAR_INVALID_FORECAST_CLAUSE:
      return "Invalid usage of forecast clause";
    case TSDB_CODE_PAR_NO_VALID_FUNC_IN_WIN:
      return "No valid function in window query";
    case TSDB_CODE_PAR_INVALID_OPTR_USAGE:
      return "Invalid usage of expr: %s";
    case TSDB_CODE_PAR_INVALID_IP_RANGE:
      return "Invalid IP range";
    case TSDB_CODE_OUT_OF_MEMORY:
      return "Out of memory";
    case TSDB_CODE_PAR_ORDERBY_AMBIGUOUS:
      return "ORDER BY \"%s\" is ambiguous";
    case TSDB_CODE_PAR_NOT_SUPPORT_MULTI_RESULT:
      return "Operator does not support multiple results: %s";
    case TSDB_CODE_PAR_INVALID_WJOIN_HAVING_EXPR:
      return "HAVING expression is not supported in window join";
    case TSDB_CODE_PAR_INVALID_WIN_OFFSET_UNIT:
      return "Invalid WINDOW_OFFSET unit \"%c\"";
    case TSDB_CODE_PAR_INVALID_PERIOD_UNIT:
      return "Invalid PERIOD unit \"%c\"";
    case TSDB_CODE_PAR_VALID_PRIM_TS_REQUIRED:
      return "Valid primary timestamp required";
    case TSDB_CODE_PAR_NOT_WIN_FUNC:
      return "Column exists for window join with aggregation functions";
    case TSDB_CODE_PAR_TAG_IS_PRIMARY_KEY:
      return "tag %s cannot be composite primary key";
    case TSDB_CODE_PAR_SECOND_COL_PK:
      return "composite primary key column must be second column";
    case TSDB_CODE_PAR_COL_PK_TYPE:
      return "composite primary key column must be of type timestamp, int, uint, bigint, ubigint, and varchar";
    case TSDB_CODE_PAR_INVALID_PK_OP:
      return "composite primary key column cannot be added, modified, or dropped";
    case TSDB_CODE_TSMA_NAME_TOO_LONG:
      return "Tsma name too long";
    case TSDB_CODE_PAR_TBNAME_ERROR:
      return "Pseudo tag tbname not set";
    case TSDB_CODE_PAR_TBNAME_DUPLICATED:
      return "Duplicate table name: %s";
    case TSDB_CODE_PAR_TAG_NAME_DUPLICATED:
      return "Duplicate tag name: %s";
    case TSDB_CODE_PAR_NOT_ALLOWED_DIFFERENT_BY_ROW_FUNC:
      return "Some functions cannot appear in the select list at the same time";
    case TSDB_CODE_PAR_REGULAR_EXPRESSION_ERROR:
      return "Syntax error in regular expression";
    case TSDB_CODE_PAR_TRUE_FOR_NEGATIVE:
      return "True_for duration cannot be negative";
    case TSDB_CODE_PAR_TRUE_FOR_UNIT:
      return "Cannot use 'year' or 'month' as true_for duration";
    case TSDB_CODE_PAR_INVALID_COLUMN_REF:
      return "Invalid column reference";
    case TSDB_CODE_PAR_INVALID_SLIDING_OFFSET:
      return "Invalid sliding offset";
    case TSDB_CODE_PAR_INVALID_INTERVAL_OFFSET:
      return "Invalid interval offset";
    case TSDB_CODE_PAR_INVALID_REF_COLUMN:
      return "Invalid virtual table's ref column";
    case TSDB_CODE_PAR_INVALID_TABLE_TYPE:
      return "Invalid table type";
    case TSDB_CODE_PAR_INVALID_REF_COLUMN_TYPE:
      return "Invalid virtual table's ref column type";
    case TSDB_CODE_PAR_MISMATCH_STABLE_TYPE:
      return "Cannot create a child table using a virtual super table";
    case TSDB_CODE_STREAM_INVALID_TIME_UNIT:
      return "Invalid time unit in create stream clause";
    case TSDB_CODE_STREAM_INVALID_SYNTAX:
      return "Invalid syntax in create stream clause";
    case TSDB_CODE_STREAM_INVALID_NOTIFY:
      return "Invalid notify clause in create stream clause";
    case TSDB_CODE_STREAM_INVALID_TRIGGER:
      return "Invalid trigger clause in create stream clause";
    case TSDB_CODE_STREAM_INVALID_QUERY:
      return "Invalid query clause in create stream clause";
    case TSDB_CODE_STREAM_INVALID_OUT_TABLE:
      return "Invalid out table clause in create stream clause";
    case TSDB_CODE_STREAM_NO_TRIGGER_TABLE:
      return "Trigger table not specified in create stream clause";
    case TSDB_CODE_STREAM_INVALID_PRE_FILTER:
      return "Invalid pre-filter in create stream clause";
    case TSDB_CODE_PAR_INVALID_TRUE_FOR_COUNT:
      return "TRUE_FOR COUNT must be a non-negative integer not exceeding INT32_MAX";
    case TSDB_CODE_STREAM_INVALID_PARTITION:
      return "Invalid partition in create stream clause";
    case TSDB_CODE_STREAM_INVALID_SUBTABLE:
      return "Invalid subtable in create stream clause";
    case TSDB_CODE_STREAM_INVALID_OUT_TAGS:
      return "Invalid out tags in create stream clause";
    case TSDB_CODE_STREAM_INVALID_NOTIFY_COND:
      return "Invalid notify condition in create stream clause";
    case TSDB_CODE_STREAM_INVALID_PLACE_HOLDER:
      return "Invalid placeholder in create stream clause";
    case TSDB_CODE_PAR_ORDERBY_UNKNOWN_EXPR:
      return "Invalid expr in order by clause: %s";
    case TSDB_CODE_PAR_OPTION_DUPLICATED:
      return "Duplicate option: %s";
    case TSDB_CODE_PAR_INVALID_OPTION_VALUE:
      return "Invalid value for option: %s";
    case TSDB_CODE_PAR_OPTION_VALUE_TOO_LONG:
      return "Option:%s value too long, should be less than %d";
    case TSDB_CODE_PAR_OPTION_VALUE_TOO_SHORT:
      return "Option:%s value too short, should be %d or longer";
    case TSDB_CODE_PAR_OPTION_VALUE_TOO_BIG:
      return "Option:%s value is too large, should be less than %d";
    case TSDB_CODE_PAR_OPTION_VALUE_TOO_SMALL:
      return "Option:%s value too small, should be %d or greater";
    case TSDB_CODE_PAR_ORDERBY_INVALID_EXPR:
      return "Aggregate functions cannot be used for sorting in non-aggregate queries";
    case TSDB_CODE_PAR_COL_PERMISSION_DENIED:
      return "Permission denied for column: %s";
    case TSDB_CODE_PAR_NOT_ALLOWED_FILL_MODE:
      return "FILL NEAR mode is not supported in window query";
    case TSDB_CODE_PAR_NOT_ALLOWED_FILL_VALUES:
      return "Fill values can only be used with fill VALUE/VALUE_F "
             "or PREV/NEXT/NEAR mode with surrounding time";
    case TSDB_CODE_PAR_EXT_WIN_COL_IN_WHERE:
      return "WHERE clause cannot reference EXTERNAL_WINDOW column: %s";
    case TSDB_CODE_OSS_NOT_SUPPORT:
      return "Operation not supported in community edition: %s";
    case TSDB_CODE_PAR_INVALID_TIMEZONE:
      return "Invalid or unsupported timezone: '%s'";
    case TSDB_CODE_VTABLE_PRIMTS_HAS_REF:
      return "Virtual table primary timestamp column should not have a ref column";
    case TSDB_CODE_PAR_ARCHIVE_INSERT_TARGET:
      return "ARCHIVE only supports INSERT INTO SELECT into a single existing child table";
    default:
      return "Unknown error";
  }
}

int32_t generateSyntaxErrMsg(SMsgBuf* pBuf, int32_t errCode, ...) {
  if (pBuf->buf == NULL) return errCode;
  va_list vArgList;
  va_start(vArgList, errCode);
  (void)vsnprintf(pBuf->buf, pBuf->len, getSyntaxErrFormat(errCode), vArgList);
  va_end(vArgList);
  return errCode;
}

int32_t generateSyntaxErrMsgExt(SMsgBuf* pBuf, int32_t errCode, const char* pFormat, ...) {
  va_list vArgList;
  va_start(vArgList, pFormat);
  (void)vsnprintf(pBuf->buf, pBuf->len, pFormat, vArgList);
  va_end(vArgList);
  return errCode;
}

static int32_t convertWindowJoinOffset(const char* pLiteral, uint8_t precision,
                                       bool precisionResolved, int64_t* pValue,
                                       char* pUnit, SMsgBuf* pMsgBuf) {
  bool negative = pLiteral[0] == '-';
  const char* pDigits = pLiteral;
  if (negative) {
    ++pDigits;
    uint32_t type = 0;
    uint32_t len = tGetToken(pDigits, &type, NULL);
    while (TK_NK_SPACE == type || TK_NK_COMMENT == type) {
      pDigits += len;
      len = tGetToken(pDigits, &type, NULL);
    }
  }

  char* pEnd = NULL;
  SET_ERRNO(0);
  uint64_t magnitude = taosStr2UInt64(pDigits, &pEnd, 10);
  if (ERRNO != 0 || pEnd == pDigits || *pEnd == '\0' || pEnd[1] != '\0' ||
      magnitude > (uint64_t)INT64_MAX + negative) {
    return generateSyntaxErrMsg(pMsgBuf, TSDB_CODE_PAR_WRONG_VALUE_TYPE,
                                pLiteral);
  }
  *pUnit = *pEnd;
  if (IS_CALENDAR_TIME_DURATION(*pUnit)) {
    return generateSyntaxErrMsg(pMsgBuf, TSDB_CODE_PAR_INVALID_WIN_OFFSET_UNIT,
                                *pUnit);
  }
  uint8_t unitPrecision = TSDB_TIME_PRECISION_MILLI;
  if (TIME_UNIT_NANOSECOND == *pUnit) {
    unitPrecision = TSDB_TIME_PRECISION_NANO;
  } else if (TIME_UNIT_MICROSECOND == *pUnit) {
    unitPrecision = TSDB_TIME_PRECISION_MICRO;
  }
  if (precisionResolved && precision < unitPrecision) {
    return generateSyntaxErrMsg(pMsgBuf, TSDB_CODE_PAR_INVALID_WIN_OFFSET_UNIT,
                                *pUnit);
  }
  precision = TMAX(precision, unitPrecision);
  int64_t value = magnitude > INT64_MAX ? INT64_MIN :
      negative ? -(int64_t)magnitude : (int64_t)magnitude;
  int64_t factor = 0;
  int32_t code = getDuration(1, *pUnit, &factor, precision);
  if (TSDB_CODE_SUCCESS != code || factor <= 0 ||
      value < INT64_MIN / factor || value > INT64_MAX / factor) {
    return generateSyntaxErrMsg(pMsgBuf, TSDB_CODE_PAR_WRONG_VALUE_TYPE,
                                pLiteral);
  }
  *pValue = value * factor;
  return TSDB_CODE_SUCCESS;
}

int32_t validateWindowJoinOffset(const SWindowOffsetNode* pOffset,
                                 uint8_t precision, bool precisionResolved,
                                 SMsgBuf* pMsgBuf) {
  const SValueNode* pStart = (const SValueNode*)pOffset->pStartOffset;
  const SValueNode* pEnd = (const SValueNode*)pOffset->pEndOffset;
  int64_t value = 0;
  char unit = 0;
  int32_t code = convertWindowJoinOffset(pStart->literal, precision,
                                         precisionResolved, &value, &unit,
                                         pMsgBuf);
  if (TSDB_CODE_SUCCESS != code) {
    return code;
  }
  return convertWindowJoinOffset(pEnd->literal, precision, precisionResolved,
                                 &value, &unit, pMsgBuf);
}

int32_t translateWindowJoinOffset(SWindowOffsetNode* pOffset, uint8_t precision,
                                  SMsgBuf* pMsgBuf) {
  SValueNode* pValues[] = {(SValueNode*)pOffset->pStartOffset,
                           (SValueNode*)pOffset->pEndOffset};
  for (int32_t i = 0; i < 2; ++i) {
    SValueNode* pValue = pValues[i];
    int64_t duration = 0;
    char unit = 0;
    int32_t code = convertWindowJoinOffset(pValue->literal, precision, true,
                                           &duration, &unit, pMsgBuf);
    if (TSDB_CODE_SUCCESS != code) {
      return code;
    }
    code = nodesSetValueNodeValue(pValue, &duration);
    if (TSDB_CODE_SUCCESS != code) return code;
    pValue->unit = unit;
    pValue->node.resType.precision = precision;
    pValue->node.resType.scale = unit;
    pValue->translate = true;
  }
  if (pValues[0]->datum.i > pValues[1]->datum.i) {
    TSWAP(pOffset->pStartOffset, pOffset->pEndOffset);
  }
  return TSDB_CODE_SUCCESS;
}

int32_t buildInvalidOperationMsg(SMsgBuf* pBuf, const char* msg) {
  if (pBuf->buf) {
    tstrncpy(pBuf->buf, msg, pBuf->len);
  }

  return TSDB_CODE_TSC_INVALID_OPERATION;
}

int32_t buildInvalidOperationMsgExt(SMsgBuf* pBuf, const char* pFormat, ...) {
  va_list vArgList;
  va_start(vArgList, pFormat);
  (void)vsnprintf(pBuf->buf, pBuf->len, pFormat, vArgList);
  va_end(vArgList);
  return TSDB_CODE_TSC_INVALID_OPERATION;
}

int32_t buildSyntaxErrMsg(SMsgBuf* pBuf, const char* additionalInfo, const char* sourceStr) {
  if (pBuf == NULL) return TSDB_CODE_TSC_SQL_SYNTAX_ERROR;
  const char* msgFormat1 = "syntax error near \'%s\'";
  const char* msgFormat2 = "syntax error near \'%s\' (%s)";
  const char* msgFormat3 = "%s";

  const char* prefix = "syntax error";
  if (sourceStr == NULL) {
    snprintf(pBuf->buf, pBuf->len, msgFormat1, additionalInfo);
    return TSDB_CODE_TSC_SQL_SYNTAX_ERROR;
  }

  char buf[64] = {0};  // only extract part of sql string
  tstrncpy(buf, sourceStr, tListLen(buf));

  if (additionalInfo != NULL) {
    snprintf(pBuf->buf, pBuf->len, msgFormat2, buf, additionalInfo);
  } else {
    const char* msgFormat = (0 == strncmp(sourceStr, prefix, strlen(prefix))) ? msgFormat3 : msgFormat1;
    snprintf(pBuf->buf, pBuf->len, msgFormat, buf);
  }

  return TSDB_CODE_TSC_SQL_SYNTAX_ERROR;
}

int32_t checkCsvFileBom(const char* pBuf, size_t bufLen) {
  if (pBuf == NULL || bufLen == 0) {
    return 0;
  }

  const uint8_t* b = (const uint8_t*)pBuf;
  if (bufLen >= 3 && 0xEF == b[0] && 0xBB == b[1] && 0xBF == b[2]) {
    // UTF-8 BOM, skip it
    return 3;
  }
  if (bufLen >= 2 && ((0xFF == b[0] && 0xFE == b[1]) || (0xFE == b[0] && 0xFF == b[1]))) {
    // UTF-16 LE/BE BOM (UTF-32 LE shares the same FF FE prefix)
    return TSDB_CODE_TSC_INVALID_INPUT;
  }
  if (bufLen >= 4 && 0x00 == b[0] && 0x00 == b[1] && 0xFE == b[2] && 0xFF == b[3]) {
    // UTF-32 BE BOM
    return TSDB_CODE_TSC_INVALID_INPUT;
  }
  return 0;
}

SSchema* getTableColumnSchema(const STableMeta* pTableMeta) { return (SSchema*)pTableMeta->schema; }

SSchemaExt* getTableColumnExtSchema(const STableMeta* pTableMeta) { return pTableMeta->schemaExt; }

static SSchema* getOneColumnSchema(const STableMeta* pTableMeta, int32_t colIndex) {
  SSchema* pSchema = (SSchema*)pTableMeta->schema;
  return &pSchema[colIndex];
}

SSchema* getTableTagSchema(const STableMeta* pTableMeta) {
  return getOneColumnSchema(pTableMeta, getTableInfo(pTableMeta).numOfColumns);
}

int32_t getNumOfColumns(const STableMeta* pTableMeta) {
  // table created according to super table, use data from super table
  return getTableInfo(pTableMeta).numOfColumns;
}

int32_t getNumOfTags(const STableMeta* pTableMeta) { return getTableInfo(pTableMeta).numOfTags; }

STableComInfo getTableInfo(const STableMeta* pTableMeta) { return pTableMeta->tableInfo; }

int32_t getTableTypeFromTableNode(SNode* pTable) {
  if (NULL == pTable) {
    return -1;
  }
  if (QUERY_NODE_REAL_TABLE != nodeType(pTable)) {
    return -1;
  }
  return ((SRealTableNode*)pTable)->pMeta->tableType;
}

SExtSourceInfo* extSourceInfoDup(const SExtSourceInfo* pInfo) {
  if (NULL == pInfo) {
    return NULL;
  }

  SExtSourceInfo* pDup = taosMemoryCalloc(1, sizeof(SExtSourceInfo));
  if (NULL == pDup) {
    return NULL;
  }

  tstrncpy(pDup->source_name, pInfo->source_name, sizeof(pDup->source_name));
  pDup->type = pInfo->type;
  tstrncpy(pDup->host, pInfo->host, sizeof(pDup->host));
  pDup->port = pInfo->port;
  tstrncpy(pDup->user, pInfo->user, sizeof(pDup->user));
  tstrncpy(pDup->password, pInfo->password, sizeof(pDup->password));
  tstrncpy(pDup->database, pInfo->database, sizeof(pDup->database));
  tstrncpy(pDup->schema_name, pInfo->schema_name, sizeof(pDup->schema_name));
  tstrncpy(pDup->options, pInfo->options, sizeof(pDup->options));
  pDup->meta_version = pInfo->meta_version;
  pDup->create_time = pInfo->create_time;

  int32_t code = extCapClone(&pInfo->capability, &pDup->capability);
  if (TSDB_CODE_SUCCESS != code) {
    taosMemoryFree(pDup);
    terrno = code;
    return NULL;
  }
  return pDup;
}

STableMeta* tableMetaDup(const STableMeta* pTableMeta) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t numOfFields = TABLE_TOTAL_COL_NUM(pTableMeta);
  if (numOfFields > TSDB_MAX_COLUMNS || numOfFields < TSDB_MIN_COLUMNS) {
    return NULL;
  }

  size_t baseSize = TABLE_META_BASE_SIZE(pTableMeta);
  bool   hasSchemaExt = (pTableMeta->schemaExt != NULL);
  size_t schemaExtSize = hasSchemaExt ? pTableMeta->tableInfo.numOfColumns * sizeof(SSchemaExt) : 0;
  bool   bHasColRef = (pTableMeta->colRef != NULL && pTableMeta->numOfColRefs > 0);
  size_t colRefSize = bHasColRef ? pTableMeta->numOfColRefs * sizeof(SColRef) : 0;
  bool   bHasTagRef = (pTableMeta->tagRef != NULL && pTableMeta->numOfTagRefs > 0);
  size_t tagRefSize = bHasTagRef ? pTableMeta->numOfTagRefs * sizeof(SColRef) : 0;

  size_t      totalSize = baseSize + schemaExtSize + colRefSize + tagRefSize;
  STableMeta* p = taosMemoryMalloc(totalSize);
  if (NULL == p) return NULL;

  memcpy(p, pTableMeta, baseSize);
  p->colRef = NULL;
  p->tagRef = NULL;
  p->seriesEntries = NULL;
  memset(&p->referenceExt, 0, sizeof(p->referenceExt));
  if (hasSchemaExt) {
    p->schemaExt = (SSchemaExt*)(((char*)p) + baseSize);
    memcpy(p->schemaExt, pTableMeta->schemaExt, schemaExtSize);
  } else {
    p->schemaExt = NULL;
  }
  if (bHasColRef) {
    p->colRef = (SColRef*)(((char*)p) + baseSize + schemaExtSize);
    memcpy(p->colRef, pTableMeta->colRef, colRefSize);
    PAR_ERR_JRET(queryCloneColRefTagConds(pTableMeta->colRef, pTableMeta->numOfColRefs, p->colRef));
  } else {
    p->colRef = NULL;
  }
  if (bHasTagRef) {
    p->tagRef = (SColRef*)(((char*)p) + baseSize + schemaExtSize + colRefSize);
    memcpy(p->tagRef, pTableMeta->tagRef, tagRefSize);
    PAR_ERR_JRET(queryCloneColRefTagConds(pTableMeta->tagRef, pTableMeta->numOfTagRefs, p->tagRef));
  } else {
    p->tagRef = NULL;
    p->numOfTagRefs = 0;
  }
  PAR_ERR_JRET(tCloneVtableReferenceExt(&pTableMeta->referenceExt, &p->referenceExt));
  PAR_ERR_JRET(queryCloneSeriesEntries(pTableMeta->seriesEntries, pTableMeta->numOfSeries, &p->seriesEntries));
  return p;

_return:
  queryFreeTableMeta(p);
  return NULL;
}

static int32_t binaryLiteralDigit(char c) {
  if (c >= '0' && c <= '9') return c - '0';
  if (c >= 'a' && c <= 'f') return c - 'a' + 10;
  if (c >= 'A' && c <= 'F') return c - 'A' + 10;
  return -1;
}

int32_t decodeBinaryLiteral(const char* pLiteral, uint32_t literalLen, uint8_t** ppBytes, uint32_t* pByteLen) {
  if (NULL == ppBytes || NULL == pByteLen) return TSDB_CODE_INVALID_PARA;
  *ppBytes = NULL;
  *pByteLen = 0;
  if (NULL == pLiteral) return TSDB_CODE_INVALID_PARA;
  if (literalLen < 3) return TSDB_CODE_PAR_SYNTAX_ERROR;

  bool quoted = pLiteral[1] == '\'';
  if (!quoted && pLiteral[0] != '0') return TSDB_CODE_PAR_SYNTAX_ERROR;
  char prefix = quoted ? pLiteral[0] : pLiteral[1];
  bool binary = prefix == 'b' || prefix == 'B';
  if (!binary && prefix != 'x' && prefix != 'X') return TSDB_CODE_PAR_SYNTAX_ERROR;
  if (quoted && pLiteral[literalLen - 1] != '\'') return TSDB_CODE_PAR_SYNTAX_ERROR;

  uint32_t digits = literalLen - (quoted ? 3 : 2);
  if (!binary && quoted && digits % 2 != 0) return TSDB_CODE_PAR_SYNTAX_ERROR;
  uint32_t digitsPerByte = binary ? 8 : 2;
  uint32_t bitsPerDigit = binary ? 1 : 4;
  uint32_t byteLen = digits / digitsPerByte + (digits % digitsPerByte != 0);
  uint8_t* pBytes = taosMemoryCalloc(byteLen > 0 ? byteLen : 1, sizeof(*pBytes));
  if (NULL == pBytes) return terrno;

  uint32_t byteIndex = 0;
  uint32_t remaining = digits % digitsPerByte;
  if (remaining == 0) remaining = digitsPerByte;
  for (uint32_t i = 0; i < digits; ++i) {
    int32_t digit = binaryLiteralDigit(pLiteral[i + 2]);
    if (digit < 0 || (binary && digit > 1)) {
      taosMemoryFree(pBytes);
      return TSDB_CODE_PAR_SYNTAX_ERROR;
    }
    pBytes[byteIndex] = (uint8_t)((pBytes[byteIndex] << bitsPerDigit) | digit);
    if (--remaining == 0) {
      ++byteIndex;
      remaining = digitsPerByte;
    }
  }

  *ppBytes = pBytes;
  *pByteLen = byteLen;
  return TSDB_CODE_SUCCESS;
}

int32_t binaryLiteralToUInt64(const char* pLiteral, uint32_t literalLen, uint64_t* pValue) {
  if (NULL == pValue) return TSDB_CODE_INVALID_PARA;
  *pValue = 0;

  uint8_t* pBytes = NULL;
  uint32_t byteLen = 0;
  int32_t code = decodeBinaryLiteral(pLiteral, literalLen, &pBytes, &byteLen);
  if (TSDB_CODE_SUCCESS != code) return code;

  uint32_t first = 0;
  while (first < byteLen && pBytes[first] == 0) ++first;
  if (byteLen - first > sizeof(*pValue)) {
    taosMemoryFree(pBytes);
    return TSDB_CODE_TSC_VALUE_OUT_OF_RANGE;
  }
  for (uint32_t i = first; i < byteLen; ++i) {
    *pValue = (*pValue << 8) | pBytes[i];
  }
  taosMemoryFree(pBytes);
  return TSDB_CODE_SUCCESS;
}

int32_t trimString(const char* src, int32_t len, char* dst, int32_t dlen) {
  if (len <= 0 || dlen <= 0) return 0;

  char    delim = src[0];
  int32_t j = 0;
  for (uint32_t k = 1; k < len - 1; ++k) {
    if (j >= dlen) {
      dst[j - 1] = '\0';
      return j;
    }
    if (src[k] == delim && src[k + 1] == delim) {  // deal with "", ''
      dst[j] = src[k + 1];
      j++;
      k++;
      continue;
    }

    if (src[k] == '\\') {  // deal with escape character
      if (src[k + 1] == 'n') {
        dst[j] = '\n';
      } else if (src[k + 1] == 'r') {
        dst[j] = '\r';
      } else if (src[k + 1] == 't') {
        dst[j] = '\t';
      } else if (src[k + 1] == '\\') {
        dst[j] = '\\';
      } else if (src[k + 1] == '\'') {
        dst[j] = '\'';
      } else if (src[k + 1] == '"') {
        dst[j] = '"';
      } else if (src[k + 1] == 'f') {
        dst[j] = '\f';
      } else if (src[k + 1] == 'b') {
        dst[j] = '\b';
      } else if (src[k + 1] == '%' || src[k + 1] == '_' || src[k + 1] == 'x') {
        // Security fix: Check bounds before writing 2 bytes for escape sequences
        if (j + 1 >= dlen) {
          dst[j] = '\0';
          return j;
        }
        dst[j++] = src[k];
        dst[j] = src[k + 1];
      } else {
        dst[j] = src[k + 1];
      }
      j++;
      k++;
      continue;
    }

    dst[j] = src[k];
    j++;
  }
  if (j >= dlen) j = dlen - 1;
  dst[j] = '\0';
  return j;
}

static bool isValidateTag(char* input) {
  if (!input) return false;
  for (size_t i = 0; i < strlen(input); ++i) {
#ifdef WINDOWS
    if (input[i] < 0x20 || input[i] > 0x7E) return false;
#else
    if (isprint(input[i]) == 0) return false;
#endif
  }
  return true;
}

int32_t parseJsontoTagData(const char* json, SArray* pTagVals, STag** ppTag, void* pMsgBuf, void *charsetCxt) {
  int32_t   retCode = TSDB_CODE_SUCCESS;
  cJSON*    root = NULL;
  SHashObj* keyHash = NULL;
  int32_t   size = 0;
  // set json NULL data
  if (!json || strcasecmp(json, TSDB_DATA_NULL_STR_L) == 0 || strtrim((char*)json) == 0) {
    retCode = TSDB_CODE_SUCCESS;
    goto end;
  }

  // set json real data
  root = cJSON_Parse(json);
  if (root == NULL) {
    retCode = buildSyntaxErrMsg(pMsgBuf, "json parse error", json);
    goto end;
  }

  size = cJSON_GetArraySize(root);
  if (!cJSON_IsObject(root)) {
    retCode = buildSyntaxErrMsg(pMsgBuf, "json error: invalid value", json);
    goto end;
  }

  keyHash = taosHashInit(8, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), false, false);
  if (!keyHash) {
    retCode = terrno;
    goto end;
  }
  for (int32_t i = 0; i < size; i++) {
    cJSON* item = cJSON_GetArrayItem(root, i);
    if (!item) {
      uError("json inner error:%d", i);
      retCode = buildSyntaxErrMsg(pMsgBuf, "json inner error", json);
      goto end;
    }

    char* jsonKey = item->string;
    if (!isValidateTag(jsonKey)) {
      retCode = buildSyntaxErrMsg(pMsgBuf, "json key not validate", jsonKey);
      goto end;
    }
    size_t keyLen = strlen(jsonKey);
    if (keyLen > TSDB_MAX_JSON_KEY_LEN) {
      uError("json key too long error");
      retCode = buildSyntaxErrMsg(pMsgBuf, "json key too long, more than 256", jsonKey);
      goto end;
    }
    if (keyLen == 0 || taosHashGet(keyHash, jsonKey, keyLen) != NULL) {
      continue;
    }
    STagVal val = {0};
    //    TSDB_DB_FNAME_LENme, colName);
    val.pKey = jsonKey;
    retCode = taosHashPut(keyHash, jsonKey, keyLen, &keyLen,
                          CHAR_BYTES);  // add key to hash to remove dumplicate, value is useless
    if (TSDB_CODE_SUCCESS != retCode) {
      goto end;
    }

    if (item->type == cJSON_String) {  // add json value  format: type|data
      char*   jsonValue = item->valuestring;
      int32_t valLen = (int32_t)strlen(jsonValue);
      char*   tmp = taosMemoryCalloc(1, valLen * TSDB_NCHAR_SIZE);
      if (!tmp) {
        retCode = terrno;
        goto end;
      }
      val.type = TSDB_DATA_TYPE_NCHAR;
      if (valLen > 0 && !taosMbsToUcs4(jsonValue, valLen, (TdUcs4*)tmp, (int32_t)(valLen * TSDB_NCHAR_SIZE), &valLen, charsetCxt)) {
        retCode = buildSyntaxErrMsg(pMsgBuf, "charset convert json error", jsonValue);
        taosMemoryFree(tmp);
        goto end;
      }
      val.nData = valLen;
      val.pData = tmp;
    } else if (item->type == cJSON_Number) {
      if (!isfinite(item->valuedouble)) {
        uError("json value is invalidate");
        retCode = buildSyntaxErrMsg(pMsgBuf, "json value number is illegal", json);
        goto end;
      }
      val.type = TSDB_DATA_TYPE_DOUBLE;
      *((double*)&(val.i64)) = item->valuedouble;
    } else if (item->type == cJSON_True || item->type == cJSON_False) {
      val.type = TSDB_DATA_TYPE_BOOL;
      *((char*)&(val.i64)) = (char)(item->valueint);
    } else if (item->type == cJSON_NULL) {
      val.type = TSDB_DATA_TYPE_NULL;
    } else {
      retCode = buildSyntaxErrMsg(pMsgBuf, "invalidate json value", json);
      goto end;
    }
    if (NULL == taosArrayPush(pTagVals, &val)) {
      retCode = terrno;
      goto end;
    }
  }

end:
  taosHashCleanup(keyHash);
  if (retCode == TSDB_CODE_SUCCESS) {
    retCode = tTagNew(pTagVals, 1, true, ppTag);
  }
  for (int i = 0; i < taosArrayGetSize(pTagVals); ++i) {
    STagVal* p = (STagVal*)taosArrayGet(pTagVals, i);
    if (IS_VAR_DATA_TYPE(p->type)) {
      taosMemoryFreeClear(p->pData);
    }
  }
  cJSON_Delete(root);
  return retCode;
}

static bool isDatabaseFunc(SNode* pNode) {
  if (QUERY_NODE_FUNCTION != nodeType(pNode)) {
    return false;
  }

  SFunctionNode* pFunc = (SFunctionNode*)pNode;
  return FUNCTION_TYPE_DATABASE == fmGetFuncType(pFunc->functionName) && 0 == LIST_LENGTH(pFunc->pParameterList);
}

static int32_t getInsTagsTableTargetNameFromOp(int32_t acctId, const char* pCurrDb, SOperatorNode* pOper,
                                            SName* pName) {
  SColumnNode* pCol = NULL;
  SValueNode*  pVal = NULL;
  SNode*       pOther = NULL;

  if (OP_TYPE_IN == pOper->opType) {
    // `col IN ('x')` with a single literal is equivalent to `col = 'x'` for
    // target db/table extraction; longer lists stay unoptimized here
    if (QUERY_NODE_COLUMN != nodeType(pOper->pLeft) || QUERY_NODE_NODE_LIST != nodeType(pOper->pRight)) {
      return TSDB_CODE_SUCCESS;
    }
    SNodeList* pList = ((SNodeListNode*)pOper->pRight)->pNodeList;
    if (1 != LIST_LENGTH(pList)) {
      return TSDB_CODE_SUCCESS;
    }
    SNode* pItem = nodesListGetNode(pList, 0);
    if (QUERY_NODE_VALUE != nodeType(pItem)) {
      return TSDB_CODE_SUCCESS;
    }
    pCol = (SColumnNode*)pOper->pLeft;
    pVal = (SValueNode*)pItem;
  } else {
    if (OP_TYPE_EQUAL != pOper->opType) {
      return TSDB_CODE_SUCCESS;
    }

    if (QUERY_NODE_COLUMN == nodeType(pOper->pLeft)) {
      pCol = (SColumnNode*)pOper->pLeft;
      pOther = pOper->pRight;
    } else if (QUERY_NODE_VALUE == nodeType(pOper->pLeft)) {
      pVal = (SValueNode*)pOper->pLeft;
    }
    if (QUERY_NODE_COLUMN == nodeType(pOper->pRight)) {
      pCol = (SColumnNode*)pOper->pRight;
      pOther = pOper->pLeft;
    } else if (QUERY_NODE_VALUE == nodeType(pOper->pRight)) {
      pVal = (SValueNode*)pOper->pRight;
    }
  }
  if (NULL == pCol) {
    return TSDB_CODE_SUCCESS;
  }

  if (NULL == pVal) {
    if (0 == strcmp(pCol->colName, "db_name") && NULL != pCurrDb && '\0' != pCurrDb[0] && isDatabaseFunc(pOther)) {
      return tNameSetDbName(pName, acctId, pCurrDb, strlen(pCurrDb));
    }
    return TSDB_CODE_SUCCESS;
  }

  const char* valueStr = NULL;
  int32_t     valueLen = 0;
  bool        needFree = false;

  if (((0 == strcmp(pCol->colName, "db_name") || 0 == strcmp(pCol->colName, "table_name")) ||
       0 == strcmp(pCol->colName, "virtual_db_name") || 0 == strcmp(pCol->colName, "virtual_table_name")) &&
      pVal->placeholderNo != 0) {
    if (NULL == pVal->datum.p) {
      qError("getInsTagsTableTargetNameFromOp: placeholderNo=%d but datum.p is NULL, colName=%s, literal=%s",
             pVal->placeholderNo, pCol->colName, pVal->literal ? pVal->literal : "NULL");
      return TSDB_CODE_SUCCESS;
    }

    if (TSDB_DATA_TYPE_NCHAR == pVal->node.resType.type) {
      int32_t ucs4Len = varDataLen(pVal->datum.p);
      char*   tmp = taosMemoryCalloc(1, ucs4Len * TSDB_NCHAR_SIZE + 1);
      if (NULL == tmp) {
        return terrno;
      }
      int32_t output = taosUcs4ToMbs((TdUcs4*)varDataVal(pVal->datum.p), ucs4Len, tmp, pVal->charsetCxt);
      if (output < 0) {
        taosMemoryFree(tmp);
        return terrno;
      }
      valueStr = tmp;
      valueLen = output;
      needFree = true;
    } else if (IS_VAR_DATA_TYPE(pVal->node.resType.type)) {
      valueStr = varDataVal(pVal->datum.p);
      valueLen = varDataLen(pVal->datum.p);
      qDebug("getInsTagsTableTargetNameFromOp: extracted VARCHAR value, len=%d, value=%.*s", valueLen, valueLen,
             valueStr);
    } else {
      qError("getInsTagsTableTargetNameFromOp: unsupported data type %d for placeholder", pVal->node.resType.type);
      return TSDB_CODE_INVALID_PARA;
    }
  } else if (pVal->placeholderNo != 0) {
    // stmt2 ? placeholder on non-ins_tables columns (e.g. area = ?), not applicable here
    return TSDB_CODE_SUCCESS;
  } else {
    if (NULL == pVal->literal || 0 == strcmp(pVal->literal, "")) {
      return TSDB_CODE_SUCCESS;
    }
    valueStr = pVal->literal;
    valueLen = strlen(pVal->literal);
  }

  int32_t code = TSDB_CODE_SUCCESS;

  if (0 == strcmp(pCol->colName, "db_name")) {
    code = tNameSetDbName(pName, acctId, valueStr, valueLen);
  } else if (0 == strcmp(pCol->colName, "table_name")) {
    code = tNameAddTbName(pName, valueStr, valueLen);
  } else if (0 == strcmp(pCol->colName, "virtual_db_name")) {
    code = tNameSetDbName(pName, acctId, valueStr, valueLen);
  } else if (0 == strcmp(pCol->colName, "virtual_table_name")) {
    code = tNameAddTbName(pName, valueStr, valueLen);
  }

  if (needFree) {
    taosMemoryFree((char*)valueStr);
  }

  return code;
}

static int32_t getInsTagsTableTargetObjName(int32_t acctId, const char* pCurrDb, SNode* pNode, SName* pName) {
  if (QUERY_NODE_OPERATOR == nodeType(pNode)) {
    return getInsTagsTableTargetNameFromOp(acctId, pCurrDb, (SOperatorNode*)pNode, pName);
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t getInsTagsTableTargetNameFromCond(int32_t acctId, const char* pCurrDb, SLogicConditionNode* pCond,
                                              SName* pName) {
  if (LOGIC_COND_TYPE_AND != pCond->condType) {
    return TSDB_CODE_SUCCESS;
  }

  SNode* pNode = NULL;
  FOREACH(pNode, pCond->pParameterList) {
    int32_t code = getInsTagsTableTargetObjName(acctId, pCurrDb, pNode, pName);
    if (TSDB_CODE_SUCCESS != code) {
      return code;
    }
  }
  if ('\0' == pName->dbname[0]) {
    pName->type = 0;
  }
  return TSDB_CODE_SUCCESS;
}

int32_t getVnodeSysTableTargetName(int32_t acctId, const char* pCurrDb, SNode* pWhere, SName* pName) {
  if (NULL == pWhere) {
    return TSDB_CODE_SUCCESS;
  }

  if (QUERY_NODE_OPERATOR == nodeType(pWhere)) {
    int32_t code = getInsTagsTableTargetNameFromOp(acctId, pCurrDb, (SOperatorNode*)pWhere, pName);
    if (TSDB_CODE_SUCCESS == code && '\0' == pName->dbname[0]) {
      pName->type = 0;
    }
    return code;
  }

  if (QUERY_NODE_LOGIC_CONDITION == nodeType(pWhere)) {
    return getInsTagsTableTargetNameFromCond(acctId, pCurrDb, (SLogicConditionNode*)pWhere, pName);
  }

  return TSDB_CODE_SUCCESS;
}

static int32_t userAuthToString(int32_t acctId, const char* pUser, const char* pDb, const char* pTable, EPrivType type,
                                EPrivObjType objType, char* pStr) {
  return snprintf(pStr, USER_AUTH_KEY_MAX_LEN, "`%s`*%d*`%s`*`%s`*%d*%d", pUser, acctId,
                  (pDb && pDb[0] != 0) ? pDb : "", (pTable && pTable[0] != 0) ? pTable : "", type, objType);
}

static int32_t getIntegerFromAuthStr(const char* pStart, char** pNext) {
  char* p = strchr(pStart, '*');
  char  buf[10] = {0};
  if (NULL == p) {
    tstrncpy(buf, pStart, 10);
    *pNext = NULL;
  } else {
    int32_t len = (int32_t)(p - pStart); 
    tstrncpy(buf, pStart, len < sizeof(buf) ? len + 1: sizeof(buf)); 
    *pNext = ++p;
  }
  return taosStr2Int32(buf, NULL, 10);
}

static int32_t getBackQuotedStringFromAuthStr(const char* pStart, char* pStr, uint32_t dstLen, char** pNext) {
  const char* pBeginQuote = strchr(pStart, '`');
  if (!pBeginQuote) {
    qWarn("failed to get string from auth string, %s, should be quoted with `", pStart);
    return TSDB_CODE_INVALID_PARA;
  }
  const char* pEndQuote = strchr(pBeginQuote + 1, '`');
  if (!pEndQuote) {
    qWarn("failed to get string from auth string, %s, should be quoted with `", pStart);
    return TSDB_CODE_INVALID_PARA;
  }

  pStr[0] = '\0';
  TAOS_STRNCPY(pStr, pBeginQuote + 1, TMIN(dstLen, pEndQuote - pBeginQuote - 1));

  char* pSeperator = strchr(pEndQuote + 1, '*');
  if (!pSeperator) {
    *pNext = NULL;
  } else {
    *pNext = ++pSeperator;
  }
  return 0;
}

static void getStringFromAuthStr(const char* pStart, char* pStr, uint32_t dstLen, char** pNext) {
  char* p = strchr(pStart, '*');
  if (NULL == p) {
    tstrncpy(pStr, pStart, dstLen);
    *pNext = NULL;
  } else {
    TAOS_STRNCPY(pStr, pStart, p - pStart);
    *pNext = ++p;
  }
  if (*pStart == '`' && *(pStart + 1) == '`') {
    *pStr = 0;
  }
}

static int32_t stringToUserAuth(const char* pStr, int32_t len, SUserAuthInfo* pUserAuth) {
  char*   p = NULL;
  int32_t code = getBackQuotedStringFromAuthStr(pStr, pUserAuth->user, TSDB_USER_LEN, &p);
  if (code == TSDB_CODE_SUCCESS) {
    pUserAuth->tbName.acctId = getIntegerFromAuthStr(p, &p);
    code = getBackQuotedStringFromAuthStr(p, pUserAuth->tbName.dbname, TSDB_DB_NAME_LEN, &p);
  }
  if (code == TSDB_CODE_SUCCESS) {
    code = getBackQuotedStringFromAuthStr(p, pUserAuth->tbName.tname, TSDB_TABLE_NAME_LEN, &p);
  }
  if (code == TSDB_CODE_SUCCESS) {
    if (pUserAuth->tbName.tname[0]) {
      pUserAuth->tbName.type = TSDB_TABLE_NAME_T;
    } else {
      pUserAuth->tbName.type = TSDB_DB_NAME_T;
    }
    pUserAuth->privType = getIntegerFromAuthStr(p, &p);
    pUserAuth->objType = getIntegerFromAuthStr(p, &p);
  }
  return code;
}

static int32_t buildTableReq(SHashObj* pTablesHash, SArray** pTables) {
  if (NULL != pTablesHash) {
    *pTables = taosArrayInit(taosHashGetSize(pTablesHash), sizeof(SName));
    if (NULL == *pTables) {
      return terrno;
    }
    void* p = taosHashIterate(pTablesHash, NULL);
    while (NULL != p) {
      size_t len = 0;
      char*  pKey = taosHashGetKey(p, &len);
      char   fullName[TSDB_TABLE_FNAME_LEN] = {0};
      tstrncpy(fullName, pKey, sizeof(fullName) < len ? sizeof(fullName) : len + 1);
      SName   name = {0};
      int32_t code = tNameFromString(&name, fullName, T_NAME_ACCT | T_NAME_DB | T_NAME_TABLE);
      if (TSDB_CODE_SUCCESS == code) {
        if (NULL == taosArrayPush(*pTables, &name)) {
          code = terrno;
        }
      }
      if (TSDB_CODE_SUCCESS != code) {
        taosHashCancelIterate(pTablesHash, p);
        taosArrayDestroy(*pTables);
        *pTables = NULL;
        return code;
      }
      p = taosHashIterate(pTablesHash, p);
    }
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t buildDbReq(SHashObj* pDbsHash, SArray** pDbs) {
  if (NULL != pDbsHash) {
    *pDbs = taosArrayInit(taosHashGetSize(pDbsHash), TSDB_DB_FNAME_LEN);
    if (NULL == *pDbs) {
      return terrno;
    }
    void* p = taosHashIterate(pDbsHash, NULL);
    while (NULL != p) {
      size_t len = 0;
      char*  pKey = taosHashGetKey(p, &len);
      char   fullName[TSDB_DB_FNAME_LEN] = {0};
      TAOS_STRNCPY(fullName, pKey, len);
      if (NULL == taosArrayPush(*pDbs, fullName)) {
        taosHashCancelIterate(pDbsHash, p);
        taosArrayDestroy(*pDbs);
        *pDbs = NULL;
        return terrno;
      }
      p = taosHashIterate(pDbsHash, p);
    }
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t buildTableReqFromDb(SHashObj* pDbsHash, SArray** pDbs) {
  if (NULL != pDbsHash) {
    if (NULL == *pDbs) {
      *pDbs = taosArrayInit(taosHashGetSize(pDbsHash), sizeof(STablesReq));
      if (NULL == *pDbs) {
        return terrno;
      }
    }
    SParseTablesMetaReq* p = taosHashIterate(pDbsHash, NULL);
    while (NULL != p) {
      STablesReq req = {0};
      tstrncpy(req.dbFName, p->dbFName, TSDB_DB_FNAME_LEN);
      int32_t code = buildTableReq(p->pTables, &req.pTables);
      if (TSDB_CODE_SUCCESS == code) {
        if (NULL == taosArrayPush(*pDbs, &req)) {
          code = terrno;
        }
      }
      if (TSDB_CODE_SUCCESS != code) {
        taosHashCancelIterate(pDbsHash, p);
        taosArrayDestroy(*pDbs);
        *pDbs = NULL;
        return code;
      }
      p = taosHashIterate(pDbsHash, p);
    }
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t buildUserAuthReq(SHashObj* pUserAuthHash, SArray** pUserAuth) {
  if (NULL != pUserAuthHash) {
    *pUserAuth = taosArrayInit(taosHashGetSize(pUserAuthHash), sizeof(SUserAuthInfo));
    if (NULL == *pUserAuth) {
      return terrno;
    }
    void* p = taosHashIterate(pUserAuthHash, NULL);
    while (NULL != p) {
      size_t len = 0;
      char*  pKey = taosHashGetKey(p, &len);
      char   key[USER_AUTH_KEY_MAX_LEN] = {0};
      TAOS_STRNCPY(key, pKey, len);
      SUserAuthInfo userAuth = {0};
      int32_t code = stringToUserAuth(key, len, &userAuth);
      if (TSDB_CODE_SUCCESS != code) terrno = code;
      if (code != 0 || NULL == taosArrayPush(*pUserAuth, &userAuth)) {
        taosHashCancelIterate(pUserAuthHash, p);
        taosArrayDestroy(*pUserAuth);
        *pUserAuth = NULL;
        return terrno;
      }
      p = taosHashIterate(pUserAuthHash, p);
    }
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t buildUdfReq(SHashObj* pUdfHash, SArray** pUdf) {
  if (NULL != pUdfHash) {
    *pUdf = taosArrayInit(taosHashGetSize(pUdfHash), TSDB_FUNC_NAME_LEN);
    if (NULL == *pUdf) {
      return terrno;
    }
    void* p = taosHashIterate(pUdfHash, NULL);
    while (NULL != p) {
      size_t len = 0;
      char*  pFunc = taosHashGetKey(p, &len);
      char   func[TSDB_FUNC_NAME_LEN] = {0};
      TAOS_STRNCPY(func, pFunc, len);
      if (NULL == taosArrayPush(*pUdf, func)) {
        taosHashCancelIterate(pUdfHash, p);
        taosArrayDestroy(*pUdf);
        *pUdf = NULL;
        return terrno;
      }
      p = taosHashIterate(pUdfHash, p);
    }
  }
  return TSDB_CODE_SUCCESS;
}

int32_t buildCatalogReq(SParseMetaCache* pMetaCache, SCatalogReq* pCatalogReq) {
  pCatalogReq->deferMissingVtableSources = pMetaCache->deferMissingVtableSources;
  int32_t code = buildTableReqFromDb(pMetaCache->pTableMeta, &pCatalogReq->pTableMeta);
  if (TSDB_CODE_SUCCESS == code) {
    code = buildDbReq(pMetaCache->pDbVgroup, &pCatalogReq->pDbVgroup);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = buildTableReqFromDb(pMetaCache->pTableVgroup, &pCatalogReq->pTableHash);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = buildDbReq(pMetaCache->pDbCfg, &pCatalogReq->pDbCfg);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = buildDbReq(pMetaCache->pDbInfo, &pCatalogReq->pDbInfo);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = buildUserAuthReq(pMetaCache->pUserAuth, &pCatalogReq->pUser);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = buildUdfReq(pMetaCache->pUdf, &pCatalogReq->pUdf);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = buildTableReq(pMetaCache->pTableCfg, &pCatalogReq->pTableCfg);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = buildTableReqFromDb(pMetaCache->pTableMeta, &pCatalogReq->pTableTSMAs);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = buildTableReqFromDb(pMetaCache->pTSMAs, &pCatalogReq->pTSMAs);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = buildTableReqFromDb(pMetaCache->pTableName, &pCatalogReq->pTableName);
  }
#ifdef TD_ENTERPRISE
  if (TSDB_CODE_SUCCESS == code) {
    code = buildTableReqFromDb(pMetaCache->pTableMeta, &pCatalogReq->pView);
  }
#endif
  if (TSDB_CODE_SUCCESS == code) {
    code = buildTableReq(pMetaCache->pVStbRefDbs, &pCatalogReq->pVStbRefDbs);
  }
  pCatalogReq->dNodeRequired = pMetaCache->dnodeRequired;
  pCatalogReq->forceFetchViewMeta = pMetaCache->forceFetchViewMeta;
  // Federated query: export ext source check list from meta cache
  if (TSDB_CODE_SUCCESS == code && NULL != pMetaCache->pExtSources) {
    pCatalogReq->pExtSourceCheck = taosArrayInit(taosHashGetSize(pMetaCache->pExtSources),
                                                  TSDB_TABLE_NAME_LEN);
    if (NULL == pCatalogReq->pExtSourceCheck) {
      code = terrno;
    } else {
      void* pIter = taosHashIterate(pMetaCache->pExtSources, NULL);
      while (pIter && TSDB_CODE_SUCCESS == code) {
        size_t keyLen = 0;
        char*  key    = (char*)taosHashGetKey(pIter, &keyLen);
        char   nameBuf[TSDB_TABLE_NAME_LEN] = {0};
        tstrncpy(nameBuf, key, TMIN((int32_t)keyLen + 1, TSDB_TABLE_NAME_LEN));
        if (NULL == taosArrayPush(pCatalogReq->pExtSourceCheck, nameBuf)) {
          code = terrno;
        }
        pIter = taosHashIterate(pMetaCache->pExtSources, pIter);
      }
    }
  }
  // Federated query: export ext table meta requests from meta cache
  if (TSDB_CODE_SUCCESS == code && NULL != pMetaCache->pExtTableMetaReq) {
    // pExtTableMetaReq values are SExtTableMetaReq stored by value in the hash
    pCatalogReq->pExtTableMeta = taosArrayInit(taosHashGetSize(pMetaCache->pExtTableMetaReq),
                                               sizeof(SExtTableMetaReq));
    if (NULL == pCatalogReq->pExtTableMeta) {
      code = terrno;
    } else {
      SExtTableMetaReq* pReq = taosHashIterate(pMetaCache->pExtTableMetaReq, NULL);
      while (pReq && TSDB_CODE_SUCCESS == code) {
        if (NULL == taosArrayPush(pCatalogReq->pExtTableMeta, pReq)) {
          code = terrno;
        }
        pReq = taosHashIterate(pMetaCache->pExtTableMetaReq, pReq);
      }
    }
  }
  return code;
}

int32_t createSelectStmtImpl(bool isDistinct, SNodeList* pProjectionList, SNode* pTable, SNodeList* pHint,
                             SNode** ppSelect) {
  SSelectStmt* select = NULL;
  int32_t      code = nodesMakeNode(QUERY_NODE_SELECT_STMT, (SNode**)&select);
  if (NULL == select) {
    return code;
  }
  select->isDistinct = isDistinct;
  select->pProjectionList = pProjectionList;
  select->pFromTable = pTable;
  snprintf(select->stmtName, TSDB_TABLE_NAME_LEN, "%p", select);
  select->timeLineResMode = select->isDistinct ? TIME_LINE_NONE : TIME_LINE_GLOBAL;
  select->timeLineCurMode = TIME_LINE_GLOBAL;
  select->windowMode = WINDOW_MODE_NONE;
  select->onlyHasKeepOrderFunc = true;
  TAOS_SET_OBJ_ALIGNED(&select->timeRange, TSWINDOW_INITIALIZER); 
  select->pHint = pHint;
  select->lastProcessByRowFuncId = -1;
  *ppSelect = (SNode*)select;
  return code;
}

static int32_t putMetaDataToHash(const char* pKey, int32_t len, const SArray* pData, int32_t index, SHashObj** pHash) {
  if (NULL == *pHash) {
    *pHash = taosHashInit(4, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), true, HASH_NO_LOCK);
    if (NULL == *pHash) {
      return terrno;
    }
  }
  SMetaRes* pRes = taosArrayGet(pData, index);
  return taosHashPut(*pHash, pKey, len, &pRes, POINTER_BYTES);
}

int32_t getMetaDataFromHash(const char* pKey, int32_t len, SHashObj* pHash, void** pOutput) {
  SMetaRes** pRes = taosHashGet(pHash, pKey, len);
  if (NULL == pRes || NULL == *pRes) {
    parserDebug("%s key: %s get NULL from metadata cache (pRes=%p, *pRes=%p)", __func__, pKey,
                (void*)pRes, pRes ? (void*)*pRes : NULL);
    return TSDB_CODE_PAR_INTERNAL_ERROR;
  }
  parserDebug("%s key: %s found, code:%d", __func__, pKey, (*pRes)->code);
  if (TSDB_CODE_SUCCESS == (*pRes)->code) {
    *pOutput = (*pRes)->pRes;
  }
  return (*pRes)->code;
}

static int32_t putTableDataToCache(const SArray* pTableReq, const SArray* pTableData, SHashObj** pTable) {
  int32_t ntables = taosArrayGetSize(pTableReq);
  for (int32_t i = 0; i < ntables; ++i) {
    char    fullName[TSDB_TABLE_FNAME_LEN];
    int32_t code = tNameExtractFullName(taosArrayGet(pTableReq, i), fullName);
    if (TSDB_CODE_SUCCESS != code) {
      return code;
    }
    if (TSDB_CODE_SUCCESS != putMetaDataToHash(fullName, strlen(fullName), pTableData, i, pTable)) {
      return TSDB_CODE_OUT_OF_MEMORY;
    }
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t putDbDataToCache(const SArray* pDbReq, const SArray* pDbData, SHashObj** pDb) {
  int32_t nvgs = taosArrayGetSize(pDbReq);
  for (int32_t i = 0; i < nvgs; ++i) {
    char* pDbFName = taosArrayGet(pDbReq, i);
    if (TSDB_CODE_SUCCESS != putMetaDataToHash(pDbFName, strlen(pDbFName), pDbData, i, pDb)) {
      return TSDB_CODE_OUT_OF_MEMORY;
    }
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t putDbTableDataToCache(const SArray* pDbReq, const SArray* pTableData, SHashObj** pTable) {
  if (!pTableData || pTableData->size == 0) return TSDB_CODE_SUCCESS;
  int32_t ndbs = taosArrayGetSize(pDbReq);
  int32_t tableNo = 0;
  for (int32_t i = 0; i < ndbs; ++i) {
    STablesReq* pReq = taosArrayGet(pDbReq, i);
    int32_t     ntables = taosArrayGetSize(pReq->pTables);
    for (int32_t j = 0; j < ntables; ++j) {
      char    fullName[TSDB_TABLE_FNAME_LEN];
      int32_t code = tNameExtractFullName(taosArrayGet(pReq->pTables, j), fullName);
      if (TSDB_CODE_SUCCESS != code) {
        return code;
      }
      if (TSDB_CODE_SUCCESS != putMetaDataToHash(fullName, strlen(fullName), pTableData, tableNo, pTable)) {
        return TSDB_CODE_OUT_OF_MEMORY;
      }
      ++tableNo;
    }
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t putUserAuthToCache(const SArray* pUserAuthReq, const SArray* pUserAuthData, SHashObj** pUserAuth) {
  int32_t nvgs = taosArrayGetSize(pUserAuthReq);
  for (int32_t i = 0; i < nvgs; ++i) {
    SUserAuthInfo* pUser = taosArrayGet(pUserAuthReq, i);
    char           key[USER_AUTH_KEY_MAX_LEN] = {0};
    int32_t        len = userAuthToString(pUser->tbName.acctId, pUser->user, pUser->tbName.dbname, pUser->tbName.tname,
                                          pUser->privType, pUser->objType, key);
    if (TSDB_CODE_SUCCESS != putMetaDataToHash(key, len, pUserAuthData, i, pUserAuth)) {
      return TSDB_CODE_OUT_OF_MEMORY;
    }
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t putUdfToCache(const SArray* pUdfReq, const SArray* pUdfData, SHashObj** pUdf) {
  int32_t num = taosArrayGetSize(pUdfReq);
  for (int32_t i = 0; i < num; ++i) {
    char* pFunc = taosArrayGet(pUdfReq, i);
    if (TSDB_CODE_SUCCESS != putMetaDataToHash(pFunc, strlen(pFunc), pUdfData, i, pUdf)) {
      return TSDB_CODE_OUT_OF_MEMORY;
    }
  }
  return TSDB_CODE_SUCCESS;
}

// Forward declaration (defined below with the other ext-source helpers)
static int32_t buildExtTableMetaKey(const char* sourceName,
                                    const char* mid0, const char* mid1,
                                    const char* tableName, char* buf, int32_t bufLen);

int32_t putMetaDataToCache(const SCatalogReq* pCatalogReq, SMetaData* pMetaData, SParseMetaCache* pMetaCache) {
  int32_t code = putDbTableDataToCache(pCatalogReq->pTableMeta, pMetaData->pTableMeta, &pMetaCache->pTableMeta);
  if (TSDB_CODE_SUCCESS == code) {
    code = putDbDataToCache(pCatalogReq->pDbVgroup, pMetaData->pDbVgroup, &pMetaCache->pDbVgroup);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = putDbTableDataToCache(pCatalogReq->pTableHash, pMetaData->pTableHash, &pMetaCache->pTableVgroup);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = putDbDataToCache(pCatalogReq->pDbCfg, pMetaData->pDbCfg, &pMetaCache->pDbCfg);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = putDbDataToCache(pCatalogReq->pDbInfo, pMetaData->pDbInfo, &pMetaCache->pDbInfo);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = putUserAuthToCache(pCatalogReq->pUser, pMetaData->pUser, &pMetaCache->pUserAuth);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = putUdfToCache(pCatalogReq->pUdf, pMetaData->pUdfList, &pMetaCache->pUdf);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = putTableDataToCache(pCatalogReq->pTableCfg, pMetaData->pTableCfg, &pMetaCache->pTableCfg);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = putDbTableDataToCache(pCatalogReq->pTableTSMAs, pMetaData->pTableTsmas, &pMetaCache->pTableTSMAs);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = putDbTableDataToCache(pCatalogReq->pTSMAs, pMetaData->pTsmas, &pMetaCache->pTSMAs);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = putDbTableDataToCache(pCatalogReq->pTableName, pMetaData->pTableMeta, &pMetaCache->pTableName);
  }
#ifdef TD_ENTERPRISE
  if (TSDB_CODE_SUCCESS == code) {
    code = putDbTableDataToCache(pCatalogReq->pView, pMetaData->pView, &pMetaCache->pViews);
  }
#endif
  if (TSDB_CODE_SUCCESS == code) {
    code = putTableDataToCache(pCatalogReq->pVStbRefDbs, pMetaData->pVStbRefDbs, &pMetaCache->pVStbRefDbs);
  }

  pMetaCache->pDnodes = pMetaData->pDnodeList;

  // Federated query: import ext source info from SMetaData into pMetaCache->pExtSources
  if (TSDB_CODE_SUCCESS == code && NULL != pCatalogReq->pExtSourceCheck &&
      NULL != pMetaData->pExtSourceInfo) {
    int32_t nSrc = (int32_t)taosArrayGetSize(pCatalogReq->pExtSourceCheck);
    if (nSrc > 0 && NULL == pMetaCache->pExtSources) {
      pMetaCache->pExtSources = taosHashInit(nSrc, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY),
                                             true, HASH_NO_LOCK);
      if (NULL == pMetaCache->pExtSources) code = terrno;
    }
    for (int32_t i = 0; i < nSrc && TSDB_CODE_SUCCESS == code; ++i) {
      char* sourceName = (char*)taosArrayGet(pCatalogReq->pExtSourceCheck, i);
      if (!sourceName) continue;
      code = putMetaDataToHash(sourceName, strlen(sourceName),
                               pMetaData->pExtSourceInfo, i, &pMetaCache->pExtSources);
    }
  }

  // Federated query: import ext table meta from SMetaData into pMetaCache->pExtTableMeta
  if (TSDB_CODE_SUCCESS == code && NULL != pCatalogReq->pExtTableMeta &&
      NULL != pMetaData->pExtTableMetaRsp) {
    int32_t nTbl = (int32_t)taosArrayGetSize(pCatalogReq->pExtTableMeta);
    int32_t nRsp = (int32_t)taosArrayGetSize(pMetaData->pExtTableMetaRsp);
    parserDebug("putMetaDataToCache: storing ext table meta, nTbl=%d nRsp=%d", nTbl, nRsp);
    if (nTbl > 0 && NULL == pMetaCache->pExtTableMeta) {
      pMetaCache->pExtTableMeta = taosHashInit(nTbl, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY),
                                               true, HASH_NO_LOCK);
      if (NULL == pMetaCache->pExtTableMeta) code = terrno;
    }
    for (int32_t i = 0; i < nTbl && TSDB_CODE_SUCCESS == code; ++i) {
      SExtTableMetaReq* pReq = (SExtTableMetaReq*)taosArrayGet(pCatalogReq->pExtTableMeta, i);
      if (!pReq) continue;
      char    key[TSDB_TABLE_NAME_LEN * 2 + TSDB_DB_NAME_LEN * 2 + 16];
      int32_t keyLen = buildExtTableMetaKey(pReq->sourceName,
                                             pReq->rawMidSegs[0], pReq->rawMidSegs[1],
                                             pReq->tableName, key, (int32_t)sizeof(key));
      SMetaRes* pMetaRsp = (i < nRsp) ? (SMetaRes*)taosArrayGet(pMetaData->pExtTableMetaRsp, i) : NULL;
      parserDebug("putMetaDataToCache: [%d] key='%s' rspCode=%d rsp=%p", i, key,
                  pMetaRsp ? pMetaRsp->code : -9999, (void*)pMetaRsp);
      code = putMetaDataToHash(key, keyLen, pMetaData->pExtTableMetaRsp, i,
                               &pMetaCache->pExtTableMeta);
    }
  } else {
    parserDebug("putMetaDataToCache: SKIPPING ext table meta: code=%d pExtTableMeta=%p pExtTableMetaRsp=%p",
                code, (void*)(pCatalogReq ? pCatalogReq->pExtTableMeta : NULL),
                (void*)(pMetaData ? pMetaData->pExtTableMetaRsp : NULL));
  }

  return code;
}

static int32_t reserveTableReqInCacheImpl(const char* pTbFName, int32_t len, SHashObj** pTables) {
  if (NULL == *pTables) {
    *pTables = taosHashInit(4, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), true, HASH_NO_LOCK);
    if (NULL == *pTables) {
      return terrno;
    }
  }
  return taosHashPut(*pTables, pTbFName, len, &nullPointer, POINTER_BYTES);
}

static int32_t reserveTableReqInCache(int32_t acctId, const char* pDb, const char* pTable, SHashObj** pTables) {
  char    fullName[TSDB_TABLE_FNAME_LEN];
  int32_t len = snprintf(fullName, sizeof(fullName), "%d.%s.%s", acctId, pDb, pTable);
  if (len < 0 || len >= (int32_t)sizeof(fullName)) {
    // The key holds both names; report the database when its part alone overflows
    // so an overlong database name is not reported as an overlong table name.
    char    dbFName[TSDB_DB_FNAME_LEN];
    int32_t dbLen = snprintf(dbFName, sizeof(dbFName), "%d.%s", acctId, pDb);
    if (dbLen < 0 || dbLen >= (int32_t)sizeof(dbFName)) {
      return TSDB_CODE_TSC_INVALID_DB_LENGTH;
    }
    return TSDB_CODE_TSC_INVALID_TABLE_ID_LENGTH;
  }
  return reserveTableReqInCacheImpl(fullName, len, pTables);
}

static int32_t reserveTableReqInDbCacheImpl(int32_t acctId, const char* pDb, const char* pTable, SHashObj* pDbs) {
  SParseTablesMetaReq req = {0};
  int32_t             len = snprintf(req.dbFName, sizeof(req.dbFName), "%d.%s", acctId, pDb);
  if (len < 0 || len >= (int32_t)sizeof(req.dbFName)) {
    return TSDB_CODE_TSC_INVALID_DB_LENGTH;
  }
  int32_t             code = reserveTableReqInCache(acctId, pDb, pTable, &req.pTables);
  if (TSDB_CODE_SUCCESS == code) {
    code = taosHashPut(pDbs, req.dbFName, len, &req, sizeof(SParseTablesMetaReq));
  }
  return code;
}

static int32_t reserveTableReqInDbCache(int32_t acctId, const char* pDb, const char* pTable, SHashObj** pDbs) {
  if (NULL == *pDbs) {
    *pDbs = taosHashInit(4, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), true, HASH_NO_LOCK);
    if (NULL == *pDbs) {
      return terrno;
    }
  }
  char                 fullName[TSDB_DB_FNAME_LEN];
  int32_t              len = snprintf(fullName, sizeof(fullName), "%d.%s", acctId, pDb);
  if (len < 0 || len >= (int32_t)sizeof(fullName)) {
    return TSDB_CODE_TSC_INVALID_DB_LENGTH;
  }
  SParseTablesMetaReq* pReq = taosHashGet(*pDbs, fullName, len);
  if (NULL == pReq) {
    return reserveTableReqInDbCacheImpl(acctId, pDb, pTable, *pDbs);
  }
  return reserveTableReqInCache(acctId, pDb, pTable, &pReq->pTables);
}

int32_t reserveTableMetaInCache(int32_t acctId, const char* pDb, const char* pTable, SParseMetaCache* pMetaCache) {
  return reserveTableReqInDbCache(acctId, pDb, pTable, &pMetaCache->pTableMeta);
}

int32_t reserveTableMetaInCacheExt(const SName* pName, SParseMetaCache* pMetaCache) {
  return reserveTableReqInDbCache(pName->acctId, pName->dbname, pName->tname, &pMetaCache->pTableMeta);
}

int32_t reserveTableUidInCache(int32_t acctId, const char* pDb, const char* pTable, SParseMetaCache* pMetaCache) {
  return reserveTableReqInDbCache(acctId, pDb, pTable, &pMetaCache->pTableName);
}

int32_t getTableMetaFromCache(SParseMetaCache* pMetaCache, const SName* pName, STableMeta** pMeta) {
  char    fullName[TSDB_TABLE_FNAME_LEN];
  int32_t code = tNameExtractFullName(pName, fullName);
  if (TSDB_CODE_SUCCESS != code) {
    return code;
  }
  STableMeta* pTableMeta = NULL;
  code = getMetaDataFromHash(fullName, strlen(fullName), pMetaCache->pTableMeta, (void**)&pTableMeta);
  if (TSDB_CODE_SUCCESS == code) {
    *pMeta = tableMetaDup(pTableMeta);
    if (NULL == *pMeta) {
      code = TSDB_CODE_OUT_OF_MEMORY;
    }
  }
  return code;
}

int32_t getTableNameFromCache(SParseMetaCache* pMetaCache, const SName* pName, char* pTbName) {
  char    fullName[TSDB_TABLE_FNAME_LEN];
  int32_t code = tNameExtractFullName(pName, fullName);
  if (TSDB_CODE_SUCCESS != code) {
    return code;
  }
  const STableMeta* pMeta = NULL;
  code = getMetaDataFromHash(fullName, strlen(fullName), pMetaCache->pTableName, (void**)&pMeta);
  if (TSDB_CODE_SUCCESS == code) {
    if (!pMeta) code = TSDB_CODE_PAR_INTERNAL_ERROR;
    const char* pTableName = (const char*)pMeta + TABLE_META_FULL_SIZE(pMeta);
    tstrncpy(pTbName, pTableName, TSDB_TABLE_NAME_LEN);
  }

  return code;
}

int32_t buildTableMetaFromViewMeta(STableMeta** pMeta, SViewMeta* pViewMeta) {
  if (NULL == pMeta || NULL == pViewMeta) {
    return TSDB_CODE_PAR_TABLE_NOT_EXIST;
  }

  *pMeta = taosMemoryCalloc(1, sizeof(STableMeta) + pViewMeta->numOfCols * sizeof(SSchema));
  if (NULL == *pMeta) {
    return terrno;
  }
  (*pMeta)->uid = pViewMeta->viewId;
  (*pMeta)->ownerId = pViewMeta->ownerId;
  (*pMeta)->vgId = MNODE_HANDLE;
  (*pMeta)->tableType = TSDB_VIEW_TABLE;
  (*pMeta)->sversion = pViewMeta->version;
  (*pMeta)->tversion = pViewMeta->version;
  (*pMeta)->rversion = pViewMeta->version;
  (*pMeta)->tableInfo.precision = pViewMeta->precision;
  (*pMeta)->tableInfo.numOfColumns = pViewMeta->numOfCols;
  memcpy((*pMeta)->schema, pViewMeta->pSchema, sizeof(SSchema) * pViewMeta->numOfCols);

  for (int32_t i = 0; i < pViewMeta->numOfCols; ++i) {
    (*pMeta)->tableInfo.rowSize += (*pMeta)->schema[i].bytes;
  }
  return TSDB_CODE_SUCCESS;
}

int32_t getViewMetaFromCache(SParseMetaCache* pMetaCache, const SName* pName, STableMeta** pMeta) {
  char    fullName[TSDB_TABLE_FNAME_LEN];
  int32_t code = tNameExtractFullName(pName, fullName);
  if (TSDB_CODE_SUCCESS != code) {
    return code;
  }
  SViewMeta* pViewMeta = NULL;
  code = getMetaDataFromHash(fullName, strlen(fullName), pMetaCache->pViews, (void**)&pViewMeta);
  if (TSDB_CODE_SUCCESS == code) {
    // Async metadata collection may leave a reserved-yet-empty slot for a
    // non-view name. Treat it as "view not found" instead of dereferencing
    // a NULL view meta during auth/semantic fallback.
    if (NULL == pViewMeta) {
      return TSDB_CODE_PAR_TABLE_NOT_EXIST;
    }
    code = buildTableMetaFromViewMeta(pMeta, pViewMeta);
  }
  return code;
}

// -----------------------------------------------------------------------------
// Federated query  -  ext source metadata cache helpers
// -----------------------------------------------------------------------------

// Build the composite key used for pExtTableMeta hash.
// Format:  "sourceName\x01<numMidSegs>\x01mid0\x01mid1\x01tableName"
// numMidSegs is derived from mid0/mid1: 2 if both non-empty, 1 if only mid0, 0 otherwise.
static int32_t buildExtTableMetaKey(const char* sourceName,
                                    const char* mid0, const char* mid1,
                                    const char* tableName, char* buf, int32_t bufLen) {
  int8_t numMidSegs = (mid1 && mid1[0]) ? 2 : ((mid0 && mid0[0]) ? 1 : 0);
  return snprintf(buf, bufLen, "%s\x01%d\x01%s\x01%s\x01%s",
                  sourceName  ? sourceName  : "",
                  (int)numMidSegs,
                  mid0        ? mid0        : "",
                  mid1        ? mid1        : "",
                  tableName   ? tableName   : "");
}

int32_t reserveExtSourceInCache(const char* sourceName, SParseMetaCache* pMetaCache) {
  if (NULL == pMetaCache->pExtSources) {
    pMetaCache->pExtSources = taosHashInit(4, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY),
                                           true, HASH_NO_LOCK);
    if (NULL == pMetaCache->pExtSources) return terrno;
  }
  // Null-pointer placeholder; will be replaced by putMetaDataToCache in response phase
  return taosHashPut(pMetaCache->pExtSources, sourceName, strlen(sourceName), &nullPointer, POINTER_BYTES);
}

int32_t reserveExtTableMetaInCache(const char* sourceName,
                                   const char* mid0, const char* mid1,
                                   const char* tableName, SParseMetaCache* pMetaCache) {
  if (NULL == pMetaCache->pExtTableMetaReq) {
    pMetaCache->pExtTableMetaReq = taosHashInit(4, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY),
                                                true, HASH_NO_LOCK);
    if (NULL == pMetaCache->pExtTableMetaReq) return terrno;
  }
  // Store SExtTableMetaReq by value so buildCatalogReq can iterate and export it.
  SExtTableMetaReq req = {0};
  tstrncpy(req.sourceName, sourceName ? sourceName : "", TSDB_EXT_SOURCE_NAME_LEN);
  if (mid0) tstrncpy(req.rawMidSegs[0], mid0, TSDB_DB_NAME_LEN);
  if (mid1) tstrncpy(req.rawMidSegs[1], mid1, TSDB_DB_NAME_LEN);
  tstrncpy(req.tableName, tableName ? tableName : "", TSDB_TABLE_NAME_LEN);
  char    key[TSDB_TABLE_NAME_LEN * 2 + TSDB_DB_NAME_LEN * 2 + 16];
  int32_t keyLen = buildExtTableMetaKey(sourceName, mid0, mid1, tableName,
                                        key, (int32_t)sizeof(key));
  return taosHashPut(pMetaCache->pExtTableMetaReq, key, keyLen, &req, sizeof(SExtTableMetaReq));
}

int32_t getExtTableMetaFromCache(SParseMetaCache* pMetaCache, const char* sourceName,
                                  const char* mid0, const char* mid1,
                                  const char* tableName, SExtTableMeta** ppMeta,
                                  const char** ppErrMsg) {
  *ppMeta = NULL;
  if (NULL != ppErrMsg) {
    *ppErrMsg = NULL;
  }
  if (NULL == pMetaCache) {
    return TSDB_CODE_EXT_TABLE_NOT_EXIST;
  }
  if (NULL == pMetaCache->pExtTableMeta) {
    parserDebug("getExtTableMetaFromCache: pExtTableMeta hash is NULL, src='%s' tbl='%s'",
                sourceName, tableName);
    return TSDB_CODE_EXT_TABLE_NOT_EXIST;
  }
  char    key[TSDB_TABLE_NAME_LEN * 2 + TSDB_DB_NAME_LEN * 2 + 16];
  int32_t keyLen = buildExtTableMetaKey(sourceName, mid0, mid1, tableName,
                                        key, (int32_t)sizeof(key));
  parserDebug("getExtTableMetaFromCache: looking up key='%s' (hashSize=%d)", key,
              taosHashGetSize(pMetaCache->pExtTableMeta));
  SMetaRes** ppCachedRes = taosHashGet(pMetaCache->pExtTableMeta, key, keyLen);
  if (NULL == ppCachedRes || NULL == *ppCachedRes) {
    parserDebug("getExtTableMetaFromCache: key not found, src='%s' tbl='%s'", sourceName, tableName);
    return TSDB_CODE_PAR_INTERNAL_ERROR;
  }

  SMetaRes* pCachedRes = *ppCachedRes;
  int32_t   code = pCachedRes->code;
  if (TSDB_CODE_SUCCESS == code && NULL != pCachedRes->pRes) {
    *ppMeta = extConnectorCloneTableSchema((SExtTableMeta*)pCachedRes->pRes);
    if (NULL == *ppMeta) {
      code = terrno ? terrno : TSDB_CODE_OUT_OF_MEMORY;
    }
  } else if (TSDB_CODE_SUCCESS != code && NULL != ppErrMsg && NULL != pCachedRes->errMsg) {
    // Remote-side detail captured by catalog Phase B; the caller records it so
    // parFlushExtErrMsg() can append it to the client-visible error text.
    *ppErrMsg = pCachedRes->errMsg;
  }
  parserDebug("getExtTableMetaFromCache: result code=%d ppMeta=%p errMsg=%s", code, (void*)*ppMeta,
              (NULL != ppErrMsg && NULL != *ppErrMsg) ? *ppErrMsg : "(none)");
  return code;
}

static int32_t reserveDbReqInCache(int32_t acctId, const char* pDb, SHashObj** pDbs) {
  if (NULL == *pDbs) {
    *pDbs = taosHashInit(4, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), true, HASH_NO_LOCK);
    if (NULL == *pDbs) {
      return terrno;
    }
  }
  char    fullName[TSDB_DB_FNAME_LEN];
  int32_t len = snprintf(fullName, sizeof(fullName), "%d.%s", acctId, pDb);
  if (len < 0 || len >= (int32_t)sizeof(fullName)) {
    return TSDB_CODE_TSC_INVALID_DB_LENGTH;
  }
  return taosHashPut(*pDbs, fullName, len, &nullPointer, POINTER_BYTES);
}

int32_t reserveDbVgInfoInCache(int32_t acctId, const char* pDb, SParseMetaCache* pMetaCache) {
  return reserveDbReqInCache(acctId, pDb, &pMetaCache->pDbVgroup);
}

int32_t getDbVgInfoFromCache(SParseMetaCache* pMetaCache, const char* pDbFName, SArray** pVgInfo) {
  SArray* pVgList = NULL;
  int32_t code = getMetaDataFromHash(pDbFName, strlen(pDbFName), pMetaCache->pDbVgroup, (void**)&pVgList);
  // pVgList is null, which is a legal value, indicating that the user DB has not been created
  if (TSDB_CODE_SUCCESS == code && NULL != pVgList) {
    *pVgInfo = taosArrayDup(pVgList, NULL);
    if (NULL == *pVgInfo) {
      code = terrno;
    }
  }
  return code;
}

int32_t reserveTableVgroupInCache(int32_t acctId, const char* pDb, const char* pTable, SParseMetaCache* pMetaCache) {
  return reserveTableReqInDbCache(acctId, pDb, pTable, &pMetaCache->pTableVgroup);
}

int32_t reserveTableVgroupInCacheExt(const SName* pName, SParseMetaCache* pMetaCache) {
  return reserveTableReqInDbCache(pName->acctId, pName->dbname, pName->tname, &pMetaCache->pTableVgroup);
}

int32_t getTableVgroupFromCache(SParseMetaCache* pMetaCache, const SName* pName, SVgroupInfo* pVgroup) {
  char    fullName[TSDB_TABLE_FNAME_LEN];
  int32_t code = tNameExtractFullName(pName, fullName);
  if (TSDB_CODE_SUCCESS != code) {
    return code;
  }
  SVgroupInfo* pVg = NULL;
  code = getMetaDataFromHash(fullName, strlen(fullName), pMetaCache->pTableVgroup, (void**)&pVg);
  if (TSDB_CODE_SUCCESS == code) {
    memcpy(pVgroup, pVg, sizeof(SVgroupInfo));
  }
  return code;
}

int32_t getDbTableVgroupFromCache(SParseMetaCache* pMetaCache, const SName* pName, SVgroupInfo* pVgroup) {
  char    fullName[TSDB_TABLE_FNAME_LEN];
  int32_t code = TSDB_CODE_SUCCESS;

  PAR_ERR_JRET(tNameExtractFullName(pName, fullName));

  const char* pDb = strstr(fullName, ".");
  if (pDb == NULL) {
    parserError("%s failed, invalid full name:%s", __func__, fullName);
    return TSDB_CODE_PAR_INTERNAL_ERROR;
  }
  pDb = strstr(pDb + 1, ".");
  if (pDb == NULL) {
    parserError("%s failed, invalid full name:%s", __func__, fullName);
    return TSDB_CODE_PAR_INTERNAL_ERROR;
  }

  int32_t     fullDbLen = pDb - fullName;
  int32_t     fullTbLen = strlen(fullName);
  SArray*     pVgArray = NULL;
  SDbCfgInfo* pDbCfg = NULL;

  PAR_ERR_JRET(getMetaDataFromHash(fullName, fullDbLen, pMetaCache->pDbVgroup, (void**)&pVgArray));
  PAR_ERR_JRET(getMetaDataFromHash(fullName, fullDbLen, pMetaCache->pDbCfg, (void**)&pDbCfg));

  uint32_t hashValue =
      taosGetTbHashVal(fullName, fullTbLen, pDbCfg->hashMethod, pDbCfg->hashPrefix, pDbCfg->hashSuffix);
  SVgroupInfo* pVg = taosArraySearch(pVgArray, &hashValue, ctgHashValueComp, TD_EQ);
  if (pVg) {
    memcpy(pVgroup, pVg, sizeof(SVgroupInfo));
  } else {
    parserError("%s failed, cannot find vgroup for table:%s", __func__, fullName);
    PAR_ERR_JRET(TSDB_CODE_PAR_INTERNAL_ERROR);
  }

  return code;
_return:
  parserError("%s failed, code:%d", __func__, code);
  return code;
}

int32_t reserveDbVgVersionInCache(int32_t acctId, const char* pDb, SParseMetaCache* pMetaCache) {
  return reserveDbReqInCache(acctId, pDb, &pMetaCache->pDbInfo);
}

int32_t getDbVgVersionFromCache(SParseMetaCache* pMetaCache, const char* pDbFName, int32_t* pVersion, int64_t* pDbId,
                                int32_t* pTableNum, int64_t* pStateTs) {
  SDbInfo* pDbInfo = NULL;
  int32_t  code = getMetaDataFromHash(pDbFName, strlen(pDbFName), pMetaCache->pDbInfo, (void**)&pDbInfo);
  if (TSDB_CODE_SUCCESS == code) {
    *pVersion = pDbInfo->vgVer;
    taosSetInt64Aligned(pDbId, pDbInfo->dbId);
    *pTableNum = pDbInfo->tbNum;
    taosSetInt64Aligned(pStateTs, pDbInfo->stateTs);
  }
  return code;
}

int32_t reserveDbCfgInCache(int32_t acctId, const char* pDb, SParseMetaCache* pMetaCache) {
  return reserveDbReqInCache(acctId, pDb, &pMetaCache->pDbCfg);
}

int32_t getDbCfgFromCache(SParseMetaCache* pMetaCache, const char* pDbFName, SDbCfgInfo* pInfo) {
  SDbCfgInfo* pDbCfg = NULL;
  int32_t     code = getMetaDataFromHash(pDbFName, strlen(pDbFName), pMetaCache->pDbCfg, (void**)&pDbCfg);
  if (TSDB_CODE_SUCCESS == code) {
    memcpy(pInfo, pDbCfg, sizeof(SDbCfgInfo));
  }
  return code;
}

static int32_t reserveUserAuthInCacheImpl(const char* pKey, int32_t len, SParseMetaCache* pMetaCache) {
  if (NULL == pMetaCache->pUserAuth) {
    pMetaCache->pUserAuth = taosHashInit(4, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), true, HASH_NO_LOCK);
    if (NULL == pMetaCache->pUserAuth) {
      return terrno;
    }
  }
  return taosHashPut(pMetaCache->pUserAuth, pKey, len, &nullPointer, POINTER_BYTES);
}

int32_t reserveUserAuthInCache(int32_t acctId, const char* pUser, const char* pDb, const char* pTable, EPrivType privType, EPrivObjType objType,
                               SParseMetaCache* pMetaCache) {
  char    key[USER_AUTH_KEY_MAX_LEN] = {0};
  int32_t len = userAuthToString(acctId, pUser, pDb, pTable, privType, objType, key);
  return reserveUserAuthInCacheImpl(key, len, pMetaCache);
}

int32_t reserveViewUserAuthInCache(int32_t acctId, const char* pUser, const char* pDb, const char* pTable,
                                   EPrivType privType, EPrivObjType objType, SParseMetaCache* pMetaCache) {
  char    key[USER_AUTH_KEY_MAX_LEN] = {0};
  int32_t len = userAuthToString(acctId, pUser, pDb, pTable, privType, objType, key);
  return reserveUserAuthInCacheImpl(key, len, pMetaCache);
}

int32_t getUserAuthFromCache(SParseMetaCache* pMetaCache, SUserAuthInfo* pAuthReq, SUserAuthRes* pAuthRes) {
  char          key[USER_AUTH_KEY_MAX_LEN] = {0};
  int32_t       len = userAuthToString(pAuthReq->tbName.acctId, pAuthReq->user, pAuthReq->tbName.dbname,
                                       pAuthReq->tbName.tname, pAuthReq->privType, pAuthReq->objType, key);
  SUserAuthRes* pAuth = NULL;
  int32_t       code = getMetaDataFromHash(key, len, pMetaCache->pUserAuth, (void**)&pAuth);
  if (TSDB_CODE_SUCCESS == code) {
    memcpy(pAuthRes, pAuth, sizeof(SUserAuthRes));
  }
  return code;
}

int32_t reserveUdfInCache(const char* pFunc, SParseMetaCache* pMetaCache) {
  if (NULL == pMetaCache->pUdf) {
    pMetaCache->pUdf = taosHashInit(4, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), true, HASH_NO_LOCK);
    if (NULL == pMetaCache->pUdf) {
      return terrno;
    }
  }
  return taosHashPut(pMetaCache->pUdf, pFunc, strlen(pFunc), &nullPointer, POINTER_BYTES);
}

int32_t getUdfInfoFromCache(SParseMetaCache* pMetaCache, const char* pFunc, SFuncInfo* pInfo) {
  SFuncInfo* pFuncInfo = NULL;
  int32_t    code = getMetaDataFromHash(pFunc, strlen(pFunc), pMetaCache->pUdf, (void**)&pFuncInfo);
  if (TSDB_CODE_SUCCESS == code) {
    memcpy(pInfo, pFuncInfo, sizeof(SFuncInfo));
  }
  return code;
}

int32_t reserveTableCfgInCache(int32_t acctId, const char* pDb, const char* pTable, SParseMetaCache* pMetaCache) {
  return reserveTableReqInCache(acctId, pDb, pTable, &pMetaCache->pTableCfg);
}

int32_t reserveTableTSMAInfoInCache(int32_t acctId, const char* pDb, const char* pTable, SParseMetaCache* pMetaCache) {
  return reserveTableReqInCache(acctId, pDb, pTable, &pMetaCache->pTableTSMAs);
}

int32_t reserveTSMAInfoInCache(int32_t acctId, const char* pDb, const char* pTsmaName, SParseMetaCache* pMetaCache) {
  return reserveTableReqInDbCache(acctId, pDb, pTsmaName, &pMetaCache->pTSMAs);
}

int32_t reserveVStbRefDbsInCache(int32_t acctId, const char* pDb, const char* pTable, SParseMetaCache* pMetaCache) {
  return reserveTableReqInCache(acctId, pDb, pTable, &pMetaCache->pVStbRefDbs);
}

int32_t getTableTsmasFromCache(SParseMetaCache* pMetaCache, const SName* pTbName, SArray** pTsmas) {
  char    tbFName[TSDB_TABLE_FNAME_LEN];
  int32_t code = tNameExtractFullName(pTbName, tbFName);
  if (TSDB_CODE_SUCCESS != code) {
    return code;
  }
  STableTSMAInfoRsp* pTsmasRsp = NULL;
  code = getMetaDataFromHash(tbFName, strlen(tbFName), pMetaCache->pTableTSMAs, (void**)&pTsmasRsp);
  if (TSDB_CODE_SUCCESS == code && pTsmasRsp) {
    *pTsmas = pTsmasRsp->pTsmas;
  }
  return TSDB_CODE_SUCCESS;
}

int32_t getTsmaFromCache(SParseMetaCache* pMetaCache, const SName* pTsmaName, STableTSMAInfo** pTsma) {
  char    tsmaFName[TSDB_TABLE_FNAME_LEN];
  int32_t code = TSDB_CODE_SUCCESS;

  PAR_ERR_JRET(tNameExtractFullName(pTsmaName, tsmaFName));

  STableTSMAInfoRsp* pTsmaRsp = NULL;
  code = getMetaDataFromHash(tsmaFName, strlen(tsmaFName), pMetaCache->pTSMAs, (void**)&pTsmaRsp);
  if (TSDB_CODE_SUCCESS == code) {
    if (!pTsmaRsp || pTsmaRsp->pTsmas->size != 1) {
      parserError("%s failed at line: %d, invalid TSMA info", __func__, __LINE__);
      PAR_ERR_JRET(TSDB_CODE_PAR_INTERNAL_ERROR);
    }
    *pTsma = taosArrayGetP(pTsmaRsp->pTsmas, 0);
  } else if (code == TSDB_CODE_PAR_INTERNAL_ERROR) {
    PAR_ERR_JRET(TSDB_CODE_MND_SMA_NOT_EXIST);
  }
  return code;

_return:
  parserError("%s failed, code:%d", __func__, code);
  return code;
}

STableCfg* tableCfgDup(STableCfg* pCfg) {
  int32_t    code = TSDB_CODE_SUCCESS;
  STableCfg* pNew = taosMemoryMalloc(sizeof(*pNew));
  if (!pNew) {
    return NULL;
  }
  memcpy(pNew, pCfg, sizeof(*pNew));
  pNew->pComment = NULL;
  pNew->pFuncs = NULL;
  pNew->pTags = NULL;
  pNew->pSchemas = NULL;
  pNew->pSchemaExt = NULL;
  pNew->pColRefs = NULL;
  pNew->pTagRefs = NULL;
  if (NULL != pCfg->pComment) {
    pNew->pComment = taosMemoryCalloc(pNew->commentLen + 1, 1);
    if (!pNew->pComment) PAR_ERR_JRET(terrno);
    memcpy(pNew->pComment, pCfg->pComment, pNew->commentLen);
  }
  if (NULL != pCfg->pFuncs) {
    pNew->pFuncs = taosArrayDup(pCfg->pFuncs, NULL);
    if (!pNew->pFuncs) PAR_ERR_JRET(terrno);
  }
  if (NULL != pCfg->pTags) {
    pNew->pTags = taosMemoryCalloc(pCfg->tagsLen + 1, 1);
    if (!pNew->pTags) PAR_ERR_JRET(terrno);
    memcpy(pNew->pTags, pCfg->pTags, pNew->tagsLen);
  }

  int32_t schemaSize = (pCfg->numOfColumns + pCfg->numOfTags) * sizeof(SSchema);

  SSchema* pSchema = taosMemoryMalloc(schemaSize);
  if (!pSchema) PAR_ERR_JRET(terrno);
  memcpy(pSchema, pCfg->pSchemas, schemaSize);
  pNew->pSchemas = pSchema;

  SSchemaExt* pSchemaExt = NULL;
  if (withExtSchema(pCfg->tableType) && pCfg->pSchemaExt) {
    int32_t schemaExtSize = pCfg->numOfColumns * sizeof(SSchemaExt);
    pSchemaExt = taosMemoryMalloc(schemaExtSize);
    if (!pSchemaExt) PAR_ERR_JRET(terrno);
    memcpy(pSchemaExt, pCfg->pSchemaExt, schemaExtSize);
  }

  pNew->pSchemaExt = pSchemaExt;

  SColRef *pColRef = NULL;
  if (hasColRef(pCfg->tableType) && pCfg->pColRefs) {
    int32_t colRefSize = pCfg->numOfColumns * sizeof(SColRef);
    pColRef = taosMemoryMalloc(colRefSize);
    if (!pColRef) PAR_ERR_JRET(terrno);
    pNew->pColRefs = pColRef;
    memcpy(pColRef, pCfg->pColRefs, colRefSize);
    PAR_ERR_JRET(queryCloneColRefTagConds(pCfg->pColRefs, pCfg->numOfColumns, pColRef));
  }

  pNew->pColRefs = pColRef;

  SColRef *pTagRef = NULL;
  if (hasTagRef(pCfg->tableType) && pCfg->pTagRefs && pCfg->numOfTagRefs > 0) {
    int32_t tagRefSize = pCfg->numOfTagRefs * sizeof(SColRef);
    pTagRef = taosMemoryMalloc(tagRefSize);
    if (!pTagRef) PAR_ERR_JRET(terrno);
    pNew->pTagRefs = pTagRef;
    memcpy(pTagRef, pCfg->pTagRefs, tagRefSize);
    PAR_ERR_JRET(queryCloneColRefTagConds(pCfg->pTagRefs, pCfg->numOfTagRefs, pTagRef));
  }
  pNew->pTagRefs = pTagRef;

  return pNew;
_return:
  if (pNew->pComment) taosMemoryFreeClear(pNew->pComment);
  if (pNew->pFuncs) taosArrayDestroy(pNew->pFuncs);
  if (pNew->pTags) taosMemoryFreeClear(pNew->pTags);
  if (pNew->pSchemas) taosMemoryFreeClear(pNew->pSchemas);
  if (pNew->pSchemaExt) taosMemoryFreeClear(pNew->pSchemaExt);
  if (pNew->pColRefs) {
    queryFreeColRefTagConds(pNew->pColRefs, pNew->numOfColumns);
    taosMemoryFreeClear(pNew->pColRefs);
  }
  if (pNew->pTagRefs) {
    queryFreeColRefTagConds(pNew->pTagRefs, pNew->numOfTagRefs);
    taosMemoryFreeClear(pNew->pTagRefs);
  }
  taosMemoryFreeClear(pNew);
  return NULL;
}

int32_t getTableCfgFromCache(SParseMetaCache* pMetaCache, const SName* pName, STableCfg** pOutput) {
  char    fullName[TSDB_TABLE_FNAME_LEN];
  int32_t code = tNameExtractFullName(pName, fullName);
  if (TSDB_CODE_SUCCESS != code) {
    return code;
  }
  STableCfg* pCfg = NULL;
  code = getMetaDataFromHash(fullName, strlen(fullName), pMetaCache->pTableCfg, (void**)&pCfg);
  if (TSDB_CODE_SUCCESS == code && NULL != pCfg) {
    *pOutput = tableCfgDup(pCfg);
    if (NULL == *pOutput) {
      code = TSDB_CODE_OUT_OF_MEMORY;
    }
  }
  return code;
}

int32_t getVStbRefDbsFromCache(SParseMetaCache* pMetaCache, const SName* pName, SArray** pOutput) {
  char    fullName[TSDB_TABLE_FNAME_LEN];
  int32_t code = tNameExtractFullName(pName, fullName);
  if (TSDB_CODE_SUCCESS != code) {
    return code;
  }

  // Each expansion adds entries for its leaves. A missing or unfilled slot can use an enclosing cache.
  size_t len = strlen(fullName);
  for (const SParseMetaCache* cache = pMetaCache; cache != NULL; cache = cache->pVStbRefParent) {
    if (cache->pVStbRefDbs == NULL) continue;
    SMetaRes** slot = taosHashGet(cache->pVStbRefDbs, fullName, len);
    if (slot != NULL && *slot != NULL) {
      const SMetaRes* res = *slot;
      if (res->code == TSDB_CODE_SUCCESS) {
        *pOutput = res->pRes;
      }
      return res->code;
    }
  }
  return TSDB_CODE_PAR_TABLE_NOT_EXIST;
}

int32_t reserveDnodeRequiredInCache(SParseMetaCache* pMetaCache) {
  pMetaCache->dnodeRequired = true;
  return TSDB_CODE_SUCCESS;
}

int32_t getDnodeListFromCache(SParseMetaCache* pMetaCache, SArray** pDnodes) {
  SMetaRes* pRes = taosArrayGet(pMetaCache->pDnodes, 0);
  if (TSDB_CODE_SUCCESS != pRes->code) {
    return pRes->code;
  }

  *pDnodes = taosArrayDup((SArray*)pRes->pRes, NULL);
  if (NULL == *pDnodes) {
    return terrno;
  }
  return TSDB_CODE_SUCCESS;
}

void destoryParseTablesMetaReqHash(SHashObj* pHash) {
  SParseTablesMetaReq* p = taosHashIterate(pHash, NULL);
  while (NULL != p) {
    taosHashCleanup(p->pTables);
    p = taosHashIterate(pHash, p);
  }
  taosHashCleanup(pHash);
}

void destoryParseMetaCache(SParseMetaCache* pMetaCache, bool request) {
  if (request) {
    destoryParseTablesMetaReqHash(pMetaCache->pTableMeta);
    destoryParseTablesMetaReqHash(pMetaCache->pTableVgroup);
    destoryParseTablesMetaReqHash(pMetaCache->pViews);
    destoryParseTablesMetaReqHash(pMetaCache->pTSMAs);
    destoryParseTablesMetaReqHash(pMetaCache->pTableName);
  } else {
    taosHashCleanup(pMetaCache->pTableMeta);
    taosHashCleanup(pMetaCache->pTableVgroup);
    taosHashCleanup(pMetaCache->pViews);
    taosHashCleanup(pMetaCache->pTSMAs);
    taosHashCleanup(pMetaCache->pTableName);
  }
  taosHashCleanup(pMetaCache->pDbVgroup);
  taosHashCleanup(pMetaCache->pDbCfg);
  taosHashCleanup(pMetaCache->pDbInfo);
  taosHashCleanup(pMetaCache->pUserAuth);
  taosHashCleanup(pMetaCache->pUdf);
  taosHashCleanup(pMetaCache->pTableCfg);
  taosHashCleanup(pMetaCache->pTableTSMAs);
  taosHashCleanup(pMetaCache->pVStbRefDbs);
  // Federated query: both phases use simple taosHashCleanup (no inner pointers to free)
  taosHashCleanup(pMetaCache->pExtSources);
  pMetaCache->pExtSources = NULL;
  taosHashCleanup(pMetaCache->pExtTableMetaReq);
  pMetaCache->pExtTableMetaReq = NULL;
  taosHashCleanup(pMetaCache->pExtTableMeta);
  pMetaCache->pExtTableMeta = NULL;
}

int64_t int64SafeSub(int64_t a, int64_t b) {
  int64_t res = (uint64_t)a - (uint64_t)b;

  if (a >= 0 && b < 0) {
    if ((uint64_t)res > (uint64_t)INT64_MAX) {
      // overflow
      res = INT64_MAX;
    }
  } else if (a < 0 && b > 0 && res >= 0) {
    // underflow
    res = INT64_MIN;
  }
  return res;
}

int32_t validateExprSubQuery(SNode* pNode) {
  int32_t code = TSDB_CODE_SUCCESS;
  
  switch (nodeType(pNode)) {
    case QUERY_NODE_SELECT_STMT: {
      SSelectStmt* pSelect = (SSelectStmt*)pNode;
      if (pSelect->pProjectionList && pSelect->pProjectionList->length != 1) {
        return TSDB_CODE_PAR_INVALID_SCALAR_SUBQ_RES_COLS;
      }
      break;
    }
    case QUERY_NODE_SET_OPERATOR: {
      SSetOperator* pSet = (SSetOperator*)pNode;
      if (pSet->pProjectionList && pSet->pProjectionList->length != 1) {
        return TSDB_CODE_PAR_INVALID_SCALAR_SUBQ_RES_COLS;
      }
      break;
    }
    default:
      code = TSDB_CODE_PAR_INVALID_EXPR_SUBQ;
      break;
  }

  return code;
}

void getExprSubQueryResType(SNode* pNode, SDataType* pType) {
  switch (nodeType(pNode)) {
    case QUERY_NODE_SELECT_STMT: {
      SSelectStmt* pSelect = (SSelectStmt*)pNode;
      SExprNode*   pExpr = (SExprNode*)nodesListGetNode(pSelect->pProjectionList, 0);
      memcpy(pType, &pExpr->resType, sizeof(*pType));
      break;
    }
    case QUERY_NODE_SET_OPERATOR: {
      SSetOperator* pSet = (SSetOperator*)pNode;
      SExprNode*    pExpr = (SExprNode*)nodesListGetNode(pSet->pProjectionList, 0);
      memcpy(pType, &pExpr->resType, sizeof(*pType));
      break;
    }
    default:
      break;
  }
}

void getExprSubQueryResCols(SNode* pNode, int32_t* cols) {
  switch (nodeType(pNode)) {
    case QUERY_NODE_SELECT_STMT: {
      SSelectStmt* pSelect = (SSelectStmt*)pNode;
      *cols = LIST_LENGTH(pSelect->pProjectionList);
      break;
    }
    case QUERY_NODE_SET_OPERATOR: {
      SSetOperator* pSet = (SSetOperator*)pNode;
      *cols = LIST_LENGTH(pSet->pProjectionList);
      break;
    }
    default:
      *cols = 0;
      break;
  }
}

int32_t updateExprSubQueryType(SNode* pNode, ESubQueryType* type) {
  int32_t code = TSDB_CODE_SUCCESS;
  
  switch (nodeType(pNode)) {
    case QUERY_NODE_SELECT_STMT: {
      SSelectStmt* pSelect = (SSelectStmt*)pNode;
      if (E_SUB_QUERY_NOT_SET == pSelect->subQType) {
        pSelect->subQType = E_SUB_QUERY_SCALAR;
      }
      *type = pSelect->subQType;
      parserDebug("update select subQType:%d, pSelect:%p", *type, pSelect);
      break;
    }
    case QUERY_NODE_SET_OPERATOR: {
      SSetOperator* pSet = (SSetOperator*)pNode;
      if (E_SUB_QUERY_NOT_SET == pSet->subQType) {
        pSet->subQType = E_SUB_QUERY_SCALAR;
      }
      *type = pSet->subQType;
      parserDebug("update set subQType:%d, pSet:%p", *type, pSet);
      break;
    }
    default:
      code = TSDB_CODE_PAR_INVALID_EXPR_SUBQ;
      break;
  }

  return code;
}
