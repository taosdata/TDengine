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

#ifndef _TD_FUNCTION_MGT_H_
#define _TD_FUNCTION_MGT_H_

#ifdef __cplusplus
extern "C" {
#endif

#include "function.h"
#include "querynodes.h"

#define FUNC_AGGREGATE_UDF_ID 5001
#define FUNC_SCALAR_UDF_ID    5002

// Internal marker carried by a federated virtual-stable LAST_ROW partial.
// Positive relatedTo values are reserved for selectivity-expression binding.
#define FUNC_RELATED_TO_VSTABLE_LAST_ROW_PARTIAL (-1)

extern const int32_t funcMgtBuiltinsNum;

typedef enum EFunctionType {
  // aggregate function
  FUNCTION_TYPE_APERCENTILE = 1,
  FUNCTION_TYPE_AVG,
  FUNCTION_TYPE_COUNT,
  FUNCTION_TYPE_ELAPSED,
  FUNCTION_TYPE_IRATE,
  FUNCTION_TYPE_LAST_ROW,
  FUNCTION_TYPE_MAX,
  FUNCTION_TYPE_MIN,
  FUNCTION_TYPE_MODE,
  FUNCTION_TYPE_PERCENTILE,
  FUNCTION_TYPE_SPREAD,
  FUNCTION_TYPE_STDDEV,
  FUNCTION_TYPE_LEASTSQUARES,
  FUNCTION_TYPE_SUM,
  FUNCTION_TYPE_TWA,
  FUNCTION_TYPE_HISTOGRAM,
  FUNCTION_TYPE_HYPERLOGLOG,
  FUNCTION_TYPE_STDVAR,
  FUNCTION_TYPE_STDDEV_SAMP,
  FUNCTION_TYPE_STDVAR_SAMP,
  FUNCTION_TYPE_GROUP_CONCAT,
  FUNCTION_TYPE_TWAVG_LINEAR,
  FUNCTION_TYPE_TWAVG_LOCF,
  FUNCTION_TYPE_TWSUM_LINEAR,
  FUNCTION_TYPE_TWSUM_LOCF,
  FUNCTION_TYPE_TWVAR_LINEAR,
  FUNCTION_TYPE_TWVAR_LOCF,
  FUNCTION_TYPE_VALUE_CHANGES,
  FUNCTION_TYPE_BIT_CHANGES,
  FUNCTION_TYPE_BIT_DURATION,
  FUNCTION_TYPE_BIT_AND,
  FUNCTION_TYPE_BIT_OR,
  FUNCTION_TYPE_BIT_XOR,

  // nonstandard SQL function
  FUNCTION_TYPE_BOTTOM = 500,
  FUNCTION_TYPE_CSUM,
  FUNCTION_TYPE_DERIVATIVE,
  FUNCTION_TYPE_DIFF,
  FUNCTION_TYPE_FIRST,
  FUNCTION_TYPE_INTERP,
  FUNCTION_TYPE_LAST,
  FUNCTION_TYPE_MAVG,
  FUNCTION_TYPE_SAMPLE,
  FUNCTION_TYPE_TAIL,
  FUNCTION_TYPE_TOP,
  FUNCTION_TYPE_UNIQUE,
  FUNCTION_TYPE_STATE_COUNT,
  FUNCTION_TYPE_STATE_DURATION,
  FUNCTION_TYPE_FORECAST,
  FUNCTION_TYPE_IMPUTATION,
  FUNCTION_TYPE_CORR,
  FUNCTION_TYPE_ANOMALYCHECK,
  FUNCTION_TYPE_DTW,
  FUNCTION_TYPE_DTW_PATH,
  FUNCTION_TYPE_TLCC,
  FUNCTION_TYPE_LAG,
  FUNCTION_TYPE_FILL_FORWARD,
  FUNCTION_TYPE_EXTERNAL_WINDOW_COLUMN,
  FUNCTION_TYPE_LEAD,
  FUNCTION_TYPE_ROW_NUMBER,
  FUNCTION_TYPE_RANK,
  FUNCTION_TYPE_DENSE_RANK,
  FUNCTION_TYPE_PERCENT_RANK,
  FUNCTION_TYPE_CUME_DIST,
  FUNCTION_TYPE_FIRST_VALUE,
  FUNCTION_TYPE_LAST_VALUE,
  FUNCTION_TYPE_NTH_VALUE,
  FUNCTION_TYPE_SAMPLE_M4,

  // math function
  FUNCTION_TYPE_ABS = 1000,
  FUNCTION_TYPE_LOG,
  FUNCTION_TYPE_POW,
  FUNCTION_TYPE_SQRT,
  FUNCTION_TYPE_CEIL,
  FUNCTION_TYPE_FLOOR,
  FUNCTION_TYPE_ROUND,

  FUNCTION_TYPE_SIN,
  FUNCTION_TYPE_COS,
  FUNCTION_TYPE_TAN,
  FUNCTION_TYPE_ASIN,
  FUNCTION_TYPE_ACOS,
  FUNCTION_TYPE_ATAN,
  FUNCTION_TYPE_PI,
  FUNCTION_TYPE_EXP,
  FUNCTION_TYPE_LN,
  FUNCTION_TYPE_MOD,
  FUNCTION_TYPE_RAND,
  FUNCTION_TYPE_SIGN,
  FUNCTION_TYPE_DEGREES,
  FUNCTION_TYPE_RADIANS,
  FUNCTION_TYPE_TRUNCATE,
  FUNCTION_TYPE_GREATEST,
  FUNCTION_TYPE_LEAST,
  FUNCTION_TYPE_CRC32,
  FUNCTION_TYPE_BIT_COUNT,
  FUNCTION_TYPE_COT,

  // string function
  FUNCTION_TYPE_LENGTH = 1500,
  FUNCTION_TYPE_CHAR_LENGTH,
  FUNCTION_TYPE_CONCAT,
  FUNCTION_TYPE_CONCAT_WS,
  FUNCTION_TYPE_LOWER,
  FUNCTION_TYPE_UPPER,
  FUNCTION_TYPE_LTRIM,
  FUNCTION_TYPE_RTRIM,
  FUNCTION_TYPE_SUBSTR,
  FUNCTION_TYPE_MD5,
  FUNCTION_TYPE_CHAR,
  FUNCTION_TYPE_ASCII,
  FUNCTION_TYPE_POSITION,
  FUNCTION_TYPE_TRIM,
  FUNCTION_TYPE_REPLACE,
  FUNCTION_TYPE_REPEAT,
  FUNCTION_TYPE_SUBSTR_IDX,
  FUNCTION_TYPE_BASE64,
  FUNCTION_TYPE_FIND_IN_SET,
  FUNCTION_TYPE_LIKE_IN_SET,
  FUNCTION_TYPE_REGEXP_IN_SET,
  FUNCTION_TYPE_GENERATE_TOTP_SECRET,
  FUNCTION_TYPE_GENERATE_TOTP_CODE,
  FUNCTION_TYPE_FROM_BASE64,
  FUNCTION_TYPE_SHA1,
  FUNCTION_TYPE_SHA2,
  FUNCTION_TYPE_MASK_FULL,
  FUNCTION_TYPE_MASK_PARTIAL,
  FUNCTION_TYPE_MASK_NONE,
  FUNCTION_TYPE_AES_ENCRYPT,
  FUNCTION_TYPE_AES_DECRYPT,
  FUNCTION_TYPE_SM4_ENCRYPT,
  FUNCTION_TYPE_SM4_DECRYPT,
  FUNCTION_TYPE_REGEXP_EXTRACT,
  FUNCTION_TYPE_STRCMP,
  FUNCTION_TYPE_BIT_LENGTH,
  FUNCTION_TYPE_EXPORT_SET,
  FUNCTION_TYPE_HEX,
  FUNCTION_TYPE_UNHEX,
  FUNCTION_TYPE_SPACE,
  FUNCTION_TYPE_REVERSE,
  FUNCTION_TYPE_QUOTE,
  FUNCTION_TYPE_RPAD,
  FUNCTION_TYPE_LPAD,
  FUNCTION_TYPE_LOCATE,
  FUNCTION_TYPE_RIGHT,
  FUNCTION_TYPE_LEFT,
  FUNCTION_TYPE_INSERT,
  FUNCTION_TYPE_FIELD,
  FUNCTION_TYPE_ELT,
  FUNCTION_TYPE_INSTR,  // INSTR(str, substr): argument order is the reverse of POSITION, so it has its own type

  // conversion function
  FUNCTION_TYPE_CAST = 2000,
  FUNCTION_TYPE_TO_ISO8601,
  FUNCTION_TYPE_TO_UNIXTIMESTAMP,
  FUNCTION_TYPE_TO_JSON,
  FUNCTION_TYPE_TO_TIMESTAMP,
  FUNCTION_TYPE_TO_CHAR,

  // date and time function
  FUNCTION_TYPE_NOW = 2500,
  FUNCTION_TYPE_TIMEDIFF,
  FUNCTION_TYPE_TIMETRUNCATE,
  FUNCTION_TYPE_TIMEZONE,
  FUNCTION_TYPE_TODAY,
  FUNCTION_TYPE_WEEK,
  FUNCTION_TYPE_WEEKDAY,
  FUNCTION_TYPE_WEEKOFYEAR,
  FUNCTION_TYPE_DAYOFWEEK,
  FUNCTION_TYPE_DATE,
  FUNCTION_TYPE_FIRST_DAY_OF_WEEK,
  FUNCTION_TYPE_MYSQL_CURDATE,
  FUNCTION_TYPE_MYSQL_CURRENT_DATE,
  FUNCTION_TYPE_MYSQL_CURTIME,
  FUNCTION_TYPE_MYSQL_CURRENT_TIME,
  FUNCTION_TYPE_MYSQL_CURRENT_TIMESTAMP,
  FUNCTION_TYPE_MYSQL_DATEDIFF,
  FUNCTION_TYPE_MYSQL_DATE_FORMAT,
  FUNCTION_TYPE_MYSQL_DAY,
  FUNCTION_TYPE_MYSQL_DAYNAME,
  FUNCTION_TYPE_MYSQL_DAYOFMONTH,
  FUNCTION_TYPE_MYSQL_DAYOFYEAR,
  FUNCTION_TYPE_MYSQL_EXTRACT,
  FUNCTION_TYPE_MYSQL_FROM_DAYS,
  FUNCTION_TYPE_MYSQL_FROM_UNIXTIME,
  FUNCTION_TYPE_MYSQL_HOUR,
  FUNCTION_TYPE_MYSQL_MICROSECOND,
  FUNCTION_TYPE_MYSQL_MINUTE,
  FUNCTION_TYPE_MYSQL_MONTH,
  FUNCTION_TYPE_MYSQL_MONTHNAME,
  FUNCTION_TYPE_MYSQL_QUARTER,
  FUNCTION_TYPE_MYSQL_SECOND,
  FUNCTION_TYPE_MYSQL_STR_TO_DATE,
  FUNCTION_TYPE_MYSQL_TO_DAYS,
  FUNCTION_TYPE_MYSQL_TO_SECONDS,
  FUNCTION_TYPE_MYSQL_UNIX_TIMESTAMP,
  FUNCTION_TYPE_MYSQL_YEAR,
  FUNCTION_TYPE_MYSQL_YEARWEEK,
  // Reads the clock on every evaluation instead of the statement clock; kept outside the
  // MySQL time function range on purpose.
  FUNCTION_TYPE_SYSDATE,
  // FORMAT is not a MySQL time function: it must stay outside the
  // [FUNCTION_TYPE_MYSQL_CURDATE, FUNCTION_TYPE_MYSQL_YEARWEEK] range checked by
  // fmValidateFuncNode / fmValidateFuncInputTypes / parTranslater, which require
  // the trailing (TINYINT, TINYINT, BIGINT) runtime context of time functions.
  FUNCTION_TYPE_MYSQL_FORMAT,
  // MySQL TIMESTAMPDIFF family. The date-time group (TIMESTAMPDIFF..SUBTIME, contiguous) is an explicit
  // member of the MySQL time function set (see fmIsMySqlTimeFunc) although it lies outside the
  // [CURDATE, YEARWEEK] range. Appended after FORMAT (the last existing entry of this block) so serialized plans keep
  // existing enum values.
  FUNCTION_TYPE_MYSQL_TIMESTAMPDIFF,
  FUNCTION_TYPE_MYSQL_TIMESTAMPADD,
  FUNCTION_TYPE_MYSQL_ADDTIME,
  FUNCTION_TYPE_MYSQL_SUBTIME,
  // Period group: plain integer functions, no hidden runtime context parameters.
  FUNCTION_TYPE_MYSQL_PERIOD_ADD,
  FUNCTION_TYPE_MYSQL_PERIOD_DIFF,
  // MySQL date/time functions (part 3). Appended after MYSQL_FORMAT so existing
  // EFunctionType values stay unchanged; fmIsMySqlTimeFunc matches this range
  // explicitly as well.
  FUNCTION_TYPE_MYSQL_GET_FORMAT,
  FUNCTION_TYPE_MYSQL_MAKEDATE,
  FUNCTION_TYPE_MYSQL_MAKETIME,
  FUNCTION_TYPE_MYSQL_TIME_FORMAT,
  FUNCTION_TYPE_MYSQL_DATE_ADD,
  FUNCTION_TYPE_MYSQL_DATE_SUB,
  FUNCTION_TYPE_MYSQL_SUBDATE,
  // SEC_TO_TIME: appended after SUBDATE so existing EFunctionType values (used by serialized plans) do not move.
  FUNCTION_TYPE_MYSQL_SEC_TO_TIME,
  // MySQL regular expression functions (RLIKE related); appended after the existing entries so serialized plans keep
  // existing enum values, and kept outside the MySQL time range.
  FUNCTION_TYPE_REGEXP_LIKE,
  FUNCTION_TYPE_REGEXP_SUBSTR,
  FUNCTION_TYPE_REGEXP_INSTR,
  FUNCTION_TYPE_REGEXP_REPLACE,

  // TIME_TO_SEC is a MySQL time function. It is appended after the existing entries
  // (instead of inserted into the CURDATE-YEARWEEK block) because funcType is
  // serialized into query plans; changing any existing value would break persisted plans.
  FUNCTION_TYPE_MYSQL_TIME_TO_SEC,
  // CONVERT_TZ is a MySQL time function. It is appended after TIME_TO_SEC so existing
  // EFunctionType values (used by serialized plans) do not move.
  FUNCTION_TYPE_MYSQL_CONVERT_TZ,
  // LAST_DAY(date): appended after CONVERT_TZ so existing EFunctionType values (used by serialized plans)
  // do not move. Returns the last calendar day of the month as a 'YYYY-MM-DD' text value.
  FUNCTION_TYPE_MYSQL_LAST_DAY,
  // Appended after LAST_DAY so that no existing enum value changes
  // (persisted plans and the check-enum CI job depend on stable values). The op offset
  // FUNCTION_TYPE_MYSQL_TIMESTAMP - FUNCTION_TYPE_MYSQL_CURDATE still fits in a TINYINT.
  // fmIsMySqlTimeFunc includes this type explicitly so the same runtime context is injected.
  FUNCTION_TYPE_MYSQL_TIMESTAMP,
  // ADDDATE(date, INTERVAL expr unit) / ADDDATE(date, days): appended after TIMESTAMP so existing EFunctionType values
  // (used by serialized plans) do not move. Shares the DATE_ADD/SUBDATE execution path.
  FUNCTION_TYPE_MYSQL_ADDDATE,

  // system function
  FUNCTION_TYPE_DATABASE = 3000,
  FUNCTION_TYPE_CLIENT_VERSION,
  FUNCTION_TYPE_SERVER_VERSION,
  FUNCTION_TYPE_SERVER_STATUS,
  FUNCTION_TYPE_CURRENT_USER,
  FUNCTION_TYPE_USER,
  FUNCTION_TYPE_SLEEP,

  // pseudo column function
  FUNCTION_TYPE_ROWTS = 3500,
  FUNCTION_TYPE_TBNAME,
  FUNCTION_TYPE_QSTART,
  FUNCTION_TYPE_QEND,
  FUNCTION_TYPE_QDURATION,
  FUNCTION_TYPE_WSTART,
  FUNCTION_TYPE_WEND,
  FUNCTION_TYPE_WDURATION,
  FUNCTION_TYPE_IROWTS,
  FUNCTION_TYPE_ISFILLED,
  FUNCTION_TYPE_TAGS,
  FUNCTION_TYPE_TBUID,
  FUNCTION_TYPE_VGID,
  FUNCTION_TYPE_VGVER,
  FUNCTION_TYPE_FORECAST_LOW,
  FUNCTION_TYPE_FORECAST_HIGH,
  FUNCTION_TYPE_FORECAST_ROWTS,
  FUNCTION_TYPE_COLS,
  FUNCTION_TYPE_IROWTS_ORIGIN,
  FUNCTION_TYPE_GROUP_ID,
  FUNCTION_TYPE_IS_WINDOW_FILLED,
  FUNCTION_TYPE_TPREV_TS,            // _tprev_ts
  FUNCTION_TYPE_TCURRENT_TS,         // _tcurrent_ts
  FUNCTION_TYPE_TNEXT_TS,            // _tnext_ts
  FUNCTION_TYPE_TWSTART,             // _twstart
  FUNCTION_TYPE_TWEND,               // _twend
  FUNCTION_TYPE_TWDURATION,          // _twduration
  FUNCTION_TYPE_TWROWNUM,            // _twrownum
  FUNCTION_TYPE_TPREV_LOCALTIME,     // _tprev_localtime
  FUNCTION_TYPE_TNEXT_LOCALTIME,     // _tnext_localtime
  FUNCTION_TYPE_TLOCALTIME,          // _tlocaltime
  FUNCTION_TYPE_TGRPID,              // _tgrpid
  FUNCTION_TYPE_PLACEHOLDER_COLUMN,  // %%n
  FUNCTION_TYPE_PLACEHOLDER_TBNAME,  // %%tbname
  FUNCTION_TYPE_IMPUTATION_ROWTS,
  FUNCTION_TYPE_IMPUTATION_MARK,
  FUNCTION_TYPE_ANOMALY_MARK,
  FUNCTION_TYPE_TIDLESTART,                  // _tidlestart
  FUNCTION_TYPE_TIDLEEND,                    // _tidleend
  FUNCTION_TYPE_PLACEHOLDER_ROLLUP_TAG,      // %%rollup_tag
  FUNCTION_TYPE_PLACEHOLDER_ROLLUP_TBCOUNT,  // _trollup_tbcount
  FUNCTION_TYPE_TEVENT_CONDITION_PATH,       // _event_condition_path
  FUNCTION_TYPE_TPREV_WSTART,                // _tpre_wstart
  FUNCTION_TYPE_TPREV_WEND,                  // _tpre_wend

  // internal function
  FUNCTION_TYPE_SELECT_VALUE = 3750,
  FUNCTION_TYPE_BLOCK_DIST,       // block distribution aggregate function
  FUNCTION_TYPE_BLOCK_DIST_INFO,  // block distribution pseudo column function
  FUNCTION_TYPE_TO_COLUMN,
  FUNCTION_TYPE_GROUP_KEY,
  FUNCTION_TYPE_CACHE_LAST_ROW,
  FUNCTION_TYPE_CACHE_LAST,
  FUNCTION_TYPE_TABLE_COUNT,
  FUNCTION_TYPE_GROUP_CONST_VALUE,
  FUNCTION_TYPE_HAS_NULL,
  FUNCTION_TYPE_STREAM_DERIVATIVE_FACTOR,

  // distributed splitting functions
  FUNCTION_TYPE_APERCENTILE_PARTIAL = 4000,
  FUNCTION_TYPE_APERCENTILE_MERGE,
  FUNCTION_TYPE_SPREAD_PARTIAL,
  FUNCTION_TYPE_SPREAD_MERGE,
  FUNCTION_TYPE_HISTOGRAM_PARTIAL,
  FUNCTION_TYPE_HISTOGRAM_MERGE,
  FUNCTION_TYPE_HYPERLOGLOG_PARTIAL,
  FUNCTION_TYPE_HYPERLOGLOG_MERGE,
  FUNCTION_TYPE_ELAPSED_PARTIAL,
  FUNCTION_TYPE_ELAPSED_MERGE,

  FUNCTION_TYPE_TOP_PARTIAL,
  FUNCTION_TYPE_TOP_MERGE,
  FUNCTION_TYPE_BOTTOM_PARTIAL,
  FUNCTION_TYPE_BOTTOM_MERGE,
  FUNCTION_TYPE_FIRST_PARTIAL,
  FUNCTION_TYPE_FIRST_MERGE,
  FUNCTION_TYPE_LAST_PARTIAL,
  FUNCTION_TYPE_LAST_MERGE,
  FUNCTION_TYPE_AVG_PARTIAL,
  FUNCTION_TYPE_AVG_MERGE,
  FUNCTION_TYPE_STD_PARTIAL,
  FUNCTION_TYPE_STDDEV_MERGE,
  FUNCTION_TYPE_STDVAR_MERGE,
  FUNCTION_TYPE_IRATE_PARTIAL,
  FUNCTION_TYPE_IRATE_MERGE,
  FUNCTION_TYPE_AVG_STATE,
  FUNCTION_TYPE_AVG_STATE_MERGE,
  FUNCTION_TYPE_FIRST_STATE,
  FUNCTION_TYPE_FIRST_STATE_MERGE,
  FUNCTION_TYPE_LAST_STATE,
  FUNCTION_TYPE_LAST_STATE_MERGE,
  FUNCTION_TYPE_SPREAD_STATE,
  FUNCTION_TYPE_SPREAD_STATE_MERGE,
  FUNCTION_TYPE_STD_STATE,
  FUNCTION_TYPE_STD_STATE_MERGE,
  FUNCTION_TYPE_HYPERLOGLOG_STATE,
  FUNCTION_TYPE_HYPERLOGLOG_STATE_MERGE,
  FUNCTION_TYPE_CORR_PARTIAL,
  FUNCTION_TYPE_CORR_MERGE,
  FUNCTION_TYPE_STDDEV_SAMP_MERGE,
  FUNCTION_TYPE_STDVAR_SAMP_MERGE,

  // geometry functions
  FUNCTION_TYPE_GEOM_FROM_TEXT = 4250,
  FUNCTION_TYPE_AS_TEXT,
  FUNCTION_TYPE_MAKE_POINT,
  FUNCTION_TYPE_INTERSECTS,
  FUNCTION_TYPE_EQUALS,
  FUNCTION_TYPE_TOUCHES,
  FUNCTION_TYPE_COVERS,
  FUNCTION_TYPE_CONTAINS,
  FUNCTION_TYPE_CONTAINS_PROPERLY,

  FUNCTION_TYPE_DB_USAGE = 4300,
  FUNCTION_TYPE_DB_USAGE_INFO,

  // internal functions (not user-callable)
  FUNCTION_TYPE_TIMESTAMP_SCALE = 4400,
  FUNCTION_TYPE_TIMESTAMP_JOIN_KEY,

  // FQ-internal functions (not user-callable; used to carry interval metadata
  // through the logic-plan->physical-plan->remote-SQL pipeline)
  // FUNCTION_TYPE_FQ_TIME_BUCKET is injected by fqConvertInterval into the
  // GROUP BY key of the remote SAggLogicNode.  It carries:
  //   pParameterList[0] = SColumnNode for the timestamp primary key column
  //   pParameterList[1] = SValueNode (int64, ticks in srcPrecision) for bucket size
  //   pParameterList[2] = SValueNode (int8, TSDB_TIME_PRECISION_*) for source precision
  // nodesRemotePlanToSQL renders it per-dialect:
  //   MySQL:    FLOOR(UNIX_TIMESTAMP(`ts`) * tps / ticks) * ticks / tps
  //             where tps = ticks-per-second for srcPrecision
  //   PG:       DATE_BIN('N unit', ts, '1970-01-01 00:00:00')
  //   InfluxDB: DATE_BIN(INTERVAL 'N unit', time, '1970-01-01T00:00:00Z')
  FUNCTION_TYPE_FQ_TIME_BUCKET = 4500,

  // TIME_ALIGN forward fill (NEXT); not user-facing, injected by the planner.
  FUNCTION_TYPE_FILL_NEXT = 4600,
  // TIME_ALIGN linear interpolation (LINEAR); not user-facing, injected by the planner.
  FUNCTION_TYPE_FILL_LINEAR = 4601,
  FUNCTION_TYPE_LOG10 = 4700,
  // Explicit ID keeps every pre-existing function ID stable; parser golden
  // plans embed those IDs and must not change when a new function is added.
  FUNCTION_TYPE_BIN = 4701,
  // 4601 is FILL_LINEAR. LOG2 moves to the unused slot after BIN.
  FUNCTION_TYPE_LOG2 = 4702,
  // MySQL-compatible OCT(N): unsigned 64-bit octal string, equivalent to CONV(N,10,8).
  // 4800 (not 4701) keeps the enum's 100-wide segmentation, leaving room in this
  // segment for further same-family functions.
  FUNCTION_TYPE_OCT = 4800,
  FUNCTION_TYPE_ATAN2,
  // MySQL-compatible CONV(N,from_base,to_base): base conversion with 64-bit precision.
  FUNCTION_TYPE_CONV,
  // TIME(expr): append at the tail of EFunctionType so all pre-existing enum
  // values stay unchanged (check-enum enforces append-only enum evolution).
  FUNCTION_TYPE_TIME,
  FUNCTION_TYPE_FACTORIAL,
  // user defined funcion
  FUNCTION_TYPE_UDF = 10000
} EFunctionType;

typedef enum EFuncReturnRows {
  FUNC_RETURN_ROWS_NORMAL = 1,
  FUNC_RETURN_ROWS_INDEFINITE,
  FUNC_RETURN_ROWS_N,
  FUNC_RETURN_ROWS_N_MINUS_1
} EFuncReturnRows;

struct SqlFunctionCtx;
struct SResultRowEntryInfo;
struct STimeWindow;

int32_t fmFuncMgtInit();
// Validates runtime input types after fmFuncMgtInit. UDF IDs above the reserved
// FUNC_UDF_ID_START boundary and pseudo-column functions are accepted without
// count or type validation; FUNC_UDF_ID_START itself is invalid. pTypes may be
// NULL only when numOfParams is zero or the ID identifies a UDF.
// Returns query-input errors for invalid IDs and function parameter errors for
// an invalid count or type.
int32_t fmValidateFuncInputTypes(int32_t funcId, const int8_t* pTypes, int32_t numOfParams);

// TSDB_DATA_TYPE_MAX marks a binary literal that can be resolved as VARBINARY or UBIGINT.
int32_t fmResolveBinaryLiteralInputTypes(int32_t funcId, const int8_t* pTypes, int8_t* pResolved,
                                         int32_t numOfParams);

void fmFuncMgtDestroy();

int32_t fmGetFuncInfo(SFunctionNode* pFunc, char* pMsg, int32_t msgLen);

EFuncReturnRows fmGetFuncReturnRows(SFunctionNode* pFunc);

bool          fmIsBuiltinFunc(const char* pFunc);
EFunctionType fmGetFuncType(const char* pFunc);
EFunctionType fmGetFuncTypeFromId(int32_t funcId);
bool          fmIsCanonicalTbnameFunction(const SNode* pNode);

bool fmIsAggFunc(int32_t funcId);
bool fmIsScalarFunc(int32_t funcId);
bool fmIsVectorFunc(int32_t funcId);
bool fmIsStreamVectorFunc(int32_t funcId);
bool fmIsIndefiniteRowsFunc(int32_t funcId);
bool fmIsStringFunc(int32_t funcId);
bool fmIsDateTimeFunc(int32_t funcId);
bool fmIsMySqlTimeFunc(int32_t funcType);
bool fmIsSelectFunc(int32_t funcId);
bool fmIsTimelineFunc(int32_t funcId);
bool fmSupportsNoTimelineRowOrder(int32_t funcId);
bool fmIsTimeorderFunc(int32_t funcId);
bool fmIsPseudoColumnFunc(int32_t funcId);
bool fmIsScanPseudoColumnFunc(int32_t funcId);
bool fmIsWindowPseudoColumnFunc(int32_t funcId);
bool fmIsWindowClauseFunc(int32_t funcId);
bool fmIsWindowIndefRowsFunc(int32_t funcId);
bool fmIsStreamWindowClauseFunc(int32_t funcId);
bool fmIsSpecialDataRequiredFunc(int32_t funcId);
bool fmIsDynamicScanOptimizedFunc(int32_t funcId);
bool fmIsMultiResFunc(int32_t funcId);
bool fmIsRepeatScanFunc(int32_t funcId);
bool fmIsUserDefinedFunc(int32_t funcId);
bool fmIsDistExecFunc(int32_t funcId);
bool fmSupportsPartitionFirstAgg(int32_t funcId);
bool fmIsForbidFillFunc(int32_t funcId);
bool fmIsForbidSysTableFunc(int32_t funcId);
bool fmIsIntervalInterpoFunc(int32_t funcId);
bool fmIsInterpFunc(int32_t funcId);
bool fmIsLastRowFunc(int32_t funcId);
bool fmIsLastFunc(int32_t funcId);
bool fmIsForecastFunc(int32_t funcId);
bool fmIsImputationCorrelationFunc(int32_t funcId);
bool fmIsNotNullOutputFunc(int32_t funcId);
bool fmIsSelectValueFunc(int32_t funcId);
bool fmIsSystemInfoFunc(int32_t funcId);
bool fmIsImplicitTsFunc(int32_t funcId);
bool fmIsClientPseudoColumnFunc(int32_t funcId);
bool fmIsMultiRowsFunc(int32_t funcId);
enum {
  SAMPLE_SELECT_INVALID = -1,
  SAMPLE_SELECT_FIRST = 1,
  SAMPLE_SELECT_LAST = 2,
  SAMPLE_SELECT_MIN = 4,
  SAMPLE_SELECT_MAX = 8,
  SAMPLE_SELECT_M4 = 15
};

int32_t fmSampleSelectors(const char* value);
bool fmIsSampleM4(const SFunctionNode* pFunc);
bool fmIsKeepOrderFunc(SFunctionNode* pFunc);
bool fmIsCumulativeFunc(int32_t funcId);
bool fmIsCumulativeSqlWindowFunc(int32_t funcId);
bool fmIsInterpPseudoColumnFunc(int32_t funcId);
bool fmIsAnalysisPseudoColumnFunc(int32_t funcId);
bool fmIsGroupKeyFunc(int32_t funcId);
bool fmIsBlockDistFunc(int32_t funcId);
bool fmIsIgnoreNullFunc(int32_t funcId);
bool fmIsConstantResFunc(SFunctionNode* pFunc);
bool fmIsSkipScanCheckFunc(int32_t funcId);
bool fmIsPrimaryKeyFunc(int32_t funcId);
bool fmIsProcessByRowFunc(int32_t funcId);
bool fmIsDegradedTimelineRowOrderFunc(int32_t funcId);
bool fmIsVolatileFunc(int32_t funcId);
bool fmIsNoPushdownFunc(int32_t funcId);
bool fmisSelectGroupConstValueFunc(int32_t funcId);
bool fmIsElapsedFunc(int32_t funcId);
bool fmIsTwLocfFunc(int32_t funcId);
// Identifies bit_duration for interval/external-window boundary state mapping.
bool fmIsBitDurationFunc(int32_t funcId);
// Returns whether bit_duration needs a predecessor row for its selected mode.
bool fmBitDurationNeedsPrevRow(const SqlFunctionCtx* pCtx);
bool fmIsDBUsageFunc(int32_t funcId);
bool fmIsRowTsOriginFunc(int32_t funcId);
bool fmIsSelectColsFunc(int32_t funcId);
bool fmIsGroupIdFunc(int32_t funcId);
bool fmIsPlaceHolderFunc(int32_t funcId);
bool fmIsHasNullFunc(int32_t funcId);
bool fmIsPlaceHolderFuncForExternalWin(int32_t funcId);
bool fmIsSqlWindowFunc(const char* pFuncName);
bool fmIsSqlWindowOrderRequiredFunc(const char* pFuncName);
bool fmCanUseAsSqlWindowAgg(const char* pFuncName);

void    getLastCacheDataType(SDataType* pType, int32_t pkBytes);
int32_t createFunction(const char* pName, SNodeList* pParameterList, SFunctionNode** pFunc);
int32_t createFunctionWithSrcFunc(const char* pName, const SFunctionNode* pSrcFunc, SNodeList* pParameterList,
                                  SFunctionNode** pFunc);

int32_t fmGetDistMethod(const SFunctionNode* pFunc, SFunctionNode** pPartialFunc, SFunctionNode** pMidFunc,
                        SFunctionNode** pMergeFunc);

typedef enum EFuncDataRequired {
  FUNC_DATA_REQUIRED_DATA_LOAD = 1,
  FUNC_DATA_REQUIRED_SMA_LOAD,
  FUNC_DATA_REQUIRED_NOT_LOAD,
  FUNC_DATA_REQUIRED_FILTEROUT,
  FUNC_DATA_REQUIRED_ALL_FILTEROUT,
} EFuncDataRequired;

EFuncDataRequired fmFuncDataRequired(SFunctionNode* pFunc, STimeWindow* pTimeWindow);
EFuncDataRequired fmFuncDynDataRequired(int32_t funcId, void* pRes, SDataBlockInfo* pBlockInfo);

int32_t fmGetFuncExecFuncs(int32_t funcId, SFuncExecFuncs* pFpSet);
int32_t fmGetScalarFuncExecFuncs(int32_t funcId, SScalarFuncExecFuncs* pFpSet);
// Validates a function node after fmFuncMgtInit. UDF nodes are accepted without
// validating their name; invalid built-in nodes return TSDB_CODE_QRY_INVALID_INPUT
// and write a diagnostic to pErrBuf when it is non-NULL and len is positive.
int32_t fmValidateFuncNode(SFunctionNode* pFunc, char* pErrBuf, int32_t len);
int32_t fmGetUdafExecFuncs(int32_t funcId, SFuncExecFuncs* pFpSet);

#ifdef BUILD_NO_CALL
int32_t fmSetNormalFunc(int32_t funcId, SFuncExecFuncs* pFpSet);
#endif

const char* fmGetFuncName(int32_t funcId);

// MySQL-compatible bitwise aggregates (BIT_AND, BIT_OR, BIT_XOR) must agree on four pieces of
// semantics: which function types are bitwise aggregates at all, the value an empty group returns,
// how two 64-bit operands are combined and the name used in error messages. The vectorized
// aggregate path (function library) and the constant-input scalar path (scalar library) both need
// them, so they live here instead of being duplicated.
static FORCE_INLINE bool fmBitsAggIsSupported(EFunctionType funcType) {
  return funcType == FUNCTION_TYPE_BIT_AND || funcType == FUNCTION_TYPE_BIT_OR ||
         funcType == FUNCTION_TYPE_BIT_XOR;
}

static FORCE_INLINE uint64_t fmBitsAggNeutralValue(EFunctionType funcType) {
  switch (funcType) {
    case FUNCTION_TYPE_BIT_AND:
      return UINT64_MAX;
    case FUNCTION_TYPE_BIT_OR:
    case FUNCTION_TYPE_BIT_XOR:
      return 0;
    default:
      // Callers reject unsupported function types with fmBitsAggIsSupported() before aggregating,
      // so this branch is not reachable; return a defined value instead of guessing an operation.
      return 0;
  }
}

static FORCE_INLINE uint64_t fmBitsAggCombine(uint64_t lhs, uint64_t rhs, EFunctionType funcType) {
  switch (funcType) {
    case FUNCTION_TYPE_BIT_AND:
      return lhs & rhs;
    case FUNCTION_TYPE_BIT_OR:
      return lhs | rhs;
    case FUNCTION_TYPE_BIT_XOR:
      return lhs ^ rhs;
    default:
      // Unreachable (see fmBitsAggIsSupported()); leave the accumulator untouched rather than
      // silently applying a different bitwise operation.
      return lhs;
  }
}

static FORCE_INLINE const char* fmBitsAggFuncName(EFunctionType funcType) {
  switch (funcType) {
    case FUNCTION_TYPE_BIT_AND:
      return "bit_and";
    case FUNCTION_TYPE_BIT_OR:
      return "bit_or";
    case FUNCTION_TYPE_BIT_XOR:
      return "bit_xor";
    default:
      return "bit_agg";
  }
}

bool    fmIsTSMASupportedFunc(func_id_t funcId);
bool    fmIsRsmaSupportedFunc(func_id_t funcId);
int32_t fmCreateStateFuncs(SNodeList* pFuncs);
int32_t fmCreateStateMergeFuncs(SNodeList* pFuncs);
int32_t fmGetFuncId(const char* name);
bool    fmIsMyStateFunc(int32_t funcId, int32_t stateFuncId);
bool    fmIsCountLikeFunc(int32_t funcId);

int32_t fmGetTwstartFuncId();
int32_t fmGetTwendFuncId();
int32_t fmGetTwdurationFuncId();
int32_t fmGetExternalWindowColumnFuncId();

// typedef enum SStreamPseudoFuncType {
//   STREAM_PSEUDO_FUNC_CURRENT_TS = 0,
//   STREAM_PSEUDO_FUNC_TWSTART = 1,
//   STREAM_PSEUDO_FUNC_TWEND = 2,
//   STREAM_PSEUDO_FUNC_TWDURATION = 3,
//   STREAM_PSEUDO_FUNC_TWROWNUM = 4,
//   STREAM_PSEUDO_FUNC_TLOCALTIME = 5,
//   STREAM_PSEUDO_FUNC_TGRPID = 6,
//   STREAM_PSEUDO_FUNC_PLACEHOLDER_COLUMN = 7,
//   STREAM_PSEUDO_FUNC_PLACEHOLDER_TBNAME = 8,

// } SStreamPseudoFuncType;

int32_t fmGetStreamPesudoFuncEnv(int32_t funcId, SNodeList* pParamNodes, SFuncExecEnv* pEnv);

const void* fmGetStreamPesudoFuncVal(int32_t funcId, const SStreamRuntimeFuncInfo* pStreamRuntimeFuncInfo);
bool        fmIsStreamPesudoColVal(int32_t funcId);
bool        fmIsStreamTagPartitionEquality(const SOperatorNode* pOp);

void fmGetStreamPesudoFuncValTbname(int32_t funcId, const SStreamRuntimeFuncInfo* pStreamRuntimeFuncInfo, void** data,
                                    int32_t* dataLen);
int32_t fmSetStreamPseudoFuncParamVal(int32_t funcId, SNodeList* pParamNodes,
                                      const SStreamRuntimeFuncInfo* pStreamRuntimeInfo);


bool canCoexistIndefiniteRowsFunc(int32_t funcId1, int32_t funcId2);
#ifdef __cplusplus
}
#endif

#endif  // _TD_FUNCTION_MGT_H_
