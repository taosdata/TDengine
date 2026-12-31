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

#include "functionMgt.h"

#include "builtins.h"
#include "builtinsimpl.h"
#include "functionMgtInt.h"
#include "nodes.h"
#include "querynodes.h"
#include "taos.h"
#include "taoserror.h"
#include "thash.h"
#include "tlockfree.h"
#include "tmsg.h"
#include "tudf.h"

static SHashObj* functionNameHash;
static SRWLatch  functionInitLock;

static SHashObj* getFunctionNameHash(void) { return atomic_load_ptr((void**)&functionNameHash); }

static void InitSpecialFuncId() {
  // just to make sure the funcId of these functions are initialized before used.
  (void)fmGetTwstartFuncId();
  (void)fmGetTwendFuncId();
  (void)fmGetTwdurationFuncId();
  (void)fmGetExternalWindowColumnFuncId();
}

static int32_t initFunctionTable(void) {
  SHashObj* table =
      taosHashInit(funcMgtBuiltinsNum, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), true, HASH_NO_LOCK);
  if (!table) return terrno;

  for (int32_t i = 0; i < funcMgtBuiltinsNum; ++i) {
    int32_t code = taosHashPut(table, funcMgtBuiltins[i].name, strlen(funcMgtBuiltins[i].name), &i, sizeof(i));
    if (code) {
      taosHashCleanup(table);
      return code;
    }
  }
  atomic_store_ptr((void**)&functionNameHash, table);
  InitSpecialFuncId();
  return TSDB_CODE_SUCCESS;
}

static bool isSpecificClassifyFunc(int32_t funcId, uint64_t classification) {
  if (fmIsUserDefinedFunc(funcId)) {
    return FUNC_MGT_AGG_FUNC == classification
               ? FUNC_AGGREGATE_UDF_ID == funcId
               : (FUNC_MGT_SCALAR_FUNC == classification ? FUNC_SCALAR_UDF_ID == funcId : false);
  }
  if (funcId < 0 || funcId >= funcMgtBuiltinsNum) {
    return false;
  }
  return FUNC_MGT_TEST_MASK(funcMgtBuiltins[funcId].classification, classification);
}

int32_t fmFuncMgtInit() {
  taosWLockLatch(&functionInitLock);
  int32_t code = getFunctionNameHash() ? TSDB_CODE_SUCCESS : initFunctionTable();
  taosWUnLockLatch(&functionInitLock);
  return code;
}

int32_t fmGetFuncInfo(SFunctionNode* pFunc, char* pMsg, int32_t msgLen) {
  SHashObj* table = getFunctionNameHash();
  if (table) {
    void* pVal = taosHashGet(table, pFunc->functionName, strlen(pFunc->functionName));
    if (NULL != pVal) {
      pFunc->funcId = *(int32_t*)pVal;
      pFunc->funcType = funcMgtBuiltins[pFunc->funcId].type;
      return funcMgtBuiltins[pFunc->funcId].translateFunc(pFunc, pMsg, msgLen);
    }
    return TSDB_CODE_FUNC_NOT_BUILTIN_FUNTION;
  }
  for (int32_t i = 0; i < funcMgtBuiltinsNum; ++i) {
    if (0 == strcmp(funcMgtBuiltins[i].name, pFunc->functionName)) {
      pFunc->funcId = i;
      pFunc->funcType = funcMgtBuiltins[pFunc->funcId].type;
      return funcMgtBuiltins[pFunc->funcId].translateFunc(pFunc, pMsg, msgLen);
    }
  }
  return TSDB_CODE_FUNC_NOT_BUILTIN_FUNTION;
}

EFuncReturnRows fmGetFuncReturnRows(SFunctionNode* pFunc) {
  if (NULL != funcMgtBuiltins[pFunc->funcId].estimateReturnRowsFunc) {
    return funcMgtBuiltins[pFunc->funcId].estimateReturnRowsFunc(pFunc);
  }
  return (fmIsIndefiniteRowsFunc(pFunc->funcId) || fmIsMultiRowsFunc(pFunc->funcId)) ? FUNC_RETURN_ROWS_INDEFINITE
                                                                                     : FUNC_RETURN_ROWS_NORMAL;
}

bool canCoexistIndefiniteRowsFunc(int32_t funcId1, int32_t funcId2) {
  if (fmIsUserDefinedFunc(funcId1) || funcId1 < 0 || funcId1 >= funcMgtBuiltinsNum ||
      fmIsUserDefinedFunc(funcId2) || funcId2 < 0 || funcId2 >= funcMgtBuiltinsNum) {
    return false;
  }
  if (funcId1 == funcId2) {
    return true;
  }
  EFunctionType type1 = funcMgtBuiltins[funcId1].type;
  EFunctionType type2 = funcMgtBuiltins[funcId2].type;

  // DIFF/DERIVATIVE can coexist with each other (both are N-1 row PROCESS_BY_ROW funcs)
  bool isDiffDeriv1 = (type1 == FUNCTION_TYPE_DIFF || type1 == FUNCTION_TYPE_DERIVATIVE);
  bool isDiffDeriv2 = (type2 == FUNCTION_TYPE_DIFF || type2 == FUNCTION_TYPE_DERIVATIVE);
  if (isDiffDeriv1 && isDiffDeriv2) {
    return true;
  }

  // N-row INDEFINITE_ROWS functions can coexist with each other.
  // MAVG outputs N-K+1 rows and is handled by the translator's MAVG-specific K check,
  // so it must not be added to this N-row coexistence whitelist.
  bool isNRow1 = (type1 == FUNCTION_TYPE_CSUM || type1 == FUNCTION_TYPE_FILL_FORWARD ||
                  type1 == FUNCTION_TYPE_FILL_NEXT || type1 == FUNCTION_TYPE_FILL_LINEAR ||
                  type1 == FUNCTION_TYPE_STATE_COUNT || type1 == FUNCTION_TYPE_STATE_DURATION ||
                  type1 == FUNCTION_TYPE_LAG || type1 == FUNCTION_TYPE_LEAD);
  bool isNRow2 = (type2 == FUNCTION_TYPE_CSUM || type2 == FUNCTION_TYPE_FILL_FORWARD ||
                  type2 == FUNCTION_TYPE_FILL_NEXT || type2 == FUNCTION_TYPE_FILL_LINEAR ||
                  type2 == FUNCTION_TYPE_STATE_COUNT || type2 == FUNCTION_TYPE_STATE_DURATION ||
                  type2 == FUNCTION_TYPE_LAG || type2 == FUNCTION_TYPE_LEAD);
  if (isNRow1 && isNRow2) {
    return true;
  }

  return false;
}

bool fmIsBuiltinFunc(const char* pFunc) {
  return NULL != taosHashGet(getFunctionNameHash(), pFunc, strlen(pFunc));
}

EFunctionType fmGetFuncType(const char* pFunc) {
  void* pVal = taosHashGet(getFunctionNameHash(), pFunc, strlen(pFunc));
  if (NULL != pVal) {
    return funcMgtBuiltins[*(int32_t*)pVal].type;
  }
  return FUNCTION_TYPE_UDF;
}

EFunctionType fmGetFuncTypeFromId(int32_t funcId) {
  if (funcId >= 0 && funcId < funcMgtBuiltinsNum) {
    return funcMgtBuiltins[funcId].type;
  }
  return FUNCTION_TYPE_UDF;
}

bool fmIsCanonicalTbnameFunction(const SNode* pNode) {
  if (pNode == NULL || nodeType(pNode) != QUERY_NODE_FUNCTION) return false;

  const SFunctionNode* pFunction = (const SFunctionNode*)pNode;
  const int32_t        canonicalId = fmGetFuncId(pFunction->functionName);
  return canonicalId >= 0 && canonicalId == pFunction->funcId &&
         fmGetFuncTypeFromId(canonicalId) == FUNCTION_TYPE_TBNAME &&
         fmGetFuncTypeFromId(pFunction->funcId) == FUNCTION_TYPE_TBNAME;
}

EFuncDataRequired fmFuncDataRequired(SFunctionNode* pFunc, STimeWindow* pTimeWindow) {
  if (fmIsUserDefinedFunc(pFunc->funcId) || pFunc->funcId < 0 || pFunc->funcId >= funcMgtBuiltinsNum) {
    return FUNC_DATA_REQUIRED_DATA_LOAD;
  }
  if (NULL == funcMgtBuiltins[pFunc->funcId].dataRequiredFunc) {
    return FUNC_DATA_REQUIRED_DATA_LOAD;
  }
  return funcMgtBuiltins[pFunc->funcId].dataRequiredFunc(pFunc, pTimeWindow);
}

EFuncDataRequired fmFuncDynDataRequired(int32_t funcId, void* pRes, SDataBlockInfo* pBlockInfo) {
  if (fmIsUserDefinedFunc(funcId) || funcId < 0 || funcId >= funcMgtBuiltinsNum) {
    return FUNC_DATA_REQUIRED_DATA_LOAD;
  }

  const char* name = funcMgtBuiltins[funcId].name;
  if ((strcmp(name, "_group_key") == 0) || (strcmp(name, "_select_value") == 0)) {
    return FUNC_DATA_REQUIRED_NOT_LOAD;
    ;
  }

  if (funcMgtBuiltins[funcId].dynDataRequiredFunc == NULL) {
    return FUNC_DATA_REQUIRED_DATA_LOAD;
  } else {
    return funcMgtBuiltins[funcId].dynDataRequiredFunc(pRes, pBlockInfo);
  }
}

int32_t fmGetFuncExecFuncs(int32_t funcId, SFuncExecFuncs* pFpSet) {
  if (fmIsUserDefinedFunc(funcId) || funcId < 0 || funcId >= funcMgtBuiltinsNum) {
    return TSDB_CODE_FAILED;
  }
  pFpSet->getEnv = funcMgtBuiltins[funcId].getEnvFunc;
  pFpSet->init = funcMgtBuiltins[funcId].initFunc;
  pFpSet->process = funcMgtBuiltins[funcId].processFunc;
  pFpSet->finalize = funcMgtBuiltins[funcId].finalizeFunc;
  pFpSet->combine = funcMgtBuiltins[funcId].combineFunc;
  pFpSet->processFuncByRow = funcMgtBuiltins[funcId].processFuncByRow;
  pFpSet->hasPending = funcMgtBuiltins[funcId].hasPending;
  pFpSet->cleanup = funcMgtBuiltins[funcId].cleanupFunc;
  return TSDB_CODE_SUCCESS;
}

int32_t fmGetUdafExecFuncs(int32_t funcId, SFuncExecFuncs* pFpSet) {
#ifdef USE_UDF
  if (!fmIsUserDefinedFunc(funcId)) {
    return TSDB_CODE_FAILED;
  }
  pFpSet->getEnv = udfAggGetEnv;
  pFpSet->init = udfAggInit;
  pFpSet->process = udfAggProcess;
  pFpSet->finalize = udfAggFinalize;
  return TSDB_CODE_SUCCESS;
#else
  TAOS_RETURN(TSDB_CODE_OPS_NOT_SUPPORT);
#endif
}

int32_t fmGetScalarFuncExecFuncs(int32_t funcId, SScalarFuncExecFuncs* pFpSet) {
  if (fmIsUserDefinedFunc(funcId) || funcId < 0 || funcId >= funcMgtBuiltinsNum) {
    return TSDB_CODE_FAILED;
  }
  pFpSet->process = funcMgtBuiltins[funcId].sprocessFunc;
  pFpSet->getEnv = funcMgtBuiltins[funcId].getEnvFunc;
  return TSDB_CODE_SUCCESS;
}

static int32_t validateMySqlTimeRuntimeContext(const SFunctionNode* pFunc) {
  int32_t count = LIST_LENGTH(pFunc->pParameterList);
  if (count < 3) return TSDB_CODE_FUNC_FUNTION_PARA_NUM;
  const int8_t types[] = {TSDB_DATA_TYPE_TINYINT, TSDB_DATA_TYPE_TINYINT, TSDB_DATA_TYPE_BIGINT};
  for (int32_t i = 0; i < 3; ++i) {
    SNode* node = nodesListGetNode(pFunc->pParameterList, count - 3 + i);
    if (node == NULL || nodeType(node) != QUERY_NODE_VALUE) return TSDB_CODE_QRY_INVALID_INPUT;
    SValueNode* value = (SValueNode*)node;
    if (value->node.resType.type != types[i] || value->isNull) return TSDB_CODE_FUNC_FUNTION_PARA_TYPE;
    if (i == 0 && (value->datum.i < TSDB_TIME_PRECISION_MILLI || value->datum.i > TSDB_TIME_PRECISION_NANO)) {
      return TSDB_CODE_FUNC_FUNTION_PARA_VALUE;
    }
    // The shared callback dispatches on this value, so it must match the validated function ID.
    if (i == 1 && value->datum.i != funcMgtBuiltins[pFunc->funcId].type - FUNCTION_TYPE_MYSQL_CURDATE) {
      return TSDB_CODE_FUNC_FUNTION_PARA_VALUE;
    }
  }
  return TSDB_CODE_SUCCESS;
}

int32_t fmValidateFuncNode(SFunctionNode* pFunc, char* pErrBuf, int32_t len) {
  if (pFunc != NULL && fmIsUserDefinedFunc(pFunc->funcId)) {
    return TSDB_CODE_SUCCESS;
  }
  bool   valid = pFunc != NULL && pFunc->funcId >= 0 && pFunc->funcId < funcMgtBuiltinsNum;
  size_t nameLen = valid ? strnlen(pFunc->functionName, TSDB_FUNC_NAME_LEN) : 0;
  if (valid && nameLen > 0) {
    valid = nameLen < TSDB_FUNC_NAME_LEN &&
            strcmp(funcMgtBuiltins[pFunc->funcId].name, pFunc->functionName) == 0;
  }
  if (!valid) {
    if (pErrBuf != NULL && len > 0) {
      const char* name = pFunc == NULL ? "<null>" :
                         nameLen >= TSDB_FUNC_NAME_LEN ? "<unterminated>" : pFunc->functionName;
      TAOS_UNUSED(snprintf(pErrBuf, len, "invalid function node, id:%d, name:%s",
                           pFunc == NULL ? -1 : pFunc->funcId, name));
    }
    return TSDB_CODE_QRY_INVALID_INPUT;
  }
  int32_t funcType = funcMgtBuiltins[pFunc->funcId].type;
  if (fmIsMySqlTimeFunc(funcType)) {
    return validateMySqlTimeRuntimeContext(pFunc);
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t validateTrailingRuntimeParam(int32_t funcId, const int8_t* pTypes, int32_t numOfParams,
                                            int8_t runtimeType) {
  if (numOfParams <= 0) {
    return TSDB_CODE_FUNC_FUNTION_PARA_NUM;
  }
  if (pTypes[numOfParams - 1] != runtimeType) {
    return TSDB_CODE_FUNC_FUNTION_PARA_TYPE;
  }
  return validateBuiltinFuncInputTypes(funcId, pTypes, numOfParams - 1);
}

int32_t fmValidateFuncInputTypes(int32_t funcId, const int8_t* pTypes, int32_t numOfParams) {
  if (fmIsUserDefinedFunc(funcId)) {
    return TSDB_CODE_SUCCESS;
  }
  if (funcId < 0 || funcId >= funcMgtBuiltinsNum || numOfParams < 0 ||
      (numOfParams > 0 && pTypes == NULL)) {
    return TSDB_CODE_QRY_INVALID_INPUT;
  }
  if (fmIsPseudoColumnFunc(funcId)) {
    return TSDB_CODE_SUCCESS;
  }

  int32_t funcType = funcMgtBuiltins[funcId].type;
  if (fmIsMySqlTimeFunc(funcType)) {
    if (numOfParams < 3) return TSDB_CODE_FUNC_FUNTION_PARA_NUM;
    if (pTypes[numOfParams - 3] != TSDB_DATA_TYPE_TINYINT ||
        pTypes[numOfParams - 2] != TSDB_DATA_TYPE_TINYINT ||
        pTypes[numOfParams - 1] != TSDB_DATA_TYPE_BIGINT) {
      return TSDB_CODE_FUNC_FUNTION_PARA_TYPE;
    }
    return validateBuiltinFuncInputTypes(funcId, pTypes, numOfParams - 3);
  }

  switch (funcType) {
    case FUNCTION_TYPE_SAMPLE_M4:
      // The planner packs one triple per metric before the timestamp.
      if (numOfParams <= 3) {
        return validateBuiltinFuncInputTypes(funcId, pTypes, numOfParams);
      }
      if ((numOfParams - 1) % 3) return TSDB_CODE_FUNC_FUNTION_PARA_NUM;
      if (pTypes[numOfParams - 1] != TSDB_DATA_TYPE_TIMESTAMP) {
        return TSDB_CODE_FUNC_FUNTION_PARA_TYPE;
      }
      for (int32_t i = 0; i < numOfParams - 1; i += 3) {
        int32_t code = validateBuiltinFuncInputTypes(funcId, pTypes + i, 3);
        if (code) return code;
      }
      return TSDB_CODE_SUCCESS;
    case FUNCTION_TYPE_CAST:
    case FUNCTION_TYPE_IRATE:
    case FUNCTION_TYPE_IRATE_MERGE:
    case FUNCTION_TYPE_TRIM:
    case FUNCTION_TYPE_TO_UNIXTIMESTAMP:
    case FUNCTION_TYPE_NOW:
    case FUNCTION_TYPE_TIMEDIFF:
    case FUNCTION_TYPE_TODAY:
    case FUNCTION_TYPE_WEEK:
    case FUNCTION_TYPE_WEEKDAY:
    case FUNCTION_TYPE_WEEKOFYEAR:
    case FUNCTION_TYPE_DAYOFWEEK:
    case FUNCTION_TYPE_DATE:
    case FUNCTION_TYPE_TIME:
    case FUNCTION_TYPE_GREATEST:
    case FUNCTION_TYPE_LEAST:
    case FUNCTION_TYPE_TWSUM_LINEAR:
    case FUNCTION_TYPE_TWSUM_LOCF:
      return validateTrailingRuntimeParam(funcId, pTypes, numOfParams, TSDB_DATA_TYPE_TINYINT);
    case FUNCTION_TYPE_SYSDATE: {
      int32_t userParams = numOfParams;
      if (userParams < 1 || pTypes[userParams - 1] != TSDB_DATA_TYPE_TINYINT) {
        return TSDB_CODE_FUNC_FUNTION_PARA_TYPE;
      }
      --userParams;  // trailing statement precision
      if (userParams > 0 && pTypes[userParams - 1] == TSDB_DATA_TYPE_NULL) {
        --userParams;  // leading pseudo column that carries the source row count
      }
      return validateBuiltinFuncInputTypes(funcId, pTypes, userParams);
    }
    case FUNCTION_TYPE_RAND:
      if (numOfParams == 2) {
        return validateTrailingRuntimeParam(funcId, pTypes, numOfParams, TSDB_DATA_TYPE_NULL);
      }
      return validateBuiltinFuncInputTypes(funcId, pTypes, numOfParams);
    case FUNCTION_TYPE_TIMETRUNCATE:
      if (numOfParams == 7) {
        if (pTypes[3] != TSDB_DATA_TYPE_TINYINT || pTypes[4] != TSDB_DATA_TYPE_VARCHAR ||
            pTypes[5] != TSDB_DATA_TYPE_TINYINT || pTypes[6] != TSDB_DATA_TYPE_TINYINT) {
          return TSDB_CODE_FUNC_FUNTION_PARA_TYPE;
        }
        return validateBuiltinFuncInputTypes(funcId, pTypes, 3);
      }
      return validateBuiltinFuncInputTypes(funcId, pTypes, numOfParams);
    default:
      return validateBuiltinFuncInputTypes(funcId, pTypes, numOfParams);
  }
}

bool fmIsAggFunc(int32_t funcId) { return isSpecificClassifyFunc(funcId, FUNC_MGT_AGG_FUNC); }

bool fmIsScalarFunc(int32_t funcId) { return isSpecificClassifyFunc(funcId, FUNC_MGT_SCALAR_FUNC); }

bool fmIsVectorFunc(int32_t funcId) { return !fmIsScalarFunc(funcId) && !fmIsPseudoColumnFunc(funcId); }

bool fmIsSelectColsFunc(int32_t funcId) { return isSpecificClassifyFunc(funcId, FUNC_MGT_SELECT_COLS_FUNC); }

bool fmIsSelectFunc(int32_t funcId) { return isSpecificClassifyFunc(funcId, FUNC_MGT_SELECT_FUNC); }

bool fmIsTimelineFunc(int32_t funcId) { return isSpecificClassifyFunc(funcId, FUNC_MGT_TIMELINE_FUNC); }

bool fmSupportsNoTimelineRowOrder(int32_t funcId) {
  switch (fmGetFuncTypeFromId(funcId)) {
    case FUNCTION_TYPE_FIRST:
    case FUNCTION_TYPE_LAST:
    case FUNCTION_TYPE_LAST_ROW:
    case FUNCTION_TYPE_DIFF:
    case FUNCTION_TYPE_CSUM:
    case FUNCTION_TYPE_MAVG:
    case FUNCTION_TYPE_STATE_COUNT:
    case FUNCTION_TYPE_LAG:
    case FUNCTION_TYPE_LEAD:
    case FUNCTION_TYPE_FILL_FORWARD:
    case FUNCTION_TYPE_UNIQUE:
      return true;
    default:
      return false;
  }
}

bool fmIsDateTimeFunc(int32_t funcId) { return isSpecificClassifyFunc(funcId, FUNC_MGT_DATETIME_FUNC); }

// Predicate for the MySQL time function blocks; SYSDATE and MYSQL_FORMAT are intentionally outside them.
bool fmIsMySqlTimeFunc(int32_t funcType) {
  // Keep all contiguous ranges and match appended functions explicitly.
  // All branches must stay in sync with EFunctionType in functionMgt.h.
  // MYSQL_TIMESTAMP is appended after LAST_DAY; match it explicitly rather than
  // extending a range upper bound (which would swallow non-time functions).
  return (funcType >= FUNCTION_TYPE_MYSQL_CURDATE && funcType <= FUNCTION_TYPE_MYSQL_YEARWEEK) ||
         (funcType >= FUNCTION_TYPE_MYSQL_TIMESTAMPDIFF && funcType <= FUNCTION_TYPE_MYSQL_SUBTIME) ||
         (funcType >= FUNCTION_TYPE_MYSQL_GET_FORMAT && funcType <= FUNCTION_TYPE_MYSQL_SEC_TO_TIME) ||
         funcType == FUNCTION_TYPE_MYSQL_TIME_TO_SEC || funcType == FUNCTION_TYPE_MYSQL_CONVERT_TZ ||
         funcType == FUNCTION_TYPE_MYSQL_LAST_DAY ||
         funcType == FUNCTION_TYPE_MYSQL_TIMESTAMP || funcType == FUNCTION_TYPE_MYSQL_ADDDATE;
}

bool fmIsPseudoColumnFunc(int32_t funcId) { return isSpecificClassifyFunc(funcId, FUNC_MGT_PSEUDO_COLUMN_FUNC); }

bool fmIsScanPseudoColumnFunc(int32_t funcId) { return isSpecificClassifyFunc(funcId, FUNC_MGT_SCAN_PC_FUNC); }

bool fmIsWindowPseudoColumnFunc(int32_t funcId) { return isSpecificClassifyFunc(funcId, FUNC_MGT_WINDOW_PC_FUNC); }

bool fmIsWindowClauseFunc(int32_t funcId) { return fmIsAggFunc(funcId) || fmIsWindowPseudoColumnFunc(funcId); }

bool fmIsWindowIndefRowsFunc(int32_t funcId) { return fmIsVectorFunc(funcId) || fmIsWindowPseudoColumnFunc(funcId); }

bool fmIsStreamWindowClauseFunc(int32_t funcId) { return fmIsWindowClauseFunc(funcId) || fmIsPlaceHolderFunc(funcId); }

bool fmIsStreamVectorFunc(int32_t funcId) { return fmIsVectorFunc(funcId) || fmIsPlaceHolderFunc(funcId); }

bool fmIsIndefiniteRowsFunc(int32_t funcId) { return isSpecificClassifyFunc(funcId, FUNC_MGT_INDEFINITE_ROWS_FUNC); }

bool fmIsSpecialDataRequiredFunc(int32_t funcId) {
  return isSpecificClassifyFunc(funcId, FUNC_MGT_SPECIAL_DATA_REQUIRED);
}

bool fmIsDynamicScanOptimizedFunc(int32_t funcId) {
  return isSpecificClassifyFunc(funcId, FUNC_MGT_DYNAMIC_SCAN_OPTIMIZED);
}

bool fmIsMultiResFunc(int32_t funcId) { return isSpecificClassifyFunc(funcId, FUNC_MGT_MULTI_RES_FUNC); }

bool fmIsRepeatScanFunc(int32_t funcId) { return isSpecificClassifyFunc(funcId, FUNC_MGT_REPEAT_SCAN_FUNC); }

bool fmIsUserDefinedFunc(int32_t funcId) { return funcId > FUNC_UDF_ID_START; }

bool fmIsForbidFillFunc(int32_t funcId) { return isSpecificClassifyFunc(funcId, FUNC_MGT_FORBID_FILL_FUNC); }

bool fmIsIntervalInterpoFunc(int32_t funcId) { return isSpecificClassifyFunc(funcId, FUNC_MGT_INTERVAL_INTERPO_FUNC); }

bool fmIsSystemInfoFunc(int32_t funcId) { return isSpecificClassifyFunc(funcId, FUNC_MGT_SYSTEM_INFO_FUNC); }

bool fmIsImplicitTsFunc(int32_t funcId) { return isSpecificClassifyFunc(funcId, FUNC_MGT_IMPLICIT_TS_FUNC); }

bool fmIsClientPseudoColumnFunc(int32_t funcId) { return isSpecificClassifyFunc(funcId, FUNC_MGT_CLIENT_PC_FUNC); }

bool fmIsMultiRowsFunc(int32_t funcId) { return isSpecificClassifyFunc(funcId, FUNC_MGT_MULTI_ROWS_FUNC); }

static bool fmIsKeepOrderFuncId(int32_t funcId) { return isSpecificClassifyFunc(funcId, FUNC_MGT_KEEP_ORDER_FUNC); }

int32_t fmSampleSelectors(const char* value) {
  static const struct {
    const char* name;
    int32_t flag;
  } selectors[] = {
    {"first", SAMPLE_SELECT_FIRST}, {"last", SAMPLE_SELECT_LAST},
    {"min", SAMPLE_SELECT_MIN}, {"max", SAMPLE_SELECT_MAX},
    {"m4", SAMPLE_SELECT_M4}
  };
  if (!value) return SAMPLE_SELECT_INVALID;
  const char* start = varDataVal(value);
  const char* end = start + varDataLen(value);
  int32_t mask = 0;
  bool m4 = false;
  while (true) {
    const char* comma = memchr(start, ',', end - start);
    const char* stop = comma ? comma : end;
    while (start < stop && *start == ' ') ++start;
    while (stop > start && stop[-1] == ' ') --stop;
    size_t len = (size_t)(stop - start);
    int32_t flag = SAMPLE_SELECT_INVALID;
    for (size_t i = 0; i < tListLen(selectors); ++i) {
      if (len == strlen(selectors[i].name) &&
          strncasecmp(start, selectors[i].name, len) == 0) {
        flag = selectors[i].flag;
        break;
      }
    }
    if (flag == SAMPLE_SELECT_INVALID) return flag;
    if (mask && m4 != (flag == SAMPLE_SELECT_M4)) {
      return SAMPLE_SELECT_INVALID;
    }
    m4 = flag == SAMPLE_SELECT_M4;
    mask |= flag;
    if (!comma) return mask;
    start = comma + 1;
  }
}

bool fmIsSampleM4(const SFunctionNode* pFunc) {
  return pFunc->funcType == FUNCTION_TYPE_SAMPLE_M4;
}

bool fmIsKeepOrderFunc(SFunctionNode* pFunc) {
  if (pFunc->funcType == FUNCTION_TYPE_TOP || pFunc->funcType == FUNCTION_TYPE_BOTTOM ||
      pFunc->funcType == FUNCTION_TYPE_SAMPLE) {
    if (pFunc->pParameterList != NULL && pFunc->pParameterList->length >= 2) {
      SNode* pParam = nodesListGetNode(pFunc->pParameterList, 1);
      if (pParam != NULL && nodeType(pParam) == QUERY_NODE_VALUE) {
        SValueNode* pConst = (SValueNode*)pParam;
        if (pConst->datum.i == 1) {
          return true;
        }
      }
    }
    return false;
  }
  return fmIsKeepOrderFuncId(pFunc->funcId);
}

bool fmIsCumulativeFunc(int32_t funcId) { return isSpecificClassifyFunc(funcId, FUNC_MGT_CUMULATIVE_FUNC); }

bool fmIsCumulativeSqlWindowFunc(int32_t funcId) {
  return fmIsCumulativeFunc(funcId) && isSpecificClassifyFunc(funcId, FUNC_MGT_SQL_WINDOW_AGG_FUNC);
}

bool fmIsForbidSysTableFunc(int32_t funcId) { return isSpecificClassifyFunc(funcId, FUNC_MGT_FORBID_SYSTABLE_FUNC); }

bool fmIsInterpFunc(int32_t funcId) {
  if (funcId < 0 || funcId >= funcMgtBuiltinsNum) {
    return false;
  }
  return FUNCTION_TYPE_INTERP == funcMgtBuiltins[funcId].type;
}

bool fmIsInterpPseudoColumnFunc(int32_t funcId) { return isSpecificClassifyFunc(funcId, FUNC_MGT_INTERP_PC_FUNC); }

bool fmIsForecastFunc(int32_t funcId) {
  if (funcId < 0 || funcId >= funcMgtBuiltinsNum) {
    return false;
  }
  return FUNCTION_TYPE_FORECAST == funcMgtBuiltins[funcId].type;
}

bool fmIsAnalysisPseudoColumnFunc(int32_t funcId) { return isSpecificClassifyFunc(funcId, FUNC_MGT_ANALYTICS_PC_FUNC); }

bool fmIsImputationCorrelationFunc(int32_t funcId) {
  if (funcId < 0 || funcId >= funcMgtBuiltinsNum) {
    return false;
  }

  int32_t type = funcMgtBuiltins[funcId].type;
  return FUNCTION_TYPE_IMPUTATION == type || FUNCTION_TYPE_DTW == type || FUNCTION_TYPE_DTW_PATH == type ||
         FUNCTION_TYPE_TLCC == type;
}

bool fmIsLastRowFunc(int32_t funcId) {
  if (funcId < 0 || funcId >= funcMgtBuiltinsNum) {
    return false;
  }
  return FUNCTION_TYPE_LAST_ROW == funcMgtBuiltins[funcId].type;
}

bool fmIsLastFunc(int32_t funcId) {
  if (funcId < 0 || funcId >= funcMgtBuiltinsNum) {
    return false;
  }
  return FUNCTION_TYPE_LAST == funcMgtBuiltins[funcId].type;
}

bool fmIsNotNullOutputFunc(int32_t funcId) {
  if (funcId < 0 || funcId >= funcMgtBuiltinsNum) {
    return false;
  }
  return FUNCTION_TYPE_LAST == funcMgtBuiltins[funcId].type ||
         FUNCTION_TYPE_CACHE_LAST == funcMgtBuiltins[funcId].type ||
         FUNCTION_TYPE_LAST_PARTIAL == funcMgtBuiltins[funcId].type ||
         FUNCTION_TYPE_LAST_MERGE == funcMgtBuiltins[funcId].type ||
         FUNCTION_TYPE_FIRST == funcMgtBuiltins[funcId].type ||
         FUNCTION_TYPE_FIRST_PARTIAL == funcMgtBuiltins[funcId].type ||
         FUNCTION_TYPE_FIRST_MERGE == funcMgtBuiltins[funcId].type ||
         FUNCTION_TYPE_COUNT == funcMgtBuiltins[funcId].type ||
         FUNCTION_TYPE_HYPERLOGLOG == funcMgtBuiltins[funcId].type ||
         FUNCTION_TYPE_HYPERLOGLOG_PARTIAL == funcMgtBuiltins[funcId].type ||
         FUNCTION_TYPE_HYPERLOGLOG_MERGE == funcMgtBuiltins[funcId].type;
}

bool fmIsSelectValueFunc(int32_t funcId) {
  if (funcId < 0 || funcId >= funcMgtBuiltinsNum) {
    return false;
  }
  return FUNCTION_TYPE_SELECT_VALUE == funcMgtBuiltins[funcId].type;
}

bool fmIsGroupKeyFunc(int32_t funcId) {
  if (funcId < 0 || funcId >= funcMgtBuiltinsNum) {
    return false;
  }
  return FUNCTION_TYPE_GROUP_KEY == funcMgtBuiltins[funcId].type;
}

bool fmIsHasNullFunc(int32_t funcId) {
  if (funcId < 0 || funcId >= funcMgtBuiltinsNum) {
    return false;
  }
  return FUNCTION_TYPE_HAS_NULL == funcMgtBuiltins[funcId].type;
}

bool fmisSelectGroupConstValueFunc(int32_t funcId) {
  if (funcId < 0 || funcId >= funcMgtBuiltinsNum) {
    return false;
  }
  return FUNCTION_TYPE_GROUP_CONST_VALUE == funcMgtBuiltins[funcId].type;
}

bool fmIsElapsedFunc(int32_t funcId) {
  if (funcId < 0 || funcId >= funcMgtBuiltinsNum) {
    return false;
  }
  return FUNCTION_TYPE_ELAPSED == funcMgtBuiltins[funcId].type;
}

// True for the three last-observation-carried-forward (locf/step) time-weighted variants.
// Used to select rectangle (hold last value) integration and carry-forward window-boundary
// interpolation, as opposed to the default linear (trapezoid) behavior.
bool fmIsTwLocfFunc(int32_t funcId) {
  if (funcId < 0 || funcId >= funcMgtBuiltinsNum) {
    return false;
  }
  int32_t type = funcMgtBuiltins[funcId].type;
  return FUNCTION_TYPE_TWAVG_LOCF == type || FUNCTION_TYPE_TWSUM_LOCF == type ||
         FUNCTION_TYPE_TWVAR_LOCF == type;
}

bool fmIsBitDurationFunc(int32_t funcId) {
  if (funcId < 0 || funcId >= funcMgtBuiltinsNum) {
    return false;
  }
  return FUNCTION_TYPE_BIT_DURATION == funcMgtBuiltins[funcId].type;
}

bool fmBitDurationNeedsPrevRow(const SqlFunctionCtx* pCtx) {
  if (pCtx == NULL || !fmIsBitDurationFunc(pCtx->functionId)) {
    return false;
  }
  if (pCtx->param == NULL || pCtx->numOfParams <= 2 || pCtx->param[2].type != FUNC_PARAM_TYPE_VALUE) {
    return true;
  }
  return pCtx->param[2].param.i != BIT_DURATION_FLAG_TOTAL;
}

bool fmIsBlockDistFunc(int32_t funcId) {
  if (funcId < 0 || funcId >= funcMgtBuiltinsNum) {
    return false;
  }
  return FUNCTION_TYPE_BLOCK_DIST == funcMgtBuiltins[funcId].type;
}

bool fmIsDBUsageFunc(int32_t funcId) {
  if (funcId < 0 || funcId >= funcMgtBuiltinsNum) {
    return false;
  }
  return FUNCTION_TYPE_DB_USAGE == funcMgtBuiltins[funcId].type;
}

bool fmIsProcessByRowFunc(int32_t funcId) { return isSpecificClassifyFunc(funcId, FUNC_MGT_PROCESS_BY_ROW); }

bool fmIsDegradedTimelineRowOrderFunc(int32_t funcId) {
  return isSpecificClassifyFunc(funcId, FUNC_MGT_DEGRADED_TIMELINE_ROW_ORDER_FUNC);
}

bool fmIsVolatileFunc(int32_t funcId) { return isSpecificClassifyFunc(funcId, FUNC_MGT_VOLATILE_FUNC); }

bool fmIsNoPushdownFunc(int32_t funcId) { return isSpecificClassifyFunc(funcId, FUNC_MGT_NO_PUSHDOWN_FUNC); }

bool fmIsIgnoreNullFunc(int32_t funcId) { return isSpecificClassifyFunc(funcId, FUNC_MGT_IGNORE_NULL_FUNC); }

static bool fmIsSpecificClassifyFuncByName(const char* pFuncName, uint64_t classification) {
  int32_t funcId = fmGetFuncId(pFuncName);
  return isSpecificClassifyFunc(funcId, classification);
}

bool fmIsSqlWindowFunc(const char* pFuncName) {
  return fmIsSpecificClassifyFuncByName(pFuncName, FUNC_MGT_SQL_WINDOW_FUNC);
}

bool fmIsSqlWindowOrderRequiredFunc(const char* pFuncName) {
  return fmIsSpecificClassifyFuncByName(pFuncName, FUNC_MGT_SQL_WINDOW_ORDER_FUNC);
}

bool fmCanUseAsSqlWindowAgg(const char* pFuncName) {
  return fmIsSpecificClassifyFuncByName(pFuncName, FUNC_MGT_SQL_WINDOW_AGG_FUNC);
}

void fmFuncMgtDestroy() {
  taosWLockLatch(&functionInitLock);
  SHashObj* table = getFunctionNameHash();
  atomic_store_ptr((void**)&functionNameHash, NULL);
  taosHashCleanup(table);
  taosWUnLockLatch(&functionInitLock);
}

#ifdef BUILD_NO_CALL
int32_t fmSetNormalFunc(int32_t funcId, SFuncExecFuncs* pFpSet) {
  if (fmIsUserDefinedFunc(funcId) || funcId < 0 || funcId >= funcMgtBuiltinsNum) {
    return TSDB_CODE_FAILED;
  }
  pFpSet->process = funcMgtBuiltins[funcId].processFunc;
  return TSDB_CODE_SUCCESS;
}
#endif

// function has same input/output type
bool fmIsSameInOutType(int32_t funcId) {
  bool res = false;
  switch (funcMgtBuiltins[funcId].type) {
    case FUNCTION_TYPE_MAX:
    case FUNCTION_TYPE_MIN:
    case FUNCTION_TYPE_TOP:
    case FUNCTION_TYPE_BOTTOM:
    case FUNCTION_TYPE_FIRST:
    case FUNCTION_TYPE_LAST:
    case FUNCTION_TYPE_SAMPLE:
    case FUNCTION_TYPE_SAMPLE_M4:
    case FUNCTION_TYPE_TAIL:
    case FUNCTION_TYPE_UNIQUE:
      res = true;
      break;
    default:
      break;
  }
  return res;
}

bool fmIsConstantResFunc(SFunctionNode* pFunc) {
  SNode* pNode;
  FOREACH(pNode, pFunc->pParameterList) {
    if (nodeType(pNode) != QUERY_NODE_VALUE) {
      return false;
    }
  }
  return true;
}

bool fmIsSkipScanCheckFunc(int32_t funcId) { return isSpecificClassifyFunc(funcId, FUNC_MGT_SKIP_SCAN_CHECK_FUNC); }

bool fmIsPrimaryKeyFunc(int32_t funcId) { return isSpecificClassifyFunc(funcId, FUNC_MGT_PRIMARY_KEY_FUNC); }

bool fmIsPlaceHolderFunc(int32_t funcId) {return isSpecificClassifyFunc(funcId, FUNC_MGT_PLACE_HOLDER_FUNC); }

bool fmIsPlaceHolderFuncForExternalWin(int32_t funcId) {
  if (funcId < 0 || funcId >= funcMgtBuiltinsNum) {
    return false;
  }
  return (funcMgtBuiltins[funcId].type == FUNCTION_TYPE_WSTART || funcMgtBuiltins[funcId].type == FUNCTION_TYPE_WEND ||
          funcMgtBuiltins[funcId].type == FUNCTION_TYPE_WDURATION);
}

void getLastCacheDataType(SDataType* pType, int32_t pkBytes) {
  // TODO: do it later.
  pType->bytes = getFirstLastInfoSize(getMaxValueBytes(pType->type, pType->bytes), pkBytes) + VARSTR_HEADER_SIZE;
  pType->type = TSDB_DATA_TYPE_BINARY;
}

static int32_t getFuncInfo(SFunctionNode* pFunc) {
  char msg[128] = {0};
  return fmGetFuncInfo(pFunc, msg, sizeof(msg));
}

int32_t createFunction(const char* pName, SNodeList* pParameterList, SFunctionNode** ppFunc) {
  int32_t code = nodesMakeNode(QUERY_NODE_FUNCTION, (SNode**)ppFunc);
  if (NULL == *ppFunc) {
    return code;
  }
  (void)snprintf((*ppFunc)->functionName, sizeof((*ppFunc)->functionName), "%s", pName);
  (*ppFunc)->pParameterList = pParameterList;
  code = getFuncInfo((*ppFunc));
  if (TSDB_CODE_SUCCESS != code) {
    (*ppFunc)->pParameterList = NULL;
    nodesDestroyNode((SNode*)*ppFunc);
    *ppFunc = NULL;
    return code;
  }
  return code;
}

static void resetOutputChangedFunc(SFunctionNode *pFunc, const SFunctionNode* pSrcFunc) {
  if (funcMgtBuiltins[pFunc->funcId].type == FUNCTION_TYPE_LAST_MERGE) {
    pFunc->node.resType = pSrcFunc->node.resType;
    return;
  }
}

int32_t createFunctionWithSrcFunc(const char* pName, const SFunctionNode* pSrcFunc, SNodeList* pParameterList, SFunctionNode** ppFunc) {
  int32_t code = nodesMakeNode(QUERY_NODE_FUNCTION, (SNode**)ppFunc);
  if (NULL == *ppFunc) {
    return code;
  }

  (*ppFunc)->hasPk = pSrcFunc->hasPk;
  (*ppFunc)->ignoreResultRowCount = pSrcFunc->ignoreResultRowCount;
  (*ppFunc)->pkBytes = pSrcFunc->pkBytes;
  (*ppFunc)->pSrcFuncRef = pSrcFunc;
  // Preserve the time precision the source function was translated for so a derived
  // partial/merge function appends the same precision parameter.
  (*ppFunc)->node.resType.precision = pSrcFunc->node.resType.precision;

  (void)snprintf((*ppFunc)->functionName, sizeof((*ppFunc)->functionName), "%s", pName);
  (*ppFunc)->pParameterList = pParameterList;
  code = getFuncInfo((*ppFunc));
  if (TSDB_CODE_SUCCESS != code) {
    (*ppFunc)->pParameterList = NULL;
    nodesDestroyNode((SNode*)*ppFunc);
    *ppFunc = NULL;
    return code;
  }
  resetOutputChangedFunc(*ppFunc, pSrcFunc);
  (*ppFunc)->node.relatedTo = pSrcFunc->node.relatedTo;
  (*ppFunc)->node.bindExprID = pSrcFunc->node.bindExprID;
  return code;
}

static int32_t createColumnByFunc(const SFunctionNode* pFunc, SColumnNode** ppCol) {
  int32_t code = nodesMakeNode(QUERY_NODE_COLUMN, (SNode**)ppCol);
  if (NULL == *ppCol) {
    return code;
  }
  tstrncpy((*ppCol)->colName, pFunc->node.aliasName, TSDB_COL_NAME_LEN);
  (*ppCol)->node.resType = pFunc->node.resType;
  return TSDB_CODE_SUCCESS;
}

bool fmSupportsPartitionFirstAgg(int32_t funcId) {
  return isSpecificClassifyFunc(funcId, FUNC_MGT_PARTITION_FIRST_AGG) &&
         fmIsDistExecFunc(funcId);
}

bool fmIsDistExecFunc(int32_t funcId) {
  if (fmIsUserDefinedFunc(funcId)) {
    return false;
  }
  if (!fmIsVectorFunc(funcId)) {
    return true;
  }
  return (NULL != funcMgtBuiltins[funcId].pPartialFunc && NULL != funcMgtBuiltins[funcId].pMergeFunc);
}

static int32_t createPartialFunction(const SFunctionNode* pSrcFunc, SFunctionNode** pPartialFunc) {
  SNodeList* pParameterList = NULL;
  int32_t    code = nodesCloneList(pSrcFunc->pParameterList, &pParameterList);
  if (NULL == pParameterList) {
    return code;
  }
  code =
      createFunctionWithSrcFunc(funcMgtBuiltins[pSrcFunc->funcId].pPartialFunc, pSrcFunc, pParameterList, pPartialFunc);
  if (TSDB_CODE_SUCCESS != code) {
    nodesDestroyList(pParameterList);
    return code;
  }
  (*pPartialFunc)->hasOriginalFunc = true;
  (*pPartialFunc)->originalFuncId = pSrcFunc->hasOriginalFunc ? pSrcFunc->originalFuncId : pSrcFunc->funcId;
  (*pPartialFunc)->isDistinct = pSrcFunc->isDistinct;
  char name[TSDB_FUNC_NAME_LEN + TSDB_NAME_DELIMITER_LEN + TSDB_POINTER_PRINT_BYTES + 1] = {0};

  int32_t len = snprintf(name, sizeof(name), "%s.%p", (*pPartialFunc)->functionName, pSrcFunc);
  if (taosHashBinary(name, len, sizeof(name)) < 0) {
    return TSDB_CODE_FAILED;
  }
  tstrncpy((*pPartialFunc)->node.aliasName, name, TSDB_COL_NAME_LEN);
  return TSDB_CODE_SUCCESS;
}

static int32_t createMergeFuncPara(const SFunctionNode* pSrcFunc, const SFunctionNode* pPartialFunc,
                                   SNodeList** pParameterList) {
  SNode*  pRes = NULL;
  int32_t code = createColumnByFunc(pPartialFunc, (SColumnNode**)&pRes);
  if (TSDB_CODE_SUCCESS != code) {
    return code;
  }
  if (NULL != funcMgtBuiltins[pSrcFunc->funcId].createMergeParaFuc) {
    return funcMgtBuiltins[pSrcFunc->funcId].createMergeParaFuc(pSrcFunc->pParameterList, pRes, pParameterList);
  } else {
    return nodesListMakeStrictAppend(pParameterList, pRes);
  }
}

static int32_t createMidFunction(const SFunctionNode* pSrcFunc, const SFunctionNode* pPartialFunc,
                                 SFunctionNode** pMidFunc) {
  SNodeList*     pParameterList = NULL;
  SFunctionNode* pFunc = NULL;

  int32_t code = createMergeFuncPara(pSrcFunc, pPartialFunc, &pParameterList);
  if (TSDB_CODE_SUCCESS == code) {
    if(funcMgtBuiltins[pSrcFunc->funcId].pMiddleFunc != NULL){
      code = createFunctionWithSrcFunc(funcMgtBuiltins[pSrcFunc->funcId].pMiddleFunc, pSrcFunc, pParameterList, &pFunc);
    }else{
      code = createFunctionWithSrcFunc(funcMgtBuiltins[pSrcFunc->funcId].pMergeFunc, pSrcFunc, pParameterList, &pFunc);
    }
  }
  if (TSDB_CODE_SUCCESS == code) {
    tstrncpy(pFunc->node.aliasName, pPartialFunc->node.aliasName, TSDB_COL_NAME_LEN);
  }

  if (TSDB_CODE_SUCCESS == code) {
    *pMidFunc = pFunc;
  } else {
    nodesDestroyList(pParameterList);
  }
  return code;
}

static int32_t createMergeFunction(const SFunctionNode* pSrcFunc, const SFunctionNode* pPartialFunc,
                                   SFunctionNode** pMergeFunc) {
  SNodeList*     pParameterList = NULL;
  SFunctionNode* pFunc = NULL;

  int32_t code = createMergeFuncPara(pSrcFunc, pPartialFunc, &pParameterList);
  if (TSDB_CODE_SUCCESS == code) {
    code = createFunctionWithSrcFunc(funcMgtBuiltins[pSrcFunc->funcId].pMergeFunc, pSrcFunc, pParameterList, &pFunc);
  }
  if (TSDB_CODE_SUCCESS == code) {
    pFunc->hasOriginalFunc = true;
    pFunc->originalFuncId = pSrcFunc->hasOriginalFunc ? pSrcFunc->originalFuncId : pSrcFunc->funcId;
    // overwrite function restype set by translate function
    if (fmIsSameInOutType(pSrcFunc->funcId)) {
      pFunc->node.resType = pSrcFunc->node.resType;
    }
    tstrncpy(pFunc->node.aliasName, pSrcFunc->node.aliasName, TSDB_COL_NAME_LEN);
  }

  if (TSDB_CODE_SUCCESS == code) {
    *pMergeFunc = pFunc;
  } else {
    nodesDestroyList(pParameterList);
  }
  return code;
}

int32_t fmGetDistMethod(const SFunctionNode* pFunc, SFunctionNode** pPartialFunc, SFunctionNode** pMidFunc,
                        SFunctionNode** pMergeFunc) {
  if (!fmIsDistExecFunc(pFunc->funcId) || pFunc->isDistinct) {
    return TSDB_CODE_FAILED;
  }

  int32_t code = createPartialFunction(pFunc, pPartialFunc);
  if (TSDB_CODE_SUCCESS == code && pMidFunc) {
    code = createMidFunction(pFunc, *pPartialFunc, pMidFunc);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = createMergeFunction(pFunc, *pPartialFunc, pMergeFunc);
  }

  if (TSDB_CODE_SUCCESS != code) {
    nodesDestroyNode((SNode*)*pPartialFunc);
    if (pMidFunc) nodesDestroyNode((SNode*)*pMidFunc);
    nodesDestroyNode((SNode*)*pMergeFunc);
  }

  return code;
}

const char* fmGetFuncName(int32_t funcId) {
  if (fmIsUserDefinedFunc(funcId) || funcId < 0 || funcId >= funcMgtBuiltinsNum) {
    return "invalid function";
  }
  return funcMgtBuiltins[funcId].name;
}

/// @param [out] pStateFunc, not changed if error occured or no need to create state func
/// @retval 0 for succ, otherwise err occured
static int32_t fmCreateStateFunc(const SFunctionNode* pFunc, SFunctionNode** pStateFunc) {
  if (funcMgtBuiltins[pFunc->funcId].pStateFunc) {
    SNodeList* pParams = NULL;
    int32_t    code = nodesCloneList(pFunc->pParameterList, &pParams);
    if (!pParams) return code;
    code = createFunction(funcMgtBuiltins[pFunc->funcId].pStateFunc, pParams, pStateFunc);
    if (TSDB_CODE_SUCCESS != code) {
      nodesDestroyList(pParams);
      return code;
    }
    tstrncpy((*pStateFunc)->node.aliasName, pFunc->node.aliasName, TSDB_COL_NAME_LEN);
    tstrncpy((*pStateFunc)->node.userAlias, pFunc->node.userAlias, TSDB_COL_NAME_LEN);
  }
  return TSDB_CODE_SUCCESS;
}

bool fmIsTSMASupportedFunc(func_id_t funcId) { return isSpecificClassifyFunc(funcId, FUNC_MGT_TSMA_FUNC); }

bool fmIsRsmaSupportedFunc(func_id_t funcId) { return isSpecificClassifyFunc(funcId, FUNC_MGT_RSMA_FUNC); }

int32_t fmCreateStateFuncs(SNodeList* pFuncs) {
  int32_t code;
  SNode*  pNode;
  char    buf[128] = {0};
  FOREACH(pNode, pFuncs) {
    SFunctionNode* pFunc = (SFunctionNode*)pNode;
    code = fmGetFuncInfo(pFunc, buf, 128);
    if (code) break;
    if (fmIsTSMASupportedFunc(pFunc->funcId)) {
      SFunctionNode* pNewFunc = NULL;
      code = fmCreateStateFunc(pFunc, &pNewFunc);
      if (code) {
        // error
        break;
      } else if (!pNewFunc) {
        // no need state func
        continue;
      } else {
        REPLACE_NODE(pNewFunc);
        nodesDestroyNode(pNode);
      }
    }
  }
  return code;
}

static int32_t fmCreateStateMergeFunc(SFunctionNode* pFunc, SFunctionNode** pStateMergeFunc) {
  if (funcMgtBuiltins[pFunc->funcId].pMergeFunc) {
    SNodeList* pParams = NULL;
    int32_t    code = nodesCloneList(pFunc->pParameterList, &pParams);
    if (!pParams) return code;
    code = createFunctionWithSrcFunc(funcMgtBuiltins[pFunc->funcId].pMergeFunc, pFunc, pParams, pStateMergeFunc);
    if (TSDB_CODE_SUCCESS != code) {
      nodesDestroyList(pParams);
      return code;
    }
    tstrncpy((*pStateMergeFunc)->node.aliasName, pFunc->node.aliasName, TSDB_COL_NAME_LEN);
    tstrncpy((*pStateMergeFunc)->node.userAlias, pFunc->node.userAlias, TSDB_COL_NAME_LEN);
  }
  return TSDB_CODE_SUCCESS;
}

int32_t fmCreateStateMergeFuncs(SNodeList* pFuncs) {
  int32_t code;
  SNode*  pNode;
  char    buf[128] = {0};
  FOREACH(pNode, pFuncs) {
    SFunctionNode* pFunc = (SFunctionNode*)pNode;
    if (fmIsTSMASupportedFunc(pFunc->funcId)) {
      SFunctionNode* pNewFunc = NULL;
      code = fmCreateStateMergeFunc(pFunc, &pNewFunc);
      if (code) {
        // error
        break;
      } else if (!pNewFunc) {
        // no state merge func
        continue;
      } else {
        REPLACE_NODE(pNewFunc);
        nodesDestroyNode(pNode);
      }
    }
  }
  return code;
}

int32_t fmGetFuncId(const char* name) {
  SHashObj* table = getFunctionNameHash();
  if (table) {
    void* pVal = taosHashGet(table, name, strlen(name));
    if (NULL != pVal) {
      return *(int32_t*)pVal;
    }
    return -1;
  }
  for (int32_t i = 0; i < funcMgtBuiltinsNum; ++i) {
    if (0 == strcmp(funcMgtBuiltins[i].name, name)) {
      return i;
    }
  }
  return -1;
}

int32_t fmGetTwstartFuncId() {
  static int32_t twstartFuncId = -2;
  if (twstartFuncId < 0) {
    twstartFuncId = fmGetFuncId("_twstart");
  }
  return twstartFuncId;
}

int32_t fmGetTwendFuncId() {
  static int32_t twendFuncId = -2;
  if (twendFuncId < 0) {
    twendFuncId = fmGetFuncId("_twend");
  }
  return twendFuncId;
}

int32_t fmGetTwdurationFuncId() {
  static int32_t twdurationFuncId = -2;
  if (twdurationFuncId < 0) {
    twdurationFuncId = fmGetFuncId("_twduration");
  }
  return twdurationFuncId;
}

int32_t fmGetExternalWindowColumnFuncId() {
  static int32_t externalWindowColumnFuncId = -2;
  if (externalWindowColumnFuncId < 0) {
    externalWindowColumnFuncId = fmGetFuncId("_external_window_column");
  }
  return externalWindowColumnFuncId;
}

bool fmIsMyStateFunc(int32_t funcId, int32_t stateFuncId) {
  const SBuiltinFuncDefinition* pFunc = &funcMgtBuiltins[funcId];
  const SBuiltinFuncDefinition* pStateFunc = &funcMgtBuiltins[stateFuncId];
  if (!pFunc->pStateFunc) {
    return false;
  }
  if (strcmp(pFunc->pStateFunc, pStateFunc->name) == 0) return true;
  int32_t stateMergeFuncId = fmGetFuncId(pFunc->pStateFunc);
  if (stateMergeFuncId == -1) {
    return false;
  }
  const SBuiltinFuncDefinition* pStateMergeFunc = &funcMgtBuiltins[stateMergeFuncId];
  return strcmp(pStateFunc->name, pStateMergeFunc->pMergeFunc) == 0;
}

bool fmIsCountLikeFunc(int32_t funcId) {
  return isSpecificClassifyFunc(funcId, FUNC_MGT_COUNT_LIKE_FUNC);
}

bool fmIsRowTsOriginFunc(int32_t funcId) {
  if (funcId < 0 || funcId >= funcMgtBuiltinsNum) {
    return false;
  }
  return FUNCTION_TYPE_IROWTS_ORIGIN == funcMgtBuiltins[funcId].type;
}

bool fmIsGroupIdFunc(int32_t funcId) {
  if (funcId < 0 || funcId >= funcMgtBuiltinsNum) {
    return false;
  }
  return FUNCTION_TYPE_GROUP_ID == funcMgtBuiltins[funcId].type;
}

const void* fmGetExternalWindowColumnFuncVal(const SStreamRuntimeFuncInfo* pStreamRuntimeFuncInfo, int32_t index) {
  SSTriggerCalcParam *pParams = taosArrayGet(pStreamRuntimeFuncInfo->pStreamPesudoFuncVals, pStreamRuntimeFuncInfo->curIdx);
  if (pParams == NULL || pParams->pExternalWindowData == NULL || index < 0) {
    return NULL;
  }
  return taosArrayGet(pParams->pExternalWindowData, index);
}

const void* fmGetStreamPesudoFuncVal(int32_t funcId, const SStreamRuntimeFuncInfo* pStreamRuntimeFuncInfo) {
  if (funcId < 0 || funcId >= funcMgtBuiltinsNum || pStreamRuntimeFuncInfo == NULL) {
    return NULL;
  }
  int32_t type = funcMgtBuiltins[funcId].type;
  switch (type) {
    case FUNCTION_TYPE_TGRPID:
      return &pStreamRuntimeFuncInfo->groupId;
    case FUNCTION_TYPE_PLACEHOLDER_COLUMN:
      return pStreamRuntimeFuncInfo->pStreamPartColVals;
    case FUNCTION_TYPE_PLACEHOLDER_TBNAME:
      return pStreamRuntimeFuncInfo->pStreamPartColVals;
    case FUNCTION_TYPE_PLACEHOLDER_ROLLUP_TAG:
      return pStreamRuntimeFuncInfo->pStreamPartColVals;
    case FUNCTION_TYPE_PLACEHOLDER_ROLLUP_TBCOUNT:
      return &pStreamRuntimeFuncInfo->rollupTbCount;
    default:
      break;
  }

  SSTriggerCalcParam *pParams = taosArrayGet(pStreamRuntimeFuncInfo->pStreamPesudoFuncVals, pStreamRuntimeFuncInfo->curIdx);
  switch (type) {
    case FUNCTION_TYPE_TPREV_TS:
      return &pParams->prevTs;
    case FUNCTION_TYPE_TCURRENT_TS:
      return &pParams->currentTs;
    case FUNCTION_TYPE_TNEXT_TS:
      return &pParams->nextTs;
    case FUNCTION_TYPE_TWSTART:
      return &pParams->wstart;
    case FUNCTION_TYPE_TWEND:
      return &pParams->wend;
    case FUNCTION_TYPE_TPREV_WSTART:
      return &pParams->prevWstart;
    case FUNCTION_TYPE_TPREV_WEND:
      return &pParams->prevWend;
    case FUNCTION_TYPE_TWDURATION:
      return &pParams->wduration;
    case FUNCTION_TYPE_TWROWNUM:
      return &pParams->wrownum;
    case FUNCTION_TYPE_TEVENT_CONDITION_PATH:
      return pParams->eventConditionPath;
    case FUNCTION_TYPE_TPREV_LOCALTIME:
      return &pParams->prevLocalTime;
    case FUNCTION_TYPE_TLOCALTIME:
      return &pParams->triggerTime;
    case FUNCTION_TYPE_TNEXT_LOCALTIME:
      return &pParams->nextLocalTime;
    case FUNCTION_TYPE_TIDLESTART:
      return &pParams->idlestart;
    case FUNCTION_TYPE_TIDLEEND:
      return &pParams->idleend;
    default:
      break;
  }
  return NULL;
}

static int32_t fmGetWindowPlaceholderValue(int32_t funcId, const SStreamRuntimeFuncInfo* pInfo, int32_t layerIndex,
                                           const void** ppValue, bool* pIsNull) {
  if (ppValue == NULL || pIsNull == NULL) return TSDB_CODE_STREAM_INVALID_PLACE_HOLDER;
  *ppValue = NULL;
  *pIsNull = false;
  if (pInfo == NULL || funcId < 0 || funcId >= funcMgtBuiltinsNum || layerIndex < 0) {
    return TSDB_CODE_STREAM_INVALID_PLACE_HOLDER;
  }

  int64_t requiredMask = 0;
  bool    sliding = false;
  switch (funcMgtBuiltins[funcId].type) {
    case FUNCTION_TYPE_TPREV_TS:
      requiredMask = PLACE_HOLDER_PREV_TS;
      sliding = true;
      break;
    case FUNCTION_TYPE_TCURRENT_TS:
      requiredMask = PLACE_HOLDER_CURRENT_TS;
      sliding = true;
      break;
    case FUNCTION_TYPE_TNEXT_TS:
      requiredMask = PLACE_HOLDER_NEXT_TS;
      sliding = true;
      break;
    case FUNCTION_TYPE_TWSTART:
      requiredMask = PLACE_HOLDER_WSTART;
      break;
    case FUNCTION_TYPE_TWEND:
      requiredMask = PLACE_HOLDER_WEND;
      break;
    case FUNCTION_TYPE_TPREV_WSTART:
      requiredMask = PLACE_HOLDER_PREV_WSTART;
      break;
    case FUNCTION_TYPE_TPREV_WEND:
      requiredMask = PLACE_HOLDER_PREV_WEND;
      break;
    case FUNCTION_TYPE_TWDURATION:
      requiredMask = PLACE_HOLDER_WDURATION;
      break;
    case FUNCTION_TYPE_TWROWNUM:
      requiredMask = PLACE_HOLDER_WROWNUM;
      break;
    default:
      return TSDB_CODE_STREAM_INVALID_PLACE_HOLDER;
  }

  const SStreamAncestorParamContext* pMatch = NULL;
  if (tLookupStreamAncestorParam(pInfo->pAncestorContext, pInfo->groupId, pInfo->curIdx, &pMatch) !=
          TSDB_CODE_SUCCESS ||
      pMatch->pSnapshots == NULL || pMatch->pSnapshots->elemSize != sizeof(SWindowAncestorSnapshot)) {
    return TSDB_CODE_STREAM_INVALID_PLACE_HOLDER;
  }

  const int32_t snapshotCount = taosArrayGetSize(pMatch->pSnapshots);
  if (layerIndex > snapshotCount) return TSDB_CODE_STREAM_INVALID_PLACE_HOLDER;
  if (layerIndex == snapshotCount) {
    const int32_t type = funcMgtBuiltins[funcId].type;
    if (type == FUNCTION_TYPE_TPREV_WSTART || type == FUNCTION_TYPE_TPREV_WEND) {
      const SSTriggerCalcParam* pParam = taosArrayGet(pInfo->pStreamPesudoFuncVals, pInfo->curIdx);
      if (pParam == NULL) return TSDB_CODE_STREAM_INVALID_PLACE_HOLDER;
      *pIsNull = !pParam->hasPrevWindow;
    }
    *ppValue = fmGetStreamPesudoFuncVal(funcId, pInfo);
    return *ppValue == NULL ? TSDB_CODE_STREAM_INVALID_PLACE_HOLDER : TSDB_CODE_SUCCESS;
  }

  const SWindowAncestorSnapshot* pSnapshot = taosArrayGet(pMatch->pSnapshots, layerIndex);
  if (pSnapshot == NULL || pSnapshot->layerIndex != layerIndex ||
      !BIT_FLAG_TEST_MASK(pSnapshot->placeholderMask, requiredMask)) {
    return TSDB_CODE_STREAM_INVALID_PLACE_HOLDER;
  }
  if (sliding) {
    if (pSnapshot->triggerType != WINDOW_TYPE_INTERVAL) return TSDB_CODE_STREAM_INVALID_PLACE_HOLDER;
  } else if (pSnapshot->triggerType != WINDOW_TYPE_INTERVAL && pSnapshot->triggerType != WINDOW_TYPE_SESSION &&
             pSnapshot->triggerType != WINDOW_TYPE_STATE && pSnapshot->triggerType != WINDOW_TYPE_EVENT &&
             pSnapshot->triggerType != WINDOW_TYPE_COUNT) {
    return TSDB_CODE_STREAM_INVALID_PLACE_HOLDER;
  }

  switch (funcMgtBuiltins[funcId].type) {
    case FUNCTION_TYPE_TPREV_TS:
      *ppValue = &pSnapshot->values.sliding.prevTs;
      break;
    case FUNCTION_TYPE_TCURRENT_TS:
      *ppValue = &pSnapshot->values.sliding.currentTs;
      break;
    case FUNCTION_TYPE_TNEXT_TS:
      *ppValue = &pSnapshot->values.sliding.nextTs;
      break;
    case FUNCTION_TYPE_TWSTART:
      *ppValue = &pSnapshot->values.window.start;
      break;
    case FUNCTION_TYPE_TWEND:
      *ppValue = &pSnapshot->values.window.end;
      break;
    case FUNCTION_TYPE_TPREV_WSTART:
      *pIsNull = !pSnapshot->values.window.hasPrevWindow;
      *ppValue = &pSnapshot->values.window.prevStart;
      break;
    case FUNCTION_TYPE_TPREV_WEND:
      *pIsNull = !pSnapshot->values.window.hasPrevWindow;
      *ppValue = &pSnapshot->values.window.prevEnd;
      break;
    case FUNCTION_TYPE_TWDURATION:
      *ppValue = &pSnapshot->values.window.duration;
      break;
    case FUNCTION_TYPE_TWROWNUM:
      *ppValue = &pSnapshot->values.window.rownum;
      break;
    default:
      return TSDB_CODE_STREAM_INVALID_PLACE_HOLDER;
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t fmSetRollupTagValue(SValueNode* pNode, SArray* pVals) {
  SStreamGroupValue* pValue = taosArrayGet(pVals, 0);
  if (pValue == NULL) {
    uError("failed to set rollup tag, invalid group column value");
    return TSDB_CODE_INTERNAL_ERROR;
  }

  if (pValue->isNull) {
    pNode->isNull = true;
    return TSDB_CODE_SUCCESS;
  }

  if (pValue->data.type != pNode->node.resType.type) {
    uError("failed to set rollup tag, source type:%d mismatch result type:%d", pValue->data.type,
           pNode->node.resType.type);
    return TSDB_CODE_INTERNAL_ERROR;
  }

  const char* pLeaf = NULL;
  int32_t     leafLen = 0;
  int32_t     code = tGetStreamRollupGroupLeaf(pValue, &pLeaf, &leafLen);
  if (code != TSDB_CODE_SUCCESS) {
    uError("failed to set rollup tag, invalid source type:%d, data length:%d", pValue->data.type, pValue->data.nData);
    return TSDB_CODE_INTERNAL_ERROR;
  }

  int32_t bufSize = leafLen + VARSTR_HEADER_SIZE;
  char*   tmp = taosMemoryCalloc(1, bufSize);
  if (tmp == NULL) {
    return terrno;
  }

  if (leafLen > 0) {
    (void)memcpy(varDataVal(tmp), pLeaf, leafLen);
  }

  taosMemFree(pNode->datum.p);
  pNode->datum.p = tmp;
  varDataSetLen(pNode->datum.p, leafLen);
  pNode->isNull = false;
  return TSDB_CODE_SUCCESS;
}

bool fmIsStreamPesudoColVal(int32_t funcId) {
  if (funcId < 0 || funcId >= funcMgtBuiltinsNum) {
    return false;
  }
  return funcMgtBuiltins[funcId].type == FUNCTION_TYPE_PLACEHOLDER_COLUMN ||
         funcMgtBuiltins[funcId].type == FUNCTION_TYPE_PLACEHOLDER_TBNAME ||
         funcMgtBuiltins[funcId].type == FUNCTION_TYPE_PLACEHOLDER_ROLLUP_TAG;
}

bool fmIsStreamTagPartitionEquality(const SOperatorNode* pOp) {
  if (pOp->opType != OP_TYPE_EQUAL && pOp->opType != OP_TYPE_NULL_SAFE_EQUAL) return false;
  const SNode* pColumn = nodeType(pOp->pLeft) == QUERY_NODE_COLUMN ? pOp->pLeft : pOp->pRight;
  const SNode* pOther = pColumn == pOp->pLeft ? pOp->pRight : pOp->pLeft;
  return nodeType(pColumn) == QUERY_NODE_COLUMN && ((const SColumnNode*)pColumn)->colType == COLUMN_TYPE_TAG &&
         nodeType(pOther) == QUERY_NODE_FUNCTION &&
         ((const SFunctionNode*)pOther)->funcType == FUNCTION_TYPE_PLACEHOLDER_COLUMN;
}

int32_t fmGetStreamPesudoFuncEnv(int32_t funcId, SNodeList* pParamNodes, SFuncExecEnv *pEnv) {
  if (NULL == pParamNodes || pParamNodes->length < 1) {
    uError("invalid stream pesudo func param list %p", pParamNodes);
    return TSDB_CODE_INTERNAL_ERROR;
  }

  int32_t firstParamType = nodeType(nodesListGetNode(pParamNodes, 0));
  if (QUERY_NODE_VALUE != firstParamType) {
    uError("invalid stream pesudo func first param type %d", firstParamType);
    return TSDB_CODE_INTERNAL_ERROR;
  }

  SValueNode* pResDesc = (SValueNode*)nodesListGetNode(pParamNodes, 0);
  pEnv->calcMemSize = pResDesc->node.resType.bytes;

  return TSDB_CODE_SUCCESS;
}


int32_t fmSetStreamPseudoFuncParamVal(int32_t funcId, SNodeList* pParamNodes, const SStreamRuntimeFuncInfo* pStreamRuntimeInfo) {
  if (funcId < 0 || funcId >= funcMgtBuiltinsNum) {
    uError("invalid stream pseudo function id:%d", funcId);
    return TSDB_CODE_INTERNAL_ERROR;
  }
  if (pParamNodes == NULL) {
    uError("missing parameter nodes for stream pseudo function id:%d", funcId);
    return TSDB_CODE_INTERNAL_ERROR;
  }
  if (pStreamRuntimeInfo == NULL) {
    uError("missing runtime info for stream pseudo function id:%d", funcId);
    return TSDB_CODE_INTERNAL_ERROR;
  }
  int32_t code = 0;
  SArray *pVals1 = NULL;
  SNode* pFirstParam = nodesListGetNode(pParamNodes, 0);
  if (pFirstParam == NULL) {
    uError("missing first parameter for stream pseudo function id:%d", funcId);
    return TSDB_CODE_INTERNAL_ERROR;
  }
  if (nodeType(pFirstParam) != QUERY_NODE_VALUE) {
    uError("invalid param node type: %d for func: %d", nodeType(pFirstParam), funcId);
    return TSDB_CODE_INTERNAL_ERROR;
  }

  int32_t t = funcMgtBuiltins[funcId].type;
  uDebug("set stream pseudo func param val, functype: %d, pStreamRuntimeInfo: %p", t, pStreamRuntimeInfo);
  if (FUNCTION_TYPE_TGRPID == t) {
    const int64_t* pVal = (const int64_t*)fmGetStreamPesudoFuncVal(funcId, pStreamRuntimeInfo);
    if (pVal == NULL) {
      return TSDB_CODE_INTERNAL_ERROR;
    }
    SValue v = {0};
    v.type = TSDB_DATA_TYPE_BIGINT;
    v.val = *pVal;
    
    code = nodesSetValueNodeValue((SValueNode*)pFirstParam, VALUE_GET_DATUM(&v, pFirstParam->type));
    if (code != 0) {
      uError("failed to set value node value: %s", tstrerror(code));
      return code;
    }
  } else if (FUNCTION_TYPE_PLACEHOLDER_COLUMN == t) {
    SNode* pSecondParam = nodesListGetNode(pParamNodes, 1);
    if (pSecondParam == NULL || nodeType(pSecondParam) != QUERY_NODE_VALUE) {
      uError("invalid second param node for func: %d", funcId);
      return TSDB_CODE_INTERNAL_ERROR;
    }
    SArray* pVal = (SArray*)fmGetStreamPesudoFuncVal(funcId, pStreamRuntimeInfo);
    if (pVal == NULL) {
      return TSDB_CODE_INTERNAL_ERROR;
    }
    int32_t idx = ((SValueNode*)pSecondParam)->datum.i;
    if (idx - 1 < 0 || idx - 1 >= taosArrayGetSize(pVal)) {
      uError("invalid idx: %d for func: %d, should be in [1, %d]", idx, funcId, (int32_t)taosArrayGetSize(pVal));
      return TSDB_CODE_INTERNAL_ERROR;
    }
    SStreamGroupValue* pValue = taosArrayGet(pVal, idx - 1);
    if (pValue == NULL) {
      uError("invalid idx: %d for func: %d, should be in [1, %d]", idx, funcId, (int32_t)taosArrayGetSize(pVal));
      return TSDB_CODE_INTERNAL_ERROR;
    }
    if (!pValue->isNull){
      if (pValue->data.type != ((SValueNode*)pFirstParam)->node.resType.type){
        uError("invalid value type: %d for func: %d, should be: %d", pValue->data.type, funcId, ((SValueNode*)pFirstParam)->node.resType.type);
        return TSDB_CODE_INTERNAL_ERROR;
      }
      if (IS_VAR_DATA_TYPE(((SValueNode*)pFirstParam)->node.resType.type)) {
        char* tmp = taosMemoryCalloc(1, pValue->data.nData + VARSTR_HEADER_SIZE); 
        if (tmp == NULL) {
          return TSDB_CODE_OUT_OF_MEMORY;
        }
        taosMemoryFree(((SValueNode*)pFirstParam)->datum.p);
        ((SValueNode*)pFirstParam)->datum.p = tmp;
        if (pValue->data.nData > 0) {
          memcpy(varDataVal(((SValueNode*)pFirstParam)->datum.p), pValue->data.pData, pValue->data.nData);
        }
        varDataLen(((SValueNode*)pFirstParam)->datum.p) = pValue->data.nData;
      } else {
        code = nodesSetValueNodeValue((SValueNode*)pFirstParam, VALUE_GET_DATUM(&pValue->data, pValue->data.type));
      }
    }
    ((SValueNode*)pFirstParam)->isNull = pValue->isNull;
  } else if (FUNCTION_TYPE_PLACEHOLDER_ROLLUP_TAG == t) {
    SArray* pVal = (SArray*)fmGetStreamPesudoFuncVal(funcId, pStreamRuntimeInfo);
    if (pVal == NULL) {
      return TSDB_CODE_INTERNAL_ERROR;
    }
    code = fmSetRollupTagValue((SValueNode*)pFirstParam, pVal);
    if (code != 0) {
      return code;
    }
  } else if (FUNCTION_TYPE_PLACEHOLDER_ROLLUP_TBCOUNT == t) {
    const int32_t* pVal = (const int32_t*)fmGetStreamPesudoFuncVal(funcId, pStreamRuntimeInfo);
    if (pVal == NULL) {
      uError("failed to set stream pseudo func param val, NULL val for funcId: %d", funcId);
      return TSDB_CODE_INTERNAL_ERROR;
    }

    code = nodesSetValueNodeValue((SValueNode*)pFirstParam, (void*)pVal);
    if (code != 0) {
      uError("failed to set value node value: %s", tstrerror(code));
      return code;
    }
  } else if (FUNCTION_TYPE_PLACEHOLDER_TBNAME == t) {
    SArray* pVal = (SArray*)fmGetStreamPesudoFuncVal(funcId, pStreamRuntimeInfo);
    if (pVal == NULL) {
      return TSDB_CODE_INTERNAL_ERROR;
    }
    for (int32_t i = 0; i < taosArrayGetSize(pVal); ++i) {
      SStreamGroupValue* pValue = taosArrayGet(pVal, i);
      if (pValue != NULL && pValue->isTbname) {
        taosMemoryFreeClear(((SValueNode*)pFirstParam)->datum.p);
        ((SValueNode*)pFirstParam)->datum.p = taosMemoryCalloc(pValue->data.nData + VARSTR_HEADER_SIZE, 1);
        if (NULL == ((SValueNode*)pFirstParam)->datum.p ) {
          return terrno;
        }

        (void)memcpy(varDataVal(((SValueNode*)pFirstParam)->datum.p), pValue->data.pData, pValue->data.nData);
        varDataLen(((SValueNode*)pFirstParam)->datum.p) = pValue->data.nData;
        break;
      }
    }
  } else if (FUNCTION_TYPE_TEVENT_CONDITION_PATH == t) {
    SValueNode* pFirstVal = (SValueNode*)pFirstParam;
    if (!IS_VAR_DATA_TYPE(pFirstVal->node.resType.type)) {
      uError("invalid value type: %d for func: %d, should be varstr", pFirstVal->node.resType.type, funcId);
      return TSDB_CODE_INTERNAL_ERROR;
    }

    const char* path = (const char*)fmGetStreamPesudoFuncVal(funcId, pStreamRuntimeInfo);
    if (path == NULL) {
      path = "";
    }
    int32_t pathLen = (int32_t)strlen(path);
    char*   buf = taosMemoryCalloc(1, pathLen + VARSTR_HEADER_SIZE);
    if (buf == NULL) {
      return terrno;
    }
    if (pathLen > 0) {
      memcpy(varDataVal(buf), path, pathLen);
    }
    varDataSetLen(buf, pathLen);
    taosMemoryFreeClear(pFirstVal->datum.p);
    pFirstVal->datum.p = buf;
    pFirstVal->isNull = false;
  } else if (FUNCTION_TYPE_EXTERNAL_WINDOW_COLUMN == t) {
    if (NULL == pParamNodes || LIST_LENGTH(pParamNodes) < 2) {
      uError("invalid stream external window column param list %p, len: %d", pParamNodes,
             pParamNodes ? LIST_LENGTH(pParamNodes) : 0);
      return TSDB_CODE_INTERNAL_ERROR;
    }

    SNode* pParamNode = nodesListGetNode(pParamNodes, 1);
    if (NULL == pParamNode || QUERY_NODE_VALUE != nodeType(pParamNode)) {
      uError("invalid stream external window column param node %p type %d for func: %d", pParamNode,
             pParamNode ? nodeType(pParamNode) : -1, funcId);
      return TSDB_CODE_INTERNAL_ERROR;
    }

    const SStreamGroupValue* pVal =
        fmGetExternalWindowColumnFuncVal(pStreamRuntimeInfo, ((SValueNode*)pParamNode)->placeholderNo);
    if (!pVal) {
      uError("failed to set stream pseudo func param val, NULL val for funcId: %d", funcId);
      return TSDB_CODE_INTERNAL_ERROR;
    }
    if (pVal->isNull) {
      ((SValueNode*)pFirstParam)->isNull = true;
    } else {
      ((SValueNode*)pFirstParam)->isNull = false;
      if (IS_VAR_DATA_TYPE(pVal->data.type)) {
        // pVal->data.pData already includes the VARSTR header from colDataGetData,
        // so copy it directly as datum.p expects VARSTR format [header][raw data].
        char* tmp = taosMemoryMalloc(pVal->data.nData);
        if (tmp == NULL) {
          return TSDB_CODE_OUT_OF_MEMORY;
        }
        taosMemoryFree(((SValueNode*)pFirstParam)->datum.p);
        ((SValueNode*)pFirstParam)->datum.p = tmp;
        memcpy(tmp, pVal->data.pData, pVal->data.nData);
      } else {
        code = nodesSetValueNodeValue((SValueNode*)pFirstParam, (void*)&pVal->data.val);
      }
    }
    if (code != 0) {
      uError("failed to set value node value: %s", tstrerror(code));
      return code;
    }
  } else if (LIST_LENGTH(pParamNodes) == 1) {
    // twstart, twend, tpre_wstart, tpre_wend
    SSTriggerCalcParam* pParams =
        taosArrayGet(pStreamRuntimeInfo->pStreamPesudoFuncVals, pStreamRuntimeInfo->curIdx);
    if (pParams == NULL) {
      uError("failed to set stream pseudo func param val, missing calc param for funcId: %d", funcId);
      return TSDB_CODE_INTERNAL_ERROR;
    }
    const void* pVal = fmGetStreamPesudoFuncVal(funcId, pStreamRuntimeInfo);
    if (!pVal) {
      uError("failed to set stream pseudo func param val, NULL val for funcId: %d", funcId);
      return TSDB_CODE_INTERNAL_ERROR;
    }
    if ((t == FUNCTION_TYPE_TPREV_WSTART || t == FUNCTION_TYPE_TPREV_WEND) && !pParams->hasPrevWindow) {
      ((SValueNode*)pFirstParam)->isNull = true;
      return TSDB_CODE_SUCCESS;
    }
    ((SValueNode*)pFirstParam)->isNull = false;
    code = nodesSetValueNodeValue((SValueNode*)pFirstParam, (void*)pVal);
    if (code != 0) {
      uError("failed to set value node value: %s", tstrerror(code));
      return code;
    }
  } else if (LIST_LENGTH(pParamNodes) == 2) {
    SNode* pSecondParam = nodesListGetNode(pParamNodes, 1);
    if (pSecondParam == NULL || nodeType(pSecondParam) != QUERY_NODE_VALUE ||
        ((SValueNode*)pSecondParam)->node.resType.type != TSDB_DATA_TYPE_INT) {
      return TSDB_CODE_STREAM_INVALID_PLACE_HOLDER;
    }
    const void* pVal = NULL;
    bool        isNull = false;
    code =
        fmGetWindowPlaceholderValue(funcId, pStreamRuntimeInfo, ((SValueNode*)pSecondParam)->datum.i, &pVal, &isNull);
    if (code != TSDB_CODE_SUCCESS) return code;
    ((SValueNode*)pFirstParam)->isNull = isNull;
    if (isNull) return TSDB_CODE_SUCCESS;
    code = nodesSetValueNodeValue((SValueNode*)pFirstParam, (void*)pVal);
    if (code != TSDB_CODE_SUCCESS) {
      uError("failed to set value node value: %s", tstrerror(code));
      return code;
    }
  } else {
    uError("invalid placeholder function type: %d", t);
    return TSDB_CODE_INTERNAL_ERROR;
  }

  return code;
}
// --- FQ push-down capability bitmap lookup ---
// Returns the uint32_t bitmap from funcMgtBuiltins[funcId].fqPushCap.
// UDFs (funcId > FUNC_UDF_ID_START) and out-of-range ids return FQ_CAP_NONE.
uint32_t fqFuncCapBitmap(int32_t funcId) {
  if (fmIsUserDefinedFunc(funcId) || funcId < 0 || funcId >= funcMgtBuiltinsNum) {
    return FQ_CAP_NONE;
  }
  return funcMgtBuiltins[funcId].fqPushCap;
}

uint32_t fqFuncArg0NcharCapBitmap(int32_t funcId) {
  if (fmIsUserDefinedFunc(funcId) || funcId < 0 || funcId >= funcMgtBuiltinsNum) {
    return FQ_CAP_NONE;
  }

  return funcMgtBuiltins[funcId].fqArg0NcharPushCapSet ? funcMgtBuiltins[funcId].fqArg0NcharPushCap
                                                       : funcMgtBuiltins[funcId].fqPushCap;
}

bool fqFuncIsPushable(int32_t funcId, int32_t dialect,
                      const SExtCapSessionOverlay* pOverlay) {
  uint32_t cap = fqFuncCapBitmap(funcId);
  uint32_t bit = fqDialectBit(dialect);
  if (bit == 0) return false;

  // Session-level override: high half (bits 16-31) disables the corresponding dialect.
  if (pOverlay != NULL) {
    uint32_t sessionDisable = (uint32_t)(cap >> FQ_CAP_SESSION_SHIFT);
    if (sessionDisable & bit) return false;
  }

  return (cap & bit) != 0;
}

bool fqFuncArg0NcharIsPushable(int32_t funcId, int32_t dialect,
                               const SExtCapSessionOverlay* pOverlay) {
  uint32_t cap = fqFuncArg0NcharCapBitmap(funcId);
  uint32_t bit = fqDialectBit(dialect);
  if (bit == 0) return false;

  if (pOverlay != NULL) {
    uint32_t sessionDisable = (uint32_t)(cap >> FQ_CAP_SESSION_SHIFT);
    if (sessionDisable & bit) return false;
  }

  return (cap & bit) != 0;
}

bool fqFuncSubCapIsPushable(int32_t funcId, int32_t subCapShift, int32_t dialect,
                             const SExtCapSessionOverlay* pOverlay) {
  uint32_t cap = fqFuncCapBitmap(funcId);
  uint32_t bit = fqDialectBit(dialect);
  if (bit == 0) return false;

  /* The sub-capability band (bits 3-5, session band 19-21) is derived from the
   * first three dialects only. SQL Server, Oracle and InfluxDB 1.8 sit
   * outside that band and have no shift-derived sub-capability; deriving one
   * for them would read an unrelated capability bit. */
  if (dialect == EXT_SQL_DIALECT_SQLSERVER || dialect == EXT_SQL_DIALECT_ORACLE ||
      dialect == EXT_SQL_DIALECT_INFLUXDB_1_8) {
    return false;
  }

  // Default band for the sub-capability (low half, bits subCapShift..subCapShift+2).
  uint32_t subDefault = (uint32_t)(cap >> subCapShift);

  // Session-override band sits in the high half at the same relative position:
  // (subCapShift + FQ_CAP_SESSION_SHIFT).
  if (pOverlay != NULL) {
    uint32_t subSession = (uint32_t)(cap >> (subCapShift + FQ_CAP_SESSION_SHIFT));
    if (subSession & bit) return false;
  }

  return (subDefault & bit) != 0;
}
