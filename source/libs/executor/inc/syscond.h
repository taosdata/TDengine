#ifndef _TD_SYS_COND_H_
#define _TD_SYS_COND_H_

#include "filter.h"
#include "nodes.h"
#include "os.h"
#include "querynodes.h"
#include "scalar.h"
#include "systable.h"
#include "tcompare.h"

#ifdef __cplusplus
extern "C" {
#endif

typedef struct SSysCondUnit {
  int32_t       colId;       // schema index + 1
  int8_t        colType;
  EOperatorType opType;      // EQUAL / LIKE / LOWER_THAN ... / IN
  void         *operand;     // single-value ops: converted value in colType representation
  SHashObj     *operandSet;  // IN: set built by scalarGenerateSetFromList
  __compar_fn_t cmpFn;       // getComparFunc(colType, opType)
  SArray       *values;      // EQUAL/IN on string columns: NUL-terminated copies
} SSysCondUnit;

typedef struct SSysTableCond {
  const SSysTableMeta *pMeta;
  SSysCondUnit       *units;
  int32_t             nUnits;
  int32_t             cap;
} SSysTableCond;

typedef struct SSysCondColMap {
  int32_t table_name;
  int32_t stable_name;
  int32_t type;
  int32_t uid;
  int32_t ttl;
  int32_t create_time;
  int32_t db_name;
  int32_t vgroup_id;
  int32_t tag_name;
  int32_t tag_type;
  int32_t col_name;
  int32_t col_type;
  int32_t col_id;
  int32_t col_source;
  int32_t table_type;
  int32_t virtual_table_name;
  int32_t virtual_stable_name;
  int32_t virtual_db_name;
  int32_t virtual_col_name;
} SSysCondColMap;

// Extract top-level AND conjuncts. scalarMode == true: extract nothing, because the
// block-level filter evaluates through scalarCalculate instead of filter units.
int32_t sysCondExtract(SNode *pCondition, const SSysTableMeta *pMeta, bool scalarMode, SSysTableCond *pCond);
// True when the block-level filter could keep a row carrying this value.
bool sysCondKeep(const SSysTableCond *pCond, int32_t colId, const void *val);
bool sysCondHasCol(const SSysTableCond *pCond, int32_t colId);
int32_t sysCondColId(const SSysTableCond *pCond, const char *colName);
void sysCondResolveCols(const SSysTableCond *pCond, SSysCondColMap *pMap);

// Exactly one EQUAL unit on colId with a string operand: copy it (NUL-terminated).
bool sysCondGetEqString(const SSysTableCond *pCond, int32_t colId, char *out, int32_t outLen);
// Exactly one EQUAL unit on colId with a signed integer operand.
bool sysCondGetEqInt64(const SSysTableCond *pCond, int32_t colId, int64_t *out);
// All string values of EQUAL/IN units on colId. Caller destroys with
// taosArrayDestroyEx(p, sysCondNameValueFree). NULL when a non-name unit exists.
SArray *sysCondGetNameList(const SSysTableCond *pCond, int32_t colId);

void sysCondNameValueFree(void *p);   // array element address (taosArrayDestroyEx)
void sysCondNameFreeDirect(void *p);  // stored pointer (taosArrayRemoveP)
void sysCondDestroy(SSysTableCond *pCond);

#ifdef __cplusplus
}
#endif

#endif
