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

#ifdef _WIN32
#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN
#endif
#include <winsock2.h>
#endif

#include <gtest/gtest.h>
#include <iostream>

#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wwrite-strings"
#pragma GCC diagnostic ignored "-Wunused-function"
#pragma GCC diagnostic ignored "-Wunused-variable"
#pragma GCC diagnostic ignored "-Wsign-compare"
#pragma GCC diagnostic ignored "-Wformat"
#include <addr_any.h>


#include "os.h"

#include "executor.h"
#include "executorInt.h"
#include "function.h"
#include "operator.h"
#include "taos.h"
#include "tdatablock.h"
#include "tdef.h"
#include "tvariant.h"
#include "stub.h"
#include "querytask.h"
#include "functionMgt.h"
#include "ttime.h"
#include "scheduler.h"

namespace {

// Keep the fuzz-style plan test within the CI per-test timeout while retaining broad random coverage.
#define QPT_MAX_LOOP          512
#define QPT_MAX_LEVEL_SUBPLAN_NUM 10
#define QPT_MAX_SUBPLAN_LEVEL 2
#define QPT_MAX_SUBPLAN_GROUP 5
#define QPT_MAX_WHEN_THEN_NUM 10
#define QPT_MAX_NODE_LEVEL    5
#define QPT_MAX_STRING_LEN    1048576
#define QPT_MAX_FUNC_PARAM    5
#define QPT_MAX_LOGIC_PARAM   5
#define QPT_MAX_NODE_LIST_NUM 5
#define QPT_DEFAULT_VNODE_NUM 5
#define QPT_MAX_DS_SRC_NUM    10
#define QPT_MAX_ORDER_BY_NUM  10
#define QPT_MAX_COLUMN_NUM    6 //8192

#define QPT_QUERY_NODE_COL    10000

typedef enum {
  QPT_NODE_COLUMN,
  QPT_NODE_EXPR,
  QPT_NODE_FUNCTION,
  QPT_NODE_VALUE,
  QPT_NODE_SUBPLAN,
  QPT_NODE_MAX_VALUE
} QPT_NODE_TYPE;

enum {
  QPT_PLAN_PHYSIC = 1,
  QPT_PLAN_SINK,
  QPT_PLAN_SUBPLAN,
  QPT_PLAN_PLAN
};

typedef SNode* (*planBuildFunc)(int32_t);


typedef struct {
  ENodeType type;
  void*     param;
} SQPTNodeParam;

typedef struct {
  bool           singlePhysiNode;
  uint64_t       queryId;
  uint64_t       taskId;
  int32_t        subplanMaxLevel;
  int32_t        subplanType[QPT_MAX_SUBPLAN_LEVEL];
  int32_t        subplanIdx[QPT_MAX_SUBPLAN_LEVEL];
  int32_t        physiNodeParamNum;
  SQPTNodeParam* physicNodeParam;
} SQPTPlanParam;

typedef struct {
  uint8_t precision;
  char    dbName[TSDB_DB_NAME_LEN];
} SQPTDbParam;


typedef struct {
  int32_t vnodeNum;
  int32_t vgId;
  SEpSet  epSet;
} SQPTVnodeParam;

typedef struct {
  int32_t type;
  char    name[TSDB_COL_NAME_LEN];
  int32_t dtype;
  int32_t len;
  int8_t  inUse;
  bool hasIndex;
  bool isPrimTs;
  bool isPk;
  EColumnType colType;
} SQPTCol;

typedef struct {
  int64_t  uid;
  int64_t  suid;
  int8_t   tblType;
  int32_t  colNum;
  int32_t  tagNum;
  int16_t  pkNum;
  char     tblName[TSDB_TABLE_NAME_LEN];
  char     tblAlias[TSDB_TABLE_NAME_LEN];
  SNodeList* pColList;
  SNodeList* pTagList;
  SNodeList* pColTagList;
} SQPTTblParam;


typedef struct {
  bool           correctExpected;
  uint64_t       schedulerId;
  char           userName[TSDB_USER_LEN];
  SQPTPlanParam  plan;
  SQPTDbParam    db;
  SQPTVnodeParam vnode;
  SQPTTblParam   tbl;
} SQPTParam;


typedef struct {
  SPhysiNode*        pCurr;
  int32_t            childrenNum;
  SPhysiNode*        pChild;      // current child
  SPhysiNode*        pLeftChild;
  SPhysiNode*        pRightChild;
  EOrder             currTsOrder;
  int16_t            nextBlockId;
  int32_t            primaryTsSlotId;
  int32_t            nextSubplanId;
  SExecTaskInfo*     pCurrTask;
} SQPTBuildPlanCtx;

typedef struct {
  int32_t nodeLevel;
  bool    fromTable;
  bool    onlyTag;
  bool    onlyCol;
  int16_t inputBlockId;
  SNodeList* pInputList;
} SQPTMakeNodeCtx;

typedef struct {
  int64_t startTsUs;
  int32_t code;
  int64_t succeedTimes;
  int64_t failedTimes;
} SQPTExecResult;

typedef struct {
  int32_t          loopIdx;
  char             caseName[128];
  SQPTParam        param;
  SQPTBuildPlanCtx buildCtx;
  SQPTMakeNodeCtx  makeCtx;
  SQPTMakeNodeCtx  makeCtxBak;
  SQPTExecResult   result;
} SQPTCtx;

typedef struct {
  bool printTestInfo;
  bool printInputRow;
  bool printResRow;
  bool logHistory;
  bool noKeepResRows;
} SQPTCtrl;

typedef struct {
  int32_t       type;
  int32_t       classify;
  char*         name;
  planBuildFunc buildFunc;
} SQPTPlan;

SNode* qptCreateTagScanPhysiNode(int32_t nodeType);
SNode* qptCreateTableScanPhysiNode(int32_t nodeType);
SNode* qptCreateTableSeqScanPhysiNode(int32_t nodeType);
SNode* qptCreateTableMergeScanPhysiNode(int32_t nodeType);
SNode* qptCreateStreamScanPhysiNode(int32_t nodeType);
SNode* qptCreateSysTableScanPhysiNode(int32_t nodeType);
SNode* qptCreateBlockDistScanPhysiNode(int32_t nodeType);
SNode* qptCreateLastRowScanPhysiNode(int32_t nodeType);
SNode* qptCreateTableCountScanPhysiNode(int32_t nodeType);

SNode* qptCreateProjectPhysiNode(int32_t nodeType);
SNode* qptCreateMergeJoinPhysiNode(int32_t nodeType);
SNode* qptCreateHashAggPhysiNode(int32_t nodeType);
SNode* qptCreateExchangePhysiNode(int32_t nodeType);
SNode* qptCreateMergePhysiNode(int32_t nodeType);
SNode* qptCreateSortPhysiNode(int32_t nodeType);
SNode* qptCreateGroupSortPhysiNode(int32_t nodeType);
SNode* qptCreateIntervalPhysiNode(int32_t nodeType);
SNode* qptCreateMergeIntervalPhysiNode(int32_t nodeType);
SNode* qptCreateMergeAlignedIntervalPhysiNode(int32_t nodeType);
SNode* qptCreateStreamIntervalPhysiNode(int32_t nodeType);
SNode* qptCreateStreamFinalIntervalPhysiNode(int32_t nodeType);
SNode* qptCreateStreamSemiIntervalPhysiNode(int32_t nodeType);
SNode* qptCreateStreamMidIntervalPhysiNode(int32_t nodeType);
SNode* qptCreateFillPhysiNode(int32_t nodeType);
SNode* qptCreateStreamFillPhysiNode(int32_t nodeType);
SNode* qptCreateSessionPhysiNode(int32_t nodeType);
SNode* qptCreateStreamSessionPhysiNode(int32_t nodeType);
SNode* qptCreateStreamSemiSessionPhysiNode(int32_t nodeType);
SNode* qptCreateStreamFinalSessionPhysiNode(int32_t nodeType);
SNode* qptCreateStateWindowPhysiNode(int32_t nodeType);
SNode* qptCreateStreamStatePhysiNode(int32_t nodeType);
SNode* qptCreatePartitionPhysiNode(int32_t nodeType);
SNode* qptCreateStreamPartitionPhysiNode(int32_t nodeType);
SNode* qptCreateIndefRowsFuncPhysiNode(int32_t nodeType);
SNode* qptCreateInterpFuncPhysiNode(int32_t nodeType);
SNode* qptCreateMergeEventPhysiNode(int32_t nodeType);
SNode* qptCreateStreamEventPhysiNode(int32_t nodeType);
SNode* qptCreateCountWindowPhysiNode(int32_t nodeType);
SNode* qptCreateStreamCountWindowPhysiNode(int32_t nodeType);
SNode* qptCreateHashJoinPhysiNode(int32_t nodeType);
SNode* qptCreateGroupCachePhysiNode(int32_t nodeType);
SNode* qptCreateDynQueryCtrlPhysiNode(int32_t nodeType);
SNode* qptCreateDataDispatchPhysiNode(int32_t nodeType);
SNode* qptCreateDataInsertPhysiNode(int32_t nodeType);
SNode* qptCreateDataQueryInsertPhysiNode(int32_t nodeType);
SNode* qptCreateDataDeletePhysiNode(int32_t nodeType);
SNode* qptCreatePhysicalPlanNode(int32_t nodeIdx);
void   qptCreatePhysiNodesTree(SPhysiNode** ppRes, SPhysiNode* pParent, int32_t level);
SNode* qptCreateQueryPlanNode(int32_t nodeType);
SNode* qptCreateSubplanNode(int32_t nodeType);


SQPTPlan qptPlans[] = {
  {QUERY_NODE_PHYSICAL_PLAN_TAG_SCAN, QPT_PLAN_PHYSIC, "tagScan", qptCreateTagScanPhysiNode},
  {QUERY_NODE_PHYSICAL_PLAN_TABLE_SCAN, QPT_PLAN_PHYSIC, "tableScan", qptCreateTableScanPhysiNode},
  {QUERY_NODE_PHYSICAL_PLAN_TABLE_SEQ_SCAN, QPT_PLAN_PHYSIC, "tableSeqScan", qptCreateTableSeqScanPhysiNode},
  {QUERY_NODE_PHYSICAL_PLAN_TABLE_MERGE_SCAN, QPT_PLAN_PHYSIC, "tableMergeScan", qptCreateTableMergeScanPhysiNode},
  {QUERY_NODE_PHYSICAL_PLAN_STREAM_SCAN, QPT_PLAN_PHYSIC, "streamScan", qptCreateStreamScanPhysiNode},
  {QUERY_NODE_PHYSICAL_PLAN_SYSTABLE_SCAN, QPT_PLAN_PHYSIC, "sysTableScan", qptCreateSysTableScanPhysiNode},
  {QUERY_NODE_PHYSICAL_PLAN_BLOCK_DIST_SCAN, QPT_PLAN_PHYSIC, "blockDistScan", qptCreateBlockDistScanPhysiNode},
  {QUERY_NODE_PHYSICAL_PLAN_LAST_ROW_SCAN, QPT_PLAN_PHYSIC, "lastRowScan", qptCreateLastRowScanPhysiNode},
  {QUERY_NODE_PHYSICAL_PLAN_PROJECT, QPT_PLAN_PHYSIC, "project", qptCreateProjectPhysiNode},
  {QUERY_NODE_PHYSICAL_PLAN_MERGE_JOIN, QPT_PLAN_PHYSIC, "mergeJoin", qptCreateMergeJoinPhysiNode},
  {QUERY_NODE_PHYSICAL_PLAN_HASH_AGG, QPT_PLAN_PHYSIC, "hashAgg", qptCreateHashAggPhysiNode},
  {QUERY_NODE_PHYSICAL_PLAN_EXCHANGE, QPT_PLAN_PHYSIC, "exchange", qptCreateExchangePhysiNode},
  {QUERY_NODE_PHYSICAL_PLAN_MERGE, QPT_PLAN_PHYSIC, "merge", qptCreateMergePhysiNode},
  {QUERY_NODE_PHYSICAL_PLAN_SORT, QPT_PLAN_PHYSIC, "sort", qptCreateSortPhysiNode},
  {QUERY_NODE_PHYSICAL_PLAN_GROUP_SORT, QPT_PLAN_PHYSIC, "groupSort", qptCreateGroupSortPhysiNode},
  {QUERY_NODE_PHYSICAL_PLAN_HASH_INTERVAL, QPT_PLAN_PHYSIC, "interval", qptCreateIntervalPhysiNode},
  {QUERY_NODE_PHYSICAL_PLAN_MERGE_INTERVAL, QPT_PLAN_PHYSIC, "mergeInterval", qptCreateMergeIntervalPhysiNode},
  {QUERY_NODE_PHYSICAL_PLAN_MERGE_ALIGNED_INTERVAL, QPT_PLAN_PHYSIC, "mergeAlignedInterval", qptCreateMergeAlignedIntervalPhysiNode},
  {QUERY_NODE_PHYSICAL_PLAN_FILL, QPT_PLAN_PHYSIC, "fill", qptCreateFillPhysiNode},
  {QUERY_NODE_PHYSICAL_PLAN_MERGE_SESSION, QPT_PLAN_PHYSIC, "sessionWindow", qptCreateSessionPhysiNode},
  {QUERY_NODE_PHYSICAL_PLAN_MERGE_STATE, QPT_PLAN_PHYSIC, "stateWindow", qptCreateStateWindowPhysiNode},
  {QUERY_NODE_PHYSICAL_PLAN_PARTITION, QPT_PLAN_PHYSIC, "partition", qptCreatePartitionPhysiNode},
  {QUERY_NODE_PHYSICAL_PLAN_INDEF_ROWS_FUNC, QPT_PLAN_PHYSIC, "indefRowsFunc", qptCreateIndefRowsFuncPhysiNode},
  {QUERY_NODE_PHYSICAL_PLAN_INTERP_FUNC, QPT_PLAN_PHYSIC, "interpFunc", qptCreateInterpFuncPhysiNode},
  {QUERY_NODE_PHYSICAL_PLAN_DISPATCH, QPT_PLAN_SINK, "dataDispatch", qptCreateDataDispatchPhysiNode},
  {QUERY_NODE_PHYSICAL_PLAN_INSERT, QPT_PLAN_SINK, "dataInseret", qptCreateDataInsertPhysiNode},
  {QUERY_NODE_PHYSICAL_PLAN_QUERY_INSERT, QPT_PLAN_SINK, "dataQueryInsert", qptCreateDataQueryInsertPhysiNode},
  {QUERY_NODE_PHYSICAL_PLAN_DELETE, QPT_PLAN_SINK, "dataDelete", qptCreateDataDeletePhysiNode},
  {QUERY_NODE_PHYSICAL_SUBPLAN, QPT_PLAN_SUBPLAN, "subplan", qptCreateSubplanNode},
  {QUERY_NODE_PHYSICAL_PLAN, QPT_PLAN_PLAN, "plan", qptCreateQueryPlanNode},
  {QUERY_NODE_PHYSICAL_PLAN_TABLE_COUNT_SCAN, QPT_PLAN_PHYSIC, "tableCountScan", qptCreateTableCountScanPhysiNode},
  {QUERY_NODE_PHYSICAL_PLAN_TABLE_COUNT_SCAN_BY_TYPE, QPT_PLAN_PHYSIC, "tableCountScanByType", qptCreateTableCountScanPhysiNode},
  {QUERY_NODE_PHYSICAL_PLAN_MERGE_EVENT, QPT_PLAN_PHYSIC, "eventWindow", qptCreateMergeEventPhysiNode},
  {QUERY_NODE_PHYSICAL_PLAN_HASH_JOIN, QPT_PLAN_PHYSIC, "hashJoin", qptCreateHashJoinPhysiNode},
  {QUERY_NODE_PHYSICAL_PLAN_GROUP_CACHE, QPT_PLAN_PHYSIC, "groupCache", qptCreateGroupCachePhysiNode},
  {QUERY_NODE_PHYSICAL_PLAN_DYN_QUERY_CTRL, QPT_PLAN_PHYSIC, "dynQueryCtrl", qptCreateDynQueryCtrlPhysiNode},
  {QUERY_NODE_PHYSICAL_PLAN_MERGE_COUNT, QPT_PLAN_PHYSIC, "countWindow", qptCreateCountWindowPhysiNode},
};


#define QPT_PHYSIC_NODE_NUM() (sizeof(qptPlans)/sizeof(qptPlans[0]))
#define QPT_RAND_BOOL_V ((taosRand() % 2) ? true : false)
#define QPT_RAND_ORDER_V (QPT_RAND_BOOL_V ? ORDER_ASC : ORDER_DESC)
#define QPT_RAND_INT_V (taosRand() * (QPT_RAND_BOOL_V ? 1 : -1))
#define QPT_LOW_PROB() ((taosRand() % 11) == 0)
#define QPT_MID_PROB() ((taosRand() % 11) <= 1)
#define QPT_HIGH_PROB() ((taosRand() % 11) <= 7)

#define QPT_CORRECT_HIGH_PROB() (qptCtx.param.correctExpected || QPT_HIGH_PROB())
#define QPT_NCORRECT_LOW_PROB() (!qptCtx.param.correctExpected && QPT_LOW_PROB())

#define QPT_VALID_DESC(_desc) ((_desc) && (QUERY_NODE_DATABLOCK_DESC == nodeType(_desc)))

SQPTCtx qptCtx = {0};
SQPTCtrl qptCtrl = {0, 0, 0, 0, 0};
bool qptErrorRerun = false;
bool qptInRerun = false;
int32_t qptSink[] = {QUERY_NODE_PHYSICAL_PLAN_DISPATCH, QUERY_NODE_PHYSICAL_PLAN_INSERT, QUERY_NODE_PHYSICAL_PLAN_QUERY_INSERT, QUERY_NODE_PHYSICAL_PLAN_DELETE};

// DECIMAL64 requires precision and scale type modifiers that this random plan harness does not model.
static const int32_t kQptColumnDataTypes[] = {
    TSDB_DATA_TYPE_NULL,       TSDB_DATA_TYPE_BOOL,       TSDB_DATA_TYPE_TINYINT,
    TSDB_DATA_TYPE_SMALLINT,   TSDB_DATA_TYPE_INT,        TSDB_DATA_TYPE_BIGINT,
    TSDB_DATA_TYPE_FLOAT,      TSDB_DATA_TYPE_DOUBLE,     TSDB_DATA_TYPE_VARCHAR,
    TSDB_DATA_TYPE_TIMESTAMP,  TSDB_DATA_TYPE_NCHAR,      TSDB_DATA_TYPE_UTINYINT,
    TSDB_DATA_TYPE_USMALLINT,  TSDB_DATA_TYPE_UINT,       TSDB_DATA_TYPE_UBIGINT,
    TSDB_DATA_TYPE_JSON,       TSDB_DATA_TYPE_VARBINARY,  TSDB_DATA_TYPE_DECIMAL,
    TSDB_DATA_TYPE_BLOB,       TSDB_DATA_TYPE_MEDIUMBLOB, TSDB_DATA_TYPE_GEOMETRY,
};


SNode* qptMakeExprNode(SNode** ppNode);
void qptMakeNodeList(QPT_NODE_TYPE nodeType, SNodeList** ppList);

int32_t qptGetSpecificPlanIndex(int32_t type) {
  int32_t planNum = sizeof(qptPlans) / sizeof(qptPlans[0]);
  for (int32_t i = 0; i < planNum; ++i) {
    if (qptPlans[i].type == type) {
      return i;
    }
  }

  return -1;
}

int32_t qptGetColumnRandLen(int32_t colType) {
  switch (colType) {
    case TSDB_DATA_TYPE_NULL:
    case TSDB_DATA_TYPE_BOOL:
    case TSDB_DATA_TYPE_TINYINT: 
    case TSDB_DATA_TYPE_SMALLINT: 
    case TSDB_DATA_TYPE_INT: 
    case TSDB_DATA_TYPE_BIGINT: 
    case TSDB_DATA_TYPE_TIMESTAMP: 
    case TSDB_DATA_TYPE_FLOAT: 
    case TSDB_DATA_TYPE_DOUBLE: 
    case TSDB_DATA_TYPE_UTINYINT: 
    case TSDB_DATA_TYPE_USMALLINT: 
    case TSDB_DATA_TYPE_UINT: 
    case TSDB_DATA_TYPE_UBIGINT: 
      return tDataTypes[colType].bytes;
    case TSDB_DATA_TYPE_VARCHAR:
    case TSDB_DATA_TYPE_GEOMETRY: 
    case TSDB_DATA_TYPE_JSON:
    case TSDB_DATA_TYPE_VARBINARY:
    case TSDB_DATA_TYPE_DECIMAL:
    case TSDB_DATA_TYPE_BLOB:
    case TSDB_DATA_TYPE_MEDIUMBLOB:
    case TSDB_DATA_TYPE_NCHAR:
      return taosRand() % TSDB_MAX_BINARY_LEN;
    default:
      TD_ALWAYS_ASSERT(0);
      break;
  }

  return 0;
}

int32_t qptGetRandomColumnType() {
  return kQptColumnDataTypes[taosRand() % (sizeof(kQptColumnDataTypes) / sizeof(kQptColumnDataTypes[0]))];
}

bool qptIsRandomColumnType(int32_t colType) {
  for (int32_t i = 0; i < sizeof(kQptColumnDataTypes) / sizeof(kQptColumnDataTypes[0]); ++i) {
    if (kQptColumnDataTypes[i] == colType) {
      return true;
    }
  }
  return false;
}


void qptInitSingleTableCol(SQPTCol* pCol, int32_t idx, EColumnType colType) {
  if (COLUMN_TYPE_COLUMN == colType && 0 == idx) {
    sprintf(pCol->name, "primts%d", idx);
    pCol->dtype = TSDB_DATA_TYPE_TIMESTAMP;
    pCol->len = qptGetColumnRandLen(pCol->dtype);
    pCol->inUse = 0;
    pCol->hasIndex = false;
    pCol->isPrimTs = true;
    pCol->isPk = false;
    pCol->colType = colType;

    return;
  }
  
  sprintf(pCol->name, "%s%d", COLUMN_TYPE_COLUMN == colType ? "col" : "tag", idx);
  pCol->dtype = qptGetRandomColumnType();
  pCol->len = qptGetColumnRandLen(pCol->dtype);
  pCol->inUse = 0;
  pCol->hasIndex = COLUMN_TYPE_COLUMN == colType ? false : QPT_RAND_BOOL_V;
  pCol->isPrimTs = false;
  pCol->isPk = COLUMN_TYPE_COLUMN == colType ? QPT_RAND_BOOL_V : false;;
  pCol->colType = colType;
}


void qptPrintBeginInfo() {
  if (!qptCtrl.printTestInfo) {
    return;
  }

  printf("\n%dth TEST [%s] START\n", qptCtx.loopIdx, qptCtx.caseName);

/*
  char inputStat[4] = {0};
  JT_PRINTF("\n%dth TEST [%s] START\nBasic Info:\n\t asc:%d\n\t filter:%d\n\t maxRows:left-%d right-%d\n\t "
    "maxGrpRows:left-%d right-%d\n\t blkRows:%d\n\t colCond:%s\n\t joinType:%s\n\t "
    "subType:%s\n\t inputStat:%s\n\t groupJoin:%s\n", jtCtx.loopIdx, caseName, jtCtx.asc, jtCtx.filter, jtCtx.leftMaxRows, jtCtx.rightMaxRows, 
    jtCtx.leftMaxGrpRows, jtCtx.rightMaxGrpRows, jtCtx.blkRows, jtColCondStr[jtCtx.colCond], jtJoinTypeStr[jtCtx.joinType],
    jtSubTypeStr[jtCtx.subType], getInputStatStr(inputStat), jtCtx.grpJoin ? "true" : "false");
    
  if (JOIN_STYPE_ASOF == jtCtx.subType) {
    JT_PRINTF("\t asofOp:%s\n\t JLimit:%" PRId64 "\n", getAsofOpStr(), jtCtx.jLimit);
  } else if (JOIN_STYPE_WIN == jtCtx.subType) {
    JT_PRINTF("\t windowOffset:[%" PRId64 ", %" PRId64 "]\n\t JLimit:%" PRId64 "\n", jtCtx.winStartOffset, jtCtx.winEndOffset, jtCtx.jLimit);
  }
  
  JT_PRINTF("Input Info:\n\t totalBlk:left-%d right-%d\n\t totalRows:left-%d right-%d\n\t "
    "blkRowSize:%d\n\t inputCols:left-%s %s %s %s right-%s %s %s %s\n", 
    (int32_t)taosArrayGetSize(jtCtx.leftBlkList), (int32_t)taosArrayGetSize(jtCtx.rightBlkList), 
    jtCtx.leftTotalRows, jtCtx.rightTotalRows,
    jtCtx.blkRowSize, tDataTypes[jtInputColType[0]].name, tDataTypes[jtInputColType[1]].name,
    tDataTypes[jtInputColType[2]].name, tDataTypes[jtInputColType[3]].name, tDataTypes[jtInputColType[0]].name, 
    tDataTypes[jtInputColType[1]].name, tDataTypes[jtInputColType[2]].name, tDataTypes[jtInputColType[3]].name);

  if (jtCtx.colEqNum) {
    JT_PRINTF("\t colEqNum:%d\n", jtCtx.colEqNum);
    printColList("colEqList", false, jtCtx.colEqList, false, "=");
  }

  if (jtCtx.colOnNum) {
    JT_PRINTF("\t colOnNum:%d\n", jtCtx.colOnNum);
    printColList("colOnList", false, jtCtx.colOnList, false, ">");
  }  

  if (jtCtx.leftFilterNum) {
    JT_PRINTF("\t leftFilterNum:%d\n", jtCtx.leftFilterNum);
    printColList("leftFilterList", true, jtCtx.leftFilterColList, true, ">");
  }

  if (jtCtx.rightFilterNum) {
    JT_PRINTF("\t rightFilterNum:%d\n", jtCtx.rightFilterNum);
    printColList("rightFilterList", false, jtCtx.rightFilterColList, true, ">");
  }

  JT_PRINTF("\t resColSize:%d\n\t resColNum:%d\n\t resColList:", jtCtx.resColSize, jtCtx.resColNum);
  for (int32_t i = 0; i < jtCtx.resColNum; ++i) {
    int32_t s = jtCtx.resColInSlot[i];
    int32_t idx = s >= MAX_SLOT_NUM ? s - MAX_SLOT_NUM : s;
    JT_PRINTF("%sc%d[%s]\t", s >= MAX_SLOT_NUM ? "r" : "l", s, tDataTypes[jtInputColType[idx]].name);
  }

  if (jtCtrl.printInputRow) {
    printInputData();
  }
*/  
}

void qptPrintEndInfo() {
  if (!qptCtrl.printTestInfo) {
    return;
  }

  printf("\n\t%dth TEST [%s] END, result - %s%s\n", qptCtx.loopIdx, qptCtx.caseName, 
    (0 == qptCtx.result.code) ? "succeed" : "failed with error:",
    (0 == qptCtx.result.code) ? "" : tstrerror(qptCtx.result.code));
}

void qptPrintStatInfo() {
  printf("\n\tAll %d times TEST [%s] END, result - succeed:%" PRId64 " failed:%" PRId64 "\n", qptCtx.loopIdx + 1, qptCtx.caseName, 
    qptCtx.result.succeedTimes, qptCtx.result.failedTimes);
}


bool qptGetDynamicOp() {
  if (QPT_NCORRECT_LOW_PROB()) {
    return QPT_RAND_BOOL_V;
  }

  if (qptCtx.buildCtx.pChild) {
    return qptCtx.buildCtx.pChild->dynamicOp;
  }

  return QPT_RAND_BOOL_V;
}

EOrder qptGetCurrTsOrder() {
  return QPT_CORRECT_HIGH_PROB() ? qptCtx.buildCtx.currTsOrder : QPT_RAND_ORDER_V;
}

void qptGetRandValue(uint8_t* pType, int32_t* pLen, void** ppVal) {
  if (*pType == (uint8_t)-1 || QPT_NCORRECT_LOW_PROB()) {
    if (QPT_NCORRECT_LOW_PROB()) {
      *pType = taosRand() % (TSDB_DATA_TYPE_MAX + 1);
    } else {
      *pType = qptGetRandomColumnType();
    }
  }
  
  switch (*pType) {
    case TSDB_DATA_TYPE_NULL:
      *pLen = QPT_CORRECT_HIGH_PROB() ? 0 : taosRand();
      if (ppVal) {
        *ppVal = NULL;
      }
      break;
    case TSDB_DATA_TYPE_BOOL:
      *pLen = QPT_CORRECT_HIGH_PROB() ? tDataTypes[*pType].bytes : taosRand();
      if (ppVal) {
        *ppVal = taosMemoryMalloc(tDataTypes[*pType].bytes);
        TD_ALWAYS_ASSERT(*ppVal);
        *(bool*)*ppVal = QPT_RAND_BOOL_V;
      }
      break;
    case TSDB_DATA_TYPE_TINYINT: 
      *pLen = QPT_CORRECT_HIGH_PROB() ? tDataTypes[*pType].bytes : taosRand();
      if (ppVal) {
        *ppVal = taosMemoryMalloc(tDataTypes[*pType].bytes);
        TD_ALWAYS_ASSERT(*ppVal);
        *(int8_t*)*ppVal = taosRand();
      }
      break;
    case TSDB_DATA_TYPE_SMALLINT: 
      *pLen = QPT_CORRECT_HIGH_PROB() ? tDataTypes[*pType].bytes : taosRand();
      if (ppVal) {
        *ppVal = taosMemoryMalloc(tDataTypes[*pType].bytes);
        TD_ALWAYS_ASSERT(*ppVal);
        *(int16_t*)*ppVal = taosRand();
      }
      break;
    case TSDB_DATA_TYPE_INT: 
      *pLen = QPT_CORRECT_HIGH_PROB() ? tDataTypes[*pType].bytes : taosRand();
      if (ppVal) {
        *ppVal = taosMemoryMalloc(tDataTypes[*pType].bytes);
        TD_ALWAYS_ASSERT(*ppVal);
        *(int32_t*)*ppVal = taosRand();
      }
      break;
    case TSDB_DATA_TYPE_BIGINT: 
    case TSDB_DATA_TYPE_TIMESTAMP: 
      *pLen = QPT_CORRECT_HIGH_PROB() ? tDataTypes[*pType].bytes : taosRand();
      if (ppVal) {
        *ppVal = taosMemoryMalloc(tDataTypes[*pType].bytes);
        TD_ALWAYS_ASSERT(*ppVal);
        *(int64_t*)*ppVal = taosRand();
      }
      break;
    case TSDB_DATA_TYPE_FLOAT: 
      *pLen = QPT_CORRECT_HIGH_PROB() ? tDataTypes[*pType].bytes : taosRand();
      if (ppVal) {
        *ppVal = taosMemoryMalloc(tDataTypes[*pType].bytes);
        TD_ALWAYS_ASSERT(*ppVal);
        *(float*)*ppVal = taosRand();
      }
      break;
    case TSDB_DATA_TYPE_DOUBLE: 
      *pLen = QPT_CORRECT_HIGH_PROB() ? tDataTypes[*pType].bytes : taosRand();
      if (ppVal) {
        *ppVal = taosMemoryMalloc(tDataTypes[*pType].bytes);
        TD_ALWAYS_ASSERT(*ppVal);
        *(double*)*ppVal = taosRand();
      }
      break;
    case TSDB_DATA_TYPE_VARCHAR:
    case TSDB_DATA_TYPE_GEOMETRY: 
    case TSDB_DATA_TYPE_JSON:
    case TSDB_DATA_TYPE_VARBINARY:
    case TSDB_DATA_TYPE_DECIMAL:
    case TSDB_DATA_TYPE_BLOB:
    case TSDB_DATA_TYPE_MEDIUMBLOB:
      *pLen = taosRand() % QPT_MAX_STRING_LEN;
      if (ppVal) {
        *ppVal = taosMemoryCalloc(1, *pLen + VARSTR_HEADER_SIZE);
        TD_ALWAYS_ASSERT(*ppVal);
        varDataSetLen(*ppVal, *pLen);
        memset((char*)*ppVal + VARSTR_HEADER_SIZE, 'A' + taosRand() % 26, *pLen);
      }
      break;
    case TSDB_DATA_TYPE_NCHAR: {
      *pLen = taosRand() % QPT_MAX_STRING_LEN;
      if (ppVal) {
        char* pTmp = (char*)taosMemoryCalloc(1, *pLen + 1);
        TD_ALWAYS_ASSERT(pTmp);
        memset(pTmp, 'A' + taosRand() % 26, *pLen);
        *ppVal = taosMemoryCalloc(1, *pLen * TSDB_NCHAR_SIZE + VARSTR_HEADER_SIZE);
        TD_ALWAYS_ASSERT(*ppVal);
        TD_ALWAYS_ASSERT(taosMbsToUcs4(pTmp, *pLen, (TdUcs4 *)varDataVal(*ppVal), *pLen * TSDB_NCHAR_SIZE, NULL, NULL));
        *pLen *= TSDB_NCHAR_SIZE;
        varDataSetLen(*ppVal, *pLen);
        taosMemoryFree(pTmp);
      }
      break;
    }
    case TSDB_DATA_TYPE_UTINYINT: 
      *pLen = QPT_CORRECT_HIGH_PROB() ? tDataTypes[*pType].bytes : taosRand();
      if (ppVal) {
        *ppVal = taosMemoryMalloc(tDataTypes[*pType].bytes);
        TD_ALWAYS_ASSERT(*ppVal);
        *(uint8_t*)*ppVal = taosRand();
      }
      break;
    case TSDB_DATA_TYPE_USMALLINT: 
      *pLen = QPT_CORRECT_HIGH_PROB() ? tDataTypes[*pType].bytes : taosRand();
      if (ppVal) {
        *ppVal = taosMemoryMalloc(tDataTypes[*pType].bytes);
        TD_ALWAYS_ASSERT(*ppVal);
        *(uint16_t*)*ppVal = taosRand();
      }
      break;
    case TSDB_DATA_TYPE_UINT: 
      *pLen = QPT_CORRECT_HIGH_PROB() ? tDataTypes[*pType].bytes : taosRand();
      if (ppVal) {
        *ppVal = taosMemoryMalloc(tDataTypes[*pType].bytes);
        TD_ALWAYS_ASSERT(*ppVal);
        *(uint32_t*)*ppVal = taosRand();
      }
      break;
    case TSDB_DATA_TYPE_UBIGINT: 
      *pLen = QPT_CORRECT_HIGH_PROB() ? tDataTypes[*pType].bytes : taosRand();
      if (ppVal) {
        *ppVal = taosMemoryMalloc(tDataTypes[*pType].bytes);
        TD_ALWAYS_ASSERT(*ppVal);
        *(uint64_t*)*ppVal = taosRand();
      }
      break;
    default:
      *pLen = taosRand() % QPT_MAX_STRING_LEN;
      if (ppVal) {
        *ppVal = taosMemoryCalloc(1, *pLen);
        TD_ALWAYS_ASSERT(*ppVal);
        memset((char*)*ppVal, 'a' + taosRand() % 26, *pLen);
      }
      break;
  }
}

void qptFreeRandValue(int32_t* pType, void* pVal) {
  switch (*pType) {
    case TSDB_DATA_TYPE_BOOL:
    case TSDB_DATA_TYPE_TINYINT: 
    case TSDB_DATA_TYPE_SMALLINT: 
    case TSDB_DATA_TYPE_INT: 
    case TSDB_DATA_TYPE_BIGINT: 
    case TSDB_DATA_TYPE_FLOAT: 
    case TSDB_DATA_TYPE_DOUBLE: 
    case TSDB_DATA_TYPE_TIMESTAMP: 
    case TSDB_DATA_TYPE_UTINYINT: 
    case TSDB_DATA_TYPE_USMALLINT: 
    case TSDB_DATA_TYPE_UINT: 
    case TSDB_DATA_TYPE_UBIGINT: 
      taosMemoryFree(pVal);
      break;
    case TSDB_DATA_TYPE_NULL:
    case TSDB_DATA_TYPE_VARCHAR:
    case TSDB_DATA_TYPE_GEOMETRY: 
    case TSDB_DATA_TYPE_NCHAR: 
    case TSDB_DATA_TYPE_JSON:
    case TSDB_DATA_TYPE_VARBINARY:
    case TSDB_DATA_TYPE_DECIMAL:
    case TSDB_DATA_TYPE_BLOB:
    case TSDB_DATA_TYPE_MEDIUMBLOB:
      break;
    default:
      TD_ALWAYS_ASSERT(0);
      break;
  }
}

void qptGetRandRealTableType(int8_t* tableType) {
  while (true) {
    int8_t tType = taosRand() % TSDB_TABLE_MAX;
    switch (tType) {
      case TSDB_SUPER_TABLE:
      case TSDB_CHILD_TABLE:
      case TSDB_NORMAL_TABLE:
      case TSDB_SYSTEM_TABLE:
        *tableType = tType;
        return;
      default:
        break;
    }
  }
}

int32_t qptGetInputSlotId(SDataBlockDescNode* pInput) {
  if (pInput && pInput->pSlots && pInput->pSlots->length > 0 && QPT_CORRECT_HIGH_PROB()) {
    return taosRand() % pInput->pSlots->length;
  }
  
  return taosRand();
}

ENullOrder qptGetRandNullOrder() {
  if (QPT_NCORRECT_LOW_PROB()) {
    return (ENullOrder)taosRand();
  }

  return (ENullOrder)(taosRand() % NULL_ORDER_LAST + 1);
}

int8_t qptGetRandTimestampUnit() {
  static int8_t units[] = {TIME_UNIT_NANOSECOND, TIME_UNIT_MICROSECOND, TIME_UNIT_MILLISECOND, TIME_UNIT_SECOND,
    TIME_UNIT_MINUTE, TIME_UNIT_HOUR, TIME_UNIT_DAY, TIME_UNIT_WEEK, TIME_UNIT_MONTH, TIME_UNIT_YEAR};

  return units[taosRand() % (sizeof(units) / sizeof(units[0]))];
}

int32_t qptGetInputPrimaryTsSlotId() {
  if (QPT_CORRECT_HIGH_PROB()) {
    return qptCtx.buildCtx.primaryTsSlotId;
  }

  return taosRand() % QPT_MAX_COLUMN_NUM;
}

int32_t qptGetRandSubplanMsgType() {
  int32_t msgTypeList[] = {TDMT_VND_DELETE, TDMT_SCH_MERGE_QUERY, TDMT_SCH_QUERY, TDMT_VND_SUBMIT};

  return QPT_CORRECT_HIGH_PROB() ? msgTypeList[taosRand() % (sizeof(msgTypeList)/sizeof(msgTypeList[0]))] : taosRand();
}

void qptNodesCalloc(int32_t num, int32_t size, void** pOut) {
  void* p = taosMemoryCalloc(1, (int64_t)num * size + 1);
  TD_ALWAYS_ASSERT(p);
  *(char*)p = 0;
  *pOut = (char*)p + 1;
}

void qptNodesFree(void* pNode) {
  void* p = (char*)pNode - 1;
  taosMemoryFree(p);
}

EFillMode qptGetRandFillMode() {
  if (QPT_CORRECT_HIGH_PROB()) {
    return (EFillMode)(taosRand() % FILL_MODE_NEXT + 1);
  }

  return (EFillMode)(taosRand());
}


void qptGetRandTimeWindow(STimeWindow* pWindow) {
  if (QPT_CORRECT_HIGH_PROB()) {
    pWindow->skey = taosRand();
    pWindow->ekey = pWindow->skey + taosRand();
    return;
  }

  pWindow->skey = taosRand();
  pWindow->ekey = taosRand();
}

int32_t qptGetSubplanNum(SNodeList* pList) {
  if (QPT_NCORRECT_LOW_PROB()) {
    return taosRand();
  }

  int32_t subplanNum = 0;
  SNode* pNode = NULL;
  FOREACH(pNode, pList) {
    if (NULL == pNode || QUERY_NODE_NODE_LIST != nodeType(pNode)) {
      continue;
    }

    SNodeListNode* pNodeListNode = (SNodeListNode*)pNode;

    if (NULL == pNodeListNode->pNodeList) {
      continue;
    }

    subplanNum += pNodeListNode->pNodeList->length;
  }

  return subplanNum;
}

int32_t qptNodesListAppend(SNodeList* pList, SNode* pNode) {
  SListCell* p = NULL;
  qptNodesCalloc(1, sizeof(SListCell), (void**)&p);

  p->pNode = pNode;
  if (NULL == pList->pHead) {
    pList->pHead = p;
  }
  if (NULL != pList->pTail) {
    pList->pTail->pNext = p;
  }
  p->pPrev = pList->pTail;
  pList->pTail = p;
  ++(pList->length);
  return TSDB_CODE_SUCCESS;
}

int32_t qptNodesListStrictAppend(SNodeList* pList, SNode* pNode) {
  int32_t code = qptNodesListAppend(pList, pNode);
  if (TSDB_CODE_SUCCESS != code) {
    nodesDestroyNode(pNode);
  }
  return code;
}

int32_t qptNodesListMakeStrictAppend(SNodeList** pList, SNode* pNode) {
  if (NULL == *pList) {
    int32_t code = nodesMakeList(pList);
    if (NULL == *pList) {
      return code;
    }
  }
  return qptNodesListStrictAppend(*pList, pNode);
}

SNode* qptMakeRandNode(SNode** ppNode) {
  SNode* pNode = NULL;
  nodesMakeNode((ENodeType)taosRand(), ppNode ? ppNode : &pNode);
  return ppNode ? *ppNode : pNode;
}



SNode* qptMakeColumnFromTable(int32_t colIdx) {
  if (QPT_NCORRECT_LOW_PROB()) {
    return qptMakeRandNode(NULL);
  }

  if (colIdx < 0) {
    return NULL;
  }
  
  SColumnNode* pCol = NULL;
  TD_ALWAYS_ASSERT(0 == nodesMakeNode(QUERY_NODE_COLUMN, (SNode**)&pCol));
  TD_ALWAYS_ASSERT(pCol);

  SQPTCol fakeCol;
  fakeCol.type = QPT_QUERY_NODE_COL;
  qptInitSingleTableCol(&fakeCol, taosRand(), (EColumnType)(taosRand() % COLUMN_TYPE_GROUP_KEY + 1));
  
  SQPTCol* pTbCol = qptCtx.makeCtx.pInputList ? (SQPTCol*)nodesListGetNode(qptCtx.makeCtx.pInputList, colIdx) : &fakeCol;
  
  int64_t blkId = QPT_CORRECT_HIGH_PROB() ? qptCtx.makeCtx.inputBlockId : taosRand();

  if (QPT_CORRECT_HIGH_PROB()) {
    pCol->node.resType.type = pTbCol->dtype;
    pCol->node.resType.bytes = pTbCol->len;

    pCol->tableId = qptCtx.param.tbl.uid;  
    pCol->tableType = qptCtx.param.tbl.tblType;  
    pCol->colId = colIdx;
    pCol->projIdx = colIdx;
    pCol->colType = pTbCol->colType;
    pCol->hasIndex = pTbCol->hasIndex;
    pCol->isPrimTs = pTbCol->isPrimTs;
    strcpy(pCol->dbName, qptCtx.param.db.dbName);
    strcpy(pCol->tableName, qptCtx.param.tbl.tblName);
    strcpy(pCol->tableAlias, qptCtx.param.tbl.tblAlias);
    strcpy(pCol->colName, pTbCol->name);
    pCol->dataBlockId = blkId;
    pCol->slotId = colIdx;
    pCol->numOfPKs = qptCtx.param.tbl.pkNum;
    pCol->tableHasPk = qptCtx.param.tbl.pkNum > 0;
    pCol->isPk = pTbCol->isPk;
    pCol->projRefIdx = 0;
    pCol->resIdx = 0;
  } else {
    qptGetRandValue(&pCol->node.resType.type, &pCol->node.resType.bytes, NULL);

    pCol->tableId = taosRand();  
    pCol->tableType = taosRand() % TSDB_TABLE_MAX;  
    pCol->colId = QPT_RAND_BOOL_V ? taosRand() : colIdx;
    pCol->projIdx = taosRand();
    pCol->colType = QPT_RAND_BOOL_V ? pTbCol->colType : (EColumnType)(taosRand() % (COLUMN_TYPE_GROUP_KEY + 1));
    pCol->hasIndex = QPT_RAND_BOOL_V;
    pCol->isPrimTs = QPT_RAND_BOOL_V;
    if (QPT_RAND_BOOL_V) {
      pCol->dbName[0] = 0;
    } else {
      strcpy(pCol->dbName, qptCtx.param.db.dbName);
    }
    if (QPT_RAND_BOOL_V) {
      pCol->tableName[0] = 0;
    } else {
      strcpy(pCol->tableName, qptCtx.param.tbl.tblName);
    }
    if (QPT_RAND_BOOL_V) {
      pCol->tableAlias[0] = 0;
    } else {
      strcpy(pCol->tableAlias, qptCtx.param.tbl.tblAlias);
    }
    if (QPT_RAND_BOOL_V) {
      pCol->colName[0] = 0;
    } else {
      strcpy(pCol->colName, pTbCol->name);
    }
    
    pCol->dataBlockId = blkId;
    pCol->slotId = QPT_RAND_BOOL_V ? taosRand() : colIdx;
    pCol->numOfPKs = QPT_RAND_BOOL_V ? taosRand() : qptCtx.param.tbl.pkNum;
    pCol->tableHasPk = QPT_RAND_BOOL_V ? QPT_RAND_BOOL_V : (qptCtx.param.tbl.pkNum > 0);
    pCol->isPk = QPT_RAND_BOOL_V ? QPT_RAND_BOOL_V : pTbCol->isPk;
    pCol->projRefIdx = taosRand();
    pCol->resIdx = taosRand();
  }

  return (SNode*)pCol;
}


SNode* qptMakeWhenThenNode(SNode** ppNode) {
  if (QPT_NCORRECT_LOW_PROB()) {
    return qptMakeRandNode(ppNode);
  }
  
  TD_ALWAYS_ASSERT(0 == nodesMakeNode(QUERY_NODE_WHEN_THEN, ppNode));
  TD_ALWAYS_ASSERT(*ppNode);
  SWhenThenNode* pWhenThen = (SWhenThenNode*)*ppNode;

  qptMakeExprNode(&pWhenThen->pWhen);

  qptMakeExprNode(&pWhenThen->pThen);

  return *ppNode;
}


SNode* qptMakeCaseWhenNode(SNode** ppNode) {
  if (QPT_NCORRECT_LOW_PROB()) {
    return qptMakeRandNode(ppNode);
  }
  
  TD_ALWAYS_ASSERT(0 == nodesMakeNode(QUERY_NODE_CASE_WHEN, ppNode));
  TD_ALWAYS_ASSERT(*ppNode);
  
  SCaseWhenNode* pCaseWhen = (SCaseWhenNode*)*ppNode;

  qptCtx.makeCtx.nodeLevel++;  

  if (QPT_RAND_BOOL_V) {
    qptMakeExprNode(&pCaseWhen->pCase);
  }
  
  if (QPT_RAND_BOOL_V) {
    qptMakeExprNode(&pCaseWhen->pElse);
  }
  
  int32_t whenNum = taosRand() % QPT_MAX_WHEN_THEN_NUM + (QPT_CORRECT_HIGH_PROB() ? 1 : 0);
  for (int32_t i = 0; i < whenNum; ++i) {
    SNode* pNode = NULL;
    qptMakeWhenThenNode(&pNode);
    qptNodesListMakeStrictAppend(&pCaseWhen->pWhenThenList, pNode);
  }

  return *ppNode;  
}


SNode* qptMakeOperatorNode(SNode** ppNode) {
  if (QPT_NCORRECT_LOW_PROB()) {
    return qptMakeRandNode(ppNode);
  }

  EOperatorType opType = OPERATOR_ARRAY[taosRand() % (sizeof(OPERATOR_ARRAY)/sizeof(OPERATOR_ARRAY[0]))];
  TD_ALWAYS_ASSERT(0 == nodesMakeNode(QUERY_NODE_OPERATOR, ppNode));
  
  SOperatorNode* pOp = (SOperatorNode*)*ppNode;
  pOp->opType = QPT_CORRECT_HIGH_PROB() ? opType : (EOperatorType)(opType + 1);

  qptCtx.makeCtx.nodeLevel++;  
  
  switch (pOp->opType) {
    case OP_TYPE_ADD:
    case OP_TYPE_SUB:
    case OP_TYPE_MULTI:
    case OP_TYPE_DIV:
    case OP_TYPE_REM:
    case OP_TYPE_BIT_AND:
    case OP_TYPE_BIT_OR:
    case OP_TYPE_BIT_XOR:
    case OP_TYPE_BIT_LSHIFT:
    case OP_TYPE_BIT_RSHIFT:
    case OP_TYPE_GREATER_THAN:
    case OP_TYPE_GREATER_EQUAL:
    case OP_TYPE_LOWER_THAN:
    case OP_TYPE_LOWER_EQUAL:
    case OP_TYPE_EQUAL:
    case OP_TYPE_NOT_EQUAL:
    case OP_TYPE_LIKE:
    case OP_TYPE_NOT_LIKE:
    case OP_TYPE_MATCH:
    case OP_TYPE_NMATCH:
    case OP_TYPE_IN:
    case OP_TYPE_NOT_IN:
    case OP_TYPE_JSON_GET_VALUE:
    case OP_TYPE_JSON_CONTAINS:
    case OP_TYPE_ASSIGN:
      if (QPT_CORRECT_HIGH_PROB()) {
        qptMakeExprNode(&pOp->pLeft);
        qptMakeExprNode(&pOp->pRight);
      } else {
        if (QPT_RAND_BOOL_V) {
          qptMakeExprNode(&pOp->pLeft);
        }
        if (QPT_RAND_BOOL_V) {
          qptMakeExprNode(&pOp->pRight);
        }
      }
      break;

    case OP_TYPE_IS_NULL:
    case OP_TYPE_IS_NOT_NULL:
    case OP_TYPE_IS_TRUE:
    case OP_TYPE_IS_FALSE:
    case OP_TYPE_IS_UNKNOWN:
    case OP_TYPE_IS_NOT_TRUE:
    case OP_TYPE_IS_NOT_FALSE:
    case OP_TYPE_IS_NOT_UNKNOWN:
    case OP_TYPE_MINUS:
    case OP_TYPE_BIT_NOT:
      if (QPT_CORRECT_HIGH_PROB()) {
        qptMakeExprNode(&pOp->pLeft);
      } else {
        if (QPT_RAND_BOOL_V) {
          qptMakeExprNode(&pOp->pLeft);
        }
        if (QPT_RAND_BOOL_V) {
          qptMakeExprNode(&pOp->pRight);
        }
      }
      break;
    default:
      if (QPT_RAND_BOOL_V) {
        qptMakeExprNode(&pOp->pLeft);
      }
      if (QPT_RAND_BOOL_V) {
        qptMakeExprNode(&pOp->pRight);
      }
      break;
  }

  return *ppNode;
}

SNode* qptMakeColumnNode(SNode** ppNode) {
  if (QPT_NCORRECT_LOW_PROB()) {
    return qptMakeRandNode(ppNode);
  }

  SColumnNode* pCol = NULL;

  if (QPT_CORRECT_HIGH_PROB() && qptCtx.makeCtx.pInputList) {
    SNodeList* pColList = qptCtx.makeCtx.pInputList;
    int32_t colIdx = taosRand() % pColList->length;
    SQPTCol* pNode = (SQPTCol*)nodesListGetNode(pColList, colIdx);
    if (pNode) {
      switch (pNode->type) {
        case QUERY_NODE_SLOT_DESC: {
          nodesMakeNode(QUERY_NODE_COLUMN, (SNode**)&pCol);
          SSlotDescNode* pSlot = (SSlotDescNode*)pNode;
          pCol->node.resType = pSlot->dataType;
          pCol->dataBlockId = qptCtx.makeCtx.inputBlockId;
          pCol->slotId = pSlot->slotId;
          break;
        }
        case QPT_QUERY_NODE_COL: {
          pCol = (SColumnNode*)qptMakeColumnFromTable(colIdx);
          break;
        }
        default:
          break;
      }
    }
  } 

  if (NULL == pCol) {
    nodesMakeNode(QUERY_NODE_COLUMN, (SNode**)&pCol);
    qptGetRandValue(&pCol->node.resType.type, &pCol->node.resType.bytes, NULL);
    pCol->dataBlockId = taosRand();
    pCol->slotId = taosRand();
  }

  *ppNode = (SNode*)pCol;

  return *ppNode;
}

void qptNodesSetValueNodeValue(SValueNode* pNode, void* value) {
  switch (pNode->node.resType.type) {
    case TSDB_DATA_TYPE_NULL:
      taosMemoryFree(value);
      break;
    case TSDB_DATA_TYPE_BOOL:
      pNode->datum.b = *(bool*)value;
      taosMemoryFree(value);
      *(bool*)&pNode->typeData = qptCtx.param.correctExpected ? pNode->datum.b : QPT_RAND_BOOL_V;
      break;
    case TSDB_DATA_TYPE_TINYINT:
      pNode->datum.i = *(int8_t*)value;
      taosMemoryFree(value);
      *(int8_t*)&pNode->typeData = qptCtx.param.correctExpected ? pNode->datum.i : QPT_RAND_INT_V;
      break;
    case TSDB_DATA_TYPE_SMALLINT:
      pNode->datum.i = *(int16_t*)value;
      taosMemoryFree(value);
      *(int16_t*)&pNode->typeData = qptCtx.param.correctExpected ? pNode->datum.i : QPT_RAND_INT_V;
      break;
    case TSDB_DATA_TYPE_INT:
      pNode->datum.i = *(int32_t*)value;
      taosMemoryFree(value);
      *(int32_t*)&pNode->typeData = qptCtx.param.correctExpected ? pNode->datum.i : QPT_RAND_INT_V;
      break;
    case TSDB_DATA_TYPE_BIGINT:
      pNode->datum.i = *(int64_t*)value;
      taosMemoryFree(value);
      *(int64_t*)&pNode->typeData = qptCtx.param.correctExpected ? pNode->datum.i : QPT_RAND_INT_V;
      break;
    case TSDB_DATA_TYPE_TIMESTAMP:
      pNode->datum.i = *(int64_t*)value;
      taosMemoryFree(value);
      *(int64_t*)&pNode->typeData = qptCtx.param.correctExpected ? pNode->datum.i : QPT_RAND_INT_V;
      break;
    case TSDB_DATA_TYPE_UTINYINT:
      pNode->datum.u = *(int8_t*)value;
      taosMemoryFree(value);
      *(int8_t*)&pNode->typeData = qptCtx.param.correctExpected ? pNode->datum.u : QPT_RAND_INT_V;
      break;
    case TSDB_DATA_TYPE_USMALLINT:
      pNode->datum.u = *(int16_t*)value;
      taosMemoryFree(value);
      *(int16_t*)&pNode->typeData = qptCtx.param.correctExpected ? pNode->datum.u : QPT_RAND_INT_V;
      break;
    case TSDB_DATA_TYPE_UINT:
      pNode->datum.u = *(int32_t*)value;
      taosMemoryFree(value);
      *(int32_t*)&pNode->typeData = qptCtx.param.correctExpected ? pNode->datum.u : QPT_RAND_INT_V;
      break;
    case TSDB_DATA_TYPE_UBIGINT:
      pNode->datum.u = *(uint64_t*)value;
      taosMemoryFree(value);
      *(uint64_t*)&pNode->typeData = qptCtx.param.correctExpected ? pNode->datum.u : QPT_RAND_INT_V;
      break;
    case TSDB_DATA_TYPE_FLOAT:
      pNode->datum.d = *(float*)value;
      taosMemoryFree(value);
      *(float*)&pNode->typeData = qptCtx.param.correctExpected ? pNode->datum.d : QPT_RAND_INT_V;
      break;
    case TSDB_DATA_TYPE_DOUBLE:
      pNode->datum.d = *(double*)value;
      taosMemoryFree(value);
      *(double*)&pNode->typeData = qptCtx.param.correctExpected ? pNode->datum.d : QPT_RAND_INT_V;
      break;
    case TSDB_DATA_TYPE_NCHAR:
    case TSDB_DATA_TYPE_VARCHAR:
    case TSDB_DATA_TYPE_VARBINARY:
    case TSDB_DATA_TYPE_JSON:
    case TSDB_DATA_TYPE_GEOMETRY:
      if (qptCtx.param.correctExpected || QPT_MID_PROB()) {
        pNode->datum.p = (char*)value;
      } else {
      }
      taosMemoryFree(value);
      pNode->datum.p = NULL;
      break;
    case TSDB_DATA_TYPE_DECIMAL:
    case TSDB_DATA_TYPE_BLOB:
    case TSDB_DATA_TYPE_MEDIUMBLOB:
      taosMemoryFree(value);
      pNode->datum.p = NULL;
      break;
    default:
      taosMemoryFree(value);
      break;
  }
}


SNode* qptMakeValueNode(uint8_t valType, SNode** ppNode) {
  if (QPT_NCORRECT_LOW_PROB()) {
    return qptMakeRandNode(ppNode);
  }

  SValueNode* pVal = NULL;
  nodesMakeNode(QUERY_NODE_VALUE, (SNode**)&pVal);

  int32_t valBytes;
  void* pValue = NULL;
  qptGetRandValue(&valType, &valBytes, &pValue);
  
  pVal->node.resType.type = valType;
  pVal->node.resType.bytes = valBytes;
  
  qptNodesSetValueNodeValue(pVal, pValue);

  *ppNode = (SNode*)pVal;

  return *ppNode;
}

SNode* qptMakeFunctionNode(SNode** ppNode) {
  if (QPT_NCORRECT_LOW_PROB()) {
    return qptMakeRandNode(ppNode);
  }

  SFunctionNode* pFunc = NULL;
  nodesMakeNode(QUERY_NODE_FUNCTION, (SNode**)&pFunc);

  if (QPT_CORRECT_HIGH_PROB()) {
    int32_t funcIdx = taosRand() % funcMgtBuiltinsNum;
    const char* funcName = fmGetFuncName(funcIdx);
    strcpy(pFunc->functionName, funcName);
    // taosMemoryFree(funcName);
    fmGetFuncInfo(pFunc, NULL, 0);
  } else {
    int32_t funcIdx = taosRand();
    if (QPT_RAND_BOOL_V) {
      strcpy(pFunc->functionName, "invalidFuncName");
    } else {
      pFunc->functionName[0] = 0;
    }
    fmGetFuncInfo(pFunc, NULL, 0);
  }
  
  qptCtx.makeCtx.nodeLevel++;  

  if (QPT_CORRECT_HIGH_PROB()) {
    // TODO
  } else {
    int32_t paramNum = taosRand() % QPT_MAX_FUNC_PARAM;
    for (int32_t i = 0; i < paramNum; ++i) {
      SNode* pNode = NULL;
      qptMakeExprNode(&pNode);
      qptNodesListMakeStrictAppend(&pFunc->pParameterList, pNode);
    }
  }

  *ppNode = (SNode*)pFunc;

  return *ppNode;
}




SNode* qptMakeLogicCondNode(SNode** ppNode) {
  if (QPT_NCORRECT_LOW_PROB()) {
    return qptMakeRandNode(ppNode);
  }

  SLogicConditionNode* pLogic = NULL;
  nodesMakeNode(QUERY_NODE_LOGIC_CONDITION, (SNode**)&pLogic);

  if (QPT_CORRECT_HIGH_PROB()) {
    pLogic->condType = (taosRand() % 3) ? ((taosRand() % 2) ? LOGIC_COND_TYPE_AND : LOGIC_COND_TYPE_OR) : LOGIC_COND_TYPE_NOT;
  } else {
    pLogic->condType = (ELogicConditionType)taosRand();
  }
  
  qptCtx.makeCtx.nodeLevel++;  
  
  int32_t paramNum = QPT_CORRECT_HIGH_PROB() ? (taosRand() % QPT_MAX_LOGIC_PARAM + 1) : (taosRand() % QPT_MAX_LOGIC_PARAM);
  for (int32_t i = 0; i < paramNum; ++i) {
    SNode* pNode = NULL;
    qptMakeExprNode(&pNode);
    qptNodesListMakeStrictAppend(&pLogic->pParameterList, pNode);
  }

  *ppNode = (SNode*)pLogic;

  return *ppNode;
}

SNode* qptMakeNodeListNode(QPT_NODE_TYPE nodeType, SNode** ppNode) {
  if (QPT_NCORRECT_LOW_PROB()) {
    return qptMakeRandNode(ppNode);
  }

  SNode* pTmp = NULL;
  if (NULL == ppNode) {
    ppNode = &pTmp;
  }

  SNodeListNode* pList = NULL;
  nodesMakeNode(QUERY_NODE_NODE_LIST, (SNode**)&pList);

  qptCtx.makeCtx.nodeLevel++;  

  qptMakeNodeList(nodeType, &pList->pNodeList);

  *ppNode = (SNode*)pList; 

  return *ppNode;
}

SNode* qptMakeTempTableNode(SNode** ppNode) {
  if (QPT_NCORRECT_LOW_PROB()) {
    return qptMakeRandNode(ppNode);
  }

  STempTableNode* pTemp = NULL;
  TD_ALWAYS_ASSERT(0 == nodesMakeNode(QUERY_NODE_TEMP_TABLE, (SNode**)&pTemp));

  if (QPT_CORRECT_HIGH_PROB()) {
    // TODO
  }

  *ppNode = (SNode*)pTemp;

  return *ppNode;
}

SNode* qptMakeJoinTableNode(SNode** ppNode) {
  if (QPT_NCORRECT_LOW_PROB()) {
    return qptMakeRandNode(ppNode);
  }

  SJoinTableNode* pJoin = NULL;
  TD_ALWAYS_ASSERT(0 == nodesMakeNode(QUERY_NODE_JOIN_TABLE, (SNode**)&pJoin));

  if (QPT_CORRECT_HIGH_PROB()) {
    // TODO
  }

  *ppNode = (SNode*)pJoin;

  return *ppNode;
}

SNode* qptMakeRealTableNode(SNode** ppNode) {
  if (QPT_NCORRECT_LOW_PROB()) {
    return qptMakeRandNode(ppNode);
  }

  SRealTableNode* pReal = NULL;
  TD_ALWAYS_ASSERT(0 == nodesMakeNode(QUERY_NODE_REAL_TABLE, (SNode**)&pReal));

  if (QPT_CORRECT_HIGH_PROB()) {
    // TODO
  }

  *ppNode = (SNode*)pReal;

  return *ppNode;
}



SNode* qptMakeNonRealTableNode(SNode** ppNode) {
  if (QPT_NCORRECT_LOW_PROB()) {
    return qptMakeRandNode(ppNode);
  }

  if (QPT_CORRECT_HIGH_PROB()) {
    if (QPT_RAND_BOOL_V) {
      qptMakeTempTableNode(ppNode);
    } else {
      qptMakeJoinTableNode(ppNode);
    }
  } else {
    qptMakeRealTableNode(ppNode);
  }

  return *ppNode;
}

SNode* qptMakeExprNode(SNode** ppNode) {
  SNode* pNode = NULL;
  if (NULL == ppNode) {
    ppNode = &pNode;
  }

  if (QPT_NCORRECT_LOW_PROB()) {
    return qptMakeRandNode(ppNode);
  }
  
  int32_t nodeTypeMaxValue = 9;
  if (qptCtx.makeCtx.nodeLevel >= QPT_MAX_NODE_LEVEL) {
    nodeTypeMaxValue = 2;
  }

  switch (taosRand() % nodeTypeMaxValue) {
    case 0:
      qptMakeColumnNode(ppNode);
      break;
    case 1:
      qptMakeValueNode(-1, ppNode);
      break;
    case 2:
      qptMakeFunctionNode(ppNode);
      break;
    case 3:
      qptMakeLogicCondNode(ppNode);
      break;
    case 4:
      qptMakeNodeListNode(QPT_NODE_EXPR, ppNode);
      break;
    case 5:
      qptMakeOperatorNode(ppNode);
      break;
    case 6:
      qptMakeNonRealTableNode(ppNode);
      break;
    case 7:
      qptMakeCaseWhenNode(ppNode);
      break;
    case 8:
      qptMakeWhenThenNode(ppNode);
      break;
    default:
      TD_ALWAYS_ASSERT(0);
      break;
  }

  return *ppNode;
}


SNode* qptMakeLimitNode(SNode** ppNode) {
  SNode* pNode = NULL;
  int32_t code = 0;
  if (QPT_NCORRECT_LOW_PROB()) {
    return qptMakeRandNode(&pNode);
  }
  
  TD_ALWAYS_ASSERT(0 == nodesMakeNode(QUERY_NODE_LIMIT, &pNode));
  TD_ALWAYS_ASSERT(pNode);

  SLimitNode* pLimit = (SLimitNode*)pNode;

  if (!qptCtx.param.correctExpected) {
    if (taosRand() % 2) {
      code = nodesMakeNode(QUERY_NODE_VALUE, (SNode**)&pLimit->limit);
      TD_ALWAYS_ASSERT(pLimit->limit);
      pLimit->limit->node.resType.type = TSDB_DATA_TYPE_BIGINT;
      pLimit->limit->node.resType.bytes = tDataTypes[TSDB_DATA_TYPE_BIGINT].bytes;
      pLimit->limit->datum.i = taosRand() * ((taosRand() % 2) ? 1 : -1);
    }
    if (taosRand() % 2) {
      code = nodesMakeNode(QUERY_NODE_VALUE, (SNode**)&pLimit->offset);
      TD_ALWAYS_ASSERT(pLimit->offset);
      pLimit->offset->node.resType.type = TSDB_DATA_TYPE_BIGINT;
      pLimit->offset->node.resType.bytes = tDataTypes[TSDB_DATA_TYPE_BIGINT].bytes;
      pLimit->offset->datum.i = taosRand() * ((taosRand() % 2) ? 1 : -1);
    }
  } else {
    pLimit->limit->datum.i = taosRand();
    if (taosRand() % 2) {
      code = nodesMakeNode(QUERY_NODE_VALUE, (SNode**)&pLimit->offset);
      TD_ALWAYS_ASSERT(pLimit->offset);
      pLimit->offset->node.resType.type = TSDB_DATA_TYPE_BIGINT;
      pLimit->offset->node.resType.bytes = tDataTypes[TSDB_DATA_TYPE_BIGINT].bytes;
      pLimit->offset->datum.i = taosRand();
    }
  }

  *ppNode = pNode;

  return pNode;
}


SNode* qptMakeWindowOffsetNode(SNode** ppNode) {
  if (QPT_NCORRECT_LOW_PROB()) {
    return qptMakeRandNode(ppNode);
  }

  SNode* pNode = NULL;
  TD_ALWAYS_ASSERT(0 == nodesMakeNode(QUERY_NODE_WINDOW_OFFSET, &pNode));
  TD_ALWAYS_ASSERT(pNode);

  SWindowOffsetNode* pWinOffset = (SWindowOffsetNode*)pNode;  
  qptMakeValueNode(TSDB_DATA_TYPE_BIGINT, &pWinOffset->pStartOffset);
  qptMakeValueNode(TSDB_DATA_TYPE_BIGINT, &pWinOffset->pEndOffset);

  *ppNode = pNode;
  
  return pNode;
}

void qptSaveMakeNodeCtx() {
  qptCtx.makeCtxBak.nodeLevel = qptCtx.makeCtx.nodeLevel;
}

void qptRestoreMakeNodeCtx() {
  qptCtx.makeCtx.nodeLevel = qptCtx.makeCtxBak.nodeLevel;
}


void qptResetTableCols() {
  SNode* pTmp = NULL;
  FOREACH(pTmp, qptCtx.param.tbl.pColList) {
    ((SQPTCol*)pTmp)->inUse = 0;
  }
  FOREACH(pTmp, qptCtx.param.tbl.pTagList) {
    ((SQPTCol*)pTmp)->inUse = 0;
  }
}

void qptResetMakeNodeCtx() {
  SQPTMakeNodeCtx* pCtx = &qptCtx.makeCtx;
  pCtx->nodeLevel = 1;

  if (pCtx->fromTable) {
    qptResetTableCols();
  }
}

void qptInitMakeNodeCtx(bool fromTable, bool onlyTag, bool onlyCol, int16_t inputBlockId, SNodeList* pInputList) {
  SQPTMakeNodeCtx* pCtx = &qptCtx.makeCtx;
    
  pCtx->onlyTag = onlyTag;
  pCtx->fromTable = fromTable;
  pCtx->onlyCol = onlyCol;

  if (NULL == pInputList) {
    if (fromTable) {
      inputBlockId = (qptCtx.buildCtx.pCurr && qptCtx.buildCtx.pCurr->pOutputDataBlockDesc) ? qptCtx.buildCtx.pCurr->pOutputDataBlockDesc->dataBlockId : taosRand();
      pInputList = onlyTag ? qptCtx.param.tbl.pTagList : (onlyCol ? qptCtx.param.tbl.pColList : qptCtx.param.tbl.pColTagList); 
    } else if (qptCtx.buildCtx.pChild && qptCtx.buildCtx.pChild->pOutputDataBlockDesc) {
      inputBlockId = qptCtx.buildCtx.pChild->pOutputDataBlockDesc->dataBlockId;
      pInputList = qptCtx.buildCtx.pChild->pOutputDataBlockDesc->pSlots;
    }
  }

  pCtx->inputBlockId = inputBlockId;
  pCtx->pInputList = pInputList;
  
  qptResetMakeNodeCtx();
}

SNode* qptMakeConditionNode() {
  SNode* pNode = NULL;
  qptMakeExprNode(&pNode);
  
  return pNode;
}


SNode* qptMakeSlotDescNode(const char* pName, const SNode* pNode, int16_t slotId, bool output, bool reserve) {
  SSlotDescNode* pSlot = NULL;
  if (QPT_NCORRECT_LOW_PROB()) {
    return qptMakeRandNode((SNode**)&pSlot);
  }

  TD_ALWAYS_ASSERT(0 == nodesMakeNode(QUERY_NODE_SLOT_DESC, (SNode**)&pSlot));
  
  QPT_RAND_BOOL_V ? (pSlot->name[0] = 0) : snprintf(pSlot->name, sizeof(pSlot->name), "%s", pName);
  pSlot->slotId = QPT_CORRECT_HIGH_PROB() ? slotId : taosRand();
  if (QPT_CORRECT_HIGH_PROB()) {
    pSlot->dataType = ((SExprNode*)pNode)->resType;
  } else {
    qptGetRandValue(&pSlot->dataType.type, &pSlot->dataType.bytes, NULL);
  }
  
  pSlot->reserve = reserve;
  pSlot->output = output;
  
  return (SNode*)pSlot;
}


SNode* qptMakeDataBlockDescNode(bool forSink) {
  if (QPT_NCORRECT_LOW_PROB()) {
    return qptMakeRandNode(NULL);
  }

  SDataBlockDescNode* pDesc = NULL;
  TD_ALWAYS_ASSERT(0 == nodesMakeNode(QUERY_NODE_DATABLOCK_DESC, (SNode**)&pDesc));
  
  pDesc->dataBlockId = QPT_CORRECT_HIGH_PROB() ? (forSink ? (qptCtx.buildCtx.nextBlockId - 1) : qptCtx.buildCtx.nextBlockId++) : QPT_RAND_INT_V;
  pDesc->precision = QPT_CORRECT_HIGH_PROB() ? qptCtx.param.db.precision : QPT_RAND_INT_V;

  return (SNode*)pDesc;
}

SNode* qptMakeDataBlockDescNodeFromNode(bool forSink) {
  if (QPT_NCORRECT_LOW_PROB()) {
    return qptMakeRandNode(NULL);
  }

  SDataBlockDescNode* pDesc = NULL;
  SDataBlockDescNode* pInput = qptCtx.buildCtx.pCurr ? qptCtx.buildCtx.pCurr->pOutputDataBlockDesc : NULL;
  SNode* pTmp = NULL, *pTmp2 = NULL;

  if (QPT_VALID_DESC(pInput)) {
    if (QPT_CORRECT_HIGH_PROB()) {
      nodesCloneNode((SNode*)pInput, (SNode**)&pDesc);
    } else {
      TD_ALWAYS_ASSERT(0 == nodesMakeNode(QUERY_NODE_DATABLOCK_DESC, (SNode**)&pDesc));

      pDesc->dataBlockId = QPT_CORRECT_HIGH_PROB() ? pInput->dataBlockId : QPT_RAND_INT_V;
      pDesc->precision = QPT_CORRECT_HIGH_PROB() ? pInput->precision : QPT_RAND_INT_V;
      pDesc->totalRowSize = QPT_CORRECT_HIGH_PROB() ? pInput->totalRowSize : QPT_RAND_INT_V;
      pDesc->outputRowSize = QPT_CORRECT_HIGH_PROB() ? pInput->outputRowSize : QPT_RAND_INT_V;

      FOREACH(pTmp, pInput->pSlots) {
        if (QPT_RAND_BOOL_V) {
          nodesCloneNode(pTmp, &pTmp2);
          qptNodesListMakeStrictAppend(&pDesc->pSlots, pTmp2);
        }
      }
    }
  } else {
    TD_ALWAYS_ASSERT(0 == nodesMakeNode(QUERY_NODE_DATABLOCK_DESC, (SNode**)&pDesc));
    
    pDesc->dataBlockId = QPT_CORRECT_HIGH_PROB() ? (forSink ? (qptCtx.buildCtx.nextBlockId - 1) : qptCtx.buildCtx.nextBlockId++) : QPT_RAND_INT_V;
    pDesc->precision = QPT_CORRECT_HIGH_PROB() ? qptCtx.param.db.precision : QPT_RAND_INT_V;
    pDesc->totalRowSize = QPT_RAND_INT_V;
    pDesc->outputRowSize = QPT_RAND_INT_V;

    int32_t slotNum = taosRand() % QPT_MAX_COLUMN_NUM;
    for (int32_t i = 0; i < slotNum; ++i) {
      pTmp2 = qptMakeExprNode(NULL);
      if (QPT_CORRECT_HIGH_PROB()) {
        pTmp = qptMakeSlotDescNode(NULL, pTmp2, i, QPT_RAND_BOOL_V, QPT_RAND_BOOL_V);
        nodesDestroyNode(pTmp2);
      } else {
        pTmp = pTmp2;
      }

      qptNodesListMakeStrictAppend(&pDesc->pSlots, pTmp);
    }
  }

  return (SNode*)pDesc;
}



SNode* qptMakeTargetNode(SNode* pNode, int64_t dataBlockId, int16_t slotId, SNode** pOutput) {
  if (QPT_NCORRECT_LOW_PROB()) {
    nodesDestroyNode(pNode);
    return qptMakeRandNode(pOutput);
  }

  STargetNode* pTarget = NULL;
  TD_ALWAYS_ASSERT(0 == nodesMakeNode(QUERY_NODE_TARGET, (SNode**)&pTarget));

  pTarget->dataBlockId = QPT_CORRECT_HIGH_PROB() ? dataBlockId : taosRand();
  pTarget->slotId = QPT_CORRECT_HIGH_PROB() ? slotId : taosRand();
  pTarget->pExpr = QPT_CORRECT_HIGH_PROB() ? pNode : qptMakeRandNode(NULL);
  if (pTarget->pExpr != pNode) {
    nodesDestroyNode(pNode);
  }
  
  *pOutput = (SNode*)pTarget;

  return *pOutput;
}

SNode* qptMakeDownstreamSrcNode(SNode** ppNode) {
  if (QPT_NCORRECT_LOW_PROB()) {
    return qptMakeRandNode(ppNode);
  }

  SDownstreamSourceNode* pDs = NULL;
  nodesMakeNode(QUERY_NODE_DOWNSTREAM_SOURCE, (SNode**)&pDs);

  pDs->addr.nodeId = qptCtx.param.vnode.vgId;
  memcpy(&pDs->addr.epSet, &qptCtx.param.vnode.epSet, sizeof(pDs->addr.epSet));
  pDs->taskId = (QPT_CORRECT_HIGH_PROB() && qptCtx.buildCtx.pCurrTask) ? qptCtx.buildCtx.pCurrTask->id.taskId : taosRand();
  pDs->sId = QPT_CORRECT_HIGH_PROB() ? 0 : taosRand();
  pDs->execId = taosRand();
  pDs->fetchMsgType = QPT_CORRECT_HIGH_PROB() ? (QPT_RAND_BOOL_V ? TDMT_SCH_FETCH : TDMT_SCH_MERGE_FETCH) : taosRand();
  pDs->localExec = QPT_RAND_BOOL_V;

  *ppNode = (SNode*)pDs;

  return *ppNode;
}

SNode* qptMakeOrderByExprNode(SNode** ppNode) {
  if (QPT_NCORRECT_LOW_PROB()) {
    return qptMakeRandNode(ppNode);
  }

  SOrderByExprNode* pOrder = NULL;
  nodesMakeNode(QUERY_NODE_ORDER_BY_EXPR, (SNode**)&pOrder);

  qptInitMakeNodeCtx(QPT_CORRECT_HIGH_PROB() ? false : true, QPT_RAND_BOOL_V, QPT_RAND_BOOL_V, 0, NULL);
  qptMakeExprNode(&pOrder->pExpr);
  
  pOrder->order = (EOrder)(QPT_CORRECT_HIGH_PROB() ? (QPT_RAND_BOOL_V ? ORDER_ASC : ORDER_DESC) : taosRand());
  pOrder->nullOrder = qptGetRandNullOrder();

  *ppNode = (SNode*)pOrder;

  return *ppNode;
}

SNode* qptMakeSubplanNode(SNode** ppNode) {
  if (QPT_NCORRECT_LOW_PROB()) {
    return qptMakeRandNode(ppNode);
  }

  *ppNode = (SNode*)qptCreateSubplanNode(QUERY_NODE_PHYSICAL_SUBPLAN);

  return *ppNode;
}




SPhysiNode* qptCreatePhysiNode(int32_t nodeType) {
  SPhysiNode* pPhysiNode = NULL;
  TD_ALWAYS_ASSERT(0 == nodesMakeNode((ENodeType)nodeType, (SNode**)&pPhysiNode));
  TD_ALWAYS_ASSERT(pPhysiNode);
  
  qptCtx.buildCtx.pCurr = pPhysiNode;

  qptMakeLimitNode(&pPhysiNode->pLimit);
  qptMakeLimitNode(&pPhysiNode->pSlimit);
  pPhysiNode->dynamicOp = qptGetDynamicOp();
  pPhysiNode->inputTsOrder = qptGetCurrTsOrder();

  pPhysiNode->pOutputDataBlockDesc = (SDataBlockDescNode*)qptMakeDataBlockDescNode(false);

  return pPhysiNode;
}

void qptPostCreatePhysiNode(SPhysiNode* pPhysiNode) {
  pPhysiNode->outputTsOrder = qptGetCurrTsOrder();

  if (QPT_RAND_BOOL_V) {
    qptInitMakeNodeCtx((QPT_CORRECT_HIGH_PROB() && qptCtx.buildCtx.pChild) ? false : true, QPT_RAND_BOOL_V, QPT_RAND_BOOL_V, 0, NULL);
    pPhysiNode->pConditions = qptMakeConditionNode();
  }
  
}

void qptMarkTableInUseCols(int32_t colNum, int32_t totalColNum) {
  if (colNum >= totalColNum) {
    for (int32_t i = 0; i < totalColNum; ++i) {
      SQPTCol* pNode = (SQPTCol*)nodesListGetNode(qptCtx.makeCtx.pInputList, i);
      TD_ALWAYS_ASSERT(pNode->type == QPT_QUERY_NODE_COL);
      pNode->inUse = 1;
    }
    return;
  }
  
  int32_t colInUse = 0;
  do {
    int32_t colIdx = taosRand() % totalColNum;
    SQPTCol* pNode = (SQPTCol*)nodesListGetNode(qptCtx.makeCtx.pInputList, colIdx);
    TD_ALWAYS_ASSERT(pNode->type == QPT_QUERY_NODE_COL);

    if (pNode->inUse) {
      continue;
    }

    pNode->inUse = 1;
    colInUse++;
  } while (colInUse < colNum);
}


void qptMakeTableScanColList(       SNodeList** ppCols) {
  if (QPT_NCORRECT_LOW_PROB()) {
    if (QPT_RAND_BOOL_V) {
      nodesMakeList(ppCols);
    } else {
      *ppCols = NULL;
    }
    
    return;
  }
  
  int32_t colNum = (QPT_CORRECT_HIGH_PROB() && qptCtx.makeCtx.pInputList) ? (taosRand() % qptCtx.makeCtx.pInputList->length + 1) : (taosRand() % QPT_MAX_COLUMN_NUM);
  int32_t colAdded = 0;

  if (qptCtx.makeCtx.pInputList) {
    if (QPT_CORRECT_HIGH_PROB()) {
      qptMarkTableInUseCols(colNum, qptCtx.makeCtx.pInputList->length);
      
      for (int32_t i = 0; colAdded < colNum; ++i) {
        int32_t idx = (i < qptCtx.makeCtx.pInputList->length) ? i : (taosRand() % qptCtx.makeCtx.pInputList->length);
        SQPTCol* pNode = (SQPTCol*)nodesListGetNode(qptCtx.makeCtx.pInputList, idx);
        TD_ALWAYS_ASSERT(pNode->type == QPT_QUERY_NODE_COL);
        
        if (0 == pNode->inUse) {
          continue;
        }

        TD_ALWAYS_ASSERT(0 == qptNodesListMakeStrictAppend(ppCols, qptMakeColumnFromTable(idx)));
        colAdded++;
      }

      return;
    }
    
    for (int32_t i = 0; i < colNum; ++i) {
      int32_t colIdx = taosRand();
      colIdx = (colIdx >= qptCtx.makeCtx.pInputList->length) ? -1 : colIdx;
      
      TD_ALWAYS_ASSERT(0 == qptNodesListMakeStrictAppend(ppCols, qptMakeColumnFromTable(colIdx)));
    }
  } else {
    for (int32_t i = 0; i < colNum; ++i) {
      int32_t colIdx = taosRand();
      TD_ALWAYS_ASSERT(0 == qptNodesListMakeStrictAppend(ppCols, qptMakeColumnFromTable(colIdx)));
    }
  }
}


void qptCreateTableScanCols(       int16_t blockId, SNodeList** ppList) {
  qptInitMakeNodeCtx(QPT_CORRECT_HIGH_PROB() ? true : false, QPT_CORRECT_HIGH_PROB() ? false : true, QPT_CORRECT_HIGH_PROB() ? true : false, 0, NULL);
  qptMakeTableScanColList(ppList);
}

void qptCreateTableScanPseudoCols(       int16_t blockId, SNodeList** ppList) {
  qptInitMakeNodeCtx(QPT_CORRECT_HIGH_PROB() ? true : false, QPT_CORRECT_HIGH_PROB() ? true : false, QPT_CORRECT_HIGH_PROB() ? false : true, 0, NULL);
  qptMakeTableScanColList(ppList);
}


void qptAddDataBlockSlots(SNodeList* pList, SDataBlockDescNode* pDataBlockDesc) {
  if (NULL == pDataBlockDesc || QUERY_NODE_DATABLOCK_DESC != nodeType(pDataBlockDesc)) {
    return;
  }
  
  int16_t   nextSlotId = LIST_LENGTH(pDataBlockDesc->pSlots), slotId = 0;
  SNode*    pNode = NULL;
  bool output = QPT_RAND_BOOL_V;
  
  FOREACH(pNode, pList) {
    if (NULL == pNode) {
      continue;
    }
    
    SNode*      pExpr = QUERY_NODE_ORDER_BY_EXPR == nodeType(pNode) ? ((SOrderByExprNode*)pNode)->pExpr : pNode;
    if (QPT_CORRECT_HIGH_PROB()) {
      SNode* pDesc = QPT_CORRECT_HIGH_PROB() ? qptMakeSlotDescNode(NULL, pExpr, nextSlotId, output, QPT_RAND_BOOL_V) : qptMakeExprNode(NULL);
      TD_ALWAYS_ASSERT(0 == qptNodesListMakeStrictAppend(&pDataBlockDesc->pSlots, pDesc));
      pDataBlockDesc->totalRowSize += QPT_CORRECT_HIGH_PROB() ? ((SExprNode*)pExpr)->resType.bytes : taosRand();
      if (output && QPT_RAND_BOOL_V) {
        pDataBlockDesc->outputRowSize += QPT_CORRECT_HIGH_PROB() ? ((SExprNode*)pExpr)->resType.bytes : taosRand();
      }
    }
    
    slotId = nextSlotId;
    ++nextSlotId;

    if (QPT_CORRECT_HIGH_PROB()) {
      SNode* pTarget = NULL;
      qptMakeTargetNode(pNode, pDataBlockDesc->dataBlockId, slotId, &pTarget);
      REPLACE_NODE(pTarget);
    }
  }
}

SNode* qptMakeSpecTypeNode(QPT_NODE_TYPE nodeType, SNode** ppNode) {
  switch (nodeType) {
    case QPT_NODE_COLUMN:
      return qptMakeColumnNode(ppNode);
    case QPT_NODE_FUNCTION:
      return qptMakeFunctionNode(ppNode);
    case QPT_NODE_EXPR:
      return qptMakeExprNode(ppNode);
    case QPT_NODE_VALUE:
      return qptMakeValueNode(-1, ppNode);
    default:
      break;
  }

  return qptMakeRandNode(ppNode);
}


void qptMakeRandNodeList(SNodeList** ppList) {
  qptSaveMakeNodeCtx();

  int32_t exprNum = taosRand() % QPT_MAX_COLUMN_NUM + (QPT_CORRECT_HIGH_PROB() ? 1 : 0);
  for (int32_t i = 0; i < exprNum; ++i) {
    SNode* pNode = NULL;
    qptRestoreMakeNodeCtx();
    qptMakeSpecTypeNode((QPT_NODE_TYPE)(taosRand() % (QPT_NODE_MAX_VALUE + 1)), &pNode);
    qptNodesListMakeStrictAppend(ppList, pNode);
  }
}


void qptMakeExprList(SNodeList** ppList) {
  qptSaveMakeNodeCtx();

  int32_t exprNum = taosRand() % QPT_MAX_COLUMN_NUM + (QPT_CORRECT_HIGH_PROB() ? 1 : 0);
  for (int32_t i = 0; i < exprNum; ++i) {
    SNode* pNode = NULL;
    qptRestoreMakeNodeCtx();
    qptMakeExprNode(&pNode);
    qptNodesListMakeStrictAppend(ppList, pNode);
  }
}

void qptMakeValueList(SNodeList** ppList) {
  qptSaveMakeNodeCtx();

  int32_t colNum = taosRand() % QPT_MAX_COLUMN_NUM + (QPT_CORRECT_HIGH_PROB() ? 1 : 0);
  for (int32_t i = 0; i < colNum; ++i) {
    SNode* pNode = NULL;
    qptRestoreMakeNodeCtx();
    qptMakeValueNode(-1, &pNode);
    qptNodesListMakeStrictAppend(ppList, pNode);
  }
}

void qptMakeColumnList(SNodeList** ppList) {
  qptSaveMakeNodeCtx();

  int32_t colNum = taosRand() % QPT_MAX_COLUMN_NUM + (QPT_CORRECT_HIGH_PROB() ? 1 : 0);
  for (int32_t i = 0; i < colNum; ++i) {
    SNode* pNode = NULL;
    qptRestoreMakeNodeCtx();
    qptMakeColumnNode(&pNode);
    qptNodesListMakeStrictAppend(ppList, pNode);
  }
}

void qptMakeTargetList(QPT_NODE_TYPE nodeType, int64_t datablockId, SNodeList** ppList) {
  qptSaveMakeNodeCtx();

  int32_t tarNum = taosRand() % QPT_MAX_COLUMN_NUM + (QPT_CORRECT_HIGH_PROB() ? 1 : 0);
  for (int32_t i = 0; i < tarNum; ++i) {
    SNode* pNode = NULL, *pExpr = NULL;
    qptRestoreMakeNodeCtx();
    qptMakeSpecTypeNode(nodeType, &pExpr);
    qptMakeTargetNode(pExpr, datablockId, i, &pNode);
    qptNodesListMakeStrictAppend(ppList, pNode);
  }
}

void qptMakeFunctionList(SNodeList** ppList) {
  qptSaveMakeNodeCtx();

  int32_t funcNum = taosRand() % QPT_MAX_COLUMN_NUM + (QPT_CORRECT_HIGH_PROB() ? 1 : 0);
  for (int32_t i = 0; i < funcNum; ++i) {
    SNode* pNode = NULL;
    qptRestoreMakeNodeCtx();
    qptMakeFunctionNode(&pNode);
    qptNodesListMakeStrictAppend(ppList, pNode);
  }
}


void qptMakeDownstreamSrcList(SNodeList** ppList) {
  qptSaveMakeNodeCtx();

  int32_t dsNum = taosRand() % QPT_MAX_DS_SRC_NUM + (QPT_CORRECT_HIGH_PROB() ? 1 : 0);
  for (int32_t i = 0; i < dsNum; ++i) {
    SNode* pNode = NULL;
    qptRestoreMakeNodeCtx();
    qptMakeDownstreamSrcNode(&pNode);
    qptNodesListMakeStrictAppend(ppList, pNode);
  }
}


void qptMakeOrerByExprList(SNodeList** ppList) {
  qptSaveMakeNodeCtx();

  int32_t orderNum = taosRand() % QPT_MAX_ORDER_BY_NUM + (QPT_CORRECT_HIGH_PROB() ? 1 : 0);
  for (int32_t i = 0; i < orderNum; ++i) {
    SNode* pNode = NULL;
    qptRestoreMakeNodeCtx();
    qptMakeOrderByExprNode(&pNode);
    qptNodesListMakeStrictAppend(ppList, pNode);
  }
}


void qptMakeSubplanList(SNodeList** ppList) {
  qptSaveMakeNodeCtx();

  int32_t planNum = taosRand() % QPT_MAX_LEVEL_SUBPLAN_NUM + (QPT_CORRECT_HIGH_PROB() ? 1 : 0);
  for (int32_t i = 0; i < planNum; ++i) {
    SNode* pNode = NULL;
    qptRestoreMakeNodeCtx();
    qptMakeSubplanNode(&pNode);
    qptNodesListMakeStrictAppend(ppList, pNode);
  }
}

void qptMakeSpecTypeNodeList(QPT_NODE_TYPE nodeType, SNodeList** ppList) {
  switch (nodeType) {
    case QPT_NODE_COLUMN:
      return qptMakeColumnList(ppList);
    case QPT_NODE_FUNCTION:
      return qptMakeFunctionList(ppList);
    case QPT_NODE_EXPR:
      return qptMakeExprList(ppList);
    case QPT_NODE_VALUE:
      return qptMakeValueList(ppList);
    case QPT_NODE_SUBPLAN:
      return qptMakeSubplanList(ppList);
    default:
      break;
  }

  return qptMakeRandNodeList(ppList);
}


void qptMakeNodeList(QPT_NODE_TYPE nodeType, SNodeList** ppList) {
  qptMakeSpecTypeNodeList(nodeType, ppList);
}



void qptMakeAppendToTargetList(SNodeList* pInputList, int16_t blockId, SNodeList** ppOutList) {
  SNode* pNode = NULL;
  FOREACH(pNode, pInputList) {
    if (QPT_CORRECT_HIGH_PROB()) {
      SNode* pTarget = NULL;
      int16_t slotId = ((*ppOutList) && (*ppOutList)->length) ? (*ppOutList)->length : 0;
      qptMakeTargetNode(pNode, blockId, slotId, &pTarget);
      qptNodesListMakeStrictAppend(ppOutList, pTarget);
    }
  }
}

void qptCreateScanPhysiNodeImpl(         SScanPhysiNode* pScan) {
  SDataBlockDescNode* pDesc = pScan->node.pOutputDataBlockDesc;
  int16_t blockId = (QPT_CORRECT_HIGH_PROB() && QPT_VALID_DESC(pDesc)) ? pDesc->dataBlockId : taosRand();
  qptCreateTableScanCols(blockId, &pScan->pScanCols);

  qptAddDataBlockSlots(pScan->pScanCols, pDesc);

  if (taosRand() % 2) {
    blockId = (QPT_CORRECT_HIGH_PROB() && QPT_VALID_DESC(pDesc)) ? pDesc->dataBlockId : taosRand();
    qptCreateTableScanPseudoCols(blockId, &pScan->pScanPseudoCols);
  }
  
  qptAddDataBlockSlots(pScan->pScanPseudoCols, pDesc);
  
  pScan->uid = QPT_CORRECT_HIGH_PROB() ? qptCtx.param.tbl.uid : taosRand();
  pScan->suid = QPT_CORRECT_HIGH_PROB() ? qptCtx.param.tbl.suid : taosRand();
  pScan->tableType = QPT_CORRECT_HIGH_PROB() ? qptCtx.param.tbl.tblType : taosRand();
  pScan->groupOrderScan = (taosRand() % 2) ? true : false;

  SName tblName = {0};
  toName(1, qptCtx.param.db.dbName, qptCtx.param.tbl.tblName, &tblName);
  if (QPT_CORRECT_HIGH_PROB()) {
    memcpy(&pScan->tableName, &tblName, sizeof(SName));
  } else {
    pScan->tableName.acctId = 0;
    pScan->tableName.dbname[0] = 0;
    pScan->tableName.tname[0] = 0;
  }
  
  qptCtx.buildCtx.currTsOrder = QPT_CORRECT_HIGH_PROB() ? qptCtx.buildCtx.currTsOrder : QPT_RAND_ORDER_V;
}



SNode* qptCreateTagScanPhysiNode(int32_t nodeType) {
  SPhysiNode* pPhysiNode = qptCreatePhysiNode(nodeType);

  STagScanPhysiNode* pTagScanNode = (STagScanPhysiNode*)pPhysiNode;
  pTagScanNode->onlyMetaCtbIdx = (taosRand() % 2) ? true : false;

  qptCreateScanPhysiNodeImpl(&pTagScanNode->scan);

  qptPostCreatePhysiNode(pPhysiNode);
  
  return (SNode*)pPhysiNode;
}

SNode* qptCreateTableScanPhysiNode(int32_t nodeType) {
  SPhysiNode* pPhysiNode = qptCreatePhysiNode(nodeType);

  STableScanPhysiNode* pTableScanNode = (STableScanPhysiNode*)pPhysiNode;
  pTableScanNode->scanSeq[0] = taosRand() % 4;
  pTableScanNode->scanSeq[1] = taosRand() % 4;
  pTableScanNode->scanRange.skey = taosRand();
  pTableScanNode->scanRange.ekey = taosRand();
  pTableScanNode->ratio = taosRand();
  pTableScanNode->dataRequired = taosRand();

  qptInitMakeNodeCtx(QPT_CORRECT_HIGH_PROB() ? true : false, QPT_RAND_BOOL_V, QPT_RAND_BOOL_V, 0, NULL);
  qptMakeFunctionList(&pTableScanNode->pDynamicScanFuncs);

  qptInitMakeNodeCtx(QPT_CORRECT_HIGH_PROB() ? true : false, QPT_CORRECT_HIGH_PROB() ? true : false, QPT_CORRECT_HIGH_PROB() ? false : true, 0, NULL);
  qptMakeColumnList(&pTableScanNode->pGroupTags);
  
  pTableScanNode->groupSort = QPT_RAND_BOOL_V;

  qptInitMakeNodeCtx(QPT_CORRECT_HIGH_PROB() ? true : false, QPT_CORRECT_HIGH_PROB() ? true : false, QPT_CORRECT_HIGH_PROB() ? false : true, 0, NULL);
  qptMakeExprList(&pTableScanNode->pTags);

  qptInitMakeNodeCtx(QPT_CORRECT_HIGH_PROB() ? true : false, QPT_RAND_BOOL_V, QPT_RAND_BOOL_V, 0, NULL);
  qptMakeExprNode(&pTableScanNode->pSubtable);
  pTableScanNode->interval = taosRand();
  pTableScanNode->offset = taosRand();
  pTableScanNode->sliding = taosRand();
  pTableScanNode->intervalUnit = taosRand();
  pTableScanNode->slidingUnit = taosRand();
  pTableScanNode->triggerType = taosRand();
  pTableScanNode->watermark = taosRand();
  pTableScanNode->igExpired = taosRand();
  pTableScanNode->assignBlockUid = QPT_RAND_BOOL_V;
  pTableScanNode->igCheckUpdate = taosRand();
  pTableScanNode->filesetDelimited = QPT_RAND_BOOL_V;
  pTableScanNode->needCountEmptyTable = QPT_RAND_BOOL_V;
  pTableScanNode->paraTablesSort = QPT_RAND_BOOL_V;
  pTableScanNode->smallDataTsSort = QPT_RAND_BOOL_V;

  qptCreateScanPhysiNodeImpl(&pTableScanNode->scan);

  qptPostCreatePhysiNode(pPhysiNode);
  
  return (SNode*)pPhysiNode;
}


SNode* qptCreateTableSeqScanPhysiNode(int32_t nodeType) {
  return qptCreateTableScanPhysiNode(nodeType);
}

SNode* qptCreateTableMergeScanPhysiNode(int32_t nodeType) {
  return qptCreateTableScanPhysiNode(nodeType);
}

SNode* qptCreateStreamScanPhysiNode(int32_t nodeType) {
  return qptCreateTableScanPhysiNode(nodeType);
}

SNode* qptCreateSysTableScanPhysiNode(int32_t nodeType) {
  SPhysiNode* pPhysiNode = qptCreatePhysiNode(nodeType);

  SSystemTableScanPhysiNode* pSysScanNode = (SSystemTableScanPhysiNode*)pPhysiNode;

  memcpy(&pSysScanNode->mgmtEpSet, &qptCtx.param.vnode.epSet, sizeof(pSysScanNode->mgmtEpSet));
  pSysScanNode->showRewrite = QPT_RAND_BOOL_V;
  pSysScanNode->accountId = QPT_CORRECT_HIGH_PROB() ? 1 : taosRand();
  pSysScanNode->sysInfo = QPT_RAND_BOOL_V;

  qptCreateScanPhysiNodeImpl(&pSysScanNode->scan);

  qptPostCreatePhysiNode(pPhysiNode);
  
  return (SNode*)pPhysiNode;
}

SNode* qptCreateBlockDistScanPhysiNode(int32_t nodeType) {
  SPhysiNode* pPhysiNode = qptCreatePhysiNode(nodeType);

  SBlockDistScanPhysiNode* pBlkScanNode = (SBlockDistScanPhysiNode*)pPhysiNode;

  qptCreateScanPhysiNodeImpl((SScanPhysiNode*)pBlkScanNode);

  qptPostCreatePhysiNode(pPhysiNode);
  
  return (SNode*)pPhysiNode;
}


SNode* qptCreateLastRowScanPhysiNode(int32_t nodeType) {
  SPhysiNode* pPhysiNode = qptCreatePhysiNode(nodeType);

  SLastRowScanPhysiNode* pLRScanNode = (SLastRowScanPhysiNode*)pPhysiNode;

  qptInitMakeNodeCtx(QPT_CORRECT_HIGH_PROB() ? true : false, QPT_CORRECT_HIGH_PROB() ? true : false, QPT_CORRECT_HIGH_PROB() ? false : true, 0, NULL);
  qptMakeColumnList(&pLRScanNode->pGroupTags);
  
  pLRScanNode->groupSort = QPT_RAND_BOOL_V;
  pLRScanNode->ignoreNull = QPT_RAND_BOOL_V;
  pLRScanNode->batchMultiTableRead = QPT_RAND_BOOL_V;

  if (QPT_CORRECT_HIGH_PROB()) {
    int16_t blockId = (QPT_CORRECT_HIGH_PROB() && pPhysiNode->pOutputDataBlockDesc) ? pPhysiNode->pOutputDataBlockDesc->dataBlockId : taosRand();    
    qptMakeAppendToTargetList(pLRScanNode->scan.pScanCols, blockId, &pLRScanNode->pTargets);
  }

  if (QPT_CORRECT_HIGH_PROB()) {
    int16_t blockId = (QPT_CORRECT_HIGH_PROB() && pPhysiNode->pOutputDataBlockDesc) ? pPhysiNode->pOutputDataBlockDesc->dataBlockId : taosRand();    
    qptMakeAppendToTargetList(pLRScanNode->scan.pScanPseudoCols, blockId, &pLRScanNode->pTargets);
  }

  if (QPT_RAND_BOOL_V) {
    int32_t funcNum = taosRand() % QPT_MAX_COLUMN_NUM;
    pLRScanNode->pFuncTypes = taosArrayInit(funcNum, sizeof(int32_t));
    TD_ALWAYS_ASSERT(pLRScanNode->pFuncTypes);
    for (int32_t i = 0; i < funcNum; ++i) {
      int32_t funcType = taosRand();
      taosArrayPush(pLRScanNode->pFuncTypes, &funcType);
    }
  }

  qptCreateScanPhysiNodeImpl(&pLRScanNode->scan);

  qptPostCreatePhysiNode(pPhysiNode);
  
  return (SNode*)pPhysiNode;
}

SNode* qptCreateTableCountScanPhysiNode(int32_t nodeType) {
  SNode* pNode = qptCreateLastRowScanPhysiNode(nodeType);
  if (QUERY_NODE_PHYSICAL_PLAN_TABLE_COUNT_SCAN_BY_TYPE == nodeType) {
    // BY_TYPE exists to carry a nonzero tbCountType filter; leaving it 0 would
    // make the node indistinguishable from a plain table count scan.
    static const int8_t kTypes[] = {TSDB_CHILD_TABLE, TSDB_NORMAL_TABLE, TSDB_VIRTUAL_NORMAL_TABLE,
                                    TSDB_VIRTUAL_CHILD_TABLE};
    ((STableCountScanPhysiNode*)pNode)->tbCountType = kTypes[taosRand() % (int32_t)(sizeof(kTypes) / sizeof(kTypes[0]))];
  }
  return pNode;
}


SNode* qptCreateProjectPhysiNode(int32_t nodeType) {
  SPhysiNode* pPhysiNode = qptCreatePhysiNode(nodeType);

  SProjectPhysiNode* pProject = (SProjectPhysiNode*)pPhysiNode;

  pProject->mergeDataBlock = QPT_RAND_BOOL_V;
  pProject->ignoreGroupId = QPT_RAND_BOOL_V;
  pProject->inputIgnoreGroup = QPT_RAND_BOOL_V;

  qptInitMakeNodeCtx(QPT_CORRECT_HIGH_PROB() ? false : true, QPT_RAND_BOOL_V, QPT_RAND_BOOL_V, 0, NULL);
  qptMakeExprList(&pProject->pProjections);

  qptAddDataBlockSlots(pProject->pProjections, pProject->node.pOutputDataBlockDesc);

  qptPostCreatePhysiNode(pPhysiNode);

  return (SNode*)pPhysiNode;
}


SNode* qptCreateMergeJoinPhysiNode(int32_t nodeType) {
  SPhysiNode* pPhysiNode = qptCreatePhysiNode(nodeType);

  SSortMergeJoinPhysiNode* pJoin = (SSortMergeJoinPhysiNode*)pPhysiNode;

  pJoin->joinType = (EJoinType)(taosRand() % JOIN_TYPE_MAX_VALUE + (QPT_CORRECT_HIGH_PROB() ? 0 : 1));
  pJoin->subType = (EJoinSubType)(taosRand() % JOIN_STYPE_MAX_VALUE + (QPT_CORRECT_HIGH_PROB() ? 0 : 1));
  qptMakeWindowOffsetNode(&pJoin->pWindowOffset);
  qptMakeLimitNode(&pJoin->pJLimit);
  pJoin->asofOpType = OPERATOR_ARRAY[taosRand() % (sizeof(OPERATOR_ARRAY)/sizeof(OPERATOR_ARRAY[0]))] + (QPT_CORRECT_HIGH_PROB() ? 0 : 1);

  qptInitMakeNodeCtx(QPT_CORRECT_HIGH_PROB() ? false : true, QPT_RAND_BOOL_V, QPT_RAND_BOOL_V, 0, NULL);
  qptMakeExprNode(&pJoin->leftPrimExpr);

  qptInitMakeNodeCtx(QPT_CORRECT_HIGH_PROB() ? false : true, QPT_RAND_BOOL_V, QPT_RAND_BOOL_V, 0, NULL);
  qptMakeExprNode(&pJoin->rightPrimExpr);

  pJoin->leftPrimSlotId = qptGetInputSlotId(qptCtx.buildCtx.pChild ? qptCtx.buildCtx.pChild->pOutputDataBlockDesc : NULL);
  pJoin->rightPrimSlotId = qptGetInputSlotId(qptCtx.buildCtx.pChild ? qptCtx.buildCtx.pChild->pOutputDataBlockDesc : NULL);

  qptInitMakeNodeCtx(QPT_CORRECT_HIGH_PROB() ? false : true, QPT_RAND_BOOL_V, QPT_RAND_BOOL_V, 0, NULL);
  qptMakeColumnList(&pJoin->pEqLeft);

  qptInitMakeNodeCtx(QPT_CORRECT_HIGH_PROB() ? false : true, QPT_RAND_BOOL_V, QPT_RAND_BOOL_V, 0, NULL);
  qptMakeColumnList(&pJoin->pEqRight);

  qptInitMakeNodeCtx(QPT_CORRECT_HIGH_PROB() ? false : true, QPT_RAND_BOOL_V, QPT_RAND_BOOL_V, 0, NULL);
  qptMakeExprNode(&pJoin->pPrimKeyCond);

  qptInitMakeNodeCtx(QPT_CORRECT_HIGH_PROB() ? false : true, QPT_RAND_BOOL_V, QPT_RAND_BOOL_V, 0, NULL);
  qptMakeExprNode(&pJoin->pColEqCond);

  qptInitMakeNodeCtx(QPT_CORRECT_HIGH_PROB() ? false : true, QPT_RAND_BOOL_V, QPT_RAND_BOOL_V, 0, NULL);
  qptMakeExprNode(&pJoin->pColOnCond);

  qptInitMakeNodeCtx(QPT_CORRECT_HIGH_PROB() ? false : true, QPT_RAND_BOOL_V, QPT_RAND_BOOL_V, 0, NULL);
  qptMakeExprNode(&pJoin->pFullOnCond);

  qptInitMakeNodeCtx(QPT_CORRECT_HIGH_PROB() ? false : true, QPT_RAND_BOOL_V, QPT_RAND_BOOL_V, 0, NULL);
  int16_t blockId = (QPT_CORRECT_HIGH_PROB() && pPhysiNode->pOutputDataBlockDesc) ? pPhysiNode->pOutputDataBlockDesc->dataBlockId : taosRand();
  qptMakeTargetList(QPT_NODE_EXPR, blockId, &pJoin->pTargets);

  for (int32_t i = 0; i < 2; i++) {
    pJoin->inputStat[i].inputRowNum = taosRand();
    pJoin->inputStat[i].inputRowSize = taosRand();
  }

  pJoin->seqWinGroup = QPT_RAND_BOOL_V;
  pJoin->grpJoin = QPT_RAND_BOOL_V;

  return (SNode*)pPhysiNode;
}

SNode* qptCreateHashAggPhysiNode(int32_t nodeType) {
  SPhysiNode* pPhysiNode = qptCreatePhysiNode(nodeType);

  SAggPhysiNode* pAgg = (SAggPhysiNode*)pPhysiNode;

  qptInitMakeNodeCtx(QPT_CORRECT_HIGH_PROB() ? false : true, QPT_RAND_BOOL_V, QPT_RAND_BOOL_V, 0, NULL);
  int16_t blockId = (QPT_CORRECT_HIGH_PROB() && pPhysiNode->pOutputDataBlockDesc) ? pPhysiNode->pOutputDataBlockDesc->dataBlockId : taosRand();
  qptMakeTargetList(QPT_NODE_EXPR, blockId, &pAgg->pExprs);

  qptInitMakeNodeCtx(QPT_CORRECT_HIGH_PROB() ? false : true, QPT_RAND_BOOL_V, QPT_RAND_BOOL_V, 0, NULL);
  blockId = (QPT_CORRECT_HIGH_PROB() && pPhysiNode->pOutputDataBlockDesc) ? pPhysiNode->pOutputDataBlockDesc->dataBlockId : taosRand();
  qptMakeTargetList(QPT_NODE_EXPR, blockId, &pAgg->pGroupKeys);

  qptInitMakeNodeCtx(QPT_CORRECT_HIGH_PROB() ? false : true, QPT_RAND_BOOL_V, QPT_RAND_BOOL_V, 0, NULL);
  blockId = (QPT_CORRECT_HIGH_PROB() && pPhysiNode->pOutputDataBlockDesc) ? pPhysiNode->pOutputDataBlockDesc->dataBlockId : taosRand();
  qptMakeTargetList(QPT_NODE_FUNCTION, blockId, &pAgg->pAggFuncs);
  
  pAgg->mergeDataBlock = QPT_RAND_BOOL_V;
  pAgg->groupKeyOptimized = QPT_RAND_BOOL_V;
  pAgg->hasCountLikeFunc = QPT_RAND_BOOL_V;

  return (SNode*)pPhysiNode;
}

SNode* qptCreateExchangePhysiNode(int32_t nodeType) {
  SPhysiNode* pPhysiNode = qptCreatePhysiNode(nodeType);

  SExchangePhysiNode* pExc = (SExchangePhysiNode*)pPhysiNode;

  pExc->srcStartGroupId = taosRand();
  pExc->srcEndGroupId = taosRand();
  pExc->grpSingleChannel = QPT_RAND_BOOL_V;

  qptInitMakeNodeCtx(QPT_CORRECT_HIGH_PROB() ? false : true, QPT_RAND_BOOL_V, QPT_RAND_BOOL_V, 0, NULL);
  qptMakeDownstreamSrcList(&pExc->pSrcEndPoints);

  pExc->seqRecvData = QPT_RAND_BOOL_V;

  return (SNode*)pPhysiNode;
}

SNode* qptCreateMergePhysiNode(int32_t nodeType) {
  SPhysiNode* pPhysiNode = qptCreatePhysiNode(nodeType);

  SMergePhysiNode* pMerge = (SMergePhysiNode*)pPhysiNode;

  pMerge->type = (EMergeType)(QPT_CORRECT_HIGH_PROB() ? (taosRand() % (MERGE_TYPE_MAX_VALUE - 1) + 1) : taosRand());

  qptInitMakeNodeCtx(QPT_CORRECT_HIGH_PROB() ? false : true, QPT_RAND_BOOL_V, QPT_RAND_BOOL_V, 0, NULL);
  qptMakeOrerByExprList(&pMerge->pMergeKeys);

  qptInitMakeNodeCtx(QPT_CORRECT_HIGH_PROB() ? false : true, QPT_RAND_BOOL_V, QPT_RAND_BOOL_V, 0, NULL);
  int16_t blockId = (QPT_CORRECT_HIGH_PROB() && pPhysiNode->pOutputDataBlockDesc) ? pPhysiNode->pOutputDataBlockDesc->dataBlockId : taosRand();
  qptMakeTargetList(QPT_NODE_EXPR, blockId, &pMerge->pTargets);

  pMerge->numOfChannels = taosRand();
  pMerge->numOfSubplans = taosRand();
  pMerge->srcGroupId = taosRand();
  pMerge->srcEndGroupId = taosRand();
  pMerge->groupSort = QPT_RAND_BOOL_V;
  pMerge->ignoreGroupId = QPT_RAND_BOOL_V;
  pMerge->inputWithGroupId = QPT_RAND_BOOL_V;

  return (SNode*)pPhysiNode;
}


SNode* qptCreateSortPhysiNode(int32_t nodeType) {
  SPhysiNode* pPhysiNode = qptCreatePhysiNode(nodeType);

  SSortPhysiNode* pSort = (SSortPhysiNode*)pPhysiNode;

  qptInitMakeNodeCtx(QPT_CORRECT_HIGH_PROB() ? false : true, QPT_RAND_BOOL_V, QPT_RAND_BOOL_V, 0, NULL);
  qptMakeExprList(&pSort->pExprs);

  qptInitMakeNodeCtx(QPT_CORRECT_HIGH_PROB() ? false : true, QPT_RAND_BOOL_V, QPT_RAND_BOOL_V, 0, NULL);
  qptMakeOrerByExprList(&pSort->pSortKeys);

  qptInitMakeNodeCtx(QPT_CORRECT_HIGH_PROB() ? false : true, QPT_RAND_BOOL_V, QPT_RAND_BOOL_V, 0, NULL);
  int16_t blockId = (QPT_CORRECT_HIGH_PROB() && pPhysiNode->pOutputDataBlockDesc) ? pPhysiNode->pOutputDataBlockDesc->dataBlockId : taosRand();
  qptMakeTargetList(QPT_NODE_EXPR, blockId, &pSort->pTargets);

  pSort->calcGroupId = QPT_RAND_BOOL_V;
  pSort->excludePkCol = QPT_RAND_BOOL_V;

  return (SNode*)pPhysiNode;
}

SNode* qptCreateGroupSortPhysiNode(int32_t nodeType) {
  SPhysiNode* pPhysiNode = qptCreatePhysiNode(nodeType);

  SGroupSortPhysiNode* pSort = (SGroupSortPhysiNode*)pPhysiNode;

  qptInitMakeNodeCtx(QPT_CORRECT_HIGH_PROB() ? false : true, QPT_RAND_BOOL_V, QPT_RAND_BOOL_V, 0, NULL);
  qptMakeExprList(&pSort->pExprs);

  qptInitMakeNodeCtx(QPT_CORRECT_HIGH_PROB() ? false : true, QPT_RAND_BOOL_V, QPT_RAND_BOOL_V, 0, NULL);
  qptMakeOrerByExprList(&pSort->pSortKeys);

  qptInitMakeNodeCtx(QPT_CORRECT_HIGH_PROB() ? false : true, QPT_RAND_BOOL_V, QPT_RAND_BOOL_V, 0, NULL);
  int16_t blockId = (QPT_CORRECT_HIGH_PROB() && pPhysiNode->pOutputDataBlockDesc) ? pPhysiNode->pOutputDataBlockDesc->dataBlockId : taosRand();
  qptMakeTargetList(QPT_NODE_EXPR, blockId, &pSort->pTargets);

  pSort->calcGroupId = QPT_RAND_BOOL_V;
  pSort->excludePkCol = QPT_RAND_BOOL_V;

  return (SNode*)pPhysiNode;
}

void qptCreateWindowPhysiNode(SWindowPhysiNode* pWindow) {
  qptInitMakeNodeCtx(QPT_CORRECT_HIGH_PROB() ? false : true, QPT_RAND_BOOL_V, QPT_RAND_BOOL_V, 0, NULL);
  qptMakeExprList(&pWindow->pExprs);

  qptInitMakeNodeCtx(QPT_CORRECT_HIGH_PROB() ? false : true, QPT_RAND_BOOL_V, QPT_RAND_BOOL_V, 0, NULL);
  qptMakeFunctionList(&pWindow->pFuncs);

  qptInitMakeNodeCtx(QPT_CORRECT_HIGH_PROB() ? false : true, QPT_RAND_BOOL_V, QPT_RAND_BOOL_V, 0, NULL);
  qptMakeColumnNode(&pWindow->pTspk);

  qptInitMakeNodeCtx(QPT_CORRECT_HIGH_PROB() ? false : true, QPT_RAND_BOOL_V, QPT_RAND_BOOL_V, 0, NULL);
  qptMakeColumnNode(&pWindow->pTsEnd);

  pWindow->unusedParam1 = taosRand();
  pWindow->unusedParam2 = taosRand();
  pWindow->unusedParam3 = taosRand();
  pWindow->unusedParam4 = taosRand();
  pWindow->mergeDataBlock = QPT_RAND_BOOL_V;
}

SNode* qptCreateIntervalPhysiNode(int32_t nodeType) {
  SPhysiNode* pPhysiNode = qptCreatePhysiNode(nodeType);

  SIntervalPhysiNode* pInterval = (SIntervalPhysiNode*)pPhysiNode;

  qptCreateWindowPhysiNode(&pInterval->window);

  pInterval->interval = taosRand();
  pInterval->offset = taosRand();
  pInterval->sliding = taosRand();
  pInterval->intervalUnit = qptGetRandTimestampUnit();
  pInterval->slidingUnit = qptGetRandTimestampUnit();

  return (SNode*)pPhysiNode;
}

SNode* qptCreateMergeIntervalPhysiNode(int32_t nodeType) {
  return qptCreateIntervalPhysiNode(nodeType);
}

SNode* qptCreateMergeAlignedIntervalPhysiNode(int32_t nodeType) {
  return qptCreateIntervalPhysiNode(nodeType);
}

SNode* qptCreateStreamIntervalPhysiNode(int32_t nodeType) {
  return qptCreateIntervalPhysiNode(nodeType);
}

SNode* qptCreateStreamFinalIntervalPhysiNode(int32_t nodeType) {
  return qptCreateIntervalPhysiNode(nodeType);
}

SNode* qptCreateStreamSemiIntervalPhysiNode(int32_t nodeType) {
  return qptCreateIntervalPhysiNode(nodeType);
}


SNode* qptCreateStreamMidIntervalPhysiNode(int32_t nodeType) {
  return qptCreateIntervalPhysiNode(nodeType); 
}


SNode* qptCreateFillPhysiNode(int32_t nodeType) {
  SPhysiNode* pPhysiNode = qptCreatePhysiNode(nodeType);

  SFillPhysiNode* pFill = (SFillPhysiNode*)pPhysiNode;

  pFill->mode = qptGetRandFillMode();

  qptInitMakeNodeCtx(QPT_CORRECT_HIGH_PROB() ? false : true, QPT_RAND_BOOL_V, QPT_RAND_BOOL_V, 0, NULL);
  qptMakeExprList(&pFill->pFillExprs);

  qptInitMakeNodeCtx(QPT_CORRECT_HIGH_PROB() ? false : true, QPT_RAND_BOOL_V, QPT_RAND_BOOL_V, 0, NULL);
  qptMakeExprList(&pFill->pNotFillExprs);

  qptInitMakeNodeCtx(QPT_CORRECT_HIGH_PROB() ? false : true, QPT_RAND_BOOL_V, QPT_RAND_BOOL_V, 0, NULL);
  qptMakeColumnNode(&pFill->pWStartTs);

  qptInitMakeNodeCtx(QPT_CORRECT_HIGH_PROB() ? false : true, QPT_RAND_BOOL_V, QPT_RAND_BOOL_V, 0, NULL);
  qptMakeNodeListNode(QPT_NODE_VALUE, &pFill->pValues);
  
  qptGetRandTimeWindow(&pFill->timeRange);

  return (SNode*)pPhysiNode;
}

SNode* qptCreateStreamFillPhysiNode(int32_t nodeType) {
  return qptCreateFillPhysiNode(nodeType);
}


SNode* qptCreateSessionPhysiNode(int32_t nodeType) {
  SPhysiNode* pPhysiNode = qptCreatePhysiNode(nodeType);

  SSessionWinodwPhysiNode* pSession = (SSessionWinodwPhysiNode*)pPhysiNode;

  qptCreateWindowPhysiNode(&pSession->window);

  pSession->gap = taosRand();

  return (SNode*)pPhysiNode;
}

SNode* qptCreateStreamSessionPhysiNode(int32_t nodeType) {
  return qptCreateSessionPhysiNode(nodeType);
}

SNode* qptCreateStreamSemiSessionPhysiNode(int32_t nodeType) {
  return qptCreateSessionPhysiNode(nodeType);
}

SNode* qptCreateStreamFinalSessionPhysiNode(int32_t nodeType) {
  return qptCreateSessionPhysiNode(nodeType);
}

SNode* qptCreateStateWindowPhysiNode(int32_t nodeType) {
  SPhysiNode* pPhysiNode = qptCreatePhysiNode(nodeType);

  SStateWindowPhysiNode* pState = (SStateWindowPhysiNode*)pPhysiNode;

  qptCreateWindowPhysiNode(&pState->window);

  qptInitMakeNodeCtx(QPT_CORRECT_HIGH_PROB() ? false : true, QPT_RAND_BOOL_V, QPT_RAND_BOOL_V, 0, NULL);
  qptMakeColumnList(&pState->pStateKeys);

  return (SNode*)pPhysiNode;
}

SNode* qptCreateStreamStatePhysiNode(int32_t nodeType) {
  return qptCreateStateWindowPhysiNode(nodeType);
}

void qptCreatePartitionPhysiNodeImpl(SPartitionPhysiNode* pPartition) {
  qptInitMakeNodeCtx(QPT_CORRECT_HIGH_PROB() ? false : true, QPT_RAND_BOOL_V, QPT_RAND_BOOL_V, 0, NULL);
  qptMakeExprList(&pPartition->pExprs);

  qptInitMakeNodeCtx(QPT_CORRECT_HIGH_PROB() ? false : true, QPT_RAND_BOOL_V, QPT_RAND_BOOL_V, pPartition->node.pOutputDataBlockDesc ? pPartition->node.pOutputDataBlockDesc->dataBlockId : taosRand(), pPartition->pExprs);
  qptMakeColumnList(&pPartition->pPartitionKeys);

  qptInitMakeNodeCtx(QPT_CORRECT_HIGH_PROB() ? false : true, QPT_RAND_BOOL_V, QPT_RAND_BOOL_V, 0, NULL);
  qptMakeColumnList(&pPartition->pPartitionKeys);

  qptInitMakeNodeCtx(QPT_CORRECT_HIGH_PROB() ? false : true, QPT_RAND_BOOL_V, QPT_RAND_BOOL_V, 0, NULL);
  int16_t blockId = (QPT_CORRECT_HIGH_PROB() && pPartition->node.pOutputDataBlockDesc) ? pPartition->node.pOutputDataBlockDesc->dataBlockId : taosRand();
  qptMakeTargetList(QPT_NODE_EXPR, blockId, &pPartition->pTargets);

  pPartition->needBlockOutputTsOrder = QPT_RAND_BOOL_V;
  pPartition->tsSlotId = qptGetInputPrimaryTsSlotId();
}

SNode* qptCreatePartitionPhysiNode(int32_t nodeType) {
  SPhysiNode* pPhysiNode = qptCreatePhysiNode(nodeType);

  SPartitionPhysiNode* pPartition = (SPartitionPhysiNode*)pPhysiNode;

  qptCreatePartitionPhysiNodeImpl(pPartition);
  
  return (SNode*)pPhysiNode;
}

SNode* qptCreateIndefRowsFuncPhysiNode(int32_t nodeType) {
  SPhysiNode* pPhysiNode = qptCreatePhysiNode(nodeType);

  SIndefRowsFuncPhysiNode* pFunc = (SIndefRowsFuncPhysiNode*)pPhysiNode;

  qptInitMakeNodeCtx(QPT_CORRECT_HIGH_PROB() ? false : true, QPT_RAND_BOOL_V, QPT_RAND_BOOL_V, 0, NULL);
  int16_t blockId = (QPT_CORRECT_HIGH_PROB() && pPhysiNode->pOutputDataBlockDesc) ? pPhysiNode->pOutputDataBlockDesc->dataBlockId : taosRand();
  qptMakeTargetList(QPT_NODE_EXPR, blockId, &pFunc->pExprs);

  qptInitMakeNodeCtx(QPT_CORRECT_HIGH_PROB() ? false : true, QPT_RAND_BOOL_V, QPT_RAND_BOOL_V, 0, NULL);
  blockId = (QPT_CORRECT_HIGH_PROB() && pPhysiNode->pOutputDataBlockDesc) ? pPhysiNode->pOutputDataBlockDesc->dataBlockId : taosRand();
  qptMakeTargetList(QPT_NODE_FUNCTION, blockId, &pFunc->pFuncs);

  return (SNode*)pPhysiNode;
}


SNode* qptCreateInterpFuncPhysiNode(int32_t nodeType) {
  SPhysiNode* pPhysiNode = qptCreatePhysiNode(nodeType);

  SInterpFuncPhysiNode* pFunc = (SInterpFuncPhysiNode*)pPhysiNode;

  qptInitMakeNodeCtx(QPT_CORRECT_HIGH_PROB() ? false : true, QPT_RAND_BOOL_V, QPT_RAND_BOOL_V, 0, NULL);
  int16_t blockId = (QPT_CORRECT_HIGH_PROB() && pPhysiNode->pOutputDataBlockDesc) ? pPhysiNode->pOutputDataBlockDesc->dataBlockId : taosRand();
  qptMakeTargetList(QPT_NODE_EXPR, blockId, &pFunc->pExprs);

  qptInitMakeNodeCtx(QPT_CORRECT_HIGH_PROB() ? false : true, QPT_RAND_BOOL_V, QPT_RAND_BOOL_V, 0, NULL);
  blockId = (QPT_CORRECT_HIGH_PROB() && pPhysiNode->pOutputDataBlockDesc) ? pPhysiNode->pOutputDataBlockDesc->dataBlockId : taosRand();
  qptMakeTargetList(QPT_NODE_FUNCTION, blockId, &pFunc->pFuncs);

  qptGetRandTimeWindow(&pFunc->timeRange);

  pFunc->interval = taosRand();
  pFunc->intervalUnit = qptGetRandTimestampUnit();

  pFunc->fillMode = qptGetRandFillMode();

  qptInitMakeNodeCtx(QPT_CORRECT_HIGH_PROB() ? false : true, QPT_RAND_BOOL_V, QPT_RAND_BOOL_V, 0, NULL);
  qptMakeNodeListNode(QPT_NODE_VALUE, &pFunc->pFillValues);

  qptInitMakeNodeCtx(QPT_CORRECT_HIGH_PROB() ? false : true, QPT_RAND_BOOL_V, QPT_RAND_BOOL_V, 0, NULL);
  qptMakeColumnNode(&pFunc->pTimeSeries);

  return (SNode*)pPhysiNode;
}

SNode* qptCreateMergeEventPhysiNode(int32_t nodeType) {
  SPhysiNode* pPhysiNode = qptCreatePhysiNode(nodeType);

  SEventWinodwPhysiNode* pEvent = (SEventWinodwPhysiNode*)pPhysiNode;

  qptCreateWindowPhysiNode(&pEvent->window);

  qptInitMakeNodeCtx(QPT_CORRECT_HIGH_PROB() ? false : true, QPT_RAND_BOOL_V, QPT_RAND_BOOL_V, 0, NULL);
  qptMakeExprNode(&pEvent->pStartCond);

  qptInitMakeNodeCtx(QPT_CORRECT_HIGH_PROB() ? false : true, QPT_RAND_BOOL_V, QPT_RAND_BOOL_V, 0, NULL);
  qptMakeExprNode(&pEvent->pEndCond);

  return (SNode*)pPhysiNode;
}

SNode* qptCreateStreamEventPhysiNode(int32_t nodeType) {
  return qptCreateMergeEventPhysiNode(nodeType);
}

SNode* qptCreateCountWindowPhysiNode(int32_t nodeType) {
  SPhysiNode* pPhysiNode = qptCreatePhysiNode(nodeType);

  SCountWindowPhysiNode* pCount = (SCountWindowPhysiNode*)pPhysiNode;

  qptCreateWindowPhysiNode(&pCount->window);

  pCount->windowCount = taosRand();
  pCount->windowSliding = taosRand();

  return (SNode*)pPhysiNode;
}

SNode* qptCreateStreamCountWindowPhysiNode(int32_t nodeType) {
  return qptCreateCountWindowPhysiNode(nodeType);
}

SNode* qptCreateHashJoinPhysiNode(int32_t nodeType) {
  SPhysiNode* pPhysiNode = qptCreatePhysiNode(nodeType);

  SHashJoinPhysiNode* pJoin = (SHashJoinPhysiNode*)pPhysiNode;

  pJoin->joinType = (EJoinType)(taosRand() % JOIN_TYPE_MAX_VALUE + (QPT_CORRECT_HIGH_PROB() ? 0 : 1));
  pJoin->subType = (EJoinSubType)(taosRand() % JOIN_STYPE_MAX_VALUE + (QPT_CORRECT_HIGH_PROB() ? 0 : 1));
  qptMakeWindowOffsetNode(&pJoin->pWindowOffset);
  qptMakeLimitNode(&pJoin->pJLimit);

  qptInitMakeNodeCtx(QPT_CORRECT_HIGH_PROB() ? false : true, QPT_RAND_BOOL_V, QPT_RAND_BOOL_V, 0, NULL);
  qptMakeColumnList(&pJoin->pOnLeft);

  qptInitMakeNodeCtx(QPT_CORRECT_HIGH_PROB() ? false : true, QPT_RAND_BOOL_V, QPT_RAND_BOOL_V, 0, NULL);
  qptMakeColumnList(&pJoin->pOnRight);

  qptInitMakeNodeCtx(QPT_CORRECT_HIGH_PROB() ? false : true, QPT_RAND_BOOL_V, QPT_RAND_BOOL_V, 0, NULL);
  qptMakeExprNode(&pJoin->leftPrimExpr);

  qptInitMakeNodeCtx(QPT_CORRECT_HIGH_PROB() ? false : true, QPT_RAND_BOOL_V, QPT_RAND_BOOL_V, 0, NULL);
  qptMakeExprNode(&pJoin->rightPrimExpr);

  pJoin->leftPrimSlotId = qptGetInputSlotId(qptCtx.buildCtx.pChild ? qptCtx.buildCtx.pChild->pOutputDataBlockDesc : NULL);
  pJoin->rightPrimSlotId = qptGetInputSlotId(qptCtx.buildCtx.pChild ? qptCtx.buildCtx.pChild->pOutputDataBlockDesc : NULL);

  pJoin->timeRangeTarget = QPT_CORRECT_HIGH_PROB() ? (taosRand() % 3) : taosRand();
  qptGetRandTimeWindow(&pJoin->timeRange);

  qptInitMakeNodeCtx(QPT_CORRECT_HIGH_PROB() ? false : true, QPT_RAND_BOOL_V, QPT_RAND_BOOL_V, 0, NULL);
  qptMakeExprNode(&pJoin->pLeftOnCond);

  qptInitMakeNodeCtx(QPT_CORRECT_HIGH_PROB() ? false : true, QPT_RAND_BOOL_V, QPT_RAND_BOOL_V, 0, NULL);
  qptMakeExprNode(&pJoin->pRightOnCond);

  qptInitMakeNodeCtx(QPT_CORRECT_HIGH_PROB() ? false : true, QPT_RAND_BOOL_V, QPT_RAND_BOOL_V, 0, NULL);
  qptMakeExprNode(&pJoin->pFullOnCond);

  qptInitMakeNodeCtx(QPT_CORRECT_HIGH_PROB() ? false : true, QPT_RAND_BOOL_V, QPT_RAND_BOOL_V, 0, NULL);
  int16_t blockId = (QPT_CORRECT_HIGH_PROB() && pPhysiNode->pOutputDataBlockDesc) ? pPhysiNode->pOutputDataBlockDesc->dataBlockId : taosRand();
  qptMakeTargetList(QPT_NODE_EXPR, blockId, &pJoin->pTargets);

  for (int32_t i = 0; i < 2; i++) {
    pJoin->inputStat[i].inputRowNum = taosRand();
    pJoin->inputStat[i].inputRowSize = taosRand();
  }

  qptInitMakeNodeCtx(QPT_CORRECT_HIGH_PROB() ? false : true, QPT_RAND_BOOL_V, QPT_RAND_BOOL_V, 0, NULL);
  qptMakeExprNode(&pJoin->pPrimKeyCond);

  qptInitMakeNodeCtx(QPT_CORRECT_HIGH_PROB() ? false : true, QPT_RAND_BOOL_V, QPT_RAND_BOOL_V, 0, NULL);
  qptMakeExprNode(&pJoin->pColEqCond);

  qptInitMakeNodeCtx(QPT_CORRECT_HIGH_PROB() ? false : true, QPT_CORRECT_HIGH_PROB() ? true : false, QPT_RAND_BOOL_V, 0, NULL);
  qptMakeExprNode(&pJoin->pTagEqCond);

  return (SNode*)pPhysiNode;
}

SNode* qptCreateGroupCachePhysiNode(int32_t nodeType) {
  SPhysiNode* pPhysiNode = qptCreatePhysiNode(nodeType);

  SGroupCachePhysiNode* pGroup = (SGroupCachePhysiNode*)pPhysiNode;

  pGroup->grpColsMayBeNull = QPT_RAND_BOOL_V;
  pGroup->grpByUid = QPT_RAND_BOOL_V;
  pGroup->globalGrp = QPT_RAND_BOOL_V;
  pGroup->batchFetch = QPT_RAND_BOOL_V;

  qptInitMakeNodeCtx(QPT_CORRECT_HIGH_PROB() ? false : true, QPT_RAND_BOOL_V, QPT_RAND_BOOL_V, 0, NULL);
  qptMakeColumnList(&pGroup->pGroupCols);

  return (SNode*)pPhysiNode;
}

SNode* qptCreateDynQueryCtrlPhysiNode(int32_t nodeType) {
  SPhysiNode* pPhysiNode = qptCreatePhysiNode(nodeType);

  SDynQueryCtrlPhysiNode* pDyn = (SDynQueryCtrlPhysiNode*)pPhysiNode;

  pDyn->qType = QPT_CORRECT_HIGH_PROB() ? DYN_QTYPE_STB_HASH : (EDynQueryType)taosRand();

  SStbJoinDynCtrlBasic* pJoin = &pDyn->stbJoin;
  pJoin->batchFetch = QPT_RAND_BOOL_V;
  pJoin->vgSlot[0] = taosRand();
  pJoin->vgSlot[1] = taosRand();
  pJoin->uidSlot[0] = taosRand();
  pJoin->uidSlot[1] = taosRand();
  pJoin->srcScan[0] = QPT_RAND_BOOL_V;
  pJoin->srcScan[1] = QPT_RAND_BOOL_V;

  return (SNode*)pPhysiNode;
}

SNode* qptCreateDataSinkNode(int32_t nodeType) {
  SDataSinkNode* pSinkNode = NULL;
  TD_ALWAYS_ASSERT(0 == nodesMakeNode((ENodeType)nodeType, (SNode**)&pSinkNode));
  TD_ALWAYS_ASSERT(pSinkNode);

  if (QPT_CORRECT_HIGH_PROB() && qptCtx.buildCtx.pCurr && qptCtx.buildCtx.pCurr->pOutputDataBlockDesc) {
    pSinkNode->pInputDataBlockDesc = (SDataBlockDescNode*)qptMakeDataBlockDescNodeFromNode(true);
  } else {
    pSinkNode->pInputDataBlockDesc = (SDataBlockDescNode*)qptMakeDataBlockDescNode(true);
  }
  
  return (SNode*)pSinkNode;
}

SNode* qptCreateDataDispatchPhysiNode(int32_t nodeType) {
  return (SNode*)qptCreateDataSinkNode(nodeType); 
}

SNode* qptCreateDataInsertPhysiNode(int32_t nodeType) {
  SDataInserterNode* pInserter = (SDataInserterNode*)qptCreateDataSinkNode(nodeType); 

  pInserter->numOfTables = taosRand();
  pInserter->size = taosRand();
  pInserter->pData = QPT_RAND_BOOL_V ? taosMemoryMalloc(1) : NULL;

  return (SNode*)pInserter;
}

SNode* qptCreateDataQueryInsertPhysiNode(int32_t nodeType) {
  SQueryInserterNode* pInserter = (SQueryInserterNode*)qptCreateDataSinkNode(nodeType); 

  qptInitMakeNodeCtx(QPT_CORRECT_HIGH_PROB() ? false : true, QPT_RAND_BOOL_V, QPT_RAND_BOOL_V, 0, NULL);
  qptMakeColumnList(&pInserter->pCols);

  pInserter->tableId = QPT_CORRECT_HIGH_PROB() ? qptCtx.param.tbl.uid : taosRand();
  pInserter->stableId = QPT_CORRECT_HIGH_PROB() ? qptCtx.param.tbl.suid : taosRand();
  pInserter->tableType = QPT_CORRECT_HIGH_PROB() ? (QPT_RAND_BOOL_V ? TSDB_CHILD_TABLE : TSDB_NORMAL_TABLE) : (taosRand() % TSDB_TABLE_MAX);
  if (QPT_CORRECT_HIGH_PROB()) {
    strcpy(pInserter->tableName, qptCtx.param.tbl.tblName);
  } else {
    pInserter->tableName[0] = QPT_RAND_BOOL_V ? 'a' : 0;
  }
  pInserter->vgId = qptCtx.param.vnode.vgId;
  memcpy(&pInserter->epSet, &qptCtx.param.vnode.epSet, sizeof(pInserter->epSet));
  pInserter->explain = QPT_RAND_BOOL_V;
  
  return (SNode*)pInserter;
}


SNode* qptCreateDataDeletePhysiNode(int32_t nodeType) {
  SDataDeleterNode* pDeleter = (SDataDeleterNode*)qptCreateDataSinkNode(nodeType); 

  pDeleter->tableId = QPT_CORRECT_HIGH_PROB() ? qptCtx.param.tbl.uid : taosRand();
  pDeleter->tableType = QPT_CORRECT_HIGH_PROB() ? (QPT_RAND_BOOL_V ? TSDB_CHILD_TABLE : TSDB_NORMAL_TABLE) : (taosRand() % TSDB_TABLE_MAX);
  if (QPT_CORRECT_HIGH_PROB()) {
    sprintf(pDeleter->tableFName, "1.%s.%s", qptCtx.param.db.dbName, qptCtx.param.tbl.tblName);
  } else {
    pDeleter->tableFName[0] = QPT_RAND_BOOL_V ? 'a' : 0;
  }

  SQPTCol* pCol = (SQPTCol*)nodesListGetNode(qptCtx.param.tbl.pColList, 0);
  if (QPT_CORRECT_HIGH_PROB() && pCol) {
    strcpy(pDeleter->tsColName, pCol->name);
  } else {
    pDeleter->tsColName[0] = QPT_RAND_BOOL_V ? 't' : 0;
  }

  qptGetRandTimeWindow(&pDeleter->deleteTimeRange);
  
  return (SNode*)pDeleter;
}

void qptBuildSinkIdx(int32_t* pSinkIdx) {

}

void qptCreateSubplanDataSink(SDataSinkNode** ppOutput) {
  static int32_t sinkIdx[sizeof(qptSink) / sizeof(qptSink[0])] = {-1};
  int32_t nodeIdx = 0;
  
  if (sinkIdx[0] < 0) {
    qptBuildSinkIdx(sinkIdx);
  }

  nodeIdx = taosRand() % (sizeof(sinkIdx)/sizeof(sinkIdx[0]));

  *ppOutput = (SDataSinkNode*)qptCreatePhysicalPlanNode(nodeIdx);
}


SNode* qptCreateSubplanNode(int32_t nodeType) {
  SSubplan* pSubplan = NULL; 
  TD_ALWAYS_ASSERT(0 == nodesMakeNode((ENodeType)nodeType, (SNode**)&pSubplan));

  pSubplan->id.queryId = qptCtx.param.plan.queryId;
  pSubplan->id.groupId = taosRand() % QPT_MAX_SUBPLAN_GROUP;
  pSubplan->id.subplanId = qptCtx.buildCtx.nextSubplanId++;

  pSubplan->subplanType = QPT_CORRECT_HIGH_PROB() ? (ESubplanType)(taosRand() % SUBPLAN_TYPE_COMPUTE + 1) : (ESubplanType)taosRand();
  pSubplan->msgType = qptGetRandSubplanMsgType();
  pSubplan->level = taosRand() % QPT_MAX_SUBPLAN_LEVEL;
  sprintf(pSubplan->dbFName, "1.%s", qptCtx.param.db.dbName);
  strcpy(pSubplan->user, qptCtx.param.userName);
  pSubplan->execNode.nodeId = qptCtx.param.vnode.vgId;
  memcpy(&pSubplan->execNode.epSet, &qptCtx.param.vnode.epSet, sizeof(pSubplan->execNode.epSet));
  pSubplan->execNodeStat.tableNum = taosRand();

  qptCreatePhysiNodesTree(&pSubplan->pNode, NULL, 0);

  qptCreateSubplanDataSink(&pSubplan->pDataSink);

  qptInitMakeNodeCtx(QPT_CORRECT_HIGH_PROB() ? false : true, QPT_CORRECT_HIGH_PROB() ? true : false, QPT_RAND_BOOL_V, 0, NULL);
  qptMakeExprNode(&pSubplan->pTagCond);

  qptInitMakeNodeCtx(QPT_CORRECT_HIGH_PROB() ? false : true, QPT_CORRECT_HIGH_PROB() ? true : false, QPT_RAND_BOOL_V, 0, NULL);
  qptMakeExprNode(&pSubplan->pTagIndexCond);

  pSubplan->showRewrite = QPT_RAND_BOOL_V;
  pSubplan->isView = QPT_RAND_BOOL_V;
  pSubplan->isAudit = QPT_RAND_BOOL_V;
  pSubplan->dynamicRowThreshold = QPT_RAND_BOOL_V;
  pSubplan->rowsThreshold = taosRand();
  
  return (SNode*)pSubplan;
}


SNode* qptCreatePhysicalPlanNode(int32_t nodeIdx) {
  if (qptPlans[nodeIdx].buildFunc) {
    return (*qptPlans[nodeIdx].buildFunc)(qptPlans[nodeIdx].type);
  }

  return NULL;
}

SNode* qptCreateRealPhysicalPlanNode() {
  int32_t nodeIdx = 0;
  
  do {
    nodeIdx = taosRand() % (sizeof(qptPlans) / sizeof(qptPlans[0]));
    if (QPT_PLAN_PHYSIC != qptPlans[nodeIdx].classify) {
      continue;
    }

    return qptCreatePhysicalPlanNode(nodeIdx);
  } while (true);
}

void qptCreatePhysiNodesTree(SPhysiNode** ppRes, SPhysiNode* pParent, int32_t level) {
  SPhysiNode* pNew = NULL;
  if (level < QPT_MAX_SUBPLAN_LEVEL && (NULL == pParent || QPT_RAND_BOOL_V)) {
    pNew = (SPhysiNode*)qptCreateRealPhysicalPlanNode();
    pNew->pParent = pParent;
    int32_t childrenNum = taosRand() % QPT_MAX_LEVEL_SUBPLAN_NUM;
    for (int32_t i = 0; i < childrenNum; ++i) {
      qptCreatePhysiNodesTree(NULL, pNew, level + 1);
    }
  } else if (QPT_RAND_BOOL_V) {
    return;
  }

  if (pParent) {
    qptNodesListMakeStrictAppend(&pParent->pChildren, (SNode*)pNew);
  } else {
    *ppRes = pNew;
  }
}

void qptAppendParentsSubplan(SNodeList* pParents, SNodeList* pNew) {
  SNode* pNode = NULL;
  FOREACH(pNode, pNew) {
    if (NULL == pNode || QUERY_NODE_PHYSICAL_SUBPLAN != nodeType(pNode)) {
      continue;
    }

    qptNodesListMakeStrictAppend(&pParents, pNode);
  }
}

void qptSetSubplansRelation(SNodeList* pParents, SNodeList* pNew) {
  int32_t parentIdx = 0;
  SNode* pNode = NULL;
  SSubplan* pChild = NULL;
  SSubplan* pParent = NULL;
  FOREACH(pNode, pNew) {
    if (QPT_CORRECT_HIGH_PROB()) {
      pChild = (SSubplan*)pNode;
      parentIdx = taosRand() % pParents->length;
      pParent = (SSubplan*)nodesListGetNode(pParents, parentIdx);
      qptNodesListMakeStrictAppend(&pParent->pChildren, pNode);
      qptNodesListMakeStrictAppend(&pChild->pParents, (SNode*)pParent);
    }
  }
}

void qptBuildSubplansRelation(SNodeList* pList) {
  SNode* pNode = NULL;
  SNodeList* pParents = NULL;
  FOREACH(pNode, pList) {
    if (NULL == pNode || QUERY_NODE_NODE_LIST != nodeType(pNode)) {
      continue;
    }

    SNodeListNode* pNodeList = (SNodeListNode*)pNode;
    
    if (NULL == pParents) {
      qptAppendParentsSubplan(pParents, pNodeList->pNodeList);
      continue;
    }

    qptSetSubplansRelation(pParents, pNodeList->pNodeList);
    qptAppendParentsSubplan(pParents, pNodeList->pNodeList);
  }
}

SNode* qptCreateQueryPlanNode(int32_t nodeType) {
  SQueryPlan* pPlan = NULL; 
  TD_ALWAYS_ASSERT(0 == nodesMakeNode((ENodeType)nodeType, (SNode**)&pPlan));

  int32_t subplanNum = 0, subplanLevelNum = taosRand() % QPT_MAX_SUBPLAN_LEVEL;
  pPlan->queryId = QPT_CORRECT_HIGH_PROB() ? qptCtx.param.plan.queryId : taosRand();
  
  for (int32_t l = 0; l < subplanLevelNum; ++l) {
    qptInitMakeNodeCtx(QPT_CORRECT_HIGH_PROB() ? false : true, QPT_RAND_BOOL_V, QPT_RAND_BOOL_V, 0, NULL);
    qptNodesListMakeStrictAppend(&pPlan->pSubplans, qptMakeNodeListNode(QPT_NODE_SUBPLAN, NULL));
  }

  pPlan->numOfSubplans = qptGetSubplanNum(pPlan->pSubplans);
  qptBuildSubplansRelation(pPlan->pSubplans);

  pPlan->explainInfo.mode = (EExplainMode)(taosRand() % EXPLAIN_MODE_ANALYZE + 1);
  pPlan->explainInfo.verbose = QPT_RAND_BOOL_V;
  pPlan->explainInfo.ratio = taosRand();

  pPlan->pPostPlan = QPT_RAND_BOOL_V ? NULL : (void*)0x1;

  return (SNode*)pPlan;
}


void qptRerunBlockedHere() {
  while (qptInRerun) {
    taosSsleep(1);
  }
}

void qptResetForReRun() {
  qptCtx.param.plan.taskId = 1;
  qptCtx.param.vnode.vgId = 1;

  qptResetTableCols();
  
  qptCtx.buildCtx.pCurr = NULL;
  qptCtx.buildCtx.pCurrTask = NULL;

  qptCtx.result.code = 0;
}

void qptSingleTestDone(bool* contLoop) {
/*
  if (jtRes.succeed) {
    *contLoop = false;
    return;
  }
*/

  if (qptErrorRerun) {
    *contLoop = false;
    return;
  }

  qptInRerun = true;  
}


void qptInitLogFile() {
  const char   *defaultLogFileNamePrefix = "queryPlanTestlog";
  const int32_t maxLogFileNum = 10;

  tsAsyncLog = 0;
  qDebugFlag = 159;
  TAOS_STRCPY(tsLogDir, TD_LOG_DIR_PATH);

  if (taosInitLog(defaultLogFileNamePrefix, maxLogFileNum, false) < 0) {
    printf("failed to open log file in directory:%s\n", tsLogDir);
  }
}



void qptInitTest() {
  qptInitLogFile();
}

void qptHandleTestEnd() {

}

void qptExecPlan(SReadHandle* pReadHandle, SNode* pNode, SExecTaskInfo* pTaskInfo, SOperatorInfo** ppOperaotr) {
  switch (nodeType(pNode)) {
    case QUERY_NODE_PHYSICAL_PLAN_TAG_SCAN:
      qptCtx.result.code = createTagScanOperatorInfo(pReadHandle, (STagScanPhysiNode*)pNode, NULL, NULL, NULL, pTaskInfo, ppOperaotr);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_TABLE_SCAN:
      qptCtx.result.code = createTableScanOperatorInfo((STableScanPhysiNode*)pNode, pReadHandle, NULL, pTaskInfo, ppOperaotr);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_TABLE_SEQ_SCAN:
      qptCtx.result.code = createTableSeqScanOperatorInfo(pReadHandle, pTaskInfo, ppOperaotr); // usless
      break;
    case QUERY_NODE_PHYSICAL_PLAN_TABLE_MERGE_SCAN:
      qptCtx.result.code = createTableMergeScanOperatorInfo((STableScanPhysiNode*)pNode, pReadHandle, NULL, pTaskInfo, ppOperaotr);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_STREAM_SCAN:
      break;
    case QUERY_NODE_PHYSICAL_PLAN_SYSTABLE_SCAN:
      qptCtx.result.code = createSysTableScanOperatorInfo(pReadHandle, (SSystemTableScanPhysiNode*)pNode, NULL, NULL, pTaskInfo, ppOperaotr);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_BLOCK_DIST_SCAN:
      qptCtx.result.code = createDataBlockInfoScanOperator(pReadHandle, (SBlockDistScanPhysiNode*)pNode, NULL, pTaskInfo, ppOperaotr);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_LAST_ROW_SCAN:
      qptCtx.result.code = createCacherowsScanOperator((SLastRowScanPhysiNode*)pNode, pReadHandle, NULL, pTaskInfo, ppOperaotr);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_PROJECT:
      qptCtx.result.code = createProjectOperatorInfo(NULL, (SProjectPhysiNode*)pNode, pTaskInfo, ppOperaotr);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_MERGE_JOIN:
      qptCtx.result.code = createMergeJoinOperatorInfo(NULL, 0, (SSortMergeJoinPhysiNode*)pNode, pTaskInfo, ppOperaotr);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_HASH_AGG: {
      SAggPhysiNode* pAggNode = (SAggPhysiNode*)pNode;
      if (pAggNode->pGroupKeys != NULL) {
        qptCtx.result.code = createGroupOperatorInfo(NULL, pAggNode, pTaskInfo, ppOperaotr);
      } else {
        SOperatorInfo* nullOps[] = {NULL};
        qptCtx.result.code = createAggregateOperatorInfo(nullOps, 1, pAggNode, pTaskInfo, ppOperaotr);
      }
      break;
    }
    case QUERY_NODE_PHYSICAL_PLAN_EXCHANGE:
      qptCtx.result.code = createExchangeOperatorInfo(NULL, (SExchangePhysiNode*)pNode, pTaskInfo, ppOperaotr);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_MERGE:
      qptCtx.result.code = createMultiwayMergeOperatorInfo(NULL, 0, (SMergePhysiNode*)pNode, pTaskInfo, ppOperaotr);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_SORT:
      qptCtx.result.code = createSortOperatorInfo(NULL, (SSortPhysiNode*)pNode, pTaskInfo, ppOperaotr);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_GROUP_SORT:
      qptCtx.result.code = createGroupSortOperatorInfo(NULL, (SGroupSortPhysiNode*)pNode, pTaskInfo, ppOperaotr);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_HASH_INTERVAL:
      qptCtx.result.code = createIntervalOperatorInfo(NULL, (SIntervalPhysiNode*)pNode, pTaskInfo, ppOperaotr);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_MERGE_INTERVAL:
      qptCtx.result.code = createMergeIntervalOperatorInfo(NULL, (SMergeIntervalPhysiNode*)pNode, pTaskInfo, ppOperaotr);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_MERGE_ALIGNED_INTERVAL:
      qptCtx.result.code = createMergeAlignedIntervalOperatorInfo(NULL, (SMergeAlignedIntervalPhysiNode*)pNode, pTaskInfo, ppOperaotr);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_FILL:
      qptCtx.result.code = createFillOperatorInfo(NULL, (SFillPhysiNode*)pNode, pTaskInfo, ppOperaotr);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_MERGE_SESSION:
      qptCtx.result.code = createSessionAggOperatorInfo(NULL, (SSessionWinodwPhysiNode*)pNode, pTaskInfo, ppOperaotr);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_MERGE_STATE:
      qptCtx.result.code = createStatewindowOperatorInfo(NULL, (SStateWindowPhysiNode*)pNode, pTaskInfo, ppOperaotr);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_PARTITION:
      qptCtx.result.code = createPartitionOperatorInfo(NULL, (SPartitionPhysiNode*)pNode, pTaskInfo, ppOperaotr);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_INDEF_ROWS_FUNC:
      qptCtx.result.code = createIndefinitOutputOperatorInfo(NULL, (SPhysiNode*)pNode, pTaskInfo, ppOperaotr);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_INTERP_FUNC:
      qptCtx.result.code = createTimeSliceOperatorInfo(NULL, (SPhysiNode*)pNode, pTaskInfo, ppOperaotr);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_INSERT:
      qptCtx.result.code = 0;
      break;
    case QUERY_NODE_PHYSICAL_PLAN_DISPATCH:
    case QUERY_NODE_PHYSICAL_PLAN_QUERY_INSERT:
    case QUERY_NODE_PHYSICAL_PLAN_DELETE: {
      DataSinkHandle handle = NULL;
      qptCtx.result.code = dsCreateDataSinker(NULL, (SDataSinkNode**)&pNode, &handle, NULL, NULL, false);
      dsDestroyDataSinker(handle);
      break;
    }
    case QUERY_NODE_PHYSICAL_SUBPLAN: {
      DataSinkHandle handle = NULL;
      qptCtx.result.code = qCreateExecTask(pReadHandle, qptCtx.param.vnode.vgId, pTaskInfo->id.taskId, (SSubplan*)pNode, (qTaskInfo_t*)&pTaskInfo, &handle, 
          QPT_RAND_BOOL_V ? 0 : 1, taosStrdup("sql string"), OPTR_EXEC_MODEL_BATCH, NULL, false);
      break;
    }
    case QUERY_NODE_PHYSICAL_PLAN: {
      qptCtx.result.code = schedulerValidatePlan((SQueryPlan*)pNode);
      break;
    }
    case QUERY_NODE_PHYSICAL_PLAN_TABLE_COUNT_SCAN:
    case QUERY_NODE_PHYSICAL_PLAN_TABLE_COUNT_SCAN_BY_TYPE:
      qptCtx.result.code = createTableCountScanOperatorInfo(pReadHandle, (STableCountScanPhysiNode*)pNode, pTaskInfo, ppOperaotr);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_MERGE_EVENT:
      qptCtx.result.code = createEventwindowOperatorInfo(NULL, (SPhysiNode*)pNode, pTaskInfo, ppOperaotr);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_HASH_JOIN:
      qptCtx.result.code = createHashJoinOperatorInfo(NULL, 0, (SHashJoinPhysiNode*)pNode, pTaskInfo, ppOperaotr);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_GROUP_CACHE:
      qptCtx.result.code = createGroupCacheOperatorInfo(NULL, 0, (SGroupCachePhysiNode*)pNode, pTaskInfo, ppOperaotr);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_DYN_QUERY_CTRL:
      qptCtx.result.code = createDynQueryCtrlOperatorInfo(NULL, 0, (SDynQueryCtrlPhysiNode*)pNode, pTaskInfo,
                                                          ppOperaotr);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_MERGE_COUNT:
      qptCtx.result.code = createCountwindowOperatorInfo(NULL, (SPhysiNode*)pNode, pTaskInfo, ppOperaotr);
      break;
    default:
      TD_ALWAYS_ASSERT(0);
  }

  if (qptCtx.result.code) {
    qptCtx.result.failedTimes++;
  } else {
    qptCtx.result.succeedTimes++;
  }
  
}

void qptRunSingleOpTest() {
  SNode* pNode = NULL;
  SReadHandle readHandle = {0};
  SOperatorInfo* pOperator = NULL;
  SExecTaskInfo* pTaskInfo = NULL;
  SStorageAPI    storageAPI = {0};

  qptResetForReRun();
  
  doCreateTask(qptCtx.param.plan.queryId, qptCtx.param.plan.taskId, qptCtx.param.vnode.vgId, OPTR_EXEC_MODEL_BATCH, &storageAPI, &pTaskInfo);
  qptCtx.buildCtx.pCurrTask = pTaskInfo;

  pNode = (SNode*)qptCreatePhysicalPlanNode(qptCtx.param.plan.subplanIdx[0]);
  
  qptPrintBeginInfo();

  qptCtx.result.startTsUs = taosGetTimestampUs();

  qptExecPlan(&readHandle, pNode, pTaskInfo, &pOperator);

  doDestroyTask(pTaskInfo);
  destroyOperator(pOperator);
  nodesDestroyNode((SNode*)pNode);

  qptPrintEndInfo();

  qptHandleTestEnd();
}

void qptRunSubplanTest() {
  SNode* pNode = NULL;
  SReadHandle readHandle = {0};
  SOperatorInfo* pOperator = NULL;

  if (qptCtx.loopIdx > 0) {
    qptResetForReRun();
  }

  //pNode = (SNode*)qptCreatePhysicalPlanNode(qptCtx.param.plan.subplanType[0]);
  
  qptPrintBeginInfo();

  qptCtx.result.startTsUs = taosGetTimestampUs();
  //qptCtx.result.code = createTagScanOperatorInfo(&readHandle, (STagScanPhysiNode*)pNode, NULL, NULL, NULL, NULL, &pOperator);
  //qptCtx.result.code = createProjectOperatorInfo(NULL, (SProjectPhysiNode*)pNode, NULL, &pOperator);

  destroyOperator(pOperator);
  nodesDestroyNode((SNode*)pNode);

  qptPrintEndInfo();

  qptHandleTestEnd();
}


void qptRunPlanTest() {
  if (qptCtx.param.plan.singlePhysiNode) {
    qptRunSingleOpTest();
  } else {
    qptRunSubplanTest();
  }
}

SQPTNodeParam* qptInitNodeParam(int32_t nodeType) {
  return NULL;
}

void qptInitTableCols(SNodeList** ppList, int32_t colNum, EColumnType colType) {
  SQPTCol* pCol = NULL;
  int32_t tbnameIdx = -1;
  if (QPT_RAND_BOOL_V && COLUMN_TYPE_TAG == colType) {
    tbnameIdx = taosRand() % colNum;
  }
  
  for (int32_t i = 0; i < colNum; ++i) {
    qptNodesCalloc(1, sizeof(SQPTCol), (void**)&pCol);
    pCol->type = QPT_QUERY_NODE_COL;
    
    if (tbnameIdx >= 0 && i == tbnameIdx) {
      strcpy(pCol->name, "tbname");
      pCol->dtype = TSDB_DATA_TYPE_VARCHAR;
      pCol->len = qptGetColumnRandLen(pCol->dtype);
      pCol->inUse = 0;
      pCol->hasIndex = QPT_RAND_BOOL_V;
      pCol->isPrimTs = QPT_RAND_BOOL_V;
      pCol->isPk = QPT_RAND_BOOL_V;
      pCol->colType = COLUMN_TYPE_TBNAME;

      qptNodesListMakeStrictAppend(ppList, (SNode *)pCol);
      continue;
    }

    qptInitSingleTableCol(pCol, i, colType);
    
    qptNodesListMakeStrictAppend(ppList, (SNode *)pCol);
  }
}

void qptInitTestCtx(bool correctExpected, bool singleNode, int32_t nodeType, int32_t nodeIdx, int32_t paramNum, SQPTNodeParam* nodeParam) {
  qptCtx.param.correctExpected = correctExpected;
  qptCtx.param.schedulerId = taosRand();
  strcpy(qptCtx.param.userName, "user1");
  qptCtx.param.plan.singlePhysiNode = singleNode;

  if (singleNode) {
    qptCtx.param.plan.subplanMaxLevel = 1;
    qptCtx.param.plan.subplanType[0] = nodeType;
    qptCtx.param.plan.subplanIdx[0] = nodeIdx;
  } else {
    qptCtx.param.plan.subplanMaxLevel = taosRand() % QPT_MAX_SUBPLAN_LEVEL + 1;
    for (int32_t i = 0; i < qptCtx.param.plan.subplanMaxLevel; ++i) {
      nodeIdx = taosRand() % QPT_PHYSIC_NODE_NUM();
      qptCtx.param.plan.subplanType[i] = qptPlans[nodeIdx].type;
      qptCtx.param.plan.subplanIdx[i] = nodeIdx;
    }
  }

  if (paramNum > 0) {
    qptCtx.param.plan.physiNodeParamNum = paramNum;
    qptCtx.param.plan.physicNodeParam = nodeParam;
  }

  qptCtx.param.plan.queryId++;
  qptCtx.param.plan.taskId++;

  qptCtx.param.db.precision = TSDB_TIME_PRECISION_MILLI;
  strcpy(qptCtx.param.db.dbName, "qptdb1");

  qptCtx.param.vnode.vnodeNum = QPT_DEFAULT_VNODE_NUM;
  qptCtx.param.vnode.vgId = 1;
  qptCtx.param.vnode.epSet.numOfEps = 1;
  qptCtx.param.vnode.epSet.inUse = 0;
  strcpy(qptCtx.param.vnode.epSet.eps[0].fqdn, "127.0.0.1");
  qptCtx.param.vnode.epSet.eps[0].port = 6030;

  qptCtx.param.tbl.uid = 100;
  qptCtx.param.tbl.suid = 1;
  qptGetRandRealTableType(&qptCtx.param.tbl.tblType);
  qptCtx.param.tbl.colNum = taosRand() % 4096 + 1;
  qptCtx.param.tbl.tagNum = taosRand() % 128 + 1;
  qptCtx.param.tbl.pkNum = taosRand() % 2;
  strcpy(qptCtx.param.tbl.tblName, "qpttbl1");
  strcpy(qptCtx.param.tbl.tblName, "tbl1");
  
  qptInitTableCols(&qptCtx.param.tbl.pColList, qptCtx.param.tbl.colNum, COLUMN_TYPE_COLUMN);
  qptInitTableCols(&qptCtx.param.tbl.pTagList, qptCtx.param.tbl.tagNum, COLUMN_TYPE_TAG);

  SNode* pTmp = NULL;
  FOREACH(pTmp, qptCtx.param.tbl.pColList) {
    qptNodesListMakeStrictAppend(&qptCtx.param.tbl.pColTagList, pTmp);
  }
  FOREACH(pTmp, qptCtx.param.tbl.pTagList) {
    qptNodesListMakeStrictAppend(&qptCtx.param.tbl.pColTagList, pTmp);
  }

  qptCtx.buildCtx.nextBlockId++;
  qptCtx.buildCtx.nextSubplanId++;
}

void qptDestroyTestCtx() {
  SNode* pTmp = NULL;
  FOREACH(pTmp, qptCtx.param.tbl.pColList) {
    qptNodesFree(pTmp);
  }
  FOREACH(pTmp, qptCtx.param.tbl.pTagList) {
    qptNodesFree(pTmp);
  }
  nodesClearList(qptCtx.param.tbl.pColList);
  nodesClearList(qptCtx.param.tbl.pTagList);
  nodesClearList(qptCtx.param.tbl.pColTagList);

  qptCtx.param.tbl.pColList = NULL;
  qptCtx.param.tbl.pTagList = NULL;
  qptCtx.param.tbl.pColTagList = NULL;
}

}  // namespace

namespace {

TEST(QueryPlanHarnessTest, RandomColumnTypesHaveSupportedLengths) {
  ASSERT_EQ(TSDB_DATA_TYPE_MAX - 1, sizeof(kQptColumnDataTypes) / sizeof(kQptColumnDataTypes[0]));
  ASSERT_FALSE(qptIsRandomColumnType(TSDB_DATA_TYPE_DECIMAL64));

  for (int32_t i = 0; i < sizeof(kQptColumnDataTypes) / sizeof(kQptColumnDataTypes[0]); ++i) {
    ASSERT_GE(qptGetColumnRandLen(kQptColumnDataTypes[i]), 0);
    for (int32_t j = 0; j < i; ++j) {
      ASSERT_NE(kQptColumnDataTypes[j], kQptColumnDataTypes[i]);
    }
  }

  for (int32_t i = 0; i < 256; ++i) {
    ASSERT_TRUE(qptIsRandomColumnType(qptGetRandomColumnType()));
  }
}

SNode* qptMakeExternalWindowDurationCondition() {
  SOperatorNode* pCondition = NULL;
  EXPECT_EQ(TSDB_CODE_SUCCESS, nodesMakeNode(QUERY_NODE_OPERATOR, (SNode**)&pCondition));
  if (pCondition == NULL) {
    return NULL;
  }

  pCondition->opType = OP_TYPE_LOWER_EQUAL;
  pCondition->node.resType.type = TSDB_DATA_TYPE_BOOL;
  pCondition->node.resType.bytes = tDataTypes[TSDB_DATA_TYPE_BOOL].bytes;

  SColumnNode* pDuration = NULL;
  EXPECT_EQ(TSDB_CODE_SUCCESS, nodesMakeNode(QUERY_NODE_COLUMN, (SNode**)&pDuration));
  if (pDuration == NULL) {
    nodesDestroyNode((SNode*)pCondition);
    return NULL;
  }
  pDuration->node.resType.type = TSDB_DATA_TYPE_BIGINT;
  pDuration->node.resType.bytes = tDataTypes[TSDB_DATA_TYPE_BIGINT].bytes;
  pDuration->colType = COLUMN_TYPE_PLACE_HOLDER;
  tstrncpy(pDuration->colName, "_twduration", sizeof(pDuration->colName));
  pCondition->pLeft = (SNode*)pDuration;

  SValueNode* pLimit = NULL;
  EXPECT_EQ(TSDB_CODE_SUCCESS, nodesMakeNode(QUERY_NODE_VALUE, (SNode**)&pLimit));
  if (pLimit == NULL) {
    nodesDestroyNode((SNode*)pCondition);
    return NULL;
  }
  pLimit->node.resType.type = TSDB_DATA_TYPE_BIGINT;
  pLimit->node.resType.bytes = tDataTypes[TSDB_DATA_TYPE_BIGINT].bytes;
  pLimit->datum.i = 30000;
  pLimit->literal = taosStrdup("30000");
  pCondition->pRight = (SNode*)pLimit;

  return (SNode*)pCondition;
}

SNode* qptJsonRoundTrip(SNode* pNode) {
  char*  pJson = NULL;
  SNode* pResult = NULL;
  EXPECT_EQ(TSDB_CODE_SUCCESS, nodesNodeToString(pNode, false, &pJson, NULL));
  if (pJson != NULL) {
    EXPECT_EQ(TSDB_CODE_SUCCESS, nodesStringToNode(pJson, &pResult));
  }
  taosMemoryFree(pJson);
  return pResult;
}

SNode* qptJsonRoundTripWithoutFields(SNode* pNode, const char* const* pFields, int32_t numOfFields) {
  char*  pJson = NULL;
  char*  pCompatJson = NULL;
  SJson* pJsonObj = NULL;
  SNode* pResult = NULL;
  EXPECT_EQ(TSDB_CODE_SUCCESS, nodesNodeToString(pNode, false, &pJson, NULL));
  if (pJson != NULL) {
    pJsonObj = tjsonParse(pJson);
    EXPECT_NE(nullptr, pJsonObj);
  }
  if (pJsonObj != NULL) {
    SJson* pPayload = tjsonGetObjectItem(pJsonObj, nodesNodeName(pNode->type));
    EXPECT_NE(nullptr, pPayload);
    for (int32_t i = 0; i < numOfFields; ++i) {
      tjsonDeleteItemFromObject(pPayload, pFields[i]);
    }
    pCompatJson = tjsonToUnformattedString(pJsonObj);
    EXPECT_NE(nullptr, pCompatJson);
  }
  if (pCompatJson != NULL) {
    EXPECT_EQ(TSDB_CODE_SUCCESS, nodesStringToNode(pCompatJson, &pResult));
  }
  tjsonDelete(pJsonObj);
  taosMemoryFree(pCompatJson);
  taosMemoryFree(pJson);
  return pResult;
}

SNode* qptTlvRoundTrip(SNode* pNode) {
  char*   pMsg = NULL;
  int32_t len = 0;
  SNode*  pResult = NULL;
  EXPECT_EQ(TSDB_CODE_SUCCESS, nodesNodeToMsg(pNode, &pMsg, &len));
  if (pMsg != NULL) {
    EXPECT_EQ(TSDB_CODE_SUCCESS, nodesMsgToNode(pMsg, len, &pResult));
  }
  taosMemoryFree(pMsg);
  return pResult;
}

SNode* qptDecodeWithoutTrailingTlvFields(SNode* pNode, int32_t trailingFieldCount) {
  char*   pMsg = NULL;
  int32_t len = 0;
  SNode*  pResult = NULL;
  EXPECT_EQ(TSDB_CODE_SUCCESS, nodesNodeToMsg(pNode, &pMsg, &len));
  if (pMsg == NULL) {
    return NULL;
  }

  constexpr int32_t kTlvHeaderSize = sizeof(int16_t) + sizeof(int32_t);
  int32_t           outerLen = 0;
  memcpy(&outerLen, pMsg + sizeof(int16_t), sizeof(outerLen));
  outerLen = ntohl(outerLen);
  int32_t offset = kTlvHeaderSize;
  int32_t retainedLen = outerLen;
  for (int32_t i = 0; i < trailingFieldCount; ++i) {
    int32_t previous = kTlvHeaderSize;
    int32_t next = kTlvHeaderSize;
    while (next < offset + outerLen) {
      previous = next;
      int32_t fieldLen = 0;
      memcpy(&fieldLen, pMsg + next + sizeof(int16_t), sizeof(fieldLen));
      next += kTlvHeaderSize + ntohl(fieldLen);
    }
    retainedLen = previous - kTlvHeaderSize;
    outerLen = retainedLen;
  }
  int32_t encodedLen = htonl(retainedLen);
  memcpy(pMsg + sizeof(int16_t), &encodedLen, sizeof(encodedLen));
  EXPECT_EQ(TSDB_CODE_SUCCESS, nodesMsgToNode(pMsg, kTlvHeaderSize + retainedLen, &pResult));
  taosMemoryFree(pMsg);
  return pResult;
}

SNode* qptDecodeWithoutTlvField(SNode* pNode, int16_t fieldType, int16_t lastFieldType = 0) {
  char*  pMsg = NULL;
  int32_t len = 0;
  SNode* pResult = NULL;
  EXPECT_EQ(TSDB_CODE_SUCCESS, nodesNodeToMsg(pNode, &pMsg, &len));
  if (pMsg == NULL) {
    return NULL;
  }

  constexpr int32_t kTlvHeaderSize = sizeof(int16_t) + sizeof(int32_t);
  int32_t outerLen = 0;
  memcpy(&outerLen, pMsg + sizeof(int16_t), sizeof(outerLen));
  outerLen = ntohl(outerLen);
  int32_t readOffset = kTlvHeaderSize;
  int32_t writeOffset = kTlvHeaderSize;
  while (readOffset < kTlvHeaderSize + outerLen) {
    int16_t type = 0;
    int32_t fieldLen = 0;
    memcpy(&type, pMsg + readOffset, sizeof(type));
    memcpy(&fieldLen, pMsg + readOffset + sizeof(type), sizeof(fieldLen));
    fieldLen = ntohl(fieldLen);
    int32_t encodedFieldLen = kTlvHeaderSize + fieldLen;
    if (ntohs(type) < fieldType || ntohs(type) > (lastFieldType ? lastFieldType : fieldType)) {
      if (writeOffset != readOffset) {
        memmove(pMsg + writeOffset, pMsg + readOffset, encodedFieldLen);
      }
      writeOffset += encodedFieldLen;
    }
    readOffset += encodedFieldLen;
  }
  int32_t retainedLen = htonl(writeOffset - kTlvHeaderSize);
  memcpy(pMsg + sizeof(int16_t), &retainedLen, sizeof(retainedLen));
  EXPECT_EQ(TSDB_CODE_SUCCESS, nodesMsgToNode(pMsg, writeOffset, &pResult));
  taosMemoryFree(pMsg);
  return pResult;
}

void qptAssertDurationCondition(const SNode* pCondition) {
  ASSERT_NE(nullptr, pCondition);
  ASSERT_EQ(QUERY_NODE_OPERATOR, nodeType(pCondition));
  const SOperatorNode* pOperator = (const SOperatorNode*)pCondition;
  ASSERT_EQ(OP_TYPE_LOWER_EQUAL, pOperator->opType);
  ASSERT_EQ(QUERY_NODE_COLUMN, nodeType(pOperator->pLeft));
  ASSERT_EQ(0, strcmp("_twduration", ((const SColumnNode*)pOperator->pLeft)->colName));
  ASSERT_EQ(QUERY_NODE_VALUE, nodeType(pOperator->pRight));
  ASSERT_EQ(0, strcmp("30000", ((const SValueNode*)pOperator->pRight)->literal));
}

TEST(PlanNodeExtensionTest, ExternalWindowLogicCloneKeepsInputModeAndCondition) {
  SWindowLogicNode* pLogic = NULL;
  ASSERT_EQ(TSDB_CODE_SUCCESS, nodesMakeNode(QUERY_NODE_LOGIC_PLAN_WINDOW, (SNode**)&pLogic));
  pLogic->extWinInputMode = EXT_WIN_INPUT_BROADCAST;
  pLogic->pWindowConditions = qptMakeExternalWindowDurationCondition();

  SNode* pCloneNode = NULL;
  ASSERT_EQ(TSDB_CODE_SUCCESS, nodesCloneNode((SNode*)pLogic, &pCloneNode));
  SWindowLogicNode* pClone = (SWindowLogicNode*)pCloneNode;
  ASSERT_EQ(EXT_WIN_INPUT_BROADCAST, pClone->extWinInputMode);
  ASSERT_NE(pLogic->pWindowConditions, pClone->pWindowConditions);
  qptAssertDurationCondition(pClone->pWindowConditions);

  nodesDestroyNode((SNode*)pLogic);
  nodesDestroyNode(pCloneNode);
}

TEST(PlanNodeExtensionTest, ExternalWindowLogicJsonRoundTripKeepsFields) {
  SWindowLogicNode* pLogic = NULL;
  ASSERT_EQ(TSDB_CODE_SUCCESS, nodesMakeNode(QUERY_NODE_LOGIC_PLAN_WINDOW, (SNode**)&pLogic));
  pLogic->extWinInputMode = EXT_WIN_INPUT_BROADCAST;
  pLogic->pWindowConditions = qptMakeExternalWindowDurationCondition();

  SNode*            pDecodedNode = qptJsonRoundTrip((SNode*)pLogic);
  SWindowLogicNode* pDecoded = (SWindowLogicNode*)pDecodedNode;
  ASSERT_EQ(EXT_WIN_INPUT_BROADCAST, pDecoded->extWinInputMode);
  qptAssertDurationCondition(pDecoded->pWindowConditions);

  const char*       pFields[] = {"ExtWinInputMode", "WindowConditions"};
  SNode*            pOldNode = qptJsonRoundTripWithoutFields((SNode*)pLogic, pFields, 2);
  SWindowLogicNode* pOld = (SWindowLogicNode*)pOldNode;
  ASSERT_EQ(EXT_WIN_INPUT_WINDOW_BOUND, pOld->extWinInputMode);
  ASSERT_EQ(nullptr, pOld->pWindowConditions);

  nodesDestroyNode((SNode*)pLogic);
  nodesDestroyNode(pDecodedNode);
  nodesDestroyNode(pOldNode);
}

TEST(PlanNodeExtensionTest, ExternalWindowPhysicalJsonRoundTripKeepsFields) {
  SExternalWindowPhysiNode* pPhysical = NULL;
  ASSERT_EQ(TSDB_CODE_SUCCESS, nodesMakeNode(QUERY_NODE_PHYSICAL_PLAN_HASH_EXTERNAL, (SNode**)&pPhysical));
  pPhysical->extWinInputMode = EXT_WIN_INPUT_BROADCAST;
  pPhysical->pWindowConditions = qptMakeExternalWindowDurationCondition();

  SNode*                    pDecodedNode = qptJsonRoundTrip((SNode*)pPhysical);
  SExternalWindowPhysiNode* pDecoded = (SExternalWindowPhysiNode*)pDecodedNode;
  ASSERT_EQ(EXT_WIN_INPUT_BROADCAST, pDecoded->extWinInputMode);
  qptAssertDurationCondition(pDecoded->pWindowConditions);

  const char*               pFields[] = {"ExtWinInputMode", "WindowConditions"};
  SNode*                    pOldNode = qptJsonRoundTripWithoutFields((SNode*)pPhysical, pFields, 2);
  SExternalWindowPhysiNode* pOld = (SExternalWindowPhysiNode*)pOldNode;
  ASSERT_EQ(EXT_WIN_INPUT_WINDOW_BOUND, pOld->extWinInputMode);
  ASSERT_EQ(nullptr, pOld->pWindowConditions);

  nodesDestroyNode((SNode*)pPhysical);
  nodesDestroyNode(pDecodedNode);
  nodesDestroyNode(pOldNode);
}

TEST(PlanNodeExtensionTest, ExternalWindowScanTargetWireCompatibility) {
  SExternalWindowPhysiNode* plan = nullptr;
  ASSERT_EQ(0, nodesMakeNode(QUERY_NODE_PHYSICAL_PLAN_HASH_EXTERNAL, (SNode**)&plan));
  const char* fields[] = {"TimeRangePushDownTarget"};
  for (int target : {0, (int)QUERY_NODE_PHYSICAL_PLAN_TABLE_SCAN, (int)QUERY_NODE_PHYSICAL_PLAN_TABLE_MERGE_SCAN}) {
    plan->timeRangePushDownTarget = target;
    SNode* copy = nullptr;
    ASSERT_EQ(0, nodesCloneNode((SNode*)plan, &copy));
    EXPECT_EQ(target, ((SExternalWindowPhysiNode*)copy)->timeRangePushDownTarget);
    nodesDestroyNode(copy);
    char* json = nullptr;
    ASSERT_EQ(0, nodesNodeToString((SNode*)plan, false, &json, nullptr));
    EXPECT_EQ(target != 0, strstr(json, fields[0]) != nullptr);
    ASSERT_EQ(0, nodesStringToNode(json, &copy));
    EXPECT_EQ(target, ((SExternalWindowPhysiNode*)copy)->timeRangePushDownTarget);
    nodesDestroyNode(copy);
    taosMemoryFree(json);

    char* wire = nullptr;
    int32_t len = 0;
    ASSERT_EQ(0, nodesNodeToMsg((SNode*)plan, &wire, &len));
    constexpr int16_t kScanTargetTag = 21;
    const int header = sizeof(int16_t) + sizeof(int32_t);
    bool found = false;
    for (int offset = header; offset < len;) {
      uint16_t tag;
      uint32_t size;
      ASSERT_LE(offset + header, len);
      memcpy(&tag, wire + offset, sizeof(tag));
      memcpy(&size, wire + offset + sizeof(tag), sizeof(size));
      ASSERT_LE(ntohl(size), (uint32_t)(len - offset - header));
      found |= ntohs(tag) == kScanTargetTag;
      offset += header + ntohl(size);
    }
    EXPECT_EQ(target != 0, found);
    ASSERT_EQ(0, nodesMsgToNode(wire, len, &copy));
    EXPECT_EQ(target, ((SExternalWindowPhysiNode*)copy)->timeRangePushDownTarget);
    nodesDestroyNode(copy);
    taosMemoryFree(wire);
    if (target != 0) {
      copy = qptDecodeWithoutTlvField((SNode*)plan, kScanTargetTag);
      ASSERT_NE(nullptr, copy);
      EXPECT_EQ(0, ((SExternalWindowPhysiNode*)copy)->timeRangePushDownTarget);
      nodesDestroyNode(copy);
      copy = qptJsonRoundTripWithoutFields((SNode*)plan, fields, 1);
      ASSERT_NE(nullptr, copy);
      EXPECT_EQ(0, ((SExternalWindowPhysiNode*)copy)->timeRangePushDownTarget);
      nodesDestroyNode(copy);
    }
  }
  nodesDestroyNode((SNode*)plan);
}

TEST(PlanNodeExtensionTest, ExternalWindowPhysicalTlvRoundTripKeepsFields) {
  SExternalWindowPhysiNode* pPhysical = NULL;
  ASSERT_EQ(TSDB_CODE_SUCCESS, nodesMakeNode(QUERY_NODE_PHYSICAL_PLAN_HASH_EXTERNAL, (SNode**)&pPhysical));
  pPhysical->extWinInputMode = EXT_WIN_INPUT_BROADCAST;
  pPhysical->pWindowConditions = qptMakeExternalWindowDurationCondition();

  SNode*                    pDecodedNode = qptTlvRoundTrip((SNode*)pPhysical);
  SExternalWindowPhysiNode* pDecoded = (SExternalWindowPhysiNode*)pDecodedNode;
  ASSERT_EQ(EXT_WIN_INPUT_BROADCAST, pDecoded->extWinInputMode);
  qptAssertDurationCondition(pDecoded->pWindowConditions);
  nodesDestroyNode(pDecodedNode);

  constexpr int16_t         kInputModeTag = 17;
  constexpr int16_t         kWindowConditionsTag = 18;
  SNode*                    pOldNode = qptDecodeWithoutTlvField((SNode*)pPhysical, kInputModeTag, kWindowConditionsTag);
  SExternalWindowPhysiNode* pOld = (SExternalWindowPhysiNode*)pOldNode;
  ASSERT_EQ(EXT_WIN_INPUT_WINDOW_BOUND, pOld->extWinInputMode);
  ASSERT_EQ(nullptr, pOld->pWindowConditions);

  nodesDestroyNode((SNode*)pPhysical);
  nodesDestroyNode(pOldNode);
}

TEST(PlanNodeExtensionTest, JoinLogicCloneAndJsonRoundTripKeepsMultiGroupFlag) {
  SJoinLogicNode* pLogic = NULL;
  ASSERT_EQ(TSDB_CODE_SUCCESS, nodesMakeNode(QUERY_NODE_LOGIC_PLAN_JOIN, (SNode**)&pLogic));
  pLogic->multiGroupJoin = true;

  SNode* pCloneNode = NULL;
  ASSERT_EQ(TSDB_CODE_SUCCESS, nodesCloneNode((SNode*)pLogic, &pCloneNode));
  ASSERT_TRUE(((SJoinLogicNode*)pCloneNode)->multiGroupJoin);
  nodesDestroyNode(pCloneNode);

  SNode* pDecodedNode = qptJsonRoundTrip((SNode*)pLogic);
  ASSERT_TRUE(((SJoinLogicNode*)pDecodedNode)->multiGroupJoin);

  const char* pFields[] = {"MultiGroupJoin"};
  SNode*      pOldNode = qptJsonRoundTripWithoutFields((SNode*)pLogic, pFields, 1);
  ASSERT_FALSE(((SJoinLogicNode*)pOldNode)->multiGroupJoin);

  nodesDestroyNode((SNode*)pLogic);
  nodesDestroyNode(pDecodedNode);
  nodesDestroyNode(pOldNode);
}

TEST(PlanNodeExtensionTest, HashJoinPhysicalRoundTripKeepsMultiGroupFlag) {
  SHashJoinPhysiNode* pPhysical = NULL;
  ASSERT_EQ(TSDB_CODE_SUCCESS, nodesMakeNode(QUERY_NODE_PHYSICAL_PLAN_HASH_JOIN, (SNode**)&pPhysical));
  pPhysical->multiGroupJoin = true;

  SNode* pCloneNode = NULL;
  ASSERT_EQ(TSDB_CODE_SUCCESS, nodesCloneNode((SNode*)pPhysical, &pCloneNode));
  ASSERT_TRUE(((SHashJoinPhysiNode*)pCloneNode)->multiGroupJoin);
  nodesDestroyNode(pCloneNode);

  SNode* pJsonNode = qptJsonRoundTrip((SNode*)pPhysical);
  ASSERT_TRUE(((SHashJoinPhysiNode*)pJsonNode)->multiGroupJoin);
  nodesDestroyNode(pJsonNode);

  const char* pFields[] = {"MultiGroupJoin"};
  SNode*      pOldJsonNode = qptJsonRoundTripWithoutFields((SNode*)pPhysical, pFields, 1);
  ASSERT_FALSE(((SHashJoinPhysiNode*)pOldJsonNode)->multiGroupJoin);
  nodesDestroyNode(pOldJsonNode);

  SNode* pTlvNode = qptTlvRoundTrip((SNode*)pPhysical);
  ASSERT_TRUE(((SHashJoinPhysiNode*)pTlvNode)->multiGroupJoin);
  nodesDestroyNode(pTlvNode);

  SNode* pOldNode = qptDecodeWithoutTrailingTlvFields((SNode*)pPhysical, 1);
  ASSERT_FALSE(((SHashJoinPhysiNode*)pOldNode)->multiGroupJoin);

  nodesDestroyNode((SNode*)pPhysical);
  nodesDestroyNode(pOldNode);
}

TEST(PlanNodeExtensionTest, SubplanInheritedMultiGroupJoinSurvivesCloneJsonAndTlv) {
  SSubplan* pSubplan = NULL;
  ASSERT_EQ(TSDB_CODE_SUCCESS, nodesMakeNode(QUERY_NODE_PHYSICAL_SUBPLAN, (SNode**)&pSubplan));
  pSubplan->subplanType = SUBPLAN_TYPE_SCAN;
  pSubplan->inheritedMultiGroupJoin = true;
  SIntervalPhysiNode* pRoot = NULL;
  ASSERT_EQ(TSDB_CODE_SUCCESS, nodesMakeNode(QUERY_NODE_PHYSICAL_PLAN_HASH_INTERVAL, (SNode**)&pRoot));
  pSubplan->pNode = (SPhysiNode*)pRoot;

  SNode* pCloneNode = NULL;
  ASSERT_EQ(TSDB_CODE_SUCCESS, nodesCloneNode((SNode*)pSubplan, &pCloneNode));
  ASSERT_TRUE(((SSubplan*)pCloneNode)->inheritedMultiGroupJoin);
  nodesDestroyNode(pCloneNode);

  SNode* pJsonNode = qptJsonRoundTrip((SNode*)pSubplan);
  ASSERT_TRUE(((SSubplan*)pJsonNode)->inheritedMultiGroupJoin);
  nodesDestroyNode(pJsonNode);

  const char* pFields[] = {"InheritedMultiGroupJoin"};
  SNode*      pOldJsonNode = qptJsonRoundTripWithoutFields((SNode*)pSubplan, pFields, 1);
  ASSERT_FALSE(((SSubplan*)pOldJsonNode)->inheritedMultiGroupJoin);
  nodesDestroyNode(pOldJsonNode);

  SNode* pTlvNode = qptTlvRoundTrip((SNode*)pSubplan);
  ASSERT_TRUE(((SSubplan*)pTlvNode)->inheritedMultiGroupJoin);
  nodesDestroyNode(pTlvNode);

  constexpr int16_t kSubplanCodeInheritedMultiGroupJoin = 6;
  SNode* pOldTlvNode = qptDecodeWithoutTlvField((SNode*)pSubplan, kSubplanCodeInheritedMultiGroupJoin);
  ASSERT_FALSE(((SSubplan*)pOldTlvNode)->inheritedMultiGroupJoin);

  nodesDestroyNode((SNode*)pSubplan);
  nodesDestroyNode(pOldTlvNode);
}

TEST(PlanNodeExtensionTest, PhysicalScanTriggerTableListRouteSurvivesCloneJsonAndTlv) {
  STableScanPhysiNode* pPhysical = NULL;
  ASSERT_EQ(TSDB_CODE_SUCCESS, nodesMakeNode(QUERY_NODE_PHYSICAL_PLAN_TABLE_SCAN, (SNode**)&pPhysical));
  pPhysical->scan.useTriggerTableList = true;

  SNode* pCloneNode = NULL;
  ASSERT_EQ(TSDB_CODE_SUCCESS, nodesCloneNode((SNode*)pPhysical, &pCloneNode));
  ASSERT_TRUE(((STableScanPhysiNode*)pCloneNode)->scan.useTriggerTableList);
  nodesDestroyNode(pCloneNode);

  SNode* pJsonNode = qptJsonRoundTrip((SNode*)pPhysical);
  ASSERT_TRUE(((STableScanPhysiNode*)pJsonNode)->scan.useTriggerTableList);
  nodesDestroyNode(pJsonNode);

  const char* pFields[] = {"UseTriggerTableList"};
  SNode*      pOldJsonNode = qptJsonRoundTripWithoutFields((SNode*)pPhysical, pFields, 1);
  ASSERT_FALSE(((STableScanPhysiNode*)pOldJsonNode)->scan.useTriggerTableList);
  nodesDestroyNode(pOldJsonNode);

  SNode* pTlvNode = qptTlvRoundTrip((SNode*)pPhysical);
  ASSERT_TRUE(((STableScanPhysiNode*)pTlvNode)->scan.useTriggerTableList);
  nodesDestroyNode(pTlvNode);

  nodesDestroyNode((SNode*)pPhysical);
}

TEST(PlanNodeExtensionTest, TableCountScanByTypeJsonRoundTripKeepsTbCountType) {
  STableCountScanPhysiNode* pPhysical = NULL;
  ASSERT_EQ(TSDB_CODE_SUCCESS,
            nodesMakeNode(QUERY_NODE_PHYSICAL_PLAN_TABLE_COUNT_SCAN_BY_TYPE, (SNode**)&pPhysical));
  pPhysical->tbCountType = TSDB_VIRTUAL_CHILD_TABLE;

  // JSON round-trip must preserve the type filter (stream/TMQ plans serialize
  // via qSubPlanToString/qStringToSubplan).
  SNode* pJsonNode = qptJsonRoundTrip((SNode*)pPhysical);
  ASSERT_NE(nullptr, pJsonNode);
  ASSERT_EQ(QUERY_NODE_PHYSICAL_PLAN_TABLE_COUNT_SCAN_BY_TYPE, nodeType(pJsonNode));
  ASSERT_EQ(TSDB_VIRTUAL_CHILD_TABLE, ((STableCountScanPhysiNode*)pJsonNode)->tbCountType);
  nodesDestroyNode(pJsonNode);

  // A plan string written before TbCountType existed still decodes, as 0 (no
  // filter), so old peers remain compatible.
  const char* pFields[] = {"TbCountType"};
  SNode*      pOldJsonNode = qptJsonRoundTripWithoutFields((SNode*)pPhysical, pFields, 1);
  ASSERT_NE(nullptr, pOldJsonNode);
  ASSERT_EQ(0, ((STableCountScanPhysiNode*)pOldJsonNode)->tbCountType);
  nodesDestroyNode(pOldJsonNode);

  SNode* pTlvNode = qptTlvRoundTrip((SNode*)pPhysical);
  ASSERT_NE(nullptr, pTlvNode);
  ASSERT_EQ(TSDB_VIRTUAL_CHILD_TABLE, ((STableCountScanPhysiNode*)pTlvNode)->tbCountType);
  nodesDestroyNode(pTlvNode);

  nodesDestroyNode((SNode*)pPhysical);
}

}  // namespace

#if 1
#if 0
TEST(singleRandNodeTest, loopPlans) {
  char* caseType = "singleRandNodeTest:loopPlans";

  for (qptCtx.loopIdx = 0; qptCtx.loopIdx < QPT_MAX_LOOP; ++qptCtx.loopIdx) {
    for (int32_t i = 0; i < sizeof(qptPlans)/sizeof(qptPlans[0]); ++i) {
      sprintf(qptCtx.caseName, "%s:%s", caseType, qptPlans[i].name);
      qptInitTestCtx(false, true, qptPlans[i].type, i, 0, NULL);
    
      qptRunPlanTest();

      qptDestroyTestCtx();
    }
  }

  qptPrintStatInfo(); 
}
#endif
#if 1
TEST(singleRandNodeTest, specificPlan) {
  char* caseType = "singleRandNodeTest:specificPlan";

  int32_t idx = qptGetSpecificPlanIndex(QUERY_NODE_PHYSICAL_PLAN);
  for (qptCtx.loopIdx = 0; qptCtx.loopIdx < QPT_MAX_LOOP; ++qptCtx.loopIdx) {
    sprintf(qptCtx.caseName, "%s:%s", caseType, qptPlans[idx].name);
    qptInitTestCtx(false, true, qptPlans[idx].type, idx, 0, NULL);
  
    qptRunPlanTest();

    qptDestroyTestCtx();
  }

  qptPrintStatInfo(); 
}
#endif


#endif


int main(int argc, char** argv) {
  taosSeedRand(taosGetTimestampSec());
  qptInitTest();
  testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}



#pragma GCC diagnosti
