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

#ifndef TDENGINE_DYNQUERYCTRL_H
#define TDENGINE_DYNQUERYCTRL_H

#ifdef __cplusplus
extern "C" {
#endif

#include "executorInt.h"
typedef struct SDynQueryCtrlExecInfo {
  int64_t prevBlkNum;
  int64_t prevBlkRows;
  int64_t postBlkNum;
  int64_t postBlkRows;
  int64_t leftCacheNum;
  int64_t rightCacheNum;
} SDynQueryCtrlExecInfo;

typedef struct SStbJoinTableList {
  void    *pNext;
  int64_t  uidNum;
  int64_t  readIdx;
  int32_t *pLeftVg;
  int64_t *pLeftUid;
  int32_t *pRightVg;
  int64_t *pRightUid;
} SStbJoinTableList;

typedef struct SStbJoinPrevJoinCtx {
  bool               joinBuild;
  SSHashObj*         leftHash;
  SSHashObj*         rightHash;
  SSHashObj*         leftCache;
  SSHashObj*         rightCache;
  SSHashObj*         onceTable;
  int64_t            tableNum;
  SStbJoinTableList* pListHead;
  SStbJoinTableList* pListTail;
} SStbJoinPrevJoinCtx;

typedef struct SStbJoinPostJoinCtx {
  bool    isStarted;
  bool    leftNeedCache;
  bool    rightNeedCache;
  int32_t leftVgId;
  int32_t rightVgId;
  int64_t leftCurrUid;
  int64_t rightCurrUid;
  int64_t rightNextUid;
} SStbJoinPostJoinCtx;

typedef struct SStbJoinDynCtrlCtx {
  SStbJoinPrevJoinCtx prev;
  SStbJoinPostJoinCtx post;
} SStbJoinDynCtrlCtx;

typedef struct SStbJoinDynCtrlInfo {
  SDynQueryCtrlExecInfo execInfo;
  SStbJoinDynCtrlBasic  basic;
  SStbJoinDynCtrlCtx    ctx;
  SDataBlockDescNode*   pOutputDataBlockDesc;
  SSDataBlock*          pEmptyCountBlock;
} SStbJoinDynCtrlInfo;

typedef struct {
  char*    colName;
  char*    colrefName;
  tb_uid_t uid;
  col_id_t colId;
  int32_t  vgId;
  int32_t  rversion;
  int8_t   refType;       // 0: column reference, 1: tag reference
  int8_t   bindingKind;
  char     referenceAlias[TSDB_COL_NAME_LEN];
  char     timeColumn[TSDB_COL_NAME_LEN];
  uint64_t referenceUid;
  int32_t  expectedRversion;
  int8_t   extRefType;    // EVctbSourceType
  char*    tagCondJson;   // heap, owned; external ref series filter (may be NULL)
  int32_t  tagCondLen;
  int32_t  filterCondLen;
  char*    filterCondJson;  // heap, owned; MySQL/PostgreSQL column filter
} SColRefInfo;

typedef struct SVtbAggDispatchScope {
  bool      allChildren;
  bool      hasGroup;
  uint64_t  groupId;
  bool      hasUid;
  tb_uid_t  uid;
  SArray*   pTagList;  // borrowed from the DynCtrl UID/tag maps
} SVtbAggDispatchScope;

typedef struct SDynVtbRefResolveCtx SDynVtbRefResolveCtx;

enum { STREAM_ROLLUP_SOURCE_BATCH_TABLES = 16 };

typedef struct SRollupSourceBatch {
  SOperatorParam* request;
  SSDataBlock* nextBlock;
  int32_t firstTable;
  int32_t count;
  bool exhausted;
} SRollupSourceBatch;

typedef struct SVtbScanDynCtrlInfo {
  bool             batchProcessChild;
  bool             scanAllCols;
  bool             useTagScan;
  bool             isSuperTable;
  bool             hasLocalTag;     // Planner flag: STB has local (non-ref) tags
  bool             needRedeploy;
  bool             hasPartition;
  bool             genNewParam;
  bool                 activeScopeValid;
  SVtbAggDispatchScope activeAggScope;
  void*                pAggGroupIter;
  char*            dbName;
  char*            tbName;
  SEpSet           epSet;
  uint64_t         suid;
  uint64_t         uid;
  uint64_t         dynTbUid;
  SSDataBlock*     pStreamRootVcCols;
  int32_t          rversion;
  int32_t          acctId;
  int8_t           dstPrecision;
  int32_t          curTableIdx;
  int32_t          lastTableIdx;
  SRollupSourceBatch sourceBatch;
  /* Runtime shard decision for a dynamic virtual-stable scan: the modulus every child hash is
   * taken against, and this execution shard's index (-1 = the task owns every child). */
  int32_t          paraShardCount;
  int32_t          paraShardId;
  uint64_t         clientId; // current DynQueryCtrl task id, used as clientId when wiring a runtime-added org-vg agg reader into the merge exchange
  STimeWindow      window;
  SArray*          readColList;
  SHashObj*        readColSet; // key: col_id_t, value: NULL
  SArray*          aggTagColIds; // runtime-only logical Tag/TBNAME col_id_t list for VTB_AGG payloads
  SArray*          refColGroups; // Array of <SRefColIdGroup> (slotId groups)
  SArray*          childTableList; // Array of <Array<SColRefInfo>> used for virtual super table
  SArray*          childTableNames; // childTableList index -> virtual child name
  SArray*          colRefInfo; // Array of <SColRefInfo> used for single virtual normal/child table
  SHashObj*        newAddedVgInfo;
  bool             lastRequestIsNewDeployed;
  SHashObj*        childTableMap;
  SHashObj*        dbVgInfoMap;
  SHashObj*        resolvedColRefMap; // key: root db.table.col ref, value: SDynResolvedColRef*
  // Owns transient ref-resolution state if a downstream scan longjmps.
  SDynVtbRefResolveCtx* pRefResolveCtx;
  SHashObj*        existOrgTbVg; // key: vgId, value: NULL
  SHashObj*        curOrgTbVg; // key: vgId, value: NULL
  SMsgCb*          pMsgCb;
  SHashObj*        otbNameToOtbInfoMap; // key: orgTbFName, value: SOrgTbInfo
  SHashObj*        foreignSourceMap; // binary external scan-group key, value: SForeignSourceInfo
  SHashObj*        extTableMetaCache; // query-local raw schemas, keyed by source/db/table
  SHashObj*        otbVgIdToOtbInfoArrayMap; // key: vgId, value: SArray<SOrgTbInfo>
  SHashObj*        vtbUidToVgIdMapMap; // key: vtbUid, value: SHashObj <key: vgId, value: SArray<SOrgTbInfo>>
  SHashObj*        vtbGroupIdToVgIdMapMap; // key: vtbGroupId, value: SHashObj <key: vgId, value: SArray<SOrgTbInfo>>
  SHashObj*        vtbUidTagListMap; // key: vtbUid, value: SArray<STagValue>
  SHashObj*        vtbGroupIdTagListMap; // key: vtbGroupId, value: SHashObj <key: vtbUid, value: SArray<STagValue>>
  SHashObj*        vtbUidToGroupIdMap; // key: vtbUid, value: vtbGroupId
  SOperatorParam*  vtbScanParam;
  SHashObj*        tableCfgCache;       // key: "dbFName.tbName" (string), value: STableCfgRsp*; per-query tag-ref chain memo
  char             tagRefTerminalColName[TSDB_COL_NAME_LEN]; // terminal physical tag column name (resolved by planner)
  // General tag-ref filter pushdown (Layer 2): evaluate pTagFilterCond per-child after tag resolution
  SNode*           pTagRefFilterCond;       // cloned & slotId-rewritten filter condition for scalar evaluation
  SArray*          pTagRefFilterColInfos;   // SArray<SColumnInfo>  -  columns needed by the filter (defines data block schema)
} SVtbScanDynCtrlInfo;

typedef struct SVtbWindowDynCtrlInfo {
  EWindowType              winType;
  int32_t                  wstartSlotId;
  int32_t                  wendSlotId;
  int32_t                  wdurationSlotId;
  int32_t                  outputWstartSlotId;
  int32_t                  outputWendSlotId;
  int32_t                  outputWdurationSlotId;
  bool                     isVstb;
  SNodeList*               pTargets;
  SArray*                  pWins;        // SArray<SArray<SExtWinTimeWindow>>
  int32_t                  curWinBatchIdx;
  SSDataBlock*             pRes;
  EStateWinExtendOption    extendOption;
} SVtbWindowDynCtrlInfo;


typedef struct SDynQueryCtrlOperatorInfo {
  EDynQueryType         qType;
  /* The parallel consumer shard this DQC executor owns, -1 when the DQC runs as a single task.
   * The stable join's scan fetches name it so concurrent consumers read their own scan shards. */
  int32_t               paraShardId;
  SStbJoinDynCtrlInfo   stbJoin;
  SVtbScanDynCtrlInfo   vtbScan;
  SVtbWindowDynCtrlInfo vtbWindow;
} SDynQueryCtrlOperatorInfo;

// Runtime redeploy check for virtual-table scans: returns SUCCESS when the
// deploy response arrived, TSDB_CODE_STREAM_VTABLE_NEED_REDEPLOY while waiting
// for it, or TSDB_CODE_STREAM_VTABLE_REDEPLOY_TIMEOUT once the redeploy chain
// deadline elapses.
int32_t virtualTableScanCheckNeedRedeploy(SOperatorInfo* pOperator);

#ifdef __cplusplus
}
#endif

#endif  // TDENGINE_DYNQUERYCTRL_H
