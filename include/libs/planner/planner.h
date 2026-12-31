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

#ifndef _TD_PLANNER_H_
#define _TD_PLANNER_H_

#ifdef __cplusplus
extern "C" {
#endif

#include "plannodes.h"

#define SYS_SCAN_FLAG  0x01
#define HSYS_SCAN_FLAG 0x03

#define IS_SYS_SCAN(_flag)  (((_flag) & (SYS_SCAN_FLAG)) != 0)
#define IS_HSYS_SCAN(_flag) (((_flag) & (HSYS_SCAN_FLAG)) != 0)

#define SET_SYS_SCAN_FLAG(_f) (_f) = SYS_SCAN_FLAG
#define SET_HSYS_SCAN_FLAG(_f) (_f) = HSYS_SCAN_FLAG

typedef struct SPlanStreamContext {
  bool        isCalc;
  bool        isTrigger;
  bool        isVtableCalc;
  bool        hasForceOutput;
  bool        hasNotify;
  bool        hasOutputTable;
  bool        hasExtWindow;
  bool        disableExtWindow;
  // Borrowed parser AST inputs; valid only until qCreateQueryPlan() returns.
  SNode*      pTriggerTable;
  SNodeList*  pTriggerPartitionList;
  SNodeList*  pTriggerRollupTagList;
  bool        enableMultiGroupCalc;
  SArray*     calcScanPlanArray;
  SNode*      triggerScanSubplan;
  ENodeType   triggerWinType;
  uint8_t     triggerPrecision;
  bool        isNestedWindow;
  SNodeList*  triggerScanList;
} SPlanStreamContext;

typedef struct SJoinPropsStore SJoinPropsStore;

/*
 * The column-range sample the client obtained together with the table metadata. It is the
 * observed [min, max] and distinct count of the statement's single group/partition key column;
 * the planner uses it to choose the value-range, hash, or two-phase shape. A valid range is
 * injected into the plan as the routing boundaries, so every producer uses the same shard set.
 */
typedef struct SSampleColumnRange {
  bool    requested;  // the client asked the catalog for this sample
  bool    valid;      // the sample carried an observed domain
  int8_t  type;
  int64_t lo;
  int64_t hi;
  int64_t rows;
  int64_t distinct;
  char    colName[TSDB_COL_NAME_LEN];
} SSampleColumnRange;

typedef struct SPlanContext {
  uint64_t    queryId;
  uint64_t    costSignature;  // normalized SQL hash; key for same-process calibration
  uint64_t    planFingerprint;  // logical plan shape hash (op types, edges, output widths)
  uint64_t    dataEpoch;         // catalog epoch / block version of the metadata used to plan
  const char* pSql;           // borrowed original SQL, set by the client for calibration
  int32_t     acctId;
  int32_t     groupId;
  SEpSet      mgmtEpSet;
  SNode*      pAstRoot;
  bool        topicQuery;
  bool        rSmaQuery;
  bool        showRewrite;
  int8_t      xnodeDsnOutputMode;
  int32_t     daysPerFile;  // db duration in minutes; FILE_SET shards align to these file windows
  bool        isView;
  bool        isAudit;
  bool        hasScan;
  bool        splitScan;
  // Planner-set: this query runs the parallel-execution analysis (auto-enable or an effective
  // PARA_CONTROL hint). Shared by the split and fetch stages; false means every stage must keep
  // the serial implementation. See qCreateQueryPlan.
  bool        paraExecution;
  bool        forceNoMergeDataBlock;
  int32_t     sysScanFlag;
  char*       pMsg;
  int32_t     msgLen;
  const char* pUser;
  bool        sysInfo;
  int16_t     userAppId;
  union {
    uint16_t privInfo;
    struct {
      uint16_t minSecLevel : 3;  // user min security level
      uint16_t privInfoBasic : 1;
      uint16_t privInfoPrivileged : 1;
      uint16_t privInfoAudit : 1;
      uint16_t privInfoSec : 1;
      uint16_t privPerfBasic : 1;
      uint16_t privPerfPrivileged : 1;
      uint16_t maxSecLevel : 3;  // user max security level
      uint16_t macMode   : 1;    // 1 = MAC mandatory (propagated from SParseContext)
      uint16_t reserved1 : 3;
    };
  };
  int64_t            allocatorId;
  int64_t            userId;
  SExtSourceCapability* pExtCapability;
  SExtCapSessionOverlay* pExtSessionOverlay;
  const SSampleColumnRange* pSampleRange;  // optional; borrowed, NULL when the client did not sample
  int32_t*              pExtPushdownAttempt;
  SJoinPropsStore*      pJoinPropsStore;
  void*              pSubqueryState;  // shared planner-only subquery registry for one qCreateQueryPlan run
  int32_t            subqueryIndex;   // -1 for root query, otherwise original global subQIdx
  void*              timezone;
  char               timezoneName[TD_TIMEZONE_LEN]; /* IANA/POSIX name of client timezone for serialization and federated scan */
  bool               timezoneExplicit;              /* set by SET TIMEZONE / connection option */
  int8_t             firstDayOfWeek;  /* resolved: 0-6 */
  // Connection charset context (SConvInfo*) bound to this query; borrowed, not
  // owned. Threaded to the system-table physical scan so NCHAR/JSON tag values
  // render in the client charset instead of the server default tsCharsetCxt.
  void*              charsetCxt;
  // Batch meta txn: provider of the encoded txn-local super table schemas (queryEncodeTxnStbSchemas). The planner
  // calls it at most once per plan, and only when the plan contains a system table scan for which
  // qSysTableNeedsTxnStbSchemas() is true, so every other statement of a txn pays nothing for it. NULL outside a
  // txn. *ppBuf (taosMemoryMalloc'd, ownership passes to the planner) may come back NULL / 0: nothing to send.
  int32_t          (*getTxnStbSchemas)(void* param, char** ppBuf, int32_t* pLen);
  void*              getTxnStbSchemasParam;
  SPlanStreamContext streamCxt;
} SPlanContext;

// Whether a scan of this system table is computed on the vnode from a super table's schema, i.e. whether a batch
// meta txn must ship its txn-local super table schemas along (SSystemTableScanPhysiNode.pTxnStbSchemas). THE one
// list: a new vnode-computed system table that reads a super table's columns / tags belongs here.
bool qSysTableNeedsTxnStbSchemas(const char* pSysTableName);

// Create the physical plan for the query, according to the AST.
int32_t qCreateQueryPlan(SPlanContext* pCxt, SQueryPlan** pPlan, SArray* pExecNodeList);

// Validate deferred WINDOW JOIN offsets before discarding an empty query.
int32_t qValidateWindowJoinOffsets(const SPlanContext* pCxt,
                                   const SNode* pRoot);

// Set datasource of this subplan, multiple calls may be made to a subplan.
// @pSubplan subplan to be schedule
// @groupId id of a group of datasource subplans of this @pSubplan
// @pSource one execution location of this group of datasource subplans
int32_t qSetSubplanExecutionNode(SSubplan* pSubplan, int32_t groupId, SDownstreamSourceNode* pSource);

/* Rebuild the subplan's data sink for a server-selected output mode. */
int32_t planRebuildParaSink(SSubplan* pSubplan, EOutputShardMode mode);

// Replace the runtime routes belonging to one producer while retaining every
// static route and every route installed by other producers. pSources contains
// SDownstreamSourceNode values and is copied by this call.
int32_t qReplaceSubplanExecutionNodeForTask(SSubplan* pSubplan, int32_t groupId, uint64_t clientId, uint64_t taskId,
                                            const SArray* pSources, bool* pReplaced);
int32_t qContinuePlanPostQuery(void *pPostPlan);

/** Annotate Runner input reuse before child references are rewritten; Readers are borrowed and read-only. */
int32_t qSetStreamBroadcastReuse(SSubplan* pRunner, const SNodeList* pReaderSubplans);

void qClearSubplanExecutionNode(SSubplan* pSubplan);

// Convert to subplan to display string for the scheduler to send to the executor
int32_t qSubPlanToString(const SSubplan* pSubplan, char** pStr, int32_t* pLen);
int32_t qStringToSubplan(const char* pStr, SSubplan** pSubplan);

// Convert to subplan to msg for the scheduler to send to the executor
int32_t qSubPlanBuildInvariantBody(const SSubplan* pPlan, char** ppBody, int32_t* pLen);
int32_t qSubPlanAssembleMsg(const SSubplan* pPlan, const char* body, int32_t bodyLen, const SSubplanTarget* target,
                                char** ppMsg, int32_t* pLen);
int32_t qSubPlanToMsg(const SSubplan* pSubplan, char** pStr, int32_t* pLen);
int32_t qMsgToSubplan(const char* pStr, int32_t len, SSubplan** pSubplan);

SQueryPlan* qStringToQueryPlan(const char* pStr);

void qDestroyQueryPlan(SQueryPlan* pPlan);

#ifdef __cplusplus
}
#endif

#endif /*_TD_PLANNER_H_*/
