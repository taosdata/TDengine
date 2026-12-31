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

#ifndef TDENGINE_OPERATOR_H
#define TDENGINE_OPERATOR_H

#include <stddef.h>
#include "streamjoinfilter.h"
#include "tcommon.h"
#ifdef __cplusplus
extern "C" {
#endif

#include "executorInt.h"
typedef struct SOperatorCostInfo {
  TSKEY  execCreate;
  TSKEY  execStart;
  TSKEY  execFirstRow;
  TSKEY  execLastRow;
  uint32_t execTimes;
  TSKEY  execElapsed;
  TSKEY  inputWaitElapsed;
  TSKEY  outputWaitElapsed;
  uint64_t inputRows;
  uint32_t execDepth;  // nested public next-interface call depth
  TSKEY  startTs;   // helper variable to record the start time of the operator
  TSKEY  endTs;     // helper variable to record the end time of the operator
} SOperatorCostInfo;

struct SOperatorInfo;

typedef int32_t (*__optr_open_fn_t)(struct SOperatorInfo* pOptr);
typedef int32_t (*__optr_fn_t)(struct SOperatorInfo* pOptr, SSDataBlock** pResBlock);
typedef void (*__optr_close_fn_t)(void* param);
typedef int32_t (*__optr_explain_fn_t)(struct SOperatorInfo* pOptr, void** pOptrExplain, uint32_t* len);
typedef int32_t (*__optr_reqBuf_fn_t)(struct SOperatorInfo* pOptr);
typedef int32_t (*__optr_get_ext_fn_t)(struct SOperatorInfo* pOptr, SOperatorParam* param, SSDataBlock** pRes);
typedef int32_t (*__optr_notify_fn_t)(struct SOperatorInfo* pOptr, SOperatorParam* param);
typedef void (*__optr_state_fn_t)(struct SOperatorInfo* pOptr);
typedef int32_t (* __optr_reset_state_fn_t)(struct SOperatorInfo* pOptr);

/*
 * Block handoff refill hook.
 *
 * Contract for an operator that has just handed the ownership of its current output block to
 * the consumer: put a fresh, empty block of the same shape into that output field, so the next
 * getNextFn writes into memory nobody else can see.
 *
 * pHandedOff is the block that was just released -- the same pointer getNextFn returned. The hook
 * uses it only to decide whether its own field still holds it; it must not read its contents.
 *
 * Rules every implementation must obey:
 *   - Do NOT read, write, clean, empty, reset or free the handed-off block. It belongs to the
 *     consumer now. Touching it is a use-after-transfer and will corrupt the consumer's rows.
 *   - The replacement block must be usable for a full getNext round: get one from the task's
 *     block pool (optrBlockPoolGet) or create it from the operator's own output descriptor
 *     (pOperator->pPhyNode->pOutputDataBlockDesc), and make sure its capacity matches
 *     resultInfo.capacity.
 *   - If the operator is finished (status == OP_EXEC_DONE) and will never produce again, dropping
 *     the block (setting the field to NULL) is allowed and preferred.
 *   - Publish it before returning: the executor calls this immediately after a handoff and then
 *     loops back to getNextFn.
 *
 * Returning an error aborts the query. There is deliberately no "fall back to copying" path:
 * the plan said TRANSFER, so a producer that cannot deliver is a defect.
 */
typedef int32_t (*__optr_refill_res_fn_t)(struct SOperatorInfo* pOptr, SSDataBlock* pHandedOff);

typedef struct SOperatorFpSet {
  __optr_open_fn_t        _openFn;  // DO NOT invoke this function directly
  __optr_fn_t             _nextFn;  // DO NOT invoke this function directly
  __optr_fn_t             getNextFn;
  __optr_fn_t             cleanupFn;  // call this function to release the allocated resources ASAP
  __optr_close_fn_t       closeFn;
  __optr_reqBuf_fn_t      reqBufFn;  // total used buffer for blocking operator
  __optr_explain_fn_t     getExplainFn;
  __optr_get_ext_fn_t     _nextExtFn;  // DO NOT invoke this function directly
  __optr_get_ext_fn_t     getNextExtFn;
  __optr_notify_fn_t      notifyFn;
  __optr_state_fn_t       releaseStreamStateFn;
  __optr_state_fn_t       reloadStreamStateFn;
  __optr_reset_state_fn_t _resetFn;  // DO NOT invoke this function directly
  __optr_reset_state_fn_t resetStateFn;
  // Releases per-result-row function state (DISTINCT dedup sets and their spill files). Invoked by
  // destroyOperator() before cleanupExprSupp(), the only point where both the expression supp and
  // the result rows are still valid.
  __optr_close_fn_t rowStateCleanupFn;
  // Puts a fresh block into the operator's output field after its ownership has been handed to the
  // consumer. Defaults to optrRefillUnsupported(), which fails the query. See the contract above.
  __optr_refill_res_fn_t refillResultFn;
} SOperatorFpSet;

enum {
  OP_NOT_OPENED = 0x0,
  OP_OPENED = 0x1,
  OP_RES_TO_RETURN = 0x5,
  OP_EXEC_DONE = 0x9,
};

typedef struct SOperatorInfo {
  uint16_t               operatorType;
  int64_t                resultDataBlockId;
  bool                   blocking;  // block operator or not
  bool                   transparent;
  bool                   dynamicTask;
  uint8_t                status;    // denote if current operator is completed
  char*                  name;      // name, for debug purpose
  void*                  info;      // extension attribution
  SExprSupp              exprSupp;
  SExecTaskInfo*         pTaskInfo;
  SOperatorCostInfo      cost;
  SResultInfo            resultInfo;
  SOperatorParam*        pOperatorGetParam;
  SOperatorParam*        pOperatorNotifyParam;
  SOperatorParam**       pDownstreamGetParams;
  SOperatorParam**       pDownstreamNotifyParams;
  struct SOperatorInfo** pDownstream;      // downstram pointer list
  int32_t                numOfDownstream;  // number of downstream. The value is always ONE expect for join operator
  int32_t                numOfRealDownstream;
  SOperatorFpSet         fpSet;
  const void*            pPhyNode;
  // Mirrors ((SPhysiNode*)pPhyNode)->blockHandoff, captured at construction time so the
  // executor never has to reinterpret the plan node while a query is running.
  EBlockHandoffMode      blockHandoff;
  // Row capacity the last handed-off block had, captured before the block was published to the
  // consumer. The refill hook acquires at least this much so the replacement block is usable for a
  // full getNext round without reading the block the consumer now owns.
  int32_t                handoffCapacity;
  // The owning task's block pool (SExecTaskInfo::blockPool). Borrowed, never owned by the operator.
  // A handed-off block goes back to the task that produced it, so the pool is task-scoped; because
  // a task has exactly one root operator and only the root is ever planned for TRANSFER, every
  // block in the pool shares one output descriptor and the pool needs no layout matching.
  struct SOptrBlockPool* pBlockPool;
  // The output-block field this operator publishes. The constructor registers it once with
  // optrRegisterResField(); the generic refill hook then clears and replenishes it if it still holds
  // the block that was just handed off. One pointer, not a table: a field holding anything else is
  // left alone, which is what makes a multi-output operator safe with a second comparison in its
  // own hook rather than a scan over registered slots.
  //
  // An operator that registers no field installs a custom hook instead (table scan rebinds its
  // reader) or stays COPY-only. The capability table qNodeSupportsBlockHandoff() in libs/nodes
  // must agree with what the constructor does here.
  SSDataBlock** pResField;
  // Set when the field is *detach-only*: after a handoff it is cleared to NULL and nothing is
  // allocated in its place. Used by operators that publish a block they do not own outright (the
  // indef-rows runtime destroys its returned block on the next call unless the handoff cleared the
  // field first).
  bool          detachResField;
  // A second output field that may also be published (project's pFinalRes, timeslice's pMergedRes).
  // Checked by the generic hook with one extra pointer comparison. NULL when the operator has a
  // single output.
  SSDataBlock** pAltResField;
  bool          detachAltResField;
  // Number of output blocks this operator has handed to a consumer by ownership transfer. Only a
  // counter: it exists so EXPLAIN ANALYZE can prove the transfer path actually ran instead of
  // trusting that it did. Never read by the executor's own control flow.
  uint64_t      numBlockHandoffs;
} SOperatorInfo;

/**
 * Declare the output-block field of an operator. Call from the constructor, after
 * setOperatorInfo(), with the field the getNextFn returns:
 *
 *     optrRegisterResField(pOperator, &pInfo->binfo.pRes);
 *
 * The field is the address of a pointer that lives as long as the operator, so a field whose value
 * is rebased later (the scan operators swap pResBlock on every round) is still tracked correctly.
 * Registering a second field installs it as the alternate output (pAltResField) rather than
 * replacing the first; a third is an error, because no operator publishes three blocks.
 */
void optrRegisterResField(SOperatorInfo* pOperator, SSDataBlock** ppField);

/**
 * Declare one output-block field that must be *detached* rather than replenished on handoff.
 *
 * Some operators keep their own bookkeeping for the block they last returned and would free it on
 * the next call (the indef-rows window runtime is the canonical case). Handing that block to a
 * consumer and then destroying it would be a use-after-transfer, and allocating a replacement in
 * the field would be wrong too: the next getNext does not write into it. Detaching -- clearing the
 * field to NULL when it still holds the handed-off pointer -- is the only correct action.
 */
void optrRegisterDetachField(SOperatorInfo* pOperator, SSDataBlock** ppField);

// Root resolve initializes mapping from probeBlockId/probeSlot; module resolvers continue that mapping.
// Resolve may remove ineligible descriptors without reading data. Only successful install transfers ownership.
int32_t optrResolveStreamJoinFilter(SOperatorInfo* pProbe, SStreamJoinFilterSpec* pSpec, bool* pEligible);
int32_t optrInstallStreamJoinFilter(SOperatorInfo* pProbe, SStreamJoinFilter** ppFilter);
int32_t projectResolveStreamJoinFilter(SOperatorInfo* pOperator, SStreamJoinFilterSpec* pSpec, bool* pEligible);
int32_t projectInstallStreamJoinFilter(SOperatorInfo* pOperator, SStreamJoinFilter** ppFilter);
int32_t extWinResolveStreamJoinFilter(SOperatorInfo* pOperator, SStreamJoinFilterSpec* pSpec, bool* pEligible);
int32_t extWinInstallStreamJoinFilter(SOperatorInfo* pOperator, SStreamJoinFilter** ppFilter);

// operator creater functions
// clang-format off
int32_t createExchangeOperatorInfo(void* pTransporter, SExchangePhysiNode* pExNode, SExecTaskInfo* pTaskInfo, SOperatorInfo** pInfo);

bool isVirtualAlignSeedScan(const SOperatorInfo* op);
int32_t detachVirtualAlignScanBlock(SOperatorInfo* op, SSDataBlock* block);
int32_t createTableScanOperatorInfo(STableScanPhysiNode* pTableScanNode, SReadHandle* pHandle, STableListInfo* pTableList, SExecTaskInfo* pTaskInfo, SOperatorInfo** pInfo);

int32_t createTableSeqScanOperatorInfo(void* pReadHandle, SExecTaskInfo* pTaskInfo, SOperatorInfo** pOptrInfo);

int32_t createTableMergeScanOperatorInfo(STableScanPhysiNode* pTableScanNode, SReadHandle* readHandle, STableListInfo* pTableListInfo, SExecTaskInfo* pTaskInfo, SOperatorInfo** pInfo);

int32_t createTagScanOperatorInfo(SReadHandle* pReadHandle, STagScanPhysiNode* pPhyNode, STableListInfo* pTableListInfo, SNode* pTagCond, SNode*pTagIndexCond, SExecTaskInfo* pTaskInfo, SOperatorInfo** pInfo);

int32_t createTagRefSourceOperatorInfo(STagRefSourcePhysiNode* pTagRefSourceNode, SReadHandle* pReadHandle, STableListInfo* pTableListInfo, bool remoteResolve, SExecTaskInfo* pTaskInfo, SOperatorInfo** pInfo);

int32_t createSysTableScanOperatorInfo(void* readHandle, SSystemTableScanPhysiNode* pScanPhyNode, STableListInfo* pTableListInfo, const char* pUser, SExecTaskInfo* pTaskInfo, SOperatorInfo** pInfo);
bool sysTableScanHasStreamRootUid(const SReadHandle* pHandle, const SScanPhysiNode* pScan);
void setSysTableScanStreamUid(SOperatorInfo* pOperator, int64_t uid);
void reportStreamAlignMissingSource(SExecTaskInfo* task, const char* virtualColName, const char* dbName,
                                    const char* tbName, const char* colName);

int32_t createTableCountScanOperatorInfo(SReadHandle* handle, STableCountScanPhysiNode* pNode, SExecTaskInfo* pTaskInfo, SOperatorInfo** pInfo);

int32_t createAggregateOperatorInfo(SOperatorInfo** pDownstreams, int32_t numDownstreams, SAggPhysiNode* pNode, SExecTaskInfo* pTaskInfo, SOperatorInfo** pInfo);

int32_t createIndefinitOutputOperatorInfo(SOperatorInfo* downstream, SPhysiNode* pNode, SExecTaskInfo* pTaskInfo, SOperatorInfo** pInfo);

int32_t createProjectOperatorInfo(SOperatorInfo* downstream, SProjectPhysiNode* pProjPhyNode, SExecTaskInfo* pTaskInfo, SOperatorInfo** pInfo);

int32_t createSortOperatorInfo(SOperatorInfo* downstream, SSortPhysiNode* pSortNode, SExecTaskInfo* pTaskInfo, SOperatorInfo** pInfo);

int32_t createMultiwayMergeOperatorInfo(SOperatorInfo** dowStreams, size_t numStreams, SMergePhysiNode* pMergePhysiNode, SExecTaskInfo* pTaskInfo, SOperatorInfo** pInfo);

int32_t createCacherowsScanOperator(SLastRowScanPhysiNode* pTableScanNode, SReadHandle* readHandle, STableListInfo* pTableListInfo, SExecTaskInfo* pTaskInfo, SOperatorInfo** pInfo);

int32_t createIntervalOperatorInfo(SOperatorInfo* downstream, SIntervalPhysiNode* pPhyNode, SExecTaskInfo* pTaskInfo, SOperatorInfo** pInfo);

int32_t createMergeIntervalOperatorInfo(SOperatorInfo* downstream, SMergeIntervalPhysiNode* pIntervalPhyNode, SExecTaskInfo* pTaskInfo, SOperatorInfo** pInfo);

int32_t createMergeAlignedIntervalOperatorInfo(SOperatorInfo* downstream, SMergeAlignedIntervalPhysiNode* pNode, SExecTaskInfo* pTaskInfo, SOperatorInfo** pInfo);

int32_t createSessionAggOperatorInfo(SOperatorInfo* downstream, SSessionWinodwPhysiNode* pSessionNode, SExecTaskInfo* pTaskInfo, SOperatorInfo** pInfo);

int32_t createGroupOperatorInfo(SOperatorInfo* downstream, SAggPhysiNode* pAggNode, SExecTaskInfo* pTaskInfo, SOperatorInfo** pInfo);

int32_t createDataBlockInfoScanOperator(SReadHandle* readHandle, SBlockDistScanPhysiNode* pBlockScanNode, STableListInfo* pTableListInfo, SExecTaskInfo* pTaskInfo, SOperatorInfo** pInfo);

int32_t createTmqScanOperatorInfo(SReadHandle* pHandle, STableScanPhysiNode* pTableScanNode, SNode* pTagCond, STableListInfo* pTableListInfo, SExecTaskInfo* pTaskInfo, SOperatorInfo** pInfo);

int32_t createTmqRawScanOperatorInfo(SReadHandle* pHandle, SExecTaskInfo* pTaskInfo, SOperatorInfo** pInfo);

int32_t createFillOperatorInfo(SOperatorInfo* downstream, SFillPhysiNode* pPhyFillNode, SExecTaskInfo* pTaskInfo, SOperatorInfo** pInfo);

int32_t createStatewindowOperatorInfo(SOperatorInfo* downstream, SStateWindowPhysiNode* pStateNode, SExecTaskInfo* pTaskInfo, SOperatorInfo** pInfo);

int32_t createPartitionOperatorInfo(SOperatorInfo* downstream, SPartitionPhysiNode* pPartNode, SExecTaskInfo* pTaskInfo, SOperatorInfo** pInfo);

int32_t createTimeSliceOperatorInfo(SOperatorInfo* downstream, SPhysiNode* pNode, SExecTaskInfo* pTaskInfo, SOperatorInfo** pInfo);

int32_t createForecastOperatorInfo(SOperatorInfo* downstream, SPhysiNode* pNode, SExecTaskInfo* pTaskInfo, SOperatorInfo** pInfo);

int32_t createGenericAnalysisOperatorInfo(SOperatorInfo* downstream, SPhysiNode* physiNode, SExecTaskInfo* pTaskInfo, SOperatorInfo** pOptrInfo);

int32_t createRowsetSourceOperatorInfo(SPhysiNode* pPhyNode, SExecTaskInfo* pTaskInfo, SOperatorInfo** pOptrInfo);

int32_t createMergeJoinOperatorInfo(SOperatorInfo** pDownstream, int32_t numOfDownstream, SSortMergeJoinPhysiNode* pJoinNode, SExecTaskInfo* pTaskInfo, SOperatorInfo** pInfo);

int32_t createHashJoinOperatorInfo(SOperatorInfo** pDownstream, int32_t numOfDownstream, SHashJoinPhysiNode* pJoinNode, SExecTaskInfo* pTaskInfo, SOperatorInfo** pInfo);
int32_t createThetaJoinOperatorInfo(SOperatorInfo** pDownstream, int32_t numOfDownstream, SThetaJoinPhysiNode* pJoinNode,
                                    SExecTaskInfo* pTaskInfo, SOperatorInfo** pInfo);

int32_t createGroupSortOperatorInfo(SOperatorInfo* downstream, SGroupSortPhysiNode* pSortPhyNode, SExecTaskInfo* pTaskInfo, SOperatorInfo** pInfo);

int32_t createDistinctFilterOperatorInfo(SOperatorInfo* downstream, SDistinctFilterPhysiNode* pPhyNode, SExecTaskInfo* pTaskInfo, SOperatorInfo** pInfo);

int32_t createEventwindowOperatorInfo(SOperatorInfo* downstream, SPhysiNode* physiNode, SExecTaskInfo* pTaskInfo, SOperatorInfo** pInfo);

int32_t createCountwindowOperatorInfo(SOperatorInfo* downstream, SPhysiNode* physiNode, SExecTaskInfo* pTaskInfo, SOperatorInfo** pInfo);

int32_t createWindowFuncOperatorInfo(SOperatorInfo* downstream, SWindowFuncPhysiNode* pWindowNode,
                                     SExecTaskInfo* pTaskInfo, SOperatorInfo** pOptrInfo);

int32_t createGroupCacheOperatorInfo(SOperatorInfo** pDownstream, int32_t numOfDownstream, SGroupCachePhysiNode* pPhyciNode, SExecTaskInfo* pTaskInfo, SOperatorInfo** pInfo);

int32_t createAnomalywindowOperatorInfo(SOperatorInfo* downstream, SPhysiNode* physiNode, SExecTaskInfo* pTaskInfo, SOperatorInfo** pInfo);

int32_t createDynQueryCtrlOperatorInfo(SOperatorInfo** pDownstream, int32_t numOfDownstream, SDynQueryCtrlPhysiNode* pPhyciNode, SExecTaskInfo* pTaskInfo, SOperatorInfo** pInfo);

int32_t createVirtualTableMergeOperatorInfo(SOperatorInfo** pDownstream, int32_t numOfDownstream, SVirtualScanPhysiNode * pJoinNode, SExecTaskInfo* pTaskInfo, SOperatorInfo** pOptrInfo);

int32_t createFederatedScanOperatorInfo(SOperatorInfo* pDownstream, SFederatedScanPhysiNode* pFedScanNode, SExecTaskInfo* pTaskInfo, SOperatorInfo** pOptrInfo);
void    federatedScanResetForNewChild(SOperatorInfo* pOperator);

int32_t createExternalWindowOperator(SOperatorInfo* pDownstream, SPhysiNode* pPhynode, SExecTaskInfo* pTaskInfo, SOperatorInfo** pOptrOut);
int32_t createMergeAlignedExternalWindowOperator(SOperatorInfo* pDownstream, SPhysiNode* pPhynode, SExecTaskInfo* pTaskInfo, SOperatorInfo** ppOptrOut);

// clang-format on

SOperatorFpSet createOperatorFpSet(__optr_open_fn_t openFn, __optr_fn_t nextFn, __optr_fn_t cleanup,
                                   __optr_close_fn_t closeFn, __optr_reqBuf_fn_t reqBufFn,
                                   __optr_explain_fn_t explain, __optr_get_ext_fn_t nextExtFn, __optr_notify_fn_t notifyFn);
void           setOperatorStreamStateFn(SOperatorInfo* pOperator, __optr_state_fn_t relaseFn, __optr_state_fn_t reloadFn);
void           setOperatorResetStateFn(SOperatorInfo* pOperator, __optr_reset_state_fn_t resetFn);
void           setOperatorRowStateCleanupFn(SOperatorInfo* pOperator, __optr_close_fn_t cleanupFn);
int32_t        optrDummyOpenFn(SOperatorInfo* pOperator);
int32_t        appendDownstream(SOperatorInfo* p, SOperatorInfo** pDownstream, int32_t num);
void           setOperatorCompleted(SOperatorInfo* pOperator);
void           setOperatorInfo(SOperatorInfo* pOperator, const char* name, int32_t type, bool blocking, int32_t status,
                               void* pInfo, SExecTaskInfo* pTaskInfo);
int32_t        optrDefaultBufFn(SOperatorInfo* pOperator);
int32_t        optrDefaultGetNextExtFn(struct SOperatorInfo* pOperator, SOperatorParam* pParam, SSDataBlock** pRes);
int32_t        optrDefaultNotifyFn(struct SOperatorInfo* pOperator, SOperatorParam* pParam);
int32_t        setOperatorParams(struct SOperatorInfo* pOperator, SOperatorParam* pInput,
                                 SOperatorParamType type);
// Same fetch/validate/accounting sequence as getNextBlockFromDownstream, but
// returns the code so a caller can tell a failure from an exhausted downstream.
int32_t        getNextBlockFromDownstreamChecked(SOperatorInfo* pOperator,
                                                 int32_t idx, bool clearParam,
                                                 SSDataBlock** ppBlock);
SSDataBlock*   getNextBlockFromDownstream(struct SOperatorInfo* pOperator, int32_t idx);
SSDataBlock*   getNextBlockFromDownstreamRemainDetach(struct SOperatorInfo* pOperator, int32_t idx);
int32_t        getNextBlockFromDownstreamRemainDetachChecked(SOperatorInfo* pOperator, int32_t idx,
                                                            SSDataBlock** pResBlock);
int64_t        getOperatorResultBlockId(struct SOperatorInfo* pOperator, int32_t idx);

int32_t        createOperator(SPhysiNode* pPhyNode, SExecTaskInfo* pTaskInfo, SReadHandle* pHandle, SNode* pTagCond,
                              SNode* pTagIndexCond, const char* pUser, const char* dbname, SOperatorInfo** pOptrInfo,
                              EOPTR_EXEC_MODEL model);
void           destroyOperator(SOperatorInfo* pOperator);
void           destroyOperatorAndDownstreams(SOperatorInfo* pOperator, SOperatorInfo** stream, int32_t num);

int32_t        extractOperatorInTree(SOperatorInfo* pOperator, int32_t type, const char* id, SOperatorInfo** pOptrInfo);
int32_t        getTableScanInfo(SOperatorInfo* pOperator, int32_t* order, int32_t* scanFlag, bool inheritUsOrder);
int32_t        stopTableScanOperator(SOperatorInfo* pOperator, const char* pIdStr, SStorageAPI* pAPI);
int32_t        getOperatorExplainExecInfo(struct SOperatorInfo* operatorInfo, SArray* pExecInfoList);
void *         getOperatorParam(int32_t opType, SOperatorParam* param, int32_t idx);

void doKeepTuple(SWindowRowsSup* pRowSup, int64_t ts, int32_t rowIndex, uint64_t groupId);
void doKeepNewWindowStartInfo(SWindowRowsSup* pRowSup, const int64_t* tsList,
  int32_t rowIndex, uint64_t groupId);
void doKeepNewStateWindowStartInfo(SWindowRowsSup* pRowSup, const int64_t* tsList,
  int32_t rowIndex, uint64_t groupId, const EStateWinExtendOption* extendOption, bool hasPrevWin);
void doKeepCurStateWindowEndInfo(SWindowRowsSup* pRowSup, const int64_t* tsList, 
  int32_t rowIndex, const EStateWinExtendOption* extendOption, bool hasNextWin);

void resetOperatorState(SOperatorInfo* pOper);

int32_t resetAggSup(SExprSupp* pExprSupp, SAggSupporter* pSup, SExecTaskInfo* pTaskInfo,
                    SNodeList* pNodeList, SNodeList* pGroupKeys, size_t keyBufSize, const char* pKey, void* pState,
                    SFunctionStateStore* pStore);
int32_t resetExprSupp(SExprSupp* pExprSupp, SExecTaskInfo* pTaskInfo, SNodeList* pNodeList,
                      SNodeList* pGroupKeys, SFunctionStateStore* pStore);
int32_t copyColumnsValue(SNodeList* pNodeList, int64_t targetBlkId, SSDataBlock* pDst, SSDataBlock* pSrc, int32_t totalRows);

void initOperatorCostInfo(SOperatorInfo* pOperator);
void recordOpExecBegin(SOperatorInfo* pOperator);
void recordOpExecBeforeDownstream(SOperatorInfo* pOperator);
void recordOpExecAfterDownstream(SOperatorInfo* pOperator, size_t inputRows);
void recordOpExecEnd(SOperatorInfo* pOperator, size_t rows);
void resetOperatorCostInfo(SOperatorInfo *pOperator);

#ifdef __cplusplus
}
#endif

#endif  // TDENGINE_OPERATOR_H
