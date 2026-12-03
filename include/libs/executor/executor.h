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

#ifndef _TD_EXECUTOR_H_
#define _TD_EXECUTOR_H_

#include <stdint.h>
#include "plannodes.h"
#include "tarray.h"
#ifdef __cplusplus
extern "C" {
#endif

#include "storageapi.h"
#include "tcommon.h"
#include "tmsgcb.h"
#include "storageapi.h"
#include "functionMgt.h"
#include "plannodes.h"

#define QUERY_EXEC_FETCH_MAX_ROWS   4096
#define QUERY_EXEC_FETCH_MAX_BYTES  (INT64_C(64) * 1024 * 1024)
#define QUERY_EXEC_FETCH_MAX_EVENTS 4096

typedef void* qTaskInfo_t;
typedef void* DataSinkHandle;

struct SRpcMsg;
struct SSubplan;
struct SSDataBlock;

typedef int32_t (*localFetchFp)(void*, uint64_t, uint64_t, uint64_t, uint64_t, int64_t, int32_t, void**, SArray*);
typedef int32_t (*localResultBlockFp)(void* param, struct SSDataBlock* pBlock, bool* pContinue);

typedef struct {
  void*              handle;
  bool               localExec;
  localFetchFp       fp;
  SArray*            explainRes;
  bool               directBlock;
  localResultBlockFp putBlockFp;
  void*              putBlockParam;
  bool               continueExec;
} SLocalFetch;

typedef struct {
  void*       tqReader;  // todo remove it
  void*       vnode;
  void*       mnd;
  SMsgCb*     pMsgCb;
  int64_t     version;
  uint64_t    checkpointId;
  bool        initTableReader;
  bool        initTqReader;
  bool        skipRollup;
  int32_t     numOfVgroups;
  void*       sContext;  // SSnapContext*
  void*       pStateBackend;
  void*       pOtherBackend;
  int8_t      fillHistory;
  STimeWindow winRange;
  STimeWindow extWinRange;
  bool        keepVtableAlignSeeds;  // successive source fetches in one aligned stream calculation
  bool        winRangeValid;
  bool        extWinRangeValid;

  struct SStorageAPI api;
  void*              pWorkerCb;
  bool               localExec;
  int64_t            uid;
  void*              streamRtInfo;
  bool               cacheSttStatis;
  int64_t            txnId;  // batch meta txn ID for same-txn visibility
  SCorrelationTaskSession* pCorrelationSession;
} SReadHandle;

typedef struct STrueForInfo {
  ETrueForType trueForType;
  int32_t      count;
  int64_t      duration;
  col_id_t     durationTagColId;  // 0 = use duration literal
  col_id_t     countTagColId;     // 0 = use count literal
} STrueForInfo;

typedef struct SStreamInserterParam {
  SArray*   pFields;       // SArray<SFieldWithOptions>
  SArray*   pFullFields;   // full out stb columns for partial column writes
  SArray*   pFullColCids;  // colIds for pFullFields
  SArray*   pTagFields;    // SArray<SFieldWithOptions>
  int64_t   suid;
  int32_t   sver;
  char*     tbname;
  char*     stbname;
  int8_t    tbType;
  char*     dbFName;
  void*     pSinkHandle;
  SArray*   colCids;
  SArray*   tagCids;
} SStreamInserterParam;

typedef struct SStreamVtableDeployInfo {
  int64_t  uid;
  int32_t  rversion;
  SArray*  addVgIds;
  SArray*  addedVgInfo;  // deploy response,SArray<SStreamTaskAddr>
  int64_t  redeployStartMs;  // redeploy request start time; 0 = none in flight
} SStreamVtableDeployInfo;

typedef void (*FStreamInputStats)(void* param, uint64_t rows, uint64_t blocks);
typedef void (*FStreamBlockingStats)(void* param, bool blocking);

typedef struct {
  SStreamRuntimeFuncInfo funcInfo;  // shallow borrowed view; never destroy its fields
  const SStreamFetchContextSelection* pContextSelection;  // borrowed from this batch's prepared owner
  bool                                readerDimensionBatch;
  bool                   reuseReader;
  bool                   active;
} SStreamFetchRuntimeInfo;

typedef struct {
  SStreamRuntimeFuncInfo funcInfo;
  SStreamFetchRuntimeInfo fetchInfo;
  SStreamContextFrames*   pContextFrames;  // owned by this execution, never by borrowed views
  SStreamPreparedFetchContext* pPreparedFetchContext;  // owned; borrows funcInfo and pContextFrames
  int32_t                 execId;
  bool                    resetFlag;
  bool                    reuseReaderOnFetchReset;
  const SArray*           pForceOutputCols;
  SStreamInserterParam    inserterParams;
  SStreamVtableDeployInfo vtableDeployInfo;
  int8_t*                 vtableDeployGot;
  void*                   pInputStatsParam;
  FStreamInputStats       inputStatsFp;
  void*                   pBlockingStatsParam;
  FStreamBlockingStats    blockingStatsFp;
} SStreamRuntimeInfo;

#define GET_STM_RTINFO(_t)                                                                           \
  (((_t)->pStreamRuntimeInfo)                                                                        \
       ? ((_t)->pStreamRuntimeInfo->fetchInfo.active ? &(_t)->pStreamRuntimeInfo->fetchInfo.funcInfo \
                                                     : &(_t)->pStreamRuntimeInfo->funcInfo)          \
       : NULL)

static FORCE_INLINE bool qStreamFetchReuseReader(const SStreamRuntimeInfo* pRuntime) {
  return pRuntime != NULL &&
         (pRuntime->fetchInfo.active ? pRuntime->fetchInfo.reuseReader : pRuntime->reuseReaderOnFetchReset);
}

static FORCE_INLINE void qClearStreamFetchRuntime(SStreamRuntimeInfo* pRuntime) {
  if (pRuntime == NULL) return;
  memset(&pRuntime->fetchInfo, 0, sizeof(pRuntime->fetchInfo));
}

// in queue mode, data streams are seperated by msg
typedef enum {
  OPTR_EXEC_MODEL_BATCH = 0x1,
  OPTR_EXEC_MODEL_STREAM = 0x2,
  OPTR_EXEC_MODEL_QUEUE = 0x3,
} EOPTR_EXEC_MODEL;

/**
 * Create the exec task for stream mode
 * @param pMsg
 * @param SReadHandle
 * @param vgId
 * @return
 */
int32_t qCreateStreamExecTaskInfo(qTaskInfo_t* pInfo, void* msg, SReadHandle* readers, SStreamInserterParam* pInsertParams, int32_t vgId, int32_t taskId);
typedef enum {
  QUERY_TABLE_SCAN_RESET_FRESH = 0,
  QUERY_TABLE_SCAN_RESET_REUSE_READER = 1,
} EQueryTableScanResetMode;

int32_t qResetTableScan(qTaskInfo_t pInfo, SReadHandle* handle, EQueryTableScanResetMode mode);
int32_t qResetStreamDimensionScan(qTaskInfo_t task, SReadHandle* handle, EQueryTableScanResetMode mode);
// End a retained task's dimension preparation before retiring its batch runtime.
int32_t qClearStreamDimensionPreparation(qTaskInfo_t task);
bool    qNeedReset(qTaskInfo_t pInfo);

/**
 * Create the exec task for queue mode
 * @param pMsg
 * @param SReadHandle
 * @return
 */
qTaskInfo_t qCreateQueueExecTaskInfo(void* msg, SReadHandle* pReaderHandle, int32_t vgId, uint64_t id);

int32_t qGetColumnsFromNodeList(void* data, bool isList, SArray** pColList);
SSDataBlock* createDataBlockFromDescNode(void* pNode);
void    printDataBlock(SSDataBlock* pBlock, const char* flag, const char* taskIdStr, int64_t qId, void *charsetCxt);

int32_t qGetTableList(int64_t suid, void* pVnode, void* node, SArray** tableList, void* pTaskInfo);
int32_t qGetTableListByApi(int64_t suid, void* pVnode, void* node, SArray** tableList, SStorageAPI* pStorageAPI);

/**
 * set the task Id, usually used by message queue process
 * @param tinfo
 * @param taskId
 * @param queryId
 */
int32_t qSetTaskId(qTaskInfo_t tinfo, uint64_t taskId, uint64_t queryId);
bool    qTaskIsDone(qTaskInfo_t tinfo);
bool    qTaskUsesMultiGroupJoinProtocol(qTaskInfo_t tinfo);

/**
 * Update the worker pool callback for a task to match the current executing
 * thread's pool. Defense-in-depth: even if CQuery routing is correct, this
 * ensures pWorkerCb always matches the actual executing pool.
 */
void    qUpdateWorkerCb(qTaskInfo_t tinfo, void* pWorkerCb);
/**
 * Set block for sma
 * @param tinfo
 * @param pBlocks
 * @param numOfInputBlock
 * @param type
 * @return
 */
int32_t qSetSMAInput(qTaskInfo_t tinfo, const void* pBlocks, size_t numOfBlocks, int32_t type);

void    qUpdateTableTagCacheForQuerySub(qTaskInfo_t tinfo, const SArray* tableIdList, SArray* cids, SArray* cidListArray);
int32_t qUpdateTableListForQuerySub(qTaskInfo_t tinfo, const SArray* tableIdList);
int32_t qDeleteTableListForQuerySub(qTaskInfo_t tinfo, const SArray* tableIdList);
int32_t qAddTableListForQuerySub(qTaskInfo_t tinfo, const SArray* tableIdList);

bool qIsDynamicExecTask(qTaskInfo_t tinfo);
bool qIsNoQuickFreeTask(qTaskInfo_t tinfo);

void qDestroyOperatorParam(SOperatorParam* pParam);

void qUpdateOperatorParam(qTaskInfo_t tinfo, void* pParam);

/**
  @brief Take back a param installed by qUpdateOperatorParam and destroy it -- but only
         when it is still the pending (not yet consumed) one. For error rollbacks where
         the exec that would have consumed the param never ran.
*/
void qRemoveOperatorParam(qTaskInfo_t tinfo, void* pParam);

/**
 * Create the exec task object according to task json
 * @param readHandle
 * @param vgId
 * @param pTaskInfoMsg
 * @param pTaskInfo
 * @param qId
 * @return
 */
int32_t qCreateExecTask(SReadHandle* readHandle, int32_t vgId, uint64_t taskId, struct SSubplan* pSubplan,
                        qTaskInfo_t* pTaskInfo, DataSinkHandle* handle, int8_t compressResult, char* sql,
                        EOPTR_EXEC_MODEL model, SArray** subEndPoints, bool enableExplain);
// Call on the receiving task's private subplan after its correlation parameters are bound,
// before qCreateExecTask builds operators. Descriptors for other subplans are ignored.
int32_t qInitCorrelationTimeRange(SSubplan* pSubplan, const SNodeList* pTimeRangeInit);
int32_t qBindCorrelationSubplan(SSubplan* pSubplan, const SArray* pDefs, const SArray* pValues,
                               SNodeList* pTimeRangeInit);

/**
 *
 * @param tinfo
 * @param sversion
 * @param tversion
 * @param rversion
 * @return
 */
int32_t qGetQueryTableSchemaVersion(qTaskInfo_t tinfo, char* dbName, int32_t dbNameBuffLen, char* tableName,
                                    int32_t tbaleNameBuffLen, int32_t* sversion, int32_t* tversion, int32_t* rversion,
                                    int32_t idx, bool* tbGet);

/**
 * The main task execution function, including query on both table and multiple tables,
 * which are decided according to the tag or table name query conditions
 *
 * @param tinfo
 * @param handle
 * @return
 */
int32_t qExecTaskOpt(qTaskInfo_t tinfo, SArray* pResList, uint64_t* useconds, bool* hasMore, SLocalFetch* pLocal,
                     bool processOneBlock);

/** Copy evaluated ranges into finalized table order; NULL uses the existing scan condition. */
int32_t qInstallReaderTableRanges(qTaskInfo_t task, const SArray* readRanges);
/** Borrow a contiguous slice until the ranges are cleared or replaced. */
int32_t qGetReaderTableRangeView(qTaskInfo_t task, int32_t tableStart, int32_t numTables,
                                 const STableScanRange** ranges);
void    qClearReaderTableRanges(qTaskInfo_t task);
/** Finish this group-read batch, preserving task-owned response result blocks. Idempotent. */
void qFinishReaderGroupRead(qTaskInfo_t task);

/** Enable completed trigger-group events for a qualified Reader scan before execution. */
int32_t qEnableReaderGroupOutput(qTaskInfo_t task, bool requested, bool* pEnabled);

int32_t qExecTask(qTaskInfo_t tinfo, SSDataBlock** pBlock, uint64_t* useconds);

/**
 * Transfer one result block from the task-owned reusable result cache.
 * The caller owns the returned block until it is restored or handed to a sink.
 */
int32_t qDetachExecTaskResultBlock(qTaskInfo_t tinfo, SSDataBlock* pBlock, int32_t* pBlockIndex);

/**
 * Restore a block previously detached from the specified reusable cache slot.
 * If a later local fetch has already replaced the slot, this function destroys
 * the stale block and keeps the replacement.
 */
int32_t qRestoreExecTaskResultBlock(qTaskInfo_t tinfo, int32_t blockIndex, SSDataBlock* pBlock);

int32_t qExecutorInit(void);
void    qResetTaskCode(qTaskInfo_t tinfo);
bool    qStreamResetTaskForRetry(qTaskInfo_t tinfo);

void qCleanExecTaskBlockBuf(qTaskInfo_t tinfo);

/**
 * kill the ongoing query asynchronously
 * @param tinfo  qhandle
 * @return
 */
int32_t qAsyncKillTask(qTaskInfo_t tinfo, int32_t rspCode);

int32_t qKillTask(qTaskInfo_t tinfo, int32_t rspCode, int64_t waitDuration);

bool qTaskIsExecuting(qTaskInfo_t qinfo);

/**
 * destroy query info structure
 * @param qHandle
 */
void qDestroyTask(qTaskInfo_t tinfo);

/** Return an estimate of executor-owned memory currently visible from a query task. */
int32_t qGetTaskMemorySize(qTaskInfo_t tinfo, int64_t *pBytes);

void qProcessRspMsg(void* parent, struct SRpcMsg* pMsg, struct SEpSet* pEpSet);

int32_t qGetExplainExecInfo(qTaskInfo_t tinfo, SArray* pExecInfoList);

void        getNextTimeWindow(const SInterval* pInterval, STimeWindow* tw, int32_t order);
void        getInitialStartTimeWindow(SInterval* pInterval, TSKEY ts, STimeWindow* w, bool ascQuery);
STimeWindow getAlignQueryTimeWindow(const SInterval* pInterval, int64_t key);

SArray* qGetQueriedTableListInfo(qTaskInfo_t tinfo);

int32_t qStreamPrepareScan(qTaskInfo_t tinfo, STqOffsetVal* pOffset, int8_t subType);

void qStreamSetOpen(qTaskInfo_t tinfo);

void qStreamSetParams(qTaskInfo_t tinfo, int8_t sourceExcluded, int32_t minPollRows, int64_t timeout, int8_t enableReplay,
                      int64_t startTs);

int32_t qStreamExtractOffset(qTaskInfo_t tinfo, STqOffsetVal* pOffset);

SMqBatchMetaRsp* qStreamExtractMetaMsg(qTaskInfo_t tinfo);
int32_t qTmqAppendSnapshotMetaRsp(SMqBatchMetaRsp* pRsp, void* data, int32_t dataLen, int16_t type);
int32_t qTmqGetSnapshotMetaTableInfo(SStorageAPI* pAPI, SSnapContext* pContext, SMetaTableInfo* pTableInfo);

const SSchemaWrapper* qExtractSchemaFromTask(qTaskInfo_t tinfo);

const char* qExtractTbnameFromTask(qTaskInfo_t tinfo);

void* qExtractReaderFromTmqScanner(void* scanner);
void  qExtractTmqScanner(qTaskInfo_t tinfo, void** scanner);

int32_t  qStreamOperatorReleaseState(qTaskInfo_t tInfo);
int32_t  qStreamOperatorReloadState(qTaskInfo_t tInfo);
int32_t  streamCollectExprsForReplace(qTaskInfo_t tInfo, SArray* pExprs);
int32_t  streamClearStatesForOperators(qTaskInfo_t tInfo);
int32_t  streamExecuteTask(qTaskInfo_t tInfo, SSDataBlock** ppBlock, bool* finished);
int32_t  qSetMultiGroupEogBlock(SSDataBlock* pBlock, uint64_t baseGId);
bool     qIsMultiGroupEogBlock(const SSDataBlock* pBlock);
void     streamDestroyExecTask(qTaskInfo_t tInfo);
int32_t  qStreamCreateTableListForReader(void* pVnode, uint64_t suid, uint64_t uid, int8_t tableType,
                                         SNodeList* pGroupTags, bool groupSort, SNode* pTagCond, SNode* pTagIndexCond,
                                         SStorageAPI* storageAPI, void** pTableListInfo, SHashObj* groupIdMap);

int32_t  qStreamFilterTableListForReader(void* pVnode, SArray* uidList, int64_t version,
                                        SNodeList* pGroupTags, SNode* pTagCond, SNode* pTagIndexCond,
                                        SStorageAPI* storageAPI, SHashObj* groupIdMap, uint64_t suid, SArray** tableList);

SArray*  qStreamGetTableListArray(void* pTableListInfo);
void     qStreamDestroyTableList(void* pTableListInfo);
int32_t  qStreamFilter(SSDataBlock* pBlock, void* pFilterInfo, SColumnInfoData** pRet);
int32_t createExprInfo(SNodeList* pNodeList, SNodeList* pGroupKeys, SExprInfo** pExprInfo, int32_t* numOfExprs);
void    destroyExprInfo(SExprInfo* pExpr, int32_t numOfExprs);

int32_t setTbNameColData(const SSDataBlock* pBlock, SColumnInfoData* pColInfoData, int32_t functionId,
  const char* name);
int32_t setVgIdColData(const SSDataBlock* pBlock, SColumnInfoData* pColInfoData, int32_t functionId, int32_t vgId);
int32_t setVgVerColData(const SSDataBlock* pBlock, SColumnInfoData* pColInfoData, int32_t functionId, int64_t vgVer);


int32_t streamCalcOutputTbName(SNode *pExpr, char *tbname, SStreamRuntimeFuncInfo *pStreamRuntimeFuncInfo);

typedef void (*getMnodeEpset_f)(void *pDnode, SEpSet *pEpset);
typedef int32_t (*getDnodeId_f)(void *pData);
typedef SEpSet* (*getSynEpset_f)(int32_t leaderId);

typedef struct SGlobalExecInfo {
  void*           dnode;
  int32_t         dnodeId;
  int32_t         snodeId;
  getMnodeEpset_f getMnode;
  getDnodeId_f    getDnodeId;

} SGlobalExecInfo;

extern SGlobalExecInfo gExecInfo;

void    gExecInfoInit(void* pDnode, getDnodeId_f getDnodeId, getMnodeEpset_f getMnode);
int32_t getCurrentMnodeEpset(SEpSet* pEpSet);
int32_t cloneStreamInserterParam(SStreamInserterParam** pDst, SStreamInserterParam* pSrc);
void    destroyStreamInserterParam(SStreamInserterParam* pParam);
int32_t streamForceOutput(qTaskInfo_t tInfo, SSDataBlock** pRes, int32_t winIdx);
int32_t streamCalcOneScalarExpr(SNode* pExpr, SScalarParam* pDst, const SStreamRuntimeFuncInfo* pExtraParams);
int32_t streamCalcOneScalarExprInRange(SNode* pExpr, SScalarParam* pDst, int32_t rowStartIdx, int32_t rowEndIdx,  const SStreamRuntimeFuncInfo* pExtraParams);
void    cleanupQueryTableDataCond(SQueryTableDataCond* pCond);
void    setTaskScalarExtraInfo(qTaskInfo_t tinfo);
void    qSetStreamGen(qTaskInfo_t tinfo, uint64_t gen);
int32_t dropStreamTable(SMsgCb* pMsgCb, void* pOutput, SSTriggerDropRequest* pReq);
int32_t dropStreamTableByTbName(SMsgCb* pMsgCb, void* pOutput, SSTriggerDropRequest* pReq, char* tbName);
int32_t qSemWait(qTaskInfo_t pTask, tsem_t* pSem);

int32_t getTaskCode(void* pTaskInfo);
bool    isTaskKilled(void* pTaskInfo);


bool    isTrueForSatisfied(STrueForInfo* pTrueForInfo, int64_t skey, int64_t ekey, int64_t count);
int32_t qFilterTableList(void* pVnode, SArray* uidList, int64_t version, SNode* node, void* pTaskInfo, uint64_t suid);
bool    checkCidInTagCondition(SNode* node, SArray* cidList);
SNode*  getTagCondNodeForStableTmq(void* node);
SNode*  getTagCondNodeForQueryTmq(void* tinfo);

// Pre-initialize external-window runtime (batch mode) from subquery results so that
// downstream scan can build table list with baseGId via stream multi-group path.
int32_t extWinPreInitFromSubquery(SPhysiNode* pNode, SExecTaskInfo* pTaskInfo);
void    qCleanupExternalWindowGroupCtx(SSHashObj* pGroupCalcInfos);

// Federated query: retrieve the remote-side error message stored in the task info.
// Returns NULL if no ext error occurred. The returned pointer is owned by pTaskInfo.
const char* qGetExtErrMsg(qTaskInfo_t tinfo);

// Federated query: retrieve structured pushdown diagnostic stored in task info.
// Returns NULL if no diagnostic occurred. The returned pointer is owned by pTaskInfo.
const SExtPushdownDiagnostic* qGetExtPushdownDiagnostic(qTaskInfo_t tinfo);
#ifdef __cplusplus
}
#endif

#endif /*_TD_EXECUTOR_H_*/
