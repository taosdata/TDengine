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
struct SOperatorParam;
struct TdFile;
struct SSpillCryptCtx;
typedef struct SSubQQueryScope SSubQQueryScope;

typedef int32_t (*localFetchFp)(void*, uint64_t, uint64_t, uint64_t, uint64_t, int64_t, int32_t, int32_t, uint64_t,
                                uint64_t, void**, SArray*);
typedef int32_t (*localResultBlockFp)(void* param, struct SSDataBlock* pBlock, bool* pContinue);

/*
 * Delivery of a handed-over block, in process and without a reply channel of its own: pData is a
 * result frame owned by the consumer from the call on, and the call is made on whichever thread
 * produced the block, exactly like an RPC response callback would be.
 */
typedef void (*localFetchDeliveryFp)(void* param, void* pData, int32_t len, int32_t code);

/*
 * Pull one handed-over block from a producer in this process. The call never runs the producer:
 * if its sink holds no block, the request is parked and the delivery fires when one arrives, so
 * the consumer and the producer keep running on their own threads. A SUCCESS return hands the
 * delivery callback to the producer; any failure leaves it with the caller.
 */
typedef int32_t (*localBlockFetchFp)(void* handle, uint64_t, uint64_t, uint64_t, uint64_t, int64_t, int32_t,
                                     int32_t outputShardId, uint64_t outputShardVersion, uint64_t exchangeId,
                                     struct SOperatorParam* pParam, localFetchDeliveryFp deliverFp,
                                     void* deliverParam, void (*freeParam)(void*));

typedef struct {
  void*              handle;
  bool               localExec;
  localFetchFp       fp;
  localBlockFetchFp  blockFp;
  SArray*            explainRes;
  // Present only when the sink was created for the root operator's block handoff. Its presence is
  // a protocol fact, not a hint: a task whose plan says the root transfers blocks must provide it,
  // and a task whose plan says copy must not. qExecTaskOpt() enforces both directions.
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
  SSubQQueryScope* pSubQScope;  // Borrowed from the qworker task.
} SReadHandle;

typedef struct STrueForInfo {
  ETrueForType trueForType;
  int32_t      count;
  int64_t      duration;
  col_id_t     durationTagColId;  // 0 = use duration literal
  col_id_t     countTagColId;     // 0 = use count literal
} STrueForInfo;

typedef struct STrueForEvidence {
  int64_t firstTs;
  int64_t count;
} STrueForEvidence;

typedef struct SStateWinPendingBlock {
  uint64_t    ordinal;
  uint64_t    firstRowPos;
  SSDataBlock* pBlock;
} SStateWinPendingBlock;

typedef struct SStateWinPendingRows {
  SArray*   pBlocks;
  size_t   blockFirst;
  uint64_t nextOrdinal;
  uint64_t nextRowPos;
  size_t   cachedBytes;
  size_t   memoryLimitBytes;  // Zero selects the default limit.
  struct TdFile* pSpillData;
  struct TdFile* pSpillIndex;
  struct SSpillCryptCtx* pSpillCrypt;
  uint64_t spillFirst;
  uint64_t spillCount;
  uint64_t spillReleasePos;
  uint64_t releasedRowPos;
  int64_t  spillDataEnd;
  SSDataBlock* pSpillBlock;
  uint64_t spillBlockOrdinal;
  uint64_t spillBlockIndex;
  uint64_t spillBlockFirstRow;
  uint64_t spillEndRowPos;
} SStateWinPendingRows;

#define STATE_WIN_PENDING_DEFAULT_LIMIT_BYTES (64ULL * 1024 * 1024)

typedef struct SStateWinTrueForSegment {
  uint64_t         stateId;
  uint64_t         startPos;
  uint64_t         lastPos;
  uint64_t         firstLeavePos;
  uint64_t         endResetLastPos;  // Last non-NULL row before an interrupted departure.
  uint64_t         deferredCompatibleLastPos;
  uint64_t         deferredCompatibleStateId;
  STrueForEvidence startEvidence;
  STrueForEvidence endEvidence;  // COUNT may be lazy; materialize before inspecting pending counts.
  uint64_t         endCountBase;  // Shared COUNT clock at the start of this departure.
  int64_t          qualifiedAtNs;  // Optional stream processing clock; queries leave this zero.
  bool             qualified;
  bool             endConfirmed;
  bool             deferredCompatible;
} SStateWinTrueForSegment;

typedef struct SStateWinKeyRegistry {
  SSHashObj* pIds;
  SSHashObj* pLargeIds;
  SArray*    pKeys;
  uint64_t   nextId;
  size_t     keyBytes;
} SStateWinKeyRegistry;

typedef struct SStateWinTrueForMachine {
  SArray* pSegments;  // Sliding view while indexed; materialize before structural mutation/destruction.
  struct SStateWinCountIndex* pCountIndex;
  const SStateWinPendingRows* pPendingRows;
  SStateWinKeyRegistry* pReplayKeys;
  SArray* pReplayStateSlots;
  int32_t replayTsSlot;
  int8_t  extendOption;
  bool    disableIndex;
} SStateWinTrueForMachine;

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

typedef struct SStreamTimeAlignRequestStats {
  uint64_t sourceResetCount;
  uint64_t sourceFetchCount;
  uint64_t sourceRows;
  uint64_t sourceRspBytes;
  uint64_t resetDurationUs;
  uint64_t sinkNotifyDurationUs;
  uint64_t batchSegmentCount;
  uint64_t batchSelectedWindowCount;
  uint64_t batchFallbackRequest;
  uint64_t batchFallbackDisabled;
  uint64_t batchFallbackLimit;
  uint64_t batchFallbackSpan;
  uint64_t batchFallbackPlan;
  uint64_t batchFallbackParam;
  uint64_t batchFallbackCarry;
  uint64_t batchCarryPeakBytes;
} SStreamTimeAlignRequestStats;

enum { MAX_ROLLUP_READ_OWNERS = 65536 };

typedef struct {
  SStreamRuntimeFuncInfo funcInfo;  // shallow borrowed view; never destroy its fields
  const SStreamFetchContextSelection* pContextSelection;  // borrowed from this batch's prepared owner
  bool                                readerDimensionBatch;
  bool                   reuseReader;
  bool                   active;
  SSHashObj*              pRollupReadOwners;
  const SStreamGroupValue* pRollupReadPath;
  uint64_t                 rollupReadRoot;
  int32_t                  rollupSkippedTables;
  bool                     rollupReadLimitExceeded;
} SStreamFetchRuntimeInfo;

typedef struct {
  SStreamRuntimeFuncInfo funcInfo;
  SStreamFetchRuntimeInfo fetchInfo;
  SStreamContextFrames*   pContextFrames;  // owned by this execution, never by borrowed views
  SStreamPreparedFetchContext* pPreparedFetchContext;  // owned; borrows funcInfo and pContextFrames
  int32_t                 execId;
  bool                    resetFlag;
  bool                    reuseReaderOnFetchReset;
  bool                    keepVtableRootRefsOnReset;
  const SArray*           pForceOutputCols;
  SStreamInserterParam    inserterParams;
  SStreamVtableDeployInfo vtableDeployInfo;
  int8_t*                 vtableDeployGot;
  void*                   pInputStatsParam;
  FStreamInputStats       inputStatsFp;
  void*                   pBlockingStatsParam;
  FStreamBlockingStats    blockingStatsFp;
  SStreamTimeAlignRequestStats timeAlignStats;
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
bool    qReleaseStreamReaderParams(qTaskInfo_t task);

/**
 * Create the exec task for queue mode
 * @param pMsg
 * @param SReadHandle
 * @return
 */
qTaskInfo_t qCreateQueueExecTaskInfo(void* msg, SReadHandle* pReaderHandle, int32_t vgId, uint64_t id);

// Returns a borrowed, NUL-terminated member name from a cloned or deserialized stream partition expression.
const char*  qGetJsonTagMember(const SNode* node, col_id_t* cid);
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
bool    qTaskMayNeedVtableRedeploy(qTaskInfo_t tinfo);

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
typedef struct {
  int32_t    paraId;
  int32_t    inputShardId;
  uint64_t   paraGeneration;
  SParaRange inputRange;
  SHashObj*  pScanSlices;  // ownership transfers to the created executor task
  bool       createDataSink;
  void*      localMergeHeader;  // borrowed for the lifetime of the task context
  SLocalMergeMemberIdentity localMergeMember;
  bool       localMergeProducer;
  /* Dynamic-shard subplan: borrowed qworker context for runtime shard growth. NULL for every
   * ordinary task, so the growth hook is never reachable from a plan that did not ask for it. */
  void*      growHandle;
} SExecTaskPara;

int32_t qCreateExecTaskWithParam(SReadHandle* readHandle, int32_t vgId, uint64_t taskId, struct SSubplan* pSubplan,
                                 const SExecTaskPara* pPara, qTaskInfo_t* pTaskInfo, DataSinkHandle* handle,
                                 int8_t compressResult, char* sql, EOPTR_EXEC_MODEL model, SArray** subEndPoints,
                                 bool enableExplain);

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

/*
 * Identity of the task whose block pool a handed-off block belongs to.
 *
 * It is ids, never a task pointer. Producer and consumer are two separate tasks with separate
 * lifetimes, so a handle captured when the block was handed over can be freed while the block is
 * still in flight; the ids survive that, because resolving them either finds a live producer or
 * finds nothing at all, and "nothing at all" has a well-defined meaning (see
 * qReturnHandoffBlockByIds). These are the same ids the scheduler keys a task context by, plus the
 * parallel executor id, since one context may own several executors with one pool each.
 */
typedef struct SLocalBlockOrigin {
  uint64_t qId;
  uint64_t cId;
  uint64_t tId;
  int32_t  eId;
  int32_t  paraId;  // the parallel executor that produced the block; ignored when that task has none
} SLocalBlockOrigin;

/**
 * Looks the producer up by ids and takes the block back into its pool.
 *
 * Returns TSDB_CODE_SUCCESS when the block now belongs to the producer's pool. Any other result
 * means the producer could not be reached, and the caller still owns the block.
 *
 * The scheduler owns the only table that can answer this, so it installs the implementation; the
 * executor just forwards. With no implementation installed every call reports "not found", which
 * makes the caller destroy the block -- the safe answer, never a leak.
 */
typedef int32_t (*qBlockOriginReturnFp)(const SLocalBlockOrigin* pOrigin, SSDataBlock* pBlock);
void qSetBlockOriginReturnFn(qBlockOriginReturnFp fp);

/**
 * Borrow one recycled output block from the task named by pOrigin.
 *
 * A consumer returns every handed-off block to the producer's pool. A sink that hands batches
 * over can keep using that memory: this call pops one free block from the producer's pool, and
 * returns NULL when the pool is empty or the producer is unreachable (the caller then allocates).
 * The returned block has the producer's output layout and no capacity guarantee.
 */
typedef SSDataBlock* (*qBlockOriginGetFp)(const SLocalBlockOrigin* pOrigin);
void qSetBlockOriginGetFn(qBlockOriginGetFp fp);
SSDataBlock* qGetHandoffBlockByIds(const SLocalBlockOrigin* pOrigin);

/*
 * Runtime shard growth for a subplan the plan marked dynamicShards. The executor owns the
 * decision point (the DQC), qworker owns the tasks, so the two meet at this installed function.
 * requestedShardCount is the shard count the decision arrived at; the result is how many shards
 * actually run (admission may grant fewer). A subplan without the flag has no grow handle and
 * this call reports unavailable -- it is not a silent fallback, because only flagged plans are
 * allowed to grow.
 */
typedef int32_t (*qGrowParaShardsFp)(void* growHandle, int32_t requestedShardCount);
void qSetGrowParaShardsFn(qGrowParaShardsFp fp);
int32_t qGrowParaShards(qTaskInfo_t tinfo, int32_t requestedShardCount);

/**
 * Give a handed-off block back to the task that produced it.
 *
 * Used inside one task, where the producer handle is still valid: an operator that took a block from
 * its own task's pool puts it back there so the next round reuses the memory instead of allocating.
 *
 * tinfo may be NULL, which happens when the producer task has already been destroyed; the block
 * is then destroyed here because there is no pool left to own it.
 */
void qReturnHandoffBlock(qTaskInfo_t tinfo, SSDataBlock* pBlock);

/* Pop one free block from this task's pool; NULL when the pool is empty. */
SSDataBlock* qGetHandoffBlock(qTaskInfo_t tinfo);

/**
 * Give a handed-off block back to the task named by pOrigin, or destroy it.
 *
 * This is the only release path for a block that has left its producer task. The holder does not
 * need to remember anything about the producer beyond pOrigin: the ids are resolved against the
 * live task contexts, and the block goes back into that task's pool when they resolve. When they do
 * not, the producer is gone and no pool can take the block, so ownership transfers to the caller
 * and the block is destroyed here -- callers must not touch pBlock afterwards in either case.
 *
 * pOrigin may be NULL, which means the block never had a producer to return to; it is destroyed.
 */
void qReturnHandoffBlockByIds(const SLocalBlockOrigin* pOrigin, SSDataBlock* pBlock);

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

/** Whether an updated operator parameter is still waiting for the next execution to consume it. */
bool qIsOperatorParamPending(qTaskInfo_t qinfo);

/** Wait until an executor task is no longer owned by an execution thread. */
int32_t qWaitTaskIdle(qTaskInfo_t qinfo, int64_t waitDurationMs);

/**
 * destroy query info structure
 * @param qHandle
 */
void qDestroyTask(qTaskInfo_t tinfo);

/** Return an estimate of executor-owned memory currently visible from a query task. */
int32_t qGetTaskMemorySize(qTaskInfo_t tinfo, int64_t *pBytes);

void qProcessRspMsg(void* parent, struct SRpcMsg* pMsg, struct SEpSet* pEpSet);

int32_t qGetExplainExecInfo(qTaskInfo_t tinfo, SArray* pExecInfoList);
int32_t qGetParaExplainExecInfo(qTaskInfo_t tinfo, SArray* pExecInfoList);
int32_t qCreateTaskParaLocalMerge(uint64_t queryId, uint64_t clientId, int32_t functionId, int32_t memberCount,
                                  void** ppHandle);
/** Cancel a task-private local-merge attempt without touching the node registry. */
int32_t qCancelTaskParaLocalMerge(void* handle);
int32_t qCompleteTaskParaLocalMerge(void* handle, int32_t paraId);
void    qFailTaskParaLocalMerge(void* handle, int32_t paraId, int32_t code);
void    qReleaseTaskParaLocalMerge(void* handle, bool cancel);
int32_t qAcquireNodeLocalMergeState(const SLocalMergeRuntimeContract* pContract, int32_t reducerId, void** ppHandle);
/** Cancel a node-scope local-merge attempt without exposing its registry header type. */
int32_t qCancelNodeLocalMergeState(void* handle);
int32_t qRegisterNodeLocalMergeProducer(void* handle, const SLocalMergeMemberIdentity* pIdentity);
int32_t qCompleteNodeLocalMergeProducer(void* handle, const SLocalMergeMemberIdentity* pIdentity);
void    qFailNodeLocalMergeProducer(void* handle, const SLocalMergeMemberIdentity* pIdentity, int32_t code);
void    qReleaseNodeLocalMergeState(void* handle, bool cancel);
/** Initialize or validate the reducer payload attached to a local-merge header. */
int32_t qInitLocalMergeReducer(void* handle, const SLocalMergeReducerOps* pOps, const void* pParam, void** ppPayload);
/** Merge one producer partial into the header payload. */
int32_t qPutLocalMergeData(void* handle, const SLocalMergeMemberIdentity* pIdentity, const void* pInput);
/** Borrow the immutable reducer payload after all expected producers complete. */
int32_t qReadLocalMergeResult(void* handle, const void** ppPayload);
/**
 * Fence an existing node-scope local-merge header before its runtime contract
 * is replaced. This API never creates a header. A non-released fence returns
 * TSDB_CODE_ACTION_IN_PROGRESS and keeps the cancelled registry tombstone
 * until every old task reference is released.
 */
int32_t qFenceNodeLocalMergeState(const SLocalMergeRuntimeContract* pContract, bool* pReleased);

// Pass a complete window computed with this interval and timezone.
void getNextTimeWindow(const SInterval* pInterval, STimeWindow* tw,
                       int32_t order);
void        getInitialStartTimeWindow(SInterval* pInterval, TSKEY ts, STimeWindow* w, bool ascQuery);
STimeWindow getAlignQueryTimeWindow(const SInterval* pInterval, int64_t key);

SArray* qGetQueriedTableListInfo(qTaskInfo_t tinfo);
int32_t qCreateParaTableListSnapshot(qTaskInfo_t tinfo, int64_t* pScanNodeId, void** ppList);
int32_t qGetParaTableListCount(const void* pList, int32_t* pCount);
int32_t qGetParaTableListTableUid(const void* pList, int32_t index, uint64_t* pUid);
int32_t qGetParaTableListIsSuper(const void* pList, bool* pIsSuper);
int32_t qGetParaTableListGroupCount(const void* pList, int32_t* pCount);
int32_t qGetParaTableListSnapshotInfo(const void* pList, uint64_t* pCatalogEpoch, uint64_t* pTableListVersion);
int32_t qCreateParaScanTableListSlice(void* pList, int64_t scanNodeId, const SParaRange* pRange, void** ppSlices);
/*
 * Converts the reader's inclusive window at the executor boundary only.
 *
 * pBounded is false when the scan has no upper bound (ekey == INT64_MAX). The range is still
 * returned with endExclusive == INT64_MAX as the "no upper bound" sentinel; FILE_SET sharding
 * derives the real upper bound from file-set metadata instead of the scan predicate.
 */
int32_t qGetParaTaskTimeRange(qTaskInfo_t tinfo, SParaTimeRange* pRange, bool* pBounded);
/* Applies a validated half-open parallel range to one reader instance. */
int32_t qApplyParaTimeRangeToReadHandle(SReadHandle* pHandle, const SParaTimeRange* pRange);
/*
 * Samples a fixed-width column of the plan's table scan (tables spread across the list, up to 64
 * blocks) and returns its observed [min, max]. Preprocess uses it to bound a group key's
 * cardinality before deciding how many producer shards to create. An expression key, a
 * variable-width column, or a scan that yields no sample reports *pHave = false; callers must
 * treat that as "unknown", not as a small domain.
 */
int32_t qSampleScanColumnRange(SReadHandle* pHandle, SSubplan* pSubplan, qTaskInfo_t tinfo, int16_t slot, int8_t type,
                               double* pMin, double* pMax, bool* pHave);
/*
 * Counts the distinct values a fixed-width column shows in a bounded sample of the plan's table
 * scan. The count saturates at maxDistinct and pRows reports the sampled row count, so the caller
 * can compare occupancy (distinct/sampled rows): a high ratio means a high-cardinality key.
 * *pHave is false when the scan yields no sample.
 */
int32_t qSampleScanColumnDistinct(SReadHandle* pHandle, SSubplan* pSubplan, qTaskInfo_t tinfo, int16_t slot,
                                  int8_t type, int32_t maxBlocks, int64_t maxRows, int32_t* pDistinct,
                                  int64_t* pRows, bool* pHave);
void    qReleaseParaTableListSnapshot(void* pList);
void    qDestroyParaScanTableListSlices(void* pSlices);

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
#define STREAM_TIME_ALIGN_BATCH_MAX_GAP_MS 60000
bool     qStreamTimeAlignBatchSupported(qTaskInfo_t tInfo);
int32_t  qStreamTimeAlignBatchBegin(qTaskInfo_t tInfo, int32_t firstWinIdx, int32_t endWinIdxExclusive);
int32_t  qStreamTimeAlignBatchAdvance(qTaskInfo_t tInfo, int32_t nextWinIdx);
void     qStreamTimeAlignBatchEnd(qTaskInfo_t tInfo);
bool     qStreamTimeAlignBatchStopRequested(qTaskInfo_t tInfo);
int32_t  streamExecuteTask(qTaskInfo_t tInfo, SSDataBlock** ppBlock, bool* finished);
bool     streamTaskIsSubquery(qTaskInfo_t task);
void     streamDiscardSubqueryFetchResults(qTaskInfo_t task);
bool     streamTaskIsScalarSubquery(qTaskInfo_t task);
int32_t  streamExecuteScalarTask(qTaskInfo_t task, SSDataBlock** result, bool* finished);
int32_t  qSetMultiGroupEogBlock(SSDataBlock* pBlock, uint64_t baseGId);
bool     qIsMultiGroupEogBlock(const SSDataBlock* pBlock);
void     streamDestroyExecTask(qTaskInfo_t tInfo);
int32_t  qStreamCreateTableListForReader(void* pVnode, uint64_t suid, uint64_t uid, int8_t tableType,
                                         SNodeList* pGroupTags, bool groupSort, SNode* pTagCond, SNode* pTagIndexCond,
                                         SStorageAPI* storageAPI, void** pTableListInfo, SHashObj* groupIdMap,
                                         SHashObj* partitionInputs);

int32_t qStreamFilterTableListForReader(void* pVnode, SArray* uidList, int64_t version, SNodeList* pGroupTags,
                                        SNode* pTagCond, SNode* pTagIndexCond, SStorageAPI* storageAPI,
                                        SHashObj* groupIdMap, uint64_t suid, SArray** tableList,
                                        SHashObj* partitionInputs);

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
int32_t streamGetInsertTableName(int64_t streamId, int64_t groupId, int8_t tbType, char* tbname, int32_t tbnameLen);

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
void    execPreferCurrentMnodeEpset(SEpSet* pEpSet);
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


bool    isTrueForSatisfied(const STrueForInfo* pTrueForInfo, int64_t skey, int64_t ekey, int64_t count);
void    resetTrueForEvidence(STrueForEvidence* pEvidence);
bool    advanceTrueForEvidence(const STrueForInfo* pLimit, STrueForEvidence* pEvidence, int64_t ts,
                               bool hasEvidence);
int32_t stateWinPendingRowsAppend(SStateWinPendingRows* pPending, const SSDataBlock* pBlock, uint64_t* pOrdinal);
int32_t stateWinPendingRowsAppendSlice(SStateWinPendingRows* pPending, const SSDataBlock* pBlock,
                                       int32_t startRow, int32_t endRow, uint64_t* pOrdinal);
void    stateWinPendingRowsReleaseBefore(SStateWinPendingRows* pPending, uint64_t ordinal);
int32_t stateWinPendingRowsReleaseBeforePos(SStateWinPendingRows* pPending, uint64_t rowPos);
int32_t stateWinPendingRowsLocate(const SStateWinPendingRows* pPending, uint64_t rowPos,
                                  SSDataBlock** ppBlock, int32_t* pRowIndex);
int32_t stateWinPendingRowsCheckpointBlock(SStateWinPendingRows* pending, uint64_t index, bool load,
                                            SSDataBlock** block, uint64_t* rowPos, int32_t* firstRow,
                                            int32_t* encodedBytes);
typedef int32_t (*FStateWinPendingRowsVisit)(void* pContext, SSDataBlock* pBlock, int32_t startRow,
                                             int32_t numRows);
int32_t stateWinPendingRowsVisit(const SStateWinPendingRows* pPending, uint64_t startPos, uint64_t endPos,
                                 FStateWinPendingRowsVisit visit, void* pContext);
void    stateWinPendingRowsClear(SStateWinPendingRows* pPending);
int32_t stateWinTrueForObserve(SStateWinTrueForMachine* pMachine, const STrueForInfo* pStart,
                              const STrueForInfo* pEnd, uint64_t stateId, uint64_t rowPos, int64_t ts,
                              bool hasStateEvidence, SArray* pSettled);
int32_t stateWinTrueForObserveEvidence(SStateWinTrueForMachine* pMachine, const STrueForInfo* pStart,
                                       const STrueForInfo* pEnd, uint64_t stateId, uint64_t rowPos, int64_t ts,
                                       bool hasState, bool hasStartEvidence, bool hasEndEvidence, SArray* pSettled);
int32_t stateWinTrueForObservePartialEnd(SStateWinTrueForMachine* pMachine, const STrueForInfo* pEnd,
                                         const SStateWinKeyRegistry* pRegistry,
                                         SColumnInfoData* const* pColumns, int32_t columnCount,
                                         int32_t rowIndex, uint64_t rowPos, int64_t ts);
int32_t stateWinTrueForObserveRow(SStateWinTrueForMachine* pMachine, SStateWinKeyRegistry* pRegistry,
                                  const STrueForInfo* pStart, const STrueForInfo* pEnd,
                                  SColumnInfoData* const* pColumns, int32_t columnCount, int32_t rowIndex,
                                  uint64_t rowPos, int64_t ts, SArray* pSettled);
int32_t stateWinTrueForObserveBlock(SStateWinTrueForMachine* pMachine, SStateWinKeyRegistry* pRegistry,
                                    SStateWinPendingRows* pPending, const STrueForInfo* pStart,
                                    const STrueForInfo* pEnd, const SSDataBlock* pBlock,
                                    SColumnInfoData* const* pColumns, int32_t columnCount,
                                    const SColumnInfoData* pTsColumn, SArray* pSettled);
int32_t stateWinTrueForObserveSlice(SStateWinTrueForMachine* pMachine, SStateWinKeyRegistry* pRegistry,
                                    SStateWinPendingRows* pPending, const STrueForInfo* pStart,
                                    const STrueForInfo* pEnd, const SSDataBlock* pBlock,
                                    SColumnInfoData* const* pColumns, int32_t columnCount,
                                    const SColumnInfoData* pTsColumn, int32_t startRow, int32_t endRow,
                                    SArray* pSettled);
void    stateWinTrueForClear(SStateWinTrueForMachine* pMachine);
// Restore eager END evidence and an owning array before generic candidate mutation.
void    stateWinTrueForMaterialize(SStateWinTrueForMachine* pMachine);
int32_t stateWinTrueForResolveDeferred(SStateWinTrueForMachine* pMachine,
                                       SStateWinKeyRegistry* pRegistry, const STrueForInfo* pStart,
                                       int32_t columnCount);
bool    stateWinTrueForVisiblePrefix(const SStateWinTrueForMachine* pMachine,
                                     SStateWinTrueForSegment* pSegment, uint64_t* pEndPos);
int32_t stateWinKeyRegistryIntern(SStateWinKeyRegistry* pRegistry, const void* pKey, size_t keyLen,
                                  uint64_t* pStateId);
int32_t stateWinKeyRegistryInternColumns(SStateWinKeyRegistry* pRegistry, SColumnInfoData* const* pColumns,
                                         int32_t columnCount, int32_t rowIndex, uint64_t* pStateId,
                                         bool* pComplete);
int32_t stateWinKeyRegistryInternPattern(SStateWinKeyRegistry* pRegistry, SColumnInfoData* const* pColumns,
                                         int32_t columnCount, int32_t rowIndex, uint64_t* pStateId,
                                         bool* pComplete);
int32_t stateWinKeyRegistryCompareRow(const SStateWinKeyRegistry* pRegistry, uint64_t stateId,
                                      SColumnInfoData* const* pColumns, int32_t columnCount, int32_t rowIndex,
                                      bool* pHasKnownColumn, bool* pCompatible);
int32_t stateWinKeyRegistryClassifyRow(SStateWinKeyRegistry* pRegistry, uint64_t previousStateId,
                                       SColumnInfoData* const* pColumns, int32_t columnCount, int32_t rowIndex,
                                       uint64_t* pStateId, bool* pComplete, bool* pHasKnownColumn,
                                       bool* pPreviousCompatible);
void    stateWinKeyRegistryClear(SStateWinKeyRegistry* pRegistry);
int32_t stateWinKeyRegistryGetKey(const SStateWinKeyRegistry* pRegistry, uint64_t stateId,
                                  const void** ppKey, size_t* pLength);
// Callers must supply every retained segment and the optional predecessor ID.
int32_t stateWinKeyRegistryCompact(SStateWinKeyRegistry* pRegistry, SStateWinTrueForMachine* pMachine,
                                    SArray* pSettled, uint64_t* pPreviousStateId);
int32_t stateWinKeyRegistryCompactAll(SStateWinKeyRegistry* pRegistry, SStateWinTrueForMachine* pMachine,
                                      SArray* pSettled, uint64_t* pPreviousStateId);
int32_t stateWinKeyRegistryRestoreRow(const SStateWinKeyRegistry* pRegistry, uint64_t stateId,
                                      SColumnInfoData* const* pColumns, int32_t columnCount, int32_t rowIndex);
int32_t qFilterTableList(void* pVnode, SArray* uidList, int64_t version, SNode* node, void* pTaskInfo, uint64_t suid);
bool    checkCidInTagCondition(SNode* node, SArray* cidList);
SNode*  getTagCondNodeForStableTmq(void* node);
SNode*  getTagCondNodeForQueryTmq(void* tinfo);

// Pre-initialize external-window runtime (batch mode) from subquery results so that
// downstream scan can build table list with baseGId via stream multi-group path.
int32_t extWinPreInitFromSubquery(SPhysiNode* pNode, SExecTaskInfo* pTaskInfo);
/*
 * Copy the batch external-window list initialized from the subquery: one entry per window row,
 * [skey, ekey] = [wstart, wend]. The caller owns *ppWindows (taosMemoryFree). A task without a
 * non-grouped external-window list (partitioned/grouped or not initialized yet) returns a
 * non-success code, which lets the caller keep the serial plan.
 */
int32_t qGetExtWinWindows(qTaskInfo_t tinfo, STimeWindow** ppWindows, int32_t* pCount);
void    qCleanupExternalWindowGroupCtx(SSHashObj* pGroupCalcInfos);

// Federated query: retrieve the remote-side error message stored in the task info.
// Returns NULL if no ext error occurred. The returned pointer is owned by pTaskInfo.
const char* qGetExtErrMsg(qTaskInfo_t tinfo);

// Federated query: retrieve structured pushdown diagnostic stored in task info.
// Returns NULL if no diagnostic occurred. The returned pointer is owned by pTaskInfo.
const SExtPushdownDiagnostic* qGetExtPushdownDiagnostic(qTaskInfo_t tinfo);

// ---------------------------------------------------------------------------
// Stream notification persistence: fixed-target inserter (DS Sec.7.1).
//
// A stream that persists notifications writes to ONE child table whose identity was fixed when the
// stream was created. Unlike the ordinary stream inserter this path never resolves a database,
// never looks up a vgroup, never creates a table and never touches the stream insert schema cache:
// the target cannot move, so a retry cannot land on a same-name replacement object, and a schema
// difference is an error rather than an invitation to create something.
// ---------------------------------------------------------------------------

#define STREAM_NOTIFY_UNIT_MAX_BYTES     (64 * 1024)
#define STREAM_NOTIFY_UNIT_MAX_ATTEMPTS  2
#define STREAM_NOTIFY_UNIT_ATTEMPT_LIMIT 3

typedef struct SStreamNotifyTarget {
  char     notifyDbFName[TSDB_DB_FNAME_LEN];
  int64_t  notifyDbUid;
  uint64_t stbUid;  // the shared super table the child table was created from
  uint64_t ctbUid;
  char     ctbName[TSDB_TABLE_NAME_LEN];
  int32_t  schemaVer;
  int32_t  vgId;
  int32_t  vgVersion;
} SStreamNotifyTarget;

#define STREAM_NOTIFY_MESSAGE_ID_LEN 36

// One complete encoded row. `ts` and `messageId` form the composite primary key, so two rows may
// share a timestamp as long as their message IDs differ; neither is ever dropped or merged.
typedef struct SStreamNotifyRow {
  int64_t     ts;
  char        messageId[STREAM_NOTIFY_MESSAGE_ID_LEN + 1];
  int32_t     len;   // encoded row bytes in `data`
  const char* data;  // borrowed for the duration of the submit call
  uint64_t    logicalRows;
  uint64_t    deferredLogicalRows;
} SStreamNotifyRow;

// A submit unit: the rows that travel in one request. Rows are never split across units.
typedef struct SStreamNotifyUnit {
  const SStreamNotifyRow* pRows;  // borrowed; points into the caller's array
  int32_t                 numOfRows;
  int32_t                 dataLen;
} SStreamNotifyUnit;

#define STREAM_NOTIFY_SUBMIT_OK      0
#define STREAM_NOTIFY_SUBMIT_UNACKED 1  // response lost: resend the same bytes, once more at most
#define STREAM_NOTIFY_SUBMIT_SKIPPED 2  // nothing to write (already stored): not a failure

// Sends one unit to the fixed target. Returns TSDB_CODE_SUCCESS and sets *pResult to a
// STREAM_NOTIFY_SUBMIT_* value, or an error code. The unit is immutable across attempts.
typedef int32_t (*FStreamNotifyUnitSubmit)(void* pParam, const SStreamNotifyUnit* pUnit, int8_t* pResult);
typedef void (*FStreamNotifyConfirmRows)(void* pParam, uint64_t rows);

typedef struct SStreamNotifyInsertConfig {
  SStreamNotifyTarget target;
  int64_t             streamId;
  int64_t             taskId;
  char                streamName[TSDB_STREAM_FNAME_LEN];
  int32_t             maxUnitBytes;  // 0 = STREAM_NOTIFY_UNIT_MAX_BYTES
  int32_t             maxAttempts;   // 0 = STREAM_NOTIFY_UNIT_MAX_ATTEMPTS
  FStreamNotifyUnitSubmit submitFp;
  void*                   submitParam;
  FStreamNotifyConfirmRows confirmRowsFp;
  void*                    confirmRowsParam;
} SStreamNotifyInsertConfig;

typedef struct SStreamNotifySubmitStat {
  int32_t numOfUnits;
  int32_t numOfSucceeded;
  int32_t numOfSkipped;
  int32_t numOfFailed;
  int32_t numOfUnconfirmed;
  int32_t numOfRetried;
  bool    stoppedOnSchema;
  uint64_t numOfConfirmedLogicalRows;
  uint64_t numOfConfirmedDeferredRows;
} SStreamNotifySubmitStat;

typedef struct SStreamNotifyInserter SStreamNotifyInserter;

int32_t createStreamNotifyInserter(const SStreamNotifyInsertConfig* pConfig, SStreamNotifyInserter** ppInserter);
void    destroyStreamNotifyInserter(SStreamNotifyInserter* pInserter);
// Submits every row to the fixed target. A failed unit does not stop the following ones; a schema
// mismatch does, because every later unit would fail the same way.
int32_t streamNotifyInserterSubmit(SStreamNotifyInserter* pInserter, const SStreamNotifyRow* pRows,
                                   int32_t numOfRows, SStreamNotifySubmitStat* pStat);
// The deploy-time identity this inserter writes through, including the task log context.
int32_t streamNotifyInserterIdentity(const SStreamNotifyInserter* pInserter, SStreamNotifyTarget* pTarget,
                                     int64_t* pStreamId, int64_t* pTaskId, char* streamName, int32_t nameLen);
#ifdef __cplusplus
}
#endif

#endif /*_TD_EXECUTOR_H_*/
