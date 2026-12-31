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

#ifndef TDENGINE_EXECUTORINT_H
#define TDENGINE_EXECUTORINT_H

#ifdef __cplusplus
extern "C" {
#endif

#include "os.h"
#include "osTimezoneRange.h"
#include "tcommon.h"
#include "theap.h"
#include "tlosertree.h"
#include "tsort.h"
#include "tvariant.h"

#include "dataSinkMgt.h"
#include "executil.h"
#include "executor.h"
#include "extConnector.h"
#include "planner.h"
#include "scalar.h"
#include "streamMsg.h"
#include "taosdef.h"
#include "tarray.h"
#include "tfill.h"
#include "thash.h"
#include "tlockfree.h"
#include "tlrucache.h"
#include "tmsg.h"
#include "tpagedbuf.h"
#include "tworker.h"

typedef int32_t (*__block_search_fn_t)(char* data, int32_t num, int64_t key, int32_t order);

typedef struct STsdbReader STsdbReader;
typedef struct STqReader   STqReader;

/* This thread's CPU time in microseconds, for the env-gated execution timing traces. Windows has
 * no POSIX thread clocks; its thread times are FILETIME 100 ns ticks. */
static FORCE_INLINE int64_t optrGetThreadCpuUs(void) {
#ifdef WINDOWS
  FILETIME createTm = {0};
  FILETIME exitTm = {0};
  FILETIME krnlTm = {0};
  FILETIME usrTm = {0};
  if (!GetThreadTimes(GetCurrentThread(), &createTm, &exitTm, &krnlTm, &usrTm)) {
    return 0;
  }
  uint64_t k = ((uint64_t)krnlTm.dwHighDateTime << 32) | krnlTm.dwLowDateTime;
  uint64_t u = ((uint64_t)usrTm.dwHighDateTime << 32) | usrTm.dwLowDateTime;
  return (int64_t)((k + u) / 10);
#else
  struct timespec ts = {0};
  clock_gettime(CLOCK_THREAD_CPUTIME_ID, &ts);
  return (int64_t)ts.tv_sec * 1000000LL + (int64_t)(ts.tv_nsec / 1000);
#endif
}

typedef enum EExtWinMode {
  EEXT_MODE_SCALAR = 1,
  EEXT_MODE_AGG,
  EEXT_MODE_INDEFR_FUNC,
} EExtWinMode;

#define IS_VALID_SESSION_WIN(winInfo)        ((winInfo).sessionWin.win.skey > 0)
#define SET_SESSION_WIN_INVALID(winInfo)     ((winInfo).sessionWin.win.skey = INT64_MIN)
#define IS_INVALID_SESSION_WIN_KEY(winKey)   ((winKey).win.skey <= 0)
#define SET_SESSION_WIN_KEY_INVALID(pWinKey) ((pWinKey)->win.skey = INT64_MIN)

#define IS_NON_STREAM_MODE(_task) ((_task)->execModel != OPTR_EXEC_MODEL_STREAM)
#define IS_STREAM_MODE(_task) ((_task)->execModel == OPTR_EXEC_MODEL_STREAM)
#define IS_STREAM_SINGLE_GRP(_task) (!GET_STM_RTINFO(_task)->isMultiGroupCalc)

/**
 * If the number of generated results is greater than this value,
 * query will be halt and return results to client immediate.
 */
typedef struct SResultInfo {  // TODO refactor
  int64_t totalRows;          // total generated result size in rows
  int64_t totalBytes;         // total results in bytes.
  int32_t capacity;           // capacity of current result output buffer
  int32_t threshold;          // result size threshold in rows.
} SResultInfo;

/*
 * Block pool used by the local block handoff path.
 *
 * It lives on the task (not on an operator) because a handed-off block is returned to the task that
 * produced it, and the task only knows its root.
 *
 * The pool is one free list. The producer pops a block when it needs a fresh output block, and the
 * consumer pushes the block back after reading it. Both are a single CAS on the head pointer:
 *
 *   - no lock, so a return never waits for a producer that is inside a getNext;
 *   - no capacity limit, so a block is never destroyed just because the pool looked full and then
 *     reallocated on the next round;
 *   - no layout scan, so a get never walks the list looking for a block of the right shape.
 *
 * The last point is what makes a task-scoped pool sufficient: only the root operator of a task is
 * ever planned for TRANSFER (setBlockHandoffTree() forces every child to COPY), so every block that
 * enters the pool was built from the same output descriptor. A block that was not built that way is
 * destroyed by its producer instead of being returned here, and the return path trusts that decision
 * rather than re-deriving it.
 *
 * Single-producer / single-consumer: one thread runs getNext (the only popper) and one thread
 * returns blocks (the only pusher), which is why a plain CAS head is safe without a version tag. If
 * a second returner is ever introduced, this must grow one (or one list per returner).
 */
typedef struct SOptrBlockPool {
  SSDataBlock*  pFree;  // free-list head, chained through SSDataBlock.poolNext
  /*
   * A producer fragment may run several executors, and every consumer executor returns the
   * blocks it read. Both sides are therefore multi-threaded whenever the fragment is parallel,
   * so the free list is serialized: a plain Treiber stack tolerates one getter and one putter,
   * not several of either (ABA lets a pop splice in a block another thread already took).
   */
  TdThreadMutex mutex;
  // Counters for EXPLAIN ANALYZE and tests. Never read by the executor's own control flow.
  // They are how a run proves the pool was actually used, not merely planned:
  //   numPuts -- blocks the consumer gave back; every handed-off block should come home
  //   numHits -- pops that found a block, i.e. a returned block was reused instead of allocated
  //   numGets -- pops in total, so numGets - numHits counts the rounds that had to allocate
  // numPuts == 0 means every handed-off block leaked; numHits == 0 means nothing was ever reused.
  int64_t numPuts;
  int64_t numHits;
  int64_t numGets;
} SOptrBlockPool;

void         optrBlockPoolInit(SOptrBlockPool* pPool);
void         optrBlockPoolDestroy(SOptrBlockPool* pPool);
SSDataBlock* optrBlockPoolGet(SOptrBlockPool* pPool);
void         optrBlockPoolPut(SOptrBlockPool* pPool, SSDataBlock* pBlock);

typedef struct STableQueryInfo {
  TSKEY              lastKey;  // last check ts, todo remove it later
  SResultRowPosition pos;      // current active time window
} STableQueryInfo;

typedef struct SLimit {
  int64_t limit;       // default -1, no limit
  int64_t offset;
} SLimit;

typedef struct STableScanAnalyzeInfo SFileBlockLoadRecorder;

typedef struct SIntervalTimingInfo {
  int64_t openCalls;
  int64_t openElapsedUs;
  int64_t downstreamCalls;
  int64_t downstreamElapsedUs;
  int64_t setInputCalls;
  int64_t setInputElapsedUs;
  int64_t hashCalls;
  int64_t hashElapsedUs;
  int64_t hashOutputCalls;
  int64_t hashOutputElapsedUs;
  int64_t hashApplyCalls;
  int64_t hashApplyElapsedUs;
  int64_t hashSeekCalls;
  int64_t hashSeekElapsedUs;
  int64_t initResultCalls;
  int64_t initResultElapsedUs;
  int64_t buildCalls;
  int64_t buildElapsedUs;
  int64_t filterCalls;
  int64_t filterElapsedUs;
} SIntervalTimingInfo;

enum {
  STREAM_RECOVER_STEP__NONE = 0,
  STREAM_RECOVER_STEP__PREPARE1,
  STREAM_RECOVER_STEP__PREPARE2,
  STREAM_RECOVER_STEP__SCAN1,
};

extern int32_t fetchObjRefPool;

typedef struct {
  char*   pData;
  bool    isNull;
  int16_t type;
  int32_t bytes;
} SGroupKeys, SStateKeys;

typedef struct {
  char*           tablename;
  char*           dbname;
  int32_t         tversion;
  int32_t         rversion;
  SSchemaWrapper* sw;
  SSchemaWrapper* qsw;
} SSchemaInfo;

typedef struct SExchangeOpStopInfo {
  int32_t operatorType;
  int64_t refId;
} SExchangeOpStopInfo;

typedef struct SGcOperatorParam {
  int64_t sessionId;
  int32_t downstreamIdx;
  int32_t vgId;
  int64_t tbUid;
  bool    needCache;
} SGcOperatorParam;

typedef struct SGcNotifyOperatorParam {
  int32_t downstreamIdx;
  int32_t vgId;
  int64_t tbUid;
} SGcNotifyOperatorParam;

struct SExprSupp {
  SExprInfo*      pExprInfo;
  int32_t         numOfExprs;  // the number of scalar expression in group operator
  SqlFunctionCtx* pCtx;
  int32_t*        rowEntryInfoOffset;  // offset value for each row result cell info
  SFilterInfo*    pFilterInfo;
  bool            hasWindowOrGroup;    // denote that the function is used with time window or group
  bool            hasWindow;           // denote that the function is used with time window
  bool            hasIndefRowsFunc;
};

typedef enum {
  EX_SOURCE_DATA_NOT_READY = 0x1,
  EX_SOURCE_DATA_STARTED,
  EX_SOURCE_DATA_READY,
  EX_SOURCE_DATA_EXHAUSTED,
} EX_SOURCE_STATUS;

#define COL_MATCH_FROM_COL_ID  0x1
#define COL_MATCH_FROM_SLOT_ID 0x2

typedef struct SLoadRemoteDataInfo {
  uint64_t totalSize;     // total load bytes from remote
  uint64_t totalRows;     // total number of rows
  uint64_t totalElapsed;  // total elapsed time
} SLoadRemoteDataInfo;

typedef struct SLimitInfo {
  SLimit   limit;
  SLimit   slimit;
  uint64_t currentGroupId;
  int64_t  remainGroupOffset;
  int64_t  numOfOutputGroups;
  int64_t  remainOffset;
  int64_t  numOfOutputRows;
} SLimitInfo;

typedef struct SSortMergeJoinOperatorParam {
  bool initDownstream;
} SSortMergeJoinOperatorParam;

typedef enum EExchangeSourceType {
  EX_SRC_TYPE_STB_JOIN_SCAN = 1,
  EX_SRC_TYPE_VSTB_SCAN,
  EX_SRC_TYPE_VSTB_WIN_SCAN,
  EX_SRC_TYPE_VSTB_AGG_SCAN,
  EX_SRC_TYPE_VSTB_TAG_SCAN,
  EX_SRC_TYPE_VTB_WIN_SCAN,
  EX_SRC_TYPE_VSTB_TS_SCAN,
  EX_SRC_TYPE_VSTB_INTERVAL_SCAN,
  EX_SRC_TYPE_VSTB_PART_INTERVAL_SCAN,
  EX_SRC_TYPE_VSTB_SYS_SCAN,
} EExchangeSourceType;

typedef enum {
  DYN_TYPE_EXCHANGE_PARAM = 1,
  NOTIFY_TYPE_EXCHANGE_PARAM,
} EExchangeGetParamType;

typedef struct SExchangeOperatorBasicParam {
  EExchangeGetParamType paramType;
  /* dynamic scan params */
  int32_t               vgId;
  int32_t               srcOpType;
  bool                  tableSeq;
  SArray*               uidList;
  EExchangeSourceType   type;
  bool                  isNewDeployed; // used with newDeployedSrc
  bool                  isNewParam;
  uint64_t              groupid;
  SOrgTbInfo*           orgTbInfo;
  SArray*               batchOrgTbInfo; // SArray<SOrgTbInfo>
  SArray*               tagList;
  SArray*               sysScanReqs; // SArray<SSysTableScanVtbRefReq>
  bool                  streamVtableRootLookup;
  STimeWindow           window;
  /* Dynamic-shard fetch: the DQC names the scan shard its child belongs to; -1 keeps the
   * ordinary whole-stream fetch. It travels with this local param only -- the exchange param
   * never crosses the wire. */
  int32_t               outputShardId;
  SDownstreamSourceNode newDeployedSrc; // used with isNewDeployed
  /* notify scan params */
  TSKEY    notifyTs;
  int8_t   notifyPhase;
  uint64_t notifyScanGroupId;
} SExchangeOperatorBasicParam;

typedef struct SExchangeOperatorBatchParam {
  bool       multiParams;
  SSHashObj* pBatchs;  // SExchangeOperatorBasicParam
} SExchangeOperatorBatchParam;

typedef struct SExchangeOperatorParam {
  bool                        multiParams;
  SExchangeOperatorBasicParam basic;
} SExchangeOperatorParam;

typedef struct SExchangeSrcIndex {
  int32_t srcIdx;
  int32_t inUseIdx;
} SExchangeSrcIndex;

typedef struct SExchangeMultiGroupResult {
  EStreamRunnerFetchType type;
  uint64_t               baseGId;
  SSDataBlock*           pBlock;
  SArray*                pLineage;  // owned until publication
} SExchangeMultiGroupResult;

/* One block the exchange holds that arrived by transfer, together with the identity of the task
 * whose pool it must go back to. The identity is ids rather than a handle because the producer and
 * this consumer are independent tasks: the producer may be torn down while the block is still being
 * read here, and only the ids survive that (they resolve to nothing, which is exactly the answer
 * that hands ownership to this exchange). */
typedef struct SExchangeInFlightBlock {
  SSDataBlock*      pBlock;
  SLocalBlockOrigin origin;
  bool              hasOrigin;
} SExchangeInFlightBlock;

typedef struct SExchangeInfo {
  bool       isExchange;  // KEEP IT FIRST
  SExecTaskInfo* pTaskInfo;  // borrowed owner for request-local stream metrics
  int64_t    seqId;
  SArray*    pSources;
  SSHashObj* pHashSources;
  SArray*    pSourceDataInfo;
  tsem_t     ready;
  void*      pTransporter;
  SRWLatch   streamFetchLock;
  uint64_t   streamFetchId;
  int32_t    streamFetchPending;
  int32_t    streamFetchStopCode;  // Async stop survives the Runner clearing the task error before reset.
  bool       streamFetchEligible;
  bool       projectVtableFetchWindow;
  bool       streamFetchActive;
  bool       streamFetchWaiting;
  bool       streamFetchDiscardResults;  // The terminal consumer will not read more blocks from this round.

  // SArray<SSDataBlock*>, result block list, used to keep the multi-block that
  // passed by downstream operator
  SArray*      pResultBlockList;
  SArray*      pRecycledBlocks;  // build a pool for small data block to avoid to repeatly create and then destroy.
  // SArray<SExchangeInFlightBlock>. Blocks that arrived by transfer rather than as encoded bytes,
  // while the consumer may still be reading them. An entry enters when the exchange accepts the
  // block and leaves when the exchange releases it, which happens as soon as the consumer stops
  // reading it -- either because the exchange handed out the next block or because the query ended.
  //
  // The entry keeps the block's producer identity, and that is the only reason the list exists:
  // releasing a transferred block means giving it back to the task that produced it, and those ids
  // are the only thing that can still name that task. A block the exchange filled itself has no
  // entry. The list also keeps such a block out of the exchange's own recycle pool, since it carries
  // the producer's layout and cannot stand in for a block the exchange fills itself.
  SArray*      pInFlight;
  SArray*      pMultiGroupResultList;        // SArray<SExchangeMultiGroupResult>, Runner or Reader fetch
  SArray*      pPublishedLineage;            // owned; runtime pStreamBlkWinIdx borrows it
  SStreamRuntimeFuncInfo* pPublishedStream;  // borrowed runtime that received pPublishedLineage
  int32_t                 nextGroupIdx;      // strict Runner fetch canonical cursor
  int32_t                 eogSourceCount;    // strict Runner sources at current group barrier
  bool                    strictSourcesValidated;
  bool                    readerGroupRequested;
  bool                    readerDimensionBatch;
  bool                    readerGroupsInitialized;
  int32_t                 readerGroupMode;  // 0 unknown, 1 legacy, 2 grouped
  int32_t                 readerNextGroupIdx;
  SSDataBlock* pDummyBlock;      // dummy block, not keep data
  bool         seqLoadData;      // sequential load data or not, false by default
  bool         dynamicOp;
  /* Every consumer of this exchange reads all sources in full; each one needs its own fetch
   * cursor on the producer, named by this exchange instance's self id rather than the source's
   * (which is shared by every consumer task cloned from the same plan). */
  bool         broadcastSources;
  bool         dynTbname;         // %%tbname for stream
  bool         fastInterval;
  int32_t      current;
  SLoadRemoteDataInfo loadInfo;
  int64_t             self;
  uint64_t            lifecycleQueryId;
  uint64_t            lifecycleTaskId;
  int64_t             lifecycleBlockId;
  int64_t             lifecycleFetchId;
  bool                traceLifecycle;
  SLimitInfo          limitInfo;
  int64_t             openedTs;  // start exec time stamp, todo: move to SLoadRemoteDataInfo
  char*               pTaskId;
  SArray*             pFetchRpcHandles;
  bool                notifyToSend;  // need to send notify STEP DONE message
  TSKEY               notifyTs;      // notify timestamp
  bool                phase2Rescan;  // vtable two-pass: next fetch is phase-2 rescan (reuse reader)
  bool                twoPassExchange;  // vtable two-pass: this exchange re-executes its source, so an
                                        // empty-but-not-completed fetch rsp means "retry", not "exhausted"
  int32_t             twoPassRetryMs;   // vtable two-pass: backoff between empty-rsp retries (0 = none yet)
  int32_t             twoPassRetries;   // vtable two-pass: empty-rsp retry rounds so far (capped, then error)
  int32_t             notifySrcOpType;
  int32_t             readerSrcOpType;
  uint64_t            notifyGroupId;
  int8_t              notifyPhase;
  uint64_t            notifyScanGroupId;
  /* Row accounting for diagnostics: what the sources delivered, what this operator emitted, and
   * what its filter removed on the way. */
  int64_t             emittedRows;
  int64_t             filteredRows;
  int64_t             zeroRowBlocks;
  int64_t             droppedResponses;
  int64_t             droppedRows;
  int64_t             fetchRequests;
  /* In-process fetch callback latency accounting (TSDB_TRACE_TASK_TIME). */
  int64_t             dbgCbCalls;
  int64_t             dbgCbAcquireUs;
  int64_t             dbgCbMidUs;
  int64_t             dbgCbMidCpuUs;
  int64_t             dbgCbLatchUs;
  int64_t             dbgCbParseUs;
  int64_t             dbgCbPostUs;
  int64_t             dbgCbReleaseUs;
  int64_t             fetchResponses;
  int64_t             emptyResponses;
  bool                limitLogged;
} SExchangeInfo;

// ---------------------------------------------------------------------------
// SFederatedScanOperatorInfo  -  state for the FederatedScan operator (Module F)
// ---------------------------------------------------------------------------

// Separators and decimal forms of all fixed-width fields in the cache key.
#define FED_SCAN_TABLE_KEY_SUFFIX_LEN 256
#define FED_SCAN_TABLE_KEY_LEN \
  (TSDB_EXT_SOURCE_NAME_LEN + TSDB_DB_NAME_LEN + TSDB_EXT_SOURCE_SCHEMA_LEN + \
   TSDB_TABLE_NAME_LEN + TSDB_COL_NAME_LEN + 96 + FED_SCAN_TABLE_KEY_SUFFIX_LEN)

// Per-table scan context for multi-table FederatedScan (VStb dynamic dispatch)
typedef struct SFedScanTableCtx {
  SExtConnectorHandle*  pConnHandle;
  SExtQueryHandle*      pQueryHandle;
  bool                  queryStarted;
  bool                  queryFinished;
  bool                  twoPassPhase1Done;
  SExtColTypeMapping*   pDynColMappings;   // dynamically built column mappings (VStb)
  int32_t               numDynColMappings;
  SSDataBlock*          pFetchedBlock;      // last fetched block owned by this table context
  SSDataBlock*          pReferenceRow;
  bool                  hasPreviousTimestamp;
  int64_t               previousTimestamp;
  int64_t               referenceRowsConsumed;
  int32_t               referenceBlockPos;
  bool                  influxV1;
  char                  influxRp[TSDB_EXT_INFLUX_RP_LEN];
} SFedScanTableCtx;
typedef struct SFederatedScanOperatorInfo {
  SFederatedScanPhysiNode*  pFedScanNode;      // physi node ref (not owned)
  SExtConnectorHandle*      pConnHandle;        // connector handle (Module B)
  SExtQueryHandle*          pQueryHandle;       // query handle (Module B)
  bool                      queryStarted;       // query has been issued
  bool                      queryFinished;      // EOF reached
  bool                      twoPassMode;        // true: execute query twice (PRE_SCAN then MAIN_SCAN)
  bool                      twoPassPhase1Done;  // true: PRE_SCAN pass done, now doing MAIN_SCAN pass
  bool                      vstbLimitDemoted;   // true: remote top-N unsupported, retry without it
  bool                      influxV1;           // dialect of the active connection
  int64_t                   fetchedRows;        // cumulative rows fetched
  int64_t                   fetchBlockCount;    // cumulative block count
  int64_t                   elapsedTimeUs;      // cumulative elapsed time (micros)
  SSDataBlock*              pFetchedBlock;      // owned block returned by extConnectorFetchBlock
  char                      remoteSql[TSDB_SHOW_SQL_LEN];  // actual SQL sent to the remote source
  char                      influxRp[TSDB_EXT_INFLUX_RP_LEN]; // active scan namespace; never changes the plan
  char                      extErrMsg[TSDB_EXT_ERR_MSG_LEN];  // formatted remote error message
  // Per-table context cache for VStb multi-table dispatch
  SHashObj*                 pTableCtxMap;       // key: source/db/table/filter hashes, value: SFedScanTableCtx
  char                      activeTableKey[FED_SCAN_TABLE_KEY_LEN];
  // VStb dynamic query: column type mappings built at runtime
  SForeignScanOperatorParam* pActiveVStbParam;  // borrowed ref to current VStb param (not owned)
  SForeignScanOperatorParam* pActiveBatchParam;      // owned copy retained until batch reset/close
  const SForeignScanOperatorParam* pBatchInputIdentity;  // non-owning identity token; never dereferenced
  SForeignScanOperatorParam  activeBatchTableParam;  // shallow view of the current batch table
  int32_t                    currentBatchIdx;        // current table index within pActiveBatchParam
  SSortHandle*               pBatchMergeHandle;      // streaming merge for ordered remote table streams
  SArray*                    pBatchMergeSortInfo;    // sort keys retained for the merge handle lifetime
  SSDataBlock*               pBatchMergeOutput;      // owned output block reused by the streaming merge
  SArray*                    pBatchMergeSourceParams;  // owned SFedBatchMergeSourceParam* entries
  int32_t                    batchMergeTsSlot;       // timestamp slot in normalized federated blocks
  int32_t                    activeBatchTableCount;  // copied table count retained for EXPLAIN
  char                       activeBatchSourceName[TSDB_EXT_SOURCE_NAME_LEN];  // copied source batch key
  bool                       batchMode;              // true after this operator has consumed a batch parameter
  SExtColTypeMapping*       pDynColMappings;    // dynamically built column mappings
  int32_t                   numDynColMappings;
  // True when this federate scan feeds a virtual-table scan operator (either
  // static or VStb dispatch path).  Used to gate per-block TIMESTAMP precision
  // conversion to the consumer's declared precision so unrelated direct
  // external-table queries are unaffected.
  bool                      underVTableScan;
  bool                      hasPreviousTimestamp;
  int64_t                   previousTimestamp;
  int64_t                   referenceRowsConsumed;
  int32_t                   referenceBlockPos;
  SSDataBlock*              pReferenceRow;
  SForeignScanOperatorParam* pStaticReferenceParam;
  bool                      referenceVersionChecked;
  STimeWindow               runtimeTimeRange;
  bool                      hasRuntimeTimeRange;
  const SOperatorParam*     pPrefetchParam;      // borrowed while the dynamic parameter remains owned upstream
  SSDataBlock*              pPrefetchedBlock;    // alias of pFetchedBlock; ownership stays with FederatedScan
  STimeWindow               prefetchWindow;
  bool                      prefetchReady;
  bool                      parallelPrefetch;
  bool                      hasPrefetchDiag;
  SExtPushdownDiagnostic    prefetchDiag;
} SFederatedScanOperatorInfo;

struct SOperatorInfo;

int32_t fedScanVstbTsIndex(const SFederatedScanOperatorInfo* pInfo);
int32_t fedScanValidateReferenceTimestamp(SFederatedScanOperatorInfo* pInfo,
                                          const SColumnInfoData* pTs, int32_t row);
int32_t fedScanAppendTimestampOrder(char* sql, int32_t capacity, int32_t* pOffset,
                                    EExtSourceType sourceType, int8_t bindingKind, const char* timeColumn);
int32_t fedScanAppendTimestampProjection(char* sql, int32_t sqlCapacity, int32_t* pOffset, EExtSourceType srcType,
                                         const char* colName, const char* extTypeName, const char* timezone,
                                         bool timezoneConversionSupported);
bool fedScanReferenceLimitReached(const SFederatedScanOperatorInfo* pInfo);
void fedScanReleaseFetchedBlock(SFederatedScanOperatorInfo* pInfo);
int32_t fedScanSaveActiveCtx(SFederatedScanOperatorInfo* pInfo);
void fedScanRestoreCtx(SFederatedScanOperatorInfo* pInfo, const char* tableKey);
int32_t federatedScanPrefetch(struct SOperatorInfo* pOperator, SOperatorParam* pParam);
void federatedScanPropagatePrefetchError(struct SOperatorInfo* pOperator, int32_t code);
typedef struct SScanInfo {
  int32_t numOfAsc;
  int32_t numOfDesc;
} SScanInfo;

typedef struct SSampleExecInfo {
  double   sampleRatio;  // data block sample ratio, 1 by default
  uint32_t seed;         // random seed value
} SSampleExecInfo;

enum {
  TABLE_SCAN__TABLE_ORDER = 1,
  TABLE_SCAN__BLOCK_ORDER = 2,
};

typedef enum ETableCountState {
  TABLE_COUNT_STATE_NONE = 0,       // before start scan
  TABLE_COUNT_STATE_SCAN = 1,       // cur group scanning
  TABLE_COUNT_STATE_PROCESSED = 2,  // cur group processed
  TABLE_COUNT_STATE_END = 3,        // finish or noneed to process
} ETableCountState;

typedef enum {
  AGG_INDEX_RAW = 0,
  AGG_INDEX_GROUP,
  AGG_INDEX_MERGED_GROUP,
  AGG_INDEX_PARTITION_GROUP,
} EAggIndexMode;

struct SAggSupporter {
  EAggIndexMode  indexMode;
  SSHashObj*     pResultRowHashTable;  // quick locate the window object for each result
  char*          keyBuf;               // window key buffer
  SDiskbasedBuf* pResultBuf;           // query result buffer based on blocked-wised disk file
  int32_t        resultRowSize;  // the result buffer size for each result row, with the meta data size for each row
  int32_t        currentPageId;  // current write page id
  void*          currentPage;    // cached payload pointer of currentPageId, pinned in the result buffer
  void*          pFastInterval;  // private FAST_INTERVAL contiguous result storage
};

typedef struct {
  // if the upstream is an interval operator, the interval info is also kept here to get the time window to check if
  // current data block needs to be loaded.
  SInterval      interval;
  SAggSupporter* pAggSup;
  SExprSupp*     pExprSup;  // expr supporter of aggregate operator
} SAggOptrPushDownInfo;

typedef struct STableMetaCacheInfo {
  SLRUCache* pTableMetaEntryCache;  // 100 by default
  uint64_t   metaFetch;
  uint64_t   cacheHit;
} STableMetaCacheInfo;

typedef struct STableScanBase {
  SFilterInfo*           remoteFilter;  // Borrowed from exprSupp for eligible batch scans.
  STaskSubJobCtx*        remoteCtx;
  STsdbReader*           dataReader;
  SFileBlockLoadRecorder readRecorder;
  SFileBlockLoadRecorder readerCostBaseline;
  STsdbReader*           readerCostBaselineReader;
  SQueryTableDataCond    cond;
  SQueryTableDataCond    orgCond; // use for virtual super table scan
  SAggOptrPushDownInfo   pdInfo;
  SColMatchInfo          matchInfo;
  SReadHandle            readHandle;
  SExprSupp              pseudoSup;
  STableMetaCacheInfo    metaCache;
  int32_t                scanFlag;  // table scan flag to denote if it is a repeat/reverse/main scan
  int32_t                dataBlockLoadFlag;
  SLimitInfo             limitInfo;
  // there are more than one table list exists in one task, if only one vnode exists.
  STableListInfo* pTableListInfo;
  SScanTableRuntime* pTableRuntime;
  bool            tableListFromParaSlice;
  TsdReader       readerAPI;
  int32_t         emptyScanCursor;
} STableScanBase;

int32_t openOrRebindTableReader(STableScanBase* pBase, STableKeyInfo* pTables, int32_t numOfTables, SSDataBlock* pBlock,
                                const char* pTaskId, SHashObj** ppIgnoreTables, bool* pOpened);
int32_t closeTableScanReader(STableScanBase* pBase);

typedef struct SAlignStage SAlignStage;

typedef struct SVtableReaderState {
  STimeWindow window;
  int32_t     scanTimes;
  int8_t      scanFlag;
  int8_t      order;
} SVtableReaderState;

typedef struct STableScanInfo {
  STableScanBase  base;
  SScanInfo       scanInfo;
  SStreamTagLookupPlan* pTagLookupPlan;  // owned by this scan for one dimension batch
  bool                  tagLookupPreparationAttempted;
  int32_t         scanTimes;
  SSDataBlock*    pResBlock;
  // Block handoff: a scanner writes into the one block its reader is bound to, so handing that
  // block to a consumer means rebinding the reader to a replacement. pResProto is an identical,
  // never-published block used as the template for the replacement, because the refill hook may
  // not read the block the consumer now owns. Kept in sync wherever pResBlock is (re)created.
  SSDataBlock*    pResProto;
  /* Rows-only mode: packed one-row-per-storage-block result, rebuilt for every published batch. */
  SHashObj*       pIgnoreTables;
  SHashObj*       pIntervalLimitStates;  // uid -> ordered window prefix state
  int64_t         intervalLimit;
  int32_t         intervalTsSlot;
  SSDataBlock*    pGroupEndBlock;
  SArray*         pReaderGroups;  // owned, sorted unique uint64_t trigger gids
  int32_t         readerGroupIndex;
  bool            readerSubgroupActive;
  SSampleExecInfo sample;           // sample execution info
  int32_t         tableStartIndex;  // current group scan start
  int32_t         tableEndIndex;    // current group scan end
  int32_t         paraTableBegin;   // immutable para slice, inclusive
  int32_t         paraTableEnd;     // immutable para slice, exclusive
  int32_t         currentGroupId;
  SArray*         pStreamScanBatch;
  int32_t         streamScanBatchIndex;
  bool            streamScanBatchCollecting;
  bool            streamScanBatchDisabled;
  int32_t         currentTable;
  int8_t          scanMode;
  int8_t          assignBlockUid;
  bool            fastInterval;
  uint8_t         countState;  // empty table count state
  bool            hasGroupByTag;
  bool            filesetDelimited;
  bool            needCountEmptyTable;
  // for virtual super table scan
  SSDataBlock*    pOrgBlock;
  SSDataBlock*    pVstbOutputBlock;
  SSDataBlock*    pBoundaryBlock;
  SHashObj*       pVtbAlignSeedStates;  // source name (stream) or uid (ordinary query) -> SAlignSourceState
  char            activeAlignSource[TSDB_TABLE_NAME_LEN];  // current seeded stream source
  uint8_t         staticSeedPhase;
  SHashObj*       pVtableReaderLimits;  // source uid -> SLimitInfo for interleaved readers
  bool            ignoreTag;
  bool            virtualStableScan;
  uint8_t         vtablePrecision;
  uint8_t         srcPrecision;        // source DB precision for virtual table scan; UINT8_MAX = unknown
  uint8_t         outputTsPrecision;  // cross-precision: convert TIMESTAMP cols to this precision at scan output; UINT8_MAX = no conversion
  SHashObj*       readerCache;
  void*           pHistoryBlock;
  SHashObj*       pVtableReaderStates;  // source uid -> physical window and scan progress of the cached reader
  uint64_t        activeVtableReaderUid;  // source uid whose progress is currently reflected in this operator
  bool            newReader;
  SArray*         pBlockColMap;
  SSHashObj*      pVstbSchemaSlots;
  // Cross-precision VTB_AGG source scans merge physical rows that map to the
  // same virtual timestamp before partial aggregation. Keep the final merged
  // group until the next block or reader EOF.
  SSDataBlock*    pVtickCarry;
  // for virtual super table batch scan
  int32_t         lastBatchIdx;
  int32_t         currentBatchIdx;
  STimeWindow     lastTimeWindow;
  TSKEY*          lastSampleTs;  // last non-NULL per source column after stream timestamp conversion
  SArray*         lastColArray;
  SArray*         lastBlockColArray;
  SArray*         pBatchColMap;  // SArray<SOrgTbInfo>
  STimeWindow     cachedTimeWindow;
  SArray*         cachedTagList;
  uint64_t        cachedGroupId;
  int8_t          currentPhase;  // EScanPhase for MAIN_FIRST groupSort
  bool            groupSort;  // scan table groups sequentially
  bool            groupDone;  // early-stop the current MAIN_FIRST group
  SAlignStage*    pAlignStage;  // TIME_ALIGN stage for non-virtual table inputs
  SSDataBlock*    pAlignPendingIn;  // input block waiting for a phase-switch flush
  int8_t          alignPhase;
  bool            alignPhaseValid;
  bool            alignAfterSeeded;
  int8_t          alignOrder;
  // Time-sliced ASOF build scan: the newest row before the slice window is emitted first, so a
  // probe row at the window start still sees the candidate the serial join would have matched.
  STimeWindow     carryWindow;
  bool            carryValid;
  bool            carryDone;
} STableScanInfo;

typedef enum ESubTableInputType {
  SUB_TABLE_MEM_BLOCK,
  SUB_TABLE_EXT_PAGES,
} ESubTableInputType;

typedef struct STmsSubTableInput {
  STsdbReader*        pReader;
  SQueryTableDataCond tblCond;
  STableKeyInfo*      pKeyInfo;
  bool                bInMemReader;
  bool                atFilesetEnd;
  int64_t             currentTs;
  ESubTableInputType  type;
  SSDataBlock*        pReaderBlock;

  SArray*      aBlockPages;
  SSDataBlock* pPageBlock;
  int32_t      pageIdx;

  int32_t      rowIdx;
  int64_t*     aTs;
  SSDataBlock* pInputBlock;
} STmsSubTableInput;

typedef struct SBlockOrderInfo SBlockOrderInfo;
typedef struct STmsSubTablesMergeInfo {
  SBlockOrderInfo* pTsOrderInfo;
  SBlockOrderInfo* pPkOrderInfo;

  int32_t                 numSubTables;
  STmsSubTableInput*      aInputs;
  SMultiwayMergeTreeInfo* pTree;
  int32_t                 numSubTablesCompleted;

  int32_t        numTableBlocksInMem;
  SDiskbasedBuf* pBlocksBuf;

  int32_t numInMemReaders;

  bool    pruningEnabled;
  bool    hasCutoff;
  int64_t cutoffTs;
  int32_t maxBlockRows;
  int32_t nextCutoffSearchRows;
} STmsSubTablesMergeInfo;

typedef struct STableMergeScanInfo {
  int32_t         tableStartIndex;
  int32_t         tableEndIndex;
  int32_t         paraTableBegin;
  int32_t         paraTableEnd;
  bool            hasGroupId;
  uint64_t        groupId;
  uint64_t        baseGroupId;
  int8_t          currentPhase;
  bool            groupDone;
  bool            phaseDone;
  STimeWindow     phaseWins[SCAN_PHASE_PREV + 1];
  STableScanBase  base;
  int32_t         bufPageSize;
  uint32_t        sortBufSize;  // max buffer size for in-memory sort
  SArray*         pSortInfo;
  SSortHandle*    pSortHandle;
  SSDataBlock*    pSortInputBlock;
  SSDataBlock*    pReaderBlock;
  // Block handoff: pResBlock is the block this operator publishes, and the reader fills
  // pReaderBlock. pResProto mirrors pResBlock's layout and is never published; the refill hook
  // clones it, because the block being handed off may not be read afterwards.
  SSDataBlock*    pResProto;
  int64_t         startTs;  // sort start time
  SLimitInfo      limitInfo;
  int64_t         numOfRows;
  SScanInfo       scanInfo;
  int32_t         scanTimes;
  int32_t         readIdx;
  SSDataBlock*    pResBlock;
  SSampleExecInfo sample;         // sample execution info
  SSHashObj*      mTableNumRows;  // uid->num of table rows
  SHashObj*       mSkipTables;
  SSortExecInfo   sortExecInfo;
  bool            needCountEmptyTable;
  bool            bGroupProcessed;  // the group return data means processed
  bool            filesetDelimited;
  bool            bNewFilesetEvent;
  bool            bNextDurationBlockEvent;
  int64_t         groupMergeLimitTs;
  int32_t         numNextDurationBlocks;
  SSDataBlock*    nextDurationBlocks[2];
  bool            rtnNextDurationBlocks;
  int32_t         nextDurationBlocksIdx;
  bool            bSortRowId;
  bool            transferReaderBlocks;
  int32_t         readerBlockCapacity;

  STmsSubTablesMergeInfo* pSubTablesMergeInfo;

  // TIME_ALIGN over a super table: the stage runs on each per-table block
  // before the block enters the ts merge, so PREV/NEXT state is keyed by the
  // block uid and rows of different tables never mix in one fill series.
  SAlignStage* pAlignStage;
  bool         alignSourceDone;  // source exhausted; publish the remaining held blocks
} STableMergeScanInfo;

typedef struct STagScanFilterContext {
  SHashObj* colHash;
  int32_t   index;
  SArray*   cInfoList;
  int32_t   code;
} STagScanFilterContext;

typedef struct STagScanInfo {
  SColumnInfo*          pCols;
  SSDataBlock*          pRes;
  SColMatchInfo         matchInfo;
  int32_t               curPos;
  SReadHandle           readHandle;
  STableListInfo*       pTableListInfo;
  uint64_t              suid;
  void*                 pCtbCursor;
  SNode*                pTagCond;
  SNode*                pTagIndexCond;
  STagScanFilterContext filterCtx;
  SArray*               aUidTags;     // SArray<STUidTagInfo>
  SArray*               aFilterIdxs;  // SArray<int32_t>
  SArray*               pVirtualTagCols;
  struct SRefChainCtx*  pVirtualTagCtx;
  SEpSet                virtualTagEpSet;
  int32_t               virtualTagBatchStart;
  bool                  isVirtualStable;
  SStorageAPI*          pStorageAPI;
  SLimitInfo            limitInfo;
  // Immutable parallel slice: when present the scan iterates only the slice's tables and skips
  // the catalog cursor path (which has no table list to slice).
  SScanTableRuntime*    pTableRuntime;
} STagScanInfo;


enum {
  PROJECT_RETRIEVE_CONTINUE = 0x1,
  PROJECT_RETRIEVE_DONE = 0x2,
};

typedef struct STimeWindowAggSupp {
  TSKEY           maxTs;
  TSKEY           minTs;
  SColumnInfoData timeWindowData;  // query time window info for scalar function execution.
} STimeWindowAggSupp;

typedef struct STmqQueryScanInfo {
  SExprInfo*        pPseudoExpr;
  int32_t           numOfPseudoExpr;
  SExprSupp         tagCalSup;
  int32_t           primaryTsIndex;  // primary time stamp slot id
  SReadHandle       readHandle;
  SColMatchInfo     matchInfo;
  SHashObj*         pCol2SlotId;

  SSDataBlock* pRes;         // result SSDataBlock
  STqReader*   tqReader;

  STableListInfo* pTableListInfo;

  struct SOperatorInfo* pTmqScanOp;
  struct SOperatorInfo* pTableScanOp;
  // status for tmq
  SNodeList* pGroupTags;
  SNode*     pTagCond;
  SNode*     pTagIndexCond;
  SStoreTqReader    readerFn;
} STmqQueryScanInfo;

typedef struct {
  struct SVnode*       vnode;  // todo remove this
  SSDataBlock          pRes;   // result SSDataBlock
  STsdbReader*         dataReader;
  struct SSnapContext* sContext;
  SStorageAPI*         pAPI;
  STableListInfo*      pTableListInfo;
} STmqRawScanInfo;

typedef struct STableCountScanSupp {
  int16_t dbNameSlotId;
  int16_t stbNameSlotId;
  int16_t tbCountSlotId;
  bool    groupByDbName;
  bool    groupByStbName;
  char    dbNameFilter[TSDB_DB_NAME_LEN];
  char    stbNameFilter[TSDB_TABLE_NAME_LEN];
  int8_t  tbCountType;  // ins_tables row type filter (TSDB_* table entry type); 0 = no filter
} STableCountScanSupp;

typedef struct SOptrBasicInfo {
  SResultRowInfo resultRowInfo;
  SSDataBlock*   pRes;
  bool           mergeResultBlock;
  int32_t        inputTsOrder;
  int32_t        outputTsOrder;
  EDataOrderLevel inputDataOrder;
  EDataOrderLevel outputDataOrder;
} SOptrBasicInfo;

static FORCE_INLINE void setOptrBasicInfoOrder(SOptrBasicInfo* pInfo, const SPhysiNode* pNode) {
  pInfo->inputTsOrder = pNode->inputTsOrder;
  pInfo->outputTsOrder = pNode->outputTsOrder;
  // Maps planner's require/result data order to executor's input/output data order.
  // inputDataOrder is used by optrHasOrderedInput() to decide if sorted execution path is viable.
  pInfo->inputDataOrder = pNode->requireDataOrder;
  pInfo->outputDataOrder = pNode->resultDataOrder;
}

static FORCE_INLINE bool optrHasOrderedInput(const SOptrBasicInfo* pInfo, EDataOrderLevel minLevel) {
  return (pInfo->inputTsOrder == TSDB_ORDER_ASC || pInfo->inputTsOrder == TSDB_ORDER_DESC) &&
         pInfo->inputDataOrder >= minLevel;
}

static FORCE_INLINE bool optrHasOrderedOutput(const SOptrBasicInfo* pInfo, EDataOrderLevel minLevel) {
  return (pInfo->outputTsOrder == TSDB_ORDER_ASC || pInfo->outputTsOrder == TSDB_ORDER_DESC) &&
         pInfo->outputDataOrder >= minLevel;
}
typedef struct SIndefRowsWindowState {
  STimeWindow  win;      // logical window range for this state
  uint64_t     groupId;  // source group id of this logical window
  SResultRow*  pRow;     // persistent function state for this logical window
  SList*       pSealedBlocks;  // SList<SSDataBlock*> - completed full blocks
  SSDataBlock* pCurBlock;      // block currently being filled
  // Source row slices aligned with pSealedBlocks/pCurBlock; only kept when the
  // projection contains nested window pseudo-columns that must be re-evaluated
  // once the final window range is known.
  SList*       pSealedSrcBlocks;
  SSDataBlock* pCurSrcBlock;
} SIndefRowsWindowState;

typedef struct SIndefRowsStateKey {
  uint64_t groupId;
  TSKEY    skey;
} SIndefRowsStateKey;

typedef struct SIndefRowsRuntime {
  SSHashObj*             pOpenStatesMap;  // key: SIndefRowsStateKey -> val: SIndefRowsWindowState*
  SList*                 pReadyBlocks;    // SList<SSDataBlock*> - blocks ready to return to upstream
  SSDataBlock*           pReturnedBlock;  // last returned block, destroyed on next fetch
  SArray*                pPseudoColInfo;  // pseudo-column slot mapping for direct project
  SSDataBlock*           pTmpBlock;       // reusable temp block for one segment copy
  int32_t                blockCapacity;   // max rows per output block
  SExprSupp              projSupp;        // projection expressions for pure raw-col/scalar window queries
  SArray*                pRecomputeExprIdx;  // projection exprs with nested window pseudo-columns (int32_t indexes)
} SIndefRowsRuntime;

typedef struct SIntervalException {
  STimeWindow current;
  STimeWindow next;
} SIntervalException;

// For overlapping windows, starts occupy [0, size - steps) and exclusive
// ends occupy [steps, size). Only the starts are searchable.
typedef struct SIntervalBoundaries {
  TSKEY*   keys;
  TSKEY    lastBlockEnd;
  uint16_t size;
  uint16_t capacity;
  uint16_t cursor;
  uint16_t steps;  // Zero selects the adjacent window fast path.
  bool     frozen;
  uint8_t  missRuns;
  // With a nonzero scale, size, capacity, cursor and frozen refer to
  // exceptions instead of keys. Only one array can be active.
  bool                repeated;
  SIntervalException* exceptions;
  int64_t        ticksPerSec;
  STzOffsetRange range;
} SIntervalBoundaries;

typedef struct SIntervalAggOperatorInfo {
  SOptrBasicInfo     binfo;              // basic info
  SAggSupporter      aggSup;             // aggregate supporter
  SExprSupp          scalarSupp;         // supporter for perform scalar function
  SGroupResInfo      groupResInfo;       // multiple results build supporter
  SInterval          interval;           // interval info
  int32_t            primaryTsIndex;     // primary time stamp slot id from result of downstream operator.
  EOPTR_EXEC_MODEL   execModel;
  STimeWindow        win;                // query time range
  SArray*            pInterpCols;        // interpolation columns
  STimeWindowAggSupp twAggSup;
  SArray*            pPrevValues;  //  SArray<SGroupKeys> used to keep the previous not null value for interpolation.
  // SArray initialized with numOfExprs pre-sized zeroed entries, indexed by output expression.
  SArray*            pBitDurationInterpCaches;
  bool               cleanGroupResInfo;
  bool               indefRowsMode;
  bool               timeWindowInterpo;
  bool               limited;
  bool               slimited;
  SIndefRowsRuntime  indefRows;
  struct SOperatorInfo* pOperator;
  // for limit optimization
  int64_t       limit;
  int64_t       slimit;
  uint64_t      curGroupId;  // initialize to UINT64_MAX
  uint64_t      handledGroupNum;
  BoundedQueue* pBQ;
  void*         pExInterval;
  SIntervalTimingInfo timing;
  SIntervalBoundaries boundaries;
} SIntervalAggOperatorInfo;

typedef struct SMergeAlignedIntervalAggOperatorInfo {
  SIntervalAggOperatorInfo* intervalAggOperatorInfo;

  uint64_t     groupId;  // current groupId
  int64_t      curTs;    // current ts
  SSDataBlock* prefetchedBlock;
  SResultRow*  pResultRow;
  void*        pFastInterval;  // private FAST_INTERVAL multi-source partial-result cache
  void*        pExInterval;
} SMergeAlignedIntervalAggOperatorInfo;

typedef struct SOpCheckPointInfo {
  uint16_t  checkPointId;
  SHashObj* children;  // key:child id
} SOpCheckPointInfo;

typedef struct SWindowRowsSup {
  STimeWindow win;
  TSKEY       prevTs;  // previous timestamp, used for window aggregation
  int32_t     startRowIndex;
  int32_t     numOfRows;
  uint64_t    groupId;
  uint32_t    numNullRows;           // number of continuous all-NULL rows
  uint32_t    numDeferredPartialNull; // number of continuous deferred partial-NULL rows
  uint32_t    numDeferredTailAllNull; // trailing all-NULL suffix after deferred partial-NULL rows
  int32_t     firstDeferredPartialRowIndex; // first deferred partial-NULL row index in current pending segment
  TSKEY       lastDeferredPartialNullTs; // timestamp of the last deferred partial-NULL row
  TSKEY       lastTs;  // last row's timestamp, used for checking duplicated ts
} SWindowRowsSup;

// return true if there are continuous rows with null state col
// state window operator needs to handle these rows specially
static inline bool hasContinuousNullRows(SWindowRowsSup* pRowSup) {
  return pRowSup->numNullRows > 0;
}

// reset on initialization or found of a row with non-null state col
static inline void resetNumNullRows(SWindowRowsSup* pRowSup) {
  pRowSup->numNullRows = 0;
  pRowSup->numDeferredPartialNull = 0;
  pRowSup->numDeferredTailAllNull = 0;
  pRowSup->firstDeferredPartialRowIndex = -1;
  pRowSup->lastDeferredPartialNullTs = INT64_MIN;
}

static inline void resetWindowRowsSup(SWindowRowsSup* pRowSup) {
  if (NULL == pRowSup) {
    return;
  }

  pRowSup->win.skey = pRowSup->win.ekey = 0;
  pRowSup->prevTs = INT64_MIN;
  pRowSup->startRowIndex = pRowSup->groupId = 0;
  pRowSup->numOfRows = pRowSup->numNullRows = pRowSup->numDeferredPartialNull = 0;
  pRowSup->numDeferredTailAllNull = 0;
  pRowSup->firstDeferredPartialRowIndex = -1;
  pRowSup->lastDeferredPartialNullTs = INT64_MIN;
}

typedef int32_t (*AggImplFn)(struct SOperatorInfo* pOperator, SSDataBlock* pBlock);

typedef struct SSessionAggOperatorInfo {
  SOptrBasicInfo        binfo;
  SAggSupporter         aggSup;
  SExprSupp             scalarSupp;  // supporter for perform scalar function
  SGroupResInfo         groupResInfo;
  SWindowRowsSup        winSup;
  bool                  reptScan;  // next round scan
  int64_t               gap;       // session window gap
  int32_t               tsSlotId;  // primary timestamp slot id
  STimeWindowAggSupp    twAggSup;
  bool                  indefRowsMode;
  SIndefRowsRuntime     indefRows;
  struct SOperatorInfo* pOperator;
  bool                  cleanGroupResInfo;
} SSessionAggOperatorInfo;

typedef struct SStateWindowOperatorInfo {
  SOptrBasicInfo        binfo;
  SAggSupporter         aggSup;
  SExprSupp             scalarSup;
  SGroupResInfo         groupResInfo;
  SWindowRowsSup        winSup;
  SArray*               stateCols;  // SArray<SColumn>
  bool                  hasKey;    // has key means the state window has started
  SArray*               stateKeys;  // SArray<SStateKeys>
  SArray*               pendingKeys; // SArray<SStateKeys>  shadow including deferred partial-NULL rows
  bool*                 pendingColTouched; // per-column flag: non-NULL seen in a pending partial-NULL row
  bool                  hasPendingPartialNull; // any deferred partial-NULL row exists
  int32_t               tsSlotId;  // primary timestamp column slot id
  STimeWindowAggSupp    twAggSup;
  bool                  indefRowsMode;
  SIndefRowsRuntime     indefRows;
  struct SOperatorInfo* pOperator;
  bool                  cleanGroupResInfo;
  STrueForInfo          trueForInfo;
  STrueForInfo          startTrueForInfo;
  STrueForInfo          endTrueForInfo;
  SStateWinPendingRows  pendingRows;
  SStateWinTrueForMachine trueForMachine;
  SStateWinKeyRegistry trueForKeys;
  SColumnInfoData**      trueForColumns;
  SArray*               trueForSettled;
  SArray*               trueForStateColumns;
  uint64_t              trueForGroupId;
  bool                  trueForHasGroup;
  bool                  trueForHasPrevSegment;
  uint64_t              trueForPrevSegmentEndPos;
  TSKEY                 trueForPrevSegmentTs;
  uint64_t              trueForCommittedEndPos;
  uint64_t              trueForCommittedStartPos;
  TSKEY                 trueForCommittedStartTs;
  TSKEY                 trueForCommittedLastTs;
  bool                  trueForHasCommittedPrefix;
  EStateWinExtendOption extendOption;
} SStateWindowOperatorInfo;


typedef struct SEventWindowOperatorInfo {
  SOptrBasicInfo     binfo;
  SAggSupporter      aggSup;
  SExprSupp          scalarSup;
  SWindowRowsSup     winSup;
  int32_t            tsSlotId;  // primary timestamp column slot id
  STimeWindowAggSupp twAggSup;
  uint64_t           groupId;  // current group id, used to identify the data block from different groups
  SFilterInfo*       pStartCondInfo;
  SFilterInfo*       pEndCondInfo;
  bool               inWindow;
  SResultRow*        pRow;
  SSDataBlock*       pPreDataBlock;
  bool               indefRowsMode;
  SIndefRowsRuntime  indefRows;
  struct SOperatorInfo*     pOperator;
  STrueForInfo              trueForInfo;
  STrueForInfo  startTrueForInfo;
  int32_t       startCondCount;     // consecutive start-condition row count (across blocks)
  int64_t       startCondFirstTs;   // ts of first row in current start-condition streak (INT64_MIN if none)
  STrueForInfo  endTrueForInfo;
  int32_t       endCondCount;       // consecutive end-condition row count (across blocks)
  int64_t       endCondFirstTs;     // ts of first row in current end-condition streak (INT64_MIN if none)
} SEventWindowOperatorInfo;

#define OPTR_IS_OPENED(_optr)  (((_optr)->status & OP_OPENED) == OP_OPENED)
#define OPTR_SET_OPENED(_optr) ((_optr)->status |= OP_OPENED)
#define OPTR_CLR_OPENED(_optr) ((_optr)->status &= ~OP_OPENED)

SSchemaWrapper* extractQueriedColumnSchema(SScanPhysiNode* pScanNode);

int32_t initQueriedTableSchemaInfo(SReadHandle* pHandle, SScanPhysiNode* pScanNode, const char* dbName,
                                   SExecTaskInfo* pTaskInfo);
void    cleanupQueriedTableScanInfo(void* p);

void initBasicInfo(SOptrBasicInfo* pInfo, SSDataBlock* pBlock);
void cleanupBasicInfo(SOptrBasicInfo* pInfo);

int32_t initExprSupp(SExprSupp* pSup, SExprInfo* pExprInfo, int32_t numOfExpr, SFunctionStateStore* pStore);
void checkIndefRowsFuncs(SExprSupp* pSup);
int32_t initIndefRowsRuntime(SIndefRowsRuntime* pRuntime, SqlFunctionCtx* pCtx, int32_t numOfExprs, int32_t blockCapacity,
                             SNodeList* pProjs, SFunctionStateStore* pFuncStore);
void    resetIndefRowsRuntime(SIndefRowsRuntime* pRuntime, struct SOperatorInfo* pOperator);
void    cleanupIndefRowsRuntime(SIndefRowsRuntime* pRuntime, struct SOperatorInfo* pOperator);
SIndefRowsWindowState* findIndefRowsWindowState(const SIndefRowsRuntime* pRuntime, uint64_t groupId, TSKEY winSKey);
int32_t applyIndefRowsFuncOnWindowState(struct SOperatorInfo* pOperator, SIndefRowsRuntime* pRuntime,
                                        SIndefRowsWindowState** ppState, SSDataBlock* pResultTemplate,
                                        uint64_t groupId, const STimeWindow* pWin, SSDataBlock* pInputBlock,
                                        int32_t startRow, int32_t numRows, int32_t inputTsOrder,
                                        int32_t resultRowSize);
int32_t closeIndefRowsWindowState(struct SOperatorInfo* pOperator, SIndefRowsRuntime* pRuntime,
                                  SIndefRowsWindowState* pState);
int32_t closeAllIndefRowsWindowStates(struct SOperatorInfo* pOperator, SIndefRowsRuntime* pRuntime);
void    dropIndefRowsWindowState(struct SOperatorInfo* pOperator, SIndefRowsRuntime* pRuntime,
                                 SIndefRowsWindowState* pState);
void    dropAllIndefRowsWindowStates(struct SOperatorInfo* pOperator, SIndefRowsRuntime* pRuntime);
SSDataBlock* getNextIndefRowsResultBlock(SIndefRowsRuntime* pRuntime, struct SOperatorInfo* pOperator);
void    cleanupExprSupp(SExprSupp* pSup);
void    cleanupExprSuppWithoutFilter(SExprSupp* pSupp);

void     cleanupResultInfoInHashMap(SExecTaskInfo* pTaskInfo, SExprSupp* pSup, SDiskbasedBuf* pBuf,
                                    SGroupResInfo* pGroupResInfo, SSHashObj* pHashmap, int32_t resultRowSize);
void     cleanupResultInfo(SExecTaskInfo* pTaskInfo, SExprSupp* pSup, SGroupResInfo* pGroupResInfo,
                           SAggSupporter *pAggSup, bool cleanHashmap);
void     cleanupResultInfoWithoutHash(SExecTaskInfo* pTaskInfo, SExprSupp* pSup, SDiskbasedBuf* pBuf,
                                      SGroupResInfo* pGroupResInfo);

int32_t initAggSup(SExprSupp* pSup, SAggSupporter* pAggSup, SExprInfo* pExprInfo, int32_t numOfCols, size_t keyBufSize,
                   const char* pkey, void* pState, SFunctionStateStore* pStore);
/*
 * Same as initAggSup, with a floor on the paged result buffer's in-memory budget. The aggregate
 * holds its group table resident; when that table is larger than the default budget the buffer
 * evicts pages to disk and every group lookup becomes a page fault plus I/O. A caller that knows
 * the table can be large (the partial aggregate, bounded by its flush limit) raises the budget
 * so the states stay resident. The value is a ceiling, not a reservation.
 */
int32_t initAggSupWithMemBudget(SExprSupp* pSup, SAggSupporter* pAggSup, SExprInfo* pExprInfo, int32_t numOfCols,
                                size_t keyBufSize, const char* pkey, void* pState, SFunctionStateStore* pStore,
                                int64_t minInMemBufSize);
void    cleanupAggSup(SAggSupporter* pAggSup);

void initResultSizeInfo(SResultInfo* pResultInfo, int32_t numOfRows);

void doBuildResultDatablock(struct SOperatorInfo* pOperator, SOptrBasicInfo* pbInfo, SGroupResInfo* pGroupResInfo,
                            SDiskbasedBuf* pBuf);

/**
 * @brief copydata from hash table, instead of copying from SGroupResInfo's pRow
 */
void doCopyToSDataBlockByHash(SExecTaskInfo* pTaskInfo, SSDataBlock* pBlock, SExprSupp* pSup, SDiskbasedBuf* pBuf,
                              SGroupResInfo* pGroupResInfo, SSHashObj* pHashmap, int32_t threshold, bool ignoreGroup,
                              int32_t resultRowSize);
void doCopyToSDataBlock(SExecTaskInfo* pTaskInfo, SSDataBlock* pBlock, SExprSupp* pSup, SDiskbasedBuf* pBuf,
                        SGroupResInfo* pGroupResInfo, int32_t threshold, bool ignoreGroup, STrueForInfo *pTrueForInfo);

bool hasLimitOffsetInfo(SLimitInfo* pLimitInfo);
bool hasSlimitOffsetInfo(SLimitInfo* pLimitInfo);
void initLimitInfo(const SNode* pLimit, const SNode* pSLimit, SLimitInfo* pLimitInfo);
void resetLimitInfoForNextGroup(SLimitInfo* pLimitInfo);
bool applyLimitOffset(SLimitInfo* pLimitInfo, SSDataBlock* pBlock, SExecTaskInfo* pTaskInfo);

int32_t applyAggFunctionOnPartialTuples(SExecTaskInfo* taskInfo, SqlFunctionCtx* pCtx, SColumnInfoData* pTimeWindowData,
                                        int32_t offset, int32_t forwardStep, int32_t numOfTotal, int32_t numOfOutput);

int32_t setFunctionResultOutput(struct SOperatorInfo* pOperator, SOptrBasicInfo* pInfo, SAggSupporter* pSup, int32_t stage,
                             int32_t numOfExprs);
int32_t      setRowTsColumnOutputInfo(SqlFunctionCtx* pCtx, int32_t numOfCols, SArray** pResList);                             
int32_t extractDataBlockFromFetchRsp(SSDataBlock* pRes, char* pData, size_t dataLen, SArray* pColList,
                                     char** pNextStart, bool isVstbScan);
void    updateLoadRemoteInfo(SLoadRemoteDataInfo* pInfo, int64_t numOfRows, int32_t dataLen, int64_t startTs,
                             struct SOperatorInfo* pOperator);

STimeWindow getFirstQualifiedTimeWindow(int64_t ts, STimeWindow* pWindow, SInterval* pInterval, int32_t order);
int32_t     getBufferPgSize(int32_t rowSize, uint32_t* defaultPgsz, int64_t* defaultBufsz);

extern void doDestroyExchangeOperatorInfo(void* param);

int32_t doFilter(SSDataBlock* pBlock, SFilterInfo* pFilterInfo, SColMatchInfo* pColMatchInfo, SColumnInfoData** pRet);
int32_t doFilterWithCorrelation(SSDataBlock* pBlock, SFilterInfo* pFilterInfo,
                                SColMatchInfo* pColMatchInfo, SColumnInfoData** pRet,
                                const SCorrelationEvalContext* pCorrelation);
// Initializes caller-owned storage and returns pCorrelation as a borrowed alias.
// pCorrelation and pWait must be non-NULL and remain valid while the returned context is used.
const SCorrelationEvalContext* initTaskCorrelationEvalContext(SExecTaskInfo* pTaskInfo,
                                                              SCorrelationEvalContext* pCorrelation,
                                                              SCorrelationWaitHooks* pWait);
int32_t doFilterWithTaskCorrelation(SSDataBlock* pBlock, SFilterInfo* pFilterInfo,
                                    SColMatchInfo* pColMatchInfo, SColumnInfoData** pRet,
                                    SExecTaskInfo* pTaskInfo);
int32_t filterExecuteWithTaskCorrelation(SFilterInfo* pFilterInfo, SSDataBlock* pBlock,
                                         SColumnInfoData** ppResult, SColumnDataAgg* pStatis,
                                         int16_t numOfCols, int32_t* pResultStatus,
                                         SExecTaskInfo* pTaskInfo);
int32_t addTagPseudoColumnData(SReadHandle* pHandle, const SExprInfo* pExpr, int32_t numOfExpr, SSDataBlock* pBlock,
                               int32_t rows, SExecTaskInfo* pTask, const STableListInfo* pTableListInfo,
                               STableMetaCacheInfo* pCache);

int32_t appendOneRowToDataBlock(SSDataBlock* pBlock, STupleHandle* pTupleHandle);

// Append one tag value (looked up by cid from pTagData) into the resolved-tag array, replacing
// any existing entry with the same cid. Shared by the DynQueryCtrl path and the static virtual
// table scan path (ensureOwnedTagsResolved).
int32_t appendResolvedTagVal(SArray* pResolvedTags, col_id_t dstColId, const SSchema* pSchema,
                             const STag* pTagData);


// Create the per-scan ref-resolution cache pair (vgInfo: refDbName -> SDBVgInfo*;
// cfg: "refDbName.refTableName" -> an internal per-source cfg cache entry type
// maintained by sysscanoperator.c). Ownership of BOTH maps and their entries sits with the Init/Clear pair
// here: Init creates them, Clear releases them (vg entries freeVgInfo'd one by one,
// cfg entries via the registered freeFp). Idempotent: fields already initialized
// are left untouched; on allocation failure the failing pair stays NULL and the
// caller runs uncached. NOTE the failure is NOT memorized: the pair stays NULL and each
// subsequent call retries the allocation (and re-logs). Single-thread use only (HASH_NO_LOCK).
void sysTagsRefCachesInit(SHashObj** ppVgInfoCache, SHashObj** ppCfgCache);

// Destroy the cache pair from sysTagsRefCachesInit (vg entries freeVgInfo'd, cfg entries
// released via the registered freeFp) and reset both pointers to NULL.
void sysTagsRefCachesClear(SHashObj** ppVgInfoCache, SHashObj** ppCfgCache);
// Optional, bounded terminal-value cache. Outputs from resolveTagRefChain
// remain caller-owned even when this cache supplies the value.
void sysTagsRefValueCacheInit(SHashObj** ppCache);
void sysTagsRefValueCacheClear(SHashObj** ppCache);

// Context for resolving a tag-ref to its terminal value across vntb tag-ref chains.
// Each hop first tries a local meta read (short-lived LOCK reader, never held across RPC);
// if the table is not on this vnode, one synchronous TDMT_VND_TABLE_CFG RPC is issued.
// A vntb source tag that is itself a ref (no value in its STag) continues to the next hop
// via entry colRef.pTagRef (local) or cfgRsp.pTagRefs (remote).
typedef struct SRefChainCtx {
  void*           vnode;       // local vnode handle (the data vnode's readHandle.vnode).
                               // The local fast path needs BOTH vnode and pAPI non-NULL:
                               // resolveTagRefLocalHop falls back to a remote cfg hop when
                               // either is NULL -- e.g. the virtual-scan operator holds no
                               // vnode, so every hop takes the remote path there
  SStorageAPI*    pAPI;        // storage/meta reader API
  int32_t         accountId;
  int64_t         txnId;       // reader txn scope (pTaskInfo->txnId; 0 outside a txn)
  void*           clientRpc;   // pMsgCb->clientRpc; NULL -> remote hops unavailable
  // writable on purpose: the RPC layer may refresh the endpoints through it (mnode
  // switchover updates), callers must pass a writable SEpSet -- matches the non-const
  // SEpSet* parameter of the underlying vg-lookup helper
  SEpSet*         pMnodeEpSet; // mnode endpoints for vg lookup on remote hops
  uint64_t        reqId;
  SExecTaskInfo*  pTaskInfo;   // for msg callback and error propagation (may be NULL)
  // optional per-scan RPC result caches: repeated refs to the same source table then
  // cost at most one GET_DB_INFO + one TABLE_CFG RPC per scan (RPC-storm guard, same
  // caches the ins_tags operator keeps in SSysTableScanInfo). BEST-EFFORT: on init
  // failure, or past SYS_TAGS_REF_CFG_CACHE_MAX_NUM entries, fetches pass through
  // uncached; negative/source-gone outcomes are cached too, so they are NOT retried
  // within the same scan. Callers that resolve a bounded number of chains (e.g. once
  // per scan) may leave both NULL and simply run uncached.
  SHashObj*       pRefDbVgInfoCache;  // refDbName -> SDBVgInfo* (owned by the cache pair:
                                      // freed entry-by-entry inside sysTagsRefCachesClear,
                                      // not via a hash freeFp); NULL -> uncached
  SHashObj*       pRefTableCfgCache;  // "refDbName.refTableName" -> per-source table-cfg cache
                                      // entry (opaque here: the entry type is file-local to
                                      // sysscanoperator.c); NULL -> uncached
  SHashObj*       pQueryTagValueCache; // optional terminal values; caller-owned, cleared between scans
} SRefChainCtx;

// Resolve refDb.refTable.refCol to its terminal tag value following vntb tag-ref chains.
// No destination-type parameter on purpose (see the definition comment): the DDL
// type-match gate keeps source/destination types identical and the value width always
// comes from the per-hop source schema.
// Out: on *pResolved=true, *ppData is a malloc'd buffer owned by the caller (free it)
// with *pLen set to the value width. EXCEPTION: a resolved var-typed tag with an empty
// payload ('' stored, nData == 0) yields *ppData == NULL with *pLen == 0 while
// *pResolved stays true -- callers must not dereference *ppData without a NULL check
// (downstream tTagValToData renders it as an empty string). A broken chain (dropped source table/db) resolves
// to *pResolved=false with SUCCESS and *ppData NULL / *pLen 0 -- the tag reads as
// NULL, the query must not fail. NOTE two further silent-NULL paths with the same
// NULL/0 outputs: (a) a hop neither locally resolvable nor advanceable while remote
// hops are unavailable (ctx.clientRpc or ctx.pMnodeEpSet NULL, see the struct fields);
// (b) a remote cfg hop whose tag exists in the schema but carries neither a value nor
// an active ref. "Unresolved" therefore does NOT imply the source was dropped -- it
// covers dropped-source, remote-unavailable and value-less terminal alike.
// RPC/internal failures on hops that WERE attempted propagate as errors (a silently-NULL
// tag would hide the outage); on any hard error *ppData is likewise guaranteed NULL and
// *pLen 0 (no partial allocation -- ensureRefTagsResolved relies on this). Runtime
// cycles and chains deeper than
// TSDB_MAX_VTABLE_REF_DEPTH return hard errors (TSDB_CODE_VTABLE_CIRCULAR_REF /
// TSDB_CODE_VTABLE_REF_DEPTH_EXCEEDED).
// MUTATION / THREADING CONTRACT: pCtx is deliberately NON-const -- remote hops write cache
// entries into pCtx->pRefTableCfgCache / pCtx->pRefDbVgInfoCache / pCtx->pQueryTagValueCache
// (shared per-scan state). Do not place the ctx in read-only/shared memory; callers may
// pass NULL caches to run fully uncached.
// THREADING SCOPE: (1) all three caches are HASH_NO_LOCK (put may
// rehash), so these hashes -- and any ctx pointing at them -- must be driven by ONE
// thread at a time; sharing them across concurrently-resolving scans is a race. (2) The
// other fields are NOT thread-private: clientRpc/pTaskInfo are task-level shared objects,
// and pMnodeEpSet is a non-const pointer the RPC layer may rewrite (mnode switchover
// refresh) -- expect concurrent access to it when a plan/operator runs in parallel.
int32_t resolveTagRefChain(SRefChainCtx* pCtx, const char* refDb, const char* refTable,
                           const char* refCol, char** ppData, uint32_t* pLen, bool* pResolved);
// Query-local caches are owned by the context; release with clearQueryTagRefContext.
// pEpSet must outlive the context. Tag batches own their rebuilt pTagVal blobs.
int32_t initQueryTagRefContext(SRefChainCtx* pCtx, const SReadHandle* pHandle, SExecTaskInfo* pTask,
                              int32_t accountId, SEpSet* pEpSet);
void clearQueryTagRefContext(SRefChainCtx* pCtx);
// Missing children keep their batch slots with uid=0; filters must omit those rows.
int32_t resolveQueryVirtualTags(SRefChainCtx* pCtx, SArray* pTags, const SArray* pCols);
int32_t setResultRowInitCtx(SResultRow* pResult, SqlFunctionCtx* pCtx, int32_t numOfOutput,
                            int32_t* rowEntryInfoOffset);
void    clearResultRowInitFlag(SqlFunctionCtx* pCtx, int32_t numOfOutput);
void    resetReusableWindowRow(SExprSupp* sup, SResultRow* row);
void    cleanupResultRowFunctionState(SExprSupp* pSup, SResultRow* pRow);
int32_t cleanupResultRowByPosition(SExprSupp* pSup, SDiskbasedBuf* pBuf, SResultRowPosition* pPos);

SResultRow* doSetResultOutBufByKey(SDiskbasedBuf* pResultBuf, SResultRowInfo* pResultRowInfo, char* pData,
                                   int32_t bytes, bool masterscan, uint64_t groupId, SExecTaskInfo* pTaskInfo,
                                   bool isIntervalQuery, SAggSupporter* pSup, bool keepGroup);

int32_t projectApplyFunctions(SExprInfo* pExpr, SSDataBlock* pResult, SSDataBlock* pSrcBlock, SqlFunctionCtx* pCtx,
                              int32_t numOfOutput, SArray* pPseudoList, const void* pExtraParams,
                              SExecTaskInfo* pTaskInfo);
int32_t projectApplyFunctionsWithSelect(SExprInfo* pExpr, SSDataBlock* pResult, SSDataBlock* pSrcBlock,
                                        SqlFunctionCtx* pCtx, int32_t numOfOutput, SArray* pPseudoList,
                                        const void* pExtraParams, bool doSelectFunc, bool hasIndefRowsFunc,
                                        SExecTaskInfo* pTaskInfo, const SArray* pSkipExprIdx);

int32_t setInputDataBlock(SExprSupp* pExprSupp, SSDataBlock* pBlock, int32_t order, int32_t scanFlag,
                          bool createDummyCol);

int32_t createDataSinkParam(SDataSinkNode* pNode, void** pParam, SExecTaskInfo* pTask, SReadHandle* readHandle);

// Clone a resolved ordinary-query result. Success transfers ownership of runtime
// hashes/blocks to the snapshot; the source node retains borrowed access.
int32_t qCloneRemoteResult(SNode* pSrc, SNode** ppResult);

STimeWindow getActiveTimeWindow(SDiskbasedBuf* pBuf, SResultRowInfo* pResultRowInfo, int64_t ts, SInterval* pInterval,
                                int32_t order);
int32_t getNumOfRowsInTimeWindow(SDataBlockInfo* pDataBlockInfo, TSKEY* pPrimaryColumn, int32_t startPos, TSKEY ekey,
                                 __block_search_fn_t searchFn, STableQueryInfo* item, int32_t order);
int32_t binarySearchForKey(char* pValue, int num, TSKEY key, int order);
SResultRow* getNewResultRow(SDiskbasedBuf* pResultBuf, SAggSupporter* pSup, int32_t interBufSize);
bool isInTimeWindow(STimeWindow* pWin, TSKEY ts, int64_t gap);
bool functionNeedToExecute(SqlFunctionCtx* pCtx);
bool isOverdue(TSKEY ts, STimeWindowAggSupp* pSup);
bool isCloseWindow(STimeWindow* pWin, STimeWindowAggSupp* pSup);

void finalizeResultRows(SDiskbasedBuf* pBuf, SResultRowPosition* resultRowPosition, SExprSupp* pSup,
                        SSDataBlock* pBlock, SExecTaskInfo* pTaskInfo);
void finalizeResultRowDirect(SResultRow* pRow, SExprSupp* pSup, SSDataBlock* pBlock, SExecTaskInfo* pTaskInfo);

bool    groupbyTbname(SNodeList* pGroupList);
int32_t getForwardStepsInBlock(int32_t numOfRows, __block_search_fn_t searchFn, TSKEY ekey, int32_t pos, int32_t order,
                               int64_t* pData);
SExprInfo*   createExpr(SNodeList* pNodeList, int32_t* numOfExprs);

int32_t copyResultrowToDataBlock(SExprInfo* pExprInfo, int32_t numOfExprs, SResultRow* pRow, SqlFunctionCtx* pCtx,
                                 SSDataBlock* pBlock, const int32_t* rowEntryOffset, SExecTaskInfo* pTaskInfo);
void doUpdateNumOfRows(SqlFunctionCtx* pCtx, SResultRow* pRow, int32_t numOfExprs, const int32_t* rowEntryOffset);
bool resultRowGetGroupKeyResult(const SResultRow* pRow, int32_t index, const int32_t* rowEntryOffset,
                                const void** ppData, bool* pIsNull);
bool resultRowCopyGroupKeyResult(SResultRow* pDstRow, int32_t dstIndex, const SResultRow* pSrcRow, int32_t srcIndex,
                                 const int32_t* rowEntryOffset, int32_t interBufSize);

void    streamOpReleaseState(struct SOperatorInfo* pOperator);
void    streamOpReloadState(struct SOperatorInfo* pOperator);
void    clearGroupResInfo(SGroupResInfo* pGroupResInfo);
int32_t initBasicInfoEx(SOptrBasicInfo* pBasicInfo, SExprSupp* pSup, SExprInfo* pExprInfo, int32_t numOfCols,
                        SSDataBlock* pResultBlock, SFunctionStateStore* pStore);
int32_t getMaxTsWins(const SArray* pAllWins, SArray* pMaxWins);
void    initGroupResInfoFromArrayList(SGroupResInfo* pGroupResInfo, SArray* pArrayList);
void    getSessionHashKey(const SSessionKey* pKey, SSessionKey* pHashKey);
int32_t getAllSessionWindow(SSHashObj* pHashMap, SSHashObj* pStUpdated);
int32_t closeSessionWindow(SSHashObj* pHashMap, STimeWindowAggSupp* pTwSup, SSHashObj* pClosed);
int32_t copyUpdateResult(SSHashObj** ppWinUpdated, SArray* pUpdated, __compar_fn_t compar);
int32_t sessionKeyCompareAsc(const void* pKey1, const void* pKey2);
void    removeSessionDeleteResults(SSHashObj* pHashMap, SArray* pWins);
int32_t doOneWindowAggImpl(SColumnInfoData* pTimeWindowData, SResultWindowInfo* pCurWin, SResultRow** pResult,
                           int32_t startIndex, int32_t winRows, int32_t rows, int32_t numOutput,
                           struct SOperatorInfo* pOperator, int64_t winDelta);
void    setSessionWinOutputInfo(SSHashObj* pStUpdated, SResultWindowInfo* pWinInfo);
int32_t saveResult(SResultWindowInfo winInfo, SSHashObj* pStUpdated);
int32_t saveDeleteRes(SSHashObj* pStDelete, SSessionKey key);
void    doBuildDeleteDataBlock(struct SOperatorInfo* pOp, SSHashObj* pStDeleted, SSDataBlock* pBlock, void** Ite,
                               SGroupResInfo* pGroupResInfo);
void    doBuildSessionResult(struct SOperatorInfo* pOperator, void* pState, SGroupResInfo* pGroupResInfo,
                             SSDataBlock* pBlock, SArray* pSessionKeys);
void    resetWinRange(STimeWindow* winRange);
int64_t getDeleteMark(SWindowPhysiNode* pWinPhyNode, int64_t interval);
void    resetUnCloseSessionWinInfo(SSHashObj* winMap);
void    setStreamOperatorCompleted(struct SOperatorInfo* pOperator);
void    destroyFlusedPos(void* pRes);

int32_t encodeSSessionKey(void** buf, SSessionKey* key);
void*   decodeSSessionKey(void* buf, SSessionKey* key);
int32_t encodeSResultWindowInfo(void** buf, SResultWindowInfo* key, int32_t outLen);
void*   decodeSResultWindowInfo(void* buf, SResultWindowInfo* key, int32_t outLen);
int32_t encodeSTimeWindowAggSupp(void** buf, STimeWindowAggSupp* pTwAggSup);
void*   decodeSTimeWindowAggSupp(void* buf, STimeWindowAggSupp* pTwAggSup);

void    destroyOperatorParamValue(void* pValues);
int32_t mergeOperatorParams(SOperatorParam* pDst, SOperatorParam* pSrc);
int32_t buildTableScanOperatorParam(SOperatorParam** ppRes, SArray* pUidList, int32_t srcOpType, bool tableSeq);
int32_t buildTableScanOperatorParamEx(SOperatorParam** ppRes, SArray* pUidList, int32_t srcOpType, SOrgTbInfo *pMap, bool tableSeq, STimeWindow *window, bool isNewParam, ETableScanDynType type);
int32_t buildTableScanOperatorParamNotify(SOperatorParam** ppRes,
                                          int32_t srcOpType,
                                          uint64_t notifyGroupId,
                                          int8_t notifyPhase,
                                          uint64_t notifyScanGroupId,
                                          TSKEY notifyTs);
int32_t storeExchangeNotifyInfo(struct SOperatorInfo* pOperator);
int32_t getExchangeReaderSourceOpType(const struct SOperatorInfo* pOperator);
int32_t setTbNameColData(const SSDataBlock* pBlock, SColumnInfoData* pColInfoData, int32_t functionId,
                         const char* name);
void    freeExchangeGetBasicOperatorParam(void* pParam);
static inline bool isDetachedScanTimeRangeParam(const SOperatorParam* pParam) {
  if (pParam == NULL || pParam->reUse || pParam->value == NULL) {
    return false;
  }
  if (pParam->opType != QUERY_NODE_PHYSICAL_PLAN_TABLE_SCAN &&
      pParam->opType != QUERY_NODE_PHYSICAL_PLAN_TABLE_MERGE_SCAN) {
    return false;
  }
  return ((const STableScanOperatorParam*)pParam->value)->paramType == TIME_RANGE_SCAN_PARAM;
}

int32_t setOperatorParams(struct SOperatorInfo* pOperator,
                          SOperatorParam* pInput,
                          SOperatorParamType type);
void    freeResetOperatorParams(struct SOperatorInfo* pOperator, SOperatorParamType type, bool allFree);
void    detachOperatorRoutingParam(struct SOperatorInfo* pOperator);
int32_t getNextBlockFromDownstreamImpl(struct SOperatorInfo* pOperator, int32_t idx, bool clearParam,
                                       SSDataBlock** pResBlock);

int32_t saveDeleteInfo(SArray* pWins, SSessionKey key);
int32_t copyDeleteWindowInfo(SArray* pResWins, SSHashObj* pStDeleted);
int32_t copyDeleteSessionKey(SSHashObj* source, SSHashObj* dest);

bool inSlidingWindow(const SInterval* pInterval, const STimeWindow* pWin, const SDataBlockInfo* pBlockInfo);
bool inCalSlidingWindow(const SInterval* pInterval, const STimeWindow* pWin, TSKEY calStart, TSKEY calEnd);
bool compareVal(const char* v, const SStateKeys* pKey);
bool inWinRange(STimeWindow* range, STimeWindow* cur);

SIntervalBoundaries* prepareIntervalBoundaries(SIntervalBoundaries* bounds,
                                               const SInterval* interval,
                                               const STimeWindow* win,
                                               TSKEY first, TSKEY last,
                                               bool needNext);
SIntervalBoundaries* prepareHashBoundaries(SIntervalBoundaries* bounds,
                                           const SInterval* interval,
                                           const STimeWindow* win, TSKEY first,
                                           TSKEY last, bool needNext);
int32_t getNextQualifiedWindow(SInterval* pInterval, STimeWindow* pNext,
                               SDataBlockInfo* pDataBlockInfo,
                               TSKEY* primaryKeys, int32_t prevPosition,
                               int32_t order, SIntervalBoundaries* bounds);
int32_t extractQualifiedTupleByFilterResult(SSDataBlock* pBlock, const SColumnInfoData* p, int32_t status);
STrueForInfo* getTrueForInfo(struct SOperatorInfo* pOperator);

bool interpGroupNeedsPrev(int32_t fillType, bool hasLeadHole);
bool interpGroupNeedsNext(int32_t fillType, bool hasTrailHole);
bool interpTimestampInMainRange(const STimeWindow* pWin, int64_t ts);
bool interpLegacyGroupCanEmit(bool requireMainMembership, bool mainSeen);
bool interpLegacyApplyGroupMembership(bool requireMainMembership,
                                      bool mainSeen,
                                      SSDataBlock* pResult);
bool interpModeUsesPhasedProtocol(int8_t interpMode);
bool interpModeCanEarlyStop(int8_t interpMode);
bool interpTimestampFollows(int32_t order, int64_t previous, int64_t current);
// Accepts valid, nondecreasing MAIN/NEXT/PREV input. Invalid phases or a
// phase regression return TSDB_CODE_PLAN_INTERNAL_ERROR; no result is
// retryable.
int32_t interpValidatePhaseTransition(int8_t currentPhase, int8_t inputPhase);
// Returns a supported leaf, or a MERGE whose branches all resolve to
// EXCHANGE. NULL input and unsupported or ambiguous shapes return NULL.
struct SOperatorInfo* interpMainFirstResolveNotifyTarget(
    struct SOperatorInfo* pDownstream);
// pDownstream and ppParam must be non-NULL, and notifyPhase must be valid.
// The caller owns the returned pending parameter tree. A direct FEDERATED_SCAN
// is a successful no-op and leaves *ppParam NULL.
int32_t interpMainFirstBuildNotifyParam(
    struct SOperatorInfo* pDownstream, int32_t downstreamIdx,
    uint64_t notifyGroupId, int8_t notifyPhase,
    uint64_t notifyScanGroupId, TSKEY notifyTs,
    SOperatorParam** ppParam);
// pOperator and pBlock must be non-NULL. notifyTs identifies the phase
// boundary; pBlock supplies groupId/baseGId. Unsupported modes and operators
// without downstreams are successful no-ops.
int32_t interpMainFirstSetDownstreamNotifyParam(
    struct SOperatorInfo* pOperator, int8_t interpMode,
    int8_t notifyPhase, TSKEY notifyTs,
    const SSDataBlock* pBlock);
void interpPrepareNotifyParamForDispatch(SOperatorParam* pParam);

// Per-call value snapshot assembled from one group and current phase state.
// Callers initialize every field before evaluating it; it is never retained.
typedef struct SInterpMainFirstReadiness {
  int32_t fillType;
  bool    firstMainRowSet;
  bool    groupRowSet;
  bool    mainFinalized;
  bool    queued;
  bool    leadHoleSet;
  bool    trailHoleSet;
  bool    extPrevRowSet;
  bool    extNextRowSet;
  bool    prevPhaseClosed;
  bool    nextPhaseClosed;
} SInterpMainFirstReadiness;

typedef enum EInterpSideGroupAction {
  INTERP_SIDE_GROUP_DROP = 0,
  INTERP_SIDE_GROUP_CREATE,
  INTERP_SIDE_GROUP_PROCESS,
  INTERP_SIDE_GROUP_NOTIFY,
} EInterpSideGroupAction;

bool interpMainFirstGroupIsReady(const SInterpMainFirstReadiness* pReadiness);
bool interpMainFirstNextCompletedGroup(const SArray* pGroups,
                                       int32_t* pIndex,
                                       uint64_t* pGroupId);
bool interpMainFirstGroupWasEmitted(SHashObj* pEmittedGroups,
                                    uint64_t groupId);
bool interpMainFirstEmittedGroupNeedsNotify(SHashObj* pEmittedGroups,
                                            uint64_t groupId, int8_t phase);
EInterpSideGroupAction interpSideGroupAction(int8_t interpMode,
                                             bool groupExists,
                                             bool groupEmitted);
bool interpMainFirstEdgeCanProduce(int32_t fillType, bool linearReady,
                                   bool prevRowSet, bool nextRowSet);
int32_t interpMainFirstGetLeadHole(int64_t startTs, int64_t firstTs,
                                   const SInterval* pInterval,
                                   STimeWindow* pHole, int64_t* pNextTs,
                                   bool* pHasHole);

void    destroyTmqScanOperatorInfo(void* param);
void    resetBasicOperatorState(SOptrBasicInfo* pBasicInfo);

int32_t addNewResultRowBuf(SResultRow* pWindowRes, SDiskbasedBuf* pResultBuf, uint32_t size);

#if defined(BUILD_TEST)
/* Builds a legacy stream source in caller-owned storage; free its params. */
int32_t dynQueryTestBuildStreamExchangeParam(
    SExchangeOperatorBasicParam* pBasic, SDownstreamSourceNode* pSource);
int32_t interpTestKeepRows(SArray* pRows, const SSDataBlock* pBlock,
                           int32_t rowIndex);
int32_t interpTestCopyKeeperRow(SArray* pDst, const SArray* pSrc);
typedef struct SInterpMainFirstOutputTestCtx
    SInterpMainFirstOutputTestCtx;
int32_t interpTestCreateMainFirstOutput(
    SSDataBlock* const* ppBlocks, int32_t numBlocks,
    int32_t capacity, int32_t threshold,
    SInterpMainFirstOutputTestCtx** ppCtx);
int32_t interpTestNextMainFirstOutput(
    SInterpMainFirstOutputTestCtx* pCtx, SSDataBlock** ppBlock);
int32_t interpTestSetMainFirstOutputFilterFalse(
    SInterpMainFirstOutputTestCtx* pCtx);
void interpTestResetMainFirstOutput(
    SInterpMainFirstOutputTestCtx* pCtx);
int64_t interpTestMainFirstOutputStoreBytes(
    const SInterpMainFirstOutputTestCtx* pCtx);
void interpTestDestroyMainFirstOutput(
    SInterpMainFirstOutputTestCtx* pCtx);
int32_t extWinTestTakeReusableBlock(SList* pFreeBlocks, SList* pTargetBlocks, int32_t rows, SSDataBlock** ppBlock,
                                    SArray** ppIdx);
bool    extWinTestBlockNodeInvariantHolds(SList* pList, SListNode* pNode, SListNode* pExpectedPrev, SSDataBlock* pBlock,
                                          SArray* pIdx, int32_t appendRows, int32_t* pOverlapCol);
int32_t extWinTestOutputAliasLifecycle(SList* pOutputList, SList* pFreeBlocks, bool reset, bool* pAliasEstablished,
                                       bool* pAliasCleared);
int32_t extWinTestLastWinClosed(SList* pOutputBlocks, bool* pClosed);
int32_t scanTestSetScalarGroupColumnData(const STableListInfo* pTableListInfo, int32_t slotId, uint64_t uid,
                                         SColumnInfoData* pDst, int32_t rows, bool* pSet);
#endif

#ifdef __cplusplus
}
#endif

#endif  // TDENGINE_EXECUTORINT_H
