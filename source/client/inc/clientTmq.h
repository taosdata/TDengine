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

#ifndef TDENGINE_CLIENT_TMQ_H
#define TDENGINE_CLIENT_TMQ_H

#include "clientInt.h"
#include "clientLog.h"
#include "tarray.h"
#include "tdef.h"
#include "tqueue.h"
#include "tref.h"
#include "ttimer.h"

#ifdef __cplusplus
extern "C" {
#endif

// ============================================================
// log macros
// ============================================================
#define tqErrorC(...) do { if (cDebugFlag & DEBUG_ERROR || tqClientDebugFlag & DEBUG_ERROR) { taosPrintLog("TQ  ERROR ", DEBUG_ERROR, tqClientDebugFlag|cDebugFlag, __VA_ARGS__); }} while(0)
#define tqInfoC(...)  do { if (cDebugFlag & DEBUG_INFO  || tqClientDebugFlag & DEBUG_INFO)  { taosPrintLog("TQ  INFO  ", DEBUG_INFO,  tqClientDebugFlag|cDebugFlag, __VA_ARGS__); }} while(0)
#define tqDebugC(...) do { if (cDebugFlag & DEBUG_DEBUG || tqClientDebugFlag & DEBUG_DEBUG) { taosPrintLog("TQ  DEBUG ", DEBUG_DEBUG, tqClientDebugFlag|cDebugFlag, __VA_ARGS__); }} while(0)
#define tqTraceC(...) do { if (cDebugFlag & DEBUG_TRACE || tqClientDebugFlag & DEBUG_TRACE) { taosPrintLog("TQ  TRACE ", DEBUG_TRACE, tqClientDebugFlag|cDebugFlag, __VA_ARGS__); }} while(0)
#define tqWarnC(...)  do { if (cDebugFlag & DEBUG_WARN  || tqClientDebugFlag & DEBUG_WARN)  { taosPrintLog("TQ  WARN  ", DEBUG_WARN,  tqClientDebugFlag|cDebugFlag, __VA_ARGS__); }} while(0)

// ============================================================
// constants
// ============================================================
#define EMPTY_BLOCK_POLL_IDLE_DURATION 100
#define DEFAULT_AUTO_COMMIT_INTERVAL   5000
#define DEFAULT_HEARTBEAT_INTERVAL     3000
#define DEFAULT_ASKEP_INTERVAL         1000
#define DEFAULT_COMMIT_CNT             1
#define SUBSCRIBE_RETRY_MAX_COUNT      240
#define SUBSCRIBE_RETRY_INTERVAL       500

#define SET_ERROR_MSG_TMQ(MSG) \
  if (errstr != NULL && errstrLen > 0) (void)snprintf(errstr, errstrLen, "%s", MSG);

#define PROCESS_POLL_RSP(FUNC,DATA) \
  SDecoder decoder = {0}; \
  if (pRspWrapper->pollRsp.data == NULL || pRspWrapper->pollRsp.len < sizeof(SMqRspHead)) { \
    code = TSDB_CODE_TMQ_INVALID_MSG; \
    tqErrorC("invalid poll response length:%u", pRspWrapper->pollRsp.len); \
    goto END; \
  } \
  tDecoderInit(&decoder, POINTER_SHIFT(pRspWrapper->pollRsp.data, sizeof(SMqRspHead)), pRspWrapper->pollRsp.len - sizeof(SMqRspHead)); \
  if (FUNC(&decoder, DATA) < 0) { \
    tDecoderClear(&decoder); \
    code = terrno; \
    goto END;\
  }\
  tDecoderClear(&decoder);\
  (void)memcpy(DATA, pRspWrapper->pollRsp.data, sizeof(SMqRspHead));

#define DELETE_POLL_RSP(FUNC,DATA) \
  SMqPollRspWrapper* pRsp = &rspWrapper->pollRsp;\
  taosMemoryFreeClear(pRsp->pEpset);             \
  taosMemoryFreeClear(pRsp->data);               \
  FUNC(DATA);

// ============================================================
// opaque struct definitions (originally in clientTmq.c)
// ============================================================
typedef struct SCqClientCqState SCqClientCqState;
typedef struct SCqClientCommitOp SCqClientCommitOp;
typedef struct SCqFetchOutcome SCqFetchOutcome;
typedef struct SCqWindowExec SCqWindowExec;
struct SCqRspObj;

struct tmq_list_t {
  SArray container;
};

struct tmq_conf_t {
  char           clientId[TSDB_CLIENT_ID_LEN];
  char           groupId[TSDB_CGROUP_LEN];
  int8_t         autoCommit;
  int8_t         enableWalMarker;
  int8_t         resetOffset;
  int8_t         withTbName;
  int8_t         snapEnable;
  int8_t         replayEnable;
  int8_t         sourceExcluded;  // do not consume, bit
  int8_t         rawData;         // fetch raw data
  int32_t        maxPollWaitTime;
  int32_t        minPollRows;
  uint16_t       port;
  int32_t        autoCommitInterval;
  int32_t        sessionTimeoutMs;
  int32_t        heartBeatIntervalMs;
  int32_t        maxPollIntervalMs;
  char*          ip;
  char*          user;
  char*          pass;
  tmq_commit_cb* commitCb;
  void*          commitCbUserParam;
  int8_t         enableBatchMeta;
  char*          token;
  int64_t        startTs;  // msg.consume.start.ts: only consume records with primary ts >= this (ms), 0 = disabled
};

struct tmq_t {
  int64_t        refId;
  char           groupId[TSDB_CGROUP_LEN];
  char           clientId[TSDB_CLIENT_ID_LEN];
  char           user[TSDB_USER_LEN];
  char           fqdn[TSDB_FQDN_LEN];
  int8_t         withTbName;
  int8_t         useSnapshot;
  int8_t         autoCommit;
  int8_t         enableWalMarker;
  int32_t        autoCommitInterval;
  int32_t        sessionTimeoutMs;
  int32_t        heartBeatIntervalMs;
  int32_t        maxPollIntervalMs;
  int8_t         resetOffsetCfg;
  int8_t         replayEnable;
  int8_t         sourceExcluded;  // do not consume, bit
  int8_t         rawData;         // fetch raw data
  int32_t        maxPollWaitTime;
  int32_t        minPollRows;
  int64_t        consumerId;
  tmq_commit_cb* commitCb;
  void*          commitCbUserParam;
  int8_t         enableBatchMeta;
  int64_t        startTs;  // msg.consume.start.ts: only consume records with primary ts >= this (ms), 0 = disabled

  // status
  SRWLatch lock;
  TdThreadMutex cqOpLock;
  int8_t   cqOpLockReady;
  int8_t   cqClosing;
  int8_t   status;
  int8_t   creatorRefRemoved;
  int32_t  epoch;
  // poll info
  int64_t pollCnt;
  int64_t totalRows;
  int8_t  pollFlag;

  // timer
  int64_t     lastHbReportTimeMs;
  tmr_h       hbLiveTimer;
  tmr_h       epTimer;
  tmr_h       commitTimer;
  STscObj*    pTscObj;       // connection
  int8_t      connRefHeld;   // 1 if tmq holds a reference to pTscObj in clientConnRefPool
  SArray*     clientTopics;  // SArray<SMqClientTopic>
  SCqClientCqState* cqState;
  STaosQueue* mqueue;        // queue of rsp
  STaosQueue* delayedTask;  // delayed task queue for heartbeat and auto commit
  tsem2_t     rspSem;
#ifdef BUILD_TEST_SEAM
  int8_t  cqTimerTestMode;
  int8_t  cqTimerFailMask;
  int32_t cqEpTimerStartCount;
  int32_t cqEpTimerStopCount;
  int32_t cqCommitTimerStartCount;
  int32_t cqCommitTimerStopCount;
#endif

  // token
  int32_t tokenCode;
};

// ============================================================
// enums
// ============================================================
enum {
  TMQ_VG_STATUS__IDLE = 0,
  TMQ_VG_STATUS__WAIT,
};

enum {
  TMQ_CONSUMER_STATUS__INIT = 0,
  TMQ_CONSUMER_STATUS__READY,
  TMQ_CONSUMER_STATUS__CLOSED,
};

static FORCE_INLINE const char* tmqMsgTypeName(int8_t type) {
  if (type < TMQ_MSG_TYPE__POLL_DATA_RSP || type > TMQ_MSG_TYPE__POLL_RAW_DATA_RSP) {
    return "unknown";
  }
  return tmqMsgTypeStr[type];
}

int32_t tmqValidateRawDataBlock(const void* data, uint32_t dataLen);
int32_t tmqCqTrySubscribe(tmq_t* tmq, const tmq_list_t* topicList, bool* handled);
int32_t tmqCqUnsubscribe(tmq_t* tmq);
int32_t tmqCqCancelPending(tmq_t* tmq);
int32_t tmqCqAppendSubscription(tmq_t* tmq, tmq_list_t* topics);
int32_t tmqCqInitializeAll(tmq_t* tmq);
bool    tmqCqTopicReady(tmq_t* tmq, const char* topic);
bool    tmqCqIsEnabled(tmq_t* tmq);
bool    tmqCqHasOrdinaryActive(tmq_t* tmq);
int64_t tmqCqWallclockMs(void);
int64_t tmqCqMonoTimestampMs(void);
int64_t tmqCqRemainingBudgetMs(int64_t startMonoMs, int64_t timeoutMs, int64_t nowMonoMs);
int32_t tmqCqPollStep(tmq_t* tmq, int64_t remainingMs, bool* progressed, TAOS_RES** result);
bool    tmqCqIsTopic(tmq_t* tmq, const char* topic);
int32_t tmqCqSeek(tmq_t* tmq, const char* topic, int32_t vgId, int64_t offset);
int64_t tmqCqPosition(tmq_t* tmq, const char* topic, int32_t vgId);
int64_t tmqCqCommitted(tmq_t* tmq, const char* topic, int32_t vgId);
int32_t tmqCqGetAssignment(tmq_t* tmq, const char* topic, tmq_topic_assignment** assignment,
                           int32_t* numOfAssignment);
int32_t tmqCqCommitOffsetSync(tmq_t* tmq, const char* topic, int32_t vgId, int64_t offset);
void    tmqCqCommitOffsetAsync(tmq_t* tmq, const char* topic, int32_t vgId, int64_t offset,
                               tmq_commit_cb* cb, void* userParam);
void    tmqCqCommitResultAsync(tmq_t* tmq, const TAOS_RES* result, tmq_commit_cb* cb, void* userParam);
int32_t tmqCqCollectCommitRequests(tmq_t* tmq, SArray** requests);
int32_t tmqCqCollectCommitRequestsLocked(tmq_t* tmq, SArray** requests, bool lockHeld);
void    tmqCqCommitRequestAsync(tmq_t* tmq, const SCqCommitReq* request, tmq_commit_cb* cb,
                                void* userParam);
void    tmqCqCommitRequestAsyncLocked(tmq_t* tmq, const SCqCommitReq* request, tmq_commit_cb* cb,
                                      void* userParam, bool cqLockHeld);
int32_t tmqCommitAllSyncLocked(tmq_t* tmq);
int32_t tmqCqStartRuntime(tmq_t* tmq, const SArray* targetTopics);
void    tmqCqReconcileRuntime(tmq_t* tmq, const SArray* activeTopics);
void    tmqCqReconcileRuntimeToOrdinary(tmq_t* tmq);
void    tmqCqDestroy(tmq_t* tmq);

enum {
  TMQ_DELAYED_TASK__ASK_EP = 1,
  TMQ_DELAYED_TASK__COMMIT,
};

enum {
  TMQ_CQ_TIMER__EP = 0x1,
  TMQ_CQ_TIMER__COMMIT = 0x2,
};

// ============================================================
// types
// ============================================================
typedef struct {
  tmr_h               timer;
  int32_t             rsetId;
  TdThreadMutex       lock;
} SMqMgmt;

typedef int32_t (*TmqUnsubscribeFn)(tmq_t* tmq);

typedef struct {
  int32_t code;
  tsem2_t sem;
} SAskEpInfo;

typedef struct {
  STqOffsetVal committedOffset;
  STqOffsetVal endOffset;    // the last version in TAOS_RES + 1
  STqOffsetVal beginOffset;  // the first version in TAOS_RES
  int64_t      walVerBegin;
  int64_t      walVerEnd;
} SVgOffsetInfo;

typedef struct {
  int64_t       pollCnt;
  int64_t       numOfRows;
  SVgOffsetInfo offsetInfo;
  int32_t       vgId;
  int32_t       vgStatus;
  int32_t       vgSkipCnt;            // here used to mark the slow vgroups
  int64_t       emptyBlockReceiveTs;  // once empty block is received, idle for ignoreCnt then start to poll data
  int64_t       blockReceiveTs;       // once empty block is received, idle for ignoreCnt then start to poll data
  int64_t       blockSleepForReplay;  // once empty block is received, idle for ignoreCnt then start to poll data
  bool          seekUpdated;          // offset is updated by seek operator, therefore, not update by vnode rsp.
  SEpSet        epSet;
} SMqClientVg;

void tmqUpdateVgInfo(SMqClientVg* pVg, STqOffsetVal* reqOffset, STqOffsetVal* rspOffset, int64_t sver, int64_t ever,
                     int64_t consumerId, bool hasData, bool accepted);

static FORCE_INLINE int32_t tmqGetDataRspCreateTableNum(int8_t tmqRspType, const SMqDataRsp* pDataRsp) {
  // createTableNum shares storage with rawData.len and replay sleepTime in other
  // response types, so only the metadata response may expose it as a table count.
  if (pDataRsp == NULL || tmqRspType != TMQ_MSG_TYPE__POLL_DATA_META_RSP) {
    return 0;
  }
  return pDataRsp->createTableNum;
}

typedef struct {
  char           topicName[TSDB_TOPIC_FNAME_LEN];
  char           db[TSDB_DB_FNAME_LEN];
  SArray*        vgs;  // SArray<SMqClientVg>
  int8_t         noPrivilege;
} SMqClientTopic;

typedef struct {
  char    topic[TSDB_TOPIC_FNAME_LEN];
  int8_t  topicType;
  int64_t instanceId;
  int64_t ownerEpoch;
  int32_t precision;
  int64_t startOffset;
  int8_t  hasEnd;
  int64_t endOffset;
  int8_t  initState;
  int64_t initSeq;
  int64_t initRequestSeq;
  int64_t readOffset;
  int8_t  knownCommitted;
  int64_t committedOffset;
  int8_t  canCommit;
  int64_t commitOffset;
  int64_t commitAckSeq;
  int64_t lastCommitSeq;
  int64_t queryGeneration;
  int64_t reportSeq;
  int64_t reportRows;
  int32_t pollError;
  int8_t  hasActiveWindow;
  SCqWindow activeWindow;
  SCqWindowExec* windowExec;
  // A fetched batch waits here until the next block or the end of the window tells whether the
  // window is complete, so the delivered result can carry a committable position.
  struct SCqRspObj* heldResult;
  int64_t           heldWindowEnd;
  SCqDefinition* definition;
} SCqClientTopic;

enum {
  CQ_TOPIC_INIT__NONE = 0,
  CQ_TOPIC_INIT__WAIT,
  CQ_TOPIC_INIT__READY,
  CQ_TOPIC_INIT__COMPLETE,
};

typedef struct {
  int64_t requestSeq;
  int64_t opId;
  int64_t oldSetVersion;
  int64_t newSetVersion;
  int64_t expiresAtMs;
  int64_t lastPublishedOpId;
  int32_t stage;
  int8_t  confirmRequested;
  SArray* newTopics;
  SArray* resultTopics;
  SArray* installTopics;
} SCqClientSubscribeOp;

struct SCqClientCqState {
  int8_t  everUsed;
  int8_t  identityUsed;
  int8_t  capabilityKnown;
  uint64_t capabilities;
  int64_t activeSetVersion;
  int32_t pollCursor;
  SArray* topics;
  SCqClientSubscribeOp* pendingOp;
  SCqClientCommitOp* commitHead;
  SCqClientCommitOp* commitTail;
  int8_t              commitSending;
};

#ifdef BUILD_TEST_SEAM
typedef int32_t (*FtmqCqTestRpc)(tmq_t* tmq, tmsg_t msgType, const void* payload, int32_t len,
                                 void** response, int32_t* responseLen, bool* serverResponded,
                                 void* context);
typedef int32_t (*FtmqCqTestResolveTopic)(const char* topic, SCqClientTopic* output, void* context);
typedef int32_t (*FtmqCqTestOutcome)(tmq_t* tmq, const SCqClientTopic* topic, int64_t windowStart,
                                     int64_t windowEnd, int64_t queryGeneration,
                                     SCqFetchOutcome* outcome, void* context);
void                  tmqCqTestSetRpcHook(FtmqCqTestRpc hook, void* context);
void                  tmqCqTestClearRpcHook(void);
void                  tmqCqTestSetResolveHook(FtmqCqTestResolveTopic hook, void* context);
void                  tmqCqTestClearResolveHook(void);
void                  tmqCqTestSetOutcomeHook(FtmqCqTestOutcome hook, void* context);
void                  tmqCqTestClearOutcomeHook(void);
void                  tmqCqTestSetWallclockMs(int64_t wallclockMs);
void                  tmqCqTestSetMonoTimestampMs(int64_t monoMs);
void                  tmqCqTestClearClockOverrides(void);
int32_t               tmqCqTestCreatePending(tmq_t* tmq, const SCqClientTopic* topics, int32_t count);
int32_t               tmqCqTestDrive(tmq_t* tmq);
int32_t               tmqCqTestInstallActive(tmq_t* tmq);
int32_t               tmqCqTestInitialize(tmq_t* tmq);
int32_t               tmqCqTestApplyPosition(tmq_t* tmq, const SCqPositionRsp* response);
SCqClientSubscribeOp* tmqCqTestGetPending(tmq_t* tmq);
SCqClientTopic*       tmqCqTestFindTopic(tmq_t* tmq, const char* topic);
void                  tmqCqTestBuildHeartbeat(tmq_t* tmq, SMqHbReq* request);
#endif

typedef struct {
  int32_t         vgId;
  char            topicName[TSDB_TOPIC_FNAME_LEN];
  SMqClientTopic* topicHandle;
  uint64_t        reqId;
  SEpSet*         pEpset;
  void*           data;
  uint32_t        len;
  union {
    struct{
      SMqRspHead   head;
      STqOffsetVal rspOffset;
    };
    SMqDataRsp      dataRsp;
    SMqMetaRsp      metaRsp;
    SMqBatchMetaRsp batchMetaRsp;
  };
} SMqPollRspWrapper;

typedef struct {
  int32_t code;
  int8_t  tmqRspType;
  int32_t epoch;
  union{
    SMqPollRspWrapper pollRsp;
    SMqAskEpRsp       epRsp;
  };
} SMqRspWrapper;

typedef struct {
  tsem2_t rspSem;
  int32_t rspErr;
} SMqSubscribeCbParam;

typedef struct {
  int64_t refId;
  bool    sync;
  void*   pParam;
} SMqAskEpCbParam;

typedef struct {
  int64_t  refId;
  char     topicName[TSDB_TOPIC_FNAME_LEN];
  int32_t  vgId;
  uint64_t requestId;  // request id for debug purpose
} SMqPollCbParam;

typedef struct {
  tsem2_t       rsp;
  int32_t       numOfRsp;
  SArray*       pList;
  TdThreadMutex mutex;
  int64_t       consumerId;
  char*         pTopicName;
  int32_t       code;
} SMqVgCommon;

typedef struct {
  tsem2_t sem;
  int32_t code;
} SMqSeekParam;

typedef struct {
  tsem2_t     sem;
  int32_t     code;
  SMqVgOffset vgOffset;
} SMqCommittedParam;

typedef struct {
  int32_t      vgId;
  int32_t      epoch;
  int32_t      totalReq;
  SMqVgCommon* pCommon;
} SMqVgWalInfoParam;

typedef struct {
  int64_t        refId;
  int32_t        epoch;
  int32_t        waitingRspNum;
  int32_t        code;
  tmq_commit_cb* callbackFn;
  void*          userParam;
} SMqCommitCbParamSet;

typedef struct {
  SMqCommitCbParamSet* params;
  char                 topicName[TSDB_TOPIC_FNAME_LEN];
  int32_t              vgId;
  int64_t              consumerId;
} SMqCommitCbParam;

typedef struct {
  tsem2_t sem;
  int32_t code;
} SSyncCommitInfo;

typedef struct {
  STqOffsetVal currentOffset;
  STqOffsetVal commitOffset;
  STqOffsetVal seekOffset;
  int64_t      numOfRows;
  int32_t      vgStatus;
  int64_t      walVerBegin;
  int64_t      walVerEnd;
} SVgroupSaveInfo;

// ============================================================
// global variables (defined in clientTmq.c)
// ============================================================
extern TdThreadOnce   tmqInit;
extern volatile int32_t tmqInitRes;
extern SMqMgmt        tmqMgmt;

// ============================================================
// lock helpers
// ============================================================
static inline void tmqRlock(tmq_t* tmq){
  tqTraceC("tmqRlock: %p %" PRIx64 ", tmq lock: %p", tmq, tmq->consumerId, &tmq->lock);
  taosRLockLatch(&tmq->lock);
}

static inline void tmqRUnlock(tmq_t* tmq){
  tqTraceC("tmqRUnlock: %p %" PRIx64 ", tmq lock: %p", tmq, tmq->consumerId, &tmq->lock);
  taosRUnLockLatch(&tmq->lock);
}

static inline void tmqWlock(tmq_t* tmq){
  tqTraceC("tmqWlock: %p %" PRIx64 ", tmq lock: %p", tmq, tmq->consumerId, &tmq->lock);
  taosWLockLatch(&tmq->lock);
}

static inline void tmqWUnlock(tmq_t* tmq){
  tqTraceC("tmqWUnlock: %p %" PRIx64 ", tmq lock: %p", tmq, tmq->consumerId, &tmq->lock);
  taosWUnLockLatch(&tmq->lock);
}

// ============================================================
// helper to build topic full name (replaces repeated snprintf pattern)
// ============================================================
static inline void buildTopicFullName(tmq_t* tmq, const char* pTopicName, char* tname) {
  (void)snprintf(tname, TSDB_TOPIC_FNAME_LEN, "%d.%s", tmq->pTscObj->acctId, pTopicName);
}

// ============================================================
// shared internal functions (implemented in clientTmq.c)
// ============================================================
int32_t         getTopicByName(tmq_t* tmq, const char* pTopicName, SMqClientTopic** topic);
int32_t         getClientVg(tmq_t* tmq, char* pTopicName, int32_t vgId, SMqClientVg** pVg);
void            getVgInfo(tmq_t* tmq, char* topicName, int32_t vgId, SMqClientVg** pVg);
SMqClientTopic* getTopicInfo(tmq_t* tmq, char* topicName);
void            freeClientVg(void* param);
void            freeClientTopic(void* param);
void            tmqFreeRspWrapper(SMqRspWrapper* rspWrapper);
void            tmqFreeImpl(void* handle);
void            tmqFreeCreateFailure(tmq_t* pTmq, int32_t rsetId);
void            tmqClearUnhandleMsg(tmq_t* tmq);
void            tmqMgmtInit(void);
int32_t         tmqConsumerCloseImpl(tmq_t* tmq, SMqMgmt* pMgmt,
                                     TmqUnsubscribeFn unsubscribeFn);
bool            tmqTryClaimSupplementalHb(tmq_t* tmq, int64_t now);
int32_t         checkWalRange(SVgOffsetInfo* offset, int64_t value);
bool            isInSnapshotMode(int8_t type, bool useSnapshot);

// commit functions (implemented in clientTmqCommit.c)
int32_t         tmqCommitDone(SMqCommitCbParamSet* pParamSet);
int32_t         commitRspCountDown(SMqCommitCbParamSet* pParamSet, int64_t consumerId, const char* pTopic, int32_t vgId);
int32_t         doSendCommitMsg(tmq_t* tmq, int32_t vgId, SEpSet* epSet, STqOffsetVal* offset, const char* pTopicName,
                                SMqCommitCbParamSet* pParamSet);
int32_t         prepareCommitCbParamSet(tmq_t* tmq, tmq_commit_cb* pCommitFp, void* userParam, int32_t rspNum,
                                        SMqCommitCbParamSet** ppParamSet);
int32_t         innerCommit(tmq_t* tmq, char* pTopicName, STqOffsetVal* offsetVal, SMqClientVg* pVg, SMqCommitCbParamSet* pParamSet);
int32_t         asyncCommitOffset(tmq_t* tmq, char* pTopicName, int32_t vgId, STqOffsetVal* offsetVal,
                                  tmq_commit_cb* pCommitFp, void* userParam);
void            asyncCommitFromResult(tmq_t* tmq, const TAOS_RES* pRes, tmq_commit_cb* pCommitFp, void* userParam);
void            asyncCommitAllOffsets(tmq_t* tmq, tmq_commit_cb* pCommitFp, void* userParam);
void            asyncSendWalMarkMsgToMnode(tmq_t* tmq, int32_t vgId, int64_t keepVersion);
void            commitCallBackFn(tmq_t* tmq, int32_t code, void* param);

#ifdef BUILD_TEST_SEAM
typedef struct SMqCommitRequest SMqCommitRequest;
typedef int32_t (*TmqCommitTestSendFn)(tmq_t* tmq, SMqCommitRequest* request);
void tmqSetCommitTestSendFn(TmqCommitTestSendFn sendFp);
void tmqCommitTestComplete(SMqCommitRequest* request, int32_t code);
#endif

// offset functions (implemented in clientTmqOffset.c)
int32_t         getCommittedFromServer(tmq_t* tmq, char* tname, int32_t vgId, SEpSet* epSet, int64_t* committed);
void            destroyCommonInfo(SMqVgCommon* pCommon);

// poll functions (shared)
void            tmqBuildConsumeReqImpl(SMqPollReq* pReq, tmq_t* tmq, SMqClientTopic* pTopic, SMqClientVg* pVg);

// askEp functions (shared)
int32_t         askEp(tmq_t* pTmq, void* param, bool sync, bool updateEpSet);
int32_t         syncAskEp(tmq_t* pTmq);

// timer callbacks
void            tmqAssignAskEpTask(void* param, void* tmrId);
void            tmqReplayTask(void* param, void* tmrId);
void            tmqAssignDelayedCommitTask(void* param, void* tmrId);
void            tmqSendHbReq(void* param, void* tmrId);

#ifdef __cplusplus
}
#endif

#endif  // TDENGINE_CLIENT_TMQ_H
