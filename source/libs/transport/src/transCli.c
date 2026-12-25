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

// clang-format off
#include "taoserror.h"
#include "transComm.h"
#include "tutil.h"
#include "tversion.h"
#include "tmisce.h"
#include "transLog.h"
#include "transTLS.h"
#include "transSasl.h"
// clang-format on

// ==== qid state lifecycle diagnostics (defect 7169223624) ====
// Track requests that are queued for a qid so that a qid release or a connection teardown can
// report a race with unprocessed requests, and remember released qids to catch late sends.
// Bookkeeping only, no behavior change. Enabled by TD_DIAG_QID_STATE=1.
static SHashObj*     gDiagQidPending = NULL;
static SHashObj*     gDiagQidTomb = NULL;
static TdThreadMutex gDiagQidMtx;
static TdThreadOnce  gDiagQidMtxOnce = PTHREAD_ONCE_INIT;
static int32_t       gDiagQidEnabled = -1;

static void diagQidMutexInit(void) { (void)taosThreadMutexInit(&gDiagQidMtx, NULL); }

static void diagQidLock(void) {
  (void)taosThreadOnce(&gDiagQidMtxOnce, diagQidMutexInit);
  (void)taosThreadMutexLock(&gDiagQidMtx);
}

static void diagQidUnlock(void) { (void)taosThreadMutexUnlock(&gDiagQidMtx); }

static bool diagQidOn(void) {
  if (gDiagQidEnabled < 0) {
    char buf[16] = {0};
    gDiagQidEnabled = (taosGetEnv("TD_DIAG_QID_STATE", buf, sizeof(buf)) > 0 && atoi(buf) != 0) ? 1 : 0;
  }
  return gDiagQidEnabled == 1;
}

static int32_t gDiagQidRefEnabled = -1;
static bool diagQidRefOn(void) {
  if (gDiagQidRefEnabled < 0) {
    char buf[16] = {0};
    gDiagQidRefEnabled = (taosGetEnv("TD_DIAG_QID_REF", buf, sizeof(buf)) > 0 && atoi(buf) != 0) ? 1 : 0;
  }
  return gDiagQidRefEnabled == 1;
}

static SHashObj* gDiagEvTab = NULL;

static void diagQidInit(void) {
  if (gDiagQidPending == NULL) {
    gDiagQidPending = taosHashInit(1024, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT), false, HASH_NO_LOCK);
  }
  if (gDiagQidTomb == NULL) {
    gDiagQidTomb = taosHashInit(1024, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT), false, HASH_NO_LOCK);
  }
  if (gDiagEvTab == NULL) {
    gDiagEvTab = taosHashInit(4096, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT), false, HASH_NO_LOCK);
  }
}

static void diagQidPendingAdd(int64_t qid) {
  if (!diagQidOn() || qid == 0) return;
  int32_t code = 0;
  diagQidLock();
  diagQidInit();
  if (gDiagQidPending != NULL) {
    int32_t* pc = taosHashGet(gDiagQidPending, &qid, sizeof(qid));
    int32_t  c = pc ? (*pc + 1) : 1;
    code = taosHashPut(gDiagQidPending, &qid, sizeof(qid), &c, sizeof(c));
  }
  diagQidUnlock();
  if (code != 0) {
    tWarn("diag failed to track pending sid:%" PRId64 " since %s", qid, tstrerror(code));
  }
}

static void diagQidPendingDel(int64_t qid) {
  if (!diagQidOn() || qid == 0) return;
  int32_t code = 0;
  diagQidLock();
  if (gDiagQidPending != NULL) {
    int32_t* pc = taosHashGet(gDiagQidPending, &qid, sizeof(qid));
    if (pc != NULL) {
      if (*pc > 1) {
        int32_t c = *pc - 1;
        code = taosHashPut(gDiagQidPending, &qid, sizeof(qid), &c, sizeof(c));
      } else {
        code = taosHashRemove(gDiagQidPending, &qid, sizeof(qid));
      }
    }
  }
  diagQidUnlock();
  if (code != 0) {
    tWarn("diag failed to untrack pending sid:%" PRId64 " since %s", qid, tstrerror(code));
  }
}

static int32_t diagQidPendingCount(int64_t qid) {
  int32_t c = 0;
  if (!diagQidOn() || qid == 0) return 0;
  diagQidLock();
  if (gDiagQidPending != NULL) {
    int32_t* pc = taosHashGet(gDiagQidPending, &qid, sizeof(qid));
    if (pc != NULL) c = *pc;
  }
  diagQidUnlock();
  return c;
}

static void diagQidTombAdd(int64_t qid) {
  if (!diagQidOn() || qid == 0) return;
  int32_t code = 0;
  diagQidLock();
  diagQidInit();
  if (gDiagQidTomb != NULL) {
    int64_t ts = taosGetTimestampMs();
    code = taosHashPut(gDiagQidTomb, &qid, sizeof(qid), &ts, sizeof(ts));
  }
  diagQidUnlock();
  if (code != 0) {
    tWarn("diag failed to tombstone sid:%" PRId64 " since %s", qid, tstrerror(code));
  }
}

static bool diagQidTombHas(int64_t qid) {
  bool has = false;
  if (!diagQidOn() || qid == 0) return false;
  diagQidLock();
  if (gDiagQidTomb != NULL) {
    has = (taosHashGet(gDiagQidTomb, &qid, sizeof(qid)) != NULL);
  }
  diagQidUnlock();
  return has;
}

// The reference owns pRsp after successful registration. A response that races with a
// timeout can acquire the waiter only while it is registered.
static int32_t transCreateSyncMsg(STransMsg* pRsp, int64_t* refId) {
  STransSyncMsg* sync = taosMemoryCalloc(1, sizeof(*sync));
  if (sync == NULL) return terrno;
  sync->pSem = taosMemoryCalloc(1, sizeof(*sync->pSem));
  int32_t code = sync->pSem == NULL ? terrno : tsem2_init(sync->pSem, 0, 0);
  if (code == 0) {
    taosInitRWLatch(&sync->latch);
    sync->pRsp = pRsp;
    *refId = taosAddRef(transGetSyncMsgMgt(), sync);
    if (*refId > 0) return TSDB_CODE_SUCCESS;
    code = (int32_t)*refId;
    int32_t destroyCode = tsem2_destroy(sync->pSem);
    if (destroyCode) tError("failed to destroy sync request semaphore: %s", tstrerror(destroyCode));
  }
  taosMemoryFree(sync->pSem);
  taosMemoryFree(sync);
  return code;
}

#ifndef TD_ASTRA_RPC
typedef struct {
  int32_t numOfConn;
  queue   msgQ;
} SMsgList;

typedef struct SConnList {
  queue   conns;
  int32_t size;
  int32_t totalSize;
} SConnList;

typedef struct SCliConn {
  int32_t      ref;
  uv_connect_t connReq;
  uv_stream_t* stream;

  uv_timer_t* timer;  // read timer, forbidden

  void* hostThrd;

  SConnBuffer readBuf;
  STransQueue reqsToSend;
  STransQueue reqsSentOut;

  queue      q;
  SConnList* list;

  STransCtx  ctx;
  bool       broken;  // link broken or not
  ConnStatus status;  //

  SDelayTask* task;

  HeapNode node;  // for heap
  int8_t   inHeap;
  int32_t  reqRefCnt;

  char* dstAddr;
  char  src[IP_RESERVE_CAP];
  char  dst[IP_RESERVE_CAP];

  char*   ipStr;
  int32_t port;

  int64_t seq;

  int8_t registered;
  int8_t connnected;

  SHashObj* pQTable;
  int8_t    userInited;
  void*     pInitUserReq;

  void*   heap;  // point to req conn heap
  int32_t heapMissHit;
  int64_t lastAddHeapTime;
  int8_t  forceDelFromHeap;

  uv_buf_t* buf;
  int32_t   bufSize;
  int32_t   readerStart;

  queue wq;  // uv_write_t queue

  queue  batchSendq;
  int8_t inThreadSendq;

  STransTLS* pTls;
  int8_t     enableSSL;  // enable SSL or not
  int8_t     sslConnected;

  SSaslConn* saslConn;
} SCliConn;

typedef struct {
  SCliConn* conn;
  void*     arg;
} SReqState;

typedef struct {
  int64_t seq;
  int32_t msgType;
} SFiterArg;
typedef struct SCliReq {
  SReqCtx*      ctx;
  queue         q;
  queue         sendQ;
  STransMsgType type;
  uint64_t      st;
  int64_t       seq;
  int32_t       sent;  //(0: no send, 1: alread sent)
  int8_t        inSendQ;
  STransMsg     msg;
  int8_t        inRetry;
  int8_t        diagProcessed;

} SCliReq;

// Per-rid reference-operation journal: keeps the recent events of every qid rid in memory and
// dumps them only when that rid fails a state check. No hot-path logging.
#define DIAG_EV_MAX 16
typedef struct {
  int32_t op[DIAG_EV_MAX];
  int64_t ts[DIAG_EV_MAX];
  int32_t n;
} SDiagEv;

static void diagEvPut(int64_t rid, int32_t op) {
  if (!diagQidOn() || rid == 0) return;
  diagQidLock();
  diagQidInit();
  if (gDiagEvTab != NULL) {
    SDiagEv* p = taosHashGet(gDiagEvTab, &rid, sizeof(rid));
    if (p == NULL) {
      SDiagEv ev = {0};
      if (taosHashPut(gDiagEvTab, &rid, sizeof(rid), &ev, sizeof(ev)) == 0) {
        p = taosHashGet(gDiagEvTab, &rid, sizeof(rid));
      }
    }
    if (p != NULL) {
      int32_t i = p->n % DIAG_EV_MAX;
      p->op[i] = op;
      p->ts[i] = taosGetTimestampUs();
      p->n++;
    }
  }
  diagQidUnlock();
}

void transDiagRefEvent(int32_t refMgt, int64_t refId, int32_t op) {
  if (!diagQidOn()) return;
  if (refMgt != transGetRefMgt()) return;
  diagEvPut(refId, op);
}

static void diagDumpRid(int64_t rid) {
  SDiagEv ev = {0};
  bool have = false;
  diagQidLock();
  if (gDiagEvTab != NULL) {
    SDiagEv* p = taosHashGet(gDiagEvTab, &rid, sizeof(rid));
    if (p != NULL) {
      ev = *p;
      have = true;
    }
  }
  diagQidUnlock();
  if (!have || ev.n == 0) {
    tWarn("diag refjournal sid:%" PRId64 ": no events", rid);
    return;
  }
  int32_t start = ev.n > DIAG_EV_MAX ? ev.n - DIAG_EV_MAX : 0;
  for (int32_t i = start; i < ev.n; ++i) {
    int32_t k = i % DIAG_EV_MAX;
    tWarn("diag refjournal sid:%" PRId64 ", seq:%d, op:%d, ts:%" PRId64, rid, i, ev.op[k], ev.ts[k]);
  }
}

// Timing-only diagnostic: slow down async-pool processing of selected request types so that
// scheduling/interleaving windows can be widened. No protocol or state behavior is changed;
// disabled unless TD_DIAG_DELAY_MS > 0. TD_DIAG_DELAY_MSGTYPE selects one msgType, negative
// means all requests.
static void cliDiagDelayReq(SCliReq* pReq) {
  static int32_t inited = 0;
  static int32_t delayMs = 0;
  static int32_t delayMsgType = -1;
  if (!inited) {
    char buf[32] = {0};
    inited = 1;
    if (taosGetEnv("TD_DIAG_DELAY_MS", buf, sizeof(buf)) > 0) {
      delayMs = atoi(buf);
    }
    buf[0] = '\0';
    if (taosGetEnv("TD_DIAG_DELAY_MSGTYPE", buf, sizeof(buf)) > 0) {
      delayMsgType = atoi(buf);
    }
  }

  if (delayMs > 0 && pReq != NULL && (delayMsgType < 0 || pReq->msg.msgType == delayMsgType)) {
    tDebug("diag timing: delay %dms before processing %s, sid:%" PRId64, delayMs, TMSG_INFO(pReq->msg.msgType),
           pReq->msg.info.qId);
    taosMsleep(delayMs);
  }
}

typedef struct SCliThrd {
  TdThread    thread;  // tid
  int64_t     pid;     // pid
  uv_loop_t*  loop;
  SAsyncPool* asyncPool;
  void*       pool;  // conn pool
  // timer handles
  SArray* timerList;
  // msg queue
  queue         msg;
  TdThreadMutex msgMtx;
  SDelayQueue*  delayQueue;
  SDelayQueue*  timeoutQueue;
  uint64_t      nextTimeout;  // next timeout
  STrans*       pInst;        //

  void (*destroyAhandleFp)(void* ahandle);
  SHashObj* fqdn2ipCache;
  SCvtAddr* pCvtAddr;

  SHashObj* connHeapCache;

  SCliReq* stopMsg;
  bool     quit;

  int32_t (*initCb)(void* arg, SCliReq* pReq, STransMsg* pResp);
  int32_t (*notifyCb)(void* arg, SCliReq* pReq, STransMsg* pResp);
  int32_t (*notifyExceptCb)(void* arg, SCliReq* pReq, STransMsg* pResp);

  SHashObj* pIdConnTable;  // <qid, conn>

  SArray* pQIdBuf;  // tmp buf to avoid alloc buf;
  queue   batchSendSet;
  int8_t  thrdInited;
  int8_t  loopInited;
  uv_tcp_t emfileGuard;  // initialize libuv's lazy /dev/null fd before serving requests
  int8_t   emfileGuardInited;
} SCliThrd;

typedef struct SCliObj {
  char       label[TSDB_LABEL_LEN];
  int32_t    index;
  int        numOfThreads;
  SCliThrd** pThreadObj;
  STrans*    pInst;
} SCliObj;

typedef struct {
  int32_t reinit;
  int64_t timestamp;
  int32_t count;
  int32_t threshold;
  int64_t interval;
} SFailFastItem;

// conn pool
// add expire timeout and capacity limit
static void*   createConnPool(int size);
static void*   destroyConnPool(SCliThrd* thread);
static void    addConnToPool(void* pool, SCliConn* conn);
static void    doCloseIdleConn(void* param);
static int32_t cliCreateConn(SCliThrd* pThrd, SCliReq* pReq, SCliConn** pConn);
static int32_t cliCreateConnImpl(SCliThrd* pThrd, SCliConn** pCliConn, char* ip, int port);
static int32_t cliDoConn(SCliThrd* pThrd, SCliConn* conn);
static void    cliBatchSendCb(uv_write_t* req, int status);
void           cliBatchSendImpl(SCliConn* pConn);
static int32_t cliBatchSend(SCliConn* conn, int8_t direct);
void           cliConnCheckTimoutMsg(SCliConn* conn);
bool           cliConnRmReleaseReq(SCliConn* conn, STransMsgHead* pHead);
static int32_t cliConnStartRead(SCliConn* conn);
// register conn timer
static void cliConnTimeout(uv_timer_t* handle);

void cliConnTimeout__checkReq(uv_timer_t* handle);
// register timer for read
static void cliReadTimeoutCb(uv_timer_t* handle);
// register timer in each thread to clear expire conn
// static void cliTimeoutCb(uv_timer_t* handle);
// alloc buffer for recv
static FORCE_INLINE void cliAllocRecvBufferCb(uv_handle_t* handle, size_t suggested_size, uv_buf_t* buf);
// callback after recv nbytes from socket
static void cliRecvCb(uv_stream_t* cli, ssize_t nread, const uv_buf_t* buf);
// callback after send data to socket
// static void cliSendCb(uv_write_t* req, int status);
// callback after conn to server
static int32_t cliNotifyImplCbInst(STrans* pInst, SCliReq* pReq, STransMsg* pResp);
int32_t        cliNotifyImplCb(SCliConn* pConn, SCliReq* pReq, STransMsg* pResp);
static int32_t cliNotifyPrepare(SCliConn* pConn, SCliReq* pReq, STransMsg* pResp);
static bool    cliCrcPoolSubmit(STrans* pInst, SCliReq* pReq, STransMsg* resp, char* msg, int32_t len,
                                uint32_t wireCode, uint32_t wireMsgLen);
static void cliConnCb(uv_connect_t* req, int status);
static void cliAsyncCb(uv_async_t* handle);

static void destroyCliConnQTable(SCliConn* conn);

static void cliDestroyConnImpl(SCliConn* conn);

static int cliNotifyCb(SCliConn* pConn, SCliReq* pReq, STransMsg* pResp);
void       cliResetConnTimer(SCliConn* conn);

static void cliDestroyConn(SCliConn* pConn, bool clear /*clear tcp handle or not*/);
static void cliDestroy(uv_handle_t* handle);

static void cliDestroyConnMsgs(SCliConn* conn, bool destroy);

static void doFreeTimeoutMsg(void* param);

// cli util func
static FORCE_INLINE bool    cliIsEpsetUpdated(int32_t code, SReqCtx* pCtx);
static FORCE_INLINE int32_t cliMayCvtFqdnToIp(SReqEpSet* pEpSet, const SCvtAddr* pCvtAddr);

static FORCE_INLINE int32_t cliBuildExceptResp(SCliThrd* thrd, SCliReq* pReq, STransMsg* resp);

static FORCE_INLINE int32_t cliGetIpFromFqdnCache(SHashObj* cache, char* fqdn, SIpAddr* ipaddr, int8_t ipv6);
static FORCE_INLINE int32_t cliUpdateFqdnCache(SHashObj* cache, char* fqdn);

static FORCE_INLINE void cliMayUpdateFqdnCache(SHashObj* cache, char* dst);
// process data read from server, add decompress etc later
// handle except about conn

#define REQS_ON_CONN(conn) (conn ? (transQueueSize(&conn->reqsToSend) + transQueueSize(&conn->reqsSentOut)) : 0)
static void doNotifyCb(SCliReq* pReq, SCliThrd* pThrd, int32_t code);
// handle req from app
static void cliHandleReq(SCliThrd* pThrd, SCliReq* pReq);
static void cliHandleQuit(SCliThrd* pThrd, SCliReq* pReq);
static void cliHandleRelease(SCliThrd* pThrd, SCliReq* pReq);
static void cliHandleRegister(SCliThrd* pThrd, SCliReq* pReq);
static void cliHandleUpdate(SCliThrd* pThrd, SCliReq* pReq);
static void cliHandleFreeById(SCliThrd* pThrd, SCliReq* pReq);
static void cliHandleReloadTlsConfig(SCliThrd* pThrd, SCliReq* pReq);

static void cliDoReq(queue* h, SCliThrd* pThrd);
static void cliDoBatchReq(queue* h, SCliThrd* pThrd);
static void (*cliDealFunc[])(queue* h, SCliThrd* pThrd) = {cliDoReq, cliDoBatchReq};

static void (*cliAsyncHandle[])(SCliThrd* pThrd, SCliReq* pReq) = {
    cliHandleReq,    cliHandleQuit,     cliHandleRelease,        cliHandleRegister,
    cliHandleUpdate, cliHandleFreeById, cliHandleReloadTlsConfig};

static FORCE_INLINE void destroyReq(void* cmsg);

static FORCE_INLINE void destroyReqWrapper(void* arg, void* param);
static FORCE_INLINE void destroyReqAndAhanlde(void* cmsg);
static FORCE_INLINE int  cliRBChoseIdx(STrans* pInst);
static FORCE_INLINE void destroyReqCtx(SReqCtx* ctx);

static FORCE_INLINE void removeReqFromSendQ(SCliReq* pReq);

static int32_t cliHandleState_mayUpdateState(SCliConn* pConn, SCliReq* pReq);
static int32_t cliHandleState_mayHandleReleaseResp(SCliConn* conn, STransMsgHead* pHead);
static int32_t cliHandleState_mayCreateAhandle(SCliConn* conn, STransMsgHead* pHead, STransMsg* pResp);
static int32_t cliHandleState_mayUpdateStateCtx(SCliConn* pConn, SCliReq* pReq);
static int32_t cliHandleState_mayUpdateStateTime(SCliConn* pConn, SCliReq* pReq);

int32_t cliMayGetStateByQid(SCliThrd* pThrd, SCliReq* pReq, SCliConn** pConn);

static SCliConn* getConnFromHeapCache(SHashObj* pConnHeapCache, char* key);
static int32_t   cliGetFetchConn(SCliThrd* pThrd, SCliReq* pReq, SCliConn** ppConn);
static int32_t   addConnToHeapCache(SHashObj* pConnHeapCacahe, SCliConn* pConn);
static int32_t   delConnFromHeapCache(SHashObj* pConnHeapCache, SCliConn* pConn);
static int8_t    balanceConnHeapCache(SHashObj* pConnHeapCache, SCliConn* pConn, SCliConn** pNewConn);

// thread obj
static int32_t createThrdObj(void* trans, SCliThrd** pThrd);
static void    destroyThrdObj(SCliThrd* pThrd);

int32_t     cliSendQuit(SCliThrd* thrd);
static void cliWalkCb(uv_handle_t* handle, void* arg);

static void cliWalkCb(uv_handle_t* handle, void* arg);

static FORCE_INLINE int32_t destroyAllReqs(SCliConn* SCliConn);
static void cliFailAllReqs(SCliConn* conn, int32_t code);

typedef struct SListFilterArg {
  int64_t id;
  STrans* pInst;
} SListFilterArg;

static FORCE_INLINE bool filterAllReq(void* key, void* arg);
static FORCE_INLINE bool filerBySeq(void* key, void* arg);
static FORCE_INLINE bool filterByQid(void* key, void* arg);
static FORCE_INLINE bool filterToDebug_timeoutMsg(void* key, void* arg);
static FORCE_INLINE bool filterToRmTimoutReq(void* key, void* arg);
static FORCE_INLINE bool filterTimeoutReq(void* key, void* arg);

static int8_t cliConnRemoveTimeoutMsg(SCliConn* pConn);
typedef struct {
  void*    p;
  HeapNode node;
} SHeapNode;
typedef struct {
  // void*    p;
  Heap* heap;
  int32_t (*cmpFunc)(const HeapNode* a, const HeapNode* b);
  int64_t lastUpdateTs;
  int64_t lastConnFailTs;
} SHeap;

static int32_t compareHeapNode(const HeapNode* a, const HeapNode* b);
static int32_t transHeapInit(SHeap* heap, int32_t (*cmpFunc)(const HeapNode* a, const HeapNode* b));
static void    transHeapDestroy(SHeap* heap);

static int32_t transHeapGet(SHeap* heap, SCliConn** p);
static int32_t transHeapInsert(SHeap* heap, SCliConn* p);
static int32_t transHeapDelete(SHeap* heap, SCliConn* p);
static int32_t transHeapBalance(SHeap* heap, SCliConn* p);
static int32_t transHeapUpdateFailTs(SHeap* heap, SCliConn* p);
static int32_t transHeapMayBalance(SHeap* heap, SCliConn* p);

static FORCE_INLINE void logConnMissHit(SCliConn* pConn);

// On Windows, a handle's uv_close() can (rarely, under a Windows/IOCP-level race on
// heavy connect/disconnect churn) never complete because the completion packet for a
// cancelled overlapped I/O is never delivered, leaving uv_run(UV_RUN_DEFAULT) blocked
// in GetQueuedCompletionStatusEx forever. Bound the wait on Windows only so process
// exit can't hang forever on this; see taos_hang_analysis_report.md. Linux/Darwin's
// uv_close() (epoll_ctl/close()) is synchronous, so this race cannot occur there.
#if defined(WINDOWS)
#define CLI_RELEASE_UV_MAX_WAIT_MS 3000
#define CLI_RELEASE_UV(loop)                                                                            \
  do {                                                                                                  \
    uv_walk(loop, cliWalkCb, NULL);                                                                     \
    int64_t cliReleaseUvStart = taosGetTimestampMs();                                                   \
    int32_t cliReleaseUvIter = 0;                                                                       \
    tDebug("cli uv loop:%p start bounded close on exit, max wait:%dms", loop, CLI_RELEASE_UV_MAX_WAIT_MS); \
    while (uv_loop_alive(loop) && taosGetTimestampMs() - cliReleaseUvStart < CLI_RELEASE_UV_MAX_WAIT_MS) { \
      (TAOS_UNUSED(uv_run(loop, UV_RUN_NOWAIT)));                                                       \
      cliReleaseUvIter++;                                                                               \
      taosMsleep(1);                                                                                    \
    }                                                                                                    \
    int64_t cliReleaseUvElapse = taosGetTimestampMs() - cliReleaseUvStart;                              \
    if (uv_loop_alive(loop)) {                                                                          \
      tError(                                                                                           \
          "cli uv loop:%p still alive after %" PRId64 "ms(cap:%dms,iter:%d,active_handles:%u) on exit, "  \
          "skip uv_loop_close to avoid hang forever, likely hit the Windows/libuv close race described " \
          "in taos_hang_analysis_report.md; process exit may be delayed by up to %dms because of this",  \
          loop, cliReleaseUvElapse, CLI_RELEASE_UV_MAX_WAIT_MS, cliReleaseUvIter, loop->active_handles,   \
          CLI_RELEASE_UV_MAX_WAIT_MS);                                                                  \
    } else if (cliReleaseUvElapse >= 1000) {                                                             \
      tWarn("cli uv loop:%p closed slowly on exit, took %" PRId64 "ms(iter:%d), see CLI_RELEASE_UV in "  \
            "transCli.c if this becomes frequent",                                                      \
            loop, cliReleaseUvElapse, cliReleaseUvIter);                                                \
      (TAOS_UNUSED(uv_loop_close(loop)));                                                               \
    } else {                                                                                            \
      tDebug("cli uv loop:%p closed normally on exit, took %" PRId64 "ms(iter:%d)", loop, cliReleaseUvElapse, \
             cliReleaseUvIter);                                                                         \
      (TAOS_UNUSED(uv_loop_close(loop)));                                                               \
    }                                                                                                    \
  } while (0);
#else
#define CLI_RELEASE_UV(loop)                     \
  do {                                           \
    uv_walk(loop, cliWalkCb, NULL);              \
    (TAOS_UNUSED(uv_run(loop, UV_RUN_DEFAULT))); \
    (TAOS_UNUSED(uv_loop_close(loop)));          \
  } while (0);
#endif

// snprintf may cause performance problem
#define CONN_CONSTRUCT_HASH_KEY(key, ip, port)                                       \
  do {                                               \
    char*   t = key;                                \
    int16_t len = strlen(ip);                       \
    /* Devon scan item 324: clamp to fqdn size so a stray */                         \
    /* non-NUL-terminated source cannot overflow the key buffer */                   \
    if (len > TSDB_FQDN_LEN - 1) len = TSDB_FQDN_LEN - 1;                           \
    if (ip != NULL) memcpy(t, ip, len);             \
    t[len] = ':';                                   \
    TAOS_UNUSED(titoa(port, 10, &t[len + 1]));      \
  } while (0)

#define CONN_PERSIST_TIME(para)   ((para) <= 90000 ? 90000 : (para))
#define CONN_GET_INST_LABEL(conn) (((STrans*)(((SCliThrd*)(conn)->hostThrd)->pInst))->label)

#define REQUEST_NO_RESP(msg) ((msg)->info.noResp == 1)

#define EPSET_IS_VALID(epSet)       ((epSet) != NULL && (epSet)->numOfEps >= 0 && (epSet)->inUse >= 0)
#define EPSET_GET_SIZE(epSet)       (epSet)->numOfEps
#define EPSET_GET_INUSE_IP(epSet)   ((epSet)->eps[(epSet)->inUse].fqdn)
#define EPSET_GET_INUSE_PORT(epSet) ((epSet)->eps[(epSet)->inUse].port)
#define EPSET_FORWARD_INUSE(epSet)                             \
  do {                                                         \
    if ((epSet)->numOfEps != 0) {                              \
      ++((epSet)->inUse);                                      \
      (epSet)->inUse = ((epSet)->inUse) % ((epSet)->numOfEps); \
    }                                                          \
  } while (0)

static void* cliWorkThread(void* arg);

static bool isReqExceedLimit(STransMsg* pMsg) {
  if (pMsg != NULL && pMsg->contLen >= TRANS_MSG_LIMIT) {
    return true;
  }
  return false;
}
int32_t cliGetConnTimer(SCliThrd* pThrd, SCliConn* pConn) {
  uv_timer_t* timer = taosArrayGetSize(pThrd->timerList) > 0 ? *(uv_timer_t**)taosArrayPop(pThrd->timerList) : NULL;
  if (timer == NULL) {
    timer = taosMemoryCalloc(1, sizeof(uv_timer_t));
    if (timer == NULL) {
      return TSDB_CODE_OUT_OF_MEMORY;
    }
    tDebug("no available timer, create a timer %p", timer);
    int ret = uv_timer_init(pThrd->loop, timer);
    if (ret != 0) {
      tError("conn:%p, failed to init timer %p since %s", pConn, timer, uv_err_name(ret));
      return TSDB_CODE_THIRDPARTY_ERROR;
    }
  }
  timer->data = pConn;
  pConn->timer = timer;
  return 0;
}
void cliResetConnTimer(SCliConn* conn) {
  SCliThrd* pThrd = conn->hostThrd;
  if (conn->timer) {
    if (uv_is_active((uv_handle_t*)conn->timer)) {
      tTrace("%s conn:%p, stop timer", CONN_GET_INST_LABEL(conn), conn);
      TAOS_UNUSED(uv_timer_stop(conn->timer));
    }
    if (taosArrayPush(pThrd->timerList, &conn->timer) == NULL) {
      tError("%s conn:%p, failed to push timer %p to list since %s", CONN_GET_INST_LABEL(conn), conn, conn->timer,
             tstrerror(terrno));
    }
    conn->timer->data = NULL;
    conn->timer = NULL;
  }
}

void cliConnMayUpdateTimer(SCliConn* conn, int64_t timeout) {
  SCliThrd* pThrd = conn->hostThrd;
  STrans*   pInst = pThrd->pInst;
  if (pInst->startReadTimer == 0) {
    return;
  }
  // reset previous timer
  if (conn->timer != NULL) {
    // reset previous timer
    cliResetConnTimer(conn);
  }
  int32_t reqsSentNum = transQueueSize(&conn->reqsSentOut);
  if (reqsSentNum == 0) {
    // no need to set timer
    return;
  }

  // start a new timer
  if (cliGetConnTimer(conn->hostThrd, conn) != 0) {
    return;
  }
  int ret = uv_timer_start(conn->timer, cliConnTimeout__checkReq, timeout, 0);
  if (ret != 0) {
    tError("%s conn:%p, failed to start timer %p since %s", CONN_GET_INST_LABEL(conn), conn, conn->timer,
           uv_err_name(ret));
  }
}

void destroyCliConnQTable(SCliConn* conn) {
  SCliThrd* thrd = conn->hostThrd;
  int32_t   code = 0;
  void*     pIter = taosHashIterate(conn->pQTable, NULL);
  while (pIter != NULL) {
    int64_t*   qid = taosHashGetKey(pIter, NULL);
    STransCtx* ctx = pIter;
    transCtxCleanup(ctx);
    pIter = taosHashIterate(conn->pQTable, pIter);

    TAOS_UNUSED(taosHashRemove(thrd->pIdConnTable, qid, sizeof(*qid)));

    if (diagQidOn()) {
      diagEvPut(*qid, 8);
      tWarn("%s conn:%p, conn-destroy removes sid:%" PRId64 ", pending:%d (qtable)", CONN_GET_INST_LABEL(conn), conn,
            *qid, diagQidPendingCount(*qid));
    }
    diagQidTombAdd(*qid);
    transReleaseExHandle(transGetRefMgt(), *qid);
    transRemoveExHandle(transGetRefMgt(), *qid);
  }
  taosHashCleanup(conn->pQTable);
  conn->pQTable = NULL;
}

static bool filteBySeq(void* key, void* arg) {
  SFiterArg* targ = arg;
  SCliReq*   pReq = QUEUE_DATA(key, SCliReq, q);
  if (pReq->seq == targ->seq && pReq->msg.msgType + 1 == targ->msgType) {
    removeReqFromSendQ(pReq);
    return true;
  } else {
    return false;
  }
}
int32_t cliGetReqBySeq(SCliConn* conn, int64_t seq, int32_t msgType, SCliReq** pReq) {
  int32_t code = 0;
  queue   set;
  QUEUE_INIT(&set)

  SFiterArg arg = {.seq = seq, .msgType = msgType};
  transQueueRemoveByFilter(&conn->reqsSentOut, filteBySeq, &arg, &set, 1);

  if (QUEUE_IS_EMPTY(&set)) {
    return TSDB_CODE_OUT_OF_RANGE;
  }

  queue*   e = QUEUE_HEAD(&set);
  SCliReq* p = QUEUE_DATA(e, SCliReq, q);

  *pReq = p;
  return 0;
}

int8_t cliMayRecycleConn(SCliConn* conn) {
  int32_t   code = 0;
  SCliThrd* pThrd = conn->hostThrd;
  STrans*   pInst = pThrd->pInst;

  tTrace("%s conn:%p, in-process req summary:reqsToSend:%d, reqsSentOut:%d, statusTableSize:%d",
         CONN_GET_INST_LABEL(conn), conn, transQueueSize(&conn->reqsToSend), transQueueSize(&conn->reqsSentOut),
         taosHashGetSize(conn->pQTable));

  if (transQueueSize(&conn->reqsToSend) == 0 && transQueueSize(&conn->reqsSentOut) == 0 &&
      taosHashGetSize(conn->pQTable) == 0) {
    cliResetConnTimer(conn);
    conn->forceDelFromHeap = 1;
    code = delConnFromHeapCache(pThrd->connHeapCache, conn);
    if (code == TSDB_CODE_RPC_ASYNC_IN_PROCESS) {
      tDebug("%s conn:%p, failed to remove conn from heap cache since %s", CONN_GET_INST_LABEL(conn), conn,
             tstrerror(code));

      TAOS_UNUSED(transHeapMayBalance(conn->heap, conn));
      return 1;
    } else {
      if (code != 0) {
        tDebug("%s conn:%p, failed to remove conn from heap cache since %s", CONN_GET_INST_LABEL(conn), conn,
               tstrerror(code));
        return 0;
      }
    }
    addConnToPool(pThrd->pool, conn);
    return 1;
  } else if ((transQueueSize(&conn->reqsToSend) == 0) && (transQueueSize(&conn->reqsSentOut) == 0) &&
             (taosHashGetSize(conn->pQTable) != 0)) {
    tTrace("%s conn:%p, do balance directly", CONN_GET_INST_LABEL(conn), conn);
    TAOS_UNUSED(transHeapMayBalance(conn->heap, conn));
  } else {
    tTrace("%s conn:%p, may do balance", CONN_GET_INST_LABEL(conn), conn);
    TAOS_UNUSED(transHeapMayBalance(conn->heap, conn));
  }
  return 0;
}

bool filterByQid(void* key, void* arg) {
  int64_t* qid = arg;
  SCliReq* pReq = QUEUE_DATA(key, SCliReq, q);

  if (pReq->msg.info.qId == *qid) {
    removeReqFromSendQ(pReq);
    return true;
  } else {
    return false;
  }
}
int32_t cliBuildRespFromCont(SCliReq* pReq, STransMsg* pResp, STransMsgHead* pHead) {
  pResp->contLen = transContLenFromMsg(pHead->msgLen);
  pResp->pCont = transContFromHead((char*)pHead);
  pResp->code = pHead->code;
  pResp->msgType = pHead->msgType;
  if (pResp->info.ahandle == 0) {
    pResp->info.ahandle = (pReq && pReq->ctx) ? pReq->ctx->ahandle : NULL;
  }
  pResp->info.traceId = pHead->traceId;
  pResp->info.hasEpSet = pHead->hasEpSet;
  pResp->info.cliVer = ntohl(pHead->compatibilityVer);
  pResp->info.seqNum = taosNtoh64(pHead->seqNum);

  int64_t qid = taosNtoh64(pHead->qid);
  pResp->info.handle = (void*)qid;
  return 0;
}

int8_t cliMayNotifyUserOnRecvReleaseExcept(SCliConn* conn, STransMsgHead* pHead, SCliReq* pReq) {
  int32_t code = 0;
  if (pHead->code == 0 || pHead->msgType != TDMT_SCH_TASK_RELEASE) {
    return 0;
  }
  // no ahandle, no need to notify user
  if (pReq == NULL || pReq->ctx == NULL || pReq->ctx->ahandle == NULL) {
    return 0;
  }

  SCliThrd* pThrd = conn->hostThrd;
  STransMsg resp = {.code = pHead->code};
  int64_t   qId = taosNtoh64(pHead->qid);
  STraceId* trace = &pHead->traceId;
  code = cliBuildExceptResp(pThrd, pReq, &resp);
  if (code != 0) {
    tGWarn("%s conn:%p, failed to build except resp for req:%" PRId64 " since %s", CONN_GET_INST_LABEL(conn), conn, qId,
           tstrerror(code));
  }
  code = cliNotifyCb(conn, NULL, &resp);
  if (code != 0) {
    tGWarn("%s conn:%p, failed to notify user for req:%" PRId64 " since %s", CONN_GET_INST_LABEL(conn), conn, qId,
           tstrerror(code));
  }

  destroyReq(pReq);
  return 1;
}
int32_t cliHandleState_mayHandleReleaseResp(SCliConn* conn, STransMsgHead* pHead) {
  int32_t   code = 0;
  SCliThrd* pThrd = conn->hostThrd;
  int8_t    notifyUser = 0;
  if (pHead->msgType == TDMT_SCH_TASK_RELEASE || pHead->msgType == TDMT_SCH_TASK_RELEASE + 1) {
    int64_t   qId = taosNtoh64(pHead->qid);
    STraceId* trace = &pHead->traceId;
    int64_t   seqNum = taosNtoh64(pHead->seqNum);
    tGDebug("%s conn:%p, %s received from %s, local info:%s, len:%d, seqNum:%" PRId64 ", sid:%" PRId64,
            CONN_GET_INST_LABEL(conn), conn, TMSG_INFO(pHead->msgType), conn->dst, conn->src, pHead->msgLen, seqNum,
            qId);

    STransCtx* p = taosHashGet(conn->pQTable, &qId, sizeof(qId));
    if (diagQidOn()) {
      diagEvPut(qId, 7);
      tWarn("%s conn:%p, server release sid:%" PRId64 ", seq:%" PRId64 ", code:%s, pending:%d, registered:%d",
            CONN_GET_INST_LABEL(conn), conn, qId, seqNum, tstrerror(pHead->code), diagQidPendingCount(qId), p != NULL);
    }
    // Devon scan item 351: only release state that belongs to this connection. A peer-supplied
    // qId used to be applied to the process-global ref set unconditionally, letting a rogue
    // server destroy handles owned by other connections. Unknown qIds are ignored.
    if (p == NULL) {
      tDebug("%s conn:%p, ignore release req:%" PRId64 " not registered on this conn",
             CONN_GET_INST_LABEL(conn), conn, qId);
      return 0;
    }
    transCtxCleanup(p);

    code = taosHashRemove(conn->pQTable, &qId, sizeof(qId));
    if (code != 0) {
      tDebug("%s conn:%p, failed to release req:%" PRId64 " from conn", CONN_GET_INST_LABEL(conn), conn, qId);
    }

    code = taosHashRemove(pThrd->pIdConnTable, &qId, sizeof(qId));
    if (code != 0) {
      tDebug("%s conn:%p, failed to release req:%" PRId64 " from thrd ", CONN_GET_INST_LABEL(conn), conn, qId);
    }

    tDebug("%s %p reqToSend:%d, sentOut:%d", CONN_GET_INST_LABEL(conn), conn, transQueueSize(&conn->reqsToSend),
           transQueueSize(&conn->reqsSentOut));

    queue set;
    QUEUE_INIT(&set);
    transQueueRemoveByFilter(&conn->reqsSentOut, filterByQid, &qId, &set, -1);
    transQueueRemoveByFilter(&conn->reqsToSend, filterByQid, &qId, &set, -1);

    transReleaseExHandle(transGetRefMgt(), qId);
    transRemoveExHandle(transGetRefMgt(), qId);
    diagQidTombAdd(qId);

    while (!QUEUE_IS_EMPTY(&set)) {
      queue* el = QUEUE_HEAD(&set);
      QUEUE_REMOVE(el);
      SCliReq* pReq = QUEUE_DATA(el, SCliReq, q);
      removeReqFromSendQ(pReq);
      STraceId* trace = &pReq->msg.info.traceId;
      tGDebug("start to free msg %p", pReq);

      if (cliMayNotifyUserOnRecvReleaseExcept(conn, pHead, pReq)) {
      } else {
        destroyReqWrapper(pReq, pThrd);
      }
    }
    transFreeMsgHead(pHead);
    return 1;
  }
  return 0;
}
int32_t cliHandleState_mayCreateAhandle(SCliConn* conn, STransMsgHead* pHead, STransMsg* pResp) {
  int32_t code = 0;
  int64_t qId = taosNtoh64(pHead->qid);
  if (qId == 0) {
    return TSDB_CODE_RPC_NO_STATE;
  }

  STransCtx* pCtx = taosHashGet(conn->pQTable, &qId, sizeof(qId));
  if (pCtx == 0) {
    return TSDB_CODE_RPC_NO_STATE;
  }
  pCtx->st = taosGetTimestampUs();
  STraceId* trace = &pHead->traceId;
  pResp->info.ahandle = transCtxDumpVal(pCtx, pHead->msgType);
  tGDebug("%s conn:%p, %s received from %s, local info:%s, sid:%" PRId64 ", create ahandle %p by %s",
          CONN_GET_INST_LABEL(conn), conn, TMSG_INFO(pHead->msgType), conn->dst, conn->src, qId, pResp->info.ahandle,
          TMSG_INFO(pHead->msgType));
  return 0;
}

static FORCE_INLINE void cliConnClearInitUserMsg(SCliConn* conn) {
  if (conn->pInitUserReq) {
    taosMemoryFree(conn->pInitUserReq);
    conn->pInitUserReq = NULL;
  }
}
/* ---- fetch-response checksum offload -------------------------------------
 * The connection loop thread must keep reading. Verifying a 20 MB checksum inline stops that
 * connection for tens of milliseconds. Fetch responses are matched and delivered by request id,
 * and the scheduler orders rows by the wait that produced them, not by arrival, so their
 * verification and delivery can run on a small pool without changing what the client observes.
 * Every other message type keeps the old, inline path. */
typedef struct SCliCrcTask {
  struct SCliCrcTask* next;
  STrans*             pInst;
  SCliReq*            pReq;
  STransMsg           resp;
  char*               msg;
  int32_t             len;
  uint32_t            wireCode;
  uint32_t            wireMsgLen;
} SCliCrcTask;

static TdThreadMutex g_crcMtx;
static TdThreadCond  g_crcCond;
static SCliCrcTask*  g_crcHead = NULL;
static SCliCrcTask*  g_crcTail = NULL;
static int32_t      g_crcStop = 0;
static int32_t      g_crcWorkers = 0;
static int32_t      g_crcPoolReady = 0;
static TdThreadOnce g_crcOnce = PTHREAD_ONCE_INIT;

static void* cliCrcWorker(void* arg) {
  (void)arg;
  for (;;) {
    (void)taosThreadMutexLock(&g_crcMtx);
    while (g_crcHead == NULL && !g_crcStop) {
      (void)taosThreadCondWait(&g_crcCond, &g_crcMtx);
    }
    if (g_crcHead == NULL && g_crcStop) {
      (void)taosThreadMutexUnlock(&g_crcMtx);
      break;
    }
    SCliCrcTask* t = g_crcHead;
    g_crcHead = t->next;
    if (g_crcHead == NULL) g_crcTail = NULL;
    (void)taosThreadMutexUnlock(&g_crcMtx);

    /* The connection thread converted these two header fields to host order in place; the
     * checksum covers the bytes as they came off the wire, so put them back first. */
    ((STransMsgHead*)t->msg)->code = (int32_t)t->wireCode;
    ((STransMsgHead*)t->msg)->msgLen = (int32_t)t->wireMsgLen;
    int32_t crcCode = transDoCrcCheck(t->msg, t->len);
    char*   badCont = NULL;
    if (crcCode != TSDB_CODE_SUCCESS) {
      /* The payload cannot be trusted: it is never handed to the caller. The request this answer
       * belongs to is failed with the checksum's own code and its buffer is released here; every
       * other request on the connection keeps running. */
      tError("fetch response failed the checksum, len:%d, code:%s", t->len, tstrerror(crcCode));
      t->resp.code = crcCode;
      badCont = t->resp.pCont;
      t->resp.pCont = NULL;
      t->resp.contLen = 0;
    }
    STrans*   pInst = t->pInst;
    SCliReq*  pReq = t->pReq;
    STransMsg rsp = t->resp;
    int64_t   instRefId = pInst->refId;
    taosMemoryFree(t);
    (void)cliNotifyImplCbInst(pInst, pReq, &rsp);
    if (badCont != NULL) rpcFreeCont(badCont);
    destroyReq(pReq);
    /* The callback and request cleanup have finished touching the instance. Account for the
     * task before dropping the instance reference that kept it alive until here. */
    (void)taosThreadMutexLock(&pInst->crcMutex);
    if (pInst->crcPending > 0) --pInst->crcPending;
    if (pInst->crcPending == 0) {
      (void)taosThreadCondSignal(&pInst->crcCond);
    }
    (void)taosThreadMutexUnlock(&pInst->crcMutex);
    transReleaseExHandle(transGetInstMgt(), instRefId);
  }
  return NULL;
}

static void cliCrcPoolInit(void) {
  if (taosThreadMutexInit(&g_crcMtx, NULL) != 0) {
    return;
  }
  if (taosThreadCondInit(&g_crcCond, NULL) != 0) {
    (void)taosThreadMutexDestroy(&g_crcMtx);
    return;
  }
  const char* e = getenv("TSDB_CRC_THREADS");
  int32_t     n = e != NULL ? atoi(e) : 8;
  if (n < 1) n = 1;
  if (n > 32) n = 32;
  int32_t created = 0;
  for (int32_t i = 0; i < n; ++i) {
    TdThread th;
    int32_t  code = taosThreadCreate(&th, NULL, cliCrcWorker, NULL);
    if (code != 0) {
      tWarn("failed to create fetch checksum worker %d/%d, code:%s", i + 1, n, tstrerror(code));
      break;
    }
    (void)taosThreadDetach(th);
    ++created;
  }
  if (created <= 0) {
    (void)taosThreadCondDestroy(&g_crcCond);
    (void)taosThreadMutexDestroy(&g_crcMtx);
    return;
  }
  g_crcWorkers = created;
  g_crcPoolReady = 1;
}

static bool cliCrcPoolSubmit(STrans* pInst, SCliReq* pReq, STransMsg* resp, char* msg, int32_t len,
                             uint32_t wireCode, uint32_t wireMsgLen) {
  (void)taosThreadOnce(&g_crcOnce, cliCrcPoolInit);
  /* No worker took the task: the caller must verify and deliver this response inline, otherwise
   * the queued task would never be consumed and the response would stay outstanding forever. */
  if (!g_crcPoolReady || g_crcWorkers <= 0) {
    return false;
  }
  SCliCrcTask* t = taosMemoryMalloc(sizeof(SCliCrcTask));
  if (t == NULL) return false;
  t->next = NULL;
  t->pInst = pInst;
  t->pReq = pReq;
  t->resp = *resp;
  t->msg = msg;
  t->len = len;
  t->wireCode = wireCode;
  t->wireMsgLen = wireMsgLen;
  (void)taosThreadMutexLock(&g_crcMtx);
  if (g_crcStop) {
    (void)taosThreadMutexUnlock(&g_crcMtx);
    taosMemoryFree(t);
    return false;
  }
  /* Pin the transport instance for the whole background task. A close removes the external
   * handle first, so an acquire that fails means the instance is already closing and the caller
   * must verify and deliver the response inline instead. */
  (void)taosThreadMutexLock(&pInst->crcMutex);
  bool pinned = false;
  if (!pInst->crcClosing) {
    pinned = transAcquireExHandle(transGetInstMgt(), pInst->refId) != NULL;
    if (pinned) {
      ++pInst->crcPending;
    }
  }
  (void)taosThreadMutexUnlock(&pInst->crcMutex);
  if (!pinned) {
    (void)taosThreadMutexUnlock(&g_crcMtx);
    taosMemoryFree(t);
    return false;
  }
  if (g_crcTail == NULL) {
    g_crcHead = t;
  } else {
    g_crcTail->next = t;
  }
  g_crcTail = t;
  (void)taosThreadCondSignal(&g_crcCond);
  (void)taosThreadMutexUnlock(&g_crcMtx);
  return true;
}

void cliHandleResp(SCliConn* conn) {
  int32_t   code = 0;
  SCliThrd* pThrd = conn->hostThrd;
  STrans*   pInst = pThrd->pInst;

  cliConnClearInitUserMsg(conn);
  SCliReq* pReq = NULL;

  STransMsgHead* pHead = NULL;
  int32_t        msgLen = 0;
  bool           crcDeferred = false;
  int64_t        dumpT0 = getenv("TSDB_FETCH_LAT") != NULL ? taosGetTimestampUs() : 0;
  code = transDumpFromBufferEx(&conn->readBuf, (char**)&pHead, 0, &msgLen, &crcDeferred);
  int64_t dumpT1 = getenv("TSDB_FETCH_LAT") != NULL ? taosGetTimestampUs() : 0;
  if (getenv("TSDB_FETCH_LAT") != NULL && code == 0 && pHead != NULL) {
    fprintf(stderr, "RXD ts=%lld tid=%lld len=%d type=%d conn=%p msgId=%lld dumpUs=%lld\n",
            (long long)dumpT1, (long long)taosGetSelfPthreadId(), (int32_t)msgLen, (int32_t)pHead->msgType, conn,
            (long long)pHead->traceId.msgId, (long long)(dumpT1 - dumpT0));
  }
  uint32_t wireCode = 0, wireMsgLen = 0;
  if (code == 0 && crcDeferred) {
    /*
     * Only defer a clean successful fetch response. Error responses can be retried and responses
     * carrying an epSet have their payload replaced by cliTryUpdateEpset() in cliNotifyPrepare(),
     * both of which release the receive buffer before the CRC worker would read it.
     */
    bool deferable = (pHead->msgType == TDMT_SCH_FETCH_RSP || pHead->msgType == TDMT_SCH_MERGE_FETCH_RSP) &&
                     pHead->comp == 0 && pHead->code == TSDB_CODE_SUCCESS && pHead->hasEpSet == 0;
    if (deferable) {
      wireCode = (uint32_t)pHead->code;
      wireMsgLen = (uint32_t)pHead->msgLen;
    } else {
      int32_t crcCode = transDoCrcCheck((char*)pHead, msgLen);
      crcDeferred = false;
      if (crcCode != TSDB_CODE_SUCCESS) {
        tError("%s conn:%p, recv invalid packet (checksum), len:%d", CONN_GET_INST_LABEL(conn), conn, msgLen);
        transFreeMsg(transContFromHead((char*)pHead));
        (void)pThrd->notifyExceptCb(pThrd, NULL, NULL);
        return;
      }
    }
  }
  if (code != 0) {
    transFreeMsgHead(pHead);
    tWarn("%s conn:%p, recv invalid packet since %s", CONN_GET_INST_LABEL(conn), conn, tstrerror(code));
    // TODO: notify cb
    code = pThrd->notifyExceptCb(pThrd, NULL, NULL);
    if (code != 0) {
      tError("%s conn:%p, failed to notify user since %s", CONN_GET_INST_LABEL(conn), conn, tstrerror(code));
    }
    return;
  }

  if ((code = transDecompressMsg((char**)&pHead, &msgLen)) < 0) {
    tDebug("%s conn:%p, recv invalid packet, failed to decompress", CONN_GET_INST_LABEL(conn), conn);
    // TODO: notify cb
    transFreeMsgHead(pHead);
    return;
  }
  int64_t qId = taosNtoh64(pHead->qid);

  pHead->code = ntohl(pHead->code);
  pHead->msgLen = ntohl(pHead->msgLen);

  int64_t   seq = taosNtoh64(pHead->seqNum);
  STransMsg resp = {0};

  if (cliHandleState_mayHandleReleaseResp(conn, pHead)) {
    if (cliMayRecycleConn(conn)) {
      return;
    }
    return;
  }
  code = cliGetReqBySeq(conn, seq, pHead->msgType, &pReq);
  if (code == TSDB_CODE_OUT_OF_RANGE) {
    if (pHead->msgType == TDMT_MND_STREAM_HEARTBEAT_RSP) {
      transFreeMsgHead(pHead);
      (void)cliMayRecycleConn(conn);
      return;
    }
    code = cliHandleState_mayCreateAhandle(conn, pHead, &resp);
    if (code == 0) {
      code = cliBuildRespFromCont(NULL, &resp, pHead);
      code = cliNotifyCb(conn, NULL, &resp);
      return;
    }
    if (code != 0) {
      tWarn("%s conn:%p, recv unexpected packet, msgType:%s, seqNum:%" PRId64 ", sid:%" PRId64
            ", the sever may sends repeated response since %s",
            CONN_GET_INST_LABEL(conn), conn, TMSG_INFO(pHead->msgType), seq, qId, tstrerror(code));
      // TODO: notify cb
      transFreeMsgHead(pHead);
      if (cliMayRecycleConn(conn)) {
        return;
      }
      return;
    }
  } else {
    code = cliHandleState_mayUpdateStateTime(conn, pReq);
    if (code != 0) {
      tDebug("%s conn:%p, failed to update state time sid:%" PRId64 " since %s", CONN_GET_INST_LABEL(conn), conn, qId,
             tstrerror(code));
    }
  }
  removeReqFromSendQ(pReq);

  code = cliBuildRespFromCont(pReq, &resp, pHead);
  STraceId* trace = &resp.info.traceId;
  tGDebug("%s conn:%p, %s received from %s, local info:%s, len:%d, seq:%" PRId64 ", sid:%" PRId64 ", code:%s",
          CONN_GET_INST_LABEL(conn), conn, TMSG_INFO(resp.msgType), conn->dst, conn->src, pHead->msgLen, seq, qId,
          tstrerror(pHead->code));
  if (crcDeferred && pReq != NULL &&
      (pHead->msgType == TDMT_SCH_FETCH_RSP || pHead->msgType == TDMT_SCH_MERGE_FETCH_RSP)) {
    /* Keep the connection reading: verifying this block and delivering it happen on the pool. */
    code = cliNotifyPrepare(conn, pReq, &resp);
    if (code == TSDB_CODE_SUCCESS) {
      if (!cliCrcPoolSubmit(pInst, pReq, &resp, (char*)pHead, msgLen, wireCode, wireMsgLen)) {
        ((STransMsgHead*)pHead)->code = (int32_t)wireCode;
        ((STransMsgHead*)pHead)->msgLen = (int32_t)wireMsgLen;
        char* badCont = NULL;
        int32_t crcCode = transDoCrcCheck((char*)pHead, msgLen);
        if (crcCode != TSDB_CODE_SUCCESS) {
          tError("%s conn:%p, fetch response failed the checksum, len:%d", CONN_GET_INST_LABEL(conn), conn, msgLen);
          resp.code = crcCode;
          badCont = resp.pCont;
          resp.pCont = NULL;
          resp.contLen = 0;
        }
        (void)cliNotifyImplCb(conn, pReq, &resp);
        if (badCont != NULL) {
          rpcFreeCont(badCont);
        }
        destroyReq(pReq);
      }
    } else if (code == TSDB_CODE_RPC_ASYNC_IN_PROCESS) {
      tGDebug("%s msg need retry", CONN_GET_INST_LABEL(conn));
    } else {
      destroyReq(pReq);
    }
  } else {
    code = cliNotifyCb(conn, pReq, &resp);
    if (code == TSDB_CODE_RPC_ASYNC_IN_PROCESS) {
      tGDebug("%s msg need retry", CONN_GET_INST_LABEL(conn));
    } else {
      destroyReq(pReq);
    }
  }
  if (cliMayRecycleConn(conn)) {
    return;
  }

  cliConnMayUpdateTimer(conn, pInst->readTimeout * 1000);
}

void cliConnTimeout(uv_timer_t* handle) {
  SCliConn* conn = handle->data;
  SCliThrd* pThrd = conn->hostThrd;
  int32_t   ref = transUnrefCliHandle(conn);
  if (ref <= 0) {
    cliResetConnTimer(conn);
    return;
  }

  cliMayUpdateFqdnCache(pThrd->fqdn2ipCache, conn->dstAddr);
  tTrace("%s conn:%p, failed to connect %s since conn timeout", CONN_GET_INST_LABEL(conn), conn, conn->dstAddr);
  TAOS_UNUSED(transUnrefCliHandle(conn));
}

bool filterToRmTimoutReq(void* key, void* arg) {
  SListFilterArg* filterArg = arg;
  SCliReq*        pReq = QUEUE_DATA(key, SCliReq, q);
  if (pReq->msg.info.qId == 0 && !REQUEST_NO_RESP(&pReq->msg) && pReq->ctx) {
    int64_t elapse = ((taosGetTimestampUs() - pReq->st) / 1000000);
    if (filterArg && (elapse >= filterArg->pInst->readTimeout)) {
      return false;
    } else {
      return false;
    }
  }
  return false;
}

bool filterToDebug_timeoutMsg(void* key, void* arg) {
  SListFilterArg* filterArg = arg;
  SCliReq*        pReq = QUEUE_DATA(key, SCliReq, q);
  if (pReq->msg.info.qId == 0 && !REQUEST_NO_RESP(&pReq->msg) && pReq->ctx) {
    int64_t elapse = ((taosGetTimestampUs() - pReq->st) / 1000000);
    if (filterArg && elapse >= filterArg->pInst->readTimeout) {
      tWarn("req %s timeout, elapse:%" PRId64 "ms", TMSG_INFO(pReq->msg.msgType), elapse);
      return false;
    }
    return false;
  }
  return false;
}

void cliConnCheckTimoutMsg(SCliConn* conn) {
  int32_t code = 0;
  queue   set;
  QUEUE_INIT(&set);
  SCliThrd* pThrd = conn->hostThrd;
  STrans*   pInst = pThrd->pInst;

  // transQueueRemoveByFilter(&conn->reqsSentOut, filterToDebug_timeoutMsg, NULL, &set, -1);

  if (pInst->startReadTimer == 0) {
    return;
  }

  if (transQueueSize(&conn->reqsSentOut) == 0) {
    return;
  }
  TAOS_UNUSED(cliConnRemoveTimeoutMsg(conn));
  TAOS_UNUSED(cliMayRecycleConn(conn));
}
void cliConnTimeout__checkReq(uv_timer_t* handle) {
  SCliConn* conn = handle->data;
  cliConnCheckTimoutMsg(conn);
}

void* createConnPool(int size) {
  // thread local, no lock
  return taosHashInit(size, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), false, HASH_NO_LOCK);
}
void* destroyConnPool(SCliThrd* pThrd) {
  void* pool = pThrd->pool;
  if (pool == NULL) {
    return NULL;
  }

  SConnList* connList = taosHashIterate((SHashObj*)pool, NULL);
  while (connList != NULL) {
    while (!QUEUE_IS_EMPTY(&connList->conns)) {
      queue* h = QUEUE_HEAD(&connList->conns);
      QUEUE_REMOVE(h);
      SCliConn* c = QUEUE_DATA(h, SCliConn, q);
      cliDestroyConn(c, true);
    }
    connList = taosHashIterate((SHashObj*)pool, connList);
  }
  taosHashCleanup(pool);
  pThrd->pool = NULL;
  return NULL;
}

static int32_t getOrCreateConnList(SCliThrd* pThrd, const char* key, SConnList** ppList) {
  int32_t    code = 0;
  void*      pool = pThrd->pool;
  size_t     klen = strlen(key);
  SConnList* plist = taosHashGet((SHashObj*)pool, key, klen);
  if (plist == NULL) {
    SConnList list = {0};
    QUEUE_INIT(&list.conns);
    code = taosHashPut((SHashObj*)pool, key, klen, (void*)&list, sizeof(list));
    if (code != 0) {
      return code;
    }

    plist = taosHashGet(pool, key, klen);
    if (plist == NULL) {
      return TSDB_CODE_INVALID_PTR;
    }
    QUEUE_INIT(&plist->conns);
    *ppList = plist;
    tTrace("create connlist:%p for key:%s", plist, key);
  } else {
    *ppList = plist;
  }
  return 0;
}
static int32_t cliGetConnFromPool(SCliThrd* pThrd, const char* key, SCliConn** ppConn) {
  int32_t code = 0;
  void*   pool = pThrd->pool;
  STrans* pInst = pThrd->pInst;

  SConnList* plist = NULL;
  code = getOrCreateConnList(pThrd, key, &plist);
  if (code != 0) {
    return code;
  }

  if (QUEUE_IS_EMPTY(&plist->conns)) {
    if (plist->totalSize >= pInst->connLimitNum) {
      return TSDB_CODE_RPC_MAX_SESSIONS;
    }
    return TSDB_CODE_RPC_NETWORK_BUSY;
  }

  queue* h = QUEUE_HEAD(&plist->conns);
  plist->size -= 1;
  QUEUE_REMOVE(h);

  SCliConn* conn = QUEUE_DATA(h, SCliConn, q);
  conn->status = ConnNormal;
  QUEUE_INIT(&conn->q);
  conn->list = plist;

  if (conn->task != NULL) {
    SDelayTask* task = conn->task;
    conn->task = NULL;
    transDQCancel(((SCliThrd*)conn->hostThrd)->timeoutQueue, task);
  }

  tTrace("conn:%p, get from pool, pool size:%d, dst:%s", conn, conn->list->size, conn->dstAddr);

  *ppConn = conn;
  return 0;
}

// code
static int32_t cliGetOrCreateConn(SCliThrd* pThrd, SCliReq* pReq, SCliConn** pConn) {
  // impl later
  char*    fqdn = EPSET_GET_INUSE_IP(pReq->ctx->epSet);
  uint16_t port = EPSET_GET_INUSE_PORT(pReq->ctx->epSet);
  char     addr[TSDB_FQDN_LEN + 64] = {0};
  CONN_CONSTRUCT_HASH_KEY(addr, fqdn, port);

  int32_t code = cliGetConnFromPool(pThrd, addr, pConn);
  if (code == TSDB_CODE_RPC_MAX_SESSIONS) {
    return code;
  } else if (code == TSDB_CODE_RPC_NETWORK_BUSY) {
    code = cliCreateConn(pThrd, pReq, pConn);
  } else {
  }
  return code;
}
static void addConnToPool(void* pool, SCliConn* conn) {
  if (conn->status == ConnInPool) {
    return;
  }

  SCliThrd* thrd = conn->hostThrd;
  if (thrd->quit == true) {
    return;
  }

  cliResetConnTimer(conn);
  if (conn->list == NULL && conn->dstAddr != NULL) {
    conn->list = taosHashGet((SHashObj*)pool, conn->dstAddr, strlen(conn->dstAddr));
  }

  conn->status = ConnInPool;
  QUEUE_INIT(&conn->q);
  QUEUE_PUSH(&conn->list->conns, &conn->q);
  conn->list->size += 1;
  tTrace("conn:%p, added to pool, pool size:%d, dst:%s", conn, conn->list->size, conn->dstAddr);

  conn->heapMissHit = 0;

  if (conn->list->size >= 5) {
    STaskArg* arg = taosMemoryCalloc(1, sizeof(STaskArg));
    if (arg == NULL) return;
    arg->param1 = conn;
    arg->param2 = thrd;

    STrans* pInst = thrd->pInst;
    conn->task = transDQSched(thrd->timeoutQueue, doCloseIdleConn, arg, (10 * CONN_PERSIST_TIME(pInst->idleTime) / 3));
  }
}

static void cliAllocRecvBufferCb(uv_handle_t* handle, size_t suggested_size, uv_buf_t* buf) {
  SCliConn*    conn = handle->data;
  SConnBuffer* pBuf = &conn->readBuf;
  int32_t      code = transAllocBuffer(pBuf, buf);
  if (code < 0) {
    tError("conn:%p, failed to alloc buffer, since %s", conn, tstrerror(code));
  }
}

static void cliRecvHandleError(SCliConn* conn, int32_t nread) {
  if (nread == 0) {
    // ref http://docs.libuv.org/en/v1.x/stream.html?highlight=uv_read_start#c.uv_read_cb
    // nread might be 0, which does not indicate an error or EOF. This is equivalent to EAGAIN or EWOULDBLOCK under
    // read(2).
    tTrace("%s conn:%p, read empty", CONN_GET_INST_LABEL(conn), conn);
  } else {
    tDebug("%s conn:%p, read error:%s, ref:%d", CONN_GET_INST_LABEL(conn), conn, uv_err_name(nread),
           transGetRefCount(conn));
    conn->broken = true;
    TAOS_UNUSED(transUnrefCliHandle(conn));
  }
  return;
}
static void cliRecvCbImpl(SCliConn* conn, int32_t nread) {
  SConnBuffer* pBuf = &conn->readBuf;
  if (nread > 0) {
    pBuf->len += nread;
    while (transReadComplete(pBuf)) {
      tTrace("%s conn:%p, read complete", CONN_GET_INST_LABEL(conn), conn);
      if (pBuf->invalid) {
        conn->broken = true;
        TAOS_UNUSED(transUnrefCliHandle(conn));
        break;
      } else {
        cliHandleResp(conn);
      }
    }
  } else {
    return cliRecvHandleError(conn, nread);
  }
}

static void cliRecvCb(uv_stream_t* handle, ssize_t nread, const uv_buf_t* buf) {
  int32_t code = 0;
  STUB_RAND_NETWORK_ERR(nread);

  if (handle->data == NULL) {
    return;
  }

  SCliConn* conn = handle->data;
  code = transSetReadOption((uv_handle_t*)handle);
  if (code != 0) {
    tWarn("%s conn:%p, failed to set recv opt since %s", CONN_GET_INST_LABEL(conn), conn, tstrerror(code));
  }

  if (getenv("TSDB_FETCH_LAT") != NULL && nread > 0) {
    fprintf(stderr, "CRD ts=%lld tid=%lld conn=%p nread=%d\n", (long long)taosGetTimestampUs(),
            (long long)taosGetSelfPthreadId(), conn, (int32_t)nread);
  }
  return cliRecvCbImpl(conn, nread);
}
static void cliAllocRecvBufferCbSSL(uv_handle_t* handle, size_t suggested_size, uv_buf_t* buf) {
  int32_t     code = 0;
  int32_t     lino = 0;
  SCliConn*   conn = handle->data;
  SSslBuffer* pBuf = &conn->pTls->readBuf;
  // SConnBuffer* pBuf = &conn->readBuf;

  code = sslBufferRealloc(pBuf, 0, buf);
  if (code < 0) {
    tError("conn:%p, failed to alloc buffer, since %s", conn, tstrerror(code));
  }
}
static void cliConnSendAuthWithTLSCb(uv_write_t* req, int32_t status) {
  SCliConn* conn = req->data;
  if (status != 0) {
    tDebug("%s conn:%p, failed to send sasl auth msg since %s", CONN_GET_INST_LABEL(conn), conn, uv_strerror(status));
    conn->broken = true;
    (void)transUnrefCliHandle(conn);
  } else {
    tTrace("%s conn:%p, send sasl auth msg success", CONN_GET_INST_LABEL(conn), conn);
  }
  saslBufferClear(&conn->saslConn->out);

  taosMemFree(req);
}
static int32_t cliConnSendAuthWithTLS(SCliConn* conn, const char* data, int32_t len) {
  int32_t code = 0;

  uv_write_t* req = taosMemCalloc(1, sizeof(uv_write_t));
  if (req == NULL) {
    return terrno;
  }

  req->data = conn;
  uv_buf_t buf = uv_buf_init((char*)data, len);

  code = sslWrite(conn->pTls, conn->stream, req, &buf, 1, cliConnSendAuthWithTLSCb);
  if (code != 0) {
    taosMemFree(req);
  }

  return code;
}
static void cliRecvCbSSL(uv_stream_t* handle, ssize_t nread, const uv_buf_t* buf) {
  int32_t code = 0;
  int32_t lino = 0;
  STUB_RAND_NETWORK_ERR(nread);

  if (handle->data == NULL) {
    return;
  }

  SCliConn* conn = handle->data;
  code = transSetReadOption((uv_handle_t*)handle);
  if (code != 0) {
    tWarn("%s conn:%p, failed to set recv opt since %s", CONN_GET_INST_LABEL(conn), conn, tstrerror(code));
  }

  tDebug("%s conn:%p, ssl recv nread:%ld", CONN_GET_INST_LABEL(conn), conn, nread);
  SConnBuffer* pBuf = &conn->readBuf;
  if (nread > 0) {
    code = sslRead(conn->pTls, pBuf, nread, 1);
    TAOS_CHECK_GOTO(code, &lino, _error);

    if (conn->saslConn) conn->saslConn->isAuthed = 1;

    if (sslIsInited(conn->pTls) && conn->saslConn && !saslAuthIsInited(conn->saslConn)) {
      code = saslConnHandleAuth(conn->saslConn, (const char*)pBuf->buf, pBuf->len);
      if (code != 0) {
        tDebug("%s conn:%p, failed to handle sasl auth since %s", CONN_GET_INST_LABEL(conn), conn, tstrerror(code));
        conn->broken = true;
        TAOS_UNUSED(transUnrefCliHandle(conn));
        return;
      } else {
        // reset buffer
        pBuf->len = 0;
        if (conn->saslConn->out.len == 0) {
          return;
        }

        code = cliConnSendAuthWithTLS(conn, (const char*)conn->saslConn->out.buf, conn->saslConn->out.len);
        if (code != 0) {
          tDebug("%s conn:%p, failed to send sasl auth since %s", CONN_GET_INST_LABEL(conn), conn, tstrerror(code));
          conn->broken = true;
          TAOS_UNUSED(transUnrefCliHandle(conn));
          return;
        }
        // check if auth completed
        if (saslAuthIsInited(conn->saslConn)) {
          tDebug("%s conn:%p, sasl auth completed", CONN_GET_INST_LABEL(conn), conn);
        }
      }
      return;
    }

    if (!sslIsInited(conn->pTls) || (conn->saslConn && !saslAuthIsInited(conn->saslConn))) {
      return;
    }

    while (transReadComplete(pBuf)) {
      tTrace("%s conn:%p, read complete", CONN_GET_INST_LABEL(conn), conn);
      if (pBuf->invalid) {
        conn->broken = true;
        TAOS_UNUSED(transUnrefCliHandle(conn));
        return;
        break;
      } else {
        cliHandleResp(conn);
      }
    }
    return;
  }

  if (nread == 0) {
    // ref http://docs.libuv.org/en/v1.x/stream.html?highlight=uv_read_start#c.uv_read_cb
    // nread might be 0, which does not indicate an error or EOF. This is equivalent to EAGAIN or EWOULDBLOCK under
    // read(2).
    tTrace("%s conn:%p, read empty", CONN_GET_INST_LABEL(conn), conn);
    return;
  }

_error:
  if (nread < 0 || code != 0) {
    tDebug("%s conn:%p, read error:%s, ref:%d since %s", CONN_GET_INST_LABEL(conn), conn, uv_err_name(nread),
           transGetRefCount(conn), tstrerror(code));
    conn->broken = true;
    TAOS_UNUSED(transUnrefCliHandle(conn));
  }
}

static int32_t cliCreateConn(SCliThrd* pThrd, SCliReq* pReq, SCliConn** ppConn) {
  int32_t   code = 0;
  SCliConn* pConn = NULL;
  char*     ip = EPSET_GET_INUSE_IP(pReq->ctx->epSet);
  int32_t   port = EPSET_GET_INUSE_PORT(pReq->ctx->epSet);

  TAOS_CHECK_GOTO(cliCreateConnImpl(pThrd, &pConn, ip, port), NULL, _exception);

  code = cliHandleState_mayUpdateState(pConn, pReq);

  code = addConnToHeapCache(pThrd->connHeapCache, pConn);
  // code = 0, succ
  // code = TSDB_CODE_RPC_NETWORK_UNAVALI,  fail fast, and not insert into conn heap
  if (code != 0 && code != TSDB_CODE_RPC_NETWORK_UNAVAIL) {
    TAOS_CHECK_GOTO(code, NULL, _exception);
  }
  transQueuePush(&pConn->reqsToSend, &pReq->q);
  return cliDoConn(pThrd, pConn);
_exception:
  // free conn
  return code;
}
void cliDestroyMsg(void* arg) {
  queue*   e = arg;
  SCliReq* pReq = QUEUE_DATA(e, SCliReq, q);
  if (pReq->msg.info.notFreeAhandle == 0 && pReq->ctx->ahandle != 0) {
    // taosMemoryFree(pReq->ctx->ahandle);
  }
  destroyReq(pReq);
}
static int32_t cliCreateConnImpl(SCliThrd* pThrd, SCliConn** pCliConn, char* ip, int32_t port) {
  int32_t code = 0;
  int32_t lino = 0;

  STrans*   pInst = pThrd->pInst;
  SCliConn* conn = taosMemoryCalloc(1, sizeof(SCliConn));
  if (conn == NULL) {
    TAOS_CHECK_GOTO(TSDB_CODE_OUT_OF_MEMORY, &lino, _failed);
  }

  char addr[TSDB_FQDN_LEN + 64] = {0};
  CONN_CONSTRUCT_HASH_KEY(addr, ip, port);
  conn->hostThrd = pThrd;
  conn->dstAddr = taosStrdup(addr);
  conn->ipStr = taosStrdup(ip);
  conn->port = port;
  if (conn->dstAddr == NULL || conn->ipStr == NULL) {
    TAOS_CHECK_GOTO(TSDB_CODE_OUT_OF_MEMORY, &lino, _failed);
  }

  conn->status = ConnNormal;
  conn->broken = false;
  QUEUE_INIT(&conn->q);

  TAOS_CHECK_GOTO(transQueueInit(&conn->reqsToSend, cliDestroyMsg), NULL, _failed);
  TAOS_CHECK_GOTO(transQueueInit(&conn->reqsSentOut, cliDestroyMsg), NULL, _failed);

  TAOS_CHECK_GOTO(transInitBuffer(&conn->readBuf), NULL, _failed);

  conn->hostThrd = pThrd;
  conn->seq = 0;

  conn->pQTable = taosHashInit(1024, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT), true, HASH_NO_LOCK);
  if (conn->pQTable == NULL) {
    TAOS_CHECK_GOTO(terrno, NULL, _failed);
  }

  TAOS_CHECK_GOTO(cliGetConnTimer(pThrd, conn), &lino, _failed);

  // read/write stream handle

  conn->bufSize = pInst->shareConnLimit;
  conn->buf = (uv_buf_t*)taosMemoryCalloc(1, pInst->shareConnLimit * sizeof(uv_buf_t));
  if (conn->buf == NULL) {
    TAOS_CHECK_GOTO(terrno, NULL, _failed);
  }

  TAOS_CHECK_GOTO(initWQ(&conn->wq), NULL, _failed);

  if (pInst->enableSasl) {
    TAOS_CHECK_GOTO(saslConnCreate(&conn->saslConn, 0), NULL, _failed);
    conn->saslConn->pUvConn = conn;
  }

  QUEUE_INIT(&conn->batchSendq);

  conn->stream = (uv_stream_t*)taosMemoryMalloc(sizeof(uv_tcp_t));
  if (conn->stream == NULL) {
    code = terrno;
    TAOS_CHECK_GOTO(code, NULL, _failed);
  }

  code = uv_tcp_init(pThrd->loop, (uv_tcp_t*)(conn->stream));
  if (code != 0) {
    tError("failed to init tcp handle, code:%d, %s", code, uv_strerror(code));
    code = TSDB_CODE_THIRDPARTY_ERROR;
    TAOS_CHECK_GOTO(code, NULL, _failed);
  }
  conn->stream->data = conn;
  conn->connReq.data = conn;
  *pCliConn = conn;

  return code;
_failed:
  if (conn) {
    taosMemoryFree(conn->buf);
    taosMemoryFree(conn->stream);
    destroyCliConnQTable(conn);
    taosHashCleanup(conn->pQTable);
    transDestroyBuffer(&conn->readBuf);
    transQueueDestroy(&conn->reqsToSend);
    transQueueDestroy(&conn->reqsSentOut);
    saslConnCleanup(conn->saslConn);
    conn->saslConn = NULL;

    taosMemoryFree(conn->dstAddr);
    taosMemoryFree(conn->ipStr);
  }
  tError("failed to create conn, code:%d", code);
  taosMemoryFree(conn);
  return code;
}

static void cliDestroyAllQidFromThrd(SCliConn* conn) {
  int32_t   code = 0;
  SCliThrd* pThrd = conn->hostThrd;

  void* pIter = taosHashIterate(conn->pQTable, NULL);
  while (pIter != NULL) {
    int64_t* qid = taosHashGetKey(pIter, NULL);

    code = taosHashRemove(pThrd->pIdConnTable, qid, sizeof(*qid));
    if (code != 0) {
      tDebug("%s conn:%p, failed to remove state %" PRId64 " since %s", CONN_GET_INST_LABEL(conn), conn, *qid,
             tstrerror(code));
    } else {
      tDebug("%s conn:%p, destroy sid:%" PRId64, CONN_GET_INST_LABEL(conn), conn, *qid);
    }

    STransCtx* ctx = pIter;
    transCtxCleanup(ctx);

    if (diagQidOn()) {
      diagEvPut(*qid, 8);
      tWarn("%s conn:%p, conn-destroy removes sid:%" PRId64 ", pending:%d (thrd)", CONN_GET_INST_LABEL(conn), conn,
            *qid, diagQidPendingCount(*qid));
    }
    diagQidTombAdd(*qid);
    transReleaseExHandle(transGetRefMgt(), *qid);
    transRemoveExHandle(transGetRefMgt(), *qid);

    pIter = taosHashIterate(conn->pQTable, pIter);
  }
  taosHashCleanup(conn->pQTable);
  conn->pQTable = NULL;
}
static void cliDestroyConn(SCliConn* conn, bool clear) { cliDestroyConnImpl(conn); }
static void cliDestroy(uv_handle_t* handle) {
  int32_t code = 0;
  if (uv_handle_get_type(handle) != UV_TCP || handle->data == NULL) {
    return;
  }
  SCliConn* conn = handle->data;
  SCliThrd* pThrd = conn->hostThrd;
  cliResetConnTimer(conn);

  tDebug("%s conn:%p, try to destroy", CONN_GET_INST_LABEL(conn), conn);

  code = destroyAllReqs(conn);
  if (code != 0) {
    tDebug("%s conn:%p, failed to all reqs since %s", CONN_GET_INST_LABEL(conn), conn, tstrerror(code));
  }

  conn->forceDelFromHeap = 1;
  code = delConnFromHeapCache(pThrd->connHeapCache, conn);
  if (code != 0) {
    tDebug("%s conn:%p, failed to del conn from heapcach since %s", CONN_GET_INST_LABEL(conn), conn, tstrerror(code));
  }

  taosMemoryFree(conn->dstAddr);
  taosMemoryFree(conn->stream);
  taosMemoryFree(conn->ipStr);
  cliDestroyAllQidFromThrd(conn);

  if (conn->pInitUserReq) {
    taosMemoryFree(conn->pInitUserReq);
    conn->pInitUserReq = NULL;
  }

  if (conn->pTls) sslDestroy(conn->pTls);

  if (conn->saslConn) saslConnCleanup(conn->saslConn);

  taosMemoryFree(conn->buf);
  destroyWQ(&conn->wq);

  transDestroyBuffer(&conn->readBuf);

  tTrace("%s conn:%p, destroy successfully", CONN_GET_INST_LABEL(conn), conn);

  taosMemoryFree(conn);
}

static FORCE_INLINE bool filterAllReq(void* e, void* arg) { return 1; }

static void notifyAndDestroyReq(SCliConn* pConn, SCliReq* pReq, int32_t code) {
  SCliThrd* pThrd = pConn->hostThrd;
  STrans*   pInst = pThrd->pInst;

  SReqCtx*  pCtx = pReq ? pReq->ctx : NULL;
  STransMsg resp = {0};
  resp.code = (pConn->connnected ? TSDB_CODE_RPC_BROKEN_LINK : TSDB_CODE_RPC_NETWORK_UNAVAIL);
  if (code != 0) {
    resp.code = code;
  }

  resp.msgType = pReq ? pReq->msg.msgType + 1 : 0;
  resp.info.cliVer = pInst->compatibilityVer;
  resp.info.ahandle = pCtx ? pCtx->ahandle : 0;
  resp.info.handle = pReq->msg.info.handle;
  if (pReq) {
    resp.info.traceId = pReq->msg.info.traceId;
  }

  STraceId* trace = &resp.info.traceId;
  tDebug("%s conn:%p, notify user and destroy msg %s since %s", CONN_GET_INST_LABEL(pConn), pConn,
         TMSG_INFO(pReq->msg.msgType), tstrerror(resp.code));

  // handle noresp and inter manage msg
  if (pCtx == NULL || REQUEST_NO_RESP(&pReq->msg)) {
    tDebug("%s conn:%p, destroy %s msg directly since %s", CONN_GET_INST_LABEL(pConn), pConn,
           TMSG_INFO(pReq->msg.msgType), tstrerror(resp.code));
    destroyReq(pReq);
    return;
  }

  pReq->seq = 0;
  code = cliNotifyCb(pConn, pReq, &resp);
  if (code == TSDB_CODE_RPC_ASYNC_IN_PROCESS) {
    return;
  } else {
    // already notify user
    destroyReq(pReq);
  }
}

static FORCE_INLINE void destroyReqInQueue(SCliConn* conn, queue* set, int32_t code) {
  while (!QUEUE_IS_EMPTY(set)) {
    queue* el = QUEUE_HEAD(set);
    QUEUE_REMOVE(el);

    SCliReq* pReq = QUEUE_DATA(el, SCliReq, q);
    removeReqFromSendQ(pReq);
    notifyAndDestroyReq(conn, pReq, code);
  }
}
static FORCE_INLINE int32_t destroyAllReqs(SCliConn* conn) {
  int32_t   code = 0;
  SCliThrd* pThrd = conn->hostThrd;
  STrans*   pInst = pThrd->pInst;
  queue     set;
  QUEUE_INIT(&set);
  // TODO
  // 1. from qId from thread table
  // 2. not itera to all reqs
  transQueueRemoveByFilter(&conn->reqsSentOut, filterAllReq, NULL, &set, -1);
  transQueueRemoveByFilter(&conn->reqsToSend, filterAllReq, NULL, &set, -1);

  destroyReqInQueue(conn, &set, 0);
  return 0;
}
static void cliDestroyConnImpl(SCliConn* conn) {
  int32_t   code = 0;
  SCliThrd* pThrd = conn->hostThrd;
  STrans*   pInst = pThrd->pInst;

  cliResetConnTimer(conn);
  code = destroyAllReqs(conn);
  if (code != 0) {
    tError("%s conn:%p, failed to destroy all reqs on conn since %s", CONN_GET_INST_LABEL(conn), conn, tstrerror(code));
  }

  cliDestroyAllQidFromThrd(conn);
  if (pThrd->quit == false && conn->list) {
    QUEUE_REMOVE(&conn->q);
    conn->list->totalSize -= 1;
    conn->list = NULL;
  }

  if (conn->task != NULL) {
    transDQCancel(((SCliThrd*)conn->hostThrd)->timeoutQueue, conn->task);
    conn->task = NULL;
  }
  conn->forceDelFromHeap = 1;
  code = delConnFromHeapCache(pThrd->connHeapCache, conn);
  if (code != 0) {
    tError("%s conn:%p, failed to del conn from heapcach since %s", CONN_GET_INST_LABEL(conn), conn, tstrerror(code));
  }

  if (conn->registered) {
    int8_t ref = transGetRefCount(conn);
    if (ref == 0 && !uv_is_closing((uv_handle_t*)conn->stream)) {
      //      tTrace("%s conn:%p, fd %d,%d,%d,%p uv_closed", CONN_GET_INST_LABEL(conn), conn, conn->stream->u.fd,
      //             conn->stream->io_watcher.fd, conn->stream->accepted_fd, conn->stream->queued_fds);
      uv_close((uv_handle_t*)conn->stream, cliDestroy);
    }
  }
}

bool filterToRmReq(void* h, void* arg) {
  queue*   el = h;
  SCliReq* pReq = QUEUE_DATA(el, SCliReq, q);
  if (pReq->sent == 1 && pReq->inSendQ == 0 && REQUEST_NO_RESP(&pReq->msg)) {
    removeReqFromSendQ(pReq);
    return true;
  }
  return false;
}
static void cliConnRmReqs(SCliConn* conn) {
  queue set;
  QUEUE_INIT(&set);

  transQueueRemoveByFilter(&conn->reqsSentOut, filterToRmReq, NULL, &set, -1);
  while (!QUEUE_IS_EMPTY(&set)) {
    queue* el = QUEUE_HEAD(&set);
    QUEUE_REMOVE(el);
    SCliReq* pReq = QUEUE_DATA(el, SCliReq, q);
    destroyReq(pReq);
  }
  return;
}

static void cliSendCbSSL(uv_write_t* req, int status) {
  int32_t   code = 0;
  int32_t   lino = 0;
  SCliConn* pConn = req->data;
  SCliThrd* pThrd = pConn->hostThrd;
  STrans*   pInst = pThrd->pInst;

  if (status != 0) {
    tDebug("%s conn:%p, failed to send msg since %s", CONN_GET_INST_LABEL(pConn), pConn, uv_err_name(status));
    code = TSDB_CODE_THIRDPARTY_ERROR;
    TAOS_CHECK_GOTO(code, &lino, _error);
  }

  tDebug("%s conn:%p, send ssl msg successfully", CONN_GET_INST_LABEL(pConn), pConn);
  if (!sslIsInited(pConn->pTls)) {
    tDebug("%s conn:%p, ssl not inited, skip send msg", CONN_GET_INST_LABEL(pConn), pConn);
    goto _error;
  }
  // if (!SSL_is_init_finished(pTls->ssl)) {
  //   tDebug("%s conn:%p, ssl not init finished, skip send msg", CONN_GET_INST_LABEL(pConn), pConn);
  //   return;
  // }

  code = cliBatchSend(pConn, 1);
  TAOS_CHECK_GOTO(code, &lino, _error);

_error:
  if (code != 0) {
    tDebug("%s conn:%p, failed to send msg since %s", CONN_GET_INST_LABEL(pConn), pConn, tstrerror(code));
    TAOS_UNUSED(transUnrefCliHandle(pConn));
  }
  taosMemFree(req);

  return;
}
static int32_t cliConnStartRead(SCliConn* conn) {
  int32_t code = 0;
  if (conn->readerStart == 1) {
    return code;
  }

  void (*pRecvAllocCb)(uv_handle_t * handle, size_t suggested_size, uv_buf_t * buf) = NULL;
  void (*pRecvCb)(uv_stream_t * handle, ssize_t nread, const uv_buf_t* buf) = NULL;

  if (conn->enableSSL) {
    pRecvAllocCb = cliAllocRecvBufferCbSSL;
    pRecvCb = cliRecvCbSSL;
  } else {
    pRecvAllocCb = cliAllocRecvBufferCb;
    pRecvCb = cliRecvCb;
  }

  code = uv_read_start((uv_stream_t*)conn->stream, pRecvAllocCb, pRecvCb);
  if (code != 0) {
    tDebug("%s conn:%p, failed to start read since %s", CONN_GET_INST_LABEL(conn), conn, tstrerror(code));
    return code;
  }
  conn->readerStart = 1;

  return code;
}
static void cliBatchSendCb(uv_write_t* req, int status) {
  int32_t        code = 0;
  SWReqsWrapper* wrapper = (SWReqsWrapper*)req->data;
  SCliConn*      conn = wrapper->arg;

  SCliThrd* pThrd = conn->hostThrd;
  STrans*   pInst = pThrd->pInst;

  if (conn->enableSSL) {
    sslBufferUnref(&conn->pTls->sendBuf);
  }
  while (!QUEUE_IS_EMPTY(&wrapper->node)) {
    queue*   h = QUEUE_HEAD(&wrapper->node);
    SCliReq* pReq = QUEUE_DATA(h, SCliReq, sendQ);
    removeReqFromSendQ(pReq);
  }
  freeWReqToWQ(&conn->wq, wrapper);

  int32_t ref = transUnrefCliHandle(conn);
  if (ref <= 0) {
    return;
  }

  cliConnRmReqs(conn);
  if (status != 0) {
    /* The write itself failed asynchronously. The batch was already moved into reqsSentOut when
     * it was built, and nothing will ever answer those requests: answer them here, or a consumer
     * keeping fetches in flight waits for one of them forever. */
    tDebug("%s conn:%p, failed to send  msg since %s", CONN_GET_INST_LABEL(conn), conn, uv_err_name(status));
    conn->broken = true;
    cliFailAllReqs(conn, TSDB_CODE_RPC_BROKEN_LINK);
    TAOS_UNUSED(transUnrefCliHandle(conn));
    return;
  }

  cliConnMayUpdateTimer(conn, pInst->readTimeout * 1000);
  code = cliConnStartRead(conn);
  if (code != 0) {
    tDebug("%s conn:%p, failed to start read since %s", CONN_GET_INST_LABEL(conn), conn, tstrerror(code));
    TAOS_UNUSED(transUnrefCliHandle(conn));
  }

  if (!cliMayRecycleConn(conn)) {
    code = cliBatchSend(conn, 1);
    if (code != 0) {
      tDebug("%s conn:%p, failed to send msg since %s", CONN_GET_INST_LABEL(conn), conn, tstrerror(code));
      TAOS_UNUSED(transUnrefCliHandle(conn));
    }
  }
}
bool cliConnMayAddUserInfo(SCliConn* pConn, STransMsgHead** ppHead, int32_t* msgLen) {
  int32_t   code = 0;
  SCliThrd* pThrd = pConn->hostThrd;
  STrans*   pInst = pThrd->pInst;
  if (pConn->userInited == 1) {
    return false;
  }
  STransMsgHead* pHead = *ppHead;
  int32_t        len = *msgLen;
  char*          oriMsg = NULL;
  int32_t        oriLen = 0;

  int32_t offset = sizeof(pInst->user);
  char*   pUser = pInst->user;
  if (pHead->isToken) {
    offset = sizeof(pInst->identifier);
    pUser = pInst->identifier;
  }

  if (pHead->comp == 1) {
    // TD-SEC-2026-045: this buffer was compressed in place by cliBatchSend, which does not
    // update pReq->contLen, so the caller-passed len may still be the stale uncompressed size
    // when a broken connection is retried on a new one. The header-declared msgLen is the
    // authoritative frame length here; the wire-facing read paths keep the strict
    // declared-vs-actual validation in transValidateCompMsg.
    int32_t msgLen = ntohl(pHead->msgLen);
    code = transDecompressMsgExt((char*)(pHead), msgLen, &oriMsg, &oriLen);
    if (code < 0) {
      tError("failed to decompress since %s", tstrerror(code));
      return false;
    } else {
      tDebug("decompress msg and resent, compress size %d, raw size %d", msgLen, oriLen);
    }

    pHead = (STransMsgHead*)oriMsg;
    len = oriLen;
  }

  STransMsgHead* tHead = taosMemoryCalloc(1, len + offset);
  if (tHead == NULL) {
    if (oriMsg != NULL) {
      taosMemoryFree(oriMsg);
    }
    return false;
  }

  memcpy((char*)tHead, (char*)pHead, TRANS_MSG_OVERHEAD);
  memcpy((char*)tHead + TRANS_MSG_OVERHEAD, pUser, offset);

  memcpy((char*)tHead + TRANS_MSG_OVERHEAD + offset, (char*)pHead + TRANS_MSG_OVERHEAD, len - TRANS_MSG_OVERHEAD);

  tHead->withUserInfo = 1;
  *ppHead = tHead;
  *msgLen = len + offset;

  pConn->pInitUserReq = tHead;
  pConn->userInited = 1;
  if (oriMsg != NULL) {
    taosMemoryFree(oriMsg);
  }
  return true;
}

/* A request that was taken for sending but never made it onto the wire (write setup failed) must
 * be answered, not left in reqsSentOut: nothing else will ever reply for it, and a consumer that
 * keeps a fetch in flight would wait for it forever. */
static void cliFailUnsentReq(SCliConn* pConn, SCliReq* pReq) {
  int64_t qId = pReq->msg.info.qId;
  queue   set;
  QUEUE_INIT(&set);
  transQueueRemoveByFilter(&pConn->reqsSentOut, filterByQid, &qId, &set, -1);
  transQueueRemoveByFilter(&pConn->reqsToSend, filterByQid, &qId, &set, -1);
  removeReqFromSendQ(pReq);
  destroyReqInQueue(pConn, &set, TSDB_CODE_RPC_NETWORK_UNAVAIL);
}

int32_t cliBatchSend(SCliConn* pConn, int8_t direct) {
  int32_t   code = 0;
  SCliThrd* pThrd = pConn->hostThrd;
  STrans*   pInst = pThrd->pInst;

  if (pConn->broken) {
    return 0;
  }

  if (pConn->connnected != 1) {
    return 0;
  }

  if (pConn->sslConnected == 0 && pConn->enableSSL) {
    pConn->sslConnected = sslIsInited(pConn->pTls);
    if (pConn->sslConnected == 0) {
      tDebug("%s conn:%p, ssl not inited, skip send msg", CONN_GET_INST_LABEL(pConn), pConn);
      return 0;
    }
  }

  if (pConn->saslConn && !saslAuthIsInited(pConn->saslConn)) {
    tDebug("%s conn:%p, sasl auth not completed, skip send msg", CONN_GET_INST_LABEL(pConn), pConn);
    return 0;
  }

  if (!direct) {
    if (pConn->inThreadSendq) {
      return 0;
    }
    QUEUE_PUSH(&pThrd->batchSendSet, &pConn->batchSendq);
    pConn->inThreadSendq = 1;
    tTrace("%s conn:%p, batch send later", pInst->label, pConn);
    return 0;
  }

  int32_t size = transQueueSize(&pConn->reqsToSend);

  int32_t totalLen = 0;
  if (size == 0) {
    tTrace("%s conn:%p, msg is sent", pInst->label, pConn);
    return 0;
  }
  uv_buf_t* wb = NULL;
  if (pConn->bufSize < size) {
    uv_buf_t* twb = (uv_buf_t*)taosMemoryRealloc(pConn->buf, size * sizeof(uv_buf_t));
    if (twb == NULL) {
      return TSDB_CODE_OUT_OF_MEMORY;
    }
    pConn->buf = twb;
    pConn->bufSize = size;
  }

  wb = pConn->buf;

  int     j = 0;
  int32_t batchLimit = 64;

  queue reqToSend;
  QUEUE_INIT(&reqToSend);

  while (!transQueueEmpty(&pConn->reqsToSend)) {
    queue*   h = transQueuePop(&pConn->reqsToSend);
    SCliReq* pCliMsg = QUEUE_DATA(h, SCliReq, q);
    SReqCtx* pCtx = pCliMsg->ctx;
    pConn->seq++;

    STransMsg* pReq = (STransMsg*)(&pCliMsg->msg);
    if (pReq->pCont == 0) {
      pReq->pCont = (void*)rpcMallocCont(0);
      if (pReq->pCont == NULL) {
        return terrno;
      }
      pReq->contLen = 0;
    }

    STransMsgHead* pHead = transHeadFromCont(pReq->pCont);
    int32_t        msgLen = transMsgLenFromCont(pReq->contLen);

    if (pInst->isToken) {
      pHead->isToken = 1;
    }
    char*   content = pReq->pCont;
    int32_t contLen = pReq->contLen;
    if (cliConnMayAddUserInfo(pConn, &pHead, &msgLen)) {
      content = transContFromHead(pHead);
      contLen = transContLenFromMsg(msgLen);
    } else {
      if (pConn->userInited == 0) {
        return terrno;
      }
    }
    if (pHead->comp == 0) {
      pHead->noResp = REQUEST_NO_RESP(pReq) ? 1 : 0;
      pHead->msgType = pReq->msgType;
      pHead->msgLen = (int32_t)htonl((uint32_t)msgLen);
      pHead->traceId = pReq->info.traceId;
      pHead->version = TRANS_VER;
      pHead->compatibilityVer = htonl(pInst->compatibilityVer);
      if (pInst->isToken) {
        pHead->isToken = 1;
      }
    }

    pHead->timestamp = taosHton64(pCliMsg->st);
    pHead->seqNum = taosHton64(pConn->seq);
    pHead->qid = taosHton64(pReq->info.qId);

    if (pHead->comp == 0) {
      if (pInst->compressSize != -1 && pInst->compressSize < contLen) {
        msgLen = transCompressMsg(content, contLen) + sizeof(STransMsgHead);
        pHead->msgLen = (int32_t)htonl((uint32_t)msgLen);
      }
    } else {
      msgLen = (int32_t)ntohl((uint32_t)(pHead->msgLen));
    }
    wb[j++] = uv_buf_init((char*)pHead, msgLen);

    TAOS_UNUSED(transDoCrc((char*)pHead, msgLen));
    totalLen += msgLen;

    pCliMsg->seq = pConn->seq;
    pCliMsg->sent = 1;

    STraceId* trace = &pCliMsg->msg.info.traceId;
    tGDebug("%s conn:%p, %s is sent to %s, local info:%s, seq:%" PRId64 ", sid:%" PRId64, CONN_GET_INST_LABEL(pConn),
            pConn, TMSG_INFO(pReq->msgType), pConn->dst, pConn->src, pConn->seq, pReq->info.qId);

    transQueuePush(&pConn->reqsSentOut, &pCliMsg->q);
    QUEUE_INIT(&pCliMsg->sendQ);
    QUEUE_PUSH(&reqToSend, &pCliMsg->sendQ);

    pCliMsg->inSendQ = 1;
    if (j >= batchLimit) {
      break;
    }
  }
  transRefCliHandle(pConn);
  uv_write_t* req = allocWReqFromWQ(&pConn->wq, pConn);

  if (req == NULL) {
    tError("%s conn:%p, failed to send msg since %s", CONN_GET_INST_LABEL(pConn), pConn, tstrerror(terrno));
    while (!QUEUE_IS_EMPTY(&reqToSend)) {
      queue*   h = QUEUE_HEAD(&reqToSend);
      SCliReq* pCliMsg = QUEUE_DATA(h, SCliReq, sendQ);
      cliFailUnsentReq(pConn, pCliMsg);
    }

    TAOS_UNUSED(transUnrefCliHandle(pConn));
    return terrno;
  }

  SWReqsWrapper* pWreq = req->data;

  QUEUE_MOVE(&reqToSend, &pWreq->node);
  tTrace("%s conn:%p, start to send msg, batch size:%d, len:%d", CONN_GET_INST_LABEL(pConn), pConn, j, totalLen);

  if (pConn->enableSSL == 0) {
    int32_t ret = uv_write(req, (uv_stream_t*)pConn->stream, wb, j, cliBatchSendCb);
    if (ret != 0) {
      tError("%s conn:%p, failed to send msg since %s", CONN_GET_INST_LABEL(pConn), pConn, uv_err_name(ret));
      code = TSDB_CODE_THIRDPARTY_ERROR;
    }
  } else {
    code = sslWrite(pConn->pTls, pConn->stream, req, wb, j, cliBatchSendCb);
  }

  if (code != 0) {
    while (!QUEUE_IS_EMPTY(&pWreq->node)) {
      queue*   h = QUEUE_HEAD(&pWreq->node);
      SCliReq* pCliMsg = QUEUE_DATA(h, SCliReq, sendQ);
      cliFailUnsentReq(pConn, pCliMsg);
    }

    freeWReqToWQ(&pConn->wq, req->data);
    TAOS_UNUSED(transUnrefCliHandle(pConn));
  }

  return code;
}

int32_t cliSendReq(SCliConn* pConn, SCliReq* pCliMsg) {
  transQueuePush(&pConn->reqsToSend, &pCliMsg->q);

  return cliBatchSend(pConn, pCliMsg->inRetry);
}

int32_t cliBuildSockByIpType(SIpAddr* ipAddr, struct sockaddr* addr) {
  if (ipAddr->type == 0) {
    struct sockaddr_in* addr4 = (struct sockaddr_in*)addr;
    addr4->sin_family = AF_INET;
    addr4->sin_port = htons(ipAddr->port);
    addr4->sin_addr.s_addr = inet_addr(ipAddr->ipv4);
  } else {
    struct sockaddr_in6* addr6 = (struct sockaddr_in6*)addr;
    addr6->sin6_family = AF_INET6;
    addr6->sin6_port = htons(ipAddr->port);
    int32_t ret = inet_pton(AF_INET6, ipAddr->ipv6, &addr6->sin6_addr);
    if (ret <= 0) {
      tError("failed to convert ipv6 %s to binary since %s", ipAddr->ipv6, strerror(errno));
      return TSDB_CODE_INVALID_PARA;
    }
  }
  return 0;
}
static int32_t cliDoConn(SCliThrd* pThrd, SCliConn* conn) {
  int32_t lino = 0;
  STrans* pInst = pThrd->pInst;
  int8_t  type = 0;

  struct sockaddr_storage addr;
  SIpAddr                 ipaddr;

  int32_t code = cliGetIpFromFqdnCache(pThrd->fqdn2ipCache, conn->ipStr, &ipaddr, pInst->ipv6);
  TAOS_CHECK_GOTO(code, &lino, _exception1);

  ipaddr.port = conn->port;
  type = ipaddr.type;

  code = cliBuildSockByIpType(&ipaddr, (struct sockaddr*)&addr);
  TAOS_CHECK_GOTO(code, &lino, _exception1);

  tTrace("%s conn:%p, try to connect to %s", pInst->label, conn, conn->dstAddr);

  int32_t fd = taosCreateSocketWithTimeout(TRANS_CONN_TIMEOUT * 10, type);
  if (fd < 0) {
    TAOS_CHECK_GOTO(terrno, &lino, _exception1);
  }

  tTrace("%s conn:%p, fd %d opened", pInst->label, conn, fd);

  int ret = uv_tcp_open((uv_tcp_t*)conn->stream, fd);
  if (ret != 0) {
    tError("%s conn:%p, failed to set stream since %s", transLabel(pInst), conn, uv_err_name(ret));
    TAOS_CHECK_GOTO(TSDB_CODE_THIRDPARTY_ERROR, &lino, _exception1);
  }
  ret = transSetConnOption((uv_tcp_t*)conn->stream, 20);
  if (ret != 0) {
    tError("%s conn:%p, failed to set socket opt since %s", transLabel(pInst), conn, uv_err_name(ret));
    TAOS_CHECK_GOTO(TSDB_CODE_THIRDPARTY_ERROR, &lino, _exception1);
    return code;
  }

  transRefCliHandle(conn);

  conn->list = taosHashGet((SHashObj*)pThrd->pool, conn->dstAddr, strlen(conn->dstAddr));
  if (conn->list != NULL) {
    conn->list->totalSize += 1;
  }

  if (pThrd->pInst->enableSSL) {
    SSslCtx* pTlsCtx = NULL;
    code = transTlsCxtMgtGet(pInst->pTlsMgt, &pTlsCtx);
    TAOS_CHECK_GOTO(code, &lino, _exception1);

    // transTlsCxtRef(pTlsCtx);

    code = sslInit(pTlsCtx, &conn->pTls);
    TAOS_CHECK_GOTO(code, &lino, _exception1);

    conn->pTls->writeCb = cliSendCbSSL;
    conn->pTls->readCb = cliRecvCbSSL;
    conn->pTls->pStream = conn->stream;
    conn->pTls->pConn = conn;

    TAOS_CHECK_GOTO(code, &lino, _exception1);

    conn->enableSSL = 1;
  }

  ret = uv_tcp_connect(&conn->connReq, (uv_tcp_t*)(conn->stream), (const struct sockaddr*)&addr, cliConnCb);
  if (ret != 0) {
    tError("failed connect to %s since %s", conn->dstAddr, uv_err_name(ret));
    cliMayUpdateFqdnCache(pThrd->fqdn2ipCache, conn->dstAddr);
    TAOS_CHECK_GOTO(TSDB_CODE_THIRDPARTY_ERROR, &lino, _exception1);
  }

  conn->registered = 1;
  transRefCliHandle(conn);
  ret = uv_timer_start(conn->timer, cliConnTimeout, TRANS_CONN_TIMEOUT, 0);
  if (ret != 0) {
    tError("%s conn:%p, failed to start timer since %s", transLabel(pInst), conn, uv_err_name(ret));
    TAOS_CHECK_GOTO(TSDB_CODE_THIRDPARTY_ERROR, &lino, _exception2);
  }
  return TSDB_CODE_RPC_ASYNC_IN_PROCESS;

_exception1:
  tError("%s conn:%p, failed to do connect since %s", transLabel(pInst), conn, tstrerror(code));
  cliDestroyConn(conn, true);
  return code;

_exception2:
  TAOS_UNUSED(transUnrefCliHandle(conn));
  tError("%s conn:%p, failed to do connect since %s", transLabel(pInst), conn, tstrerror(code));
  return code;
}

int32_t cliConnSetSockInfo(SCliConn* pConn) {
  struct sockaddr_storage peername, sockname;
  int                     addrlen = sizeof(peername);

  int32_t code = uv_tcp_getpeername((uv_tcp_t*)pConn->stream, (struct sockaddr*)&peername, &addrlen);
  if (code != 0) {
    tWarn("failed to get perrname since %s", uv_err_name(code));
    code = TSDB_CODE_THIRDPARTY_ERROR;
    return code;
  }
  transSockInfo2Str((struct sockaddr*)&peername, pConn->dst, sizeof(pConn->dst));

  addrlen = sizeof(sockname);
  code = uv_tcp_getsockname((uv_tcp_t*)pConn->stream, (struct sockaddr*)&sockname, &addrlen);
  if (code != 0) {
    tWarn("failed to get sock name since %s", uv_err_name(code));
    code = TSDB_CODE_THIRDPARTY_ERROR;
    return code;
  }
  transSockInfo2Str((struct sockaddr*)&sockname, pConn->src, sizeof(pConn->src));
  return 0;
};

bool filteGetAll(void* q, void* arg) { return true; }

/* Fail every request still owned by a connection that will never send them: a bare return from a
 * connection callback would leave them queued with no reply and no end, and a consumer that keeps
 * a fetch in flight would wait for one of them forever. */
static void cliFailAllReqs(SCliConn* conn, int32_t code) {
  queue set;
  QUEUE_INIT(&set);
  transQueueRemoveByFilter(&conn->reqsSentOut, filterAllReq, NULL, &set, -1);
  transQueueRemoveByFilter(&conn->reqsToSend, filterAllReq, NULL, &set, -1);
  destroyReqInQueue(conn, &set, code);
}

void cliConnCb(uv_connect_t* req, int status) {
  int32_t   code = 0;
  int32_t   lino = 0;
  SCliConn* pConn = req->data;
  SCliThrd* pThrd = pConn->hostThrd;
  bool      timeout = false;

  int32_t ref = transUnrefCliHandle(pConn);
  if (ref <= 0) {
    cliFailAllReqs(pConn, TSDB_CODE_RPC_BROKEN_LINK);
    return;
  }
  if (pConn->timer == NULL) {
    timeout = true;
    cliFailAllReqs(pConn, TSDB_CODE_RPC_BROKEN_LINK);
    return;
  } else {
    cliResetConnTimer(pConn);
  }

  STUB_RAND_NETWORK_ERR(status);

  if (status != 0) {
    tError("%s conn:%p, failed to connect to %s since %s", CONN_GET_INST_LABEL(pConn), pConn, pConn->dstAddr,
           uv_strerror(status));
    cliMayUpdateFqdnCache(pThrd->fqdn2ipCache, pConn->dstAddr);
    TAOS_CHECK_GOTO(TSDB_CODE_THIRDPARTY_ERROR, &lino, _error);
  }

  pConn->connnected = 1;
  code = cliConnSetSockInfo(pConn);
  if (code != 0) {
    tDebug("%p:%p, failed to get sock info since %s", CONN_GET_INST_LABEL(pConn), pConn, tstrerror(code));
    TAOS_CHECK_GOTO(code, &lino, _error);
  }

  tTrace("%s conn:%p, connect to server successfully", CONN_GET_INST_LABEL(pConn), pConn);
  if (pConn->enableSSL) {
    code = cliConnStartRead(pConn);
    if (code != 0) {
      tDebug("%s conn:%p, failed to start read since %s", CONN_GET_INST_LABEL(pConn), pConn, tstrerror(code));
      TAOS_CHECK_GOTO(code, &lino, _error);
    }

    code = sslConnect(pConn->pTls, NULL, NULL);
    if (code != 0) {
      tDebug("%s conn:%p, failed to do ssl_connect since %s", CONN_GET_INST_LABEL(pConn), pConn, tstrerror(code));
      TAOS_CHECK_GOTO(code, &lino, _error);
    }
    return;
  }

  code = cliBatchSend(pConn, 1);
  if (code != 0) {
    tDebug("%s conn:%p, failed to get sock info since %s", CONN_GET_INST_LABEL(pConn), pConn, tstrerror(code));
    TAOS_CHECK_GOTO(code, &lino, _error);
  }

_error:
  if (code != 0) {
    TAOS_UNUSED(transUnrefCliHandle(pConn));
  }
}

static void doNotifyCb(SCliReq* pReq, SCliThrd* pThrd, int32_t code) {
  SReqCtx* pCtx = pReq->ctx;
  STrans*  pInst = pThrd->pInst;

  STransMsg resp = {0};
  resp.contLen = 0;
  resp.pCont = NULL;
  resp.code = code;
  resp.msgType = pReq->msg.msgType + 1;
  resp.info.ahandle = pReq->ctx->ahandle;
  resp.info.traceId = pReq->msg.info.traceId;
  resp.info.hasEpSet = false;
  resp.info.cliVer = pInst->compatibilityVer;
  if (pCtx->pSem != NULL) {
    if (pCtx->pRsp == NULL) {
    } else {
      memcpy((char*)pCtx->pRsp, (char*)&resp, sizeof(resp));
    }
  } else {
    pInst->cfp(pInst->parent, &resp, NULL);
  }

  destroyReq(pReq);
}
static void cliHandleQuit(SCliThrd* pThrd, SCliReq* pReq) {
  if (!transAsyncPoolIsEmpty(pThrd->asyncPool)) {
    pThrd->stopMsg = pReq;
    return;
  }
  pThrd->stopMsg = NULL;
  pThrd->quit = true;

  tDebug("cli work thread %p start to quit", pThrd);
  destroyReq(pReq);

  TAOS_UNUSED(destroyConnPool(pThrd));
  TAOS_UNUSED(uv_walk(pThrd->loop, cliWalkCb, NULL));
}
static void cliHandleRelease(SCliThrd* pThrd, SCliReq* pReq) {
  // placeholder function
  return;
}

static void cliHandleRegister(SCliThrd* pThrd, SCliReq* pReq) {
  // placeholder function
  return;
}
static void cliHandleUpdate(SCliThrd* pThrd, SCliReq* pReq) {
  SReqCtx* pCtx = pReq->ctx;
  if (pThrd->pCvtAddr != NULL) {
    taosMemoryFreeClear(pThrd->pCvtAddr);
  }
  pThrd->pCvtAddr = pCtx->pCvtAddr;
  destroyReq(pReq);
  return;
}
static void cliHandleFreeById(SCliThrd* pThrd, SCliReq* pReq) {
  // placeholder function
  return;
}
static void cliHandleReloadTlsConfig(SCliThrd* pThrd, SCliReq* pReq) {
  STrans* pInst = pThrd->pInst;

  int8_t result = transDoReloadTlsConfig(pInst->pTlsMgt, pInst->numOfThreads);
  if (result == 0) {
    tInfo("%s successfully reloaded TLS config", transLabel(pInst));
  } else {
    tDebug("%s not ready to reload TLS config", transLabel(pInst));
  }

  taosMemoryFree(pReq);
  return;
}

FORCE_INLINE int32_t cliMayCvtFqdnToIp(SReqEpSet* pEpSet, const SCvtAddr* pCvtAddr) {
  if (pEpSet == NULL || pCvtAddr == NULL) {
    return 0;
  }
  if (pCvtAddr->cvt == false) {
    if (EPSET_IS_VALID(pEpSet)) {
      return 0;
    } else {
      return TSDB_CODE_RPC_FQDN_ERROR;
    }
  }

  if (pEpSet->numOfEps == 1 && strncmp(pEpSet->eps[0].fqdn, pCvtAddr->fqdn, TSDB_FQDN_LEN) == 0) {
    memset(pEpSet->eps[0].fqdn, 0, TSDB_FQDN_LEN);
    memcpy(pEpSet->eps[0].fqdn, pCvtAddr->ip, TSDB_FQDN_LEN);
  }
  if (EPSET_IS_VALID(pEpSet)) {
    return 0;
  }
  return TSDB_CODE_RPC_FQDN_ERROR;
}

FORCE_INLINE bool cliIsEpsetUpdated(int32_t code, SReqCtx* pCtx) {
  if (code != 0) return false;

  return transReqEpsetIsEqual(pCtx->epSet, pCtx->origEpSet) ? false : true;
}

FORCE_INLINE int32_t cliBuildExceptResp(SCliThrd* pThrd, SCliReq* pReq, STransMsg* pResp) {
  if (pReq == NULL) return -1;

  STrans* pInst = pThrd->pInst;

  SReqCtx* pCtx = pReq ? pReq->ctx : NULL;
  pResp->msgType = pReq ? pReq->msg.msgType + 1 : 0;
  pResp->info.cliVer = pInst->compatibilityVer;
  pResp->info.ahandle = pCtx ? pCtx->ahandle : 0;
  if (pReq) {
    pResp->info.traceId = pReq->msg.info.traceId;
  }

  // handle noresp and inter manage msg
  if (pCtx == NULL || REQUEST_NO_RESP(&pReq->msg)) {
    return TSDB_CODE_RPC_NO_STATE;
  }
  if (pResp->code == 0) {
    pResp->code = TSDB_CODE_RPC_BROKEN_LINK;
  }

  return 0;
}

static FORCE_INLINE int32_t cliGetIpFromFqdnCache(SHashObj* cache, char* fqdn, SIpAddr* ip, int8_t enableIpv6) {
  int32_t code = 0;
  // uint32_t  addr = 0;
  size_t  len = strlen(fqdn);
  SIpAddr ipAddr = {0};

  SIpAddr* v = taosHashGet(cache, fqdn, len);
  if (v == NULL) {
    code = taosGetIpFromFqdn(tsEnableIpv6, fqdn, &ipAddr);
    if (code != 0) {
      code = TSDB_CODE_RPC_FQDN_ERROR;
      tError("ipv6Enable(%d), failed to get ip from fqdn:%s since %s", enableIpv6, fqdn, tstrerror(code));
      return code;
    }
    // when enableIpv6=1, both IPv4 and IPv6 addresses are accepted
    // taosGetIpFromFqdn uses AF_UNSPEC and returns first available address
    if ((code = taosHashPut(cache, fqdn, len, &ipAddr, sizeof(ipAddr)) != 0)) {
      return code;
    }
    *ip = ipAddr;
  } else {
    *ip = *v;
  }
  return 0;
}
static FORCE_INLINE int32_t cliUpdateFqdnCache(SHashObj* cache, char* fqdn) {
  // impl later
  SIpAddr addr = {0};
  int32_t code = taosGetIpFromFqdn(tsEnableIpv6, fqdn, &addr);
  if (code == 0) {
    size_t   len = strlen(fqdn);
    SIpAddr* v = taosHashGet(cache, fqdn, len);
    if (v != NULL) {
      if (!taosIpAddrIsEqual(v, &addr)) {
        tWarn("update ip of fqdn:%s, old:%s, new:%s", fqdn, IP_ADDR_STR(v), IP_ADDR_STR(&addr));
        code = taosHashPut(cache, fqdn, len, &addr, sizeof(addr));
      }
    } else {
      code = taosHashPut(cache, fqdn, len, &addr, sizeof(addr));
    }
  } else {
    code = TSDB_CODE_RPC_FQDN_ERROR;  // TSDB_CODE_RPC_INVALID_FQDN;
    tWarn("failed to get ip from fqdn:%s since %s", fqdn, tstrerror(code));
  }
  return code;
}

static void cliMayUpdateFqdnCache(SHashObj* cache, char* dst) {
  if (dst == NULL) return;

  int16_t i = 0, len = strlen(dst);
  for (i = len - 1; i >= 0; i--) {
    if (dst[i] == ':') break;
  }
  if (i > 0) {
    char fqdn[TSDB_FQDN_LEN + 1] = {0};
    memcpy(fqdn, dst, i);
    TAOS_UNUSED(cliUpdateFqdnCache(cache, fqdn));
  }
}

static void doFreeTimeoutMsg(void* param) {
  STaskArg* arg = param;
  SCliReq*  pReq = arg->param1;
  SCliThrd* pThrd = arg->param2;
  STrans*   pInst = pThrd->pInst;

  QUEUE_REMOVE(&pReq->q);
  STraceId* trace = &pReq->msg.info.traceId;

  tGTrace("%s msg %s cannot get available conn after timeout", pInst->label, TMSG_INFO(pReq->msg.msgType));
  doNotifyCb(pReq, pThrd, TSDB_CODE_RPC_MAX_SESSIONS);

  taosMemoryFree(arg);
}

int32_t cliHandleState_mayUpdateStateTime(SCliConn* pConn, SCliReq* pReq) {
  int64_t qid = pReq->msg.info.qId;
  if (qid > 0) {
    STransCtx* pUserCtx = taosHashGet(pConn->pQTable, &qid, sizeof(qid));
    if (pUserCtx != NULL) {
      pUserCtx->st = taosGetTimestampUs();
    }
  }
  return 0;
}
int32_t cliHandleState_mayUpdateStateCtx(SCliConn* pConn, SCliReq* pReq) {
  int32_t   code = 0;
  int64_t   qid = pReq->msg.info.qId;
  SReqCtx*  pCtx = pReq->ctx;
  SCliThrd* pThrd = pConn->hostThrd;
  if (pCtx == NULL) {
    tDebug("%s conn:%p, not need to update statue ctx, sid:%" PRId64, transLabel(pThrd->pInst), pConn, qid);
    return 0;
  }

  STransCtx* pUserCtx = taosHashGet(pConn->pQTable, &qid, sizeof(qid));
  if (pUserCtx == NULL) {
    pCtx->userCtx.st = taosGetTimestampUs();
    code = taosHashPut(pConn->pQTable, &qid, sizeof(qid), &pCtx->userCtx, sizeof(pCtx->userCtx));
    tDebug("%s conn:%p, succ to add statue ctx, sid:%" PRId64, transLabel(pThrd->pInst), pConn, qid);
  } else {
    transCtxMerge(pUserCtx, &pCtx->userCtx);
    pUserCtx->st = taosGetTimestampUs();
    tDebug("%s conn:%p, succ to update statue ctx, sid:%" PRId64, transLabel(pThrd->pInst), pConn, qid);
  }
  return 0;
}

int32_t cliMayGetStateByQid(SCliThrd* pThrd, SCliReq* pReq, SCliConn** pConn) {
  int32_t code = 0;
  int64_t qid = pReq->msg.info.qId;
  if (qid == 0) {
    return TSDB_CODE_RPC_NO_STATE;
  } else {
    SExHandle* exh = transAcquireExHandle(transGetRefMgt(), qid);
    if (exh == NULL) {
      int32_t refCnt = 0;
      int32_t refRemoved = 0;
      int32_t refState = taosQueryRefState(transGetRefMgt(), qid, &refCnt, &refRemoved);
      diagDumpRid(qid);
      tWarn("%s state-dropped: ref handle missing, msgType:%s, sid:%" PRId64
            ", refstate:%d, count:%d, removed:%d",
            transLabel(pThrd->pInst), TMSG_INFO(pReq->msg.msgType), qid, refState, refCnt, refRemoved);
      return TSDB_CODE_RPC_STATE_DROPED;
    }

    SReqState* pState = taosHashGet(pThrd->pIdConnTable, &qid, sizeof(qid));

    if (pState == NULL) {
      if (pReq->ctx == NULL) {
        tWarn("%s state-dropped: state-table missing and request has no ctx, msgType:%s, sid:%" PRId64,
              transLabel(pThrd->pInst), TMSG_INFO(pReq->msg.msgType), qid);
        transReleaseExHandle(transGetRefMgt(), qid);
        return TSDB_CODE_RPC_STATE_DROPED;
      }
      tDebug("%s conn:%p, failed to get statue, sid:%" PRId64, transLabel(pThrd->pInst), pConn, qid);
      transReleaseExHandle(transGetRefMgt(), qid);
      return TSDB_CODE_RPC_ASYNC_IN_PROCESS;
    } else {
      *pConn = pState->conn;
      tDebug("%s conn:%p, succ to get conn of statue, sid:%" PRId64, transLabel(pThrd->pInst), pConn, qid);
    }
    transReleaseExHandle(transGetRefMgt(), qid);
    return 0;
  }
}

int32_t cliHandleState_mayUpdateState(SCliConn* pConn, SCliReq* pReq) {
  SCliThrd* pThrd = pConn->hostThrd;
  int32_t   code = 0;
  int64_t   qid = pReq->msg.info.qId;
  if (qid == 0) {
    return TSDB_CODE_RPC_NO_STATE;
  }

  SReqState state = {.conn = pConn, .arg = NULL};
  code = taosHashPut(pThrd->pIdConnTable, &qid, sizeof(qid), &state, sizeof(state));
  if (code != 0) {
    tDebug("%s conn:%p, failed to statue, sid:%" PRId64 " since %s", transLabel(pThrd->pInst), pConn, qid,
           tstrerror(code));
  } else {
    tDebug("%s conn:%p, succ to add statue, sid:%" PRId64 " (1)", transLabel(pThrd->pInst), pConn, qid);
  }
  if (diagQidOn() && code == 0) {
    diagEvPut(qid, 5);
    tWarn("%s conn:%p, state add sid:%" PRId64 ", msgType:%s, msgId:0x%" PRIx64, transLabel(pThrd->pInst), pConn, qid,
          TMSG_INFO(pReq->msg.msgType), pReq->msg.info.traceId.msgId);
  }

  TAOS_UNUSED(cliHandleState_mayUpdateStateCtx(pConn, pReq));
  return code;
}
void cliHandleBatchReq(SCliThrd* pThrd, SCliReq* pReq) {
  int32_t   lino = 0;
  STransMsg resp = {0};
  cliDiagDelayReq(pReq);
  if (diagQidOn()) {
    if (pReq->diagProcessed) {
      tWarn("%s REPROCESS req sid:%" PRId64 ", msgType:%s, msgId:0x%" PRIx64, transLabel(pThrd->pInst),
            pReq->msg.info.qId, TMSG_INFO(pReq->msg.msgType), pReq->msg.info.traceId.msgId);
    }
    pReq->diagProcessed = 1;
  }
  diagQidPendingDel(pReq->msg.info.qId);
  int32_t   code = (pThrd->initCb)(pThrd, pReq, NULL);
  TAOS_CHECK_GOTO(code, &lino, _exception);

  STrans*   pInst = pThrd->pInst;
  SCliConn* pConn = NULL;
  bool      fetchReq = (pReq->msg.msgType == TDMT_SCH_FETCH || pReq->msg.msgType == TDMT_SCH_MERGE_FETCH);
  if (fetchReq) {
    /* A stream can have several fetches in flight; spreading them over the endpoint's
     * connection pool lets their responses be received and decoded in parallel. The request id
     * in the trace header is what puts the blocks back in order at the consumer, so these
     * requests deliberately opt out of the per-query connection pinning below. */
    code = cliGetFetchConn(pThrd, pReq, &pConn);
    if (code == TSDB_CODE_RPC_ASYNC_IN_PROCESS) {
      return;
    }
    TAOS_CHECK_GOTO(code, &lino, _exception);
  } else {
  code = cliMayGetStateByQid(pThrd, pReq, &pConn);
  if (code == 0) {
    TAOS_UNUSED(cliHandleState_mayUpdateStateCtx(pConn, pReq));
  } else if (code == TSDB_CODE_RPC_STATE_DROPED) {
    TAOS_CHECK_GOTO(code, &lino, _exception);
    return;
  } else if (code == TSDB_CODE_RPC_NO_STATE || code == TSDB_CODE_RPC_ASYNC_IN_PROCESS) {
    char    addr[TSDB_FQDN_LEN + 64] = {0};
    char*   ip = EPSET_GET_INUSE_IP(pReq->ctx->epSet);
    int32_t port = EPSET_GET_INUSE_PORT(pReq->ctx->epSet);
    CONN_CONSTRUCT_HASH_KEY(addr, ip, port);

    pConn = getConnFromHeapCache(pThrd->connHeapCache, addr);
    if (pConn == NULL) {
      code = cliGetOrCreateConn(pThrd, pReq, &pConn);
      if (code == TSDB_CODE_RPC_MAX_SESSIONS) {
        TAOS_CHECK_GOTO(code, &lino, _exception);
      } else if (code == TSDB_CODE_RPC_ASYNC_IN_PROCESS) {
        // do nothing, notiy
        return;
      } else if (code == 0) {
        code = addConnToHeapCache(pThrd->connHeapCache, pConn);
        if (code != 0) {
          tWarn("%s conn:%p, failed to added to heap cache since %s", pInst->label, pConn, tstrerror(code));
        }
      } else {
        if (code == TSDB_CODE_OUT_OF_MEMORY && pConn == NULL) {
          TAOS_CHECK_GOTO(code, &lino, _exception);
        }
        return;
      }
    }
    code = cliHandleState_mayUpdateState(pConn, pReq);
  }
  }
  code = cliSendReq(pConn, pReq);
  if (code != 0) {
    tWarn("%s conn:%p, failed to send req since %s", pInst->label, pConn, tstrerror(code));
    TAOS_UNUSED(transUnrefCliHandle(pConn));
  } else if (fetchReq && pConn->heap != NULL) {
    /* Put the connection back with its new in-flight count, so the next fetch sees this load
     * and the stream spreads over the pool instead of queueing behind one connection. */
    TAOS_UNUSED(transHeapBalance(pConn->heap, pConn));
  }

  tTrace("%s conn:%p, ready", pInst->label, pConn);
  return;

_exception:
  resp.code = code;
  STraceId* trace = &pReq->msg.info.traceId;
  tGWarn("%s failed to process req since %s, msgType:%s, sid:%" PRId64 ", QID:0x%" PRIx64 ":0x%" PRIx64, pInst->label,
         tstrerror(code), TMSG_INFO(pReq->msg.msgType), pReq->msg.info.qId, TRACE_GET_ROOTID(trace),
         TRACE_GET_MSGID(trace));

  code = (pThrd->notifyExceptCb)(pThrd, pReq, &resp);
  if (code != 0) {
    tWarn("%s failed to notify user since %s", pInst->label, tstrerror(code));
  }
  return;
}

void cliHandleReq(SCliThrd* pThrd, SCliReq* pReq) { return cliHandleBatchReq(pThrd, pReq); }

static void cliDoReq(queue* wq, SCliThrd* pThrd) {
  int count = 0;
  QUEUE_INIT(&pThrd->batchSendSet);

  while (!QUEUE_IS_EMPTY(wq)) {
    queue* h = QUEUE_HEAD(wq);
    QUEUE_REMOVE(h);

    SCliReq* pReq = QUEUE_DATA(h, SCliReq, q);
    if (pReq->type == Quit) {
      pThrd->stopMsg = pReq;
      continue;
    }
    (*cliAsyncHandle[pReq->type])(pThrd, pReq);
    count++;
  }
  int32_t code = 0;
  while (!QUEUE_IS_EMPTY(&pThrd->batchSendSet)) {
    queue* el = QUEUE_HEAD(&pThrd->batchSendSet);
    QUEUE_REMOVE(el);

    SCliConn* conn = QUEUE_DATA(el, SCliConn, batchSendq);
    conn->inThreadSendq = 0;
    QUEUE_INIT(&conn->batchSendq);
    int32_t before = (int32_t)transQueueSize(&conn->reqsToSend);
    code = cliBatchSend(conn, 1);
    if (code != 0) {
      tWarn("%s conn:%p, failed to send req since %s", pThrd->pInst->label, conn, tstrerror(code));
      TAOS_UNUSED(transUnrefCliHandle(conn));
    }
  }
  QUEUE_INIT(&pThrd->batchSendSet);
  if (count >= 2) {
    tTrace("cli process batch size:%d", count);
  }
}

static void cliDoBatchReq(queue* wq, SCliThrd* pThrd) { return cliDoReq(wq, pThrd); }

static void cliAsyncCb(uv_async_t* handle) {
  SAsyncItem* item = handle->data;
  SCliThrd*   pThrd = item->pThrd;
  STrans*     pInst = pThrd->pInst;

  // batch process to avoid to lock/unlock frequently
  queue wq;
  QUEUE_INIT(&wq);

  if (taosThreadMutexLock(&item->mtx) != 0) {
    tError("failed to lock mutex since %s", tstrerror(terrno));
  }

  QUEUE_MOVE(&item->qmsg, &wq);

  if (taosThreadMutexUnlock(&item->mtx) != 0) {
    tError("failed to unlock mutex since %s", tstrerror(terrno));
  }

  cliDealFunc[pInst->supportBatch](&wq, pThrd);

  if (pThrd->stopMsg != NULL) cliHandleQuit(pThrd, pThrd->stopMsg);
}

static FORCE_INLINE void removeReqFromSendQ(SCliReq* pReq) {
  if (pReq == NULL || pReq->inSendQ == 0) {
    return;
  }
  QUEUE_REMOVE(&pReq->sendQ);
  pReq->inSendQ = 0;
}

static FORCE_INLINE void destroyReq(void* arg) {
  SCliReq* pReq = arg;
  if (pReq == NULL) {
    return;
  }

  removeReqFromSendQ(pReq);
  STraceId* trace = &pReq->msg.info.traceId;
  tGTrace("free mem:%p, free ctx:%p", pReq, pReq->ctx);

  if (pReq->ctx) {
    destroyReqCtx(pReq->ctx);
  }
  transFreeMsg(pReq->msg.pCont);
  taosMemoryFree(pReq);
}
static FORCE_INLINE void destroyReqWrapper(void* arg, void* param) {
  if (arg == NULL) return;

  SCliReq*  pReq = arg;
  SCliThrd* pThrd = param;

  if (pReq->ctx != NULL && pReq->ctx->ahandle != NULL) {
    if (pReq->msg.info.notFreeAhandle == 0 && pThrd != NULL && pThrd->destroyAhandleFp != NULL) {
      (*pThrd->destroyAhandleFp)(pReq->ctx->ahandle);
    }
  }
  destroyReq(pReq);
}
static FORCE_INLINE void destroyReqAndAhanlde(void* param) {
  if (param == NULL) return;

  STaskArg* arg = param;
  SCliReq*  pReq = arg->param1;
  SCliThrd* pThrd = arg->param2;
  destroyReqWrapper(pReq, pThrd);
}

static void* cliWorkThread(void* arg) {
  char threadName[TSDB_LABEL_LEN] = {0};

  SCliThrd* pThrd = (SCliThrd*)arg;
  pThrd->pid = taosGetSelfPthreadId();

  tsEnableRandErr = true;
  TAOS_UNUSED(strtolower(threadName, pThrd->pInst->label));
  setThreadName(threadName);
  taosSetCpuAffinity(THREAD_CAT_MANAGEMENT);

  TAOS_UNUSED(uv_run(pThrd->loop, UV_RUN_DEFAULT));

  tDebug("thread quit-thread:%08" PRId64, pThrd->pid);
  return NULL;
}

void* transInitClient(SIpAddr* pAddr, char* label, int numOfThreads, void* fp, void* pInstRef) {
  int32_t  code = 0;
  SCliObj* cli = taosMemoryCalloc(1, sizeof(SCliObj));
  if (cli == NULL) {
    TAOS_CHECK_GOTO(terrno, NULL, _err);
  }

  STrans* pInst = pInstRef;
  memcpy(cli->label, label, TSDB_LABEL_LEN);
  cli->numOfThreads = numOfThreads;
  cli->pInst = pInst;

  cli->pThreadObj = (SCliThrd**)taosMemoryCalloc(cli->numOfThreads, sizeof(SCliThrd*));
  if (cli->pThreadObj == NULL) {
    TAOS_CHECK_GOTO(terrno, NULL, _err);
  }

  for (int i = 0; i < cli->numOfThreads; i++) {
    SCliThrd* pThrd = NULL;
    code = createThrdObj(pInstRef, &pThrd);
    if (code != 0) {
      goto _err;
    }

    int err = taosThreadCreate(&pThrd->thread, NULL, cliWorkThread, (void*)(pThrd));
    if (err != 0) {
      destroyThrdObj(pThrd);
      code = TAOS_SYSTEM_ERROR(ERRNO);
      TAOS_CHECK_GOTO(code, NULL, _err);
    } else {
      tDebug("success to create tranport-cli thread:%d", i);
    }
    pThrd->thrdInited = 1;
    cli->pThreadObj[i] = pThrd;
  }
  return cli;

_err:
  if (cli) {
    for (int i = 0; i < cli->numOfThreads; i++) {
      if (cli->pThreadObj[i]) {
        TAOS_UNUSED(cliSendQuit(cli->pThreadObj[i]));
        destroyThrdObj(cli->pThreadObj[i]);
      }
    }
    taosMemoryFree(cli->pThreadObj);
    taosMemoryFree(cli);
  }
  terrno = code;
  return NULL;
}
int32_t initCb(void* thrd, SCliReq* pReq, STransMsg* pResp) {
  SCliThrd* pThrd = thrd;
  if (pReq->ctx == NULL || pReq->ctx->epSet == NULL) {
    return 0;
  }
  return cliMayCvtFqdnToIp(pReq->ctx->epSet, pThrd->pCvtAddr);
}

static void freeUserCtx(SCliReq* pReq) {
  if (!pReq || !pReq->ctx) {
    return;
  }
  transCtxCleanup(&pReq->ctx->userCtx);
}

int32_t notifyExceptCb(void* thrd, SCliReq* pReq, STransMsg* pResp) {
  SCliThrd* pThrd = thrd;
  STrans*   pInst = pThrd->pInst;
  int32_t   code = cliBuildExceptResp(pThrd, pReq, pResp);
  if (code != 0) {
    freeUserCtx(pReq);
    destroyReq(pReq);
    return code;
  }
  pInst->cfp(pInst->parent, pResp, NULL);

  freeUserCtx(pReq);
  destroyReq(pReq);
  return code;
}

int32_t notfiyCb(void* thrd, SCliReq* pReq, STransMsg* pResp) {
  // impl later
  SCliThrd* pThrd = thrd;
  STrans*   pInst = pThrd->pInst;

  return 0;
}

static int32_t createThrdObj(void* trans, SCliThrd** ppThrd) {
  int32_t code = 0;
  STrans* pInst = trans;

  SCliThrd* pThrd = (SCliThrd*)taosMemoryCalloc(1, sizeof(SCliThrd));
  if (pThrd == NULL) {
    TAOS_CHECK_GOTO(terrno, NULL, _end);
  }

  QUEUE_INIT(&pThrd->msg);
  if (taosThreadMutexInit(&pThrd->msgMtx, NULL) != 0) {
    TAOS_CHECK_GOTO(terrno, NULL, _end);
  }

  pThrd->loop = (uv_loop_t*)taosMemoryMalloc(sizeof(uv_loop_t));
  if (pThrd->loop == NULL) {
    TAOS_CHECK_GOTO(terrno, NULL, _end);
  }

  code = uv_loop_init(pThrd->loop);
  if (code != 0) {
    tError("failed to init uv_loop since %s", uv_strerror(code));
    TAOS_CHECK_GOTO(TSDB_CODE_THIRDPARTY_ERROR, NULL, _end);
  }
  pThrd->loopInited = 1;

  // libuv opens /dev/null lazily on the first stream handle created on a loop.
  // Do that here so the first request served by a transport thread does not pay
  // the one-time open on its critical path.
  code = uv_tcp_init(pThrd->loop, &pThrd->emfileGuard);
  if (code != 0) {
    tError("failed to init emfile guard handle since %s", uv_strerror(code));
    TAOS_CHECK_GOTO(TSDB_CODE_THIRDPARTY_ERROR, NULL, _end);
  }
  pThrd->emfileGuardInited = 1;

  int32_t nSync = 4;
  code = transAsyncPoolCreate(pThrd->loop, nSync, pThrd, cliAsyncCb, &pThrd->asyncPool);
  if (code != 0) {
    tError("failed to init async pool since:%s", tstrerror(code));
    TAOS_CHECK_GOTO(code, NULL, _end);
  }

  int32_t timerSize = 64;
  pThrd->timerList = taosArrayInit(timerSize, sizeof(void*));
  if (pThrd->timerList == NULL) {
    code = TSDB_CODE_OUT_OF_MEMORY;
    TAOS_CHECK_GOTO(TSDB_CODE_OUT_OF_MEMORY, NULL, _end);
  }

  for (int i = 0; i < timerSize; i++) {
    uv_timer_t* timer = taosMemoryCalloc(1, sizeof(uv_timer_t));
    if (timer == NULL) {
      TAOS_CHECK_GOTO(terrno, NULL, _end);
    }
    code = uv_timer_init(pThrd->loop, timer);
    if (code != 0) {
      tError("failed to init timer since %s", uv_err_name(code));
      code = TSDB_CODE_THIRDPARTY_ERROR;
      TAOS_CHECK_GOTO(code, NULL, _end);
    }
    if (taosArrayPush(pThrd->timerList, &timer) == NULL) {
      TAOS_CHECK_GOTO(terrno, NULL, _end);
    }
  }

  pThrd->pool = createConnPool(128);
  if (pThrd->pool == NULL) {
    code = terrno;
    TAOS_CHECK_GOTO(terrno, NULL, _end);
  }
  if ((code = transDQCreate(pThrd->loop, &pThrd->delayQueue)) != 0) {
    TAOS_CHECK_GOTO(code, NULL, _end);
  }

  if ((code = transDQCreate(pThrd->loop, &pThrd->timeoutQueue)) != 0) {
    TAOS_CHECK_GOTO(code, NULL, _end);
  }

  pThrd->destroyAhandleFp = pInst->destroyFp;

  pThrd->fqdn2ipCache = taosHashInit(1024, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), true, HASH_NO_LOCK);
  if (pThrd->fqdn2ipCache == NULL) {
    TAOS_CHECK_GOTO(terrno, NULL, _end);
  }

  pThrd->connHeapCache = taosHashInit(1024, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), true, HASH_NO_LOCK);
  if (pThrd->connHeapCache == NULL) {
    TAOS_CHECK_GOTO(terrno, NULL, _end);
  }

  pThrd->pIdConnTable = taosHashInit(1024, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT), false, HASH_NO_LOCK);
  if (pThrd->pIdConnTable == NULL) {
    TAOS_CHECK_GOTO(terrno, NULL, _end);
  }

  pThrd->pQIdBuf = taosArrayInit(8, sizeof(int64_t));
  if (pThrd->pQIdBuf == NULL) {
    TAOS_CHECK_GOTO(terrno, NULL, _end);
  }

  pThrd->initCb = initCb;
  pThrd->notifyCb = notfiyCb;
  pThrd->notifyExceptCb = notifyExceptCb;

  pThrd->nextTimeout = taosGetTimestampMs() + CONN_PERSIST_TIME(pInst->idleTime);
  pThrd->pInst = trans;
  pThrd->quit = false;

  *ppThrd = pThrd;
  return code;
_end:
  destroyThrdObj(pThrd);
  return code;
}
static void destroyThrdObj(SCliThrd* pThrd) {
  if (pThrd == NULL) {
    return;
  }

  if (pThrd->thrdInited && taosThreadJoin(pThrd->thread, NULL) != 0) {
    tTrace("failed to join thread since %s", tstrerror(terrno));
  }

  // Destroy the async pool before releasing the loop so transAsyncPoolDestroy
  // always closes/drains handles on an open loop.
  if (pThrd->asyncPool) {
    TRANS_DESTROY_ASYNC_POOL_MSG(pThrd->asyncPool, SCliReq, destroyReqWrapper, (void*)pThrd);
    transAsyncPoolDestroy(pThrd->asyncPool);
    pThrd->asyncPool = NULL;
  }

  if (pThrd->loop && pThrd->loopInited) {
    if (pThrd->emfileGuardInited && !uv_is_closing((uv_handle_t*)&pThrd->emfileGuard)) {
      uv_close((uv_handle_t*)&pThrd->emfileGuard, NULL);
    }
    pThrd->emfileGuardInited = 0;
    CLI_RELEASE_UV(pThrd->loop);
  }
  TAOS_UNUSED(taosThreadMutexDestroy(&pThrd->msgMtx));

  transDQDestroy(pThrd->delayQueue, destroyReqAndAhanlde);
  transDQDestroy(pThrd->timeoutQueue, NULL);

  tDebug("thread destroy %" PRId64, pThrd->pid);
  for (int i = 0; i < taosArrayGetSize(pThrd->timerList); i++) {
    uv_timer_t* timer = taosArrayGetP(pThrd->timerList, i);
    taosMemoryFree(timer);
  }

  taosArrayDestroy(pThrd->timerList);
  taosMemoryFree(pThrd->loop);
  taosHashCleanup(pThrd->fqdn2ipCache);

  void* pIter2 = taosHashIterate(pThrd->connHeapCache, NULL);
  while (pIter2 != NULL) {
    SHeap* heap = (SHeap*)(pIter2);
    transHeapDestroy(heap);
    pIter2 = (void*)taosHashIterate(pThrd->connHeapCache, pIter2);
  }
  taosHashCleanup(pThrd->connHeapCache);

  taosHashCleanup(pThrd->pIdConnTable);

  taosMemoryFree(pThrd->pCvtAddr);
  taosArrayDestroy(pThrd->pQIdBuf);

  taosMemoryFree(pThrd);
}

static FORCE_INLINE void destroyReqCtx(SReqCtx* ctx) {
  if (ctx) {
    taosMemoryFree(ctx->epSet);
    taosMemoryFree(ctx->origEpSet);
    taosMemoryFree(ctx);
  }
}

int32_t cliSendQuit(SCliThrd* thrd) {
  // cli can stop gracefully
  int32_t  code = 0;
  SCliReq* msg = taosMemoryCalloc(1, sizeof(SCliReq));
  if (msg == NULL) {
    return terrno;
  }

  msg->type = Quit;
  if ((code = transAsyncSend(thrd->asyncPool, &msg->q)) != 0) {
    code = (code == TSDB_CODE_RPC_ASYNC_MODULE_QUIT ? TSDB_CODE_RPC_MODULE_QUIT : code);
    taosMemoryFree(msg);
    return code;
  }

  atomic_store_8(&thrd->asyncPool->stop, 1);
  return 0;
}
void cliWalkCb(uv_handle_t* handle, void* arg) {
  TAOS_UNUSED(arg);

  if (!uv_is_closing(handle)) {
    uv_handle_type type = uv_handle_get_type(handle);
    if (type == UV_TIMER) {
      TAOS_UNUSED(uv_timer_stop((uv_timer_t*)handle));
    } else if (type == UV_TCP || type == UV_NAMED_PIPE || type == UV_TTY) {
      TAOS_UNUSED(uv_read_stop((uv_stream_t*)handle));
    }
    TAOS_UNUSED(uv_close(handle, cliDestroy));
  }
}

FORCE_INLINE int cliRBChoseIdx(STrans* pInst) {
  int32_t index = pInst->index;
  if (pInst->numOfThreads == 0) {
    return -1;
  }
  /*
   * no lock, and to avoid CPU load imbalance, set limit pInst->numOfThreads * 2000;
   */
  if (pInst->index++ >= pInst->numOfThreads * 2000) {
    pInst->index = 0;
  }
  return index % pInst->numOfThreads;
}
static FORCE_INLINE void doDelayTask(void* param) {
  STaskArg* arg = param;

  if (arg && arg->param1) {
    SCliReq* pReq = arg->param1;
    pReq->inRetry = 1;
  }
  cliHandleReq((SCliThrd*)arg->param2, (SCliReq*)arg->param1);
  taosMemoryFree(arg);
}

static FORCE_INLINE void doCloseIdleConn(void* param) {
  STaskArg* arg = param;
  SCliConn* conn = arg->param1;
  tDebug("%s conn:%p, idle, close it", CONN_GET_INST_LABEL(conn), conn);
  conn->task = NULL;
  taosMemoryFree(arg);

  int32_t ref = transUnrefCliHandle(conn);
  if (ref <= 0) {
    return;
  }
}
static FORCE_INLINE void cliPerfLog_schedMsg(SCliReq* pReq, char* label) {
  int32_t code = 0;
  if (!(rpcDebugFlag & DEBUG_DEBUG)) {
    return;
  }
  SReqCtx*  pCtx = pReq->ctx;
  STraceId* trace = &pReq->msg.info.traceId;
  char      tbuf[512] = {0};

  code = epsetToStr((SEpSet*)pCtx->epSet, tbuf, tListLen(tbuf));
  if (code != 0) {
    tWarn("failed to debug epset since %s", tstrerror(code));
    return;
  }

  tGTrace("%s retry on next node,use:%s, step:%d,timeout:%" PRId64, label, tbuf, pCtx->retryStep,
          pCtx->retryNextInterval);
  return;
}
static FORCE_INLINE void cliPerfLog_epset(SCliConn* pConn, SCliReq* pReq) {
  int32_t code = 0;
  if (!(rpcDebugFlag & DEBUG_TRACE)) {
    return;
  }
  SReqCtx* pCtx = pReq->ctx;

  char tbuf[512] = {0};

  code = epsetToStr((SEpSet*)pCtx->epSet, tbuf, tListLen(tbuf));
  if (code != 0) {
    tWarn("failed to debug epset since %s", tstrerror(code));
    return;
  }
  tTrace("%s conn:%p, extract epset from msg", CONN_GET_INST_LABEL(pConn), pConn);
  return;
}

static FORCE_INLINE int32_t cliSchedMsgToNextNode(SCliReq* pReq, SCliThrd* pThrd) {
  STrans*  pInst = pThrd->pInst;
  SReqCtx* pCtx = pReq->ctx;
  cliPerfLog_schedMsg(pReq, transLabel(pThrd->pInst));

  STaskArg* arg = taosMemoryMalloc(sizeof(STaskArg));
  if (arg == NULL) {
    return TSDB_CODE_OUT_OF_MEMORY;
  }
  arg->param1 = pReq;
  arg->param2 = pThrd;

  SDelayTask* pTask = transDQSched(pThrd->delayQueue, doDelayTask, arg, pCtx->retryNextInterval);
  if (pTask == NULL) {
    taosMemoryFree(arg);
    return TSDB_CODE_OUT_OF_MEMORY;
  }
  return 0;
}

FORCE_INLINE bool cliTryUpdateEpset(SCliReq* pReq, STransMsg* pResp) {
  int32_t  code = 0;
  SReqCtx* ctx = pReq->ctx;

  if ((pResp == NULL || pResp->info.hasEpSet == 0)) {
    return false;
  }
  // rebuild resp msg
  SEpSet epset;
  if ((code = tDeserializeSEpSet(pResp->pCont, pResp->contLen, &epset)) < 0) {
    tError("failed to deserialize epset, code:%d", code);
    return false;
  }
  int32_t tlen = tSerializeSEpSet(NULL, 0, &epset);

  // Devon scan item 195: a hasEpSet response whose body is shorter than the canonical
  // serialized SEpSet used to produce a negative len here, ending in a negative-length
  // rpcMallocCont/memcpy (size_t wrap, deterministic crash). Reject it instead.
  if (pResp->contLen < tlen) {
    tError("invalid epset resp, contLen:%d, expect at least:%d", pResp->contLen, tlen);
    pResp->code = TSDB_CODE_INVALID_MSG;
    return false;
  }

  char*   buf = NULL;
  int32_t len = pResp->contLen - tlen;
  if (len != 0) {
    buf = rpcMallocCont(len);
    if (buf == NULL) {
      pResp->code = TSDB_CODE_OUT_OF_MEMORY;
      return false;
    }
    // TODO: check buf
    memcpy(buf, (char*)pResp->pCont + tlen, len);
  }
  rpcFreeCont(pResp->pCont);

  pResp->pCont = buf;
  pResp->contLen = len;

  pResp->info.hasEpSet = 1;

  if (transCreateReqEpsetFromUserEpset(&epset, &ctx->epSet) != 0) {
    return false;
  }
  return true;
}

bool cliResetEpset(SReqCtx* pCtx, STransMsg* pResp, bool hasEpSet) {
  bool noDelay = true;
  if (hasEpSet == false) {
    if (pResp->contLen == 0) {
      if (pCtx->epsetRetryCnt >= pCtx->epSet->numOfEps) {
        noDelay = false;
      } else {
        EPSET_FORWARD_INUSE(pCtx->epSet);
      }
    } else if (pResp->contLen != 0) {
      SEpSet  epSet;
      int32_t valid = tDeserializeSEpSet(pResp->pCont, pResp->contLen, &epSet);
      if (valid < 0) {
        tDebug("get invalid epset, epset equal, continue");
        if (pCtx->epsetRetryCnt >= pCtx->epSet->numOfEps) {
          noDelay = false;
        } else {
          EPSET_FORWARD_INUSE(pCtx->epSet);
        }
      } else {
        if (!transCompareReqAndUserEpset(pCtx->epSet, &epSet)) {
          tDebug("epset not equal, retry new epset1");
          transPrintEpSet((SEpSet*)pCtx->epSet);
          transPrintEpSet(&epSet);

          if (transCreateReqEpsetFromUserEpset(&epSet, &pCtx->epSet) != 0) {
            tDebug("failed to create req epset from user epset");
          }
          noDelay = false;
        } else {
          if (pCtx->epsetRetryCnt >= pCtx->epSet->numOfEps) {
            noDelay = false;
          } else {
            tDebug("epset equal, continue");
            EPSET_FORWARD_INUSE(pCtx->epSet);
          }
        }
      }
    }
  } else {
    SEpSet  epSet;
    int32_t valid = tDeserializeSEpSet(pResp->pCont, pResp->contLen, &epSet);
    if (valid < 0) {
      tDebug("get invalid epset, epset equal, continue");
      if (pCtx->epsetRetryCnt >= pCtx->epSet->numOfEps) {
        noDelay = false;
      } else {
        EPSET_FORWARD_INUSE(pCtx->epSet);
      }
    } else {
      if (!transCompareReqAndUserEpset(pCtx->epSet, &epSet)) {
        tDebug("epset not equal, retry new epset2");
        transPrintEpSet((SEpSet*)pCtx->epSet);
        transPrintEpSet(&epSet);
        if (transCreateReqEpsetFromUserEpset(&epSet, &pCtx->epSet) != 0) {
          tError("failed to create req epset from user epset");
        }
        noDelay = false;
      } else {
        if (pCtx->epsetRetryCnt >= pCtx->epSet->numOfEps) {
          noDelay = false;
        } else {
          tDebug("epset equal, continue");
          EPSET_FORWARD_INUSE(pCtx->epSet);
        }
      }
    }
  }
  return noDelay;
}

void cliRetryMayInitCtx(STrans* pInst, SCliReq* pReq) {
  SReqCtx* pCtx = pReq->ctx;
  if (!pCtx->retryInit) {
    pCtx->retryMinInterval = pInst->retryMinInterval;
    pCtx->retryMaxInterval = pInst->retryMaxInterval;
    pCtx->retryStepFactor = pInst->retryStepFactor;
    pCtx->retryMaxTimeout = pInst->retryMaxTimeout;
    pCtx->retryInitTimestamp = taosGetTimestampMs();
    pCtx->retryNextInterval = pCtx->retryMinInterval;
    pCtx->retryStep = 0;
    pCtx->retryInit = 1;
    pCtx->retryCode = TSDB_CODE_SUCCESS;
    pReq->msg.info.handle = 0;
  }
}

int32_t cliRetryIsTimeout(STrans* pInst, SCliReq* pReq) {
  SReqCtx* pCtx = pReq->ctx;
  int64_t  now = taosGetTimestampMs();
  tDebug("cliRetryIsTimeout, retryInit:%d, retryMaxTimeout:%" PRId64 ", retryInitTimestamp:%" PRId64, pCtx->retryInit,
         pCtx->retryMaxTimeout, pCtx->retryInitTimestamp);
  if (pCtx->retryMaxTimeout != -1 && ((now - pCtx->retryInitTimestamp) >= pCtx->retryMaxTimeout)) {
    tDebug("msg already timeout, not retry");
    return 1;
  }
  return 0;
}

int8_t cliRetryShouldRetry(STrans* pInst, STransMsg* pResp) {
  bool retry = pInst->retry != NULL ? pInst->retry(pResp->code, pResp->msgType - 1) : false;
  return retry == false ? 0 : 1;
}

void cliRetryUpdateRule(SReqCtx* pCtx, int8_t noDelay) {
  if (noDelay == false) {
    pCtx->epsetRetryCnt = 1;
    pCtx->retryStep++;

    int64_t factor = pow(pCtx->retryStepFactor, pCtx->retryStep - 1);
    pCtx->retryNextInterval = factor * pCtx->retryMinInterval;
    if (pCtx->retryNextInterval < 0 || pCtx->retryNextInterval >= pCtx->retryMaxInterval) {
      pCtx->retryNextInterval = pCtx->retryMaxInterval;
    }
  } else {
    pCtx->retryNextInterval = 0;
    pCtx->epsetRetryCnt++;
  }
}

int32_t cliRetryDoSched(SCliReq* pReq, SCliThrd* pThrd) {
  int32_t code = cliSchedMsgToNextNode(pReq, pThrd);
  if (code != 0) {
    tError("failed to sched msg to next node since %s", tstrerror(code));
    return code;
  }
  return 0;
}

// Overload retry: for server-overload errors, retry with exponential backoff
// (interval doubles each attempt) until max timeout is reached. Does NOT switch epset.
bool cliMayRetryOnOverload(SCliConn* pConn, SCliReq* pReq, STransMsg* pResp) {
  SCliThrd* pThrd = pConn->hostThrd;
  STrans*   pInst = pThrd->pInst;
  SReqCtx*  pCtx = pReq->ctx;
  int32_t   code = pResp->code;

  // pCtx must be checked before any dereference
  if (pCtx == NULL) {
    return false;
  }

  if (pInst->overloadRetryFp == NULL || !pInst->overloadRetryFp(code, pCtx->msgType)) {
    return false;
  }

  if (pInst->retryOnOverloadBaseInterval <= 0) {
    return false;
  }

  // Check if sync msg is already released before touching pResp; if so, do not retry.
  if (pCtx->syncMsgRef != 0) {
    STransSyncMsg* pSyncMsg = taosAcquireRef(transGetSyncMsgMgt(), pCtx->syncMsgRef);
    if (pSyncMsg) {
      TAOS_UNUSED(taosReleaseRef(transGetSyncMsgMgt(), pCtx->syncMsgRef));
    } else {
      tDebug("sync msg already release, not retry on overload");
      return false;
    }
  }

  // Initialize start timestamp on first retry
  int64_t now = taosGetTimestampMs();
  if (pCtx->overloadRetryStartTs == 0) {
    pCtx->overloadRetryStartTs = now;
    pCtx->overloadRetryLastInterval = 0;
  }

  // Check if max timeout exceeded
  int64_t elapsed = now - pCtx->overloadRetryStartTs;
  if (elapsed >= pInst->retryOnOverloadTimeout) {
    tWarn("overload retry timeout, elapsed:%" PRId64 "ms, max:%dms",
          elapsed, pInst->retryOnOverloadTimeout);
    return false;
  }

  transFreeMsg(pResp->pCont);
  pResp->pCont = NULL;
  pResp->info.hasEpSet = 0;

  // Exponential backoff: base interval doubles each retry, use int64 to prevent overflow
  int64_t next;
  if (pCtx->overloadRetryLastInterval == 0) {
    next = pInst->retryOnOverloadBaseInterval;
  } else {
    next = (int64_t)pCtx->overloadRetryLastInterval * 2;
  }

  // Cap interval to remaining timeout budget
  int64_t remaining = pInst->retryOnOverloadTimeout - elapsed;
  if (next > remaining) {
    next = remaining;
  }
  int32_t interval = (int32_t)TMIN(next, INT32_MAX);
  pCtx->overloadRetryLastInterval = interval;

  // Add 25% jitter to avoid thundering herd
  int32_t jitter = interval / 4;
  int32_t delay = interval + (int32_t)(taosRand() % (jitter > 0 ? (uint32_t)jitter : 1));

  tInfo("overload retry scheduled, elapsed:%" PRId64 "ms, delay:%dms, msgType:%s",
        elapsed, delay, TMSG_INFO(pCtx->msgType));

  pReq->sent = 0;
  pReq->seq = 0;

  // Schedule retry directly, bypass shared retryNextInterval
  STaskArg* arg = taosMemoryMalloc(sizeof(STaskArg));
  if (arg == NULL) {
    pResp->code = TSDB_CODE_OUT_OF_MEMORY;
    tError("failed to alloc overload retry task arg");
    return false;
  }
  arg->param1 = pReq;
  arg->param2 = pThrd;

  SDelayTask* pTask = transDQSched(pThrd->delayQueue, doDelayTask, arg, delay);
  if (pTask == NULL) {
    taosMemoryFree(arg);
    pResp->code = TSDB_CODE_OUT_OF_MEMORY;
    tError("failed to sched overload retry task");
    return false;
  }
  return true;
}

bool cliMayRetry(SCliConn* pConn, SCliReq* pReq, STransMsg* pResp) {
  SCliThrd* pThrd = pConn->hostThrd;
  STrans*   pInst = pThrd->pInst;

  SReqCtx* pCtx = pReq->ctx;
  int32_t  code = pResp->code;

  if (pReq && pReq->msg.info.qId != 0) {
    return false;
  }

  cliRetryMayInitCtx(pInst, pReq);

  if (!cliRetryShouldRetry(pInst, pResp)) {
    return false;
  }

  if (cliRetryIsTimeout(pInst, pReq)) {
    return false;
  }

  // Heartbeats are periodic state reports: once every endpoint of the current epset has
  // been tried, stop retrying this message instead of keeping the retry chain alive until
  // retryMaxTimeout. The next heartbeat carries fresher state. Returning false here goes
  // through the normal non-retry path, so the failure response is still delivered to the
  // caller and any epset carried by the response is still processed.
  if (pCtx != NULL && pCtx->epSet != NULL &&
      (pCtx->msgType == TDMT_MND_HEARTBEAT || pCtx->msgType == TDMT_MND_TMQ_HB) &&
      pCtx->epsetRetryCnt >= pCtx->epSet->numOfEps) {
    tDebug("%s heartbeat retry budget exhausted, eps:%d, retries:%d, stop retrying", TMSG_INFO(pCtx->msgType),
           pCtx->epSet->numOfEps, pCtx->epsetRetryCnt);
    return false;
  }

  // opt timeout msg retry
  if (pCtx && pCtx->syncMsgRef != 0) {
    STransSyncMsg* pSyncMsg = taosAcquireRef(transGetSyncMsgMgt(), pCtx->syncMsgRef);
    if (pSyncMsg) {
      TAOS_UNUSED(taosReleaseRef(transGetSyncMsgMgt(), pCtx->syncMsgRef));
    } else {
      tDebug("sync msg already release, not retry");
      return false;
    }
  }

  if (pCtx && pCtx->syncMsgRef != 0) {
    STransSyncMsg* pSyncMsg = taosAcquireRef(transGetSyncMsgMgt(), pCtx->syncMsgRef);
    if (pSyncMsg) {
      TAOS_UNUSED(taosReleaseRef(transGetSyncMsgMgt(), pCtx->syncMsgRef));
    } else {
      tDebug("sync msg already release, not retry");
      return false;
    }
  }

  if (pCtx && pCtx->syncMsgRef != 0) {
    STransSyncMsg* pSyncMsg = taosAcquireRef(transGetSyncMsgMgt(), pCtx->syncMsgRef);
    if (pSyncMsg) {
      TAOS_UNUSED(taosReleaseRef(transGetSyncMsgMgt(), pCtx->syncMsgRef));
    } else {
      tDebug("sync msg already release, not retry");
      return false;
    }
  }

  // code, msgType
  // A:  epset,leader, not self
  // B:  epset,not know leader
  // C:  noepset,leader but not serivce

  bool noDelay = false;
  if (code == TSDB_CODE_RPC_BROKEN_LINK || code == TSDB_CODE_RPC_NETWORK_UNAVAIL) {
    tTrace("code str %s, contlen:%d 0", tstrerror(code), pResp->contLen);
    noDelay = cliResetEpset(pCtx, pResp, false);
    transFreeMsg(pResp->pCont);
  } else if (code == TSDB_CODE_SYN_NOT_LEADER || code == TSDB_CODE_SYN_INTERNAL_ERROR ||
             code == TSDB_CODE_SYN_PROPOSE_NOT_READY || code == TSDB_CODE_VND_STOPPED ||
             code == TSDB_CODE_MNODE_NOT_FOUND || code == TSDB_CODE_APP_IS_STARTING ||
             code == TSDB_CODE_APP_IS_STOPPING || code == TSDB_CODE_VND_STOPPED) {
    tTrace("code str %s, contlen:%d 1", tstrerror(code), pResp->contLen);
    noDelay = cliResetEpset(pCtx, pResp, true);
    transFreeMsg(pResp->pCont);
  } else if (code == TSDB_CODE_SYN_RESTORING) {
    tTrace("code str %s, contlen:%d 0", tstrerror(code), pResp->contLen);
    noDelay = cliResetEpset(pCtx, pResp, true);
    transFreeMsg(pResp->pCont);
  } else if (code == TSDB_CODE_UTIL_QUEUE_OUT_OF_MEMORY || code == TSDB_CODE_OUT_OF_RPC_MEMORY_QUEUE ||
             code == TSDB_CODE_SYN_WRITE_STALL) {
    noDelay = 0;
    tTrace("do retry on next node since %s", tstrerror(code));
    transFreeMsg(pResp->pCont);
  } else {
    tTrace("code str %s, contlen:%d 0", tstrerror(code), pResp->contLen);
    noDelay = cliResetEpset(pCtx, pResp, false);
    transFreeMsg(pResp->pCont);
  }

  pResp->pCont = NULL;
  pResp->info.hasEpSet = 0;
  if (code != TSDB_CODE_RPC_BROKEN_LINK && code != TSDB_CODE_RPC_NETWORK_UNAVAIL && code != TSDB_CODE_SUCCESS) {
    // save one internal code
    pCtx->retryCode = code;
  }

  cliRetryUpdateRule(pCtx, noDelay);

  pReq->sent = 0;
  pReq->seq = 0;

  code = cliRetryDoSched(pReq, pThrd);
  if (code != 0) {
    pResp->code = code;
    tError("failed to sched msg to next node since %s", tstrerror(code));
    return false;
  }
  return true;
}

void cliMayResetRespCode(SCliReq* pReq, STransMsg* pResp) {
  SReqCtx* pCtx = pReq->ctx;
  if (pCtx->retryCode != TSDB_CODE_SUCCESS) {
    int32_t code = pResp->code;
    // return internal code app
    if (code == TSDB_CODE_RPC_NETWORK_UNAVAIL || code == TSDB_CODE_RPC_BROKEN_LINK ||
        code == TSDB_CODE_RPC_SOMENODE_NOT_CONNECTED) {
      pResp->code = pCtx->retryCode;
    }
  }

  // check whole vnodes is offline on this vgroup
  if (((pCtx->epSet != NULL) && pCtx->epsetRetryCnt >= pCtx->epSet->numOfEps) || pCtx->retryStep > 0) {
    if (pResp->code == TSDB_CODE_RPC_BROKEN_LINK) {
      pResp->code = TSDB_CODE_RPC_NETWORK_UNAVAIL;  // TSDB_CODE_RPC_SOMENODE_BROKEN_LINK;
    }
  }
}

int32_t cliNotifyImplCbInst(STrans* pInst, SCliReq* pReq, STransMsg* pResp) {
  SReqCtx*  pCtx = pReq ? pReq->ctx : NULL;
  STraceId* trace = &pResp->info.traceId;

  if (pCtx == NULL) {
    pInst->cfp(pInst->parent, pResp, NULL);
    return 0;
  }
  if (pCtx->pSem || pCtx->syncMsgRef != 0) {
    tGTrace("%s conn:%p(sync) handle resp", pInst->label, pInst);
    if (pCtx->pSem) {
      if (pCtx->pRsp == NULL) {
        tGTrace("%s conn:%p(sync) failed to resp, ignore", pInst->label, pInst);
        rpcFreeCont(pResp->pCont);
        pResp->pCont = NULL;
      } else {
        memcpy((char*)pCtx->pRsp, (char*)pResp, sizeof(*pResp));
      }
      TAOS_UNUSED(tsem_post(pCtx->pSem));
      pCtx->pRsp = NULL;
    } else {
      STransSyncMsg* pSyncMsg = taosAcquireRef(transGetSyncMsgMgt(), pCtx->syncMsgRef);
      if (pSyncMsg != NULL) {
        memcpy(pSyncMsg->pRsp, (char*)pResp, sizeof(*pResp));
        if (cliIsEpsetUpdated(pResp->code, pCtx)) {
          pSyncMsg->hasEpSet = 1;

          SEpSet epset = {0};
          if (transCreateUserEpsetFromReqEpset(pCtx->epSet, &epset) != 0) {
            tError("failed to create user epset from req epset");
          }
          epsetAssign(&pSyncMsg->epSet, &epset);
        }
        TAOS_UNUSED(tsem2_post(pSyncMsg->pSem));
        TAOS_UNUSED(taosReleaseRef(transGetSyncMsgMgt(), pCtx->syncMsgRef));
      } else {
        rpcFreeCont(pResp->pCont);
      }
    }
  } else {
    tGTrace("%s conn:%p, handle resp", pInst->label, pInst);
    if (pResp->info.hasEpSet == 1) {
      SEpSet epset = {0};
      if (transCreateUserEpsetFromReqEpset(pCtx->epSet, &epset) != 0) {
        tError("failed to create user epset from req epset");
      }
      pInst->cfp(pInst->parent, pResp, &epset);
    } else {
      if (!cliIsEpsetUpdated(pResp->code, pCtx)) {
        pInst->cfp(pInst->parent, pResp, NULL);
      } else {
        SEpSet epset = {0};
        if (transCreateUserEpsetFromReqEpset(pCtx->epSet, &epset) != 0) {
          tError("failed to create user epset from req epset");
        }
        pInst->cfp(pInst->parent, pResp, &epset);
      }
    }
  }
  return 0;
}
int32_t cliNotifyImplCb(SCliConn* pConn, SCliReq* pReq, STransMsg* pResp) {
  return cliNotifyImplCbInst(((SCliThrd*)pConn->hostThrd)->pInst, pReq, pResp);
}

int32_t cliNotifyPrepare(SCliConn* pConn, SCliReq* pReq, STransMsg* pResp) {
  if (pReq != NULL) {
    removeReqFromSendQ(pReq);
    if (pResp->code != TSDB_CODE_SUCCESS) {
      if (cliMayRetryOnOverload(pConn, pReq, pResp)) {
        return TSDB_CODE_RPC_ASYNC_IN_PROCESS;
      }
      if (cliMayRetry(pConn, pReq, pResp)) {
        return TSDB_CODE_RPC_ASYNC_IN_PROCESS;
      }
      cliMayResetRespCode(pReq, pResp);
    }

    if (cliTryUpdateEpset(pReq, pResp)) {
      cliPerfLog_epset(pConn, pReq);
    }
  }
  return TSDB_CODE_SUCCESS;
}

int32_t cliNotifyCb(SCliConn* pConn, SCliReq* pReq, STransMsg* pResp) {
  int32_t code = cliNotifyPrepare(pConn, pReq, pResp);
  if (code != TSDB_CODE_SUCCESS) return code;
  return cliNotifyImplCb(pConn, pReq, pResp);
}

void transCloseClient(void* arg) {
  int32_t  code = 0;
  SCliObj* cli = arg;
  STrans*  pInst = cli->pInst;
  if (pInst != NULL && pInst->crcInited) {
    /* Stop this instance from submitting more checksum tasks, then wait without a deadline for
     * every task already submitted to finish its callback and release its instance reference. */
    (void)taosThreadMutexLock(&pInst->crcMutex);
    pInst->crcClosing = 1;
    while (pInst->crcPending > 0) {
      (void)taosThreadCondWait(&pInst->crcCond, &pInst->crcMutex);
    }
    (void)taosThreadMutexUnlock(&pInst->crcMutex);
  }
  for (int i = 0; i < cli->numOfThreads; i++) {
    code = cliSendQuit(cli->pThreadObj[i]);
    if (code != 0) {
      tError("failed to send quit to thread:%d since %s", i, tstrerror(code));
    }

    destroyThrdObj(cli->pThreadObj[i]);
  }
  taosMemoryFree(cli->pThreadObj);
  taosMemoryFree(cli);
}
void transRefCliHandle(void* handle) {
  int32_t ref = 0;
  if (handle == NULL) {
    return;
  }
  SCliConn* conn = (SCliConn*)handle;
  conn->ref++;

  tTrace("%s conn:%p, ref:%d", CONN_GET_INST_LABEL(conn), conn, conn->ref);
}
int32_t transUnrefCliHandle(void* handle) {
  if (handle == NULL) {
    return 0;
  }
  int32_t   ref = 0;
  SCliConn* conn = (SCliConn*)handle;
  conn->ref--;
  ref = conn->ref;

  tTrace("%s conn:%p, ref:%d", CONN_GET_INST_LABEL(conn), conn, conn->ref);
  if (conn->ref == 0) {
    cliDestroyConn(conn, true);
  }
  return ref;
}

int32_t transGetRefCount(void* handle) {
  if (handle == NULL) {
    return 0;
  }
  SCliConn* conn = (SCliConn*)handle;
  return conn->ref;
}
static FORCE_INLINE SCliThrd* transGetWorkThrdFromHandle(STrans* trans, int64_t handle) {
  SCliThrd*  pThrd = NULL;
  SExHandle* exh = transAcquireExHandle(transGetRefMgt(), handle);
  if (exh == NULL) {
    return NULL;
  }
  taosWLockLatch(&exh->latch);
  if (exh->pThrd == NULL && trans != NULL) {
    int idx = cliRBChoseIdx(trans);
    if (idx < 0) return NULL;
    exh->pThrd = ((SCliObj*)trans->tcphandle)->pThreadObj[idx];
  }

  pThrd = exh->pThrd;
  taosWUnLockLatch(&exh->latch);
  transReleaseExHandle(transGetRefMgt(), handle);

  return pThrd;
}
SCliThrd* transGetWorkThrd(STrans* trans, int64_t handle) {
  if (handle == 0) {
    int idx = cliRBChoseIdx(trans);
    if (idx < 0) return NULL;
    return ((SCliObj*)trans->tcphandle)->pThreadObj[idx];
  }
  SCliThrd* pThrd = transGetWorkThrdFromHandle(trans, handle);
  return pThrd;
}
int32_t transReleaseCliHandle(void* handle, int32_t status) {
  int32_t   code = 0;
  SCliThrd* pThrd = transGetWorkThrdFromHandle(NULL, (int64_t)handle);
  if (pThrd == NULL) {
    return TSDB_CODE_RPC_BROKEN_LINK;
  }

  STransMsg tmsg = {.msgType = TDMT_SCH_TASK_RELEASE,
                    .info.handle = handle,
                    .info.ahandle = (void*)0,
                    .info.qId = (int64_t)handle,
                    code = status};

  TRACE_SET_MSGID(&tmsg.info.traceId, tGenIdPI64());

  SReqCtx* pCtx = taosMemoryCalloc(1, sizeof(SReqCtx));
  if (pCtx == NULL) {
    return terrno;
  }
  pCtx->ahandle = tmsg.info.ahandle;
  SCliReq* cmsg = taosMemoryCalloc(1, sizeof(SCliReq));

  if (cmsg == NULL) {
    taosMemoryFree(pCtx);
    return terrno;
  }
  cmsg->msg = tmsg;
  cmsg->st = taosGetTimestampUs();
  cmsg->type = Normal;
  cmsg->ctx = pCtx;

  STraceId* trace = &tmsg.info.traceId;
  tGDebug("send release request at thread:%08" PRId64 ", malloc mem:%p", pThrd->pid, cmsg);

  if ((code = transAsyncSend(pThrd->asyncPool, &cmsg->q)) != 0) {
    destroyReq(cmsg);
    return code == TSDB_CODE_RPC_ASYNC_MODULE_QUIT ? TSDB_CODE_RPC_MODULE_QUIT : code;
  }
  return code;
}

static int32_t transInitMsg(void* pInstRef, const SEpSet* pEpSet, STransMsg* pReq, STransCtx* ctx, SCliReq** pCliMsg) {
  int32_t code = 0;
  if (pReq->info.traceId.msgId == 0) TRACE_SET_MSGID(&pReq->info.traceId, tGenIdPI64());

  SCliReq* pCliReq = NULL;
  SReqCtx* pCtx = taosMemoryCalloc(1, sizeof(SReqCtx));
  if (pCtx == NULL) {
    TAOS_CHECK_GOTO(terrno, NULL, _exception);
  }

  code = transCreateReqEpsetFromUserEpset(pEpSet, &pCtx->epSet);
  if (code != 0) {
    TAOS_CHECK_GOTO(code, NULL, _exception);
  }

  code = transCreateReqEpsetFromUserEpset(pEpSet, &pCtx->origEpSet);
  if (code != 0) {
    TAOS_CHECK_GOTO(code, NULL, _exception);
  }

  pCtx->ahandle = pReq->info.ahandle;
  pCtx->msgType = pReq->msgType;

  if (ctx != NULL) pCtx->userCtx = *ctx;

  pCliReq = taosMemoryCalloc(1, sizeof(SCliReq));
  if (pCliReq == NULL) {
    TAOS_CHECK_GOTO(terrno, NULL, _exception);
  }

  pCliReq->ctx = pCtx;
  pCliReq->msg = *pReq;
  pCliReq->st = taosGetTimestampUs();
  pCliReq->type = Normal;

  *pCliMsg = pCliReq;
  return code;
_exception:
  if (pCtx != NULL) {
    taosMemoryFree(pCtx->epSet);
    taosMemoryFree(pCtx->origEpSet);
    taosMemoryFree(pCtx);
  }
  taosMemoryFree(pCliReq);
  return code;
}

int32_t transSendRequest(void* pInstRef, const SEpSet* pEpSet, STransMsg* pReq, STransCtx* ctx) {
  if (isReqExceedLimit(pReq)) {
    return TSDB_CODE_RPC_MSG_EXCCED_LIMIT;
  }

  STrans* pInst = (STrans*)transInstAcquire(0, (int64_t)pInstRef);

  if (pInst == NULL) {
    transFreeMsg(pReq->pCont);
    pReq->pCont = NULL;
    return TSDB_CODE_RPC_MODULE_QUIT;
  }
  int32_t   code = 0;
  int8_t    diagAdded = 0;
  int64_t   handle = (int64_t)pReq->info.handle;
  /* A spread request keeps its handle (the server keys task state by it) but is not pinned to the
   * work thread that owns that handle: it rides the threads round-robin, and with it the
   * connections it uses, so one stream is received and decoded on several threads. */
  SCliThrd* pThrd = transGetWorkThrd(pInst, pReq->info.spreadThread ? 0 : handle);
  if (pThrd == NULL) {
    TAOS_CHECK_GOTO(TSDB_CODE_RPC_BROKEN_LINK, NULL, _exception);
  }

  pReq->info.qId = handle;
  if (diagQidRefOn()) {
    tWarn("%s diag reuse sid:%" PRId64 ", msgType:%s, msgId:0x%" PRIx64, transLabel(pInst), handle,
          TMSG_INFO(pReq->msgType), pReq->info.traceId.msgId);
  }
  if (pReq->msgType != TDMT_SCH_TASK_RELEASE && pReq->info.qId != 0) {
    if (diagQidTombHas(pReq->info.qId)) {
      tWarn("%s send %s with already-released sid:%" PRId64, transLabel(pInst), TMSG_INFO(pReq->msgType),
            pReq->info.qId);
    }
    diagQidPendingAdd(pReq->info.qId);
    diagAdded = 1;
  }

  SCliReq* pCliMsg = NULL;
  TAOS_CHECK_GOTO(transInitMsg(pInstRef, pEpSet, pReq, ctx, &pCliMsg), NULL, _exception);

  STraceId* trace = &pReq->info.traceId;
  tGDebug("%s send request at thread:%08" PRId64 ", dst:%s:%d, app:%p", transLabel(pInst), pThrd->pid,
          EPSET_GET_INUSE_IP(pEpSet), EPSET_GET_INUSE_PORT(pEpSet), pReq->info.ahandle);
  /* Keep everything that belongs to one handle on one async slot: a slot keeps the push order
   * when the loop drains it, while rotating slots lets two sends of the same stream reach the
   * wire in the opposite order. Requests whose order does not matter ride different work threads
   * (see msgInfo.spreadThread) and therefore different pools, so the slot affinity costs them
   * nothing. */
  if ((code = transAsyncSendByKey(pThrd->asyncPool, &(pCliMsg->q), (uint64_t)handle, NULL)) != 0) {
    if (diagAdded) diagQidPendingDel(pReq->info.qId);
    destroyReq(pCliMsg);
    transInstRelease((int64_t)pInstRef);
    return (code == TSDB_CODE_RPC_ASYNC_MODULE_QUIT ? TSDB_CODE_RPC_MODULE_QUIT : code);
  }

  transInstRelease((int64_t)pInstRef);
  return 0;

_exception:
  if (diagAdded) diagQidPendingDel(pReq->info.qId);
  transFreeMsg(pReq->pCont);
  pReq->pCont = NULL;
  if (code != 0) {
    tError("failed to send request since %s", tstrerror(code));
  }
  transInstRelease((int64_t)pInstRef);
  return code;
}
int32_t transSendRequestWithId(void* pInstRef, const SEpSet* pEpSet, STransMsg* pReq, int64_t* transpointId) {
  if (transpointId == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  if (isReqExceedLimit(pReq)) {
    return TSDB_CODE_RPC_MSG_EXCCED_LIMIT;
  }
  int32_t code = 0;
  int64_t transId = 0;
  int8_t  transIdInited = 0;
  int8_t  diagAdded = 0;

  STrans* pInst = (STrans*)transInstAcquire(transGetInstMgt(), (int64_t)pInstRef);
  if (pInst == NULL) {
    TAOS_CHECK_GOTO(TSDB_CODE_RPC_MODULE_QUIT, NULL, _exception);
  }

  // The handle is request-scoped: transpointId points to a slot owned by the caller and may be
  // shared by concurrent senders. Publish it once and use only the local copy afterwards. Every
  // re-read of the slot could pick up another request's handle, so a release could drop a
  // different in-flight request's state and make it fail with TSDB_CODE_RPC_STATE_DROPED.
  TAOS_CHECK_GOTO(transAllocHandle(&transId), NULL, _exception);
  *transpointId = transId;

  SCliThrd* pThrd = transGetWorkThrd(pInst, transId);
  if (pThrd == NULL) {
    TAOS_CHECK_GOTO(TSDB_CODE_RPC_BROKEN_LINK, NULL, _exception);
  }

  SExHandle* exh = transAcquireExHandle(transGetRefMgt(), transId);
  if (exh == NULL) {
    TAOS_CHECK_GOTO(TSDB_CODE_RPC_MODULE_QUIT, NULL, _exception);
  }
  transIdInited = 1;

  pReq->info.handle = (void*)transId;
  pReq->info.qId = transId;
  if (pReq->msgType != TDMT_SCH_TASK_RELEASE && pReq->info.qId != 0) {
    if (diagQidTombHas(pReq->info.qId)) {
      tWarn("%s send %s with already-released sid:%" PRId64, transLabel(pInst), TMSG_INFO(pReq->msgType),
            pReq->info.qId);
    }
    diagQidPendingAdd(pReq->info.qId);
    diagAdded = 1;
  }

  SCliReq* pCliMsg = NULL;
  TAOS_CHECK_GOTO(transInitMsg(pInstRef, pEpSet, pReq, NULL, &pCliMsg), NULL, _exception);

  STraceId* trace = &pReq->info.traceId;
  tGDebug("%s send request at thread:%08" PRId64 ", dst:%s:%d, app:%p", transLabel(pInst), pThrd->pid,
          EPSET_GET_INUSE_IP(pEpSet), EPSET_GET_INUSE_PORT(pEpSet), pReq->info.ahandle);
  if ((code = transAsyncSend(pThrd->asyncPool, &(pCliMsg->q))) != 0) {
    if (diagAdded) diagQidPendingDel(pReq->info.qId);
    destroyReq(pCliMsg);
    if (transIdInited) transReleaseExHandle(transGetRefMgt(), transId);
    transInstRelease((int64_t)pInstRef);
    return (code == TSDB_CODE_RPC_ASYNC_MODULE_QUIT ? TSDB_CODE_RPC_MODULE_QUIT : code);
  }

  transReleaseExHandle(transGetRefMgt(), transId);
  transInstRelease((int64_t)pInstRef);
  return 0;

_exception:
  if (diagAdded) diagQidPendingDel(pReq->info.qId);
  transFreeMsg(pReq->pCont);
  pReq->pCont = NULL;
  if (transIdInited) transReleaseExHandle(transGetRefMgt(), transId);

  transInstRelease((int64_t)pInstRef);
  tError("failed to send request since %s", tstrerror(code));
  return code;
}

int32_t transSendRecv(void* pInstRef, const SEpSet* pEpSet, STransMsg* pReq, STransMsg* pRsp) {
  if (isReqExceedLimit(pReq)) {
    return TSDB_CODE_RPC_MSG_EXCCED_LIMIT;
  }
  STrans* pInst = (STrans*)transInstAcquire(transGetInstMgt(), (int64_t)pInstRef);
  if (pInst == NULL) {
    transFreeMsg(pReq->pCont);
    pReq->pCont = NULL;
    return TSDB_CODE_RPC_MODULE_QUIT;
  }
  int32_t  code = 0;
  SCliReq* pCliReq = NULL;
  SReqCtx* pCtx = NULL;

  STransMsg* pTransRsp = taosMemoryCalloc(1, sizeof(STransMsg));
  if (pTransRsp == NULL) {
    TAOS_CHECK_GOTO(terrno, NULL, _RETURN1);
  }

  SCliThrd* pThrd = transGetWorkThrd(pInst, (int64_t)pReq->info.handle);
  if (pThrd == NULL) {
    TAOS_CHECK_GOTO(TSDB_CODE_RPC_BROKEN_LINK, NULL, _RETURN1);
  }

  tsem_t* sem = taosMemoryCalloc(1, sizeof(tsem_t));
  if (sem == NULL) {
    TAOS_CHECK_GOTO(terrno, NULL, _RETURN1);
  }

  code = tsem_init(sem, 0, 0);
  if (code != 0) {
    taosMemoryFree(sem);
    TAOS_CHECK_GOTO(terrno, NULL, _RETURN1);
  }

  if (pReq->info.traceId.msgId == 0) TRACE_SET_MSGID(&pReq->info.traceId, tGenIdPI64());

  pCtx = taosMemoryCalloc(1, sizeof(SReqCtx));
  if (pCtx == NULL) {
    TAOS_UNUSED(tsem_destroy(sem));
    taosMemoryFree(sem);
    TAOS_CHECK_GOTO(terrno, NULL, _RETURN1);
  }

  code = transCreateReqEpsetFromUserEpset(pEpSet, &pCtx->epSet);
  if (code != 0) {
    (TAOS_UNUSED(tsem_destroy(sem)));
    taosMemoryFree(sem);
    TAOS_CHECK_GOTO(code, NULL, _RETURN1);
  }

  code = transCreateReqEpsetFromUserEpset(pEpSet, &pCtx->origEpSet);
  if (code != 0) {
    (TAOS_UNUSED(tsem_destroy(sem)));
    taosMemoryFree(sem);
    TAOS_CHECK_GOTO(code, NULL, _RETURN1);
  }

  pCtx->ahandle = pReq->info.ahandle;
  pCtx->msgType = pReq->msgType;
  pCtx->pSem = sem;
  pCtx->pRsp = pTransRsp;

  pCliReq = taosMemoryCalloc(1, sizeof(SCliReq));
  if (pCliReq == NULL) {
    (TAOS_UNUSED(tsem_destroy(sem)));
    taosMemoryFree(sem);
    TAOS_CHECK_GOTO(terrno, NULL, _RETURN1);
  }

  pCliReq->ctx = pCtx;
  pCliReq->msg = *pReq;
  pCliReq->st = taosGetTimestampUs();
  pCliReq->type = Normal;

  STraceId* trace = &pReq->info.traceId;
  tGDebug("%s send request at thread:%08" PRId64 ", dst:%s:%d, app:%p", transLabel(pInst), pThrd->pid,
          EPSET_GET_INUSE_IP(pCtx->epSet), EPSET_GET_INUSE_PORT(pCtx->epSet), pReq->info.ahandle);

  code = transAsyncSend(pThrd->asyncPool, &pCliReq->q);
  if (code != 0) {
    destroyReq(pReq);
    TAOS_CHECK_GOTO((code == TSDB_CODE_RPC_ASYNC_MODULE_QUIT ? TSDB_CODE_RPC_MODULE_QUIT : code), NULL, _RETURN);
  }
  TAOS_UNUSED(tsem_wait(sem));

  memcpy(pRsp, pTransRsp, sizeof(STransMsg));

_RETURN:
  tsem_destroy(sem);
  taosMemoryFree(sem);
  taosMemoryFree(pTransRsp);
  transInstRelease((int64_t)pInstRef);
  return code;
_RETURN1:
  taosMemoryFree(pTransRsp);
  taosMemoryFree(pReq->pCont);
  pReq->pCont = NULL;
  if (pCtx != NULL) {
    taosMemoryFree(pCtx->epSet);
    taosMemoryFree(pCtx->origEpSet);
    taosMemoryFree(pCtx);
  }
  transInstRelease((int64_t)pInstRef);
  return code;
}

int32_t transSendRecvWithTimeout(void* pInstRef, SEpSet* pEpSet, STransMsg* pReq, STransMsg* pRsp, int8_t* epUpdated,
                                 int32_t timeoutMs) {
  int32_t        code = 0;
  int64_t        ref = 0;
  SCliReq*       request = NULL;
  STransSyncMsg* sync = NULL;
  STrans*        inst = (STrans*)transInstAcquire(transGetInstMgt(), (int64_t)pInstRef);
  if (inst == NULL) {
    code = TSDB_CODE_RPC_MODULE_QUIT;
    goto end;
  }
  SCliThrd* thread = transGetWorkThrd(inst, (int64_t)pReq->info.handle);
  if (thread == NULL) {
    code = TSDB_CODE_RPC_BROKEN_LINK;
    goto end;
  }

  code = transInitMsg(pInstRef, pEpSet, pReq, NULL, &request);
  if (code != 0) goto end;
  pReq->pCont = NULL;  // request now owns the body, even if it cannot be queued.

  STransMsg* response = taosMemoryCalloc(1, sizeof(*response));
  if (response == NULL) {
    code = terrno;
    goto end;
  }
  code = transCreateSyncMsg(response, &ref);
  if (code != 0) {
    taosMemoryFree(response);
    goto end;
  }
  sync = taosAcquireRef(transGetSyncMsgMgt(), ref);
  if (sync == NULL) {
    code = TSDB_CODE_REF_INVALID_ID;
    goto end;
  }
  request->ctx->syncMsgRef = ref;
  STraceId* trace = &pReq->info.traceId;
  tGDebug("%s send request at thread:%08" PRId64 ", dst:%s:%d, app:%p", transLabel(inst), thread->pid,
          EPSET_GET_INUSE_IP(pEpSet), EPSET_GET_INUSE_PORT(pEpSet), pReq->info.ahandle);
  code = transAsyncSend(thread->asyncPool, &request->q);
  if (code != 0) {
    if (code == TSDB_CODE_RPC_ASYNC_MODULE_QUIT) code = TSDB_CODE_RPC_MODULE_QUIT;
    goto end;
  }
  request = NULL;  // The worker owns the queued request.

  code = tsem2_timewait(sync->pSem, timeoutMs);
  if (code == 0) {
    *pRsp = *sync->pRsp;
    sync->pRsp->pCont = NULL;
    if (sync->hasEpSet == 1) {
      epsetAssign(pEpSet, &sync->epSet);
      if (epUpdated) *epUpdated = 1;
    }
  }

end:
  if (code != 0) {
    transFreeMsg(pReq->pCont);
    pReq->pCont = NULL;
    pRsp->code = code;
  }
  destroyReq(request);
  if (ref > 0) transRemoveExHandle(transGetSyncMsgMgt(), ref);
  if (sync != NULL) transReleaseExHandle(transGetSyncMsgMgt(), ref);
  if (inst != NULL) transInstRelease((int64_t)pInstRef);
  return code;
}
/*
 *
 **/
int32_t transSetDefaultAddr(void* pInstRef, const char* ip, const char* fqdn) {
  if (ip == NULL || fqdn == NULL) return TSDB_CODE_INVALID_PARA;

  STrans* pInst = (STrans*)transInstAcquire(transGetInstMgt(), (int64_t)pInstRef);
  if (pInst == NULL) {
    return TSDB_CODE_RPC_MODULE_QUIT;
  }

  SCvtAddr cvtAddr = {0};
  tstrncpy(cvtAddr.ip, ip, sizeof(cvtAddr.ip));
  tstrncpy(cvtAddr.fqdn, fqdn, sizeof(cvtAddr.fqdn));
  cvtAddr.cvt = true;

  int32_t code = 0;
  for (int8_t i = 0; i < pInst->numOfThreads; i++) {
    SReqCtx* pCtx = taosMemoryCalloc(1, sizeof(SReqCtx));
    if (pCtx == NULL) {
      code = terrno;
      break;
    }

    pCtx->pCvtAddr = (SCvtAddr*)taosMemoryCalloc(1, sizeof(SCvtAddr));
    if (pCtx->pCvtAddr == NULL) {
      taosMemoryFree(pCtx);
      code = terrno;
      break;
    }

    memcpy(pCtx->pCvtAddr, &cvtAddr, sizeof(SCvtAddr));

    SCliReq* pReq = taosMemoryCalloc(1, sizeof(SCliReq));
    if (pReq == NULL) {
      taosMemoryFree(pCtx->pCvtAddr);
      taosMemoryFree(pCtx);
      code = terrno;
      break;
    }

    pReq->ctx = pCtx;
    pReq->type = Update;

    SCliThrd* thrd = ((SCliObj*)pInst->tcphandle)->pThreadObj[i];
    tDebug("%s update epset at thread:%08" PRId64, pInst->label, thrd->pid);

    if ((code = transAsyncSend(thrd->asyncPool, &(pReq->q))) != 0) {
      taosMemoryFree(pCtx->pCvtAddr);
      destroyReq(pReq);
      if (code == TSDB_CODE_RPC_ASYNC_MODULE_QUIT) {
        code = TSDB_CODE_RPC_MODULE_QUIT;
      }
      break;
    }
  }
  transInstRelease((int64_t)pInstRef);

  return code;
}

int32_t transReloadClientTlsConfig(void* handle) {
  int32_t code = 0;
  int32_t lino = 0;

  STrans* pInst = (STrans*)transAcquireExHandle(transGetInstMgt(), (int64_t)handle);
  if (pInst == NULL) {
    return TSDB_CODE_RPC_MODULE_QUIT;
  }

  code = transTlsCxtMgtCreateNewCxt(pInst->pTlsMgt, TAOS_CONN_CLIENT);
  TAOS_CHECK_GOTO(code, &lino, _error);

  for (int8_t i = 0; i < pInst->numOfThreads; i++) {
    SCliReq* pReq = taosMemoryCalloc(1, sizeof(SCliReq));
    if (pReq == NULL) {
      code = terrno;
      break;
    }
    pReq->type = ReloadTLS;

    SCliThrd* thrd = ((SCliObj*)pInst->tcphandle)->pThreadObj[i];
    tDebug("%s reload tls config at thread:%08" PRId64, pInst->label, thrd->pid);

    if ((code = transAsyncSend(thrd->asyncPool, &(pReq->q))) != 0) {
      destroyReq(pReq);
      if (code == TSDB_CODE_RPC_ASYNC_MODULE_QUIT) {
        code = TSDB_CODE_RPC_MODULE_QUIT;
      }
      break;
    }
  }

_error:
  if (code != 0) {
    tError("%s failed to reload tls config at line:%d since %s", pInst->label, lino, tstrerror(code));
  }

  transReleaseExHandle(transGetInstMgt(), (int64_t)handle);
  return code;
}

int32_t transAllocHandle(int64_t* refId) {
  SExHandle* exh = taosMemoryCalloc(1, sizeof(SExHandle));
  if (exh == NULL) {
    return terrno;
  }

  exh->refId = transAddExHandle(transGetRefMgt(), exh);
  if (exh->refId < 0) {
    taosMemoryFree(exh);
    return TSDB_CODE_REF_INVALID_ID;
  }

  SExHandle* self = transAcquireExHandle(transGetRefMgt(), exh->refId);
  if (exh != self) {
    taosMemoryFree(exh);
    return TSDB_CODE_REF_INVALID_ID;
  }

  QUEUE_INIT(&exh->q);
  taosInitRWLatch(&exh->latch);
  tDebug("trans alloc sid:%" PRId64 ", malloc:%p", exh->refId, exh);
  diagEvPut(exh->refId, 1);
  if (diagQidRefOn()) {
    tWarn("diag alloc sid:%" PRId64 ", mem:%p", exh->refId, exh);
  }
  *refId = exh->refId;
  return 0;
}
int32_t transFreeConnById(void* pInstRef, int64_t transpointId) {
  int32_t code = 0;
  STrans* pInst = (STrans*)transInstAcquire(transGetInstMgt(), (int64_t)pInstRef);
  if (pInst == NULL) {
    return TSDB_CODE_RPC_MODULE_QUIT;
  }
  if (transpointId == 0) {
    tDebug("not free by refId:%" PRId64, transpointId);
    TAOS_CHECK_GOTO(0, NULL, _exception);
  }

  SCliThrd* pThrd = transGetWorkThrdFromHandle(pInst, transpointId);
  if (pThrd == NULL) {
    TAOS_CHECK_GOTO(TSDB_CODE_REF_INVALID_ID, NULL, _exception);
  }

  SCliReq* pCli = taosMemoryCalloc(1, sizeof(SCliReq));
  if (pCli == NULL) {
    TAOS_CHECK_GOTO(terrno, NULL, _exception);
  }
  pCli->type = Normal;

  STransMsg msg = {.msgType = TDMT_SCH_TASK_RELEASE, .info.handle = (void*)transpointId};
  TRACE_SET_MSGID(&msg.info.traceId, tGenIdPI64());
  msg.info.qId = transpointId;
  pCli->msg = msg;

  STraceId* trace = &pCli->msg.info.traceId;
  tGDebug("%s start to free conn sid:%" PRId64, pInst->label, transpointId);
  if (diagQidOn()) {
    diagEvPut(transpointId, 6);
    tGWarn("%s client requested release, sid:%" PRId64 ", pending:%d", pInst->label, transpointId,
           diagQidPendingCount(transpointId));
  }

  code = transAsyncSend(pThrd->asyncPool, &pCli->q);
  if (code != 0) {
    taosMemoryFreeClear(pCli);
    TAOS_CHECK_GOTO(code, NULL, _exception);
  }

_exception:
  transInstRelease((int64_t)pInstRef);
  return code;
}

static int32_t getOrCreateHeap(SHashObj* pConnHeapCache, char* key, SHeap** pHeap) {
  int32_t code = 0;
  size_t  klen = strlen(key);

  SHeap* p = taosHashGet(pConnHeapCache, key, klen);
  if (p == NULL) {
    SHeap heap = {0};
    code = transHeapInit(&heap, compareHeapNode);
    if (code != 0) {
      tError("failed to init heap cache for key:%s since %s", key, tstrerror(code));
      return code;
    }

    code = taosHashPut(pConnHeapCache, key, klen, &heap, sizeof(heap));
    if (code != 0) {
      transHeapDestroy(&heap);
      tError("failed to put heap to cache for key:%s since %s", key, tstrerror(code));
      return code;
    }
    p = taosHashGet(pConnHeapCache, key, klen);
    if (p == NULL) {
      code = TSDB_CODE_INVALID_PARA;
    }
  }
  *pHeap = p;
  return code;
}

bool filterTimeoutReq(void* key, void* arg) {
  SListFilterArg* listArg = arg;
  if (listArg == NULL) {
    return false;
  }

  int64_t  st = listArg->id;
  SCliReq* pReq = QUEUE_DATA(key, SCliReq, q);
  if (pReq->msg.info.qId == 0 && !REQUEST_NO_RESP(&pReq->msg) && pReq->ctx) {
    int64_t elapse = ((st - pReq->st) / 1000000);
    if (listArg && elapse >= listArg->pInst->readTimeout) {
      removeReqFromSendQ(pReq);
      return true;
    } else {
      return false;
    }
  }
  return false;
}

static void cliConnRemoveTimoutQidMsg(SCliConn* pConn, int64_t* st, queue* set) {
  int32_t   code = 0;
  SCliThrd* pThrd = pConn->hostThrd;
  STrans*   pInst = pThrd->pInst;

  SArray* pQIdBuf = pThrd->pQIdBuf;
  void*   pIter = taosHashIterate(pConn->pQTable, NULL);
  while (pIter) {
    STransCtx* pCtx = (STransCtx*)pIter;
    int64_t*   qid = taosHashGetKey(pIter, NULL);

    if (((*st - pCtx->st) / 1000000) >= pInst->readTimeout) {
      code = taosHashRemove(pThrd->pIdConnTable, qid, sizeof(*qid));
      if (code != 0) {
        tError("%s conn:%p, failed to remove state sid:%" PRId64 " since %s", CONN_GET_INST_LABEL(pConn), pConn, *qid,
               tstrerror(code));
      }

      if (diagQidOn()) {
        diagEvPut(*qid, 9);
        tWarn("%s conn:%p, read-timeout removes sid:%" PRId64 ", pending:%d", CONN_GET_INST_LABEL(pConn), pConn, *qid,
              diagQidPendingCount(*qid));
      }
      diagQidTombAdd(*qid);
      transReleaseExHandle(transGetRefMgt(), *qid);
      transRemoveExHandle(transGetRefMgt(), *qid);

      if (taosArrayPush(pQIdBuf, qid) == NULL) {
        code = terrno;
        tError("%s conn:%p, failed to add sid:%" PRId64 " since %s", CONN_GET_INST_LABEL(pConn), pConn, *qid,
               tstrerror(code));
        break;
      }
      tWarn("%s conn:%p, remove timeout msg sid:%" PRId64, CONN_GET_INST_LABEL(pConn), pConn, *qid);
    }
    pIter = taosHashIterate(pConn->pQTable, pIter);
  }

  for (int32_t i = 0; i < taosArrayGetSize(pQIdBuf); i++) {
    int64_t* qid = taosArrayGet(pQIdBuf, i);
    transQueueRemoveByFilter(&pConn->reqsSentOut, filterByQid, qid, set, -1);
    transQueueRemoveByFilter(&pConn->reqsToSend, filterByQid, qid, set, -1);

    STransCtx* p = taosHashGet(pConn->pQTable, qid, sizeof(*qid));
    transCtxCleanup(p);
    code = taosHashRemove(pConn->pQTable, qid, sizeof(*qid));
    if (code != 0) {
      tError("%s conn:%p, failed to drop ctx of sid:%" PRId64 " since %s", CONN_GET_INST_LABEL(pConn), pConn, *qid,
             tstrerror(code));
    }
  }

  taosArrayClear(pQIdBuf);
}

static void cliConnRemoveTimeoutNoQidMsg(SCliConn* pConn, int64_t* st, queue* set) {
  SCliThrd*      pThrd = pConn->hostThrd;
  STrans*        pInst = pThrd->pInst;
  SListFilterArg arg = {.id = *st, .pInst = pInst};
  transQueueRemoveByFilter(&pConn->reqsSentOut, filterTimeoutReq, &arg, set, -1);
  transQueueRemoveByFilter(&pConn->reqsToSend, filterTimeoutReq, &arg, set, -1);
  return;
}

static int8_t cliConnRemoveTimeoutMsg(SCliConn* pConn) {
  SCliThrd* pThrd = pConn->hostThrd;
  STrans*   pInst = pThrd->pInst;

  queue set;
  QUEUE_INIT(&set);

  int64_t now = taosGetTimestampUs();

  cliConnRemoveTimoutQidMsg(pConn, &now, &set);
  cliConnRemoveTimeoutNoQidMsg(pConn, &now, &set);

  if (QUEUE_IS_EMPTY(&set)) {
    return 0;
  }
  tWarn("%s conn:%p, do remove timeout msg", pInst->label, pConn);
  destroyReqInQueue(pConn, &set, TSDB_CODE_RPC_TIMEOUT);
  return 1;
}
static FORCE_INLINE int8_t shouldSWitchToOtherConn(SCliConn* pConn, char* key) {
  SCliThrd* pThrd = pConn->hostThrd;
  STrans*   pInst = pThrd->pInst;

  tTrace("get conn:%p from heap cache for key:%s, status:%d, refCnt:%d", pConn, key, pConn->inHeap, pConn->reqRefCnt);
  int32_t reqsNum = transQueueSize(&pConn->reqsToSend);
  int32_t reqsSentOut = transQueueSize(&pConn->reqsSentOut);
  int32_t stateNum = taosHashGetSize(pConn->pQTable);
  int32_t totalReqs = reqsNum + reqsSentOut;

  if (totalReqs >= pInst->shareConnLimit) {
    logConnMissHit(pConn);

    if (pConn->list == NULL && pConn->dstAddr != NULL) {
      pConn->list = taosHashGet((SHashObj*)pThrd->pool, pConn->dstAddr, strlen(pConn->dstAddr));
      if (pConn->list != NULL) {
        tTrace("conn:%p, get connlist:%p from pool for key:%s", pConn, pConn->list, key);
      }
    }
    if (pConn->list && pConn->list->totalSize >= pInst->connLimitNum / 4) {
      tWarn("%s conn:%p, try to remove timeout msg since too many conn created", transLabel(pInst), pConn);

      if (cliConnRemoveTimeoutMsg(pConn)) {
        tWarn("%s conn:%p, succ to remove timeout msg", transLabel(pInst), pConn);
      }
      return 1;
    }
    // check req timeout or not
    return 1;
  }

  return 0;
}

static FORCE_INLINE bool filterToDebug(void* e, void* arg) {
  SCliReq*  pReq = QUEUE_DATA(e, SCliReq, q);
  STraceId* trace = &pReq->msg.info.traceId;
  tGWarn("%s is sent to, and no resp from server", TMSG_INFO(pReq->msg.msgType));
  return false;
}
static FORCE_INLINE void logConnMissHit(SCliConn* pConn) {
  // queue set;
  // QUEUE_INIT(&set);
  SCliThrd* pThrd = pConn->hostThrd;
  STrans*   pInst = pThrd->pInst;
  pConn->heapMissHit++;
  tDebug("conn:%p, has %d reqs, %d sentout and %d status in process, total limit:%d, switch to other conn", pConn,
         transQueueSize(&pConn->reqsToSend), transQueueSize(&pConn->reqsSentOut), taosHashGetSize(pConn->pQTable),
         pInst->shareConnLimit);
  // if (transQueueSize(&pConn->reqsSentOut) >= pInst->shareConnLimit) {
  //   transQueueRemoveByFilter(&pConn->reqsSentOut, filterToDebug, NULL, &set, 1);
  // }
}
#define CLI_FETCH_CONN_TARGET 1

/* Pick (and, while the pool is small, add) a connection for a fetch request. Below the target
 * connection count a fresh connection is taken from the pool or created; above it the least
 * loaded connection is used, which keeps the load spread as requests come and go. */
static int32_t cliGetFetchConn(SCliThrd* pThrd, SCliReq* pReq, SCliConn** ppConn) {
  char    addr[TSDB_FQDN_LEN + 64] = {0};
  char*   ip = EPSET_GET_INUSE_IP(pReq->ctx->epSet);
  int32_t port = EPSET_GET_INUSE_PORT(pReq->ctx->epSet);
  CONN_CONSTRUCT_HASH_KEY(addr, ip, port);

  SHeap*  pHeap = NULL;
  int32_t code = getOrCreateHeap(pThrd->connHeapCache, addr, &pHeap);
  if (code != 0) {
    return code;
  }

  int32_t target = pReq->msg.info.spreadThread ? 1 : CLI_FETCH_CONN_TARGET;
  if (heapSize(pHeap->heap) < target) {
    SCliConn* pNew = NULL;
    code = cliGetOrCreateConn(pThrd, pReq, &pNew);
    if (code == TSDB_CODE_RPC_ASYNC_IN_PROCESS) {
      return code;
    }
    if (code == 0 && pNew != NULL) {
      int32_t addCode = addConnToHeapCache(pThrd->connHeapCache, pNew);
      if (addCode != 0 && addCode != TSDB_CODE_DUP_KEY) {
        tWarn("failed to add conn:%p to heap cache since %s", pNew, tstrerror(addCode));
      }
      *ppConn = pNew;
      return 0;
    }
    if (code != 0 && code != TSDB_CODE_RPC_MAX_SESSIONS && code != TSDB_CODE_RPC_NETWORK_BUSY &&
        code != TSDB_CODE_OUT_OF_MEMORY) {
      return code;
    }
  }

  SCliConn* pTop = NULL;
  if (transHeapGet(pHeap, &pTop) == 0 && pTop != NULL) {
    *ppConn = pTop;
    return 0;
  }

  return TSDB_CODE_RPC_NETWORK_BUSY;
}

static SCliConn* getConnFromHeapCache(SHashObj* pConnHeapCache, char* key) {
  int       code = 0;
  SHeap*    pHeap = NULL;
  SCliConn* pConn = NULL;
  code = getOrCreateHeap(pConnHeapCache, key, &pHeap);
  if (code != 0) {
    tTrace("failed to get conn heap from cache for key:%s", key);
    return NULL;
  }
  code = transHeapGet(pHeap, &pConn);
  if (code != 0) {
    tTrace("failed to get conn from heap cache for key:%s", key);
    return NULL;
  } else {
    tTrace("conn:%p, get conn from heap cache for key:%s", pConn, key);
    if (shouldSWitchToOtherConn(pConn, key)) {
      SCliConn* pNewConn = NULL;
      code = balanceConnHeapCache(pConnHeapCache, pConn, &pNewConn);
      if (code == 1) {
        tTrace("conn:%p, start to handle reqs", pNewConn);
        return pNewConn;
      }
      return NULL;
    }
  }

  return pConn;
}
static int32_t addConnToHeapCache(SHashObj* pConnHeapCacahe, SCliConn* pConn) {
  SHeap*  p = NULL;
  int32_t code = 0;

  if (pConn->heap != NULL) {
    p = pConn->heap;
    tTrace("conn:%p, add to heap cache for key:%s, status:%d, refCnt:%d, add direct", pConn, pConn->dstAddr,
           pConn->inHeap, pConn->reqRefCnt);
  } else {
    code = getOrCreateHeap(pConnHeapCacahe, pConn->dstAddr, &p);
    if (code != 0) {
      return code;
    }
    if (pConn->connnected == 0) {
      int64_t now = taosGetTimestampMs();
      if (now - p->lastConnFailTs < 3000) {
        return TSDB_CODE_RPC_NETWORK_UNAVAIL;
      }
    }
  }

  code = transHeapInsert(p, pConn);
  tTrace("conn:%p, add to heap cache for key:%s, status:%d, refCnt:%d", pConn, pConn->dstAddr, pConn->inHeap,
         pConn->reqRefCnt);
  return code;
}

static int32_t delConnFromHeapCache(SHashObj* pConnHeapCache, SCliConn* pConn) {
  if (pConn->heap != NULL) {
    tTrace("conn:%p, try to delete from heap cache direct", pConn);
    return transHeapDelete(pConn->heap, pConn);
  }

  SHeap* p = taosHashGet(pConnHeapCache, pConn->dstAddr, strlen(pConn->dstAddr));
  if (p == NULL) {
    tTrace("failed to get heap cache for key:%s, no need to del", pConn->dstAddr);
    return 0;
  }
  int32_t code = transHeapDelete(p, pConn);
  if (code != 0) {
    tTrace("conn:%p, failed delete from heap cache since %s", pConn, tstrerror(code));
  }
  return code;
}

static int8_t balanceConnHeapCache(SHashObj* pConnHeapCache, SCliConn* pConn, SCliConn** pNewConn) {
  SCliThrd* pThrd = pConn->hostThrd;
  STrans*   pInst = pThrd->pInst;
  SCliConn* pTopConn = NULL;
  if (pConn->heap != NULL && pConn->inHeap != 0) {
    TAOS_UNUSED(transHeapBalance(pConn->heap, pConn));
    if (transHeapGet(pConn->heap, &pTopConn) == 0 && pConn != pTopConn) {
      int32_t curReqs = REQS_ON_CONN(pConn);
      int32_t topReqs = REQS_ON_CONN(pTopConn);
      if (curReqs > topReqs && topReqs < pInst->shareConnLimit) {
        *pNewConn = pTopConn;
        return 1;
      }
    }
  }
  return 0;
}
// conn heap
int32_t compareHeapNode(const HeapNode* a, const HeapNode* b) {
  SCliConn* args1 = container_of(a, SCliConn, node);
  SCliConn* args2 = container_of(b, SCliConn, node);

  int32_t totalReq1 = REQS_ON_CONN(args1);
  int32_t totalReq2 = REQS_ON_CONN(args2);
  if (totalReq1 > totalReq2) {
    return 0;
  }
  return 1;
}
int32_t transHeapInit(SHeap* heap, int32_t (*cmpFunc)(const HeapNode* a, const HeapNode* b)) {
  heap->heap = heapCreate(cmpFunc);
  if (heap->heap == NULL) {
    return TSDB_CODE_OUT_OF_MEMORY;
  }

  heap->cmpFunc = cmpFunc;
  return 0;
}
void transHeapDestroy(SHeap* heap) {
  if (heap != NULL) {
    heapDestroy(heap->heap);
  }
}
int32_t transHeapGet(SHeap* heap, SCliConn** p) {
  if (heapSize(heap->heap) == 0) {
    *p = NULL;
    return -1;
  }
  HeapNode* minNode = heapMin(heap->heap);
  if (minNode == NULL) {
    *p = NULL;
    return -1;
  }
  *p = container_of(minNode, SCliConn, node);
  return 0;
}
int32_t transHeapInsert(SHeap* heap, SCliConn* p) {
  // impl later
  p->reqRefCnt++;
  if (p->inHeap == 1) {
    tTrace("failed to insert conn:%p since already in heap", p);
    return TSDB_CODE_DUP_KEY;
  }

  heapInsert(heap->heap, &p->node);
  p->inHeap = 1;
  p->lastAddHeapTime = taosGetTimestampMs();
  p->heap = heap;
  return 0;
}
int32_t transHeapDelete(SHeap* heap, SCliConn* p) {
  // impl later
  if (p->connnected == 0) {
    TAOS_UNUSED(transHeapUpdateFailTs(heap, p));
  }

  if (p->inHeap == 0) {
    tTrace("failed to del conn:%p since not in heap", p);
    return 0;
  } else {
    int64_t now = taosGetTimestampMs();
    if (p->forceDelFromHeap == 0 && now - p->lastAddHeapTime < 10000) {
      tTrace("conn:%p, not added/delete to heap frequently", p);
      return TSDB_CODE_RPC_ASYNC_IN_PROCESS;
    }
  }

  p->inHeap = 0;
  p->reqRefCnt--;
  if (p->reqRefCnt == 0) {
    heapRemove(heap->heap, &p->node);
    tTrace("conn:%p, delete from heap", p);
  } else if (p->reqRefCnt < 0) {
    tTrace("conn:%p, has %d reqs, not delete from heap,assert", p, p->reqRefCnt);
  } else {
    tTrace("conn:%p, has %d reqs, not delete from heap", p, p->reqRefCnt);
  }
  return 0;
}

int32_t transHeapUpdateFailTs(SHeap* heap, SCliConn* p) {
  heap->lastConnFailTs = taosGetTimestampMs();
  return 0;
}
int32_t transHeapMayBalance(SHeap* heap, SCliConn* p) {
  if (p->inHeap == 0 || heap == NULL || heap->heap == NULL) {
    return 0;
  }
  SCliThrd* pThrd = p->hostThrd;
  STrans*   pInst = pThrd->pInst;
  int32_t   balanceLimit = pInst->shareConnLimit >= 4 ? pInst->shareConnLimit / 2 : 2;

  SCliConn* topConn = NULL;
  int32_t   code = transHeapGet(heap, &topConn);
  if (code != 0) {
    return code;
  }

  if (topConn == p) return code;

  int32_t reqsOnTop = REQS_ON_CONN(topConn);
  int32_t reqsOnCur = REQS_ON_CONN(p);

  if (reqsOnTop >= balanceLimit && reqsOnCur < balanceLimit) {
    TAOS_UNUSED(transHeapBalance(heap, p));
  }
  return code;
}

int32_t transHeapBalance(SHeap* heap, SCliConn* p) {
  if (p->inHeap == 0 || heap == NULL || heap->heap == NULL) {
    return 0;
  }
  heapRemove(heap->heap, &p->node);
  heapInsert(heap->heap, &p->node);
  return 0;
}

#else
void    transRefCliHandle(void* handle) { return; }
int32_t transUnrefCliHandle(void* handle) { return 0; }
int32_t transReleaseCliHandle(void* handle, int32_t status) {
  int32_t code = 0;

  STransMsg tmsg = {.msgType = TDMT_SCH_TASK_RELEASE,
                    .info.handle = handle,
                    .info.ahandle = (void*)0,
                    .info.qId = (int64_t)handle,
                    code = status};

  SExHandle* exh = transAcquireExHandle(transGetRefMgt(), (int64_t)handle);
  if (exh == NULL) {
    TAOS_CHECK_GOTO(TSDB_CODE_RPC_MODULE_QUIT, NULL, _exception);
  }
  int64_t transId = (int64_t)handle;

  STrans* pTransInst = (STrans*)transAcquireExHandle(transGetInstMgt(), (int64_t)exh->handle);
  transAstraReleaseTaskContext(pTransInst, transId);
  transReleaseExHandle(transGetInstMgt(), (int64_t)exh->handle);

_exception:
  if (code != 0) {
    tError("failed to release handle since %s", tstrerror(code));
  }

  transReleaseExHandle(transGetRefMgt(), (int64_t)handle);
  return code;
}
static int32_t sendAstraRequest(STrans* pTransInst, STransMsg* pReq, STransCtx* ctx, STransSyncMsg* sync) {
  int32_t code = 0;
  int32_t cliVer = 0;

  code = taosVersionStrToInt(td_version, &cliVer);
  if (code) return code;

  if (pReq->msgType != TDMT_STREAM_SYNC_CHECKPOINT || pReq->info.traceId.msgId == 0) {
    TRACE_SET_MSGID(&pReq->info.traceId, tGenIdPI64());
  }
  pReq->type = pTransInst->type;
  pReq->info.connType = pReq->type;
  pReq->info.cliVer = cliVer;
  pReq->info.msgType = pReq->msgType;
  // pReq->info.ahandle = pReq->ahandle;
  if (pReq->info.handle != NULL) {
    pReq->info.qId = (int64_t)pReq->info.handle;
  } else {
    pReq->info.handle = (void*)-1;
  }

  taosThreadMutexLock(&pTransInst->seqMutex);
  pReq->info.seq = pTransInst->seq++;
  if (sync != NULL) {
    sync->seq = pReq->info.seq;
    sync->requestType = pReq->msgType;
  } else {
    code = taosHashPut(pTransInst->seqTable, &pReq->info.seq, sizeof(pReq->info.seq), &pReq->info.msgType,
                       sizeof(pReq->info.msgType));
  }
  pReq->parent = pTransInst;
  taosThreadMutexUnlock(&pTransInst->seqMutex);

  snprintf(RPC_MSG_USER(pReq), sizeof(RPC_MSG_USER(pReq)) - 1, "root");

  if (code) return code;

  int64_t qid = pReq->info.qId;
  bool saveCtx = qid != 0 && ctx != NULL;
  bool inserted = false;
  STransCtx* existing = NULL;
  if (saveCtx) {
    taosThreadMutexLock(&pTransInst->sidMutx);
    existing = taosHashGet(pTransInst->sidTable, &qid, sizeof(qid));
    if (!existing) {
      code = taosHashPut(pTransInst->sidTable, &qid, sizeof(qid), ctx, sizeof(*ctx));
      inserted = code == 0;
    }
  }

  STransMsg queued = *pReq;
  bool drop = qid != 0 && queued.msgType == TDMT_SCH_DROP_TASK;
  if (drop) queued.info.ahandle = NULL;
  if (!code) code = transSendReq(pTransInst, &queued, NULL);
  if (saveCtx) {
    if (code && inserted) {
      int32_t removeCode = taosHashRemove(pTransInst->sidTable, &qid, sizeof(qid));
      if (removeCode)
        tError("failed to remove Astra request context, qid:%" PRId64 ", code:%s", qid, tstrerror(removeCode));
    }
    if (!code && existing) transCtxMerge(existing, ctx);
    taosThreadMutexUnlock(&pTransInst->sidMutx);
  }
  if (!code && drop && pReq->info.ahandle) pTransInst->destroyFp(pReq->info.ahandle);
  if (code && sync == NULL) {
    taosThreadMutexLock(&pTransInst->seqMutex);
    int32_t removeCode = taosHashRemove(pTransInst->seqTable, &pReq->info.seq, sizeof(pReq->info.seq));
    if (removeCode)
      tError("failed to remove Astra sequence:%" PRId64 ", code:%s", (int64_t)pReq->info.seq, tstrerror(removeCode));
    taosThreadMutexUnlock(&pTransInst->seqMutex);
  }
  return code;
}

int32_t transSendRequest(void* shandle, const SEpSet* pEpSet, STransMsg* pReq, STransCtx* ctx) {
  STrans* inst = transAcquireExHandle(transGetInstMgt(), (int64_t)shandle);
  int32_t code = inst ? sendAstraRequest(inst, pReq, ctx, NULL) : TSDB_CODE_RPC_MODULE_QUIT;
  if (inst) transReleaseExHandle(transGetInstMgt(), (int64_t)shandle);
  if (code) {
    transFreeMsg(pReq->pCont);
    pReq->pCont = NULL;
  }
  return code;
}

int32_t transSendRequestWithId(void* shandle, const SEpSet* pEpSet, STransMsg* pReq, int64_t* transpointId) {
  int32_t code = TSDB_CODE_SUCCESS;
  int64_t transId = 0;
  int8_t  idInited = 0;

  STrans* pInst = (STrans*)transAcquireExHandle(transGetInstMgt(), (int64_t)shandle);
  if (pInst == NULL) {
    TAOS_CHECK_GOTO(terrno, NULL, _exception);
  }

  // Keep the handle request-scoped: the caller's slot may be shared by concurrent senders, so the
  // value is published once and only the local copy is used afterwards.
  TAOS_CHECK_GOTO(transAllocHandle(&transId), NULL, _exception);
  *transpointId = transId;

  SExHandle* exh = transAcquireExHandle(transGetRefMgt(), transId);
  if (exh == NULL) {
    TAOS_CHECK_GOTO(TSDB_CODE_RPC_MODULE_QUIT, NULL, _exception);
  }
  idInited = 1;

  pReq->info.handle = (void*)transId;
  pReq->info.qId = transId;
  exh->handle = shandle;

  code = sendAstraRequest(pInst, pReq, NULL, NULL);

_exception:
  if (idInited) transReleaseExHandle(transGetRefMgt(), transId);
  if (code != 0) {
    transFreeMsg(pReq->pCont);
    pReq->pCont = NULL;
    if (transId) {
      (void)atomic_val_compare_exchange_64(transpointId, transId, 0);
      transReleaseExHandle(transGetRefMgt(), transId);
      transRemoveExHandle(transGetRefMgt(), transId);
    }
    tError("failed to send request with id since %s", tstrerror(code));
  }
  if (pInst) transReleaseExHandle(transGetInstMgt(), (int64_t)shandle);
  return code;
}

int32_t transSendRecvWithTimeout(void* shandle, SEpSet* pEpSet, STransMsg* pReq, STransMsg* pRsp, int8_t* epUpdated,
                                 int32_t timeoutMs) {
  int32_t code = 0;
  int64_t ref = 0;
  STransSyncMsg* sync = NULL;
  STrans* inst = transAcquireExHandle(transGetInstMgt(), (int64_t)shandle);
  if (inst == NULL) {
    code = TSDB_CODE_RPC_MODULE_QUIT;
    goto end;
  }
  STransMsg* response = taosMemoryCalloc(1, sizeof(*response));
  if (response == NULL) {
    code = terrno;
    goto end;
  }
  code = transCreateSyncMsg(response, &ref);
  if (code != 0) {
    taosMemoryFree(response);
    goto end;
  }
  sync = taosAcquireRef(transGetSyncMsgMgt(), ref);
  if (sync == NULL) {
    code = terrno;
    goto end;
  }

  pReq->info.syncMsgRef = ref;
  code = sendAstraRequest(inst, pReq, NULL, sync);
  pReq->info.syncMsgRef = 0;
  if (code != 0) goto end;
  pReq->pCont = NULL;  // The queued request owns its body.
  code = timeoutMs > 0 ? tsem2_timewait(sync->pSem, timeoutMs) : tsem2_wait(sync->pSem);
  if (code == 0) {
    *pRsp = *response;
    response->pCont = NULL;
    if (pRsp->msgType == TDMT_SCH_TASK_RELEASE || pRsp->msgType == TDMT_SCH_TASK_RELEASE_RSP) {
      transAstraReleaseTaskContext(inst, pRsp->info.qId);
    }
  }

end:
  if (code != 0) {
    transFreeMsg(pReq->pCont);
    pReq->pCont = NULL;
    pRsp->code = code;
  }
  if (ref > 0) transRemoveExHandle(transGetSyncMsgMgt(), ref);
  if (sync != NULL) transReleaseExHandle(transGetSyncMsgMgt(), ref);
  if (inst != NULL) transReleaseExHandle(transGetInstMgt(), (int64_t)shandle);
  return code;
}
int32_t transSendRecv(void* shandle, const SEpSet* pEpSet, STransMsg* pReq, STransMsg* pRsp) {
  return transSendRecvWithTimeout(shandle, (SEpSet*)pEpSet, pReq, pRsp, NULL, 0);
}
int32_t transSetDefaultAddr(void* shandle, const char* ip, const char* fqdn) { return 0; }
int32_t transAllocHandle(int64_t* refId) {
  SExHandle* exh = taosMemoryCalloc(1, sizeof(SExHandle));
  if (exh == NULL) {
    return terrno;
  }
  exh->refId = transAddExHandle(transGetRefMgt(), exh);
  if (exh->refId < 0) {
    taosMemoryFree(exh);
    return TSDB_CODE_REF_INVALID_ID;
  }

  SExHandle* self = transAcquireExHandle(transGetRefMgt(), exh->refId);
  if (exh != self) {
    taosMemoryFree(exh);
    return TSDB_CODE_REF_INVALID_ID;
  }

  QUEUE_INIT(&exh->q);
  taosInitRWLatch(&exh->latch);
  tDebug("trans alloc sid:%" PRId64 ", malloc:%p", exh->refId, exh);
  *refId = exh->refId;
  return 0;
}
int32_t transFreeConnById(void* pInstRef, int64_t transpointId) {
  int32_t code = 0;
  STrans* pInst = (STrans*)transAcquireExHandle(transGetInstMgt(), (int64_t)pInstRef);
  if (pInst == NULL) {
    return TSDB_CODE_RPC_MODULE_QUIT;
  }
  if (transpointId == 0) {
    tDebug("not free by refId:%" PRId64, transpointId);
    TAOS_CHECK_GOTO(0, NULL, _exception);
  }
_exception:
  if (code != 0) {
    tDebug("failed to free by refId:%" PRId64, transpointId);
  }
  transReleaseExHandle(transGetInstMgt(), (int64_t)pInstRef);

  return code;
}

void* transInitClient(uint32_t ip, uint32_t port, char* label, int numOfThreads, void* fp, void* shandle) {
  return NULL;
}
void transCloseClient(void* arg) { return; }

#endif
