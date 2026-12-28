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

#include "transComm.h"
#include "transLog.h"
#include "tchecksum.h"
#include "transSasl.h"
#include "transTLS.h"
#ifndef NDEBUG
#include "osEnv.h"
#include "osFile.h"
#endif

static TdThreadOnce transModuleInit = PTHREAD_ONCE_INIT;

#ifndef TD_ASTRA_RPC
static char* notify = "a";

typedef struct {
  int       notifyCount;  //
  int       init;         // init or not
  STransMsg msg;
} SSvrRegArg;

typedef enum {
  IP_WHITE_LIST = 0,
  IP_TIME_WHITE_LIST,
} SIpListType;

typedef struct SSvrConn {
  int32_t    ref;
  uv_tcp_t*  pTcp;
  uv_timer_t pTimer;

  queue       queue;
  SConnBuffer readBuf;  // read buf,
  int         inType;
  void*       pInst;    // rpc init
  void*       ahandle;  //
  void*       hostThrd;
  STransQueue resps;

  // SSvrRegArg regArg;
  bool broken;  // conn broken;

  ConnStatus status;

  SIpAddr  serverIp;
  SIpAddr  clientIp;
  uint16_t port;

  char src[IP_RESERVE_CAP];
  char dst[IP_RESERVE_CAP];

  int64_t refId;
  int     spi;
  char    info[64];
  char    user[TSDB_UNI_LEN];  // user ID for the link
  int8_t  userInited;
  char    secret[TSDB_PASSWORD_LEN];
  char    ckey[TSDB_PASSWORD_LEN];  // ciphering key

  char   identifier[128];  // token or user
  int8_t isToken;

  int64_t whiteListVer;
  int64_t dataTimeWhiteListVer;

  // state req dict
  SHashObj* pQTable;
  uv_buf_t* buf;
  int32_t   bufSize;
  queue     wq;  // uv_write_t queue

  int8_t enableSSL;

  STransTLS* pTls;  // TLS connection
  SSaslConn* saslConn;
} SSvrConn;

typedef struct SSvrRespMsg {
  SSvrConn*     pConn;
  STransMsg     msg;
  queue         q;
  STransMsgType type;
  int64_t       seqNum;
  void*         arg;
  FilteFunc     func;
  int8_t        sent;
  SIpListType   ipListType;
} SSvrRespMsg;

typedef struct {
  int64_t           ver;
  SIpWhiteListDual* pList;

} SWhiteUserList;
typedef struct {
  SHashObj* pList;
  int64_t   ver;
} SIpWhiteListTab;

typedef struct {
  SHashObj* pList;
  int64_t   ver;
} SDataTimeWhiteListTab;
// Key of the per-connection async slot map: (conn refId, qid).
typedef struct {
  int64_t refId;
  int64_t qId;
} STransQidSlotKey;

// Upper bound of the per-worker qid slot map, protects memory from abnormal clients/tasks.
#define SRV_QID_SLOT_MAP_LIMIT 8192
// Max time to wait for the transport loop to destroy a connection in rpcCloseConnSync.
#define SRV_CLOSE_WAIT_MS      2000

typedef struct SWorkThrd {
  TdThread     thread;
  uv_connect_t connect_req;
  uv_pipe_t*   pipe;
  uv_os_fd_t   fd;
  uv_loop_t*   loop;
  SAsyncPool*  asyncPool;
  queue        msg;

  queue conn;
  void* pInst;
  bool  quit;

  SIpWhiteListTab* pWhiteList;
  int64_t          whiteListVer;
  int8_t           enableIpWhiteList;

  SDataTimeWhiteListTab* pDataTimeWhiteList;
  int64_t                dataTimeWhiteListVer;
  int8_t                 enableDataTimeWhiteList;

  int32_t connRefMgt;

  // (conn refId, qid) -> async slot used by the last response of that qid on that connection.
  // TDMT_SCH_TASK_RELEASE uses this slot so that it is always delivered after its response.
  SHashObj*     pQidSlotTable;
  TdThreadMutex qidSlotLock;
  int8_t        qidSlotInited;

  int64_t threadId;  // loop thread id, used to detect calls made from the loop thread

  int8_t loopInited;
  int8_t inited;
} SWorkThrd;

typedef struct SServerObj {
  TdThread   thread;
  uv_tcp_t   server;
  uv_loop_t* loop;

  // work thread info
  int         workerIdx;
  int         numOfThreads;
  int         numOfWorkerReady;
  SWorkThrd** pThreadObj;

  uv_pipe_t   pipeListen;
  uv_pipe_t** pipe;
  uint32_t    ip;
  uint32_t    port;
  uv_async_t* pAcceptAsync;  // just to quit from from accept thread
  SIpAddr     addr;
  bool        inited;
  int8_t      ipv6;
} SServerObj;

SIpWhiteListTab* uvWhiteListCreate();
void             uvWhiteListDestroy(SIpWhiteListTab* pWhite);
int32_t          uvWhiteListAdd(SIpWhiteListTab* pWhite, char* user, SIpWhiteListDual* pList, int64_t ver);
void             uvWhiteListUpdate(SIpWhiteListTab* pWhite, SHashObj* pTable);
bool             uvWhiteListCheckConn(SIpWhiteListTab* pWhite, SSvrConn* pConn);
bool             uvWhiteListFilte(SIpWhiteListTab* pWhite, char* user, SIpAddr* pIp, int64_t ver);
void             uvWhiteListSetConnVer(SIpWhiteListTab* pWhite, SSvrConn* pConn);

static void uvAllocConnBufferCb(uv_handle_t* handle, size_t suggested_size, uv_buf_t* buf);
static void uvAllocRecvBufferCb(uv_handle_t* handle, size_t suggested_size, uv_buf_t* buf);
static void uvOnRecvCb(uv_stream_t* cli, ssize_t nread, const uv_buf_t* buf);
static void uvOnTimeoutCb(uv_timer_t* handle);
static void uvOnSendCb(uv_write_t* req, int status);
static void uvOnPipeWriteCb(uv_write_t* req, int status);
static void uvOnAcceptCb(uv_stream_t* stream, int status);
static void uvOnConnectionCb(uv_stream_t* q, ssize_t nread, const uv_buf_t* buf);
static void uvWorkerAsyncCb(uv_async_t* handle);
static void uvAcceptAsyncCb(uv_async_t* handle);
static void uvShutDownCb(uv_shutdown_t* req, int status);
static void uvOnSendAuthWithTLSCb(uv_write_t* req, int status);

static int32_t uvSendAuthWithTLS(SSvrConn* conn);

/*
 * time-consuming task throwed into BG work thread
 */
static void uvWorkDoTask(uv_work_t* req);
static void uvWorkAfterTask(uv_work_t* req, int status);

static void uvWalkCb(uv_handle_t* handle, void* arg);
static void uvFreeCb(uv_handle_t* handle);

static FORCE_INLINE void uvStartSendRespImpl(SSvrRespMsg* smsg);

/* Diagnostic gauge: segmented (bulk fetch) responses accepted for sending but not yet fully written. */
static int64_t g_svrSegInflight = 0;

static int32_t uvPrepareSendData(SSvrRespMsg* msg, uv_buf_t* wb);
static void    uvStartSendResp(SSvrRespMsg* msg);

static void uvNotifyLinkBrokenToApp(SSvrConn* conn);

static FORCE_INLINE void      destroySmsg(SSvrRespMsg* smsg);
static FORCE_INLINE SSvrConn* createConn(void* hThrd);
static FORCE_INLINE void      destroyConn(SSvrConn* conn, bool clear /*clear handle or not*/);

int32_t uvGetConnRefOfThrd(SWorkThrd* thrd) { return thrd ? thrd->connRefMgt : -1; }

static void uvHandleQuit(SSvrRespMsg* msg, SWorkThrd* thrd);
static void uvHandleRelease(SSvrRespMsg* msg, SWorkThrd* thrd);
static void uvHandleResp(SSvrRespMsg* msg, SWorkThrd* thrd);
static void uvHandleRegister(SSvrRespMsg* msg, SWorkThrd* thrd);
static void uvHandleUpdate(SSvrRespMsg* pMsg, SWorkThrd* thrd);
static void uvHandleFreeById(SSvrRespMsg* pMsg, SWorkThrd* thrd);
static void uvHandleReloadTlsConfig(SSvrRespMsg* pMsg, SWorkThrd* thrd);
static void uvHandleCloseConn(SSvrRespMsg* msg, SWorkThrd* thrd);
static void (*transAsyncHandle[])(SSvrRespMsg* msg, SWorkThrd* thrd) = {
    uvHandleResp,    uvHandleQuit,     uvHandleRelease,         uvHandleRegister,
    uvHandleUpdate,  uvHandleFreeById, uvHandleReloadTlsConfig, uvHandleCloseConn};

static void uvDestroyConn(uv_handle_t* handle);

// server and worker thread
static void* transWorkerThread(void* arg);
static void* transAcceptThread(void* arg);

static void destroyWorkThrd(SWorkThrd* pThrd);
static void destroyWorkThrdObj(SWorkThrd* pThrd);

static void sendQuitToWorkThrd(SWorkThrd* pThrd);

// add handle loop
static int32_t addHandleToWorkloop(SWorkThrd* pThrd, char* pipeName);
static int32_t addHandleToAcceptloop(void* arg);

#define SRV_RELEASE_UV(loop)                    \
  do {                                          \
    TAOS_UNUSED(uv_walk(loop, uvWalkCb, NULL)); \
    TAOS_UNUSED(uv_run(loop, UV_RUN_DEFAULT));  \
    TAOS_UNUSED(uv_loop_close(loop));           \
  } while (0);

#define ASYNC_ERR_JRET(thrd)                            \
  do {                                                  \
    if (thrd->quit) {                                   \
      tTrace("worker thread already quit, ignore msg"); \
      goto _return1;                                    \
    }                                                   \
  } while (0)

#ifndef NDEBUG
// Debug-only fault injection used by transport/system tests: when the marker file
// "<logDir>/rpc_force_send_fail" exists, the next query response send is failed once (the
// marker is consumed) so the send-failure path (connection close + peer broken-link handling)
// can be exercised by ordinary tests without a debugger.
static bool srvDebugTakeForcedSendFail(void) {
  if (tsLogDir[0] == '\0') {
    return false;
  }

  char    path[512];
  int32_t len = (int32_t)strlen(tsLogDir);
  char    sep[2] = {0};
  if (len > 0 && tsLogDir[len - 1] != '/' && tsLogDir[len - 1] != '\\') {
    sep[0] = TD_DIRSEP_CHAR;
  }

  int32_t n = snprintf(path, sizeof(path), "%s%srpc_force_send_fail", tsLogDir, sep);
  if (n <= 0 || n >= (int32_t)sizeof(path)) {
    return false;
  }

  if (!taosCheckExistFile(path)) {
    return false;
  }

  (void)taosRemoveFile(path);
  tError("debug fault injection: forced response send failure");
  return true;
}
#endif

// Record the async slot used by the last response of (refId, qId) on this worker thread.
static void srvQidSlotSet(SWorkThrd* pThrd, int64_t refId, int64_t qId, int32_t slot) {
  if (pThrd == NULL || qId == 0 || slot < 0) {
    return;
  }

  taosThreadMutexLock(&pThrd->qidSlotLock);
  if (pThrd->pQidSlotTable != NULL && taosHashGetSize(pThrd->pQidSlotTable) < SRV_QID_SLOT_MAP_LIMIT) {
    STransQidSlotKey key = {.refId = refId, .qId = qId};
    int32_t*          pSlot = taosHashGet(pThrd->pQidSlotTable, &key, sizeof(key));
    if (pSlot != NULL) {
      *pSlot = slot;
    } else {
      int32_t code = taosHashPut(pThrd->pQidSlotTable, &key, sizeof(key), &slot, sizeof(slot));
      if (code != 0) {
        tError("failed to record qid slot, refId:%" PRId64 ", qId:%" PRId64 ", since %s", refId, qId,
               tstrerror(code));
      }
    }
  }
  taosThreadMutexUnlock(&pThrd->qidSlotLock);
}

// Take (and remove) the async slot recorded for (refId, qId); returns -1 if absent.
static int32_t srvQidSlotTake(SWorkThrd* pThrd, int64_t refId, int64_t qId) {
  int32_t slot = -1;
  if (pThrd == NULL || qId == 0) {
    return -1;
  }

  taosThreadMutexLock(&pThrd->qidSlotLock);
  if (pThrd->pQidSlotTable != NULL) {
    STransQidSlotKey key = {.refId = refId, .qId = qId};
    int32_t*         pSlot = taosHashGet(pThrd->pQidSlotTable, &key, sizeof(key));
    if (pSlot != NULL) {
      slot = *pSlot;
      int32_t code = taosHashRemove(pThrd->pQidSlotTable, &key, sizeof(key));
      if (code != 0) {
        tError("failed to remove qid slot, refId:%" PRId64 ", qId:%" PRId64 ", since %s", refId, qId,
               tstrerror(code));
      }
    }
  }
  taosThreadMutexUnlock(&pThrd->qidSlotLock);

  return slot;
}

// Drop all slot entries of a destroyed connection.
static void srvQidSlotRemoveByRef(SWorkThrd* pThrd, int64_t refId) {
  if (pThrd == NULL) {
    return;
  }

  SHashObj* pOld = NULL;
  taosThreadMutexLock(&pThrd->qidSlotLock);
  pOld = pThrd->pQidSlotTable;
  if (pOld != NULL) {
    SHashObj* pNew = taosHashInit(1024, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), false, HASH_NO_LOCK);
    if (pNew != NULL) {
      void* pIter = taosHashIterate(pOld, NULL);
      while (pIter != NULL) {
        STransQidSlotKey* pKey = taosHashGetKey(pIter, NULL);
        if (pKey != NULL && pKey->refId != refId) {
          int32_t code = taosHashPut(pNew, pKey, sizeof(*pKey), pIter, sizeof(int32_t));
          if (code != 0) {
            tError("failed to copy qid slot, refId:%" PRId64 ", qId:%" PRId64 ", since %s", pKey->refId,
                   pKey->qId, tstrerror(code));
          }
        }
        pIter = taosHashIterate(pOld, pIter);
      }
      pThrd->pQidSlotTable = pNew;
    }
  }
  taosThreadMutexUnlock(&pThrd->qidSlotLock);

  if (pOld != NULL && pOld != pThrd->pQidSlotTable) {
    taosHashCleanup(pOld);
  }
}

// Close a connection on the loop thread (the caller must be the loop thread).
static void srvConnCloseInLoop(SWorkThrd* pThrd, int64_t refId) {
  SExHandle* exh = transAcquireExHandle(uvGetConnRefOfThrd(pThrd), refId);
  if (exh == NULL) {
    return;
  }

  SSvrConn* conn = exh->handle;
  transReleaseExHandle(uvGetConnRefOfThrd(pThrd), refId);

  if (conn != NULL) {
    conn->broken = true;
    destroyConn(conn, true);
  }
}

/**
 * Mark the connection broken and synchronously close the real socket.
 *
 * The close request is always queued to async slot 0 so that the loop handles it before any
 * other slot of the same drain pass, and any message queued after the failure (especially
 * TDMT_SCH_TASK_RELEASE) can never be written to the client.
 *
 * @param pThrd  transport worker thread owning the connection.
 * @param refMgt handle reference manager of the worker thread.
 * @param refId  connection handle reference id.
 * @return 0 if the connection has been destroyed, otherwise an error code.
 */
static int32_t srvConnRequestClose(SWorkThrd* pThrd, int32_t refMgt, int64_t refId) {
  if (pThrd == NULL || refId <= 0) {
    return TSDB_CODE_INVALID_PTR;
  }

  if (taosGetSelfPthreadId() == pThrd->threadId) {
    srvConnCloseInLoop(pThrd, refId);
    return 0;
  }

  SSvrRespMsg* m = taosMemoryCalloc(1, sizeof(SSvrRespMsg));
  if (m == NULL) {
    tError("failed to alloc close-conn msg since %s", tstrerror(terrno));
    return terrno;
  }

  m->type = CloseConn;
  m->arg = (void*)(intptr_t)refId;

  int32_t code = transAsyncSendToIdx(pThrd->asyncPool, 0, &m->q);
  if (code != 0) {
    tError("failed to send close-conn msg, refId:%" PRId64 ", code:%s", refId, tstrerror(code));
    taosMemoryFree(m);
    return code;
  }

  int64_t st = taosGetTimestampMs();
  while (taosGetTimestampMs() - st < SRV_CLOSE_WAIT_MS) {
    SExHandle* exh = transAcquireExHandle(refMgt, refId);
    if (exh == NULL) {
      return 0;
    }
    transReleaseExHandle(refMgt, refId);
    taosMsleep(1);
  }

  tError("wait for conn close timeout, refId:%" PRId64, refId);
  return TSDB_CODE_RPC_TIMEOUT;
}

static void uvHandleCloseConn(SSvrRespMsg* msg, SWorkThrd* thrd) {
  int64_t refId = (int64_t)(intptr_t)msg->arg;
  tDebug("conn refId:%" PRId64 ", close requested", refId);
  srvConnCloseInLoop(thrd, refId);
  taosMemoryFree(msg);
}

void uvAllocRecvBufferCb(uv_handle_t* handle, size_t suggested_size, uv_buf_t* buf) {
  SSvrConn*    conn = handle->data;
  SConnBuffer* pBuf = &conn->readBuf;
  int32_t      code = transAllocBuffer(pBuf, buf);
  if (code < 0) {
    tError("conn:%p, failed to alloc buffer, since %s", conn, tstrerror(code));
  }
}

void uvAllocRecvBufferCbSSL(uv_handle_t* handle, size_t suggested_size, uv_buf_t* buf) {
  int32_t     code = 0;
  SSvrConn*   conn = handle->data;
  SSslBuffer* pBuf = &conn->pTls->readBuf;

  code = sslBufferRealloc(pBuf, suggested_size, buf);
  if (code < 0) {
    tError("conn:%p, failed to alloc buffer, since %s", conn, tstrerror(code));
  }
}

// refers specifically to query or insert timeout
static void uvHandleActivityTimeout(uv_timer_t* handle) {
  SSvrConn* conn = handle->data;
  tDebug("%p timeout since no activity", conn);
}

static bool uvCheckIp(SIpRange* pRange, SIpAddr* ip) {
  // impl later
  SIpRange ipUint = {0};
  if (tIpStrToUint(ip, &ipUint) != 0) {
    return false;
  }
  if (pRange->type == 0) {
    SubnetUtils subnet = {0};
    SIpV4Range  range4 = pRange->ipV4;
    if (subnetInit(&subnet, &range4) != 0) {
      return false;
    }
    return subnetCheckIp(&subnet, ipUint.ipV4.ip);
  } else if (pRange->type == 1) {
    return transUtilCheckDualIp(pRange, &ipUint);
  }

  return false;
}
SIpWhiteListTab* uvWhiteListCreate() {
  SIpWhiteListTab* pWhiteList = taosMemoryCalloc(1, sizeof(SIpWhiteListTab));
  if (pWhiteList == NULL) {
    return NULL;
  }

  pWhiteList->pList = taosHashInit(1024, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), 0, HASH_NO_LOCK);
  if (pWhiteList->pList == NULL) {
    taosMemoryFree(pWhiteList);
    return NULL;
  }

  pWhiteList->ver = -1;
  return pWhiteList;
}
void uvWhiteListDestroy(SIpWhiteListTab* pWhite) {
  SHashObj* pWhiteList = pWhite->pList;
  void*     pIter = taosHashIterate(pWhiteList, NULL);
  while (pIter) {
    SWhiteUserList* pUserList = *(SWhiteUserList**)pIter;
    taosMemoryFree(pUserList->pList);
    taosMemoryFree(pUserList);

    pIter = taosHashIterate(pWhiteList, pIter);
  }
  taosHashCleanup(pWhiteList);
  taosMemoryFree(pWhite);
}

int32_t uvWhiteListToStr(SWhiteUserList* plist, char* user, char** ppBuf) {
  if (plist == NULL || user == NULL || ppBuf == NULL) {
    return 0;
  }

  char*   tmp = NULL;
  int32_t tlen = transUtilSWhiteListToStr(plist->pList, &tmp);
  if (tlen < 0) {
    return tlen;
  }

  size_t ulen = strlen(user);
  /* allocate: user + list + some headroom for formatting */
  int32_t bufSize = (int32_t)(ulen + tlen + 64);
  char*   pBuf = taosMemoryCalloc(1, bufSize);
  if (pBuf == NULL) {
    taosMemoryFree(tmp);
    return terrno;
  }

  int32_t len = snprintf(pBuf, bufSize, "user:%s, ver:%" PRId64 ", ip:{%s}", user, plist->ver, tmp);
  taosMemoryFree(tmp);

  if (len < 0) {
    taosMemoryFree(pBuf);
    return len;
  }

  *ppBuf = pBuf;
  return len;
}
void uvWhiteListDebug(SIpWhiteListTab* pWrite) {
  if (!(rpcDebugFlag & DEBUG_DEBUG)) {
    return;
  }
  int32_t   len = 0;
  SHashObj* pWhiteList = pWrite->pList;
  void*     pIter = taosHashIterate(pWhiteList, NULL);
  while (pIter) {
    size_t klen = 0;
    char   user[TSDB_USER_LEN + 1] = {0};
    char*  pUser = taosHashGetKey(pIter, &klen);
    memcpy(user, pUser, klen);

    SWhiteUserList* pUserList = *(SWhiteUserList**)pIter;

    char* buf = NULL;
    len = uvWhiteListToStr(pUserList, user, &buf);
    if (len > 0) {
      tTrace("ip-white-list debug str %s ", buf);
    }
    taosMemoryFree(buf);
    pIter = taosHashIterate(pWhiteList, pIter);
  }
}
int32_t uvWhiteListAdd(SIpWhiteListTab* pWhite, char* user, SIpWhiteListDual* plist, int64_t ver) {
  int32_t   code = 0;
  SHashObj* pWhiteList = pWhite->pList;

  SWhiteUserList** ppUserList = taosHashGet(pWhiteList, user, strlen(user));
  if (ppUserList == NULL || *ppUserList == NULL) {
    SWhiteUserList* pUserList = taosMemoryCalloc(1, sizeof(SWhiteUserList));
    if (pUserList == NULL) {
      return terrno;
    }

    pUserList->ver = ver;
    pUserList->pList = plist;

    code = taosHashPut(pWhiteList, user, strlen(user), &pUserList, sizeof(void*));
    if (code != 0) {
      taosMemoryFree(pUserList);
      return code;
    }
  } else {
    SWhiteUserList* pUserList = *ppUserList;

    taosMemoryFreeClear(pUserList->pList);
    pUserList->ver = ver;
    pUserList->pList = plist;
  }
  uvWhiteListDebug(pWhite);
  return 0;
}

static bool uvWhiteListIsDefaultAddr(SIpAddr* ip) {
  int32_t  code = 0;
  int32_t  lino = 0;
  SIpRange addr4 = {0};
  SIpRange addr6 = {0};

  SIpRange target = {0};
  code = tIpStrToUint(ip, &target);
  TAOS_CHECK_GOTO(code, &lino, _error);

  if (target.type == 0) {
    code = createDefaultIp4Range(&addr4);
    TAOS_CHECK_GOTO(code, &lino, _error);

    if (target.ipV4.ip == addr4.ipV4.ip) {
      return true;
    }

  } else {
    code = createDefaultIp6Range(&addr6);
    TAOS_CHECK_GOTO(code, &lino, _error);

    if (addr6.ipV6.addr[0] == target.ipV6.addr[0] && addr6.ipV6.addr[1] == target.ipV6.addr[1]) {
      return true;
    }
  }

_error:
  if (code != 0) {
    tError("failed to create default ip range since %s", tstrerror(code));
  }
  return false;
}

static char* ip2Str(SIpAddr* p) {
  if (p->type == 0) {
    return p->ipv4;
  } else {
    return p->ipv6;
  }
}
bool uvWhiteListFilte(SIpWhiteListTab* pWhite, char* user, SIpAddr* pIp, int64_t ver) {
  if (pWhite == NULL || user == NULL || pIp == NULL) {
    return false;
  }

  /* Default local addresses are always allowed */
  if (uvWhiteListIsDefaultAddr(pIp)) {
    return true;
  }

  SHashObj* pWhiteList = pWhite->pList;
  if (pWhiteList == NULL) {
    return false;
  }

  SWhiteUserList** ppList = taosHashGet(pWhiteList, user, strlen(user));
  if (ppList == NULL || *ppList == NULL) {
    return false;
  }

  SWhiteUserList* pUserList = *ppList;
  /* if version matches, whitelist is already applied for this connection */
  if (pUserList->ver == ver) {
    return true;
  }

  SIpWhiteListDual* pIpWhiteList = pUserList->pList;
  if (pIpWhiteList == NULL || pIpWhiteList->num <= 0) {
    tError("ip-white-list filter failed, ip:%s, empty white list", ip2Str(pIp));
    return false;
  }

  bool inWhiteList = false;
  bool inBlackList = false;

  /* single pass: set flags; break early on blacklist match */
  for (int i = 0; i < pIpWhiteList->num; i++) {
    SIpRange* pRange = &pIpWhiteList->pIpRanges[i];
    if (!uvCheckIp(pRange, pIp)) {
      continue;
    }
    if (pRange->neg) {
      inBlackList = true;
      break;
    } else {
      inWhiteList = true;
    }
  }

  if (inWhiteList && !inBlackList) {
    return true;
  }

  tError("ip-white-list filter failed, ip:%s inBlockList:%d, inWhiteList:%d", ip2Str(pIp), (int)inBlackList,
         (int)inWhiteList);
  return false;
}
bool uvWhiteListCheckConn(SIpWhiteListTab* pWhite, SSvrConn* pConn) {
  if (pConn->inType == TDMT_MND_STATUS || pConn->inType == TDMT_MND_RETRIEVE_IP_WHITELIST ||
      pConn->inType == TDMT_MND_RETRIEVE_IP_WHITELIST_DUAL || taosIpAddrIsEqual(&pConn->clientIp, &pConn->serverIp) ||
      pWhite->ver == pConn->whiteListVer /*|| strncmp(pConn->user, "_dnd", strlen("_dnd")) == 0*/)
    return true;

  return uvWhiteListFilte(pWhite, pConn->user, &pConn->clientIp, pConn->whiteListVer);
}

void uvWhiteListSetConnVer(SIpWhiteListTab* pWhite, SSvrConn* pConn) {
  // if conn already check by current whiteLis
  pConn->whiteListVer = pWhite->ver;
}
// data time white list
SDataTimeWhiteListTab* uvDataTimeWhiteListCreate(void) {
  SDataTimeWhiteListTab* pWhiteList = taosMemoryCalloc(1, sizeof(SDataTimeWhiteListTab));
  if (pWhiteList == NULL) {
    return NULL;
  }

  pWhiteList->pList = taosHashInit(1024, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), 0, HASH_NO_LOCK);
  if (pWhiteList->pList == NULL) {
    taosMemoryFree(pWhiteList);
    return NULL;
  }

  pWhiteList->ver = -1;
  return pWhiteList;
}

void uvDataTimeWhiteListDestroy(SDataTimeWhiteListTab* pWhite) {
  if (pWhite == NULL) return;

  SHashObj* pWhiteList = pWhite->pList;
  if (pWhiteList != NULL) {
    void* pIter = taosHashIterate(pWhiteList, NULL);
    while (pIter) {
      /* taosHashIterate returns an iterator pointer whose stored value is a pointer
       * to the actual entry (void*). Dereference to get the stored pointer. */
      SUserDateTimeWhiteList* pUserList = *(SUserDateTimeWhiteList**)pIter;
      if (pUserList != NULL) {
        /* free internal arrays */
        tFreeSUserDateTimeWhiteList(pUserList);
        /* free the struct */
        taosMemoryFree(pUserList);
      }
      pIter = taosHashIterate(pWhiteList, pIter);
    }
    taosHashCleanup(pWhiteList);
  }

  taosMemoryFree(pWhite);
}

static int32_t uvDataTimeWhiteListToStr(SUserDateTimeWhiteList* plist, char* user, char** ppBuf) {
  if (plist == NULL || user == NULL || ppBuf == NULL) {
    return 0;
  }

  /* estimate: each item roughly 64 bytes + header */
  int32_t limit = plist->numWhiteLists * sizeof(SDateTimeWhiteListItem) + 128;
  char*   pBuf = taosMemoryCalloc(1, limit);
  if (pBuf == NULL) {
    return 0;
  }

  int32_t written = 0;
  for (int32_t i = 0; i < plist->numWhiteLists; i++) {
    SDateTimeWhiteListItem* pItem = &plist->pWhiteLists[i];
    if (i == 0) {
      written = snprintf(pBuf, limit, "user:%s duration:%" PRId64 ", start:%" PRId64 "; ", user,
                         (int64_t)(pItem->duration), pItem->start);
    } else {
      int32_t rem = limit - written;
      written += snprintf(pBuf + written, rem, "duration:%" PRId64 ", start:%" PRId64 "; ", (int64_t)(pItem->duration),
                          pItem->start);
    }
  }

  *ppBuf = pBuf;
  return written;
}

void uvDataTimeWhiteListDebug(SDataTimeWhiteListTab* pWrite) {
  if (!(rpcDebugFlag & DEBUG_DEBUG) || pWrite == NULL) return;

  SHashObj* pWhiteList = pWrite->pList;
  void*     pIter = taosHashIterate(pWhiteList, NULL);
  while (pIter) {
    size_t klen = 0;
    char   user[TSDB_USER_LEN + 1] = {0};
    char*  pUser = taosHashGetKey(pIter, &klen);
    if (pUser && klen > 0) {
      memcpy(user, pUser, (klen < sizeof(user) ? klen : sizeof(user) - 1));
    }

    SUserDateTimeWhiteList* pUserList = *(SUserDateTimeWhiteList**)pIter;

    char*   pBuf = NULL;
    int32_t len = uvDataTimeWhiteListToStr(pUserList, user, &pBuf);
    if (len > 0 && pBuf != NULL) {
      tDebug("dataTime white list %s", pBuf);
      taosMemoryFree(pBuf);
    }

    pIter = taosHashIterate(pWhiteList, pIter);
  }
}

int32_t uvDataTimeWhiteListAdd(SDataTimeWhiteListTab* pWhite, char* user, SUserDateTimeWhiteList* plist, int64_t ver) {
  if (pWhite == NULL || user == NULL || plist == NULL) return TSDB_CODE_INVALID_PARA;

  SHashObj* pWhiteList = pWhite->pList;
  if (pWhiteList == NULL) return TSDB_CODE_INVALID_PARA;

  /* Check existing entry */
  SUserDateTimeWhiteList** ppUserList = taosHashGet(pWhiteList, user, strlen(user));
  if (ppUserList == NULL || *ppUserList == NULL) {
    /* allocate heap object and take ownership of plist->pWhiteLists */
    SUserDateTimeWhiteList* pNew = taosMemoryCalloc(1, sizeof(SUserDateTimeWhiteList));
    if (pNew == NULL) return terrno;

    pNew->numWhiteLists = plist->numWhiteLists;
    pNew->pWhiteLists = plist->pWhiteLists;
    pNew->ver = ver;

    int32_t code = taosHashPut(pWhiteList, user, strlen(user), &pNew, sizeof(void*));
    if (code != 0) {
      /* put failed: free only the allocated struct, not its internals (owned by caller) */
      taosMemoryFree(pNew);
      return code;
    }

    /* put succeeded: ownership has moved to pNew; clear caller's pointers */
    plist->pWhiteLists = NULL;
    plist->numWhiteLists = 0;
  } else {
    /* replace existing: free old internals and adopt new internals */
    SUserDateTimeWhiteList* pExist = *ppUserList;
    if (pExist->pWhiteLists != NULL) {
      taosMemoryFree(pExist->pWhiteLists);
      pExist->pWhiteLists = NULL;
    }
    pExist->numWhiteLists = plist->numWhiteLists;
    pExist->pWhiteLists = plist->pWhiteLists;
    pExist->ver = ver;
    plist->pWhiteLists = NULL;  // Prevent double-free
    plist->numWhiteLists = 0;   // Clear count too
  }

  return 0;
}

static bool uvDataTimeWhiteListIsDefaultAddr(SIpAddr* ip) {
  if (ip == NULL) return false;

  int32_t  code = 0;
  int32_t  lino = 0;
  SIpRange addr4 = {0};
  SIpRange addr6 = {0};

  SIpRange target = {0};
  code = tIpStrToUint(ip, &target);
  TAOS_CHECK_GOTO(code, &lino, _error);

  if (target.type == 0) {
    code = createDefaultIp4Range(&addr4);
    TAOS_CHECK_GOTO(code, &lino, _error);
    return (target.ipV4.ip == addr4.ipV4.ip);
  } else {
    code = createDefaultIp6Range(&addr6);
    TAOS_CHECK_GOTO(code, &lino, _error);
    return (addr6.ipV6.addr[0] == target.ipV6.addr[0] && addr6.ipV6.addr[1] == target.ipV6.addr[1]);
  }

_error:
  tError("failed to create default ip range since %s", tstrerror(code));
  return false;
}

bool uvListIsTimeInWhiteList(SUserDateTimeWhiteList* pWhiteList) {
  if (pWhiteList == NULL) return false;

  int64_t now = taosGetTimestampSec();
  /* The helper expects an SDateTimeWhiteList view starting at the numWhiteLists field
     inside SUserDateTimeWhiteList. Build that pointer explicitly for clarity. */
  const SDateTimeWhiteList* pList =
      (const SDateTimeWhiteList*)((const char*)pWhiteList + offsetof(SUserDateTimeWhiteList, numWhiteLists));
  return isTimeInDateTimeWhiteList(pList, now);
}
bool uvDataTimeWhiteListFilte(SDataTimeWhiteListTab* pWhite, char* user, SIpAddr* pIp, int64_t ver) {
  if (pWhite == NULL || user == NULL || pIp == NULL) return true;

  SHashObj* pWhiteList = pWhite->pList;
  if (pWhiteList == NULL) return true;

  /* default local addresses always allowed */

  SUserDateTimeWhiteList** ppList = taosHashGet(pWhiteList, user, strlen(user));
  if (ppList == NULL || *ppList == NULL) {
    /* no rule for this user -> allow */
    return true;
  }

  SUserDateTimeWhiteList* pList = *ppList;

  /* version match -> allow */
  // if (pList->ver == ver) return true;

  /* Evaluate time-based rules.
   * The helper isTimeInDateTimeWhiteList expects pointer(s) describing the whitelist.
   * The original code relied on a specific layout; reuse that helper as-is.
   */
  return uvListIsTimeInWhiteList(pList);
}
bool uvDataTimeWhiteListCheckConn(SDataTimeWhiteListTab* pWhite, SSvrConn* pConn) {
  if (pWhite == NULL) {
    return true;
  }
  if (pConn->inType == TDMT_MND_STATUS || pConn->inType == TDMT_MND_RETRIEVE_IP_WHITELIST ||
      pConn->inType == TDMT_MND_RETRIEVE_IP_WHITELIST_DUAL || taosIpAddrIsEqual(&pConn->clientIp, &pConn->serverIp) ||
      pWhite->ver == pConn->dataTimeWhiteListVer /*|| strncmp(pConn->user, "_dnd", strlen("_dnd")) == 0*/)
    return true;

  return uvDataTimeWhiteListFilte(pWhite, pConn->user, &pConn->clientIp, pConn->dataTimeWhiteListVer);
}

void uvDataTimeWhiteListSetVer(SDataTimeWhiteListTab* pWhite, SSvrConn* pConn) {
  // if conn already check by current whiteLis
  pConn->dataTimeWhiteListVer = pWhite->ver;
}

static void uvPerfLog_receive(SSvrConn* pConn, STransMsgHead* pHead, STransMsg* pTransMsg) {
  // if (!(rpcDebugFlag & DEBUG_DEBUG)) {
  //   return;
  // }

  STrans*   pInst = pConn->pInst;
  STraceId* trace = &pHead->traceId;

  int64_t cost = taosGetTimestampUs() - taosNtoh64(pHead->timestamp);
  int64_t threshold = tsRpcRecvLogThreshold * 1000 * 1000;  // in us

  if (pConn->status == ConnNormal && pHead->noResp == 0) {
    if (cost >= threshold) {
      tGWarn(
          "%s conn:%p, %s received from %s, local info:%s, len:%d, cost:%dus, threshold: %d, recv exception, "
          "seqNum:%" PRId64 ", sid:%" PRId64,
          transLabel(pInst), pConn, TMSG_INFO(pTransMsg->msgType), pConn->dst, pConn->src, pTransMsg->contLen,
          (int)cost, (int)threshold, pTransMsg->info.seqNum, pTransMsg->info.qId);
    } else {
      tGDebug("%s conn:%p, %s received from %s, local info:%s, len:%d, cost:%dus, threshold:%dus, seqNum:%" PRId64
              ", sid:%" PRId64,
              transLabel(pInst), pConn, TMSG_INFO(pTransMsg->msgType), pConn->dst, pConn->src, pTransMsg->contLen,
              (int)cost, (int)threshold, pTransMsg->info.seqNum, pTransMsg->info.qId);
    }
  } else {
    if (cost >= threshold) {
      tGWarn(
          "%s conn:%p, %s received from %s, local info:%s, len:%d, noResp:%d, code:%d, cost:%dus, "
          "threshold:%d, recv exception, "
          "seqNum:%" PRId64 ", sid:%" PRId64,
          transLabel(pInst), pConn, TMSG_INFO(pTransMsg->msgType), pConn->dst, pConn->src, pTransMsg->contLen,
          pHead->noResp, pTransMsg->code, (int)(cost), (int)threshold, pTransMsg->info.seqNum, pTransMsg->info.qId);
    } else {
      tGDebug(
          "%s conn:%p, %s received from %s, local info:%s, len:%d, noResp:%d, code:%d, cost:%dus, threshold:%dus, "
          "seqNum:%" PRId64
          ", "
          "sid:%" PRId64,
          transLabel(pInst), pConn, TMSG_INFO(pTransMsg->msgType), pConn->dst, pConn->src, pTransMsg->contLen,
          pHead->noResp, pTransMsg->code, (int)(cost), (int)threshold, pTransMsg->info.seqNum, pTransMsg->info.qId);
    }
  }
  tGTrace("%s handle %p conn:%p translated to app, refId:%" PRIu64, transLabel(pInst), pTransMsg->info.handle, pConn,
          pConn->refId);
}

static int32_t uvMayHandleReleaseReq(SSvrConn* pConn, STransMsgHead* pHead) {
  int32_t code = 0;
  STrans* pInst = pConn->pInst;
  if (pHead->msgType == TDMT_SCH_TASK_RELEASE) {
    int64_t qId = taosNtoh64(pHead->qid);
    if (qId <= 0) {
      tError("conn:%p, recv release, but invalid sid:%" PRId64, pConn, qId);
      code = TSDB_CODE_RPC_NO_STATE;
    } else {
      void* p = taosHashGet(pConn->pQTable, &qId, sizeof(qId));
      if (p == NULL) {
        code = TSDB_CODE_RPC_NO_STATE;
        tTrace("conn:%p, recv release and already released by server sid:%" PRId64, pConn, qId);
      } else {
        SSvrRegArg* arg = p;
        (pInst->cfp)(pInst->parent, &(arg->msg), NULL);
        tTrace("conn:%p, recv release, notify server app, sid:%" PRId64, pConn, qId);

        code = taosHashRemove(pConn->pQTable, &qId, sizeof(qId));
        if (code != 0) {
          tDebug("conn:%p, failed to remove sid:%" PRId64, pConn, qId);
        }
        tTrace("conn:%p, clear state,sid:%" PRId64, pConn, qId);
      }
    }

    STransMsg tmsg = {.code = code,
                      .msgType = pHead->msgType + 1,
                      .info.qId = qId,
                      .info.traceId = pHead->traceId,
                      .info.seqNum = taosNtoh64(pHead->seqNum)};

    SSvrRespMsg* srvMsg = taosMemoryCalloc(1, sizeof(SSvrRespMsg));
    if (srvMsg == NULL) {
      tError("conn:%p, recv release, failed to send release-resp since %s", pConn, tstrerror(terrno));
      transFreeMsgHead(pHead);
      return terrno;
    }
    srvMsg->msg = tmsg;
    srvMsg->type = Normal;
    srvMsg->pConn = pConn;

    transQueuePush(&pConn->resps, &srvMsg->q);

    uvStartSendRespImpl(srvMsg);
    transFreeMsgHead(pHead);
    return TSDB_CODE_RPC_ASYNC_IN_PROCESS;
  }
  return 0;
}

bool uvConnMayGetUserInfo(SSvrConn* pConn, STransMsgHead** ppHead, int32_t* msgLen) {
  if (pConn->userInited) {
    return false;
  }

  STrans*        pInst = pConn->pInst;
  STransMsgHead* pHead = *ppHead;
  int32_t        len = *msgLen;

  int32_t offset = sizeof(pConn->user);
  char*   pUser = pConn->user;
  if (pHead->isToken) {
    offset = sizeof(pConn->identifier);
    pUser = pConn->identifier;
    pConn->isToken = 1;
  } else {
    pConn->isToken = 0;
  }

  if (pHead->withUserInfo) {
    const int32_t required = (int32_t)sizeof(STransMsgHead) + offset;
    if (len < required) {
      // reject packets that cannot contain the declared user info
      tError("conn:%p, withUserInfo set but msgLen %d too short (need %d)", pConn, len, required);
      return false;
    }
    STransMsgHead* tHead = taosMemoryCalloc(1, len - offset);
    if (tHead == NULL) {
      tError("conn:%p, failed to get user info since %s", pConn, tstrerror(terrno));
      return false;
    }
    memcpy((char*)tHead, (char*)pHead, TRANS_MSG_OVERHEAD);
    memcpy((char*)tHead + TRANS_MSG_OVERHEAD, (char*)pHead + TRANS_MSG_OVERHEAD + offset,
           len - sizeof(STransMsgHead) - offset);
    tHead->msgLen = htonl(ntohl(pHead->msgLen) - offset);

    memcpy(pUser, (char*)pHead + TRANS_MSG_OVERHEAD, offset);
    pConn->userInited = 1;

    transFreeMsgHead(pHead);
    *ppHead = tHead;
    *msgLen = len - offset;
    return true;
  }
  return false;
}

static int8_t uvCheckConn(SSvrConn* pConn) {
  SWorkThrd* pThrd = pConn->hostThrd;
  int8_t     status = 0;
  int8_t     forbiddenIp = 0;
  int8_t     timeForbiddenIp = 0;

  if (pConn->isToken) {
    return status;
  }
  if (pThrd->enableIpWhiteList && tsEnableWhiteList) {
    forbiddenIp = !uvWhiteListCheckConn(pThrd->pWhiteList, pConn) ? 1 : 0;
    if (forbiddenIp == 0) {
      uvWhiteListSetConnVer(pThrd->pWhiteList, pConn);
    }
  }

  if (pThrd->enableDataTimeWhiteList) {
    timeForbiddenIp = !uvDataTimeWhiteListCheckConn(pThrd->pDataTimeWhiteList, pConn) ? 1 : 0;
    if (timeForbiddenIp == 0) {
      uvDataTimeWhiteListSetVer(pThrd->pDataTimeWhiteList, pConn);
    }
  }

  if (forbiddenIp) {
    IP_FORBIDDEN_SET_VAL(status, IP_FORBIDDEN_WHITE_LIST);
  }
  if (timeForbiddenIp) {
    IP_FORBIDDEN_SET_VAL(status, IP_FORBIDDEN_DATA_TIME_WHITE_LIST);
  }

  return status;
}
static void uvSetConnInfo(SSvrConn* pConn, SRpcConnInfo* pInfo) {
  pInfo->cliAddr = pConn->clientIp;

  if (pConn->isToken) {
    tstrncpy(pInfo->identifier, pConn->identifier, sizeof(pInfo->identifier));
    pInfo->isToken = 1;
  } else {
    tstrncpy(pInfo->user, pConn->user, sizeof(pInfo->user));
    pInfo->isToken = 0;
  }
}
static bool uvHandleReq(SSvrConn* pConn) {
  STrans*    pInst = pConn->pInst;
  SWorkThrd* pThrd = pConn->hostThrd;

  STransMsgHead* pHead = NULL;
  int8_t         resetBuf = 0;
  int32_t        msgLen = 0;
  int32_t        code = transDumpFromBuffer(&pConn->readBuf, (char**)&pHead, 0, &msgLen);
  if (code != 0) {
    tError("%s conn:%p, read invalid packet since %s", transLabel(pInst), pConn, tstrerror(code));
    return false;
  }
  if (transDecompressMsg((char**)&pHead, &msgLen) < 0) {
    tError("%s conn:%p, recv invalid packet, failed to decompress", transLabel(pInst), pConn);
    transFreeMsgHead(pHead);
    return false;
  }

  if (uvConnMayGetUserInfo(pConn, &pHead, &msgLen) == true) {
    tDebug("%s conn:%p, get user info", transLabel(pInst), pConn);
  } else {
    if (pConn->userInited == 0) {
      transFreeMsgHead(pHead);
      tDebug("%s conn:%p, failed get user info since %s", transLabel(pInst), pConn, tstrerror(terrno));
      return false;
    }
    tTrace("%s conn:%p, no need get user info", transLabel(pInst), pConn);
  }

  if (resetBuf == 0) {
    tTrace("%s conn:%p, not reset read buf", transLabel(pInst), pConn);
  }

  pHead->code = htonl(pHead->code);
  pHead->msgLen = htonl(pHead->msgLen);

  pConn->inType = pHead->msgType;

  int8_t forbiddenIp = uvCheckConn(pConn);

  if (uvMayHandleReleaseReq(pConn, pHead)) {
    return true;
  }

  STransMsg transMsg = {0};
  transMsg.contLen = transContLenFromMsg(pHead->msgLen);
  transMsg.pCont = pHead->content;
  transMsg.msgType = pHead->msgType;
  transMsg.code = pHead->code;

  if (pHead->seqNum == 0) {
    STraceId* trace = &pHead->traceId;
    tGError("%s conn:%p, received invalid seqNum, msgType:%s", transLabel(pInst), pConn, TMSG_INFO(pHead->msgType));
    return false;
  }

  transMsg.info.handle = (void*)transAcquireExHandle(uvGetConnRefOfThrd(pThrd), pConn->refId);
  transMsg.info.refIdMgt = pThrd->connRefMgt;

  // pHead->noResp = 1,
  // 1. server application should not send resp on handle
  // 2. once send out data, cli conn released to conn pool immediately
  // 3. not mixed with persist
  transMsg.info.refId = pHead->noResp == 1 ? -1 : pConn->refId;
  transMsg.info.traceId = pHead->traceId;
  transMsg.info.cliVer = ntohl(pHead->compatibilityVer);
  transMsg.info.forbiddenIp = forbiddenIp;
  transMsg.info.noResp = pHead->noResp == 1 ? 1 : 0;
  transMsg.info.seqNum = taosNtoh64(pHead->seqNum);
  transMsg.info.qId = taosNtoh64(pHead->qid);
  transMsg.info.msgType = pHead->msgType;

  uvPerfLog_receive(pConn, pHead, &transMsg);

  // set up conn info
  uvSetConnInfo(pConn, &(transMsg.info.conn));

  transReleaseExHandle(uvGetConnRefOfThrd(pThrd), pConn->refId);

  if (getenv("TSDB_FETCH_LAT") != NULL && transMsg.msgType == TDMT_SCH_FETCH) {
    tDebug("SREQ ts=%" PRId64 " tid=%" PRId64 " msgId=%" PRId64 " cts=%" PRId64,
          (int64_t)taosGetTimestampUs(), (int64_t)taosGetSelfPthreadId(),
          (int64_t)transMsg.info.traceId.msgId, (int64_t)taosNtoh64(pHead->timestamp));
  }

  (*pInst->cfp)(pInst->parent, &transMsg, NULL);
  return true;
}

static int32_t uvSendAuthWithTLS(SSvrConn* conn) {
  int32_t code = 0;
  int32_t lino = 0;

  uv_write_t* req = taosMemoryCalloc(1, sizeof(uv_write_t));
  if (req == NULL) {
    code = terrno;
    TAOS_CHECK_GOTO(code, &lino, _error);
  }

  req->data = conn;
  uv_buf_t buf = {.base = (char*)conn->saslConn->out.buf, .len = conn->saslConn->out.len};

  int ret = sslWrite(conn->pTls, (uv_stream_t*)conn->pTcp, req, &buf, 1, uvOnSendAuthWithTLSCb);
  if (ret != 0) {
    tError("%s conn:%p, failed to send sasl auth data since %s", transLabel(conn->pInst), conn, uv_strerror(ret));
    code = TSDB_CODE_THIRDPARTY_ERROR;
    TAOS_CHECK_GOTO(code, &lino, _error);
  }

_error:
  if (code != 0) {
    tError("conn %p failed to send auth since %s", conn, tstrerror(code));
  }
  return code;
}
void uvOnRecvCb(uv_stream_t* cli, ssize_t nread, const uv_buf_t* buf) {
  int32_t    code = 0;
  SSvrConn*  conn = cli->data;
  STrans*    pInst = conn->pInst;
  SWorkThrd* pThrd = conn->hostThrd;

  STUB_RAND_NETWORK_ERR(nread);

  if (true == pThrd->quit) {
    tInfo("work thread received quit msg, destroy conn");
    destroyConn(conn, true);
    return;
  }

  code = transSetReadOption((uv_handle_t*)cli);
  if (code != 0) {
    tWarn("%s conn:%p, failed to set recv opt since %s", transLabel(pInst), conn, tstrerror(code));
  }

  SConnBuffer* pBuf = &conn->readBuf;
  if (nread > 0) {
    pBuf->len += nread;
    if (pBuf->len <= TRANS_PACKET_LIMIT) {
      while (transReadComplete(pBuf)) {
        if (true == pBuf->invalid || false == uvHandleReq(conn)) {
          tError("%s conn:%p, read invalid packet, received from %s, local info:%s", transLabel(pInst), conn, conn->dst,
                 conn->src);
          conn->broken = true;
          transUnrefSrvHandle(conn);
          return;
        }
      }
      return;
    } else {
      tError("%s conn:%p, read invalid packet, exceed limit, received from %s, local info:%s", transLabel(pInst), conn,
             conn->dst, conn->src);
      transUnrefSrvHandle(conn);
      return;
    }
  }
  if (nread == 0) {
    return;
  }

  tDebug("%s conn:%p, read error:%s", transLabel(pInst), conn, uv_err_name(nread));
  if (nread < 0) {
    conn->broken = true;
    transUnrefSrvHandle(conn);
  }
}
void uvOnRecvCbSSL(uv_stream_t* cli, ssize_t nread, const uv_buf_t* buf) {
  int32_t    code = 0;
  int32_t    lino = 0;
  SSvrConn*  conn = cli->data;
  STrans*    pInst = conn->pInst;
  SWorkThrd* pThrd = conn->hostThrd;

  STUB_RAND_NETWORK_ERR(nread);

  if (true == pThrd->quit) {
    tInfo("work thread received quit msg, destroy conn");
    destroyConn(conn, true);
    return;
  }

  code = transSetReadOption((uv_handle_t*)cli);
  if (code != 0) {
    tWarn("%s conn:%p, failed to set recv opt since %s", transLabel(pInst), conn, tstrerror(code));
  }

  SConnBuffer* pBuf = &conn->readBuf;
  if (nread > 0) {
    code = sslRead(conn->pTls, pBuf, nread, 0);
    TAOS_CHECK_GOTO(code, &lino, _error);

    if (conn->saslConn) conn->saslConn->isAuthed = 1;
    if (conn->saslConn && sslIsInited(conn->pTls) && !saslAuthIsInited(conn->saslConn)) {
      code = saslConnHandleAuth(conn->saslConn, (const char*)pBuf->buf, pBuf->len);
      TAOS_CHECK_GOTO(code, &lino, _error);

      if (conn->saslConn->out.len == 0) {
        return;
      }

      code = uvSendAuthWithTLS(conn);
      TAOS_CHECK_GOTO(code, &lino, _error);

      pBuf->len = 0;
      return;
    }

    if (sslIsInited(conn->pTls) && (!conn->saslConn || saslAuthIsInited(conn->saslConn)) && pBuf->len <= TRANS_PACKET_LIMIT) {
      while (transReadComplete(pBuf)) {
        if (true == pBuf->invalid || false == uvHandleReq(conn)) {
          tError("%s conn:%p, read invalid packet, received from %s, local info:%s", transLabel(pInst), conn, conn->dst,
                 conn->src);
          conn->broken = true;
          transUnrefSrvHandle(conn);
          return;
        }
      }
      return;
    }
    return;
  } else if (nread == 0) {
    return;
  } else {
    tError("%s conn:%p, read error since %s, received from %s, local info:%s", transLabel(pInst), conn,
           uv_err_name(nread), conn->dst, conn->src);
    conn->broken = true;
    transUnrefSrvHandle(conn);
    return;
  }

  tDebug("%s conn:%p, read error:%s", transLabel(pInst), conn, uv_err_name(nread));
_error:
  if (nread < 0 || code != 0) {
    conn->broken = true;
    transUnrefSrvHandle(conn);
  }
}
void uvAllocConnBufferCb(uv_handle_t* handle, size_t suggested_size, uv_buf_t* buf) {
  buf->len = 2;
  buf->base = taosMemoryCalloc(1, sizeof(char) * buf->len);
  if (buf->base == NULL) {
    tError("failed to alloc conn read buffer since %s", tstrerror(TSDB_CODE_OUT_OF_MEMORY));
  }
}

void uvOnTimeoutCb(uv_timer_t* handle) {
  // opt
  SSvrConn* pConn = handle->data;
  tError("conn:%p, time out", pConn);
}

void uvOnSendCbSSL(uv_write_t* req, int status) {
  int32_t   code = 0;
  int32_t   lino = 0;
  SSvrConn* pConn = req->data;
  STrans*   pInst = pConn->pInst;

  if (status != 0) {
    tDebug("%s conn:%p, failed to send msg since %s", transLabel(pConn), pConn, uv_err_name(status));
    code = TSDB_CODE_THIRDPARTY_ERROR;
    TAOS_CHECK_GOTO(code, &lino, _error);
  }

  tDebug("%s conn:%p, send ssl msg successfully", transLabel(pConn), pConn);
  if (!sslIsInited(pConn->pTls)) {
    tDebug("%s conn:%p, ssl not inited, skip send msg", transLabel(pConn), pConn);
    goto _error;
  }
  // if (!SSL_is_init_finished(pTls->ssl)) {
  //   tDebug("%s conn:%p, ssl not init finished, skip send msg", CONN_GET_INST_LABEL(pConn), pConn);
  //   return;
  // }
_error:
  taosMemoryFree(req);
  return;
}
void uvOnSendCb(uv_write_t* req, int status) {
  STUB_RAND_NETWORK_ERR(status);

  SWReqsWrapper* wrapper = req->data;
  SSvrConn*      conn = wrapper->arg;

  queue src;
  QUEUE_INIT(&src);
  QUEUE_MOVE(&wrapper->node, &src);

  freeWReqToWQ(&conn->wq, wrapper);
  if (conn->enableSSL) {
    sslBufferUnref(&conn->pTls->sendBuf);
  }

  tTrace("%s conn:%p, send data out", transLabel(conn->pInst), conn);

  if (status == 0) {
    while (!QUEUE_IS_EMPTY(&src)) {
      queue* head = QUEUE_HEAD(&src);
      QUEUE_REMOVE(head);

      SSvrRespMsg* smsg = QUEUE_DATA(head, SSvrRespMsg, q);
      STraceId*    trace = &smsg->msg.info.traceId;
      tGDebug("%s conn:%p, msg already send out, seqNum:%" PRId64 ", sid:%" PRId64, transLabel(conn->pInst), conn,
              smsg->msg.info.seqNum, smsg->msg.info.qId);
      if (getenv("TSDB_FETCH_LAT") != NULL) {
        int64_t segBytes = 0;
        for (int32_t i = 0; i < smsg->msg.numSegs; ++i) segBytes += smsg->msg.pSegs[i].len;
        fprintf(stderr, "WRD ts=%" PRId64 " tid=%" PRId64 " msgId=%" PRId64 " segs=%d bytes=%" PRId64 "\n",
                (int64_t)taosGetTimestampUs(), (int64_t)taosGetSelfPthreadId(),
                (int64_t)smsg->msg.info.traceId.msgId, smsg->msg.numSegs, segBytes);
      }
      destroySmsg(smsg);
    }
  } else {
    while (!QUEUE_IS_EMPTY(&src)) {
      queue* head = QUEUE_HEAD(&src);
      QUEUE_REMOVE(head);

      SSvrRespMsg* smsg = QUEUE_DATA(head, SSvrRespMsg, q);
      STraceId*    trace = &smsg->msg.info.traceId;
      tGDebug("%s conn:%p, failed to send, seqNum:%" PRId64 ", sid:%" PRId64 " since %s", transLabel(conn->pInst), conn,
              smsg->msg.info.seqNum, smsg->msg.info.qId, uv_err_name(status));
      destroySmsg(smsg);
    }

    conn->broken = true;
    transUnrefSrvHandle(conn);
    // Actively close the real connection on write failure so the peer never waits forever
    // for a response that could not be written.
    destroyConn(conn, true);
  }
  transUnrefSrvHandle(conn);
}
static void uvOnPipeWriteCb(uv_write_t* req, int status) {
  STUB_RAND_NETWORK_ERR(status);
  if (status == 0) {
    tTrace("success to dispatch conn to work thread");
  } else {
    tError("fail to dispatch conn to work thread since %s", uv_strerror(status));
  }
  if (!uv_is_closing((uv_handle_t*)req->data)) {
    uv_close((uv_handle_t*)req->data, uvFreeCb);
  } else {
    taosMemoryFree(req->data);
  }
  taosMemoryFree(req);
}

static void transDoCrcSegments(STransMsgHead* pHead, int32_t headLen, const SRpcSeg* segs, int32_t numSegs) {
  if (!tsRpcCrcEnable || transCrcDisabledByEnv()) {
    pHead->magicNum = 0;
    return;
  }
  pHead->magicNum = 0;
  TSCKSUM sum = taosCalcChecksum(0, (const uint8_t*)pHead, headLen);
  for (int32_t i = 0; i < numSegs; ++i) {
    if (segs[i].len > 0 && segs[i].pData != NULL) {
      sum = taosCalcChecksum(sum, (const uint8_t*)segs[i].pData, segs[i].len);
    }
  }
  pHead->magicNum = htonl(sum);
}

static int32_t uvPrepareSendData(SSvrRespMsg* smsg, uv_buf_t* wb) {
  SSvrConn*  pConn = smsg->pConn;
  STransMsg* pMsg = &smsg->msg;
  if (pMsg->contLen < 0 || pMsg->contLen >= TRANS_MSG_LIMIT) {
    tError("%s conn:%p, invalid response contLen:%d", transLabel(pConn->pInst), pConn, pMsg->contLen);
    return TSDB_CODE_INVALID_MSG;
  }
  if (pMsg->pCont == 0) {
    pMsg->pCont = (void*)rpcMallocCont(0);
    if (pMsg->pCont == NULL) {
      return terrno;
    }
    pMsg->contLen = 0;
  }
  STransMsgHead* pHead = transHeadFromCont(pMsg->pCont);
  pHead->traceId = pMsg->info.traceId;
  pHead->hasEpSet = pMsg->info.hasEpSet;
  pHead->compatibilityVer = htonl(((STrans*)pConn->pInst)->compatibilityVer);
  pHead->version = TRANS_VER;
  pHead->seqNum = taosHton64(pMsg->info.seqNum);
  pHead->qid = taosHton64(pMsg->info.qId);
  pHead->withUserInfo = pConn->userInited == 0 ? 1 : 0;

  // handle invalid drop_task resp, TD-20098
  // if (pConn->inType == TDMT_SCH_DROP_TASK && pMsg->code == TSDB_CODE_VND_INVALID_VGROUP_ID) {
  //   //  return TSDB_CODE_INVALID_MSG;
  //   return 0;
  // }

  pHead->msgType = (0 == pMsg->msgType ? pConn->inType + 1 : pMsg->msgType);
  // pHead->msgType = pMsg->msgType;
  // pHead->release = smsg->type == Release ? 1 : 0;
  pHead->code = htonl(pMsg->code);
  pHead->msgLen = htonl(pMsg->contLen + sizeof(STransMsgHead));

  char*   msg = (char*)pHead;
  int32_t len = transMsgLenFromCont(pMsg->contLen);
  int32_t segTotal = 0;
  for (int32_t i = 0; i < pMsg->numSegs; ++i) {
    segTotal += pMsg->pSegs[i].len;
  }

  STrans* pInst = pConn->pInst;
  if (pMsg->numSegs > 0) {
    // The segments follow the contiguous header on the wire; they cannot be compressed in place.
    pHead->msgLen = htonl((uint32_t)(len + segTotal));
  } else if (pMsg->info.compressed == 0 && !taosIpAddrIsEqual(&pConn->clientIp, &pConn->serverIp) &&
             pInst->compressSize != -1 && pInst->compressSize < pMsg->contLen) {
    len = transCompressMsg(pMsg->pCont, pMsg->contLen) + sizeof(STransMsgHead);
    pHead->msgLen = (int32_t)htonl((uint32_t)len);
  }
  if (!transFrameLenValid(len)) {
    tError("%s conn:%p, invalid response frame len:%d, contLen:%d, limit:%d", transLabel(pInst), pConn, len,
           pMsg->contLen, (int32_t)TRANS_MSG_LIMIT);
    return TSDB_CODE_INVALID_MSG;
  }

  STraceId* trace = &pMsg->info.traceId;
  tGDebug("%s conn:%p, %s is sent to %s, local info:%s, len:%d, seqNum:%" PRId64 ", sid:%" PRId64, transLabel(pInst),
          pConn, TMSG_INFO(pHead->msgType), pConn->dst, pConn->src, len + segTotal, pMsg->info.seqNum, pMsg->info.qId);

  wb->base = (char*)pHead;
  wb->len = len;

  int64_t crcT0 = getenv("TSDB_FETCH_LAT") != NULL ? taosGetTimestampUs() : 0;
  if (pMsg->numSegs > 0) {
    transDoCrcSegments(pHead, len, pMsg->pSegs, pMsg->numSegs);
  } else {
    TAOS_UNUSED(transDoCrc((char*)pHead, len));
  }
  if (crcT0 != 0) {
    fprintf(stderr, "SCRC ts=%" PRId64 " tid=%" PRId64 " len=%d segs=%d crcUs=%" PRId64 "\n",
            (int64_t)taosGetTimestampUs(), (int64_t)taosGetSelfPthreadId(), len, pMsg->numSegs,
            (int64_t)(taosGetTimestampUs() - crcT0));
  }
  return 0;
}

static int32_t uvBuildToSendData(SSvrConn* pConn, uv_buf_t** ppBuf, int32_t* bufNum, queue* toSendQ) {
  int32_t code = 0;
  int32_t size = transQueueSize(&pConn->resps);
  tTrace("%s conn:%p, has %d msg to send", transLabel(pConn->pInst), pConn, size);
  if (size == 0) {
    return 0;
  }

  if (pConn->bufSize < size) {
    pConn->buf = taosMemoryRealloc(pConn->buf, size * sizeof(uv_buf_t));
    if (pConn->buf == NULL) {
      return terrno;
    }
    pConn->bufSize = size;
  }
  uv_buf_t* pWb = pConn->buf;

  int32_t count = 0;
#define UV_BUF_BATCH_MAX 512

  while (transQueueSize(&pConn->resps) > 0) {
    queue*       head = (queue*)tranQueueHead(&pConn->resps);
    SSvrRespMsg* pNext = QUEUE_DATA(head, SSvrRespMsg, q);
    int32_t      need = 1 + pNext->msg.numSegs;
    if (count > 0 && count + need > UV_BUF_BATCH_MAX) {
      // Leave the rest for the next write; one uv_write cannot carry an unbounded iovec array.
      break;
    }
    if (count + need > pConn->bufSize) {
      int32_t   newSize = count + need;
      uv_buf_t* pNew = taosMemoryRealloc(pConn->buf, newSize * sizeof(uv_buf_t));
      if (pNew == NULL) {
        return terrno;
      }
      pConn->buf = pNew;
      pConn->bufSize = newSize;
    }
    queue*       el = transQueuePop(&pConn->resps);
    SSvrRespMsg* pMsg = QUEUE_DATA(el, SSvrRespMsg, q);
    uv_buf_t     wb;
    code = uvPrepareSendData(pMsg, &wb);
    if (code != 0) {
      destroySmsg(pMsg);
      return code;
    }
    pWb = pConn->buf;
    pWb[count++] = wb;
    for (int32_t i = 0; i < pMsg->msg.numSegs; ++i) {
      pWb[count++] = uv_buf_init((char*)pMsg->msg.pSegs[i].pData, pMsg->msg.pSegs[i].len);
    }
    pMsg->sent = 1;
    QUEUE_PUSH(toSendQ, &pMsg->q);
  }

  if (count == 0) {
    return 0;
  }

  *bufNum = count;
  *ppBuf = pWb;

  return 0;
}

static FORCE_INLINE void uvStartSendRespImpl(SSvrRespMsg* smsg) {
  int32_t   code = 0;
  SSvrConn* pConn = smsg->pConn;
  if (pConn->broken) {
    // A broken connection must never stay half-open: close the real socket so the client can
    // detect the failure instead of waiting for a response that will never be written.
    tError("%s conn:%p, broken, close connection", transLabel(pConn->pInst), pConn);
    destroyConn(pConn, true);
    return;
  }
  int32_t size = transQueueSize(&pConn->resps);
  if (size == 0) {
    tTrace("%s conn:%p, has %d msg to send", transLabel(pConn->pInst), pConn, size);
    return;
  }

  uv_write_t* req = allocWReqFromWQ(&pConn->wq, pConn);
  if (req == NULL) {
    uError("%s conn:%p, failed to alloc write req since %s", transLabel(pConn->pInst), pConn, tstrerror(terrno));
    transUnrefSrvHandle(pConn);
    destroyConn(pConn, true);
    return;
  }
  SWReqsWrapper* pWreq = req->data;

  uv_buf_t* pBuf = NULL;
  int32_t   bufNum = 0;
  code = uvBuildToSendData(pConn, &pBuf, &bufNum, &pWreq->node);
  if (code != 0) {
    tError("%s conn:%p, failed to build send data since %s", transLabel(pConn->pInst), pConn, tstrerror(code));
    while (!QUEUE_IS_EMPTY(&pWreq->node)) {
      queue* head = QUEUE_HEAD(&pWreq->node);
      QUEUE_REMOVE(head);
      SSvrRespMsg* respMsg = QUEUE_DATA(head, SSvrRespMsg, q);
      destroySmsg(respMsg);
    }
    freeWReqToWQ(&pConn->wq, req->data);
    destroyConn(pConn, true);
    return;
  }
  if (bufNum == 0) {
    tDebug("%s conn:%p, no data to send", transLabel(pConn->pInst), pConn);
    return;
  }

  transRefSrvHandle(pConn);
  if (pConn->enableSSL == 0) {
    int32_t ret = uv_write(req, (uv_stream_t*)pConn->pTcp, pBuf, bufNum, uvOnSendCb);
    if (ret != 0) {
      tError("conn:%p, failed to write data since %s", pConn, uv_err_name(ret));
      code = TSDB_CODE_THIRDPARTY_ERROR;
    }
  } else {
    code = sslWrite(pConn->pTls, (uv_stream_t*)pConn->pTcp, req, pBuf, bufNum, uvOnSendCb);
  }

  if (code != 0) {
    pConn->broken = true;
    while (!QUEUE_IS_EMPTY(&pWreq->node)) {
      queue* head = QUEUE_HEAD(&pWreq->node);
      QUEUE_REMOVE(head);
      SSvrRespMsg* smsg = QUEUE_DATA(head, SSvrRespMsg, q);
      destroySmsg(smsg);
    }
    freeWReqToWQ(&pConn->wq, req->data);

    transUnrefSrvHandle(pConn);
    destroyConn(pConn, true);
  }
}
int32_t uvMayHandleReleaseResp(SSvrRespMsg* pMsg) {
  int32_t   code = 0;
  SSvrConn* pConn = pMsg->pConn;
  int64_t   qid = pMsg->msg.info.qId;
  if (pMsg->msg.msgType == TDMT_SCH_TASK_RELEASE && qid > 0) {
    SSvrRegArg* p = taosHashGet(pConn->pQTable, &qid, sizeof(qid));
    if (p == NULL) {
      tError("%s conn:%p, already release sid:%" PRId64, transLabel(pConn->pInst), pConn, qid);
      return TSDB_CODE_RPC_NO_STATE;
    } else {
      transFreeMsg(p->msg.pCont);
      code = taosHashRemove(pConn->pQTable, &qid, sizeof(qid));
      if (code != 0) {
        tError("%s conn:%p, failed to release sid:%" PRId64 " since %s", transLabel(pConn->pInst), pConn, qid,
               tstrerror(code));
      }
    }
  }
  return 0;
}
static void uvStartSendResp(SSvrRespMsg* smsg) {
  // impl
  SSvrConn* pConn = smsg->pConn;
  if (uvMayHandleReleaseResp(smsg) == TSDB_CODE_RPC_NO_STATE) {
    destroySmsg(smsg);
    return;
  }

  if (smsg->msg.numSegs > 0) {
    (void)atomic_add_fetch_64(&g_svrSegInflight, 1);
  }
  transQueuePush(&pConn->resps, &smsg->q);
  uvStartSendRespImpl(smsg);
  return;
}

static FORCE_INLINE void destroySmsg(SSvrRespMsg* smsg) {
  if (smsg == NULL) {
    return;
  }
  if (smsg->msg.releaseSegs != NULL) {
    int64_t inflight = atomic_add_fetch_64(&g_svrSegInflight, -1) - 1;
    if (getenv("TSDB_FETCH_LAT") != NULL) {
      tDebug("SEGREL ts=%" PRId64 " tid=%" PRId64 " msgId=%" PRId64 " contLen=%d inflight=%" PRId64,
            (int64_t)taosGetTimestampUs(), (int64_t)taosGetSelfPthreadId(),
            (int64_t)smsg->msg.info.traceId.msgId, smsg->msg.contLen, inflight);
    }
    smsg->msg.releaseSegs(smsg->msg.segsCtx);
    smsg->msg.releaseSegs = NULL;
  }
  transFreeMsg(smsg->msg.pCont);
  taosMemoryFree(smsg);
}
static FORCE_INLINE void destroySmsgWrapper(void* smsg, void* param) { destroySmsg((SSvrRespMsg*)smsg); }

static void destroyAllConn(SWorkThrd* pThrd) {
  tTrace("thread %p destroy all conn ", pThrd);
  while (!QUEUE_IS_EMPTY(&pThrd->conn)) {
    queue* h = QUEUE_HEAD(&pThrd->conn);
    QUEUE_REMOVE(h);
    QUEUE_INIT(h);

    SSvrConn* c = QUEUE_DATA(h, SSvrConn, queue);
    while (c->ref >= 2) {
      transUnrefSrvHandle(c);
    }
    transUnrefSrvHandle(c);
  }
}
void uvWorkerAsyncCb(uv_async_t* handle) {
  SAsyncItem* item = handle->data;
  SWorkThrd*  pThrd = item->pThrd;
  SSvrConn*   conn = NULL;

  queue       wq;
  QUEUE_INIT(&wq); 

  // batch process to avoid to lock/unlock frequently
  if (taosThreadMutexLock(&item->mtx) != 0) {
    tError("failed to lock mutex");
  }

  QUEUE_MOVE(&item->qmsg, &wq);

  if (taosThreadMutexUnlock(&item->mtx) != 0) {
    tError("failed to unlock mutex");
  }

  while (!QUEUE_IS_EMPTY(&wq)) {
    queue* head = QUEUE_HEAD(&wq);
    QUEUE_REMOVE(head);

    SSvrRespMsg* msg = QUEUE_DATA(head, SSvrRespMsg, q);
    if (msg == NULL) {
      tError("unexcept occurred, continue");
      continue;
    }

    // release handle to rpc init
    if (msg->type == Quit || msg->type == Update || msg->type == ReloadTLS || msg->type == CloseConn) {
      (*transAsyncHandle[msg->type])(msg, pThrd);
    } else {
      STransMsg transMsg = msg->msg;

      SExHandle* exh1 = transMsg.info.handle;
      int64_t    refId = transMsg.info.refId;
      msg->seqNum = transMsg.info.seqNum;

      SExHandle* exh2 = transAcquireExHandle(uvGetConnRefOfThrd(pThrd), refId);
      if (exh2 == NULL || exh1 != exh2) {
        tTrace("handle except msg %p, ignore it", exh1);
        // A failed acquire took no reference, so only a mismatched one is given back.
        if (exh2 != NULL) {
          transReleaseExHandle(uvGetConnRefOfThrd(pThrd), refId);
        }
        destroySmsg(msg);
        continue;
      }
      msg->pConn = exh1->handle;
      transReleaseExHandle(uvGetConnRefOfThrd(pThrd), refId);
      (*transAsyncHandle[msg->type])(msg, pThrd);
    }
  }
}
#ifdef BUILD_TEST_SEAM
/* Test-only entry: drain a queue holding a single message that carries only
 * (exh, refId) of ref set refMgt through the worker loop above, without a
 * libuv loop or a real connection. */
void tdSeamTest_drainAsyncMsg(int32_t refMgt, SExHandle* exh, int64_t refId) {
  SWorkThrd    thrd = {0};
  SAsyncItem   item = {0};
  uv_async_t   async;
  SSvrRespMsg* msg = (SSvrRespMsg*)taosMemoryCalloc(1, sizeof(SSvrRespMsg));

  thrd.connRefMgt = refMgt;
  item.pThrd = &thrd;
  QUEUE_INIT(&item.qmsg);
  (void)taosThreadMutexInit(&item.mtx, NULL);

  msg->msg.info.handle = exh;
  msg->msg.info.refId = refId;
  msg->type = Normal;
  QUEUE_PUSH(&item.qmsg, &msg->q);

  memset(&async, 0, sizeof(async));
  async.data = &item;
  uvWorkerAsyncCb(&async);

  (void)taosThreadMutexDestroy(&item.mtx);
}
#endif
static void uvWalkCb(uv_handle_t* handle, void* arg) {
  if (!uv_is_closing(handle)) {
    uv_close(handle, NULL);
  }
}
static void uvFreeCb(uv_handle_t* handle) {
  //
  taosMemoryFree(handle);
}

static void uvAcceptAsyncCb(uv_async_t* async) {
  SServerObj* srv = async->data;
  tDebug("close server port %d", srv->port);
  uv_walk(srv->loop, uvWalkCb, NULL);
}

static void uvShutDownCb(uv_shutdown_t* req, int status) {
  if (status != 0) {
    tDebug("conn failed to shut down:%s", uv_err_name(status));
  }
  uv_close((uv_handle_t*)req->handle, uvDestroyConn);
  taosMemoryFree(req);
}

static void uvOnSendAuthWithTLSCb(uv_write_t* req, int status) {
  int32_t   code = 0;
  int32_t   lino = 0;
  SSvrConn* pConn = req->data;
  STrans*   pInst = pConn->pInst;

  if (status != 0) {
    tDebug("%s conn:%p, failed to send sasl auth data since %s", transLabel(pConn), pConn, uv_err_name(status));
    code = TSDB_CODE_THIRDPARTY_ERROR;
    TAOS_CHECK_GOTO(code, &lino, _error);
  } else {
    tDebug("%s conn:%p, send sasl auth data successfully", transLabel(pConn), pConn);
  }
  saslBufferClear(&pConn->saslConn->out);

_error:
  taosMemoryFree(req);
  return;
}
static void uvWorkDoTask(uv_work_t* req) {
  // doing time-consumeing task
  // only auth conn currently, add more func later
  tTrace("conn:%p, start to be processed in BG Thread", req->data);
  return;
}

static void uvWorkAfterTask(uv_work_t* req, int status) {
  if (status != 0) {
    tTrace("conn:%p, failed to processed ", req->data);
  }
  // Done time-consumeing task
  // add more func later
  // this func called in main loop
  tTrace("conn:%p, already processed ", req->data);
  taosMemoryFree(req);
}

void uvOnAcceptCb(uv_stream_t* stream, int status) {
  if (status == -1) {
    return;
  }
  SServerObj* pObj = container_of(stream, SServerObj, server);

  uv_tcp_t* cli = (uv_tcp_t*)taosMemoryMalloc(sizeof(uv_tcp_t));
  if (cli == NULL) return;

  int err = uv_tcp_init(pObj->loop, cli);
  if (err != 0) {
    tError("failed to create tcp:%s", uv_err_name(err));
    taosMemoryFree(cli);
    return;
  }
  err = uv_accept(stream, (uv_stream_t*)cli);
  if (err == 0) {
#if defined(WINDOWS) || defined(DARWIN)
    if (pObj->numOfWorkerReady < pObj->numOfThreads) {
      tError("worker-threads are not ready for all, need %d instead of %d.", pObj->numOfThreads,
             pObj->numOfWorkerReady);
      uv_close((uv_handle_t*)cli, uvFreeCb);
      return;
    }
#endif

    uv_write_t* wr = (uv_write_t*)taosMemoryMalloc(sizeof(uv_write_t));
    if (wr == NULL) {
      tError("failed to accept since %s", tstrerror(TSDB_CODE_OUT_OF_MEMORY));
      return;
    }

    wr->data = cli;
    uv_buf_t buf = uv_buf_init((char*)notify, strlen(notify));

    pObj->workerIdx = (pObj->workerIdx + 1) % pObj->numOfThreads;

    tTrace("new connection accepted by main server, dispatch to %dth worker-thread", pObj->workerIdx);

    TAOS_UNUSED(
        uv_write2(wr, (uv_stream_t*)&(pObj->pipe[pObj->workerIdx][0]), &buf, 1, (uv_stream_t*)cli, uvOnPipeWriteCb));
  } else {
    if (!uv_is_closing((uv_handle_t*)cli)) {
      tError("failed to accept tcp:%s", uv_err_name(err));
      uv_close((uv_handle_t*)cli, uvFreeCb);
    } else {
      tError("failed to accept tcp:%s", uv_err_name(err));
      taosMemoryFree(cli);
    }
  }
}
void uvGetSockInfo(struct sockaddr* addr, SIpAddr* ip) {
  if (addr->sa_family == AF_INET) {
    struct sockaddr_in* addr_in = (struct sockaddr_in*)addr;
    if (inet_ntop(AF_INET, &addr_in->sin_addr, ip->ipv4, INET_ADDRSTRLEN) == NULL) {
      uInfo("failed to convert ipv4 address");
    }
    ip->type = 0;
    ip->port = ntohs(addr_in->sin_port);
    ip->mask = 32;
  } else if (addr->sa_family == AF_INET6) {
    struct sockaddr_in6* addr_in = (struct sockaddr_in6*)addr;
    ip->port = ntohs(addr_in->sin6_port);

    // Check for IPv4-mapped IPv6 address (::ffff:x.x.x.x)
    if (IN6_IS_ADDR_V4MAPPED(&addr_in->sin6_addr)) {
      // Convert IPv4-mapped IPv6 address to IPv4
      struct in_addr ipv4_addr;
      memcpy(&ipv4_addr, ((const uint8_t*)&addr_in->sin6_addr) + 12, sizeof(ipv4_addr));
      if (inet_ntop(AF_INET, &ipv4_addr, ip->ipv4, INET_ADDRSTRLEN) == NULL) {
        uInfo("failed to convert ipv4-mapped ipv6 address to ipv4");
      }
      ip->type = 0;
      ip->mask = 32;
    } else {
      // Pure IPv6 address
      if (inet_ntop(AF_INET6, &addr_in->sin6_addr, ip->ipv6, INET6_ADDRSTRLEN) == NULL) {
        uInfo("failed to convert ipv6 address");
      }
      ip->type = 1;
      ip->mask = 128;
    }
  }
}
void uvOnConnectionCb(uv_stream_t* q, ssize_t nread, const uv_buf_t* buf) {
  int32_t code = 0;
  STUB_RAND_NETWORK_ERR(nread);
  if (nread < 0) {
    if (nread != UV_EOF) {
      tError("read error %s", uv_err_name(nread));
    }
    // TODO(log other failure reason)
    tWarn("failed to create connect:%p since %s", q, uv_err_name(nread));
    taosMemoryFree(buf->base);
    uv_close((uv_handle_t*)q, NULL);
    return;
  }
  // free memory allocated by
  if (nread != strlen(notify) || strncmp(buf->base, notify, strlen(notify)) != 0) {
    tError("failed to read pip ");
    taosMemoryFree(buf->base);
    uv_close((uv_handle_t*)q, NULL);
    return;
  }

  taosMemoryFree(buf->base);

  SWorkThrd* pThrd = q->data;

  uv_pipe_t* pipe = (uv_pipe_t*)q;
  if (!uv_pipe_pending_count(pipe)) {
    tError("No pending count");
    // uv_close((uv_handle_t*)q, NULL);
    return;
  }
  if (pThrd->quit) {
    tWarn("thread already received quit msg, ignore incoming conn");
    // uv_close((uv_handle_t*)q, NULL);
    return;
  }

  SSvrConn* pConn = createConn(pThrd);
  if (pConn == NULL) {
    // uv_close((uv_handle_t*)q, NULL);
    return;
  }

  if ((code = uv_accept(q, (uv_stream_t*)(pConn->pTcp))) == 0) {
    uv_os_fd_t fd;
    TAOS_UNUSED(uv_fileno((const uv_handle_t*)pConn->pTcp, &fd));
    tTrace("conn:%p, created, fd:%d", pConn, fd);

    struct sockaddr_storage peername, sockname;
    // Get and valid the peer info
    int addrlen = sizeof(peername);
    if ((code = uv_tcp_getpeername(pConn->pTcp, (struct sockaddr*)&peername, &addrlen)) != 0) {
      tError("conn:%p, failed to get peer info since %s", pConn, uv_strerror(code));
      transUnrefSrvHandle(pConn);
      return;
    }

    if (peername.ss_family != AF_INET && peername.ss_family != AF_INET6) {
      tError("conn:%p, failed to get peer info since only IPv4 and IPv6 are supported", pConn);
      transUnrefSrvHandle(pConn);
      return;
    }

    // Get and valid the sock info
    addrlen = sizeof(sockname);
    if ((code = uv_tcp_getsockname(pConn->pTcp, (struct sockaddr*)&sockname, &addrlen)) != 0) {
      tError("conn:%p, failed to get local info since %s", pConn, uv_strerror(code));
      transUnrefSrvHandle(pConn);
      return;
    }
    if (sockname.ss_family != AF_INET && peername.ss_family != AF_INET6) {
      tError("conn:%p, failed to get sock info since only IPv4 and IPv6 are supported", pConn);
      transUnrefSrvHandle(pConn);
      return;
    }

    TAOS_UNUSED(transSockInfo2Str((struct sockaddr*)&peername, pConn->dst, sizeof(pConn->dst)));
    TAOS_UNUSED(transSockInfo2Str((struct sockaddr*)&sockname, pConn->src, sizeof(pConn->src)));

    uvGetSockInfo((struct sockaddr*)&peername, &pConn->clientIp);
    uvGetSockInfo((struct sockaddr*)&sockname, &pConn->serverIp);

    pConn->port = pConn->clientIp.port;

    code = transSetConnOption((uv_tcp_t*)pConn->pTcp, 20);
    if (code != 0) {
      tWarn("failed to set tcp option since %s", tstrerror(code));
    }

    void (*pAllocCb)(uv_handle_t*, size_t, uv_buf_t*) = uvAllocRecvBufferCb;
    void (*pRecvCb)(uv_stream_t*, ssize_t, const uv_buf_t*) = uvOnRecvCb;
    if (pConn->enableSSL) {
      pAllocCb = uvAllocRecvBufferCbSSL;
      pRecvCb = uvOnRecvCbSSL;
      sslSetMode(pConn->pTls, 0);
    }

    code = uv_read_start((uv_stream_t*)(pConn->pTcp), pAllocCb, pRecvCb);
    if (code != 0) {
      tWarn("conn:%p, failed to start to read since %s", pConn, uv_err_name(code));
      transUnrefSrvHandle(pConn);
      return;
    }

    if (pConn->saslConn && sslIsInited(pConn->pTls) && !saslAuthIsInited(pConn->saslConn)) {
      code = saslConnHandleAuth(pConn->saslConn, NULL, 0);
      if (code != 0) {
        tWarn("conn:%p, failed to handle auth since %s", pConn, tstrerror(code));
        transUnrefSrvHandle(pConn);
        return;
      }

      if (pConn->saslConn->out.len == 0) {
        tDebug("conn:%p, no need to send auth data", pConn);
        return;
      }

      code = uvSendAuthWithTLS(pConn);
      if (code != 0) {
        tWarn("conn:%p, failed to handle auth since %s", pConn, tstrerror(code));
        transUnrefSrvHandle(pConn);
        return;
      }

      if (!saslAuthIsInited(pConn->saslConn)) {
        tDebug("conn:%p, need to do sasl auth", pConn);
      } else {
        tDebug("conn:%p, sasl auth done", pConn);
      }
    }

  } else {
    tDebug("failed to create new connection reason %s", uv_err_name(code));
    transUnrefSrvHandle(pConn);
  }
}

void* transAcceptThread(void* arg) {
  // opt
  setThreadName("trans-accept");
  taosSetCpuAffinity(THREAD_CAT_MANAGEMENT);
  SServerObj* srv = (SServerObj*)arg;
  TAOS_UNUSED(uv_run(srv->loop, UV_RUN_DEFAULT));

  return NULL;
}
void uvOnPipeConnectionCb(uv_connect_t* connect, int status) {
  STUB_RAND_NETWORK_ERR(status);
  if (status != 0) {
    return;
  };

  SWorkThrd* pThrd = container_of(connect, SWorkThrd, connect_req);
  TAOS_UNUSED(uv_read_start((uv_stream_t*)pThrd->pipe, uvAllocConnBufferCb, uvOnConnectionCb));
}
static int32_t addHandleToWorkloop(SWorkThrd* pThrd, char* pipeName) {
  int32_t code = 0;
  pThrd->loop = (uv_loop_t*)taosMemoryMalloc(sizeof(uv_loop_t));
  if (pThrd->loop == NULL) {
    return terrno;
  }

  if ((code = uv_loop_init(pThrd->loop)) != 0) {
    tError("failed to init loop since %s", uv_err_name(code));
    return TSDB_CODE_THIRDPARTY_ERROR;
  }
  pThrd->loopInited = 1;

#if defined(WINDOWS) || defined(DARWIN)
  code = uv_pipe_init(pThrd->loop, pThrd->pipe, 1);
  if (code != 0) {
    tError("failed to init pip since %s", uv_err_name(code));
    return TSDB_CODE_THIRDPARTY_ERROR;
  }
#else
  code = uv_pipe_init(pThrd->loop, pThrd->pipe, 1);
  if (code != 0) {
    tError("failed to init pip since %s", uv_err_name(code));
    return TSDB_CODE_THIRDPARTY_ERROR;
  }

  code = uv_pipe_open(pThrd->pipe, pThrd->fd);
  if (code != 0) {
    tError("failed to open pip since %s", uv_err_name(code));
    return TSDB_CODE_THIRDPARTY_ERROR;
  }
#endif

  pThrd->pipe->data = pThrd;

  QUEUE_INIT(&pThrd->msg);

  // conn set
  QUEUE_INIT(&pThrd->conn);

  code = transAsyncPoolCreate(pThrd->loop, 8, pThrd, uvWorkerAsyncCb, &pThrd->asyncPool);
  if (code != 0) {
    tError("failed to init async pool since:%s", tstrerror(code));
    return code;
  }
#if defined(WINDOWS) || defined(DARWIN)
  uv_pipe_connect(&pThrd->connect_req, pThrd->pipe, pipeName, uvOnPipeConnectionCb);

#else
  code = uv_read_start((uv_stream_t*)pThrd->pipe, uvAllocConnBufferCb, uvOnConnectionCb);
  if (code != 0) {
    tError("failed to start read pipe:%s", uv_err_name(code));
    return TSDB_CODE_THIRDPARTY_ERROR;
  }
#endif
  return 0;
}

static int32_t addHandleToAcceptloop(void* arg) {
  // impl later
  SServerObj* srv = arg;

  int code = 0;
  if ((code = uv_tcp_init(srv->loop, &srv->server)) != 0) {
    tError("failed to init accept server since %s", uv_err_name(code));
    return TSDB_CODE_THIRDPARTY_ERROR;
  }

  // register an async here to quit server gracefully
  srv->pAcceptAsync = taosMemoryCalloc(1, sizeof(uv_async_t));
  if (srv->pAcceptAsync == NULL) {
    tError("failed to create async since %s", tstrerror(TSDB_CODE_OUT_OF_MEMORY));
    return terrno;
  }

  code = uv_async_init(srv->loop, srv->pAcceptAsync, uvAcceptAsyncCb);
  if (code != 0) {
    tError("failed to init async since:%s", uv_err_name(code));
    return TSDB_CODE_THIRDPARTY_ERROR;
  }
  srv->pAcceptAsync->data = srv;

  if (srv->ipv6) {
    struct sockaddr_in6 bind_addr;
    if ((code = uv_ip6_addr("::", srv->port, &bind_addr)) != 0) {
      tError("failed to bind addr since %s", uv_err_name(code));
      return TSDB_CODE_THIRDPARTY_ERROR;
    }
    if ((code = uv_tcp_bind(&srv->server, (const struct sockaddr*)&bind_addr, 0)) != 0) {
      tError("failed to bind since %s", uv_err_name(code));
      return TSDB_CODE_THIRDPARTY_ERROR;
    }
    // set IPV6_V6ONLY to 0 to allow both IPv4 and IPv6 connections
    #if !defined(WINDOWS)
      uv_os_fd_t fd;
      if ((code = uv_fileno((const uv_handle_t*)&srv->server, &fd)) == 0) {
        int opt = 0;
        if (setsockopt(fd, IPPROTO_IPV6, IPV6_V6ONLY, &opt, sizeof(opt)) < 0) {
        tWarn("failed to set IPV6_V6ONLY=0: %s, continue with default setting", strerror(errno));
        } else {
        tInfo("successfully set IPV6_V6ONLY=0 (dual-stack enabled)");
        }
      }
    #else
      /* Windows: optional, only if you really need to change IPV6_V6ONLY.
         uv_os_fd_t is a SOCKET on Windows; use BOOL (or char) and WSA error helpers.
         Ensure Winsock is started (WSAStartup) elsewhere if required. */
      uv_os_fd_t s;
      if ((code = uv_fileno((const uv_handle_t*)&srv->server, &s)) == 0) {
        BOOL opt = FALSE;
        if (setsockopt((SOCKET)s, IPPROTO_IPV6, IPV6_V6ONLY, (const char*)&opt, sizeof(opt)) == SOCKET_ERROR) {
        tWarn("failed to set IPV6_V6ONLY=0 on Windows: %d, continue with default setting", WSAGetLastError());
        } else {
        tInfo("successfully set IPV6_V6ONLY=0 on Windows (dual-stack enabled)");
        }
      }
    #endif
  } else {
    struct sockaddr_in bind_addr;
    if ((code = uv_ip4_addr("0.0.0.0", srv->port, &bind_addr)) != 0) {
      tError("failed to bind addr since %s", uv_err_name(code));
      return TSDB_CODE_THIRDPARTY_ERROR;
    }

    if ((code = uv_tcp_bind(&srv->server, (const struct sockaddr*)&bind_addr, 0)) != 0) {
      tError("failed to bind since %s", uv_err_name(code));
      return TSDB_CODE_THIRDPARTY_ERROR;
    }
    tInfo("RPC bind to ipv4 addr");
  }
  if ((code = uv_listen((uv_stream_t*)&srv->server, 4096 * 2, uvOnAcceptCb)) != 0) {
    tError("failed to listen since %s", uv_err_name(code));
    return TSDB_CODE_RPC_PORT_EADDRINUSE;
  }
  return 0;
}

void* transWorkerThread(void* arg) {
  int32_t code = 0;
  setThreadName("trans-svr-work");
  taosSetCpuAffinity(THREAD_CAT_MANAGEMENT);
  SWorkThrd* pThrd = (SWorkThrd*)arg;
  pThrd->threadId = taosGetSelfPthreadId();
  tsEnableRandErr = true;
  code = uv_run(pThrd->loop, UV_RUN_DEFAULT);
  if (code != 0) {
    tWarn("failed to start to worker thread since %s", uv_err_name(code));
  }

  return NULL;
}
void uvDestroyResp(void* e) {
  SSvrRespMsg* pMsg = QUEUE_DATA(e, SSvrRespMsg, q);
  destroySmsg(pMsg);
}
static FORCE_INLINE SSvrConn* createConn(void* hThrd) {
  int32_t    code = 0;
  SWorkThrd* pThrd = hThrd;
  int32_t    lino;
  int8_t     wqInited = 0;
  int8_t     queueInited = 0;
  STrans*    pInst = pThrd->pInst;
  SSvrConn*  pConn = (SSvrConn*)taosMemoryCalloc(1, sizeof(SSvrConn));
  if (pConn == NULL) {
    TAOS_CHECK_GOTO(TSDB_CODE_OUT_OF_MEMORY, &lino, _end);
  }

  QUEUE_INIT(&pConn->queue);

  if ((code = transQueueInit(&pConn->resps, uvDestroyResp)) != 0) {
    TAOS_CHECK_GOTO(code, &lino, _end);
  }

  if ((code = transInitBuffer(&pConn->readBuf)) != 0) {
    TAOS_CHECK_GOTO(code, &lino, _end);
  }

  pConn->broken = false;
  pConn->status = ConnNormal;

  SExHandle* exh = taosMemoryMalloc(sizeof(SExHandle));
  if (exh == NULL) {
    TAOS_CHECK_GOTO(TSDB_CODE_OUT_OF_MEMORY, &lino, _end);
  }

  exh->handle = pConn;
  exh->pThrd = pThrd;
  exh->refId = transAddExHandle(uvGetConnRefOfThrd(pThrd), exh);
  if (exh->refId < 0) {
    TAOS_CHECK_GOTO(TSDB_CODE_REF_INVALID_ID, &lino, _end);
  }

  SExHandle* pSelf = transAcquireExHandle(uvGetConnRefOfThrd(pThrd), exh->refId);
  if (pSelf != exh) {
    TAOS_CHECK_GOTO(TSDB_CODE_REF_INVALID_ID, NULL, _end);
  }

  pConn->refId = exh->refId;

  QUEUE_INIT(&exh->q);
  tTrace("%s handle %p, conn:%p created, refId:%" PRId64, transLabel(pInst), exh, pConn, pConn->refId);

  pConn->pQTable = taosHashInit(1024, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT), true, HASH_NO_LOCK);
  if (pConn->pQTable == NULL) {
    TAOS_CHECK_GOTO(TSDB_CODE_OUT_OF_MEMORY, &lino, _end);
  }

  code = initWQ(&pConn->wq);
  TAOS_CHECK_GOTO(code, &lino, _end);
  wqInited = 1;

  // init client handle
  pConn->pTcp = (uv_tcp_t*)taosMemoryMalloc(sizeof(uv_tcp_t));
  if (pConn->pTcp == NULL) {
    TAOS_CHECK_GOTO(terrno, &lino, _end);
  }

  pConn->bufSize = pInst->shareConnLimit;
  pConn->buf = taosMemoryCalloc(1, pConn->bufSize * sizeof(uv_buf_t));
  if (pConn->buf == NULL) {
    TAOS_CHECK_GOTO(terrno, &lino, _end);
  }

  code = uv_tcp_init(pThrd->loop, pConn->pTcp);
  if (code != 0) {
    tError("%s failed to create conn since %s" PRId64, transLabel(pInst), uv_strerror(code));
    TAOS_CHECK_GOTO(TSDB_CODE_THIRDPARTY_ERROR, NULL, _end);
  }
  pConn->pTcp->data = pConn;
  QUEUE_PUSH(&pThrd->conn, &pConn->queue);
  queueInited = 1;

  pConn->pInst = pThrd->pInst;
  pConn->hostThrd = pThrd;

  if (pInst->enableSSL) {
    SSslCtx* pCxt = NULL;
    code = transTlsCxtMgtGet(pInst->pTlsMgt, &pCxt);
    TAOS_CHECK_GOTO(code, &lino, _end);

    code = sslInit(pCxt, &pConn->pTls);
    TAOS_CHECK_GOTO(code, &lino, _end);

    pConn->pTls->writeCb = uvOnSendCbSSL;
    pConn->enableSSL = 1;
    pConn->pTls->pConn = pConn;
    pConn->pTls->pStream = pConn->pTcp;
  }

  if (pInst->enableSasl) {
    TAOS_CHECK_GOTO(saslConnCreate(&pConn->saslConn, 1), &lino, _end);
    pConn->saslConn->pUvConn = pConn;
  }

  transRefSrvHandle(pConn);
  return pConn;
_end:
  if (pConn) {
    if (pConn->refId > 0) {
      transReleaseExHandle(uvGetConnRefOfThrd(pThrd), pConn->refId);
      transRemoveExHandle(uvGetConnRefOfThrd(pThrd), pConn->refId);
      pConn->refId = -1;
    }

    transQueueDestroy(&pConn->resps);
    transDestroyBuffer(&pConn->readBuf);
    taosHashCleanup(pConn->pQTable);
    taosMemoryFree(pConn->pTcp);
    if (wqInited) destroyWQ(&pConn->wq);
    taosMemoryFree(pConn->buf);

    if (queueInited) QUEUE_REMOVE(&pConn->queue);

    if (pConn->pTls) {
      sslDestroy(pConn->pTls);
      pConn->pTls = NULL;
    }

    saslConnCleanup(pConn->saslConn);
    pConn->saslConn = NULL;

    taosMemoryFree(pConn);
    pConn = NULL;
  }
  tError("%s failed to create conn since %s", transLabel(pInst), tstrerror(code));
  return NULL;
}

static FORCE_INLINE void destroyConn(SSvrConn* conn, bool clear) {
  if (conn == NULL) {
    return;
  }

  if (clear) {
    if (!uv_is_closing((uv_handle_t*)conn->pTcp)) {
      tTrace("conn:%p, to be destroyed", conn);
      uv_close((uv_handle_t*)conn->pTcp, uvDestroyConn);
    }
  }
}

void uvConnDestroyAllState(SSvrConn* p) {
  STrans*   pInst = p->pInst;
  SHashObj* pQTable = p->pQTable;
  if (pQTable == NULL) return;

  void* pIter = taosHashIterate(pQTable, NULL);
  while (pIter) {
    SSvrRegArg* arg = pIter;
    int64_t*    qid = taosHashGetKey(pIter, NULL);
    (pInst->cfp)(pInst->parent, &(arg->msg), NULL);
    tTrace("conn:%p, broken, notify server app, sid:%" PRId64, p, *qid);
    pIter = taosHashIterate(pQTable, pIter);
  }

  taosHashCleanup(pQTable);
  pQTable = NULL;
  return;
}
static void uvDestroyConn(uv_handle_t* handle) {
  SSvrConn* conn = handle->data;

  if (conn == NULL) {
    return;
  }
  SWorkThrd* thrd = conn->hostThrd;

  // Drop the async slot records of this connection.
  srvQidSlotRemoveByRef(thrd, conn->refId);

  transReleaseExHandle(uvGetConnRefOfThrd(thrd), conn->refId);
  transRemoveExHandle(uvGetConnRefOfThrd(thrd), conn->refId);

  STrans* pInst = thrd->pInst;
  tDebug("%s conn:%p try to destroy", transLabel(pInst), conn);

  transQueueDestroy(&conn->resps);

  QUEUE_REMOVE(&conn->queue);

  taosMemoryFree(conn->pTcp);

  uvConnDestroyAllState(conn);

  transDestroyBuffer(&conn->readBuf);

  destroyWQ(&conn->wq);
  sslDestroy(conn->pTls);

  saslConnCleanup(conn->saslConn);
  conn->saslConn = NULL;

  taosMemoryFree(conn->buf);
  tDebug("%s conn:%p destroy successful", transLabel(pInst), conn);
  taosMemoryFree(conn);

  if (thrd->quit && QUEUE_IS_EMPTY(&thrd->conn)) {
    tTrace("work thread quit");
    uv_walk(thrd->loop, uvWalkCb, NULL);
  }
}
static void uvPipeListenCb(uv_stream_t* handle, int status) {
  if (status != 0) {
    tError("server failed to init pipe, errmsg:%s", uv_err_name(status));
    return;
  }

  SServerObj* srv = container_of(handle, SServerObj, pipeListen);
  uv_pipe_t*  pipe = &(srv->pipe[srv->numOfWorkerReady][0]);

  int ret = uv_pipe_init(srv->loop, pipe, 1);
  if (ret != 0) {
    tError("trans-svr failed to init pipe, errmsg:%s", uv_err_name(ret));
  }

  ret = uv_accept((uv_stream_t*)&srv->pipeListen, (uv_stream_t*)pipe);
  if (ret != 0) {
    tError("trans-svr failed to accept pipe, errmsg:%s", uv_err_name(ret));
    return;
  }

  ret = uv_is_readable((uv_stream_t*)pipe);
  if (ret != 1) {
    tError("trans-svr failed to check pipe, pip not readable");
    return;
  }
  ret = uv_is_writable((uv_stream_t*)pipe);
  if (ret != 1) {
    tError("trans-svr failed to check pipe, pip not writable");
    return;
  }

  ret = uv_is_closing((uv_handle_t*)pipe);
  if (ret != 0) {
    tError("trans-svr failed to check pipe, pip is closing");
    return;
  }
  srv->numOfWorkerReady++;
}

void* transInitServer(SIpAddr* addr, char* label, int numOfThreads, void* fp, void* pInit) {
  int32_t code = 0;

  SServerObj* srv = taosMemoryCalloc(1, sizeof(SServerObj));
  if (srv == NULL) {
    code = terrno;
    tError("failed to init server since:%s", tstrerror(code));
    return NULL;
  }

  STrans* pInst = (STrans*)pInit;

  srv->ipv6 = pInst->ipv6;
  srv->addr = *addr;
  srv->ip = 0;
  srv->port = addr->port;
  srv->numOfThreads = numOfThreads;
  srv->workerIdx = 0;
  srv->numOfWorkerReady = 0;
  srv->loop = (uv_loop_t*)taosMemoryMalloc(sizeof(uv_loop_t));
  srv->pThreadObj = (SWorkThrd**)taosMemoryCalloc(srv->numOfThreads, sizeof(SWorkThrd*));
  srv->pipe = (uv_pipe_t**)taosMemoryCalloc(srv->numOfThreads, sizeof(uv_pipe_t*));
  if (srv->loop == NULL || srv->pThreadObj == NULL || srv->pipe == NULL) {
    code = terrno;
    goto End;
  }

  code = uv_loop_init(srv->loop);
  if (code != 0) {
    tError("failed to init server since:%s", uv_err_name(code));
    code = TSDB_CODE_THIRDPARTY_ERROR;
    goto End;
  }

  if (false == taosValidIpAndPort(srv->ip, srv->port)) {
    code = TAOS_SYSTEM_ERROR(ERRNO);
    tError("invalid ip/port, %d:%d since %s", srv->ip, srv->port, terrstr());
    code = 0;
    terrno = 0;
  }

  char pipeName[PATH_MAX];

#if defined(WINDOWS) || defined(DARWIN)
  int ret = uv_pipe_init(srv->loop, &srv->pipeListen, 0);
  if (ret != 0) {
    tError("failed to init pipe, errmsg:%s", uv_err_name(ret));
    goto End;
  }
#if defined(WINDOWS)
  snprintf(pipeName, sizeof(pipeName), "\\\\?\\pipe\\trans.rpc.%d-%" PRIu64, taosSafeRand(), GetCurrentProcessId());
#elif defined(DARWIN)
  snprintf(pipeName, sizeof(pipeName), "%s%spipe.trans.rpc.%08d-%" PRIu64, tsTempDir, TD_DIRSEP, taosSafeRand(),
           taosGetSelfPthreadId());
#endif

#if defined(WINDOWS)
  uv_pipe_pending_instances(&srv->pipeListen, numOfThreads);
#endif

  ret = uv_pipe_bind(&srv->pipeListen, pipeName);
  if (ret != 0) {
    tError("failed to bind pipe, errmsg:%s", uv_err_name(ret));
    goto End;
  }

  ret = uv_listen((uv_stream_t*)&srv->pipeListen, SOMAXCONN, uvPipeListenCb);
  if (ret != 0) {
    tError("failed to listen pipe, errmsg:%s", uv_err_name(ret));
    goto End;
  }

  for (int i = 0; i < srv->numOfThreads; i++) {
    SWorkThrd* thrd = (SWorkThrd*)taosMemoryCalloc(1, sizeof(SWorkThrd));
    thrd->pInst = pInit;
    thrd->quit = false;
    thrd->pInst = pInit;
    thrd->pWhiteList = uvWhiteListCreate();
    if (thrd->pWhiteList == NULL) {
      destroyWorkThrdObj(thrd);
      code = terrno;
      goto End;
    }

    thrd->pDataTimeWhiteList = uvDataTimeWhiteListCreate();
    if (thrd->pDataTimeWhiteList == NULL) {
      destroyWorkThrdObj(thrd);
      code = terrno;
      goto End;
    }
    thrd->connRefMgt = transOpenRefMgt(50000, transDestroyExHandle);
    if (thrd->connRefMgt < 0) {
      code = thrd->connRefMgt;
      goto End;
    }

    thrd->pQidSlotTable = taosHashInit(1024, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), false, HASH_NO_LOCK);
    if (thrd->pQidSlotTable == NULL) {
      code = terrno;
      tError("failed to init qid slot map since %s", tstrerror(code));
      goto End;
    }
    code = taosThreadMutexInit(&thrd->qidSlotLock, NULL);
    if (code != 0) {
      tError("failed to init qid slot lock since %s", tstrerror(code));
      goto End;
    }
    thrd->qidSlotInited = 1;

    srv->pipe[i] = (uv_pipe_t*)taosMemoryCalloc(2, sizeof(uv_pipe_t));
    if (srv->pipe[i] == NULL) {
      destroyWorkThrdObj(thrd);
      code = terrno;
      goto End;
    }

    thrd->pipe = &(srv->pipe[i][1]);  // init read
    srv->pThreadObj[i] = thrd;

    if ((code = addHandleToWorkloop(thrd, pipeName)) != 0) {
      goto End;
    }

    int err = taosThreadCreate(&(thrd->thread), NULL, transWorkerThread, (void*)(thrd));
    if (err == 0) {
      tDebug("success to create worker-thread:%d", i);
    } else {
      // TODO: clear all other resource later
      tError("failed to create worker-thread:%d", i);
      goto End;
    }
    thrd->inited = 1;
  }
#else

  for (int i = 0; i < srv->numOfThreads; i++) {
    SWorkThrd* thrd = (SWorkThrd*)taosMemoryCalloc(1, sizeof(SWorkThrd));
    if (thrd == NULL) {
      code = terrno;
      goto End;
    }

    thrd->pInst = pInit;
    thrd->quit = false;
    thrd->pInst = pInit;
    thrd->pWhiteList = uvWhiteListCreate();
    if (thrd->pWhiteList == NULL) {
      destroyWorkThrdObj(thrd);
      code = terrno;
      goto End;
    }

    thrd->pDataTimeWhiteList = uvDataTimeWhiteListCreate();
    if (thrd->pDataTimeWhiteList == NULL) {
      destroyWorkThrdObj(thrd);
      code = terrno;
      goto End;
    }

    thrd->connRefMgt = transOpenRefMgt(50000, transDestroyExHandle);
    if (thrd->connRefMgt < 0) {
      code = thrd->connRefMgt;
      goto End;
    }

    thrd->pQidSlotTable = taosHashInit(1024, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), false, HASH_NO_LOCK);
    if (thrd->pQidSlotTable == NULL) {
      code = terrno;
      tError("failed to init qid slot map since %s", tstrerror(code));
      goto End;
    }
    code = taosThreadMutexInit(&thrd->qidSlotLock, NULL);
    if (code != 0) {
      tError("failed to init qid slot lock since %s", tstrerror(code));
      goto End;
    }
    thrd->qidSlotInited = 1;

    srv->pipe[i] = (uv_pipe_t*)taosMemoryCalloc(2, sizeof(uv_pipe_t));
    if (srv->pipe[i] == NULL) {
      code = terrno;
      goto End;
    }

    uv_os_sock_t fds[2];
    if ((code = uv_socketpair(SOCK_STREAM, 0, fds, UV_NONBLOCK_PIPE, UV_NONBLOCK_PIPE)) != 0) {
      tError("failed to create pipe, errmsg:%s", uv_err_name(code));
      code = TSDB_CODE_THIRDPARTY_ERROR;
      goto End;
    }

    code = uv_pipe_init(srv->loop, &(srv->pipe[i][0]), 1);
    if (code != 0) {
      tError("failed to init pipe, errmsg:%s", uv_err_name(code));
      code = TSDB_CODE_THIRDPARTY_ERROR;
      goto End;
    }

    code = uv_pipe_open(&(srv->pipe[i][0]), fds[1]);
    if (code != 0) {
      tError("failed to init pipe, errmsg:%s", uv_err_name(code));
      code = TSDB_CODE_THIRDPARTY_ERROR;
      goto End;
    }

    thrd->pipe = &(srv->pipe[i][1]);  // init read
    thrd->fd = fds[0];
    srv->pThreadObj[i] = thrd;

    if ((code = addHandleToWorkloop(thrd, pipeName)) != 0) {
      goto End;
    }

    int err = taosThreadCreate(&(thrd->thread), NULL, transWorkerThread, (void*)(thrd));
    if (err == 0) {
      tDebug("success to create worker-thread:%d", i);
    } else {
      // TODO: clear all other resource later
      tError("failed to create worker-thread:%d", i);
      goto End;
    }
    thrd->inited = 1;
  }
#endif

  if ((code = addHandleToAcceptloop(srv)) != 0) {
    goto End;
  }

  code = taosThreadCreate(&srv->thread, NULL, transAcceptThread, (void*)srv);
  if (code == 0) {
    tDebug("success to create accept-thread");
  } else {
    code = TAOS_SYSTEM_ERROR(ERRNO);
    tError("failed  to create accept-thread since %s", tstrerror(code));

    goto End;
    // clear all resource later
  }

  srv->inited = true;
  return srv;
End:
  for (int i = 0; i < srv->numOfThreads; i++) {
    if (srv->pThreadObj[i] != NULL) {
      SWorkThrd* thrd = srv->pThreadObj[i];
      destroyWorkThrd(thrd);
    }
  }
  transCloseServer(srv);
  terrno = code;
  return NULL;
}

void uvHandleQuit(SSvrRespMsg* msg, SWorkThrd* thrd) {
  thrd->quit = true;
  if (QUEUE_IS_EMPTY(&thrd->conn)) {
    uv_walk(thrd->loop, uvWalkCb, NULL);
  } else {
    destroyAllConn(thrd);
  }
  taosMemoryFree(msg);
}
void uvHandleRelease(SSvrRespMsg* msg, SWorkThrd* thrd) { return; }

void uvHandleResp(SSvrRespMsg* msg, SWorkThrd* thrd) {
  // send msg to client
  tTrace("%s conn:%p, start to send resp (2/2)", transLabel(thrd->pInst), msg->pConn);
  uvStartSendResp(msg);
}

int32_t uvHandleStateReq(SSvrRespMsg* msg) {
  int32_t   code = 0;
  SSvrConn* conn = msg->pConn;
  int64_t   qid = msg->msg.info.qId;
  tDebug("%s conn:%p, start to register brokenlink callback, sid:%" PRId64, transLabel(conn->pInst), conn, qid);

  SSvrRegArg  arg = {.notifyCount = 0, .init = 1, .msg = msg->msg};
  SSvrRegArg* p = taosHashGet(conn->pQTable, &qid, sizeof(qid));
  if (p != NULL) {
    transFreeMsg(p->msg.pCont);
  }

  code = taosHashPut(conn->pQTable, &qid, sizeof(qid), &arg, sizeof(arg));
  if (code == 0) tDebug("conn:%p, register brokenlink callback succ", conn);
  return code;
}
void uvHandleRegister(SSvrRespMsg* msg, SWorkThrd* thrd) {
  SSvrConn* conn = msg->pConn;
  tDebug("%s conn:%p, register brokenlink callback", transLabel(thrd->pInst), conn);
  int32_t code = uvHandleStateReq(msg);
  taosMemoryFree(msg);
}

void uvHandleUpdateIpWhiteList(SSvrRespMsg* msg, SWorkThrd* thrd) {
  SUpdateIpWhite* req = msg->arg;
  if (req == NULL) {
    tDebug("ip-white-list disable on trans");
    thrd->enableIpWhiteList = 0;
    taosMemoryFree(msg);
    return;
  }
  int32_t code = 0;
  for (int i = 0; i < req->numOfUser; i++) {
    SUpdateUserIpWhite* pUser = &req->pUserIpWhite[i];

    int32_t sz = pUser->numOfRange * sizeof(SIpRange);

    SIpWhiteListDual* pList = taosMemoryCalloc(1, sz + sizeof(SIpWhiteListDual));
    if (pList == NULL) {
      tError("failed to create ip-white-list since %s", tstrerror(code));
      code = terrno;
      break;
    }
    pList->num = pUser->numOfRange;
    memcpy(pList->pIpRanges, pUser->pIpDualRanges, sz);
    code = uvWhiteListAdd(thrd->pWhiteList, pUser->user, pList, pUser->ver);
    if (code != 0) {
      taosMemoryFree(pList);
      break;
    }
  }

  if (code == 0) {
    thrd->pWhiteList->ver = req->ver;
    thrd->enableIpWhiteList = 1;
  } else {
    tError("failed to update ip-white-list since %s", tstrerror(code));
  }
  tFreeSUpdateIpWhiteReq(req);
  taosMemoryFree(req);
  taosMemoryFree(msg);
}

void uvHandleUpdateDataTimeWhiteList(SSvrRespMsg* msg, SWorkThrd* thrd) {
  int32_t                        code = 0;
  int32_t                        lino = 0;
  SRetrieveDateTimeWhiteListRsp* req = msg->arg;

  if (req == NULL) {
    tDebug("ip-white-list disable on trans");
    thrd->enableDataTimeWhiteList = 0;
    taosMemoryFree(msg);
    return;
  }

  for (int i = 0; i < req->numOfUser; i++) {
    SUserDateTimeWhiteList* pUser = &req->pUsers[i];

    SUserDateTimeWhiteList dest;
    code = cloneSUserDateTimeWhiteList(pUser, &dest);
    TAOS_CHECK_GOTO(code, &lino, _error);

    code = uvDataTimeWhiteListAdd(thrd->pDataTimeWhiteList, pUser->user, &dest, pUser->ver);
    if (code != 0) {
      tFreeSUserDateTimeWhiteList(&dest);
      TAOS_CHECK_GOTO(code, &lino, _error);
    }
  }

  uvDataTimeWhiteListDebug(thrd->pDataTimeWhiteList);
  if (code == 0) {
    thrd->pDataTimeWhiteList->ver = req->ver;
    thrd->enableDataTimeWhiteList = 1;
  } else {
    tError("failed to update ip-white-list since %s", tstrerror(code));
  }
_error:
  if (code != 0) {
    tError("failed to update data-time-white-list since %s", tstrerror(code));
  }
  tFreeSRetrieveDateTimeWhiteListRsp(req);
  taosMemoryFree(req);
  taosMemoryFree(msg);
}

void uvHandleUpdate(SSvrRespMsg* msg, SWorkThrd* thrd) {
  if (msg->ipListType == IP_WHITE_LIST) {
    uvHandleUpdateIpWhiteList(msg, thrd);
  } else if (msg->ipListType == IP_TIME_WHITE_LIST) {
    uvHandleUpdateDataTimeWhiteList(msg, thrd);
  } else {
    tError("unknown ip list type:%d", msg->ipListType);
    taosMemoryFree(msg);
  }
}

void uvHandleFreeById(SSvrRespMsg* msg, SWorkThrd* thrd) {
  // placeholder function
  return;
}

void uvHandleReloadTlsConfig(SSvrRespMsg* msg, SWorkThrd* thrd) {
  STrans* pInst = thrd->pInst;

  int8_t result = transDoReloadTlsConfig(pInst->pTlsMgt, pInst->numOfThreads);
  if (result == 0) {
    tInfo("%s not ready to reload TLS config", transLabel(pInst));
  } else {
    tDebug("%s succ to reload TLS config", transLabel(pInst));
  }

  taosMemoryFree(msg);
  return;
}

void destroyWorkThrdObj(SWorkThrd* pThrd) {
  if (pThrd == NULL) {
    return;
  }
  transAsyncPoolDestroy(pThrd->asyncPool);
  pThrd->asyncPool = NULL;
  uvWhiteListDestroy(pThrd->pWhiteList);
  uvDataTimeWhiteListDestroy(pThrd->pDataTimeWhiteList);
  taosCloseRef(pThrd->connRefMgt);
  if (pThrd->pQidSlotTable != NULL) {
    taosHashCleanup(pThrd->pQidSlotTable);
    pThrd->pQidSlotTable = NULL;
  }
  if (pThrd->qidSlotInited) {
    taosThreadMutexDestroy(&pThrd->qidSlotLock);
    pThrd->qidSlotInited = 0;
  }
  if (pThrd->loop != NULL) {
    // A worker that never started (inited == 0) can still own an initialized loop with
    // already-opened handles (worker pipe / partially created async pool); close them
    // before releasing the loop. The inited path has already released the loop.
    if (pThrd->loopInited && !pThrd->inited) {
      SRV_RELEASE_UV(pThrd->loop);
    }
    taosMemoryFree(pThrd->loop);
    pThrd->loop = NULL;
  }
  taosMemoryFree(pThrd);
}
void destroyWorkThrd(SWorkThrd* pThrd) {
  if (pThrd == NULL) {
    return;
  }
  if (pThrd->inited) {
    if (pThrd->asyncPool != NULL) {
      sendQuitToWorkThrd(pThrd);
    }
    if ((taosThreadJoin(pThrd->thread, NULL)) != 0) {
      tError("failed to join work-thread");
    }

    // Destroy the async pool before releasing the loop so transAsyncPoolDestroy
    // always closes/drains handles on an open loop.
    if (pThrd->asyncPool != NULL) {
      TRANS_DESTROY_ASYNC_POOL_MSG(pThrd->asyncPool, SSvrRespMsg, destroySmsgWrapper, NULL);
      transAsyncPoolDestroy(pThrd->asyncPool);
      pThrd->asyncPool = NULL;
    }
    if (pThrd->loop != NULL) {
      SRV_RELEASE_UV(pThrd->loop);
    }
  }
  destroyWorkThrdObj(pThrd);
}
void sendQuitToWorkThrd(SWorkThrd* pThrd) {
  if (pThrd == NULL || pThrd->asyncPool == NULL) {
    return;
  }
  SSvrRespMsg* msg = taosMemoryCalloc(1, sizeof(SSvrRespMsg));
  if (msg == NULL) {
    tError("failed to send quit msg to work thread since %s", tstrerror(terrno));
    return;
  }
  msg->type = Quit;
  tDebug("server send quit msg to work thread");
  TAOS_UNUSED(transAsyncSend(pThrd->asyncPool, &msg->q));
}

void transCloseServer(void* arg) {
  // impl later
  SServerObj* srv = arg;

  if (srv->inited) {
    tDebug("send quit msg to accept thread");
    TAOS_UNUSED(uv_async_send(srv->pAcceptAsync));
    if (taosThreadJoin(srv->thread, NULL) != 0) {
      tError("failed to join accept-thread");
    }

    SRV_RELEASE_UV(srv->loop);
    for (int i = 0; i < srv->numOfThreads; i++) {
      destroyWorkThrd(srv->pThreadObj[i]);
    }
  } else {
    SRV_RELEASE_UV(srv->loop);
  }

  taosMemoryFree(srv->pThreadObj);
  taosMemoryFree(srv->pAcceptAsync);
  taosMemoryFree(srv->loop);

  for (int i = 0; i < srv->numOfThreads; i++) {
    if (srv->pipe[i] != NULL) {
      taosMemoryFree(srv->pipe[i]);
    }
  }
  taosMemoryFree(srv->pipe);

  taosMemoryFree(srv);
}

void transRefSrvHandle(void* handle) {
  if (handle == NULL) {
    return;
  }
  SSvrConn* pConn = handle;
  pConn->ref++;
  tTrace("conn:%p, ref count:%d", pConn, pConn->ref);
}

void transUnrefSrvHandle(void* handle) {
  if (handle == NULL) {
    return;
  }
  SSvrConn* pConn = handle;
  pConn->ref--;
  tTrace("conn:%p, ref count:%d", pConn, pConn->ref);
  if (pConn->ref == 0) {
    destroyConn((SSvrConn*)handle, true);
  }
}

int32_t transReleaseSrvHandle(void* handle, int32_t status) {
  int32_t         code = 0;
  SRpcHandleInfo* info = handle;
  SExHandle*      exh = info->handle;
  int64_t         qId = info->qId;
  int64_t         refId = info->refId;

  ASYNC_CHECK_HANDLE(info->refIdMgt, refId, exh);

  SWorkThrd* pThrd = exh->pThrd;
  ASYNC_ERR_JRET(pThrd);

  STransMsg tmsg = {.msgType = TDMT_SCH_TASK_RELEASE,
                    .code = status,
                    .info.handle = exh,
                    .info.ahandle = NULL,
                    .info.refId = refId,
                    .info.qId = qId,
                    .info.traceId = info->traceId};

  SSvrRespMsg* m = taosMemoryCalloc(1, sizeof(SSvrRespMsg));
  if (m == NULL) {
    code = terrno;
    tError("failed to alloc task-release msg since %s, qId:%" PRId64, tstrerror(code), qId);
    (void)srvConnRequestClose(pThrd, info->refIdMgt, refId);
    goto _return1;
  }

  m->msg = tmsg;
  m->type = Normal;

  // Follow the async slot of the last response of this qid so the release is always written
  // after its own response on the same connection.
  int32_t slot = srvQidSlotTake(pThrd, refId, qId);
  tDebug("%s conn:%p, start to send %s, sid:%" PRId64 ", slot:%d, affinity:%d", transLabel(pThrd->pInst),
         exh->handle, TMSG_INFO(tmsg.msgType), qId, slot, slot >= 0);
  if (slot >= 0) {
    code = transAsyncSendToIdx(pThrd->asyncPool, slot, &m->q);
  } else {
    code = transAsyncSend(pThrd->asyncPool, &m->q);
  }

  if (code != 0) {
    tError("failed to queue task-release msg since %s, qId:%" PRId64, tstrerror(code), qId);
    destroySmsg(m);
    (void)srvConnRequestClose(pThrd, info->refIdMgt, refId);
    transReleaseExHandle(info->refIdMgt, refId);
    return code;
  }

  transReleaseExHandle(info->refIdMgt, refId);
  return 0;
_return1:
  tDebug("handle %p failed to send to release handle", exh);
  transReleaseExHandle(info->refIdMgt, refId);
  return code;
_return2:
  tDebug("handle %p failed to send to release handle", exh);
  return code;
}

int32_t transSendResponse(const STransMsg* msg) {
  int32_t code = 0;

  if (msg->info.noResp) {
    if (msg->releaseSegs != NULL) msg->releaseSegs(msg->segsCtx);
    rpcFreeCont(msg->pCont);
    tTrace("no need send resp");
    return 0;
  }
  SExHandle* exh = msg->info.handle;

  if (exh == NULL) {
    if (msg->releaseSegs != NULL) msg->releaseSegs(msg->segsCtx);
    rpcFreeCont(msg->pCont);
    return 0;
  }
  int64_t refId = msg->info.refId;
  ASYNC_CHECK_HANDLE(msg->info.refIdMgt, refId, exh);

  STransMsg tmsg = *msg;
  tmsg.info.refId = refId;
  if (tmsg.info.qId == 0) {
    tmsg.msgType = msg->info.msgType + 1;
  }

  SWorkThrd* pThrd = exh->pThrd;
  ASYNC_ERR_JRET(pThrd);

#ifndef NDEBUG
  // Debug-only fault injection for transport/system tests: the marker file in the dnode log
  // directory makes the next query response send fail once, so the send-failure path
  // (connection close + peer broken-link handling) can be exercised without a debugger.
  if (msg->info.qId > 0 && srvDebugTakeForcedSendFail()) {
    code = TSDB_CODE_RPC_NETWORK_UNAVAIL;
    tError("debug fault injection: fail to queue resp msg, qId:%" PRId64, msg->info.qId);
    (void)srvConnRequestClose(pThrd, msg->info.refIdMgt, refId);
    if (msg->releaseSegs != NULL) msg->releaseSegs(msg->segsCtx);
    rpcFreeCont(msg->pCont);
    transReleaseExHandle(msg->info.refIdMgt, refId);
    return code;
  }
#endif

  SSvrRespMsg* m = taosMemoryCalloc(1, sizeof(SSvrRespMsg));
  if (m == NULL) {
    code = terrno;
    tError("failed to alloc resp msg since %s, qId:%" PRId64, tstrerror(code), msg->info.qId);
    (void)srvConnRequestClose(pThrd, msg->info.refIdMgt, refId);
    goto _return1;
  }
  m->msg = tmsg;

  m->type = Normal;

  STraceId* trace = (STraceId*)&msg->info.traceId;
  tGTrace("conn:%p, start to send resp (1/2)", exh->handle);
  /* Keyed by connection: round-robin over the async slots lets a later small response land in a
   * different slot and reach the socket before an earlier large one, which breaks the response
   * order the client relies on. The slot is reported so the task release of this qid follows the
   * same FIFO below. */
  int32_t slot = -1;
  if ((code = transAsyncSendByKey(pThrd->asyncPool, &m->q, (uint64_t)refId, &slot)) != 0) {
    tError("failed to queue resp msg since %s, qId:%" PRId64, tstrerror(code), msg->info.qId);
    destroySmsg(m);
    (void)srvConnRequestClose(pThrd, msg->info.refIdMgt, refId);
    transReleaseExHandle(msg->info.refIdMgt, refId);
    return code;
  }

  // Remember the slot of the last response of this qid, the task release will follow it.
  srvQidSlotSet(pThrd, refId, msg->info.qId, slot);
  tDebug("%s conn:%p, resp queued, qId:%" PRId64 ", slot:%d", transLabel(pThrd->pInst), exh->handle,
         msg->info.qId, slot);

  transReleaseExHandle(msg->info.refIdMgt, refId);
  return 0;

_return1:
  tDebug("handle %p failed to send resp", exh);
  if (msg->releaseSegs != NULL) msg->releaseSegs(msg->segsCtx);
  rpcFreeCont(msg->pCont);
  transReleaseExHandle(msg->info.refIdMgt, refId);
  return code;
_return2:
  tDebug("handle %p failed to send resp", exh);
  if (msg->releaseSegs != NULL) msg->releaseSegs(msg->segsCtx);
  rpcFreeCont(msg->pCont);
  return code;
}
int32_t transRegisterMsg(const STransMsg* msg) {
  int32_t code = 0;

  SExHandle* exh = msg->info.handle;
  int64_t    refId = msg->info.refId;
  ASYNC_CHECK_HANDLE(msg->info.refIdMgt, refId, exh);

  STransMsg tmsg = *msg;
  tmsg.info.noResp = 1;

  tmsg.info.qId = msg->info.qId;
  tmsg.info.seqNum = msg->info.seqNum;
  tmsg.info.refId = refId;
  tmsg.info.refIdMgt = msg->info.refIdMgt;

  SWorkThrd* pThrd = exh->pThrd;
  ASYNC_ERR_JRET(pThrd);

  SSvrRespMsg* m = taosMemoryCalloc(1, sizeof(SSvrRespMsg));
  if (m == NULL) {
    code = terrno;
    tError("failed to alloc register msg since %s, qId:%" PRId64, tstrerror(code), msg->info.qId);
    (void)srvConnRequestClose(pThrd, msg->info.refIdMgt, refId);
    goto _return1;
  }

  m->msg = tmsg;
  m->type = Register;

  STrans* pInst = pThrd->pInst;
  tDebug("%s conn:%p, start to register brokenlink callback", transLabel(pInst), exh->handle);
  if ((code = transAsyncSend(pThrd->asyncPool, &m->q)) != 0) {
    tError("failed to queue register msg since %s, qId:%" PRId64, tstrerror(code), msg->info.qId);
    destroySmsg(m);
    (void)srvConnRequestClose(pThrd, msg->info.refIdMgt, refId);
    transReleaseExHandle(msg->info.refIdMgt, refId);
    return code;
  }

  transReleaseExHandle(msg->info.refIdMgt, refId);
  return 0;

_return1:
  tDebug("handle %p failed to register brokenlink", exh);
  rpcFreeCont(msg->pCont);
  transReleaseExHandle(msg->info.refIdMgt, refId);
  return code;
_return2:
  tDebug("handle %p failed to register brokenlink", exh);
  rpcFreeCont(msg->pCont);
  return code;
}

int32_t transCloseConnSync(void* handle) {
  SRpcHandleInfo* info = handle;
  if (info == NULL || info->handle == NULL || info->refId <= 0) {
    return TSDB_CODE_INVALID_PTR;
  }

  SExHandle* exh = transAcquireExHandle(info->refIdMgt, info->refId);
  if (exh == NULL || exh != info->handle) {
    if (exh != NULL) {
      transReleaseExHandle(info->refIdMgt, info->refId);
    }
    tError("invalid handle to close conn, refId:%" PRId64, info->refId);
    return TSDB_CODE_INVALID_MSG;
  }

  SWorkThrd* pThrd = exh->pThrd;
  transReleaseExHandle(info->refIdMgt, info->refId);

  return srvConnRequestClose(pThrd, info->refIdMgt, info->refId);
}

int32_t transSetIpWhiteList(void* thandle, void* arg, FilteFunc* func) {
  STrans* pInst = (STrans*)transInstAcquire(transGetInstMgt(), (int64_t)thandle);
  if (pInst == NULL) {
    return TSDB_CODE_RPC_MODULE_QUIT;
  }

  int32_t code = 0;

  tDebug("ip-white-list update on rpc");
  SServerObj* svrObj = pInst->tcphandle;
  for (int i = 0; i < svrObj->numOfThreads; i++) {
    SWorkThrd* pThrd = svrObj->pThreadObj[i];

    SSvrRespMsg* msg = taosMemoryCalloc(1, sizeof(SSvrRespMsg));
    if (msg == NULL) {
      code = terrno;
      break;
    }

    SUpdateIpWhite* pReq = NULL;
    code = cloneSUpdateIpWhiteReq((SUpdateIpWhite*)arg, &pReq);
    if (code != 0) {
      taosMemoryFree(msg);
      break;
    }

    msg->type = Update;
    msg->arg = pReq;
    msg->ipListType = IP_WHITE_LIST;

    if ((code = transAsyncSend(pThrd->asyncPool, &msg->q)) != 0) {
      code = (code == TSDB_CODE_RPC_ASYNC_MODULE_QUIT ? TSDB_CODE_RPC_MODULE_QUIT : code);
      tFreeSUpdateIpWhiteReq(pReq);
      taosMemoryFree(pReq);
      taosMemoryFree(msg);
      break;
    }
  }

  if (code != 0) {
    tError("ip-white-list update failed since %s", tstrerror(code));
  }
  transInstRelease((int64_t)thandle);
  return code;
}

int32_t transSetTimeIpWhiteList(void* thandle, void* arg, FilteFunc* func) {
  STrans* pInst = (STrans*)transAcquireExHandle(transGetInstMgt(), (int64_t)thandle);
  if (pInst == NULL) {
    return TSDB_CODE_RPC_MODULE_QUIT;
  }

  int32_t code = 0;

  tDebug("time-ip-white-list update on rpc");
  SServerObj* svrObj = pInst->tcphandle;
  for (int i = 0; i < svrObj->numOfThreads; i++) {
    SWorkThrd* pThrd = svrObj->pThreadObj[i];

    SSvrRespMsg* msg = taosMemoryCalloc(1, sizeof(SSvrRespMsg));
    if (msg == NULL) {
      code = terrno;
      break;
    }

    SRetrieveDateTimeWhiteListRsp* pReq = NULL;
    code = cloneDataTimeWhiteListRsp((SRetrieveDateTimeWhiteListRsp*)arg, &pReq);
    if (code != 0) {
      taosMemoryFree(msg);
      break;
    }

    msg->type = Update;
    msg->arg = pReq;
    msg->ipListType = IP_TIME_WHITE_LIST;

    if ((code = transAsyncSend(pThrd->asyncPool, &msg->q)) != 0) {
      code = (code == TSDB_CODE_RPC_ASYNC_MODULE_QUIT ? TSDB_CODE_RPC_MODULE_QUIT : code);
      tFreeSRetrieveDateTimeWhiteListRsp(pReq);
      taosMemoryFree(pReq);
      taosMemoryFree(msg);
      break;
    }
  }
  transReleaseExHandle(transGetInstMgt(), (int64_t)thandle);

  if (code != 0) {
    tError("ip-white-list update failed since %s", tstrerror(code));
  }
  return code;
}

int32_t transReloadServerTlsConfig(void* handle) {
  int32_t code = 0;
  int32_t lino = 0;
  STrans* pInst = (STrans*)transAcquireExHandle(transGetInstMgt(), (int64_t)handle);
  if (pInst == NULL) {
    return TSDB_CODE_RPC_MODULE_QUIT;
  }

  code = transTlsCxtMgtCreateNewCxt(pInst->pTlsMgt, TAOS_CONN_SERVER);
  TAOS_CHECK_GOTO(code, &lino, _error);

  SServerObj* svrObj = pInst->tcphandle;
  for (int i = 0; i < svrObj->numOfThreads; i++) {
    SWorkThrd*   pThrd = svrObj->pThreadObj[i];
    SSvrRespMsg* msg = taosMemoryCalloc(1, sizeof(SSvrRespMsg));
    if (msg == NULL) {
      code = terrno;
      break;
    }

    msg->type = ReloadTLS;

    if ((code = transAsyncSend(pThrd->asyncPool, &msg->q)) != 0) {
      code = (code == TSDB_CODE_RPC_ASYNC_MODULE_QUIT ? TSDB_CODE_RPC_MODULE_QUIT : code);
      taosMemoryFree(msg);
      break;
    }
  }

_error:

  transReleaseExHandle(transGetInstMgt(), (int64_t)handle);
  if (code != 0) {
    tError("trans failed to update tls config  since %s", tstrerror(code));
  }
  return code;
}

#else
int32_t transReleaseSrvHandle(void *handle, int32_t status) {
  tDebug("rpc start to release svr handle");
  return 0;
}
int32_t transCloseConnSync(void *handle) { return 0; }
void transRefSrvHandle(void *handle) { return; }

void    transUnrefSrvHandle(void *handle) { return; }
int32_t transSendResponse(STransMsg *msg) {
  int32_t code = 0;
  if (rpcIsReq(msg->info.msgType) && msg->info.msgType != 0) {
    msg->msgType = msg->info.msgType + 1;
  }
  if (msg->info.noResp) {
    rpcFreeCont(msg->pCont);
    return 0;
  }
  int32_t svrVer = 0;
  code = taosVersionStrToInt(td_version, &svrVer);
  msg->info.cliVer = svrVer;
  msg->type = msg->info.connType;
  return transSendResp(msg);
}
int32_t transRegisterMsg(const STransMsg *msg) {
  rpcFreeCont(msg->pCont);
  return 0;
}
int32_t transSetIpWhiteList(void *thandle, void *arg, FilteFunc *func) { return 0; }

void *transInitServer(SIpAddr *pAddr, char *label, int numOfThreads, void *fp, void *pInit) { return NULL; }
void  transCloseServer(void *arg) {
   // impl later
  return;
}

#endif
