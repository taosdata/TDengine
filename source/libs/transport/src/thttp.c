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

#ifndef TD_ASTRA_RPC
#define _DEFAULT_SOURCE
#define ALLOW_FORBID_FUNC
// clang-format off
#include "zlib.h"
#include "thttp.h"
#include <uv.h>
#include "os.h"
#if defined(WINDOWS)
#define CURL_STATICLIB
#endif
#include "curl/curl.h"
#include "taoserror.h"
#include "transComm.h"

// clang-format on

#define HTTP_RECV_BUF_SIZE 1024
#define HTTP_GET_DEFAULT_TIMEOUT_MS 20000LL

static int32_t httpRefMgt = 0;
static int32_t FAST_FAILURE_LIMIT = 1;

static int64_t httpDefaultChanId = -1;

static int64_t httpSeqNum = 0;
static int32_t httpRecvRefMgt = 0;

static TdThreadOnce curlGlobalInitOnce = PTHREAD_ONCE_INIT;
static int32_t      curlGlobalInited = 0;

typedef struct SHttpModule  SHttpModule;
typedef struct SHttpGetReq SHttpGetReq;

struct SHttpModule {
  uv_loop_t*    loop;
  SAsyncPool*   asyncPool;
  TdThread      thread;
  SHashObj*     connStatusTable;
  SHashObj*     connPool;
  int8_t        quit;
  int16_t       connNum;
  CURLM*        curlMulti;
  uv_timer_t*   curlTimer;
  SHttpGetReq*  curlReqs;
};

typedef struct SHttpMsg {
  queue         q;
  char*         server;
  char*         uri;
  int32_t       port;
  char*         cont;
  int32_t       len;
  EHttpCompFlag flag;
  int8_t        quit;
  int64_t       chanId;
  int64_t       seq;
  char*         qid;

  int64_t recvBufRid;

  int8_t          isGet;
  int8_t          allowInternalUrl;
  int64_t         timeoutMs;
  FAsyncHttpGetCb getCb;
  void*           getCbParam;
  char*           getUrl;
} SHttpMsg;

typedef struct SHttpClient {
  uv_connect_t       conn;
  uv_tcp_t           tcp;
  uv_write_t         req;
  uv_buf_t*          wbuf;
  char*              rbuf;
  char*              addr;
  uint16_t           port;
  struct sockaddr_in dest;
  int64_t            chanId;
  int64_t            seq;

  int64_t recvBufRid;
} SHttpClient;

struct SHttpGetReq {
  SHttpGetReq*    next;
  SHttpModule*    http;
  CURL*           easy;
  FAsyncHttpGetCb cb;
  void*           cbParam;
  char*           url;
  char*           buf;
  int32_t         bufLen;
  int32_t         bufCap;
  int64_t         timeoutMs;
  int64_t         seq;
  int8_t          allowInternalUrl;
};

typedef struct SHttpGetSock {
  uv_poll_t     poll;
  curl_socket_t fd;
  SHttpModule*  http;
} SHttpGetSock;

typedef struct SHttpConnList {
  queue q;

} SHttpConnList;

typedef struct {
  char*    pBuf;
  int32_t  nBuf;
  SRWLatch latch;
  int8_t   inited;
} SHttpRecvBuf;

static TdThreadOnce transHttpInit = PTHREAD_ONCE_INIT;
static void         transHttpEnvInit();

static void    httpHandleReq(SHttpMsg* msg);
static void    httpHandleGetReq(SHttpMsg* msg);
static void    httpHandleQuit(SHttpMsg* msg);
static int32_t httpSendQuit(SHttpModule* http, int64_t chanId);

static int32_t httpCreateMsg(const char* server, const char* uri, uint16_t port, char* pCont, int32_t contLen,
                             EHttpCompFlag flag, int64_t chanId, const char* qid, SHttpMsg** httpMsg);
static void    httpDestroyMsg(SHttpMsg* msg);

static bool    httpFailFastShoudIgnoreMsg(SHashObj* pTable, char* server, int16_t port);
static void    httpFailFastMayUpdate(SHashObj* pTable, char* server, int16_t port, int8_t succ);
static int32_t taosSendHttpReportImpl(const char* server, const char* uri, uint16_t port, char* pCont, int32_t contLen,
                                      EHttpCompFlag flag);
static void    httpModuleDestroy(SHttpModule* http);

static int32_t taosSendHttpReportImplByChan(const char* server, const char* uri, uint16_t port, char* pCont,
                                            int32_t contLen, EHttpCompFlag flag, int64_t chanId, const char* qid);

static int32_t taosSendHttpReportImplByChan2(const char* server, const char* uri, uint16_t port, char* pCont,
                                             int32_t contLen, EHttpCompFlag flag, int64_t chanId, const char* qid,
                                             int64_t rid);
static int32_t taosBuildHttpHeader(const char* server, const char* uri, int32_t contLen, const char* qid, char* pHead,
                                   int32_t headLen,

                                   EHttpCompFlag flag) {
  int32_t code = 0;
  int32_t len = 0;
  if (flag == HTTP_FLAT) {
    if (qid == NULL) {
      len = snprintf(pHead, headLen,
                     "POST %s HTTP/1.1\n"
                     "Host: %s\n"
                     "Content-Type: application/json\n"
                     "Content-Length: %d\n\n",
                     uri, server, contLen);
    } else {
      len = snprintf(pHead, headLen,
                     "POST %s HTTP/1.1\n"
                     "Host: %s\n"
                     "X-QID: %s\n"
                     "Content-Type: application/json\n"
                     "Content-Length: %d\n\n",
                     uri, server, qid, contLen);
    }
    if (len < 0 || len >= headLen) {
      code = TSDB_CODE_OUT_OF_RANGE;
    }
  } else if (flag == HTTP_GZIP) {
    if (qid == NULL) {
      len = snprintf(pHead, headLen,
                     "POST %s HTTP/1.1\n"
                     "Host: %s\n"
                     "Content-Type: application/json\n"
                     "Content-Encoding: gzip\n"
                     "Content-Length: %d\n\n",
                     uri, server, contLen);
    } else {
      len = snprintf(pHead, headLen,
                     "POST %s HTTP/1.1\n"
                     "Host: %s\n"
                     "X-QID: %s\n"
                     "Content-Type: application/json\n"
                     "Content-Encoding: gzip\n"
                     "Content-Length: %d\n\n",
                     uri, server, qid, contLen);
    }
    if (len < 0 || len >= headLen) {
      code = TSDB_CODE_OUT_OF_RANGE;
    }
  } else {
    code = TSDB_CODE_INVALID_PARA;
  }
  return code;
}

static int32_t taosCompressHttpRport(char* pSrc, int32_t srcLen) {
  int32_t code = 0;
  int32_t destLen = srcLen;
  void*   pDest = taosMemoryMalloc(destLen);

  if (pDest == NULL) {
    code = terrno;
    goto _OVER;
  }

  z_stream gzipStream = {0};
  gzipStream.zalloc = (alloc_func)0;
  gzipStream.zfree = (free_func)0;
  gzipStream.opaque = (voidpf)0;
  if (deflateInit2(&gzipStream, Z_DEFAULT_COMPRESSION, Z_DEFLATED, MAX_WBITS + 16, 8, Z_DEFAULT_STRATEGY) != Z_OK) {
    code = TSDB_CODE_OUT_OF_MEMORY;
    goto _OVER;
  }

  gzipStream.next_in = (Bytef*)pSrc;
  gzipStream.avail_in = (uLong)srcLen;
  gzipStream.next_out = (Bytef*)pDest;
  gzipStream.avail_out = (uLong)(destLen);

  while (gzipStream.avail_in != 0 && gzipStream.total_out < (uLong)(destLen)) {
    if (deflate(&gzipStream, Z_FULL_FLUSH) != Z_OK) {
      code = TSDB_CODE_COMPRESS_ERROR;
      goto _OVER;
    }
  }

  if (gzipStream.avail_in != 0) {
    code = TSDB_CODE_COMPRESS_ERROR;
    goto _OVER;
  }

  int32_t err = 0;
  while (1) {
    if ((err = deflate(&gzipStream, Z_FINISH)) == Z_STREAM_END) {
      break;
    }
    if (err != Z_OK) {
      code = TSDB_CODE_COMPRESS_ERROR;
      goto _OVER;
    }
  }

  if (deflateEnd(&gzipStream) != Z_OK) {
    code = TSDB_CODE_COMPRESS_ERROR;
    goto _OVER;
  }

  if (gzipStream.total_out >= srcLen) {
    code = TSDB_CODE_COMPRESS_ERROR;
    goto _OVER;
  }

  code = 0;

_OVER:
  if (code == 0) {
    memcpy(pSrc, pDest, gzipStream.total_out);
    code = gzipStream.total_out;
  }
  taosMemoryFree(pDest);
  return code;
}

static FORCE_INLINE int32_t taosBuildDstAddr(const char* server, uint16_t port, struct sockaddr_in* dest) {
  uint32_t ip = 0;
  int32_t  code = taosGetIpv4FromFqdn(server, &ip);
  if (code) {
    tError("http-report failed to resolving domain names %s, reason:%s", server, tstrerror(code));
    return TSDB_CODE_RPC_FQDN_ERROR;
  }
  char buf[TD_IP_LEN] = {0};
  taosInetNtoa(buf, ip);
  int ret = uv_ip4_addr(buf, port, dest);
  if (ret != 0) {
    tError("http-report failed to get addr, reason:%s", uv_err_name(ret));
    return TSDB_CODE_THIRDPARTY_ERROR;
  }
  return 0;
}

static void* httpThread(void* arg) {
  SHttpModule* http = (SHttpModule*)arg;
  setThreadName("http-cli-send-thread");
  taosSetCpuAffinity(THREAD_CAT_MANAGEMENT);
  TAOS_UNUSED(uv_run(http->loop, UV_RUN_DEFAULT));
  return NULL;
}

static int32_t httpCreateMsg(const char* server, const char* uri, uint16_t port, char* pCont, int32_t contLen,
                             EHttpCompFlag flag, int64_t chanId, const char* qid, SHttpMsg** httpMsg) {
  int64_t seqNum = atomic_fetch_add_64(&httpSeqNum, 1);
  if (server == NULL || uri == NULL) {
    tError("http-report failed to report to invalid addr, chanId:%" PRId64 ", seq:%" PRId64, chanId, seqNum);
    *httpMsg = NULL;
    return TSDB_CODE_INVALID_PARA;
  }

  if (pCont == NULL || contLen == 0) {
    tError("http-report failed to report empty packet, chanId:%" PRId64 ", seq:%" PRId64, chanId, seqNum);
    *httpMsg = NULL;
    return TSDB_CODE_INVALID_PARA;
  }

  SHttpMsg* msg = taosMemoryCalloc(1, sizeof(SHttpMsg));
  if (msg == NULL) {
    *httpMsg = NULL;
    return terrno;
  }

  msg->seq = seqNum;
  msg->port = port;
  msg->server = taosStrdup(server);
  msg->uri = taosStrdup(uri);
  msg->cont = taosMemoryMalloc(contLen);
  if (msg->server == NULL || msg->uri == NULL || msg->cont == NULL) {
    httpDestroyMsg(msg);
    *httpMsg = NULL;
    return terrno;
  }

  if (qid != NULL) {
    msg->qid = taosStrdup(qid);
    if (msg->qid == NULL) {
      httpDestroyMsg(msg);
      *httpMsg = NULL;
      return terrno;
    }
  } else {
    msg->qid = NULL;
  }

  memcpy(msg->cont, pCont, contLen);
  msg->len = contLen;
  msg->flag = flag;
  msg->quit = 0;
  msg->chanId = chanId;
  *httpMsg = msg;
  return 0;
}
static void httpDestroyMsg(SHttpMsg* msg) {
  if (msg == NULL) return;

  taosMemoryFree(msg->server);
  taosMemoryFree(msg->uri);
  taosMemoryFree(msg->cont);
  if (msg->qid != NULL) taosMemoryFree(msg->qid);
  if (msg->getUrl != NULL) taosMemoryFree(msg->getUrl);
  taosMemoryFree(msg);
}
static void httpDestroyMsgWrapper(void* cont, void* param) {
  SHttpMsg* pMsg = cont;
  if (pMsg == NULL) return;
  tWarn("http-report destroy msg, chanId:%" PRId64 ", seq:%" PRId64, pMsg->chanId, pMsg->seq);
  if (pMsg->isGet && pMsg->getCb != NULL) {
    pMsg->getCb(TSDB_CODE_HTTP_MODULE_QUIT, NULL, 0, pMsg->getCbParam);
  }
  httpDestroyMsg(pMsg);
}

static void httpMayDiscardMsg(SHttpModule* http, SAsyncItem* item, queue* failQ) {
  SHttpMsg *msg = NULL, *quitMsg = NULL;
  if (atomic_load_8(&http->quit) == 0) {
    return;
  }

  while (!QUEUE_IS_EMPTY(&item->qmsg)) {
    queue* h = QUEUE_HEAD(&item->qmsg);
    QUEUE_REMOVE(h);
    msg = QUEUE_DATA(h, SHttpMsg, q);
    if (!msg->quit) {
      tError("http-report failed to report chanId:%" PRId64 ", seq:%" PRId64 ", reason:%s", msg->chanId, msg->seq,
             tstrerror(TSDB_CODE_HTTP_MODULE_QUIT));
      if (msg->isGet) {
        // Invoke the callback after unlocking item->mtx so it cannot deadlock on a new request.
        QUEUE_PUSH(failQ, &msg->q);
      } else {
        httpDestroyMsg(msg);
      }
    } else {
      quitMsg = msg;
    }
  }
  if (quitMsg != NULL) {
    QUEUE_PUSH(&item->qmsg, &quitMsg->q);
  }
}
static void httpTrace(queue* q) {
  if (!(rpcDebugFlag & DEBUG_DEBUG) || (QUEUE_IS_EMPTY(q))) {
    return;
  }

  int64_t   startSeq = 0, endSeq = 0;
  SHttpMsg* msg = NULL;

  queue* h = QUEUE_HEAD(q);
  msg = QUEUE_DATA(h, SHttpMsg, q);
  startSeq = msg->seq;

  h = QUEUE_TAIL(q);
  msg = QUEUE_DATA(h, SHttpMsg, q);
  endSeq = msg->seq;

  tDebug("http-report process msg, start_seq:%" PRId64 ", end_seq:%" PRId64 ", max_seq:%" PRId64, startSeq, endSeq,
         atomic_load_64(&httpSeqNum) - 1);
}

static void httpAsyncCb(uv_async_t* handle) {
  SAsyncItem*  item = handle->data;
  SHttpModule* http = item->pThrd;

  SHttpMsg *msg = NULL, *quitMsg = NULL;
  queue     wq;
  QUEUE_INIT(&wq);
  queue failQ;
  QUEUE_INIT(&failQ);

  static int32_t BATCH_SIZE = 20;
  int32_t        count = 0;
  bool           hasPending = false;

  if ((taosThreadMutexLock(&item->mtx)) != 0) {
    tError("http-report failed to lock mutex");
  }
  httpMayDiscardMsg(http, item, &failQ);

  while (!QUEUE_IS_EMPTY(&item->qmsg) && count++ < BATCH_SIZE) {
    queue* h = QUEUE_HEAD(&item->qmsg);
    QUEUE_REMOVE(h);
    QUEUE_PUSH(&wq, h);
  }
  hasPending = !QUEUE_IS_EMPTY(&item->qmsg);
  if (taosThreadMutexUnlock(&item->mtx) != 0) {
    tError("http-report failed to unlock mutex");
  }
  if (hasPending) {
    int ret = uv_async_send(handle);
    if (ret != 0) {
      tError("http-report failed to continue async batch since %s", uv_err_name(ret));
    }
  }

  while (!QUEUE_IS_EMPTY(&failQ)) {
    queue* h = QUEUE_HEAD(&failQ);
    QUEUE_REMOVE(h);
    msg = QUEUE_DATA(h, SHttpMsg, q);
    if (msg->getCb != NULL) {
      msg->getCb(TSDB_CODE_HTTP_MODULE_QUIT, NULL, 0, msg->getCbParam);
    }
    httpDestroyMsg(msg);
  }
  msg = NULL;

  httpTrace(&wq);

  while (!QUEUE_IS_EMPTY(&wq)) {
    queue* h = QUEUE_HEAD(&wq);
    QUEUE_REMOVE(h);
    msg = QUEUE_DATA(h, SHttpMsg, q);
    if (msg->quit) {
      quitMsg = msg;
    } else if (msg->isGet) {
      httpHandleGetReq(msg);
    } else {
      httpHandleReq(msg);
    }
  }
  if (quitMsg) httpHandleQuit(quitMsg);
}

static FORCE_INLINE void destroyHttpClient(SHttpClient* cli) {
  taosMemoryFree(cli->wbuf[0].base);
  taosMemoryFree(cli->wbuf[1].base);
  taosMemoryFree(cli->wbuf);
  taosMemoryFree(cli->rbuf);
  taosMemoryFree(cli->addr);
  // taosFreeHttpRecvHandle(cli->recvBufRid);

  taosMemoryFree(cli);
}

static FORCE_INLINE void clientCloseCb(uv_handle_t* handle) {
  SHttpClient* cli = handle->data;

  int64_t      chanId = cli->chanId;
  SHttpModule* http = taosAcquireRef(httpRefMgt, cli->chanId);
  if (http != NULL) {
    http->connNum -= 1;
    TAOS_UNUSED(taosReleaseRef(httpRefMgt, chanId));
  }

  destroyHttpClient(cli);
}

static FORCE_INLINE void clientAllocBuffCb(uv_handle_t* handle, size_t suggested_size, uv_buf_t* buf) {
  SHttpClient* cli = handle->data;
  buf->base = cli->rbuf;
  buf->len = HTTP_RECV_BUF_SIZE;
}

static FORCE_INLINE void clientRecvCb(uv_stream_t* handle, ssize_t nread, const uv_buf_t* buf) {
  STUB_RAND_NETWORK_ERR(nread);
  SHttpClient* cli = handle->data;
  if (nread < 0) {
    tError("http-report recv error:%s, seq:%" PRId64, uv_strerror(nread), cli->seq);
  } else {
    tTrace("http-report succ to recv %d bytes, seq:%" PRId64, (int32_t)nread, cli->seq);
    if (cli->recvBufRid > 0) {
      SHttpRecvBuf* p = taosAcquireRef(httpRecvRefMgt, cli->recvBufRid);
      if (p != NULL) {
        taosWLockLatch(&p->latch);
        if (p->inited != 0) {
          tDebug("http-report already recv valid data");
        } else {
          p->pBuf = taosMemoryCalloc(1, nread + 1);
          if (p->pBuf != NULL) {
            memcpy(p->pBuf, buf->base, nread);
            p->nBuf = nread;
            p->inited = 1;
          } else {
            tError("http-report failed to dump recv since %s", tstrerror(terrno));
          }
        }
        taosWUnLockLatch(&p->latch);
        TAOS_UNUSED(taosReleaseRef(httpRecvRefMgt, cli->recvBufRid));
        cli->recvBufRid = 0;
      } else {
        tDebug("http-report failed to acquire recv buf since %s", tstrerror(terrno));
      }
    }
  }
  if (!uv_is_closing((uv_handle_t*)&cli->tcp)) {
    uv_close((uv_handle_t*)&cli->tcp, clientCloseCb);
  }
}
static void clientSentCb(uv_write_t* req, int32_t status) {
  STUB_RAND_NETWORK_ERR(status);
  SHttpClient* cli = req->data;
  if (status != 0) {
    tError("http-report failed to send data, reason:%s, dst:%s:%d, chanId:%" PRId64 ", seq:%" PRId64,
           uv_strerror(status), cli->addr, cli->port, cli->chanId, cli->seq);
    if (!uv_is_closing((uv_handle_t*)&cli->tcp)) {
      uv_close((uv_handle_t*)&cli->tcp, clientCloseCb);
    }
    return;
  } else {
    tTrace("http-report succ to send data, chanId:%" PRId64 ", seq:%" PRId64, cli->chanId, cli->seq);
  }

  status = uv_read_start((uv_stream_t*)&cli->tcp, clientAllocBuffCb, clientRecvCb);
  if (status != 0) {
    tError("http-report failed to recv data,reason:%s, dst:%s:%d, chanId:%" PRId64 ", seq:%" PRId64,
           uv_strerror(status), cli->addr, cli->port, cli->chanId, cli->seq);
    if (!uv_is_closing((uv_handle_t*)&cli->tcp)) {
      uv_close((uv_handle_t*)&cli->tcp, clientCloseCb);
    }
  }
}
static void clientConnCb(uv_connect_t* req, int32_t status) {
  STUB_RAND_NETWORK_ERR(status);
  SHttpClient* cli = req->data;
  int64_t      chanId = cli->chanId;

  SHttpModule* http = taosAcquireRef(httpRefMgt, chanId);
  if (status != 0) {
    httpFailFastMayUpdate(http->connStatusTable, cli->addr, cli->port, 0);
    tError("http-report failed to conn to server, reason:%s, dst:%s:%d, chanId:%" PRId64 ", seq:%" PRId64,
           uv_strerror(status), cli->addr, cli->port, chanId, cli->seq);
    if (!uv_is_closing((uv_handle_t*)&cli->tcp)) {
      uv_close((uv_handle_t*)&cli->tcp, clientCloseCb);
    }
    TAOS_UNUSED(taosReleaseRef(httpRefMgt, chanId));
    return;
  }
  http->connNum += 1;

  httpFailFastMayUpdate(http->connStatusTable, cli->addr, cli->port, 1);

  status = uv_write(&cli->req, (uv_stream_t*)&cli->tcp, cli->wbuf, 2, clientSentCb);
  if (0 != status) {
    tError("http-report failed to send data,reason:%s, dst:%s:%d, chanId:%" PRId64 ", seq:%" PRId64,
           uv_strerror(status), cli->addr, cli->port, chanId, cli->seq);
    if (!uv_is_closing((uv_handle_t*)&cli->tcp)) {
      uv_close((uv_handle_t*)&cli->tcp, clientCloseCb);
    }
  }
  TAOS_UNUSED(taosReleaseRef(httpRefMgt, chanId));
}

static void httpCurlGlobalInit(void) {
  CURLcode rc = curl_global_init(CURL_GLOBAL_ALL);
  if (rc != CURLE_OK) {
    tError("http-get failed to initialize curl global state, reason:%s", curl_easy_strerror(rc));
    return;
  }
  atomic_store_32(&curlGlobalInited, 1);
}

static FORCE_INLINE void httpCurlTimerCloseCb(uv_handle_t* handle) { taosMemoryFree(handle); }

static FORCE_INLINE void httpCurlSockCloseCb(uv_handle_t* handle) {
  SHttpGetSock* sock = (SHttpGetSock*)handle->data;
  taosMemoryFree(sock);
}

static void httpGetReqFree(SHttpGetReq* req) {
  if (req == NULL) return;
  taosMemoryFree(req->url);
  taosMemoryFree(req->buf);
  taosMemoryFree(req);
}

static void httpGetReqUnlink(SHttpModule* http, SHttpGetReq* req) {
  SHttpGetReq** pp = &http->curlReqs;
  while (*pp != NULL) {
    if (*pp == req) {
      *pp = req->next;
      req->next = NULL;
      return;
    }
    pp = &(*pp)->next;
  }
}

// Must run on the HTTP event thread. Reports finished easy handles and releases them.
static void httpCurlCheckDone(SHttpModule* http) {
  if (http == NULL || http->curlMulti == NULL) return;
  int      left = 0;
  CURLMsg* msg = NULL;
  while ((msg = curl_multi_info_read(http->curlMulti, &left)) != NULL) {
    if (msg->msg != CURLMSG_DONE) continue;
    CURL* easy = msg->easy_handle;
    CURLcode res = msg->data.result;
    char*    priv = NULL;
    (void)curl_easy_getinfo(easy, CURLINFO_PRIVATE, &priv);
    (void)curl_multi_remove_handle(http->curlMulti, easy);
    curl_easy_cleanup(easy);

    SHttpGetReq* req = (SHttpGetReq*)priv;
    if (req == NULL) continue;
    req->easy = NULL;
    httpGetReqUnlink(http, req);

    int32_t code = (res == CURLE_OK) ? 0 : TSDB_CODE_RPC_NETWORK_ERROR;
    if (res != CURLE_OK) {
      tError("http-get failed, url:%s, seq:%" PRId64 ", code:%d, reason:%s", req->url != NULL ? req->url : "",
             req->seq, (int32_t)res, curl_easy_strerror(res));
    } else {
      tDebug("http-get completed, url:%s, seq:%" PRId64 ", rspLen:%d", req->url != NULL ? req->url : "", req->seq,
             req->bufLen);
    }
    FAsyncHttpGetCb cb = req->cb;
    void*           cbParam = req->cbParam;
    int32_t         rspLen = (code == 0) ? req->bufLen : 0;
    const char*     rsp = (code == 0) ? req->buf : NULL;
    if (cb != NULL) {
      cb(code, rsp, rspLen, cbParam);
    }
    httpGetReqFree(req);
  }
}

static void httpCurlSocketAction(SHttpModule* http, curl_socket_t s, int evBitmask) {
  if (http == NULL || http->curlMulti == NULL) return;
  int       running = 0;
  CURLMcode mc = curl_multi_socket_action(http->curlMulti, s, evBitmask, &running);
  if (mc != CURLM_OK) {
    tError("http-get multi action failed, reason:%s", curl_multi_strerror(mc));
  }
  httpCurlCheckDone(http);
}

static void httpCurlTimerTimeoutCb(uv_timer_t* handle) {
  SHttpModule* http = (SHttpModule*)handle->data;
  if (http == NULL) return;
  httpCurlSocketAction(http, CURL_SOCKET_TIMEOUT, 0);
}

static int httpCurlMultiTimerCb(CURLM* multi, long timeoutMs, void* userp) {
  TAOS_UNUSED(multi);
  SHttpModule* http = (SHttpModule*)userp;
  if (http == NULL || http->curlTimer == NULL) return 0;
  if (timeoutMs < 0) {
    (void)uv_timer_stop(http->curlTimer);
  } else {
    if (timeoutMs == 0) timeoutMs = 1;
    int err = uv_timer_start(http->curlTimer, httpCurlTimerTimeoutCb, (uint64_t)timeoutMs, 0);
    if (err != 0) {
      tError("http-get failed to start curl timer, reason:%s", uv_strerror(err));
    }
  }
  return 0;
}

static void httpCurlPollCb(uv_poll_t* handle, int status, int events) {
  SHttpGetSock* sock = (SHttpGetSock*)handle->data;
  if (sock == NULL || sock->http == NULL) return;
  int flags = 0;
  if (status < 0) {
    flags |= CURL_CSELECT_ERR;
  }
  if (events & UV_READABLE) flags |= CURL_CSELECT_IN;
  if (events & UV_WRITABLE) flags |= CURL_CSELECT_OUT;
  httpCurlSocketAction(sock->http, sock->fd, flags);
}

static int httpCurlSockCb(CURL* easy, curl_socket_t s, int what, void* userp, void* socketp) {
  TAOS_UNUSED(easy);
  SHttpModule* http = (SHttpModule*)userp;
  if (http == NULL) return 0;

  if (what == CURL_POLL_REMOVE) {
    SHttpGetSock* sock = (SHttpGetSock*)socketp;
    if (sock != NULL) {
      (void)uv_poll_stop(&sock->poll);
      if (!uv_is_closing((uv_handle_t*)&sock->poll)) {
        uv_close((uv_handle_t*)&sock->poll, httpCurlSockCloseCb);
      }
      if (http->curlMulti != NULL) {
        (void)curl_multi_assign(http->curlMulti, s, NULL);
      }
    }
    return 0;
  }

  SHttpGetSock* sock = (SHttpGetSock*)socketp;
  if (sock == NULL) {
    sock = taosMemoryCalloc(1, sizeof(SHttpGetSock));
    if (sock == NULL) {
      tError("http-get failed to allocate poll handle for fd:%d, reason:%s", (int)s, tstrerror(terrno));
      return 0;
    }
    int err = uv_poll_init_socket(http->loop, &sock->poll, s);
    if (err != 0) {
      tError("http-get failed to init poll for fd:%d, reason:%s", (int)s, uv_strerror(err));
      taosMemoryFree(sock);
      return 0;
    }
    sock->poll.data = sock;
    sock->fd = s;
    sock->http = http;
    if (http->curlMulti != NULL) {
      (void)curl_multi_assign(http->curlMulti, s, sock);
    }
  }

  int events = 0;
  if (what & CURL_POLL_IN) events |= UV_READABLE;
  if (what & CURL_POLL_OUT) events |= UV_WRITABLE;
  int err = uv_poll_start(&sock->poll, events, httpCurlPollCb);
  if (err != 0) {
    tError("http-get failed to start poll for fd:%d, reason:%s", (int)s, uv_strerror(err));
  }
  return 0;
}

static curl_socket_t httpCurlOpensocketCb(void* clientp, curlsocktype purpose, struct curl_sockaddr* address) {
  const char* url = (const char*)clientp;
  if (purpose == CURLSOCKTYPE_IPCXN && taosIsPrivateIp((const struct sockaddr*)&address->addr)) {
    tError("http-get blocked connection to a private/internal address, url:%s", url != NULL ? url : "");
    return CURL_SOCKET_BAD;
  }
  return socket(address->family, address->socktype, address->protocol);
}

static size_t httpCurlWriteCb(char* ptr, size_t size, size_t nmemb, void* userdata) {
  SHttpGetReq* req = (SHttpGetReq*)userdata;
  if (req == NULL || size == 0 || nmemb == 0 || ptr == NULL) return 0;
  if (nmemb > (size_t)INT32_MAX / size) return 0;
  size_t n = size * nmemb;
  if ((int64_t)req->bufLen + (int64_t)n > (int64_t)INT32_MAX - 1) return 0;
  int64_t need = (int64_t)req->bufLen + (int64_t)n + 1;
  if (need > req->bufCap) {
    int64_t cap = req->bufCap > 0 ? req->bufCap : 1024;
    while (cap < need) {
      cap *= 2;
    }
    char* buf = taosMemoryRealloc(req->buf, (size_t)cap);
    if (buf == NULL) return 0;
    req->buf = buf;
    req->bufCap = (int32_t)cap;
  }
  (void)memcpy(req->buf + req->bufLen, ptr, n);
  req->bufLen += (int32_t)n;
  req->buf[req->bufLen] = '\0';
  return n;
}

static void httpCurlCancelAll(SHttpModule* http) {
  if (http == NULL) return;
  while (http->curlReqs != NULL) {
    SHttpGetReq* req = http->curlReqs;
    http->curlReqs = req->next;
    req->next = NULL;
    if (req->easy != NULL && http->curlMulti != NULL) {
      (void)curl_multi_remove_handle(http->curlMulti, req->easy);
      curl_easy_cleanup(req->easy);
      req->easy = NULL;
    }
    FAsyncHttpGetCb cb = req->cb;
    void*           cbParam = req->cbParam;
    if (cb != NULL) {
      cb(TSDB_CODE_HTTP_MODULE_QUIT, NULL, 0, cbParam);
    }
    httpGetReqFree(req);
  }
}

static void httpHandleGetReq(SHttpMsg* msg) {
  int64_t         chanId = msg->chanId;
  FAsyncHttpGetCb cb = msg->getCb;
  void*           cbParam = msg->getCbParam;
  SHttpModule*    http = taosAcquireRef(httpRefMgt, chanId);
  if (http == NULL) {
    int32_t code = terrno != 0 ? terrno : TSDB_CODE_HTTP_MODULE_QUIT;
    if (cb != NULL) cb(code, NULL, 0, cbParam);
    httpDestroyMsg(msg);
    return;
  }
  if (atomic_load_8(&http->quit) || http->curlMulti == NULL) {
    TAOS_UNUSED(taosReleaseRef(httpRefMgt, chanId));
    if (cb != NULL) cb(TSDB_CODE_HTTP_MODULE_QUIT, NULL, 0, cbParam);
    httpDestroyMsg(msg);
    return;
  }

  SHttpGetReq* req = taosMemoryCalloc(1, sizeof(SHttpGetReq));
  if (req == NULL) {
    int32_t code = terrno != 0 ? terrno : TSDB_CODE_OUT_OF_MEMORY;
    TAOS_UNUSED(taosReleaseRef(httpRefMgt, chanId));
    if (cb != NULL) cb(code, NULL, 0, cbParam);
    httpDestroyMsg(msg);
    return;
  }
  req->http = http;
  req->url = msg->getUrl;
  msg->getUrl = NULL;
  req->cb = cb;
  req->cbParam = cbParam;
  req->timeoutMs = msg->timeoutMs > 0 ? msg->timeoutMs : HTTP_GET_DEFAULT_TIMEOUT_MS;
  req->allowInternalUrl = msg->allowInternalUrl;
  req->seq = msg->seq;
  int64_t seq = msg->seq;
  httpDestroyMsg(msg);
  msg = NULL;

  int32_t code = 0;
  req->easy = curl_easy_init();
  if (req->easy == NULL) {
    code = TSDB_CODE_THIRDPARTY_ERROR;
  } else {
    CURLcode crc = curl_easy_setopt(req->easy, CURLOPT_URL, req->url);
    if (crc == CURLE_OK) crc = curl_easy_setopt(req->easy, CURLOPT_FOLLOWLOCATION, 0L);
    if (crc == CURLE_OK) crc = curl_easy_setopt(req->easy, CURLOPT_NOSIGNAL, 1L);
    if (crc == CURLE_OK) crc = curl_easy_setopt(req->easy, CURLOPT_TIMEOUT_MS, (long)req->timeoutMs);
    if (crc == CURLE_OK) crc = curl_easy_setopt(req->easy, CURLOPT_HTTPGET, 1L);
    if (crc == CURLE_OK) crc = curl_easy_setopt(req->easy, CURLOPT_WRITEFUNCTION, httpCurlWriteCb);
    if (crc == CURLE_OK) crc = curl_easy_setopt(req->easy, CURLOPT_WRITEDATA, req);
    if (crc == CURLE_OK) crc = curl_easy_setopt(req->easy, CURLOPT_PRIVATE, (char*)req);
    if (crc == CURLE_OK && !req->allowInternalUrl) {
      crc = curl_easy_setopt(req->easy, CURLOPT_OPENSOCKETFUNCTION, httpCurlOpensocketCb);
      if (crc == CURLE_OK) crc = curl_easy_setopt(req->easy, CURLOPT_OPENSOCKETDATA, req->url);
    }
    if (crc != CURLE_OK) {
      tError("http-get failed to configure curl, url:%s, seq:%" PRId64 ", reason:%s",
             req->url != NULL ? req->url : "", seq, curl_easy_strerror(crc));
      code = TSDB_CODE_THIRDPARTY_ERROR;
    } else {
      req->next = http->curlReqs;
      http->curlReqs = req;
      CURLMcode mc = curl_multi_add_handle(http->curlMulti, req->easy);
      if (mc != CURLM_OK) {
        tError("http-get failed to add easy handle, url:%s, seq:%" PRId64 ", reason:%s",
               req->url != NULL ? req->url : "", seq, curl_multi_strerror(mc));
        httpGetReqUnlink(http, req);
        code = TSDB_CODE_THIRDPARTY_ERROR;
      }
    }
  }
  if (code != 0) {
    if (req->easy != NULL) {
      curl_easy_cleanup(req->easy);
      req->easy = NULL;
    }
    if (cb != NULL) cb(code, NULL, 0, cbParam);
    httpGetReqFree(req);
    TAOS_UNUSED(taosReleaseRef(httpRefMgt, chanId));
    return;
  }

  httpCurlSocketAction(http, CURL_SOCKET_TIMEOUT, 0);
  TAOS_UNUSED(taosReleaseRef(httpRefMgt, chanId));
}

int32_t taosSendAsyncHttpGet(const char* url, int64_t timeoutMs, bool allowInternalUrl, FAsyncHttpGetCb cb,
                             void* param) {
  if (url == NULL || cb == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  TAOS_UNUSED(taosThreadOnce(&transHttpInit, transHttpEnvInit));
  if (httpDefaultChanId < 0 || httpRefMgt == 0) {
    return TSDB_CODE_HTTP_MODULE_QUIT;
  }

  SHttpMsg* msg = taosMemoryCalloc(1, sizeof(SHttpMsg));
  if (msg == NULL) {
    return terrno != 0 ? terrno : TSDB_CODE_OUT_OF_MEMORY;
  }
  msg->getUrl = taosStrdup(url);
  if (msg->getUrl == NULL) {
    int32_t code = terrno != 0 ? terrno : TSDB_CODE_OUT_OF_MEMORY;
    taosMemoryFree(msg);
    return code;
  }
  msg->isGet = 1;
  msg->allowInternalUrl = allowInternalUrl ? 1 : 0;
  msg->timeoutMs = timeoutMs > 0 ? timeoutMs : HTTP_GET_DEFAULT_TIMEOUT_MS;
  msg->getCb = cb;
  msg->getCbParam = param;
  // Keep a local copy: once transAsyncSend() succeeds the event thread owns and may free msg immediately.
  int64_t chanId = httpDefaultChanId;
  msg->chanId = chanId;
  msg->seq = atomic_fetch_add_64(&httpSeqNum, 1);

  SHttpModule* load = taosAcquireRef(httpRefMgt, chanId);
  if (load == NULL) {
    int32_t code = terrno != 0 ? terrno : TSDB_CODE_HTTP_MODULE_QUIT;
    httpDestroyMsg(msg);
    return code;
  }
  if (atomic_load_8(&load->quit)) {
    TAOS_UNUSED(taosReleaseRef(httpRefMgt, chanId));
    httpDestroyMsg(msg);
    return TSDB_CODE_HTTP_MODULE_QUIT;
  }
  int32_t code = transAsyncSend(load->asyncPool, &(msg->q));
  if (code != 0) {
    TAOS_UNUSED(taosReleaseRef(httpRefMgt, chanId));
    httpDestroyMsg(msg);
    return TSDB_CODE_HTTP_MODULE_QUIT;
  }
  msg = NULL;
  TAOS_UNUSED(taosReleaseRef(httpRefMgt, chanId));
  return 0;
}

int32_t httpSendQuit(SHttpModule* http, int64_t chanId) {
  SHttpMsg* msg = taosMemoryCalloc(1, sizeof(SHttpMsg));
  if (msg == NULL) {
    return terrno;
  }
  msg->seq = atomic_fetch_add_64(&httpSeqNum, 1);
  msg->quit = 1;
  msg->chanId = chanId;

  int ret = transAsyncSend(http->asyncPool, &(msg->q));
  if (ret != 0) {
    taosMemoryFree(msg);
    return TSDB_CODE_THIRDPARTY_ERROR;
  }

  return 0;
}

static void httpDestroyClientCb(uv_handle_t* handle) {
  SHttpClient* http = handle->data;
  destroyHttpClient(http);
}
static void httpWalkCb(uv_handle_t* handle, void* arg) {
  // impl later
  if (!uv_is_closing(handle)) {
    uv_handle_type type = uv_handle_get_type(handle);
    if (type == UV_TCP) {
      uv_close(handle, httpDestroyClientCb);
    } else if (type == UV_POLL) {
      uv_close(handle, httpCurlSockCloseCb);
    } else {
      uv_close(handle, NULL);
    }
  }
  return;
}
static void httpHandleQuit(SHttpMsg* msg) {
  int64_t seq = msg->seq;
  int64_t chanId = msg->chanId;
  taosMemoryFree(msg);

  tDebug("http-report receive quit, chanId:%" PRId64 ", seq:%" PRId64, chanId, seq);
  SHttpModule* http = taosAcquireRef(httpRefMgt, chanId);
  if (http == NULL) return;
  httpCurlCancelAll(http);
  if (http->curlTimer != NULL) {
    uv_timer_t* timer = http->curlTimer;
    http->curlTimer = NULL;
    (void)uv_timer_stop(timer);
    if (!uv_is_closing((uv_handle_t*)timer)) {
      uv_close((uv_handle_t*)timer, httpCurlTimerCloseCb);
    }
  }
  uv_walk(http->loop, httpWalkCb, NULL);
  TAOS_UNUSED(taosReleaseRef(httpRefMgt, chanId));
}

static bool httpFailFastShoudIgnoreMsg(SHashObj* pTable, char* server, int16_t port) {
  char buf[256] = {0};
  snprintf(buf, sizeof(buf) - 1, "%s:%d", server, port);

  int32_t* failedTime = (int32_t*)taosHashGet(pTable, buf, strlen(buf));
  if (failedTime == NULL) {
    return false;
  }

  int32_t now = taosGetTimestampSec();
  if (*failedTime > now - FAST_FAILURE_LIMIT) {
    tDebug("http-report succ to ignore msg,reason:connection timed out, dst:%s", buf);
    return true;
  } else {
    return false;
  }
}
static void httpFailFastMayUpdate(SHashObj* pTable, char* server, int16_t port, int8_t succ) {
  int32_t code = 0;
  char    buf[256] = {0};
  snprintf(buf, sizeof(buf) - 1, "%s:%d", server, port);

  if (succ) {
    TAOS_UNUSED(taosHashRemove(pTable, buf, strlen(buf)));
  } else {
    int32_t st = taosGetTimestampSec();
    if ((code = taosHashPut(pTable, buf, strlen(buf), &st, sizeof(st))) != 0) {
      tError("http-report failed to update conn status, dst:%s, reason:%s", buf, tstrerror(code));
    }
  }
  return;
}
static void httpHandleReq(SHttpMsg* msg) {
  int64_t chanId = msg->chanId;
  int32_t ignore = false;
  char*   header = NULL;
  int32_t code = 0;

  SHttpModule* http = taosAcquireRef(httpRefMgt, chanId);
  if (http == NULL) {
    code = terrno;
    goto END;
  }
  if (httpFailFastShoudIgnoreMsg(http->connStatusTable, msg->server, msg->port)) {
    ignore = true;
    goto END;
  }
  struct sockaddr_in dest = {0};
  if (taosBuildDstAddr(msg->server, msg->port, &dest) < 0) {
    goto END;
  }

  if (msg->flag == HTTP_GZIP) {
    int32_t dstLen = taosCompressHttpRport(msg->cont, msg->len);
    if (dstLen > 0) {
      msg->len = dstLen;
    } else {
      msg->flag = HTTP_FLAT;
    }
    if (dstLen < 0) {
      code = dstLen;
      goto END;
    }
  }

  int32_t cap = 2048;
  header = taosMemoryCalloc(1, cap);
  if (header == NULL) {
    code = terrno;
    goto END;
  }

  int32_t headLen = taosBuildHttpHeader(msg->server, msg->uri, msg->len, msg->qid, header, cap, msg->flag);
  if (headLen < 0) {
    code = headLen;
    goto END;
  }

  uv_buf_t* wb = taosMemoryCalloc(2, sizeof(uv_buf_t));
  if (wb == NULL) {
    code = terrno;
    goto END;
  }

  wb[0] = uv_buf_init((char*)header, strlen(header));  //  heap var
  wb[1] = uv_buf_init((char*)msg->cont, msg->len);     //  heap var

  SHttpClient* cli = taosMemoryCalloc(1, sizeof(SHttpClient));
  if (cli == NULL) {
    taosMemoryFree(wb);
    code = terrno;
    goto END;
  }
  cli->seq = msg->seq;
  cli->conn.data = cli;
  cli->tcp.data = cli;
  cli->req.data = cli;
  cli->dest = dest;
  cli->chanId = chanId;
  cli->addr = msg->server;
  cli->port = msg->port;
  cli->recvBufRid = msg->recvBufRid;

  if (msg->qid != NULL) taosMemoryFree(msg->qid);
  taosMemoryFree(msg->uri);
  taosMemoryFree(msg);

  cli->wbuf = wb;
  cli->rbuf = taosMemoryCalloc(1, HTTP_RECV_BUF_SIZE);
  if (cli->rbuf == NULL) {
    tError("http-report failed to alloc read buf, dst:%s:%d, chanId:%" PRId64 ", seq:%" PRId64 ",reason:%s", cli->addr,
           cli->port, chanId, cli->seq, tstrerror(TSDB_CODE_OUT_OF_MEMORY));
    destroyHttpClient(cli);
    TAOS_UNUSED(taosReleaseRef(httpRefMgt, chanId));
    return;
  }

  int err = uv_tcp_init(http->loop, &cli->tcp);
  if (err != 0) {
    tError("http-report failed to init socket handle, dst:%s:%d, chanId:%" PRId64 ", seq:%" PRId64 ", reason:%s",
           cli->addr, cli->port, chanId, cli->seq, uv_strerror(err));
    destroyHttpClient(cli);
    TAOS_UNUSED(taosReleaseRef(httpRefMgt, chanId));
    return;
  }

  // set up timeout to avoid stuck;
  int32_t fd = taosCreateSocketWithTimeout(5000, 0);
  if (fd < 0) {
    tError("http-report failed to open socket, dst:%s:%d, chanId:%" PRId64 ", seq:%" PRId64 ", reason:%s", cli->addr,
           cli->port, chanId, cli->seq, tstrerror(terrno));
    destroyHttpClient(cli);
    TAOS_UNUSED(taosReleaseRef(httpRefMgt, chanId));
    return;
  }

  int ret = uv_tcp_open((uv_tcp_t*)&cli->tcp, fd);
  if (ret != 0) {
    tError("http-report failed to open socket, dst:%s:%d, chanId:%" PRId64 ", seq:%" PRId64 ", reason:%s", cli->addr,
           cli->port, chanId, cli->seq, uv_strerror(ret));

    destroyHttpClient(cli);
    TAOS_UNUSED(taosReleaseRef(httpRefMgt, chanId));
    return;
  }

  ret = uv_tcp_connect(&cli->conn, &cli->tcp, (const struct sockaddr*)&cli->dest, clientConnCb);
  if (ret != 0) {
    tError("http-report failed to connect to http-server,dst:%s:%d, chanId:%" PRId64 ", seq:%" PRId64 ", reason:%s",
           cli->addr, cli->port, chanId, cli->seq, uv_strerror(ret));
    httpFailFastMayUpdate(http->connStatusTable, cli->addr, cli->port, 0);
    uv_close((uv_handle_t*)&cli->tcp, httpDestroyClientCb);
  }
  TAOS_UNUSED(taosReleaseRef(httpRefMgt, chanId));
  return;

END:
  if (ignore == false) {
    tError("http-report failed to report to addr:%s:%d, chanId:%" PRId64 ", seq:%" PRId64 " reason:%s", msg->server,
           msg->port, chanId, msg->seq, tstrerror(code));
  }
  httpDestroyMsg(msg);
  taosMemoryFree(header);
  TAOS_UNUSED(taosReleaseRef(httpRefMgt, chanId));
}

static void httpModuleDestroy(SHttpModule* http) {
  if (http == NULL) return;

  if (http->asyncPool != NULL) {
    TRANS_DESTROY_ASYNC_POOL_MSG(http->asyncPool, SHttpMsg, httpDestroyMsgWrapper, NULL);
    transAsyncPoolDestroy(http->asyncPool);
  }
  if (http->curlMulti != NULL) {
    CURLMcode mc = curl_multi_cleanup(http->curlMulti);
    if (mc != CURLM_OK) {
      tError("http-get failed to clean up curl multi, reason:%s", curl_multi_strerror(mc));
    }
    http->curlMulti = NULL;
  }
  if (http->curlTimer != NULL) {
    uv_timer_t* timer = http->curlTimer;
    http->curlTimer = NULL;
    if (!uv_is_closing((uv_handle_t*)timer)) {
      uv_close((uv_handle_t*)timer, httpCurlTimerCloseCb);
      if (http->loop != NULL) {
        (void)uv_run(http->loop, UV_RUN_NOWAIT);
      }
    }
  }
  if (http->loop) {
    int32_t closeCode = uv_loop_close(http->loop);
    if (closeCode != 0) {
      tError("http-report failed to close uv loop, reason:%s", uv_strerror(closeCode));
    }
    taosMemoryFree(http->loop);
  }

  taosHashCleanup(http->connStatusTable);
  // not free http, http freeed by ref
}

void httpModuleDestroy2(SHttpModule* http) {
  if (http == NULL) return;
  httpModuleDestroy(http);
  taosMemoryFree(http);
}

static int32_t taosSendHttpReportImplByChan2(const char* server, const char* uri, uint16_t port, char* pCont,
                                             int32_t contLen, EHttpCompFlag flag, int64_t chanId, const char* qid,
                                             int64_t recvBufRid) {
  SHttpModule* load = NULL;
  SHttpMsg*    msg = NULL;
  int32_t      code = httpCreateMsg(server, uri, port, pCont, contLen, flag, chanId, qid, &msg);
  if (code != 0) {
    goto _ERROR;
  }

  msg->recvBufRid = recvBufRid;

  load = taosAcquireRef(httpRefMgt, chanId);
  if (load == NULL) {
    code = terrno;
    goto _ERROR;
  }

  if (atomic_load_8(&load->quit)) {
    code = TSDB_CODE_HTTP_MODULE_QUIT;
    goto _ERROR;
  }
  tDebug("http-report start to report, chanId:%" PRId64 ", seq:%" PRId64, chanId, msg->seq);

  code = transAsyncSend(load->asyncPool, &(msg->q));
  if (code != 0) {
    code = TSDB_CODE_HTTP_MODULE_QUIT;
    goto _ERROR;
  }
  msg = NULL;

_ERROR:

  if (code != 0) {
    tError("http-report failed to report reason:%s, chanId:%" PRId64 ", seq:%" PRId64, tstrerror(code), chanId,
           msg == NULL ? 0 : msg->seq);
  }
  httpDestroyMsg(msg);
  if (load != NULL) taosReleaseRef(httpRefMgt, chanId);
  return code;
}
static int32_t taosSendHttpReportImplByChan(const char* server, const char* uri, uint16_t port, char* pCont,
                                            int32_t contLen, EHttpCompFlag flag, int64_t chanId, const char* qid) {
  SHttpModule* load = NULL;
  SHttpMsg*    msg = NULL;
  int32_t      code = httpCreateMsg(server, uri, port, pCont, contLen, flag, chanId, qid, &msg);
  if (code != 0) {
    goto _ERROR;
  }

  load = taosAcquireRef(httpRefMgt, chanId);
  if (load == NULL) {
    code = terrno;
    goto _ERROR;
  }

  if (atomic_load_8(&load->quit)) {
    code = TSDB_CODE_HTTP_MODULE_QUIT;
    goto _ERROR;
  }
  tDebug("http-report start to report, chanId:%" PRId64 ", seq:%" PRId64, chanId, msg->seq);

  code = transAsyncSend(load->asyncPool, &(msg->q));
  if (code != 0) {
    code = TSDB_CODE_HTTP_MODULE_QUIT;
    goto _ERROR;
  }
  msg = NULL;

_ERROR:

  if (code != 0) {
    tError("http-report failed to report reason:%s, chanId:%" PRId64 ", seq:%" PRId64, tstrerror(code), chanId,
           msg == NULL ? 0 : msg->seq);
  }
  httpDestroyMsg(msg);
  if (load != NULL) taosReleaseRef(httpRefMgt, chanId);
  return code;
}

int32_t taosSendHttpReportByChan(const char* server, const char* uri, uint16_t port, char* pCont, int32_t contLen,
                                 EHttpCompFlag flag, int64_t chanId, const char* qid) {
  return taosSendHttpReportImplByChan(server, uri, port, pCont, contLen, flag, chanId, qid);
}

int32_t taosSendHttpReport(const char* server, const char* uri, uint16_t port, char* pCont, int32_t contLen,
                           EHttpCompFlag flag) {
  return taosSendHttpReportWithQID(server, uri, port, pCont, contLen, flag, NULL);
}

int32_t taosSendHttpReportWithQID(const char* server, const char* uri, uint16_t port, char* pCont, int32_t contLen,
                                  EHttpCompFlag flag, const char* qid) {
  TAOS_UNUSED(taosThreadOnce(&transHttpInit, transHttpEnvInit));
  return taosSendHttpReportImplByChan(server, uri, port, pCont, contLen, flag, httpDefaultChanId, qid);
}

int32_t taosSendRecvHttpReportWithQID(const char* server, const char* uri, uint16_t port, char* pCont, int32_t contLen,
                                      EHttpCompFlag flag, const char* qid, int64_t recvBufId) {
  TAOS_UNUSED(taosThreadOnce(&transHttpInit, transHttpEnvInit));
  return taosSendHttpReportImplByChan2(server, uri, port, pCont, contLen, flag, httpDefaultChanId, qid, recvBufId);
}

static void transHttpDestroyHandle(void* handle) { taosMemoryFree(handle); }

static void transHttpDestroyRecvHandle(void* handle) {
  SHttpRecvBuf* p = handle;
  taosMemoryFree(p->pBuf);
  taosMemoryFree(p);
}

int64_t transInitHttpChanImpl();

static void transHttpEnvInit() {
  TAOS_UNUSED(taosThreadOnce(&curlGlobalInitOnce, httpCurlGlobalInit));
  httpRefMgt = taosOpenRef(64, transHttpDestroyHandle);
  httpDefaultChanId = transInitHttpChanImpl();
  httpSeqNum = 0;
  httpRecvRefMgt = taosOpenRef(8, transHttpDestroyRecvHandle);
}

void transHttpEnvDestroy() {
  // remove default chanId
  taosDestroyHttpChan(httpDefaultChanId);
  httpDefaultChanId = -1;
  taosCloseRef(httpRecvRefMgt);
  if (atomic_load_32(&curlGlobalInited) != 0) {
    curl_global_cleanup();
    atomic_store_32(&curlGlobalInited, 0);
  }
}

int64_t transInitHttpChanImpl() {
  int32_t      code = 0;
  SHttpModule* http = taosMemoryCalloc(1, sizeof(SHttpModule));
  if (http == NULL) {
    code = terrno;
    goto _ERROR;
  }

  http->connStatusTable = taosHashInit(4, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), true, HASH_ENTRY_LOCK);
  if (http->connStatusTable == NULL) {
    code = terrno;
    goto _ERROR;
  }

  http->loop = taosMemoryMalloc(sizeof(uv_loop_t));
  if (http->loop == NULL) {
    code = terrno;
    goto _ERROR;
  }

  int err = uv_loop_init(http->loop);
  if (err != 0) {
    tError("http-report failed init uv, reason:%s", uv_strerror(err));
    code = TSDB_CODE_THIRDPARTY_ERROR;
    goto _ERROR;
  }

  http->curlMulti = curl_multi_init();
  if (http->curlMulti == NULL) {
    tError("http-report failed to init curl multi");
    code = TSDB_CODE_THIRDPARTY_ERROR;
    goto _ERROR;
  }
  CURLMcode mrc = curl_multi_setopt(http->curlMulti, CURLMOPT_SOCKETFUNCTION, httpCurlSockCb);
  if (mrc == CURLM_OK) mrc = curl_multi_setopt(http->curlMulti, CURLMOPT_SOCKETDATA, http);
  if (mrc == CURLM_OK) mrc = curl_multi_setopt(http->curlMulti, CURLMOPT_TIMERFUNCTION, httpCurlMultiTimerCb);
  if (mrc == CURLM_OK) mrc = curl_multi_setopt(http->curlMulti, CURLMOPT_TIMERDATA, http);
  if (mrc != CURLM_OK) {
    tError("http-report failed to configure curl multi, reason:%s", curl_multi_strerror(mrc));
    code = TSDB_CODE_THIRDPARTY_ERROR;
    goto _ERROR;
  }
  http->curlTimer = taosMemoryCalloc(1, sizeof(uv_timer_t));
  if (http->curlTimer == NULL) {
    code = terrno;
    goto _ERROR;
  }
  err = uv_timer_init(http->loop, http->curlTimer);
  if (err != 0) {
    tError("http-report failed to init curl timer, reason:%s", uv_strerror(err));
    taosMemoryFree(http->curlTimer);
    http->curlTimer = NULL;
    code = TSDB_CODE_THIRDPARTY_ERROR;
    goto _ERROR;
  }
  http->curlTimer->data = http;

  code = transAsyncPoolCreate(http->loop, 1, http, httpAsyncCb, &http->asyncPool);
  if (code != 0) {
    goto _ERROR;
  }

  http->quit = 0;

  err = taosThreadCreate(&http->thread, NULL, httpThread, (void*)http);
  if (err != 0) {
    code = TAOS_SYSTEM_ERROR(ERRNO);
    goto _ERROR;
  }

  int64_t ref = taosAddRef(httpRefMgt, http);
  if (ref < 0) {
    goto _ERROR;
  }
  return ref;

_ERROR:
  httpModuleDestroy2(http);
  return code;
}
int64_t taosInitHttpChan() {
  TAOS_UNUSED(taosThreadOnce(&transHttpInit, transHttpEnvInit));
  return transInitHttpChanImpl();
}

void taosDestroyHttpChan(int64_t chanId) {
  tDebug("http-report send quit, chanId:%" PRId64, chanId);
  if (chanId < 0) {
    return;
  }
  int          ret = 0;
  SHttpModule* load = taosAcquireRef(httpRefMgt, chanId);
  if (load == NULL) {
    tError("http-report failed to destroy chanId:%" PRId64 ", reason:%s", chanId, tstrerror(terrno));
    ret = terrno;
    return;
  }

  atomic_store_8(&load->quit, 1);
  ret = httpSendQuit(load, chanId);
  if (ret != 0) {
    tDebug("http-report already destroyed, chanId %" PRId64 ",reason:%s", chanId, tstrerror(ret));
    TAOS_UNUSED(taosReleaseRef(httpRefMgt, chanId));
    return;
  }

  if (taosThreadJoin(load->thread, NULL) != 0) {
    tTrace("http-report failed to join thread, chanId %" PRId64, chanId);
  }

  httpModuleDestroy(load);

  TAOS_UNUSED(taosReleaseRef(httpRefMgt, chanId));
  TAOS_UNUSED(taosRemoveRef(httpRefMgt, chanId));
}
static int32_t taosAllocHttpRecvHandle(int64_t* rid) {
  TAOS_UNUSED(taosThreadOnce(&transHttpInit, transHttpEnvInit));
  SHttpRecvBuf* p = taosMemoryCalloc(1, sizeof(SHttpRecvBuf));
  if (p == NULL) {
    return terrno;
  }
  taosInitRWLatch(&p->latch);

  int64_t id = taosAddRef(httpRecvRefMgt, p);
  if (taosAcquireRef(httpRecvRefMgt, id) == NULL) {
    taosMemoryFree(p);
    return terrno;
  }
  *rid = id;
  return 0;
}
static void taosFreeHttpRecvHandle(int64_t rid) {
  if (rid <= 0) {
    return;
  }
  TAOS_UNUSED(taosReleaseRef(httpRecvRefMgt, rid));
  TAOS_UNUSED(taosRemoveRef(httpRecvRefMgt, rid));
}
static int32_t taosGetHttpRecvById(int64_t rid, char** pRecv, int32_t* len) {
  int32_t       code = 0;
  SHttpRecvBuf* p = taosAcquireRef(httpRecvRefMgt, rid);
  if (p == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  taosWLockLatch(&p->latch);
  if (p->inited) {
    *pRecv = p->pBuf;
    *len = p->nBuf;
    p->pBuf = 0;
    p->nBuf = 0;
  } else {
    code = TSDB_CODE_INVALID_PARA;
  }
  taosWUnLockLatch(&p->latch);
  TAOS_UNUSED(taosReleaseRef(httpRecvRefMgt, rid));

  return code;
}

int32_t taosTelemetryMgtInit(STelemAddrMgmt* mgt, char* defaultAddr) {
  tstrncpy(mgt->defaultAddr, defaultAddr, sizeof(mgt->defaultAddr));
  mgt->cachedAddr[0] = 0;
  mgt->recvBufRid = 0;
  return 0;
}
void taosTelemetryDestroy(STelemAddrMgmt* mgt) {
  if (mgt == NULL || mgt->recvBufRid <= 0) {
    return;
  }
  taosFreeHttpRecvHandle(mgt->recvBufRid);
  mgt->recvBufRid = 0;
}
// TODO: parse http response head By LIB
static int32_t taosTelemetryGetValueFromHttpResp(const char* response, const char* key, char* val, int32_t valCap) {
  if (key == NULL || val == NULL || valCap <= 0) {
    return TSDB_CODE_INVALID_PARA;
  }

  int32_t code = 0, line = 0;
  int32_t len = strlen(key);
  int32_t cap = len + 16;
  // const char* reportUrlKey = "\"report_url\":\"";

  char* buf = taosMemoryCalloc(1, cap);
  if (buf == NULL) {
    return terrno;
  }
  int32_t nBytes = snprintf(buf, cap, "\"%s\":\"", key);
  if ((uint32_t)nBytes >= cap) {
    TAOS_CHECK_GOTO(TSDB_CODE_INVALID_PARA, &line, _end);
  }

  char* start = strstr(response, buf);
  if (start) {
    start += strlen(buf);
    char* end = strchr(start, '"');
    if (end && end - start > 0) {
      // Devon scan item 290: the copy length used to be the source span only, so an oversized
      // report_url value in a telemetry response overflowed the caller's fixed-size buffer.
      if (end - start >= valCap) {
        tError("http resp value of key:%s too long, len:%d, cap:%d", key, (int32_t)(end - start), valCap);
        TAOS_CHECK_GOTO(TSDB_CODE_INVALID_PARA, &line, _end);
      }
      tstrncpy(val, start, end - start + 1);
    } else {
      TAOS_CHECK_GOTO(TSDB_CODE_INVALID_PARA, &line, _end);
    }
  } else {
    TAOS_CHECK_GOTO(TSDB_CODE_INVALID_PARA, &line, _end);
  }
_end:
  if (code != 0) {
    tError("failed to get value from http response since %s", tstrerror(code));
  }
  taosMemoryFree(buf);
  return code;
}
static int32_t taosGetAddrFromHttpResp(int64_t recvBufRid, char* telemAddr, int32_t addrCap) {
  int32_t code = 0;
  char*   pRecv = NULL;
  int32_t nRecv = 0;

  code = taosGetHttpRecvById(recvBufRid, &pRecv, &nRecv);
  if (code != 0) {
    tError("failed to get http recv buf since %s", tstrerror(code));
    return code;
  }

  code = taosTelemetryGetValueFromHttpResp(pRecv, "report_url", telemAddr, addrCap);
  taosMemoryFree(pRecv);
  return code;
}
int32_t taosSendTelemReport(STelemAddrMgmt* mgt, const char* uri, uint16_t port, char* pCont, int32_t contLen,
                            EHttpCompFlag flag) {
  int32_t code = 0;
  int32_t line = 0;
  int32_t sendMsg = 0;
  char*   addr = mgt->defaultAddr;
  if (mgt->cachedAddr[0] == 0) {
    if (mgt->recvBufRid == 0) {
      code = taosAllocHttpRecvHandle(&mgt->recvBufRid);
      TAOS_CHECK_GOTO(code, &line, _end);
      code = taosSendRecvHttpReportWithQID(mgt->defaultAddr, uri, port, pCont, contLen, flag, NULL, mgt->recvBufRid);
      TAOS_CHECK_GOTO(code, &line, _end);
    } else {
      code = taosGetAddrFromHttpResp(mgt->recvBufRid, mgt->cachedAddr, (int32_t)sizeof(mgt->cachedAddr));
      if (code != 0) {
        tError("failed to get cache addr from http response since %s", tstrerror(code));
        addr = mgt->defaultAddr;
      } else {
        addr = mgt->cachedAddr;
      }

      if (mgt->recvBufRid > 0) {
        taosFreeHttpRecvHandle(mgt->recvBufRid);
        mgt->recvBufRid = 0;
      }
      sendMsg = 1;
    }
  } else {
    addr = mgt->cachedAddr;
    sendMsg = 1;
  }
  if (sendMsg == 1) {
    code = taosSendHttpReport(addr, uri, port, pCont, contLen, flag);
  }
  tDebug("send telemetry port oldAddr:[%s], newAddr:[%s]", mgt->defaultAddr, mgt->cachedAddr);
  return code;

_end:
  if (code != 0) {
    tError("failed to send telemetry since %s, default addr:%s, cachedAddr:%s", tstrerror(code), mgt->defaultAddr,
           mgt->cachedAddr);
  }
  return code;
}
#else  // TD_ASTRA_RPC

#include "thttp.h"

int32_t taosTelemetryMgtInit(STelemAddrMgmt* mgt, char* defaultAddr) { return 0; }
void    taosTelemetryDestroy(STelemAddrMgmt* mgt) { return; }

// not safe for multi-thread, should be called in the same thread
int32_t taosSendTelemReport(STelemAddrMgmt* mgt, const char* uri, uint16_t port, char* pCont, int32_t contLen,
                            EHttpCompFlag flag) {
  return 0;
}

int32_t taosSendRecvHttpReportWithQID(const char* server, const char* uri, uint16_t port, char* pCont, int32_t contLen,
                                      EHttpCompFlag flag, const char* qid, int64_t recvBufId) {
  return 0;
}

int32_t taosSendHttpReportWithQID(const char* server, const char* uri, uint16_t port, char* pCont, int32_t contLen,
                                  EHttpCompFlag flag, const char* qid) {
  return 0;
}

int32_t taosSendAsyncHttpGet(const char* url, int64_t timeoutMs, bool allowInternalUrl, FAsyncHttpGetCb cb,
                             void* param) {
  (void)url;
  (void)timeoutMs;
  (void)allowInternalUrl;
  (void)cb;
  (void)param;
  return -1;
}
#endif
