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
#include "osTime.h"
#include "tchecksum.h"
#include "tglobal.h"
#include "tqueue.h"
#include "transLog.h"
#include "transSasl.h"

#ifdef LINUX
#include <sys/mman.h>
#include <unistd.h>
#endif

static void transDiscardUnusedPages(void* ptr, size_t size) {
#if defined(LINUX) && defined(MADV_DONTNEED)
  long pageSize = sysconf(_SC_PAGESIZE);
  if (ptr == NULL || pageSize <= 0 || size < (size_t)pageSize) return;
  size_t page = (size_t)pageSize;
  size_t leading = (page - (uintptr_t)ptr % page) % page;
  if (leading >= size) return;
  unsigned char* start = (unsigned char*)ptr + leading;
  size_t         length = ((size - leading) / page) * page;
  if (length > 0) {
    (void)madvise(start, length, MADV_DONTNEED);
  }
#else
  (void)ptr;
  (void)size;
#endif
}

#define BUFFER_SHRINK_THRESHOLD    (256 * 1024)
#define BUFFER_SHRINK_SMALL_STREAK 16

#ifndef TD_ASTRA_RPC
#define BUFFER_CAP 8 * 1024

/* Receive buffer pool helpers (implemented below; used by transFreeMsg above them). */
static void* transBufGet(int32_t need, int32_t* pCap);
static void  transBufPut(void* p, int32_t cap);
static bool  transBufLookup(void* p, int32_t* pCap);
static void  transBufRelease(void* p, int32_t cap);

static TdThreadOnce transModuleInit = PTHREAD_ONCE_INIT;

static int32_t refMgt;
static int32_t svrRefMgt;
static int32_t instMgt;
static int32_t transSyncMsgMgt;

static void transDestroySyncMsg(void* msg);
typedef struct {
  int64_t refId;
  STrans* pTrans;
  int32_t ref;
} STransEntry;

/*
 * pArray: array of STransEntry; typically contains fewer than 8 entries.
 * lock: The lock protects concurrent access (reads/writes) to this array.
 * Access pattern is heavily read-dominated; write operations are rare.
 */

typedef struct {
  SArray*        pArray;
  TdThreadRwlock lock;
} STransCache;

static STransCache transInstCache;

static void transCacheInit() {
  transInstCache.pArray = taosArrayInit(16, sizeof(STransEntry));
  if (transInstCache.pArray == NULL) {
    tError("failed to init trans cache since %s", tstrerror(terrno));
    return;
  }

  (void)taosThreadRwlockInit(&transInstCache.lock, NULL);
}

int32_t transCachePut(int64_t refId, STrans* pTrans) {
  int32_t code = 0;
  (void)taosThreadRwlockWrlock(&transInstCache.lock);

  STransEntry entry = {.refId = refId, .pTrans = pTrans, .ref = 0};
  if (NULL == taosArrayPush(transInstCache.pArray, &entry)) {
    code = terrno;
  }
  (void)taosThreadRwlockUnlock(&transInstCache.lock);
  return code;
}

int32_t transCacheAcquireById(int64_t refId, STrans** pTrans) {
  int32_t code = TSDB_CODE_RPC_MODULE_QUIT;

  (void)taosThreadRwlockRdlock(&transInstCache.lock);

  for (int32_t i = 0; i < taosArrayGetSize(transInstCache.pArray); ++i) {
    STransEntry* p = taosArrayGet(transInstCache.pArray, i);
    if (p->refId == refId) {
      *pTrans = p->pTrans;
      (void)atomic_fetch_add_32(&p->ref, 1);
      tDebug("trans %p acquire by refId:%" PRId64 ", ref count:%d", p->pTrans, refId, atomic_load_32(&p->ref));
      code = 0;
      break;
    }
  }

  (void)taosThreadRwlockUnlock(&transInstCache.lock);
  if (code != 0) {
    tError("failed to acquire from trans cache by refId:%" PRId64 " since %s", refId, tstrerror(code));
  }
  return code;
}

void transCacheReleaseByRefId(int64_t refId) {
  int32_t code = TSDB_CODE_RPC_MODULE_QUIT;

  (void)taosThreadRwlockRdlock(&transInstCache.lock);

  for (int32_t i = 0; i < taosArrayGetSize(transInstCache.pArray); i++) {
    STransEntry* p = taosArrayGet(transInstCache.pArray, i);
    if (p->refId == refId) {
      (void)atomic_sub_fetch_32(&p->ref, 1);
      tDebug("trans %p release by refId:%" PRId64 ", ref count:%d", p->pTrans, refId, atomic_load_32(&p->ref));
      code = 0;
      break;
    }
  }

  (void)taosThreadRwlockUnlock(&transInstCache.lock);
  if (code != 0) {
    tInfo("failed to remove from trans cache by refId:%" PRId64 " since %s", refId, tstrerror(code));
  }
}

void transCacheRemoveByRefId(int64_t refId) {
  int32_t code = TSDB_CODE_RPC_MODULE_QUIT;

  (void)taosThreadRwlockWrlock(&transInstCache.lock);

  for (int32_t i = 0; i < taosArrayGetSize(transInstCache.pArray); i++) {
    STransEntry* p = taosArrayGet(transInstCache.pArray, i);
    if (p->refId == refId) {
      taosArrayRemove(transInstCache.pArray, i);
      code = 0;
      break;
    }
  }
  (void)taosThreadRwlockUnlock(&transInstCache.lock);

  if (code != 0) {
    tError("failed to remove from trans cache by refId:%" PRId64 " since %s", refId, tstrerror(code));
  }
}

void transCacheDestroy() {
  taosArrayDestroyP(transInstCache.pArray, NULL);
  (void)taosThreadRwlockDestroy(&transInstCache.lock);
}

int32_t transCompressMsg(char* msg, int32_t len) {
  int32_t        ret = 0;
  int            compHdr = sizeof(STransCompMsg);
  STransMsgHead* pHead = transHeadFromCont(msg);

  int64_t start = taosGetTimestampMs();
  char*   buf = taosMemoryMalloc(len + compHdr + 8);  // 8 extra bytes
  if (buf == NULL) {
    tWarn("failed to allocate memory for rpc msg compression, contLen:%d", len);
    ret = len;
    return ret;
  }

  int32_t clen = LZ4_compress_default(msg, buf, len, len + compHdr);
  /*
   * only the compressed size is less than the value of contLen - overhead, the compression is applied
   * The first four bytes is set to 0, the second four bytes are utilized to keep the original length of message
   */
  if (clen > 0 && clen < len - compHdr) {
    STransCompMsg* pComp = (STransCompMsg*)msg;
    pComp->reserved = 0;
    pComp->contLen = htonl(len);
    memcpy(msg + compHdr, buf, clen);

    tDebug("compress rpc msg, before:%d, after:%d", len, clen);
    ret = clen + compHdr;
    pHead->comp = 1;
  } else {
    ret = len;
    pHead->comp = 0;
  }
  taosMemoryFree(buf);

  int64_t elapse = taosGetTimestampMs() - start;
  if (elapse >= 100) {
    tWarn("compress msg cost %dms", (int)(elapse));
  }
  return ret;
}

static int32_t transValidateCompMsg(STransMsgHead* pHead, int32_t msgLen, int32_t* compressedLen) {
  if (pHead->comp != 1) {
    tError("unsupported compressed rpc msg, comp:%d", pHead->comp);
    return TSDB_CODE_INVALID_MSG;
  }

  // Validate the buffer length before reading any field beyond the fixed header.
  int32_t minLen = (int32_t)(sizeof(STransMsgHead) + sizeof(STransCompMsg));
  if (msgLen < minLen) {
    tError("invalid compressed rpc msg, msgLen:%d, minLen:%d", msgLen, minLen);
    return TSDB_CODE_INVALID_MSG;
  }

  // TD-SEC-2026-045: the declared msgLen in the packet header must match the actual buffer length,
  // otherwise the decompression input boundary would be derived from an attacker-controlled value.
  // Every caller passes the exact length of one framed packet, so both directions of a mismatch
  // indicate a malformed or truncated frame and are rejected.
  int32_t declaredLen = (int32_t)ntohl(pHead->msgLen);
  if (declaredLen != msgLen) {
    tError("invalid compressed rpc msg, declared msgLen:%d, actual len:%d", declaredLen, msgLen);
    return TSDB_CODE_INVALID_MSG;
  }

  *compressedLen = msgLen - (int32_t)sizeof(STransMsgHead) - (int32_t)sizeof(STransCompMsg);
  if (*compressedLen <= 0) {
    tError("invalid compressed rpc msg, compressedLen:%d", *compressedLen);
    return TSDB_CODE_INVALID_MSG;
  }

  return TSDB_CODE_SUCCESS;
}

static int32_t transValidateOriLen(int32_t oriLen) {
  if (oriLen <= 0 || oriLen >= TRANS_MSG_LIMIT) {
    tError("invalid compressed rpc msg, originLen:%d, limit:%d", oriLen, (int32_t)TRANS_MSG_LIMIT);
    return TSDB_CODE_INVALID_MSG;
  }

  return TSDB_CODE_SUCCESS;
}

int32_t transDecompressMsg(char** msg, int32_t* len) {
  STransMsgHead* pHead = (STransMsgHead*)(*msg);
  if (pHead->comp == 0) return 0;

  int32_t tlen = *len;
  int32_t compressedLen = 0;
  int32_t code = transValidateCompMsg(pHead, tlen, &compressedLen);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }

  int64_t start = taosGetTimestampMs();

  char* pCont = transContFromHead(pHead);

  STransCompMsg* pComp = (STransCompMsg*)pCont;
  int32_t        oriLen = ntohl(pComp->contLen);
  code = transValidateOriLen(oriLen);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }

  char*   buf = taosMemoryCalloc(1, oriLen + sizeof(STransMsgHead));
  if (buf == NULL) {
    return terrno;
  }

  STransMsgHead* pNewHead = (STransMsgHead*)buf;
  int32_t        decompLen = LZ4_decompress_safe(pCont + sizeof(STransCompMsg), (char*)pNewHead->content,
                                                 compressedLen, oriLen);

  if (decompLen != oriLen) {
    taosMemoryFree(buf);
    return TSDB_CODE_INVALID_MSG;
  }
  memcpy((char*)pNewHead, (char*)pHead, sizeof(STransMsgHead));

  *len = oriLen + sizeof(STransMsgHead);
  pNewHead->msgLen = htonl(oriLen + sizeof(STransMsgHead));

  transFreeMsgHead(pHead);
  *msg = buf;

  int64_t elapse = taosGetTimestampMs() - start;
  if (elapse >= 100) {
    tWarn("dcompress msg cost %dms", (int)(elapse));
  }
  return 0;
}
int32_t transDecompressMsgExt(char const* msg, int32_t len, char** out, int32_t* outLen) {
  STransMsgHead* pHead = (STransMsgHead*)msg;

  int32_t compressedLen = 0;
  int32_t code = transValidateCompMsg(pHead, len, &compressedLen);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }

  char*          pCont = transContFromHead(pHead);

  STransCompMsg* pComp = (STransCompMsg*)pCont;
  int32_t        oriLen = ntohl(pComp->contLen);
  code = transValidateOriLen(oriLen);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }

  char*   buf = taosMemoryCalloc(1, oriLen + sizeof(STransMsgHead));
  if (buf == NULL) {
    return terrno;
  }
  int64_t start = taosGetTimestampMs();

  STransMsgHead* pNewHead = (STransMsgHead*)buf;
  int32_t        decompLen = LZ4_decompress_safe(pCont + sizeof(STransCompMsg), (char*)pNewHead->content,
                                                 compressedLen, oriLen);
  if (decompLen != oriLen) {
    tError("msgLen:%d, originLen:%d, decompLen:%d", len, oriLen, decompLen);
    taosMemoryFree(buf);
    return TSDB_CODE_INVALID_MSG;
  }
  memcpy((char*)pNewHead, (char*)pHead, sizeof(STransMsgHead));

  *out = buf;
  *outLen = oriLen + sizeof(STransMsgHead);
  pNewHead->msgLen = *outLen;
  pNewHead->comp = 0;

  int64_t elapse = taosGetTimestampMs() - start;
  if (elapse >= 100) {
    tWarn("dcompress msg cost %dms", (int)(elapse));
  }
  return 0;
}

void transFreeMsg(void* msg) {
  if (msg == NULL) {
    return;
  }
  void* base = (char*)msg - sizeof(STransMsgHead);
  int32_t cap = 0;
  tTrace("cont:%p, rpc free", (char*)msg - TRANS_MSG_OVERHEAD);
  if (transBufLookup(base, &cap)) {
    transBufPut(base, cap);
    return;
  }
  taosMemoryFree(base);
}
void transSockInfo2Str(struct sockaddr* sockname, char* dst, int32_t cap) {
  char     buf[IP_RESERVE_CAP] = {0};
  uint16_t port = 0;
  int      r = 0;
  if (sockname->sa_family == AF_INET) {
    struct sockaddr_in* addr = (struct sockaddr_in*)sockname;

    r = uv_ip4_name(addr, (char*)buf, sizeof(buf));
    if (r != 0) {
      uError("failed to get ip from sockaddr, err:%s", uv_strerror(r));
    }

    port = ntohs(addr->sin_port);
  } else if (sockname->sa_family == AF_INET6) {
    struct sockaddr_in6* addr = (struct sockaddr_in6*)sockname;

    r = uv_ip6_name(addr, buf, sizeof(buf));
    if (r != 0) {
      uError("failed to get ip from sockaddr6, err:%s", uv_strerror(r));
    }

    port = ntohs(addr->sin6_port);
  }
  snprintf(dst, cap, "%s:%d", buf, port);
}

/* ------------------------------------------------------------------------------------------------
 * Receive message buffer pool.
 *
 * A received message is handed to its consumer straight out of the connection read buffer, so the
 * bytes cross the kernel boundary once and are never copied again. The connection takes a new
 * buffer from this pool for its next message, and the consumer's free (transFreeMsg) returns the
 * message buffer here instead of releasing it. No per-message allocation, no zeroing, one copy.
 * ------------------------------------------------------------------------------------------------ */
#define TRANS_BUF_POOL_MAX 96
#define TRANS_BUF_REG_MAX  512
typedef struct {
  void*   p;
  int32_t cap;
} STransBufSlot;

static STransBufSlot g_transFreeBufs[TRANS_BUF_POOL_MAX];
static int32_t       g_transFreeBufCnt = 0;
static STransBufSlot g_transRegBufs[TRANS_BUF_REG_MAX];
static int32_t       g_transRegCnt = 0;
static TdThreadMutex g_transBufMutex;
static TdThreadOnce  g_transBufOnce = PTHREAD_ONCE_INIT;

static void transBufPoolInit(void) { (void)taosThreadMutexInit(&g_transBufMutex, NULL); }

static void transBufRegister(void* p, int32_t cap) {
  (void)taosThreadOnce(&g_transBufOnce, transBufPoolInit);
  (void)taosThreadMutexLock(&g_transBufMutex);
  for (int32_t i = 0; i < g_transRegCnt; ++i) {
    if (g_transRegBufs[i].p == p) {
      g_transRegBufs[i].cap = cap;
      (void)taosThreadMutexUnlock(&g_transBufMutex);
      return;
    }
  }
  if (g_transRegCnt < TRANS_BUF_REG_MAX) {
    g_transRegBufs[g_transRegCnt].p = p;
    g_transRegBufs[g_transRegCnt].cap = cap;
    ++g_transRegCnt;
  }
  (void)taosThreadMutexUnlock(&g_transBufMutex);
}

/* Drop the registry entry of a pool buffer that is about to be freed for real. A stale entry
 * would make a later allocation reusing this address look like a pool buffer. */
static void transBufUnregister(void* p) {
  (void)taosThreadOnce(&g_transBufOnce, transBufPoolInit);
  (void)taosThreadMutexLock(&g_transBufMutex);
  for (int32_t i = 0; i < g_transRegCnt;) {
    if (g_transRegBufs[i].p == p) {
      g_transRegBufs[i] = g_transRegBufs[--g_transRegCnt];
    } else {
      ++i;
    }
  }
  (void)taosThreadMutexUnlock(&g_transBufMutex);
}

static bool transBufLookup(void* p, int32_t* pCap) {
  bool found = false;
  (void)taosThreadOnce(&g_transBufOnce, transBufPoolInit);
  (void)taosThreadMutexLock(&g_transBufMutex);
  for (int32_t i = 0; i < g_transRegCnt; ++i) {
    if (g_transRegBufs[i].p == p) {
      if (pCap != NULL) *pCap = g_transRegBufs[i].cap;
      found = true;
      break;
    }
  }
  (void)taosThreadMutexUnlock(&g_transBufMutex);
  return found;
}

static void* transBufGet(int32_t need, int32_t* pCap) {
  (void)taosThreadOnce(&g_transBufOnce, transBufPoolInit);
  (void)taosThreadMutexLock(&g_transBufMutex);
  for (int32_t i = 0; i < g_transFreeBufCnt; ++i) {
    if (g_transFreeBufs[i].cap >= need) {
      void*   p = g_transFreeBufs[i].p;
      int32_t c = g_transFreeBufs[i].cap;
      g_transFreeBufs[i] = g_transFreeBufs[--g_transFreeBufCnt];
      (void)taosThreadMutexUnlock(&g_transBufMutex);
      *pCap = c;
      return p;
    }
  }
  (void)taosThreadMutexUnlock(&g_transBufMutex);

  void* p = taosMemoryMalloc(need);
  if (p == NULL) {
    terrno = TSDB_CODE_OUT_OF_MEMORY;
    return NULL;
  }
  *pCap = need;
  transBufRegister(p, need);
  return p;
}

static void transBufPut(void* p, int32_t cap) {
  if (p == NULL) return;
  (void)taosThreadOnce(&g_transBufOnce, transBufPoolInit);
  (void)taosThreadMutexLock(&g_transBufMutex);
  if (g_transFreeBufCnt < TRANS_BUF_POOL_MAX) {
    g_transFreeBufs[g_transFreeBufCnt].p = p;
    g_transFreeBufs[g_transFreeBufCnt].cap = cap;
    ++g_transFreeBufCnt;
    (void)taosThreadMutexUnlock(&g_transBufMutex);
    return;
  }
  (void)taosThreadMutexUnlock(&g_transBufMutex);
  transBufUnregister(p);
  taosMemoryFree(p);
}

/* Return a buffer to the pool if it came from there; otherwise release it normally. */
static void transBufRelease(void* p, int32_t cap) {
  int32_t regCap = 0;
  if (transBufLookup(p, &regCap)) {
    transBufPut(p, regCap > 0 ? regCap : cap);
  } else {
    taosMemoryFree(p);
  }
}

/* Resize a connection read buffer. A buffer that came from the pool must not go through realloc:
 * the pool keys ownership by address, so a moved block would leave the old address registered and
 * the new one unknown, and a later allocation reusing the old address would be mistaken for a pool
 * buffer. Move the bytes into another pool buffer instead. */
static int32_t transBufGrow(SConnBuffer* p, int32_t newCap) {
  int32_t regCap = 0;
  if (p->buf != NULL && transBufLookup(p->buf, &regCap)) {
    int32_t cap = 0;
    void*   nb = transBufGet(newCap, &cap);
    if (nb == NULL) {
      return terrno;
    }
    if (p->len > 0) {
      memcpy(nb, p->buf, p->len);
    }
    transBufPut(p->buf, regCap);
    p->buf = nb;
    p->cap = cap;
    return 0;
  }

  char* newBuf = taosMemoryRealloc(p->buf, newCap);
  if (newBuf == NULL) {
    return terrno;
  }
  p->buf = newBuf;
  p->cap = newCap;
  return 0;
}

/* Shrink a connection read buffer back to the base capacity. A pooled buffer goes back to the
 * pool with its own capacity; a private buffer is released and its unused pages discarded first. */
static int32_t transShrinkBuffer(SConnBuffer* p) {
  int32_t regCap = 0;
  bool    pooled = p->buf != NULL && transBufLookup(p->buf, &regCap);
  char*   newBuf = taosMemoryMalloc(BUFFER_CAP);
  if (newBuf == NULL) {
    return terrno;
  }
  if (pooled) {
    transBufPut(p->buf, regCap > 0 ? regCap : p->cap);
  } else {
    transDiscardUnusedPages(p->buf, (size_t)p->cap);
    taosMemoryFree(p->buf);
  }
  p->buf = newBuf;
  p->cap = BUFFER_CAP;
  p->smallMsgStreak = 0;
  return 0;
}

/* Release a message head returned by transDumpFromBuffer[Ex]. The receive fast path hands the
 * connection's read buffer to the consumer, so such a block belongs to the pool and must return
 * there; only a private allocation is freed directly. */
void transFreeMsgHead(void* pHead) {
  if (pHead == NULL) {
    return;
  }
  int32_t cap = 0;
  if (transBufLookup(pHead, &cap)) {
    transBufPut(pHead, cap);
    return;
  }
  taosMemoryFree(pHead);
}

int32_t transInitBuffer(SConnBuffer* buf) {
  buf->buf = taosMemoryCalloc(1, BUFFER_CAP);
  if (buf->buf == NULL) {
    return terrno;
  }

  buf->cap = BUFFER_CAP;
  buf->left = -1;
  buf->len = 0;
  buf->total = 0;
  buf->invalid = 0;
  buf->smallMsgStreak = 0;
  return 0;
}
void transDestroyBuffer(SConnBuffer* p) {
  if (p->buf != NULL) {
    transBufRelease(p->buf, p->cap);
  }
  p->buf = NULL;
  p->cap = 0;
}

int32_t transClearBuffer(SConnBuffer* buf) {
  SConnBuffer* p = buf;
  if (p->cap > BUFFER_CAP) {
    if (transShrinkBuffer(p) != 0) {
      return terrno;
    }
  }
  p->left = -1;
  p->len = 0;
  p->total = 0;
  p->invalid = 0;
  p->smallMsgStreak = 0;
  return 0;
}

int32_t transDumpFromBufferEx(SConnBuffer* connBuf, char** buf, int8_t resetBuf, int32_t* len, bool* deferCrc) {
  static const int HEADSIZE = sizeof(STransMsgHead);
  int32_t          code = 0;
  SConnBuffer*     p = connBuf;
  if (p->left != 0 || p->total <= 0) {
    return TSDB_CODE_INVALID_MSG;
  }
  int total = p->total;
  if (total >= HEADSIZE && !p->invalid) {
    bool    cdp = (getenv("TSDB_FETCH_LAT") != NULL && total > 1000000);
    int64_t t0 = cdp ? taosGetTimestampUs() : 0;
    int64_t t1 = 0, t2 = 0;

    if (p->len == total) {
      /* The whole read buffer is exactly this message: hand it over and take a pooled buffer for
       * the next one. One copy (kernel -> read buffer), no allocation, no zeroing. */
      void*   fresh = transBufGet(BUFFER_CAP, &p->cap);
      if (fresh != NULL) {
        *buf = p->buf;
        p->buf = fresh;
        p->len = 0;
        p->total = 0;
        p->left = -1;
        p->invalid = 0;
        t1 = cdp ? taosGetTimestampUs() : 0;
        t2 = t1;
      } else {
        *buf = taosMemoryCalloc(1, total);
        if (*buf == NULL) return terrno;
        memcpy(*buf, p->buf, total);
        if ((code = transResetBuffer(connBuf, resetBuf)) < 0) return code;
        t1 = cdp ? taosGetTimestampUs() : 0;
        t2 = t1;
      }
    } else {
      *buf = taosMemoryCalloc(1, total);
      if (*buf == NULL) {
        return terrno;
      }
      memcpy(*buf, p->buf, total);
      if ((code = transResetBuffer(connBuf, resetBuf)) < 0) {
        return code;
      }
      t1 = cdp ? taosGetTimestampUs() : 0;
      t2 = t1;
    }

    if (connBuf->total == 0) {
      if (deferCrc != NULL && tsRpcCrcEnable && !transCrcDisabledByEnv()) {
        *deferCrc = true;
      } else {
      code = transDoCrcCheck(*buf, total);
      if (code != 0) {
        tError("failed to check crc for msg in buffer, total:%d since %s", total, tstrerror(code));
        transBufRelease(*buf, 0);
        *buf = NULL;
        return code;
      }
      }
    }
    if (cdp) {
      int64_t t3 = taosGetTimestampUs();
      fprintf(stderr, "CDP ts=%" PRId64 " tid=%" PRId64 " total=%d getUs=%" PRId64 " copyUs=%" PRId64
                      " crcUs=%" PRId64 "\n",
              t3, (int64_t)taosGetSelfPthreadId(), total, t1 - t0, t2 - t1, t3 - t2);
    }
    *len = total;
  } else {
    *len = -1;
    code = TSDB_CODE_INVALID_MSG;
  }
  return code;
}

int32_t transDumpFromBuffer(SConnBuffer* connBuf, char** buf, int8_t resetBuf, int32_t* len) {
  return transDumpFromBufferEx(connBuf, buf, resetBuf, len, NULL);
}

int32_t transResetBuffer(SConnBuffer* connBuf, int8_t resetBuf) {
  SConnBuffer* p = connBuf;
  int          msgLen = p->total;
  if (msgLen > BUFFER_SHRINK_THRESHOLD) {
    p->smallMsgStreak = 0;
  } else if (p->cap > BUFFER_SHRINK_THRESHOLD && p->smallMsgStreak < BUFFER_SHRINK_SMALL_STREAK) {
    p->smallMsgStreak++;
  }
  if (p->total < p->len) {
    int left = p->len - p->total;
    memmove(p->buf, p->buf + p->total, left);
    p->left = -1;
    p->total = 0;
    p->len = left;
  } else if (p->total == p->len) {
    p->left = -1;
    p->total = 0;
    p->len = 0;
    if (p->cap > BUFFER_CAP) {
      if (resetBuf || (p->cap > BUFFER_SHRINK_THRESHOLD && p->smallMsgStreak >= BUFFER_SHRINK_SMALL_STREAK)) {
        if (transShrinkBuffer(p) != 0 && resetBuf) {
          return terrno;
        }
      }
    }
  } else {
    tError("failed to reset buffer, total:%d, len:%d since %s", p->total, p->len, tstrerror(TSDB_CODE_INVALID_MSG));
    return TSDB_CODE_INVALID_MSG;
  }
  return 0;
}
int32_t transAllocBuffer(SConnBuffer* connBuf, uv_buf_t* uvBuf) {
  /*
   * formate of data buffer:
   * |<--------------------------data from socket------------------------------->|
   * |<------STransMsgHead------->|<-------------------userdata--------------->|<-----auth data----->|<----user
   * info--->|
   */
  SConnBuffer* p = connBuf;
  uvBuf->base = p->buf + p->len;
  if (p->left == -1) {
    uvBuf->len = p->cap - p->len;
  } else {
    /* The buffer must be grown only when it cannot hold the rest of the message. Equality is
     * enough room, not a reason to grow: with '<' here every partial read of a multi-MB message
     * reallocated a full-message buffer and copied the whole prefix into it, an O(n^2) copy that
     * dominated the receive path. */
    if (p->left <= p->cap - p->len) {
      uvBuf->len = p->left;
    } else {
      int32_t need = p->left + p->len;
      int32_t newCap = 0;
      char*   nb = transBufGet(need, &newCap);
      if (nb == NULL) {
        uvBuf->base = NULL;
        uvBuf->len = 0;
        return terrno;
      }
      if (p->len > 0) {
        memcpy(nb, p->buf, p->len);
      }
      if (p->buf != NULL) {
        transBufRelease(p->buf, p->cap);
      }
      p->buf = nb;
      p->cap = newCap;
      uvBuf->base = p->buf + p->len;
      uvBuf->len = p->left;
    }
  }
  return 0;
}
// check whether already read complete
bool transReadComplete(SConnBuffer* connBuf) {
  SConnBuffer* p = connBuf;
  if (p->len >= sizeof(STransMsgHead)) {
    if (p->left == -1) {
      STransMsgHead head;
      memcpy((char*)&head, connBuf->buf, sizeof(head));
      int32_t msgLen = (int32_t)ntohl(head.msgLen);
      p->total = msgLen;
      p->invalid = (head.version != TRANS_VER || !transFrameLenValid(msgLen));
      if (p->invalid) {
        tError("recv invalid msg, version:%d, expect:%d, msg len %d, limit:%d", head.version, TRANS_VER, msgLen, (int)(TRANS_MSG_LIMIT));
      }
    }
    if (p->total >= p->len) {
      p->left = p->total - p->len;
    } else {
      p->left = 0;
    }
  }
  return (p->left == 0 || p->invalid) ? true : false;
}

int32_t transConnBufferAppend(SConnBuffer* connBuf, char* buf, int32_t len) {
  int32_t      code = 0;
  SConnBuffer* p = connBuf;
  if (p->len + len > p->cap) {
    int32_t newCap = p->len + len;
    if (transBufGrow(p, newCap) != 0) {
      return terrno;
    }
  }

  memcpy(p->buf + p->len, buf, len);
  p->len += len;
  return code;
}

int32_t transSetConnOption(uv_tcp_t* stream, int keepalive) {
  int32_t ret = 0;
#if defined(WINDOWS) || defined(DARWIN)
  uv_os_fd_t fd;
  int uvRet = uv_fileno((uv_handle_t*)stream, &fd);
  if (uvRet == 0) {
    int32_t r = taosSetTcpKeepalive((int)(uintptr_t)fd, keepalive);
    if (r != 0) {
      tWarn("taosSetTcpKeepalive failed, fd:%d, code:0x%x", (int)(uintptr_t)fd, r);
    }
    r = taosSetSockOpt2((int)(uintptr_t)fd);
    if (r != 0) {
      tWarn("taosSetSockOpt2 failed, fd:%d, code:0x%x", (int)(uintptr_t)fd, r);
    }
  } else {
    tWarn("uv_fileno failed in transSetConnOption, ret:%d, %s", uvRet, uv_err_name(uvRet));
  }
#else
  ret = uv_tcp_keepalive(stream, 1, keepalive);
#endif
  ret = uv_tcp_nodelay(stream, 1);
#if !defined(WINDOWS) && !defined(DARWIN)
  const char* sb = getenv("TSDB_SOCK_BUF");
  if (sb != NULL) {
    int sz = atoi(sb);
    uv_os_fd_t fd;
    if (sz > 0 && uv_fileno((uv_handle_t*)stream, &fd) == 0) {
      (void)setsockopt((int)(uintptr_t)fd, SOL_SOCKET, SO_RCVBUF, &sz, sizeof(sz));
      (void)setsockopt((int)(uintptr_t)fd, SOL_SOCKET, SO_SNDBUF, &sz, sizeof(sz));
    }
  }
#endif
  return ret;
}

#ifdef BUILD_TEST_SEAM
static int32_t sAsyncPoolFaultSlot = -1;
static int32_t sAsyncPoolFaultKind = TRANS_ASYNC_POOL_FAULT_NONE;

void transAsyncPoolSetFaultForTest(int32_t failSlot, ETransAsyncPoolFault fault) {
  sAsyncPoolFaultSlot = failSlot;
  sAsyncPoolFaultKind = (int32_t)fault;
}

static bool transAsyncPoolTakeFault(int32_t slot, ETransAsyncPoolFault fault) {
  if (sAsyncPoolFaultKind != TRANS_ASYNC_POOL_FAULT_NONE && sAsyncPoolFaultKind == (int32_t)fault &&
      sAsyncPoolFaultSlot == slot) {
    sAsyncPoolFaultSlot = -1;
    sAsyncPoolFaultKind = TRANS_ASYNC_POOL_FAULT_NONE;
    return true;
  }
  return false;
}
#else
#define transAsyncPoolTakeFault(slot, fault) false
#endif

int32_t transAsyncPoolCreate(uv_loop_t* loop, int sz, void* arg, AsyncCB cb, SAsyncPool** pPool) {
  if (pPool == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  *pPool = NULL;
  if (loop == NULL || sz <= 0) {
    return TSDB_CODE_INVALID_PARA;
  }

  SAsyncPool* pool = taosMemoryCalloc(1, sizeof(SAsyncPool));
  if (pool == NULL) {
    return terrno;
  }
  int32_t code = 0;

  pool->loop = loop;
  pool->nAsync = sz;
  pool->asyncs = taosMemoryCalloc((size_t)pool->nAsync, sizeof(uv_async_t));
  if (pool->asyncs == NULL) {
    code = terrno;
    taosMemoryFree(pool);
    return code;
  }

  int i = 0, err = 0;
  for (i = 0; i < pool->nAsync; i++) {
    uv_async_t* async = &(pool->asyncs[i]);

    if (transAsyncPoolTakeFault(i, TRANS_ASYNC_POOL_FAULT_ITEM_ALLOC)) {
      code = TSDB_CODE_OUT_OF_MEMORY;
      break;
    }
    SAsyncItem* item = taosMemoryCalloc(1, sizeof(SAsyncItem));
    if (item == NULL) {
      code = (terrno != 0) ? terrno : TSDB_CODE_OUT_OF_MEMORY;
      break;
    }
    item->pThrd = arg;
    QUEUE_INIT(&item->qmsg);
    if (transAsyncPoolTakeFault(i, TRANS_ASYNC_POOL_FAULT_MUTEX_INIT)) {
      code = TSDB_CODE_THIRDPARTY_ERROR;
      taosMemoryFree(item);
      break;
    }
    code = taosThreadMutexInit(&item->mtx, NULL);
    if (code) {
      taosMemoryFree(item);
      break;
    }

    async->data = NULL;
    if (transAsyncPoolTakeFault(i, TRANS_ASYNC_POOL_FAULT_UV_ASYNC_INIT)) {
      tError("failed to init async since %s", "injected fault");
      TAOS_UNUSED(taosThreadMutexDestroy(&item->mtx));
      taosMemoryFree(item);
      code = TSDB_CODE_THIRDPARTY_ERROR;
      break;
    }
    err = uv_async_init(loop, async, cb);
    if (err != 0) {
      tError("failed to init async since %s", uv_err_name(err));
      TAOS_UNUSED(taosThreadMutexDestroy(&item->mtx));
      taosMemoryFree(item);
      code = TSDB_CODE_THIRDPARTY_ERROR;
      break;
    }
    // async->data marks the slot as owned by the loop; set only after uv_async_init succeeds.
    async->data = item;
  }

  if (i != pool->nAsync) {
    transAsyncPoolDestroy(pool);
    if (code == 0) {
      code = TSDB_CODE_OUT_OF_MEMORY;
    }
    return code;
  }

  *pPool = pool;
  return 0;
}

void transAsyncPoolDestroy(SAsyncPool* pool) {
  if (pool == NULL) return;

  if (pool->asyncs != NULL && pool->loop != NULL) {
    bool closedAny = false;
    for (int i = 0; i < pool->nAsync; i++) {
      uv_async_t* async = &(pool->asyncs[i]);
      if (async->data == NULL) continue;  // slot never registered with the loop

      if (!uv_is_closing((uv_handle_t*)async)) {
        uv_close((uv_handle_t*)async, NULL);
        closedAny = true;
      }
    }
    // Even with a NULL close callback libuv keeps closing handles retained by the
    // loop until a loop iteration drains them; free asyncs only after that drain.
    // Callers destroy the pool while the loop is still open (before uv_loop_close),
    // so a single non-blocking pass suffices. Do not read loop private fields here:
    // they are platform-specific (e.g. libuv's unix.h vs win.h struct layouts).
    if (closedAny) {
      uv_run(pool->loop, UV_RUN_NOWAIT);
    }
  }

  if (pool->asyncs != NULL) {
    for (int i = 0; i < pool->nAsync; i++) {
      uv_async_t* async = &(pool->asyncs[i]);
      SAsyncItem* item = async->data;
      if (item == NULL) continue;

      TAOS_UNUSED(taosThreadMutexDestroy(&item->mtx));
      taosMemoryFree(item);
    }
    taosMemoryFree(pool->asyncs);
  }
  taosMemoryFree(pool);
}
bool transAsyncPoolIsEmpty(SAsyncPool* pool) {
  if (pool == NULL) return true;
  for (int i = 0; i < pool->nAsync; i++) {
    uv_async_t* async = &(pool->asyncs[i]);
    SAsyncItem* item = async->data;
    if (item == NULL) continue;
    if (!QUEUE_IS_EMPTY(&item->qmsg)) return false;
  }
  return true;
}
// Send the async message to the specified slot.
int transAsyncSendToIdx(SAsyncPool* pool, int32_t idx, queue* q) {
  if (pool == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  if (atomic_load_8(&pool->stop) == 1) {
    return TSDB_CODE_RPC_ASYNC_MODULE_QUIT;
  }

  if (idx < 0 || idx >= pool->nAsync) {
    tError("invalid async index:%d, nAsync:%d", idx, pool->nAsync);
    return TSDB_CODE_INVALID_PARA;
  }

  uv_async_t* async = &(pool->asyncs[idx]);
  SAsyncItem* item = async->data;

  if (taosThreadMutexLock(&item->mtx) != 0) {
    tError("failed to lock mutex since %s", tstrerror(terrno));
    return terrno;
  }

  // The callback takes this mutex to drain the queue. Hand off ownership only if it can be woken.
  int ret = uv_async_send(async);
  if (ret == 0) QUEUE_PUSH(&item->qmsg, q);
  TAOS_UNUSED(taosThreadMutexUnlock(&item->mtx));
  if (ret != 0) {
    tError("failed to send async since %s", uv_err_name(ret));
    return TSDB_CODE_THIRDPARTY_ERROR;
  }
  return 0;
}

// Round-robin send; outputs the slot used so callers can keep related messages in the same slot.
int transAsyncSendWithIdx(SAsyncPool* pool, queue* q, int32_t* pIdx) {
  if (pool == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  if (atomic_load_8(&pool->stop) == 1) {
    return TSDB_CODE_RPC_ASYNC_MODULE_QUIT;
  }

  int idx = pool->index % pool->nAsync;

  // no need mutex here
  if (pool->index++ > pool->nAsync * 2000) {
    pool->index = 0;
  }

  if (pIdx != NULL) {
    *pIdx = idx;
  }

  return transAsyncSendToIdx(pool, idx, q);
}

int transAsyncSend(SAsyncPool* pool, queue* q) { return transAsyncSendWithIdx(pool, q, NULL); }

// Keyed send: the key (a connection refId) always maps to the same slot, so everything that must
// reach the wire in order shares one FIFO. Outputs the slot used for the same affinity bookkeeping.
int transAsyncSendByKey(SAsyncPool* pool, queue* q, uint64_t key, int32_t* pIdx) {
  if (atomic_load_8(&pool->stop) == 1) {
    return TSDB_CODE_RPC_ASYNC_MODULE_QUIT;
  }

  if (pool->nAsync <= 0) {
    tError("invalid async pool size:%d", pool->nAsync);
    return TSDB_CODE_INVALID_PARA;
  }

  int32_t idx = (int32_t)(key % (uint64_t)pool->nAsync);
  if (pIdx != NULL) {
    *pIdx = idx;
  }

  return transAsyncSendToIdx(pool, idx, q);
}

void transCtxInit(STransCtx* ctx) {
  // init transCtx
  ctx->args = taosHashInit(2, taosGetDefaultHashFunction(TSDB_DATA_TYPE_INT), false, HASH_NO_LOCK);
  ctx->brokenVal.val = NULL;
  ctx->freeFunc = NULL;
}
void transCtxCleanup(STransCtx* ctx) {
  if (ctx == NULL || ctx->args == NULL) {
    return;
  }

  STransCtxVal* iter = taosHashIterate(ctx->args, NULL);
  while (iter) {
    int32_t* type = taosHashGetKey(iter, NULL);
    tDebug("free msg type %s dump func", TMSG_INFO(*type));
    ctx->freeFunc(iter->val);
    iter = taosHashIterate(ctx->args, iter);
  }
  if (ctx->freeFunc) ctx->freeFunc(ctx->brokenVal.val);
  taosHashCleanup(ctx->args);
  ctx->args = NULL;
}

void transCtxMerge(STransCtx* dst, STransCtx* src) {
  if (src->args == NULL || src->freeFunc == NULL) {
    return;
  }
  SRpcBrokenlinkVal tval = {0};
  void (*freeFunc)(const void* arg) = NULL;

  if (dst->args == NULL) {
    dst->args = src->args;
    dst->brokenVal = src->brokenVal;
    dst->freeFunc = src->freeFunc;
    src->args = NULL;
    return;
  } else {
    tval = dst->brokenVal;
    freeFunc = dst->freeFunc;

    dst->brokenVal = src->brokenVal;
    dst->freeFunc = src->freeFunc;
  }

  size_t klen = 0;
  void*  iter = taosHashIterate(src->args, NULL);
  while (iter) {
    STransCtxVal* sVal = (STransCtxVal*)iter;
    int32_t*      msgType = taosHashGetKey(sVal, &klen);

    STransCtxVal* dVal = taosHashGet(dst->args, msgType, sizeof(*msgType));
    if (dVal != NULL) {
      tDebug("free msg type %s dump func", TMSG_INFO(*(int32_t*)msgType));
      dst->freeFunc(dVal->val);
      dVal->val = NULL;

      TAOS_UNUSED(taosHashRemove(dst->args, msgType, sizeof(*msgType)));
    }

    int32_t code = taosHashPut(dst->args, msgType, sizeof(*msgType), sVal, sizeof(*sVal));
    if (code != 0) {
      tError("failed to put val to hash since %s", tstrerror(code));
      tDebug("put msg type %s dump func", TMSG_INFO(*(int32_t*)msgType));
      if (src->freeFunc) (src->freeFunc)(sVal->val);
      sVal->val = NULL;
    }
    iter = taosHashIterate(src->args, iter);
  }
  if (freeFunc != NULL && tval.val != NULL) {
    freeFunc(tval.val);
    tval.val = NULL;
  }

  taosHashCleanup(src->args);
  src->args = NULL;
  src->brokenVal.val = NULL;
}
void* transCtxDumpVal(STransCtx* ctx, int32_t key) {
  if (ctx->args == NULL) {
    return NULL;
  }
  STransCtxVal* cVal = taosHashGet(ctx->args, (const void*)&key, sizeof(key));
  if (cVal == NULL) {
    return NULL;
  }
  void* ret = NULL;
  TAOS_UNUSED((*cVal->clone)(cVal->val, &ret));
  return ret;
}
void* transCtxDumpBrokenlinkVal(STransCtx* ctx, int32_t* msgType) {
  void* ret = NULL;
  if (ctx->brokenVal.clone == NULL) {
    return ret;
  }
  TAOS_UNUSED((*ctx->brokenVal.clone)(ctx->brokenVal.val, &ret));

  *msgType = ctx->brokenVal.msgType;

  return ret;
}

bool transCrcDisabledByEnv(void) {
  static int off = -1;
  if (off < 0) {
    const char* e = getenv("TSDB_CRC_OFF");
    off = (e != NULL && e[0] != '\0' && e[0] != '0') ? 1 : 0;
  }
  return off != 0;
}

int32_t transDoCrc(char* buf, int32_t len) {
  STransMsgHead* pHead = (STransMsgHead*)buf;
  if (!tsRpcCrcEnable || transCrcDisabledByEnv()) {
    pHead->magicNum = 0;  // CRC disabled on this side: leave magicNum at 0, skip computation
    return 0;
  }
  pHead->magicNum = 0;
  uint32_t chechSum = taosCalcChecksum(0, (const uint8_t*)buf, len);
  pHead->magicNum = htonl(chechSum);

  return 0;
}
int32_t transDoCrcCheck(char* buf, int32_t len) {
  STransMsgHead* pHead = (STransMsgHead*)buf;
  if (!tsRpcCrcEnable || transCrcDisabledByEnv()) {
    pHead->magicNum = 0;  // CRC disabled on this side: skip verification
    return 0;
  }
  uint32_t       checkSum = ntohl(pHead->magicNum);
  pHead->magicNum = 0;
  if (taosCheckChecksum((const uint8_t*)buf, len, checkSum)) {
    return TSDB_CODE_INVALID_MSG;  // mismatch -> reject (strict; no bypass)
  } else {
    return 0;
  }
}

#if 0
int32_t transQueueInit(STransQueue* wq, void (*freeFunc)(void* arg)) {
  QUEUE_INIT(&wq->node);
  wq->freeFunc = (void (*)(void*))freeFunc;
  wq->size = 0;
  wq->inited = 1;
  return 0;
}
void transQueuePush(STransQueue* q, void* arg) {
  queue* node = arg;
  QUEUE_PUSH(&q->node, node);
  q->size++;
}
void* transQueuePop(STransQueue* q) {
  if (q->size == 0) return NULL;

  queue* head = QUEUE_HEAD(&q->node);
  QUEUE_REMOVE(head);
  q->size--;
  return head;
}
int32_t transQueueSize(STransQueue* q) { return q->size; }

void* transQueueGet(STransQueue* q, int idx) {
  if (q->size == 0) return NULL;

  while (idx-- > 0) {
    queue* node = QUEUE_NEXT(&q->node);
    if (node == &q->node) return NULL;
  }
  return NULL;
}

void transQueueRemoveByFilter(STransQueue* q, bool (*filter)(void* e, void* arg), void* arg, void* dst, int32_t size)
{
  queue* d = dst;
  queue* node = QUEUE_NEXT(&q->node);
  while (node != &q->node) {
    queue* next = QUEUE_NEXT(node);
    if (filter && filter(node, arg)) {
      QUEUE_REMOVE(node);
      q->size--;
      QUEUE_PUSH(d, node);
      if (--size == 0) {
        break;
      }
    }
    node = next;
  }
}

void* tranQueueHead(STransQueue* q) {
  if (q->size == 0) return NULL;

  queue* head = QUEUE_HEAD(&q->node);
  return head;
}

void* transQueueRm(STransQueue* q, int i) {
  // if (queue->q == NULL || taosArrayGetSize(queue->q) == 0) {
  //   return NULL;
  // }
  // if (i >= taosArrayGetSize(queue->q)) {
  //   return NULL;
  // }
  // void* ptr = taosArrayGetP(queue->q, i);
  // taosArrayRemove(queue->q, i);
  // return ptr;
  return NULL;
}

void transQueueRemove(STransQueue* q, void* e) {
  if (q->size == 0) return;
  queue* node = e;
  QUEUE_REMOVE(node);
  q->size--;
}

bool transQueueEmpty(STransQueue* q) { return q->size == 0 ? true : false; }

void transQueueClear(STransQueue* q) {
  if (q->inited == 0) return;
  while (!QUEUE_IS_EMPTY(&q->node)) {
    queue* h = QUEUE_HEAD(&q->node);
    QUEUE_REMOVE(h);
    if (q->freeFunc != NULL) (q->freeFunc)(h);
    q->size--;
  }
}
void transQueueDestroy(STransQueue* q) { transQueueClear(q); }
#endif

static FORCE_INLINE int32_t timeCompare(const HeapNode* a, const HeapNode* b) {
  SDelayTask* arg1 = container_of(a, SDelayTask, node);
  SDelayTask* arg2 = container_of(b, SDelayTask, node);
  if (arg1->execTime > arg2->execTime) {
    return 0;
  } else {
    return 1;
  }
}

static void transDQTimeout(uv_timer_t* timer) {
  SDelayQueue* queue = timer->data;
  tTrace("timer %p timeout", timer);
  uint64_t timeout = 0;
  int64_t  current = taosGetTimestampMs();
  do {
    HeapNode* minNode = heapMin(queue->heap);
    if (minNode == NULL) break;
    SDelayTask* task = container_of(minNode, SDelayTask, node);
    if (task->execTime <= current) {
      heapRemove(queue->heap, minNode);
      task->func(task->arg);
      taosMemoryFree(task);
      timeout = 0;
    } else {
      timeout = task->execTime - current;
      break;
    }
  } while (1);
  if (timeout != 0) {
    TAOS_UNUSED(uv_timer_start(queue->timer, transDQTimeout, timeout, 0));
  }
}
int32_t transDQCreate(uv_loop_t* loop, SDelayQueue** queue) {
  int32_t      code = 0;
  Heap*        heap = NULL;
  uv_timer_t*  timer = NULL;
  SDelayQueue* q = NULL;

  timer = taosMemoryCalloc(1, sizeof(uv_timer_t));
  if (timer == NULL) {
    return terrno;
  }

  heap = heapCreate(timeCompare);
  if (heap == NULL) {
    TAOS_CHECK_GOTO(terrno, NULL, _return1);
  }

  q = taosMemoryCalloc(1, sizeof(SDelayQueue));
  if (q == NULL) {
    TAOS_CHECK_GOTO(terrno, NULL, _return1);
  }
  q->heap = heap;
  q->timer = timer;
  q->loop = loop;
  q->timer->data = q;

  int err = uv_timer_init(loop, timer);
  if (err != 0) {
    TAOS_CHECK_GOTO(TSDB_CODE_THIRDPARTY_ERROR, NULL, _return1);
  }

  *queue = q;
  return 0;

_return1:
  taosMemoryFree(timer);
  heapDestroy(heap);
  taosMemoryFree(q);
  return TSDB_CODE_OUT_OF_MEMORY;
}

void transDQDestroy(SDelayQueue* queue, void (*freeFunc)(void* arg)) {
  if (queue == NULL) {
    return;
  }
  taosMemoryFree(queue->timer);

  while (heapSize(queue->heap) > 0) {
    HeapNode* minNode = heapMin(queue->heap);
    if (minNode == NULL) {
      return;
    }
    heapRemove(queue->heap, minNode);

    SDelayTask* task = container_of(minNode, SDelayTask, node);

    STaskArg* arg = task->arg;
    if (freeFunc) freeFunc(arg);
    taosMemoryFree(arg);

    taosMemoryFree(task);
  }
  heapDestroy(queue->heap);
  taosMemoryFree(queue);
}
void transDQCancel(SDelayQueue* queue, SDelayTask* task) {
  TAOS_UNUSED(uv_timer_stop(queue->timer));

  if (heapSize(queue->heap) <= 0) {
    taosMemoryFree(task->arg);
    taosMemoryFree(task);
    return;
  }
  heapRemove(queue->heap, &task->node);

  taosMemoryFree(task->arg);
  taosMemoryFree(task);

  if (heapSize(queue->heap) != 0) {
    HeapNode* minNode = heapMin(queue->heap);
    if (minNode == NULL) return;

    uint64_t    now = taosGetTimestampMs();
    SDelayTask* task = container_of(minNode, SDelayTask, node);
    uint64_t    timeout = now > task->execTime ? now - task->execTime : 0;

    TAOS_UNUSED(uv_timer_start(queue->timer, transDQTimeout, timeout, 0));
  }
}

SDelayTask* transDQSched(SDelayQueue* queue, void (*func)(void* arg), void* arg, uint64_t timeoutMs) {
  uint64_t    now = taosGetTimestampMs();
  SDelayTask* task = taosMemoryCalloc(1, sizeof(SDelayTask));
  if (task == NULL) {
    return NULL;
  }

  task->func = func;
  task->arg = arg;
  task->execTime = now + timeoutMs;

  HeapNode* minNode = heapMin(queue->heap);
  if (minNode) {
    SDelayTask* minTask = container_of(minNode, SDelayTask, node);
    if (minTask->execTime < task->execTime) {
      timeoutMs = minTask->execTime <= now ? 0 : minTask->execTime - now;
    }
  }

  tTrace("timer %p put task into delay queue, timeoutMs:%" PRIu64, queue->timer, timeoutMs);
  heapInsert(queue->heap, &task->node);
  TAOS_UNUSED(uv_timer_start(queue->timer, transDQTimeout, timeoutMs, 0));
  return task;
}

#if 0
void transPrintEpSet(SEpSet* pEpSet) {
  if (pEpSet == NULL) {
    tTrace("NULL epset");
    return;
  }
  char buf[512] = {0};
  int  len = snprintf(buf, sizeof(buf), "epset:{");
  for (int i = 0; i < pEpSet->numOfEps; i++) {
    if (i == pEpSet->numOfEps - 1) {
      len += snprintf(buf + len, sizeof(buf) - len, "%d. %s:%d", i, pEpSet->eps[i].fqdn, pEpSet->eps[i].port);
    } else {
      len += snprintf(buf + len, sizeof(buf) - len, "%d. %s:%d, ", i, pEpSet->eps[i].fqdn, pEpSet->eps[i].port);
    }
  }
  len += snprintf(buf + len, sizeof(buf) - len, "}");
  tTrace("%s, inUse:%d", buf, pEpSet->inUse);
}
bool transReqEpsetIsEqual(SReqEpSet* a, SReqEpSet* b) {
  if (a == NULL && b == NULL) {
    return true;
  } else if (a == NULL || b == NULL) {
    return false;
  }

  if (a->numOfEps != b->numOfEps || a->inUse != b->inUse) {
    return false;
  }
  for (int i = 0; i < a->numOfEps; i++) {
    if (strncmp(a->eps[i].fqdn, b->eps[i].fqdn, TSDB_FQDN_LEN) != 0 || a->eps[i].port != b->eps[i].port) {
      return false;
    }
  }
  return true;
}
bool transCompareReqAndUserEpset(SReqEpSet* a, SEpSet* b) {
  if (a->numOfEps != b->numOfEps) {
    return false;
  }
  for (int i = 0; i < a->numOfEps; i++) {
    if (strncmp(a->eps[i].fqdn, b->eps[i].fqdn, TSDB_FQDN_LEN) != 0 || a->eps[i].port != b->eps[i].port) {
      return false;
    }
  }
  return true;
}
#endif

static void transInitEnv() {
  // resolve crc32c (pick the hardware impl when SSE4.2 is available) once here so that
  // client-side RPC also uses hardware crc, not only the server (which resolves it in dmInit)
  taosResolveCRC();

  refMgt = transOpenRefMgt(50000, transDestroyExHandle);
  svrRefMgt = transOpenRefMgt(50000, transDestroyExHandle);
  instMgt = taosOpenRef(50, rpcCloseImpl);
  transCacheInit();

  transSyncMsgMgt = taosOpenRef(50, transDestroySyncMsg);
  TAOS_UNUSED(uv_os_setenv("UV_TCP_SINGLE_ACCEPT", "1"));

  saslLibInit();
}
static void transDestroyEnv() {
  transCloseRefMgt(refMgt);
  transCloseRefMgt(svrRefMgt);
  transCloseRefMgt(instMgt);
  transCloseRefMgt(transSyncMsgMgt);
}

int32_t transInit() {
  // init env
  int32_t code = taosThreadOnce(&transModuleInit, transInitEnv);
  if (code != 0) {
    code = TAOS_SYSTEM_ERROR(ERRNO);
  }
  return code;
}

int32_t transGetRefMgt() { return refMgt; }
int32_t transGetSvrRefMgt() { return svrRefMgt; }
int32_t transGetInstMgt() { return instMgt; }
int32_t transGetSyncMsgMgt() { return transSyncMsgMgt; }

void transCleanup() {
  // clean env
  transDestroyEnv();
}
int32_t transOpenRefMgt(int size, void (*func)(void*)) {
  // added into once later
  return taosOpenRef(size, func);
}
void transCloseRefMgt(int32_t mgt) {
  // close ref
  taosCloseRef(mgt);
}
int64_t transAddExHandle(int32_t refMgt, void* p) {
  // acquire extern handle
  return taosAddRef(refMgt, p);
}
void transRemoveExHandle(int32_t refMgt, int64_t refId) {
  // acquire extern handle
  transDiagRefEvent(refMgt, refId, 4);
  int32_t code = taosRemoveRef(refMgt, refId);
  if (code != 0) {
    tTrace("failed to remove %" PRId64 " from resetId:%d", refId, refMgt);
  }
}

void* transAcquireExHandle(int32_t refMgt, int64_t refId) {  // acquire extern handle
  transDiagRefEvent(refMgt, refId, 2);
  return (void*)taosAcquireRef(refMgt, refId);
}

void transReleaseExHandle(int32_t refMgt, int64_t refId) {
  // release extern handle
  transDiagRefEvent(refMgt, refId, 3);
  int32_t code = taosReleaseRef(refMgt, refId);
  if (code != 0) {
    tTrace("failed to release %" PRId64 " from resetId:%d", refId, refMgt);
  }
}
void transDestroyExHandle(void* handle) {
  if (handle == NULL) {
    return;
  }
  SExHandle* eh = handle;
  tDebug("trans destroy sid:%" PRId64 ", memory %p", eh->refId, handle);
  {
    char buf[16] = {0};
    if (taosGetEnv("TD_DIAG_QID_REF", buf, sizeof(buf)) > 0 && atoi(buf) != 0) {
      tWarn("diag destroy sid:%" PRId64 ", mem:%p", eh->refId, handle);
    }
  }
  taosMemoryFree(handle);
}

void transDestroySyncMsg(void* msg) {
  if (msg == NULL) return;

  STransSyncMsg* pSyncMsg = msg;
  TAOS_UNUSED(tsem2_destroy(pSyncMsg->pSem));
  taosMemoryFree(pSyncMsg->pSem);
  transFreeMsg(pSyncMsg->pRsp->pCont);
  taosMemoryFree(pSyncMsg->pRsp);
  taosMemoryFree(pSyncMsg);
}

uint32_t subnetIpRang2Int(SIpV4Range* pRange) {
  uint32_t ip = pRange->ip;
  return ((ip & 0xFF) << 24) | ((ip & 0xFF00) << 8) | ((ip & 0xFF0000) >> 8) | ((ip >> 24) & 0xFF);
}
int32_t subnetInit(SubnetUtils* pUtils, SIpV4Range* pRange) {
  if (pRange->mask == 32) {
    pUtils->type = 0;
    pUtils->address = pRange->ip;
    return 0;
  }
  pUtils->address = subnetIpRang2Int(pRange);

  for (int i = 0; i < pRange->mask; i++) {
    pUtils->netmask |= (1 << (31 - i));
  }

  pUtils->network = pUtils->address & pUtils->netmask;
  pUtils->broadcast = (pUtils->network) | (pUtils->netmask ^ 0xFFFFFFFF);
  pUtils->type = (pRange->mask == 32 ? 0 : 1);

  return 0;
}
int32_t subnetCheckIp(SubnetUtils* pUtils, uint32_t ip) {
  // impl later
  if (pUtils == NULL) return false;
  if (pUtils->type == 0) {
    return pUtils->address == ip;
  } else {
    SIpV4Range range = {.ip = ip, .mask = 32};

    uint32_t t = subnetIpRang2Int(&range);
    return t >= pUtils->network && t <= pUtils->broadcast;
  }
}

int32_t transUtilSIpRangeToStr(SIpV4Range* pRange, char* buf, int32_t cap) {
  int32_t len = 0;

  struct in_addr addr;
  addr.s_addr = pRange->ip;

  int32_t err = uv_inet_ntop(AF_INET, &addr, buf, 32);
  if (err != 0) {
    tError("failed to convert ip to string since %s", uv_strerror(err));
    return TSDB_CODE_THIRDPARTY_ERROR;
  }

  len = strlen(buf);

  if (pRange->mask != 32) {
    len += snprintf(buf + len, cap - len, "/%d", pRange->mask);
  }
  return len;
}

int32_t transUtilSWhiteListToStr(SIpWhiteListDual* pList, char** ppBuf) {
  int32_t code = 0;
  int32_t lino = 0;
  char*   pBuf = NULL;
  int32_t len = 0;
  if (pList->num == 0) {
    TSDB_CHECK_CODE(code = TSDB_CODE_INVALID_PARA, lino, _error);
  }
  int32_t cap = pList->num * IP_RESERVE_CAP;
  pBuf = taosMemoryCalloc(1, cap);
  if (pBuf == NULL) {
    TSDB_CHECK_CODE(code = terrno, lino, _error);
  }

  for (int i = 0; i < pList->num; i++) {
    SIpRange* pRange = &pList->pIpRanges[i];
    SIpAddr   addr = {0};
    code = tIpUintToStr(pRange, &addr);
    TSDB_CHECK_CODE(code, lino, _error);

    len += snprintf(pBuf + len, cap - (len), "%s,", IP_ADDR_STR(&addr));
  }
  if (len > 0) {
    pBuf[len - 1] = 0;
  }

  *ppBuf = pBuf;
_error:
  if (code != 0) {
    taosMemoryFree(pBuf);
    *ppBuf = NULL;
  }

  return len;
}

bool transUtilCheckDualIp(SIpRange* range, SIpRange* ip) {
  SIpV6Range* p6 = &range->ipV6;
  SIpV6Range* pIp = &ip->ipV6;

  if (p6->mask == 0) {
    return true;
  } else if (p6->mask == 128) {
    return p6->addr[0] == pIp->addr[0] && p6->addr[1] == pIp->addr[1];
  }

  uint64_t maskHigh = 0, maskLow = 0;
  if (p6->mask <= 64) {
    maskHigh = (0xFFFFFFFFFFFFFFFFULL << (64 - p6->mask));
    maskLow = 0;
  } else {
    maskHigh = 0xFFFFFFFFFFFFFFFFULL;
    maskLow = (0xFFFFFFFFFFFFFFFFULL << (128 - p6->mask));
  }

  return ((pIp->addr[0] & maskHigh) == (p6->addr[0] & maskHigh)) &&
         ((pIp->addr[1] & maskLow) == (p6->addr[1] & maskLow));
}

int32_t initWQ(queue* wq) {
  int32_t code = 0;
  QUEUE_INIT(wq);
  for (int i = 0; i < 4; i++) {
    SWReqsWrapper* w = taosMemoryCalloc(1, sizeof(SWReqsWrapper));
    if (w == NULL) {
      TAOS_CHECK_GOTO(terrno, NULL, _exception);
    }
    w->wreq.data = w;
    w->arg = NULL;
    QUEUE_INIT(&w->node);
    QUEUE_PUSH(wq, &w->q);
  }
  return 0;
_exception:
  destroyWQ(wq);
  return code;
}
void destroyWQ(queue* wq) {
  while (!QUEUE_IS_EMPTY(wq)) {
    queue* h = QUEUE_HEAD(wq);
    QUEUE_REMOVE(h);
    SWReqsWrapper* w = QUEUE_DATA(h, SWReqsWrapper, q);
    taosMemoryFree(w);
  }
}

uv_write_t* allocWReqFromWQ(queue* wq, void* arg) {
  if (!QUEUE_IS_EMPTY(wq)) {
    queue* node = QUEUE_HEAD(wq);
    QUEUE_REMOVE(node);
    SWReqsWrapper* w = QUEUE_DATA(node, SWReqsWrapper, q);
    w->arg = arg;
    QUEUE_INIT(&w->node);

    return &w->wreq;
  } else {
    SWReqsWrapper* w = taosMemoryCalloc(1, sizeof(SWReqsWrapper));
    if (w == NULL) {
      return NULL;
    }
    w->wreq.data = w;
    w->arg = arg;
    QUEUE_INIT(&w->node);
    return &w->wreq;
  }
}

void freeWReqToWQ(queue* wq, SWReqsWrapper* w) {
  QUEUE_INIT(&w->node);
  QUEUE_PUSH(wq, &w->q);
}

int32_t transSetReadOption(uv_handle_t* handle) {
#if defined(WINDOWS)
  // On Windows, SIO_TCP_SET_ACK_FREQUENCY (set in transSetConnOption) is a persistent
  // socket option and does not need to be re-applied on each read. This differs from
  // Linux where TCP_QUICKACK is a one-shot flag that must be reset after each recv.
  return 0;
#else
  // On Linux, TCP_QUICKACK is a temporary state and needs to be reset
  // on each read to maintain the low-latency behavior.
  int32_t code = 0;
  int32_t fd;
  int     ret = uv_fileno((uv_handle_t*)handle, &fd);
  if (ret != 0) {
    tWarn("failed to get fd since %s", uv_err_name(ret));
    return TSDB_CODE_THIRDPARTY_ERROR;
  }
  code = taosSetSockOpt2(fd);
  return code;
#endif
}

int32_t transCreateReqEpsetFromUserEpset(const SEpSet* pEpset, SReqEpSet** pReqEpSet) {
  if (pEpset == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }

  if (pReqEpSet == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }

  int32_t    size = sizeof(SReqEpSet) + sizeof(SEp) * pEpset->numOfEps;
  SReqEpSet* pReq = (SReqEpSet*)taosMemoryCalloc(1, size);
  if (pReq == NULL) {
    return TSDB_CODE_OUT_OF_MEMORY;
  }
  memcpy((char*)pReq, (char*)pEpset, size);
  // clear previous; NULL out before validation so no dangling pointer on failure
  taosMemoryFree(*pReqEpSet);
  *pReqEpSet = NULL;

  if (transValidReqEpset(pReq) != TSDB_CODE_SUCCESS) {
    taosMemoryFree(pReq);
    return TSDB_CODE_INVALID_PARA;
  }

  *pReqEpSet = pReq;
  return TSDB_CODE_SUCCESS;
}

int32_t transCreateUserEpsetFromReqEpset(const SReqEpSet* pReqEpSet, SEpSet* pEpSet) {
  if (pReqEpSet == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  memcpy((char*)pEpSet, (char*)pReqEpSet, sizeof(SReqEpSet) + sizeof(SEp) * pReqEpSet->numOfEps);
  return TSDB_CODE_SUCCESS;
}

int32_t transValidReqEpset(SReqEpSet* pReqEpSet) {
  if (pReqEpSet == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  // Devon scan item 324: inUse must index inside the numOfEps-sized eps[] array (it used to be
  // bounded by TSDB_MAX_EP_NUM instead), and numOfEps must not exceed the SEpSet source array
  // (TSDB_MAX_REPLICA) the variable-length SReqEpSet is copied from.
  if (pReqEpSet->numOfEps <= 0 || pReqEpSet->numOfEps > TSDB_MAX_REPLICA || pReqEpSet->inUse < 0 ||
      pReqEpSet->inUse >= pReqEpSet->numOfEps) {
    return TSDB_CODE_INVALID_PARA;
  }
  return TSDB_CODE_SUCCESS;
}

#else
#define BUFFER_CAP 4096

typedef struct {
  int32_t      numOfThread;
  STaosQueue** qhandle;
  STaosQset**  qset;
  int64_t      idx;

} MultiThreadQhandle;
typedef struct TThread {
  TdThread thread;
  int      idx;
} TThread;

TdThreadMutex       mutex[2];
MultiThreadQhandle* multiQ[2] = {NULL, NULL};
static TdThreadOnce transModuleInit = PTHREAD_ONCE_INIT;

static int32_t refMgt;
static int32_t svrRefMgt;
static int32_t instMgt;
static int32_t transSyncMsgMgt;
TdThreadMutex  mutex[2];

TdThreadMutex tableMutex;
SHashObj*     hashTable = NULL;

void transDestroySyncMsg(void* msg);

int32_t transCompressMsg(char* msg, int32_t len) {
  int32_t        ret = 0;
  int            compHdr = sizeof(STransCompMsg);
  STransMsgHead* pHead = transHeadFromCont(msg);

  char* buf = taosMemoryMalloc(len + compHdr + 8);  // 8 extra bytes
  if (buf == NULL) {
    tWarn("failed to allocate memory for rpc msg compression, contLen:%d", len);
    ret = len;
    return ret;
  }

  int32_t clen = LZ4_compress_default(msg, buf, len, len + compHdr);
  /*
   * only the compressed size is less than the value of contLen - overhead, the compression is applied
   * The first four bytes is set to 0, the second four bytes are utilized to keep the original length of message
   */
  if (clen > 0 && clen < len - compHdr) {
    STransCompMsg* pComp = (STransCompMsg*)msg;
    pComp->reserved = 0;
    pComp->contLen = htonl(len);
    memcpy(msg + compHdr, buf, clen);

    tDebug("compress rpc msg, before:%d, after:%d", len, clen);
    ret = clen + compHdr;
    pHead->comp = 1;
  } else {
    ret = len;
    pHead->comp = 0;
  }
  taosMemoryFree(buf);
  return ret;
}
int32_t transDecompressMsg(char** msg, int32_t* len) { return 0; }

void transFreeMsg(void* msg) {
  if (msg == NULL) {
    return;
  }
  tTrace("rpc free cont:%p", (char*)msg - TRANS_MSG_OVERHEAD);
  taosMemoryFree((char*)msg - sizeof(STransMsgHead));
}

void transFreeMsgHead(void* pHead) { taosMemoryFree(pHead); }

void transCtxInit(STransCtx* ctx) {
  // init transCtx
  ctx->args = taosHashInit(2, taosGetDefaultHashFunction(TSDB_DATA_TYPE_UINT), true, HASH_NO_LOCK);
}
void transCtxCleanup(STransCtx* ctx) {
  if (ctx == NULL || ctx->args == NULL) {
    return;
  }

  STransCtxVal* iter = taosHashIterate(ctx->args, NULL);
  while (iter) {
    ctx->freeFunc(iter->val);
    iter = taosHashIterate(ctx->args, iter);
  }
  if (ctx->freeFunc) ctx->freeFunc(ctx->brokenVal.val);
  taosHashCleanup(ctx->args);
  ctx->args = NULL;
}

void transCtxMerge(STransCtx* dst, STransCtx* src) {
  if (src->args == NULL || src->freeFunc == NULL) {
    return;
  }
  if (dst->args == NULL) {
    dst->args = src->args;
    dst->brokenVal = src->brokenVal;
    dst->freeFunc = src->freeFunc;
    src->args = NULL;
    return;
  }
  void*  key = NULL;
  size_t klen = 0;
  void*  iter = taosHashIterate(src->args, NULL);
  while (iter) {
    STransCtxVal* sVal = (STransCtxVal*)iter;
    key = taosHashGetKey(sVal, &klen);

    int32_t code = taosHashPut(dst->args, key, klen, sVal, sizeof(*sVal));
    if (code != 0) {
      tError("failed to put val to hash, reason:%s", tstrerror(code));
    }
    iter = taosHashIterate(src->args, iter);
  }
  taosHashCleanup(src->args);
}
void* transCtxDumpVal(STransCtx* ctx, int32_t key) {
  if (ctx->args == NULL) {
    return NULL;
  }
  STransCtxVal* cVal = taosHashGet(ctx->args, (const void*)&key, sizeof(key));
  if (cVal == NULL) {
    return NULL;
  }
  void* ret = NULL;
  TAOS_UNUSED((*cVal->clone)(cVal->val, &ret));
  return ret;
}
void* transCtxDumpBrokenlinkVal(STransCtx* ctx, int32_t* msgType) {
  void* ret = NULL;
  if (ctx->brokenVal.clone == NULL) {
    return ret;
  }
  TAOS_UNUSED((*ctx->brokenVal.clone)(ctx->brokenVal.val, &ret));

  *msgType = ctx->brokenVal.msgType;

  return ret;
}

void transAstraReleaseTaskContext(STrans* inst, int64_t qid) {
  taosThreadMutexLock(&inst->sidMutx);
  STransCtx* ctx = taosHashGet(inst->sidTable, &qid, sizeof(qid));
  transCtxCleanup(ctx);
  taosHashRemove(inst->sidTable, &qid, sizeof(qid));
  taosThreadMutexUnlock(&inst->sidMutx);
}

bool cliMayGetAhandle(STrans* pTrans, SRpcMsg* pMsg) {
  int64_t seq = pMsg->info.seq;
  if (pMsg->msgType == TDMT_SCH_TASK_RELEASE || pMsg->msgType == TDMT_SCH_TASK_RELEASE_RSP) {
    transAstraReleaseTaskContext(pTrans, pMsg->info.qId);
    return true;
  }
  taosThreadMutexLock(&pTrans->seqMutex);
  int32_t* msgType = taosHashGet(pTrans->seqTable, &seq, sizeof(seq));
  if (pMsg->msgType == TDMT_MND_STREAM_HEARTBEAT_RSP) {
    bool matched = msgType != NULL && *msgType + 1 == pMsg->msgType;
    if (matched) taosHashRemove(pTrans->seqTable, &seq, sizeof(seq));
    taosThreadMutexUnlock(&pTrans->seqMutex);
    return matched;
  }
  taosThreadMutexUnlock(&pTrans->seqMutex);
  if (msgType == NULL) {
    taosThreadMutexLock(&pTrans->sidMutx);
    STransCtx* ctx = taosHashGet(pTrans->sidTable, &pMsg->info.qId, sizeof(pMsg->info.qId));
    if (ctx != NULL) pMsg->info.ahandle = transCtxDumpVal(ctx, pMsg->msgType);
    taosThreadMutexUnlock(&pTrans->sidMutx);
    if (ctx == NULL) return false;
    tError("failed to find msg type for seq:%" PRId64 ", gen ahandle for type %s", seq, TMSG_INFO(pMsg->msgType));
  } else {
    taosThreadMutexLock(&pTrans->seqMutex);
    taosHashRemove(pTrans->seqTable, &seq, sizeof(seq));
    msgType = taosHashGet(pTrans->seqTable, &seq, sizeof(seq));
    taosThreadMutexUnlock(&pTrans->seqMutex);
  }
  return true;
}

static void processAstraClientResponse(STrans* transport, SRpcMsg* msg) {
  int64_t ref = msg->info.syncMsgRef;
  if (ref) {
    STransSyncMsg* sync = taosAcquireRef(transGetSyncMsgMgt(), ref);
    if (sync != NULL) {
      // The waiter ref identifies the caller across all Astra instances. Only its first matching
      // response may take ownership of the body and wake the caller.
      bool delivered = sync->seq == msg->info.seq && sync->requestType + 1 == msg->msgType &&
                       atomic_val_compare_exchange_8(&sync->completed, 0, 1) == 0;
      if (delivered) {
        *sync->pRsp = *msg;
        sync->pRsp->info.syncMsgRef = 0;
        msg->pCont = NULL;
        int32_t wakeCode = tsem2_post(sync->pSem);
        if (wakeCode) tError("failed to wake Astra request:%" PRId64 ", code:%s", ref, tstrerror(wakeCode));
      }
      transReleaseExHandle(transGetSyncMsgMgt(), ref);
      if (delivered) return;
    }
  } else if (transport != NULL && cliMayGetAhandle(transport, msg)) {
    transport->cfp(transport->parent, msg, NULL);
    return;
  }
  if (msg->info.syncMsgRef || msg->msgType == TDMT_MND_STREAM_HEARTBEAT_RSP) {
    rpcFreeCont(msg->pCont);
    msg->pCont = NULL;
  }
  tDebug("taosd %s received from taosd, ignore", TMSG_INFO(msg->msgType));
}

void* processSvrMsg(void* arg) {
  TThread* thread = (TThread*)arg;

  int32_t    idx = thread->idx;
  static int num = 0;
  STaosQall* qall;
  SRpcMsg *  pRpcMsg, rpcMsg;
  int        type;
  SQueueInfo qinfo = {0};

  taosAllocateQall(&qall);

  while (1) {
    int numOfMsgs = taosReadAllQitemsFromQset(multiQ[1]->qset[idx], qall, &qinfo);
    if (numOfMsgs <= 0) break;
    taosResetQitems(qall);
    for (int i = 0; i < numOfMsgs; i++) {
      taosGetQitem(qall, (void**)&pRpcMsg);
      STraceId* trace = &pRpcMsg->info.traceId;
      tGDebug("taos %s received from taosd", TMSG_INFO(pRpcMsg->msgType));
      STrans* pTrans = NULL;
      if (!pRpcMsg->info.syncMsgRef) {
        taosThreadMutexLock(&mutex[1]);
        transGetCb(pRpcMsg->type, &pTrans);
        taosThreadMutexUnlock(&mutex[1]);
      }

      processAstraClientResponse(pTrans, pRpcMsg);
      taosFreeQitem(pRpcMsg);
    }
    taosUpdateItemSize(qinfo.queue, numOfMsgs);
  }

  taosFreeQall(qall);
  return NULL;
}
void* procClientMsg(void* arg) {
  TThread* thread = (TThread*)arg;

  int32_t    idx = thread->idx;
  static int num = 0;
  STaosQall* qall;
  SRpcMsg *  pRpcMsg, rpcMsg;
  int        type;
  SQueueInfo qinfo = {0};

  taosAllocateQall(&qall);

  while (1) {
    int numOfMsgs = taosReadAllQitemsFromQset(multiQ[0]->qset[idx], qall, &qinfo);
    tDebug("%d msgs are received", numOfMsgs);
    if (numOfMsgs <= 0) break;
    taosResetQitems(qall);
    for (int i = 0; i < numOfMsgs; i++) {
      taosGetQitem(qall, (void**)&pRpcMsg);

      STraceId* trace = &pRpcMsg->info.traceId;
      tDebug("taosc %s received from taosc", TMSG_INFO(pRpcMsg->msgType));
      RpcCfp fp = NULL;
      // void*  parent;
      STrans* pTrans = NULL;
      taosThreadMutexLock(&mutex[1]);
      if ((pRpcMsg->type & TD_ASTRA_DSVR) != 0) {
        transGetCb(TD_ASTRA_DSVR, &pTrans);
      }
      taosThreadMutexUnlock(&mutex[1]);
      if (pTrans->cfp != NULL) {
        (pTrans->cfp)(pTrans->parent, pRpcMsg, NULL);
      } else {
        tError("taosc failed to find callback for msg type:%s", TMSG_INFO(pRpcMsg->msgType));
      }
      taosFreeQitem(pRpcMsg);
    }
    taosUpdateItemSize(qinfo.queue, numOfMsgs);
  }

  taosFreeQall(qall);
  return NULL;
}
static void transInitEnv() {
  // resolve crc32c (pick the hardware impl when SSE4.2 is available) once here so that
  // client-side RPC also uses hardware crc, not only the server (which resolves it in dmInit)
  taosResolveCRC();

  refMgt = transOpenRefMgt(50000, transDestroyExHandle);
  svrRefMgt = transOpenRefMgt(50000, transDestroyExHandle);
  instMgt = taosOpenRef(50, rpcCloseImpl);
  transSyncMsgMgt = taosOpenRef(50, transDestroySyncMsg);

  taosThreadMutexInit(&tableMutex, NULL);
  hashTable = taosHashInit(2, taosGetDefaultHashFunction(TSDB_DATA_TYPE_UINT), true, HASH_NO_LOCK);

  int32_t numOfAthread = 1;

  multiQ[0] = taosMemoryMalloc(sizeof(MultiThreadQhandle));
  multiQ[0]->numOfThread = numOfAthread;
  multiQ[0]->qhandle = (STaosQueue**)taosMemoryMalloc(sizeof(STaosQueue*) * numOfAthread);
  multiQ[0]->qset = (STaosQset**)taosMemoryMalloc(sizeof(STaosQset*) * numOfAthread);

  taosThreadMutexInit(&mutex[0], NULL);

  for (int i = 0; i < numOfAthread; i++) {
    taosOpenQueue(&(multiQ[0]->qhandle[i]));
    taosOpenQset(&multiQ[0]->qset[i]);
    taosAddIntoQset(multiQ[0]->qset[i], multiQ[0]->qhandle[i], NULL);
  }
  {
    TThread* threads = taosMemoryMalloc(sizeof(TThread) * numOfAthread);
    for (int i = 0; i < numOfAthread; i++) {
      threads[i].idx = i;
      taosThreadCreate(&(threads[i].thread), NULL, procClientMsg, (void*)&threads[i]);
    }
  }

  multiQ[1] = taosMemoryMalloc(sizeof(MultiThreadQhandle));
  multiQ[1]->numOfThread = numOfAthread;
  multiQ[1]->qhandle = (STaosQueue**)taosMemoryMalloc(sizeof(STaosQueue*) * numOfAthread);
  multiQ[1]->qset = (STaosQset**)taosMemoryMalloc(sizeof(STaosQset*) * numOfAthread);
  taosThreadMutexInit(&mutex[1], NULL);

  for (int i = 0; i < numOfAthread; i++) {
    taosOpenQueue(&(multiQ[1]->qhandle[i]));
    taosOpenQset(&multiQ[1]->qset[i]);
    taosAddIntoQset(multiQ[1]->qset[i], multiQ[1]->qhandle[i], NULL);
  }
  {
    TThread* threads = taosMemoryMalloc(sizeof(TThread) * numOfAthread);
    for (int i = 0; i < numOfAthread; i++) {
      threads[i].idx = i;
      taosThreadCreate(&(threads[i].thread), NULL, processSvrMsg, (void*)&threads[i]);
    }
  }
}
static void transDestroyEnv() {
  transCloseRefMgt(refMgt);
  transCloseRefMgt(svrRefMgt);
}

typedef struct {
  void (*fp)(void* parent, SRpcMsg* pMsg, SEpSet* pEpSet);
  RPC_TYPE type;
  void*    parant;
  STrans*  pTransport;
} FP_TYPE;
int32_t transUpdateCb(RPC_TYPE type, STrans* pTransport) {
  taosThreadMutexLock(&tableMutex);

  FP_TYPE t = {.type = type, .pTransport = pTransport};
  int32_t code = taosHashPut(hashTable, &type, sizeof(type), &t, sizeof(t));
  taosThreadMutexUnlock(&tableMutex);
  return 0;
}
int32_t transGetCb(RPC_TYPE type, STrans** ppTransport) {
  taosThreadMutexLock(&tableMutex);
  void* p = taosHashGet(hashTable, &type, sizeof(type));
  if (p == NULL) {
    taosThreadMutexUnlock(&tableMutex);
    return TSDB_CODE_INVALID_MSG;
  }
  FP_TYPE* t = p;
  *ppTransport = t->pTransport;
  // *fp = t->fp;
  // *arg = t->parant;
  taosThreadMutexUnlock(&tableMutex);
  return 0;
}

int32_t transSendReq(STrans* pTransport, SRpcMsg* pMsg, void* pEpSet) {
  SRpcMsg* pTemp;

  TAOS_CHECK_RETURN(taosAllocateQitem(sizeof(SRpcMsg), DEF_QITEM, 0, (void**)&pTemp));
  memcpy(pTemp, pMsg, sizeof(SRpcMsg));

  int64_t cidx = multiQ[0]->idx++;
  int32_t idx = cidx % (multiQ[0]->numOfThread);
  tDebug("taos request is sent , type:%s, contLen:%d, item:%p", TMSG_INFO(pMsg->msgType), pMsg->contLen, pTemp);
  int32_t code = taosWriteQitem(multiQ[0]->qhandle[idx], pTemp);
  if (code != 0) taosFreeQitem(pTemp);
  return code;
}
int32_t transSendResp(const SRpcMsg* pMsg) {
  SRpcMsg* pTemp;

  taosAllocateQitem(sizeof(SRpcMsg), DEF_QITEM, 0, (void**)&pTemp);
  memcpy(pTemp, pMsg, sizeof(SRpcMsg));

  int64_t cidx = multiQ[1]->idx++;
  int32_t idx = cidx % (multiQ[1]->numOfThread);
  tDebug("taos resp is sent to, type:%s, contLen:%d, item:%p", TMSG_INFO(pMsg->msgType), pMsg->contLen, pTemp);
  taosWriteQitem(multiQ[1]->qhandle[idx], pTemp);
  return 0;
}

int32_t transInit() {
  // init env
  int32_t code = taosThreadOnce(&transModuleInit, transInitEnv);
  if (code != 0) {
    code = TAOS_SYSTEM_ERROR(ERRNO);
  }
  return code;
}

int32_t transGetRefMgt() { return refMgt; }
int32_t transGetSvrRefMgt() { return svrRefMgt; }
int32_t transGetInstMgt() { return instMgt; }
int32_t transGetSyncMsgMgt() { return transSyncMsgMgt; }

void transCleanup() {
  // clean env
  transDestroyEnv();
  return;
}
int32_t transOpenRefMgt(int size, void (*func)(void*)) {
  /// add later
  return taosOpenRef(size, func);
}
void transCloseRefMgt(int32_t mgt) {
  // close ref
  taosCloseRef(mgt);
  return;
}
int64_t transAddExHandle(int32_t refMgt, void* p) {
  return taosAddRef(refMgt, p);
  // acquire extern handle
}
void transRemoveExHandle(int32_t refMgt, int64_t refId) {
  // acquire extern handle
  int32_t code = taosRemoveRef(refMgt, refId);
  return;
}

void* transAcquireExHandle(int32_t refMgt, int64_t refId) {
  // acquire extern handle
  return (void*)taosAcquireRef(refMgt, refId);
}

void transReleaseExHandle(int32_t refMgt, int64_t refId) {
  // release extern handle
  int32_t code = taosReleaseRef(refMgt, refId);
  return;
}
void transDestroyExHandle(void* handle) {
  if (handle == NULL) {
    return;
  }
  SExHandle* eh = handle;
  if (!QUEUE_IS_EMPTY(&eh->q)) {
    tDebug("handle %p mem leak", handle);
  }
  tDebug("free exhandle %p", handle);
  taosMemoryFree(handle);
  return;
}

void transDestroySyncMsg(void* msg) {
  if (msg == NULL) return;

  STransSyncMsg* pSyncMsg = msg;
  TAOS_UNUSED(tsem2_destroy(pSyncMsg->pSem));
  taosMemoryFree(pSyncMsg->pSem);
  transFreeMsg(pSyncMsg->pRsp->pCont);
  taosMemoryFree(pSyncMsg->pRsp);
  taosMemoryFree(pSyncMsg);
  return;
}

uint32_t subnetIpRang2Int(SIpV4Range* pRange) { return 0; }
int32_t  subnetInit(SubnetUtils* pUtils, SIpV4Range* pRange) { return 0; }
int32_t  subnetCheckIp(SubnetUtils* pUtils, uint32_t ip) { return 0; }

int32_t transUtilSIpRangeToStr(SIpV4Range* pRange, char* buf) { return 0; }

int32_t transUtilSWhiteListToStr(SIpWhiteList* pList, char** ppBuf) { return 0; }

int32_t transInitBuffer(SConnBuffer* buf) {
  buf->buf = taosMemoryCalloc(1, BUFFER_CAP);
  if (buf->buf == NULL) {
    return terrno;
  }

  buf->cap = BUFFER_CAP;
  buf->left = -1;
  buf->len = 0;
  buf->total = 0;
  buf->invalid = 0;
  buf->smallMsgStreak = 0;
  return 0;
}
void transDestroyBuffer(SConnBuffer* p) {
  taosMemoryFree(p->buf);
  p->buf = NULL;
}

int32_t transClearBuffer(SConnBuffer* buf) {
  SConnBuffer* p = buf;
  if (p->cap > BUFFER_CAP) {
    char* newBuf = taosMemoryRealloc(p->buf, BUFFER_CAP);
    if (newBuf == NULL) {
      return terrno;
    }
    p->buf = newBuf;
    p->cap = BUFFER_CAP;
  }
  p->left = -1;
  p->len = 0;
  p->total = 0;
  p->invalid = 0;
  p->smallMsgStreak = 0;
  return 0;
}

int32_t transDumpFromBufferEx(SConnBuffer* connBuf, char** buf, int8_t resetBuf, int32_t* len, bool* deferCrc) {
  if (deferCrc != NULL) *deferCrc = false;
  return transDumpFromBuffer(connBuf, buf, resetBuf, len);
}

int32_t transDumpFromBuffer(SConnBuffer* connBuf, char** buf, int8_t resetBuf, int32_t* len) {
  static const int HEADSIZE = sizeof(STransMsgHead);
  int32_t          code = 0;
  SConnBuffer*     p = connBuf;
  if (p->left != 0 || p->total <= 0) {
    return TSDB_CODE_INVALID_MSG;
  }
  int total = p->total;
  if (total >= HEADSIZE && !p->invalid) {
    *buf = taosMemoryCalloc(1, total);
    if (*buf == NULL) {
      return terrno;
    }
    memcpy(*buf, p->buf, total);
    if ((code = transResetBuffer(connBuf, resetBuf)) < 0) {
      return code;
    }
  } else {
    total = -1;
    code = TSDB_CODE_INVALID_MSG;
  }
  *len = total;
  return code;
}

int32_t transResetBuffer(SConnBuffer* connBuf, int8_t resetBuf) {
  SConnBuffer* p = connBuf;
  int          msgLen = p->total;
  if (msgLen > BUFFER_SHRINK_THRESHOLD) {
    p->smallMsgStreak = 0;
  } else if (p->cap > BUFFER_SHRINK_THRESHOLD && p->smallMsgStreak < BUFFER_SHRINK_SMALL_STREAK) {
    p->smallMsgStreak++;
  }
  if (p->total < p->len) {
    int left = p->len - p->total;
    memmove(p->buf, p->buf + p->total, left);
    p->left = -1;
    p->total = 0;
    p->len = left;
  } else if (p->total == p->len) {
    p->left = -1;
    p->total = 0;
    p->len = 0;
    if (p->cap > BUFFER_CAP) {
      if (resetBuf || (p->cap > BUFFER_SHRINK_THRESHOLD && p->smallMsgStreak >= BUFFER_SHRINK_SMALL_STREAK)) {
        char* newBuf = taosMemoryMalloc(BUFFER_CAP);
        if (newBuf != NULL) {
          transDiscardUnusedPages(p->buf, (size_t)p->cap);
          taosMemoryFree(p->buf);
          p->buf = newBuf;
          p->cap = BUFFER_CAP;
          p->smallMsgStreak = 0;
        } else if (resetBuf) {
          return terrno;
        }
      }
    }
  } else {
    tError("failed to reset buffer, total:%d, len:%d since %s", p->total, p->len, tstrerror(TSDB_CODE_INVALID_MSG));
    return TSDB_CODE_INVALID_MSG;
  }
  return 0;
}

int32_t transCreateReqEpsetFromUserEpset(const SEpSet* pEpset, SReqEpSet** pReqEpSet) {
  if (pEpset == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }

  if (pReqEpSet == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }

  int32_t    size = sizeof(SReqEpSet) + sizeof(SEp) * pEpset->numOfEps;
  SReqEpSet* pReq = (SReqEpSet*)taosMemoryCalloc(1, size);
  if (pReq == NULL) {
    return TSDB_CODE_OUT_OF_MEMORY;
  }
  memcpy((char*)pReq, (char*)pEpset, size);
  // clear previous; NULL out before validation so no dangling pointer on failure
  taosMemoryFree(*pReqEpSet);
  *pReqEpSet = NULL;

  if (transValidReqEpset(pReq) != TSDB_CODE_SUCCESS) {
    taosMemoryFree(pReq);
    return TSDB_CODE_INVALID_PARA;
  }

  *pReqEpSet = pReq;
  return TSDB_CODE_SUCCESS;
}

int32_t transCreateUserEpsetFromReqEpset(const SReqEpSet* pReqEpSet, SEpSet* pEpSet) {
  if (pReqEpSet == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  memcpy((char*)pEpSet, (char*)pReqEpSet, sizeof(SReqEpSet) + sizeof(SEp) * pReqEpSet->numOfEps);
  return TSDB_CODE_SUCCESS;
}

int32_t transValidReqEpset(SReqEpSet* pReqEpSet) {
  if (pReqEpSet == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  // Devon scan item 324: inUse must index inside the numOfEps-sized eps[] array (it used to be
  // bounded by TSDB_MAX_EP_NUM instead), and numOfEps must not exceed the SEpSet source array
  // (TSDB_MAX_REPLICA) the variable-length SReqEpSet is copied from.
  if (pReqEpSet->numOfEps <= 0 || pReqEpSet->numOfEps > TSDB_MAX_REPLICA || pReqEpSet->inUse < 0 ||
      pReqEpSet->inUse >= pReqEpSet->numOfEps) {
    return TSDB_CODE_INVALID_PARA;
  }
  return TSDB_CODE_SUCCESS;
}

#endif  // TD_ASTRA_RPC

int32_t transQueueInit(STransQueue* wq, void (*freeFunc)(void* arg)) {
  QUEUE_INIT(&wq->node);
  wq->freeFunc = (void (*)(void*))freeFunc;
  wq->size = 0;
  wq->inited = 1;
  return 0;
}
void transQueuePush(STransQueue* q, void* arg) {
  queue* node = arg;
  QUEUE_PUSH(&q->node, node);
  q->size++;
}
void* transQueuePop(STransQueue* q) {
  if (q->size == 0) return NULL;

  queue* head = QUEUE_HEAD(&q->node);
  QUEUE_REMOVE(head);
  q->size--;
  return head;
}
int32_t transQueueSize(STransQueue* q) { return q->size; }

void* transQueueGet(STransQueue* q, int idx) {
  if (q->size == 0) return NULL;

  while (idx-- > 0) {
    queue* node = QUEUE_NEXT(&q->node);
    if (node == &q->node) return NULL;
  }
  return NULL;
}

void transQueueRemoveByFilter(STransQueue* q, bool (*filter)(void* e, void* arg), void* arg, void* dst, int32_t size) {
  queue* d = dst;
  queue* node = QUEUE_NEXT(&q->node);
  while (node != &q->node) {
    queue* next = QUEUE_NEXT(node);
    if (filter && filter(node, arg)) {
      QUEUE_REMOVE(node);
      q->size--;
      QUEUE_PUSH(d, node);
      if (--size == 0) {
        break;
      }
    }
    node = next;
  }
}

void* tranQueueHead(STransQueue* q) {
  if (q->size == 0) return NULL;

  queue* head = QUEUE_HEAD(&q->node);
  return head;
}

void* transQueueRm(STransQueue* q, int i) {
  // if (queue->q == NULL || taosArrayGetSize(queue->q) == 0) {
  //   return NULL;
  // }
  // if (i >= taosArrayGetSize(queue->q)) {
  //   return NULL;
  // }
  // void* ptr = taosArrayGetP(queue->q, i);
  // taosArrayRemove(queue->q, i);
  // return ptr;
  return NULL;
}

void transQueueRemove(STransQueue* q, void* e) {
  if (q->size == 0) return;
  queue* node = e;
  QUEUE_REMOVE(node);
  q->size--;
}

bool transQueueEmpty(STransQueue* q) { return q->size == 0 ? true : false; }

void transQueueClear(STransQueue* q) {
  if (q->inited == 0) return;
  while (!QUEUE_IS_EMPTY(&q->node)) {
    queue* h = QUEUE_HEAD(&q->node);
    QUEUE_REMOVE(h);
    if (q->freeFunc != NULL) (q->freeFunc)(h);
    q->size--;
  }
}
void transQueueDestroy(STransQueue* q) { transQueueClear(q); }

void transPrintEpSet(SEpSet* pEpSet) {
  if (pEpSet == NULL) {
    tTrace("NULL epset");
    return;
  }
  char buf[512] = {0};
  int  len = snprintf(buf, sizeof(buf), "epset:{");
  for (int i = 0; i < pEpSet->numOfEps; i++) {
    if (i == pEpSet->numOfEps - 1) {
      len += snprintf(buf + len, sizeof(buf) - len, "%d. %s:%d", i, pEpSet->eps[i].fqdn, pEpSet->eps[i].port);
    } else {
      len += snprintf(buf + len, sizeof(buf) - len, "%d. %s:%d, ", i, pEpSet->eps[i].fqdn, pEpSet->eps[i].port);
    }
  }
  len += snprintf(buf + len, sizeof(buf) - len, "}");
  tTrace("%s, inUse:%d", buf, pEpSet->inUse);
}
bool transReqEpsetIsEqual(SReqEpSet* a, SReqEpSet* b) {
  if (a == NULL && b == NULL) {
    return true;
  } else if (a == NULL || b == NULL) {
    return false;
  }

  if (a->numOfEps != b->numOfEps || a->inUse != b->inUse) {
    return false;
  }
  for (int i = 0; i < a->numOfEps; i++) {
    int32_t l1 = strlen(a->eps[i].fqdn);
    int32_t l2 = strlen(b->eps[i].fqdn);
    if (l1 >= TSDB_FQDN_LEN || l2 >= TSDB_FQDN_LEN) {
      tWarn("get invalid epset, a:%s, b:%s", a->eps[i].fqdn, b->eps[i].fqdn);
      return false;
    }

    if (l1 != l2 || strncmp(a->eps[i].fqdn, b->eps[i].fqdn, l1) != 0 || a->eps[i].port != b->eps[i].port) {
      return false;
    }
  }
  return true;
}
bool transCompareReqAndUserEpset(SReqEpSet* a, SEpSet* b) {
  if (a->numOfEps != b->numOfEps) {
    return false;
  }
  for (int i = 0; i < a->numOfEps; i++) {
    if (strncmp(a->eps[i].fqdn, b->eps[i].fqdn, TSDB_FQDN_LEN) != 0 || a->eps[i].port != b->eps[i].port) {
      return false;
    }
  }
  return true;
}

int32_t transReloadTlsConfig(void* handle, int8_t type) {
  int32_t code = 0;

   
  if (type == TAOS_CONN_CLIENT) {
    code = transReloadClientTlsConfig(handle);
  } else if (type == TAOS_CONN_SERVER) {
    code = transReloadServerTlsConfig(handle);
  } else {
    code = TSDB_CODE_INVALID_PARA;
  }
  return code;
}
STrans* transInstAcquire(int64_t mgtId, int64_t instId) {
  STrans* ppInst = NULL;
  int32_t code = transCacheAcquireById(instId, &ppInst);
  if (code == TSDB_CODE_SUCCESS) {
    return ppInst;
  } else {
    return NULL;
  }
}

void transInstRelease(int64_t instId) { transCacheReleaseByRefId(instId); }
