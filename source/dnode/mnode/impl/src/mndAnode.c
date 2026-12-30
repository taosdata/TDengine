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

#define _DEFAULT_SOURCE
#include "os.h"
#include "tanalytics.h"
#include "ttypes.h"
#include "tjson.h"
#include "tglobal.h"
#include "tutil.h"
#include "mndAnode.h"
#include "mndPrivilege.h"
#include "mndShow.h"
#include "mndSync.h"
#include "mndTrans.h"
#include "thttp.h"
#include "ttimer.h"

#ifdef USE_ANALYTICS

#define TSDB_ANODE_VER_NUMBER   1
#define TSDB_ANODE_RESERVE_SIZE 64

#define MND_ANODE_STATUS_CACHE_TTL_MS    1000
#define MND_ANODE_FULL_REFRESH_PERIOD_MS 10000
#define MND_ANODE_ALGO_HTTP_TIMEOUT_MS   20000
#define MND_ANODES_STATUS_COL_IDX        2
#define MND_ANODES_FULL_STATUS_COL_IDX   3
#define MND_ANODES_FULL_NOTE_COL_IDX     4

// ins_anodes status cache. Caches both success and failure for one second so that multiple
// rows/pages within the same second reuse one synchronous HTTP probe (design 5.12.2).
typedef struct {
  int32_t id;
  int32_t code;
  int64_t fetchedMs;
  char    status[64];
} SAnodeStatusCacheEntry;

// ins_anodes_full used to refresh the algorithm list (an HTTP call) on the read path. The
// list is now refreshed asynchronously every MND_ANODE_FULL_REFRESH_PERIOD_MS: the timer
// only submits non-blocking HTTP GET requests through the transport HTTP event thread and
// the response is applied there. If the previous round is still in progress, the tick is
// skipped instead of queuing another refresh. SHOW only reads the in-memory algo list
// under the anode read latch.
typedef struct {
  SHashObj     *pStatusHash;
  TdThreadMutex mutex;
  TdThreadCond  cond;
  bool          syncInited;
  bool          inited;
  void         *tmrHandle;
  tmr_h         fullTimer;
  int8_t        stopping;
  int32_t       activeCallbacks;  // timer callbacks currently touching pMnode
  bool          refreshInFlight;  // a refresh round is in flight; protected by mutex
  bool          refreshBuilding;  // the timer callback is still issuing requests
  int32_t       pendingRequests;  // async HTTP requests awaiting a response
} SAnodeShowMgmt;

static SAnodeShowMgmt gAnodeShowMgmt = {0};

typedef struct {
  SMnode *pMnode;
  int32_t anodeId;
} SAnodeAlgoRefreshReq;

static void mndAnodeFullTimerCb(void *param, void *tmrId);
static void mndAnodeApplyModelStatus(SAnodeObj *pAnode, int32_t code, SAnodeObj *pAnodeObj);
static int32_t mndDecodeAlgoList(SJson *pJson, SAnodeObj *pObj);
static void mndFreeAnode(SAnodeObj *pObj);
static int32_t mndGetAnodeStatus(SAnodeObj *pObj, char *status, int32_t statusLen);
int32_t updateModelStatus(SAnodeObj *pAnode);

static int32_t mndAnodeShowCacheInit(void) {
  if (gAnodeShowMgmt.inited) return 0;

  // Initialize synchronization first: an allocation failure below must not leave
  // the retrieve path locking an uninitialized mutex.
  if (!gAnodeShowMgmt.syncInited) {
    if (taosThreadMutexInit(&gAnodeShowMgmt.mutex, NULL) != 0) return TSDB_CODE_FAILED;
    if (taosThreadCondInit(&gAnodeShowMgmt.cond, NULL) != 0) {
      (void)taosThreadMutexDestroy(&gAnodeShowMgmt.mutex);
      return TSDB_CODE_FAILED;
    }
    gAnodeShowMgmt.syncInited = true;
  }

  SHashObj *pHash = taosHashInit(64, taosGetDefaultHashFunction(TSDB_DATA_TYPE_INT), true, HASH_NO_LOCK);
  if (pHash == NULL) return terrno;

  (void)taosThreadMutexLock(&gAnodeShowMgmt.mutex);
  gAnodeShowMgmt.stopping = 0;
  gAnodeShowMgmt.refreshInFlight = false;
  gAnodeShowMgmt.refreshBuilding = false;
  gAnodeShowMgmt.pendingRequests = 0;
  gAnodeShowMgmt.pStatusHash = pHash;
  gAnodeShowMgmt.inited = true;
  (void)taosThreadMutexUnlock(&gAnodeShowMgmt.mutex);
  return 0;
}

static void mndAnodeShowCacheCleanup(void) {
  if (!gAnodeShowMgmt.inited) return;

  void *handle = NULL;
  tmr_h timer = NULL;
  (void)taosThreadMutexLock(&gAnodeShowMgmt.mutex);
  gAnodeShowMgmt.stopping = 1;
  handle = gAnodeShowMgmt.tmrHandle;
  timer = gAnodeShowMgmt.fullTimer;
  gAnodeShowMgmt.tmrHandle = NULL;
  gAnodeShowMgmt.fullTimer = NULL;
  (void)taosThreadMutexUnlock(&gAnodeShowMgmt.mutex);

  if (timer != NULL) {
    int32_t stopCode = taosTmrStop(timer);
    if (stopCode != 0) {
      mDebug("failed to stop anode full refresh timer since %s", tstrerror(stopCode));
    }
  }
  if (handle != NULL) taosTmrCleanUp(handle);

  (void)taosThreadMutexLock(&gAnodeShowMgmt.mutex);
  // taosTmrStop/CleanUp do not wait for an already-running callback, and in-flight HTTP
  // responses would otherwise keep using pMnode while the mnode is torn down. Callbacks
  // that observe stopping skip pMnode and only release their request bookkeeping.
  while (gAnodeShowMgmt.activeCallbacks > 0 || gAnodeShowMgmt.pendingRequests > 0) {
    (void)taosThreadCondWait(&gAnodeShowMgmt.cond, &gAnodeShowMgmt.mutex);
  }
  if (gAnodeShowMgmt.pStatusHash != NULL) {
    taosHashCleanup(gAnodeShowMgmt.pStatusHash);
    gAnodeShowMgmt.pStatusHash = NULL;
  }
  gAnodeShowMgmt.inited = false;
  (void)taosThreadMutexUnlock(&gAnodeShowMgmt.mutex);
}

static int32_t mndGetAnodeStatusCached(SAnodeObj *pObj, char *status, int32_t statusLen) {
  if (!gAnodeShowMgmt.inited || gAnodeShowMgmt.pStatusHash == NULL) {
    return mndGetAnodeStatus(pObj, status, statusLen);
  }

  int32_t id = pObj->id;
  int64_t now = taosGetTimestampMs();
  int32_t code = 0;

  (void)taosThreadMutexLock(&gAnodeShowMgmt.mutex);
  SAnodeStatusCacheEntry *p = taosHashGet(gAnodeShowMgmt.pStatusHash, &id, sizeof(id));
  if (p != NULL && now >= p->fetchedMs && now - p->fetchedMs < MND_ANODE_STATUS_CACHE_TTL_MS) {
    code = p->code;
    if (code == 0) {
      tstrncpy(status, p->status, statusLen);
    } else {
      terrno = code;  // keep the caller's error log meaningful on a cached failure
    }
    (void)taosThreadMutexUnlock(&gAnodeShowMgmt.mutex);
    return code;
  }
  (void)taosThreadMutexUnlock(&gAnodeShowMgmt.mutex);

  SAnodeStatusCacheEntry entry = {0};
  entry.id = id;
  entry.code = mndGetAnodeStatus(pObj, entry.status, sizeof(entry.status));
  entry.fetchedMs = taosGetTimestampMs();

  (void)taosThreadMutexLock(&gAnodeShowMgmt.mutex);
  int32_t cacheCode = taosHashPut(gAnodeShowMgmt.pStatusHash, &id, sizeof(id), &entry, sizeof(entry));
  (void)taosThreadMutexUnlock(&gAnodeShowMgmt.mutex);
  if (cacheCode != 0) {
    // The status itself was probed successfully; a failed cache insert only
    // costs the next caller another probe.
    mDebug("anode:%d, failed to cache show status since %s", id, tstrerror(cacheCode));
  }

  code = entry.code;
  if (code == 0) tstrncpy(status, entry.status, statusLen);
  return code;
}

// Mark one async algorithm-list refresh as finished and release the round when no request
// is left. Runs on the transport HTTP event thread (or from channel teardown).
static void mndAnodeRefreshDone(void) {
  (void)taosThreadMutexLock(&gAnodeShowMgmt.mutex);
  if (gAnodeShowMgmt.pendingRequests > 0) {
    gAnodeShowMgmt.pendingRequests--;
  }
  if (gAnodeShowMgmt.pendingRequests == 0 && !gAnodeShowMgmt.refreshBuilding) {
    gAnodeShowMgmt.refreshInFlight = false;
    (void)taosThreadCondSignal(&gAnodeShowMgmt.cond);
  }
  (void)taosThreadMutexUnlock(&gAnodeShowMgmt.mutex);
}

// Apply one asynchronous /list response, called on the transport HTTP event thread.
static void mndAnodeAlgoHttpGetCb(int32_t code, const char *pRsp, int32_t rspLen, void *param) {
  SAnodeAlgoRefreshReq *pReq = (SAnodeAlgoRefreshReq *)param;
  SMnode *pMnode = pReq != NULL ? pReq->pMnode : NULL;
  int32_t anodeId = pReq != NULL ? pReq->anodeId : 0;
  taosMemoryFree(pReq);

  SAnodeObj anodeObj = {.id = anodeId, .updateTime = taosGetTimestampMs()};
  if (code != 0) {
    // Keep the same error code the synchronous curl path reports so failed probes clear
    // the algorithm status the same way.
    code = TSDB_CODE_ANA_URL_CANT_ACCESS;
  } else if (pRsp == NULL || rspLen <= 0) {
    code = TSDB_CODE_ANA_URL_RSP_IS_NULL;
  } else {
    char *body = taosMemoryMalloc((size_t)rspLen + 1);
    if (body == NULL) {
      code = terrno != 0 ? terrno : TSDB_CODE_OUT_OF_MEMORY;
    } else {
      (void)memcpy(body, pRsp, (size_t)rspLen);
      body[rspLen] = '\0';
      SJson *pJson = tjsonParse(body);
      taosMemoryFree(body);
      if (pJson == NULL) {
        code = TSDB_CODE_INVALID_JSON_FORMAT;
      } else {
        code = mndDecodeAlgoList(pJson, &anodeObj);
        tjsonDelete(pJson);
      }
    }
  }

  (void)taosThreadMutexLock(&gAnodeShowMgmt.mutex);
  bool stopping = (gAnodeShowMgmt.stopping != 0);
  (void)taosThreadMutexUnlock(&gAnodeShowMgmt.mutex);

  if (!stopping && pMnode != NULL && pMnode->pSdb != NULL) {
    int32_t key = anodeId;
    SAnodeObj *pAnode = sdbAcquire(pMnode->pSdb, SDB_ANODE, &key);
    if (pAnode != NULL) {
      mndAnodeApplyModelStatus(pAnode, code, &anodeObj);
      sdbRelease(pMnode->pSdb, pAnode);
    } else {
      mDebug("anode:%d, background algorithm refresh skipped since anode no longer exists", anodeId);
    }
  }
  if (code != 0) {
    mDebug("anode:%d, background algorithm refresh failed since %s", anodeId, tstrerror(code));
  }

  mndFreeAnode(&anodeObj);
  mndAnodeRefreshDone();
}

// Submit one non-blocking HTTP GET per anode. Runs on the timer callback thread; the
// responses are applied later on the transport HTTP event thread.
static void mndAnodeAsyncRefreshAll(SMnode *pMnode) {
  SSdb      *pSdb = pMnode->pSdb;
  void      *pIter = NULL;
  SAnodeObj *pObj = NULL;

  while (1) {
    pIter = sdbFetch(pSdb, SDB_ANODE, pIter, (void **)&pObj);
    if (pIter == NULL) break;

    int32_t anodeId = pObj->id;
    char    anodeUrl[TSDB_ANALYTIC_ANODE_URL_LEN + 1] = {0};
    int32_t urlLen = (pObj->url != NULL) ? snprintf(anodeUrl, sizeof(anodeUrl), "%s/list", pObj->url) : -1;
    sdbRelease(pSdb, pObj);
    pObj = NULL;

    if (urlLen <= 0 || urlLen >= (int32_t)sizeof(anodeUrl)) {
      mDebug("anode:%d, background algorithm refresh skipped since url is invalid", anodeId);
      continue;
    }

    SAnodeAlgoRefreshReq *pReq = taosMemoryCalloc(1, sizeof(SAnodeAlgoRefreshReq));
    if (pReq == NULL) {
      mDebug("anode:%d, failed to allocate algorithm refresh request since %s", anodeId, tstrerror(terrno));
      continue;
    }
    pReq->pMnode = pMnode;
    pReq->anodeId = anodeId;

    (void)taosThreadMutexLock(&gAnodeShowMgmt.mutex);
    gAnodeShowMgmt.pendingRequests++;
    (void)taosThreadMutexUnlock(&gAnodeShowMgmt.mutex);

    int32_t code = taosSendAsyncHttpGet(anodeUrl, MND_ANODE_ALGO_HTTP_TIMEOUT_MS, tsAnodeAllowInternalUrl,
                                        mndAnodeAlgoHttpGetCb, pReq);
    if (code != 0) {
      mDebug("anode:%d, failed to send algorithm refresh request since %s", anodeId, tstrerror(code));
      taosMemoryFree(pReq);
      (void)taosThreadMutexLock(&gAnodeShowMgmt.mutex);
      if (gAnodeShowMgmt.pendingRequests > 0) {
        gAnodeShowMgmt.pendingRequests--;
      }
      (void)taosThreadMutexUnlock(&gAnodeShowMgmt.mutex);
    }
  }
}

static void mndAnodeFullTimerCb(void *param, void *tmrId) {
  SMnode *pMnode = (SMnode *)param;

  (void)taosThreadMutexLock(&gAnodeShowMgmt.mutex);
  if (gAnodeShowMgmt.stopping) {
    (void)taosThreadMutexUnlock(&gAnodeShowMgmt.mutex);
    return;
  }
  // Registered before touching pMnode: cleanup waits for this to drop to zero
  // before letting the mnode be torn down.
  gAnodeShowMgmt.activeCallbacks++;
  (void)taosThreadMutexUnlock(&gAnodeShowMgmt.mutex);

  // Only the leader serves SHOW ANODES FULL; followers must not probe the anodes.
  bool leader = mndIsLeader(pMnode);
  bool start = false;
  bool skip = false;

  (void)taosThreadMutexLock(&gAnodeShowMgmt.mutex);
  if (!gAnodeShowMgmt.stopping && leader) {
    if (gAnodeShowMgmt.refreshInFlight) {
      skip = true;
    } else {
      gAnodeShowMgmt.refreshInFlight = true;
      gAnodeShowMgmt.refreshBuilding = true;
      start = true;
    }
  }
  (void)taosThreadMutexUnlock(&gAnodeShowMgmt.mutex);

  if (skip) {
    mDebug("anode algorithm background refresh still in progress, skip this round");
  }
  if (start) {
    mndAnodeAsyncRefreshAll(pMnode);
    (void)taosThreadMutexLock(&gAnodeShowMgmt.mutex);
    gAnodeShowMgmt.refreshBuilding = false;
    if (gAnodeShowMgmt.pendingRequests == 0) {
      gAnodeShowMgmt.refreshInFlight = false;
    }
    (void)taosThreadCondSignal(&gAnodeShowMgmt.cond);
    (void)taosThreadMutexUnlock(&gAnodeShowMgmt.mutex);
  }

  (void)taosThreadMutexLock(&gAnodeShowMgmt.mutex);
  gAnodeShowMgmt.activeCallbacks--;
  if (gAnodeShowMgmt.activeCallbacks == 0) {
    (void)taosThreadCondSignal(&gAnodeShowMgmt.cond);
  }
  if (!gAnodeShowMgmt.stopping && gAnodeShowMgmt.tmrHandle != NULL) {
    int32_t resetCode = taosTmrReset(mndAnodeFullTimerCb, MND_ANODE_FULL_REFRESH_PERIOD_MS, pMnode,
                                     gAnodeShowMgmt.tmrHandle, &gAnodeShowMgmt.fullTimer);
    if (resetCode != 0 || gAnodeShowMgmt.fullTimer == NULL) {
      mDebug("anode full algorithm refresh timer could not be rescheduled since %s, code:%d",
             tstrerror(resetCode), resetCode);
      gAnodeShowMgmt.tmrHandle = NULL;
    }
  }
  (void)taosThreadMutexUnlock(&gAnodeShowMgmt.mutex);
}

static int32_t mndAnodeShowMgmtInit(SMnode *pMnode) {
  int32_t code = mndAnodeShowCacheInit();
  if (code != 0) return code;
  if (gAnodeShowMgmt.tmrHandle != NULL) return 0;  // already started

  gAnodeShowMgmt.tmrHandle = taosTmrInit(16, 100, MND_ANODE_FULL_REFRESH_PERIOD_MS, "mnd-anode-full");
  if (gAnodeShowMgmt.tmrHandle != NULL) {
    gAnodeShowMgmt.fullTimer =
        taosTmrStart(mndAnodeFullTimerCb, MND_ANODE_FULL_REFRESH_PERIOD_MS, pMnode, gAnodeShowMgmt.tmrHandle);
    if (gAnodeShowMgmt.fullTimer == NULL) {
      taosTmrCleanUp(gAnodeShowMgmt.tmrHandle);
      gAnodeShowMgmt.tmrHandle = NULL;
    }
  } else {
    mDebug("anode full algorithm refresh timer unavailable, falling back to read-path refresh");
  }
  return 0;
}

static SSdbRaw *mndAnodeActionEncode(SAnodeObj *pObj);
static SSdbRow *mndAnodeActionDecode(SSdbRaw *pRaw);
static int32_t  mndAnodeActionInsert(SSdb *pSdb, SAnodeObj *pObj);
static int32_t  mndAnodeActionUpdate(SSdb *pSdb, SAnodeObj *pOld, SAnodeObj *pNew);
static int32_t  mndAnodeActionDelete(SSdb *pSdb, SAnodeObj *pObj);
static int32_t  mndProcessCreateAnodeReq(SRpcMsg *pReq);
static int32_t  mndProcessUpdateAnodeReq(SRpcMsg *pReq);
static int32_t  mndProcessDropAnodeReq(SRpcMsg *pReq);
static int32_t  mndProcessAnalAlgoReq(SRpcMsg *pReq);
static int32_t  mndRetrieveAnodes(SRpcMsg *pReq, SShowObj *pShow, SSDataBlock *pBlock, int32_t rows);
static void     mndCancelGetNextAnode(SMnode *pMnode, void *pIter);
static int32_t  mndRetrieveAnodesFull(SRpcMsg *pReq, SShowObj *pShow, SSDataBlock *pBlock, int32_t rows);
static void     mndCancelGetNextAnodeFull(SMnode *pMnode, void *pIter);
static int32_t  mndGetAnodeAlgoList(const char *url, SAnodeObj *pObj);
static int32_t  mndGetAnodeStatus(SAnodeObj *pObj, char *status, int32_t statusLen);

int32_t mndInitAnode(SMnode *pMnode) {
  SSdbTable table = {
      .sdbType = SDB_ANODE,
      .keyType = SDB_KEY_INT32,
      .encodeFp = (SdbEncodeFp)mndAnodeActionEncode,
      .decodeFp = (SdbDecodeFp)mndAnodeActionDecode,
      .insertFp = (SdbInsertFp)mndAnodeActionInsert,
      .updateFp = (SdbUpdateFp)mndAnodeActionUpdate,
      .deleteFp = (SdbDeleteFp)mndAnodeActionDelete,
  };

  mndSetMsgHandle(pMnode, TDMT_MND_CREATE_ANODE, mndProcessCreateAnodeReq);
  mndSetMsgHandle(pMnode, TDMT_MND_UPDATE_ANODE, mndProcessUpdateAnodeReq);
  mndSetMsgHandle(pMnode, TDMT_MND_DROP_ANODE, mndProcessDropAnodeReq);
  mndSetMsgHandle(pMnode, TDMT_MND_RETRIEVE_ANAL_ALGO, mndProcessAnalAlgoReq);

  mndAddShowRetrieveHandle(pMnode, TSDB_MGMT_TABLE_ANODE, mndRetrieveAnodes);
  mndAddShowFreeIterHandle(pMnode, TSDB_MGMT_TABLE_ANODE, mndCancelGetNextAnode);
  mndAddShowRetrieveHandle(pMnode, TSDB_MGMT_TABLE_ANODE_FULL, mndRetrieveAnodesFull);
  mndAddShowFreeIterHandle(pMnode, TSDB_MGMT_TABLE_ANODE_FULL, mndCancelGetNextAnodeFull);

  int32_t code = sdbSetTable(pMnode->pSdb, table);
  if (code != 0) return code;

  code = mndAnodeShowMgmtInit(pMnode);
  if (code != 0) {
    // A cache/timer failure must not prevent the mnode from starting; the show paths fall
    // back to their previous behavior when the cache or timer is unavailable.
    mDebug("failed to initialize anode show management since %s", tstrerror(code));
    terrno = 0;
  }
  return 0;
}

void mndCleanupAnode(SMnode *pMnode) { mndAnodeShowCacheCleanup(); }

SAnodeObj *mndAcquireAnode(SMnode *pMnode, int32_t anodeId) {
  SAnodeObj *pObj = sdbAcquire(pMnode->pSdb, SDB_ANODE, &anodeId);
  if (pObj == NULL && terrno == TSDB_CODE_SDB_OBJ_NOT_THERE) {
    terrno = TSDB_CODE_MND_ANODE_NOT_EXIST;
  }
  return pObj;
}

void mndReleaseAnode(SMnode *pMnode, SAnodeObj *pObj) {
  SSdb *pSdb = pMnode->pSdb;
  sdbRelease(pSdb, pObj);
}

static SSdbRaw *mndAnodeActionEncode(SAnodeObj *pObj) {
  int32_t code = 0;
  int32_t lino = 0;
  terrno = TSDB_CODE_OUT_OF_MEMORY;

  int32_t rawDataLen = sizeof(SAnodeObj) + TSDB_ANODE_RESERVE_SIZE + pObj->urlLen;
  for (int32_t t = 0; t < pObj->numOfAlgos; ++t) {
    SArray *algos = pObj->algos[t];
    for (int32_t a = 0; a < (int32_t)taosArrayGetSize(algos); ++a) {
      SAnodeAlgo *algo = taosArrayGet(algos, a);
      rawDataLen += (2 * sizeof(int32_t) + algo->nameLen);
    }
    rawDataLen += sizeof(int32_t);
  }

  SSdbRaw *pRaw = sdbAllocRaw(SDB_ANODE, TSDB_ANODE_VER_NUMBER, rawDataLen);
  if (pRaw == NULL) goto _OVER;

  int32_t dataPos = 0;
  SDB_SET_INT32(pRaw, dataPos, pObj->id, _OVER)
  SDB_SET_INT64(pRaw, dataPos, pObj->createdTime, _OVER)
  SDB_SET_INT64(pRaw, dataPos, pObj->updateTime, _OVER)
  SDB_SET_INT32(pRaw, dataPos, pObj->version, _OVER)
  SDB_SET_INT32(pRaw, dataPos, pObj->urlLen, _OVER)
  SDB_SET_BINARY(pRaw, dataPos, pObj->url, pObj->urlLen, _OVER)
  SDB_SET_INT32(pRaw, dataPos, pObj->numOfAlgos, _OVER)
  for (int32_t i = 0; i < pObj->numOfAlgos; ++i) {
    SArray *algos = pObj->algos[i];
    SDB_SET_INT32(pRaw, dataPos, (int32_t)taosArrayGetSize(algos), _OVER)
    for (int32_t j = 0; j < (int32_t)taosArrayGetSize(algos); ++j) {
      SAnodeAlgo *algo = taosArrayGet(algos, j);
      SDB_SET_INT32(pRaw, dataPos, algo->nameLen, _OVER)
      SDB_SET_BINARY(pRaw, dataPos, algo->name, algo->nameLen, _OVER)
      SDB_SET_INT32(pRaw, dataPos, 0, _OVER)  // reserved
    }
  }

  SDB_SET_RESERVE(pRaw, dataPos, TSDB_ANODE_RESERVE_SIZE, _OVER)

  terrno = 0;

_OVER:
  if (terrno != 0) {
    mError("anode:%d, failed to encode to raw:%p since %s", pObj->id, pRaw, terrstr());
    sdbFreeRaw(pRaw);
    return NULL;
  }

  mTrace("anode:%d, encode to raw:%p, row:%p", pObj->id, pRaw, pObj);
  return pRaw;
}

static SSdbRow *mndAnodeActionDecode(SSdbRaw *pRaw) {
  int32_t code = 0;
  int32_t lino = 0;
  terrno = TSDB_CODE_OUT_OF_MEMORY;
  SSdbRow   *pRow = NULL;
  SAnodeObj *pObj = NULL;

  int8_t sver = 0;
  if (sdbGetRawSoftVer(pRaw, &sver) != 0) goto _OVER;

  if (sver != TSDB_ANODE_VER_NUMBER) {
    terrno = TSDB_CODE_SDB_INVALID_DATA_VER;
    goto _OVER;
  }

  pRow = sdbAllocRow(sizeof(SAnodeObj));
  if (pRow == NULL) goto _OVER;

  pObj = sdbGetRowObj(pRow);
  if (pObj == NULL) goto _OVER;

  int32_t dataPos = 0;
  SDB_GET_INT32(pRaw, dataPos, &pObj->id, _OVER)
  SDB_GET_INT64(pRaw, dataPos, &pObj->createdTime, _OVER)
  SDB_GET_INT64(pRaw, dataPos, &pObj->updateTime, _OVER)
  SDB_GET_INT32(pRaw, dataPos, &pObj->version, _OVER)
  SDB_GET_INT32(pRaw, dataPos, &pObj->urlLen, _OVER)

  if (pObj->urlLen > 0) {
    pObj->url = taosMemoryCalloc(pObj->urlLen, 1);
    if (pObj->url == NULL) goto _OVER;
    SDB_GET_BINARY(pRaw, dataPos, pObj->url, pObj->urlLen, _OVER)
  }

  SDB_GET_INT32(pRaw, dataPos, &pObj->numOfAlgos, _OVER)
  if (pObj->numOfAlgos > 0) {
    pObj->algos = taosMemoryCalloc(pObj->numOfAlgos, sizeof(SArray *));
    if (pObj->algos == NULL) {
      goto _OVER;
    }
  }

  for (int32_t i = 0; i < pObj->numOfAlgos; ++i) {
    int32_t numOfAlgos = 0;
    SDB_GET_INT32(pRaw, dataPos, &numOfAlgos, _OVER)

    pObj->algos[i] = taosArrayInit(2, sizeof(SAnodeAlgo));
    if (pObj->algos[i] == NULL) goto _OVER;

    for (int32_t j = 0; j < numOfAlgos; ++j) {
      SAnodeAlgo algoObj = {0};
      int32_t    reserved = 0;

      SDB_GET_INT32(pRaw, dataPos, &algoObj.nameLen, _OVER)
      if (algoObj.nameLen > 0) {
        algoObj.name = taosMemoryCalloc(algoObj.nameLen, 1);
        if (algoObj.name == NULL) goto _OVER;
      }

      SDB_GET_BINARY(pRaw, dataPos, algoObj.name, algoObj.nameLen, _OVER)
      SDB_GET_INT32(pRaw, dataPos, &reserved, _OVER);

      if (taosArrayPush(pObj->algos[i], &algoObj) == NULL) goto _OVER;
    }
  }

  SDB_GET_RESERVE(pRaw, dataPos, TSDB_ANODE_RESERVE_SIZE, _OVER)

  terrno = 0;

_OVER:
  if (terrno != 0) {
    mError("anode:%d, failed to decode from raw:%p since %s", pObj == NULL ? 0 : pObj->id, pRaw, terrstr());
    if (pObj != NULL) {
      taosMemoryFreeClear(pObj->url);
    }
    taosMemoryFreeClear(pRow);
    return NULL;
  }

  mTrace("anode:%d, decode from raw:%p, row:%p", pObj->id, pRaw, pObj);
  return pRow;
}

static void mndFreeAnode(SAnodeObj *pObj) {
  taosMemoryFreeClear(pObj->url);
  for (int32_t i = 0; i < pObj->numOfAlgos; ++i) {
    SArray *algos = pObj->algos[i];
    if (algos == NULL) {
      continue;
    }

    for (int32_t j = 0; j < (int32_t)taosArrayGetSize(algos); ++j) {
      SAnodeAlgo *algo = taosArrayGet(algos, j);
      taosMemoryFreeClear(algo->name);
      taosMemoryFreeClear(algo->pStatus);
      taosMemoryFreeClear(algo->pNote);
    }
    taosArrayDestroy(algos);
  }

  taosMemoryFreeClear(pObj->algos);
}

static int32_t mndAnodeActionInsert(SSdb *pSdb, SAnodeObj *pObj) {
  mTrace("anode:%d, perform insert action, row:%p", pObj->id, pObj);
  return 0;
}

static int32_t mndAnodeActionDelete(SSdb *pSdb, SAnodeObj *pObj) {
  mTrace("anode:%d, perform delete action, row:%p", pObj->id, pObj);
  mndFreeAnode(pObj);
  return 0;
}

static int32_t mndAnodeActionUpdate(SSdb *pSdb, SAnodeObj *pOld, SAnodeObj *pNew) {
  mTrace("anode:%d, perform update action, old row:%p new row:%p", pOld->id, pOld, pNew);

  taosWLockLatch(&pOld->lock);
  int32_t numOfAlgos = pNew->numOfAlgos;
  void   *algos = pNew->algos;
  pNew->numOfAlgos = pOld->numOfAlgos;
  pNew->algos = pOld->algos;
  pOld->numOfAlgos = numOfAlgos;
  pOld->algos = algos;
  pOld->updateTime = pNew->updateTime;
  pOld->version = pNew->version;
  taosWUnLockLatch(&pOld->lock);
  return 0;
}

static int32_t mndSetCreateAnodeRedoLogs(STrans *pTrans, SAnodeObj *pObj) {
  int32_t  code = 0;
  SSdbRaw *pRedoRaw = mndAnodeActionEncode(pObj);
  if (pRedoRaw == NULL) {
    code = TSDB_CODE_MND_RETURN_VALUE_NULL;
    if (terrno != 0) code = terrno;
    TAOS_RETURN(code);
  }
  TAOS_CHECK_RETURN(mndTransAppendRedolog(pTrans, pRedoRaw));
  TAOS_CHECK_RETURN(sdbSetRawStatus(pRedoRaw, SDB_STATUS_CREATING));
  TAOS_RETURN(code);
}

static int32_t mndSetCreateAnodeUndoLogs(STrans *pTrans, SAnodeObj *pObj) {
  int32_t  code = 0;
  SSdbRaw *pUndoRaw = mndAnodeActionEncode(pObj);
  if (pUndoRaw == NULL) {
    code = TSDB_CODE_MND_RETURN_VALUE_NULL;
    if (terrno != 0) code = terrno;
    TAOS_RETURN(code);
  }
  TAOS_CHECK_RETURN(mndTransAppendUndolog(pTrans, pUndoRaw));
  TAOS_CHECK_RETURN(sdbSetRawStatus(pUndoRaw, SDB_STATUS_DROPPED));
  TAOS_RETURN(code);
}

static int32_t mndSetCreateAnodeCommitLogs(STrans *pTrans, SAnodeObj *pObj) {
  int32_t  code = 0;
  SSdbRaw *pCommitRaw = mndAnodeActionEncode(pObj);
  if (pCommitRaw == NULL) {
    code = TSDB_CODE_MND_RETURN_VALUE_NULL;
    if (terrno != 0) code = terrno;
    TAOS_RETURN(code);
  }
  TAOS_CHECK_RETURN(mndTransAppendCommitlog(pTrans, pCommitRaw));
  TAOS_CHECK_RETURN(sdbSetRawStatus(pCommitRaw, SDB_STATUS_READY));
  TAOS_RETURN(code);
}

static int32_t mndCreateAnode(SMnode *pMnode, SRpcMsg *pReq, SMCreateAnodeReq *pCreate) {
  int32_t code = -1;
  STrans *pTrans = NULL;

  SAnodeObj anodeObj = {0};
  anodeObj.id = sdbGetMaxId(pMnode->pSdb, SDB_ANODE);
  anodeObj.createdTime = taosGetTimestampMs();
  anodeObj.updateTime = anodeObj.createdTime;
  anodeObj.version = 0;
  anodeObj.urlLen = pCreate->urlLen;
  if (anodeObj.urlLen > TSDB_ANALYTIC_ANODE_URL_LEN) {
    code = TSDB_CODE_MND_ANODE_TOO_LONG_URL;
    goto _OVER;
  }

  anodeObj.url = taosMemoryCalloc(1, pCreate->urlLen);
  if (anodeObj.url == NULL) goto _OVER;
  (void)memcpy(anodeObj.url, pCreate->url, pCreate->urlLen);

  if (strncasecmp(anodeObj.url, "http://", 7) != 0 && strncasecmp(anodeObj.url, "https://", 8) != 0) {
    code = TSDB_CODE_MND_ANODE_INVALID_PROTOCOL;
    goto _OVER;
  }

  if (!tsAnodeAllowInternalUrl && taosIsPrivateUrl(anodeObj.url)) {
    code = TSDB_CODE_MND_ANODE_BLOCKED_URL;
    goto _OVER;
  }

  code = mndGetAnodeAlgoList(anodeObj.url, &anodeObj);
  if (code != 0) goto _OVER;

  pTrans = mndTransCreate(pMnode, TRN_POLICY_ROLLBACK, TRN_CONFLICT_NOTHING, pReq, "create-anode");
  if (pTrans == NULL) {
    code = TSDB_CODE_MND_RETURN_VALUE_NULL;
    if (terrno != 0) code = terrno;
    goto _OVER;
  }
  mndTransSetSerial(pTrans);

  mInfo("trans:%d, used to create anode:%s as anode:%d", pTrans->id, pCreate->url, anodeObj.id);

  TAOS_CHECK_GOTO(mndSetCreateAnodeRedoLogs(pTrans, &anodeObj), NULL, _OVER);
  TAOS_CHECK_GOTO(mndSetCreateAnodeUndoLogs(pTrans, &anodeObj), NULL, _OVER);
  TAOS_CHECK_GOTO(mndSetCreateAnodeCommitLogs(pTrans, &anodeObj), NULL, _OVER);
  TAOS_CHECK_GOTO(mndTransPrepare(pMnode, pTrans), NULL, _OVER);

  code = 0;

_OVER:
  mndFreeAnode(&anodeObj);
  mndTransDrop(pTrans);
  TAOS_RETURN(code);
}

static SAnodeObj *mndAcquireAnodeByURL(SMnode *pMnode, char *url) {
  SSdb *pSdb = pMnode->pSdb;

  void *pIter = NULL;
  while (1) {
    SAnodeObj *pAnode = NULL;
    pIter = sdbFetch(pSdb, SDB_ANODE, pIter, (void **)&pAnode);
    if (pIter == NULL) break;

    if (strcasecmp(url, pAnode->url) == 0) {
      sdbCancelFetch(pSdb, pIter);
      return pAnode;
    }

    sdbRelease(pSdb, pAnode);
  }

  terrno = TSDB_CODE_MND_ANODE_NOT_EXIST;
  return NULL;
}

static int32_t mndProcessCreateAnodeReq(SRpcMsg *pReq) {
  SMnode          *pMnode = pReq->info.node;
  int32_t          code = -1;
  SAnodeObj       *pObj = NULL;
  SMCreateAnodeReq createReq = {0};

  // Only the anode count limit applies: an expired license must not block deploying TDgpt.
  if ((code = grantCheck(TSDB_GRANT_TD_GPT_NUM)) != TSDB_CODE_SUCCESS) {
    mError("failed to create anode, code:%s", tstrerror(code));
    goto _OVER;
  }

  TAOS_CHECK_GOTO(tDeserializeSMCreateAnodeReq(pReq->pCont, pReq->contLen, &createReq), NULL, _OVER);

  mInfo("anode:%s, start to create", createReq.url);
  TAOS_CHECK_GOTO(mndCheckOperPrivilege(pMnode, RPC_MSG_USER(pReq), RPC_MSG_TOKEN(pReq), MND_OPER_CREATE_ANODE), NULL, _OVER);

  pObj = mndAcquireAnodeByURL(pMnode, createReq.url);
  if (pObj != NULL) {
    code = TSDB_CODE_MND_ANODE_ALREADY_EXIST;
    goto _OVER;
  }

  code = mndCreateAnode(pMnode, pReq, &createReq);
  if (code == 0) code = TSDB_CODE_ACTION_IN_PROGRESS;

_OVER:
  if (code != 0 && code != TSDB_CODE_ACTION_IN_PROGRESS) {
    mError("anode:%s, failed to create since %s", createReq.url, tstrerror(code));
  }

  mndReleaseAnode(pMnode, pObj);
  tFreeSMCreateAnodeReq(&createReq);
  TAOS_RETURN(code);
}

static int32_t mndUpdateAnode(SMnode *pMnode, SAnodeObj *pAnode, SRpcMsg *pReq) {
  mInfo("anode:%d, start to update", pAnode->id);
  int32_t   code = -1;
  STrans   *pTrans = NULL;
  SAnodeObj anodeObj = {0};
  anodeObj.id = pAnode->id;
  anodeObj.updateTime = taosGetTimestampMs();

  code = mndGetAnodeAlgoList(pAnode->url, &anodeObj);
  if (code != 0) goto _OVER;

  pTrans = mndTransCreate(pMnode, TRN_POLICY_ROLLBACK, TRN_CONFLICT_NOTHING, pReq, "update-anode");
  if (pTrans == NULL) {
    code = TSDB_CODE_MND_RETURN_VALUE_NULL;
    if (terrno != 0) code = terrno;
    goto _OVER;
  }
  mInfo("trans:%d, used to update anode:%d", pTrans->id, anodeObj.id);

  TAOS_CHECK_GOTO(mndSetCreateAnodeCommitLogs(pTrans, &anodeObj), NULL, _OVER);
  TAOS_CHECK_GOTO(mndTransPrepare(pMnode, pTrans), NULL, _OVER);
  code = 0;

_OVER:
  mndFreeAnode(&anodeObj);
  mndTransDrop(pTrans);
  TAOS_RETURN(code);
}

static int32_t mndUpdateAllAnodes(SMnode *pMnode, SRpcMsg *pReq) {
  mInfo("update all anodes");
  SSdb   *pSdb = pMnode->pSdb;
  int32_t code = 0;
  int32_t rows = 0;
  int32_t numOfRows = sdbGetSize(pSdb, SDB_ANODE);

  void *pIter = NULL;
  while (1) {
    SAnodeObj *pObj = NULL;
    ESdbStatus objStatus = 0;
    pIter = sdbFetchAll(pSdb, SDB_ANODE, pIter, (void **)&pObj, &objStatus, true);
    if (pIter == NULL) break;

    rows++;
    void *transReq = NULL;
    if (rows == numOfRows) transReq = pReq;
    code = mndUpdateAnode(pMnode, pObj, transReq);
    sdbRelease(pSdb, pObj);

    if (code != 0) break;
  }

  if (code == 0 && rows == numOfRows) {
    code = TSDB_CODE_ACTION_IN_PROGRESS;
  }

  return code;
}

static int32_t mndProcessUpdateAnodeReq(SRpcMsg *pReq) {
  SMnode          *pMnode = pReq->info.node;
  int32_t          code = -1;
  SAnodeObj       *pObj = NULL;
  SMUpdateAnodeReq updateReq = {0};

  TAOS_CHECK_GOTO(tDeserializeSMUpdateAnodeReq(pReq->pCont, pReq->contLen, &updateReq), NULL, _OVER);
  TAOS_CHECK_GOTO(mndCheckOperPrivilege(pMnode, RPC_MSG_USER(pReq), RPC_MSG_TOKEN(pReq), MND_OPER_UPDATE_ANODE), NULL, _OVER);

  if (updateReq.anodeId == -1) {
    code = mndUpdateAllAnodes(pMnode, pReq);
  } else {
    pObj = mndAcquireAnode(pMnode, updateReq.anodeId);
    if (pObj == NULL) {
      code = TSDB_CODE_MND_ANODE_NOT_EXIST;
      goto _OVER;
    }
    code = mndUpdateAnode(pMnode, pObj, pReq);
    if (code == 0) code = TSDB_CODE_ACTION_IN_PROGRESS;
  }

_OVER:
  if (code != 0 && code != TSDB_CODE_ACTION_IN_PROGRESS) {
    if (updateReq.anodeId != -1) {
      mError("anode:%d, failed to update since %s", updateReq.anodeId, tstrerror(code));
    }
  }

  mndReleaseAnode(pMnode, pObj);
  tFreeSMUpdateAnodeReq(&updateReq);
  TAOS_RETURN(code);
}

static int32_t mndSetDropAnodeRedoLogs(STrans *pTrans, SAnodeObj *pObj) {
  int32_t  code = 0;
  SSdbRaw *pRedoRaw = mndAnodeActionEncode(pObj);
  if (pRedoRaw == NULL) {
    code = terrno;
    return code;
  }

  TAOS_CHECK_RETURN(mndTransAppendRedolog(pTrans, pRedoRaw));
  TAOS_CHECK_RETURN(sdbSetRawStatus(pRedoRaw, SDB_STATUS_DROPPING));

  return code;
}

static int32_t mndSetDropAnodeCommitLogs(STrans *pTrans, SAnodeObj *pObj) {
  int32_t  code = 0;
  SSdbRaw *pCommitRaw = mndAnodeActionEncode(pObj);
  if (pCommitRaw == NULL) {
    code = terrno;
    return code;
  }

  TAOS_CHECK_RETURN(mndTransAppendCommitlog(pTrans, pCommitRaw));
  TAOS_CHECK_RETURN(sdbSetRawStatus(pCommitRaw, SDB_STATUS_DROPPED));
  TAOS_RETURN(code);
}

static int32_t mndSetDropAnodeInfoToTrans(SMnode *pMnode, STrans *pTrans, SAnodeObj *pObj, bool force) {
  if (pObj == NULL) return 0;
  TAOS_CHECK_RETURN(mndSetDropAnodeRedoLogs(pTrans, pObj));
  TAOS_CHECK_RETURN(mndSetDropAnodeCommitLogs(pTrans, pObj));
  return 0;
}

static int32_t mndDropAnode(SMnode *pMnode, SRpcMsg *pReq, SAnodeObj *pObj) {
  int32_t code = 0;
  int32_t lino = 0;

  STrans *pTrans = mndTransCreate(pMnode, TRN_POLICY_RETRY, TRN_CONFLICT_NOTHING, pReq, "drop-anode");
  TSDB_CHECK_NULL(pTrans, code, lino, _OVER, terrno);

  mndTransSetSerial(pTrans);
  mInfo("trans:%d, to drop anode:%d", pTrans->id, pObj->id);

  code = mndSetDropAnodeInfoToTrans(pMnode, pTrans, pObj, false);
  mndReleaseAnode(pMnode, pObj);

  TSDB_CHECK_CODE(code, lino, _OVER);

  code = mndTransPrepare(pMnode, pTrans);

_OVER:
  mndTransDrop(pTrans);
  return code;
}

static int32_t mndProcessDropAnodeReq(SRpcMsg *pReq) {
  SMnode        *pMnode = pReq->info.node;
  int32_t        code = -1;
  SAnodeObj     *pObj = NULL;
  SMDropAnodeReq dropReq = {0};

  TAOS_CHECK_GOTO(tDeserializeSMDropAnodeReq(pReq->pCont, pReq->contLen, &dropReq), NULL, _OVER);

  mInfo("anode:%d, start to drop", dropReq.anodeId);
  TAOS_CHECK_GOTO(mndCheckOperPrivilege(pMnode, RPC_MSG_USER(pReq), RPC_MSG_TOKEN(pReq), MND_OPER_DROP_ANODE), NULL, _OVER);

  if (dropReq.anodeId <= 0) {
    code = TSDB_CODE_INVALID_MSG;
    goto _OVER;
  }

  pObj = mndAcquireAnode(pMnode, dropReq.anodeId);
  if (pObj == NULL) {
    code = terrno;
    goto _OVER;
  }

  code = mndDropAnode(pMnode, pReq, pObj);
  if (code == 0) {
    code = TSDB_CODE_ACTION_IN_PROGRESS;
  }

_OVER:
  if (code != 0 && code != TSDB_CODE_ACTION_IN_PROGRESS) {
    mError("anode:%d, failed to drop since %s", dropReq.anodeId, tstrerror(code));
  }

  tFreeSMDropAnodeReq(&dropReq);
  TAOS_RETURN(code);
}

static int32_t mndRetrieveAnodes(SRpcMsg *pReq, SShowObj *pShow, SSDataBlock *pBlock, int32_t rows) {
  SMnode    *pMnode = pReq->info.node;
  SSdb      *pSdb = pMnode->pSdb;
  int32_t    numOfRows = 0;
  int32_t    cols = 0;
  SAnodeObj *pObj = NULL;
  char       buf[TSDB_ANALYTIC_ANODE_URL_LEN + VARSTR_HEADER_SIZE];
  char       status[64];
  int32_t    code = 0;
  bool       needStatus = mndShowColRequested(pShow, MND_ANODES_STATUS_COL_IDX);

  while (numOfRows < rows) {
    pShow->pIter = sdbFetch(pSdb, SDB_ANODE, pShow->pIter, (void **)&pObj);
    if (pShow->pIter == NULL) break;

    cols = 0;
    SColumnInfoData *pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
    code = colDataSetVal(pColInfo, numOfRows, (const char *)&pObj->id, false);
    if (code != 0) goto _end;

    STR_WITH_MAXSIZE_TO_VARSTR(buf, pObj->url, pShow->pMeta->pSchemas[cols].bytes);
    pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
    code = colDataSetVal(pColInfo, numOfRows, (const char *)buf, false);
    if (code != 0) goto _end;

    pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
    if (!needStatus) {
      // Skip the synchronous HTTP probe entirely when the column is not projected.
      colDataSetNULL(pColInfo, numOfRows);
    } else {
      status[0] = 0;
      if (mndGetAnodeStatusCached(pObj, status, 64) == 0) {
        STR_TO_VARSTR(buf, status);
      } else {
        STR_TO_VARSTR(buf, "offline");
      }
      code = colDataSetVal(pColInfo, numOfRows, buf, false);
      if (code != 0) goto _end;
    }

    pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
    code = colDataSetVal(pColInfo, numOfRows, (const char *)&pObj->createdTime, false);
    if (code != 0) goto _end;

    pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
    code = colDataSetVal(pColInfo, numOfRows, (const char *)&pObj->updateTime, false);
    if (code != 0) goto _end;

    numOfRows++;
    sdbRelease(pSdb, pObj);
  }

_end:
  if (code != 0) {
    sdbRelease(pSdb, pObj);
    return code;
  }

  pShow->numOfRows += numOfRows;
  return numOfRows;
}

static void mndCancelGetNextAnode(SMnode *pMnode, void *pIter) {
  SSdb *pSdb = pMnode->pSdb;
  sdbCancelFetchByType(pSdb, pIter, SDB_ANODE);
}

// todo handle multiple anode case, remove the duplicate algos
void mndRetrieveAlgoList(SMnode* pMnode, SArray* pFc, SArray* pAd) {
  SSdb      *pSdb = pMnode->pSdb;
  void      *pIter = NULL;
  SAnodeObj *pObj = NULL;

  while (1) {
    pIter = sdbFetch(pSdb, SDB_ANODE, pIter, (void **)&pObj);
    if (pIter == NULL) {
      break;
    }

    // The refresher swaps algo status/note under the write latch, so take the read latch
    // while the entries are copied out.
    taosRLockLatch(&pObj->lock);

    if (pObj->numOfAlgos >= ANALY_ALGO_TYPE_END) {
      if (pObj->algos[ANALY_ALGO_TYPE_ANOMALY_DETECT] != NULL) {
        void* p = taosArrayAddAll(pAd, pObj->algos[ANALY_ALGO_TYPE_ANOMALY_DETECT]);
        if (p == NULL) {
          mError("failed to add retrieved anomaly-detection algorithms, code:%s", tstrerror(terrno));
        }
      }

      if (pObj->algos[ANALY_ALGO_TYPE_FORECAST] != NULL) {
        void* p = taosArrayAddAll(pFc, pObj->algos[ANALY_ALGO_TYPE_FORECAST]);
        if (p == NULL) {
          mError("failed to add retrieved forecast algorithms, code:%s", tstrerror(terrno));
        }
      }
    }

    taosRUnLockLatch(&pObj->lock);

    sdbRelease(pSdb, pObj);
  }
}

// Apply a probed algorithm list to an anode. Shared by the synchronous read-path fallback
// and the asynchronous background refresh callback.
static void mndAnodeApplyModelStatus(SAnodeObj *pAnode, int32_t code, SAnodeObj *pAnodeObj) {
  taosWLockLatch(&pAnode->lock);

  if (code == TSDB_CODE_ANA_URL_CANT_ACCESS) {
    mError("failed to extract anode status from url:%s, code:%s", pAnode->url, tstrerror(code));

    // set the unavailable status for all models/algorithms
    for (int32_t i = 0; i < pAnode->numOfAlgos; ++i) {
      SArray *algos = pAnode->algos[i];

      for (int32_t j = 0; j < (int32_t)taosArrayGetSize(algos); ++j) {
        SAnodeAlgo *pAlgo = taosArrayGet(algos, j);
        if (pAlgo != NULL) {
          taosMemoryFreeClear(pAlgo->pStatus);
          taosMemoryFreeClear(pAlgo->pNote);
        }
      }
    }
  }

  // update the model status according to the retrieved info
  for (int32_t i = 0; i < pAnodeObj->numOfAlgos; ++i) {
    SArray *algos = pAnodeObj->algos[i];

    for (int32_t j = 0; j < (int32_t)taosArrayGetSize(algos); ++j) {
      SAnodeAlgo *pNewAlgo = taosArrayGet(algos, j);
      SAnodeAlgo *pOldAlgo = NULL;

      if (pAnode->numOfAlgos > i) {
        SArray *oldAlgos = pAnode->algos[i];
        for (int32_t k = 0; k < (int32_t)taosArrayGetSize(oldAlgos); ++k) {
          SAnodeAlgo *tmp = taosArrayGet(oldAlgos, k);
          if (strcmp(tmp->name, pNewAlgo->name) == 0) {
            pOldAlgo = tmp;
            break;
          }
        }
      }

      if (pOldAlgo != NULL) {
        taosMemoryFreeClear(pOldAlgo->pStatus);
        taosMemoryFreeClear(pOldAlgo->pNote);
        TSWAP(pOldAlgo->pStatus, pNewAlgo->pStatus);
        TSWAP(pOldAlgo->pNote, pNewAlgo->pNote);
      }
    }
  }

  taosWUnLockLatch(&pAnode->lock);
}

int32_t updateModelStatus(SAnodeObj *pAnode) {
  SAnodeObj anodeObj = {.id = pAnode->id, .updateTime = taosGetTimestampMs()};
  int32_t   code = mndGetAnodeAlgoList(pAnode->url, &anodeObj);

  mndAnodeApplyModelStatus(pAnode, code, &anodeObj);
  mndFreeAnode(&anodeObj);
  return code;
}

// Algorithm names are persisted, but their status/note are not: they are filled from the
// anode's /list endpoint. The background refresh normally fills them within one refresh
// period, so a SHOW that arrives earlier (right after CREATE ANODE, or after an mnode
// restart) must refresh synchronously instead of reporting the persisted-but-empty status
// as UNAVAIL.
static bool mndAnodeAlgoStatusReady(SAnodeObj *pObj) {
  bool    ready = true;
  int32_t total = 0;

  taosRLockLatch(&pObj->lock);
  for (int32_t t = 0; t < pObj->numOfAlgos && ready; ++t) {
    SArray *algos = pObj->algos[t];
    if (algos == NULL) continue;

    for (int32_t a = 0; a < (int32_t)taosArrayGetSize(algos); ++a) {
      SAnodeAlgo *algo = taosArrayGet(algos, a);
      if (algo == NULL) continue;

      total++;
      if (algo->pStatus == NULL) {
        ready = false;
        break;
      }
    }
  }
  taosRUnLockLatch(&pObj->lock);

  // An anode with no algorithms at all also keeps the old synchronous refresh.
  return ready && total > 0;
}

static int32_t mndRetrieveAnodesFull(SRpcMsg *pReq, SShowObj *pShow, SSDataBlock *pBlock, int32_t rows) {
  SMnode *   pMnode = pReq->info.node;
  SSdb *     pSdb = pMnode->pSdb;
  int32_t    numOfRows = 0;
  int32_t    cols = 0;
  SAnodeObj *pObj = NULL;
  char       buf[TSDB_ANALYTIC_ALGO_NAME_LEN + VARSTR_HEADER_SIZE] = {0};
  int32_t    code = 0;
  bool       needStatus = mndShowColRequested(pShow, MND_ANODES_FULL_STATUS_COL_IDX);
  bool       needNote = mndShowColRequested(pShow, MND_ANODES_FULL_NOTE_COL_IDX);
  bool       lockHeld = false;

  while (numOfRows < rows) {
    pShow->pIter = sdbFetch(pSdb, SDB_ANODE, pShow->pIter, (void **)&pObj);
    if (pShow->pIter == NULL || pObj == NULL) {
      break;
    }

    // The algorithm list is refreshed by the background timer. The read path keeps the old
    // synchronous refresh when no timer could be started, and otherwise only until the timer
    // (or a previous SHOW) has filled the per-algorithm status at least once. A failed
    // refresh never aborts the retrieve.
    bool timerActive = false;
    // syncInited is false only if initializing the mutex itself failed; in that
    // case the timer was never started, so fall back without touching the mutex.
    if (gAnodeShowMgmt.syncInited) {
      (void)taosThreadMutexLock(&gAnodeShowMgmt.mutex);
      timerActive = (gAnodeShowMgmt.tmrHandle != NULL && gAnodeShowMgmt.stopping == 0);
      (void)taosThreadMutexUnlock(&gAnodeShowMgmt.mutex);
    }
    if (!timerActive || ((needStatus || needNote) && !mndAnodeAlgoStatusReady(pObj))) {
      int32_t statusCode = updateModelStatus(pObj);
      if (statusCode != 0) {
        mError("anode:%d, failed to update model status since %s", pObj->id, tstrerror(statusCode));
      }
    }

    // Read a consistent snapshot: the refresher swaps algo status/note under the write latch.
    taosRLockLatch(&pObj->lock);
    lockHeld = true;

    int32_t totalAlgos = 0;
    for (int32_t t = 0; t < pObj->numOfAlgos; ++t) {
      if (pObj->algos[t] != NULL) {
        totalAlgos += (int32_t)taosArrayGetSize(pObj->algos[t]);
      }
    }

    if (totalAlgos > 0) {
      pBlock->info.rows = numOfRows;
      code = blockDataEnsureCapacity(pBlock, numOfRows + totalAlgos);
      if (code != 0) {
        mError("anode:%d, failed to ensure block data capacity since %s", pObj->id, tstrerror(code));
        break;
      }
    }

    for (int32_t t = 0; t < pObj->numOfAlgos; ++t) {
      SArray *algos = pObj->algos[t];

      for (int32_t a = 0; a < taosArrayGetSize(algos); ++a) {
        SAnodeAlgo *algo = taosArrayGet(algos, a);

        cols = 0;  // id
        SColumnInfoData *pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
        code = colDataSetVal(pColInfo, numOfRows, (const char *)&pObj->id, false);
        if (code != 0) goto _end;

        // type
        STR_WITH_MAXSIZE_TO_VARSTR(buf, taosAnalysisAlgoType(t), sizeof(buf));
        pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
        code = colDataSetVal(pColInfo, numOfRows, buf, false);
        if (code != 0) goto _end;

        // name
        STR_WITH_MAXSIZE_TO_VARSTR(buf, algo->name, sizeof(buf));
        pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
        code = colDataSetVal(pColInfo, numOfRows, buf, false);
        if (code != 0) goto _end;

        // status
        pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
        if (!needStatus) {
          colDataSetNULL(pColInfo, numOfRows);
        } else {
          STR_WITH_MAXSIZE_TO_VARSTR(buf, algo->pStatus == NULL ? "UNAVAIL" : algo->pStatus, sizeof(buf));
          code = colDataSetVal(pColInfo, numOfRows, buf, false);
          if (code != 0) goto _end;
        }

        // note
        pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
        if (!needNote) {
          colDataSetNULL(pColInfo, numOfRows);
        } else {
          STR_WITH_MAXSIZE_TO_VARSTR(buf, algo->pNote == NULL ? "" : algo->pNote, sizeof(buf));
          code = colDataSetVal(pColInfo, numOfRows, buf, false);
          if (code != 0) goto _end;
        }

        numOfRows++;
      }
    }

    taosRUnLockLatch(&pObj->lock);
    lockHeld = false;
    sdbRelease(pSdb, pObj);
  }

_end:
  if (lockHeld) {
    taosRUnLockLatch(&pObj->lock);
    lockHeld = false;
  }
  if (code != 0) {
    sdbRelease(pSdb, pObj);
    if (pShow->pIter != NULL) {
      sdbCancelFetch(pSdb, pShow->pIter);
      pShow->pIter = NULL;
    }
    return code;
  }

  pShow->numOfRows += numOfRows;
  return numOfRows;
}

static void mndCancelGetNextAnodeFull(SMnode *pMnode, void *pIter) {
  SSdb *pSdb = pMnode->pSdb;
  sdbCancelFetchByType(pSdb, pIter, SDB_ANODE);
}

static int32_t mndDecodeAlgoList(SJson *pJson, SAnodeObj *pObj) {
  int32_t code = 0;
  int32_t protocol = 0;
  double  tmp = 0;
  char    buf[TSDB_ANALYTIC_ALGO_NAME_LEN + 1] = {0};

  code = tjsonGetDoubleValue(pJson, "protocol", &tmp);
  if (code < 0) return TSDB_CODE_INVALID_JSON_FORMAT;
  protocol = (int32_t)(tmp * 1000);
  if (protocol != 100 && protocol != 1000) return TSDB_CODE_MND_ANODE_INVALID_PROTOCOL;

  code = tjsonGetDoubleValue(pJson, "version", &tmp);
  pObj->version = (int32_t)(tmp * 1000);

#if 0
  if (code < 0) return TSDB_CODE_INVALID_JSON_FORMAT;
  if (pObj->version <= 0) return TSDB_CODE_MND_ANODE_INVALID_VERSION;
#endif

  SJson *details = tjsonGetObjectItem(pJson, "details");
  if (details == NULL) return TSDB_CODE_INVALID_JSON_FORMAT;
  int32_t numOfDetails = tjsonGetArraySize(details);

  pObj->algos = taosMemoryCalloc(ANALY_ALGO_TYPE_END, sizeof(SArray *));
  if (pObj->algos == NULL) return TSDB_CODE_OUT_OF_MEMORY;

  pObj->numOfAlgos = ANALY_ALGO_TYPE_END;
  for (int32_t i = 0; i < ANALY_ALGO_TYPE_END; ++i) {
    pObj->algos[i] = taosArrayInit(4, sizeof(SAnodeAlgo));
    if (pObj->algos[i] == NULL) return TSDB_CODE_OUT_OF_MEMORY;
  }

  for (int32_t d = 0; d < numOfDetails; ++d) {
    SJson *detail = tjsonGetArrayItem(details, d);
    if (detail == NULL) return TSDB_CODE_INVALID_JSON_FORMAT;

    code = tjsonGetStringValue2(detail, "type", buf, tListLen(buf));
    if (code < 0) return TSDB_CODE_INVALID_JSON_FORMAT;

    EAnalyAlgoType type = taosAnalyAlgoInt(buf);
    if (type < ANALY_ALGO_TYPE_ANOMALY_DETECT || type >= ANALY_ALGO_TYPE_END) {
      mError("invalid algo type:%s for detail index:%d, discard and continue", buf, d);
      continue;
    }

    SJson *algos = tjsonGetObjectItem(detail, "algo");
    if (algos == NULL) return TSDB_CODE_INVALID_JSON_FORMAT;
    int32_t numOfAlgos = tjsonGetArraySize(algos);
    for (int32_t a = 0; a < numOfAlgos; ++a) {
      SJson *algo = tjsonGetArrayItem(algos, a);
      if (algo == NULL) return TSDB_CODE_INVALID_JSON_FORMAT;

      char *pBuf = NULL;
      code = tjsonDupStringValue(algo, "name", &pBuf);
      if (code != 0) {
        mError("failed to extract name for algo index:%d of type:%s, code:%s", a, taosAnalysisAlgoType(type), tstrerror(code)); 
        return code;
      }

      int32_t len = strlen(pBuf) + 1;
      if (len > TSDB_ANALYTIC_ALGO_NAME_LEN) {
        taosMemoryFree(pBuf);
        mError("algo name too long:%s, longer than the threshold:%d", buf, TSDB_ANALYTIC_ALGO_NAME_LEN);
        return TSDB_CODE_MND_ANODE_TOO_LONG_ALGO_NAME;
      } else if (len < 2) {
        taosMemoryFree(pBuf);
        mError("algo name too short:%s", buf);
        return TSDB_CODE_INVALID_JSON_FORMAT;
      }

      SAnodeAlgo algoObj = {.nameLen = len, .name = pBuf};
      code = tjsonDupStringValue(algo, "status", &algoObj.pStatus);
      if (code != 0) {
        mError("failed to extract status for algo:%s, code:%s", algoObj.name, tstrerror(code)); 
        return code;
      }

      if (taosArrayPush(pObj->algos[type], &algoObj) == NULL) {
        mError("failed to push algo:%s into anode algos array, code:%s", algoObj.name, tstrerror(terrno));

        taosMemoryFree(algoObj.pStatus);
        taosMemoryFree(algoObj.name);
        return terrno;
      }
    }
  }

  return 0;
}

int32_t mndGetAnodeAlgoList(const char *url, SAnodeObj *pObj) {
  char anodeUrl[TSDB_ANALYTIC_ANODE_URL_LEN + 1] = {0};
  snprintf(anodeUrl, TSDB_ANALYTIC_ANODE_URL_LEN, "%s/%s", url, "list");

  SJson *pJson = taosAnalySendReqRetJson(anodeUrl, ANALYTICS_HTTP_TYPE_GET, NULL, 0, "");
  if (pJson == NULL) return terrno;

  int32_t code = mndDecodeAlgoList(pJson, pObj);
  if (pJson != NULL) tjsonDelete(pJson);

  TAOS_RETURN(code);
}

static int32_t mndGetAnodeStatus(SAnodeObj *pObj, char *status, int32_t statusLen) {
  int32_t code = 0;
  int32_t protocol = 0;
  double  tmp = 0;
  char    anodeUrl[TSDB_ANALYTIC_ANODE_URL_LEN + 1] = {0};
  snprintf(anodeUrl, TSDB_ANALYTIC_ANODE_URL_LEN, "%s/%s", pObj->url, "status");

  SJson *pJson = taosAnalySendReqRetJson(anodeUrl, ANALYTICS_HTTP_TYPE_GET, NULL, 0, "");
  if (pJson == NULL) return terrno;

  code = tjsonGetDoubleValue(pJson, "protocol", &tmp);
  if (code < 0) {
    code = TSDB_CODE_INVALID_JSON_FORMAT;
    goto _OVER;
  }
  protocol = (int32_t)(tmp * 1000);
  if (protocol != 100 && protocol != 1000) {
    code = TSDB_CODE_MND_ANODE_INVALID_PROTOCOL;
    goto _OVER;
  }

  code = tjsonGetStringValue2(pJson, "status", status, statusLen);
  if (code < 0) {
    code = TSDB_CODE_INVALID_JSON_FORMAT;
    goto _OVER;
  }
  if (strlen(status) == 0) {
    code = TSDB_CODE_MND_ANODE_INVALID_PROTOCOL;
    goto _OVER;
  }

_OVER:
  if (pJson != NULL) tjsonDelete(pJson);
  TAOS_RETURN(code);
}

static int32_t mndProcessAnalAlgoReq(SRpcMsg *pReq) {
  SMnode *                  pMnode = pReq->info.node;
  SSdb *                    pSdb = pMnode->pSdb;
  int32_t                   code = -1;
  SAnodeObj *               pObj = NULL;
  SAnalyticsUrl             url;
  int32_t                   nameLen;
  char                      name[TSDB_ANALYTIC_ALGO_KEY_LEN];
  SRetrieveAnalyticsAlgoReq req = {0};
  SRetrieveAnalyticAlgoRsp  rsp = {0};

  TAOS_CHECK_GOTO(tDeserializeRetrieveAnalyticAlgoReq(pReq->pCont, pReq->contLen, &req), NULL, _OVER);

  rsp.ver = sdbGetTableVer(pSdb, SDB_ANODE);
  if (req.analVer != rsp.ver) {
    mInfo("dnode:%d, update analysis old ver:%" PRId64 " to new ver:%" PRId64, req.dnodeId, req.analVer, rsp.ver);
    rsp.hash = taosHashInit(64, MurmurHash3_32, true, HASH_ENTRY_LOCK);
    if (rsp.hash == NULL) {
      terrno = TSDB_CODE_OUT_OF_MEMORY;
      goto _OVER;
    }

    void *pIter = NULL;
    while (1) {
      SAnodeObj *pAnode = NULL;
      pIter = sdbFetch(pSdb, SDB_ANODE, pIter, (void **)&pAnode);
      if (pIter == NULL) break;

      url.anode = pAnode->id;
      for (int32_t t = 0; t < pAnode->numOfAlgos; ++t) {
        SArray *algos = pAnode->algos[t];
        url.type = t;

        for (int32_t i = 0; i < taosArrayGetSize(algos); ++i) {
          SAnodeAlgo *algo = taosArrayGet(algos, i);
          nameLen = 1 + snprintf(name, sizeof(name) - 1, "%d:%s", url.type, algo->name);

          SAnalyticsUrl *pOldUrl = taosHashAcquire(rsp.hash, name, nameLen);
          if (pOldUrl == NULL || (pOldUrl != NULL && pOldUrl->anode < url.anode)) {
            if (pOldUrl != NULL) {
              taosMemoryFreeClear(pOldUrl->url);
              if (taosHashRemove(rsp.hash, name, nameLen) != 0) {
                sdbRelease(pSdb, pAnode);
                goto _OVER;
              }
            }
            url.url = taosMemoryMalloc(TSDB_ANALYTIC_ANODE_URL_LEN + TSDB_ANALYTIC_ALGO_TYPE_LEN + 1);
            if (url.url == NULL) {
              sdbRelease(pSdb, pAnode);
              goto _OVER;
            }

            url.urlLen = 1 + snprintf(url.url, TSDB_ANALYTIC_ANODE_URL_LEN + TSDB_ANALYTIC_ALGO_TYPE_LEN, "%s/%s",
                                      pAnode->url, taosAnalyAlgoUrlStr(url.type));
            if (taosHashPut(rsp.hash, name, nameLen, &url, sizeof(SAnalyticsUrl)) != 0) {
              taosMemoryFree(url.url);
              sdbRelease(pSdb, pAnode);
              goto _OVER;
            }
          }
        }
      }

      sdbRelease(pSdb, pAnode);
    }
  }

  int32_t contLen = tSerializeRetrieveAnalyticAlgoRsp(NULL, 0, &rsp);
  void   *pHead = rpcMallocCont(contLen);
  (void)tSerializeRetrieveAnalyticAlgoRsp(pHead, contLen, &rsp);

  pReq->info.rspLen = contLen;
  pReq->info.rsp = pHead;

_OVER:
  tFreeRetrieveAnalyticAlgoRsp(&rsp);
  TAOS_RETURN(code);
}

#else

static int32_t mndProcessUnsupportReq(SRpcMsg *pReq) {
  mError("failed to process unsupported req since %s", tstrerror(TSDB_CODE_OPS_NOT_SUPPORT));
  return TSDB_CODE_OPS_NOT_SUPPORT;
}
static int32_t mndRetrieveUnsupport(SRpcMsg *pReq, SShowObj *pShow, SSDataBlock *pBlock, int32_t rows) {
  mError("failed to retrieve unsupported data since %s", tstrerror(TSDB_CODE_OPS_NOT_SUPPORT));
  return TSDB_CODE_OPS_NOT_SUPPORT;
}

int32_t mndInitAnode(SMnode *pMnode) {
  mndSetMsgHandle(pMnode, TDMT_MND_CREATE_ANODE, mndProcessUnsupportReq);
  mndSetMsgHandle(pMnode, TDMT_MND_UPDATE_ANODE, mndProcessUnsupportReq);
  mndSetMsgHandle(pMnode, TDMT_MND_DROP_ANODE, mndProcessUnsupportReq);
  mndSetMsgHandle(pMnode, TDMT_MND_RETRIEVE_ANAL_ALGO, mndProcessUnsupportReq);

  mndAddShowRetrieveHandle(pMnode, TSDB_MGMT_TABLE_ANODE, mndRetrieveUnsupport);
  mndAddShowRetrieveHandle(pMnode, TSDB_MGMT_TABLE_ANODE_FULL, mndRetrieveUnsupport);
  return 0;
}

void mndCleanupAnode(SMnode *pMnode) {}
void mndRetrieveAlgoList(SMnode *pMnode, SArray *pFc, SArray *pAd) {}

#endif