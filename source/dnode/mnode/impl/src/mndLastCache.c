#include "mndLastCache.h"
#include "mndDb.h"
#include "mndDnode.h"
#include "mndPrivilege.h"
#include "mndShow.h"
#include "mndUser.h"
#include "mndVgroup.h"
#include "tmsgcb.h"
#include "tmisce.h"

typedef struct SLastCacheBuildVg {
  int32_t vgId;
  int32_t dnodeId;
  int8_t  status;
  int32_t progress;
  int32_t errorCode;
  int64_t totalTables;
  int64_t doneTables;
  int64_t bytesWritten;
  int64_t startTime;
  int64_t remainTime;
  char    error[128];
  struct SLastCacheBuildVg *next;
} SLastCacheBuildVg;

typedef struct SLastCacheBuildJob {
  int32_t jobId;
  char    dbName[TSDB_DB_NAME_LEN];
  int8_t  source;
  int8_t  status;
  int32_t progress;
  int32_t errorCode;
  int64_t totalTables;
  int64_t doneTables;
  int64_t bytesWritten;
  int64_t startTime;
  int64_t endTime;
  int64_t remainTime;
  char    error[128];
  SLastCacheBuildVg *vgHead;
  struct SLastCacheBuildJob *next;
} SLastCacheBuildJob;

typedef struct {
  SLastCacheBuildJob *job;
  SLastCacheBuildVg  *vg;
} SLastCacheDetailCursor;

static int32_t mndProcessLastCacheProgressRsp(SRpcMsg *pReq);
static int32_t mndProcessLastCacheBuildRsp(SRpcMsg *pReq);
int32_t mndRetrieveLastCacheBuild(SRpcMsg *pReq, SShowObj *pShow, SSDataBlock *pBlock, int32_t rows);
int32_t mndRetrieveLastCacheBuildDetail(SRpcMsg *pReq, SShowObj *pShow, SSDataBlock *pBlock, int32_t rows);
static void mndCancelGetNextLastCacheBuildDetail(SMnode *pMnode, void *pIter);

static const char *lastCacheSourceStr(int8_t source) {
  switch (source) {
    case LAST_CACHE_BUILD_SOURCE_ROCKSDB: return "rocksdb";
    case LAST_CACHE_BUILD_SOURCE_RAW: return "raw";
    default: return "auto";
  }
}

static const char *lastCacheStatusStr(int8_t status) {
  switch (status) {
    case LAST_CACHE_BUILD_STATUS_RUNNING: return "running";
    case LAST_CACHE_BUILD_STATUS_DONE: return "done";
    case LAST_CACHE_BUILD_STATUS_CANCELLED: return "cancelled";
    case LAST_CACHE_BUILD_STATUS_FAILED: return "failed";
    default: return "idle";
  }
}

static SLastCacheBuildJob *mndLastCacheFindJobLocked(SMnode *pMnode, int32_t jobId) {
  SLastCacheBuildJob *p = (SLastCacheBuildJob *)pMnode->lastCacheBuildJobs;
  while (p) {
    if (p->jobId == jobId) return p;
    p = p->next;
  }
  return NULL;
}

static SLastCacheBuildJob *mndLastCacheFindRunningDbLocked(SMnode *pMnode, const char *dbName) {
  SLastCacheBuildJob *p = (SLastCacheBuildJob *)pMnode->lastCacheBuildJobs;
  while (p) {
    if (p->status == LAST_CACHE_BUILD_STATUS_RUNNING && strcmp(p->dbName, dbName) == 0) return p;
    p = p->next;
  }
  return NULL;
}

static void mndLastCacheFreeJob(SLastCacheBuildJob *pJob) {
  if (!pJob) return;
  SLastCacheBuildVg *vg = pJob->vgHead;
  while (vg) {
    SLastCacheBuildVg *next = vg->next;
    taosMemoryFree(vg);
    vg = next;
  }
  taosMemoryFree(pJob);
}

static void mndLastCacheRemoveJobLocked(SMnode *pMnode, SLastCacheBuildJob *pJob) {
  SLastCacheBuildJob **pp = (SLastCacheBuildJob **)&pMnode->lastCacheBuildJobs;
  while (*pp) {
    if (*pp == pJob) {
      *pp = pJob->next;
      mndLastCacheFreeJob(pJob);
      return;
    }
    pp = &(*pp)->next;
  }
}

static void mndLastCacheRecomputeJob(SLastCacheBuildJob *pJob) {
  int64_t total = 0, done = 0, bytes = 0;
  bool    allTerminal = true, anyFailed = false, anyCancelled = false, anyRunning = false;
  SLastCacheBuildVg *vg = pJob->vgHead;
  while (vg) {
    total += vg->totalTables;
    done += vg->doneTables;
    bytes += vg->bytesWritten;
    if (vg->status == LAST_CACHE_BUILD_STATUS_FAILED) {
      anyFailed = true;
      if (pJob->error[0] == 0) {
        pJob->errorCode = vg->errorCode;
        tstrncpy(pJob->error, vg->error, sizeof(pJob->error));
      }
    } else if (vg->status == LAST_CACHE_BUILD_STATUS_CANCELLED) {
      anyCancelled = true;
    } else if (vg->status == LAST_CACHE_BUILD_STATUS_RUNNING) {
      anyRunning = true;
    } else if (vg->status == LAST_CACHE_BUILD_STATUS_IDLE) {
      allTerminal = false;
    }
    if (vg->status != LAST_CACHE_BUILD_STATUS_DONE && vg->status != LAST_CACHE_BUILD_STATUS_FAILED &&
        vg->status != LAST_CACHE_BUILD_STATUS_CANCELLED) {
      allTerminal = false;
    }
    vg = vg->next;
  }
  pJob->totalTables = total;
  pJob->doneTables = done;
  pJob->bytesWritten = bytes;
  if (pJob->status == LAST_CACHE_BUILD_STATUS_RUNNING) {
    if (allTerminal && pJob->vgHead != NULL) {
      if (anyFailed) pJob->status = LAST_CACHE_BUILD_STATUS_FAILED;
      else if (anyCancelled) pJob->status = LAST_CACHE_BUILD_STATUS_CANCELLED;
      else pJob->status = LAST_CACHE_BUILD_STATUS_DONE;
      pJob->endTime = taosGetTimestampMs();
    }
    if (total > 0) pJob->progress = (int32_t)(done * 100 / total);
    else if (pJob->status == LAST_CACHE_BUILD_STATUS_DONE) pJob->progress = 100;
  }
  if (pJob->status == LAST_CACHE_BUILD_STATUS_DONE) pJob->progress = 100;
  if (pJob->progress > 0 && pJob->startTime > 0) {
    int64_t end = pJob->endTime > 0 ? pJob->endTime : taosGetTimestampMs();
    int64_t elapsed = end - pJob->startTime;
    if (elapsed > 0) pJob->remainTime = elapsed * (100 - pJob->progress) / pJob->progress;
  }
}

static int32_t mndLastCacheSendVnodeReq(SMnode *pMnode, int32_t dnodeId, int32_t vgId, tmsg_t msgType, void *pBody,
                                        int32_t bodyLen) {
  SDnodeObj *pDnode = mndAcquireDnode(pMnode, dnodeId);
  if (pDnode == NULL) return TSDB_CODE_MND_DNODE_NOT_EXIST;
  SEpSet epSet = {0};
  int32_t code = addEpIntoEpSet(&epSet, pDnode->fqdn, pDnode->port);
  mndReleaseDnode(pMnode, pDnode);
  if (code != 0) return code;
  epSet.inUse = 0;

  int32_t   contLen = (int32_t)sizeof(SMsgHead) + bodyLen;
  SMsgHead *pHead = rpcMallocCont(contLen);
  if (pHead == NULL) return TSDB_CODE_OUT_OF_MEMORY;
  pHead->contLen = htonl(contLen);
  pHead->vgId = htonl(vgId);
  if (bodyLen > 0 && pBody) memcpy((char *)pHead + sizeof(SMsgHead), pBody, bodyLen);

  SRpcMsg rpcMsg = {.msgType = msgType, .pCont = pHead, .contLen = contLen};
  code = tmsgSendReq(&epSet, &rpcMsg);
  if (code != 0) rpcFreeCont(pHead);
  return code;
}

static int32_t mndLastCacheStartVnodeReq(SMnode *pMnode, int32_t dnodeId, int32_t vgId, int32_t jobId, int8_t source) {
  SVLastCacheBuildReq req = {.jobId = jobId, .source = source};
  int32_t len = tSerializeSVLastCacheBuildReq(NULL, 0, &req);
  if (len < 0) return len;
  char *buf = taosMemoryMalloc(len);
  if (!buf) return terrno;
  int32_t code = tSerializeSVLastCacheBuildReq(buf, len, &req);
  if (code >= 0) code = mndLastCacheSendVnodeReq(pMnode, dnodeId, vgId, TDMT_VND_REBUILD_LAST_CACHE, buf, len);
  taosMemoryFree(buf);
  return code < 0 ? code : 0;
}

static int32_t mndLastCacheKillVnodeReq(SMnode *pMnode, int32_t dnodeId, int32_t vgId, int32_t jobId) {
  SVLastCacheKillReq req = {.jobId = jobId, .vgId = vgId, .dnodeId = dnodeId};
  int32_t len = tSerializeSVLastCacheKillReq(NULL, 0, &req);
  if (len < 0) return len;
  char *buf = taosMemoryMalloc(len);
  if (!buf) return terrno;
  int32_t code = tSerializeSVLastCacheKillReq(buf, len, &req);
  if (code >= 0) code = mndLastCacheSendVnodeReq(pMnode, dnodeId, vgId, TDMT_VND_KILL_LAST_CACHE, buf, len);
  taosMemoryFree(buf);
  return code < 0 ? code : 0;
}

static int32_t mndLastCacheQueryVnodeReq(SMnode *pMnode, int32_t dnodeId, int32_t vgId, int32_t jobId) {
  SVQueryLastCacheProgressReq req = {.jobId = jobId, .vgId = vgId, .dnodeId = dnodeId};
  int32_t len = tSerializeSVQueryLastCacheProgressReq(NULL, 0, &req);
  if (len < 0) return len;
  char *buf = taosMemoryMalloc(len);
  if (!buf) return terrno;
  int32_t code = tSerializeSVQueryLastCacheProgressReq(buf, len, &req);
  if (code >= 0) code = mndLastCacheSendVnodeReq(pMnode, dnodeId, vgId, TDMT_VND_QUERY_LAST_CACHE_PROGRESS, buf, len);
  taosMemoryFree(buf);
  return code < 0 ? code : 0;
}

int32_t mndInitLastCache(SMnode *pMnode) {
  (void)taosThreadMutexInit(&pMnode->lastCacheBuildLock, NULL);
  pMnode->lastCacheBuildJobs = NULL;
  mndAddShowRetrieveHandle(pMnode, TSDB_MGMT_TABLE_LAST_CACHE_BUILD, mndRetrieveLastCacheBuild);
  mndAddShowRetrieveHandle(pMnode, TSDB_MGMT_TABLE_LAST_CACHE_BUILD_DETAIL, mndRetrieveLastCacheBuildDetail);
  mndAddShowFreeIterHandle(pMnode, TSDB_MGMT_TABLE_LAST_CACHE_BUILD_DETAIL, mndCancelGetNextLastCacheBuildDetail);
  mndSetMsgHandle(pMnode, TDMT_MND_REBUILD_LAST_CACHE, mndProcessRebuildLastCacheReq);
  mndSetMsgHandle(pMnode, TDMT_MND_KILL_LAST_CACHE, mndProcessKillLastCacheReq);
  mndSetMsgHandle(pMnode, TDMT_MND_LAST_CACHE_TIMER, mndProcessLastCacheTimer);
  mndSetMsgHandle(pMnode, TDMT_VND_QUERY_LAST_CACHE_PROGRESS_RSP, mndProcessLastCacheProgressRsp);
  mndSetMsgHandle(pMnode, TDMT_VND_REBUILD_LAST_CACHE_RSP, mndProcessLastCacheBuildRsp);
  return 0;
}

void mndCleanupLastCache(SMnode *pMnode) {
  (void)taosThreadMutexLock(&pMnode->lastCacheBuildLock);
  SLastCacheBuildJob *p = (SLastCacheBuildJob *)pMnode->lastCacheBuildJobs;
  while (p) {
    SLastCacheBuildJob *next = p->next;
    mndLastCacheFreeJob(p);
    p = next;
  }
  pMnode->lastCacheBuildJobs = NULL;
  (void)taosThreadMutexUnlock(&pMnode->lastCacheBuildLock);
  (void)taosThreadMutexDestroy(&pMnode->lastCacheBuildLock);
}

int32_t mndProcessRebuildLastCacheReq(SRpcMsg *pReq) {
  SMnode *pMnode = pReq->info.node;
  SRebuildLastCacheReq req = {0};
  int32_t code = tDeserializeSRebuildLastCacheReq(pReq->pCont, pReq->contLen, &req);
  if (code != TSDB_CODE_SUCCESS) return code;
  if (req.source < 0 || req.source > 2) return TSDB_CODE_INVALID_PARA;

  SDbObj *pDb = mndAcquireDb(pMnode, req.db);
  if (pDb == NULL) return TSDB_CODE_MND_DB_NOT_EXIST;

  code = mndCheckDbPrivilege(pMnode, RPC_MSG_USER(pReq), RPC_MSG_TOKEN(pReq), MND_OPER_COMPACT_DB, pDb);
  if (code != 0) {
    mndReleaseDb(pMnode, pDb);
    return code;
  }

  (void)taosThreadMutexLock(&pMnode->lastCacheBuildLock);
  if (mndLastCacheFindRunningDbLocked(pMnode, pDb->name) != NULL) {
    (void)taosThreadMutexUnlock(&pMnode->lastCacheBuildLock);
    mndReleaseDb(pMnode, pDb);
    return TSDB_CODE_ACTION_IN_PROGRESS;
  }

  SLastCacheBuildJob *job = taosMemoryCalloc(1, sizeof(SLastCacheBuildJob));
  if (!job) {
    (void)taosThreadMutexUnlock(&pMnode->lastCacheBuildLock);
    mndReleaseDb(pMnode, pDb);
    return terrno;
  }
  job->jobId = tGenIdPI32();
  if (job->jobId == 0) job->jobId = 1;
  tstrncpy(job->dbName, pDb->name, sizeof(job->dbName));
  job->source = req.source;
  job->status = LAST_CACHE_BUILD_STATUS_RUNNING;
  job->startTime = taosGetTimestampMs();
  job->next = (SLastCacheBuildJob *)pMnode->lastCacheBuildJobs;
  pMnode->lastCacheBuildJobs = job;

  /* collect vgroups and their leaders */
  void *pIter = NULL;
  while (1) {
    SVgObj *pVgroup = NULL;
    pIter = sdbFetch(pMnode->pSdb, SDB_VGROUP, pIter, (void **)&pVgroup);
    if (pIter == NULL) break;
    if (pVgroup->dbUid == pDb->uid) {
      int32_t leaderDnode = 0;
      for (int32_t r = 0; r < pVgroup->replica; ++r) {
        if (pVgroup->vnodeGid[r].syncState == TAOS_SYNC_STATE_LEADER ||
            pVgroup->vnodeGid[r].syncState == TAOS_SYNC_STATE_ASSIGNED_LEADER) {
          leaderDnode = pVgroup->vnodeGid[r].dnodeId;
          break;
        }
      }
      if (leaderDnode == 0 && pVgroup->replica > 0) leaderDnode = pVgroup->vnodeGid[0].dnodeId;
      if (leaderDnode != 0) {
        SLastCacheBuildVg *vg = taosMemoryCalloc(1, sizeof(SLastCacheBuildVg));
        if (vg) {
          vg->vgId = pVgroup->vgId;
          vg->dnodeId = leaderDnode;
          vg->status = LAST_CACHE_BUILD_STATUS_IDLE;
          vg->next = job->vgHead;
          job->vgHead = vg;
        }
      }
    }
    sdbRelease(pMnode->pSdb, pVgroup);
  }
  int32_t  jobId = job->jobId;
  int32_t  nVg = 0;
  int32_t *targets = NULL;
  SLastCacheBuildVg *vg = job->vgHead;
  while (vg) {
    ++nVg;
    vg = vg->next;
  }
  if (nVg > 0) {
    targets = taosMemoryMalloc((size_t)nVg * 2 * sizeof(int32_t));
    if (targets == NULL) {
      job->status = LAST_CACHE_BUILD_STATUS_FAILED;
      job->errorCode = terrno;
      tstrncpy(job->error, tstrerror(terrno), sizeof(job->error));
      job->endTime = taosGetTimestampMs();
      mndLastCacheRemoveJobLocked(pMnode, job);
      (void)taosThreadMutexUnlock(&pMnode->lastCacheBuildLock);
      mndReleaseDb(pMnode, pDb);
      return terrno;
    }
    int32_t idx = 0;
    vg = job->vgHead;
    while (vg) {
      targets[idx * 2] = vg->dnodeId;
      targets[idx * 2 + 1] = vg->vgId;
      ++idx;
      vg = vg->next;
    }
  }
  (void)taosThreadMutexUnlock(&pMnode->lastCacheBuildLock);
  mndReleaseDb(pMnode, pDb);

  /* send start requests without holding the job lock */
  for (int32_t i = 0; i < nVg; ++i) {
    int32_t dnodeId = targets[i * 2];
    int32_t vgId = targets[i * 2 + 1];
    int32_t sc = mndLastCacheStartVnodeReq(pMnode, dnodeId, vgId, jobId, req.source);
    if (sc != 0) {
      (void)taosThreadMutexLock(&pMnode->lastCacheBuildLock);
      SLastCacheBuildJob *cur = mndLastCacheFindJobLocked(pMnode, jobId);
      if (cur != NULL) {
        SLastCacheBuildVg *cvg = cur->vgHead;
        while (cvg) {
          if (cvg->dnodeId == dnodeId && cvg->vgId == vgId) {
            cvg->status = LAST_CACHE_BUILD_STATUS_FAILED;
            cvg->errorCode = sc;
            tstrncpy(cvg->error, tstrerror(sc), sizeof(cvg->error));
            break;
          }
          cvg = cvg->next;
        }
        mndLastCacheRecomputeJob(cur);
        if (cur->status != LAST_CACHE_BUILD_STATUS_RUNNING) {
          mndLastCacheRemoveJobLocked(pMnode, cur);
        }
      }
      (void)taosThreadMutexUnlock(&pMnode->lastCacheBuildLock);
    }
  }
  taosMemoryFree(targets);
  (void)taosThreadMutexLock(&pMnode->lastCacheBuildLock);
  SLastCacheBuildJob *cur = mndLastCacheFindJobLocked(pMnode, jobId);
  if (cur != NULL) {
    if (cur->vgHead == NULL) {
      cur->status = LAST_CACHE_BUILD_STATUS_DONE;
      cur->progress = 100;
      cur->endTime = taosGetTimestampMs();
    }
    mndLastCacheRecomputeJob(cur);
    if (cur->status != LAST_CACHE_BUILD_STATUS_RUNNING) {
      mndLastCacheRemoveJobLocked(pMnode, cur);
    }
  }
  (void)taosThreadMutexUnlock(&pMnode->lastCacheBuildLock);

  mInfo("db:%s, start last cache rebuild job:%d source:%d", req.db, jobId, req.source);
  return 0;
}

int32_t mndProcessKillLastCacheReq(SRpcMsg *pReq) {
  SMnode *pMnode = pReq->info.node;
  SKillLastCacheReq req = {0};
  int32_t code = tDeserializeSKillLastCacheReq(pReq->pCont, pReq->contLen, &req);
  if (code != 0) return code;

  char dbName[TSDB_DB_NAME_LEN] = {0};
  (void)taosThreadMutexLock(&pMnode->lastCacheBuildLock);
  SLastCacheBuildJob *job = mndLastCacheFindJobLocked(pMnode, req.jobId);
  if (!job) {
    (void)taosThreadMutexUnlock(&pMnode->lastCacheBuildLock);
    return TSDB_CODE_NOT_FOUND;
  }
  tstrncpy(dbName, job->dbName, sizeof(dbName));
  (void)taosThreadMutexUnlock(&pMnode->lastCacheBuildLock);

  code = mndCheckDbPrivilegeByName(pMnode, RPC_MSG_USER(pReq), RPC_MSG_TOKEN(pReq), MND_OPER_COMPACT_DB, dbName, false);
  if (code != 0) return code;

  int32_t nKill = 0;
  int32_t *killIds = NULL;
  (void)taosThreadMutexLock(&pMnode->lastCacheBuildLock);
  job = mndLastCacheFindJobLocked(pMnode, req.jobId);
  if (!job) {
    (void)taosThreadMutexUnlock(&pMnode->lastCacheBuildLock);
    return TSDB_CODE_NOT_FOUND;
  }
  if (job->status != LAST_CACHE_BUILD_STATUS_RUNNING) {
    mndLastCacheRemoveJobLocked(pMnode, job);
    (void)taosThreadMutexUnlock(&pMnode->lastCacheBuildLock);
    return TSDB_CODE_SUCCESS;
  }
  job->status = LAST_CACHE_BUILD_STATUS_CANCELLED;
  job->endTime = taosGetTimestampMs();
  SLastCacheBuildVg *vg = job->vgHead;
  while (vg) {
    if (vg->status == LAST_CACHE_BUILD_STATUS_RUNNING || vg->status == LAST_CACHE_BUILD_STATUS_IDLE) {
      vg->status = LAST_CACHE_BUILD_STATUS_CANCELLED;
    }
    if (vg->status == LAST_CACHE_BUILD_STATUS_CANCELLED) ++nKill;
    vg = vg->next;
  }
  if (nKill > 0) {
    killIds = taosMemoryMalloc((size_t)nKill * 2 * sizeof(int32_t));
    if (killIds != NULL) {
      int32_t idx = 0;
      vg = job->vgHead;
      while (vg) {
        if (vg->status == LAST_CACHE_BUILD_STATUS_CANCELLED) {
          killIds[idx * 2] = vg->dnodeId;
          killIds[idx * 2 + 1] = vg->vgId;
          ++idx;
        }
        vg = vg->next;
      }
    }
  }
  if (nKill > 0 && killIds == NULL) {
    vg = job->vgHead;
    while (vg) {
      if (vg->status == LAST_CACHE_BUILD_STATUS_CANCELLED) {
        (void)mndLastCacheKillVnodeReq(pMnode, vg->dnodeId, vg->vgId, req.jobId);
      }
      vg = vg->next;
    }
  }
  mndLastCacheRemoveJobLocked(pMnode, job);
  (void)taosThreadMutexUnlock(&pMnode->lastCacheBuildLock);

  if (killIds != NULL) {
    for (int32_t i = 0; i < nKill; ++i) {
      (void)mndLastCacheKillVnodeReq(pMnode, killIds[i * 2], killIds[i * 2 + 1], req.jobId);
    }
    taosMemoryFree(killIds);
  }
  mInfo("cancel last cache rebuild job:%d", req.jobId);
  return 0;
}

static int32_t mndProcessLastCacheProgressRsp(SRpcMsg *pReq) {
  if (pReq->code != 0) return pReq->code;
  SVQueryLastCacheProgressRsp rsp = {0};
  int32_t code = tDeserializeSVQueryLastCacheProgressRsp(pReq->pCont, pReq->contLen, &rsp);
  if (code != 0) return code;
  SMnode *pMnode = pReq->info.node;
  (void)taosThreadMutexLock(&pMnode->lastCacheBuildLock);
  SLastCacheBuildJob *job = mndLastCacheFindJobLocked(pMnode, rsp.jobId);
  if (job && job->status == LAST_CACHE_BUILD_STATUS_RUNNING) {
    SLastCacheBuildVg *vg = job->vgHead;
    while (vg) {
      if (vg->vgId == rsp.vgId && vg->dnodeId == rsp.dnodeId) {
        vg->status = rsp.status;
        vg->progress = rsp.progress;
        vg->errorCode = rsp.errorCode;
        vg->totalTables = rsp.totalTables;
        vg->doneTables = rsp.doneTables;
        vg->bytesWritten = rsp.bytesWritten;
        vg->startTime = rsp.startTime;
        vg->remainTime = rsp.remainTime;
        tstrncpy(vg->error, rsp.error, sizeof(vg->error));
        break;
      }
      vg = vg->next;
    }
    mndLastCacheRecomputeJob(job);
    if (job->status != LAST_CACHE_BUILD_STATUS_RUNNING) {
      mndLastCacheRemoveJobLocked(pMnode, job);
    }
  }
  (void)taosThreadMutexUnlock(&pMnode->lastCacheBuildLock);
  return 0;
}

static int32_t mndProcessLastCacheBuildRsp(SRpcMsg *pReq) {
  SMnode *pMnode = pReq->info.node;
  SVLastCacheBuildRsp rsp = {0};
  if (pReq->pCont && pReq->contLen > 0) {
    (void)tDeserializeSVLastCacheBuildRsp(pReq->pCont, pReq->contLen, &rsp);
  }
  (void)taosThreadMutexLock(&pMnode->lastCacheBuildLock);
  SLastCacheBuildJob *job = rsp.jobId ? mndLastCacheFindJobLocked(pMnode, rsp.jobId) : NULL;
  if (job && job->status == LAST_CACHE_BUILD_STATUS_RUNNING) {
    SLastCacheBuildVg *vg = job->vgHead;
    while (vg) {
      if (vg->vgId == rsp.vgId && (rsp.dnodeId == 0 || vg->dnodeId == rsp.dnodeId)) {
        if (pReq->code != 0 || rsp.errorCode != 0) {
          vg->status = LAST_CACHE_BUILD_STATUS_FAILED;
          vg->errorCode = pReq->code != 0 ? pReq->code : rsp.errorCode;
          if (rsp.error[0]) tstrncpy(vg->error, rsp.error, sizeof(vg->error));
          else tstrncpy(vg->error, tstrerror(vg->errorCode), sizeof(vg->error));
        } else if (vg->status == LAST_CACHE_BUILD_STATUS_IDLE) {
          vg->status = LAST_CACHE_BUILD_STATUS_RUNNING;
        }
        break;
      }
      vg = vg->next;
    }
    mndLastCacheRecomputeJob(job);
    if (job->status != LAST_CACHE_BUILD_STATUS_RUNNING) {
      mndLastCacheRemoveJobLocked(pMnode, job);
    }
  }
  (void)taosThreadMutexUnlock(&pMnode->lastCacheBuildLock);
  return 0;
}

static void mndLastCachePullup(SMnode *pMnode) {
  (void)taosThreadMutexLock(&pMnode->lastCacheBuildLock);
  SLastCacheBuildJob **pp = (SLastCacheBuildJob **)&pMnode->lastCacheBuildJobs;
  while (*pp) {
    SLastCacheBuildJob *job = *pp;
    if (job->status != LAST_CACHE_BUILD_STATUS_RUNNING) {
      *pp = job->next;
      mndLastCacheFreeJob(job);
      continue;
    }
    SLastCacheBuildVg *vg = job->vgHead;
    while (vg) {
      if (vg->status != LAST_CACHE_BUILD_STATUS_DONE && vg->status != LAST_CACHE_BUILD_STATUS_FAILED &&
          vg->status != LAST_CACHE_BUILD_STATUS_CANCELLED) {
        (void)mndLastCacheQueryVnodeReq(pMnode, vg->dnodeId, vg->vgId, job->jobId);
      }
      vg = vg->next;
    }
    pp = &job->next;
  }
  (void)taosThreadMutexUnlock(&pMnode->lastCacheBuildLock);
}

int32_t mndProcessLastCacheTimer(SRpcMsg *pReq) {
  SMnode *pMnode = pReq->info.node;
  mndLastCachePullup(pMnode);
  return 0;
}

int32_t mndRetrieveLastCacheBuild(SRpcMsg *pReq, SShowObj *pShow, SSDataBlock *pBlock, int32_t rows) {
  SMnode *pMnode = pReq->info.node;
  int32_t numOfRows = 0;
  int32_t code = 0;
  SUserObj *pUser = NULL;
  char objFName[TSDB_OBJ_FNAME_LEN + 1] = {0};
  bool showAll = false;
  (void)showAll;
  MND_SHOW_CHECK_OBJ_PRIVILEGE_ALL(RPC_MSG_USER(pReq), RPC_MSG_TOKEN(pReq), PRIV_SHOW_COMPACTS, PRIV_OBJ_DB, 0, _OVER);

  (void)taosThreadMutexLock(&pMnode->lastCacheBuildLock);
  SLastCacheBuildJob *job = (SLastCacheBuildJob *)pShow->pIter;
  if (job == NULL) job = (SLastCacheBuildJob *)pMnode->lastCacheBuildJobs;
  while (job && numOfRows < rows) {
    int32_t cols = 0;
    SColumnInfoData *pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
    if (colDataSetVal(pColInfo, numOfRows, (const char *)&job->jobId, false) != 0) break;
    pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
    char tmpBuf[TSDB_SHOW_SQL_LEN + VARSTR_HEADER_SIZE] = {0};
    tstrncpy(varDataVal(tmpBuf), job->dbName, TSDB_SHOW_SQL_LEN);
    varDataSetLen(tmpBuf, strlen(varDataVal(tmpBuf)));
    if (colDataSetVal(pColInfo, numOfRows, (const char *)tmpBuf, false) != 0) break;
    pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
    memset(tmpBuf, 0, sizeof(tmpBuf));
    tstrncpy(varDataVal(tmpBuf), lastCacheSourceStr(job->source), TSDB_SHOW_SQL_LEN);
    varDataSetLen(tmpBuf, strlen(varDataVal(tmpBuf)));
    if (colDataSetVal(pColInfo, numOfRows, (const char *)tmpBuf, false) != 0) break;
    pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
    memset(tmpBuf, 0, sizeof(tmpBuf));
    tstrncpy(varDataVal(tmpBuf), lastCacheStatusStr(job->status), TSDB_SHOW_SQL_LEN);
    varDataSetLen(tmpBuf, strlen(varDataVal(tmpBuf)));
    if (colDataSetVal(pColInfo, numOfRows, (const char *)tmpBuf, false) != 0) break;
    pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
    if (colDataSetVal(pColInfo, numOfRows, (const char *)&job->progress, false) != 0) break;
    pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
    if (colDataSetVal(pColInfo, numOfRows, (const char *)&job->totalTables, false) != 0) break;
    pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
    if (colDataSetVal(pColInfo, numOfRows, (const char *)&job->doneTables, false) != 0) break;
    pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
    if (colDataSetVal(pColInfo, numOfRows, (const char *)&job->bytesWritten, false) != 0) break;
    pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
    if (colDataSetVal(pColInfo, numOfRows, (const char *)&job->startTime, false) != 0) break;
    pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
    if (colDataSetVal(pColInfo, numOfRows, (const char *)&job->remainTime, false) != 0) break;
    pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
    memset(tmpBuf, 0, sizeof(tmpBuf));
    tstrncpy(varDataVal(tmpBuf), job->error, TSDB_SHOW_SQL_LEN);
    varDataSetLen(tmpBuf, strlen(varDataVal(tmpBuf)));
    if (colDataSetVal(pColInfo, numOfRows, (const char *)tmpBuf, false) != 0) break;
    numOfRows++;
    job = job->next;
  }
  pShow->pIter = job;
  (void)taosThreadMutexUnlock(&pMnode->lastCacheBuildLock);
  if (pUser) mndReleaseUser(pMnode, pUser);
  if (code != 0) return code;
  pShow->numOfRows += numOfRows;
  return numOfRows;
_OVER:
  if (pUser) mndReleaseUser(pMnode, pUser);
  return code != 0 ? code : (terrno ? terrno : TSDB_CODE_FAILED);
}

int32_t mndRetrieveLastCacheBuildDetail(SRpcMsg *pReq, SShowObj *pShow, SSDataBlock *pBlock, int32_t rows) {
  SMnode *pMnode = pReq->info.node;
  int32_t numOfRows = 0;
  int32_t code = 0;
  SUserObj *pUser = NULL;
  char objFName[TSDB_OBJ_FNAME_LEN + 1] = {0};
  bool showAll = false;
  (void)showAll;
  MND_SHOW_CHECK_OBJ_PRIVILEGE_ALL(RPC_MSG_USER(pReq), RPC_MSG_TOKEN(pReq), PRIV_SHOW_COMPACTS, PRIV_OBJ_DB, 0, _OVER);

  (void)taosThreadMutexLock(&pMnode->lastCacheBuildLock);
  SLastCacheDetailCursor *cursor = (SLastCacheDetailCursor *)pShow->pIter;
  if (cursor == NULL) {
    cursor = taosMemoryCalloc(1, sizeof(SLastCacheDetailCursor));
    if (!cursor) {
      (void)taosThreadMutexUnlock(&pMnode->lastCacheBuildLock);
      return terrno;
    }
    cursor->job = (SLastCacheBuildJob *)pMnode->lastCacheBuildJobs;
    if (cursor->job) cursor->vg = cursor->job->vgHead;
    pShow->pIter = cursor;
  }
  while (cursor->job && numOfRows < rows) {
    while (cursor->job && cursor->vg == NULL) {
      cursor->job = cursor->job->next;
      if (cursor->job) cursor->vg = cursor->job->vgHead;
    }
    if (!cursor->job) break;
    SLastCacheBuildJob *job = cursor->job;
    SLastCacheBuildVg  *vg = cursor->vg;
    int32_t cols = 0;
    SColumnInfoData *pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
    if (colDataSetVal(pColInfo, numOfRows, (const char *)&job->jobId, false) != 0) break;
    pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
    if (colDataSetVal(pColInfo, numOfRows, (const char *)&vg->vgId, false) != 0) break;
    pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
    if (colDataSetVal(pColInfo, numOfRows, (const char *)&vg->dnodeId, false) != 0) break;
    char tmpBuf[TSDB_SHOW_SQL_LEN + VARSTR_HEADER_SIZE] = {0};
    pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
    tstrncpy(varDataVal(tmpBuf), lastCacheStatusStr(vg->status), TSDB_SHOW_SQL_LEN);
    varDataSetLen(tmpBuf, strlen(varDataVal(tmpBuf)));
    if (colDataSetVal(pColInfo, numOfRows, (const char *)tmpBuf, false) != 0) break;
    pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
    if (colDataSetVal(pColInfo, numOfRows, (const char *)&vg->progress, false) != 0) break;
    pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
    if (colDataSetVal(pColInfo, numOfRows, (const char *)&vg->totalTables, false) != 0) break;
    pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
    if (colDataSetVal(pColInfo, numOfRows, (const char *)&vg->doneTables, false) != 0) break;
    pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
    if (colDataSetVal(pColInfo, numOfRows, (const char *)&vg->bytesWritten, false) != 0) break;
    pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
    if (colDataSetVal(pColInfo, numOfRows, (const char *)&vg->startTime, false) != 0) break;
    pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
    if (colDataSetVal(pColInfo, numOfRows, (const char *)&vg->remainTime, false) != 0) break;
    pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
    memset(tmpBuf, 0, sizeof(tmpBuf));
    tstrncpy(varDataVal(tmpBuf), vg->error, TSDB_SHOW_SQL_LEN);
    varDataSetLen(tmpBuf, strlen(varDataVal(tmpBuf)));
    if (colDataSetVal(pColInfo, numOfRows, (const char *)tmpBuf, false) != 0) break;
    numOfRows++;
    cursor->vg = vg->next;
  }
  (void)taosThreadMutexUnlock(&pMnode->lastCacheBuildLock);
  if (pUser) mndReleaseUser(pMnode, pUser);
  if (code != 0) return code;
  pShow->numOfRows += numOfRows;
  return numOfRows;
_OVER:
  if (pUser) mndReleaseUser(pMnode, pUser);
  return code != 0 ? code : (terrno ? terrno : TSDB_CODE_FAILED);
}

static void mndCancelGetNextLastCacheBuildDetail(SMnode *pMnode, void *pIter) {
  (void)pMnode;
  taosMemoryFree(pIter);
}
