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
#include <stddef.h>
#include <stdio.h>
#include <string.h>
#include "mndDef.h"
#include "tdatablock.h"
#include "types.h"
#include <curl/curl.h>
#ifndef WINDOWS
#include <openssl/bio.h>
#include <openssl/buffer.h>
#include <openssl/err.h>
#include <openssl/evp.h>
#include <openssl/hmac.h>
#else
#include "tsha.h"
#include "tbase64.h"
#endif
#include "audit.h"
#include "mndDnode.h"
#include "mndPrivilege.h"
#include "mndShow.h"
#include "mndSync.h"
#include "mndToken.h"
#include "mndTrans.h"
#include "mndUser.h"
#include "mndXnode.h"
#include "sdb.h"
#include "sync.h"
#include "taoserror.h"
#include "tglobal.h"
#include "thash.h"
#include "tjson.h"
#include "trpc.h"
#include "tutil.h"
#include "xnode.h"
#include "txnode.h"
#include "osMemory.h"
#include <cJSON.h>
#if !defined(WINDOWS) || defined(TD_ENTERPRISE)
#include "envelope_crypto.h"
#endif

#define TSDB_XNODE_RESERVE_SIZE 64

// A SHOW cursor owns one observation, including a failed attempt. It cannot
// authorize placement or be reused by a different query.
typedef struct {
  SHashObj *remainingMs;
  int64_t   startedMs;
  int64_t   term;
  char      session[65];
} SXnodeShowView;

static bool mndXnodeViewCurrent(SMnode *node, int64_t term);
static int32_t mndXnodeControlProof(const char *launchId, const char *message, int32_t len, char proof[65]);
static bool mndXnodeProofMatches(const char *received, const char *proof);

static void mndXnodeNormalizeLegacyStatus(char **status, int32_t *len) {
  static const char *const states[] = {"created", "queued", "running", "tick", "stopping", "failing",
                                       "stopped", "completed", "failed"};
  if (*status == NULL) return;
  if (*len <= 1) {
    taosMemoryFree(*status);
    *status = NULL;
    *len = 0;
    return;
  }
  if ((*len == sizeof("deleting") && memcmp(*status, "deleting", sizeof("deleting")) == 0) ||
      (*len == sizeof("delete_failed") && memcmp(*status, "delete_failed", sizeof("delete_failed")) == 0)) {
    return;
  }
  for (int32_t idx = 0; idx < (int32_t)tListLen(states); ++idx) {
    if (*len == (int32_t)strlen(states[idx]) + 1 && strncasecmp(*status, states[idx], *len) == 0) {
      memcpy(*status, states[idx], *len);
      return;
    }
  }
  memcpy(*status, "-", sizeof("-"));
  *len = sizeof("-");
}

static int8_t mndXnodeDesiredStateFromStatus(const char *status) {
  if (status != NULL &&
      (strcasecmp(status, "queued") == 0 || strcasecmp(status, "running") == 0 ||
       strcasecmp(status, "tick") == 0)) {
    return XNODE_TASK_DESIRED_STATE_RUNNING;
  }
  return XNODE_TASK_DESIRED_STATE_STOPPED;
}

static const char *mndXnodeDesiredStateName(int8_t desiredState) {
  return desiredState == XNODE_TASK_DESIRED_STATE_RUNNING ? "running" : "stopped";
}

static int32_t mndXnodeParseDesiredState(const CowStr *value, int8_t *desiredState) {
  // NOTE: callers guarantee value->ptr != NULL before calling. Returning SUCCESS without touching
  // *desiredState means "not provided"; the caller-supplied default remains intact.
  if (value == NULL || value->ptr == NULL) return TSDB_CODE_SUCCESS;
  if (value->len == strlen("running") && strncasecmp(value->ptr, "running", value->len) == 0) {
    *desiredState = XNODE_TASK_DESIRED_STATE_RUNNING;
    return TSDB_CODE_SUCCESS;
  }
  if (value->len == strlen("stopped") && strncasecmp(value->ptr, "stopped", value->len) == 0) {
    *desiredState = XNODE_TASK_DESIRED_STATE_STOPPED;
    return TSDB_CODE_SUCCESS;
  }
  return TSDB_CODE_MND_XNODE_JOB_SYNTAX_ERROR;
}
#ifdef WINDOWS
#define XNODED_PIPE_SOCKET_URL "http://localhost:6051"
#define XNODED_LISTENER_PROBE_URL "http://127.0.0.1:6051/"
#else
#define XNODED_PIPE_SOCKET_URL "http://localhost"
#endif
#define XNODED_MAX_ERROR_BYTES   4096
#define XNODED_MAX_MESSAGE_BYTES 1024

typedef enum { XNODED_GET, XNODED_POST, XNODED_DELETE } EXnodedMethod;

static const struct {
  EXnodedMethod method;
  const char   *name;
} xnodedOps[] = {
    [XNODED_CREATE] = {XNODED_POST, "create"},
    [XNODED_CANCEL] = {XNODED_DELETE, "cancel"},
    [XNODED_DROP] = {XNODED_DELETE, "drop"},
    [XNODED_DRAIN] = {XNODED_POST, "drain"},
    [XNODED_UNDRAIN] = {XNODED_POST, "undrain"},
    [XNODED_STATUS] = {XNODED_GET, "status"},
    [XNODED_TARGET_CHECK] = {XNODED_POST, "target check"},
    [XNODED_TASK_CHECK] = {XNODED_POST, "task check"},
    [XNODED_TASK_PROPOSE] = {XNODED_POST, "task propose"},
    [XNODED_CONTROL_CHANGED] = {XNODED_POST, "control changed"},
    [XNODED_TASK_START] = {XNODED_POST, "task start"},
    [XNODED_TASK_STOP] = {XNODED_DELETE, "task stop"},
    [XNODED_TASK_DROP] = {XNODED_DELETE, "task drop"},
    [XNODED_TASK_CLEANUP] = {XNODED_POST, "task cleanup"},
    [XNODED_REBALANCE_MANUAL] = {XNODED_POST, "manual rebalance"},
    [XNODED_REBALANCE_AUTO] = {XNODED_POST, "auto rebalance"},
    [XNODED_AGENT_ADD] = {XNODED_POST, "agent add"},
    [XNODED_AGENT_DROP] = {XNODED_DELETE, "agent drop"},
};

typedef enum { XNODED_WRITE_OK, XNODED_WRITE_NO_MEMORY, XNODED_WRITE_TOO_LARGE } EXnodedWriteResult;

typedef struct {
  CURL              *curl;
  char              *data;
  size_t             dataLen;
  EXnodedWriteResult writeResult;
  long               status;
  bool               isJson;
} SCurlResp;

static STrans *mndXnodeTransCreate(SMnode *pMnode, ETrnPolicy policy, ETrnConflct conflict, const SRpcMsg *pReq,
                                   const char *opername, EOperType oper);

const int32_t defaultTimeout = 1000;
const int32_t migrationTimeout = 60000;
const int32_t createXnodeHttpTimeout = 7000;
static const char xnodeDrainStatus[] = "drain";

/** xnodes systable actions */
SSdbRaw *mndXnodeActionEncode(SXnodeObj *pObj);
SSdbRow *mndXnodeActionDecode(SSdbRaw *pRaw);
int32_t  mndXnodeActionInsert(SSdb *pSdb, SXnodeObj *pObj);
int32_t  mndXnodeActionUpdate(SSdb *pSdb, SXnodeObj *pOld, SXnodeObj *pNew);
int32_t  mndXnodeActionDelete(SSdb *pSdb, SXnodeObj *pObj);

/** @section xnodes request handlers */
static int32_t mndProcessCreateXnodeReq(SRpcMsg *pReq);
static int32_t mndProcessUpdateXnodeReq(SRpcMsg *pReq);
static int32_t mndProcessDropXnodeReq(SRpcMsg *pReq);
static int32_t mndProcessDrainXnodeReq(SRpcMsg *pReq);
static int32_t mndProcessUndrainXnodeReq(SRpcMsg *pReq);
static int32_t mndDropXnode(SMnode *pMnode, SRpcMsg *pReq, SXnodeObj *pObj, bool force);
static int32_t mndDropXnodeUserPass(SMnode *pMnode, SRpcMsg *pReq);
static int32_t mndProcessRestartXnodeReq(SRpcMsg *pReq);
static int32_t mndRetrieveXnodes(SRpcMsg *pReq, SShowObj *pShow, SSDataBlock *pBlock, int32_t rows);
static void    mndCancelGetNextXnode(SMnode *pMnode, void *pIter);

/** @section xnode task handlers */
SSdbRaw *mndXnodeTaskActionEncode(SXnodeTaskObj *pObj);
SSdbRow *mndXnodeTaskActionDecode(SSdbRaw *pRaw);
int32_t  mndXnodeTaskActionInsert(SSdb *pSdb, SXnodeTaskObj *pObj);
int32_t  mndXnodeTaskActionUpdate(SSdb *pSdb, SXnodeTaskObj *pOld, SXnodeTaskObj *pNew);
bool     mndXnodeIsLegacyDatabaseSink(const SXnodeTaskObj *pTask);
int32_t  mndXnodeEncodedDsnPartLen(const char *value, int32_t valueLen, int32_t *pEncodedLen);
void     mndXnodeEncodeDsnPart(char *dst, int32_t *pOffset, const char *value, int32_t valueLen);
int32_t  mndXnodeTaskActionDelete(SSdb *pSdb, SXnodeTaskObj *pObj);

typedef struct {
  int32_t id;
  bool    draining;
} SXnodeCheckRoute;

static int32_t mndProcessCreateXnodeTaskReq(SRpcMsg *pReq);
static bool mndXnodeIsRdbTask(const SXnodeTaskObj *pTask);
static bool mndXnodeIsRdbTaskDsns(const char *sourceDsn, int32_t sourceDsnLen, const char *sinkDsn,
                                 int32_t sinkDsnLen);
static int32_t mndValidateXnodeTaskReq(SRpcMsg *pReq, SMCreateXnodeTaskReq *pCreateReq, int8_t type,
                                      const SXnodeTaskObj *pOld);
static int32_t mndXnodeBuildTaskCheckBody(SRpcMsg *pReq, SMCreateXnodeTaskReq *pCreateReq, int8_t type,
                                         const SXnodeTaskObj *pOld, const char *labels, SXnodeCheckRoute *route,
                                         char **ppBody);
static int32_t mndXnodeSendTaskCheck(SRpcMsg *pReq, const char *body);
static int32_t mndProcessStartXnodeTaskReq(SRpcMsg *pReq);
static int32_t mndProcessEditXnodeTaskReq(SRpcMsg *pReq);
static int32_t mndProcessStopXnodeTaskReq(SRpcMsg *pReq);
static int32_t mndProcessUpdateXnodeTaskReq(SRpcMsg *pReq);
static int32_t mndProcessDropXnodeTaskReq(SRpcMsg *pReq);
static int32_t mndDropXnodeTask(SMnode *pMnode, SRpcMsg *pReq, SXnodeTaskObj *pTask);
static int32_t mndRetrieveXnodeTasks(SRpcMsg *pReq, SShowObj *pShow, SSDataBlock *pBlock, int32_t rows);
static void    mndCancelGetNextXnodeTask(SMnode *pMnode, void *pIter);

static int32_t mndXnodeCheckCreateTaskSixStar(const SMCreateXnodeTaskReq *pCreate);
static int32_t mndXnodeCheckCreateJobSixStar(const SMCreateXnodeJobReq *pCreate);
int32_t mndXnodeMergeUpdateTaskSixStar(const SXnodeTaskObj *pOld, const SMUpdateXnodeTaskReq *pUpdate,
                                          char **ppMergedSource, int32_t *pMergedSourceLen, char **ppMergedSink,
                                          int32_t *pMergedSinkLen);
static int32_t mndXnodeMergeUpdateJobSixStar(const SXnodeJobObj *pOld, const SMUpdateXnodeJobReq *pUpdate,
                                             char **ppMergedConfig, int32_t *pMergedConfigLen);

/** @section xnode task job handlers */
SSdbRaw *mndXnodeJobActionEncode(SXnodeJobObj *pObj);
SSdbRow *mndXnodeJobActionDecode(SSdbRaw *pRaw);
int32_t  mndXnodeJobActionInsert(SSdb *pSdb, SXnodeJobObj *pObj);
int32_t  mndXnodeJobActionUpdate(SSdb *pSdb, SXnodeJobObj *pOld, SXnodeJobObj *pNew);
int32_t  mndXnodeJobActionDelete(SSdb *pSdb, SXnodeJobObj *pObj);

static int32_t mndProcessCreateXnodeJobReq(SRpcMsg *pReq);
static int32_t mndProcessUpdateXnodeJobReq(SRpcMsg *pReq);
static int32_t mndProcessRebalanceXnodeJobReq(SRpcMsg *pReq);
static int32_t mndProcessRebalanceXnodeJobsWhereReq(SRpcMsg *pReq);
static int32_t mndProcessDropXnodeJobReq(SRpcMsg *pReq);
static int32_t mndRetrieveXnodeJobs(SRpcMsg *pReq, SShowObj *pShow, SSDataBlock *pBlock, int32_t rows);
static void    mndCancelGetNextXnodeJob(SMnode *pMnode, void *pIter);

/** @section xnode user pass handlers */
SSdbRaw *mndXnodeUserPassActionEncode(SXnodeUserPassObj *pObj);
SSdbRow *mndXnodeUserPassActionDecode(SSdbRaw *pRaw);
int32_t  mndXnodeUserPassActionInsert(SSdb *pSdb, SXnodeUserPassObj *pObj);
int32_t  mndXnodeUserPassActionUpdate(SSdb *pSdb, SXnodeUserPassObj *pOld, SXnodeUserPassObj *pNew);
int32_t  mndXnodeUserPassActionDelete(SSdb *pSdb, SXnodeUserPassObj *pObj);

/** @section xnode agent handlers */
SSdbRaw *mndXnodeAgentActionEncode(SXnodeAgentObj *pObj);
SSdbRow *mndXnodeAgentActionDecode(SSdbRaw *pRaw);
int32_t  mndXnodeAgentActionInsert(SSdb *pSdb, SXnodeAgentObj *pObj);
int32_t  mndXnodeAgentActionUpdate(SSdb *pSdb, SXnodeAgentObj *pOld, SXnodeAgentObj *pNew);
int32_t  mndXnodeAgentActionDelete(SSdb *pSdb, SXnodeAgentObj *pObj);

static int32_t mndProcessCreateXnodeAgentReq(SRpcMsg *pReq);
static int32_t mndProcessUpdateXnodeAgentReq(SRpcMsg *pReq);
static int32_t mndProcessDropXnodeAgentReq(SRpcMsg *pReq);
static int32_t mndRetrieveXnodeAgents(SRpcMsg *pReq, SShowObj *pShow, SSDataBlock *pBlock, int32_t rows);
static void    mndCancelGetNextXnodeAgent(SMnode *pMnode, void *pIter);

/** @section xnoded mgmt */
int32_t mndStartXnoded(SMnode *pMnode, const char *user, const char *pass, const char *token);
static int32_t mndRestartXnoded(SMnode *pMnode, const SMUpdateXnodeReq *pUpdate);
static int32_t mndXnodedPerform(EXnodedMethod method, const char *url, int64_t timeout, const char *body,
                                 const char *socketPath, SCurlResp *pRsp);

/** @section others */
SXnodeTaskObj *mndAcquireXnodeTask(SMnode *pMnode, int32_t tid);
static int32_t mndSetDropXnodeJobInfoToTrans(STrans *pTrans, SXnodeJobObj *pObj, bool force);
SXnodeJobObj  *mndAcquireXnodeJob(SMnode *pMnode, int32_t jid);
void           mndReleaseXnodeJob(SMnode *pMnode, SXnodeJobObj *pObj);
static int32_t mndValidateXnodePermissions(SMnode *pMnode, SRpcMsg *pReq, EOperType oper);
static int32_t mndXnodeCheckTaskObjPrivilegeByUser(SMnode *pMnode, SUserObj *curUser,
                                                   SXnodeTaskObj *pTask, EPrivType priv);
static int32_t mndXnodeCheckTaskObjPrivilege(SMnode *pMnode, const char *user, SXnodeTaskObj *pTask,
                                             EPrivType priv);
static int32_t mndXnodeCheckJobObjPrivilegeByUser(SMnode *pMnode, SUserObj *curUser,
                                                  SXnodeJobObj *pJob, EPrivType priv);
static int32_t mndXnodeCheckJobObjPrivilege(SMnode *pMnode, const char *user, SXnodeJobObj *pJob, EPrivType priv);

// Applying a committed row, restoring a snapshot and reserving an ID on the
// write worker may only advance this cache. Gaps do not convey plan progress.
static void mndObserveXnodeJobId(SMnode *pMnode, int32_t id) {
  int32_t current = atomic_load_32(&pMnode->xnodeJobHighWater);
  while (current < id) {
    int32_t previous = atomic_val_compare_exchange_32(&pMnode->xnodeJobHighWater, current, id);
    if (previous == current) break;
    current = previous;
  }
}

// The caller holds the Task latch or is initializing an unpublished row.
static int64_t mndXnodeViewRevision(const SXnodeTaskObj *task) {
  int64_t revision = 0;
  memcpy(&revision, task->viewRevision, sizeof(revision));
  return revision;
}

static void mndAdvanceXnodeView(SXnodeTaskObj *task) {
  int64_t revision = mndXnodeViewRevision(task);
  // A saturated revision can no longer distinguish two reads. Fail closed.
  if (revision == INT64_MAX) return;
  ++revision;
  memcpy(task->viewRevision, &revision, sizeof(revision));
}

static int32_t mndXnodeJobCount(SXnodeTaskObj *task) {
  taosRLockLatch(&task->lock);
  int32_t count = task->jobCount;
  taosRUnLockLatch(&task->lock);
  return count;
}

static void mndInvalidateXnodeDrain(SSdb *sdb) {
  if (sdb != NULL) (void)atomic_add_fetch_64(&sdb->pMnode->xnodeDrainRevision, 1);
}

static bool mndXnodeLiveObservation(const char *status) {
  return status != NULL && (strcmp(status, "running") == 0 || strcmp(status, "tick") == 0 ||
                            strcmp(status, "queued") == 0 || strcmp(status, "-") == 0);
}

static bool mndXnodeSamePlacement(const SXnodeTaskObj *before, const SXnodeTaskObj *after) {
  return before->executionVersion > 0 && before->executionVersion == after->executionVersion &&
         before->desiredState == XNODE_TASK_DESIRED_STATE_RUNNING && before->desiredState == after->desiredState &&
         before->planSize == after->planSize && before->planSize >= 0 && before->xnodeId == after->xnodeId &&
         before->via == after->via && mndXnodeLiveObservation(before->status) && mndXnodeLiveObservation(after->status);
}

static int32_t mndXnodeTaskDropped(SSdb *sdb, void *obj) {
  mndInvalidateXnodeDrain(sdb);
  return TSDB_CODE_SUCCESS;
}

// Count membership, not allocation or a retained reference. A creating or
// dropping row is counted too: no decision consumes the count until all
// transactions touching this Task have reached a terminal state.
static void mndObserveXnodeJobChange(SSdb *sdb, int32_t taskId, int32_t delta) {
  if (delta != 0) mndInvalidateXnodeDrain(sdb);
  int32_t saved = terrno;
  SXnodeTaskObj *parent = sdbAcquireNotReadyObj(sdb, SDB_XNODE_TASK, &taskId);
  if (parent != NULL) {
    taosWLockLatch(&parent->lock);
    parent->jobCount += delta;
    mndAdvanceXnodeView(parent);
    taosWUnLockLatch(&parent->lock);
    sdbRelease(sdb, parent);
  }
  terrno = saved;
}

static int32_t mndXnodeJobDropped(SSdb *sdb, void *obj) {
  const SXnodeJobObj *job = obj;
  mndObserveXnodeJobChange(sdb, job->taskId, -1);
  return 0;
}

static void mndRebuildXnodeJobCounts(SSdb *sdb) {
  // Snapshot order is not parent-first. Include non-ready rows so that a
  // replayed rollback or commit can remove them exactly once.
  void *iter = NULL;
  void *row = NULL;
  ESdbStatus status = 0;
  while ((iter = sdbFetchAll(sdb, SDB_XNODE_TASK, iter, &row, &status, true)) != NULL) {
    SXnodeTaskObj *task = row;
    taosWLockLatch(&task->lock);
    task->jobCount = 0;
    taosWUnLockLatch(&task->lock);
    sdbRelease(sdb, row);
  }
  // Each SDB table owns its iterator state.  Do not carry the exhausted Task
  // iterator into the Job table: an implementation is allowed to use table
  // specific cursor state and would otherwise skip the first Job row.
  iter = NULL;
  while ((iter = sdbFetchAll(sdb, SDB_XNODE_JOB, iter, &row, &status, true)) != NULL) {
    mndObserveXnodeJobChange(sdb, ((SXnodeJobObj *)row)->taskId, 1);
    sdbRelease(sdb, row);
  }
}

static int32_t mndXnodeJobSnapshotLoaded(SSdb *pSdb, SSdbRaw *pRaw, int32_t phase) {
  // Read the header only during file load, never concurrently with SDB
  // inserts. Even a snapshot with no remaining jobs retains the high water.
  if (phase == 2) {
    int64_t high = pSdb->maxId[SDB_XNODE_JOB];
    mndObserveXnodeJobId(pSdb->pMnode, high < 0 || high > INT32_MAX ? INT32_MAX : (int32_t)high);
    mndRebuildXnodeJobCounts(pSdb);
  }
  return 0;  // never filter rows
}

static int32_t mndReserveXnodeJobId(SMnode *pMnode, int32_t *id) {
  int32_t current = atomic_load_32(&pMnode->xnodeJobHighWater);
  while (current < INT32_MAX) {
    int32_t previous = atomic_val_compare_exchange_32(&pMnode->xnodeJobHighWater, current, current + 1);
    if (previous == current) {
      *id = current + 1;
      return TSDB_CODE_SUCCESS;
    }
    current = previous;
  }
  return TSDB_CODE_OUT_OF_RANGE;
}

static int32_t mndProcessXnodeReplicaCheck(SRpcMsg *pReq);
static int32_t mndProcessXnodeConfirmation(SRpcMsg *pReq);

int32_t mndInitXnode(SMnode *pMnode) {
  SSdbTable table = {
      .sdbType = SDB_XNODE,
      .keyType = SDB_KEY_INT32,
      .encodeFp = (SdbEncodeFp)mndXnodeActionEncode,
      .decodeFp = (SdbDecodeFp)mndXnodeActionDecode,
      .insertFp = (SdbInsertFp)mndXnodeActionInsert,
      .updateFp = (SdbUpdateFp)mndXnodeActionUpdate,
      .deleteFp = (SdbDeleteFp)mndXnodeActionDelete,
  };

  int32_t code = sdbSetTable(pMnode->pSdb, table);
  if (code != 0) {
    return code;
  }

  SSdbTable tasks = {
      .sdbType = SDB_XNODE_TASK,
      .keyType = SDB_KEY_INT32,
      .encodeFp = (SdbEncodeFp)mndXnodeTaskActionEncode,
      .decodeFp = (SdbDecodeFp)mndXnodeTaskActionDecode,
      .insertFp = (SdbInsertFp)mndXnodeTaskActionInsert,
      .updateFp = (SdbUpdateFp)mndXnodeTaskActionUpdate,
      .deleteFp = (SdbDeleteFp)mndXnodeTaskActionDelete,
      .dropFp = mndXnodeTaskDropped,
  };

  code = sdbSetTable(pMnode->pSdb, tasks);
  if (code != 0) {
    return code;
  }

  SSdbTable jobs = {
      .sdbType = SDB_XNODE_JOB,
      .keyType = SDB_KEY_INT32,
      .loadFilterFp = mndXnodeJobSnapshotLoaded,
      .encodeFp = (SdbEncodeFp)mndXnodeJobActionEncode,
      .decodeFp = (SdbDecodeFp)mndXnodeJobActionDecode,
      .insertFp = (SdbInsertFp)mndXnodeJobActionInsert,
      .updateFp = (SdbUpdateFp)mndXnodeJobActionUpdate,
      .deleteFp = (SdbDeleteFp)mndXnodeJobActionDelete,
      .dropFp = mndXnodeJobDropped,
  };

  code = sdbSetTable(pMnode->pSdb, jobs);
  if (code != 0) {
    return code;
  }

  SSdbTable agents = {
      .sdbType = SDB_XNODE_AGENT,
      .keyType = SDB_KEY_INT32,
      .encodeFp = (SdbEncodeFp)mndXnodeAgentActionEncode,
      .decodeFp = (SdbDecodeFp)mndXnodeAgentActionDecode,
      .insertFp = (SdbInsertFp)mndXnodeAgentActionInsert,
      .updateFp = (SdbUpdateFp)mndXnodeAgentActionUpdate,
      .deleteFp = (SdbDeleteFp)mndXnodeAgentActionDelete,
  };

  code = sdbSetTable(pMnode->pSdb, agents);
  if (code != 0) {
    return code;
  }

  SSdbTable userPass = {
      .sdbType = SDB_XNODE_USER_PASS,
      .keyType = SDB_KEY_INT32,
      .encodeFp = (SdbEncodeFp)mndXnodeUserPassActionEncode,
      .decodeFp = (SdbDecodeFp)mndXnodeUserPassActionDecode,
      .insertFp = (SdbInsertFp)mndXnodeUserPassActionInsert,
      .updateFp = (SdbUpdateFp)mndXnodeUserPassActionUpdate,
      .deleteFp = (SdbDeleteFp)mndXnodeUserPassActionDelete,
  };

  code = sdbSetTable(pMnode->pSdb, userPass);
  if (code != 0) {
    return code;
  }

  mndSetMsgHandle(pMnode, TDMT_MND_CREATE_XNODE, mndProcessCreateXnodeReq);
  mndSetMsgHandle(pMnode, TDMT_MND_UPDATE_XNODE, mndProcessUpdateXnodeReq);
  mndSetMsgHandle(pMnode, TDMT_MND_DROP_XNODE, mndProcessDropXnodeReq);
  mndSetMsgHandle(pMnode, TDMT_MND_DRAIN_XNODE, mndProcessDrainXnodeReq);
  mndSetMsgHandle(pMnode, TDMT_MND_UNDRAIN_XNODE, mndProcessUndrainXnodeReq);
  mndSetMsgHandle(pMnode, TDMT_MND_RESTART_XNODE, mndProcessRestartXnodeReq);
  mndSetMsgHandle(pMnode, TDMT_MND_XNODE_CHECK_REPLICA, mndProcessXnodeReplicaCheck);
  mndSetMsgHandle(pMnode, TDMT_MND_XNODE_CONFIRM_CONTROLLER, mndProcessXnodeConfirmation);
  mndAddShowRetrieveHandle(pMnode, TSDB_MGMT_TABLE_XNODES, mndRetrieveXnodes);
  mndAddShowFreeIterHandle(pMnode, TSDB_MGMT_TABLE_XNODES, mndCancelGetNextXnode);

  mndSetMsgHandle(pMnode, TDMT_MND_CREATE_XNODE_TASK, mndProcessCreateXnodeTaskReq);
  mndSetMsgHandle(pMnode, TDMT_MND_START_XNODE_TASK, mndProcessStartXnodeTaskReq);
  mndSetMsgHandle(pMnode, TDMT_MND_EDIT_XNODE_TASK, mndProcessEditXnodeTaskReq);
  mndSetMsgHandle(pMnode, TDMT_MND_STOP_XNODE_TASK, mndProcessStopXnodeTaskReq);
  mndSetMsgHandle(pMnode, TDMT_MND_UPDATE_XNODE_TASK, mndProcessUpdateXnodeTaskReq);
  mndSetMsgHandle(pMnode, TDMT_MND_DROP_XNODE_TASK, mndProcessDropXnodeTaskReq);
  mndAddShowRetrieveHandle(pMnode, TSDB_MGMT_TABLE_XNODE_TASKS, mndRetrieveXnodeTasks);
  mndAddShowFreeIterHandle(pMnode, TSDB_MGMT_TABLE_XNODE_TASKS, mndCancelGetNextXnodeTask);

  mndSetMsgHandle(pMnode, TDMT_MND_CREATE_XNODE_JOB, mndProcessCreateXnodeJobReq);
  mndSetMsgHandle(pMnode, TDMT_MND_UPDATE_XNODE_JOB, mndProcessUpdateXnodeJobReq);
  mndSetMsgHandle(pMnode, TDMT_MND_REBALANCE_XNODE_JOB, mndProcessRebalanceXnodeJobReq);
  mndSetMsgHandle(pMnode, TDMT_MND_REBALANCE_XNODE_JOBS_WHERE, mndProcessRebalanceXnodeJobsWhereReq);
  mndSetMsgHandle(pMnode, TDMT_MND_DROP_XNODE_JOB, mndProcessDropXnodeJobReq);
  mndAddShowRetrieveHandle(pMnode, TSDB_MGMT_TABLE_XNODE_JOBS, mndRetrieveXnodeJobs);
  mndAddShowFreeIterHandle(pMnode, TSDB_MGMT_TABLE_XNODE_JOBS, mndCancelGetNextXnodeJob);

  mndSetMsgHandle(pMnode, TDMT_MND_CREATE_XNODE_AGENT, mndProcessCreateXnodeAgentReq);
  mndSetMsgHandle(pMnode, TDMT_MND_UPDATE_XNODE_AGENT, mndProcessUpdateXnodeAgentReq);
  mndSetMsgHandle(pMnode, TDMT_MND_DROP_XNODE_AGENT, mndProcessDropXnodeAgentReq);
  mndAddShowRetrieveHandle(pMnode, TSDB_MGMT_TABLE_XNODE_AGENTS, mndRetrieveXnodeAgents);
  mndAddShowFreeIterHandle(pMnode, TSDB_MGMT_TABLE_XNODE_AGENTS, mndCancelGetNextXnodeAgent);

  return 0;
}

/** tools section **/

int32_t xnodeCheckPasswordFmt(const char *pwd) {
  if (pwd == NULL) {
    return TSDB_CODE_MND_INVALID_PASS_FORMAT;
  }
  if (tsEnableAdvancedSecurity == 0 && strcmp(pwd, "taosdata") == 0) {
    return 0;
  }

  if (tsEnableStrongPassword == 0) {
    for (char c = *pwd; c != 0; c = *(++pwd)) {
      if (c == ' ' || c == '\'' || c == '\"' || c == '`' || c == '\\') {
        return TSDB_CODE_MND_INVALID_PASS_FORMAT;
      }
    }
    return 0;
  }

  int32_t len = strlen(pwd);
  if (len < TSDB_PASSWORD_MIN_LEN) {
    return TSDB_CODE_PAR_PASSWD_TOO_SHORT_OR_EMPTY;
  }

  if (len > TSDB_PASSWORD_MAX_LEN) {
    return TSDB_CODE_PAR_NAME_OR_PASSWD_TOO_LONG;
  }

  if (taosIsComplexString(pwd)) {
    return 0;
  }

  return TSDB_CODE_MND_INVALID_PASS_FORMAT;
}

static void swapFields(int32_t *newLen, char **ppNewStr, int32_t *oldLen, char **ppOldStr) {
  if (*newLen > 0) {
    int32_t tempLen = *newLen;
    *newLen = *oldLen;
    *oldLen = tempLen;

    char *tempStr = *ppNewStr;
    *ppNewStr = *ppOldStr;
    *ppOldStr = tempStr;
  }
}

/** xnode section **/

void mndCleanupXnode(SMnode *pMnode) {}

SXnodeObj *mndAcquireXnode(SMnode *pMnode, int32_t xnodeId) {
  SXnodeObj *pObj = sdbAcquire(pMnode->pSdb, SDB_XNODE, &xnodeId);
  if (pObj == NULL && terrno == TSDB_CODE_SDB_OBJ_NOT_THERE) {
    terrno = TSDB_CODE_MND_XNODE_NOT_EXIST;
  }
  return pObj;
}

void mndReleaseXnode(SMnode *pMnode, SXnodeObj *pObj) {
  SSdb *pSdb = pMnode->pSdb;
  sdbRelease(pSdb, pObj);
}

SSdbRaw *mndXnodeActionEncode(SXnodeObj *pObj) {
  int32_t code = 0;
  int32_t lino = 0;
  terrno = TSDB_CODE_OUT_OF_MEMORY;

  if (NULL == pObj) {
    terrno = TSDB_CODE_INVALID_PARA;
    return NULL;
  }

  int32_t rawDataLen = sizeof(SXnodeObj) + TSDB_XNODE_RESERVE_SIZE + pObj->urlLen + pObj->statusLen;

  SSdbRaw *pRaw = sdbAllocRaw(SDB_XNODE, TSDB_XNODE_VER_NUMBER, rawDataLen);
  if (pRaw == NULL) goto _OVER;

  int32_t dataPos = 0;
  SDB_SET_INT32(pRaw, dataPos, pObj->id, _OVER)
  SDB_SET_INT32(pRaw, dataPos, pObj->urlLen, _OVER)
  SDB_SET_BINARY(pRaw, dataPos, pObj->url, pObj->urlLen, _OVER)
  SDB_SET_INT32(pRaw, dataPos, pObj->statusLen, _OVER)
  SDB_SET_BINARY(pRaw, dataPos, pObj->status, pObj->statusLen, _OVER)
  SDB_SET_INT64(pRaw, dataPos, pObj->createTime, _OVER)
  SDB_SET_INT64(pRaw, dataPos, pObj->updateTime, _OVER)

  SDB_SET_RESERVE(pRaw, dataPos, TSDB_XNODE_RESERVE_SIZE, _OVER)

  terrno = 0;

_OVER:
  if (terrno != 0) {
    mError("xnode:%d, failed to encode to raw:%p since %s", pObj->id, pRaw, terrstr());
    sdbFreeRaw(pRaw);
    return NULL;
  }

  mTrace("xnode:%d, encode to raw:%p, row:%p", pObj->id, pRaw, pObj);
  return pRaw;
}

SSdbRow *mndXnodeActionDecode(SSdbRaw *pRaw) {
  int32_t code = 0;
  int32_t lino = 0;
  terrno = TSDB_CODE_OUT_OF_MEMORY;
  SSdbRow   *pRow = NULL;
  SXnodeObj *pObj = NULL;

  if (NULL == pRaw) {
    terrno = TSDB_CODE_INVALID_PARA;
    return NULL;
  }

  int8_t sver = 0;
  if (sdbGetRawSoftVer(pRaw, &sver) != 0) goto _OVER;

  if (sver != TSDB_XNODE_VER_NUMBER) {
    terrno = TSDB_CODE_SDB_INVALID_DATA_VER;
    goto _OVER;
  }

  pRow = sdbAllocRow(sizeof(SXnodeObj));
  if (pRow == NULL) goto _OVER;

  pObj = sdbGetRowObj(pRow);
  if (pObj == NULL) goto _OVER;

  int32_t dataPos = 0;
  SDB_GET_INT32(pRaw, dataPos, &pObj->id, _OVER)
  SDB_GET_INT32(pRaw, dataPos, &pObj->urlLen, _OVER)
  if (pObj->urlLen > 0) {
    pObj->url = taosMemoryCalloc(1, pObj->urlLen + 1);
    if (pObj->url == NULL) goto _OVER;
    SDB_GET_BINARY(pRaw, dataPos, pObj->url, pObj->urlLen, _OVER)
  } else {
    pObj->url = NULL;
  }
  SDB_GET_INT32(pRaw, dataPos, &pObj->statusLen, _OVER)
  if (pObj->statusLen > 0) {
    pObj->status = taosMemoryCalloc(1, pObj->statusLen + 1);
    if (pObj->status == NULL) goto _OVER;
    SDB_GET_BINARY(pRaw, dataPos, pObj->status, pObj->statusLen, _OVER)
  } else {
    pObj->status = NULL;
  }
  SDB_GET_INT64(pRaw, dataPos, &pObj->createTime, _OVER)
  SDB_GET_INT64(pRaw, dataPos, &pObj->updateTime, _OVER)

  SDB_GET_RESERVE(pRaw, dataPos, TSDB_XNODE_RESERVE_SIZE, _OVER)

  terrno = 0;

_OVER:
  if (terrno != 0) {
    mError("xnode:%d, failed to decode from raw:%p since %s", pObj == NULL ? 0 : pObj->id, pRaw, terrstr());
    if (pObj != NULL) {
      taosMemoryFreeClear(pObj->url);
    }
    taosMemoryFreeClear(pRow);
    return NULL;
  }

  mTrace("xnode:%d, decode from raw:%p, row:%p", pObj->id, pRaw, pObj);
  return pRow;
}

static void mndFreeXnode(SXnodeObj *pObj) {
  if (pObj == NULL) return;
  if (pObj->url != NULL) {
    taosMemoryFreeClear(pObj->url);
  }
  if (pObj->status != NULL) {
    taosMemoryFreeClear(pObj->status);
  }
}

int32_t mndXnodeActionInsert(SSdb *pSdb, SXnodeObj *pObj) {
  mDebug("xnode:%d, perform insert action, row:%p", pObj->id, pObj);
  return 0;
}

int32_t mndXnodeActionDelete(SSdb *pSdb, SXnodeObj *pObj) {
  mDebug("xnode:%d, perform delete action, row:%p", pObj->id, pObj);
  mndFreeXnode(pObj);
  return 0;
}

int32_t mndXnodeActionUpdate(SSdb *pSdb, SXnodeObj *pOld, SXnodeObj *pNew) {
  mDebug("xnode:%d, perform update action, old row:%p new row:%p", pOld->id, pOld, pNew);

  taosWLockLatch(&pOld->lock);
  swapFields(&pNew->statusLen, &pNew->status, &pOld->statusLen, &pOld->status);
  if (pNew->updateTime > pOld->updateTime) {
    pOld->updateTime = pNew->updateTime;
  }
  taosWUnLockLatch(&pOld->lock);

  return 0;
}

void mndReleaseXnodeUserPass(SMnode *pMnode, SXnodeUserPassObj *pObj) {
  SSdb *pSdb = pMnode->pSdb;
  sdbRelease(pSdb, pObj);
}

SXnodeUserPassObj *mndAcquireFirstXnodeUserPass(SMnode *pMnode) {
  SSdb *pSdb = pMnode->pSdb;

  void *pIter = NULL;
  while (1) {
    SXnodeUserPassObj *pObj = NULL;
    pIter = sdbFetch(pSdb, SDB_XNODE_USER_PASS, pIter, (void **)&pObj);
    if (pIter == NULL) break;

    if (pObj != NULL) {
      sdbCancelFetch(pSdb, pIter);
      return pObj;
    }

    sdbRelease(pSdb, pObj);
  }
  terrno = TSDB_CODE_MND_XNODE_USER_PASS_NOT_EXIST;
  return NULL;
}

static int32_t mndSetCreateXnodeUserPassRedoLogs(STrans *pTrans, SXnodeUserPassObj *pObj) {
  int32_t  code = 0;
  SSdbRaw *pRedoRaw = mndXnodeUserPassActionEncode(pObj);
  if (pRedoRaw == NULL) {
    code = TSDB_CODE_MND_RETURN_VALUE_NULL;
    if (terrno != 0) code = terrno;
    TAOS_RETURN(code);
  }
  TAOS_CHECK_RETURN(mndTransAppendRedolog(pTrans, pRedoRaw));
  TAOS_CHECK_RETURN(sdbSetRawStatus(pRedoRaw, SDB_STATUS_CREATING));
  TAOS_RETURN(code);
}

static int32_t mndSetCreateXnodeUserPassUndoLogs(STrans *pTrans, SXnodeUserPassObj *pObj) {
  int32_t  code = 0;
  SSdbRaw *pUndoRaw = mndXnodeUserPassActionEncode(pObj);
  if (pUndoRaw == NULL) {
    code = terrno;
    TAOS_RETURN(code);
  }
  TAOS_CHECK_RETURN(mndTransAppendUndolog(pTrans, pUndoRaw));
  TAOS_CHECK_RETURN(sdbSetRawStatus(pUndoRaw, SDB_STATUS_DROPPED));
  TAOS_RETURN(code);
}

static int32_t mndSetCreateXnodeUserPassCommitLogs(STrans *pTrans, SXnodeUserPassObj *pObj) {
  int32_t  code = 0;
  SSdbRaw *pCommitRaw = mndXnodeUserPassActionEncode(pObj);
  if (pCommitRaw == NULL) {
    code = TSDB_CODE_MND_RETURN_VALUE_NULL;
    if (terrno != 0) code = terrno;
    TAOS_RETURN(code);
  }
  TAOS_CHECK_RETURN(mndTransAppendCommitlog(pTrans, pCommitRaw));
  TAOS_CHECK_RETURN(sdbSetRawStatus(pCommitRaw, SDB_STATUS_READY));
  TAOS_RETURN(code);
}

static int32_t mndSetCreateXnodeRedoLogs(STrans *pTrans, SXnodeObj *pObj) {
  int32_t  code = 0;
  SSdbRaw *pRedoRaw = mndXnodeActionEncode(pObj);
  if (pRedoRaw == NULL) {
    code = TSDB_CODE_MND_RETURN_VALUE_NULL;
    if (terrno != 0) code = terrno;
    TAOS_RETURN(code);
  }
  TAOS_CHECK_RETURN(mndTransAppendRedolog(pTrans, pRedoRaw));
  TAOS_CHECK_RETURN(sdbSetRawStatus(pRedoRaw, SDB_STATUS_CREATING));
  TAOS_RETURN(code);
}

static int32_t mndSetCreateXnodeUndoLogs(STrans *pTrans, SXnodeObj *pObj) {
  int32_t  code = 0;
  SSdbRaw *pUndoRaw = mndXnodeActionEncode(pObj);
  if (pUndoRaw == NULL) {
    code = TSDB_CODE_MND_RETURN_VALUE_NULL;
    if (terrno != 0) code = terrno;
    TAOS_RETURN(code);
  }
  TAOS_CHECK_RETURN(mndTransAppendUndolog(pTrans, pUndoRaw));
  TAOS_CHECK_RETURN(sdbSetRawStatus(pUndoRaw, SDB_STATUS_DROPPED));
  TAOS_RETURN(code);
}

static int32_t mndSetCreateXnodeCommitLogs(STrans *pTrans, SXnodeObj *pObj) {
  int32_t  code = 0;
  SSdbRaw *pCommitRaw = mndXnodeActionEncode(pObj);
  if (pCommitRaw == NULL) {
    code = TSDB_CODE_MND_RETURN_VALUE_NULL;
    if (terrno != 0) code = terrno;
    TAOS_RETURN(code);
  }
  TAOS_CHECK_RETURN(mndTransAppendCommitlog(pTrans, pCommitRaw));
  TAOS_CHECK_RETURN(sdbSetRawStatus(pCommitRaw, SDB_STATUS_READY));
  TAOS_RETURN(code);
}

// Read just the target from a pending commit. The variable field before
// via and xnodeId is Task.status or Job.config. Do not allocate or decode
// potentially large Job configs while traversing SDB_TRANS.
static bool mndPendingXnodeOwner(SSdbRaw *raw, int32_t *owner) {
  int32_t offset = raw->type == SDB_XNODE_TASK ? sizeof(int32_t) + 2 * sizeof(int64_t) : 2 * sizeof(int32_t);
  int32_t length = 0;
  if ((raw->sver != TSDB_XNODE_VER_NUMBER && raw->sver != TSDB_XNODE_EXEC_VER) ||
      raw->dataLen < offset + 3 * (int32_t)sizeof(int32_t) ||
      sdbGetRawInt32(raw, offset, &length) != 0 || length < 0 ||
      length > raw->dataLen - offset - 3 * (int32_t)sizeof(int32_t)) return false;
  return sdbGetRawInt32(raw, offset + length + 2 * sizeof(int32_t), owner) == 0;
}

static bool mndVisitXnodeTarget(SMnode *node, void *obj, void *key, void *checkAssignments, void *result) {
  const STrans *trans = obj;
  int32_t wanted = *(int32_t *)key;
  int32_t count = taosArrayGetSize(trans->commitActions);
  for (int32_t i = 0; i < count; ++i) {
    const STransAction *action = taosArrayGet(trans->commitActions, i);
    if (action->actionType != TRANS_ACTION_RAW || action->pRaw == NULL) continue;
    SSdbRaw *raw = action->pRaw;
    int32_t id = 0;
    if (raw->type == SDB_XNODE) {
      if (wanted > 0 && raw->sver == TSDB_XNODE_VER_NUMBER && sdbGetRawInt32(raw, 0, &id) == 0 &&
          id > 0 && id != wanted) continue;
    } else if (*(bool *)checkAssignments && (raw->type == SDB_XNODE_TASK || raw->type == SDB_XNODE_JOB)) {
      if (mndPendingXnodeOwner(raw, &id) && id != wanted) continue;
    } else {
      continue;
    }
    *(int32_t *)result = TSDB_CODE_MND_TRANS_CONFLICT;
    return false;
  }
  return true;
}

// Both sides use the single write worker. A plan or move must wait for a
// pending node change, and node maintenance must wait for a pending owner.
// Only callers reading the persisted allocation high water pass id zero.
static int32_t mndCheckXnodeTargetPending(SMnode *node, int32_t id, bool checkAssignments) {
  SSdb *sdb = node->pSdb;
  if (sdb == NULL || sdb->hashObjs[SDB_TRANS] == NULL || sdb->hashObjs[SDB_XNODE] == NULL) {
    return TSDB_CODE_SYN_RESTORING;
  }
  int32_t code = TSDB_CODE_SUCCESS;
  sdbTraverse(sdb, SDB_TRANS, mndVisitXnodeTarget, &id, &checkAssignments, &code);
  return code;
}

static int32_t mndCreateXnode(SMnode *pMnode, SMCreateXnodeReq *pCreate, bool createUserPass,
                              int32_t *pTransId) {
  int32_t code = 0, lino = 0;
  STrans *pTrans = NULL;

  SXnodeObj xnodeObj = {0};
  SXnodeUserPassObj upObj = {0};
  // The SDB snapshot retains this high water after a FORCE drop. A stale
  // assignment must never select a different node under a recycled ID.
  TAOS_CHECK_RETURN(mndCheckXnodeTargetPending(pMnode, 0, false));
  int64_t high = pMnode->pSdb->maxId[SDB_XNODE];
  if (high < 0 || high >= INT32_MAX) return TSDB_CODE_OUT_OF_RANGE;
  xnodeObj.id = (int32_t)high + 1;

  xnodeObj.urlLen = pCreate->urlLen;
  if (xnodeObj.urlLen > TSDB_XNODE_URL_LEN) {
    code = TSDB_CODE_MND_XNODE_TOO_LONG_URL;
    lino = __LINE__;
    goto _OVER;
  }
  xnodeObj.url = taosMemoryCalloc(1, pCreate->urlLen);
  if (xnodeObj.url == NULL) goto _OVER;
  (void)memcpy(xnodeObj.url, pCreate->url, pCreate->urlLen);

  xnodeObj.createTime = taosGetTimestampMs();
  xnodeObj.updateTime = xnodeObj.createTime;
  if (createUserPass) {
    upObj.id = sdbGetMaxId(pMnode->pSdb, SDB_XNODE_USER_PASS);
    upObj.user = pCreate->user;
    upObj.userLen = pCreate->userLen;
    upObj.pass = pCreate->pass;
    upObj.passLen = pCreate->passLen;
    upObj.tokenLen = pCreate->token.ptr == NULL ? 0 : pCreate->token.len + 1;
    if (upObj.tokenLen > 0) {
      upObj.token = taosMemoryCalloc(1, upObj.tokenLen);
      if (upObj.token == NULL) {
        code = terrno;
        lino = __LINE__;
        goto _OVER;
      }
      (void)memcpy(upObj.token, pCreate->token.ptr, pCreate->token.len);
    }
    upObj.createTime = xnodeObj.createTime;
    upObj.updateTime = xnodeObj.updateTime;
    if (upObj.userLen > TSDB_USER_LEN || upObj.passLen > TSDB_USER_PASSWORD_LONGLEN) {
      code = upObj.userLen > TSDB_USER_LEN ? TSDB_CODE_MND_USER_NOT_AVAILABLE : TSDB_CODE_MND_INVALID_PASS_FORMAT;
      lino = __LINE__;
      goto _OVER;
    }
    mInfo("create xnode user pass, id:%d", upObj.id);
  }
  mInfo("create xnode, xnode.id:%d, xnode.url: %s, xnode.time:%" PRId64, xnodeObj.id, xnodeObj.url,
        xnodeObj.createTime);

  pTrans = mndXnodeTransCreate(pMnode, TRN_POLICY_ROLLBACK, TRN_CONFLICT_NOTHING, NULL, "create-xnode",
                              MND_OPER_CREATE_XNODE);
  if (pTrans == NULL) {
    code = TSDB_CODE_MND_RETURN_VALUE_NULL;
    if (terrno != 0) code = terrno;
    mInfo("failed to create transaction for xnode:%s, code:0x%x:%s", pCreate->url, code, tstrerror(code));
    lino = __LINE__;
    goto _OVER;
  }
  mndTransSetSerial(pTrans);

  mInfo("trans:%d, used to create xnode:%s as xnode:%d", pTrans->id, pCreate->url, xnodeObj.id);

  TAOS_CHECK_GOTO(mndSetCreateXnodeRedoLogs(pTrans, &xnodeObj), NULL, _OVER);
  TAOS_CHECK_GOTO(mndSetCreateXnodeUndoLogs(pTrans, &xnodeObj), NULL, _OVER);
  TAOS_CHECK_GOTO(mndSetCreateXnodeCommitLogs(pTrans, &xnodeObj), NULL, _OVER);
  if (createUserPass) {
    TAOS_CHECK_GOTO(mndSetCreateXnodeUserPassRedoLogs(pTrans, &upObj), NULL, _OVER);
    TAOS_CHECK_GOTO(mndSetCreateXnodeUserPassUndoLogs(pTrans, &upObj), NULL, _OVER);
    TAOS_CHECK_GOTO(mndSetCreateXnodeUserPassCommitLogs(pTrans, &upObj), NULL, _OVER);
  }
  TAOS_CHECK_GOTO(mndTransPrepare(pMnode, pTrans), NULL, _OVER);
  *pTransId = pTrans->id;
  code = TSDB_CODE_ACTION_IN_PROGRESS;

_OVER:
  if (code != TSDB_CODE_SUCCESS && code != TSDB_CODE_ACTION_IN_PROGRESS) {
    mError("xnode:failed create xnode since %s, line:%d", tstrerror(code), lino);
  }
  mndFreeXnode(&xnodeObj);
  taosMemoryFreeClear(upObj.token);
  mndTransDrop(pTrans);
  TAOS_RETURN(code);
}

static SXnodeObj *mndAcquireXnodeByURL(SMnode *pMnode, const char *url) {
  SSdb *pSdb = pMnode->pSdb;

  void *pIter = NULL;
  while (1) {
    SXnodeObj *pXnode = NULL;
    pIter = sdbFetch(pSdb, SDB_XNODE, pIter, (void **)&pXnode);
    if (pIter == NULL) break;

    if (strcasecmp(url, pXnode->url) == 0) {
      sdbCancelFetch(pSdb, pIter);
      return pXnode;
    }

    sdbRelease(pSdb, pXnode);
  }

  mDebug("xnode:%s, not found", url);
  terrno = TSDB_CODE_MND_XNODE_NOT_EXIST;
  return NULL;
}

#ifndef TD_ENTERPRISE

int32_t mndXnodeCreateDefaultToken(SRpcMsg* pReq, char** ppToken) {
  mError("failed to create xnode default token since %s", tstrerror(TSDB_CODE_OPS_NOT_SUPPORT));
  return TSDB_CODE_OPS_NOT_SUPPORT;
}

int32_t mndXnodeEnsureUserTaskToken(SMnode *pMnode, SRpcMsg *pReq, const SUserObj *pOwner, char **ppToken) {
  mError("failed to create xnode task token since %s", tstrerror(TSDB_CODE_OPS_NOT_SUPPORT));
  return TSDB_CODE_OPS_NOT_SUPPORT;
}

#endif

static bool mndXnodeIsDsnUnreserved(unsigned char ch) {
  return (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') || (ch >= '0' && ch <= '9') || ch == '-' ||
         ch == '.' || ch == '_' || ch == '~';
}

int32_t mndXnodeEncodedDsnPartLen(const char *value, int32_t valueLen, int32_t *pEncodedLen) {
  if (value == NULL || valueLen <= 0 || pEncodedLen == NULL) return TSDB_CODE_INVALID_PARA;
  int32_t encodedLen = 0;
  for (int32_t i = 0; i < valueLen; ++i) {
    encodedLen += mndXnodeIsDsnUnreserved((unsigned char)value[i]) ? 1 : 3;
    if (encodedLen > TSDB_XNODE_TASK_SINK_LEN) return TSDB_CODE_PAR_VALUE_TOO_LONG;
  }
  *pEncodedLen = encodedLen;
  return TSDB_CODE_SUCCESS;
}

void mndXnodeEncodeDsnPart(char *dst, int32_t *pOffset, const char *value, int32_t valueLen) {
  static const char hex[] = "0123456789ABCDEF";
  int32_t           offset = *pOffset;
  for (int32_t i = 0; i < valueLen; ++i) {
    unsigned char ch = (unsigned char)value[i];
    if (mndXnodeIsDsnUnreserved(ch)) {
      dst[offset++] = (char)ch;
    } else {
      dst[offset++] = '%';
      dst[offset++] = hex[ch >> 4];
      dst[offset++] = hex[ch & 0x0F];
    }
  }
  *pOffset = offset;
}

static int32_t mndXnodeNormalizeDatabaseSink(SMnode *pMnode, SRpcMsg *pReq, const SUserObj *pOwner,
                                             xTaskSink *pSink) {
  int32_t code = 0;
  char   *token = NULL;
  char   *dsn = NULL;

  if (pSink == NULL || pSink->type != XNODE_TASK_SINK_DATABASE) return TSDB_CODE_SUCCESS;
  if (pSink->cstr.ptr == NULL || pSink->cstr.len <= 0) return TSDB_CODE_MND_XNODE_INVALID_MSG;

  // Checked before the token is created, so a rejected database name leaves no token behind.
  int32_t databaseEncodedLen = 0;
  TAOS_CHECK_GOTO(mndXnodeEncodedDsnPartLen(pSink->cstr.ptr, pSink->cstr.len, &databaseEncodedLen), NULL, _OVER);

  TAOS_CHECK_GOTO(mndXnodeEnsureUserTaskToken(pMnode, pReq, pOwner, &token), NULL, _OVER);
  int32_t tokenLen = strlen(token);
  int32_t tokenEncodedLen = 0;
  TAOS_CHECK_GOTO(mndXnodeEncodedDsnPartLen(token, tokenLen, &tokenEncodedLen), NULL, _OVER);

  const char prefix[] = "taos:///";
  const char query[] = "?bearer_token=";
  // taosX decodes the subject only when this marker is present; explicit DSNs keep their subject verbatim.
  const char marker[] = "&subject_encoded=true";
  int32_t dsnLen = (int32_t)(sizeof(prefix) - 1 + sizeof(query) - 1 + sizeof(marker) - 1) + databaseEncodedLen +
                   tokenEncodedLen;
  if (dsnLen > TSDB_XNODE_TASK_SINK_LEN) {
    code = TSDB_CODE_PAR_VALUE_TOO_LONG;
    goto _OVER;
  }
  dsn = taosMemoryCalloc(1, dsnLen + 1);
  if (dsn == NULL) {
    code = terrno;
    goto _OVER;
  }

  int32_t offset = 0;
  (void)memcpy(dsn + offset, prefix, sizeof(prefix) - 1);
  offset += sizeof(prefix) - 1;
  mndXnodeEncodeDsnPart(dsn, &offset, pSink->cstr.ptr, pSink->cstr.len);
  (void)memcpy(dsn + offset, query, sizeof(query) - 1);
  offset += sizeof(query) - 1;
  mndXnodeEncodeDsnPart(dsn, &offset, token, tokenLen);
  (void)memcpy(dsn + offset, marker, sizeof(marker) - 1);

  CowStr normalized = xCreateCowStr(dsnLen, dsn, true);
  if (normalized.ptr == NULL) {
    code = TSDB_CODE_OUT_OF_MEMORY;
    goto _OVER;
  }
  xFreeTaskSink(pSink);
  pSink->type = XNODE_TASK_SINK_DSN;
  pSink->cstr = normalized;

_OVER:
  taosMemoryFreeClear(token);
  taosMemoryFreeClear(dsn);
  TAOS_RETURN(code);
}

static int32_t mndXnodeResolveTaskOwner(SMnode *pMnode, const SXnodeTaskObj *pTask, SUserObj **ppOwner) {
  int32_t code = 0;
  *ppOwner = NULL;
  if (pTask->ownerId > 0) {
    TAOS_CHECK_GOTO(mndAcquireUserById(pMnode, pTask->ownerId, ppOwner), NULL, _OVER);
  } else if (pTask->createdBy != NULL && pTask->createdBy[0] != '\0') {
    code = mndAcquireUser(pMnode, pTask->createdBy, ppOwner);
  } else {
    code = TSDB_CODE_MND_USER_NOT_EXIST;
  }

_OVER:
  TAOS_RETURN(code);
}

// sinkType is not a reliable marker: before mndXnodeTaskActionUpdate synced it, an ALTER could
// persist a stale type next to the new sink text. A bare database name is therefore recognised
// by content, since every DSN carries a scheme separator.
bool mndXnodeIsLegacyDatabaseSink(const SXnodeTaskObj *pTask) {
  return pTask->sinkDsn != NULL && pTask->sinkDsnLen > 1 && strchr(pTask->sinkDsn, ':') == NULL;
}

static int32_t mndXnodeBuildLegacyTaskSink(SMnode *pMnode, SRpcMsg *pReq, const SXnodeTaskObj *pTask,
                                           xTaskSink *pSink, SXnodeTaskObj *pTaskBase) {
  int32_t   code = 0;
  SUserObj *pOwner = NULL;

  TAOS_CHECK_GOTO(mndXnodeResolveTaskOwner(pMnode, pTask, &pOwner), NULL, _OVER);
  pSink->type = XNODE_TASK_SINK_DATABASE;
  pSink->cstr.ptr = pTask->sinkDsn;
  pSink->cstr.len = pTask->sinkDsnLen - 1;
  pSink->cstr.shouldFree = false;
  TAOS_CHECK_GOTO(mndXnodeNormalizeDatabaseSink(pMnode, pReq, pOwner, pSink), NULL, _OVER);

  *pTaskBase = *pTask;
  if (pTaskBase->ownerId == 0) pTaskBase->ownerId = pOwner->uid;
  if (pTaskBase->acctId == 0) pTaskBase->acctId = pOwner->acctId;

_OVER:
  mndReleaseUser(pMnode, pOwner);
  TAOS_RETURN(code);
}

static int32_t httpCreateXnode(SRpcMsg *pReq, SXnodeObj *pObj, int64_t deadlineMs) {
  int32_t code = 0;
  SJson  *postContent = NULL;
  char   *pContStr = NULL;

  char xnodeUrl[TSDB_XNODE_URL_LEN + 1] = {0};
  snprintf(xnodeUrl, TSDB_XNODE_URL_LEN + 1, "%s/xnode", XNODED_PIPE_SOCKET_URL);
  postContent = tjsonCreateObject();
  if (postContent == NULL) {
    code = terrno;
    goto _OVER;
  }
  TAOS_CHECK_GOTO(tjsonAddDoubleToObject(postContent, "id", (double)pObj->id), NULL, _OVER);
  TAOS_CHECK_GOTO(tjsonAddStringToObject(postContent, "url", pObj->url), NULL, _OVER);
  TAOS_CHECK_GOTO(tjsonAddDoubleToObject(postContent, "deadline_ms", (double)deadlineMs), NULL, _OVER);
  pContStr = tjsonToUnformattedString(postContent);
  if (pContStr == NULL) {
    code = terrno;
    goto _OVER;
  }
  code = mndXnodedRequest(XNODED_CREATE, xnodeUrl, (SXnodedRequestTarget){.xnodeId = pObj->id}, createXnodeHttpTimeout,
                          pContStr, pReq, NULL);

_OVER:
  if (postContent != NULL) {
    tjsonDelete(postContent);
  }
  if (pContStr != NULL) {
    taosMemFree(pContStr);
  }
  TAOS_RETURN(code);
}

static int32_t mndWaitCreatedXnode(SMnode *pMnode, const char *url, bool waitUserPass, int32_t transId,
                                   SXnodeObj **ppObj) {
  STrans *pTrans = NULL;
  while ((pTrans = mndAcquireTrans(pMnode, transId)) != NULL) {
    mndReleaseTrans(pMnode, pTrans);
    if (mndGetStop(pMnode)) return TSDB_CODE_MNODE_STOPPED;
    if (!mndIsLeader(pMnode)) return TSDB_CODE_SYN_NOT_LEADER;
    taosMsleep(100);
  }
  if (mndGetStop(pMnode)) return TSDB_CODE_MNODE_STOPPED;
  if (!mndIsLeader(pMnode)) return TSDB_CODE_SYN_NOT_LEADER;
  *ppObj = mndAcquireXnodeByURL(pMnode, url);
  if (*ppObj == NULL) return TSDB_CODE_MND_TRANS_UNKNOW_ERROR;
  if (waitUserPass) {
    SXnodeUserPassObj *pUserPass = mndAcquireFirstXnodeUserPass(pMnode);
    if (pUserPass == NULL) return TSDB_CODE_MND_XNODE_USER_PASS_NOT_EXIST;
    mndReleaseXnodeUserPass(pMnode, pUserPass);
  }
  return TSDB_CODE_SUCCESS;
}

#ifdef WINDOWS
// xnoded binds its control listener before Controller::create() and answers
// HTTP only after start_http() starts, which is after the controller (and its
// mnode writes) finish initializing. Probing the listener with a TCP connect
// therefore avoids a circular wait with the mnode write worker; the connect
// succeeds as soon as the listener is bound, even before it accepts requests.
static bool mndProbeXnodedListener(int64_t timeoutMs) {
  CURL *curl = curl_easy_init();
  if (curl == NULL) return false;

  bool ready = false;
  if (curl_easy_setopt(curl, CURLOPT_URL, XNODED_LISTENER_PROBE_URL) == CURLE_OK &&
      curl_easy_setopt(curl, CURLOPT_CONNECT_ONLY, 1L) == CURLE_OK &&
      curl_easy_setopt(curl, CURLOPT_TIMEOUT_MS, (long)timeoutMs) == CURLE_OK &&
      curl_easy_setopt(curl, CURLOPT_NOSIGNAL, 1L) == CURLE_OK &&
      curl_easy_setopt(curl, CURLOPT_NOPROXY, "*") == CURLE_OK) {
    ready = (curl_easy_perform(curl) == CURLE_OK);
  }
  curl_easy_cleanup(curl);
  return ready;
}
#endif

// Probes the xnoded control API once. Any HTTP answer, including an error
// response, proves that the HTTP service is running.
static bool mndProbeXnodedService(const char *url, const char *socketPath, int64_t timeoutMs) {
  SCurlResp response = {0};
  int32_t   code = mndXnodedPerform(XNODED_GET, url, timeoutMs, NULL, socketPath, &response);
  taosMemoryFree(response.data);
  return code == TSDB_CODE_SUCCESS || response.writeResult == XNODED_WRITE_TOO_LARGE;
}

// Waits until xnoded's control endpoint exists (bind-level readiness).
// mndStartXnoded only waits for spawn. ALTER and first CREATE only need the
// endpoint to exist before their follow-up operations; they must not wait for
// controller init: controller init can issue mnode writes (ALTER XNODE TASK/JOB)
// that are queued on the same mnode write worker executing this wait.
static int32_t mndWaitXnodedListener(SMnode *pMnode, int32_t timeoutMs) {
#ifndef WINDOWS
  char socketPath[PATH_MAX] = {0};
  getXnodedPipeName(socketPath, sizeof(socketPath));
  int64_t deadlineMs = taosGetTimestampMs() + timeoutMs;
  while (true) {
    if (mndGetStop(pMnode)) return TSDB_CODE_MNODE_STOPPED;
    if (!mndIsLeader(pMnode)) return TSDB_CODE_SYN_NOT_LEADER;
    if (taosCheckPrivateSocket(socketPath) == TSDB_CODE_SUCCESS) break;
    if (taosGetTimestampMs() >= deadlineMs) {
      mError("xnode xnoded socket:%s not ready after %dms", socketPath, timeoutMs);
      return TSDB_CODE_MND_XNODE_URL_CANT_ACCESS;
    }
    taosMsleep(100);
  }
#else
  int64_t deadlineMs = taosGetTimestampMs() + timeoutMs;
  while (true) {
    if (mndGetStop(pMnode)) return TSDB_CODE_MNODE_STOPPED;
    if (!mndIsLeader(pMnode)) return TSDB_CODE_SYN_NOT_LEADER;
    int64_t remainingMs = deadlineMs - taosGetTimestampMs();
    if (remainingMs <= 0) {
      mError("xnode xnoded listener:%s not ready after %dms", XNODED_LISTENER_PROBE_URL, timeoutMs);
      return TSDB_CODE_MND_XNODE_URL_CANT_ACCESS;
    }
    if (mndProbeXnodedListener(TMIN(remainingMs, 1000))) break;
    taosMsleep(100);
  }
#endif
  if (mndGetStop(pMnode)) return TSDB_CODE_MNODE_STOPPED;
  if (!mndIsLeader(pMnode)) return TSDB_CODE_SYN_NOT_LEADER;
  return TSDB_CODE_SUCCESS;
}

// Waits until xnoded's control API is ready to serve. Explicit RESTART XNODE
// uses this wait because returning before the daemon serves requests reports a
// false success.
// Windows: xnoded binds its listener before Controller::create() and answers
// HTTP only after start_http(). If controller init needs the mnode write worker
// executing this wait, the wait ends at timeoutMs with an error instead of a
// false success.
// Unix: readiness has always been the private socket, so keep the listener wait
// here. Requesting HTTP would newly block the write worker on controller init.
static int32_t mndWaitXnodedService(SMnode *pMnode, int32_t timeoutMs) {
#ifndef WINDOWS
  return mndWaitXnodedListener(pMnode, timeoutMs);
#else
  char socketPath[PATH_MAX] = {0};
  char url[TSDB_XNODE_URL_LEN + 1] = {0};
  getXnodedPipeName(socketPath, sizeof(socketPath));
  snprintf(url, sizeof(url), "%s/xnode/0", XNODED_PIPE_SOCKET_URL);

  int64_t deadlineMs = taosGetTimestampMs() + timeoutMs;
  while (true) {
    if (mndGetStop(pMnode)) return TSDB_CODE_MNODE_STOPPED;
    if (!mndIsLeader(pMnode)) return TSDB_CODE_SYN_NOT_LEADER;
    int64_t remainingMs = deadlineMs - taosGetTimestampMs();
    if (remainingMs <= 0) {
      mError("xnode xnoded service:%s not ready after %dms", url, timeoutMs);
      return TSDB_CODE_MND_XNODE_URL_CANT_ACCESS;
    }
    if (mndProbeXnodedService(url, socketPath, TMIN(remainingMs, 250))) break;
    int64_t sleepMs = deadlineMs - taosGetTimestampMs();
    if (sleepMs > 0) taosMsleep((int32_t)TMIN(sleepMs, 100));
  }
  if (mndGetStop(pMnode)) return TSDB_CODE_MNODE_STOPPED;
  if (!mndIsLeader(pMnode)) return TSDB_CODE_SYN_NOT_LEADER;
  return TSDB_CODE_SUCCESS;
#endif
}

static bool mndCancelCreatedXnode(int32_t id, int64_t deadlineMs) {
  int64_t remainingMs = deadlineMs - taosGetTimestampMs();
  if (remainingMs > 0) taosMsleep((int32_t)remainingMs);

  char xnodeUrl[TSDB_XNODE_URL_LEN + 1] = {0};
  snprintf(xnodeUrl, sizeof(xnodeUrl), "%s/xnode/%d?force=true", XNODED_PIPE_SOCKET_URL, id);
  int32_t code = mndXnodedRequest(XNODED_CANCEL, xnodeUrl, (SXnodedRequestTarget){.xnodeId = id},
                                  createXnodeHttpTimeout, NULL, NULL, NULL);
  if (code != TSDB_CODE_SUCCESS) {
    mError("xnode:%d, failed to confirm xnoded cancellation since %s", id, tstrerror(code));
  }
  return code == TSDB_CODE_SUCCESS;
}

static int32_t mndWaitReplacementXnoded(SMnode *pMnode, int64_t deadline) {
  char socketPath[PATH_MAX] = {0};
  char url[TSDB_XNODE_URL_LEN + 1] = {0};
  getXnodedPipeName(socketPath, sizeof(socketPath));
  snprintf(url, sizeof(url), "%s/xnode/0", XNODED_PIPE_SOCKET_URL);
  while (true) {
    if (mndGetStop(pMnode)) return TSDB_CODE_MNODE_STOPPED;
    if (!mndIsLeader(pMnode)) return terrno;
    int64_t version = atomic_load_64(&pMnode->xnodeRestartVersion);
    if (version == pMnode->xnodeReadyVersion) return TSDB_CODE_SUCCESS;
    int64_t remaining = deadline - taosGetMonotonicMs();
    if (remaining <= 0) return TSDB_CODE_MND_XNODE_URL_CANT_ACCESS;
    if (version % 2 == 0) {
      int32_t restartStatus = atomic_load_32(&pMnode->xnodeRestartStatus);
      int64_t restartTerm = atomic_load_64(&pMnode->xnodeRestartTerm);
      if (version != atomic_load_64(&pMnode->xnodeRestartVersion)) continue;
      if (restartStatus != TSDB_CODE_SUCCESS && restartTerm == mndGetTerm(pMnode)) return restartStatus;
#ifndef WINDOWS
      if (taosCheckPrivateSocket(socketPath) == TSDB_CODE_SUCCESS)
#endif
      {
        if (mndProbeXnodedService(url, socketPath, TMIN(remaining, 250)) &&
            version == atomic_load_64(&pMnode->xnodeRestartVersion)) {
          if (mndGetStop(pMnode)) return TSDB_CODE_MNODE_STOPPED;
          if (!mndIsLeader(pMnode)) return terrno;
          pMnode->xnodeReadyVersion = version;
          return TSDB_CODE_SUCCESS;
        }
      }
    }
    remaining = deadline - taosGetMonotonicMs();
    if (remaining > 0) taosMsleep((int32_t)TMIN(remaining, 100));
  }
}

typedef struct {
  FMndXnodeWrite writeFp;
  void          *arg;
} SXnodeWrite;

// Every XNode transaction is created through this helper.  The operation marker
// is part of the existing persisted transaction format; it gives the generic
// transaction layer an unambiguous way to recognize XNode rows during response,
// recovery, and timer processing without relying on a truncated operation name.
static STrans *mndXnodeTransCreate(SMnode *pMnode, ETrnPolicy policy, ETrnConflct conflict, const SRpcMsg *pReq,
                                   const char *opername, EOperType oper) {
  if (!mndWriteContextActive()) {
    mError("xnode transaction operation:%s was attempted outside mnode-write", opername == NULL ? "" : opername);
    terrno = TSDB_CODE_INTERNAL_ERROR;
    return NULL;
  }

  STrans *pTrans = mndTransCreate(pMnode, policy, conflict, pReq, opername);
  if (pTrans != NULL) mndTransSetOper(pTrans, oper);
  return pTrans;
}

static int32_t mndExecuteXnodeWrite(SMnode *pMnode, void *arg) {
  SXnodeWrite *write = arg;
  if (mndGetStop(pMnode)) return TSDB_CODE_MNODE_STOPPED;
  if (!mndIsLeader(pMnode)) return terrno != 0 ? terrno : TSDB_CODE_SYN_NOT_LEADER;
  return write->writeFp(pMnode, write->arg);
}

int32_t mndRunXnodeWrite(SMnode *pMnode, FMndXnodeWrite writeFp, void *arg) {
  if (pMnode->runXnodeWrite == NULL || writeFp == NULL) return TSDB_CODE_INVALID_PARA;
  SXnodeWrite write = {.writeFp = writeFp, .arg = arg};
  return pMnode->runXnodeWrite(pMnode->msgCb.mgmt, mndExecuteXnodeWrite, &write);
}

static int32_t mndWriteXnodeCleanup(SMnode *pMnode, void *arg) {
  return arg != NULL ? mndDropXnode(pMnode, NULL, arg, false) : mndDropXnodeUserPass(pMnode, NULL);
}

static void mndCleanupCreatedXnode(SMnode *pMnode, const char *url, SXnodeObj *pObj, bool createUserPass,
                                   bool xnodedStarted, bool requiresXnodedCancel, int64_t deadlineMs) {
  if (requiresXnodedCancel && pObj != NULL && !mndCancelCreatedXnode(pObj->id, deadlineMs)) {
    mError("xnode:%s, retaining metadata because xnoded cancellation is unconfirmed", url);
    return;
  }
  if (xnodedStarted) {
    mndCloseXnd();
  }
  if (pObj != NULL) {
    int32_t dropCode = mndRunXnodeWrite(pMnode, mndWriteXnodeCleanup, pObj);
    if (dropCode != 0 && dropCode != TSDB_CODE_ACTION_IN_PROGRESS) {
      mError("xnode:%s, failed to drop after xnoded create error since %s", url, tstrerror(dropCode));
      return;
    }
  }
  if (createUserPass) {
    int32_t dropUserPassCode = mndRunXnodeWrite(pMnode, mndWriteXnodeCleanup, NULL);
    if (dropUserPassCode != 0 && dropUserPassCode != TSDB_CODE_ACTION_IN_PROGRESS) {
      mError("xnode:%s, failed to drop xnode user pass after create error since %s", url,
             tstrerror(dropUserPassCode));
    }
  }
}

static bool mndXnodeCredentialEquals(const SXnodeUserPassObj *pStored, const char *user, int32_t userLen,
                                     const char *pass, int32_t passLen, const CowStr *pToken) {
  bool reqHasToken = pToken->ptr != NULL;
  bool reqHasUser = user != NULL;

  // The SQL grammar allows either USER ... PASS ... or TOKEN, never both.
  if (reqHasToken && reqHasUser) return false;
  if (!reqHasToken && !reqHasUser) return true;  // reuse the existing daemon credential
  if (reqHasUser && pass == NULL) return false;

  if (reqHasToken) {
    // Stored tokenLen includes the trailing NUL; CowStr.len does not.
    return pStored->token != NULL && pStored->tokenLen > 0 &&
           pStored->tokenLen == pToken->len + 1 &&
           memcmp(pStored->token, pToken->ptr, pToken->len) == 0;
  }

  if (pStored->user == NULL || pStored->pass == NULL || pStored->userLen <= 0 || pStored->passLen <= 0) {
    return false;
  }
  return pStored->userLen == userLen && pStored->passLen == passLen &&
         memcmp(pStored->user, user, userLen - 1) == 0 &&
         memcmp(pStored->pass, pass, passLen - 1) == 0;
}

static int32_t mndCheckXnodeCredentialMatch(SMnode *pMnode, const SMCreateXnodeReq *pCreate) {
  if (pCreate->user == NULL && pCreate->token.ptr == NULL) return TSDB_CODE_SUCCESS;

  SXnodeUserPassObj *pStored = mndAcquireFirstXnodeUserPass(pMnode);
  if (pStored == NULL) {
    // The row disappeared between the size check and the fetch: keep the legacy behavior and proceed.
    terrno = 0;
    return TSDB_CODE_SUCCESS;
  }

  // ALTER XNODE runs on the write worker and swaps these fields under this
  // row's write latch. Compare under the read latch so the lengths and buffers
  // stay consistent and are not freed by a concurrent update.
  taosRLockLatch(&pStored->lock);
  bool match = mndXnodeCredentialEquals(pStored, pCreate->user, pCreate->userLen, pCreate->pass, pCreate->passLen,
                                        &pCreate->token);
  taosRUnLockLatch(&pStored->lock);
  mndReleaseXnodeUserPass(pMnode, pStored);
  // Clear terrno left by the earlier acquire helper on the success path; the handler result is the return code.
  terrno = 0;
  return match ? TSDB_CODE_SUCCESS : TSDB_CODE_MND_XNODE_CREDENTIAL_MISMATCH;
}

typedef struct {
  SMCreateXnodeReq *create;
  bool              createUserPass;
  int32_t           transId;
} SXnodeCreateWrite;

static int32_t mndWriteXnodeCreate(SMnode *pMnode, void *arg) {
  SXnodeCreateWrite *write = arg;
  SMCreateXnodeReq  *create = write->create;
  write->createUserPass = sdbGetSize(pMnode->pSdb, SDB_XNODE_USER_PASS) <= 0;
  if (!write->createUserPass) {
    int32_t code = mndCheckXnodeCredentialMatch(pMnode, create);
    if (code != 0) return code;
  } else if (create->user != NULL) {
    if (create->pass == NULL) {
      return TSDB_CODE_MND_INVALID_PASS_FORMAT;
    }
    int32_t code = xnodeCheckPasswordFmt(create->pass);
    if (code != 0) return code;
  } else if (create->token.ptr == NULL) {
    return TSDB_CODE_MND_TRANS_CONFLICT;
  }
  return mndCreateXnode(pMnode, create, write->createUserPass, &write->transId);
}

static int32_t mndProcessCreateXnodeReq(SRpcMsg *pReq) {
  SMnode          *pMnode = pReq->info.node;
  int32_t          code = 0, lino = 0;
  SXnodeObj       *pObj = NULL;
  SMCreateXnodeReq createReq = {0};
  SXnodeCreateWrite write = {.create = &createReq};
  char            *pToken = NULL;
  bool             xnodedStarted = false;
  bool             requiresXnodedCancel = false;
  int64_t          httpDeadlineMs = 0;

  code = mndValidateXnodePermissions(pMnode, pReq, MND_OPER_CREATE_XNODE);
  if (code != TSDB_CODE_SUCCESS) {
    mError("failed check permission for create xnode, code:%s", tstrerror(code));
    goto _OVER;
  }
  TAOS_CHECK_GOTO(tDeserializeSMCreateXnodeReq(pReq->pCont, pReq->contLen, &createReq), &lino, _OVER);
  mDebug("xnode:%s, start to create", createReq.url);

  pObj = mndAcquireXnodeByURL(pMnode, createReq.url);
  if (pObj != NULL) {
    code = TSDB_CODE_MND_XNODE_ALREADY_EXIST;
    goto _OVER;
  }

  int64_t restartDeadline = taosGetMonotonicMs() + createXnodeHttpTimeout;
  TAOS_CHECK_GOTO(mndWaitReplacementXnoded(pMnode, restartDeadline), &lino, _OVER);
  if (createReq.user == NULL && createReq.token.ptr == NULL && sdbGetSize(pMnode->pSdb, SDB_XNODE_USER_PASS) <= 0) {
    code = mndXnodeCreateDefaultToken(pReq, &pToken);
    if (code != 0 && code != TSDB_CODE_MND_TOKEN_ALREADY_EXIST && code != TSDB_CODE_ACTION_IN_PROGRESS) {
      lino = __LINE__;
      goto _OVER;
    }
    TSDB_CHECK_NULL(pToken, code, lino, _OVER, TSDB_CODE_MND_RETURN_VALUE_NULL);
    createReq.token = xCreateCowStr(strlen(pToken), pToken, false);
  }
  code = mndRunXnodeWrite(pMnode, mndWriteXnodeCreate, &write);
  if (code != 0 && code != TSDB_CODE_ACTION_IN_PROGRESS) {
    lino = __LINE__;
    goto _OVER;
  }
  code = mndWaitCreatedXnode(pMnode, createReq.url, write.createUserPass, write.transId, &pObj);
  if (code != TSDB_CODE_SUCCESS) {
    lino = __LINE__;
    if (code == TSDB_CODE_MNODE_STOPPED || code == TSDB_CODE_SYN_NOT_LEADER) goto _OVER;
    goto _CLEANUP;
  }
  if (write.createUserPass) {
    code = mndStartXnoded(pMnode, createReq.user, createReq.pass, createReq.token.ptr);
    if (code != TSDB_CODE_SUCCESS) {
      lino = __LINE__;
      goto _CLEANUP;
    }
    xnodedStarted = true;
    code = mndWaitXnodedListener(pMnode, createXnodeHttpTimeout);
    if (code != TSDB_CODE_SUCCESS) {
      lino = __LINE__;
      if (code == TSDB_CODE_MNODE_STOPPED || code == TSDB_CODE_SYN_NOT_LEADER) {
        mndCloseXnd();
        goto _OVER;
      }
      goto _CLEANUP;
    }
  } else {
    code = mndWaitReplacementXnoded(pMnode, taosGetMonotonicMs() + createXnodeHttpTimeout);
    if (code != TSDB_CODE_SUCCESS) {
      lino = __LINE__;
      if (code == TSDB_CODE_MNODE_STOPPED || code == TSDB_CODE_SYN_NOT_LEADER) goto _OVER;
      goto _CLEANUP;
    }
    TAOS_CHECK_GOTO(mndCheckXnodeCredentialMatch(pMnode, &createReq), &lino, _CLEANUP);
  }

  // send request
  httpDeadlineMs = taosGetTimestampMs() + createXnodeHttpTimeout;
  requiresXnodedCancel = true;
  int32_t httpCode = httpCreateXnode(pReq, pObj, httpDeadlineMs);
  if (httpCode != TSDB_CODE_SUCCESS) {
    code = httpCode;
    if (code == TSDB_CODE_MND_XNODE_OWNED_BY_OTHER_CLUSTER) requiresXnodedCancel = false;
    lino = __LINE__;
    goto _CLEANUP;
  } else {
    code = TSDB_CODE_SUCCESS;
    goto _OVER;
  }

_CLEANUP:
  mndCleanupCreatedXnode(pMnode, createReq.url, pObj, write.createUserPass, xnodedStarted, requiresXnodedCancel,
                         httpDeadlineMs);
  goto _OVER;

_OVER:
  if (code != 0 && code != TSDB_CODE_ACTION_IN_PROGRESS) {
    mError("xnode:%s, failed to create since %s, line:%d", createReq.url, tstrerror(code), lino);
  }
  taosMemoryFreeClear(pToken);
  mndReleaseXnode(pMnode, pObj);
  tFreeSMCreateXnodeReq(&createReq);
  TAOS_RETURN(code);
}

static int32_t mndUpdateXnode(SMnode *pMnode, SXnodeObj *pXnode, SRpcMsg *pReq) {
  mInfo("xnode:%d, start to update", pXnode->id);
  int32_t   code = -1;
  STrans   *pTrans = NULL;
  SXnodeObj xnodeObj = {0};
  xnodeObj.id = pXnode->id;
  xnodeObj.updateTime = taosGetTimestampMs();

  pTrans = mndXnodeTransCreate(pMnode, TRN_POLICY_ROLLBACK, TRN_CONFLICT_NOTHING, pReq, "update-xnode",
                              MND_OPER_UPDATE_XNODE);
  if (pTrans == NULL) {
    code = TSDB_CODE_MND_RETURN_VALUE_NULL;
    if (terrno != 0) code = terrno;
    goto _OVER;
  }
  mInfo("trans:%d, used to update xnode:%d", pTrans->id, xnodeObj.id);

  TAOS_CHECK_GOTO(mndSetCreateXnodeCommitLogs(pTrans, &xnodeObj), NULL, _OVER);
  TAOS_CHECK_GOTO(mndTransPrepare(pMnode, pTrans), NULL, _OVER);
  code = 0;

_OVER:
  mndFreeXnode(&xnodeObj);
  mndTransDrop(pTrans);
  TAOS_RETURN(code);
}

static int32_t mndUpdateXnodeUserPassToken(SMnode *pMnode, SRpcMsg *pReq, SMUpdateXnodeReq *pUpdate) {
  int32_t           code = 0, lino = 0;
  STrans           *pTrans = NULL;
  SXnodeUserPassObj upObj = {0};

  // ALTER XNODE SET has no id in its grammar (pUpdate->id is always 0), so target the
  // credential row that mndAcquireFirstXnodeUserPass() actually returns instead.
  SXnodeUserPassObj *pStored = mndAcquireFirstXnodeUserPass(pMnode);
  if (pStored != NULL) {
    upObj.id = pStored->id;
    mndReleaseXnodeUserPass(pMnode, pStored);
  } else {
    upObj.id = sdbGetMaxId(pMnode->pSdb, SDB_XNODE_USER_PASS);
    terrno = 0;
  }
  mInfo("alter xnode user pass, target id:%d", upObj.id);
  upObj.updateTime = taosGetTimestampMs();

  if (pUpdate->user.ptr != NULL) {
    if (pUpdate->user.len < 0 || pUpdate->user.len >= TSDB_USER_LEN) {
      code = TSDB_CODE_MND_USER_NOT_AVAILABLE;
      lino = __LINE__;
      goto _OVER;
    }
    upObj.userLen = pUpdate->user.len + 1;
    upObj.user = taosMemoryCalloc(1, upObj.userLen);
    TSDB_CHECK_NULL(upObj.user, code, lino, _OVER, terrno);
    (void)memcpy(upObj.user, pUpdate->user.ptr, pUpdate->user.len);
  }
  if (pUpdate->pass.ptr != NULL) {
    if (pUpdate->pass.len < 0 || pUpdate->pass.len >= TSDB_USER_PASSWORD_LONGLEN) {
      code = TSDB_CODE_MND_INVALID_PASS_FORMAT;
      lino = __LINE__;
      goto _OVER;
    }
    upObj.passLen = pUpdate->pass.len + 1;
    upObj.pass = taosMemoryCalloc(1, upObj.passLen);
    TSDB_CHECK_NULL(upObj.pass, code, lino, _OVER, terrno);
    (void)memcpy(upObj.pass, pUpdate->pass.ptr, pUpdate->pass.len);
  }
  if (pUpdate->token.ptr != NULL) {
    upObj.tokenLen = pUpdate->token.len + 1;
    upObj.token = taosMemoryCalloc(1, upObj.tokenLen);
    TSDB_CHECK_NULL(upObj.token, code, lino, _OVER, terrno);
    (void)memcpy(upObj.token, pUpdate->token.ptr, pUpdate->token.len);
  }

  pTrans = mndXnodeTransCreate(pMnode, TRN_POLICY_ROLLBACK, TRN_CONFLICT_NOTHING, pReq, "update-xnode-userpass",
                              MND_OPER_UPDATE_XNODE);
  if (pTrans == NULL) {
    code = terrno;
    lino = __LINE__;
    goto _OVER;
  }
  mDebug("trans:%d, used to update xnode userpass or token:%d", pTrans->id, upObj.id);

  TAOS_CHECK_GOTO(mndSetCreateXnodeUserPassCommitLogs(pTrans, &upObj), NULL, _OVER);
  TAOS_CHECK_GOTO(mndTransPrepare(pMnode, pTrans), NULL, _OVER);
  code = TSDB_CODE_ACTION_IN_PROGRESS;

_OVER:
  if (code != 0 && code != TSDB_CODE_ACTION_IN_PROGRESS) {
    mError("xnode:failed to update xnode %d since %s, line:%d", upObj.id, tstrerror(code), lino);
  }
  taosMemoryFreeClear(upObj.user);
  taosMemoryFreeClear(upObj.pass);
  taosMemoryFreeClear(upObj.token);
  mndTransDrop(pTrans);
  TAOS_RETURN(code);
}

typedef struct {
  SRpcMsg          *req;
  SMUpdateXnodeReq *update;
  SXnodeObj        *obj;
  int64_t           drainRevision;
  bool              force;
  bool              async;
} SXnodeControlWrite;

static int32_t mndWriteXnodeControl(SMnode *pMnode, void *arg);

static int32_t mndProcessUpdateXnodeReq(SRpcMsg *pReq) {
  SMnode          *pMnode = pReq->info.node;
  int32_t          code = 0;
  int32_t          restartCode = 0;
  SXnodeObj       *pObj = NULL;
  SMUpdateXnodeReq updateReq = {0};
  bool             isSuperUser = false;

  code = mndValidateXnodePermissions(pMnode, pReq, MND_OPER_UPDATE_XNODE);
  if (code != TSDB_CODE_SUCCESS) {
    mError("failed check permission for update xnode, code:%s", tstrerror(code));
    goto _OVER;
  }
  TAOS_CHECK_GOTO(tDeserializeSMUpdateXnodeReq(pReq->pCont, pReq->contLen, &updateReq), NULL, _OVER);

  if (updateReq.token.ptr != NULL || (updateReq.user.ptr != NULL && updateReq.pass.ptr != NULL)) {
    // CREATE can observe the odd version as soon as the ALTER response is sent
    // (at transaction FINISH, before the restart below runs), so publish the
    // transition before the helper can make the transaction visible.
    int64_t prevVersion = atomic_load_64(&pMnode->xnodeRestartVersion);
    (void)atomic_add_fetch_64(&pMnode->xnodeRestartVersion, 1);
    SXnodeControlWrite write = {.req = pReq, .update = &updateReq};
    code = mndRunXnodeWrite(pMnode, mndWriteXnodeControl, &write);
    if (code == TSDB_CODE_ACTION_IN_PROGRESS) {
      restartCode = mndRestartXnoded(pMnode, &updateReq);
      (void)atomic_add_fetch_64(&pMnode->xnodeRestartVersion, 1);
    } else {
      // No credential transaction was prepared and no daemon transition will
      // happen; restore the version so CREATE is not left waiting for it.
      (void)atomic_store_64(&pMnode->xnodeRestartVersion, prevVersion);
    }
    if (code != 0 && code != TSDB_CODE_ACTION_IN_PROGRESS) {
      goto _OVER;
    }
    if (restartCode != TSDB_CODE_SUCCESS) {
      mError("xnode:%d, failed to restart xnoded after credential update since %s", updateReq.id,
             tstrerror(restartCode));
    }
  }

_OVER:
  if (code != 0 && code != TSDB_CODE_ACTION_IN_PROGRESS) {
    mError("xnode:%d, failed to update since %s", updateReq.id, tstrerror(code));
  }
  mndReleaseXnode(pMnode, pObj);
  tFreeSMUpdateXnodeReq(&updateReq);
  TAOS_RETURN(code);
}

static int32_t mndProcessRestartXnodeReq(SRpcMsg *pReq) {
  SMnode             *pMnode = pReq->info.node;
  int32_t             code = 0;
  SMRestartXnodeReq   restartReq = {0};
  int64_t             startMs = taosGetTimestampMs();

  code = mndValidateXnodePermissions(pMnode, pReq, MND_OPER_RESTART_XNODE);
  if (code != TSDB_CODE_SUCCESS) {
    mError("failed check permission for restart xnode, code:%s", tstrerror(code));
    goto _OVER;
  }
  TAOS_CHECK_GOTO(tDeserializeSMRestartXnodeReq(pReq->pCont, pReq->contLen, &restartReq), NULL, _OVER);

  code = mndRestartXnoded(pMnode, NULL);
  if (code == TSDB_CODE_SUCCESS) {
    double duration = (double)(taosGetTimestampMs() - startMs) / 1000.0;
    auditRecord(pReq, pMnode->clusterId, "restartXnode", "", "", restartReq.sql, restartReq.sqlLen, duration, 0);
  }

_OVER:
  if (code != TSDB_CODE_SUCCESS) {
    mError("xnode restart failed since %s", tstrerror(code));
  }
  tFreeSMRestartXnodeReq(&restartReq);
  TAOS_RETURN(code);
}

static int32_t mndSetDropXnodeRedoLogs(STrans *pTrans, SXnodeObj *pObj) {
  int32_t  code = 0;
  SSdbRaw *pRedoRaw = mndXnodeActionEncode(pObj);
  if (pRedoRaw == NULL) {
    code = terrno;
    TAOS_RETURN(code);
  }

  TAOS_CHECK_RETURN(mndTransAppendRedolog(pTrans, pRedoRaw));
  TAOS_CHECK_RETURN(sdbSetRawStatus(pRedoRaw, SDB_STATUS_DROPPING));
  TAOS_RETURN(code);
}

static int32_t mndSetDropXnodeCommitLogs(STrans *pTrans, SXnodeObj *pObj) {
  int32_t  code = 0;
  SSdbRaw *pCommitRaw = mndXnodeActionEncode(pObj);
  if (pCommitRaw == NULL) {
    code = terrno;
    TAOS_RETURN(code);
  }

  TAOS_CHECK_RETURN(mndTransAppendCommitlog(pTrans, pCommitRaw));
  TAOS_CHECK_RETURN(sdbSetRawStatus(pCommitRaw, SDB_STATUS_DROPPED));
  TAOS_RETURN(code);
}

static int32_t mndSetDropXnodeInfoToTrans(SMnode *pMnode, STrans *pTrans, SXnodeObj *pObj, bool force) {
  if (pObj == NULL) return 0;
  TAOS_CHECK_RETURN(mndSetDropXnodeRedoLogs(pTrans, pObj));
  TAOS_CHECK_RETURN(mndSetDropXnodeCommitLogs(pTrans, pObj));
  return 0;
}

static int32_t mndCheckXnodeMaintenance(SMnode *node, SXnodeObj *expected, bool checkAssignments) {
  TAOS_CHECK_RETURN(mndCheckXnodeTargetPending(node, expected->id, checkAssignments));
  SXnodeObj *current = mndAcquireXnode(node, expected->id);
  if (current == NULL) return terrno;
  bool same = current == expected;
  mndReleaseXnode(node, current);
  return same ? TSDB_CODE_SUCCESS : TSDB_CODE_MND_TRANS_CONFLICT;
}

static bool mndXnodeControlCompleted(const SXnodeTaskObj *task, const SXnodeJobObj *job) {
  return (task->status != NULL && strcmp(task->status, "completed") == 0) ||
         (job != NULL && job->status != NULL && strcmp(job->status, "completed") == 0);
}

// A STOP request alone is not confirmation that the old writer closed.
// Completion of one shard does not grant this exception to its siblings.
static bool mndXnodeHistoricalOwner(const SXnodeTaskObj *task, const SXnodeJobObj *job) {
  if (task->desiredState == XNODE_TASK_DESIRED_STATE_STOPPED) {
    return task->status != NULL &&
           (strcmp(task->status, "stopped") == 0 || strcmp(task->status, "failed") == 0);
  }
  return mndXnodeControlCompleted(task, job);
}

static bool mndVisitXnodeOwner(SMnode *node, void *obj, void *key, void *checkJobs, void *result) {
  int32_t id = *(int32_t *)key;
  if (*(bool *)checkJobs) {
    const SXnodeJobObj *job = obj;
    if (job->xnodeId != id || job->executionVersion == 0) return true;
    SXnodeTaskObj *task = mndAcquireXnodeTask(node, job->taskId);
    if (task != NULL) {
      taosRLockLatch(&task->lock);
      bool historical = mndXnodeHistoricalOwner(task, job);
      taosRUnLockLatch(&task->lock);
      sdbRelease(node->pSdb, task);
      if (historical) return true;
    }
  } else {
    SXnodeTaskObj *task = obj;
    if (task->xnodeId != id || task->executionVersion == 0 || mndXnodeHistoricalOwner(task, NULL)) return true;
  }
  *(int32_t *)result = TSDB_CODE_MND_XNODE_HAS_JOBS;
  return false;
}

static int32_t mndCheckXnodeOwners(SMnode *node, int32_t id) {
  SSdb *sdb = node->pSdb;
  if (sdb->hashObjs[SDB_XNODE_TASK] == NULL || sdb->hashObjs[SDB_XNODE_JOB] == NULL) return TSDB_CODE_SYN_RESTORING;
  int32_t code = TSDB_CODE_SUCCESS;
  bool jobs = false;
  sdbTraverse(sdb, SDB_XNODE_TASK, mndVisitXnodeOwner, &id, &jobs, &code);
  if (code != 0) return code;
  jobs = true;
  sdbTraverse(sdb, SDB_XNODE_JOB, mndVisitXnodeOwner, &id, &jobs, &code);
  return code;
}

static int32_t mndDropXnode(SMnode *pMnode, SRpcMsg *pReq, SXnodeObj *pObj, bool force) {
  TAOS_CHECK_RETURN(mndCheckXnodeMaintenance(pMnode, pObj, true));
  if (!force) TAOS_CHECK_RETURN(mndCheckXnodeOwners(pMnode, pObj->id));
  int32_t code = 0;
  int32_t lino = 0;

  STrans *pTrans = mndXnodeTransCreate(pMnode, TRN_POLICY_RETRY, TRN_CONFLICT_NOTHING, pReq, "drop-xnode",
                                       MND_OPER_DROP_XNODE);
  TSDB_CHECK_NULL(pTrans, code, lino, _OVER, terrno);

  mndTransSetSerial(pTrans);
  mDebug("trans:%d, to drop xnode:%d", pTrans->id, pObj->id);

  code = mndSetDropXnodeInfoToTrans(pMnode, pTrans, pObj, force);
  TSDB_CHECK_CODE(code, lino, _OVER);

  code = mndTransPrepare(pMnode, pTrans);

_OVER:
  mndTransDrop(pTrans);
  TAOS_RETURN(code);
}

static int32_t mndSetDropXnodeUserPassRedoLogs(STrans *pTrans, SXnodeUserPassObj *pObj) {
  int32_t  code = 0;
  SSdbRaw *pRedoRaw = mndXnodeUserPassActionEncode(pObj);
  if (pRedoRaw == NULL) {
    code = terrno;
    TAOS_RETURN(code);
  }

  TAOS_CHECK_RETURN(mndTransAppendRedolog(pTrans, pRedoRaw));
  TAOS_CHECK_RETURN(sdbSetRawStatus(pRedoRaw, SDB_STATUS_DROPPING));
  TAOS_RETURN(code);
}

static int32_t mndSetDropXnodeUserPassCommitLogs(STrans *pTrans, SXnodeUserPassObj *pObj) {
  int32_t  code = 0;
  SSdbRaw *pCommitRaw = mndXnodeUserPassActionEncode(pObj);
  if (pCommitRaw == NULL) {
    code = terrno;
    TAOS_RETURN(code);
  }

  TAOS_CHECK_RETURN(mndTransAppendCommitlog(pTrans, pCommitRaw));
  TAOS_CHECK_RETURN(sdbSetRawStatus(pCommitRaw, SDB_STATUS_DROPPED));
  TAOS_RETURN(code);
}

static int32_t mndDropXnodeUserPass(SMnode *pMnode, SRpcMsg *pReq) {
  int32_t code = 0;
  int32_t lino = 0;
  SXnodeUserPassObj *pObj = mndAcquireFirstXnodeUserPass(pMnode);
  if (pObj == NULL) {
    return TSDB_CODE_SUCCESS;
  }

  STrans *pTrans = mndXnodeTransCreate(pMnode, TRN_POLICY_RETRY, TRN_CONFLICT_NOTHING, pReq, "drop-xnode-userpass",
                                       MND_OPER_DROP_XNODE);
  TSDB_CHECK_NULL(pTrans, code, lino, _OVER, terrno);

  mndTransSetSerial(pTrans);
  mDebug("trans:%d, to drop xnode user pass:%d", pTrans->id, pObj->id);

  code = mndSetDropXnodeUserPassRedoLogs(pTrans, pObj);
  TSDB_CHECK_CODE(code, lino, _OVER);

  code = mndSetDropXnodeUserPassCommitLogs(pTrans, pObj);
  TSDB_CHECK_CODE(code, lino, _OVER);

  code = mndTransPrepare(pMnode, pTrans);

_OVER:
  mndTransDrop(pTrans);
  mndReleaseXnodeUserPass(pMnode, pObj);
  TAOS_RETURN(code);
}

static int32_t mndDrainXnode(SMnode *pMnode, SRpcMsg *pReq, SXnodeObj *pObj) {
  int32_t code = 0;
  int32_t lino = 0;

  SXnodeObj xnodeObj = {0};
  xnodeObj.id = pObj->id;
  xnodeObj.status = (char *)xnodeDrainStatus;
  xnodeObj.statusLen = strlen(xnodeObj.status) + 1;
  xnodeObj.updateTime = taosGetTimestampMs();

  STrans *pTrans = mndXnodeTransCreate(pMnode, TRN_POLICY_RETRY, TRN_CONFLICT_NOTHING, pReq, "drain-xnode",
                                       MND_OPER_DRAIN_XNODE);
  TSDB_CHECK_NULL(pTrans, code, lino, _OVER, terrno);

  mndTransSetSerial(pTrans);
  mDebug("trans:%d, to drain xnode:%d", pTrans->id, xnodeObj.id);

  TAOS_CHECK_GOTO(mndSetCreateXnodeCommitLogs(pTrans, &xnodeObj), NULL, _OVER);
  code = mndTransPrepare(pMnode, pTrans);

_OVER:
  if (code != 0 && code != TSDB_CODE_ACTION_IN_PROGRESS) {
    mError("xnode:%d, failed to drain since %s", xnodeObj.id, tstrerror(code));
  }
  mndTransDrop(pTrans);
  TAOS_RETURN(code);
}

static bool mndReadXnodeDrain(SXnodeObj *obj, int64_t *updated, char *status);

static int32_t mndUndrainXnode(SMnode *pMnode, SRpcMsg *pReq, SXnodeObj *pObj, bool *pAsync) {
  int32_t code = 0;
  int32_t lino = 0;
  int64_t updated = 0;

  *pAsync = false;
  if (!mndReadXnodeDrain(pObj, &updated, NULL)) {
    return 0;
  }

  SXnodeObj xnodeObj = {0};
  xnodeObj.id = pObj->id;
  // SDB treats statusLen == 0 as "keep the previous value", so persist a
  // one-byte empty string to explicitly clear the drain status override.
  xnodeObj.status = taosMemoryCalloc(1, 1);
  if (xnodeObj.status == NULL) {
    TAOS_RETURN(terrno);
  }
  xnodeObj.statusLen = 1;
  xnodeObj.updateTime = taosGetTimestampMs();

  STrans *pTrans = mndXnodeTransCreate(pMnode, TRN_POLICY_RETRY, TRN_CONFLICT_NOTHING, pReq, "undrain-xnode",
                                       MND_OPER_UNDRAIN_XNODE);
  TSDB_CHECK_NULL(pTrans, code, lino, _OVER, terrno);

  mndTransSetSerial(pTrans);
  mDebug("trans:%d, to undrain xnode:%d", pTrans->id, xnodeObj.id);

  TAOS_CHECK_GOTO(mndSetCreateXnodeCommitLogs(pTrans, &xnodeObj), NULL, _OVER);
  code = mndTransPrepare(pMnode, pTrans);
  if (code == 0 || code == TSDB_CODE_ACTION_IN_PROGRESS) {
    *pAsync = true;
  }

_OVER:
  if (code != 0 && code != TSDB_CODE_ACTION_IN_PROGRESS) {
    mError("xnode:%d, failed to clear drain status since %s", xnodeObj.id, tstrerror(code));
  }
  mndTransDrop(pTrans);
  taosMemoryFreeClear(xnodeObj.status);
  TAOS_RETURN(code);
}

static int32_t mndWriteXnodeControl(SMnode *pMnode, void *arg) {
  SXnodeControlWrite *write = arg;
  switch (write->req->msgType) {
    case TDMT_MND_UPDATE_XNODE:
      return mndUpdateXnodeUserPassToken(pMnode, write->req, write->update);
    case TDMT_MND_DROP_XNODE:
      return mndDropXnode(pMnode, write->req, write->obj, write->force);
    case TDMT_MND_DRAIN_XNODE:
      TAOS_CHECK_RETURN(mndCheckXnodeMaintenance(pMnode, write->obj, true));
      if (write->drainRevision != atomic_load_64(&pMnode->xnodeDrainRevision)) {
        return TSDB_CODE_MND_TRANS_CONFLICT;
      }
      return mndDrainXnode(pMnode, write->req, write->obj);
    case TDMT_MND_UNDRAIN_XNODE:
      TAOS_CHECK_RETURN(mndCheckXnodeMaintenance(pMnode, write->obj, false));
      return mndUndrainXnode(pMnode, write->req, write->obj, &write->async);
    default:
      return TSDB_CODE_INVALID_MSG;
  }
}

static int32_t mndProcessDropXnodeReq(SRpcMsg *pReq) {
  SMnode        *pMnode = pReq->info.node;
  int32_t        code = -1;
  SXnodeObj     *pObj = NULL;
  SMDropXnodeReq dropReq = {0};
  bool           isSuperUser = false;

  code = mndValidateXnodePermissions(pMnode, pReq, MND_OPER_DROP_XNODE);
  if (code != TSDB_CODE_SUCCESS) {
    mError("failed check permission for drop xnode, code:%s", tstrerror(code));
    goto _OVER;
  }
  TAOS_CHECK_GOTO(tDeserializeSMDropXnodeReq(pReq->pCont, pReq->contLen, &dropReq), NULL, _OVER);
  mDebug("xnode:%d, start to drop", dropReq.xnodeId);

  if (dropReq.xnodeId <= 0 && (dropReq.url == NULL || strlen(dropReq.url) <= 0)) {
    code = TSDB_CODE_MND_XNODE_INVALID_MSG;
    goto _OVER;
  }

  if (dropReq.url != NULL && strlen(dropReq.url) > 0) {
    pObj = mndAcquireXnodeByURL(pMnode, dropReq.url);
    if (pObj == NULL) {
      code = terrno;
      goto _OVER;
    }
  } else {
    pObj = mndAcquireXnode(pMnode, dropReq.xnodeId);
    if (pObj == NULL) {
      code = terrno;
      goto _OVER;
    }
  }

  // send request
  char xnodeUrl[TSDB_XNODE_URL_LEN] = {0};
  snprintf(xnodeUrl, TSDB_XNODE_URL_LEN, "%s/xnode/%d?force=%s", XNODED_PIPE_SOCKET_URL, pObj->id,
           dropReq.force ? "true" : "false");
  code = mndXnodedRequest(XNODED_DROP, xnodeUrl, (SXnodedRequestTarget){.xnodeId = pObj->id}, migrationTimeout, NULL,
                          dropReq.force ? NULL : pReq, NULL);
  if (code != TSDB_CODE_SUCCESS) {
    if (!dropReq.force) goto _OVER;
    mWarn("xnode:%d, force drop continues after xnoded request failed, code:0x%x:%s", pObj->id, code,
          tstrerror(code));
    code = TSDB_CODE_SUCCESS;
    terrno = TSDB_CODE_SUCCESS;
  }

  SXnodeControlWrite write = {.req = pReq, .obj = pObj, .force = dropReq.force};
  code = mndRunXnodeWrite(pMnode, mndWriteXnodeControl, &write);
  if (code == 0) {
    code = TSDB_CODE_ACTION_IN_PROGRESS;
  }

_OVER:
  if (code != 0 && code != TSDB_CODE_ACTION_IN_PROGRESS) {
    mError("xnode:%d, failed to drop since %s", dropReq.xnodeId, tstrerror(code));
  }
  if (pObj != NULL) {
    mndReleaseXnode(pMnode, pObj);
  }
  tFreeSMDropXnodeReq(&dropReq);
  TAOS_RETURN(code);
}

static int32_t mndProcessDrainXnodeReq(SRpcMsg *pReq) {
  SMnode         *pMnode = pReq->info.node;
  int32_t         code = 0;
  SXnodeObj      *pObj = NULL;
  SMDrainXnodeReq drainReq = {0};
  SJson          *postContent = NULL;
  char           *pContStr = NULL;
  bool            isSuperUser = false;
  int64_t         startMs = taosGetTimestampMs();

  code = mndValidateXnodePermissions(pMnode, pReq, MND_OPER_DRAIN_XNODE);
  if (code != TSDB_CODE_SUCCESS) {
    mError("failed check permission for drain xnode, code:%s", tstrerror(code));
    goto _OVER;
  }
  TAOS_CHECK_GOTO(tDeserializeSMDrainXnodeReq(pReq->pCont, pReq->contLen, &drainReq), NULL, _OVER);
  mDebug("xnode:%d, start to drain", drainReq.xnodeId);

  if (drainReq.xnodeId <= 0) {
    code = TSDB_CODE_MND_XNODE_INVALID_MSG;
    goto _OVER;
  }

  pObj = mndAcquireXnode(pMnode, drainReq.xnodeId);
  if (pObj == NULL) {
    code = TSDB_CODE_MND_XNODE_NOT_EXIST;
    goto _OVER;
  }

  // send request
  char xnodeUrl[TSDB_XNODE_URL_LEN + 1] = {0};
  snprintf(xnodeUrl, TSDB_XNODE_URL_LEN + 1, "%s/xnode/drain/%d", XNODED_PIPE_SOCKET_URL, pObj->id);
  postContent = tjsonCreateObject();
  if (postContent == NULL) {
    code = terrno;
    goto _OVER;
  }
  TAOS_CHECK_GOTO(tjsonAddStringToObject(postContent, "xnode", pObj->url), NULL, _OVER);
  pContStr = tjsonToString(postContent);
  if (pContStr == NULL) {
    code = terrno;
    goto _OVER;
  }
  SXnodeControlWrite write = {.req = pReq, .obj = pObj,
                              .drainRevision = atomic_load_64(&pMnode->xnodeDrainRevision)};
  TAOS_CHECK_GOTO(mndXnodedRequest(XNODED_DRAIN, xnodeUrl, (SXnodedRequestTarget){.xnodeId = pObj->id},
                                   migrationTimeout, pContStr, pReq, NULL), NULL, _OVER);

  code = mndRunXnodeWrite(pMnode, mndWriteXnodeControl, &write);
  if (code == 0) {
    double duration = (double)(taosGetTimestampMs() - startMs) / 1000.0;
    auditRecord(pReq, pMnode->clusterId, "drainXnode", "", "", drainReq.sql, drainReq.sqlLen, duration, 0);
    code = TSDB_CODE_ACTION_IN_PROGRESS;
    goto _OVER;
  }

_OVER:
  if (code != 0 && code != TSDB_CODE_ACTION_IN_PROGRESS) {
    mError("xnode:%d, failed to drain since %s", drainReq.xnodeId, tstrerror(code));
  }

  if (postContent != NULL) {
    tjsonDelete(postContent);
  }
  if (pContStr != NULL) {
    taosMemoryFree(pContStr);
  }
  mndReleaseXnode(pMnode, pObj);
  tFreeSMDrainXnodeReq(&drainReq);
  TAOS_RETURN(code);
}

static int32_t mndProcessUndrainXnodeReq(SRpcMsg *pReq) {
  SMnode         *pMnode = pReq->info.node;
  int32_t         code = 0;
  SXnodeObj      *pObj = NULL;
  SMDrainXnodeReq undrainReq = {0};
  SXnodeControlWrite write = {.req = pReq};
  int64_t         updated = 0;
  SJson          *postContent = NULL;
  char           *pContStr = NULL;
  int64_t         startMs = taosGetTimestampMs();

  code = mndValidateXnodePermissions(pMnode, pReq, MND_OPER_UNDRAIN_XNODE);
  if (code != TSDB_CODE_SUCCESS) {
    mError("failed check permission for undrain xnode, code:%s", tstrerror(code));
    goto _OVER;
  }
  TAOS_CHECK_GOTO(tDeserializeSMDrainXnodeReq(pReq->pCont, pReq->contLen, &undrainReq), NULL, _OVER);
  mDebug("xnode:%d, start to undrain", undrainReq.xnodeId);

  if (undrainReq.xnodeId <= 0) {
    code = TSDB_CODE_MND_XNODE_INVALID_MSG;
    goto _OVER;
  }

  pObj = mndAcquireXnode(pMnode, undrainReq.xnodeId);
  if (pObj == NULL) {
    code = TSDB_CODE_MND_XNODE_NOT_EXIST;
    goto _OVER;
  }
  if (!mndReadXnodeDrain(pObj, &updated, NULL)) goto _OVER;

  // Send request
  char xnodeUrl[TSDB_XNODE_URL_LEN + 1] = {0};
  snprintf(xnodeUrl, TSDB_XNODE_URL_LEN + 1, "%s/xnode/undrain/%d", XNODED_PIPE_SOCKET_URL, pObj->id);
  postContent = tjsonCreateObject();
  if (postContent == NULL) {
    code = terrno;
    goto _OVER;
  }
  TAOS_CHECK_GOTO(tjsonAddStringToObject(postContent, "xnode", pObj->url), NULL, _OVER);
  pContStr = tjsonToString(postContent);
  if (pContStr == NULL) {
    code = terrno;
    goto _OVER;
  }
  TAOS_CHECK_GOTO(mndXnodedRequest(XNODED_UNDRAIN, xnodeUrl, (SXnodedRequestTarget){.xnodeId = pObj->id},
                                   migrationTimeout, pContStr, pReq, NULL), NULL, _OVER);

  write.obj = pObj;
  code = mndRunXnodeWrite(pMnode, mndWriteXnodeControl, &write);

_OVER:
  if (code == 0) {
    double duration = (double)(taosGetTimestampMs() - startMs) / 1000.0;
    auditRecord(pReq, pMnode->clusterId, "undrainXnode", "", "", undrainReq.sql, undrainReq.sqlLen, duration, 0);
    if (write.async) {
      code = TSDB_CODE_ACTION_IN_PROGRESS;
    }
  }

  if (code != 0 && code != TSDB_CODE_ACTION_IN_PROGRESS) {
    mError("xnode:%d, failed to undrain since %s", undrainReq.xnodeId, tstrerror(code));
  }

  if (postContent != NULL) {
    tjsonDelete(postContent);
  }
  if (pContStr != NULL) {
    taosMemoryFree(pContStr);
  }
  mndReleaseXnode(pMnode, pObj);
  tFreeSMDrainXnodeReq(&undrainReq);
  TAOS_RETURN(code);
}

// Positions of the expensive columns in the xnode schemas.
#define MND_XNODES_STATUS_COL_IDX      2
#define MND_XNODE_TASKS_FROM_COL_IDX   2
#define MND_XNODE_TASKS_TO_COL_IDX     3
#define MND_XNODE_TASKS_PARSER_COL_IDX 4
#define MND_XNODE_JOBS_CONFIG_COL_IDX  2

static void mndFreeXnodeShowView(void *data) {
  SXnodeShowView *view = data;
  if (view->remainingMs != NULL) taosHashCleanup(view->remainingMs);
  taosMemoryFree(view);
}

static int32_t mndParseXnodeConnections(SXnodeShowView *view, SJson *response) {
  cJSON *nodes = cJSON_GetObjectItemCaseSensitive((cJSON *)response, "nodes");
  cJSON *tag = cJSON_GetObjectItemCaseSensitive((cJSON *)response, "session");
  if (!cJSON_IsArray(nodes) || !cJSON_IsString(tag) ||
      !mndXnodeProofMatches(tag->valuestring, view->session)) {
    return TSDB_CODE_MND_XNODE_INVALID_MSG;
  }

  SHashObj *map = taosHashInit(16, taosGetDefaultHashFunction(TSDB_DATA_TYPE_INT), false, HASH_NO_LOCK);
  if (map == NULL) return terrno;
  int32_t code = 0;
  cJSON *row = NULL;
  cJSON_ArrayForEach(row, nodes) {
    cJSON *id = cJSON_GetArrayItem(row, 0);
    cJSON *ttl = cJSON_GetArrayItem(row, 1);
    if (!cJSON_IsArray(row) || cJSON_GetArraySize(row) != 2 ||
        !cJSON_IsNumber(id) || id->valueint <= 0 || id->valuedouble != id->valueint ||
        !cJSON_IsNumber(ttl) || ttl->valueint < 0 || ttl->valueint > XNODED_SHOW_WINDOW_MS ||
        ttl->valuedouble != ttl->valueint) {
      code = TSDB_CODE_MND_XNODE_INVALID_MSG;
      break;
    }
    int32_t nodeId = id->valueint;
    int32_t remaining = ttl->valueint;
    code = taosHashPut(map, &nodeId, sizeof(nodeId), &remaining, sizeof(remaining));
    if (code != 0) break;
  }
  if (code != 0) {
    taosHashCleanup(map);
    return code;
  }
  view->remainingMs = map;
  return 0;
}

static bool mndXnodeShowSession(SMnode *node, int64_t term, char tag[65]) {
  char launch[XNODED_LAUNCH_ID_LEN + 1] = {0};
  char message[64] = {0};
  if (!xnodeMgmtCaptureSession(node->clusterId, term, launch)) return false;
  int32_t len = snprintf(message, sizeof(message), "xnode:status:v1:%" PRId64, term);
  return len > 0 && len < (int32_t)sizeof(message) &&
         mndXnodeControlProof(launch, message, len, tag) == 0 &&
         xnodeMgmtMatchesSession(node->clusterId, term, launch);
}

static int32_t mndFetchXnodeShowView(SMnode *node, SShowObj *show, int64_t term) {
  SXnodeShowView *view = taosMemoryCalloc(1, sizeof(*view));
  if (view == NULL) return terrno;
  show->pShowCache = view;
  show->freeShowCache = mndFreeXnodeShowView;
  view->term = term;
  if (!mndXnodeShowSession(node, term, view->session)) return 0;

  // Charge the full round trip to the heartbeat window. Never compare clocks
  // across processes or grant a new window when a delayed response arrives.
  view->startedMs = taosGetMonotonicMs();
  SJson  *response = NULL;
  int32_t code = mndXnodedRequest(XNODED_STATUS, XNODED_PIPE_SOCKET_URL "/xnode", (SXnodedRequestTarget){0},
                                   defaultTimeout, NULL, NULL, &response);
  if (code == 0) code = mndParseXnodeConnections(view, response);
  if (response != NULL) tjsonDelete(response);
  if (code != 0) {
    mDebug("show:0x%" PRIx64 ", xnode observation unavailable, code:%d(%s)", show->id, code, tstrerror(code));
    terrno = 0;
  }
  return 0;
}

static const char *mndXnodeObservedStatus(SXnodeShowView *view, int32_t id, int64_t elapsed, bool fresh) {
  if (view == NULL || elapsed < 0 || elapsed >= XNODED_SHOW_WINDOW_MS) return "unknown";
  int32_t *remaining = taosHashGet(view->remainingMs, &id, sizeof(id));
  if (remaining == NULL) return "unknown";
  if (*remaining == 0) return "offline";
  return fresh && elapsed < *remaining ? "online" : "unknown";
}

static int32_t mndShowXnodeConnections(SMnode *node, SShowObj *show, SSDataBlock *block, int32_t count) {
  SXnodeShowView *view = show->pShowCache;
  char tag[65] = {0};
  if (view->remainingMs == NULL || !mndXnodeViewCurrent(node, view->term) ||
      !mndXnodeShowSession(node, view->term, tag) || !mndXnodeProofMatches(view->session, tag)) {
    view = NULL;
  }
  int64_t now = taosGetMonotonicMs();
  bool fresh = view != NULL && xnodeMgmtConfirmationFresh(node->clusterId, view->term, now);
  int64_t elapsed = view == NULL ? 0 : now - view->startedMs;
  SColumnInfoData *ids = taosArrayGet(block->pDataBlock, 0);
  SColumnInfoData *statuses = taosArrayGet(block->pDataBlock, MND_XNODES_STATUS_COL_IDX);
  for (int32_t row = 0; row < count; ++row) {
    if (!colDataIsNull_s(statuses, row)) continue;
    int32_t id = *(int32_t *)colDataGetData(ids, row);
    const char *status = mndXnodeObservedStatus(view, id, elapsed, fresh);
    char buf[TSDB_XNODE_STATUS_LEN + VARSTR_HEADER_SIZE] = {0};
    STR_TO_VARSTR(buf, status);
    TAOS_CHECK_RETURN(colDataSetVal(statuses, row, buf, false));
  }
  return 0;
}

static bool mndReadXnodeDrain(SXnodeObj *obj, int64_t *updated, char *status) {
  taosRLockLatch(&obj->lock);
  bool drain = obj->status != NULL && strcmp(obj->status, xnodeDrainStatus) == 0;
  *updated = obj->updateTime;
  if (status != NULL && obj->status != NULL) {
    STR_WITH_MAXSIZE_TO_VARSTR(status, obj->status, TSDB_XNODE_STATUS_LEN + VARSTR_HEADER_SIZE);
  }
  taosRUnLockLatch(&obj->lock);
  return drain;
}

static int32_t mndRetrieveXnodes(SRpcMsg *pReq, SShowObj *pShow, SSDataBlock *pBlock, int32_t rows) {
  SMnode *node = pReq->info.node;
  int64_t term = mndGetTerm(node);
  if (!mndXnodeViewCurrent(node, term)) return TSDB_CODE_SYN_NOT_LEADER;

  bool control = pShow->xnodeControlColumns != NULL;
  if (control && !mndXnodeTaskControllerRequest(node, pReq)) return TSDB_CODE_MND_NO_RIGHTS;
  bool display = !control && mndShowColRequested(pShow, MND_XNODES_STATUS_COL_IDX);
  if (display && pShow->pShowCache == NULL) {
    TAOS_CHECK_RETURN(mndFetchXnodeShowView(node, pShow, term));
  }

  int32_t count = 0;
  while (count < rows) {
    SXnodeObj *obj = NULL;
    pShow->pIter = sdbFetch(node->pSdb, SDB_XNODE, pShow->pIter, (void **)&obj);
    if (pShow->pIter == NULL) break;

    char url[TSDB_XNODE_URL_LEN + VARSTR_HEADER_SIZE] = {0};
    STR_WITH_MAXSIZE_TO_VARSTR(url, obj->url, pShow->pMeta->pSchemas[1].bytes);
    int64_t updated = 0;
    char status[TSDB_XNODE_STATUS_LEN + VARSTR_HEADER_SIZE] = {0};
    bool drain = mndReadXnodeDrain(obj, &updated, status);
    const void *values[] = {&obj->id, url, status, &obj->createTime, &updated, &drain};
    int32_t code = 0;
    for (int32_t col = 0; col < pShow->numOfColumns; ++col) {
      SColumnInfoData *column = taosArrayGet(pBlock->pDataBlock, col);
      if (col == MND_XNODES_STATUS_COL_IDX && !control && !drain) {
        colDataSetNULL(column, count);
        continue;
      }
      code = colDataSetVal(column, count, values[col], false);
      if (code != 0) break;
    }
    sdbRelease(node->pSdb, obj);
    if (code != 0) return code;
    ++count;
  }

  if (display) TAOS_CHECK_RETURN(mndShowXnodeConnections(node, pShow, pBlock, count));
  if (!mndXnodeViewCurrent(node, term)) return TSDB_CODE_SYN_NOT_LEADER;
  pShow->numOfRows += count;
  return count;
}

int32_t mndGetXnodeShowStatus(SXnodeObj *pObj, char *status, int32_t statusLen) {
  int64_t updated = 0;
  tstrncpy(status, mndReadXnodeDrain(pObj, &updated, NULL) ? xnodeDrainStatus : "unknown", statusLen);
  return 0;
}

static void mndCancelGetNextXnode(SMnode *pMnode, void *pIter) {
  SSdb *pSdb = pMnode->pSdb;
  sdbCancelFetchByType(pSdb, pIter, SDB_XNODE);
}

/** xnode task section **/

static SXnodeTaskObj *mndAcquireXnodeTaskByName(SMnode *pMnode, const char *name) {
  SSdb *pSdb = pMnode->pSdb;
  if (name == NULL) {
    terrno = TSDB_CODE_MND_XNODE_INVALID_MSG;
    return NULL;
  }

  void *pIter = NULL;
  while (1) {
    SXnodeTaskObj *pTask = NULL;
    pIter = sdbFetch(pSdb, SDB_XNODE_TASK, pIter, (void **)&pTask);
    if (pIter == NULL) break;
    if (pTask->name == NULL) {
      sdbRelease(pSdb, pTask);
      continue;
    }

    if (strcasecmp(name, pTask->name) == 0) {
      sdbCancelFetch(pSdb, pIter);
      return pTask;
    }

    sdbRelease(pSdb, pTask);
  }

  mDebug("xnode task:%s, not found", name);
  terrno = TSDB_CODE_MND_XNODE_TASK_NOT_EXIST;
  return NULL;
}

static void mndFreeXnodeTask(SXnodeTaskObj *pObj) {
  taosMemoryFreeClear(pObj->name);
  taosMemoryFreeClear(pObj->sourceDsn);
  taosMemoryFreeClear(pObj->sinkDsn);
  taosMemoryFreeClear(pObj->parser);
  taosMemoryFreeClear(pObj->reason);
  taosMemoryFreeClear(pObj->status);
  taosMemoryFreeClear(pObj->createdBy);
  taosMemoryFreeClear(pObj->labels);
}

static bool mndXnodeValidExecution(int64_t version, int8_t desiredState) {
  return version > 0 &&
         (desiredState == XNODE_TASK_DESIRED_STATE_RUNNING || desiredState == XNODE_TASK_DESIRED_STATE_STOPPED);
}

// Task and Job rows use the same record-format boundary.  The numeric
// execution versions are intentionally independent after a Job is created:
// a Job can advance for a move/report while its parent Task remains on the
// same plan.  Therefore compatibility is about legacy versus versioned
// format, not about equality of the two version numbers.
static bool mndXnodeExecutionFormatCompatible(int64_t taskVersion, int64_t jobVersion) {
  return (taskVersion == 0 && jobVersion == 0) || (taskVersion > 0 && jobVersion > 0);
}

static bool mndXnodeInstanceValid(const char *id) {
  return (id[6] & 0xf0) == 0x40 && (id[8] & 0xc0) == 0x80;
}

static int32_t mndXnodeInstanceColumn(SColumnInfoData *column, int32_t row, const char *id) {
  if (!mndXnodeInstanceValid(id)) return colDataSetVal(column, row, NULL, true);
  static const char hex[] = "0123456789abcdef";
  char value[VARSTR_HEADER_SIZE + TSDB_XNODE_INSTANCE_TEXT_LEN] = {0};
  char *dst = varDataVal(value);
  for (int32_t idx = 0; idx < TSDB_XNODE_INSTANCE_BYTES; ++idx) {
    if (idx == 4 || idx == 6 || idx == 8 || idx == 10) *dst++ = '-';
    *dst++ = hex[(uint8_t)id[idx] >> 4];
    *dst++ = hex[id[idx] & 0x0f];
  }
  varDataSetLen(value, TSDB_XNODE_INSTANCE_TEXT_LEN);
  return colDataSetVal(column, row, value, false);
}

SSdbRaw *mndXnodeTaskActionEncode(SXnodeTaskObj *pObj) {
  int32_t code = 0;
  int32_t lino = 0;
  terrno = TSDB_CODE_OUT_OF_MEMORY;
  if (NULL == pObj) {
    terrno = TSDB_CODE_INVALID_PARA;
    return NULL;
  }

  int32_t totalStrLen = pObj->nameLen + pObj->sourceDsnLen + pObj->sinkDsnLen + pObj->parserLen + pObj->reasonLen +
                        pObj->statusLen + pObj->createdByLen + pObj->labelsLen;
  int32_t rawDataLen = sizeof(SXnodeTaskObj) + TSDB_XNODE_RESERVE_SIZE + totalStrLen +
                       sizeof(int64_t) + sizeof(int32_t) + sizeof(int8_t) * 2;

  // A snapshot of a legacy row is not a new START. Keep the old wire format
  // until a versioned decision is committed, even after all nodes upgrade.
  int8_t sver = pObj->executionVersion == 0 ? TSDB_XNODE_VER_NUMBER : TSDB_XNODE_EXEC_VER;
  if (sver == TSDB_XNODE_EXEC_VER &&
      (!mndXnodeValidExecution(pObj->executionVersion, pObj->desiredState) || pObj->planSize < XNODE_PLAN_UNSET)) {
    terrno = TSDB_CODE_SDB_INVALID_DATA_CONTENT;
    return NULL;
  }
  SSdbRaw *pRaw = sdbAllocRaw(SDB_XNODE_TASK, sver, rawDataLen);
  if (pRaw == NULL) goto _OVER;

  int32_t dataPos = 0;
  SDB_SET_INT32(pRaw, dataPos, pObj->id, _OVER)
  SDB_SET_INT64(pRaw, dataPos, pObj->createTime, _OVER)
  SDB_SET_INT64(pRaw, dataPos, pObj->updateTime, _OVER)
  SDB_SET_INT32(pRaw, dataPos, pObj->statusLen, _OVER)
  SDB_SET_BINARY(pRaw, dataPos, pObj->status, pObj->statusLen, _OVER)
  SDB_SET_INT32(pRaw, dataPos, pObj->via, _OVER)
  SDB_SET_INT32(pRaw, dataPos, pObj->xnodeId, _OVER)
  SDB_SET_INT32(pRaw, dataPos, pObj->nameLen, _OVER)
  SDB_SET_BINARY(pRaw, dataPos, pObj->name, pObj->nameLen, _OVER)
  SDB_SET_INT32(pRaw, dataPos, pObj->sourceType, _OVER)
  SDB_SET_INT32(pRaw, dataPos, pObj->sourceDsnLen, _OVER)
  SDB_SET_BINARY(pRaw, dataPos, pObj->sourceDsn, pObj->sourceDsnLen, _OVER)
  SDB_SET_INT32(pRaw, dataPos, pObj->sinkType, _OVER)
  SDB_SET_INT32(pRaw, dataPos, pObj->sinkDsnLen, _OVER)
  SDB_SET_BINARY(pRaw, dataPos, pObj->sinkDsn, pObj->sinkDsnLen, _OVER)
  SDB_SET_INT32(pRaw, dataPos, pObj->parserLen, _OVER)
  SDB_SET_BINARY(pRaw, dataPos, pObj->parser, pObj->parserLen, _OVER)
  SDB_SET_INT32(pRaw, dataPos, pObj->reasonLen, _OVER)
  SDB_SET_BINARY(pRaw, dataPos, pObj->reason, pObj->reasonLen, _OVER)
  SDB_SET_INT32(pRaw, dataPos, pObj->createdByLen, _OVER)
  SDB_SET_BINARY(pRaw, dataPos, pObj->createdBy, pObj->createdByLen, _OVER)
  SDB_SET_INT32(pRaw, dataPos, pObj->labelsLen, _OVER)
  SDB_SET_BINARY(pRaw, dataPos, pObj->labels, pObj->labelsLen, _OVER)

  char reserved[TSDB_XNODE_RESERVE_SIZE] = {0};
  if (sver == TSDB_XNODE_EXEC_VER) memcpy(reserved, pObj->xnodeInstanceId, TSDB_XNODE_INSTANCE_BYTES);
  SDB_SET_BINARY(pRaw, dataPos, reserved, sizeof(reserved), _OVER)
  SDB_SET_INT64(pRaw, dataPos, pObj->ownerId, _OVER)
  SDB_SET_INT32(pRaw, dataPos, pObj->acctId, _OVER)
  SDB_SET_INT8(pRaw, dataPos, pObj->desiredState, _OVER)
  SDB_SET_INT8(pRaw, dataPos, pObj->type, _OVER)
  if (sver == TSDB_XNODE_EXEC_VER) {
    SDB_SET_INT64(pRaw, dataPos, pObj->executionVersion, _OVER)
    SDB_SET_INT32(pRaw, dataPos, pObj->planSize, _OVER)
  }
  SDB_SET_DATALEN(pRaw, dataPos, _OVER)

  terrno = 0;

_OVER:
  if (terrno != 0) {
    mError("xnode task:%d, failed to encode to raw:%p since %s", pObj->id, pRaw, terrstr());
    sdbFreeRaw(pRaw);
    return NULL;
  }

  mTrace("xnode task:%d, encode to raw:%p, row:%p", pObj->id, pRaw, pObj);
  return pRaw;
}

SSdbRow *mndXnodeTaskActionDecode(SSdbRaw *pRaw) {
  int32_t code = 0;
  int32_t lino = 0;
  terrno = TSDB_CODE_OUT_OF_MEMORY;
  SSdbRow       *pRow = NULL;
  SXnodeTaskObj *pObj = NULL;

  if (NULL == pRaw) {
    terrno = TSDB_CODE_INVALID_PARA;
    return NULL;
  }

  int8_t sver = 0;
  if (sdbGetRawSoftVer(pRaw, &sver) != 0) goto _OVER;

  if (sver != TSDB_XNODE_VER_NUMBER && sver != TSDB_XNODE_EXEC_VER) {
    terrno = TSDB_CODE_SDB_INVALID_DATA_VER;
    goto _OVER;
  }

  pRow = sdbAllocRow(sizeof(SXnodeTaskObj));
  if (pRow == NULL) goto _OVER;

  pObj = sdbGetRowObj(pRow);
  if (pObj == NULL) goto _OVER;

  int32_t dataPos = 0;
  SDB_GET_INT32(pRaw, dataPos, &pObj->id, _OVER)
  SDB_GET_INT64(pRaw, dataPos, &pObj->createTime, _OVER)
  SDB_GET_INT64(pRaw, dataPos, &pObj->updateTime, _OVER)
  SDB_GET_INT32(pRaw, dataPos, &pObj->statusLen, _OVER)
  if (pObj->statusLen > 0) {
    pObj->status = taosMemoryCalloc(pObj->statusLen + 1, 1);
    if (pObj->status == NULL) goto _OVER;
    SDB_GET_BINARY(pRaw, dataPos, pObj->status, pObj->statusLen, _OVER)
  }

  SDB_GET_INT32(pRaw, dataPos, &pObj->via, _OVER)
  SDB_GET_INT32(pRaw, dataPos, &pObj->xnodeId, _OVER)

  SDB_GET_INT32(pRaw, dataPos, &pObj->nameLen, _OVER)
  if (pObj->nameLen > 0) {
    pObj->name = taosMemoryCalloc(pObj->nameLen + 1, 1);
    if (pObj->name == NULL) goto _OVER;
    SDB_GET_BINARY(pRaw, dataPos, pObj->name, pObj->nameLen, _OVER)
  }

  SDB_GET_INT32(pRaw, dataPos, &pObj->sourceType, _OVER)
  SDB_GET_INT32(pRaw, dataPos, &pObj->sourceDsnLen, _OVER)
  if (pObj->sourceDsnLen > 0) {
    pObj->sourceDsn = taosMemoryCalloc(pObj->sourceDsnLen + 1, 1);
    if (pObj->sourceDsn == NULL) goto _OVER;
    SDB_GET_BINARY(pRaw, dataPos, pObj->sourceDsn, pObj->sourceDsnLen, _OVER)
  }

  SDB_GET_INT32(pRaw, dataPos, &pObj->sinkType, _OVER)
  SDB_GET_INT32(pRaw, dataPos, &pObj->sinkDsnLen, _OVER)
  if (pObj->sinkDsnLen > 0) {
    pObj->sinkDsn = taosMemoryCalloc(pObj->sinkDsnLen + 1, 1);
    if (pObj->sinkDsn == NULL) goto _OVER;
    SDB_GET_BINARY(pRaw, dataPos, pObj->sinkDsn, pObj->sinkDsnLen, _OVER)
  }

  SDB_GET_INT32(pRaw, dataPos, &pObj->parserLen, _OVER)
  if (pObj->parserLen > 0) {
    pObj->parser = taosMemoryCalloc(pObj->parserLen + 1, 1);
    if (pObj->parser == NULL) goto _OVER;
    SDB_GET_BINARY(pRaw, dataPos, pObj->parser, pObj->parserLen, _OVER)
  }

  SDB_GET_INT32(pRaw, dataPos, &pObj->reasonLen, _OVER)
  if (pObj->reasonLen > 0) {
    pObj->reason = taosMemoryCalloc(pObj->reasonLen + 1, 1);
    if (pObj->reason == NULL) goto _OVER;
    SDB_GET_BINARY(pRaw, dataPos, pObj->reason, pObj->reasonLen, _OVER)
  }

  SDB_GET_INT32(pRaw, dataPos, &pObj->createdByLen, _OVER)
  if (pObj->createdByLen > 0) {
    pObj->createdBy = taosMemoryCalloc(pObj->createdByLen + 1, 1);
    if (pObj->createdBy == NULL) goto _OVER;
    SDB_GET_BINARY(pRaw, dataPos, pObj->createdBy, pObj->createdByLen, _OVER)
  }

  SDB_GET_INT32(pRaw, dataPos, &pObj->labelsLen, _OVER)
  if (pObj->labelsLen > 0) {
    pObj->labels = taosMemoryCalloc(pObj->labelsLen + 1, 1);
    if (pObj->labels == NULL) goto _OVER;
    SDB_GET_BINARY(pRaw, dataPos, pObj->labels, pObj->labelsLen, _OVER)
  }

  char reserved[TSDB_XNODE_RESERVE_SIZE] = {0};
  SDB_GET_BINARY(pRaw, dataPos, reserved, sizeof(reserved), _OVER)
  if (sver == TSDB_XNODE_EXEC_VER) memcpy(pObj->xnodeInstanceId, reserved, TSDB_XNODE_INSTANCE_BYTES);
  // Legacy rows may include allocation slack. Only the explicit record
  // version distinguishes a decision from padding, never the row length.
  pObj->planSize = XNODE_PLAN_UNSET;
  if (sver == TSDB_XNODE_VER_NUMBER) mndXnodeNormalizeLegacyStatus(&pObj->status, &pObj->statusLen);
  if (dataPos + sizeof(int64_t) + sizeof(int32_t) <= pRaw->dataLen) {
    SDB_GET_INT64(pRaw, dataPos, &pObj->ownerId, _OVER)
    SDB_GET_INT32(pRaw, dataPos, &pObj->acctId, _OVER)
  }
  if (dataPos + sizeof(int8_t) <= pRaw->dataLen) {
    SDB_GET_INT8(pRaw, dataPos, &pObj->desiredState, _OVER)
  } else {
    pObj->desiredState = mndXnodeDesiredStateFromStatus(pObj->status);
  }
  if (sver == TSDB_XNODE_VER_NUMBER && pObj->desiredState == XNODE_TASK_DESIRED_STATE_UNKNOWN) {
    pObj->desiredState = mndXnodeDesiredStateFromStatus(pObj->status);
  }
  if (dataPos + sizeof(int8_t) <= pRaw->dataLen) {
    SDB_GET_INT8(pRaw, dataPos, &pObj->type, _OVER)
  }
  if (sver == TSDB_XNODE_EXEC_VER) {
    SDB_GET_INT64(pRaw, dataPos, &pObj->executionVersion, _OVER)
    SDB_GET_INT32(pRaw, dataPos, &pObj->planSize, _OVER)
    if (dataPos != pRaw->dataLen || !mndXnodeValidExecution(pObj->executionVersion, pObj->desiredState) ||
        pObj->planSize < XNODE_PLAN_UNSET) {
      terrno = TSDB_CODE_SDB_INVALID_DATA_CONTENT;
      goto _OVER;
    }
  }

  terrno = 0;

_OVER:
  if (terrno != 0) {
    mError("xnode task:%d, failed to decode from raw:%p since %s", pObj == NULL ? 0 : pObj->id, pRaw, terrstr());
    if (pObj != NULL) mndFreeXnodeTask(pObj);
    taosMemoryFreeClear(pRow);
    return NULL;
  }

  mTrace("xnode:%d, decode from raw:%p, row:%p", pObj->id, pRaw, pObj);
  return pRow;
}

int32_t mndXnodeTaskActionInsert(SSdb *pSdb, SXnodeTaskObj *pObj) {
  mndInvalidateXnodeDrain(pSdb);
  const int64_t initial = 1;
  memcpy(pObj->viewRevision, &initial, sizeof(initial));
  if (pSdb != NULL && pObj->executionVersion > 0) atomic_store_8(&pSdb->pMnode->xnodeExecFormatSeen, 1);
  mDebug("xtask:%d, perform insert action, row:%p", pObj->id, pObj);
  if (mndXnodeIsRdbTask(pObj)) {
    ++pSdb->pMnode->xnodeRdbTargetVersion;
  }
  return 0;
}

int32_t mndXnodeTaskActionDelete(SSdb *pSdb, SXnodeTaskObj *pObj) {
  mDebug("xtask:%d, perform delete action, row:%p", pObj->id, pObj);
  mndFreeXnodeTask(pObj);
  return 0;
}

int32_t mndXnodeTaskActionUpdate(SSdb *pSdb, SXnodeTaskObj *pOld, SXnodeTaskObj *pNew) {
  mDebug("xtask:%d, perform update action, old row:%p new row:%p", pOld->id, pOld, pNew);

  taosWLockLatch(&pOld->lock);
  bool oldRdb = mndXnodeIsRdbTask(pOld);
  bool newRdb = mndXnodeIsRdbTask(pNew);
  if (oldRdb != newRdb ||
      (newRdb && (strcmp(pOld->sinkDsn, pNew->sinkDsn) != 0 || strcmp(pOld->sourceDsn, pNew->sourceDsn) != 0))) {
    ++pSdb->pMnode->xnodeRdbTargetVersion;
  }
  if (!mndXnodeSamePlacement(pOld, pNew)) mndInvalidateXnodeDrain(pSdb);
  pOld->via = pNew->via;
  pOld->xnodeId = pNew->xnodeId;
  pOld->sourceType = pNew->sourceType;
  pOld->sinkType = pNew->sinkType;
  pOld->desiredState = pNew->desiredState;
  pOld->type = pNew->type;
  pOld->executionVersion = pNew->executionVersion;
  memcpy(pOld->xnodeInstanceId, pNew->xnodeInstanceId, TSDB_XNODE_INSTANCE_BYTES);
  pOld->planSize = pNew->planSize;
  mndAdvanceXnodeView(pOld);
  if (pSdb != NULL && pNew->executionVersion > 0) atomic_store_8(&pSdb->pMnode->xnodeExecFormatSeen, 1);
  if (pOld->ownerId == 0 && pNew->ownerId > 0) {
    pOld->ownerId = pNew->ownerId;
  }
  if (pOld->acctId == 0 && pNew->acctId > 0) {
    pOld->acctId = pNew->acctId;
  }
  swapFields(&pNew->statusLen, &pNew->status, &pOld->statusLen, &pOld->status);
  swapFields(&pNew->nameLen, &pNew->name, &pOld->nameLen, &pOld->name);
  swapFields(&pNew->sourceDsnLen, &pNew->sourceDsn, &pOld->sourceDsnLen, &pOld->sourceDsn);
  swapFields(&pNew->sinkDsnLen, &pNew->sinkDsn, &pOld->sinkDsnLen, &pOld->sinkDsn);
  swapFields(&pNew->parserLen, &pNew->parser, &pOld->parserLen, &pOld->parser);
  swapFields(&pNew->reasonLen, &pNew->reason, &pOld->reasonLen, &pOld->reason);
  swapFields(&pNew->labelsLen, &pNew->labels, &pOld->labelsLen, &pOld->labels);
  if (pNew->updateTime > pOld->updateTime) {
    pOld->updateTime = pNew->updateTime;
  }
  taosWUnLockLatch(&pOld->lock);
  return 0;
}

static int32_t mndSetCreateXnodeTaskRedoLogs(STrans *pTrans, SXnodeTaskObj *pObj) {
  int32_t  code = 0;
  SSdbRaw *pRedoRaw = mndXnodeTaskActionEncode(pObj);
  if (pRedoRaw == NULL) {
    code = TSDB_CODE_MND_RETURN_VALUE_NULL;
    if (terrno != 0) code = terrno;
    TAOS_RETURN(code);
  }
  TAOS_CHECK_RETURN(mndTransAppendRedolog(pTrans, pRedoRaw));
  TAOS_CHECK_RETURN(sdbSetRawStatus(pRedoRaw, SDB_STATUS_CREATING));
  TAOS_RETURN(code);
}

static int32_t mndSetCreateXnodeTaskUndoLogs(STrans *pTrans, SXnodeTaskObj *pObj) {
  int32_t  code = 0;
  SSdbRaw *pUndoRaw = mndXnodeTaskActionEncode(pObj);
  if (pUndoRaw == NULL) {
    code = TSDB_CODE_MND_RETURN_VALUE_NULL;
    if (terrno != 0) code = terrno;
    TAOS_RETURN(code);
  }
  TAOS_CHECK_RETURN(mndTransAppendUndolog(pTrans, pUndoRaw));
  TAOS_CHECK_RETURN(sdbSetRawStatus(pUndoRaw, SDB_STATUS_DROPPED));
  TAOS_RETURN(code);
}

static int32_t mndSetCreateXnodeTaskCommitLogs(STrans *pTrans, SXnodeTaskObj *pObj) {
  int32_t  code = 0;
  SSdbRaw *pCommitRaw = mndXnodeTaskActionEncode(pObj);
  if (pCommitRaw == NULL) {
    code = TSDB_CODE_MND_RETURN_VALUE_NULL;
    if (terrno != 0) code = terrno;
    TAOS_RETURN(code);
  }
  TAOS_CHECK_RETURN(mndTransAppendCommitlog(pTrans, pCommitRaw));
  TAOS_CHECK_RETURN(sdbSetRawStatus(pCommitRaw, SDB_STATUS_READY));
  TAOS_RETURN(code);
}
void mndReleaseXnodeTask(SMnode *pMnode, SXnodeTaskObj *pObj) {
  SSdb *pSdb = pMnode->pSdb;
  sdbRelease(pSdb, pObj);
}

static const char *getXTaskOptionByName(xTaskOptions *pOptions, const char *name) {
  if (pOptions == NULL || name == NULL) return NULL;
  for (int32_t i = 0; i < TMIN(pOptions->optionsNum, TSDB_XNODE_TASK_OPTIONS_MAX_NUM); ++i) {
    CowStr option = pOptions->options[i];
    if (option.ptr != NULL && strncasecmp(option.ptr, name, strlen(name)) == 0 && option.ptr[strlen(name)] == '=') {
      return option.ptr + strlen(name) + 1;
    }
  }
  return NULL;
}

static const char *mndXnodeTaskTypeName(int8_t type) {
  return type == XNODE_TASK_TYPE_REPLICA ? "replica" : "normal";
}

int32_t mndXnodeCheckTaskType(SMCreateXnodeTaskReq *pCreate, int8_t *type, const char **reservedParam) {
  if (pCreate == NULL || type == NULL) return TSDB_CODE_INVALID_PARA;
  const char *name = getXTaskOptionByName(&pCreate->options, "type");
  *type = XNODE_TASK_TYPE_NORMAL;
  if (name != NULL) {
    if (strcasecmp(name, "replica") != 0) return TSDB_CODE_MND_XNODE_INVALID_TASK_TYPE;
    *type = XNODE_TASK_TYPE_REPLICA;
  }
  if (*type == XNODE_TASK_TYPE_REPLICA) {
    if (pCreate->source.type != XNODE_TASK_SOURCE_DSN || pCreate->sink.type != XNODE_TASK_SINK_DSN ||
        pCreate->options.parser.ptr != NULL || pCreate->options.via > 0) {
      return TSDB_CODE_MND_XNODE_REPLICA_TASK_OPTION;
    }
    return TSDB_CODE_SUCCESS;
  }
  return mndXnodeCheckReservedReplicaParam(pCreate->source.cstr.ptr, pCreate->source.cstr.len, reservedParam);
}

static int32_t mndXnodeSetErrorResponse(SRpcMsg *pReq, int32_t code, const char *reason) {
  if (reason == NULL || pReq == NULL) return code;
  int32_t contLen = strlen(reason) + strlen(tstrerror(code)) + 32;
  void *pRsp = rpcMallocCont(contLen);
  if (pRsp == NULL) return terrno;
  pReq->info.rspLen = contLen;
  pReq->info.rsp = pRsp;
  if (code == TSDB_CODE_MND_XNODE_REPLICA_PARAM_RESERVED) {
    snprintf(pRsp, contLen, "DSN parameter %s is reserved for replica xnode task", reason);
  } else {
    snprintf(pRsp, contLen, "%s, since: %s", tstrerror(code), reason);
  }
  return code;
}

static bool mndXnodeTaskDeleting(const SXnodeTaskObj *pObj) {
  return pObj->status != NULL &&
         (strcmp(pObj->status, "deleting") == 0 || strcmp(pObj->status, "delete_failed") == 0);
}

static int32_t mndCheckXnodeStateOptions(SRpcMsg *req, const char *status, const char *reason, bool creating) {
  if (reason != NULL || (status != NULL && (!creating || strcasecmp(status, "created") != 0))) {
    return mndXnodeSetErrorResponse(req, TSDB_CODE_MND_XNODE_INVALID_MSG,
                                    "Task and job STATUS and REASON are read-only; use START, STOP or DROP XNODE TASK");
  }
  return TSDB_CODE_SUCCESS;
}

bool mndXnodeTaskControllerRequest(SMnode *pMnode, const SRpcMsg *pReq) {
  if (pReq == NULL) return false;
  SXnodeUserPassObj *pUserPass = mndAcquireFirstXnodeUserPass(pMnode);
  bool allowed = false;
  if (pUserPass != NULL) {
    taosRLockLatch(&pUserPass->lock);
    if (pUserPass->token != NULL && pUserPass->token[0] != '\0') {
      allowed = pReq->info.conn.isToken && strcmp(pReq->info.conn.identifier, pUserPass->token) == 0;
    } else {
      allowed = pUserPass->user != NULL && strcmp(pReq->info.conn.user, pUserPass->user) == 0;
    }
    taosRUnLockLatch(&pUserPass->lock);
    mndReleaseXnodeUserPass(pMnode, pUserPass);
  }
  return allowed;
}

static int32_t mndXnodeSixStarDriver(const char *dsn, int32_t len, char *driver, int32_t driverLen);

static bool mndXnodeIsRdbTaskDsns(const char *sourceDsn, int32_t sourceDsnLen, const char *sinkDsn,
                                 int32_t sinkDsnLen) {
  char sourceDriver[16] = {0};
  char sinkDriver[16] = {0};
  return sourceDsn != NULL && sinkDsn != NULL && sourceDsnLen > 0 && sinkDsnLen > 0 &&
         mndXnodeSixStarDriver(sourceDsn, sourceDsnLen, sourceDriver, sizeof(sourceDriver)) == 0 &&
         strcmp(sourceDriver, "tmq") == 0 &&
         mndXnodeSixStarDriver(sinkDsn, sinkDsnLen, sinkDriver, sizeof(sinkDriver)) == 0 &&
         (strcmp(sinkDriver, "mysql") == 0 || strcmp(sinkDriver, "postgres") == 0 || strcmp(sinkDriver, "mssql") == 0);
}

static bool mndXnodeIsRdbTask(const SXnodeTaskObj *pTask) {
  return mndXnodeIsRdbTaskDsns(pTask->sourceDsn, pTask->sourceDsnLen - 1, pTask->sinkDsn, pTask->sinkDsnLen - 1);
}

typedef struct {
  int64_t version;
  uint32_t magic;
  int32_t reqLen;
  int32_t sinkLen;
  int32_t checkLen;
  SXnodeCheckRoute route;
  char    data[];
} SXnodeRdbTargetCheck;

static const uint32_t xnodeTargetCheckMagic = 0x58524442;
static const int32_t xnodeTargetCheckHeader = (int32_t)offsetof(SXnodeRdbTargetCheck, data);
static const int64_t xnodeTaskCheckTimeoutMs = 60000;
static const int64_t xnodeTargetBatchTimeoutMs = 15000;
static const int32_t xnodeTaskCheckMaxAttempts = 3;

static int32_t mndXnodeQueueContinuation(SMnode *pMnode, const SRpcMsg *pReq, void *content, int32_t len,
                                         int64_t version, int32_t taskId) {
  SRpcMsg next = *pReq;
  next.pCont = content;
  next.contLen = len;
  next.info.rsp = NULL;
  next.info.rspLen = 0;
  next.xnodeTaskCheckVersion = version;
  EQueueType queue = WRITE_QUEUE;
  if (version == XNODE_TASK_CHECK_RDB_PENDING) {
    queue = XNODE_TASK_CHECK_QUEUE;
    if (next.xnodeTaskCheckDeadline == 0) {
      next.xnodeTaskCheckDeadline = taosGetMonoTimestampMs() + xnodeTaskCheckTimeoutMs;
    }
    next.xnodeTaskCheckId = taskId;
    ++next.xnodeTaskCheckAttempts;
  }
  int32_t code = pMnode->msgCb.putToQueueFp(pMnode->msgCb.mgmt, queue, &next);
  rpcFreeCont(next.pCont);
  return code == 0 ? TSDB_CODE_ACTION_IN_PROGRESS : code;
}

static int32_t mndXnodeQueueCheckedTask(SMnode *pMnode, const SRpcMsg *pReq, const void *content, int32_t len,
                                       int64_t version) {
  void *copy = rpcMallocCont(len);
  if (copy == NULL) return terrno;
  memcpy(copy, content, len);
  return mndXnodeQueueContinuation(pMnode, pReq, copy, len, version, 0);
}

static int64_t mndXnodeTaskCheckTimeout(int64_t deadline, int64_t limit) {
  return deadline == 0 ? limit : TMIN(limit, deadline - taosGetMonoTimestampMs());
}

static int64_t mndXnodeRdbTargetVersion(SMnode *pMnode) {
  SSdb *pSdb = pMnode->pSdb;
  sdbReadLock(pSdb, SDB_XNODE_TASK);
  int64_t version = pMnode->xnodeRdbTargetVersion;
  sdbUnLock(pSdb, SDB_XNODE_TASK);
  return version + 1;
}

static int32_t mndXnodeQueueRdbTargetCheck(SMnode *pMnode, SRpcMsg *pReq, const SXnodeTaskObj *pTask,
                                          const SXnodeTaskObj *pOld, int64_t version) {
  if (mndXnodeTaskCheckTimeout(pReq->xnodeTaskCheckDeadline, xnodeTaskCheckTimeoutMs) <= 0) {
    return TSDB_CODE_MND_XNODE_URL_RESP_TIMEOUT;
  }
  if (pReq->xnodeTaskCheckAttempts >= xnodeTaskCheckMaxAttempts) return TSDB_CODE_MND_TRANS_CONFLICT;

  int32_t sinkLen = pTask->sinkDsnLen;
  char   *checkBody = NULL;
  SXnodeCheckRoute route = {0};
  if (pOld != NULL) {
    SMCreateXnodeTaskReq checkReq = {0};
    if (pTask->type == XNODE_TASK_TYPE_REPLICA) {
      sinkLen = 0;
      checkReq.name = xCreateCowStr(pTask->nameLen - 1, pTask->name, false);
    }
    checkReq.xnodeId = pTask->xnodeId;
    checkReq.source = xCreateTaskSource(XNODE_TASK_SOURCE_DSN, pTask->sourceDsnLen - 1, pTask->sourceDsn);
    checkReq.sink = xCreateTaskSink(XNODE_TASK_SINK_DSN, pTask->sinkDsnLen - 1, pTask->sinkDsn);
    checkReq.options.via = pTask->via;
    int32_t code = mndXnodeBuildTaskCheckBody(pReq, &checkReq, pTask->type, pOld, NULL, &route, &checkBody);
    tFreeSMCreateXnodeTaskReq(&checkReq);
    TAOS_CHECK_RETURN(code);
  }
  int64_t checkLen = checkBody == NULL ? 0 : (int64_t)strlen(checkBody) + 1;
  int64_t len = (int64_t)xnodeTargetCheckHeader + pReq->contLen + sinkLen + checkLen;
  if (len > INT32_MAX) {
    taosMemoryFreeClear(checkBody);
    return TSDB_CODE_INVALID_MSG;
  }

  SXnodeRdbTargetCheck *pCheck = rpcMallocCont((int32_t)len);
  if (pCheck == NULL) {
    taosMemoryFreeClear(checkBody);
    return terrno;
  }
  pCheck->magic = xnodeTargetCheckMagic;
  pCheck->version = version;
  pCheck->reqLen = pReq->contLen;
  pCheck->sinkLen = sinkLen;
  pCheck->checkLen = (int32_t)checkLen;
  pCheck->route = route;
  memcpy(pCheck->data, pReq->pCont, pReq->contLen);
  if (sinkLen > 0) memcpy(pCheck->data + pReq->contLen, pTask->sinkDsn, sinkLen);
  if (checkBody != NULL) {
    memcpy(pCheck->data + pCheck->reqLen + pCheck->sinkLen, checkBody, pCheck->checkLen);
    taosMemoryFreeClear(checkBody);
  }

  int32_t taskId = pReq->msgType == TDMT_MND_CREATE_XNODE_TASK ? 0 : pTask->id;
  return mndXnodeQueueContinuation(pMnode, pReq, pCheck, (int32_t)len, XNODE_TASK_CHECK_RDB_PENDING, taskId);
}

static int32_t mndXnodeCheckRdbTargetBatch(const char *target, SJson *pTargets, int64_t deadline) {
  int32_t code = TSDB_CODE_OUT_OF_MEMORY;
  SJson  *pBody = tjsonCreateObject();
  SJson  *pResponse = NULL;
  char   *body = NULL;
  bool    conflict = false;
  char    url[TSDB_XNODE_URL_LEN] = {0};

  if (pBody == NULL) goto _OVER;
  TAOS_CHECK_GOTO(tjsonAddStringToObject(pBody, "target", target), NULL, _OVER);
  if (!cJSON_AddItemReferenceToObject(pBody, "existing", pTargets)) {
    code = TSDB_CODE_OUT_OF_MEMORY;
    goto _OVER;
  }
  body = tjsonToUnformattedString(pBody);
  if (body == NULL) {
    code = TSDB_CODE_OUT_OF_MEMORY;
    goto _OVER;
  }
  (void)snprintf(url, sizeof(url), "%s/task/rdb-target-conflict", XNODED_PIPE_SOCKET_URL);
  int64_t timeout = mndXnodeTaskCheckTimeout(deadline, xnodeTargetBatchTimeoutMs);
  if (timeout <= 0) {
    code = TSDB_CODE_MND_XNODE_URL_RESP_TIMEOUT;
    goto _OVER;
  }
  TAOS_CHECK_GOTO(mndXnodedRequest(XNODED_TARGET_CHECK, url, (SXnodedRequestTarget){0}, timeout, body, NULL,
                                   &pResponse), NULL, _OVER);
  if (tjsonGetObjectItem(pResponse, "conflict") == NULL) {
    code = TSDB_CODE_MND_XNODE_HTTP_CODE_ERROR;
    goto _OVER;
  }
  TAOS_CHECK_GOTO(tjsonGetBoolValue(pResponse, "conflict", &conflict), NULL, _OVER);
  if (conflict) code = TSDB_CODE_MND_XNODE_RDB_TARGET_CONFLICT;

_OVER:
  taosMemoryFree(body);
  tjsonDelete(pBody);
  tjsonDelete(pResponse);
  TAOS_RETURN(code);
}

static int32_t mndXnodeCheckRdbTarget(SMnode *pMnode, const char *sinkDsn, int32_t taskId, int64_t deadline) {
  const int32_t targetsPerBatch = 64;
  int32_t code = 0;
  SSdb *pSdb = pMnode->pSdb;
  void *pIter = NULL;
  SXnodeTaskObj *pOther = NULL;
  ESdbStatus status = SDB_STATUS_READY;
  SJson *pTargets = tjsonCreateArray();
  char *candidate = taosStrdup(sinkDsn);
  char *target = NULL;
  char *emptySource = NULL;
  int32_t count = 0;
  bool checkedBatch = false;

  if (candidate == NULL || pTargets == NULL) {
    code = TSDB_CODE_OUT_OF_MEMORY;
    goto _OVER;
  }
  TAOS_CHECK_GOTO(mndXnodeProtectHttpTaskDsns(&emptySource, &candidate), NULL, _OVER);
  while ((pIter = sdbFetchAll(pSdb, SDB_XNODE_TASK, pIter, (void **)&pOther, &status, true)) != NULL) {
    taosRLockLatch(&pOther->lock);
    bool include = pOther->id != taskId && status != SDB_STATUS_DROPPED && mndXnodeIsRdbTask(pOther);
    if (include) target = taosStrdup(pOther->sinkDsn);
    taosRUnLockLatch(&pOther->lock);
    sdbRelease(pSdb, pOther);
    if (taosGetMonoTimestampMs() >= deadline) {
      code = TSDB_CODE_MND_XNODE_URL_RESP_TIMEOUT;
      goto _OVER;
    }
    if (!include) continue;
    if (target == NULL) {
      code = TSDB_CODE_OUT_OF_MEMORY;
      goto _OVER;
    }
    TAOS_CHECK_GOTO(mndXnodeProtectHttpTaskDsns(&emptySource, &target), NULL, _OVER);
    SJson *entry = cJSON_CreateString(target);
    taosMemoryFreeClear(target);
    if (entry == NULL) {
      code = TSDB_CODE_OUT_OF_MEMORY;
      goto _OVER;
    }
    code = tjsonAddItemToArray(pTargets, entry);
    if (code != 0) {
      tjsonDelete(entry);
      goto _OVER;
    }
    if (++count == targetsPerBatch) {
      TAOS_CHECK_GOTO(mndXnodeCheckRdbTargetBatch(candidate, pTargets, deadline), NULL, _OVER);
      checkedBatch = true;
      count = 0;
      tjsonDelete(pTargets);
      pTargets = tjsonCreateArray();
      if (pTargets == NULL) {
        code = TSDB_CODE_OUT_OF_MEMORY;
        goto _OVER;
      }
    }
  }
  if (count > 0 || !checkedBatch) {
    code = mndXnodeCheckRdbTargetBatch(candidate, pTargets, deadline);
  }

_OVER:
  sdbCancelFetch(pSdb, pIter);
  taosMemoryFreeClear(candidate);
  taosMemoryFreeClear(target);
  tjsonDelete(pTargets);
  TAOS_RETURN(code);
}

static int32_t mndXnodeProcessRdbTargetCheck(SMnode *pMnode, SRpcMsg *pReq) {
  if (pReq->pCont == NULL || pReq->contLen < xnodeTargetCheckHeader ||
      pReq->xnodeTaskCheckVersion != XNODE_TASK_CHECK_RDB_PENDING || pReq->xnodeTaskCheckDeadline <= 0 ||
      pReq->xnodeTaskCheckAttempts <= 0 || pReq->xnodeTaskCheckAttempts > xnodeTaskCheckMaxAttempts) {
    return TSDB_CODE_INVALID_MSG;
  }
  const SXnodeRdbTargetCheck *pCheck = pReq->pCont;
  bool create = pReq->msgType == TDMT_MND_CREATE_XNODE_TASK;
  bool replicaAlter = !create && pCheck->sinkLen == 0 && pCheck->checkLen > 1;
  if ((!create && pReq->msgType != TDMT_MND_UPDATE_XNODE_TASK) ||
      pCheck->magic != xnodeTargetCheckMagic || pCheck->version <= 0 || pCheck->reqLen <= 0 ||
      (!replicaAlter && pCheck->sinkLen <= 1) || pCheck->checkLen < 0 || (create && pCheck->checkLen != 0) ||
      (create ? pReq->xnodeTaskCheckId != 0 : pReq->xnodeTaskCheckId <= 0) ||
      (int64_t)xnodeTargetCheckHeader + pCheck->reqLen + pCheck->sinkLen + pCheck->checkLen != pReq->contLen) {
    return TSDB_CODE_INVALID_MSG;
  }
  const char *sink = pCheck->data + pCheck->reqLen;
  const char *checkBody = sink + pCheck->sinkLen;
  if ((!replicaAlter && memchr(sink, '\0', pCheck->sinkLen) != sink + pCheck->sinkLen - 1) ||
      (pCheck->checkLen != 0 && memchr(checkBody, '\0', pCheck->checkLen) != checkBody + pCheck->checkLen - 1)) {
    return TSDB_CODE_INVALID_MSG;
  }
  int64_t deadline = pReq->xnodeTaskCheckDeadline;
  if (taosGetMonoTimestampMs() >= deadline) return TSDB_CODE_MND_XNODE_URL_RESP_TIMEOUT;
  if (replicaAlter) {
    TAOS_CHECK_RETURN(mndXnodeSendTaskCheck(pReq, checkBody));
  }

  if (create && mndXnodeRdbTargetVersion(pMnode) == pCheck->version) {
    SMCreateXnodeTaskReq createReq = {0};
    int8_t type = XNODE_TASK_TYPE_NORMAL;
    int32_t code = tDeserializeSMCreateXnodeTaskReq((void *)pCheck->data, pCheck->reqLen, &createReq);
    if (code == 0) code = mndXnodeCheckTaskType(&createReq, &type, NULL);
    if (code == 0) code = mndValidateXnodeTaskReq(pReq, &createReq, type, NULL);
    tFreeSMCreateXnodeTaskReq(&createReq);
    TAOS_CHECK_RETURN(code);
  }
  if (!replicaAlter && mndXnodeRdbTargetVersion(pMnode) == pCheck->version) {
    int32_t code = pCheck->checkLen == 0 ? 0 : mndXnodeSendTaskCheck(pReq, checkBody);
    if (code != 0) return code;
    code = mndXnodeCheckRdbTarget(pMnode, sink, pReq->xnodeTaskCheckId, deadline);
    if (mndXnodeRdbTargetVersion(pMnode) == pCheck->version) TAOS_CHECK_RETURN(code);
  }

  if (create) return mndXnodeQueueCheckedTask(pMnode, pReq, pCheck->data, pCheck->reqLen, pCheck->version);
  return mndXnodeQueueCheckedTask(pMnode, pReq, pCheck, xnodeTargetCheckHeader + pCheck->reqLen, pCheck->version);
}

static int32_t mndXnodeCheckRdbTaskVersion(SMnode *pMnode, SRpcMsg *pReq, const SXnodeTaskObj *pTask, STrans *pTrans,
                                         const SXnodeTaskObj *pOld, int64_t version) {
  if (taosGetMonoTimestampMs() >= pReq->xnodeTaskCheckDeadline) return TSDB_CODE_MND_XNODE_URL_RESP_TIMEOUT;
  int32_t code = mndTransCheckConflict(pMnode, pTrans);
  int64_t current = mndXnodeRdbTargetVersion(pMnode);
  if (pReq->xnodeTaskCheckVersion != current || code == TSDB_CODE_MND_TRANS_CONFLICT) {
    if (pReq->msgType == TDMT_MND_EDIT_XNODE_TASK) return TSDB_CODE_MND_TRANS_CONFLICT;
    return mndXnodeQueueRdbTargetCheck(pMnode, pReq, pTask, pOld, version == 0 ? current : version);
  }
  return code;
}

static int32_t mndCheckXnodeTarget(SMnode *node, int32_t id);
static int32_t mndCheckXnodeAbsent(SMnode *node, int32_t id);

static int32_t mndCreateXnodeTask(SMnode *pMnode, SRpcMsg *pReq, SMCreateXnodeTaskReq *pCreate, int8_t type,
                                  bool rdbTask) {
  int32_t code = -1;
  STrans *pTrans = NULL;
  SUserObj *pOperUser = NULL;
  SXnodeTaskObj xnodeObj = {.type = type};

  if (pCreate->xnodeId > 0) TAOS_CHECK_RETURN(mndCheckXnodeTarget(pMnode, pCreate->xnodeId));
  TAOS_CHECK_GOTO(mndAcquireUser(pMnode, pReq->info.conn.user, &pOperUser), NULL, _OVER);
  xnodeObj.createTime = taosGetTimestampMs();
  xnodeObj.updateTime = xnodeObj.createTime;
  xnodeObj.via = pCreate->options.via;
  xnodeObj.xnodeId = pCreate->xnodeId;
  xnodeObj.ownerId = pOperUser->uid;
  xnodeObj.acctId = pOperUser->acctId;
  xnodeObj.desiredState = XNODE_TASK_DESIRED_STATE_STOPPED;
  if (pCreate->desiredState.ptr != NULL) {
    code = mndXnodeParseDesiredState(&pCreate->desiredState, &xnodeObj.desiredState);
    if (code != TSDB_CODE_SUCCESS) goto _OVER;
  }

  xnodeObj.nameLen = pCreate->name.len + 1;
  xnodeObj.name = taosMemoryCalloc(1, xnodeObj.nameLen);
  if (xnodeObj.name == NULL) goto _OVER;
  (void)memcpy(xnodeObj.name, pCreate->name.ptr, pCreate->name.len);

  xnodeObj.sourceType = pCreate->source.type;
  xnodeObj.sourceDsnLen = pCreate->source.cstr.len + 1;
  xnodeObj.sourceDsn = taosMemoryCalloc(1, xnodeObj.sourceDsnLen);
  if (xnodeObj.sourceDsn == NULL) goto _OVER;
  (void)memcpy(xnodeObj.sourceDsn, pCreate->source.cstr.ptr, pCreate->source.cstr.len);

  xnodeObj.sinkType = pCreate->sink.type;
  xnodeObj.sinkDsnLen = pCreate->sink.cstr.len + 1;
  xnodeObj.sinkDsn = taosMemoryCalloc(1, xnodeObj.sinkDsnLen);
  if (xnodeObj.sinkDsn == NULL) goto _OVER;
  (void)memcpy(xnodeObj.sinkDsn, pCreate->sink.cstr.ptr, pCreate->sink.cstr.len);

  if (pCreate->options.parser.ptr != NULL) {
    if (pCreate->options.parser.len > TSDB_XNODE_TASK_PARSER_MAX_LEN) {
      code = TSDB_CODE_MND_XNODE_TASK_PARSER_TOO_LONG;
      goto _OVER;
    }
    xnodeObj.parserLen = pCreate->options.parser.len + 1;
    xnodeObj.parser = taosMemoryCalloc(1, xnodeObj.parserLen);
    if (xnodeObj.parser == NULL) goto _OVER;
    (void)memcpy(xnodeObj.parser, pCreate->options.parser.ptr, pCreate->options.parser.len);
  }

  xnodeObj.createdByLen = strlen(pReq->info.conn.user) + 1;
  xnodeObj.createdBy = taosMemoryCalloc(1, xnodeObj.createdByLen);
  if (xnodeObj.createdBy == NULL) goto _OVER;
  (void)memcpy(xnodeObj.createdBy, pReq->info.conn.user, xnodeObj.createdByLen - 1);

  const char *labels = getXTaskOptionByName(&pCreate->options, "labels");
  if (labels != NULL) {
    xnodeObj.labelsLen = strlen(labels) + 1;
    xnodeObj.labels = taosMemoryCalloc(1, xnodeObj.labelsLen);
    if (xnodeObj.labels == NULL) goto _OVER;
    (void)memcpy(xnodeObj.labels, labels, xnodeObj.labelsLen - 1);
  }

  if (mndXnodeTaskDeleting(&xnodeObj) || xnodeObj.desiredState != XNODE_TASK_DESIRED_STATE_STOPPED) {
    code = TSDB_CODE_MND_XNODE_INVALID_MSG;
    goto _OVER;
  }
  int64_t version = rdbTask ? mndXnodeRdbTargetVersion(pMnode) : 0;
  if (rdbTask && (pReq->xnodeTaskCheckVersion == 0 || pReq->xnodeTaskCheckVersion != version)) {
    code = mndXnodeQueueRdbTargetCheck(pMnode, pReq, &xnodeObj, NULL, version);
    goto _OVER;
  }
  xnodeObj.id = sdbGetMaxId(pMnode->pSdb, SDB_XNODE_TASK);
  pTrans = mndXnodeTransCreate(pMnode, TRN_POLICY_ROLLBACK, rdbTask ? TRN_CONFLICT_XNODE_RDB : TRN_CONFLICT_NOTHING,
                              pReq, "create-xnode-task", MND_OPER_CREATE_XNODE_TASK);
  if (pTrans == NULL) {
    code = TSDB_CODE_MND_RETURN_VALUE_NULL;
    if (terrno != 0) {
      code = terrno;
    }
    mError("failed to create transaction for xnode-task:%s, code:0x%x:%s", pCreate->name.ptr, code, tstrerror(code));
    goto _OVER;
  }
  mndTransSetSerial(pTrans);

  mInfo("trans:%d, creating xnode task:%d", pTrans->id, xnodeObj.id);

  TAOS_CHECK_GOTO(mndSetCreateXnodeTaskRedoLogs(pTrans, &xnodeObj), NULL, _OVER);
  TAOS_CHECK_GOTO(mndSetCreateXnodeTaskUndoLogs(pTrans, &xnodeObj), NULL, _OVER);
  TAOS_CHECK_GOTO(mndSetCreateXnodeTaskCommitLogs(pTrans, &xnodeObj), NULL, _OVER);
  if (rdbTask) TAOS_CHECK_GOTO(mndXnodeCheckRdbTaskVersion(pMnode, pReq, &xnodeObj, pTrans, NULL, 0), NULL, _OVER);
  TAOS_CHECK_GOTO(mndTransPrepare(pMnode, pTrans), NULL, _OVER);

  code = 0;

_OVER:
  mndReleaseUser(pMnode, pOperUser);
  mndFreeXnodeTask(&xnodeObj);
  mndTransDrop(pTrans);
  TAOS_RETURN(code);
}

// Helper function to parse and validate the request
static int32_t mndXnodeResolveCheckRoute(SMnode *node, const SXnodeTaskObj *old, int32_t id, SXnodeCheckRoute *route) {
  *route = (SXnodeCheckRoute){.id = id};
  if (id <= 0 || old == NULL || old->type != XNODE_TASK_TYPE_NORMAL || id != old->xnodeId) {
    return TSDB_CODE_SUCCESS;
  }
  TAOS_CHECK_RETURN(mndCheckXnodeTargetPending(node, id, false));
  SXnodeObj *owner = mndAcquireXnode(node, id);
  if (owner == NULL) {
    if (terrno != TSDB_CODE_MND_XNODE_NOT_EXIST) return terrno != 0 ? terrno : TSDB_CODE_MND_TRANS_CONFLICT;
    TAOS_CHECK_RETURN(mndCheckXnodeAbsent(node, id));
    route->id = 0;
  } else {
    int64_t updated = 0;
    route->draining = mndReadXnodeDrain(owner, &updated, NULL);
    mndReleaseXnode(node, owner);
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t mndXnodeBuildTaskCheckBody(SRpcMsg *pReq, SMCreateXnodeTaskReq *pCreateReq, int8_t type,
                                         const SXnodeTaskObj *pOld, const char *labels, SXnodeCheckRoute *route,
                                         char **ppBody) {
  int32_t code = 0;
  SJson  *postContent = NULL;
  char   *srcDsn = NULL;
  char   *sinkDsn = NULL;
  char   *oldFrom = NULL;
  char   *oldTo = NULL;

  postContent = tjsonCreateObject();
  if (postContent == NULL) {
    code = terrno;
    goto _OVER;
  }
  srcDsn = taosStrndupi(pCreateReq->source.cstr.ptr, (int64_t)pCreateReq->source.cstr.len);
  if (srcDsn == NULL) {
    code = terrno;
    goto _OVER;
  }
  sinkDsn = taosStrndupi(pCreateReq->sink.cstr.ptr, (int64_t)pCreateReq->sink.cstr.len);
  if (sinkDsn == NULL) {
    code = terrno;
    goto _OVER;
  }
  TAOS_CHECK_GOTO(mndXnodeProtectHttpTaskDsns(&srcDsn, &sinkDsn), NULL, _OVER);
  TAOS_CHECK_GOTO(tjsonAddStringToObject(postContent, "from", srcDsn), NULL, _OVER);
  TAOS_CHECK_GOTO(tjsonAddStringToObject(postContent, "to", sinkDsn), NULL, _OVER);
  TAOS_CHECK_GOTO(tjsonAddStringToObject(postContent, "type", mndXnodeTaskTypeName(type)), NULL, _OVER);
  if (pOld != NULL) {
    oldFrom = taosStrndupi(pOld->sourceDsn, pOld->sourceDsnLen - 1);
    oldTo = taosStrndupi(pOld->sinkDsn, pOld->sinkDsnLen - 1);
    if (oldFrom == NULL || oldTo == NULL) {
      code = terrno;
      goto _OVER;
    }
    TAOS_CHECK_GOTO(mndXnodeProtectHttpTaskDsns(&oldFrom, &oldTo), NULL, _OVER);
    TAOS_CHECK_GOTO(tjsonAddStringToObject(postContent, "old_from", oldFrom), NULL, _OVER);
    TAOS_CHECK_GOTO(tjsonAddStringToObject(postContent, "old_to", oldTo), NULL, _OVER);
  }

  TAOS_CHECK_GOTO(mndXnodeResolveCheckRoute(pReq->info.node, pOld, pCreateReq->xnodeId, route), NULL, _OVER);
  if (route->id > 0) {
    TAOS_CHECK_GOTO(tjsonAddDoubleToObject(postContent, "xnode_id", (double)route->id), NULL, _OVER);
    if (pOld != NULL && type == XNODE_TASK_TYPE_NORMAL) {
      TAOS_CHECK_GOTO(tjsonAddBoolToObject(postContent, "xnode_draining", route->draining), NULL, _OVER);
    }
  }

  if (pCreateReq->options.via > 0) {
    TAOS_CHECK_GOTO(tjsonAddDoubleToObject(postContent, "via", (double)pCreateReq->options.via), NULL, _OVER);
  }

  if (labels == NULL) labels = getXTaskOptionByName(&pCreateReq->options, "labels");
  if (labels != NULL) {
    TAOS_CHECK_GOTO(tjsonAddStringToObject(postContent, "labels", labels), NULL, _OVER);
  }

  TAOS_CHECK_GOTO(tjsonAddStringToObject(postContent, "created_by", pReq->info.conn.user), NULL, _OVER);

  *ppBody = tjsonToUnformattedString(postContent);
  if (*ppBody == NULL) code = terrno != 0 ? terrno : TSDB_CODE_OUT_OF_MEMORY;

_OVER:
  if (srcDsn != NULL) taosMemoryFreeClear(srcDsn);
  if (sinkDsn != NULL) taosMemoryFreeClear(sinkDsn);
  taosMemoryFreeClear(oldFrom);
  taosMemoryFreeClear(oldTo);
  tjsonDelete(postContent);
  TAOS_RETURN(code);
}

static int32_t mndXnodeSendTaskCheck(SRpcMsg *pReq, const char *body) {
  char xnodeUrl[TSDB_XNODE_URL_LEN] = {0};
  snprintf(xnodeUrl, TSDB_XNODE_URL_LEN, "%s/task/check", XNODED_PIPE_SOCKET_URL);
  int64_t timeout = mndXnodeTaskCheckTimeout(pReq->xnodeTaskCheckDeadline, xnodeTaskCheckTimeoutMs);
  if (timeout <= 0) return TSDB_CODE_MND_XNODE_URL_RESP_TIMEOUT;
  return mndXnodedRequest(XNODED_TASK_CHECK, xnodeUrl, (SXnodedRequestTarget){0}, timeout, body, pReq, NULL);
}

static int32_t mndValidateXnodeTaskReq(SRpcMsg *pReq, SMCreateXnodeTaskReq *pCreateReq, int8_t type,
                                      const SXnodeTaskObj *pOld) {
  char *body = NULL;
  SXnodeCheckRoute route = {0};
  int32_t code = mndXnodeBuildTaskCheckBody(pReq, pCreateReq, type, pOld, NULL, &route, &body);
  if (code == 0) code = mndXnodeSendTaskCheck(pReq, body);
  taosMemoryFreeClear(body);
  TAOS_RETURN(code);
}

// Helper function to check if xnode task already exists
static int32_t mndCheckXnodeTaskExists(SMnode *pMnode, const char *name) {
  SXnodeTaskObj *pObj = mndAcquireXnodeTaskByName(pMnode, name);
  if (pObj != NULL) {
    mError("xnode task:%s already exists", name);
    mndReleaseXnodeTask(pMnode, pObj);
    return TSDB_CODE_MND_XNODE_TASK_ALREADY_EXIST;
  }
  return TSDB_CODE_SUCCESS;
}

typedef struct {
  SRpcMsg              *req;
  SMCreateXnodeTaskReq *create;
} SXnodeCreateSinkWrite;

static int32_t mndWriteXnodeCreateSink(SMnode *pMnode, void *arg) {
  SXnodeCreateSinkWrite *write = arg;
  SUserObj              *owner = NULL;
  TAOS_CHECK_RETURN(mndValidateXnodePermissions(pMnode, write->req, MND_OPER_CREATE_XNODE_TASK));
  TAOS_CHECK_RETURN(mndCheckXnodeTaskExists(pMnode, write->create->name.ptr));
  TAOS_CHECK_RETURN(mndAcquireUser(pMnode, RPC_MSG_USER(write->req), &owner));
  int32_t code = mndXnodeNormalizeDatabaseSink(pMnode, write->req, owner, &write->create->sink);
  mndReleaseUser(pMnode, owner);
  TAOS_RETURN(code);
}

static int32_t mndCheckAndQueueXnodeCreate(SMnode *pMnode, SRpcMsg *pReq, SMCreateXnodeTaskReq *create, int8_t type) {
  bool normalize = create->sink.type == XNODE_TASK_SINK_DATABASE;
  if (normalize) {
    SXnodeCreateSinkWrite write = {.req = pReq, .create = create};
    TAOS_CHECK_RETURN(mndRunXnodeWrite(pMnode, mndWriteXnodeCreateSink, &write));
    TAOS_CHECK_RETURN(mndXnodeCheckCreateTaskSixStar(create));
  }
  TAOS_CHECK_RETURN(mndValidateXnodeTaskReq(pReq, create, type, NULL));
  if (!normalize) {
    return mndXnodeQueueCheckedTask(pMnode, pReq, pReq->pCont, pReq->contLen, XNODE_TASK_CHECK_CREATE_VALIDATED);
  }

  int32_t len = tSerializeSMCreateXnodeTaskReq(NULL, 0, create);
  if (len <= 0) return TSDB_CODE_INVALID_MSG;
  void *content = rpcMallocCont(len);
  if (content == NULL) return terrno;
  if (tSerializeSMCreateXnodeTaskReq(content, len, create) != len) {
    rpcFreeCont(content);
    return TSDB_CODE_INVALID_MSG;
  }
  return mndXnodeQueueContinuation(pMnode, pReq, content, len, XNODE_TASK_CHECK_CREATE_VALIDATED, 0);
}

static int32_t mndProcessCreateXnodeTaskReq(SRpcMsg *pReq) {
  SMnode              *pMnode = pReq->info.node;
  SMCreateXnodeTaskReq createReq = {0};
  int8_t               type = XNODE_TASK_TYPE_NORMAL;
  const char          *reservedParam = NULL;
  int64_t              version = pReq->xnodeTaskCheckVersion;
  if (version == XNODE_TASK_CHECK_RDB_PENDING) {
    TAOS_RETURN(mndXnodeProcessRdbTargetCheck(pMnode, pReq));
  }

  TAOS_CHECK_RETURN(mndValidateXnodePermissions(pMnode, pReq, MND_OPER_CREATE_XNODE_TASK));
  TAOS_CHECK_RETURN(tDeserializeSMCreateXnodeTaskReq(pReq->pCont, pReq->contLen, &createReq));
  int32_t code = 0;
  TAOS_CHECK_GOTO(mndCheckXnodeTaskExists(pMnode, createReq.name.ptr), NULL, _OVER);
  TAOS_CHECK_GOTO(mndCheckXnodeStateOptions(pReq, getXTaskOptionByName(&createReq.options, "status"),
                                           getXTaskOptionByName(&createReq.options, "reason"), true), NULL, _OVER);
  TAOS_CHECK_GOTO(mndXnodeCheckCreateTaskSixStar(&createReq), NULL, _OVER);
  code = mndXnodeCheckTaskType(&createReq, &type, &reservedParam);
  if (code != TSDB_CODE_SUCCESS) {
    code = mndXnodeSetErrorResponse(pReq, code, reservedParam);
    goto _OVER;
  }

  bool database = createReq.sink.type == XNODE_TASK_SINK_DATABASE;
  bool rdb = !database && mndXnodeIsRdbTaskDsns(createReq.source.cstr.ptr, createReq.source.cstr.len,
                                                createReq.sink.cstr.ptr, createReq.sink.cstr.len);
  if (version == 0 && !rdb) {
    code = mndCheckAndQueueXnodeCreate(pMnode, pReq, &createReq, type);
  } else if ((rdb && version >= 0) || (!rdb && !database && version == XNODE_TASK_CHECK_CREATE_VALIDATED)) {
    code = mndCreateXnodeTask(pMnode, pReq, &createReq, type, rdb);
    if (code == TSDB_CODE_SUCCESS) code = TSDB_CODE_ACTION_IN_PROGRESS;
  } else {
    code = TSDB_CODE_INVALID_MSG;
  }

_OVER:
  if (code != 0 && code != TSDB_CODE_ACTION_IN_PROGRESS) {
    mError("xnode task:%s, failed to create since %s", createReq.name.ptr ? createReq.name.ptr : "unknown",
           tstrerror(code));
  }
  tFreeSMCreateXnodeTaskReq(&createReq);
  TAOS_RETURN(code);
}

// Builds the POST body for starting pObj. Local failures (allocation, JSON,
// DSN envelope encryption) are deterministic and fail-closed: the caller must
// surface them before committing the desired-state transaction.
int32_t mndXnodeBuildHttpTaskBody(const SXnodeTaskObj *pObj, char **ppContStr) {
  int32_t code = 0;
  struct {
    SJson *postContent;
    char  *srcDsn;
    char  *sinkDsn;
    char  *parser;
  } req = {0};

  req.postContent = tjsonCreateObject();
  if (req.postContent == NULL) {
    code = terrno;
    goto _OVER;
  }
  req.srcDsn = taosStrndupi(pObj->sourceDsn, (int64_t)pObj->sourceDsnLen);
  if (req.srcDsn == NULL) {
    code = terrno;
    goto _OVER;
  }
  req.sinkDsn = taosStrndupi(pObj->sinkDsn, (int64_t)pObj->sinkDsnLen);
  if (req.sinkDsn == NULL) {
    code = terrno;
    goto _OVER;
  }
  TAOS_CHECK_GOTO(mndXnodeProtectHttpTaskDsns(&req.srcDsn, &req.sinkDsn), NULL, _OVER);
  TAOS_CHECK_GOTO(tjsonAddStringToObject(req.postContent, "from", req.srcDsn), NULL, _OVER);
  TAOS_CHECK_GOTO(tjsonAddStringToObject(req.postContent, "to", req.sinkDsn), NULL, _OVER);
  TAOS_CHECK_GOTO(tjsonAddStringToObject(req.postContent, "type", mndXnodeTaskTypeName(pObj->type)), NULL, _OVER);

  if (pObj->parserLen > 0) {
    req.parser = taosStrndupi(pObj->parser, (int64_t)pObj->parserLen);
    if (req.parser == NULL) {
      code = terrno;
      goto _OVER;
    }
    TAOS_CHECK_GOTO(tjsonAddStringToObject(req.postContent, "parser", req.parser), NULL, _OVER);
  }

  if (pObj->xnodeId > 0) {
    TAOS_CHECK_GOTO(tjsonAddDoubleToObject(req.postContent, "xnode_id", (double)pObj->xnodeId), NULL, _OVER);
  }

  if (pObj->via > 0) {
    TAOS_CHECK_GOTO(tjsonAddDoubleToObject(req.postContent, "via", (double)pObj->via), NULL, _OVER);
  }

  if (pObj->createdBy != NULL) {
    TAOS_CHECK_GOTO(tjsonAddStringToObject(req.postContent, "created_by", pObj->createdBy), NULL, _OVER);
  }

  if (pObj->labels != NULL) {
    TAOS_CHECK_GOTO(tjsonAddStringToObject(req.postContent, "labels", pObj->labels), NULL, _OVER);
  }

  *ppContStr = tjsonToUnformattedString(req.postContent);
  if (*ppContStr == NULL) {
    code = terrno;
    goto _OVER;
  }
  mDebug("start xnode task:%d, request bytes:%zu", pObj->id, strlen(*ppContStr));

_OVER:
  if (req.postContent != NULL) tjsonDelete(req.postContent);
  if (req.srcDsn != NULL) taosMemoryFreeClear(req.srcDsn);
  if (req.sinkDsn != NULL) taosMemoryFreeClear(req.sinkDsn);
  if (req.parser != NULL) taosMemoryFreeClear(req.parser);
  TAOS_RETURN(code);
}

static bool mndXnodeHasChanges(const SXnodeChanges *changes) {
  return changes->nodes || changes->allTasks || changes->count > 0;
}

static void mndXnodeMarkChanged(SXnodeChanges *changes, SSdbRaw *raw) {
  if (raw->type == SDB_XNODE) {
    changes->nodes = true;
    return;
  }
  if (changes->allTasks || (raw->type != SDB_XNODE_TASK && raw->type != SDB_XNODE_JOB)) return;
  int32_t offset = raw->type == SDB_XNODE_JOB ? sizeof(int32_t) : 0;
  int32_t id = 0;
  if (sdbGetRawInt32(raw, offset, &id) == 0 && id > 0) {
    for (int32_t index = 0; index < changes->count; ++index) {
      if (changes->tasks[index] == id) return;
    }
    if (changes->count < MND_XNODE_NOTICE_CAPACITY) {
      changes->tasks[changes->count++] = id;
      return;
    }
  }
  changes->allTasks = true;
  changes->count = 0;
}

void mndXnodeCommitted(SMnode *node, const SArray *actions) {
  SXnodeNotifier *notifier = &node->xnodeNotifier;
  if (!atomic_load_8(&notifier->running)) return;
  int32_t saved = terrno;
  taosWLockLatch(&notifier->lock);
  bool empty = !mndXnodeHasChanges(&notifier->pending);
  for (int32_t index = 0; index < taosArrayGetSize(actions); ++index) {
    const STransAction *action = taosArrayGet(actions, index);
    if (action->rawWritten && action->pRaw != NULL) {
      mndXnodeMarkChanged(&notifier->pending, action->pRaw);
    }
  }
  if (empty && mndXnodeHasChanges(&notifier->pending) && atomic_load_8(&notifier->running)) {
    int32_t code = tsem_post(&notifier->wake);
    if (code != 0) mError("failed to wake xnode notifier since %s", tstrerror(code));
  }
  taosWUnLockLatch(&notifier->lock);
  terrno = saved;
}

static int32_t mndSendXnodeChanges(const SXnodeChanges *changes) {
  char body[80 + 12 * MND_XNODE_NOTICE_CAPACITY];
  int32_t len = snprintf(body, sizeof(body), "{\"nodes\":%s,\"all_tasks\":%s,\"tasks\":[",
                         changes->nodes ? "true" : "false", changes->allTasks ? "true" : "false");
  for (int32_t index = 0; index < changes->count; ++index) {
    len += snprintf(body + len, sizeof(body) - len, "%s%d", index == 0 ? "" : ",", changes->tasks[index]);
  }
  (void)snprintf(body + len, sizeof(body) - len, "]}");
  SJson *reply = NULL;
  TAOS_CHECK_RETURN(mndXnodedRequest(XNODED_CONTROL_CHANGED, XNODED_PIPE_SOCKET_URL "/control/changed",
                                      (SXnodedRequestTarget){0}, defaultTimeout, body, NULL, &reply));
  bool accepted = false;
  int32_t parseCode = tjsonGetBoolValue(reply, "accepted", &accepted);
  tjsonDelete(reply);
  return parseCode == 0 && accepted ? 0 : TSDB_CODE_MND_XNODE_HTTP_CODE_ERROR;
}

static void *mndXnodeNotifyWorker(void *arg) {
  SMnode *node = arg;
  SXnodeNotifier *notifier = &node->xnodeNotifier;
  setThreadName("mnode-xn-notify");
  while (atomic_load_8(&notifier->running)) {
    int32_t code = tsem_timewait(&notifier->wake, 1000);
    if (code != 0 && code != TSDB_CODE_TIMEOUT_ERROR) {
      mError("xnode notifier wait failed since %s", tstrerror(code));
      taosMsleep(100);
    }
    taosWLockLatch(&notifier->lock);
    SXnodeChanges batch = notifier->pending;
    memset(&notifier->pending, 0, sizeof(notifier->pending));
    taosWUnLockLatch(&notifier->lock);
    if (!mndXnodeHasChanges(&batch)) continue;
    uint32_t attempts = 0;
    while (atomic_load_8(&notifier->running) && !mndGetStop(node)) {
      if (!mndIsLeader(node)) {
        if (terrno != TSDB_CODE_SYN_RESTORING) break;
        taosMsleep(250);
        continue;
      }
      code = mndSendXnodeChanges(&batch);
      if (code == 0) {
        if (attempts > 0) mInfo("xnode notification recovered after %u retries", attempts);
        break;
      }
      ++attempts;
      if ((attempts & (attempts - 1)) == 0) {
        mWarn("xnode notification pending, tasks:%d first:%d all:%d nodes:%d attempt:%u since %s",
              batch.count, batch.tasks[0], batch.allTasks, batch.nodes, attempts, tstrerror(code));
      }
      taosMsleep(attempts < 4 ? 250 : 1000);
    }
  }
  return NULL;
}

int32_t mndInitXnodeNotifier(SMnode *node) {
  SXnodeNotifier *notifier = &node->xnodeNotifier;
  taosInitRWLatch(&notifier->lock);
  TAOS_CHECK_RETURN(tsem_init(&notifier->wake, 0, 0));
  atomic_store_8(&notifier->running, 1);
  int32_t code = taosThreadCreate(&notifier->thread, NULL, mndXnodeNotifyWorker, node);
  if (code != 0) {
    atomic_store_8(&notifier->running, 0);
    TAOS_UNUSED(tsem_destroy(&notifier->wake));
  }
  return code;
}

void mndCleanupXnodeNotifier(SMnode *node) {
  SXnodeNotifier *notifier = &node->xnodeNotifier;
  taosWLockLatch(&notifier->lock);
  int8_t running = atomic_exchange_8(&notifier->running, 0);
  taosWUnLockLatch(&notifier->lock);
  if (!running) return;
  TAOS_UNUSED(tsem_post(&notifier->wake));
  int32_t code = taosThreadJoin(notifier->thread, NULL);
  if (code != 0) {
    mError("xnode notifier join failed, code:%d (%s)", code, tstrerror(code));
    return;
  }
  TAOS_UNUSED(tsem_destroy(&notifier->wake));
}

enum { XNODE_NONCE_SIZE = 32, XNODE_REPLICA_CHECK_SIZE = 96 + 11 * TSDB_MAX_REPLICA + XNODE_NONCE_SIZE };

static int32_t mndXnodeReaders(SMnode *node, SSyncCfg *cfg);

static bool mndXnodeNonceValid(const char *nonce) {
  for (int32_t idx = 0; idx < XNODE_NONCE_SIZE; ++idx) {
    if ((nonce[idx] < '0' || nonce[idx] > '9') && (nonce[idx] < 'a' || nonce[idx] > 'f')) return false;
  }
  return true;
}

// Compare a canonical message made from local facts, not a remote version
// string. A reply from the leader on behalf of a follower must not match.
static int32_t mndXnodeReplicaMessage(char *message, int64_t cluster, int32_t member, int64_t term, bool reply,
                                       const SSyncCfg *cfg, const char *nonce) {
  if (cluster == 0 || member <= 0 || term < 0) return TSDB_CODE_SYN_RESTORING;
  int32_t len = snprintf(message, XNODE_REPLICA_CHECK_SIZE, "xnode:%s:%d:%" PRId64 ":%d:%" PRId64,
                         reply ? "ready" : "check", TSDB_XNODE_EXEC_VER, cluster, member, term);
  if (len <= 0 || len >= XNODE_REPLICA_CHECK_SIZE) return TSDB_CODE_INVALID_MSG_LEN;
  if (cfg == NULL) return TSDB_CODE_SUCCESS;

  // Membership order is local to each sync node. Compare the entire
  // sorted voter set, not just its size, and bind replies to this round.
  int32_t previous = 0;
  for (int32_t voter = 0; voter < cfg->replicaNum; ++voter) {
    int32_t next = 0;
    for (int32_t idx = 0; idx < cfg->totalReplicaNum; ++idx) {
      const SNodeInfo *peer = &cfg->nodeInfo[idx];
      if (peer->nodeRole == TAOS_SYNC_ROLE_VOTER && peer->nodeId > previous &&
          (next == 0 || peer->nodeId < next)) next = peer->nodeId;
    }
    if (next == 0) return TSDB_CODE_MND_TRANS_CONFLICT;
    int32_t size = snprintf(message + len, XNODE_REPLICA_CHECK_SIZE - len, ":%d", next);
    if (size <= 0 || size >= XNODE_REPLICA_CHECK_SIZE - len) return TSDB_CODE_INVALID_MSG_LEN;
    len += size;
    previous = next;
  }
  if (len + 1 + XNODE_NONCE_SIZE >= XNODE_REPLICA_CHECK_SIZE) return TSDB_CODE_INVALID_MSG_LEN;
  message[len++] = ':';
  memcpy(message + len, nonce, XNODE_NONCE_SIZE);
  message[len + XNODE_NONCE_SIZE] = 0;
  return TSDB_CODE_SUCCESS;
}

static int32_t mndProcessXnodeReplicaCheck(SRpcMsg *pReq) {
  SMnode *node = pReq->info.node;
  int64_t term = mndGetTerm(node);
  char    message[XNODE_REPLICA_CHECK_SIZE] = {0};
  if (pReq->pCont == NULL || pReq->contLen <= 0 || pReq->contLen >= XNODE_REPLICA_CHECK_SIZE) {
    return TSDB_CODE_VERSION_NOT_COMPATIBLE;
  }
  TAOS_CHECK_RETURN(mndXnodeReplicaMessage(message, node->clusterId, node->selfDnodeId, term, false, NULL, NULL));
  const char *nonce = NULL;
  SSyncCfg    voters = {0};
  int32_t     base = (int32_t)strlen(message);
  if (pReq->contLen > base + XNODE_NONCE_SIZE && memcmp(pReq->pCont, message, base) == 0) {
    // A format check may target a learner. A round confirmation instead
    // requires a restored voting follower at the request term.
    nonce = (const char *)pReq->pCont + pReq->contLen - XNODE_NONCE_SIZE;
    if (!mndXnodeNonceValid(nonce)) return TSDB_CODE_MND_XNODE_INVALID_MSG;
    SSyncState state = syncGetState(node->syncMgmt.sync);
    if (!state.restored || !node->restored || state.state != TAOS_SYNC_STATE_FOLLOWER || state.term != term) {
      return TSDB_CODE_SYN_RESTORING;
    }
    TAOS_CHECK_RETURN(mndXnodeReaders(node, &voters));
    TAOS_CHECK_RETURN(mndXnodeReplicaMessage(message, node->clusterId, node->selfDnodeId, term, false, &voters, nonce));
  }
  if (pReq->contLen != (int32_t)strlen(message) || memcmp(pReq->pCont, message, pReq->contLen) != 0 ||
      term != mndGetTerm(node)) return TSDB_CODE_VERSION_NOT_COMPATIBLE;
  TAOS_CHECK_RETURN(mndXnodeReplicaMessage(message, node->clusterId, node->selfDnodeId, term, true,
                                          nonce == NULL ? NULL : &voters, nonce));
  int32_t len = (int32_t)strlen(message);
  void   *rsp = rpcMallocCont(len);
  if (rsp == NULL) return TSDB_CODE_OUT_OF_MEMORY;
  memcpy(rsp, message, len);
  pReq->info.rsp = rsp;
  pReq->info.rspLen = len;
  return TSDB_CODE_SUCCESS;
}

static int32_t mndXnodeCheckReader(SMnode *node, const SNodeInfo *peer, int64_t term, const SSyncCfg *cfg,
                                    const char *nonce, int32_t timeout) {
  if (node->msgCb.statusRpc == NULL) return TSDB_CODE_SYN_RESTORING;
  char request[XNODE_REPLICA_CHECK_SIZE] = {0};
  char expected[XNODE_REPLICA_CHECK_SIZE] = {0};
  TAOS_CHECK_RETURN(mndXnodeReplicaMessage(request, node->clusterId, peer->nodeId, term, false, cfg, nonce));
  TAOS_CHECK_RETURN(mndXnodeReplicaMessage(expected, node->clusterId, peer->nodeId, term, true, cfg, nonce));
  SEpSet endpoint = {.numOfEps = 1};
  endpoint.eps[0].port = peer->nodePort;
  tstrncpy(endpoint.eps[0].fqdn, peer->nodeFqdn, sizeof(endpoint.eps[0].fqdn));
  SRpcMsg req = {.msgType = TDMT_MND_XNODE_CHECK_REPLICA, .contLen = (int32_t)strlen(request)};
  SRpcMsg rsp = {0};
  req.pCont = rpcMallocCont(req.contLen);
  if (req.pCont == NULL) return TSDB_CODE_OUT_OF_MEMORY;
  memcpy(req.pCont, request, req.contLen);
  int32_t code = rpcSendRecvWithTimeout(node->msgCb.statusRpc, &endpoint, &req, &rsp, NULL, timeout);
  if (code == 0) code = rsp.code;
  if (code == 0 && (rsp.pCont == NULL || rsp.contLen != (int32_t)strlen(expected) ||
                    memcmp(rsp.pCont, expected, rsp.contLen) != 0)) {
    code = TSDB_CODE_VERSION_NOT_COMPATIBLE;
  }
  rpcFreeCont(rsp.pCont);
  return code;
}

static bool mndXnodeReplicaMatches(const SNodeInfo *peer, const SMnodeObj *member) {
  const SDnodeObj *dnode = member->pDnode;
  return dnode != NULL && peer->nodeId > 0 && peer->nodeId == member->id && peer->nodeId == dnode->id &&
         (peer->nodeRole == TAOS_SYNC_ROLE_VOTER || peer->nodeRole == TAOS_SYNC_ROLE_LEARNER) &&
         (int32_t)peer->nodeRole == member->role && peer->nodePort != 0 && peer->nodePort == dnode->port &&
         peer->nodeFqdn[0] != 0 && memchr(peer->nodeFqdn, 0, sizeof(peer->nodeFqdn)) != NULL &&
         strncmp(peer->nodeFqdn, dnode->fqdn, TSDB_FQDN_LEN) == 0;
}

// The mnode SDB insert/update callbacks reconfigure sync under this table's
// write lock. Do not use just the ready rows: a learner also receives logs.
static int32_t mndXnodeReadersLocked(SMnode *node, SSyncCfg *cfg) {
  TAOS_CHECK_RETURN(syncNodeGetConfig(node->syncMgmt.sync, cfg));
  int32_t total = cfg->totalReplicaNum;
  if (total <= 0 || total > (int32_t)tListLen(cfg->nodeInfo) || cfg->replicaNum <= 0 ||
      cfg->replicaNum > TSDB_MAX_REPLICA || cfg->myIndex < 0 || cfg->myIndex >= total ||
      cfg->nodeInfo[cfg->myIndex].nodeId != node->selfDnodeId ||
      cfg->nodeInfo[cfg->myIndex].nodeRole != TAOS_SYNC_ROLE_VOTER || node->clusterId == 0) {
    return TSDB_CODE_SYN_RESTORING;
  }
  int32_t    count = 0;
  int32_t    voters = 0;
  void      *iter = NULL;
  SMnodeObj *member = NULL;
  ESdbStatus status = 0;
  bool       valid = true;
  while ((iter = sdbFetchAll(node->pSdb, SDB_MNODE, iter, (void **)&member, &status, false)) != NULL) {
    int32_t matches = 0;
    for (int32_t i = 0; i < total; ++i) {
      if (mndXnodeReplicaMatches(&cfg->nodeInfo[i], member)) ++matches;
    }
    if (matches != 1 || status != SDB_STATUS_READY) valid = false;
    if (member->role == TAOS_SYNC_ROLE_VOTER) ++voters;
    ++count;
    sdbReleaseLock(node->pSdb, member, false);
  }
  return valid && count == total && voters == cfg->replicaNum ? TSDB_CODE_SUCCESS : TSDB_CODE_MND_TRANS_CONFLICT;
}

static int32_t mndXnodeReaders(SMnode *node, SSyncCfg *cfg) {
  SSdb *sdb = node->pSdb;
  if (sdb == NULL || sdb->hashObjs[SDB_MNODE] == NULL) return TSDB_CODE_SYN_RESTORING;
  sdbReadLock(sdb, SDB_MNODE);
  int32_t code = mndXnodeReadersLocked(node, cfg);
  sdbUnLock(sdb, SDB_MNODE);
  return code;
}

static int32_t mndXnodeRecheckReaders(SMnode *node, const SSyncCfg *checked) {
  SSyncCfg current = {0};
  TAOS_CHECK_RETURN(mndXnodeReaders(node, &current));
  if (current.totalReplicaNum != checked->totalReplicaNum || current.myIndex != checked->myIndex ||
      current.lastIndex != checked->lastIndex || current.changeVersion != checked->changeVersion) {
    return TSDB_CODE_MND_TRANS_CONFLICT;
  }
  for (int32_t i = 0; i < current.totalReplicaNum; ++i) {
    const SNodeInfo *now = &current.nodeInfo[i];
    const SNodeInfo *before = &checked->nodeInfo[i];
    if (now->nodeId != before->nodeId || now->nodeRole != before->nodeRole || now->nodePort != before->nodePort ||
        now->clusterId != before->clusterId || strcmp(now->nodeFqdn, before->nodeFqdn) != 0) {
      return TSDB_CODE_MND_TRANS_CONFLICT;
    }
  }
  return TSDB_CODE_SUCCESS;
}

typedef struct {
  int64_t expected;
  int64_t next;
  int64_t revision;
  int64_t term;
  char    launchId[XNODED_LAUNCH_ID_LEN + 1];
  SSyncCfg readers;
  enum {
    XNODE_KEEP, XNODE_REJECT, XNODE_QUEUE, XNODE_RETIRE, XNODE_STOP, XNODE_STOPPED, XNODE_DELETE, XNODE_FORGET
  } action;
} SXnodeTaskProposal;

static int32_t mndCheckXnodeFirstStart(SMnode *node, SRpcMsg *req, int32_t taskId, SXnodeTaskProposal *proposal) {
  if (atomic_load_8(&node->xnodeExecFormatSeen)) return TSDB_CODE_SUCCESS;
  SSyncCfg *cfg = &proposal->readers;
  TAOS_CHECK_RETURN(mndXnodeReaders(node, cfg));
  for (int32_t index = 0; index < cfg->totalReplicaNum; ++index) {
    if (index == cfg->myIndex) continue;
    const SNodeInfo *peer = &cfg->nodeInfo[index];
    int32_t code = mndXnodeCheckReader(node, peer, proposal->term, NULL, NULL, defaultTimeout);
    if (code != 0) {
      mError("xnode task:%d, cannot confirm metadata format:%d on mnode:%d in term:%" PRId64 ", code:%d (%s)",
             taskId, TSDB_XNODE_EXEC_VER, peer->nodeId, proposal->term, code, tstrerror(code));
      char reason[128] = {0};
      snprintf(reason, sizeof(reason), "mnode %d has not confirmed XNode metadata format %d; check the upgrade",
               peer->nodeId, TSDB_XNODE_EXEC_VER);
      return mndXnodeSetErrorResponse(req, TSDB_CODE_VERSION_NOT_COMPATIBLE, reason);
    }
  }
  return TSDB_CODE_SUCCESS;
}

#ifdef WINDOWS
static int32_t mndXnodeHmacSha256Windows(const unsigned char *key, size_t keyLen, const unsigned char *message,
                                         size_t messageLen, unsigned char *output);
#endif

static int32_t mndXnodeControlProof(const char *launchId, const char *message, int32_t len, char proof[65]) {
  unsigned char digest[32] = {0};
#ifdef WINDOWS
  TAOS_CHECK_RETURN(mndXnodeHmacSha256Windows((const unsigned char *)launchId, XNODED_LAUNCH_ID_LEN,
                                             (const unsigned char *)message, len, digest));
#else
  unsigned int size = 0;
  if (HMAC(EVP_sha256(), launchId, XNODED_LAUNCH_ID_LEN, (const unsigned char *)message, len, digest,
           &size) == NULL || size != sizeof(digest)) return TSDB_CODE_FAILED;
#endif
  return taosByteArrayToHexStr((char *)digest, sizeof(digest), proof);
}

static bool mndXnodeProofMatches(const char *received, const char *proof) {
  if (received == NULL || strlen(received) != 64) return false;
  uint8_t diff = 0;
  for (int32_t idx = 0; idx < 64; ++idx) diff |= received[idx] ^ proof[idx];
  return diff == 0;
}

static int32_t mndProposeXnodeTask(SMnode *pMnode, SXnodeTaskObj *task, const char *operation,
                                  SXnodeTaskProposal *proposal) {
  char view[192] = {0};
  taosRLockLatch(&task->lock);
  proposal->expected = task->executionVersion;
  proposal->revision = mndXnodeViewRevision(task);
  const char *status = task->status != NULL && task->status[0] != 0 ? task->status : "-";
  int32_t len = snprintf(view, sizeof(view),
                         "{\"revision\":%" PRId64 ",\"status\":\"%s\",\"running\":%s,\"plan\":%d,\"jobs\":%d,\"owner\":%d}",
                         proposal->revision, status, task->desiredState == XNODE_TASK_DESIRED_STATE_RUNNING ? "true" : "false",
                         task->planSize, task->jobCount, task->xnodeId);
  taosRUnLockLatch(&task->lock);
  if (len <= 0 || len >= (int32_t)sizeof(view) || proposal->expected < 0 || proposal->revision == INT64_MAX) {
    return TSDB_CODE_OUT_OF_RANGE;
  }
  proposal->term = mndGetTerm(pMnode);
  if (proposal->term < 0 || !xnodeMgmtCaptureSession(pMnode->clusterId, proposal->term, proposal->launchId)) {
    return TSDB_CODE_MND_XNODE_URL_CANT_ACCESS;
  }

  char input[288] = {0};
  char message[384] = {0};
  char proof[65] = {0};
  char body[416] = {0};
  len = snprintf(input, sizeof(input), "%" PRId64 ":%s:%d:%" PRId64 ":%s", proposal->term, operation, task->id,
                 proposal->expected, view);
  if (len <= 0 || len >= (int32_t)sizeof(input)) return TSDB_CODE_INVALID_PARA;
  len = snprintf(message, sizeof(message), "xnode:task:request:%s", input);
  if (len <= 0 || len >= (int32_t)sizeof(message)) return TSDB_CODE_INVALID_PARA;
  TAOS_CHECK_RETURN(mndXnodeControlProof(proposal->launchId, message, len, proof));
  len = snprintf(body, sizeof(body),
                 "{\"task_id\":%d,\"operation\":\"%s\",\"expected\":%" PRId64 ",\"view\":%s,\"proof\":\"%s\"}",
                 task->id, operation, proposal->expected, view, proof);
  if (len <= 0 || len >= (int32_t)sizeof(body)) return TSDB_CODE_INVALID_PARA;
  SJson *response = NULL;
  TAOS_CHECK_RETURN(mndXnodedRequest(XNODED_TASK_PROPOSE, XNODED_PIPE_SOCKET_URL "/task/propose",
                                      (SXnodedRequestTarget){.taskId = task->id}, defaultTimeout, body, NULL, &response));

  const char *received = tjsonGetStringPointer(response, "proof");
  const char *next = tjsonGetStringPointer(response, "next");
  const char *action = tjsonGetStringPointer(response, "action");
  int32_t code = TSDB_CODE_MND_XNODE_INVALID_MSG;
  if (next == NULL || action == NULL) goto _OVER;
  bool start = strcmp(operation, "start") == 0;
  bool drop = strcmp(operation, "drop") == 0;
  if (start && strcmp(action, "reject") == 0) proposal->action = XNODE_REJECT;
  else if (!start && strcmp(action, "keep") == 0) proposal->action = XNODE_KEEP;
  else if (start && strcmp(action, "retire") == 0) proposal->action = XNODE_RETIRE;
  else if (start && strcmp(action, "queue") == 0) proposal->action = XNODE_QUEUE;
  else if (drop && strcmp(action, "delete") == 0) proposal->action = XNODE_DELETE;
  else if (drop && strcmp(action, "forget") == 0) proposal->action = XNODE_FORGET;
  else if (!start && !drop && strcmp(action, "stop") == 0) proposal->action = XNODE_STOP;
  else if (!start && !drop && strcmp(action, "stopped") == 0) proposal->action = XNODE_STOPPED;
  else goto _OVER;

  proposal->next = proposal->expected;
  if (proposal->action != XNODE_KEEP && proposal->action != XNODE_REJECT && (start || proposal->expected > 0)) {
    if (proposal->next == INT64_MAX) goto _OVER;
    ++proposal->next;
  }
  char successor[24] = {0};
  snprintf(successor, sizeof(successor), "%" PRId64, proposal->next);
  len = snprintf(message, sizeof(message), "xnode:task:response:%s:%s:%s", input, action, successor);
  if (len > 0 && len < (int32_t)sizeof(message) && strcmp(next, successor) == 0 &&
      mndXnodeControlProof(proposal->launchId, message, len, proof) == 0 && mndXnodeProofMatches(received, proof)) {
    code = TSDB_CODE_SUCCESS;
  }
_OVER:
  tjsonDelete(response);
  return code;
}

static int32_t mndCheckXnodeTaskProposal(SMnode *pMnode, const SXnodeTaskObj *task,
                                         const SXnodeTaskProposal *proposal) {
  taosRLockLatch((SRWLatch *)&task->lock);
  bool current = task->executionVersion == proposal->expected && mndXnodeViewRevision(task) == proposal->revision;
  taosRUnLockLatch((SRWLatch *)&task->lock);
  if (!current || proposal->term != mndGetTerm(pMnode) ||
      !xnodeMgmtMatchesSession(pMnode->clusterId, proposal->term, proposal->launchId)) {
    return TSDB_CODE_MND_TRANS_CONFLICT;
  }
  return TSDB_CODE_SUCCESS;
}

typedef enum {
  XNODE_TASK_STATE_PREPARE,
  XNODE_TASK_STATE_CHECK,
  XNODE_TASK_STATE_COMMIT,
} EXnodeTaskStatePhase;

typedef struct {
  SRpcMsg              *req;
  SXnodeTaskObj        *task;
  SMUpdateXnodeTaskReq  update;
  SXnodeTaskProposal    proposal;
  EXnodeTaskStatePhase  phase;
  SXnodeCheckRoute      route;
  char                 *startBody;
  char                 *checkBody;
  char                 *rdbSink;
  int64_t               version;
  int64_t               ownerId;
  int32_t               acctId;
} SXnodeTaskStateWrite;

static bool mndXnodeStarting(const SXnodeTaskStateWrite *write) {
  return write->req->msgType == TDMT_MND_START_XNODE_TASK ||
         (write->req->msgType == TDMT_MND_EDIT_XNODE_TASK && write->update.source.cstr.ptr != NULL);
}

static int32_t mndUpdateXnodeTask(SMnode *pMnode, SRpcMsg *pReq, const SXnodeTaskObj *pOld,
                                 SMUpdateXnodeTaskReq *pUpdate, int64_t version, SXnodeTaskStateWrite *pState,
                                 const SXnodeCheckRoute *checked);

// SDB_TRANS remains present through commit/undo. The durable commit logs
// identify the parent even before the first Job row is visible on recovery.
static bool mndVisitXnodePending(SMnode *pMnode, void *obj, void *key, void *result, void *checkReaders) {
  const STrans *trans = obj;
  int32_t       wanted = *(const int32_t *)key;
  int32_t      *conflict = result;
  int32_t       count = taosArrayGetSize(trans->commitActions);
  for (int32_t index = 0; index < count; ++index) {
    const STransAction *action = taosArrayGet(trans->commitActions, index);
    if (action->actionType != TRANS_ACTION_RAW) continue;
    SSdbRaw *raw = action->pRaw;
    // A membership change may have reached PREPARE before either the
    // member table or the active sync configuration shows its new reader.
    if (raw != NULL && raw->type == SDB_MNODE && *(const bool *)checkReaders) {
      *conflict = trans->id;
      return false;
    }
    if (raw == NULL || (raw->type != SDB_XNODE_TASK && raw->type != SDB_XNODE_JOB)) continue;

    // Keep this scan allocation-free: only the IDs needed for fencing are
    // decoded. A malformed Task/Job action is unsafe to ignore because it
    // could otherwise hide an owner conflict or a reserved Job ID.
    int32_t id = 0;
    int32_t parent = 0;
    int32_t parentOffset = raw->type == SDB_XNODE_TASK ? 0 : (int32_t)sizeof(int32_t);
    int32_t minimumLength = raw->type == SDB_XNODE_TASK ? (int32_t)sizeof(int32_t) : 2 * (int32_t)sizeof(int32_t);
    if ((raw->sver != TSDB_XNODE_VER_NUMBER && raw->sver != TSDB_XNODE_EXEC_VER) ||
        raw->dataLen < minimumLength || sdbGetRawInt32(raw, 0, &id) != 0 || id <= 0 ||
        sdbGetRawInt32(raw, parentOffset, &parent) != 0 || parent <= 0) {
      *conflict = trans->id;
      return false;
    }

    // A different Task may already have reserved a global ID on the
    // previous leader without inserting its Job yet. This traversal is also
    // used by the controller read fence (wanted == 0), so observe every
    // valid pending Job before deciding whether its owner conflicts.
    if (raw->type == SDB_XNODE_JOB) mndObserveXnodeJobId(pMnode, id);
    if (wanted > 0 && parent == wanted) {
      *conflict = trans->id;
      return false;
    }
  }
  return true;
}

static int32_t mndCheckXnodePending(SMnode *pMnode, int32_t taskId, bool checkReaders) {
  if (pMnode->pSdb == NULL || pMnode->pSdb->hashObjs[SDB_TRANS] == NULL) return TSDB_CODE_SYN_RESTORING;
  int32_t conflict = -1;
  sdbTraverse(pMnode->pSdb, SDB_TRANS, mndVisitXnodePending, &taskId, &conflict, &checkReaders);
  if (conflict == -1) return TSDB_CODE_SUCCESS;
  mInfo("xnode task:%d, retry after pending trans:%d", taskId, conflict);
  return TSDB_CODE_MND_TRANS_CONFLICT;
}

// A retained reference keeps the object allocated, not its row in SDB.
// An UPDATE on an absent key would insert it again. Recheck after queueing
// and after the pending barrier, while the caller still pins the old object.
static int32_t mndCheckXnodeTaskWrite(SMnode *pMnode, const SXnodeTaskObj *expected, bool checkReaders) {
  TAOS_CHECK_RETURN(mndCheckXnodePending(pMnode, expected->id, checkReaders));
  SXnodeTaskObj *current = mndAcquireXnodeTask(pMnode, expected->id);
  if (current == NULL) return terrno;
  bool same = current == expected;
  mndReleaseXnodeTask(pMnode, current);
  return same ? TSDB_CODE_SUCCESS : TSDB_CODE_MND_TRANS_CONFLICT;
}

static int32_t mndCheckXnodeEditName(SMnode *node, const char *name, int32_t len) {
  if (len <= 0 || len > TSDB_XNODE_TASK_NAME_LEN || len != (int32_t)strlen(name)) {
    return TSDB_CODE_MND_XNODE_INVALID_MSG;
  }
  SXnodeTaskObj *other = mndAcquireXnodeTaskByName(node, name);
  if (other == NULL) return TSDB_CODE_SUCCESS;
  mndReleaseXnodeTask(node, other);
  return TSDB_CODE_MND_XNODE_NAME_DUPLICATE;
}

static int32_t mndCheckXnodeEdit(SMnode *node, const SXnodeTaskStateWrite *write) {
  const SXnodeTaskObj       *task = write->task;
  const SMUpdateXnodeTaskReq *update = &write->update;
  bool start = mndXnodeStarting(write);
  char expected[80] = {0};
  int32_t len = snprintf(expected, sizeof(expected), "edit:%s:%" PRId64 ":%" PRId64,
                         start ? "start" : "stop", task->createTime, task->updateTime);
  if (len <= 0 || len >= (int32_t)sizeof(expected) || update->control.len < len ||
      memcmp(update->control.ptr, expected, len) != 0 || mndXnodeTaskDeleting(task)) {
    return TSDB_CODE_MND_TRANS_CONFLICT;
  }
  if (update->control.len > len) {
    if (start || update->control.ptr[len] != ':') return TSDB_CODE_MND_TRANS_CONFLICT;
    return mndCheckXnodeEditName(node, update->control.ptr + len + 1, update->control.len - len - 1);
  }
  if (!start) return TSDB_CODE_SUCCESS;
  bool ready = task->executionVersion == 0 ? task->desiredState == XNODE_TASK_DESIRED_STATE_STOPPED &&
                    (task->status == NULL || task->status[0] == 0 || strcmp(task->status, "created") == 0 ||
                     strcmp(task->status, "stopped") == 0 || strcmp(task->status, "completed") == 0 ||
                     strcmp(task->status, "failed") == 0)
                                          : mndXnodeHistoricalOwner(task, NULL);
  if (!ready || write->proposal.action != XNODE_QUEUE) return TSDB_CODE_MND_TRANS_CONFLICT;
  if (update->updateName.ptr == NULL) return TSDB_CODE_SUCCESS;
  return mndCheckXnodeEditName(node, update->updateName.ptr, update->updateName.len);
}

static int32_t mndWriteXnodeTaskState(SMnode *pMnode, void *arg) {
  SXnodeTaskStateWrite *write = arg;
  SXnodeTaskObj        *task = write->task;
  TAOS_CHECK_RETURN(mndCheckXnodeTaskWrite(pMnode, task, write->proposal.readers.totalReplicaNum > 0));
  TAOS_CHECK_RETURN(mndCheckXnodeTaskProposal(pMnode, task, &write->proposal));
  bool                  start = mndXnodeStarting(write);
  bool                  edit = write->req->msgType == TDMT_MND_EDIT_XNODE_TASK;
  SXnodeTaskObj         base = *task;
  if (edit) TAOS_CHECK_RETURN(mndCheckXnodeEdit(pMnode, write));
  if (write->proposal.action == XNODE_KEEP) return TSDB_CODE_SUCCESS;
  if (write->proposal.action == XNODE_REJECT) {
    return mndXnodeSetErrorResponse(write->req, TSDB_CODE_MND_XNODE_INVALID_MSG, "Cannot start a deleting xnode task");
  }
  if (edit) {
    if (write->phase == XNODE_TASK_STATE_PREPARE && mndXnodeIsRdbTask(task)) {
      write->version = mndXnodeRdbTargetVersion(pMnode);
    }
  } else if (write->phase == XNODE_TASK_STATE_COMMIT) {
    if (write->version != sdbGetTableVer(pMnode->pSdb, SDB_XNODE_TASK)) return TSDB_CODE_MND_TRANS_CONFLICT;
    base.ownerId = write->ownerId;
    base.acctId = write->acctId;
  } else if (start) {
    SXnodeTaskObj forStart = base;
    if (mndXnodeIsLegacyDatabaseSink(task)) {
      write->version = sdbGetTableVer(pMnode->pSdb, SDB_XNODE_TASK);
      int32_t code = mndXnodeBuildLegacyTaskSink(pMnode, write->req, task, &write->update.sink, &base);
      if (code != 0) return code;
      write->ownerId = base.ownerId;
      write->acctId = base.acctId;
      forStart = base;
      forStart.sinkType = write->update.sink.type;
      forStart.sinkDsn = (char *)write->update.sink.cstr.ptr;
      forStart.sinkDsnLen = write->update.sink.cstr.len + 1;
    }
    int32_t code = mndXnodeBuildHttpTaskBody(&forStart, &write->startBody);
    if (code != 0) return code;
  }
  const char *state =
      mndXnodeDesiredStateName(start ? XNODE_TASK_DESIRED_STATE_RUNNING : XNODE_TASK_DESIRED_STATE_STOPPED);
  write->update.tid = task->id;
  write->update.desiredState = xCreateCowStr((int32_t)strlen(state), state, false);
  if (start || write->proposal.expected > 0) {
    const char *status = write->proposal.action == XNODE_QUEUE ? "queued" :
                         write->proposal.action == XNODE_STOPPED ? "stopped" : "stopping";
    write->update.status = xCreateCowStr(strlen(status), status, false);
    write->update.reason = xCreateCowStr(0, "", false);
  }
  return mndUpdateXnodeTask(pMnode, write->req, &base, &write->update, edit ? write->version : 0, write,
                            write->phase == XNODE_TASK_STATE_COMMIT ? &write->route : NULL);
}

static int32_t mndSubmitXnodeTaskState(SMnode *node, SXnodeTaskStateWrite *write) {
  SRpcMsg *req = write->req;
  bool start = mndXnodeStarting(write);
  TAOS_CHECK_RETURN(mndProposeXnodeTask(node, write->task, start ? "start" : "stop", &write->proposal));
  if (start) TAOS_CHECK_RETURN(mndCheckXnodeFirstStart(node, req, write->task->id, &write->proposal));
  TAOS_CHECK_RETURN(mndRunXnodeWrite(node, mndWriteXnodeTaskState, write));
  if (write->phase != XNODE_TASK_STATE_CHECK) return TSDB_CODE_SUCCESS;
  TAOS_CHECK_RETURN(mndXnodeSendTaskCheck(req, write->checkBody));
  if (write->rdbSink != NULL) {
    TAOS_CHECK_RETURN(mndXnodeCheckRdbTarget(node, write->rdbSink, write->task->id, req->xnodeTaskCheckDeadline));
    req->xnodeTaskCheckVersion = write->version;
  }
  write->phase = XNODE_TASK_STATE_COMMIT;
  return mndRunXnodeWrite(node, mndWriteXnodeTaskState, write);
}

static int32_t mndProcessStartXnodeTaskReq(SRpcMsg *pReq) {
  SMnode             *pMnode = pReq->info.node;
  int32_t             code = 0;
  SXnodeTaskObj      *pObj = NULL;
  SMStartXnodeTaskReq startReq = {0};
  SXnodeTaskStateWrite write = {.req = pReq};

  code = mndValidateXnodePermissions(pMnode, pReq, MND_OPER_START_XNODE_TASK);
  if (code != TSDB_CODE_SUCCESS) {
    mError("failed check permission for start xnode task, code:%s", tstrerror(code));
    goto _OVER;
  }
  TAOS_CHECK_GOTO(tDeserializeSMStartXnodeTaskReq(pReq->pCont, pReq->contLen, &startReq), NULL, _OVER);
  mDebug("xnode start xnode task with tid:%d", startReq.tid);

  if (startReq.tid <= 0 && (startReq.name.len <= 0 || startReq.name.ptr == NULL)) {
    code = TSDB_CODE_MND_XNODE_INVALID_MSG;
    goto _OVER;
  }

  if (startReq.tid > 0) {
    pObj = mndAcquireXnodeTask(pMnode, startReq.tid);
  } else {
    pObj = mndAcquireXnodeTaskByName(pMnode, startReq.name.ptr);
  }
  if (pObj == NULL) {
    code = terrno;
    goto _OVER;
  }
  code = mndXnodeCheckTaskObjPrivilege(pMnode, pReq->info.conn.user, pObj, PRIV_CM_ALTER);
  if (code != TSDB_CODE_SUCCESS) {
    mError("user:%s has no privilege on xnode task:%d", pReq->info.conn.user, pObj->id);
    goto _OVER;
  }
  write.task = pObj;
  code = mndSubmitXnodeTaskState(pMnode, &write);

_OVER:
  if (code != 0 && code != TSDB_CODE_ACTION_IN_PROGRESS) {
    mError("xnode task:%d, failed to start since %s", startReq.tid, tstrerror(code));
  }
  taosMemoryFreeClear(write.startBody);
  taosMemoryFreeClear(write.checkBody);
  tFreeSMUpdateXnodeTaskReq(&write.update);
  tFreeSMStartXnodeTaskReq(&startReq);
  if (pObj != NULL) {
    mndReleaseXnodeTask(pMnode, pObj);
  }
  TAOS_RETURN(code);
}

static int32_t mndProcessStopXnodeTaskReq(SRpcMsg *pReq) {
  SMnode            *pMnode = pReq->info.node;
  int32_t            code = -1;
  SXnodeTaskObj     *pObj = NULL;
  SMStopXnodeTaskReq stopReq = {0};
  SXnodeTaskStateWrite write = {.req = pReq};

  code = mndValidateXnodePermissions(pMnode, pReq, MND_OPER_STOP_XNODE_TASK);
  if (code != TSDB_CODE_SUCCESS) {
    mError("failed check permission for stop xnode task, code:%s", tstrerror(code));
    goto _OVER;
  }
  TAOS_CHECK_GOTO(tDeserializeSMStopXnodeTaskReq(pReq->pCont, pReq->contLen, &stopReq), NULL, _OVER);
  mDebug("Stop xnode task with tid:%d", stopReq.tid);

  if (stopReq.tid <= 0 && (stopReq.name.len <= 0 || stopReq.name.ptr == NULL)) {
    code = TSDB_CODE_MND_XNODE_INVALID_MSG;
    goto _OVER;
  }

  if (stopReq.tid > 0) {
    pObj = mndAcquireXnodeTask(pMnode, stopReq.tid);
  } else {
    pObj = mndAcquireXnodeTaskByName(pMnode, stopReq.name.ptr);
  }
  if (pObj == NULL) {
    code = terrno;
    goto _OVER;
  }
  code = mndXnodeCheckTaskObjPrivilege(pMnode, pReq->info.conn.user, pObj, PRIV_CM_ALTER);
  if (code != TSDB_CODE_SUCCESS) {
    mError("user:%s has no privilege on xnode task:%d", pReq->info.conn.user, pObj->id);
    goto _OVER;
  }
  write.task = pObj;
  code = mndSubmitXnodeTaskState(pMnode, &write);

_OVER:
  if (code != 0 && code != TSDB_CODE_ACTION_IN_PROGRESS) {
    mError("xnode task:%d, failed to stop since %s", stopReq.tid, tstrerror(code));
  }
  mndReleaseXnodeTask(pMnode, pObj);
  tFreeSMUpdateXnodeTaskReq(&write.update);
  tFreeSMStopXnodeTaskReq(&stopReq);
  TAOS_RETURN(code);
}

int32_t mndXnodeValidateTaskUpdate(const SXnodeTaskObj *pOld, const SMUpdateXnodeTaskReq *pUpdate,
                                   bool controllerRequest) {
  if (pOld == NULL || pUpdate == NULL) return TSDB_CODE_INVALID_PARA;
  bool configUpdate = pUpdate->source.cstr.ptr != NULL || pUpdate->sink.cstr.ptr != NULL ||
                      pUpdate->parser.ptr != NULL || pUpdate->via > 0 || pUpdate->xnodeId > 0 ||
                      pUpdate->updateName.ptr != NULL || pUpdate->desiredState.ptr != NULL ||
                      pUpdate->labels.ptr != NULL;
  if (pUpdate->status.ptr != NULL && strcmp(pUpdate->status.ptr, "cleanup_done") == 0) {
    if (pOld->status == NULL ||
        strcmp(pOld->status, "deleting") != 0 || !controllerRequest || configUpdate) {
      return TSDB_CODE_MND_XNODE_INVALID_MSG;
    }
    return TSDB_CODE_SUCCESS;
  }
  if (mndXnodeTaskDeleting(pOld)) {
    if ((pUpdate->status.ptr != NULL && strcmp(pUpdate->status.ptr, "delete_failed") != 0) ||
        (pUpdate->desiredState.ptr != NULL && strcasecmp(pUpdate->desiredState.ptr, "stopped") != 0) ||
        (strcmp(pOld->status, "deleting") == 0 && mndXnodeIsRdbTask(pOld) &&
         (pUpdate->source.cstr.ptr != NULL || pUpdate->sink.cstr.ptr != NULL))) {
      return TSDB_CODE_MND_XNODE_INVALID_MSG;
    }
  }
  if (pUpdate->status.ptr != NULL &&
      (strcmp(pUpdate->status.ptr, "deleting") == 0 || strcmp(pUpdate->status.ptr, "delete_failed") == 0)) {
    if (strcmp(pUpdate->status.ptr, "deleting") == 0 || pOld->status == NULL ||
        (strcmp(pOld->status, "deleting") != 0 && strcmp(pOld->status, "delete_failed") != 0) ||
        (pOld->type != XNODE_TASK_TYPE_REPLICA && !mndXnodeIsRdbTask(pOld)) || !controllerRequest || configUpdate) {
      return TSDB_CODE_MND_XNODE_INVALID_MSG;
    }
  }
  if (pOld->type == XNODE_TASK_TYPE_REPLICA && (pUpdate->parser.ptr != NULL || pUpdate->via > 0 ||
      (pUpdate->source.cstr.ptr != NULL && pUpdate->source.type != XNODE_TASK_SOURCE_DSN) ||
      (pUpdate->sink.cstr.ptr != NULL && pUpdate->sink.type != XNODE_TASK_SINK_DSN))) {
    return TSDB_CODE_MND_XNODE_REPLICA_TASK_OPTION;
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t mndSetDropXnodeJobCommitLogs(STrans *pTrans, SXnodeJobObj *pObj);

// Only an active, append-only prefix proves that no member could have
// started. Once retirement or deletion begins, a short list proves nothing.
static int32_t mndDiscardXnodePrefix(SMnode *node, STrans *trans, const SXnodeTaskObj *task, SXnodeTaskObj *next) {
  if (task->executionVersion <= 0 || task->desiredState != XNODE_TASK_DESIRED_STATE_RUNNING ||
      task->planSize <= 0 || mndXnodeTaskDeleting(task)) return TSDB_CODE_SUCCESS;

  if (task->xnodeId != 0) return TSDB_CODE_MND_TRANS_CONFLICT;
  int32_t remaining = task->jobCount;
  if (remaining == task->planSize) return TSDB_CODE_SUCCESS;
  if (remaining <= 0 || remaining > task->planSize) return TSDB_CODE_MND_TRANS_CONFLICT;

  void         *iter = NULL;
  SXnodeJobObj *job = NULL;
  int32_t      code = TSDB_CODE_SUCCESS;
  while ((iter = sdbFetch(node->pSdb, SDB_XNODE_JOB, iter, (void **)&job)) != NULL) {
    if (job->taskId == task->id) {
      if (job->executionVersion != task->executionVersion || remaining <= 0) {
        code = TSDB_CODE_MND_TRANS_CONFLICT;
      } else {
        --remaining;
        SXnodeJobObj drop = {.id = job->id, .taskId = job->taskId, .executionVersion = job->executionVersion,
                             .desiredState = XNODE_TASK_DESIRED_STATE_STOPPED};
        code = mndSetDropXnodeJobCommitLogs(trans, &drop);
      }
    }
    sdbRelease(node->pSdb, job);
    if (code != 0) {
      sdbCancelFetch(node->pSdb, iter);
      return code;
    }
  }
  if (remaining != 0) return TSDB_CODE_MND_TRANS_CONFLICT;
  next->planSize = XNODE_PLAN_UNSET;
  return TSDB_CODE_SUCCESS;
}

static int32_t mndUpdateXnodeTask(SMnode *pMnode, SRpcMsg *pReq, const SXnodeTaskObj *pOld,
                                 SMUpdateXnodeTaskReq *pUpdate, int64_t version, SXnodeTaskStateWrite *pState,
                                 const SXnodeCheckRoute *checked) {
  mDebug("xnode task:%d, start to update", pUpdate->tid);
  int32_t      code = -1;
  STrans       *pTrans = NULL;
  SXnodeTaskObj taskObj = *pOld;
  struct {
    bool status;
    bool name;
    bool source;
    bool sink;
    bool parser;
    bool reason;
    bool labels;
  } isChange = {0};
  char   *mergedSource = NULL;
  char   *mergedSink = NULL;
  int32_t mergedSourceLen = 0;
  int32_t mergedSinkLen = 0;

  code = mndXnodeValidateTaskUpdate(pOld, pUpdate, pState == NULL && pUpdate->control.ptr != NULL);
  if (code != TSDB_CODE_SUCCESS) return code;
  if (pUpdate->status.ptr != NULL && strcmp(pUpdate->status.ptr, "cleanup_done") == 0) {
    return mndDropXnodeTask(pMnode, pReq, (SXnodeTaskObj *)pOld);
  }
  if (mndXnodeTaskDeleting(pOld)) taskObj.desiredState = XNODE_TASK_DESIRED_STATE_STOPPED;

  // Six-star KEEP/REPLACE merge against the committed object, before the final
  // object is assembled and the commit log is encoded.
  code = mndXnodeMergeUpdateTaskSixStar(pOld, pUpdate, &mergedSource, &mergedSourceLen, &mergedSink, &mergedSinkLen);
  if (code != TSDB_CODE_SUCCESS) goto _OVER;

  if (pUpdate->via > 0) {
    taskObj.via = pUpdate->via;
  }
  if (pUpdate->xnodeId > 0) {
    if (taskObj.xnodeId != pUpdate->xnodeId) memset(taskObj.xnodeInstanceId, 0, TSDB_XNODE_INSTANCE_BYTES);
    taskObj.xnodeId = pUpdate->xnodeId;
  }
  if (checked != NULL) {
    SXnodeCheckRoute current = {0};
    TAOS_CHECK_GOTO(mndXnodeResolveCheckRoute(pMnode, pOld, taskObj.xnodeId, &current), NULL, _OVER);
    if (current.id != checked->id || current.draining != checked->draining) {
      if (pState != NULL) {
        code = TSDB_CODE_MND_TRANS_CONFLICT;
        goto _OVER;
      }
      pReq->xnodeTaskCheckVersion = 0;
    }
  }
  if (pUpdate->status.ptr != NULL) {
    taskObj.statusLen = pUpdate->status.len + 1;
    taskObj.status = taosMemoryCalloc(1, taskObj.statusLen);
    if (taskObj.status == NULL) {
      code = terrno;
      goto _OVER;
    }
    (void)memcpy(taskObj.status, pUpdate->status.ptr, pUpdate->status.len);
    isChange.status = true;
  }
  if (pUpdate->desiredState.ptr != NULL) {
    code = mndXnodeParseDesiredState(&pUpdate->desiredState, &taskObj.desiredState);
    if (code != TSDB_CODE_SUCCESS) goto _OVER;
  }
  if (pUpdate->updateName.ptr != NULL) {
    taskObj.nameLen = pUpdate->updateName.len + 1;
    taskObj.name = taosMemoryCalloc(1, taskObj.nameLen);
    if (taskObj.name == NULL) {
      code = terrno;
      goto _OVER;
    }
    (void)memcpy(taskObj.name, pUpdate->updateName.ptr, pUpdate->updateName.len);
    isChange.name = true;
  }
  if (pUpdate->source.cstr.ptr != NULL) {
    taskObj.sourceType = pUpdate->source.type;
    if (mergedSource != NULL) {
      taskObj.sourceDsnLen = mergedSourceLen + 1;
      taskObj.sourceDsn = mergedSource;
      mergedSource = NULL;
    } else {
      taskObj.sourceDsnLen = pUpdate->source.cstr.len + 1;
      taskObj.sourceDsn = taosMemoryCalloc(1, taskObj.sourceDsnLen);
      if (taskObj.sourceDsn == NULL) {
        code = terrno;
        goto _OVER;
      }
      (void)memcpy(taskObj.sourceDsn, pUpdate->source.cstr.ptr, pUpdate->source.cstr.len);
    }
    isChange.source = true;
  }
  if (pUpdate->sink.cstr.ptr != NULL) {
    taskObj.sinkType = pUpdate->sink.type;
    if (mergedSink != NULL) {
      taskObj.sinkDsnLen = mergedSinkLen + 1;
      taskObj.sinkDsn = mergedSink;
      mergedSink = NULL;
    } else {
      taskObj.sinkDsnLen = pUpdate->sink.cstr.len + 1;
      taskObj.sinkDsn = taosMemoryCalloc(1, taskObj.sinkDsnLen);
      if (taskObj.sinkDsn == NULL) {
        code = terrno;
        goto _OVER;
      }
      (void)memcpy(taskObj.sinkDsn, pUpdate->sink.cstr.ptr, pUpdate->sink.cstr.len);
    }
    isChange.sink = true;
  }
  if (pUpdate->parser.ptr != NULL) {
    if (pUpdate->parser.len > TSDB_XNODE_TASK_PARSER_MAX_LEN) {
      code = TSDB_CODE_MND_XNODE_TASK_PARSER_TOO_LONG;
      goto _OVER;
    }
    taskObj.parserLen = pUpdate->parser.len + 1;
    taskObj.parser = taosMemoryCalloc(1, taskObj.parserLen);
    if (taskObj.parser == NULL) {
      code = terrno;
      goto _OVER;
    }
    (void)memcpy(taskObj.parser, pUpdate->parser.ptr, pUpdate->parser.len);
    isChange.parser = true;
  }
  if (pUpdate->reason.ptr != NULL) {
    taskObj.reasonLen = pUpdate->reason.len + 1;
    taskObj.reason = taosMemoryCalloc(1, taskObj.reasonLen);
    if (taskObj.reason == NULL) {
      code = terrno;
      goto _OVER;
    }
    (void)memcpy(taskObj.reason, pUpdate->reason.ptr, pUpdate->reason.len);
    isChange.reason = true;
  }
  if (pUpdate->labels.ptr != NULL) {
    taskObj.labelsLen = pUpdate->labels.len + 1;
    taskObj.labels = taosMemoryCalloc(1, taskObj.labelsLen);
    if (taskObj.labels == NULL) {
      code = terrno;
      goto _OVER;
    }
    (void)memcpy(taskObj.labels, pUpdate->labels.ptr, pUpdate->labels.len);
    isChange.labels = true;
  }
  if (pOld->updateTime == INT64_MAX) {
    code = TSDB_CODE_OUT_OF_RANGE;
    goto _OVER;
  }
  taskObj.updateTime = TMAX(taosGetTimestampMs(), pOld->updateTime + 1);

  if (taskObj.type == XNODE_TASK_TYPE_REPLICA && (isChange.source || isChange.sink)) {
    if (pState == NULL) {
      // Validate the merged configuration off the write worker. A changed
      // Task must be checked again, even if its execution version is unchanged.
      int64_t revision = mndXnodeViewRevision(pOld);
      if (revision <= 0 || revision == INT64_MAX) {
        code = TSDB_CODE_MND_TRANS_CONFLICT;
        goto _OVER;
      }
      if (pReq->xnodeTaskCheckVersion != revision) {
        code = mndXnodeQueueRdbTargetCheck(pMnode, pReq, &taskObj, pOld, revision);
        goto _OVER;
      }
    }
  } else if (taskObj.type == XNODE_TASK_TYPE_NORMAL && isChange.source) {
    const char *reservedParam = NULL;
    code = mndXnodeCheckReservedReplicaParam(taskObj.sourceDsn, taskObj.sourceDsnLen - 1, &reservedParam);
    if (code != TSDB_CODE_SUCCESS) {
      code = mndXnodeSetErrorResponse(pReq, code, reservedParam);
      goto _OVER;
    }
  }

  bool rdbTask = mndXnodeIsRdbTask(&taskObj);
  bool oldRdbTask = mndXnodeIsRdbTask(pOld);
  if (oldRdbTask != rdbTask) {
    code = mndXnodeSetErrorResponse(pReq, TSDB_CODE_MND_XNODE_INVALID_MSG,
                                    "Cannot switch between relational and non-relational data out; create a new task");
    goto _OVER;
  }
  if (rdbTask && pUpdate->via > 0) {
    code = mndXnodeSetErrorResponse(pReq, TSDB_CODE_MND_XNODE_INVALID_MSG,
                                    "relational data out does not support agent or via execution");
    goto _OVER;
  }
  const SXnodeTaskObj *pOldRdb = oldRdbTask ? pOld : NULL;
  bool checkTarget = rdbTask && (isChange.source || isChange.sink);
  if (pState != NULL && pState->phase == XNODE_TASK_STATE_PREPARE && (isChange.source || isChange.sink) &&
      (pReq->msgType == TDMT_MND_EDIT_XNODE_TASK || taskObj.type == XNODE_TASK_TYPE_REPLICA)) {
    SMCreateXnodeTaskReq checkReq = {0};
    checkReq.name = xCreateCowStr(taskObj.nameLen - 1, taskObj.name, false);
    checkReq.source = xCreateTaskSource(XNODE_TASK_SOURCE_DSN, taskObj.sourceDsnLen - 1, taskObj.sourceDsn);
    checkReq.sink = xCreateTaskSink(XNODE_TASK_SINK_DSN, taskObj.sinkDsnLen - 1, taskObj.sinkDsn);
    checkReq.xnodeId = taskObj.xnodeId;
    checkReq.options.via = taskObj.via;
    code = mndXnodeBuildTaskCheckBody(pReq, &checkReq, taskObj.type, pOld, taskObj.labels, &pState->route,
                                      &pState->checkBody);
    tFreeSMCreateXnodeTaskReq(&checkReq);
    if (code == 0 && checkTarget) {
      pState->rdbSink = taosStrndupi(taskObj.sinkDsn, taskObj.sinkDsnLen - 1);
      if (pState->rdbSink == NULL) code = terrno;
    }
    if (code == 0) pState->phase = XNODE_TASK_STATE_CHECK;
    goto _OVER;
  }
  if (checkTarget && pReq->xnodeTaskCheckVersion != version) {
    if (pState != NULL) {
      code = TSDB_CODE_MND_TRANS_CONFLICT;
      goto _OVER;
    }
    code = mndXnodeQueueRdbTargetCheck(pMnode, pReq, &taskObj, pOldRdb, version);
    goto _OVER;
  }
  ETrnConflct conflict = rdbTask ? TRN_CONFLICT_XNODE_RDB : TRN_CONFLICT_NOTHING;
  if (pState != NULL) {
    TAOS_CHECK_GOTO(mndCheckXnodeTaskProposal(pMnode, pState->task, &pState->proposal), NULL, _OVER);
    // Only an explicit START may activate a legacy row. A redundant STOP
    // during a rolling upgrade must remain readable on the old replicas.
    bool start = mndXnodeStarting(pState);
    if (start || pState->proposal.expected > 0) taskObj.executionVersion = pState->proposal.next;
    if (start) {
      taskObj.planSize = XNODE_PLAN_UNSET;
      if (!atomic_load_8(&pMnode->xnodeExecFormatSeen)) {
        TAOS_CHECK_GOTO(mndXnodeRecheckReaders(pMnode, &pState->proposal.readers), NULL, _OVER);
      }
    }
  }
  // START/STOP return through the delegating worker. Only asynchronous
  // ALTER transfers its reply to the transaction.
  pTrans = mndXnodeTransCreate(pMnode, TRN_POLICY_ROLLBACK, conflict, pState == NULL ? pReq : NULL, "update-xnode-task",
                              MND_OPER_UPDATE_XNODE_TASK);
  if (pTrans == NULL) {
    code = TSDB_CODE_MND_RETURN_VALUE_NULL;
    if (terrno != 0) code = terrno;
    goto _OVER;
  }
  if (pState != NULL) {
    mInfo("trans:%d, proposing %s for xnode task:%d version:%" PRId64,
          pTrans->id, mndXnodeStarting(pState) ? "START" : "STOP",
          taskObj.id, taskObj.executionVersion);
    TAOS_CHECK_GOTO(mndDiscardXnodePrefix(pMnode, pTrans, pState->task, &taskObj), NULL, _OVER);
  } else {
    mInfo("trans:%d, used to update xnode task:%d", pTrans->id, taskObj.id);
  }
  TAOS_CHECK_GOTO(mndSetCreateXnodeTaskCommitLogs(pTrans, &taskObj), NULL, _OVER);
  if (checkTarget) {
    TAOS_CHECK_GOTO(mndXnodeCheckRdbTaskVersion(pMnode, pReq, &taskObj, pTrans, pOldRdb, version), NULL, _OVER);
  }
  TAOS_CHECK_GOTO(mndTransPrepare(pMnode, pTrans), NULL, _OVER);
  if (pState != NULL) {
    // Prepare can return success with the transaction still in COMMIT.
    // Do not authorize execution or claim rollback for an unresolved result.
    SXnodeTaskObj *current = pState->task;
    if (mndCheckXnodeTaskWrite(pMnode, current, false) != TSDB_CODE_SUCCESS ||
        current->executionVersion != taskObj.executionVersion || current->desiredState != taskObj.desiredState ||
        current->planSize != taskObj.planSize) {
      code = TSDB_CODE_MND_TRANS_UNKNOW_ERROR;
      goto _OVER;
    }
    mInfo("trans:%d, xnode task:%d committed %s decision, version:%" PRId64,
          pTrans->id, taskObj.id, mndXnodeStarting(pState) ? "START" : "STOP",
          taskObj.executionVersion);
  }
  code = 0;

_OVER:
  if (NULL != taskObj.name && isChange.name) {
    taosMemoryFree(taskObj.name);
  }
  if (NULL != taskObj.status && isChange.status) {
    taosMemoryFree(taskObj.status);
  }
  if (NULL != taskObj.sourceDsn && isChange.source) {
    taosMemoryFree(taskObj.sourceDsn);
  }
  if (NULL != taskObj.sinkDsn && isChange.sink) {
    taosMemoryFree(taskObj.sinkDsn);
  }
  taosMemoryFree(mergedSource);
  taosMemoryFree(mergedSink);
  if (NULL != taskObj.parser && isChange.parser) {
    taosMemoryFree(taskObj.parser);
  }
  if (NULL != taskObj.reason && isChange.reason) {
    taosMemoryFree(taskObj.reason);
  }
  if (NULL != taskObj.labels && isChange.labels) {
    taosMemoryFree(taskObj.labels);
  }
  mndTransDrop(pTrans);
  TAOS_RETURN(code);
}

static int32_t mndCheckXnodeDrain(SMnode *node, int32_t id, bool expected) {
  TAOS_CHECK_RETURN(mndCheckXnodeTargetPending(node, id, false));
  SXnodeObj *target = mndAcquireXnode(node, id);
  if (target == NULL) return terrno;
  int64_t updated = 0;
  bool drained = mndReadXnodeDrain(target, &updated, NULL);
  mndReleaseXnode(node, target);
  return drained == expected ? TSDB_CODE_SUCCESS : TSDB_CODE_MND_TRANS_CONFLICT;
}

static int32_t mndCheckXnodeTarget(SMnode *node, int32_t id) {
  return mndCheckXnodeDrain(node, id, false);
}

typedef struct {
  char        bytes[TSDB_XNODE_INSTANCE_BYTES];
  char        suffix[TSDB_XNODE_INSTANCE_TEXT_LEN + 2];
  const char *proof;
} SXnodeBinding;

static int32_t mndParseXnodeBinding(const char *value, SXnodeBinding *binding) {
  if (strlen(value) != TSDB_XNODE_INSTANCE_TEXT_LEN + 1 + 64 || value[TSDB_XNODE_INSTANCE_TEXT_LEN] != ':') {
    return TSDB_CODE_MND_XNODE_INVALID_MSG;
  }
  char hex[2 * TSDB_XNODE_INSTANCE_BYTES + 1] = {0};
  int32_t offset = 0;
  for (int32_t idx = 0; idx < TSDB_XNODE_INSTANCE_TEXT_LEN; ++idx) {
    if (idx == 8 || idx == 13 || idx == 18 || idx == 23) {
      if (value[idx] != '-') return TSDB_CODE_MND_XNODE_INVALID_MSG;
    } else {
      if (value[idx] >= 'A' && value[idx] <= 'F') return TSDB_CODE_MND_XNODE_INVALID_MSG;
      hex[offset++] = value[idx];
    }
  }
  if (taosHexStrToByteArray(hex, binding->bytes) != 0 || !mndXnodeInstanceValid(binding->bytes)) {
    return TSDB_CODE_MND_XNODE_INVALID_MSG;
  }
  binding->suffix[0] = ':';
  memcpy(binding->suffix + 1, value, TSDB_XNODE_INSTANCE_TEXT_LEN);
  binding->suffix[TSDB_XNODE_INSTANCE_TEXT_LEN + 1] = 0;
  binding->proof = value + TSDB_XNODE_INSTANCE_TEXT_LEN + 1;
  return TSDB_CODE_SUCCESS;
}

static int32_t mndVerifyXnodeDecision(SMnode *node, int64_t term, const char *message, int32_t len,
                                      const char *received) {
  char launchId[XNODED_LAUNCH_ID_LEN + 1] = {0};
  if (term < 0 || !xnodeMgmtCaptureSession(node->clusterId, term, launchId)) return TSDB_CODE_MND_TRANS_CONFLICT;
  char proof[65] = {0};
  TAOS_CHECK_RETURN(mndXnodeControlProof(launchId, message, len, proof));
  if (!mndXnodeProofMatches(received, proof) || term != mndGetTerm(node) || !mndIsLeader(node) ||
      !xnodeMgmtMatchesSession(node->clusterId, term, launchId)) return TSDB_CODE_MND_TRANS_CONFLICT;
  return TSDB_CODE_SUCCESS;
}

static bool mndXnodeControlBase(const SXnodeTaskObj *task, const SMUpdateXnodeTaskReq *update) {
  return update->tid == (task == NULL ? 0 : task->id) && update->name.ptr == NULL && update->source.cstr.ptr == NULL &&
         update->sink.cstr.ptr == NULL && update->parser.ptr == NULL && update->updateName.ptr == NULL &&
         update->desiredState.ptr == NULL;
}

static bool mndXnodeControlOnly(const SXnodeTaskObj *task, const SMUpdateXnodeTaskReq *update) {
  return mndXnodeControlBase(task, update) && update->via == 0 && update->labels.ptr == NULL;
}

static int32_t mndProcessEditXnodeTaskReq(SRpcMsg *req) {
  SMnode *node = req->info.node;
  SXnodeTaskStateWrite write = {.req = req};
  SMUpdateXnodeTaskReq *update = &write.update;
  int32_t code = mndValidateXnodePermissions(node, req, MND_OPER_UPDATE_XNODE_TASK);
  if (code != 0) goto _OVER;
  TAOS_CHECK_GOTO(tDeserializeSMUpdateXnodeTaskReq(req->pCont, req->contLen, update), NULL, _OVER);
  if (update->tid <= 0 || update->control.ptr == NULL || update->name.ptr != NULL || update->xnodeId != 0 ||
      update->status.ptr != NULL || update->reason.ptr != NULL || update->desiredState.ptr != NULL ||
      update->via < 0 || (mndXnodeStarting(&write) && (update->source.type != XNODE_TASK_SOURCE_DSN ||
      update->sink.type != XNODE_TASK_SINK_DSN || update->sink.cstr.len <= 0 || update->source.cstr.len <= 0))) {
    code = TSDB_CODE_MND_XNODE_INVALID_MSG;
    goto _OVER;
  }
  TAOS_CHECK_GOTO(mndValidateXnodePermissions(node, req, MND_OPER_START_XNODE_TASK), NULL, _OVER);
  write.task = mndAcquireXnodeTask(node, update->tid);
  if (write.task == NULL) {
    code = terrno;
    goto _OVER;
  }
  TAOS_CHECK_GOTO(mndXnodeCheckTaskObjPrivilege(node, req->info.conn.user, write.task, PRIV_CM_ALTER), NULL, _OVER);
  if (!mndXnodeStarting(&write)) {
    if (!mndXnodeControlOnly(write.task, update)) {
      code = TSDB_CODE_MND_XNODE_INVALID_MSG;
      goto _OVER;
    }
    TAOS_CHECK_GOTO(mndValidateXnodePermissions(node, req, MND_OPER_STOP_XNODE_TASK), NULL, _OVER);
  }
  req->xnodeTaskCheckDeadline = taosGetMonoTimestampMs() + xnodeTaskCheckTimeoutMs;
  code = mndSubmitXnodeTaskState(node, &write);
_OVER:
  if (code != 0) {
    mError("xnode task:%d, conditional %s failed, code:0x%x (%s)", update->tid,
           mndXnodeStarting(&write) ? "start" : "stop", code, tstrerror(code));
  }
  taosMemoryFreeClear(write.checkBody);
  taosMemoryFreeClear(write.rdbSink);
  tFreeSMUpdateXnodeTaskReq(update);
  mndReleaseXnodeTask(node, write.task);
  TAOS_RETURN(code);
}

// A successful reply confirms only the batch that supplied this nonce.
// Neither leadership nor the session check is cached across rounds. Probe
// outside every SDB latch and never enqueue this work on mnode-write.
static int32_t mndConfirmXnodeController(SMnode *node, const SMUpdateXnodeTaskReq *update) {
  const char *control = update->control.ptr;
  if (!mndXnodeControlOnly(NULL, update) || update->status.ptr != NULL || update->reason.ptr != NULL ||
      update->xnodeId != 0 || control == NULL || update->control.len != 6 + XNODE_NONCE_SIZE + 1 + 64 ||
      strncmp(control, "lease:", 6) != 0 || control[6 + XNODE_NONCE_SIZE] != ':' ||
      !mndXnodeNonceValid(control + 6)) {
    return TSDB_CODE_MND_XNODE_INVALID_MSG;
  }
  int64_t term = mndGetTerm(node);
  const char *nonce = control + 6;
  const char *proof = nonce + XNODE_NONCE_SIZE + 1;
  char message[80] = {0};
  int32_t len = snprintf(message, sizeof(message), "xnode:lease:%" PRId64 ":%.*s", term, XNODE_NONCE_SIZE, nonce);
  if (len <= 0 || len >= (int32_t)sizeof(message)) return TSDB_CODE_INVALID_MSG_LEN;
  TAOS_CHECK_RETURN(mndVerifyXnodeDecision(node, term, message, len, proof));
  TAOS_CHECK_RETURN(mndCheckXnodePending(node, 0, true));
  SSyncCfg cfg = {0};
  TAOS_CHECK_RETURN(mndXnodeReaders(node, &cfg));

  // Count self once; no remote RPC is needed for a single voter. Share
  // a bounded budget among all peers so a dead first voter cannot prevent
  // the next healthy voter from replying in this round.
  int32_t required = cfg.replicaNum / 2;
  for (int32_t i = 0; i < cfg.totalReplicaNum && required > 0; ++i) {
    const SNodeInfo *peer = &cfg.nodeInfo[i];
    if (i == cfg.myIndex || peer->nodeRole != TAOS_SYNC_ROLE_VOTER) continue;
    int32_t code = mndXnodeCheckReader(node, peer, term, &cfg, nonce, defaultTimeout / (cfg.replicaNum - 1));
    if (code == 0) {
      --required;
    } else {
      mDebug("xnode authority unconfirmed by mnode:%d in term:%" PRId64 ", code:%d (%s)",
             peer->nodeId, term, code, tstrerror(code));
    }
  }
  if (required != 0) return TSDB_CODE_MND_TRANS_CONFLICT;
  TAOS_CHECK_RETURN(mndXnodeRecheckReaders(node, &cfg));
  TAOS_CHECK_RETURN(mndCheckXnodePending(node, 0, true));
  return mndVerifyXnodeDecision(node, term, message, len, proof);
}

static int32_t mndProcessXnodeConfirmation(SRpcMsg *req) {
  SMnode *node = req->info.node;
  TAOS_CHECK_RETURN(mndValidateXnodePermissions(node, req, MND_OPER_UPDATE_XNODE_TASK));
  if (!mndXnodeTaskControllerRequest(node, req)) return TSDB_CODE_MND_XNODE_INVALID_MSG;
  SMUpdateXnodeTaskReq update = {0};
  int32_t code = tDeserializeSMUpdateXnodeTaskReq(req->pCont, req->contLen, &update);
  int64_t startedMs = taosGetMonotonicMs();
  int64_t term = mndGetTerm(node);
  char launchId[XNODED_LAUNCH_ID_LEN + 1] = {0};
  bool captured = code == 0 && xnodeMgmtCaptureSession(node->clusterId, term, launchId);
  if (code == 0) code = mndConfirmXnodeController(node, &update);
  tFreeSMUpdateXnodeTaskReq(&update);
  if (code == 0 && !mndXnodeTaskControllerRequest(node, req)) return TSDB_CODE_MND_XNODE_INVALID_MSG;
  // Record only the start of a successful round for SHOW. A concurrent
  // restart must not transfer a late reply to the next controller.
  if (code == 0 && captured) xnodeMgmtRecordConfirmation(node->clusterId, term, launchId, startedMs);
  return code;
}

// A read fence uses the writer's ordering but never submits a transaction.
// The controller read the parent first, then all children. Reject omitted
// rows and any change since that read, including a move at constant count.
static int32_t mndConfirmXnodeView(SMnode *node, SXnodeTaskObj *task, const char *proof) {
  int64_t term = mndGetTerm(node);
  taosRLockLatch(&task->lock);
  int64_t revision = mndXnodeViewRevision(task);
  int32_t count = task->jobCount;
  int64_t version = task->executionVersion;
  int32_t planSize = task->planSize;
  taosRUnLockLatch(&task->lock);
  if (revision <= 0 || revision == INT64_MAX || count < 0) return TSDB_CODE_MND_TRANS_CONFLICT;
  char message[160] = {0};
  int32_t len = snprintf(message, sizeof(message), "xnode:view:%" PRId64 ":%d:%" PRId64 ":%" PRId64 ":%d:%d",
                         term, task->id, version, revision, planSize, count);
  if (len <= 0 || len >= (int32_t)sizeof(message)) return TSDB_CODE_MND_XNODE_INVALID_MSG;
  return mndVerifyXnodeDecision(node, term, message, len, proof);
}

static int32_t mndCommitXnodePlanChange(SMnode *node, SRpcMsg *req, const SXnodeTaskObj *prefix,
                                        SXnodeTaskObj *next) {
  next->updateTime = TMAX(taosGetTimestampMs(), next->updateTime + 1);
  ETrnConflct conflict = mndXnodeIsRdbTask(next) ? TRN_CONFLICT_XNODE_RDB : TRN_CONFLICT_NOTHING;
  STrans *trans = mndXnodeTransCreate(node, TRN_POLICY_ROLLBACK, conflict, req, "plan-xnode-task",
                                     MND_OPER_UPDATE_XNODE_TASK);
  if (trans == NULL) return terrno;
  mInfo("trans:%d, proposing %s for xnode task:%d version:%" PRId64 ", xnode:%d",
        trans->id, prefix == NULL ? "plan update" : "partial plan discard", next->id,
        next->executionVersion, next->xnodeId);
  int32_t code = prefix == NULL ? TSDB_CODE_SUCCESS : mndDiscardXnodePrefix(node, trans, prefix, next);
  if (code == 0) code = mndSetCreateXnodeTaskCommitLogs(trans, next);
  if (code == 0) code = mndTransPrepare(node, trans);
  mndTransDrop(trans);
  return code == 0 ? TSDB_CODE_ACTION_IN_PROGRESS : code;
}

// Hot standby switches the collecting Agent within a single, unchanged
// direct execution. Bind both fields to the same observed revision so a
// delayed switch cannot overwrite a subsequent selection of the same Agent.
static int32_t mndApplyXnodeStandby(SMnode *node, SRpcMsg *req, SXnodeTaskObj *task,
                                   const SMUpdateXnodeTaskReq *update) {
  if (!mndXnodeControlBase(task, update) || update->xnodeId != 0 || update->via <= 0 ||
      update->status.ptr != NULL || update->reason.ptr != NULL || update->control.len != 8 + 64 ||
      update->labels.ptr == NULL || update->labels.len <= 0 || update->labels.len > TSDB_XNODE_TASK_LABELS_LEN ||
      update->labels.len != (int32_t)strlen(update->labels.ptr) || !mndXnodeTaskControllerRequest(node, req)) {
    return TSDB_CODE_MND_XNODE_INVALID_MSG;
  }
  taosRLockLatch(&task->lock);
  int64_t revision = mndXnodeViewRevision(task);
  bool direct = task->planSize == 0 && task->jobCount == 0 && task->xnodeId > 0 && task->via > 0;
  taosRUnLockLatch(&task->lock);
  if (!direct || revision <= 0 || revision == INT64_MAX || task->executionVersion <= 0 ||
      task->desiredState != XNODE_TASK_DESIRED_STATE_RUNNING || mndXnodeTaskDeleting(task) ||
      mndXnodeControlCompleted(task, NULL)) return TSDB_CODE_MND_TRANS_CONFLICT;
  int64_t term = mndGetTerm(node);
  char message[TSDB_XNODE_TASK_LABELS_LEN + 192] = {0};
  int32_t len = snprintf(message, sizeof(message), "xnode:standby:%" PRId64 ":%d:%" PRId64 ":%" PRId64 ":%d:%d:%d:%s",
                         term, task->id, task->executionVersion, revision, task->xnodeId, task->via, update->via,
                         update->labels.ptr);
  if (len <= 0 || len >= (int32_t)sizeof(message)) return TSDB_CODE_MND_XNODE_INVALID_MSG;
  TAOS_CHECK_RETURN(mndVerifyXnodeDecision(node, term, message, len, update->control.ptr + 8));
  TAOS_CHECK_RETURN(mndCheckXnodeTarget(node, task->xnodeId));
  SXnodeTaskObj next = *task;
  next.via = update->via;
  next.labels = (char *)update->labels.ptr;
  next.labelsLen = update->labels.len + 1;
  return mndCommitXnodePlanChange(node, req, NULL, &next);
}

static int32_t mndApplyXnodePlanChange(SMnode *node, SRpcMsg *req, SXnodeTaskObj *task,
                                       const SMUpdateXnodeTaskReq *update) {
  if (strncmp(update->control.ptr, "standby:", 8) == 0) return mndApplyXnodeStandby(node, req, task, update);
  if (!mndXnodeControlOnly(task, update) || update->reason.ptr != NULL || !mndXnodeTaskControllerRequest(node, req)) {
    return TSDB_CODE_MND_XNODE_INVALID_MSG;
  }
  const char *control = update->control.ptr;
  if (strncmp(control, "view:", 5) == 0 && update->xnodeId == 0) {
    return mndConfirmXnodeView(node, task, control + 5);
  }
  const char *operation = NULL;
  int32_t count = mndXnodeJobCount(task);
  if (task->executionVersion <= 0 || task->desiredState != XNODE_TASK_DESIRED_STATE_RUNNING ||
      mndXnodeTaskDeleting(task)) return TSDB_CODE_MND_TRANS_CONFLICT;
  SXnodeTaskObj next = *task;
  bool retain = strncmp(control, "retain:", 7) == 0;
  bool redirect = strncmp(control, "redirect:", 9) == 0;
  SXnodeBinding binding = {0};
  char source[16] = {0};
  if ((retain || redirect || strncmp(control, "direct:", 7) == 0) && update->xnodeId > 0) {
    if (task->planSize != XNODE_PLAN_UNSET || count != 0) return TSDB_CODE_MND_TRANS_CONFLICT;
    if (redirect) {
      if ((task->type != XNODE_TASK_TYPE_NORMAL && task->type != XNODE_TASK_TYPE_REPLICA) ||
          task->xnodeId <= 0 || task->xnodeId == update->xnodeId) {
        return TSDB_CODE_MND_TRANS_CONFLICT;
      }
      TAOS_CHECK_RETURN(mndCheckXnodeDrain(node, task->xnodeId, true));
      int32_t len = snprintf(source, sizeof(source), ":%d", task->xnodeId);
      if (len <= 0 || len >= (int32_t)sizeof(source)) return TSDB_CODE_MND_XNODE_INVALID_MSG;
      operation = "redirect";
    } else if (task->xnodeId != (retain ? update->xnodeId : 0)) {
      return TSDB_CODE_MND_TRANS_CONFLICT;
    } else {
      operation = retain ? "retain" : "direct";
    }
    TAOS_CHECK_RETURN(mndParseXnodeBinding(control + strlen(operation) + 1, &binding));
    memcpy(next.xnodeInstanceId, binding.bytes, TSDB_XNODE_INSTANCE_BYTES);
    next.planSize = 0;
    next.xnodeId = update->xnodeId;
    next.status = "queued";
    next.statusLen = sizeof("queued");
    next.reason = "";
    next.reasonLen = 1;
  } else if (strncmp(control, "discard:", 8) == 0 && update->xnodeId == 0) {
    if (task->xnodeId != 0 || count <= 0 || count >= task->planSize) return TSDB_CODE_MND_TRANS_CONFLICT;
    if (task->executionVersion == INT64_MAX) return TSDB_CODE_OUT_OF_RANGE;
    operation = "discard";
    binding.proof = control + 8;
    next.planSize = XNODE_PLAN_UNSET;
    next.executionVersion++;
  } else {
    return TSDB_CODE_MND_XNODE_INVALID_MSG;
  }

  int64_t term = mndGetTerm(node);
  char message[192] = {0};
  int32_t len = snprintf(message, sizeof(message), "xnode:plan:%" PRId64 ":%s:%d:%" PRId64 ":%d:%d:%d:%" PRId64 "%s%s",
                         term, operation, task->id, task->executionVersion, task->planSize, count,
                         update->xnodeId, next.executionVersion, source, binding.suffix);
  if (len <= 0 || len >= (int32_t)sizeof(message)) return TSDB_CODE_MND_XNODE_INVALID_MSG;
  TAOS_CHECK_RETURN(mndVerifyXnodeDecision(node, term, message, len, binding.proof));
  if (update->xnodeId > 0) TAOS_CHECK_RETURN(mndCheckXnodeTarget(node, update->xnodeId));
  return mndCommitXnodePlanChange(node, req, update->xnodeId == 0 ? task : NULL, &next);
}

static int32_t mndCheckXnodeCleanupReport(SMnode *node, SRpcMsg *req, const SXnodeTaskObj *task,
                                          const SMUpdateXnodeTaskReq *update) {
  const char *status = update->status.ptr;
  const char *reason = update->reason.ptr == NULL ? "" : update->reason.ptr;
  if (!mndXnodeControlOnly(task, update) || update->xnodeId != 0 || update->control.len != 64 ||
      task->desiredState != XNODE_TASK_DESIRED_STATE_STOPPED || status == NULL ||
      update->status.len != (int32_t)strlen(status) || update->reason.len != (int32_t)strlen(reason) ||
      update->reason.len > TSDB_XNODE_TASK_REASON_LEN || !mndXnodeTaskControllerRequest(node, req)) {
    return TSDB_CODE_MND_XNODE_INVALID_MSG;
  }
  bool done = strcmp(status, "cleanup_done") == 0;
  if ((done && reason[0] != '\0') || (!done && (strcmp(status, "delete_failed") != 0 || reason[0] == '\0'))) {
    return TSDB_CODE_MND_XNODE_INVALID_MSG;
  }
  TAOS_CHECK_RETURN(mndXnodeValidateTaskUpdate(task, update, true));
  int64_t term = mndGetTerm(node);
  char message[TSDB_XNODE_TASK_REASON_LEN + 128] = {0};
  int32_t len = snprintf(message, sizeof(message), "xnode:task:report:%" PRId64 ":%s:%d:%" PRId64 ":%s",
                         term, status, task->id, task->executionVersion, reason);
  if (len <= 0 || len >= (int32_t)sizeof(message)) return TSDB_CODE_MND_XNODE_INVALID_MSG;
  return mndVerifyXnodeDecision(node, term, message, len, update->control.ptr);
}

static int32_t mndCheckXnodeTaskAlter(SMnode *node, SRpcMsg *req, SXnodeTaskObj *task,
                                      const SMUpdateXnodeTaskReq *update) {
  if (update->control.ptr != NULL) return mndCheckXnodeCleanupReport(node, req, task, update);
  TAOS_CHECK_RETURN(mndCheckXnodeStateOptions(req, update->status.ptr, update->reason.ptr, false));
  if (update->desiredState.ptr != NULL || mndXnodeTaskDeleting(task)) return TSDB_CODE_MND_XNODE_INVALID_MSG;
  if (update->xnodeId > 0 && (task->planSize > 0 || mndXnodeJobCount(task) > 0)) {
    return mndXnodeSetErrorResponse(req, TSDB_CODE_MND_XNODE_INVALID_MSG,
                                    "Cannot set XNODE_ID on a task with a job plan");
  }
  // A parser that did not forward xnode_control must not acknowledge an
  // empty ALTER as if the controller had confirmed a recovery view.
  if (mndXnodeControlOnly(task, update) && update->xnodeId == 0) return TSDB_CODE_MND_XNODE_INVALID_MSG;
  if (task->executionVersion == 0) return TSDB_CODE_SUCCESS;
  // Labels can contain the hot-standby writer epoch. During execution
  // they must only change together with VIA through a confirmed switch.
  bool runtime = update->via > 0 || update->xnodeId > 0 || update->source.cstr.ptr != NULL ||
                 update->sink.cstr.ptr != NULL || update->parser.ptr != NULL || update->labels.ptr != NULL;
  if (runtime && !mndXnodeHistoricalOwner(task, NULL)) {
    return TSDB_CODE_MND_XNODE_INVALID_MSG;
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t mndApplyXnodeExecutionChange(SMnode *node, SRpcMsg *req, SXnodeTaskObj *task,
                                            const SMUpdateXnodeTaskReq *update, const char *operation);

static int32_t mndProcessUpdateXnodeTaskReq(SRpcMsg *pReq) {
  SMnode             *pMnode = pReq->info.node;
  int32_t             code = -1;
  SXnodeTaskObj       *pObj = NULL;
  SUserObj            *pOwner = NULL;
  SXnodeTaskObj        taskBase = {0};
  SMUpdateXnodeTaskReq updateReq = {0};

  if (pReq->xnodeTaskCheckVersion == XNODE_TASK_CHECK_RDB_PENDING) {
    TAOS_RETURN(mndXnodeProcessRdbTargetCheck(pMnode, pReq));
  }
  if (pReq->xnodeTaskCheckVersion < 0) TAOS_RETURN(TSDB_CODE_INVALID_MSG);
  if (pReq->xnodeTaskCheckDeadline != 0 && taosGetMonoTimestampMs() >= pReq->xnodeTaskCheckDeadline) {
    TAOS_RETURN(TSDB_CODE_MND_XNODE_URL_RESP_TIMEOUT);
  }
  SXnodeCheckRoute checked = {0};
  if (pReq->xnodeTaskCheckVersion > 0) {
    const SXnodeRdbTargetCheck *check = pReq->pCont;
    if (check == NULL || pReq->contLen <= xnodeTargetCheckHeader || check->magic != xnodeTargetCheckMagic ||
        check->version != pReq->xnodeTaskCheckVersion || check->reqLen != pReq->contLen - xnodeTargetCheckHeader) {
      TAOS_RETURN(TSDB_CODE_INVALID_MSG);
    }
    checked = check->route;
    pReq->contLen = check->reqLen;
    memmove(pReq->pCont, check->data, pReq->contLen);
  }
  int64_t version = mndXnodeRdbTargetVersion(pMnode);

  code = mndValidateXnodePermissions(pMnode, pReq, MND_OPER_UPDATE_XNODE_TASK);
  if (code != TSDB_CODE_SUCCESS) {
    mError("failed check permission for update xnode task, code:%s", tstrerror(code));
    goto _OVER;
  }

  TAOS_CHECK_GOTO(tDeserializeSMUpdateXnodeTaskReq(pReq->pCont, pReq->contLen, &updateReq), NULL, _OVER);

  if (pReq->xnodeTaskCheckId > 0) {
    pObj = mndAcquireXnodeTask(pMnode, pReq->xnodeTaskCheckId);
  } else if (updateReq.tid > 0) {
    pObj = mndAcquireXnodeTask(pMnode, updateReq.tid);
  } else {
    pObj = mndAcquireXnodeTaskByName(pMnode, updateReq.name.ptr);
  }
  if (pObj == NULL) {
    code = terrno;
    goto _OVER;
  }
  code = mndXnodeCheckTaskObjPrivilege(pMnode, pReq->info.conn.user, pObj, PRIV_CM_ALTER);
  if (code != TSDB_CODE_SUCCESS) {
    mError("user:%s has no privilege on xnode task:%d", pReq->info.conn.user, pObj->id);
    goto _OVER;
  }

  if (updateReq.updateName.len > 0) {
    SXnodeTaskObj *tmpObj = mndAcquireXnodeTaskByName(pMnode, updateReq.updateName.ptr);
    if (tmpObj != NULL) {
      mndReleaseXnodeTask(pMnode, tmpObj);
      code = TSDB_CODE_MND_XNODE_NAME_DUPLICATE;
      goto _OVER;
    }
  }

  TAOS_CHECK_GOTO(mndCheckXnodeTaskWrite(pMnode, pObj, false), NULL, _OVER);
  if (updateReq.control.ptr != NULL) {
    const char *control = updateReq.control.ptr;
    const char *operation = NULL;
    if (strncmp(control, "move:", 5) == 0) operation = "move";
    if (strncmp(control, "reassign:", 9) == 0) operation = "reassign";
    if (strncmp(control, "absent:", 7) == 0) operation = "absent";
    if (strncmp(control, "release:", 8) == 0) operation = "release";
    if (strncmp(control, "report:", 7) == 0) operation = "report";
    if (strncmp(control, "fail:", 5) == 0) operation = "fail";
    if (operation != NULL) {
      code = mndApplyXnodeExecutionChange(pMnode, pReq, pObj, &updateReq, operation);
      goto _OVER;
    }
    if (updateReq.status.ptr == NULL) {
      code = mndApplyXnodePlanChange(pMnode, pReq, pObj, &updateReq);
      goto _OVER;
    }
  }
  TAOS_CHECK_GOTO(mndCheckXnodeTaskAlter(pMnode, pReq, pObj, &updateReq), NULL, _OVER);
  if (updateReq.xnodeId > 0 && updateReq.xnodeId != pObj->xnodeId) {
    TAOS_CHECK_GOTO(mndCheckXnodeTarget(pMnode, updateReq.xnodeId), NULL, _OVER);
  }
  taskBase = *pObj;
  if (updateReq.sink.type == XNODE_TASK_SINK_DATABASE) {
    TAOS_CHECK_GOTO(mndXnodeResolveTaskOwner(pMnode, pObj, &pOwner), NULL, _OVER);
    TAOS_CHECK_GOTO(mndXnodeNormalizeDatabaseSink(pMnode, pReq, pOwner, &updateReq.sink), NULL, _OVER);
    if (taskBase.ownerId == 0) taskBase.ownerId = pOwner->uid;
    if (taskBase.acctId == 0) taskBase.acctId = pOwner->acctId;
  }

  code = mndUpdateXnodeTask(pMnode, pReq, &taskBase, &updateReq, version, NULL,
                            pReq->xnodeTaskCheckVersion > 0 ? &checked : NULL);
  if (code == 0) code = TSDB_CODE_ACTION_IN_PROGRESS;

_OVER:
  if (code != 0 && code != TSDB_CODE_ACTION_IN_PROGRESS) {
    mError("xnode task:%d, failed to update since %s", updateReq.tid, tstrerror(code));
  }

  mndReleaseUser(pMnode, pOwner);
  mndReleaseXnodeTask(pMnode, pObj);
  tFreeSMUpdateXnodeTaskReq(&updateReq);
  TAOS_RETURN(code);
  return 0;
}

SXnodeTaskObj *mndAcquireXnodeTask(SMnode *pMnode, int32_t tid) {
  SXnodeTaskObj *pObj = sdbAcquire(pMnode->pSdb, SDB_XNODE_TASK, &tid);
  if (pObj == NULL && terrno == TSDB_CODE_SDB_OBJ_NOT_THERE) {
    terrno = TSDB_CODE_MND_XNODE_TASK_NOT_EXIST;
  }
  return pObj;
}

static int32_t mndSetDropXnodeTaskRedoLogs(STrans *pTrans, SXnodeTaskObj *pObj) {
  int32_t  code = 0;
  SSdbRaw *pRedoRaw = mndXnodeTaskActionEncode(pObj);
  if (pRedoRaw == NULL) {
    code = terrno;
    return code;
  }

  TAOS_CHECK_RETURN(mndTransAppendRedolog(pTrans, pRedoRaw));
  TAOS_CHECK_RETURN(sdbSetRawStatus(pRedoRaw, SDB_STATUS_DROPPING));

  TAOS_RETURN(code);
}

static int32_t mndSetDropXnodeTaskCommitLogs(STrans *pTrans, SXnodeTaskObj *pObj) {
  int32_t  code = 0;
  SSdbRaw *pCommitRaw = mndXnodeTaskActionEncode(pObj);
  if (pCommitRaw == NULL) {
    code = terrno;
    return code;
  }

  TAOS_CHECK_RETURN(mndTransAppendCommitlog(pTrans, pCommitRaw));
  TAOS_CHECK_RETURN(sdbSetRawStatus(pCommitRaw, SDB_STATUS_DROPPED));
  TAOS_RETURN(code);
}
static int32_t mndSetDropXnodeTaskInfoToTrans(SMnode *pMnode, STrans *pTrans, SXnodeTaskObj *pObj, bool force) {
  if (pObj == NULL) {
    return 0;
  }
  TAOS_CHECK_RETURN(mndSetDropXnodeTaskRedoLogs(pTrans, pObj));
  TAOS_CHECK_RETURN(mndSetDropXnodeTaskCommitLogs(pTrans, pObj));
  return 0;
}

static int32_t mndDropXnodeTask(SMnode *pMnode, SRpcMsg *pReq, SXnodeTaskObj *pTask) {
  if (mndXnodeJobCount(pTask) != 0 || (pTask->executionVersion > 0 && pTask->xnodeId != 0)) {
    return TSDB_CODE_MND_TRANS_CONFLICT;
  }
  ETrnConflct conflict = mndXnodeIsRdbTask(pTask) ? TRN_CONFLICT_XNODE_RDB : TRN_CONFLICT_NOTHING;
  STrans *pTrans = mndXnodeTransCreate(pMnode, TRN_POLICY_RETRY, conflict, pReq, "drop-xnode-task",
                                       MND_OPER_DROP_XNODE_TASK);
  if (pTrans == NULL) return terrno;
  mndTransSetSerial(pTrans);
  mInfo("trans:%d, finalizing deletion of xnode task:%d version:%" PRId64,
        pTrans->id, pTask->id, pTask->executionVersion);
  int32_t code = mndSetDropXnodeTaskInfoToTrans(pMnode, pTrans, pTask, false);
  if (code == TSDB_CODE_SUCCESS) code = mndTransPrepare(pMnode, pTrans);
  mndTransDrop(pTrans);
  TAOS_RETURN(code);
}

static int32_t mndCommitXnodeDeletion(SMnode *pMnode, const SXnodeTaskObj *pObj, const char *status,
                                      const char *reason, int64_t version, bool forget) {
  if (pObj->executionVersion == 0 ? version != 0 :
      (pObj->executionVersion == INT64_MAX || version != pObj->executionVersion + 1)) {
    return TSDB_CODE_MND_TRANS_CONFLICT;
  }
  SXnodeTaskObj updated = *pObj;
  updated.executionVersion = version;
  if (forget) {
    updated.xnodeId = 0;
    memset(updated.xnodeInstanceId, 0, sizeof(updated.xnodeInstanceId));
  }
  updated.status = (char *)status;
  updated.statusLen = strlen(status) + 1;
  updated.reason = (char *)reason;
  updated.reasonLen = strlen(reason) + 1;
  updated.desiredState = XNODE_TASK_DESIRED_STATE_STOPPED;
  updated.updateTime = TMAX(taosGetTimestampMs(), pObj->updateTime + 1);
  ETrnConflct conflict = mndXnodeIsRdbTask(pObj) ? TRN_CONFLICT_XNODE_RDB : TRN_CONFLICT_NOTHING;
  STrans *pTrans = mndXnodeTransCreate(pMnode, TRN_POLICY_ROLLBACK, conflict, NULL, "delete-xnode-task-state",
                                       MND_OPER_DROP_XNODE_TASK);
  if (pTrans == NULL) return terrno;
  int32_t code = mndDiscardXnodePrefix(pMnode, pTrans, pObj, &updated);
  if (code == 0) code = mndSetCreateXnodeTaskCommitLogs(pTrans, &updated);
  if (code == TSDB_CODE_SUCCESS) code = mndTransPrepare(pMnode, pTrans);
  if (code == TSDB_CODE_SUCCESS) {
    taosRLockLatch((SRWLatch *)&pObj->lock);
    bool committed = pObj->executionVersion == version && pObj->updateTime == updated.updateTime &&
                     pObj->desiredState == updated.desiredState &&
                     pObj->status != NULL && strcmp(pObj->status, status) == 0 && pObj->reason != NULL &&
                     strcmp(pObj->reason, reason) == 0;
    taosRUnLockLatch((SRWLatch *)&pObj->lock);
    if (!committed || mndCheckXnodeTaskWrite(pMnode, pObj, false) != TSDB_CODE_SUCCESS) {
      code = TSDB_CODE_MND_TRANS_UNKNOW_ERROR;
    } else {
      mInfo("trans:%d, xnode task:%d committed deletion state:%s, version:%" PRId64,
            pTrans->id, pObj->id, status, version);
    }
  }
  mndTransDrop(pTrans);
  return code;
}

int32_t mndXnodePersistDeletionStatus(SMnode *pMnode, const SXnodeTaskObj *pObj, const char *status,
                                      const char *reason, int64_t version) {
  if (!mndWriteContextActive()) {
    mError("xnode deletion status transaction was attempted outside mnode-write");
    return TSDB_CODE_INTERNAL_ERROR;
  }
  TAOS_CHECK_RETURN(mndCheckXnodeTaskWrite(pMnode, pObj, false));
  if (pObj->executionVersion != 0) return TSDB_CODE_MND_XNODE_INVALID_MSG;
  return mndCommitXnodeDeletion(pMnode, pObj, status, reason, version, false);
}

typedef struct {
  SXnodeTaskObj     *task;
  SXnodeTaskProposal proposal;
} SXnodeTaskDropWrite;

static int32_t mndWriteXnodeTaskDrop(SMnode *pMnode, void *arg) {
  SXnodeTaskDropWrite *write = arg;
  TAOS_CHECK_RETURN(mndCheckXnodeTaskWrite(pMnode, write->task, false));
  TAOS_CHECK_RETURN(mndCheckXnodeTaskProposal(pMnode, write->task, &write->proposal));
  if (write->proposal.action == XNODE_KEEP) return TSDB_CODE_SUCCESS;
  return mndCommitXnodeDeletion(pMnode, write->task, "deleting", "", write->proposal.next,
                                 write->proposal.action == XNODE_FORGET);
}

static int32_t mndProcessDropXnodeTaskReq(SRpcMsg *pReq) {
  SMnode            *pMnode = pReq->info.node;
  int32_t            code = -1;
  SXnodeTaskObj     *pObj = NULL;
  SMDropXnodeTaskReq dropReq = {0};
  SXnodeTaskDropWrite write = {0};

  code = mndValidateXnodePermissions(pMnode, pReq, MND_OPER_DROP_XNODE_TASK);
  if (code != TSDB_CODE_SUCCESS) {
    mError("failed check permission for drop xnode task, code:%s", tstrerror(code));
    goto _OVER;
  }
  TAOS_CHECK_GOTO(tDeserializeSMDropXnodeTaskReq(pReq->pCont, pReq->contLen, &dropReq), NULL, _OVER);
  mDebug("DropXnodeTask with tid:%d, start to drop", dropReq.id);

  if (dropReq.id <= 0 && (dropReq.name.len <= 0 || dropReq.name.ptr == NULL)) {
    code = TSDB_CODE_MND_XNODE_INVALID_MSG;
    goto _OVER;
  }

  if (dropReq.name.len > 0 && dropReq.name.ptr != NULL) {
    pObj = mndAcquireXnodeTaskByName(pMnode, dropReq.name.ptr);
  } else {
    pObj = mndAcquireXnodeTask(pMnode, dropReq.id);
  }
  if (pObj == NULL) {
    code = terrno;
    goto _OVER;
  }
  code = mndXnodeCheckTaskObjPrivilege(pMnode, pReq->info.conn.user, pObj, PRIV_CM_DROP);
  if (code != TSDB_CODE_SUCCESS) {
    mError("user:%s has no privilege on xnode task:%d", pReq->info.conn.user, pObj->id);
    goto _OVER;
  }

  write.task = pObj;
  TAOS_CHECK_GOTO(mndProposeXnodeTask(pMnode, pObj, "drop", &write.proposal), NULL, _OVER);
  TAOS_CHECK_GOTO(mndRunXnodeWrite(pMnode, mndWriteXnodeTaskDrop, &write), NULL, _OVER);

_OVER:
  // Delivery failures leave the committed deleting intent for controller reconciliation.
  if (code != 0 && code != TSDB_CODE_ACTION_IN_PROGRESS) {
    mError("xnode task:%d, failed to drop since %s", dropReq.id, tstrerror(code));
  }
  mndReleaseXnodeTask(pMnode, pObj);
  tFreeSMDropXnodeTaskReq(&dropReq);
  TAOS_RETURN(code);
}
int32_t mndSetXnodeBlobColumn(SColumnInfoData *pColInfo, int32_t row, const char *data, int32_t storedLen) {
  if (data == NULL || storedLen <= 0) {
    colDataSetNULL(pColInfo, row);
    return 0;
  }

  int32_t contentLen = storedLen - 1;
  while (contentLen > 0 && data[contentLen - 1] == '\0') {
    --contentLen;
  }

  return varColSetVarData(pColInfo, row, data, contentLen, false);
}

static int32_t mndXnodeProtectionError(void) { return TSDB_CODE_MND_XNODE_DSN_PROTECTION_FAILED; }

#define XNODE_SHOW_MASK_VALUE     "******"
#define XNODE_SHOW_MASK_VALUE_LEN 6
// The hand-rolled JSON scanner below replaced the cJSON document parse and must
// keep the same nesting bound the DOM parser used to enforce (CJSON_NESTING_LIMIT).
#define XNODE_SHOW_JSON_MAX_DEPTH 1000

static int32_t mndXnodeHexValue(char c) {
  if (c >= '0' && c <= '9') return c - '0';
  if (c >= 'a' && c <= 'f') return c - 'a' + 10;
  if (c >= 'A' && c <= 'F') return c - 'A' + 10;
  return -1;
}

static bool mndXnodeUtf8Valid(const char *value, int32_t len) {
  if (value == NULL || len < 0) return false;
  for (int32_t i = 0; i < len;) {
    const uint8_t first = (uint8_t)value[i++];
    if (first <= 0x7f) continue;
    int32_t extra = 0;
    uint32_t codepoint = 0;
    if (first >= 0xc2 && first <= 0xdf) {
      extra = 1;
      codepoint = first & 0x1f;
    } else if (first >= 0xe0 && first <= 0xef) {
      extra = 2;
      codepoint = first & 0x0f;
    } else if (first >= 0xf0 && first <= 0xf4) {
      extra = 3;
      codepoint = first & 0x07;
    } else {
      return false;
    }
    if (len - i < extra) return false;
    for (int32_t j = 0; j < extra; ++j) {
      const uint8_t next = (uint8_t)value[i++];
      if ((next & 0xc0) != 0x80) return false;
      codepoint = (codepoint << 6) | (next & 0x3f);
    }
    if ((extra == 1 && codepoint < 0x80) || (extra == 2 && codepoint < 0x800) ||
        (extra == 3 && codepoint < 0x10000) || codepoint > 0x10ffff ||
        (codepoint >= 0xd800 && codepoint <= 0xdfff)) {
      return false;
    }
  }
  return true;
}

// Lenient percent decoding mirroring the connector DSN parser (mdsn): `%`
// decodes only when followed by two ASCII hex characters, otherwise it is
// copied as a literal byte. An invalid sequence therefore still contains a
// literal `%` and can never decode to the six-star control marker.
static int32_t mndXnodePercentDecode(const char *value, int32_t len, char **decoded, int32_t *decodedLen) {
  if (value == NULL || len < 0 || decoded == NULL || decodedLen == NULL || *decoded != NULL) {
    return mndXnodeProtectionError();
  }
  *decodedLen = 0;
  char *out = taosMemoryMalloc((size_t)len + 1);
  if (out == NULL) return mndXnodeProtectionError();
  int32_t outLen = 0;
  for (int32_t i = 0; i < len; ++i) {
    if (value[i] == '%' && i + 2 < len && mndXnodeHexValue(value[i + 1]) >= 0 &&
        mndXnodeHexValue(value[i + 2]) >= 0) {
      out[outLen++] = (char)((mndXnodeHexValue(value[i + 1]) << 4) | mndXnodeHexValue(value[i + 2]));
      i += 2;
    } else {
      out[outLen++] = value[i];
    }
  }
  for (int32_t i = 0; i < outLen; ++i) {
    if ((unsigned char)out[i] == 0) {
      taosMemoryFree(out);
      return mndXnodeProtectionError();
    }
  }
  out[outLen] = 0;
  *decoded = out;
  *decodedLen = outLen;
  return TSDB_CODE_SUCCESS;
}

static int32_t mndXnodeNormalizeSensitiveKey(char *key, int32_t len) {
  int32_t outLen = 0;
  for (int32_t i = 0; i < len; ++i) {
    char c = key[i];
    if (c == '_' || c == '-' || c == '.') continue;
    if (c >= 'A' && c <= 'Z') c = (char)(c - 'A' + 'a');
    key[outLen++] = c;
  }
  key[outLen] = 0;
  return outLen;
}

static bool mndXnodeSensitiveNormalizedMatch(const char *key, int32_t outLen) {
  return strstr(key, "password") != NULL || strstr(key, "passwd") != NULL || strstr(key, "privatekey") != NULL ||
         strcmp(key, "certkey") == 0 || strcmp(key, "sslclientkey") == 0 || strcmp(key, "sslkeypem") == 0 ||
         strstr(key, "secret") != NULL || strstr(key, "apikey") != NULL || strstr(key, "accessid") != NULL ||
         strstr(key, "accesskey") != NULL || strstr(key, "totpcode") != NULL || strcmp(key, "token") == 0 ||
         (outLen >= 5 && strcmp(key + outLen - 5, "token") == 0);
}

static bool mndXnodeSensitiveKey(char *key, int32_t len) {
  return mndXnodeSensitiveNormalizedMatch(key, mndXnodeNormalizeSensitiveKey(key, len));
}

static int32_t mndXnodeMaskDsnInternal(const char *dsn, int32_t dsnLen, char **masked, int32_t *maskedLen) {
  if (dsn == NULL || dsnLen < 0 || masked == NULL || maskedLen == NULL || *masked != NULL) {
    return mndXnodeProtectionError();
  }
  *maskedLen = 0;
  if (!mndXnodeUtf8Valid(dsn, dsnLen)) return mndXnodeProtectionError();
  for (int32_t i = 0; i < dsnLen; ++i) {
    if ((unsigned char)dsn[i] == 0) return mndXnodeProtectionError();
  }

  // The masker mirrors the connector DSN parser (mdsn): there is no fragment
  // concept ('#' is an ordinary data byte), a URL-form DSN (with "://") starts
  // its query at the LAST '?', and a path-like DSN (e.g. csv:/path?x=1) starts
  // it at the FIRST '?'. The query region runs to the end of the DSN.
  int32_t replacements = 0;
  int32_t firstQuestion = -1;
  int32_t lastQuestion = -1;
  for (int32_t i = 0; i < dsnLen; ++i) {
    if (dsn[i] == '?') {
      if (firstQuestion < 0) firstQuestion = i;
      lastQuestion = i;
    }
  }

  int32_t schemeEnd = -1;
  for (int32_t i = 0; i + 2 < dsnLen; ++i) {
    if (dsn[i] == '/' || dsn[i] == '?') break;
    if (dsn[i] == ':' && dsn[i + 1] == '/' && dsn[i + 2] == '/') {
      schemeEnd = i + 3;
      break;
    }
  }
  int32_t queryPos = schemeEnd >= 0 ? lastQuestion : firstQuestion;
  if (schemeEnd >= 0) {
    int32_t authorityEnd = dsnLen;
    for (int32_t i = schemeEnd; i < dsnLen; ++i) {
      if (dsn[i] == '/') {
        authorityEnd = i;
        break;
      }
    }
    if (queryPos >= 0 && queryPos < authorityEnd) authorityEnd = queryPos;
    // The last '@' separates userinfo from host, matching the taosx DSN parser,
    // so passwords containing '@' remain maskable. Authority shape alone never
    // fails closed, matching the write path: an empty authority or an empty
    // userinfo carries no password slot and passes through, and an empty host
    // does not exclude the slot.
    int32_t at = -1;
    for (int32_t i = schemeEnd; i < authorityEnd; ++i) {
      if (dsn[i] == '@') {
        at = i;
      }
    }
    if (at > schemeEnd) {
      int32_t colon = -1;
      for (int32_t i = schemeEnd; i < at; ++i) {
        if (dsn[i] == ':') {
          colon = i;
          break;
        }
      }
      if (colon >= schemeEnd && colon < at) replacements += 1;
    }
  }

  if (queryPos >= 0) {
    int32_t pos = queryPos + 1;
    // Query parameters are separated by '&' alone; ';' is an ordinary value
    // byte (e.g. kafka sasl_password=p1;p2, OPC UA ns=3;i=1004).
    while (pos < dsnLen) {
      int32_t end = pos;
      while (end < dsnLen && dsn[end] != '&') ++end;
      int32_t equal = pos;
      while (equal < end && dsn[equal] != '=') ++equal;
      char *key = NULL;
      int32_t keyLen = 0;
      int32_t code = mndXnodePercentDecode(dsn + pos, equal - pos, &key, &keyLen);
      // Decoding is lenient: an invalid `%` sequence stays as literal bytes
      // and the key is classified as-is. A key that still cannot be decoded
      // (decoded NUL) cannot be classified; mask its value conservatively
      // instead of failing the whole DSN.
      bool sensitive = equal < end && (code != TSDB_CODE_SUCCESS || mndXnodeSensitiveKey(key, keyLen));
      taosMemoryFree(key);
      if (sensitive) replacements += 1;
      pos = end + 1;
    }
  }

  int64_t outputLen = (int64_t)dsnLen + (int64_t)replacements * XNODE_SHOW_MASK_VALUE_LEN;
  if (outputLen > INT32_MAX) return mndXnodeProtectionError();
  char *out = taosMemoryMalloc((size_t)outputLen + 1);
  if (out == NULL) return mndXnodeProtectionError();
  int32_t outPos = 0;
  int32_t pos = 0;
  while (pos < dsnLen) {
    if (schemeEnd >= 0 && pos == schemeEnd) {
      int32_t authorityEnd = dsnLen;
      for (int32_t i = schemeEnd; i < dsnLen; ++i) {
        if (dsn[i] == '/') {
          authorityEnd = i;
          break;
        }
      }
      if (queryPos >= 0 && queryPos < authorityEnd) authorityEnd = queryPos;
      int32_t at = -1;
      for (int32_t i = schemeEnd; i < authorityEnd; ++i) if (dsn[i] == '@') at = i;
      if (at > schemeEnd) {
        int32_t colon = -1;
        for (int32_t i = schemeEnd; i < at; ++i) {
          if (dsn[i] == ':') {
            colon = i;
            break;
          }
        }
        if (colon >= schemeEnd && colon < at) {
          memcpy(out + outPos, dsn + pos, (size_t)(colon + 1 - pos));
          outPos += colon + 1 - pos;
          memcpy(out + outPos, XNODE_SHOW_MASK_VALUE, XNODE_SHOW_MASK_VALUE_LEN);
          outPos += XNODE_SHOW_MASK_VALUE_LEN;
          pos = at;
          continue;
        }
      }
    }
    if (queryPos >= 0 && pos == queryPos + 1) {
      int32_t q = pos;
      while (q < dsnLen) {
        int32_t itemEnd = q;
        while (itemEnd < dsnLen && dsn[itemEnd] != '&') ++itemEnd;
        int32_t equal = q;
        while (equal < itemEnd && dsn[equal] != '=') ++equal;
        char *key = NULL;
        int32_t keyLen = 0;
        int32_t code = mndXnodePercentDecode(dsn + q, equal - q, &key, &keyLen);
        bool sensitive = equal < itemEnd && (code != TSDB_CODE_SUCCESS || mndXnodeSensitiveKey(key, keyLen));
        taosMemoryFree(key);
        int32_t valueStart = equal < itemEnd ? equal + 1 : itemEnd;
        memcpy(out + outPos, dsn + q, (size_t)(valueStart - q));
        outPos += valueStart - q;
        if (sensitive) {
          memcpy(out + outPos, XNODE_SHOW_MASK_VALUE, XNODE_SHOW_MASK_VALUE_LEN);
          outPos += XNODE_SHOW_MASK_VALUE_LEN;
        } else {
          memcpy(out + outPos, dsn + valueStart, (size_t)(itemEnd - valueStart));
          outPos += itemEnd - valueStart;
        }
        if (itemEnd < dsnLen) out[outPos++] = dsn[itemEnd];
        q = itemEnd + 1;
      }
      pos = dsnLen;
      continue;
    }
    out[outPos++] = dsn[pos++];
  }
  out[outPos] = 0;
  *masked = out;
  *maskedLen = outPos;
  return TSDB_CODE_SUCCESS;
}

int32_t mndXnodeMaskDsnForShow(const char *dsn, int32_t dsnLen, char **masked, int32_t *maskedLen) {
  return mndXnodeMaskDsnInternal(dsn, dsnLen, masked, maskedLen);
}

int32_t mndXnodeResolveShowMode(int32_t protection, int8_t requestMode, int8_t *effectiveMode) {
  if (effectiveMode == NULL || (requestMode != XNODE_DSN_OUTPUT_DEFAULT && requestMode != XNODE_DSN_OUTPUT_ENCRYPTED)) {
    return mndXnodeProtectionError();
  }
  if (protection == 0) {
    // With protection disabled, even an explicit WITH ENCRYPTED request is
    // intentionally downgraded to plaintext and reported as success.
    *effectiveMode = XNODE_SHOW_OUTPUT_PLAINTEXT;
#if defined(WINDOWS) && !defined(TD_ENTERPRISE)
  } else {
    return TSDB_CODE_NOT_SUPPORTED_IN_WINDOWS;
#else
  } else {
    *effectiveMode = requestMode == XNODE_DSN_OUTPUT_ENCRYPTED ? XNODE_SHOW_OUTPUT_ENCRYPTED : XNODE_SHOW_OUTPUT_MASKED;
#endif
  }
  return TSDB_CODE_SUCCESS;
}

bool mndXnodeShowFilterMatches(int8_t filterType, int64_t filterValue, int32_t taskId, int32_t jobTaskId) {
  if (filterType == XNODE_RETRIEVE_FILTER_NONE) return filterValue == 0;
  if (filterValue < 0 || filterValue > INT32_MAX) return false;
  if (filterType == XNODE_RETRIEVE_FILTER_ID_EQ) return taskId == (int32_t)filterValue;
  if (filterType == XNODE_RETRIEVE_FILTER_TASK_ID_EQ) return jobTaskId == (int32_t)filterValue;
  return false;
}

typedef struct {
  int32_t start;
  int32_t end;
  bool    present;
} SXnodeJsonSpan;

static int32_t mndXnodeSkipJsonString(const char *input, int32_t len, int32_t *pos) {
  if (*pos >= len || input[*pos] != '"') return mndXnodeProtectionError();
  ++(*pos);
  while (*pos < len) {
    unsigned char c = (unsigned char)input[*pos];
    if (c == '"') {
      ++(*pos);
      return TSDB_CODE_SUCCESS;
    }
    if (c < 0x20) return mndXnodeProtectionError();
    if (c == '\\') {
      ++(*pos);
      if (*pos >= len) return mndXnodeProtectionError();
      c = (unsigned char)input[(*pos)++];
      if (c == 'u') {
        if (len - *pos < 4) return mndXnodeProtectionError();
        for (int32_t i = 0; i < 4; ++i) {
          if (mndXnodeHexValue(input[*pos + i]) < 0) return mndXnodeProtectionError();
        }
        if (input[*pos] == '0' && input[*pos + 1] == '0' && input[*pos + 2] == '0' && input[*pos + 3] == '0') {
          return mndXnodeProtectionError();
        }
        *pos += 4;
      } else if (c != '"' && c != '\\' && c != '/' && c != 'b' && c != 'f' && c != 'n' && c != 'r' && c != 't') {
        return mndXnodeProtectionError();
      }
    } else {
      ++(*pos);
    }
  }
  return mndXnodeProtectionError();
}

static void mndXnodeSkipJsonWhitespace(const char *input, int32_t len, int32_t *pos) {
  while (*pos < len &&
         (input[*pos] == ' ' || input[*pos] == '\t' || input[*pos] == '\r' || input[*pos] == '\n')) {
    ++(*pos);
  }
}

// Bare scalars must be strict RFC 8259 literals (true, false, null, or
// -?(0|[1-9]\d*)(\.\d+)?([eE][+-]?\d+)?); the removed cJSON document parse used
// to provide this strictness, so the scanner now enforces it itself.
static int32_t mndXnodeSkipJsonLiteral(const char *input, int32_t len, int32_t *pos) {
  const int32_t start = *pos;
  const char    c = input[start];
  if (c == 't' || c == 'f' || c == 'n') {
    const char   *word = c == 't' ? "true" : c == 'f' ? "false" : "null";
    const int32_t wordLen = c == 'f' ? 5 : 4;
    if (len - start < wordLen || memcmp(input + start, word, (size_t)wordLen) != 0) {
      return mndXnodeProtectionError();
    }
    *pos = start + wordLen;
    return TSDB_CODE_SUCCESS;
  }
  int32_t p = start;
  if (input[p] == '-') ++p;
  if (p >= len) return mndXnodeProtectionError();
  if (input[p] == '0') {
    ++p;
  } else if (input[p] >= '1' && input[p] <= '9') {
    while (p < len && input[p] >= '0' && input[p] <= '9') ++p;
  } else {
    return mndXnodeProtectionError();
  }
  if (p < len && input[p] == '.') {
    ++p;
    if (p >= len || input[p] < '0' || input[p] > '9') return mndXnodeProtectionError();
    while (p < len && input[p] >= '0' && input[p] <= '9') ++p;
  }
  if (p < len && (input[p] == 'e' || input[p] == 'E')) {
    ++p;
    if (p < len && (input[p] == '+' || input[p] == '-')) ++p;
    if (p >= len || input[p] < '0' || input[p] > '9') return mndXnodeProtectionError();
    while (p < len && input[p] >= '0' && input[p] <= '9') ++p;
  }
  *pos = p;
  return TSDB_CODE_SUCCESS;
}

typedef struct SXnodeJsonField {
  const char             *name;
  struct SXnodeJsonField *members;
  SXnodeJsonSpan          span;
} SXnodeJsonField;

static int32_t mndXnodeScanJsonValue(const char *input, int32_t len, int32_t *pos, int32_t depth,
                                     SXnodeJsonField *fields) {
  if (depth > XNODE_SHOW_JSON_MAX_DEPTH) return mndXnodeProtectionError();
  if (*pos >= len) return mndXnodeProtectionError();
  if (input[*pos] == '"') return mndXnodeSkipJsonString(input, len, pos);
  if (input[*pos] == '{' || input[*pos] == '[') {
    const char open = input[(*pos)++];
    const char close = open == '{' ? '}' : ']';
    bool first = true;
    while (true) {
      mndXnodeSkipJsonWhitespace(input, len, pos);
      if (*pos >= len) return mndXnodeProtectionError();
      if (input[*pos] == close) {
        ++(*pos);
        return TSDB_CODE_SUCCESS;
      }
      if (!first) {
        if (input[(*pos)++] != ',') return mndXnodeProtectionError();
        mndXnodeSkipJsonWhitespace(input, len, pos);
      }
      SXnodeJsonField *field = NULL;
      if (open == '{') {
        int32_t keyStart = *pos;
        if (mndXnodeSkipJsonString(input, len, pos) != TSDB_CODE_SUCCESS) return mndXnodeProtectionError();
        if (fields != NULL) {
          cJSON *key = cJSON_ParseWithLength(input + keyStart, *pos - keyStart);
          if (key == NULL) return mndXnodeProtectionError();
          for (SXnodeJsonField *entry = fields; entry->name != NULL; ++entry) {
            if (strcmp(key->valuestring, entry->name) == 0) {
              field = entry;
              break;
            }
          }
          cJSON_Delete(key);
          if (field != NULL && field->span.present) return mndXnodeProtectionError();
        }
        mndXnodeSkipJsonWhitespace(input, len, pos);
        if (*pos >= len || input[(*pos)++] != ':') return mndXnodeProtectionError();
        mndXnodeSkipJsonWhitespace(input, len, pos);
      }
      int32_t start = *pos;
      if (mndXnodeScanJsonValue(input, len, pos, depth + 1, field != NULL ? field->members : NULL) != 0) {
        return mndXnodeProtectionError();
      }
      if (field != NULL) field->span = (SXnodeJsonSpan){.start = start, .end = *pos, .present = true};
      first = false;
    }
  }
  return mndXnodeSkipJsonLiteral(input, len, pos);
}

static int32_t mndXnodeSkipJsonValue(const char *input, int32_t len, int32_t *pos, int32_t depth) {
  return mndXnodeScanJsonValue(input, len, pos, depth, NULL);
}

static int32_t mndXnodeFindJobConfigSpans(const char *config, int32_t configLen, SXnodeJsonSpan *from,
                                          SXnodeJsonSpan *to) {
  int32_t pos = 0;
  mndXnodeSkipJsonWhitespace(config, configLen, &pos);
  if (pos >= configLen || config[pos++] != '{') return mndXnodeProtectionError();
  bool first = true;
  while (true) {
    mndXnodeSkipJsonWhitespace(config, configLen, &pos);
    if (pos >= configLen) return mndXnodeProtectionError();
    if (config[pos] == '}') {
      ++pos;
      break;
    }
    if (!first) {
      if (config[pos++] != ',') return mndXnodeProtectionError();
      mndXnodeSkipJsonWhitespace(config, configLen, &pos);
    }
    int32_t keyStart = pos;
    if (mndXnodeSkipJsonString(config, configLen, &pos) != TSDB_CODE_SUCCESS) return mndXnodeProtectionError();
    int32_t keyEnd = pos;
    for (int32_t i = keyStart + 1; i + 1 < keyEnd; ++i) {
      if (config[i] == '\\') return mndXnodeProtectionError();
    }
    mndXnodeSkipJsonWhitespace(config, configLen, &pos);
    if (pos >= configLen || config[pos++] != ':') {
      return mndXnodeProtectionError();
    }
    mndXnodeSkipJsonWhitespace(config, configLen, &pos);
    const int32_t keyLen = keyEnd - keyStart - 2;
    bool          isFrom = keyLen == 4 && memcmp(config + keyStart + 1, "from", 4) == 0;
    bool          isTo = keyLen == 2 && memcmp(config + keyStart + 1, "to", 2) == 0;
    int32_t valueStart = pos;
    if (mndXnodeSkipJsonValue(config, configLen, &pos, 1) != TSDB_CODE_SUCCESS) return mndXnodeProtectionError();
    if (isFrom || isTo) {
      if (config[valueStart] != '"') return mndXnodeProtectionError();
      SXnodeJsonSpan *span = isFrom ? from : to;
      if (span->present) return mndXnodeProtectionError();
      span->start = valueStart;
      span->end = pos;
      span->present = true;
    }
    first = false;
  }
  mndXnodeSkipJsonWhitespace(config, configLen, &pos);
  return pos == configLen ? TSDB_CODE_SUCCESS : mndXnodeProtectionError();
}

static int32_t mndXnodeDecodeJsonString(const char *raw, int32_t rawLen, char **decoded, int32_t *decodedLen) {
  if (decoded == NULL || decodedLen == NULL || *decoded != NULL || raw == NULL || rawLen <= 1) {
    return mndXnodeProtectionError();
  }
  *decodedLen = 0;
  for (int32_t i = 0; i < rawLen; ++i) {
    if ((unsigned char)raw[i] == 0) return mndXnodeProtectionError();
    if (raw[i] == '\\' && i + 5 < rawLen && raw[i + 1] == 'u' && raw[i + 2] == '0' && raw[i + 3] == '0' &&
        raw[i + 4] == '0' && raw[i + 5] == '0') {
      int32_t precedingSlashes = 0;
      for (int32_t j = i - 1; j >= 0 && raw[j] == '\\'; --j) ++precedingSlashes;
      if ((precedingSlashes & 1) == 0) return mndXnodeProtectionError();
    }
  }
  cJSON *value = cJSON_ParseWithLength(raw, rawLen);
  if (value == NULL || !cJSON_IsString(value) || value->valuestring == NULL) {
    if (value != NULL) cJSON_Delete(value);
    return mndXnodeProtectionError();
  }
  int32_t len = (int32_t)strlen(value->valuestring);
  char *copy = taosMemoryMalloc((size_t)len + 1);
  if (copy == NULL) {
    cJSON_Delete(value);
    return mndXnodeProtectionError();
  }
  memcpy(copy, value->valuestring, (size_t)len);
  copy[len] = 0;
  cJSON_Delete(value);
  *decoded = copy;
  *decodedLen = len;
  return TSDB_CODE_SUCCESS;
}

static int32_t mndXnodeJsonEscape(const char *value, int32_t valueLen, char **escaped, int32_t *escapedLen) {
  int64_t capacity = (int64_t)valueLen * 6 + 1;
  if (capacity > INT32_MAX || escaped == NULL || escapedLen == NULL || *escaped != NULL) {
    return mndXnodeProtectionError();
  }
  char *out = taosMemoryMalloc((size_t)capacity);
  if (out == NULL) return mndXnodeProtectionError();
  int32_t pos = 0;
  for (int32_t i = 0; i < valueLen; ++i) {
    unsigned char c = (unsigned char)value[i];
    if (c == '"' || c == '\\') {
      out[pos++] = '\\';
      out[pos++] = (char)c;
    } else if (c == '\b' || c == '\f' || c == '\n' || c == '\r' || c == '\t') {
      out[pos++] = '\\';
      out[pos++] = c == '\b' ? 'b' : c == '\f' ? 'f' : c == '\n' ? 'n' : c == '\r' ? 'r' : 't';
    } else if (c < 0x20) {
      static const char hex[] = "0123456789abcdef";
      out[pos++] = '\\';
      out[pos++] = 'u';
      out[pos++] = '0';
      out[pos++] = '0';
      out[pos++] = hex[c >> 4];
      out[pos++] = hex[c & 0xf];
    } else {
      out[pos++] = (char)c;
    }
  }
  out[pos] = 0;
  *escaped = out;
  *escapedLen = pos;
  return TSDB_CODE_SUCCESS;
}

static int32_t mndXnodeJsonQuote(const char *value, int32_t valueLen, char **quoted, int32_t *quotedLen) {
  if (quoted == NULL || quotedLen == NULL || *quoted != NULL || value == NULL || valueLen < 0) {
    return mndXnodeProtectionError();
  }
  *quotedLen = 0;
  if (valueLen > INT32_MAX - 3) return mndXnodeProtectionError();

  char *out = taosMemoryMalloc((size_t)valueLen + 3);
  if (out == NULL) return mndXnodeProtectionError();
  out[0] = '"';
  if (valueLen > 0) memcpy(out + 1, value, (size_t)valueLen);
  out[valueLen + 1] = '"';
  out[valueLen + 2] = 0;
  *quoted = out;
  *quotedLen = valueLen + 2;
  return TSDB_CODE_SUCCESS;
}

static int32_t mndXnodeEncryptDsnForShow(SShowObj *pShow, const char *dsn, int32_t dsnLen, uint32_t maxPlainLen,
                                         char **encoded, int32_t *encodedLen) {
#if defined(WINDOWS) && !defined(TD_ENTERPRISE)
  (void)pShow;
  (void)dsn;
  (void)dsnLen;
  (void)maxPlainLen;
  if (encoded != NULL) *encoded = NULL;
  if (encodedLen != NULL) *encodedLen = 0;
  return mndXnodeProtectionError();
#else
  if (pShow == NULL || encoded == NULL || encodedLen == NULL || *encoded != NULL || dsn == NULL || dsnLen < 0) {
    return mndXnodeProtectionError();
  }
  *encodedLen = 0;
  if (pShow->pXnodeBatch == NULL) {
    const SEnvelopePublicKey *key = taosGetXnodeDsnPublicKey();
    SEnvelopeBatch           *batch = NULL;
    if (key == NULL || envelopeBatchBegin(key, &batch) != ENVELOPE_CRYPTO_SUCCESS) {
      return mndXnodeProtectionError();
    }
    if (pShow->pXnodeBatch != NULL) {
      // A concurrent retrieve on the same show object began a batch first: free
      // this duplicate instead of overwriting the live batch, which would leak
      // its key material. (Concurrent retrieves of one show object race exactly
      // like the pre-existing SShowObj.pIter access; that class is not new.)
      (void)envelopeBatchAbort(&batch);
    } else {
      pShow->pXnodeBatch = batch;
    }
  }
  uint32_t length = 0;
  int32_t code = envelopeBatchEncryptField((SEnvelopeBatch *)pShow->pXnodeBatch, (const uint8_t *)dsn,
                                           (uint32_t)dsnLen, maxPlainLen, encoded, &length);
  if (code != ENVELOPE_CRYPTO_SUCCESS) return mndXnodeProtectionError();
  *encodedLen = (int32_t)length;
  return TSDB_CODE_SUCCESS;
#endif
}

// When xnodeDsnProtection=1, the mnode->xnoded HTTP control channel carries
// ciphertext: each non-NULL DSN string is replaced in place with its V1
// envelope, encrypted under one request-level batch with the shared public
// key, so xnoded marks the fields Encrypted and re-encrypts them on the
// outbound RPC. Protection=0 passes the strings through unchanged. Any
// failure is fail-closed: the originals are left untouched and the caller
// must abort the request without sending it.
int32_t mndXnodeProtectHttpTaskDsns(char **fromDsn, char **toDsn) {
#if defined(WINDOWS) && !defined(TD_ENTERPRISE)
  if (tsXnodeDsnProtection != 0) return mndXnodeProtectionError();
  return TSDB_CODE_SUCCESS;
#else
  if (tsXnodeDsnProtection == 0) return TSDB_CODE_SUCCESS;
  if (fromDsn == NULL || toDsn == NULL) return mndXnodeProtectionError();
  if (*fromDsn == NULL && *toDsn == NULL) return TSDB_CODE_SUCCESS;

  const SEnvelopePublicKey *key = taosGetXnodeDsnPublicKey();
  SEnvelopeBatch           *batch = NULL;
  if (key == NULL || envelopeBatchBegin(key, &batch) != ENVELOPE_CRYPTO_SUCCESS) {
    return mndXnodeProtectionError();
  }

  struct {
    char    **input;
    uint32_t  cap;
    char     *encoded;
    uint32_t  encodedLen;
  } fields[2] = {{fromDsn, TSDB_XNODE_TASK_SOURCE_LEN, NULL, 0}, {toDsn, TSDB_XNODE_TASK_SINK_LEN, NULL, 0}};

  int32_t code = TSDB_CODE_SUCCESS;
  for (int32_t i = 0; i < 2; ++i) {
    if (*fields[i].input == NULL) continue;
    if (envelopeBatchEncryptField(batch, (const uint8_t *)(*fields[i].input), (uint32_t)strlen(*fields[i].input),
                                  fields[i].cap, &fields[i].encoded, &fields[i].encodedLen) !=
        ENVELOPE_CRYPTO_SUCCESS) {
      code = mndXnodeProtectionError();
      break;
    }
  }
  if (code == TSDB_CODE_SUCCESS && envelopeBatchFinish(&batch) != ENVELOPE_CRYPTO_SUCCESS) {
    code = mndXnodeProtectionError();
  }
  (void)envelopeBatchAbort(&batch);  // no-op after a successful finish; releases the batch on failure
  if (code != TSDB_CODE_SUCCESS) {
    taosMemoryFree(fields[0].encoded);
    taosMemoryFree(fields[1].encoded);
    return code;
  }
  for (int32_t i = 0; i < 2; ++i) {
    if (fields[i].encoded == NULL) continue;
    taosMemoryFreeClear(*fields[i].input);  // wipe the plaintext copy before swapping in the envelope
    *fields[i].input = fields[i].encoded;
  }
  return TSDB_CODE_SUCCESS;
#endif
}

// Decodes one top-level from/to string span and rewrites it for the show output
// mode (masked + re-escaped, or envelope-encrypted). Failures are logged with the
// show id and the failing stage; the config content itself is never logged.
static int32_t mndXnodeProjectConfigDsnValue(SShowObj *pShow, const char *name, const char *raw, int32_t rawLen,
                                             char **replacement, int32_t *replacementLen) {
  const char *stage = "decode";
  char       *decoded = NULL;
  int32_t     decodedLen = 0;
  int32_t     code = mndXnodeDecodeJsonString(raw, rawLen, &decoded, &decodedLen);
  if (code == TSDB_CODE_SUCCESS && pShow->xnodeOutputMode == XNODE_SHOW_OUTPUT_MASKED) {
    stage = "mask";
    char   *masked = NULL;
    int32_t maskedLen = 0;
    code = mndXnodeMaskDsnInternal(decoded, decodedLen, &masked, &maskedLen);
    if (code == TSDB_CODE_SUCCESS) {
      stage = "escape";
      char   *escaped = NULL;
      int32_t escapedLen = 0;
      code = mndXnodeJsonEscape(masked, maskedLen, &escaped, &escapedLen);
      if (code == TSDB_CODE_SUCCESS) {
        stage = "quote";
        code = mndXnodeJsonQuote(escaped, escapedLen, replacement, replacementLen);
      }
      taosMemoryFree(escaped);
    }
    taosMemoryFree(masked);
  } else if (code == TSDB_CODE_SUCCESS) {
    stage = "encrypt";
    char   *encrypted = NULL;
    int32_t encryptedLen = 0;
    code = mndXnodeEncryptDsnForShow(pShow, decoded, decodedLen, TSDB_XNODE_TASK_JOB_CONFIG_MAX_LEN, &encrypted,
                                     &encryptedLen);
    if (code == TSDB_CODE_SUCCESS) {
      stage = "quote";
      code = mndXnodeJsonQuote(encrypted, encryptedLen, replacement, replacementLen);
    }
    taosMemoryFree(encrypted);
  }
  taosMemoryFree(decoded);
  if (code != TSDB_CODE_SUCCESS) {
    mError("show:0x%" PRIx64 ", xnode job config protection failed at %s-%s, code:%s", pShow->id, name, stage,
           tstrerror(code));
  }
  return code;
}

int32_t mndXnodeProjectJobConfigForShow(SShowObj *pShow, const char *config, int32_t configLen, char **projected,
                                        int32_t *projectedLen) {
  if (pShow == NULL || configLen < 0 || projected == NULL || projectedLen == NULL || *projected != NULL ||
      (config == NULL && configLen != 0)) {
    return mndXnodeProtectionError();
  }
  *projectedLen = 0;
  int32_t contentLen = configLen;
  if (pShow->xnodeOutputMode != XNODE_SHOW_OUTPUT_PLAINTEXT && pShow->xnodeOutputMode != XNODE_SHOW_OUTPUT_MASKED &&
      pShow->xnodeOutputMode != XNODE_SHOW_OUTPUT_ENCRYPTED) {
    return mndXnodeProtectionError();
  }
  if (config == NULL) {
    return pShow->xnodeOutputMode == XNODE_SHOW_OUTPUT_PLAINTEXT ? TSDB_CODE_SUCCESS : mndXnodeProtectionError();
  }
  while (contentLen > 0 && config[contentLen - 1] == '\0') --contentLen;
  if (pShow->xnodeOutputMode == XNODE_SHOW_OUTPUT_PLAINTEXT) {
    // An empty payload is only a valid BLOB in PLAINTEXT mode; protected modes
    // fail closed below because an empty payload is not a valid JSON object.
    char *copy = taosMemoryMalloc((size_t)contentLen + 1);
    if (copy == NULL) return mndXnodeProtectionError();
    if (contentLen > 0) memcpy(copy, config, (size_t)contentLen);
    copy[contentLen] = 0;
    *projected = copy;
    *projectedLen = contentLen;
    return TSDB_CODE_SUCCESS;
  }

  const char   *stage = "size";
  int32_t       code = TSDB_CODE_SUCCESS;
  SXnodeJsonSpan from = {0};
  SXnodeJsonSpan to = {0};
  char         *fromReplacement = NULL;
  char         *toReplacement = NULL;
  int32_t       fromReplacementLen = 0;
  int32_t       toReplacementLen = 0;

  if (contentLen > TSDB_XNODE_TASK_JOB_CONFIG_MAX_LEN) goto _err;
  stage = "content";
  for (int32_t i = 0; i < contentLen; ++i) {
    if ((unsigned char)config[i] == 0) goto _err;
  }
  if (!mndXnodeUtf8Valid(config, contentLen)) goto _err;
  stage = "schema";
  code = mndXnodeFindJobConfigSpans(config, contentLen, &from, &to);
  if (code != TSDB_CODE_SUCCESS) goto _err;
  if (from.present) {
    code = mndXnodeProjectConfigDsnValue(pShow, "from", config + from.start, from.end - from.start, &fromReplacement,
                                         &fromReplacementLen);
    if (code != TSDB_CODE_SUCCESS) goto _err_logged;
  }
  if (to.present) {
    code = mndXnodeProjectConfigDsnValue(pShow, "to", config + to.start, to.end - to.start, &toReplacement,
                                         &toReplacementLen);
    if (code != TSDB_CODE_SUCCESS) goto _err_logged;
  }

  stage = "assemble";
  {
    int64_t resultLen = contentLen;
    if (from.present) resultLen += fromReplacementLen - (from.end - from.start);
    if (to.present) resultLen += toReplacementLen - (to.end - to.start);
    if (resultLen < 0 || resultLen > TSDB_XNODE_TASK_JOB_CONFIG_SHOW_MAX_LEN || resultLen > INT32_MAX) goto _err;
    char *out = taosMemoryMalloc((size_t)resultLen + 1);
    if (out == NULL) {
      code = TSDB_CODE_OUT_OF_MEMORY;
      goto _err;
    }
    int32_t outPos = 0;
    int32_t inputPos = 0;
    SXnodeJsonSpan spans[2] = {from, to};
    char   *replacements[2] = {fromReplacement, toReplacement};
    int32_t replacementLens[2] = {fromReplacementLen, toReplacementLen};
    if (spans[0].present && spans[1].present && spans[1].start < spans[0].start) {
      SXnodeJsonSpan span = spans[0];
      spans[0] = spans[1];
      spans[1] = span;
      char *replacement = replacements[0];
      replacements[0] = replacements[1];
      replacements[1] = replacement;
      int32_t replacementLen = replacementLens[0];
      replacementLens[0] = replacementLens[1];
      replacementLens[1] = replacementLen;
    }
    for (int32_t i = 0; i < 2; ++i) {
      if (!spans[i].present) continue;
      memcpy(out + outPos, config + inputPos, (size_t)(spans[i].start - inputPos));
      outPos += spans[i].start - inputPos;
      memcpy(out + outPos, replacements[i], (size_t)replacementLens[i]);
      outPos += replacementLens[i];
      inputPos = spans[i].end;
    }
    memcpy(out + outPos, config + inputPos, (size_t)(contentLen - inputPos));
    outPos += contentLen - inputPos;
    out[outPos] = 0;
    taosMemoryFree(fromReplacement);
    taosMemoryFree(toReplacement);
    *projected = out;
    *projectedLen = outPos;
    return TSDB_CODE_SUCCESS;
  }

_err:
  if (code == TSDB_CODE_SUCCESS) code = mndXnodeProtectionError();
  mError("show:0x%" PRIx64 ", failed to project xnode job config at %s, code:%s", pShow->id, stage, tstrerror(code));
_err_logged:
  taosMemoryFree(fromReplacement);
  taosMemoryFree(toReplacement);
  return mndXnodeProtectionError();
}

void mndXnodeCleanupShowProtection(SShowObj *pShow) {
  if (pShow == NULL || pShow->pXnodeBatch == NULL) return;
#if !defined(WINDOWS) || defined(TD_ENTERPRISE)
  (void)envelopeBatchAbort((SEnvelopeBatch **)&pShow->pXnodeBatch);
#else
  pShow->pXnodeBatch = NULL;
#endif
}

int32_t mndXnodeFinishShowProtection(SShowObj *pShow) {
  if (pShow == NULL) return mndXnodeProtectionError();
  if (pShow->pXnodeBatch == NULL) return TSDB_CODE_SUCCESS;
#if !defined(WINDOWS) || defined(TD_ENTERPRISE)
  return envelopeBatchFinish((SEnvelopeBatch **)&pShow->pXnodeBatch) == ENVELOPE_CRYPTO_SUCCESS
             ? TSDB_CODE_SUCCESS
             : mndXnodeProtectionError();
#else
  return mndXnodeProtectionError();
#endif
}

static int32_t mndXnodeSetDsnShowColumn(SShowObj *pShow, SColumnInfoData *pColInfo, int32_t row, const char *dsn,
                                        int32_t dsnLen, uint32_t maxPlainLen) {
  if (dsn == NULL || dsnLen < 0 || pShow == NULL || pColInfo == NULL) return mndXnodeProtectionError();
  const char *stage = "copy";
  char       *output = NULL;
  int32_t     outputLen = 0;
  int32_t     code = TSDB_CODE_SUCCESS;
  if (pShow->xnodeOutputMode == XNODE_SHOW_OUTPUT_PLAINTEXT) {
    output = taosMemoryMalloc((size_t)dsnLen + 1);
    if (output == NULL) {
      code = TSDB_CODE_OUT_OF_MEMORY;
    } else {
      memcpy(output, dsn, (size_t)dsnLen);
      output[dsnLen] = 0;
      outputLen = dsnLen;
    }
  } else if (pShow->xnodeOutputMode == XNODE_SHOW_OUTPUT_MASKED) {
    stage = "mask";
    code = mndXnodeMaskDsnForShow(dsn, dsnLen, &output, &outputLen);
  } else if (pShow->xnodeOutputMode == XNODE_SHOW_OUTPUT_ENCRYPTED) {
    stage = "encrypt";
    code = mndXnodeEncryptDsnForShow(pShow, dsn, dsnLen, maxPlainLen, &output, &outputLen);
  } else {
    stage = "mode";
    code = mndXnodeProtectionError();
  }
  if (code == TSDB_CODE_SUCCESS) {
    int32_t maxLen = pColInfo->info.bytes - VARSTR_HEADER_SIZE;
    if (outputLen > maxLen) {
      stage = "length";
      code = mndXnodeProtectionError();
    }
  }
  if (code == TSDB_CODE_SUCCESS) {
    stage = "set-column";
    code = varColSetVarData(pColInfo, row, output, outputLen, false);
  }
  if (code != TSDB_CODE_SUCCESS) {
    // Log the stage and the original code before normalizing; the DSN content
    // itself must never be logged.
    mError("show:0x%" PRIx64 ", failed to set xnode dsn show column at %s, code:%s", pShow->id, stage,
           tstrerror(code));
  }
  taosMemoryFree(output);
  return code == TSDB_CODE_SUCCESS ? TSDB_CODE_SUCCESS : mndXnodeProtectionError();
}

// ---------------------------------------------------------------------------
// Six-star write semantics for CREATE/ALTER XNODE TASK/JOB.
//
// When xnodeDsnProtection=1 the mnode applies the structured six-star rules to
// the sensitive fields of candidate DSNs and Job configs. The merge runs on
// the write queue before the final object is encoded into the commit log, so
// no control six-star can reach the commit log, a connector, or the runtime
// object regardless of the client entry point. When the protection is
// disabled the merge is skipped entirely and a six-star value is stored as an
// ordinary credential. The sixStarError out-parameters carry the stable
// cross-language registry mapping (EXnodeSixStarError). The SQL-visible error
// is TSDB_CODE_MND_XNODE_DSN_PROTECTION_FAILED for every rejection except
// CONNECTION_CHANGED, which maps to TSDB_CODE_MND_XNODE_DSN_CONNECTION_CHANGED
// so clients (Explorer UI) can tell "re-enter the sensitive values" apart from
// other protection failures; neither code's message ever embeds the candidate
// DSN, the old secret, or the six-star marker itself.
// ---------------------------------------------------------------------------

static int32_t mndXnodeSixStarError(int32_t *pSixStarError, int32_t sixStarCode) {
  if (pSixStarError != NULL) *pSixStarError = sixStarCode;
  if (sixStarCode == XNODE_SIXSTAR_ERROR_CONNECTION_CHANGED) {
    return TSDB_CODE_MND_XNODE_DSN_CONNECTION_CHANGED;
  }
  return mndXnodeProtectionError();
}

static int32_t mndXnodeSixStarDupBytes(const char *src, int32_t len, char **dst, int32_t *dstLen) {
  if (src == NULL || len < 0 || dst == NULL || dstLen == NULL || *dst != NULL) return mndXnodeProtectionError();
  char *out = taosMemoryMalloc((size_t)len + 1);
  if (out == NULL) return mndXnodeProtectionError();
  if (len > 0) memcpy(out, src, (size_t)len);
  out[len] = 0;
  *dst = out;
  *dstLen = len;
  return TSDB_CODE_SUCCESS;
}

static void mndXnodeSixStarFreeSlot(SXnodeSixStarSlot *pSlot) {
  if (pSlot == NULL) return;
  taosMemoryFree(pSlot->decodedKey);
  taosMemoryFree(pSlot->normalizedKey);
  taosMemoryFree(pSlot->decodedValue);
  pSlot->decodedKey = NULL;
  pSlot->normalizedKey = NULL;
  pSlot->decodedValue = NULL;
}

void mndXnodeSixStarFreeSlots(SXnodeSixStarSlot *pSlots, int32_t numSlots) {
  if (pSlots == NULL) return;
  for (int32_t i = 0; i < numSlots; ++i) mndXnodeSixStarFreeSlot(&pSlots[i]);
  taosMemoryFree(pSlots);
}

int32_t mndXnodeSixStarScanDsn(const char *dsn, int32_t dsnLen, SXnodeSixStarSlot **ppSlots, int32_t *pNumSlots,
                               int32_t *pSixStarError) {
  if (ppSlots == NULL || pNumSlots == NULL || pSixStarError == NULL || *ppSlots != NULL) {
    return mndXnodeProtectionError();
  }
  *pNumSlots = 0;
  *pSixStarError = XNODE_SIXSTAR_ERROR_NONE;
  if (dsn == NULL || dsnLen < 0) {
    return mndXnodeSixStarError(pSixStarError, XNODE_SIXSTAR_ERROR_INPUT_TYPE_INVALID);
  }
  for (int32_t i = 0; i < dsnLen; ++i) {
    if ((unsigned char)dsn[i] == 0) {
      return mndXnodeSixStarError(pSixStarError, XNODE_SIXSTAR_ERROR_INPUT_TYPE_INVALID);
    }
  }
  if (!mndXnodeUtf8Valid(dsn, dsnLen)) {
    return mndXnodeSixStarError(pSixStarError, XNODE_SIXSTAR_ERROR_INPUT_TYPE_INVALID);
  }

  int32_t code = TSDB_CODE_SUCCESS;
  SArray  *pSlots = taosArrayInit(4, sizeof(SXnodeSixStarSlot));
  if (pSlots == NULL) return mndXnodeProtectionError();
  // Per-normalized-key occurrence counts for duplicate ordinals, so a scan with
  // k sensitive parameters stays O(k) instead of rescanning the slots array.
  SHashObj *pKeyCounts = taosHashInit(16, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), true, HASH_NO_LOCK);
  if (pKeyCounts == NULL) {
    taosArrayDestroy(pSlots);
    return mndXnodeProtectionError();
  }

  // The scanner mirrors the connector DSN parser (mdsn): there is no fragment
  // concept ('#' is an ordinary data byte), a URL-form DSN (with "://") starts
  // its query at the LAST '?', and a path-like DSN (e.g. csv:/path?x=1) starts
  // it at the FIRST '?'. The query region runs to the end of the DSN. Percent
  // decoding is lenient and happens exactly once per sensitive field (userinfo
  // password, every query key, every sensitive query value); an invalid '%'
  // sequence keeps its literal bytes and can never decode to the six-star
  // marker, and a bare '%' anywhere else (e.g. busy_threshold=30%) passes
  // through untouched.
  int32_t firstQuestion = -1;
  int32_t lastQuestion = -1;
  for (int32_t i = 0; i < dsnLen; ++i) {
    if (dsn[i] == '?') {
      if (firstQuestion < 0) firstQuestion = i;
      lastQuestion = i;
    }
  }

  int32_t schemeEnd = -1;
  for (int32_t i = 0; i + 2 < dsnLen; ++i) {
    if (dsn[i] == '/' || dsn[i] == '?') break;
    if (dsn[i] == ':' && dsn[i + 1] == '/' && dsn[i + 2] == '/') {
      schemeEnd = i + 3;
      break;
    }
  }
  int32_t queryPos = schemeEnd >= 0 ? lastQuestion : firstQuestion;
  if (schemeEnd >= 0) {
    int32_t authorityEnd = dsnLen;
    for (int32_t i = schemeEnd; i < dsnLen; ++i) {
      if (dsn[i] == '/') {
        authorityEnd = i;
        break;
      }
    }
    if (queryPos >= 0 && queryPos < authorityEnd) authorityEnd = queryPos;
    // The userinfo password span is located, not validated: it exists only when a
    // ':' precedes the last '@' of the authority (last-'@' matches the connector
    // DSN parser). Empty authority (csv/orc) or empty userinfo simply have no
    // userinfo slot; an empty host does NOT suppress the slot, so a "******"
    // there stays a control marker. The SHOW masker applies the same slot rules.
    // Structural validity is the connector's call.
    int32_t at = -1;
    for (int32_t i = schemeEnd; i < authorityEnd; ++i) {
      if (dsn[i] == '@') at = i;
    }
    if (at > schemeEnd) {
      int32_t colon = -1;
      for (int32_t i = schemeEnd; i < at; ++i) {
        if (dsn[i] == ':') {
          colon = i;
          break;
        }
      }
      if (colon >= schemeEnd && colon < at) {
        SXnodeSixStarSlot slot = {0};
        slot.role = XNODE_SIXSTAR_ROLE_USERINFO_PASSWORD;
        slot.wireKeyOff = XNODE_SIXSTAR_WIRE_KEY_NONE;
        slot.wireValueOff = colon + 1;
        slot.wireValueLen = at - colon - 1;
        code = mndXnodeSixStarDupBytes("", 0, &slot.decodedKey, &slot.decodedKeyLen);
        if (code == TSDB_CODE_SUCCESS) {
          code = mndXnodeSixStarDupBytes("", 0, &slot.normalizedKey, &slot.normalizedKeyLen);
        }
        if (code == TSDB_CODE_SUCCESS) {
          code = mndXnodePercentDecode(dsn + slot.wireValueOff, slot.wireValueLen, &slot.decodedValue,
                                       &slot.decodedValueLen);
          if (code != TSDB_CODE_SUCCESS) {
            code = mndXnodeSixStarError(pSixStarError, XNODE_SIXSTAR_ERROR_INPUT_TYPE_INVALID);
          }
        }
        if (code == TSDB_CODE_SUCCESS) {
          if (taosArrayPush(pSlots, &slot) == NULL) code = mndXnodeProtectionError();
        }
        if (code != TSDB_CODE_SUCCESS) {
          mndXnodeSixStarFreeSlot(&slot);
          goto _OVER;
        }
      }
    }
  }

  if (queryPos >= 0) {
    int32_t pos = queryPos + 1;
    // Query parameters are separated by '&' alone; ';' is an ordinary value
    // byte (e.g. kafka sasl_password=p1;p2, OPC UA ns=3;i=1004).
    while (pos < dsnLen) {
      int32_t end = pos;
      while (end < dsnLen && dsn[end] != '&') ++end;
      int32_t equal = pos;
      while (equal < end && dsn[equal] != '=') ++equal;
      char   *decodedKey = NULL;
      int32_t decodedKeyLen = 0;
      code = mndXnodePercentDecode(dsn + pos, equal - pos, &decodedKey, &decodedKeyLen);
      if (code != TSDB_CODE_SUCCESS) {
        code = mndXnodeSixStarError(pSixStarError, XNODE_SIXSTAR_ERROR_INPUT_TYPE_INVALID);
        goto _OVER;
      }
      // The decoded key is normalized in place for the sensitivity test; only a
      // sensitive hit keeps the normalized bytes and re-decodes the wire key to
      // recover decodedKey, so the common non-sensitive parameter pays a single
      // allocation.
      int32_t normalizedKeyLen = mndXnodeNormalizeSensitiveKey(decodedKey, decodedKeyLen);
      if (equal < end && mndXnodeSensitiveNormalizedMatch(decodedKey, normalizedKeyLen)) {
        char *normalizedKey = decodedKey;
        decodedKey = NULL;
        code = mndXnodePercentDecode(dsn + pos, equal - pos, &decodedKey, &decodedKeyLen);
        if (code != TSDB_CODE_SUCCESS) {
          taosMemoryFree(normalizedKey);
          code = mndXnodeSixStarError(pSixStarError, XNODE_SIXSTAR_ERROR_INPUT_TYPE_INVALID);
          goto _OVER;
        }
        SXnodeSixStarSlot slot = {0};
        slot.role = XNODE_SIXSTAR_ROLE_QUERY_SENSITIVE;
        slot.wireKeyOff = pos;
        slot.wireKeyLen = equal - pos;
        slot.wireValueOff = equal + 1;
        slot.wireValueLen = end - equal - 1;
        slot.decodedKey = decodedKey;
        slot.decodedKeyLen = decodedKeyLen;
        slot.normalizedKey = normalizedKey;
        slot.normalizedKeyLen = normalizedKeyLen;
        int32_t *pCount = taosHashGet(pKeyCounts, normalizedKey, (size_t)normalizedKeyLen);
        if (pCount != NULL) {
          slot.duplicateOrdinal = *pCount;
          ++(*pCount);
        } else {
          int32_t first = 1;
          if (taosHashPut(pKeyCounts, normalizedKey, (size_t)normalizedKeyLen, &first, sizeof(first)) != 0) {
            mndXnodeSixStarFreeSlot(&slot);
            code = mndXnodeProtectionError();
            goto _OVER;
          }
        }
        code = mndXnodePercentDecode(dsn + slot.wireValueOff, slot.wireValueLen, &slot.decodedValue,
                                     &slot.decodedValueLen);
        if (code != TSDB_CODE_SUCCESS) {
          mndXnodeSixStarFreeSlot(&slot);
          code = mndXnodeSixStarError(pSixStarError, XNODE_SIXSTAR_ERROR_INPUT_TYPE_INVALID);
          goto _OVER;
        }
        if (taosArrayPush(pSlots, &slot) == NULL) {
          mndXnodeSixStarFreeSlot(&slot);
          code = mndXnodeProtectionError();
          goto _OVER;
        }
      } else {
        taosMemoryFree(decodedKey);
      }
      pos = end + 1;
    }
  }

_OVER:
  if (code == TSDB_CODE_SUCCESS) {
    int32_t numSlots = (int32_t)taosArrayGetSize(pSlots);
    if (numSlots > 0) {
      SXnodeSixStarSlot *out = taosMemoryMalloc((size_t)numSlots * sizeof(SXnodeSixStarSlot));
      if (out == NULL) {
        code = mndXnodeProtectionError();
      } else {
        for (int32_t i = 0; i < numSlots; ++i) out[i] = *(SXnodeSixStarSlot *)taosArrayGet(pSlots, i);
        *ppSlots = out;
        *pNumSlots = numSlots;
      }
    }
  }
  if (code != TSDB_CODE_SUCCESS) {
    for (int32_t i = 0; i < (int32_t)taosArrayGetSize(pSlots); ++i) {
      mndXnodeSixStarFreeSlot((SXnodeSixStarSlot *)taosArrayGet(pSlots, i));
    }
  }
  taosHashCleanup(pKeyCounts);
  taosArrayDestroy(pSlots);
  return code;
}

static bool mndXnodeSixStarIsMaskedValue(const char *decodedValue, int32_t decodedValueLen) {
  return decodedValueLen == XNODE_SHOW_MASK_VALUE_LEN &&
         memcmp(decodedValue, XNODE_SHOW_MASK_VALUE, XNODE_SHOW_MASK_VALUE_LEN) == 0;
}

static bool mndXnodeSixStarBlockedParam(int32_t direction, const char *driver, const char *key) {
  const char *effective = strcmp(driver, "sync") == 0 ? "tmq" : driver;
  if (strcmp(effective, "kafka") == 0) {
    if (direction == XNODE_SIXSTAR_DIRECTION_TO) {
      if (strncmp(key, "kafka.", 6) != 0) return false;
      key += 6;
    }
    if (strcmp(key, "bootstrap.servers") == 0 || strcmp(key, "security.protocol") == 0 ||
        strcmp(key, "enable.ssl.certificate.verification") == 0 || strncmp(key, "ssl.", 4) == 0 ||
        strncmp(key, "sasl.", 5) == 0) {
      return true;
    }
  }
  if ((strcmp(effective, "pulsar") == 0 || strcmp(effective, "pulsarTuya") == 0) && strncmp(key, "pulsar.", 7) == 0)
    return true;
  if ((strcmp(effective, "mqtt") == 0 || strcmp(effective, "sparkplugb") == 0) &&
      (strcmp(key, "ca") == 0 || strcmp(key, "cert") == 0)) return true;
  if ((strcmp(effective, "pulsar") == 0 || strcmp(effective, "pulsarTuya") == 0) &&
      (strcmp(key, "cert") == 0 || strcmp(key, "ba_username") == 0 || strcmp(key, "custom_auth_name") == 0 ||
       strcmp(key, "custom_auth_data") == 0 || strcmp(key, "custom_is_ssl") == 0 || strcmp(key, "tuya_env") == 0))
    return true;
  if (strcmp(effective, "influxdb") == 0 &&
      (strcmp(key, "version") == 0 || strcmp(key, "orgId") == 0 || strcmp(key, "username") == 0)) return true;
  if ((strcmp(effective, "mysql") == 0 || strcmp(effective, "postgres") == 0) &&
      (strcmp(key, "ssl_mode") == 0 || strcmp(key, "ssl_ca") == 0 || strcmp(key, "ssl_client_cert") == 0))
    return true;
  if (strcmp(effective, "mssql") == 0 &&
      (strcmp(key, "encryption") == 0 || strcmp(key, "trust_cert") == 0 || strcmp(key, "trust_cert_ca") == 0 ||
       strcmp(key, "instance_name") == 0)) return true;
  if (strcmp(effective, "mongodb") == 0 &&
      (strcmp(key, "tls") == 0 || strcmp(key, "ca_file_path") == 0 || strcmp(key, "cert_key_file_path") == 0 ||
       strcmp(key, "mechanism") == 0 || strcmp(key, "source") == 0 || strcmp(key, "load_balanced") == 0 ||
       strcmp(key, "direct_connection") == 0 || strcmp(key, "repl_set_name") == 0)) return true;
  if (strcmp(effective, "avevaHistorian") == 0 &&
      (strcmp(key, "encryption") == 0 || strcmp(key, "encryptionLevel") == 0)) return true;
  if ((strcmp(effective, "pi") == 0 || strcmp(effective, "pibackfill") == 0) &&
      (strcmp(key, "PIServerUser") == 0 || strcmp(key, "PIServerDomain") == 0 || strcmp(key, "PISystemName") == 0))
    return true;
  if ((strcmp(effective, "opc") == 0 || strcmp(effective, "opcda") == 0 || strcmp(effective, "opcua") == 0) &&
      (strcmp(key, "security_policy") == 0 || strcmp(key, "security_mode") == 0 || strcmp(key, "certificate") == 0 ||
       strcmp(key, "auth_certificate") == 0 || strcmp(key, "failover_endpoints") == 0)) return true;
  if ((strcmp(effective, "taos") == 0 || strcmp(effective, "tmq") == 0) &&
      (strcmp(key, "tls_mode") == 0 || strcmp(key, "tls_version") == 0 || strcmp(key, "tls_ca") == 0 ||
       strcmp(key, "conn_mode") == 0)) return true;
  if (strcmp(effective, "local") == 0 &&
      (strcmp(key, "s3_enable") == 0 || strcmp(key, "s3_endpoint") == 0 || strcmp(key, "s3_bucket") == 0 ||
       strcmp(key, "s3_region") == 0 || strcmp(key, "s3_uri_style") == 0 || strcmp(key, "s3_object_prefix") == 0))
    return true;
  return false;
}

static int32_t mndXnodeSixStarQueryStart(const char *dsn, int32_t len) {
  bool url = false;
  for (int32_t i = 0; i + 2 < len; ++i) {
    if (dsn[i] == '/' || dsn[i] == '?') break;
    if (dsn[i] == ':' && dsn[i + 1] == '/' && dsn[i + 2] == '/') {
      url = true;
      break;
    }
  }
  int32_t pos = -1;
  for (int32_t i = 0; i < len; ++i) {
    if (dsn[i] == '?') {
      pos = i;
      if (!url) break;
    }
  }
  return pos < 0 ? len : pos;
}

static int32_t mndXnodeSixStarDriver(const char *dsn, int32_t len, char *driver, int32_t driverLen) {
  int32_t end = 0;
  while (end < len && dsn[end] != ':') ++end;
  if (end <= 0 || end >= driverLen) return TSDB_CODE_FAILED;
  int32_t plus = 0;
  while (plus < end && dsn[plus] != '+') ++plus;
  if (plus == 0) return TSDB_CODE_FAILED;
  (void)memcpy(driver, dsn, (size_t)plus);
  driver[plus] = 0;
  return TSDB_CODE_SUCCESS;
}

static int32_t mndXnodeReplicaQueryStart(const char *dsn, int32_t len) {
  int32_t start = 0;
  while (start < len && dsn[start] != ':') ++start;
  if (start + 2 < len && dsn[start + 1] == '/' && dsn[start + 2] == '/') {
    start += 3;
    int32_t authorityEnd = start;
    while (authorityEnd < len && dsn[authorityEnd] != '/') ++authorityEnd;
    if (authorityEnd < len) {
      start = authorityEnd;
    } else {
      for (int32_t i = start; i < len; ++i) {
        if (dsn[i] == '@') start = i + 1;
      }
    }
  } else {
    start = 0;
  }
  // A URL subject cannot contain '?'. Keep later '?' characters in query
  // values, and leave '?' in credentials alone. xnoded also validates the
  // parameters using the runtime DSN parser.
  while (start < len && dsn[start] != '?') ++start;
  return start;
}

int32_t mndXnodeCheckReservedReplicaParam(const char *dsn, int32_t len, const char **reservedParam) {
  if (reservedParam != NULL) *reservedParam = NULL;
  if (dsn == NULL || len <= 0) return TSDB_CODE_SUCCESS;
  char driver[32] = {0};
  if (mndXnodeSixStarDriver(dsn, len, driver, sizeof(driver)) != TSDB_CODE_SUCCESS) return TSDB_CODE_SUCCESS;
  if (strcasecmp(driver, "tmq") != 0 && strcasecmp(driver, "sync") != 0) return TSDB_CODE_SUCCESS;
  int32_t queryStart = mndXnodeReplicaQueryStart(dsn, len);
  if (queryStart >= len) return TSDB_CODE_SUCCESS;
  int32_t pos = queryStart + 1;
  while (pos < len) {
    int32_t end = pos;
    while (end < len && dsn[end] != '&') ++end;
    int32_t equal = pos;
    while (equal < end && dsn[equal] != '=') ++equal;
    char *key = NULL;
    int32_t keyLen = 0;
    int32_t code = mndXnodePercentDecode(dsn + pos, equal - pos, &key, &keyLen);
    if (code != TSDB_CODE_SUCCESS) return code;
    bool reserved = (keyLen == (int32_t)strlen("replica") && memcmp(key, "replica", keyLen) == 0) ||
                    (keyLen == (int32_t)strlen("msg.consume.excluded") &&
                     memcmp(key, "msg.consume.excluded", keyLen) == 0);
    if (reserved && reservedParam != NULL) *reservedParam = (keyLen == 7) ? "replica" : "msg.consume.excluded";
    taosMemoryFree(key);
    if (reserved) return TSDB_CODE_MND_XNODE_REPLICA_PARAM_RESERVED;
    pos = end + 1;
  }
  return TSDB_CODE_SUCCESS;
}

typedef struct {
  char   *key;
  int32_t keyLen;
  char   *value;
  int32_t valueLen;
} SXnodeSixStarProjectionPart;

static int32_t mndXnodeSixStarProjectionPartCmp(const void *pa, const void *pb) {
  const SXnodeSixStarProjectionPart *a = (const SXnodeSixStarProjectionPart *)pa;
  const SXnodeSixStarProjectionPart *b = (const SXnodeSixStarProjectionPart *)pb;
  int32_t minLen = a->keyLen < b->keyLen ? a->keyLen : b->keyLen;
  if (minLen > 0) {
    int32_t code = memcmp(a->key, b->key, (size_t)minLen);
    if (code != 0) return code;
  }
  if (a->keyLen != b->keyLen) return a->keyLen < b->keyLen ? -1 : 1;
  minLen = a->valueLen < b->valueLen ? a->valueLen : b->valueLen;
  if (minLen > 0) {
    int32_t code = memcmp(a->value, b->value, (size_t)minLen);
    if (code != 0) return code;
  }
  if (a->valueLen != b->valueLen) return a->valueLen < b->valueLen ? -1 : 1;
  return 0;
}

static void mndXnodeSixStarFreeProjectionParts(SXnodeSixStarProjectionPart *parts, int32_t numParts) {
  if (parts == NULL) return;
  for (int32_t i = 0; i < numParts; ++i) {
    taosMemoryFree(parts[i].key);
    taosMemoryFree(parts[i].value);
  }
  taosMemoryFree(parts);
}

static int32_t mndXnodeSixStarQueryProjection(const char *dsn, int32_t dsnLen, int32_t queryStart, int32_t direction,
                                              char **ppProjection, int32_t *pProjectionLen) {
  *ppProjection = NULL;
  *pProjectionLen = 0;
  char driver[64] = {0};
  if (mndXnodeSixStarDriver(dsn, dsnLen, driver, sizeof(driver)) != TSDB_CODE_SUCCESS) return TSDB_CODE_FAILED;
  int32_t capacity = dsnLen > 0 ? dsnLen + 1 : 1;
  char   *projection = taosMemoryCalloc(1, (size_t)capacity);
  if (projection == NULL) return mndXnodeProtectionError();
  int32_t partCapacity = dsnLen > 0 ? dsnLen : 1;
  SXnodeSixStarProjectionPart *parts =
      taosMemoryCalloc((size_t)partCapacity, sizeof(SXnodeSixStarProjectionPart));
  if (parts == NULL) {
    taosMemoryFree(projection);
    return mndXnodeProtectionError();
  }
  int32_t partCount = 0;
  int32_t pos = queryStart < dsnLen ? queryStart + 1 : dsnLen;
  while (pos < dsnLen) {
    int32_t end = pos;
    while (end < dsnLen && dsn[end] != '&') ++end;
    int32_t equal = pos;
    while (equal < end && dsn[equal] != '=') ++equal;
    char *decodedKey = NULL;
    char *decodedValue = NULL;
    int32_t keyLen = 0;
    int32_t valueLen = 0;
    int32_t code = mndXnodePercentDecode(dsn + pos, equal - pos, &decodedKey, &keyLen);
    if (code == TSDB_CODE_SUCCESS && equal < end)
      code = mndXnodePercentDecode(dsn + equal + 1, end - equal - 1, &decodedValue, &valueLen);
    if (code != TSDB_CODE_SUCCESS) {
      taosMemoryFree(decodedKey);
      taosMemoryFree(decodedValue);
      taosMemoryFree(projection);
      mndXnodeSixStarFreeProjectionParts(parts, partCount);
      return code;
    }
    if (equal < end && mndXnodeSixStarBlockedParam(direction, driver, decodedKey)) {
      if (partCount >= partCapacity) {
        taosMemoryFree(decodedKey);
        taosMemoryFree(decodedValue);
        taosMemoryFree(projection);
        mndXnodeSixStarFreeProjectionParts(parts, partCount);
        return mndXnodeProtectionError();
      }
      parts[partCount].key = decodedKey;
      parts[partCount].keyLen = keyLen;
      parts[partCount].value = decodedValue;
      parts[partCount].valueLen = valueLen;
      ++partCount;
      decodedKey = NULL;
      decodedValue = NULL;
    }
    taosMemoryFree(decodedKey);
    taosMemoryFree(decodedValue);
    pos = end + 1;
  }
  taosSort(parts, partCount, sizeof(*parts), mndXnodeSixStarProjectionPartCmp);
  int64_t projectedLen = 0;
  for (int32_t i = 0; i < partCount; ++i) {
    projectedLen += (int64_t)parts[i].keyLen + parts[i].valueLen + 2;
  }
  if (projectedLen >= capacity || projectedLen > INT32_MAX) {
    taosMemoryFree(projection);
    mndXnodeSixStarFreeProjectionParts(parts, partCount);
    return mndXnodeProtectionError();
  }
  int32_t outLen = 0;
  for (int32_t i = 0; i < partCount; ++i) {
    (void)memcpy(projection + outLen, parts[i].key, (size_t)parts[i].keyLen);
    outLen += parts[i].keyLen;
    projection[outLen++] = '=';
    (void)memcpy(projection + outLen, parts[i].value, (size_t)parts[i].valueLen);
    outLen += parts[i].valueLen;
    projection[outLen++] = '&';
  }
  projection[outLen] = 0;
  mndXnodeSixStarFreeProjectionParts(parts, partCount);
  *ppProjection = projection;
  *pProjectionLen = outLen;
  return TSDB_CODE_SUCCESS;
}

static int32_t mndXnodeSixStarBuildPrefixSkeleton(const char *dsn, int32_t prefixLen, const SXnodeSixStarSlot *slots,
                                                  int32_t numSlots, char **ppSkeleton, int32_t *pSkeletonLen) {
  int64_t finalLen = prefixLen;
  for (int32_t i = 0; i < numSlots; ++i) {
    if (slots[i].wireValueOff >= prefixLen) continue;
    int32_t valueLen = TMIN(slots[i].wireValueLen, prefixLen - slots[i].wireValueOff);
    finalLen += XNODE_SHOW_MASK_VALUE_LEN - valueLen;
  }
  if (finalLen < 0 || finalLen > INT32_MAX) return mndXnodeProtectionError();
  char *skeleton = taosMemoryMalloc((size_t)finalLen + 1);
  if (skeleton == NULL) return mndXnodeProtectionError();
  int32_t out = 0;
  int32_t cursor = 0;
  for (int32_t i = 0; i < numSlots; ++i) {
    if (slots[i].wireValueOff >= prefixLen) break;
    int32_t end = TMIN(slots[i].wireValueOff + slots[i].wireValueLen, prefixLen);
    if (slots[i].wireValueOff < cursor) continue;
    (void)memcpy(skeleton + out, dsn + cursor, (size_t)(slots[i].wireValueOff - cursor));
    out += slots[i].wireValueOff - cursor;
    (void)memcpy(skeleton + out, XNODE_SHOW_MASK_VALUE, XNODE_SHOW_MASK_VALUE_LEN);
    out += XNODE_SHOW_MASK_VALUE_LEN;
    cursor = end;
  }
  (void)memcpy(skeleton + out, dsn + cursor, (size_t)(prefixLen - cursor));
  out += prefixLen - cursor;
  skeleton[out] = 0;
  *ppSkeleton = skeleton;
  *pSkeletonLen = out;
  return TSDB_CODE_SUCCESS;
}

static int32_t mndXnodeSixStarConnectionMatch(const char *oldDsn, int32_t oldLen, const char *candDsn, int32_t candLen,
                                              int32_t direction, int32_t *pSixStarError) {
  SXnodeSixStarSlot *oldSlots = NULL;
  SXnodeSixStarSlot *candSlots = NULL;
  int32_t numOld = 0;
  int32_t numCand = 0;
  int32_t code = mndXnodeSixStarScanDsn(oldDsn, oldLen, &oldSlots, &numOld, pSixStarError);
  if (code == TSDB_CODE_SUCCESS) code = mndXnodeSixStarScanDsn(candDsn, candLen, &candSlots, &numCand, pSixStarError);
  if (code != TSDB_CODE_SUCCESS) goto _OVER;
  char *oldPrefix = NULL;
  char *candPrefix = NULL;
  char *oldQuery = NULL;
  char *candQuery = NULL;
  int32_t oldPrefixLen = 0;
  int32_t candPrefixLen = 0;
  int32_t oldQueryLen = 0;
  int32_t candQueryLen = 0;
  int32_t oldQueryStart = mndXnodeSixStarQueryStart(oldDsn, oldLen);
  int32_t candQueryStart = mndXnodeSixStarQueryStart(candDsn, candLen);
  code = mndXnodeSixStarBuildPrefixSkeleton(oldDsn, oldQueryStart, oldSlots, numOld, &oldPrefix, &oldPrefixLen);
  if (code == TSDB_CODE_SUCCESS)
    code = mndXnodeSixStarBuildPrefixSkeleton(candDsn, candQueryStart, candSlots, numCand, &candPrefix, &candPrefixLen);
  if (code == TSDB_CODE_SUCCESS)
    code = mndXnodeSixStarQueryProjection(oldDsn, oldLen, oldQueryStart, direction, &oldQuery, &oldQueryLen);
  if (code == TSDB_CODE_SUCCESS)
    code = mndXnodeSixStarQueryProjection(candDsn, candLen, candQueryStart, direction, &candQuery, &candQueryLen);
  if (code == TSDB_CODE_SUCCESS &&
      (oldPrefixLen != candPrefixLen || memcmp(oldPrefix, candPrefix, (size_t)oldPrefixLen) != 0 || oldQueryLen != candQueryLen ||
       memcmp(oldQuery, candQuery, (size_t)oldQueryLen) != 0)) {
    code = mndXnodeSixStarError(pSixStarError, XNODE_SIXSTAR_ERROR_CONNECTION_CHANGED);
  }
  taosMemoryFree(oldPrefix);
  taosMemoryFree(candPrefix);
  taosMemoryFree(oldQuery);
  taosMemoryFree(candQuery);
_OVER:
  mndXnodeSixStarFreeSlots(oldSlots, numOld);
  mndXnodeSixStarFreeSlots(candSlots, numCand);
  return code;
}

// Old slots are matched by (role, normalizedKey, duplicateOrdinal); a userinfo
// password slot carries an empty normalized key and ordinal 0, so one ordering
// covers both roles. The index is a pointer array sorted once per old-slot set,
// turning each KEEP lookup into a binary search instead of a linear rescan.
static int32_t mndXnodeSixStarSlotOrderCmp(const void *pa, const void *pb) {
  const SXnodeSixStarSlot *a = *(SXnodeSixStarSlot *const *)pa;
  const SXnodeSixStarSlot *b = *(SXnodeSixStarSlot *const *)pb;
  if (a->role != b->role) return a->role < b->role ? -1 : 1;
  int32_t minLen = a->normalizedKeyLen < b->normalizedKeyLen ? a->normalizedKeyLen : b->normalizedKeyLen;
  if (minLen > 0) {
    int32_t c = memcmp(a->normalizedKey, b->normalizedKey, (size_t)minLen);
    if (c != 0) return c;
  }
  if (a->normalizedKeyLen != b->normalizedKeyLen) return a->normalizedKeyLen < b->normalizedKeyLen ? -1 : 1;
  if (a->duplicateOrdinal != b->duplicateOrdinal) return a->duplicateOrdinal < b->duplicateOrdinal ? -1 : 1;
  return 0;
}

static int32_t mndXnodeSixStarIndexOldSlots(const SXnodeSixStarSlot *pOldSlots, int32_t numOldSlots,
                                            const SXnodeSixStarSlot ***pppSorted) {
  *pppSorted = NULL;
  if (numOldSlots <= 0) return TSDB_CODE_SUCCESS;
  const SXnodeSixStarSlot **ppSorted = taosMemoryMalloc((size_t)numOldSlots * sizeof(*ppSorted));
  if (ppSorted == NULL) return mndXnodeProtectionError();
  for (int32_t i = 0; i < numOldSlots; ++i) ppSorted[i] = &pOldSlots[i];
  taosSort(ppSorted, numOldSlots, sizeof(*ppSorted), mndXnodeSixStarSlotOrderCmp);
  *pppSorted = ppSorted;
  return TSDB_CODE_SUCCESS;
}

static const SXnodeSixStarSlot *mndXnodeSixStarMatchOldSlot(const SXnodeSixStarSlot *const *ppSortedOld,
                                                            int32_t numOldSlots, const SXnodeSixStarSlot *pKeepSlot) {
  if (ppSortedOld == NULL || numOldSlots <= 0) return NULL;
  const SXnodeSixStarSlot  *key = pKeepSlot;
  const SXnodeSixStarSlot **ppHit =
      taosbsearch(&key, ppSortedOld, numOldSlots, sizeof(*ppSortedOld), mndXnodeSixStarSlotOrderCmp, TD_EQ);
  return ppHit != NULL ? *ppHit : NULL;
}

// Merges one candidate DSN against its old committed value. A sensitive field
// whose decoded value is exactly "******" is a control marker: CREATE rejects it,
// ALTER copies the wire bytes of the corresponding old sensitive value into the
// candidate span (KEEP). Any other value keeps the candidate wire bytes as-is
// (REPLACE), and a sensitive field absent from the candidate stays absent.
static int32_t mndXnodeSixStarMergeDsn(const char *oldDsn, int32_t oldDsnLen, const char *candDsn, int32_t candDsnLen,
                                       bool create, int32_t maxLen, char **ppFinal, int32_t *pFinalLen,
                                       int32_t direction, int32_t *pSixStarError) {
  if (ppFinal == NULL || pFinalLen == NULL || *ppFinal != NULL || candDsn == NULL || candDsnLen < 0) {
    return mndXnodeProtectionError();
  }
  *pFinalLen = 0;
  SXnodeSixStarSlot       *candSlots = NULL;
  SXnodeSixStarSlot       *oldSlots = NULL;
  const SXnodeSixStarSlot **ppOldIndex = NULL;
  int32_t                  numCand = 0;
  int32_t                  numOld = 0;
  int32_t          code = mndXnodeSixStarScanDsn(candDsn, candDsnLen, &candSlots, &numCand, pSixStarError);
  if (code != TSDB_CODE_SUCCESS) return code;

  bool hasKeep = false;
  for (int32_t i = 0; i < numCand; ++i) {
    if (!mndXnodeSixStarIsMaskedValue(candSlots[i].decodedValue, candSlots[i].decodedValueLen)) continue;
    if (create) {
      code = mndXnodeSixStarError(pSixStarError, XNODE_SIXSTAR_ERROR_CREATE_MASKED);
      goto _OVER;
    }
    hasKeep = true;
  }
  if (!hasKeep) {
    code = mndXnodeSixStarDupBytes(candDsn, candDsnLen, ppFinal, pFinalLen);
    goto _OVER;
  }
  if (oldDsn == NULL) {
    code = mndXnodeSixStarError(pSixStarError, XNODE_SIXSTAR_ERROR_KEEP_MISSING);
    goto _OVER;
  }
  code = mndXnodeSixStarConnectionMatch(oldDsn, oldDsnLen, candDsn, candDsnLen, direction, pSixStarError);
  if (code != TSDB_CODE_SUCCESS) goto _OVER;
  code = mndXnodeSixStarScanDsn(oldDsn, oldDsnLen, &oldSlots, &numOld, pSixStarError);
  if (code != TSDB_CODE_SUCCESS) goto _OVER;
  code = mndXnodeSixStarIndexOldSlots(oldSlots, numOld, &ppOldIndex);
  if (code != TSDB_CODE_SUCCESS) goto _OVER;

  int64_t finalLen = candDsnLen;
  for (int32_t i = 0; i < numCand; ++i) {
    if (!mndXnodeSixStarIsMaskedValue(candSlots[i].decodedValue, candSlots[i].decodedValueLen)) continue;
    const SXnodeSixStarSlot *pMatch = mndXnodeSixStarMatchOldSlot(ppOldIndex, numOld, &candSlots[i]);
    if (pMatch == NULL) {
      code = mndXnodeSixStarError(pSixStarError, XNODE_SIXSTAR_ERROR_KEEP_MISSING);
      goto _OVER;
    }
    finalLen += (int64_t)pMatch->wireValueLen - candSlots[i].wireValueLen;
  }
  if (finalLen < 0 || finalLen > INT32_MAX || (maxLen > 0 && finalLen > maxLen)) {
    code = mndXnodeProtectionError();
    goto _OVER;
  }
  char *out = taosMemoryMalloc((size_t)finalLen + 1);
  if (out == NULL) {
    code = mndXnodeProtectionError();
    goto _OVER;
  }
  int32_t outPos = 0;
  int32_t cursor = 0;
  for (int32_t i = 0; i < numCand; ++i) {
    if (!mndXnodeSixStarIsMaskedValue(candSlots[i].decodedValue, candSlots[i].decodedValueLen)) continue;
    const SXnodeSixStarSlot *pMatch = mndXnodeSixStarMatchOldSlot(ppOldIndex, numOld, &candSlots[i]);
    memcpy(out + outPos, candDsn + cursor, (size_t)(candSlots[i].wireValueOff - cursor));
    outPos += candSlots[i].wireValueOff - cursor;
    memcpy(out + outPos, oldDsn + pMatch->wireValueOff, (size_t)pMatch->wireValueLen);
    outPos += pMatch->wireValueLen;
    cursor = candSlots[i].wireValueOff + candSlots[i].wireValueLen;
  }
  memcpy(out + outPos, candDsn + cursor, (size_t)(candDsnLen - cursor));
  outPos += candDsnLen - cursor;
  out[outPos] = 0;
  *ppFinal = out;
  *pFinalLen = outPos;

_OVER:
  taosMemoryFree(ppOldIndex);
  mndXnodeSixStarFreeSlots(candSlots, numCand);
  mndXnodeSixStarFreeSlots(oldSlots, numOld);
  return code;
}

// Job config top-level from/to span scanner with six-star registry granularity:
// malformed JSON or an escaped top-level key is SIXSTAR_JOB_JSON_INVALID, a
// non-string from/to value is SIXSTAR_INPUT_TYPE_INVALID, and a duplicate
// top-level from/to is SIXSTAR_FIELD_AMBIGUOUS. Kept separate from the SHOW
// projection scanner, which collapses every failure into one error code.
static int32_t mndXnodeSixStarFindJobConfigSpans(const char *config, int32_t configLen, SXnodeJsonSpan *from,
                                                 SXnodeJsonSpan *to, int32_t *pSixStarError) {
  int32_t pos = 0;
  while (pos < configLen && (config[pos] == ' ' || config[pos] == '\t' || config[pos] == '\r' || config[pos] == '\n'))
    ++pos;
  if (pos >= configLen || config[pos++] != '{') {
    return mndXnodeSixStarError(pSixStarError, XNODE_SIXSTAR_ERROR_JOB_JSON_INVALID);
  }
  bool first = true;
  while (true) {
    while (pos < configLen && (config[pos] == ' ' || config[pos] == '\t' || config[pos] == '\r' || config[pos] == '\n'))
      ++pos;
    if (pos >= configLen) return mndXnodeSixStarError(pSixStarError, XNODE_SIXSTAR_ERROR_JOB_JSON_INVALID);
    if (config[pos] == '}') {
      ++pos;
      break;
    }
    if (!first) {
      if (config[pos++] != ',') return mndXnodeSixStarError(pSixStarError, XNODE_SIXSTAR_ERROR_JOB_JSON_INVALID);
      while (pos < configLen &&
             (config[pos] == ' ' || config[pos] == '\t' || config[pos] == '\r' || config[pos] == '\n'))
        ++pos;
    }
    int32_t keyStart = pos;
    if (mndXnodeSkipJsonString(config, configLen, &pos) != TSDB_CODE_SUCCESS) {
      return mndXnodeSixStarError(pSixStarError, XNODE_SIXSTAR_ERROR_JOB_JSON_INVALID);
    }
    int32_t keyEnd = pos;
    for (int32_t i = keyStart + 1; i + 1 < keyEnd; ++i) {
      if (config[i] == '\\') return mndXnodeSixStarError(pSixStarError, XNODE_SIXSTAR_ERROR_JOB_JSON_INVALID);
    }
    while (pos < configLen && (config[pos] == ' ' || config[pos] == '\t' || config[pos] == '\r' || config[pos] == '\n'))
      ++pos;
    if (pos >= configLen || config[pos++] != ':') {
      return mndXnodeSixStarError(pSixStarError, XNODE_SIXSTAR_ERROR_JOB_JSON_INVALID);
    }
    while (pos < configLen && (config[pos] == ' ' || config[pos] == '\t' || config[pos] == '\r' || config[pos] == '\n'))
      ++pos;
    const int32_t keyLen = keyEnd - keyStart - 2;
    bool          isFrom = keyLen == 4 && memcmp(config + keyStart + 1, "from", 4) == 0;
    bool          isTo = keyLen == 2 && memcmp(config + keyStart + 1, "to", 2) == 0;
    int32_t       valueStart = pos;
    if (mndXnodeSkipJsonValue(config, configLen, &pos, 1) != TSDB_CODE_SUCCESS) {
      return mndXnodeSixStarError(pSixStarError, XNODE_SIXSTAR_ERROR_JOB_JSON_INVALID);
    }
    if (isFrom || isTo) {
      if (config[valueStart] != '"') {
        return mndXnodeSixStarError(pSixStarError, XNODE_SIXSTAR_ERROR_INPUT_TYPE_INVALID);
      }
      SXnodeJsonSpan *span = isFrom ? from : to;
      if (span->present) return mndXnodeSixStarError(pSixStarError, XNODE_SIXSTAR_ERROR_FIELD_AMBIGUOUS);
      span->start = valueStart;
      span->end = pos;
      span->present = true;
    }
    first = false;
  }
  while (pos < configLen && (config[pos] == ' ' || config[pos] == '\t' || config[pos] == '\r' || config[pos] == '\n'))
    ++pos;
  return pos == configLen ? TSDB_CODE_SUCCESS
                          : mndXnodeSixStarError(pSixStarError, XNODE_SIXSTAR_ERROR_JOB_JSON_INVALID);
}

// Decoded per-direction DSNs and sensitive slots of an old committed Job config,
// loaded lazily only when a KEEP must be resolved.
typedef struct {
  bool              loaded;
  char             *fromDsn;
  int32_t           fromDsnLen;
  SXnodeSixStarSlot *fromSlots;
  int32_t           numFromSlots;
  char             *toDsn;
  int32_t           toDsnLen;
  SXnodeSixStarSlot *toSlots;
  int32_t           numToSlots;
} SXnodeSixStarOldJobConfig;

static void mndXnodeSixStarFreeOldJobConfig(SXnodeSixStarOldJobConfig *pOld) {
  if (pOld == NULL) return;
  taosMemoryFree(pOld->fromDsn);
  taosMemoryFree(pOld->toDsn);
  mndXnodeSixStarFreeSlots(pOld->fromSlots, pOld->numFromSlots);
  mndXnodeSixStarFreeSlots(pOld->toSlots, pOld->numToSlots);
  pOld->fromDsn = NULL;
  pOld->toDsn = NULL;
  pOld->fromSlots = NULL;
  pOld->toSlots = NULL;
}

static int32_t mndXnodeSixStarLoadOldJobConfig(const char *oldConfig, int32_t oldConfigLen,
                                               SXnodeSixStarOldJobConfig *pOld, int32_t *pSixStarError) {
  if (pOld->loaded) return TSDB_CODE_SUCCESS;
  if (oldConfig == NULL || oldConfigLen <= 0) {
    return mndXnodeSixStarError(pSixStarError, XNODE_SIXSTAR_ERROR_JOB_JSON_INVALID);
  }
  for (int32_t i = 0; i < oldConfigLen; ++i) {
    if ((unsigned char)oldConfig[i] == 0) {
      return mndXnodeSixStarError(pSixStarError, XNODE_SIXSTAR_ERROR_JOB_JSON_INVALID);
    }
  }
  if (!mndXnodeUtf8Valid(oldConfig, oldConfigLen)) {
    return mndXnodeSixStarError(pSixStarError, XNODE_SIXSTAR_ERROR_JOB_JSON_INVALID);
  }
  cJSON *root = cJSON_ParseWithLength(oldConfig, oldConfigLen);
  if (root == NULL || !cJSON_IsObject(root)) {
    if (root != NULL) cJSON_Delete(root);
    return mndXnodeSixStarError(pSixStarError, XNODE_SIXSTAR_ERROR_JOB_JSON_INVALID);
  }
  SXnodeJsonSpan from = {0};
  SXnodeJsonSpan to = {0};
  int32_t        code = mndXnodeSixStarFindJobConfigSpans(oldConfig, oldConfigLen, &from, &to, pSixStarError);
  if (code == TSDB_CODE_SUCCESS) {
    int32_t fromCount = 0;
    int32_t toCount = 0;
    for (cJSON *child = root->child; child != NULL; child = child->next) {
      if (child->string == NULL) continue;
      if (strcmp(child->string, "from") == 0) {
        if (++fromCount > 1) code = mndXnodeSixStarError(pSixStarError, XNODE_SIXSTAR_ERROR_FIELD_AMBIGUOUS);
        if (!cJSON_IsString(child)) code = mndXnodeSixStarError(pSixStarError, XNODE_SIXSTAR_ERROR_INPUT_TYPE_INVALID);
      } else if (strcmp(child->string, "to") == 0) {
        if (++toCount > 1) code = mndXnodeSixStarError(pSixStarError, XNODE_SIXSTAR_ERROR_FIELD_AMBIGUOUS);
        if (!cJSON_IsString(child)) code = mndXnodeSixStarError(pSixStarError, XNODE_SIXSTAR_ERROR_INPUT_TYPE_INVALID);
      }
    }
    if (code == TSDB_CODE_SUCCESS && ((fromCount > 0 && !from.present) || (toCount > 0 && !to.present))) {
      code = mndXnodeSixStarError(pSixStarError, XNODE_SIXSTAR_ERROR_JOB_JSON_INVALID);
    }
  }
  if (code == TSDB_CODE_SUCCESS && from.present) {
    code = mndXnodeDecodeJsonString(oldConfig + from.start, from.end - from.start, &pOld->fromDsn, &pOld->fromDsnLen);
    if (code != TSDB_CODE_SUCCESS) code = mndXnodeSixStarError(pSixStarError, XNODE_SIXSTAR_ERROR_JOB_JSON_INVALID);
    if (code == TSDB_CODE_SUCCESS) {
      code = mndXnodeSixStarScanDsn(pOld->fromDsn, pOld->fromDsnLen, &pOld->fromSlots, &pOld->numFromSlots,
                                    pSixStarError);
    }
  }
  if (code == TSDB_CODE_SUCCESS && to.present) {
    code = mndXnodeDecodeJsonString(oldConfig + to.start, to.end - to.start, &pOld->toDsn, &pOld->toDsnLen);
    if (code != TSDB_CODE_SUCCESS) code = mndXnodeSixStarError(pSixStarError, XNODE_SIXSTAR_ERROR_JOB_JSON_INVALID);
    if (code == TSDB_CODE_SUCCESS) {
      code = mndXnodeSixStarScanDsn(pOld->toDsn, pOld->toDsnLen, &pOld->toSlots, &pOld->numToSlots, pSixStarError);
    }
  }
  cJSON_Delete(root);
  if (code == TSDB_CODE_SUCCESS) pOld->loaded = true;
  return code;
}

// Job config splice: the candidate config bytes are validated with cJSON and
// a syntax-aware span scanner cross-checked against it, the top-level from/to
// DSNs are merged with six-star semantics, and only the two string literal
// spans are spliced back. Every other byte of the candidate is copied
// verbatim; a direction without KEEP values keeps its original literal
// untouched, and the result is never re-serialized through tjsonToString.
static int32_t mndXnodeSixStarMergeJobConfig(const char *oldConfig, int32_t oldConfigLen, const char *candConfig,
                                             int32_t candConfigLen, bool create, int32_t maxConfigLen, char **ppFinal,
                                             int32_t *pFinalLen, bool *pHasKeep, bool *pHasFrom, bool *pHasTo,
                                             int32_t *pSixStarError) {
  if (ppFinal == NULL || pFinalLen == NULL || *ppFinal != NULL || candConfig == NULL || candConfigLen < 0) {
    return mndXnodeProtectionError();
  }
  *pFinalLen = 0;
  if (pHasKeep != NULL) *pHasKeep = false;
  if (pHasFrom != NULL) *pHasFrom = false;
  if (pHasTo != NULL) *pHasTo = false;
  if (candConfigLen == 0) return mndXnodeSixStarError(pSixStarError, XNODE_SIXSTAR_ERROR_JOB_JSON_INVALID);
  for (int32_t i = 0; i < candConfigLen; ++i) {
    if ((unsigned char)candConfig[i] == 0) {
      return mndXnodeSixStarError(pSixStarError, XNODE_SIXSTAR_ERROR_JOB_JSON_INVALID);
    }
  }
  if (!mndXnodeUtf8Valid(candConfig, candConfigLen)) {
    return mndXnodeSixStarError(pSixStarError, XNODE_SIXSTAR_ERROR_JOB_JSON_INVALID);
  }
  cJSON *root = cJSON_ParseWithLength(candConfig, candConfigLen);
  if (root == NULL || !cJSON_IsObject(root)) {
    if (root != NULL) cJSON_Delete(root);
    return mndXnodeSixStarError(pSixStarError, XNODE_SIXSTAR_ERROR_JOB_JSON_INVALID);
  }
  SXnodeJsonSpan from = {0};
  SXnodeJsonSpan to = {0};
  int32_t        code = mndXnodeSixStarFindJobConfigSpans(candConfig, candConfigLen, &from, &to, pSixStarError);
  if (code == TSDB_CODE_SUCCESS) {
    int32_t fromCount = 0;
    int32_t toCount = 0;
    for (cJSON *child = root->child; child != NULL; child = child->next) {
      if (child->string == NULL) continue;
      if (strcmp(child->string, "from") == 0) {
        if (++fromCount > 1) code = mndXnodeSixStarError(pSixStarError, XNODE_SIXSTAR_ERROR_FIELD_AMBIGUOUS);
        if (!cJSON_IsString(child)) code = mndXnodeSixStarError(pSixStarError, XNODE_SIXSTAR_ERROR_INPUT_TYPE_INVALID);
      } else if (strcmp(child->string, "to") == 0) {
        if (++toCount > 1) code = mndXnodeSixStarError(pSixStarError, XNODE_SIXSTAR_ERROR_FIELD_AMBIGUOUS);
        if (!cJSON_IsString(child)) code = mndXnodeSixStarError(pSixStarError, XNODE_SIXSTAR_ERROR_INPUT_TYPE_INVALID);
      }
    }
    if (code == TSDB_CODE_SUCCESS && ((fromCount > 0 && !from.present) || (toCount > 0 && !to.present))) {
      code = mndXnodeSixStarError(pSixStarError, XNODE_SIXSTAR_ERROR_JOB_JSON_INVALID);
    }
    if (pHasFrom != NULL) *pHasFrom = from.present;
    if (pHasTo != NULL) *pHasTo = to.present;
  }

  char                    *replacements[2] = {NULL, NULL};
  int32_t                  replacementLens[2] = {0, 0};
  SXnodeSixStarOldJobConfig oldJob = {0};
  const SXnodeJsonSpan     *spanFor[2] = {&from, &to};
  // directions in document order: 0 = from, 1 = to
  int32_t order[2] = {0, 1};
  if (to.present && (!from.present || to.start < from.start)) {
    order[0] = 1;
    order[1] = 0;
  }
  for (int32_t i = 0; code == TSDB_CODE_SUCCESS && i < 2; ++i) {
    const int32_t         direction = order[i];
    const SXnodeJsonSpan *span = spanFor[direction];
    if (!span->present) continue;
    char   *decoded = NULL;
    int32_t decodedLen = 0;
    code = mndXnodeDecodeJsonString(candConfig + span->start, span->end - span->start, &decoded, &decodedLen);
    if (code != TSDB_CODE_SUCCESS) {
      code = mndXnodeSixStarError(pSixStarError, XNODE_SIXSTAR_ERROR_JOB_JSON_INVALID);
      break;
    }
    SXnodeSixStarSlot *candSlots = NULL;
    int32_t          numCand = 0;
    code = mndXnodeSixStarScanDsn(decoded, decodedLen, &candSlots, &numCand, pSixStarError);
    if (code == TSDB_CODE_SUCCESS) {
      bool directionHasKeep = false;
      for (int32_t s = 0; s < numCand; ++s) {
        if (!mndXnodeSixStarIsMaskedValue(candSlots[s].decodedValue, candSlots[s].decodedValueLen)) continue;
        if (create) {
          code = mndXnodeSixStarError(pSixStarError, XNODE_SIXSTAR_ERROR_CREATE_MASKED);
          break;
        }
        directionHasKeep = true;
      }
      if (pHasKeep != NULL && directionHasKeep) *pHasKeep = true;
      if (code == TSDB_CODE_SUCCESS && directionHasKeep) {
        if (oldConfig == NULL) {
          code = mndXnodeSixStarError(pSixStarError, XNODE_SIXSTAR_ERROR_KEEP_MISSING);
        }
        if (code == TSDB_CODE_SUCCESS) {
          code = mndXnodeSixStarLoadOldJobConfig(oldConfig, oldConfigLen, &oldJob, pSixStarError);
        }
        const char              *oldDsn = NULL;
        int32_t                  oldDsnLen = 0;
        const SXnodeSixStarSlot *oldSlots = NULL;
        int32_t                  numOld = 0;
        if (code == TSDB_CODE_SUCCESS) {
          oldDsn = direction == 0 ? oldJob.fromDsn : oldJob.toDsn;
          oldDsnLen = direction == 0 ? oldJob.fromDsnLen : oldJob.toDsnLen;
          oldSlots = direction == 0 ? oldJob.fromSlots : oldJob.toSlots;
          numOld = direction == 0 ? oldJob.numFromSlots : oldJob.numToSlots;
          if (oldDsn == NULL) code = mndXnodeSixStarError(pSixStarError, XNODE_SIXSTAR_ERROR_KEEP_MISSING);
          if (code == TSDB_CODE_SUCCESS) {
            const SXnodeSixStarSlot **ppOldIndex = NULL;
            code = mndXnodeSixStarIndexOldSlots(oldSlots, numOld, &ppOldIndex);
            if (code == TSDB_CODE_SUCCESS) {
              for (int32_t s = 0; s < numCand; ++s) {
                if (!mndXnodeSixStarIsMaskedValue(candSlots[s].decodedValue, candSlots[s].decodedValueLen)) continue;
                if (mndXnodeSixStarMatchOldSlot(ppOldIndex, numOld, &candSlots[s]) == NULL) {
                  code = mndXnodeSixStarError(pSixStarError, XNODE_SIXSTAR_ERROR_KEEP_MISSING);
                  break;
                }
              }
            }
            taosMemoryFree(ppOldIndex);
          }
          if (code == TSDB_CODE_SUCCESS) {
            code = mndXnodeSixStarConnectionMatch(oldDsn, oldDsnLen, decoded, decodedLen,
                                                  direction == 0 ? XNODE_SIXSTAR_DIRECTION_FROM
                                                                 : XNODE_SIXSTAR_DIRECTION_TO,
                                                  pSixStarError);
          }
        }
        const SXnodeSixStarSlot **ppOldIndex = NULL;
        if (code == TSDB_CODE_SUCCESS) {
          code = mndXnodeSixStarIndexOldSlots(oldSlots, numOld, &ppOldIndex);
        }
        char   *merged = NULL;
        int32_t mergedLen = 0;
        if (code == TSDB_CODE_SUCCESS) {
          int64_t mergedCap = decodedLen;
          for (int32_t s = 0; s < numCand; ++s) {
            if (!mndXnodeSixStarIsMaskedValue(candSlots[s].decodedValue, candSlots[s].decodedValueLen)) continue;
            const SXnodeSixStarSlot *pMatch = mndXnodeSixStarMatchOldSlot(ppOldIndex, numOld, &candSlots[s]);
            if (pMatch == NULL) {
              code = mndXnodeSixStarError(pSixStarError, XNODE_SIXSTAR_ERROR_KEEP_MISSING);
              break;
            }
            mergedCap += (int64_t)pMatch->wireValueLen - candSlots[s].wireValueLen;
          }
          if (code == TSDB_CODE_SUCCESS) {
            if (mergedCap < 0 || mergedCap > INT32_MAX) {
              code = mndXnodeProtectionError();
            } else {
              merged = taosMemoryMalloc((size_t)mergedCap + 1);
              if (merged == NULL) code = mndXnodeProtectionError();
            }
          }
        }
        if (code == TSDB_CODE_SUCCESS) {
          int32_t outPos = 0;
          int32_t cursor = 0;
          for (int32_t s = 0; s < numCand; ++s) {
            if (!mndXnodeSixStarIsMaskedValue(candSlots[s].decodedValue, candSlots[s].decodedValueLen)) continue;
            const SXnodeSixStarSlot *pMatch = mndXnodeSixStarMatchOldSlot(ppOldIndex, numOld, &candSlots[s]);
            memcpy(merged + outPos, decoded + cursor, (size_t)(candSlots[s].wireValueOff - cursor));
            outPos += candSlots[s].wireValueOff - cursor;
            memcpy(merged + outPos, oldDsn + pMatch->wireValueOff, (size_t)pMatch->wireValueLen);
            outPos += pMatch->wireValueLen;
            cursor = candSlots[s].wireValueOff + candSlots[s].wireValueLen;
          }
          memcpy(merged + outPos, decoded + cursor, (size_t)(decodedLen - cursor));
          outPos += decodedLen - cursor;
          merged[outPos] = 0;
          mergedLen = outPos;
          char   *escaped = NULL;
          int32_t escapedLen = 0;
          code = mndXnodeJsonEscape(merged, mergedLen, &escaped, &escapedLen);
          if (code == TSDB_CODE_SUCCESS) {
            code = mndXnodeJsonQuote(escaped, escapedLen, &replacements[direction], &replacementLens[direction]);
          }
          taosMemoryFree(escaped);
          taosMemoryFree(merged);
        }
        taosMemoryFree(ppOldIndex);
      }
    }
    mndXnodeSixStarFreeSlots(candSlots, numCand);
    taosMemoryFree(decoded);
  }
  cJSON_Delete(root);
  if (code == TSDB_CODE_SUCCESS) {
    int64_t resultLen = candConfigLen;
    for (int32_t i = 0; i < 2; ++i) {
      if (spanFor[i]->present && replacements[i] != NULL) {
        resultLen += replacementLens[i] - (spanFor[i]->end - spanFor[i]->start);
      }
    }
    if (resultLen < 0 || resultLen > INT32_MAX || (maxConfigLen > 0 && resultLen > maxConfigLen)) {
      code = mndXnodeProtectionError();
    } else {
      char *out = taosMemoryMalloc((size_t)resultLen + 1);
      if (out == NULL) {
        code = mndXnodeProtectionError();
      } else {
        int32_t outPos = 0;
        int32_t inputPos = 0;
        for (int32_t i = 0; i < 2; ++i) {
          const int32_t         direction = order[i];
          const SXnodeJsonSpan *span = spanFor[direction];
          if (!span->present) continue;
          memcpy(out + outPos, candConfig + inputPos, (size_t)(span->start - inputPos));
          outPos += span->start - inputPos;
          if (replacements[direction] != NULL) {
            memcpy(out + outPos, replacements[direction], (size_t)replacementLens[direction]);
            outPos += replacementLens[direction];
          } else {
            memcpy(out + outPos, candConfig + span->start, (size_t)(span->end - span->start));
            outPos += span->end - span->start;
          }
          inputPos = span->end;
        }
        memcpy(out + outPos, candConfig + inputPos, (size_t)(candConfigLen - inputPos));
        outPos += candConfigLen - inputPos;
        out[outPos] = 0;
        *ppFinal = out;
        *pFinalLen = outPos;
      }
    }
  }
  taosMemoryFree(replacements[0]);
  taosMemoryFree(replacements[1]);
  mndXnodeSixStarFreeOldJobConfig(&oldJob);
  return code;
}

static int32_t mndXnodeSixStarDupField(const SXnodeSixStarField *pField, char **ppOut, int32_t *pOutLen) {
  if (pField->ptr == NULL) return TSDB_CODE_SUCCESS;
  return mndXnodeSixStarDupBytes(pField->ptr, pField->len, ppOut, pOutLen);
}

static int32_t mndXnodeSixStarFieldHasKeep(const SXnodeSixStarField *pField, bool *pHasKeep,
                                           int32_t *pSixStarError) {
  *pHasKeep = false;
  if (pField->ptr == NULL) return TSDB_CODE_SUCCESS;
  SXnodeSixStarSlot *slots = NULL;
  int32_t numSlots = 0;
  int32_t code = mndXnodeSixStarScanDsn(pField->ptr, pField->len, &slots, &numSlots, pSixStarError);
  if (code == TSDB_CODE_SUCCESS) {
    for (int32_t i = 0; i < numSlots; ++i) {
      if (mndXnodeSixStarIsMaskedValue(slots[i].decodedValue, slots[i].decodedValueLen)) {
        *pHasKeep = true;
        break;
      }
    }
  }
  mndXnodeSixStarFreeSlots(slots, numSlots);
  return code;
}

int32_t mndXnodeSixStarMerge(const SXnodeSixStarMergeInput *pInput, SXnodeSixStarMergeOutput *pOutput,
                             int32_t *pSixStarError) {
  if (pInput == NULL || pOutput == NULL || pSixStarError == NULL) return mndXnodeProtectionError();
  memset(pOutput, 0, sizeof(*pOutput));
  *pSixStarError = XNODE_SIXSTAR_ERROR_NONE;
  int32_t code = TSDB_CODE_SUCCESS;
  // ALTER treats VIA <= 0 as omitted, so it retains the committed route.
  // Only an explicit positive VIA different from oldVia changes the route.
  bool viaChanged = pInput->candidateVia > 0 && pInput->candidateVia != pInput->oldVia;
  if (pInput->protectionEnabled && viaChanged) {
    if (!pInput->isJob) {
      bool hasKeep = false;
      bool fromKeep = false;
      bool toKeep = false;
      code = mndXnodeSixStarFieldHasKeep(&pInput->candidateFrom, &fromKeep, pSixStarError);
      if (code == TSDB_CODE_SUCCESS) code = mndXnodeSixStarFieldHasKeep(&pInput->candidateTo, &toKeep, pSixStarError);
      hasKeep = fromKeep || toKeep;
      if (code == TSDB_CODE_SUCCESS &&
          (pInput->candidateFrom.ptr == NULL || pInput->candidateTo.ptr == NULL || hasKeep)) {
        code = mndXnodeSixStarError(pSixStarError, XNODE_SIXSTAR_ERROR_CONNECTION_CHANGED);
      }
    }
    if (code != TSDB_CODE_SUCCESS) {
      mndXnodeSixStarMergeOutputFree(pOutput);
      return code;
    }
  }
  if (!pInput->protectionEnabled) {
    const SXnodeSixStarField *finalFrom = pInput->candidateFrom.ptr != NULL ? &pInput->candidateFrom : &pInput->oldFrom;
    const SXnodeSixStarField *finalTo = pInput->candidateTo.ptr != NULL ? &pInput->candidateTo : &pInput->oldTo;
    const SXnodeSixStarField *finalConfig =
        pInput->candidateConfig.ptr != NULL ? &pInput->candidateConfig : &pInput->oldConfig;
    code = mndXnodeSixStarDupField(finalFrom, &pOutput->from, &pOutput->fromLen);
    if (code == TSDB_CODE_SUCCESS) code = mndXnodeSixStarDupField(finalTo, &pOutput->to, &pOutput->toLen);
    if (code == TSDB_CODE_SUCCESS) code = mndXnodeSixStarDupField(finalConfig, &pOutput->config, &pOutput->configLen);
  } else if (pInput->isJob) {
    bool hasKeep = false;
    bool hasFrom = false;
    bool hasTo = false;
    if (pInput->candidateConfig.ptr == NULL) {
      code = mndXnodeSixStarDupField(&pInput->oldConfig, &pOutput->config, &pOutput->configLen);
    } else {
      code = mndXnodeSixStarMergeJobConfig(pInput->oldConfig.ptr, pInput->oldConfig.len, pInput->candidateConfig.ptr,
                                           pInput->candidateConfig.len, pInput->create, pInput->maxConfigLen,
                                           &pOutput->config, &pOutput->configLen, &hasKeep, &hasFrom, &hasTo,
                                           pSixStarError);
    }
    if (code == TSDB_CODE_SUCCESS && viaChanged &&
        (pInput->candidateConfig.ptr == NULL || hasKeep || !hasFrom || !hasTo)) {
      mndXnodeSixStarMergeOutputFree(pOutput);
      code = mndXnodeSixStarError(pSixStarError, XNODE_SIXSTAR_ERROR_CONNECTION_CHANGED);
    }
  } else {
    if (pInput->candidateFrom.ptr == NULL) {
      code = mndXnodeSixStarDupField(&pInput->oldFrom, &pOutput->from, &pOutput->fromLen);
    } else {
      code = mndXnodeSixStarMergeDsn(pInput->oldFrom.ptr, pInput->oldFrom.len, pInput->candidateFrom.ptr,
                                     pInput->candidateFrom.len, pInput->create, pInput->maxFromLen, &pOutput->from,
                                     &pOutput->fromLen, XNODE_SIXSTAR_DIRECTION_FROM, pSixStarError);
    }
    if (code == TSDB_CODE_SUCCESS) {
      if (pInput->candidateTo.ptr == NULL) {
        code = mndXnodeSixStarDupField(&pInput->oldTo, &pOutput->to, &pOutput->toLen);
      } else {
        code = mndXnodeSixStarMergeDsn(pInput->oldTo.ptr, pInput->oldTo.len, pInput->candidateTo.ptr,
                                       pInput->candidateTo.len, pInput->create, pInput->maxToLen, &pOutput->to,
                                       &pOutput->toLen, XNODE_SIXSTAR_DIRECTION_TO, pSixStarError);
      }
    }
  }
  if (code != TSDB_CODE_SUCCESS) mndXnodeSixStarMergeOutputFree(pOutput);
  return code;
}

void mndXnodeSixStarMergeOutputFree(SXnodeSixStarMergeOutput *pOutput) {
  if (pOutput == NULL) return;
  taosMemoryFree(pOutput->from);
  taosMemoryFree(pOutput->to);
  taosMemoryFree(pOutput->config);
  pOutput->from = NULL;
  pOutput->to = NULL;
  pOutput->config = NULL;
  pOutput->fromLen = 0;
  pOutput->toLen = 0;
  pOutput->configLen = 0;
}

static int32_t mndXnodeCheckCreateTaskSixStar(const SMCreateXnodeTaskReq *pCreate) {
  if (tsXnodeDsnProtection == 0) return TSDB_CODE_SUCCESS;
  SXnodeSixStarMergeInput  input = {0};
  SXnodeSixStarMergeOutput output = {0};
  int32_t                  sixStarError = XNODE_SIXSTAR_ERROR_NONE;
  input.create = true;
  input.protectionEnabled = true;
  input.isJob = false;
  input.candidateFrom.ptr = pCreate->source.cstr.ptr;
  input.candidateFrom.len = pCreate->source.cstr.len;
  input.candidateTo.ptr = pCreate->sink.cstr.ptr;
  input.candidateTo.len = pCreate->sink.cstr.len;
  input.maxFromLen = TSDB_XNODE_TASK_SOURCE_LEN;
  input.maxToLen = TSDB_XNODE_TASK_SINK_LEN;
  int32_t code = mndXnodeSixStarMerge(&input, &output, &sixStarError);
  mndXnodeSixStarMergeOutputFree(&output);
  if (code != TSDB_CODE_SUCCESS) {
    mWarn("xnode task:%s, create rejected by dsn protection, code:0x%x:%s, sixStarError:%d", pCreate->name.ptr, code,
          tstrerror(code), sixStarError);
  }
  return code;
}

static int32_t mndXnodeCheckCreateJobSixStar(const SMCreateXnodeJobReq *pCreate) {
  if (tsXnodeDsnProtection == 0) return TSDB_CODE_SUCCESS;
  SXnodeSixStarMergeInput  input = {0};
  SXnodeSixStarMergeOutput output = {0};
  int32_t                  sixStarError = XNODE_SIXSTAR_ERROR_NONE;
  input.create = true;
  input.protectionEnabled = true;
  input.isJob = true;
  input.candidateConfig.ptr = pCreate->config.ptr;
  input.candidateConfig.len = pCreate->config.len;
  input.maxConfigLen = TSDB_XNODE_TASK_JOB_CONFIG_MAX_LEN;
  int32_t code = mndXnodeSixStarMerge(&input, &output, &sixStarError);
  mndXnodeSixStarMergeOutputFree(&output);
  if (code != TSDB_CODE_SUCCESS) {
    mWarn("xnode job on task:%d, create rejected by dsn protection, code:0x%x:%s, sixStarError:%d", pCreate->tid, code,
          tstrerror(code), sixStarError);
  }
  return code;
}

// Merges the ALTER candidate DSNs against the committed object. On accept,
// *ppMergedSource/*ppMergedSink take over the final DSN for each field the
// candidate carries (NULL when the field is not updated); the caller adopts the
// buffers into the new object version.
int32_t mndXnodeMergeUpdateTaskSixStar(const SXnodeTaskObj *pOld, const SMUpdateXnodeTaskReq *pUpdate,
                                          char **ppMergedSource, int32_t *pMergedSourceLen, char **ppMergedSink,
                                          int32_t *pMergedSinkLen) {
  if (ppMergedSource == NULL || pMergedSourceLen == NULL || ppMergedSink == NULL || pMergedSinkLen == NULL) {
    return mndXnodeProtectionError();
  }
  *ppMergedSource = NULL;
  *pMergedSourceLen = 0;
  *ppMergedSink = NULL;
  *pMergedSinkLen = 0;
  if (tsXnodeDsnProtection == 0) return TSDB_CODE_SUCCESS;
  if (pUpdate->source.cstr.ptr == NULL && pUpdate->sink.cstr.ptr == NULL) return TSDB_CODE_SUCCESS;
  SXnodeSixStarMergeInput  input = {0};
  SXnodeSixStarMergeOutput output = {0};
  int32_t                  sixStarError = XNODE_SIXSTAR_ERROR_NONE;
  input.create = false;
  input.protectionEnabled = true;
  input.isJob = false;
  input.oldFrom.ptr = pOld->sourceDsn;
  input.oldFrom.len = pOld->sourceDsn != NULL ? pOld->sourceDsnLen - 1 : 0;
  input.oldTo.ptr = pOld->sinkDsn;
  input.oldTo.len = pOld->sinkDsn != NULL ? pOld->sinkDsnLen - 1 : 0;
  input.oldVia = pOld->via;
  input.candidateVia = pUpdate->via;
  input.candidateFrom.ptr = pUpdate->source.cstr.ptr;
  input.candidateFrom.len = pUpdate->source.cstr.len;
  input.candidateTo.ptr = pUpdate->sink.cstr.ptr;
  input.candidateTo.len = pUpdate->sink.cstr.len;
  input.maxFromLen = TSDB_XNODE_TASK_SOURCE_LEN;
  input.maxToLen = TSDB_XNODE_TASK_SINK_LEN;
  int32_t code = mndXnodeSixStarMerge(&input, &output, &sixStarError);
  if (code == TSDB_CODE_SUCCESS) {
    if (pUpdate->source.cstr.ptr != NULL) {
      *ppMergedSource = output.from;
      *pMergedSourceLen = output.fromLen;
      output.from = NULL;
    }
    if (pUpdate->sink.cstr.ptr != NULL) {
      *ppMergedSink = output.to;
      *pMergedSinkLen = output.toLen;
      output.to = NULL;
    }
  }
  mndXnodeSixStarMergeOutputFree(&output);
  if (code != TSDB_CODE_SUCCESS) {
    mWarn("xnode task:%d, alter rejected by dsn protection, code:0x%x:%s, sixStarError:%d", pUpdate->tid, code,
          tstrerror(code), sixStarError);
  }
  return code;
}

static int32_t mndXnodeMergeUpdateJobSixStar(const SXnodeJobObj *pOld, const SMUpdateXnodeJobReq *pUpdate,
                                             char **ppMergedConfig, int32_t *pMergedConfigLen) {
  if (ppMergedConfig == NULL || pMergedConfigLen == NULL) return mndXnodeProtectionError();
  *ppMergedConfig = NULL;
  *pMergedConfigLen = 0;
  if (tsXnodeDsnProtection == 0) return TSDB_CODE_SUCCESS;
  if (pUpdate->config == NULL) return TSDB_CODE_SUCCESS;
  SXnodeSixStarMergeInput  input = {0};
  SXnodeSixStarMergeOutput output = {0};
  int32_t                  sixStarError = XNODE_SIXSTAR_ERROR_NONE;
  input.create = false;
  input.protectionEnabled = true;
  input.isJob = true;
  input.oldConfig.ptr = pOld->config;
  input.oldConfig.len = pOld->config != NULL ? pOld->configLen - 1 : 0;
  input.candidateConfig.ptr = pUpdate->config;
  input.candidateConfig.len = pUpdate->configLen;
  input.oldVia = pOld->via;
  input.candidateVia = pUpdate->via;
  input.maxConfigLen = TSDB_XNODE_TASK_JOB_CONFIG_MAX_LEN;
  int32_t code = mndXnodeSixStarMerge(&input, &output, &sixStarError);
  if (code == TSDB_CODE_SUCCESS) {
    *ppMergedConfig = output.config;
    *pMergedConfigLen = output.configLen;
    output.config = NULL;
  }
  mndXnodeSixStarMergeOutputFree(&output);
  if (code != TSDB_CODE_SUCCESS) {
    mWarn("xnode job:%d, alter rejected by dsn protection, code:0x%x:%s, sixStarError:%d", pUpdate->jid, code,
          tstrerror(code), sixStarError);
  }
  return code;
}

// Parse the bare `id = N` value pushed into filterTb. Only a complete, positive int32 is
// accepted; anything else falls back to the linear scan.
static bool mndXnodeParseTaskIdFilter(const char *value, int32_t *pId) {
  if (value == NULL || value[0] == '\0') return false;

  char     *end = NULL;
  int64_t v = taosStr2Int64(value, &end, 10);
  if (end == value || *end != '\0' || v <= 0 || v > INT32_MAX) return false;

  *pId = (int32_t)v;
  return true;
}

// Stamp each SHOW page at the source. A local revision and a count can be
// identical on two leaders whose Job assignments differ.
static bool mndXnodeViewCurrent(SMnode *node, int64_t term) {
  return term >= 0 && mndIsLeader(node) && term == mndGetTerm(node);
}

static int32_t mndXnodeShowExecution(SSDataBlock *block, int32_t row, int32_t col,
                                     bool stale, const char *status, const char *reason) {
  if (stale && status != NULL) {
    if (strcasecmp(status, "running") == 0 || strcasecmp(status, "tick") == 0) {
      status = "-";
      reason = "xnoded unavailable; execution unconfirmed";
    } else if ((reason == NULL || reason[0] == '\0') &&
               (strcmp(status, "-") == 0 || strcmp(status, "queued") == 0 ||
                strcmp(status, "stopping") == 0 || strcmp(status, "deleting") == 0)) {
      reason = "xnoded unavailable; execution unconfirmed";
    }
  }

  const char *values[] = {status, reason};
  char buf[VARSTR_HEADER_SIZE + TSDB_XNODE_TASK_REASON_LEN];
  for (int32_t idx = 0; idx < 2; ++idx) {
    SColumnInfoData *column = taosArrayGet(block->pDataBlock, col + idx);
    if (values[idx] == NULL) {
      colDataSetNULL(column, row);
    } else {
      STR_WITH_MAXSIZE_TO_VARSTR(buf, values[idx], column->info.bytes);
      TAOS_CHECK_RETURN(colDataSetVal(column, row, buf, false));
    }
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t mndRetrieveXnodeTasks(SRpcMsg *pReq, SShowObj *pShow, SSDataBlock *pBlock, int32_t rows) {
  SMnode        *pMnode = pReq->info.node;
  SSdb          *pSdb = pMnode->pSdb;
  int32_t        numOfRows = 0;
  int32_t        cols = 0;
  SXnodeTaskObj *pObj = NULL;
  char           buf[VARSTR_HEADER_SIZE + TSDB_XNODE_TASK_SOURCE_LEN];
  int32_t        code = 0;
  SUserObj      *pOperUser = NULL;
  int32_t        pointId = 0;
  bool           pointLookup = mndXnodeParseTaskIdFilter(pShow->filterTb, &pointId);
  if (!pointLookup && pShow->xnodeRetrieveFilterType == XNODE_RETRIEVE_FILTER_ID_EQ &&
      pShow->xnodeRetrieveFilterValue > 0 && pShow->xnodeRetrieveFilterValue <= INT32_MAX) {
    // SHOW XNODE TASKS already pushes the id equality into the show object.
    pointId = (int32_t)pShow->xnodeRetrieveFilterValue;
    pointLookup = true;
  }
  bool           pointFetched = false;
  mDebug("show.type:%d, %s:%d: retrieve xnode tasks with rows: %d", pShow->type, __FILE__, __LINE__, rows);

  int64_t term = mndGetTerm(pMnode);
  if (!mndXnodeViewCurrent(pMnode, term)) return TSDB_CODE_SYN_NOT_LEADER;
  bool control = pShow->xnodeControlColumns != NULL;
  if (control && !mndXnodeTaskControllerRequest(pMnode, pReq)) return TSDB_CODE_MND_NO_RIGHTS;
  TAOS_CHECK_GOTO(mndAcquireUser(pMnode, pReq->info.conn.user, &pOperUser), NULL, _end);
  bool stale = !control && !xnodeMgmtConfirmationFresh(pMnode->clusterId, term, taosGetMonotonicMs());

  while (numOfRows < rows) {
    if (pointLookup) {
      if (pointFetched || pShow->pointConsumed) break;
      pointFetched = true;
      pObj = sdbAcquire(pSdb, SDB_XNODE_TASK, &pointId);
      if (pObj == NULL) {
        // Missing task means an empty result, not an error (design 5.12.2).
        terrno = 0;
        pShow->pointConsumed = true;
        break;
      }
      pShow->pointConsumed = true;
    } else {
      pShow->pIter = sdbFetch(pSdb, SDB_XNODE_TASK, pShow->pIter, (void **)&pObj);
      if (pShow->pIter == NULL) break;
    }

    // Apply the task_id filter before the per-row permission probe. A row that matches the
    // filter still runs the unchanged permission check below.
    if (!mndXnodeShowFilterMatches(pShow->xnodeRetrieveFilterType, pShow->xnodeRetrieveFilterValue, pObj->id, 0)) {
      sdbRelease(pSdb, pObj);
      continue;
    }

    if (!pOperUser->superUser) {
      bool isOwner = pObj->ownerId != 0 && pObj->ownerId == pOperUser->uid;
      // Legacy rows have no immutable owner; preserve the historical createdBy fallback.
      if (pObj->ownerId == 0 && pObj->createdBy != NULL && pObj->createdByLen > 0 &&
          strncmp(pObj->createdBy, pReq->info.conn.user, TSDB_USER_LEN) == 0) {
        isOwner = true;
      }
      if (!isOwner) {
        // Reuse the acquired user to avoid per-task user-table locking.
        bool canShow =
            (0 == mndXnodeCheckTaskObjPrivilegeByUser(pMnode, pOperUser, pObj, PRIV_CM_SHOW));
        if (!canShow) {
          sdbRelease(pSdb, pObj);
          continue;
        }
      }
    }

    // The version and its payload must describe the same row update.
    taosRLockLatch(&pObj->lock);
    cols = 0;
    // id
    SColumnInfoData *pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
    code = colDataSetVal(pColInfo, numOfRows, (const char *)&pObj->id, false);
    if (code != 0) goto _end;

    // name
    buf[0] = 0;
    STR_WITH_MAXSIZE_TO_VARSTR(buf, pObj->name, pShow->pMeta->pSchemas[cols].bytes);
    pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
    code = colDataSetVal(pColInfo, numOfRows, (const char *)buf, false);
    if (code != 0) goto _end;

    // from
    pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
    if (!mndShowColRequested(pShow, MND_XNODE_TASKS_FROM_COL_IDX)) {
      colDataSetNULL(pColInfo, numOfRows);
    } else if (pObj->sourceDsnLen > 0 && pObj->sourceDsn != NULL) {
      if (pShow->xnodeOutputMode == XNODE_SHOW_OUTPUT_PLAINTEXT) {
        // PLAINTEXT keeps the zero-allocation stack path. buf holds at most the
        // stored DSN limit; the show schema is wider (2x) to fit protected output.
        buf[0] = 0;
        STR_WITH_MAXSIZE_TO_VARSTR(buf, pObj->sourceDsn, VARSTR_HEADER_SIZE + TSDB_XNODE_TASK_SOURCE_LEN);
        code = colDataSetVal(pColInfo, numOfRows, (const char *)buf, false);
      } else {
        code = mndXnodeSetDsnShowColumn(pShow, pColInfo, numOfRows, pObj->sourceDsn, pObj->sourceDsnLen - 1,
                                        TSDB_XNODE_TASK_SOURCE_LEN);
      }
      if (code != 0) goto _end;
    } else {
      colDataSetNULL(pColInfo, numOfRows);
    }

    // to
    pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
    if (!mndShowColRequested(pShow, MND_XNODE_TASKS_TO_COL_IDX)) {
      colDataSetNULL(pColInfo, numOfRows);
    } else if (pObj->sinkDsnLen > 0 && pObj->sinkDsn != NULL) {
      if (pShow->xnodeOutputMode == XNODE_SHOW_OUTPUT_PLAINTEXT) {
        buf[0] = 0;
        STR_WITH_MAXSIZE_TO_VARSTR(buf, pObj->sinkDsn, VARSTR_HEADER_SIZE + TSDB_XNODE_TASK_SINK_LEN);
        code = colDataSetVal(pColInfo, numOfRows, (const char *)buf, false);
      } else {
        code = mndXnodeSetDsnShowColumn(pShow, pColInfo, numOfRows, pObj->sinkDsn, pObj->sinkDsnLen - 1,
                                        TSDB_XNODE_TASK_SINK_LEN);
      }
      if (code != 0) goto _end;
    } else {
      colDataSetNULL(pColInfo, numOfRows);
    }

    // parser
    pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
    if (!mndShowColRequested(pShow, MND_XNODE_TASKS_PARSER_COL_IDX)) {
      colDataSetNULL(pColInfo, numOfRows);
    } else if (pObj->parserLen > 0 && pObj->parser != NULL) {
      code = mndSetXnodeBlobColumn(pColInfo, numOfRows, pObj->parser, pObj->parserLen);
      if (code != 0) goto _end;
    } else {
      colDataSetNULL(pColInfo, numOfRows);
    }

    // via
    if (pObj->via != 0) {
      pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
      code = colDataSetVal(pColInfo, numOfRows, (const char *)&pObj->via, false);
      if (code != 0) goto _end;
    } else {
      pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
      colDataSetNULL(pColInfo, numOfRows);
    }

    // xnode_id
    if (pObj->xnodeId != 0) {
      pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
      code = colDataSetVal(pColInfo, numOfRows, (const char *)&pObj->xnodeId, false);
      if (code != 0) goto _end;
    } else {
      pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
      colDataSetNULL(pColInfo, numOfRows);
    }

    const char *visible = pObj->status;
    if (!control && visible != NULL && strcmp(visible, "failing") == 0) visible = "stopping";
    if (!control && visible != NULL && strcmp(visible, "stopping") == 0 &&
        pObj->desiredState == XNODE_TASK_DESIRED_STATE_RUNNING && pObj->planSize == XNODE_PLAN_UNSET) visible = "queued";
    code = mndXnodeShowExecution(pBlock, numOfRows, cols, stale, visible, pObj->reason);
    if (code != 0) goto _end;
    cols += 2;

    // create_by
    if (pObj->createdByLen > 0) {
      buf[0] = 0;
      STR_WITH_MAXSIZE_TO_VARSTR(buf, pObj->createdBy, pShow->pMeta->pSchemas[cols].bytes);
      pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
      code = colDataSetVal(pColInfo, numOfRows, (const char *)buf, false);
      if (code != 0) goto _end;
    } else {
      pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
      colDataSetNULL(pColInfo, numOfRows);
    }

    // labels
    if (pObj->labelsLen > 0) {
      buf[0] = 0;
      STR_WITH_MAXSIZE_TO_VARSTR(buf, pObj->labels, pShow->pMeta->pSchemas[cols].bytes);
      pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
      code = colDataSetVal(pColInfo, numOfRows, (const char *)buf, false);
      if (code != 0) goto _end;
    } else {
      pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
      colDataSetNULL(pColInfo, numOfRows);
    }

    // create_time
    pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
    code = colDataSetVal(pColInfo, numOfRows, (const char *)&pObj->createTime, false);
    if (code != 0) goto _end;

    // update_time
    pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
    code = colDataSetVal(pColInfo, numOfRows, (const char *)&pObj->updateTime, false);
    if (code != 0) goto _end;

    // desired_state
    buf[0] = 0;
    STR_WITH_MAXSIZE_TO_VARSTR(buf, mndXnodeDesiredStateName(pObj->desiredState),
                               pShow->pMeta->pSchemas[cols].bytes);
    pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
    code = colDataSetVal(pColInfo, numOfRows, (const char *)buf, false);
    if (code != 0) goto _end;

    buf[0] = 0;
    STR_WITH_MAXSIZE_TO_VARSTR(buf, mndXnodeTaskTypeName(pObj->type), pShow->pMeta->pSchemas[cols].bytes);
    pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
    code = colDataSetVal(pColInfo, numOfRows, (const char *)buf, false);
    if (code != 0) goto _end;

    if (control) {
      pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
      code = colDataSetVal(pColInfo, numOfRows, (const char *)&pObj->executionVersion, false);
      if (code != 0) goto _end;
      pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
      code = colDataSetVal(pColInfo, numOfRows, (const char *)&pObj->planSize, false);
      if (code != 0) goto _end;
      int64_t revision = mndXnodeViewRevision(pObj);
      pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
      code = colDataSetVal(pColInfo, numOfRows, (const char *)&revision, false);
      if (code != 0) goto _end;
      pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
      code = colDataSetVal(pColInfo, numOfRows, (const char *)&term, false);
      if (code != 0) goto _end;
      pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
      code = mndXnodeInstanceColumn(pColInfo, numOfRows, pObj->xnodeInstanceId);
      if (code != 0) goto _end;
    }
    taosRUnLockLatch(&pObj->lock);
    numOfRows++;
    sdbRelease(pSdb, pObj);
    if (pointLookup) break;  // a single pushed-down id yields at most one row
  }

_end:
  if (code != 0) {
    if (pObj != NULL) taosRUnLockLatch(&pObj->lock);
    sdbRelease(pSdb, pObj);
    mError("failed to retrieve xnode tasks, code:%s", tstrerror(code));
  }
  mndReleaseUser(pMnode, pOperUser);

  // Only failures reported by the protection helpers carry the normalized code
  // and turn the show object sticky; unrelated failures keep their original code.
  if (code == TSDB_CODE_MND_XNODE_DSN_PROTECTION_FAILED) {
    pShow->xnodeProtectionFailed = true;
    return code;
  }

  if (code != 0) return code;
  if (!mndXnodeViewCurrent(pMnode, term)) return TSDB_CODE_SYN_NOT_LEADER;
  pShow->numOfRows += numOfRows;
  return numOfRows;
}

static void mndCancelGetNextXnodeTask(SMnode *pMnode, void *pIter) {
  SSdb *pSdb = pMnode->pSdb;
  sdbCancelFetchByType(pSdb, pIter, SDB_XNODE_TASK);
}

/** xnode job section **/

static int32_t mndAcquireXnodeJobsByTaskId(SMnode *pMnode, int32_t tid, SArray **ppArray) {
  int32_t code = 0;
  SSdb   *pSdb = pMnode->pSdb;

  *ppArray = taosArrayInit(16, sizeof(SXnodeJobObj));
  if (ppArray == NULL) {
    code = TSDB_CODE_MND_RETURN_VALUE_NULL;
    if (terrno != 0) code = terrno;
    goto _exit;
  }

  int32_t idx = 0;
  void   *pIter = NULL;
  while (1) {
    SXnodeJobObj *pJob = NULL;
    pIter = sdbFetch(pSdb, SDB_XNODE_JOB, pIter, (void **)&pJob);
    if (pIter == NULL) break;

    if (pJob->taskId == tid) {
      if (NULL == taosArrayInsert(*ppArray, idx++, pJob)) {
        code = terrno;
        sdbRelease(pSdb, pJob);
        goto _exit;
      }
    }

    sdbRelease(pSdb, pJob);
  }
  sdbCancelFetch(pSdb, pIter);

_exit:
  TAOS_RETURN(code);
}

// Only immutable selection values may outlive the row lock. SDB can update
// an acquired Job in place, including replacing strings and the execution owner.
typedef struct {
  int32_t id;
  int32_t taskId;
  int32_t xnodeId;
  int32_t via;
  int64_t createTime;
  int64_t executionVersion;
} SXnodeJobSelection;

static SXnodeJobSelection mndJobSelectionLocked(const SXnodeJobObj *job) {
  return (SXnodeJobSelection){.id = job->id,
                              .taskId = job->taskId,
                              .xnodeId = job->xnodeId,
                              .via = job->via,
                              .createTime = job->createTime,
                              .executionVersion = job->executionVersion};
}

static SXnodeJobSelection mndJobSelection(SXnodeJobObj *job) {
  taosRLockLatch(&job->lock);
  SXnodeJobSelection selected = mndJobSelectionLocked(job);
  taosRUnLockLatch(&job->lock);
  return selected;
}

static void mndFreeXnodeJob(SXnodeJobObj *pObj) {
  if (NULL == pObj) {
    return;
  }
  if (NULL != pObj->config) {
    taosMemoryFreeClear(pObj->config);
  }
  if (NULL != pObj->reason) {
    taosMemoryFreeClear(pObj->reason);
  }
  if (NULL != pObj->status) {
    taosMemoryFreeClear(pObj->status);
  }
}

SSdbRaw *mndXnodeJobActionEncode(SXnodeJobObj *pObj) {
  int32_t code = 0;
  int32_t lino = 0;
  terrno = TSDB_CODE_OUT_OF_MEMORY;

  if (NULL == pObj) {
    terrno = TSDB_CODE_INVALID_PARA;
    return NULL;
  }

  mDebug("xnode tid:%d, jid:%d, start to encode to raw, row:%p", pObj->taskId, pObj->id, pObj);

  int32_t rawDataLen = sizeof(SXnodeJobObj) + TSDB_XNODE_RESERVE_SIZE + pObj->configLen + pObj->reasonLen +
                       pObj->statusLen + sizeof(int8_t);

  int8_t sver = pObj->executionVersion == 0 ? TSDB_XNODE_VER_NUMBER : TSDB_XNODE_EXEC_VER;
  if (sver == TSDB_XNODE_EXEC_VER && !mndXnodeValidExecution(pObj->executionVersion, pObj->desiredState)) {
    terrno = TSDB_CODE_SDB_INVALID_DATA_CONTENT;
    return NULL;
  }
  SSdbRaw *pRaw = sdbAllocRaw(SDB_XNODE_JOB, sver, rawDataLen);
  if (pRaw == NULL) goto _OVER;

  int32_t dataPos = 0;
  SDB_SET_INT32(pRaw, dataPos, pObj->id, _OVER)
  SDB_SET_INT32(pRaw, dataPos, pObj->taskId, _OVER)
  SDB_SET_INT32(pRaw, dataPos, pObj->configLen, _OVER)
  SDB_SET_BINARY(pRaw, dataPos, pObj->config, pObj->configLen, _OVER)
  SDB_SET_INT32(pRaw, dataPos, pObj->via, _OVER)
  SDB_SET_INT32(pRaw, dataPos, pObj->xnodeId, _OVER)
  SDB_SET_INT32(pRaw, dataPos, pObj->statusLen, _OVER)
  SDB_SET_BINARY(pRaw, dataPos, pObj->status, pObj->statusLen, _OVER)
  SDB_SET_INT32(pRaw, dataPos, pObj->reasonLen, _OVER)
  SDB_SET_BINARY(pRaw, dataPos, pObj->reason, pObj->reasonLen, _OVER)
  SDB_SET_INT64(pRaw, dataPos, pObj->createTime, _OVER)
  SDB_SET_INT64(pRaw, dataPos, pObj->updateTime, _OVER)

  char reserved[TSDB_XNODE_RESERVE_SIZE] = {0};
  if (sver == TSDB_XNODE_EXEC_VER) memcpy(reserved, pObj->xnodeInstanceId, TSDB_XNODE_INSTANCE_BYTES);
  SDB_SET_BINARY(pRaw, dataPos, reserved, sizeof(reserved), _OVER)
  SDB_SET_INT8(pRaw, dataPos, pObj->desiredState, _OVER)
  if (sver == TSDB_XNODE_EXEC_VER) {
    SDB_SET_INT64(pRaw, dataPos, pObj->executionVersion, _OVER)
  }
  SDB_SET_DATALEN(pRaw, dataPos, _OVER)

  terrno = 0;

_OVER:
  if (terrno != 0) {
    mError("xnode tid:%d, jid:%d, failed to encode to raw:%p since %s", pObj->taskId, pObj->id, pRaw, terrstr());
    sdbFreeRaw(pRaw);
    return NULL;
  }

  mTrace("xnode tid:%d, jid:%d, encode to raw:%p, row:%p", pObj->taskId, pObj->id, pRaw, pObj);
  return pRaw;
}

SSdbRow *mndXnodeJobActionDecode(SSdbRaw *pRaw) {
  mDebug("xnode, start to decode from raw:%p", pRaw);
  int32_t code = 0;
  int32_t lino = 0;
  terrno = TSDB_CODE_OUT_OF_MEMORY;
  SSdbRow      *pRow = NULL;
  SXnodeJobObj *pObj = NULL;

  if (NULL == pRaw) {
    terrno = TSDB_CODE_INVALID_PARA;
    return NULL;
  }

  int8_t sver = 0;
  if (sdbGetRawSoftVer(pRaw, &sver) != 0) goto _OVER;

  if (sver != TSDB_XNODE_VER_NUMBER && sver != TSDB_XNODE_EXEC_VER) {
    terrno = TSDB_CODE_SDB_INVALID_DATA_VER;
    goto _OVER;
  }

  pRow = sdbAllocRow(sizeof(SXnodeJobObj));
  if (pRow == NULL) goto _OVER;

  pObj = sdbGetRowObj(pRow);
  if (pObj == NULL) goto _OVER;

  int32_t dataPos = 0;
  SDB_GET_INT32(pRaw, dataPos, &pObj->id, _OVER)
  SDB_GET_INT32(pRaw, dataPos, &pObj->taskId, _OVER)

  SDB_GET_INT32(pRaw, dataPos, &pObj->configLen, _OVER)
  if (pObj->configLen > 0) {
    pObj->config = taosMemoryCalloc(pObj->configLen, 1);
    if (pObj->config == NULL) goto _OVER;
    SDB_GET_BINARY(pRaw, dataPos, pObj->config, pObj->configLen, _OVER)
  }

  SDB_GET_INT32(pRaw, dataPos, &pObj->via, _OVER)
  SDB_GET_INT32(pRaw, dataPos, &pObj->xnodeId, _OVER)
  SDB_GET_INT32(pRaw, dataPos, &pObj->statusLen, _OVER)
  if (pObj->statusLen > 0) {
    pObj->status = taosMemoryCalloc(pObj->statusLen, 1);
    if (pObj->status == NULL) goto _OVER;
    SDB_GET_BINARY(pRaw, dataPos, pObj->status, pObj->statusLen, _OVER)
  }

  SDB_GET_INT32(pRaw, dataPos, &pObj->reasonLen, _OVER)
  if (pObj->reasonLen > 0) {
    pObj->reason = taosMemoryCalloc(pObj->reasonLen, 1);
    if (pObj->reason == NULL) goto _OVER;
    SDB_GET_BINARY(pRaw, dataPos, pObj->reason, pObj->reasonLen, _OVER)
  }

  SDB_GET_INT64(pRaw, dataPos, &pObj->createTime, _OVER)
  SDB_GET_INT64(pRaw, dataPos, &pObj->updateTime, _OVER)

  char reserved[TSDB_XNODE_RESERVE_SIZE] = {0};
  SDB_GET_BINARY(pRaw, dataPos, reserved, sizeof(reserved), _OVER)
  if (sver == TSDB_XNODE_EXEC_VER) memcpy(pObj->xnodeInstanceId, reserved, TSDB_XNODE_INSTANCE_BYTES);
  if (sver == TSDB_XNODE_VER_NUMBER) mndXnodeNormalizeLegacyStatus(&pObj->status, &pObj->statusLen);
  if (dataPos + sizeof(int8_t) <= pRaw->dataLen) {
    SDB_GET_INT8(pRaw, dataPos, &pObj->desiredState, _OVER)
  } else {
    pObj->desiredState = mndXnodeDesiredStateFromStatus(pObj->status);
  }
  if (sver == TSDB_XNODE_EXEC_VER) {
    SDB_GET_INT64(pRaw, dataPos, &pObj->executionVersion, _OVER)
    if (dataPos != pRaw->dataLen || !mndXnodeValidExecution(pObj->executionVersion, pObj->desiredState)) {
      terrno = TSDB_CODE_SDB_INVALID_DATA_CONTENT;
      goto _OVER;
    }
  } else if (pObj->desiredState == XNODE_TASK_DESIRED_STATE_UNKNOWN) {
    pObj->desiredState = mndXnodeDesiredStateFromStatus(pObj->status);
  }

  terrno = 0;

_OVER:
  if (terrno != 0) {
    mError("xnode tid:%d, jid:%d, failed to decode from raw:%p since %s", pObj == NULL ? 0 : pObj->taskId,
           pObj == NULL ? 0 : pObj->id, pRaw, terrstr());
    if (pObj != NULL) {
      taosMemoryFreeClear(pObj->config);
      taosMemoryFreeClear(pObj->reason);
      taosMemoryFreeClear(pObj->status);
    }
    taosMemoryFreeClear(pRow);
    return NULL;
  }

  mTrace("xnode:%d, decode from raw:%p, row:%p", pObj->id, pRaw, pObj);
  return pRow;
}

int32_t mndXnodeJobActionInsert(SSdb *pSdb, SXnodeJobObj *pObj) {
  mndObserveXnodeJobId(pSdb->pMnode, pObj->id);
  if (pSdb != NULL && pObj->executionVersion > 0) {
    atomic_store_8(&pSdb->pMnode->xnodeExecFormatSeen, 1);
  }
  mndObserveXnodeJobChange(pSdb, pObj->taskId, 1);
  mDebug("xnode tid:%d, jid:%d, perform insert action, row:%p", pObj->taskId, pObj->id, pObj);
  return 0;
}

int32_t mndXnodeJobActionDelete(SSdb *pSdb, SXnodeJobObj *pObj) {
  mDebug("xnode tid:%d, jid:%d, perform delete action, row:%p", pObj->taskId, pObj->id, pObj);
  mndFreeXnodeJob(pObj);
  return 0;
}

int32_t mndXnodeJobActionUpdate(SSdb *pSdb, SXnodeJobObj *pOld, SXnodeJobObj *pNew) {
  mDebug("xnode tid:%d, jid:%d, perform update action, old row:%p new row:%p", pOld->taskId, pOld->id, pOld, pNew);

  taosWLockLatch(&pOld->lock);
  if (pOld->executionVersion <= 0 || pOld->executionVersion != pNew->executionVersion ||
      pOld->xnodeId != pNew->xnodeId || pOld->via != pNew->via || pOld->desiredState != pNew->desiredState ||
      !mndXnodeLiveObservation(pOld->status) || !mndXnodeLiveObservation(pNew->status)) {
    mndInvalidateXnodeDrain(pSdb);
  }
  pOld->via = pNew->via;
  pOld->xnodeId = pNew->xnodeId;
  pOld->desiredState = pNew->desiredState;
  pOld->executionVersion = pNew->executionVersion;
  memcpy(pOld->xnodeInstanceId, pNew->xnodeInstanceId, TSDB_XNODE_INSTANCE_BYTES);
  if (pSdb != NULL && pNew->executionVersion > 0) {
    atomic_store_8(&pSdb->pMnode->xnodeExecFormatSeen, 1);
  }
  swapFields(&pNew->statusLen, &pNew->status, &pOld->statusLen, &pOld->status);
  swapFields(&pNew->configLen, &pNew->config, &pOld->configLen, &pOld->config);
  swapFields(&pNew->reasonLen, &pNew->reason, &pOld->reasonLen, &pOld->reason);
  if (pNew->updateTime > pOld->updateTime) {
    pOld->updateTime = pNew->updateTime;
  }
  taosWUnLockLatch(&pOld->lock);
  if (pSdb != NULL) mndObserveXnodeJobChange(pSdb, pOld->taskId, 0);
  return 0;
}

/* xnode user pass actions */
SSdbRaw *mndXnodeUserPassActionEncode(SXnodeUserPassObj *pObj) {
  int32_t code = 0;
  int32_t lino = 0;
  terrno = TSDB_CODE_OUT_OF_MEMORY;

  if (NULL == pObj) {
    terrno = TSDB_CODE_INVALID_PARA;
    return NULL;
  }

  int32_t rawDataLen =
      sizeof(SXnodeUserPassObj) + TSDB_XNODE_RESERVE_SIZE + pObj->userLen + pObj->passLen + pObj->tokenLen;

  SSdbRaw *pRaw = sdbAllocRaw(SDB_XNODE_USER_PASS, TSDB_XNODE_VER_NUMBER, rawDataLen);
  if (pRaw == NULL) goto _OVER;

  int32_t dataPos = 0;
  SDB_SET_INT32(pRaw, dataPos, pObj->id, _OVER)
  SDB_SET_INT32(pRaw, dataPos, pObj->userLen, _OVER)
  SDB_SET_BINARY(pRaw, dataPos, pObj->user, pObj->userLen, _OVER)
  SDB_SET_INT32(pRaw, dataPos, pObj->passLen, _OVER)
  SDB_SET_BINARY(pRaw, dataPos, pObj->pass, pObj->passLen, _OVER)
  SDB_SET_INT32(pRaw, dataPos, pObj->tokenLen, _OVER)
  SDB_SET_BINARY(pRaw, dataPos, pObj->token, pObj->tokenLen, _OVER)
  SDB_SET_INT64(pRaw, dataPos, pObj->createTime, _OVER)
  SDB_SET_INT64(pRaw, dataPos, pObj->updateTime, _OVER)

  SDB_SET_RESERVE(pRaw, dataPos, TSDB_XNODE_RESERVE_SIZE, _OVER)

  terrno = 0;

_OVER:
  if (terrno != 0) {
    mError("xnode user pass:%d, failed to encode to raw:%p since %s", pObj->id, pRaw, terrstr());
    sdbFreeRaw(pRaw);
    return NULL;
  }

  mTrace("xnode user pass:%d, encode to raw:%p, row:%p", pObj->id, pRaw, pObj);
  return pRaw;
}
SSdbRow *mndXnodeUserPassActionDecode(SSdbRaw *pRaw) {
  int32_t code = 0;
  int32_t lino = 0;
  terrno = TSDB_CODE_OUT_OF_MEMORY;
  SSdbRow           *pRow = NULL;
  SXnodeUserPassObj *pObj = NULL;

  if (NULL == pRaw) {
    terrno = TSDB_CODE_INVALID_PARA;
    return NULL;
  }

  int8_t sver = 0;
  if (sdbGetRawSoftVer(pRaw, &sver) != 0) goto _OVER;

  if (sver != TSDB_XNODE_VER_NUMBER) {
    terrno = TSDB_CODE_SDB_INVALID_DATA_VER;
    goto _OVER;
  }

  pRow = sdbAllocRow(sizeof(SXnodeUserPassObj));
  if (pRow == NULL) goto _OVER;

  pObj = sdbGetRowObj(pRow);
  if (pObj == NULL) goto _OVER;

  int32_t dataPos = 0;
  SDB_GET_INT32(pRaw, dataPos, &pObj->id, _OVER)
  SDB_GET_INT32(pRaw, dataPos, &pObj->userLen, _OVER)
  if (pObj->userLen > 0) {
    pObj->user = taosMemoryCalloc(1, pObj->userLen + 1);
    if (pObj->user == NULL) goto _OVER;
    SDB_GET_BINARY(pRaw, dataPos, pObj->user, pObj->userLen, _OVER)
  }
  SDB_GET_INT32(pRaw, dataPos, &pObj->passLen, _OVER)
  if (pObj->passLen > 0) {
    pObj->pass = taosMemoryCalloc(1, pObj->passLen + 1);
    if (pObj->pass == NULL) goto _OVER;
    SDB_GET_BINARY(pRaw, dataPos, pObj->pass, pObj->passLen, _OVER)
  }
  SDB_GET_INT32(pRaw, dataPos, &pObj->tokenLen, _OVER)
  if (pObj->tokenLen > 0) {
    pObj->token = taosMemoryCalloc(1, pObj->tokenLen + 1);
    if (pObj->token == NULL) goto _OVER;
    SDB_GET_BINARY(pRaw, dataPos, pObj->token, pObj->tokenLen, _OVER)
  }
  SDB_GET_INT64(pRaw, dataPos, &pObj->createTime, _OVER)
  SDB_GET_INT64(pRaw, dataPos, &pObj->updateTime, _OVER)

  SDB_GET_RESERVE(pRaw, dataPos, TSDB_XNODE_RESERVE_SIZE, _OVER)

  terrno = 0;

_OVER:
  if (terrno != 0) {
    mError("xnode user pass:%d, failed to decode from raw:%p since %s", pObj == NULL ? 0 : pObj->id, pRaw, terrstr());
    if (pObj != NULL) {
      if (pObj->user != NULL) {
        taosMemoryFreeClear(pObj->user);
      }
      if (pObj->pass != NULL) {
        taosMemoryFreeClear(pObj->pass);
      }
    }
    taosMemoryFreeClear(pRow);
    return NULL;
  }

  mTrace("xnode user pass:%d, decode from raw:%p, row:%p", pObj->id, pRaw, pObj);
  return pRow;
}
int32_t mndXnodeUserPassActionInsert(SSdb *pSdb, SXnodeUserPassObj *pObj) {
  mDebug("xnode user pass:%d, perform insert action, row:%p", pObj->id, pObj);
  return 0;
}
int32_t mndXnodeUserPassActionUpdate(SSdb *pSdb, SXnodeUserPassObj *pOld, SXnodeUserPassObj *pNew) {
  mDebug("xnode user pass:%d, perform update action, old row:%p new row:%p", pOld->id, pOld, pNew);
  taosWLockLatch(&pOld->lock);
  if (pNew->updateTime > pOld->updateTime) {
    pOld->updateTime = pNew->updateTime;
  }
  char* tmp = NULL;
  pOld->userLen = pNew->userLen;
  tmp = pOld->user;
  pOld->user = pNew->user;
  pNew->user = tmp;

  pOld->passLen = pNew->passLen;
  tmp = pOld->pass;
  pOld->pass = pNew->pass;
  pNew->pass = tmp;

  pOld->tokenLen = pNew->tokenLen;
  tmp = pOld->token;
  pOld->token = pNew->token;
  pNew->token = tmp;

  // swapFields(&pNew->userLen, &pNew->user, &pOld->userLen, &pOld->user);
  // swapFields(&pNew->passLen, &pNew->pass, &pOld->passLen, &pOld->pass);
  // swapFields(&pNew->tokenLen, &pNew->token, &pOld->tokenLen, &pOld->token);
  // SXnodeUserPassObj* tmp = pNew;
  // pNew = pOld;
  // pOld = tmp;

  taosWUnLockLatch(&pOld->lock);
  return 0;
}
int32_t mndXnodeUserPassActionDelete(SSdb *pSdb, SXnodeUserPassObj *pObj) {
  mDebug("xnode:%d, perform delete action, row:%p", pObj->id, pObj);
  taosMemoryFreeClear(pObj->user);
  taosMemoryFreeClear(pObj->pass);
  taosMemoryFreeClear(pObj->token);
  return 0;
}

static int32_t mndSetCreateXnodeJobRedoLogs(STrans *pTrans, SXnodeJobObj *pObj) {
  int32_t  code = 0;
  SSdbRaw *pRedoRaw = mndXnodeJobActionEncode(pObj);
  if (pRedoRaw == NULL) {
    code = TSDB_CODE_MND_RETURN_VALUE_NULL;
    if (terrno != 0) code = terrno;
    TAOS_RETURN(code);
  }
  TAOS_CHECK_RETURN(mndTransAppendRedolog(pTrans, pRedoRaw));
  TAOS_CHECK_RETURN(sdbSetRawStatus(pRedoRaw, SDB_STATUS_CREATING));
  TAOS_RETURN(code);
}

static int32_t mndSetCreateXnodeJobUndoLogs(STrans *pTrans, SXnodeJobObj *pObj) {
  int32_t  code = 0;
  SSdbRaw *pUndoRaw = mndXnodeJobActionEncode(pObj);
  if (pUndoRaw == NULL) {
    code = TSDB_CODE_MND_RETURN_VALUE_NULL;
    if (terrno != 0) code = terrno;
    TAOS_RETURN(code);
  }
  TAOS_CHECK_RETURN(mndTransAppendUndolog(pTrans, pUndoRaw));
  TAOS_CHECK_RETURN(sdbSetRawStatus(pUndoRaw, SDB_STATUS_DROPPED));
  TAOS_RETURN(code);
}

static int32_t mndSetCreateXnodeJobCommitLogs(STrans *pTrans, SXnodeJobObj *pObj) {
  int32_t  code = 0;
  SSdbRaw *pCommitRaw = mndXnodeJobActionEncode(pObj);
  if (pCommitRaw == NULL) {
    code = TSDB_CODE_MND_RETURN_VALUE_NULL;
    if (terrno != 0) code = terrno;
    TAOS_RETURN(code);
  }
  TAOS_CHECK_RETURN(mndTransAppendCommitlog(pTrans, pCommitRaw));
  TAOS_CHECK_RETURN(sdbSetRawStatus(pCommitRaw, SDB_STATUS_READY));
  TAOS_RETURN(code);
}

// An active V2 owner can be missing only after a FORCE drop. The operator
// guarantees permanent isolation of that node, not of its separate Agent.
// No pending change, RPC failure or non-ready SDB row proves this.
static int32_t mndCheckXnodeAbsent(SMnode *node, int32_t id) {
  TAOS_CHECK_RETURN(mndCheckXnodeTargetPending(node, 0, false));
  SSdb *sdb = node->pSdb;
  if (id <= 0 || id > sdb->maxId[SDB_XNODE]) return TSDB_CODE_MND_TRANS_CONFLICT;
  SXnodeObj *owner = sdbAcquireNotReadyObj(sdb, SDB_XNODE, &id);
  if (owner != NULL) {
    mndReleaseXnode(node, owner);
    return TSDB_CODE_MND_TRANS_CONFLICT;
  }
  if (terrno != TSDB_CODE_SDB_OBJ_NOT_THERE) return terrno != 0 ? terrno : TSDB_CODE_MND_TRANS_CONFLICT;
  terrno = 0;
  return TSDB_CODE_SUCCESS;
}

typedef struct {
  int32_t planSize;
  char    instanceId[TSDB_XNODE_INSTANCE_BYTES];
} SXnodeAppend;

// The controller signs the expected prefix. Reconstruct it from committed
// membership, never from request order, cached plan progress or max Job ID.
static int32_t mndCheckXnodeAppend(SMnode *node, SRpcMsg *req, SXnodeTaskObj *task,
                                   const SMCreateXnodeJobReq *job, SXnodeAppend *append) {
  if (job->control.ptr == NULL) {
    TAOS_CHECK_RETURN(mndCheckXnodeStateOptions(req, job->status.ptr, job->reason.ptr, true));
    if (task->executionVersion != 0 || mndXnodeTaskDeleting(task)) return TSDB_CODE_MND_XNODE_INVALID_MSG;
    return job->xnodeId > 0 ? mndCheckXnodeTarget(node, job->xnodeId) : TSDB_CODE_SUCCESS;
  }
  if (job->status.ptr != NULL || job->reason.ptr != NULL || job->desiredState.ptr != NULL ||
      job->config.len <= 0 || job->config.len > TSDB_XNODE_TASK_JOB_CONFIG_MAX_LEN ||
      job->config.len != (int32_t)strlen(job->config.ptr) || job->xnodeId <= 0 ||
      job->via != task->via || !mndXnodeTaskControllerRequest(node, req)) {
    return TSDB_CODE_MND_XNODE_INVALID_MSG;
  }
  const char *received = job->control.ptr;
  int32_t n = 0;
  while (*received >= '0' && *received <= '9') {
    int32_t digit = *received++ - '0';
    if (n > (INT32_MAX - digit) / 10) return TSDB_CODE_MND_XNODE_INVALID_MSG;
    n = n * 10 + digit;
  }
  if (n == 0 || *received++ != ':') return TSDB_CODE_MND_XNODE_INVALID_MSG;
  SXnodeBinding binding = {0};
  TAOS_CHECK_RETURN(mndParseXnodeBinding(received, &binding));
  int32_t k = mndXnodeJobCount(task);
  if (task->executionVersion <= 0 || task->desiredState != XNODE_TASK_DESIRED_STATE_RUNNING ||
      mndXnodeTaskDeleting(task) || task->xnodeId != 0 || k < 0 || k >= n ||
      task->planSize != (k == 0 ? XNODE_PLAN_UNSET : n)) {
    return TSDB_CODE_MND_TRANS_CONFLICT;
  }
  int64_t term = mndGetTerm(node);
  int32_t cap = 192 + job->config.len;
  char *message = taosMemoryMalloc(cap);
  if (message == NULL) return terrno;
  int32_t len = snprintf(message, cap, "xnode:job:append:%" PRId64 ":%d:%" PRId64 ":%d:%d:%d:%d:1:%s%s",
                         term, task->id, task->executionVersion, n, k, job->xnodeId, job->via, job->config.ptr,
                         binding.suffix);
  int32_t code = len <= 0 || len >= cap ? TSDB_CODE_MND_XNODE_INVALID_MSG :
                 mndVerifyXnodeDecision(node, term, message, len, binding.proof);
  taosMemoryFree(message);
  if (code != 0) return code;
  TAOS_CHECK_RETURN(mndCheckXnodeTarget(node, job->xnodeId));
  append->planSize = n;
  memcpy(append->instanceId, binding.bytes, TSDB_XNODE_INSTANCE_BYTES);
  return TSDB_CODE_SUCCESS;
}

static int32_t mndCreateXnodeJob(SMnode *pMnode, SRpcMsg *pReq, SMCreateXnodeJobReq *pCreate,
                                 const SXnodeTaskObj *task, const SXnodeAppend *append) {
  int32_t code = -1;
  STrans *pTrans = NULL;

  SXnodeJobObj jobObj = {0};
  int32_t planSize = append->planSize;
  memcpy(jobObj.xnodeInstanceId, append->instanceId, TSDB_XNODE_INSTANCE_BYTES);
  // The first Job in a plan belongs to the Task lifecycle that authorized
  // the plan.  Do not reset it to version 1 when the Task is being
  // re-planned; Job-only moves may subsequently advance this value further.
  jobObj.executionVersion = planSize > 0 ? task->executionVersion : 0;
  jobObj.desiredState = planSize > 0 ? XNODE_TASK_DESIRED_STATE_RUNNING : XNODE_TASK_DESIRED_STATE_STOPPED;
  if (pCreate->desiredState.ptr != NULL) {
    code = mndXnodeParseDesiredState(&pCreate->desiredState, &jobObj.desiredState);
    if (code != TSDB_CODE_SUCCESS) goto _OVER;
  }

  // The cheap length gate runs before the six-star scan so an oversized config
  // is rejected without paying for the full protection scan.
  jobObj.configLen = pCreate->config.len + 1;
  if (jobObj.configLen > TSDB_XNODE_TASK_JOB_CONFIG_MAX_LEN + 1) {
    code = TSDB_CODE_MND_XNODE_TASK_JOB_CONFIG_TOO_LONG;
    goto _OVER;
  }

  // Six-star write-queue authority: reject control markers before the final
  // object exists and before any commit log is encoded.
  TAOS_CHECK_GOTO(mndXnodeCheckCreateJobSixStar(pCreate), NULL, _OVER);

  jobObj.taskId = pCreate->tid;
  jobObj.config = taosMemoryCalloc(1, jobObj.configLen);
  if (jobObj.config == NULL) goto _OVER;
  (void)memcpy(jobObj.config, pCreate->config.ptr, pCreate->config.len);

  jobObj.via = pCreate->via;
  jobObj.xnodeId = pCreate->xnodeId;

  TAOS_CHECK_GOTO(mndReserveXnodeJobId(pMnode, &jobObj.id), NULL, _OVER);
  jobObj.createTime = taosGetTimestampMs();
  jobObj.updateTime = jobObj.createTime;

  mDebug("create xnode job, id:%d, tid:%d, config bytes:%d, time:%" PRId64, jobObj.id, jobObj.taskId,
         jobObj.configLen - 1, jobObj.createTime);

  pTrans = mndXnodeTransCreate(pMnode, TRN_POLICY_ROLLBACK, TRN_CONFLICT_NOTHING, pReq, "create-xnode-job",
                              MND_OPER_CREATE_XNODE_JOB);
  if (pTrans == NULL) {
    code = TSDB_CODE_MND_RETURN_VALUE_NULL;
    if (terrno != 0) code = terrno;
    mInfo("failed to create transaction for xnode-job:%d, code:0x%x:%s", pCreate->tid, code, tstrerror(code));
    goto _OVER;
  }
  mndTransSetSerial(pTrans);

  mInfo("trans:%d, creating xnode task:%d version:%" PRId64 ", job:%d version:%" PRId64 ", xnode:%d, plan size:%d",
        pTrans->id, jobObj.taskId, task->executionVersion, jobObj.id, jobObj.executionVersion, jobObj.xnodeId, planSize);

  TAOS_CHECK_GOTO(mndSetCreateXnodeJobRedoLogs(pTrans, &jobObj), NULL, _OVER);
  TAOS_CHECK_GOTO(mndSetCreateXnodeJobUndoLogs(pTrans, &jobObj), NULL, _OVER);
  TAOS_CHECK_GOTO(mndSetCreateXnodeJobCommitLogs(pTrans, &jobObj), NULL, _OVER);
  if (planSize > 0 && task->planSize == XNODE_PLAN_UNSET) {
    SXnodeTaskObj planned = *task;
    planned.planSize = planSize;
    planned.updateTime = TMAX(jobObj.createTime, task->updateTime + 1);
    TAOS_CHECK_GOTO(mndSetCreateXnodeTaskCommitLogs(pTrans, &planned), NULL, _OVER);
  }
  TAOS_CHECK_GOTO(mndTransPrepare(pMnode, pTrans), NULL, _OVER);

  code = 0;

_OVER:
  mndFreeXnodeJob(&jobObj);
  mndTransDrop(pTrans);
  TAOS_RETURN(code);
}

// Verify both the pinned row and the decision we selected before the barrier.
// A concurrent DROP removes the row; a migration keeps it but changes the owner.
static int32_t mndCheckXnodeJobWrite(SMnode *pMnode, SXnodeJobObj *pinned, const SXnodeJobSelection *expected) {
  TAOS_CHECK_RETURN(mndCheckXnodePending(pMnode, expected->taskId, false));
  SXnodeJobObj *current = mndAcquireXnodeJob(pMnode, expected->id);
  if (current == NULL) return terrno;
  SXnodeJobSelection now = mndJobSelection(current);
  bool same = current == pinned && now.taskId == expected->taskId && now.createTime == expected->createTime &&
              now.xnodeId == expected->xnodeId && now.via == expected->via &&
              now.executionVersion == expected->executionVersion;
  mndReleaseXnodeJob(pMnode, current);
  if (!same) return TSDB_CODE_MND_TRANS_CONFLICT;
  SXnodeTaskObj *parent = mndAcquireXnodeTask(pMnode, expected->taskId);
  if (parent == NULL) return terrno;
  bool compatible = mndXnodeExecutionFormatCompatible(parent->executionVersion, now.executionVersion) &&
                    !mndXnodeTaskDeleting(parent);
  mndReleaseXnodeTask(pMnode, parent);
  return compatible ? TSDB_CODE_SUCCESS : TSDB_CODE_MND_XNODE_INVALID_MSG;
}

static int32_t mndUpdateXnodeJob(SMnode *pMnode, SRpcMsg *pReq, SXnodeJobObj *pOld, SMUpdateXnodeJobReq *pUpdate) {
  SXnodeJobSelection selected = mndJobSelection(pOld);
  TAOS_CHECK_RETURN(mndCheckXnodeJobWrite(pMnode, pOld, &selected));
  TAOS_CHECK_RETURN(mndCheckXnodeStateOptions(pReq, pUpdate->status.ptr, pUpdate->reason, false));
  bool move = pUpdate->xnodeId > 0 && pUpdate->xnodeId != selected.xnodeId;
  bool changeVia = pUpdate->via > 0 && pUpdate->via != selected.via;
  if (selected.executionVersion > 0 &&
      (move || changeVia || pUpdate->desiredState.ptr != NULL || pUpdate->config != NULL)) {
    return TSDB_CODE_MND_XNODE_INVALID_MSG;
  }
  if (move) TAOS_CHECK_RETURN(mndCheckXnodeTarget(pMnode, pUpdate->xnodeId));
  mInfo("xnode job:%d, start to update", pUpdate->jid);
  int32_t      code = -1;
  STrans      *pTrans = NULL;
  SXnodeJobObj jobObj = *pOld;
  bool configChanged = false;
  char   *mergedConfig = NULL;
  int32_t mergedConfigLen = 0;

  jobObj.id = pUpdate->jid;
  if (pUpdate->via > 0) {
    jobObj.via = pUpdate->via;
  }
  if (pUpdate->xnodeId > 0) {
    jobObj.xnodeId = pUpdate->xnodeId;
  }
  if (pUpdate->desiredState.ptr != NULL) {
    code = mndXnodeParseDesiredState(&pUpdate->desiredState, &jobObj.desiredState);
    if (code != TSDB_CODE_SUCCESS) goto _OVER;
  }

  // The cheap length gate runs before the six-star merge so an oversized
  // candidate config is rejected without paying for the merge.
  if (pUpdate->config != NULL && pUpdate->configLen > TSDB_XNODE_TASK_JOB_CONFIG_MAX_LEN) {
    code = TSDB_CODE_MND_XNODE_TASK_JOB_CONFIG_TOO_LONG;
    goto _OVER;
  }

  // Six-star KEEP/REPLACE merge against the committed object, before the final
  // object is assembled and the commit log is encoded.
  code = mndXnodeMergeUpdateJobSixStar(pOld, pUpdate, &mergedConfig, &mergedConfigLen);
  if (code != TSDB_CODE_SUCCESS) goto _OVER;

  if (pUpdate->config != NULL) {
    if (mergedConfig != NULL) {
      jobObj.configLen = mergedConfigLen + 1;
      jobObj.config = mergedConfig;
      mergedConfig = NULL;
    } else {
      jobObj.configLen = pUpdate->configLen + 1;
      jobObj.config = taosMemoryCalloc(1, jobObj.configLen);
      if (jobObj.config == NULL) goto _OVER;
      (void)memcpy(jobObj.config, pUpdate->config, pUpdate->configLen);
    }
    configChanged = true;
  }
  jobObj.updateTime = taosGetTimestampMs();

  pTrans = mndXnodeTransCreate(pMnode, TRN_POLICY_ROLLBACK, TRN_CONFLICT_NOTHING, pReq, "update-xnode",
                              MND_OPER_UPDATE_XNODE_JOB);
  if (pTrans == NULL) {
    code = terrno;
    goto _OVER;
  }
  mInfo("trans:%d, used to update xnode job:%d", pTrans->id, jobObj.id);

  TAOS_CHECK_GOTO(mndSetCreateXnodeJobCommitLogs(pTrans, &jobObj), NULL, _OVER);
  TAOS_CHECK_GOTO(mndTransPrepare(pMnode, pTrans), NULL, _OVER);
  code = 0;

_OVER:
  if (configChanged) {
    taosMemoryFree(jobObj.config);
  }
  taosMemoryFree(mergedConfig);
  mndTransDrop(pTrans);
  TAOS_RETURN(code);
}

void mndReleaseXnodeTaskJob(SMnode *pMnode, SXnodeJobObj *pObj) {
  SSdb *pSdb = pMnode->pSdb;
  sdbRelease(pSdb, pObj);
}

SXnodeJobObj *mndAcquireXnodeJob(SMnode *pMnode, int32_t jid) {
  SXnodeJobObj *pObj = sdbAcquire(pMnode->pSdb, SDB_XNODE_JOB, &jid);
  if (pObj == NULL && terrno == TSDB_CODE_SDB_OBJ_NOT_THERE) {
    terrno = TSDB_CODE_MND_XNODE_JOB_NOT_EXIST;
  }
  return pObj;
}
void mndReleaseXnodeJob(SMnode *pMnode, SXnodeJobObj *pObj) {
  SSdb *pSdb = pMnode->pSdb;
  sdbRelease(pSdb, pObj);
}

static int32_t mndSetDropXnodeJobRedoLogs(STrans *pTrans, SXnodeJobObj *pObj) {
  int32_t  code = 0;
  SSdbRaw *pRedoRaw = mndXnodeJobActionEncode(pObj);
  if (pRedoRaw == NULL) {
    code = terrno;
    return code;
  }

  TAOS_CHECK_RETURN(mndTransAppendRedolog(pTrans, pRedoRaw));
  TAOS_CHECK_RETURN(sdbSetRawStatus(pRedoRaw, SDB_STATUS_DROPPING));

  return code;
}

static int32_t mndSetDropXnodeJobCommitLogs(STrans *pTrans, SXnodeJobObj *pObj) {
  int32_t  code = 0;
  SSdbRaw *pCommitRaw = mndXnodeJobActionEncode(pObj);
  if (pCommitRaw == NULL) {
    code = terrno;
    return code;
  }

  TAOS_CHECK_RETURN(mndTransAppendCommitlog(pTrans, pCommitRaw));
  TAOS_CHECK_RETURN(sdbSetRawStatus(pCommitRaw, SDB_STATUS_DROPPED));
  TAOS_RETURN(code);
}
static int32_t mndSetDropXnodeJobInfoToTrans(STrans *pTrans, SXnodeJobObj *pObj, bool force) {
  if (pObj == NULL) {
    return 0;
  }
  TAOS_CHECK_RETURN(mndSetDropXnodeJobRedoLogs(pTrans, pObj));
  TAOS_CHECK_RETURN(mndSetDropXnodeJobCommitLogs(pTrans, pObj));
  return 0;
}

// Conditional execution changes share the Task write barrier. The command
// identifies one resource; all expected values come from its committed row.
typedef struct {
  const char *operation;
  SXnodeBinding binding;
  int32_t     jobId;  // -1 selects the parent Task itself
  int32_t     target;
  const char *status;
  const char *reason;
} SXnodeExecutionChange;

static int32_t mndParseXnodeChange(const SMUpdateXnodeTaskReq *update, SXnodeExecutionChange *change) {
  const char *cursor = update->control.ptr + strlen(change->operation) + 1;
  if (strncmp(cursor, "-1:", 3) == 0) {
    change->jobId = -1;
    cursor += 3;
  } else {
    if (*cursor < '1' || *cursor > '9') return TSDB_CODE_MND_XNODE_INVALID_MSG;
    int32_t id = 0;
    while (*cursor >= '0' && *cursor <= '9') {
      int32_t digit = *cursor++ - '0';
      if (id > (INT32_MAX - digit) / 10) return TSDB_CODE_MND_XNODE_INVALID_MSG;
      id = id * 10 + digit;
    }
    if (*cursor++ != ':') return TSDB_CODE_MND_XNODE_INVALID_MSG;
    change->jobId = id;
  }
  bool move = strcmp(change->operation, "move") == 0;
  if (move) {
    TAOS_CHECK_RETURN(mndParseXnodeBinding(cursor, &change->binding));
  } else {
    if (strlen(cursor) != 64) return TSDB_CODE_MND_XNODE_INVALID_MSG;
    change->binding.proof = cursor;
  }
  change->target = update->xnodeId;
  change->status = update->status.ptr == NULL ? "" : update->status.ptr;
  change->reason = update->reason.ptr == NULL ? "" : update->reason.ptr;
  bool assign = move || strcmp(change->operation, "reassign") == 0;
  bool report = strcmp(change->operation, "report") == 0 || strcmp(change->operation, "fail") == 0;
  if ((assign ? change->target <= 0 : change->target != 0) ||
      (!report && (update->status.ptr != NULL || update->reason.ptr != NULL)) ||
      (report && update->status.len <= 0) || update->status.len > TSDB_XNODE_STATUS_LEN ||
      update->status.len != (int32_t)strlen(change->status) || update->reason.len > TSDB_XNODE_TASK_REASON_LEN ||
      update->reason.len != (int32_t)strlen(change->reason)) return TSDB_CODE_MND_XNODE_INVALID_MSG;
  return TSDB_CODE_SUCCESS;
}

static bool mndXnodeCanReport(const SXnodeTaskObj *task, const SXnodeJobObj *job,
                             const char *status, bool complete) {
  if (job == NULL && mndXnodeTaskDeleting(task)) return strcmp(task->status, status) == 0;
  if (task->desiredState == XNODE_TASK_DESIRED_STATE_STOPPED) {
    if (job == NULL && task->status != NULL) {
      if (strcmp(task->status, "failing") == 0) return strcmp(status, "failed") == 0;
      if (strcmp(task->status, "failed") == 0 || strcmp(task->status, "stopped") == 0) return false;
    }
    return strcmp(status, "stopping") == 0 || strcmp(status, "stopped") == 0;
  }
  if (mndXnodeControlCompleted(task, job)) return strcmp(status, "completed") == 0;
  if (job == NULL && task->planSize == XNODE_PLAN_UNSET && task->status != NULL &&
      strcmp(task->status, "stopping") == 0) return strcmp(status, "stopping") == 0 || strcmp(status, "queued") == 0;
  if (strcmp(status, "queued") == 0 || strcmp(status, "-") == 0) return true;
  return complete && (strcmp(status, "running") == 0 ||
                      strcmp(status, "tick") == 0 ||
                      strcmp(status, "completed") == 0);
}

static int32_t mndCheckXnodeExecutionChange(SMnode *node, SXnodeTaskObj *task, const SXnodeJobObj *job,
                                            const SXnodeExecutionChange *change) {
  int64_t version = job != NULL ? job->executionVersion : task->executionVersion;
  int32_t owner = job != NULL ? job->xnodeId : task->xnodeId;
  int32_t via = job != NULL ? job->via : task->via;
  int64_t revision = 0;
  bool running = task->desiredState == XNODE_TASK_DESIRED_STATE_RUNNING && !mndXnodeTaskDeleting(task);
  int32_t count = mndXnodeJobCount(task);
  bool complete = count >= 0 && task->planSize == count &&
                  (count > 0 ? task->xnodeId == 0 : job == NULL && task->xnodeId > 0);
  bool release = strcmp(change->operation, "release") == 0;
  bool legacyCleanup = release && task->executionVersion == 0 && version == 0 && mndXnodeTaskDeleting(task);
  if ((!legacyCleanup && task->executionVersion <= 0) || (job != NULL && job->taskId != task->id)) {
    return TSDB_CODE_MND_TRANS_CONFLICT;
  }
  bool absent = strcmp(change->operation, "absent") == 0;
  if (absent) {
    if (version <= 0 || owner <= 0) return TSDB_CODE_MND_TRANS_CONFLICT;
  } else if (release) {
    // A partial plan must be invalidated first. In particular a delayed
    // release must not punch a hole in a now-complete plan.
    if ((!mndXnodeTaskDeleting(task) && (!running || task->planSize != XNODE_PLAN_UNSET)) ||
        (job == NULL && owner <= 0)) return TSDB_CODE_MND_TRANS_CONFLICT;
  } else if (change->target > 0) {
    if (version <= 0 || owner <= 0 || mndXnodeTaskDeleting(task) || (job == NULL && count != 0)) {
      return TSDB_CODE_MND_TRANS_CONFLICT;
    }
    // Completion wins against a previously submitted move: only a new
    // explicit START may run completed work again. A historical reassignment
    // changes the recorded owner only, never the status or restart policy.
    if (strcmp(change->operation, "reassign") == 0) {
      if (change->target == owner || !mndXnodeHistoricalOwner(task, job)) return TSDB_CODE_MND_TRANS_CONFLICT;
    } else if (!running || !complete || mndXnodeControlCompleted(task, job) ||
               (job != NULL && job->desiredState != XNODE_TASK_DESIRED_STATE_RUNNING)) {
      return TSDB_CODE_MND_TRANS_CONFLICT;
    }
    if (version == INT64_MAX) return TSDB_CODE_OUT_OF_RANGE;
  } else {
    if (version <= 0) return TSDB_CODE_MND_TRANS_CONFLICT;
    if (strcmp(change->operation, "fail") == 0) {
      if (!running || !complete || (job == NULL && count != 0) || owner <= 0 ||
          mndXnodeControlCompleted(task, job) || task->executionVersion == INT64_MAX ||
          (job != NULL && job->desiredState != XNODE_TASK_DESIRED_STATE_RUNNING) ||
          strcmp(change->status, "failing") != 0 || change->reason[0] == 0) {
        return TSDB_CODE_MND_TRANS_CONFLICT;
      }
    } else if (!mndXnodeCanReport(task, job, change->status, complete) ||
               (strcmp(change->status, "failed") == 0 &&
                (task->reason == NULL || strcmp(task->reason, change->reason) != 0))) {
      return TSDB_CODE_MND_TRANS_CONFLICT;
    }
    // Unlike moves and releases a report need not change the execution
    // version. Compare the observation as well, even within one execution.
    taosRLockLatch(&task->lock);
    revision = mndXnodeViewRevision(task);
    taosRUnLockLatch(&task->lock);
    if (revision <= 0 || revision == INT64_MAX) return TSDB_CODE_MND_TRANS_CONFLICT;
  }
  int64_t term = mndGetTerm(node);
  char message[TSDB_XNODE_TASK_REASON_LEN + 256] = {0};
  int32_t len = snprintf(message, sizeof(message),
                         "xnode:control:%" PRId64 ":%s:%d:%" PRId64 ":%d:%" PRId64 ":%d:%d:%d:%" PRId64 ":%s:%s%s",
                         term, change->operation, task->id, task->executionVersion, change->jobId,
                         version, owner, via, change->target, revision, change->status, change->reason,
                         change->binding.suffix);
  if (len <= 0 || len >= (int32_t)sizeof(message)) return TSDB_CODE_MND_XNODE_INVALID_MSG;
  TAOS_CHECK_RETURN(mndVerifyXnodeDecision(node, term, message, len, change->binding.proof));
  if (absent) return mndCheckXnodeAbsent(node, owner);
  return change->target > 0 ? mndCheckXnodeTarget(node, change->target) : TSDB_CODE_SUCCESS;
}

static int32_t mndAppendXnodeExecutionChange(STrans *trans, SXnodeTaskObj *task, SXnodeJobObj *job,
                                             const SXnodeExecutionChange *change) {
  // Use only committed configuration. A report may replace the reason
  // (including clearing it) but never the desired state or the owner.
  bool move = strcmp(change->operation, "move") == 0;
  bool report = strcmp(change->operation, "report") == 0;
  bool fail = strcmp(change->operation, "fail") == 0;
  char *status = move ? "queued" : (char *)change->status;
  char *reason = (char *)change->reason;
  if (job != NULL && !fail) {
    if (strcmp(change->operation, "release") == 0) return mndSetDropXnodeJobInfoToTrans(trans, job, false);
    SXnodeJobObj next = *job;
    if (change->target > 0) {
      next.xnodeId = change->target;
      memcpy(next.xnodeInstanceId, change->binding.bytes, TSDB_XNODE_INSTANCE_BYTES);
      next.executionVersion++;
    }
    if (move || report) {
      next.status = status;
      next.statusLen = strlen(status) + 1;
      next.reason = reason;
      next.reasonLen = strlen(reason) + 1;
    }
    next.updateTime = taosGetTimestampMs();
    return mndSetCreateXnodeJobCommitLogs(trans, &next);
  }

  SXnodeTaskObj next = *task;
  if (fail) {
    next.desiredState = XNODE_TASK_DESIRED_STATE_STOPPED;
    next.executionVersion++;
  } else if (!report) {
    next.xnodeId = change->target;
    memcpy(next.xnodeInstanceId, change->binding.bytes, TSDB_XNODE_INSTANCE_BYTES);
    if (change->target > 0) next.executionVersion++;
  }
  if (move || report || fail) {
    next.status = status;
    next.statusLen = strlen(status) + 1;
    next.reason = reason;
    next.reasonLen = strlen(reason) + 1;
  }
  if (task->updateTime == INT64_MAX) return TSDB_CODE_OUT_OF_RANGE;
  next.updateTime = TMAX(taosGetTimestampMs(), task->updateTime + 1);
  return mndSetCreateXnodeTaskCommitLogs(trans, &next);
}

static int32_t mndApplyXnodeExecutionChange(SMnode *node, SRpcMsg *req, SXnodeTaskObj *task,
                                            const SMUpdateXnodeTaskReq *update, const char *operation) {
  if (!mndXnodeControlOnly(task, update) || !mndXnodeTaskControllerRequest(node, req)) {
    return TSDB_CODE_MND_XNODE_INVALID_MSG;
  }
  SXnodeExecutionChange change = {.operation = operation};
  TAOS_CHECK_RETURN(mndParseXnodeChange(update, &change));
  int32_t code = 0;
  SXnodeJobObj *job = NULL;
  STrans *trans = NULL;
  bool drop = change.jobId > 0 && strcmp(operation, "release") == 0;
  ETrnConflct conflict = mndXnodeIsRdbTask(task) ? TRN_CONFLICT_XNODE_RDB : TRN_CONFLICT_NOTHING;
  if (change.jobId > 0) {
    job = mndAcquireXnodeJob(node, change.jobId);
    if (job == NULL) return terrno;
    TAOS_CHECK_GOTO(mndXnodeCheckJobObjPrivilege(node, req->info.conn.user, job, drop ? PRIV_CM_DROP : PRIV_CM_ALTER),
                    NULL, _OVER);
  }
  TAOS_CHECK_GOTO(mndCheckXnodeExecutionChange(node, task, job, &change), NULL, _OVER);
  if (strcmp(operation, "absent") == 0) goto _OVER;
  trans = mndXnodeTransCreate(node, drop ? TRN_POLICY_RETRY : TRN_POLICY_ROLLBACK, conflict, req, "xnode-control",
                             drop ? MND_OPER_DROP_XNODE_JOB
                                  : (job != NULL && strcmp(operation, "fail") != 0 ? MND_OPER_UPDATE_XNODE_JOB
                                                                                  : MND_OPER_UPDATE_XNODE_TASK));
  if (trans == NULL) {
    code = terrno;
    goto _OVER;
  }
  if (drop) mndTransSetSerial(trans);
  mInfo("trans:%d, proposing %s for xnode task:%d version:%" PRId64 ", job:%d version:%" PRId64
        ", owner:%d, target:%d, status:%s",
        trans->id, operation, task->id, task->executionVersion, change.jobId,
        job == NULL ? task->executionVersion : job->executionVersion,
        job == NULL ? task->xnodeId : job->xnodeId, change.target, change.status);
  TAOS_CHECK_GOTO(mndAppendXnodeExecutionChange(trans, task, job, &change), NULL, _OVER);
  TAOS_CHECK_GOTO(mndTransPrepare(node, trans), NULL, _OVER);
  code = TSDB_CODE_ACTION_IN_PROGRESS;

_OVER:
  mndTransDrop(trans);
  if (job != NULL) mndReleaseXnodeJob(node, job);
  return code;
}

static int32_t mndDropXnodeJob(SMnode *pMnode, SRpcMsg *pReq, SXnodeJobObj *pObj,
                               const SXnodeJobSelection *selected) {
  TAOS_CHECK_RETURN(mndCheckXnodeJobWrite(pMnode, pObj, selected));
  if (selected->executionVersion > 0) return TSDB_CODE_MND_XNODE_INVALID_MSG;
  int32_t code = 0;
  int32_t lino = 0;

  STrans *pTrans = mndXnodeTransCreate(pMnode, TRN_POLICY_RETRY, TRN_CONFLICT_NOTHING, pReq, "drop-xnode-job",
                                       MND_OPER_DROP_XNODE_JOB);
  TSDB_CHECK_NULL(pTrans, code, lino, _OVER, terrno);

  mndTransSetSerial(pTrans);
  mInfo("trans:%d, to drop xnode:%d", pTrans->id, pObj->id);

  code = mndSetDropXnodeJobInfoToTrans(pTrans, pObj, false);

  TSDB_CHECK_CODE(code, lino, _OVER);

  code = mndTransPrepare(pMnode, pTrans);

_OVER:
  mndTransDrop(pTrans);
  return code;
}
static int32_t mndProcessCreateXnodeJobReq(SRpcMsg *pReq) {
  mDebug("create xnode job req, content len:%d", pReq->contLen);
  SMnode             *pMnode = pReq->info.node;
  int32_t             code = -1;
  SMCreateXnodeJobReq createReq = {0};
  SXnodeTaskObj      *pTaskObj = NULL;

  code = mndValidateXnodePermissions(pMnode, pReq, MND_OPER_CREATE_XNODE_JOB);
  if (code != TSDB_CODE_SUCCESS) {
    mError("failed check permission for create xnode job, code:%s", tstrerror(code));
    goto _OVER;
  }
  TAOS_CHECK_GOTO(tDeserializeSMCreateXnodeJobReq(pReq->pCont, pReq->contLen, &createReq), NULL, _OVER);
  mDebug("xnode create job on xnode:%d", createReq.xnodeId);

  TAOS_CHECK_GOTO(mndCheckXnodePending(pMnode, createReq.tid, false), NULL, _OVER);
  pTaskObj = mndAcquireXnodeTask(pMnode, createReq.tid);
  if (pTaskObj == NULL) {
    code = TSDB_CODE_MND_XNODE_TASK_NOT_EXIST;
    goto _OVER;
  }
  // check task privilege
  code = mndXnodeCheckTaskObjPrivilege(pMnode, pReq->info.conn.user, pTaskObj, PRIV_CM_ALTER);
  if (code != TSDB_CODE_SUCCESS) {
    mError("user:%s has no privilege on xnode task:%d", pReq->info.conn.user, pTaskObj->id);
    goto _OVER;
  }

  SXnodeAppend append = {.planSize = XNODE_PLAN_UNSET};
  TAOS_CHECK_GOTO(mndCheckXnodeAppend(pMnode, pReq, pTaskObj, &createReq, &append), NULL, _OVER);
  code = mndCreateXnodeJob(pMnode, pReq, &createReq, pTaskObj, &append);
  if (code == 0) code = TSDB_CODE_ACTION_IN_PROGRESS;

_OVER:
  if (code != 0 && code != TSDB_CODE_ACTION_IN_PROGRESS) {
    mError("xnode task job on task id:%d, failed to create since %s", createReq.tid, tstrerror(code));
  }

  mndReleaseXnodeTask(pMnode, pTaskObj);
  tFreeSMCreateXnodeJobReq(&createReq);
  TAOS_RETURN(code);
}

static int32_t mndProcessUpdateXnodeJobReq(SRpcMsg *pReq) {
  SMnode             *pMnode = pReq->info.node;
  int32_t             code = -1;
  SXnodeJobObj       *pObj = NULL;
  SMUpdateXnodeJobReq updateReq = {0};

  code = mndValidateXnodePermissions(pMnode, pReq, MND_OPER_UPDATE_XNODE_JOB);
  if (code != TSDB_CODE_SUCCESS) {
    mError("failed check permission for update xnode job, code:%s", tstrerror(code));
    goto _OVER;
  }
  TAOS_CHECK_GOTO(tDeserializeSMUpdateXnodeJobReq(pReq->pCont, pReq->contLen, &updateReq), NULL, _OVER);

  pObj = mndAcquireXnodeJob(pMnode, updateReq.jid);
  if (pObj == NULL) {
    code = terrno;
    goto _OVER;
  }
  code = mndXnodeCheckJobObjPrivilege(pMnode, pReq->info.conn.user, pObj, PRIV_CM_ALTER);
  if (code != TSDB_CODE_SUCCESS) {
    mError("user:%s has no privilege on xnode job:%d, task:%d", pReq->info.conn.user, pObj->id, pObj->taskId);
    goto _OVER;
  }

  code = mndUpdateXnodeJob(pMnode, pReq, pObj, &updateReq);
  if (code == 0) code = TSDB_CODE_ACTION_IN_PROGRESS;

_OVER:
  if (code != 0 && code != TSDB_CODE_ACTION_IN_PROGRESS) {
    mError("xnode task job on jid:%d, failed to update since %s", updateReq.jid, tstrerror(code));
  }
  mndReleaseXnodeJob(pMnode, pObj);
  tFreeSMUpdateXnodeJobReq(&updateReq);
  TAOS_RETURN(code);

  return 0;
}

static int32_t mndProcessRebalanceXnodeJobReq(SRpcMsg *pReq) {
  SMnode                *pMnode = pReq->info.node;
  int32_t                code = -1;
  SXnodeJobObj          *pObj = NULL;
  SMRebalanceXnodeJobReq rebalanceReq = {0};

  code = mndValidateXnodePermissions(pMnode, pReq, MND_OPER_REBALANCE_XNODE_JOB);
  if (code != TSDB_CODE_SUCCESS) {
    mError("failed check permission for rebalance xnode job, code:%s", tstrerror(code));
    goto _OVER;
  }
  TAOS_CHECK_GOTO(tDeserializeSMRebalanceXnodeJobReq(pReq->pCont, pReq->contLen, &rebalanceReq), NULL, _OVER);
  mDebug("RebalanceXnodeJob with jid:%d, xnode_id:%d, start to rebalance", rebalanceReq.jid, rebalanceReq.xnodeId);

  if (rebalanceReq.jid <= 0) {
    code = TSDB_CODE_INVALID_MSG;
    goto _OVER;
  }

  pObj = mndAcquireXnodeJob(pMnode, rebalanceReq.jid);
  if (pObj == NULL) {
    code = terrno;
    goto _OVER;
  }
  code = mndXnodeCheckJobObjPrivilege(pMnode, pReq->info.conn.user, pObj, PRIV_CM_ALTER);
  if (code != TSDB_CODE_SUCCESS) {
    mError("user:%s has no privilege on xnode job:%d, task:%d", pReq->info.conn.user, pObj->id, pObj->taskId);
    goto _OVER;
  }

  // send request
  char xnodeUrl[TSDB_XNODE_URL_LEN + 1] = {0};
  snprintf(xnodeUrl, TSDB_XNODE_URL_LEN + 1, "%s/rebalance/manual/%d/%d/%d", XNODED_PIPE_SOCKET_URL, pObj->taskId, pObj->id,
           rebalanceReq.xnodeId);
  SXnodedRequestTarget target = {.xnodeId = rebalanceReq.xnodeId, .taskId = pObj->taskId, .jobId = pObj->id};
  (void)mndXnodedRequest(XNODED_REBALANCE_MANUAL, xnodeUrl, target, defaultTimeout, NULL, NULL, NULL);

_OVER:
  if (code != 0 && code != TSDB_CODE_ACTION_IN_PROGRESS) {
    mError("xnode:%d, failed to rebalance xnode job since %s", rebalanceReq.jid, tstrerror(code));
  }
  mndReleaseXnodeJob(pMnode, pObj);
  tFreeSMRebalanceXnodeJobReq(&rebalanceReq);
  TAOS_RETURN(code);
}

typedef struct {
  SValueNode nd;
  bool       shouldFree;
} SXndRefValueNode;

static void freeSXndRefValueNode(void *pNode) {
  if (pNode == NULL) return;

  SXndRefValueNode *pRefNode = (SXndRefValueNode *)pNode;
  if (pRefNode->shouldFree) {
    taosMemoryFreeClear(pRefNode->nd.datum.p);
  }
}

typedef struct {
  SArray   *stack;
  SHashObj *pMap;
  int32_t   code;
} SXndWhereContext;

void freeSXndWhereContext(SXndWhereContext *pCtx) {
  if (pCtx == NULL) return;

  if (pCtx->pMap != NULL) {
    taosHashCleanup(pCtx->pMap);
    pCtx->pMap = NULL;
  }
  if (pCtx->stack != NULL) {
    for (int32_t i = 0; i < pCtx->stack->size; i++) {
      SXndRefValueNode *pRefNode = (SXndRefValueNode *)taosArrayGet(pCtx->stack, i);
      if (pRefNode != NULL) {
        freeSXndRefValueNode(pRefNode);
      }
    }
    taosArrayDestroy(pCtx->stack);
    pCtx->stack = NULL;
  }
}

static SHashObj *convertJob2Map(const SXnodeJobObj *pJob) {
  SHashObj *pMap = taosHashInit(256, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), false, HASH_ENTRY_LOCK);
  if (pMap == NULL) {
    return NULL;
  }
  taosHashSetFreeFp(pMap, freeSXndRefValueNode);
  // id
  SXndRefValueNode id = {0};
  id.nd.node.type = QUERY_NODE_VALUE;
  id.nd.node.resType.type = TSDB_DATA_TYPE_UBIGINT;
  id.nd.datum.u = pJob->id;
  int32_t code = taosHashPut(pMap, "id", strlen("id") + 1, &id, sizeof(SXndRefValueNode));
  if (code != 0) {
    taosHashCleanup(pMap);
    return NULL;
  }
  // task id
  SXndRefValueNode taskId = {0};
  taskId.nd.node.type = QUERY_NODE_VALUE;
  taskId.nd.node.resType.type = TSDB_DATA_TYPE_UBIGINT;
  taskId.nd.datum.u = pJob->taskId;
  if (pJob->taskId == 0) {
    taskId.nd.isNull = true;
  }
  code = taosHashPut(pMap, "task_id", strlen("task_id") + 1, &taskId, sizeof(SXndRefValueNode));
  if (code != 0) {
    taosHashCleanup(pMap);
    return NULL;
  }
  // via
  SXndRefValueNode via = {0};
  via.nd.node.type = QUERY_NODE_VALUE;
  via.nd.node.resType.type = TSDB_DATA_TYPE_UBIGINT;
  via.nd.datum.u = pJob->via;
  if (pJob->via == 0) {
    via.nd.isNull = true;
  }
  code = taosHashPut(pMap, "via", strlen("via") + 1, &via, sizeof(SXndRefValueNode));
  if (code != 0) {
    taosHashCleanup(pMap);
    return NULL;
  }
  // xnode id
  SXndRefValueNode xnodeId = {0};
  xnodeId.nd.node.type = QUERY_NODE_VALUE;
  xnodeId.nd.node.resType.type = TSDB_DATA_TYPE_UBIGINT;
  xnodeId.nd.datum.u = pJob->xnodeId;
  if (pJob->xnodeId == 0) {
    xnodeId.nd.isNull = true;
  }
  code = taosHashPut(pMap, "xnode_id", strlen("xnode_id") + 1, &xnodeId, sizeof(SXndRefValueNode));
  if (code != 0) {
    taosHashCleanup(pMap);
    return NULL;
  }
  // config
  SXndRefValueNode config = {0};
  config.nd.node.type = QUERY_NODE_VALUE;
  if (pJob->configLen > 0) {
    config.nd.node.resType.type = TSDB_DATA_TYPE_BINARY;
    config.nd.datum.p = taosStrndupi(pJob->config, strlen(pJob->config) + 1);
    config.shouldFree = true;
    code = taosHashPut(pMap, "config", strlen("config") + 1, &config, sizeof(SXndRefValueNode));
  } else {
    config.nd.node.resType.type = TSDB_DATA_TYPE_BINARY;
    config.nd.datum.p = NULL;
    config.nd.isNull = true;
    code = taosHashPut(pMap, "config", strlen("config") + 1, &config, sizeof(SXndRefValueNode));
  }
  if (code != 0) {
    taosHashCleanup(pMap);
    return NULL;
  }
  // status
  SXndRefValueNode status = {0};
  status.nd.node.type = QUERY_NODE_VALUE;
  if (pJob->statusLen > 0) {
    status.nd.node.resType.type = TSDB_DATA_TYPE_BINARY;
    status.nd.datum.p = taosStrndupi(pJob->status, strlen(pJob->status) + 1);
    status.shouldFree = true;
    code = taosHashPut(pMap, "status", strlen("status") + 1, &status, sizeof(SXndRefValueNode));
  } else {
    status.nd.node.resType.type = TSDB_DATA_TYPE_BINARY;
    status.nd.datum.p = NULL;
    status.nd.isNull = true;
    code = taosHashPut(pMap, "status", strlen("status") + 1, &status, sizeof(SXndRefValueNode));
  }
  if (code != 0) {
    taosHashCleanup(pMap);
    return NULL;
  }
  // reason
  SXndRefValueNode reason = {0};
  reason.nd.node.type = QUERY_NODE_VALUE;
  if (pJob->reasonLen > 0) {
    reason.nd.node.resType.type = TSDB_DATA_TYPE_BINARY;
    reason.nd.datum.p = taosStrndupi(pJob->reason, strlen(pJob->reason) + 1);
    reason.shouldFree = true;
    code = taosHashPut(pMap, "reason", strlen("reason") + 1, &reason, sizeof(SXndRefValueNode));
  } else {
    reason.nd.node.resType.type = TSDB_DATA_TYPE_BINARY;
    reason.nd.datum.p = NULL;
    reason.nd.isNull = true;
    code = taosHashPut(pMap, "reason", strlen("reason") + 1, &reason, sizeof(SXndRefValueNode));
  }
  if (code != 0) {
    taosHashCleanup(pMap);
    return NULL;
  }
  // desired_state
  SXndRefValueNode desiredState = {0};
  desiredState.nd.node.type = QUERY_NODE_VALUE;
  desiredState.nd.node.resType.type = TSDB_DATA_TYPE_BINARY;
  desiredState.nd.datum.p = (void *)mndXnodeDesiredStateName(pJob->desiredState);
  code = taosHashPut(pMap, "desired_state", strlen("desired_state") + 1, &desiredState,
                     sizeof(SXndRefValueNode));
  if (code != 0) {
    taosHashCleanup(pMap);
    return NULL;
  }
  // create time
  SXndRefValueNode createTime = {0};
  createTime.nd.node.type = QUERY_NODE_VALUE;
  createTime.nd.node.resType.type = TSDB_DATA_TYPE_BINARY;
  createTime.nd.datum.p = taosMemoryCalloc(1, TD_TIME_STR_LEN);
  createTime.nd.datum.p =
      formatTimestampLocal(createTime.nd.datum.p, TD_TIME_STR_LEN, pJob->createTime, TSDB_TIME_PRECISION_MILLI);
  createTime.shouldFree = true;
  code = taosHashPut(pMap, "create_time", strlen("create_time") + 1, &createTime, sizeof(SXndRefValueNode));
  if (code != 0) {
    taosHashCleanup(pMap);
    return NULL;
  }
  // update time
  SXndRefValueNode updateTime = {0};
  updateTime.nd.node.type = QUERY_NODE_VALUE;
  updateTime.nd.node.resType.type = TSDB_DATA_TYPE_BINARY;
  updateTime.nd.datum.p = taosMemoryCalloc(1, TD_TIME_STR_LEN);
  updateTime.nd.datum.p =
      formatTimestampLocal(updateTime.nd.datum.p, TD_TIME_STR_LEN, pJob->updateTime, TSDB_TIME_PRECISION_MILLI);
  updateTime.shouldFree = true;
  code = taosHashPut(pMap, "update_time", strlen("update_time") + 1, &updateTime, sizeof(SXndRefValueNode));
  return pMap;
}

typedef bool (*FOpCmp)(SValueNode *pval1, SValueNode *pval2);

#define XNODE_DEF_OP_FUNC(NAME, OP)                             \
  static bool NAME(SValueNode *pval1, SValueNode *pval2) {      \
    switch (pval1->node.resType.type) {                         \
      case TSDB_DATA_TYPE_BOOL:                                 \
        return pval1->datum.b OP pval2->datum.b;                \
      case TSDB_DATA_TYPE_UBIGINT:                              \
        return pval1->datum.u OP pval2->datum.u;                \
      case TSDB_DATA_TYPE_BIGINT:                               \
        return pval1->datum.i OP pval2->datum.i;                \
      case TSDB_DATA_TYPE_FLOAT:                                \
        return pval1->datum.d OP pval2->datum.d;                \
      case TSDB_DATA_TYPE_BINARY: {                             \
        if (pval1->datum.p == NULL || pval2->datum.p == NULL) { \
          return pval1->datum.p OP pval2->datum.p;              \
        }                                                       \
        return strcmp(pval1->datum.p, pval2->datum.p) OP 0;     \
      }                                                         \
      default:                                                  \
        return false;                                           \
    }                                                           \
  }

XNODE_DEF_OP_FUNC(op_greater_than, >)
XNODE_DEF_OP_FUNC(op_greater_equal, >=)
XNODE_DEF_OP_FUNC(op_lower_than, <)
XNODE_DEF_OP_FUNC(op_lower_equal, <=)
XNODE_DEF_OP_FUNC(op_equal, ==)
XNODE_DEF_OP_FUNC(op_not_equal, !=)

static int32_t call_op_cmp(SXndWhereContext *pctx, FOpCmp opFn) {
  int32_t     code = 0;
  SValueNode *pval2 = (SValueNode *)taosArrayPop(pctx->stack);
  SValueNode *pval1 = (SValueNode *)taosArrayPop(pctx->stack);
  bool        ret = false;

  // Defense-in-depth: a malformed AST could push fewer operands than an operator
  // consumes; taosArrayPop returns NULL on an empty stack, so reject instead of
  // dereferencing a NULL SValueNode.
  if (pval1 == NULL || pval2 == NULL) {
    mError("xnode evaluate where cond: operator with missing operand (NULL stack pop)");
    code = TSDB_CODE_MND_XNODE_INVALID_MSG;
    goto _OVER;
  }

  if (pval1->node.type != pval2->node.type) {
    code = TSDB_CODE_MND_XNODE_WHERE_COL_TYPE_DIFF;
    mError("xnode type not same, v1 type: %d, v2 type: %d", pval1->node.type, pval2->node.type);
    goto _OVER;
  } else {
    mDebug("xnode type v1:%d, is null: %d, UB: %" PRIu64 ", v2 type: %d, is null: %d, UB: %" PRIu64, pval1->node.type,
           pval1->isNull, pval1->datum.u, pval2->node.type, pval2->isNull, pval2->datum.u);

    ret = (*opFn)(pval1, pval2);
  }
  SXndRefValueNode pval = {0};
  pval.nd.node.type = QUERY_NODE_VALUE;
  pval.nd.node.resType.type = TSDB_DATA_TYPE_BOOL;
  pval.nd.datum.b = ret;
  if (NULL == taosArrayPush(pctx->stack, &pval)) {
    mError("xnode evaluate walker array push error: %s", tstrerror(terrno));
    code = terrno;
    goto _OVER;
  }

_OVER:
  if (pval1 != NULL) freeSXndRefValueNode((SXndRefValueNode *)pval1);
  if (pval2 != NULL) freeSXndRefValueNode((SXndRefValueNode *)pval2);
  TAOS_RETURN(code);
}

#define XND_WALKER_CHECK_GOTO(CMD, LABEL)    \
  do {                                       \
    pctx->code = (CMD);                      \
    if ((pctx->code != TSDB_CODE_SUCCESS)) { \
      goto LABEL;                            \
    }                                        \
  } while (0);

static EDealRes evaluateWaker(SNode *pNode, void *pWhereCtx) {
  int32_t           code = 0;
  SXndWhereContext *pctx = (SXndWhereContext *)pWhereCtx;

  if (nodeType(pNode) == QUERY_NODE_COLUMN) {
    SColumnNode *colNode = (SColumnNode *)pNode;
    SXndRefValueNode *pval =
        (SXndRefValueNode *)taosHashGet(pctx->pMap, colNode->colName, strlen(colNode->colName) + 1);
    if (pval == NULL) {
      mError("xnode evaluateWhereCond hash get error: %s", tstrerror(terrno));
      pctx->code = TSDB_CODE_MND_XNODE_WHERE_COL_NOT_EXIST;
      return DEAL_RES_END;
    }
    if (NULL == taosArrayPush(pctx->stack, pval)) {
      mError("xnode evaluate walker array push error: %s", tstrerror(terrno));
      pctx->code = TSDB_CODE_FAILED;
      return DEAL_RES_END;
    }
    return DEAL_RES_CONTINUE;
  }
  if (nodeType(pNode) == QUERY_NODE_VALUE) {
    SValueNode *pval = (SValueNode *)pNode;
    if (pval->node.resType.type == TSDB_DATA_TYPE_UBIGINT) {
      pval->datum.u = taosStr2Int64(pval->literal, NULL, 10);
    }
    if (pval->node.resType.type == TSDB_DATA_TYPE_BINARY) {
      // Defense-in-depth: a NULL literal would make strlen() segfault below.
      if (pval->literal == NULL) {
        mError("xnode evaluate where cond: binary value node with NULL literal");
        pctx->code = TSDB_CODE_MND_XNODE_INVALID_MSG;
        return DEAL_RES_END;
      }
      if (pval->datum.p == NULL) {
        pval->datum.p = taosStrndupi(pval->literal, strlen(pval->literal) + 1);
      }
    }
    if (pval->node.resType.type == TSDB_DATA_TYPE_NULL) {
      pval->isNull = true;
      pval->datum.p = NULL;
    }
    if (pval->node.resType.type == TSDB_DATA_TYPE_BOOL) {
      // Defense-in-depth: a NULL literal would make pval->literal[0] segfault below.
      if (pval->literal == NULL) {
        mError("xnode evaluate where cond: bool value node with NULL literal");
        pctx->code = TSDB_CODE_MND_XNODE_INVALID_MSG;
        return DEAL_RES_END;
      }
      pval->datum.b = pval->literal[0] == 't' || pval->literal[0] == 'T';
    }
    SXndRefValueNode refVal = {0};
    refVal.nd = *pval;
    refVal.shouldFree = false;
    if (NULL == taosArrayPush(pctx->stack, &refVal)) {
      mError("xnode evaluate walker array push error: %s", tstrerror(terrno));
      pctx->code = TSDB_CODE_FAILED;
      return DEAL_RES_END;
    }
    return DEAL_RES_CONTINUE;
  }

  if (nodeType(pNode) == QUERY_NODE_OPERATOR) {
    SOperatorNode *opNode = (SOperatorNode *)pNode;
    switch (opNode->opType) {
      case OP_TYPE_GREATER_THAN: {
        XND_WALKER_CHECK_GOTO(call_op_cmp(pctx, op_greater_than), _exit);
        break;
      }
      case OP_TYPE_GREATER_EQUAL: {
        XND_WALKER_CHECK_GOTO(call_op_cmp(pctx, op_greater_equal), _exit);
        break;
      }
      case OP_TYPE_LOWER_THAN: {
        XND_WALKER_CHECK_GOTO(call_op_cmp(pctx, op_lower_than), _exit);
        break;
      }
      case OP_TYPE_LOWER_EQUAL: {
        XND_WALKER_CHECK_GOTO(call_op_cmp(pctx, op_lower_equal), _exit);
        break;
      }
      case OP_TYPE_EQUAL: {
        XND_WALKER_CHECK_GOTO(call_op_cmp(pctx, op_equal), _exit);
        break;
      }
      case OP_TYPE_NOT_EQUAL: {
        XND_WALKER_CHECK_GOTO(call_op_cmp(pctx, op_not_equal), _exit);
        break;
      }
      default:
        pctx->code = TSDB_CODE_MND_XNODE_WHERE_OP_NOT_SUPPORT;
        return DEAL_RES_CONTINUE;
    }
    return DEAL_RES_CONTINUE;
  }

  if (nodeType(pNode) == QUERY_NODE_LOGIC_CONDITION) {
    SLogicConditionNode *logicNode = (SLogicConditionNode *)pNode;
    SXndRefValueNode     pval = {0};
    pval.nd.node.type = QUERY_NODE_VALUE;
    pval.nd.node.resType.type = TSDB_DATA_TYPE_BOOL;

    switch (logicNode->condType) {
      case LOGIC_COND_TYPE_AND: {
        SValueNode *pval2 = (SValueNode *)taosArrayPop(pctx->stack);
        SValueNode *pval1 = (SValueNode *)taosArrayPop(pctx->stack);

        // Defense-in-depth against malformed AST (should be caught by validation).
        if (pval1 == NULL || pval2 == NULL) {
          mError("xnode evaluate where cond: AND with missing operand (NULL stack pop)");
          pctx->code = TSDB_CODE_MND_XNODE_INVALID_MSG;
          return DEAL_RES_END;
        }

        pval.nd.datum.b = pval1->datum.b && pval2->datum.b;
        if (NULL == taosArrayPush(pctx->stack, &pval)) {
          mError("xnode walker AND array push err: %s", tstrerror(terrno));
          pctx->code = TSDB_CODE_FAILED;
          return DEAL_RES_END;
        }

        freeSXndRefValueNode((SXndRefValueNode *)pval1);
        freeSXndRefValueNode((SXndRefValueNode *)pval2);
        break;
      }
      case LOGIC_COND_TYPE_OR: {
        SValueNode *pval2 = (SValueNode *)taosArrayPop(pctx->stack);
        SValueNode *pval1 = (SValueNode *)taosArrayPop(pctx->stack);

        // Defense-in-depth against malformed AST (should be caught by validation).
        if (pval1 == NULL || pval2 == NULL) {
          mError("xnode evaluate where cond: OR with missing operand (NULL stack pop)");
          pctx->code = TSDB_CODE_MND_XNODE_INVALID_MSG;
          return DEAL_RES_END;
        }

        pval.nd.datum.b = pval1->datum.b || pval2->datum.b;
        if (NULL == taosArrayPush(pctx->stack, &pval)) {
          mError("xnode walker OR array push err: %s", tstrerror(terrno));
          pctx->code = TSDB_CODE_FAILED;
          return DEAL_RES_END;
        }

        freeSXndRefValueNode((SXndRefValueNode *)pval1);
        freeSXndRefValueNode((SXndRefValueNode *)pval2);
        break;
      }
      case LOGIC_COND_TYPE_NOT: {
        SValueNode *pval1 = (SValueNode *)taosArrayPop(pctx->stack);

        // Defense-in-depth against malformed AST (should be caught by validation).
        if (pval1 == NULL) {
          mError("xnode evaluate where cond: NOT with missing operand (NULL stack pop)");
          pctx->code = TSDB_CODE_MND_XNODE_INVALID_MSG;
          return DEAL_RES_END;
        }

        pval.nd.datum.b = !pval1->datum.b;
        if (NULL == taosArrayPush(pctx->stack, &pval)) {
          mError("xnode walker NOT array push err: %s", tstrerror(terrno));
          pctx->code = TSDB_CODE_FAILED;
          return DEAL_RES_END;
        }

        freeSXndRefValueNode((SXndRefValueNode *)pval1);
        break;
      }
      default:
        break;
    }
    return DEAL_RES_CONTINUE;
  }

  pctx->code = TSDB_CODE_MND_XNODE_INVALID_MSG;

_exit:
  return DEAL_RES_END;
}

static bool evaluateWhereCond(SNode *pWhere, SHashObj *pDataMap, int32_t *code) {
  bool             ret = false;
  SXndWhereContext ctx = {0};

  ctx.pMap = pDataMap;
  ctx.stack = taosArrayInit(64, sizeof(SXndRefValueNode));
  if (ctx.stack == NULL) {
    mError("xnode evaluateWhereCond error: %s", tstrerror(terrno));
    *code = terrno;
    goto _exit;
  }

  // walkexpr pnode
  nodesWalkExprPostOrder(pWhere, evaluateWaker, &ctx);
  if (ctx.code != TSDB_CODE_SUCCESS) {
    *code = ctx.code;
    mError("xnode walkExpr error: %s", tstrerror(ctx.code));
    goto _exit;
  }
  SValueNode *pval = taosArrayGetLast(ctx.stack);
  if (pval == NULL) {
    *code = terrno;
    mError("xnode evaluateWhereCond error: %s", tstrerror(terrno));
    goto _exit;
  }
  mDebug("xnode ctx stack size:%lu, last nd type:%d, bool:%d", ctx.stack->size, pval->node.type, pval->datum.b);
  ret = pval->datum.b;

_exit:
  freeSXndWhereContext(&ctx);
  return ret;
}

/*
 * Bounds on a peer-supplied WHERE AST string.
 *
 * The AST is parsed from JSON by nodesStringToNode() -> makeNodeByJson(), which recurses one C
 * stack frame per nested node (pLeft/pRight of an Operator, each element of a LogicCondition's
 * Parameters array, etc.). That recursion DEPTH equals the JSON nesting depth, so a deeply
 * nested (e.g. many nested AND/NOT) AST would overflow the C stack DURING CONVERSION - BEFORE
 * the evaluator or this validator ever runs. We therefore reject over-long / over-deep input up
 * front with an O(n), fully iterative scan that itself uses no recursion.
 */
#define XNODE_WHERE_AST_MAX_LEN   (16 * 1024)  // 16 KiB: a WHERE clause is tiny
#define XNODE_WHERE_AST_MAX_DEPTH 256           // hard cap on nested {}/[] levels

/*
 * Iteratively check the raw AST JSON string for length and maximum nesting depth.
 * Braces/brackets that appear inside string literals are ignored (tracked via inStr) so a
 * literal value containing '{' does not inflate the depth. Returns
 * TSDB_CODE_MND_XNODE_INVALID_MSG when the bounds are exceeded.
 */
static int32_t mndXnodeCheckWhereAstString(const char *ast) {
  if (ast == NULL) {
    return TSDB_CODE_SUCCESS;
  }
  size_t len = strlen(ast);
  if (len > XNODE_WHERE_AST_MAX_LEN) {
    mError("xnode where ast too long: %zu bytes (max %d)", len, XNODE_WHERE_AST_MAX_LEN);
    return TSDB_CODE_MND_XNODE_INVALID_MSG;
  }
  int  depth = 0;
  int  maxDepth = 0;
  bool inStr = false;
  for (size_t i = 0; i < len; ++i) {
    char c = ast[i];
    if (inStr) {
      if (c == '\\') {
        i++;  // skip the escaped character
        continue;
      }
      if (c == '"') inStr = false;
      continue;
    }
    if (c == '"') {
      inStr = true;
    } else if (c == '{' || c == '[') {
      depth++;
      if (depth > maxDepth) maxDepth = depth;
      if (depth > XNODE_WHERE_AST_MAX_DEPTH) {
        mError("xnode where ast nesting depth %d exceeds max %d", depth, XNODE_WHERE_AST_MAX_DEPTH);
        return TSDB_CODE_MND_XNODE_INVALID_MSG;
      }
    } else if (c == '}' || c == ']') {
      if (depth > 0) depth--;
    }
  }
  return TSDB_CODE_SUCCESS;
}

/*
 * Validate the decoded WHERE AST before the post-order evaluator runs over it.
 *
 * The WHERE clause of DROP/REBALANCE XNODE JOB is shipped to the mnode as a peer-supplied
 * serialized AST string (CowStr `ast`). nodesStringToNode / jsonToNodeObject reconstruct any
 * node type from JSON and tolerate structurally incomplete trees: an OPERATOR node may be
 * missing its Left/Right child, a LOGIC_CONDITION may carry the wrong number of operands, and
 * a VALUE node may carry a NULL literal. The evaluator (call_op_cmp / evaluateWaker) assumes
 * the well-formed tree that the SQL parser would produce and dereferences taosArrayPop results
 * and pval->literal without checks, which produces deterministic NULL-pointer dereferences and
 * segfaults the mnode leader.
 *
 * This function enforces exactly the structural invariants the evaluator relies on and rejects
 * any malformed tree up front with TSDB_CODE_MND_XNODE_INVALID_MSG, so the RPC returns an error
 * instead of crashing. `depth` guards against pathological trees that somehow survive the
 * pre-parse length/nesting check (defense-in-depth); the real stack-overflow protection is
 * mndXnodeCheckWhereAstString(), applied before nodesStringToNode().
 */
static int32_t mndXnodeValidateWhereAst(SNode *pNode, int32_t depth) {
  if (depth > XNODE_WHERE_AST_MAX_DEPTH) {
    mError("xnode validate where ast: exceeded max depth %d", XNODE_WHERE_AST_MAX_DEPTH);
    return TSDB_CODE_MND_XNODE_INVALID_MSG;
  }
  if (pNode == NULL) {
    mError("xnode validate where ast: NULL node");
    return TSDB_CODE_MND_XNODE_INVALID_MSG;
  }

  switch (nodeType(pNode)) {
    case QUERY_NODE_COLUMN:
      // Column existence is validated later when the per-job map lookup happens.
      return TSDB_CODE_SUCCESS;

    case QUERY_NODE_VALUE: {
      SValueNode *pVal = (SValueNode *)pNode;
      // The evaluator dereferences pval->literal for BINARY (strlen) and BOOL
      // (literal[0]) without a NULL check; jsonToValueNode leaves literal NULL
      // when LiteralSize is 0, so reject such nodes before evaluation.
      if ((pVal->node.resType.type == TSDB_DATA_TYPE_BINARY ||
           pVal->node.resType.type == TSDB_DATA_TYPE_BOOL) &&
          pVal->literal == NULL) {
        mError("xnode validate where ast: value node with NULL literal for binary/bool type");
        return TSDB_CODE_MND_XNODE_INVALID_MSG;
      }
      return TSDB_CODE_SUCCESS;
    }

    case QUERY_NODE_OPERATOR: {
      SOperatorNode *pOp = (SOperatorNode *)pNode;
      switch (pOp->opType) {
        case OP_TYPE_GREATER_THAN:
        case OP_TYPE_GREATER_EQUAL:
        case OP_TYPE_LOWER_THAN:
        case OP_TYPE_LOWER_EQUAL:
        case OP_TYPE_EQUAL:
        case OP_TYPE_NOT_EQUAL:
          break;
        default:
          mError("xnode validate where ast: unsupported operator type %d", pOp->opType);
          return TSDB_CODE_MND_XNODE_INVALID_MSG;
      }
      // call_op_cmp pops exactly two operands; an operator missing a child would
      // make taosArrayPop return NULL and then dereference it.
      if (pOp->pLeft == NULL || pOp->pRight == NULL) {
        mError("xnode validate where ast: operator missing operand");
        return TSDB_CODE_MND_XNODE_INVALID_MSG;
      }
      int32_t code = mndXnodeValidateWhereAst(pOp->pLeft, depth + 1);
      if (code != TSDB_CODE_SUCCESS) return code;
      return mndXnodeValidateWhereAst(pOp->pRight, depth + 1);
    }

    case QUERY_NODE_LOGIC_CONDITION: {
      SLogicConditionNode *pLogic = (SLogicConditionNode *)pNode;
      int32_t              childCount = (int32_t)LIST_LENGTH(pLogic->pParameterList);
      switch (pLogic->condType) {
        case LOGIC_COND_TYPE_AND:
        case LOGIC_COND_TYPE_OR:
          if (childCount != 2) {
            mError("xnode validate where ast: logic cond %d expects 2 operands, got %d", pLogic->condType,
                   childCount);
            return TSDB_CODE_MND_XNODE_INVALID_MSG;
          }
          break;
        case LOGIC_COND_TYPE_NOT:
          if (childCount != 1) {
            mError("xnode validate where ast: logic NOT expects 1 operand, got %d", childCount);
            return TSDB_CODE_MND_XNODE_INVALID_MSG;
          }
          break;
        default:
          mError("xnode validate where ast: unsupported logic cond type %d", pLogic->condType);
          return TSDB_CODE_MND_XNODE_INVALID_MSG;
      }
      SNode *pChild = NULL;
      FOREACH(pChild, pLogic->pParameterList) {
        int32_t code = mndXnodeValidateWhereAst(pChild, depth + 1);
        if (code != TSDB_CODE_SUCCESS) return code;
      }
      return TSDB_CODE_SUCCESS;
    }

    default:
      mError("xnode validate where ast: unsupported node type %d", nodeType(pNode));
      return TSDB_CODE_MND_XNODE_INVALID_MSG;
  }
}

static int32_t mndSelectXnodeJobs(SMnode *pMnode, const char *user, EPrivType priv, SNode *pWhere, SArray **ppResult) {
  *ppResult = taosArrayInit(64, sizeof(SXnodeJobSelection));
  if (*ppResult == NULL) return terrno;

  int32_t       code = TSDB_CODE_SUCCESS;
  SXnodeJobObj *job = NULL;
  void         *iter = NULL;
  while ((iter = sdbFetch(pMnode->pSdb, SDB_XNODE_JOB, iter, (void **)&job)) != NULL) {
    code = mndXnodeCheckJobObjPrivilege(pMnode, user, job, priv);
    if (code == TSDB_CODE_MND_NO_RIGHTS) {
      code = TSDB_CODE_SUCCESS;
      sdbRelease(pMnode->pSdb, job);
      continue;
    }
    if (code != TSDB_CODE_SUCCESS) {
      mError("user:%s, xnode job:%d, task:%d privilege check failed: %s", user, job->id, job->taskId, tstrerror(code));
      sdbRelease(pMnode->pSdb, job);
      break;
    }

    taosRLockLatch(&job->lock);
    SXnodeJobSelection selected = mndJobSelectionLocked(job);
    SHashObj          *map = pWhere != NULL ? convertJob2Map(job) : NULL;
    if (pWhere != NULL && map == NULL) code = terrno != 0 ? terrno : TSDB_CODE_OUT_OF_MEMORY;
    taosRUnLockLatch(&job->lock);
    sdbRelease(pMnode->pSdb, job);

    if (code == TSDB_CODE_SUCCESS) {
      bool match = pWhere == NULL || evaluateWhereCond(pWhere, map, &code);
      if (match && taosArrayPush(*ppResult, &selected) == NULL) code = terrno;
    }
    if (code != TSDB_CODE_SUCCESS) {
      mError("xnode job:%d, task:%d selection failed: %s", selected.id, selected.taskId, tstrerror(code));
      break;
    }
  }
  sdbCancelFetchByType(pMnode->pSdb, iter, SDB_XNODE_JOB);
  return code;
}

#define XND_LOG_END(code, lino)                                                                 \
  do {                                                                                          \
    if (code != TSDB_CODE_SUCCESS && code != TSDB_CODE_ACTION_IN_PROGRESS) {                    \
      mError("xnode:%s failed at line %d code: %d, since %s", __func__, lino, code, tstrerror(code)); \
    }                                                                                           \
  } while (0)

void httpRebalanceAuto(SArray *pResult) {
  int32_t code = 0;
  int32_t lino = 0;
  SJson *pJsonArr = NULL;
  char  *pContStr = NULL;
  // convert pResult to [(tid, jid)*]
  pJsonArr = tjsonCreateArray();
  if (pJsonArr == NULL) {
    code = terrno;
    mError("xnode json array error: %s", tstrerror(code));
    goto _OVER;
  }
  for (int32_t i = 0; i < pResult->size; i++) {
    const SXnodeJobSelection *pJob = taosArrayGet(pResult, i);
    SJson                    *pJsonObj = tjsonCreateObject();
    if (pJsonObj == NULL) {
      code = terrno;
      mError("xnode json object error: %s", tstrerror(code));
      goto _OVER;
    }
    TAOS_CHECK_GOTO(tjsonAddDoubleToObject(pJsonObj, "tid", pJob->taskId), &lino, _OVER);
    TAOS_CHECK_GOTO(tjsonAddDoubleToObject(pJsonObj, "jid", pJob->id), &lino, _OVER);
    TAOS_CHECK_GOTO(tjsonAddItemToArray(pJsonArr, pJsonObj), &lino, _OVER);
  }

  pContStr = tjsonToUnformattedString(pJsonArr);
  if (pContStr == NULL) {
    mError("xnode to json string error: %s", tstrerror(terrno));
    goto _OVER;
  }
  char xnodeUrl[TSDB_XNODE_URL_LEN + 1] = {0};
  snprintf(xnodeUrl, TSDB_XNODE_URL_LEN + 1, "%s/rebalance/auto", XNODED_PIPE_SOCKET_URL);
  (void)mndXnodedRequest(XNODED_REBALANCE_AUTO, xnodeUrl, (SXnodedRequestTarget){0}, defaultTimeout, pContStr, NULL,
                         NULL);

_OVER:
  if (pJsonArr != NULL) tjsonDelete(pJsonArr);
  if (pContStr != NULL) taosMemoryFree(pContStr);
  XND_LOG_END(code, lino);
  return;
}

static int32_t mndProcessRebalanceXnodeJobsWhereReq(SRpcMsg *pReq) {
  int32_t                      code = 0;
  SMnode                      *pMnode = pReq->info.node;
  SMRebalanceXnodeJobsWhereReq rebalanceReq = {0};
  SNode                       *pWhere = NULL;
  SArray                      *pTargets = NULL;

  code = mndValidateXnodePermissions(pMnode, pReq, MND_OPER_REBALANCE_XNODE_JOB);
  if (code != TSDB_CODE_SUCCESS) {
    mError("failed check permission for rebalance xnode jobs where, code:%s", tstrerror(code));
    goto _OVER;
  }
  TAOS_CHECK_GOTO(tDeserializeSMRebalanceXnodeJobsWhereReq(pReq->pCont, pReq->contLen, &rebalanceReq), NULL, _OVER);

  if (NULL != rebalanceReq.ast.ptr) {
    // Bound the peer-supplied AST length/nesting BEFORE parsing: the JSON->SNode
    // conversion (makeNodeByJson) recurses on nesting depth and would otherwise
    // overflow the C stack, contradicting the goal of not crashing on bad ASTs.
    TAOS_CHECK_GOTO(mndXnodeCheckWhereAstString(rebalanceReq.ast.ptr), NULL, _OVER);
    TAOS_CHECK_GOTO(nodesStringToNode(rebalanceReq.ast.ptr, &pWhere), NULL, _OVER);
    // Reject a peer-supplied AST that violates the structural invariants the evaluator
    // relies on (missing operands / NULL literal) before evaluating it over any xnode job.
    TAOS_CHECK_GOTO(mndXnodeValidateWhereAst(pWhere, 0), NULL, _OVER);
  }
  TAOS_CHECK_GOTO(mndSelectXnodeJobs(pMnode, pReq->info.conn.user, PRIV_CM_ALTER, pWhere, &pTargets), NULL, _OVER);
  // The command is asynchronous, so an empty selection would otherwise report
  // success while doing nothing at all.
  if (pTargets == NULL || pTargets->size == 0) {
    mError("rebalance xnode jobs: no job matches the condition");
    code = TSDB_CODE_MND_XNODE_NO_MATCHED_JOB;
    goto _OVER;
  }
  httpRebalanceAuto(pTargets);

_OVER:
  if (pWhere != NULL) {
    nodesDestroyNode(pWhere);
  }
  taosArrayDestroy(pTargets);
  tFreeSMRebalanceXnodeJobsWhereReq(&rebalanceReq);
  TAOS_RETURN(code);
}

static int32_t dropXnodeJobById(SMnode *pMnode, SRpcMsg *pReq, int32_t jid) {
  int32_t        code = 0;
  int32_t        lino = 0;
  SXnodeJobObj  *pObj = NULL;

  pObj = mndAcquireXnodeJob(pMnode, jid);
  if (pObj == NULL) {
    code = terrno;
    lino = __LINE__;
    goto _OVER;
  }
  SXnodeJobSelection selected = mndJobSelection(pObj);
  code = mndXnodeCheckJobObjPrivilege(pMnode, pReq->info.conn.user, pObj, PRIV_CM_DROP);
  if (code != TSDB_CODE_SUCCESS) {
    mError("user:%s has no privilege on xnode job:%d, task:%d", pReq->info.conn.user, pObj->id, pObj->taskId);
    goto _OVER;
  }
  code = mndDropXnodeJob(pMnode, pReq, pObj, &selected);

_OVER:
  XND_LOG_END(code, lino);
  mndReleaseXnodeJob(pMnode, pObj);
  return code;
}

static int32_t dropXnodeJobByWhereCond(SMnode *pMnode, SRpcMsg *pReq, SMDropXnodeJobReq *dropReq) {
  int32_t       code = 0;
  int32_t       lino = 0;
  SXnodeJobObj *pObj = NULL;
  SNode        *pWhere = NULL;
  SArray       *pResult = NULL;

  if (NULL != dropReq->ast.ptr) {
    // Bound the peer-supplied AST length/nesting BEFORE parsing: the JSON->SNode
    // conversion (makeNodeByJson) recurses on nesting depth and would otherwise
    // overflow the C stack, contradicting the goal of not crashing on bad ASTs.
    TAOS_CHECK_GOTO(mndXnodeCheckWhereAstString(dropReq->ast.ptr), &lino, _OVER);
    TAOS_CHECK_GOTO(nodesStringToNode(dropReq->ast.ptr, &pWhere), &lino, _OVER);
    // Reject a peer-supplied AST that violates the structural invariants the evaluator
    // relies on (missing operands / NULL literal) before evaluating it over any xnode job.
    TAOS_CHECK_GOTO(mndXnodeValidateWhereAst(pWhere, 0), &lino, _OVER);

    TAOS_CHECK_GOTO(mndSelectXnodeJobs(pMnode, pReq->info.conn.user, PRIV_CM_DROP, pWhere, &pResult), &lino, _OVER);
    for (int32_t i = 0; i < pResult->size; i++) {
      const SXnodeJobSelection *selected = taosArrayGet(pResult, i);
      pObj = mndAcquireXnodeJob(pMnode, selected->id);
      TSDB_CHECK_NULL(pObj, code, lino, _OVER, terrno);
      code = mndDropXnodeJob(pMnode, NULL, pObj, selected);
      mndReleaseXnodeJob(pMnode, pObj);
      TSDB_CHECK_CODE(code, lino, _OVER);
    }
  }

_OVER:
  XND_LOG_END(code, lino);
  if (pResult != NULL) {
    taosArrayDestroy(pResult);
  }
  if (pWhere != NULL) {
    nodesDestroyNode(pWhere);
  }
  return code;
}

static int32_t mndProcessDropXnodeJobReq(SRpcMsg *pReq) {
  mDebug("drop xnode job req, content len:%d", pReq->contLen);
  SMnode           *pMnode = pReq->info.node;
  int32_t           code = -1;
  SMDropXnodeJobReq dropReq = {0};

  code = mndValidateXnodePermissions(pMnode, pReq, MND_OPER_DROP_XNODE_JOB);
  if (code != TSDB_CODE_SUCCESS) {
    mError("failed check permission for drop xnode jobs, code:%s", tstrerror(code));
    goto _OVER;
  }
  TAOS_CHECK_GOTO(tDeserializeSMDropXnodeJobReq(pReq->pCont, pReq->contLen, &dropReq), NULL, _OVER);
  mDebug("Xnode drop job with jid:%d", dropReq.jid);

  if (dropReq.jid <= 0 && dropReq.ast.ptr == NULL) {
    code = TSDB_CODE_MND_XNODE_INVALID_MSG;
    goto _OVER;
  }
  if (dropReq.jid > 0) {
    code = dropXnodeJobById(pMnode, pReq, dropReq.jid);
    if (code == 0) {
      code = TSDB_CODE_ACTION_IN_PROGRESS;
    } else {
      goto _OVER;
    }
  } else {
    TAOS_CHECK_GOTO(dropXnodeJobByWhereCond(pMnode, pReq, &dropReq), NULL, _OVER);
  }

_OVER:
  if (code != 0 && code != TSDB_CODE_ACTION_IN_PROGRESS) {
    mError("xnode:%d, failed to drop since %s", dropReq.jid, tstrerror(code));
  }
  tFreeSMDropXnodeJobReq(&dropReq);
  TAOS_RETURN(code);
}

/**
 * @brief Mapping the columns of show xnode jobs
 *
 * See [xnodeTaskJobSchema] in systable.h.
 *
 *  {.name = "jid", .bytes = 4, .type = TSDB_DATA_TYPE_INT, .sysInfo = false},
    {.name = "tid", .bytes = 4, .type = TSDB_DATA_TYPE_INT, .sysInfo = false},
    {.name = "config",
     .bytes = TSDB_XNODE_TASK_JOB_CONFIG_SHOW_MAX_LEN + BLOBSTR_HEADER_SIZE,
     .type = TSDB_DATA_TYPE_BLOB, .sysInfo = false},
    {.name = "status", .bytes = 10 + VARSTR_HEADER_SIZE, .type = TSDB_DATA_TYPE_VARCHAR, .sysInfo = false},
    // {.name = "reason", .bytes = 10 + VARSTR_HEADER_SIZE, .type = TSDB_DATA_TYPE_VARCHAR, .sysInfo = false},
    {.name = "create_time", .bytes = 8, .type = TSDB_DATA_TYPE_TIMESTAMP, .sysInfo = false},
    {.name = "update_time", .bytes = 8, .type = TSDB_DATA_TYPE_TIMESTAMP, .sysInfo = false},
 * @param pReq
 * @param pShow
 * @param pBlock
 * @param rows
 * @return int32_t
 */
// Lookup by immutable Task ID before taking the Job latch. Parent STOP
// constrains every child without a write transaction per Job.
static bool mndXnodeParentStopped(SMnode *node, int32_t taskId) {
  SXnodeTaskObj *task = mndAcquireXnodeTask(node, taskId);
  if (task == NULL) return false;
  taosRLockLatch(&task->lock);
  bool stopped = task->desiredState == XNODE_TASK_DESIRED_STATE_STOPPED;
  taosRUnLockLatch(&task->lock);
  mndReleaseXnodeTask(node, task);
  return stopped;
}

static int32_t mndRetrieveXnodeJobs(SRpcMsg *pReq, SShowObj *pShow, SSDataBlock *pBlock, int32_t rows) {
  SMnode       *pMnode = pReq->info.node;
  SSdb         *pSdb = pMnode->pSdb;
  int32_t       numOfRows = 0;
  int32_t       cols = 0;
  SXnodeJobObj *pObj = NULL;
  char          buf[VARSTR_HEADER_SIZE + TSDB_XNODE_TASK_REASON_LEN];
  int32_t       code = 0;
  SUserObj     *pOperUser = NULL;
  mDebug("show.type:%d, %s:%d: retrieve xnode jobs with rows: %d", pShow->type, __FILE__, __LINE__, rows);

  int64_t term = mndGetTerm(pMnode);
  if (!mndXnodeViewCurrent(pMnode, term)) return TSDB_CODE_SYN_NOT_LEADER;
  bool control = pShow->xnodeControlColumns != NULL;
  if (control && !mndXnodeTaskControllerRequest(pMnode, pReq)) return TSDB_CODE_MND_NO_RIGHTS;
  TAOS_CHECK_GOTO(mndAcquireUser(pMnode, pReq->info.conn.user, &pOperUser), NULL, _end);
  bool stale = !control && !xnodeMgmtConfirmationFresh(pMnode->clusterId, term, taosGetMonotonicMs());

  while (numOfRows < rows) {
    pShow->pIter = sdbFetch(pSdb, SDB_XNODE_JOB, pShow->pIter, (void **)&pObj);
    if (pShow->pIter == NULL) break;

    if (!pOperUser->superUser) {
      // Reuse the acquired user to avoid per-job user-table locking.
      bool allowed = (0 == mndXnodeCheckJobObjPrivilegeByUser(pMnode, pOperUser, pObj, PRIV_CM_SHOW));
      if (!allowed) {
        sdbRelease(pSdb, pObj);
        continue;
      }
    }

    if (!mndXnodeShowFilterMatches(pShow->xnodeRetrieveFilterType, pShow->xnodeRetrieveFilterValue, pObj->id,
                                   pObj->taskId)) {
      sdbRelease(pSdb, pObj);
      continue;
    }

    bool parentStopped = !control && mndXnodeParentStopped(pMnode, pObj->taskId);
    taosRLockLatch(&pObj->lock);
    cols = 0;
    SColumnInfoData *pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
    // id
    code = colDataSetVal(pColInfo, numOfRows, (const char *)&pObj->id, false);
    if (code != 0) goto _end;
    // tid
    pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
    code = colDataSetVal(pColInfo, numOfRows, (const char *)&pObj->taskId, false);
    if (code != 0) goto _end;

    // config
    pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
    if (!mndShowColRequested(pShow, MND_XNODE_JOBS_CONFIG_COL_IDX)) {
      colDataSetNULL(pColInfo, numOfRows);
    } else if (pShow->xnodeOutputMode == XNODE_SHOW_OUTPUT_PLAINTEXT) {
      // PLAINTEXT keeps the zero-allocation direct write into the column buffer.
      code = mndSetXnodeBlobColumn(pColInfo, numOfRows, pObj->config, pObj->configLen);
      if (code != 0) goto _end;
    } else if (pObj->config == NULL) {
      colDataSetNULL(pColInfo, numOfRows);
    } else {
      char   *projectedConfig = NULL;
      int32_t projectedConfigLen = 0;
      code = mndXnodeProjectJobConfigForShow(pShow, pObj->config, pObj->configLen, &projectedConfig,
                                             &projectedConfigLen);
      if (code == TSDB_CODE_SUCCESS) {
        code = varColSetVarData(pColInfo, numOfRows, projectedConfig, projectedConfigLen, false);
      }
      taosMemoryFree(projectedConfig);
      if (code != 0) goto _end;
    }

    // via
    if (pObj->via != 0) {
      pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
      code = colDataSetVal(pColInfo, numOfRows, (const char *)&pObj->via, false);
      if (code != 0) goto _end;
    } else {
      pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
      colDataSetNULL(pColInfo, numOfRows);
    }

    // xnode_id
    if (pObj->xnodeId != 0) {
      pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
      code = colDataSetVal(pColInfo, numOfRows, (const char *)&pObj->xnodeId, false);
      if (code != 0) goto _end;
    } else {
      pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
      colDataSetNULL(pColInfo, numOfRows);
    }

    code = mndXnodeShowExecution(pBlock, numOfRows, cols, stale, pObj->status, pObj->reason);
    if (code != 0) goto _end;
    cols += 2;

    // create_time
    pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
    code = colDataSetVal(pColInfo, numOfRows, (const char *)&pObj->createTime, false);
    if (code != 0) goto _end;

    // update_time
    pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
    code = colDataSetVal(pColInfo, numOfRows, (const char *)&pObj->updateTime, false);
    if (code != 0) goto _end;

    // desired_state
    buf[0] = 0;
    int8_t desired = parentStopped ? XNODE_TASK_DESIRED_STATE_STOPPED : pObj->desiredState;
    STR_WITH_MAXSIZE_TO_VARSTR(buf, mndXnodeDesiredStateName(desired),
                               pShow->pMeta->pSchemas[cols].bytes);
    pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
    code = colDataSetVal(pColInfo, numOfRows, (const char *)buf, false);
    if (code != 0) goto _end;

    if (control) {
      pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
      code = colDataSetVal(pColInfo, numOfRows, (const char *)&pObj->executionVersion, false);
      if (code != 0) goto _end;
      pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
      code = colDataSetVal(pColInfo, numOfRows, (const char *)&term, false);
      if (code != 0) goto _end;
      pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
      code = mndXnodeInstanceColumn(pColInfo, numOfRows, pObj->xnodeInstanceId);
      if (code != 0) goto _end;
    }
    taosRUnLockLatch(&pObj->lock);
    numOfRows++;
    sdbRelease(pSdb, pObj);
  }

_end:
  if (code != 0 && pObj != NULL) {
    taosRUnLockLatch(&pObj->lock);
    sdbRelease(pSdb, pObj);
  }
  mndReleaseUser(pMnode, pOperUser);

  // Only failures reported by the protection helpers carry the normalized code
  // and turn the show object sticky; unrelated failures keep their original code.
  if (code == TSDB_CODE_MND_XNODE_DSN_PROTECTION_FAILED) {
    pShow->xnodeProtectionFailed = true;
    return code;
  }

  if (code != 0) return code;
  if (!mndXnodeViewCurrent(pMnode, term)) return TSDB_CODE_SYN_NOT_LEADER;
  pShow->numOfRows += numOfRows;
  return numOfRows;
}
static void mndCancelGetNextXnodeJob(SMnode *pMnode, void *pIter) {
  SSdb *pSdb = pMnode->pSdb;
  sdbCancelFetchByType(pSdb, pIter, SDB_XNODE_JOB);
}

static size_t taosCurlWriteData(char *pCont, size_t contLen, size_t nmemb, void *userdata) {
  SCurlResp *pRsp = userdata;
  if (contLen == 0 || nmemb == 0) return 0;
  if (nmemb > (SIZE_MAX - pRsp->dataLen - 1) / contLen) {
    pRsp->writeResult = XNODED_WRITE_NO_MEMORY;
    return 0;
  }
  size_t bytes = contLen * nmemb;
  size_t size = pRsp->dataLen + bytes;
  if (pRsp->dataLen <= XNODED_MAX_ERROR_BYTES && size > XNODED_MAX_ERROR_BYTES) {
    if (curl_easy_getinfo(pRsp->curl, CURLINFO_RESPONSE_CODE, &pRsp->status) != CURLE_OK) return 0;
    if (pRsp->status != 200 && pRsp->status != 204) {
      pRsp->writeResult = XNODED_WRITE_TOO_LARGE;
      return 0;
    }
  }
  char *data = taosMemoryRealloc(pRsp->data, size + 1);
  if (data == NULL) {
    pRsp->writeResult = XNODED_WRITE_NO_MEMORY;
    return 0;
  }
  memcpy(data + pRsp->dataLen, pCont, bytes);
  data[size] = 0;
  pRsp->data = data;
  pRsp->dataLen = size;
  return bytes;
}

static bool mndXnodedJsonType(const char *contentType) {
  const char json[] = "application/json";
  if (contentType == NULL) return false;
  while (*contentType == ' ' || *contentType == '\t') ++contentType;
  if (strncasecmp(contentType, json, sizeof(json) - 1) != 0) return false;
  contentType += sizeof(json) - 1;
  while (*contentType == ' ' || *contentType == '\t') ++contentType;
  return *contentType == 0 || *contentType == ';';
}

static int32_t mndXnodedPerform(EXnodedMethod method, const char *url, int64_t timeout, const char *body,
                                 const char *socketPath, SCurlResp *pRsp) {
  int32_t            code = TSDB_CODE_MND_XNODE_URL_CANT_ACCESS;
  struct curl_slist *headers = NULL;
  char              *contentType = NULL;
  CURL              *curl = curl_easy_init();
  if (curl == NULL) return TSDB_CODE_OUT_OF_MEMORY;
  pRsp->curl = curl;
#ifndef WINDOWS
  if (curl_easy_setopt(curl, CURLOPT_UNIX_SOCKET_PATH, socketPath) != CURLE_OK) goto _OVER;
#endif
  if (curl_easy_setopt(curl, CURLOPT_URL, url) != CURLE_OK) goto _OVER;
  if (curl_easy_setopt(curl, CURLOPT_WRITEFUNCTION, taosCurlWriteData) != CURLE_OK) goto _OVER;
  if (curl_easy_setopt(curl, CURLOPT_WRITEDATA, pRsp) != CURLE_OK) goto _OVER;
  if (curl_easy_setopt(curl, CURLOPT_TIMEOUT_MS, (long)timeout) != CURLE_OK) goto _OVER;
  if (curl_easy_setopt(curl, CURLOPT_NOSIGNAL, 1L) != CURLE_OK) goto _OVER;
  if (method == XNODED_POST) {
    headers = curl_slist_append(NULL, "Content-Type:application/json;charset=UTF-8");
    if (headers == NULL) {
      code = TSDB_CODE_OUT_OF_MEMORY;
      goto _OVER;
    }
    if (curl_easy_setopt(curl, CURLOPT_HTTPHEADER, headers) != CURLE_OK) goto _OVER;
    if (curl_easy_setopt(curl, CURLOPT_POSTFIELDS, body != NULL ? body : "") != CURLE_OK) goto _OVER;
  } else if (method == XNODED_DELETE) {
    if (curl_easy_setopt(curl, CURLOPT_CUSTOMREQUEST, "DELETE") != CURLE_OK) goto _OVER;
  }

  CURLcode result = curl_easy_perform(curl);
  if (result != CURLE_OK) {
    if (pRsp->writeResult == XNODED_WRITE_TOO_LARGE) {
      code = TSDB_CODE_MND_XNODE_HTTP_CODE_ERROR;
    } else if (pRsp->writeResult == XNODED_WRITE_NO_MEMORY) {
      code = TSDB_CODE_OUT_OF_MEMORY;
    } else {
      code = result == CURLE_OPERATION_TIMEDOUT ? TSDB_CODE_MND_XNODE_URL_RESP_TIMEOUT
                                                : TSDB_CODE_MND_XNODE_URL_CANT_ACCESS;
    }
    goto _OVER;
  }
  if (curl_easy_getinfo(curl, CURLINFO_RESPONSE_CODE, &pRsp->status) != CURLE_OK) goto _OVER;
  if (curl_easy_getinfo(curl, CURLINFO_CONTENT_TYPE, &contentType) != CURLE_OK) goto _OVER;
  pRsp->isJson = mndXnodedJsonType(contentType);
  code = TSDB_CODE_SUCCESS;

_OVER:
  curl_slist_free_all(headers);
  curl_easy_cleanup(curl);
  pRsp->curl = NULL;
  return code;
}

typedef struct {
  const char *id;
  const char *reason;
  const char *message;
  uint32_t    nodeId;
  uint32_t    jobs;
} SXnodedError;

static bool mndXnodedReadPositiveInt(const char *data, SXnodeJsonSpan span, uint32_t limit, uint32_t *value) {
  if (!span.present) return true;
  uint32_t result = 0;
  for (int32_t pos = span.start; pos < span.end; ++pos) {
    if (data[pos] < '0' || data[pos] > '9') return false;
    uint32_t digit = (uint32_t)(data[pos] - '0');
    if (result > (limit - digit) / 10) return false;
    result = result * 10 + digit;
  }
  if (result == 0) return false;
  *value = result;
  return true;
}

static cJSON *mndParseXnodedError(const SXnodedResponse *pRsp, SXnodedError *error) {
  if (!pRsp->isJson || pRsp->data == NULL || pRsp->dataLen == 0) return NULL;
  enum { XNODED_PARAM_NODE_ID, XNODED_PARAM_JOBS, XNODED_PARAM_COUNT };
  SXnodeJsonField params[XNODED_PARAM_COUNT + 1] = {
      [XNODED_PARAM_NODE_ID] = {.name = "xnode_id"}, [XNODED_PARAM_JOBS] = {.name = "jobs"}};
  SXnodeJsonField fields[] = {{.name = "error_id"}, {.name = "params", .members = params}, {.name = "message"}, {0}};
  int32_t         len = (int32_t)pRsp->dataLen;
  int32_t         pos = 0;
  mndXnodeSkipJsonWhitespace(pRsp->data, len, &pos);
  if (!mndXnodeUtf8Valid(pRsp->data, len) || mndXnodeScanJsonValue(pRsp->data, len, &pos, 0, fields) != 0 ||
      !mndXnodedReadPositiveInt(pRsp->data, params[XNODED_PARAM_NODE_ID].span, INT32_MAX, &error->nodeId) ||
      !mndXnodedReadPositiveInt(pRsp->data, params[XNODED_PARAM_JOBS].span, UINT32_MAX, &error->jobs)) {
    return NULL;
  }
  mndXnodeSkipJsonWhitespace(pRsp->data, len, &pos);
  return pos == len ? cJSON_ParseWithLength(pRsp->data, len) : NULL;
}

static bool mndXnodedMessageValid(const char *message) {
  if (message == NULL) return false;
  for (size_t pos = 0; message[pos] != '\0'; ++pos) {
    if (pos >= XNODED_MAX_MESSAGE_BYTES || (unsigned char)message[pos] < 0x20) return false;
  }
  return true;
}

static int32_t mndDecodeXnodedError(EXnodedOp op, int32_t nodeId, long status, const cJSON *root, SXnodedError *error) {
  error->reason = "invalid error object";
  if (!cJSON_IsObject(root)) return TSDB_CODE_MND_XNODE_HTTP_CODE_ERROR;
  const char *name = cJSON_GetStringValue(cJSON_GetObjectItemCaseSensitive(root, "error_id"));
  if (name == NULL || !cJSON_IsObject(cJSON_GetObjectItemCaseSensitive(root, "params"))) {
    return TSDB_CODE_MND_XNODE_HTTP_CODE_ERROR;
  }
  size_t nameLen = strlen(name);
  if (name[0] < 'A' || name[0] > 'Z' || nameLen > 64 || strspn(name, "ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_") != nameLen) {
    return TSDB_CODE_MND_XNODE_HTTP_CODE_ERROR;
  }
  error->id = name;
  if (strcmp(name, "XNODED_ERROR") == 0) {
    error->reason = "controller error";
    const char *message = cJSON_GetStringValue(cJSON_GetObjectItemCaseSensitive(root, "message"));
    if (mndXnodedMessageValid(message)) error->message = message;
    return TSDB_CODE_MND_XNODE_HTTP_CODE_ERROR;
  }
  error->reason = "unexpected HTTP status";
  if (status != 409) return TSDB_CODE_MND_XNODE_HTTP_CODE_ERROR;
  error->reason = "unexpected operation or parameters";
  if (strcmp(name, "XNODE_OWNED_BY_OTHER_CLUSTER") == 0) {
    if (op != XNODED_CREATE || error->nodeId != 0 || error->jobs != 0) return TSDB_CODE_MND_XNODE_HTTP_CODE_ERROR;
    return TSDB_CODE_MND_XNODE_OWNED_BY_OTHER_CLUSTER;
  }
  bool matchesNode = nodeId > 0 && error->nodeId == (uint32_t)nodeId;
  if (strcmp(name, "XNODE_BUSY") == 0) {
    if ((op != XNODED_DRAIN && op != XNODED_UNDRAIN) || !matchesNode || error->jobs != 0) {
      return TSDB_CODE_MND_XNODE_HTTP_CODE_ERROR;
    }
    return TSDB_CODE_MND_XNODE_BUSY;
  }
  if (strcmp(name, "XNODE_HAS_JOBS") == 0) {
    if (op != XNODED_UNDRAIN || !matchesNode || error->jobs == 0) {
      return TSDB_CODE_MND_XNODE_HTTP_CODE_ERROR;
    }
    return TSDB_CODE_MND_XNODE_HAS_JOBS;
  }
  error->reason = "unknown error id";
  return TSDB_CODE_MND_XNODE_HTTP_CODE_ERROR;
}

static void mndXnodedErrorDetail(SRpcMsg *pReq, int32_t code, int32_t nodeId, const SXnodedError *error) {
  if (pReq == NULL) return;
  char detail[XNODED_MAX_MESSAGE_BYTES + 128] = {0};
  if (code == TSDB_CODE_MND_XNODE_BUSY) {
    (void)snprintf(detail, sizeof(detail), "Xnode %d is busy; retry later", nodeId);
  } else if (code == TSDB_CODE_MND_XNODE_HAS_JOBS) {
    (void)snprintf(detail, sizeof(detail), "Xnode %d still has %" PRIu32 " job(s); drop or move them before undraining",
                   nodeId, error->jobs);
  } else if (code == TSDB_CODE_MND_XNODE_OWNED_BY_OTHER_CLUSTER) {
    tstrncpy(detail, tstrerror(code), sizeof(detail));
  } else if (error->message != NULL && error->message[0] != 0) {
    (void)snprintf(detail, sizeof(detail), "%s, since: %s", tstrerror(code), error->message);
  } else {
    return;
  }
  int32_t length = (int32_t)strlen(detail) + 1;
  void   *response = rpcMallocCont(length);
  if (response == NULL) return;
  memcpy(response, detail, length);
  pReq->info.rsp = response;
  pReq->info.rspLen = length;
}

static void mndLogXnodedFailure(EXnodedOp op, SXnodedRequestTarget target, long status, int32_t code,
                                const char *errorId, const char *reason) {
  char context[80] = {0};
  if (op == XNODED_REBALANCE_MANUAL) {
    (void)snprintf(context, sizeof(context), ", task:%d, job:%d, node:%d", target.taskId, target.jobId, target.xnodeId);
  } else if (op == XNODED_AGENT_ADD || op == XNODED_AGENT_DROP) {
    (void)snprintf(context, sizeof(context), ", agent:%d", target.agentId);
  } else if (target.taskId != 0) {
    (void)snprintf(context, sizeof(context), ", task:%d", target.taskId);
  } else if (target.xnodeId != 0) {
    (void)snprintf(context, sizeof(context), ", node:%d", target.xnodeId);
  }
  mError("xnoded %s failed%s, HTTP status:%ld, error_id:%s, reason:%s, code:0x%x:%s", xnodedOps[op].name, context,
         status, errorId != NULL ? errorId : "-", reason, code, tstrerror(code));
}

static void mndLogXnodedOversizedError(EXnodedOp op, SXnodedRequestTarget target, long status) {
  char reason[64] = {0};
  (void)snprintf(reason, sizeof(reason), "error body exceeds %d bytes", XNODED_MAX_ERROR_BYTES);
  mndLogXnodedFailure(op, target, status, TSDB_CODE_MND_XNODE_HTTP_CODE_ERROR, NULL, reason);
}

static bool mndXnodedOpValid(EXnodedOp op) {
  return (unsigned)op < sizeof(xnodedOps) / sizeof(xnodedOps[0]) && xnodedOps[op].name != NULL;
}

int32_t mndHandleXnodedResponse(EXnodedOp op, SXnodedRequestTarget target, const SXnodedResponse *pRsp, SRpcMsg *pReq,
                                 SJson **ppJson) {
  if (ppJson != NULL) *ppJson = NULL;
  if (!mndXnodedOpValid(op) || pRsp == NULL) TAOS_RETURN(TSDB_CODE_INVALID_PARA);
  if (pRsp->status == 200 || (pRsp->status == 204 && xnodedOps[op].method == XNODED_DELETE)) {
    if (pRsp->dataLen == 0 && ppJson == NULL) TAOS_RETURN(TSDB_CODE_SUCCESS);
    cJSON *root = pRsp->dataLen == 0 ? cJSON_CreateObject() : cJSON_ParseWithLength(pRsp->data, pRsp->dataLen);
    if (root == NULL) {
      int32_t code = pRsp->dataLen == 0 ? TSDB_CODE_OUT_OF_MEMORY : TSDB_CODE_INVALID_JSON_FORMAT;
      const char *reason = pRsp->dataLen == 0 ? "response allocation failed" : "failed to parse success response";
      mndLogXnodedFailure(op, target, pRsp->status, code, NULL, reason);
      TAOS_RETURN(code);
    }
    if (cJSON_IsObject(root) && cJSON_GetObjectItemCaseSensitive(root, "error_id") != NULL) {
      mndLogXnodedFailure(op, target, pRsp->status, TSDB_CODE_MND_XNODE_HTTP_CODE_ERROR, NULL,
                          "error_id in success response");
      cJSON_Delete(root);
      TAOS_RETURN(TSDB_CODE_MND_XNODE_HTTP_CODE_ERROR);
    }
    if (ppJson != NULL) {
      *ppJson = root;
    } else {
      cJSON_Delete(root);
    }
    TAOS_RETURN(TSDB_CODE_SUCCESS);
  }

  if (pRsp->dataLen > XNODED_MAX_ERROR_BYTES) {
    mndLogXnodedOversizedError(op, target, pRsp->status);
    TAOS_RETURN(TSDB_CODE_MND_XNODE_HTTP_CODE_ERROR);
  }
  SXnodedError error = {0};
  cJSON       *root = mndParseXnodedError(pRsp, &error);
  int32_t      code = mndDecodeXnodedError(op, target.xnodeId, pRsp->status, root, &error);
  const char  *reason = !pRsp->isJson ? "unexpected media type" : error.reason;
  mndLogXnodedFailure(op, target, pRsp->status, code, error.id,
                      code == TSDB_CODE_MND_XNODE_HTTP_CODE_ERROR ? reason : "business error");
  mndXnodedErrorDetail(pReq, code, target.xnodeId, &error);
  cJSON_Delete(root);
  TAOS_RETURN(code);
}

int32_t mndXnodedRequest(EXnodedOp op, const char *url, SXnodedRequestTarget target, int64_t timeout, const char *body,
                          SRpcMsg *pReq, SJson **ppJson) {
  if (ppJson != NULL) *ppJson = NULL;
  if (!mndXnodedOpValid(op)) TAOS_RETURN(TSDB_CODE_INVALID_PARA);
  char socketPath[PATH_MAX] = {0};
  getXnodedPipeName(socketPath, sizeof(socketPath));
#ifndef WINDOWS
  int32_t sockCode = taosCheckPrivateSocket(socketPath);
  if (sockCode != TSDB_CODE_SUCCESS) {
    char reason[256] = {0};
    (void)snprintf(reason, sizeof(reason), "socket unavailable since %s", tstrerror(sockCode));
    mndLogXnodedFailure(op, target, 0, TSDB_CODE_MND_XNODE_URL_CANT_ACCESS, NULL, reason);
    TAOS_RETURN(TSDB_CODE_MND_XNODE_URL_CANT_ACCESS);
  }
#endif
  SCurlResp response = {0};
  int32_t   code = mndXnodedPerform(xnodedOps[op].method, url, timeout, body, socketPath, &response);
  if (code == TSDB_CODE_SUCCESS) {
    SXnodedResponse result = {response.status, response.isJson, response.data, response.dataLen};
    code = mndHandleXnodedResponse(op, target, &result, pReq, ppJson);
  } else if (response.writeResult == XNODED_WRITE_TOO_LARGE) {
    mndLogXnodedOversizedError(op, target, response.status);
  } else {
    const char *reason = code == TSDB_CODE_OUT_OF_MEMORY ? "request allocation failed" : "HTTP transfer failed";
    mndLogXnodedFailure(op, target, response.status, code, NULL, reason);
  }
  taosMemoryFree(response.data);
  TAOS_RETURN(code);
}


/** xnode agent section **/

SSdbRaw *mndXnodeAgentActionEncode(SXnodeAgentObj *pObj) {
  int32_t code = 0;
  int32_t lino = 0;
  terrno = TSDB_CODE_OUT_OF_MEMORY;

  if (NULL == pObj) {
    terrno = TSDB_CODE_INVALID_PARA;
    return NULL;
  }

  int32_t rawDataLen =
      sizeof(SXnodeAgentObj) + TSDB_XNODE_RESERVE_SIZE + pObj->nameLen + pObj->tokenLen + pObj->statusLen;

  SSdbRaw *pRaw = sdbAllocRaw(SDB_XNODE_AGENT, TSDB_XNODE_VER_NUMBER, rawDataLen);
  if (pRaw == NULL) goto _OVER;

  int32_t dataPos = 0;
  SDB_SET_INT32(pRaw, dataPos, pObj->id, _OVER)
  SDB_SET_INT32(pRaw, dataPos, pObj->nameLen, _OVER)
  SDB_SET_BINARY(pRaw, dataPos, pObj->name, pObj->nameLen, _OVER)
  SDB_SET_INT32(pRaw, dataPos, pObj->tokenLen, _OVER)
  SDB_SET_BINARY(pRaw, dataPos, pObj->token, pObj->tokenLen, _OVER)
  SDB_SET_INT32(pRaw, dataPos, pObj->statusLen, _OVER)
  SDB_SET_BINARY(pRaw, dataPos, pObj->status, pObj->statusLen, _OVER)
  SDB_SET_INT64(pRaw, dataPos, pObj->createTime, _OVER)
  SDB_SET_INT64(pRaw, dataPos, pObj->updateTime, _OVER)

  SDB_SET_RESERVE(pRaw, dataPos, TSDB_XNODE_RESERVE_SIZE, _OVER)

  terrno = 0;

_OVER:
  if (terrno != 0) {
    mError("xnode agent:%d, failed to encode to raw:%p since %s", pObj->id, pRaw, terrstr());
    sdbFreeRaw(pRaw);
    return NULL;
  }

  mTrace("xnode agent:%d, encode to raw:%p, row:%p", pObj->id, pRaw, pObj);
  return pRaw;
}

SSdbRow *mndXnodeAgentActionDecode(SSdbRaw *pRaw) {
  int32_t code = 0;
  int32_t lino = 0;
  terrno = TSDB_CODE_OUT_OF_MEMORY;
  SSdbRow        *pRow = NULL;
  SXnodeAgentObj *pObj = NULL;

  if (NULL == pRaw) {
    terrno = TSDB_CODE_INVALID_PARA;
    return NULL;
  }

  int8_t sver = 0;
  if (sdbGetRawSoftVer(pRaw, &sver) != 0) goto _OVER;

  if (sver != TSDB_XNODE_VER_NUMBER) {
    terrno = TSDB_CODE_SDB_INVALID_DATA_VER;
    goto _OVER;
  }

  pRow = sdbAllocRow(sizeof(SXnodeAgentObj));
  if (pRow == NULL) goto _OVER;

  pObj = sdbGetRowObj(pRow);
  if (pObj == NULL) goto _OVER;

  int32_t dataPos = 0;
  SDB_GET_INT32(pRaw, dataPos, &pObj->id, _OVER)
  SDB_GET_INT32(pRaw, dataPos, &pObj->nameLen, _OVER)
  if (pObj->nameLen > 0) {
    pObj->name = taosMemoryCalloc(pObj->nameLen, 1);
    if (pObj->name == NULL) goto _OVER;
    SDB_GET_BINARY(pRaw, dataPos, pObj->name, pObj->nameLen, _OVER)
  } else {
    pObj->name = NULL;
  }
  SDB_GET_INT32(pRaw, dataPos, &pObj->tokenLen, _OVER)
  if (pObj->tokenLen > 0) {
    pObj->token = taosMemoryCalloc(pObj->tokenLen, 1);
    if (pObj->token == NULL) goto _OVER;
    SDB_GET_BINARY(pRaw, dataPos, pObj->token, pObj->tokenLen, _OVER)
  } else {
    pObj->token = NULL;
  }
  SDB_GET_INT32(pRaw, dataPos, &pObj->statusLen, _OVER)
  if (pObj->statusLen > 0) {
    pObj->status = taosMemoryCalloc(pObj->statusLen, 1);
    if (pObj->status == NULL) goto _OVER;
    SDB_GET_BINARY(pRaw, dataPos, pObj->status, pObj->statusLen, _OVER)
  } else {
    pObj->status = NULL;
  }
  SDB_GET_INT64(pRaw, dataPos, &pObj->createTime, _OVER)
  SDB_GET_INT64(pRaw, dataPos, &pObj->updateTime, _OVER)

  SDB_GET_RESERVE(pRaw, dataPos, TSDB_XNODE_RESERVE_SIZE, _OVER)

  terrno = 0;

_OVER:
  if (terrno != 0) {
    mError("xnode agent:%d, failed to decode from raw:%p since %s", pObj == NULL ? 0 : pObj->id, pRaw, terrstr());
    if (pObj != NULL) {
      taosMemoryFreeClear(pObj->name);
      taosMemoryFreeClear(pObj->token);
      taosMemoryFreeClear(pObj->status);
    }
    taosMemoryFreeClear(pRow);
    return NULL;
  }

  mTrace("xnode agent:%d, decode from raw:%p, row:%p", pObj->id, pRaw, pObj);
  return pRow;
}

int32_t mndXnodeAgentActionInsert(SSdb *pSdb, SXnodeAgentObj *pObj) {
  mDebug("xnode agent:%d, perform insert action, row:%p", pObj->id, pObj);
  return 0;
}

int32_t mndXnodeAgentActionUpdate(SSdb *pSdb, SXnodeAgentObj *pOld, SXnodeAgentObj *pNew) {
  mDebug("xnode agent:%d, perform update action, old row:%p new row:%p", pOld->id, pOld, pNew);

  taosWLockLatch(&pOld->lock);
  swapFields(&pNew->nameLen, &pNew->name, &pOld->nameLen, &pOld->name);
  swapFields(&pNew->tokenLen, &pNew->token, &pOld->tokenLen, &pOld->token);
  swapFields(&pNew->statusLen, &pNew->status, &pOld->statusLen, &pOld->status);
  if (pNew->updateTime > pOld->updateTime) {
    pOld->updateTime = pNew->updateTime;
  }
  taosWUnLockLatch(&pOld->lock);
  return 0;
}

static void mndFreeXnodeAgent(SXnodeAgentObj *pObj) {
  if (pObj == NULL) return;
  if (pObj->name != NULL) {
    taosMemoryFreeClear(pObj->name);
  }
  if (pObj->token != NULL) {
    taosMemoryFreeClear(pObj->token);
  }
  if (pObj->status != NULL) {
    taosMemoryFreeClear(pObj->status);
  }
}

int32_t mndXnodeAgentActionDelete(SSdb *pSdb, SXnodeAgentObj *pObj) {
  mDebug("xnode agent:%d, perform delete action, row:%p", pObj->id, pObj);
  mndFreeXnodeAgent(pObj);
  return 0;
}

static int32_t mndSetCreateXnodeAgentRedoLogs(STrans *pTrans, SXnodeAgentObj *pObj) {
  int32_t  code = 0;
  SSdbRaw *pRedoRaw = mndXnodeAgentActionEncode(pObj);
  if (pRedoRaw == NULL) {
    code = TSDB_CODE_MND_RETURN_VALUE_NULL;
    if (terrno != 0) code = terrno;
    TAOS_RETURN(code);
  }
  TAOS_CHECK_RETURN(mndTransAppendRedolog(pTrans, pRedoRaw));
  TAOS_CHECK_RETURN(sdbSetRawStatus(pRedoRaw, SDB_STATUS_CREATING));
  TAOS_RETURN(code);
}

static int32_t mndSetCreateXnodeAgentUndoLogs(STrans *pTrans, SXnodeAgentObj *pObj) {
  int32_t  code = 0;
  SSdbRaw *pUndoRaw = mndXnodeAgentActionEncode(pObj);
  if (pUndoRaw == NULL) {
    code = TSDB_CODE_MND_RETURN_VALUE_NULL;
    if (terrno != 0) code = terrno;
    TAOS_RETURN(code);
  }
  TAOS_CHECK_RETURN(mndTransAppendUndolog(pTrans, pUndoRaw));
  TAOS_CHECK_RETURN(sdbSetRawStatus(pUndoRaw, SDB_STATUS_DROPPED));
  TAOS_RETURN(code);
}

static int32_t mndSetCreateXnodeAgentCommitLogs(STrans *pTrans, SXnodeAgentObj *pObj) {
  int32_t  code = 0;
  SSdbRaw *pCommitRaw = mndXnodeAgentActionEncode(pObj);
  if (pCommitRaw == NULL) {
    code = TSDB_CODE_MND_RETURN_VALUE_NULL;
    if (terrno != 0) code = terrno;
    TAOS_RETURN(code);
  }
  TAOS_CHECK_RETURN(mndTransAppendCommitlog(pTrans, pCommitRaw));
  TAOS_CHECK_RETURN(sdbSetRawStatus(pCommitRaw, SDB_STATUS_READY));
  TAOS_RETURN(code);
}

void mndReleaseXnodeAgent(SMnode *pMnode, SXnodeAgentObj *pObj) {
  SSdb *pSdb = pMnode->pSdb;
  sdbRelease(pSdb, pObj);
}

static int32_t mndXnodeCheckTaskObjPrivilegeByUser(SMnode *pMnode, SUserObj *curUser,
                                                   SXnodeTaskObj *pTask, EPrivType priv) {
  if (pMnode == NULL || curUser == NULL || pTask == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }

  SUserObj *tUser = NULL;
  int32_t   code = 0;
  int64_t ownerId = pTask->ownerId;
  int32_t acctId = pTask->acctId;
  if (ownerId == 0) {
    // Legacy rows have no immutable owner; preserve the historical createdBy fallback.
    if (pTask->createdBy != NULL) {
      code = mndAcquireUser(pMnode, pTask->createdBy, &tUser);
    }
    if (code != 0 && code != TSDB_CODE_MND_USER_NOT_EXIST) {
      goto _OVER;
    }
    ownerId = tUser != NULL ? tUser->uid : 0;
    acctId = tUser != NULL ? tUser->acctId : curUser->acctId;
  }

  char objName[32] = {0};
  snprintf(objName, sizeof(objName), "%d", pTask->id);
  code = mndCheckObjPrivilegeRec(pMnode, curUser, priv, PRIV_OBJ_XTASK, ownerId, acctId, objName, NULL);

_OVER:
  mndReleaseUser(pMnode, tUser);
  return code;
}

static int32_t mndXnodeCheckTaskObjPrivilege(SMnode *pMnode, const char *user, SXnodeTaskObj *pTask,
                                             EPrivType priv) {
  if (pMnode == NULL || user == NULL || pTask == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }

  SUserObj *curUser = NULL;
  int32_t   code = mndAcquireUser(pMnode, user, &curUser);
  if (code == 0) {
    code = mndXnodeCheckTaskObjPrivilegeByUser(pMnode, curUser, pTask, priv);
  }
  mndReleaseUser(pMnode, curUser);
  return code;
}

static int32_t mndXnodeCheckJobObjPrivilegeByUser(SMnode *pMnode, SUserObj *curUser,
                                                  SXnodeJobObj *pJob, EPrivType priv) {
  if (pMnode == NULL || curUser == NULL || pJob == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }

  SXnodeTaskObj *pTask = mndAcquireXnodeTask(pMnode, pJob->taskId);
  if (pTask != NULL) {
    int32_t code = mndXnodeCheckTaskObjPrivilegeByUser(pMnode, curUser, pTask, priv);
    mndReleaseXnodeTask(pMnode, pTask);
    return code;
  }
  if (!curUser->superUser) {
    return TSDB_CODE_MND_NO_RIGHTS;
  }

  char objName[32] = {0};
  snprintf(objName, sizeof(objName), "%d", pJob->taskId);
  return mndCheckObjPrivilegeRec(pMnode, curUser, priv, PRIV_OBJ_XTASK, 0, curUser->acctId, objName, NULL);
}

static int32_t mndXnodeCheckJobObjPrivilege(SMnode *pMnode, const char *user, SXnodeJobObj *pJob, EPrivType priv) {
  if (pMnode == NULL || user == NULL || pJob == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }

  SUserObj *curUser = NULL;
  int32_t   code = mndAcquireUser(pMnode, user, &curUser);
  if (code == 0) {
    code = mndXnodeCheckJobObjPrivilegeByUser(pMnode, curUser, pJob, priv);
  }
  mndReleaseUser(pMnode, curUser);
  return code;
}

static int32_t mndValidateXnodePermissions(SMnode *pMnode, SRpcMsg *pReq, EOperType oper) {
  int32_t code = grantCheck(TSDB_GRANT_XNODE);
  if (code != TSDB_CODE_SUCCESS) {
    mError("failed to validate xnode permissions, code:%s, oper:%d", tstrerror(code), oper);
    return code;
  }

  EPrivType privType;
  switch (oper) {
    case MND_OPER_CREATE_XNODE:        privType = PRIV_NODE_CREATE; break;
    case MND_OPER_UPDATE_XNODE:        privType = PRIV_NODE_ALTER; break;
    case MND_OPER_DRAIN_XNODE:         privType = PRIV_NODE_ALTER; break;
    case MND_OPER_UNDRAIN_XNODE:       privType = PRIV_NODE_ALTER; break;
    case MND_OPER_RESTART_XNODE:       privType = PRIV_NODE_ALTER; break;
    case MND_OPER_DROP_XNODE:          privType = PRIV_NODE_DROP; break;
    case MND_OPER_CREATE_XNODE_AGENT:  privType = PRIV_NODE_CREATE; break;
    case MND_OPER_UPDATE_XNODE_AGENT:  privType = PRIV_NODE_ALTER; break;
    case MND_OPER_DROP_XNODE_AGENT:    privType = PRIV_NODE_DROP; break;

    case MND_OPER_CREATE_XNODE_TASK:   privType = PRIV_XNODE_TASK_CREATE; break;
    case MND_OPER_START_XNODE_TASK:    return code;
    case MND_OPER_STOP_XNODE_TASK:     return code;
    case MND_OPER_UPDATE_XNODE_TASK:   return code;
    case MND_OPER_DROP_XNODE_TASK:     return code;

    case MND_OPER_CREATE_XNODE_JOB:    privType = PRIV_XNODE_TASK_CREATE; break;
    case MND_OPER_UPDATE_XNODE_JOB:    return code;
    case MND_OPER_REBALANCE_XNODE_JOB: return code;
    case MND_OPER_DROP_XNODE_JOB:      return code;
    default: return TSDB_CODE_MND_NO_RIGHTS;
  }

  SUserObj *pUser = NULL;
  code = mndAcquireUser(pMnode, pReq->info.conn.user, &pUser);
  if (code != 0) return code;

  code = mndCheckSysObjPrivilege(pMnode, pUser, NULL, privType, 0, 0, NULL, NULL);
  mndReleaseUser(pMnode, pUser);
  return code;
}

SXnodeAgentObj *mndAcquireXnodeAgentById(SMnode *pMnode, int32_t id) {
  SXnodeAgentObj *pObj = sdbAcquire(pMnode->pSdb, SDB_XNODE_AGENT, &id);
  if (pObj == NULL && terrno == TSDB_CODE_SDB_OBJ_NOT_THERE) {
    terrno = TSDB_CODE_MND_XNODE_AGENT_NOT_EXIST;
  }
  return pObj;
}

static SXnodeAgentObj *mndAcquireXnodeAgentByName(SMnode *pMnode, const char *name) {
  SSdb *pSdb = pMnode->pSdb;
  if (name == NULL) {
    terrno = TSDB_CODE_MND_XNODE_INVALID_MSG;
    return NULL;
  }

  void *pIter = NULL;
  while (1) {
    SXnodeAgentObj *pAgent = NULL;
    pIter = sdbFetch(pSdb, SDB_XNODE_AGENT, pIter, (void **)&pAgent);
    if (pIter == NULL) break;
    if (pAgent->name == NULL) {
      continue;
    }

    if (strcasecmp(name, pAgent->name) == 0) {
      sdbCancelFetch(pSdb, pIter);
      return pAgent;
    }

    sdbRelease(pSdb, pAgent);
  }

  mDebug("xnode agent:%s, not found", name);
  terrno = TSDB_CODE_MND_XNODE_AGENT_NOT_EXIST;
  return NULL;
}

static int32_t mndCheckXnodeAgentExists(SMnode *pMnode, const char *name) {
  SXnodeAgentObj *pObj = mndAcquireXnodeAgentByName(pMnode, name);
  if (pObj != NULL) {
    mError("xnode agent:%s already exists", name);
    mndReleaseXnodeAgent(pMnode, pObj);
    return TSDB_CODE_MND_XNODE_AGENT_ALREADY_EXIST;
  }
  terrno = TSDB_CODE_SUCCESS;
  return TSDB_CODE_SUCCESS;
}

typedef struct {
  int64_t sub;  // agent ID
  int64_t iat;  // issued at time
} agentTokenField;

const unsigned char MNDXNODE_DEFAULT_SECRET[] = {126, 222, 130, 137, 43,  122, 41,  173, 144, 146, 116,
                                                 138, 153, 244, 251, 99,  50,  55,  140, 238, 218, 232,
                                                 15,  161, 226, 54,  130, 40,  211, 234, 111, 171};

#ifndef WINDOWS

agentTokenField mndXnodeCreateAgentTokenField(long agent_id, time_t issued_at) {
  agentTokenField field = {0};
  field.sub = agent_id;
  field.iat = issued_at;
  return field;
}

static char *mndXnodeBase64UrlEncodeOpenssl(const unsigned char *input, size_t input_len) {
  __uint64_t code = 0;
  int32_t lino = 0;
  BIO     *bio = NULL, *b64 = NULL;
  BUF_MEM *bufferPtr = NULL;
  char    *base64_str = NULL;

  b64 = BIO_new(BIO_f_base64());
  if (!b64) {
    lino = __LINE__;
    code = ERR_get_error();
    goto _err;
  }

  bio = BIO_new(BIO_s_mem());
  if (!bio) {
    lino = __LINE__;
    code = ERR_get_error();
    goto _err;
  }

  // BIO chain:b64  ->  bio
  bio = BIO_push(b64, bio);
  if (!bio) {
    lino = __LINE__;
    code = ERR_get_error();
    goto _err;
  }
  BIO_set_flags(bio, BIO_FLAGS_BASE64_NO_NL);

  int32_t write_ret = BIO_write(bio, input, input_len);
  if (write_ret <= 0 || (size_t)write_ret != input_len) {
    lino = __LINE__;
    code = ERR_get_error();
    goto _err;
  }
  int32_t flush_ret = BIO_flush(bio);
  if (flush_ret != 1) {
    lino = __LINE__;
    code = ERR_get_error();
    goto _err;
  }
  int64_t ret = BIO_get_mem_ptr(bio, &bufferPtr);
  if (ret <= 0) {
    lino = __LINE__;
    code = ERR_get_error();
    goto _err;
}
  if (!bufferPtr || !bufferPtr->data || bufferPtr->length == 0) {
    lino = __LINE__;
    code = ERR_get_error();
    goto _err;
  }
  base64_str = taosMemoryMalloc(bufferPtr->length + 1);
  if (!base64_str) {
    lino = __LINE__;
    code = ERR_get_error();
    goto _err;
  }
  memcpy(base64_str, bufferPtr->data, bufferPtr->length);
  base64_str[bufferPtr->length] = '\0';
  // url safe
  for (size_t i = 0; i < bufferPtr->length; i++) {
    if (base64_str[i] == '+') {
      base64_str[i] = '-';
    } else if (base64_str[i] == '/') {
      base64_str[i] = '_';
    }
  }
  // remove padding char '='
  size_t len = strlen(base64_str);
  while (len > 0 && base64_str[len - 1] == '=') {
    base64_str[len - 1] = '\0';
    len--;
  }
  goto _exit;

_err:
  if (code != TSDB_CODE_SUCCESS) {
    mError("xnode agent: line: %d failed to encode base64 since %s", lino, ERR_error_string(code, NULL));
  }
  if (base64_str) {
    taosMemoryFree(base64_str);
    base64_str = NULL;
  }

_exit:
  if (bio) {
    BIO_free_all(bio);  // will release b64 and bio
  } else if (b64) {
    int32_t ret = BIO_free(b64);
    if (ret != 1) {
      lino = __LINE__;
      code = ERR_get_error();
      mError("xnode agent: line: %d BIO failed to free since %s", lino, ERR_error_string(code, NULL));
    }
  }

  return base64_str;
}

static char *mndXnodeCreateTokenHeader() {
  int32_t code = 0, lino = 0;
  cJSON  *headerJson = NULL;
  char   *headerJsonStr = NULL;
  char   *encoded = NULL;

  headerJson = tjsonCreateObject();
  if (!headerJson) {
    code = terrno;
    goto _exit;
  }

  TAOS_CHECK_EXIT(tjsonAddStringToObject(headerJson, "alg", "HS256"));
  TAOS_CHECK_EXIT(tjsonAddStringToObject(headerJson, "typ", "JWT"));

  headerJsonStr = tjsonToUnformattedString(headerJson);
  if (!headerJsonStr) {
    code = terrno;
    goto _exit;
  }
  encoded = mndXnodeBase64UrlEncodeOpenssl((const unsigned char *)headerJsonStr, strlen(headerJsonStr));
  if (!encoded) {
    code = terrno;
    goto _exit;
  }

_exit:
  if (code != TSDB_CODE_SUCCESS) {
    mError("xnode agent: line: %d failed to create header since %s", lino, tstrerror(code));
    taosMemoryFree(encoded);
    encoded = NULL;
  }

  if (headerJsonStr) {
    taosMemoryFree(headerJsonStr);
  }
  if (headerJson) {
    tjsonDelete(headerJson);
  }

  return encoded;
}

static char *mndXnodeCreateTokenPayload(const agentTokenField *claims) {
  int32_t code = 0, lino = 0;
  cJSON  *payloadJson = NULL;
  char   *payloadStr = NULL;
  char   *encoded = NULL;

  if (!claims) {
    code = TSDB_CODE_INVALID_PARA;
    terrno = code;
    return NULL;
  }

  payloadJson = tjsonCreateObject();
  if (!payloadJson) {
    code = terrno;
    goto _exit;
  }

  TAOS_CHECK_EXIT(tjsonAddDoubleToObject(payloadJson, "iat", claims->iat));
  TAOS_CHECK_EXIT(tjsonAddDoubleToObject(payloadJson, "sub", claims->sub));

  payloadStr = tjsonToUnformattedString(payloadJson);
  if (!payloadStr) {
    code = terrno;
    goto _exit;
  }
  encoded = mndXnodeBase64UrlEncodeOpenssl((const unsigned char *)payloadStr, strlen(payloadStr));
  if (!encoded) {
    code = terrno;
    goto _exit;
  }

_exit:
  if (code != TSDB_CODE_SUCCESS) {
    mError("xnode agent line: %d failed to create payload since %s", lino, tstrerror(code));
    taosMemoryFree(encoded);
    encoded = NULL;
  }
  if (payloadStr) {
    taosMemoryFree(payloadStr);
  }
  if (payloadJson) {
    tjsonDelete(payloadJson);
  }
  return encoded;
}

static char *mndXnodeCreateTokenSignature(const char *header_payload, const unsigned char *secret, size_t secret_len) {
  int32_t       code = 0, lino = 0;
  unsigned char hash[EVP_MAX_MD_SIZE] = {0};
  unsigned int  hash_len = 0;
  char         *encoded = NULL;

  // HMAC-SHA256
  if (!HMAC(EVP_sha256(), secret, secret_len, (const unsigned char *)header_payload, strlen(header_payload), hash,
            &hash_len)) {
    code = terrno;
    goto _exit;
  }

  encoded = mndXnodeBase64UrlEncodeOpenssl(hash, hash_len);
  if (!encoded) {
    code = terrno;
    goto _exit;
  }

_exit:
  if (code != TSDB_CODE_SUCCESS) {
    mError("xnode agent line: %d failed create signature since %s", lino, tstrerror(code));
    taosMemoryFree(encoded);
    encoded = NULL;
  }
  return encoded;
}

char *mndXnodeCreateAgentToken(const agentTokenField *claims, const unsigned char *secret, size_t secret_len) {
  int32_t code = 0, lino = 0;
  char   *header = NULL, *payload = NULL;
  char   *headerPayload = NULL;
  char   *signature = NULL;
  char   *token = NULL;

  if (!claims) {
    code = TSDB_CODE_INVALID_PARA;
    goto _exit;
  }

  if (!secret || secret_len == 0) {
    secret = MNDXNODE_DEFAULT_SECRET;
    secret_len = sizeof(MNDXNODE_DEFAULT_SECRET);
  }

  header = mndXnodeCreateTokenHeader();
  if (!header) {
    code = terrno;
    goto _exit;
  }

  payload = mndXnodeCreateTokenPayload(claims);
  if (!payload) {
    code = terrno;
    goto _exit;
  }

  size_t header_payload_len = strlen(header) + strlen(payload) + 2;
  headerPayload = taosMemoryMalloc(header_payload_len);
  if (!headerPayload) {
    code = terrno;
    goto _exit;
  }
  snprintf(headerPayload, header_payload_len, "%s.%s", header, payload);

  signature = mndXnodeCreateTokenSignature(headerPayload, secret, secret_len);
  if (!signature) {
    code = terrno;
    goto _exit;
  }

  size_t token_len = strlen(headerPayload) + strlen(signature) + 2;
  token = taosMemoryCalloc(1, token_len);
  if (!token) {
    code = terrno;
    goto _exit;
  }

  snprintf(token, token_len, "%s.%s", headerPayload, signature);

_exit:
  if (code != TSDB_CODE_SUCCESS) {
    mError("xnode agent line: %d failed create token since %s", lino, tstrerror(code));
    taosMemoryFree(token);
    token = NULL;
  }
  taosMemoryFree(signature);
  taosMemoryFree(headerPayload);
  taosMemoryFree(payload);
  taosMemoryFree(header);

  return token;
}
#else

static int32_t mndXnodeHmacSha256Windows(const unsigned char *key, size_t key_len, const unsigned char *message,
                                         size_t message_len, unsigned char *output) {
  unsigned char k_pad[64];
  unsigned char k_ipad[64];
  unsigned char k_opad[64];
  unsigned char inner_hash[SHA256_DIGEST_SIZE];
  sha256_ctx    ctx;

  if (key_len > 64) {
    sha256_init(&ctx);
    sha256_update(&ctx, key, key_len);
    sha256_final(&ctx, k_pad);
    memset(k_pad + SHA256_DIGEST_SIZE, 0, 64 - SHA256_DIGEST_SIZE);
  } else {
    memcpy(k_pad, key, key_len);
    memset(k_pad + key_len, 0, 64 - key_len);
  }

  for (int i = 0; i < 64; i++) {
    k_ipad[i] = k_pad[i] ^ 0x36;
    k_opad[i] = k_pad[i] ^ 0x5c;
  }

  sha256_init(&ctx);
  sha256_update(&ctx, k_ipad, 64);
  sha256_update(&ctx, message, message_len);
  sha256_final(&ctx, inner_hash);

  sha256_init(&ctx);
  sha256_update(&ctx, k_opad, 64);
  sha256_update(&ctx, inner_hash, SHA256_DIGEST_SIZE);
  sha256_final(&ctx, output);

  return 0;
}

static char *mndXnodeBase64UrlEncodeWindows(const unsigned char *input, size_t input_len) {
  char *base64_str = NULL;

  int32_t ret = base64_encode(input, input_len, &base64_str);
  if (ret != 0 || !base64_str) {
    return NULL;
  }

  for (size_t i = 0; base64_str[i] != '\0'; i++) {
    if (base64_str[i] == '+') {
      base64_str[i] = '-';
    } else if (base64_str[i] == '/') {
      base64_str[i] = '_';
    }
  }

  size_t len = strlen(base64_str);
  while (len > 0 && base64_str[len - 1] == '=') {
    base64_str[len - 1] = '\0';
    len--;
  }

  return base64_str;
}

static char *mndXnodeCreateTokenHeaderWindows() {
  int32_t code = 0, lino = 0;
  cJSON  *headerJson = NULL;
  char   *headerJsonStr = NULL;
  char   *encoded = NULL;

  headerJson = tjsonCreateObject();
  if (!headerJson) {
    code = terrno;
    goto _exit;
  }

  TAOS_CHECK_EXIT(tjsonAddStringToObject(headerJson, "alg", "HS256"));
  TAOS_CHECK_EXIT(tjsonAddStringToObject(headerJson, "typ", "JWT"));

  headerJsonStr = tjsonToUnformattedString(headerJson);
  if (!headerJsonStr) {
    code = terrno;
    goto _exit;
  }
  encoded = mndXnodeBase64UrlEncodeWindows((const unsigned char *)headerJsonStr, strlen(headerJsonStr));
  if (!encoded) {
    code = terrno;
    goto _exit;
  }

_exit:
  if (code != TSDB_CODE_SUCCESS) {
    mError("xnode agent: line: %d failed to create header since %s", lino, tstrerror(code));
    taosMemoryFree(encoded);
    encoded = NULL;
  }

  if (headerJsonStr) {
    taosMemoryFree(headerJsonStr);
  }
  if (headerJson) {
    tjsonDelete(headerJson);
  }

  return encoded;
}

static char *mndXnodeCreateTokenPayloadWindows(const agentTokenField *claims) {
  int32_t code = 0, lino = 0;
  cJSON  *payloadJson = NULL;
  char   *payloadStr = NULL;
  char   *encoded = NULL;

  if (!claims) {
    code = TSDB_CODE_INVALID_PARA;
    terrno = code;
    return NULL;
  }

  payloadJson = tjsonCreateObject();
  if (!payloadJson) {
    code = terrno;
    goto _exit;
  }

  TAOS_CHECK_EXIT(tjsonAddDoubleToObject(payloadJson, "iat", claims->iat));
  TAOS_CHECK_EXIT(tjsonAddDoubleToObject(payloadJson, "sub", claims->sub));

  payloadStr = tjsonToUnformattedString(payloadJson);
  if (!payloadStr) {
    code = terrno;
    goto _exit;
  }
  encoded = mndXnodeBase64UrlEncodeWindows((const unsigned char *)payloadStr, strlen(payloadStr));
  if (!encoded) {
    code = terrno;
    goto _exit;
  }

_exit:
  if (code != TSDB_CODE_SUCCESS) {
    mError("xnode agent line: %d failed to create payload since %s", lino, tstrerror(code));
    taosMemoryFree(encoded);
    encoded = NULL;
  }
  if (payloadStr) {
    taosMemoryFree(payloadStr);
  }
  if (payloadJson) {
    tjsonDelete(payloadJson);
  }
  return encoded;
}

static char *mndXnodeCreateTokenSignatureWindows(const char *header_payload, const unsigned char *secret,
                                                  size_t secret_len) {
  int32_t       code = 0, lino = 0;
  unsigned char hash[SHA256_DIGEST_SIZE] = {0};
  char         *encoded = NULL;

  int32_t ret = mndXnodeHmacSha256Windows(secret, secret_len, (const unsigned char *)header_payload,
                                          strlen(header_payload), hash);
  if (ret != 0) {
    code = terrno;
    goto _exit;
  }

  encoded = mndXnodeBase64UrlEncodeWindows(hash, SHA256_DIGEST_SIZE);
  if (!encoded) {
    code = terrno;
    goto _exit;
  }

_exit:
  if (code != TSDB_CODE_SUCCESS) {
    mError("xnode agent line: %d failed create signature since %s", lino, tstrerror(code));
    taosMemoryFree(encoded);
    encoded = NULL;
  }
  return encoded;
}

char *mndXnodeCreateAgentToken(const agentTokenField *claims, const unsigned char *secret, size_t secret_len) {
  int32_t code = 0, lino = 0;
  char   *header = NULL, *payload = NULL;
  char   *headerPayload = NULL;
  char   *signature = NULL;
  char   *token = NULL;

  if (!claims) {
    code = TSDB_CODE_INVALID_PARA;
    goto _exit;
  }

  if (!secret || secret_len == 0) {
    secret = MNDXNODE_DEFAULT_SECRET;
    secret_len = sizeof(MNDXNODE_DEFAULT_SECRET);
  }

  header = mndXnodeCreateTokenHeaderWindows();
  if (!header) {
    code = terrno;
    goto _exit;
  }

  payload = mndXnodeCreateTokenPayloadWindows(claims);
  if (!payload) {
    code = terrno;
    goto _exit;
  }

  size_t header_payload_len = strlen(header) + strlen(payload) + 2;
  headerPayload = taosMemoryMalloc(header_payload_len);
  if (!headerPayload) {
    code = terrno;
    goto _exit;
  }
  snprintf(headerPayload, header_payload_len, "%s.%s", header, payload);

  signature = mndXnodeCreateTokenSignatureWindows(headerPayload, secret, secret_len);
  if (!signature) {
    code = terrno;
    goto _exit;
  }

  size_t token_len = strlen(headerPayload) + strlen(signature) + 2;
  token = taosMemoryCalloc(1, token_len);
  if (!token) {
    code = terrno;
    goto _exit;
  }

  snprintf(token, token_len, "%s.%s", headerPayload, signature);

_exit:
  if (code != TSDB_CODE_SUCCESS) {
    mError("xnode agent line: %d failed create token since %s", lino, tstrerror(code));
    taosMemoryFree(token);
    token = NULL;
  }
  taosMemoryFree(signature);
  taosMemoryFree(headerPayload);
  taosMemoryFree(payload);
  taosMemoryFree(header);

  return token;
}

#endif

int32_t mndXnodeGenAgentToken(const SXnodeAgentObj *pAgent, char *pTokenBuf) {
  int32_t code = 0, lino = 0;

  agentTokenField claims = {
      .iat = pAgent->createTime,
      .sub = pAgent->id,
  };
  // token be like:
  // "<JWT_HEADER>.<JWT_PAYLOAD>.<JWT_SIGNATURE>"
  char *token = mndXnodeCreateAgentToken(&claims, MNDXNODE_DEFAULT_SECRET, sizeof(MNDXNODE_DEFAULT_SECRET));
  if (!token) {
    code = terrno;
    lino = __LINE__;
    goto _exit;
  }
  (void)memcpy(pTokenBuf, token, TMIN(strlen(token) + 1, TSDB_XNODE_AGENT_TOKEN_LEN));

_exit:
  if (code != TSDB_CODE_SUCCESS) {
    mError("xnode agent line: %d failed gen token since %s", lino, tstrerror(code));
  }
  taosMemoryFree(token);
  TAOS_RETURN(code);
}

static int32_t mndCreateXnodeAgent(SMnode *pMnode, SRpcMsg *pReq, SMCreateXnodeAgentReq *pCreate,
                                   SXnodeAgentObj **ppObj) {
  int32_t code = -1;
  STrans *pTrans = NULL;

  if ((*ppObj) == NULL) {
    *ppObj = taosMemoryCalloc(1, sizeof(SXnodeAgentObj));
    if (*ppObj == NULL) {
      code = terrno;
      goto _OVER;
    }
  }
  SXnodeAgentObj *pAgentObj = *ppObj;

  pAgentObj->id = sdbGetMaxId(pMnode->pSdb, SDB_XNODE_AGENT);
  pAgentObj->createTime = taosGetTimestampMs();
  pAgentObj->updateTime = pAgentObj->createTime;

  pAgentObj->nameLen = pCreate->name.len + 1;
  pAgentObj->name = taosMemoryCalloc(1, pAgentObj->nameLen);
  if (pAgentObj->name == NULL) goto _OVER;
  (void)memcpy(pAgentObj->name, pCreate->name.ptr, pCreate->name.len);

  if (pCreate->status.ptr != NULL) {
    pAgentObj->statusLen = pCreate->status.len + 1;
    pAgentObj->status = taosMemoryCalloc(1, pAgentObj->statusLen);
    if (pAgentObj->status == NULL) goto _OVER;
    (void)memcpy(pAgentObj->status, pCreate->status.ptr, pCreate->status.len);
  }
  // gen token
  char token[TSDB_XNODE_AGENT_TOKEN_LEN] = {0};
  TAOS_CHECK_GOTO(mndXnodeGenAgentToken(pAgentObj, token), NULL, _OVER);
  pAgentObj->tokenLen = strlen(token) + 1;
  pAgentObj->token = taosMemoryCalloc(1, pAgentObj->tokenLen);
  if (pAgentObj->token == NULL) goto _OVER;
  (void)memcpy(pAgentObj->token, token, pAgentObj->tokenLen - 1);

  pTrans = mndXnodeTransCreate(pMnode, TRN_POLICY_ROLLBACK, TRN_CONFLICT_NOTHING, pReq, "create-xnode-agent",
                              MND_OPER_CREATE_XNODE_AGENT);
  if (pTrans == NULL) {
    code = TSDB_CODE_MND_RETURN_VALUE_NULL;
    if (terrno != 0) {
      code = terrno;
    }
    mError("failed to create transaction for xnode-agent:%s, code:0x%x:%s", pCreate->name.ptr, code, tstrerror(code));
    goto _OVER;
  }
  mndTransSetSerial(pTrans);

  mDebug("trans:%d, used to create xnode agent:%s as agent:%d", pTrans->id, pCreate->name.ptr, pAgentObj->id);
  TAOS_CHECK_GOTO(mndSetCreateXnodeAgentRedoLogs(pTrans, pAgentObj), NULL, _OVER);
  TAOS_CHECK_GOTO(mndSetCreateXnodeAgentUndoLogs(pTrans, pAgentObj), NULL, _OVER);
  TAOS_CHECK_GOTO(mndSetCreateXnodeAgentCommitLogs(pTrans, pAgentObj), NULL, _OVER);
  TAOS_CHECK_GOTO(mndTransPrepare(pMnode, pTrans), NULL, _OVER);

  code = 0;

_OVER:
  mndTransDrop(pTrans);
  TAOS_RETURN(code);
}

static int32_t httpCreateAgent(SXnodeAgentObj *pObj) {
  int32_t code = 0;
  SJson  *postContent = NULL;
  char   *pContStr = NULL;

  char xnodeUrl[TSDB_XNODE_URL_LEN + 1] = {0};
  snprintf(xnodeUrl, TSDB_XNODE_URL_LEN + 1, "%s/agent", XNODED_PIPE_SOCKET_URL);
  postContent = tjsonCreateObject();
  if (postContent == NULL) {
    code = terrno;
    goto _OVER;
  }
  TAOS_CHECK_GOTO(tjsonAddStringToObject(postContent, "token", pObj->token), NULL, _OVER);
  pContStr = tjsonToUnformattedString(postContent);
  if (pContStr == NULL) {
    code = terrno;
    goto _OVER;
  }
  (void)mndXnodedRequest(XNODED_AGENT_ADD, xnodeUrl, (SXnodedRequestTarget){.agentId = pObj->id}, defaultTimeout,
                         pContStr, NULL, NULL);

_OVER:
  if (postContent != NULL) {
    tjsonDelete(postContent);
  }
  if (pContStr != NULL) {
    taosMemFree(pContStr);
  }
  TAOS_RETURN(code);
}

typedef struct {
  SRpcMsg               *req;
  SMCreateXnodeAgentReq *create;
  SXnodeAgentObj        *agent;
} SXnodeAgentWrite;

static int32_t mndWriteXnodeAgentCreate(SMnode *pMnode, void *arg) {
  SXnodeAgentWrite *write = arg;
  int32_t code = mndCheckXnodeAgentExists(pMnode, write->create->name.ptr);
  if (code != 0) return code;
  return mndCreateXnodeAgent(pMnode, write->req, write->create, &write->agent);
}

static int32_t mndProcessCreateXnodeAgentReq(SRpcMsg *pReq) {
  SMnode               *pMnode = pReq->info.node;
  int32_t               code = 0;
  SMCreateXnodeAgentReq createReq = {0};
  SXnodeAgentWrite      write = {.req = pReq, .create = &createReq};

  code = mndValidateXnodePermissions(pMnode, pReq, MND_OPER_CREATE_XNODE_AGENT);
  if (code != TSDB_CODE_SUCCESS) {
    mError("failed check permission for create xnode agent, code:%s", tstrerror(code));
    goto _OVER;
  }

  code = tDeserializeSMCreateXnodeAgentReq(pReq->pCont, pReq->contLen, &createReq);
  if (code != 0) {
    mError("failed to deserialize create xnode agent request, code:%s", tstrerror(code));
    TAOS_RETURN(code);
  }

  TAOS_CHECK_GOTO(mndRunXnodeWrite(pMnode, mndWriteXnodeAgentCreate, &write), NULL, _OVER);
  code = TSDB_CODE_ACTION_IN_PROGRESS;

  (void)httpCreateAgent(write.agent);

_OVER:
  if (code != 0 && code != TSDB_CODE_ACTION_IN_PROGRESS) {
    mError("xnode agent:%s, failed to create since %s", createReq.name.ptr ? createReq.name.ptr : "unknown",
           tstrerror(code));
  }
  if (write.agent != NULL) {
    mndFreeXnodeAgent(write.agent);
    taosMemoryFree(write.agent);
  }
  tFreeSMCreateXnodeAgentReq(&createReq);
  TAOS_RETURN(code);
}

static int32_t mndUpdateXnodeAgent(SMnode *pMnode, SRpcMsg *pReq, const SXnodeAgentObj *pOld,
                                   SMUpdateXnodeAgentReq *pUpdate) {
  mDebug("xnode agent:%d, start to update", pUpdate->id);
  int32_t        code = -1;
  STrans        *pTrans = NULL;
  struct {
    bool status;
    bool name;
  } isChange = {0};
  SXnodeAgentObj agentObjRef = *pOld;

  const char *status = getXTaskOptionByName(&pUpdate->options, "status");
  if (status != NULL) {
    isChange.status = true;
    agentObjRef.statusLen = strlen(status) + 1;
    agentObjRef.status = taosMemoryCalloc(1, agentObjRef.statusLen);
    if (agentObjRef.status == NULL) goto _OVER;
    (void)memcpy(agentObjRef.status, status, agentObjRef.statusLen);
  }
  const char *name = getXTaskOptionByName(&pUpdate->options, "name");
  if (name != NULL) {
    isChange.name = true;
    agentObjRef.nameLen = strlen(name) + 1;
    agentObjRef.name = taosMemoryCalloc(1, agentObjRef.nameLen);
    if (agentObjRef.name == NULL) goto _OVER;
    (void)memcpy(agentObjRef.name, name, agentObjRef.nameLen);
  }
  agentObjRef.updateTime = taosGetTimestampMs();

  pTrans = mndXnodeTransCreate(pMnode, TRN_POLICY_ROLLBACK, TRN_CONFLICT_NOTHING, pReq, "update-xnode-agent",
                              MND_OPER_UPDATE_XNODE_AGENT);
  if (pTrans == NULL) {
    code = TSDB_CODE_MND_RETURN_VALUE_NULL;
    if (terrno != 0) code = terrno;
    goto _OVER;
  }
  mInfo("trans:%d, used to update xnode agent:%d", pTrans->id, agentObjRef.id);

  TAOS_CHECK_GOTO(mndSetCreateXnodeAgentCommitLogs(pTrans, &agentObjRef), NULL, _OVER);
  TAOS_CHECK_GOTO(mndTransPrepare(pMnode, pTrans), NULL, _OVER);
  code = 0;

_OVER:
  if (isChange.status) {
    taosMemoryFree(agentObjRef.status);
  }
  if (isChange.name) {
    taosMemoryFree(agentObjRef.name);
  }
  mndTransDrop(pTrans);
  TAOS_RETURN(code);
}

static int32_t mndProcessUpdateXnodeAgentReq(SRpcMsg *pReq) {
  SMnode               *pMnode = pReq->info.node;
  int32_t               code = -1;
  SXnodeAgentObj       *pObj = NULL;
  SMUpdateXnodeAgentReq updateReq = {0};

  code = mndValidateXnodePermissions(pMnode, pReq, MND_OPER_UPDATE_XNODE_AGENT);
  if (code != TSDB_CODE_SUCCESS) {
    mError("failed check permission for update xnode agent, code:%s", tstrerror(code));
    goto _OVER;
  }

  TAOS_CHECK_GOTO(tDeserializeSMUpdateXnodeAgentReq(pReq->pCont, pReq->contLen, &updateReq), NULL, _OVER);
  mDebug("xnode update agent request id:%d, nameLen:%d\n", updateReq.id, updateReq.name.len);

  if (updateReq.id <= 0 && (updateReq.name.len <= 0 || updateReq.name.ptr == NULL)) {
    code = TSDB_CODE_MND_XNODE_INVALID_MSG;
    goto _OVER;
  }

  if (updateReq.id > 0) {
    pObj = mndAcquireXnodeAgentById(pMnode, updateReq.id);
  } else {
    pObj = mndAcquireXnodeAgentByName(pMnode, updateReq.name.ptr);
  }
  if (pObj == NULL) {
    code = terrno;
    goto _OVER;
  }
  const char *nameRef = getXTaskOptionByName(&updateReq.options, "name");
  if (nameRef != NULL) {
    SXnodeAgentObj* tmpObj = mndAcquireXnodeAgentByName(pMnode, nameRef);
    if (tmpObj != NULL) {
      mndReleaseXnodeAgent(pMnode, tmpObj);
      code = TSDB_CODE_MND_XNODE_NAME_DUPLICATE;
      goto _OVER;
    }
  }

  code = mndUpdateXnodeAgent(pMnode, pReq, pObj, &updateReq);
  if (code == 0) code = TSDB_CODE_ACTION_IN_PROGRESS;

_OVER:
  if (code != 0 && code != TSDB_CODE_ACTION_IN_PROGRESS) {
    mError("xnode agent:%d, failed to update since %s", updateReq.id, tstrerror(code));
  }

  mndReleaseXnodeAgent(pMnode, pObj);
  tFreeSMUpdateXnodeAgentReq(&updateReq);
  TAOS_RETURN(code);
}

static int32_t mndSetDropXnodeAgentRedoLogs(STrans *pTrans, SXnodeAgentObj *pObj) {
  int32_t  code = 0;
  SSdbRaw *pRedoRaw = mndXnodeAgentActionEncode(pObj);
  if (pRedoRaw == NULL) {
    code = terrno;
    return code;
  }

  TAOS_CHECK_RETURN(mndTransAppendRedolog(pTrans, pRedoRaw));
  TAOS_CHECK_RETURN(sdbSetRawStatus(pRedoRaw, SDB_STATUS_DROPPING));

  TAOS_RETURN(code);
}

static int32_t mndSetDropXnodeAgentCommitLogs(STrans *pTrans, SXnodeAgentObj *pObj) {
  int32_t  code = 0;
  SSdbRaw *pCommitRaw = mndXnodeAgentActionEncode(pObj);
  if (pCommitRaw == NULL) {
    code = terrno;
    return code;
  }

  TAOS_CHECK_RETURN(mndTransAppendCommitlog(pTrans, pCommitRaw));
  TAOS_CHECK_RETURN(sdbSetRawStatus(pCommitRaw, SDB_STATUS_DROPPED));
  TAOS_RETURN(code);
}

static int32_t mndDropXnodeAgent(SMnode *pMnode, SRpcMsg *pReq, SXnodeAgentObj *pAgent) {
  int32_t code = 0;
  int32_t lino = 0;

  if (pAgent == NULL) {
    mError("xnode agent fail to drop since pAgent is NULL");
    code = TSDB_CODE_INVALID_PARA;
    return code;
  }
  STrans *pTrans = mndXnodeTransCreate(pMnode, TRN_POLICY_RETRY, TRN_CONFLICT_NOTHING, pReq, "drop-xnode-agent",
                                       MND_OPER_DROP_XNODE_AGENT);
  TSDB_CHECK_NULL(pTrans, code, lino, _OVER, terrno);
  mndTransSetSerial(pTrans);
  mDebug("trans:%d, to drop xnode agent:%d", pTrans->id, pAgent->id);

  TAOS_CHECK_GOTO(mndSetDropXnodeAgentRedoLogs(pTrans, pAgent), NULL, _OVER);
  TAOS_CHECK_GOTO(mndSetDropXnodeAgentCommitLogs(pTrans, pAgent), NULL, _OVER);
  TAOS_CHECK_GOTO(mndTransPrepare(pMnode, pTrans), NULL, _OVER);

_OVER:
  mndTransDrop(pTrans);
  TAOS_RETURN(code);
}

static int32_t mndWriteXnodeAgentDrop(SMnode *pMnode, void *arg) {
  SXnodeAgentWrite *write = arg;
  return mndDropXnodeAgent(pMnode, write->req, write->agent);
}

static int32_t mndProcessDropXnodeAgentReq(SRpcMsg *pReq) {
  SMnode             *pMnode = pReq->info.node;
  int32_t             code = -1;
  SXnodeAgentObj     *pObj = NULL;
  SMDropXnodeAgentReq dropReq = {0};

  code = mndValidateXnodePermissions(pMnode, pReq, MND_OPER_DROP_XNODE_AGENT);
  if (code != TSDB_CODE_SUCCESS) {
    mError("failed check permission for drop xnode agent, code:%s", tstrerror(code));
    goto _OVER;
  }
  TAOS_CHECK_GOTO(tDeserializeSMDropXnodeAgentReq(pReq->pCont, pReq->contLen, &dropReq), NULL, _OVER);
  mDebug("xnode drop agent with id:%d, start to drop", dropReq.id);

  if (dropReq.id <= 0 && (dropReq.name.len <= 0 || dropReq.name.ptr == NULL)) {
    code = TSDB_CODE_MND_XNODE_INVALID_MSG;
    goto _OVER;
  }

  if (dropReq.name.len > 0 && dropReq.name.ptr != NULL) {
    pObj = mndAcquireXnodeAgentByName(pMnode, dropReq.name.ptr);
  } else {
    pObj = mndAcquireXnodeAgentById(pMnode, dropReq.id);
  }
  if (pObj == NULL) {
    code = terrno;
    goto _OVER;
  }

  char xnodeUrl[TSDB_XNODE_URL_LEN + 1] = {0};
  snprintf(xnodeUrl, TSDB_XNODE_URL_LEN + 1, "%s/agent/%d", XNODED_PIPE_SOCKET_URL, pObj->id);
  (void)mndXnodedRequest(XNODED_AGENT_DROP, xnodeUrl, (SXnodedRequestTarget){.agentId = pObj->id}, defaultTimeout,
                         NULL, NULL, NULL);

  SXnodeAgentWrite write = {.req = pReq, .agent = pObj};
  code = mndRunXnodeWrite(pMnode, mndWriteXnodeAgentDrop, &write);
  if (code == 0) {
    code = TSDB_CODE_ACTION_IN_PROGRESS;
  }

_OVER:
  if (code != 0 && code != TSDB_CODE_ACTION_IN_PROGRESS) {
    mError("xnode task:%d, failed to drop since %s", dropReq.id, tstrerror(code));
  }
  mndReleaseXnodeAgent(pMnode, pObj);
  tFreeSMDropXnodeAgentReq(&dropReq);
  TAOS_RETURN(code);
}

static int32_t mndRetrieveXnodeAgents(SRpcMsg *pReq, SShowObj *pShow, SSDataBlock *pBlock, int32_t rows) {
  int32_t         code = 0;
  SMnode         *pMnode = pReq->info.node;
  SSdb           *pSdb = pMnode->pSdb;
  int32_t         numOfRows = 0;
  int32_t         cols = 0;
  char            buf[VARSTR_HEADER_SIZE + TSDB_XNODE_AGENT_TOKEN_LEN];
  SXnodeAgentObj *pObj = NULL;

  while (numOfRows < rows) {
    pShow->pIter = sdbFetch(pSdb, SDB_XNODE_AGENT, pShow->pIter, (void **)&pObj);
    if (pShow->pIter == NULL) break;

    cols = 0;
    SColumnInfoData *pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
    code = colDataSetVal(pColInfo, numOfRows, (const char *)&pObj->id, false);
    if (code != 0) goto _end;

    STR_WITH_MAXSIZE_TO_VARSTR(buf, pObj->name, pShow->pMeta->pSchemas[cols].bytes);
    pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
    code = colDataSetVal(pColInfo, numOfRows, (const char *)buf, false);
    if (code != 0) goto _end;

    if (pObj->tokenLen > 0) {
      buf[0] = 0;
      STR_WITH_MAXSIZE_TO_VARSTR(buf, pObj->token, pShow->pMeta->pSchemas[cols].bytes);
      pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
      code = colDataSetVal(pColInfo, numOfRows, (const char *)buf, false);
      if (code != 0) goto _end;
    } else {
      pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
      colDataSetNULL(pColInfo, numOfRows);
    }

    if (pObj->statusLen > 0) {
      buf[0] = 0;
      STR_WITH_MAXSIZE_TO_VARSTR(buf, pObj->status, pShow->pMeta->pSchemas[cols].bytes);
      pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
      code = colDataSetVal(pColInfo, numOfRows, (const char *)buf, false);
      if (code != 0) goto _end;
    } else {
      pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
      colDataSetNULL(pColInfo, numOfRows);
    }

    pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
    code = colDataSetVal(pColInfo, numOfRows, (const char *)&pObj->createTime, false);
    if (code != 0) goto _end;

    pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
    code = colDataSetVal(pColInfo, numOfRows, (const char *)&pObj->updateTime, false);
    if (code != 0) goto _end;

    numOfRows++;
    sdbRelease(pSdb, pObj);
  }

_end:
  if (code != 0) sdbRelease(pSdb, pObj);

  pShow->numOfRows += numOfRows;
  return numOfRows;
}

static void mndCancelGetNextXnodeAgent(SMnode *pMnode, void *pIter) {
  SSdb *pSdb = pMnode->pSdb;
  sdbCancelFetchByType(pSdb, pIter, SDB_XNODE_AGENT);
}

/** xnoded mgmt section **/

int32_t mndStartXnoded(SMnode *pMnode, const char *user, const char *pass, const char *token) {
  int32_t   code = 0;
  SXnodeOpt pOption = {0};

  if ((user == NULL || pass == NULL) && token == NULL) {
    mError("xnode failed to start xnoded, dnode:%d", pMnode->selfDnodeId);
    return TSDB_CODE_MND_XNODE_NEED_USER_PASS;
  }

  pOption.dnodeId = pMnode->selfDnodeId;
  pOption.clusterId = pMnode->clusterId;
  pOption.leaderTerm = mndGetTerm(pMnode);
  if (pOption.leaderTerm < 0) {
    return (int32_t)pOption.leaderTerm;
  }

  SEpSet epset = mndGetDnodeEpsetById(pMnode, pMnode->selfDnodeId);
  if (epset.numOfEps == 0) {
    mError("xnode failed to start xnoded, dnode:%d", pMnode->selfDnodeId);
    return TSDB_CODE_MND_XNODE_INVALID_MSG;
  }
  pOption.ep = epset.eps[0];
  // add user password
  if (user != NULL && pass != NULL) {
    int32_t written = snprintf(pOption.userPass, XNODE_USER_PASS_LEN, "%s:%s", user, pass);
    if (written < 0) {
      return TSDB_CODE_MND_XNODE_INVALID_MSG;
    }
    pOption.upLen = written >= XNODE_USER_PASS_LEN ? XNODE_USER_PASS_LEN - 1 : written;
  }
  // add token
  if (token != NULL) {
    snprintf(pOption.token, sizeof(pOption.token), "%s", token);
  }
  if ((code = mndOpenXnd(&pOption)) != 0) {
    mError("xnode failed to open xnd since %s, dnodeId:%d", tstrerror(code), pOption.dnodeId);
    return code;
  }

  return TSDB_CODE_SUCCESS;
}

void mndXnodeHandleBecomeLeader(SMnode *pMnode) {
  mInfo("mndxnode start to process mnode become leader");
  SXnodeUserPassObj *pObj = mndAcquireFirstXnodeUserPass(pMnode);
  if (pObj == NULL) {
    mInfo("mndXnode become leader found no xnoded user pass");
    return;
  }

  (void)mndStartXnoded(pMnode, pObj->user, pObj->pass, pObj->token);
  mndReleaseXnodeUserPass(pMnode, pObj);
}

void mndXnodeHandleBecomeNotLeader() {
  mInfo("mndxnode handle mnode become not leader");
  mndCloseXnd();
}

static int32_t mndRestartXnoded(SMnode *pMnode, const SMUpdateXnodeReq *pUpdate) {
  if (mndGetStop(pMnode)) return TSDB_CODE_MNODE_STOPPED;
  if (!mndIsLeader(pMnode)) return terrno;
  int64_t term = mndGetTerm(pMnode);
  mInfo("mndxnode restart xnoded");

  SXnodeUserPassObj *pObj = NULL;
  const char        *user = NULL;
  const char        *pass = NULL;
  const char        *token = NULL;

  if (pUpdate != NULL) {
    // ALTER can reach this point while its credential transaction is still
    // completing on the write worker, so the stored row may still hold the
    // previous credential. That transaction only carries a commit action and
    // has no automatic rollback path, and the ALTER response is sent when the
    // transaction reaches FINISH, so restart with the requested credential and
    // let the stored row catch up instead of failing and suppressing later
    // restarts for the whole term.
    user = pUpdate->user.ptr;
    pass = pUpdate->pass.ptr;
    token = pUpdate->token.ptr;
    if (token == NULL && (user == NULL || pass == NULL)) {
      return TSDB_CODE_MND_XNODE_NEED_USER_PASS;
    }

    // Diagnostic only: log when the row has not caught up yet.
    pObj = mndAcquireFirstXnodeUserPass(pMnode);
    if (pObj != NULL) {
      bool committed = false;
      taosRLockLatch(&pObj->lock);
      committed = mndXnodeCredentialEquals(pObj, user, pUpdate->user.len + 1, pass, pUpdate->pass.len + 1,
                                           &pUpdate->token);
      taosRUnLockLatch(&pObj->lock);
      mndReleaseXnodeUserPass(pMnode, pObj);
      pObj = NULL;
      if (!committed) {
        mInfo("xnode: credential transaction is still in flight, restarting xnoded with the requested credential");
      }
    }
  } else {
    pObj = mndAcquireFirstXnodeUserPass(pMnode);
    if (pObj == NULL) {
      mInfo("mndXnode restart found no xnoded user pass");
      return TSDB_CODE_MND_XNODE_USER_PASS_NOT_EXIST;
    }
    (void)atomic_add_fetch_64(&pMnode->xnodeRestartVersion, 1);
    user = pObj->user;
    pass = pObj->pass;
    token = pObj->token;
  }

  // Publish the restart state only once a restart is actually going to happen.
  atomic_store_64(&pMnode->xnodeRestartTerm, term);
  atomic_store_32(&pMnode->xnodeRestartStatus, TSDB_CODE_MND_XNODE_URL_CANT_ACCESS);

  mndCloseXnd();

  // The stop path has already joined the xnoded watchdog thread. Give the
  // forked xnoded process a short grace period to release its resources before
  // starting the new instance.
  taosMsleep(200);
  int32_t code = TSDB_CODE_SUCCESS;
  if (mndGetStop(pMnode)) {
    code = TSDB_CODE_MNODE_STOPPED;
  } else if (!mndIsLeader(pMnode)) {
    code = terrno;
  } else if (term != mndGetTerm(pMnode)) {
    code = TSDB_CODE_SYN_NOT_LEADER;
  } else if (pObj != NULL) {
    taosRLockLatch(&pObj->lock);
    code = mndStartXnoded(pMnode, pObj->user, pObj->pass, pObj->token);
    taosRUnLockLatch(&pObj->lock);
  } else {
    code = mndStartXnoded(pMnode, user, pass, token);
  }
  if (pObj != NULL) mndReleaseXnodeUserPass(pMnode, pObj);
  if (code != TSDB_CODE_SUCCESS) goto _OVER;
  atomic_store_32(&pMnode->xnodeRestartStatus, TSDB_CODE_SUCCESS);
  if (pUpdate == NULL) {
    // Explicit RESTART XNODE must report success only after the control API answers.
    code = mndWaitXnodedService(pMnode, createXnodeHttpTimeout);
  } else {
    // ALTER-triggered restarts only need the endpoint to exist before the ALTER
    // response is delivered.
    code = mndWaitXnodedListener(pMnode, createXnodeHttpTimeout);
  }
  if (code != TSDB_CODE_SUCCESS) {
    mError("mndxnode xnoded restart is still being monitored after readiness check failed since %s",
           tstrerror(code));
    goto _OVER;
  }
  mInfo("mndxnode xnoded restarted");

_OVER:
  if (pUpdate == NULL) {
    (void)atomic_add_fetch_64(&pMnode->xnodeRestartVersion, 1);
  }
  return code;
}
