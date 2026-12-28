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

#include "query.h"
#include "qworker.h"
#include "schInt.h"
#include "taoserror.h"
#include "tglobal.h"
#include "tmsg.h"
#include "trpc.h"
#include "tmisce.h"

static int32_t schUpdateCurrentEpset(SSchTask *pTask, SSchJob* pJob);
int32_t schNotifyTaskOnExecNode(SSchJob *pJob, SSchTask *pTask, ETaskNotifyType type);
static int32_t schLocalMergeFunctionIdForTask(const SSchTask *pTask);

enum { SCH_MAX_OUTPUT_SHARDS = 1000000 };

static void schDestroyLocalMergeContract(SLocalMergeRuntimeContract* pContract) {
  if (NULL != pContract) {
    taosArrayDestroy(pContract->pProducerIds);
    taosMemoryFree(pContract);
  }
}

static SPhysiNode* schFindLocalMergeNode(SPhysiNode* pNode, ELocalMergeRole role, int32_t functionId) {
  if (NULL == pNode) {
    return NULL;
  }
  if (pNode->paraPlan.para.localMergeScope == LOCAL_MERGE_DNODE_VNODE_TASKS && pNode->paraPlan.para.localMergeRole == role &&
      pNode->paraPlan.para.localMergeFunctionId == functionId) {
    return pNode;
  }

  SNode* pChild = NULL;
  FOREACH(pChild, pNode->pChildren) {
    SPhysiNode* pFound = schFindLocalMergeNode((SPhysiNode*)pChild, role, functionId);
    if (NULL != pFound) {
      return pFound;
    }
  }
  return NULL;
}

static SPhysiNode* schFindFirstLocalMergeNode(SPhysiNode* pNode, ELocalMergeRole role) {
  if (NULL == pNode) {
    return NULL;
  }
  if (pNode->paraPlan.para.localMergeScope == LOCAL_MERGE_DNODE_VNODE_TASKS && pNode->paraPlan.para.localMergeRole == role) {
    return pNode;
  }

  SNode* pChild = NULL;
  FOREACH(pChild, pNode->pChildren) {
    SPhysiNode* pFound = schFindFirstLocalMergeNode((SPhysiNode*)pChild, role);
    if (NULL != pFound) {
      return pFound;
    }
  }
  return NULL;
}

static int32_t schCompareLocalMergeTaskPtr(const void* pLeft, const void* pRight) {
  const SSchTask* pLeftTask = *(SSchTask* const*)pLeft;
  const SSchTask* pRightTask = *(SSchTask* const*)pRight;
  if (pLeftTask->clientId != pRightTask->clientId) {
    return pLeftTask->clientId < pRightTask->clientId ? -1 : 1;
  }
  if (pLeftTask->taskId != pRightTask->taskId) {
    return pLeftTask->taskId < pRightTask->taskId ? -1 : 1;
  }
  return 0;
}

static bool schHasLocalMergeAddress(const SQueryNodeAddr* pAddr) {
  return NULL != pAddr && pAddr->nodeId != 0 && pAddr->epSet.numOfEps > 0 &&
         pAddr->epSet.numOfEps <= TSDB_MAX_REPLICA && pAddr->epSet.inUse >= 0 &&
         pAddr->epSet.inUse < pAddr->epSet.numOfEps;
}

static bool schIsSameLocalMergeDnode(const SQueryNodeAddr* pLeft, const SQueryNodeAddr* pRight) {
  if (!schHasLocalMergeAddress(pLeft) || !schHasLocalMergeAddress(pRight)) {
    return false;
  }
  const SEp* pLeftEp = SCH_GET_CUR_EP(pLeft);
  const SEp* pRightEp = SCH_GET_CUR_EP(pRight);
  return pLeftEp->port == pRightEp->port && 0 == strcmp(pLeftEp->fqdn, pRightEp->fqdn);
}

static int32_t schGetLocalMergeTaskAddr(const SSchTask* pTask, SQueryNodeAddr* pAddr) {
  if (NULL == pTask || NULL == pAddr || NULL == pTask->plan) {
    return TSDB_CODE_INVALID_PARA;
  }
  if (schHasLocalMergeAddress(&pTask->succeedAddr)) {
    *pAddr = pTask->succeedAddr;
    return TSDB_CODE_SUCCESS;
  }
  if (schHasLocalMergeAddress(&pTask->plan->execNode)) {
    *pAddr = pTask->plan->execNode;
    return TSDB_CODE_SUCCESS;
  }
  qError("%s cannot resolve local-merge execution address, taskId:%" PRIu64, __func__, pTask->taskId);
  return TSDB_CODE_QRY_INVALID_INPUT;
}

static int32_t schCloneLocalMergeContract(const SLocalMergeRuntimeContract* pSrc,
                                          SLocalMergeRuntimeContract** ppContract) {
  if (NULL == pSrc || NULL == ppContract || NULL == pSrc->pProducerIds) {
    return TSDB_CODE_INVALID_PARA;
  }
  *ppContract = NULL;
  SLocalMergeRuntimeContract* pContract = taosMemoryCalloc(1, sizeof(*pContract));
  if (NULL == pContract) {
    return terrno;
  }
  *pContract = *pSrc;
  pContract->pProducerIds = taosArrayDup(pSrc->pProducerIds, NULL);
  if (NULL == pContract->pProducerIds) {
    taosMemoryFree(pContract);
    return terrno;
  }
  *ppContract = pContract;
  return TSDB_CODE_SUCCESS;
}

static bool schLocalMergeContractsEqual(const SLocalMergeRuntimeContract* pLeft,
                                        const SLocalMergeRuntimeContract* pRight) {
  if (NULL == pLeft || NULL == pRight || NULL == pLeft->pProducerIds || NULL == pRight->pProducerIds ||
      pLeft->registryKey.queryId != pRight->registryKey.queryId ||
      pLeft->registryKey.clientId != pRight->registryKey.clientId ||
      pLeft->registryKey.functionId != pRight->registryKey.functionId ||
      pLeft->membershipVersion != pRight->membershipVersion ||
      taosArrayGetSize(pLeft->pProducerIds) != taosArrayGetSize(pRight->pProducerIds)) {
    return false;
  }
  uint64_t leftVersion = 0;
  uint64_t rightVersion = 0;
  return TSDB_CODE_SUCCESS == tBuildLocalMergeMembershipVersion(pLeft->pProducerIds, &leftVersion) &&
         TSDB_CODE_SUCCESS == tBuildLocalMergeMembershipVersion(pRight->pProducerIds, &rightVersion) &&
         leftVersion == pLeft->membershipVersion && rightVersion == pRight->membershipVersion &&
         leftVersion == rightVersion;
}

/*
 * A subplan's execution address is replaced with the serving endpoint when its response comes
 * back, so a producer identity recomputed after the member ran can name another vnode of the
 * same dnode than the one recorded when the contract was installed. Local-merge membership is
 * scoped to the dnode, and the members already carry the installed contract in their serialized
 * subplans; moving between vnodes of that dnode must therefore be treated as "same membership"
 * instead of trying to replace contracts the in-flight messages cannot accept.
 */
static bool schLocalMergeContractsSameMembership(const SLocalMergeRuntimeContract* pLeft,
                                                 const SLocalMergeRuntimeContract* pRight) {
  if (NULL == pLeft || NULL == pRight || NULL == pLeft->pProducerIds || NULL == pRight->pProducerIds ||
      pLeft->registryKey.queryId != pRight->registryKey.queryId ||
      pLeft->registryKey.clientId != pRight->registryKey.clientId ||
      pLeft->registryKey.functionId != pRight->registryKey.functionId ||
      taosArrayGetSize(pLeft->pProducerIds) != taosArrayGetSize(pRight->pProducerIds)) {
    return false;
  }
  for (int32_t i = 0; i < taosArrayGetSize(pLeft->pProducerIds); ++i) {
    const SLocalMergeProducerIdentity* pLeftIdentity = taosArrayGet(pLeft->pProducerIds, i);
    const SLocalMergeProducerIdentity* pRightIdentity = taosArrayGet(pRight->pProducerIds, i);
    if (NULL == pLeftIdentity || NULL == pRightIdentity || pLeftIdentity->sId != pRightIdentity->sId ||
        pLeftIdentity->queryId != pRightIdentity->queryId || pLeftIdentity->clientId != pRightIdentity->clientId ||
        pLeftIdentity->taskId != pRightIdentity->taskId || pLeftIdentity->refId != pRightIdentity->refId ||
        pLeftIdentity->execId != pRightIdentity->execId ||
        !schIsSameLocalMergeDnode(&pLeftIdentity->addr, &pRightIdentity->addr)) {
      return false;
    }
  }
  return true;
}

bool schTaskAllowFollowerRead(const SSchJob *pJob, const SSchTask *pTask) {
  return tsEnableFollowerRead && NULL != pJob && NULL != pTask && NULL != pTask->plan &&
         pJob->attr.type == JOB_TYPE_QUERY;
}

void schFreeTask(SSchJob *pJob, SSchTask *pTask) {
  schDeregisterTaskHb(pJob, pTask);

  if (pTask->candidateAddrs) {
    taosArrayDestroy(pTask->candidateAddrs);
  }

  nodesDestroyNode((SNode *)pTask->localPlan);
  taosMemoryFreeClear(pTask->msg);

  if (pTask->children) {
    taosArrayDestroy(pTask->children);
  }

  if (pTask->parents) {
    taosArrayDestroy(pTask->parents);
  }

  if (pTask->execNodes) {
    taosHashCleanup(pTask->execNodes);
  }

  taosArrayDestroy(pTask->profile.execTime);
  taosArrayDestroy(pTask->pOutputShards);
  pTask->pOutputShards = NULL;
}

int32_t schStoreTaskOutputShards(SSchTask *pTask, const SQueryTableRsp *pRsp) {
  int32_t code = TSDB_CODE_SUCCESS;
  if (pTask == NULL || pRsp == NULL) {
    qError("%s invalid parameter, task:%p, response:%p", __func__, pTask, pRsp);
    return TSDB_CODE_INVALID_PARA;
  }
  if (pRsp->hasOutputShards && !pRsp->paraOutputShardsCapable) {
    qError("%s unnegotiated output shard response, taskId:%" PRIu64, __func__, pTask->taskId);
    return TSDB_CODE_INVALID_MSG;
  }
  if (pRsp->hasOutputShards &&
      (pRsp->outputShardVersion == 0 || pRsp->pOutputShards == NULL || taosArrayGetSize(pRsp->pOutputShards) == 0)) {
    qError("%s invalid output shard response, taskId:%" PRIu64 ", version:%" PRIu64 ", shards:%p", __func__,
           pTask->taskId, pRsp->outputShardVersion, pRsp->pOutputShards);
    return TSDB_CODE_INVALID_MSG;
  }
  if (pRsp->hasOutputShards) {
    int32_t shardCount = (int32_t)taosArrayGetSize(pRsp->pOutputShards);
    if (shardCount <= 0 || shardCount > SCH_MAX_OUTPUT_SHARDS) {
      qError("%s output shard count out of range, taskId:%" PRIu64 ", count:%d", __func__, pTask->taskId,
             shardCount);
      return TSDB_CODE_INVALID_MSG;
    }
    for (int32_t i = 0; i < shardCount; ++i) {
      const SOutputShardInfo* pShard = taosArrayGet(pRsp->pOutputShards, i);
      if (NULL == pShard || pShard->outputShardId < 0 || pShard->routeId < 0 || pShard->routeVersion == 0) {
        qError("%s invalid output shard at index:%d, taskId:%" PRIu64, __func__, i, pTask->taskId);
        return TSDB_CODE_INVALID_MSG;
      }
      if (pShard->sourceRange.type != PARA_EXEC_TABLE && pShard->sourceRange.type != PARA_EXEC_GROUP &&
          pShard->sourceRange.type != PARA_EXEC_TIME_RANGE && pShard->sourceRange.type != PARA_EXEC_EXCHANGE &&
          pShard->sourceRange.type != PARA_EXEC_BLOCK_RANGE) {
        qError("%s invalid output shard range type:%d, taskId:%" PRIu64, __func__, pShard->sourceRange.type,
               pTask->taskId);
        return TSDB_CODE_INVALID_MSG;
      }
      if ((pShard->sourceRange.type == PARA_EXEC_TABLE || pShard->sourceRange.type == PARA_EXEC_GROUP) &&
          (pShard->sourceRange.tableListVersion == 0 || pShard->sourceRange.range.ordinal.begin < 0 ||
           pShard->sourceRange.range.ordinal.end < pShard->sourceRange.range.ordinal.begin)) {
        qError("%s invalid ordinal output shard range, taskId:%" PRIu64 ", index:%d", __func__, pTask->taskId, i);
        return TSDB_CODE_INVALID_MSG;
      }
      if (pShard->sourceRange.type == PARA_EXEC_TIME_RANGE &&
          (pShard->sourceRange.tableListVersion != 0 ||
           pShard->sourceRange.range.timeRange.begin >= pShard->sourceRange.range.timeRange.endExclusive)) {
        qError("%s invalid time output shard range, taskId:%" PRIu64 ", index:%d", __func__, pTask->taskId, i);
        return TSDB_CODE_INVALID_MSG;
      }
      /* A consumer may own more than one of the upstream's published shards, in which case
       * its output shard reports the whole slice it consumed. The range only has to be a
       * non-empty ordinal interval; its width is the consumer's share, not a single shard. */
      if (pShard->sourceRange.type == PARA_EXEC_EXCHANGE &&
          (pShard->sourceRange.tableListVersion != 0 || pShard->sourceRange.range.ordinal.begin < 0 ||
           pShard->sourceRange.range.ordinal.end <= pShard->sourceRange.range.ordinal.begin)) {
        qError("%s invalid exchange output shard range, taskId:%" PRIu64 ", index:%d", __func__, pTask->taskId, i);
        return TSDB_CODE_INVALID_MSG;
      }
      if (pShard->sourceRange.type == PARA_EXEC_BLOCK_RANGE &&
          (pShard->sourceRange.tableListVersion == 0 ||
           pShard->sourceRange.range.blockRange.begin > pShard->sourceRange.range.blockRange.end)) {
        qError("%s invalid block output shard range, taskId:%" PRIu64 ", index:%d", __func__, pTask->taskId, i);
        return TSDB_CODE_INVALID_MSG;
      }
      for (int32_t j = 0; j < i; ++j) {
        const SOutputShardInfo* pPrevious = taosArrayGet(pRsp->pOutputShards, j);
        if (NULL != pPrevious && pPrevious->outputShardId == pShard->outputShardId) {
          qError("%s duplicate output shard id:%d, taskId:%" PRIu64, __func__, pShard->outputShardId, pTask->taskId);
          return TSDB_CODE_INVALID_MSG;
        }
      }
    }
  }
  if (!pRsp->hasOutputShards && (pRsp->outputShardVersion != 0 || pRsp->pOutputShards != NULL)) {
    qError("%s invalid empty output shard response, taskId:%" PRIu64 ", version:%" PRIu64 ", shards:%p", __func__,
           pTask->taskId, pRsp->outputShardVersion, pRsp->pOutputShards);
    return TSDB_CODE_INVALID_MSG;
  }

  if (pTask->queryRspAccepted) {
    qError("%s duplicate query response, taskId:%" PRIu64, __func__, pTask->taskId);
    return TSDB_CODE_INVALID_MSG;
  }

  SArray *pShards = NULL;
  if (pRsp->hasOutputShards) {
    pShards = taosArrayDup(pRsp->pOutputShards, NULL);
    if (pShards == NULL) {
      code = terrno;
      qError("%s failed to clone output shards, taskId:%" PRIu64 ", code:%s", __func__, pTask->taskId,
             tstrerror(code));
      return code;
    }
  }

  taosArrayDestroy(pTask->pOutputShards);
  pTask->pOutputShards = pShards;
  pTask->outputShardVersion = pRsp->hasOutputShards ? pRsp->outputShardVersion : 0;
  pTask->queryRspAccepted = true;

  return TSDB_CODE_SUCCESS;
}

typedef struct {
  uint64_t        clientId;
  uint64_t        taskId;
  uint64_t        seriesId;
  uint64_t        producerQueryId;
  int32_t         execId;
  int32_t         groupId;
  SQueryNodeAddr  addr;
  int32_t         fetchMsgType;
  SArray*         pOutputShards;
} SSchOutputShardRouteSnapshot;

/*
 * Copy the complete route generation under the source task lock before
 * touching a consumer plan so every downstream source installed by one call
 * observes one immutable generation.
 */
static int32_t schSnapshotOutputShardRoutes(SSchTask* pSrcTask, SSchOutputShardRouteSnapshot* pSnapshot) {
  if (NULL == pSrcTask || NULL == pSrcTask->plan || NULL == pSnapshot) {
    return TSDB_CODE_INVALID_PARA;
  }

  *pSnapshot = (SSchOutputShardRouteSnapshot){0};
  pSnapshot->clientId = pSrcTask->clientId;
  pSnapshot->taskId = pSrcTask->taskId;
  pSnapshot->seriesId = pSrcTask->seriesId;
  pSnapshot->execId = pSrcTask->execId;
  pSnapshot->groupId = pSrcTask->plan->id.groupId;
  pSnapshot->addr = pSrcTask->succeedAddr;
  pSnapshot->fetchMsgType = SCH_FETCH_TYPE(pSrcTask);
  if (NULL != pSrcTask->pOutputShards) {
    pSnapshot->pOutputShards = taosArrayDup(pSrcTask->pOutputShards, NULL);
    if (NULL == pSnapshot->pOutputShards) {
      return terrno;
    }
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t schApplyParaDownstreamAffinity(SSchJob* pJob, const SSchTask* pSrcTask, SSchTask* pDstTask,
                                              const SQueryNodeAddr* pSourceAddr) {
  if (NULL == pSrcTask || NULL == pSrcTask->plan || NULL == pDstTask || NULL == pDstTask->plan ||
      NULL == pSourceAddr) {
    return TSDB_CODE_INVALID_PARA;
  }
  /*
   * Same-node placement is a per-subplan property. The planner only marks a consumer when its
   * construction guarantees that every upstream runs on the same node; the scheduler's job is to
   * honour the mark, not to validate or clear it. A conflict therefore means the plan is wrong and
   * is reported as a locality loss instead of silently copying across processes.
   */
  if (!pDstTask->plan->execOnChildNode) {
    return TSDB_CODE_SUCCESS;
  }
  return schPinConsumerToProducer(pJob, pDstTask, pSourceAddr);
}

/*
 * taskLockHeld says the caller already owns pDstTask->lock. Callers that hold it
 * (the early-main-task registration path) must pass true because the lock is a
 * non-recursive latch: taking it again here would deadlock.
 */
static int32_t schFillExchangeOutputShardsImpl(SSchJob* pJob, SSchTask* pSrcTask, SSchTask* pDstTask, bool localExec,
                                               bool* pConsumerRestarted, bool taskLockHeld) {
  int32_t code = TSDB_CODE_SUCCESS;
  SArray* pSources = NULL;
  SSchOutputShardRouteSnapshot snapshot = {0};
  bool    restarted = false;
  if (NULL == pConsumerRestarted || NULL == pSrcTask || NULL == pDstTask || NULL == pSrcTask->plan ||
      NULL == pDstTask->plan) {
    qError("%s invalid parameter, job:%p, source:%p, destination:%p, restarted:%p", __func__, pJob, pSrcTask,
           pDstTask, pConsumerRestarted);
    return TSDB_CODE_INVALID_PARA;
  }
  *pConsumerRestarted = false;
  code = schSnapshotOutputShardRoutes(pSrcTask, &snapshot);
  if (TSDB_CODE_SUCCESS != code) {
    return code;
  }
  snapshot.producerQueryId = pJob ? pJob->queryId : 0;
  int32_t shardCount = snapshot.pOutputShards == NULL ? 0 : (int32_t)taosArrayGetSize(snapshot.pOutputShards);
  uint64_t exchangeId = (pDstTask->taskId * 0x9E3779B97F4A7C15ULL) ^
                        ((uint64_t)(uint32_t)snapshot.groupId << 1) ^ snapshot.producerQueryId;
  if (0 == exchangeId) {
    exchangeId = 1;
  }
  snapshot.fetchMsgType = pJob != NULL ? SCH_FETCH_MSG_TYPE(pJob, pSrcTask) : SCH_FETCH_TYPE(pSrcTask);
  SDownstreamSourceNode source = {.type = QUERY_NODE_DOWNSTREAM_SOURCE,
                                  .exchangeId = shardCount > 0 ? exchangeId : 0,
                                  .clientId = snapshot.clientId,
                                  .taskId = snapshot.taskId,
                                  .sId = snapshot.seriesId,
                                  .producerQueryId = snapshot.producerQueryId,
                                  .execId = snapshot.execId,
                                  .addr = snapshot.addr,
                                  .fetchMsgType = snapshot.fetchMsgType,
                                  .localExec = localExec,
                                  .allowFollowerRead = schTaskAllowFollowerRead(pJob, pSrcTask),
                                  .cqMode = pJob != NULL ? pJob->cqMode : CQ_QUERY_MODE_NONE,
                                  .cqVersion = pJob != NULL ? pJob->cqVersion : 0,
                                  .cqFetchRole = pJob != NULL && pJob->cqMode == CQ_QUERY_MODE_DISPATCH
                                                     ? CQ_FETCH_ROLE_EXCHANGE
                                                     : CQ_FETCH_ROLE_NONE,
                                  .cqStartupId = pSrcTask->cqStartupId};
  pSources = taosArrayInit(TMAX(shardCount, 1), sizeof(SDownstreamSourceNode));
  if (NULL == pSources) {
    code = terrno;
    goto _return;
  }
  for (int32_t i = 0; i < TMAX(shardCount, 1); ++i) {
    SDownstreamSourceNode routed = source;
    if (shardCount > 0) {
      SOutputShardInfo* shard = taosArrayGet(snapshot.pOutputShards, i);
      if (shard == NULL) {
        code = TSDB_CODE_SCH_INTERNAL_ERROR;
        break;
      }
      routed.outputShardId = shard->outputShardId;
      /* Version/route/range stay in the producer response for diagnostics; exchange sources
       * only need the sink-local shard id and the exchange id. */
    }
    if (NULL == taosArrayPush(pSources, &routed)) {
      code = terrno;
      break;
    }
  }

  if (TSDB_CODE_SUCCESS == code) {
    bool replaced = false;
    if (!taskLockHeld) SCH_LOCK_TASK(pDstTask);
    SCH_LOCK(SCH_WRITE, &pDstTask->planLock);
    code = schApplyParaDownstreamAffinity(pJob, pSrcTask, pDstTask, &snapshot.addr);
    if (TSDB_CODE_SUCCESS != code) {
      SCH_UNLOCK(SCH_WRITE, &pDstTask->planLock);
      if (!taskLockHeld) SCH_UNLOCK_TASK(pDstTask);
      goto _return;
    }
    if (SCH_TASK_ALREADY_LAUNCHED(pDstTask) && pDstTask->seriesId == snapshot.seriesId) {
      if (NULL == pJob || SCH_GET_TASK_STATUS(pDstTask) != JOB_TASK_STATUS_EXEC || NULL == pDstTask->level) {
        code = TSDB_CODE_QRY_IN_EXEC;
      } else {
        int32_t childReady = pDstTask->childReady;
        code = schResetTaskForRetry(pJob, pDstTask);
        if (TSDB_CODE_SUCCESS != code) {
          SCH_UNLOCK(SCH_WRITE, &pDstTask->planLock);
          if (!taskLockHeld) SCH_UNLOCK_TASK(pDstTask);
          goto _return;
        }
        pDstTask->childReady = childReady;
        SCH_SET_TASK_STATUS(pDstTask, JOB_TASK_STATUS_INIT);
        (void)atomic_sub_fetch_32(&pDstTask->level->taskLaunchedNum, 1);
        restarted = true;
      }
    }
    if (TSDB_CODE_SUCCESS == code) {
      code = qReplaceSubplanExecutionNodeForTask(pDstTask->plan, snapshot.groupId, snapshot.clientId,
                                                  snapshot.taskId, pSources, &replaced);
      if (TSDB_CODE_SUCCESS == code && !replaced) {
        for (int32_t i = 0; i < taosArrayGetSize(pSources); ++i) {
          SDownstreamSourceNode* pRouted = taosArrayGet(pSources, i);
          if (NULL == pRouted) {
            code = TSDB_CODE_SCH_INTERNAL_ERROR;
            break;
          }
          code = qSetSubplanExecutionNode(pDstTask->plan, snapshot.groupId, pRouted);
          if (TSDB_CODE_SUCCESS != code) {
            break;
          }
        }
      }
    }
    SCH_UNLOCK(SCH_WRITE, &pDstTask->planLock);
    if (!taskLockHeld) SCH_UNLOCK_TASK(pDstTask);
  }
_return:
  taosArrayDestroy(pSources);
  taosArrayDestroy(snapshot.pOutputShards);
  if (TSDB_CODE_SUCCESS == code && restarted) {
    *pConsumerRestarted = true;
  }
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed to fill source:%" PRIu64 ", destination:%" PRIu64 ", code:%s", __func__, pSrcTask->taskId,
           pDstTask->taskId, tstrerror(code));
  }
  return code;
}

int32_t schFillExchangeOutputShardsForJob(SSchJob* pJob, SSchTask* pSrcTask, SSchTask* pDstTask, bool localExec,
                                          bool* pConsumerRestarted) {
  return schFillExchangeOutputShardsImpl(pJob, pSrcTask, pDstTask, localExec, pConsumerRestarted, false);
}

int32_t schFillExchangeOutputShards(SSchTask* pSrcTask, SSchTask* pDstTask, bool localExec) {
  bool restarted = false;
  int32_t code = TSDB_CODE_SUCCESS;
  if (NULL == pSrcTask) {
    return TSDB_CODE_INVALID_PARA;
  }

  code = schFillExchangeOutputShardsForJob(NULL, pSrcTask, pDstTask, localExec, &restarted);

  return code;
}

static int32_t schInstallLocalMergeRuntimeContractsLocked(SSchJob* pJob, SSchTask* pConsumerTask) {
  if (NULL == pJob || NULL == pConsumerTask || NULL == pConsumerTask->plan || NULL == pConsumerTask->plan->pNode) {
    return TSDB_CODE_INVALID_PARA;
  }
  SCH_LOCK(SCH_READ, &pJob->localMergeFenceLock);
  bool fenceActive = pJob->localMergeFenceActive &&
                     pJob->localMergeFenceFunctionId == schLocalMergeFunctionIdForTask(pConsumerTask);
  SCH_UNLOCK(SCH_READ, &pJob->localMergeFenceLock);
  if (fenceActive) {
    qError("%s local-merge group is fenced, consumer:%" PRIu64, __func__, pConsumerTask->taskId);
    return TSDB_CODE_ACTION_IN_PROGRESS;
  }

  SPhysiNode* pConsumerNode = schFindFirstLocalMergeNode(pConsumerTask->plan->pNode, LOCAL_MERGE_ROLE_CONSUMER);
  if (NULL == pConsumerNode) {
    return TSDB_CODE_SUCCESS;
  }
  if (pConsumerNode->paraPlan.para.localMergeFunctionId <= 0 || pConsumerNode->paraPlan.para.localMergeReducerId < 0 ||
      NULL == pConsumerTask->children || taosArrayGetSize(pConsumerTask->children) <= 0) {
    qError("%s invalid node local-merge consumer, taskId:%" PRIu64 ", functionId:%d, reducerId:%d, children:%d",
           __func__, pConsumerTask->taskId, pConsumerNode->paraPlan.para.localMergeFunctionId, pConsumerNode->paraPlan.para.localMergeReducerId,
           NULL == pConsumerTask->children ? 0 : (int32_t)taosArrayGetSize(pConsumerTask->children));
    return TSDB_CODE_QRY_INVALID_INPUT;
  }

  int32_t code = TSDB_CODE_SUCCESS;
  int32_t childNum = (int32_t)taosArrayGetSize(pConsumerTask->children);
  SArray* pProducerTasks = taosArrayInit(childNum, POINTER_BYTES);
  SArray* pLockedTasks = NULL;
  SArray* pContracts = NULL;
  SLocalMergeRuntimeContract contract = {0};
  SQueryNodeAddr consumerAddr = {0};
  if (NULL == pProducerTasks) {
    return terrno;
  }
  SQueryNodeAddr firstProducerAddr = {0};
  bool bindConsumerAddr = false;
  for (int32_t i = 0; i < childNum; ++i) {
    SSchTask** ppChild = taosArrayGet(pConsumerTask->children, i);
    SQueryNodeAddr childAddr = {0};
    if (NULL == ppChild || NULL == *ppChild || NULL == (*ppChild)->plan || NULL == (*ppChild)->plan->pNode) {
      code = TSDB_CODE_SCH_INTERNAL_ERROR;
      goto _return;
    }
    SPhysiNode* pProducerNode = schFindLocalMergeNode((*ppChild)->plan->pNode, LOCAL_MERGE_ROLE_PRODUCER,
                                                       pConsumerNode->paraPlan.para.localMergeFunctionId);
    if (NULL == pProducerNode || pProducerNode->paraPlan.para.localMergeReducerId != pConsumerNode->paraPlan.para.localMergeReducerId ||
        TSDB_CODE_SUCCESS != (code = schGetLocalMergeTaskAddr(*ppChild, &childAddr))) {
      qError("%s invalid node local-merge producer, consumer:%" PRIu64 ", child:%" PRIu64 ", functionId:%d",
             __func__, pConsumerTask->taskId, (*ppChild)->taskId, pConsumerNode->paraPlan.para.localMergeFunctionId);
      code = TSDB_CODE_QRY_INVALID_INPUT;
      goto _return;
    }
    if (0 == i) {
      firstProducerAddr = childAddr;
    } else if (!schIsSameLocalMergeDnode(&firstProducerAddr, &childAddr)) {
      qError("%s local-merge producers are on different dnodes, consumer:%" PRIu64 ", first:%" PRIu64
             ", child:%" PRIu64,
             __func__, pConsumerTask->taskId, (*(SSchTask**)taosArrayGet(pProducerTasks, 0))->taskId,
             (*ppChild)->taskId);
      code = TSDB_CODE_QRY_INVALID_INPUT;
      goto _return;
    }
    if (NULL == taosArrayPush(pProducerTasks, ppChild)) {
      code = terrno;
      goto _return;
    }
  }

  if (schHasLocalMergeAddress(&pConsumerTask->succeedAddr)) {
    consumerAddr = pConsumerTask->succeedAddr;
  } else if (schHasLocalMergeAddress(&pConsumerTask->plan->execNode)) {
    consumerAddr = pConsumerTask->plan->execNode;
  } else {
    consumerAddr = firstProducerAddr;
    bindConsumerAddr = true;
  }
  if (!schIsSameLocalMergeDnode(&consumerAddr, &firstProducerAddr)) {
    qError("%s local-merge consumer is not colocated with producers, consumer:%" PRIu64
           ", consumerNode:%d, producerNode:%d",
           __func__, pConsumerTask->taskId, consumerAddr.nodeId, firstProducerAddr.nodeId);
    code = TSDB_CODE_QRY_INVALID_INPUT;
    goto _return;
  }

  contract.registryKey.queryId = pJob->queryId;
  contract.registryKey.clientId = pConsumerTask->clientId;
  contract.registryKey.functionId = pConsumerNode->paraPlan.para.localMergeFunctionId;
  contract.pProducerIds = taosArrayInit(childNum, sizeof(SLocalMergeProducerIdentity));
  if (NULL == contract.pProducerIds) {
    code = terrno;
    goto _return;
  }

  for (int32_t i = 0; i < childNum; ++i) {
    SSchTask* pChild = *(SSchTask**)taosArrayGet(pProducerTasks, i);
    SQueryNodeAddr childAddr = {0};
    if (NULL == pChild || TSDB_CODE_SUCCESS != (code = schGetLocalMergeTaskAddr(pChild, &childAddr)) ||
        !schIsSameLocalMergeDnode(&consumerAddr, &childAddr)) {
      code = TSDB_CODE_QRY_INVALID_INPUT;
      goto _return;
    }
    SLocalMergeProducerIdentity identity = {
        .sId = pChild->seriesId,
        .queryId = pJob->queryId,
        .clientId = pChild->clientId,
        .taskId = pChild->taskId,
        .refId = pJob->refId,
        // Before a producer starts its attempt schLaunchTaskImpl increments execId and marks the
        // task EXEC atomically with respect to this installation. A task that has not started
        // yet will use execId + 1; one already executing (serialized or between the increment
        // and serialization) uses its current execId.
        .execId = SCH_GET_TASK_STATUS(pChild) >= JOB_TASK_STATUS_EXEC ? pChild->execId
                                                                     : pChild->execId + 1,
        .addr = childAddr,
    };
    if (NULL == taosArrayPush(contract.pProducerIds, &identity)) {
      code = terrno;
      goto _return;
    }
  }
  code = tBuildLocalMergeMembershipVersion(contract.pProducerIds, &contract.membershipVersion);
  if (TSDB_CODE_SUCCESS != code) {
    goto _return;
  }

  pLockedTasks = taosArrayInit(childNum + 1, POINTER_BYTES);
  if (NULL == pLockedTasks || NULL == taosArrayPush(pLockedTasks, &pConsumerTask)) {
    code = terrno;
    goto _return;
  }
  for (int32_t i = 0; i < childNum; ++i) {
    SSchTask* pChild = *(SSchTask**)taosArrayGet(pProducerTasks, i);
    if (NULL == taosArrayPush(pLockedTasks, &pChild)) {
      code = terrno;
      goto _return;
    }
  }
  // A task may join multiple groups, so every group must acquire plan locks in one order.
  taosArraySort(pLockedTasks, schCompareLocalMergeTaskPtr);
  for (int32_t i = 1; i < taosArrayGetSize(pLockedTasks); ++i) {
    SSchTask* pPrevious = *(SSchTask**)taosArrayGet(pLockedTasks, i - 1);
    SSchTask* pCurrent = *(SSchTask**)taosArrayGet(pLockedTasks, i);
    if (0 == schCompareLocalMergeTaskPtr(&pPrevious, &pCurrent)) {
      qError("%s duplicated local-merge member, consumer:%" PRIu64 ", task:%" PRIu64 ", client:%" PRIu64,
             __func__, pConsumerTask->taskId, pCurrent->taskId, pCurrent->clientId);
      code = TSDB_CODE_QRY_INVALID_INPUT;
      goto _return;
    }
  }

  pContracts = taosArrayInit(childNum + 1, POINTER_BYTES);
  if (NULL == pContracts) {
    code = terrno;
    goto _return;
  }
  for (int32_t i = 0; i <= childNum; ++i) {
    SLocalMergeRuntimeContract* pCopy = NULL;
    code = schCloneLocalMergeContract(&contract, &pCopy);
    if (TSDB_CODE_SUCCESS != code || NULL == taosArrayPush(pContracts, &pCopy)) {
      schDestroyLocalMergeContract(pCopy);
      if (TSDB_CODE_SUCCESS == code) {
        code = terrno;
      }
      goto _return;
    }
  }

  for (int32_t i = 0; i < taosArrayGetSize(pLockedTasks); ++i) {
    SSchTask* pTask = *(SSchTask**)taosArrayGet(pLockedTasks, i);
    SCH_LOCK(SCH_WRITE, &pTask->planLock);
  }
  SLocalMergeRuntimeContract* pInstalled = pConsumerTask->plan->pLocalMergeContract;
  bool allInstalled = schLocalMergeContractsEqual(pInstalled, &contract);
  for (int32_t i = 0; allInstalled && i < childNum; ++i) {
    SSchTask* pChild = *(SSchTask**)taosArrayGet(pProducerTasks, i);
    allInstalled = schLocalMergeContractsEqual(pChild->plan->pLocalMergeContract, &contract);
  }
  if (!allInstalled && schLocalMergeContractsSameMembership(pInstalled, &contract)) {
    // The group was installed together with the consumer and only an endpoint recorded on one of
    // its members moved within the dnode. Every serialized member message still carries
    // pInstalled, so keep it: replacing contracts now is what the in-flight members refuse.
    allInstalled = true;
    for (int32_t i = 0; allInstalled && i < childNum; ++i) {
      SSchTask* pChild = *(SSchTask**)taosArrayGet(pProducerTasks, i);
      allInstalled = schLocalMergeContractsEqual(pChild->plan->pLocalMergeContract, pInstalled);
    }
  }
  if (!allInstalled) {
    if (bindConsumerAddr && NULL != pConsumerTask->candidateAddrs) {
      code = TSDB_CODE_ACTION_IN_PROGRESS;
    }
    if (TSDB_CODE_SUCCESS == code && NULL != pConsumerTask->msg) {
      code = TSDB_CODE_ACTION_IN_PROGRESS;
    }
    for (int32_t i = 0; TSDB_CODE_SUCCESS == code && i < childNum; ++i) {
      SSchTask* pChild = *(SSchTask**)taosArrayGet(pProducerTasks, i);
      if (NULL != pChild->msg) {
        code = TSDB_CODE_ACTION_IN_PROGRESS;
      }
    }
  }
  if (TSDB_CODE_SUCCESS == code && !allInstalled) {
    if (bindConsumerAddr) {
      pConsumerTask->plan->execNode = consumerAddr;
    }
    SLocalMergeRuntimeContract* pCopy = *(SLocalMergeRuntimeContract**)taosArrayGet(pContracts, 0);
    SLocalMergeRuntimeContract* pNull = NULL;
    schDestroyLocalMergeContract(pConsumerTask->plan->pLocalMergeContract);
    pConsumerTask->plan->pLocalMergeContract = pCopy;
    taosArraySet(pContracts, 0, &pNull);
    for (int32_t i = 0; i < childNum; ++i) {
      SSchTask* pChild = *(SSchTask**)taosArrayGet(pProducerTasks, i);
      pCopy = *(SLocalMergeRuntimeContract**)taosArrayGet(pContracts, i + 1);
      schDestroyLocalMergeContract(pChild->plan->pLocalMergeContract);
      pChild->plan->pLocalMergeContract = pCopy;
      taosArraySet(pContracts, i + 1, &pNull);
    }
  }
  for (int32_t i = (int32_t)taosArrayGetSize(pLockedTasks) - 1; i >= 0; --i) {
    SSchTask* pTask = *(SSchTask**)taosArrayGet(pLockedTasks, i);
    SCH_UNLOCK(SCH_WRITE, &pTask->planLock);
  }

_return:
  if (NULL != pContracts) {
    for (int32_t i = 0; i < taosArrayGetSize(pContracts); ++i) {
      SLocalMergeRuntimeContract** ppContract = taosArrayGet(pContracts, i);
      if (NULL != ppContract) {
        schDestroyLocalMergeContract(*ppContract);
      }
    }
  }
  taosArrayDestroy(pContracts);
  taosArrayDestroy(pLockedTasks);
  taosArrayDestroy(contract.pProducerIds);
  taosArrayDestroy(pProducerTasks);
  if (TSDB_CODE_SUCCESS != code) {
    qError("%s failed to install node local-merge contract, consumer:%" PRIu64 ", code:%s", __func__,
           pConsumerTask->taskId, tstrerror(code));
  }
  return code;
}

int32_t schInstallLocalMergeRuntimeContracts(SSchJob* pJob, SSchTask* pConsumerTask) {
  if (NULL == pJob || NULL == pConsumerTask || NULL == pConsumerTask->plan || NULL == pConsumerTask->plan->pNode) {
    return TSDB_CODE_INVALID_PARA;
  }
  SCH_LOCK(SCH_WRITE, &pJob->localMergeContractLock);
  int32_t code = schInstallLocalMergeRuntimeContractsLocked(pJob, pConsumerTask);
  SCH_UNLOCK(SCH_WRITE, &pJob->localMergeContractLock);
  return code;
}

static int32_t schPrepareTaskLocalMergeContracts(SSchJob* pJob, SSchTask* pTask) {
  if (NULL == pJob || NULL == pTask || NULL == pTask->plan) {
    return TSDB_CODE_INVALID_PARA;
  }
  // Modify subplans are valid without an operator root and cannot carry a
  // local-merge contract.
  if (NULL == pTask->plan->pNode) {
    return TSDB_CODE_SUCCESS;
  }
  if (NULL != schFindFirstLocalMergeNode(pTask->plan->pNode, LOCAL_MERGE_ROLE_CONSUMER)) {
    return schInstallLocalMergeRuntimeContracts(pJob, pTask);
  }
  if (NULL == schFindFirstLocalMergeNode(pTask->plan->pNode, LOCAL_MERGE_ROLE_PRODUCER) || NULL == pTask->parents) {
    return TSDB_CODE_SUCCESS;
  }
  for (int32_t i = 0; i < taosArrayGetSize(pTask->parents); ++i) {
    SSchTask** ppParent = taosArrayGet(pTask->parents, i);
    if (NULL != ppParent && NULL != *ppParent && NULL != (*ppParent)->plan && NULL != (*ppParent)->plan->pNode &&
        NULL != schFindFirstLocalMergeNode((*ppParent)->plan->pNode, LOCAL_MERGE_ROLE_CONSUMER)) {
      SCH_ERR_RET(schInstallLocalMergeRuntimeContracts(pJob, *ppParent));
    }
  }
  return TSDB_CODE_SUCCESS;
}

void schInitTaskRetryInfo(SSchJob *pJob, SSchTask *pTask, SSchLevel *pLevel) {
  pTask->redirectCtx.redirectDelayMs = 2000;  // 2s by default

  // 3 is the maximum replica factor in tsdb, so here multiply 3 to increase the retry chance
  int32_t REPLICA_FACTOR = 3;

  if (SCH_IS_DATA_BIND_TASK(pTask) || (!SCH_IS_QUERY_JOB(pJob)) || (SCH_ALL != schMgmt.cfg.schPolicy)) {
    int32_t retryNum = ceil((tsMaxRetryWaitTime * 1.0) / pTask->redirectCtx.redirectDelayMs);
    pTask->maxRetryTimes = TMAX(retryNum, tsMaxRetryTimes * REPLICA_FACTOR);
  } else {
    int32_t nodeNum = taosArrayGetSize(pJob->nodeList);
    pTask->maxRetryTimes = TMAX(nodeNum, tsMaxRetryTimes * REPLICA_FACTOR);
  }

  pTask->maxExecTimes = pTask->maxRetryTimes * (pLevel->level + 1);
}

int32_t schInitTask(SSchJob *pJob, SSchTask *pTask, SSubplan *pPlan, SSchLevel *pLevel) {
  int32_t code = 0;

  pTask->plan = pPlan;
  pTask->level = pLevel;
  pTask->seriesId = pJob->seriesId;
  pTask->execId = -1;
  pTask->cqFetchSeq = 1;
  pTask->failedExecId = -2;
  pTask->failedSeriesId = 0;
  pTask->timeoutUsec = SCH_DEFAULT_TASK_TIMEOUT_USEC;
  pTask->clientId = getClientId();
  pTask->taskId = schGenTaskId();

  schInitTaskRetryInfo(pJob, pTask, pLevel);

  pTask->execNodes =
      taosHashInit(pTask->maxExecTimes, taosGetDefaultHashFunction(TSDB_DATA_TYPE_INT), true, HASH_NO_LOCK);
  pTask->profile.execTime = taosArrayInit(pTask->maxExecTimes, sizeof(int64_t));
  if (NULL == pTask->execNodes || NULL == pTask->profile.execTime) {
    SCH_ERR_JRET(terrno);
  }

  SCH_SET_TASK_STATUS(pTask, JOB_TASK_STATUS_INIT);
  pTask->profile.startTs = taosGetTimestampUs();

  SCH_TASK_DLOG("task initialized, max retry(exec):%d(%d), max retry duration:%.2fs", pTask->maxRetryTimes,
                pTask->maxExecTimes, (pTask->redirectCtx.redirectDelayMs * pTask->maxRetryTimes) / 1000.0);

  return TSDB_CODE_SUCCESS;

_return:

  taosArrayDestroy(pTask->profile.execTime);
  taosHashCleanup(pTask->execNodes);

  SCH_RET(code);
}

int32_t schRecordTaskSucceedNode(SSchJob *pJob, SSchTask *pTask) {
  char            buf[256] = {0};
  SQueryNodeAddr *pAddr = NULL;

  if (SCH_IS_LOCAL_EXEC_TASK(pJob, pTask)) {
    return TSDB_CODE_SUCCESS;
  }

  int32_t code = schGetTaskCurrentNodeAddr(pTask, pJob, &pAddr);
  if (code != TSDB_CODE_SUCCESS) {
    SCH_ERR_RET(code);
  }

  pTask->succeedAddr = *pAddr;
  if (pJob->fetchTask != NULL && pJob->cqMode == CQ_QUERY_MODE_DISPATCH) {
    pJob->fetchTask->cqStartupId = pTask->cqStartupId;
  }
  code = epsetToStr(&pAddr->epSet, buf, tListLen(buf));
  if (code == TSDB_CODE_SUCCESS) {
    SCH_TASK_DLOG("recode the success addr:%s", buf);
  } else {
    SCH_TASK_ELOG("failed to print epset due to convert to string failed, code:%s, ignore and continue",
                  tstrerror(code));
  }

  return TSDB_CODE_SUCCESS;
}

/*
 * Whether two addresses name the same taosd process.
 *
 * A block handoff is a pointer handed across tasks, so what it needs is one process, not one
 * vnode: a merge task and the scan tasks it consumes routinely run in different vnodes of the
 * same taosd (nodeId is a vgroup id, epSet is the dnode). The local fetch channel reaches a
 * producer task through the qworker registry of the whole process for exactly that reason.
 */
static bool schIsSameExecProcess(const SQueryNodeAddr* pLeft, const SQueryNodeAddr* pRight) {
  if (NULL == pLeft || NULL == pRight) {
    return false;
  }
  if (pLeft->epSet.numOfEps <= 0 || pRight->epSet.numOfEps <= 0) {
    return false;
  }
  const SEp* pLeftEp = SCH_GET_CUR_EP(pLeft);
  const SEp* pRightEp = SCH_GET_CUR_EP(pRight);
  return pLeftEp->port == pRightEp->port && 0 == strcmp(pLeftEp->fqdn, pRightEp->fqdn);
}

int32_t schBindParentToChildNode(SSchJob* pJob, SSchTask* pParent, const SQueryNodeAddr* pChildAddr) {
  SSchTask* pTask = pParent;

  if (NULL == pParent || NULL == pChildAddr) {
    return TSDB_CODE_SCH_INTERNAL_ERROR;
  }

  if (pParent->plan->execNode.epSet.numOfEps > 0) {
    if (!schIsSameExecProcess(&pParent->plan->execNode, pChildAddr)) {
      SCH_TASK_ELOG("parent task has conflicting child execution nodes, parent:0x%" PRIx64 ", child node:%d"
                    ", parent node:%d, parent ep0:%s:%d, child ep0:%s:%d, parent type:%d gid:%d",
                    pParent->taskId, pChildAddr->nodeId, pParent->plan->execNode.nodeId,
                    SCH_GET_CUR_EP(&pParent->plan->execNode)->fqdn, SCH_GET_CUR_EP(&pParent->plan->execNode)->port,
                    SCH_GET_CUR_EP(pChildAddr)->fqdn, SCH_GET_CUR_EP(pChildAddr)->port,
                    (int32_t)pParent->plan->subplanType, pParent->plan->id.groupId);
      return TSDB_CODE_SCH_INTERNAL_ERROR;
    }

    // The parent is already bound to the producer's process; a second producer merely confirms it.
    return TSDB_CODE_SUCCESS;
  }

  pParent->plan->execNode = *pChildAddr;
  if (NULL != pParent->candidateAddrs) {
    taosArrayClear(pParent->candidateAddrs);
    if (NULL == taosArrayPush(pParent->candidateAddrs, pChildAddr)) {
      SCH_TASK_ELOG("set parent task child execution node failed, parent:0x%" PRIx64 ", node:%d, code:%x - %s",
                    pParent->taskId, pChildAddr->nodeId, terrno, tstrerror(terrno));
      return terrno;
    }
    pParent->candidateIdx = 0;
  }

  return TSDB_CODE_SUCCESS;
}

/*
 * Pin a consumer task to the process running one of its producers.
 *
 * A plan that carries an in-process block exchange expects the producer's blocks as pointers, so
 * the two tasks have to share a taosd. When they cannot -- the producer succeeded somewhere else,
 * or the consumer is already pinned to a different process -- there is no way to honour the plan,
 * and copying instead would silently turn the query into something the plan does not describe.
 * That is a locality loss, not a scheduling hiccup, so it gets its own code and fails the query.
 *
 * Caller must hold pConsumer->planLock.
 */
int32_t schPinConsumerToProducer(SSchJob* pJob, SSchTask* pConsumer, const SQueryNodeAddr* pProducerAddr) {
  int32_t code = schBindParentToChildNode(pJob, pConsumer, pProducerAddr);
  if (TSDB_CODE_SUCCESS == code) {
    return code;
  }

  qError("QID:0x%" PRIx64 ", consumer task 0x%" PRIx64 " cannot be co-located with its producer, code:%x - %s",
         pJob != NULL ? pJob->queryId : 0, SCH_TASK_ID(pConsumer), code, tstrerror(code));
  return TSDB_CODE_QRY_BLOCK_HANDOFF_LOCALITY_LOST;
}

int32_t schAllocTaskExecNode(SSchJob *pJob, SSchTask *pTask, SQueryNodeAddr *addr) {
  int32_t execId = pTask->execId;
  SSchNodeInfo nodeInfo = {.addr = *addr};

  if (taosHashPut(pTask->execNodes, &execId, sizeof(execId), &nodeInfo, sizeof(nodeInfo))) {
    SCH_TASK_ELOG("taosHashPut nodeInfo to execNodes failed, errno:%d", ERRNO);
    SCH_ERR_RET(TSDB_CODE_OUT_OF_MEMORY);
  }

  // Allocate the persistent handle only after this attempt has a cleanup slot.
  SSchNodeInfo *pNode = taosHashGet(pTask->execNodes, &execId, sizeof(execId));
  if (NULL == pNode) return TSDB_CODE_SCH_INTERNAL_ERROR;
  int64_t refId = 0;
  SCH_ERR_RET(rpcAllocHandle(&refId));
  pNode->handle = (void *)refId;
  SCH_SET_TASK_HANDLE(pTask, pNode->handle);
  SCH_TASK_DLOG("task execNode added, execId:%d, handle:%p", execId, pNode->handle);

  return TSDB_CODE_SUCCESS;
}

int32_t schDropTaskExecNode(SSchJob *pJob, SSchTask *pTask, void *handle, int32_t execId) {
  if (NULL == pTask->execNodes) {
    return TSDB_CODE_SUCCESS;
  }

  if (taosHashRemove(pTask->execNodes, &execId, sizeof(execId))) {
    SCH_TASK_DLOG("execId %d already not in execNodeList", execId);
    SCH_ERR_RET(TSDB_CODE_SCH_IGNORE_ERROR);
  } else {
    SCH_TASK_DLOG("execId %d removed from execNodeList", execId);
  }

  if ((execId != pTask->execId) || pTask->waitRetry) {  // ignore it
    SCH_TASK_DLOG("execId %d is already not current execId %d, waitRetry %d", execId, pTask->execId, pTask->waitRetry);
    SCH_ERR_RET(TSDB_CODE_SCH_IGNORE_ERROR);
  }

  return TSDB_CODE_SUCCESS;
}

int32_t schUpdateTaskExecNode(SSchJob *pJob, SSchTask *pTask, void *handle, int32_t execId) {
  if (taosHashGetSize(pTask->execNodes) <= 0) {
    return TSDB_CODE_SUCCESS;
  }

  SSchNodeInfo *nodeInfo = taosHashGet(pTask->execNodes, &execId, sizeof(execId));
  if (NULL == nodeInfo) {  // ignore it
    SCH_TASK_DLOG("handle not updated since execId %d no longer exists, current execId %d, waitRetry %d", execId,
                  pTask->execId, pTask->waitRetry);
    return TSDB_CODE_SUCCESS;
  }

  nodeInfo->handle = handle;

  SCH_TASK_DLOG("handle updated to %p for execId %d", handle, execId);

  return TSDB_CODE_SUCCESS;
}

int32_t schUpdateTaskHandle(SSchJob *pJob, SSchTask *pTask, bool dropExecNode, void *handle, uint64_t seriesId, int32_t execId) {
  if (seriesId != pTask->seriesId || seriesId <= pTask->failedSeriesId) {
    SCH_TASK_DLOG("handle not updated since seriesId:0x%" PRIx64 " is not current seriesId:0x%" PRIx64,
                  seriesId, pTask->seriesId);
    SCH_ERR_RET(TSDB_CODE_SCH_IGNORE_ERROR);
  }

  if (dropExecNode) {
    SCH_RET(schDropTaskExecNode(pJob, pTask, handle, execId));
  }

  SCH_ERR_RET(schUpdateTaskExecNode(pJob, pTask, handle, execId));

  if (execId != pTask->execId || execId <= pTask->failedExecId || pTask->waitRetry) {  // ignore it
    SCH_TASK_DLOG("handle not updated since execId:%d is not latest, current execId:%d, failedExecId:%d, waitRetry:%d",
                  execId, pTask->execId, pTask->failedExecId, pTask->waitRetry);
    SCH_ERR_RET(TSDB_CODE_SCH_IGNORE_ERROR);
  }

  SCH_SET_TASK_HANDLE(pTask, handle);

  return TSDB_CODE_SUCCESS;
}

int32_t schProcessOnTaskFailure(SSchJob *pJob, SSchTask *pTask, int32_t errCode) {
  bool    needRetry = false;
  bool    moved = false;
  int32_t taskDone = 0;
  int8_t  jobStatus = 0;

  if (TSDB_CODE_SCH_IGNORE_ERROR == errCode) {
    return TSDB_CODE_SCH_IGNORE_ERROR;
  }

  // Published output can only be retried with its job. Propagate any remaining failure to the caller.
  if (pJob->earlyMainTasks && atomic_load_8(&pTask->outputPublished)) return errCode;

  pTask->failedExecId = pTask->execId;
  if (schJobNeedToStop(pJob, &jobStatus)) {
    SCH_TASK_DLOG("no more task failure processing cause of job status %s", jobTaskStatusStr(jobStatus));
    SCH_ERR_RET(TSDB_CODE_SCH_IGNORE_ERROR);
  }

  SSchJob* pParentJob = SCH_PARENT_JOB(pJob);
  if (pParentJob->concurrentSubJobs && SCH_IS_SUBQ_JOB(pJob)) {
    SCH_LOCK(SCH_READ, &pParentJob->subJobLock);
    bool published = pJob->resultReady;
    SCH_UNLOCK(SCH_READ, &pParentJob->subJobLock);
    if (published) return errCode;
  }

  int8_t taskStatus = SCH_GET_TASK_STATUS(pTask);
  if (taskStatus == JOB_TASK_STATUS_FAIL || taskStatus == JOB_TASK_STATUS_SUCC) {
    SCH_TASK_ELOG("task already done, status:%s", jobTaskStatusStr(taskStatus));
    SCH_ERR_RET(TSDB_CODE_SCH_STATUS_ERROR);
  }

  if (errCode == TSDB_CODE_SCH_TIMEOUT_ERROR) {
    SCH_LOG_TASK_WAIT_TS(pTask);
  } else {
    SCH_LOG_TASK_END_TS(pTask);
  }

  SCH_TASK_DLOG("taskOnFailure, code:%s", tstrerror(errCode));

  SCH_ERR_RET(schTaskCheckSetRetry(pJob, pTask, errCode, &needRetry));

  if (!needRetry) {
    SCH_TASK_ELOG("task failed and no more retry, code:%s", tstrerror(errCode));
    SCH_SET_TASK_STATUS(pTask, JOB_TASK_STATUS_FAIL);

    if (SCH_JOB_NEED_WAIT(pJob)) {
      SCH_LOCK(SCH_WRITE, &pTask->level->lock);
      pTask->level->taskFailed++;
      taskDone = pTask->level->taskSucceed + pTask->level->taskFailed;
      SCH_UNLOCK(SCH_WRITE, &pTask->level->lock);

      schUpdateJobErrCode(pJob, errCode);

      if (taskDone < pTask->level->taskNum) {
        SCH_TASK_DLOG("need to wait other tasks, doneNum:%d, allNum:%d", taskDone, pTask->level->taskNum);
        SCH_RET(TSDB_CODE_SCH_IGNORE_ERROR);
      }

      SCH_RET(atomic_load_32(&pJob->errCode));
    }
  } else {
    SCH_ERR_RET(schHandleTaskRetry(pJob, pTask));
    return TSDB_CODE_SUCCESS;
  }

  SCH_RET(errCode);
}

// Resume on the worker pool: producer callbacks already hold a task lock.
typedef struct SSchMainTaskWake {
  SSchJob* parent;
  SArray* tasks;
  SSchMainResult result;
} SSchMainTaskWake;

// Called with the root task locked. Claim the status transition under the same
// lock as retry invalidation, then deliver the result outside that lock.
static int32_t schPublishMainResult(SSchJob* job, SSchMainResult result) {
  SSchTask* root = result.task;
  int32_t code = TSDB_CODE_SUCCESS;
  SCH_LOCK(SCH_WRITE, &job->subJobLock);
  bool current = result.seriesId == job->seriesId && result.seriesId != job->invalidatedMainSeries &&
      result.execId == root->execId && result.execId > root->failedExecId &&
      SCH_GET_TASK_STATUS(root) == JOB_TASK_STATUS_PART_SUCC && SCH_GET_JOB_STATUS(job) == JOB_TASK_STATUS_EXEC;
  if (current) {
    code = schUpdateJobStatus(job, JOB_TASK_STATUS_PART_SUCC);
    if (code == TSDB_CODE_SUCCESS) atomic_store_8(&root->outputPublished, 1);
  }
  SCH_UNLOCK(SCH_WRITE, &job->subJobLock);
  if (!current) return TSDB_CODE_SUCCESS;
  if (!code) code = schProcessOnJobPartialSuccess(job);
  return code ? schProcessOnJobFailure(job, code) : TSDB_CODE_SUCCESS;
}

static int32_t schResumeMainTasks(void* param) {
  SSchMainTaskWake* wake = param;
  SSchJob* parent = wake->parent;
  int32_t code = TSDB_CODE_SUCCESS;
  for (int32_t i = 0; i < taosArrayGetSize(wake->tasks); ++i) {
    SSchFlowTask* entry = taosArrayGet(wake->tasks, i);
    SSchTask* task = entry->pTask;
    SCH_LOCK_TASK(task);
    SCH_LOCK(SCH_WRITE, &parent->subJobLock);
    bool resume = task->waitingSubquery && entry->seriesId == parent->seriesId &&
        entry->seriesId == task->seriesId && entry->execId == task->execId &&
        entry->launchSequence == atomic_load_64(&task->launchSequence);
    if (resume) task->waitingSubquery = false;
    SCH_UNLOCK(SCH_WRITE, &parent->subJobLock);
    if (resume && !schJobNeedToStop(parent, NULL)) code = schDelayLaunchTask(parent, task);
    SCH_UNLOCK_TASK(task);
    if (code) {
      (void)schHandleJobFailure(parent, code);
      break;
    }
  }
  // The root lock also serializes completion with the start of a main-job retry.
  if (!code && wake->result.task) {
    SCH_LOCK_TASK(wake->result.task);
    if (!schJobNeedToStop(parent, NULL)) code = schPublishMainResult(parent, wake->result);
    SCH_UNLOCK_TASK(wake->result.task);
  }
  taosArrayDestroy(wake->tasks);
  (void)schReleaseJob(parent->refId);
  taosMemoryFree(wake);
  return code;
}

static int32_t schWakeMainTasks(SSchJob* parent, SArray* tasks, SSchMainResult result) {
  if (!tasks && !result.task) return TSDB_CODE_SUCCESS;
  SSchMainTaskWake* wake = taosMemoryCalloc(1, sizeof(*wake));
  int32_t code = wake ? schAcquireJob(parent->refId, &wake->parent) : terrno;
  if (TSDB_CODE_SUCCESS == code) {
    wake->tasks = tasks;
    wake->result = result;
    code = taosAsyncExec(schResumeMainTasks, wake, NULL);
    if (TSDB_CODE_SUCCESS == code) return code;
    (void)schReleaseJob(parent->refId);
  }
  taosArrayDestroy(tasks);
  taosMemoryFree(wake);
  return code;
}

int32_t schProcessOnSubJobSuccess(SSchJob *pJob) {
  SSchJob* pParent = pJob->parent;
  if (pParent->concurrentSubJobs) {
    SCH_LOCK(SCH_WRITE, &pParent->subJobLock);
    if (pJob->resultReady || pJob->subJobRestarting ||
        NULL == pJob->fetchTask || pJob->fetchTask->seriesId != pJob->seriesId ||
        schJobNeedToStop(pParent, NULL)) {
      SCH_UNLOCK(SCH_WRITE, &pParent->subJobLock);
      return TSDB_CODE_SCH_IGNORE_ERROR;
    }
    pJob->resultReady = true;
    int32_t doneNum = atomic_add_fetch_32(&pParent->subJobDoneNum, 1);
    bool ready = doneNum == taosArrayGetSize(pParent->subJobs);
    SCH_JOB_DLOG("subquery result is ready, taskId:0x%" PRIx64 ", execId:%d, readySubJobs:%d",
                 pJob->fetchTask->taskId, pJob->fetchTask->execId, doneNum);
    for (int32_t i = 0; i < taosArrayGetSize(pJob->dependentJobs); ++i) {
      int32_t consumer = *(int32_t*)taosArrayGet(pJob->dependentJobs, i);
      SSchJob* pConsumer = taosArrayGetP(pParent->subJobs, consumer);
      if (--pConsumer->pendingDependencies == 0) ready = true;
    }
    SArray* waiting = pJob->waitingMainTasks;
    pJob->waitingMainTasks = NULL;
    SSchMainResult result = {0};
    if (doneNum == taosArrayGetSize(pParent->subJobs)) {
      result = pParent->pendingMainResult;
      pParent->pendingMainResult.task = NULL;
    }
    SCH_UNLOCK(SCH_WRITE, &pParent->subJobLock);
    SCH_ERR_RET(schWakeMainTasks(pParent, waiting, result));
    if (result.task) return TSDB_CODE_SUCCESS;
    return ready ? schLaunchReadySubJobs(pJob) : TSDB_CODE_SUCCESS;
  }
  int64_t doneNum = atomic_add_fetch_32(&pParent->subJobDoneNum, 1);

  if (pParent->subJobExecIdx < pParent->subJobs->size) {
    SCH_RET(schLaunchJobImpl(taosArrayGetP(pParent->subJobs, pParent->subJobExecIdx++)));
  }
  
  if (SCH_SUB_JOBS_EXEC_FINISHED(pParent, doneNum)) {
    return schLaunchJobImpl(pParent);
  }

  return TSDB_CODE_SUCCESS;
}

static int32_t schRegisterExchangeInput(SSchJob* pJob, SSchTask* pTask, SSchTask* pParent) {
  int32_t code = TSDB_CODE_SUCCESS;
  // Reset holds the receiving task's lock while clearing its plan and childReady.
  if (pJob->earlyMainTasks && pTask->seriesId != atomic_load_64(&pJob->seriesId)) {
    return TSDB_CODE_SCH_IGNORE_ERROR;
  }

  // Installing the exchange input binds the consumer to the producer's process
  // and replaces its downstream sources with the producer's current output
  // shard routes. The early-main-task caller already owns the consumer's task
  // lock, and that lock is not recursive, so the fill must be told about it.
  bool consumerRestarted = false;
  SCH_ERR_RET(schFillExchangeOutputShardsImpl(pJob, pTask, pParent, SCH_IS_LOCAL_EXEC_TASK(pJob, pTask),
                                              &consumerRestarted, pJob->earlyMainTasks));

  if (consumerRestarted) {
    SCH_TASK_DLOG("restart consumer task after output shard update, source:%" PRIu64 ", consumer:%" PRIu64,
                  pTask->taskId, pParent->taskId);
    SCH_ERR_RET(schDelayLaunchTask(pJob, pParent));
    return TSDB_CODE_SUCCESS;
  }
  if (pParent->waitRetry && pParent->seriesId == pJob->seriesId) {
    SCH_TASK_DLOG("consumer task is being rebuilt after output shard update, source:%" PRIu64 ", consumer:%" PRIu64,
                  pTask->taskId, pParent->taskId);
    return TSDB_CODE_SUCCESS;
  }

  int32_t readyNum = atomic_add_fetch_32(&pParent->childReady, 1);

  if (SCH_TASK_READY_FOR_LAUNCH(readyNum, pParent)) {
    // this is a redirect process for parent task, since the original pParent task has already failed before.
    // TODO refactor optimize: update the candidate address
    // set the address from the pTask->succeedAddr, the vnode that successfully executed subquery already
    if (pParent->redirectCtx.inRedirect && (!SCH_IS_DATA_BIND_TASK(pParent))) {
      code = schSwitchTaskCandidateAddr(pJob, pParent);

      // if all vnodes are tried, let's switch the epset for each vnode for the next round
      if (pParent->retryTimes > taosArrayGetSize(pParent->candidateAddrs)) {
        SCH_ERR_RET(schUpdateCurrentEpset(pParent, pJob));
      }
    }

    SCH_TASK_DLOG("all %d children task done, start to launch parent task, TID:0x%" PRIx64, readyNum, pParent->taskId);

    pParent->seriesId = pJob->earlyMainTasks ? pTask->seriesId : pJob->seriesId;

    SCH_ERR_RET(schDelayLaunchTask(pJob, pParent));
  }
  return TSDB_CODE_SUCCESS;
}

int32_t schProcessOnTaskSuccess(SSchJob *pJob, SSchTask *pTask) {
  int32_t code = 0;
  if (pJob->earlyMainTasks && atomic_load_8(&pTask->outputPublished)) return TSDB_CODE_SCH_IGNORE_ERROR;

  SCH_TASK_TLOG("taskOnSuccess, status:%s", SCH_GET_TASK_STATUS_STR(pTask));

  SCH_LOG_TASK_END_TS(pTask);

  int32_t taskDone = atomic_add_fetch_32(&pTask->level->taskExecDoneNum, 1);

  SCH_SET_TASK_STATUS(pTask, JOB_TASK_STATUS_PART_SUCC);

  SCH_ERR_RET(schRecordTaskSucceedNode(pJob, pTask));
  SCH_ERR_RET(schLaunchTasksInFlowCtrlList(pJob, pTask));

  int32_t parentNum = pTask->parents ? (int32_t)taosArrayGetSize(pTask->parents) : 0;
  if (parentNum > 0) {
    if (pJob->earlyMainTasks) atomic_store_8(&pTask->outputPublished, 1);
    int32_t curPhase = SCH_GET_JOB_PHASE(pJob);
    if (curPhase == QUERY_PHASE_EXEC_DATA_QUERY) {
      (void)schCasJobPhase(pJob, curPhase, QUERY_PHASE_EXEC_WAITING_CHILDREN, false);
    }
  }
  if (parentNum == 0) {
    /* A query whose level 0 carries several result tasks (every vgroup of a stable scan) fetches
     * one stream per task: register the task before the job is announced as fetchable. A
     * single-task level keeps the plain single-stream fetch untouched, unless that task publishes
     * independent output shards: each shard then becomes its own fetch stream and the client
     * fetches them concurrently. */
    bool multiRoot = (0 == pTask->level->level && pTask->level->taskNum > 1 && SCH_IS_QUERY_JOB(pJob) &&
                      SCH_JOB_NEED_FETCH(pJob) && SCH_TASK_NEED_FETCH(pTask));
    bool orderedOutput = false;
    if (NULL != pTask->plan && NULL != pTask->plan->pDataSink &&
        QUERY_NODE_PHYSICAL_PLAN_SHARDER == nodeType((SNode*)pTask->plan->pDataSink)) {
      orderedOutput = ((const SDataSharderNode*)pTask->plan->pDataSink)->shardOrderedOutput;
    }
    bool shardRoot = (0 == pTask->level->level && 1 == pTask->level->taskNum && SCH_IS_QUERY_JOB(pJob) &&
                      SCH_JOB_NEED_FETCH(pJob) && SCH_TASK_NEED_FETCH(pTask) && !orderedOutput &&
                      NULL != pTask->pOutputShards && taosArrayGetSize(pTask->pOutputShards) > 1);
    if (multiRoot) {
      SCH_ERR_RET(schRegisterFetchSource(pJob, pTask));
    } else if (shardRoot) {
      SCH_ERR_RET(schRegisterOutputShardFetchSources(pJob, pTask));
    }

    int32_t taskDone = 0;
    if (SCH_JOB_NEED_WAIT(pJob)) {
      SCH_LOCK(SCH_WRITE, &pTask->level->lock);
      pTask->level->taskSucceed++;
      taskDone = pTask->level->taskSucceed + pTask->level->taskFailed;
      SCH_UNLOCK(SCH_WRITE, &pTask->level->lock);

      if (taskDone < pTask->level->taskNum) {
        SCH_TASK_DLOG("wait all tasks, done:%d, all:%d", taskDone, pTask->level->taskNum);
        return TSDB_CODE_SUCCESS;
      }

      SCH_TASK_TLOG("taskDone number reach level task number, done:%d, total:%d", taskDone, pTask->level->taskNum);

      if (pTask->level->taskFailed > 0) {
        SCH_RET(schHandleJobFailure(pJob, pJob->errCode));
      }

      SCH_RET(schSwitchJobStatus(pJob, JOB_TASK_STATUS_PART_SUCC, NULL));
    }

    if (!multiRoot || NULL == pJob->fetchTask) {
      pJob->fetchTask = pTask;
    }
    pJob->resNode = pTask->succeedAddr;

    if (SCH_IS_PARENT_JOB(pJob)) {
      if (pJob->earlyMainTasks) {
        SCH_LOCK(SCH_WRITE, &pJob->subJobLock);
        bool pending = pJob->subJobDoneNum < taosArrayGetSize(pJob->subJobs);
        SSchMainResult result = {.task = pTask, .seriesId = pTask->seriesId, .execId = pTask->execId};
        if (pending && result.seriesId == pJob->seriesId && result.seriesId != pJob->invalidatedMainSeries) {
          pJob->pendingMainResult = result;
          int32_t phase = SCH_GET_JOB_PHASE(pJob);
          if (phase == QUERY_PHASE_EXEC_DATA_QUERY || phase == QUERY_PHASE_EXEC_MERGE_QUERY) {
            (void)schCasJobPhase(pJob, phase, QUERY_PHASE_EXEC_WAITING_CHILDREN, false);
          }
        }
        SCH_UNLOCK(SCH_WRITE, &pJob->subJobLock);
        return pending ? TSDB_CODE_SUCCESS : schPublishMainResult(pJob, result);
      }
      /* The first root stream makes the job fetchable; later ones only add a source. Switching
       * FETCHING back to PARTIAL_SUCCEED is not a legal transition and would fail the job. */
      if (multiRoot && JOB_TASK_STATUS_EXEC != SCH_GET_JOB_STATUS(pJob)) {
        /* The first root stream already announced the job as fetchable and returned, the same
         * way the single-root path returns from its status switch below. */
        SCH_TASK_DLOG("root task ready after the job became fetchable, taskId:%" PRIu64, pTask->taskId);
        return TSDB_CODE_SUCCESS;
      }
      SCH_RET(schSwitchJobStatus(pJob, JOB_TASK_STATUS_PART_SUCC, NULL));
    } else {
      SCH_RET(schProcessOnSubJobSuccess(pJob));
    }
  }

  for (int32_t i = 0; i < parentNum; ++i) {
    SSchTask *pParent = *(SSchTask **)taosArrayGet(pTask->parents, i);
    if (NULL == pParent) {
      SCH_TASK_ELOG("fail to get task %d pParent, parentNum:%d", i, parentNum);
      SCH_ERR_RET(TSDB_CODE_SCH_INTERNAL_ERROR);
    }

    if (pJob->earlyMainTasks) SCH_LOCK_TASK(pParent);
    code = schRegisterExchangeInput(pJob, pTask, pParent);
    if (pJob->earlyMainTasks) SCH_UNLOCK_TASK(pParent);
    SCH_ERR_RET(code);
  }

  if (!pJob->earlyMainTasks && taskDone == pTask->level->taskNum) {
    SCH_ERR_RET(schLaunchJobLowerLevel(pJob, pTask));
  }

  return TSDB_CODE_SUCCESS;
}

int32_t schRescheduleTask(SSchJob *pJob, SSchTask *pTask) {
  if (!schMgmt.cfg.enableReSchedule) {
    return TSDB_CODE_SUCCESS;
  }

  if (SCH_IS_DATA_BIND_TASK(pTask)) {
    return TSDB_CODE_SUCCESS;
  }

  if (SCH_TASK_TIMEOUT(pTask) && JOB_TASK_STATUS_EXEC == pTask->status && pJob->fetchTask != pTask &&
      taosArrayGetSize(pTask->candidateAddrs) > 1) {
    SCH_TASK_DLOG("task execId %d will be rescheduled now", pTask->execId);
    // The retry reset fences the entire local-merge group before it clears
    // remote execution nodes, so the old attempt remains observable here.
    SCH_ERR_RET(schProcessOnTaskFailure(pJob, pTask, TSDB_CODE_SCH_TIMEOUT_ERROR));
  }

  return TSDB_CODE_SUCCESS;
}

int32_t schChkUpdateRedirectCtx(SSchJob *pJob, SSchTask *pTask, bool resetRetry) {
  SSchRedirectCtx *pCtx = &pTask->redirectCtx;

  pCtx->inRedirect = true;

  if (resetRetry) {
    pCtx->startTs = taosGetTimestampMs();  //always reset startTs & retryTimes for succ task
    pTask->retryTimes = 0;

    SCH_TASK_DLOG("reset succ task retryInfo, start %d/%d redirect retry, delayExec:%.2fs, startTs:%" PRId64,
                  pTask->retryTimes, pTask->maxRetryTimes, pTask->delayExecMs / 1000.0, pCtx->startTs);
  } else {
    double elapsed = 0;
    if (pCtx->startTs <= 0) {
      pCtx->startTs = taosGetTimestampMs();
    } else {
      elapsed = (taosGetTimestampMs() - pCtx->startTs) / 1000.0;
    }

    SCH_TASK_DLOG("update failed task redirectCtx, current %d/%d redirect retry, delayExec:%.2fs, startTs:%" PRId64
                  " ,elapsed:%.2fs",
                  pTask->retryTimes, pTask->maxRetryTimes, pTask->delayExecMs / 1000.0, pCtx->startTs, elapsed);
  }

  return TSDB_CODE_SUCCESS;
}

int32_t schResetTaskForRetry(SSchJob *pJob, SSchTask *pTask) {
  int32_t code = TSDB_CODE_SUCCESS;
  // A NULL job reaches here from the standalone exchange-fill path, where no
  // job-level subquery bookkeeping or flow control exists to reset.
  if (pJob != NULL) {
    if (pJob->earlyMainTasks) {
      SCH_LOCK(SCH_WRITE, &pJob->subJobLock);
      pTask->waitingSubquery = false;
      pTask->nextSubqueryDep = 0;
      atomic_store_8(&pTask->outputPublished, 0);
      SCH_UNLOCK(SCH_WRITE, &pJob->subJobLock);
    }
    (void)atomic_add_fetch_64(&pTask->launchSequence, 1);
    int32_t flowCode = schLaunchTasksInFlowCtrlList(pJob, pTask);
    if (TSDB_CODE_SUCCESS != flowCode) {
      (void)schHandleJobFailure(pJob, flowCode);
    }
  }
  pTask->waitRetry = true;

  if (pTask->delayTimer) {
    UNUSED(taosTmrStop(pTask->delayTimer));
  }

  /* Fence every member before dropping execution nodes.  A failed or timed
   * out fence deliberately leaves the job fenced and prevents stale launch. */
  int32_t functionId = schLocalMergeFunctionIdForTask(pTask);
  if (functionId > 0 &&
      (NULL == pJob || pJob->localMergeFencePreparedSeries != pJob->seriesId ||
       pJob->localMergeFencePreparedFunctionId != functionId)) {
    code = schFenceLocalMergeTask(pJob, pTask);
    if (TSDB_CODE_SUCCESS != code) {
      qError("%s local-merge fence failed, taskId:%" PRIu64 ", code:%s", __func__, pTask->taskId, tstrerror(code));
      return code;
    }
    pJob->localMergeFencePreparedSeries = pJob->seriesId;
    pJob->localMergeFencePreparedFunctionId = functionId;
  }
  schDropTaskOnExecNode(pJob, pTask);
  taosHashClear(pTask->execNodes);
  (void)schRemoveTaskFromExecList(pJob, pTask);  // ignore error
  // Relaunch must reinsert an unfinished task for result-release cleanup.
  SCH_SET_TASK_STATUS(pTask, JOB_TASK_STATUS_INIT);
  schDeregisterTaskHb(pJob, pTask);
  if (!pTask->target) {
    taosMemoryFreeClear(pTask->msg);
    pTask->msgLen = 0;
  }
  pTask->lastMsgType = 0;
  pTask->childReady = 0;
  taosArrayDestroy(pTask->pOutputShards);
  pTask->pOutputShards = NULL;
  pTask->outputShardVersion = 0;
  pTask->queryRspAccepted = false;
  pTask->runtimeParaSetVersion = 0;
  pTask->runtimeParaSetExecId = -1;
  TAOS_MEMSET(&pTask->succeedAddr, 0, sizeof(pTask->succeedAddr));
  return TSDB_CODE_SUCCESS;
}

#if 0

int32_t schDoTaskRedirect(SSchJob *pJob, SSchTask *pTask, SDataBuf *pData, int32_t rspCode) {
  int32_t code = 0;

  SCH_TASK_DLOG("task will be redirected now, status:%s, code:%s", SCH_GET_TASK_STATUS_STR(pTask), tstrerror(rspCode));

  if (!NO_RET_REDIRECT_ERROR(rspCode)) {
    SCH_UPDATE_REDIRECT_CODE(pJob, rspCode);
  }

  SCH_ERR_JRET(schChkUpdateRedirectCtx(pJob, pTask, pData ? pData->pEpSet : NULL, rspCode));

  SCH_ERR_RET(schResetTaskForRetry(pJob, pTask));

  if (SCH_IS_DATA_BIND_TASK(pTask)) {
    if (pData && pData->pEpSet) {
      SCH_ERR_JRET(schUpdateTaskCandidateAddr(pJob, pTask, pData->pEpSet));
    } else if (SYNC_SELF_LEADER_REDIRECT_ERROR(rspCode)) {
      SQueryNodeAddr *addr = taosArrayGet(pTask->candidateAddrs, pTask->candidateIdx);
      if (NULL == addr) {
        SCH_TASK_ELOG("fail to get the %dth condidateAddr, totalNum:%d", pTask->candidateIdx,
                      (int32_t)taosArrayGetSize(pTask->candidateAddrs));
        SCH_ERR_JRET(TSDB_CODE_SCH_INTERNAL_ERROR);
      }

      SEp *pEp = &addr->epSet.eps[addr->epSet.inUse];
      SCH_TASK_DLOG("task retry node %d current ep, idx:%d/%d,%s:%d, code:%s", addr->nodeId, addr->epSet.inUse,
                    addr->epSet.numOfEps, pEp->fqdn, pEp->port, tstrerror(rspCode));
    } else {
      SQueryNodeAddr *addr = taosArrayGet(pTask->candidateAddrs, pTask->candidateIdx);
      if (NULL == addr) {
        SCH_TASK_ELOG("fail to get the %dth condidateAddr, totalNum:%d", pTask->candidateIdx,
                      (int32_t)taosArrayGetSize(pTask->candidateAddrs));
        SCH_ERR_JRET(TSDB_CODE_SCH_INTERNAL_ERROR);
      }

      SCH_SWITCH_EPSET(addr);
      SCH_TASK_DLOG("switch task target node %d epset to %d/%d", addr->nodeId, addr->epSet.inUse, addr->epSet.numOfEps);
    }

    SCH_SET_TASK_STATUS(pTask, JOB_TASK_STATUS_INIT);

    SCH_ERR_JRET(schDelayLaunchTask(pJob, pTask));

    return TSDB_CODE_SUCCESS;
  }

  // merge plan

  pTask->childReady = 0;

  qClearSubplanExecutionNode(pTask->plan);

  // Note: current error task and upper level merge task
  if ((pData && 0 == pData->len) || NULL == pData) {
    SCH_ERR_JRET(schSwitchTaskCandidateAddr(pJob, pTask));
  }

  SCH_SET_TASK_STATUS(pTask, JOB_TASK_STATUS_INIT);

  int32_t childrenNum = taosArrayGetSize(pTask->children);
  for (int32_t i = 0; i < childrenNum; ++i) {
    SSchTask *pChild = taosArrayGetP(pTask->children, i);
    SCH_LOCK_TASK(pChild);
    (void)schDoTaskRedirect(pJob, pChild, NULL, rspCode);  // error handled internal
    SCH_UNLOCK_TASK(pChild);
  }

  return TSDB_CODE_SUCCESS;

_return:

  SCH_RET(schProcessOnTaskFailure(pJob, pTask, code));
}

int32_t schResetTaskSetLevelInfo(SSchJob *pJob, SSchTask *pTask) {
  SSchLevel *pLevel = pTask->level;

  SCH_TASK_DLOG("start to reset level for current task set, execDone:%d, launched:%d",
                atomic_load_32(&pLevel->taskExecDoneNum), atomic_load_32(&pLevel->taskLaunchedNum));

  if (SCH_GET_TASK_STATUS(pTask) >= JOB_TASK_STATUS_PART_SUCC) {
    (void)atomic_sub_fetch_32(&pLevel->taskExecDoneNum, 1);
  }

  (void)atomic_sub_fetch_32(&pLevel->taskLaunchedNum, 1);

  int32_t childrenNum = taosArrayGetSize(pTask->children);
  for (int32_t i = 0; i < childrenNum; ++i) {
    SSchTask *pChild = taosArrayGetP(pTask->children, i);
    if (NULL == pChild) {
      SCH_TASK_ELOG("fail to get the %dth child, childrenNum:%d", i, childrenNum);
      SCH_ERR_RET(TSDB_CODE_SCH_INTERNAL_ERROR);
    }

    SCH_LOCK_TASK(pChild);
    pLevel = pChild->level;
    (void)atomic_sub_fetch_32(&pLevel->taskExecDoneNum, 1);
    (void)atomic_sub_fetch_32(&pLevel->taskLaunchedNum, 1);
    SCH_UNLOCK_TASK(pChild);
  }

  SCH_TASK_DLOG("end to reset level for current task set, execDone:%d, launched:%d",
                atomic_load_32(&pLevel->taskExecDoneNum), atomic_load_32(&pLevel->taskLaunchedNum));

  return TSDB_CODE_SUCCESS;
}

int32_t schHandleTaskSetRetry(SSchJob *pJob, SSchTask *pTask, SDataBuf *pData, int32_t rspCode) {
  int32_t code = 0;

  SCH_ERR_JRET(schChkResetJobRetry(pJob, rspCode));

  if (SYNC_OTHER_LEADER_REDIRECT_ERROR(rspCode)) {
    if (NULL == pData->pEpSet) {
      SCH_TASK_ELOG("epset updating excepted, error:%s", tstrerror(rspCode));
      code = TSDB_CODE_INVALID_MSG;
      goto _return;
    }
  }

  SCH_TASK_DLOG("start to redirect current task set cause of error: %s", tstrerror(rspCode));

  SCH_ERR_JRET(schResetTaskSetLevelInfo(pJob, pTask));

  SCH_RESET_JOB_LEVEL_IDX(pJob);
  atomic_add_fetch_64(&pJob->seriesId, 1);

  code = schDoTaskRedirect(pJob, pTask, pData, rspCode);

  taosMemoryFreeClear(pData->pData);
  taosMemoryFreeClear(pData->pEpSet);

  SCH_RET(code);

_return:

  taosMemoryFreeClear(pData->pData);
  taosMemoryFreeClear(pData->pEpSet);

  SCH_RET(schProcessOnTaskFailure(pJob, pTask, code));
}
#endif

int32_t schPushTaskToExecList(SSchJob *pJob, SSchTask *pTask) {
  int32_t code = taosHashPut(pJob->execTasks, &pTask->taskId, sizeof(pTask->taskId), &pTask, POINTER_BYTES);
  if (0 != code) {
    if (HASH_NODE_EXIST(code)) {
      SCH_TASK_DLOG("task already in execTask list, code:0x%x", code);
      return TSDB_CODE_SUCCESS;
    }

    SCH_TASK_ELOG("taosHashPut task to execTask list failed, code:0x%x", code);
    SCH_ERR_RET(code);
  }

  SCH_TASK_TLOG("task added to execTask list, numOfTasks:%d", taosHashGetSize(pJob->execTasks));

  return TSDB_CODE_SUCCESS;
}

/*
int32_t schMoveTaskToSuccList(SSchJob *pJob, SSchTask *pTask, bool *moved) {
  if (0 != taosHashRemove(pJob->execTasks, &pTask->taskId, sizeof(pTask->taskId))) {
    SCH_TASK_WLOG("remove task from execTask list failed, may not exist, status:%s", SCH_GET_TASK_STATUS_STR(pTask));
  } else {
    SCH_TASK_DLOG("task removed from execTask list, numOfTasks:%d", taosHashGetSize(pJob->execTasks));
  }

  int32_t code = taosHashPut(pJob->succTasks, &pTask->taskId, sizeof(pTask->taskId), &pTask, POINTER_BYTES);
  if (0 != code) {
    if (HASH_NODE_EXIST(code)) {
      *moved = true;
      SCH_TASK_ELOG("task already in succTask list, status:%s", SCH_GET_TASK_STATUS_STR(pTask));
      SCH_ERR_RET(TSDB_CODE_SCH_STATUS_ERROR);
    }

    SCH_TASK_ELOG("taosHashPut task to succTask list failed, errno:%d", ERRNO);
    SCH_ERR_RET(TSDB_CODE_OUT_OF_MEMORY);
  }

  *moved = true;

  SCH_TASK_DLOG("task moved to succTask list, numOfTasks:%d", taosHashGetSize(pJob->succTasks));

  return TSDB_CODE_SUCCESS;
}

int32_t schMoveTaskToFailList(SSchJob *pJob, SSchTask *pTask, bool *moved) {
  *moved = false;

  if (0 != taosHashRemove(pJob->execTasks, &pTask->taskId, sizeof(pTask->taskId))) {
    SCH_TASK_WLOG("remove task from execTask list failed, may not exist, status:%s", SCH_GET_TASK_STATUS_STR(pTask));
  }

  int32_t code = taosHashPut(pJob->failTasks, &pTask->taskId, sizeof(pTask->taskId), &pTask, POINTER_BYTES);
  if (0 != code) {
    if (HASH_NODE_EXIST(code)) {
      *moved = true;

      SCH_TASK_WLOG("task already in failTask list, status:%s", SCH_GET_TASK_STATUS_STR(pTask));
      SCH_ERR_RET(TSDB_CODE_SCH_STATUS_ERROR);
    }

    SCH_TASK_ELOG("taosHashPut task to failTask list failed, errno:%d", ERRNO);
    SCH_ERR_RET(TSDB_CODE_OUT_OF_MEMORY);
  }

  *moved = true;

  SCH_TASK_DLOG("task moved to failTask list, numOfTasks:%d", taosHashGetSize(pJob->failTasks));

  return TSDB_CODE_SUCCESS;
}

int32_t schMoveTaskToExecList(SSchJob *pJob, SSchTask *pTask, bool *moved) {
  if (0 != taosHashRemove(pJob->succTasks, &pTask->taskId, sizeof(pTask->taskId))) {
    SCH_TASK_WLOG("remove task from succTask list failed, may not exist, status:%s", SCH_GET_TASK_STATUS_STR(pTask));
  }

  int32_t code = taosHashPut(pJob->execTasks, &pTask->taskId, sizeof(pTask->taskId), &pTask, POINTER_BYTES);
  if (0 != code) {
    if (HASH_NODE_EXIST(code)) {
      *moved = true;

      SCH_TASK_ELOG("task already in execTask list, status:%s", SCH_GET_TASK_STATUS_STR(pTask));
      SCH_ERR_RET(TSDB_CODE_SCH_STATUS_ERROR);
    }

    SCH_TASK_ELOG("taosHashPut task to execTask list failed, errno:%d", ERRNO);
    SCH_ERR_RET(TSDB_CODE_OUT_OF_MEMORY);
  }

  *moved = true;

  SCH_TASK_DLOG("task moved to execTask list, numOfTasks:%d", taosHashGetSize(pJob->execTasks));

  return TSDB_CODE_SUCCESS;
}
*/

int32_t schTaskCheckSetRetry(SSchJob *pJob, SSchTask *pTask, int32_t errCode, bool *needRetry) {
  int64_t now = taosGetTimestampMs();
  double  el = 0.0;
  if (pJob->cqMode == CQ_QUERY_MODE_DISPATCH && atomic_load_8(&pJob->execDispatched) != 0) {
    *needRetry = false;
    pJob->noMoreRetry = true;
    SCH_TASK_DLOG("CQ task retry rejected after dispatch, execId:%d, code:%s", pTask->execId,
                  tstrerror(errCode));
    return TSDB_CODE_SUCCESS;
  }
  if (pTask->redirectCtx.startTs != 0) {
    el = (now - pTask->redirectCtx.startTs) / 1000.0;
  }

  if (pJob->noMoreRetry) {
    *needRetry = false;
    SCH_TASK_DLOG("task no more retry since job no more retry, retryTimes:%d/%d", pTask->retryTimes,
                  pTask->maxRetryTimes);
    return TSDB_CODE_SUCCESS;
  }

  // handle transport time out issue
  if (TSDB_CODE_SCH_TIMEOUT_ERROR == errCode) {
    pTask->maxExecTimes++;
    pTask->maxRetryTimes++;
    if (pTask->timeoutUsec < SCH_MAX_TASK_TIMEOUT_USEC) {
      pTask->timeoutUsec *= 2;
      if (pTask->timeoutUsec > SCH_MAX_TASK_TIMEOUT_USEC) {
        pTask->timeoutUsec = SCH_MAX_TASK_TIMEOUT_USEC;
      }
    }
  }

  int32_t code = schFailedTaskNeedRetry(pTask, pJob, errCode);
  if (code != TSDB_CODE_SUCCESS) {
    *needRetry = false;
    return TSDB_CODE_SUCCESS;
  }

  if (!SCH_TASK_NEED_RETRY(pTask->lastMsgType, errCode)) {
    *needRetry = false;
    SCH_TASK_DLOG("task no more retry cause of errCode, errCode:0x%x - %s", errCode, tstrerror(errCode));
    return TSDB_CODE_SUCCESS;
  }

  *needRetry = true;

  SCH_TASK_DLOG("task need the %d/%d retry, elapsedTime:%.2fs, errCode:0x%x - %s", pTask->execId + 1,
                pTask->maxRetryTimes, el, errCode, tstrerror(errCode));
  return TSDB_CODE_SUCCESS;
}

int32_t schHandleTaskRetry(SSchJob *pJob, SSchTask *pTask) {
  (void)atomic_sub_fetch_32(&pTask->level->taskLaunchedNum, 1);

  if (pTask->delayTimer) {
    UNUSED(taosTmrStop(pTask->delayTimer));
  }

  (void)schRemoveTaskFromExecList(pJob, pTask);  // ignore error
  SCH_SET_TASK_STATUS(pTask, JOB_TASK_STATUS_INIT);

  if (SCH_TASK_NEED_FLOW_CTRL(pJob, pTask)) {
    SCH_ERR_RET(schLaunchTasksInFlowCtrlList(pJob, pTask));
  }

  schDeregisterTaskHb(pJob, pTask);

  if (SCH_IS_DATA_BIND_TASK(pTask)) {
    pTask->delayExecMs = pTask->redirectCtx.redirectDelayMs;
    if (pTask->redirectCtx.startTs == 0) {
      pTask->redirectCtx.startTs = taosGetTimestampMs();
    }

    SCH_ERR_RET(schUpdateCurrentEpset(pTask, pJob));
  } else {
    SCH_ERR_RET(schSwitchTaskCandidateAddr(pJob, pTask));
  }

  SCH_ERR_RET(schDelayLaunchTask(pJob, pTask));
  return TSDB_CODE_SUCCESS;
}

static int32_t schSetAddrsFromNodeListImpl(SSchJob *pJob, SSchTask *pTask, uint32_t (*randFp)(void)) {
  int32_t addNum = 0;
  int32_t nodeNum = 0;

  if (pJob->nodeList) {
    nodeNum = taosArrayGetSize(pJob->nodeList);

    for (int32_t i = 0; i < nodeNum; ++i) {
      SQueryNodeLoad *nload = taosArrayGet(pJob->nodeList, i);
      SQueryNodeAddr *naddr = &nload->addr;

      if (NULL == taosArrayPush(pTask->candidateAddrs, naddr)) {
        SCH_TASK_ELOG("taosArrayPush execNode to candidate addrs failed, addNum:%d, errno:%d", addNum, ERRNO);
        SCH_ERR_RET(terrno);
      }

      SQueryNodeAddr *pAddr = taosArrayGet(pTask->candidateAddrs, addNum);
      if (NULL == pAddr) {
        SCH_TASK_ELOG("failed to get copied execNode for follower read selection, candidateAddrs:%p, addNum:%d",
                      pTask->candidateAddrs, addNum);
        SCH_ERR_RET(TSDB_CODE_SCH_INTERNAL_ERROR);
      }

      if (schTaskAllowFollowerRead(pJob, pTask) && pAddr->epSet.numOfEps > 1) {
        pAddr->epSet.inUse = randFp() % pAddr->epSet.numOfEps;
        SCH_TASK_DLOG("randomly selected replica endpoint:%d/%d for follower read", pAddr->epSet.inUse,
                      pAddr->epSet.numOfEps);
      }

      SCH_TASK_TLOG("set %dth candidate addr, id %d, inUse:%d/%d, fqdn:%s, port:%d", i, pAddr->nodeId,
                    pAddr->epSet.inUse, pAddr->epSet.numOfEps, SCH_GET_CUR_EP(pAddr)->fqdn,
                    SCH_GET_CUR_EP(pAddr)->port);

      ++addNum;
    }
  }

  if (addNum <= 0) {
    SCH_TASK_ELOG("no available execNode as candidates, nodeNum:%d", nodeNum);
    SCH_ERR_RET(TSDB_CODE_TSC_NO_EXEC_NODE);
  }

  return TSDB_CODE_SUCCESS;
}

int32_t schSetAddrsFromNodeList(SSchJob *pJob, SSchTask *pTask) {
  return schSetAddrsFromNodeListImpl(pJob, pTask, taosRand);
}

int32_t schSetTaskCandidateAddrsImpl(SSchJob *pJob, SSchTask *pTask, uint32_t (*randFp)(void)) {
  if (NULL != pTask->candidateAddrs) {
    return TSDB_CODE_SUCCESS;
  }

  pTask->candidateAddrs = taosArrayInit(SCHEDULE_DEFAULT_MAX_NODE_NUM, sizeof(SQueryNodeAddr));
  if (NULL == pTask->candidateAddrs) {
    SCH_TASK_ELOG("taosArrayInit %d candidate addrs failed", SCHEDULE_DEFAULT_MAX_NODE_NUM);
    SCH_ERR_RET(terrno);
  }

  const SQueryNodeAddr *pExecNode = schTaskGetExecNode(pTask);
  if (pExecNode->epSet.numOfEps > 0) {
    if (NULL == taosArrayPush(pTask->candidateAddrs, pExecNode)) {
      SCH_TASK_ELOG("taosArrayPush execNode to candidate addrs failed, errno:%d", ERRNO);
      SCH_ERR_RET(terrno);
    }

    SCH_TASK_TLOG("use execNode in plan as candidate addr, numOfEps:%d", pExecNode->epSet.numOfEps);

    SQueryNodeAddr *pAddr = taosArrayGet(pTask->candidateAddrs, 0);
    if (NULL == pAddr) {
      SCH_TASK_ELOG("failed to get copied execNode for follower read selection, candidateAddrs:%p", pTask->candidateAddrs);
      SCH_ERR_RET(TSDB_CODE_SCH_INTERNAL_ERROR);
    }
    if (schTaskAllowFollowerRead(pJob, pTask) && pAddr->epSet.numOfEps > 1) {
      pAddr->epSet.inUse = randFp() % pAddr->epSet.numOfEps;
      SCH_TASK_DLOG("randomly selected replica endpoint:%d/%d for follower read", pAddr->epSet.inUse,
                    pAddr->epSet.numOfEps);
    }

    return TSDB_CODE_SUCCESS;
  }

  if (SCH_IS_DATA_BIND_TASK(pTask)) {
    SCH_TASK_ELOG("no execNode specified for data src task, numOfEps:%d", pExecNode->epSet.numOfEps);
    SCH_ERR_RET(TSDB_CODE_SCH_INTERNAL_ERROR);
  }

  SCH_ERR_RET(schSetAddrsFromNodeListImpl(pJob, pTask, randFp));

  pTask->candidateIdx = randFp() % taosArrayGetSize(pTask->candidateAddrs);
  return TSDB_CODE_SUCCESS;
}

int32_t schSetTaskCandidateAddrs(SSchJob *pJob, SSchTask *pTask) {
  return schSetTaskCandidateAddrsImpl(pJob, pTask, taosRand);
}

#if 0
int32_t schUpdateTaskCandidateAddr(SSchJob *pJob, SSchTask *pTask, SEpSet *pEpSet) {
  int32_t code = TSDB_CODE_SUCCESS;
  if (NULL == pTask->candidateAddrs || 1 != taosArrayGetSize(pTask->candidateAddrs)) {
    SCH_TASK_ELOG("not able to update cndidate addr, addr num %d",
                  (int32_t)(pTask->candidateAddrs ? taosArrayGetSize(pTask->candidateAddrs) : 0));
    SCH_ERR_RET(TSDB_CODE_APP_ERROR);
  }

  SQueryNodeAddr *pAddr = taosArrayGet(pTask->candidateAddrs, 0);
  if (NULL == pAddr) {
    SCH_TASK_ELOG("fail to get task 0th condidataAddr, totalNum:%d", (int32_t)taosArrayGetSize(pTask->candidateAddrs));
    SCH_ERR_RET(TSDB_CODE_SCH_INTERNAL_ERROR);
  }

  char *origEpset = NULL;
  char *newEpset = NULL;

  SCH_ERR_RET(schDumpEpSet(&pAddr->epSet, &origEpset));
  SCH_ERR_JRET(schDumpEpSet(pEpSet, &newEpset));

  SCH_TASK_DLOG("update task target node %d epset from %s to %s", pAddr->nodeId, origEpset, newEpset);

  TAOS_MEMCPY(&pAddr->epSet, pEpSet, sizeof(pAddr->epSet));

_return:

  taosMemoryFree(origEpset);
  taosMemoryFree(newEpset);

  return code;
}
#endif

int32_t schSwitchTaskCandidateAddr(SSchJob *pJob, SSchTask *pTask) {
  SQueryNodeAddr *pAddr = NULL;
  int32_t         code = 0;

  int32_t candidateNum = taosArrayGetSize(pTask->candidateAddrs);
  if (candidateNum <= 1) {
    goto _return;
  }

  switch (schMgmt.cfg.schPolicy) {
    case SCH_LOAD_SEQ:
    case SCH_ALL:
    default:
      if (++pTask->candidateIdx >= candidateNum) {
        pTask->candidateIdx = 0;
      }
      break;
    case SCH_RANDOM: {
      int32_t lastIdx = pTask->candidateIdx;
      while (lastIdx == pTask->candidateIdx) {
        pTask->candidateIdx = taosRand() % candidateNum;
      }
      break;
    }
  }

_return:
  code = schGetTaskCurrentNodeAddr(pTask, pJob, &pAddr);
  if (code == TSDB_CODE_SUCCESS) {
    SCH_TASK_DLOG("switch task exec on candidateIdx:%d/%d, vgId:%d", pTask->candidateIdx, candidateNum, pAddr->nodeId);
  }
  return code;
}

int32_t schRemoveTaskFromExecList(SSchJob *pJob, SSchTask *pTask) {
  int32_t code = taosHashRemove(pJob->execTasks, &pTask->taskId, sizeof(pTask->taskId));
  if (code) {
    SCH_TASK_WLOG("task already not in execTask list, code:0x%x", code);
  }

  return TSDB_CODE_SUCCESS;
}

void schDropTaskOnExecNode(SSchJob *pJob, SSchTask *pTask) {
  if (NULL == pTask->execNodes) {
    SCH_TASK_DLOG("no exec address, status:%s", SCH_GET_TASK_STATUS_STR(pTask));
    return;
  }

  int32_t size = (int32_t)taosHashGetSize(pTask->execNodes);
  if (size <= 0) {
    SCH_TASK_DLOG("task has no execNodes, no need to drop it, status:%s", SCH_GET_TASK_STATUS_STR(pTask));
    return;
  }

  int32_t       i = 0;
  SSchNodeInfo *nodeInfo = taosHashIterate(pTask->execNodes, NULL);
  while (nodeInfo) {
    if (nodeInfo->handle && !nodeInfo->dropSent) {
      SCH_SET_TASK_HANDLE(pTask, nodeInfo->handle);
      void *pExecId = taosHashGetKey(nodeInfo, NULL);
      if (TSDB_CODE_SUCCESS == schBuildAndSendMsg(pJob, pTask, &nodeInfo->addr, TDMT_SCH_DROP_TASK, pExecId)) {
        nodeInfo->dropSent = true;
        SCH_TASK_DLOG("start to drop task's %dth execNode", i);
      }
    } else {
      SCH_TASK_DLOG("no need to drop task %dth execNode", i);
    }

    ++i;
    nodeInfo = taosHashIterate(pTask->execNodes, nodeInfo);
  }

  SCH_TASK_DLOG("task has been dropped on %d exec nodes", size);
}

static int32_t schLocalMergeFunctionIdForTask(const SSchTask *pTask) {
  if (NULL == pTask || NULL == pTask->plan || NULL == pTask->plan->pNode) {
    return 0;
  }
  SPhysiNode *pNode = schFindFirstLocalMergeNode(pTask->plan->pNode, LOCAL_MERGE_ROLE_CONSUMER);
  if (NULL == pNode) {
    pNode = schFindFirstLocalMergeNode(pTask->plan->pNode, LOCAL_MERGE_ROLE_PRODUCER);
  }
  if (NULL == pNode || pNode->paraPlan.para.localMergeScope != LOCAL_MERGE_DNODE_VNODE_TASKS) {
    return 0;
  }
  return pNode->paraPlan.para.localMergeFunctionId;
}

void schRecordLocalMergeFenceAck(SSchJob *pJob, uint64_t generation, int32_t code) {
  if (NULL == pJob) {
    return;
  }
  SCH_LOCK(SCH_WRITE, &pJob->localMergeFenceLock);
  if (!pJob->localMergeFenceActive || pJob->localMergeFenceGeneration != generation) {
    SCH_UNLOCK(SCH_WRITE, &pJob->localMergeFenceLock);
    return;
  }
  if (TSDB_CODE_SUCCESS != code && TSDB_CODE_SUCCESS == pJob->localMergeFenceCode) {
    pJob->localMergeFenceCode = code;
  }
  if (pJob->localMergeFencePending > 0) {
    --pJob->localMergeFencePending;
  }
  if (0 == pJob->localMergeFencePending) {
    if (TSDB_CODE_SUCCESS == pJob->localMergeFenceCode) {
      pJob->localMergeFenceActive = false;
    }
    int32_t postCode = tsem_post(&pJob->localMergeFenceSem);
    if (TSDB_CODE_SUCCESS != postCode) {
      qError("%s failed to wake fence waiter, generation:%" PRIu64 ", code:%s", __func__, generation,
             tstrerror(postCode));
      if (TSDB_CODE_SUCCESS == pJob->localMergeFenceCode) {
        pJob->localMergeFenceCode = postCode;
        pJob->localMergeFenceActive = true;
      }
    }
  }
  SCH_UNLOCK(SCH_WRITE, &pJob->localMergeFenceLock);
}

static int32_t schCountFenceTargets(const SSchTask *pTask) {
  if (NULL == pTask || NULL == pTask->execNodes) {
    return 0;
  }
  int32_t count = 0;
  SSchNodeInfo *pNode = taosHashIterate(pTask->execNodes, NULL);
  while (NULL != pNode) {
    if (NULL != pNode->handle) {
      ++count;
    }
    pNode = taosHashIterate(pTask->execNodes, pNode);
  }
  return count;
}

int32_t schFenceLocalMergeJob(SSchJob *pJob) {
  if (NULL == pJob || NULL == pJob->taskList) {
    return TSDB_CODE_INVALID_PARA;
  }
  SArray *pFunctions = taosArrayInit(4, sizeof(int32_t));
  if (NULL == pFunctions) {
    return terrno;
  }
  int32_t code = TSDB_CODE_SUCCESS;
  void *pIter = taosHashIterate(pJob->taskList, NULL);
  while (NULL != pIter) {
    SSchTask *pTask = *(SSchTask **)pIter;
    int32_t functionId = schLocalMergeFunctionIdForTask(pTask);
    bool seen = false;
    for (int32_t i = 0; functionId > 0 && i < taosArrayGetSize(pFunctions); ++i) {
      int32_t *pValue = taosArrayGet(pFunctions, i);
      if (pValue != NULL && *pValue == functionId) {
        seen = true;
        break;
      }
    }
    if (functionId > 0 && !seen) {
      if (NULL == taosArrayPush(pFunctions, &functionId)) {
        code = terrno;
        break;
      }
      code = schFenceLocalMergeTask(pJob, pTask);
      if (TSDB_CODE_SUCCESS != code) {
        break;
      }
    }
    pIter = taosHashIterate(pJob->taskList, pIter);
  }
  taosArrayDestroy(pFunctions);
  return code;
}

int32_t schFenceLocalMergeTask(SSchJob *pJob, SSchTask *pTask) {
  int32_t functionId = schLocalMergeFunctionIdForTask(pTask);
  if (functionId <= 0) {
    return TSDB_CODE_SUCCESS;
  }
  if (NULL == pJob || NULL == pJob->taskList) {
    return TSDB_CODE_INVALID_PARA;
  }

  int32_t code = TSDB_CODE_SUCCESS;
  SQueryNodeAddr fenceAddr = {0};
  code = schGetLocalMergeTaskAddr(pTask, &fenceAddr);
  if (TSDB_CODE_SUCCESS != code) {
    return code;
  }
  SArray *pMembers = taosArrayInit(1, POINTER_BYTES);
  if (NULL == pMembers) {
    return terrno;
  }
  void *pIter = taosHashIterate(pJob->taskList, NULL);
  while (NULL != pIter) {
    SSchTask *pMember = *(SSchTask **)pIter;
    SQueryNodeAddr memberAddr = {0};
    if (NULL != pMember && functionId == schLocalMergeFunctionIdForTask(pMember) &&
        TSDB_CODE_SUCCESS == schGetLocalMergeTaskAddr(pMember, &memberAddr) &&
        schIsSameLocalMergeDnode(&memberAddr, &fenceAddr) && schCountFenceTargets(pMember) > 0) {
      if (NULL == taosArrayPush(pMembers, &pMember)) {
        code = terrno;
        break;
      }
    }
    pIter = taosHashIterate(pJob->taskList, pIter);
  }
  if (TSDB_CODE_SUCCESS != code || taosArrayGetSize(pMembers) <= 0) {
    taosArrayDestroy(pMembers);
    return code;
  }

  int32_t targetCount = 0;
  for (int32_t i = 0; i < taosArrayGetSize(pMembers); ++i) {
    SSchTask *pMember = *(SSchTask **)taosArrayGet(pMembers, i);
    targetCount += schCountFenceTargets(pMember);
  }
  SCH_LOCK(SCH_WRITE, &pJob->localMergeFenceLock);
  if (pJob->localMergeFenceActive) {
    SCH_UNLOCK(SCH_WRITE, &pJob->localMergeFenceLock);
    taosArrayDestroy(pMembers);
    return TSDB_CODE_ACTION_IN_PROGRESS;
  }
  pJob->localMergeFenceGeneration++;
  pJob->localMergeFenceFunctionId = functionId;
  pJob->localMergeFencePending = targetCount;
  pJob->localMergeFenceCode = TSDB_CODE_SUCCESS;
  pJob->localMergeFenceActive = true;
  uint64_t generation = pJob->localMergeFenceGeneration;
  if (targetCount <= 0) {
    pJob->localMergeFenceActive = false;
    SCH_UNLOCK(SCH_WRITE, &pJob->localMergeFenceLock);
    taosArrayDestroy(pMembers);
    return TSDB_CODE_SUCCESS;
  }
  SCH_UNLOCK(SCH_WRITE, &pJob->localMergeFenceLock);

  for (int32_t i = 0; i < taosArrayGetSize(pMembers); ++i) {
    SSchTask *pMember = *(SSchTask **)taosArrayGet(pMembers, i);
    bool locked = pMember != pTask;
    if (locked) {
      SCH_LOCK_TASK(pMember);
    }
    pMember->pendingNotifyType = TASK_NOTIFY_LOCAL_MERGE_FENCE;
    pMember->pendingNotifyGeneration = generation;
    code = schNotifyTaskOnExecNode(pJob, pMember, TASK_NOTIFY_LOCAL_MERGE_FENCE);
    if (locked) {
      SCH_UNLOCK_TASK(pMember);
    }
    if (TSDB_CODE_SUCCESS != code) {
      qError("%s failed to send fence, taskId:%" PRIu64 ", code:%s", __func__, pMember->taskId, tstrerror(code));
    }
  }

  int32_t waitCode = tsem_timewait(&pJob->localMergeFenceSem, 5000);
  SCH_LOCK(SCH_WRITE, &pJob->localMergeFenceLock);
  if (waitCode == TSDB_CODE_TIMEOUT_ERROR && pJob->localMergeFencePending > 0) {
    pJob->localMergeFenceCode = TSDB_CODE_SCH_TIMEOUT_ERROR;
  }
  code = pJob->localMergeFenceCode;
  if (TSDB_CODE_SUCCESS == code && 0 == pJob->localMergeFencePending) {
    pJob->localMergeFenceActive = false;
  }
  SCH_UNLOCK(SCH_WRITE, &pJob->localMergeFenceLock);
  taosArrayDestroy(pMembers);
  return code;
}

int32_t schNotifyTaskOnExecNode(SSchJob *pJob, SSchTask *pTask, ETaskNotifyType type) {
  int32_t size = (int32_t)taosHashGetSize(pTask->execNodes);
  if (size <= 0) {
    SCH_TASK_DLOG("task no exec address to notify, status:%s", SCH_GET_TASK_STATUS_STR(pTask));
    return TSDB_CODE_SUCCESS;
  }

  int32_t       i = 0;
  SSchNodeInfo *nodeInfo = taosHashIterate(pTask->execNodes, NULL);
  while (nodeInfo) {
    if (nodeInfo->handle && !nodeInfo->dropSent) {
      SCH_SET_TASK_HANDLE(pTask, nodeInfo->handle);
      SSchTaskNotifyParam notify = {.type = type};
      int32_t sendCode = schBuildAndSendMsg(pJob, pTask, &nodeInfo->addr, TDMT_SCH_TASK_NOTIFY, &notify);
      if (TSDB_CODE_SUCCESS != sendCode) {
        if (TASK_NOTIFY_LOCAL_MERGE_FENCE == type) {
          schRecordLocalMergeFenceAck(pJob, pTask->pendingNotifyGeneration, sendCode);
          qError("%s failed to send fence notify, taskId:%" PRIu64 ", code:%s", __func__, pTask->taskId,
                 tstrerror(sendCode));
          nodeInfo = taosHashIterate(pTask->execNodes, nodeInfo);
          ++i;
          continue;
        }
        SCH_ERR_RET(sendCode);
      }
      SCH_TASK_DLOG("start to notify %d to task's %dth execNode", type, i);
    } else {
      SCH_TASK_DLOG("no need to notify %d to task %dth execNode", type, i);
    }

    ++i;
    nodeInfo = taosHashIterate(pTask->execNodes, nodeInfo);
  }

  SCH_TASK_DLOG("task has been notified %d on %d exec nodes", type, size);
  return TSDB_CODE_SUCCESS;
}

int32_t schNotifyTaskParaSetUpdate(SSchJob *pJob, SSchTask *pTask, const SArray *pNewInputShards,
                                   const SArray *pRetireParaIds) {
  if (NULL == pJob || NULL == pTask || (NULL == pNewInputShards && NULL == pRetireParaIds)) {
    return TSDB_CODE_INVALID_PARA;
  }
  int32_t addCount = NULL == pNewInputShards ? 0 : (int32_t)taosArrayGetSize(pNewInputShards);
  int32_t retireCount = NULL == pRetireParaIds ? 0 : (int32_t)taosArrayGetSize(pRetireParaIds);
  if (addCount < 0 || retireCount < 0 || addCount + retireCount <= 0 ||
      (pTask->runtimeParaSetExecId != pTask->execId && pTask->runtimeParaSetVersion != 0) ||
      pTask->runtimeParaSetVersion == UINT64_MAX) {
    return TSDB_CODE_QRY_TASK_STATUS_ERROR;
  }

  int32_t size = (int32_t)taosHashGetSize(pTask->execNodes);
  if (size <= 0) {
    return TSDB_CODE_QRY_TASK_CTX_NOT_EXIST;
  }
  uint64_t version = pTask->runtimeParaSetVersion + 1;
  SSchTaskNotifyParam notify = {.type = TASK_NOTIFY_PARA_SET_UPDATE,
                                 .paraSetVersion = version,
                                 .pNewInputShards = pNewInputShards,
                                 .pRetireParaIds = pRetireParaIds};
  SSchNodeInfo *nodeInfo = taosHashIterate(pTask->execNodes, NULL);
  int32_t sentCount = 0;
  while (NULL != nodeInfo) {
    if (NULL != nodeInfo->handle) {
      SCH_SET_TASK_HANDLE(pTask, nodeInfo->handle);
      int32_t code = schBuildAndSendMsg(pJob, pTask, &nodeInfo->addr, TDMT_SCH_TASK_NOTIFY, &notify);
      if (TSDB_CODE_SUCCESS != code) {
        SCH_TASK_ELOG("failed to send para-set update, taskId:%" PRIu64 ", version:%" PRIu64 ", code:%s",
                      pTask->taskId, version, tstrerror(code));
        return code;
      }
      ++sentCount;
    }
    nodeInfo = taosHashIterate(pTask->execNodes, nodeInfo);
  }
  if (sentCount <= 0) {
    return TSDB_CODE_QRY_TASK_CTX_NOT_EXIST;
  }
  pTask->runtimeParaSetVersion = version;
  pTask->runtimeParaSetExecId = pTask->execId;
  return TSDB_CODE_SUCCESS;
}

int32_t schProcessOnTaskStatusRsp(SQueryNodeEpId *pEpId, SArray *pStatusList) {
  int32_t   taskNum = (int32_t)taosArrayGetSize(pStatusList);
  SSchTask *pTask = NULL;
  SSchJob  *pJob = NULL;

  qDebug("%d task status in hb rsp from nodeId:%d, fqdn:%s, port:%d", taskNum, pEpId->nodeId, pEpId->ep.fqdn,
         pEpId->ep.port);

  for (int32_t i = 0; i < taskNum; ++i) {
    STaskStatus *pStatus = taosArrayGet(pStatusList, i);
    if (NULL == pStatus) {
      qError("fail to get the %dth task status in hb rsp, taskNum:%d", i, taskNum);
      continue;
    }

    int32_t code = 0;

    qDebug("QID:0x%" PRIx64 ", CID:0x%" PRIx64 ", TID:0x%" PRIx64 ", EID:%d task status in server: %s", pStatus->queryId,
           pStatus->clientId, pStatus->taskId, pStatus->execId, jobTaskStatusStr(pStatus->status));

    if (schProcessOnCbBegin(&pJob, &pTask, pStatus->queryId, pStatus->refId, pStatus->subJobId, pStatus->taskId)) {
      continue;
    }

    if (pStatus->execId != pTask->execId) {
      // TODO
      SCH_TASK_DLOG("execId %d mismatch current execId %d", pStatus->execId, pTask->execId);
      schProcessOnCbEnd(pJob, pTask, 0);
      continue;
    }

    if (pStatus->status == JOB_TASK_STATUS_FAIL) {
      // RECORD AND HANDLE ERROR!!!!
      schProcessOnCbEnd(pJob, pTask, 0);
      continue;
    }

    if (pStatus->status == JOB_TASK_STATUS_INIT) {
      code = schRescheduleTask(pJob, pTask);
    }

    schProcessOnCbEnd(pJob, pTask, code);
  }

  return TSDB_CODE_SUCCESS;
}

int32_t schHandleExplainRes(SArray *pExplainRes) {
  int32_t code = 0;
  int32_t resNum = taosArrayGetSize(pExplainRes);
  if (resNum <= 0) {
    goto _return;
  }

  SSchTask *pTask = NULL;
  SSchJob  *pJob = NULL;

  for (int32_t i = 0; i < resNum; ++i) {
    SExplainLocalRsp *localRsp = taosArrayGet(pExplainRes, i);
    if (NULL == localRsp) {
      qError("fail to get the %dth LOCAL explain rsp msg, total:%d", i, resNum);
      continue;
    }

    qDebug("QID:0x%" PRIx64 ", CID:0x%" PRIx64 ", TID:0x%" PRIx64 ", begin to handle LOCAL explain rsp msg",
           localRsp->qId, localRsp->cId, localRsp->tId);

    pJob = NULL;
    (void)schAcquireJob(localRsp->rId, &pJob);
    if (NULL == pJob) {
      qWarn("QID:0x%" PRIx64 ", CID:0x%" PRIx64 ", TID:0x%" PRIx64 " job no exist, may be dropped, refId:0x%" PRIx64,
            localRsp->qId, localRsp->cId, localRsp->tId, localRsp->rId);
      SCH_ERR_JRET(TSDB_CODE_QRY_JOB_NOT_EXIST);
    }

    int8_t status = 0;
    if (schJobNeedToStop(pJob, &status)) {
      SCH_TASK_DLOG("will not do further processing cause of job status %s", jobTaskStatusStr(status));
      (void)schReleaseJob(pJob->refId);
      SCH_ERR_JRET(TSDB_CODE_SCH_IGNORE_ERROR);
    }

    code = schGetTaskInJob(pJob, localRsp->tId, &pTask);

    if (TSDB_CODE_SUCCESS == code) {
      code = schProcessExplainRsp(pJob, pTask, &localRsp->rsp);
    }

    (void)schReleaseJob(pJob->refId);

    qDebug("QID:0x%" PRIx64 ", CID:0x%" PRIx64 ", TID:0x%" PRIx64 ", end to handle LOCAL explain rsp msg, code:%x",
           localRsp->qId, localRsp->cId, localRsp->tId, code);

    SCH_ERR_JRET(code);

    localRsp->rsp.numOfPlans = 0;
    localRsp->rsp.subplanInfo = NULL;
    pTask = NULL;
  }

_return:

  for (int32_t i = 0; i < resNum; ++i) {
    SExplainLocalRsp *localRsp = taosArrayGet(pExplainRes, i);
    if (NULL == localRsp) {
      qError("in _return fail to get the %dth LOCAL explain rsp msg, total:%d", i, resNum);
      continue;
    }

    tFreeSExplainRsp(&localRsp->rsp);
  }

  taosArrayDestroy(pExplainRes);

  SCH_RET(code);
}

static int32_t schEncodeTemplateTask(SSchJob *pJob, SSchTask *pTask, char **msg, int32_t *len) {
  SSchPlanBodyCache *cache = pTask->cachedBody;
  char *body = atomic_load_ptr(&cache->body);
  if (!body) {
    int32_t code = TSDB_CODE_SUCCESS;
    SCH_LOCK(SCH_WRITE, &pJob->planBodyCacheLock);
    body = atomic_load_ptr(&cache->body);
    if (!body) {
      code = qSubPlanBuildInvariantBody(pTask->plan, &body, &cache->len);
      if (code == TSDB_CODE_SUCCESS) atomic_store_ptr(&cache->body, body);
    }
    SCH_UNLOCK(SCH_WRITE, &pJob->planBodyCacheLock);
    SCH_ERR_RET(code);
  }
  return qSubPlanAssembleMsg(pTask->plan, body, cache->len, pTask->target, msg, len);
}

int32_t schPrepareLocalTaskPlan(SSchJob *pJob, SSchTask *pTask) {
  if (!pTask->target || pTask->localPlan) return TSDB_CODE_SUCCESS;
  char *msg = NULL;
  int32_t len = 0;
  SCH_ERR_RET(schEncodeTemplateTask(pJob, pTask, &msg, &len));
  int32_t code = qMsgToSubplan(msg, len, &pTask->localPlan);
  taosMemoryFree(msg);
  return code;
}

static int32_t schTaskPlanToString(SSchTask *pTask, char **msg, int32_t *len) {
  if (!pTask->target) return qSubPlanToString(pTask->plan, msg, len);
  SSubplan instance = *pTask->plan;
  instance.id.subplanId = pTask->target->subplanId;
  instance.execNode = pTask->target->execNode;
  instance.execNodeStat = pTask->target->execNodeStat;
  return qSubPlanToString(&instance, msg, len);
}

int32_t schLaunchRemoteTask(SSchJob *pJob, SSchTask *pTask) {
  SSubplan *plan = pTask->plan;
  int32_t   code = 0;
  qDebug("sch launch remote task, subplanId:%d level:%d msgType:%d ts:%" PRId64, plan != NULL ? plan->id.subplanId : -1,
        (pTask->level != NULL) ? pTask->level->level : -1, plan != NULL ? plan->msgType : -1, taosGetTimestampUs());

  if (NULL == pTask->msg) {  // TODO add more detailed reason for failure
    SCH_LOCK(SCH_WRITE, &pTask->planLock);
    code = pTask->target ? schEncodeTemplateTask(pJob, pTask, &pTask->msg, &pTask->msgLen)
                         : qSubPlanToMsg(plan, &pTask->msg, &pTask->msgLen);
    if (TSDB_CODE_SUCCESS == code && tsQueryPlannerTrace) {
      if (SUBPLAN_TYPE_MODIFY == plan->subplanType && !plan->pNode) {
        SDataInserterNode *insert = (SDataInserterNode *)plan->pDataSink;
        SCH_TASK_DLOG("MODIFY plan, tables:%d, payload size:%u", insert ? insert->numOfTables : 0,
                      insert ? insert->size : 0);
      } else {
        char   *msg = NULL;
        int32_t msgLen = 0;
        int32_t traceCode = schTaskPlanToString(pTask, &msg, &msgLen);
        if (TSDB_CODE_SUCCESS == traceCode) {
          SCH_TASK_DLOGL("physical plan len:%d, %s", msgLen, msg);
          taosMemoryFree(msg);
        } else {
          SCH_TASK_WLOG("plan trace failed, code:%s", tstrerror(traceCode));
        }
      }
    }
    SCH_UNLOCK(SCH_WRITE, &pTask->planLock);

    if (TSDB_CODE_SUCCESS != code) {
      SCH_TASK_ELOG("failed to create physical plan, code:%s, msg:%p, len:%d", tstrerror(code), pTask->msg,
                    pTask->msgLen);
      SCH_ERR_RET(code);
    }
  }

  SCH_ERR_RET(schSetTaskCandidateAddrs(pJob, pTask));

  if (SCH_IS_QUERY_JOB(pJob)) {
    SCH_ERR_RET(schEnsureHbConnection(pJob, pTask));
  }

  int32_t msgType = plan->msgType;
  if (pJob->cqMode == CQ_QUERY_MODE_DISPATCH &&
      (plan->msgType == TDMT_SCH_QUERY || plan->msgType == TDMT_SCH_MERGE_QUERY)) {
    SQueryNodeAddr *addr = NULL;
    SCH_ERR_RET(schGetTaskCurrentNodeAddr(pTask, pJob, &addr));
    SCqWorkerCapabilityRsp capability = {0};
    SCH_ERR_RET(schProbeCqCapability(pJob, pTask, addr, &capability));
    pTask->cqStartupId = capability.startupId;
    msgType = TDMT_SCH_CQ_QUERY;
  }

  SCH_RET(schBuildAndSendMsg(pJob, pTask, NULL, msgType, NULL));
}

int32_t schLaunchLocalTask(SSchJob *pJob, SSchTask *pTask) {
  // SCH_ERR_JRET(schSetTaskCandidateAddrs(pJob, pTask));
  if (NULL == schMgmt.queryMgmt) {
    void* p = NULL;
    SCH_ERR_RET(qWorkerInit(NODE_TYPE_CLIENT, CLIENT_HANDLE, &p, NULL));
    if (atomic_val_compare_exchange_ptr(&schMgmt.queryMgmt, NULL, p)) {
      qWorkerDestroy(&p);
    }
  }

  SArray *explainRes = NULL;
  int32_t code = 0;
  SQWMsg  qwMsg = {0};
  qwMsg.msgInfo.taskType = (pJob->attr.type == JOB_TYPE_HQUERY)? TASK_TYPE_HQUERY:TASK_TYPE_QUERY;
  qwMsg.msgInfo.explain = SCH_IS_EXPLAIN_JOB(pJob);
  qwMsg.msgInfo.needFetch = SCH_TASK_NEED_FETCH(pTask);
  SCH_ERR_RET(schPrepareLocalTaskPlan(pJob, pTask));
  qwMsg.msg = pTask->localPlan ? pTask->localPlan : pTask->plan;
  qwMsg.subQType = schExchangeChildPreprocType(pJob, pTask);
  qwMsg.msgType = pTask->plan->msgType;
  qwMsg.connInfo.handle = pJob->conn.pTrans;
  qwMsg.pWorkerCb = pJob->pWorkerCb;
  qwMsg.subEndPoints = NULL; // TODO
  if (pJob->cqMode == CQ_QUERY_MODE_DISPATCH) {
    SCqWorkerCapabilityRsp capability = {0};
    SCH_ERR_JRET(qWorkerGetCqCapability(schMgmt.queryMgmt, CQ_WORKER_NODE_CLIENT, CLIENT_HANDLE,
                                        CQ_CAPABILITY_QUERY_EXECUTION, &capability));
    pTask->cqStartupId = capability.startupId;
    qwMsg.msgType = TDMT_SCH_CQ_QUERY;
    qwMsg.cqMode = CQ_QUERY_MODE_DISPATCH;
    qwMsg.cqVersion = pJob->cqVersion;
    qwMsg.cqStartupId = capability.startupId;
    qwMsg.cqOriginalMsgType =
        pTask->plan->msgType == TDMT_SCH_MERGE_QUERY ? TDMT_SCH_MERGE_QUERY : TDMT_SCH_QUERY;
  }

  if (SCH_IS_EXPLAIN_JOB(pJob)) {
    explainRes = taosArrayInit(pJob->taskNum, sizeof(SExplainLocalRsp));
    if (NULL == explainRes) {
      SCH_ERR_RET(terrno);
    }
  }

  atomic_store_8(&pJob->execDispatched, 1);
  SCH_ERR_JRET(qWorkerProcessLocalQuery(schMgmt.queryMgmt, pJob->seriesId, pJob->queryId, pTask->clientId, pTask->taskId,
                                        pJob->refId, pTask->execId, &qwMsg, explainRes));

  if (SCH_IS_EXPLAIN_JOB(pJob)) {
    SCH_ERR_RET(schHandleExplainRes(explainRes));
    explainRes = NULL;
  }

  SCH_ERR_RET(schProcessOnTaskSuccess(pJob, pTask));

_return:

  taosArrayDestroy(explainRes);

  SCH_RET(code);
}

int32_t schLaunchTaskImpl(void *param) {
  SSchTaskCtx *pCtx = (SSchTaskCtx *)param;
  SSchJob     *pJob = NULL, *pParent = NULL;

  pParent = pCtx->pParent;
  if (NULL == pParent) {
    (void)schAcquireJob(pCtx->jobRid, &pParent);
  }
  if (NULL == pParent) {
    qDebug("job refId 0x%" PRIx64 " no longer exists", pCtx->jobRid);
    taosMemoryFree(param);
    SCH_RET(TSDB_CODE_SCH_JOB_IS_DROPPING);
  }

  if (pCtx->subJobId >= 0) {
    pJob = taosArrayGetP(pParent->subJobs, pCtx->subJobId);
    if (NULL == pJob) {
      qDebug("subJobId %d not found in subJobs, totalSubJobNum:%d", pCtx->subJobId, (int32_t)taosArrayGetSize(pParent->subJobs));
      (void)schReleaseJob(pParent->refId);

      taosMemoryFree(param);
      SCH_RET(TSDB_CODE_SCH_INTERNAL_ERROR);
    }
  } else {
    pJob = pParent;
  }

  SSchTask *pTask = pCtx->pTask;

  if (pCtx->lockTask) {
    SCH_LOCK_TASK(pTask);
  }

  int8_t  status = 0;
  int32_t code = 0;
  bool    contractLocked = false;

  if (NULL != pCtx->pParent &&
      (pCtx->seriesId != pTask->seriesId || pCtx->execId != pTask->execId ||
       pCtx->launchSequence != atomic_load_64(&pTask->launchSequence))) {
    goto _return;
  }

  if (atomic_load_64(&pTask->seriesId) < atomic_load_64(&pJob->seriesId)) {
    SCH_TASK_DLOG("task seriesId:0x%" PRIx64 " is smaller than job seriesId:0x%" PRIx64 ", skip launch",
                  pTask->seriesId, pJob->seriesId);
    goto _return;
  }

  if (SCH_IS_QUERY_JOB(pJob) && schLocalMergeFunctionIdForTask(pTask) > 0) {
    SCH_LOCK(SCH_WRITE, &pJob->localMergeContractLock);
    contractLocked = true;
  }

  pTask->execId++;
  pTask->retryTimes++;
  pTask->waitRetry = false;

  (void)atomic_add_fetch_32(&pTask->level->taskLaunchedNum, 1);

  SCH_TASK_TLOG("start to launch %s task, execId %d, retry %d",
                SCH_IS_LOCAL_EXEC_TASK(pJob, pTask) ? "LOCAL" : "REMOTE", pTask->execId, pTask->retryTimes);

  SCH_LOG_TASK_START_TS(pTask);

  if (schJobNeedToStop(pJob, &status)) {
    SCH_TASK_DLOG("no need to launch task cause of job status %s", jobTaskStatusStr(status));
    SCH_ERR_JRET(TSDB_CODE_SCH_IGNORE_ERROR);
  }

  if (SCH_GET_TASK_STATUS(pTask) != JOB_TASK_STATUS_EXEC) {
    SCH_ERR_JRET(schPushTaskToExecList(pJob, pTask));
    SCH_SET_TASK_STATUS(pTask, JOB_TASK_STATUS_EXEC);
  }
  if (contractLocked) {
    SCH_UNLOCK(SCH_WRITE, &pJob->localMergeContractLock);
    contractLocked = false;
  }

  if (SCH_IS_LOCAL_EXEC_TASK(pJob, pTask)) {
    SCH_ERR_JRET(schLaunchLocalTask(pJob, pTask));
  } else {
    SCH_ERR_JRET(schLaunchRemoteTask(pJob, pTask));
  }

#if 0
  if (SCH_IS_QUERY_JOB(pJob)) {
    SCH_ERR_JRET(schEnsureHbConnection(pJob, pTask));
  }
#endif

_return:

  if (contractLocked) {
    SCH_UNLOCK(SCH_WRITE, &pJob->localMergeContractLock);
    contractLocked = false;
  }
  if (SCH_PARENT_JOB(pJob)->concurrentSubJobs && schJobNeedToStop(pJob, NULL)) {
    schDropTaskOnExecNode(pJob, pTask);
  }

  if (pJob && (pCtx->lockTask || pJob->taskNum >= SCH_MIN_AYSNC_EXEC_NUM)) {
    if (code) {
      int32_t flowCode = schLaunchTasksInFlowCtrlList(pJob, pTask);
      if (TSDB_CODE_SUCCESS != flowCode) {
        SCH_TASK_ELOG("release failed task quota failed, code:%s", tstrerror(flowCode));
      }
      code = schProcessOnTaskFailure(pJob, pTask, code);
    }
    if (code) {
      code = schHandleJobFailure(pJob, code);
    }
  }

  if (pCtx->lockTask) {
    SCH_UNLOCK_TASK(pTask);
  }

  (void)schReleaseJob(pParent->refId);

  taosMemoryFree(param);

  SCH_RET(code);
}

static int32_t schQueueTaskLaunch(SSchJob *pJob, SSchTask *pTask, const SSchFlowTask* pExpected) {
  if (!mayCreateAsyncWork()) {
    SCH_ERR_RET(TSDB_CODE_APP_IS_STOPPING);
  }

  SSchTaskCtx *param = taosMemoryCalloc(1, sizeof(SSchTaskCtx));
  if (NULL == param) {
    SCH_ERR_RET(terrno);
  }

  param->jobRid = pJob->refId;
  param->subJobId = pJob->subJobId;
  param->pTask = pTask;
  int32_t code = schAcquireJob(pJob->refId, &param->pParent);
  if (TSDB_CODE_SUCCESS != code) {
    taosMemoryFree(param);
    return code;
  }
  param->seriesId = pExpected ? pExpected->seriesId : pTask->seriesId;
  param->execId = pExpected ? pExpected->execId : pTask->execId;
  param->launchSequence = pExpected ? pExpected->launchSequence : atomic_load_64(&pTask->launchSequence);

  if (NULL != pExpected || SCH_PARENT_JOB(pJob)->concurrentSubJobs ||
      (pJob->taskNum >= SCH_MIN_AYSNC_EXEC_NUM && !pJob->attr.inlineTaskLaunch)) {
    param->lockTask = true;
    if (pJob->attr.inlineTaskLaunch) {
      // A flow wakeup can run under another task's lock. The caller drains
      // these launches on this runtime after leaving the callback or job startup.
      SSchJob *pParent = param->pParent;
      SCH_LOCK(SCH_WRITE, &pParent->flowLock);
      param->nextInline = pParent->inlineFlowTasks;
      pParent->inlineFlowTasks = param;
      SCH_UNLOCK(SCH_WRITE, &pParent->flowLock);
      return TSDB_CODE_SUCCESS;
    }
    code = taosAsyncExec(schLaunchTaskImpl, param, NULL);
    if (TSDB_CODE_SUCCESS != code) {
      (void)schReleaseJob(pJob->refId);
      taosMemoryFree(param);
    }
    return code;
  } else {
    SCH_ERR_RET(schLaunchTaskImpl(param));
  }

  return TSDB_CODE_SUCCESS;
}

void schDrainInlineFlowTasks(SSchJob *pJob) {
  if (!pJob->attr.inlineTaskLaunch) return;

  SSchJob *pParent = SCH_PARENT_JOB(pJob);
  for (;;) {
    SCH_LOCK(SCH_WRITE, &pParent->flowLock);
    SSchTaskCtx *pCtx = pParent->inlineFlowTasks;
    if (pCtx) pParent->inlineFlowTasks = pCtx->nextInline;
    SCH_UNLOCK(SCH_WRITE, &pParent->flowLock);
    if (NULL == pCtx) break;
    (void)schLaunchTaskImpl(pCtx);  // Handles task and job errors before returning.
  }
}

int32_t schAsyncLaunchTaskImpl(SSchJob* pJob, SSchTask* pTask) {
  return schQueueTaskLaunch(pJob, pTask, NULL);
}

int32_t schAsyncLaunchFlowTask(SSchJob* pJob, const SSchFlowTask* pEntry) {
  return schQueueTaskLaunch(pJob, pEntry->pTask, pEntry);
}

// Note: no more error processing, handled in function internal
int32_t schLaunchTask(SSchJob *pJob, SSchTask *pTask) {
  bool    enough = false;
  int32_t code = 0;

  SCH_SET_TASK_HANDLE(pTask, NULL);

  if (SCH_TASK_NEED_FLOW_CTRL(pJob, pTask)) {
    SCH_ERR_JRET(schCheckIncTaskFlowQuota(pJob, pTask, &enough));

    if (enough) {
      SCH_ERR_JRET(schAsyncLaunchTaskImpl(pJob, pTask));
    }
  } else {
    SCH_ERR_JRET(schAsyncLaunchTaskImpl(pJob, pTask));
  }

  return TSDB_CODE_SUCCESS;

_return:
  SCH_RET(schProcessOnTaskFailure(pJob, pTask, code));
}

void schHandleTimerEvent(void *param, void *tmrId) {
  SSchTimerParam *pTimerParam = (SSchTimerParam *)param;
  SSchTask       *pTask = NULL;
  SSchJob        *pJob = NULL;
  int32_t         code = 0;

  qDebug("delayTimer:%" PRIuPTR " is launched", (uintptr_t)tmrId);

  int64_t  rId = pTimerParam->rId;
  uint64_t queryId = pTimerParam->queryId;
  uint64_t taskId = pTimerParam->taskId;
  int32_t subJobId = pTimerParam->subJobId;

  if (schProcessOnCbBegin(&pJob, &pTask, queryId, rId, subJobId, taskId)) {
    return;
  }

  if (0 == atomic_load_8(&pTask->delayLaunchPar.exit)) {
    code = schLaunchTask(pJob, pTask);
  } else {
    SCH_TASK_DLOG("task will not be launched since query job exiting, status: %d", pTask->status);
  }

  schProcessOnCbEnd(pJob, pTask, code);
}

// Called only after the task's ordinary exchange inputs are ready. Register on
// the first missing source under the same lock that publishes resultReady.
static int32_t schWaitForTaskSubqueries(SSchJob* job, SSchTask* task, bool* waiting) {
  int32_t code = TSDB_CODE_SUCCESS;
  SArray* deps = task->plan->subqueryDepsKnown ? task->plan->pSubqueryDeps : job->pDag->pSubqueryDeps;
  SCH_LOCK(SCH_WRITE, &job->subJobLock);
  if (!task->waitingSubquery) {
    for (; task->nextSubqueryDep < taosArrayGetSize(deps); ++task->nextSubqueryDep) {
      int32_t idx = *(int32_t*)taosArrayGet(deps, task->nextSubqueryDep);
      SSchJob* producer = taosArrayGetP(job->subJobs, idx);
      if (producer->resultReady) continue;
      if (!producer->waitingMainTasks) producer->waitingMainTasks = taosArrayInit(4, sizeof(SSchFlowTask));
      SSchFlowTask entry = {.pTask = task, .seriesId = task->seriesId, .execId = task->execId,
                            .launchSequence = atomic_load_64(&task->launchSequence)};
      if (!producer->waitingMainTasks || !taosArrayPush(producer->waitingMainTasks, &entry)) {
        code = terrno;
      } else {
        task->waitingSubquery = true;
      }
      break;
    }
  }
  *waiting = task->waitingSubquery;
  SCH_UNLOCK(SCH_WRITE, &job->subJobLock);
  return code;
}

int32_t schDelayLaunchTask(SSchJob *pJob, SSchTask *pTask) {
  if (pJob->earlyMainTasks) {
    bool waiting = false;
    SCH_ERR_RET(schWaitForTaskSubqueries(pJob, pTask, &waiting));
    if (waiting) return TSDB_CODE_SUCCESS;
  }

  SCH_LOCK(SCH_READ, &pJob->localMergeFenceLock);
  bool fenceActive = pJob->localMergeFenceActive &&
                     pJob->localMergeFenceFunctionId == schLocalMergeFunctionIdForTask(pTask);
  SCH_UNLOCK(SCH_READ, &pJob->localMergeFenceLock);
  if (fenceActive) {
    SCH_TASK_DLOG("task launch blocked by local-merge fence, taskId:%" PRIu64, pTask->taskId);
    return TSDB_CODE_ACTION_IN_PROGRESS;
  }
  SCH_ERR_RET(schPrepareTaskLocalMergeContracts(pJob, pTask));

  if (pTask->delayExecMs > 0) {
    pTask->delayLaunchPar.rId = pJob->refId;
    pTask->delayLaunchPar.queryId = pJob->queryId;
    pTask->delayLaunchPar.taskId = pTask->taskId;
    pTask->delayLaunchPar.subJobId = pJob->subJobId;

    SCH_ERR_RET(schPushTaskToExecList(pJob, pTask));
    SCH_SET_TASK_STATUS(pTask, JOB_TASK_STATUS_EXEC);

    if (NULL == pTask->delayTimer) {
      pTask->delayTimer = taosTmrStart(schHandleTimerEvent, pTask->delayExecMs, (void *)&pTask->delayLaunchPar, schMgmt.timer);
      if (NULL == pTask->delayTimer) {
        SCH_TASK_ELOG("start delay timer failed, handle:%p", schMgmt.timer);
        SCH_ERR_RET(TSDB_CODE_OUT_OF_MEMORY);
      }

      SCH_TASK_DLOG("task delayTimer:%" PRIuPTR " is started to launch task after:%.2fs", (uintptr_t)pTask->delayTimer,
                    pTask->delayExecMs/1000.0);
      return TSDB_CODE_SUCCESS;
    }

    if (taosTmrReset(schHandleTimerEvent, pTask->delayExecMs, (void *)&pTask->delayLaunchPar, schMgmt.timer,
                     &pTask->delayTimer)) {
      SCH_TASK_ELOG("taosTmrReset delayExec timer failed, handle:%p, tmr:%" PRIuPTR, schMgmt.timer,
                    (uintptr_t)pTask->delayTimer);
    } else {
      SCH_TASK_DLOG("task start in %.2fs later by handler:%p, tmr:%" PRIuPTR, pTask->delayExecMs / 1000.0,
                    schMgmt.timer, (uintptr_t)pTask->delayTimer);
    }

    return TSDB_CODE_SUCCESS;
  }

  SCH_RET(schLaunchTask(pJob, pTask));
}

int32_t schLaunchLevelTasks(SSchJob *pJob, SSchLevel *level) {
  SCH_ERR_RET(schChkJobNeedFlowCtrl(pJob, level));

  for (int32_t i = 0; i < level->taskNum; ++i) {
    SSchTask *pTask = taosArrayGet(level->subTasks, i);
    pTask->failedSeriesId = pJob->seriesId - 1;
    pTask->seriesId = pJob->seriesId;
    SCH_TASK_TLOG("task sId is set:%" PRIx64, pTask->seriesId);
  }

  for (int32_t i = 0; i < level->taskNum; ++i) {
    SSchTask *pTask = taosArrayGet(level->subTasks, i);
    SCH_ERR_RET(schDelayLaunchTask(pJob, pTask));
  }

  return TSDB_CODE_SUCCESS;
}

void schDropTaskInHashList(SSchJob *pJob, SHashObj *list) {
  if (!SCH_JOB_NEED_DROP(pJob)) {
    return;
  }

  void *pIter = taosHashIterate(list, NULL);
  while (pIter) {
    SSchTask *pTask = *(SSchTask **)pIter;

    if (pTask->delayTimer) {
      schStopTaskDelayTimer(pJob, pTask, true);
    }

    SCH_LOCK_TASK(pTask);
    schDropTaskOnExecNode(pJob, pTask);
    SCH_UNLOCK_TASK(pTask);

    pIter = taosHashIterate(list, pIter);
  }
}

int32_t schNotifyTaskInHashList(SSchJob *pJob, SHashObj *list, ETaskNotifyType type, SSchTask *pCurrTask) {
  int32_t code = TSDB_CODE_SUCCESS;

  if (NULL != pCurrTask) {
    SCH_ERR_RET(schNotifyTaskOnExecNode(pJob, pCurrTask, type));
  }
  
  void *pIter = taosHashIterate(list, NULL);
  while (pIter) {
    SSchTask *pTask = *(SSchTask **)pIter;
    if (pTask != pCurrTask) {
      SCH_LOCK_TASK(pTask);
      code = schNotifyTaskOnExecNode(pJob, pTask, type);
      SCH_UNLOCK_TASK(pTask);

      if (TSDB_CODE_SUCCESS != code) {
        break;
      }
    }

    pIter = taosHashIterate(list, pIter);
  }

  SCH_RET(code);
}

int32_t schExecRemoteFetch(SSchJob *pJob, SSchTask *pTask) {
  /* A multi-root job spreads its requests over the per-vgroup result tasks or output shards;
   * the wait records which stream its answer belongs to. Otherwise the one result task answers
   * all of them. */
  int32_t   sourceIdx = -1;
  bool      allBusy = false;
  SSchTask *pSource = schPickFetchSourceEx(pJob, &sourceIdx, &allBusy);
  if (allBusy) {
    /* Every open source already has a request in flight; the wait stays untagged and
     * schPumpQueuedFetches sends it once a response frees a source. */
    pJob->fetchPendingSourceIdx = -1;
    SCH_RET(TSDB_CODE_SUCCESS);
  }
  if (NULL != pSource) {
    pJob->fetchPendingSourceIdx = sourceIdx;
    pJob->fetchLegacySourceIdx = sourceIdx;
    int32_t sendCode =
        schBuildAndSendMsg(pJob, pSource, &pSource->succeedAddr, SCH_FETCH_MSG_TYPE(pJob, pSource), NULL);
    if (TSDB_CODE_SUCCESS != sendCode) {
      pJob->fetchPendingSourceIdx = -1;
      pJob->fetchLegacySourceIdx = -1;
      schFetchSourceReleaseInFlight(pJob, sourceIdx);
    }
    SCH_RET(sendCode);
  }
  SCH_RET(schBuildAndSendMsg(pJob, pTask, &pJob->resNode, SCH_FETCH_MSG_TYPE(pJob, pTask), NULL));
}

int32_t schExecLocalFetch(SSchJob *pJob, SSchTask *pTask) {
  void   *pRsp = NULL;
  int32_t code = 0;
  SArray *explainRes = NULL;
  int32_t sourceIdx = -1;
  bool    allBusy = false;
  bool    releaseSource = false;
  int32_t shardId = 0;
  uint64_t shardVersion = 0;
  SSchTask *pSource = schPickFetchSourceEx(pJob, &sourceIdx, &allBusy);
  if (NULL != pSource) {
    pTask = pSource;
    releaseSource = true;
    (void)schFetchSourceShard(pJob, sourceIdx, &shardId, &shardVersion);
  }
  pJob->fetchLegacySourceIdx = sourceIdx;
  (void)allBusy;

  if (SCH_IS_EXPLAIN_JOB(pJob)) {
    explainRes = taosArrayInit(pJob->taskNum, sizeof(SExplainLocalRsp));
    if (NULL == explainRes) {
      SCH_ERR_RET(terrno);
    }
  }

  if (pJob->cqMode == CQ_QUERY_MODE_DISPATCH) {
    SResFetchReq request = {
        .sId = pTask->seriesId,
        .queryId = pJob->queryId,
        .clientId = pTask->clientId,
        .taskId = pTask->taskId,
        .execId = pTask->execId,
        .reset = true,
        .outputShardId = shardId,
        .outputShardVersion = shardVersion,
        .cqMode = CQ_QUERY_MODE_DISPATCH,
        .cqVersion = pJob->cqVersion,
        .cqStartupId = pTask->cqStartupId,
        .cqFetchSeq = pTask->cqFetchSeq == 0 ? 1 : pTask->cqFetchSeq,
        .cqFetchRole = taosArrayGetSize(pTask->parents) > 0 ? CQ_FETCH_ROLE_EXCHANGE : CQ_FETCH_ROLE_ROOT,
    };
    SCH_ERR_JRET(qWorkerProcessLocalCqFetch(schMgmt.queryMgmt, pJob->seriesId, pJob->queryId, pTask->clientId,
                                           pTask->taskId, pJob->refId, pTask->execId, &request, &pRsp, explainRes));
  } else {
    SCH_ERR_JRET(qWorkerProcessLocalFetch(schMgmt.queryMgmt, pJob->seriesId, pJob->queryId, pTask->clientId,
                                         pTask->taskId, pJob->refId, pTask->execId, shardId, shardVersion, 0, &pRsp,
                                         explainRes));
  }

  if (SCH_IS_EXPLAIN_JOB(pJob)) {
    SCH_ERR_RET(schHandleExplainRes(explainRes));
    explainRes = NULL;
  }

  /* From here the response path owns releasing the source's in-flight slot. */
  releaseSource = false;
  SCH_ERR_RET(schProcessFetchRsp(pJob, pTask, pRsp, TSDB_CODE_SUCCESS, 0, 0));

_return:

  if (releaseSource) {
    pJob->fetchPendingSourceIdx = -1;
    schFetchSourceReleaseInFlight(pJob, sourceIdx);
  }
  taosArrayDestroy(explainRes);

  SCH_RET(code);
}

// Note: no more error processing, handled in function internal
int32_t schLaunchFetchTask(SSchJob *pJob) {
  int32_t code = 0;

  void *fetchRes = atomic_load_ptr(&pJob->fetchRes);
  if (fetchRes) {
    SCH_JOB_DLOG("res already fetched, res:%p", fetchRes);
    return TSDB_CODE_SUCCESS;
  }

  // Common funnel for every fetch launch, including the retry recovery path
  // that resumes fetching from schProcessOnJobPartialSuccess() without a new
  // fetch request. Stamp the fetch phase here so a resumed fetch is reported as
  // fetch and not as the re-executed query.
  schEnterFetchPhase(pJob);

  SCH_SET_TASK_STATUS(pJob->fetchTask, JOB_TASK_STATUS_FETCH);

  if (SCH_IS_LOCAL_EXEC_TASK(pJob, pJob->fetchTask)) {
    SCH_ERR_JRET(schExecLocalFetch(pJob, pJob->fetchTask));
  } else {
    SCH_ERR_JRET(schExecRemoteFetch(pJob, pJob->fetchTask));
  }

  return TSDB_CODE_SUCCESS;

_return:

  SCH_RET(schProcessOnTaskFailure(pJob, pJob->fetchTask, code));
}

int32_t schUpdateCurrentEpset(SSchTask *pTask, SSchJob *pJob) {
  char            buf[256] = {0};
  SQueryNodeAddr *pAddr = NULL;
  int32_t         code = schGetTaskCurrentNodeAddr(pTask, pJob, &pAddr);
  if (code != TSDB_CODE_SUCCESS) {
    SCH_ERR_RET(code);
  }

  // switch to the next ep in the epset
  SCH_SWITCH_EPSET(pAddr);

  int32_t ret = epsetToStr(&pAddr->epSet, buf, tListLen(buf));
  if (ret != 0) {  // print error and continue
    SCH_TASK_ELOG("failed to print vgId:%d epset, code:%s", pAddr->nodeId, tstrerror(ret));
  }

  // Wait for a while since the vnode leader/follower switch may cost from several seconds
  // to serveral minitues to complete.
  SCH_TASK_DLOG("vgId:%d switch to next ep:%s to start task delay:%.2fs, startTs:%" PRId64, pAddr->nodeId, buf,
                pTask->delayExecMs / 1000.0, pTask->redirectCtx.startTs);

  return TSDB_CODE_SUCCESS;
}

int32_t schFailedTaskNeedRetry(SSchTask *pTask, SSchJob *pJob, int32_t rspCode) {
  double el = (pTask->redirectCtx.startTs > 0) ? (taosGetTimestampMs() - pTask->redirectCtx.startTs) / 1000.0 : 0.0;

  // check if the failed task may cause the query job to quit retrying
  if (pTask->retryTimes >= pTask->maxRetryTimes) {
    pJob->noMoreRetry = true;
    SCH_TASK_DLOG("task no more retry since reach max retry times, retryTimes:%d/%d, elapsedTime:%.2fs",
                  pTask->retryTimes, pTask->maxRetryTimes, el);
    return rspCode;
  }

  if ((pTask->execId + 1) >= pTask->maxExecTimes) {
    pJob->noMoreRetry = true;
    SCH_TASK_DLOG("task no more retry since reach max exec times, execId:%d/%d, elapsedTime:%.2fs", pTask->execId,
                  pTask->maxExecTimes, el);
    return rspCode;
  }

  return TSDB_CODE_SUCCESS;
}
