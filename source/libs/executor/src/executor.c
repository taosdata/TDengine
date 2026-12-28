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

#include "executor.h"
#include "tdTestSeam.h"
#include <stdint.h>
#include "blockHandoff.h"
#include "cmdnodes.h"
#include "dataSinkInt.h"
#include "executil.h"
#include "executorInt.h"
#include "libs/new-stream/stream.h"
#include "operator.h"
#include "osAtomic.h"
#include "osMemPool.h"
#include "osMemory.h"
#include "osFile.h"
#include "libs/crypt/crypt.h"
#if defined(BUILD_TEST)
#include "ttestgate.h"
#include "osSleep.h"
#include "osSystem.h"
#include "osTime.h"
#include "tglobal.h"
#endif
#include "planner.h"
#include "query.h"
#include "querytask.h"
#include "storageapi.h"
#include "streamexecutorInt.h"
#include "streamTimeAlignBatch.h"
#include "taosdef.h"
#include "tarray.h"
#include "tcompare.h"
#include "tdatablock.h"
#include "tsimplehash.h"
#include "tglobal.h"
#include "tref.h"
#include "trpc.h"
#include "ttypes.h"
#include "tudf.h"
#include "wal.h"

static TdThreadOnce initPoolOnce = PTHREAD_ONCE_INIT;
int32_t             fetchObjRefPool = -1;
SGlobalExecInfo     gExecInfo = {0};

#if defined(BUILD_TEST)
static void traceQueryTimeoutTest(const SExecTaskInfo* task,
                                  const SSDataBlock* block,
                                  const char* event, int32_t readTimeout) {
  qDebug("QID:0x%" PRIx64 ", TID:0x%" PRIx64
         " query timeout test %s, blockId:%" PRId64
         ", rows:%" PRId64 ", readTimeout:%d",
         task->id.queryId, task->id.taskId, event, block->info.id.blockId,
         block->info.rows, readTimeout);
}

static void waitQueryTimeoutTestBarrier(SExecTaskInfo* task,
                                         const SSDataBlock* block) {
  if (task->execModel != OPTR_EXEC_MODEL_BATCH ||
      task->pStreamRuntimeInfo != NULL || task->pSubplan == NULL ||
      task->pSubplan->level != 0 || block == NULL || block->info.rows <= 0) {
    return;
  }

  int32_t savedErrno = terrno;
  char root[PATH_MAX], directory[PATH_MAX];
  char held[PATH_MAX], release[PATH_MAX];
  TdFilePtr file = NULL;
  if (taosGetEnv("TD_JOIN_TEST_TIMEOUT_GATE_DIR", root, sizeof(root)) <= 0) {
    goto _done;
  }
  int32_t len = snprintf(directory, sizeof(directory), "%s/%" PRIu64,
                          root, task->id.queryId);
  if (len < 0 || len >= (int32_t)sizeof(directory)) {
    goto _done;
  }
  if (!taosTestGatePath(held, sizeof(held), directory, "held")) {
    goto _done;
  }
  if (!taosTestGatePath(release, sizeof(release), directory, "release")) {
    goto _done;
  }
  if (!taosTestGateArmed(directory, task->id.queryId)) {
    goto _done;
  }

  file = taosOpenPrivateFile(held,
                             TD_FILE_CREATE | TD_FILE_EXCL | TD_FILE_WRITE);
  if (file == NULL) {
    goto _done;
  }
  int32_t code = taosCloseFile(&file);
  if (code != TSDB_CODE_SUCCESS) {
    goto _done;
  }

  // Keep the worker busy while the transport's real read timer expires.
  int32_t readTimeout = tsReadTimeout;
  traceQueryTimeoutTest(task, block, "held", readTimeout);
  int64_t deadline = taosGetMonoTimestampMs() +
                     (int64_t)readTimeout * 1000 + 30000;
  while (!taosCheckExistFile(release)) {
    if (taosGetMonoTimestampMs() >= deadline) {
      traceQueryTimeoutTest(task, block, "timed out", readTimeout);
      goto _done;
    }
    taosMsleep(10);
  }
  traceQueryTimeoutTest(task, block, "resumed", readTimeout);

_done:
  if (file != NULL) {
    (void)taosCloseFile(&file);
  }
  terrno = savedErrno;
}

static void traceJoinFailureTest(const SExecTaskInfo* task,
                                 const SSDataBlock* block,
                                 const char* event, int32_t code) {
  qDebug("QID:0x%" PRIx64 ", TID:0x%" PRIx64
         " join failure test %s, blockId:%" PRId64
         ", rows:%" PRId64 ", code:%d",
         task->id.queryId, task->id.taskId, event, block->info.id.blockId,
         block->info.rows, code);
}

static int32_t waitJoinFailureTestBarrier(SExecTaskInfo* task,
                                          const SSDataBlock* block) {
  if (task->execModel != OPTR_EXEC_MODEL_BATCH ||
      task->pStreamRuntimeInfo != NULL || task->pSubplan == NULL ||
      task->pSubplan->level != 1 || block == NULL || block->info.rows <= 0) {
    return TSDB_CODE_SUCCESS;
  }

  int32_t savedErrno = terrno;
  int32_t result = TSDB_CODE_SUCCESS;
  char root[PATH_MAX], directory[PATH_MAX];
  char held[PATH_MAX], release[PATH_MAX];
  TdFilePtr file = NULL;
  if (taosGetEnv("TD_JOIN_TEST_FAILURE_GATE_DIR", root, sizeof(root)) <= 0) {
    goto _done;
  }
  int32_t len = snprintf(directory, sizeof(directory), "%s/%" PRIu64, root,
                         task->id.queryId);
  if (len < 0 || len >= (int32_t)sizeof(directory)) {
    goto _done;
  }
  len = snprintf(held, sizeof(held), "%s/held.%" PRIu64, directory,
                 task->id.taskId);
  if (len < 0 || len >= (int32_t)sizeof(held)) {
    goto _done;
  }
  len = snprintf(release, sizeof(release), "%s/release.%" PRIu64, directory,
                 task->id.taskId);
  if (len < 0 || len >= (int32_t)sizeof(release)) {
    goto _done;
  }
  if (!taosTestGateArmed(directory, task->id.queryId)) {
    goto _done;
  }
  int64_t read;

  file = taosOpenPrivateFile(held,
                            TD_FILE_CREATE | TD_FILE_EXCL | TD_FILE_WRITE);
  if (file == NULL) {
    goto _done;
  }
  int32_t code = taosCloseFile(&file);
  if (code != TSDB_CODE_SUCCESS) {
    goto _done;
  }

  // QUICK query responses let the parent launch before either producer exits.
  traceJoinFailureTest(task, block, "held", TSDB_CODE_SUCCESS);
  int64_t deadline = taosGetMonoTimestampMs() + 30000;
  while (true) {
    file = taosOpenPrivateFile(release, TD_FILE_READ);
    if (file != NULL) {
      char command[6];
      read = taosReadFile(file, command, sizeof(command));
      code = taosCloseFile(&file);
      if (code == TSDB_CODE_SUCCESS && read == 5) {
        if (memcmp(command, "fail\n", 5) == 0) {
          result = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
          traceJoinFailureTest(task, block, "injected", result);
          break;
        }
        if (memcmp(command, "pass\n", 5) == 0) {
          traceJoinFailureTest(task, block, "resumed", TSDB_CODE_SUCCESS);
          break;
        }
      }
    }
    if (taosGetMonoTimestampMs() >= deadline) {
      result = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
      traceJoinFailureTest(task, block, "timed out", result);
      break;
    }
    taosMsleep(10);
  }

_done:
  if (file != NULL) {
    (void)taosCloseFile(&file);
  }
  terrno = savedErrno;
  return result;
}
#endif

void setTaskScalarExtraInfo(qTaskInfo_t tinfo) {
  TD_SEAM_VOID(setTaskScalarExtraInfo, void (*)(qTaskInfo_t), (tinfo));
  SExecTaskInfo* pTaskInfo = (SExecTaskInfo*)tinfo;
  gTaskScalarExtra.pSubJobCtx = pTaskInfo->pSubJobCtx;
  gTaskScalarExtra.isStream =
      (pTaskInfo->pSubJobCtx != NULL) && ((STaskSubJobCtx*)pTaskInfo->pSubJobCtx)->isStream;
  gTaskScalarExtra.fp = qFetchRemoteNode;
  if (pTaskInfo->pSubJobCtx) {
    gTaskScalarExtra.streamGen = pTaskInfo->pSubJobCtx->streamGen;
  }
}

void qSetStreamGen(qTaskInfo_t tinfo, uint64_t gen) {
  TD_SEAM_VOID(qSetStreamGen, void (*)(qTaskInfo_t, uint64_t), (tinfo, gen));
  SExecTaskInfo* pTaskInfo = (SExecTaskInfo*)tinfo;
  if (pTaskInfo && pTaskInfo->pSubJobCtx) {
    pTaskInfo->pSubJobCtx->streamGen = gen;
  }
}

void gExecInfoInit(void* pDnode, getDnodeId_f getDnodeId, getMnodeEpset_f getMnode) {
  gExecInfo.dnode = pDnode;
  gExecInfo.getMnode = getMnode;
  gExecInfo.getDnodeId = getDnodeId;
  return;
}

int32_t getCurrentMnodeEpset(SEpSet* pEpSet) {
  if (gExecInfo.dnode == NULL || gExecInfo.getMnode == NULL) {
    qError("gExecInfo is not initialized");
    return TSDB_CODE_APP_ERROR;
  }
  gExecInfo.getMnode(gExecInfo.dnode, pEpSet);
  return TSDB_CODE_SUCCESS;
}

/*
 * Replace *pEpSet with this dnode's current MNode endpoints when the executor runs inside a dnode
 * and the endpoints are known; leave the caller's value untouched otherwise.
 *
 * A client's physical plan carries a snapshot of the MNode endpoints the client used. In a
 * single-node deployment reached through a public/NAT entry that snapshot is the client's entry
 * address, which the server cannot reach from itself: an internal RPC sent there recurses through
 * the NAT/security group and times out. Server-side MNode RPCs must use the node's current MNode
 * endpoints and keep the plan value only as a fallback (client-side planning, unit tests).
 */
void execPreferCurrentMnodeEpset(SEpSet* pEpSet) {
  if (NULL == pEpSet || NULL == gExecInfo.dnode || NULL == gExecInfo.getMnode) {
    return;
  }

  SEpSet mnodeEpSet = {0};
  if (getCurrentMnodeEpset(&mnodeEpSet) != TSDB_CODE_SUCCESS || mnodeEpSet.numOfEps <= 0) {
    return;
  }

  *pEpSet = mnodeEpSet;
}

void doDestroyFetchObj(void* param) {
  if (param == NULL) {
    return;
  }

  if (*(bool*)param) {
    doDestroyExchangeOperatorInfo(param);
  } else {
    destroySubJobCtx((STaskSubJobCtx *)param);
  }
}

static void cleanupRefPool() {
  int32_t ref = atomic_val_compare_exchange_32(&fetchObjRefPool, fetchObjRefPool, 0);
  taosCloseRef(ref);
}

static void initRefPool() {
  fetchObjRefPool = taosOpenRef(1024, doDestroyFetchObj);
  (void)atexit(cleanupRefPool);
}

static int32_t doSetSMABlock(SOperatorInfo* pOperator, void* input, size_t numOfBlocks, int32_t type, char* id) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  if (pOperator->operatorType != QUERY_NODE_PHYSICAL_PLAN_STREAM_SCAN) {
    if (pOperator->numOfDownstream == 0) {
      qError("failed to find stream scan operator to set the input data block, %s" PRIx64, id);
      return TSDB_CODE_APP_ERROR;
    }

    if (pOperator->numOfDownstream > 1) {  // not handle this in join query
      qError("join not supported for stream block scan, %s" PRIx64, id);
      return TSDB_CODE_APP_ERROR;
    }
    pOperator->status = OP_NOT_OPENED;
    return doSetSMABlock(pOperator->pDownstream[0], input, numOfBlocks, type, id);
  } else {
    pOperator->status = OP_NOT_OPENED;
    return TSDB_CODE_SUCCESS;
  }

_end:
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

static int32_t doSetStreamOpOpen(SOperatorInfo* pOperator, char* id) {
  if (pOperator->operatorType != QUERY_NODE_PHYSICAL_PLAN_STREAM_SCAN) {
    if (pOperator->numOfDownstream == 0) {
      qError("failed to find stream scan operator to set the input data block, %s" PRIx64, id);
      return TSDB_CODE_APP_ERROR;
    }

    if (pOperator->numOfDownstream > 1) {  // not handle this in join query
      qError("join not supported for stream block scan, %s" PRIx64, id);
      return TSDB_CODE_APP_ERROR;
    }

    pOperator->status = OP_NOT_OPENED;
    return doSetStreamOpOpen(pOperator->pDownstream[0], id);
  }
  return 0;
}

int32_t doSetTaskId(SOperatorInfo* pOperator, SStorageAPI* pAPI) {
  SExecTaskInfo* pTaskInfo = pOperator->pTaskInfo;
  if (pOperator->operatorType == QUERY_NODE_PHYSICAL_PLAN_STREAM_SCAN) {
    STmqQueryScanInfo* pTmqScanInfo = pOperator->info;
    if (pTmqScanInfo->pTableScanOp != NULL) {
      STableScanInfo* pScanInfo = pTmqScanInfo->pTableScanOp->info;
      if (pScanInfo->base.dataReader != NULL) {
        int32_t code = pAPI->tsdReader.tsdSetReaderTaskId(pScanInfo->base.dataReader, pTaskInfo->id.str);
        if (code) {
          qError("failed to set reader id for executor, code:%s", tstrerror(code));
          return code;
        }
      }
    }
  } else {
    if (pOperator->pDownstream) return doSetTaskId(pOperator->pDownstream[0], pAPI);
  }

  return 0;
}

int32_t qSetTaskId(qTaskInfo_t tinfo, uint64_t taskId, uint64_t queryId) {
  TD_SEAM_RET(qSetTaskId, int32_t (*)(qTaskInfo_t, uint64_t, uint64_t), (tinfo, taskId, queryId));
  SExecTaskInfo* pTaskInfo = tinfo;
  pTaskInfo->id.queryId = queryId;
  buildTaskId(taskId, queryId, pTaskInfo->id.str, 64);

  // set the idstr for tsdbReader
  return doSetTaskId(pTaskInfo->pRoot, &pTaskInfo->storageAPI);
}

bool qTaskIsDone(qTaskInfo_t tinfo) {
  SExecTaskInfo* pTaskInfo = tinfo;
  return pTaskInfo->status == OP_EXEC_DONE;
}

int32_t qSetSMAInput(qTaskInfo_t tinfo, const void* pBlocks, size_t numOfBlocks, int32_t type) {
  if (tinfo == NULL) {
    return TSDB_CODE_APP_ERROR;
  }

  if (pBlocks == NULL || numOfBlocks == 0) {
    return TSDB_CODE_SUCCESS;
  }

  SExecTaskInfo* pTaskInfo = (SExecTaskInfo*)tinfo;

  int32_t code = doSetSMABlock(pTaskInfo->pRoot, (void*)pBlocks, numOfBlocks, type, GET_TASKID(pTaskInfo));
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed to set the sma block data", GET_TASKID(pTaskInfo));
  } else {
    qDebug("%s set the sma block successfully", GET_TASKID(pTaskInfo));
  }

  return code;
}

qTaskInfo_t qCreateQueueExecTaskInfo(void* msg, SReadHandle* pReaderHandle, int32_t vgId, uint64_t id) {
  if (msg == NULL) {  // create raw scan
    SExecTaskInfo* pTaskInfo = NULL;

    int32_t code = doCreateTask(0, id, vgId, OPTR_EXEC_MODEL_QUEUE, &pReaderHandle->api, &pTaskInfo);
    if (NULL == pTaskInfo || code != 0) {
      return NULL;
    }

    code = createTmqRawScanOperatorInfo(pReaderHandle, pTaskInfo, &pTaskInfo->pRoot);
    if (NULL == pTaskInfo->pRoot || code != 0) {
      taosMemoryFree(pTaskInfo);
      return NULL;
    }

    pTaskInfo->storageAPI = pReaderHandle->api;
    qDebug("create raw scan task info completed, vgId:%d, %s", vgId, GET_TASKID(pTaskInfo));
    return pTaskInfo;
  }

  SSubplan* pPlan = NULL;
  int32_t   code = qStringToSubplan(msg, &pPlan);
  if (code != TSDB_CODE_SUCCESS) {
    qError("failed to parse subplan from msg, msg:%s code:%s", (char*) msg, tstrerror(code));
    terrno = code;
    return NULL;
  }

  qTaskInfo_t pTaskInfo = NULL;
  code = qCreateExecTask(pReaderHandle, vgId, 0, pPlan, &pTaskInfo, NULL, 0,
                         NULL, OPTR_EXEC_MODEL_QUEUE, NULL, false);
  if (code != TSDB_CODE_SUCCESS) {
    qDestroyTask(pTaskInfo);
    terrno = code;
    return NULL;
  }

  return pTaskInfo;
}

static int32_t checkInsertParam(SStreamInserterParam* streamInserterParam) {
  if (streamInserterParam == NULL) {
    return TSDB_CODE_SUCCESS;
  }

  if (streamInserterParam->tbType == TSDB_SUPER_TABLE && streamInserterParam->suid <= 0) {
    stError("insertParam: invalid suid:%" PRIx64 " for child table", streamInserterParam->suid);
    return TSDB_CODE_INVALID_PARA;
  }

  if (streamInserterParam->dbFName == NULL || strlen(streamInserterParam->dbFName) == 0) {
    stError("insertParam: invalid db/table name");
    return TSDB_CODE_INVALID_PARA;
  }

  if (streamInserterParam->suid <= 0 &&
      (streamInserterParam->tbname == NULL || strlen(streamInserterParam->tbname) == 0)) {
    stError("insertParam: invalid table name: %s, suid:%" PRIx64 "", streamInserterParam->tbname ? streamInserterParam->tbname : "(null)", streamInserterParam->suid);
    return TSDB_CODE_INVALID_PARA;
  }

  return TSDB_CODE_SUCCESS;
}

static int32_t qCreateStreamExecTask(SReadHandle* readHandle, int32_t vgId, uint64_t taskId, SSubplan* pSubplan,
                                     qTaskInfo_t* pTaskInfo, DataSinkHandle* handle, int8_t compressResult, char* sql,
                                     EOPTR_EXEC_MODEL model, SStreamInserterParam* streamInserterParam) {
  if (pSubplan == NULL || pTaskInfo == NULL) {
    qError("invalid parameter, pSubplan:%p, pTaskInfo:%p", pSubplan, pTaskInfo);
    nodesDestroyNode((SNode *)pSubplan);
    return TSDB_CODE_INVALID_PARA;
  }
  int32_t lino = 0;
  int32_t code = checkInsertParam(streamInserterParam);
  if (code != TSDB_CODE_SUCCESS) {
    qError("invalid stream inserter param, code:%s", tstrerror(code));
    nodesDestroyNode((SNode *)pSubplan);
    return code;
  }
  SInserterParam* pInserterParam = NULL;
  /* The sink manager stays owned by this function until the stream inserter adopts it. */
  void*           pSinkManager = NULL;
  bool            sinkManagerHandedOver = false;
  SExecTaskInfo** pTask = (SExecTaskInfo**)pTaskInfo;
  (void)taosThreadOnce(&initPoolOnce, initRefPool);
  qDebug("start to create task, TID:0x%" PRIx64 " QID:0x%" PRIx64 ", vgId:%d", taskId, pSubplan->id.queryId, vgId);

  int32_t subTaskNum = (int32_t)LIST_LENGTH(pSubplan->pSubQ);
  SArray* subEndPoints = taosArrayInit(subTaskNum, POINTER_BYTES);
  SDownstreamSourceNode* pSource = NULL;
  SNode* pVal = NULL;
  FOREACH(pVal, pSubplan->pSubQ) {

    TSDB_CHECK_CODE(nodesCloneNode(pVal, (SNode**)&pSource), lino, _error);

    if (NULL == taosArrayPush(subEndPoints, &pSource)) {
      nodesDestroyNode((SNode *)pSource);
      code = terrno;
      goto _error;
    }
  }

  code = createExecTaskInfo(pSubplan, pTask, readHandle, taskId, vgId, sql, model, &subEndPoints, false, NULL);
  if (code != TSDB_CODE_SUCCESS || NULL == *pTask) {
    qError("failed to createExecTaskInfo, code:%s", tstrerror(code));
    goto _error;
  }

  if (streamInserterParam) {
    SDataSinkMgtCfg cfg = {.maxDataBlockNum = 500,
                           .maxDataBlockNumPerQuery = 50,
                           .maxDataBlockNumPerLocalBlockQuery = DS_LOCAL_BLOCK_EXCHANGE_MAX_BLOCKS_PER_QUERY,
                           .maxDataRowsPerQuery = DS_LOCAL_BLOCK_EXCHANGE_MAX_ROWS_PER_QUERY,
                           .maxDataBytesPerQuery = 256 * 1024 * 1024,
                           .compress = compressResult};
    void*           pSinkManager = NULL;
    code = dsDataSinkMgtInit(&cfg, &(*pTask)->storageAPI, &pSinkManager);
    if (code != TSDB_CODE_SUCCESS) {
      qError("failed to dsDataSinkMgtInit, code:%s, %s", tstrerror(code), (*pTask)->id.str);
      goto _error;
    }

    pInserterParam = taosMemoryCalloc(1, sizeof(SInserterParam));
    if (NULL == pInserterParam) {
      qError("failed to taosMemoryCalloc, code:%s, %s", tstrerror(terrno), (*pTask)->id.str);
      code = terrno;
      goto _error;
    }
    code = cloneStreamInserterParam(&pInserterParam->streamInserterParam, streamInserterParam);
    TSDB_CHECK_CODE(code, lino, _error);
    
    pInserterParam->readHandle = taosMemCalloc(1, sizeof(SReadHandle));
    if (NULL == pInserterParam->readHandle) {
      qError("failed to taosMemCalloc read handle, code:%s, %s", tstrerror(terrno), (*pTask)->id.str);
      code = terrno;
      goto _error;
    }
    pInserterParam->readHandle->pMsgCb = readHandle->pMsgCb;

    /* The create releases the sink manager when it fails as well, so the cleanup below must not
     * release it any more. */
    sinkManagerHandedOver = true;
    code = createStreamDataInserter(pSinkManager, handle, pInserterParam);
    if (code) {
      qError("failed to createStreamDataInserter, code:%s, %s", tstrerror(code), (*pTask)->id.str);
      /* A failed create releases the param it adopted - destroyDataSinker() frees
       * pInserter->pParam - so the cleanup below must not free it a second time.  Only a failure
       * before the inserter itself exists keeps the param, where dropping the reference leaks it. */
      pInserterParam = NULL;
    }
  }
  qDebug("subplan task create completed, TID:0x%" PRIx64 " QID:0x%" PRIx64 " code:%s", taskId, pSubplan->id.queryId,
         tstrerror(code));

_error:
  if (subEndPoints) {
    taosArrayDestroyP(subEndPoints, (FDelete)nodesDestroyNode);
  }

  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d, error:%s", __FUNCTION__, lino, tstrerror(code));
    if (pInserterParam != NULL) {
      /* The cloned param is a separate allocation owned by pInserterParam, so it has to be released
       * here as well; destroyStreamInserterParam() accepts a NULL param. */
      destroyStreamInserterParam(pInserterParam->streamInserterParam);
      taosMemoryFree(pInserterParam->readHandle);
      taosMemoryFree(pInserterParam);
    }
    if (!sinkManagerHandedOver && pSinkManager != NULL) {
      taosMemoryFree(pSinkManager);
    }
  }
  return code;
}

bool qNeedReset(qTaskInfo_t pInfo) {
  TD_SEAM_RET(qNeedReset, bool (*)(qTaskInfo_t), (pInfo));
  if (pInfo == NULL) {
    return false;
  }
  SExecTaskInfo*  pTaskInfo = (SExecTaskInfo*)pInfo;
  SOperatorInfo*  pOperator = pTaskInfo->pRoot;
  if (pOperator == NULL || pOperator->pPhyNode == NULL) {
    return false;
  }
  int32_t node = nodeType(pOperator->pPhyNode);
  return (QUERY_NODE_PHYSICAL_PLAN_TABLE_SCAN == node || 
          QUERY_NODE_PHYSICAL_PLAN_TABLE_MERGE_SCAN == node ||
          QUERY_NODE_PHYSICAL_PLAN_SYSTABLE_SCAN == node ||
          QUERY_NODE_PHYSICAL_PLAN_TAG_SCAN == node);
}

bool qReleaseStreamReaderParams(qTaskInfo_t task) {
  if (task == NULL) return false;
  SExecTaskInfo* pTask = task;
  int64_t owner = taosGetSelfPthreadId();
  taosWLockLatch(&pTask->lock);
  int64_t previousOwner = atomic_val_compare_exchange_64(&pTask->owner, 0, owner);
  taosWUnLockLatch(&pTask->lock);
  if (previousOwner != 0) return false;

  SOperatorInfo* pRoot = pTask->pRoot;
  SStreamRuntimeInfo* pRuntime = pTask->pStreamRuntimeInfo;
  bool released = false;
  if (pTask->code == TSDB_CODE_SUCCESS && pRoot != NULL &&
      pRoot->status == OP_EXEC_DONE && !pRoot->dynamicTask &&
      pRoot->numOfRealDownstream == 0 && qNeedReset(task) &&
      !((const SPhysiNode*)pRoot->pPhyNode)->dynamicOp &&
      !((const SScanPhysiNode*)pRoot->pPhyNode)->virtualStableScan &&
      pTask->pOpParam == NULL && pRuntime != NULL &&
      !pRuntime->funcInfo.isMultiGroupCalc && !pRuntime->fetchInfo.active &&
      pRuntime->pPreparedFetchContext == NULL &&
      pRuntime->pContextFrames == NULL &&
      pRuntime->funcInfo.pStreamPesudoFuncVals != NULL) {
    taosArrayDestroyEx(pRuntime->funcInfo.pStreamPesudoFuncVals,
                       tDestroySSTriggerCalcParam);
    pRuntime->funcInfo.pStreamPesudoFuncVals = NULL;
    qClearStreamFetchRuntime(pRuntime);
    released = true;
  }
  atomic_store_64(&pTask->owner, 0);
  return released;
}

static void setReadHandle(SReadHandle* pHandle, STableScanBase* pScanBaseInfo) {
  if (pHandle == NULL || pScanBaseInfo == NULL) {
    return;
  }

  pScanBaseInfo->readHandle.uid = pHandle->uid;
  pScanBaseInfo->readHandle.keepVtableAlignSeeds = pHandle->keepVtableAlignSeeds;
  pScanBaseInfo->readHandle.winRangeValid = pHandle->winRangeValid;
  pScanBaseInfo->readHandle.winRange = pHandle->winRange;
  pScanBaseInfo->readHandle.extWinRangeValid = pHandle->extWinRangeValid;
  pScanBaseInfo->readHandle.extWinRange = pHandle->extWinRange;
  pScanBaseInfo->readHandle.cacheSttStatis = pHandle->cacheSttStatis;
}

static int32_t validateReaderReuseReset(SOperatorInfo* pOperator) {
  if (pOperator == NULL || pOperator->pPhyNode == NULL || pOperator->info == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }

  const ENodeType type = nodeType(pOperator->pPhyNode);
  if (type == QUERY_NODE_PHYSICAL_PLAN_TABLE_SCAN) {
    STableScanInfo*      pInfo = pOperator->info;
    STableScanPhysiNode* pNode = (STableScanPhysiNode*)pOperator->pPhyNode;
    return pInfo->base.cond.type == TIMEWINDOW_RANGE_CONTAINED && !pNode->scan.node.dynamicOp &&
                   !pNode->scan.virtualStableScan
               ? TSDB_CODE_SUCCESS
               : TSDB_CODE_INVALID_PARA;
  }
  if (type == QUERY_NODE_PHYSICAL_PLAN_TABLE_MERGE_SCAN) {
    STableMergeScanInfo* pInfo = pOperator->info;
    STableScanPhysiNode* pNode = (STableScanPhysiNode*)pOperator->pPhyNode;
    return pInfo->base.cond.type == TIMEWINDOW_RANGE_CONTAINED && !pNode->scan.node.dynamicOp &&
                   !pNode->scan.virtualStableScan && !pNode->paraTablesSort && pInfo->pSubTablesMergeInfo == NULL
               ? TSDB_CODE_SUCCESS
               : TSDB_CODE_INVALID_PARA;
  }
  return TSDB_CODE_INVALID_PARA;
}

int32_t qResetTableScan(qTaskInfo_t pInfo, SReadHandle* handle, EQueryTableScanResetMode mode) {
  TD_SEAM_RET(qResetTableScan, int32_t (*)(qTaskInfo_t, SReadHandle*, EQueryTableScanResetMode), (pInfo, handle, mode));
  if (pInfo == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  if (mode != QUERY_TABLE_SCAN_RESET_FRESH && mode != QUERY_TABLE_SCAN_RESET_REUSE_READER) {
    return TSDB_CODE_INVALID_PARA;
  }
  SExecTaskInfo*  pTaskInfo = (SExecTaskInfo*)pInfo;
  SOperatorInfo*  pOperator = pTaskInfo->pRoot;

  if (mode == QUERY_TABLE_SCAN_RESET_REUSE_READER) {
    int32_t code = validateReaderReuseReset(pOperator);
    if (code != TSDB_CODE_SUCCESS) {
      return code;
    }
  }

  resetStreamScanScalarCache(pTaskInfo->pSubJobCtx, handle);

  void*           info = pOperator->info;
  STableScanBase* pScanBaseInfo = NULL;

  if (QUERY_NODE_PHYSICAL_PLAN_TABLE_SCAN == nodeType(pOperator->pPhyNode)) {
    pScanBaseInfo = &((STableScanInfo*)info)->base;
    setReadHandle(handle, pScanBaseInfo);
  } else if (QUERY_NODE_PHYSICAL_PLAN_TABLE_MERGE_SCAN == nodeType(pOperator->pPhyNode)) {
    pScanBaseInfo = &((STableMergeScanInfo*)info)->base;
    setReadHandle(handle, pScanBaseInfo);
  } else if (QUERY_NODE_PHYSICAL_PLAN_SYSTABLE_SCAN == nodeType(pOperator->pPhyNode)) {
    setSysTableScanStreamUid(pOperator, handle->uid);
  }

  qDebug("reset table scan, name:%s, id:%s, time range: [%" PRId64 ", %" PRId64 "]", pOperator->name, GET_TASKID(pTaskInfo), handle->winRange.skey,
  handle->winRange.ekey);
  pTaskInfo->reuseReaderOnReset = mode == QUERY_TABLE_SCAN_RESET_REUSE_READER;
  int32_t code = pOperator->fpSet.resetStateFn(pOperator);
  pTaskInfo->reuseReaderOnReset = false;
  return code;
}

int32_t qResetStreamDimensionScan(qTaskInfo_t task, SReadHandle* handle, EQueryTableScanResetMode mode) {
  if (task == NULL) return TSDB_CODE_INVALID_PARA;
  SExecTaskInfo* pTask = task;
  int64_t        owner = taosGetSelfPthreadId();
  // qExecTask reserves its owner under this latch; qExecTaskOpt uses the same CAS.
  taosWLockLatch(&pTask->lock);
  int64_t previousOwner = atomic_val_compare_exchange_64(&pTask->owner, 0, owner);
  taosWUnLockLatch(&pTask->lock);
  if (previousOwner != 0) return TSDB_CODE_QRY_IN_EXEC;
  int32_t previous = atomic_load_32(&pTask->code);
  pTask->dimensionScanReset = true;
  int32_t code = qResetTableScan(task, handle, mode);
  pTask->dimensionScanReset = false;
  if (code == TSDB_CODE_SUCCESS) {
    if (previous == TSDB_CODE_PAR_TABLE_NOT_EXIST || previous == TSDB_CODE_TDB_TABLE_NOT_EXIST) {
      (void)atomic_val_compare_exchange_32(&pTask->code, previous, TSDB_CODE_SUCCESS);
    }
    code = atomic_load_32(&pTask->code);
  } else if (code == TSDB_CODE_PAR_TABLE_NOT_EXIST || code == TSDB_CODE_TDB_TABLE_NOT_EXIST) {
    // Missing groups may become EOG only if no other task error was published.
    int32_t taskCode = atomic_load_32(&pTask->code);
    if (taskCode != TSDB_CODE_SUCCESS && taskCode != TSDB_CODE_PAR_TABLE_NOT_EXIST &&
        taskCode != TSDB_CODE_TDB_TABLE_NOT_EXIST) {
      code = taskCode;
    }
  }
  atomic_store_64(&pTask->owner, 0);
  return code;
}

int32_t qClearStreamDimensionPreparation(qTaskInfo_t task) {
  if (task == NULL) return TSDB_CODE_SUCCESS;
  SExecTaskInfo* pTask = task;
  int64_t        owner = taosGetSelfPthreadId();
  taosWLockLatch(&pTask->lock);
  int64_t previousOwner = atomic_val_compare_exchange_64(&pTask->owner, 0, owner);
  taosWUnLockLatch(&pTask->lock);
  if (previousOwner != 0) return TSDB_CODE_QRY_IN_EXEC;
  qFinishReaderGroupRead(task);
  SOperatorInfo* pRoot = pTask->pRoot;
  if (pRoot != NULL && pRoot->pPhyNode != NULL && pRoot->info != NULL &&
      nodeType(pRoot->pPhyNode) == QUERY_NODE_PHYSICAL_PLAN_TABLE_SCAN) {
    STableScanInfo* pInfo = pRoot->info;
    streamTagLookupDestroy(pInfo->pTagLookupPlan);
    pInfo->pTagLookupPlan = NULL;
    if (pInfo->tagLookupPreparationAttempted) {
      // Release this batch's retained peak capacity while preserving the Reader.
      tableListDestroy(pInfo->base.pTableListInfo);
      pInfo->base.pTableListInfo = NULL;
      cleanupQueryTableDataCond(&pInfo->base.cond);
    }
    pInfo->tagLookupPreparationAttempted = false;
  }
  atomic_store_64(&pTask->owner, 0);
  return TSDB_CODE_SUCCESS;
}

int32_t qCreateStreamExecTaskInfo(qTaskInfo_t* pTaskInfo, void* msg, SReadHandle* readers,
                                  SStreamInserterParam* pInserterParams, int32_t vgId, int32_t taskId) {
  TD_SEAM_RET(qCreateStreamExecTaskInfo, int32_t (*)(qTaskInfo_t*, void*, SReadHandle*, SStreamInserterParam*, int32_t, int32_t), (pTaskInfo, msg, readers, pInserterParams, vgId, taskId));
  if (msg == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }

  *pTaskInfo = NULL;

  SSubplan* pPlan = NULL;
  int32_t   code = qStringToSubplan(msg, &pPlan);
  if (code != TSDB_CODE_SUCCESS) {
    nodesDestroyNode((SNode *)pPlan);
    return code;
  }
  // todo: add stream inserter param
  code = qCreateStreamExecTask(readers, vgId, taskId, pPlan, pTaskInfo,
                               pInserterParams ? &pInserterParams->pSinkHandle : NULL, 0, NULL, OPTR_EXEC_MODEL_STREAM,
                               pInserterParams);
  if (code != TSDB_CODE_SUCCESS) {
    qDestroyTask(*pTaskInfo);
    /* The task is already gone, so the caller must not keep its handle: callers treat this out
     * parameter as the owner of a live executor, and a dangling handle would be used (and even
     * dereferenced by the memory sampling of the stream runner) after the failure. */
    *pTaskInfo = NULL;
    return code;
  }

  return code;
}

bool qTaskUsesMultiGroupJoinProtocol(qTaskInfo_t tinfo) {
  SExecTaskInfo* pTaskInfo = tinfo;
  return pTaskInfo != NULL && isStaticMultiGroupJoinQualified(pTaskInfo->pRoot);
}

static bool physiNodeMayNeedVtableRedeploy(const SPhysiNode* pNode) {
  if (NULL == pNode) {
    return false;
  }
  if (QUERY_NODE_PHYSICAL_PLAN_DYN_QUERY_CTRL == nodeType(pNode)) {
    EDynQueryType qType = ((const SDynQueryCtrlPhysiNode*)pNode)->qType;
    if (DYN_QTYPE_VTB_SCAN == qType || DYN_QTYPE_VTB_AGG == qType) {
      return true;
    }
  }
  SNode* pChild = NULL;
  FOREACH(pChild, pNode->pChildren) {
    if (physiNodeMayNeedVtableRedeploy((const SPhysiNode*)pChild)) {
      return true;
    }
  }
  return false;
}

bool qTaskMayNeedVtableRedeploy(qTaskInfo_t tinfo) {
  SExecTaskInfo* pTaskInfo = tinfo;
  return pTaskInfo != NULL && pTaskInfo->pRoot != NULL &&
         physiNodeMayNeedVtableRedeploy((const SPhysiNode*)pTaskInfo->pRoot->pPhyNode);
}

typedef struct {
  tb_uid_t tableUid;
  tb_uid_t childUid;
  int8_t   check;
} STqPair;

static int32_t filterUnqualifiedTables(const STmqQueryScanInfo* pScanInfo, const SArray* tableIdList, const char* idstr,
                                       SStorageAPI* pAPI, SArray** ppArrayRes) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  int8_t  locked = 0;
  SArray* tUid = NULL;
  SArray* qa = taosArrayInit(4, sizeof(tb_uid_t));

  QUERY_CHECK_NULL(qa, code, lino, _error, terrno);

  tUid = taosArrayInit(4, sizeof(STqPair));
  QUERY_CHECK_NULL(tUid, code, lino, _error, terrno);

  int32_t numOfUids = taosArrayGetSize(tableIdList);
  if (numOfUids == 0) {
    (*ppArrayRes) = qa;
    goto _error;
  }

  STableScanInfo* pTableScanInfo = pScanInfo->pTableScanOp->info;

  uint64_t suid = 0;
  uint64_t uid = 0;
  int32_t  type = 0;
  tableListGetSourceTableInfo(pTableScanInfo->base.pTableListInfo, &suid, &uid, &type);

  // let's discard the tables those are not created according to the queried super table.
  SMetaReader mr = {0};
  pAPI->metaReaderFn.initReader(&mr, pScanInfo->readHandle.vnode, META_READER_LOCK, &pAPI->metaFn, pScanInfo->readHandle.txnId);

  locked = 1;
  for (int32_t i = 0; i < numOfUids; ++i) {
    uint64_t* id = (uint64_t*)taosArrayGet(tableIdList, i);
    QUERY_CHECK_NULL(id, code, lino, _end, terrno);

    int32_t code = pAPI->metaReaderFn.getTableEntryByUid(&mr, *id);
    if (code != TSDB_CODE_SUCCESS) {
      qError("failed to get table meta, uid:%" PRIu64 " code:%s, %s", *id, tstrerror(terrno), idstr);
      continue;
    }

    tDecoderClear(&mr.coder);

    if (mr.me.type == TSDB_SUPER_TABLE) {
      continue;
    } else {
      if (type == TSDB_SUPER_TABLE) {
        // this new created child table does not belong to the scanned super table.
        if (mr.me.type != TSDB_CHILD_TABLE || mr.me.ctbEntry.suid != suid) {
          continue;
        }
      } else {  // ordinary table
        // In case that the scanned target table is an ordinary table. When replay the WAL during restore the vnode, we
        // should check all newly created ordinary table to make sure that this table isn't the destination table.
        if (mr.me.uid != uid) {
          continue;
        }
      }
    }

    STqPair item = {.tableUid = *id, .childUid = mr.me.uid, .check = 0};
    if (pScanInfo->pTagCond != NULL) {
      // tb_uid_t id = mr.me.uid;
      item.check = 1;
    }
    if (taosArrayPush(tUid, &item) == NULL) {
      QUERY_CHECK_NULL(NULL, code, lino, _end, terrno);
    }
  }

  pAPI->metaReaderFn.clearReader(&mr);
  locked = 0;

  for (int32_t j = 0; j < taosArrayGetSize(tUid); ++j) {
    bool     qualified = false;
    STqPair* t = (STqPair*)taosArrayGet(tUid, j);
    if (t == NULL) {
      continue;
    }

    if (t->check == 1) {
      code = isQualifiedTable(t->childUid, pScanInfo->pTagCond, pScanInfo->readHandle.vnode, &qualified, pAPI);
      if (code != TSDB_CODE_SUCCESS) {
        qError("failed to filter new table, uid:0x%" PRIx64 ", %s", t->childUid, idstr);
        continue;
      }

      if (!qualified) {
        qDebug("table uid:0x%" PRIx64 " is unqualified for tag condition, %s", t->childUid, idstr);
        continue;
      }
    }

    void* tmp = taosArrayPush(qa, &t->tableUid);
    QUERY_CHECK_NULL(tmp, code, lino, _end, terrno);
  }

  // handle multiple partition

_end:

  if (locked) {
    pAPI->metaReaderFn.clearReader(&mr);
  }
  (*ppArrayRes) = qa;
_error:

  taosArrayDestroy(tUid);
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

int32_t qDeleteTableListForQuerySub(qTaskInfo_t tinfo, const SArray* tableIdList) {
  SExecTaskInfo* pTaskInfo = (SExecTaskInfo*)tinfo;
  const char*    id = GET_TASKID(pTaskInfo);
  int32_t        code = 0;

  // traverse to the stream scanner node to add this table id
  SOperatorInfo* pInfo = NULL;
  code = extractOperatorInTree(pTaskInfo->pRoot, QUERY_NODE_PHYSICAL_PLAN_STREAM_SCAN, id, &pInfo);
  if (code != 0 || pInfo == NULL) {
    return code;
  }

  STmqQueryScanInfo* pScanInfo = pInfo->info;
  qDebug("%d remove child tables from the stream scanner, %s", (int32_t)taosArrayGetSize(tableIdList), id);
  taosWLockLatch(&pTaskInfo->lock);
  pTaskInfo->storageAPI.tqReaderFn.tqReaderRemoveTables(pScanInfo->tqReader, tableIdList);
  taosWUnLockLatch(&pTaskInfo->lock);

  return code;
}

static int32_t filterTableForTmqQuery(STmqQueryScanInfo* pScanInfo, const SArray* tableIdList, const char* id, SStorageAPI* pAPI, SRWLatch* lock) {
  SArray* qa = NULL;
  int32_t code = filterUnqualifiedTables(pScanInfo, tableIdList, id, pAPI, &qa);
  if (code != TSDB_CODE_SUCCESS) {
    taosArrayDestroy(qa);
    return code;
  }
  int32_t numOfQualifiedTables = taosArrayGetSize(qa);
  qDebug("%d qualified child tables added into stream scanner, %s", numOfQualifiedTables, id);
  pAPI->tqReaderFn.tqReaderAddTables(pScanInfo->tqReader, qa);

  bool   assignUid = false;
  size_t bufLen = (pScanInfo->pGroupTags != NULL) ? getTableTagsBufLen(pScanInfo->pGroupTags) : 0;
  char*  keyBuf = NULL;
  if (bufLen > 0) {
    assignUid = groupbyTbname(pScanInfo->pGroupTags);
    keyBuf = taosMemoryMalloc(bufLen);
    if (keyBuf == NULL) {
      taosArrayDestroy(qa);
      return terrno;
    }
  }

  STableListInfo* pTableListInfo = ((STableScanInfo*)pScanInfo->pTableScanOp->info)->base.pTableListInfo;
  taosWLockLatch(lock);

  for (int32_t i = 0; i < numOfQualifiedTables; ++i) {
    uint64_t* uid = taosArrayGet(qa, i);
    if (!uid) {
      taosMemoryFree(keyBuf);
      taosArrayDestroy(qa);
      taosWUnLockLatch(lock);
      return terrno;
    }
    STableKeyInfo keyInfo = {.uid = *uid, .groupId = 0};

    if (bufLen > 0) {
      if (assignUid) {
        keyInfo.groupId = keyInfo.uid;
      } else {
        code = getGroupIdFromTagsVal(pScanInfo->readHandle.vnode, keyInfo.uid, pScanInfo->pGroupTags, keyBuf,
                                      &keyInfo.groupId, pAPI);
        if (code != TSDB_CODE_SUCCESS) {
          taosMemoryFree(keyBuf);
          taosArrayDestroy(qa);
          taosWUnLockLatch(lock);
          return code;
        }
      }
    }

    code = tableListAddTableInfo(pTableListInfo, keyInfo.uid, keyInfo.groupId);
    if (code != TSDB_CODE_SUCCESS) {
      taosMemoryFree(keyBuf);
      taosArrayDestroy(qa);
      taosWUnLockLatch(lock);
      return code;
    }
  }

  taosWUnLockLatch(lock);
  if (keyBuf != NULL) {
    taosMemoryFree(keyBuf);
  }

  taosArrayDestroy(qa);
  return 0;
}

static void qUpdateTableTagCache(STmqQueryScanInfo* pScanInfo, const SArray* tableIdList, col_id_t cid, SStorageAPI* api) {
  STqReader*   tqReader = pScanInfo->tqReader;
  for (int32_t i = 0; i < taosArrayGetSize(tableIdList); ++i) {
    int64_t* uid = (int64_t*)taosArrayGet(tableIdList, i);
    api->tqReaderFn.tqUpdateTableTagCache(pScanInfo->tqReader, pScanInfo->pPseudoExpr, pScanInfo->numOfPseudoExpr, *uid, cid);
  }
}

int32_t qAddTableListForQuerySub(qTaskInfo_t tinfo, const SArray* tableIdList) {
  SExecTaskInfo* pTaskInfo = (SExecTaskInfo*)tinfo;
  const char*    id = GET_TASKID(pTaskInfo);
  int32_t        code = 0;

  qDebug("try to add %d tables id into query list, %s", (int32_t)taosArrayGetSize(tableIdList), id);

  // traverse to the stream scanner node to add this table id
  SOperatorInfo* pInfo = NULL;
  code = extractOperatorInTree(pTaskInfo->pRoot, QUERY_NODE_PHYSICAL_PLAN_STREAM_SCAN, id, &pInfo);
  if (code != 0 || pInfo == NULL) {
    return code;
  }

  STmqQueryScanInfo* pScanInfo = pInfo->info;
  qUpdateTableTagCache(pScanInfo, tableIdList, 0, &pTaskInfo->storageAPI);

  return filterTableForTmqQuery(pScanInfo, tableIdList, id, &pTaskInfo->storageAPI, &pTaskInfo->lock);
}

// once of cids and cidListArray is NULL 
void qUpdateTableTagCacheForQuerySub(qTaskInfo_t tinfo, const SArray* tableIdList, SArray* cids, SArray* cidListArray) {
  SExecTaskInfo* pTaskInfo = (SExecTaskInfo*)tinfo;
  const char*    id = GET_TASKID(pTaskInfo);
  int32_t        code = 0;

  // traverse to the stream scanner node to add this table id
  SOperatorInfo* pInfo = NULL;
  code = extractOperatorInTree(pTaskInfo->pRoot, QUERY_NODE_PHYSICAL_PLAN_STREAM_SCAN, id, &pInfo);
  if (code != 0 || pInfo == NULL) {
    qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(terrno));
    return;
  }

  STmqQueryScanInfo* pScanInfo = pInfo->info;
  for (int32_t i = 0; i < taosArrayGetSize(cids); ++i) {
    col_id_t* cid = (col_id_t*)taosArrayGet(cids, i);
    qUpdateTableTagCache(pScanInfo, tableIdList, *cid, &pTaskInfo->storageAPI);
  }

  for (int32_t i = 0; i < taosArrayGetSize(cidListArray); ++i) {
    SArray* cidsTmp = (SArray*)taosArrayGetP(cidListArray, i);
    for (int32_t j = 0; j < taosArrayGetSize(cidsTmp); ++j) {
      col_id_t* cid = (col_id_t*)taosArrayGet(cidsTmp, j);
      qUpdateTableTagCache(pScanInfo, tableIdList, *cid, &pTaskInfo->storageAPI);
    }
  }
}

int32_t qUpdateTableListForQuerySub(qTaskInfo_t tinfo, const SArray* tableIdList) {
  SExecTaskInfo* pTaskInfo = (SExecTaskInfo*)tinfo;
  const char*    id = GET_TASKID(pTaskInfo);
  int32_t        code = 0;

  // traverse to the stream scanner node to add this table id
  SOperatorInfo* pInfo = NULL;
  code = extractOperatorInTree(pTaskInfo->pRoot, QUERY_NODE_PHYSICAL_PLAN_STREAM_SCAN, id, &pInfo);
  if (code != 0 || pInfo == NULL) {
    return code;
  }

  STmqQueryScanInfo* pScanInfo = pInfo->info;

  qDebug("%s %d remove child tables from the stream scanner, %s", __func__, (int32_t)taosArrayGetSize(tableIdList), id);
  taosWLockLatch(&pTaskInfo->lock);
  pTaskInfo->storageAPI.tqReaderFn.tqReaderRemoveTables(pScanInfo->tqReader, tableIdList);
  taosWUnLockLatch(&pTaskInfo->lock);
  
  return filterTableForTmqQuery(pScanInfo, tableIdList, id, &pTaskInfo->storageAPI, &pTaskInfo->lock);
}

int32_t qGetQueryTableSchemaVersion(qTaskInfo_t tinfo, char* dbName, int32_t dbNameBuffLen, char* tableName,
                                    int32_t tbaleNameBuffLen, int32_t* sversion, int32_t* tversion, int32_t* rversion,
                                    int32_t idx, bool* tbGet) {
  *tbGet = false;

  if (tinfo == NULL || dbName == NULL || tableName == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  SExecTaskInfo* pTaskInfo = (SExecTaskInfo*)tinfo;

  if (taosArrayGetSize(pTaskInfo->schemaInfos) <= idx) {
    return TSDB_CODE_SUCCESS;
  }

  SSchemaInfo* pSchemaInfo = taosArrayGet(pTaskInfo->schemaInfos, idx);
  if (!pSchemaInfo) {
    qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(terrno));
    return terrno;
  }

  *sversion = pSchemaInfo->sw->version;
  *tversion = pSchemaInfo->tversion;
  *rversion = pSchemaInfo->rversion;
  if (pSchemaInfo->dbname) {
    tstrncpy(dbName, pSchemaInfo->dbname, dbNameBuffLen);
  } else {
    dbName[0] = 0;
  }
  if (pSchemaInfo->tablename) {
    tstrncpy(tableName, pSchemaInfo->tablename, tbaleNameBuffLen);
  } else {
    tableName[0] = 0;
  }

  *tbGet = true;

  return TSDB_CODE_SUCCESS;
}

bool qIsDynamicExecTask(qTaskInfo_t tinfo) { return ((SExecTaskInfo*)tinfo)->dynamicTask; }

bool qIsNoQuickFreeTask(qTaskInfo_t tinfo) { return ((SExecTaskInfo*)tinfo)->noQuickFree; }

void qDestroyOperatorParam(SOperatorParam* pParam) {
  if (NULL == pParam) {
    return;
  }
  freeOperatorParam(pParam, OP_GET_PARAM);
}

/**
  @brief Update the operator param for the task.
  @note  Unlike setOperatorParam, this function will destroy the new param when
         operator type mismatch.
*/
/*
 * The pending-parameter slot is the one point where a fetch and an execution meet. Every
 * transition is an atomic exchange, so a parameter always has exactly one owner: the slot, one
 * execution's operator chain, or the update that took it out to destroy it. Reading the pointer
 * and clearing it as two steps leaves a window in which an update destroys a parameter the
 * execution is about to hand over.
 */
static SOperatorParam* qTakePendingOperatorParam(SExecTaskInfo* pTask) {
  if (NULL == pTask) {
    return NULL;
  }
  return (SOperatorParam*)atomic_exchange_ptr(&pTask->pOpParam, NULL);
}

void qUpdateOperatorParam(qTaskInfo_t tinfo, void* pParam) {
  TD_SEAM_VOID(qUpdateOperatorParam, void (*)(qTaskInfo_t, void*), (tinfo, pParam));
  SExecTaskInfo* pTask = (SExecTaskInfo*)tinfo;
  SOperatorParam* pNewParam = (SOperatorParam*)pParam;
  if (NULL == pTask || NULL == pNewParam) {
    qError("%s invalid task or operator param, task:%p, param:%p", __func__, pTask, pNewParam);
    qDestroyOperatorParam(pNewParam);
    return;
  }
  if (pTask->pRoot && pTask->pRoot->operatorType != pNewParam->opType) {
    qError("%s, %s operator type mismatch, task operator type:%d, "
           "new param operator type:%d", GET_TASKID(pTask), __func__,
           pTask->pRoot->operatorType,
           pNewParam->opType);
    qDestroyOperatorParam((SOperatorParam*)pParam);
    return;
  }
  /*
   * Replace the slot in one atomic step. When paramSet is true the previous value was already
   * dispatched to the operator chain, so the operator owns it and must not be freed here.
   * Only an undispatched replaced parameter is still owned by the task.
   */
  bool dispatched = pTask->paramSet;
  SOperatorParam* pReplaced = (SOperatorParam*)atomic_exchange_ptr(&pTask->pOpParam, pNewParam);
  pTask->paramSet = false;
  if (!dispatched && NULL != pReplaced && pReplaced != pNewParam) {
    qDestroyOperatorParam(pReplaced);
  }
}

void qRemoveOperatorParam(qTaskInfo_t tinfo, void* pParam) {
  SExecTaskInfo* pTask = (SExecTaskInfo*)tinfo;
  // Only remove when the task still holds exactly this param as pending (unconsumed): a
  // consumed param is owned by the operator chain, and a mismatch in qUpdateOperatorParam
  // already destroyed the new one -- both must not be touched here. The compare-exchange makes
  // "still holds exactly this one" and "take it out" one step.
  if (NULL != pParam && NULL != pTask &&
      (SOperatorParam*)atomic_val_compare_exchange_ptr(&pTask->pOpParam, pParam, NULL) == pParam) {
    qDestroyOperatorParam((SOperatorParam*)pParam);
  }
}

int32_t qExecutorInit(void) {
  (void)taosThreadOnce(&initPoolOnce, initRefPool);
  return TSDB_CODE_SUCCESS;
}

void qUpdateWorkerCb(qTaskInfo_t task, void* pWorkerCb) {
  if (task == NULL) return;
  SExecTaskInfo* pTask = (SExecTaskInfo*)task;
  pTask->pWorkerCb = (SQueryAutoQWorkerPoolCB*)pWorkerCb;
}

int32_t qSemWait(qTaskInfo_t task, tsem_t* pSem) {
  int32_t        code = TSDB_CODE_SUCCESS;
  SExecTaskInfo* pTask = (SExecTaskInfo*)task;
  if (pTask->pWorkerCb) {
    code = pTask->pWorkerCb->beforeBlocking(pTask->pWorkerCb->pPool);
    if (code != TSDB_CODE_SUCCESS) {
      pTask->code = code;
      return pTask->code;
    }
  }

  code = tsem_wait(pSem);
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(code));
    pTask->code = code;
    return pTask->code;
  }

  if (pTask->pWorkerCb) {
    code = pTask->pWorkerCb->afterRecoverFromBlocking(pTask->pWorkerCb->pPool);
    if (code != TSDB_CODE_SUCCESS) {
      pTask->code = code;
      return pTask->code;
    }
  }
  return TSDB_CODE_SUCCESS;
}

/* Raw sort-key bits of one column value, in the same form SColumnDataAgg stores. */
static int64_t qwSortKeyRawFromColumn(const SColumnInfoData* pCol, int32_t row) {
  int64_t raw = 0;
  if (pCol == NULL || pCol->pData == NULL || row < 0) {
    return raw;
  }
  int32_t bytes = pCol->info.bytes;
  if (bytes <= 0 || bytes > (int32_t)sizeof(raw)) {
    return raw;
  }
  TAOS_MEMCPY(&raw, pCol->pData + (int64_t)row * bytes, bytes);
  switch (pCol->info.type) {
    case TSDB_DATA_TYPE_TINYINT:  raw = (int8_t)raw;  break;
    case TSDB_DATA_TYPE_SMALLINT: raw = (int16_t)raw; break;
    case TSDB_DATA_TYPE_INT:      raw = (int32_t)raw; break;
    default:                      break;
  }
  return raw;
}

/*
 * Order-preserving int64 encoding of one sort-key value; mirrors the sink's routing encoding in
 * dataSharder.c so the sampled bounds and the routed rows share one domain.
 */
/*
 * The boundary table holds order-preserving 64-bit keys: integers and timestamps encode as
 * themselves, floats through the IEEE mapping (flip every bit for negatives, flip the sign bit
 * otherwise). The mapping is monotonic but not linear, so sampling works in the VALUE domain and
 * encodes each boundary afterwards -- equal-width keys would put almost every value of a double
 * column into the top shard.
 */
static long double qwSortKeyDecode(int8_t type, int64_t raw) {
  switch (type) {
    case TSDB_DATA_TYPE_FLOAT: {
      uint32_t bits = (uint32_t)(uint64_t)raw;
      float    f;
      TAOS_MEMCPY(&f, &bits, sizeof(f));
      return (long double)f;
    }
    case TSDB_DATA_TYPE_DOUBLE: {
      uint64_t bits = (uint64_t)raw;
      double   d;
      TAOS_MEMCPY(&d, &bits, sizeof(d));
      return (long double)d;
    }
    case TSDB_DATA_TYPE_UTINYINT:  return (long double)(uint8_t)raw;
    case TSDB_DATA_TYPE_USMALLINT: return (long double)(uint16_t)raw;
    case TSDB_DATA_TYPE_UINT:      return (long double)(uint32_t)raw;
    case TSDB_DATA_TYPE_UBIGINT:   return (long double)(uint64_t)raw;
    default:                       return (long double)raw;
  }
}

static uint64_t qwSortKeyEncodeValue(int8_t type, long double value) {
  switch (type) {
    case TSDB_DATA_TYPE_FLOAT: {
      float    f = (float)value;
      uint32_t bits;
      TAOS_MEMCPY(&bits, &f, sizeof(bits));
      uint64_t mapped = (bits & 0x80000000U) ? (~(uint64_t)bits & 0xffffffffULL) : ((uint64_t)bits | 0x80000000ULL);
      return mapped << 32;
    }
    case TSDB_DATA_TYPE_DOUBLE: {
      double   d = (double)value;
      uint64_t bits;
      TAOS_MEMCPY(&bits, &d, sizeof(bits));
      return (bits & 0x8000000000000000ULL) ? ~bits : (bits | 0x8000000000000000ULL);
    }
    case TSDB_DATA_TYPE_UTINYINT:
    case TSDB_DATA_TYPE_USMALLINT:
    case TSDB_DATA_TYPE_UINT:
    case TSDB_DATA_TYPE_UBIGINT:
      return (uint64_t)value;
    default:
      return (uint64_t)(int64_t)value;
  }
}

/*
 * Value-range sort: the shard boundaries depend on the data, so sample the SMA of a few blocks of
 * the sort column before the sharding sink is created. A handful of blocks is enough: the outer
 * shards stay open ended, so a sample that misses an extreme still lands in the correct edge
 * shard. Only a producer whose root is the table scan is sampled (the range key slot then indexes
 * the scan output); every other shape falls back to a degenerate split at the caller.
 */
/*
 * Finds the table scan a producer subplan reads. The partial aggregate is fused with the scan,
 * so the subplan root may be the aggregate rather than the scan itself.
 */
static STableScanPhysiNode* qwFindTableScanInPlan(SPhysiNode* pNode) {
  if (NULL == pNode) {
    return NULL;
  }
  if (QUERY_NODE_PHYSICAL_PLAN_TABLE_SCAN == nodeType((SNode*)pNode)) {
    return (STableScanPhysiNode*)pNode;
  }
  SNode* pChild = NULL;
  FOREACH(pChild, pNode->pChildren) {
    STableScanPhysiNode* pScan = qwFindTableScanInPlan((SPhysiNode*)pChild);
    if (NULL != pScan) {
      return pScan;
    }
  }
  return NULL;
}

/* What one sampling pass over one time window observed. */
typedef struct SScanColumnSample {
  long double lo;
  long double hi;
  bool        have;
  int64_t     rows;
  int32_t     blocks;
  /* Time range actually observed in the sampled blocks, independent of the key domain. */
  TSKEY       tsMin;
  TSKEY       tsMax;
  bool        haveTs;
} SScanColumnSample;

static void mergeScanColumnSample(SScanColumnSample* pDst, const SScanColumnSample* pSrc) {
  if (NULL == pDst || NULL == pSrc) {
    return;
  }
  if (pSrc->have) {
    if (!pDst->have) {
      pDst->lo = pSrc->lo;
      pDst->hi = pSrc->hi;
      pDst->have = true;
    } else {
      if (pSrc->lo < pDst->lo) pDst->lo = pSrc->lo;
      if (pSrc->hi > pDst->hi) pDst->hi = pSrc->hi;
    }
  }
  if (pSrc->haveTs) {
    if (!pDst->haveTs) {
      pDst->tsMin = pSrc->tsMin;
      pDst->tsMax = pSrc->tsMax;
      pDst->haveTs = true;
    } else {
      if (pSrc->tsMin < pDst->tsMin) pDst->tsMin = pSrc->tsMin;
      if (pSrc->tsMax > pDst->tsMax) pDst->tsMax = pSrc->tsMax;
    }
  }
}

/*
 * One sampling pass: read up to maxBlocks blocks of the given tables that fall in pWindow (NULL
 * keeps the condition's own time range), and fold their observed [min, max] of the column into
 * pOut. Uses the block SMA when present and the leading rows of a block otherwise.
 */
static int32_t qwSampleScanWindow(SStorageAPI* pApi, SReadHandle* readHandle, SExecTaskInfo* pTask,
                                  const STableScanPhysiNode* pScan, const SQueryTableDataCond* pCond,
                                  const STimeWindow* pWindow, SArray* pTables, int32_t numTables,
                                  int16_t slot, int8_t type, int32_t maxBlocks, int64_t maxRows,
                                  SSHashObj* pDistinct, int32_t maxDistinct, SScanColumnSample* pOut,
                                  bool* pDistinctFull) {
  SQueryTableDataCond cond = *pCond;
  if (pWindow != NULL) {
    cond.twindows = *pWindow;
  }
  SSDataBlock* pResBlock = createDataBlockFromDescNode(pScan->scan.node.pOutputDataBlockDesc);
  if (pResBlock == NULL) {
    return terrno;
  }
  void* reader = NULL;
  int32_t code = pApi->tsdReader.tsdReaderOpen(readHandle->vnode, &cond, TARRAY_DATA(pTables), numTables, pResBlock,
                                               &reader, pTask->id.str, NULL);
  int32_t sampled = 0;
  while (code == TSDB_CODE_SUCCESS && reader != NULL && (pDistinctFull == NULL || !*pDistinctFull) &&
         sampled < maxBlocks && (maxRows <= 0 || pOut->rows < maxRows)) {
    bool hasNext = false;
    code = pApi->tsdReader.tsdNextDataBlock(reader, &hasNext);
    if (code != TSDB_CODE_SUCCESS || !hasNext) {
      break;
    }
    SSDataBlock* pData = NULL;
    code = pApi->tsdReader.tsdReaderRetrieveDataBlock(reader, &pData);
    if (code != TSDB_CODE_SUCCESS || pData == NULL) {
      break;
    }
    pOut->rows += pData->info.rows;
    if (pData->info.rows > 0 && pData->info.window.ekey >= pData->info.window.skey) {
      if (!pOut->haveTs) {
        pOut->tsMin = pData->info.window.skey;
        pOut->tsMax = pData->info.window.ekey;
        pOut->haveTs = true;
      } else {
        if (pData->info.window.skey < pOut->tsMin) pOut->tsMin = pData->info.window.skey;
        if (pData->info.window.ekey > pOut->tsMax) pOut->tsMax = pData->info.window.ekey;
      }
    }
    if (NULL != pDistinct && slot < (int32_t)taosArrayGetSize(pData->pDataBlock)) {
      const SColumnInfoData* pDistinctCol = taosArrayGet(pData->pDataBlock, slot);
      if (pDistinctCol != NULL && pDistinctCol->pData != NULL && !IS_VAR_DATA_TYPE(pDistinctCol->info.type)) {
        int32_t rows = (int32_t)pData->info.rows;
        for (int32_t r = 0; r < rows; ++r) {
          if (colDataIsNull_s(pDistinctCol, (uint32_t)r)) {
            continue;
          }
          uint64_t key = qwSortKeyRawFromColumn(pDistinctCol, r);
          code = tSimpleHashPut(pDistinct, &key, sizeof(key), NULL, 0);
          if (code != TSDB_CODE_SUCCESS) {
            break;
          }
        }
        if (code == TSDB_CODE_SUCCESS && tSimpleHashGetSize(pDistinct) > maxDistinct && pDistinctFull != NULL) {
          *pDistinctFull = true;
        }
      }
    }
    if (code != TSDB_CODE_SUCCESS) {
      break;
    }
    bool    allHave = false;
    bool    hasNull = false;
    int64_t srcRows = 0;
    bool    counted = false;
    code = pApi->tsdReader.tsdReaderRetrieveBlockSMAInfo(reader, pData, &allHave, &hasNull, &srcRows);
    if (code != TSDB_CODE_SUCCESS) {
      /* A block without SMA information is not a sampling failure; the rows below cover it. */
      code = TSDB_CODE_SUCCESS;
    } else if (pData->pBlockAgg != NULL && slot < (int32_t)taosArrayGetSize(pData->pDataBlock)) {
      const SColumnDataAgg* pAgg = &pData->pBlockAgg[slot];
      if (pAgg->numOfNull >= 0 && pAgg->numOfNull < pData->info.rows) {
        long double vMin = qwSortKeyDecode(type, pAgg->min);
        long double vMax = qwSortKeyDecode(type, pAgg->max);
        if (!pOut->have) {
          pOut->lo = vMin;
          pOut->hi = vMax;
          pOut->have = true;
        } else {
          if (vMin < pOut->lo) pOut->lo = vMin;
          if (vMax > pOut->hi) pOut->hi = vMax;
        }
        counted = true;
      }
    }
    if (!counted && slot < (int32_t)taosArrayGetSize(pData->pDataBlock)) {
      /* No SMA for this block: read the column of the first rows instead. A supertable's tables
       * each carry their own statistics, and without this fallback a task may sample nothing. */
      const SColumnInfoData* pCol = taosArrayGet(pData->pDataBlock, slot);
      if (pCol != NULL && pCol->pData != NULL && !IS_VAR_DATA_TYPE(pCol->info.type)) {
        int32_t rows = TMIN((int32_t)pData->info.rows, 128);
        for (int32_t r = 0; r < rows; ++r) {
          if (colDataIsNull_s(pCol, (uint32_t)r)) {
            continue;
          }
          long double v = qwSortKeyDecode(type, qwSortKeyRawFromColumn(pCol, r));
          if (!pOut->have) {
            pOut->lo = v;
            pOut->hi = v;
            pOut->have = true;
          } else {
            if (v < pOut->lo) pOut->lo = v;
            if (v > pOut->hi) pOut->hi = v;
          }
        }
        counted = pOut->have;
      }
    }
    if (counted) {
      ++sampled;
      ++pOut->blocks;
    }
    pApi->tsdReader.tsdReaderReleaseDataBlock(reader);
  }
  if (reader != NULL) {
    pApi->tsdReader.tsdReaderClose(reader);
  }
  blockDataDestroy(pResBlock);
  return code;
}

/*
 * Samples one fixed-width column of a subplan's table scan: up to 64 tables spread across the
 * whole table list and up to maxBlocks blocks, using the block SMA when present and the leading
 * rows of a block otherwise. Returns the observed [min, max] domain through pLo/pHi. Preprocess
 * uses it to bound a group key's cardinality before deciding how many producer shards to create.
 * extraWindows > 0 additionally samples that many further windows spread over the scan's time
 * range (its end and its middle), so a key correlated with time is not bounded by its low end
 * alone.
 */
static int32_t qwSampleScanColumnDomain(SReadHandle* readHandle, SSubplan* pSubplan, SExecTaskInfo* pTask,
                                        int16_t slot, int8_t type, int32_t maxBlocks, int64_t maxRows,
                                        SSHashObj* pDistinct, int32_t maxDistinct, int64_t* pSampledRows,
                                        long double* pLo, long double* pHi, bool* pHave, int32_t extraWindows) {
  if (readHandle == NULL || readHandle->vnode == NULL || pSubplan == NULL || pTask == NULL || pLo == NULL ||
      pHi == NULL || pHave == NULL || slot < 0 || IS_VAR_DATA_TYPE(type)) {
    return TSDB_CODE_INVALID_PARA;
  }
  SStorageAPI* pApi = &pTask->storageAPI;
  if (pApi->tsdReader.tsdReaderOpen == NULL || pApi->tsdReader.tsdNextDataBlock == NULL ||
      pApi->tsdReader.tsdReaderRetrieveDataBlock == NULL || pApi->tsdReader.tsdReaderRetrieveBlockSMAInfo == NULL ||
      pApi->tsdReader.tsdReaderClose == NULL) {
    return TSDB_CODE_OPS_NOT_SUPPORT;
  }
  STableScanPhysiNode* pScan = qwFindTableScanInPlan((SPhysiNode*)pSubplan->pNode);
  if (NULL == pScan) {
    return TSDB_CODE_OPS_NOT_SUPPORT;
  }

  STableListInfo* pListInfo = tableListCreate();
  if (pListInfo == NULL) {
    return terrno;
  }
  int32_t code = getTableList(readHandle->vnode, &pScan->scan, pSubplan->pTagCond, pSubplan->pTagIndexCond,
                              pListInfo, NULL, pTask->id.str, pApi, NULL, 0);
  SArray* pTables = code == TSDB_CODE_SUCCESS ? pListInfo->pTableList : NULL;
  if (code != TSDB_CODE_SUCCESS || pTables == NULL || taosArrayGetSize(pTables) == 0) {
    tableListDestroy(pListInfo);
    return code == TSDB_CODE_SUCCESS ? TSDB_CODE_NOT_FOUND : code;
  }
  int32_t totalTables = (int32_t)taosArrayGetSize(pTables);
  /*
   * Sample tables spread across the whole list, not its head: a supertable's tables are spread
   * over every vnode, and the head of the list may belong entirely to another task's vnode, whose
   * reader then yields no block at all.
   */
  int32_t numTables = TMIN(totalTables, 64);
  SArray* pSampleTables = pTables;
  if (totalTables > numTables) {
    pSampleTables = taosArrayInit((size_t)numTables, sizeof(STableKeyInfo));
    if (pSampleTables == NULL) {
      code = terrno;
    } else {
      for (int32_t j = 0; j < numTables; ++j) {
        int64_t idx = (int64_t)j * (int64_t)totalTables / (int64_t)numTables;
        void*   elem = taosArrayGet(pTables, idx);
        if (elem == NULL || taosArrayPush(pSampleTables, elem) == NULL) {
          code = elem == NULL ? TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR : terrno;
          break;
        }
      }
    }
    if (code != TSDB_CODE_SUCCESS) {
      taosArrayDestroy(pSampleTables);
      tableListDestroy(pListInfo);
      return code;
    }
  }

  SQueryTableDataCond cond = {0};
  code = initQueryTableDataCond(&cond, pScan, readHandle, true);
  if (code != TSDB_CODE_SUCCESS) {
    cleanupQueryTableDataCond(&cond);
    if (pSampleTables != pTables) {
      taosArrayDestroy(pSampleTables);
    }
    tableListDestroy(pListInfo);
    return code;
  }

  SScanColumnSample sample = {0};
  bool              distinctFull = false;
  code = qwSampleScanWindow(pApi, readHandle, pTask, pScan, &cond, NULL, pSampleTables, numTables, slot, type,
                            maxBlocks, maxRows, pDistinct, maxDistinct, &sample, &distinctFull);
  /*
   * A head-only sample reads the earliest rows of the table. When the key is correlated with time
   * (an id, a monotonically growing value), that sample only covers the low end of the domain, and
   * boundaries derived from it send almost every row to the last shard. Sample one more window near
   * the end of the scan's time range and one in its middle as well: the union of the three windows
   * bounds the real domain from both ends, which is all the range router needs. The passes are
   * cheap -- they stop at their block budget -- and are skipped when the scan has no bounded time
   * range to subdivide.
   */
  if (code == TSDB_CODE_SUCCESS && extraWindows > 0 && !distinctFull) {
    int32_t perWindow = maxBlocks / (extraWindows + 1);
    if (perWindow < 16) {
      perWindow = 16;
    }
    int64_t perRows = maxRows > 0 ? maxRows / (extraWindows + 1) : 0;
    /*
     * Sample the far end of the scan range in reverse order so the domain sees the latest rows
     * even when the scan range has an open upper bound or the range upper bound lies past the
     * data. Its observed time range also pins the real data end for the middle window below.
     */
    SScanColumnSample tail = {0};
    SQueryTableDataCond condTail = cond;
    condTail.order = (TSDB_ORDER_DESC == cond.order) ? TSDB_ORDER_ASC : TSDB_ORDER_DESC;
    int32_t tailCode = qwSampleScanWindow(pApi, readHandle, pTask, pScan, &condTail, NULL, pSampleTables, numTables,
                                          slot, type, perWindow, perRows, NULL, 0, &tail, NULL);
    if (tailCode == TSDB_CODE_SUCCESS) {
      mergeScanColumnSample(&sample, &tail);
    }
    /*
     * Clamp the scan range to the data actually observed. An unbounded start/end (INT64_MIN /
     * INT64_MAX) must not enter the width arithmetic, and a bounded side that lies beyond the
     * data would place a sample window where the reader yields nothing.
     */
    STimeWindow span = cond.twindows;
    if (sample.haveTs) {
      if (span.skey < sample.tsMin) span.skey = sample.tsMin;
      if (span.ekey > sample.tsMax) span.ekey = sample.tsMax;
    }
    if (span.ekey > span.skey) {
      uint64_t uwidth = (uint64_t)span.ekey - (uint64_t)span.skey;
      if (uwidth > 16 && uwidth <= (uint64_t)INT64_MAX) {
        int64_t width = (int64_t)uwidth;
        for (int32_t w = 0; w < extraWindows && code == TSDB_CODE_SUCCESS; ++w) {
          STimeWindow window = {0};
          if (w == 0) {
            window.skey = span.ekey - width / 32;
            window.ekey = span.ekey;
          } else {
            window.skey = span.skey + width / 2 - width / 64;
            window.ekey = span.skey + width / 2 + width / 64;
          }
          SScanColumnSample win = {0};
          code = qwSampleScanWindow(pApi, readHandle, pTask, pScan, &cond, &window, pSampleTables, numTables, slot,
                                    type, perWindow, perRows, NULL, 0, &win, NULL);
          if (code == TSDB_CODE_SUCCESS) {
            mergeScanColumnSample(&sample, &win);
          }
        }
      }
    }
  }

  cleanupQueryTableDataCond(&cond);
  if (pSampleTables != pTables) {
    taosArrayDestroy(pSampleTables);
  }
  tableListDestroy(pListInfo);

  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }
  if (pSampledRows != NULL) {
    *pSampledRows = sample.rows;
  }
  *pLo = sample.lo;
  *pHi = sample.hi;
  *pHave = sample.have;
  return TSDB_CODE_SUCCESS;
}

/*
 * Samples a fixed-width column of the plan's table scan and returns its observed [min, max].
 * An expression key, a variable-width column, or a scan that yields no sample reports
 * *pHave = false; callers must treat that as "unknown", never as a small domain.
 */
int32_t qSampleScanColumnRange(SReadHandle* pHandle, SSubplan* pSubplan, qTaskInfo_t tinfo, int16_t slot, int8_t type,
                               double* pMin, double* pMax, bool* pHave) {
  if (pMin == NULL || pMax == NULL || pHave == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  *pHave = false;
  long double lo = 0;
  long double hi = 0;
  bool        have = false;
  int32_t     code =
      qwSampleScanColumnDomain(pHandle, pSubplan, (SExecTaskInfo*)tinfo, slot, type, 16, 0, NULL, 0, NULL, &lo,
                               &hi, &have, 0);
  if (TSDB_CODE_SUCCESS == code && have) {
    *pMin = (double)lo;
    *pMax = (double)hi;
    *pHave = true;
  }
  return code;
}

/*
 * Counts the distinct values a fixed-width column shows in a bounded sample of the plan's table
 * scan. The count saturates at maxDistinct (a wide domain is detected without scanning more) and
 * pRows reports how many rows were read, so the caller can compare the sample's occupancy: many
 * distinct values per sampled row means a high-cardinality key. An expression or variable-width
 * key, or a scan that yields no sample, reports *pHave = false.
 */
int32_t qSampleScanColumnDistinct(SReadHandle* pHandle, SSubplan* pSubplan, qTaskInfo_t tinfo, int16_t slot,
                                  int8_t type, int32_t maxBlocks, int64_t maxRows, int32_t* pDistinct,
                                  int64_t* pRows, bool* pHave) {
  if (pDistinct == NULL || pRows == NULL || pHave == NULL || maxBlocks <= 0 || maxRows <= 0) {
    return TSDB_CODE_INVALID_PARA;
  }
  *pDistinct = 0;
  *pRows = 0;
  *pHave = false;
  SSHashObj* pSet = tSimpleHashInit(4096, taosFastHash);
  if (NULL == pSet) {
    return terrno;
  }
  long double lo = 0;
  long double hi = 0;
  bool        have = false;
  int64_t     rows = 0;
  int32_t     code = qwSampleScanColumnDomain(pHandle, pSubplan, (SExecTaskInfo*)tinfo, slot, type, maxBlocks, maxRows,
                                              pSet, (int32_t)TMAX(maxRows, 1), &rows, &lo, &hi, &have, 0);
  if (TSDB_CODE_SUCCESS == code) {
    *pDistinct = (int32_t)tSimpleHashGetSize(pSet);
    *pRows = rows;
    *pHave = rows > 0;
  }
  tSimpleHashCleanup(pSet);
  return code;
}

static int32_t qwSampleSortRangeBounds(SReadHandle* readHandle, SSubplan* pSubplan, SExecTaskInfo* pTask,
                                       SDataSharderNode* pSharder) {
  if (readHandle == NULL || readHandle->vnode == NULL || pSubplan == NULL || pTask == NULL || pSharder == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  if (pSharder->rangeKeySlot < 0) {
    return TSDB_CODE_INVALID_PARA;
  }

  long double lo = 0;
  long double hi = 0;
  bool        have = false;
  /*
   * One block holds at most a few thousand rows, and a key may repeat over a period longer than a
   * single run of blocks (a cycling id) or grow with time (a monotonically increasing id). Both
   * are covered by budgeting rows rather than blocks and by widening the sample to windows at the
   * end and middle of the scan's time range.
   */
  int16_t     sampleSlot = pSharder->rangeKeySlot;
  int8_t      sampleType = pSharder->rangeKeyType;
  int32_t     code = qwSampleScanColumnDomain(readHandle, pSubplan, pTask, sampleSlot, sampleType, 4096, 2000000, NULL,
                                              0, NULL, &lo, &hi, &have, 2);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }
  if (!have || pSharder->outputShardCount <= 1) {
    return TSDB_CODE_NOT_FOUND;
  }

  int32_t n = pSharder->outputShardCount;
  int8_t  keyType = pSharder->rangeKeyType;
  bool    integral = keyType != TSDB_DATA_TYPE_FLOAT && keyType != TSDB_DATA_TYPE_DOUBLE;
  /*
   * An integral key can take fewer distinct values than there are shards to fill. Splitting such
   * a domain evenly and truncating each boundary lands several of them on the same key, and every
   * row then falls into the last shard -- a single-threaded aggregate behind 44 producers. Bound
   * the shard count by the observed domain width so every shard owns at least one key value.
   */
  if (integral && hi >= lo && hi - lo < (long double)(INT32_MAX)) {
    long double width = hi - lo + 1;
    if (width >= 1 && width < (long double)n) {
      n = (int32_t)width;
      pSharder->outputShardCount = n;
      if (n <= 1) {
        return TSDB_CODE_NOT_FOUND;
      }
    }
  }
  SArray* pBounds = taosArrayInit(n - 1, sizeof(int64_t));
  if (pBounds == NULL) {
    return terrno;
  }
  for (int32_t i = 1; i < n; ++i) {
    long double v;
    if (integral) {
      /* A boundary must name a key value of the domain: round instead of truncating, and keep it
       * strictly inside (lo, hi]. */
      v = lo + floorl((hi - lo) * (long double)i / (long double)n + 0.5L);
      if (v <= lo) {
        v = lo + 1;
      }
      if (v > hi) {
        v = hi;
      }
    } else {
      v = lo + (hi - lo) * (long double)i / (long double)n;
    }
    uint64_t key = qwSortKeyEncodeValue(keyType, v);
    int64_t  bound = (int64_t)key;
    if (taosArrayPush(pBounds, &bound) == NULL) {
      taosArrayDestroy(pBounds);
      return terrno;
    }
  }
  pSharder->pRangeBounds = pBounds;
  pSharder->rangeBoundsSampled = false;
  qDebug("range sort bounds sampled, id:%s keySlot:%d keyType:%d shards:%d min:%Lf max:%Lf",
         pTask->id.str, (int32_t)pSharder->rangeKeySlot, (int32_t)pSharder->rangeKeyType, n, lo, hi);
  return TSDB_CODE_SUCCESS;
}

int32_t qCreateExecTaskWithParam(SReadHandle* readHandle, int32_t vgId, uint64_t taskId, SSubplan* pSubplan,
                                 const SExecTaskPara* pPara, qTaskInfo_t* pTaskInfo, DataSinkHandle* handle,
                                 int8_t compressResult, char* sql, EOPTR_EXEC_MODEL model, SArray** subEndPoints,
                                 bool enableExplain) {
  taosRegexSetPoolSize(tsNumOfQueryThreads);
  if (NULL == readHandle || NULL == pSubplan || NULL == pTaskInfo || NULL == pPara || pPara->paraId < 0 ||
      0 == pPara->paraGeneration) {
    qError("%s invalid parameter, readHandle:%p, subplan:%p, taskInfo:%p, para:%p, paraId:%d, generation:%" PRIu64,
           __func__, readHandle, pSubplan, pTaskInfo, pPara, NULL == pPara ? -1 : pPara->paraId,
           NULL == pPara ? 0 : pPara->paraGeneration);
    return TSDB_CODE_INVALID_PARA;
  }
  if (handle != NULL) {
    *handle = NULL;
  }
  SExecTaskInfo** pTask = (SExecTaskInfo**)pTaskInfo;
  (void)taosThreadOnce(&initPoolOnce, initRefPool);

  qDebug("start to create task, TID:0x%" PRIx64 " QID:0x%" PRIx64 ", vgId:%d, subEndPoinsNum:%d, enableExplain:%d", 
    taskId, pSubplan->id.queryId, vgId, (int32_t)taosArrayGetSize(subEndPoints ? *subEndPoints : NULL), enableExplain);

  readHandle->uid = 0;
  int32_t code = createExecTaskInfo(pSubplan, pTask, readHandle, taskId, vgId, sql, model, subEndPoints, enableExplain,
                                    pPara);
  if (code != TSDB_CODE_SUCCESS || NULL == *pTask) {
    qError("failed to createExecTaskInfo, code:%s", tstrerror(code));
    goto _error;
  }
  if (handle && pPara->createDataSink) {
    SDataSinkMgtCfg cfg = {.maxDataBlockNum = 500,
                           .maxDataBlockNumPerQuery = 50,
                           .maxDataBlockNumPerLocalBlockQuery = DS_LOCAL_BLOCK_EXCHANGE_MAX_BLOCKS_PER_QUERY,
                           .maxDataRowsPerQuery = DS_LOCAL_BLOCK_EXCHANGE_MAX_ROWS_PER_QUERY,
                           .maxDataBytesPerQuery = 256 * 1024 * 1024,
                           .compress = compressResult};
    void*           pSinkManager = NULL;
    code = dsDataSinkMgtInit(&cfg, &(*pTask)->storageAPI, &pSinkManager);
    if (code != TSDB_CODE_SUCCESS) {
      qError("failed to dsDataSinkMgtInit, code:%s, %s", tstrerror(code), (*pTask)->id.str);
      goto _error;
    }

    void* pSinkParam = NULL;
    code = createDataSinkParam(pSubplan->pDataSink, &pSinkParam, (*pTask), readHandle);
    if (code != TSDB_CODE_SUCCESS) {
      qError("failed to createDataSinkParam, vgId:%d, code:%s, %s", vgId, tstrerror(code), (*pTask)->id.str);
      taosMemoryFree(pSinkManager);
      goto _error;
    }

    SDataSinkNode* pSink = NULL;
    if (readHandle->localExec) {
      code = nodesCloneNode((SNode*)pSubplan->pDataSink, (SNode**)&pSink);
      if (code != TSDB_CODE_SUCCESS) {
        qError("failed to nodesCloneNode, srcType:%d, code:%s, %s", nodeType(pSubplan->pDataSink), tstrerror(code),
               (*pTask)->id.str);
        taosMemoryFree(pSinkManager);
        goto _error;
      }
    } else if (nodeType(pSubplan->pDataSink) == QUERY_NODE_PHYSICAL_PLAN_DISPATCH ||
               nodeType(pSubplan->pDataSink) == QUERY_NODE_PHYSICAL_PLAN_SHARDER) {
      // Whether this sink hands blocks over is the plan's decision, carried by the subplan. Being
      // executed on a vnode rather than in the caller's process says nothing about it: the producer
      // still owns the pool the consumer returns blocks to. Forcing this off here is what made the
      // transfer path unreachable -- the executor then demanded a local block sink for a TRANSFER
      // root and failed the query. Keep the sink's decision, and reject a plan that disagrees.
      // Both sink types carry the decision in the same node field, so the check is shared.
      bool sinkLocalBlockExchange = nodeType(pSubplan->pDataSink) == QUERY_NODE_PHYSICAL_PLAN_DISPATCH
                                        ? ((SDataDispatcherNode*)pSubplan->pDataSink)->localBlockExchange
                                        : ((SDataSharderNode*)pSubplan->pDataSink)->localBlockExchange;
      if (sinkLocalBlockExchange != pSubplan->localBlockExchange) {
        qError("subplan 0x%" PRIx64 " sink is planned for %s but the subplan is planned for %s, %s",
               pSubplan->id.queryId, sinkLocalBlockExchange ? "transfer" : "copy",
               pSubplan->localBlockExchange ? "transfer" : "copy", (*pTask)->id.str);
        taosMemoryFree(pSinkManager);
        code = TSDB_CODE_QRY_BLOCK_HANDOFF_INVALID_PLAN;
        goto _error;
      }
    }

    /* Value-range sort: fill the sampled boundaries before the routing sink is built. */
    if (code == TSDB_CODE_SUCCESS && NULL != pSubplan->pDataSink &&
        QUERY_NODE_PHYSICAL_PLAN_SHARDER == nodeType(pSubplan->pDataSink)) {
      SDataSharderNode* pSharder = (SDataSharderNode*)pSubplan->pDataSink;
      if (OUTPUT_SHARD_RANGE == pSharder->outputMode && pSharder->rangeBoundsSampled &&
          pSharder->outputShardCount > 1 && NULL == pSharder->pRangeBounds) {
        int32_t sampleCode = qwSampleSortRangeBounds(readHandle, pSubplan, *pTask, pSharder);
        if (sampleCode != TSDB_CODE_SUCCESS) {
          qDebug("range sort bounds sampling failed, code:%s, id:%s; a degenerate split is used",
                tstrerror(sampleCode), (*pTask)->id.str);
          SArray* pBounds = taosArrayInit(pSharder->outputShardCount - 1, sizeof(int64_t));
          if (pBounds != NULL) {
            int64_t zero = 0;
            for (int32_t i = 1; i < pSharder->outputShardCount; ++i) {
              if (taosArrayPush(pBounds, &zero) == NULL) break;
            }
            pSharder->pRangeBounds = pBounds;
          }
          pSharder->rangeBoundsSampled = false;
        }
      }
    }

    // pSinkParam has been freed during create sinker.
    code = dsCreateDataSinker(pSinkManager, readHandle->localExec ? &pSink : &pSubplan->pDataSink, handle, pSinkParam,
                              (*pTask)->id.str, pSubplan->processOneBlock);
    if (code) {
      qError("s-task:%s failed to create data sinker, code:%s", (*pTask)->id.str, tstrerror(code));
    }
  }

  qDebug("subplan task create completed, TID:0x%" PRIx64 " QID:0x%" PRIx64 " code:%s subEndPoints:%d", 
    taskId, pSubplan->id.queryId, tstrerror(code), (*pTask)->pSubJobCtx ? (int32_t)taosArrayGetSize((*pTask)->pSubJobCtx->subEndPoints) : 0);

_error:
  // if failed to add ref for all tables in this query, abort current query
  return code;
}

int32_t qCreateExecTask(SReadHandle* readHandle, int32_t vgId, uint64_t taskId, SSubplan* pSubplan,
                        qTaskInfo_t* pTaskInfo, DataSinkHandle* handle, int8_t compressResult, char* sql,
                        EOPTR_EXEC_MODEL model, SArray** subEndPoints, bool enableExplain) {
  SExecTaskPara para = {
      .paraId = 0,
      .inputShardId = 0,
      .paraGeneration = 1,
      .createDataSink = true,
  };
  return qCreateExecTaskWithParam(readHandle, vgId, taskId, pSubplan, &para, pTaskInfo, handle, compressResult, sql,
                                  model, subEndPoints, enableExplain);
}

static void freeBlock(void* param) {
  SSDataBlock* pBlock = *(SSDataBlock**)param;
  blockDataDestroy(pBlock);
}

static void resetOperatorExecDepth(SOperatorInfo* pOperator) {
  if (pOperator == NULL) {
    return;
  }

  pOperator->cost.execDepth = 0;
  for (int32_t i = 0; i < pOperator->numOfDownstream; ++i) {
    resetOperatorExecDepth(pOperator->pDownstream[i]);
  }
}

static int64_t dbgThreadCpuUs(void) { return optrGetThreadCpuUs(); }

int32_t qExecTaskOpt(qTaskInfo_t tinfo, SArray* pResList, uint64_t* useconds, bool* hasMore, SLocalFetch* pLocal,
                     bool processOneBlock) {
  TD_SEAM_RET(qExecTaskOpt, int32_t (*)(qTaskInfo_t, SArray*, uint64_t*, bool*, SLocalFetch*, bool),
              (tinfo, pResList, useconds, hasMore, pLocal, processOneBlock));
  int32_t        code = TSDB_CODE_SUCCESS;
  int32_t        lino = 0;
  SExecTaskInfo* pTaskInfo = (SExecTaskInfo*)tinfo;
  int64_t        threadId = taosGetSelfPthreadId();

  if (pLocal) {
    memcpy(&pTaskInfo->localFetch, pLocal, sizeof(*pLocal));
  }

  taosArrayClear(pResList);

  int64_t curOwner = 0;
  if ((curOwner = atomic_val_compare_exchange_64(&pTaskInfo->owner, 0, threadId)) != 0) {
    qError("%s-%p execTask is now executed by thread:%p", GET_TASKID(pTaskInfo), pTaskInfo, (void*)curOwner);
    pTaskInfo->code = TSDB_CODE_QRY_IN_EXEC;
    return pTaskInfo->code;
  }

  if (pTaskInfo->cost.start == 0) {
    pTaskInfo->cost.start = taosGetTimestampUs();
  }

  if (isTaskKilled(pTaskInfo)) {
    if (pTaskInfo->readerGroupOutput) {
      bool enabled = false;
      (void)qEnableReaderGroupOutput(pTaskInfo, false, &enabled);
    }
    atomic_store_64(&pTaskInfo->owner, 0);
    qDebug("%s already killed, abort", GET_TASKID(pTaskInfo));
    return pTaskInfo->code;
  }

  // error occurs, record the error code and return to client
  int32_t ret = setjmp(pTaskInfo->env);
  if (ret != TSDB_CODE_SUCCESS) {
    pTaskInfo->code = ret;
    resetOperatorExecDepth(pTaskInfo->pRoot);
    if (pTaskInfo->readerGroupOutput) {
      bool enabled = false;
      (void)qEnableReaderGroupOutput(pTaskInfo, false, &enabled);
    }
    qClearStreamFetchRuntime(pTaskInfo->pStreamRuntimeInfo);
    (void)cleanUpUdfs();

    qDebug("%s task abort due to error/cancel occurs, code:%s", GET_TASKID(pTaskInfo), tstrerror(pTaskInfo->code));
    atomic_store_64(&pTaskInfo->owner, 0);

    return pTaskInfo->code;
  }

  qDebug("%s execTask is launched", GET_TASKID(pTaskInfo));

  int64_t      current = 0;
  SSDataBlock* pRes = NULL;
  int64_t      st = taosGetTimestampUs();
  uint64_t     el = 0;
  // Whether this task's root operator hands its output blocks to the consumer by ownership
  // transfer. The plan decides; the executor never infers it. A sink that expects transferred
  // blocks while the plan says COPY (or the reverse) is a protocol violation, not a reason to
  // silently copy.
  bool         transferOut = optrTransfersResult(pTaskInfo->pRoot);
  // The put callback is offered unconditionally: whether a block is handed over is the plan's
  // decision, and the callback is only ever called when that decision is TRANSFER. Making the caller
  // configure it per plan would only duplicate the plan here.
  bool         havePutFn = pLocal != NULL && pLocal->putBlockFp != NULL;
  bool         streamLocalBlock = transferOut && havePutFn;
  // A virtual alignment seed scan publishes one of several internal blocks, and it detaches the
  // published one itself instead of refilling through the generic scan hook.
  bool         directAlignScan = transferOut && isVirtualAlignSeedScan(pTaskInfo->pRoot);
  // Set whenever the loop stops before the operator is actually exhausted. Needed because a
  // transfer round ends with pRes already refilled away, so pRes alone cannot answer "has more".
  bool         brokeEarly = false;
  // Set when the sink takes no more blocks. The remaining work in this iteration (refilling the
  // operator's output field after the handoff) still has to run, so the loop stops after it.
  bool         stopAfterHandoff = false;
  int64_t      dbgWall0 = 0;
  int64_t      dbgCpu0 = 0;

  if (transferOut && !havePutFn) {
    qError("%s root operator %s(%d) transfers its blocks but the caller provided no way to receive them",
           GET_TASKID(pTaskInfo), pTaskInfo->pRoot->name, pTaskInfo->pRoot->operatorType);
    pTaskInfo->code = TSDB_CODE_QRY_BLOCK_HANDOFF_PROTOCOL;
    goto _end;
  }

  static int8_t taskTimeTrace = -1;
  if (taskTimeTrace < 0) {
    taskTimeTrace = getenv("TSDB_TRACE_TASK_TIME") != NULL ? 1 : 0;
  }
  bool traceTime = taskTimeTrace != 0;
  if (traceTime) {
    dbgWall0 = taosGetTimestampUs();
    dbgCpu0 = dbgThreadCpuUs();
  }
  /*
   * Claiming the pending parameter is an atomic take: ownership moves to the operator chain with
   * the call, and a fetch that replaces the slot concurrently either gets the old parameter to
   * destroy or leaves this claim intact -- never both. The slot is empty afterwards, so a later
   * update has nothing stale to free.
   */
  SOperatorParam* pHandedParam = qTakePendingOperatorParam(pTaskInfo);
  if (pHandedParam != NULL) {
    pTaskInfo->paramSet = true;
    code = pTaskInfo->pRoot->fpSet.getNextExtFn(pTaskInfo->pRoot, pHandedParam, &pRes);
  } else {
    code = pTaskInfo->pRoot->fpSet.getNextFn(pTaskInfo->pRoot, &pRes);
  }

  QUERY_CHECK_CODE(code, lino, _end);
  code = blockDataCheck(pRes);
  QUERY_CHECK_CODE(code, lino, _end);

#if defined(BUILD_TEST)
  waitQueryTimeoutTestBarrier(pTaskInfo, pRes);
  int32_t injected = waitJoinFailureTestBarrier(pTaskInfo, pRes);
  if (injected != TSDB_CODE_SUCCESS) {
    T_LONG_JMP(pTaskInfo->env, injected);
  }
#endif

  if (pRes == NULL) {
    st = taosGetTimestampUs();
  }

  int32_t rowsThreshold = pTaskInfo->pSubplan->rowsThreshold;
  if (!pTaskInfo->pSubplan->dynamicRowThreshold || QUERY_EXEC_FETCH_MAX_ROWS <= pTaskInfo->pSubplan->rowsThreshold) {
    rowsThreshold = QUERY_EXEC_FETCH_MAX_ROWS;
  }

  // Bound the round by bytes as well as rows.  The row threshold alone allows an unbounded
  // amount of data to be materialized into pResultBlockList when values are large (4096 rows
  // of a 16MB BLOB is 64GB), which is what made a select * over many large BLOBs consume
  // tens of GB.  A round always returns at least one block, so the overshoot is one block.
  int64_t bytesThreshold = QUERY_EXEC_FETCH_MAX_BYTES;
  int64_t currentBytes = 0;

  int32_t blockIndex = 0;
  while (pRes != NULL) {
    SSDataBlock* p = NULL;
    bool         isEog = pTaskInfo->readerGroupOutput && qIsMultiGroupEogBlock(pRes);
    QUERY_CHECK_CONDITION(pRes->info.rows > 0 || isEog, code, lino, _end, TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR);
    bool replace = processOneBlock;
    if (blockIndex < taosArrayGetSize(pTaskInfo->pResultBlockList)) {
      SSDataBlock* cached = taosArrayGetP(pTaskInfo->pResultBlockList, blockIndex);
      replace = replace || isEog || qIsMultiGroupEogBlock(cached);
    }
    if (transferOut) {
      // The operator transfers ownership of this block to us. Hand the very same pointer to the
      // sink -- copying would defeat the purpose -- and immediately have the operator put a fresh
      // block in its output field, so the next getNext never writes into memory the consumer still
      // reads.
#ifdef BUILD_TEST
      // A copy would have materialized anything the block borrowed. A handoff does not, so the
      // block has to be readable on its own. Test builds check that here rather than trusting every
      // producer: a violation is a producer bug, and it is invisible once the block is in flight.
      {
        int32_t selfCode = blockDataAssertSelfContained(pRes);
        if (selfCode != TSDB_CODE_SUCCESS) {
          qError("%s root operator %s(%d) handed over a block that is not self-contained", GET_TASKID(pTaskInfo),
                 pTaskInfo->pRoot->name, pTaskInfo->pRoot->operatorType);
          code = selfCode;
          QUERY_CHECK_CODE(code, lino, _end);
        }
      }
#endif
      p = pRes;
    } else if (blockIndex >= taosArrayGetSize(pTaskInfo->pResultBlockList)) {
      SSDataBlock* p1 = NULL;
      code = isEog ? createDataBlock(&p1) : createOneDataBlock(pRes, true, &p1);
      if (code == TSDB_CODE_SUCCESS && isEog) p1->info = pRes->info;
      QUERY_CHECK_CODE(code, lino, _end);

      void* tmp = taosArrayPush(pTaskInfo->pResultBlockList, &p1);
      if (tmp == NULL) blockDataDestroy(p1);
      QUERY_CHECK_NULL(tmp, code, lino, _end, terrno);
      p = p1;
    } else if (replace) {
      SSDataBlock** tmp = taosArrayGet(pTaskInfo->pResultBlockList, blockIndex);
      if (tmp) {
        blockDataDestroy(*tmp);
        *tmp = NULL;
      }
      SSDataBlock* p1 = NULL;
      code = isEog ? createDataBlock(&p1) : createOneDataBlock(pRes, true, &p1);
      if (code == TSDB_CODE_SUCCESS && isEog) p1->info = pRes->info;
      QUERY_CHECK_CODE(code, lino, _end);

      *tmp = p1;
      p = p1;
    } else {
      SSDataBlock** ppCachedBlock = taosArrayGet(pTaskInfo->pResultBlockList, blockIndex);
      QUERY_CHECK_NULL(ppCachedBlock, code, lino, _end, terrno);

      if (*ppCachedBlock == NULL) {
        code = createOneDataBlock(pRes, true, ppCachedBlock);
        QUERY_CHECK_CODE(code, lino, _end);
      } else {
        code = copyDataBlock(*ppCachedBlock, pRes);
        QUERY_CHECK_CODE(code, lino, _end);
      }
      p = *ppCachedBlock;
    }

    blockIndex += 1;

    current += p->info.rows;
    size_t blockBytes = blockDataGetSize(p);
    if (blockBytes == SIZE_MAX) {
      code = terrno != TSDB_CODE_SUCCESS ? terrno : TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
      lino = __LINE__;
      goto _end;
    }
    if (blockBytes >= (size_t)bytesThreshold) {
      currentBytes = bytesThreshold;
    } else {
      int64_t delta = (int64_t)blockBytes;
      currentBytes = currentBytes >= bytesThreshold - delta ? bytesThreshold : currentBytes + delta;
    }
    QUERY_CHECK_CONDITION((p->info.rows > 0 || isEog), code, lino, _end, TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR);

    if (transferOut) {
      // Capture the capacity before the block can change hands: afterwards the block belongs to
      // the consumer (or has already come back to the pool) and the refill hook may not read it
      // to size its replacement.
      pTaskInfo->pRoot->handoffCapacity = (int32_t)p->info.capacity;
      pTaskInfo->pRoot->numBlockHandoffs++;
    }

    if (directAlignScan) {
      code = detachVirtualAlignScanBlock(pTaskInfo->pRoot, p);
      QUERY_CHECK_CODE(code, lino, _end);
    }

    if (streamLocalBlock) {
      bool    continueExec = true;
      int64_t putWall0 = 0;
      int64_t putCpu0 = 0;
      if (traceTime) {
        putWall0 = taosGetTimestampUs();
        putCpu0 = dbgThreadCpuUs();
      }
      code = pLocal->putBlockFp(pLocal->putBlockParam, p, &continueExec);
      if (traceTime) {
        pTaskInfo->dbgPutWallUs += taosGetTimestampUs() - putWall0;
        pTaskInfo->dbgPutCpuUs += dbgThreadCpuUs() - putCpu0;
      }

      if (TSDB_CODE_SUCCESS == code && !continueExec) {
        pLocal->continueExec = false;
        brokeEarly = true;
        stopAfterHandoff = true;
      }
    } else {
      void* tmp = taosArrayPush(pResList, &p);
      if (!tmp && directAlignScan) blockDataDestroy(p);
      QUERY_CHECK_NULL(tmp, code, lino, _end, terrno);
    }

    // The refill happens here, right after the handoff, and only here: the producer must never
    // touch the block again, and the next getNext must write into a different object. Doing it
    // between rounds instead would need a first-round/last-round special case and would be wrong
    // for both processOneBlock and backpressure breaks (the operator is still holding a pointer to
    // a block the consumer already owns). A failed put still returns its direct block to the
    // producer's pool, so the operator reference has to be released/refilled before the error
    // propagates as well; otherwise teardown destroys a block the pool still owns.
    if (transferOut) {
      // The virtual alignment seed scan was already refilled by detachVirtualAlignScanBlock()
      // above -- that call is its refill, and it has to run before the handoff because it clones
      // the block it rotates away.
      int32_t refillCode = TSDB_CODE_SUCCESS;
      if (!directAlignScan) {
        int64_t refillWall0 = 0;
        int64_t refillCpu0 = 0;
        if (traceTime) {
          refillWall0 = taosGetTimestampUs();
          refillCpu0 = dbgThreadCpuUs();
        }
        refillCode = pTaskInfo->pRoot->fpSet.refillResultFn(pTaskInfo->pRoot, p);
        if (traceTime) {
          pTaskInfo->dbgRefillWallUs += taosGetTimestampUs() - refillWall0;
          pTaskInfo->dbgRefillCpuUs += dbgThreadCpuUs() - refillCpu0;
        }
      }
      if (refillCode != TSDB_CODE_SUCCESS) {
        qError("%s root operator %s(%d) failed to refill its result block, code:%x - %s", GET_TASKID(pTaskInfo),
               pTaskInfo->pRoot->name, pTaskInfo->pRoot->operatorType, refillCode, tstrerror(refillCode));
        if (TSDB_CODE_SUCCESS == code) {
          code = refillCode;
        }
      }
      pRes = NULL;
    }

    QUERY_CHECK_CODE(code, lino, _end);

    // The sink refused more data, but the block it refused was already handed over, so the
    // break has to wait until after the refill above. Stopping first would leave the operator
    // pointing at a block the consumer owns, and the next round would overwrite live rows and
    // hand the same pointer out a second time.
    if (stopAfterHandoff) {
      break;
    }

    // Bound control-only responses independently of DATA row thresholds.
    if (processOneBlock ||
        (!streamLocalBlock && (current >= rowsThreshold || currentBytes >= bytesThreshold ||
                               (pTaskInfo->readerGroupOutput && blockIndex >= QUERY_EXEC_FETCH_MAX_EVENTS)))) {
      brokeEarly = true;
      break;
    }

    code = pTaskInfo->pRoot->fpSet.getNextFn(pTaskInfo->pRoot, &pRes);
    QUERY_CHECK_CODE(code, lino, _end);
    code = blockDataCheck(pRes);
    QUERY_CHECK_CODE(code, lino, _end);
  }

  if (pTaskInfo->pSubplan->dynamicRowThreshold && !streamLocalBlock) {
    pTaskInfo->pSubplan->rowsThreshold -= current;
  }

  // A transfer round ends with pRes already refilled away, so the pointer alone can no longer
  // answer "does the operator have more?". The loop condition is only false when getNext really
  // reported exhaustion; a break out of the middle of a round always means more work remains.
  *hasMore = (pRes != NULL) || brokeEarly;
  el = (taosGetTimestampUs() - st);

  pTaskInfo->cost.elapsedTime += el;
  if (NULL == pRes) {
    *useconds = pTaskInfo->cost.elapsedTime;
  }

_end:
  (void)cleanUpUdfs();

  if (traceTime && dbgWall0 > 0) {
    int64_t dbgNow = taosGetTimestampUs();
    pTaskInfo->dbgRounds++;
    pTaskInfo->dbgWallUs += dbgNow - dbgWall0;
    pTaskInfo->dbgCpuUs += dbgThreadCpuUs() - dbgCpu0;
    if (pTaskInfo->dbgFirstUs == 0) {
      pTaskInfo->dbgFirstUs = dbgWall0;
    }
    pTaskInfo->dbgLastUs = dbgNow;
    pTaskInfo->dbgBlocks += blockIndex;
  }

  uint64_t total = pTaskInfo->pRoot->resultInfo.totalRows;
  qDebug("%s task suspended, %" PRId64 " rows in %d blocks returned, total:%" PRId64 " rows, in sinkNode:%d, elapsed:%.2f ms",
         GET_TASKID(pTaskInfo), current, (int32_t)taosArrayGetSize(pResList), total, 0, el / 1000.0);

  if (code && pTaskInfo->readerGroupOutput) {
    bool enabled = false;
    (void)qEnableReaderGroupOutput(pTaskInfo, false, &enabled);
  }
  atomic_store_64(&pTaskInfo->owner, 0);
  if (code) {
    pTaskInfo->code = code;
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }

  return pTaskInfo->code;
}

void qCleanExecTaskBlockBuf(qTaskInfo_t tinfo) {
  SExecTaskInfo* pTaskInfo = (SExecTaskInfo*)tinfo;
  SArray*        pList = pTaskInfo->pResultBlockList;
  size_t         num = taosArrayGetSize(pList);
  for (int32_t i = 0; i < num; ++i) {
    SSDataBlock** p = taosArrayGet(pTaskInfo->pResultBlockList, i);
    if (p) {
      blockDataDestroy(*p);
    }
  }

  taosArrayClear(pTaskInfo->pResultBlockList);
}

int32_t qDetachExecTaskResultBlock(qTaskInfo_t tinfo, SSDataBlock* pBlock, int32_t* pBlockIndex) {
  if (NULL == tinfo || NULL == pBlock || NULL == pBlockIndex) {
    return TSDB_CODE_INVALID_PARA;
  }

  SExecTaskInfo* pTaskInfo = tinfo;
  *pBlockIndex = -1;
  int32_t        numOfBlocks = taosArrayGetSize(pTaskInfo->pResultBlockList);
  for (int32_t i = 0; i < numOfBlocks; ++i) {
    SSDataBlock** ppBlock = taosArrayGet(pTaskInfo->pResultBlockList, i);
    if (NULL != ppBlock && *ppBlock == pBlock) {
      *ppBlock = NULL;
      *pBlockIndex = i;
      return TSDB_CODE_SUCCESS;
    }
  }

  return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
}

int32_t qRestoreExecTaskResultBlock(qTaskInfo_t tinfo, int32_t blockIndex, SSDataBlock* pBlock) {
  if (NULL == tinfo || NULL == pBlock || blockIndex < 0) {
    return TSDB_CODE_INVALID_PARA;
  }

  SExecTaskInfo* pTaskInfo = tinfo;
  if (blockIndex >= taosArrayGetSize(pTaskInfo->pResultBlockList)) {
    return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  }

  SSDataBlock** ppBlock = taosArrayGet(pTaskInfo->pResultBlockList, blockIndex);
  if (NULL == ppBlock) {
    return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  }

  if (NULL != *ppBlock) {
    // A later local fetch has already allocated a replacement for this cache
    // slot. The detached block has been fully consumed, so it must not replace
    // the newer reusable block when its lease is recycled.
    blockDataDestroy(pBlock);
    return TSDB_CODE_SUCCESS;
  }

  *ppBlock = pBlock;
  return TSDB_CODE_SUCCESS;
}

int32_t qExecTask(qTaskInfo_t tinfo, SSDataBlock** pRes, uint64_t* useconds) {
  SExecTaskInfo* pTaskInfo = (SExecTaskInfo*)tinfo;
  int64_t        threadId = taosGetSelfPthreadId();
  int64_t        curOwner = 0;

  *pRes = NULL;

  // todo extract method
  taosRLockLatch(&pTaskInfo->lock);
  bool isKilled = isTaskKilled(pTaskInfo);
  if (isKilled) {
    qDebug("%s already killed, abort", GET_TASKID(pTaskInfo));

    taosRUnLockLatch(&pTaskInfo->lock);
    return pTaskInfo->code;
  }

  // Same atomic claim as streamExecuteTask: keep one executor from being driven
  // by two threads at once. A loser reports the busy code only to its caller:
  // writing it into the shared task state would make the owner's successful
  // execution return QRY_IN_EXEC (its final `return pTaskInfo->code`).
  if ((curOwner = atomic_val_compare_exchange_64(&pTaskInfo->owner, 0, threadId)) != 0) {
    qError("%s-%p execTask is now executed by thread:%p", GET_TASKID(pTaskInfo), pTaskInfo, (void*)curOwner);

    taosRUnLockLatch(&pTaskInfo->lock);
    return TSDB_CODE_QRY_IN_EXEC;
  }
  taosRUnLockLatch(&pTaskInfo->lock);

  if (pTaskInfo->cost.start == 0) {
    pTaskInfo->cost.start = taosGetTimestampUs();
  }

  // error occurs, record the error code and return to client
  int32_t ret = setjmp(pTaskInfo->env);
  if (ret != TSDB_CODE_SUCCESS) {
    pTaskInfo->code = ret;
    resetOperatorExecDepth(pTaskInfo->pRoot);
    qClearStreamFetchRuntime(pTaskInfo->pStreamRuntimeInfo);
    (void)cleanUpUdfs();
    qDebug("%s task abort due to error/cancel occurs, code:%s", GET_TASKID(pTaskInfo), tstrerror(pTaskInfo->code));
    atomic_store_64(&pTaskInfo->owner, 0);
    return pTaskInfo->code;
  }

  qDebug("%s execTask is launched", GET_TASKID(pTaskInfo));

  int64_t st = taosGetTimestampUs();
  int32_t code = TSDB_CODE_SUCCESS;
  /* Atomic claim; see qExecTaskOpt. */
  SOperatorParam* pHandedParam = qTakePendingOperatorParam(pTaskInfo);
  if (pHandedParam != NULL) {
    pTaskInfo->paramSet = true;
    code = pTaskInfo->pRoot->fpSet.getNextExtFn(pTaskInfo->pRoot, pHandedParam, pRes);
  } else {
    code = pTaskInfo->pRoot->fpSet.getNextFn(pTaskInfo->pRoot, pRes);
  }
  if (code) {
    pTaskInfo->code = code;
    qError("%s failed at line %d, code:%s %s", __func__, __LINE__, tstrerror(code), GET_TASKID(pTaskInfo));
  }

  code = blockDataCheck(*pRes);
  if (code) {
    pTaskInfo->code = code;
    qError("%s failed at line %d, code:%s %s", __func__, __LINE__, tstrerror(code), GET_TASKID(pTaskInfo));
  }

  uint64_t el = (taosGetTimestampUs() - st);

  pTaskInfo->cost.elapsedTime += el;
  if (NULL == *pRes) {
    *useconds = pTaskInfo->cost.elapsedTime;
  }

  (void)cleanUpUdfs();

  int32_t  current = (*pRes != NULL) ? (*pRes)->info.rows : 0;
  uint64_t total = pTaskInfo->pRoot->resultInfo.totalRows;

  qDebug("%s task suspended, %d rows returned, total:%" PRId64 " rows, in sinkNode:%d, elapsed:%.2f ms",
         GET_TASKID(pTaskInfo), current, total, 0, el / 1000.0);

  atomic_store_64(&pTaskInfo->owner, 0);
  return pTaskInfo->code;
}

int32_t qAppendTaskStopInfo(SExecTaskInfo* pTaskInfo, SExchangeOpStopInfo* pInfo) {
  taosWLockLatch(&pTaskInfo->stopInfo.lock);
  void* tmp = taosArrayPush(pTaskInfo->stopInfo.pStopInfo, pInfo);
  taosWUnLockLatch(&pTaskInfo->stopInfo.lock);

  if (!tmp) {
    qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(terrno));
    return terrno;
  }
  return TSDB_CODE_SUCCESS;
}

int32_t stopInfoComp(void const* lp, void const* rp) {
  SExchangeOpStopInfo* key = (SExchangeOpStopInfo*)lp;
  SExchangeOpStopInfo* pInfo = (SExchangeOpStopInfo*)rp;

  if (key->refId < pInfo->refId) {
    return -1;
  } else if (key->refId > pInfo->refId) {
    return 1;
  }

  return 0;
}

void qRemoveTaskStopInfo(SExecTaskInfo* pTaskInfo, SExchangeOpStopInfo* pInfo) {
  taosWLockLatch(&pTaskInfo->stopInfo.lock);
  int32_t idx = taosArraySearchIdx(pTaskInfo->stopInfo.pStopInfo, pInfo, stopInfoComp, TD_EQ);
  if (idx >= 0) {
    taosArrayRemove(pTaskInfo->stopInfo.pStopInfo, idx);
  }
  taosWUnLockLatch(&pTaskInfo->stopInfo.lock);
}

static void qStopTaskOperators(SExecTaskInfo* pTaskInfo, int32_t stopCode) {
  if (pTaskInfo->pSubJobCtx) {
    pTaskInfo->pSubJobCtx->code = pTaskInfo->code;
    int32_t code = tsem_post(&pTaskInfo->pSubJobCtx->ready);
  }
  
  taosWLockLatch(&pTaskInfo->stopInfo.lock);

  int32_t num = taosArrayGetSize(pTaskInfo->stopInfo.pStopInfo);
  for (int32_t i = 0; i < num; ++i) {
    SExchangeOpStopInfo* pStop = taosArrayGet(pTaskInfo->stopInfo.pStopInfo, i);
    if (!pStop) {
      qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(terrno));
      continue;
    }
    SExchangeInfo* pExchangeInfo = taosAcquireRef(fetchObjRefPool, pStop->refId);
    if (pExchangeInfo) {
      if (IS_STREAM_MODE(pTaskInfo)) {
        atomic_store_32(&pExchangeInfo->streamFetchStopCode, stopCode);
      }
      int32_t code = tsem_post(&pExchangeInfo->ready);
      if (code != TSDB_CODE_SUCCESS) {
        qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(code));
      } else {
        qDebug("post to exchange %" PRId64 " to stop", pStop->refId);
      }
      code = taosReleaseRef(fetchObjRefPool, pStop->refId);
      if (code != TSDB_CODE_SUCCESS) {
        qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(code));
      }
    }
  }

  taosWUnLockLatch(&pTaskInfo->stopInfo.lock);
}

int32_t qAsyncKillTask(qTaskInfo_t qinfo, int32_t rspCode) {
  SExecTaskInfo* pTaskInfo = (SExecTaskInfo*)qinfo;
  if (pTaskInfo == NULL) {
    return TSDB_CODE_QRY_INVALID_QHANDLE;
  }

  qDebug("%s execTask async killed", GET_TASKID(pTaskInfo));

  setTaskKilled(pTaskInfo, rspCode);
  qStopTaskOperators(pTaskInfo, rspCode);

  return TSDB_CODE_SUCCESS;
}

int32_t qKillTask(qTaskInfo_t tinfo, int32_t rspCode, int64_t waitDuration) {
  int64_t        st = taosGetTimestampMs();
  SExecTaskInfo* pTaskInfo = (SExecTaskInfo*)tinfo;
  if (pTaskInfo == NULL) {
    return TSDB_CODE_QRY_INVALID_QHANDLE;
  }

  if (waitDuration > 0) {
    qDebug("%s sync killed execTask, and waiting for at most %.2fs", GET_TASKID(pTaskInfo), waitDuration / 1000.0);
  } else {
    qDebug("%s async killed execTask", GET_TASKID(pTaskInfo));
  }

  setTaskKilled(pTaskInfo, TSDB_CODE_TSC_QUERY_KILLED);

  if (waitDuration > 0) {
    while (1) {
      taosWLockLatch(&pTaskInfo->lock);
      if (qTaskIsExecuting(pTaskInfo)) {  // let's wait for 100 ms and try again
        taosWUnLockLatch(&pTaskInfo->lock);

        taosMsleep(200);

        int64_t d = taosGetTimestampMs() - st;
        if (d >= waitDuration && waitDuration >= 0) {
          qWarn("%s waiting more than %.2fs, not wait anymore", GET_TASKID(pTaskInfo), waitDuration / 1000.0);
          return TSDB_CODE_SUCCESS;
        }
      } else {  // not running now
        pTaskInfo->code = rspCode;
        taosWUnLockLatch(&pTaskInfo->lock);
        return TSDB_CODE_SUCCESS;
      }
    }
  }

  int64_t et = taosGetTimestampMs() - st;
  if (et < waitDuration) {
    qInfo("%s  waiting %.2fs for executor stopping", GET_TASKID(pTaskInfo), et / 1000.0);
    return TSDB_CODE_SUCCESS;
  }
  return TSDB_CODE_SUCCESS;
}

bool qTaskIsExecuting(qTaskInfo_t qinfo) {
  SExecTaskInfo* pTaskInfo = (SExecTaskInfo*)qinfo;
  if (NULL == pTaskInfo) {
    return false;
  }

  return 0 != atomic_load_64(&pTaskInfo->owner);
}

bool qIsOperatorParamPending(qTaskInfo_t qinfo) {
  SExecTaskInfo* pTaskInfo = (SExecTaskInfo*)qinfo;
  if (NULL == pTaskInfo) {
    return false;
  }

  /* Pending is exactly "the slot still holds a parameter": the atomic claim empties it as it
   * hands ownership over, and an update installs the next one. */
  return 0 != atomic_load_64((int64_t volatile*)&pTaskInfo->pOpParam);
}

int32_t qWaitTaskIdle(qTaskInfo_t qinfo, int64_t waitDurationMs) {
  SExecTaskInfo* pTaskInfo = (SExecTaskInfo*)qinfo;
  if (NULL == pTaskInfo || waitDurationMs < 0) {
    return TSDB_CODE_INVALID_PARA;
  }

  int64_t start = taosGetTimestampMs();
  while (qTaskIsExecuting(pTaskInfo)) {
    int64_t elapsed = taosGetTimestampMs() - start;
    if (elapsed >= waitDurationMs) {
      qWarn("%s executor did not stop within %.2fs", GET_TASKID(pTaskInfo), waitDurationMs / 1000.0);
      return TSDB_CODE_TIMEOUT_ERROR;
    }
    int64_t remaining = waitDurationMs - elapsed;
    taosMsleep((int32_t)TMIN(remaining, 20));
  }
  return TSDB_CODE_SUCCESS;
}

static void printTaskExecCostInLog(SExecTaskInfo* pTaskInfo) {
  STaskCostInfo* pSummary = &pTaskInfo->cost;
  int64_t        idleTime = pSummary->start - pSummary->created;

  SFileBlockLoadRecorder* pRecorder = pSummary->pRecoder;
  if (pRecorder != NULL && getenv("TSDB_TRACE_TASK_TIME") != NULL) {
    qDebug("scan-blocks task:0x%" PRIx64 ", total:%" PRId64 ", dataLoad:%" PRId64 ", smaLoad:%" PRId64
          ", skip:%" PRIu64 ", filterOut:%" PRIu64 ", checkRows:%" PRIu64,
          pTaskInfo->id.taskId, pRecorder->totalBlocks, pRecorder->fileLoadBlocks, pRecorder->smaLoadBlocks,
          pRecorder->skipBlocks, pRecorder->filterOutBlocks, pRecorder->checkRows);
  }
  if (pSummary->pRecoder != NULL) {
    qDebug(
        "%s :cost summary: idle:%.2f ms, elapsed time:%.2f ms, extract tableList:%.2f ms, "
        "createGroupIdMap:%.2f ms, total blocks:%" PRId64
        ",load block SMA:%" PRId64 ", load data block:%" PRId64 ", check rows:%" PRId64,
        GET_TASKID(pTaskInfo), idleTime / 1000.0, pSummary->elapsedTime / 1000.0,
        pSummary->extractListTime, pSummary->groupIdMapTime, pRecorder->totalBlocks,
        pRecorder->smaLoadBlocks, pRecorder->fileLoadBlocks, pRecorder->checkRows);
  } else {
    qDebug("%s :cost summary: idle in queue:%.2f ms, elapsed time:%.2f ms", GET_TASKID(pTaskInfo), idleTime / 1000.0,
           pSummary->elapsedTime / 1000.0);
  }
}


static void qDumpOperatorRows(const SOperatorInfo* pOperator, const char* taskId, int32_t depth) {
  if (pOperator == NULL || depth > 32) {
    return;
  }
  qDebug("%s operator rows, depth:%d, type:%d, name:%s, rows:%" PRId64, taskId, depth,
        (int32_t)pOperator->operatorType, pOperator->name == NULL ? "" : pOperator->name,
        pOperator->resultInfo.totalRows);
  for (int32_t i = 0; i < pOperator->numOfDownstream; ++i) {
    qDumpOperatorRows(pOperator->pDownstream[i], taskId, depth + 1);
  }
}

void qDestroyTask(qTaskInfo_t qTaskHandle) {
  TD_SEAM_VOID(qDestroyTask, void (*)(qTaskInfo_t), (qTaskHandle));
  SExecTaskInfo* pTaskInfo = (SExecTaskInfo*)qTaskHandle;
  if (pTaskInfo == NULL) {
    return;
  }

  if (pTaskInfo->pRoot != NULL) {
    qDebug("%s execTask completed, numOfRows:%" PRId64, GET_TASKID(pTaskInfo), pTaskInfo->pRoot->resultInfo.totalRows);
    qDumpOperatorRows(pTaskInfo->pRoot, GET_TASKID(pTaskInfo), 0);
  } else {
    qDebug("%s execTask completed", GET_TASKID(pTaskInfo));
  }

  if (getenv("TSDB_TRACE_TASK_TIME") != NULL) {
    qDebug("task-time task:%p root:%d, blocks:%" PRId64 ", rounds:%" PRId64
          ", wall:%.3fs, cpu:%.3fs, putWall:%.3fs, putCpu:%.3fs, refillWall:%.3fs, refillCpu:%.3fs"
          ", first:%" PRId64 ", last:%" PRId64,
          pTaskInfo, pTaskInfo->pRoot == NULL ? -1 : (int)pTaskInfo->pRoot->operatorType,
          pTaskInfo->dbgBlocks, pTaskInfo->dbgRounds, pTaskInfo->dbgWallUs / 1e6,
          pTaskInfo->dbgCpuUs / 1e6, pTaskInfo->dbgPutWallUs / 1e6, pTaskInfo->dbgPutCpuUs / 1e6,
          pTaskInfo->dbgRefillWallUs / 1e6, pTaskInfo->dbgRefillCpuUs / 1e6,
          pTaskInfo->dbgFirstUs, pTaskInfo->dbgLastUs);
  }

  printTaskExecCostInLog(pTaskInfo);  // print the query cost summary
  doDestroyTask(pTaskInfo);
}

static bool qAddTaskMemorySize(int64_t *pTotal, int64_t bytes) {
  if (bytes < 0 || *pTotal > INT64_MAX - bytes) return false;
  *pTotal += bytes;
  return true;
}

static bool qAddTaskAllocation(int64_t *pTotal, const void *pMemory) {
  return pMemory == NULL || qAddTaskMemorySize(pTotal, taosMemSize((void *)pMemory));
}

static bool qGetOperatorMemorySize(const SOperatorInfo *pOperator, int64_t *pTotal, const char *taskId) {
  if (pOperator == NULL) return true;
  if (pOperator->numOfRealDownstream > 0 && pOperator->pDownstream == NULL) return false;
  int64_t operatorStart = *pTotal;
  if (!qAddTaskAllocation(pTotal, pOperator) || !qAddTaskAllocation(pTotal, pOperator->info) ||
      !qAddTaskAllocation(pTotal, pOperator->pDownstream) ||
      !qAddTaskAllocation(pTotal, pOperator->pOperatorGetParam) ||
      !qAddTaskAllocation(pTotal, pOperator->pOperatorNotifyParam) ||
      !qAddTaskAllocation(pTotal, pOperator->pDownstreamGetParams) ||
      !qAddTaskAllocation(pTotal, pOperator->pDownstreamNotifyParams) ||
      !qAddTaskAllocation(pTotal, pOperator->exprSupp.pExprInfo) ||
      !qAddTaskAllocation(pTotal, pOperator->exprSupp.pCtx) ||
      !qAddTaskAllocation(pTotal, pOperator->exprSupp.rowEntryInfoOffset) ||
      !qAddTaskAllocation(pTotal, pOperator->exprSupp.pFilterInfo)) {
    return false;
  }
  int64_t downstreamStart = *pTotal;
  for (int32_t i = 0; i < pOperator->numOfRealDownstream; ++i) {
    if (!qGetOperatorMemorySize(pOperator->pDownstream[i], pTotal, taskId)) return false;
  }
  qDebug("%s operator memory estimate: name=%s type=%u self_bytes=%" PRId64 " subtree_bytes=%" PRId64,
         taskId != NULL ? taskId : "unknown", pOperator->name != NULL ? pOperator->name : "unknown",
         pOperator->operatorType, downstreamStart - operatorStart, *pTotal - operatorStart);
  return true;
}

int32_t qGetTaskMemorySize(qTaskInfo_t tinfo, int64_t *pBytes) {
  if (tinfo == NULL || pBytes == NULL) return TSDB_CODE_INVALID_PARA;

  const SExecTaskInfo *pTaskInfo = (const SExecTaskInfo *)tinfo;
  int64_t              total = 0;
  if (!qAddTaskAllocation(&total, pTaskInfo) || !qAddTaskAllocation(&total, pTaskInfo->sql) ||
      (pTaskInfo->pSubplan != NULL && !qAddTaskMemorySize(&total, sizeof(*pTaskInfo->pSubplan))) ||
      !qAddTaskAllocation(&total, pTaskInfo->schemaInfos) ||
      !qAddTaskAllocation(&total, pTaskInfo->pResultBlockList) ||
      !qAddTaskAllocation(&total, pTaskInfo->stopInfo.pStopInfo) ||
      !qAddTaskAllocation(&total, pTaskInfo->pOpParam) ||
      (pTaskInfo->ownStreamRtInfo && !qAddTaskAllocation(&total, pTaskInfo->pStreamRuntimeInfo)) ||
      !qAddTaskAllocation(&total, pTaskInfo->pSubJobCtx) ||
      !qGetOperatorMemorySize(pTaskInfo->pRoot, &total, pTaskInfo->id.str)) {
    qError("%s failed to estimate task memory", GET_TASKID(pTaskInfo));
    return TSDB_CODE_OUT_OF_MEMORY;
  }

  if (pTaskInfo->pResultBlockList != NULL) {
    for (size_t i = 0; i < TARRAY_SIZE(pTaskInfo->pResultBlockList); ++i) {
      SSDataBlock *pBlock = *(SSDataBlock **)TARRAY_GET_ELEM(pTaskInfo->pResultBlockList, i);
      size_t blockBytes = pBlock == NULL ? 0 : blockDataGetMemorySize(pBlock);
      if (blockBytes > INT64_MAX || !qAddTaskMemorySize(&total, (int64_t)blockBytes)) {
        return TSDB_CODE_OUT_OF_MEMORY;
      }
    }
  }
  *pBytes = total;
  qDebug("%s executor memory estimate: %" PRId64 " bytes", GET_TASKID(pTaskInfo), total);
  return TSDB_CODE_SUCCESS;
}

int32_t qGetExplainExecInfo(qTaskInfo_t tinfo, SArray* pExecInfoList) {
  SExecTaskInfo* pTaskInfo = (SExecTaskInfo*)tinfo;
  return getOperatorExplainExecInfo(pTaskInfo->pRoot, pExecInfoList);
}

static int32_t qCollectParaExplainOrdinals(SOperatorInfo* pOperator, SArray* pOrdinals) {
  if (pOperator == NULL || pOrdinals == NULL) return TSDB_CODE_INVALID_PARA;
  int32_t ordinal = pOperator->pPhyNode != NULL ? ((SPhysiNode*)pOperator->pPhyNode)->paraPlan.operatorIdentity.ordinal : 0;
  if (taosArrayPush(pOrdinals, &ordinal) == NULL) return terrno;
  for (int32_t i = 0; i < pOperator->numOfDownstream; ++i) {
    int32_t code = qCollectParaExplainOrdinals(pOperator->pDownstream[i], pOrdinals);
    if (code != TSDB_CODE_SUCCESS) return code;
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t qCollectParaExplainOperatorTypes(SOperatorInfo* pOperator, SArray* pTypes) {
  if (pOperator == NULL || pTypes == NULL) return TSDB_CODE_INVALID_PARA;
  int32_t operatorType = pOperator->operatorType;
  if (taosArrayPush(pTypes, &operatorType) == NULL) return terrno;
  for (int32_t i = 0; i < pOperator->numOfDownstream; ++i) {
    int32_t code = qCollectParaExplainOperatorTypes(pOperator->pDownstream[i], pTypes);
    if (code != TSDB_CODE_SUCCESS) return code;
  }
  return TSDB_CODE_SUCCESS;
}

static void qFreeExplainExecItem(void* param) {
  SExplainExecInfo* pInfo = param;
  taosMemoryFree(pInfo->verboseInfo);
}

int32_t qGetParaExplainExecInfo(qTaskInfo_t tinfo, SArray* pExecInfoList) {
  SExecTaskInfo* pTaskInfo = (SExecTaskInfo*)tinfo;
  if (pTaskInfo == NULL || pTaskInfo->pRoot == NULL || pExecInfoList == NULL) return TSDB_CODE_INVALID_PARA;
  SArray* exec = taosArrayInit(4, sizeof(SExplainExecInfo));
  SArray* ordinals = taosArrayInit(4, sizeof(int32_t));
  SArray* operatorTypes = taosArrayInit(4, sizeof(int32_t));
  if (exec == NULL || ordinals == NULL || operatorTypes == NULL) {
    taosArrayDestroyEx(exec, qFreeExplainExecItem);
    taosArrayDestroy(ordinals);
    taosArrayDestroy(operatorTypes);
    return terrno;
  }
  int32_t code = getOperatorExplainExecInfo(pTaskInfo->pRoot, exec);
  if (code == TSDB_CODE_SUCCESS) code = qCollectParaExplainOrdinals(pTaskInfo->pRoot, ordinals);
  if (code == TSDB_CODE_SUCCESS) code = qCollectParaExplainOperatorTypes(pTaskInfo->pRoot, operatorTypes);
  if (code == TSDB_CODE_SUCCESS && (taosArrayGetSize(exec) != taosArrayGetSize(ordinals) ||
                                    taosArrayGetSize(exec) != taosArrayGetSize(operatorTypes))) {
    qError("%s explain collection size mismatch, exec:%d, ordinals:%d, types:%d", __func__,
           (int32_t)taosArrayGetSize(exec), (int32_t)taosArrayGetSize(ordinals), (int32_t)taosArrayGetSize(operatorTypes));
    code = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  }
  for (int32_t i = 0; code == TSDB_CODE_SUCCESS && i < (int32_t)taosArrayGetSize(exec); ++i) {
    SExplainExecInfo* source = taosArrayGet(exec, i);
    int32_t* ordinal = taosArrayGet(ordinals, i);
    int32_t* operatorType = taosArrayGet(operatorTypes, i);
    const SParaExecDesc* pParaDesc = pTaskInfo->pSubplan == NULL ? NULL : &pTaskInfo->pSubplan->para;
    SExplainParaExecInfo info = {.taskId = pTaskInfo->id.taskId,
                                 .paraId = pTaskInfo->paraId,
                                 .paraGeneration = pTaskInfo->paraGeneration,
                                 .operatorOrdinal = ordinal == NULL ? 0 : *ordinal,
                                 .operatorType = operatorType == NULL ? 0 : *operatorType,
                                 .inputShardId = pTaskInfo->inputShardId,
                                 .inputRange = pTaskInfo->paraRange,
                                 .durationDimension = pParaDesc != NULL && pParaDesc->durationDimension,
                                 .fileSetDimension = pParaDesc != NULL && pParaDesc->fileSetDimension};
    info.execInfo = *source;
    info.execInfo.verboseInfo = NULL;
    if (source->verboseLen > 0) {
      if (NULL == source->verboseInfo) {
        code = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
      } else {
        info.execInfo.verboseInfo = taosMemoryMalloc(source->verboseLen);
        if (NULL == info.execInfo.verboseInfo) {
          code = terrno;
        } else {
          TAOS_MEMCPY(info.execInfo.verboseInfo, source->verboseInfo, source->verboseLen);
        }
      }
    }
    if (TSDB_CODE_SUCCESS == code && NULL == taosArrayPush(pExecInfoList, &info)) {
      code = terrno;
    }
    if (TSDB_CODE_SUCCESS != code) {
      taosMemoryFree(info.execInfo.verboseInfo);
      break;
    }
  }
  taosArrayDestroyEx(exec, qFreeExplainExecItem);
  taosArrayDestroy(ordinals);
  taosArrayDestroy(operatorTypes);
  return code;
}

void qExtractTmqScanner(qTaskInfo_t tinfo, void** scanner) {
  SExecTaskInfo* pTaskInfo = (SExecTaskInfo*)tinfo;
  SOperatorInfo* pOperator = pTaskInfo->pRoot;

  while (1) {
    uint16_t type = pOperator->operatorType;
    if (type == QUERY_NODE_PHYSICAL_PLAN_STREAM_SCAN) {
      *scanner = pOperator->info;
      break;
    } else {
      pOperator = pOperator->pDownstream[0];
    }
  }
}

void* qExtractReaderFromTmqScanner(void* scanner) {
  STmqQueryScanInfo* pInfo = scanner;
  return (void*)pInfo->tqReader;
}

const SSchemaWrapper* qExtractSchemaFromTask(qTaskInfo_t tinfo) {
  SExecTaskInfo* pTaskInfo = (SExecTaskInfo*)tinfo;
  return pTaskInfo->tmqInfo.schema;
}

const char* qExtractTbnameFromTask(qTaskInfo_t tinfo) {
  SExecTaskInfo* pTaskInfo = (SExecTaskInfo*)tinfo;
  return pTaskInfo->tmqInfo.tbName;
}

SMqBatchMetaRsp* qStreamExtractMetaMsg(qTaskInfo_t tinfo) {
  SExecTaskInfo* pTaskInfo = (SExecTaskInfo*)tinfo;
  return &pTaskInfo->tmqInfo.btMetaRsp;
}

int32_t qStreamExtractOffset(qTaskInfo_t tinfo, STqOffsetVal* pOffset) {
  SExecTaskInfo* pTaskInfo = (SExecTaskInfo*)tinfo;
  tOffsetCopy(pOffset, &pTaskInfo->tmqInfo.currentOffset);
  return 0;
}

int32_t initQueryTableDataCondForTmq(SQueryTableDataCond* pCond, SSnapContext* sContext, SMetaTableInfo* pMtInfo) {
  memset(pCond, 0, sizeof(SQueryTableDataCond));
  pCond->order = TSDB_ORDER_ASC;
  pCond->numOfCols = pMtInfo->schema->nCols;
  pCond->colList = taosMemoryCalloc(pCond->numOfCols, sizeof(SColumnInfo));
  pCond->pSlotList = taosMemoryMalloc(sizeof(int32_t) * pCond->numOfCols);
  if (pCond->colList == NULL || pCond->pSlotList == NULL) {
    taosMemoryFreeClear(pCond->colList);
    taosMemoryFreeClear(pCond->pSlotList);
    return terrno;
  }

  TAOS_SET_OBJ_ALIGNED(&pCond->twindows, TSWINDOW_INITIALIZER);
  pCond->suid = pMtInfo->suid;
  pCond->type = TIMEWINDOW_RANGE_CONTAINED;
  pCond->startVersion = -1;
  pCond->endVersion = sContext->snapVersion;

  for (int32_t i = 0; i < pCond->numOfCols; ++i) {
    SColumnInfo* pColInfo = &pCond->colList[i];
    pColInfo->type = pMtInfo->schema->pSchema[i].type;
    pColInfo->bytes = pMtInfo->schema->pSchema[i].bytes;
    if (pMtInfo->pExtSchemas != NULL) {
      extractTypeFromTypeMod(pColInfo->type, pMtInfo->pExtSchemas[i].typeMod, &pColInfo->precision, &pColInfo->scale,
                             NULL);
    }
    pColInfo->colId = pMtInfo->schema->pSchema[i].colId;
    pColInfo->pk = pMtInfo->schema->pSchema[i].flags & COL_IS_KEY;

    pCond->pSlotList[i] = i;
  }

  return TSDB_CODE_SUCCESS;
}

void qStreamSetOpen(qTaskInfo_t tinfo) {
  SExecTaskInfo* pTaskInfo = (SExecTaskInfo*)tinfo;
  SOperatorInfo* pOperator = pTaskInfo->pRoot;
  pOperator->status = OP_NOT_OPENED;
}

void qStreamSetParams(qTaskInfo_t tinfo, int8_t sourceExcluded, int32_t minPollRows, int64_t timeout, int8_t enableReplay,
                      int64_t startTs) {
  SExecTaskInfo* pTaskInfo = (SExecTaskInfo*)tinfo;
  pTaskInfo->tmqInfo.sourceExcluded = sourceExcluded;
  pTaskInfo->tmqInfo.minPollRows = minPollRows;
  pTaskInfo->tmqInfo.timeout = timeout;
  pTaskInfo->tmqInfo.enableReplay = enableReplay;
  pTaskInfo->tmqInfo.startTs = startTs;
}

int32_t qStreamPrepareScan(qTaskInfo_t tinfo, STqOffsetVal* pOffset, int8_t subType) {
  int32_t        code = TSDB_CODE_SUCCESS;
  SExecTaskInfo* pTaskInfo = (SExecTaskInfo*)tinfo;
  SStorageAPI*   pAPI = &pTaskInfo->storageAPI;
  bool           forceReseek = pTaskInfo->tmqInfo.needReseek;

  SOperatorInfo* pOperator = pTaskInfo->pRoot;
  const char*    id = GET_TASKID(pTaskInfo);

  if (subType == TOPIC_SUB_TYPE__COLUMN && pOffset->type == TMQ_OFFSET__LOG) {
    code = extractOperatorInTree(pOperator, QUERY_NODE_PHYSICAL_PLAN_STREAM_SCAN, id, &pOperator);
    if (pOperator == NULL || code != 0) {
      return code;
    }

    STmqQueryScanInfo* pInfo = pOperator->info;
    SStoreTqReader*  pReaderAPI = &pTaskInfo->storageAPI.tqReaderFn;
    SWalReader*      pWalReader = pReaderAPI->tqReaderGetWalReader(pInfo->tqReader);
    walReaderVerifyOffset(pWalReader, pOffset);
  }
  // if pOffset equal to current offset, means continue consume. If the start
  // threshold changed since the reader was prepared (e.g. another consumer in
  // the same group resumes with a lower/disabled msg.consume.start.ts), fall
  // through to re-prepare so the snapshot lower bound is recomputed instead of
  // reusing the stale one. A task that failed in a previous poll also has to
  // re-position: the scan may already have consumed WAL messages that were never
  // delivered, and continuing from the reader position would skip them.
  if (!pTaskInfo->tmqInfo.needReseek && tOffsetEqual(pOffset, &pTaskInfo->tmqInfo.currentOffset) &&
      pTaskInfo->tmqInfo.startTs == pTaskInfo->tmqInfo.preparedStartTs) {
    return 0;
  }

  if (subType == TOPIC_SUB_TYPE__COLUMN) {
    code = extractOperatorInTree(pOperator, QUERY_NODE_PHYSICAL_PLAN_STREAM_SCAN, id, &pOperator);
    if (pOperator == NULL || code != 0) {
      return code;
    }

    STmqQueryScanInfo* pInfo = pOperator->info;
    STableScanInfo*  pScanInfo = pInfo->pTableScanOp->info;
    STableScanBase*  pScanBaseInfo = &pScanInfo->base;
    STableListInfo*  pTableListInfo = pScanBaseInfo->pTableListInfo;

    if (pOffset->type == TMQ_OFFSET__LOG) {
      code = closeTableScanReader(pScanBaseInfo);
      if (code != TSDB_CODE_SUCCESS) {
        qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(code));
        return code;
      }

      SStoreTqReader* pReaderAPI = &pTaskInfo->storageAPI.tqReaderFn;
      SWalReader*     pWalReader = pReaderAPI->tqReaderGetWalReader(pInfo->tqReader);
      walReaderVerifyOffset(pWalReader, pOffset);
      if (forceReseek) {
        // A failed read may have advanced the file cursor after the header while leaving curVersion
        // unchanged. Close and reopen the reader files so the seek below cannot take the equal-version
        // fast path and reuse that stale cursor.
        qDebug("tmq retry resets wal reader before seeking to version:%" PRId64 ", %s", pOffset->version, id);
        walReadReset(pWalReader);
      }
      code = pReaderAPI->tqReaderSeek(pInfo->tqReader, pOffset->version, id);
      if (code < 0) {
        qError("tqReaderSeek failed ver:%" PRId64 ", %s", pOffset->version, id);
        return code;
      }
    } else if (pOffset->type == TMQ_OFFSET__SNAPSHOT_DATA) {
      // iterate all tables from tableInfoList, and retrieve rows from each table one-by-one
      // those data are from the snapshot in tsdb, besides the data in the wal file.
      int64_t uid = pOffset->uid;
      int64_t ts = pOffset->ts;
      int32_t index = 0;

      // this value may be changed if new tables are created
      taosRLockLatch(&pTaskInfo->lock);
      int32_t numOfTables = 0;
      code = tableListGetSize(pTableListInfo, &numOfTables);
      if (code != TSDB_CODE_SUCCESS) {
        qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(code));
        taosRUnLockLatch(&pTaskInfo->lock);
        return code;
      }

      if (uid == 0) {
        if (numOfTables != 0) {
          STableKeyInfo* tmp = tableListGetInfo(pTableListInfo, 0);
          if (!tmp) {
            qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(terrno));
            taosRUnLockLatch(&pTaskInfo->lock);
            return terrno;
          }
          if (tmp) uid = tmp->uid;
          ts = INT64_MIN;
          pScanInfo->currentTable = 0;
        } else {
          taosRUnLockLatch(&pTaskInfo->lock);
          qError("no table in table list, %s", id);
          return TSDB_CODE_TMQ_NO_TABLE_QUALIFIED;
        }
      }
      pTaskInfo->storageAPI.tqReaderFn.tqSetTablePrimaryKey(pInfo->tqReader, uid);

      qDebug("switch to table uid:%" PRId64 " ts:%" PRId64 "% " PRId64 " rows returned", uid, ts,
             pInfo->pTableScanOp->resultInfo.totalRows);
      pInfo->pTableScanOp->resultInfo.totalRows = 0;

      // start from current accessed position
      // we cannot start from the pScanInfo->currentTable, since the commit offset may cause the rollback of the start
      // position, let's find it from the beginning.
      index = tableListFind(pTableListInfo, uid, 0);
      taosRUnLockLatch(&pTaskInfo->lock);

      if (index >= 0) {
        pScanInfo->currentTable = index;
      } else {
        qError("vgId:%d uid:%" PRIu64 " not found in table list, total:%d, index:%d %s", pTaskInfo->id.vgId, uid,
               numOfTables, pScanInfo->currentTable, id);
        return TSDB_CODE_TMQ_NO_TABLE_QUALIFIED;
      }

      STableKeyInfo keyInfo = {.uid = uid};
      int64_t       oldSkey = pScanBaseInfo->cond.twindows.skey;

      // let's start from the next ts that returned to consumer.
      if (pTaskInfo->storageAPI.tqReaderFn.tqGetTablePrimaryKey(pInfo->tqReader)) {
        pScanBaseInfo->cond.twindows.skey = ts;
      } else {
        pScanBaseInfo->cond.twindows.skey = ts + 1;
      }
      pScanInfo->scanTimes = 0;

      bool opened = false;
      code = openOrRebindTableReader(pScanBaseInfo, &keyInfo, 1, pScanInfo->pResBlock, id, NULL, &opened);
      if (code != TSDB_CODE_SUCCESS) {
        qError("prepare read tsdb snapshot failed, uid:%" PRId64 ", code:%s %s", pOffset->uid, tstrerror(code), id);
        return code;
      }

      if (opened) {
        qDebug("tsdb reader created with offset(snapshot) uid:%" PRId64 " ts:%" PRId64 " table index:%d, total:%d, %s",
               uid, pScanBaseInfo->cond.twindows.skey, pScanInfo->currentTable, numOfTables, id);
      } else {
        qDebug("tsdb reader offset seek snapshot to uid:%" PRId64 " ts %" PRId64 "  table index:%d numOfTable:%d, %s",
               uid, pScanBaseInfo->cond.twindows.skey, pScanInfo->currentTable, numOfTables, id);
      }

      // restore the key value
      pScanBaseInfo->cond.twindows.skey = oldSkey;
    } else {
      qError("invalid pOffset->type:%d, %s", pOffset->type, id);
      return TSDB_CODE_STREAM_INTERNAL_ERROR;
    }

  } else {  // subType == TOPIC_SUB_TYPE__TABLE/TOPIC_SUB_TYPE__DB
    if (pOffset->type == TMQ_OFFSET__SNAPSHOT_DATA) {
      STmqRawScanInfo* pInfo = pOperator->info;
      SSnapContext*       sContext = pInfo->sContext;
      SOperatorInfo*      p = NULL;

      code = extractOperatorInTree(pOperator, QUERY_NODE_PHYSICAL_PLAN_TABLE_SCAN, id, &p);
      if (code != 0) {
        return code;
      }

      STableListInfo* pTableListInfo = ((STmqRawScanInfo*)(p->info))->pTableListInfo;

      if (pAPI->snapshotFn.setForSnapShot(sContext, pOffset->uid) != 0) {
        qError("setDataForSnapShot error. uid:%" PRId64 " , %s", pOffset->uid, id);
        return TSDB_CODE_STREAM_INTERNAL_ERROR;
      }

      SMetaTableInfo mtInfo = {0};
      code = pTaskInfo->storageAPI.snapshotFn.getMetaTableInfoFromSnapshot(sContext, &mtInfo);
      if (code != 0) {
        destroyMetaTableInfo(&mtInfo);
        return code;
      }
      pTaskInfo->storageAPI.tsdReader.tsdReaderClose(pInfo->dataReader);
      pInfo->dataReader = NULL;

      cleanupQueryTableDataCond(&pTaskInfo->tmqInfo.tableCond);
      tableListClear(pTableListInfo);

      if (mtInfo.uid == 0) {
        destroyMetaTableInfo(&mtInfo);
        goto end;  // no data
      }

      pAPI->snapshotFn.taosXSetTablePrimaryKey(sContext, mtInfo.uid);
      code = initQueryTableDataCondForTmq(&pTaskInfo->tmqInfo.tableCond, sContext, &mtInfo);
      if (code != TSDB_CODE_SUCCESS) {
        qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(code));
        destroyMetaTableInfo(&mtInfo);
        return code;
      }
      if (pAPI->snapshotFn.taosXGetTablePrimaryKey(sContext)) {
        pTaskInfo->tmqInfo.tableCond.twindows.skey = pOffset->ts;
      } else {
        pTaskInfo->tmqInfo.tableCond.twindows.skey = pOffset->ts + 1;
      }
      // msg.consume.start.ts: skip rows before the threshold at the storage layer instead of
      // decoding and discarding them per poll. Disabled (0) leaves the offset-derived skey intact.
      if (pTaskInfo->tmqInfo.startTs != 0 && pTaskInfo->tmqInfo.tableCond.twindows.skey < pTaskInfo->tmqInfo.startTs) {
        pTaskInfo->tmqInfo.tableCond.twindows.skey = pTaskInfo->tmqInfo.startTs;
      }

      code = tableListAddTableInfo(pTableListInfo, mtInfo.uid, 0);
      if (code != TSDB_CODE_SUCCESS) {
        destroyMetaTableInfo(&mtInfo);
        qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(code));
        return code;
      }

      STableKeyInfo* pList = tableListGetInfo(pTableListInfo, 0);
      if (!pList) {
        qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(code));
        destroyMetaTableInfo(&mtInfo);
        return code;
      }
      int32_t size = 0;
      code = tableListGetSize(pTableListInfo, &size);
      if (code != TSDB_CODE_SUCCESS) {
        qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(code));
        destroyMetaTableInfo(&mtInfo);
        return code;
      }

      code = pTaskInfo->storageAPI.tsdReader.tsdReaderOpen(pInfo->vnode, &pTaskInfo->tmqInfo.tableCond, pList, size,
                                                           NULL, (void**)&pInfo->dataReader, NULL, NULL);
      if (code != TSDB_CODE_SUCCESS) {
        qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(code));
        destroyMetaTableInfo(&mtInfo);
        return code;
      }

      cleanupQueryTableDataCond(&pTaskInfo->tmqInfo.tableCond);
      tstrncpy(pTaskInfo->tmqInfo.tbName, mtInfo.tbName, TSDB_TABLE_NAME_LEN);
      //      pTaskInfo->tmqInfo.suid = mtInfo.suid == 0 ? mtInfo.uid : mtInfo.suid;
      tDeleteSchemaWrapper(pTaskInfo->tmqInfo.schema);
      pTaskInfo->tmqInfo.schema = mtInfo.schema;
      taosMemoryFreeClear(mtInfo.pExtSchemas);

      qDebug("tmqsnap qStreamPrepareScan snapshot data uid:%" PRId64 " ts %" PRId64 " %s", mtInfo.uid, pOffset->ts, id);
    } else if (pOffset->type == TMQ_OFFSET__SNAPSHOT_META) {
      STmqRawScanInfo* pInfo = pOperator->info;
      SSnapContext*       sContext = pInfo->sContext;
      code = pTaskInfo->storageAPI.snapshotFn.setForSnapShot(sContext, pOffset->uid);
      if (code != 0) {
        qError("setForSnapShot error. uid:%" PRIu64 " ,version:%" PRId64, pOffset->uid, pOffset->version);
        return code;
      }
      qDebug("tmqsnap qStreamPrepareScan snapshot meta uid:%" PRId64 " ts %" PRId64 " %s", pOffset->uid, pOffset->ts,
             id);
    } else if (pOffset->type == TMQ_OFFSET__LOG) {
      STmqRawScanInfo* pInfo = pOperator->info;
      pTaskInfo->storageAPI.tsdReader.tsdReaderClose(pInfo->dataReader);
      pInfo->dataReader = NULL;
      qDebug("tmqsnap qStreamPrepareScan snapshot log, %s", id);
    }
  }

end:
  pTaskInfo->tmqInfo.needReseek = false;
  tOffsetCopy(&pTaskInfo->tmqInfo.currentOffset, pOffset);
  pTaskInfo->tmqInfo.preparedStartTs = pTaskInfo->tmqInfo.startTs;
  return 0;
}

void qProcessRspMsg(void* parent, SRpcMsg* pMsg, SEpSet* pEpSet) {
  SMsgSendInfo* pSendInfo = (SMsgSendInfo*)pMsg->info.ahandle;
  if (pMsg->info.ahandle == NULL) {
    rpcFreeCont(pMsg->pCont);
    qError("rsp msg got while pMsg->info.ahandle is NULL, 0x%" PRIx64 ":0x%" PRIx64, TRACE_GET_ROOTID(&pMsg->info.traceId), TRACE_GET_MSGID(&pMsg->info.traceId));
    return;
  }

  qDebug("rsp msg got, code:%x, len:%d, 0x%" PRIx64 ":0x%" PRIx64, 
      pMsg->code, pMsg->contLen, TRACE_GET_ROOTID(&pMsg->info.traceId), TRACE_GET_MSGID(&pMsg->info.traceId));

  SDataBuf buf = {.msgType = pMsg->msgType,
                  .len = pMsg->contLen,
                  .pData = NULL,
                  .handle = pMsg->info.handle,
                  .handleRefId = pMsg->info.refId,
                  .pEpSet = NULL};

  if (NULL != pEpSet) {
    buf.pEpSet = taosMemoryMalloc(sizeof(*buf.pEpSet));
    if (NULL == buf.pEpSet) {
      pMsg->code = terrno;
    } else {
      memcpy(buf.pEpSet, pEpSet, sizeof(*buf.pEpSet));
    }
  }

  if (pMsg->contLen > 0) {
    buf.pData = taosMemoryCalloc(1, pMsg->contLen);
    if (buf.pData == NULL) {
      pMsg->code = terrno;
    } else {
      memcpy(buf.pData, pMsg->pCont, pMsg->contLen);
    }
  }

  (void)pSendInfo->fp(pSendInfo->param, &buf, pMsg->code);
  rpcFreeCont(pMsg->pCont);
  destroySendMsgInfo(pSendInfo);
}

static int32_t mergeReaderReadRange(SHashObj* index, const uint64_t* key, size_t keySize,
                                    const SReaderReadRange* range) {
  SReaderReadRange* previous = taosHashGet(index, key, keySize);
  if (previous == NULL) return taosHashPut(index, key, keySize, range, sizeof(*range));
  if (range->valid) {
    if (previous->valid) {
      previous->window.skey = TMIN(previous->window.skey, range->window.skey);
      previous->window.ekey = TMAX(previous->window.ekey, range->window.ekey);
    } else {
      previous->window = range->window;
      previous->valid = true;
    }
  }
  return TSDB_CODE_SUCCESS;
}

int32_t qInstallReaderTableRanges(qTaskInfo_t task, const SArray* readRanges) {
  SExecTaskInfo* pTask = task;
  if (pTask == NULL || pTask->pStreamRuntimeInfo == NULL || pTask->pSubplan == NULL || pTask->pSubplan->pNode == NULL ||
      pTask->pRoot == NULL || pTask->pRoot->operatorType != QUERY_NODE_PHYSICAL_PLAN_TABLE_SCAN ||
      pTask->pRoot->info == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  const SStreamRuntimeFuncInfo* pRuntime = &pTask->pStreamRuntimeInfo->funcInfo;
  const STableScanInfo*         pScan = pTask->pRoot->info;
  const STableScanPhysiNode*    pNode = (const STableScanPhysiNode*)pTask->pSubplan->pNode;
  const STableListInfo*         pTables = pScan->base.pTableListInfo;
  const int32_t                 readCount = taosArrayGetSize(pRuntime->curGrpRead);
  if (pTables == NULL || pTables->pTableList == NULL || readCount <= 0 ||
      (readRanges != NULL &&
       (taosArrayGetSize(readRanges) != readCount || readRanges->elemSize != sizeof(SReaderReadRange)))) {
    return TSDB_CODE_INVALID_PARA;
  }
  const bool triggerTables = pNode->scan.useTriggerTableList;
  int32_t    code = TSDB_CODE_SUCCESS, lino = 0;
  SArray*    pRanges = NULL;
  SHashObj*  pIndex = taosHashInit(readCount, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), false, HASH_NO_LOCK);
  TSDB_CHECK_NULL(pIndex, code, lino, _exit, terrno);
  // Only this preparation index holds entry bindings. The published array has
  // exactly the final scan-table order, including empty ranges.
  for (int32_t i = 0; i < readCount; ++i) {
    SReaderReadRange              defaultRange = {.readInfoIndex = i,
                                                  .window = pScan->base.cond.twindows,
                                                  .valid = pScan->base.cond.twindows.skey <= pScan->base.cond.twindows.ekey};
    const SReaderReadRange*       pRange = readRanges == NULL ? &defaultRange : taosArrayGet(readRanges, i);
    const SSTriggerGroupReadInfo* pRead = taosArrayGet(pRuntime->curGrpRead, i);
    if (pRead == NULL || pRange == NULL || pRange->readInfoIndex != i ||
        (pRange->valid && pRange->window.skey > pRange->window.ekey)) {
      code = TSDB_CODE_INVALID_PARA;
      goto _exit;
    }
    uint64_t key[2] = {(uint64_t)pRead->gid, (uint64_t)pRead->gid};
    if (!triggerTables) {
      // FromCond binds all finalized tables in the gid. Trigger pTables can
      // refer to a different source table and are not a condition-table filter.
      TAOS_CHECK_EXIT(mergeReaderReadRange(pIndex, key, sizeof(key[0]), pRange));
    } else if (pRuntime->stbPartByTbname) {
      TAOS_CHECK_EXIT(mergeReaderReadRange(pIndex, key, sizeof(key), pRange));
    } else {
      for (int32_t j = 0; j < taosArrayGetSize(pRead->pTables); ++j) {
        const uint64_t* pUid = taosArrayGet(pRead->pTables, j);
        if (pUid == NULL) {
          code = TSDB_CODE_INVALID_PARA;
          goto _exit;
        }
        key[1] = *pUid;
        TAOS_CHECK_EXIT(mergeReaderReadRange(pIndex, key, sizeof(key), pRange));
      }
    }
  }
  pRanges = taosArrayInit(taosArrayGetSize(pTables->pTableList), sizeof(STableScanRange));
  TSDB_CHECK_NULL(pRanges, code, lino, _exit, terrno);
  for (int32_t i = 0; i < taosArrayGetSize(pTables->pTableList); ++i) {
    const STableKeyInfo*    pTable = taosArrayGet(pTables->pTableList, i);
    uint64_t                key[2] = {pTable->baseGId, pTable->uid};
    const SReaderReadRange* pRange = taosHashGet(pIndex, key, triggerTables ? sizeof(key) : sizeof(key[0]));
    if (pRange == NULL) {
      code = TSDB_CODE_INVALID_PARA;
      goto _exit;
    }
    STableScanRange range = {.table = *pTable, .window = pRange->window, .valid = pRange->valid};
    TSDB_CHECK_NULL(taosArrayPush(pRanges, &range), code, lino, _exit, terrno);
  }
  qClearReaderTableRanges(pTask);
  pTask->pReaderTableRanges = pRanges;
  pRanges = NULL;

_exit:
  taosHashCleanup(pIndex);
  taosArrayDestroy(pRanges);
  return code;
}

int32_t qGetReaderTableRangeView(qTaskInfo_t task, int32_t tableStart, int32_t numTables,
                                 const STableScanRange** ranges) {
  if (ranges == NULL) return TSDB_CODE_INVALID_PARA;
  *ranges = NULL;
  const SExecTaskInfo* pTask = task;
  if (pTask == NULL || pTask->pReaderTableRanges == NULL || tableStart < 0 || numTables < 0) {
    return TSDB_CODE_INVALID_PARA;
  }
  size_t size = taosArrayGetSize(pTask->pReaderTableRanges);
  if ((size_t)tableStart > size || (size_t)numTables > size - tableStart) return TSDB_CODE_INVALID_PARA;
  if (numTables > 0) *ranges = taosArrayGet(pTask->pReaderTableRanges, tableStart);
  return TSDB_CODE_SUCCESS;
}

void qClearReaderTableRanges(qTaskInfo_t task) {
  SExecTaskInfo* pTask = task;
  if (pTask == NULL) return;
  taosArrayDestroy(pTask->pReaderTableRanges);
  pTask->pReaderTableRanges = NULL;
}

SArray* qGetQueriedTableListInfo(qTaskInfo_t tinfo) {
  int32_t        code = TSDB_CODE_SUCCESS;
  int32_t        lino = 0;
  SExecTaskInfo* pTaskInfo = tinfo;
  SArray*        plist = NULL;

  code = getTableListInfo(pTaskInfo, &plist);
  if (code || plist == NULL) {
    return NULL;
  }

  // only extract table in the first elements
  STableListInfo* pTableListInfo = taosArrayGetP(plist, 0);

  SArray* pUidList = taosArrayInit(10, sizeof(uint64_t));
  QUERY_CHECK_NULL(pUidList, code, lino, _end, terrno);

  int32_t numOfTables = 0;
  code = tableListGetSize(pTableListInfo, &numOfTables);
  QUERY_CHECK_CODE(code, lino, _end);

  for (int32_t i = 0; i < numOfTables; ++i) {
    STableKeyInfo* pKeyInfo = tableListGetInfo(pTableListInfo, i);
    QUERY_CHECK_NULL(pKeyInfo, code, lino, _end, terrno);
    void* tmp = taosArrayPush(pUidList, &pKeyInfo->uid);
    QUERY_CHECK_NULL(tmp, code, lino, _end, terrno);
  }

  taosArrayDestroy(plist);

_end:
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
    T_LONG_JMP(pTaskInfo->env, code);
  }
  return pUidList;
}

static int32_t qFindParaTableScanOperator(SOperatorInfo* pOperator, SOperatorInfo** ppScan, int32_t* pCount) {
  if (pOperator == NULL || ppScan == NULL || pCount == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  if (pOperator->operatorType == QUERY_NODE_PHYSICAL_PLAN_TABLE_SCAN ||
      pOperator->operatorType == QUERY_NODE_PHYSICAL_PLAN_TABLE_MERGE_SCAN ||
      pOperator->operatorType == QUERY_NODE_PHYSICAL_PLAN_FEDERATED_SCAN) {
    ++(*pCount);
    *ppScan = pOperator;
  }
  for (int32_t i = 0; i < pOperator->numOfDownstream; ++i) {
    if (pOperator->pDownstream == NULL || pOperator->pDownstream[i] == NULL) {
      qError("%s missing downstream operator at index:%d", __func__, i);
      return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
    }
    int32_t code = qFindParaTableScanOperator(pOperator->pDownstream[i], ppScan, pCount);
    if (code != TSDB_CODE_SUCCESS) {
      return code;
    }
  }
  return TSDB_CODE_SUCCESS;
}

int32_t qCreateParaTableListSnapshot(qTaskInfo_t tinfo, int64_t* pScanNodeId, void** ppList) {
  if (tinfo == NULL || pScanNodeId == NULL || ppList == NULL) {
    qError("%s invalid parameter, task:%p, scanNodeId:%p, output:%p", __func__, tinfo, pScanNodeId, ppList);
    return TSDB_CODE_INVALID_PARA;
  }

  SExecTaskInfo* pTaskInfo = tinfo;
  SOperatorInfo* pScanOperator = NULL;
  int32_t        scanCount = 0;
  int32_t        code = qFindParaTableScanOperator(pTaskInfo->pRoot, &pScanOperator, &scanCount);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }
  if (scanCount != 1 || pScanOperator == NULL || pScanOperator->pPhyNode == NULL) {
    /*
     * A scan that keeps its table list out of the plan (system tables, virtual tables whose
     * children are resolved per fetch) has nothing to snapshot; that is not an error. Only an
     * ambiguous task description with several table scans is.
     */
    if (scanCount == 0) {
      qDebug("%s no table scan to snapshot, task:%s", __func__, GET_TASKID(pTaskInfo));
    } else {
      qError("%s requires exactly one table scan, task:%s, count:%d", __func__, GET_TASKID(pTaskInfo), scanCount);
    }
    return TSDB_CODE_INVALID_PARA;
  }

  STableListInfo* pTableList = NULL;
  int64_t         catalogEpoch = 0;
  if (pScanOperator->operatorType == QUERY_NODE_PHYSICAL_PLAN_TABLE_SCAN) {
    STableScanInfo* pScanInfo = pScanOperator->info;
    pTableList = pScanInfo == NULL ? NULL : pScanInfo->base.pTableListInfo;
    catalogEpoch = pScanInfo == NULL ? 0 : pScanInfo->base.readHandle.version;
  } else if (pScanOperator->operatorType == QUERY_NODE_PHYSICAL_PLAN_TAG_SCAN) {
    /* A tag scan iterates a table list too (meta-entry path); its slice enables group-sized
     * tag shards for the stable join. */
    STagScanInfo* pScanInfo = pScanOperator->info;
    pTableList = pScanInfo == NULL ? NULL : pScanInfo->pTableListInfo;
    catalogEpoch = pScanInfo == NULL ? 0 : pScanInfo->readHandle.version;
  } else {
    STableMergeScanInfo* pScanInfo = pScanOperator->info;
    pTableList = pScanInfo == NULL ? NULL : pScanInfo->base.pTableListInfo;
    catalogEpoch = pScanInfo == NULL ? 0 : pScanInfo->base.readHandle.version;
  }
  const SPhysiNode* pScanNode = pScanOperator->pPhyNode;
  if (pTableList == NULL || pScanNode->pOutputDataBlockDesc == NULL) {
    qError("%s cannot snapshot table scan, scan:%p, tableList:%p", __func__, pScanOperator->info, pTableList);
    return TSDB_CODE_INVALID_PARA;
  }

  SQueryTableList* pList = NULL;
  code = qCreateQueryTableListFromLegacy(pTableList, &pList);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }
  /*
   * The snapshot decides which parallel input ranges are legal: a group-aligned list only
   * accepts GROUP ranges, a plain list accepts TABLE ranges. Log the group shape with the scan
   * flags so a rejected range can be traced back to whether the scan was group-ordered.
   */
  qDebug("%s scan snapshot, scanType:%d, tables:%d, groups:%d, groupOffsets:%d, groupSort:%d, "
         "groupOrderScan:%d",
         __func__, (int)nodeType((SNode*)pScanNode), (int)taosArrayGetSize(pList->pTableList),
         pList->numOfGroups, NULL == pList->pGroupOffset ? 0 : 1,
         (QUERY_NODE_PHYSICAL_PLAN_TABLE_SCAN == nodeType((SNode*)pScanNode) ||
          QUERY_NODE_PHYSICAL_PLAN_TABLE_MERGE_SCAN == nodeType((SNode*)pScanNode))
             ? (int)((STableScanPhysiNode*)pScanNode)->groupSort
             : -1,
         (int)((SScanPhysiNode*)pScanNode)->groupOrderScan);
  if (catalogEpoch > 0) {
    pList->catalogEpoch = (uint64_t)catalogEpoch;
  }
  *pScanNodeId = pScanNode->pOutputDataBlockDesc->dataBlockId;
  *ppList = pList;
  return TSDB_CODE_SUCCESS;
}

int32_t qCreateParaScanTableListSlice(void* pList, int64_t scanNodeId, const SParaRange* pRange, void** ppSlices) {
  if (pList == NULL || ppSlices == NULL) {
    qError("%s invalid parameter, list:%p, output:%p", __func__, pList, ppSlices);
    return TSDB_CODE_INVALID_PARA;
  }
  SHashObj* pSlices = NULL;
  int32_t code = qCreateScanTableListSliceMap((SQueryTableList*)pList, scanNodeId, pRange, &pSlices);
  if (code == TSDB_CODE_SUCCESS) {
    *ppSlices = pSlices;
  }
  return code;
}

int32_t qGetParaTableListTableUid(const void* pList, int32_t index, uint64_t* pUid) {
  const SQueryTableList* tableList = pList;
  if (tableList == NULL || tableList->pTableList == NULL || pUid == NULL || index < 0 ||
      index >= (int32_t)taosArrayGetSize(tableList->pTableList)) {
    return TSDB_CODE_INVALID_PARA;
  }
  const STableKeyInfo* pInfo = taosArrayGet(tableList->pTableList, index);
  if (pInfo == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  *pUid = pInfo->uid;
  return TSDB_CODE_SUCCESS;
}

int32_t qGetParaTableListCount(const void* pList, int32_t* pCount) {
  const SQueryTableList* tableList = pList;
  if (tableList == NULL || tableList->pTableList == NULL || pCount == NULL) {
    qError("%s invalid parameter, list:%p, output:%p", __func__, pList, pCount);
    return TSDB_CODE_INVALID_PARA;
  }
  *pCount = (int32_t)taosArrayGetSize(tableList->pTableList);
  return TSDB_CODE_SUCCESS;
}

int32_t qGetParaTableListIsSuper(const void* pList, bool* pIsSuper) {
  const SQueryTableList* tableList = pList;
  if (tableList == NULL || pIsSuper == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  // suid is also carried by child/normal table scans, so only the scan table type tells
  // whether the scan enumerates a super table's children.
  *pIsSuper = tableList->idInfo.tableType == TSDB_SUPER_TABLE;
  return TSDB_CODE_SUCCESS;
}

int32_t qGetParaTableListGroupCount(const void* pList, int32_t* pCount) {
  const SQueryTableList* tableList = pList;
  if (NULL == tableList || NULL == pCount || tableList->numOfGroups < 0) {
    qError("%s invalid parameter, list:%p, output:%p, groups:%d", __func__, pList, pCount,
           NULL == tableList ? -1 : tableList->numOfGroups);
    return TSDB_CODE_INVALID_PARA;
  }
  *pCount = tableList->numOfGroups;
  return TSDB_CODE_SUCCESS;
}

int32_t qGetParaTableListSnapshotInfo(const void* pList, uint64_t* pCatalogEpoch, uint64_t* pTableListVersion) {
  return qGetQueryTableListSnapshotInfo((const SQueryTableList*)pList, pCatalogEpoch, pTableListVersion);
}

int32_t qGetParaTaskTimeRange(qTaskInfo_t tinfo, SParaTimeRange* pRange, bool* pBounded) {
  if (tinfo == NULL || pRange == NULL || pBounded == NULL) {
    qError("%s invalid parameter, task:%p, range:%p, bounded:%p", __func__, tinfo, pRange, pBounded);
    return TSDB_CODE_INVALID_PARA;
  }

  SExecTaskInfo* pTaskInfo = tinfo;
  SOperatorInfo* pScanOperator = NULL;
  int32_t        scanCount = 0;
  int32_t        code = qFindParaTableScanOperator(pTaskInfo->pRoot, &pScanOperator, &scanCount);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }
  if (scanCount != 1 || pScanOperator == NULL || pScanOperator->info == NULL) {
    qError("%s requires exactly one table scan, task:%s, count:%d", __func__, GET_TASKID(pTaskInfo), scanCount);
    return TSDB_CODE_INVALID_PARA;
  }

  STimeWindow readerRange = {0};
  if (pScanOperator->operatorType == QUERY_NODE_PHYSICAL_PLAN_TABLE_SCAN) {
    STableScanInfo* pScanInfo = pScanOperator->info;
    if (pScanInfo == NULL) return TSDB_CODE_INVALID_PARA;
    readerRange = pScanInfo->base.cond.twindows;
    const STableScanPhysiNode* pScanNode = (const STableScanPhysiNode*)pScanOperator->pPhyNode;
    /*
     * A time-sliced WINDOW join build scan widens its read window by the window offsets, but the
     * shard grid must be derived from the unexpanded probe range so both inputs cut identical
     * boundaries even when the extra boundary row changes the build side's block count.
     */
    if (pScanNode != NULL && pScanNode->temporalWinExpand) {
      readerRange = pScanNode->scanRange;
    }
  } else if (pScanOperator->operatorType == QUERY_NODE_PHYSICAL_PLAN_TABLE_MERGE_SCAN) {
    STableMergeScanInfo* pScanInfo = pScanOperator->info;
    if (pScanInfo == NULL) return TSDB_CODE_INVALID_PARA;
    readerRange = pScanInfo->base.cond.twindows;
  } else if (pScanOperator->operatorType == QUERY_NODE_PHYSICAL_PLAN_FEDERATED_SCAN) {
    const SFederatedScanPhysiNode* pFed = (const SFederatedScanPhysiNode*)pScanOperator->pPhyNode;
    if (pFed == NULL) return TSDB_CODE_INVALID_PARA;
    readerRange = pFed->scanRange;
  } else {
    return TSDB_CODE_INVALID_PARA;
  }
  if (readerRange.skey > readerRange.ekey) {
    qError("%s invalid task scan range, task:%s, range:[%" PRId64 ",%" PRId64 "]", __func__,
           GET_TASKID(pTaskInfo), readerRange.skey, readerRange.ekey);
    return TSDB_CODE_INVALID_PARA;
  }
  pRange->begin = readerRange.skey;
  pRange->endExclusive = readerRange.ekey == INT64_MAX ? INT64_MAX : readerRange.ekey + 1;
  *pBounded = (readerRange.ekey != INT64_MAX);
  return TSDB_CODE_SUCCESS;
}

int32_t qApplyParaTimeRangeToReadHandle(SReadHandle* pHandle, const SParaTimeRange* pRange) {
  if (NULL == pHandle || NULL == pRange || pRange->begin >= pRange->endExclusive) {
    qError("%s invalid parameter, handle:%p range:%p", __func__, pHandle, pRange);
    return TSDB_CODE_INVALID_PARA;
  }
  pHandle->winRange =
      (STimeWindow){.skey = pRange->begin,
                    .ekey = pRange->endExclusive == INT64_MAX ? INT64_MAX : pRange->endExclusive - 1};
  pHandle->winRangeValid = true;
  return TSDB_CODE_SUCCESS;
}

void qReleaseParaTableListSnapshot(void* pList) { qReleaseQueryTableList((SQueryTableList*)pList); }

void qDestroyParaScanTableListSlices(void* pSlices) { qDestroyScanTableListSliceMap((SHashObj*)pSlices); }

static int32_t extractTableList(SArray* pList, const SOperatorInfo* pOperator) {
  int32_t        code = TSDB_CODE_SUCCESS;
  int32_t        lino = 0;
  SExecTaskInfo* pTaskInfo = pOperator->pTaskInfo;

  if (pOperator->operatorType == QUERY_NODE_PHYSICAL_PLAN_STREAM_SCAN) {
    STmqQueryScanInfo* pScanInfo = pOperator->info;
    STableScanInfo*  pTableScanInfo = pScanInfo->pTableScanOp->info;

    void* tmp = taosArrayPush(pList, &pTableScanInfo->base.pTableListInfo);
    QUERY_CHECK_NULL(tmp, code, lino, _end, terrno);
  } else if (pOperator->operatorType == QUERY_NODE_PHYSICAL_PLAN_TABLE_SCAN) {
    STableScanInfo* pScanInfo = pOperator->info;

    void* tmp = taosArrayPush(pList, &pScanInfo->base.pTableListInfo);
    QUERY_CHECK_NULL(tmp, code, lino, _end, terrno);
  } else {
    if (pOperator->pDownstream != NULL && pOperator->pDownstream[0] != NULL) {
      code = extractTableList(pList, pOperator->pDownstream[0]);
    }
  }

_end:
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s %s failed at line %d since %s", pTaskInfo->id.str, __func__, lino, tstrerror(code));
  }
  return code;
}

int32_t getTableListInfo(const SExecTaskInfo* pTaskInfo, SArray** pList) {
  if (pList == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }

  *pList = NULL;
  SArray* pArray = taosArrayInit(0, POINTER_BYTES);
  if (pArray == NULL) {
    return terrno;
  }

  int32_t code = extractTableList(pArray, pTaskInfo->pRoot);
  if (code == 0) {
    *pList = pArray;
  } else {
    taosArrayDestroy(pArray);
  }
  return code;
}

int32_t qStreamOperatorReleaseState(qTaskInfo_t tInfo) {
  SExecTaskInfo* pTaskInfo = (SExecTaskInfo*)tInfo;
  if (pTaskInfo->pRoot->fpSet.releaseStreamStateFn != NULL) {
    pTaskInfo->pRoot->fpSet.releaseStreamStateFn(pTaskInfo->pRoot);
  }
  return 0;
}

int32_t qStreamOperatorReloadState(qTaskInfo_t tInfo) {
  SExecTaskInfo* pTaskInfo = (SExecTaskInfo*)tInfo;
  if (pTaskInfo->pRoot->fpSet.reloadStreamStateFn != NULL) {
    pTaskInfo->pRoot->fpSet.reloadStreamStateFn(pTaskInfo->pRoot);
  }
  return 0;
}

void qResetTaskCode(qTaskInfo_t tinfo) {
  SExecTaskInfo* pTaskInfo = (SExecTaskInfo*)tinfo;
  if (pTaskInfo == NULL) {
    return;
  }

  int32_t code = pTaskInfo->code;
  if (code == TSDB_CODE_SUCCESS) {
    return;
  }

  pTaskInfo->code = 0;
  qDebug("0x%" PRIx64 " reset task code to be success, prev:%s", pTaskInfo->id.taskId, tstrerror(code));
}

// A TMQ handle reuses one exec task for every poll. When a poll fails, the scan may already have consumed
// WAL messages whose rows were never delivered (the column scan accumulates rows across messages until
// minPollRows), so simply clearing the code and continuing from the reader position would silently skip
// them. Clear the failure and force the next qStreamPrepareScan() to re-position from the offset requested
// by the consumer.
bool qStreamResetTaskForRetry(qTaskInfo_t tinfo) {
  SExecTaskInfo* pTaskInfo = (SExecTaskInfo*)tinfo;
  if (pTaskInfo == NULL || pTaskInfo->code == TSDB_CODE_SUCCESS) {
    return false;
  }

  qResetTaskCode(tinfo);
  pTaskInfo->tmqInfo.needReseek = true;
  return true;
}

int32_t collectExprsToReplaceForStream(SOperatorInfo* pOper, SArray* pExprs) {
  int32_t code = 0;
  return code;
}

int32_t streamCollectExprsForReplace(qTaskInfo_t tInfo, SArray* pExprs) {
  SExecTaskInfo* pTaskInfo = (SExecTaskInfo*)tInfo;
  int32_t        code = collectExprsToReplaceForStream(pTaskInfo->pRoot, pExprs);
  return code;
}

int32_t clearStatesForOperator(SOperatorInfo* pOper) {
  int32_t code = 0;

  freeResetOperatorParams(pOper, OP_GET_PARAM, true);
  freeResetOperatorParams(pOper, OP_NOTIFY_PARAM, true);

  if (pOper->fpSet.resetStateFn) {
    code = pOper->fpSet.resetStateFn(pOper);
  }
  pOper->status = OP_NOT_OPENED;
  // recordOpExecEnd() accumulates this for every operator, so the generic
  // reset walk owns clearing it rather than each operator's resetStateFn.
  pOper->resultInfo.totalRows = 0;
  for (int32_t i = 0; i < pOper->numOfDownstream && code == 0; ++i) {
    code = clearStatesForOperator(pOper->pDownstream[i]);
  }
  return code;
}

static bool streamTimeAlignOperatorContains(const SOperatorInfo* pOper, const SOperatorInfo* pTarget) {
  if (pOper == NULL) return false;
  if (pOper == pTarget) return true;
  for (int32_t i = 0; i < pOper->numOfDownstream; ++i) {
    if (streamTimeAlignOperatorContains(pOper->pDownstream[i], pTarget)) return true;
  }
  return false;
}

static int32_t streamResetTimeAlignAboveHost(SOperatorInfo* pOper, const SOperatorInfo* pHost) {
  if (pOper == NULL || pOper == pHost) return TSDB_CODE_SUCCESS;

  int32_t code = TSDB_CODE_SUCCESS;
  if (pOper->operatorType != QUERY_NODE_PHYSICAL_PLAN_DYN_QUERY_CTRL) {
    freeResetOperatorParams(pOper, OP_GET_PARAM, true);
    freeResetOperatorParams(pOper, OP_NOTIFY_PARAM, true);
    if (pOper->fpSet.resetStateFn != NULL) code = pOper->fpSet.resetStateFn(pOper);
    pOper->status = OP_NOT_OPENED;
    pOper->resultInfo.totalRows = 0;
  }
  for (int32_t i = 0; code == TSDB_CODE_SUCCESS && i < pOper->numOfDownstream; ++i) {
    if (streamTimeAlignOperatorContains(pOper->pDownstream[i], pHost)) {
      code = streamResetTimeAlignAboveHost(pOper->pDownstream[i], pHost);
    } else if (pOper->operatorType == QUERY_NODE_PHYSICAL_PLAN_DYN_QUERY_CTRL) {
      code = clearStatesForOperator(pOper->pDownstream[i]);
    }
  }
  return code;
}

bool qStreamTimeAlignBatchSupported(qTaskInfo_t tInfo) {
  SExecTaskInfo* pTaskInfo = tInfo;
  if (pTaskInfo == NULL) return false;
  if (!pTaskInfo->timeAlignBatchChecked) {
    pTaskInfo->timeAlignBatchSafe = streamTimeAlignBatchPlanEligible(pTaskInfo);
    pTaskInfo->timeAlignBatchChecked = true;
  }
  return pTaskInfo->timeAlignBatchSafe && streamTimeAlignBatchRequestEligible(pTaskInfo);
}

static void streamTimeAlignRequestStatAdd(uint64_t* pValue, uint64_t delta) {
  *pValue = UINT64_MAX - *pValue < delta ? UINT64_MAX : *pValue + delta;
}

int32_t qStreamTimeAlignBatchBegin(qTaskInfo_t tInfo, int32_t firstWinIdx, int32_t endWinIdxExclusive) {
  SExecTaskInfo* pTaskInfo = tInfo;
  if (pTaskInfo == NULL || pTaskInfo->pRoot == NULL || pTaskInfo->pStreamRuntimeInfo == NULL ||
      !pTaskInfo->timeAlignBatchSafe || pTaskInfo->timeAlignBatchHost == NULL ||
      pTaskInfo->timeAlignBatchActive) {
    return TSDB_CODE_INVALID_PARA;
  }

  SStreamRuntimeFuncInfo* pRuntime = &pTaskInfo->pStreamRuntimeInfo->funcInfo;
  if (pRuntime->isMultiGroupCalc || pRuntime->withExternalWindow || pRuntime->pStreamPesudoFuncVals == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  int32_t nWin = taosArrayGetSize(pRuntime->pStreamPesudoFuncVals);
  if (firstWinIdx < 0 || endWinIdxExclusive <= firstWinIdx || endWinIdxExclusive > nWin) {
    return TSDB_CODE_INVALID_PARA;
  }

  STimeWindow envelope = {0};
  int64_t     prevStart = 0;
  for (int32_t i = firstWinIdx; i < endWinIdxExclusive; ++i) {
    const SSTriggerCalcParam* pParam = taosArrayGet(pRuntime->pStreamPesudoFuncVals, i);
    if (pParam == NULL || pParam->wstart != pParam->wend ||
        (i > firstWinIdx && pParam->wstart <= prevStart)) {
      return TSDB_CODE_INVALID_PARA;
    }
    if (i == firstWinIdx) {
      envelope.skey = pParam->wstart;
      envelope.ekey = pParam->wend;
    } else {
      envelope.ekey = pParam->wend;
    }
    prevStart = pParam->wstart;
  }

  const SSTriggerCalcParam* pFirst = taosArrayGet(pRuntime->pStreamPesudoFuncVals, firstWinIdx);
  SStreamTimeAlignRequestStats* pStats = &pTaskInfo->pStreamRuntimeInfo->timeAlignStats;
  streamTimeAlignRequestStatAdd(&pStats->batchSegmentCount, 1);
  streamTimeAlignRequestStatAdd(&pStats->batchSelectedWindowCount,
                                (uint64_t)(endWinIdxExclusive - firstWinIdx));
  pTaskInfo->timeAlignBatchActive = true;
  pTaskInfo->timeAlignBatchWindow = (STimeWindow){.skey = pFirst->wstart, .ekey = pFirst->wend};
  pTaskInfo->timeAlignBatchEnvelope = envelope;
  pRuntime->curIdx = firstWinIdx;
  pRuntime->curOutIdx = firstWinIdx;
  return TSDB_CODE_SUCCESS;
}

int32_t qStreamTimeAlignBatchAdvance(qTaskInfo_t tInfo, int32_t nextWinIdx) {
  SExecTaskInfo* pTaskInfo = tInfo;
  if (pTaskInfo == NULL || pTaskInfo->pRoot == NULL || pTaskInfo->pStreamRuntimeInfo == NULL ||
      !pTaskInfo->timeAlignBatchActive || pTaskInfo->timeAlignBatchHost == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }

  SStreamRuntimeFuncInfo* pRuntime = &pTaskInfo->pStreamRuntimeInfo->funcInfo;
  int32_t nWin = taosArrayGetSize(pRuntime->pStreamPesudoFuncVals);
  if (nextWinIdx < 0 || nextWinIdx >= nWin) return TSDB_CODE_INVALID_PARA;
  const SSTriggerCalcParam* pParam = taosArrayGet(pRuntime->pStreamPesudoFuncVals, nextWinIdx);
  if (pParam == NULL || pParam->wstart != pParam->wend) return TSDB_CODE_INVALID_PARA;

  int64_t self = taosGetSelfPthreadId();
  taosWLockLatch(&pTaskInfo->lock);
  int64_t previousOwner = atomic_val_compare_exchange_64(&pTaskInfo->owner, 0, self);
  taosWUnLockLatch(&pTaskInfo->lock);
  if (previousOwner != 0) return TSDB_CODE_QRY_IN_EXEC;

  pTaskInfo->timeAlignBatchWindow = (STimeWindow){.skey = pParam->wstart, .ekey = pParam->wend};
  pRuntime->curIdx = nextWinIdx;
  pRuntime->curOutIdx = nextWinIdx;
  pRuntime->statementTimeNs = 0;
  int32_t code = streamResetTimeAlignAboveHost(pTaskInfo->pRoot, pTaskInfo->timeAlignBatchHost);
  atomic_store_64(&pTaskInfo->owner, 0);
  return code;
}

void qStreamTimeAlignBatchEnd(qTaskInfo_t tInfo) {
  SExecTaskInfo* pTaskInfo = tInfo;
  if (pTaskInfo == NULL) return;
  if (pTaskInfo->timeAlignBatchActive && pTaskInfo->pStreamRuntimeInfo != NULL &&
      pTaskInfo->timeAlignBatchHost != NULL) {
    uint64_t peak = virtualScanTimeAlignBatchCarryPeak(pTaskInfo->timeAlignBatchHost);
    SStreamTimeAlignRequestStats* pStats = &pTaskInfo->pStreamRuntimeInfo->timeAlignStats;
    pStats->batchCarryPeakBytes = TMAX(pStats->batchCarryPeakBytes, peak);
  }
  pTaskInfo->timeAlignBatchActive = false;
  pTaskInfo->timeAlignBatchWindow = (STimeWindow){0};
  pTaskInfo->timeAlignBatchEnvelope = (STimeWindow){0};
}

bool qStreamTimeAlignBatchStopRequested(qTaskInfo_t tInfo) {
  SExecTaskInfo* pTaskInfo = tInfo;
  return pTaskInfo != NULL && pTaskInfo->timeAlignBatchActive &&
         virtualScanTimeAlignBatchStopRequested(pTaskInfo->timeAlignBatchHost);
}

int32_t streamClearStatesForOperators(qTaskInfo_t tInfo) {
  int32_t        code = 0;
  SExecTaskInfo* pTaskInfo = (SExecTaskInfo*)tInfo;

  // Operator state belongs to the thread that claimed the task: a sort's whole
  // paged spill buffer, an aggregate's hash table, filled window buffers. Reset
  // frees that state (resetSortOperState -> tsortDestroySortHandle ->
  // destroyDiskbasedBuf), so running it while streamExecuteTask() owns the task
  // hands the running operators freed memory: the spill page blocks get reused
  // and the next decode trusts a length that now belongs to another allocation
  // (TD-7207665826, SIGSEGV in __memcpy_ssse3).
  //
  // Claim the task for the reset exactly like qResetStreamDimensionScan() and
  // qClearStreamDimensionPreparation() do: the claim and streamExecuteTask()'s
  // claim are both compare-exchange under this latch, so they cannot interleave,
  // and an execution that arrives during the reset reports TSDB_CODE_QRY_IN_EXEC
  // instead of driving operators whose state is being torn down. The latch is
  // released before the reset walk, so it is never held across operator teardown
  // (that would put this path in a lock order with the TMQ table list updates
  // that take the same latch).
  int64_t self = taosGetSelfPthreadId();
  taosWLockLatch(&pTaskInfo->lock);
  int64_t previousOwner = atomic_val_compare_exchange_64(&pTaskInfo->owner, 0, self);
  if (previousOwner == 0) {
    // Clear a previous error while still under the latch. streamExecuteTask() /
    // qExecTask() read pTaskInfo->code through isTaskKilled() under the shared
    // latch *before* their CAS: clearing the code after the unlock would let an
    // execution that arrives in that window see the stale error and return it
    // without ever reaching the CAS. Clearing it under the write latch makes
    // such an execution observe success and fall through to the CAS, which then
    // reports QRY_IN_EXEC as documented. The operator teardown below still runs
    // outside the latch.
    pTaskInfo->code = TSDB_CODE_SUCCESS;
  }
  taosWUnLockLatch(&pTaskInfo->lock);
  if (previousOwner != 0) {
    qError("%s execTask is executed by thread:%" PRId64 ", refuse to reset operator state", GET_TASKID(pTaskInfo),
           previousOwner);
    return TSDB_CODE_QRY_IN_EXEC;
  }

  qStreamTimeAlignBatchEnd(pTaskInfo);
  SOperatorInfo* pOper = pTaskInfo->pRoot;
  if (pTaskInfo->pStreamRuntimeInfo != NULL) {
    pTaskInfo->pStreamRuntimeInfo->funcInfo.statementTimeNs = 0;
  }
  // Increment stream generation so scalar remote value caches are invalidated
  if (pTaskInfo->pSubJobCtx) {
    pTaskInfo->pSubJobCtx->streamGen++;
    // Propagate gen via dedicated funcInfo.streamGen field so vnode readers
    // (reached via Exchange) can detect new trigger events and invalidate
    // their scalar subquery caches.
    if (pTaskInfo->pStreamRuntimeInfo) {
      pTaskInfo->pStreamRuntimeInfo->funcInfo.streamGen = pTaskInfo->pSubJobCtx->streamGen;
    }
  }
  code = clearStatesForOperator(pOper);
  atomic_store_64(&pTaskInfo->owner, 0);
  return code;
}

int32_t streamExecuteTask(qTaskInfo_t tInfo, SSDataBlock** ppRes, bool* finished) {
  SExecTaskInfo* pTaskInfo = (SExecTaskInfo*)tInfo;
  int64_t        threadId = taosGetSelfPthreadId();
  int64_t        curOwner = 0;

  *ppRes = NULL;

  // todo extract method
  taosRLockLatch(&pTaskInfo->lock);
  bool isKilled = isTaskKilled(pTaskInfo);
  if (isKilled) {
    // clearStreamBlock(pTaskInfo->pRoot);
    qDebug("%s already killed, abort", GET_TASKID(pTaskInfo));

    taosRUnLockLatch(&pTaskInfo->lock);
    return pTaskInfo->code;
  }

  // Claim ownership atomically. A plain check-then-store under the shared
  // latch let two callers run the same operator tree, and let
  // streamClearStatesForOperators() free operator state (a sort's paged spill
  // buffer, an aggregate's hash table) under a running execution
  // (TD-7207665826). The reset path claims this field the same way, under the
  // same latch, so the two can no longer interleave. A loser reports the busy
  // code only to its caller: writing it into the shared task state would make
  // the owner's successful execution return QRY_IN_EXEC.
  if ((curOwner = atomic_val_compare_exchange_64(&pTaskInfo->owner, 0, threadId)) != 0) {
    qError("%s-%p execTask is now executed by thread:%p", GET_TASKID(pTaskInfo), pTaskInfo, (void*)curOwner);

    taosRUnLockLatch(&pTaskInfo->lock);
    return TSDB_CODE_QRY_IN_EXEC;
  }
  taosRUnLockLatch(&pTaskInfo->lock);

  // Stream compute tasks in the community build run via streamRunner ->
  // streamExecuteTask, bypassing qworker (which also calls this).  Set the
  // thread-local scalar context here so scalar subqueries embedded in the
  // stream operator (e.g. WHERE ts >= (SELECT ...)) can find their subJobCtx.
  setTaskScalarExtraInfo(tInfo);
  SStreamRuntimeFuncInfo* pStream = GET_STM_RTINFO(pTaskInfo);
  if (pStream != NULL && pStream->statementTimeNs == 0) {
    pStream->statementTimeNs = taosGetTimestampNs();
  }

  if (pTaskInfo->cost.start == 0) {
    pTaskInfo->cost.start = taosGetTimestampUs();
  }

  // error occurs, record the error code and return to client
  int32_t ret = setjmp(pTaskInfo->env);
  if (ret != TSDB_CODE_SUCCESS) {
    pTaskInfo->code = ret;
    resetOperatorExecDepth(pTaskInfo->pRoot);
    qClearStreamFetchRuntime(pTaskInfo->pStreamRuntimeInfo);
    (void)cleanUpUdfs();
    qDebug("%s task abort due to error/cancel occurs, code:%s", GET_TASKID(pTaskInfo), tstrerror(pTaskInfo->code));
    atomic_store_64(&pTaskInfo->owner, 0);
    return pTaskInfo->code;
  }

  qDebug("%s execTask is launched", GET_TASKID(pTaskInfo));

  int64_t st = taosGetTimestampUs();

  int32_t code = pTaskInfo->pRoot->fpSet.getNextFn(pTaskInfo->pRoot, ppRes);
  if (code) {
    pTaskInfo->code = code;
    qError("%s failed at line %d, code:%s %s", __func__, __LINE__, tstrerror(code), GET_TASKID(pTaskInfo));
  } else {
    *finished = *ppRes == NULL;
    code = blockDataCheck(*ppRes);
  }
  if (code) {
    pTaskInfo->code = code;
    qError("%s failed at line %d, code:%s %s", __func__, __LINE__, tstrerror(code), GET_TASKID(pTaskInfo));
  }

  uint64_t el = (taosGetTimestampUs() - st);

  pTaskInfo->cost.elapsedTime += el;

  (void)cleanUpUdfs();

  int32_t  current = (*ppRes != NULL) ? (*ppRes)->info.rows : 0;
  uint64_t total = pTaskInfo->pRoot->resultInfo.totalRows;

  qDebug("%s task suspended, %d rows returned, total:%" PRId64 " rows, in sinkNode:%d, elapsed:%.2f ms",
         GET_TASKID(pTaskInfo), current, total, 0, el / 1000.0);

  atomic_store_64(&pTaskInfo->owner, 0);
  return pTaskInfo->code;
}

bool streamTaskIsSubquery(qTaskInfo_t task) {
  const SExecTaskInfo* info = task;
  return info && info->pSubplan && info->pSubplan->streamSubquery;
}

bool streamTaskIsScalarSubquery(qTaskInfo_t task) {
  const SExecTaskInfo* info = task;
  return info && info->pSubplan && info->pSubplan->streamScalarSubquery;
}

int32_t streamExecuteScalarTask(qTaskInfo_t task, SSDataBlock** result, bool* finished) {
  SSDataBlock* candidate = NULL;
  int32_t code = TSDB_CODE_SUCCESS;
  *result = NULL;
  *finished = false;
  while (!*finished) {
    SSDataBlock* block = NULL;
    code = streamExecuteTask(task, &block, finished);
    if (code != TSDB_CODE_SUCCESS) break;
    if (block == NULL || block->info.rows == 0) continue;
    if (candidate || block->info.rows > 1) {
      code = TSDB_CODE_PAR_INVALID_SCALAR_SUBQ_RES_ROWS;
      break;
    }
    // getNext can reuse the block while we check for a second result row.
    code = createOneDataBlock(block, true, &candidate);
    if (code != TSDB_CODE_SUCCESS) break;
  }
  if (code == TSDB_CODE_SUCCESS) {
    *result = candidate;
  } else {
    blockDataDestroy(candidate);
  }
  return code;
}

// void streamSetTaskRuntimeInfo(qTaskInfo_t tinfo, SStreamRuntimeInfo* pStreamRuntimeInfo) {
//   SExecTaskInfo* pTaskInfo = (SExecTaskInfo*)tinfo;
//   pTaskInfo->pStreamRuntimeInfo = pStreamRuntimeInfo;
// }

int32_t qStreamCreateTableListForReader(void* pVnode, uint64_t suid, uint64_t uid, int8_t tableType,
                                        SNodeList* pGroupTags, bool groupSort, SNode* pTagCond, SNode* pTagIndexCond,
                                        SStorageAPI* storageAPI, void** pTableListInfo, SHashObj* groupIdMap,
                                        SHashObj* partitionInputs) {
  int32_t code = 0;                                        
  if (*pTableListInfo != NULL) {
    qDebug("table list already exists, no need to create again");
    goto end;
  }
  STableListInfo* pList = tableListCreate();
  if (pList == NULL) {
    qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(terrno));
    code = terrno;
    goto end;
  }

  pList->partitionInputs = partitionInputs;
  SScanPhysiNode pScanNode = {.suid = suid, .uid = uid, .tableType = tableType};
  SReadHandle    pHandle = {.vnode = pVnode, .version = -1};
  SExecTaskInfo  pTaskInfo = {.id.str = "", .storageAPI = *storageAPI};

  code = createScanTableListInfo(&pScanNode, pGroupTags, groupSort, &pHandle, pList, pTagCond, pTagIndexCond, &pTaskInfo, groupIdMap);
  if (code != 0) {
    tableListDestroy(pList);
    qError("failed to createScanTableListInfo, code:%s", tstrerror(code));
    goto end;
  }
  *pTableListInfo = pList;

end:
  return code;
}

static int32_t doFilterTableByTagCond(void* pVnode, STableListInfo* pListInfo, SArray* pUidList, int64_t version,
                                      SNode* pTagCond, SStorageAPI* pStorageAPI) {
  // WAL readers have no metadata transaction; keep txnId 0 and the caller's WAL version.
  int32_t code = doFilterByTagCond(pListInfo->idInfo.suid, pUidList, version, pTagCond, pVnode, SFLT_NOT_INDEX,
                                   pStorageAPI, NULL, 0, pListInfo);
  if (code != 0) {
    return code;
  }
  int32_t numOfTables = taosArrayGetSize(pUidList);
  for (int i = 0; i < numOfTables; i++) {
    void* tmp = taosArrayGet(pUidList, i);
    if (tmp == NULL) {
      return terrno;
    }
    STableKeyInfo info = {.uid = *(uint64_t*)tmp, .groupId = 0};

    void* p = taosArrayPush(((STableListInfo*)pListInfo)->pTableList, &info);
    if (p == NULL) {
      return terrno;
    }
  }
  return code;
}

int32_t qStreamFilterTableListForReader(void* pVnode, SArray* uidList, int64_t version, SNodeList* pGroupTags,
                                        SNode* pTagCond, SNode* pTagIndexCond, SStorageAPI* storageAPI,
                                        SHashObj* groupIdMap, uint64_t suid, SArray** tableList,
                                        SHashObj* partitionInputs) {
  int32_t code = TSDB_CODE_SUCCESS;
  SArray* uidListCopy = NULL;
  STableListInfo* pList = tableListCreate();
  if (pList == NULL) {
    code = terrno;
    goto end;
  }
  pList->partitionInputs = partitionInputs;
  uidListCopy = taosArrayDup(uidList, NULL);
  if (uidListCopy == NULL) {
    code = terrno;
    goto end;
  }
  SScanPhysiNode pScanNode = {.suid = suid, .tableType = TD_SUPER_TABLE};
  SReadHandle    pHandle = {.vnode = pVnode, .version = version};

  pList->idInfo.suid = suid;
  pList->idInfo.tableType = TD_SUPER_TABLE;
  code = doFilterTableByTagCond(pVnode, pList, uidList, version, pTagCond, storageAPI);
  if (code != TSDB_CODE_SUCCESS) {
    goto end;
  }                                              
  code = buildGroupIdMapForAllTables(pList, &pHandle, &pScanNode, pGroupTags, false, NULL, storageAPI, groupIdMap,
                                     false);
  if (code != TSDB_CODE_SUCCESS) {
    goto end;
  }
  *tableList = pList->pTableList;
  pList->pTableList = NULL;

  taosArrayClear(uidList);
  for (int32_t i = 0; i < taosArrayGetSize(uidListCopy); i++){
    void* tmp = taosArrayGet(uidListCopy, i);
    if (tmp == NULL) {
      continue;
    }
    int32_t* slot = taosHashGet(pList->map, tmp, LONG_BYTES);
    if (slot == NULL) {
      if (taosArrayPush(uidList, tmp) == NULL) {
        code = terrno;
        goto end;
      }
    }
  }
end:
  taosArrayDestroy(uidListCopy);
  tableListDestroy(pList);
  return code;
}

// int32_t qStreamGetGroupIndex(void* pTableListInfo, int64_t gid, TdThreadRwlock* lock) {
//   int32_t index = -1;
//   (void)taosThreadRwlockRdlock(lock);
//   if (((STableListInfo*)pTableListInfo)->groupOffset == NULL){
//     index = 0;
//     goto end;
//   }
//   for (int32_t i = 0; i < ((STableListInfo*)pTableListInfo)->numOfOuputGroups; ++i) {
//     int32_t offset = ((STableListInfo*)pTableListInfo)->groupOffset[i];

//     STableKeyInfo* pKeyInfo = taosArrayGet(((STableListInfo*)pTableListInfo)->pTableList, offset);
//     if (pKeyInfo != NULL && pKeyInfo->groupId == gid) {
//       index = i;
//       goto end;
//     }
//   }
// end:
//   (void)taosThreadRwlockUnlock(lock);
//   return index;
// }

void qStreamDestroyTableList(void* pTableListInfo) { tableListDestroy(pTableListInfo); }
SArray*  qStreamGetTableListArray(void* pTableListInfo) {
  STableListInfo* pList = pTableListInfo;
  return pList->pTableList;
}

int32_t qStreamFilter(SSDataBlock* pBlock, void* pFilterInfo, SColumnInfoData** pRet) { return doFilter(pBlock, pFilterInfo, NULL, pRet); }

void streamDestroyExecTask(qTaskInfo_t tInfo) {
  qDebug("streamDestroyExecTask called, task:%p", tInfo);
  qDestroyTask(tInfo);
}

int32_t streamCalcOneScalarExpr(SNode* pExpr, SScalarParam* pDst, const SStreamRuntimeFuncInfo* pExtraParams) {
  return streamCalcOneScalarExprInRange(pExpr, pDst, -1, -1, pExtraParams);
}

int32_t streamCalcOneScalarExprInRange(SNode* pExpr, SScalarParam* pDst, int32_t rowStartIdx, int32_t rowEndIdx,
                                       const SStreamRuntimeFuncInfo* pExtraParams) {
  int32_t      code = 0;
  SNode*       pNode = NULL;
  SNodeList*   pList = NULL;
  SExprInfo*   pExprInfo = NULL;
  int32_t      numOfExprs = 1;
  int32_t*     offset = NULL;
  STargetNode* pTargetNode = NULL;
  code = nodesMakeNode(QUERY_NODE_TARGET, (SNode**)&pTargetNode);
  if (code == 0) {
    code = nodesCloneNode(pExpr, &pNode);
  }

  if (code == 0) {
    pTargetNode->dataBlockId = 0;
    pTargetNode->pExpr = pNode;
    pTargetNode->slotId = 0;
  }
  if (code == 0) {
    code = nodesMakeList(&pList);
  }
  if (code == 0) {
    code = nodesListAppend(pList, (SNode*)pTargetNode);
  }
  if (code == 0) {
    pNode = NULL;
    code = createExprInfo(pList, NULL, &pExprInfo, &numOfExprs);
  }

  if (code == 0) {
    const char* pVal = NULL;
    int32_t     len = 0;
    SNode*      pSclNode = NULL;
    switch (pExprInfo->pExpr->nodeType) {
      case QUERY_NODE_FUNCTION:
        pSclNode = (SNode*)pExprInfo->pExpr->_function.pFunctNode;
        break;
      case QUERY_NODE_OPERATOR:
        pSclNode = pExprInfo->pExpr->_optrRoot.pRootNode;
        break;
      default:
        code = TSDB_CODE_OPS_NOT_SUPPORT;
        break;
    }
    SArray*     pBlockList = taosArrayInit(2, POINTER_BYTES);
    SSDataBlock block = {0};
    block.info.rows = 1;
    SSDataBlock* pBlock = &block;
    void*        tmp = taosArrayPush(pBlockList, &pBlock);
    if (tmp == NULL) {
      code = terrno;
    }
    if (code == 0) {
      gTaskScalarExtra.pStreamInfo = (void*)pExtraParams;
      gTaskScalarExtra.pStreamRange = NULL;
      code = scalarCalculateInRange(pSclNode, pBlockList, pDst, rowStartIdx, rowEndIdx, &gTaskScalarExtra);
    }
    taosArrayDestroy(pBlockList);
  }
  nodesDestroyList(pList);
  if (pExprInfo != NULL) {
    destroyExprInfo(pExprInfo, numOfExprs);
    taosMemoryFreeClear(pExprInfo);
  } else if (code != TSDB_CODE_SUCCESS) {
    qDebug("skip cleanup for null stream scalar expr info, code:%s, numOfExprs:%d", tstrerror(code), numOfExprs);
  }
  return code;
}

int32_t streamForceOutput(qTaskInfo_t tInfo, SSDataBlock** pRes, int32_t winIdx) {
  SExecTaskInfo* pTaskInfo = (SExecTaskInfo*)tInfo;
  const SArray*  pForceOutputCols = pTaskInfo->pStreamRuntimeInfo->pForceOutputCols;
  int32_t        code = 0;
  SNode*         pNode = NULL;
  if (!pForceOutputCols) return 0;
  if (!*pRes) {
    code = createDataBlock(pRes);
  }

  if (code == 0 && (!(*pRes)->pDataBlock || (*pRes)->pDataBlock->size == 0)) {
    int32_t idx = 0;
    for (int32_t i = 0; i < pForceOutputCols->size; ++i) {
      SStreamOutCol*  pCol = (SStreamOutCol*)taosArrayGet(pForceOutputCols, i);
      SColumnInfoData colInfo = createColumnInfoData(pCol->type.type, pCol->type.bytes, idx++);
      colInfo.info.precision = pCol->type.precision;
      colInfo.info.scale = pCol->type.scale;
      code = blockDataAppendColInfo(*pRes, &colInfo);
      if (code != 0) break;
    }
  }

  code = blockDataEnsureCapacity(*pRes, (*pRes)->info.rows + 1);
  if (code != TSDB_CODE_SUCCESS) {
    qError("failed to ensure capacity for force output, code:%s", tstrerror(code));
    return code;
  }

  // loop all exprs for force output, execute all exprs
  int32_t idx = 0;
  int32_t rowIdx = (*pRes)->info.rows;
  int32_t tmpWinIdx = pTaskInfo->pStreamRuntimeInfo->funcInfo.curIdx;
  pTaskInfo->pStreamRuntimeInfo->funcInfo.curIdx = winIdx;
  for (int32_t i = 0; i < pForceOutputCols->size; ++i) {
    SScalarParam   dst = {0};
    SStreamOutCol* pCol = (SStreamOutCol*)taosArrayGet(pForceOutputCols, i);
    code = nodesStringToNode(pCol->expr, &pNode);
    if (code != 0) break;
    SColumnInfoData* pInfo = taosArrayGet((*pRes)->pDataBlock, idx);
    if (nodeType(pNode) == QUERY_NODE_VALUE) {
      void* p = nodesGetValueFromNode((SValueNode*)pNode);
      code = colDataSetVal(pInfo, rowIdx, p, ((SValueNode*)pNode)->isNull);
    } else {
      dst.columnData = pInfo;
      dst.numOfRows = rowIdx;
      dst.colAlloced = false;
      code = streamCalcOneScalarExprInRange(pNode, &dst, rowIdx, rowIdx, &pTaskInfo->pStreamRuntimeInfo->funcInfo);
    }
    ++idx;
    // TODO sclFreeParam(&dst);
    nodesDestroyNode(pNode);
    if (code != 0) break;
  }
  if (code == TSDB_CODE_SUCCESS) {
    (*pRes)->info.rows++;
  }
  pTaskInfo->pStreamRuntimeInfo->funcInfo.curIdx = tmpWinIdx;
  return code;
}

int32_t streamCalcOutputTbName(SNode* pExpr, char* tbname, SStreamRuntimeFuncInfo* pStreamRuntimeInfo) {
  int32_t      code = 0;
  const char*  pVal = NULL;
  SScalarParam dst = {0};
  int32_t      len = 0;
  int32_t      nextIdx = pStreamRuntimeInfo->curIdx;
  pStreamRuntimeInfo->curIdx = 0;  // always use the first window to calc tbname
  if (pStreamRuntimeInfo->outNormalTable != NULL) {
    tstrncpy(tbname, pStreamRuntimeInfo->outNormalTable, TSDB_DB_NAME_LEN + TSDB_TABLE_NAME_LEN + 1);
    return code;
  }
  // execute the expr
  switch (pExpr->type) {
    case QUERY_NODE_VALUE: {
      SValueNode* pValue = (SValueNode*)pExpr;
      int32_t     type = pValue->node.resType.type;
      if (!IS_STR_DATA_TYPE(type)) {
        qError("invalid sub tb expr with non-str type");
        code = TSDB_CODE_INVALID_PARA;
        break;
      }
      void* pTmp = nodesGetValueFromNode((SValueNode*)pExpr);
      if (pTmp == NULL) {
        qError("invalid sub tb expr with null value");
        code = TSDB_CODE_INVALID_PARA;
        break;
      }
      pVal = varDataVal(pTmp);
      len = varDataLen(pTmp);
    } break;
    case QUERY_NODE_FUNCTION: {
      SFunctionNode* pFunc = (SFunctionNode*)pExpr;
      if (!IS_STR_DATA_TYPE(pFunc->node.resType.type)) {
        qError("invalid sub tb expr with non-str type func");
        code = TSDB_CODE_INVALID_PARA;
        break;
      }
      SColumnInfoData* pCol = taosMemoryCalloc(1, sizeof(SColumnInfoData));
      if (!pCol) {
        code = terrno;
        qError("failed to allocate col info data at: %s, %d", __func__, __LINE__);
        break;
      }

      pCol->hasNull = true;
      pCol->info.type = ((SExprNode*)pExpr)->resType.type;
      pCol->info.colId = 0;
      pCol->info.bytes = ((SExprNode*)pExpr)->resType.bytes;
      pCol->info.precision = ((SExprNode*)pExpr)->resType.precision;
      pCol->info.scale = ((SExprNode*)pExpr)->resType.scale;
      code = colInfoDataEnsureCapacity(pCol, 1, true);
      if (code != 0) {
        qError("failed to ensure capacity for col info data at: %s, %d", __func__, __LINE__);
        taosMemoryFree(pCol);
        break;
      }
      dst.columnData = pCol;
      dst.numOfRows = 1;
      dst.colAlloced = true;
      code = streamCalcOneScalarExpr(pExpr, &dst, pStreamRuntimeInfo);
      if (colDataIsNull_var(dst.columnData, 0)) {
        qInfo("invalid sub tb expr with null value");
        code = TSDB_CODE_MND_STREAM_TBNAME_CALC_FAILED;
      }
      if (code == 0) {
        pVal = varDataVal(colDataGetVarData(dst.columnData, 0));
        len = varDataLen(colDataGetVarData(dst.columnData, 0));
      }
    } break;
    default:
      qError("wrong subtable expr with type: %d", pExpr->type);
      code = TSDB_CODE_OPS_NOT_SUPPORT;
      break;
  }
  if (code == 0) {
    if (!pVal || len == 0) {
      qError("tbname generated with no characters which is not allowed");
      code = TSDB_CODE_INVALID_PARA;
    }
    if(len > TSDB_TABLE_NAME_LEN - 1) {
      qError("tbname generated with too long characters, max allowed is %d, got %d, truncated.", TSDB_TABLE_NAME_LEN - 1, len);
      len = TSDB_TABLE_NAME_LEN - 1;
    }

    memcpy(tbname, pVal, len);
    tbname[len] = '\0';  // ensure null terminated
    if (NULL != strchr(tbname, '.')) {
      code = TSDB_CODE_PAR_INVALID_IDENTIFIER_NAME;
      qError("tbname generated with invalid characters, '.' is not allowed");
    }
  }
  // TODO free dst
  sclFreeParam(&dst);
  pStreamRuntimeInfo->curIdx = nextIdx; // restore
  return code;
}

void destroyStreamInserterParam(SStreamInserterParam* pParam) {
  if (pParam) {
    if (pParam->tbname) {
      taosMemFree(pParam->tbname);
      pParam->tbname = NULL;
    }
    if (pParam->stbname) {
      taosMemFree(pParam->stbname);
      pParam->stbname = NULL;
    }
    if (pParam->dbFName) {
      taosMemFree(pParam->dbFName);
      pParam->dbFName = NULL;
    }
    if (pParam->pFields) {
      taosArrayDestroy(pParam->pFields);
      pParam->pFields = NULL;
    }
    if (pParam->pFullFields) {
      taosArrayDestroy(pParam->pFullFields);
      pParam->pFullFields = NULL;
    }
    if (pParam->pFullColCids) {
      taosArrayDestroy(pParam->pFullColCids);
      pParam->pFullColCids = NULL;
    }
    if (pParam->pTagFields) {
      taosArrayDestroy(pParam->pTagFields);
      pParam->pTagFields = NULL;
    }
    if (pParam->colCids) {
      taosArrayDestroy(pParam->colCids);
      pParam->colCids = NULL;
    }
    if (pParam->tagCids) {
      taosArrayDestroy(pParam->tagCids);
      pParam->tagCids = NULL;
    }
    taosMemFree(pParam);
  }
}

int32_t cloneStreamInserterParam(SStreamInserterParam** ppDst, SStreamInserterParam* pSrc) {
  int32_t code = 0, lino = 0;
  if (ppDst == NULL || pSrc == NULL) {
    TAOS_CHECK_EXIT(TSDB_CODE_INVALID_PARA);
  }
  *ppDst = (SStreamInserterParam*)taosMemoryCalloc(1, sizeof(SStreamInserterParam));
  TSDB_CHECK_NULL(*ppDst, code, lino, _exit, terrno);

  (*ppDst)->suid = pSrc->suid;
  (*ppDst)->sver = pSrc->sver;
  (*ppDst)->tbType = pSrc->tbType;
  (*ppDst)->tbname = taosStrdup(pSrc->tbname);
  TSDB_CHECK_NULL((*ppDst)->tbname, code, lino, _exit, terrno);

  if (pSrc->stbname) {
    (*ppDst)->stbname = taosStrdup(pSrc->stbname);
    TSDB_CHECK_NULL((*ppDst)->stbname, code, lino, _exit, terrno);
  }

  (*ppDst)->dbFName = taosStrdup(pSrc->dbFName);
  TSDB_CHECK_NULL((*ppDst)->dbFName, code, lino, _exit, terrno);

  (*ppDst)->pSinkHandle = pSrc->pSinkHandle;  // don't need clone and free

  if (pSrc->pFields && pSrc->pFields->size > 0) {
    (*ppDst)->pFields = taosArrayDup(pSrc->pFields, NULL);
    TSDB_CHECK_NULL((*ppDst)->pFields, code, lino, _exit, terrno);
  } else {
    (*ppDst)->pFields = NULL;
  }

  if (pSrc->pFullFields && pSrc->pFullFields->size > 0) {
    (*ppDst)->pFullFields = taosArrayDup(pSrc->pFullFields, NULL);
    TSDB_CHECK_NULL((*ppDst)->pFullFields, code, lino, _exit, terrno);
  } else {
    (*ppDst)->pFullFields = NULL;
  }

  if (pSrc->pFullColCids && pSrc->pFullColCids->size > 0) {
    (*ppDst)->pFullColCids = taosArrayDup(pSrc->pFullColCids, NULL);
    TSDB_CHECK_NULL((*ppDst)->pFullColCids, code, lino, _exit, terrno);
  } else {
    (*ppDst)->pFullColCids = NULL;
  }
  
  if (pSrc->pTagFields && pSrc->pTagFields->size > 0) {
    (*ppDst)->pTagFields = taosArrayDup(pSrc->pTagFields, NULL);
    TSDB_CHECK_NULL((*ppDst)->pTagFields, code, lino, _exit, terrno);
  } else {
    (*ppDst)->pTagFields = NULL;
  }

  if (pSrc->colCids && pSrc->colCids->size > 0) {
    (*ppDst)->colCids = taosArrayDup(pSrc->colCids, NULL);
    TSDB_CHECK_NULL((*ppDst)->colCids, code, lino, _exit, terrno);
  } else {
    (*ppDst)->colCids = NULL;
  }

  if (pSrc->tagCids && pSrc->tagCids->size > 0) {
    (*ppDst)->tagCids = taosArrayDup(pSrc->tagCids, NULL);
    TSDB_CHECK_NULL((*ppDst)->tagCids, code, lino, _exit, terrno);
  } else {
    (*ppDst)->tagCids = NULL;
  }

_exit:

  if (code != 0) {
    if (*ppDst) {
      destroyStreamInserterParam(*ppDst);
      *ppDst = NULL;
    }
    
    stError("%s failed at line %d, error:%s", __FUNCTION__, lino, tstrerror(code));
  }
  return code;
}

int32_t dropStreamTable(SMsgCb* pMsgCb, void* pOutput, SSTriggerDropRequest* pReq) {
  return doDropStreamTable(pMsgCb, pOutput, pReq);
}

int32_t dropStreamTableByTbName(SMsgCb* pMsgCb, void* pOutput, SSTriggerDropRequest* pReq, char* tbName) {
  return doDropStreamTableByTbName(pMsgCb, pOutput, pReq, tbName);
}

int32_t qFilterTableList(void* pVnode, SArray* uidList, int64_t version, SNode* node, void* pTaskInfo, uint64_t suid) {
  int32_t         code = TSDB_CODE_SUCCESS;
  SExecTaskInfo*  pExecTaskInfo = (SExecTaskInfo*)pTaskInfo;

  if (NULL == pExecTaskInfo) {
    return TSDB_CODE_INVALID_PARA;
  }

  SNode* pTagCond = node == NULL ? NULL : ((SSubplan*)node)->pTagCond;
  code = doFilterByTagCond(suid, uidList, version, pTagCond, pVnode, SFLT_NOT_INDEX, &pExecTaskInfo->storageAPI,
                           NULL, pExecTaskInfo->txnId, NULL);
  if (code != TSDB_CODE_SUCCESS) {
    goto end;
  }
end:
  return code;
}

bool isTrueForSatisfied(const STrueForInfo* pTrueForInfo, int64_t skey, int64_t ekey, int64_t count) {
  if (pTrueForInfo == NULL) {
    return true;
  }

  uint64_t elapsed = ekey >= skey ? (uint64_t)ekey - (uint64_t)skey : (uint64_t)skey - (uint64_t)ekey;
  bool durationSatisfied = (pTrueForInfo->duration <= 0) || (elapsed >= (uint64_t)pTrueForInfo->duration);
  bool countSatisfied = (pTrueForInfo->count <= 0) || (count >= pTrueForInfo->count);
  switch (pTrueForInfo->trueForType) {
    case TRUE_FOR_DURATION_ONLY:
      return durationSatisfied;
    case TRUE_FOR_COUNT_ONLY:
      return countSatisfied;
    case TRUE_FOR_AND:
      return durationSatisfied && countSatisfied;
    case TRUE_FOR_OR:
      return durationSatisfied || countSatisfied;
    default:
      return true;
  }
}

void resetTrueForEvidence(STrueForEvidence* pEvidence) {
  pEvidence->firstTs = INT64_MIN;
  pEvidence->count = 0;
}

bool advanceTrueForEvidence(const STrueForInfo* pLimit, STrueForEvidence* pEvidence, int64_t ts, bool hasEvidence) {
  if (!hasEvidence) {
    resetTrueForEvidence(pEvidence);
    return false;
  }
  if (pEvidence->count == 0) {
    pEvidence->firstTs = ts;
  }
  if (pEvidence->count < INT64_MAX) {
    pEvidence->count++;
  }
  return isTrueForSatisfied(pLimit, pEvidence->firstTs, ts, pEvidence->count);
}

static void destroyStateWinPendingBlock(void* param) {
  SStateWinPendingBlock* pPendingBlock = param;
  blockDataDestroy(pPendingBlock->pBlock);
}

typedef struct SStateWinSpillEntry {
  uint64_t ordinal;
  uint64_t firstRowPos;
  int64_t  offset;
  int32_t  rows;
  int32_t  bytes;
  int32_t  encodedBytes;
  uint8_t  scanFlag;
  SBlockID blockId;
} SStateWinSpillEntry;

static int32_t stateWinSpillIo(TdFilePtr pFile, int64_t offset, void* pData, int32_t bytes, bool write) {
  if (taosLSeekFile(pFile, offset, SEEK_SET) < 0) return terrno;
  int64_t count = write ? taosWriteFile(pFile, pData, bytes) : taosReadFile(pFile, pData, bytes);
  if (count == bytes) return TSDB_CODE_SUCCESS;
  return count < 0 && terrno != TSDB_CODE_SUCCESS ? terrno :
         write ? TSDB_CODE_FAILED : TSDB_CODE_FILE_CORRUPTED;
}

static int32_t stateWinSpillEntry(const SStateWinPendingRows* pPending, uint64_t index,
                                  SStateWinSpillEntry* pEntry) {
  if (index >= pPending->spillCount || index > INT64_MAX / sizeof(*pEntry)) return TSDB_CODE_OUT_OF_RANGE;
  return stateWinSpillIo(pPending->pSpillIndex, (int64_t)(index * sizeof(*pEntry)), pEntry,
                         sizeof(*pEntry), false);
}

static int32_t stateWinCompactSpill(SStateWinPendingRows* pending) {
  if (pending->spillFirst == 0 || pending->spillFirst >= pending->spillCount) return TSDB_CODE_SUCCESS;
  SStateWinSpillEntry first = {0};
  TAOS_CHECK_RETURN(stateWinSpillEntry(pending, pending->spillFirst, &first));
  if (first.offset < pending->spillDataEnd / 2) return TSDB_CODE_SUCCESS;
  TdFilePtr data = taosOpenTempFile(tsTempDir, "state-window-rows");
  if (data == NULL) return terrno;
  TdFilePtr indexFile = taosOpenTempFile(tsTempDir, "state-window-index");
  if (indexFile == NULL) {
    taosCloseFile(&data);
    return terrno;
  }
  char* buffer = taosMemoryMalloc(65536);
  int32_t code = buffer == NULL ? terrno : TSDB_CODE_SUCCESS;
  int64_t written = 0;
  for (uint64_t index = pending->spillFirst; code == 0 && index < pending->spillCount; ++index) {
    SStateWinSpillEntry entry = {0};
    code = stateWinSpillEntry(pending, index, &entry);
    int64_t sourceOffset = entry.offset;
    entry.offset = written;
    for (int32_t copied = 0; code == 0 && copied < entry.bytes;) {
      int32_t bytes = TMIN(65536, entry.bytes - copied);
      code = stateWinSpillIo(pending->pSpillData, sourceOffset + copied, buffer, bytes, false);
      if (code == 0) code = stateWinSpillIo(data, written + copied, buffer, bytes, true);
      copied += bytes;
    }
    if (code == 0) code = stateWinSpillIo(indexFile, (index - pending->spillFirst) * sizeof(entry),
                                         &entry, sizeof(entry), true);
    written += entry.bytes;
  }
  if (code == 0) {
    TSWAP(data, pending->pSpillData);
    TSWAP(indexFile, pending->pSpillIndex);
    pending->spillBlockOrdinal = UINT64_MAX;
    pending->spillCount -= pending->spillFirst;
    pending->spillFirst = 0;
    pending->spillDataEnd = written;
  }
  taosMemoryFree(buffer);
  taosCloseFile(&data);
  taosCloseFile(&indexFile);
  return code;
}

static void stateWinDiscardMemoryBlocks(SStateWinPendingRows* pending, size_t end) {
  while (pending->blockFirst < end) {
    SStateWinPendingBlock* block = taosArrayGet(pending->pBlocks, pending->blockFirst++);
    destroyStateWinPendingBlock(block);
    block->pBlock = NULL;
  }
  if (pending->blockFirst >= (taosArrayGetSize(pending->pBlocks) + 1) / 2) {
    taosArrayRemoveBatch(pending->pBlocks, 0, pending->blockFirst, NULL);
    pending->blockFirst = 0;
  }
}

static int32_t stateWinSpillOldest(SStateWinPendingRows* pPending) {
  TAOS_CHECK_RETURN(stateWinCompactSpill(pPending));
  SStateWinPendingBlock* pOldest = taosArrayGet(pPending->pBlocks, pPending->blockFirst);
  if (pOldest == NULL || pOldest->pBlock == NULL) return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  if (pPending->pSpillData == NULL) {
    pPending->pSpillData = taosOpenTempFile(tsTempDir, "state-window-rows");
    if (pPending->pSpillData == NULL) return terrno;
  }
  if (taosSpillCryptEnabled() && pPending->pSpillCrypt == NULL) {
    int32_t cryptCode = taosCreateSpillCryptCtx(&pPending->pSpillCrypt, 0);
    if (cryptCode != TSDB_CODE_SUCCESS) return cryptCode;
  }
  if (pPending->pSpillIndex == NULL) {
    pPending->pSpillIndex = taosOpenTempFile(tsTempDir, "state-window-index");
    if (pPending->pSpillIndex == NULL) return terrno;
  }
  for (int32_t slot = 0; slot < taosArrayGetSize(pOldest->pBlock->pDataBlock); ++slot) {
    const SColumnInfoData* pColumn = taosArrayGet(pOldest->pBlock->pDataBlock, slot);
    if (pColumn != NULL && pColumn->info.noData) return TSDB_CODE_INVALID_PARA;
  }
  int32_t columns = taosArrayGetSize(pOldest->pBlock->pDataBlock);
  size_t schemaBytes = sizeof(columns) + (size_t)columns * sizeof(SColumnInfo);
  size_t blockBytes = blockDataGetBufSize(pOldest->pBlock);
  if (blockBytes == SIZE_MAX || schemaBytes > SIZE_MAX - blockBytes) return TSDB_CODE_OUT_OF_RANGE;
  size_t serialized = schemaBytes + blockBytes;
  if (serialized > INT32_MAX || serialized > INT64_MAX - pPending->spillDataEnd ||
      pPending->spillCount > INT64_MAX / sizeof(SStateWinSpillEntry)) return TSDB_CODE_OUT_OF_RANGE;
  char* pBuffer = taosMemoryMalloc(serialized);
  if (pBuffer == NULL) return terrno;
  memcpy(pBuffer, &columns, sizeof(columns));
  for (int32_t slot = 0; slot < columns; ++slot) {
    const SColumnInfoData* column = taosArrayGet(pOldest->pBlock->pDataBlock, slot);
    memcpy(pBuffer + sizeof(columns) + slot * sizeof(SColumnInfo), &column->info, sizeof(SColumnInfo));
  }
  int32_t code = blockDataToBuf(pBuffer + schemaBytes, pOldest->pBlock);
  char* pWrite = pBuffer;
  int32_t writeBytes = (int32_t)serialized;
  if (code == TSDB_CODE_SUCCESS && pPending->pSpillCrypt != NULL) {
    code = taosEncryptSpillBlock(pPending->pSpillCrypt, pBuffer, writeBytes, &pWrite, &writeBytes);
  }
  if (code == TSDB_CODE_SUCCESS) {
    if (writeBytes > INT64_MAX - pPending->spillDataEnd) code = TSDB_CODE_OUT_OF_RANGE;
    else code = stateWinSpillIo(pPending->pSpillData, pPending->spillDataEnd, pWrite, writeBytes, true);
  }
  taosMemoryFree(pBuffer);
  if (code != TSDB_CODE_SUCCESS) return code;
  SStateWinSpillEntry entry = {.ordinal = pOldest->ordinal, .firstRowPos = pOldest->firstRowPos,
                               .offset = pPending->spillDataEnd, .rows = pOldest->pBlock->info.rows,
                               .bytes = writeBytes, .scanFlag = pOldest->pBlock->info.scanFlag,
                               .encodedBytes = tEncodeDataBlock(NULL, pOldest->pBlock),
                               .blockId = pOldest->pBlock->info.id};
  code = stateWinSpillIo(pPending->pSpillIndex, (int64_t)(pPending->spillCount * sizeof(entry)),
                          &entry, sizeof(entry), true);
  if (code != TSDB_CODE_SUCCESS) return code;
  if (pPending->pSpillBlock == NULL) {
    code = createDataBlock(&pPending->pSpillBlock);
    if (code != TSDB_CODE_SUCCESS) return code;
    pPending->spillBlockOrdinal = UINT64_MAX;
  }
  pPending->spillDataEnd += writeBytes;
  pPending->spillCount++;
  pPending->spillEndRowPos = entry.firstRowPos + entry.rows;
  pPending->cachedBytes -= blockDataGetMemorySize(pOldest->pBlock);
  stateWinDiscardMemoryBlocks(pPending, pPending->blockFirst + 1);
  return TSDB_CODE_SUCCESS;
}

static int32_t stateWinSpillDecode(SSDataBlock** ppBlock, const char* buffer, int32_t bytes) {
  int32_t columns = 0;
  if (bytes < (int32_t)sizeof(columns)) return TSDB_CODE_FILE_CORRUPTED;
  memcpy(&columns, buffer, sizeof(columns));
  if (columns <= 0 || columns > (bytes - sizeof(columns)) / sizeof(SColumnInfo)) {
    return TSDB_CODE_FILE_CORRUPTED;
  }
  bool sameLayout = columns == taosArrayGetSize((*ppBlock)->pDataBlock);
  int64_t retainedVariableBytes = 0;
  for (int32_t slot = 0; slot < taosArrayGetSize((*ppBlock)->pDataBlock); ++slot) {
    const SColumnInfoData* column = taosArrayGet((*ppBlock)->pDataBlock, slot);
    if (IS_VAR_DATA_TYPE(column->info.type)) retainedVariableBytes += column->varmeta.allocLen;
  }
  if (retainedVariableBytes > 2 * (int64_t)bytes) sameLayout = false;
  for (int32_t slot = 0; slot < columns; ++slot) {
    SColumnInfo schema = {0};
    memcpy(&schema, buffer + sizeof(columns) + slot * sizeof(schema), sizeof(schema));
    if (!isValidDataType(schema.type) || schema.noData || schema.bytes < 0 ||
        (!IS_VAR_DATA_TYPE(schema.type) && !IS_NULL_TYPE(schema.type) &&
         schema.bytes != tDataTypes[schema.type].bytes)) {
      return TSDB_CODE_FILE_CORRUPTED;
    }
    const SColumnInfoData* column = sameLayout ? taosArrayGet((*ppBlock)->pDataBlock, slot) : NULL;
    sameLayout = column != NULL && column->info.colId == schema.colId && column->info.type == schema.type &&
                 column->info.bytes == schema.bytes && column->info.pk == schema.pk;
  }
  if (!sameLayout) {
    SSDataBlock* replacement = NULL;
    TAOS_CHECK_RETURN(createDataBlock(&replacement));
    blockDataDestroy(*ppBlock);
    *ppBlock = replacement;
    for (int32_t slot = 0; slot < columns; ++slot) {
      SColumnInfoData column = {0};
      memcpy(&column.info, buffer + sizeof(columns) + slot * sizeof(SColumnInfo), sizeof(SColumnInfo));
      TAOS_CHECK_RETURN(blockDataAppendColInfo(*ppBlock, &column));
    }
  }
  blockDataReset(*ppBlock);
  int32_t schemaBytes = sizeof(columns) + columns * sizeof(SColumnInfo);
  return blockDataFromBufBounded(*ppBlock, buffer + schemaBytes, bytes - schemaBytes);
}

static int32_t stateWinSpillLoad(SStateWinPendingRows* pPending, SStateWinSpillEntry entry,
                                 uint64_t index, SSDataBlock** ppBlock) {
  int32_t code = TSDB_CODE_SUCCESS;
  if (pPending->pSpillBlock == NULL) return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  if (pPending->spillBlockOrdinal != entry.ordinal) {
    char* pBuffer = NULL;
    if (pPending->pSpillCrypt != NULL) {
      code = taosPrepareSpillBlockRead(pPending->pSpillCrypt, entry.bytes, &pBuffer);
      if (code != TSDB_CODE_SUCCESS) return code;
    } else {
      pBuffer = taosMemoryMalloc(entry.bytes);
      if (pBuffer == NULL) return terrno;
    }
    code = stateWinSpillIo(pPending->pSpillData, entry.offset, pBuffer, entry.bytes, false);
    int32_t plainBytes = entry.bytes;
    if (code == TSDB_CODE_SUCCESS && pPending->pSpillCrypt != NULL) {
      code = taosDecryptSpillBlock(pPending->pSpillCrypt, pBuffer, entry.bytes, &pBuffer, &plainBytes);
    }
    if (code == TSDB_CODE_SUCCESS) {
      pPending->spillBlockOrdinal = UINT64_MAX;
      code = stateWinSpillDecode(&pPending->pSpillBlock, pBuffer, plainBytes);
    }
    if (pPending->pSpillCrypt == NULL) taosMemoryFree(pBuffer);
    if (code != TSDB_CODE_SUCCESS) return code;
    pPending->pSpillBlock->info.scanFlag = entry.scanFlag;
    pPending->pSpillBlock->info.id = entry.blockId;
    pPending->spillBlockOrdinal = entry.ordinal;
  }
  pPending->spillBlockIndex = index;
  pPending->spillBlockFirstRow = entry.firstRowPos;
  *ppBlock = pPending->pSpillBlock;
  return TSDB_CODE_SUCCESS;
}

static int32_t stateWinSpillLocate(SStateWinPendingRows* pPending, uint64_t rowPos,
                                   SSDataBlock** ppBlock, int32_t* pRowIndex) {
  if (pPending->pSpillBlock == NULL) return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  if (pPending->spillBlockOrdinal != UINT64_MAX) {
    uint64_t end = pPending->spillBlockFirstRow + pPending->pSpillBlock->info.rows;
    if (rowPos >= pPending->spillBlockFirstRow && rowPos < end) {
      *ppBlock = pPending->pSpillBlock;
      *pRowIndex = rowPos - pPending->spillBlockFirstRow;
      return TSDB_CODE_SUCCESS;
    }
    if (rowPos == end && pPending->spillBlockIndex + 1 < pPending->spillCount) {
      SStateWinSpillEntry next = {0};
      TAOS_CHECK_RETURN(stateWinSpillEntry(pPending, pPending->spillBlockIndex + 1, &next));
      if (rowPos >= next.firstRowPos && rowPos - next.firstRowPos < (uint64_t)next.rows) {
        TAOS_CHECK_RETURN(stateWinSpillLoad(pPending, next, pPending->spillBlockIndex + 1, ppBlock));
        *pRowIndex = rowPos - next.firstRowPos;
        return TSDB_CODE_SUCCESS;
      }
    }
  }
  uint64_t low = pPending->spillFirst;
  uint64_t high = pPending->spillCount;
  SStateWinSpillEntry entry = {0};
  while (low < high) {
    uint64_t middle = low + (high - low) / 2;
    TAOS_CHECK_RETURN(stateWinSpillEntry(pPending, middle, &entry));
    if (rowPos < entry.firstRowPos) high = middle;
    else if (rowPos - entry.firstRowPos >= (uint64_t)entry.rows) low = middle + 1;
    else {
      TAOS_CHECK_RETURN(stateWinSpillLoad(pPending, entry, middle, ppBlock));
      *pRowIndex = (int32_t)(rowPos - entry.firstRowPos);
      return TSDB_CODE_SUCCESS;
    }
  }
  return TSDB_CODE_OUT_OF_RANGE;
}

int32_t stateWinPendingRowsCheckpointBlock(SStateWinPendingRows* pending, uint64_t index, bool load,
                                            SSDataBlock** block, uint64_t* rowPos, int32_t* firstRow,
                                            int32_t* encodedBytes) {
  uint64_t spilled = pending->spillCount - pending->spillFirst;
  *block = NULL;
  *firstRow = 0;
  if (index < spilled) {
    SStateWinSpillEntry entry = {0};
    TAOS_CHECK_RETURN(stateWinSpillEntry(pending, pending->spillFirst + index, &entry));
    *rowPos = TMAX(entry.firstRowPos, pending->spillReleasePos);
    *firstRow = (int32_t)(*rowPos - entry.firstRowPos);
    *encodedBytes = entry.encodedBytes;
    if (load || *firstRow > 0)
      TAOS_CHECK_RETURN(stateWinSpillLoad(pending, entry, pending->spillFirst + index, block));
  } else {
    if (index - spilled >= taosArrayGetSize(pending->pBlocks) - pending->blockFirst) return TSDB_CODE_OUT_OF_RANGE;
    const SStateWinPendingBlock* retained = taosArrayGet(pending->pBlocks, pending->blockFirst + index - spilled);
    *block = retained->pBlock;
    *rowPos = retained->firstRowPos;
    *encodedBytes = tEncodeDataBlock(NULL, *block);
  }
  return *encodedBytes > 0 ? TSDB_CODE_SUCCESS : TSDB_CODE_FILE_CORRUPTED;
}

int32_t stateWinPendingRowsAppend(SStateWinPendingRows* pPending, const SSDataBlock* pBlock, uint64_t* pOrdinal) {
  return stateWinPendingRowsAppendSlice(pPending, pBlock, 0, pBlock != NULL ? pBlock->info.rows : 0, pOrdinal);
}

int32_t stateWinPendingRowsAppendSlice(SStateWinPendingRows* pPending, const SSDataBlock* pBlock,
                                       int32_t startRow, int32_t endRow, uint64_t* pOrdinal) {
  if (pPending == NULL || pBlock == NULL || pOrdinal == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  if (startRow < 0 || endRow < startRow || endRow > pBlock->info.rows) {
    return TSDB_CODE_INVALID_PARA;
  }
  int32_t rowCount = endRow - startRow;
  if (pPending->nextOrdinal == UINT64_MAX || (uint64_t)rowCount > UINT64_MAX - pPending->nextRowPos) {
    return TSDB_CODE_OUT_OF_RANGE;
  }
  if (rowCount == 0) {
    *pOrdinal = pPending->nextOrdinal++;
    return TSDB_CODE_SUCCESS;
  }
  if (pPending->pBlocks == NULL) {
    pPending->pBlocks = taosArrayInit(4, sizeof(SStateWinPendingBlock));
    if (pPending->pBlocks == NULL) {
      return terrno;
    }
  }

  SStateWinPendingBlock pendingBlock = {.ordinal = pPending->nextOrdinal, .firstRowPos = pPending->nextRowPos};
  int32_t code = startRow == 0 && endRow == pBlock->info.rows
                     ? createOneDataBlock(pBlock, true, &pendingBlock.pBlock)
                     : blockDataExtractBlock((SSDataBlock*)pBlock, startRow, rowCount, &pendingBlock.pBlock);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }
  for (int32_t slot = 0; slot < taosArrayGetSize(pendingBlock.pBlock->pDataBlock); ++slot) {
    SColumnInfoData* column = taosArrayGet(pendingBlock.pBlock->pDataBlock, slot);
    column->info.noData = false;
  }
  size_t blockBytes = blockDataGetMemorySize(pendingBlock.pBlock);
  size_t limit = pPending->memoryLimitBytes != 0 ? pPending->memoryLimitBytes : STATE_WIN_PENDING_DEFAULT_LIMIT_BYTES;
  if (taosArrayPush(pPending->pBlocks, &pendingBlock) == NULL) {
    blockDataDestroy(pendingBlock.pBlock);
    return terrno;
  }
  pPending->cachedBytes += blockBytes;
  while (pPending->cachedBytes > limit) {
    code = stateWinSpillOldest(pPending);
    if (code != TSDB_CODE_SUCCESS) {
      SStateWinPendingBlock* pLast = taosArrayGetLast(pPending->pBlocks);
      if (pLast != NULL && pLast->ordinal == pendingBlock.ordinal) {
        pPending->cachedBytes -= blockDataGetMemorySize(pLast->pBlock);
        blockDataDestroy(pLast->pBlock);
        taosArrayPop(pPending->pBlocks);
      }
      return code;
    }
  }
  *pOrdinal = pPending->nextOrdinal++;
  pPending->nextRowPos += rowCount;
  return TSDB_CODE_SUCCESS;
}

void stateWinPendingRowsReleaseBefore(SStateWinPendingRows* pPending, uint64_t ordinal) {
  if (pPending == NULL) {
    return;
  }
  while (pPending->spillFirst < pPending->spillCount) {
    SStateWinSpillEntry entry = {0};
    if (stateWinSpillEntry(pPending, pPending->spillFirst, &entry) != TSDB_CODE_SUCCESS ||
        entry.ordinal >= ordinal) break;
    pPending->spillReleasePos = TMAX(pPending->spillReleasePos, entry.firstRowPos + entry.rows);
    pPending->spillFirst++;
  }
  if (pPending->spillFirst == pPending->spillCount && pPending->pSpillData != NULL) {
    blockDataDestroy(pPending->pSpillBlock);
    pPending->pSpillBlock = NULL;
    taosCloseFile(&pPending->pSpillData);
    taosCloseFile(&pPending->pSpillIndex);
    taosDestroySpillCryptCtx(&pPending->pSpillCrypt);
    pPending->spillFirst = 0;
    pPending->spillCount = 0;
    pPending->spillDataEnd = 0;
  }
  if (pPending->pBlocks == NULL) return;
  size_t released = pPending->blockFirst;
  size_t count = taosArrayGetSize(pPending->pBlocks);
  while (released < count) {
    SStateWinPendingBlock* pBlock = taosArrayGet(pPending->pBlocks, released);
    if (pBlock == NULL || pBlock->ordinal >= ordinal) {
      break;
    }
    pPending->cachedBytes -= blockDataGetMemorySize(pBlock->pBlock);
    released++;
  }
  stateWinDiscardMemoryBlocks(pPending, released);
}

static bool stateWinPendingRowsCanCompact(const SSDataBlock* block, int32_t firstRow) {
  for (int32_t column = 0; column < taosArrayGetSize(block->pDataBlock); ++column) {
    const SColumnInfoData* values = taosArrayGet(block->pDataBlock, column);
    if (!IS_VAR_DATA_TYPE(values->info.type) || values->reassigned) continue;
    if (values->pData == NULL || values->varmeta.offset == NULL) continue;
    int32_t previousEnd = 0;
    for (int32_t row = firstRow; row < block->info.rows; ++row) {
      int32_t offset = values->varmeta.offset[row];
      if (offset < 0) continue;
      if (offset < previousEnd || offset >= values->varmeta.length) return false;
      int32_t bytes = calcStrBytesByType(values->info.type, values->pData + offset);
      if (bytes <= 0 || bytes > values->varmeta.length - offset) return false;
      previousEnd = offset + bytes;
    }
  }
  return true;
}

int32_t stateWinPendingRowsReleaseBeforePos(SStateWinPendingRows* pPending, uint64_t rowPos) {
  if (pPending == NULL || rowPos > pPending->nextRowPos) {
    return TSDB_CODE_INVALID_PARA;
  }
  if (rowPos <= pPending->releasedRowPos) return TSDB_CODE_SUCCESS;
  while (pPending->spillFirst < pPending->spillCount) {
    SStateWinSpillEntry entry = {0};
    int32_t code = stateWinSpillEntry(pPending, pPending->spillFirst, &entry);
    if (code != TSDB_CODE_SUCCESS) return code;
    if (rowPos < entry.firstRowPos + entry.rows) break;
    pPending->spillFirst++;
  }
  pPending->spillReleasePos = TMAX(pPending->spillReleasePos, rowPos);
  TAOS_CHECK_RETURN(stateWinCompactSpill(pPending));
  if (pPending->spillFirst == pPending->spillCount && pPending->pSpillData != NULL) {
    blockDataDestroy(pPending->pSpillBlock);
    pPending->pSpillBlock = NULL;
    taosCloseFile(&pPending->pSpillData);
    taosCloseFile(&pPending->pSpillIndex);
    taosDestroySpillCryptCtx(&pPending->pSpillCrypt);
    pPending->spillFirst = 0;
    pPending->spillCount = 0;
    pPending->spillDataEnd = 0;
  }
  if (pPending->pBlocks == NULL) {
    pPending->releasedRowPos = rowPos;
    return TSDB_CODE_SUCCESS;
  }
  size_t released = pPending->blockFirst;
  size_t count = taosArrayGetSize(pPending->pBlocks);
  while (released < count) {
    SStateWinPendingBlock* pBlock = taosArrayGet(pPending->pBlocks, released);
    if (pBlock == NULL || rowPos < pBlock->firstRowPos + pBlock->pBlock->info.rows) {
      break;
    }
    pPending->cachedBytes -= blockDataGetMemorySize(pBlock->pBlock);
    released++;
  }
  if (released < count) {
    SStateWinPendingBlock* pBlock = taosArrayGet(pPending->pBlocks, released);
    if (rowPos > pBlock->firstRowPos) {
      uint64_t rowsToTrim = rowPos - pBlock->firstRowPos;
      size_t beforeBytes = blockDataGetMemorySize(pBlock->pBlock);
      int32_t code = stateWinPendingRowsCanCompact(pBlock->pBlock, (int32_t)rowsToTrim)
          ? blockDataTrimFirstRowsCompact(pBlock->pBlock, (int32_t)rowsToTrim)
          : blockDataTrimFirstRows(pBlock->pBlock, (int32_t)rowsToTrim);
      if (code != TSDB_CODE_SUCCESS) {
        return code;
      }
      size_t afterBytes = blockDataGetMemorySize(pBlock->pBlock);
      pPending->cachedBytes = pPending->cachedBytes - beforeBytes + afterBytes;
      pBlock->firstRowPos = rowPos;
    }
  }
  stateWinDiscardMemoryBlocks(pPending, released);
  pPending->releasedRowPos = rowPos;
  return TSDB_CODE_SUCCESS;
}

int32_t stateWinPendingRowsLocate(const SStateWinPendingRows* pPending, uint64_t rowPos,
                                  SSDataBlock** ppBlock, int32_t* pRowIndex) {
  if (pPending == NULL || ppBlock == NULL || pRowIndex == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  *ppBlock = NULL;
  *pRowIndex = -1;
  if (rowPos >= pPending->nextRowPos) {
    return TSDB_CODE_OUT_OF_RANGE;
  }
  if (pPending->spillFirst < pPending->spillCount && rowPos >= pPending->spillReleasePos) {
    if (rowPos < pPending->spillEndRowPos) {
      return stateWinSpillLocate((SStateWinPendingRows*)pPending, rowPos, ppBlock, pRowIndex);
    }
  }
  if (pPending->pBlocks == NULL) return TSDB_CODE_OUT_OF_RANGE;
  size_t low = pPending->blockFirst;
  size_t high = taosArrayGetSize(pPending->pBlocks);
  while (low < high) {
    size_t middle = low + (high - low) / 2;
    SStateWinPendingBlock* pBlock = taosArrayGet(pPending->pBlocks, middle);
    if (pBlock == NULL) {
      return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
    }
    if (rowPos < pBlock->firstRowPos) {
      high = middle;
    } else if (rowPos - pBlock->firstRowPos >= (uint64_t)pBlock->pBlock->info.rows) {
      low = middle + 1;
    } else {
      *ppBlock = pBlock->pBlock;
      *pRowIndex = (int32_t)(rowPos - pBlock->firstRowPos);
      return TSDB_CODE_SUCCESS;
    }
  }
  return TSDB_CODE_OUT_OF_RANGE;
}

int32_t stateWinPendingRowsVisit(const SStateWinPendingRows* pPending, uint64_t startPos, uint64_t endPos,
                                 FStateWinPendingRowsVisit visit, void* pContext) {
  if (pPending == NULL || visit == NULL || startPos > endPos || endPos > pPending->nextRowPos) {
    return TSDB_CODE_INVALID_PARA;
  }
  uint64_t rowPos = startPos;
  while (rowPos < endPos) {
    SSDataBlock* pBlock = NULL;
    int32_t rowIndex = -1;
    int32_t code = stateWinPendingRowsLocate(pPending, rowPos, &pBlock, &rowIndex);
    if (code != TSDB_CODE_SUCCESS) {
      return code;
    }
    int32_t numRows = (int32_t)TMIN((uint64_t)(pBlock->info.rows - rowIndex), endPos - rowPos);
    code = visit(pContext, pBlock, rowIndex, numRows);
    if (code != TSDB_CODE_SUCCESS) {
      return code;
    }
    rowPos += numRows;
  }
  return TSDB_CODE_SUCCESS;
}

void stateWinPendingRowsClear(SStateWinPendingRows* pPending) {
  if (pPending == NULL) {
    return;
  }
  if (pPending->pBlocks != NULL) {
    taosArrayDestroyEx(pPending->pBlocks, destroyStateWinPendingBlock);
    pPending->pBlocks = NULL;
  }
  blockDataDestroy(pPending->pSpillBlock);
  pPending->pSpillBlock = NULL;
  if (pPending->pSpillData != NULL) taosCloseFile(&pPending->pSpillData);
  if (pPending->pSpillIndex != NULL) taosCloseFile(&pPending->pSpillIndex);
  taosDestroySpillCryptCtx(&pPending->pSpillCrypt);
  pPending->spillFirst = 0;
  pPending->spillCount = 0;
  pPending->spillReleasePos = 0;
  pPending->spillDataEnd = 0;
  pPending->nextOrdinal = 0;
  pPending->blockFirst = 0;
  pPending->spillEndRowPos = 0;
  pPending->spillBlockOrdinal = UINT64_MAX;
  pPending->nextRowPos = 0;
  pPending->releasedRowPos = 0;
  pPending->cachedBytes = 0;
}

static int32_t stateWinKeyRegistryMergePatterns(SStateWinKeyRegistry* pRegistry, uint64_t previousId,
                                                uint64_t rowId, int32_t columnCount, uint64_t* pMergedId);

typedef struct SStateWinCountIndex {
  SSHashObj* pStates;  // Qualified state ID -> stable candidate ordinal.
  void*      pData;    // Owns the allocation; pSegments is a sliding view.
  uint32_t   capacity;
  size_t     head;
  uint64_t   firstOrdinal;
  uint64_t   clock;
  int64_t    lastTs;
  int8_t     timeDirection;
  bool       completeKeys;
} SStateWinCountIndex;

static void stateWinCountEvidence(const SStateWinTrueForMachine* pMachine, SStateWinTrueForSegment* pSegment) {
  if (pMachine->pCountIndex != NULL && pSegment->qualified && pSegment->endEvidence.count > 0) {
    pSegment->endEvidence.count = (int64_t)(pMachine->pCountIndex->clock - pSegment->endCountBase);
  }
}

void stateWinTrueForMaterialize(SStateWinTrueForMachine* pMachine) {
  if (pMachine == NULL || pMachine->pCountIndex == NULL) return;
  SStateWinCountIndex* pIndex = pMachine->pCountIndex;
  SArray* pSegments = pMachine->pSegments;
  for (size_t i = 0; i < pSegments->size; ++i) {
    stateWinCountEvidence(pMachine, taosArrayGet(pSegments, i));
  }
  if (pIndex->head > 0) {
    memmove(pIndex->pData, pSegments->pData, pSegments->size * pSegments->elemSize);
  }
  pSegments->pData = pIndex->pData;
  pSegments->capacity = pIndex->capacity;
  tSimpleHashCleanup(pIndex->pStates);
  taosMemoryFree(pIndex);
  pMachine->pCountIndex = NULL;
}

static bool stateWinAdvanceTimeOrder(int64_t ts, int64_t* previous, int8_t* direction) {
  int8_t nextDirection = (ts > *previous) - (ts < *previous);
  if (*direction != 0 && nextDirection != 0 && nextDirection != *direction) return false;
  if (nextDirection != 0) *direction = nextDirection;
  *previous = ts;
  return true;
}

static int32_t stateWinCountIndexInit(SStateWinTrueForMachine* pMachine, const STrueForInfo* pEnd, int64_t ts) {
  if (pMachine->pCountIndex != NULL || pMachine->disableIndex || pEnd == NULL) return TSDB_CODE_SUCCESS;
  size_t count = taosArrayGetSize(pMachine->pSegments);
  int64_t previousEvidence = INT64_MAX;
  int64_t previousTs = 0;
  int8_t direction = 0;
  bool hasTime = false;
  for (size_t i = 0; i < count; ++i) {
    const SStateWinTrueForSegment* pSegment = taosArrayGet(pMachine->pSegments, i);
    if (pSegment->endConfirmed || pSegment->deferredCompatible || pSegment->endResetLastPos != UINT64_MAX) {
      return TSDB_CODE_SUCCESS;
    }
    if (pSegment->qualified) {
      // A prior partial/NULL row can reset an older departure independently.
      // Let the eager path start those baselines before indexing again.
      if (i + 1 < count && pSegment->endEvidence.count == 0) return TSDB_CODE_SUCCESS;
      if (pSegment->endEvidence.count > previousEvidence) return TSDB_CODE_SUCCESS;
      previousEvidence = pSegment->endEvidence.count;
      if (pEnd->trueForType != TRUE_FOR_COUNT_ONLY && pSegment->endEvidence.count > 0) {
        if (hasTime && !stateWinAdvanceTimeOrder(pSegment->endEvidence.firstTs, &previousTs, &direction))
          return TSDB_CODE_SUCCESS;
        previousTs = pSegment->endEvidence.firstTs;
        hasTime = true;
      }
    }
  }
  if (hasTime && !stateWinAdvanceTimeOrder(ts, &previousTs, &direction)) return TSDB_CODE_SUCCESS;
  SStateWinCountIndex* pIndex = taosMemoryCalloc(1, sizeof(*pIndex));
  if (pIndex == NULL) return terrno;
  pIndex->pStates = tSimpleHashInit(8, taosGetDefaultHashFunction(TSDB_DATA_TYPE_UBIGINT));
  if (pIndex->pStates == NULL) {
    taosMemoryFree(pIndex);
    return terrno;
  }
  pIndex->clock = INT64_MAX;
  pIndex->lastTs = ts;
  pIndex->timeDirection = direction;
  for (size_t i = 0; i < count; ++i) {
    SStateWinTrueForSegment* pSegment = taosArrayGet(pMachine->pSegments, i);
    if (!pSegment->qualified) continue;
    // EXTEND/partial-key completion can leave several qualified candidates
    // with the same exact key. Their earliest-match rule needs the eager path.
    if (tSimpleHashGet(pIndex->pStates, &pSegment->stateId, sizeof(pSegment->stateId)) != NULL) {
      tSimpleHashCleanup(pIndex->pStates);
      taosMemoryFree(pIndex);
      return TSDB_CODE_SUCCESS;
    }
    uint64_t ordinal = i;
    int32_t code = tSimpleHashPut(pIndex->pStates, &pSegment->stateId, sizeof(pSegment->stateId),
                                   &ordinal, sizeof(ordinal));
    if (code != TSDB_CODE_SUCCESS) {
      tSimpleHashCleanup(pIndex->pStates);
      taosMemoryFree(pIndex);
      return code;
    }
    pSegment->endCountBase = pIndex->clock - pSegment->endEvidence.count;
  }
  pIndex->pData = pMachine->pSegments->pData;
  pIndex->capacity = pMachine->pSegments->capacity;
  pMachine->pCountIndex = pIndex;
  return TSDB_CODE_SUCCESS;
}

static int32_t stateWinCountAppend(SStateWinTrueForMachine* pMachine, const SStateWinTrueForSegment* pSegment) {
  SArray* pSegments = pMachine->pSegments;
  SStateWinCountIndex* pIndex = pMachine->pCountIndex;
  // Compact only after consuming at least as many slots as remain. Otherwise
  // grow the owning allocation, avoiding a full tail move on every close.
  if (pIndex->head > 0 && pIndex->head >= pSegments->size) {
    memmove(pIndex->pData, pSegments->pData, pSegments->size * pSegments->elemSize);
    pIndex->head = 0;
    pSegments->pData = pIndex->pData;
    pSegments->capacity = pIndex->capacity;
  }
  if (pSegments->size == pSegments->capacity) {
    SArray owner = {.size = pIndex->head + pSegments->size, .capacity = pIndex->capacity,
                    .elemSize = pSegments->elemSize, .pData = pIndex->pData};
    int32_t code = taosArrayEnsureCap(&owner, owner.size + 1);
    if (code != TSDB_CODE_SUCCESS) return code;
    pIndex->pData = owner.pData;
    pIndex->capacity = owner.capacity;
    pSegments->pData = (char*)owner.pData + pIndex->head * owner.elemSize;
    pSegments->capacity = owner.capacity - pIndex->head;
  }
  return taosArrayPush(pSegments, pSegment) != NULL ? TSDB_CODE_SUCCESS : terrno;
}

static int32_t stateWinCountRemoveId(SStateWinCountIndex* pIndex, const SStateWinTrueForSegment* pSegment) {
  if (!pSegment->qualified) return TSDB_CODE_SUCCESS;
  return tSimpleHashRemove(pIndex->pStates, &pSegment->stateId, sizeof(pSegment->stateId));
}

static int32_t stateWinCountObserve(SStateWinTrueForMachine* pMachine, const STrueForInfo* pStart,
                                    const STrueForInfo* pEnd, uint64_t stateId, uint64_t rowPos,
                                    int64_t ts, SArray* pSettled) {
  SStateWinCountIndex* pIndex = pMachine->pCountIndex;
  SArray* pSegments = pMachine->pSegments;
  size_t count = pSegments->size;
  size_t current = count;
  uint64_t* pOrdinal = tSimpleHashGet(pIndex->pStates, &stateId, sizeof(stateId));
  if (pOrdinal != NULL) {
    current = *pOrdinal - pIndex->firstOrdinal;
    for (size_t i = current + 1; i < count; ++i) {
      int32_t code = stateWinCountRemoveId(pIndex, taosArrayGet(pSegments, i));
      if (code != TSDB_CODE_SUCCESS) return code;
    }
    pSegments->size = current + 1;
    SStateWinTrueForSegment* pSegment = taosArrayGet(pSegments, current);
    pSegment->lastPos = rowPos;
    resetTrueForEvidence(&pSegment->endEvidence);
    pSegment->firstLeavePos = UINT64_MAX;
  } else if (count > 0) {
    SStateWinTrueForSegment* pTail = taosArrayGetLast(pSegments);
    if (pTail->stateId == stateId) {
      current = count - 1;
      pTail->lastPos = rowPos;
      pTail->qualified = advanceTrueForEvidence(pStart, &pTail->startEvidence, ts, true);
      if (pTail->qualified) {
        uint64_t ordinal = pIndex->firstOrdinal + current;
        int32_t code = tSimpleHashPut(pIndex->pStates, &stateId, sizeof(stateId), &ordinal, sizeof(ordinal));
        if (code != TSDB_CODE_SUCCESS) return code;
      }
    }
  }
  // Older candidates already have a departure baseline; only the previous
  // tail can acquire its first departure on this row.
  if (current > 0) {
    SStateWinTrueForSegment* pPrevious = taosArrayGet(pSegments, current - 1);
    if (pPrevious->qualified && pPrevious->endEvidence.count == 0) {
      pPrevious->firstLeavePos = rowPos;
      pPrevious->endEvidence = (STrueForEvidence){.firstTs = ts, .count = 1};
      pPrevious->endCountBase = pIndex->clock;
    }
  }
  ++pIndex->clock;
  if (current == count) {
    SStateWinTrueForSegment segment = {.stateId = stateId, .startPos = rowPos, .lastPos = rowPos,
                                      .firstLeavePos = UINT64_MAX, .endResetLastPos = UINT64_MAX};
    segment.qualified = advanceTrueForEvidence(pStart, &segment.startEvidence, ts, true);
    int32_t code = stateWinCountAppend(pMachine, &segment);
    if (code != TSDB_CODE_SUCCESS) return code;
    if (segment.qualified) {
      uint64_t ordinal = pIndex->firstOrdinal + current;
      code = tSimpleHashPut(pIndex->pStates, &stateId, sizeof(stateId), &ordinal, sizeof(ordinal));
      if (code != TSDB_CODE_SUCCESS) return code;
    }
  }
  while (pSegments->size > 1) {
    SStateWinTrueForSegment segment = *(SStateWinTrueForSegment*)taosArrayGet(pSegments, 0);
    stateWinCountEvidence(pMachine, &segment);
    if (segment.qualified && !isTrueForSatisfied(pEnd, segment.endEvidence.firstTs, ts,
                                                 segment.endEvidence.count)) break;
    segment.endConfirmed = segment.qualified;
    if (taosArrayGetSize(pSettled) >= INT32_MAX) return TSDB_CODE_OUT_OF_RANGE;
    if (taosArrayPush(pSettled, &segment) == NULL) return terrno;
    int32_t code = stateWinCountRemoveId(pIndex, &segment);
    if (code != TSDB_CODE_SUCCESS) return code;
    ++pIndex->head;
    ++pIndex->firstOrdinal;
    pSegments->pData = (char*)pSegments->pData + pSegments->elemSize;
    --pSegments->size;
    --pSegments->capacity;
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t requalifyStateWinTrueForSegment(SStateWinTrueForMachine* pMachine,
                                               SStateWinTrueForSegment* pSegment,
                                               const STrueForInfo* pStart) {
  if (pMachine->pPendingRows == NULL || pMachine->pReplayKeys == NULL ||
      pMachine->pReplayStateSlots == NULL) return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  int32_t columnCount = taosArrayGetSize(pMachine->pReplayStateSlots);
  if (columnCount <= 0) return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  SColumnInfoData** pColumns = taosMemoryMalloc(columnCount * sizeof(*pColumns));
  if (pColumns == NULL) return terrno;

  pSegment->qualified = isTrueForSatisfied(pStart, 0, 0, 0);
  pSegment->qualifiedAtNs = 0;
  resetTrueForEvidence(&pSegment->startEvidence);
  pSegment->stateId = 0;
  int32_t code = TSDB_CODE_SUCCESS;
  for (uint64_t pos = pSegment->startPos; pos <= pSegment->lastPos; ++pos) {
    SSDataBlock* pBlock = NULL;
    int32_t row = -1;
    code = stateWinPendingRowsLocate(pMachine->pPendingRows, pos, &pBlock, &row);
    if (code != TSDB_CODE_SUCCESS) break;
    SColumnInfoData* pTsCol = taosArrayGet(pBlock->pDataBlock, pMachine->replayTsSlot);
    if (pTsCol == NULL || colDataIsNull_s(pTsCol, row)) {
      code = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
      break;
    }
    for (int32_t col = 0; col < columnCount; ++col) {
      int32_t* pSlot = taosArrayGet(pMachine->pReplayStateSlots, col);
      if (pSlot == NULL) {
        code = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
        break;
      }
      int32_t slot = *pSlot;
      pColumns[col] = taosArrayGet(pBlock->pDataBlock, slot);
      if (pColumns[col] == NULL) {
        code = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
        break;
      }
    }
    if (code != TSDB_CODE_SUCCESS) break;
    uint64_t rowStateId = 0;
    bool rowComplete = false;
    code = stateWinKeyRegistryInternPattern(pMachine->pReplayKeys, pColumns, columnCount, row,
                                            &rowStateId, &rowComplete);
    if (code != TSDB_CODE_SUCCESS) break;
    bool known = rowStateId != 0;
    bool compatible = known;
    if (known && pSegment->stateId != 0) {
      code = stateWinKeyRegistryCompareRow(pMachine->pReplayKeys, pSegment->stateId, pColumns,
                                           columnCount, row, &known, &compatible);
      if (code != TSDB_CODE_SUCCESS) break;
    }
    if (known && compatible) {
      if (pSegment->stateId == 0) {
        pSegment->stateId = rowStateId;
      } else {
        code = stateWinKeyRegistryMergePatterns(pMachine->pReplayKeys, pSegment->stateId, rowStateId,
                                                 columnCount, &pSegment->stateId);
        if (code != TSDB_CODE_SUCCESS) break;
      }
    }
    int64_t ts = *(int64_t*)colDataGetData(pTsCol, row);
    if (!pSegment->qualified) {
      pSegment->qualified = advanceTrueForEvidence(pStart, &pSegment->startEvidence, ts,
                                                    rowComplete && known && compatible);
    }
  }
  if (code == TSDB_CODE_SUCCESS && pSegment->stateId == 0) {
    code = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  }
  taosMemoryFree(pColumns);
  return code;
}

static bool stateWinReplayColumnMatches(const SColumnInfoData* pCandidate, const SColumnInfoData* pColumn) {
  return pCandidate == pColumn ||
         (pCandidate != NULL && pColumn != NULL && pCandidate->pData == pColumn->pData &&
          pCandidate->nullbitmap == pColumn->nullbitmap && pCandidate->info.type == pColumn->info.type &&
          pCandidate->info.bytes == pColumn->info.bytes && pCandidate->info.colId == pColumn->info.colId);
}

static int32_t stateWinReplayColumnSlot(const SSDataBlock* pBlock, const SColumnInfoData* pColumn) {
  if (pColumn == NULL) return -1;
  for (int32_t slot = 0; slot < taosArrayGetSize(pBlock->pDataBlock); ++slot) {
    const SColumnInfoData* pCandidate = taosArrayGet(pBlock->pDataBlock, slot);
    if (stateWinReplayColumnMatches(pCandidate, pColumn)) {
      return slot;
    }
  }
  return -1;
}

static void stateWinTrueForRestoreReplayClocks(const SArray* pOldSegments, SArray* pReplaySegments) {
  for (int32_t index = 0; index < taosArrayGetSize(pReplaySegments); ++index) {
    SStateWinTrueForSegment* pReplay = taosArrayGet(pReplaySegments, index);
    if (!pReplay->qualified || pReplay->qualifiedAtNs != 0) continue;
    int32_t low = 0;
    int32_t high = taosArrayGetSize(pOldSegments);
    while (low < high) {
      int32_t middle = low + (high - low) / 2;
      const SStateWinTrueForSegment* pOld = taosArrayGet(pOldSegments, middle);
      if (pOld->startPos < pReplay->startPos) low = middle + 1;
      else high = middle;
    }
    if (low < taosArrayGetSize(pOldSegments)) {
      const SStateWinTrueForSegment* pOld = taosArrayGet(pOldSegments, low);
      if (pOld->startPos == pReplay->startPos && pOld->stateId == pReplay->stateId && pOld->qualified) {
        pReplay->qualifiedAtNs = pOld->qualifiedAtNs;
      }
    }
  }
}

static int32_t settleStateWinTrueForPrefix(SStateWinTrueForMachine* pMachine, const STrueForInfo* pStart,
                                            const STrueForInfo* pEnd, uint64_t observedPos, SArray* pSettled) {
  size_t segmentCount = taosArrayGetSize(pMachine->pSegments);
  // An interrupted departure is returned to the old window only when a
  // later uninterrupted departure confirms its final split position.
  for (size_t index = 0; index + 1 < segmentCount; ++index) {
    SStateWinTrueForSegment* pSegment = taosArrayGet(pMachine->pSegments, index);
    if (!pSegment->qualified || !pSegment->endConfirmed || pSegment->endResetLastPos == UINT64_MAX) continue;
    pSegment->lastPos = TMAX(pSegment->lastPos, pSegment->endResetLastPos);
    if (pMachine->pPendingRows != NULL && pSegment->firstLeavePos <= observedPos) {
      // A later return may have removed qualified successors. Rebuild only rows
      // already observed; the pending block can also contain future rows.
      int32_t columnCount = taosArrayGetSize(pMachine->pReplayStateSlots);
      if (columnCount <= 0 || pMachine->pReplayKeys == NULL || index + 1 > INT32_MAX) {
        return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
      }
      SColumnInfoData** pColumns = taosMemoryMalloc(columnCount * sizeof(*pColumns));
      if (pColumns == NULL) return terrno;
      SStateWinTrueForMachine replay = {.pPendingRows = pMachine->pPendingRows,
                                        .pReplayKeys = pMachine->pReplayKeys,
                                        .pReplayStateSlots = pMachine->pReplayStateSlots,
                                        .replayTsSlot = pMachine->replayTsSlot,
                                        .extendOption = pMachine->extendOption,
                                        .disableIndex = pMachine->disableIndex};
      SArray* pReplaySettled = taosArrayInit(4, sizeof(SStateWinTrueForSegment));
      int32_t code = TSDB_CODE_SUCCESS;
      if (pReplaySettled == NULL) code = terrno;
      for (uint64_t pos = pSegment->firstLeavePos; code == TSDB_CODE_SUCCESS && pos <= observedPos; ++pos) {
        SSDataBlock* pBlock = NULL;
        int32_t row = -1;
        code = stateWinPendingRowsLocate(pMachine->pPendingRows, pos, &pBlock, &row);
        if (code != TSDB_CODE_SUCCESS) break;
        SColumnInfoData* pTsCol = taosArrayGet(pBlock->pDataBlock, pMachine->replayTsSlot);
        if (pTsCol == NULL || colDataIsNull_s(pTsCol, row)) {
          code = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
          break;
        }
        for (int32_t col = 0; col < columnCount; ++col) {
          int32_t* pSlot = taosArrayGet(pMachine->pReplayStateSlots, col);
          pColumns[col] = pSlot == NULL ? NULL : taosArrayGet(pBlock->pDataBlock, *pSlot);
          if (pColumns[col] == NULL) {
            code = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
            break;
          }
        }
        if (code != TSDB_CODE_SUCCESS) break;
        int64_t ts = *(int64_t*)colDataGetData(pTsCol, row);
        code = stateWinTrueForObserveRow(&replay, pMachine->pReplayKeys, pStart, pEnd, pColumns,
                                         columnCount, row, pos, ts, pReplaySettled);
        if (pos == observedPos) break;
      }
      stateWinTrueForMaterialize(&replay);
      if (code == TSDB_CODE_SUCCESS) {
        int32_t replaySettledCount = taosArrayGetSize(pReplaySettled);
        int32_t replayCount = taosArrayGetSize(replay.pSegments);
        if (replaySettledCount > INT32_MAX - replayCount ||
            index + 1 > INT32_MAX - replaySettledCount - replayCount) {
          code = TSDB_CODE_OUT_OF_RANGE;
        } else {
          stateWinTrueForRestoreReplayClocks(pMachine->pSegments, pReplaySettled);
          stateWinTrueForRestoreReplayClocks(pMachine->pSegments, replay.pSegments);
          taosArrayRemoveBatch(pMachine->pSegments, index + 1, segmentCount - index - 1, NULL);
          pSegment = taosArrayGet(pMachine->pSegments, index);
          pSegment->endResetLastPos = UINT64_MAX;
          if (replaySettledCount > 0 && taosArrayAddBatch(pMachine->pSegments, TARRAY_DATA(pReplaySettled),
                                                          replaySettledCount) == NULL) {
            code = terrno;
          }
          if (code == TSDB_CODE_SUCCESS && replayCount > 0 &&
              taosArrayAddBatch(pMachine->pSegments, TARRAY_DATA(replay.pSegments), replayCount) == NULL) {
            code = terrno;
          }
          segmentCount = taosArrayGetSize(pMachine->pSegments);
        }
      }
      taosArrayDestroy(pReplaySettled);
      taosArrayDestroy(replay.pSegments);
      taosMemoryFree(pColumns);
      if (code != TSDB_CODE_SUCCESS) return code;
      index = SIZE_MAX;
      continue;
    }
    size_t next = index + 1;
    while (next < segmentCount) {
      SStateWinTrueForSegment* pNext = taosArrayGet(pMachine->pSegments, next);
      if (pNext->lastPos >= pSegment->firstLeavePos) break;
      ++next;
    }
    taosArrayRemoveBatch(pMachine->pSegments, index + 1, next - index - 1, NULL);
    segmentCount -= next - index - 1;
    if (index + 1 < segmentCount) {
      SStateWinTrueForSegment* pNext = taosArrayGet(pMachine->pSegments, index + 1);
      uint64_t startPos = TMAX(pNext->startPos, pSegment->firstLeavePos);
      if (startPos != pNext->startPos) {
        pNext->startPos = startPos;
        // Evidence-only callers supply no retained rows; block-backed query and
        // stream callers replay the successor's actual rows after the split.
        if (pMachine->pPendingRows != NULL) {
          int32_t code = requalifyStateWinTrueForSegment(pMachine, pNext, pStart);
          if (code != TSDB_CODE_SUCCESS) return code;
        }
      }
    }
  }
  size_t settledCount = 0;
  while (settledCount + 1 < segmentCount) {
    SStateWinTrueForSegment* pSegment = taosArrayGet(pMachine->pSegments, settledCount);
    if (pSegment->qualified && !pSegment->endConfirmed) {
      break;
    }
    settledCount++;
  }
  if (settledCount > INT32_MAX || settledCount > INT32_MAX - taosArrayGetSize(pSettled)) {
    return TSDB_CODE_OUT_OF_RANGE;
  }
  if (settledCount > 0 &&
      taosArrayAddBatch(pSettled, TARRAY_DATA(pMachine->pSegments), (int32_t)settledCount) == NULL) {
    return terrno;
  }
  taosArrayRemoveBatch(pMachine->pSegments, 0, settledCount, NULL);
  return TSDB_CODE_SUCCESS;
}

int32_t stateWinTrueForObserveEvidence(SStateWinTrueForMachine* pMachine, const STrueForInfo* pStart,
                                       const STrueForInfo* pEnd, uint64_t stateId, uint64_t rowPos, int64_t ts,
                                       bool hasState, bool hasStartEvidence, bool hasEndEvidence, SArray* pSettled) {
  if (pMachine == NULL || pSettled == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  if (pMachine->pSegments == NULL) {
    pMachine->pSegments = taosArrayInit(4, sizeof(SStateWinTrueForSegment));
    if (pMachine->pSegments == NULL) {
      return terrno;
    }
  }

  if (hasState && hasStartEvidence && hasEndEvidence && pEnd != NULL && !pMachine->disableIndex &&
      (pMachine->pCountIndex != NULL || taosArrayGetSize(pMachine->pSegments) > 1)) {
    int32_t code = stateWinCountIndexInit(pMachine, pEnd, ts);
    if (code != TSDB_CODE_SUCCESS) return code;
    if (pMachine->pCountIndex != NULL &&
        (pEnd->trueForType == TRUE_FOR_COUNT_ONLY ||
         stateWinAdvanceTimeOrder(ts, &pMachine->pCountIndex->lastTs, &pMachine->pCountIndex->timeDirection))) {
      return stateWinCountObserve(pMachine, pStart, pEnd, stateId, rowPos, ts, pSettled);
    }
  }
  stateWinTrueForMaterialize(pMachine);

  size_t segmentCount = taosArrayGetSize(pMachine->pSegments);
  if (!hasState) {
    for (size_t index = 0; index < segmentCount; ++index) {
      SStateWinTrueForSegment* pSegment = taosArrayGet(pMachine->pSegments, index);
      if (!pSegment->qualified) {
        resetTrueForEvidence(&pSegment->startEvidence);
      }
      if (!pSegment->endConfirmed) {
        if (pSegment->qualified && index + 1 < segmentCount) {
          const SStateWinTrueForSegment* pTail = taosArrayGet(pMachine->pSegments, segmentCount - 1);
          pSegment->endResetLastPos = pTail->lastPos;
        }
        resetTrueForEvidence(&pSegment->endEvidence);
        pSegment->firstLeavePos = UINT64_MAX;
      }
    }
    return TSDB_CODE_SUCCESS;
  }

  size_t currentIndex = segmentCount;
  for (size_t index = 0; index < segmentCount; ++index) {
    SStateWinTrueForSegment* pSegment = taosArrayGet(pMachine->pSegments, index);
    if (pSegment->qualified && !pSegment->endConfirmed && pSegment->stateId == stateId) {
      currentIndex = index;
      break;
    }
  }
  if (currentIndex < segmentCount) {
    taosArrayRemoveBatch(pMachine->pSegments, currentIndex + 1, segmentCount - currentIndex - 1, NULL);
    SStateWinTrueForSegment* pSegment = taosArrayGet(pMachine->pSegments, currentIndex);
    pSegment->lastPos = rowPos;
    resetTrueForEvidence(&pSegment->endEvidence);
    pSegment->firstLeavePos = UINT64_MAX;
    pSegment->endResetLastPos = UINT64_MAX;
  } else if (segmentCount > 0) {
    SStateWinTrueForSegment* pTail = taosArrayGet(pMachine->pSegments, segmentCount - 1);
    if (!pTail->endConfirmed && pTail->stateId == stateId) {
      currentIndex = segmentCount - 1;
      pTail->lastPos = rowPos;
      if (!pTail->qualified) {
        pTail->qualified = advanceTrueForEvidence(pStart, &pTail->startEvidence, ts, hasStartEvidence);
      }
    }
  }
  if (currentIndex == segmentCount) {
    SStateWinTrueForSegment segment = {.stateId = stateId, .startPos = rowPos, .lastPos = rowPos,
                                      .firstLeavePos = UINT64_MAX, .endResetLastPos = UINT64_MAX};
    segment.qualified = hasStartEvidence ? advanceTrueForEvidence(pStart, &segment.startEvidence, ts, true)
                                         : isTrueForSatisfied(pStart, 0, 0, 0);
    if (taosArrayPush(pMachine->pSegments, &segment) == NULL) {
      return terrno;
    }
    currentIndex = segmentCount;
  }

  for (size_t index = 0; index < currentIndex; ++index) {
    SStateWinTrueForSegment* pSegment = taosArrayGet(pMachine->pSegments, index);
    if (!pSegment->qualified || pSegment->endConfirmed) {
      continue;
    }
    if (hasEndEvidence && pSegment->endEvidence.count == 0) {
      pSegment->firstLeavePos = rowPos;
    }
    pSegment->endConfirmed = advanceTrueForEvidence(pEnd, &pSegment->endEvidence, ts, hasEndEvidence);
  }

  return settleStateWinTrueForPrefix(pMachine, pStart, pEnd, rowPos, pSettled);
}

int32_t stateWinTrueForObserve(SStateWinTrueForMachine* pMachine, const STrueForInfo* pStart,
                              const STrueForInfo* pEnd, uint64_t stateId, uint64_t rowPos, int64_t ts,
                              bool hasStateEvidence, SArray* pSettled) {
  return stateWinTrueForObserveEvidence(pMachine, pStart, pEnd, stateId, rowPos, ts, hasStateEvidence,
                                        hasStateEvidence, hasStateEvidence, pSettled);
}

void stateWinTrueForClear(SStateWinTrueForMachine* pMachine) {
  if (pMachine != NULL) {
    stateWinTrueForMaterialize(pMachine);
    taosArrayDestroy(pMachine->pSegments);
    pMachine->pSegments = NULL;
    taosArrayDestroy(pMachine->pReplayStateSlots);
    pMachine->pReplayStateSlots = NULL;
    pMachine->pPendingRows = NULL;
    pMachine->pReplayKeys = NULL;
  }
}

int32_t stateWinTrueForResolveDeferred(SStateWinTrueForMachine* pMachine,
                                      SStateWinKeyRegistry* pRegistry, const STrueForInfo* pStart,
                                      int32_t columnCount) {
  stateWinTrueForMaterialize(pMachine);
  size_t count = taosArrayGetSize(pMachine->pSegments);
  if (count < 2) return TSDB_CODE_SUCCESS;
  // Resolve from the oldest pending boundary: a later candidate can hide a
  // compatible prefix that still belongs to the first visible window.
  for (size_t index = 1; index < count; ++index) {
    SStateWinTrueForSegment* pTail = taosArrayGet(pMachine->pSegments, index);
    if (pTail->deferredCompatibleStateId == 0) continue;
    SStateWinTrueForSegment* pPrev = taosArrayGet(pMachine->pSegments, index - 1);
    int32_t code = stateWinKeyRegistryMergePatterns(pRegistry, pPrev->stateId, pTail->deferredCompatibleStateId,
                                                     columnCount, &pPrev->stateId);
    if (code != TSDB_CODE_SUCCESS) return code;
    pPrev->lastPos = pTail->deferredCompatibleLastPos;
    resetTrueForEvidence(&pPrev->endEvidence);
    pPrev->firstLeavePos = UINT64_MAX;
    if (pTail->deferredCompatibleLastPos == pTail->lastPos) {
      taosArrayRemoveBatch(pMachine->pSegments, index, 1, NULL);
      --count;
      --index;
    } else {
      pTail->startPos = pTail->deferredCompatibleLastPos + 1;
      pTail->deferredCompatible = false;
      pTail->deferredCompatibleStateId = 0;
      if (pMachine->pPendingRows != NULL) {
        code = requalifyStateWinTrueForSegment(pMachine, pTail, pStart);
        if (code != TSDB_CODE_SUCCESS) return code;
      }
    }
  }
  return TSDB_CODE_SUCCESS;
}

bool stateWinTrueForVisiblePrefix(const SStateWinTrueForMachine* pMachine,
                                  SStateWinTrueForSegment* pSegment, uint64_t* pEndPos) {
  if (pMachine == NULL || pSegment == NULL || pEndPos == NULL) {
    return false;
  }
  size_t count = taosArrayGetSize(pMachine->pSegments);
  for (size_t index = 0; index < count; ++index) {
    SStateWinTrueForSegment* pCurrent = taosArrayGet(pMachine->pSegments, index);
    if (pCurrent->qualified) {
      if (pCurrent->lastPos == UINT64_MAX || pCurrent->lastPos < pCurrent->startPos) {
        return false;
      }
      *pSegment = *pCurrent;
      stateWinCountEvidence(pMachine, pSegment);
      *pEndPos = pCurrent->lastPos + 1;
      return true;
    }
  }
  return false;
}

typedef struct SStateWinStoredKey {
  char*  pData;
  size_t len;
  uint64_t compactId;
  uint64_t largeNextId;
} SStateWinStoredKey;

static void destroyStateWinStoredKey(void* param) {
  SStateWinStoredKey* pKey = param;
  taosMemoryFree(pKey->pData);
}

int32_t stateWinKeyRegistryIntern(SStateWinKeyRegistry* pRegistry, const void* pKey, size_t keyLen,
                                  uint64_t* pStateId) {
  if (pRegistry == NULL || pKey == NULL || keyLen == 0 || pStateId == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  bool useHash = keyLen < (1U << 20);
  uint64_t largeDigest = 0;
  uint64_t largeHeadId = 0;
  if (useHash) {
    if (pRegistry->pIds == NULL) {
      pRegistry->pIds = tSimpleHashInit(8, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY));
      if (pRegistry->pIds == NULL) {
        return terrno;
      }
    }
    uint64_t* pExisting = tSimpleHashGet(pRegistry->pIds, pKey, keyLen);
    if (pExisting != NULL) {
      *pStateId = *pExisting;
      return TSDB_CODE_SUCCESS;
    }
  } else {
    const uint8_t* bytes = pKey;
    largeDigest = UINT64_C(14695981039346656037);
    for (size_t index = 0; index < keyLen; ++index) {
      largeDigest = (largeDigest ^ bytes[index]) * UINT64_C(1099511628211);
    }
    if (pRegistry->pLargeIds == NULL) {
      pRegistry->pLargeIds = tSimpleHashInit(8, taosGetDefaultHashFunction(TSDB_DATA_TYPE_UBIGINT));
      if (pRegistry->pLargeIds == NULL) return terrno;
    }
    uint64_t* pHeadId = tSimpleHashGet(pRegistry->pLargeIds, &largeDigest, sizeof(largeDigest));
    largeHeadId = pHeadId == NULL ? 0 : *pHeadId;
    for (uint64_t stateId = largeHeadId; stateId != 0;) {
      SStateWinStoredKey* pExisting = taosArrayGet(pRegistry->pKeys, stateId - 1);
      if (pExisting->len == keyLen && memcmp(pExisting->pData, pKey, keyLen) == 0) {
        *pStateId = stateId;
        return TSDB_CODE_SUCCESS;
      }
      stateId = pExisting->largeNextId;
    }
  }
  if (pRegistry->nextId == UINT64_MAX) {
    return TSDB_CODE_OUT_OF_RANGE;
  }
  if (pRegistry->pKeys == NULL) {
    pRegistry->pKeys = taosArrayInit(8, sizeof(SStateWinStoredKey));
    if (pRegistry->pKeys == NULL) {
      return terrno;
    }
  }
  SStateWinStoredKey storedKey = {.pData = taosMemoryMalloc(keyLen), .len = keyLen,
                                 .largeNextId = largeHeadId};
  if (storedKey.pData == NULL) {
    return terrno;
  }
  memcpy(storedKey.pData, pKey, keyLen);
  if (taosArrayPush(pRegistry->pKeys, &storedKey) == NULL) {
    taosMemoryFree(storedKey.pData);
    return terrno;
  }
  uint64_t stateId = pRegistry->nextId + 1;
  int32_t code = useHash ? tSimpleHashPut(pRegistry->pIds, pKey, keyLen, &stateId, sizeof(stateId))
                         : tSimpleHashPut(pRegistry->pLargeIds, &largeDigest, sizeof(largeDigest), &stateId,
                                          sizeof(stateId));
  if (code != TSDB_CODE_SUCCESS) {
    taosArrayRemove(pRegistry->pKeys, taosArrayGetSize(pRegistry->pKeys) - 1);
    taosMemoryFree(storedKey.pData);
    return code;
  }
  pRegistry->nextId = stateId;
  pRegistry->keyBytes += keyLen;
  *pStateId = stateId;
  return TSDB_CODE_SUCCESS;
}

static int32_t stateWinKeyRegistryInternRow(SStateWinKeyRegistry* pRegistry, SColumnInfoData* const* pColumns,
                                             int32_t columnCount, int32_t rowIndex, uint64_t* pStateId,
                                             bool* pComplete, bool allowPartial) {
  if (pRegistry == NULL || pColumns == NULL || columnCount <= 0 || rowIndex < 0 || pStateId == NULL ||
      pComplete == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  *pComplete = false;
  *pStateId = 0;
  size_t keyLen = 0;
  bool anyKnown = false;
  bool allKnown = true;
  for (int32_t index = 0; index < columnCount; ++index) {
    SColumnInfoData* pColumn = pColumns[index];
    if (pColumn == NULL) {
      return TSDB_CODE_INVALID_PARA;
    }
    if (colDataIsNull_s(pColumn, rowIndex)) {
      allKnown = false;
      if (!allowPartial) {
        return TSDB_CODE_SUCCESS;
      }
      if (keyLen > SIZE_MAX - sizeof(uint32_t)) {
        return TSDB_CODE_OUT_OF_RANGE;
      }
      keyLen += sizeof(uint32_t);
      continue;
    }
    anyKnown = true;
    char* pValue = colDataGetData(pColumn, rowIndex);
    if (pValue == NULL) {
      return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
    }
    int32_t valueLen = IS_VAR_DATA_TYPE(pColumn->info.type) ? calcStrBytesByType(pColumn->info.type, pValue)
                                                        : pColumn->info.bytes;
    if (valueLen < 0 || keyLen > SIZE_MAX - sizeof(uint32_t) ||
        (size_t)valueLen > SIZE_MAX - keyLen - sizeof(uint32_t)) {
      return TSDB_CODE_OUT_OF_RANGE;
    }
    keyLen += sizeof(uint32_t) + (size_t)valueLen;
  }
  if (!anyKnown) {
    return TSDB_CODE_SUCCESS;
  }

  char stackKey[128];
  char* pKey = keyLen <= sizeof(stackKey) ? stackKey : taosMemoryMalloc(keyLen);
  if (pKey == NULL) {
    return terrno;
  }
  size_t offset = 0;
  for (int32_t index = 0; index < columnCount; ++index) {
    SColumnInfoData* pColumn = pColumns[index];
    if (colDataIsNull_s(pColumn, rowIndex)) {
      uint32_t missing = UINT32_MAX;
      memcpy(pKey + offset, &missing, sizeof(missing));
      offset += sizeof(missing);
      continue;
    }
    char* pValue = colDataGetData(pColumn, rowIndex);
    uint32_t valueLen = IS_VAR_DATA_TYPE(pColumn->info.type) ? (uint32_t)calcStrBytesByType(pColumn->info.type, pValue)
                                                           : (uint32_t)pColumn->info.bytes;
    memcpy(pKey + offset, &valueLen, sizeof(valueLen));
    offset += sizeof(valueLen);
    memcpy(pKey + offset, pValue, valueLen);
    offset += valueLen;
  }
  int32_t code = stateWinKeyRegistryIntern(pRegistry, pKey, keyLen, pStateId);
  if (pKey != stackKey) taosMemoryFree(pKey);
  if (code == TSDB_CODE_SUCCESS) {
    *pComplete = allKnown;
  }
  return code;
}

int32_t stateWinKeyRegistryInternColumns(SStateWinKeyRegistry* pRegistry, SColumnInfoData* const* pColumns,
                                         int32_t columnCount, int32_t rowIndex, uint64_t* pStateId,
                                         bool* pComplete) {
  return stateWinKeyRegistryInternRow(pRegistry, pColumns, columnCount, rowIndex, pStateId, pComplete, false);
}

int32_t stateWinKeyRegistryInternPattern(SStateWinKeyRegistry* pRegistry, SColumnInfoData* const* pColumns,
                                         int32_t columnCount, int32_t rowIndex, uint64_t* pStateId,
                                         bool* pComplete) {
  return stateWinKeyRegistryInternRow(pRegistry, pColumns, columnCount, rowIndex, pStateId, pComplete, true);
}

int32_t stateWinKeyRegistryCompareRow(const SStateWinKeyRegistry* pRegistry, uint64_t stateId,
                                      SColumnInfoData* const* pColumns, int32_t columnCount, int32_t rowIndex,
                                      bool* pHasKnownColumn, bool* pCompatible) {
  if (pRegistry == NULL || pRegistry->pKeys == NULL || stateId == 0 || stateId > taosArrayGetSize(pRegistry->pKeys) ||
      pColumns == NULL || columnCount <= 0 || rowIndex < 0 || pHasKnownColumn == NULL || pCompatible == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  *pHasKnownColumn = false;
  *pCompatible = true;
  SStateWinStoredKey* pKey = taosArrayGet(pRegistry->pKeys, stateId - 1);
  size_t offset = 0;
  for (int32_t index = 0; index < columnCount; ++index) {
    if (pColumns[index] == NULL || offset > pKey->len || pKey->len - offset < sizeof(uint32_t)) {
      return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
    }
    uint32_t savedLen = 0;
    memcpy(&savedLen, pKey->pData + offset, sizeof(savedLen));
    offset += sizeof(savedLen);
    bool rowKnown = !colDataIsNull_s(pColumns[index], rowIndex);
    *pHasKnownColumn |= rowKnown;
    if (savedLen == UINT32_MAX) {
      continue;
    }
    if (savedLen > pKey->len - offset) {
      return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
    }
    if (rowKnown) {
      char* pValue = colDataGetData(pColumns[index], rowIndex);
      if (pValue == NULL) {
        return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
      }
      int32_t valueLen = IS_VAR_DATA_TYPE(pColumns[index]->info.type)
                             ? calcStrBytesByType(pColumns[index]->info.type, pValue)
                             : pColumns[index]->info.bytes;
      if (valueLen < 0) {
        return TSDB_CODE_OUT_OF_RANGE;
      }
      if ((uint32_t)valueLen != savedLen || memcmp(pValue, pKey->pData + offset, savedLen) != 0) {
        *pCompatible = false;
      }
    }
    offset += savedLen;
  }
  return offset == pKey->len ? TSDB_CODE_SUCCESS : TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
}

static bool stateWinStoredValueValid(int8_t type, const char* data, uint32_t length) {
  if (IS_STR_DATA_BLOB(type)) {
    return length >= BLOBSTR_HEADER_SIZE &&
           (uint64_t)BLOBSTR_HEADER_SIZE + blobDataLen(data) == length;
  }
  if (type == TSDB_DATA_TYPE_JSON) {
    if (length < CHAR_BYTES) return false;
    if (*data == TSDB_DATA_TYPE_NCHAR) {
      if (length < CHAR_BYTES + VARSTR_HEADER_SIZE) return false;
      VarDataLenT valueLen = 0;
      memcpy(&valueLen, data + CHAR_BYTES, sizeof(valueLen));
      return (uint64_t)CHAR_BYTES + VARSTR_HEADER_SIZE + valueLen == length;
    }
    if (*data == TSDB_DATA_TYPE_NULL) return length == CHAR_BYTES;
    if (*data == TSDB_DATA_TYPE_DOUBLE) return length == CHAR_BYTES + DOUBLE_BYTES;
    if (*data == TSDB_DATA_TYPE_BOOL) return length == CHAR_BYTES + CHAR_BYTES;
    return length >= sizeof(STag) && length <= INT32_MAX && tTagIsJson(data) &&
           ((const STag*)data)->len == length && tTagValidateJson((const STag*)data, (int32_t)length);
  }
  return length >= VARSTR_HEADER_SIZE && (uint64_t)VARSTR_HEADER_SIZE + varDataLen(data) == length;
}

int32_t stateWinKeyRegistryRestoreRow(const SStateWinKeyRegistry* pRegistry, uint64_t stateId,
                                      SColumnInfoData* const* pColumns, int32_t columnCount, int32_t rowIndex) {
  if (pRegistry == NULL || stateId == 0 || stateId > taosArrayGetSize(pRegistry->pKeys) ||
      pColumns == NULL || columnCount <= 0 || rowIndex < 0) {
    return TSDB_CODE_INVALID_PARA;
  }
  const SStateWinStoredKey* pKey = taosArrayGet(pRegistry->pKeys, stateId - 1);
  size_t offset = 0;
  for (int32_t index = 0; index < columnCount; ++index) {
    if (pColumns[index] == NULL || offset > pKey->len || pKey->len - offset < sizeof(uint32_t)) {
      return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
    }
    uint32_t length = 0;
    memcpy(&length, pKey->pData + offset, sizeof(length));
    offset += sizeof(length);
    if (length != UINT32_MAX && length > pKey->len - offset) {
      return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
    }
    if (length != UINT32_MAX && !IS_VAR_DATA_TYPE(pColumns[index]->info.type) &&
        length != pColumns[index]->info.bytes) {
      return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
    }
    uint64_t alignedValue[32];
    char* pValue = length == UINT32_MAX ? NULL : pKey->pData + offset;
    bool heapValue = false;
    if (pValue != NULL && IS_VAR_DATA_TYPE(pColumns[index]->info.type)) {
      if (length > sizeof(alignedValue)) {
        pValue = taosMemoryMalloc(length);
        if (pValue == NULL) return terrno;
        heapValue = true;
      } else {
        pValue = (char*)alignedValue;
      }
      memcpy(pValue, pKey->pData + offset, length);
      if (!stateWinStoredValueValid(pColumns[index]->info.type, pValue, length)) {
        if (heapValue) taosMemoryFree(pValue);
        return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
      }
    }
    int32_t code = colDataSetVal(pColumns[index], rowIndex, pValue, length == UINT32_MAX);
    if (heapValue) taosMemoryFree(pValue);
    if (code != TSDB_CODE_SUCCESS) return code;
    if (length != UINT32_MAX) offset += length;
  }
  return offset == pKey->len ? TSDB_CODE_SUCCESS : TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
}

int32_t stateWinKeyRegistryClassifyRow(SStateWinKeyRegistry* pRegistry, uint64_t previousStateId,
                                       SColumnInfoData* const* pColumns, int32_t columnCount, int32_t rowIndex,
                                       uint64_t* pStateId, bool* pComplete, bool* pHasKnownColumn,
                                       bool* pPreviousCompatible) {
  if (pRegistry == NULL || pColumns == NULL || columnCount <= 0 || rowIndex < 0 || pStateId == NULL ||
      pComplete == NULL || pHasKnownColumn == NULL || pPreviousCompatible == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  *pHasKnownColumn = false;
  *pPreviousCompatible = false;
  for (int32_t index = 0; index < columnCount; ++index) {
    if (pColumns[index] == NULL) {
      return TSDB_CODE_INVALID_PARA;
    }
    *pHasKnownColumn |= !colDataIsNull_s(pColumns[index], rowIndex);
  }
  int32_t code = stateWinKeyRegistryInternColumns(pRegistry, pColumns, columnCount, rowIndex, pStateId, pComplete);
  if (code != TSDB_CODE_SUCCESS || previousStateId == 0 || !*pHasKnownColumn) {
    return code;
  }
  bool ignoredKnown = false;
  return stateWinKeyRegistryCompareRow(pRegistry, previousStateId, pColumns, columnCount, rowIndex,
                                       &ignoredKnown, pPreviousCompatible);
}

int32_t stateWinTrueForObservePartialEnd(SStateWinTrueForMachine* pMachine, const STrueForInfo* pEnd,
                                         const SStateWinKeyRegistry* pRegistry,
                                         SColumnInfoData* const* pColumns, int32_t columnCount,
                                         int32_t rowIndex, uint64_t rowPos, int64_t ts) {
  if (pMachine == NULL || pRegistry == NULL || pColumns == NULL || columnCount <= 0 || rowIndex < 0) {
    return TSDB_CODE_INVALID_PARA;
  }
  stateWinTrueForMaterialize(pMachine);
  size_t count = taosArrayGetSize(pMachine->pSegments);
  for (size_t index = 0; index < count; ++index) {
    SStateWinTrueForSegment* pSegment = taosArrayGet(pMachine->pSegments, index);
    if (pSegment == NULL || pSegment->endConfirmed) {
      continue;
    }
    bool hasKnownColumn = false;
    bool compatible = false;
    int32_t code = stateWinKeyRegistryCompareRow(pRegistry, pSegment->stateId, pColumns, columnCount, rowIndex,
                                                  &hasKnownColumn, &compatible);
    if (code != TSDB_CODE_SUCCESS) {
      return code;
    }
    if (!pSegment->qualified) {
      resetTrueForEvidence(&pSegment->startEvidence);
    }
    if (!hasKnownColumn || compatible) {
      if (pSegment->qualified && index + 1 < count && pSegment->endEvidence.count > 0) {
        const SStateWinTrueForSegment* pTail = taosArrayGet(pMachine->pSegments, count - 1);
        pSegment->endResetLastPos = pTail->lastPos;
      }
      resetTrueForEvidence(&pSegment->endEvidence);
      pSegment->firstLeavePos = UINT64_MAX;
    } else if (pSegment->qualified) {
      if (pSegment->endEvidence.count == 0) {
        pSegment->firstLeavePos = rowPos;
      }
      pSegment->endConfirmed = advanceTrueForEvidence(pEnd, &pSegment->endEvidence, ts, true);
    }
  }
  return TSDB_CODE_SUCCESS;
}

// Accumulate defined columns without changing source rows or creating START evidence.
static int32_t stateWinKeyRegistryMergePatterns(SStateWinKeyRegistry* pRegistry, uint64_t previousId,
                                                uint64_t rowId, int32_t columnCount, uint64_t* pMergedId) {
  if (previousId == rowId) {
    *pMergedId = previousId;
    return TSDB_CODE_SUCCESS;
  }
  const SStateWinStoredKey* keys[] = {taosArrayGet(pRegistry->pKeys, previousId - 1),
                                     taosArrayGet(pRegistry->pKeys, rowId - 1)};
  if (keys[0] == NULL || keys[1] == NULL || keys[0]->len > SIZE_MAX - keys[1]->len) {
    return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  }
  char* merged = taosMemoryMalloc(keys[0]->len + keys[1]->len);
  if (merged == NULL) {
    return terrno;
  }
  size_t offsets[] = {0, 0};
  size_t mergedLen = 0;
  int32_t code = TSDB_CODE_SUCCESS;
  for (int32_t column = 0; column < columnCount; ++column) {
    uint32_t lengths[] = {0, 0};
    size_t sizes[] = {0, 0};
    for (int32_t key = 0; key < 2; ++key) {
      if (offsets[key] > keys[key]->len || keys[key]->len - offsets[key] < sizeof(uint32_t)) {
        code = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
        goto _exit;
      }
      memcpy(&lengths[key], keys[key]->pData + offsets[key], sizeof(uint32_t));
      size_t valueLen = lengths[key] == UINT32_MAX ? 0 : lengths[key];
      if (valueLen > keys[key]->len - offsets[key] - sizeof(uint32_t)) {
        code = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
        goto _exit;
      }
      sizes[key] = sizeof(uint32_t) + valueLen;
    }
    int32_t source = lengths[0] == UINT32_MAX ? 1 : 0;
    memcpy(merged + mergedLen, keys[source]->pData + offsets[source], sizes[source]);
    mergedLen += sizes[source];
    offsets[0] += sizes[0];
    offsets[1] += sizes[1];
  }
  if (offsets[0] != keys[0]->len || offsets[1] != keys[1]->len) {
    code = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
    goto _exit;
  }
  code = stateWinKeyRegistryIntern(pRegistry, merged, mergedLen, pMergedId);
_exit:
  taosMemoryFree(merged);
  return code;
}

static bool stateWinKeyIsComplete(const SStateWinKeyRegistry* pRegistry, uint64_t stateId, int32_t columnCount) {
  const SStateWinStoredKey* pKey = taosArrayGet(pRegistry->pKeys, stateId - 1);
  if (pKey == NULL) return false;
  size_t offset = 0;
  for (int32_t col = 0; col < columnCount; ++col) {
    if (offset > pKey->len || pKey->len - offset < sizeof(uint32_t)) return false;
    uint32_t len = 0;
    memcpy(&len, pKey->pData + offset, sizeof(len));
    offset += sizeof(len);
    if (len == UINT32_MAX || len > pKey->len - offset) return false;
    offset += len;
  }
  return offset == pKey->len;
}

int32_t stateWinTrueForObserveRow(SStateWinTrueForMachine* pMachine, SStateWinKeyRegistry* pRegistry,
                                  const STrueForInfo* pStart, const STrueForInfo* pEnd,
                                  SColumnInfoData* const* pColumns, int32_t columnCount, int32_t rowIndex,
                                  uint64_t rowPos, int64_t ts, SArray* pSettled) {
  if (pMachine == NULL || pRegistry == NULL || pColumns == NULL || columnCount <= 0 || pSettled == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  uint64_t stateId = 0;
  bool complete = false;
  int32_t code = stateWinKeyRegistryInternPattern(pRegistry, pColumns, columnCount, rowIndex, &stateId, &complete);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }
  if (stateId == 0) {
    return stateWinTrueForObserveEvidence(pMachine, pStart, pEnd, 0, rowPos, ts, false, false, false, pSettled);
  }
  if (complete && pMachine->pCountIndex != NULL && pMachine->pCountIndex->completeKeys) {
    return stateWinTrueForObserveEvidence(pMachine, pStart, pEnd, stateId, rowPos, ts, true, true, true, pSettled);
  }
  stateWinTrueForMaterialize(pMachine);
  size_t pendingCount = taosArrayGetSize(pMachine->pSegments);
  if (pendingCount > 1) {
    SStateWinTrueForSegment* pTail = taosArrayGet(pMachine->pSegments, pendingCount - 1);
    if (pTail->deferredCompatible) {
      bool known = false;
      bool compatible = false;
      SStateWinTrueForSegment* pPrev = taosArrayGet(pMachine->pSegments, pendingCount - 2);
      code = stateWinKeyRegistryCompareRow(pRegistry, pPrev->stateId, pColumns, columnCount, rowIndex,
                                           &known, &compatible);
      if (code != TSDB_CODE_SUCCESS) return code;
      if (compatible) {
        bool tailKnown = false;
        bool tailCompatible = false;
        code = stateWinKeyRegistryCompareRow(pRegistry, pTail->stateId, pColumns, columnCount, rowIndex,
                                             &tailKnown, &tailCompatible);
        if (code != TSDB_CODE_SUCCESS) return code;
        if (tailCompatible) {
          code = stateWinKeyRegistryMergePatterns(pRegistry, pTail->deferredCompatibleStateId, stateId,
                                                   columnCount, &pTail->deferredCompatibleStateId);
          if (code != TSDB_CODE_SUCCESS) return code;
          pTail->deferredCompatibleLastPos = rowPos;
        }
      } else {
        pTail->deferredCompatible = false;
      }
    }
  }
  if (complete) {
    size_t segmentCount = taosArrayGetSize(pMachine->pSegments);
    bool completeKeys = pEnd != NULL;
    for (size_t index = 0; completeKeys && index < segmentCount; ++index) {
      const SStateWinTrueForSegment* pSegment = taosArrayGet(pMachine->pSegments, index);
      if (!stateWinKeyIsComplete(pRegistry, pSegment->stateId, columnCount)) {
        completeKeys = false;
        break;
      }
    }
    if (completeKeys) {
      code = stateWinTrueForObserveEvidence(pMachine, pStart, pEnd, stateId, rowPos, ts, true, true, true, pSettled);
      if (pMachine->pCountIndex != NULL) pMachine->pCountIndex->completeKeys = true;
      return code;
    }
    for (size_t index = 0; index < segmentCount; ++index) {
      SStateWinTrueForSegment* pSegment = taosArrayGet(pMachine->pSegments, index);
      if (pSegment->endConfirmed || (!pSegment->qualified && index + 1 < segmentCount)) {
        continue;
      }
      if (pSegment->stateId == stateId) {
        break;
      }
      bool hasKnownColumn = false;
      bool compatible = false;
      code = stateWinKeyRegistryCompareRow(pRegistry, pSegment->stateId, pColumns, columnCount, rowIndex,
                                           &hasKnownColumn, &compatible);
      if (code != TSDB_CODE_SUCCESS) {
        return code;
      }
      if (compatible) {
        pSegment->stateId = stateId;
        break;
      }
    }
    return stateWinTrueForObserveEvidence(pMachine, pStart, pEnd, stateId, rowPos, ts, true, true, true, pSettled);
  }

  size_t segmentCount = taosArrayGetSize(pMachine->pSegments);
  for (size_t index = segmentCount; index > 0; --index) {
    SStateWinTrueForSegment* pSegment = taosArrayGet(pMachine->pSegments, index - 1);
    if (pSegment == NULL || !pSegment->qualified || pSegment->endConfirmed) {
      continue;
    }
    bool hasKnownColumn = false;
    bool compatible = false;
    code = stateWinKeyRegistryCompareRow(pRegistry, pSegment->stateId, pColumns, columnCount, rowIndex,
                                         &hasKnownColumn, &compatible);
    if (code != TSDB_CODE_SUCCESS) {
      return code;
    }
    if (compatible) {
      if (pMachine->extendOption == STATE_WIN_EXTEND_OPTION_FORWARD && index == 1) {
        // EXTEND(2) defers a row compatible with both windows until the next state is known.
        continue;
      }
      code = stateWinKeyRegistryMergePatterns(pRegistry, pSegment->stateId, stateId, columnCount,
                                              &pSegment->stateId);
      if (code != TSDB_CODE_SUCCESS) {
        return code;
      }
      pSegment->lastPos = rowPos;
      resetTrueForEvidence(&pSegment->endEvidence);
      pSegment->firstLeavePos = UINT64_MAX;
      taosArrayRemoveBatch(pMachine->pSegments, index, segmentCount - index, NULL);
      code = stateWinTrueForObservePartialEnd(pMachine, pEnd, pRegistry, pColumns, columnCount, rowIndex, rowPos, ts);
      if (code != TSDB_CODE_SUCCESS) {
        return code;
      }
      if (pSegment->deferredCompatible && index > 1) {
        SStateWinTrueForSegment* pPrev = taosArrayGet(pMachine->pSegments, index - 2);
        if (pPrev->firstLeavePos != UINT64_MAX) pSegment->deferredCompatible = false;
      }
      return settleStateWinTrueForPrefix(pMachine, pStart, pEnd, rowPos, pSettled);
    }
  }
  if (segmentCount > 0) {
    SStateWinTrueForSegment* pTail = taosArrayGet(pMachine->pSegments, segmentCount - 1);
    bool hasKnownColumn = false;
    bool compatible = false;
    code = stateWinKeyRegistryCompareRow(pRegistry, pTail->stateId, pColumns, columnCount, rowIndex,
                                         &hasKnownColumn, &compatible);
    if (code != TSDB_CODE_SUCCESS) {
      return code;
    }
    if (compatible && !(pMachine->extendOption == STATE_WIN_EXTEND_OPTION_FORWARD && pTail->qualified &&
                        segmentCount == 1)) {
      code = stateWinKeyRegistryMergePatterns(pRegistry, pTail->stateId, stateId, columnCount, &pTail->stateId);
      if (code != TSDB_CODE_SUCCESS) {
        return code;
      }
      pTail->lastPos = rowPos;
      resetTrueForEvidence(&pTail->startEvidence);
      code = stateWinTrueForObservePartialEnd(pMachine, pEnd, pRegistry, pColumns, columnCount, rowIndex, rowPos, ts);
      if (code != TSDB_CODE_SUCCESS) {
        return code;
      }
      return settleStateWinTrueForPrefix(pMachine, pStart, pEnd, rowPos, pSettled);
    }
  }
  code = stateWinTrueForObservePartialEnd(pMachine, pEnd, pRegistry, pColumns, columnCount, rowIndex, rowPos, ts);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }
  segmentCount = taosArrayGetSize(pMachine->pSegments);
  if (segmentCount > 0) {
    SStateWinTrueForSegment* pTail = taosArrayGet(pMachine->pSegments, segmentCount - 1);
    if (pTail->stateId == stateId && !pTail->endConfirmed) {
      pTail->lastPos = rowPos;
      return settleStateWinTrueForPrefix(pMachine, pStart, pEnd, rowPos, pSettled);
    }
  }
  SStateWinTrueForSegment segment = {.stateId = stateId, .startPos = rowPos, .lastPos = rowPos,
                                    .firstLeavePos = UINT64_MAX, .endResetLastPos = UINT64_MAX};
  if (pMachine->extendOption == STATE_WIN_EXTEND_OPTION_FORWARD && segmentCount > 0) {
    SStateWinTrueForSegment* pPrev = taosArrayGet(pMachine->pSegments, segmentCount - 1);
    bool known = false;
    bool compatible = false;
    code = stateWinKeyRegistryCompareRow(pRegistry, pPrev->stateId, pColumns, columnCount, rowIndex,
                                         &known, &compatible);
    if (code != TSDB_CODE_SUCCESS) return code;
    segment.deferredCompatible = !pPrev->endConfirmed && compatible;
    if (segment.deferredCompatible) {
      segment.deferredCompatibleLastPos = rowPos;
      segment.deferredCompatibleStateId = stateId;
    }
  }
  segment.qualified = isTrueForSatisfied(pStart, 0, 0, 0);
  if (pMachine->pSegments == NULL) {
    pMachine->pSegments = taosArrayInit(4, sizeof(SStateWinTrueForSegment));
    if (pMachine->pSegments == NULL) {
      return terrno;
    }
  }
  if (taosArrayPush(pMachine->pSegments, &segment) == NULL) {
    return terrno;
  }
  return settleStateWinTrueForPrefix(pMachine, pStart, pEnd, rowPos, pSettled);
}

int32_t stateWinTrueForObserveBlock(SStateWinTrueForMachine* pMachine, SStateWinKeyRegistry* pRegistry,
                                    SStateWinPendingRows* pPending, const STrueForInfo* pStart,
                                    const STrueForInfo* pEnd, const SSDataBlock* pBlock,
                                    SColumnInfoData* const* pColumns, int32_t columnCount,
                                    const SColumnInfoData* pTsColumn, SArray* pSettled) {
  return stateWinTrueForObserveSlice(pMachine, pRegistry, pPending, pStart, pEnd, pBlock, pColumns,
                                     columnCount, pTsColumn, 0, pBlock != NULL ? pBlock->info.rows : 0, pSettled);
}

int32_t stateWinTrueForObserveSlice(SStateWinTrueForMachine* pMachine, SStateWinKeyRegistry* pRegistry,
                                    SStateWinPendingRows* pPending, const STrueForInfo* pStart,
                                    const STrueForInfo* pEnd, const SSDataBlock* pBlock,
                                    SColumnInfoData* const* pColumns, int32_t columnCount,
                                    const SColumnInfoData* pTsColumn, int32_t startRow, int32_t endRow,
                                    SArray* pSettled) {
  if (pMachine == NULL || pRegistry == NULL || pPending == NULL || pBlock == NULL || pColumns == NULL ||
      columnCount <= 0 || pTsColumn == NULL || pSettled == NULL || startRow < 0 || endRow < startRow ||
      endRow > pBlock->info.rows ||
      pTsColumn->info.type != TSDB_DATA_TYPE_TIMESTAMP) {
    return TSDB_CODE_INVALID_PARA;
  }
  const int64_t* pTimestamps = (const int64_t*)pTsColumn->pData;
  if (endRow > startRow && pTimestamps == NULL) {
    return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  }
  for (int32_t row = startRow; row < endRow; ++row) {
    if (colDataIsNull_s(pTsColumn, row)) {
      return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
    }
  }
  int32_t tsSlot = pMachine->pReplayStateSlots == NULL
      ? stateWinReplayColumnSlot(pBlock, pTsColumn) : pMachine->replayTsSlot;
  if (pMachine->pReplayStateSlots != NULL &&
      (tsSlot < 0 || tsSlot >= taosArrayGetSize(pBlock->pDataBlock) ||
       !stateWinReplayColumnMatches(taosArrayGet(pBlock->pDataBlock, tsSlot), pTsColumn))) {
    return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  }
  if (tsSlot < 0) return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  if (pMachine->pReplayStateSlots == NULL) {
    pMachine->pReplayStateSlots = taosArrayInit(columnCount, sizeof(int32_t));
    if (pMachine->pReplayStateSlots == NULL) return terrno;
  } else if (taosArrayGetSize(pMachine->pReplayStateSlots) != columnCount ||
             pMachine->replayTsSlot != tsSlot) {
    return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  }
  for (int32_t col = 0; col < columnCount; ++col) {
    int32_t* pSaved = col < taosArrayGetSize(pMachine->pReplayStateSlots)
        ? taosArrayGet(pMachine->pReplayStateSlots, col) : NULL;
    if (pSaved != NULL) {
      if (*pSaved < 0 || *pSaved >= taosArrayGetSize(pBlock->pDataBlock) ||
          !stateWinReplayColumnMatches(taosArrayGet(pBlock->pDataBlock, *pSaved), pColumns[col])) {
        return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
      }
      continue;
    }
    int32_t slot = stateWinReplayColumnSlot(pBlock, pColumns[col]);
    if (slot < 0) return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
    if (taosArrayPush(pMachine->pReplayStateSlots, &slot) == NULL) {
      return terrno;
    }
  }
  pMachine->pPendingRows = pPending;
  pMachine->pReplayKeys = pRegistry;
  pMachine->replayTsSlot = tsSlot;
  uint64_t firstRowPos = pPending->nextRowPos;
  uint64_t ordinal = 0;
  int32_t code = stateWinPendingRowsAppendSlice(pPending, pBlock, startRow, endRow, &ordinal);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }
  for (int32_t row = startRow; row < endRow; ++row) {
    code = stateWinTrueForObserveRow(pMachine, pRegistry, pStart, pEnd, pColumns, columnCount, row,
                                     firstRowPos + row - startRow, pTimestamps[row], pSettled);
    if (code != TSDB_CODE_SUCCESS) {
      return code;
    }
  }
  return TSDB_CODE_SUCCESS;
}

int32_t stateWinKeyRegistryCompact(SStateWinKeyRegistry* pRegistry, SStateWinTrueForMachine* pMachine,
                                    SArray* pSettled, uint64_t* pPreviousStateId) {
  if (pRegistry == NULL || pMachine == NULL) return TSDB_CODE_INVALID_PARA;
  SArray* lists[] = {pMachine->pSegments, pSettled};
  size_t references = 2 * taosArrayGetSize(lists[0]) + taosArrayGetSize(lists[1]) + 1;
  size_t keyCount = taosArrayGetSize(pRegistry->pKeys);
  // Amortize rebuilding without retaining all historical keys in a live group.
  if ((keyCount <= 64 && pRegistry->keyBytes <= (1U << 20)) || keyCount <= 2 * references) {
    return TSDB_CODE_SUCCESS;
  }
  return stateWinKeyRegistryCompactAll(pRegistry, pMachine, pSettled, pPreviousStateId);
}

int32_t stateWinKeyRegistryCompactAll(SStateWinKeyRegistry* pRegistry, SStateWinTrueForMachine* pMachine,
                                       SArray* pSettled, uint64_t* pPreviousStateId) {
  if (pRegistry == NULL || pMachine == NULL) return TSDB_CODE_INVALID_PARA;
  SArray* lists[] = {pMachine->pSegments, pSettled};
  size_t keyCount = taosArrayGetSize(pRegistry->pKeys);
  stateWinTrueForMaterialize(pMachine);
  for (size_t index = 0; index < keyCount; ++index) {
    ((SStateWinStoredKey*)taosArrayGet(pRegistry->pKeys, index))->compactId = 0;
  }
  size_t liveCount = 0;
  for (int32_t list = 0; list < 3; ++list) {
    size_t count = list < 2 ? taosArrayGetSize(lists[list]) : (pPreviousStateId && *pPreviousStateId ? 1 : 0);
    for (size_t index = 0; index < count; ++index) {
      const SStateWinTrueForSegment* segment = list < 2 ? taosArrayGet(lists[list], index) : NULL;
      uint64_t ids[] = {segment != NULL ? segment->stateId : *pPreviousStateId,
                        segment != NULL ? segment->deferredCompatibleStateId : 0};
      for (int32_t reference = 0; reference < 2; ++reference) {
        uint64_t id = ids[reference];
        if (reference == 1 && id == 0) continue;
        if (id == 0 || id > keyCount) return TSDB_CODE_INVALID_PARA;
        SStateWinStoredKey* key = taosArrayGet(pRegistry->pKeys, id - 1);
        if (key->compactId == 0) {
          key->compactId = id;
          ++liveCount;
        }
      }
    }
  }
  if (liveCount == keyCount) return TSDB_CODE_SUCCESS;
  SStateWinKeyRegistry compact = {0};
  int32_t code = TSDB_CODE_SUCCESS;
  for (int32_t list = 0; list < 3; ++list) {
    size_t count = list < 2 ? taosArrayGetSize(lists[list]) : (pPreviousStateId && *pPreviousStateId ? 1 : 0);
    for (size_t index = 0; index < count; ++index) {
      uint64_t id = list < 2 ? ((SStateWinTrueForSegment*)taosArrayGet(lists[list], index))->stateId
                            : *pPreviousStateId;
      if (id == 0 || id > keyCount) {
        code = TSDB_CODE_INVALID_PARA;
        goto _end;
      }
      SStateWinStoredKey* key = taosArrayGet(pRegistry->pKeys, id - 1);
      code = stateWinKeyRegistryIntern(&compact, key->pData, key->len, &key->compactId);
      if (code != TSDB_CODE_SUCCESS) goto _end;
      if (list == 0) {
        const SStateWinTrueForSegment* segment = taosArrayGet(lists[0], index);
        id = segment->deferredCompatibleStateId;
        if (id != 0) {
          if (id > keyCount) {
            code = TSDB_CODE_INVALID_PARA;
            goto _end;
          }
          key = taosArrayGet(pRegistry->pKeys, id - 1);
          code = stateWinKeyRegistryIntern(&compact, key->pData, key->len, &key->compactId);
          if (code != TSDB_CODE_SUCCESS) goto _end;
        }
      }
    }
  }
  // Do not change any externally held ID until every allocation has succeeded.
  for (int32_t list = 0; list < 2; ++list) {
    for (size_t index = 0; index < taosArrayGetSize(lists[list]); ++index) {
      SStateWinTrueForSegment* segment = taosArrayGet(lists[list], index);
      SStateWinStoredKey* key = taosArrayGet(pRegistry->pKeys, segment->stateId - 1);
      segment->stateId = key->compactId;
      if (segment->deferredCompatibleStateId != 0) {
        key = taosArrayGet(pRegistry->pKeys, segment->deferredCompatibleStateId - 1);
        segment->deferredCompatibleStateId = key->compactId;
      }
    }
  }
  if (pPreviousStateId && *pPreviousStateId) {
    SStateWinStoredKey* key = taosArrayGet(pRegistry->pKeys, *pPreviousStateId - 1);
    *pPreviousStateId = key->compactId;
  }
  stateWinKeyRegistryClear(pRegistry);
  *pRegistry = compact;
  return TSDB_CODE_SUCCESS;
_end:
  stateWinKeyRegistryClear(&compact);
  return code;
}

void stateWinKeyRegistryClear(SStateWinKeyRegistry* pRegistry) {
  if (pRegistry != NULL) {
    tSimpleHashCleanup(pRegistry->pIds);
    pRegistry->pIds = NULL;
    tSimpleHashCleanup(pRegistry->pLargeIds);
    pRegistry->pLargeIds = NULL;
    taosArrayDestroyEx(pRegistry->pKeys, destroyStateWinStoredKey);
    pRegistry->pKeys = NULL;
    pRegistry->nextId = 0;
    pRegistry->keyBytes = 0;
  }
}

int32_t stateWinKeyRegistryGetKey(const SStateWinKeyRegistry* pRegistry, uint64_t stateId,
                                  const void** ppKey, size_t* pLength) {
  if (pRegistry == NULL || ppKey == NULL || pLength == NULL || stateId == 0 ||
      stateId > taosArrayGetSize(pRegistry->pKeys)) {
    return TSDB_CODE_INVALID_PARA;
  }
  const SStateWinStoredKey* pKey = taosArrayGet(pRegistry->pKeys, stateId - 1);
  if (pKey == NULL || pKey->pData == NULL || pKey->len == 0) return TSDB_CODE_INVALID_PARA;
  *ppKey = pKey->pData;
  *pLength = pKey->len;
  return TSDB_CODE_SUCCESS;
}
