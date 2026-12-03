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
#include "cmdnodes.h"
#include "dataSinkInt.h"
#include "executil.h"
#include "executorInt.h"
#include "libs/new-stream/stream.h"
#include "operator.h"
#include "osMemPool.h"
#include "osMemory.h"
#if defined(BUILD_TEST)
#include "ttestgate.h"
#include "osFile.h"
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
#include "taosdef.h"
#include "tarray.h"
#include "tcompare.h"
#include "tdatablock.h"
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

  code = createExecTaskInfo(pSubplan, pTask, readHandle, taskId, vgId, sql, model, &subEndPoints, false);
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

  void*           info = pOperator->info;
  STableScanBase* pScanBaseInfo = NULL;

  if (QUERY_NODE_PHYSICAL_PLAN_TABLE_SCAN == nodeType(pOperator->pPhyNode)) {
    pScanBaseInfo = &((STableScanInfo*)info)->base;
    setReadHandle(handle, pScanBaseInfo);
  } else if (QUERY_NODE_PHYSICAL_PLAN_TABLE_MERGE_SCAN == nodeType(pOperator->pPhyNode)) {
    pScanBaseInfo = &((STableMergeScanInfo*)info)->base;
    setReadHandle(handle, pScanBaseInfo);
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
        qInfo("table uid:0x%" PRIx64 " is unqualified for tag condition, %s", t->childUid, idstr);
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
void qUpdateOperatorParam(qTaskInfo_t tinfo, void* pParam) {
  TD_SEAM_VOID(qUpdateOperatorParam, void (*)(qTaskInfo_t, void*), (tinfo, pParam));
  SExecTaskInfo* pTask = (SExecTaskInfo*)tinfo;
  SOperatorParam* pNewParam = (SOperatorParam*)pParam;
  if (pTask->pRoot && pTask->pRoot->operatorType != pNewParam->opType) {
    qError("%s, %s operator type mismatch, task operator type:%d, "
           "new param operator type:%d", GET_TASKID(pTask), __func__,
           pTask->pRoot->operatorType,
           pNewParam->opType);
    qDestroyOperatorParam((SOperatorParam*)pParam);
    return;
  }
  if (!pTask->paramSet && pTask->pOpParam != pNewParam) {
    qDestroyOperatorParam(pTask->pOpParam);
  }

  pTask->pOpParam = pNewParam;
  pTask->paramSet = false;
}

void qRemoveOperatorParam(qTaskInfo_t tinfo, void* pParam) {
  SExecTaskInfo* pTask = (SExecTaskInfo*)tinfo;
  // Only remove when the task still holds exactly this param as pending (unconsumed):
  // a consumed param is owned by the operator chain, and a mismatch in
  // qUpdateOperatorParam already destroyed the new one -- both must not be touched here.
  if (NULL != pParam && pTask->pOpParam == pParam && !pTask->paramSet) {
    pTask->pOpParam = NULL;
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

int32_t qCreateExecTask(SReadHandle* readHandle, int32_t vgId, uint64_t taskId, SSubplan* pSubplan,
                        qTaskInfo_t* pTaskInfo, DataSinkHandle* handle, int8_t compressResult, char* sql,
                        EOPTR_EXEC_MODEL model, SArray** subEndPoints, bool enableExplain) {
  taosRegexSetPoolSize(tsNumOfQueryThreads);
  SExecTaskInfo** pTask = (SExecTaskInfo**)pTaskInfo;
  (void)taosThreadOnce(&initPoolOnce, initRefPool);

  qDebug("start to create task, TID:0x%" PRIx64 " QID:0x%" PRIx64 ", vgId:%d, subEndPoinsNum:%d, enableExplain:%d", 
    taskId, pSubplan->id.queryId, vgId, (int32_t)taosArrayGetSize(subEndPoints ? *subEndPoints : NULL), enableExplain);

  readHandle->uid = 0;
  int32_t code = createExecTaskInfo(pSubplan, pTask, readHandle, taskId, vgId, sql, model, subEndPoints, enableExplain);
  if (code != TSDB_CODE_SUCCESS || NULL == *pTask) {
    qError("failed to createExecTaskInfo, code:%s", tstrerror(code));
    goto _error;
  }
    
  if (handle) {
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
    } else if (nodeType(pSubplan->pDataSink) == QUERY_NODE_PHYSICAL_PLAN_DISPATCH) {
      ((SDataDispatcherNode*)pSubplan->pDataSink)->localBlockExchange = false;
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
  bool         directBlock = pLocal != NULL && pLocal->directBlock;
  bool         directAlignScan = directBlock && isVirtualAlignSeedScan(pTaskInfo->pRoot);
  bool         streamLocalBlock = directBlock && pLocal->putBlockFp != NULL;

  if (pTaskInfo->pOpParam && !pTaskInfo->paramSet) {
    pTaskInfo->paramSet = true;
    code = pTaskInfo->pRoot->fpSet.getNextExtFn(pTaskInfo->pRoot, pTaskInfo->pOpParam, &pRes);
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
    if (directBlock) {
      // Local block exchange transfers the operator result block directly to
      // the sink. A scan operator rotates to a fresh output block before its
      // next getNext call, so queued blocks are never overwritten.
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
    currentBytes += (int64_t)blockDataGetSize(p);
    QUERY_CHECK_CONDITION((p->info.rows > 0 || isEog), code, lino, _end, TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR);

    if (directAlignScan) {
      code = detachVirtualAlignScanBlock(pTaskInfo->pRoot, p);
      QUERY_CHECK_CODE(code, lino, _end);
    }

    if (streamLocalBlock) {
      bool continueExec = true;
      code = pLocal->putBlockFp(pLocal->putBlockParam, p, &continueExec);
      QUERY_CHECK_CODE(code, lino, _end);

      if (!continueExec) {
        pLocal->continueExec = false;
        break;
      }
    } else {
      void* tmp = taosArrayPush(pResList, &p);
      if (!tmp && directAlignScan) blockDataDestroy(p);
      QUERY_CHECK_NULL(tmp, code, lino, _end, terrno);
    }

    // Bound control-only responses independently of DATA row thresholds.
    if (processOneBlock ||
        (!streamLocalBlock && (current >= rowsThreshold || currentBytes >= bytesThreshold ||
                               (pTaskInfo->readerGroupOutput && blockIndex >= QUERY_EXEC_FETCH_MAX_EVENTS)))) {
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

  *hasMore = (pRes != NULL);
  el = (taosGetTimestampUs() - st);

  pTaskInfo->cost.elapsedTime += el;
  if (NULL == pRes) {
    *useconds = pTaskInfo->cost.elapsedTime;
  }

_end:
  (void)cleanUpUdfs();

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

  if (pTaskInfo->owner != 0) {
    qError("%s-%p execTask is now executed by thread:%p", GET_TASKID(pTaskInfo), pTaskInfo, (void*)curOwner);
    pTaskInfo->code = TSDB_CODE_QRY_IN_EXEC;

    taosRUnLockLatch(&pTaskInfo->lock);
    return pTaskInfo->code;
  }

  pTaskInfo->owner = threadId;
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
  if (pTaskInfo->pOpParam && !pTaskInfo->paramSet) {
    pTaskInfo->paramSet = true;
    code = pTaskInfo->pRoot->fpSet.getNextExtFn(pTaskInfo->pRoot, pTaskInfo->pOpParam, pRes);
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

void qStopTaskOperators(SExecTaskInfo* pTaskInfo) {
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
  qStopTaskOperators(pTaskInfo);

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

static void printTaskExecCostInLog(SExecTaskInfo* pTaskInfo) {
  STaskCostInfo* pSummary = &pTaskInfo->cost;
  int64_t        idleTime = pSummary->start - pSummary->created;

  SFileBlockLoadRecorder* pRecorder = pSummary->pRecoder;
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


void qDestroyTask(qTaskInfo_t qTaskHandle) {
  TD_SEAM_VOID(qDestroyTask, void (*)(qTaskInfo_t), (qTaskHandle));
  SExecTaskInfo* pTaskInfo = (SExecTaskInfo*)qTaskHandle;
  if (pTaskInfo == NULL) {
    return;
  }

  if (pTaskInfo->pRoot != NULL) {
    qDebug("%s execTask completed, numOfRows:%" PRId64, GET_TASKID(pTaskInfo), pTaskInfo->pRoot->resultInfo.totalRows);
  } else {
    qDebug("%s execTask completed", GET_TASKID(pTaskInfo));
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

int32_t streamClearStatesForOperators(qTaskInfo_t tInfo) {
  int32_t        code = 0;
  SExecTaskInfo* pTaskInfo = (SExecTaskInfo*)tInfo;
  SOperatorInfo* pOper = pTaskInfo->pRoot;
  pTaskInfo->code = TSDB_CODE_SUCCESS;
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

  if (pTaskInfo->owner != 0) {
    qError("%s-%p execTask is now executed by thread:%p", GET_TASKID(pTaskInfo), pTaskInfo, (void*)curOwner);
    pTaskInfo->code = TSDB_CODE_QRY_IN_EXEC;

    taosRUnLockLatch(&pTaskInfo->lock);
    return pTaskInfo->code;
  }

  pTaskInfo->owner = threadId;
  taosRUnLockLatch(&pTaskInfo->lock);

  // Stream compute tasks in the community build run via streamRunner ->
  // streamExecuteTask, bypassing qworker (which also calls this).  Set the
  // thread-local scalar context here so scalar subqueries embedded in the
  // stream operator (e.g. WHERE ts >= (SELECT ...)) can find their subJobCtx.
  setTaskScalarExtraInfo(tInfo);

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

// void streamSetTaskRuntimeInfo(qTaskInfo_t tinfo, SStreamRuntimeInfo* pStreamRuntimeInfo) {
//   SExecTaskInfo* pTaskInfo = (SExecTaskInfo*)tinfo;
//   pTaskInfo->pStreamRuntimeInfo = pStreamRuntimeInfo;
// }

int32_t qStreamCreateTableListForReader(void* pVnode, uint64_t suid, uint64_t uid, int8_t tableType,
                                        SNodeList* pGroupTags, bool groupSort, SNode* pTagCond, SNode* pTagIndexCond,
                                        SStorageAPI* storageAPI, void** pTableListInfo, SHashObj* groupIdMap) {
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

int32_t qStreamFilterTableListForReader(void* pVnode, SArray* uidList, int64_t version,
                                        SNodeList* pGroupTags, SNode* pTagCond, SNode* pTagIndexCond,
                                        SStorageAPI* storageAPI, SHashObj* groupIdMap, uint64_t suid, SArray** tableList) {
  int32_t code = TSDB_CODE_SUCCESS;
  SArray* uidListCopy = NULL;
  STableListInfo* pList = tableListCreate();
  if (pList == NULL) {
    code = terrno;
    goto end;
  }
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

bool isTrueForSatisfied(STrueForInfo* pTrueForInfo, int64_t skey, int64_t ekey, int64_t count) {
  if (pTrueForInfo == NULL) {
    return true;
  }

  bool durationSatisfied = (pTrueForInfo->duration <= 0) || (llabs(ekey - skey) >= pTrueForInfo->duration);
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
