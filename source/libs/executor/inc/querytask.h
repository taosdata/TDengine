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

#ifndef TDENGINE_QUERYTASK_H
#define TDENGINE_QUERYTASK_H

#ifdef __cplusplus
extern "C" {
  #endif
  
  #include "executorInt.h"

#define GET_TASKID(_t) (((SExecTaskInfo*)(_t))->id.str)

enum {
  // when this task starts to execute, this status will set
      TASK_NOT_COMPLETED = 0x1u,

  /* Task is over
   * 1. this status is used in one row result query process, e.g., count/sum/first/last/ avg...etc.
   * 2. when all data within queried time window, it is also denoted as query_completed
   */
      TASK_COMPLETED = 0x2u,
};

typedef struct STaskIdInfo {
  uint64_t queryId;  // this is also a request id
  uint64_t subplanId;
  uint64_t templateId;
  char*    str;
  int32_t  vgId;
  uint64_t taskId;
} STaskIdInfo;

typedef struct STaskCostInfo {
  int64_t                 created;
  int64_t                 start;
  uint64_t                elapsedTime;
  double                  extractListTime;
  double                  groupIdMapTime;
  SFileBlockLoadRecorder* pRecoder;
} STaskCostInfo;

typedef struct STaskStopInfo {
  SRWLatch lock;
  SArray*  pStopInfo;
} STaskStopInfo;

typedef struct {
  STqOffsetVal          currentOffset;  // for tmq
  bool                  needReseek;     // a previous poll failed, re-position from the consumer offset
  SMqBatchMetaRsp       btMetaRsp;      // for tmq fetching meta
  int8_t                sourceExcluded;
  int32_t               minPollRows;
  int64_t               timeout;
  int8_t                enableReplay;
  int64_t               startTs;          // msg.consume.start.ts in vnode tsdb precision, 0 = disabled
  int64_t               preparedStartTs;  // startTs used when the snapshot reader was last prepared

  int64_t               snapshotVer;
  SSchemaWrapper*       schema;
  char                  tbName[TSDB_TABLE_NAME_LEN];  // this is the current scan table: todo refactor
  SQueryTableDataCond   tableCond;
} STmqTaskInfo;

struct SExecTaskInfo {
  STaskIdInfo           id;
  uint32_t              status;
  STimeWindow           window;
  STaskCostInfo         cost;
  int64_t               owner;  // if it is in execution
  // Diagnostic timing (env TSDB_TRACE_TASK_TIME): wall and thread-CPU spent in exec rounds,
  // and the part of it spent handing blocks over / refilling the result block.
  int64_t               dbgRounds;
  int64_t               dbgWallUs;
  int64_t               dbgCpuUs;
  int64_t               dbgPutWallUs;
  int64_t               dbgPutCpuUs;
  int64_t               dbgRefillWallUs;
  int64_t               dbgRefillCpuUs;
  int64_t               dbgBlocks;
  int64_t               dbgFirstUs;
  int64_t               dbgLastUs;
  int32_t               code;
  int32_t               qbufQuota;  // total available buffer (in KB) during execution query
  int64_t               version;    // used for stream to record wal version, why not move to sschemainfo
  STmqTaskInfo          tmqInfo;
  SArray*               schemaInfos;
  const char*           sql;        // query sql string
  jmp_buf               env;        // jump to this position when error happens.
  EOPTR_EXEC_MODEL      execModel;  // operator execution model [batch model|stream model]
  SSubplan*             pSubplan;
  struct SOperatorInfo* pRoot;
  SLocalFetch           localFetch;
  bool                     readerGroupOutput;  // opt-in Reader DATA/EOG execution
  SArray*               pResultBlockList;  // result block list
  STaskStopInfo         stopInfo;
  SRWLatch              lock;  // secure the access of STableListInfo
  SStorageAPI           storageAPI;
  int32_t               paraId;
  int32_t               inputShardId;
  void*                 pGrowHandle;  // borrowed qworker context for dynamic shard growth
  uint64_t              paraGeneration;
  SParaRange            paraRange;
  SHashObj*             pScanSlices;
  void*                 localMergeHeader;  // borrowed node/task local-merge state
  SLocalMergeMemberIdentity localMergeMember;
  bool                  localMergeProducer;
  int8_t                dynamicTask;
  // vtable two-pass: phase-1 EOF keeps task/sink/reader alive for phase-2 rescan.
  // Mutability contract (same as dynamicTask): written ONLY during plan/operator
  // init, before the task is published to the qworker thread; read-only afterwards
  // (qworker reads it cross-thread via qIsNoQuickFreeTask without synchronization).
  // Never flip mid-execution -- a dynamic write here would need atomic access.
  bool                  noQuickFree;
  SOperatorParam*       pOpParam;
  bool                  paramSet;
  SQueryAutoQWorkerPoolCB* pWorkerCb;
  SMsgCb*                  pMsgCb;            // RPC callback (from client or qnode), safe for pure computation operators
  SStreamRuntimeInfo*      pStreamRuntimeInfo;
  // Blocks this task's operators have reclaimed from their consumers. Task-scoped because a
  // consumer always gives a block back to the task that produced it, and a task only knows its
  // root. Homogeneous in practice: only a root operator is ever planned for TRANSFER, so every
  // block that enters the pool was built from the same output descriptor and the pool needs no
  // layout matching.
  SOptrBlockPool           blockPool;
  SArray*                       pReaderTableRanges;  // Owned STableScanRange array in final table order.
  bool                     reuseReaderOnReset;
  bool                          dimensionScanReset;  // scoped to the owned dimension reset callback
  bool                          timeAlignBatchChecked;
  bool                          timeAlignBatchSafe;
  bool                          timeAlignBatchSuperTable;
  bool                          timeAlignBatchActive;
  struct SOperatorInfo*         timeAlignBatchHost;
  STimeWindow                   timeAlignBatchWindow;
  STimeWindow                   timeAlignBatchEnvelope;
  bool                     ownStreamRtInfo;
  STaskSubJobCtx*          pSubJobCtx;
  bool                     enableExplain;     // enable explain flag
  int64_t                  txnId;             // batch meta txn: carries txn context for in-txn meta visibility
  const SCorrelationRuntimeOps* pCorrelationOps;
  SCorrelationTaskSession*      pCorrelationSession;
  SArray*                       pCorrelationStats;  // SExplainCorrelationStat entries for this task.
  char                     extErrMsg[TSDB_EXT_ERR_MSG_LEN];  // federated query: remote-side error message (empty string = none)
  bool                     hasExtPushdownDiag;
  SExtPushdownDiagnostic   extPushdownDiag;
  void *charsetCxt;  // Cached connection converter; not owned by the task.
};

void    buildTaskId(uint64_t taskId, uint64_t queryId, char* dst, int32_t len);
int32_t doCreateTask(uint64_t queryId, uint64_t taskId, int32_t vgId, EOPTR_EXEC_MODEL model, SStorageAPI* pAPI,
                     SExecTaskInfo** pTaskInfo);
void    doDestroyTask(SExecTaskInfo* pTaskInfo);
void    setTaskKilled(SExecTaskInfo* pTaskInfo, int32_t rspCode);
void    setTaskStatus(SExecTaskInfo* pTaskInfo, int8_t status);
int32_t createExecTaskInfo(SSubplan* pPlan, SExecTaskInfo** pTaskInfo, SReadHandle* pHandle, uint64_t taskId,
                           int32_t vgId, char* sql, EOPTR_EXEC_MODEL model, SArray** subEndPoints, bool enableExplain,
                           const SExecTaskPara* pPara);
int32_t qAppendTaskStopInfo(SExecTaskInfo* pTaskInfo, SExchangeOpStopInfo* pInfo);
int32_t getTableListInfo(const SExecTaskInfo* pTaskInfo, SArray** pList);
void resetStreamScanScalarCache(STaskSubJobCtx* ctx, const SReadHandle* handle);
void destroySubJobCtx(STaskSubJobCtx* pCtx);

#ifdef __cplusplus
}
#endif

#endif  // TDENGINE_QUERYTASK_H
