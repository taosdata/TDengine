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

#ifndef _TD_SCHEDULER_H_
#define _TD_SCHEDULER_H_

#ifdef __cplusplus
extern "C" {
#endif

#include "catalog.h"
#include "planner.h"
#include "tmsg.h"

typedef struct SQueryProfileSummary {
  int64_t startTs;  // Object created and added into the message queue
  int64_t endTs;    // the timestamp when the task is completed
  int64_t cputime;  // total cpu cost, not execute elapsed time

  int64_t loadRemoteDataDuration;  // remote io time
  int64_t loadNativeDataDuration;  // native disk io time

  uint64_t loadNativeData;  // blocks + SMA + header files
  uint64_t loadRemoteData;  // remote data acquired by exchange operator.

  uint64_t waitDuration;  // the time to waiting to be scheduled in queue does matter, so we need to record it
  int64_t  addQTs;  // the time to be added into the message queue, used to calculate the waiting duration in queue.

  uint64_t totalRows;
  uint64_t loadRows;
  uint32_t totalBlocks;
  uint32_t loadBlocks;
  uint32_t loadBlockAgg;
  uint32_t skipBlocks;
  uint64_t resultSize;  // generated result size in Kb.
} SQueryProfileSummary;

typedef void (*schedulerExecFp)(SExecResult* pResult, void* param, int32_t code);
/* rpcOwned is non-zero when pResult is the transport's message buffer and must be released
 * with rpcFreeCont instead of taosMemoryFree. */
typedef void (*schedulerFetchFp)(void* pResult, void* param, int32_t code, int8_t rpcOwned);
typedef bool (*schedulerChkKillFp)(void* param);

typedef struct SSchedulerReq {
  bool               syncReq;
  bool               localReq;
  bool               inlineTaskLaunch;
  SRequestConnInfo*  pConn;
  SArray*            pNodeList;
  SQueryPlan*        pDag;
  int64_t            allocatorRefId;
  const char*        sql;
  int64_t            startTs;
  int64_t            txnId;  // batch meta txn ID for same-txn visibility
  schedulerExecFp    execFp;
  schedulerFetchFp   fetchFp;
  void*              cbParam;
  int32_t            fetchWindow;
  void (*cbParamFreeFp)(void*);
  schedulerChkKillFp chkKillFp;
  void*              chkKillParam;
  SExecResult*       pExecRes;
  void**             pFetchRes;
  int8_t             source;
  int8_t             secureDelete;
  int8_t             cqMode;
  int8_t             cqVersion;
  void*              pWorkerCb;
  int8_t             firstDayOfWeek; /* 0-6, resolved by client before dispatch */
  SCorrelationExecution correlation;
  const SArray*      pCorrelationParamDefs;       // Borrowed; scheduler duplicates the array.
  const SArray*      pCorrelationParamValues;     // Borrowed; scheduler deep-copies value payloads.
  const SNodeList*   pCorrelationTimeRangeInit;   // Borrowed; scheduler serializes the node list.
  const SArray*      pExternalSubquerySources;  // Borrowed producer endpoints from the parent job.
  bool*              pPlanTaken;  // Optional out; true means scheduler owns or has freed pDag.
} SSchedulerReq;

int32_t schedulerInit(void);

int32_t schedulerExecJob(SSchedulerReq* pReq, int64_t* pJob);

int32_t schedulerFetchRows(int64_t jobId, SSchedulerReq* pReq);

int32_t schedulerGetTasksStatus(int64_t job, SArray* pSub);

int32_t schedulerGetJobPhase(int64_t jobId, int32_t *pPhase, int64_t *pPhaseStartTime);

void schedulerStopQueryHb(void* pTrans);

int32_t schedulerUpdatePolicy(int32_t policy);
int32_t schedulerEnableReSchedule(bool enableResche);

int32_t initClientId(void);
uint64_t getClientId(void);

/**
 * Cancel query job
 * @param pJob
 * @return
 */
// int32_t scheduleCancelJob(void *pJob);

/**
 * Free the query job
 * @param pJob
 */
void schedulerFreeJob(int64_t* job, int32_t errCode);

void schedulerDestroy(void);

int32_t schedulerValidatePlan(SQueryPlan* pPlan);

#ifdef __cplusplus
}
#endif

#endif /*_TD_SCHEDULER_H_*/
