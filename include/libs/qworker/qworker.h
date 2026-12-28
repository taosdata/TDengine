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

#ifndef _TD_QWORKER_H_
#define _TD_QWORKER_H_

#ifdef __cplusplus
extern "C" {
#endif

#include "executor.h"
#include "tmsg.h"
#include "tmsgcb.h"
#include "trpc.h"

enum {
  NODE_TYPE_VNODE = 1,
  NODE_TYPE_QNODE,
  NODE_TYPE_SNODE,
  NODE_TYPE_MNODE,
  NODE_TYPE_CLIENT,
};

typedef struct SQWorkerCfg {
  uint32_t maxSchedulerNum;
  uint32_t maxTaskNum;
  uint32_t maxSchTaskNum;
} SQWorkerCfg;

typedef struct {
  uint64_t cacheDataSize;

  uint64_t queryProcessed;
  uint64_t cqueryProcessed;
  uint64_t fetchProcessed;
  uint64_t dropProcessed;
  uint64_t notifyProcessed;
  uint64_t hbProcessed;
  uint64_t deleteProcessed;

  uint64_t paraFirstOutputReady;
  uint64_t paraCqueryWakeups;
  uint64_t paraSinkBackpressure;

  uint64_t numOfQueryInQueue;
  uint64_t numOfFetchInQueue;
  uint64_t timeInQueryQueue;
  uint64_t timeInFetchQueue;

  uint64_t numOfErrors;
} SQWorkerStat;

typedef struct SQWMsgInfo {
  int8_t taskType;
  int8_t explain;
  int8_t needFetch;
  int8_t compressMsg;
  bool   paraOutputShardsCapable;
  bool   paraPreprocessEnabled;
  int32_t fetchWindow;  // in-flight fetch depth the client requested (0/1 = legacy)
} SQWMsgInfo;

typedef struct SQWMsg {
  void          *node;
  int32_t        code;
  int32_t        msgType;
  void          *msg;
  void          *req;
  int32_t        msgLen;
  int32_t        msgMask;
  ESubQueryType  subQType;
  // Borrowed from a stack-local decoded SSubQueryMsg and valid only during the
  // current message-processing call chain. Do not store these pointers or hand
  // them to another thread; long-lived users must copy the data.
  const SCorrelationExecution* pCorrelation;
  const SArray*                 pCorrelationParamDefs;
  const SArray*                 pCorrelationParamValues;
  const char*                   pCorrelationTemplates;
  uint32_t                      correlationTemplatesLen;
  const char*                   pCorrelationTimeInit;
  uint32_t                      correlationTimeInitLen;
  const SArray*                 pCorrelationNodeList;

  int64_t txnId;
  int8_t firstDayOfWeek;
  int8_t cqMode;
  int8_t cqVersion;
  int64_t cqStartupId;
  int32_t cqOriginalMsgType;
  SQWMsgInfo     msgInfo;
  SRpcHandleInfo connInfo;
  SArray       **subEndPoints;
  void          *pWorkerCb;
  int32_t        paraId;
  uint64_t       paraGeneration;
  uint64_t       paraSetVersion;
  SArray*        pNewInputShards;
  SArray*        pRetireParaIds;
  bool           hasSubEndpoints;
} SQWMsg;

int32_t qWorkerInit(int8_t nodeType, int32_t nodeId, void **qWorkerMgmt, const SMsgCb *pMsgCb);

int64_t qWorkerGetCqStartupId(void);
int64_t qWorkerGetCqStartupIdFor(void *qWorkerMgmt);

int32_t qWorkerGetCqCapability(void *qWorkerMgmt, int8_t nodeType, int32_t nodeId,
                               uint64_t requiredCapabilities, SCqWorkerCapabilityRsp *response);

int32_t qWorkerValidateCqQuery(void *qWorkerMgmt, const SSubQueryMsg *message);

int32_t qWorkerValidateCqFetch(void *qWorkerMgmt, const SResFetchReq *message);

int32_t qWorkerProcessCqCapabilityMsg(void *node, void *qWorkerMgmt, SRpcMsg *pMsg,
                                      int8_t nodeType, int32_t nodeId);

int32_t qWorkerAbortPreprocessQueryMsg(void *qWorkerMgmt, SRpcMsg *pMsg);

int32_t qWorkerPreprocessQueryMsg(void *qWorkerMgmt, SRpcMsg *pMsg, bool chkGrant, int32_t* qType);

int32_t qWorkerProcessQueryMsg(void *node, void *qWorkerMgmt, SRpcMsg *pMsg, int64_t ts);

int32_t qWorkerProcessCQueryMsg(void *node, void *qWorkerMgmt, SRpcMsg *pMsg, int64_t ts);

int32_t qWorkerProcessFetchMsg(void *node, void *qWorkerMgmt, SRpcMsg *pMsg, int64_t ts);

int32_t qWorkerProcessRspMsg(void *node, void *qWorkerMgmt, SRpcMsg *pMsg, SEpSet *pEpSet, int64_t ts);

int32_t qWorkerProcessCancelMsg(void *node, void *qWorkerMgmt, SRpcMsg *pMsg, int64_t ts);

int32_t qWorkerProcessDropMsg(void *node, void *qWorkerMgmt, SRpcMsg *pMsg, int64_t ts);

int32_t qWorkerProcessNotifyMsg(void *node, void *qWorkerMgmt, SRpcMsg *pMsg, int64_t ts);

int32_t qWorkerProcessHbMsg(void *node, void *qWorkerMgmt, SRpcMsg *pMsg, int64_t ts);

int32_t qWorkerProcessDeleteMsg(void *node, void *qWorkerMgmt, SRpcMsg *pMsg, SDeleteRes *pRes);

void qWorkerStopAllTasks(void *qWorkerMgmt);

void qWorkerDestroy(void **qWorkerMgmt);

int32_t qWorkerGetStat(SReadHandle *handle, void *qWorkerMgmt, SQWorkerStat *pStat);

int32_t qWorkerProcessLocalQuery(void *pMgmt, uint64_t sId, uint64_t qId, uint64_t cId, uint64_t tId, int64_t rId,
                                 int32_t eId, SQWMsg *qwMsg, SArray *explainRes);

int32_t qWorkerProcessLocalFetch(void *pMgmt, uint64_t sId, uint64_t qId, uint64_t cId, uint64_t tId, int64_t rId,
                                 int32_t eId, int32_t outputShardId, uint64_t outputShardVersion,
                                 uint64_t exchangeId, void **pRsp, SArray *explainRes);

/* In-process block handoff: delivers one transferred block through the callback, inline when the
 * producer's sink holds one and on the next put otherwise. */
int32_t qWorkerProcessLocalBlockFetch(void *pMgmt, uint64_t sId, uint64_t qId, uint64_t cId, uint64_t tId,
                                      int64_t rId, int32_t eId, int32_t outputShardId,
                                      uint64_t outputShardVersion, uint64_t exchangeId,
                                      struct SOperatorParam *pParam, localFetchDeliveryFp deliverFp,
                                      void *deliverParam, void (*freeParam)(void *));

int32_t qWorkerProcessLocalCqFetch(void *pMgmt, uint64_t sId, uint64_t qId, uint64_t cId, uint64_t tId,
                                   int64_t rId, int32_t eId, const SResFetchReq *cqReq, void **pRsp,
                                   SArray *explainRes);

int32_t qWorkerDbgEnableDebug(char *option);

void qWorkerRetireJob(uint64_t jobId, uint64_t clientId, int32_t errCode);

void qWorkerRetireJobs(int64_t retireSize, int32_t errCode);

#ifdef __cplusplus
}
#endif

#endif /*_TD_QWORKER_H_*/
