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

#include "clientTmq.h"
#include "clientTmqCursor.h"
#include "taos.h"
#include "tmsg.h"

// ============================================================
// commit done / count down
// ============================================================
int32_t tmqCommitDone(SMqCommitCbParamSet* pParamSet) {
  if (pParamSet == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  int64_t refId = pParamSet->refId;
  int32_t code = 0;
  tmq_t* tmq = taosAcquireRef(tmqMgmt.rsetId, refId);
  if (tmq == NULL) {
    code = TSDB_CODE_TMQ_CONSUMER_CLOSED;
  }

  // if no more waiting rsp
  if (pParamSet->callbackFn != NULL) {
    pParamSet->callbackFn(tmq, pParamSet->code, pParamSet->userParam);
  }

  taosMemoryFree(pParamSet);
  if (tmq != NULL) {
    code = taosReleaseRef(tmqMgmt.rsetId, refId);
  }

  return code;
}

int32_t commitRspCountDown(SMqCommitCbParamSet* pParamSet, int64_t consumerId, const char* pTopic, int32_t vgId) {
  if (pParamSet == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  int32_t waitingRspNum = atomic_sub_fetch_32(&pParamSet->waitingRspNum, 1);
  if (waitingRspNum == 0) {
    tqDebugC("consumer:0x%" PRIx64 " topic:%s vgId:%d all commit-rsp received, commit completed", consumerId, pTopic,
             vgId);
    return tmqCommitDone(pParamSet);
  } else {
    tqDebugC("consumer:0x%" PRIx64 " topic:%s vgId:%d commit-rsp received, remain:%d", consumerId, pTopic, vgId,
             waitingRspNum);
  }
  return 0;
}

// ============================================================
// commit callback
// ============================================================
static int32_t tmqCommitCb(void* param, SDataBuf* pBuf, int32_t code) {
  if (pBuf){
    taosMemoryFreeClear(pBuf->pData);
    taosMemoryFreeClear(pBuf->pEpSet);
  }
  if(param == NULL){
    return TSDB_CODE_INVALID_PARA;
  }
  SMqCommitCbParam*    pParam = (SMqCommitCbParam*)param;
  SMqCommitCbParamSet* pParamSet = (SMqCommitCbParamSet*)pParam->params;

  return commitRspCountDown(pParamSet, pParam->consumerId, pParam->topicName, pParam->vgId);
}

// ============================================================
// send commit msg
// ============================================================
int32_t doSendCommitMsg(tmq_t* tmq, int32_t vgId, SEpSet* epSet, STqOffsetVal* offset, const char* pTopicName,
                        SMqCommitCbParamSet* pParamSet) {
  if (tmq == NULL || epSet == NULL || offset == NULL || pTopicName == NULL || pParamSet == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  SMqVgOffset pOffset = {0};

  pOffset.consumerId = tmq->consumerId;
  pOffset.offset.val = *offset;
  (void)snprintf(pOffset.offset.subKey, TSDB_SUBSCRIBE_KEY_LEN, "%s%s%s", tmq->groupId, TMQ_SEPARATOR, pTopicName);
  int32_t len = 0;
  int32_t code = 0;
  tEncodeSize(tEncodeMqVgOffset, &pOffset, len, code);
  if (code < 0) {
    return TSDB_CODE_INVALID_PARA;
  }

  void* buf = taosMemoryCalloc(1, sizeof(SMsgHead) + len);
  if (buf == NULL) {
    return terrno;
  }

  ((SMsgHead*)buf)->vgId = htonl(vgId);

  void* abuf = POINTER_SHIFT(buf, sizeof(SMsgHead));

  SEncoder encoder = {0};
  tEncoderInit(&encoder, abuf, len);
  if (tEncodeMqVgOffset(&encoder, &pOffset) < 0) {
    tEncoderClear(&encoder);
    taosMemoryFree(buf);
    return TSDB_CODE_INVALID_PARA;
  }
  tEncoderClear(&encoder);

  // build param
  SMqCommitCbParam* pParam = taosMemoryCalloc(1, sizeof(SMqCommitCbParam));
  if (pParam == NULL) {
    taosMemoryFree(buf);
    return terrno;
  }

  pParam->params = pParamSet;
  pParam->vgId = vgId;
  pParam->consumerId = tmq->consumerId;

  tstrncpy(pParam->topicName, pTopicName, tListLen(pParam->topicName));

  // build send info
  SMsgSendInfo* pMsgSendInfo = taosMemoryCalloc(1, sizeof(SMsgSendInfo));
  if (pMsgSendInfo == NULL) {
    taosMemoryFree(buf);
    taosMemoryFree(pParam);
    return terrno;
  }

  pMsgSendInfo->msgInfo = (SDataBuf){.pData = buf, .len = sizeof(SMsgHead) + len, .handle = NULL};

  pMsgSendInfo->requestId = generateRequestId();
  pMsgSendInfo->requestObjRefId = 0;
  pMsgSendInfo->param = pParam;
  pMsgSendInfo->paramFreeFp = taosAutoMemoryFree;
  pMsgSendInfo->fp = tmqCommitCb;
  pMsgSendInfo->msgType = TDMT_VND_TMQ_COMMIT_OFFSET;

  // int64_t transporterId = 0;
  (void)atomic_add_fetch_32(&pParamSet->waitingRspNum, 1);
  code = asyncSendMsgToServer(tmq->pTscObj->pAppInfo->pTransporter, epSet, NULL, pMsgSendInfo);
  if (code != 0) {
    (void)atomic_sub_fetch_32(&pParamSet->waitingRspNum, 1);
  }
  return code;
}

// ============================================================
// prepare commit param set
// ============================================================
int32_t prepareCommitCbParamSet(tmq_t* tmq, tmq_commit_cb* pCommitFp, void* userParam, int32_t rspNum,
                                SMqCommitCbParamSet** ppParamSet) {
  if (tmq == NULL || ppParamSet == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  SMqCommitCbParamSet* pParamSet = taosMemoryCalloc(1, sizeof(SMqCommitCbParamSet));
  if (pParamSet == NULL) {
    return terrno;
  }

  pParamSet->refId = tmq->refId;
  pParamSet->epoch = atomic_load_32(&tmq->epoch);
  pParamSet->callbackFn = pCommitFp;
  pParamSet->userParam = userParam;
  pParamSet->waitingRspNum = rspNum;
  *ppParamSet = pParamSet;
  return 0;
}

// ============================================================
// wal marker
// ============================================================
static int32_t sendWalMarkMsgToMnodeCb(void* param, SDataBuf* pMsg, int32_t code) {
  if (pMsg) {
    taosMemoryFreeClear(pMsg->pEpSet);
    taosMemoryFreeClear(pMsg->pData);
  }
  tqDebugC("sendWalMarkMsgToMnodeCb code:%d", code);
  return 0;
}

void asyncSendWalMarkMsgToMnode(tmq_t* tmq, int32_t vgId, int64_t keepVersion) {
  if (tmq == NULL) return ;
  void*           buf = NULL;
  SMsgSendInfo*   sendInfo = NULL;
  SMndSetVgroupKeepVersionReq req = {0};

  tqDebugC("consumer:0x%" PRIx64 " send vgId:%d keepVersion:%"PRId64, tmq->consumerId, vgId, keepVersion);
  req.vgId = vgId;
  req.keepVersion = keepVersion;

  int32_t tlen = tSerializeSMndSetVgroupKeepVersionReq(NULL, 0, &req);
  buf = taosMemoryMalloc(tlen);
  if (buf == NULL) {
    return;
  }
  tlen = tSerializeSMndSetVgroupKeepVersionReq(buf, tlen, &req);

  sendInfo = taosMemoryCalloc(1, sizeof(SMsgSendInfo));
  if (sendInfo == NULL) {
    taosMemoryFree(buf);
    return;
  }

  sendInfo->msgInfo = (SDataBuf){.pData = buf, .len = tlen, .handle = NULL};
  sendInfo->requestId = generateRequestId();
  sendInfo->fp = sendWalMarkMsgToMnodeCb;
  sendInfo->msgType = TDMT_MND_SET_VGROUP_KEEP_VERSION;

  SEpSet epSet = getEpSet_s(&tmq->pTscObj->pAppInfo->mgmtEp);

  int32_t code = asyncSendMsgToServer(tmq->pTscObj->pAppInfo->pTransporter, &epSet, NULL, sendInfo);
  if (code != 0) {
    tqErrorC("consumer:0x%" PRIx64 " send wal mark msg to mnode failed, code:%s", tmq->consumerId,
             tstrerror(terrno));
  }
}

// ============================================================
// inner commit
// ============================================================
int32_t innerCommit(tmq_t* tmq, char* pTopicName, STqOffsetVal* offsetVal, SMqClientVg* pVg, SMqCommitCbParamSet* pParamSet){
  if (tmq == NULL || pTopicName == NULL || offsetVal == NULL || pVg == NULL || pParamSet == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  int32_t code = 0;
  if (offsetVal->type <= 0) {
    code = TSDB_CODE_TMQ_INVALID_MSG;
    return code;
  }
  if (tOffsetEqual(offsetVal, &pVg->offsetInfo.committedOffset)) {
    code = TSDB_CODE_TMQ_SAME_COMMITTED_VALUE;
    return code;
  }
  char offsetBuf[TSDB_OFFSET_LEN] = {0};
  tFormatOffset(offsetBuf, tListLen(offsetBuf), offsetVal);

  char commitBuf[TSDB_OFFSET_LEN] = {0};
  tFormatOffset(commitBuf, tListLen(commitBuf), &pVg->offsetInfo.committedOffset);

  code = doSendCommitMsg(tmq, pVg->vgId, &pVg->epSet, offsetVal, pTopicName, pParamSet);
  if (code != TSDB_CODE_SUCCESS) {
    tqErrorC("consumer:0x%" PRIx64 " topic:%s on vgId:%d end commit msg failed, send offset:%s committed:%s, code:%s",
             tmq->consumerId, pTopicName, pVg->vgId, offsetBuf, commitBuf, tstrerror(terrno));
    return code;
  }

  if (tmq->enableWalMarker && offsetVal->type == TMQ_OFFSET__LOG) {
    asyncSendWalMarkMsgToMnode(tmq, pVg->vgId, offsetVal->version);
  }
  tqDebugC("consumer:0x%" PRIx64 " topic:%s on vgId:%d send commit msg success, send offset:%s committed:%s",
           tmq->consumerId, pTopicName, pVg->vgId, offsetBuf, commitBuf);
  tOffsetCopy(&pVg->offsetInfo.committedOffset, offsetVal);
  return code;
}

// ============================================================
// async commit offset (single)
// ============================================================
int32_t asyncCommitOffset(tmq_t* tmq, char* pTopicName, int32_t vgId, STqOffsetVal* offsetVal,
                          tmq_commit_cb* pCommitFp, void* userParam) {
  if (tmq == NULL || pTopicName == NULL || offsetVal == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  tqDebugC("consumer:0x%" PRIx64 " do manual commit offset for %s, vgId:%d", tmq->consumerId, pTopicName, vgId);
  SMqCommitCbParamSet* pParamSet = NULL;
  int32_t code = prepareCommitCbParamSet(tmq, pCommitFp, userParam, 0, &pParamSet);
  if (code != 0){
    return code;
  }

  tmqRlock(tmq);
  SMqClientVg* pVg = NULL;
  code = getClientVg(tmq, pTopicName, vgId, &pVg);
  if (code == 0) {
    code = innerCommit(tmq, pTopicName, offsetVal, pVg, pParamSet);
  }
  tmqRUnlock(tmq);

  if (code != 0){
    taosMemoryFree(pParamSet);
  }
  return code;
}

// ============================================================
// async commit from result
// ============================================================
void asyncCommitFromResult(tmq_t* tmq, const TAOS_RES* pRes, tmq_commit_cb* pCommitFp, void* userParam) {
  char*        pTopicName = NULL;
  int32_t      vgId = 0;
  STqOffsetVal offsetVal = {0};
  int32_t      code = 0;

  if (pRes == NULL || tmq == NULL) {
    code = TSDB_CODE_INVALID_PARA;
    goto end;
  }
  if (TD_RES_CQ(pRes)) {
    tmqCqCommitResultAsync(tmq, pRes, pCommitFp, userParam);
    return;
  }

  if (TD_RES_TMQ(pRes) || TD_RES_TMQ_RAW(pRes) || TD_RES_TMQ_META(pRes) ||
      TD_RES_TMQ_METADATA(pRes) || TD_RES_TMQ_BATCH_META(pRes)) {
    SMqRspObj* pRspObj = (SMqRspObj*)pRes;
    pTopicName = pRspObj->topic;
    vgId = pRspObj->vgId;
    offsetVal = pRspObj->rspOffset;
  } else {
    code = TSDB_CODE_TMQ_INVALID_MSG;
    goto end;
  }

  code = asyncCommitOffset(tmq, pTopicName, vgId, &offsetVal, pCommitFp, userParam);

  end:
  if (code != TSDB_CODE_SUCCESS && pCommitFp != NULL) {
    if (code == TSDB_CODE_TMQ_SAME_COMMITTED_VALUE) code = TSDB_CODE_SUCCESS;
    pCommitFp(tmq, code, userParam);
  }
}

// ============================================================
// inner commit all
// ============================================================
static int32_t innerCommitAll(tmq_t* tmq, SMqCommitCbParamSet* pParamSet){
  if (tmq == NULL || pParamSet == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  int32_t code = 0;
  tmqRlock(tmq);
  int32_t numOfTopics = taosArrayGetSize(tmq->clientTopics);
  tqDebugC("consumer:0x%" PRIx64 " start to commit offset for %d topics", tmq->consumerId, numOfTopics);

  for (int32_t i = 0; i < numOfTopics; i++) {
    SMqClientTopic* pTopic = taosArrayGet(tmq->clientTopics, i);
    if (pTopic == NULL) {
      code = TSDB_CODE_TMQ_INVALID_TOPIC;
      goto END;
    }
    int32_t numOfVgroups = taosArrayGetSize(pTopic->vgs);
    tqDebugC("consumer:0x%" PRIx64 " commit offset for topics:%s, numOfVgs:%d", tmq->consumerId, pTopic->topicName, numOfVgroups);
    for (int32_t j = 0; j < numOfVgroups; j++) {
      SMqClientVg* pVg = taosArrayGet(pTopic->vgs, j);
      if (pVg == NULL) {
        code = terrno;
        goto END;
      }

      code = innerCommit(tmq, pTopic->topicName, &pVg->offsetInfo.endOffset, pVg, pParamSet);
      if (code != 0 && code != TSDB_CODE_TMQ_SAME_COMMITTED_VALUE){
        tqErrorC("consumer:0x%" PRIx64 " topic:%s vgId:%d, no commit, code:%s, current offset version:%" PRId64 ", ordinal:%d/%d",
                 tmq->consumerId, pTopic->topicName, pVg->vgId, tstrerror(code), pVg->offsetInfo.endOffset.version, j + 1, numOfVgroups);
      }
    }
  }
  tqDebugC("consumer:0x%" PRIx64 " total commit:%d for %d topics", tmq->consumerId, pParamSet->waitingRspNum - DEFAULT_COMMIT_CNT,
           numOfTopics);
  END:
  tmqRUnlock(tmq);
  return code;
}

// ============================================================
// async commit all offsets
// ============================================================
static void asyncCommitNormalAllOffsets(tmq_t* tmq, tmq_commit_cb* pCommitFp, void* userParam) {
  if (tmq == NULL) {
    return;
  }
  int32_t code = 0;
  SMqCommitCbParamSet* pParamSet = NULL;
  // init waitingRspNum as DEFAULT_COMMIT_CNT to prevent concurrency issue
  code = prepareCommitCbParamSet(tmq, pCommitFp, userParam, DEFAULT_COMMIT_CNT, &pParamSet);
  if (code != 0) {
    tqErrorC("consumer:0x%" PRIx64 " prepareCommitCbParamSet failed, code:%s", tmq->consumerId, tstrerror(code));
    if (pCommitFp != NULL) {
      pCommitFp(tmq, code, userParam);
    }
    return;
  }
  code = innerCommitAll(tmq, pParamSet);
  if (code != 0 && code != TSDB_CODE_TMQ_SAME_COMMITTED_VALUE){
    tqErrorC("consumer:0x%" PRIx64 " innerCommitAll failed, code:%s", tmq->consumerId, tstrerror(code));
  }

  code = commitRspCountDown(pParamSet, tmq->consumerId, "init", -1);
  if (code != 0) {
    tqErrorC("consumer:0x%" PRIx64 " commit rsp count down failed, code:%s", tmq->consumerId, tstrerror(code));
  }
  return;
}

typedef struct {
  tmq_t*         tmq;
  int64_t        refId;
  tmq_commit_cb* cb;
  void*          userParam;
  SArray*        cqRequests;
  int32_t        cqIndex;
  int32_t        refs;
  int32_t        code;
  bool           cqLockHeld;
} SCqMixedCommitCtx;

static void mixedCommitFinish(SCqMixedCommitCtx* context) {
  if (context == NULL || atomic_sub_fetch_32(&context->refs, 1) != 0) return;
  if (context->cb != NULL) {
    context->cb(context->tmq, atomic_load_32(&context->code), context->userParam);
  }
  if (context->refId > 0) {
    TAOS_UNUSED(taosReleaseRef(tmqMgmt.rsetId, context->refId));
  }
  taosArrayDestroy(context->cqRequests);
  taosMemoryFree(context);
}

static void mixedCommitCqNext(SCqMixedCommitCtx* context);

static void mixedCommitCqCb(tmq_t* tmq, int32_t code, void* param) {
  (void)tmq;
  SCqMixedCommitCtx* context = param;
  if (context == NULL) return;
  if (code != TSDB_CODE_SUCCESS) {
    (void)atomic_val_compare_exchange_32(&context->code, TSDB_CODE_SUCCESS, code);
  }
  ++context->cqIndex;
  mixedCommitCqNext(context);
}

static void mixedCommitCqNext(SCqMixedCommitCtx* context) {
  if (context == NULL) return;
  if (context->cqIndex >= taosArrayGetSize(context->cqRequests)) {
    mixedCommitFinish(context);
    return;
  }
  const SCqCommitReq* request = taosArrayGet(context->cqRequests, context->cqIndex);
  tmqCqCommitRequestAsyncLocked(context->tmq, request, mixedCommitCqCb, context,
                                 context->cqLockHeld);
}

static void mixedCommitNormalCb(tmq_t* tmq, int32_t code, void* param) {
  (void)tmq;
  SCqMixedCommitCtx* context = param;
  if (context == NULL) return;
  if (code != TSDB_CODE_SUCCESS) {
    (void)atomic_val_compare_exchange_32(&context->code, TSDB_CODE_SUCCESS, code);
  }
  mixedCommitFinish(context);
}

static void asyncCommitAllOffsetsImpl(tmq_t* tmq, tmq_commit_cb* pCommitFp, void* userParam,
                                      bool cqLockHeld) {
  if (tmq == NULL) return;

  SArray* cqRequests = NULL;
  int32_t code = tmqCqCollectCommitRequestsLocked(tmq, &cqRequests, cqLockHeld);
  if (code != TSDB_CODE_SUCCESS) {
    if (pCommitFp != NULL) pCommitFp(tmq, code, userParam);
    return;
  }
  if (taosArrayGetSize(cqRequests) == 0) {
    taosArrayDestroy(cqRequests);
    asyncCommitNormalAllOffsets(tmq, pCommitFp, userParam);
    return;
  }

  SCqMixedCommitCtx* context = taosMemoryCalloc(1, sizeof(*context));
  if (context == NULL) {
    taosArrayDestroy(cqRequests);
    if (pCommitFp != NULL) pCommitFp(tmq, terrno, userParam);
    return;
  }
  context->tmq = tmq;
  context->refId = tmq->refId;
  if (context->refId > 0) {
    context->tmq = taosAcquireRef(tmqMgmt.rsetId, context->refId);
    if (context->tmq == NULL) {
      taosArrayDestroy(cqRequests);
      taosMemoryFree(context);
      if (pCommitFp != NULL) pCommitFp(tmq, TSDB_CODE_TMQ_CONSUMER_CLOSED, userParam);
      return;
    }
  }
  context->cb = pCommitFp;
  context->userParam = userParam;
  context->cqRequests = cqRequests;
  context->refs = 2;
  context->code = TSDB_CODE_SUCCESS;
  context->cqLockHeld = cqLockHeld;

  mixedCommitCqNext(context);
  asyncCommitNormalAllOffsets(tmq, mixedCommitNormalCb, context);
}

void asyncCommitAllOffsets(tmq_t* tmq, tmq_commit_cb* pCommitFp, void* userParam) {
  asyncCommitAllOffsetsImpl(tmq, pCommitFp, userParam, false);
}

// ============================================================
// sync commit helpers
// ============================================================
void commitCallBackFn(tmq_t* tmq, int32_t code, void* param) {
  if (param == NULL) {
    tqErrorC("invalid param in commit cb");
    return;
  }
  SSyncCommitInfo* pInfo = (SSyncCommitInfo*)param;
  pInfo->code = code;
  if (tsem2_post(&pInfo->sem) != 0){
    tqErrorC("failed to post rsp sem in commit cb");
  }
}

// ============================================================
// public commit APIs
// ============================================================
void tmq_commit_async(tmq_t* tmq, const TAOS_RES* pRes, tmq_commit_cb* cb, void* param) {
  if (tmq == NULL) {
    tqErrorC("invalid tmq handle, null");
    if (cb != NULL) {
      cb(tmq, TSDB_CODE_INVALID_PARA, param);
    }
    return;
  }
  if (pRes == NULL) {  // here needs to commit all offsets.
    asyncCommitAllOffsets(tmq, cb, param);
  } else {  // only commit one offset
    asyncCommitFromResult(tmq, pRes, cb, param);
  }
}

static int32_t tmqCommitSyncImpl(tmq_t* tmq, const TAOS_RES* pRes, bool cqLockHeld) {
  if (tmq == NULL) {
    tqErrorC("invalid tmq handle, null");
    return TSDB_CODE_INVALID_PARA;
  }

  int32_t code = 0;

  SSyncCommitInfo* pInfo = taosMemoryMalloc(sizeof(SSyncCommitInfo));
  if (pInfo == NULL) {
    tqErrorC("failed to allocate memory for sync commit");
    return terrno;
  }

  code = tsem2_init(&pInfo->sem, 0, 0);
  if (code != 0) {
    tqErrorC("failed to init sem for sync commit");
    taosMemoryFree(pInfo);
    return code;
  }
  pInfo->code = 0;

  if (pRes == NULL) {
    asyncCommitAllOffsetsImpl(tmq, commitCallBackFn, pInfo, cqLockHeld);
  } else {
    asyncCommitFromResult(tmq, pRes, commitCallBackFn, pInfo);
  }

  if (tsem2_wait(&pInfo->sem) != 0){
    tqErrorC("failed to wait sem for sync commit");
  }
  code = pInfo->code;

  if(tsem2_destroy(&pInfo->sem) != 0) {
    tqErrorC("failed to destroy sem for sync commit");
  }
  taosMemoryFree(pInfo);

  tqDebugC("consumer:0x%" PRIx64 " sync res commit done, code:%s", tmq->consumerId, tstrerror(code));
  return code;
}

int32_t tmq_commit_sync(tmq_t* tmq, const TAOS_RES* pRes) {
  return tmqCommitSyncImpl(tmq, pRes, false);
}

int32_t tmqCommitAllSyncLocked(tmq_t* tmq) {
  return tmqCommitSyncImpl(tmq, NULL, true);
}

// wal range will be ok after calling tmq_get_topic_assignment or poll interface
int32_t checkWalRange(SVgOffsetInfo* offset, int64_t value) {
  if (offset == NULL) {
    tqErrorC("invalid offset, null");
    return TSDB_CODE_INVALID_PARA;
  }
  if (offset->walVerBegin == -1 || offset->walVerEnd == -1) {
    tqErrorC("Assignment or poll interface need to be called first");
    return TSDB_CODE_TMQ_NEED_INITIALIZED;
  }

  if (value != -1 && (value < offset->walVerBegin || value > offset->walVerEnd)) {
    tqErrorC("invalid seek params, offset:%" PRId64 ", valid range:[%" PRId64 ", %" PRId64 "]", value,
             offset->walVerBegin, offset->walVerEnd);
    return TSDB_CODE_TMQ_VERSION_OUT_OF_RANGE;
  }

  return 0;
}

bool isInSnapshotMode(int8_t type, bool useSnapshot) {
  if ((type < TMQ_OFFSET__LOG && useSnapshot) || type > TMQ_OFFSET__LOG) {
    return true;
  }
  return false;
}

int32_t tmq_commit_offset_sync(tmq_t* tmq, const char* pTopicName, int32_t vgId, int64_t offset) {
  if (tmq == NULL || pTopicName == NULL) {
    tqErrorC("invalid tmq handle, null");
    return TSDB_CODE_INVALID_PARA;
  }
  if (tmqCqIsTopic(tmq, pTopicName)) {
    return tmqCqCommitOffsetSync(tmq, pTopicName, vgId, offset);
  }

  char tname[TSDB_TOPIC_FNAME_LEN] = {0};
  buildTopicFullName(tmq, pTopicName, tname);

  tmqWlock(tmq);
  SMqClientVg* pVg = NULL;
  int32_t      code = getClientVg(tmq, tname, vgId, &pVg);
  if (code != 0) {
    tmqWUnlock(tmq);
    return code;
  }

  SVgOffsetInfo* pOffsetInfo = &pVg->offsetInfo;
  code = checkWalRange(pOffsetInfo, offset);
  if (code != 0) {
    tmqWUnlock(tmq);
    return code;
  }
  tmqWUnlock(tmq);

  STqOffsetVal offsetVal = {.type = TMQ_OFFSET__LOG, .version = offset};

  SSyncCommitInfo* pInfo = taosMemoryMalloc(sizeof(SSyncCommitInfo));
  if (pInfo == NULL) {
    tqErrorC("consumer:0x%" PRIx64 " failed to prepare seek operation", tmq->consumerId);
    return terrno;
  }

  code = tsem2_init(&pInfo->sem, 0, 0);
  if (code != 0) {
    taosMemoryFree(pInfo);
    return code;
  }
  pInfo->code = 0;

  code = asyncCommitOffset(tmq, tname, vgId, &offsetVal, commitCallBackFn, pInfo);
  if (code == 0) {
    if (tsem2_wait(&pInfo->sem) != 0){
      tqErrorC("failed to wait sem for sync commit offset");
    }
    code = pInfo->code;
  }

  if (code == TSDB_CODE_TMQ_SAME_COMMITTED_VALUE) code = TSDB_CODE_SUCCESS;
  if(tsem2_destroy(&pInfo->sem) != 0) {
    tqErrorC("failed to destroy sem for sync commit offset");
  }
  taosMemoryFree(pInfo);

  tqDebugC("consumer:0x%" PRIx64 " sync send commit to vgId:%d, offset:%" PRId64 " code:%s", tmq->consumerId, vgId,
          offset, tstrerror(code));

  return code;
}

void tmq_commit_offset_async(tmq_t* tmq, const char* pTopicName, int32_t vgId, int64_t offset, tmq_commit_cb* cb,
                             void* param) {
  int32_t code = 0;
  if (tmq == NULL || pTopicName == NULL) {
    tqErrorC("invalid tmq handle, null");
    code = TSDB_CODE_INVALID_PARA;
    goto end;
  }
  if (tmqCqIsTopic(tmq, pTopicName)) {
    tmqCqCommitOffsetAsync(tmq, pTopicName, vgId, offset, cb, param);
    return;
  }

  char tname[TSDB_TOPIC_FNAME_LEN] = {0};
  buildTopicFullName(tmq, pTopicName, tname);

  tmqWlock(tmq);
  SMqClientVg* pVg = NULL;
  code = getClientVg(tmq, tname, vgId, &pVg);
  if (code != 0) {
    tmqWUnlock(tmq);
    goto end;
  }

  SVgOffsetInfo* pOffsetInfo = &pVg->offsetInfo;
  code = checkWalRange(pOffsetInfo, offset);
  if (code != 0) {
    tmqWUnlock(tmq);
    goto end;
  }
  tmqWUnlock(tmq);

  STqOffsetVal offsetVal = {.type = TMQ_OFFSET__LOG, .version = offset};

  code = asyncCommitOffset(tmq, tname, vgId, &offsetVal, cb, param);

  tqDebugC("consumer:0x%" PRIx64 " async send commit to vgId:%d, offset:%" PRId64 " code:%s", tmq->consumerId, vgId,
          offset, tstrerror(code));

  end:
  if (code != 0 && cb != NULL) {
    if (code == TSDB_CODE_TMQ_SAME_COMMITTED_VALUE) code = TSDB_CODE_SUCCESS;
    cb(tmq, code, param);
  }
}

typedef struct SMqCommitBatch SMqCommitBatch;

typedef struct SMqCommitRequest {
  SMqCommitBatch* batch;
  SMqCommitCursor cursor;
  int32_t         code;
} SMqCommitRequest;

struct SMqCommitBatch {
  tmq_t*            tmq;
  SMqCommitRequest* items;
  int32_t           itemCount;
  int64_t           waiting;
  tmq_commit_cb*    callback;
  void*             userParam;
};

#ifdef BUILD_TEST_SEAM
static TmqCommitTestSendFn gTmqCommitTestSendFn = NULL;
#endif

static void tmqCommitBatchFree(SMqCommitBatch* batch) {
  for (int32_t i = 0; i < batch->itemCount; ++i) {
    tmqDestroyCommitCursor(&batch->items[i].cursor);
  }
  taosMemoryFree(batch->items);
  if (batch->tmq != NULL) {
    int64_t refId = batch->tmq->refId;
    int64_t consumerId = batch->tmq->consumerId;
    int32_t releaseCode = taosReleaseRef(tmqMgmt.rsetId, refId);
    if (releaseCode != TSDB_CODE_SUCCESS) {
      tqErrorC("consumer:0x%" PRIx64 " failed to release ref:%" PRId64 ", code:%s",
               consumerId, refId, tstrerror(releaseCode));
    }
  }
  taosMemoryFree(batch);
}

static int32_t tmqCommitBatchNew(int32_t count, tmq_commit_cb* cb, void* userParam,
                                 SMqCommitBatch** out) {
  if (count <= 0 || cb == NULL || out == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  SMqCommitBatch* batch = taosMemoryCalloc(1, sizeof(SMqCommitBatch));
  if (batch == NULL) {
    return terrno;
  }
  batch->items = taosMemoryCalloc(count, sizeof(SMqCommitRequest));
  if (batch->items == NULL) {
    int32_t code = terrno;
    tmqCommitBatchFree(batch);
    return code;
  }
  batch->itemCount = count;
  // Hold one slot until the submission loop finishes, even if responses arrive inline.
  batch->waiting = (int64_t)count + 1;
  batch->callback = cb;
  batch->userParam = userParam;
  *out = batch;
  return TSDB_CODE_SUCCESS;
}

static void tmqCommitBatchCountDown(SMqCommitBatch* batch) {
  if (atomic_sub_fetch_64(&batch->waiting, 1) != 0) {
    return;
  }
  int32_t code = TSDB_CODE_SUCCESS;
  for (int32_t i = 0; i < batch->itemCount; ++i) {
    int32_t itemCode = batch->items[i].code;
    if (itemCode != TSDB_CODE_SUCCESS &&
        itemCode != TSDB_CODE_TMQ_SAME_COMMITTED_VALUE) {
      code = itemCode;
      break;
    }
  }
  batch->callback(batch->tmq, code, batch->userParam);
  tmqCommitBatchFree(batch);
}

static void tmqCommitRequestDone(SMqCommitRequest* request, int32_t code) {
  if (request == NULL || request->batch == NULL) {
    return;
  }
  tmq_t* tmq = request->batch->tmq;
  tqDebugC("consumer:0x%" PRIx64 " commit cursor completed, topic:%s vgId:%d epoch:%d code:%s", tmq->consumerId,
           request->cursor.topic, request->cursor.vgId, request->cursor.epoch, tstrerror(code));
  request->code = code;
  tmqCommitBatchCountDown(request->batch);
}

static void tmqCursorCommitComplete(SMqCommitRequest* request, int32_t code) {
  tmq_t* tmq = request->batch->tmq;
  SMqCommitCursor* cursor = &request->cursor;
  if (code == TSDB_CODE_SUCCESS) {
    bool sendWalMark = false;
    int64_t walVersion = 0;
    tmqWlock(tmq);
    SMqClientVg* vg = NULL;
    int8_t status = atomic_load_8(&tmq->status);
    int32_t curEpoch = atomic_load_32(&tmq->epoch);
    if (status != TMQ_CONSUMER_STATUS__CLOSED && cursor->epoch == curEpoch) {
      getVgInfo(tmq, cursor->topic, cursor->vgId, &vg);
      if (vg != NULL) {
        // The batch owns the decoded offset until the response. Transfer it without allocating.
        tOffsetDestroy(&vg->offsetInfo.committedOffset);
        vg->offsetInfo.committedOffset = cursor->offset;
        sendWalMark = tmq->enableWalMarker && cursor->offset.type == TMQ_OFFSET__LOG;
        if (sendWalMark) {
          walVersion = cursor->offset.version;
        }
        memset(&cursor->offset, 0, sizeof(cursor->offset));
      } else {
        tqWarnC("consumer:0x%" PRIx64 " commit cursor confirmed but topic:%s vgId:%d is no longer assigned, "
                "local offset not updated",
                tmq->consumerId, cursor->topic, cursor->vgId);
      }
    } else {
      tqDebugC("consumer:0x%" PRIx64 " skip local offset update for late commit cursor response, topic:%s vgId:%d "
               "epoch:%d currentEpoch:%d status:%d",
               tmq->consumerId, cursor->topic, cursor->vgId, cursor->epoch, curEpoch, status);
    }
    tmqWUnlock(tmq);
    if (sendWalMark) {
      asyncSendWalMarkMsgToMnode(tmq, cursor->vgId, walVersion);
    }
  }
  tmqCommitRequestDone(request, code);
}

static int32_t tmqCursorCommitCb(void* param, SDataBuf* pBuf, int32_t code) {
  if (pBuf != NULL) {
    taosMemoryFreeClear(pBuf->pData);
    taosMemoryFreeClear(pBuf->pEpSet);
  }
  tmqCursorCommitComplete(param, code);
  return TSDB_CODE_SUCCESS;
}

static int32_t tmqCommitRequestSendCursor(tmq_t* tmq, SMqCommitRequest* request, SEpSet* epSet) {
  const SMqCommitCursor* cursor = &request->cursor;
  SMqCommitCursorReq req = {0};
  req.version = 1;
  req.consumerId = tmq->consumerId;
  req.vgId = cursor->vgId;
  req.epoch = cursor->epoch;
  tstrncpy(req.group, tmq->groupId, sizeof(req.group));
  tstrncpy(req.topic, cursor->topic, sizeof(req.topic));
  (void)snprintf(req.subKey, sizeof(req.subKey), "%s%s%s", tmq->groupId,
                 TMQ_SEPARATOR, cursor->topic);
  req.offset = cursor->offset;

  int32_t len = 0;
  int32_t code = 0;
  tEncodeSize(tEncodeSMqCommitCursorReq, &req, len, code);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }
  void* buf = taosMemoryCalloc(1, sizeof(SMsgHead) + len);
  if (buf == NULL) {
    return terrno;
  }
  ((SMsgHead*)buf)->vgId = htonl(cursor->vgId);
  SEncoder encoder = {0};
  tEncoderInit(&encoder, POINTER_SHIFT(buf, sizeof(SMsgHead)), len);
  code = tEncodeSMqCommitCursorReq(&encoder, &req);
  tEncoderClear(&encoder);
  if (code != TSDB_CODE_SUCCESS) {
    taosMemoryFree(buf);
    return code;
  }

  SMsgSendInfo* sendInfo = taosMemoryCalloc(1, sizeof(SMsgSendInfo));
  if (sendInfo == NULL) {
    taosMemoryFree(buf);
    return terrno;
  }
  sendInfo->msgInfo = (SDataBuf){.pData = buf, .len = sizeof(SMsgHead) + len};
  sendInfo->requestId = generateRequestId();
  sendInfo->param = request;
  sendInfo->fp = tmqCursorCommitCb;
  sendInfo->msgType = TDMT_VND_TMQ_COMMIT_CURSOR;
  return asyncSendMsgToServer(tmq->pTscObj->pAppInfo->pTransporter, epSet, NULL, sendInfo);
}

static int32_t tmqCursorSendDirect(SMqCommitRequest* request) {
  tmq_t* tmq = request->batch->tmq;
  SMqCommitCursor* cursor = &request->cursor;
  SEpSet epSet = {0};
  tmqRlock(tmq);
  int32_t code = TSDB_CODE_SUCCESS;
  if (atomic_load_8(&tmq->status) == TMQ_CONSUMER_STATUS__CLOSED) {
    code = TSDB_CODE_TMQ_CONSUMER_CLOSED;
  } else if (cursor->epoch != atomic_load_32(&tmq->epoch)) {
    code = TSDB_CODE_TMQ_COMMIT_CURSOR_STALE;
  } else {
    SMqClientVg* vg = NULL;
    code = getClientVg(tmq, cursor->topic, cursor->vgId, &vg);
    if (code == TSDB_CODE_SUCCESS) {
      epSet = vg->epSet;
    }
  }
  tmqRUnlock(tmq);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }

  tqDebugC("consumer:0x%" PRIx64 " send commit cursor, topic:%s vgId:%d epoch:%d",
           tmq->consumerId, cursor->topic, cursor->vgId, cursor->epoch);
#ifdef BUILD_TEST_SEAM
  if (gTmqCommitTestSendFn != NULL) {
    return gTmqCommitTestSendFn(tmq, request);
  }
#endif
  return tmqCommitRequestSendCursor(tmq, request, &epSet);
}

static int32_t tmqValidateCommitCursor(tmq_t* tmq, const void* cursor,
                                       int32_t cursorLen,
                                       SMqCommitCursor* parsed) {
  if (tmq == NULL || cursor == NULL || parsed == NULL ||
      cursorLen <= 0 || cursorLen > TMQ_COMMIT_CURSOR_MAX_LEN) {
    return TSDB_CODE_INVALID_PARA;
  }
  if (atomic_load_8(&tmq->status) == TMQ_CONSUMER_STATUS__CLOSED) {
    return TSDB_CODE_TMQ_CONSUMER_CLOSED;
  }

  int32_t code = tmqDecodeCommitCursor(cursor, cursorLen, parsed);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }
  if (parsed->consumerId != tmq->consumerId ||
      parsed->epoch != atomic_load_32(&tmq->epoch)) {
    return TSDB_CODE_TMQ_COMMIT_CURSOR_STALE;
  }
  if (strcmp(parsed->group, tmq->groupId) != 0 || parsed->vgId <= 0) {
    return TSDB_CODE_TMQ_COMMIT_CURSOR_MISMATCH;
  }

  tmqRlock(tmq);
  SMqClientVg* pVg = NULL;
  code = getClientVg(tmq, parsed->topic, parsed->vgId, &pVg);
  tmqRUnlock(tmq);
  return code;
}

int32_t tmq_commit_cursors_async(tmq_t* tmq, const void* const* cursors,
                                 const int32_t* cursorLens,
                                 int32_t cursorCount, tmq_commit_cb* cb,
                                 void* param) {
  if (tmq == NULL || cursors == NULL || cursorLens == NULL ||
      cursorCount <= 0 || cb == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }

  SMqCommitBatch* batch = NULL;
  int32_t code = tmqCommitBatchNew(cursorCount, cb, param, &batch);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }
  for (int32_t i = 0; i < cursorCount; ++i) {
    SMqCommitRequest* request = &batch->items[i];
    request->batch = batch;
    code = tmqValidateCommitCursor(tmq, cursors[i], cursorLens[i], &request->cursor);
    if (code != TSDB_CODE_SUCCESS) {
      if (code == TSDB_CODE_TMQ_COMMIT_CURSOR_STALE || code == TSDB_CODE_TMQ_COMMIT_CURSOR_MISMATCH) {
        tqWarnC("consumer:0x%" PRIx64 " validate commit cursor index:%d len:%d rejected, code:%s",
                tmq->consumerId, i, cursorLens[i], tstrerror(code));
      } else if (code == TSDB_CODE_TMQ_COMMIT_CURSOR_INVALID) {
        tqErrorC("consumer:0x%" PRIx64 " validate commit cursor index:%d len:%d malformed, code:%s",
                 tmq->consumerId, i, cursorLens[i], tstrerror(code));
      } else {
        tqDebugC("consumer:0x%" PRIx64 " validate commit cursor index:%d len:%d failed, code:%s",
                 tmq->consumerId, i, cursorLens[i], tstrerror(code));
      }
      tmqCommitBatchFree(batch);
      return code;
    }
  }
  batch->tmq = taosAcquireRef(tmqMgmt.rsetId, tmq->refId);
  if (batch->tmq == NULL) {
    tmqCommitBatchFree(batch);
    return TSDB_CODE_TMQ_CONSUMER_CLOSED;
  }

  for (int32_t i = 0; i < cursorCount; ++i) {
    SMqCommitRequest* request = &batch->items[i];
    code = tmqCursorSendDirect(request);
    if (code != TSDB_CODE_SUCCESS) {
      tmqCommitRequestDone(request, code);
    }
  }
  tmqCommitBatchCountDown(batch);
  return TSDB_CODE_SUCCESS;
}

int32_t tmq_commit_cursor_async(tmq_t* tmq, const void* cursor,
                                int32_t cursorLen, tmq_commit_cb* cb,
                                void* param) {
  return tmq_commit_cursors_async(tmq, &cursor, &cursorLen, 1, cb, param);
}

int32_t tmq_commit_cursors_sync(tmq_t* tmq, const void* const* cursors,
                                const int32_t* cursorLens,
                                int32_t cursorCount) {
  SSyncCommitInfo* info = taosMemoryCalloc(1, sizeof(SSyncCommitInfo));
  if (info == NULL) {
    return terrno;
  }
  int32_t code = tsem2_init(&info->sem, 0, 0);
  if (code != TSDB_CODE_SUCCESS) {
    taosMemoryFree(info);
    return code;
  }

  code = tmq_commit_cursors_async(tmq, cursors, cursorLens, cursorCount,
                                  commitCallBackFn, info);
  if (code == TSDB_CODE_SUCCESS) {
    if (tsem2_wait(&info->sem) != 0) {
      code = terrno;
    } else {
      code = info->code;
    }
  }

  if (code == TSDB_CODE_TMQ_SAME_COMMITTED_VALUE) {
    code = TSDB_CODE_SUCCESS;
  }
  if (tsem2_destroy(&info->sem) != 0) {
    tqErrorC("failed to destroy sem for sync commit cursor");
  }
  taosMemoryFree(info);
  return code;
}

int32_t tmq_commit_cursor_sync(tmq_t* tmq, const void* cursor,
                               int32_t cursorLen) {
  return tmq_commit_cursors_sync(tmq, &cursor, &cursorLen, 1);
}

#ifdef BUILD_TEST_SEAM
void tmqSetCommitTestSendFn(TmqCommitTestSendFn sendFp) {
  gTmqCommitTestSendFn = sendFp;
}

void tmqCommitTestComplete(SMqCommitRequest* request, int32_t code) {
  tmqCursorCommitComplete(request, code);
}
#endif
