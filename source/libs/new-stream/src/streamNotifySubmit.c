/*
 * Copyright (c) 2025 TAOS Data, Inc. <jhtao@taosdata.com>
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

/*
 * The fixed sink of a deployed task.
 *
 * A unit is written as one TDMT_VND_SUBMIT addressed to the vgroup that owns the notify child
 * table. The request always names the child table by uid and never asks the vnode to create it:
 * the identity was assigned by mnode when the stream was created and must be reused verbatim, so a
 * same-named replacement table can never receive rows of an older stream.
 *
 * The sealed row owns its final message id, which makes a resend carry the same composite primary
 * key (ts, message_id) as the attempt it repeats. Resending the same bytes is therefore a duplicate
 * write of one row, not a second notification.
 */

#include "streamNotifySubmit.h"

#include "os.h"
#include "streamInt.h"
#include "taoserror.h"
#include "tdataformat.h"
#include "tmsg.h"
#include "ttime.h"
#include "trpc.h"

#define NOTIFY_SUBMIT_RPC_TIMEOUT_MS 10000

typedef struct SStreamNotifySubmitCtx {
  SStreamNotifyTarget target;
  STSchema*           pTSchema;   // owned, built from the sink column schema
  SEpSet              epSet;      // endpoint of target.vgId, valid once resolved
  bool                epSetValid;  // guards both epSet and dbPrecision
  bool                databaseInvalid;
  int8_t              dbPrecision;
  TdThreadMutex       lock;       // one submit in flight per task, serializing the endpoint refresh
} SStreamNotifySubmitCtx;

typedef struct SStreamNotifyWaiter {
  tsem_t      sem;
  TdThreadMutex mutex;
  int32_t     code;
  bool        gotRsp;
  SUseDbRsp   rsp;  // only filled by the db-info response
  int32_t     refCount;  // atomic: one ref held by the caller, one by the RPC request
} SStreamNotifyWaiter;

// The waiter outlives the submit call: on the timeout path the response can arrive after the
// caller has returned, so the waiter must be heap-allocated and released by whichever of the two
// owners (caller or RPC request) drops its reference last. paramFreeFp makes the RPC layer's
// destroySendMsgInfo drop that reference exactly once on every path.
static void notifySubmitWaiterFree(SStreamNotifyWaiter* pWaiter) {
  if (pWaiter == NULL) {
    return;
  }
  TAOS_UNUSED(tsem_destroy(&pWaiter->sem));
  TAOS_UNUSED(taosThreadMutexDestroy(&pWaiter->mutex));
  tFreeSUsedbRsp(&pWaiter->rsp);
  taosMemoryFree(pWaiter);
}

static void notifySubmitWaiterRelease(SStreamNotifyWaiter* pWaiter) {
  if (pWaiter == NULL) {
    return;
  }
  if (atomic_sub_fetch_32(&pWaiter->refCount, 1) == 0) {
    notifySubmitWaiterFree(pWaiter);
  }
}

static void notifySubmitWaiterParamFree(void* param) { notifySubmitWaiterRelease((SStreamNotifyWaiter*)param); }

static SStreamNotifyWaiter* notifySubmitWaiterNew(void) {
  SStreamNotifyWaiter* pWaiter = taosMemoryCalloc(1, sizeof(*pWaiter));
  if (pWaiter == NULL) {
    return NULL;
  }
  if (tsem_init(&pWaiter->sem, 0, 0) != TSDB_CODE_SUCCESS) {
    taosMemoryFree(pWaiter);
    return NULL;
  }
  if (taosThreadMutexInit(&pWaiter->mutex, NULL) != TSDB_CODE_SUCCESS) {
    TAOS_UNUSED(tsem_destroy(&pWaiter->sem));
    taosMemoryFree(pWaiter);
    return NULL;
  }
  pWaiter->refCount = 1;
  return pWaiter;
}

static int32_t notifySubmitBuildSTSchema(const SSchemaWrapper* pCols, int32_t version, STSchema** ppSchema) {
  if (pCols == NULL || pCols->pSchema == NULL || pCols->nCols <= 0) {
    return TSDB_CODE_INVALID_PARA;
  }

  STSchema* pTSchema = tBuildTSchema(pCols->pSchema, pCols->nCols, version);
  if (pTSchema == NULL) {
    return terrno == TSDB_CODE_SUCCESS ? TSDB_CODE_INVALID_PARA : terrno;
  }

  *ppSchema = pTSchema;
  return TSDB_CODE_SUCCESS;
}

// One row of the sink schema: the timestamp, the final message id carried by the sealed row, and
// the sealed JSON as the message body.
static int32_t notifySubmitBuildRow(const STSchema* pTSchema, int8_t dbPrecision, const SStreamNotifyRow* pRow,
                                    SRow** ppRow) {
  SArray* aColVal = taosArrayInit(3, sizeof(SColVal));
  if (aColVal == NULL) {
    return terrno;
  }

  const int64_t timestamp = convertTimePrecision(pRow->ts, TSDB_TIME_PRECISION_MICRO, dbPrecision);
  SColVal colVal = COL_VAL_VALUE(PRIMARYKEY_TIMESTAMP_COL_ID,
                                 ((SValue){.type = TSDB_DATA_TYPE_TIMESTAMP, .val = timestamp}));
  if (taosArrayPush(aColVal, &colVal) == NULL) {
    taosArrayDestroy(aColVal);
    return terrno;
  }

  colVal = COL_VAL_VALUE(2, ((SValue){.type = TSDB_DATA_TYPE_VARCHAR,
                                      .pData = (uint8_t*)pRow->messageId,
                                      .nData = STREAM_NOTIFY_MESSAGE_ID_LEN}));
  if (taosArrayPush(aColVal, &colVal) == NULL) {
    taosArrayDestroy(aColVal);
    return terrno;
  }

  colVal = COL_VAL_VALUE(3, ((SValue){.type = TSDB_DATA_TYPE_BINARY,
                                      .pData = (uint8_t*)pRow->data,
                                      .nData = (uint32_t)pRow->len}));
  if (taosArrayPush(aColVal, &colVal) == NULL) {
    taosArrayDestroy(aColVal);
    return terrno;
  }

  SRowBuildScanInfo scanInfo = {0};
  int32_t           code = tRowBuild(aColVal, pTSchema, ppRow, &scanInfo);
  taosArrayDestroy(aColVal);
  return code;
}

static void notifySubmitFreeReq(SSubmitReq2* pReq) {
  if (pReq->aSubmitTbData != NULL) {
    for (int32_t i = 0; i < (int32_t)taosArrayGetSize(pReq->aSubmitTbData); ++i) {
      SSubmitTbData* pTb = (SSubmitTbData*)taosArrayGet(pReq->aSubmitTbData, i);
      if (pTb->aRowP != NULL) {
        for (int32_t j = 0; j < (int32_t)taosArrayGetSize(pTb->aRowP); ++j) {
          taosMemoryFree(taosArrayGetP(pTb->aRowP, j));
        }
        taosArrayDestroy(pTb->aRowP);
        pTb->aRowP = NULL;
      }
    }
    taosArrayDestroy(pReq->aSubmitTbData);
    pReq->aSubmitTbData = NULL;
  }
}

static int32_t notifySubmitEncodeReq(const SStreamNotifyTarget* pTarget, const STSchema* pTSchema,
                                     int8_t dbPrecision, const SStreamNotifyUnit* pUnit, void** ppBuf,
                                     int32_t* pLen) {
  int32_t       code = TSDB_CODE_SUCCESS;
  int32_t       lino = 0;
  SSubmitReq2   req = {0};
  SSubmitTbData tbData = {0};
  void*         pBuf = NULL;
  int32_t       len = 0;

  req.aSubmitTbData = taosArrayInit(1, sizeof(SSubmitTbData));
  TSDB_CHECK_NULL(req.aSubmitTbData, code, lino, _exit, terrno);

  tbData.aRowP = taosArrayInit(pUnit->numOfRows, POINTER_BYTES);
  TSDB_CHECK_NULL(tbData.aRowP, code, lino, _exit, terrno);

  for (int32_t i = 0; i < pUnit->numOfRows; ++i) {
    SRow* pRow = NULL;
    code = notifySubmitBuildRow(pTSchema, dbPrecision, &pUnit->pRows[i], &pRow);
    TSDB_CHECK_CODE(code, lino, _exit);
    if (taosArrayPush(tbData.aRowP, &pRow) == NULL) {
      taosMemoryFree(pRow);
      code = terrno;
      TSDB_CHECK_CODE(code, lino, _exit);
    }
  }

  // Distinct microsecond timestamps can share a millisecond and change the composite key order.
  if (dbPrecision == TSDB_TIME_PRECISION_MILLI && pUnit->numOfRows > 1) {
    code = tRowSort(tbData.aRowP);
    TSDB_CHECK_CODE(code, lino, _exit);
    stTrace("sorted %d notification rows by millisecond composite key, vgId:%d", pUnit->numOfRows, pTarget->vgId);
  }

  // A fixed target: the child table exists, so the request must never carry an auto-create frame.
  tbData.suid = pTarget->stbUid;
  tbData.uid = pTarget->ctbUid;
  tbData.sver = pTarget->schemaVer;
  tbData.flags = SUBMIT_REQ_STREAM_NOTIFY;
  tbData.pCreateTbReq = NULL;
  if (taosArrayPush(req.aSubmitTbData, &tbData) == NULL) {
    code = terrno;
    TSDB_CHECK_CODE(code, lino, _exit);
  }
  tbData.aRowP = NULL;  // owned by the request now

  tEncodeSize(tEncodeSubmitReq, &req, len, code);
  TSDB_CHECK_CODE(code, lino, _exit);

  len += sizeof(SSubmitReq2Msg);
  if (len > STREAM_NOTIFY_UNIT_MAX_BYTES) {
    stError("notify submit unit exceeds byte limit, bytes:%d", len);
    code = TSDB_CODE_STREAM_INVALID_NOTIFY;
    goto _exit;
  }
  pBuf = taosMemoryMalloc(len);
  TSDB_CHECK_NULL(pBuf, code, lino, _exit, terrno);

  ((SSubmitReq2Msg*)pBuf)->header.vgId = htonl(pTarget->vgId);
  ((SSubmitReq2Msg*)pBuf)->header.contLen = htonl(len);
  ((SSubmitReq2Msg*)pBuf)->version = htobe64(1);

  SEncoder encoder = {0};
  tEncoderInit(&encoder, POINTER_SHIFT(pBuf, sizeof(SSubmitReq2Msg)), len - sizeof(SSubmitReq2Msg));
  code = tEncodeSubmitReq(&encoder, &req);
  tEncoderClear(&encoder);
  TSDB_CHECK_CODE(code, lino, _exit);

  *ppBuf = pBuf;
  *pLen = len;
  pBuf = NULL;

_exit:
  if (code != TSDB_CODE_SUCCESS) {
    stError("%s failed at line %d, error:%s", __func__, lino, tstrerror(code));
    taosMemoryFreeClear(pBuf);
  }
  if (tbData.aRowP != NULL) {
    for (int32_t i = 0; i < (int32_t)taosArrayGetSize(tbData.aRowP); ++i) {
      taosMemoryFree(taosArrayGetP(tbData.aRowP, i));
    }
    taosArrayDestroy(tbData.aRowP);
    tbData.aRowP = NULL;
  }
  notifySubmitFreeReq(&req);
  return code;
}

int32_t streamNotifySubmitBuildReq(const SStreamNotifyTarget* pTarget, const SSchemaWrapper* pCols,
                                   const SStreamNotifyUnit* pUnit, void** ppBuf, int32_t* pLen) {
  if (pTarget == NULL || pCols == NULL || pUnit == NULL || ppBuf == NULL || pLen == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  if (pTarget->vgId <= 0 || pTarget->stbUid == 0 || pTarget->ctbUid == 0) {
    return TSDB_CODE_INVALID_PARA;
  }
  if (pUnit->numOfRows <= 0 || pUnit->pRows == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }

  STSchema* pTSchema = NULL;
  int32_t   code = notifySubmitBuildSTSchema(pCols, pTarget->schemaVer, &pTSchema);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }

  code = notifySubmitEncodeReq(pTarget, pTSchema, TSDB_TIME_PRECISION_MICRO, pUnit, ppBuf, pLen);
  tDestroyTSchema(pTSchema);
  return code;
}

static void notifyWaiterFreeRsp(SDataBuf* pMsg) {
  if (pMsg != NULL && pMsg->pData != NULL) {
    taosMemoryFreeClear(pMsg->pData);
  }
  if (pMsg != NULL && pMsg->pEpSet != NULL) {
    taosMemoryFreeClear(pMsg->pEpSet);
  }
}

static int32_t notifySubmitRspCb(void* param, SDataBuf* pMsg, int32_t code) {
  SStreamNotifyWaiter* pWaiter = (SStreamNotifyWaiter*)param;
  (void)taosThreadMutexLock(&pWaiter->mutex);
  pWaiter->code = code;
  pWaiter->gotRsp = true;
  (void)taosThreadMutexUnlock(&pWaiter->mutex);
  notifyWaiterFreeRsp(pMsg);
  TAOS_UNUSED(tsem_post(&pWaiter->sem));
  return TSDB_CODE_SUCCESS;
}

static int32_t notifyDbInfoRspCb(void* param, SDataBuf* pMsg, int32_t code) {
  SStreamNotifyWaiter* pWaiter = (SStreamNotifyWaiter*)param;
  (void)taosThreadMutexLock(&pWaiter->mutex);
  pWaiter->code = code;
  if (code == TSDB_CODE_SUCCESS && pMsg != NULL && pMsg->pData != NULL) {
    if (tDeserializeSUseDbRsp(pMsg->pData, (int32_t)pMsg->len, &pWaiter->rsp) != TSDB_CODE_SUCCESS) {
      pWaiter->code = TSDB_CODE_INVALID_MSG;
    }
  }
  pWaiter->gotRsp = true;
  (void)taosThreadMutexUnlock(&pWaiter->mutex);
  notifyWaiterFreeRsp(pMsg);
  TAOS_UNUSED(tsem_post(&pWaiter->sem));
  return TSDB_CODE_SUCCESS;
}

// The vgroup that owns the child table is known by id, so the endpoint is resolved through the db
// info of the notify database rather than by hashing a name: a moved or dropped vgroup surfaces as
// an error instead of silently writing somewhere else.
static int32_t notifySubmitResolveVgEpSet(SStreamNotifySubmitCtx* pCtx) {
  int32_t       code = TSDB_CODE_SUCCESS;
  int32_t       lino = 0;
  SUseDbReq     req = {0};
  void*         pBuf = NULL;
  SMsgSendInfo* pSendInfo = NULL;
  SEpSet        mnodeEpSet = {0};
  SStreamNotifyWaiter* pWaiter = NULL;

  if (gStreamMgmt.getMnode == NULL || gStreamMgmt.msgCb.clientRpc == NULL) {
    stError("%s has no mnode callback, cannot resolve notify vgroup %d", __func__, pCtx->target.vgId);
    return TSDB_CODE_INTERNAL_ERROR;
  }

  tstrncpy(req.db, pCtx->target.notifyDbFName, TSDB_DB_FNAME_LEN);
  int32_t contLen = tSerializeSUseDbReq(NULL, 0, &req);
  if (contLen <= 0) {
    return contLen < 0 ? contLen : TSDB_CODE_INVALID_PARA;
  }

  pBuf = taosMemoryCalloc(1, contLen);
  TSDB_CHECK_NULL(pBuf, code, lino, _exit, terrno);
  if (tSerializeSUseDbReq(pBuf, contLen, &req) != contLen) {
    code = TSDB_CODE_INVALID_PARA;
    TSDB_CHECK_CODE(code, lino, _exit);
  }

  pWaiter = notifySubmitWaiterNew();
  TSDB_CHECK_NULL(pWaiter, code, lino, _exit, terrno);

  pSendInfo = taosMemoryCalloc(1, sizeof(SMsgSendInfo));
  if (pSendInfo == NULL) {
    code = terrno;
    TSDB_CHECK_CODE(code, lino, _exit);
  }
  pSendInfo->param = pWaiter;
  pSendInfo->paramFreeFp = notifySubmitWaiterParamFree;
  pSendInfo->msgInfo.pData = pBuf;
  pSendInfo->msgInfo.len = contLen;
  pSendInfo->msgType = TDMT_MND_GET_DB_INFO;
  pSendInfo->fp = notifyDbInfoRspCb;
  pBuf = NULL;  // owned by the send info from here on
  (void)atomic_add_fetch_32(&pWaiter->refCount, 1);

  (*gStreamMgmt.getMnode)(gStreamMgmt.dnode, &mnodeEpSet);
  code = asyncSendMsgToServer(gStreamMgmt.msgCb.clientRpc, &mnodeEpSet, NULL, pSendInfo);
  pSendInfo = NULL;  // ownership transferred: asyncSendMsgToServer frees it on every path
  if (code == TSDB_CODE_SUCCESS) {
    if (tsem_timewait(&pWaiter->sem, NOTIFY_SUBMIT_RPC_TIMEOUT_MS) != 0) {
      code = TSDB_CODE_TIMEOUT_ERROR;
    } else {
      (void)taosThreadMutexLock(&pWaiter->mutex);
      code = pWaiter->code;
      bool gotRsp = pWaiter->gotRsp;
      (void)taosThreadMutexUnlock(&pWaiter->mutex);
      if (!gotRsp && code == TSDB_CODE_SUCCESS) {
        code = TSDB_CODE_INTERNAL_ERROR;
      }
      if (gotRsp && code == TSDB_CODE_MND_DB_NOT_EXIST) {
        pCtx->databaseInvalid = true;
        code = TSDB_CODE_STREAM_NOTIFY_DB_INVALID;
        stError("notify persist target invalid: database %s no longer exists, expected uid:%" PRId64,
                pCtx->target.notifyDbFName, pCtx->target.notifyDbUid);
      }
    }
    TSDB_CHECK_CODE(code, lino, _exit);
  }
  TSDB_CHECK_CODE(code, lino, _exit);

  (void)taosThreadMutexLock(&pWaiter->mutex);
  if (pCtx->target.notifyDbUid != 0 && pWaiter->rsp.uid != pCtx->target.notifyDbUid) {
    pCtx->databaseInvalid = true;
    code = TSDB_CODE_STREAM_NOTIFY_DB_INVALID;
    (void)taosThreadMutexUnlock(&pWaiter->mutex);
    stError("notify persist target invalid: database %s, expected uid:%" PRId64 ", actual uid:%" PRId64,
           pCtx->target.notifyDbFName, pCtx->target.notifyDbUid, pWaiter->rsp.uid);
    goto _exit;
  }
  int32_t numOfVgroups = pWaiter->rsp.pVgroupInfos == NULL ? 0 : (int32_t)taosArrayGetSize(pWaiter->rsp.pVgroupInfos);
  char fullName[TSDB_TABLE_FNAME_LEN] = {0};
  int32_t fullNameLen = snprintf(fullName, sizeof(fullName), "%s.%s", pCtx->target.notifyDbFName, pCtx->target.ctbName);
  if (fullNameLen < 0 || fullNameLen >= (int32_t)sizeof(fullName)) {
    code = TSDB_CODE_INVALID_PARA;
    (void)taosThreadMutexUnlock(&pWaiter->mutex);
    goto _exit;
  }
  uint32_t hash = taosGetTbHashVal(fullName, (uint32_t)fullNameLen, pWaiter->rsp.hashMethod,
                                 pWaiter->rsp.hashPrefix, pWaiter->rsp.hashSuffix);
  code = TSDB_CODE_NOT_FOUND;
  for (int32_t i = 0; i < numOfVgroups; ++i) {
    SVgroupInfo* pVg = (SVgroupInfo*)taosArrayGet(pWaiter->rsp.pVgroupInfos, i);
    if (hash < pVg->hashBegin || hash > pVg->hashEnd) {
      continue;
    }
    if (pCtx->target.vgId != pVg->vgId) {
      stDebug("notify child table %s moved from vgId:%d to vgId:%d", fullName, pCtx->target.vgId, pVg->vgId);
      pCtx->target.vgId = pVg->vgId;
    }
    pCtx->epSet = pVg->epSet;
    pCtx->dbPrecision = pWaiter->rsp.precision;
    pCtx->epSetValid = true;
    stDebug("resolved notification route for db:%s, vgId:%d, precision:%d", pCtx->target.notifyDbFName,
            pVg->vgId, pCtx->dbPrecision);
    code = TSDB_CODE_SUCCESS;
    break;
  }
  (void)taosThreadMutexUnlock(&pWaiter->mutex);

  if (code != TSDB_CODE_SUCCESS) {
    stWarn("%s: notify vgroup %d is not in db %s any more, error:%s", __func__, pCtx->target.vgId,
            pCtx->target.notifyDbFName, tstrerror(code));
  }

_exit:
  taosMemoryFreeClear(pSendInfo);
  taosMemoryFreeClear(pBuf);
  notifySubmitWaiterRelease(pWaiter);
  if (code != TSDB_CODE_SUCCESS && lino != 0) {
    stError("%s failed at line %d for db:%s, error:%s", __func__, lino, pCtx->target.notifyDbFName, tstrerror(code));
  }
  return code;
}

int32_t streamNotifySubmitOpen(const SStreamNotifyTarget* pTarget, const SSchemaWrapper* pCols, void** ppContext) {
  if (pTarget == NULL || ppContext == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  if (pTarget->vgId <= 0 || pTarget->ctbUid == 0 || pTarget->stbUid == 0 || pTarget->notifyDbFName[0] == '\0') {
    return TSDB_CODE_INVALID_PARA;
  }

  SStreamNotifySubmitCtx* pCtx = taosMemoryCalloc(1, sizeof(SStreamNotifySubmitCtx));
  if (pCtx == NULL) {
    return terrno;
  }

  pCtx->target = *pTarget;
  int32_t code = notifySubmitBuildSTSchema(pCols, pTarget->schemaVer, &pCtx->pTSchema);
  if (code != TSDB_CODE_SUCCESS) {
    taosMemoryFree(pCtx);
    return code;
  }

  code = taosThreadMutexInit(&pCtx->lock, NULL);
  if (code != TSDB_CODE_SUCCESS) {
    tDestroyTSchema(pCtx->pTSchema);
    taosMemoryFree(pCtx);
    return code;
  }

  *ppContext = pCtx;
  return TSDB_CODE_SUCCESS;
}

void streamNotifySubmitClose(void** ppContext) {
  if (ppContext == NULL || *ppContext == NULL) {
    return;
  }

  SStreamNotifySubmitCtx* pCtx = (SStreamNotifySubmitCtx*)*ppContext;
  (void)taosThreadMutexLock(&pCtx->lock);
  tDestroyTSchema(pCtx->pTSchema);
  pCtx->pTSchema = NULL;
  (void)taosThreadMutexUnlock(&pCtx->lock);
  (void)taosThreadMutexDestroy(&pCtx->lock);
  taosMemoryFree(pCtx);
  *ppContext = NULL;
}

// Only a lost response is retryable: the request may or may not have been applied, and the caller
// resends the same bytes. Anything else the vnode answered is final for this unit.
static void notifySubmitClassifyRsp(int32_t code, int8_t* pResult) {
  switch (code) {
    case TSDB_CODE_SUCCESS:
      *pResult = STREAM_NOTIFY_SUBMIT_OK;
      break;
    case TSDB_CODE_RPC_TIMEOUT:
    case TSDB_CODE_RPC_NETWORK_UNAVAIL:
    case TSDB_CODE_RPC_BROKEN_LINK:
    case TSDB_CODE_RPC_SOMENODE_NOT_CONNECTED:
    case TSDB_CODE_TIMEOUT_ERROR:
      *pResult = STREAM_NOTIFY_SUBMIT_UNACKED;
      break;
    default:
      *pResult = STREAM_NOTIFY_SUBMIT_OK;
      break;
  }
}

int32_t streamNotifySubmitUnit(void* pParam, const SStreamNotifyUnit* pUnit, int8_t* pResult) {
  if (pParam == NULL || pUnit == NULL || pResult == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }

  SStreamNotifySubmitCtx* pCtx = (SStreamNotifySubmitCtx*)pParam;
  *pResult = STREAM_NOTIFY_SUBMIT_OK;

  int32_t code = taosThreadMutexLock(&pCtx->lock);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }

  if (pCtx->databaseInvalid) {
    (void)taosThreadMutexUnlock(&pCtx->lock);
    return TSDB_CODE_STREAM_NOTIFY_DB_INVALID;
  }
  if (!pCtx->epSetValid) {
    code = notifySubmitResolveVgEpSet(pCtx);
    if (code != TSDB_CODE_SUCCESS) {
      (void)taosThreadMutexUnlock(&pCtx->lock);
      return code;
    }
  }

  void*   pBuf = NULL;
  int32_t len = 0;
  code = notifySubmitEncodeReq(&pCtx->target, pCtx->pTSchema, pCtx->dbPrecision, pUnit, &pBuf, &len);
  if (code != TSDB_CODE_SUCCESS) {
    (void)taosThreadMutexUnlock(&pCtx->lock);
    return code;
  }

  SStreamNotifyWaiter* pWaiter = notifySubmitWaiterNew();
  if (pWaiter == NULL) {
    taosMemoryFreeClear(pBuf);
    (void)taosThreadMutexUnlock(&pCtx->lock);
    return terrno;
  }

  SMsgSendInfo* pSendInfo = taosMemoryCalloc(1, sizeof(SMsgSendInfo));
  if (pSendInfo == NULL) {
    notifySubmitWaiterRelease(pWaiter);
    taosMemoryFreeClear(pBuf);
    (void)taosThreadMutexUnlock(&pCtx->lock);
    return terrno;
  }

  pSendInfo->param = pWaiter;
  pSendInfo->paramFreeFp = notifySubmitWaiterParamFree;
  pSendInfo->msgInfo.pData = pBuf;
  pSendInfo->msgInfo.len = len;
  pSendInfo->msgType = TDMT_VND_SUBMIT;
  pSendInfo->fp = notifySubmitRspCb;
  (void)atomic_add_fetch_32(&pWaiter->refCount, 1);

  code = asyncSendMsgToServer(gStreamMgmt.msgCb.clientRpc, &pCtx->epSet, NULL, pSendInfo);
  pSendInfo = NULL;  // ownership transferred: asyncSendMsgToServer frees it on every path
  if (code == TSDB_CODE_SUCCESS) {
    if (tsem_timewait(&pWaiter->sem, NOTIFY_SUBMIT_RPC_TIMEOUT_MS) != 0) {
      code = TSDB_CODE_TIMEOUT_ERROR;
    } else {
      (void)taosThreadMutexLock(&pWaiter->mutex);
      code = pWaiter->code;
      (void)taosThreadMutexUnlock(&pWaiter->mutex);
    }
  }
  notifySubmitWaiterRelease(pWaiter);

  if (code != TSDB_CODE_SUCCESS) {
    // The endpoint may be stale after a network error: resolve it again on the next attempt.
    if (code != TSDB_CODE_STREAM_INSERT_SCHEMA_NOT_MATCH && code != TSDB_CODE_TDB_INVALID_TABLE_SCHEMA_VER) {
      pCtx->epSetValid = false;
    }
    notifySubmitClassifyRsp(code, pResult);
    if (*pResult == STREAM_NOTIFY_SUBMIT_UNACKED) {
      // A lost response is not a verdict: report it as unacked so the caller resends the same
      // bytes and, if the last attempt is still unacked, says the rows may or may not be stored.
      code = TSDB_CODE_SUCCESS;
    } else if (code == TSDB_CODE_TDB_TABLE_NOT_EXIST) {
      stError("notify persist target invalid: database %s, child uid:%" PRIu64 ", vgId:%d, rows:%d, code:%s",
              pCtx->target.notifyDbFName, pCtx->target.ctbUid, pCtx->target.vgId, pUnit->numOfRows, tstrerror(code));
    } else {
      stWarn("%s: unit of %d rows failed, vgId:%d, error:%s", __func__, pUnit->numOfRows, pCtx->target.vgId,
              tstrerror(code));
    }
  }

  (void)taosThreadMutexUnlock(&pCtx->lock);
  return code;
}
