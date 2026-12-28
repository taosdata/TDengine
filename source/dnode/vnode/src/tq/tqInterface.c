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

#include "tq.h"
#include <string.h>
#include "osDef.h"
#include "taoserror.h"
#include "stream.h"
#include "vnd.h"

#define MAX_LOOP 100

static FORCE_INLINE bool tqIsHandleExec(STqHandle* pHandle) { return pHandle != NULL ? TMQ_HANDLE_STATUS_EXEC == pHandle->status : true; }
static FORCE_INLINE void tqSetHandleExec(STqHandle* pHandle) { if (pHandle != NULL) pHandle->status = TMQ_HANDLE_STATUS_EXEC; }
static FORCE_INLINE void tqSetHandleIdle(STqHandle* pHandle) { if (pHandle != NULL) pHandle->status = TMQ_HANDLE_STATUS_IDLE; }

static bool tqOffsetEqual(const STqOffset* pLeft, const STqOffset* pRight) {
  if (pLeft == NULL || pRight == NULL) {
    return false;
  }
  return pLeft->val.type == TMQ_OFFSET__LOG && pRight->val.type == TMQ_OFFSET__LOG &&
         pLeft->val.version == pRight->val.version;
}

static int32_t tqSetCommittedOffsetLocked(STQ* pTq, STqOffset* pOffset) {
  if (pTq == NULL || pOffset == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  tqDebug("set token checkpoint on vgId:%d subKey:%s type:%d",
          TD_VID(pTq->pVnode), pOffset->subKey, pOffset->val.type);

  void* saved = taosHashGet(pTq->pOffset, pOffset->subKey,
                            strlen(pOffset->subKey));
  if (saved != NULL &&
      tOffsetEqual(&pOffset->val, &((STqOffset*)saved)->val)) {
    return TSDB_CODE_SUCCESS;
  }

  int32_t code =
      taosHashPut(pTq->pOffset, pOffset->subKey, strlen(pOffset->subKey),
                  pOffset, sizeof(STqOffset));
  if (code == TSDB_CODE_SUCCESS &&
      IS_VAR_DATA_TYPE(pOffset->val.primaryKey.type)) {
    pOffset->val.primaryKey.pData = NULL;
    pOffset->val.primaryKey.nData = 0;
  }
  return code;
}

bool vnodeIsReady(SVnode *pVnode) {
  return syncIsReadyForRead(pVnode->sync);
}

bool vnodeRestoreFinished(SVnode *pVnode) {
  if (!pVnode->restored) {
    terrno = TSDB_CODE_SYN_RESTORING;
    return false;
  }
  return true;
}

int32_t tqProcessOffsetCommitReq(STQ* pTq, int64_t sversion, char* msg, int32_t msgLen) {
  if (pTq == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }

  SMqVgOffset vgOffset = {0};
  int32_t     vgId = TD_VID(pTq->pVnode);

  int32_t  code = 0;
  SDecoder decoder = {0};
  tDecoderInit(&decoder, (uint8_t*)msg, msgLen);
  if (tDecodeMqVgOffset(&decoder, &vgOffset) < 0) {
    code = TSDB_CODE_INVALID_MSG;
    goto end;
  }

  tDecoderClear(&decoder);

  STqOffset* pOffset = &vgOffset.offset;

  if (pOffset->val.type == TMQ_OFFSET__SNAPSHOT_DATA || pOffset->val.type == TMQ_OFFSET__SNAPSHOT_META) {
    tqDebug("receive offset commit msg to %s on vgId:%d, offset(type:snapshot) uid:%" PRId64 ", ts:%" PRId64,
            pOffset->subKey, vgId, pOffset->val.uid, pOffset->val.ts);
  } else if (pOffset->val.type == TMQ_OFFSET__LOG) {
    tqDebug("receive offset commit msg to %s on vgId:%d, offset(type:log) version:%" PRId64, pOffset->subKey, vgId,
            pOffset->val.version);
  } else {
    tqError("invalid commit offset type:%d", pOffset->val.type);
    code = TSDB_CODE_INVALID_MSG;
    goto end;
  }

  STqOffset savedOffset = {0};
  code = tqMetaGetOffset(pTq, pOffset->subKey, &savedOffset);
  if (code == 0) {
    bool same = tqOffsetEqual(pOffset, &savedOffset);
    if (same) {
      tqInfo("not update the offset, vgId:%d sub:%s since committed:%" PRId64 " less than/equal to existed:%" PRId64,
             vgId, pOffset->subKey, pOffset->val.version, savedOffset.val.version);
    }
    tDeleteSTqOffset(&savedOffset);
    if (same) {
      goto end;  // no need to update the offset value
    }
  }

  // if (pOffset->val.type == TMQ_OFFSET__LOG && vgOffset.markWal) {
  //   int32_t ret = walSetKeepVersion(pTq->pVnode->pWal, pOffset->val.version);
  //   tqDebug("set wal reader keep version to %" PRId64 " for vgId:%d sub:%s, code:%d", pOffset->val.version, vgId,
  //           pOffset->subKey, ret);
  // }
  // save the new offset value
  // readers copy entries out under the read lock, so the replace (which frees the old entry) takes the write lock
  taosWLockLatch(&pTq->lock);
  code = taosHashPut(pTq->pOffset, pOffset->subKey, strlen(pOffset->subKey), pOffset, sizeof(STqOffset));
  taosWUnLockLatch(&pTq->lock);
  if (code != 0) {
    goto end;
  }

  return 0;
end:
  tDecoderClear(&decoder);
  tOffsetDestroy(&vgOffset.offset.val);
  return code;
}

int32_t tqProcessCursorCommitReq(STQ* pTq, int64_t sversion, char* msg,
                                int32_t msgLen) {
  (void)sversion;
  if (pTq == NULL || msg == NULL || msgLen <= 0) {
    return TSDB_CODE_INVALID_PARA;
  }

  int32_t vgId = TD_VID(pTq->pVnode);
  SDecoder decoder = {0};
  tDecoderInit(&decoder, (uint8_t*)msg, msgLen);
  SMqCommitCursorReq req = {0};
  bool lockHeld = false;
  bool decoded = false;
  int32_t code = tDecodeSMqCommitCursorReq(&decoder, &req);
  bool reachedEnd = tDecodeIsEnd(&decoder);
  tDecoderClear(&decoder);
  if (code != TSDB_CODE_SUCCESS || !reachedEnd) {
    code = TSDB_CODE_TMQ_COMMIT_CURSOR_INVALID;
    goto END;
  }
  decoded = true;

  if (req.version != 1 || req.vgId != vgId || req.consumerId <= 0 ||
      req.epoch < 0) {
    code = TSDB_CODE_TMQ_COMMIT_CURSOR_INVALID;
    goto END;
  }

  char expectedSubKey[TSDB_SUBSCRIBE_KEY_LEN] = {0};
  int32_t len = snprintf(expectedSubKey, sizeof(expectedSubKey), "%s%s%s",
                         req.group, TMQ_SEPARATOR, req.topic);
  if (len <= 0 || len >= (int32_t)sizeof(expectedSubKey) ||
      strcmp(expectedSubKey, req.subKey) != 0) {
    code = TSDB_CODE_TMQ_COMMIT_CURSOR_MISMATCH;
    goto END;
  }

  STqHandle* handle = NULL;
  taosWLockLatch(&pTq->lock);
  lockHeld = true;
  code = tqMetaGetHandle(pTq, req.subKey, &handle);
  if (code != TSDB_CODE_SUCCESS) {
    if (code == TSDB_CODE_MND_SUBSCRIBE_NOT_EXIST) {
      code = TSDB_CODE_TMQ_COMMIT_CURSOR_MISMATCH;
    }
    goto END;
  }
  if (handle == NULL) {
    code = terrno != TSDB_CODE_SUCCESS ? terrno
                                      : TSDB_CODE_TSC_INTERNAL_ERROR;
    goto END;
  }

  if (atomic_load_64(&handle->consumerId) != req.consumerId ||
      atomic_load_32(&handle->epoch) != req.epoch) {
    code = TSDB_CODE_TMQ_COMMIT_CURSOR_STALE;
    goto END;
  }
  if (req.offset.type != TMQ_OFFSET__LOG &&
      req.offset.type != TMQ_OFFSET__SNAPSHOT_DATA &&
      req.offset.type != TMQ_OFFSET__SNAPSHOT_META) {
    code = TSDB_CODE_TMQ_COMMIT_CURSOR_INVALID;
    goto END;
  }
  if (req.offset.type != TMQ_OFFSET__LOG &&
      !tTqOffsetPrimaryKeyTypeValid(req.offset.primaryKey.type)) {
    code = TSDB_CODE_TMQ_COMMIT_CURSOR_INVALID;
    goto END;
  }

  STqOffset offset = {0};
  offset.val = req.offset;
  tstrncpy(offset.subKey, req.subKey, sizeof(offset.subKey));
  code = tqSetCommittedOffsetLocked(pTq, &offset);
  if (code == TSDB_CODE_SUCCESS &&
      IS_VAR_DATA_TYPE(offset.val.primaryKey.type) &&
      offset.val.primaryKey.pData == NULL) {
    req.offset.primaryKey.pData = NULL;
    req.offset.primaryKey.nData = 0;
  }

END:
  if (lockHeld) {
    taosWUnLockLatch(&pTq->lock);
  }
  if (code == TSDB_CODE_SUCCESS) {
    tqDebug("tmq cursor commit applied, vgId:%d subkey:%s consumer:0x%" PRIx64 " epoch:%d offsetType:%d",
            vgId, req.subKey, req.consumerId, req.epoch, req.offset.type);
  } else if (!decoded) {
    tqError("tmq cursor commit rejected, vgId:%d malformed request, msgLen:%d code:%s", vgId, msgLen,
            tstrerror(code));
  } else if (code == TSDB_CODE_TMQ_COMMIT_CURSOR_STALE || code == TSDB_CODE_TMQ_COMMIT_CURSOR_MISMATCH) {
    tqWarn("tmq cursor commit rejected, vgId:%d subkey:%s consumer:0x%" PRIx64 " epoch:%d offsetType:%d code:%s",
           vgId, req.subKey, req.consumerId, req.epoch, req.offset.type, tstrerror(code));
  } else {
    tqError("tmq cursor commit rejected, vgId:%d subkey:%s consumer:0x%" PRIx64 " epoch:%d offsetType:%d code:%s",
            vgId, req.subKey, req.consumerId, req.epoch, req.offset.type, tstrerror(code));
  }
  tDeleteSMqCommitCursorReq(&req);
  return code;
}

int32_t tqProcessPollReq(STQ* pTq, SRpcMsg* pMsg) {
  if (pTq == NULL || pMsg == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  if (!vnodeIsReady(pTq->pVnode)) return terrno;
  if (!vnodeRestoreFinished(pTq->pVnode)) return terrno;

  SMqPollReq req = {0};
  int        code = tDeserializeSMqPollReq(pMsg->pCont, pMsg->contLen, &req);
  if (code < 0) {
    tqError("tDeserializeSMqPollReq %d failed", pMsg->contLen);
    code = TSDB_CODE_INVALID_MSG;
    goto END;
  }
  if (req.rawData == 1){
    req.uidHash = taosHashInit(8, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT), true, HASH_NO_LOCK);
    if (req.uidHash == NULL) {
      tqError("tq poll rawData taosHashInit failed");
      code = terrno;
      goto END;
    }
  }
  int64_t      consumerId = req.consumerId;
  int32_t      reqEpoch = req.epoch;
  int32_t      vgId = TD_VID(pTq->pVnode);
  STqHandle*   pHandle = NULL;

  while (1) {
    taosWLockLatch(&pTq->lock);
    // 1. find handle
    code = tqMetaGetHandle(pTq, req.subKey, &pHandle);
    if (code != TDB_CODE_SUCCESS) {
      tqError("tmq poll: consumer:0x%" PRIx64 " vgId:%d subkey %s not found, msg:%s", consumerId, vgId, req.subKey, tstrerror(code));
      taosWUnLockLatch(&pTq->lock);
      return code;
    }

    // 2. check rebalance status
    if (pHandle->consumerId != consumerId) {
      tqWarn("tmq poll: consumer:0x%" PRIx64" vgId:%d, subkey %s, mismatch for saved handle consumer:0x%" PRIx64,
              consumerId, TD_VID(pTq->pVnode), req.subKey, pHandle->consumerId);
      code = TSDB_CODE_TMQ_CONSUMER_MISMATCH;
      taosWUnLockLatch(&pTq->lock);
      goto END;
    }

    bool exec = tqIsHandleExec(pHandle);
    if (!exec) {
      int32_t epoch = atomic_load_32(&pHandle->epoch);
      if (epoch < reqEpoch) {
        tqDebug("tmq poll: consumer:0x%" PRIx64 " epoch update from %d to %d by poll req", consumerId, epoch,
                reqEpoch);
        atomic_store_32(&pHandle->epoch, reqEpoch);
        if (pTq->pExecStore != NULL) {
          int32_t saveCode = tqMetaSaveHandle(pTq, req.subKey, pHandle);
          if (saveCode != TSDB_CODE_SUCCESS) {
            tqError("tmq poll: consumer:0x%" PRIx64 " vgId:%d subkey:%s failed to persist handle epoch:%d, code:%s",
                    consumerId, vgId, req.subKey, reqEpoch, tstrerror(saveCode));
          }
        }
      }
      tqSetHandleExec(pHandle);
      //      qSetTaskCode(pHandle->execHandle.task, TDB_CODE_SUCCESS);
      tqDebug("tmq poll: consumer:0x%" PRIx64 " vgId:%d, topic:%s, set handle exec, pHandle:%p", consumerId, vgId,
              req.subKey, pHandle);
      taosWUnLockLatch(&pTq->lock);
      break;
    }
    taosWUnLockLatch(&pTq->lock);

    tqDebug("tmq poll: consumer:0x%" PRIx64
            " vgId:%d, topic:%s, subscription is executing, wait for 10ms and retry, pHandle:%p",
            consumerId, vgId, req.subKey, pHandle);
    taosMsleep(10);
  }

  char buf[TSDB_OFFSET_LEN] = {0};
  (void)tFormatOffset(buf, TSDB_OFFSET_LEN, &req.reqOffset);
  tqDebug("tmq poll: consumer:0x%" PRIx64 " (epoch %d), subkey %s, recv poll req vgId:%d, req:%s, QID:0x%" PRIx64,
          consumerId, req.epoch, pHandle->subKey, vgId, buf, req.reqId);

  code = tqExtractDataForMq(pTq, pHandle, &req, pMsg);
  tqSetHandleIdle(pHandle);

  tqDebug("tmq poll: consumer:0x%" PRIx64 " vgId:%d, topic:%s, set handle idle, pHandle:%p", consumerId, vgId,
          req.subKey, pHandle);

END:
  tDestroySMqPollReq(&req);
  return code;
}

int32_t tqProcessVgCommittedInfoReq(STQ* pTq, SRpcMsg* pMsg) {
  if (pTq == NULL || pMsg == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  if (!vnodeIsReady(pTq->pVnode)) return terrno;
  if (!vnodeRestoreFinished(pTq->pVnode)) return terrno;

  void*   data = POINTER_SHIFT(pMsg->pCont, sizeof(SMsgHead));
  int32_t len = pMsg->contLen - sizeof(SMsgHead);

  SMqVgOffset vgOffset = {0};

  SDecoder decoder;
  tDecoderInit(&decoder, (uint8_t*)data, len);
  if (tDecodeMqVgOffset(&decoder, &vgOffset) < 0) {
    tDecoderClear(&decoder);
    // the offset decoder may have allocated the variable-length primary key before failing on a
    // later field (e.g. subKey), release it like the success paths do
    tOffsetDestroy(&vgOffset.offset.val);
    terrno = TSDB_CODE_OUT_OF_MEMORY;
    return terrno;
  }

  tDecoderClear(&decoder);

  STqOffset savedOffset = {0};
  int32_t   code = tqMetaGetOffset(pTq, vgOffset.offset.subKey, &savedOffset);
  if (code != 0) {
    tDeleteSTqOffset(&vgOffset.offset);
    return TSDB_CODE_TMQ_NO_COMMITTED;
  }
  tDeleteSTqOffset(&vgOffset.offset);  // release the decoded request offset, reply with the saved one
  vgOffset.offset = savedOffset;

  tEncodeSize(tEncodeMqVgOffset, &vgOffset, len, code);
  if (code < 0) {
    tDeleteSTqOffset(&savedOffset);
    return TAOS_GET_TERRNO(TSDB_CODE_INVALID_PARA);
  }

  void* buf = rpcMallocCont(len);
  if (buf == NULL) {
    tDeleteSTqOffset(&savedOffset);
    return terrno;
  }
  SEncoder encoder = {0};
  tEncoderInit(&encoder, buf, len);
  code = tEncodeMqVgOffset(&encoder, &vgOffset);
  tEncoderClear(&encoder);
  tDeleteSTqOffset(&savedOffset);
  if (code < 0) {
    rpcFreeCont(buf);
    return TAOS_GET_TERRNO(TSDB_CODE_INVALID_PARA);
  }

  SRpcMsg rsp = {.info = pMsg->info, .pCont = buf, .contLen = len, .code = 0};

  tmsgSendRsp(&rsp);
  return 0;
}

int32_t tqProcessVgWalInfoReq(STQ* pTq, SRpcMsg* pMsg) {
  if (pTq == NULL || pMsg == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  if (!vnodeIsReady(pTq->pVnode)) return terrno;
  if (!vnodeRestoreFinished(pTq->pVnode)) return terrno;

  int32_t    code = 0;
  SMqPollReq req = {0};
  if (tDeserializeSMqPollReq(pMsg->pCont, pMsg->contLen, &req) < 0) {
    tqError("tDeserializeSMqPollReq %d failed", pMsg->contLen);
    return TSDB_CODE_INVALID_MSG;
  }

  int64_t      consumerId = req.consumerId;
  STqOffsetVal reqOffset = req.reqOffset;
  int32_t      vgId = TD_VID(pTq->pVnode);

  // 1. find handle
  taosRLockLatch(&pTq->lock);
  STqHandle* pHandle = taosHashGet(pTq->pHandle, req.subKey, strlen(req.subKey));
  if (pHandle == NULL) {
    tqError("consumer:0x%" PRIx64 " vgId:%d subkey:%s not found", consumerId, vgId, req.subKey);
    taosRUnLockLatch(&pTq->lock);
    return TSDB_CODE_MND_SUBSCRIBE_NOT_EXIST;
  }

  // 2. check rebalance status
  if (pHandle->consumerId != consumerId) {
    tqError("%s consumer:0x%" PRIx64 " vgId:%d, subkey %s, mismatch for saved handle consumer:0x%" PRIx64,
            __func__, consumerId, vgId, req.subKey, pHandle->consumerId);
    taosRUnLockLatch(&pTq->lock);
    return TSDB_CODE_TMQ_CONSUMER_MISMATCH;
  }

  int64_t sver = 0, ever = 0;
  walReaderValidVersionRange(pHandle->execHandle.pTqReader->pWalReader, &sver, &ever);
  taosRUnLockLatch(&pTq->lock);

  SMqDataRsp dataRsp = {0};
  code = tqInitDataRsp(&dataRsp, req.reqOffset);
  if (code != 0) {
    return code;
  }

  if (req.useSnapshot == true) {
    tqError("consumer:0x%" PRIx64 " vgId:%d subkey:%s snapshot does not support WAL info", consumerId, vgId, req.subKey);
    code = TSDB_CODE_INVALID_PARA;
    goto END;
  }

  dataRsp.rspOffset.type = TMQ_OFFSET__LOG;

  if (reqOffset.type == TMQ_OFFSET__LOG) {
    dataRsp.rspOffset.version = reqOffset.version;
  } else if (reqOffset.type < 0) {
    STqOffset offset = {0};
    code = tqMetaGetOffset(pTq, req.subKey, &offset);
    if (code == 0) {
      if (offset.val.type != TMQ_OFFSET__LOG) {
        if (reqOffset.type == TMQ_OFFSET__RESET_LATEST &&
            (offset.val.type == TMQ_OFFSET__SNAPSHOT_DATA || offset.val.type == TMQ_OFFSET__SNAPSHOT_META)) {
          dataRsp.rspOffset.version = -1;
          tDeleteSTqOffset(&offset);
          goto SEND;
        }
        tqError("consumer:0x%" PRIx64 " vgId:%d subkey:%s, no valid wal info", consumerId, vgId, req.subKey);
        tDeleteSTqOffset(&offset);
        code = TSDB_CODE_INVALID_PARA;
        goto END;
      }

      dataRsp.rspOffset.version = offset.val.version;
      tDeleteSTqOffset(&offset);
      tqInfo("consumer:0x%" PRIx64 " vgId:%d subkey:%s get assignment from store:%" PRId64, consumerId, vgId,
             req.subKey, dataRsp.rspOffset.version);
    } else {
      if (reqOffset.type == TMQ_OFFSET__RESET_EARLIEST) {
        dataRsp.rspOffset.version = sver;  // not consume yet, set the earliest position
      } else if (reqOffset.type == TMQ_OFFSET__RESET_LATEST) {
        dataRsp.rspOffset.version = ever;
      }
      tqInfo("consumer:0x%" PRIx64 " vgId:%d subkey:%s get assignment from init:%" PRId64, consumerId, vgId, req.subKey,
             dataRsp.rspOffset.version);
    }
  } else {
    tqError("consumer:0x%" PRIx64 " vgId:%d subkey:%s invalid offset type:%d", consumerId, vgId, req.subKey,
            reqOffset.type);
    code = TSDB_CODE_INVALID_PARA;
    goto END;
  }

SEND:
  code = tqDoSendDataRsp(&pMsg->info, &dataRsp, req.epoch, req.consumerId, TMQ_MSG_TYPE__WALINFO_RSP, sver, ever);

END:
  tDeleteMqDataRsp(&dataRsp);
  return code;
}

int32_t tqProcessDeleteSubReq(STQ* pTq, int64_t sversion, char* msg, int32_t msgLen) {
  if (pTq == NULL || msg == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  if (!vnodeRestoreFinished(pTq->pVnode)) return terrno;

  if (msgLen < (int32_t)sizeof(SMqVDeleteReq)) {
    tqError("tq process delete sub req, invalid msgLen:%d", msgLen);
    return TSDB_CODE_INVALID_MSG;
  }

  SMqVDeleteReq* pReq = (SMqVDeleteReq*)msg;
  if (memchr(pReq->subKey, 0, TSDB_SUBSCRIBE_KEY_LEN) == NULL) {
    tqError("tq process delete sub req, subKey is not NUL terminated");
    return TSDB_CODE_INVALID_MSG;
  }
  int32_t        vgId = TD_VID(pTq->pVnode);

  tqInfo("vgId:%d, tq process delete sub req %s", vgId, pReq->subKey);
  int32_t code = 0;

  STqHandle* pHandle = taosHashGet(pTq->pHandle, pReq->subKey, strlen(pReq->subKey));
  if (pHandle) {
    while (1) {
      taosWLockLatch(&pTq->lock);
      bool exec = tqIsHandleExec(pHandle);

      if (exec) {
        tqInfo("vgId:%d, topic:%s, subscription is executing, delete wait for 10ms and retry, pHandle:%p", vgId,
               pHandle->subKey, pHandle);
        taosWUnLockLatch(&pTq->lock);
        taosMsleep(10);
        continue;
      }
      // tqUnregisterPushHandle(pTq, pHandle);
      code = taosHashRemove(pTq->pHandle, pReq->subKey, strlen(pReq->subKey));
      if (code != 0) {
        tqError("cannot process tq delete req %s, since no such handle", pReq->subKey);
      }
      taosWUnLockLatch(&pTq->lock);
      break;
    }
  }

  taosWLockLatch(&pTq->lock);
  if (taosHashRemove(pTq->pOffset, pReq->subKey, strlen(pReq->subKey)) != 0) {
    tqError("cannot process tq delete req %s, since no such offset in hash", pReq->subKey);
  }
  if (tqMetaDeleteInfo(pTq, pTq->pOffsetStore, pReq->subKey, strlen(pReq->subKey)) != 0) {
    tqError("cannot process tq delete req %s, since no such offset in tdb", pReq->subKey);
  }

  if (tqMetaDeleteInfo(pTq, pTq->pExecStore, pReq->subKey, strlen(pReq->subKey)) < 0) {
    tqError("cannot process tq delete req %s, since no such offset in tdb", pReq->subKey);
  }
  taosWUnLockLatch(&pTq->lock);

  return 0;
}

int32_t tqProcessSubscribeReq(STQ* pTq, int64_t sversion, char* msg, int32_t msgLen) {
  if (pTq == NULL || msg == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  if (!vnodeRestoreFinished(pTq->pVnode)) return terrno;

  int         ret = 0;
  SMqRebVgReq req = {0};
  SDecoder    dc = {0};

  tDecoderInit(&dc, (uint8_t*)msg, msgLen);
  ret = tDecodeSMqRebVgReq(&dc, &req);
  if (ret < 0) {
    goto end;
  }

  if (req.subType != TOPIC_SUB_TYPE__COLUMN && req.subType != TOPIC_SUB_TYPE__DB &&
      req.subType != TOPIC_SUB_TYPE__TABLE) {
    tqError("vgId:%d, tmq subscribe req:%s, invalid subType:%d", pTq->pVnode->config.vgId, req.subKey, req.subType);
    ret = TSDB_CODE_INVALID_MSG;
    goto end;
  }
  if (req.subType == TOPIC_SUB_TYPE__COLUMN && req.qmsg == NULL) {
    tqError("vgId:%d, tmq subscribe req:%s, column subscription without qmsg", pTq->pVnode->config.vgId, req.subKey);
    ret = TSDB_CODE_INVALID_MSG;
    goto end;
  }

  tqInfo("vgId:%d, tmq subscribe req:%s, Id:0x%" PRIx64 " -> Id:0x%" PRIx64, pTq->pVnode->config.vgId, req.subKey,
         req.oldConsumerId, req.newConsumerId);

  taosRLockLatch(&pTq->lock);  
  STqHandle* pHandle = NULL;
  int32_t code = tqMetaGetHandle(pTq, req.subKey, &pHandle);
  if (code == TSDB_CODE_MND_SUBSCRIBE_NOT_EXIST) {
    tqInfo("vgId:%d, tmq subscribe req:%s, no local handle, msg:%s", pTq->pVnode->config.vgId, req.subKey,
           tstrerror(code));
  } else if (code != 0) {
    tqError("vgId:%d, tmq subscribe req:%s, failed to get handle since %s", pTq->pVnode->config.vgId, req.subKey,
            tstrerror(code));
  }
  taosRUnLockLatch(&pTq->lock);
  if (pHandle == NULL) {
    if (code != TSDB_CODE_MND_SUBSCRIBE_NOT_EXIST) {
      ret = code == TSDB_CODE_SUCCESS ? TSDB_CODE_INTERNAL_ERROR : code;
      goto end;
    }
    if (req.newConsumerId == -1) {
      tqDebug("vgId:%d, tmq subscribe req:%s has no local handle, removal is already complete", req.vgId,
             req.subKey);
      goto end;
    }
    if (req.oldConsumerId != -1) {
      tqError("vgId:%d, build new consumer handle %s for consumer:0x%" PRIx64 ", but old consumerId:0x%" PRIx64,
              req.vgId, req.subKey, req.newConsumerId, req.oldConsumerId);
    }
    STqHandle handle = {0};
    ret = tqMetaCreateHandle(pTq, &req, &handle);
    if (ret < 0) {
      tqDestroySTqHandle(&handle);
      goto end;
    }
    taosWLockLatch(&pTq->lock);
    ret = tqMetaSaveHandle(pTq, req.subKey, &handle);
    taosWUnLockLatch(&pTq->lock);
  } else {
    bool handled = false;
    int maxLoop = MAX_LOOP;
    while (maxLoop-- > 0) {
      taosWLockLatch(&pTq->lock);
      bool exec = tqIsHandleExec(pHandle);
      if (exec) {
        tqInfo("vgId:%d, topic:%s, subscribe is executing, subscribe wait for 10ms and retry, pHandle:%p",
               pTq->pVnode->config.vgId, pHandle->subKey, pHandle);
        taosWUnLockLatch(&pTq->lock);
        taosMsleep(10);
        continue;
      }
      bool subTypeChanged = pHandle->execHandle.subType != req.subType;
      if (subTypeChanged || (req.subType == TOPIC_SUB_TYPE__COLUMN &&
                             (pHandle->execHandle.execCol.qmsg == NULL ||
                              strcmp(req.qmsg, pHandle->execHandle.execCol.qmsg) != 0))) {
        // the topic was dropped and recreated under the same name (different subType or query), the stale handle
        // cannot be reused and must be rebuilt, otherwise the consumer would be stuck on every rebalance
        if (subTypeChanged) {
          tqInfo("vgId:%d, topic:%s, subscribe subType changed from %d to %d, need recreate handle",
                 pTq->pVnode->config.vgId, pHandle->subKey, pHandle->execHandle.subType, req.subType);
        } else {
          tqInfo("vgId:%d, topic:%s, subscribe qmsg changed from %s to %s, need recreate handle",
                 pTq->pVnode->config.vgId, pHandle->subKey, pHandle->execHandle.execCol.qmsg, req.qmsg);
        }
        // tqUnregisterPushHandle(pTq, pHandle);
        STqHandle handle = {0};
        ret = tqMetaCreateHandle(pTq, &req, &handle);
        if (ret < 0) {
          tqDestroySTqHandle(&handle);
          taosWUnLockLatch(&pTq->lock);
          goto end;
        }
        ret = tqMetaSaveHandle(pTq, req.subKey, &handle);
        tqInfo("vgId:%d, reload subscribe req:%s, Id:0x%" PRIx64 " -> Id:0x%" PRIx64, pTq->pVnode->config.vgId, req.subKey,
         req.oldConsumerId, req.newConsumerId);
      } else if (pHandle->consumerId == req.newConsumerId) {  // do nothing
        tqInfo("vgId:%d no switch consumer:0x%" PRIx64 " remains, because same consumer", req.vgId, req.newConsumerId);
      } else {
        tqInfo("vgId:%d switch consumer from Id:0x%" PRIx64 " to Id:0x%" PRIx64, req.vgId, pHandle->consumerId,
               req.newConsumerId);

        atomic_store_64(&pHandle->consumerId, req.newConsumerId);
        atomic_store_32(&pHandle->epoch, 0);
        // tqUnregisterPushHandle(pTq, pHandle);
        ret = tqMetaSaveHandle(pTq, req.subKey, pHandle);
      }
      taosWUnLockLatch(&pTq->lock);
      handled = true;
      break;
    }
    if (!handled) {
      tqError("vgId:%d, topic:%s, subscribe failed since handle is still executing after %d ms, pHandle:%p",
              pTq->pVnode->config.vgId, pHandle->subKey, MAX_LOOP * 10, pHandle);
      ret = TSDB_CODE_VND_QUERY_BUSY;
    }
  }

end:
  if (req.schema.pSchema != NULL) {
    taosMemoryFree(req.schema.pSchema);
  }
  tDecoderClear(&dc);
  if (ret < 0) {
    // the single-replica write fast path reports the rpc result from terrno instead of this return value
    terrno = ret;
  }
  return ret;
}
