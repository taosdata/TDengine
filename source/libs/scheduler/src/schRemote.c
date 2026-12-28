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

#include "catalog.h"
#include "command.h"
#include "query.h"
#include "schInt.h"
#include "tarray.h"
#include "tglobal.h"
#include "tmisce.h"
#include "tmsg.h"
#include "tref.h"
#include "trpc.h"
#include "tversion.h"

// clang-format off
/* Release a response payload by the allocator that produced it: result blocks are handed over
 * from the transport's receive buffer (rpcMallocCont), everything else was copied into ordinary
 * memory. */
static void schFreeMsgData(SDataBuf *pMsg) {
  if (pMsg == NULL || pMsg->pData == NULL) {
    return;
  }
  if (pMsg->rpcOwned) {
    rpcFreeCont(pMsg->pData);
  } else {
    taosMemoryFree(pMsg->pData);
  }
  pMsg->pData = NULL;
}

int32_t schValidateRspMsgType(SSchJob *pJob, SSchTask *pTask, int32_t msgType) {
  int32_t lastMsgType = pTask->lastMsgType;
  int32_t taskStatus = SCH_GET_TASK_STATUS(pTask);
  int32_t reqMsgType = (msgType & 1U) ? msgType : (msgType - 1);
  switch (msgType) {
    case TDMT_SCH_LINK_BROKEN:
    case TDMT_SCH_EXPLAIN_RSP:
      return TSDB_CODE_SUCCESS;
    case TDMT_SCH_FETCH_RSP:
    case TDMT_SCH_MERGE_FETCH_RSP:
    case TDMT_SCH_CQ_FETCH_RSP:
      if (lastMsgType != reqMsgType) {
        SCH_TASK_ELOG("rsp msg type mismatch, last sent msgType:%s, rspType:%s", TMSG_INFO(lastMsgType),
                      TMSG_INFO(msgType));
        SCH_ERR_RET(TSDB_CODE_QW_MSG_ERROR);
      }
      /* A registered fetch source answers client fetches after it succeeded; its task status
       * stays PART_SUCC because execution ended. Every other task must be in the fetch stage. */
      if (taskStatus != JOB_TASK_STATUS_FETCH && !schIsFetchSource(pJob, pTask)) {
        if (getenv("TSDB_FETCH_LAT") != NULL) {
          fprintf(stderr, "SVALREJ ts=%" PRId64 " msgType=%d status=%d\n", (int64_t)taosGetTimestampUs(), msgType,
                  (int32_t)taskStatus);
        }
        SCH_TASK_ELOG("rsp msg conflicted with task status, status:%s, rspType:%s", jobTaskStatusStr(taskStatus),
                      TMSG_INFO(msgType));
        SCH_ERR_RET(TSDB_CODE_QW_MSG_ERROR);
      }

      return TSDB_CODE_SUCCESS;
    case TDMT_SCH_MERGE_QUERY_RSP:
    case TDMT_SCH_QUERY_RSP:
    case TDMT_SCH_CQ_QUERY_RSP:
    case TDMT_VND_CREATE_TABLE_RSP:
    case TDMT_VND_DROP_TABLE_RSP:
    case TDMT_VND_ALTER_TABLE_RSP:
    case TDMT_VND_SUBMIT_RSP:
    case TDMT_VND_DELETE_RSP:
    case TDMT_VND_COMMIT_RSP:
    case TDMT_VND_TXN_COMMIT_RSP:
    case TDMT_VND_TXN_ROLLBACK_RSP:
      break;
    default:
      SCH_TASK_ELOG("unknown rsp msg, type:%s, status:%s", TMSG_INFO(msgType), jobTaskStatusStr(taskStatus));
      SCH_ERR_RET(TSDB_CODE_INVALID_MSG);
  }

  if (lastMsgType != reqMsgType) {
    SCH_TASK_ELOG("rsp msg type mismatch, last sent msgType:%s, rspType:%s", TMSG_INFO(lastMsgType),
                  TMSG_INFO(msgType));
    SCH_ERR_RET(TSDB_CODE_QW_MSG_ERROR);
  }

  if (taskStatus != JOB_TASK_STATUS_EXEC) {
    SCH_TASK_ELOG("rsp msg conflicted with task status, status:%s, rspType:%s", jobTaskStatusStr(taskStatus),
                  TMSG_INFO(msgType));
    SCH_ERR_RET(TSDB_CODE_QW_MSG_ERROR);
  }

  return TSDB_CODE_SUCCESS;
}

int32_t schProbeCqCapability(SSchJob *pJob, SSchTask *pTask, SQueryNodeAddr *addr,
                             SCqWorkerCapabilityRsp *response) {
  if (pJob == NULL || pTask == NULL || addr == NULL || response == NULL ||
      pJob->cqMode != CQ_QUERY_MODE_DISPATCH || pJob->conn.pTrans == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }

  SCqWorkerCapabilityReq request = {
      .protocolVersion = CQ_PROTOCOL_VERSION,
      .requiredCapabilities = CQ_CAPABILITY_QUERY_EXECUTION,
  };
  if (addr->nodeId == MNODE_HANDLE) {
    request.nodeType = CQ_WORKER_NODE_MNODE;
    request.header.vgId = MNODE_HANDLE;
  } else if (addr->nodeId == QNODE_HANDLE) {
    request.nodeType = CQ_WORKER_NODE_QNODE;
    request.nodeId = QNODE_HANDLE;
    request.header.vgId = QNODE_HANDLE;
  } else {
    request.nodeType = CQ_WORKER_NODE_VNODE;
    request.nodeId = addr->nodeId;
    request.header.vgId = addr->nodeId;
  }

  int32_t requestLen = tSerializeSCqWorkerCapabilityReq(NULL, 0, &request);
  if (requestLen < 0) {
    SCH_TASK_ELOG("failed to size CQ capability request, code:%s", tstrerror(requestLen));
    SCH_ERR_RET(requestLen);
  }
  void *requestBody = rpcMallocCont(requestLen);
  if (requestBody == NULL) {
    SCH_ERR_RET(terrno);
  }
  requestLen = tSerializeSCqWorkerCapabilityReq(requestBody, requestLen, &request);
  if (requestLen < 0) {
    rpcFreeCont(requestBody);
    SCH_ERR_RET(requestLen);
  }

  SRpcMsg requestMsg = {
      .msgType = TDMT_SCH_CQ_QUERY_CAPABILITY,
      .pCont = requestBody,
      .contLen = requestLen,
  };
  if (taosVersionStrToInt(td_version, &requestMsg.info.cliVer) != TSDB_CODE_SUCCESS) {
    rpcFreeCont(requestBody);
    SCH_ERR_RET(TSDB_CODE_INVALID_MSG);
  }
  SRpcMsg responseMsg = {0};
  int8_t  epUpdated = 0;
  int32_t code = rpcSendRecvWithTimeout(pJob->conn.pTrans, &addr->epSet, &requestMsg, &responseMsg,
                                        &epUpdated, 5000);
  if (code == TSDB_CODE_SUCCESS) {
    code = responseMsg.code;
  }
  if (code == TSDB_CODE_SUCCESS && responseMsg.msgType != TDMT_SCH_CQ_QUERY_CAPABILITY_RSP) {
    code = TSDB_CODE_TMQ_CQ_STALE_STATE;
  }
  if (code == TSDB_CODE_SUCCESS) {
    code = tDeserializeSCqWorkerCapabilityRsp(responseMsg.pCont, responseMsg.contLen, response);
  }
  bool nodeIdMatches = response->nodeType == CQ_WORKER_NODE_MNODE
                           ? response->nodeId > 0
                           : response->nodeId == request.nodeId;
  if (code == TSDB_CODE_SUCCESS &&
      (response->nodeType != request.nodeType || !nodeIdMatches || response->startupId == 0 ||
       (response->capabilities & request.requiredCapabilities) != request.requiredCapabilities)) {
    code = TSDB_CODE_TMQ_CQ_STALE_STATE;
  }

  if (responseMsg.pCont != NULL) {
    rpcFreeCont(responseMsg.pCont);
  }
  if (code != TSDB_CODE_SUCCESS) {
    qError("CQ capability probe failed, node:%d, type:%d, code:%s", addr->nodeId, request.nodeType,
           tstrerror(code));
  } else {
    qDebug("CQ capability probe succeeded, node:%d, type:%d, startupId:%" PRId64, addr->nodeId,
           response->nodeType, response->startupId);
  }
  return code;
}

// A transient failure of one CQ fetch response never loses the dispatched context: the batch is
// still cached under the same sequence and the next poll retries it.
static bool schCqFetchRspRetryable(int32_t code) {
  return code == TSDB_CODE_SCH_TIMEOUT_ERROR || code == TSDB_CODE_TIMEOUT_ERROR ||
         code == TSDB_CODE_RPC_TIMEOUT || code == TSDB_CODE_RPC_BROKEN_LINK ||
         code == TSDB_CODE_RPC_NETWORK_UNAVAIL || code == TSDB_CODE_RPC_NETWORK_ERROR ||
         code == TSDB_CODE_RPC_MODULE_QUIT || code == TSDB_CODE_RPC_ASYNC_MODULE_QUIT;
}

int32_t schProcessFetchRsp(SSchJob *pJob, SSchTask *pTask, char *msg, int32_t rspCode, int64_t reqId,
                           int8_t rpcOwned) {
  SRetrieveTableRsp *rsp = (SRetrieveTableRsp *)msg;
  int32_t code = 0;

  /*
   * An EXPLAIN ANALYZE job executes its inner query and discards the rows; its answer to the
   * client is the explain text built when the stream ends. The windowed path below hands every
   * block straight to the client, so it must not be used here: it would deliver the inner query's
   * rows under the explain result's schema. Let the explain branch consume the blocks and answer
   * the waiting fetch with qExecExplainEnd's result instead.
   */
  if (pJob->cqMode != CQ_QUERY_MODE_DISPATCH && !SCH_IS_EXPLAIN_JOB(pJob) && reqId != 0 &&
      pJob->opStatus.op == SCH_OP_FETCH && !pJob->opStatus.syncReq && pJob->pFetchWaits != NULL) {
    /* Route any answer for a known request into its wait, successful or not: the transport reports
     * a request lost with the connection (a null payload and a failure code), and leaving that
     * wait unresolved would strand every later block and every later answer behind it. */
    return schHandleWindowedFetchRsp(pJob, pTask, rsp, rspCode, reqId, rpcOwned);
  }

  if (reqId != 0 && getenv("TSDB_FETCH_LAT") != NULL) {
    fprintf(stderr, "SFLAT ts=%" PRId64 " reqId=%" PRId64 " op=%d sync=%d waits=%p rows=%" PRId64
                    " completed=%d code=%d\n",
            (int64_t)taosGetTimestampUs(), reqId, (int32_t)pJob->opStatus.op, (int32_t)pJob->opStatus.syncReq,
            (void*)pJob->pFetchWaits, (rsp != NULL) ? (int64_t)be64toh(rsp->numOfRows) : (int64_t)-1,
            (rsp != NULL) ? (int32_t)rsp->completed : -1, rspCode);
  }
  SCH_ERR_JRET(rspCode);

  if (NULL == msg) {
    SCH_ERR_RET(TSDB_CODE_QRY_INVALID_INPUT);
  }

  /* A multi-root job receives one stream per vgroup task. A stream's completed marker only ends
   * the job when it is the last open stream; otherwise its rows are handed over as an ordinary
   * block and fetching continues. The windowed path above does the same for parked answers. */
  int32_t legacySourceIdx = pJob->fetchLegacySourceIdx;
  pJob->fetchLegacySourceIdx = -1;
  if (legacySourceIdx < 0) {
    legacySourceIdx = schFetchSourceIndex(pJob, pTask);
  }
  if (legacySourceIdx >= 0) {
    schFetchSourceReleaseInFlight(pJob, legacySourceIdx);
  }
  schAdjustFetchRspEnd(pJob, legacySourceIdx, rsp);

  if (SCH_IS_EXPLAIN_JOB(pJob)) {
    if (rsp->completed) {
      SRetrieveTableRsp *pRsp = NULL;
      SCH_ERR_JRET(qExecExplainEnd(SCH_JOB_EXPLAIN_CTX(pJob), &pRsp));
      if (pRsp) {
        SCH_ERR_JRET(schProcessOnExplainDone(SCH_PARENT_JOB(pJob), pTask, pRsp));
      } else {
        /*
         * The notification walks every task of the parent's subjobs -- including this very task,
         * whose lock this response callback already holds. Locking it here would deadlock the
         * latch against itself, and two sibling completions locking each other's tasks would
         * deadlock as well. Release the caller's lock across the walk (the job reference keeps
         * the task alive) and re-acquire it for the callback's own unlock. A late response that
         * finds no task of its own (pTask == NULL) holds no lock and only needs the walk.
         */
        if (pTask != NULL) {
          SCH_UNLOCK_TASK(pTask);
        }
        int32_t notifyCode = schNotifyJobAllTasks(SCH_PARENT_JOB(pJob), pTask, TASK_NOTIFY_FINISHED);
        if (pTask != NULL) {
          SCH_LOCK_TASK(pTask);
        }
        SCH_ERR_JRET(notifyCode);
      }
  
      if (rpcOwned) {
        rpcFreeCont(msg);
      } else {
        taosMemoryFree(msg);
      }
  
      return TSDB_CODE_SUCCESS;
    }
  
    SCH_ERR_JRET(schLaunchFetchTask(pJob));
  
    if (rpcOwned) {
      rpcFreeCont(msg);
    } else {
      taosMemoryFree(msg);
    }
  
    return TSDB_CODE_SUCCESS;
  }
  
  if (pJob->cqMode == CQ_QUERY_MODE_DISPATCH) {
    uint64_t expectedSeq = pTask->cqFetchSeq == 0 ? 1 : pTask->cqFetchSeq;
    if (atomic_load_8((int8_t *)&pJob->cqFetchInvalidated)) {
      SCH_TASK_ELOG("discard CQ fetch rsp after context loss, complete:%d", rsp->completed);
      SCH_ERR_JRET(TSDB_CODE_TMQ_CQ_CONTEXT_LOST);
    }
    if (rsp->completed &&
        atomic_load_64(&pJob->cqDeliveredSeq) == (int64_t)expectedSeq) {
      SCH_TASK_DLOG("ignore delivered duplicate CQ fetch rsp, seq:%" PRIu64, expectedSeq);
      if (rpcOwned) {
        rpcFreeCont(msg);
      } else {
        taosMemoryFree(msg);
      }
      msg = NULL;
      SCH_RET(TSDB_CODE_SUCCESS);
    }
    if (atomic_load_64(&pJob->cqAcceptedSeq) == (int64_t)expectedSeq) {
      SCH_TASK_DLOG("ignore duplicate CQ fetch rsp before delivery, seq:%" PRIu64, expectedSeq);
      if (rpcOwned) {
        rpcFreeCont(msg);
      } else {
        taosMemoryFree(msg);
      }
      msg = NULL;
      SCH_RET(TSDB_CODE_SUCCESS);
    }
  }
  if (pJob->cqMode != CQ_QUERY_MODE_DISPATCH && schIsSerialFetchWakeup(pJob, rsp, rspCode) &&
      pJob->opStatus.op == SCH_OP_FETCH) {
    /* Keep the serial fetch pending and ask the next source for data instead of delivering an
     * empty non-completed answer that the client would mistake for the end of the result. */
    if (rpcOwned) {
      rpcFreeCont(msg);
    } else {
      taosMemoryFree(msg);
    }
    msg = NULL;
    SCH_ERR_JRET(schLaunchFetchTask(pJob));
    return TSDB_CODE_SUCCESS;
  }

  if (atomic_val_compare_exchange_ptr(&pJob->fetchRes, NULL, rsp) != NULL) {
    if (pJob->cqMode == CQ_QUERY_MODE_DISPATCH) {
      uint64_t expectedSeq = pTask->cqFetchSeq == 0 ? 1 : pTask->cqFetchSeq;
      if (atomic_load_64(&pJob->cqAcceptedSeq) == (int64_t)expectedSeq ||
          (rsp->completed &&
           atomic_load_64(&pJob->cqDeliveredSeq) == (int64_t)expectedSeq)) {
        SCH_TASK_DLOG("ignore concurrent duplicate CQ fetch rsp, seq:%" PRIu64, expectedSeq);
        if (rpcOwned) {
          rpcFreeCont(msg);
        } else {
          taosMemoryFree(msg);
        }
        msg = NULL;
        SCH_RET(TSDB_CODE_SUCCESS);
      }
    }
    qError("QID:0x%" PRIx64 ", SUBID:%d, SID:%" PRId64 ", CID:0x%" PRIx64
           ", TID:0x%" PRIx64 ", EID:%d, got fetch rsp while res already exists",
           pJob->queryId, pJob->subJobId, pJob->seriesId, SCH_CLIENT_ID(pTask), SCH_TASK_ID(pTask),
           pTask->execId);
    SCH_ERR_JRET(TSDB_CODE_SCH_STATUS_ERROR);
  }
  pJob->fetchResRpcOwned = rpcOwned;
  if (pJob->cqMode == CQ_QUERY_MODE_DISPATCH) {
    uint64_t acceptedSeq = pTask->cqFetchSeq == 0 ? 1 : pTask->cqFetchSeq;
    atomic_store_64(&pJob->cqAcceptedSeq, (int64_t)acceptedSeq);
    if (rsp->completed) {
      atomic_store_8(&pJob->cqCompletedAccepted, 1);
    }
  }
  (void)atomic_add_fetch_64(&pJob->resNumOfRows, htobe64(rsp->numOfRows));
  if (pJob->cqMode == CQ_QUERY_MODE_DISPATCH && !rsp->completed) {
    pTask->cqFetchSeq = pTask->cqFetchSeq == 0 ? 2 : pTask->cqFetchSeq + 1;
  }
  
  if (rsp->completed) {
    SCH_SET_TASK_STATUS(pTask, JOB_TASK_STATUS_SUCC);
  }
  
  SCH_TASK_DLOG("got fetch rsp, rows:%" PRId64 ", complete:%d", htobe64(rsp->numOfRows), rsp->completed);

  msg = NULL;
  schProcessOnDataFetched(pJob);

_return:

  if (msg != NULL) {
    if (rpcOwned) {
      rpcFreeCont(msg);
    } else {
      taosMemoryFree(msg);
    }
  }

  SCH_RET(code);
}

int32_t schProcessExplainRsp(SSchJob *pJob, SSchTask *pTask, SExplainRsp *rsp) {
  SRetrieveTableRsp *pRsp = NULL;
  SExplainCtx* pCtx = SCH_JOB_EXPLAIN_CTX(pJob);
  SCH_ERR_RET(qExplainUpdateExecInfo(pCtx, qExplainGetCurrPlan(pCtx, pJob->subJobId), rsp, pTask->plan->id.groupId, &pRsp));
  
  if (pRsp) {
    SCH_ERR_RET(schProcessOnExplainDone(SCH_PARENT_JOB(pJob), pTask, pRsp));
  }

  return TSDB_CODE_SUCCESS;
}

int32_t schProcessResponseMsg(SSchJob *pJob, SSchTask *pTask, SDataBuf *pMsg, int32_t rspCode) {
  int32_t code = 0;
  int32_t msgSize = pMsg->len;
  int32_t msgType = pMsg->msgType;
  SQueryTableRsp queryRsp = {0};
  bool           hasQueryRsp = false;

  switch (msgType) {
    case TDMT_VND_COMMIT_RSP: {
      SCH_ERR_JRET(rspCode);
      SCH_ERR_JRET(schProcessOnTaskSuccess(pJob, pTask));
      break;
    }
    case TDMT_VND_TXN_COMMIT_RSP:
    case TDMT_VND_TXN_ROLLBACK_RSP: {
      SCH_ERR_JRET(rspCode);
      SCH_ERR_JRET(schProcessOnTaskSuccess(pJob, pTask));
      break;
    }
    case TDMT_VND_CREATE_TABLE_RSP: {
      SVCreateTbBatchRsp batchRsp = {0};
      if (pMsg->pData) {
        SDecoder coder = {0};
        tDecoderInit(&coder, pMsg->pData, msgSize);
        code = tDecodeSVCreateTbBatchRsp(&coder, &batchRsp);
        if (TSDB_CODE_SUCCESS == code && batchRsp.nRsps > 0) {
          SCH_LOCK(SCH_WRITE, &pJob->resLock);
          if (NULL == pJob->execRes.res) {
            pJob->execRes.res = (void*)taosArrayInit(batchRsp.nRsps, POINTER_BYTES);
            if (NULL == pJob->execRes.res) {
              code = terrno;
              SCH_UNLOCK(SCH_WRITE, &pJob->resLock);
              
              tDecoderClear(&coder);
              SCH_ERR_JRET(code);
            }
            
            pJob->execRes.msgType = TDMT_VND_CREATE_TABLE;
          }

          for (int32_t i = 0; i < batchRsp.nRsps; ++i) {
            SVCreateTbRsp *rsp = batchRsp.pRsps + i;
            if (rsp->pMeta) {
              if (NULL == taosArrayPush((SArray*)pJob->execRes.res, &rsp->pMeta)) {
                code = terrno;
                SCH_UNLOCK(SCH_WRITE, &pJob->resLock);
                
                tDecoderClear(&coder);
                SCH_ERR_JRET(code);
              }
            }
            
            if (TSDB_CODE_SUCCESS != rsp->code) {
              code = rsp->code;
            }
          }

          if (taosArrayGetSize((SArray*)pJob->execRes.res) <= 0) {        
            taosArrayDestroy((SArray*)pJob->execRes.res);
            pJob->execRes.res = NULL;
          }
          SCH_UNLOCK(SCH_WRITE, &pJob->resLock);
        }
        
        tDecoderClear(&coder);
        SCH_ERR_JRET(code);
      }

      SCH_ERR_JRET(rspCode);
      schFreeMsgData(pMsg);

      SCH_ERR_JRET(schProcessOnTaskSuccess(pJob, pTask));
      break;
    }
    case TDMT_VND_DROP_TABLE_RSP: {
      SVDropTbBatchRsp batchRsp = {0};
      if (pMsg->pData) {
        SDecoder coder = {0};
        tDecoderInit(&coder, pMsg->pData, msgSize);
        code = tDecodeSVDropTbBatchRsp(&coder, &batchRsp);
        if (TSDB_CODE_SUCCESS == code && batchRsp.nRsps > 0) {
          for (int32_t i = 0; i < batchRsp.nRsps; ++i) {
            SVDropTbRsp *rsp = batchRsp.pRsps + i;
            if (TSDB_CODE_SUCCESS != rsp->code) {
              code = rsp->code;
              tDecoderClear(&coder);
              SCH_ERR_JRET(code);
            }
          }
        }
        tDecoderClear(&coder);
        SCH_ERR_JRET(code);
      }

      SCH_ERR_JRET(rspCode);
      schFreeMsgData(pMsg);

      SCH_ERR_JRET(schProcessOnTaskSuccess(pJob, pTask));
      break;
    }
    case TDMT_VND_ALTER_TABLE_RSP: {
      SVAlterTbRsp rsp = {0};
      if (pMsg->pData) {
        SDecoder coder = {0};
        tDecoderInit(&coder, pMsg->pData, msgSize);
        code = tDecodeSVAlterTbRsp(&coder, &rsp);
        tDecoderClear(&coder);
        if (rsp.code == TSDB_CODE_VND_SAME_TAG) {
          rsp.code = TSDB_CODE_SUCCESS;
        }
        if (TSDB_CODE_SUCCESS != code || TSDB_CODE_SUCCESS != rsp.code) {
          tFreeSTableMetaRsp(rsp.pMeta);
          taosMemoryFreeClear(rsp.pMeta);
        }
        SCH_ERR_JRET(code);
        SCH_ERR_JRET(rsp.code);

        if (rsp.numTouched > 0) {
          (void)atomic_add_fetch_32(&pJob->resNumTouchedObjects, rsp.numTouched);
        }

        if (rsp.pMeta) {
          SCH_LOCK(SCH_WRITE, &pJob->resLock);
          if (pJob->execRes.res) {
            tFreeSTableMetaRsp(pJob->execRes.res);
            taosMemoryFree(pJob->execRes.res);
          }
          pJob->execRes.res = rsp.pMeta;
          pJob->execRes.msgType = TDMT_VND_ALTER_TABLE;
          SCH_UNLOCK(SCH_WRITE, &pJob->resLock);
        }
      }

      SCH_ERR_JRET(rspCode);

      if (NULL == pMsg->pData) {
        SCH_ERR_JRET(TSDB_CODE_QRY_INVALID_INPUT);
      }

      schFreeMsgData(pMsg);

      SCH_ERR_JRET(schProcessOnTaskSuccess(pJob, pTask));
      break;
    }
    case TDMT_VND_SUBMIT_RSP: {
      SCH_ERR_JRET(rspCode);

      if (pMsg->pData) {
        SDecoder    coder = {0};
        SSubmitRsp2 *rsp = taosMemoryMalloc(sizeof(*rsp));
        if (NULL == rsp) {
          SCH_ERR_JRET(terrno);
        }
        tDecoderInit(&coder, pMsg->pData, msgSize);
        code = tDecodeSSubmitRsp2(&coder, rsp);
        tDecoderClear(&coder);
        if (code) {
          SCH_TASK_ELOG("tDecodeSSubmitRsp2 failed, code:%d", code);
          tDestroySSubmitRsp2(rsp, TSDB_MSG_FLG_DECODE);
          taosMemoryFree(rsp);
          SCH_ERR_JRET(code);
        }

        (void)atomic_add_fetch_64(&pJob->resNumOfRows, rsp->affectedRows);

        int32_t createTbRspNum = taosArrayGetSize(rsp->aCreateTbRsp);
        SCH_TASK_DLOG("submit succeed, affectedRows:%d, createTbRspNum:%d", rsp->affectedRows, createTbRspNum);

        if (rsp->aCreateTbRsp && taosArrayGetSize(rsp->aCreateTbRsp) > 0) {
          SCH_LOCK(SCH_WRITE, &pJob->resLock);
          if (pJob->execRes.res) {
            SSubmitRsp2 *sum = pJob->execRes.res;
            sum->affectedRows += rsp->affectedRows;
            if (sum->aCreateTbRsp) {
              if (NULL == taosArrayAddAll(sum->aCreateTbRsp, rsp->aCreateTbRsp)) {
                code = terrno;
                SCH_UNLOCK(SCH_WRITE, &pJob->resLock);
                SCH_ERR_JRET(code);
              }
              
              taosArrayDestroy(rsp->aCreateTbRsp);
            } else {
              TSWAP(sum->aCreateTbRsp, rsp->aCreateTbRsp);
            }
            taosMemoryFree(rsp);
          } else {
            pJob->execRes.res = rsp;
            pJob->execRes.msgType = TDMT_VND_SUBMIT;
          }
          pJob->execRes.numOfBytes += pTask->msgLen;
          SCH_UNLOCK(SCH_WRITE, &pJob->resLock);
        } else {
          SCH_LOCK(SCH_WRITE, &pJob->resLock);
          pJob->execRes.numOfBytes += pTask->msgLen;
          if (NULL == pJob->execRes.res) {
            TSWAP(pJob->execRes.res, rsp);
            pJob->execRes.msgType = TDMT_VND_SUBMIT;
          }
          SCH_UNLOCK(SCH_WRITE, &pJob->resLock);
          tDestroySSubmitRsp2(rsp, TSDB_MSG_FLG_DECODE);
          taosMemoryFree(rsp);
        }
      }

      taosMemoryFreeClear(pMsg->pData);

      SCH_ERR_JRET(schProcessOnTaskSuccess(pJob, pTask));

      break;
    }
    case TDMT_VND_DELETE_RSP: {
      SCH_ERR_JRET(rspCode);

      if (pMsg->pData) {
        SDecoder    coder = {0};
        SVDeleteRsp rsp = {0};
        tDecoderInit(&coder, pMsg->pData, msgSize);
        if (tDecodeSVDeleteRsp(&coder, &rsp) < 0) {
          code = terrno;
          tDecoderClear(&coder);
          SCH_ERR_JRET(code);
        }
        tDecoderClear(&coder);

        (void)atomic_add_fetch_64(&pJob->resNumOfRows, rsp.affectedRows);
        SCH_TASK_DLOG("delete succeed, affectedRows:%" PRId64, rsp.affectedRows);
      }

      taosMemoryFreeClear(pMsg->pData);

      SCH_ERR_JRET(schProcessOnTaskSuccess(pJob, pTask));

      break;
    }
    case TDMT_SCH_QUERY_RSP:
    case TDMT_SCH_MERGE_QUERY_RSP:
    case TDMT_SCH_CQ_QUERY_RSP: {
      if (NULL == pMsg->pData) {
        SCH_ERR_JRET(rspCode);
        SCH_ERR_JRET(TSDB_CODE_QRY_INVALID_INPUT);
      }

      if (taosArrayGetSize(pTask->parents) == 0 && SCH_IS_EXPLAIN_JOB(pJob) && SCH_IS_INSERT_JOB(pJob)) {
        SRetrieveTableRsp *pRsp = NULL;
        SCH_ERR_JRET(qExecExplainEnd(SCH_JOB_EXPLAIN_CTX(pJob), &pRsp));
        if (pRsp) {
          SCH_ERR_JRET(schProcessOnExplainDone(SCH_PARENT_JOB(pJob), pTask, pRsp));
        }
      }

      if (tDeserializeSQueryTableRsp(pMsg->pData, msgSize, &queryRsp) < 0) {
        SCH_TASK_ELOG("tDeserializeSQueryTableRsp failed, msgSize:%d", msgSize);
        SCH_ERR_JRET(rspCode);
        SCH_ERR_JRET(TSDB_CODE_QRY_INVALID_MSG);
      }
      hasQueryRsp = true;

      // extract the detail text before the code check aborts the path
      SCH_ERR_JRET(schStoreTaskOutputShards(pTask, &queryRsp));
      SCH_ERR_JRET(schSaveJobExecRes(pJob, &queryRsp));

      SCH_ERR_JRET(rspCode);

      SCH_ERR_JRET(queryRsp.code);

      (void)atomic_add_fetch_64(&pJob->resNumOfRows, queryRsp.affectedRows);

      taosMemoryFreeClear(pMsg->pData);

      SCH_ERR_JRET(schProcessOnTaskSuccess(pJob, pTask));

      tFreeSQueryTableRsp(&queryRsp);
      hasQueryRsp = false;

      break;
    }
    case TDMT_SCH_EXPLAIN_RSP: {
      SCH_ERR_JRET(rspCode);
      if (NULL == pMsg->pData) {
        SCH_ERR_JRET(TSDB_CODE_QRY_INVALID_INPUT);
      }

      if (!SCH_IS_EXPLAIN_JOB(pJob)) {
        SCH_TASK_ELOG("invalid msg received for none explain query, msg type:%s", TMSG_INFO(msgType));
        SCH_ERR_JRET(TSDB_CODE_QRY_INVALID_INPUT);
      }

      if (pJob->fetchRes) {
        SCH_TASK_ELOG("explain result is already generated, res:%p", pJob->fetchRes);
        SCH_ERR_JRET(TSDB_CODE_SCH_STATUS_ERROR);
      }

      SExplainRsp rsp = {0};
      int32_t decodeCode = tDeserializeSExplainRsp(pMsg->pData, msgSize, &rsp);
      if (decodeCode != TSDB_CODE_SUCCESS) {
        tFreeSExplainRsp(&rsp);
        SCH_ERR_JRET(decodeCode);
      }

      SCH_ERR_JRET(schProcessExplainRsp(pJob, pTask, &rsp));

      schFreeMsgData(pMsg);
      break;
    }
    case TDMT_SCH_FETCH_RSP:
    case TDMT_SCH_MERGE_FETCH_RSP:
    case TDMT_SCH_CQ_FETCH_RSP: {
      char   *fetchBody = pMsg->pData;
      int32_t fetchLen = pMsg->len;
      // A CQ response is framed, so its body is copied into a buffer owned by this branch. A plain
      // FETCH keeps pointing at the RPC payload, whose ownership passes to schProcessFetchRsp.
      bool bodyIsCopy = false;
      if (msgType == TDMT_SCH_CQ_FETCH_RSP && pMsg->pData != NULL) {
        if (pMsg->len < (int32_t)sizeof(SCqFetchRspFrame)) {
          rspCode = TSDB_CODE_QRY_INVALID_MSG;
        } else {
          SCqFetchRspFrame *frame = (SCqFetchRspFrame *)pMsg->pData;
          uint64_t expectedSeq = pTask->cqFetchSeq == 0 ? 1 : pTask->cqFetchSeq;
          int8_t expectedRole = taosArrayGetSize(pTask->parents) > 0
                                    ? CQ_FETCH_ROLE_EXCHANGE
                                    : CQ_FETCH_ROLE_ROOT;
          if (frame->magic != CQ_FETCH_RSP_FRAME_MAGIC ||
              frame->version != CQ_FETCH_RSP_FRAME_VERSION ||
              frame->role != expectedRole || frame->startupId != pTask->cqStartupId ||
              frame->fetchSeq == 0 || frame->bodyLen != (uint32_t)(pMsg->len - sizeof(*frame)) ||
              frame->bodyLen < sizeof(SRetrieveTableRsp)) {
            rspCode = TSDB_CODE_TMQ_CQ_STALE_STATE;
          } else if (rspCode == TSDB_CODE_SUCCESS && pJob->cqMode == CQ_QUERY_MODE_DISPATCH &&
                     frame->fetchSeq < expectedSeq &&
                     frame->fetchSeq <= (uint64_t)atomic_load_64(&pJob->cqAcceptedSeq)) {
            SCH_TASK_DLOG("ignore replay of accepted CQ fetch rsp, seq:%" PRIu64 ", expected:%" PRIu64,
                          frame->fetchSeq, expectedSeq);
            taosMemoryFreeClear(pMsg->pData);
            break;
          } else if (frame->fetchSeq != expectedSeq) {
            rspCode = TSDB_CODE_TMQ_CQ_STALE_STATE;
          } else if (TSDB_CODE_SUCCESS == rspCode) {
            fetchLen = (int32_t)frame->bodyLen;
            fetchBody = taosMemoryMalloc(fetchLen);
            if (fetchBody == NULL) {
              rspCode = terrno;
            } else {
              memcpy(fetchBody, (char *)pMsg->pData + sizeof(*frame), fetchLen);
              bodyIsCopy = true;
              taosMemoryFree(pMsg->pData);
              pMsg->pData = NULL;
            }
          }
        }
      }
      if (TSDB_CODE_SUCCESS == rspCode) {
        if (NULL == fetchBody || fetchLen < (int32_t)sizeof(SRetrieveTableRsp)) {
          rspCode = TSDB_CODE_QRY_INVALID_MSG;
        } else {
          const SRetrieveTableRsp* pRsp = (const SRetrieveTableRsp*)fetchBody;
          int32_t compLen = ntohl((uint32_t)pRsp->compLen);
          if (compLen < 0 || compLen > fetchLen - (int32_t)sizeof(SRetrieveTableRsp)) {
            rspCode = TSDB_CODE_QRY_INVALID_MSG;
          }
        }
      }
      if (rspCode != TSDB_CODE_SUCCESS && bodyIsCopy) {
        taosMemoryFree(fetchBody);
        fetchBody = NULL;
      }
      if (rspCode != TSDB_CODE_SUCCESS && pJob->cqMode == CQ_QUERY_MODE_DISPATCH &&
          schCqFetchRspRetryable(rspCode) && !atomic_load_8((int8_t *)&pJob->cqFetchInvalidated)) {
        // FS 4.5: one batch failing transiently must not stop a dispatched CQ job. Keep the job, its
        // target and the fetch sequence, hand the real error to the waiting caller and let the next
        // poll retry this batch, which qworker still has cached under the same sequence.
        SCH_TASK_WLOG("CQ fetch rsp failed transiently, job kept for the next poll, taskId:0x%" PRIx64
                      ", seq:%" PRId64 ", code:%s",
                      pTask->taskId, pTask->cqFetchSeq, tstrerror(rspCode));
        atomic_store_32(&pJob->cqFetchRetryCode, rspCode);
        atomic_store_32(&pJob->errCode, rspCode);
        if (pMsg->pData != NULL) {
          if (pMsg->rpcOwned) {
            rpcFreeCont(pMsg->pData);
          } else {
            taosMemoryFree(pMsg->pData);
          }
          pMsg->pData = NULL;
        }
        code = TSDB_CODE_SUCCESS;
        schPostJobRes(pJob, SCH_OP_FETCH);
        atomic_store_32(&pJob->errCode, TSDB_CODE_SUCCESS);
        break;
      }
      code = schProcessFetchRsp(pJob, pTask, fetchBody, rspCode, pMsg->reqId,
                                  bodyIsCopy ? 0 : pMsg->rpcOwned);
      // schProcessFetchRsp owns the body in every case: it stores it in pJob->fetchRes on success
      // and releases it on failure. Never release it here again, and never release the plain RPC
      // payload either, which is that same buffer. Detach the pointer so the common exit does not
      // free a result that now belongs to the job.
      pMsg->pData = NULL;
      SCH_ERR_JRET(code);
      break;
    }
    case TDMT_SCH_DROP_TASK_RSP: {
      // NEVER REACH HERE
      SCH_TASK_ELOG("invalid status to handle drop task rsp, refId:0x%" PRIx64, pJob->refId);
      SCH_ERR_JRET(TSDB_CODE_SCH_INTERNAL_ERROR);
      break;
    }
    case TDMT_SCH_LINK_BROKEN:
      SCH_TASK_ELOG("link broken received, error:%x - %s", rspCode, tstrerror(rspCode));
      SCH_ERR_JRET(rspCode);
      break;
    case TDMT_MND_CREATE_TOKEN_RSP:{
      SCreateTokenRsp batchRsp = {0};
      code = tDeserializeSCreateTokenResp(pMsg->pData, msgSize, &batchRsp);
      SCH_ERR_JRET(code);
      break;
    }
    case TDMT_MND_CREATE_TOTP_SECRET:{
      SCreateTotpSecretRsp rsp = {0};
      code = tDeserializeSCreateTotpSecretRsp(pMsg->pData, msgSize, &rsp);
      SCH_ERR_JRET(code);
      break;
    }
    default:
      SCH_TASK_ELOG("unknown rsp msg, type:%d, status:%s", msgType, SCH_GET_TASK_STATUS_STR(pTask));
      SCH_ERR_JRET(TSDB_CODE_QRY_INVALID_INPUT);
  }

  return TSDB_CODE_SUCCESS;

_return:

  if (hasQueryRsp) {
    tFreeSQueryTableRsp(&queryRsp);
  }

  schFreeMsgData(pMsg);

  SCH_RET(schProcessOnTaskFailure(pJob, pTask, code));
} 


// Note: no more task error processing, handled in function internal
int32_t schHandleResponseMsg(SSchJob *pJob, SSchTask *pTask, uint64_t seriesId, int32_t execId, SDataBuf *pMsg, int32_t rspCode) {
  int32_t code = 0;
  int32_t msgType = pMsg->msgType;

  bool dropExecNode = (msgType == TDMT_SCH_LINK_BROKEN || SCH_NETWORK_ERR(rspCode));
  int32_t updCode = TSDB_CODE_SUCCESS;
  if (SCH_IS_QUERY_JOB(pJob)) {
    updCode = schUpdateTaskHandle(pJob, pTask, dropExecNode, pMsg->handle, seriesId, execId);
    if (getenv("TSDB_FETCH_LAT") != NULL && msgType == TDMT_SCH_FETCH_RSP) {
      fprintf(stderr, "SUPD ts=%" PRId64 " code=%d\n", (int64_t)taosGetTimestampUs(), updCode);
    }
    SCH_ERR_JRET(updCode);
  }

  if (SCH_PARENT_JOB(pJob)->concurrentSubJobs && TSDB_CODE_SUCCESS == rspCode &&
      (TDMT_SCH_QUERY_RSP == msgType || TDMT_SCH_MERGE_QUERY_RSP == msgType) &&
      SCH_TASK_EXEC_DONE(pTask)) {
    taosMemoryFreeClear(pMsg->pData);
    return TSDB_CODE_SCH_IGNORE_ERROR;
  }
  
  int32_t valCode = schValidateRspMsgType(pJob, pTask, msgType);
  if (getenv("TSDB_FETCH_LAT") != NULL && msgType == TDMT_SCH_FETCH_RSP && valCode != TSDB_CODE_SUCCESS) {
    fprintf(stderr, "SVAL ts=%" PRId64 " code=%d status=%d\n", (int64_t)taosGetTimestampUs(), valCode, (int32_t)pTask->status);
  }
  SCH_ERR_JRET(valCode);

  if (pTask->seriesId < atomic_load_64(&pJob->seriesId)) {
    if (getenv("TSDB_FETCH_LAT") != NULL && msgType == TDMT_SCH_FETCH_RSP) {
      fprintf(stderr, "SSERIES ts=%" PRId64 " taskSid=%" PRId64 " jobSid=%" PRId64 "\n", (int64_t)taosGetTimestampUs(),
              (int64_t)pTask->seriesId, (int64_t)atomic_load_64(&pJob->seriesId));
    }
    SCH_TASK_DLOG("task sId %" PRId64 " is smaller than current job sId %" PRId64, pTask->seriesId, pJob->seriesId);
    SCH_ERR_JRET(TSDB_CODE_SCH_IGNORE_ERROR);
  }

  int32_t reqType = IsReq(pMsg) ? pMsg->msgType : (pMsg->msgType - 1);

  // Retry the job so exchange consumers and a pending FETCH follow the new attempt.
  if (pJob->earlyMainTasks && atomic_load_8(&pTask->outputPublished) && SCH_TASK_NEED_RETRY(reqType, rspCode)) {
    SCH_RET(schHandleJobRetry(pJob, pTask, pMsg, rspCode));
  }
  if (SCH_DATA_BIND_TASK_NEED_RETRY(pJob, pTask,reqType, rspCode)) {
    SCH_RET(schProcessOnTaskFailure(pJob, pTask, rspCode));
  } else if (SCH_JOB_NEED_RETRY(pJob, pTask, reqType, rspCode)) {
    SCH_RET(schHandleJobRetry(pJob, pTask, (SDataBuf *)pMsg, rspCode));
  }

  pTask->redirectCtx.inRedirect = false;
  if (getenv("TSDB_FETCH_LAT") != NULL && msgType == TDMT_SCH_FETCH_RSP) {
    fprintf(stderr, "SPROC ts=%" PRId64 " reqId=%" PRId64 " op=%d sync=%d waits=%p\n", (int64_t)taosGetTimestampUs(),
            (int64_t)pMsg->reqId, (int32_t)pJob->opStatus.op, (int32_t)pJob->opStatus.syncReq, (void*)pJob->pFetchWaits);
  }
  SCH_RET(schProcessResponseMsg(pJob, pTask, pMsg, rspCode));

_return:
  schFreeMsgData(pMsg);
  SCH_RET(schProcessOnTaskFailure(pJob, pTask, code));
} 

int32_t schHandleCallback(void *param, SDataBuf *pMsg, int32_t rspCode) {
  int32_t                code = 0;
  SSchTaskCallbackParam *pParam = (SSchTaskCallbackParam *)param;
  SSchTask              *pTask = NULL;
  SSchJob               *pJob = NULL;

  int64_t qid = pParam->queryId;
  qDebug("QID:0x%" PRIx64 ", handle rsp msg, type:%s, handle:%p, code:%s", qid,TMSG_INFO(pMsg->msgType), pMsg->handle,
         tstrerror(rspCode));

  int32_t beginCode = schProcessOnCbBegin(&pJob, &pTask, pParam->queryId, pParam->refId, pParam->subJobId, pParam->taskId);
  if (getenv("TSDB_FETCH_LAT") != NULL) {
    fprintf(stderr, "SHCB ts=%" PRId64 " tid=%" PRId64 " type=%d rspCode=%d reqId=%" PRId64 " begin=%d\n",
            (int64_t)taosGetTimestampUs(), (int64_t)taosGetSelfPthreadId(), (int32_t)pMsg->msgType, rspCode,
            (int64_t)pMsg->reqId, beginCode);
  }
  if (beginCode != TSDB_CODE_SUCCESS) {
    if ((pMsg->msgType == TDMT_SCH_FETCH_RSP || pMsg->msgType == TDMT_SCH_MERGE_FETCH_RSP) &&
        pMsg->reqId != 0) {
      /* Execution finishing and the result stream ending are not the same event: a fetch
       * request can still be on the wire when the job reaches a final state, and its answer
       * carries the last rows. Discarding it here strands its wait forever -- every later
       * delivery queues behind it -- so resolve the wait on the done-but-alive job instead. */
      SSchJob *pFetchJob = NULL;
      (void)schAcquireJob(pParam->refId, &pFetchJob);
      if (pFetchJob != NULL && pParam->subJobId >= 0) {
        SSchJob *sub = taosArrayGetP(pFetchJob->subJobs, pParam->subJobId);
        if (sub == NULL) {
          (void)schReleaseJob(pParam->refId);
          pFetchJob = NULL;
        } else {
          pFetchJob = sub;
        }
      }
      if (pFetchJob != NULL && pFetchJob->opStatus.op == SCH_OP_FETCH && !pFetchJob->opStatus.syncReq &&
          pFetchJob->pFetchWaits != NULL) {
        code = schProcessFetchRsp(pFetchJob, NULL, pMsg->pData, rspCode, pMsg->reqId, 1);
        pMsg->pData = NULL;
        (void)schReleaseJob(pParam->refId);
        goto _return;
      }
      if (pFetchJob != NULL) {
        (void)schReleaseJob(pParam->refId);
      }
    }
    SCH_ERR_JRET(beginCode);
  }
  // A task response proves RPC accepted work, even if it arrives before the
  // send call returns. Record this before processing can complete the job.
  atomic_store_8(&pJob->execDispatched, 1);
  code = schHandleResponseMsg(pJob, pTask, pParam->seriesId, pParam->execId, pMsg, rspCode);
  pMsg->pData = NULL;

  schProcessOnCbEnd(pJob, pTask, code);

_return:

  schFreeMsgData(pMsg);
  taosMemoryFreeClear(pMsg->pEpSet);

  qTrace("QID:0x%" PRIx64 ", end to handle rsp msg, type:%s, handle:%p, code:%s", qid, TMSG_INFO(pMsg->msgType), pMsg->handle,
         tstrerror(rspCode));

  SCH_RET(code);
}

int32_t schHandleDropCallback(void *param, SDataBuf *pMsg, int32_t code) {
  SSchTaskCallbackParam *pParam = (SSchTaskCallbackParam *)param;
  qDebug("QID:0x%" PRIx64 ", SID:0x%" PRIx64 ", CID:0x%" PRIx64 ", TID:0x%" PRIx64 " SJID:%d drop task rsp received, code:0x%x", 
         pParam->queryId, pParam->seriesId, pParam->clientId, pParam->taskId, pParam->subJobId, code);
  // called if drop task rsp received code
  if (pMsg->handle == NULL) {
    qError("sch handle is NULL, may be already released and mem leak");
  } else {
    (void)rpcReleaseHandle(pMsg->handle, TAOS_CONN_CLIENT, 0); // ignore error
    pMsg->handle = NULL;
  }

  if (pMsg) {
    schFreeMsgData(pMsg);
    taosMemoryFree(pMsg->pEpSet);
  }
  return TSDB_CODE_SUCCESS;
}

int32_t schHandleNotifyCallback(void *param, SDataBuf *pMsg, int32_t code) {
  SSchTaskCallbackParam *pParam = (SSchTaskCallbackParam *)param;
  qDebug("QID:0x%" PRIx64 ", SID:0x%" PRIx64 ", CID:0x%" PRIx64 ", TID:0x%" PRIx64 " SJID:%d task notify rsp received, code:0x%x", 
         pParam->queryId, pParam->seriesId, pParam->clientId, pParam->taskId, pParam->subJobId, code);
  if (pParam && pParam->notifyType == TASK_NOTIFY_LOCAL_MERGE_FENCE) {
    SSchJob *pJob = NULL;
    int32_t beginCode = schAcquireJob(pParam->refId, &pJob);
    if (TSDB_CODE_SUCCESS == beginCode && NULL != pJob) {
      schRecordLocalMergeFenceAck(pJob, pParam->fenceGeneration, code);
      (void)schReleaseJob(pParam->refId);
    } else {
      qError("%s failed to acquire notify task, taskId:%" PRIu64 ", code:%s", __func__, pParam->taskId,
             tstrerror(beginCode));
    }
  }
  if (pMsg) {
    schFreeMsgData(pMsg);
    taosMemoryFreeClear(pMsg->pEpSet);
  }
  return code;
}


int32_t schHandleLinkBrokenCallback(void *param, SDataBuf *pMsg, int32_t code) {
  SSchCallbackParamHeader *head = (SSchCallbackParamHeader *)param;
  (void)rpcReleaseHandle(pMsg->handle, TAOS_CONN_CLIENT, 0); // ignore error
  qDebug("handle %p is broken", pMsg->handle);
  pMsg->handle = NULL;

  if (head->isHbParam) {
    taosMemoryFreeClear(pMsg->pData);
    taosMemoryFreeClear(pMsg->pEpSet);

    SSchHbCallbackParam *hbParam = (SSchHbCallbackParam *)param;
    SSchTrans            trans = {.pTrans = hbParam->pTrans, .pHandle = NULL, .pHandleId = 0};
    SCH_ERR_RET(schUpdateHbConnection(&hbParam->nodeEpId, &trans));

    SCH_ERR_RET(schBuildAndSendHbMsg(&hbParam->nodeEpId, NULL));
  } else {
    SCH_ERR_RET(schHandleCallback(param, pMsg, code));
  }

  return TSDB_CODE_SUCCESS;
}

int32_t schHandleCommitCallback(void *param, SDataBuf *pMsg, int32_t code) {
  return schHandleCallback(param, pMsg, code);
}

int32_t schHandleHbCallback(void *param, SDataBuf *pMsg, int32_t code) {
  SSchedulerHbRsp        rsp = {0};
  SSchHbCallbackParam *pParam = (SSchHbCallbackParam *)param;

  if (code) {
    qError("hb rsp error:%s", tstrerror(code));
    (void)rpcReleaseHandle(pMsg->handle, TAOS_CONN_CLIENT, 0); // ignore error
    pMsg->handle = NULL;
    SCH_ERR_JRET(code);
  }

  if (tDeserializeSSchedulerHbRsp(pMsg->pData, pMsg->len, &rsp)) {
    qError("invalid hb rsp msg, size:%d", pMsg->len);
    SCH_ERR_JRET(TSDB_CODE_QRY_INVALID_INPUT);
  }

  SSchTrans trans = {0};
  trans.pTrans = pParam->pTrans;
  trans.pHandle = pMsg->handle;
  trans.pHandleId = pMsg->handleRefId;

  SCH_ERR_JRET(schUpdateHbConnection(&rsp.epId, &trans));
  SCH_ERR_JRET(schProcessOnTaskStatusRsp(&rsp.epId, rsp.taskStatus));

_return:

  tFreeSSchedulerHbRsp(&rsp);
  taosMemoryFree(pMsg->pData);
  taosMemoryFree(pMsg->pEpSet);
  SCH_RET(code);
}

int32_t schMakeCallbackParam(SSchJob *pJob, SSchTask *pTask, int32_t msgType, bool isHb, SSchTrans *trans,
                             void **pParam) {
  SQueryNodeAddr *pAddr = NULL;

  if (!isHb) {
    SSchTaskCallbackParam *param = taosMemoryCalloc(1, sizeof(SSchTaskCallbackParam));
    if (NULL == param) {
      SCH_TASK_ELOG("calloc %d failed", (int32_t)sizeof(SSchTaskCallbackParam));
      SCH_ERR_RET(terrno);
    }

    param->queryId = pJob->queryId;
    param->seriesId = pTask->seriesId;
    param->refId = pJob->refId;
    param->clientId = SCH_CLIENT_ID(pTask);
    param->taskId = SCH_TASK_ID(pTask);
    param->subJobId = pJob->subJobId;
    param->pTrans = pJob->conn.pTrans;
    param->execId = pTask->execId;
    if (TDMT_SCH_TASK_NOTIFY == msgType) {
      param->notifyType = pTask->pendingNotifyType;
      param->fenceGeneration = pTask->pendingNotifyGeneration;
    }
    *pParam = param;

    return TSDB_CODE_SUCCESS;
  }

  if (TDMT_SCH_LINK_BROKEN == msgType) {
    SSchHbCallbackParam *param = taosMemoryCalloc(1, sizeof(SSchHbCallbackParam));
    if (NULL == param) {
      SCH_TASK_ELOG("calloc %d failed", (int32_t)sizeof(SSchHbCallbackParam));
      SCH_ERR_RET(terrno);
    }

    param->head.isHbParam = true;

    int32_t code = schGetTaskCurrentNodeAddr(pTask, pJob, &pAddr);
    if (code != TSDB_CODE_SUCCESS) {
      taosMemoryFree(param);
      SCH_ERR_RET(code);
    }

    param->nodeEpId.nodeId = pAddr->nodeId;
    SEp *pEp = SCH_GET_CUR_EP(pAddr);
    tstrncpy(param->nodeEpId.ep.fqdn, pEp->fqdn, sizeof(param->nodeEpId.ep.fqdn));
    param->nodeEpId.ep.port = pEp->port;
    param->pTrans = trans->pTrans;
    *pParam = param;

    return TSDB_CODE_SUCCESS;
  }

  // hb msg
  SSchHbCallbackParam *param = taosMemoryCalloc(1, sizeof(SSchHbCallbackParam));
  if (NULL == param) {
    qError("calloc SSchTaskCallbackParam failed");
    SCH_ERR_RET(terrno);
  }

  param->head.isHbParam = true;
  param->pTrans = trans->pTrans;
  *pParam = param;

  return TSDB_CODE_SUCCESS;
}

int32_t schGenerateCallBackInfo(SSchJob *pJob, SSchTask *pTask, void *msg, uint32_t msgSize, int32_t msgType,
                                SSchTrans *trans, bool isHb, SMsgSendInfo **pMsgSendInfo) {
  int32_t       code = 0;
  SMsgSendInfo *msgSendInfo = taosMemoryCalloc(1, sizeof(SMsgSendInfo));
  if (NULL == msgSendInfo) {
    qError("calloc SMsgSendInfo size %d failed", (int32_t)sizeof(SMsgSendInfo));
    SCH_ERR_JRET(terrno);
  }

  msgSendInfo->paramFreeFp = taosAutoMemoryFree;
  SCH_ERR_JRET(schMakeCallbackParam(pJob, pTask, msgType, isHb, trans, &msgSendInfo->param));

  SCH_ERR_JRET(schGetCallbackFp(msgType, &msgSendInfo->fp));

  if (pJob) {
    msgSendInfo->requestId = pJob->conn.requestId;
    msgSendInfo->requestObjRefId = pJob->conn.requestObjRefId;
  } else {
    SCH_ERR_JRET(taosGetSystemUUIDU64(&msgSendInfo->requestId));
  }

  qDebug("ahandle %p allocated, QID:0x%" PRIx64, msgSendInfo, msgSendInfo->requestId);

  if (TDMT_SCH_LINK_BROKEN != msgType) {
    msgSendInfo->msgInfo.pData = msg;
    msgSendInfo->msgInfo.len = msgSize;
    msgSendInfo->msgInfo.handle = trans->pHandle;
    msgSendInfo->msgType = msgType;
  }

  *pMsgSendInfo = msgSendInfo;

  return TSDB_CODE_SUCCESS;

_return:

  if (msgSendInfo) {
    destroySendMsgInfo(msgSendInfo);
  }

  taosMemoryFree(msg);

  SCH_RET(code);
}

int32_t schGetCallbackFp(int32_t msgType, __async_send_cb_fn_t *fp) {
  switch (msgType) {
    case TDMT_VND_CREATE_TABLE:
    case TDMT_VND_DROP_TABLE:
    case TDMT_VND_ALTER_TABLE:
    case TDMT_VND_SUBMIT:
    case TDMT_SCH_QUERY:
    case TDMT_SCH_MERGE_QUERY:
    case TDMT_SCH_CQ_QUERY:
    case TDMT_VND_DELETE:
    case TDMT_SCH_EXPLAIN:
    case TDMT_SCH_FETCH:
    case TDMT_SCH_MERGE_FETCH:
    case TDMT_SCH_CQ_FETCH:
    case TDMT_VND_TXN_COMMIT:
    case TDMT_VND_TXN_ROLLBACK:
      *fp = schHandleCallback;
      break;
    case TDMT_SCH_DROP_TASK:
      *fp = schHandleDropCallback;
      break;
    case TDMT_SCH_TASK_NOTIFY:
      *fp = schHandleNotifyCallback;
      break;
    case TDMT_SCH_QUERY_HEARTBEAT:
      *fp = schHandleHbCallback;
      break;
    case TDMT_VND_COMMIT:
      *fp = schHandleCommitCallback;
      break;
    case TDMT_SCH_LINK_BROKEN:
      *fp = schHandleLinkBrokenCallback;
      break;
    default:
      qError("unknown msg type for callback, msgType:%d", msgType);
      SCH_ERR_RET(TSDB_CODE_APP_ERROR);
  }

  return TSDB_CODE_SUCCESS;
}

/*
int32_t schMakeHbCallbackParam(SSchJob *pJob, SSchTask *pTask, void **pParam) {
  SSchHbCallbackParam *param = taosMemoryCalloc(1, sizeof(SSchHbCallbackParam));
  if (NULL == param) {
    SCH_TASK_ELOG("calloc %d failed", (int32_t)sizeof(SSchHbCallbackParam));
    SCH_ERR_RET(TSDB_CODE_OUT_OF_MEMORY);
  }

  param->head.isHbParam = true;

  SQueryNodeAddr *addr = taosArrayGet(pTask->candidateAddrs, pTask->candidateIdx);

  param->nodeEpId.nodeId = addr->nodeId;
  SEp* pEp = SCH_GET_CUR_EP(addr);
  tstrncpy(param->nodeEpId.ep.fqdn, pEp->fqdn, sizeof(param->nodeEpId.ep.fqdn));
  param->nodeEpId.ep.port = pEp->port;
  param->pTrans = pJob->pTrans;

  *pParam = param;

  return TSDB_CODE_SUCCESS;
}
*/

int32_t schCloneHbRpcCtx(SRpcCtx *pSrc, SRpcCtx *pDst) {
  int32_t code = 0;
  TAOS_MEMCPY(pDst, pSrc, sizeof(SRpcCtx));
  pDst->brokenVal.val = NULL;
  pDst->args = NULL;

  SCH_ERR_RET(schCloneSMsgSendInfo(pSrc->brokenVal.val, &pDst->brokenVal.val));

  pDst->args = taosHashInit(1, taosGetDefaultHashFunction(TSDB_DATA_TYPE_INT), false, HASH_ENTRY_LOCK);
  if (NULL == pDst->args) {
    qError("taosHashInit %d RpcCtx failed", 1);
    SCH_ERR_JRET(terrno);
  }

  SRpcCtxVal dst = {0};
  void      *pIter = taosHashIterate(pSrc->args, NULL);
  while (pIter) {
    SRpcCtxVal *pVal = (SRpcCtxVal *)pIter;
    int32_t    *msgType = taosHashGetKey(pIter, NULL);

    dst = *pVal;
    dst.val = NULL;

    SCH_ERR_JRET(schCloneSMsgSendInfo(pVal->val, &dst.val));

    if (taosHashPut(pDst->args, msgType, sizeof(*msgType), &dst, sizeof(dst))) {
      qError("taosHashPut msg %d to rpcCtx failed", *msgType);
      (*pSrc->freeFunc)(dst.val);
      SCH_ERR_JRET(TSDB_CODE_OUT_OF_MEMORY);
    }

    pIter = taosHashIterate(pSrc->args, pIter);
  }

  return TSDB_CODE_SUCCESS;

_return:

  schFreeRpcCtx(pDst);
  SCH_RET(code);
}

int32_t schMakeHbRpcCtx(SSchJob *pJob, SSchTask *pTask, SRpcCtx *pCtx) {
  int32_t              code = 0;
  SSchHbCallbackParam *param = NULL;
  SMsgSendInfo        *pMsgSendInfo = NULL;
  SQueryNodeAddr      *pAddr = NULL;
  SQueryNodeEpId       epId = {0};
  int32_t              msgType = TDMT_SCH_QUERY_HEARTBEAT_RSP;

  code = schGetTaskCurrentNodeAddr(pTask, pJob, &pAddr);
  if (code != TSDB_CODE_SUCCESS) {
    SCH_ERR_JRET(code);
  }

  epId.nodeId = pAddr->nodeId;
  TAOS_MEMCPY(&epId.ep, SCH_GET_CUR_EP(pAddr), sizeof(SEp));

  pCtx->args = taosHashInit(1, taosGetDefaultHashFunction(TSDB_DATA_TYPE_INT), false, HASH_ENTRY_LOCK);
  if (NULL == pCtx->args) {
    SCH_TASK_ELOG("taosHashInit %d RpcCtx failed", 1);
    SCH_ERR_RET(terrno);
  }

  pMsgSendInfo = taosMemoryCalloc(1, sizeof(SMsgSendInfo));
  if (NULL == pMsgSendInfo) {
    SCH_TASK_ELOG("calloc %d failed", (int32_t)sizeof(SMsgSendInfo));
    SCH_ERR_JRET(terrno);
  }

  param = taosMemoryCalloc(1, sizeof(SSchHbCallbackParam));
  if (NULL == param) {
    SCH_TASK_ELOG("calloc %d failed", (int32_t)sizeof(SSchHbCallbackParam));
    SCH_ERR_JRET(terrno);
  }

  __async_send_cb_fn_t fp = NULL;
  SCH_ERR_JRET(schGetCallbackFp(TDMT_SCH_QUERY_HEARTBEAT, &fp));

  param->head.isHbParam = true;
  param->nodeEpId = epId;
  param->pTrans = pJob->conn.pTrans;

  pMsgSendInfo->param = param;
  pMsgSendInfo->paramFreeFp = taosAutoMemoryFree;
  pMsgSendInfo->fp = fp;

  SRpcCtxVal ctxVal = {.val = pMsgSendInfo, .clone = schCloneSMsgSendInfo};
  if (taosHashPut(pCtx->args, &msgType, sizeof(msgType), &ctxVal, sizeof(ctxVal))) {
    SCH_TASK_ELOG("taosHashPut msg %d to rpcCtx failed", msgType);
    SCH_ERR_JRET(TSDB_CODE_OUT_OF_MEMORY);
  }

  SCH_ERR_JRET(schMakeBrokenLinkVal(pJob, pTask, &pCtx->brokenVal, true));
  pCtx->freeFunc = schFreeRpcCtxVal;

  return TSDB_CODE_SUCCESS;

_return:

  taosHashCleanup(pCtx->args);
  taosMemoryFreeClear(param);
  taosMemoryFreeClear(pMsgSendInfo);

  SCH_RET(code);
}

int32_t schMakeBrokenLinkVal(SSchJob *pJob, SSchTask *pTask, SRpcBrokenlinkVal *brokenVal, bool isHb) {
  int32_t       code = 0;
  int32_t       msgType = TDMT_SCH_LINK_BROKEN;
  SSchTrans     trans = {.pTrans = pJob->conn.pTrans};
  SMsgSendInfo *pMsgSendInfo = NULL;
  SCH_ERR_JRET(schGenerateCallBackInfo(pJob, pTask, NULL, 0, msgType, &trans, isHb, &pMsgSendInfo));

  brokenVal->msgType = msgType;
  brokenVal->val = pMsgSendInfo;
  brokenVal->clone = schCloneSMsgSendInfo;

  return TSDB_CODE_SUCCESS;

_return:

  taosMemoryFreeClear(pMsgSendInfo->param);
  taosMemoryFreeClear(pMsgSendInfo);

  SCH_RET(code);
}

int32_t schMakeQueryRpcCtx(SSchJob *pJob, SSchTask *pTask, SRpcCtx *pCtx) {
  int32_t       code = 0;
  SMsgSendInfo *pExplainMsgSendInfo = NULL;

  pCtx->args = taosHashInit(1, taosGetDefaultHashFunction(TSDB_DATA_TYPE_INT), false, HASH_ENTRY_LOCK);
  if (NULL == pCtx->args) {
    SCH_TASK_ELOG("taosHashInit %d RpcCtx failed", 1);
    SCH_ERR_RET(terrno);
  }

  SSchTrans trans = {.pTrans = pJob->conn.pTrans, .pHandle = SCH_GET_TASK_HANDLE(pTask)};
  SCH_ERR_JRET(schGenerateCallBackInfo(pJob, pTask, NULL, 0, TDMT_SCH_EXPLAIN, &trans, false, &pExplainMsgSendInfo));

  int32_t    msgType = TDMT_SCH_EXPLAIN_RSP;
  SRpcCtxVal ctxVal = {.val = pExplainMsgSendInfo, .clone = schCloneSMsgSendInfo};
  if (taosHashPut(pCtx->args, &msgType, sizeof(msgType), &ctxVal, sizeof(ctxVal))) {
    SCH_TASK_ELOG("taosHashPut msg %d to rpcCtx failed", msgType);
    SCH_ERR_JRET(TSDB_CODE_OUT_OF_MEMORY);
  }

  SCH_ERR_JRET(schMakeBrokenLinkVal(pJob, pTask, &pCtx->brokenVal, false));
  pCtx->freeFunc = schFreeRpcCtxVal;

  return TSDB_CODE_SUCCESS;

_return:

  taosHashCleanup(pCtx->args);

  if (pExplainMsgSendInfo) {
    taosMemoryFreeClear(pExplainMsgSendInfo->param);
    taosMemoryFreeClear(pExplainMsgSendInfo);
  }

  SCH_RET(code);
}

int32_t schCloneCallbackParam(SSchCallbackParamHeader *pSrc, SSchCallbackParamHeader **pDst) {
  if (pSrc->isHbParam) {
    SSchHbCallbackParam *dst = taosMemoryMalloc(sizeof(SSchHbCallbackParam));
    if (NULL == dst) {
      qError("malloc SSchHbCallbackParam failed");
      SCH_ERR_RET(terrno);
    }

    TAOS_MEMCPY(dst, pSrc, sizeof(*dst));
    *pDst = (SSchCallbackParamHeader *)dst;

    return TSDB_CODE_SUCCESS;
  }

  SSchTaskCallbackParam *dst = taosMemoryMalloc(sizeof(SSchTaskCallbackParam));
  if (NULL == dst) {
    qError("malloc SSchTaskCallbackParam failed");
    SCH_ERR_RET(terrno);
  }

  TAOS_MEMCPY(dst, pSrc, sizeof(*dst));
  *pDst = (SSchCallbackParamHeader *)dst;

  return TSDB_CODE_SUCCESS;
}

int32_t schCloneSMsgSendInfo(void *src, void **dst) {
  SMsgSendInfo *pSrc = src;
  int32_t       code = 0;
  SMsgSendInfo *pDst = taosMemoryCalloc(1, sizeof(*pSrc));
  if (NULL == pDst) {
    qError("malloc SMsgSendInfo for rpcCtx failed, len:%d", (int32_t)sizeof(*pSrc));
    SCH_ERR_RET(terrno);
  }

  TAOS_MEMCPY(pDst, pSrc, sizeof(*pSrc));
  pDst->param = NULL;

  SCH_ERR_JRET(schCloneCallbackParam(pSrc->param, (SSchCallbackParamHeader **)&pDst->param));
  pDst->paramFreeFp = taosAutoMemoryFree;

  *dst = pDst;

  return TSDB_CODE_SUCCESS;

_return:

  taosMemoryFreeClear(pDst);
  SCH_RET(code);
}

int32_t schUpdateSendTargetInfo(SMsgSendInfo *pMsgSendInfo, SQueryNodeAddr *addr, SSchTask *pTask) {
  if (NULL == pTask || addr->nodeId < MNODE_HANDLE) {
    return TSDB_CODE_SUCCESS;
  }

  if (addr->nodeId == MNODE_HANDLE) {
    pMsgSendInfo->target.type = TARGET_TYPE_MNODE;
  } else {
    pMsgSendInfo->target.type = TARGET_TYPE_VNODE;
    pMsgSendInfo->target.vgId = addr->nodeId;
    pMsgSendInfo->target.dbFName = taosStrdup(pTask->plan->dbFName);
    if (NULL == pMsgSendInfo->target.dbFName) {
      return terrno;
    }
  }

  return TSDB_CODE_SUCCESS;
}

int32_t schAsyncSendMsg(SSchJob *pJob, SSchTask *pTask, SSchTrans *trans, SQueryNodeAddr *addr, int32_t msgType,
                        void *msg, uint32_t msgSize, bool persistHandle, SRpcCtx *ctx) {
  int32_t code = 0;
  SEpSet *epSet = &addr->epSet;

  SMsgSendInfo *pMsgSendInfo = NULL;
  bool          isHb = (TDMT_SCH_QUERY_HEARTBEAT == msgType);
  SCH_ERR_JRET(schGenerateCallBackInfo(pJob, pTask, msg, msgSize, msgType, trans, isHb, &pMsgSendInfo));
  SCH_ERR_JRET(schUpdateSendTargetInfo(pMsgSendInfo, addr, pTask));

  if (isHb && persistHandle && trans->pHandle == 0) {
    int64_t refId = 0;
    code = rpcAllocHandle(&refId); 
    if (code != 0) {
      SCH_TASK_ELOG("rpcAllocHandle failed, code:%x", code);
      SCH_ERR_JRET(code);
    }
    trans->pHandle = (void *)refId;
    pMsgSendInfo->msgInfo.handle =trans->pHandle;
  } 

  if (pJob && pTask) {
    SCH_TASK_DLOG("start to send %s msg to node[%d,%s,%d], pTrans:%p, pHandle:%p", TMSG_INFO(msgType), addr->nodeId,
           epSet->eps[epSet->inUse].fqdn, epSet->eps[epSet->inUse].port, trans->pTrans, trans->pHandle);
  } else {
    qDebug("start to send %s msg to node[%d,%s,%d], pTrans:%p, pHandle:%p", TMSG_INFO(msgType), addr->nodeId,
           epSet->eps[epSet->inUse].fqdn, epSet->eps[epSet->inUse].port, trans->pTrans, trans->pHandle);
  }
  
  if (pTask) {
    pTask->lastMsgType = msgType;
  }

  if (pJob != NULL && (msgType == TDMT_SCH_FETCH || msgType == TDMT_SCH_MERGE_FETCH)) {
    /* The message id travels in the trace header and is echoed by the server, so this is how a
     * later response finds the wait whose request it answers even if it arrives on another
     * connection. It is recorded before the send: the response may come back before this call
     * returns, and the callback owns pMsgSendInfo from the moment it is handed over. */
    int64_t reqId = tGenIdPI64();
    pMsgSendInfo->msgInfo.reqId = reqId;
    /* A plain scan promises no result order, so its fetches ride the work threads round-robin and
     * the window stays busy; the answer is matched back by reqId and the block order follows the
     * arrival order at the qworker. A unit that owes the client an ordered stream (an ORDER BY,
     * an absorbed sort, a merge, an aggregate, ...) keeps every fetch of the stream on the
     * connection of its query handle, because that is the only thing that preserves issue order
     * end to end today. */
    pMsgSendInfo->msgInfo.spreadThread = pJob->attr.keepResultOrder ? 0 : 1;
    schAssignFetchReqId(pJob, reqId);
    if (getenv("TSDB_FETCH_LAT") != NULL) {
      fprintf(stderr, "FSND ts=%lld tid=%lld job=%ld reqId=%lld\n", (long long)taosGetTimestampUs(),
              (long long)taosGetSelfPthreadId(), (long)pJob->refId, (long long)reqId);
    }
  }

  code = asyncSendMsgToServerExt(trans->pTrans, epSet, NULL, pMsgSendInfo, persistHandle, ctx);
  pMsgSendInfo = NULL;
  if (code) {
    SCH_ERR_JRET(code);
  }

  // Synchronous failures in qcom or transport have not accepted this task.
  // The callback also marks dispatch, covering completion before this return.
  if (pJob != NULL && pTask != NULL && pTask->plan != NULL &&
      (msgType == pTask->plan->msgType || msgType == TDMT_SCH_CQ_QUERY ||
       msgType == TDMT_SCH_CQ_FETCH)) {
    atomic_store_8(&pJob->execDispatched, 1);
  }

  if (pJob) {
    SCH_TASK_TLOG("request was sent, type:%d, %s, payloadBytes:%u", msgType, TMSG_INFO(msgType), msgSize);
  } else {
    qTrace("req msg sent, type:%d, %s", msgType, TMSG_INFO(msgType));
  }
  return TSDB_CODE_SUCCESS;

_return:

  if (pJob) {
    SCH_TASK_ELOG("fail to send msg, type:%d, %s, error:%s", msgType, TMSG_INFO(msgType), tstrerror(code));
  } else {
    qError("fail to send msg, type:%d, %s, error:%s", msgType, TMSG_INFO(msgType), tstrerror(code));
  }

  if (pMsgSendInfo) {
    destroySendMsgInfo(pMsgSendInfo);
  }

  SCH_RET(code);
}

int32_t schBuildAndSendHbMsg(SQueryNodeEpId *nodeEpId, SArray *taskAction) {
  SSchedulerHbReq req = {0};
  int32_t         code = 0;
  SRpcCtx         rpcCtx = {0};
  SSchTrans       trans = {0};
  int32_t         msgType = TDMT_SCH_QUERY_HEARTBEAT;

  req.header.vgId = nodeEpId->nodeId;
  req.clientId = schMgmt.clientId;
  TAOS_MEMCPY(&req.epId, nodeEpId, sizeof(SQueryNodeEpId));

  SCH_LOCK(SCH_READ, &schMgmt.hbLock);
  SSchHbTrans *hb = taosHashGet(schMgmt.hbConnections, nodeEpId, sizeof(SQueryNodeEpId));
  if (NULL == hb) {
    SCH_UNLOCK(SCH_READ, &schMgmt.hbLock);
    qError("hb connection no longer exist, nodeId:%d, fqdn:%s, port:%d", nodeEpId->nodeId, nodeEpId->ep.fqdn,
           nodeEpId->ep.port);
    return TSDB_CODE_SUCCESS;
  }

  SCH_LOCK(SCH_WRITE, &hb->lock);
  code = schCloneHbRpcCtx(&hb->rpcCtx, &rpcCtx);
  TAOS_MEMCPY(&trans, &hb->trans, sizeof(trans));
  if (NULL == hb->trans.pTrans) {
    qError("NULL pTrans got from hbConnections for epId:%d", nodeEpId->nodeId);
  }
  SCH_UNLOCK(SCH_WRITE, &hb->lock);
  SCH_UNLOCK(SCH_READ, &schMgmt.hbLock);

  SCH_ERR_RET(code);

  int32_t msgSize = tSerializeSSchedulerHbReq(NULL, 0, &req);
  if (msgSize < 0) {
    qError("tSerializeSSchedulerHbReq hbReq failed, size:%d", msgSize);
    SCH_ERR_JRET(TSDB_CODE_OUT_OF_MEMORY);
  }
  void *msg = taosMemoryCalloc(1, msgSize);
  if (NULL == msg) {
    qError("calloc hb req %d failed", msgSize);
    SCH_ERR_JRET(terrno);
  }

  if (tSerializeSSchedulerHbReq(msg, msgSize, &req) < 0) {
    qError("tSerializeSSchedulerHbReq hbReq failed, size:%d", msgSize);
    SCH_ERR_JRET(TSDB_CODE_OUT_OF_MEMORY);
  }

  int64_t        transporterId = 0;
  SQueryNodeAddr addr = {.nodeId = nodeEpId->nodeId};
  addr.epSet.inUse = 0;
  addr.epSet.numOfEps = 1;
  TAOS_MEMCPY(&addr.epSet.eps[0], &nodeEpId->ep, sizeof(nodeEpId->ep));

  code = schAsyncSendMsg(NULL, NULL, &trans, &addr, msgType, msg, msgSize, true, &rpcCtx);
  msg = NULL;
  SCH_ERR_JRET(code);

  return TSDB_CODE_SUCCESS;

_return:

  taosMemoryFreeClear(msg);
  schFreeRpcCtx(&rpcCtx);
  SCH_RET(code);
}

int32_t schBuildSubJobEndpoints(SSchTask *pTask, SArray** ppRes, SSchJob* pTarget) {
  *ppRes = NULL;
  int32_t code = TSDB_CODE_SUCCESS;
  SSchJob* pJob = pTarget;
  SDownstreamSourceNode* pSource = NULL;
  
  if (SCH_IS_PARENT_JOB(pTarget) && !SCH_JOB_GOT_SUB_JOBS(pTarget)) {
    const SArray* pExternal = pTarget->pExternalSubquerySources;
    if (0 == taosArrayGetSize(pExternal)) {
      SCH_TASK_DLOG("task query without subEndPoints, pJob:%p", pTarget);
      return TSDB_CODE_SUCCESS;
    }
    *ppRes = taosArrayInit(taosArrayGetSize(pExternal), POINTER_BYTES);
    if (NULL == *ppRes) {
      SCH_ERR_RET(terrno);
    }
    for (int32_t i = 0; i < taosArrayGetSize(pExternal); ++i) {
      const SNode* pNode = taosArrayGetP(pExternal, i);
      if (NULL == pNode || QUERY_NODE_DOWNSTREAM_SOURCE != nodeType(pNode)) {
        SCH_ERR_JRET(TSDB_CODE_QRY_INVALID_CORRELATION_NODE);
      }
      SCH_ERR_JRET(nodesCloneNode(pNode, (SNode**)&pSource));
      if (NULL == taosArrayPush(*ppRes, &pSource)) {
        nodesDestroyNode((SNode*)pSource);
        pSource = NULL;
        SCH_ERR_JRET(terrno);
      }
      pSource = NULL;
    }
    return TSDB_CODE_SUCCESS;
  }
  
  int32_t subJobNum = SCH_IS_PARENT_JOB(pTarget) ? pTarget->subJobs->size : pTarget->subJobId;
  SSchJob* pParent = SCH_IS_PARENT_JOB(pTarget) ? pTarget : (SSchJob*)pTarget->parent;

  SArray* deps = pParent->concurrentSubJobs ? pTarget->pDag->pSubqueryDeps : NULL;
  if (pTarget->earlyMainTasks && pTask && pTask->plan->subqueryDepsKnown) {
    deps = pTask->plan->pSubqueryDeps;
    if (0 == taosArrayGetSize(deps)) return TSDB_CODE_SUCCESS;
  }
  if (subJobNum > 0) {
    *ppRes = taosArrayInit(subJobNum, POINTER_BYTES);
    if (NULL == *ppRes) {
      SCH_ERR_RET(terrno);
    }
  }
  
  for (int32_t i = 0; i < subJobNum; ++i) {
    SCH_ERR_JRET(nodesMakeNode(QUERY_NODE_DOWNSTREAM_SOURCE, (SNode**)&pSource));
    // Correlated requests carry a producer ID for every wire slot. An unused
    // slot still has fetchMsgType == 0 and cannot be fetched by the executor.
    if (pTarget->correlation.rootExecutionId) pSource->producerQueryId = pTarget->queryId;
    if (NULL == taosArrayPush(*ppRes, &pSource)) SCH_ERR_JRET(terrno);
    pSource = NULL;
  }

  // Keep wire slots in global index order even when the plan lists dependencies out of order.
  int32_t required = pParent->concurrentSubJobs ? (int32_t)taosArrayGetSize(deps) : subJobNum;
  for (int32_t j = 0; j < required; ++j) {
    int32_t i = deps ? *(int32_t*)taosArrayGet(deps, j) : j;
    SDownstreamSourceNode* endpoint = taosArrayGetP(*ppRes, i);
    if (NULL == endpoint) SCH_ERR_JRET(TSDB_CODE_PLAN_INTERNAL_ERROR);
    SCH_LOCK(SCH_READ, &pParent->subJobLock);
    pJob = taosArrayGetP(pParent->subJobs, i);
    if (NULL == pJob || NULL == pJob->fetchTask ||
        (pParent->concurrentSubJobs && !pJob->resultReady)) {
      SCH_UNLOCK(SCH_READ, &pParent->subJobLock);
      SCH_JOB_ELOG("no fetchTask set in job, pJob:%p, fetchTask:%p", pJob, pJob ? pJob->fetchTask : NULL);
      SCH_ERR_JRET(TSDB_CODE_SCH_INTERNAL_ERROR);
    }

    memcpy(&endpoint->addr, &pJob->resNode, sizeof(endpoint->addr));
    endpoint->clientId = pJob->fetchTask->clientId;
    endpoint->producerQueryId = pJob->queryId;
    endpoint->taskId = pJob->fetchTask->taskId;
    endpoint->sId = pJob->fetchTask->seriesId;
    endpoint->execId = pJob->fetchTask->execId;
    endpoint->fetchMsgType = SCH_FETCH_MSG_TYPE(pJob, pJob->fetchTask);
    endpoint->localExec = pJob->attr.localExec;
    // Shard routing and range pushdown are assigned by the parallel-execution
    // layer when it rewrites the endpoints; a freshly built subjob endpoint
    // carries no shard, route, or range filter yet.
    endpoint->outputShardId = 0;
    endpoint->outputShardVersion = 0;
    endpoint->routeId = 0;
    endpoint->routeVersion = 0;
    endpoint->sourceRange.type = PARA_EXEC_NONE;
    endpoint->allowFollowerRead = schTaskAllowFollowerRead(pJob, pJob->fetchTask);
    endpoint->cqMode = pJob->cqMode;
    endpoint->cqVersion = pJob->cqVersion;
    endpoint->cqFetchRole = CQ_FETCH_ROLE_EXCHANGE;
    endpoint->cqStartupId = pJob->fetchTask->cqStartupId;
    SCH_UNLOCK(SCH_READ, &pParent->subJobLock);
  }

  pJob = pTarget;
  SCH_TASK_DLOG("task query with %d subEndPoints", subJobNum);

_return:

  nodesDestroyNode((SNode*)pSource);
  if (code) {
    taosArrayDestroyP(*ppRes, (FDelete)nodesDestroyNode);
    *ppRes = NULL;
  }
  
  return code;
}

int32_t schBuildAndSendMsg(SSchJob *pJob, SSchTask *pTask, SQueryNodeAddr *addr, int32_t msgType, void* param) {
  int32_t  msgSize = 0;
  void    *msg = NULL;
  int32_t  code = 0;
  bool     isCandidateAddr = false;
  bool     persistHandle = false;
  SRpcCtx  rpcCtx = {0};

  if (NULL == addr) {
    code = schGetTaskCurrentNodeAddr(pTask, pJob, &addr);
    if (code != TSDB_CODE_SUCCESS) {
      SCH_ERR_JRET(code);
    }
    
    isCandidateAddr = true;
    SCH_TASK_TLOG("target candidateIdx %d, epInUse %d/%d", pTask->candidateIdx, addr->epSet.inUse,
                  addr->epSet.numOfEps);
  }

  switch (msgType) {
    case TDMT_VND_CREATE_TABLE:
    case TDMT_VND_DROP_TABLE:
    case TDMT_VND_ALTER_TABLE:
    case TDMT_VND_SUBMIT:
    case TDMT_VND_COMMIT:
    case TDMT_VND_TXN_COMMIT:
    case TDMT_VND_TXN_ROLLBACK: {
      msgSize = pTask->msgLen;
      msg = pTask->msg;
      pTask->msg = NULL;
      break;
    }

    case TDMT_VND_DELETE: {
      SVDeleteReq req = {0};
      req.header.vgId = addr->nodeId;
      req.sId = pTask->seriesId;
      req.queryId = pJob->queryId;
      req.clientId = pTask->clientId;
      req.taskId = pTask->taskId;
      req.phyLen = pTask->msgLen;
      req.sqlLen = strlen(pJob->sql);
      req.sql = (char *)pJob->sql;
      req.msg = pTask->msg;
      req.source       = pJob->source;
      req.secureDelete = pJob->secureDelete;
      msgSize = tSerializeSVDeleteReq(NULL, 0, &req);
      if (msgSize < 0) {
        SCH_TASK_ELOG("tSerializeSVDeleteReq failed, code:%x", terrno);
        SCH_ERR_JRET(terrno);
      }
      msg = taosMemoryCalloc(1, msgSize);
      if (NULL == msg) {
        SCH_TASK_ELOG("calloc %d failed", msgSize);
        SCH_ERR_JRET(terrno);
      }

      msgSize = tSerializeSVDeleteReq(msg, msgSize, &req);
      if (msgSize < 0) {
        SCH_TASK_ELOG("tSerializeSVDeleteReq second failed, code:%x", terrno);
        SCH_ERR_JRET(terrno);
      }
      break;
    }
    case TDMT_SCH_QUERY:
    case TDMT_SCH_MERGE_QUERY:
    case TDMT_SCH_CQ_QUERY: {
      int32_t originalMsgType = msgType == TDMT_SCH_CQ_QUERY ? pTask->plan->msgType : msgType;
      int32_t newPhase =
          (TDMT_SCH_QUERY == originalMsgType) ? QUERY_PHASE_EXEC_DATA_QUERY : QUERY_PHASE_EXEC_MERGE_QUERY;
      // CAS on the sampled value so a concurrent path that already finished the
      // job (DONE), promoted a parent to waiting_children, or entered the fetch
      // stage is not overwritten. The sample and the CAS are not atomic
      // together: if another path moves the phase in between (e.g. to fetch),
      // the CAS fails on purpose and the newer phase is kept.
      //
      // The guard is main-phase based so every fetch sub-phase is covered, not
      // just the coarse FETCH value: re-stamping EXEC_DATA_QUERY/EXEC_MERGE_QUERY
      // over FETCH_IN_PROGRESS/FETCH_RETURNED would move a query backwards, and
      // schLaunchJobImpl() applies the same monotonicity rule.
      //
      // EXEC_WAITING_CHILDREN has two meanings and only one of them may block
      // this update:
      //  - A parent job waiting for its subjobs. That coarse marker is set by
      //    schPromoteParentForSubJobs() and must survive while subjobs run.
      //  - A multi-level plan whose child task finished before its parent task
      //    was launched (schProcessOnTaskSuccess). Reaching this code means the
      //    parent task message is being sent now, so the job is executing
      //    rather than waiting: the real data/merge sub-phase must be stamped,
      //    otherwise show queries keeps reporting execute/waiting until fetch.
      int32_t curPhase = SCH_GET_JOB_PHASE(pJob);
      bool waitingSubJobs = !pJob->earlyMainTasks && curPhase == QUERY_PHASE_EXEC_WAITING_CHILDREN && SCH_JOB_GOT_SUB_JOBS(pJob) &&
                            !SCH_SUB_JOBS_EXEC_FINISHED(pJob, atomic_load_32(&pJob->subJobDoneNum));
      if (curPhase != newPhase && !waitingSubJobs && schGetMainPhase(curPhase) <= QUERY_PHASE_EXECUTE) {
        if (!schCasJobPhase(pJob, curPhase, newPhase, false)) {
          SCH_JOB_DLOG("exec phase stamp skipped, phase %d changed concurrently", curPhase);
        }
      }
      // Subjobs are not registered in jobRef. Promote the parent only now,
      // when a subjob query message is actually dispatched, so the parent
      // reports execute while the subjob runs; queued-but-not-started tasks
      // keep it in the schedule phase.
      if (pJob->parent != NULL) {
        schPromoteParentForSubJobs(pJob->parent);
      }

      SCH_ERR_RET(schMakeQueryRpcCtx(pJob, pTask, &rpcCtx));

      SSubQueryMsg qMsg = {0};
      qMsg.header.vgId = addr->nodeId;
      qMsg.header.contLen = 0;
      qMsg.sId = pTask->seriesId;
      qMsg.queryId = pJob->queryId;
      qMsg.clientId = pTask->clientId;
      qMsg.taskId = pTask->taskId;
      qMsg.refId = pJob->refId;
      qMsg.execId = pTask->execId;
      qMsg.msgMask = (pTask->plan->showRewrite) ? QUERY_MSG_MASK_SHOW_REWRITE() : 0;
      qMsg.msgMask |= (pTask->plan->isView) ? QUERY_MSG_MASK_VIEW() : 0;
      qMsg.msgMask |= (pTask->plan->isAudit) ? QUERY_MSG_MASK_AUDIT() : 0;
      qMsg.msgMask |= (!SCH_IS_PARENT_JOB(pJob) && SCH_IS_ROOT_TASK(pTask)) ? QUERY_MSG_MASK_SUBQUERY() : 0;
      qMsg.subQType = (!SCH_IS_PARENT_JOB(pJob) && SCH_IS_ROOT_TASK(pTask)) ? pJob->pDag->subQType
                                                                           : schExchangeChildPreprocType(pJob, pTask);
      qMsg.taskType = (pJob->attr.type == JOB_TYPE_HQUERY)? TASK_TYPE_HQUERY:TASK_TYPE_QUERY;
      qMsg.explain = SCH_IS_EXPLAIN_JOB(pJob);
      qMsg.needFetch = SCH_TASK_NEED_FETCH(pTask);
      qMsg.sqlLen = pJob->sql ? strlen(pJob->sql) : 0;
      qMsg.sql = pJob->sql;
      qMsg.msgLen = pTask->msgLen;
      qMsg.msg = pTask->msg;
      qMsg.txnId = pJob->txnId;
      qMsg.fetchWindow = pJob->fetchWindow > 1 ? pJob->fetchWindow : 0;
      qMsg.correlation = pJob->correlation;
      qMsg.pCorrelationParamDefs = pJob->pCorrelationParamDefs;
      qMsg.pCorrelationParamValues = pJob->pCorrelationParamValues;
      qMsg.pCorrelationTemplates = pJob->pCorrelationTemplates;
      qMsg.correlationTemplatesLen = pJob->correlationTemplatesLen;
      qMsg.pCorrelationTimeInit = pJob->pCorrelationTimeInit;
      qMsg.correlationTimeInitLen = pJob->correlationTimeInitLen;
      qMsg.pCorrelationNodeList = NULL != pJob->pCorrelationTemplates ? pJob->nodeList : NULL;
      qMsg.paraOutputShardsCapable = true;
      qMsg.paraPreprocessEnabled = pTask->plan->para.enabled;
      qMsg.allowFollowerRead = schTaskAllowFollowerRead(pJob, pTask);
      if (msgType == TDMT_SCH_CQ_QUERY) {
        qMsg.cqMode = CQ_QUERY_MODE_DISPATCH;
        qMsg.cqVersion = pJob->cqVersion;
        qMsg.cqStartupId = pTask->cqStartupId;
        qMsg.cqOriginalMsgType = originalMsgType;
      }

      if (strcmp(tsLocalFqdn, GET_ACTIVE_EP(&addr->epSet)->fqdn) == 0) {
        qMsg.compress = 0;
      } else {
        qMsg.compress = 1;
      }

      SCH_ERR_JRET(schBuildSubJobEndpoints(pTask, &qMsg.subEndPoints, pJob));

      qMsg.firstDayOfWeek = pJob->firstDayOfWeek;

      msgSize = tSerializeSSubQueryMsg(NULL, 0, &qMsg);
      if (msgSize < 0) {
        SCH_TASK_ELOG("tSerializeSSubQueryMsg get size, msgSize:%d", msgSize);
        taosArrayDestroyP(qMsg.subEndPoints, (FDelete)nodesDestroyNode);
        SCH_ERR_JRET(TSDB_CODE_OUT_OF_MEMORY);
      }
      
      msg = taosMemoryCalloc(1, msgSize);
      if (NULL == msg) {
        SCH_TASK_ELOG("calloc %d failed", msgSize);
        taosArrayDestroyP(qMsg.subEndPoints, (FDelete)nodesDestroyNode);
        SCH_ERR_JRET(terrno);
      }

      if (tSerializeSSubQueryMsg(msg, msgSize, &qMsg) < 0) {
        SCH_TASK_ELOG("tSerializeSSubQueryMsg failed, msgSize:%d", msgSize);
        taosArrayDestroyP(qMsg.subEndPoints, (FDelete)nodesDestroyNode);
        taosMemoryFree(msg);
        SCH_ERR_JRET(TSDB_CODE_OUT_OF_MEMORY);
      }

      taosArrayDestroyP(qMsg.subEndPoints, (FDelete)nodesDestroyNode);

      persistHandle = true;
      break;
    }
    case TDMT_SCH_FETCH:
    case TDMT_SCH_MERGE_FETCH:
    case TDMT_SCH_CQ_FETCH: {
      SResFetchReq req = {0};
      req.header.vgId = addr->nodeId;
      req.sId = pTask->seriesId;
      req.queryId = pJob->queryId;
      req.clientId = pTask->clientId;
      req.taskId = pTask->taskId;
      req.execId = pTask->execId;
      req.reset = true;
      req.allowFollowerRead = schTaskAllowFollowerRead(pJob, pTask);
      if (pJob->fetchPendingSourceIdx >= 0) {
        int32_t  shardId = 0;
        uint64_t shardVersion = 0;
        if (schFetchSourceShard(pJob, pJob->fetchPendingSourceIdx, &shardId, &shardVersion)) {
          req.outputShardId = shardId;
          req.outputShardVersion = shardVersion;
        }
      }

      if (msgType == TDMT_SCH_CQ_FETCH) {
        req.cqMode = CQ_QUERY_MODE_DISPATCH;
        req.cqVersion = pJob->cqVersion;
        req.cqStartupId = pTask->cqStartupId;
        req.cqFetchSeq = pTask->cqFetchSeq == 0 ? 1 : pTask->cqFetchSeq;
        req.cqFetchRole = taosArrayGetSize(pTask->parents) > 0 ? CQ_FETCH_ROLE_EXCHANGE : CQ_FETCH_ROLE_ROOT;
      }

      msgSize = tSerializeSResFetchReq(NULL, 0, &req, false, false);
      if (msgSize < 0) {
        SCH_TASK_ELOG("tSerializeSResFetchReq get size, msgSize:%d", msgSize);
        SCH_ERR_RET(TSDB_CODE_OUT_OF_MEMORY);
      }
      
      msg = taosMemoryCalloc(1, msgSize);
      if (NULL == msg) {
        SCH_TASK_ELOG("calloc %d failed", msgSize);
        SCH_ERR_RET(terrno);
      }

      if (tSerializeSResFetchReq(msg, msgSize, &req, false, false) < 0) {
        SCH_TASK_ELOG("tSerializeSResFetchReq %d failed", msgSize);
        SCH_ERR_RET(TSDB_CODE_OUT_OF_MEMORY);
      }
      break;
    }
    case TDMT_SCH_DROP_TASK: {
      STaskDropReq qMsg;
      qMsg.header.vgId = addr->nodeId;
      qMsg.header.contLen = 0;
      qMsg.sId = pTask->seriesId;
      qMsg.queryId = pJob->queryId;
      qMsg.clientId = pTask->clientId;
      qMsg.taskId = pTask->taskId;
      qMsg.refId = pJob->refId;
      qMsg.execId = *(int32_t*)param;

      msgSize = tSerializeSTaskDropReq(NULL, 0, &qMsg);
      if (msgSize < 0) {
        SCH_TASK_ELOG("tSerializeSTaskDropReq get size, msgSize:%d", msgSize);
        SCH_ERR_RET(TSDB_CODE_OUT_OF_MEMORY);
      }
      
      msg = taosMemoryCalloc(1, msgSize);
      if (NULL == msg) {
        SCH_TASK_ELOG("calloc %d failed", msgSize);
        SCH_ERR_RET(terrno);
      }

      if (tSerializeSTaskDropReq(msg, msgSize, &qMsg) < 0) {
        SCH_TASK_ELOG("tSerializeSTaskDropReq failed, msgSize:%d", msgSize);
        taosMemoryFree(msg);
        SCH_ERR_RET(TSDB_CODE_OUT_OF_MEMORY);
      }
      break;
    }
/*
    case TDMT_SCH_QUERY_HEARTBEAT: {
      SCH_ERR_RET(schMakeHbRpcCtx(pJob, pTask, &rpcCtx));

      SSchedulerHbReq req = {0};
      req.clientId = schMgmt.clientId;
      req.header.vgId = addr->nodeId;
      req.epId.nodeId = addr->nodeId;
      TAOS_MEMCPY(&req.epId.ep, SCH_GET_CUR_EP(addr), sizeof(SEp));

      msgSize = tSerializeSSchedulerHbReq(NULL, 0, &req);
      if (msgSize < 0) {
        SCH_JOB_ELOG("tSerializeSSchedulerHbReq hbReq failed, size:%d", msgSize);
        SCH_ERR_RET(TSDB_CODE_OUT_OF_MEMORY);
      }
      msg = taosMemoryCalloc(1, msgSize);
      if (NULL == msg) {
        SCH_JOB_ELOG("calloc %d failed", msgSize);
        SCH_ERR_RET(terrno);
      }
      if (tSerializeSSchedulerHbReq(msg, msgSize, &req) < 0) {
        SCH_JOB_ELOG("tSerializeSSchedulerHbReq hbReq failed, size:%d", msgSize);
        SCH_ERR_JRET(TSDB_CODE_OUT_OF_MEMORY);
      }

      persistHandle = true;
      break;
    }
*/    
    case TDMT_SCH_TASK_NOTIFY: {
      SSchTaskNotifyParam* pNotify = param;
      if (NULL == pNotify) {
        SCH_TASK_ELOG("%s", "missing task notify parameter");
        SCH_ERR_RET(TSDB_CODE_INVALID_PARA);
      }
      STaskNotifyReq qMsg = {0};
      qMsg.header.vgId = addr->nodeId;
      qMsg.header.contLen = 0;
      qMsg.sId = pTask->seriesId;
      qMsg.queryId = pJob->queryId;
      qMsg.clientId = pTask->clientId;
      qMsg.taskId = pTask->taskId;
      qMsg.refId = pJob->refId;
      qMsg.execId = pTask->execId;
      qMsg.type = pNotify->type;
      qMsg.paraSetVersion = pNotify->paraSetVersion;
      qMsg.pNewInputShards = (SArray*)pNotify->pNewInputShards;
      qMsg.pRetireParaIds = (SArray*)pNotify->pRetireParaIds;

      msgSize = tSerializeSTaskNotifyReq(NULL, 0, &qMsg);
      if (msgSize < 0) {
        SCH_TASK_ELOG("tSerializeSTaskNotifyReq get size, msgSize:%d", msgSize);
        SCH_ERR_RET(TSDB_CODE_OUT_OF_MEMORY);
      }
      
      msg = taosMemoryCalloc(1, msgSize);
      if (NULL == msg) {
        SCH_TASK_ELOG("calloc %d failed", msgSize);
        SCH_ERR_RET(terrno);
      }

      if (tSerializeSTaskNotifyReq(msg, msgSize, &qMsg) < 0) {
        SCH_TASK_ELOG("tSerializeSTaskNotifyReq failed, msgSize:%d", msgSize);
        taosMemoryFree(msg);
        SCH_ERR_RET(TSDB_CODE_OUT_OF_MEMORY);
      }
      break;      
    }
    default:
      SCH_TASK_ELOG("unknown msg type to send, msgType:%d", msgType);
      SCH_ERR_RET(TSDB_CODE_SCH_INTERNAL_ERROR);
  }

  if ((tsBypassFlag & TSDB_BYPASS_RB_RPC_SEND_SUBMIT) && (TDMT_VND_SUBMIT == msgType)) {
    taosMemoryFree(msg);
    SCH_ERR_RET(schProcessOnTaskSuccess(pJob, pTask));
  } else {
    if (msgType == TDMT_SCH_QUERY || msgType == TDMT_SCH_MERGE_QUERY ||
        msgType == TDMT_SCH_CQ_QUERY) {
      if (SCH_PARENT_JOB(pJob)->concurrentSubJobs && schJobNeedToStop(pJob, NULL)) {
        SCH_ERR_JRET(TSDB_CODE_SCH_IGNORE_ERROR);
      }
      SCH_ERR_JRET(schAllocTaskExecNode(pJob, pTask, addr));
    }

    SSchTrans trans = {.pTrans = pJob->conn.pTrans, .pHandle = SCH_GET_TASK_HANDLE(pTask)};
    if (msgType == TDMT_SCH_DROP_TASK && pJob->errCode == TSDB_CODE_RPC_TIMEOUT) {
      trans.pHandle = NULL;
      SCH_TASK_WLOG("clear refId before send drop-task msg, code:%s", tstrerror(pJob->errCode));
    }

    code = schAsyncSendMsg(pJob, pTask, &trans, addr, msgType, msg, (uint32_t)msgSize, persistHandle, (rpcCtx.args ? &rpcCtx : NULL));
    msg = NULL;
    SCH_ERR_JRET(code);
    if ((msgType == TDMT_SCH_QUERY || msgType == TDMT_SCH_MERGE_QUERY) &&
        SCH_PARENT_JOB(pJob)->concurrentSubJobs && schJobNeedToStop(pJob, NULL)) {
      schDropTaskOnExecNode(pJob, pTask);
    }
  }

  return TSDB_CODE_SUCCESS;

_return:

  pTask->lastMsgType = -1;
  schFreeRpcCtx(&rpcCtx);

  taosMemoryFreeClear(msg);
  SCH_RET(code);
}
// clang-format on
