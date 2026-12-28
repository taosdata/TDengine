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

#define _DEFAULT_SOURCE
#include "vmInt.h"
#include "vnodeInt.h"

extern int32_t vmProcessDnodeQuerySnapSendProgressReq(SVnodeMgmt *pMgmt, SRpcMsg *pMsg);

static void vmFreeRpcQitem(void *pItem) {
  SRpcMsg *pMsg = (SRpcMsg *)pItem;
  rpcFreeCont(pMsg->pCont);
}

static inline void vmSendRsp(SRpcMsg *pMsg, int32_t code) {
  if (pMsg->info.handle == NULL) return;
  SRpcMsg rsp = {
      .code = code,
      .pCont = pMsg->info.rsp,
      .contLen = pMsg->info.rspLen,
      .info = pMsg->info,
  };
  tmsgSendRsp(&rsp);
}

static void vmProcessMultiMgmtQueue(SQueueInfo *pInfo, SRpcMsg *pMsg) {
  SVnodeMgmt     *pMgmt = pInfo->ahandle;
  int32_t         code = -1;
  const STraceId *trace = &pMsg->info.traceId;

  dGTrace("msg:%p, get from vnode-multi-mgmt queue", pMsg);
  switch (pMsg->msgType) {
    case TDMT_DND_CREATE_VNODE:
      code = vmProcessCreateVnodeReq(pMgmt, pMsg);
      break;
#ifdef USE_MOUNT
    case TDMT_DND_RETRIEVE_MOUNT_PATH:
      code = vmProcessRetrieveMountPathReq(pMgmt, pMsg);
      break;
    case TDMT_DND_MOUNT_VNODE:
      code = vmProcessMountVnodeReq(pMgmt, pMsg);
      break;
#endif
  }

  if (IsReq(pMsg)) {
    if (code != 0) {
      if (terrno != 0) code = terrno;
      dGError("msg:%p, failed to process since %s, type:%s", pMsg, tstrerror(code), TMSG_INFO(pMsg->msgType));
    }
    vmSendRsp(pMsg, code);
  }

  dGTrace("msg:%p, is freed, code:0x%x", pMsg, code);
  rpcFreeCont(pMsg->pCont);
  taosFreeQitem(pMsg);
}

static void vmProcessMgmtQueue(SQueueInfo *pInfo, SRpcMsg *pMsg) {
  SVnodeMgmt     *pMgmt = pInfo->ahandle;
  int32_t         code = -1;
  const STraceId *trace = &pMsg->info.traceId;

  dGTrace("msg:%p, get from vnode-mgmt queue", pMsg);
  switch (pMsg->msgType) {
    case TDMT_DND_CREATE_VNODE:
      code = vmProcessCreateVnodeReq(pMgmt, pMsg);
      break;
    case TDMT_DND_DROP_VNODE:
      code = vmProcessDropVnodeReq(pMgmt, pMsg);
      break;
    case TDMT_VND_ALTER_REPLICA:
      code = vmProcessAlterVnodeReplicaReq(pMgmt, pMsg);
      break;
    case TDMT_VND_DISABLE_WRITE:
      code = vmProcessDisableVnodeWriteReq(pMgmt, pMsg);
      break;
    case TDMT_VND_SET_KEEP_VERSION:
      code = vmProcessSetKeepVersionReq(pMgmt, pMsg);
      break;
    case TDMT_VND_ALTER_HASHRANGE:
      code = vmProcessAlterHashRangeReq(pMgmt, pMsg);
      break;
    case TDMT_DND_ALTER_VNODE_TYPE:
      code = vmProcessAlterVnodeTypeReq(pMgmt, pMsg);
      break;
    case TDMT_DND_CHECK_VNODE_LEARNER_CATCHUP:
      code = vmProcessCheckLearnCatchupReq(pMgmt, pMsg);
      break;
    case TDMT_DND_QUERY_SNAP_SEND_PROGRESS:
      code = vmProcessDnodeQuerySnapSendProgressReq(pMgmt, pMsg);
      break;
    case TDMT_VND_ARB_HEARTBEAT:
      code = vmProcessArbHeartBeatReq(pMgmt, pMsg);
      break;
    case TDMT_VND_ALTER_ELECTBASELINE:
      code = vmProcessAlterVnodeElectBaselineReq(pMgmt, pMsg);
      break;
    case TDMT_DND_QUERY_COMPACT_PROGRESS:
      code = vmProcessDnodeQueryCompactProgressReq(pMgmt, pMsg);
      break;
    case TDMT_DND_CLOSE_VNODE:
      code = vmProcessCloseVnodeReq(pMgmt, pMsg);
      break;
    case TDMT_DND_OPEN_VNODE:
      code = vmProcessOpenVnodeReq(pMgmt, pMsg);
      break;
    default:
      terrno = TSDB_CODE_MSG_NOT_PROCESSED;
      dGError("msg:%p, not processed in vnode-mgmt queue", pMsg);
  }

  if (IsReq(pMsg)) {
    if (code != 0) {
      if (terrno != 0) code = terrno;
      dGError("msg:%p, failed to process since %s, type:%s", pMsg, tstrerror(code), TMSG_INFO(pMsg->msgType));
    }
    vmSendRsp(pMsg, code);
  }

  dGTrace("msg:%p, is freed, code:0x%x", pMsg, code);
  rpcFreeCont(pMsg->pCont);
  taosFreeQitem(pMsg);
}

static void vmProcessQueryQueue(SQueueInfo *pInfo, SRpcMsg *pMsg) {
  SVnodeObj      *pVnode = pInfo->ahandle;
  const STraceId *trace = &pMsg->info.traceId;

  dGTrace("vgId:%d, msg:%p, get from vnode-query queue", pVnode->vgId, pMsg);
  int32_t code = vnodeProcessQueryMsg(pVnode->pImpl, pMsg, pInfo);
  if (code != 0 && code != TSDB_CODE_ACTION_IN_PROGRESS) {
    if (pMsg->msgType != TDMT_VND_SUBMIT && terrno != 0) code = terrno;
    dGError("vgId:%d, msg:%p, failed to query since %s", pVnode->vgId, pMsg, tstrerror(code));
    vmSendRsp(pMsg, code);
  }

  dGTrace("vgId:%d, msg:%p, is freed, code:0x%x", pVnode->vgId, pMsg, code);
  rpcFreeCont(pMsg->pCont);
  taosFreeQitem(pMsg);
}

static void vmProcessFetchQueue(SQueueInfo *pInfo, STaosQall *qall, int32_t numOfMsgs) {
  SVnodeObj *pVnode = pInfo->ahandle;
  SRpcMsg   *pMsg = NULL;

  for (int32_t i = 0; i < numOfMsgs; ++i) {
    if (taosGetQitem(qall, (void **)&pMsg) == 0) continue;
    const STraceId *trace = &pMsg->info.traceId;
    dGTrace("vgId:%d, msg:%p, get from vnode-fetch queue", pVnode->vgId, pMsg);

    terrno = 0;
    bool fwTrace = (getenv("TSDB_FETCH_LAT") != NULL && pMsg->msgType == TDMT_SCH_FETCH);
    int64_t fwT0 = fwTrace ? taosGetTimestampUs() : 0;
    if (fwTrace) {
      dGDebug("FWIN ts=%" PRId64 " tid=%" PRId64 " msgId=%" PRId64, fwT0, (int64_t)taosGetSelfPthreadId(),
             (int64_t)pMsg->info.traceId.msgId);
    }
    int32_t code = vnodeProcessFetchMsg(pVnode->pImpl, pMsg, pInfo);
    if (fwTrace) {
      int64_t fwT1 = taosGetTimestampUs();
      dGDebug("FWOUT ts=%" PRId64 " tid=%" PRId64 " msgId=%" PRId64 " usec=%" PRId64 " code=%d", fwT1,
             (int64_t)taosGetSelfPthreadId(), (int64_t)pMsg->info.traceId.msgId, fwT1 - fwT0, (int32_t)code);
    }
    if (code != 0) {
      if (code == -1 && terrno != 0) {
        code = terrno;
      }

      if (code == TSDB_CODE_WAL_LOG_NOT_EXIST) {
        dGDebug("vgId:%d, msg:%p, failed to fetch since %s [vnodeProcessFetchMsg]", pVnode->vgId, pMsg, terrstr());
      } else {
        dGError("vgId:%d, msg:%p, failed to fetch since %s [vnodeProcessFetchMsg]", pVnode->vgId, pMsg, terrstr());
      }

      vmSendRsp(pMsg, code);
    }

    dGTrace("vgId:%d, msg:%p, is freed, code:0x%x [vnodeProcessFetchMsg]", pVnode->vgId, pMsg, code);
    rpcFreeCont(pMsg->pCont);
    taosFreeQitem(pMsg);
  }
}

static void vmProcessBackupQueue(SQueueInfo *pInfo, STaosQall *qall, int32_t numOfMsgs) {
  SVnodeObj *pVnode = pInfo->ahandle;
  SRpcMsg   *pMsg = NULL;

  for (int32_t i = 0; i < numOfMsgs; ++i) {
    if (taosGetQitem(qall, (void **)&pMsg) == 0) continue;
    const STraceId *trace = &pMsg->info.traceId;
    dGTrace("vgId:%d, msg:%p, get from vnode-backup queue", pVnode->vgId, pMsg);

    terrno = 0;
    int32_t code = vnodeProcessBackupSnapReq(pVnode->pImpl, pMsg);
    if (code == -1 && terrno != 0) code = terrno;
    if (code != 0) {
      dGError("vgId:%d, msg:%p, failed to process backup snapshot since %s [vnodeProcessBackupSnapReq]",
              pVnode->vgId, pMsg, tstrerror(code));
    }
    vmSendRsp(pMsg, code);

    dGTrace("vgId:%d, msg:%p, is freed, code:0x%x [vnodeProcessBackupSnapReq]", pVnode->vgId, pMsg, code);
    rpcFreeCont(pMsg->pCont);
    taosFreeQitem(pMsg);
  }
}

static void vmProcessStreamReaderQueue(SQueueInfo *pInfo, SRpcMsg *pMsg) {
  SVnodeObj *pVnode = pInfo->ahandle;
  const STraceId *trace = &pMsg->info.traceId;
  dGTrace("vgId:%d, msg:%p, get from vnode-fetch queue", pVnode->vgId, pMsg);

  terrno = 0;
  int32_t code = vnodeProcessStreamReaderMsg(pVnode->pImpl, pMsg, pInfo);
  if (code != 0) {
    if (code == -1 && terrno != 0) {
      code = terrno;
    }

    if (code == 0) {
      dGDebug("vgId:%d, msg:%p, success to stream reader since %s [vmProcessStreamReaderQueue]", pVnode->vgId, pMsg, terrstr());
    } else {
      dGError("vgId:%d, msg:%p, failed to stream reader since %s [vmProcessStreamReaderQueue]", pVnode->vgId, pMsg, terrstr());
    }
  }

  dGTrace("vgId:%d, msg:%p, is freed, code:0x%x [vmProcessStreamReaderQueue]", pVnode->vgId, pMsg, code);
  rpcFreeCont(pMsg->pCont);
  taosFreeQitem(pMsg);
}

static void vmProcessSyncQueue(SQueueInfo *pInfo, STaosQall *qall, int32_t numOfMsgs) {
  SVnodeObj *pVnode = pInfo->ahandle;
  SRpcMsg   *pMsg = NULL;

  for (int32_t i = 0; i < numOfMsgs; ++i) {
    if (taosGetQitem(qall, (void **)&pMsg) == 0) continue;
    const STraceId *trace = &pMsg->info.traceId;
    dGTrace("vgId:%d, msg:%p, get from vnode-sync queue", pVnode->vgId, pMsg);

    int32_t code = vnodeProcessSyncMsg(pVnode->pImpl, pMsg, NULL);  // no response here
    dGTrace("vgId:%d, msg:%p, is freed, code:0x%x", pVnode->vgId, pMsg, code);
    rpcFreeCont(pMsg->pCont);
    taosFreeQitem(pMsg);
  }
}

static void vmSendResponse(SRpcMsg *pMsg) {
  if (pMsg->info.handle) {
    SRpcMsg rsp = {.info = pMsg->info, .code = terrno};
    if (rpcSendResponse(&rsp) != 0) {
      dError("failed to send response since %s", terrstr());
    }
  }
}

static bool vmDataSpaceSufficient(SVnodeObj *pVnode) {
  STfs *pTfs = pVnode->pImpl->pTfs;
  if (pTfs) {
    return tfsDiskSpaceSufficient(pTfs, 0, pVnode->diskPrimary);
  } else {
    return osDataSpaceSufficient();
  }
}

static int32_t vmAcquireVnodeWrapper(SVnodeMgmt *pMgt, int32_t vgId, SVnodeObj **pNode) {
  *pNode = vmAcquireVnode(pMgt, vgId);
  if (*pNode == NULL) {
    return terrno;
  }
  return 0;
}
static int32_t vmPutMsgToQueue(SVnodeMgmt *pMgmt, SRpcMsg *pMsg, EQueueType qtype) {
  int32_t         code = 0;
  SMsgHead *      pHead = pMsg->pCont;
  SVnodeObj *     pVnode = NULL;
  const STraceId *trace = &pMsg->info.traceId;

  if (pMsg->contLen < sizeof(SMsgHead)) {
    dGError("invalid rpc msg with no msg head at pCont. pMsg:%p, type:%s, contLen:%d", pMsg, TMSG_INFO(pMsg->msgType),
            pMsg->contLen);
    return TSDB_CODE_INVALID_MSG;
  }

  pHead->contLen = ntohl(pHead->contLen);
  pHead->vgId = ntohl(pHead->vgId);
  
  code = vmAcquireVnodeWrapper(pMgmt, pHead->vgId, &pVnode);
  if (code != 0) {
    dGDebug("vgId:%d, msg:%p, failed to put into vnode queue since %s, type:%s qtype:%d contLen:%d", pHead->vgId, pMsg,
            tstrerror(code), TMSG_INFO(pMsg->msgType), qtype, pHead->contLen);
    return code;
  }

  switch (qtype) {
    case QUERY_QUEUE:
      // let's put into different query processing queue. The query type is extracted during preprocessing procedure,
      // mquery-queue for meta info query, and query-queue for ordinary users' queries.
      code = vnodePreprocessQueryMsg(pVnode->pImpl, pMsg);
      if (code) {
        dError("vgId:%d, msg:%p, preprocess query msg failed since %s", pVnode->vgId, pMsg, tstrerror(code));
      } else {
        dGTrace("vgId:%d, msg:%p, put into vnode-query queue, type:%s", pVnode->vgId, pMsg, TMSG_INFO(pMsg->msgType));
        code = taosWriteQitem(pVnode->pQueryQ, pMsg);
      }
      break;
    case FETCH_QUEUE:
      dGTrace("vgId:%d, msg:%p, put into vnode-fetch queue, type:%s", pVnode->vgId, pMsg, TMSG_INFO(pMsg->msgType));
      code = taosWriteQitem(pVnode->pFetchQ, pMsg);
      break;
    case BACKUP_QUEUE:
      dGTrace("vgId:%d, msg:%p, put into vnode-backup queue, type:%s", pVnode->vgId, pMsg, TMSG_INFO(pMsg->msgType));
      code = taosWriteQitem(pVnode->pBackupQ, pMsg);
      break;
    case WRITE_QUEUE:
      if (!vmDataSpaceSufficient(pVnode)) {
        code = TSDB_CODE_NO_ENOUGH_DISKSPACE;
        dError("vgId:%d, msg:%p, failed to put into vnode-write queue since %s, type:%s", pVnode->vgId, pMsg,
               tstrerror(code), TMSG_INFO(pMsg->msgType));
        break;
      }
#if 0
      if (pMsg->msgType == TDMT_VND_SUBMIT && (grantCheck(TSDB_GRANT_STORAGE) != TSDB_CODE_SUCCESS)) {
        code = TSDB_CODE_VND_NO_WRITE_AUTH;
        dDebug("vgId:%d, msg:%p, failed to put into vnode-write queue since %s, type:%s", pVnode->vgId, pMsg,
               tstrerror(code), TMSG_INFO(pMsg->msgType));
        break;
      }
#endif
      if (pMsg->msgType != TDMT_VND_ALTER_CONFIRM && atomic_load_8(&pVnode->disable)) {
        dDebug("vgId:%d, msg:%p, failed to put into vnode-write queue since its disable, type:%s", pVnode->vgId, pMsg,
               TMSG_INFO(pMsg->msgType));
        code = TSDB_CODE_VND_STOPPED;
        break;
      }
      if (pMsg->msgType == TDMT_VND_SUBMIT && pMsg->contLen >= (int32_t)sizeof(SSubmitReq2Msg) &&
          be64toh(((SSubmitReq2Msg *)pMsg->pCont)->version) == STREAM_CONDITIONAL_SUBMIT_VERSION) {
        code = taosWriteQitem(pVnode->pQueryQ, pMsg);
        break;
      }
      dGDebug("vgId:%d, msg:%p, put into vnode-write queue, type:%s", pVnode->vgId, pMsg, TMSG_INFO(pMsg->msgType));
      code = taosWriteQitem(pVnode->pWriteW.queue, pMsg);
      break;
    case SYNC_QUEUE:
      dGDebug("vgId:%d, msg:%p, put into vnode-sync queue, type:%s", pVnode->vgId, pMsg, TMSG_INFO(pMsg->msgType));
      code = taosWriteQitem(pVnode->pSyncW.queue, pMsg);
      break;
    case SYNC_RD_QUEUE:
      if(tsSyncLogHeartbeat){
        dGInfo("vgId:%d, msg:%p, put into vnode-sync-rd queue, type:%s", pVnode->vgId, pMsg, TMSG_INFO(pMsg->msgType));
      }
      else{
        dGDebug("vgId:%d, msg:%p, put into vnode-sync-rd queue, type:%s", pVnode->vgId, pMsg, TMSG_INFO(pMsg->msgType));
      }
      code = taosWriteQitem(pVnode->pSyncRdW.queue, pMsg);
      break;
    case APPLY_QUEUE:
      dGDebug("vgId:%d, msg:%p, put into vnode-apply queue, type:%s", pVnode->vgId, pMsg, TMSG_INFO(pMsg->msgType));
      code = taosWriteQitem(pVnode->pApplyW.queue, pMsg);
      break;
    case STREAM_READER_QUEUE:
      dGDebug("vgId:%d, msg:%p, put into vnode-stream-reader queue, type:%s", pVnode->vgId, pMsg,
              TMSG_INFO(pMsg->msgType));
      code = taosWriteQitem(pVnode->pStreamReaderQ, pMsg);
      break;
    default:
      code = TSDB_CODE_INVALID_MSG;
      break;
  }

  vmReleaseVnode(pMgmt, pVnode);
  return code;
}

int32_t vmPutMsgToSyncRdQueue(SVnodeMgmt *pMgmt, SRpcMsg *pMsg) { return vmPutMsgToQueue(pMgmt, pMsg, SYNC_RD_QUEUE); }

int32_t vmPutMsgToSyncQueue(SVnodeMgmt *pMgmt, SRpcMsg *pMsg) { return vmPutMsgToQueue(pMgmt, pMsg, SYNC_QUEUE); }

int32_t vmPutMsgToWriteQueue(SVnodeMgmt *pMgmt, SRpcMsg *pMsg) { return vmPutMsgToQueue(pMgmt, pMsg, WRITE_QUEUE); }

int32_t vmPutMsgToQueryQueue(SVnodeMgmt *pMgmt, SRpcMsg *pMsg) { return vmPutMsgToQueue(pMgmt, pMsg, QUERY_QUEUE); }

int32_t vmPutMsgToFetchQueue(SVnodeMgmt *pMgmt, SRpcMsg *pMsg) { return vmPutMsgToQueue(pMgmt, pMsg, FETCH_QUEUE); }

int32_t vmPutMsgToBackupQueue(SVnodeMgmt *pMgmt, SRpcMsg *pMsg) { return vmPutMsgToQueue(pMgmt, pMsg, BACKUP_QUEUE); }

int32_t vmPutMsgToStreamReaderQueue(SVnodeMgmt *pMgmt, SRpcMsg *pMsg) { return vmPutMsgToQueue(pMgmt, pMsg, STREAM_READER_QUEUE); }

int32_t vmPutMsgToMultiMgmtQueue(SVnodeMgmt *pMgmt, SRpcMsg *pMsg) {
  const STraceId *trace = &pMsg->info.traceId;
  dGTrace("msg:%p, put into vnode-multi-mgmt queue", pMsg);
  return taosWriteQitem(pMgmt->mgmtMultiWorker.queue, pMsg);
}

int32_t vmPutMsgToMgmtQueue(SVnodeMgmt *pMgmt, SRpcMsg *pMsg) {
  const STraceId *trace = &pMsg->info.traceId;
  dGTrace("msg:%p, put into vnode-mgmt queue", pMsg);
  return taosWriteQitem(pMgmt->mgmtWorker.queue, pMsg);
}

int32_t vmPutRpcMsgToQueue(SVnodeMgmt *pMgmt, EQueueType qtype, SRpcMsg *pRpc) {
  int32_t code;
  if (pRpc->contLen < sizeof(SMsgHead)) {
    dError("invalid rpc msg with no msg head at pCont. pRpc:%p, type:%s, len:%d", pRpc, TMSG_INFO(pRpc->msgType),
           pRpc->contLen);
    rpcFreeCont(pRpc->pCont);
    pRpc->pCont = NULL;
    return TSDB_CODE_INVALID_MSG;
  }

  EQItype  itype = APPLY_QUEUE == qtype ? APPLY_QITEM : RPC_QITEM;
  SRpcMsg *pMsg;
  code = taosAllocateQitem(sizeof(SRpcMsg), itype, pRpc->contLen, (void **)&pMsg);
  if (code) {
    rpcFreeCont(pRpc->pCont);
    pRpc->pCont = NULL;
    return code;
  }

  SMsgHead *pHead = pRpc->pCont;
  dTrace("vgId:%d, msg:%p, is created, type:%s len:%d", pHead->vgId, pMsg, TMSG_INFO(pRpc->msgType), pRpc->contLen);

  pHead->contLen = htonl(pHead->contLen);
  pHead->vgId = htonl(pHead->vgId);
  memcpy(pMsg, pRpc, sizeof(SRpcMsg));
  pRpc->pCont = NULL;

  code = vmPutMsgToQueue(pMgmt, pMsg, qtype);
  if (code != 0) {
    dTrace("msg:%p, is freed", pMsg);
    rpcFreeCont(pMsg->pCont);
    taosFreeQitem(pMsg);
  }

  return code;
}

int32_t vmGetQueueSize(SVnodeMgmt *pMgmt, int32_t vgId, EQueueType qtype) {
  int32_t    size = -1;
  SVnodeObj *pVnode = vmAcquireVnode(pMgmt, vgId);
  if (pVnode != NULL) {
    switch (qtype) {
      case WRITE_QUEUE:
        size = taosQueueItemSize(pVnode->pWriteW.queue);
        break;
      case SYNC_QUEUE:
        size = taosQueueItemSize(pVnode->pSyncW.queue);
        break;
      case APPLY_QUEUE:
        size = taosQueueItemSize(pVnode->pApplyW.queue);
        break;
      case QUERY_QUEUE:
        size = taosQueueItemSize(pVnode->pQueryQ);
        break;
      case FETCH_QUEUE:
        size = taosQueueItemSize(pVnode->pFetchQ);
        break;
      case BACKUP_QUEUE:
        size = taosQueueItemSize(pVnode->pBackupQ);
        break;
      case STREAM_READER_QUEUE:
        size = taosQueueItemSize(pVnode->pStreamReaderQ);
        break;
      default:
        break;
    }
  }
  if (pVnode) vmReleaseVnode(pMgmt, pVnode);
  if (size < 0) {
    dTrace("vgId:%d, cannot get size from queue since %s, qtype:%d", vgId, terrstr(), qtype);
    size = 0;
  }
  return size;
}

int32_t vmAllocQueue(SVnodeMgmt *pMgmt, SVnodeObj *pVnode) {
  int32_t         code = 0;
  SMultiWorkerCfg wcfg = {.max = 1,
                          .name = "vnode-write",
                          .fp = (FItems)vnodeProposeWriteMsg,
                          .param = pVnode->pImpl,
                          .threadCategory = THREAD_CAT_WRITE};
  SMultiWorkerCfg scfg = {.max = 1,
                          .name = "vnode-sync",
                          .fp = (FItems)vmProcessSyncQueue,
                          .param = pVnode,
                          .threadCategory = THREAD_CAT_WRITE};
  SMultiWorkerCfg sccfg = {.max = 1,
                           .name = "vnode-sync-rd",
                           .fp = (FItems)vmProcessSyncQueue,
                           .param = pVnode,
                           .threadCategory = THREAD_CAT_WRITE};
  SMultiWorkerCfg acfg = {.max = 1,
                          .name = "vnode-apply",
                          .fp = (FItems)vnodeApplyWriteMsg,
                          .param = pVnode->pImpl,
                          .threadCategory = THREAD_CAT_WRITE};
  code = tMultiWorkerInit(&pVnode->pWriteW, &wcfg);
  if (code) {
    return code;
  }
  taosQueueSetFreeFp(pVnode->pWriteW.queue, vmFreeRpcQitem);
  code = tMultiWorkerInit(&pVnode->pSyncW, &scfg);
  if (code) {
    tMultiWorkerCleanup(&pVnode->pWriteW);
    return code;
  }
  taosQueueSetFreeFp(pVnode->pSyncW.queue, vmFreeRpcQitem);
  code = tMultiWorkerInit(&pVnode->pSyncRdW, &sccfg);
  if (code) {
    tMultiWorkerCleanup(&pVnode->pWriteW);
    tMultiWorkerCleanup(&pVnode->pSyncW);
    return code;
  }
  taosQueueSetFreeFp(pVnode->pSyncRdW.queue, vmFreeRpcQitem);
  code = tMultiWorkerInit(&pVnode->pApplyW, &acfg);
  if (code) {
    tMultiWorkerCleanup(&pVnode->pWriteW);
    tMultiWorkerCleanup(&pVnode->pSyncW);
    tMultiWorkerCleanup(&pVnode->pSyncRdW);
    return code;
  }
  taosQueueSetFreeFp(pVnode->pApplyW.queue, vmFreeRpcQitem);

  pVnode->pQueryQ = tQueryAutoQWorkerAllocQueue(&pMgmt->queryPool, pVnode, (FItem)vmProcessQueryQueue);
  taosQueueSetFreeFp(pVnode->pQueryQ, vmFreeRpcQitem);
  pVnode->pStreamReaderQ = tQueryAutoQWorkerAllocQueue(&pMgmt->streamReaderPool, pVnode, (FItem)vmProcessStreamReaderQueue);
  taosQueueSetFreeFp(pVnode->pStreamReaderQ, vmFreeRpcQitem);
  pVnode->pFetchQ = tWWorkerAllocQueue(&pMgmt->fetchPool, pVnode, (FItems)vmProcessFetchQueue);
  taosQueueSetFreeFp(pVnode->pFetchQ, vmFreeRpcQitem);
  pVnode->pBackupQ = tWWorkerAllocQueue(&pMgmt->backupPool, pVnode, (FItems)vmProcessBackupQueue);
  taosQueueSetFreeFp(pVnode->pBackupQ, vmFreeRpcQitem);

  if (pVnode->pWriteW.queue == NULL || pVnode->pSyncW.queue == NULL || pVnode->pSyncRdW.queue == NULL ||
      pVnode->pApplyW.queue == NULL || pVnode->pQueryQ == NULL || pVnode->pFetchQ == NULL || pVnode->pBackupQ == NULL ||
      !pVnode->pStreamReaderQ) {
    return TSDB_CODE_OUT_OF_MEMORY;
  }

  dDebug("vgId:%d, write-queue:%p is allocated, thread:%08" PRId64, pVnode->vgId, pVnode->pWriteW.queue,
        taosQueueGetThreadId(pVnode->pWriteW.queue));
  dDebug("vgId:%d, sync-queue:%p is allocated, thread:%08" PRId64, pVnode->vgId, pVnode->pSyncW.queue,
        taosQueueGetThreadId(pVnode->pSyncW.queue));
  dDebug("vgId:%d, sync-rd-queue:%p is allocated, thread:%08" PRId64, pVnode->vgId, pVnode->pSyncRdW.queue,
        taosQueueGetThreadId(pVnode->pSyncRdW.queue));
  dDebug("vgId:%d, apply-queue:%p is allocated, thread:%08" PRId64, pVnode->vgId, pVnode->pApplyW.queue,
        taosQueueGetThreadId(pVnode->pApplyW.queue));
  dDebug("vgId:%d, query-queue:%p is allocated", pVnode->vgId, pVnode->pQueryQ);
  dDebug("vgId:%d, stream-reader-queue:%p is allocated", pVnode->vgId, pVnode->pStreamReaderQ);
  dDebug("vgId:%d, fetch-queue:%p is allocated, thread:%08" PRId64, pVnode->vgId, pVnode->pFetchQ,
        taosQueueGetThreadId(pVnode->pFetchQ));
  dDebug("vgId:%d, backup-queue:%p is alloced, thread:%08" PRId64, pVnode->vgId, pVnode->pBackupQ,
    taosQueueGetThreadId(pVnode->pBackupQ));
  return 0;
}

void vmFreeQueue(SVnodeMgmt *pMgmt, SVnodeObj *pVnode) {
  tQueryAutoQWorkerFreeQueue(&pMgmt->queryPool, pVnode->pQueryQ);
  tQueryAutoQWorkerFreeQueue(&pMgmt->streamReaderPool, pVnode->pStreamReaderQ);
  tWWorkerFreeQueue(&pMgmt->fetchPool, pVnode->pFetchQ);
  tWWorkerFreeQueue(&pMgmt->backupPool, pVnode->pBackupQ);

  pVnode->pQueryQ = NULL;
  pVnode->pFetchQ = NULL;
  pVnode->pBackupQ = NULL;
  pVnode->pStreamReaderQ = NULL;
  dDebug("vgId:%d, queue is freed", pVnode->vgId);
}

int32_t vmStartWorker(SVnodeMgmt *pMgmt) {
  int32_t code = 0;

  SQueryAutoQWorkerPool *pQPool = &pMgmt->queryPool;
  pQPool->name = "vnode-query";
  pQPool->min = tsNumOfVnodeQueryThreads;
  pQPool->max = tsNumOfVnodeQueryThreads;
  pQPool->preferContinuousQuery = true;
  pQPool->threadCategory = THREAD_CAT_READ;
  if ((code = tQueryAutoQWorkerInit(pQPool)) != 0) return code;

  SQueryAutoQWorkerPool *pSPool = &pMgmt->streamReaderPool;
  pSPool->name = "vnode-st-reader";
  pSPool->min = tsNumOfVnodeStreamReaderThreads;
  pSPool->max = tsNumOfVnodeStreamReaderThreads;
  pSPool->threadCategory = THREAD_CAT_READ;
  if ((code = tQueryAutoQWorkerInit(pSPool)) != 0) return code;

  tsNumOfQueryThreads += tsNumOfVnodeQueryThreads;

  SWWorkerPool *pFPool = &pMgmt->fetchPool;
  pFPool->name = "vnode-fetch";
  pFPool->max = tsNumOfVnodeFetchThreads;
  pFPool->threadCategory = THREAD_CAT_READ;
  if ((code = tWWorkerInit(pFPool)) != 0) return code;

  SWWorkerPool *pBPool = &pMgmt->backupPool;
  pBPool->name = "vnode-backup";
  pBPool->max = tsNumOfVnodeFetchThreads;
  pBPool->threadCategory = THREAD_CAT_READ;
  if ((code = tWWorkerInit(pBPool)) != 0) return code;

  SSingleWorkerCfg mgmtCfg = {.min = 1,
                              .max = 1,
                              .name = "vnode-mgmt",
                              .fp = (FItem)vmProcessMgmtQueue,
                              .param = pMgmt,
                              .threadCategory = THREAD_CAT_WRITE};

  if ((code = tSingleWorkerInit(&pMgmt->mgmtWorker, &mgmtCfg)) != 0) return code;

  int32_t threadNum = 0;
  if (tsNumOfCores == 1) {
    threadNum = 2;
  } else {
    threadNum = tsNumOfCores;
  }
  SSingleWorkerCfg multiMgmtCfg = {.min = threadNum,
                                   .max = threadNum,
                                   .name = "vnode-multi-mgmt",
                                   .fp = (FItem)vmProcessMultiMgmtQueue,
                                   .param = pMgmt,
                                   .threadCategory = THREAD_CAT_WRITE};

  if ((code = tSingleWorkerInit(&pMgmt->mgmtMultiWorker, &multiMgmtCfg)) != 0) return code;
  dDebug("vnode workers are initialized");
  return 0;
}

void vmStopWorker(SVnodeMgmt *pMgmt) {
  tQueryAutoQWorkerCleanup(&pMgmt->queryPool);
  tWWorkerCleanup(&pMgmt->fetchPool);
  tWWorkerCleanup(&pMgmt->backupPool);
  tQueryAutoQWorkerCleanup(&pMgmt->streamReaderPool);
  dDebug("vnode workers are closed");
}
