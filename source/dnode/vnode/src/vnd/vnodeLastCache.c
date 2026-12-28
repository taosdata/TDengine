#include "vnd.h"
#include "vnode.h"
#include "vnodeInt.h"
#include "tsdb.h"

int32_t vnodeProcessRebuildLastCacheReq(SVnode *pVnode, int64_t ver, void *pReq, int32_t len, SRpcMsg *pRsp) {
  (void)ver;
  SVLastCacheBuildReq req = {0};
  int32_t             code = tDeserializeSVLastCacheBuildReq(pReq, len, &req);
  if (code != TSDB_CODE_SUCCESS) {
    pRsp->msgType = TDMT_VND_REBUILD_LAST_CACHE_RSP;
    pRsp->code = code;
    pRsp->pCont = NULL;
    pRsp->contLen = 0;
    return code;
  }
  vInfo("vgId:%d, start last cache rebuild job:%d source:%d", TD_VID(pVnode), req.jobId, req.source);
  code = tsdbLastCacheRebuildStart(pVnode->pTsdb, req.jobId, req.source);
  if (code != TSDB_CODE_SUCCESS) {
    vError("vgId:%d, failed to start last cache rebuild job:%d since %s", TD_VID(pVnode), req.jobId, tstrerror(code));
  }
  pRsp->msgType = TDMT_VND_REBUILD_LAST_CACHE_RSP;
  pRsp->code = code;
  pRsp->pCont = NULL;
  pRsp->contLen = 0;
  SVLastCacheBuildRsp rsp = {0};
  rsp.jobId = req.jobId;
  rsp.vgId = TD_VID(pVnode);
  rsp.dnodeId = 0;
  rsp.status = (code == TSDB_CODE_SUCCESS) ? LAST_CACHE_BUILD_STATUS_RUNNING : LAST_CACHE_BUILD_STATUS_FAILED;
  rsp.errorCode = code;
  if (code != TSDB_CODE_SUCCESS) tstrncpy(rsp.error, tstrerror(code), sizeof(rsp.error));
  int32_t rspLen = tSerializeSVLastCacheBuildRsp(NULL, 0, &rsp);
  if (rspLen > 0) {
    void *p = rpcMallocCont(rspLen);
    if (p != NULL) {
      if (tSerializeSVLastCacheBuildRsp(p, rspLen, &rsp) >= 0) {
        pRsp->pCont = p;
        pRsp->contLen = rspLen;
      } else {
        rpcFreeCont(p);
      }
    }
  }
  return code;
}

int32_t vnodeProcessKillLastCacheReq(SVnode *pVnode, int64_t ver, void *pReq, int32_t len, SRpcMsg *pRsp) {
  (void)ver;
  SVLastCacheKillReq req = {0};
  int32_t            code = tDeserializeSVLastCacheKillReq(pReq, len, &req);
  if (code == TSDB_CODE_SUCCESS) {
    vInfo("vgId:%d, cancel last cache rebuild job:%d", TD_VID(pVnode), req.jobId);
    code = tsdbLastCacheRebuildCancel(pVnode->pTsdb, req.jobId);
  }
  pRsp->msgType = TDMT_VND_KILL_LAST_CACHE_RSP;
  pRsp->code = code;
  pRsp->pCont = NULL;
  pRsp->contLen = 0;
  return code;
}

int32_t vnodeProcessQueryLastCacheProgressReq(SVnode *pVnode, int64_t ver, void *pReq, int32_t len, SRpcMsg *pRsp) {
  (void)ver;
  SVQueryLastCacheProgressReq req = {0};
  int32_t                     code = tDeserializeSVQueryLastCacheProgressReq(pReq, len, &req);
  SVQueryLastCacheProgressRsp rsp = {0};
  if (code == TSDB_CODE_SUCCESS) {
    SLastCacheRebuildProgress prog = {0};
    int32_t                    pcode = tsdbLastCacheRebuildGetProgress(pVnode->pTsdb, req.jobId, &prog);
    if (pcode == TSDB_CODE_SUCCESS) {
      rsp.jobId = req.jobId;
      rsp.source = prog.source;
      rsp.status = prog.status;
      rsp.progress = prog.progress;
      rsp.errorCode = prog.errorCode;
      rsp.totalTables = prog.totalTables;
      rsp.doneTables = prog.doneTables;
      rsp.bytesWritten = prog.bytesWritten;
      rsp.startTime = prog.startTime;
      rsp.remainTime = prog.remainTime;
      tstrncpy(rsp.error, prog.error, sizeof(rsp.error));
    } else {
      code = pcode;
    }
  }
  rsp.vgId = req.vgId;
  rsp.dnodeId = req.dnodeId;

  pRsp->msgType = TDMT_VND_QUERY_LAST_CACHE_PROGRESS_RSP;
  if (code == TSDB_CODE_SUCCESS) {
    int32_t rspLen = tSerializeSVQueryLastCacheProgressRsp(NULL, 0, &rsp);
    if (rspLen < 0) {
      code = rspLen;
    } else {
      pRsp->pCont = rpcMallocCont(rspLen);
      if (pRsp->pCont == NULL) {
        code = TSDB_CODE_OUT_OF_MEMORY;
      } else {
        pRsp->contLen = rspLen;
        int32_t s = tSerializeSVQueryLastCacheProgressRsp(pRsp->pCont, rspLen, &rsp);
        if (s < 0) code = s;
      }
    }
  }
  if (code != TSDB_CODE_SUCCESS) {
    if (pRsp->pCont) {
      rpcFreeCont(pRsp->pCont);
      pRsp->pCont = NULL;
    }
    pRsp->contLen = 0;
  }
  pRsp->code = code;
  return code;
}

int32_t vnodeQueryLastCacheProgress(SVnode *pVnode, SRpcMsg *pMsg) {
  SVQueryLastCacheProgressReq req = {0};
  SVQueryLastCacheProgressRsp rsp = {0};
  void *body = POINTER_SHIFT(pMsg->pCont, sizeof(SMsgHead));
  int32_t bodyLen = pMsg->contLen - (int32_t)sizeof(SMsgHead);
  int32_t code = tDeserializeSVQueryLastCacheProgressReq(body, bodyLen, &req);
  if (code == TSDB_CODE_SUCCESS) {
    SLastCacheRebuildProgress prog = {0};
    int32_t pcode = tsdbLastCacheRebuildGetProgress(pVnode->pTsdb, req.jobId, &prog);
    if (pcode == TSDB_CODE_SUCCESS) {
      rsp.jobId = req.jobId;
      rsp.source = prog.source;
      rsp.status = prog.status;
      rsp.progress = prog.progress;
      rsp.errorCode = prog.errorCode;
      rsp.totalTables = prog.totalTables;
      rsp.doneTables = prog.doneTables;
      rsp.bytesWritten = prog.bytesWritten;
      rsp.startTime = prog.startTime;
      rsp.remainTime = prog.remainTime;
      tstrncpy(rsp.error, prog.error, sizeof(rsp.error));
    } else {
      rsp.jobId = req.jobId;
      rsp.status = LAST_CACHE_BUILD_STATUS_IDLE;
      rsp.errorCode = pcode;
      tstrncpy(rsp.error, tstrerror(pcode), sizeof(rsp.error));
    }
  }
  rsp.vgId = req.vgId;
  rsp.dnodeId = req.dnodeId;

  int32_t rspLen = (code == TSDB_CODE_SUCCESS) ? tSerializeSVQueryLastCacheProgressRsp(NULL, 0, &rsp) : code;
  void *pRsp = NULL;
  if (rspLen > 0) {
    pRsp = rpcMallocCont(rspLen);
    if (pRsp == NULL) {
      code = TSDB_CODE_OUT_OF_MEMORY;
      rspLen = 0;
    } else {
      int32_t s = tSerializeSVQueryLastCacheProgressRsp(pRsp, rspLen, &rsp);
      if (s < 0) {
        code = s;
        rpcFreeCont(pRsp);
        pRsp = NULL;
        rspLen = 0;
      }
    }
  } else if (rspLen < 0) {
    code = rspLen;
    rspLen = 0;
  }

  SRpcMsg rspMsg = {0};
  rspMsg.info = pMsg->info;
  rspMsg.pCont = pRsp;
  rspMsg.contLen = rspLen;
  rspMsg.code = code;
  rspMsg.msgType = TDMT_VND_QUERY_LAST_CACHE_PROGRESS_RSP;
  tmsgSendRsp(&rspMsg);
  return 0;
}

int32_t vnodeRebuildLastCache(SVnode *pVnode, SRpcMsg *pMsg) {
  SVLastCacheBuildReq req = {0};
  SVLastCacheBuildRsp rsp = {0};
  void *body = POINTER_SHIFT(pMsg->pCont, sizeof(SMsgHead));
  int32_t bodyLen = pMsg->contLen - (int32_t)sizeof(SMsgHead);
  int32_t code = tDeserializeSVLastCacheBuildReq(body, bodyLen, &req);
  if (code == TSDB_CODE_SUCCESS) {
    vInfo("vgId:%d, start last cache rebuild job:%d source:%d", TD_VID(pVnode), req.jobId, req.source);
    code = tsdbLastCacheRebuildStart(pVnode->pTsdb, req.jobId, req.source);
    if (code != TSDB_CODE_SUCCESS) {
      vError("vgId:%d, failed to start last cache rebuild job:%d since %s", TD_VID(pVnode), req.jobId, tstrerror(code));
    }
  }
  rsp.jobId = req.jobId;
  rsp.vgId = TD_VID(pVnode);
  rsp.status = (code == TSDB_CODE_SUCCESS) ? LAST_CACHE_BUILD_STATUS_RUNNING : LAST_CACHE_BUILD_STATUS_FAILED;
  rsp.errorCode = code;
  if (code != TSDB_CODE_SUCCESS) tstrncpy(rsp.error, tstrerror(code), sizeof(rsp.error));

  int32_t rspLen = tSerializeSVLastCacheBuildRsp(NULL, 0, &rsp);
  void *pRsp = NULL;
  if (rspLen > 0) {
    pRsp = rpcMallocCont(rspLen);
    if (pRsp == NULL) {
      code = TSDB_CODE_OUT_OF_MEMORY;
      rspLen = 0;
    } else if (tSerializeSVLastCacheBuildRsp(pRsp, rspLen, &rsp) < 0) {
      rpcFreeCont(pRsp);
      pRsp = NULL;
      rspLen = 0;
    }
  }
  SRpcMsg rspMsg = {.info = pMsg->info, .pCont = pRsp, .contLen = rspLen, .code = code,
                    .msgType = TDMT_VND_REBUILD_LAST_CACHE_RSP};
  tmsgSendRsp(&rspMsg);
  return 0;
}

int32_t vnodeKillLastCache(SVnode *pVnode, SRpcMsg *pMsg) {
  SVLastCacheKillReq req = {0};
  void *body = POINTER_SHIFT(pMsg->pCont, sizeof(SMsgHead));
  int32_t bodyLen = pMsg->contLen - (int32_t)sizeof(SMsgHead);
  int32_t code = tDeserializeSVLastCacheKillReq(body, bodyLen, &req);
  if (code == TSDB_CODE_SUCCESS) {
    vInfo("vgId:%d, cancel last cache rebuild job:%d", TD_VID(pVnode), req.jobId);
    code = tsdbLastCacheRebuildCancel(pVnode->pTsdb, req.jobId);
  }
  SRpcMsg rspMsg = {.info = pMsg->info, .pCont = NULL, .contLen = 0, .code = code,
                    .msgType = TDMT_VND_KILL_LAST_CACHE_RSP};
  tmsgSendRsp(&rspMsg);
  return 0;
}
