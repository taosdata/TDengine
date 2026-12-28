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

#include "catalogInt.h"
#include "extConnector.h"
#include "query.h"
#include "systable.h"
#include "tname.h"
#include "trpc.h"

static void ctgFreeExtTableMetaPRes(void* p);
static void ctgFreeTableMeta(void* p);
void        ctgFreeVStbRefDbs(void* p);

void ctgFreeSViewMeta(SViewMeta* pMeta) {
  if (NULL == pMeta) {
    return;
  }

  taosMemoryFree(pMeta->createUser);
  taosMemoryFree(pMeta->querySql);
  taosMemoryFree(pMeta->pSchema);
}

void ctgFreeMsgSendParam(void* param) {
  if (NULL == param) {
    return;
  }

  SCtgTaskCallbackParam* pParam = (SCtgTaskCallbackParam*)param;
  taosArrayDestroy(pParam->taskId);
  taosArrayDestroy(pParam->msgIdx);

  taosMemoryFree(param);
}

void ctgFreeBatchMsg(void* msg) {
  if (NULL == msg) {
    return;
  }
  SBatchMsg* pMsg = (SBatchMsg*)msg;
  taosMemoryFree(pMsg->msg);
}

void ctgFreeBatch(SCtgBatch* pBatch) {
  if (NULL == pBatch) {
    return;
  }

  taosArrayDestroyEx(pBatch->pMsgs, ctgFreeBatchMsg);
  taosArrayDestroy(pBatch->pTaskIds);
  taosArrayDestroy(pBatch->pMsgIdxs);
}

void ctgFreeBatchs(SHashObj* pBatchs) {
  void* p = taosHashIterate(pBatchs, NULL);
  while (NULL != p) {
    SCtgBatch* pBatch = (SCtgBatch*)p;

    ctgFreeBatch(pBatch);

    p = taosHashIterate(pBatchs, p);
  }

  taosHashCleanup(pBatchs);
}

char* ctgTaskTypeStr(CTG_TASK_TYPE type) {
  switch (type) {
    case CTG_TASK_GET_QNODE:
      return "[get qnode list]";
    case CTG_TASK_GET_DNODE:
      return "[get dnode list]";
    case CTG_TASK_GET_DB_VGROUP:
      return "[get db vgroup]";
    case CTG_TASK_GET_DB_CFG:
      return "[get db cfg]";
    case CTG_TASK_GET_DB_INFO:
      return "[get db info]";
    case CTG_TASK_GET_TB_META:
      return "[get table meta]";
    case CTG_TASK_GET_TB_HASH:
      return "[get table hash]";
    case CTG_TASK_GET_TB_SMA_INDEX:
      return "[get table sma]";
    case CTG_TASK_GET_TB_CFG:
      return "[get table cfg]";
    case CTG_TASK_GET_INDEX_INFO:
      return "[get index info]";
    case CTG_TASK_GET_UDF:
      return "[get udf]";
    case CTG_TASK_GET_USER:
      return "[get user]";
    case CTG_TASK_GET_SVR_VER:
      return "[get svr ver]";
    case CTG_TASK_GET_TB_META_BATCH:
      return "[bget table meta]";
    case CTG_TASK_GET_TB_HASH_BATCH:
      return "[bget table hash]";
    case CTG_TASK_GET_TB_TAG:
      return "[get table tag]";
    case CTG_TASK_GET_VIEW:
      return "[get view]";
    case CTG_TASK_GET_TB_TSMA:
      return "[get table TSMA]";
    case CTG_TASK_GET_TSMA:
      return "[get TSMA]";
    case CTG_TASK_GET_TB_NAME:
      return "[bget table name]";
    case CTG_TASK_GET_V_STBREFDBS:
      return "[get vStbRefDbs]";
    case CTG_TASK_GET_RSMA:
      return "[get rsma]";
    default:
      return "unknown";
  }
}

void ctgFreeQNode(SCtgQNode* node) {
  if (NULL == node) {
    return;
  }

  if (node->op) {
    taosMemoryFree(node->op->data);
    taosMemoryFree(node->op);
  }

  taosMemoryFree(node);
}

void ctgFreeSTableIndex(void* info) {
  if (NULL == info) {
    return;
  }

  STableIndex* pInfo = (STableIndex*)info;

  taosArrayDestroyEx(pInfo->pIndex, tFreeSTableIndexInfo);
}

void ctgFreeSMetaData(SMetaData* pData) {
  taosArrayDestroyEx(pData->pTableMeta, ctgFreeTableMeta);
  pData->pTableMeta = NULL;

  /*
    for (int32_t i = 0; i < taosArrayGetSize(pData->pDbVgroup); ++i) {
      SArray** pArray = taosArrayGet(pData->pDbVgroup, i);
      taosArrayDestroy(*pArray);
    }
  */
  taosArrayDestroy(pData->pDbVgroup);
  pData->pDbVgroup = NULL;

  taosArrayDestroy(pData->pTableHash);
  pData->pTableHash = NULL;

  taosArrayDestroy(pData->pTableIndex);
  pData->pTableIndex = NULL;

  taosArrayDestroy(pData->pUdfList);
  pData->pUdfList = NULL;

  /*
    for (int32_t i = 0; i < taosArrayGetSize(pData->pDbCfg); ++i) {
      SDbCfgInfo* pInfo = taosArrayGet(pData->pDbCfg, i);
      taosArrayDestroy(pInfo->pRetensions);
    }
  */
  taosArrayDestroy(pData->pDbCfg);
  pData->pDbCfg = NULL;

  taosArrayDestroy(pData->pDbInfo);
  pData->pDbInfo = NULL;

  taosArrayDestroy(pData->pIndex);
  pData->pIndex = NULL;

  taosArrayDestroy(pData->pUser);
  pData->pUser = NULL;

  taosArrayDestroy(pData->pQnodeList);
  pData->pQnodeList = NULL;

  taosArrayDestroy(pData->pDnodeList);
  pData->pDnodeList = NULL;

  taosArrayDestroy(pData->pTableCfg);
  pData->pTableCfg = NULL;

  taosArrayDestroy(pData->pTableTag);
  pData->pTableTag = NULL;

  taosArrayDestroy(pData->pView);
  pData->pView = NULL;

  taosArrayDestroy(pData->pTableTsmas);
  pData->pTableTsmas = NULL;

  taosArrayDestroy(pData->pTsmas);
  pData->pTsmas = NULL;

  taosArrayDestroyEx(pData->pVStbRefDbs, ctgFreeVStbRefDbs);
  pData->pVStbRefDbs = NULL;

  taosArrayDestroy(pData->pExtSourceInfo);
  pData->pExtSourceInfo = NULL;

  taosArrayDestroyEx(pData->pExtTableMetaRsp, ctgFreeExtTableMetaPRes);
  pData->pExtTableMetaRsp = NULL;

  taosMemoryFreeClear(pData->pSvrVer);
}

void ctgFreeSCtgUserAuth(SCtgUserAuth* userCache) { tFreeSGetUserAuthRsp(&userCache->userAuth); }

static void ctgClearMetaRent(SCtgRentMgmt* mgmt) {
  if (NULL == mgmt->slots) {
    return;
  }

  for (int32_t i = 0; i < mgmt->slotNum; ++i) {
    SCtgRentSlot* slot = &mgmt->slots[i];
    if (slot->meta) {
      taosArrayDestroy(slot->meta);
      slot->meta = NULL;
    }
    slot->needSort = false;
  }
  mgmt->slotRIdx = 0;
  mgmt->rentCacheSize = sizeof(*mgmt->slots) * mgmt->slotNum;
}

static void ctgFreeMetaRent(SCtgRentMgmt* mgmt) {
  ctgClearMetaRent(mgmt);
  taosMemoryFreeClear(mgmt->slots);
  mgmt->rentCacheSize = 0;
}

void ctgFreeStbMetaCache(SCtgDBCache* dbCache) {
  if (NULL == dbCache->stbCache) {
    return;
  }

  int32_t stbNum = taosHashGetSize(dbCache->stbCache);
  taosHashCleanup(dbCache->stbCache);
  dbCache->stbCache = NULL;
}

void ctgFreeTbCacheImpl(SCtgTbCache* pCache, bool lock) {
  if (pCache->pMeta) {
    if (lock) {
      CTG_LOCK(CTG_WRITE, &pCache->metaLock);
    }
    queryFreeTableMeta(pCache->pMeta);
    pCache->pMeta = NULL;
    if (lock) {
      CTG_UNLOCK(CTG_WRITE, &pCache->metaLock);
    }
  }

  if (pCache->pIndex) {
    if (lock) {
      CTG_LOCK(CTG_WRITE, &pCache->indexLock);
    }
    taosArrayDestroyEx(pCache->pIndex->pIndex, tFreeSTableIndexInfo);
    taosMemoryFreeClear(pCache->pIndex);
    if (lock) {
      CTG_UNLOCK(CTG_WRITE, &pCache->indexLock);
    }
  }

  if (pCache->pColumnRanges) {
    if (lock) {
      CTG_LOCK(CTG_WRITE, &pCache->metaLock);
    }
    taosArrayDestroy(pCache->pColumnRanges);
    pCache->pColumnRanges = NULL;
    if (lock) {
      CTG_UNLOCK(CTG_WRITE, &pCache->metaLock);
    }
  }
}

void ctgFreeViewCacheImpl(SCtgViewCache* pCache, bool lock) {
  if (lock) {
    CTG_LOCK(CTG_WRITE, &pCache->viewLock);
  }
  if (pCache->pMeta) {
    ctgFreeSViewMeta(pCache->pMeta);
    taosMemoryFreeClear(pCache->pMeta);
  }
  if (lock) {
    CTG_UNLOCK(CTG_WRITE, &pCache->viewLock);
  }
}

void ctgFreeViewCache(SCtgDBCache* dbCache) {
  if (NULL == dbCache->viewCache) {
    return;
  }

  SCtgViewCache* pCache = taosHashIterate(dbCache->viewCache, NULL);
  while (NULL != pCache) {
    ctgFreeViewCacheImpl(pCache, false);
    pCache = taosHashIterate(dbCache->viewCache, pCache);
  }
  taosHashCleanup(dbCache->viewCache);
  dbCache->viewCache = NULL;
}

void ctgFreeTbCache(SCtgDBCache* dbCache) {
  if (NULL == dbCache->tbCache) {
    return;
  }

  SCtgTbCache* pCache = taosHashIterate(dbCache->tbCache, NULL);
  while (NULL != pCache) {
    ctgFreeTbCacheImpl(pCache, false);
    pCache = taosHashIterate(dbCache->tbCache, pCache);
  }
  taosHashCleanup(dbCache->tbCache);
  dbCache->tbCache = NULL;
}

void ctgFreeTSMACacheImpl(SCtgTSMACache* pCache, bool lock) {
  if (lock) {
    CTG_LOCK(CTG_WRITE, &pCache->tsmaLock);
  }
  if (pCache->pTsmas) {
    taosArrayDestroyP(pCache->pTsmas, tFreeAndClearTableTSMAInfo);
    pCache->pTsmas = NULL;
  }
  if (lock) {
    CTG_UNLOCK(CTG_WRITE, &pCache->tsmaLock);
  }
}

void ctgFreeTSMACache(SCtgDBCache* dbCache) {
  if (!dbCache) return;

  SCtgTSMACache* pCache = taosHashIterate(dbCache->tsmaCache, NULL);
  while (pCache) {
    ctgFreeTSMACacheImpl(pCache, false);
    pCache = taosHashIterate(dbCache->tsmaCache, pCache);
  }
  taosHashCleanup(dbCache->tsmaCache);
  dbCache->tsmaCache = NULL;
}

void ctgFreeVgInfoCache(SCtgDBCache* dbCache) { freeVgInfo(dbCache->vgCache.vgInfo); }
void ctgFreeCfgInfoCache(SCtgDBCache* dbCache) { freeDbCfgInfo(dbCache->cfgCache.cfgInfo); }

void ctgFreeDbCache(SCtgDBCache* dbCache) {
  if (NULL == dbCache) {
    return;
  }

  ctgFreeVgInfoCache(dbCache);
  ctgFreeCfgInfoCache(dbCache);
  ctgFreeStbMetaCache(dbCache);
  ctgFreeTbCache(dbCache);
  ctgFreeViewCache(dbCache);
  ctgFreeTSMACache(dbCache);
}

static void ctgFreeDbEntries(SHashObj* pDbCache) {
  if (NULL == pDbCache) {
    return;
  }

  void* pIter = taosHashIterate(pDbCache, NULL);
  while (pIter) {
    SCtgDBCache* dbCache = pIter;
    atomic_store_8(&dbCache->deleted, 1);
    ctgFreeDbCache(dbCache);

    pIter = taosHashIterate(pDbCache, pIter);
  }
}

static void ctgFreeUserEntries(SHashObj* pUserCache) {
  if (NULL == pUserCache) {
    return;
  }

  void* pIter = taosHashIterate(pUserCache, NULL);
  while (pIter) {
    SCtgUserAuth* userCache = pIter;
    ctgFreeSCtgUserAuth(userCache);

    pIter = taosHashIterate(pUserCache, pIter);
  }
}

static void ctgFreeInstCaches(SCatalog* pCtg) {
  ctgFreeDbEntries(pCtg->dbCache);
  ctgFreeUserEntries(pCtg->userCache);
  taosHashCleanup(pCtg->dbCache);
  taosHashCleanup(pCtg->userCache);
}

void ctgFreeHandleImpl(SCatalog* pCtg) {
  ctgViewSweepFree(&pCtg->viewSweep);
  ctgFreeMetaRent(&pCtg->dbRent);
  ctgFreeMetaRent(&pCtg->stbRent);
  ctgFreeMetaRent(&pCtg->viewRent);
  ctgFreeMetaRent(&pCtg->tsmaRent);
  ctgDestroyExtSourceCache(pCtg);

  ctgFreeInstCaches(pCtg);

  taosMemoryFree(pCtg);
}

int32_t ctgRemoveCacheUser(SCatalog* pCtg, SCtgUserAuth* pUser, const char* user) {
  CTG_LOCK(CTG_WRITE, &pUser->lock);
  ctgFreeSCtgUserAuth(pUser);
  CTG_UNLOCK(CTG_WRITE, &pUser->lock);

  if (taosHashRemove(pCtg->userCache, user, strlen(user)) == 0) {
    return 0;  // user found and removed
  }

  return -1;
}

void ctgFreeHandle(SCatalog* pCtg) {
  if (NULL == pCtg) {
    return;
  }

  int64_t clusterId = pCtg->clusterId;

  ctgViewSweepFree(&pCtg->viewSweep);
  ctgFreeMetaRent(&pCtg->dbRent);
  ctgFreeMetaRent(&pCtg->stbRent);
  ctgFreeMetaRent(&pCtg->viewRent);
  ctgFreeMetaRent(&pCtg->tsmaRent);
  ctgDestroyExtSourceCache(pCtg);

  ctgFreeInstCaches(pCtg);

  CTG_STAT_NUM_DEC(CTG_CI_CLUSTER, 1);

  taosMemoryFree(pCtg);

  ctgInfo("clusterId:0x%" PRIx64 ", handle freed", clusterId);
}

void ctgClearHandleMeta(SCatalog* pCtg, int64_t* pClearedSize, int64_t* pCleardNum, bool* roundDone) {
  int64_t cacheSize = 0;
  int32_t code = 0;
  void*   pIter = taosHashIterate(pCtg->dbCache, NULL);
  while (pIter) {
    SCtgDBCache* dbCache = pIter;

    SCtgTbCache* pCache = taosHashIterate(dbCache->tbCache, NULL);
    while (NULL != pCache) {
      size_t len = 0;
      void*  key = taosHashGetKey(pCache, &len);

      if (pCache->pMeta && TSDB_SUPER_TABLE == pCache->pMeta->tableType) {
        pCache = taosHashIterate(dbCache->tbCache, pCache);
        continue;
      }

      code = taosHashRemove(dbCache->tbCache, key, len);
      if (code) {
        qError("taosHashRemove table cache failed, key:%s, len:%d, error:%s", (char*)key, (int32_t)len,
               tstrerror(code));
      }

      cacheSize =
          len + sizeof(SCtgTbCache) + ctgGetTbMetaCacheSize(pCache->pMeta) + ctgGetTbIndexCacheSize(pCache->pIndex);
      (void)atomic_sub_fetch_64(&dbCache->dbCacheSize, cacheSize);
      *pClearedSize += cacheSize;
      (*pCleardNum)++;

      if (pCache->pMeta) {
        CTG_META_NUM_DEC(pCache->pMeta->tableType);
      }

      ctgFreeTbCacheImpl(pCache, true);

      if (*pCleardNum >= CTG_CLEAR_CACHE_ROUND_TB_NUM) {
        taosHashCancelIterate(dbCache->tbCache, pCache);
        goto _return;
      }

      pCache = taosHashIterate(dbCache->tbCache, pCache);
    }

    pIter = taosHashIterate(pCtg->dbCache, pIter);
  }

_return:

  if (*pCleardNum >= CTG_CLEAR_CACHE_ROUND_TB_NUM) {
    *roundDone = true;
  }
}

void ctgClearAllHandleMeta(int64_t* clearedSize, int64_t* clearedNum, bool* roundDone) {
  SCatalog* pCtg = NULL;

  void* pIter = taosHashIterate(gCtgMgmt.pCluster, NULL);
  while (pIter) {
    pCtg = *(SCatalog**)pIter;

    if (pCtg) {
      ctgClearHandleMeta(pCtg, clearedSize, clearedNum, roundDone);
      if (*roundDone) {
        taosHashCancelIterate(gCtgMgmt.pCluster, pIter);
        break;
      }
    }

    pIter = taosHashIterate(gCtgMgmt.pCluster, pIter);
  }
}

// Preserve a usable empty hash even when a global eviction cannot allocate smaller buckets.
static void ctgResetCacheHash(SHashObj** hash, int32_t initialCapacity, bool shrink) {
  if (shrink) {
    SHashObj* empty = taosHashInit(initialCapacity, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), false,
                                   HASH_ENTRY_LOCK);
    if (empty) {
      taosHashCleanup(*hash);
      *hash = empty;
      return;
    }
  }
  taosHashClear(*hash);
}

void ctgClearHandle(SCatalog* pCtg, bool shrink) {
  if (NULL == pCtg) {
    return;
  }

  int64_t clusterId = pCtg->clusterId;

  ctgViewSweepFree(&pCtg->viewSweep);
  ctgClearMetaRent(&pCtg->dbRent);
  ctgClearMetaRent(&pCtg->stbRent);
  ctgClearMetaRent(&pCtg->viewRent);
  ctgClearMetaRent(&pCtg->tsmaRent);
  ctgDestroyExtSourceCache(pCtg);

  ctgFreeDbEntries(pCtg->dbCache);
  ctgFreeUserEntries(pCtg->userCache);
  ctgResetCacheHash(&pCtg->dbCache, gCtgMgmt.cfg.maxDBCacheNum, shrink);
  ctgResetCacheHash(&pCtg->userCache, gCtgMgmt.cfg.maxUserCacheNum, shrink);

  TAOS_MEMSET(pCtg->cacheStat.cacheNum, 0, sizeof(pCtg->cacheStat.cacheNum));

  CTG_STAT_RT_INC(numOfOpClearCache, 1);

  ctgInfo("clusterId:0x%" PRIx64 ", handle cleared", clusterId);
}

void ctgFreeSUseDbOutput(SUseDbOutput* pOutput) {
  if (NULL == pOutput) {
    return;
  }

  if (pOutput->dbVgroup) {
    freeVgInfo(pOutput->dbVgroup);
  }

  taosMemoryFree(pOutput);
}

void ctgFreeMsgCtx(SCtgMsgCtx* pCtx) {
  taosMemoryFreeClear(pCtx->target);
  if (NULL == pCtx->out) {
    return;
  }

  switch (pCtx->reqType) {
    case TDMT_MND_GET_DB_CFG: {
      SDbCfgInfo* pOut = (SDbCfgInfo*)pCtx->out;
      taosArrayDestroy(pOut->pRetensions);
      taosMemoryFreeClear(pCtx->out);
      break;
    }
    case TDMT_MND_USE_DB: {
      SUseDbOutput* pOut = (SUseDbOutput*)pCtx->out;
      ctgFreeSUseDbOutput(pOut);
      pCtx->out = NULL;
      break;
    }
    case TDMT_MND_GET_INDEX: {
      SIndexInfo* pOut = (SIndexInfo*)pCtx->out;
      taosMemoryFreeClear(pCtx->out);
      break;
    }
    case TDMT_MND_QNODE_LIST: {
      SArray* pOut = (SArray*)pCtx->out;
      taosArrayDestroy(pOut);
      pCtx->out = NULL;
      break;
    }
    case TDMT_VND_TABLE_META:
    case TDMT_MND_TABLE_META:
    case TDMT_VND_TABLE_NAME: {
      STableMetaOutput* pOut = (STableMetaOutput*)pCtx->out;
      taosMemoryFree(pOut->tbMeta);
      taosMemoryFree(pOut->vctbMeta);
      taosMemoryFreeClear(pCtx->out);
      break;
    }
    case TDMT_MND_GET_TABLE_INDEX: {
      STableIndex* pOut = (STableIndex*)pCtx->out;
      if (pOut) {
        taosArrayDestroyEx(pOut->pIndex, tFreeSTableIndexInfo);
        taosMemoryFreeClear(pCtx->out);
      }
      break;
    }
    case TDMT_VND_TABLE_CFG:
    case TDMT_MND_TABLE_CFG: {
      STableCfgRsp* pOut = (STableCfgRsp*)pCtx->out;
      tFreeSTableCfgRsp(pOut);
      taosMemoryFreeClear(pCtx->out);
      break;
    }
    case TDMT_MND_RETRIEVE_FUNC: {
      SFuncInfo* pOut = (SFuncInfo*)pCtx->out;
      taosMemoryFree(pOut->pCode);
      taosMemoryFree(pOut->pComment);
      taosMemoryFreeClear(pCtx->out);
      break;
    }
    case TDMT_MND_GET_USER_AUTH: {
      SGetUserAuthRsp* pOut = (SGetUserAuthRsp*)pCtx->out;
      tFreeSGetUserAuthRsp(pOut);
      taosMemoryFreeClear(pCtx->out);
      break;
    }
    case TDMT_MND_VIEW_META: {
      if (NULL != pCtx->out) {
        SViewMetaRsp* pOut = *(SViewMetaRsp**)pCtx->out;
        if (NULL != pOut) {
          tFreeSViewMetaRsp(pOut);
          taosMemoryFree(pOut);
        }
        taosMemoryFreeClear(pCtx->out);
      }
      break;
    }
    case TDMT_MND_GET_TSMA:
    case TDMT_MND_GET_TABLE_TSMA: {
      if (pCtx->out) {
        tFreeTableTSMAInfoRsp(pCtx->out);
        taosMemoryFreeClear(pCtx->out);
      }
      break;
    }
    case TDMT_MND_GET_STREAM_PROGRESS: {
      if (pCtx->out) {
        taosMemoryFreeClear(pCtx->out);
      }
      break;
    }
    case TDMT_VND_VSTB_REF_DBS: {
      taosMemoryFreeClear(pCtx->target);
      break;
    }
    case TDMT_MND_CQ_GET_SOURCE_BINDING:
    case TDMT_MND_GET_EXT_SOURCE: {
      if (pCtx->out) {
        taosMemoryFreeClear(pCtx->out);
      }
      break;
    }
    default:
      qError("invalid reqType %d", pCtx->reqType);
      break;
  }
}

void ctgFreeTbMetasMsgCtx(SCtgMsgCtx* pCtx) {
  ctgFreeMsgCtx(pCtx);
  if (pCtx->lastOut) {
    ctgFreeSTableMetaOutput((STableMetaOutput*)pCtx->lastOut);
    pCtx->lastOut = NULL;
  }
}

void ctgFreeSTableMetaOutput(STableMetaOutput* pOutput) {
  if (NULL == pOutput) {
    return;
  }

  if ((STableMeta*)pOutput->vctbMeta != pOutput->tbMeta) {
    queryFreeTableMeta((STableMeta*)pOutput->vctbMeta);
  }
  queryFreeTableMeta(pOutput->tbMeta);
  taosMemoryFree(pOutput);
}

void ctgResetTbMetaTask(SCtgTask* pTask) {
  SCtgTbMetaCtx* taskCtx = (SCtgTbMetaCtx*)pTask->taskCtx;
  TAOS_MEMSET(&taskCtx->tbInfo, 0, sizeof(taskCtx->tbInfo));
  taskCtx->flag = CTG_FLAG_UNKNOWN_STB;

  if (pTask->msgCtx.lastOut) {
    ctgFreeSTableMetaOutput((STableMetaOutput*)pTask->msgCtx.lastOut);
    pTask->msgCtx.lastOut = NULL;
  }
  if (pTask->msgCtx.out) {
    ctgFreeSTableMetaOutput((STableMetaOutput*)pTask->msgCtx.out);
    pTask->msgCtx.out = NULL;
  }
  taosMemoryFreeClear(pTask->msgCtx.target);
  queryFreeTableMeta(pTask->res);
  pTask->res = NULL;
}

void ctgFreeBatchMeta(void* meta) {
  if (NULL == meta) {
    return;
  }

  SMetaRes* pRes = (SMetaRes*)meta;
  queryFreeTableMeta(pRes->pRes);
  pRes->pRes = NULL;
}

void ctgFreeBatchHash(void* hash) {
  if (NULL == hash) {
    return;
  }

  SMetaRes* pRes = (SMetaRes*)hash;
  taosMemoryFreeClear(pRes->pRes);
}

void ctgFreeViewMetaRes(void* res) {
  if (NULL == res) {
    return;
  }

  SMetaRes* pRes = (SMetaRes*)res;
  if (NULL != pRes->pRes) {
    SViewMeta* pMeta = (SViewMeta*)pRes->pRes;
    ctgFreeSViewMeta(pMeta);
    taosMemoryFreeClear(pRes->pRes);
  }
}

void ctgFreeTbTSMARes(void* res) {
  if (!res) {
    return;
  }

  SMetaRes* pRes = res;
  if (pRes->pRes) {
    STableTSMAInfoRsp* pTsmaRsp = pRes->pRes;
    tFreeTableTSMAInfoRsp(pTsmaRsp);
    taosMemoryFree(pTsmaRsp);
    pRes->pRes = NULL;
  }
}

void ctgFreeJsonTagVal(void* val) {
  if (NULL == val) {
    return;
  }

  STagVal* pVal = (STagVal*)val;

  if (TSDB_DATA_TYPE_JSON == pVal->type) {
    taosMemoryFree(pVal->pData);
  }
}

void ctgFreeTaskRes(CTG_TASK_TYPE type, void** pRes) {
  switch (type) {
    case CTG_TASK_GET_QNODE:
    case CTG_TASK_GET_DNODE:
    case CTG_TASK_GET_DB_VGROUP: {
      taosArrayDestroy((SArray*)*pRes);
      *pRes = NULL;
      break;
    }
    case CTG_TASK_GET_DB_CFG: {
      if (*pRes) {
        SDbCfgInfo* pInfo = (SDbCfgInfo*)*pRes;
        taosArrayDestroy(pInfo->pRetensions);
        taosMemoryFreeClear(*pRes);
      }
      break;
    }
    case CTG_TASK_GET_TB_SMA_INDEX: {
      taosArrayDestroyEx(*pRes, tFreeSTableIndexInfo);
      *pRes = NULL;
      break;
    }
    case CTG_TASK_GET_TB_CFG: {
      if (*pRes) {
        STableCfg* pInfo = (STableCfg*)*pRes;
        tFreeSTableCfgRsp(pInfo);
        taosMemoryFreeClear(*pRes);
      }
      break;
    }
    case CTG_TASK_GET_USER: {
      if (*pRes) {
        SUserAuthRes* pAuth = (SUserAuthRes*)*pRes;
        for (int32_t i = 0; i < AUTH_RES_MAX_VALUE; ++i) {
          nodesDestroyNode(pAuth->pCond[i]);
        }
        if(pAuth->pCols) {
          taosArrayDestroy(pAuth->pCols);
        }
        taosMemoryFreeClear(*pRes);
      }
      break;
    }
    case CTG_TASK_GET_TB_META: {
      queryFreeTableMeta(*pRes);
      *pRes = NULL;
      break;
    }
    case CTG_TASK_GET_TB_HASH:
    case CTG_TASK_GET_DB_INFO:
    case CTG_TASK_GET_INDEX_INFO:
    case CTG_TASK_GET_UDF:
    case CTG_TASK_GET_SVR_VER: {
      taosMemoryFreeClear(*pRes);
      break;
    }
    case CTG_TASK_GET_TB_TAG: {
      if (1 == taosArrayGetSize(*pRes)) {
        taosArrayDestroyEx(*pRes, ctgFreeJsonTagVal);
      } else {
        taosArrayDestroy(*pRes);
      }
      *pRes = NULL;
      break;
    }
    case CTG_TASK_GET_TB_META_BATCH: {
      SArray* pArray = (SArray*)*pRes;
      int32_t num = taosArrayGetSize(pArray);
      for (int32_t i = 0; i < num; ++i) {
        ctgFreeBatchMeta(taosArrayGet(pArray, i));
      }
      *pRes = NULL;  // no need to free it
      break;
    }
    case CTG_TASK_GET_TB_HASH_BATCH: {
      SArray* pArray = (SArray*)*pRes;
      int32_t num = taosArrayGetSize(pArray);
      for (int32_t i = 0; i < num; ++i) {
        ctgFreeBatchHash(taosArrayGet(pArray, i));
      }
      *pRes = NULL;  // no need to free it
      break;
    }
    case CTG_TASK_GET_VIEW: {
      SArray* pArray = (SArray*)*pRes;
      int32_t num = taosArrayGetSize(pArray);
      for (int32_t i = 0; i < num; ++i) {
        ctgFreeViewMetaRes(taosArrayGet(pArray, i));
      }
      *pRes = NULL;  // no need to free it
      break;
    }
    case CTG_TASK_GET_TSMA:
    case CTG_TASK_GET_TB_TSMA: {
      SArray* pArr = (SArray*)*pRes;
      int32_t num = taosArrayGetSize(pArr);
      for (int32_t i = 0; i < num; ++i) {
        ctgFreeTbTSMARes(taosArrayGet(pArr, i));
      }
      *pRes = NULL;
      break;
    }
    case CTG_TASK_GET_TB_NAME: {
      SArray* pArray = (SArray*)*pRes;
      int32_t num = taosArrayGetSize(pArray);
      for (int32_t i = 0; i < num; ++i) {
        ctgFreeBatchMeta(taosArrayGet(pArray, i));
      }
      *pRes = NULL;  // no need to free it
      break;
    }
    case CTG_TASK_GET_V_STBREFDBS: {
      taosArrayDestroyEx((SArray*)*pRes, tDestroySVStbRefDbsRsp);
      *pRes = NULL;
      break;
    }
    case CTG_TASK_GET_EXT_SOURCE: {
      taosMemoryFreeClear(*pRes);
      break;
    }
    default:
      qError("invalid task type %d", type);
      break;
  }
}

void ctgFreeSubTaskRes(CTG_TASK_TYPE type, void** pRes) {
  switch (type) {
    case CTG_TASK_GET_QNODE:
    case CTG_TASK_GET_DNODE: {
      taosArrayDestroy((SArray*)*pRes);
      *pRes = NULL;
      break;
    }
    case CTG_TASK_GET_DB_VGROUP: {
      freeVgInfo(*pRes);
      *pRes = NULL;
      break;
    }
    case CTG_TASK_GET_DB_CFG: {
      if (*pRes) {
        SDbCfgInfo* pInfo = (SDbCfgInfo*)*pRes;
        taosArrayDestroy(pInfo->pRetensions);
        taosMemoryFreeClear(*pRes);
      }
      break;
    }
    case CTG_TASK_GET_TB_SMA_INDEX: {
      taosArrayDestroyEx(*pRes, tFreeSTableIndexInfo);
      *pRes = NULL;
      break;
    }
    case CTG_TASK_GET_TB_CFG: {
      if (*pRes) {
        STableCfg* pInfo = (STableCfg*)*pRes;
        tFreeSTableCfgRsp(pInfo);
        taosMemoryFreeClear(*pRes);
      }
      break;
    }
    case CTG_TASK_GET_TB_META: {
      queryFreeTableMeta(*pRes);
      *pRes = NULL;
      break;
    }
    case CTG_TASK_GET_DB_INFO:
    case CTG_TASK_GET_TB_HASH:
    case CTG_TASK_GET_INDEX_INFO:
    case CTG_TASK_GET_UDF:
    case CTG_TASK_GET_SVR_VER:
    case CTG_TASK_GET_USER:
    case CTG_TASK_GET_EXT_SOURCE: {
      taosMemoryFreeClear(*pRes);
      break;
    }
    case CTG_TASK_GET_TB_META_BATCH: {
      taosArrayDestroyEx(*pRes, ctgFreeBatchMeta);
      *pRes = NULL;
      break;
    }
    case CTG_TASK_GET_TB_HASH_BATCH: {
      taosArrayDestroyEx(*pRes, ctgFreeBatchHash);
      *pRes = NULL;
      break;
    }
    case CTG_TASK_GET_TB_NAME: {
      taosArrayDestroyEx(*pRes, ctgFreeBatchMeta);
      *pRes = NULL;
      break;
    }
    case CTG_TASK_GET_V_STBREFDBS: {
      break;
    }
    default:
      qError("invalid task type %d", type);
      break;
  }
}

/*
 * Destroy a task result that is owned only by the task itself.
 * type identifies the async task result layout stored in *pRes.
 * pRes receives NULL after the owned resource is fully released.
 * Return value is void.
 */
static void ctgDestroyTaskOwnRes(CTG_TASK_TYPE type, void** pRes) {
  if (NULL == pRes || NULL == *pRes) {
    return;
  }

  switch (type) {
    case CTG_TASK_GET_TB_META_BATCH:
    case CTG_TASK_GET_TB_NAME: {
      taosArrayDestroyEx((SArray*)*pRes, ctgFreeBatchMeta);
      *pRes = NULL;
      break;
    }
    case CTG_TASK_GET_TB_HASH_BATCH: {
      taosArrayDestroyEx((SArray*)*pRes, ctgFreeBatchHash);
      *pRes = NULL;
      break;
    }
    case CTG_TASK_GET_VIEW: {
      taosArrayDestroyEx((SArray*)*pRes, ctgFreeViewMetaRes);
      *pRes = NULL;
      break;
    }
    case CTG_TASK_GET_TSMA:
    case CTG_TASK_GET_TB_TSMA: {
      taosArrayDestroyEx((SArray*)*pRes, ctgFreeTbTSMARes);
      *pRes = NULL;
      break;
    }
    default:
      ctgFreeTaskRes(type, pRes);
      break;
  }
}

void ctgClearSubTaskRes(SCtgSubRes* pRes) {
  pRes->code = 0;

  if (NULL == pRes->res) {
    return;
  }

  ctgFreeSubTaskRes(pRes->type, &pRes->res);
}

void ctgFreeTaskCtx(SCtgTask* pTask) {
  switch (pTask->type) {
    case CTG_TASK_GET_TB_META: {
      SCtgTbMetaCtx* taskCtx = (SCtgTbMetaCtx*)pTask->taskCtx;
      taosMemoryFreeClear(taskCtx->pName);
      if (pTask->msgCtx.lastOut) {
        ctgFreeSTableMetaOutput((STableMetaOutput*)pTask->msgCtx.lastOut);
        pTask->msgCtx.lastOut = NULL;
      }
      taosMemoryFreeClear(pTask->taskCtx);
      break;
    }
    case CTG_TASK_GET_TB_META_BATCH: {
      SCtgTbMetasCtx* taskCtx = (SCtgTbMetasCtx*)pTask->taskCtx;
      taosArrayDestroyEx(taskCtx->pResList, ctgFreeBatchMeta);
      taosArrayDestroy(taskCtx->pFetchs);
      // NO NEED TO FREE pNames

      taosArrayDestroyEx(pTask->msgCtxs, (FDelete)ctgFreeTbMetasMsgCtx);

      if (pTask->msgCtx.lastOut) {
        ctgFreeSTableMetaOutput((STableMetaOutput*)pTask->msgCtx.lastOut);
        pTask->msgCtx.lastOut = NULL;
      }
      taosMemoryFreeClear(pTask->taskCtx);
      break;
    }
    case CTG_TASK_GET_TB_HASH: {
      SCtgTbHashCtx* taskCtx = (SCtgTbHashCtx*)pTask->taskCtx;
      taosMemoryFreeClear(taskCtx->pName);
      taosMemoryFreeClear(pTask->taskCtx);
      break;
    }
    case CTG_TASK_GET_TB_HASH_BATCH: {
      SCtgTbHashsCtx* taskCtx = (SCtgTbHashsCtx*)pTask->taskCtx;
      taosArrayDestroyEx(taskCtx->pResList, ctgFreeBatchHash);
      taosArrayDestroy(taskCtx->pFetchs);
      // NO NEED TO FREE pNames

      taosArrayDestroyEx(pTask->msgCtxs, (FDelete)ctgFreeMsgCtx);

      taosMemoryFreeClear(pTask->taskCtx);
      break;
    }
    case CTG_TASK_GET_TB_SMA_INDEX: {
      SCtgTbIndexCtx* taskCtx = (SCtgTbIndexCtx*)pTask->taskCtx;
      taosMemoryFreeClear(taskCtx->pName);
      taosMemoryFreeClear(pTask->taskCtx);
      break;
    }
    case CTG_TASK_GET_TB_CFG: {
      SCtgTbCfgCtx* taskCtx = (SCtgTbCfgCtx*)pTask->taskCtx;
      taosMemoryFreeClear(taskCtx->pName);
      taosMemoryFreeClear(taskCtx->pVgInfo);
      taosMemoryFreeClear(pTask->taskCtx);
      break;
    }
    case CTG_TASK_GET_TB_TAG: {
      SCtgTbTagCtx* taskCtx = (SCtgTbTagCtx*)pTask->taskCtx;
      taosMemoryFreeClear(taskCtx->pName);
      taosMemoryFreeClear(taskCtx->pVgInfo);
      taosMemoryFreeClear(taskCtx);
      break;
    }
    case CTG_TASK_GET_DB_VGROUP:
    case CTG_TASK_GET_DB_CFG:
    case CTG_TASK_GET_DB_INFO:
    case CTG_TASK_GET_INDEX_INFO:
    case CTG_TASK_GET_UDF:
    case CTG_TASK_GET_QNODE:
    case CTG_TASK_GET_USER:
    case CTG_TASK_GET_EXT_SOURCE: {
      taosMemoryFreeClear(pTask->taskCtx);
      break;
    }
    case CTG_TASK_GET_VIEW: {
      SCtgViewsCtx* taskCtx = (SCtgViewsCtx*)pTask->taskCtx;
      taosArrayDestroyEx(taskCtx->pResList, ctgFreeViewMetaRes);
      taosArrayDestroy(taskCtx->pFetchs);
      // NO NEED TO FREE pNames

      taosArrayDestroyEx(pTask->msgCtxs, (FDelete)ctgFreeMsgCtx);

      taosMemoryFreeClear(pTask->taskCtx);
      break;
    }
    case CTG_TASK_GET_TSMA:
    case CTG_TASK_GET_TB_TSMA: {
      SCtgTbTSMACtx* pTsmaCtx = pTask->taskCtx;
      taosArrayDestroyEx(pTsmaCtx->pResList, ctgFreeTbTSMARes);
      taosArrayDestroy(pTsmaCtx->pFetches);
      taosArrayDestroyEx(pTask->msgCtxs, (FDelete)ctgFreeMsgCtx);
      taosMemoryFreeClear(pTask->taskCtx);
      break;
    }
    case CTG_TASK_GET_TB_NAME: {
      SCtgTbNamesCtx* taskCtx = (SCtgTbNamesCtx*)pTask->taskCtx;
      taosArrayDestroyEx(taskCtx->pResList, ctgFreeBatchMeta);
      taosArrayDestroy(taskCtx->pFetchs);
      // NO NEED TO FREE pNames

      taosArrayDestroyEx(pTask->msgCtxs, (FDelete)ctgFreeTbMetasMsgCtx);

      if (pTask->msgCtx.lastOut) {
        ctgFreeSTableMetaOutput((STableMetaOutput*)pTask->msgCtx.lastOut);
        pTask->msgCtx.lastOut = NULL;
      }
      taosMemoryFreeClear(pTask->taskCtx);
      break;
    }
    case CTG_TASK_GET_V_STBREFDBS: {
      SCtgVStbRefDbsCtx* taskCtx = (SCtgVStbRefDbsCtx*)pTask->taskCtx;
      if (taskCtx->clonedVgroups) {
        taosArrayDestroy(taskCtx->pVgroups);
        taskCtx->pVgroups = NULL;
      }
      if (taskCtx->pSubTablesList) {
        taosArrayDestroyEx(taskCtx->pSubTablesList, tDestroySVSubTablesRsp);
        taskCtx->pSubTablesList = NULL;
      }
      taosArrayDestroy(taskCtx->pLayerRefs);
      taskCtx->pLayerRefs = NULL;
      if (taskCtx->pLayerReqs) {
        int32_t reqNum = taosArrayGetSize(taskCtx->pLayerReqs);
        for (int32_t i = 0; i < reqNum; ++i) {
          STablesReq* pReq = taosArrayGet(taskCtx->pLayerReqs, i);
          if (NULL != pReq) {
            taosArrayDestroy(pReq->pTables);
            pReq->pTables = NULL;
          }
        }
        taosArrayDestroy(taskCtx->pLayerReqs);
        taskCtx->pLayerReqs = NULL;
      }
      taosHashCleanup(taskCtx->pFinalDbs);
      taskCtx->pFinalDbs = NULL;
      taosHashCleanup(taskCtx->pFinalExtSources);
      taskCtx->pFinalExtSources = NULL;
      taosMemoryFreeClear(taskCtx->pColRefCols);
      tFreeSColRefArray(taskCtx->pResolvedColRefs, taskCtx->numOfColRefs);
      taosMemoryFreeClear(taskCtx->pResolvedColRefs);
      taskCtx->numOfColRefs = 0;
      taosMemoryFreeClear(taskCtx->pTagRefCols);
      taskCtx->numOfTagRefs = 0;
      if (taskCtx->pResList) {
        taosArrayDestroyEx(taskCtx->pResList, tDestroySVStbRefDbsRsp);
      }
      taosArrayDestroyEx(pTask->msgCtxs, (FDelete)ctgFreeMsgCtx);
      queryFreeTableMeta(taskCtx->pMeta);
      taskCtx->pMeta = NULL;
      taosMemoryFreeClear(pTask->taskCtx);
      break;
    }
    default:
      qError("invalid task type %d", pTask->type);
      break;
  }
}

void ctgFreeTask(SCtgTask* pTask, bool freeRes) {
  ctgFreeMsgCtx(&pTask->msgCtx);
  if (freeRes || pTask->subTask) {
    if (pTask->subTask) {
      ctgDestroyTaskOwnRes(pTask->type, &pTask->res);
    } else {
      ctgFreeTaskRes(pTask->type, &pTask->res);
    }
  }
  ctgFreeTaskCtx(pTask);

  taosArrayDestroy(pTask->pParents);
  ctgClearSubTaskRes(&pTask->subRes);
}

void ctgFreeTasks(SArray* pArray, bool freeRes) {
  if (NULL == pArray) {
    return;
  }

  int32_t num = taosArrayGetSize(pArray);
  for (int32_t i = 0; i < num; ++i) {
    SCtgTask* pTask = taosArrayGet(pArray, i);
    ctgFreeTask(pTask, freeRes);
  }

  taosArrayDestroy(pArray);
}

void ctgFreeJob(void* job) {
  if (NULL == job) {
    return;
  }

  SCtgJob* pJob = (SCtgJob*)job;

  int64_t  rid = pJob->refId;
  uint64_t qid = pJob->queryId;

  ctgFreeTasks(pJob->pTasks, pJob->jobRes.ctgFree);
  if (NULL != pJob->pRetiredTaskBufs) {
    int32_t bufNum = taosArrayGetSize(pJob->pRetiredTaskBufs);
    for (int32_t i = 0; i < bufNum; ++i) {
      void** ppBuf = taosArrayGet(pJob->pRetiredTaskBufs, i);
      if (NULL != ppBuf) {
        taosMemoryFree(*ppBuf);
      }
    }
    taosArrayDestroy(pJob->pRetiredTaskBufs);
    pJob->pRetiredTaskBufs = NULL;
  }
  ctgFreeBatchs(pJob->pBatchs);
  taosHashCleanup(pJob->pDbShortNameMap);

  ctgFreeSMetaData(&pJob->jobRes);

  taosMemoryFree(job);

  qTrace("QID:0x%" PRIx64 ", job:0x%" PRIx64 ", catalog job freed", qid, rid);
}

int32_t ctgUpdateMsgCtx(SCtgMsgCtx* pCtx, int32_t reqType, void* out, char* target) {
  ctgFreeMsgCtx(pCtx);

  pCtx->reqType = reqType;
  pCtx->out = out;
  if (target) {
    pCtx->target = taosStrdup(target);
    if (NULL == pCtx->target) {
      CTG_ERR_RET(terrno);
    }
  } else {
    pCtx->target = NULL;
  }

  return TSDB_CODE_SUCCESS;
}

int32_t ctgAddMsgCtx(SArray* pCtxs, int32_t reqType, void* out, char* target) {
  SCtgMsgCtx ctx = {0};

  ctx.reqType = reqType;
  ctx.out = out;
  if (target) {
    ctx.target = taosStrdup(target);
    if (NULL == ctx.target) {
      CTG_ERR_RET(terrno);
    }
  }

  if (NULL == taosArrayPush(pCtxs, &ctx)) {
    ctgFreeMsgCtx(&ctx);
    CTG_ERR_RET(terrno);
  }

  return TSDB_CODE_SUCCESS;
}

int32_t ctgGetHashFunction(int8_t hashMethod, tableNameHashFp* fp) {
  switch (hashMethod) {
    default:
      *fp = MurmurHash3_32;
      break;
  }

  return TSDB_CODE_SUCCESS;
}

int32_t ctgVgInfoIdComp(void const *lp, void const *rp) {
  SVgroupInfo* pVg1 = (SVgroupInfo*)lp;
  SVgroupInfo* pVg2 = (SVgroupInfo*)rp;

  if (pVg1->vgId < pVg2->vgId) {
    return -1;
  } else if (pVg1->vgId > pVg2->vgId) {
    return 1;
  }

  return 0;
}

int32_t ctgGenerateVgList(SCatalog* pCtg, SHashObj* vgHash, SArray** pList, const char* dbFName) {
  SHashObj*    vgroupHash = NULL;
  SVgroupInfo* vgInfo = NULL;
  SArray*      vgList = NULL;
  int32_t      code = 0;
  int32_t      vgNum = taosHashGetSize(vgHash);
  SName        name = {0};
  code = tNameFromString(&name, dbFName, T_NAME_ACCT | T_NAME_DB);
  CTG_ERR_RET(code);

  vgList = taosArrayInit(vgNum, sizeof(SVgroupInfo));
  if (NULL == vgList) {
    ctgError("taosArrayInit failed, num:%d", vgNum);
    CTG_ERR_RET(terrno);
  }

  void* pIter = taosHashIterate(vgHash, NULL);
  while (pIter) {
    vgInfo = pIter;

    if (NULL == taosArrayPush(vgList, vgInfo)) {
      ctgError("taosArrayPush failed, vgId:%d", vgInfo->vgId);
      taosHashCancelIterate(vgHash, pIter);
      CTG_ERR_JRET(terrno);
    }

    pIter = taosHashIterate(vgHash, pIter);
  }

  if (IS_SYS_DBNAME(name.dbname))
    taosArraySort(vgList, ctgVgInfoIdComp);
  else
    taosArraySort(vgList, ctgVgInfoComp);

  *pList = vgList;

  ctgDebug("get vgList from cache, vgNum:%d", vgNum);

  return TSDB_CODE_SUCCESS;

_return:

  if (vgList) {
    taosArrayDestroy(vgList);
  }

  CTG_RET(code);
}

int ctgVgInfoComp(const void* lp, const void* rp) {
  SVgroupInfo* pLeft = (SVgroupInfo*)lp;
  SVgroupInfo* pRight = (SVgroupInfo*)rp;
  if (pLeft->hashBegin < pRight->hashBegin) {
    return -1;
  } else if (pLeft->hashBegin > pRight->hashBegin) {
    return 1;
  }

  return 0;
}

int32_t ctgHashValueComp(void const* lp, void const* rp) {
  uint32_t*    key = (uint32_t*)lp;
  SVgroupInfo* pVg = (SVgroupInfo*)rp;

  if (*key < pVg->hashBegin) {
    return -1;
  } else if (*key > pVg->hashEnd) {
    return 1;
  }

  return 0;
}

int32_t ctgGetVgInfoFromHashValue(SCatalog* pCtg, SEpSet* pMgmtEps, SDBVgInfo* dbInfo, const SName* pTableName,
                                  SVgroupInfo* pVgroup) {
  int32_t code = 0;
  CTG_ERR_RET(ctgMakeVgArray(dbInfo, pTableName->dbname, false));

  int32_t vgNum = taosArrayGetSize(dbInfo->vgArray);
  char    db[TSDB_DB_FNAME_LEN] = {0};
  (void)tNameGetFullDbName(pTableName, db);

  if (IS_SYS_DBNAME(pTableName->dbname)) {
    pVgroup->vgId = MNODE_HANDLE;
    if (pMgmtEps) {
      TAOS_MEMCPY(&pVgroup->epSet, pMgmtEps, sizeof(pVgroup->epSet));
    }

    return TSDB_CODE_SUCCESS;
  }

  if (vgNum <= 0) {
    ctgError("db vgroup cache invalid, db:%s, vgroup number:%d", db, vgNum);
    CTG_ERR_RET(TSDB_CODE_TSC_DB_NOT_SELECTED);
  }

  SVgroupInfo* vgInfo = NULL;
  char         tbFullName[TSDB_TABLE_FNAME_LEN];
  code = tNameExtractFullName(pTableName, tbFullName);
  if (code) {
    ctgError("tNameExtractFullName failed, error:%s, type:%d, dbName:%s, tname:%s", tstrerror(code), pTableName->type,
             pTableName->dbname, pTableName->tname);
    CTG_ERR_RET(code);
  }
  if (dbInfo->isMount) tTrimMountPrefix(tbFullName);
  uint32_t hashValue = taosGetTbHashVal(tbFullName, (uint32_t)strlen(tbFullName), dbInfo->hashMethod,
                                        dbInfo->hashPrefix, dbInfo->hashSuffix);

  vgInfo = taosArraySearch(dbInfo->vgArray, &hashValue, ctgHashValueComp, TD_EQ);

  /*
    void* pIter = taosHashIterate(dbInfo->vgHash, NULL);
    while (pIter) {
      vgInfo = pIter;
      if (hashValue >= vgInfo->hashBegin && hashValue <= vgInfo->hashEnd) {
        taosHashCancelIterate(dbInfo->vgHash, pIter);
        break;
      }

      pIter = taosHashIterate(dbInfo->vgHash, pIter);
      vgInfo = NULL;
    }
  */

  if (NULL == vgInfo) {
    ctgError("tb:%s, no hash range found for hash value [%u], db:%s, numOfVgId:%d", tbFullName, hashValue, db,
             (int32_t)taosArrayGetSize(dbInfo->vgArray));
    CTG_ERR_RET(TSDB_CODE_CTG_INTERNAL_ERROR);
  }

  *pVgroup = *vgInfo;

  ctgTrace("tb:%s, get hash vgroup, vgId:%d, epNum:%d, current ep:%s:%u, hashVal:%u", tbFullName, vgInfo->vgId,
           vgInfo->epSet.numOfEps, vgInfo->epSet.eps[vgInfo->epSet.inUse].fqdn,
           vgInfo->epSet.eps[vgInfo->epSet.inUse].port, hashValue);

  CTG_RET(code);
}

int32_t ctgGetVgInfosFromHashValue(SCatalog* pCtg, SEpSet* pMgmgEpSet, SCtgTaskReq* tReq, SDBVgInfo* dbInfo,
                                   SCtgTbHashsCtx* pCtx, char* dbFName, SArray* pNames, bool update) {
  int32_t      code = 0;
  SCtgTask*    pTask = tReq->pTask;
  SMetaRes     res = {0};
  SVgroupInfo* vgInfo = NULL;

  CTG_ERR_RET(ctgMakeVgArray(dbInfo, dbFName, true));

  int32_t tbNum = taosArrayGetSize(pNames);

  char* pSep = strchr(dbFName, '.');
  if (pSep && IS_SYS_DBNAME(pSep + 1)) {
    SVgroupInfo mgmtInfo = {0};
    mgmtInfo.vgId = MNODE_HANDLE;
    if (pMgmgEpSet) {
      TAOS_MEMCPY(&mgmtInfo.epSet, pMgmgEpSet, sizeof(mgmtInfo.epSet));
    }

    for (int32_t i = 0; i < tbNum; ++i) {
      vgInfo = taosMemoryMalloc(sizeof(SVgroupInfo));
      if (NULL == vgInfo) {
        CTG_ERR_RET(terrno);
      }

      TAOS_MEMCPY(vgInfo, &mgmtInfo, sizeof(mgmtInfo));

      ctgDebug("get tb hash vgroup, vgId:%d, epNum %d, current %s port %d", vgInfo->vgId, vgInfo->epSet.numOfEps,
               vgInfo->epSet.eps[vgInfo->epSet.inUse].fqdn, vgInfo->epSet.eps[vgInfo->epSet.inUse].port);

      if (update) {
        SCtgFetch* pFetch = taosArrayGet(pCtx->pFetchs, tReq->msgIdx);
        if (NULL == pFetch) {
          ctgError("fail to get the %dth SCtgFetch, total:%d", tReq->msgIdx, (int32_t)taosArrayGetSize(pCtx->pFetchs));
          CTG_ERR_RET(TSDB_CODE_CTG_INTERNAL_ERROR);
        }
        SMetaRes* pRes = taosArrayGet(pCtx->pResList, pFetch->resIdx + i);
        if (NULL == pFetch) {
          ctgError("fail to get the %dth SMetaRes, total:%d", pFetch->resIdx + i,
                   (int32_t)taosArrayGetSize(pCtx->pResList));
          CTG_ERR_RET(TSDB_CODE_CTG_INTERNAL_ERROR);
        }

        pRes->pRes = vgInfo;
      } else {
        res.pRes = vgInfo;
        if (NULL == taosArrayPush(pCtx->pResList, &res)) {
          CTG_ERR_RET(terrno);
        }
      }
    }

    return TSDB_CODE_SUCCESS;
  }

  int32_t vgNum = taosArrayGetSize(dbInfo->vgArray);
  if (vgNum <= 0) {
    ctgError("db vgroup cache invalid, db:%s, vgroup number:%d", dbFName, vgNum);
    CTG_ERR_RET(TSDB_CODE_CTG_INTERNAL_ERROR);
  }

  if (1 == vgNum) {
    for (int32_t i = 0; i < tbNum; ++i) {
      vgInfo = taosMemoryMalloc(sizeof(SVgroupInfo));
      if (NULL == vgInfo) {
        CTG_ERR_RET(terrno);
      }

      SVgroupInfo* pSrcVg = (SVgroupInfo*)taosArrayGet(dbInfo->vgArray, 0);
      if (NULL == pSrcVg) {
        ctgError("fail to get the 0th SVgroupInfo, total:%d", (int32_t)taosArrayGetSize(dbInfo->vgArray));
        CTG_ERR_RET(TSDB_CODE_CTG_INTERNAL_ERROR);
      }

      TAOS_MEMCPY(vgInfo, pSrcVg, sizeof(*pSrcVg));

      ctgDebug("get tb hash vgroup, vgId:%d, epNum %d, current %s port %d", vgInfo->vgId, vgInfo->epSet.numOfEps,
               vgInfo->epSet.eps[vgInfo->epSet.inUse].fqdn, vgInfo->epSet.eps[vgInfo->epSet.inUse].port);

      if (update) {
        SCtgFetch* pFetch = taosArrayGet(pCtx->pFetchs, tReq->msgIdx);
        if (NULL == pFetch) {
          ctgError("fail to get the %dth SCtgFetch, total:%d", tReq->msgIdx, (int32_t)taosArrayGetSize(pCtx->pFetchs));
          CTG_ERR_RET(TSDB_CODE_CTG_INTERNAL_ERROR);
        }
        SMetaRes* pRes = taosArrayGet(pCtx->pResList, pFetch->resIdx + i);
        if (NULL == pRes) {
          ctgError("fail to get the %dth SMetaRes, total:%d", pFetch->resIdx + i,
                   (int32_t)taosArrayGetSize(pCtx->pResList));
          CTG_ERR_RET(TSDB_CODE_CTG_INTERNAL_ERROR);
        }

        pRes->pRes = vgInfo;
      } else {
        res.pRes = vgInfo;
        if (NULL == taosArrayPush(pCtx->pResList, &res)) {
          CTG_ERR_RET(terrno);
        }
      }
    }

    return TSDB_CODE_SUCCESS;
  }

  char tbFullName[TSDB_TABLE_FNAME_LEN];
  (void)snprintf(tbFullName, sizeof(tbFullName), "%s.", dbFName);
  if (dbInfo->isMount) tTrimMountPrefix(tbFullName);
  int32_t offset = strlen(tbFullName);
  SName*  pName = NULL;
  int32_t tbNameLen = 0;

  for (int32_t i = 0; i < tbNum; ++i) {
    pName = taosArrayGet(pNames, i);
    if (NULL == pName) {
      ctgError("fail to get the %dth SName, total:%d", i, (int32_t)taosArrayGetSize(pNames));
      CTG_ERR_RET(TSDB_CODE_CTG_INTERNAL_ERROR);
    }

    tbNameLen = offset + strlen(pName->tname);
    tstrncpy(tbFullName + offset, pName->tname, sizeof(tbFullName) - offset);
    uint32_t hashValue = taosGetTbHashVal(tbFullName, (uint32_t)strlen(tbFullName), dbInfo->hashMethod,
                                          dbInfo->hashPrefix, dbInfo->hashSuffix);

    vgInfo = taosArraySearch(dbInfo->vgArray, &hashValue, ctgHashValueComp, TD_EQ);
    if (NULL == vgInfo) {
      ctgError("no hash range found for hash value [%u], db:%s, numOfVgId:%d", hashValue, dbFName,
               (int32_t)taosArrayGetSize(dbInfo->vgArray));
      CTG_ERR_RET(TSDB_CODE_CTG_INTERNAL_ERROR);
    }

    SVgroupInfo* pNewVg = taosMemoryMalloc(sizeof(SVgroupInfo));
    if (NULL == pNewVg) {
      CTG_ERR_RET(terrno);
    }

    *pNewVg = *vgInfo;

    ctgTrace("tb:%s, get hash vgroup, vgId:%d, epNum:%d, current ep:%s:%u", tbFullName, vgInfo->vgId,
             vgInfo->epSet.numOfEps, vgInfo->epSet.eps[vgInfo->epSet.inUse].fqdn,
             vgInfo->epSet.eps[vgInfo->epSet.inUse].port);

    if (update) {
      SCtgFetch* pFetch = taosArrayGet(pCtx->pFetchs, tReq->msgIdx);
      if (NULL == pFetch) {
        ctgError("fail to get the %dth SCtgFetch, total:%d", tReq->msgIdx, (int32_t)taosArrayGetSize(pCtx->pFetchs));
        CTG_ERR_RET(TSDB_CODE_CTG_INTERNAL_ERROR);
      }
      SMetaRes* pRes = taosArrayGet(pCtx->pResList, pFetch->resIdx + i);
      if (NULL == pRes) {
        ctgError("fail to get the %dth SMetaRes, total:%d", pFetch->resIdx + i,
                 (int32_t)taosArrayGetSize(pCtx->pResList));
        CTG_ERR_RET(TSDB_CODE_CTG_INTERNAL_ERROR);
      }

      pRes->pRes = pNewVg;
    } else {
      res.pRes = pNewVg;
      if (NULL == taosArrayPush(pCtx->pResList, &res)) {
        CTG_ERR_RET(terrno);
      }
    }
  }

  CTG_RET(code);
}

int32_t ctgGetVgIdsFromHashValue(SCatalog* pCtg, SDBVgInfo* dbInfo, char* dbFName, const char* pTbs[], int32_t tbNum,
                                 int32_t* vgId) {
  int32_t code = 0;
  CTG_ERR_RET(ctgMakeVgArray(dbInfo, dbFName, true));

  int32_t vgNum = taosArrayGetSize(dbInfo->vgArray);
  if (vgNum <= 0) {
    ctgError("db vgroup cache invalid, db:%s, vgroup number:%d", dbFName, vgNum);
    CTG_ERR_RET(TSDB_CODE_TSC_DB_NOT_SELECTED);
  }

  SVgroupInfo* vgInfo = NULL;
  char         tbFullName[TSDB_TABLE_FNAME_LEN];
  (void)snprintf(tbFullName, sizeof(tbFullName), "%s.", dbFName);
  int32_t offset = strlen(tbFullName);

  for (int32_t i = 0; i < tbNum; ++i) {
    (void)snprintf(tbFullName + offset, sizeof(tbFullName) - offset, "%s", pTbs[i]);
    uint32_t hashValue = taosGetTbHashVal(tbFullName, (uint32_t)strlen(tbFullName), dbInfo->hashMethod,
                                          dbInfo->hashPrefix, dbInfo->hashSuffix);

    vgInfo = taosArraySearch(dbInfo->vgArray, &hashValue, ctgHashValueComp, TD_EQ);
    if (NULL == vgInfo) {
      ctgError("no hash range found for hash value [%u], db:%s, numOfVgId:%d", hashValue, dbFName,
               (int32_t)taosArrayGetSize(dbInfo->vgArray));
      CTG_ERR_RET(TSDB_CODE_CTG_INTERNAL_ERROR);
    }

    vgId[i] = vgInfo->vgId;

    ctgDebug("tb:%s, get vgId:%d", tbFullName, vgInfo->vgId);
  }

  CTG_RET(code);
}

int32_t ctgStbVersionSearchCompare(const void* key1, const void* key2) {
  if (*(uint64_t*)key1 < ((SSTableVersion*)key2)->suid) {
    return -1;
  } else if (*(uint64_t*)key1 > ((SSTableVersion*)key2)->suid) {
    return 1;
  } else {
    return 0;
  }
}

int32_t ctgDbCacheInfoSearchCompare(const void* key1, const void* key2) {
  if (*(int64_t*)key1 < ((SDbCacheInfo*)key2)->dbId) {
    return -1;
  } else if (*(int64_t*)key1 > ((SDbCacheInfo*)key2)->dbId) {
    return 1;
  } else {
    return 0;
  }
}

int32_t ctgViewVersionSearchCompare(const void* key1, const void* key2) {
  if (*(uint64_t*)key1 < ((SViewVersion*)key2)->viewId) {
    return -1;
  } else if (*(uint64_t*)key1 > ((SViewVersion*)key2)->viewId) {
    return 1;
  } else {
    return 0;
  }
}

int32_t ctgTSMAVersionSearchCompare(const void* key1, const void* key2) {
  if (*(uint64_t*)key1 < ((STSMAVersion*)key2)->tsmaId) {
    return -1;
  } else if (*(uint64_t*)key1 > ((STSMAVersion*)key2)->tsmaId) {
    return 1;
  } else {
    return 0;
  }
}

int32_t ctgStbVersionSortCompare(const void* key1, const void* key2) {
  if (((SSTableVersion*)key1)->suid < ((SSTableVersion*)key2)->suid) {
    return -1;
  } else if (((SSTableVersion*)key1)->suid > ((SSTableVersion*)key2)->suid) {
    return 1;
  } else {
    return 0;
  }
}

int32_t ctgDbCacheInfoSortCompare(const void* key1, const void* key2) {
  if (((SDbCacheInfo*)key1)->dbId < ((SDbCacheInfo*)key2)->dbId) {
    return -1;
  } else if (((SDbCacheInfo*)key1)->dbId > ((SDbCacheInfo*)key2)->dbId) {
    return 1;
  } else {
    return 0;
  }
}

int32_t ctgViewVersionSortCompare(const void* key1, const void* key2) {
  if (((SViewVersion*)key1)->viewId < ((SViewVersion*)key2)->viewId) {
    return -1;
  } else if (((SViewVersion*)key1)->viewId > ((SViewVersion*)key2)->viewId) {
    return 1;
  } else {
    return 0;
  }
}

int32_t ctgTSMAVersionSortCompare(const void* key1, const void* key2) {
  if (((STSMAVersion*)key1)->tsmaId < ((STSMAVersion*)key2)->tsmaId) {
    return -1;
  } else if (((STSMAVersion*)key1)->tsmaId > ((STSMAVersion*)key2)->tsmaId) {
    return 1;
  } else {
    return 0;
  }
}

int32_t ctgMakeVgArray(SDBVgInfo* dbInfo, const char* dbName, bool isFullName) {
  __compar_fn_t sortFunc = ctgVgInfoComp;
  if (dbName) {
    const char*   realDbName = dbName;
    SName         name = {0};
    if (isFullName) {
      int32_t code = tNameFromString(&name, dbName, T_NAME_ACCT | T_NAME_DB);
      CTG_ERR_RET(code);
      realDbName = name.dbname;
    }
    if (IS_SYS_DBNAME(realDbName)) sortFunc = ctgVgInfoIdComp;
  }
  return ctgMakeVgArraySortBy(dbInfo, sortFunc);
}

int32_t ctgMakeVgArraySortBy(SDBVgInfo* dbInfo, __compar_fn_t sort_func) {
  if (NULL == dbInfo) {
    return TSDB_CODE_SUCCESS;
  }

  if (dbInfo->vgHash && NULL == dbInfo->vgArray) {
    int32_t vgSize = taosHashGetSize(dbInfo->vgHash);
    dbInfo->vgArray = taosArrayInit(vgSize, sizeof(SVgroupInfo));
    if (NULL == dbInfo->vgArray) {
      CTG_ERR_RET(terrno);
    }

    void* pIter = taosHashIterate(dbInfo->vgHash, NULL);
    while (pIter) {
      if (NULL == taosArrayPush(dbInfo->vgArray, pIter)) {
        taosHashCancelIterate(dbInfo->vgHash, pIter);
        CTG_ERR_RET(terrno);
      }

      pIter = taosHashIterate(dbInfo->vgHash, pIter);
    }

    taosArraySort(dbInfo->vgArray, sort_func);
  }

  return TSDB_CODE_SUCCESS;
}

int32_t ctgCloneVgInfo(SDBVgInfo* src, SDBVgInfo** dst) {
  CTG_ERR_RET(ctgMakeVgArray(src, NULL, false));

  *dst = taosMemoryMalloc(sizeof(SDBVgInfo));
  if (NULL == *dst) {
    qError("malloc %d failed", (int32_t)sizeof(SDBVgInfo));
    CTG_ERR_RET(terrno);
  }

  TAOS_MEMCPY(*dst, src, sizeof(SDBVgInfo));

  size_t hashSize = taosHashGetSize(src->vgHash);
  (*dst)->vgHash = taosHashInit(hashSize, taosGetDefaultHashFunction(TSDB_DATA_TYPE_INT), true, HASH_ENTRY_LOCK);
  if (NULL == (*dst)->vgHash) {
    qError("taosHashInit %d failed", (int32_t)hashSize);
    taosMemoryFreeClear(*dst);
    CTG_ERR_RET(terrno);
  }

  int32_t* vgId = NULL;
  void*    pIter = taosHashIterate(src->vgHash, NULL);
  while (pIter) {
    vgId = taosHashGetKey(pIter, NULL);

    if (taosHashPut((*dst)->vgHash, (void*)vgId, sizeof(int32_t), pIter, sizeof(SVgroupInfo))) {
      qError("taosHashPut failed, hashSize:%d", (int32_t)hashSize);
      taosHashCancelIterate(src->vgHash, pIter);
      taosHashCleanup((*dst)->vgHash);
      taosMemoryFreeClear(*dst);
      CTG_ERR_RET(terrno);
    }

    pIter = taosHashIterate(src->vgHash, pIter);
  }

  if (src->vgArray) {
    (*dst)->vgArray = taosArrayDup(src->vgArray, NULL);
    if (NULL == (*dst)->vgArray) {
      taosHashCleanup((*dst)->vgHash);
      taosMemoryFreeClear(*dst);
      CTG_ERR_RET(terrno);
    }
  }

  return TSDB_CODE_SUCCESS;
}

// Merge vchild-specific data (own extension columns/tags, col/tag refs, rversion) into a
// caller-owned tbMeta that currently holds the pure (v)stb schema.
//
// The block is realloc'd; own column schemas (colId >= TSDB_VCHILD_OWN_COL_ID_BASE) are
// inserted into the schema area right behind the existing columns and own tag schemas
// right behind the existing tags (tag schemas are shifted back), and
// tableInfo.numOfColumns/numOfTags are bumped accordingly. If the meta carries a
// schemaExt area it is extended with zeroed entries for the own columns so the packed
// layout stays consistent with TABLE_META_FULL_SIZE()/tableMetaResetPointers(). On
// success the merged meta reports numOfOwnCols/numOfOwnTags == 0 and
// ownSchemas/ownTagSchemas == NULL: own columns/tags become ordinary trailing
// columns/tags and the result is indistinguishable from a meta built without them.
//
// *ppTbMeta must be caller-owned (a fresh msg-built meta or a cache clone), NEVER a
// pointer into the catalog cache. Ref arrays are memcpy'd (ownership of tagCondJson
// strings transfers to the merged meta, same as the previous inline merge code).
// With numOfOwnCols == 0 && numOfOwnTags == 0 the result is byte-identical to the
// previous inline merge.
int32_t ctgMergeVctbOwnMeta(STableMeta** ppTbMeta, const SVCTableMeta* pVctbMeta) {
  if (NULL == ppTbMeta || NULL == *ppTbMeta || NULL == pVctbMeta) {
    qError("invalid input param, ppTbMeta:%p, pVctbMeta:%p", (void*)ppTbMeta, (void*)pVctbMeta);
    return TSDB_CODE_INVALID_PARA;
  }
  if (pVctbMeta->numOfOwnCols < 0 || (pVctbMeta->numOfOwnCols > 0 && NULL == pVctbMeta->ownSchemas) ||
      pVctbMeta->numOfOwnTags < 0 || (pVctbMeta->numOfOwnTags > 0 && NULL == pVctbMeta->ownTagSchemas) ||
      pVctbMeta->numOfColRefs < 0 || (pVctbMeta->numOfColRefs > 0 && NULL == pVctbMeta->colRef) ||
      pVctbMeta->numOfTagRefs < 0 || (pVctbMeta->numOfTagRefs > 0 && NULL == pVctbMeta->tagRef) ||
      // ownSchemaExt is optional, but a non-NULL ext with zero own columns is an inconsistent
      // state that the count-based sizing below cannot represent
      (NULL != pVctbMeta->ownSchemaExt && pVctbMeta->numOfOwnCols <= 0)) {
    qError("invalid vctb meta, numOfOwnCols:%d, ownSchemas:%p, numOfOwnTags:%d, ownTagSchemas:%p, numOfColRefs:%d, "
           "colRef:%p, numOfTagRefs:%d, tagRef:%p, ownSchemaExt:%p",
           pVctbMeta->numOfOwnCols, (void*)pVctbMeta->ownSchemas, pVctbMeta->numOfOwnTags,
           (void*)pVctbMeta->ownTagSchemas, pVctbMeta->numOfColRefs, (void*)pVctbMeta->colRef,
           pVctbMeta->numOfTagRefs, (void*)pVctbMeta->tagRef, (void*)pVctbMeta->ownSchemaExt);
    return TSDB_CODE_INVALID_PARA;
  }

  STableMeta* pTbMeta = *ppTbMeta;
  int32_t     numOfCols = pTbMeta->tableInfo.numOfColumns;
  int32_t     numOfTags = pTbMeta->tableInfo.numOfTags;
  int32_t     numOfOwnCols = pVctbMeta->numOfOwnCols;
  int32_t     numOfOwnTags = pVctbMeta->numOfOwnTags;
  int32_t     ownSchemaSize = numOfOwnCols * (int32_t)sizeof(SSchema);
  int32_t     ownTagSchemaSize = numOfOwnTags * (int32_t)sizeof(SSchema);
  int32_t     colRefSize = pVctbMeta->numOfColRefs * (int32_t)sizeof(SColRef);
  int32_t     tagRefSize =
      (pVctbMeta->tagRef && pVctbMeta->numOfTagRefs > 0) ? pVctbMeta->numOfTagRefs * (int32_t)sizeof(SColRef) : 0;

  if (numOfCols + numOfOwnCols > TSDB_MAX_COLUMNS) {
    qError("too many columns after merging vchild own columns, cols:%d, ownCols:%d, max:%d", numOfCols, numOfOwnCols,
           TSDB_MAX_COLUMNS);
    return TSDB_CODE_TSC_INVALID_VALUE;
  }
  if (numOfTags + numOfOwnTags > TSDB_MAX_TAGS) {
    qError("too many tags after merging vchild own tags, tags:%d, ownTags:%d, max:%d", numOfTags, numOfOwnTags,
           TSDB_MAX_TAGS);
    return TSDB_CODE_TSC_INVALID_VALUE;
  }

  int32_t metaSize = sizeof(STableMeta) + (numOfCols + numOfTags) * (int32_t)sizeof(SSchema);
  int32_t schemaExtSize = 0;
  if (withExtSchema(pTbMeta->tableType) && pTbMeta->schemaExt) {
    schemaExtSize = numOfCols * (int32_t)sizeof(SSchemaExt);
  }
  // Own-column ext (typeMod) is independent of whether the vstb itself carries a schemaExt: a
  // vchild whose vstb has no decimal columns can still own decimal columns. The merged schemaExt
  // must be position-aligned with schema[] as [vstb cols ext][own cols ext] and must always cover
  // the merged numOfColumns, because TABLE_META_FULL_SIZE()/tableMetaResetPointers() size the ext
  // area as numOfColumns entries:
  //  - vstb has ext: the ext area is extended with numOfOwnCols slots regardless of whether the
  //    own columns carry ext of their own (zero-filled when they do not). Skipping those slots
  //    under-allocates the block, and cloneTableMeta() then reads numOfOwnCols * sizeof(SSchemaExt)
  //    bytes past it (ASAN heap-buffer-overflow).
  //  - vstb has no ext but own columns do: the vstb's numOfCols slots still must be allocated and
  //    zeroed so the own ext lands at the right offset  -  the ext area in that case is
  //    (numOfCols + numOfOwnCols) entries, not just the own ones (otherwise the memset below writes
  //    past the realloc'd block and corrupts the heap).
  bool ownColHasExt = (pVctbMeta->ownSchemaExt != NULL);
  int32_t ownExtSize = 0;
  if (schemaExtSize > 0) {
    ownExtSize = numOfOwnCols * (int32_t)sizeof(SSchemaExt);
  } else if (ownColHasExt) {
    ownExtSize = (numOfCols + numOfOwnCols) * (int32_t)sizeof(SSchemaExt);
  }

  STableMeta* pNew = taosMemoryRealloc(
      pTbMeta, metaSize + ownSchemaSize + ownTagSchemaSize + schemaExtSize + ownExtSize + colRefSize + tagRefSize);
  if (NULL == pNew) {
    qError("realloc size[%d] failed since %s",
           metaSize + ownSchemaSize + ownTagSchemaSize + schemaExtSize + ownExtSize + colRefSize + tagRefSize,
           tstrerror(terrno));
    return terrno;
  }
  pTbMeta = pNew;
  *ppTbMeta = pNew;

  char* pBase = (char*)pTbMeta;
  // The schemaExt area sits right behind the schema area. After merge it must hold
  // [vstb cols ext][own cols ext] (position-aligned with schema[]). Three cases:
  //  - vstb has ext + own has ext: move vstb ext back, then copy own ext behind it.
  //  - vstb has ext + own has no ext: move vstb ext back, then zero the own ext slots behind it.
  //  - vstb has no ext + own has ext: zero the vstb slots, then copy own ext behind them.
  int32_t totalExtSize = schemaExtSize + ownExtSize;
  if (totalExtSize > 0) {
    char* pExtBase = pBase + metaSize + ownSchemaSize + ownTagSchemaSize;
    if (ownSchemaSize + ownTagSchemaSize > 0 && schemaExtSize > 0) {
      memmove(pExtBase, pBase + metaSize, schemaExtSize);
    }
    if (schemaExtSize == 0 && ownExtSize > 0) {
      // vstb had no ext: its numOfCols slots must exist (zeroed) so own ext stays aligned.
      memset(pExtBase, 0, numOfCols * (int32_t)sizeof(SSchemaExt));
    }
    if (ownExtSize > 0) {
      // Own ext lands right behind the vstb's ext slots. When the vstb has its own ext
      // (schemaExtSize > 0) that offset is schemaExtSize; when it does not, the vstb's
      // numOfCols zeroed placeholders fill the same role, so the offset is numOfCols slots.
      int32_t ownExtOffset = (schemaExtSize > 0) ? schemaExtSize : numOfCols * (int32_t)sizeof(SSchemaExt);
      SSchemaExt* pOwnExtDst = (SSchemaExt*)(pExtBase + ownExtOffset);
      if (ownColHasExt) {
        for (int32_t i = 0; i < numOfOwnCols; ++i) {
          pOwnExtDst[i].typeMod = pVctbMeta->ownSchemaExt[i].typeMod;
        }
      } else {
        // vstb has ext but own columns do not: keep their ext slots zeroed so the ext area
        // still covers the merged numOfColumns.
        memset(pOwnExtDst, 0, numOfOwnCols * (int32_t)sizeof(SSchemaExt));
      }
    }
    pTbMeta->schemaExt = (SSchemaExt*)pExtBase;
  } else {
    pTbMeta->schemaExt = NULL;
  }

  // Shift the tag schemas behind the own columns and drop the own column schemas into
  // the gap, so the schema area stays [columns][own columns][tags][own tags].
  if (ownSchemaSize > 0) {
    if (numOfTags > 0) {
      memmove(&pTbMeta->schema[numOfCols + numOfOwnCols], &pTbMeta->schema[numOfCols],
              numOfTags * (int32_t)sizeof(SSchema));
    }
    memcpy(&pTbMeta->schema[numOfCols], pVctbMeta->ownSchemas, ownSchemaSize);
    pTbMeta->tableInfo.numOfColumns = numOfCols + numOfOwnCols;
    for (int32_t i = 0; i < numOfOwnCols; ++i) {
      pTbMeta->tableInfo.rowSize += pVctbMeta->ownSchemas[i].bytes;
    }
  }
  if (ownTagSchemaSize > 0) {
    memcpy(&pTbMeta->schema[numOfCols + numOfOwnCols + numOfTags], pVctbMeta->ownTagSchemas, ownTagSchemaSize);
    pTbMeta->tableInfo.numOfTags = numOfTags + numOfOwnTags;
  }

  char* pCursor = pBase + metaSize + ownSchemaSize + ownTagSchemaSize + schemaExtSize + ownExtSize;
  pTbMeta->numOfColRefs = pVctbMeta->numOfColRefs;
  if (colRefSize > 0) {
    pTbMeta->colRef = (SColRef*)pCursor;
    memcpy(pTbMeta->colRef, pVctbMeta->colRef, colRefSize);
  } else {
    pTbMeta->colRef = NULL;
  }
  pTbMeta->numOfTagRefs = pVctbMeta->numOfTagRefs;
  if (tagRefSize > 0) {
    pTbMeta->tagRef = (SColRef*)(pCursor + colRefSize);
    memcpy(pTbMeta->tagRef, pVctbMeta->tagRef, tagRefSize);
  } else {
    pTbMeta->tagRef = NULL;
  }
  pTbMeta->rversion = pVctbMeta->rversion;
  // Own columns/tags were merged into the schema area; keep the head fields cleared so
  // the result stays compatible with cloneTableMeta()/TABLE_META_FULL_SIZE(). ownSchemaExt
  // must be cleared too: it still points into the caller's SVCTableMeta tail block, which is
  // freed right after merge returns (catalog.c cache-miss path)  -  leaving it set would be a
  // dangling pointer on every merged per-child meta.
  pTbMeta->numOfOwnCols = 0;
  pTbMeta->ownSchemas = NULL;
  pTbMeta->ownSchemaExt = NULL;
  pTbMeta->numOfOwnTags = 0;
  pTbMeta->ownTagSchemas = NULL;

  return TSDB_CODE_SUCCESS;
}

int32_t ctgCloneMetaOutput(STableMetaOutput* output, STableMetaOutput** pOutput) {
  int32_t code = 0;
  *pOutput = taosMemoryMalloc(sizeof(STableMetaOutput));
  if (NULL == *pOutput) {
    qError("malloc %d failed", (int32_t)sizeof(STableMetaOutput));
    CTG_ERR_RET(terrno);
  }

  TAOS_MEMCPY(*pOutput, output, sizeof(STableMetaOutput));

  if (output->vctbMeta) {
    int32_t metaSize = sizeof(SVCTableMeta);
    int32_t colRefSize = 0;
    int32_t tagRefSize = 0;
    int32_t ownSchemaSize = 0;
    int32_t ownTagSchemaSize = 0;
    if (hasColRef(output->vctbMeta->tableType) && output->vctbMeta->colRef) {
      colRefSize = output->vctbMeta->numOfColRefs * sizeof(SColRef);
    }
    if (hasTagRef(output->vctbMeta->tableType) && output->vctbMeta->tagRef && output->vctbMeta->numOfTagRefs > 0) {
      tagRefSize = output->vctbMeta->numOfTagRefs * sizeof(SColRef);
    }
    if (output->vctbMeta->numOfOwnCols > 0 && output->vctbMeta->ownSchemas) {
      ownSchemaSize = output->vctbMeta->numOfOwnCols * sizeof(SSchema);
    }
    int32_t ownSchemaExtSize = (output->vctbMeta->numOfOwnCols > 0 && output->vctbMeta->ownSchemaExt != NULL)
                                   ? output->vctbMeta->numOfOwnCols * sizeof(SSchemaExt)
                                   : 0;
    if (output->vctbMeta->numOfOwnTags > 0 && output->vctbMeta->ownTagSchemas) {
      ownTagSchemaSize = output->vctbMeta->numOfOwnTags * sizeof(SSchema);
    }
    (*pOutput)->vctbMeta =
        taosMemoryMalloc(metaSize + colRefSize + tagRefSize + ownSchemaSize + ownSchemaExtSize + ownTagSchemaSize);
    if (NULL == (*pOutput)->vctbMeta) {
      qError("malloc %d failed", (int32_t)sizeof(STableMetaOutput));
      taosMemoryFreeClear(*pOutput);
      CTG_ERR_RET(terrno);
    }

    TAOS_MEMCPY((*pOutput)->vctbMeta, output->vctbMeta, metaSize);
    (*pOutput)->vctbMeta->seriesEntries = NULL;
    memset(&(*pOutput)->vctbMeta->referenceExt, 0, sizeof((*pOutput)->vctbMeta->referenceExt));
    if (colRefSize > 0) {
      (*pOutput)->vctbMeta->colRef = (SColRef*)((char*)(*pOutput)->vctbMeta + metaSize);
      TAOS_MEMCPY((*pOutput)->vctbMeta->colRef, output->vctbMeta->colRef, colRefSize);
      code = queryCloneColRefTagConds(output->vctbMeta->colRef, output->vctbMeta->numOfColRefs,
                                      (*pOutput)->vctbMeta->colRef);
      if (TSDB_CODE_SUCCESS != code) {
        queryFreeTableMeta((STableMeta*)(*pOutput)->vctbMeta);
        taosMemoryFreeClear(*pOutput);
        CTG_ERR_RET(code);
      }
    } else {
      (*pOutput)->vctbMeta->colRef = NULL;
    }
    if (tagRefSize > 0) {
      (*pOutput)->vctbMeta->tagRef = (SColRef*)((char*)(*pOutput)->vctbMeta + metaSize + colRefSize);
      TAOS_MEMCPY((*pOutput)->vctbMeta->tagRef, output->vctbMeta->tagRef, tagRefSize);
      code = queryCloneColRefTagConds(output->vctbMeta->tagRef, output->vctbMeta->numOfTagRefs,
                                      (*pOutput)->vctbMeta->tagRef);
      if (TSDB_CODE_SUCCESS != code) {
        queryFreeTableMeta((STableMeta*)(*pOutput)->vctbMeta);
        taosMemoryFreeClear(*pOutput);
        CTG_ERR_RET(code);
      }
    } else {
      (*pOutput)->vctbMeta->tagRef = NULL;
    }
    if (ownSchemaSize > 0) {
      (*pOutput)->vctbMeta->ownSchemas =
          (SSchema*)((char*)(*pOutput)->vctbMeta + metaSize + colRefSize + tagRefSize);
      TAOS_MEMCPY((*pOutput)->vctbMeta->ownSchemas, output->vctbMeta->ownSchemas, ownSchemaSize);
    } else {
      (*pOutput)->vctbMeta->numOfOwnCols = 0;
      (*pOutput)->vctbMeta->ownSchemas = NULL;
    }
    if (ownSchemaExtSize > 0) {
      (*pOutput)->vctbMeta->ownSchemaExt = (SSchemaExt*)((char*)(*pOutput)->vctbMeta + metaSize + colRefSize +
                                                          tagRefSize + ownSchemaSize);
      TAOS_MEMCPY((*pOutput)->vctbMeta->ownSchemaExt, output->vctbMeta->ownSchemaExt, ownSchemaExtSize);
    } else {
      (*pOutput)->vctbMeta->ownSchemaExt = NULL;
    }
    if (ownTagSchemaSize > 0) {
      (*pOutput)->vctbMeta->ownTagSchemas = (SSchema*)((char*)(*pOutput)->vctbMeta + metaSize + colRefSize +
                                                        tagRefSize + ownSchemaSize + ownSchemaExtSize);
      TAOS_MEMCPY((*pOutput)->vctbMeta->ownTagSchemas, output->vctbMeta->ownTagSchemas, ownTagSchemaSize);
    } else {
      (*pOutput)->vctbMeta->numOfOwnTags = 0;
      (*pOutput)->vctbMeta->ownTagSchemas = NULL;
    }
    code = tCloneVtableReferenceExt(&output->vctbMeta->referenceExt, &(*pOutput)->vctbMeta->referenceExt);
    if (code != TSDB_CODE_SUCCESS) {
      queryFreeTableMeta((STableMeta*)(*pOutput)->vctbMeta);
      taosMemoryFreeClear(*pOutput);
      CTG_ERR_RET(code);
    }
    code = queryCloneSeriesEntries(output->vctbMeta->seriesEntries, output->vctbMeta->numOfSeries,
                                   &(*pOutput)->vctbMeta->seriesEntries);
    if (TSDB_CODE_SUCCESS != code) {
      queryFreeTableMeta((STableMeta*)(*pOutput)->vctbMeta);
      taosMemoryFreeClear(*pOutput);
      CTG_ERR_RET(code);
    }
    if (NULL == (*pOutput)->vctbMeta->seriesEntries) {
      (*pOutput)->vctbMeta->numOfSeries = 0;
    }
  }

  if (output->tbMeta) {
    int32_t code2 = cloneTableMeta(output->tbMeta, &(*pOutput)->tbMeta);
    if (TSDB_CODE_SUCCESS != code2) {
      queryFreeTableMeta((STableMeta*)(*pOutput)->vctbMeta);
      taosMemoryFreeClear(*pOutput);
      CTG_ERR_RET(code2);
    }
  }

  return TSDB_CODE_SUCCESS;
}

int32_t ctgCloneTableIndex(SArray* pIndex, SArray** pRes) {
  if (NULL == pIndex) {
    *pRes = NULL;
    return TSDB_CODE_SUCCESS;
  }

  int32_t num = taosArrayGetSize(pIndex);
  *pRes = taosArrayInit(num, sizeof(STableIndexInfo));
  if (NULL == *pRes) {
    CTG_ERR_RET(terrno);
  }

  for (int32_t i = 0; i < num; ++i) {
    STableIndexInfo* pInfo = taosArrayGet(pIndex, i);
    if (NULL == pInfo) {
      qError("fail to get the %dth STableIndexInfo, total:%d", i, (int32_t)taosArrayGetSize(pIndex));
      CTG_ERR_RET(TSDB_CODE_CTG_INTERNAL_ERROR);
    }
    pInfo = taosArrayPush(*pRes, pInfo);
    if (NULL == pInfo) {
      CTG_ERR_RET(terrno);
    }
    pInfo->expr = taosStrdup(pInfo->expr);
    if (NULL == pInfo->expr) {
      CTG_ERR_RET(terrno);
    }
  }

  return TSDB_CODE_SUCCESS;
}

int32_t ctgUpdateSendTargetInfo(SMsgSendInfo* pMsgSendInfo, int32_t msgType, char* dbFName, int32_t vgId) {
  if (msgType == TDMT_VND_TABLE_META || msgType == TDMT_VND_TABLE_CFG || msgType == TDMT_VND_BATCH_META ||
      msgType == TDMT_VND_TABLE_NAME || msgType == TDMT_VND_VSTB_REF_DBS) {
    pMsgSendInfo->target.type = TARGET_TYPE_VNODE;
    pMsgSendInfo->target.vgId = vgId;
    pMsgSendInfo->target.dbFName = taosStrdup(dbFName);
    if (NULL == pMsgSendInfo->target.dbFName) {
      CTG_ERR_RET(terrno);
    }
  } else if (msgType == TDMT_SND_BATCH_META) {
    pMsgSendInfo->target.type = TARGET_TYPE_OTHER;
  } else {
    pMsgSendInfo->target.type = TARGET_TYPE_MNODE;
  }

  return TSDB_CODE_SUCCESS;
}

int32_t ctgGetTablesReqNum(SArray* pList) {
  if (NULL == pList) {
    return 0;
  }

  int32_t total = 0;
  int32_t n = taosArrayGetSize(pList);
  for (int32_t i = 0; i < n; ++i) {
    STablesReq* pReq = taosArrayGet(pList, i);
    if (NULL == pReq) {
      qError("fail to get the %dth STablesReq, total:%d", i, (int32_t)taosArrayGetSize(pList));
      CTG_ERR_RET(TSDB_CODE_CTG_INTERNAL_ERROR);
    }

    total += taosArrayGetSize(pReq->pTables);
  }

  return total;
}

int32_t ctgAddFetch(SArray** pFetchs, int32_t dbIdx, int32_t tbIdx, int32_t* fetchIdx, int32_t resIdx, int32_t flag) {
  if (NULL == (*pFetchs)) {
    *pFetchs = taosArrayInit(CTG_DEFAULT_FETCH_NUM, sizeof(SCtgFetch));
    if (NULL == *pFetchs) {
      CTG_ERR_RET(terrno);
    }
  }

  SCtgFetch fetch = {0};
  fetch.dbIdx = dbIdx;
  fetch.tbIdx = tbIdx;
  fetch.fetchIdx = (*fetchIdx)++;
  fetch.resIdx = resIdx;
  fetch.flag = flag;

  if (NULL == taosArrayPush(*pFetchs, &fetch)) {
    CTG_ERR_RET(terrno);
  }

  return TSDB_CODE_SUCCESS;
}

int32_t ctgGetFetchName(SArray* pNames, SCtgFetch* pFetch, SName** ppName) {
  STablesReq* pReq = (STablesReq*)taosArrayGet(pNames, pFetch->dbIdx);
  if (NULL == pReq) {
    qError("fail to get the %dth db request in pNames, dbNum:%d", pFetch->dbIdx,
           (int32_t)taosArrayGetSize(pNames));
    return TSDB_CODE_CTG_INTERNAL_ERROR;
  }

  *ppName = (SName*)taosArrayGet(pReq->pTables, pFetch->tbIdx);
  if (NULL == *ppName) {
    qError("fail to get the %dth tb in pTables, tbNum:%d", pFetch->tbIdx, (int32_t)taosArrayGetSize(pReq->pTables));
    return TSDB_CODE_CTG_INTERNAL_ERROR;
  }

  return TSDB_CODE_SUCCESS;
}

static int32_t ctgCloneDbVgroup(void* pSrc, void** ppDst) {
#if 0
  if (NULL == pSrc) {
    *ppDst = NULL;
    return TSDB_CODE_SUCCESS;
  }
  
  *ppDst = taosArrayDup((const SArray*)pSrc, NULL); 
  return (*ppDst) ? TSDB_CODE_SUCCESS : terrno;
#else
  return TSDB_CODE_CTG_INTERNAL_ERROR;
#endif
}

static void ctgFreeDbVgroup(void* p) { taosArrayDestroy((SArray*)((SMetaRes*)p)->pRes); }
static void ctgFreeExtSourceInfoPRes(void* p) {
  SExtSourceInfo* pInfo = (SExtSourceInfo*)((SMetaRes*)p)->pRes;
  if (NULL != pInfo) {
    extCapDestroy(&pInfo->capability);
    taosMemoryFree(pInfo);
  }
}
static void ctgFreeExtTableMetaPRes(void* p) {
  SMetaRes* pRes = (SMetaRes*)p;
  if (NULL == pRes) {
    return;
  }
  extConnectorFreeTableSchema((SExtTableMeta*)pRes->pRes);
  taosMemoryFreeClear(pRes->errMsg);
}

int32_t ctgCloneDbCfgInfo(void* pSrc, SDbCfgInfo** ppDst) {
  SDbCfgInfo* pDst = taosMemoryMalloc(sizeof(SDbCfgInfo));
  if (NULL == pDst) {
    return terrno;
  }

  TAOS_MEMCPY(pDst, pSrc, sizeof(SDbCfgInfo));
  if (((SDbCfgInfo*)pSrc)->pRetensions) {
    pDst->pRetensions = taosArrayDup(((SDbCfgInfo*)pSrc)->pRetensions, NULL);
    if (NULL == pDst->pRetensions) {
      taosMemoryFree(pDst);
      return terrno;
    }
  }

  *ppDst = pDst;

  return TSDB_CODE_SUCCESS;
}

static void ctgFreeDbCfgInfo(void* p) {
  SDbCfgInfo* pDst = (SDbCfgInfo*)((SMetaRes*)p)->pRes;
  freeDbCfgInfo(pDst);
}

static int32_t ctgCloneDbInfo(void* pSrc, void** ppDst) {
#if 0
  SDbInfo* pDst = taosMemoryMalloc(sizeof(SDbInfo));
  if (NULL == pDst) {
    return terrno;
  }
  
  TAOS_MEMCPY(pDst, pSrc, sizeof(SDbInfo));
  
  return TSDB_CODE_SUCCESS;
#else
  return TSDB_CODE_CTG_INTERNAL_ERROR;
#endif
}

static void ctgFreeDbInfo(void* p) { taosMemoryFree(((SMetaRes*)p)->pRes); }

// static void* ctgCloneTableMeta(void* pSrc) {
//   STableMeta* pMeta = pSrc;
//   int32_t total = pMeta->tableInfo.numOfColumns + pMeta->tableInfo.numOfTags;
//   STableMeta* pDst = taosMemoryMalloc(sizeof(STableMeta));
//   if (NULL == pDst) {
//     return NULL;
//   }
//   void* pSchema = taosMemoryMalloc(total * sizeof(SSchema));
//   if (NULL == pSchema) {
//     taosMemoryFree(pDst);
//     return NULL;
//   }
//   void* pSchemaExt = taosMemoryMalloc(pMeta->tableInfo.numOfColumns * sizeof(SSchemaExt));
//   if (NULL == pSchemaExt) {
//     taosMemoryFree(pSchema);
//     taosMemoryFree(pDst);
//     return NULL;
//   }
//   memcpy(pDst, pSrc, sizeof(STableMeta));
//   pDst->schema = pSchema;
//   pDst->schemaExt = pSchemaExt;
//   memcpy(pDst->schema, pMeta->schema, total * sizeof(SSchema));
//   memcpy(pDst->schemaExt, pMeta->schemaExt, pMeta->tableInfo.numOfColumns * sizeof(SSchemaExt));
//   return pDst;
// }

static void ctgFreeTableMeta(void* p) {
  SMetaRes* pRes = (SMetaRes*)p;
  queryFreeTableMeta(pRes->pRes);
  pRes->pRes = NULL;
}

static int32_t ctgCloneVgroupInfo(void* pSrc, void** ppDst) {
#if 0
  SVgroupInfo* pDst = taosMemoryMalloc(sizeof(SVgroupInfo));
  if (NULL == pDst) {
    return NULL;
  }
  memcpy(pDst, pSrc, sizeof(SVgroupInfo));
  return pDst;
#else
  return TSDB_CODE_CTG_INTERNAL_ERROR;
#endif
}

static void ctgFreeVgroupInfo(void* p) { taosMemoryFree(((SMetaRes*)p)->pRes); }

static int32_t ctgCloneTableIndexs(void* pSrc, void** ppDst) {
#if 0
  return taosArrayDup((const SArray*)pSrc, NULL);
#else
  return TSDB_CODE_CTG_INTERNAL_ERROR;
#endif
}

static void ctgFreeTableIndexs(void* p) { taosArrayDestroy((SArray*)((SMetaRes*)p)->pRes); }

static int32_t ctgCloneFuncInfo(void* pSrc, void** ppDst) {
#if 0
  SFuncInfo* pDst = taosMemoryMalloc(sizeof(SFuncInfo));
  if (NULL == pDst) {
    return NULL;
  }
  memcpy(pDst, pSrc, sizeof(SFuncInfo));
  return pDst;
#else
  return TSDB_CODE_CTG_INTERNAL_ERROR;
#endif
}

static void ctgFreeFuncInfo(void* p) { taosMemoryFree(((SMetaRes*)p)->pRes); }

static int32_t ctgCloneIndexInfo(void* pSrc) {
#if 0
  SIndexInfo* pDst = taosMemoryMalloc(sizeof(SIndexInfo));
  if (NULL == pDst) {
    return NULL;
  }
  memcpy(pDst, pSrc, sizeof(SIndexInfo));
  return pDst;
#else
  return TSDB_CODE_CTG_INTERNAL_ERROR;
#endif
}

static void ctgFreeIndexInfo(void* p) { taosMemoryFree(((SMetaRes*)p)->pRes); }

static int32_t ctgCloneUserAuth(void* pSrc) {
#if 0
  bool* pDst = taosMemoryMalloc(sizeof(bool));
  if (NULL == pDst) {
    return NULL;
  }
  *pDst = *(bool*)pSrc;
  return pDst;
#else
  return TSDB_CODE_CTG_INTERNAL_ERROR;
#endif
}

static void ctgFreeUserAuth(void* p) { taosMemoryFree(((SMetaRes*)p)->pRes); }

static int32_t ctgCloneQnodeList(void* pSrc) {
#if 0
  return taosArrayDup((const SArray*)pSrc, NULL);
#else
  return TSDB_CODE_CTG_INTERNAL_ERROR;
#endif
}

static void ctgFreeQnodeList(void* p) { taosArrayDestroy((SArray*)((SMetaRes*)p)->pRes); }

// static void* ctgCloneTableCfg(void* pSrc) {
//   STableCfg* pDst = taosMemoryMalloc(sizeof(STableCfg));
//   if (NULL == pDst) {
//     return NULL;
//   }
//   memcpy(pDst, pSrc, sizeof(STableCfg));
//   return pDst;
// }

static void ctgFreeTableCfg(void* p) { taosMemoryFree(((SMetaRes*)p)->pRes); }

static int32_t ctgCloneDnodeList(void* pSrc) {
#if 0
  return taosArrayDup((const SArray*)pSrc, NULL);
#else
  return TSDB_CODE_CTG_INTERNAL_ERROR;
#endif
}

static void ctgFreeDnodeList(void* p) { taosArrayDestroy((SArray*)((SMetaRes*)p)->pRes); }

static int32_t ctgCloneViewMeta(void* pSrc) {
#if 0
  SViewMeta* pSrcMeta = pSrc;
  SViewMeta* pDst = taosMemoryMalloc(sizeof(SViewMeta));
  if (NULL == pDst) {
    return NULL;
  }
  pDst->user = tstrdup(pSrcMeta->user);
  pDst->querySql = tstrdup(pSrcMeta->querySql);
  pDst->pSchema = taosMemoryMalloc(pSrcMeta->numOfCols * sizeof(*pSrcMeta->pSchema));
  if (NULL == pDst->pSchema) {
    return pDst;
  }
  memcpy(pDst->pSchema, pSrcMeta->pSchema, pSrcMeta->numOfCols * sizeof(*pSrcMeta->pSchema));
  return pDst;
#else
  return TSDB_CODE_CTG_INTERNAL_ERROR;
#endif
}

static void ctgFreeViewMeta(void* p) {
  SViewMeta* pMeta = ((SMetaRes*)p)->pRes;
  if (NULL == pMeta) {
    return;
  }
  taosMemoryFree(pMeta->createUser);
  taosMemoryFree(pMeta->querySql);
  taosMemoryFree(pMeta->pSchema);
  taosMemoryFree(pMeta);
}

void ctgFreeTbTSMAInfo(void* p) {
  tFreeTableTSMAInfoRsp(((SMetaRes*)p)->pRes);
  taosMemoryFree(((SMetaRes*)p)->pRes);
}

void ctgFreeVStbRefDbs(void* p) {
  // `taosArrayDestroyEx()` already destroys the `SArray` object itself (including its `pData`),
  // so freeing `pRes` again would cause a double-free.
  taosArrayDestroyEx((SArray*)((SMetaRes*)p)->pRes, tDestroySVStbRefDbsRsp);
  ((SMetaRes*)p)->pRes = NULL;
}


int32_t ctgChkSetTbAuthRes(SCatalog* pCtg, SCtgAuthReq* req, SCtgAuthRsp* res) {
  int32_t          code = 0;
  STableMeta*      pMeta = NULL;
  SGetUserAuthRsp* pInfo = &req->authInfo;
  SHashObj*        pTbs = (PRIV_TBL_SELECT== req->singleType) ? pInfo->selectTbs : pInfo->insertTbs;
  char* stbName = NULL;

  char tbFName[TSDB_TABLE_FNAME_LEN];
  char dbFName[TSDB_DB_FNAME_LEN];
  code = tNameExtractFullName(&req->pRawReq->tbName, tbFName);
  if (code) {
    ctgError("tNameExtractFullName failed, error:%s, type:%d, dbName:%s, tname:%s", tstrerror(code),
             req->pRawReq->tbName.type, req->pRawReq->tbName.dbname, req->pRawReq->tbName.tname);
    CTG_ERR_RET(code);
  }

  (void)tNameGetFullDbName(&req->pRawReq->tbName, dbFName);

  while (true) {
    taosMemoryFreeClear(pMeta);

    char* pCond = taosHashGet(pTbs, tbFName, strlen(tbFName) + 1);
    if (pCond) {
      if (strlen(pCond) > 1) {
        CTG_ERR_JRET(nodesStringToNode(pCond, &res->pRawRes->pCond[AUTH_RES_BASIC]));
      }

      res->pRawRes->pass[AUTH_RES_BASIC] = true;
      goto _return;
    }

    if (stbName) {
      res->pRawRes->pass[AUTH_RES_BASIC] = false;
      goto _return;
    }

    CTG_ERR_JRET(ctgGetCachedTbMeta(pCtg, &req->pRawReq->tbName, &pMeta));
    if (NULL == pMeta) {
      if (req->onlyCache) {
        res->metaNotExists = true;
        ctgDebug("db:%s, tb:%s meta not in cache for auth", req->pRawReq->tbName.dbname, req->pRawReq->tbName.tname);
        goto _return;
      }

      SCtgTbMetaCtx ctx = {0};
      ctx.pName = (SName*)&req->pRawReq->tbName;
      ctx.flag = CTG_FLAG_UNKNOWN_STB | CTG_FLAG_SYNC_OP;

      CTG_ERR_JRET(ctgGetTbMeta(pCtg, req->pConn, &ctx, &pMeta));
    }

    if (TSDB_SUPER_TABLE == pMeta->tableType || TSDB_NORMAL_TABLE == pMeta->tableType || TSDB_VIRTUAL_NORMAL_TABLE == pMeta->tableType) {
      res->pRawRes->pass[AUTH_RES_BASIC] = false;
      goto _return;
    }

    if (TSDB_CHILD_TABLE == pMeta->tableType || TSDB_VIRTUAL_CHILD_TABLE == pMeta->tableType) {
      CTG_ERR_JRET(ctgGetCachedStbNameFromSuid(pCtg, dbFName, pMeta->suid, &stbName));
      if (NULL == stbName) {
        if (req->onlyCache) {
          res->metaNotExists = true;
          ctgDebug("suid:%" PRIu64 ", name not in cache for auth", pMeta->suid);
          goto _return;
        }

        continue;
      }

      (void)snprintf(tbFName, sizeof(tbFName), "%s.%s", dbFName, stbName);
      continue;
    }

    ctgError("invalid table type %d for %s", pMeta->tableType, tbFName);
    CTG_ERR_JRET(TSDB_CODE_INVALID_PARA);
  }

_return:

  taosMemoryFree(pMeta);
  taosMemoryFree(stbName);

  CTG_RET(code);
}

// Table meta used by the auth check of a table. The meta that a sub task of this very check has just fetched is used
// directly, so the result does not depend on the cache still holding it. Any other table (the super table of a child
// table) is looked up in the cache.
static int32_t ctgGetMetaForAuth(SCatalog* pCtg, SCtgAuthReq* req, SName* pSName, STableMeta** ppMeta) {
  if (NULL != req->pFetchedMeta && pSName == &req->pRawReq->tbName) {
    CTG_ERR_RET(cloneTableMeta(req->pFetchedMeta, ppMeta));
    return TSDB_CODE_SUCCESS;
  }

  return ctgGetCachedTbMeta(pCtg, pSName, ppMeta);
}

#if 0
static int32_t ctgChkSetTbAuthRsp(SCatalog* pCtg, SCtgAuthReq* req, SCtgAuthRsp* res) {
  int32_t          code = 0;
  STableMeta*      pMeta = NULL;
  SGetUserAuthRsp* pInfo = &req->authInfo;
  SPrivInfo*       privInfo = req->privInfo;
  int32_t          sizeTbPrivs = taosHashGetSize(req->tbPrivs);
  SUserAuthInfo*   pReq = req->pRawReq;
  SUserAuthRes*    pRes = res->pRawRes;
  char*            stbName = NULL;

#if 0  // in most cases, there is table level privilege, so skip the check first
  if (taosHashGetSize(pInfo->objPrivs) <= 0 && taosHashGetSize(tbPrivs) <= 0)
    return code;
#endif

  char tbName[TSDB_TABLE_NAME_LEN];
  char tbFName[TSDB_TABLE_FNAME_LEN];
  char dbFName[TSDB_DB_FNAME_LEN];
  code = tNameExtractFullName(&pReq->tbName, tbFName);
  if (code) {
    ctgError("tNameExtractFullName failed, error:%s, type:%d, dbName:%s, tname:%s", tstrerror(code), pReq->tbName.type,
             pReq->tbName.dbname, pReq->tbName.tname);
    CTG_ERR_RET(code);
  }

  (void)tNameGetFullDbName(&req->pRawReq->tbName, dbFName);
  (void)snprintf(tbName, sizeof(tbName), "%s", pReq->tbName.tname);

  SName  stbSName;
  SName* pSName = &pReq->tbName;

  while (true) {
    taosMemoryFreeClear(pMeta);

    if (privHasObjPrivilege(pInfo->objPrivs, pReq->tbName.acctId, pReq->tbName.dbname, tbName, privInfo, true)) {
      res->pRawRes->pass[AUTH_RES_BASIC] = true;
      goto _return;
    }

    if (sizeTbPrivs > 0) {
      SPrivTblPolicy* tblPolicy =
          privGetConstraintTblPrivileges(req->tbPrivs, pSName->acctId, pSName->dbname, tbName, privInfo);
      if (tblPolicy) {
        if (tblPolicy->condLen > 0) {
          CTG_ERR_JRET(nodesStringToNode(tblPolicy->cond, &res->pRawRes->pCond[AUTH_RES_BASIC]));
        }
        // TODO: check the columns
        res->pRawRes->pass[AUTH_RES_BASIC] = true;
        goto _return;
      }
    }


    if (stbName) {
      res->pRawRes->pass[AUTH_RES_BASIC] = false;
      goto _return;
    }

    CTG_ERR_JRET(ctgGetCachedTbMeta(pCtg, pSName, &pMeta));
    if (NULL == pMeta) {
      if (req->onlyCache) {
        res->metaNotExists = true;
        ctgDebug("db:%s, tb:%s meta not in cache for auth", pSName->dbname, pSName->tname);
        goto _return;
      }

      SCtgTbMetaCtx ctx = {0};
      ctx.pName = (SName*)&pReq->tbName;
      ctx.flag = CTG_FLAG_UNKNOWN_STB | CTG_FLAG_SYNC_OP;

      CTG_ERR_JRET(ctgGetTbMeta(pCtg, req->pConn, &ctx, &pMeta));
    }

    if (TSDB_SUPER_TABLE == pMeta->tableType || TSDB_NORMAL_TABLE == pMeta->tableType ||
        TSDB_VIRTUAL_NORMAL_TABLE == pMeta->tableType) {
        res->pRawRes->pass[AUTH_RES_BASIC] = false;
        goto _return;
    }

    if (TSDB_CHILD_TABLE == pMeta->tableType || TSDB_VIRTUAL_CHILD_TABLE == pMeta->tableType) {
      CTG_ERR_JRET(ctgGetCachedStbNameFromSuid(pCtg, dbFName, pMeta->suid, &stbName));
      if (NULL == stbName) {
        if (req->onlyCache) {
          res->metaNotExists = true;
          ctgDebug("suid:%" PRIu64 ", name not in cache for auth", pMeta->suid);
          goto _return;
        }

        continue;
      }

      // check privilege of it's super table
      (void)snprintf(tbName, sizeof(tbName), "%s", stbName);
      continue;
    }

    ctgError("invalid table type %d for %s.%s", pMeta->tableType, dbFName, tbName);
    CTG_ERR_JRET(TSDB_CODE_INVALID_PARA);
  }
_return:
  taosMemoryFree(pMeta);
  taosMemoryFree(stbName);

  CTG_RET(code);
}
#else

/**
 * @brief check and set table level authorization response
 *  priority of privileges :
 *  1) child table: chile table or owner > super table or owner > any table
 *  2) normal/super table: normal/super table or owner > any table
 *
 * @param pCtg
 * @param req
 * @param res
 * @return int32_t
 */

static int32_t ctgChkSetTbAuthRsp(SCatalog* pCtg, SCtgAuthReq* req, SCtgAuthRsp* res) {
  int32_t          code = 0;
  STableMeta*      pMeta = NULL;
  SGetUserAuthRsp* pInfo = &req->authInfo;
  const SPrivInfo* privInfo = req->privInfo;
  int32_t          sizeTbPrivs = taosHashGetSize(req->tbPrivs);
  SUserAuthInfo*   pReq = req->pRawReq;
  SUserAuthRes*    pRes = res->pRawRes;
  char*            stbName = NULL;

#if 0  // in most cases, there is table level privilege, so skip the check first
  if (taosHashGetSize(pInfo->objPrivs) <= 0 && taosHashGetSize(tbPrivs) <= 0)
    return code;
#endif

  char tbName[TSDB_TABLE_NAME_LEN];
  char tbFName[TSDB_TABLE_FNAME_LEN];
  char dbFName[TSDB_DB_FNAME_LEN];
  code = tNameExtractFullName(&pReq->tbName, tbFName);
  if (code) {
    ctgError("tNameExtractFullName failed, error:%s, type:%d, dbName:%s, tname:%s", tstrerror(code), pReq->tbName.type,
             pReq->tbName.dbname, pReq->tbName.tname);
    CTG_ERR_RET(code);
  }

  (void)tNameGetFullDbName(&req->pRawReq->tbName, dbFName);
  (void)snprintf(tbName, sizeof(tbName), "%s", pReq->tbName.tname);

  SName  stbSName;
  SName* pSName = &pReq->tbName;
  bool   isOwner = false;

  while (true) {
    // check the tblPrivs first since the more specific fine-grained privileges has higher priority
    if (sizeTbPrivs > 0) {
      SPrivTblPolicy* tblPolicy =
          privGetConstraintTblPrivileges(req->tbPrivs, pSName->acctId, pSName->dbname, tbName, privInfo);
      if (tblPolicy) {
        if (tblPolicy->condLen > 0) {
          CTG_ERR_JRET(nodesStringToNode(tblPolicy->cond, &res->pRawRes->pCond[AUTH_RES_BASIC]));
        }
        if (taosArrayGetSize(tblPolicy->cols) > 0) {
          if (!(res->pRawRes->pCols = taosArrayDup(tblPolicy->cols, NULL))) {
            CTG_ERR_JRET(terrno);
          }
        }
        res->pRawRes->pass[AUTH_RES_BASIC] = true;
        goto _return;
      }
    }
    if (isOwner) {
      res->pRawRes->pass[AUTH_RES_BASIC] = true;
      goto _return;
    }

    CTG_ERR_JRET(ctgGetMetaForAuth(pCtg, req, pSName, &pMeta));
    if (NULL == pMeta) {
      res->withInsertCond = (req->authInfo.withInsertCond == 1);
      if (pReq->smlInsert) {
        if (pReq->dbOwner ||
            privHasObjPrivilege(pInfo->objPrivs, pSName->acctId, pSName->dbname, tbName, privInfo, true)) {
          res->pRawRes->pass[AUTH_RES_BASIC] = true;
          goto _return;
        }
      }
      if (req->onlyCache) {
        res->metaNotExists = true;
        ctgDebug("db:%s, tb:%s meta not in cache for auth", pSName->dbname, pSName->tname);
        goto _return;
      }

      SCtgTbMetaCtx ctx = {0};
      ctx.pName = (SName*)&pReq->tbName;
      ctx.flag = CTG_FLAG_UNKNOWN_STB | CTG_FLAG_SYNC_OP;

      CTG_ERR_JRET(ctgGetTbMeta(pCtg, req->pConn, &ctx, &pMeta));
    }

    /**
     *  1. skip owner check for audit table
     *  2. rewrite privilege for audit table
     */
    if (pMeta->isAudit) {
      isOwner = false;
      if (privInfo->privType == PRIV_TBL_INSERT) {
        privInfo = privInfoGet(PRIV_AUDIT_TBL_INSERT);
      } else if (privInfo->privType == PRIV_TBL_SELECT) {
        privInfo = privInfoGet(PRIV_AUDIT_TBL_SELECT);
      }
    } else if (pReq->dbOwner || (req->authInfo.userId == pMeta->ownerId)) {
      isOwner = true;
    }

    if (TSDB_SUPER_TABLE == pMeta->tableType || TSDB_NORMAL_TABLE == pMeta->tableType ||
        TSDB_VIRTUAL_NORMAL_TABLE == pMeta->tableType) {
      // check specific table for normal/super table privilege, and then check recursively to wildcard table
      if (isOwner) {
        res->pRawRes->pass[AUTH_RES_BASIC] = true;
      } else if (privInfo->category == PRIV_CATEGORY_SYSTEM) {
        if (PRIV_HAS(&pInfo->sysPrivs, privInfo->privType)) {
          pRes->pass[AUTH_RES_BASIC] = true;
        }
      } else if (privHasObjPrivilege(pInfo->objPrivs, pSName->acctId, pSName->dbname, tbName, privInfo, true)) {
        res->pRawRes->pass[AUTH_RES_BASIC] = true;
      }
      goto _return;  // return directly for normal/super table
    } else {
      // check the specific child table privileges, don't check wildcard child table privileges here
      if (privInfo->category == PRIV_CATEGORY_SYSTEM) {
        if (PRIV_HAS(&pInfo->sysPrivs, privInfo->privType)) {
          pRes->pass[AUTH_RES_BASIC] = true;
          goto _return;
        }
      } else if (privHasObjPrivilege(pInfo->objPrivs, pSName->acctId, pSName->dbname, tbName, privInfo, false)) {
        res->pRawRes->pass[AUTH_RES_BASIC] = true;
        goto _return;
      }
      // check super table privilege
    }

    if (stbName) {
      res->pRawRes->pass[AUTH_RES_BASIC] = false;
      goto _return;
    }

    if (TSDB_CHILD_TABLE == pMeta->tableType || TSDB_VIRTUAL_CHILD_TABLE == pMeta->tableType) {
      CTG_ERR_JRET(ctgGetCachedStbNameFromSuid(pCtg, dbFName, pMeta->suid, &stbName));
      if (NULL == stbName) {
        res->withInsertCond = (req->authInfo.withInsertCond == 1);
        if (req->onlyCache) {
          res->metaNotExists = true;
          ctgDebug("suid:%" PRIu64 ", name not in cache for auth", pMeta->suid);
          goto _return;
        }

        taosMemoryFreeClear(pMeta);
        continue;
      }

      // check privilege of it's super table
      (void)snprintf(tbName, sizeof(tbName), "%s", stbName);
      stbSName = pReq->tbName;
      snprintf(stbSName.tname, sizeof(stbSName.tname), "%s", stbName);
      pSName = &stbSName;
      taosMemoryFreeClear(pMeta);
      continue;
    }

    ctgError("invalid table type %d for %s.%s", pMeta->tableType, dbFName, tbName);
    taosMemoryFreeClear(pMeta);
    CTG_ERR_JRET(TSDB_CODE_INVALID_PARA);
  }
_return:
  taosMemoryFree(pMeta);
  taosMemoryFree(stbName);

  CTG_RET(code);
}
#endif

static int32_t ctgChkSetCommonAuthRsp(SCatalog* pCtg, SCtgAuthReq* req, SCtgAuthRsp* res) {
  int32_t        code = 0;
  SUserAuthInfo* pReq = req->pRawReq;
  SPrivInfo*     privInfo = req->privInfo;
  char           tbFName[TSDB_TABLE_FNAME_LEN];

  if ((code = tNameExtractFullName(&pReq->tbName, tbFName))) {
    ctgError("tNameExtractFullName failed, error:%s, type:%d, dbName:%s, tname:%s", tstrerror(code), pReq->tbName.type,
             pReq->tbName.dbname, pReq->tbName.tname);
    CTG_ERR_RET(code);
  }

  if (privHasObjPrivilege(req->authInfo.objPrivs, pReq->tbName.acctId, pReq->tbName.dbname, pReq->tbName.tname,
                          privInfo, true)) {
    if (privInfo->objType == PRIV_OBJ_VIEW) {
      res->pRawRes->pass[AUTH_RES_VIEW] = true;
    } else {
      res->pRawRes->pass[AUTH_RES_BASIC] = true;
    }
  }

  CTG_RET(code);
}

int32_t ctgChkSetBasicAuthRes(SCatalog* pCtg, SCtgAuthReq* req, SCtgAuthRsp* res) {
  int32_t          code = 0;
  SUserAuthInfo*   pReq = req->pRawReq;
  SUserAuthRes*    pRes = res->pRawRes;
  SGetUserAuthRsp* pInfo = &req->authInfo;

  pRes->pass[AUTH_RES_BASIC] = false;
  pRes->pCond[AUTH_RES_BASIC] = NULL;

  if (!pInfo->enable) {
    return TSDB_CODE_SUCCESS;
  }

  if (pInfo->superAuth) {
    pRes->pass[AUTH_RES_BASIC] = true;
    return TSDB_CODE_SUCCESS;
  }

  if (IS_SYS_DBNAME(pReq->tbName.dbname)) {
    pRes->pass[AUTH_RES_BASIC] = true;
    ctgDebug("sysdb %s, pass", pReq->tbName.dbname);
    return TSDB_CODE_SUCCESS;
  }

  if (req->tbNotExists) {
    // pRes->pass[AUTH_RES_BASIC] = true;
    // return TSDB_CODE_SUCCESS;
    pReq->tbName.type = TSDB_DB_NAME_T;
  }

  // since that we add read/write previliges when create db, there is no need to check createdDbs
#if 0
  if (pInfo->createdDbs && taosHashGet(pInfo->createdDbs, dbFName, strlen(dbFName))) {
    pRes->pass = true;
    return TSDB_CODE_SUCCESS;
  }
#endif

  const SPrivInfo* pPrivInfo = privInfoGet(pReq->privType);
  if (!pPrivInfo) {
    return TSDB_CODE_CTG_INTERNAL_ERROR;
  }
  SPrivInfo privInfo = *pPrivInfo;
  if (privInfo.category == PRIV_CATEGORY_SYSTEM) {
    if (PRIV_HAS(&pInfo->sysPrivs, pReq->privType)) {
      pRes->pass[AUTH_RES_BASIC] = true;
    }
    return TSDB_CODE_SUCCESS;
  } else if (PRIV_CATEGORY_OBJECT == privInfo.category || pReq->objType > 0) {
    // reset objType for PRIV_CATEGORY_COMMON
    if (privInfo.objType <= 0) {
      privInfo.objType = pReq->objType;
      privInfo.objLevel = privObjGetLevel(privInfo.objType);
    }

    int8_t dbOwner = 0;
    char dbFName[TSDB_DB_FNAME_LEN];
    (void)tNameGetFullDbName(&req->pRawReq->tbName, dbFName);
    if (pReq->useDb) {
      if ((pReq->useDb & AUTH_AUTHORIZED_MASK)) {
        const SPrivInfo* dbPrivInfo = privInfoGet(PRIV_DB_USE);
        if (privHasObjPrivilege(pInfo->objPrivs, pReq->tbName.acctId, pReq->tbName.dbname, NULL, dbPrivInfo, true)) {
          if (pReq->tbName.type == TSDB_DB_NAME_T) {
            pRes->pass[AUTH_RES_BASIC] = true;
            return TSDB_CODE_SUCCESS;
          }
          goto _next; // pass for db level, check table level
        }
      }
      if ((pReq->useDb & AUTH_OWNED_MASK)) {
        if (taosHashGet(pInfo->ownedDbs, dbFName, strlen(dbFName) + 1)) {
          if (pReq->tbName.type == TSDB_DB_NAME_T) {
            pRes->pass[AUTH_RES_BASIC] = true;
            return TSDB_CODE_SUCCESS;
          }
          dbOwner = 1;
          goto _next; // pass for db level, check table level
        }
      }
      return TSDB_CODE_SUCCESS;
    } else if (pReq->tbName.type == TSDB_DB_NAME_T) {
      if (taosHashGet(pInfo->ownedDbs, dbFName, strlen(dbFName) + 1) ||
          privHasObjPrivilege(pInfo->objPrivs, pReq->tbName.acctId, pReq->tbName.dbname, "*", &privInfo, true)) {
        pRes->pass[AUTH_RES_BASIC] = true;
        return TSDB_CODE_SUCCESS;
      }
      return TSDB_CODE_SUCCESS;
    }
_next:
    if (pReq->tbName.type == TSDB_TABLE_NAME_T) {
      if ((dbOwner == 1) || taosHashGet(pInfo->ownedDbs, dbFName, strlen(dbFName) + 1)) {
        pReq->dbOwner = 1;
      } else {
        pReq->dbOwner = 0;
      }
      req->singleType = pReq->privType;
      req->privInfo = &privInfo;
      switch (pReq->privType) {
        case PRIV_TBL_UPDATE: {  // support tag condition
          // N/A: no update clause, update is done by insert clause
          break;
        }
        case PRIV_TBL_SELECT: {
          req->tbPrivs = pInfo->selectTbs;
          CTG_ERR_RET(ctgChkSetTbAuthRsp(pCtg, req, res));
          if (pRes->pass[AUTH_RES_BASIC] || res->metaNotExists) {
            return TSDB_CODE_SUCCESS;
          }
          break;
        }
        case PRIV_TBL_INSERT: {
          req->tbPrivs = pInfo->insertTbs;
          CTG_ERR_RET(ctgChkSetTbAuthRsp(pCtg, req, res));
          if (pRes->pass[AUTH_RES_BASIC] || res->metaNotExists) {
            return TSDB_CODE_SUCCESS;
          }
          break;
        }
        case PRIV_TBL_DELETE: {
          req->tbPrivs = pInfo->deleteTbs;
          CTG_ERR_RET(ctgChkSetTbAuthRsp(pCtg, req, res));
          if (pRes->pass[AUTH_RES_BASIC] || res->metaNotExists) {
            return TSDB_CODE_SUCCESS;
          }
          break;
        }
        case PRIV_VIEW_SELECT:
        case PRIV_CM_ALTER:
        case PRIV_CM_DROP:
        case PRIV_CM_SHOW_CREATE: {
          if (pReq->objType == PRIV_OBJ_TBL) {
            // don't support tag condition
            code = ctgChkSetTbAuthRsp(pCtg, req, res);
            if ((pReq->privType == PRIV_CM_DROP) && !pRes->pass[AUTH_RES_BASIC]) {
              if (pReq->dbOwner) {
                pRes->pass[AUTH_RES_BASIC] = true;
                res->metaNotExists = false;  // rewrite metaNotExists since drop tb privilege exists
                return TSDB_CODE_SUCCESS;
              }
              CTG_ERR_RET(ctgChkSetCommonAuthRsp(pCtg, req, res));
              if (pRes->pass[AUTH_RES_BASIC]) {
                res->metaNotExists = false;  // rewrite metaNotExists since drop tb privilege exists
                return TSDB_CODE_SUCCESS;
              }
            }
            CTG_ERR_RET(code);
          } else {
            if (pReq->dbOwner) {
              pRes->pass[AUTH_RES_BASIC] = true;
              return TSDB_CODE_SUCCESS;
            }
            CTG_ERR_RET(ctgChkSetCommonAuthRsp(pCtg, req, res));
          }
          break;
        }
        case PRIV_CM_SHOW: {  // don't support tag condition
          // N/A: check in server for stb, check when filter result for ctb
          break;
        }
        default: {
          if (pReq->dbOwner || privHasObjPrivilege(pInfo->objPrivs, pReq->tbName.acctId, pReq->tbName.dbname,
                                                   pReq->tbName.tname, &privInfo, true)) {
            pRes->pass[AUTH_RES_BASIC] = true;
            return TSDB_CODE_SUCCESS;
          }
          break;
        }
      }
      return TSDB_CODE_SUCCESS;
    }
    ctgError("%s:%d invalid priv category %d for %s", __func__, __LINE__, privInfo.category, privInfo.name);
    return TSDB_CODE_CTG_INTERNAL_ERROR;
}

#ifdef PRIV_TODO
  switch (pReq->type) {
    case AUTH_TYPE_READ: {
      if (pReq->tbName.type == TSDB_TABLE_NAME_T && pInfo->readTbs && taosHashGetSize(pInfo->readTbs) > 0) {
        req->singleType = AUTH_TYPE_READ;
        CTG_ERR_RET(ctgChkSetTbAuthRes(pCtg, req, res));
        if (pRes->pass[AUTH_RES_BASIC] || res->metaNotExists) {
          return TSDB_CODE_SUCCESS;
        }
      }

      if (pInfo->readDbs && taosHashGet(pInfo->readDbs, dbFName, strlen(dbFName) + 1)) {
        pRes->pass[AUTH_RES_BASIC] = true;
        return TSDB_CODE_SUCCESS;
      }

      break;
    }
    case AUTH_TYPE_WRITE: {
      if (pReq->tbName.type == TSDB_TABLE_NAME_T && pInfo->writeTbs && taosHashGetSize(pInfo->writeTbs) > 0) {
        req->singleType = AUTH_TYPE_WRITE;
        CTG_ERR_RET(ctgChkSetTbAuthRes(pCtg, req, res));
        if (pRes->pass[AUTH_RES_BASIC] || res->metaNotExists) {
          return TSDB_CODE_SUCCESS;
        }
      }

      if (pInfo->writeDbs && taosHashGet(pInfo->writeDbs, dbFName, strlen(dbFName) + 1)) {
        pRes->pass[AUTH_RES_BASIC] = true;
        return TSDB_CODE_SUCCESS;
      }

      break;
    }
    case AUTH_TYPE_READ_OR_WRITE: {
      if ((pInfo->readDbs && taosHashGet(pInfo->readDbs, dbFName, strlen(dbFName) + 1)) ||
          (pInfo->writeDbs && taosHashGet(pInfo->writeDbs, dbFName, strlen(dbFName) + 1)) ||
          (pInfo->useDbs && taosHashGet(pInfo->useDbs, dbFName, strlen(dbFName) + 1))) {
        pRes->pass[AUTH_RES_BASIC] = true;
        return TSDB_CODE_SUCCESS;
      }

      break;
    }
    default:
      break;
  }
#endif
  return TSDB_CODE_SUCCESS;
}

int32_t ctgChkSetAuthRes(SCatalog* pCtg, SCtgAuthReq* req, SCtgAuthRsp* res) {
#if 0
  CTG_ERR_RET(ctgChkSetViewAuthRes(pCtg, req, res));
  if (req->pRawReq->isView) {
    return TSDB_CODE_SUCCESS;
  }
#endif
  CTG_RET(ctgChkSetBasicAuthRes(pCtg, req, res));
}

#if 0
static int32_t ctgCloneMetaDataArray(SArray* pSrc, __array_item_dup_fn_t copyFunc, SArray** pDst) {
  if (NULL == pSrc) {
    return TSDB_CODE_SUCCESS;
  }

  int32_t size = taosArrayGetSize(pSrc);
  *pDst = taosArrayInit(size, sizeof(SMetaRes));
  if (NULL == *pDst) {
    return terrno;
  }
  for (int32_t i = 0; i < size; ++i) {
    SMetaRes* pRes = taosArrayGet(pSrc, i);
    SMetaRes  res = {.code = pRes->code, .pRes = copyFunc(pRes->pRes)};
    if (NULL == res.pRes) {
      return terrno;
    }
    taosArrayPush(*pDst, &res);
  }

  return TSDB_CODE_SUCCESS;
}

SMetaData* catalogCloneMetaData(SMetaData* pData) {
  SMetaData* pRes = taosMemoryCalloc(1, sizeof(SMetaData));
  if (NULL == pRes) {
    return NULL;
  }

  int32_t code = ctgCloneMetaDataArray(pData->pDbVgroup, ctgCloneDbVgroup, &pRes->pDbVgroup);
  if (TSDB_CODE_SUCCESS == code) {
    code = ctgCloneMetaDataArray(pData->pDbCfg, ctgCloneDbCfgInfo, &pRes->pDbCfg);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = ctgCloneMetaDataArray(pData->pDbInfo, ctgCloneDbInfo, &pRes->pDbInfo);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = ctgCloneMetaDataArray(pData->pTableMeta, ctgCloneTableMeta, &pRes->pTableMeta);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = ctgCloneMetaDataArray(pData->pTableHash, ctgCloneVgroupInfo, &pRes->pTableHash);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = ctgCloneMetaDataArray(pData->pTableIndex, ctgCloneTableIndices, &pRes->pTableIndex);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = ctgCloneMetaDataArray(pData->pUdfList, ctgCloneFuncInfo, &pRes->pUdfList);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = ctgCloneMetaDataArray(pData->pIndex, ctgCloneIndexInfo, &pRes->pIndex);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = ctgCloneMetaDataArray(pData->pUser, ctgCloneUserAuth, &pRes->pUser);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = ctgCloneMetaDataArray(pData->pQnodeList, ctgCloneQnodeList, &pRes->pQnodeList);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = ctgCloneMetaDataArray(pData->pTableCfg, ctgCloneTableCfg, &pRes->pTableCfg);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = ctgCloneMetaDataArray(pData->pDnodeList, ctgCloneDnodeList, &pRes->pDnodeList);
  }

  if (TSDB_CODE_SUCCESS != code) {
    catalogFreeMetaData(pRes);
    return NULL;
  }

  return pRes;
}
#endif

void ctgDestroySMetaData(SMetaData* pData) {
  if (NULL == pData) {
    return;
  }

  taosArrayDestroyEx(pData->pDbVgroup, ctgFreeDbVgroup);
  taosArrayDestroyEx(pData->pDbCfg, ctgFreeDbCfgInfo);
  taosArrayDestroyEx(pData->pDbInfo, ctgFreeDbInfo);
  taosArrayDestroyEx(pData->pTableMeta, ctgFreeTableMeta);
  taosArrayDestroyEx(pData->pTableHash, ctgFreeVgroupInfo);
  taosArrayDestroyEx(pData->pTableIndex, ctgFreeTableIndexs);
  taosArrayDestroyEx(pData->pUdfList, ctgFreeFuncInfo);
  taosArrayDestroyEx(pData->pIndex, ctgFreeIndexInfo);
  taosArrayDestroyEx(pData->pUser, ctgFreeUserAuth);
  taosArrayDestroyEx(pData->pQnodeList, ctgFreeQnodeList);
  taosArrayDestroyEx(pData->pTableCfg, ctgFreeTableCfg);
  taosArrayDestroyEx(pData->pDnodeList, ctgFreeDnodeList);
  taosArrayDestroyEx(pData->pView, ctgFreeViewMeta);
  taosArrayDestroyEx(pData->pTableTsmas, ctgFreeTbTSMAInfo);
  taosArrayDestroyEx(pData->pTsmas, ctgFreeTbTSMAInfo);
  taosArrayDestroyEx(pData->pVStbRefDbs, ctgFreeVStbRefDbs);
  taosMemoryFreeClear(pData->pSvrVer);
  // Federated query: SMetaData owns Phase-B ext table schema responses.  Semantic analysis clones the ones that
  // need to live in SExtTableNode, while validation-only responses remain owned here.
  taosArrayDestroyEx(pData->pExtSourceInfo, ctgFreeExtSourceInfoPRes);
  taosArrayDestroyEx(pData->pExtTableMetaRsp, ctgFreeExtTableMetaPRes);
}

uint64_t ctgGetTbIndexCacheSize(STableIndex* pIndex) {
  if (NULL == pIndex) {
    return 0;
  }

  return sizeof(*pIndex) + pIndex->indexSize;
}

uint64_t ctgGetViewMetaCacheSize(SViewMeta* pMeta) {
  if (NULL == pMeta) {
    return 0;
  }

  return sizeof(*pMeta) + strlen(pMeta->querySql) + 1 + strlen(pMeta->createUser) + 1 + pMeta->numOfCols * sizeof(SSchema);
}

FORCE_INLINE uint64_t ctgGetTbMetaCacheSize(STableMeta* pMeta) {
  if (NULL == pMeta) {
    return 0;
  }

  switch (pMeta->tableType) {
    case TSDB_SUPER_TABLE:
      return sizeof(*pMeta) + (pMeta->tableInfo.numOfColumns + pMeta->tableInfo.numOfTags) * sizeof(SSchema);
    case TSDB_CHILD_TABLE:
      return sizeof(SCTableMeta);
    case TSDB_VIRTUAL_CHILD_TABLE:
      // After ctgMergeVctbOwnMeta the cached vchild STableMeta is byte-identical to a normal
      // STableMeta: own columns/tags are folded into schema[], numOfOwnCols/Tags == 0, and the
      // colRef/tagRef/schemaExt areas sit in the same single block. So size it with the full
      // generic formula (which also accounts for colRef/tagRef) rather than the SVCTableMeta
      // compact-block layout used on the wire.
      return TABLE_META_FULL_SIZE(pMeta);
    default:
      return sizeof(*pMeta) + pMeta->tableInfo.numOfColumns * sizeof(SSchema);
  }

  return 0;
}

uint64_t ctgGetDbVgroupCacheSize(SDBVgInfo* pVg) {
  if (NULL == pVg) {
    return 0;
  }

  return sizeof(*pVg) + taosHashGetSize(pVg->vgHash) * (sizeof(SVgroupInfo) + sizeof(int32_t)) +
         taosArrayGetSize(pVg->vgArray) * sizeof(SVgroupInfo);
}

static uint64_t tGetHashKvSize(SHashObj* pHash) {
  uint64_t totalSize = 0;
  int32_t  nPolicies = taosHashGetSize((SHashObj*)pHash);
  if (nPolicies > 0) {
    void* pIter = NULL;
    while ((pIter = taosHashIterate((SHashObj*)pHash, pIter))) {
      size_t klen = 0;
      char*  tbKey = taosHashGetKey(pIter, &klen);
      totalSize += klen;
      totalSize += taosHashGetValueSize(pIter);
    }
  }
  return totalSize;
}

static uint64_t tGetPrivTblPoliciesSize(SHashObj* pHash) {
  uint64_t totalSize = 0;
  int32_t  nPolicies = taosHashGetSize((SHashObj*)pHash);
  if (nPolicies > 0) {
    void* pIter = NULL;
    while ((pIter = taosHashIterate((SHashObj*)pHash, pIter))) {
      size_t klen = 0, vlen = 0;
      char*  tbKey = taosHashGetKey(pIter, &klen);
      totalSize += klen;
      vlen = taosHashGetValueSize(pIter);
      if (vlen == 0) {
        continue;  // 1.*.* or 1.db.*
      }
      SPrivTblPolicies* pTblPolicies = (SPrivTblPolicies*)pIter;
      SArray*           pPolicies = pTblPolicies->policy;
      if (!pPolicies) continue;
      int32_t nTblPolicies = taosArrayGetSize(pPolicies);
      totalSize += nTblPolicies * sizeof(SPrivTblPolicy);
      for (int32_t j = 0; j < nTblPolicies; ++j) {
        SPrivTblPolicy* pPolicy = (SPrivTblPolicy*)TARRAY_GET_ELEM(pPolicies, j);
        int32_t         nCols = taosArrayGetSize(pPolicy->cols);
        if (nCols) totalSize += nCols * sizeof(SColNameFlag);
        totalSize += pPolicy->condLen;
      }
    }
  }
  return totalSize;
}

uint64_t ctgGetUserCacheSize(SGetUserAuthRsp* pAuth) {
  if (NULL == pAuth) {
    return 0;
  }

  uint64_t cacheSize = 0;
#if 0
  char*    p = taosHashIterate(pAuth->createdDbs, NULL);
  while (p != NULL) {
    size_t len = 0;
    void*  key = taosHashGetKey(p, &len);
    cacheSize += len + strlen(p) + 1;

    p = taosHashIterate(pAuth->createdDbs, p);
  }

  p = taosHashIterate(pAuth->readDbs, NULL);
  while (p != NULL) {
    size_t len = 0;
    void*  key = taosHashGetKey(p, &len);
    cacheSize += len + strlen(p) + 1;

    p = taosHashIterate(pAuth->readDbs, p);
  }

  p = taosHashIterate(pAuth->writeDbs, NULL);
  while (p != NULL) {
    size_t len = 0;
    void*  key = taosHashGetKey(p, &len);
    cacheSize += len + strlen(p) + 1;

    p = taosHashIterate(pAuth->writeDbs, p);
  }

  p = taosHashIterate(pAuth->readTbs, NULL);
  while (p != NULL) {
    size_t len = 0;
    void*  key = taosHashGetKey(p, &len);
    cacheSize += len + strlen(p) + 1;

    p = taosHashIterate(pAuth->readTbs, p);
  }

  p = taosHashIterate(pAuth->writeTbs, NULL);
  while (p != NULL) {
    size_t len = 0;
    void*  key = taosHashGetKey(p, &len);
    cacheSize += len + strlen(p) + 1;

    p = taosHashIterate(pAuth->writeTbs, p);
  }

  p = taosHashIterate(pAuth->alterTbs, NULL);
  while (p != NULL) {
    size_t len = 0;
    void*  key = taosHashGetKey(p, &len);
    cacheSize += len + strlen(p) + 1;

    p = taosHashIterate(pAuth->alterTbs, p);
  }

  p = taosHashIterate(pAuth->readViews, NULL);
  while (p != NULL) {
    size_t len = 0;
    void*  key = taosHashGetKey(p, &len);
    cacheSize += len + strlen(p) + 1;

    p = taosHashIterate(pAuth->readViews, p);
  }

  p = taosHashIterate(pAuth->writeViews, NULL);
  while (p != NULL) {
    size_t len = 0;
    void*  key = taosHashGetKey(p, &len);
    cacheSize += len + strlen(p) + 1;

    p = taosHashIterate(pAuth->writeViews, p);
  }

  p = taosHashIterate(pAuth->alterViews, NULL);
  while (p != NULL) {
    size_t len = 0;
    void*  key = taosHashGetKey(p, &len);
    cacheSize += len + strlen(p) + 1;

    p = taosHashIterate(pAuth->alterViews, p);
  }

  int32_t* ref = taosHashIterate(pAuth->useDbs, NULL);
  while (ref != NULL) {
    size_t len = 0;
    void*  key = taosHashGetKey(ref, &len);
    cacheSize += len + sizeof(*ref);

    ref = taosHashIterate(pAuth->useDbs, ref);
  }
#endif
  cacheSize += tGetHashKvSize(pAuth->objPrivs);
  cacheSize += tGetPrivTblPoliciesSize(pAuth->selectTbs);
  cacheSize += tGetPrivTblPoliciesSize(pAuth->insertTbs);
  cacheSize += tGetPrivTblPoliciesSize(pAuth->deleteTbs);
  cacheSize += tGetHashKvSize(pAuth->ownedDbs);

  return cacheSize;
}

uint64_t ctgGetClusterCacheSize(SCatalog* pCtg) {
  uint64_t cacheSize = sizeof(SCatalog);

  SCtgUserAuth* pAuth = taosHashIterate(pCtg->userCache, NULL);
  while (pAuth != NULL) {
    size_t len = 0;
    void*  key = taosHashGetKey(pAuth, &len);
    cacheSize += len + sizeof(SCtgUserAuth) + atomic_load_64(&pAuth->userCacheSize);

    pAuth = taosHashIterate(pCtg->userCache, pAuth);
  }

  SCtgDBCache* pDb = taosHashIterate(pCtg->dbCache, NULL);
  while (pDb != NULL) {
    size_t len = 0;
    void*  key = taosHashGetKey(pDb, &len);
    cacheSize += len + sizeof(SCtgDBCache) + atomic_load_64(&pDb->dbCacheSize);

    pDb = taosHashIterate(pCtg->dbCache, pDb);
  }

  cacheSize += pCtg->dbRent.rentCacheSize;
  cacheSize += pCtg->stbRent.rentCacheSize;
  cacheSize += pCtg->viewRent.rentCacheSize;

  return cacheSize;
}

void ctgGetClusterCacheStat(SCatalog* pCtg) {
  for (int32_t i = 0; i < CTG_CI_MAX_VALUE; ++i) {
    if (0 == (gCtgStatItem[i].flag & CTG_CI_FLAG_LEVEL_DB)) {
      continue;
    }

    pCtg->cacheStat.cacheNum[i] = 0;
  }

  SCtgDBCache* dbCache = NULL;
  void*        pIter = taosHashIterate(pCtg->dbCache, NULL);
  while (pIter) {
    dbCache = (SCtgDBCache*)pIter;

    for (int32_t i = 0; i < CTG_CI_MAX_VALUE; ++i) {
      if (0 == (gCtgStatItem[i].flag & CTG_CI_FLAG_LEVEL_DB)) {
        continue;
      }

      pCtg->cacheStat.cacheNum[i] += dbCache->dbCacheNum[i];
    }

    pIter = taosHashIterate(pCtg->dbCache, pIter);
  }
}

void ctgSummaryClusterCacheStat(SCatalog* pCtg) {
  for (int32_t i = 0; i < CTG_CI_MAX_VALUE; ++i) {
    if (gCtgStatItem[i].flag & CTG_CI_FLAG_LEVEL_GLOBAL) {
      continue;
    }

    gCtgMgmt.statInfo.cache.cacheNum[i] += pCtg->cacheStat.cacheNum[i];
    gCtgMgmt.statInfo.cache.cacheHit[i] += pCtg->cacheStat.cacheHit[i];
    gCtgMgmt.statInfo.cache.cacheNHit[i] += pCtg->cacheStat.cacheNHit[i];
  }
}

void ctgGetGlobalCacheStat(SCtgCacheStat* pStat) {
  for (int32_t i = 0; i < CTG_CI_MAX_VALUE; ++i) {
    if (gCtgStatItem[i].flag & CTG_CI_FLAG_LEVEL_GLOBAL) {
      continue;
    }

    gCtgMgmt.statInfo.cache.cacheNum[i] = 0;
    gCtgMgmt.statInfo.cache.cacheHit[i] = 0;
    gCtgMgmt.statInfo.cache.cacheNHit[i] = 0;
  }

  SCatalog* pCtg = NULL;
  void*     pIter = taosHashIterate(gCtgMgmt.pCluster, NULL);
  while (pIter) {
    pCtg = *(SCatalog**)pIter;

    if (pCtg) {
      ctgGetClusterCacheStat(pCtg);
      ctgSummaryClusterCacheStat(pCtg);
    }

    pIter = taosHashIterate(gCtgMgmt.pCluster, pIter);
  }

  TAOS_MEMCPY(pStat, &gCtgMgmt.statInfo.cache, sizeof(gCtgMgmt.statInfo.cache));
}

void ctgGetGlobalCacheSize(uint64_t* pSize) {
  *pSize = 0;

  // pCluster may have been freed by catalogDestroy() if a dispatched timer
  // callback (ctgProcessTimerEvent) is still running during teardown. Guard
  // against a NULL/stale hash to avoid dereferencing it in taosHashIterate.
  if (gCtgMgmt.pCluster == NULL || atomic_load_8((int8_t*)&gCtgMgmt.exit)) {
    return;
  }

  SCatalog* pCtg = NULL;
  void*     pIter = taosHashIterate(gCtgMgmt.pCluster, NULL);
  while (pIter) {
    size_t len = 0;
    void*  key = taosHashGetKey(pIter, &len);
    *pSize += len + POINTER_BYTES;

    pCtg = *(SCatalog**)pIter;
    if (pCtg) {
      *pSize += ctgGetClusterCacheSize(pCtg);
    }

    pIter = taosHashIterate(gCtgMgmt.pCluster, pIter);
  }
}

int32_t ctgBuildViewNullRes(SCtgTask* pTask, SCtgViewsCtx* pCtx) {
  SCatalog* pCtg = pTask->pJob->pCtg;
  int32_t   dbNum = taosArrayGetSize(pCtx->pNames);
  for (int32_t i = 0; i < dbNum; ++i) {
    STablesReq* pReq = taosArrayGet(pCtx->pNames, i);
    if (NULL == pReq) {
      qError("fail to get the %dth STablesReq, total:%d", i, (int32_t)taosArrayGetSize(pCtx->pNames));
      CTG_ERR_RET(TSDB_CODE_CTG_INTERNAL_ERROR);
    }

    int32_t viewNum = taosArrayGetSize(pReq->pTables);

    ctgDebug("start to check views in db %s, viewNum %d", pReq->dbFName, viewNum);

    for (int32_t m = 0; m < viewNum; ++m) {
      if (NULL == taosArrayPush(pCtx->pResList, &(SMetaData){0})) {
        CTG_ERR_RET(terrno);
      }
    }
  }

  return TSDB_CODE_SUCCESS;
}

int32_t dupViewMetaFromRsp(SViewMetaRsp* pRsp, SViewMeta* pViewMeta) {
  pViewMeta->querySql = tstrdup(pRsp->querySql);
  if (NULL == pViewMeta->querySql) {
    CTG_ERR_RET(terrno);
  }
  pViewMeta->createUser = tstrdup(pRsp->createUser);
  if (NULL == pViewMeta->createUser) {
    CTG_ERR_RET(terrno);
  }
  pViewMeta->ownerId = pRsp->ownerId;
  pViewMeta->version = pRsp->version;
  pViewMeta->viewId = pRsp->viewId;
  pViewMeta->precision = pRsp->precision;
  pViewMeta->type = pRsp->type;
  pViewMeta->numOfCols = pRsp->numOfCols;
  pViewMeta->pSchema = taosMemoryMalloc(pViewMeta->numOfCols * sizeof(SSchema));
  if (pViewMeta->pSchema == NULL) {
    CTG_ERR_RET(terrno);
  }

  TAOS_MEMCPY(pViewMeta->pSchema, pRsp->pSchema, pViewMeta->numOfCols * sizeof(SSchema));

  return TSDB_CODE_SUCCESS;
}

int32_t ctgBuildUseDbOutput(SUseDbOutput** ppOut, SDBVgInfo* vgInfo) {
  *ppOut = taosMemoryCalloc(1, sizeof(SUseDbOutput));
  if (NULL == *ppOut) {
    CTG_ERR_RET(terrno);
  }

  int32_t code = cloneDbVgInfo(vgInfo, &(*ppOut)->dbVgroup);
  if (code) {
    taosMemoryFreeClear(*ppOut);
    CTG_RET(code);
  }

  return TSDB_CODE_SUCCESS;
}

uint64_t ctgGetTbTSMACacheSize(STableTSMAInfo* pTsmaInfo) {
  if (!pTsmaInfo) {
    return 0;
  }
  uint64_t size = sizeof(STableTSMAInfo);
  if (pTsmaInfo->pFuncs) {
    size += sizeof(STableTSMAFuncInfo) * pTsmaInfo->pFuncs->size;
  }
  if (pTsmaInfo->pTags) {
    size += sizeof(SSchema) * pTsmaInfo->pTags->size;
  }
  if (pTsmaInfo->pUsedCols) {
    size += sizeof(SSchema) * pTsmaInfo->pUsedCols->size;
  }
  if (pTsmaInfo->streamAddr) {
    size += sizeof(SStreamTaskAddr);
  }

  return size;
}

bool hasOutOfDateTSMACache(SArray* pTsmas) {
  if (!pTsmas || pTsmas->size == 0) {
    return false;
  }
  for (int32_t i = 0; i < pTsmas->size; ++i) {
    STSMACache* pTsmaInfo = taosArrayGetP(pTsmas, i);
    if (NULL == pTsmaInfo) {
      continue;
    }
    if (isCtgTSMACacheOutOfDate(pTsmaInfo)) {
      return true;
    }
  }

  return false;
}

bool isCtgTSMACacheOutOfDate(STSMACache* pTsmaCache) {
  int64_t now = taosGetTimestampMs();
  bool    ret = !pTsmaCache->fillHistoryFinished ||
             (tsMaxTsmaCalcDelay * 1000 - pTsmaCache->delayDuration) < (now - pTsmaCache->reqTs);
  if (ret) {
    qDebug("tsma:%s.%s in cache has been out of date, history finished:%d, remain valid after:%" PRId64
           " passed:%" PRId64,
           pTsmaCache->dbFName, pTsmaCache->name, pTsmaCache->fillHistoryFinished,
           tsMaxTsmaCalcDelay * 1000 - pTsmaCache->delayDuration, now - pTsmaCache->reqTs);
  }
  return ret;
}

int32_t ctgAddTSMAFetch(SArray** pFetchs, int32_t dbIdx, int32_t tbIdx, int32_t* fetchIdx, int32_t resIdx, int32_t flag,
                        CTG_TSMA_FETCH_TYPE fetchType, const SName* sourceTbName) {
  if (NULL == (*pFetchs)) {
    *pFetchs = taosArrayInit(CTG_DEFAULT_FETCH_NUM, sizeof(SCtgTSMAFetch));
    if (NULL == *pFetchs) {
      CTG_ERR_RET(terrno);
    }
  }

  SCtgTSMAFetch fetch = {0};
  fetch.dbIdx = dbIdx;
  fetch.tbIdx = tbIdx;
  fetch.fetchIdx = (*fetchIdx)++;
  fetch.resIdx = resIdx;

  fetch.flag = flag;
  fetch.fetchType = fetchType;
  if (sourceTbName) {
    fetch.tsmaSourceTbName = *sourceTbName;
  }

  if (NULL == taosArrayPush(*pFetchs, &fetch)) {
    CTG_ERR_RET(terrno);
  }

  return TSDB_CODE_SUCCESS;
}

// Batch meta txn: whether a table meta response is (or may be) affected by the txn's uncommitted
// changes, in which case it must not be written to the shared (committed-view) catalog cache.
// Untouched tables return the committed meta and are safe to cache as usual.
//
// Fail-safe: a request that carries txnId > 0 must also carry the connection's txn-local hashes (fill the
// SRequestConnInfo with parseCxtToConnInfo(); inside a txn they always exist, possibly empty). A NULL hash
// means the caller filled txnId by hand and forgot the pointers, so "which tables did the txn touch" is
// unknown: answer "touched" (never write the shared cache, always refetch with the txnId) instead of
// silently treating every table as untouched, which would leak uncommitted meta to other sessions.
static bool ctgTxnNameTouched(const SRequestConnInfo* pConn, const char* dbFName, const char* tbName) {
  if (tbName[0] == '\0') return false;
  if (pConn->pTxnTableMeta == NULL) {
    qDebug("txn:%" PRId64 ", conn has no pTxnTableMeta, treat tb:%s as touched", (int64_t)pConn->txnId, tbName);
    return true;
  }
  char key[TSDB_TABLE_FNAME_LEN] = {0};
  int32_t len = snprintf(key, sizeof(key), "%s.%s", dbFName, tbName);
  if (len <= 0 || len >= (int32_t)sizeof(key)) return true;  // cannot build key: be conservative
  return taosHashGet(pConn->pTxnTableMeta, key, len) != NULL;
}

// A super table counts as touched when the txn changed it: created, altered or dropped it, all of which leave an
// entry under its name in pTxnTableMeta (its txn-local meta, or the NULL sentinel of a drop). pTxnSuidMap alone does
// not say that: it also maps the super table of every child table the txn merely created (the txn assembles the
// child's schema through it), and creating a child changes nothing about the super table or its other children.
// Taking that for a change would keep the super table and all its children out of the shared cache for the rest of
// the txn and refetch their meta on every statement.
static bool ctgTxnSuidTouched(const SRequestConnInfo* pConn, uint64_t suid) {
  if (suid == 0) return false;
  if (pConn->pTxnSuidMap == NULL || pConn->pTxnTableMeta == NULL) {
    qDebug("txn:%" PRId64 ", conn has no txn-local hashes, treat suid:%" PRIu64 " as touched", (int64_t)pConn->txnId,
           suid);
    return true;
  }
  const char* stbFullName = (const char*)taosHashGet(pConn->pTxnSuidMap, &suid, sizeof(uint64_t));
  if (stbFullName == NULL) return false;
  size_t len = strnlen(stbFullName, TSDB_TABLE_FNAME_LEN);
  if (len == 0 || len >= TSDB_TABLE_FNAME_LEN) return true;  // malformed entry: be conservative
  return taosHashGet(pConn->pTxnTableMeta, stbFullName, len) != NULL;
}

// Batch meta txn: whether a table meta found in the shared catalog cache must be ignored by this
// txn connection because the txn has modified the table, or the super table that defines its schema.
// The shared cache holds the committed view, which is stale for such tables: treat it as a miss so
// the meta is fetched with the txnId (the server returns the txn's view, virtual children included).
bool ctgIsCachedMetaTouchedByTxn(const SRequestConnInfo* pConn, const SName* pName, const STableMeta* pMeta) {
  if (pConn == NULL || pConn->txnId <= 0) return false;
  char dbFName[TSDB_DB_FNAME_LEN] = {0};
  if (tNameGetFullDbName(pName, dbFName) != 0) return true;  // cannot build the key: be conservative
  if (ctgTxnNameTouched(pConn, dbFName, pName->tname)) return true;
  if (pMeta == NULL) return false;
  return ctgTxnSuidTouched(pConn, pMeta->suid) ||
         (pMeta->tableType == TSDB_SUPER_TABLE && ctgTxnSuidTouched(pConn, pMeta->uid));
}

bool ctgIsMetaTouchedByTxn(const SRequestConnInfo* pConn, const STableMetaOutput* pOut) {
  if (pConn == NULL || pOut == NULL || pConn->txnId <= 0) return false;

  if (ctgTxnNameTouched(pConn, pOut->dbFName, pOut->ctbName) || ctgTxnNameTouched(pConn, pOut->dbFName, pOut->tbName)) {
    return true;
  }
  switch (pOut->metaType) {
    case META_TYPE_CTABLE:
    case META_TYPE_BOTH_TABLE:
      if (ctgTxnSuidTouched(pConn, pOut->ctbMeta.suid)) return true;
      break;
    case META_TYPE_VCTABLE:
    case META_TYPE_BOTH_VTABLE:
      if (pOut->vctbMeta && ctgTxnSuidTouched(pConn, pOut->vctbMeta->suid)) return true;
      break;
    default:
      break;
  }
  if (pOut->tbMeta && (ctgTxnSuidTouched(pConn, pOut->tbMeta->suid) ||
                       (pOut->tbMeta->tableType == TSDB_SUPER_TABLE && ctgTxnSuidTouched(pConn, pOut->tbMeta->uid)))) {
    return true;
  }
  return false;
}
