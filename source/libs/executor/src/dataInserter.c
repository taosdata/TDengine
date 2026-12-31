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

#include <stdint.h>
#include <stdlib.h>
#include <string.h>
#include "dataSinkInt.h"
#include "dataSinkMgt.h"
#include "executor.h"
#include "executorInt.h"
#include "functionMgt.h"
#include "libs/new-stream/stream.h"
#include "osAtomic.h"
#include "osMemPool.h"
#include "osMemory.h"
#include "osSemaphore.h"
#include "planner.h"
#include "query.h"
#include "querytask.h"
#include "storageapi.h"
#include "taoserror.h"
#include "tarray.h"
#include "tcompression.h"
#include "tdatablock.h"
#include "tdataformat.h"
#include "tglobal.h"
#include "thash.h"
#include "tlockfree.h"
#include "tmsg.h"
#include "tqueue.h"
#include "trpc.h"

extern SDataSinkStat gDataSinkStat;
SHashObj*            gStreamGrpTableHash = NULL;

#define STREAM_GRP_TABLE_HASH_CAPACITY 8192

typedef struct SStreamInsertSchema {
  STSchema* pSchema;
  int64_t   refCount;
} SStreamInsertSchema;

static SHashObj* gStreamInsertSchemaHash = NULL;
static SRWLatch  gStreamInsertSchemaLatch = 0;
static SRWLatch  gStreamInsertTableLatch = 0;

static void streamInsertTableKey(int64_t streamId, int64_t groupId, int8_t tbType, int64_t key[2]) {
  key[0] = streamId;
  key[1] = tbType == TSDB_NORMAL_TABLE ? 0 : groupId;
}

static int32_t shareStreamInsertSchema(SInsertTableInfo* pInfo) {
  int32_t code = TSDB_CODE_SUCCESS;
  size_t schemaSize = sizeof(STSchema) + sizeof(STColumn) * pInfo->pSchema->numOfCols;
  taosWLockLatch(&gStreamInsertSchemaLatch);
  if (gStreamInsertSchemaHash == NULL) {
    gStreamInsertSchemaHash = taosHashInit(16, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), false, HASH_NO_LOCK);
    if (gStreamInsertSchemaHash == NULL) {
      code = terrno;
      goto _end;
    }
  }

  SStreamInsertSchema** ppShared = taosHashGet(gStreamInsertSchemaHash, pInfo->pSchema, schemaSize);
  if (ppShared != NULL) {
    ++(*ppShared)->refCount;
    tDestroyTSchema(pInfo->pSchema);
    pInfo->pSharedSchema = *ppShared;
    pInfo->pSchema = (*ppShared)->pSchema;
    stTrace("reused stream insert schema, version:%d, columns:%d, references:%" PRId64,
            pInfo->pSchema->version, pInfo->pSchema->numOfCols, (*ppShared)->refCount);
    goto _end;
  }

  SStreamInsertSchema* pShared = taosMemoryCalloc(1, sizeof(SStreamInsertSchema));
  if (pShared == NULL) {
    code = terrno;
    goto _end;
  }
  pShared->pSchema = pInfo->pSchema;
  pShared->refCount = 1;
  code = taosHashPut(gStreamInsertSchemaHash, pInfo->pSchema, schemaSize, &pShared, sizeof(pShared));
  if (code != TSDB_CODE_SUCCESS) {
    taosMemoryFree(pShared);
    goto _end;
  }
  pInfo->pSharedSchema = pShared;
  stDebug("cached shared stream insert schema, version:%d, columns:%d, bytes:%zu",
          pInfo->pSchema->version, pInfo->pSchema->numOfCols, schemaSize);

_end:
  if (code != TSDB_CODE_SUCCESS) {
    if (gStreamInsertSchemaHash != NULL && taosHashGetSize(gStreamInsertSchemaHash) == 0) {
      taosHashCleanup(gStreamInsertSchemaHash);
      gStreamInsertSchemaHash = NULL;
    }
    stError("failed to share stream insert schema, code:%d (%s)", code, tstrerror(code));
  }
  taosWUnLockLatch(&gStreamInsertSchemaLatch);
  return code;
}

static void releaseStreamInsertSchema(SStreamInsertSchema* pShared) {
  taosWLockLatch(&gStreamInsertSchemaLatch);
  if (--pShared->refCount == 0) {
    size_t schemaSize = sizeof(STSchema) + sizeof(STColumn) * pShared->pSchema->numOfCols;
    int32_t code = taosHashRemove(gStreamInsertSchemaHash, pShared->pSchema, schemaSize);
    if (code == TSDB_CODE_SUCCESS) {
      stDebug("released shared stream insert schema, version:%d, columns:%d, bytes:%zu",
              pShared->pSchema->version, pShared->pSchema->numOfCols, schemaSize);
      tDestroyTSchema(pShared->pSchema);
      taosMemoryFree(pShared);
      if (taosHashGetSize(gStreamInsertSchemaHash) == 0) {
        taosHashCleanup(gStreamInsertSchemaHash);
        gStreamInsertSchemaHash = NULL;
      }
    } else {
      stError("failed to remove shared stream insert schema, code:%d (%s)", code, tstrerror(code));
    }
  }
  taosWUnLockLatch(&gStreamInsertSchemaLatch);
}

static int32_t removeStreamInsertTableInfo(int64_t streamId, int64_t groupId, int8_t tbType) {
  int64_t key[2] = {0};
  streamInsertTableKey(streamId, groupId, tbType, key);
  taosWLockLatch(&gStreamInsertTableLatch);
  int32_t code = taosHashRemove(gStreamGrpTableHash, key, sizeof(key));
  taosWUnLockLatch(&gStreamInsertTableLatch);
  stDebug("removed stream insert table cache entry, streamId:%" PRIx64 ", groupId:%" PRId64 ", code:%d",
          streamId, key[1], code);
  return code;
}

typedef struct SSubmitRes {
  int64_t      affectedRows;
  int32_t      code;
  SSubmitRsp2* pRsp;
} SSubmitRes;

typedef struct SSubmitTbDataMsg {
  int32_t vgId;
  int32_t len;
  void*   pData;
} SSubmitTbDataMsg;

typedef struct SSubmitTbDataSendInfo {
  SSubmitTbDataMsg msg;
  SEpSet epSet;
} SSubmitTbDataSendInfo;

typedef struct SSubmitReqSendInfo {
  SSubmitReq2* msg;
  SEpSet epSet;
} SSubmitReqSendInfo;

static void destroySSubmitTbDataMsg(void* p) {
  if (p == NULL) return;
  SSubmitTbDataMsg* pVg = p;
  taosMemoryFree(pVg->pData);
  taosMemoryFree(pVg);
}

static void destroySSubmitTbDataSendInfo(void* p) {
  if (p == NULL) return;
  SSubmitTbDataSendInfo* pSendInfo = p;
  taosMemoryFree(pSendInfo->msg.pData);
  taosMemoryFree(pSendInfo);
}

typedef struct SDataInserterHandle {
  SDataSinkHandle     sink;
  SDataSinkManager*   pManager;
  STSchema*           pSchema;
  SQueryInserterNode* pNode;
  SInserterParam*     pParam;
  SArray*             pDataBlocks;
  SHashObj*           pCols;
  int32_t             status;
  bool                queryEnd;
  bool                fullOrderColList;
  uint64_t            useconds;
  uint64_t            cachedSize;
  uint64_t            flags;
  TdThreadMutex       mutex;
  bool                mutexInitialized;
  TdThreadMutex       putMutex;
  bool                putMutexInitialized;
  SArray*             pProducerResults; /* SInserterProducerResult */
  int64_t             totalAffectedRows;
  int32_t             firstError;
  int32_t             callbackRefs;
  bool                destroying;
  tsem_t              callbackDone;
  bool                callbackDoneInitialized;
  bool                explain;
  bool                isStbInserter;
  SSchemaWrapper*     pTagSchema;
  const char*         dbFName;
  SHashObj*           dbVgInfoMap;
  SUseDbRsp*          pRsp;
} SDataInserterHandle;

typedef struct SInserterProducerResult {
  SProducerCommitResult result;
  int32_t               callbackRefs;
} SInserterProducerResult;

typedef struct SSubmitRspParam {
  SDataInserterHandle* pInserter;
  void*                putParam;
  int32_t               paraId;
  SSubmitRes            submitRes;
  tsem_t                ready;
  bool                  readyInitialized;
  int32_t               refs;
} SSubmitRspParam;

static void submitRspParamRelease(SSubmitRspParam* pParam) {
  if (NULL == pParam) return;
  if (atomic_sub_fetch_32(&pParam->refs, 1) == 0) {
    if (pParam->readyInitialized) TAOS_UNUSED(tsem_destroy(&pParam->ready));
    taosMemoryFree(pParam);
  }
}

static void submitRspParamFree(void* param) { submitRspParamRelease((SSubmitRspParam*)param); }

static void submitRspParamDestroy(SSubmitRspParam* pParam) {
  submitRspParamRelease(pParam);
}

typedef struct SBuildInsertDataInfo {
  SSubmitTbData  pTbData;
  bool           isFirstBlock;
  bool           isLastBlock;
  int64_t        lastTs;
  bool           needSortMerge;
} SBuildInsertDataInfo;

typedef struct SDropTbCtx {
  SSTriggerDropRequest* req;
  tsem_t                ready;
  int32_t               code;
} SDropTbCtx;
typedef struct SDropTbDataMsg {
  SMsgHead header;
  void*    pData;
} SDropTbDataMsg;

typedef struct SRunnerDropTableInfo {
  SSTriggerDropRequest* pReq;
  int32_t               code;
} SRunnerDropTableInfo;

static int32_t initInsertProcessInfo(SBuildInsertDataInfo* pBuildInsertDataInfo, int32_t rows) {
  pBuildInsertDataInfo->isLastBlock = false;
  pBuildInsertDataInfo->lastTs = TSKEY_MIN;
  pBuildInsertDataInfo->isFirstBlock = true;
  pBuildInsertDataInfo->needSortMerge = false;

  if (!(pBuildInsertDataInfo->pTbData.aRowP = taosArrayInit(rows, sizeof(SRow*)))) {
    return terrno;
  }

  return TSDB_CODE_SUCCESS;
}

static void freeCacheTbInfo(void* pp) {
  if (pp == NULL || *(SInsertTableInfo**)pp == NULL) {
    return;
  }
  SInsertTableInfo* pTbInfo = *(SInsertTableInfo**)pp;
  if (pTbInfo->tbname) {
    taosMemFree(pTbInfo->tbname);
    pTbInfo->tbname = NULL;
  }
  if (pTbInfo->pSharedSchema) {
    releaseStreamInsertSchema(pTbInfo->pSharedSchema);
    pTbInfo->pSharedSchema = NULL;
    pTbInfo->pSchema = NULL;
  } else if (pTbInfo->pSchema) {
    tDestroyTSchema(pTbInfo->pSchema);
    pTbInfo->pSchema = NULL;
  }
  taosMemoryFree(pTbInfo);
}

int32_t initInserterGrpInfo() {
  gStreamGrpTableHash = taosHashInit(STREAM_GRP_TABLE_HASH_CAPACITY, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY),
                                     false, HASH_ENTRY_LOCK);
  if (NULL == gStreamGrpTableHash) {
    qError("failed to create stream group table hash");
    return terrno;
  }
  taosHashSetFreeFp(gStreamGrpTableHash, freeCacheTbInfo);
  return TSDB_CODE_SUCCESS;
}

void destroyInserterGrpInfo() {
  static int8_t destoryGrpInfo = 0;
  int8_t        flag = atomic_val_compare_exchange_8(&destoryGrpInfo, 0, 1);
  if (flag != 0) {
    return;
  }
  if (NULL != gStreamGrpTableHash) {
    taosHashCleanup(gStreamGrpTableHash);
    gStreamGrpTableHash = NULL;
  }
}

static const SVCreateTbRsp* firstCreateResponse(const SSubmitRsp2* rsp) {
  return rsp && taosArrayGetSize(rsp->aCreateTbRsp) ? taosArrayGet(rsp->aCreateTbRsp, 0) : NULL;
}

static int32_t checkInsertTableResponse(const SVCreateTbRsp* pCreateTbRsp, const SInsertTableInfo* res,
                                        bool* pTableChanged) {
  if (!pCreateTbRsp) return TSDB_CODE_MND_STREAM_INTERNAL_ERROR;
  if (pCreateTbRsp->code != 0 && pCreateTbRsp->code != TSDB_CODE_TDB_TABLE_ALREADY_EXIST) {
    stError("create table failed, code:%d", pCreateTbRsp->code);
    return pCreateTbRsp->code;
  }
  if (!pCreateTbRsp->pMeta || pCreateTbRsp->pMeta->tuid == 0) {
    stError("cannot get tuid when creating table");
    return TSDB_CODE_MND_STREAM_INTERNAL_ERROR;
  }

  *pTableChanged = false;
  if (res->vgid != pCreateTbRsp->pMeta->vgId || res->uid != pCreateTbRsp->pMeta->tuid ||
      (pCreateTbRsp->pMeta->sversion != 0 && res->version != pCreateTbRsp->pMeta->sversion)) {
    *pTableChanged = true;
  }

  stDebug("checked stream insert table response, uid:%" PRIu64 ", vgid:%d, version:%d, changed:%d",
          pCreateTbRsp->pMeta->tuid, pCreateTbRsp->pMeta->vgId, pCreateTbRsp->pMeta->sversion, *pTableChanged);

  return TSDB_CODE_SUCCESS;
}

static int32_t createNewInsertTbInfo(const SVCreateTbRsp* pCreateTbRsp, SInsertTableInfo* pOldInsertTbInfo,
                                     SInsertTableInfo** ppNewInsertTbInfo) {
  if (pCreateTbRsp->code != 0 && pCreateTbRsp->code != TSDB_CODE_TDB_TABLE_ALREADY_EXIST) {
    stError("create table failed, code:%d", pCreateTbRsp->code);
    return pCreateTbRsp->code;
  }

  SInsertTableInfo* res = taosMemoryCalloc(1, sizeof(SInsertTableInfo));
  if (res == NULL) {
    return terrno;
  }
  res->tbname = taosStrdup(pOldInsertTbInfo->tbname);
  if (res->tbname == NULL) {
    taosMemoryFree(res);
    stError("failed to allocate memory for table name");
    return terrno;
  }

  res->uid = pCreateTbRsp->pMeta->tuid;
  res->vgid = pCreateTbRsp->pMeta->vgId;

  res->version = pCreateTbRsp->pMeta->sversion != 0 ? pCreateTbRsp->pMeta->sversion : pOldInsertTbInfo->version;
  if (res->version == pOldInsertTbInfo->version && pOldInsertTbInfo->pSharedSchema != NULL) {
    taosWLockLatch(&gStreamInsertSchemaLatch);
    res->pSharedSchema = pOldInsertTbInfo->pSharedSchema;
    ++res->pSharedSchema->refCount;
    res->pSchema = res->pSharedSchema->pSchema;
    taosWUnLockLatch(&gStreamInsertSchemaLatch);
  } else {
    res->pSchema = tBuildTSchema(pCreateTbRsp->pMeta->pSchemas, pCreateTbRsp->pMeta->numOfColumns, res->version);
    int32_t code = res->pSchema == NULL ? terrno : shareStreamInsertSchema(res);
    if (code != TSDB_CODE_SUCCESS) {
      stError("failed to build shared schema for table:%s, version:%d, code:%d (%s)",
              res->tbname, res->version, code, tstrerror(code));
      freeCacheTbInfo(&res);
      return code;
    }
  }
  *ppNewInsertTbInfo = res;
  return TSDB_CODE_SUCCESS;
}

static int32_t updateInsertGrpTableInfo(SStreamDataInserterInfo* pInserterInfo, const SVCreateTbRsp* pCreateTbRsp,
                                        int8_t tbType) {
  int32_t            code = TSDB_CODE_SUCCESS;
  int32_t            lino = 0;
  int64_t            key[2] = {0};
  streamInsertTableKey(pInserterInfo->streamId, pInserterInfo->groupId, tbType, key);
  taosWLockLatch(&gStreamInsertTableLatch);
  SInsertTableInfo** ppTbRes = taosHashAcquire(gStreamGrpTableHash, key, sizeof(key));
  if (NULL == ppTbRes || *ppTbRes == NULL) {
    code = TSDB_CODE_MND_STREAM_INTERNAL_ERROR;
    goto _exit;
  }

  bool tableChanged = false;
  code = checkInsertTableResponse(pCreateTbRsp, *ppTbRes, &tableChanged);
  QUERY_CHECK_CODE(code, lino, _exit);

  if (tableChanged) {
    SInsertTableInfo* pNewInfo = NULL;
    code = createNewInsertTbInfo(pCreateTbRsp, *ppTbRes, &pNewInfo);
    QUERY_CHECK_CODE(code, lino, _exit);
    QUERY_CHECK_NULL(pNewInfo, code, lino, _exit, TSDB_CODE_MND_STREAM_INTERNAL_ERROR);

    code = taosHashRemove(gStreamGrpTableHash, key, sizeof(key));
    if (code != TSDB_CODE_SUCCESS) {
      freeCacheTbInfo(&pNewInfo);
      QUERY_CHECK_CODE(code, lino, _exit);
    }
    code = taosHashPut(gStreamGrpTableHash, key, sizeof(key), &pNewInfo, sizeof(SInsertTableInfo*));

    if (code != TSDB_CODE_SUCCESS) {
      freeCacheTbInfo(&pNewInfo);
      stError("failed to put new insert tbInfo for streamId:%" PRIx64 ", groupId:%" PRIx64 ", code:%d",
              pInserterInfo->streamId, pInserterInfo->groupId, code);
      QUERY_CHECK_CODE(code, lino, _exit);
    }

    stDebug("update table info for streamId:%" PRIx64 ", groupId:%" PRId64 ", uid:%" PRId64 ", vgid:%" PRId64
           ", version:%d",
           pInserterInfo->streamId, pInserterInfo->groupId, pNewInfo->uid, pNewInfo->vgid, pNewInfo->version);
  }
_exit:
  if (code != TSDB_CODE_SUCCESS) {
    stError("failed to check and reset table info for streamId:%" PRIx64 ", groupId:%" PRIx64 ", code:%d",
            pInserterInfo->streamId, pInserterInfo->groupId, code);
  }
  taosHashRelease(gStreamGrpTableHash, ppTbRes);
  taosWUnLockLatch(&gStreamInsertTableLatch);
  return code;
}

static int32_t buildTSchmaFromInserter(SStreamInserterParam* pInsertParam, STSchema** ppTSchema);
static int32_t initTableInfo(SDataInserterHandle* pInserter, SStreamDataInserterInfo* pInserterInfo) {
  int32_t           code = TSDB_CODE_SUCCESS;
  int32_t           lino = 0;
  int64_t           key[2] = {0};
  SStreamInserterParam* pInsertParam = pInserter->pParam->streamInserterParam;
  streamInsertTableKey(pInserterInfo->streamId, pInserterInfo->groupId, pInsertParam->tbType, key);
  taosWLockLatch(&gStreamInsertTableLatch);
  
  // Check if key already exists to avoid unnecessary allocation
  SInsertTableInfo** ppExisting = taosHashGet(gStreamGrpTableHash, key, sizeof(key));
  if (ppExisting != NULL && *ppExisting != NULL) {
    taosWUnLockLatch(&gStreamInsertTableLatch);
    return TSDB_CODE_SUCCESS;
  }

  SInsertTableInfo* res = taosMemoryCalloc(1, sizeof(SInsertTableInfo));
  if (res == NULL) {
    code = terrno;
    goto _return;
  }

  res->uid = 0;
  if (pInsertParam->tbType == TSDB_NORMAL_TABLE) {
    res->version = 1;
  } else {
    res->version = pInsertParam->sver;
  }

  res->tbname = taosStrdup(pInserterInfo->tbName);
  if (res->tbname == NULL) {
    code = terrno;
    goto _return;
  }

  code = buildTSchmaFromInserter(pInserter->pParam->streamInserterParam, &res->pSchema);
  QUERY_CHECK_CODE(code, lino, _return);
  code = shareStreamInsertSchema(res);
  QUERY_CHECK_CODE(code, lino, _return);

  code = taosHashPut(gStreamGrpTableHash, key, sizeof(key), &res, sizeof(SInsertTableInfo*));
  if (code == TSDB_CODE_SUCCESS) {
    stDebug("cached stream insert table, streamId:%" PRIx64 ", groupId:%" PRId64 ", table:%s, version:%d",
            key[0], key[1], res->tbname, res->version);
  }

_return:
  if (code != TSDB_CODE_SUCCESS) {
    stError("failed to build table info for streamId:%" PRIx64 ", groupId:%" PRIx64 ", code:%d",
            pInserterInfo->streamId, pInserterInfo->groupId, code);
    freeCacheTbInfo(&res);
  }
  taosWUnLockLatch(&gStreamInsertTableLatch);
  return code;
}

#ifdef BUILD_TEST
int32_t dataInserterTestInitTableInfo(SStreamInserterParam* pParam, SStreamDataInserterInfo* pInfo) {
  SInserterParam param = {.streamInserterParam = pParam};
  SDataInserterHandle inserter = {.pParam = &param};
  return initTableInfo(&inserter, pInfo);
}

int32_t dataInserterTestUpdateTableInfo(SStreamDataInserterInfo* pInfo, SSubmitRsp2* pRsp, int8_t tbType) {
  return updateInsertGrpTableInfo(pInfo, firstCreateResponse(pRsp), tbType);
}

int32_t dataInserterTestRemoveTableInfo(int64_t streamId, int64_t groupId, int8_t tbType) {
  return removeStreamInsertTableInfo(streamId, groupId, tbType);
}

int64_t dataInserterTestSharedSchemaCount(void) {
  taosRLockLatch(&gStreamInsertSchemaLatch);
  int64_t count = gStreamInsertSchemaHash == NULL ? 0 : taosHashGetSize(gStreamInsertSchemaHash);
  taosRUnLockLatch(&gStreamInsertSchemaLatch);
  return count;
}
#endif

static bool colsIsSupported(const STableMetaRsp* pTableMetaRsp, const SStreamInserterParam* pInserterParam) {
  SArray* pCreatingFields = pInserterParam->pFields;

  for (int32_t i = 0; i < pCreatingFields->size; ++i) {
    SFieldWithOptions* pField = taosArrayGet(pCreatingFields, i);
    if (NULL == pField) {
      stError("isSupportedSTableSchema: failed to get field from array");
      return false;
    }

    for (int j = 0; j < pTableMetaRsp->numOfColumns; ++j) {
      if (strncmp(pTableMetaRsp->pSchemas[j].name, pField->name, TSDB_COL_NAME_LEN) == 0) {
        if (pTableMetaRsp->pSchemas[j].type == pField->type && pTableMetaRsp->pSchemas[j].bytes == pField->bytes) {
          break;
        } else {
          return false;
        }
      }
    }
  }
  return true;
}

static bool TagsIsSupported(const STableMetaRsp* pTableMetaRsp, const SStreamInserterParam* pInserterParam) {
  SArray* pCreatingTags = pInserterParam->pTagFields;

  int32_t            tagIndexOffset = -1;
  SFieldWithOptions* pField = taosArrayGet(pCreatingTags, 0);
  if (NULL == pField) {
    stError("isSupportedSTableSchema: failed to get field from array");
    return false;
  }
  for (int32_t i = 0; i < pTableMetaRsp->numOfColumns + pTableMetaRsp->numOfTags; ++i) {
    if (strncmp(pTableMetaRsp->pSchemas[i].name, pField->name, TSDB_COL_NAME_LEN) != 0) {
      tagIndexOffset = i;
      break;
    }
  }
  if (tagIndexOffset == -1) {
    stError("isSupportedSTableSchema: failed to get tag index");
    return false;
  }

  for (int32_t i = 0; i < pTableMetaRsp->numOfTags; ++i) {
    int32_t            index = i + tagIndexOffset;
    SFieldWithOptions* pField = taosArrayGet(pCreatingTags, i);
    if (NULL == pField) {
      stError("isSupportedSTableSchema: failed to get field from array");
      return false;
    }

    for(int32_t j = 0; j < pTableMetaRsp->numOfTags; ++j) {
      if (strncmp(pTableMetaRsp->pSchemas[index].name, pField->name, TSDB_COL_NAME_LEN) == 0) {
        if (pTableMetaRsp->pSchemas[index].type == pField->type &&
            pTableMetaRsp->pSchemas[index].bytes == pField->bytes) {
          break;
        } else {
          return false;
        }
      }
    }
  }
  return true;
}

static bool isSupportedSTableSchema(const STableMetaRsp* pTableMetaRsp, const SStreamInserterParam* pInserterParam) {
  if (!colsIsSupported(pTableMetaRsp, pInserterParam)) {
    return false;
  }
  if (!TagsIsSupported(pTableMetaRsp, pInserterParam)) {
    return false;
  }
  return true;
}

static bool isSupportedNTableSchema(const STableMetaRsp* pTableMetaRsp, const SStreamInserterParam* pInserterParam) {
  return colsIsSupported(pTableMetaRsp, pInserterParam);
}

static int32_t checkAndSaveCreateGrpTableInfo(const SVCreateTbRsp* pCreateTbRsp, SDataInserterHandle* pInserthandle,
                                              SStreamDataInserterInfo* pInserterInfo) {
  int32_t     code = TSDB_CODE_SUCCESS;
  int8_t      tbType = pInserthandle->pParam->streamInserterParam->tbType;

  if (!pCreateTbRsp || !pCreateTbRsp->pMeta) return TSDB_CODE_INVALID_MSG;
  SStreamInserterParam* pInserterParam = pInserthandle->pParam->streamInserterParam;

  if (tbType == TSDB_CHILD_TABLE || tbType == TSDB_SUPER_TABLE) {
    if (!isSupportedSTableSchema(pCreateTbRsp->pMeta, pInserterParam)) {
      stError("create table failed, schema is not supported");
      return TSDB_CODE_STREAM_INSERT_SCHEMA_NOT_MATCH;
    }
  } else if (tbType == TSDB_NORMAL_TABLE) {
    if (!isSupportedNTableSchema(pCreateTbRsp->pMeta, pInserterParam)) {
      stError("create table failed, schema is not supported");
      return TSDB_CODE_STREAM_INSERT_SCHEMA_NOT_MATCH;
    }
  } else {
    stError("checkAndSaveCreateGrpTableInfo failed, tbType:%d is not supported", tbType);
    return TSDB_CODE_MND_STREAM_INTERNAL_ERROR;
  }

  return updateInsertGrpTableInfo(pInserterInfo, pCreateTbRsp, tbType);
}

static void inserterCallbackRefRelease(SDataInserterHandle* pInserter) {
  bool signal = false;
  if (taosThreadMutexLock(&pInserter->mutex) != TSDB_CODE_SUCCESS) return;
  if (pInserter->callbackRefs > 0) --pInserter->callbackRefs;
  signal = pInserter->destroying && pInserter->callbackRefs == 0;
  (void)taosThreadMutexUnlock(&pInserter->mutex);
  if (signal && pInserter->callbackDoneInitialized) TAOS_UNUSED(tsem_post(&pInserter->callbackDone));
}

static bool isRetryableStreamInsertError(int32_t code, const SStreamDataInserterInfo* pInfo) {
  if (pInfo == NULL) return false;

  return code == TSDB_CODE_STREAM_INSERT_TBINFO_NOT_FOUND ||
         (code == TSDB_CODE_TDB_TABLE_NOT_EXIST && !pInfo->isAutoCreateTable) ||
         (code == TSDB_CODE_VND_INVALID_VGROUP_ID && pInfo->isAutoCreateTable);
}

static bool isRetryableStreamSubmitError(const SSubmitRspParam* pParam) {
  return pParam != NULL && pParam->putParam != NULL &&
         isRetryableStreamInsertError(pParam->submitRes.code,
                                      (SStreamDataInserterInfo*)pParam->putParam);
}

// Decode one submit reply into pSubmitRes. The caller owns the receipt: the per-producer callback
// waits on its own semaphore, while the stream batch path drives the reply through the sink state.
static void applySubmitReply(SDataInserterHandle* pInserter, SSubmitRes* pSubmitRes,
                             SStreamDataInserterInfo* putParam, const SDataBuf* pMsg, int32_t code) {
  int32_t code2 = 0;
  if (code) {
    pSubmitRes->code = code;
  } else {
    pSubmitRes->code = TSDB_CODE_SUCCESS;
  }
  SDecoder coder = {0};

  if (code == TSDB_CODE_SUCCESS) {
    if (pMsg == NULL || pMsg->pData == NULL || pMsg->len <= 0) {
      pSubmitRes->code = TSDB_CODE_INVALID_MSG;
      goto _return;
    }
    pSubmitRes->pRsp = taosMemoryCalloc(1, sizeof(SSubmitRsp2));
    if (NULL == pSubmitRes->pRsp) {
      pSubmitRes->code = terrno;
      goto _return;
    }

    tDecoderInit(&coder, pMsg->pData, pMsg->len);
    code = tDecodeSSubmitRsp2(&coder, pSubmitRes->pRsp);
    if (code) {
      tDestroySSubmitRsp2(pSubmitRes->pRsp, TSDB_MSG_FLG_DECODE);
      taosMemoryFree(pSubmitRes->pRsp);
      pSubmitRes->pRsp = NULL;
      pSubmitRes->code = code;
      goto _return;
    }

    if (pSubmitRes->pRsp->affectedRows > 0) {
      SArray* pCreateTbList = pSubmitRes->pRsp->aCreateTbRsp;
      int32_t numOfTables = taosArrayGetSize(pCreateTbList);

      for (int32_t i = 0; i < numOfTables; ++i) {
        SVCreateTbRsp* pRsp = taosArrayGet(pCreateTbList, i);
        if (NULL == pRsp) {
          pSubmitRes->code = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
          goto _return;
        }
        if (TSDB_CODE_SUCCESS != pRsp->code && TSDB_CODE_TDB_TABLE_ALREADY_EXIST != pRsp->code) {
          code = pRsp->code;
          tDestroySSubmitRsp2(pSubmitRes->pRsp, TSDB_MSG_FLG_DECODE);
          taosMemoryFree(pSubmitRes->pRsp);
          pSubmitRes->pRsp = NULL;
          pSubmitRes->code = code;
          goto _return;
        }
      }
    }

    if (putParam != NULL && putParam->isAutoCreateTable) {
      code2 = updateInsertGrpTableInfo(putParam, firstCreateResponse(pSubmitRes->pRsp),
                                       pInserter->pParam->streamInserterParam->tbType);
    }

    if (putParam != NULL && putParam->affectedRows >= 0) {
      putParam->affectedRows = pSubmitRes->pRsp->affectedRows;
    }
    pSubmitRes->affectedRows += pSubmitRes->pRsp->affectedRows;
    qDebug("submit rsp received, affectedRows:%d, total:%" PRId64, pSubmitRes->pRsp->affectedRows,
           pSubmitRes->affectedRows);
    tDestroySSubmitRsp2(pSubmitRes->pRsp, TSDB_MSG_FLG_DECODE);
    taosMemoryFree(pSubmitRes->pRsp);
    pSubmitRes->pRsp = NULL;
  } else if ((TSDB_CODE_TDB_TABLE_ALREADY_EXIST == code && putParam != NULL && putParam->isAutoCreateTable) ||
             TSDB_CODE_TDB_INVALID_TABLE_SCHEMA_VER == code) {
    if (pMsg == NULL || pMsg->pData == NULL || pMsg->len <= 0) {
      pSubmitRes->code = TSDB_CODE_INVALID_MSG;
      goto _return;
    }
    pSubmitRes->code = TSDB_CODE_TDB_TABLE_ALREADY_EXIST;
    pSubmitRes->pRsp = taosMemoryCalloc(1, sizeof(SSubmitRsp2));
    if (NULL == pSubmitRes->pRsp) {
      code2 = terrno;
      goto _return;
    }

    tDecoderInit(&coder, pMsg->pData, pMsg->len);
    code2 = tDecodeSSubmitRsp2(&coder, pSubmitRes->pRsp);
    if (code2 == TSDB_CODE_SUCCESS) {
      code2 = checkAndSaveCreateGrpTableInfo(firstCreateResponse(pSubmitRes->pRsp), pInserter, putParam);
    }
    tDestroySSubmitRsp2(pSubmitRes->pRsp, TSDB_MSG_FLG_DECODE);
    taosMemoryFree(pSubmitRes->pRsp);
    pSubmitRes->pRsp = NULL;
  }

_return:

  if (code2) {
    qError("update inserter table info failed, error:%s", tstrerror(code2));
    if (pSubmitRes->code == TSDB_CODE_SUCCESS) pSubmitRes->code = code2;
  }
  tDecoderClear(&coder);
}

int32_t inserterCallback(void* param, SDataBuf* pMsg, int32_t code) {
  SSubmitRspParam* pParam = (SSubmitRspParam*)param;
  if (pParam == NULL || pParam->pInserter == NULL) {
    if (pMsg != NULL) {
      taosMemoryFree(pMsg->pData);
      taosMemoryFree(pMsg->pEpSet);
    }
    return TSDB_CODE_INVALID_PARA;
  }
  SDataInserterHandle* pInserter = pParam->pInserter;

  (void)taosThreadMutexLock(&pInserter->mutex);
  applySubmitReply(pInserter, &pParam->submitRes, (SStreamDataInserterInfo*)pParam->putParam, pMsg, code);

  if (!pInserter->destroying) {
    for (int32_t i = 0; i < (int32_t)taosArrayGetSize(pInserter->pProducerResults); ++i) {
      SInserterProducerResult* pResult = taosArrayGet(pInserter->pProducerResults, i);
      if (pResult != NULL && pResult->result.paraId == pParam->paraId) {
        pResult->result.code = pParam->submitRes.code;
        pResult->result.affectedRows += pParam->submitRes.affectedRows;
        pResult->result.callbackDone = true;
        if (pResult->callbackRefs > 0) --pResult->callbackRefs;
        break;
      }
    }
    if (pParam->submitRes.code == TSDB_CODE_SUCCESS) {
      pInserter->totalAffectedRows += pParam->submitRes.affectedRows;
    } else if (!isRetryableStreamSubmitError(pParam) && pInserter->firstError == TSDB_CODE_SUCCESS) {
      pInserter->firstError = pParam->submitRes.code;
    }
  } else {
    for (int32_t i = 0; i < (int32_t)taosArrayGetSize(pInserter->pProducerResults); ++i) {
      SInserterProducerResult* pResult = taosArrayGet(pInserter->pProducerResults, i);
      if (pResult != NULL && pResult->result.paraId == pParam->paraId && pResult->callbackRefs > 0) {
        --pResult->callbackRefs;
        break;
      }
    }
  }
  (void)taosThreadMutexUnlock(&pInserter->mutex);
  TAOS_UNUSED(tsem_post(&pParam->ready));
  inserterCallbackRefRelease(pInserter);

  if (pMsg != NULL) {
    taosMemoryFree(pMsg->pData);
    taosMemoryFree(pMsg->pEpSet);
  }

  return TSDB_CODE_SUCCESS;
}

static int32_t waitInserterSubmit(SDataInserterHandle* pInserter, SSubmitRspParam* pParam, int32_t* pCode) {
  (void)pInserter;
  if (pParam == NULL || pCode == NULL) return TSDB_CODE_INVALID_PARA;
  int32_t code = tsem_wait(&pParam->ready);
  if (code != TSDB_CODE_SUCCESS) {
    submitRspParamDestroy(pParam);
    return code;
  }
  *pCode = pParam->submitRes.code;
  submitRspParamDestroy(pParam);
  return TSDB_CODE_SUCCESS;
}

void freeUseDbOutput_tmp(void* ppOutput) {
  if (NULL == ppOutput) {
    return;
  }
  SUseDbOutput* pOut = *(SUseDbOutput**)ppOutput;
  if (pOut == NULL) {
    return;
  }

  if (pOut->dbVgroup) {
    freeVgInfo(pOut->dbVgroup);
  }
  taosMemFree(pOut);
  *(SUseDbOutput**)ppOutput = NULL;
}

static int32_t processUseDbRspForInserter(void* param, SDataBuf* pMsg, int32_t code) {
  int32_t       lino = 0;
  SDBVgInfoReq* pVgInfoReq = (SDBVgInfoReq*)param;

  if (TSDB_CODE_SUCCESS != code) {
    goto _return;
  }

  if (pMsg == NULL || pMsg->pData == NULL) {
    code = TSDB_CODE_INVALID_MSG;
    QUERY_CHECK_CODE(code, lino, _return);
  }

  // calloc (not malloc) so a failed or partial deserialize leaves a zeroed struct that
  // tFreeSUsedbRsp() can clean up without touching uninitialized pointers.
  pVgInfoReq->pRsp = taosMemoryCalloc(1, sizeof(SUseDbRsp));
  QUERY_CHECK_NULL(pVgInfoReq->pRsp, code, lino, _return, terrno);

  code = tDeserializeSUseDbRsp(pMsg->pData, (int32_t)pMsg->len, pVgInfoReq->pRsp);
  QUERY_CHECK_CODE(code, lino, _return);

_return:
  if (pMsg != NULL) {
    taosMemoryFreeClear(pMsg->pData);
    taosMemoryFreeClear(pMsg->pEpSet);
  }
  if (code != 0){
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
    // Never hand a failed or half-deserialized response to the waiter.
    if (pVgInfoReq->pRsp != NULL) {
      tFreeSUsedbRsp(pVgInfoReq->pRsp);
      taosMemoryFreeClear(pVgInfoReq->pRsp);
    }
  }
  // Record the response code before posting so the waiter observes the real error;
  // tsem_post() provides the release semantics for the fields written above.
  pVgInfoReq->rspCode = (code == TSDB_CODE_SUCCESS) ? TSDB_CODE_SUCCESS : rpcCvtErrCode(code);
  int ret = tsem_post(&pVgInfoReq->ready);
  if (ret != 0) {
    qError("%s failed code: %d", __func__, ret);
  }
  return code;
}


int inserterVgInfoComp(const void* lp, const void* rp) {
  SVgroupInfo* pLeft = (SVgroupInfo*)lp;
  SVgroupInfo* pRight = (SVgroupInfo*)rp;
  if (pLeft->hashBegin < pRight->hashBegin) {
    return -1;
  } else if (pLeft->hashBegin > pRight->hashBegin) {
    return 1;
  }

  return 0;
}

static int32_t buildDbVgInfoMap(void* clientRpc, const char* dbFName, SUseDbOutput* output) {
  int32_t      code = TSDB_CODE_SUCCESS;
  int32_t      lino = 0;
  char*        buf1 = NULL;
  SUseDbReq*   pReq = NULL;
  SDBVgInfoReq dbVgInfoReq = {0};
  code = tsem_init(&dbVgInfoReq.ready, 0, 0);
  if (code != TSDB_CODE_SUCCESS) {
    qError("tsem_init failed, error:%s", tstrerror(code));
    return code;
  }

  pReq = taosMemoryMalloc(sizeof(SUseDbReq));
  QUERY_CHECK_NULL(pReq, code, lino, _return, terrno);

  tstrncpy(pReq->db, dbFName, TSDB_DB_FNAME_LEN);
  QUERY_CHECK_CODE(code, lino, _return);

  int32_t contLen = tSerializeSUseDbReq(NULL, 0, pReq);
  buf1 = taosMemoryCalloc(1, contLen);
  QUERY_CHECK_NULL(buf1, code, lino, _return, terrno);

  int32_t tempRes = tSerializeSUseDbReq(buf1, contLen, pReq);
  if (tempRes < 0) {
    QUERY_CHECK_CODE(terrno, lino, _return);
  }

  SEpSet pEpSet = {0};
  code = getCurrentMnodeEpset(&pEpSet);
  QUERY_CHECK_CODE(code, lino, _return);

  SMsgSendInfo* pMsgSendInfo = taosMemoryCalloc(1, sizeof(SMsgSendInfo));
  QUERY_CHECK_NULL(pMsgSendInfo, code, lino, _return, terrno);

  pMsgSendInfo->param = &dbVgInfoReq;
  pMsgSendInfo->msgInfo.pData = buf1;
  buf1 = NULL;
  pMsgSendInfo->msgInfo.len = contLen;
  pMsgSendInfo->msgType = TDMT_MND_GET_DB_INFO;
  pMsgSendInfo->fp = processUseDbRspForInserter;
  // pMsgSendInfo->requestId = pTaskInfo->id.queryId;

  code = asyncSendMsgToServer(clientRpc, &pEpSet, NULL, pMsgSendInfo);
  QUERY_CHECK_CODE(code, lino, _return);

  code = tsem_wait(&dbVgInfoReq.ready);
  QUERY_CHECK_CODE(code, lino, _return);

  // MNode / RPC / deserialize failures are reported by the callback; propagate the
  // real error instead of falling through to queryBuildUseDbOutput() with a NULL rsp.
  if (dbVgInfoReq.rspCode != TSDB_CODE_SUCCESS) {
    code = dbVgInfoReq.rspCode;
    QUERY_CHECK_CODE(code, lino, _return);
  }
  if (dbVgInfoReq.pRsp == NULL) {
    code = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
    QUERY_CHECK_CODE(code, lino, _return);
  }

  code = queryBuildUseDbOutput(output, dbVgInfoReq.pRsp);
  QUERY_CHECK_CODE(code, lino, _return);

  output->dbVgroup->vgArray = taosArrayInit(dbVgInfoReq.pRsp->vgNum, sizeof(SVgroupInfo));
  if (NULL == output->dbVgroup->vgArray) {
    code = terrno;
    QUERY_CHECK_CODE(code, lino, _return);
  }

  void* pIter = taosHashIterate(output->dbVgroup->vgHash, NULL);
  while (pIter) {
    if (NULL == taosArrayPush(output->dbVgroup->vgArray, pIter)) {
      taosHashCancelIterate(output->dbVgroup->vgHash, pIter);
      code = terrno;
      QUERY_CHECK_CODE(code, lino, _return);
    }

    pIter = taosHashIterate(output->dbVgroup->vgHash, pIter);
  }

  taosArraySort(output->dbVgroup->vgArray, inserterVgInfoComp);

_return:

  if (code) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
    taosMemoryFree(buf1);
  }
  taosMemoryFree(pReq);
  TAOS_UNUSED(tsem_destroy(&dbVgInfoReq.ready));
  if (dbVgInfoReq.pRsp) {
    tFreeSUsedbRsp(dbVgInfoReq.pRsp);
    taosMemoryFreeClear(dbVgInfoReq.pRsp);
  }
  return code;
}

int32_t inserterBuildCreateTbReq(SVCreateTbReq* pTbReq, const char* tname, STag* pTag, int64_t suid, const char* sname,
                                 SArray* tagName, uint8_t tagNum, int32_t ttl) {
  pTbReq->type = TD_CHILD_TABLE;
  pTbReq->ctb.pTag = (uint8_t*)pTag;
  pTbReq->name = taosStrdup(tname);
  if (!pTbReq->name) return terrno;
  pTbReq->ctb.suid = suid;
  pTbReq->ctb.tagNum = tagNum;
  if (sname) {
    pTbReq->ctb.stbName = taosStrdup(sname);
    if (!pTbReq->ctb.stbName) {
      taosMemoryFree(pTbReq->name);
      return terrno;
    }
  }
  pTbReq->ctb.tagName = tagName;
  pTbReq->ttl = ttl;
  pTbReq->commentLen = -1;

  return TSDB_CODE_SUCCESS;
}

int32_t inserterHashValueComp(void const* lp, void const* rp) {
  uint32_t*    key = (uint32_t*)lp;
  SVgroupInfo* pVg = (SVgroupInfo*)rp;

  if (*key < pVg->hashBegin) {
    return -1;
  } else if (*key > pVg->hashEnd) {
    return 1;
  }

  return 0;
}


int32_t inserterGetVgInfo(SDBVgInfo* dbInfo, char* tbName, SVgroupInfo* pVgInfo) {
  if (NULL == dbInfo) {
    return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  }

  if (NULL == dbInfo->vgArray) {
    qError("empty db vgArray, hashSize:%d", taosHashGetSize(dbInfo->vgHash));
    return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  }

  uint32_t hashValue =
      taosGetTbHashVal(tbName, (int32_t)strlen(tbName), dbInfo->hashMethod, dbInfo->hashPrefix, dbInfo->hashSuffix);
  SVgroupInfo* vgInfo = taosArraySearch(dbInfo->vgArray, &hashValue, inserterHashValueComp, TD_EQ);
  if (NULL == vgInfo) {
    qError("no hash range found for hash value [%u], table:%s, numOfVgId:%d", hashValue, tbName,
           (int32_t)taosArrayGetSize(dbInfo->vgArray));
    return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  }
  
  *pVgInfo = *vgInfo;
  qDebug("insert get vgInfo, tbName:%s vgId:%d epset(%s:%d)", tbName, pVgInfo->vgId, pVgInfo->epSet.eps[0].fqdn,
        pVgInfo->epSet.eps[0].port);
        
  return TSDB_CODE_SUCCESS;
}

int32_t inserterGetVgId(SDBVgInfo* dbInfo, char* tbName, int32_t* vgId) {
  SVgroupInfo vgInfo = {0};
  int32_t     code = inserterGetVgInfo(dbInfo, tbName, &vgInfo);
  if (code != TSDB_CODE_SUCCESS) {
    qError("inserterGetVgId failed, code:%d", code);
    return code;
  }
  *vgId = vgInfo.vgId;

  return TSDB_CODE_SUCCESS;
}

int32_t inserterGetDbVgInfo(SDataInserterHandle* pInserter, const char* dbFName, SDBVgInfo** dbVgInfo) {
  int32_t       code = TSDB_CODE_SUCCESS;
  int32_t       line = 0;
  SUseDbOutput* output = NULL;

  // QRY_PARAM_CHECK(dbVgInfo);
  // QRY_PARAM_CHECK(pInserter);
  // QRY_PARAM_CHECK(name);

  if (pInserter->dbVgInfoMap == NULL) {
    pInserter->dbVgInfoMap = taosHashInit(4, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), false, HASH_NO_LOCK);
    if (pInserter->dbVgInfoMap == NULL) {
      return TSDB_CODE_OUT_OF_MEMORY;
    }
  }

  SUseDbOutput** find = (SUseDbOutput**)taosHashGet(pInserter->dbVgInfoMap, dbFName, strlen(dbFName));

  if (find == NULL) {
    // calloc (not malloc): the failure path calls freeUseDbOutput_tmp(), which reads
    // output->dbVgroup; an uncleared struct would free/hash-clean a garbage pointer.
    output = taosMemoryCalloc(1, sizeof(SUseDbOutput));
    if (output == NULL) {
      return TSDB_CODE_OUT_OF_MEMORY;
    }

    code = buildDbVgInfoMap(pInserter->pParam->readHandle->pMsgCb->clientRpc, dbFName, output);
    QUERY_CHECK_CODE(code, line, _return);

    code = taosHashPut(pInserter->dbVgInfoMap, dbFName, strlen(dbFName), &output, POINTER_BYTES);
    QUERY_CHECK_CODE(code, line, _return);
  } else {
    output = *find;
  }

  *dbVgInfo = output->dbVgroup;
  return code;

_return:
  qError("%s failed at line %d since %s", __func__, line, tstrerror(code));
  freeUseDbOutput_tmp(&output);
  return code;
}

#ifdef BUILD_TEST
int32_t dataInserterTestBuildDbVgInfoMap(void* clientRpc, const char* dbFName, SUseDbOutput* output) {
  return buildDbVgInfoMap(clientRpc, dbFName, output);
}

// Drives inserterGetDbVgInfo() with a synthetic handle and releases its per-inserter
// cache before returning. `repeat` re-uses the same handle to exercise the cache hit
// path. On success the caller owns *ppDbVgInfo.
int32_t dataInserterTestGetDbVgInfo(const char* dbFName, int32_t repeat, SDBVgInfo** ppDbVgInfo,
                                    int32_t* pCacheSize) {
  SMsgCb              msgCb = {0};
  SReadHandle         readHandle = {0};
  SInserterParam      param = {0};
  SDataInserterHandle inserter = {0};
  SDBVgInfo*          dbInfo = NULL;
  int32_t             code = TSDB_CODE_SUCCESS;

  msgCb.clientRpc = (void*)0x1;
  readHandle.pMsgCb = &msgCb;
  param.readHandle = &readHandle;
  inserter.pParam = &param;
  inserter.dbFName = dbFName;

  for (int32_t i = 0; i < (repeat > 0 ? repeat : 1); ++i) {
    code = inserterGetDbVgInfo(&inserter, dbFName, &dbInfo);
    if (code != TSDB_CODE_SUCCESS) break;
  }

  if (pCacheSize != NULL) {
    *pCacheSize = inserter.dbVgInfoMap == NULL ? 0 : (int32_t)taosHashGetSize(inserter.dbVgInfoMap);
  }
  if (code == TSDB_CODE_SUCCESS && ppDbVgInfo != NULL) {
    SUseDbOutput** find = (SUseDbOutput**)taosHashGet(inserter.dbVgInfoMap, dbFName, strlen(dbFName));
    if (find != NULL) {
      *ppDbVgInfo = (*find)->dbVgroup;
      (*find)->dbVgroup = NULL;  // ownership transferred to the caller
    }
  }
  if (inserter.dbVgInfoMap != NULL) {
    taosHashSetFreeFp(inserter.dbVgInfoMap, freeUseDbOutput_tmp);
    taosHashCleanup(inserter.dbVgInfoMap);
  }
  return code;
}
#endif

int32_t getTableVgInfo(SDataInserterHandle* pInserter, const char* dbFName,
                       const char* tbName, SVgroupInfo* pVgInfo) {
  return getDbVgInfoForExec(pInserter->pParam->readHandle->pMsgCb->clientRpc, dbFName,
                              tbName, pVgInfo);
}

static int32_t sendSubmitRequest(SDataInserterHandle* pInserter, int32_t paraId, SStreamDataInserterInfo* putParam,
                                 void* pMsg, int32_t msgLen, void* pTransporter, SEpSet* pEpset,
                                 SSubmitRspParam** ppParam) {
  if (ppParam == NULL) return TSDB_CODE_INVALID_PARA;
  *ppParam = NULL;
  // send the fetch remote task result reques
  SMsgSendInfo* pMsgSendInfo = taosMemoryCalloc(1, sizeof(SMsgSendInfo));
  if (NULL == pMsgSendInfo) {
    taosMemoryFreeClear(pMsg);
    return terrno;
  }

  SSubmitRspParam* pParam = taosMemoryCalloc(1, sizeof(SSubmitRspParam));
  if (NULL == pParam) {
    taosMemoryFreeClear(pMsg);
    taosMemoryFreeClear(pMsgSendInfo);
    return terrno;
  }
  pParam->pInserter = pInserter;
  pParam->putParam = putParam;
  pParam->paraId = paraId;
  pParam->refs = 1;
  int32_t semCode = tsem_init(&pParam->ready, 0, 0);
  if (semCode != TSDB_CODE_SUCCESS) {
    taosMemoryFree(pParam);
    taosMemoryFreeClear(pMsg);
    taosMemoryFreeClear(pMsgSendInfo);
    return semCode;
  }
  pParam->readyInitialized = true;
  if (taosThreadMutexLock(&pInserter->mutex) != TSDB_CODE_SUCCESS) {
    submitRspParamDestroy(pParam);
    taosMemoryFreeClear(pMsg);
    taosMemoryFreeClear(pMsgSendInfo);
    return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  }
  if (pInserter->destroying || pInserter->firstError != TSDB_CODE_SUCCESS) {
    int32_t rejectCode = pInserter->firstError != TSDB_CODE_SUCCESS ? pInserter->firstError : TSDB_CODE_TSC_QUERY_CANCELLED;
    taosThreadMutexUnlock(&pInserter->mutex);
    submitRspParamDestroy(pParam);
    taosMemoryFreeClear(pMsg);
    taosMemoryFreeClear(pMsgSendInfo);
    return rejectCode;
  }
  SInserterProducerResult* pProducerResult = NULL;
  for (int32_t i = 0; i < (int32_t)taosArrayGetSize(pInserter->pProducerResults); ++i) {
    SInserterProducerResult* pResult = taosArrayGet(pInserter->pProducerResults, i);
    if (pResult != NULL && pResult->result.paraId == paraId) {
      pProducerResult = pResult;
      break;
    }
  }
  if (pProducerResult == NULL) {
    SInserterProducerResult result = {.result = {.paraId = paraId, .code = TSDB_CODE_SUCCESS, .callbackDone = false}};
    if (taosArrayPush(pInserter->pProducerResults, &result) == NULL) {
      taosThreadMutexUnlock(&pInserter->mutex);
      submitRspParamDestroy(pParam);
      taosMemoryFreeClear(pMsg);
      taosMemoryFreeClear(pMsgSendInfo);
      return terrno;
    }
    pProducerResult = taosArrayGet(pInserter->pProducerResults,
                                   (int32_t)taosArrayGetSize(pInserter->pProducerResults) - 1);
  }
  pProducerResult->result.callbackDone = false;
  ++pProducerResult->callbackRefs;
  ++pInserter->callbackRefs;
  taosThreadMutexUnlock(&pInserter->mutex);

  pMsgSendInfo->param = pParam;
  atomic_add_fetch_32(&pParam->refs, 1);
  pMsgSendInfo->msgInfo.pData = pMsg;
  pMsgSendInfo->msgInfo.len = msgLen;
  pMsgSendInfo->msgType = TDMT_VND_SUBMIT;
  pMsgSendInfo->fp = inserterCallback;
  pMsgSendInfo->paramFreeFp = submitRspParamFree;

  int32_t code = asyncSendMsgToServer(pTransporter, pEpset, NULL, pMsgSendInfo);
  if (code != TSDB_CODE_SUCCESS) {
    inserterCallbackRefRelease(pInserter);
    if (taosThreadMutexLock(&pInserter->mutex) == TSDB_CODE_SUCCESS) {
      for (int32_t i = 0; i < (int32_t)taosArrayGetSize(pInserter->pProducerResults); ++i) {
        SInserterProducerResult* pResult = taosArrayGet(pInserter->pProducerResults, i);
        if (pResult != NULL && pResult->result.paraId == paraId) {
          if (pResult->callbackRefs > 0) --pResult->callbackRefs;
          pResult->result.code = code;
          pResult->result.callbackDone = true;
          break;
        }
      }
      if (pInserter->firstError == TSDB_CODE_SUCCESS) pInserter->firstError = code;
      taosThreadMutexUnlock(&pInserter->mutex);
    }
    submitRspParamDestroy(pParam);
    return code;
  }
  *ppParam = pParam;
  return TSDB_CODE_SUCCESS;
}

static int64_t inserterSubmitMsgVersion(const SDataInserterHandle* pInserter) {
  return pInserter->pNode->archive ? SUBMIT_REQ_MSG_VERSION_ARCHIVE : 1;
}

static int32_t submitReqToMsg(int32_t vgId, int64_t msgVersion, SSubmitReq2* pReq, void** pData, int32_t* pLen) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t len = 0;
  void*   pBuf = NULL;
  tEncodeSize(tEncodeSubmitReq, pReq, len, code);
  if (TSDB_CODE_SUCCESS == code) {
    SEncoder encoder;
    len += sizeof(SSubmitReq2Msg);
    pBuf = taosMemoryMalloc(len);
    if (NULL == pBuf) {
      return terrno;
    }
    ((SSubmitReq2Msg*)pBuf)->header.vgId = htonl(vgId);
    ((SSubmitReq2Msg*)pBuf)->header.contLen = htonl(len);
    ((SSubmitReq2Msg*)pBuf)->version = htobe64(msgVersion);
    tEncoderInit(&encoder, POINTER_SHIFT(pBuf, sizeof(SSubmitReq2Msg)), len - sizeof(SSubmitReq2Msg));
    code = tEncodeSubmitReq(&encoder, pReq);
    tEncoderClear(&encoder);
  }

  if (TSDB_CODE_SUCCESS == code) {
    *pData = pBuf;
    *pLen = len;
  } else {
    taosMemoryFree(pBuf);
  }

  return code;
}

static bool inserterSchemaHasBlob(const STSchema* pSchema) {
  for (int32_t i = 0; i < pSchema->numOfCols; ++i) {
    if (IS_STR_DATA_BLOB(pSchema->columns[i].type)) return true;
  }
  return false;
}

static int32_t inserterAppendBlobValue(SArray* pVals, const SColumnInfoData* pData, const STColumn* pColumn,
                                       int32_t row) {
  if (pData->info.type != pColumn->type) return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  SColVal value = COL_VAL_NULL(pColumn->colId, pColumn->type);
  if (!colDataIsNull_s(pData, row)) {
    void* data = colDataGetVarData(pData, row);
    SValue datum = {.type = pColumn->type, .nData = blobDataLen(data), .pData = blobDataVal(data)};
    value = COL_VAL_VALUE(pColumn->colId, datum);
  }
  return taosArrayPush(pVals, &value) == NULL ? terrno : TSDB_CODE_SUCCESS;
}

static int32_t inserterBuildRow(SArray* pVals, const STSchema* pSchema, SSubmitTbData* pData, bool hasBlob) {
  SRow* pRow = NULL;
  SRowBuildScanInfo sinfo = {.hasBlob = hasBlob, .scanType = ROW_BUILD_UPDATE};
  int32_t code = TSDB_CODE_SUCCESS;
  if (hasBlob) {
    if (pData->pBlobSet == NULL) code = tBlobSetCreate(1024, 0, &pData->pBlobSet);
    if (code == TSDB_CODE_SUCCESS) code = tRowBuildWithBlob(pVals, pSchema, &pRow, pData->pBlobSet, &sinfo);
  } else {
    code = tRowBuild(pVals, pSchema, &pRow, &sinfo);
  }
  if (code == TSDB_CODE_SUCCESS && taosArrayPush(pData->aRowP, &pRow) == NULL) code = terrno;
  if (code != TSDB_CODE_SUCCESS) taosMemoryFree(pRow);
  return code;
}

int32_t buildSubmitReqFromStbBlock(SDataInserterHandle* pInserter, SHashObj* pHash, const SSDataBlock* pDataBlock,
                                   const STSchema* pTSchema, int64_t uid, int32_t vgId, tb_uid_t suid) {
  SArray* pVals = NULL;
  SArray* pTagVals = NULL;
  SSubmitReqSendInfo** ppSendInfo = NULL;
  int32_t numOfBlks = 0;

  terrno = TSDB_CODE_SUCCESS;

  int32_t colNum = taosArrayGetSize(pDataBlock->pDataBlock);
  int32_t rows = pDataBlock->info.rows;
  bool hasBlob = inserterSchemaHasBlob(pTSchema);

  if (!pTagVals && !(pTagVals = taosArrayInit(colNum, sizeof(STagVal)))) {
    goto _end;
  }

  if (!pVals && !(pVals = taosArrayInit(colNum, sizeof(SColVal)))) {
    goto _end;
  }

  SDBVgInfo* dbInfo = NULL;
  int32_t    code = inserterGetDbVgInfo(pInserter, pInserter->dbFName, &dbInfo);
  if (code != TSDB_CODE_SUCCESS) {
    terrno = code;
    goto _end;
  }

  for (int32_t j = 0; j < rows; ++j) {
    SSubmitTbData tbData = {0};
    if (!(tbData.aRowP = taosArrayInit(rows, sizeof(SRow*)))) {
      goto _end;
    }
    tbData.suid = suid;
    tbData.uid = uid;
    tbData.sver = pTSchema->version;

    int64_t lastTs = TSKEY_MIN;

    taosArrayClear(pVals);

    int32_t offset = 0;
    taosArrayClear(pTagVals);
    tbData.uid = 0;
    tbData.pCreateTbReq = taosMemoryCalloc(1, sizeof(SVCreateTbReq));
    if (NULL == tbData.pCreateTbReq) {
      tDestroySubmitTbData(&tbData, TSDB_MSG_FLG_ENCODE);
      goto _end;
    }
    tbData.flags |= SUBMIT_REQ_AUTO_CREATE_TABLE;

    SColumnInfoData* tbname = taosArrayGet(pDataBlock->pDataBlock, 0);
    if (NULL == tbname) {
      terrno = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
      qError("Insert into stable must have tbname column");
      tDestroySubmitTbData(&tbData, TSDB_MSG_FLG_ENCODE);
      goto _end;
    }
    if (tbname->info.type != TSDB_DATA_TYPE_BINARY) {
      terrno = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
      qError("tbname column must be binary");
      tDestroySubmitTbData(&tbData, TSDB_MSG_FLG_ENCODE);
      goto _end;
    }

    if (colDataIsNull_s(tbname, j)) {
      qError("insert into stable tbname column is null");
      tDestroySubmitTbData(&tbData, TSDB_MSG_FLG_ENCODE);
      goto _end;
    }
    void*   data = colDataGetVarData(tbname, j);
    SValue  sv = (SValue){.type = TSDB_DATA_TYPE_VARCHAR, .nData = varDataLen(data), .pData = varDataVal(data)};
    SColVal cv = COL_VAL_VALUE(0, sv);

    if (sv.nData <= 0 || (int32_t)sv.nData >= TSDB_TABLE_NAME_LEN) {
      terrno = TSDB_CODE_INVALID_MSG;
      qError("insert into stable invalid tbname length:%d", (int32_t)sv.nData);
      tDestroySubmitTbData(&tbData, TSDB_MSG_FLG_ENCODE);
      goto _end;
    }

    char tbFullName[TSDB_TABLE_FNAME_LEN];
    char tableName[TSDB_TABLE_FNAME_LEN];
    memcpy(tableName, sv.pData, sv.nData);
    tableName[sv.nData] = '\0';

    int32_t len = snprintf(tbFullName, TSDB_TABLE_FNAME_LEN, "%s.%s", pInserter->dbFName, tableName);
    if (len >= TSDB_TABLE_FNAME_LEN) {
      terrno = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
      qError("table name too long after format, len:%d, maxLen:%d", len, TSDB_TABLE_FNAME_LEN);
      tDestroySubmitTbData(&tbData, TSDB_MSG_FLG_ENCODE);
      goto _end;
    }
    SVgroupInfo vgInfo = {0};
    code = inserterGetVgInfo(dbInfo, tbFullName, &vgInfo);
    if (code != TSDB_CODE_SUCCESS) {
      terrno = code;
      tDestroySubmitTbData(&tbData, TSDB_MSG_FLG_ENCODE);
      goto _end;
    }
    SSubmitReq2* pReq = NULL;
    ppSendInfo = taosHashGet(pHash, &vgInfo.vgId, sizeof(int32_t));
    if (ppSendInfo == NULL) {
      SSubmitReqSendInfo* pSendInfo = taosMemoryCalloc(1, sizeof(SSubmitReqSendInfo));
      if (NULL == pSendInfo) {
        tDestroySubmitTbData(&tbData, TSDB_MSG_FLG_ENCODE);
        goto _end;
      }
      
      pReq = taosMemoryCalloc(1, sizeof(SSubmitReq2));
      if (NULL == pReq) {
        taosMemoryFree(pSendInfo);
        tDestroySubmitTbData(&tbData, TSDB_MSG_FLG_ENCODE);
        goto _end;
      }

      if (!(pReq->aSubmitTbData = taosArrayInit(1, sizeof(SSubmitTbData)))) {
        taosMemoryFree(pReq);
        taosMemoryFree(pSendInfo);
        tDestroySubmitTbData(&tbData, TSDB_MSG_FLG_ENCODE);
        goto _end;
      }
      
      pSendInfo->msg = pReq;
      pSendInfo->epSet = vgInfo.epSet;
      code = taosHashPut(pHash, &vgInfo.vgId, sizeof(int32_t), &pSendInfo, POINTER_BYTES);
      if (code != TSDB_CODE_SUCCESS) {
        tDestroySubmitReq(pReq, TSDB_MSG_FLG_ENCODE);
        taosMemoryFree(pReq);
        taosMemoryFree(pSendInfo);
        terrno = code;
        tDestroySubmitTbData(&tbData, TSDB_MSG_FLG_ENCODE);
        goto _end;
      }
    } else {
      pReq = (*ppSendInfo)->msg;
    }
    SArray* TagNames = taosArrayInit(8, TSDB_COL_NAME_LEN + sizeof(col_id_t));
    if (!TagNames) {
      terrno = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
      tDestroySubmitTbData(&tbData, TSDB_MSG_FLG_ENCODE);
      goto _end;
    }
    for (int32_t i = 0; i < pInserter->pTagSchema->nCols; ++i) {
      SSchema* tSchema = &pInserter->pTagSchema->pSchema[i];
      int16_t  colIdx = tSchema->colId;
      int16_t* slotId = taosHashGet(pInserter->pCols, &colIdx, sizeof(colIdx));
      if (NULL == slotId) {
        continue;
      }

      colIdx = *slotId;
      SColumnInfoData* pColInfoData = taosArrayGet(pDataBlock->pDataBlock, colIdx);
      if (NULL == pColInfoData) {
        terrno = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
        taosArrayDestroy(TagNames);
        tDestroySubmitTbData(&tbData, TSDB_MSG_FLG_ENCODE);
        goto _end;
      }
      // void* var = POINTER_SHIFT(pColInfoData->pData, j * pColInfoData->info.bytes);
      switch (pColInfoData->info.type) {
        case TSDB_DATA_TYPE_NCHAR:
        case TSDB_DATA_TYPE_VARBINARY:
        case TSDB_DATA_TYPE_VARCHAR: {
          if (pColInfoData->info.type != tSchema->type) {
            qError("tag:%d type:%d in block mismatch with schema tag:%d type:%d", colIdx, pColInfoData->info.type, i,
                   tSchema->type);
            terrno = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
            taosArrayDestroy(TagNames);
            tDestroySubmitTbData(&tbData, TSDB_MSG_FLG_ENCODE);
            goto _end;
          }
          if (colDataIsNull_s(pColInfoData, j)) {
            continue;
          } else {
            void*   data = colDataGetVarData(pColInfoData, j);
            STagVal tv = (STagVal){
                .cid = tSchema->colId, .type = tSchema->type, .nData = varDataLen(data), .pData = varDataVal(data)};
            if (NULL == taosArrayPush(pTagVals, &tv)) {
              taosArrayDestroy(TagNames);
              tDestroySubmitTbData(&tbData, TSDB_MSG_FLG_ENCODE);
              goto _end;
            }
            int32_t code = insTagNameAppend(TagNames, tSchema->name, tSchema->colId);
            if (code != 0) {
              taosArrayDestroy(TagNames);
              tDestroySubmitTbData(&tbData, TSDB_MSG_FLG_ENCODE);
              goto _end;
            }
          }
          break;
        }
        case TSDB_DATA_TYPE_BLOB:
        case TSDB_DATA_TYPE_JSON:
        case TSDB_DATA_TYPE_MEDIUMBLOB:
          qError("the tag type %" PRIi16 " is defined but not implemented yet", pColInfoData->info.type);
          terrno = TSDB_CODE_APP_ERROR;
          taosArrayDestroy(TagNames);
          tDestroySubmitTbData(&tbData, TSDB_MSG_FLG_ENCODE);
          goto _end;
          break;
        default:
          if (pColInfoData->info.type < TSDB_DATA_TYPE_MAX && pColInfoData->info.type > TSDB_DATA_TYPE_NULL) {
            if (colDataIsNull_s(pColInfoData, j)) {
              continue;
            } else {
              void*   data = colDataGetData(pColInfoData, j);
              STagVal tv = {.cid = tSchema->colId, .type = tSchema->type};
              memcpy(&tv.i64, data, tSchema->bytes);
              if (NULL == taosArrayPush(pTagVals, &tv)) {
                taosArrayDestroy(TagNames);
                tDestroySubmitTbData(&tbData, TSDB_MSG_FLG_ENCODE);
                goto _end;
              }
              if (TSDB_CODE_SUCCESS != insTagNameAppend(TagNames, tSchema->name, tSchema->colId)) {
                taosArrayDestroy(TagNames);
                tDestroySubmitTbData(&tbData, TSDB_MSG_FLG_ENCODE);
                goto _end;
              }
            }
          } else {
            uError("the column type %" PRIi16 " is undefined\n", pColInfoData->info.type);
            terrno = TSDB_CODE_APP_ERROR;
            taosArrayDestroy(TagNames);
            tDestroySubmitTbData(&tbData, TSDB_MSG_FLG_ENCODE);
            goto _end;
          }
          break;
      }
    }
    STag* pTag = NULL;
    taosArraySort(TagNames, tTagNameCompare);
    code = tTagNew(pTagVals, 1, false, &pTag);
    if (code != TSDB_CODE_SUCCESS) {
      terrno = code;
      qError("failed to create tag, error:%s", tstrerror(code));
      taosArrayDestroy(TagNames);
      tDestroySubmitTbData(&tbData, TSDB_MSG_FLG_ENCODE);
      goto _end;
    }

    code = inserterBuildCreateTbReq(tbData.pCreateTbReq, tableName, pTag, suid, pInserter->pNode->tableName, TagNames,
                                    pInserter->pTagSchema->nCols, TSDB_DEFAULT_TABLE_TTL);
    if (code != TSDB_CODE_SUCCESS) {
      terrno = code;
      qError("failed to build create table request, error:%s", tstrerror(code));
      tDestroySubmitTbData(&tbData, TSDB_MSG_FLG_ENCODE);
      goto _end;
    }

    for (int32_t k = 0; k < pTSchema->numOfCols; ++k) {
      int16_t         colIdx = k;
      const STColumn* pCol = &pTSchema->columns[k];
      int16_t*        slotId = taosHashGet(pInserter->pCols, &pCol->colId, sizeof(pCol->colId));
      if (NULL == slotId) {
        continue;
      }
      colIdx = *slotId;

      SColumnInfoData* pColInfoData = taosArrayGet(pDataBlock->pDataBlock, colIdx);
      if (NULL == pColInfoData) {
        terrno = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
        tDestroySubmitTbData(&tbData, TSDB_MSG_FLG_ENCODE);
        goto _end;
      }
      void* var = POINTER_SHIFT(pColInfoData->pData, j * pColInfoData->info.bytes);

      switch (pColInfoData->info.type) {
        case TSDB_DATA_TYPE_NCHAR:
        case TSDB_DATA_TYPE_VARBINARY:
        case TSDB_DATA_TYPE_VARCHAR: {
          if (pColInfoData->info.type != pCol->type) {
            qError("column:%d type:%d in block mismatch with schema col:%d type:%d", colIdx, pColInfoData->info.type, k,
                   pCol->type);
            terrno = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
            tDestroySubmitTbData(&tbData, TSDB_MSG_FLG_ENCODE);
            goto _end;
          }
          if (colDataIsNull_s(pColInfoData, j)) {
            SColVal cv = COL_VAL_NULL(pCol->colId, pCol->type);
            if (NULL == taosArrayPush(pVals, &cv)) {
              tDestroySubmitTbData(&tbData, TSDB_MSG_FLG_ENCODE);
              goto _end;
            }
          } else {
            void*   data = colDataGetVarData(pColInfoData, j);
            SValue  sv = (SValue){.type = pCol->type, .nData = varDataLen(data), .pData = varDataVal(data)};
            SColVal cv = COL_VAL_VALUE(pCol->colId, sv);
            if (NULL == taosArrayPush(pVals, &cv)) {
              tDestroySubmitTbData(&tbData, TSDB_MSG_FLG_ENCODE);
              goto _end;
            }
          }
          break;
        }
        case TSDB_DATA_TYPE_BLOB:
        case TSDB_DATA_TYPE_MEDIUMBLOB: {
          terrno = inserterAppendBlobValue(pVals, pColInfoData, pCol, j);
          if (terrno != TSDB_CODE_SUCCESS) {
            tDestroySubmitTbData(&tbData, TSDB_MSG_FLG_ENCODE);
            goto _end;
          }
          break;
        }
        case TSDB_DATA_TYPE_JSON:
          qError("the column type %" PRIi16 " is defined but not implemented yet", pColInfoData->info.type);
          terrno = TSDB_CODE_APP_ERROR;
          tDestroySubmitTbData(&tbData, TSDB_MSG_FLG_ENCODE);
          goto _end;
          break;
        default:
          if (pColInfoData->info.type < TSDB_DATA_TYPE_MAX && pColInfoData->info.type > TSDB_DATA_TYPE_NULL) {
            if (colDataIsNull_s(pColInfoData, j)) {
              if (PRIMARYKEY_TIMESTAMP_COL_ID == pCol->colId) {
                qError("Primary timestamp column should not be null");
                terrno = TSDB_CODE_PAR_INCORRECT_TIMESTAMP_VAL;
                tDestroySubmitTbData(&tbData, TSDB_MSG_FLG_ENCODE);
                goto _end;
              }

              SColVal cv = COL_VAL_NULL(pCol->colId, pCol->type);
              if (NULL == taosArrayPush(pVals, &cv)) {
                tDestroySubmitTbData(&tbData, TSDB_MSG_FLG_ENCODE);
                goto _end;
              }
            } else {
              // if (PRIMARYKEY_TIMESTAMP_COL_ID == pCol->colId && !needSortMerge) {
              //   if (*(int64_t*)var <= lastTs) {
              //     needSortMerge = true;
              //   } else {
              //     lastTs = *(int64_t*)var;
              //   }
              // }

              SValue sv = {.type = pCol->type};
              valueSetDatum(&sv, sv.type, var, tDataTypes[pCol->type].bytes);
              SColVal cv = COL_VAL_VALUE(pCol->colId, sv);
              if (NULL == taosArrayPush(pVals, &cv)) {
                tDestroySubmitTbData(&tbData, TSDB_MSG_FLG_ENCODE);
                goto _end;
              }
            }
          } else {
            uError("the column type %" PRIi16 " is undefined\n", pColInfoData->info.type);
            terrno = TSDB_CODE_APP_ERROR;
            tDestroySubmitTbData(&tbData, TSDB_MSG_FLG_ENCODE);
            goto _end;
          }
          break;
      }
    }

    terrno = inserterBuildRow(pVals, pTSchema, &tbData, hasBlob);
    if (terrno != TSDB_CODE_SUCCESS) {
      tDestroySubmitTbData(&tbData, TSDB_MSG_FLG_ENCODE);
      goto _end;
    }

    if (NULL == taosArrayPush(pReq->aSubmitTbData, &tbData)) {
      tDestroySubmitTbData(&tbData, TSDB_MSG_FLG_ENCODE);
      goto _end;
    }
  }

_end:
  taosArrayDestroy(pTagVals);
  taosArrayDestroy(pVals);

  return terrno;
}

int32_t buildSubmitReqFromBlock(SDataInserterHandle* pInserter, SSubmitReq2** ppReq, const SSDataBlock* pDataBlock,
                                const STSchema* pTSchema, int64_t* uid, int32_t* vgId, tb_uid_t* suid) {
  SSubmitReq2* pReq = *ppReq;
  SArray*      pVals = NULL;
  SArray*      pTagVals = NULL;
  SArray*      pTagNames = NULL;
  SSubmitTbData tbData = {0};
  int32_t      numOfBlks = 0;
  char*        tableName = NULL;
  int32_t      code = 0, lino = 0;

  terrno = TSDB_CODE_SUCCESS;

  if (NULL == pReq) {
    if (!(pReq = taosMemoryCalloc(1, sizeof(SSubmitReq2)))) {
      goto _end;
    }

    if (!(pReq->aSubmitTbData = taosArrayInit(1, sizeof(SSubmitTbData)))) {
      goto _end;
    }
  }

  int32_t colNum = taosArrayGetSize(pDataBlock->pDataBlock);
  int32_t rows = pDataBlock->info.rows;

  if (!(tbData.aRowP = taosArrayInit(rows, sizeof(SRow*)))) {
    goto _end;
  }
  tbData.suid = *suid;
  tbData.uid = *uid;
  tbData.sver = pTSchema->version;

  if (!pVals && !(pVals = taosArrayInit(colNum, sizeof(SColVal)))) {
    goto _end;
  }

  if (pInserter->isStbInserter) {
    if (!pTagVals && !(pTagVals = taosArrayInit(colNum, sizeof(STagVal)))) {
      goto _end;
    }
  }

  int64_t lastTs = TSKEY_MIN;
  bool    needSortMerge = false;
  bool    hasBlob = inserterSchemaHasBlob(pTSchema);

  for (int32_t j = 0; j < rows; ++j) {  // iterate by row
    taosArrayClear(pVals);

    int32_t offset = 0;
    // Process the supertable tbname and tags.
    if (pInserter->isStbInserter) {
      taosArrayClear(pTagVals);
      tbData.uid = 0;
      *uid = 0;
      tbData.pCreateTbReq = taosMemoryCalloc(1, sizeof(SVCreateTbReq));
      tbData.flags |= SUBMIT_REQ_AUTO_CREATE_TABLE;

      SColumnInfoData* tbname = taosArrayGet(pDataBlock->pDataBlock, 0);
      if (NULL == tbname) {
        terrno = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
        qError("Insert into stable must have tbname column");
        goto _end;
      }
      if (tbname->info.type != TSDB_DATA_TYPE_BINARY) {
        terrno = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
        qError("tbname column must be binary");
        goto _end;
      }

      if (colDataIsNull_s(tbname, j)) {
        qError("insert into stable tbname column is null");
        goto _end;
      }
      void*   data = colDataGetVarData(tbname, j);
      SValue  sv = (SValue){.type = TSDB_DATA_TYPE_VARCHAR, .nData = varDataLen(data),
                            .pData = varDataVal(data)};  // address copy, no value
      SColVal cv = COL_VAL_VALUE(0, sv);

      // Get the child table vgId.
      SDBVgInfo* dbInfo = NULL;
      code = inserterGetDbVgInfo(pInserter, pInserter->dbFName, &dbInfo);
      if (code != TSDB_CODE_SUCCESS) {
        goto _end;
      }

      char tbFullName[TSDB_TABLE_FNAME_LEN];
      taosMemoryFreeClear(tableName);
      tableName = taosMemoryCalloc(1, sv.nData + 1);
      TSDB_CHECK_NULL(tableName, code, lino, _end, terrno);
      tstrncpy(tableName, sv.pData, sv.nData);
      tableName[sv.nData] = '\0';

      int32_t len = snprintf(tbFullName, TSDB_TABLE_FNAME_LEN, "%s.%s", pInserter->dbFName, tableName);
      if (len >= TSDB_TABLE_FNAME_LEN) {
        terrno = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
        qError("table name too long after format, len:%d, maxLen:%d", len, TSDB_TABLE_FNAME_LEN);
        goto _end;
      }
      code = inserterGetVgId(dbInfo, tbFullName, vgId);
      if (code != TSDB_CODE_SUCCESS) {
        terrno = code;
        goto _end;
      }
      // Parse tags.
      pTagNames = taosArrayInit(8, TSDB_COL_NAME_LEN + sizeof(col_id_t));
      if (!pTagNames) {
        terrno = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
        goto _end;
      }
      for (int32_t i = 0; i < pInserter->pTagSchema->nCols; ++i) {
        SSchema* tSchema = &pInserter->pTagSchema->pSchema[i];
        int16_t  colIdx = tSchema->colId;
        int16_t* slotId = taosHashGet(pInserter->pCols, &colIdx, sizeof(colIdx));
        if (NULL == slotId) {
          continue;
        }

        colIdx = *slotId;
        SColumnInfoData* pColInfoData = taosArrayGet(pDataBlock->pDataBlock, colIdx);
        if (NULL == pColInfoData) {
          terrno = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
          goto _end;
        }
        // void* var = POINTER_SHIFT(pColInfoData->pData, j * pColInfoData->info.bytes);
        switch (pColInfoData->info.type) {
          case TSDB_DATA_TYPE_NCHAR:
          case TSDB_DATA_TYPE_VARBINARY:
          case TSDB_DATA_TYPE_VARCHAR: {  // TSDB_DATA_TYPE_BINARY
            if (pColInfoData->info.type != tSchema->type) {
              qError("tag:%d type:%d in block mismatch with schema tag:%d type:%d", colIdx, pColInfoData->info.type, i,
                     tSchema->type);
              terrno = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
              goto _end;
            }
            if (colDataIsNull_s(pColInfoData, j)) {
              continue;
            } else {
              void*   data = colDataGetVarData(pColInfoData, j);
              STagVal tv = (STagVal){.cid = tSchema->colId,
                                     .type = tSchema->type,
                                     .nData = varDataLen(data),
                                     .pData = varDataVal(data)};  // address copy, no value
              if (NULL == taosArrayPush(pTagVals, &tv)) {
                goto _end;
              }
              int32_t code = insTagNameAppend(pTagNames, tSchema->name, tSchema->colId);
              if (code != 0) {
                goto _end;
              }
            }
            break;
          }
          case TSDB_DATA_TYPE_BLOB:
          case TSDB_DATA_TYPE_JSON:
          case TSDB_DATA_TYPE_MEDIUMBLOB:
            qError("the tag type %" PRIi16 " is defined but not implemented yet", pColInfoData->info.type);
            terrno = TSDB_CODE_APP_ERROR;
            goto _end;
            break;
          default:
            if (pColInfoData->info.type < TSDB_DATA_TYPE_MAX && pColInfoData->info.type > TSDB_DATA_TYPE_NULL) {
              if (colDataIsNull_s(pColInfoData, j)) {
                continue;
              } else {
                void*   data = colDataGetData(pColInfoData, j);
                STagVal tv = {.cid = tSchema->colId, .type = tSchema->type};
                memcpy(&tv.i64, data, tSchema->bytes);
                if (NULL == taosArrayPush(pTagVals, &tv)) {
                  goto _end;
                }
                int32_t code = insTagNameAppend(pTagNames, tSchema->name, tSchema->colId);
                if (code != 0) {
                  goto _end;
                }
              }
            } else {
              uError("the column type %" PRIi16 " is undefined\n", pColInfoData->info.type);
              terrno = TSDB_CODE_APP_ERROR;
              goto _end;
            }
            break;
        }
      }
      STag* pTag = NULL;
      taosArraySort(pTagNames, tTagNameCompare);
      code = tTagNew(pTagVals, 1, false, &pTag);
      if (code != TSDB_CODE_SUCCESS) {
        terrno = code;
        qError("failed to create tag, error:%s", tstrerror(code));
        goto _end;
      }

      code = inserterBuildCreateTbReq(tbData.pCreateTbReq, tableName, pTag, *suid, pInserter->pNode->tableName, pTagNames,
                               pInserter->pTagSchema->nCols, TSDB_DEFAULT_TABLE_TTL);
      if (code != TSDB_CODE_SUCCESS) {
        terrno = code;
        qError("failed to create table, error:%s", tstrerror(code));
        goto _end;
      }
      pTagNames = NULL;
    }

    for (int32_t k = 0; k < pTSchema->numOfCols; ++k) {  // iterate by column
      int16_t         colIdx = k;
      const STColumn* pCol = &pTSchema->columns[k];
      if (!pInserter->fullOrderColList) {
        int16_t* slotId = taosHashGet(pInserter->pCols, &pCol->colId, sizeof(pCol->colId));
        if (NULL == slotId) {
          continue;
        }

        colIdx = *slotId;
      }

      SColumnInfoData* pColInfoData = taosArrayGet(pDataBlock->pDataBlock, colIdx);
      if (NULL == pColInfoData) {
        terrno = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
        goto _end;
      }
      void* var = POINTER_SHIFT(pColInfoData->pData, j * pColInfoData->info.bytes);

      switch (pColInfoData->info.type) {
        case TSDB_DATA_TYPE_NCHAR:
        case TSDB_DATA_TYPE_VARBINARY:
        case TSDB_DATA_TYPE_VARCHAR: {  // TSDB_DATA_TYPE_BINARY
          if (pColInfoData->info.type != pCol->type) {
            qError("column:%d type:%d in block mismatch with schema col:%d type:%d", colIdx, pColInfoData->info.type, k,
                   pCol->type);
            terrno = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
            goto _end;
          }
          if (colDataIsNull_s(pColInfoData, j)) {
            SColVal cv = COL_VAL_NULL(pCol->colId, pCol->type);
            if (NULL == taosArrayPush(pVals, &cv)) {
              goto _end;
            }
          } else {
            void*  data = colDataGetVarData(pColInfoData, j);
            SValue sv = (SValue){
                .type = pCol->type, .nData = varDataLen(data), .pData = varDataVal(data)};  // address copy, no value
            SColVal cv = COL_VAL_VALUE(pCol->colId, sv);
            if (NULL == taosArrayPush(pVals, &cv)) {
              goto _end;
            }
          }
          break;
        }
        case TSDB_DATA_TYPE_BLOB:
        case TSDB_DATA_TYPE_MEDIUMBLOB: {
          terrno = inserterAppendBlobValue(pVals, pColInfoData, pCol, j);
          if (terrno != TSDB_CODE_SUCCESS) goto _end;
          break;
        }
        case TSDB_DATA_TYPE_JSON:
          qError("the column type %" PRIi16 " is defined but not implemented yet", pColInfoData->info.type);
          terrno = TSDB_CODE_APP_ERROR;
          goto _end;
          break;
        default:
          if (pColInfoData->info.type < TSDB_DATA_TYPE_MAX && pColInfoData->info.type > TSDB_DATA_TYPE_NULL) {
            if (colDataIsNull_s(pColInfoData, j)) {
              if (PRIMARYKEY_TIMESTAMP_COL_ID == pCol->colId) {
                qError("Primary timestamp column should not be null");
                terrno = TSDB_CODE_PAR_INCORRECT_TIMESTAMP_VAL;
                goto _end;
              }

              SColVal cv = COL_VAL_NULL(pCol->colId, pCol->type);  // should use pCol->type
              if (NULL == taosArrayPush(pVals, &cv)) {
                goto _end;
              }
            } else {
              if (PRIMARYKEY_TIMESTAMP_COL_ID == pCol->colId && !needSortMerge) {
                if (*(int64_t*)var <= lastTs) {
                  needSortMerge = true;
                } else {
                  lastTs = *(int64_t*)var;
                }
              }

              SValue sv = {.type = pCol->type};
              valueSetDatum(&sv, sv.type, var, tDataTypes[pCol->type].bytes);
              SColVal cv = COL_VAL_VALUE(pCol->colId, sv);
              if (NULL == taosArrayPush(pVals, &cv)) {
                goto _end;
              }
            }
          } else {
            uError("the column type %" PRIi16 " is undefined\n", pColInfoData->info.type);
            terrno = TSDB_CODE_APP_ERROR;
            goto _end;
          }
          break;
      }
    }

    terrno = inserterBuildRow(pVals, pTSchema, &tbData, hasBlob);
    if (terrno != TSDB_CODE_SUCCESS) goto _end;
  }

  if (needSortMerge) {
    terrno = hasBlob ? tRowSortWithBlob(tbData.aRowP, (STSchema*)pTSchema, tbData.pBlobSet)
                     : tRowSort(tbData.aRowP);
    if (terrno == TSDB_CODE_SUCCESS) {
      terrno = hasBlob ? tRowMergeWithBlob(tbData.aRowP, (STSchema*)pTSchema, tbData.pBlobSet, KEEP_CONSISTENCY, NULL)
                       : tRowMerge(tbData.aRowP, (STSchema*)pTSchema, KEEP_CONSISTENCY, NULL);
    }
    if (terrno != TSDB_CODE_SUCCESS) goto _end;
  }

  if (NULL == taosArrayPush(pReq->aSubmitTbData, &tbData)) {
    goto _end;
  }
  memset(&tbData, 0, sizeof(tbData));

_end:

  taosMemoryFreeClear(tableName);

  taosArrayDestroy(pTagNames);
  taosArrayDestroy(pTagVals);
  taosArrayDestroy(pVals);

  if (terrno != 0) {
    tDestroySubmitTbData(&tbData, TSDB_MSG_FLG_ENCODE);
    *ppReq = NULL;
    if (pReq) {
      tDestroySubmitReq(pReq, TSDB_MSG_FLG_ENCODE);
      taosMemoryFree(pReq);
    }

    return terrno;
  }
  *ppReq = pReq;

  return TSDB_CODE_SUCCESS;
}

static void destroySubmitReqWrapper(void* p) {
  SSubmitReqSendInfo* pSendInfo = *(SSubmitReqSendInfo**)p;
  if (pSendInfo != NULL) {
    if (pSendInfo->msg != NULL) {
      tDestroySubmitReq(pSendInfo->msg, TSDB_MSG_FLG_ENCODE);
      taosMemoryFree(pSendInfo->msg);
    }
    taosMemoryFree(pSendInfo);
  }
}

int32_t dataBlocksToSubmitReqArray(SDataInserterHandle* pInserter, SArray* pMsgs) {
  const SArray*   pBlocks = pInserter->pDataBlocks;
  const STSchema* pTSchema = pInserter->pSchema;
  int64_t         uid = pInserter->pNode->tableId;
  int64_t         suid = pInserter->pNode->stableId;
  int32_t         vgId = pInserter->pNode->vgId;
  int32_t         sz = taosArrayGetSize(pBlocks);
  int32_t         code = 0;

  SHashObj* pHash = NULL;
  void*     iterator = NULL;

  for (int32_t i = 0; i < sz; i++) {
    SSDataBlock* pDataBlock = taosArrayGetP(pBlocks, i);  // Result returned by the pDataBlock select query.
    if (NULL == pDataBlock) {
      return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
    }
    if (pHash == NULL) {
      pHash = taosHashInit(sz * pDataBlock->info.rows, taosGetDefaultHashFunction(TSDB_DATA_TYPE_INT), false,
                           HASH_ENTRY_LOCK);
      if (NULL == pHash) {
        return terrno;
      }
      taosHashSetFreeFp(pHash, destroySubmitReqWrapper);
    }
    code = buildSubmitReqFromStbBlock(pInserter, pHash, pDataBlock, pTSchema, uid, vgId, suid);
    if (code != TSDB_CODE_SUCCESS) {
      goto _end;
    }
  }

  size_t keyLen = 0;
  while ((iterator = taosHashIterate(pHash, iterator))) {
    SSubmitReqSendInfo* pReqSendInfo = *(SSubmitReqSendInfo**)iterator;
    int32_t*            ctbVgId = taosHashGetKey(iterator, &keyLen);

    SSubmitTbDataSendInfo* pTbSendInfo = taosMemoryCalloc(1, sizeof(SSubmitTbDataSendInfo));
    if (NULL == pTbSendInfo) {
      code = terrno;
      goto _end;
    }
    code = submitReqToMsg(*ctbVgId, inserterSubmitMsgVersion(pInserter), pReqSendInfo->msg, &pTbSendInfo->msg.pData,
                          &pTbSendInfo->msg.len);
    if (code != TSDB_CODE_SUCCESS) {
      taosMemoryFree(pTbSendInfo);
      goto _end;
    }
    pTbSendInfo->epSet = pReqSendInfo->epSet;
    if (NULL == taosArrayPush(pMsgs, &pTbSendInfo)) {
      taosMemoryFree(pTbSendInfo->msg.pData);
      taosMemoryFree(pTbSendInfo);
      code = terrno;
      goto _end;
    }
  }

_end:
  if (pHash != NULL) {
    taosHashCleanup(pHash);
  }

  return code;
}

int32_t dataBlocksToSubmitReq(SDataInserterHandle* pInserter, void** pMsg, int32_t* msgLen) {
  const SArray*   pBlocks = pInserter->pDataBlocks;
  const STSchema* pTSchema = pInserter->pSchema;
  int64_t         uid = pInserter->pNode->tableId;
  int64_t         suid = pInserter->pNode->stableId;
  int32_t         vgId = pInserter->pNode->vgId;
  int32_t         sz = taosArrayGetSize(pBlocks);
  int32_t         code = 0;
  SSubmitReq2*    pReq = NULL;

  for (int32_t i = 0; i < sz; i++) {
    SSDataBlock* pDataBlock = taosArrayGetP(pBlocks, i);  // Result returned by the pDataBlock select query.
    if (NULL == pDataBlock) {
      return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
    }
    code = buildSubmitReqFromBlock(pInserter, &pReq, pDataBlock, pTSchema, &uid, &vgId, &suid);
    if (code) {
      if (pReq) {
        tDestroySubmitReq(pReq, TSDB_MSG_FLG_ENCODE);
        taosMemoryFree(pReq);
      }

      return code;
    }
  }

  code = submitReqToMsg(vgId, inserterSubmitMsgVersion(pInserter), pReq, pMsg, msgLen);
  tDestroySubmitReq(pReq, TSDB_MSG_FLG_ENCODE);
  taosMemoryFree(pReq);

  return code;
}

int32_t getStreamInsertTableInfo(int64_t streamId, int64_t groupId, int8_t tbType, SInsertTableInfo*** ppTbInfo) {
  int64_t            key[2] = {0};
  streamInsertTableKey(streamId, groupId, tbType, key);
  taosRLockLatch(&gStreamInsertTableLatch);
  SInsertTableInfo** pTmp = taosHashAcquire(gStreamGrpTableHash, key, sizeof(key));
  taosRUnLockLatch(&gStreamInsertTableLatch);
  if (NULL == pTmp || *pTmp == NULL) {
    taosHashRelease(gStreamGrpTableHash, pTmp);
    return TSDB_CODE_STREAM_INSERT_TBINFO_NOT_FOUND;
  }

  *ppTbInfo = pTmp;
  return TSDB_CODE_SUCCESS;
}

static int32_t releaseStreamInsertTableInfo(SInsertTableInfo** ppTbInfo) {
  taosHashRelease(gStreamGrpTableHash, ppTbInfo);
  return TSDB_CODE_SUCCESS;
}

int32_t streamGetInsertTableName(int64_t streamId, int64_t groupId, int8_t tbType, char* tbname, int32_t tbnameLen) {
  if (NULL == tbname || tbnameLen <= 0) {
    return TSDB_CODE_INVALID_PARA;
  }

  SInsertTableInfo** ppTbInfo = NULL;
  int32_t            code = getStreamInsertTableInfo(streamId, groupId, tbType, &ppTbInfo);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }

  if (NULL == ppTbInfo || NULL == *ppTbInfo || NULL == (*ppTbInfo)->tbname) {
    if (ppTbInfo != NULL) {
      releaseStreamInsertTableInfo(ppTbInfo);
    }
    return TSDB_CODE_STREAM_INSERT_TBINFO_NOT_FOUND;
  }

  tstrncpy(tbname, (*ppTbInfo)->tbname, (size_t)tbnameLen);
  return releaseStreamInsertTableInfo(ppTbInfo);
}

int32_t buildNormalTableCreateReq(SDataInserterHandle* pInserter, SStreamInserterParam* pInsertParam,
                                  SSubmitTbData* tbData) {
  int32_t code = TSDB_CODE_SUCCESS;

  tbData->suid = 0;

  tbData->pCreateTbReq = taosMemoryCalloc(1, sizeof(SVCreateTbReq));
  if (NULL == tbData->pCreateTbReq) {
    goto _end;
  }
  tbData->flags |= (SUBMIT_REQ_AUTO_CREATE_TABLE | SUBMIT_REQ_SCHEMA_RES);
  tbData->pCreateTbReq->type = TSDB_NORMAL_TABLE;
  tbData->pCreateTbReq->flags |= (TD_CREATE_NORMAL_TB_IN_STREAM | TD_CREATE_IF_NOT_EXISTS);
  tbData->pCreateTbReq->uid = 0;
  tbData->sver = pInsertParam->sver;

  tbData->pCreateTbReq->name = taosStrdup(pInsertParam->tbname);
  if (!tbData->pCreateTbReq->name) return terrno;

  int32_t numOfCols = pInsertParam->pFields->size;
  tbData->pCreateTbReq->ntb.schemaRow.nCols = numOfCols;
  tbData->pCreateTbReq->ntb.schemaRow.version = 1;

  tbData->pCreateTbReq->ntb.schemaRow.pSchema = taosMemoryCalloc(numOfCols, sizeof(SSchema));
  if (NULL == tbData->pCreateTbReq->ntb.schemaRow.pSchema) {
    goto _end;
  }
  for (int32_t i = 0; i < numOfCols; ++i) {
    SFieldWithOptions* pField = taosArrayGet(pInsertParam->pFields, i);
    if (NULL == pField) {
      terrno = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
      goto _end;
    }
    tbData->pCreateTbReq->ntb.schemaRow.pSchema[i].colId = i + 1;
    tbData->pCreateTbReq->ntb.schemaRow.pSchema[i].type = pField->type;
    tbData->pCreateTbReq->ntb.schemaRow.pSchema[i].bytes = pField->bytes;
    /* Clear COL_HAS_TYPE_MOD for non-decimal columns: pExtSchemas is only
     * populated for decimal types.  If a source field carries COL_HAS_TYPE_MOD
     * in its flags but the column is not decimal, keeping the flag would cause
     * metaDecodeExtSchemas to attempt reading typeMod bytes that were never
     * encoded (metaEncodeExtSchema skips when pExtSchemas == NULL), corrupting
     * the decoder position and producing an OUT_OF_RANGE error on ownerId. */
    tbData->pCreateTbReq->ntb.schemaRow.pSchema[i].flags = pField->flags;
    if (!IS_DECIMAL_TYPE(pField->type)) {
      tbData->pCreateTbReq->ntb.schemaRow.pSchema[i].flags &= ~COL_HAS_TYPE_MOD;
    }
    if (i == 0 && pField->type != TSDB_DATA_TYPE_TIMESTAMP) {
      terrno = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
      qError("buildNormalTableCreateReq, the first column must be timestamp.");
      goto _end;
    }
    snprintf(tbData->pCreateTbReq->ntb.schemaRow.pSchema[i].name, TSDB_COL_NAME_LEN, "%s", pField->name);
    if (IS_DECIMAL_TYPE(pField->type)) {
      if (!tbData->pCreateTbReq->pExtSchemas) {
        tbData->pCreateTbReq->pExtSchemas = taosMemoryCalloc(numOfCols, sizeof(SExtSchema));
        if (NULL == tbData->pCreateTbReq->pExtSchemas) {
          tdDestroySVCreateTbReq(tbData->pCreateTbReq);
          tbData->pCreateTbReq = NULL;
          return terrno;
        }
      }
      tbData->pCreateTbReq->pExtSchemas[i].typeMod = pField->typeMod;
    }
  }
  return TSDB_CODE_SUCCESS;
_end:
  return code;
}

// reference tBuildTSchema funciton
static int32_t buildTSchmaFromInserter(SStreamInserterParam* pInsertParam, STSchema** ppTSchema) {
  int32_t code = TSDB_CODE_SUCCESS;

  SArray* pSchemaFields = pInsertParam->pFields;
  bool    useFullSchema = false;
  if (pInsertParam->colCids && pInsertParam->pFullFields &&
      taosArrayGetSize(pInsertParam->pFullFields) > taosArrayGetSize(pInsertParam->pFields)) {
    pSchemaFields = pInsertParam->pFullFields;
    useFullSchema = true;
  }

  int32_t   numOfCols = pSchemaFields->size;
  if (useFullSchema) {
    int32_t fullColCidNum = pInsertParam->pFullColCids ? (int32_t)taosArrayGetSize(pInsertParam->pFullColCids) : 0;
    if (fullColCidNum < numOfCols) {
      stError("buildTSchmaFromInserter: invalid pFullColCids, tb:%s, stb:%s, expected:%d, got:%d",
              pInsertParam->tbname ? pInsertParam->tbname : "", pInsertParam->stbname ? pInsertParam->stbname : "",
              numOfCols, fullColCidNum);
      return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
    }
  }

  STSchema* pTSchema = taosMemoryCalloc(1, sizeof(STSchema) + sizeof(STColumn) * numOfCols);
  if (NULL == pTSchema) {
    return terrno;
  }
  if (pInsertParam->tbType == TSDB_NORMAL_TABLE) {
    pTSchema->version =
        1;  // normal table version start from 1, if has exist table, it will be reset by resetInserterTbVersion
  } else {
    pTSchema->version = pInsertParam->sver;
  }
  pTSchema->numOfCols = numOfCols;

  SFieldWithOptions* pField = taosArrayGet(pSchemaFields, 0);
  if (NULL == pField) {
    code = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
    goto _end;
  }

  pTSchema->tlen = 0;
  pTSchema->flen = 0;
  for (int32_t i = 0; i < numOfCols; ++i) {
    pField = taosArrayGet(pSchemaFields, i);
    if (NULL == pField) {
      code = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
      goto _end;
    }

    col_id_t colId;
    if (useFullSchema) {
      colId = *(col_id_t*)taosArrayGet(pInsertParam->pFullColCids, i);
    } else if (pInsertParam->colCids && taosArrayGetSize(pInsertParam->colCids) > i) {
      colId = *(col_id_t*)taosArrayGet(pInsertParam->colCids, i);
    } else {
      colId = (col_id_t)(i + 1);
    }
    pTSchema->columns[i].colId = colId;
    pTSchema->columns[i].type = pField->type;
    pTSchema->columns[i].flags = pField->flags;

    if (i == 0) {
      pTSchema->columns[i].bytes = TYPE_BYTES[pField->type];
      pTSchema->columns[i].offset = -1;
      continue;
    }

    pTSchema->columns[i].offset = pTSchema->flen;
    if (IS_VAR_DATA_TYPE(pField->type)) {
      pTSchema->columns[i].bytes = pField->bytes;
      pTSchema->tlen += (TYPE_BYTES[pField->type] + pField->bytes);
    } else {
      pTSchema->columns[i].bytes = TYPE_BYTES[pField->type];
      pTSchema->tlen += TYPE_BYTES[pField->type];
    }

    pTSchema->flen += TYPE_BYTES[pField->type];
  }

#if 1
  pTSchema->tlen += (int32_t)TD_BITMAP_BYTES(numOfCols);
#endif

_end:
  if (code != TSDB_CODE_SUCCESS) {
    taosMemoryFree(pTSchema);
    *ppTSchema = NULL;
  } else {
    *ppTSchema = pTSchema;
  }
  return code;
}

static int32_t buildStreamSubTableCreateReq(SStreamRunnerTask* pTask, SDataInserterHandle* pInserter,
                                            SStreamInserterParam* pInsertParam, SStreamDataInserterInfo* pInserterInfo,
                                            SSubmitTbData* tbData) {
  int32_t code = TSDB_CODE_SUCCESS;
  STag*   pTag = NULL;
  SArray* pTagVals = NULL;
  SArray* TagNames = NULL;

  if (pInsertParam->pTagFields == NULL) {
    ST_TASK_ELOG("buildStreamSubTableCreateReq, pTagFields is NULL, suid:%" PRId64 ", sver:%d", pInsertParam->suid,
                 pInsertParam->sver);
    return TSDB_CODE_STREAM_INTERNAL_ERROR;
  }
  if (pInserterInfo->pTagVals == NULL || pInserterInfo->pTagVals->size == 0) {
    ST_TASK_ELOG("buildStreamSubTableCreateReq, pTagVals is NULL, suid:%" PRId64 ", sver:%d", pInsertParam->suid,
                 pInsertParam->sver);
    return TSDB_CODE_STREAM_INTERNAL_ERROR;
  }
  if (pInsertParam->suid <= 0 || pInsertParam->sver <= 0) {
    ST_TASK_ELOG("buildStreamSubTableCreateReq, suid:%" PRId64
                 ", sver:%d"
                 " must be greater than 0",
                 pInsertParam->suid, pInsertParam->sver);
    return TSDB_CODE_STREAM_INTERNAL_ERROR;
  }
  int32_t nTags = pInserterInfo->pTagVals->size;

  TagNames = taosArrayInit(nTags, TSDB_COL_NAME_LEN + sizeof(col_id_t));
  if (!TagNames) {
    code = terrno;
    goto _end;
  }
  pTagVals = taosArrayInit(nTags, sizeof(STagVal));
  if (!pTagVals) {
    code = terrno;
    goto _end;
  }

  tbData->flags |= (SUBMIT_REQ_AUTO_CREATE_TABLE | SUBMIT_REQ_SCHEMA_RES);
  tbData->uid = 0;
  tbData->suid = pInsertParam->suid;
  tbData->sver = pInsertParam->sver;

  tbData->pCreateTbReq = taosMemoryCalloc(1, sizeof(SVCreateTbReq));
  if (NULL == tbData->pCreateTbReq) {
    code = terrno;
    goto _end;
  }
  tbData->pCreateTbReq->type = TSDB_CHILD_TABLE;
  tbData->pCreateTbReq->flags |= (TD_CREATE_SUB_TB_IN_STREAM | TD_CREATE_IF_NOT_EXISTS);

  for (int32_t i = 0; i < nTags; ++i) {
    SStreamTagInfo*    pTagInfo = taosArrayGet(pInserterInfo->pTagVals, i);
    SFieldWithOptions* pField = taosArrayGet(pInsertParam->pTagFields, i);
    col_id_t cid = pInsertParam->tagCids ? *(col_id_t*)taosArrayGet(pInsertParam->tagCids, i)
                                         : (col_id_t)(pInsertParam->pFields->size + i + 1);

    if (pTagInfo->val.isNull) {
      continue;
    }

    STagVal tagVal = {
        .cid = cid,
        .type = pTagInfo->val.data.type,
    };
    if (IS_VAR_DATA_TYPE(pTagInfo->val.data.type)) {
      tagVal.nData = pTagInfo->val.data.nData;
      tagVal.pData = pTagInfo->val.data.pData;
    } else {
      tagVal.i64 = pTagInfo->val.data.val;
    }

    if (NULL == taosArrayPush(pTagVals, &tagVal)) {
      code = terrno;
      goto _end;
    }
    int32_t code = insTagNameAppend(TagNames, pField->name, cid);
    if (code != 0) {
      code = terrno;
      goto _end;
    }
  }

  taosArraySort(TagNames, tTagNameCompare);
  code = tTagNew(pTagVals, pInsertParam->sver, false, &pTag);
  if (code != TSDB_CODE_SUCCESS) {
    ST_TASK_ELOG("failed to create tag, error:%s", tstrerror(code));
    goto _end;
  }
  code = inserterBuildCreateTbReq(tbData->pCreateTbReq, pInserterInfo->tbName, pTag, tbData->suid,
                                  pInsertParam->stbname, TagNames, nTags, TSDB_DEFAULT_TABLE_TTL);
  if (code != TSDB_CODE_SUCCESS) {
    ST_TASK_ELOG("failed to build create table request, error:%s", tstrerror(code));
    goto _end;
  }

_end:
  if (code != TSDB_CODE_SUCCESS) {
    ST_TASK_ELOG("buildStreamSubTableCreateReq failed, error:%s", tstrerror(code));
    if (tbData->pCreateTbReq) {
      taosMemoryFreeClear(tbData->pCreateTbReq->name);
      taosMemoryFreeClear(tbData->pCreateTbReq);
    }
    if (TagNames) {
      taosArrayDestroy(TagNames);
    }
  }

  if (pTagVals) {
    taosArrayDestroy(pTagVals);
  }
  return code;
}

static int32_t appendInsertData(SStreamInserterParam* pInsertParam, const SSDataBlock* pDataBlock,
                                SSubmitTbData* tbData, STSchema* pTSchema, SBuildInsertDataInfo* dataInsertInfo) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;

  int32_t rows = pDataBlock ? pDataBlock->info.rows : 0;
  int32_t numOfCols = pInsertParam->pFields->size;
  int32_t colNum = pDataBlock ? taosArrayGetSize(pDataBlock->pDataBlock) : 0;

  SArray* pVals = NULL;
  if (!(pVals = taosArrayInit(colNum, sizeof(SColVal)))) {
    code = terrno;
    QUERY_CHECK_CODE(code, lino, _end);
  }

  SArray*   pColCidsArr = pInsertParam->colCids;
  int32_t   numOfColCids = pColCidsArr ? (int32_t)TARRAY_SIZE(pColCidsArr) : 0;
  col_id_t* pColCids = (numOfColCids > 0) ? (col_id_t*)TARRAY_DATA(pColCidsArr) : NULL;

  for (int32_t j = 0; j < rows; ++j) {  // iterate by row
    taosArrayClear(pVals);

    bool tsOrPrimaryKeyIsNull = false;
    for (int32_t k = 0; k < numOfCols; ++k) {  // iterate by column
      int16_t colIdx = k + 1;
      if (pColCids != NULL && k < numOfColCids) {
        colIdx = pColCids[k];
      }

      SFieldWithOptions* pCol = taosArrayGet(pInsertParam->pFields, k);
      if (PRIMARYKEY_TIMESTAMP_COL_ID != colIdx && TSDB_DATA_TYPE_NULL == pCol->type) {
        SColVal cv = COL_VAL_NULL(colIdx, pCol->type);
        if (NULL == taosArrayPush(pVals, &cv)) {
          code = terrno;
          QUERY_CHECK_CODE(code, lino, _end);
        }
        continue;
      }

      SColumnInfoData* pColInfoData = taosArrayGet(pDataBlock->pDataBlock, k);
      if (NULL == pColInfoData) {
        code = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
        QUERY_CHECK_CODE(code, lino, _end);
      }
      void* var = POINTER_SHIFT(pColInfoData->pData, j * pColInfoData->info.bytes);

      if (colDataIsNull_s(pColInfoData, j) && (pCol->flags & COL_IS_KEY)) {
        tsOrPrimaryKeyIsNull = true;
        qDebug("Primary key column should not be null, skip this row");
        break;
      }
      switch (pColInfoData->info.type) {
        case TSDB_DATA_TYPE_NCHAR:
        case TSDB_DATA_TYPE_VARBINARY:
        case TSDB_DATA_TYPE_VARCHAR: {  // TSDB_DATA_TYPE_BINARY
          if (pColInfoData->info.type != pCol->type) {
            qError("tb:%s column:%d type:%d in block mismatch with schema col:%d type:%d", pInsertParam->tbname, k,
                   pColInfoData->info.type, k, pCol->type);
            code = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
            QUERY_CHECK_CODE(code, lino, _end);
          }
          if (colDataIsNull_s(pColInfoData, j)) {
            SColVal cv = COL_VAL_NULL(colIdx, pCol->type);
            if (NULL == taosArrayPush(pVals, &cv)) {
              code = terrno;
              QUERY_CHECK_CODE(code, lino, _end);
            }
          } else {
            if (pColInfoData->pData == NULL) {
              qError("build insert tb:%s, column:%d data is NULL in block", pInsertParam->tbname, k);
              code = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
              QUERY_CHECK_CODE(code, lino, _end);
            }
            void*  data = colDataGetVarData(pColInfoData, j);
            SValue sv = (SValue){
                .type = pCol->type, .nData = varDataLen(data), .pData = varDataVal(data)};  // address copy, no value
            SColVal cv = COL_VAL_VALUE(colIdx, sv);
            if (NULL == taosArrayPush(pVals, &cv)) {
              code = terrno;
              QUERY_CHECK_CODE(code, lino, _end);
            }
          }
          break;
        }
        case TSDB_DATA_TYPE_BLOB:
        case TSDB_DATA_TYPE_JSON:
        case TSDB_DATA_TYPE_MEDIUMBLOB:
          qError("the column type %" PRIi16 " is defined but not implemented yet", pColInfoData->info.type);
          code = TSDB_CODE_APP_ERROR;
          QUERY_CHECK_CODE(code, lino, _end);
          break;
        default:
          if (pColInfoData->info.type < TSDB_DATA_TYPE_MAX && pColInfoData->info.type > TSDB_DATA_TYPE_NULL) {
            if (colDataIsNull_s(pColInfoData, j)) {
              if (PRIMARYKEY_TIMESTAMP_COL_ID == colIdx) {
                tsOrPrimaryKeyIsNull = true;
                qDebug("Primary timestamp column should not be null, skip this row");
                break;
              }

              SColVal cv = COL_VAL_NULL(colIdx, pCol->type);  // should use pCol->type
              if (NULL == taosArrayPush(pVals, &cv)) {
                code = terrno;
                QUERY_CHECK_CODE(code, lino, _end);
              }
            } else {
              if (PRIMARYKEY_TIMESTAMP_COL_ID == colIdx && !dataInsertInfo->needSortMerge) {
                if (*(int64_t*)var <= dataInsertInfo->lastTs) {
                  dataInsertInfo->needSortMerge = true;
                } else {
                  dataInsertInfo->lastTs = *(int64_t*)var;
                }
              }

              SValue sv = {.type = pCol->type};
              valueSetDatum(&sv, sv.type, var, tDataTypes[pCol->type].bytes);
              SColVal cv = COL_VAL_VALUE(colIdx, sv);
              if (NULL == taosArrayPush(pVals, &cv)) {
                code = terrno;
                QUERY_CHECK_CODE(code, lino, _end);
              }
            }
          } else {
            uError("the column type %" PRIi16 " is undefined\n", pColInfoData->info.type);
            code = TSDB_CODE_APP_ERROR;
            QUERY_CHECK_CODE(code, lino, _end);
          }
          break;
      }
      if (tsOrPrimaryKeyIsNull) break;  // skip remaining columns because the primary key is null
    }
    if (tsOrPrimaryKeyIsNull) continue;  // skip this row if primary key is null
    SRow*             pRow = NULL;
    SRowBuildScanInfo sinfo = {0};
    if ((code = tRowBuild(pVals, pTSchema, &pRow, &sinfo)) != TSDB_CODE_SUCCESS) {
      QUERY_CHECK_CODE(code, lino, _end);
    }
    if (NULL == taosArrayPush(tbData->aRowP, &pRow)) {
      taosMemFree(pRow);
      code = terrno;
      QUERY_CHECK_CODE(code, lino, _end);
    }
  }
  if (dataInsertInfo->isLastBlock) {
    int32_t nRows = taosArrayGetSize(tbData->aRowP);
    if (taosArrayGetSize(tbData->aRowP) == 0) {
      tbData->flags |= SUBMIT_REQ_ONLY_CREATE_TABLE;
      stDebug("no valid data to insert, try to only create tabale:%s", pInsertParam->tbname);
    }
    stDebug("appendInsertData, isLastBlock:%d, needSortMerge:%d, totalRows:%d", dataInsertInfo->isLastBlock,
            dataInsertInfo->needSortMerge, nRows);
    if (dataInsertInfo->needSortMerge) {
      if ((tRowSort(tbData->aRowP) != TSDB_CODE_SUCCESS) ||
          (code = tRowMerge(tbData->aRowP, (STSchema*)pTSchema, KEEP_CONSISTENCY, NULL)) != 0) {
        QUERY_CHECK_CODE(code, lino, _end);
      }
    }
    nRows = taosArrayGetSize(tbData->aRowP);
    stDebug("appendInsertData, after merge, totalRows:%d", nRows);
  }

_end:
  taosArrayDestroy(pVals);
  return code;
}

int32_t buildStreamSubmitReqFromBlock(SStreamRunnerTask* pTask, SDataInserterHandle* pInserter,
                                      SStreamDataInserterInfo* pInserterInfo, SSubmitReq2** ppReq,
                                      const SSDataBlock* pDataBlock, SVgroupInfo* vgInfo,
                                      SBuildInsertDataInfo* tbDataInfo) {
  int32_t               code = TSDB_CODE_SUCCESS;
  int32_t               lino = 0;
  SStreamInserterParam* pInsertParam = pInserter->pParam->streamInserterParam;
  SInsertTableInfo**    ppTbInfo = NULL;
  SInsertTableInfo*     pTbInfo = NULL;
  STSchema*             pTSchema = NULL;
  SSubmitTbData*        tbData = &tbDataInfo->pTbData;
  int32_t               colNum = 0;
  int32_t               rows = 0;

  // Batched precreation chooses the submit container after resolving the table's target vgroup.
  if (ppReq && !*ppReq) {
    *ppReq = taosMemoryCalloc(1, sizeof(SSubmitReq2));
    QUERY_CHECK_NULL(*ppReq, code, lino, _end, terrno);
    (*ppReq)->aSubmitTbData = taosArrayInit(1, sizeof(SSubmitTbData));
    QUERY_CHECK_NULL((*ppReq)->aSubmitTbData, code, lino, _end, terrno);
  }

  if (pDataBlock) {
    colNum = taosArrayGetSize(pDataBlock->pDataBlock);
    rows = pDataBlock->info.rows;
  }

  tbData->flags |= SUBMIT_REQ_SCHEMA_RES;

  if (tbDataInfo->isFirstBlock) {
    if (pInserterInfo->isAutoCreateTable) {
      code = initTableInfo(pInserter, pInserterInfo);
      QUERY_CHECK_CODE(code, lino, _end);
      if (pInsertParam->tbType == TSDB_NORMAL_TABLE) {
        code = buildNormalTableCreateReq(pInserter, pInsertParam, tbData);
      } else if (pInsertParam->tbType == TSDB_SUPER_TABLE) {
        code = buildStreamSubTableCreateReq(pTask, pInserter, pInsertParam, pInserterInfo, tbData);
      } else {
        code = TSDB_CODE_MND_STREAM_INTERNAL_ERROR;
        ST_TASK_ELOG("buildStreamSubmitReqFromBlock, unknown table type %d", pInsertParam->tbType);
      }
      QUERY_CHECK_CODE(code, lino, _end);
    }
  }

  code = getStreamInsertTableInfo(pInserterInfo->streamId, pInserterInfo->groupId, pInsertParam->tbType, &ppTbInfo);
  QUERY_CHECK_CODE(code, lino, _end);

  pTbInfo =  *ppTbInfo;
  if (tbDataInfo->isFirstBlock) {
    if (!pInserterInfo->isAutoCreateTable) {
      tstrncpy(pInserterInfo->tbName, pTbInfo->tbname, TSDB_TABLE_NAME_LEN);
    }

    tbData->uid = pTbInfo->uid;
    tbData->sver = pTbInfo->version;

    if (pInsertParam->tbType == TSDB_SUPER_TABLE) {
      tbData->suid = pInsertParam->suid;
    }

    pTSchema = pTbInfo->pSchema;
  } else {
    pTSchema = pTbInfo->pSchema;
  }

  code = getTableVgInfo(pInserter, pInsertParam->dbFName, pTbInfo->tbname, vgInfo);
  QUERY_CHECK_CODE(code, lino, _end);

  ST_TASK_DLOG("[data inserter], Handle:%p, GROUP:%" PRId64 " tbname:%s autoCreate:%d uid:%" PRId64 " suid:%" PRId64
               " sver:%d vgid:%d isFirstBlock:%d isLastBlock:%d",
               pInserter, pInserterInfo->groupId, pInserterInfo->tbName, pInserterInfo->isAutoCreateTable, tbData->uid,
               tbData->suid, tbData->sver, vgInfo->vgId, tbDataInfo->isFirstBlock, tbDataInfo->isLastBlock);

  code = appendInsertData(pInsertParam, pDataBlock, tbData, pTSchema, tbDataInfo);
  QUERY_CHECK_CODE(code, lino, _end);

_end:
  releaseStreamInsertTableInfo(ppTbInfo);
  if (code != TSDB_CODE_SUCCESS) {
    ST_TASK_ELOG("buildStreamSubmitReqFromBlock, failed at line %d with code:0x%0x, groupId:%" PRId64 " tbname:%s autoCreate:%d", lino, code,
                 pInserterInfo->groupId, pInserterInfo->tbName, pInserterInfo->isAutoCreateTable);
  }
  return code;
}

// Only established child-table writes opt in. Creation, cold-cache recovery,
// partial column mappings and conditional result admission retain their write path.
static int8_t streamBoundOutputPrecision(const SDataInserterHandle* inserter,
                                        const SStreamDataInserterInfo* info,
                                        const SSubmitTbData* data) {
  const SStreamInserterParam* param = inserter->pParam->streamInserterParam;
  if (param->tbType != TSDB_SUPER_TABLE || info->isAutoCreateTable ||
      info->resultAdmission != NULL || param->colCids != NULL ||
      data->uid == 0 || data->suid == 0 || data->pCreateTbReq != NULL ||
      data->flags != SUBMIT_REQ_SCHEMA_RES) {
    return -1;
  }
  // Window pseudo-values retain trigger units even if the query declares a
  // different precision. Leave cross-precision results on ordinary validation.
  int8_t precision = -1;
  for (int32_t i = 0; i < taosArrayGetSize(inserter->pDataBlocks); ++i) {
    const SSDataBlock* block = taosArrayGetP(inserter->pDataBlocks, i);
    if (block == NULL || block->info.rows == 0) continue;
    const SColumnInfoData* ts = taosArrayGet(block->pDataBlock, 0);
    if (ts == NULL || ts->info.type != TSDB_DATA_TYPE_TIMESTAMP ||
        ts->info.precision < TSDB_MIN_PRECISION ||
        ts->info.precision > TSDB_MAX_PRECISION ||
        info->triggerPrecision != ts->info.precision + 1 ||
        (precision >= 0 && precision != ts->info.precision)) {
      return -1;
    }
    precision = ts->info.precision;
  }
  return precision;
}

int32_t streamDataBlocksToSubmitReq(SStreamRunnerTask* pTask, SDataInserterHandle* pInserter,
                                    SStreamDataInserterInfo* pInserterInfo, void** pMsg, int32_t* msgLen,
                                    SVgroupInfo* vgInfo) {
  int32_t code = 0;
  int32_t lino = 0;

  pInserterInfo->affectedRows = -1;
  const SArray*        pBlocks = pInserter->pDataBlocks;
  int32_t              sz = taosArrayGetSize(pBlocks);
  SSubmitReq2*         pReq = NULL;
  SBuildInsertDataInfo tbDataInfo = {0};

  int32_t rows = 0;
  for (int32_t i = 0; i < sz; i++) {
    SSDataBlock* pDataBlock = taosArrayGetP(pBlocks, i);
    if (NULL == pDataBlock) {
      stDebug("data block is NULL, just create empty table");
      continue;
    }
    rows += pDataBlock->info.rows;
  }
  code = initInsertProcessInfo(&tbDataInfo, rows);
  if (code != TSDB_CODE_SUCCESS) {
    ST_TASK_ELOG("streamDataBlocksToSubmitReq, initInsertDataInfo failed, code:%d", code);
    return code;
  }

  for (int32_t i = 0; i < sz; i++) {
    tbDataInfo.isFirstBlock = (i == 0);
    tbDataInfo.isLastBlock = (i == sz - 1);
    SSDataBlock* pDataBlock = taosArrayGetP(pBlocks, i);  // Result returned by the pDataBlock select query.
    ST_TASK_DLOG("[data inserter], Handle:%p, GROUP:%" PRId64
            " tbname:%s autoCreate:%d block: %d/%d rows:%" PRId64,
            pInserter, pInserterInfo->groupId, pInserterInfo->tbName,
            pInserterInfo->isAutoCreateTable, i + 1, sz, (pDataBlock != NULL ? pDataBlock->info.rows : 0));
    code = buildStreamSubmitReqFromBlock(pTask, pInserter, pInserterInfo, &pReq, pDataBlock, vgInfo, &tbDataInfo);
    QUERY_CHECK_CODE(code, lino, _end);
  }

  QUERY_CHECK_NULL(pReq, code, lino, _end, TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR);
  QUERY_CHECK_NULL(pReq->aSubmitTbData, code, lino, _end, TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR);
  if (NULL == taosArrayPush(pReq->aSubmitTbData, &tbDataInfo.pTbData)) {
    code = terrno;
    QUERY_CHECK_CODE(code, lino, _end);
  }

  // The request now owns tbDataInfo.pTbData's row array; only destroy the request on this path.
  code = submitReqToMsg(vgInfo->vgId, 1, pReq, pMsg, msgLen);
  if (code == TSDB_CODE_SUCCESS) {
    int8_t precision = streamBoundOutputPrecision(pInserter, pInserterInfo,
                                                 &tbDataInfo.pTbData);
    if (precision >= 0) {
      pInserterInfo->affectedRows = 0;
      ((SSubmitReq2Msg*)*pMsg)->version =
          htobe64(STREAM_BOUND_OUTPUT_SUBMIT_VERSION + precision);
    }
  }
  tDestroySubmitReq(pReq, TSDB_MSG_FLG_ENCODE);
  taosMemoryFree(pReq);
  pReq = NULL;
  ST_TASK_DLOG("[data inserter], submit req, vgid:%d, GROUP:%" PRId64 " tbname:%s autoCreate:%d code:%d ", vgInfo->vgId,
               pInserterInfo->groupId, pInserterInfo->tbName, pInserterInfo->isAutoCreateTable, code);
  return code;

_end:
  if (code != 0) {
    tDestroySubmitTbData(&tbDataInfo.pTbData, TSDB_MSG_FLG_ENCODE);
    if (pReq != NULL) {
      tDestroySubmitReq(pReq, TSDB_MSG_FLG_ENCODE);
    }
    taosMemoryFree(pReq);
  }

  return code;
}

static int32_t putDataBlockWithProducerImpl(SDataSinkHandle* pHandle, int32_t paraId, const SInputData* pInput,
                                        bool* pContinue) {
  SDataInserterHandle* pInserter = (SDataInserterHandle*)pHandle;
  SSubmitRspParam*     pRspParam = NULL;
  if (!pInserter->explain) {
    if (NULL == taosArrayPush(pInserter->pDataBlocks, &pInput->pData)) {
      return terrno;
    }
    if (pInserter->isStbInserter) {
      SArray* pMsgs = taosArrayInit(4, POINTER_BYTES);
      if (NULL == pMsgs) {
        return terrno;
      }
      int32_t code = dataBlocksToSubmitReqArray(pInserter, pMsgs);
      if (code) {
        taosArrayDestroyP(pMsgs, destroySSubmitTbDataSendInfo);
        return code;
      }
      taosArrayClear(pInserter->pDataBlocks);
      for (int32_t i = 0; i < taosArrayGetSize(pMsgs); ++i) {
        SSubmitTbDataSendInfo* pSendInfo = taosArrayGetP(pMsgs, i);
        code = sendSubmitRequest(pInserter, paraId, NULL, pSendInfo->msg.pData, pSendInfo->msg.len,
                                 pInserter->pParam->readHandle->pMsgCb->clientRpc, &pSendInfo->epSet, &pRspParam);
        taosMemoryFree(pSendInfo);
        if (code) {
          for (int j = i + 1; j < taosArrayGetSize(pMsgs); ++j) {
            SSubmitTbDataSendInfo* pSendInfo2 = taosArrayGetP(pMsgs, j);
            destroySSubmitTbDataSendInfo(pSendInfo2);
          }
          taosArrayDestroy(pMsgs);
          return code;
        }
        int32_t submitCode = TSDB_CODE_SUCCESS;
        QRY_ERR_RET(waitInserterSubmit(pInserter, pRspParam, &submitCode));
        pRspParam = NULL;
        if (submitCode) {
          for (int j = i + 1; j < taosArrayGetSize(pMsgs); ++j) {
            SSubmitTbDataSendInfo* pSendInfo2 = taosArrayGetP(pMsgs, j);
            destroySSubmitTbDataSendInfo(pSendInfo2);
          }
          taosArrayDestroy(pMsgs);
          return submitCode;
        }
      }

      taosArrayDestroy(pMsgs);

    } else {
      void*   pMsg = NULL;
      int32_t msgLen = 0;
      int32_t code = dataBlocksToSubmitReq(pInserter, &pMsg, &msgLen);
      if (code) {
        return code;
      }

      taosArrayClear(pInserter->pDataBlocks);

      code = sendSubmitRequest(pInserter, paraId, NULL, pMsg, msgLen, pInserter->pParam->readHandle->pMsgCb->clientRpc,
                               &pInserter->pNode->epSet, &pRspParam);
      if (code) {
        return code;
      }

      int32_t submitCode = TSDB_CODE_SUCCESS;
      QRY_ERR_RET(waitInserterSubmit(pInserter, pRspParam, &submitCode));
      pRspParam = NULL;
      if (submitCode) {
        return submitCode;
      }
    }
  }

  *pContinue = true;

  return TSDB_CODE_SUCCESS;
}

static int32_t putDataBlockWithProducer(SDataSinkHandle* pHandle, int32_t paraId, const SInputData* pInput,
                                        bool* pContinue);

static int32_t putDataBlock(SDataSinkHandle* pHandle, const SInputData* pInput, bool* pContinue) {
  return putDataBlockWithProducer(pHandle, 0, pInput, pContinue);
}

static int32_t putDataBlockByProducer(SDataSinkHandle* pHandle, int32_t paraId, const SInputData* pInput,
                                      bool* pContinue) {
  return putDataBlockWithProducer(pHandle, paraId, pInput, pContinue);
}

static int32_t putDataBlockWithProducer(SDataSinkHandle* pHandle, int32_t paraId, const SInputData* pInput,
                                        bool* pContinue) {
  SDataInserterHandle* pInserter = (SDataInserterHandle*)pHandle;
  if (pInserter->putMutexInitialized) {
    int32_t code = taosThreadMutexLock(&pInserter->putMutex);
    if (code != TSDB_CODE_SUCCESS) return code;
    code = putDataBlockWithProducerImpl(pHandle, paraId, pInput, pContinue);
    taosThreadMutexUnlock(&pInserter->putMutex);
    if (code != TSDB_CODE_SUCCESS && code != TSDB_CODE_STREAM_INSERT_TBINFO_NOT_FOUND &&
        taosThreadMutexLock(&pInserter->mutex) == TSDB_CODE_SUCCESS) {
      if (pInserter->firstError == TSDB_CODE_SUCCESS) pInserter->firstError = code;
      taosThreadMutexUnlock(&pInserter->mutex);
    }
    return code;
  }
  int32_t code = putDataBlockWithProducerImpl(pHandle, paraId, pInput, pContinue);
  if (code != TSDB_CODE_SUCCESS && code != TSDB_CODE_STREAM_INSERT_TBINFO_NOT_FOUND &&
      taosThreadMutexLock(&pInserter->mutex) == TSDB_CODE_SUCCESS) {
    if (pInserter->firstError == TSDB_CODE_SUCCESS) pInserter->firstError = code;
    taosThreadMutexUnlock(&pInserter->mutex);
  }
  return code;
}

static int32_t resetInserterTbVersion(SDataInserterHandle* pInserter, const SInputData* pInput) {
  SInsertTableInfo** ppTbInfo = NULL;
  int32_t code = getStreamInsertTableInfo(pInput->pStreamDataInserterInfo->streamId,
                                        pInput->pStreamDataInserterInfo->groupId,
                                        pInserter->pParam->streamInserterParam->tbType, &ppTbInfo);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }

  SInsertTableInfo*  pTbInfo  = *ppTbInfo;
  stDebug("resetInserterTbVersion, streamId:0x%" PRIx64 " groupId:%" PRId64 " tbName:%s, uid:%" PRId64 ", version:%d",
          pInput->pStreamDataInserterInfo->streamId, pInput->pStreamDataInserterInfo->groupId,
          pInput->pStreamDataInserterInfo->tbName, pTbInfo->uid, pTbInfo->version);
  if (pInserter->pParam->streamInserterParam->tbType != TSDB_NORMAL_TABLE) {
    pInserter->pParam->streamInserterParam->sver = pTbInfo->version;
  }
  code = releaseStreamInsertTableInfo(ppTbInfo);
  return code;
}

// Only the receipt crosses into RPC. A cancelled execution can release its sink and batch immediately.
typedef struct {
  int32_t  refs, ready, code;
  SDataBuf reply;
} SStreamSubmitReceipt;

typedef struct {
  void*                 encoded;
  int32_t               len, backoffMs;
  int64_t               retryAtMs;
  SEpSet                eps;
  SStreamSubmitReceipt* receipt;
  bool                  retriedSchema;
} SStreamSubmitBatch;

static void releaseStreamSubmitReceipt(SStreamSubmitReceipt* receipt) {
  if (receipt && atomic_sub_fetch_32(&receipt->refs, 1) == 0) {
    taosMemoryFree(receipt->reply.pData);
    taosMemoryFree(receipt);
  }
}

static int32_t receiveStreamSubmit(void* param, SDataBuf* msg, int32_t code) {
  SStreamSubmitReceipt* receipt = param;
  receipt->reply.pData = msg->pData;
  receipt->reply.len = msg->len;
  msg->pData = NULL;
  taosMemoryFreeClear(msg->pEpSet);
  receipt->code = code;
  (void)atomic_exchange_32(&receipt->ready, 1);
  return 0;
}

static void freeStreamSubmitRpc(void* param) {
  SStreamSubmitReceipt* receipt = param;
  if (!atomic_val_compare_exchange_32(&receipt->ready, 0, 0)) {
    // RPC can dispose of the request at shutdown without delivering a reply.
    receipt->code = TSDB_CODE_STREAM_EXEC_CANCELLED;
    (void)atomic_exchange_32(&receipt->ready, 1);
  }
  releaseStreamSubmitReceipt(receipt);
}

static int32_t sendStreamSubmitBatch(void* rpc, SStreamSubmitBatch* batch) {
  SStreamSubmitReceipt* receipt = taosMemoryCalloc(1, sizeof(*receipt));
  if (!receipt) return terrno;
  SMsgSendInfo* send = taosMemoryCalloc(1, sizeof(*send));
  if (!send) {
    taosMemoryFree(receipt);
    return terrno;
  }
  send->msgInfo.pData = taosMemoryMalloc(batch->len);
  if (!send->msgInfo.pData) {
    taosMemoryFree(receipt);
    taosMemoryFree(send);
    return terrno;
  }
  memcpy(send->msgInfo.pData, batch->encoded, batch->len);
  send->msgInfo.len = batch->len;
  send->msgType = TDMT_VND_SUBMIT;
  send->fp = receiveStreamSubmit;
  send->param = receipt;
  send->paramFreeFp = freeStreamSubmitRpc;
  receipt->refs = 2;
  batch->receipt = receipt;
  return asyncSendMsgToServer(rpc, &batch->eps, NULL, send);
}

// Several Reader groups can resolve to the same output table within one submit.
typedef struct {
  int32_t group;
  int32_t submit;
} SStreamCreatePosition;

typedef struct {
  int32_t            vgId;
  SSHashObj*         byName;
  SSubmitReq2        req;
  SArray*            positions;
  SStreamSubmitBatch batch;
} SStreamCreateVg;

static void destroyCreateVg(void* ptr) {
  SStreamCreateVg* vg = ptr;
  tDestroySubmitReq(&vg->req, TSDB_MSG_FLG_ENCODE);
  taosArrayDestroy(vg->positions);
  tSimpleHashCleanup(vg->byName);
  taosMemoryFree(vg->batch.encoded);
  releaseStreamSubmitReceipt(vg->batch.receipt);
}

static int32_t appendCreateTable(SDataInserterHandle* inserter, SStreamRunnerTask* pTask, SStreamDataInserterInfo* info,
                                 SSHashObj* routes, int32_t pos) {
  SStreamCreateGroup*     group = taosArrayGet(info->createGroups, pos);
  SStreamCreateTable*     table = taosArrayGet(info->createTables, pos);
  SStreamDataInserterInfo one = {.isAutoCreateTable = true,
                                 .streamId = info->streamId,
                                 .groupId = group->gid,
                                 .tbName = table->name,
                                 .pTagVals = table->tagVals};
  SVgroupInfo             target = {0};
  SBuildInsertDataInfo    data = {0};
  int32_t                 code = 0, lino = 0;
  TAOS_CHECK_EXIT(initInsertProcessInfo(&data, 0));
  data.isLastBlock = true;
  TAOS_CHECK_EXIT(buildStreamSubmitReqFromBlock(pTask, inserter, &one, NULL, NULL, &target, &data));
  SStreamCreateVg* vg = NULL;
  bool             inserted = false;
  TAOS_CHECK_EXIT(
      tSimpleHashGetOrInsert(routes, &target.vgId, sizeof(target.vgId), sizeof(*vg), (void**)&vg, &inserted));
  if (inserted) {
    vg->vgId = target.vgId;
    vg->batch.eps = target.epSet;
    vg->byName = tSimpleHashInit(8, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY));
    vg->positions = taosArrayInit(8, sizeof(SStreamCreatePosition));
    vg->req.aSubmitTbData = taosArrayInit(8, sizeof(SSubmitTbData));
  }
  if (!vg->byName || !vg->positions || !vg->req.aSubmitTbData) TAOS_CHECK_EXIT(TSDB_CODE_OUT_OF_MEMORY);
  // Keep the first create and its tags. Publishing the same existing UID twice in one WAL record
  // would prevent a raw subscriber from advancing. Each group still needs its own cache and result.
  const char*           name = data.pTbData.pCreateTbReq->name;
  const int32_t*        index = tSimpleHashGet(vg->byName, name, strlen(name));
  SStreamCreatePosition position = {.group = pos,
                                    .submit = index ? *index : (int32_t)taosArrayGetSize(vg->req.aSubmitTbData)};
  if (!taosArrayPush(vg->positions, &position)) TAOS_CHECK_EXIT(terrno);
  if (index) goto _exit;
  if (!taosArrayPush(vg->req.aSubmitTbData, &data.pTbData)) {
    taosArrayPop(vg->positions);
    TAOS_CHECK_EXIT(terrno);
  }
  code = tSimpleHashPut(vg->byName, name, strlen(name), &position.submit, sizeof(position.submit));
  if (!code) return TSDB_CODE_SUCCESS;
  taosArrayPop(vg->req.aSubmitTbData);
  taosArrayPop(vg->positions);
_exit:
  tDestroySubmitTbData(&data.pTbData, TSDB_MSG_FLG_ENCODE);
  return code;
}

static int32_t saveCreateResult(SDataInserterHandle* inserter, SStreamDataInserterInfo* info, const SStreamCreateVg* vg,
                                SStreamCreateGroup* group, const SVCreateTbRsp* result, int32_t submitCode) {
  if (result->code && result->code != TSDB_CODE_TDB_TABLE_ALREADY_EXIST) return result->code;
  const STableMetaRsp* meta = result->pMeta;
  if (!meta) return submitCode ? submitCode : TSDB_CODE_INVALID_MSG;
  const SSubmitTbData* data = taosArrayGet(vg->req.aSubmitTbData, result->index);
  if (!meta->tuid || meta->vgId != vg->vgId || (data->suid && data->suid != meta->suid) ||
      (meta->tbName[0] && (!data->pCreateTbReq || strcmp(meta->tbName, data->pCreateTbReq->name) != 0)))
    return TSDB_CODE_INVALID_MSG;
  SStreamDataInserterInfo one = {.streamId = info->streamId, .groupId = group->gid};
  int8_t                  type = inserter->pParam->streamInserterParam->tbType;
  if (submitCode == TSDB_CODE_TDB_TABLE_ALREADY_EXIST || submitCode == TSDB_CODE_TDB_INVALID_TABLE_SCHEMA_VER ||
      result->code == TSDB_CODE_TDB_TABLE_ALREADY_EXIST) {
    TAOS_CHECK_RETURN(checkAndSaveCreateGrpTableInfo(result, inserter, &one));
  } else {
    TAOS_CHECK_RETURN(updateInsertGrpTableInfo(&one, result, type));
  }
  group->uid = meta->tuid;
  return TSDB_CODE_SUCCESS;
}

static void consumeCreateReply(SDataInserterHandle* inserter, SStreamDataInserterInfo* info, const SStreamCreateVg* vg,
                               int32_t code) {
  SStreamSubmitReceipt* receipt = vg->batch.receipt;
  size_t                count = taosArrayGetSize(vg->req.aSubmitTbData);
  SDecoder              decoder = {0};
  SSubmitRsp2           rsp = {0};
  const SVCreateTbRsp*  results[STREAM_CREATE_TABLE_BATCH_SIZE] = {0};
  // The vnode reserves an indexed result before creating each table and can stop at the first error.
  bool    stoppedAtTable = false;
  int32_t lastIndex = -1;
  if (receipt && receipt->reply.pData && receipt->reply.len > 0) {
    tDecoderInit(&decoder, receipt->reply.pData, receipt->reply.len);
    int32_t rc = tDecodeSSubmitRsp2(&decoder, &rsp);
    if (rc) code = rc;
    bool allAcknowledged = taosArrayGetSize(rsp.aCreateTbRsp) == count;
    for (size_t i = 0; i < taosArrayGetSize(rsp.aCreateTbRsp); ++i) {
      const SVCreateTbRsp* result = taosArrayGet(rsp.aCreateTbRsp, i);
      if (result->index < 0 || result->index >= count || results[result->index]) {
        code = TSDB_CODE_INVALID_MSG;
        stoppedAtTable = false;
        memset(results, 0, sizeof(results));
        break;
      }
      results[result->index] = result;
      lastIndex = TMAX(lastIndex, result->index);
      if (result->code || !result->pMeta) allAcknowledged = false;
      if (code && (result->code == code || (!result->code && !result->pMeta))) stoppedAtTable = true;
    }
    // An unexplained submit failure is not a confirmation, even with a full list of metadata.
    if (allAcknowledged && code && code != TSDB_CODE_TDB_TABLE_ALREADY_EXIST &&
        code != TSDB_CODE_TDB_INVALID_TABLE_SCHEMA_VER) {
      lastIndex = -1;
      memset(results, 0, sizeof(results));
    }
  }
  // Only the stopping table inherits the submit error. Earlier creates may have identity-only metadata.
  bool    partial = stoppedAtTable || (lastIndex >= 0 && code == TSDB_CODE_TDB_TABLE_ALREADY_EXIST);
  int32_t missing = partial ? TSDB_CODE_MSG_NOT_PROCESSED : code;
  bool    invalidateRoute = false;
  for (size_t i = 0; i < taosArrayGetSize(vg->positions); ++i) {
    const SStreamCreatePosition* position = taosArrayGet(vg->positions, i);
    SStreamCreateGroup*          group = taosArrayGet(info->createGroups, position->group);
    int32_t                      index = position->submit;
    group->uid = 0;
    group->code = results[index]
                      ? saveCreateResult(inserter, info, vg, group, results[index], index == lastIndex ? code : 0)
                      : (missing && index > lastIndex ? missing : TSDB_CODE_INVALID_MSG);
    invalidateRoute |= group->code == TSDB_CODE_VND_INVALID_VGROUP_ID || group->code == TSDB_CODE_VND_HASH_MISMATCH;
  }
  if (invalidateRoute) rmDbVgInfoFromCache(inserter->pParam->streamInserterParam->dbFName);
  tDestroySSubmitRsp2(&rsp, TSDB_MSG_FLG_DECODE);
  tDecoderClear(&decoder);
}

#ifdef BUILD_TEST
void dataInserterTestConsumeCreateReply(SStreamDataInserterInfo* info, SArray* positions, SArray* tables, int32_t vgId,
                                        SDataBuf* reply, int32_t code, SStreamInserterParam* stream) {
  SInserterParam       param = {.streamInserterParam = stream};
  SDataInserterHandle  inserter = {.pParam = &param};
  SStreamSubmitReceipt receipt = {.reply = *reply};
  SStreamCreateVg      vg = {.vgId = vgId, .req.aSubmitTbData = tables, .batch.receipt = &receipt};
  vg.positions = taosArrayInit_s(sizeof(SStreamCreatePosition), taosArrayGetSize(positions));
  for (int32_t i = 0; i < taosArrayGetSize(positions); ++i) {
    SStreamCreatePosition* pos = taosArrayGet(vg.positions, i);
    pos->group = i;
    pos->submit = *(int32_t*)taosArrayGet(positions, i);
  }
  consumeCreateReply(&inserter, info, &vg, code);
  taosArrayDestroy(vg.positions);
}
#endif

static int32_t putStreamCreateBatch(SDataInserterHandle* inserter, SStreamRunnerTask* pTask,
                                    SStreamDataInserterInfo* info) {
  SStreamResultWait* wait = info->resultWait;
  size_t             count = taosArrayGetSize(info->createGroups);
  if (!wait || !count || count > STREAM_CREATE_TABLE_BATCH_SIZE) return TSDB_CODE_INVALID_PARA;
  SSHashObj*       routes = wait->sinkState;
  SStreamCreateVg* vg = NULL;
  int32_t          iter = 0;
  if (wait->cancelled || taosHasRWWFlag(&pTask->task.entryLock)) {
    // A receipt can become ready while the snode is trying to enqueue a continuation.
    while (routes && (vg = tSimpleHashIterate(routes, vg, &iter))) {
      SStreamSubmitReceipt* receipt = vg->batch.receipt;
      if (receipt && atomic_val_compare_exchange_32(&receipt->ready, 0, 0)) {
        consumeCreateReply(inserter, info, vg, receipt->code);
      } else if (!receipt && vg->batch.encoded) {
        consumeCreateReply(inserter, info, vg, TSDB_CODE_MSG_NOT_PROCESSED);
      }
    }
    tSimpleHashCleanup(routes);
    wait->sinkState = NULL;
    return TSDB_CODE_STREAM_EXEC_CANCELLED;
  }
  if (!routes) {
    if (taosArrayGetSize(info->createTables) != count) return TSDB_CODE_INVALID_PARA;
    routes = tSimpleHashInit(8, taosGetDefaultHashFunction(TSDB_DATA_TYPE_INT));
    if (!routes) return terrno;
    tSimpleHashSetFreeFp(routes, destroyCreateVg);
    wait->sinkState = routes;
    for (int32_t i = 0; i < count; ++i) {
      SStreamCreateGroup* group = taosArrayGet(info->createGroups, i);
      if (!group->code) group->code = appendCreateTable(inserter, pTask, info, routes, i);
    }
    while ((vg = tSimpleHashIterate(routes, vg, &iter))) {
      if (!taosArrayGetSize(vg->positions)) continue;
      SStreamSubmitBatch* batch = &vg->batch;
      int32_t             code = submitReqToMsg(vg->vgId, 1, &vg->req, &batch->encoded, &batch->len);
      if (!code && info->resultAdmission) {
        code = tAttachStreamResultAdmission(&batch->encoded, &batch->len, info->resultAdmission);
      }
      if (code) {
        taosMemoryFreeClear(batch->encoded);
        consumeCreateReply(inserter, info, vg, code);
      }
    }
  }
  // TIME_ALIGN validates each target against the same Readers. Keep one check outstanding per Runner
  // batch, retaining its encoded submit across admission waits. Ordinary targets still run in parallel.
  bool    pending = false;
  bool    timed = info->createStartUs != 0;
  int64_t timeout = (int64_t)tsReadTimeout * MICROSECOND_PER_SECOND;
  // Keep two seconds for the outer reply. Only sequential TIME_ALIGN checks need the earlier send cutoff.
  int64_t replyLimit = timeout - 2 * MICROSECOND_PER_SECOND;
  int64_t sendLimit = info->resultAdmission ? timeout / 2 : replyLimit;
  iter = 0;
  while ((vg = tSimpleHashIterate(routes, vg, &iter))) {
    SStreamSubmitBatch* batch = &vg->batch;
    if (!batch->receipt && !batch->encoded) continue;
    int64_t elapsed = timed ? streamTaskGetMonotonicUs() - info->createStartUs : 0;
    bool    defer = timed && elapsed >= sendLimit;
    if (!batch->receipt) {
      if (defer) {
        consumeCreateReply(inserter, info, vg, TSDB_CODE_MSG_NOT_PROCESSED);
        continue;
      }
      int32_t code = sendStreamSubmitBatch(inserter->pParam->readHandle->pMsgCb->clientRpc, batch);
      ST_TASK_DLOG("precreate submit vgid:%d groups:%zu code:%d tables:%zu", vg->vgId, taosArrayGetSize(vg->positions),
                   code, taosArrayGetSize(vg->req.aSubmitTbData));
      if (code || !info->resultAdmission) taosMemoryFreeClear(batch->encoded);
      if (code) {
        releaseStreamSubmitReceipt(batch->receipt);
        batch->receipt = NULL;
        consumeCreateReply(inserter, info, vg, code);
        continue;
      }
    }
    SStreamSubmitReceipt* receipt = batch->receipt;
    if (!receipt) continue;
    if (!atomic_val_compare_exchange_32(&receipt->ready, 0, 0)) {
      if (timed && elapsed >= replyLimit) {
        // RPC owns a separate reference. A late callback must not touch the returned group results.
        releaseStreamSubmitReceipt(receipt);
        batch->receipt = NULL;
        consumeCreateReply(inserter, info, vg, TSDB_CODE_RPC_TIMEOUT);
        continue;
      }
      wait->delayMs = 1;
      if (info->resultAdmission) return TSDB_CODE_ACTION_IN_PROGRESS;
      pending = true;
      continue;
    }
    if (info->resultAdmission && !defer && receipt->code == TSDB_CODE_NEED_RETRY && !receipt->reply.len) {
      releaseStreamSubmitReceipt(receipt);
      batch->receipt = NULL;
      batch->backoffMs = batch->backoffMs ? TMIN(2 * batch->backoffMs, 1000) : 50;
      wait->delayMs = batch->backoffMs;
      return TSDB_CODE_ACTION_IN_PROGRESS;
    }
    consumeCreateReply(inserter, info, vg, receipt->code);
    taosMemoryFreeClear(batch->encoded);
    releaseStreamSubmitReceipt(receipt);
    batch->receipt = NULL;
  }
  if (pending) return TSDB_CODE_ACTION_IN_PROGRESS;
  tSimpleHashCleanup(routes);
  wait->sinkState = NULL;
  return TSDB_CODE_SUCCESS;
}

static void discardStreamSubmitBatch(SStreamResultWait* wait) {
  SStreamSubmitBatch* batch = wait ? wait->sinkState : NULL;
  if (!batch) return;
  releaseStreamSubmitReceipt(batch->receipt);
  taosMemoryFree(batch->encoded);
  taosMemoryFree(batch);
  wait->sinkState = NULL;
}

// Re-entry consumes one receipt or sends the retained bytes. Only a definitive reply advances the input.
static int32_t driveStreamSubmitBatch(SDataInserterHandle* inserter, SStreamDataInserterInfo* info,
                                      int32_t* pSubmitCode) {
  SStreamResultWait*  wait = info->resultWait;
  SStreamSubmitBatch* batch = wait->sinkState;
  int64_t             now = taosGetMonoTimestampMs();
  if (!batch->receipt) {
    if (now < batch->retryAtMs) {
      wait->delayMs = (int32_t)(batch->retryAtMs - now);
      return TSDB_CODE_ACTION_IN_PROGRESS;
    }
    TAOS_CHECK_RETURN(sendStreamSubmitBatch(inserter->pParam->readHandle->pMsgCb->clientRpc, batch));
    wait->delayMs = 1;
  } else {
    wait->delayMs = 10;
  }
  SStreamSubmitReceipt* receipt = batch->receipt;
  // The exchange in the callback and this interlocked read publish the response bytes on all targets.
  if (!atomic_val_compare_exchange_32(&receipt->ready, 0, 0)) return TSDB_CODE_ACTION_IN_PROGRESS;
  int32_t code = receipt->code;
  if (code != TSDB_CODE_NEED_RETRY) {
    // This path owns its receipt instead of a per-request one, so the decoded reply lands in a local result.
    SSubmitRes submitRes = {0};
    (void)taosThreadMutexLock(&inserter->mutex);
    applySubmitReply(inserter, &submitRes, info, &receipt->reply, code);
    *pSubmitCode = submitRes.code;
    if (submitRes.code == TSDB_CODE_SUCCESS) {
      inserter->totalAffectedRows += submitRes.affectedRows;
    } else if (!isRetryableStreamInsertError(submitRes.code, info) &&
               inserter->firstError == TSDB_CODE_SUCCESS) {
      inserter->firstError = submitRes.code;
    }
    (void)taosThreadMutexUnlock(&inserter->mutex);
  }
  releaseStreamSubmitReceipt(receipt);
  batch->receipt = NULL;
  if (code != TSDB_CODE_NEED_RETRY) {
    taosMemoryFreeClear(batch->encoded);
    return 0;
  }
  wait->delayMs = batch->backoffMs;
  batch->retryAtMs = now + batch->backoffMs;
  batch->backoffMs = TMIN(2 * batch->backoffMs, 1000);
  return TSDB_CODE_ACTION_IN_PROGRESS;
}

static int32_t submitStreamInput(SDataInserterHandle* inserter, int32_t paraId, const SInputData* input,
                                 SStreamSubmitBatch* batch, int32_t* pSubmitCode) {
  SStreamDataInserterInfo* info = input->pStreamDataInserterInfo;
  if (!batch || !batch->encoded) {
    SVgroupInfo vg = {0};
    void*       msg = NULL;
    int32_t     len = 0;
    TAOS_CHECK_RETURN(streamDataBlocksToSubmitReq(input->pTask, inserter, info, &msg, &len, &vg));
    if (!batch) {
      SSubmitRspParam* pRspParam = NULL;
      TAOS_CHECK_RETURN(sendSubmitRequest(inserter, paraId, info, msg, len,
                                          inserter->pParam->readHandle->pMsgCb->clientRpc, &vg.epSet, &pRspParam));
      return waitInserterSubmit(inserter, pRspParam, pSubmitCode);
    }
    int32_t code = tAttachStreamResultAdmission(&msg, &len, info->resultAdmission);
    if (code) {
      taosMemoryFree(msg);
      return code;
    }
    batch->encoded = msg;
    batch->len = len;
    batch->eps = vg.epSet;
    batch->backoffMs = 50;
    batch->retryAtMs = 0;
  }
  return driveStreamSubmitBatch(inserter, info, pSubmitCode);
}

static int32_t putStreamDataBlockWithProducerImpl(SDataSinkHandle* pHandle, int32_t paraId, const SInputData* pInput,
                                                  bool* pContinue) {
  int32_t              code = 0;
  SDataInserterHandle* pInserter = (SDataInserterHandle*)pHandle;
  SStreamRunnerTask*   pTask = pInput->pTask;
  if (!pInserter || !pInserter->pParam || !pInserter->pParam->streamInserterParam) {
    ST_TASK_ELOG("putStreamDataBlock invalid param, pInserter: %p, pParam:%p", pInserter,
                 pInserter ? pInserter->pParam : NULL);
    return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  }
  if (pInserter->explain) return 0;
  SStreamDataInserterInfo* info = pInput->pStreamDataInserterInfo;
  if (info->createGroups) {
    code = putStreamCreateBatch(pInserter, pTask, info);
    if (!code) *pContinue = true;
    return code;
  }
  SStreamResultWait*       wait = info->resultWait;
  SStreamSubmitBatch*      batch = wait ? wait->sinkState : NULL;
  bool                     retriedSchema = batch && batch->retriedSchema;
  if (wait && (wait->cancelled || taosHasRWWFlag(&pTask->task.entryLock))) {
    code = TSDB_CODE_STREAM_EXEC_CANCELLED;
    goto _return;
  }
  if (!batch) {
    if (info->resultAdmission) {
      if (!wait) return TSDB_CODE_INVALID_PARA;
      batch = taosMemoryCalloc(1, sizeof(*batch));
      if (!batch) return terrno;
      wait->sinkState = batch;
    }
    if (!taosArrayPush(pInserter->pDataBlocks, &pInput->pData)) {
      code = terrno != TSDB_CODE_SUCCESS ? terrno : TSDB_CODE_OUT_OF_MEMORY;
      goto _return;
    }
  }
  for (;;) {
    int32_t submitCode = TSDB_CODE_SUCCESS;
    code = submitStreamInput(pInserter, paraId, pInput, batch, &submitCode);
    if (code == TSDB_CODE_ACTION_IN_PROGRESS) return code;
    if (code) break;
    code = submitCode;
    if (code == TSDB_CODE_TDB_TABLE_ALREADY_EXIST && !retriedSchema) {
      info->isAutoCreateTable = false;
      code = resetInserterTbVersion(pInserter, pInput);
      if (code) break;
      retriedSchema = true;
      if (batch) batch->retriedSchema = true;
      continue;
    }
    if (code == TSDB_CODE_VND_INVALID_VGROUP_ID ||
        (code == TSDB_CODE_TDB_TABLE_NOT_EXIST && !info->isAutoCreateTable)) {
      if (code == TSDB_CODE_TDB_TABLE_NOT_EXIST) {
        // The cached table info names a table that is gone; drop it so the retry can rebind.
        TAOS_UNUSED(removeStreamInsertTableInfo(info->streamId, info->groupId,
                                                pInserter->pParam->streamInserterParam->tbType));
      }
      rmDbVgInfoFromCache(pInserter->pParam->streamInserterParam->dbFName);
      ST_TASK_ILOG("putStreamDataBlock reset dbVgInfo, groupId:%" PRId64 ", tbName:%s", info->groupId, info->tbName);
      if (info->isAutoCreateTable) continue;
      code = TSDB_CODE_STREAM_INSERT_TBINFO_NOT_FOUND;
    }
    if (!code) *pContinue = true;
    break;
  }
_return:
  discardStreamSubmitBatch(wait);
  taosArrayClear(pInserter->pDataBlocks);
  if (code == TSDB_CODE_STREAM_NO_DATA) {
    ST_TASK_DLOG("putStreamDataBlock, no valid data to insert, skip this block, groupID:%" PRId64, info->groupId);
    return 0;
  }
  if (code) ST_TASK_ELOG("submitRes err:%s, code:%0x", tstrerror(code), code);
  return code;
}

static int32_t putStreamDataBlockWithProducer(SDataSinkHandle* pHandle, int32_t paraId, const SInputData* pInput,
                                              bool* pContinue);

static int32_t putStreamDataBlock(SDataSinkHandle* pHandle, const SInputData* pInput, bool* pContinue) {
  return putStreamDataBlockWithProducer(pHandle, 0, pInput, pContinue);
}

static int32_t putStreamDataBlockByProducer(SDataSinkHandle* pHandle, int32_t paraId, const SInputData* pInput,
                                            bool* pContinue) {
  return putStreamDataBlockWithProducer(pHandle, paraId, pInput, pContinue);
}

static int32_t putStreamDataBlockWithProducer(SDataSinkHandle* pHandle, int32_t paraId, const SInputData* pInput,
                                              bool* pContinue) {
  SDataInserterHandle* pInserter = (SDataInserterHandle*)pHandle;
  if (pInserter->putMutexInitialized) {
    int32_t code = taosThreadMutexLock(&pInserter->putMutex);
    if (code != TSDB_CODE_SUCCESS) return code;
    code = putStreamDataBlockWithProducerImpl(pHandle, paraId, pInput, pContinue);
    taosThreadMutexUnlock(&pInserter->putMutex);
    if (code != TSDB_CODE_SUCCESS && code != TSDB_CODE_STREAM_INSERT_TBINFO_NOT_FOUND &&
        code != TSDB_CODE_ACTION_IN_PROGRESS &&
        taosThreadMutexLock(&pInserter->mutex) == TSDB_CODE_SUCCESS) {
      if (pInserter->firstError == TSDB_CODE_SUCCESS) pInserter->firstError = code;
      taosThreadMutexUnlock(&pInserter->mutex);
    }
    return code;
  }
  int32_t code = putStreamDataBlockWithProducerImpl(pHandle, paraId, pInput, pContinue);
  if (code != TSDB_CODE_SUCCESS && code != TSDB_CODE_STREAM_INSERT_TBINFO_NOT_FOUND &&
      code != TSDB_CODE_ACTION_IN_PROGRESS &&
      taosThreadMutexLock(&pInserter->mutex) == TSDB_CODE_SUCCESS) {
    if (pInserter->firstError == TSDB_CODE_SUCCESS) pInserter->firstError = code;
    taosThreadMutexUnlock(&pInserter->mutex);
  }
  return code;
}

static void endPut(struct SDataSinkHandle* pHandle, uint64_t useconds) {
  SDataInserterHandle* pInserter = (SDataInserterHandle*)pHandle;
  (void)taosThreadMutexLock(&pInserter->mutex);
  pInserter->queryEnd = true;
  pInserter->useconds = useconds;
  (void)taosThreadMutexUnlock(&pInserter->mutex);
}

static void getDataLength(SDataSinkHandle* pHandle, int64_t* pLen, int64_t* pRawLen, bool* pQueryEnd) {
  SDataInserterHandle* pDispatcher = (SDataInserterHandle*)pHandle;
  (void)taosThreadMutexLock(&pDispatcher->mutex);
  if (pLen != NULL) {
    *pLen = pDispatcher->totalAffectedRows;
  }
  if (pRawLen != NULL) {
    *pRawLen = pDispatcher->totalAffectedRows;
  }
  if (pQueryEnd != NULL) {
    *pQueryEnd = pDispatcher->queryEnd;
  }
  (void)taosThreadMutexUnlock(&pDispatcher->mutex);
  qDebug("got total affectedRows %" PRId64, pLen == NULL ? 0 : *pLen);
}

static int32_t destroyDataSinker(SDataSinkHandle* pHandle) {
  SDataInserterHandle* pInserter = (SDataInserterHandle*)pHandle;
  if (pInserter->mutexInitialized) {
    (void)taosThreadMutexLock(&pInserter->mutex);
    pInserter->destroying = true;
    while (pInserter->callbackRefs != 0) {
      (void)taosThreadMutexUnlock(&pInserter->mutex);
      if (pInserter->callbackDoneInitialized) TAOS_UNUSED(tsem_wait(&pInserter->callbackDone));
      (void)taosThreadMutexLock(&pInserter->mutex);
    }
    (void)taosThreadMutexUnlock(&pInserter->mutex);
  }
  (void)atomic_sub_fetch_64(&gDataSinkStat.cachedSize, pInserter->cachedSize);
  taosArrayDestroy(pInserter->pDataBlocks);
  taosArrayDestroy(pInserter->pProducerResults);
  taosMemoryFree(pInserter->pSchema);
  if (pInserter->pParam->streamInserterParam) {
    destroyStreamInserterParam(pInserter->pParam->streamInserterParam);
    taosMemoryFree(pInserter->pParam->readHandle); // only for stream
  }
  taosMemoryFree(pInserter->pParam);
  taosHashCleanup(pInserter->pCols);
  nodesDestroyNode((SNode*)pInserter->pNode);
  pInserter->pNode = NULL;

  if (pInserter->mutexInitialized) {
    (void)taosThreadMutexDestroy(&pInserter->mutex);
    pInserter->mutexInitialized = false;
  }
  if (pInserter->putMutexInitialized) {
    (void)taosThreadMutexDestroy(&pInserter->putMutex);
    pInserter->putMutexInitialized = false;
  }

  taosMemoryFree(pInserter->pManager);

  if (pInserter->dbVgInfoMap) {
    taosHashSetFreeFp(pInserter->dbVgInfoMap, freeUseDbOutput_tmp);
    taosHashCleanup(pInserter->dbVgInfoMap);
  }

  if (pInserter->pTagSchema) {
    taosMemoryFreeClear(pInserter->pTagSchema->pSchema);
    taosMemoryFree(pInserter->pTagSchema);
  }

  if (pInserter->callbackDoneInitialized) {
    TAOS_UNUSED(tsem_destroy(&pInserter->callbackDone));
    pInserter->callbackDoneInitialized = false;
  }

  return TSDB_CODE_SUCCESS;
}

static int32_t getCacheSize(struct SDataSinkHandle* pHandle, uint64_t* size) {
  SDataInserterHandle* pDispatcher = (SDataInserterHandle*)pHandle;

  *size = atomic_load_64(&pDispatcher->cachedSize);
  return TSDB_CODE_SUCCESS;
}

static int32_t getSinkFlags(struct SDataSinkHandle* pHandle, uint64_t* pFlags) {
  SDataInserterHandle* pDispatcher = (SDataInserterHandle*)pHandle;

  *pFlags = atomic_load_64(&pDispatcher->flags);
  return TSDB_CODE_SUCCESS;
}

int32_t createDataInserter(SDataSinkManager* pManager, SDataSinkNode** ppDataSink, DataSinkHandle* pHandle,
                           void* pParam) {
  SDataSinkNode*       pDataSink = *ppDataSink;
  SDataInserterHandle* inserter = taosMemoryCalloc(1, sizeof(SDataInserterHandle));
  if (NULL == inserter) {
    taosMemoryFree(pParam);
    goto _return;
  }

  SQueryInserterNode* pInserterNode = (SQueryInserterNode*)pDataSink;
  inserter->sink.fPut = putDataBlock;
  inserter->sink.fPutByProducer = putDataBlockByProducer;
  inserter->sink.producerPutEnabled = true;
  inserter->sink.fEndPut = endPut;
  inserter->sink.fGetLen = getDataLength;
  inserter->sink.fGetData = NULL;
  inserter->sink.fDestroy = destroyDataSinker;
  inserter->sink.fGetCacheSize = getCacheSize;
  inserter->sink.fGetFlags = getSinkFlags;
  inserter->pManager = pManager;
  inserter->pNode = pInserterNode;
  inserter->pParam = pParam;
  inserter->status = DS_BUF_EMPTY;
  inserter->queryEnd = false;
  inserter->explain = pInserterNode->explain;
  *ppDataSink = NULL;

  int64_t suid = 0;
  int32_t code = pManager->pAPI->metaFn.getTableSchema(inserter->pParam->readHandle->vnode, pInserterNode->tableId,
                                                       &inserter->pSchema, &suid, &inserter->pTagSchema);
  if (code) {
    terrno = code;
    goto _return;
  }

  pManager->pAPI->metaFn.getBasicInfo(inserter->pParam->readHandle->vnode, &inserter->dbFName, NULL, NULL);

  if (pInserterNode->tableType == TSDB_SUPER_TABLE) {
    inserter->isStbInserter = true;
  }

  if (pInserterNode->stableId != suid) {
    terrno = TSDB_CODE_TDB_INVALID_TABLE_ID;
    goto _return;
  }

  inserter->pDataBlocks = taosArrayInit(1, POINTER_BYTES);
  if (NULL == inserter->pDataBlocks) {
    goto _return;
  }
  QRY_ERR_JRET(taosThreadMutexInit(&inserter->mutex, NULL));
  inserter->mutexInitialized = true;
  QRY_ERR_JRET(taosThreadMutexInit(&inserter->putMutex, NULL));
  inserter->putMutexInitialized = true;
  inserter->pProducerResults = taosArrayInit(4, sizeof(SInserterProducerResult));
  if (inserter->pProducerResults == NULL) {
    code = terrno;
    goto _return;
  }

  inserter->fullOrderColList = pInserterNode->pCols->length == inserter->pSchema->numOfCols;

  inserter->pCols = taosHashInit(pInserterNode->pCols->length, taosGetDefaultHashFunction(TSDB_DATA_TYPE_SMALLINT),
                                 false, HASH_NO_LOCK);
  if (NULL == inserter->pCols) {
    goto _return;
  }

  SNode*  pNode = NULL;
  int32_t i = 0;
  bool    foundTbname = false;
  FOREACH(pNode, pInserterNode->pCols) {
    if (pNode->type == QUERY_NODE_FUNCTION && ((SFunctionNode*)pNode)->funcType == FUNCTION_TYPE_TBNAME) {
      int16_t colId = 0;
      int16_t slotId = 0;
      QRY_ERR_JRET(taosHashPut(inserter->pCols, &colId, sizeof(colId), &slotId, sizeof(slotId)));
      foundTbname = true;
      continue;
    }
    SColumnNode* pCol = (SColumnNode*)pNode;
    QRY_ERR_JRET(taosHashPut(inserter->pCols, &pCol->colId, sizeof(pCol->colId), &pCol->slotId, sizeof(pCol->slotId)));
    if (inserter->fullOrderColList && pCol->colId != inserter->pSchema->columns[i].colId) {
      inserter->fullOrderColList = false;
    }
    ++i;
  }

  if (inserter->isStbInserter && !foundTbname) {
    QRY_ERR_JRET(TSDB_CODE_PAR_TBNAME_ERROR);
  }

  QRY_ERR_JRET(tsem_init(&inserter->callbackDone, 0, 0));
  inserter->callbackDoneInitialized = true;

  inserter->dbVgInfoMap = NULL;

  *pHandle = inserter;
  return TSDB_CODE_SUCCESS;

_return:

  if (inserter) {
    (void)destroyDataSinker((SDataSinkHandle*)inserter);
    taosMemoryFree(inserter);
  } else {
    taosMemoryFree(pManager);
  }

  nodesDestroyNode((SNode*)*ppDataSink);
  *ppDataSink = NULL;

  return terrno;
}

                           
static TdThreadOnce g_dbVgInfoMgrInit = PTHREAD_ONCE_INIT;

SDBVgInfoMgr g_dbVgInfoMgr = {0};
                           
void dbVgInfoMgrInitOnce() {
  g_dbVgInfoMgr.dbVgInfoMap = taosHashInit(4, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), false, HASH_ENTRY_LOCK);
  if (g_dbVgInfoMgr.dbVgInfoMap == NULL) {
    stError("%s failed at line %d, error:%s", __FUNCTION__, __LINE__, tstrerror(terrno));
    return;
  }

  taosHashSetFreeFp(g_dbVgInfoMgr.dbVgInfoMap, freeUseDbOutput_tmp);
}



int32_t createStreamDataInserter(SDataSinkManager* pManager, DataSinkHandle* pHandle, void* pParam) {
  int32_t code = TSDB_CODE_SUCCESS, lino = 0;
  SDataInserterHandle* inserter = NULL;

  TAOS_UNUSED(taosThreadOnce(&g_dbVgInfoMgrInit, dbVgInfoMgrInitOnce));
  TSDB_CHECK_NULL(g_dbVgInfoMgr.dbVgInfoMap, code, lino, _exit, terrno);

  inserter = taosMemoryCalloc(1, sizeof(SDataInserterHandle));
  TSDB_CHECK_NULL(inserter, code, lino, _exit, terrno);

  inserter->sink.fPut = putStreamDataBlock;
  inserter->sink.fPutByProducer = putStreamDataBlockByProducer;
  inserter->sink.producerPutEnabled = true;
  inserter->sink.fEndPut = endPut;
  inserter->sink.fGetLen = getDataLength;
  inserter->sink.fGetData = NULL;
  inserter->sink.fDestroy = destroyDataSinker;
  inserter->sink.fGetCacheSize = getCacheSize;
  inserter->sink.fGetFlags = getSinkFlags;
  inserter->pManager = pManager;
  inserter->pNode = NULL;
  inserter->pParam = pParam;
  inserter->status = DS_BUF_EMPTY;
  inserter->queryEnd = false;
  inserter->explain = false;

  inserter->pDataBlocks = taosArrayInit(1, POINTER_BYTES);
  TSDB_CHECK_NULL(inserter->pDataBlocks, code, lino, _exit, terrno);
  
  TAOS_CHECK_EXIT(taosThreadMutexInit(&inserter->mutex, NULL));
  inserter->mutexInitialized = true;
  TAOS_CHECK_EXIT(taosThreadMutexInit(&inserter->putMutex, NULL));
  inserter->putMutexInitialized = true;
  inserter->pProducerResults = taosArrayInit(4, sizeof(SInserterProducerResult));
  TSDB_CHECK_NULL(inserter->pProducerResults, code, lino, _exit, terrno);
  TAOS_CHECK_EXIT(tsem_init(&inserter->callbackDone, 0, 0));
  inserter->callbackDoneInitialized = true;

  inserter->dbVgInfoMap = NULL;

  *pHandle = inserter;
  return TSDB_CODE_SUCCESS;

_exit:

  if (inserter) {
    (void)destroyDataSinker((SDataSinkHandle*)inserter);
    taosMemoryFree(inserter);
  } else {
    taosMemoryFree(pManager);
  }

  if (code) {
    stError("%s failed at line %d, error:%s", __FUNCTION__, lino, tstrerror(code));
  }

  return code;
}

int32_t getDbVgInfoByTbName(void* clientRpc, const char* dbFName, SDBVgInfo** dbVgInfo) {
  int32_t       code = TSDB_CODE_SUCCESS;
  int32_t       line = 0;
  SUseDbOutput* output = NULL;

  SUseDbOutput** find = (SUseDbOutput**)taosHashGet(g_dbVgInfoMgr.dbVgInfoMap, dbFName, strlen(dbFName));

  if (find == NULL) {
    output = taosMemoryCalloc(1, sizeof(SUseDbOutput));
    if (output == NULL) {
      return TSDB_CODE_OUT_OF_MEMORY;
    }

    code = buildDbVgInfoMap(clientRpc, dbFName, output);
    QUERY_CHECK_CODE(code, line, _return);

    code = taosHashPut(g_dbVgInfoMgr.dbVgInfoMap, dbFName, strlen(dbFName), &output, POINTER_BYTES);
    if (code == TSDB_CODE_DUP_KEY) {
      code = TSDB_CODE_SUCCESS;
      // another thread has put the same dbFName, so we need to free the output
      freeUseDbOutput_tmp(&output);
      find = (SUseDbOutput**)taosHashGet(g_dbVgInfoMgr.dbVgInfoMap, dbFName, strlen(dbFName));
      if (find == NULL) {
        QUERY_CHECK_CODE(code = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR, line, _return);
      }
      output = *find;
    }
    QUERY_CHECK_CODE(code, line, _return);
  } else {
    output = *find;
  }

  *dbVgInfo = output->dbVgroup;
  return code;

_return:
  qError("%s failed at line %d since %s", __func__, line, tstrerror(code));
  freeUseDbOutput_tmp(&output);
  return code;
}

int32_t getDbVgInfoForExec(void* clientRpc, const char* dbFName, const char* tbName, SVgroupInfo* pVgInfo) {
  SDBVgInfo* dbInfo = NULL;
  int32_t code = 0, lino = 0;
  char tbFullName[TSDB_TABLE_FNAME_LEN];
  snprintf(tbFullName, TSDB_TABLE_FNAME_LEN, "%s.%s", dbFName, tbName);
  
  taosRLockLatch(&g_dbVgInfoMgr.lock);
  
  TAOS_CHECK_EXIT(getDbVgInfoByTbName(clientRpc, dbFName, &dbInfo));

  TAOS_CHECK_EXIT(inserterGetVgInfo(dbInfo, tbFullName, pVgInfo));

_exit:

  taosRUnLockLatch(&g_dbVgInfoMgr.lock);

  if (code) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }

  return code;
}

void rmDbVgInfoFromCache(const char* dbFName) {
  taosWLockLatch(&g_dbVgInfoMgr.lock);

  TAOS_UNUSED(taosHashRemove(g_dbVgInfoMgr.dbVgInfoMap, dbFName, strlen(dbFName)));

  taosWUnLockLatch(&g_dbVgInfoMgr.lock);
}

static int32_t dropTableReqToMsg(int32_t vgId, SVDropTbBatchReq* pReq, void** pData, int32_t* pLen) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t len = 0;
  void*   pBuf = NULL;
  tEncodeSize(tEncodeSVDropTbBatchReq, pReq, len, code);
  if (TSDB_CODE_SUCCESS == code) {
    SEncoder encoder;
    len += sizeof(SMsgHead);
    pBuf = taosMemoryMalloc(len);
    if (NULL == pBuf) {
      return terrno;
    }
    ((SDropTbDataMsg*)pBuf)->header.vgId = htonl(vgId);
    ((SDropTbDataMsg*)pBuf)->header.contLen = htonl(len);
    //((SDropTbDataMsg*)pBuf)->pData = POINTER_SHIFT(pBuf, sizeof(SMsgHead));
    tEncoderInit(&encoder, POINTER_SHIFT(pBuf, sizeof(SMsgHead)), len - sizeof(SMsgHead));
    code = tEncodeSVDropTbBatchReq(&encoder, pReq);
    tEncoderClear(&encoder);
  }

  if (TSDB_CODE_SUCCESS == code) {
    *pData = pBuf;
    *pLen = len;
  } else {
    taosMemoryFree(pBuf);
  }

  return code;
}

int32_t dropTbCallback(void* param, SDataBuf* pMsg, int32_t code) {
  SDropTbCtx* pCtx = (SDropTbCtx*)param;
  if (code) {
    stError("dropTbCallback, code:%d, stream:%" PRId64 " gid:%" PRId64, code, pCtx->req->streamId, pCtx->req->gid);
  }
  pCtx->code = code;
  code = tsem_post(&pCtx->ready);
  taosMemoryFree(pMsg->pData);

  return TSDB_CODE_SUCCESS;
}

static int32_t sendDropTbRequest(SDropTbCtx* ctx, void* pMsg, int32_t msgLen, void* pTransporter, SEpSet* pEpset) {
  // send the fetch remote task result reques
  SMsgSendInfo* pMsgSendInfo = taosMemoryCalloc(1, sizeof(SMsgSendInfo));
  if (NULL == pMsgSendInfo) {
    return terrno;
  }

  pMsgSendInfo->param = ctx;
  pMsgSendInfo->paramFreeFp = NULL;
  pMsgSendInfo->msgInfo.pData = pMsg;
  pMsgSendInfo->msgInfo.len = msgLen;
  pMsgSendInfo->msgType = TDMT_VND_SNODE_DROP_TABLE;
  pMsgSendInfo->fp = dropTbCallback;

  return asyncSendMsgToServer(pTransporter, pEpset, NULL, pMsgSendInfo);
}

int32_t doDropStreamTable(SMsgCb* pMsgCb, void* pTaskOutput, SSTriggerDropRequest* pReq) {
  SStreamRunnerTaskOutput* pOutput = pTaskOutput;
  int32_t                  code = 0;
  int32_t                  lino = 0;
  SVDropTbBatchReq         req = {.nReqs = 1};
  SVDropTbReq*             pDropReq = NULL;
  int32_t                  msgLen = 0;
  tsem_t*                  pSem = NULL;
  SDropTbDataMsg*          pMsg = NULL;

  SInsertTableInfo** ppTbInfo = NULL;
  int32_t            vgId = 0;

  req.pArray = taosArrayInit_s(sizeof(SVDropTbReq), 1);
  if (!req.pArray) return terrno;

  pDropReq = taosArrayGet(req.pArray, 0);

  code = getStreamInsertTableInfo(pReq->streamId, pReq->gid, pOutput->outTblType, &ppTbInfo);
  if (TSDB_CODE_SUCCESS == code) {
    pDropReq->name = taosStrdup((*ppTbInfo)->tbname);
    pDropReq->suid = (*ppTbInfo)->uid;
    pDropReq->uid = (*ppTbInfo)->uid;
    pDropReq->igNotExists = true;
    vgId = (*ppTbInfo)->vgid;

    TAOS_UNUSED(removeStreamInsertTableInfo(pReq->streamId, pReq->gid, pOutput->outTblType));
  } else {
    code = TSDB_CODE_STREAM_INSERT_TBINFO_NOT_FOUND;
  }
  QUERY_CHECK_CODE(code, lino, _end);

  code = dropTableReqToMsg(vgId, &req, (void**)&pMsg, &msgLen);
  QUERY_CHECK_CODE(code, lino, _end);

  SVgroupInfo vgInfo = {0};
  code = getDbVgInfoForExec(pMsgCb->clientRpc, pOutput->outDbFName, pDropReq->name, &vgInfo);
  QUERY_CHECK_CODE(code, lino, _end);

  SDropTbCtx ctx = {.req = pReq};
  code = tsem_init(&ctx.ready, 0, 0);
  QUERY_CHECK_CODE(code, lino, _end);
  pSem = &ctx.ready;

  code = sendDropTbRequest(&ctx, pMsg, msgLen, pMsgCb->clientRpc, &vgInfo.epSet);
  QUERY_CHECK_CODE(code, lino, _end);
  pMsg = NULL;  // now owned by sendDropTbRequest

  code = tsem_wait(&ctx.ready);
  code = ctx.code;
  stDebug("doDropStreamTable,  code:0x%" PRIx32 " req:%p, streamId:0x%" PRIx64 " groupId:%" PRId64 " tbname:%s", code, pReq,
          pReq->streamId, pReq->gid, pDropReq ? pDropReq->name : "unknown");

_end:
  if (code != TSDB_CODE_SUCCESS && code != TSDB_CODE_STREAM_INSERT_TBINFO_NOT_FOUND) {
    stError("doDropStreamTable, code:0x%" PRIx32 ", streamId:0x%" PRIx64 " groupId:%" PRId64 " tbname:%s", code, pReq->streamId,
            pReq->gid, pDropReq ? pDropReq->name : "unknown");
    if (pMsg) {
      taosMemoryFreeClear(pMsg);
    }
  }
  if (pSem) tsem_destroy(pSem);
  if (pDropReq && pDropReq->name) taosMemoryFreeClear(pDropReq->name);
  if (ppTbInfo) releaseStreamInsertTableInfo(ppTbInfo);
  taosArrayDestroy(req.pArray);

  return code;
}

int32_t doDropStreamTableByTbName(SMsgCb* pMsgCb, void* pTaskOutput, SSTriggerDropRequest* pReq, char* tbName) {
  SStreamRunnerTaskOutput* pOutput = pTaskOutput;
  int32_t                  code = 0;
  int32_t                  lino = 0;
  SVDropTbBatchReq         req = {.nReqs = 1};
  SVDropTbReq*             pDropReq = NULL;
  int32_t                  msgLen = 0;
  tsem_t*                  pSem = NULL;
  SDropTbDataMsg*          pMsg = NULL;

  TAOS_UNUSED(taosThreadOnce(&g_dbVgInfoMgrInit, dbVgInfoMgrInitOnce));

  req.pArray = taosArrayInit_s(sizeof(SVDropTbReq), 1);
  if (!req.pArray) return terrno;

  pDropReq = taosArrayGet(req.pArray, 0);

  pDropReq->name = tbName;
  pDropReq->igNotExists = true;

  TAOS_UNUSED(removeStreamInsertTableInfo(pReq->streamId, pReq->gid, pOutput->outTblType));

  SVgroupInfo vgInfo = {0};
  code = getDbVgInfoForExec(pMsgCb->clientRpc, pOutput->outDbFName, pDropReq->name, &vgInfo);
  QUERY_CHECK_CODE(code, lino, _end);

  code = dropTableReqToMsg(vgInfo.vgId, &req, (void**)&pMsg, &msgLen);
  QUERY_CHECK_CODE(code, lino, _end);

  SDropTbCtx ctx = {.req = pReq};
  code = tsem_init(&ctx.ready, 0, 0);
  QUERY_CHECK_CODE(code, lino, _end);
  pSem = &ctx.ready;

  code = sendDropTbRequest(&ctx, pMsg, msgLen, pMsgCb->clientRpc, &vgInfo.epSet);
  QUERY_CHECK_CODE(code, lino, _end);
  pMsg = NULL;  // now owned by sendDropTbRequest

  code = tsem_wait(&ctx.ready);
  code = ctx.code;
  stDebug("doDropStreamTableByTbName,  code:%d req:%p, streamId:0x%" PRIx64 " groupId:%" PRId64 " tbname:%s", code, pReq,
          pReq->streamId, pReq->gid, pDropReq ? pDropReq->name : "unknown");

_end:
  if (code != TSDB_CODE_SUCCESS) {
    stError("doDropStreamTableByTbName, code:%d, streamId:0x%" PRIx64 " groupId:%" PRId64 " tbname:%s", code, pReq->streamId,
            pReq->gid, pDropReq ? pDropReq->name : "unknown");
    if (pMsg) {
      taosMemoryFreeClear(pMsg);
    }
  }
  if (pSem) tsem_destroy(pSem);
  taosArrayDestroy(req.pArray);

  return code;
}
