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
#include "extError.h"
#include "extDialect.h"
#include "query.h"
#include "querynodes.h"
#include "systable.h"
#include "tname.h"
#include "tref.h"
#include "trpc.h"
#include "ttime.h"

typedef struct SCtgViewTaskParam {
  bool    forceFetch;
  SArray* pTableReqs;
} SCtgViewTaskParam;

typedef struct SCtgVStbLayerRef {
  col_id_t rootColId;
  char dbName[TSDB_DB_NAME_LEN];
  char tbName[TSDB_TABLE_NAME_LEN];
  char colName[TSDB_COL_NAME_LEN];
  char refSchemaName[TSDB_EXT_SOURCE_SCHEMA_LEN];  // external schema carried by external leaf refs (SQL Server)
  bool isTagRef;
  int8_t hostPrecision;
} SCtgVStbLayerRef;

int32_t ctgHandleTaskEnd(SCtgTask* pTask, int32_t rspCode);
static int32_t ctgHandleTaskEndByReq(SCtgTaskReq* pReq, int32_t rspCode);
int32_t ctgGetVStbRefDbsCb(SCtgTaskReq* pReq);
SCtgTask* ctgGetTask(SCtgJob* pJob, int32_t taskId);
static int32_t ctgCollectVStbFinalDb(SHashObj** ppRefDbs, const char* pDbName);
static int32_t ctgCollectVStbFinalExtSource(SHashObj** ppRefExtSources, const char* pSourceName);
static SHashObj* ctgGetReqBatchs(SCtgTaskReq* pReq);
static SCtgTaskReq ctgMakeTaskReq(SCtgTask* pTask, int32_t msgIdx);

static int32_t ctgGetDbShortName(const char* dbFName, char* dbName) {
  if (NULL == dbFName || NULL == dbName) {
    CTG_ERR_RET(TSDB_CODE_CTG_INVALID_INPUT);
  }

  SName   name = {0};
  int32_t code = tNameFromString(&name, dbFName, T_NAME_ACCT | T_NAME_DB);
  if (TSDB_CODE_SUCCESS == code) {
    CTG_ERR_RET(tNameGetDbName(&name, dbName));
    return TSDB_CODE_SUCCESS;
  }

  const char* pSep = strchr(dbFName, '.');
  if (NULL != pSep && '\0' != pSep[1]) {
    tstrncpy(dbName, pSep + 1, TSDB_DB_NAME_LEN);
  } else {
    tstrncpy(dbName, dbFName, TSDB_DB_NAME_LEN);
  }

  return TSDB_CODE_SUCCESS;
}

static int32_t ctgPutJobDbShortName(SHashObj* pMap, const char* dbFName) {
  char dbName[TSDB_DB_NAME_LEN] = {0};

  if (NULL == pMap || NULL == dbFName || '\0' == dbFName[0]) {
    CTG_ERR_RET(TSDB_CODE_CTG_INVALID_INPUT);
  }

  CTG_ERR_RET(ctgGetDbShortName(dbFName, dbName));

  if (NULL != taosHashGet(pMap, dbName, strlen(dbName))) {
    return TSDB_CODE_SUCCESS;
  }

  CTG_ERR_RET(taosHashPut(pMap, dbName, strlen(dbName), dbFName, TSDB_DB_FNAME_LEN));

  return TSDB_CODE_SUCCESS;
}

static int32_t ctgCollectJobReqDbShortNames(SHashObj* pMap, SArray* pReqs) {
  int32_t code = TSDB_CODE_SUCCESS;

  if (NULL == pReqs) {
    return TSDB_CODE_SUCCESS;
  }

  int32_t reqNum = taosArrayGetSize(pReqs);
  for (int32_t i = 0; i < reqNum; ++i) {
    STablesReq* pReq = taosArrayGet(pReqs, i);
    if (NULL == pReq) {
      qError("taosArrayGet the %dth table req failed", i);
      CTG_ERR_JRET(TSDB_CODE_CTG_INVALID_INPUT);
    }

    CTG_ERR_JRET(ctgPutJobDbShortName(pMap, pReq->dbFName));
  }

_return:

  CTG_RET(code);
}

static int32_t ctgCollectJobSNameDbShortNames(SHashObj* pMap, SArray* pNames) {
  int32_t code = TSDB_CODE_SUCCESS;

  if (NULL == pNames) {
    return TSDB_CODE_SUCCESS;
  }

  int32_t nameNum = taosArrayGetSize(pNames);
  for (int32_t i = 0; i < nameNum; ++i) {
    SName* pName = taosArrayGet(pNames, i);
    if (NULL == pName) {
      qError("taosArrayGet the %dth SName failed", i);
      CTG_ERR_JRET(TSDB_CODE_CTG_INVALID_INPUT);
    }

    char dbFName[TSDB_DB_FNAME_LEN] = {0};
    CTG_ERR_JRET(tNameGetFullDbName(pName, dbFName));
    CTG_ERR_JRET(ctgPutJobDbShortName(pMap, dbFName));
  }

_return:

  CTG_RET(code);
}

static int32_t ctgInitJobDbShortNameMap(SCtgJob* pJob, const SCatalogReq* pReq) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t mapCap = TMAX(1, pJob->dbVgNum + pJob->dbCfgNum + pJob->dbInfoNum + (int32_t)taosArrayGetSize(pReq->pTableMeta) +
                           (int32_t)taosArrayGetSize(pReq->pTableHash) + (int32_t)taosArrayGetSize(pReq->pView) +
                           (int32_t)taosArrayGetSize(pReq->pTableTSMAs) + (int32_t)taosArrayGetSize(pReq->pTSMAs) +
                           (int32_t)taosArrayGetSize(pReq->pTableName) + (int32_t)taosArrayGetSize(pReq->pTableIndex) +
                           (int32_t)taosArrayGetSize(pReq->pTableCfg) + (int32_t)taosArrayGetSize(pReq->pTableTag) +
                           (int32_t)taosArrayGetSize(pReq->pVStbRefDbs));

  pJob->pDbShortNameMap =
      taosHashInit(mapCap, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), true, HASH_NO_LOCK);
  if (NULL == pJob->pDbShortNameMap) {
    CTG_ERR_RET(terrno);
  }

  for (int32_t i = 0; i < pJob->dbVgNum; ++i) {
    char* dbFName = taosArrayGet(pReq->pDbVgroup, i);
    if (NULL == dbFName) {
      qError("taosArrayGet the %dth db in pDbVgroup failed", i);
      CTG_ERR_JRET(TSDB_CODE_CTG_INVALID_INPUT);
    }

    CTG_ERR_JRET(ctgPutJobDbShortName(pJob->pDbShortNameMap, dbFName));
  }

  for (int32_t i = 0; i < pJob->dbCfgNum; ++i) {
    char* dbFName = taosArrayGet(pReq->pDbCfg, i);
    if (NULL == dbFName) {
      qError("taosArrayGet the %dth db in pDbCfg failed", i);
      CTG_ERR_JRET(TSDB_CODE_CTG_INVALID_INPUT);
    }

    CTG_ERR_JRET(ctgPutJobDbShortName(pJob->pDbShortNameMap, dbFName));
  }

  for (int32_t i = 0; i < pJob->dbInfoNum; ++i) {
    char* dbFName = taosArrayGet(pReq->pDbInfo, i);
    if (NULL == dbFName) {
      qError("taosArrayGet the %dth db in pDbInfo failed", i);
      CTG_ERR_JRET(TSDB_CODE_CTG_INVALID_INPUT);
    }

    CTG_ERR_JRET(ctgPutJobDbShortName(pJob->pDbShortNameMap, dbFName));
  }

  CTG_ERR_JRET(ctgCollectJobReqDbShortNames(pJob->pDbShortNameMap, pReq->pTableMeta));
  CTG_ERR_JRET(ctgCollectJobReqDbShortNames(pJob->pDbShortNameMap, pReq->pTableHash));
  CTG_ERR_JRET(ctgCollectJobReqDbShortNames(pJob->pDbShortNameMap, pReq->pView));
  CTG_ERR_JRET(ctgCollectJobReqDbShortNames(pJob->pDbShortNameMap, pReq->pTableTSMAs));
  CTG_ERR_JRET(ctgCollectJobReqDbShortNames(pJob->pDbShortNameMap, pReq->pTSMAs));
  CTG_ERR_JRET(ctgCollectJobReqDbShortNames(pJob->pDbShortNameMap, pReq->pTableName));
  CTG_ERR_JRET(ctgCollectJobSNameDbShortNames(pJob->pDbShortNameMap, pReq->pTableIndex));
  CTG_ERR_JRET(ctgCollectJobSNameDbShortNames(pJob->pDbShortNameMap, pReq->pTableCfg));
  CTG_ERR_JRET(ctgCollectJobSNameDbShortNames(pJob->pDbShortNameMap, pReq->pTableTag));
  CTG_ERR_JRET(ctgCollectJobSNameDbShortNames(pJob->pDbShortNameMap, pReq->pVStbRefDbs));

_return:

  CTG_RET(code);
}

static const char* ctgGetJobDbFNameByShortName(const SCtgJob* pJob, const char* dbName) {
  if (NULL == pJob || NULL == pJob->pDbShortNameMap || NULL == dbName || '\0' == dbName[0]) {
    return NULL;
  }

  return taosHashGet(pJob->pDbShortNameMap, dbName, strlen(dbName));
}

static int32_t ctgCheckDbCacheExist(SCatalog* pCtg, const char* dbFName, bool* pExist) {
  int32_t      code = TSDB_CODE_SUCCESS;
  SCtgDBCache* pDbCache = NULL;

  if (NULL == pExist) {
    CTG_ERR_RET(TSDB_CODE_CTG_INVALID_INPUT);
  }

  *pExist = false;
  if (NULL == dbFName || '\0' == dbFName[0]) {
    return TSDB_CODE_SUCCESS;
  }

  CTG_ERR_RET(ctgAcquireDBCache(pCtg, dbFName, &pDbCache));
  *pExist = (NULL != pDbCache);

  if (NULL != pDbCache) {
    ctgReleaseDBCache(pCtg, pDbCache);
  }

  CTG_RET(code);
}

static int32_t ctgCheckDbCacheExistBySourceName(const SCtgJob* pJob, const char* sourceName, bool* pExist) {
  const char* dbFName = NULL;

  if (NULL == pExist) {
    CTG_ERR_RET(TSDB_CODE_CTG_INVALID_INPUT);
  }

  *pExist = false;

  dbFName = ctgGetJobDbFNameByShortName(pJob, sourceName);
  if (NULL == dbFName) {
    return TSDB_CODE_SUCCESS;
  }

  CTG_ERR_RET(ctgCheckDbCacheExist(pJob->pCtg, dbFName, pExist));

  return TSDB_CODE_SUCCESS;
}

static int32_t ctgCheckExtSourceCacheExist(SCatalog* pCtg, const char* sourceName, bool* pExist) {
  int32_t               code = TSDB_CODE_SUCCESS;
  SHashObj*             pHash = NULL;
  void*                 pHandle = NULL;
  SExtSourceCacheEntry* pEntry = NULL;

  if (NULL == pExist) {
    CTG_ERR_RET(TSDB_CODE_CTG_INVALID_INPUT);
  }

  *pExist = false;
  if (NULL == sourceName || '\0' == sourceName[0]) {
    return TSDB_CODE_SUCCESS;
  }
  if (!tsFederatedQueryEnable) {
    return TSDB_CODE_SUCCESS;
  }

  CTG_ERR_RET(ctgAcquireExtSource(pCtg, sourceName, &pHash, &pHandle, &pEntry));
  *pExist = (NULL != pEntry);
  if (NULL != pEntry) {
    ctgReleaseExtSource(pCtg, pHash, pHandle);
  }

  CTG_RET(code);
}

static int32_t ctgCheckExtSourceCacheExistByDbFName(SCatalog* pCtg, const char* dbFName, bool* pExist) {
  char dbName[TSDB_DB_NAME_LEN] = {0};

  if (NULL == pExist) {
    CTG_ERR_RET(TSDB_CODE_CTG_INVALID_INPUT);
  }

  *pExist = false;
  if (NULL == dbFName || '\0' == dbFName[0]) {
    return TSDB_CODE_SUCCESS;
  }

  CTG_ERR_RET(ctgGetDbShortName(dbFName, dbName));
  CTG_ERR_RET(ctgCheckExtSourceCacheExist(pCtg, dbName, pExist));

  return TSDB_CODE_SUCCESS;
}

static SCtgTask* ctgFindExtSourceTaskByName(SCtgJob* pJob, const char* sourceName) {
  if (NULL == pJob || NULL == sourceName || '\0' == sourceName[0]) {
    return NULL;
  }

  int32_t taskNum = taosArrayGetSize(pJob->pTasks);
  for (int32_t i = 0; i < taskNum; ++i) {
    SCtgTask* pTask = taosArrayGet(pJob->pTasks, i);
    if (NULL == pTask || CTG_TASK_GET_EXT_SOURCE != pTask->type) {
      continue;
    }

    SCtgExtSourceCtx* pCtx = (SCtgExtSourceCtx*)pTask->taskCtx;
    if (NULL != pCtx && NULL != pCtx->sourceName &&
        0 == strncmp(pCtx->sourceName, sourceName, TSDB_EXT_SOURCE_NAME_LEN)) {
      return pTask;
    }
  }

  return NULL;
}

/*
 * Build the full db name for a virtual-table reference.
 * pAcctId is the account id of the virtual super table query.
 * pDbName is the short db name stored in the ref metadata.
 * pDbFName receives the full db name used by catalog batch meta tasks.
 * Return success on success, otherwise an error code.
 */
static int32_t ctgBuildVStbRefDbFName(int32_t acctId, const char* pDbName, char* pDbFName) {
  SName name = {0};

  CTG_ERR_RET(tNameSetDbName(&name, acctId, pDbName, strlen(pDbName)));
  CTG_ERR_RET(tNameGetFullDbName(&name, pDbFName));

  return TSDB_CODE_SUCCESS;
}

/*
 * Destroy a layer batch-meta request list built for virtual super table refs.
 * pReqs is an SArray<STablesReq> owned by the vstb ref ctx.
 * Each request owns its pTables array and must be released before the array itself.
 * Return value is void.
 */
static void ctgDestroyVStbLayerReqs(SArray* pReqs) {
  if (NULL == pReqs) {
    return;
  }

  int32_t reqNum = taosArrayGetSize(pReqs);
  for (int32_t i = 0; i < reqNum; ++i) {
    STablesReq* pReq = taosArrayGet(pReqs, i);
    if (NULL != pReq) {
      taosArrayDestroy(pReq->pTables);
      pReq->pTables = NULL;
    }
  }

  taosArrayDestroy(pReqs);
}

/*
 * Add one referenced db.table.col item into a resolving layer with deduplication.
 * ppRefs is the target SArray<SCtgVStbLayerRef>.
 * pDbName/pTbName/pColName describe the referenced item from metadata.
 * pDedup is a temporary hash keyed by db.table.col for the current layer.
 * ppRefDbs accumulates the referenced dbs seen across all layers.
 * Return success on success, otherwise an error code.
 */
static int32_t ctgAddVStbLayerRef(SArray** ppRefs, col_id_t rootColId, const char* pDbName, const char* pTbName,
                                  const char* pColName, const char* pRefSourceName, const char* pRefSchemaName,
                                  SHashObj* pDedup, SHashObj** ppRefDbs,
                                  SHashObj** ppRefExtSources, bool isTagRef,
                                  int8_t hostPrecision) {
  char             refKey[TSDB_EXT_SOURCE_NAME_LEN + TSDB_EXT_SOURCE_SCHEMA_LEN + TSDB_DB_NAME_LEN + TSDB_TABLE_NAME_LEN + TSDB_COL_NAME_LEN + 32] = {0};
  uint8_t          exists = 1;
  SCtgVStbLayerRef ref = {0};
  bool             isExternal = (NULL != pRefSourceName && '\0' != pRefSourceName[0]);

  tsnprintf(refKey, sizeof(refKey), "%c%d.%d.%s.%s.%s.%s.%s",
            isTagRef ? 'T' : 'C', rootColId, hostPrecision,
            pRefSourceName ? pRefSourceName : "",
            pRefSchemaName ? pRefSchemaName : "", pDbName, pTbName, pColName);
  if (NULL != taosHashGet(pDedup, refKey, strlen(refKey) + 1)) {
    return TSDB_CODE_SUCCESS;
  }

  CTG_ERR_RET(taosHashPut(pDedup, refKey, strlen(refKey) + 1, &exists, sizeof(exists)));

  // External refs are leaf nodes: collect the external source name and stop chain resolution.
  // Their (external) db must not be treated as a local db for ref-scan vgroup lookup.
  if (isExternal) {
    CTG_ERR_RET(ctgCollectVStbFinalExtSource(ppRefExtSources, pRefSourceName));
    return TSDB_CODE_SUCCESS;
  }
  CTG_ERR_RET(ctgCollectVStbFinalDb(ppRefDbs, pDbName));

  if (NULL == *ppRefs) {
    *ppRefs = taosArrayInit(8, sizeof(SCtgVStbLayerRef));
    if (NULL == *ppRefs) {
      CTG_ERR_RET(terrno);
    }
  }

  ref.rootColId = rootColId;
  ref.isTagRef = isTagRef;
  ref.hostPrecision = hostPrecision;
  tstrncpy(ref.dbName, pDbName, sizeof(ref.dbName));
  tstrncpy(ref.tbName, pTbName, sizeof(ref.tbName));
  tstrncpy(ref.colName, pColName, sizeof(ref.colName));
  if (NULL != pRefSchemaName) {
    tstrncpy(ref.refSchemaName, pRefSchemaName, sizeof(ref.refSchemaName));
  }
  if (NULL == taosArrayPush(*ppRefs, &ref)) {
    CTG_ERR_RET(terrno);
  }

  return TSDB_CODE_SUCCESS;
}

static int32_t ctgInitResolvedVStbColRefs(const STableMeta* pMeta, int32_t* pNumOfColRefs, SRefColInfo** ppColRefCols) {
  if (NULL == pNumOfColRefs || NULL == ppColRefCols) {
    CTG_ERR_RET(TSDB_CODE_CTG_INTERNAL_ERROR);
  }

  if (NULL == pMeta || !hasColRef(pMeta->tableType) || NULL == pMeta->colRef || pMeta->numOfColRefs <= 0) {
    *pNumOfColRefs = 0;
    *ppColRefCols = NULL;
    return TSDB_CODE_SUCCESS;
  }

  *ppColRefCols = taosMemoryCalloc(pMeta->numOfColRefs, sizeof(SRefColInfo));
  if (NULL == *ppColRefCols) {
    CTG_ERR_RET(terrno);
  }

  *pNumOfColRefs = pMeta->numOfColRefs;
  for (int32_t i = 0; i < pMeta->numOfColRefs; ++i) {
    (*ppColRefCols)[i].colId = pMeta->colRef[i].id;
    (*ppColRefCols)[i].hasFilterCond = pMeta->colRef[i].hasRef && pMeta->colRef[i].filterCondLen > 0;
  }

  return TSDB_CODE_SUCCESS;
}

static int32_t ctgInitResolvedVStbTagRefs(const STableMeta* pMeta, int32_t* pNumOfTagRefs, SRefColInfo** ppTagRefCols) {
  if (NULL == pNumOfTagRefs || NULL == ppTagRefCols) {
    CTG_ERR_RET(TSDB_CODE_CTG_INTERNAL_ERROR);
  }

  if (NULL == pMeta || !hasTagRef(pMeta->tableType) || NULL == pMeta->tagRef || pMeta->numOfTagRefs <= 0) {
    *pNumOfTagRefs = 0;
    *ppTagRefCols = NULL;
    return TSDB_CODE_SUCCESS;
  }

  *ppTagRefCols = taosMemoryCalloc(pMeta->numOfTagRefs, sizeof(SRefColInfo));
  if (NULL == *ppTagRefCols) {
    CTG_ERR_RET(terrno);
  }

  *pNumOfTagRefs = pMeta->numOfTagRefs;
  for (int32_t i = 0; i < pMeta->numOfTagRefs; ++i) {
    (*ppTagRefCols)[i].colId = pMeta->tagRef[i].id;
  }

  return TSDB_CODE_SUCCESS;
}

static int32_t ctgSetResolvedVStbTagRef(int32_t numOfTagRefs, SRefColInfo* pTagRefCols, col_id_t rootColId,
                                        const char* pDbName, const char* pTbName, const char* pColName,
                                        const char* pSourceName, const char* pSchemaName) {
  if (rootColId <= 0 || numOfTagRefs <= 0 || NULL == pTagRefCols) {
    return TSDB_CODE_SUCCESS;
  }

  for (int32_t i = 0; i < numOfTagRefs; ++i) {
    if (pTagRefCols[i].colId != rootColId) {
      continue;
    }

    tstrncpy(pTagRefCols[i].refDbName, pDbName, sizeof(pTagRefCols[i].refDbName));
    tstrncpy(pTagRefCols[i].refTableName, pTbName, sizeof(pTagRefCols[i].refTableName));
    tstrncpy(pTagRefCols[i].refColName, pColName, sizeof(pTagRefCols[i].refColName));
    tstrncpy(pTagRefCols[i].refSourceName, pSourceName ? pSourceName : "", sizeof(pTagRefCols[i].refSourceName));
    tstrncpy(pTagRefCols[i].refSchemaName, pSchemaName ? pSchemaName : "", sizeof(pTagRefCols[i].refSchemaName));
    return TSDB_CODE_SUCCESS;
  }

  return TSDB_CODE_CTG_INTERNAL_ERROR;
}

static int32_t ctgSetResolvedVStbColRef(int32_t numOfColRefs, SRefColInfo* pColRefCols, col_id_t rootColId,
                                        const char* pDbName, const char* pTbName, const char* pColName,
                                        const char* pSourceName, const char* pSchemaName) {
  if (rootColId <= 0 || numOfColRefs <= 0 || NULL == pColRefCols) {
    return TSDB_CODE_SUCCESS;
  }

  for (int32_t i = 0; i < numOfColRefs; ++i) {
    if (pColRefCols[i].colId != rootColId) {
      continue;
    }

    tstrncpy(pColRefCols[i].refDbName, pDbName, sizeof(pColRefCols[i].refDbName));
    tstrncpy(pColRefCols[i].refTableName, pTbName, sizeof(pColRefCols[i].refTableName));
    tstrncpy(pColRefCols[i].refColName, pColName, sizeof(pColRefCols[i].refColName));
    tstrncpy(pColRefCols[i].refSourceName, pSourceName ? pSourceName : "", sizeof(pColRefCols[i].refSourceName));
    tstrncpy(pColRefCols[i].refSchemaName, pSchemaName ? pSchemaName : "", sizeof(pColRefCols[i].refSchemaName));
    return TSDB_CODE_SUCCESS;
  }

  return TSDB_CODE_CTG_INTERNAL_ERROR;
}

static int32_t ctgSetReferenceRouting(SCtgJob* pJob, const SName* pName, STableMeta* pMeta) {
  if (pMeta->referenceExt.nReferences == 0) return TSDB_CODE_SUCCESS;
  SVgroupInfo group = {0};
  CTG_ERR_RET(ctgGetTbHashVgroup(pJob->pCtg, &pJob->conn, pName, &group, NULL));
  for (int32_t i = 0; i < pMeta->numOfColRefs; ++i) {
    SColRef* pRef = &pMeta->colRef[i];
    if (tVtableReferenceForColumn(&pMeta->referenceExt, pRef->id) == NULL) continue;
    pRef->referenceVgId = group.vgId;
    pRef->referenceEpSet = group.epSet;
    CTG_ERR_RET(tNameGetFullDbName(pName, pRef->referenceDbFName));
  }
  return TSDB_CODE_SUCCESS;
}

static void ctgSetResolvedReferenceBinding(SRefColInfo* pInfo, const STableMeta* pMeta,
                                            col_id_t leafColId) {
  const SVtableBindingLink* pBinding = tVtableBindingForColumn(&pMeta->referenceExt, leafColId);
  if (pBinding == NULL) return;
  pInfo->bindingKind = pBinding->bindingKind;
  tstrncpy(pInfo->referenceAlias, pBinding->alias, sizeof(pInfo->referenceAlias));
  const SReferenceEntry* pReference = tVtableReferenceForColumn(&pMeta->referenceExt, leafColId);
  if (pReference != NULL) {
    tstrncpy(pInfo->timeColumn, pReference->timeColumn, sizeof(pInfo->timeColumn));
    pInfo->referenceUid = pMeta->uid;
    pInfo->expectedRversion = pMeta->rversion;
    for (int32_t i = 0; i < pMeta->numOfColRefs; ++i) {
      const SColRef* pRef = &pMeta->colRef[i];
      if (pRef->id != leafColId) continue;
      pInfo->referenceVgId = pRef->referenceVgId;
      pInfo->referenceEpSet = pRef->referenceEpSet;
      tstrncpy(pInfo->referenceDbFName, pRef->referenceDbFName, sizeof(pInfo->referenceDbFName));
      break;
    }
  }
}

static int32_t ctgSetResolvedVStbLeafColRef(int32_t numOfColRefs, SRefColInfo* pColRefCols, SColRef* pResolvedColRefs,
                                            col_id_t rootColId, const SColRef* pLeafColRef, const STableMeta* pLeafMeta) {
  if (NULL == pLeafColRef || pLeafColRef->filterCondLen < 0 ||
      (pLeafColRef->filterCondLen > 0 && NULL == pLeafColRef->filterCondJson)) {
    CTG_ERR_RET(TSDB_CODE_INVALID_MSG);
  }
  for (int32_t i = 0; i < numOfColRefs; ++i) {
    if (pColRefCols[i].colId != rootColId) {
      continue;
    }

    ctgSetResolvedReferenceBinding(&pColRefCols[i], pLeafMeta, pLeafColRef->id);
    pColRefCols[i].leafPrecision = pLeafMeta->tableInfo.precision + 1;
    pColRefCols[i].hasFilterCond = pLeafColRef->filterCondLen > 0;
    if (NULL == pResolvedColRefs || pLeafColRef->filterCondLen == 0) {
      return TSDB_CODE_SUCCESS;
    }

    SColRef resolved = *pLeafColRef;
    resolved.id = rootColId;
    CTG_ERR_RET(queryCloneColRefTagConds(pLeafColRef, 1, &resolved));
    tFreeSColRefArray(&pResolvedColRefs[i], 1);
    pResolvedColRefs[i] = resolved;
    return TSDB_CODE_SUCCESS;
  }

  return TSDB_CODE_CTG_INTERNAL_ERROR;
}

static int32_t ctgAppendUniqueRefColInfo(int32_t* pNumOfRefs, SRefColInfo** ppRefs, const SRefColInfo* pNewRef,
                                         SHashObj* pRefIndex, int32_t* pCapacity) {
  if (NULL == pNumOfRefs || NULL == ppRefs || NULL == pNewRef) {
    CTG_ERR_RET(TSDB_CODE_CTG_INTERNAL_ERROR);
  }

  int32_t* pExistingIndex = taosHashGet(pRefIndex, &pNewRef->colId, sizeof(pNewRef->colId));
  if (NULL != pExistingIndex) {
    (*ppRefs)[*pExistingIndex].hasFilterCond |= pNewRef->hasFilterCond;
    return TSDB_CODE_SUCCESS;
  }

  // Grow geometrically: ASan realloc copies the entire old block, so growing
  // one wide ref at a time otherwise copies hundreds of GB at 30K columns.
  if (*pNumOfRefs == *pCapacity) {
    int32_t capacity = *pCapacity > 0 ? *pCapacity * 2 : 8;
    SRefColInfo* pRefs = taosMemoryRealloc(*ppRefs, (size_t)capacity * sizeof(SRefColInfo));
    if (NULL == pRefs) {
      CTG_ERR_RET(terrno);
    }
    *ppRefs = pRefs;
    *pCapacity = capacity;
  }
  memcpy(&(*ppRefs)[*pNumOfRefs], pNewRef, sizeof(SRefColInfo));
  int32_t newIndex = *pNumOfRefs;
  CTG_ERR_RET(taosHashPut(pRefIndex, &pNewRef->colId, sizeof(pNewRef->colId), &newIndex, sizeof(newIndex)));
  ++(*pNumOfRefs);

  return TSDB_CODE_SUCCESS;
}
/*
 * Build the first resolving layer from vnode vsubtables responses.
 * pSubTablesList is SArray<SVSubTablesRsp> collected from every vstb vnode.
 * ppLayerRefs receives the deduplicated SArray<SCtgVStbLayerRef>.
 * ppRefDbs accumulates the first-hop referenced dbs.
 * Return success on success, otherwise an error code.
 */
static int32_t ctgBuildVStbFirstLayerRefs(SArray* pSubTablesList, SArray** ppLayerRefs, SHashObj** ppRefDbs,
                                          SHashObj** ppRefExtSources, int32_t* pNumOfColRefs,
                                          SRefColInfo** ppColRefCols, int32_t* pNumOfTagRefs,
                                          SRefColInfo** ppTagRefCols) {
  int32_t   code = TSDB_CODE_SUCCESS;
  SHashObj* pDedup = NULL;
  SHashObj* pMergedContent = NULL;
  SHashObj* pColRefIndex = NULL;
  SHashObj* pTagRefIndex = NULL;
  // The task builds its first layer once, starting with empty result arrays.
  int32_t   colRefCapacity = 0;
  int32_t   tagRefCapacity = 0;

  if (NULL == pSubTablesList || taosArrayGetSize(pSubTablesList) <= 0) {
    return TSDB_CODE_SUCCESS;
  }

  pDedup = taosHashInit(32, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), false, HASH_NO_LOCK);
  if (NULL == pDedup) {
    CTG_ERR_RET(terrno);
  }

  // Merge results depend only on the ref pattern, so one representative per
  // shared content block is enough. NULL (hash failure) just disables the
  // skip; merging the same pattern twice is idempotent.
  pMergedContent = taosHashInit(32, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT), false, HASH_NO_LOCK);
  pColRefIndex = taosHashInit(64, taosGetDefaultHashFunction(TSDB_DATA_TYPE_SMALLINT), false, HASH_NO_LOCK);
  pTagRefIndex = taosHashInit(16, taosGetDefaultHashFunction(TSDB_DATA_TYPE_SMALLINT), false, HASH_NO_LOCK);
  if (NULL == pColRefIndex || NULL == pTagRefIndex) {
    CTG_ERR_JRET(terrno);
  }

  int32_t rspNum = taosArrayGetSize(pSubTablesList);
  for (int32_t i = 0; i < rspNum; ++i) {
    SVSubTablesRsp* pRsp = taosArrayGet(pSubTablesList, i);
    if (NULL == pRsp || NULL == pRsp->pTables) {
      continue;
    }

    int32_t tableNum = taosArrayGetSize(pRsp->pTables);
    for (int32_t j = 0; j < tableNum; ++j) {
      SVCTableRefCols** ppTb = taosArrayGet(pRsp->pTables, j);
      if (NULL == ppTb || NULL == *ppTb) {
        continue;
      }

      SVCTableRefCols* pTb = *ppTb;

      // Children with identical ref patterns share one content block; merging
      // one representative per block has the same effect as merging them all.
      if (NULL != pMergedContent && NULL != pTb->pContent) {
        if (NULL != taosHashGet(pMergedContent, &pTb->pContent, sizeof(pTb->pContent))) {
          continue;
        }
        taosHashPut(pMergedContent, &pTb->pContent, sizeof(pTb->pContent), &pTb->pContent, sizeof(pTb->pContent));
      }

      SRefColInfo refInfo;
      for (int32_t k = 0; k < pTb->numOfColRefs; ++k) {
        SRefColEntry* pEntry = vctColRefAt(pTb, k);
        CTG_ERR_JRET(ctgAddVStbLayerRef(ppLayerRefs, pEntry->colId, vctRefStr(pTb, pEntry->dbOff),
                                        vctRefStr(pTb, pEntry->tbOff), vctRefStr(pTb, pEntry->colOff),
                                        vctRefStr(pTb, pEntry->srcOff), vctRefStr(pTb, pEntry->schemaOff), pDedup,
                                        ppRefDbs, ppRefExtSources, false, -1));
        if (pNumOfColRefs && ppColRefCols) {
          // expand and merge through the colId-keyed array: the append helper
          // also OR-merges hasFilterCond on a colId hit, which must happen
          // even when the column already has a representative entry
          vctRefColToInfo(pTb, pEntry, &refInfo);
          CTG_ERR_JRET(ctgAppendUniqueRefColInfo(pNumOfColRefs, ppColRefCols, &refInfo, pColRefIndex,
                                                 &colRefCapacity));
        }
      }

      // Tag-ref also supports chained references: add to layer ref tracking for multi-hop resolution
      for (int32_t k = 0; k < pTb->numOfTagRefs; ++k) {
        SRefColEntry* pEntry = vctTagRefAt(pTb, k);
        CTG_ERR_JRET(ctgAddVStbLayerRef(ppLayerRefs, pEntry->colId, vctRefStr(pTb, pEntry->dbOff),
                                        vctRefStr(pTb, pEntry->tbOff), vctRefStr(pTb, pEntry->colOff),
                                        vctRefStr(pTb, pEntry->srcOff), vctRefStr(pTb, pEntry->schemaOff), pDedup,
                                        ppRefDbs, ppRefExtSources, true, -1));
      }

      // Extract and merge tag ref info across all children, keyed by colId.
      // Children may have different LIVE tag-ref sets for the same STB (e.g.
      // after ALTER VTABLE ... SET TAG converts one child's tag from a ref to
      // a literal, that child's numOfTagRefs shrinks while others keep the
      // full set) - the merge must not assume every child reports the same
      // count, or a tag column's ref can be silently dropped depending on
      // which child happens to be processed first.
      if (pTb->numOfTagRefs > 0 && pNumOfTagRefs && ppTagRefCols) {
        for (int32_t k = 0; k < pTb->numOfTagRefs; ++k) {
          SRefColEntry* pEntry = vctTagRefAt(pTb, k);

          int32_t existIdx = -1;
          for (int32_t m = 0; m < *pNumOfTagRefs; ++m) {
            if ((*ppTagRefCols)[m].colId == pEntry->colId) {
              existIdx = m;
              break;
            }
          }

          if (existIdx < 0) {
            vctRefColToInfo(pTb, pEntry, &refInfo);
            CTG_ERR_JRET(ctgAppendUniqueRefColInfo(pNumOfTagRefs, ppTagRefCols, &refInfo, pTagRefIndex,
                                                   &tagRefCapacity));
            continue;
          }

          // Tag column already has a representative ref: if it duplicates
          // another tag column's source and this child offers a different
          // source, replace it for diversity.
          SRefColInfo* pExisting = &(*ppTagRefCols)[existIdx];

          bool isDuplicate = false;
          for (int32_t m = 0; m < *pNumOfTagRefs; ++m) {
            if (m == existIdx) continue;
            SRefColInfo* pOther = &(*ppTagRefCols)[m];
            if (strcmp(pExisting->refDbName, pOther->refDbName) == 0 &&
                strcmp(pExisting->refTableName, pOther->refTableName) == 0 &&
                strcmp(pExisting->refColName, pOther->refColName) == 0) {
              isDuplicate = true;
              break;
            }
          }

          if (isDuplicate) {
            bool newIsDifferent = strcmp(pExisting->refDbName, vctRefStr(pTb, pEntry->dbOff)) != 0 ||
                                  strcmp(pExisting->refTableName, vctRefStr(pTb, pEntry->tbOff)) != 0 ||
                                  strcmp(pExisting->refColName, vctRefStr(pTb, pEntry->colOff)) != 0;
            if (newIsDifferent) {
              SRefColInfo newInfo;
              vctRefColToInfo(pTb, pEntry, &newInfo);
              memcpy(pExisting, &newInfo, sizeof(SRefColInfo));
            }
          }
        }
      }
    }
  }

_return:

  taosHashCleanup(pDedup);
  taosHashCleanup(pMergedContent);
  taosHashCleanup(pColRefIndex);
  taosHashCleanup(pTagRefIndex);
  CTG_RET(code);
}

#if defined(BUILD_TEST)
// White-box test hooks: expose the otherwise-static tag-ref merge/resolve
// functions so ctgVStbTagRefReproTest.cpp can drive them directly without a
// live catalog/cluster. Regression coverage for TD-7050063599.
int32_t ctgdTestBuildVStbFirstLayerRefs(SArray* pSubTablesList, SArray** ppLayerRefs, SHashObj** ppRefDbs,
                                        SHashObj** ppRefExtSources, int32_t* pNumOfColRefs,
                                        SRefColInfo** ppColRefCols, int32_t* pNumOfTagRefs,
                                        SRefColInfo** ppTagRefCols) {
  return ctgBuildVStbFirstLayerRefs(pSubTablesList, ppLayerRefs, ppRefDbs, ppRefExtSources, pNumOfColRefs,
                                     ppColRefCols, pNumOfTagRefs, ppTagRefCols);
}

int32_t ctgdTestSetResolvedVStbTagRef(int32_t numOfTagRefs, SRefColInfo* pTagRefCols, col_id_t rootColId,
                                      const char* pDbName, const char* pTbName, const char* pColName,
                                      const char* pSourceName) {
  return ctgSetResolvedVStbTagRef(numOfTagRefs, pTagRefCols, rootColId, pDbName, pTbName, pColName, pSourceName, NULL);
}
#endif

static int32_t ctgBuildVTableFirstLayerRefs(const STableMeta* pMeta, SArray** ppLayerRefs, SHashObj** ppRefDbs,
                                            SHashObj** ppRefExtSources, int32_t* pNumOfColRefs,
                                            SRefColInfo** ppColRefCols, SColRef** ppResolvedColRefs,
                                            int32_t* pNumOfTagRefs,
                                            SRefColInfo** ppTagRefCols) {
  int32_t   code = TSDB_CODE_SUCCESS;
  SHashObj* pDedup = NULL;

  if (NULL == pMeta || !hasColRef(pMeta->tableType)) {
    return TSDB_CODE_SUCCESS;
  }

  bool hasColRefs = (NULL != pMeta->colRef && pMeta->numOfColRefs > 0);
  bool hasTagRefs = (NULL != pMeta->tagRef && pMeta->numOfTagRefs > 0);
  if (!hasColRefs && !hasTagRefs) {
    return TSDB_CODE_SUCCESS;
  }

  if (hasColRefs) {
    CTG_ERR_RET(ctgInitResolvedVStbColRefs(pMeta, pNumOfColRefs, ppColRefCols));
    *ppResolvedColRefs = taosMemoryCalloc(*pNumOfColRefs, sizeof(SColRef));
    if (NULL == *ppResolvedColRefs) {
      CTG_ERR_RET(terrno);
    }
    for (int32_t i = 0; i < *pNumOfColRefs; ++i) {
      (*ppResolvedColRefs)[i].id = (*ppColRefCols)[i].colId;
    }
  }
  if (hasTagRefs && pNumOfTagRefs && ppTagRefCols) {
    CTG_ERR_RET(ctgInitResolvedVStbTagRefs(pMeta, pNumOfTagRefs, ppTagRefCols));
  }

  pDedup = taosHashInit(32, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), false, HASH_NO_LOCK);
  if (NULL == pDedup) {
    CTG_ERR_RET(terrno);
  }

  if (hasColRefs) {
    for (int32_t i = 0; i < pMeta->numOfColRefs; ++i) {
      SColRef* pColRef = &pMeta->colRef[i];
      if (!pColRef->hasRef) {
        continue;
      }

      CTG_ERR_JRET(ctgAddVStbLayerRef(ppLayerRefs, pColRef->id, pColRef->refDbName, pColRef->refTableName,
                                      pColRef->refColName, pColRef->refSourceName, pColRef->refSchemaName, pDedup,
                                      ppRefDbs, ppRefExtSources, false, -1));
      if ('\0' != pColRef->refSourceName[0]) {
        CTG_ERR_JRET(ctgSetResolvedVStbColRef(*pNumOfColRefs, *ppColRefCols, pColRef->id, pColRef->refDbName,
                                              pColRef->refTableName, pColRef->refColName,
                                              pColRef->refSourceName, pColRef->refSchemaName));
        ctgSetResolvedReferenceBinding(&(*ppColRefCols)[i], pMeta, pColRef->id);
      }
    }
  }

  if (hasTagRefs) {
    for (int32_t i = 0; i < pMeta->numOfTagRefs; ++i) {
      SColRef* pTagRef = &pMeta->tagRef[i];
      if (!pTagRef->hasRef) {
        continue;
      }

      CTG_ERR_JRET(ctgAddVStbLayerRef(ppLayerRefs, pTagRef->id, pTagRef->refDbName, pTagRef->refTableName,
                                      pTagRef->refColName, pTagRef->refSourceName, pTagRef->refSchemaName, pDedup,
                                      ppRefDbs, ppRefExtSources, true, -1));
      if ('\0' != pTagRef->refSourceName[0]) {
        CTG_ERR_JRET(ctgSetResolvedVStbTagRef(*pNumOfTagRefs, *ppTagRefCols, pTagRef->id, pTagRef->refDbName,
                                              pTagRef->refTableName, pTagRef->refColName,
                                              pTagRef->refSourceName, pTagRef->refSchemaName));
      }
    }
  }

_return:

  taosHashCleanup(pDedup);
  CTG_RET(code);
}

/*
 * Build one layer's batch table-meta request list from deduplicated refs.
 * acctId is used to rebuild full db names for catalog requests.
 * pLayerRefs is SArray<SCtgVStbLayerRef> for the current layer.
 * ppReqs receives SArray<STablesReq> grouped by db and deduplicated by table.
 * Return success on success, otherwise an error code.
 */
static int32_t ctgBuildVStbLayerReqs(int32_t acctId, SArray* pLayerRefs, SArray** ppReqs) {
  int32_t   code = TSDB_CODE_SUCCESS;
  SHashObj* pDbIdxHash = NULL;
  SHashObj* pTableHash = NULL;

  if (NULL == pLayerRefs || taosArrayGetSize(pLayerRefs) <= 0) {
    return TSDB_CODE_SUCCESS;
  }

  *ppReqs = taosArrayInit(4, sizeof(STablesReq));
  if (NULL == *ppReqs) {
    CTG_ERR_RET(terrno);
  }

  pDbIdxHash = taosHashInit(8, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), false, HASH_NO_LOCK);
  if (NULL == pDbIdxHash) {
    CTG_ERR_JRET(terrno);
  }

  pTableHash = taosHashInit(32, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), false, HASH_NO_LOCK);
  if (NULL == pTableHash) {
    CTG_ERR_JRET(terrno);
  }

  int32_t refNum = taosArrayGetSize(pLayerRefs);
  for (int32_t i = 0; i < refNum; ++i) {
    SCtgVStbLayerRef* pRef = taosArrayGet(pLayerRefs, i);
    char              dbFName[TSDB_DB_FNAME_LEN] = {0};
    char              tbFName[TSDB_TABLE_FNAME_LEN] = {0};
    int32_t           dbIdx = -1;
    int32_t*          pDbIdx = NULL;
    uint8_t           exists = 1;
    SName             tbName = {0};

    if (NULL == pRef) {
      continue;
    }

    CTG_ERR_JRET(ctgBuildVStbRefDbFName(acctId, pRef->dbName, dbFName));
    tsnprintf(tbFName, sizeof(tbFName), "%s.%s", dbFName, pRef->tbName);
    if (NULL != taosHashGet(pTableHash, tbFName, strlen(tbFName) + 1)) {
      continue;
    }

    pDbIdx = taosHashGet(pDbIdxHash, dbFName, strlen(dbFName) + 1);
    if (NULL == pDbIdx) {
      STablesReq req = {0};

      tstrncpy(req.dbFName, dbFName, sizeof(req.dbFName));
      req.pTables = taosArrayInit(4, sizeof(SName));
      if (NULL == req.pTables) {
        CTG_ERR_JRET(terrno);
      }

      if (NULL == taosArrayPush(*ppReqs, &req)) {
        taosArrayDestroy(req.pTables);
        CTG_ERR_JRET(terrno);
      }

      dbIdx = taosArrayGetSize(*ppReqs) - 1;
      CTG_ERR_JRET(taosHashPut(pDbIdxHash, dbFName, strlen(dbFName) + 1, &dbIdx, sizeof(dbIdx)));
    } else {
      dbIdx = *pDbIdx;
    }

    STablesReq* pReq = taosArrayGet(*ppReqs, dbIdx);
    if (NULL == pReq) {
      CTG_ERR_JRET(TSDB_CODE_CTG_INTERNAL_ERROR);
    }

    CTG_ERR_JRET(tNameFromString(&tbName, tbFName, T_NAME_ACCT | T_NAME_DB | T_NAME_TABLE));
    if (NULL == taosArrayPush(pReq->pTables, &tbName)) {
      CTG_ERR_JRET(terrno);
    }

    CTG_ERR_JRET(taosHashPut(pTableHash, tbFName, strlen(tbFName) + 1, &exists, sizeof(exists)));
  }

_return:

  taosHashCleanup(pDbIdxHash);
  taosHashCleanup(pTableHash);
  if (code) {
    ctgDestroyVStbLayerReqs(*ppReqs);
    *ppReqs = NULL;
  }

  CTG_RET(code);
}

/*
 * Find the next-hop column ref for a referenced virtual table column.
 * pMeta is the fetched table meta of the current layer table.
 * pColName is the referenced column name from the previous hop.
 * ppColRef receives the matching SColRef in pMeta->colRef.
 * Return success on success, otherwise an error code.
 */
static int32_t ctgFindVStbColRef(STableMeta* pMeta, const char* pColName, SColRef** ppColRef) {
  col_id_t colId = 0;
  bool     found = false;

  if (NULL == pMeta || NULL == ppColRef || NULL == pColName || NULL == pMeta->schema) {
    CTG_ERR_RET(TSDB_CODE_REF_NOT_EXIST);
  }

  *ppColRef = NULL;

  for (int32_t i = 0; i < pMeta->tableInfo.numOfColumns; ++i) {
    if (0 == strcmp(pMeta->schema[i].name, pColName)) {
      colId = pMeta->schema[i].colId;
      found = true;
      break;
    }
  }

  if (!found) {
    CTG_ERR_RET(TSDB_CODE_REF_NOT_EXIST);
  }

  if (NULL == pMeta->colRef || pMeta->numOfColRefs <= 0) {
    return TSDB_CODE_SUCCESS;
  }

  for (int32_t i = 0; i < pMeta->numOfColRefs; ++i) {
    if (pMeta->colRef[i].hasRef && pMeta->colRef[i].id == colId) {
      *ppColRef = &pMeta->colRef[i];
      return TSDB_CODE_SUCCESS;
    }
  }

  return TSDB_CODE_SUCCESS;
}

/*
 * Find the next-hop tag ref for a referenced virtual table tag.
 * pMeta is the fetched table meta of the current layer table.
 * pColName is the referenced tag name from the previous hop.
 * ppTagRef receives the matching SColRef in pMeta->tagRef.
 * Return success on success, otherwise an error code.
 */
static int32_t ctgFindVStbTagRef(STableMeta* pMeta, const char* pColName, SColRef** ppTagRef) {
  col_id_t colId = 0;
  bool     found = false;

  if (NULL == pMeta || NULL == ppTagRef || NULL == pColName || NULL == pMeta->schema) {
    CTG_ERR_RET(TSDB_CODE_REF_NOT_EXIST);
  }

  *ppTagRef = NULL;

  int32_t numOfColumns = pMeta->tableInfo.numOfColumns;
  int32_t numOfTags = pMeta->tableInfo.numOfTags;
  for (int32_t i = numOfColumns; i < numOfColumns + numOfTags; ++i) {
    if (0 == strcmp(pMeta->schema[i].name, pColName)) {
      colId = pMeta->schema[i].colId;
      found = true;
      break;
    }
  }

  if (!found) {
    CTG_ERR_RET(TSDB_CODE_REF_NOT_EXIST);
  }

  if (NULL == pMeta->tagRef || pMeta->numOfTagRefs <= 0) {
    return TSDB_CODE_SUCCESS;
  }

  for (int32_t i = 0; i < pMeta->numOfTagRefs; ++i) {
    if (pMeta->tagRef[i].hasRef && pMeta->tagRef[i].id == colId) {
      *ppTagRef = &pMeta->tagRef[i];
      return TSDB_CODE_SUCCESS;
    }
  }

  return TSDB_CODE_SUCCESS;
}

/*
 * Add one referenced db into the deduplicated result set.
 * ppRefDbs owns a hash keyed by db name with a dummy byte value.
 * pDbName is the short db name written into SVStbRefDbsRsp.
 * Return success on success, otherwise an error code.
 */
static int32_t ctgCollectVStbFinalDb(SHashObj** ppRefDbs, const char* pDbName) {
  uint8_t exists = 1;

  if (NULL == *ppRefDbs) {
    *ppRefDbs = taosHashInit(8, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), false, HASH_NO_LOCK);
    if (NULL == *ppRefDbs) {
      CTG_ERR_RET(terrno);
    }
  }

  if (NULL == taosHashGet(*ppRefDbs, pDbName, strlen(pDbName) + 1)) {
    CTG_ERR_RET(taosHashPut(*ppRefDbs, pDbName, strlen(pDbName) + 1, &exists, sizeof(exists)));
  }

  return TSDB_CODE_SUCCESS;
}

static int32_t ctgCollectVStbFinalExtSource(SHashObj** ppRefExtSources, const char* pSourceName) {
  uint8_t exists = 1;

  if (NULL == pSourceName || '\0' == pSourceName[0]) {
    return TSDB_CODE_SUCCESS;
  }

  if (NULL == *ppRefExtSources) {
    *ppRefExtSources = taosHashInit(4, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), false, HASH_NO_LOCK);
    if (NULL == *ppRefExtSources) {
      CTG_ERR_RET(terrno);
    }
  }

  if (NULL == taosHashGet(*ppRefExtSources, pSourceName, strlen(pSourceName) + 1)) {
    CTG_ERR_RET(taosHashPut(*ppRefExtSources, pSourceName, strlen(pSourceName) + 1, &exists, sizeof(exists)));
  }

  return TSDB_CODE_SUCCESS;
}

static bool ctgDeferMissingVStbSource(const SCtgJob* job, int32_t code) {
  return job->deferMissingVtableSources &&
         (code == TSDB_CODE_PAR_TABLE_NOT_EXIST || code == TSDB_CODE_MND_DB_NOT_EXIST);
}

/*
 * Resolve one layer of referenced tables into either referenced dbs or next-hop refs.
 * pCtx holds the root precision and the first incompatible data reference.
 * pLayerRefs/pLayerReqs describe the current layer input, and pMetaRes is the batch-meta rsp.
 * ppFinalDbs accumulates all referenced dbs, while ppNextLayerRefs receives next-hop refs.
 * Return success on success, otherwise an error code.
 */
static int32_t ctgBuildVStbNextLayerReqs(SCtgJob* pJob, SCtgVStbRefDbsCtx* pCtx,
                                         SArray* pLayerRefs, SArray* pLayerReqs,
                                         SArray* pMetaRes,
                                         SHashObj** ppFinalDbs, SHashObj** ppFinalExtSources, int32_t numOfColRefs,
                                         SRefColInfo* pColRefCols, SColRef* pResolvedColRefs,
                                         int32_t numOfTagRefs, SRefColInfo* pTagRefCols, SArray** ppNextLayerRefs) {
  int32_t   code = TSDB_CODE_SUCCESS;
  SHashObj* pMetaHash = NULL;
  SHashObj* pNextDedup = NULL;
  int32_t   resIdx = 0;

  if (NULL == pLayerRefs || NULL == pLayerReqs || NULL == pMetaRes) {
    CTG_ERR_RET(TSDB_CODE_CTG_INTERNAL_ERROR);
  }

  pMetaHash = taosHashInit(32, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), false, HASH_NO_LOCK);
  if (NULL == pMetaHash) {
    CTG_ERR_RET(terrno);
  }

  pNextDedup = taosHashInit(32, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), false, HASH_NO_LOCK);
  if (NULL == pNextDedup) {
    CTG_ERR_JRET(terrno);
  }

  int32_t reqDbNum = taosArrayGetSize(pLayerReqs);
  for (int32_t i = 0; i < reqDbNum; ++i) {
    STablesReq* pReq = taosArrayGet(pLayerReqs, i);
    if (NULL == pReq) {
      CTG_ERR_JRET(TSDB_CODE_CTG_INTERNAL_ERROR);
    }

    int32_t tbNum = taosArrayGetSize(pReq->pTables);
    for (int32_t j = 0; j < tbNum; ++j, ++resIdx) {
      SName*    pTbName = taosArrayGet(pReq->pTables, j);
      SMetaRes* pRes = taosArrayGet(pMetaRes, resIdx);
      char      tbKey[TSDB_DB_NAME_LEN + TSDB_TABLE_NAME_LEN + 2] = {0};
      STableMeta* pMeta = NULL;

      if (NULL == pTbName || NULL == pRes) {
        CTG_ERR_JRET(TSDB_CODE_CTG_INTERNAL_ERROR);
      }

      if (pRes->code == TSDB_CODE_SUCCESS) {
        pMeta = (STableMeta*)pRes->pRes;
        if (NULL == pMeta) CTG_ERR_JRET(TSDB_CODE_REF_NOT_EXIST);
        CTG_ERR_JRET(ctgSetReferenceRouting(pJob, pTbName, pMeta));
      } else if (!ctgDeferMissingVStbSource(pJob, pRes->code)) {
        CTG_ERR_JRET(pRes->code);
      }
      // Keep a NULL entry for a missing local table. Its database is already in the routing set.
      tsnprintf(tbKey, sizeof(tbKey), "%s.%s", pTbName->dbname, pTbName->tname);
      CTG_ERR_JRET(taosHashPut(pMetaHash, tbKey, strlen(tbKey) + 1, &pMeta, POINTER_BYTES));
    }
  }

  int32_t refNum = taosArrayGetSize(pLayerRefs);
  for (int32_t i = 0; i < refNum; ++i) {
    SCtgVStbLayerRef* pRef = taosArrayGet(pLayerRefs, i);
    char              tbKey[TSDB_DB_NAME_LEN + TSDB_TABLE_NAME_LEN + 2] = {0};
    STableMeta**      ppMeta = NULL;

    if (NULL == pRef) {
      continue;
    }

    tsnprintf(tbKey, sizeof(tbKey), "%s.%s", pRef->dbName, pRef->tbName);
    ppMeta = taosHashGet(pMetaHash, tbKey, strlen(tbKey) + 1);
    if (NULL == ppMeta) {
      CTG_ERR_JRET(TSDB_CODE_CTG_INTERNAL_ERROR);
    }
    if (*ppMeta == NULL) continue;

    if (pRef->isTagRef) {
      // Tag-ref chain: look in tagRef array of the target table
      if (hasTagRef((*ppMeta)->tableType) && (*ppMeta)->tagRef && (*ppMeta)->numOfTagRefs > 0) {
        SColRef* pTagRef = NULL;

        CTG_ERR_JRET(ctgFindVStbTagRef(*ppMeta, pRef->colName, &pTagRef));
        if (NULL != pTagRef) {
          CTG_ERR_JRET(ctgAddVStbLayerRef(ppNextLayerRefs, pRef->rootColId, pTagRef->refDbName, pTagRef->refTableName,
                                          pTagRef->refColName, pTagRef->refSourceName, pTagRef->refSchemaName,
                                          pNextDedup, ppFinalDbs,
                                          ppFinalExtSources, true, -1));
          if ('\0' != pTagRef->refSourceName[0]) {
            CTG_ERR_JRET(ctgSetResolvedVStbTagRef(numOfTagRefs, pTagRefCols, pRef->rootColId, pTagRef->refDbName,
                                                  pTagRef->refTableName, pTagRef->refColName,
                                                  pTagRef->refSourceName, pTagRef->refSchemaName));
          }
        } else {
          CTG_ERR_JRET(ctgSetResolvedVStbTagRef(numOfTagRefs, pTagRefCols, pRef->rootColId, pRef->dbName,
                                                pRef->tbName, pRef->colName, NULL, pRef->refSchemaName));
        }
      } else {
        CTG_ERR_JRET(ctgSetResolvedVStbTagRef(numOfTagRefs, pTagRefCols, pRef->rootColId, pRef->dbName, pRef->tbName,
                                              pRef->colName, NULL, pRef->refSchemaName));
      }
    } else {
      int8_t src = (*ppMeta)->tableInfo.precision;
      int8_t dst = pCtx->refLayer == 1 ? pCtx->pMeta->tableInfo.precision
                                      : pRef->hostPrecision;
      SVtbRefPrecisionError* err = &pCtx->precisionError;
      if (!err->source[0] &&
          !isTimePrecisionCompatible(src, dst, TS_PRECISION_NO_LOSS)) {
        err->rootColId = pRef->rootColId;
        err->src = src;
        err->dst = dst;
        tsnprintf(err->source, sizeof(err->source), "%s.%s.%s", pRef->dbName,
                  pRef->tbName, pRef->colName);
      }
      if (hasColRef((*ppMeta)->tableType)) {
        SColRef* pColRef = NULL;

        CTG_ERR_JRET(ctgFindVStbColRef(*ppMeta, pRef->colName, &pColRef));
        if (NULL != pColRef) {
          CTG_ERR_JRET(ctgAddVStbLayerRef(ppNextLayerRefs, pRef->rootColId, pColRef->refDbName, pColRef->refTableName,
                                          pColRef->refColName, pColRef->refSourceName, pColRef->refSchemaName,
                                          pNextDedup, ppFinalDbs,
                                          ppFinalExtSources, false, src));
          if ('\0' != pColRef->refSourceName[0]) {
            CTG_ERR_JRET(ctgSetResolvedVStbColRef(numOfColRefs, pColRefCols, pRef->rootColId, pColRef->refDbName,
                                                  pColRef->refTableName, pColRef->refColName,
                                                  pColRef->refSourceName, pColRef->refSchemaName));
            CTG_ERR_JRET(
                ctgSetResolvedVStbLeafColRef(numOfColRefs, pColRefCols, pResolvedColRefs, pRef->rootColId, pColRef, *ppMeta));
          }
        } else {
          // An unbound virtual column resolves to NULL, not to another table scan.
          CTG_ERR_JRET(ctgSetResolvedVStbColRef(numOfColRefs, pColRefCols, pRef->rootColId, "", "", "", NULL, NULL));
        }
      } else {
        CTG_ERR_JRET(ctgSetResolvedVStbColRef(numOfColRefs, pColRefCols, pRef->rootColId, pRef->dbName, pRef->tbName,
                                              pRef->colName, NULL, pRef->refSchemaName));
      }
    }
  }

_return:

  taosHashCleanup(pMetaHash);
  taosHashCleanup(pNextDedup);
  if (code) {
    taosArrayDestroy(*ppNextLayerRefs);
    *ppNextLayerRefs = NULL;
  }

  CTG_RET(code);
}

/*
 * Build the final SVStbRefDbsRsp array from the deduplicated referenced-db hash.
 * pFinalDbs holds the short db names of all referenced tables seen across all layers.
 * ppResList receives SArray<SVStbRefDbsRsp> for parser-side consumption.
 * Return success on success, otherwise an error code.
 */
static int32_t ctgBuildVStbFinalRes(SHashObj* pFinalDbs, SHashObj* pFinalExtSources, SArray** ppResList,
                                    int32_t numOfColRefs, SRefColInfo* pColRefCols,
                                    SColRef** ppResolvedColRefs, int32_t numOfTagRefs,
                                    SRefColInfo* pTagRefCols) {
  int32_t        code = TSDB_CODE_SUCCESS;
  int32_t        dbNum = pFinalDbs ? taosHashGetSize(pFinalDbs) : 0;
  int32_t        extSrcNum = pFinalExtSources ? taosHashGetSize(pFinalExtSources) : 0;
  SVStbRefDbsRsp rsp = {0};
  void*          pIter = NULL;

  *ppResList = taosArrayInit(1, sizeof(SVStbRefDbsRsp));
  if (NULL == *ppResList) {
    CTG_ERR_RET(terrno);
  }

  rsp.pDbs = taosArrayInit(TMAX(dbNum, 1), POINTER_BYTES);
  if (NULL == rsp.pDbs) {
    CTG_ERR_JRET(terrno);
  }

  while (pFinalDbs && NULL != (pIter = taosHashIterate(pFinalDbs, pIter))) {
    size_t keyLen = 0;
    char*  pKey = taosHashGetKey(pIter, &keyLen);
    char*  pDb = taosMemoryMalloc(keyLen);
    if (NULL == pDb) {
      CTG_ERR_JRET(terrno);
    }

    TAOS_MEMCPY(pDb, pKey, keyLen);
    if (NULL == taosArrayPush(rsp.pDbs, &pDb)) {
      taosMemoryFree(pDb);
      CTG_ERR_JRET(terrno);
    }
  }

  rsp.pExtSources = taosArrayInit(TMAX(extSrcNum, 1), POINTER_BYTES);
  if (NULL == rsp.pExtSources) {
    CTG_ERR_JRET(terrno);
  }

  pIter = NULL;
  while (pFinalExtSources && NULL != (pIter = taosHashIterate(pFinalExtSources, pIter))) {
    size_t keyLen = 0;
    char*  pKey = taosHashGetKey(pIter, &keyLen);
    char*  pSource = taosMemoryMalloc(keyLen);
    if (NULL == pSource) {
      CTG_ERR_JRET(terrno);
    }

    TAOS_MEMCPY(pSource, pKey, keyLen);
    if (NULL == taosArrayPush(rsp.pExtSources, &pSource)) {
      taosMemoryFree(pSource);
      CTG_ERR_JRET(terrno);
    }
  }
  if (numOfColRefs > 0 && pColRefCols) {
    rsp.numOfColRefs = numOfColRefs;
    rsp.pColRefCols = taosMemoryCalloc(numOfColRefs, sizeof(SRefColInfo));
    if (NULL == rsp.pColRefCols) {
      CTG_ERR_JRET(terrno);
    }
    memcpy(rsp.pColRefCols, pColRefCols, numOfColRefs * sizeof(SRefColInfo));
  }

  // Attach tag ref info (ownership transferred to rsp)
  if (numOfTagRefs > 0 && pTagRefCols) {
    rsp.numOfTagRefs = numOfTagRefs;
    rsp.pTagRefCols = taosMemoryCalloc(numOfTagRefs, sizeof(SRefColInfo));
    if (NULL == rsp.pTagRefCols) {
      CTG_ERR_JRET(terrno);
    }
    memcpy(rsp.pTagRefCols, pTagRefCols, numOfTagRefs * sizeof(SRefColInfo));
  }

  if (NULL != ppResolvedColRefs) {
    rsp.pResolvedColRefs = *ppResolvedColRefs;
    *ppResolvedColRefs = NULL;
  }

  if (NULL == taosArrayPush(*ppResList, &rsp)) {
    CTG_ERR_JRET(terrno);
  }

  return TSDB_CODE_SUCCESS;

_return:

  tDestroySVStbRefDbsRsp(&rsp);
  taosArrayDestroy(*ppResList);
  *ppResList = NULL;
  CTG_RET(code);
}

/*
 * Launch a batch meta subtask for the current resolving layer of a virtual super table.
 * pTask owns SCtgVStbRefDbsCtx, whose pLayerRefs is the current layer input.
 * The helper rebuilds pLayerReqs and dispatches CTG_TASK_GET_TB_META_BATCH.
 * Return success on success, otherwise an error code.
 */
static int32_t ctgLaunchVStbLayerMetaTask(SCtgTaskReq* pReq) {
  SCtgTask*          pTask = pReq ? pReq->pTask : NULL;
  SCtgVStbRefDbsCtx* pCtx = pTask ? (SCtgVStbRefDbsCtx*)pTask->taskCtx : NULL;
  if (NULL == pTask || NULL == pCtx) {
    CTG_ERR_RET(TSDB_CODE_CTG_INTERNAL_ERROR);
  }

  ctgDestroyVStbLayerReqs(pCtx->pLayerReqs);
  pCtx->pLayerReqs = NULL;

  CTG_ERR_RET(ctgBuildVStbLayerReqs(pCtx->pNames->acctId, pCtx->pLayerRefs, &pCtx->pLayerReqs));
  if (NULL == pCtx->pLayerReqs || taosArrayGetSize(pCtx->pLayerReqs) <= 0) {
    return TSDB_CODE_SUCCESS;
  }

  CTG_ERR_RET(ctgLaunchSubTask(pReq, CTG_TASK_GET_TB_META_BATCH, ctgGetVStbRefDbsCb, pCtx->pLayerReqs));

  return TSDB_CODE_SUCCESS;
}

/*
 * Finalize a virtual super table ref-db task after all layers are resolved.
 * pTask owns the ctx whose pFinalDbs has already accumulated all referenced-table dbs.
 * The helper builds SArray<SVStbRefDbsRsp>, swaps it into pTask->res, and ends the task.
 * Return success on success, otherwise an error code.
 */
static int32_t ctgFinalizeVStbRefDbsTask(SCtgTask* pTask) {
  int32_t            code = TSDB_CODE_SUCCESS;
  int32_t            newCode = TSDB_CODE_SUCCESS;
  SCtgVStbRefDbsCtx* pCtx = (SCtgVStbRefDbsCtx*)pTask->taskCtx;

  if (pCtx->pResList) {
    taosArrayDestroyEx(pCtx->pResList, tDestroySVStbRefDbsRsp);
    pCtx->pResList = NULL;
  }

  code = ctgBuildVStbFinalRes(pCtx->pFinalDbs, pCtx->pFinalExtSources, &pCtx->pResList, pCtx->numOfColRefs,
                              pCtx->pColRefCols, &pCtx->pResolvedColRefs, pCtx->numOfTagRefs,
                              pCtx->pTagRefCols);
  if (TSDB_CODE_SUCCESS == code) {
    SVStbRefDbsRsp* rsp = taosArrayGet(pCtx->pResList, 0);
    rsp->precisionError = pCtx->precisionError;
    TSWAP(pTask->res, pCtx->pResList);
  }

  newCode = ctgHandleTaskEnd(pTask, code);
  if (TSDB_CODE_SUCCESS == code && TSDB_CODE_SUCCESS != newCode) {
    code = newCode;
  }

  return code;
}

void ctgIsTaskDone(SCtgJob* pJob, CTG_TASK_TYPE type, bool* done) {
  SCtgTask* pTask = NULL;

  *done = true;

  CTG_LOCK(CTG_READ, &pJob->taskLock);

  int32_t taskNum = taosArrayGetSize(pJob->pTasks);
  for (int32_t i = 0; i < taskNum; ++i) {
    pTask = taosArrayGet(pJob->pTasks, i);
    if (type != pTask->type) {
      continue;
    }

    if (pTask->status != CTG_TASK_DONE) {
      *done = false;
      break;
    }
  }

  CTG_UNLOCK(CTG_READ, &pJob->taskLock);
}

int32_t ctgInitGetTbMetaTask(SCtgJob* pJob, int32_t taskIdx, void* param) {
  SCtgTbMetaParam* pParam = (SCtgTbMetaParam*)param;
  SName*           name = pParam->pName;
  SCtgTask         task = {0};

  task.type = CTG_TASK_GET_TB_META;
  task.taskId = taskIdx;
  task.pJob = pJob;

  task.taskCtx = taosMemoryCalloc(1, sizeof(SCtgTbMetaCtx));
  if (NULL == task.taskCtx) {
    CTG_ERR_RET(terrno);
  }

  SCtgTbMetaCtx* ctx = task.taskCtx;
  ctx->pName = taosMemoryMalloc(sizeof(*name));
  if (NULL == ctx->pName) {
    taosMemoryFree(task.taskCtx);
    CTG_ERR_RET(terrno);
  }

  TAOS_MEMCPY(ctx->pName, name, sizeof(*name));
  ctx->flag = pParam->flag | CTG_FLAG_UNKNOWN_STB;

  if (NULL == taosArrayPush(pJob->pTasks, &task)) {
    ctgFreeTask(&task, true);
    CTG_ERR_RET(terrno);
  }

  qDebug("QID:0x%" PRIx64 ", job:0x%" PRIx64 ", the %dth task type %s initialized, tbName:%s", pJob->queryId,
         pJob->refId, taskIdx, ctgTaskTypeStr(task.type), name->tname);

  return TSDB_CODE_SUCCESS;
}

int32_t ctgInitGetTbMetasTask(SCtgJob* pJob, int32_t taskIdx, void* param) {
  SCtgTask task = {0};
  int32_t  tbNum = ctgGetTablesReqNum((SArray*)param);

  task.type = CTG_TASK_GET_TB_META_BATCH;
  task.taskId = taskIdx;
  task.pJob = pJob;

  task.taskCtx = taosMemoryCalloc(1, sizeof(SCtgTbMetasCtx));
  if (NULL == task.taskCtx) {
    CTG_ERR_RET(terrno);
  }

  SCtgTbMetasCtx* ctx = task.taskCtx;
  ctx->pNames = param;
  ctx->pResList = taosArrayInit(TMAX(tbNum, 1), sizeof(SMetaRes));
  if (NULL == ctx->pResList) {
    qError("QID:0x%" PRIx64 ", taosArrayInit %d SMetaRes %d failed", pJob->queryId, tbNum,
           (int32_t)sizeof(SMetaRes));
    ctgFreeTask(&task, true);
    CTG_ERR_RET(terrno);
  }

  if (NULL == taosArrayPush(pJob->pTasks, &task)) {
    ctgFreeTask(&task, true);
    CTG_ERR_RET(terrno);
  }

  qDebug("QID:0x%" PRIx64 ", job:0x%" PRIx64 ", the %dth task type %s initialized, dbNum:%lu, tbNum:%d", pJob->queryId,
         pJob->refId, taskIdx, ctgTaskTypeStr(task.type), taosArrayGetSize(ctx->pNames), tbNum);

  return TSDB_CODE_SUCCESS;
}

int32_t ctgInitGetDbVgTask(SCtgJob* pJob, int32_t taskIdx, void* param) {
  char*    dbFName = (char*)param;
  SCtgTask task = {0};

  task.type = CTG_TASK_GET_DB_VGROUP;
  task.taskId = taskIdx;
  task.pJob = pJob;

  task.taskCtx = taosMemoryCalloc(1, sizeof(SCtgDbVgCtx));
  if (NULL == task.taskCtx) {
    CTG_ERR_RET(terrno);
  }

  SCtgDbVgCtx* ctx = task.taskCtx;

  TAOS_MEMCPY(ctx->dbFName, dbFName, sizeof(ctx->dbFName));

  if (NULL == taosArrayPush(pJob->pTasks, &task)) {
    ctgFreeTask(&task, true);
    CTG_ERR_RET(terrno);
  }

  qDebug("QID:0x%" PRIx64 ", job:0x%" PRIx64 ", the %dth task type %s initialized, db:%s", pJob->queryId, pJob->refId,
         taskIdx, ctgTaskTypeStr(task.type), dbFName);

  return TSDB_CODE_SUCCESS;
}

int32_t ctgInitGetDbCfgTask(SCtgJob* pJob, int32_t taskIdx, void* param) {
  char*    dbFName = (char*)param;
  SCtgTask task = {0};

  task.type = CTG_TASK_GET_DB_CFG;
  task.taskId = taskIdx;
  task.pJob = pJob;

  task.taskCtx = taosMemoryCalloc(1, sizeof(SCtgDbCfgCtx));
  if (NULL == task.taskCtx) {
    CTG_ERR_RET(terrno);
  }

  SCtgDbCfgCtx* ctx = task.taskCtx;

  TAOS_MEMCPY(ctx->dbFName, dbFName, sizeof(ctx->dbFName));

  if (NULL == taosArrayPush(pJob->pTasks, &task)) {
    ctgFreeTask(&task, true);
    CTG_ERR_RET(terrno);
  }

  qDebug("QID:0x%" PRIx64 ", job:0x%" PRIx64 ", the %dth task type %s initialized, db:%s", pJob->queryId, pJob->refId,
         taskIdx, ctgTaskTypeStr(task.type), dbFName);

  return TSDB_CODE_SUCCESS;
}

int32_t ctgInitGetDbInfoTask(SCtgJob* pJob, int32_t taskIdx, void* param) {
  char*    dbFName = (char*)param;
  SCtgTask task = {0};

  task.type = CTG_TASK_GET_DB_INFO;
  task.taskId = taskIdx;
  task.pJob = pJob;

  task.taskCtx = taosMemoryCalloc(1, sizeof(SCtgDbInfoCtx));
  if (NULL == task.taskCtx) {
    CTG_ERR_RET(terrno);
  }

  SCtgDbInfoCtx* ctx = task.taskCtx;

  TAOS_MEMCPY(ctx->dbFName, dbFName, sizeof(ctx->dbFName));

  if (NULL == taosArrayPush(pJob->pTasks, &task)) {
    ctgFreeTask(&task, true);
    CTG_ERR_RET(terrno);
  }

  qDebug("QID:0x%" PRIx64 ", job:0x%" PRIx64 ", the %dth task type %s initialized, db:%s", pJob->queryId, pJob->refId,
         taskIdx, ctgTaskTypeStr(task.type), dbFName);

  return TSDB_CODE_SUCCESS;
}

int32_t ctgInitGetTbHashTask(SCtgJob* pJob, int32_t taskIdx, void* param) {
  SName*   name = (SName*)param;
  SCtgTask task = {0};

  task.type = CTG_TASK_GET_TB_HASH;
  task.taskId = taskIdx;
  task.pJob = pJob;

  task.taskCtx = taosMemoryCalloc(1, sizeof(SCtgTbHashCtx));
  if (NULL == task.taskCtx) {
    CTG_ERR_RET(terrno);
  }

  SCtgTbHashCtx* ctx = task.taskCtx;
  ctx->pName = taosMemoryMalloc(sizeof(*name));
  if (NULL == ctx->pName) {
    taosMemoryFree(task.taskCtx);
    CTG_ERR_RET(terrno);
  }

  TAOS_MEMCPY(ctx->pName, name, sizeof(*name));
  (void)tNameGetFullDbName(ctx->pName, ctx->dbFName);

  if (NULL == taosArrayPush(pJob->pTasks, &task)) {
    ctgFreeTask(&task, true);
    CTG_ERR_RET(terrno);
  }

  qDebug("QID:0x%" PRIx64 ", job:0x%" PRIx64 ", the %dth task type %s initialized, tableName:%s", pJob->queryId,
         pJob->refId, taskIdx, ctgTaskTypeStr(task.type), name->tname);

  return TSDB_CODE_SUCCESS;
}

int32_t ctgInitGetTbHashsTask(SCtgJob* pJob, int32_t taskIdx, void* param) {
  SCtgTask task = {0};

  task.type = CTG_TASK_GET_TB_HASH_BATCH;
  task.taskId = taskIdx;
  task.pJob = pJob;

  task.taskCtx = taosMemoryCalloc(1, sizeof(SCtgTbHashsCtx));
  if (NULL == task.taskCtx) {
    CTG_ERR_RET(terrno);
  }

  SCtgTbHashsCtx* ctx = task.taskCtx;
  ctx->pNames = param;
  ctx->pResList = taosArrayInit(pJob->tbHashNum, sizeof(SMetaRes));
  if (NULL == ctx->pResList) {
    qError("QID:0x%" PRIx64 ", taosArrayInit %d SMetaRes %d failed", pJob->queryId, pJob->tbHashNum,
           (int32_t)sizeof(SMetaRes));
    ctgFreeTask(&task, true);
    CTG_ERR_RET(terrno);
  }

  if (NULL == taosArrayPush(pJob->pTasks, &task)) {
    ctgFreeTask(&task, true);
    CTG_ERR_RET(terrno);
  }

  qDebug("QID:0x%" PRIx64 ", job:0x%" PRIx64 ", the %dth task type %s initialized, dbNum:%lu, tbNum:%d", pJob->queryId,
         pJob->refId, taskIdx, ctgTaskTypeStr(task.type), taosArrayGetSize(ctx->pNames), pJob->tbHashNum);

  return TSDB_CODE_SUCCESS;
}

int32_t ctgInitGetQnodeTask(SCtgJob* pJob, int32_t taskIdx, void* param) {
  SCtgTask task = {0};

  task.type = CTG_TASK_GET_QNODE;
  task.taskId = taskIdx;
  task.pJob = pJob;
  task.taskCtx = NULL;

  if (NULL == taosArrayPush(pJob->pTasks, &task)) {
    ctgFreeTask(&task, true);
    CTG_ERR_RET(terrno);
  }

  qDebug("QID:0x%" PRIx64 ", job:0x%" PRIx64 ", the %dth task type %s initialized", pJob->queryId, pJob->refId, taskIdx,
         ctgTaskTypeStr(task.type));

  return TSDB_CODE_SUCCESS;
}

int32_t ctgInitGetDnodeTask(SCtgJob* pJob, int32_t taskIdx, void* param) {
  SCtgTask task = {0};

  task.type = CTG_TASK_GET_DNODE;
  task.taskId = taskIdx;
  task.pJob = pJob;
  task.taskCtx = NULL;

  if (NULL == taosArrayPush(pJob->pTasks, &task)) {
    ctgFreeTask(&task, true);
    CTG_ERR_RET(terrno);
  }

  qDebug("QID:0x%" PRIx64 ", job:0x%" PRIx64 ", the %dth task type %s initialized", pJob->queryId, pJob->refId, taskIdx,
         ctgTaskTypeStr(task.type));

  return TSDB_CODE_SUCCESS;
}

int32_t ctgInitGetIndexTask(SCtgJob* pJob, int32_t taskIdx, void* param) {
  char*    name = (char*)param;
  SCtgTask task = {0};

  task.type = CTG_TASK_GET_INDEX_INFO;
  task.taskId = taskIdx;
  task.pJob = pJob;

  task.taskCtx = taosMemoryCalloc(1, sizeof(SCtgIndexCtx));
  if (NULL == task.taskCtx) {
    CTG_ERR_RET(terrno);
  }

  SCtgIndexCtx* ctx = task.taskCtx;

  tstrncpy(ctx->indexFName, name, sizeof(ctx->indexFName));

  if (NULL == taosArrayPush(pJob->pTasks, &task)) {
    ctgFreeTask(&task, true);
    CTG_ERR_RET(terrno);
  }

  qDebug("QID:0x%" PRIx64 ", job:0x%" PRIx64 ", the %dth task type %s initialized, indexFName:%s", pJob->queryId,
         pJob->refId, taskIdx, ctgTaskTypeStr(task.type), name);

  return TSDB_CODE_SUCCESS;
}

int32_t ctgInitGetUdfTask(SCtgJob* pJob, int32_t taskIdx, void* param) {
  char*    name = (char*)param;
  SCtgTask task = {0};

  task.type = CTG_TASK_GET_UDF;
  task.taskId = taskIdx;
  task.pJob = pJob;

  task.taskCtx = taosMemoryCalloc(1, sizeof(SCtgUdfCtx));
  if (NULL == task.taskCtx) {
    CTG_ERR_RET(terrno);
  }

  SCtgUdfCtx* ctx = task.taskCtx;

  tstrncpy(ctx->udfName, name, sizeof(ctx->udfName));

  if (NULL == taosArrayPush(pJob->pTasks, &task)) {
    ctgFreeTask(&task, true);
    CTG_ERR_RET(terrno);
  }

  qDebug("QID:0x%" PRIx64 ", job:0x%" PRIx64 ", the %dth task type %s initialized, udfName:%s", pJob->queryId,
         pJob->refId, taskIdx, ctgTaskTypeStr(task.type), name);

  return TSDB_CODE_SUCCESS;
}

int32_t ctgInitGetUserTask(SCtgJob* pJob, int32_t taskIdx, void* param) {
  SUserAuthInfo* user = (SUserAuthInfo*)param;
  SCtgTask       task = {0};

  task.type = CTG_TASK_GET_USER;
  task.taskId = taskIdx;
  task.pJob = pJob;

  task.taskCtx = taosMemoryCalloc(1, sizeof(SCtgUserCtx));
  if (NULL == task.taskCtx) {
    CTG_ERR_RET(terrno);
  }

  SCtgUserCtx* ctx = task.taskCtx;

  TAOS_MEMCPY(&ctx->user, user, sizeof(*user));
  ctx->user.userId = user->userId;

  if (NULL == taosArrayPush(pJob->pTasks, &task)) {
    ctgFreeTask(&task, true);
    CTG_ERR_RET(terrno);
  }

  qDebug("QID:0x%" PRIx64 ", job:0x%" PRIx64 ", the %dth task type %s initialized, user:%s", pJob->queryId, pJob->refId,
         taskIdx, ctgTaskTypeStr(task.type), user->user);

  return TSDB_CODE_SUCCESS;
}

int32_t ctgInitGetSvrVerTask(SCtgJob* pJob, int32_t taskIdx, void* param) {
  SCtgTask task = {0};

  task.type = CTG_TASK_GET_SVR_VER;
  task.taskId = taskIdx;
  task.pJob = pJob;

  if (NULL == taosArrayPush(pJob->pTasks, &task)) {
    ctgFreeTask(&task, true);
    CTG_ERR_RET(terrno);
  }

  qDebug("QID:0x%" PRIx64 ", job:0x%" PRIx64 ", the %dth task type %s initialized", pJob->queryId, pJob->refId, taskIdx,
         ctgTaskTypeStr(task.type));

  return TSDB_CODE_SUCCESS;
}

int32_t ctgInitGetTbIndexTask(SCtgJob* pJob, int32_t taskIdx, void* param) {
  SName*   name = (SName*)param;
  SCtgTask task = {0};

  task.type = CTG_TASK_GET_TB_SMA_INDEX;
  task.taskId = taskIdx;
  task.pJob = pJob;

  task.taskCtx = taosMemoryCalloc(1, sizeof(SCtgTbIndexCtx));
  if (NULL == task.taskCtx) {
    CTG_ERR_RET(terrno);
  }

  SCtgTbIndexCtx* ctx = task.taskCtx;
  ctx->pName = taosMemoryMalloc(sizeof(*name));
  if (NULL == ctx->pName) {
    taosMemoryFree(task.taskCtx);
    CTG_ERR_RET(terrno);
  }

  TAOS_MEMCPY(ctx->pName, name, sizeof(*name));

  if (NULL == taosArrayPush(pJob->pTasks, &task)) {
    ctgFreeTask(&task, true);
    CTG_ERR_RET(terrno);
  }

  qDebug("QID:0x%" PRIx64 ", job:0x%" PRIx64 ", the %dth task type %s initialized, tbName:%s", pJob->queryId,
         pJob->refId, taskIdx, ctgTaskTypeStr(task.type), name->tname);

  return TSDB_CODE_SUCCESS;
}

int32_t ctgInitGetTbCfgTask(SCtgJob* pJob, int32_t taskIdx, void* param) {
  SName*   name = (SName*)param;
  SCtgTask task = {0};

  task.type = CTG_TASK_GET_TB_CFG;
  task.taskId = taskIdx;
  task.pJob = pJob;

  task.taskCtx = taosMemoryCalloc(1, sizeof(SCtgTbCfgCtx));
  if (NULL == task.taskCtx) {
    CTG_ERR_RET(terrno);
  }

  SCtgTbCfgCtx* ctx = task.taskCtx;
  ctx->pName = taosMemoryMalloc(sizeof(*name));
  if (NULL == ctx->pName) {
    taosMemoryFree(task.taskCtx);
    CTG_ERR_RET(terrno);
  }

  TAOS_MEMCPY(ctx->pName, name, sizeof(*name));

  if (NULL == taosArrayPush(pJob->pTasks, &task)) {
    ctgFreeTask(&task, true);
    CTG_ERR_RET(terrno);
  }

  qDebug("QID:0x%" PRIx64 ", job:0x%" PRIx64 ", the %dth task type %s initialized, tbName:%s", pJob->queryId,
         pJob->refId, taskIdx, ctgTaskTypeStr(task.type), name->tname);

  return TSDB_CODE_SUCCESS;
}

int32_t ctgInitGetTbTagTask(SCtgJob* pJob, int32_t taskIdx, void* param) {
  SName*   name = (SName*)param;
  SCtgTask task = {0};

  task.type = CTG_TASK_GET_TB_TAG;
  task.taskId = taskIdx;
  task.pJob = pJob;

  task.taskCtx = taosMemoryCalloc(1, sizeof(SCtgTbTagCtx));
  if (NULL == task.taskCtx) {
    CTG_ERR_RET(terrno);
  }

  SCtgTbTagCtx* ctx = task.taskCtx;
  ctx->pName = taosMemoryMalloc(sizeof(*name));
  if (NULL == ctx->pName) {
    taosMemoryFree(task.taskCtx);
    CTG_ERR_RET(terrno);
  }

  TAOS_MEMCPY(ctx->pName, name, sizeof(*name));

  if (NULL == taosArrayPush(pJob->pTasks, &task)) {
    ctgFreeTask(&task, true);
    CTG_ERR_RET(terrno);
  }

  qDebug("QID:0x%" PRIx64 ", job:0x%" PRIx64 ", the %dth task type %s initialized, tbName:%s", pJob->queryId,
         pJob->refId, taskIdx, ctgTaskTypeStr(task.type), name->tname);

  return TSDB_CODE_SUCCESS;
}

int32_t ctgInitGetViewsTask(SCtgJob* pJob, int32_t taskIdx, void* param) {
  SCtgTask task = {0};
  SCtgViewTaskParam* p = param;
  task.type = CTG_TASK_GET_VIEW;
  task.taskId = taskIdx;
  task.pJob = pJob;

  task.taskCtx = taosMemoryCalloc(1, sizeof(SCtgViewsCtx));
  if (NULL == task.taskCtx) {
    CTG_ERR_RET(terrno);
  }

  SCtgViewsCtx* ctx = task.taskCtx;
  ctx->pNames = p->pTableReqs;
  ctx->forceFetch = p->forceFetch;
  ctx->pResList = taosArrayInit(pJob->viewNum, sizeof(SMetaRes));
  if (NULL == ctx->pResList) {
    qError("QID:0x%" PRIx64 ", taosArrayInit %d SMetaRes %d failed", pJob->queryId, pJob->viewNum,
           (int32_t)sizeof(SMetaRes));
    ctgFreeTask(&task, true);
    CTG_ERR_RET(terrno);
  }

  if (NULL == taosArrayPush(pJob->pTasks, &task)) {
    ctgFreeTask(&task, true);
    CTG_ERR_RET(terrno);
  }

  qDebug("QID:0x%" PRIx64 ", job:0x%" PRIx64 ", the %dth task type %s initialized, dbNum:%lu, viewNum:%d",
         pJob->queryId, pJob->refId, taskIdx, ctgTaskTypeStr(task.type), taosArrayGetSize(ctx->pNames), pJob->viewNum);

  return TSDB_CODE_SUCCESS;
}

int32_t ctgInitGetTbTSMATask(SCtgJob* pJob, int32_t taskId, void* param) {
  SCtgTask task = {0};
  task.type = CTG_TASK_GET_TB_TSMA;
  task.taskId = taskId;
  task.pJob = pJob;

  SCtgTbTSMACtx* pTaskCtx = taosMemoryCalloc(1, sizeof(SCtgTbTSMACtx));
  if (NULL == pTaskCtx) {
    CTG_ERR_RET(terrno);
  }

  task.taskCtx = pTaskCtx;
  pTaskCtx->pNames = param;
  pTaskCtx->pResList = taosArrayInit(pJob->tbTsmaNum, sizeof(SMetaRes));
  if (NULL == pTaskCtx->pResList) {
    qError("QID:0x%" PRIx64 ", taosArrayInit %d SMetaRes %d failed", pJob->queryId, pJob->tbTsmaNum,
           (int32_t)sizeof(SMetaRes));
    ctgFreeTask(&task, true);
    CTG_ERR_RET(terrno);
  }

  if (NULL == taosArrayPush(pJob->pTasks, &task)) {
    ctgFreeTask(&task, true);
    CTG_ERR_RET(terrno);
  }

  return TSDB_CODE_SUCCESS;
}

int32_t ctgInitGetTSMATask(SCtgJob* pJob, int32_t taskId, void* param) {
  SCtgTask task = {0};
  task.type = CTG_TASK_GET_TSMA;
  task.taskId = taskId;
  task.pJob = pJob;

  SCtgTbTSMACtx* pTaskCtx = taosMemoryCalloc(1, sizeof(SCtgTbTSMACtx));
  if (NULL == pTaskCtx) {
    CTG_ERR_RET(terrno);
  }
  task.taskCtx = pTaskCtx;
  pTaskCtx->pNames = param;
  pTaskCtx->pResList = taosArrayInit(pJob->tsmaNum, sizeof(SMetaRes));
  if (NULL == pTaskCtx->pResList) {
    qError("QID:0x%" PRIx64 ", taosArrayInit %d SMetaRes %d failed", pJob->queryId, pJob->tsmaNum,
           (int32_t)sizeof(SMetaRes));
    ctgFreeTask(&task, true);
    CTG_ERR_RET(terrno);
  }

  if (NULL == taosArrayPush(pJob->pTasks, &task)) {
    ctgFreeTask(&task, true);
    CTG_ERR_RET(terrno);
  }

  return TSDB_CODE_SUCCESS;
}

static int32_t ctgInitGetTbNamesTask(SCtgJob* pJob, int32_t taskId, void* param) {
  SCtgTask task = {0};
  task.type = CTG_TASK_GET_TB_NAME;
  task.taskId = taskId;
  task.pJob = pJob;

  SCtgTbNamesCtx* pTaskCtx = taosMemoryCalloc(1, sizeof(SCtgTbNamesCtx));
  if (NULL == pTaskCtx) {
    CTG_ERR_RET(terrno);
  }
  task.taskCtx = pTaskCtx;
  taosInitRWLatch(&pTaskCtx->lock);
  pTaskCtx->pNames = param;
  pTaskCtx->pResList = taosArrayInit(pJob->tbNameNum, sizeof(SMetaRes));
  if (NULL == pTaskCtx->pResList) {
    qError("QID:0x%" PRIx64 ", taosArrayInit %d SMetaRes %d failed", pJob->queryId, pJob->tbNameNum,
           (int32_t)sizeof(SMetaRes));
    ctgFreeTask(&task, true);
    CTG_ERR_RET(terrno);
  }

  if (NULL == taosArrayPush(pJob->pTasks, &task)) {
    ctgFreeTask(&task, true);
    CTG_ERR_RET(terrno);
  }

  return TSDB_CODE_SUCCESS;
}

int32_t ctgInitGetVStbRefDbsTask(SCtgJob* pJob, int32_t taskId, void* param) {
  SCtgTask task = {0};
  task.type = CTG_TASK_GET_V_STBREFDBS;
  task.taskId = taskId;
  task.pJob = pJob;

  SCtgVStbRefDbsCtx* pTaskCtx = taosMemoryCalloc(1, sizeof(SCtgVStbRefDbsCtx));
  if (NULL == pTaskCtx) {
    CTG_ERR_RET(terrno);
  }

  task.taskCtx = pTaskCtx;
  pTaskCtx->pNames = param;

  if (NULL == taosArrayPush(pJob->pTasks, &task)) {
    ctgFreeTask(&task, true);
    CTG_ERR_RET(terrno);
  }

  return TSDB_CODE_SUCCESS;
}


int32_t ctgHandleForceUpdateView(SCatalog* pCtg, const SCatalogReq* pReq) {
  int32_t viewNum = taosArrayGetSize(pReq->pView);
  for (int32_t i = 0; i < viewNum; ++i) {
    STablesReq* p = taosArrayGet(pReq->pView, i);
    if (NULL == p) {
      qError("taosArrayGet the %dth view in req failed", i);
      CTG_ERR_RET(TSDB_CODE_CTG_INVALID_INPUT);
    }

    int32_t viewNum = taosArrayGetSize(p->pTables);
    for (int32_t m = 0; m < viewNum; ++m) {
      SName* name = taosArrayGet(p->pTables, m);
      CTG_ERR_RET(ctgDropViewMetaEnqueue(pCtg, p->dbFName, 0, name->tname, 0, true));
    }
  }

  return TSDB_CODE_SUCCESS;
}

int32_t ctgHandleForceUpdate(SCatalog* pCtg, int32_t taskNum, SCtgJob* pJob, const SCatalogReq* pReq) {
  int32_t   code = TSDB_CODE_SUCCESS;
  SHashObj* pDb = taosHashInit(taskNum, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), true, HASH_NO_LOCK);
  SHashObj* pTb = taosHashInit(taskNum, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), true, HASH_NO_LOCK);
  if (NULL == pDb || NULL == pTb) {
    taosHashCleanup(pDb);
    taosHashCleanup(pTb);
    CTG_ERR_RET(terrno);
  }

  for (int32_t i = 0; i < pJob->dbVgNum; ++i) {
    char* dbFName = taosArrayGet(pReq->pDbVgroup, i);
    if (NULL == dbFName) {
      qError("taosArrayGet the %dth db in req failed", i);
      CTG_ERR_JRET(TSDB_CODE_CTG_INVALID_INPUT);
    }
    CTG_ERR_JRET(taosHashPut(pDb, dbFName, strlen(dbFName), dbFName, TSDB_DB_FNAME_LEN));
  }

  for (int32_t i = 0; i < pJob->dbCfgNum; ++i) {
    char* dbFName = taosArrayGet(pReq->pDbCfg, i);
    if (NULL == dbFName) {
      qError("taosArrayGet the %dth db in req failed", i);
      CTG_ERR_JRET(TSDB_CODE_CTG_INVALID_INPUT);
    }
    CTG_ERR_JRET(taosHashPut(pDb, dbFName, strlen(dbFName), dbFName, TSDB_DB_FNAME_LEN));
  }

  for (int32_t i = 0; i < pJob->dbInfoNum; ++i) {
    char* dbFName = taosArrayGet(pReq->pDbInfo, i);
    if (NULL == dbFName) {
      qError("taosArrayGet the %dth db in req failed", i);
      CTG_ERR_JRET(TSDB_CODE_CTG_INVALID_INPUT);
    }
    CTG_ERR_JRET(taosHashPut(pDb, dbFName, strlen(dbFName), dbFName, TSDB_DB_FNAME_LEN));
  }

  int32_t dbNum = taosArrayGetSize(pReq->pTableMeta);
  for (int32_t i = 0; i < dbNum; ++i) {
    STablesReq* p = taosArrayGet(pReq->pTableMeta, i);
    if (NULL == p) {
      qError("taosArrayGet the %dth tb in req failed", i);
      CTG_ERR_JRET(TSDB_CODE_CTG_INVALID_INPUT);
    }
    CTG_ERR_JRET(taosHashPut(pDb, p->dbFName, strlen(p->dbFName), p->dbFName, TSDB_DB_FNAME_LEN));

    int32_t tbNum = taosArrayGetSize(p->pTables);
    for (int32_t m = 0; m < tbNum; ++m) {
      SName* name = taosArrayGet(p->pTables, m);
      if (NULL == name) {
        qError("taosArrayGet the %dth tb in req failed", m);
        CTG_ERR_JRET(TSDB_CODE_CTG_INVALID_INPUT);
      }
      CTG_ERR_JRET(taosHashPut(pTb, name, sizeof(SName), name, sizeof(SName)));
    }
  }

  dbNum = taosArrayGetSize(pReq->pTableHash);
  for (int32_t i = 0; i < dbNum; ++i) {
    STablesReq* p = taosArrayGet(pReq->pTableHash, i);
    if (NULL == p) {
      qError("taosArrayGet the %dth tb in req failed", i);
      CTG_ERR_JRET(TSDB_CODE_CTG_INVALID_INPUT);
    }

    CTG_ERR_JRET(taosHashPut(pDb, p->dbFName, strlen(p->dbFName), p->dbFName, TSDB_DB_FNAME_LEN));

    int32_t tbNum = taosArrayGetSize(p->pTables);
    for (int32_t m = 0; m < tbNum; ++m) {
      SName* name = taosArrayGet(p->pTables, m);
      if (NULL == name) {
        qError("taosArrayGet the %dth tb in req failed", m);
        CTG_ERR_JRET(TSDB_CODE_CTG_INVALID_INPUT);
      }
      CTG_ERR_JRET(taosHashPut(pTb, name, sizeof(SName), name, sizeof(SName)));
    }
  }

  dbNum = taosArrayGetSize(pReq->pView);
  for (int32_t i = 0; i < dbNum; ++i) {
    STablesReq* p = taosArrayGet(pReq->pView, i);
    if (NULL == p) {
      qError("taosArrayGet the %dth db in req failed", i);
      CTG_ERR_JRET(TSDB_CODE_CTG_INVALID_INPUT);
    }
    CTG_ERR_JRET(taosHashPut(pDb, p->dbFName, strlen(p->dbFName), p->dbFName, TSDB_DB_FNAME_LEN));
  }

  for (int32_t i = 0; i < pJob->tbCfgNum; ++i) {
    SName* name = taosArrayGet(pReq->pTableCfg, i);
    if (NULL == name) {
      qError("taosArrayGet the %dth tb in req failed", i);
      CTG_ERR_JRET(TSDB_CODE_CTG_INVALID_INPUT);
    }

    char dbFName[TSDB_DB_FNAME_LEN];
    (void)tNameGetFullDbName(name, dbFName);
    CTG_ERR_JRET(taosHashPut(pDb, dbFName, strlen(dbFName), dbFName, TSDB_DB_FNAME_LEN));
    CTG_ERR_JRET(taosHashPut(pTb, name, sizeof(SName), name, sizeof(SName)));
  }

  for (int32_t i = 0; i < pJob->vstbRefDbNum; ++i) {
    SName* name = taosArrayGet(pReq->pVStbRefDbs, i);
    if (NULL == name) {
      qError("taosArrayGet the %dth tb in req failed", i);
      CTG_ERR_JRET(TSDB_CODE_CTG_INVALID_INPUT);
    }

    char dbFName[TSDB_DB_FNAME_LEN];
    (void)tNameGetFullDbName(name, dbFName);
    CTG_ERR_JRET(taosHashPut(pDb, dbFName, strlen(dbFName), dbFName, TSDB_DB_FNAME_LEN));
    CTG_ERR_JRET(taosHashPut(pTb, name, sizeof(SName), name, sizeof(SName)));
  }

  for (int32_t i = 0; i < pJob->tbTagNum; ++i) {
    SName* name = taosArrayGet(pReq->pTableTag, i);
    if (NULL == name) {
      qError("taosArrayGet the %dth tb in req failed", i);
      CTG_ERR_JRET(TSDB_CODE_CTG_INVALID_INPUT);
    }

    char dbFName[TSDB_DB_FNAME_LEN];
    (void)tNameGetFullDbName(name, dbFName);
    CTG_ERR_JRET(taosHashPut(pDb, dbFName, strlen(dbFName), dbFName, TSDB_DB_FNAME_LEN));
    CTG_ERR_JRET(taosHashPut(pTb, name, sizeof(SName), name, sizeof(SName)));
  }

  if (!pReq->forceUpdateTbMetaOnly) {
    char* dbFName = taosHashIterate(pDb, NULL);
    while (dbFName) {
      CTG_ERR_JRET(ctgDropDbVgroupEnqueue(pCtg, dbFName, true));
      dbFName = taosHashIterate(pDb, dbFName);
    }
  }

  taosHashCleanup(pDb);
  pDb = NULL;

  // REFRESH TABLE META

  for (int32_t i = 0; i < pJob->tbCfgNum; ++i) {
    SName* name = taosArrayGet(pReq->pTableCfg, i);
    if (NULL == name) {
      qError("taosArrayGet the %dth tb in req failed", i);
      CTG_ERR_JRET(TSDB_CODE_CTG_INVALID_INPUT);
    }
    CTG_ERR_JRET(taosHashPut(pTb, name, sizeof(SName), name, sizeof(SName)));
  }
  for (int32_t i = 0; i < pJob->vstbRefDbNum; ++i) {
    SName* name = taosArrayGet(pReq->pVStbRefDbs, i);
    if (NULL == name) {
      qError("taosArrayGet the %dth tb in req failed", i);
      CTG_ERR_JRET(TSDB_CODE_CTG_INVALID_INPUT);
    }
    CTG_ERR_JRET(taosHashPut(pTb, name, sizeof(SName), name, sizeof(SName)));
  }

  SName* name = taosHashIterate(pTb, NULL);
  while (name) {
    CTG_ERR_JRET(ctgRemoveTbMeta(pCtg, name, false));
    name = taosHashIterate(pTb, name);
  }

  taosHashCleanup(pTb);
  pTb = NULL;

  for (int32_t i = 0; i < pJob->tbIndexNum; ++i) {
    SName* name = taosArrayGet(pReq->pTableIndex, i);
    if (NULL == name) {
      qError("taosArrayGet the %dth tb in req failed", i);
      CTG_ERR_JRET(TSDB_CODE_CTG_INVALID_INPUT);
    }
    CTG_ERR_JRET(ctgDropTbIndexEnqueue(pCtg, name, true));
  }

  for (int32_t i = 0; i < pJob->tbTsmaNum; ++i) {
    STablesReq* pTbReq = taosArrayGet(pReq->pTableTSMAs, i);
    if (NULL == pTbReq) {
      qError("taosArrayGet the %dth tb in req failed", i);
      CTG_ERR_JRET(TSDB_CODE_CTG_INVALID_INPUT);
    }
    for (int32_t j = 0; j < pTbReq->pTables->size; ++j) {
      SName* name = taosArrayGet(pTbReq->pTables, j);
      CTG_ERR_JRET(ctgDropTSMAForTbEnqueue(pCtg, name, true));
    }
  }

  // REFRESH VIEW META
  CTG_ERR_JRET(ctgHandleForceUpdateView(pCtg, pReq));

_return:

  taosHashCleanup(pDb);
  taosHashCleanup(pTb);

  return code;
}

/*
 * Make room for the tasks the next initFp is about to append without letting
 * the underlying buffer move.
 *
 * Response handlers of one job run on several query worker threads and keep
 * SCtgTask pointers into pJob->pTasks while (sub)tasks are appended from
 * other handlers. taosArrayPush would double the capacity with realloc() when
 * it fills up, which frees the old buffer and leaves those pointers dangling.
 * Growing by hand and retiring the old buffer (freed only when the job is
 * freed, i.e. after every handler has returned) keeps every task address
 * stable for the lifetime of the job.
 */
static int32_t ctgGrowTaskArray(SCtgJob* pJob) {
  SArray* pTasks = pJob->pTasks;
  if (NULL == pTasks) {
    CTG_ERR_RET(TSDB_CODE_CTG_INTERNAL_ERROR);
  }

  // Every initFp appends exactly one task; keep one spare slot so even a
  // second append cannot fall into taosArrayResize.
  if (pTasks->size + 2 <= pTasks->capacity) {
    return TSDB_CODE_SUCCESS;
  }

  uint32_t  newCap = (pTasks->capacity > 0) ? (pTasks->capacity * 2) : 4;
  SCtgTask* pNew = taosMemoryMalloc((size_t)newCap * sizeof(SCtgTask));
  if (NULL == pNew) {
    CTG_ERR_RET(terrno);
  }

  if (pTasks->size > 0) {
    TAOS_MEMCPY(pNew, pTasks->pData, pTasks->size * sizeof(SCtgTask));
  }

  if (NULL == pJob->pRetiredTaskBufs) {
    pJob->pRetiredTaskBufs = taosArrayInit(4, POINTER_BYTES);
    if (NULL == pJob->pRetiredTaskBufs) {
      taosMemoryFree(pNew);
      CTG_ERR_RET(terrno);
    }
  }

  if (NULL != pTasks->pData) {
    void* pOld = pTasks->pData;
    if (NULL == taosArrayPush(pJob->pRetiredTaskBufs, &pOld)) {
      taosMemoryFree(pNew);
      CTG_ERR_RET(terrno);
    }
  }

  pTasks->pData = pNew;
  pTasks->capacity = newCap;

  return TSDB_CODE_SUCCESS;
}

int32_t ctgInitTask(SCtgJob* pJob, CTG_TASK_TYPE type, void* param, int32_t* taskId) {
  int32_t code = 0;

  CTG_LOCK(CTG_WRITE, &pJob->taskLock);

  // The task id doubles as the task array index used by the response
  // dispatcher, so it must be handed out while the array is locked.
  // Subtasks are created from concurrent response handlers; taking the id
  // outside the lock lets the push order diverge from the id order and routes
  // a batch reply to the wrong task.
  int32_t tid = pJob->taskIdx;

  CTG_ERR_JRET(ctgGrowTaskArray(pJob));
  CTG_ERR_JRET((*gCtgAsyncFps[type].initFp)(pJob, tid, param));
  ++pJob->taskIdx;  // Failed initializers did not append a task.

  if (taskId) {
    *taskId = tid;
  }

_return:

  CTG_UNLOCK(CTG_WRITE, &pJob->taskLock);

  return code;
}

int32_t ctgInitJob(SCatalog* pCtg, SRequestConnInfo* pConn, SCtgJob** job, const SCatalogReq* pReq, catalogCallback fp,
                   void* param) {
  int32_t code = 0;
  int64_t st = taosGetTimestampUs();

  int32_t tbMetaNum = (int32_t)ctgGetTablesReqNum(pReq->pTableMeta);
  int32_t dbVgNum = (int32_t)taosArrayGetSize(pReq->pDbVgroup);
  int32_t tbHashNum = (int32_t)ctgGetTablesReqNum(pReq->pTableHash);
  int32_t udfNum = (int32_t)taosArrayGetSize(pReq->pUdf);
  int32_t qnodeNum = pReq->qNodeRequired ? 1 : 0;
  int32_t dnodeNum = pReq->dNodeRequired ? 1 : 0;
  int32_t svrVerNum = pReq->svrVerRequired ? 1 : 0;
  int32_t dbCfgNum = (int32_t)taosArrayGetSize(pReq->pDbCfg);
  int32_t indexNum = (int32_t)taosArrayGetSize(pReq->pIndex);
  int32_t userNum = (int32_t)taosArrayGetSize(pReq->pUser);
  int32_t dbInfoNum = (int32_t)taosArrayGetSize(pReq->pDbInfo);
  int32_t tbIndexNum = (int32_t)taosArrayGetSize(pReq->pTableIndex);
  int32_t tbCfgNum = (int32_t)taosArrayGetSize(pReq->pTableCfg);
  int32_t tbTagNum = (int32_t)taosArrayGetSize(pReq->pTableTag);
  int32_t viewNum = (int32_t)ctgGetTablesReqNum(pReq->pView);
  int32_t tbTsmaNum = tsQuerySmaOptimize ? (int32_t)taosArrayGetSize(pReq->pTableTSMAs) : 0;
  int32_t tsmaNum = (int32_t)taosArrayGetSize(pReq->pTSMAs);
  int32_t tbNameNum = (int32_t)ctgGetTablesReqNum(pReq->pTableName);
  int32_t vstbRefDbsNum = (int32_t)taosArrayGetSize(pReq->pVStbRefDbs);
  int32_t extSourceCheckNum = (int32_t)taosArrayGetSize(pReq->pExtSourceCheck);

  int32_t taskNum = tbMetaNum + dbVgNum + udfNum + tbHashNum + qnodeNum + dnodeNum + svrVerNum + dbCfgNum + indexNum +
                    userNum + dbInfoNum + tbIndexNum + tbCfgNum + tbTagNum + viewNum + tbTsmaNum + tbNameNum +
                    extSourceCheckNum;
  int32_t taskNumWithSubTasks = tbMetaNum * gCtgAsyncFps[CTG_TASK_GET_TB_META].subTaskFactor + dbVgNum * gCtgAsyncFps[CTG_TASK_GET_DB_VGROUP].subTaskFactor +
                                udfNum * gCtgAsyncFps[CTG_TASK_GET_UDF].subTaskFactor + tbHashNum * gCtgAsyncFps[CTG_TASK_GET_TB_HASH].subTaskFactor +
                                qnodeNum * gCtgAsyncFps[CTG_TASK_GET_QNODE].subTaskFactor + dnodeNum * gCtgAsyncFps[CTG_TASK_GET_DNODE].subTaskFactor +
                                svrVerNum * gCtgAsyncFps[CTG_TASK_GET_SVR_VER].subTaskFactor + dbCfgNum * gCtgAsyncFps[CTG_TASK_GET_DB_CFG].subTaskFactor +
                                indexNum * gCtgAsyncFps[CTG_TASK_GET_INDEX_INFO].subTaskFactor + userNum * gCtgAsyncFps[CTG_TASK_GET_USER].subTaskFactor +
                                dbInfoNum * gCtgAsyncFps[CTG_TASK_GET_DB_INFO].subTaskFactor + tbIndexNum * gCtgAsyncFps[CTG_TASK_GET_TB_SMA_INDEX].subTaskFactor +
                                tbCfgNum * gCtgAsyncFps[CTG_TASK_GET_TB_CFG].subTaskFactor + tbTagNum * gCtgAsyncFps[CTG_TASK_GET_TB_TAG].subTaskFactor +
                                viewNum * gCtgAsyncFps[CTG_TASK_GET_VIEW].subTaskFactor + tbTsmaNum * gCtgAsyncFps[CTG_TASK_GET_TB_TSMA].subTaskFactor +
                                tsmaNum * gCtgAsyncFps[CTG_TASK_GET_TSMA].subTaskFactor + tbNameNum * gCtgAsyncFps[CTG_TASK_GET_TB_NAME].subTaskFactor +
                                vstbRefDbsNum * gCtgAsyncFps[CTG_TASK_GET_V_STBREFDBS].subTaskFactor +
                                extSourceCheckNum * gCtgAsyncFps[CTG_TASK_GET_EXT_SOURCE].subTaskFactor;

  *job = taosMemoryCalloc(1, sizeof(SCtgJob));
  if (NULL == *job) {
    ctgError("failed to calloc, size:%d, QID:0x%" PRIx64, (int32_t)sizeof(SCtgJob), pConn->requestId);
    CTG_ERR_RET(terrno);
  }

  SCtgJob* pJob = *job;

  pJob->jobRes.ctgFree = true;
  pJob->subTaskNum = taskNum;
  pJob->queryId = pConn->requestId;
  pJob->userFp = fp;
  pJob->pCtg = pCtg;
  pJob->conn = *pConn;
  pJob->userParam = param;
  pJob->pTableRanges = pReq->pTableRanges;

  pJob->tbMetaNum = tbMetaNum;
  pJob->tbHashNum = tbHashNum;
  pJob->qnodeNum = qnodeNum;
  pJob->dnodeNum = dnodeNum;
  pJob->dbVgNum = dbVgNum;
  pJob->udfNum = udfNum;
  pJob->dbCfgNum = dbCfgNum;
  pJob->indexNum = indexNum;
  pJob->userNum = userNum;
  pJob->dbInfoNum = dbInfoNum;
  pJob->tbIndexNum = tbIndexNum;
  pJob->tbCfgNum = tbCfgNum;
  pJob->svrVerNum = svrVerNum;
  pJob->tbTagNum = tbTagNum;
  pJob->viewNum = viewNum;
  pJob->tbTsmaNum = tbTsmaNum;
  pJob->tsmaNum = tsmaNum;
  pJob->tbNameNum = tbNameNum;
  pJob->vstbRefDbNum = vstbRefDbsNum;
  pJob->deferMissingVtableSources = pReq->deferMissingVtableSources;
  pJob->extSourceCheckNum = extSourceCheckNum;
  pJob->cqSourceBinding = pReq->cqSourceBinding;
  pJob->pExtTableMetaReqs = pReq->pExtTableMeta;  // borrowed reference

#if CTG_BATCH_FETCH
  pJob->pBatchs =
      taosHashInit(CTG_DEFAULT_BATCH_NUM, taosGetDefaultHashFunction(TSDB_DATA_TYPE_INT), false, HASH_NO_LOCK);
  if (NULL == pJob->pBatchs) {
    ctgError("taosHashInit %d batch failed", CTG_DEFAULT_BATCH_NUM);
    CTG_ERR_JRET(terrno);
  }
#endif

  pJob->pTasks = taosArrayInit(taskNumWithSubTasks, sizeof(SCtgTask));
  if (NULL == pJob->pTasks) {
    ctgError("taosArrayInit %d tasks failed", taskNum);
    CTG_ERR_JRET(terrno);
  }

  CTG_ERR_JRET(ctgInitJobDbShortNameMap(pJob, pReq));

  if (pReq->forceUpdate && taskNum) {
    CTG_ERR_JRET(ctgHandleForceUpdate(pCtg, taskNum, pJob, pReq));
  }

  for (int32_t i = 0; i < dbVgNum; ++i) {
    char* dbFName = taosArrayGet(pReq->pDbVgroup, i);
    if (NULL == dbFName) {
      qError("taosArrayGet the %dth db in pDbVgroup failed", i);
      CTG_ERR_JRET(TSDB_CODE_CTG_INVALID_INPUT);
    }
    CTG_ERR_JRET(ctgInitTask(pJob, CTG_TASK_GET_DB_VGROUP, dbFName, NULL));
  }

  for (int32_t i = 0; i < dbCfgNum; ++i) {
    char* dbFName = taosArrayGet(pReq->pDbCfg, i);
    if (NULL == dbFName) {
      qError("taosArrayGet the %dth db in pDbCfg failed", i);
      CTG_ERR_JRET(TSDB_CODE_CTG_INVALID_INPUT);
    }
    CTG_ERR_JRET(ctgInitTask(pJob, CTG_TASK_GET_DB_CFG, dbFName, NULL));
  }

  for (int32_t i = 0; i < dbInfoNum; ++i) {
    char* dbFName = taosArrayGet(pReq->pDbInfo, i);
    if (NULL == dbFName) {
      qError("taosArrayGet the %dth db in pDbInfo failed", i);
      CTG_ERR_JRET(TSDB_CODE_CTG_INVALID_INPUT);
    }
    CTG_ERR_JRET(ctgInitTask(pJob, CTG_TASK_GET_DB_INFO, dbFName, NULL));
  }

#if 0
  for (int32_t i = 0; i < tbMetaNum; ++i) {
    SName* name = taosArrayGet(pReq->pTableMeta, i);
    CTG_ERR_JRET(ctgInitTask(pJob, CTG_TASK_GET_TB_META, name, NULL));
  }
#else
  if (tbMetaNum > 0) {
    CTG_ERR_JRET(ctgInitTask(pJob, CTG_TASK_GET_TB_META_BATCH, pReq->pTableMeta, NULL));
  }
#endif

#if 0
  for (int32_t i = 0; i < tbHashNum; ++i) {
    SName* name = taosArrayGet(pReq->pTableHash, i);
    CTG_ERR_JRET(ctgInitTask(pJob, CTG_TASK_GET_TB_HASH, name, NULL));
  }
#else
  if (tbHashNum > 0) {
    CTG_ERR_JRET(ctgInitTask(pJob, CTG_TASK_GET_TB_HASH_BATCH, pReq->pTableHash, NULL));
  }
#endif

  for (int32_t i = 0; i < tbIndexNum; ++i) {
    SName* name = taosArrayGet(pReq->pTableIndex, i);
    if (NULL == name) {
      qError("taosArrayGet the %dth tb in pTableIndex failed", i);
      CTG_ERR_JRET(TSDB_CODE_CTG_INVALID_INPUT);
    }
    CTG_ERR_JRET(ctgInitTask(pJob, CTG_TASK_GET_TB_SMA_INDEX, name, NULL));
  }

  for (int32_t i = 0; i < tbCfgNum; ++i) {
    SName* name = taosArrayGet(pReq->pTableCfg, i);
    if (NULL == name) {
      qError("taosArrayGet the %dth tb in pTableCfg failed", i);
      CTG_ERR_JRET(TSDB_CODE_CTG_INVALID_INPUT);
    }
    CTG_ERR_JRET(ctgInitTask(pJob, CTG_TASK_GET_TB_CFG, name, NULL));
  }

  for (int32_t i = 0; i < tbTagNum; ++i) {
    SName* name = taosArrayGet(pReq->pTableTag, i);
    if (NULL == name) {
      qError("taosArrayGet the %dth tb in pTableTag failed", i);
      CTG_ERR_JRET(TSDB_CODE_CTG_INVALID_INPUT);
    }
    CTG_ERR_JRET(ctgInitTask(pJob, CTG_TASK_GET_TB_TAG, name, NULL));
  }

  for (int32_t i = 0; i < indexNum; ++i) {
    char* indexName = taosArrayGet(pReq->pIndex, i);
    if (NULL == indexName) {
      qError("taosArrayGet the %dth index in pIndex failed", i);
      CTG_ERR_JRET(TSDB_CODE_CTG_INVALID_INPUT);
    }
    CTG_ERR_JRET(ctgInitTask(pJob, CTG_TASK_GET_INDEX_INFO, indexName, NULL));
  }

  for (int32_t i = 0; i < udfNum; ++i) {
    char* udfName = taosArrayGet(pReq->pUdf, i);
    if (NULL == udfName) {
      qError("taosArrayGet the %dth udf in pUdf failed", i);
      CTG_ERR_JRET(TSDB_CODE_CTG_INVALID_INPUT);
    }
    CTG_ERR_JRET(ctgInitTask(pJob, CTG_TASK_GET_UDF, udfName, NULL));
  }

  for (int32_t i = 0; i < userNum; ++i) {
    SUserAuthInfo* user = taosArrayGet(pReq->pUser, i);
    if (NULL == user) {
      qError("taosArrayGet the %dth user in pUser failed", i);
      CTG_ERR_JRET(TSDB_CODE_CTG_INVALID_INPUT);
    }
    CTG_ERR_JRET(ctgInitTask(pJob, CTG_TASK_GET_USER, user, NULL));
  }

  if (viewNum > 0) {
    SCtgViewTaskParam param = {.forceFetch = pReq->forceFetchViewMeta, .pTableReqs = pReq->pView};
    CTG_ERR_JRET(ctgInitTask(pJob, CTG_TASK_GET_VIEW, &param, NULL));
  }
  if (tbTsmaNum > 0) {
    CTG_ERR_JRET(ctgInitTask(pJob, CTG_TASK_GET_TB_TSMA, pReq->pTableTSMAs, NULL));
  }
  if (tsmaNum > 0) {
    CTG_ERR_JRET(ctgInitTask(pJob, CTG_TASK_GET_TSMA, pReq->pTSMAs, NULL));
  }
  if (tbNameNum > 0) {
    CTG_ERR_JRET(ctgInitTask(pJob, CTG_TASK_GET_TB_NAME, pReq->pTableName, NULL));
  }
  if (qnodeNum) {
    CTG_ERR_JRET(ctgInitTask(pJob, CTG_TASK_GET_QNODE, NULL, NULL));
  }
  if (dnodeNum) {
    CTG_ERR_JRET(ctgInitTask(pJob, CTG_TASK_GET_DNODE, NULL, NULL));
  }
  if (svrVerNum) {
    CTG_ERR_JRET(ctgInitTask(pJob, CTG_TASK_GET_SVR_VER, NULL, NULL));
  }

  for (int32_t i = 0; i < vstbRefDbsNum; ++i) {
    SName* name = taosArrayGet(pReq->pVStbRefDbs, i);
    if (NULL == name) {
      qError("taosArrayGet the %dth tb in pTableCfg failed", i);
      CTG_ERR_JRET(TSDB_CODE_CTG_INVALID_INPUT);
    }
    CTG_ERR_JRET(ctgInitTask(pJob, CTG_TASK_GET_V_STBREFDBS, name, NULL));
  }

  for (int32_t i = 0; i < extSourceCheckNum; ++i) {
    char* sourceName = taosArrayGet(pReq->pExtSourceCheck, i);
    if (NULL == sourceName) {
      qError("taosArrayGet the %dth ext source in pExtSourceCheck failed", i);
      CTG_ERR_JRET(TSDB_CODE_CTG_INVALID_INPUT);
    }
    CTG_ERR_JRET(ctgInitTask(pJob, CTG_TASK_GET_EXT_SOURCE, sourceName, NULL));
  }

  pJob->refPool = gCtgMgmt.jobPool;
  pJob->refId = taosAddRef(pJob->refPool, pJob);
  if (pJob->refId < 0) {
    ctgError("add job to ref failed, error:%s", tstrerror(terrno));
    CTG_ERR_JRET(terrno);
  }

  void* p = taosAcquireRef(pJob->refPool, pJob->refId);
  if (NULL == p) {
    ctgError("acquire job from ref failed, refId:%" PRId64 ", error:%s", pJob->refId, tstrerror(terrno));
    CTG_ERR_JRET(terrno);
  }

  double el = (taosGetTimestampUs() - st) / 1000.0;
  qDebug("QID:0x%" PRIx64 ", job:0x%" PRIx64
         ", catalog job initialized, task num:%d, forceUpdate:%d, tableMetaOnly:%d, elapsed time:%.2f ms",
         pJob->queryId, pJob->refId, taskNum, pReq->forceUpdate, pReq->forceUpdateTbMetaOnly, el);
  return TSDB_CODE_SUCCESS;

_return:

  ctgFreeJob(*job);
  *job = NULL;

  CTG_RET(code);
}

int32_t ctgDumpTbMetaRes(SCtgTask* pTask) {
  if (pTask->subTask) {
    return TSDB_CODE_SUCCESS;
  }

  SCtgJob* pJob = pTask->pJob;
  if (NULL == pJob->jobRes.pTableMeta) {
    pJob->jobRes.pTableMeta = taosArrayInit(pJob->tbMetaNum, sizeof(SMetaRes));
    if (NULL == pJob->jobRes.pTableMeta) {
      CTG_ERR_RET(terrno);
    }
  }

  SMetaRes res = {.code = pTask->code, .pRes = pTask->res};
  if (NULL == taosArrayPush(pJob->jobRes.pTableMeta, &res)) {
    CTG_ERR_RET(terrno);
  }

  return TSDB_CODE_SUCCESS;
}

int32_t ctgDumpTbMetasRes(SCtgTask* pTask) {
  if (pTask->subTask) {
    return TSDB_CODE_SUCCESS;
  }

  SCtgJob* pJob = pTask->pJob;

  pJob->jobRes.pTableMeta = pTask->res;

  return TSDB_CODE_SUCCESS;
}

static int32_t ctgDumpTbNamesRes(SCtgTask* pTask) {
  if (pTask->subTask) {
    return TSDB_CODE_SUCCESS;
  }

  SCtgJob* pJob = pTask->pJob;

  pJob->jobRes.pTableMeta = pTask->res;

  return TSDB_CODE_SUCCESS;
}

int32_t ctgDumpDbVgRes(SCtgTask* pTask) {
  if (pTask->subTask) {
    return TSDB_CODE_SUCCESS;
  }

  SCtgJob* pJob = pTask->pJob;
  if (NULL == pJob->jobRes.pDbVgroup) {
    pJob->jobRes.pDbVgroup = taosArrayInit(pJob->dbVgNum, sizeof(SMetaRes));
    if (NULL == pJob->jobRes.pDbVgroup) {
      CTG_ERR_RET(terrno);
    }
  }

  SMetaRes res = {.code = pTask->code, .pRes = pTask->res};
  if (NULL == taosArrayPush(pJob->jobRes.pDbVgroup, &res)) {
    CTG_ERR_RET(terrno);
  }

  return TSDB_CODE_SUCCESS;
}

int32_t ctgDumpTbHashRes(SCtgTask* pTask) {
  if (pTask->subTask) {
    return TSDB_CODE_SUCCESS;
  }

  SCtgJob* pJob = pTask->pJob;
  if (NULL == pJob->jobRes.pTableHash) {
    pJob->jobRes.pTableHash = taosArrayInit(pJob->tbHashNum, sizeof(SMetaRes));
    if (NULL == pJob->jobRes.pTableHash) {
      CTG_ERR_RET(terrno);
    }
  }

  SMetaRes res = {.code = pTask->code, .pRes = pTask->res};
  if (NULL == taosArrayPush(pJob->jobRes.pTableHash, &res)) {
    CTG_ERR_RET(terrno);
  }

  return TSDB_CODE_SUCCESS;
}

int32_t ctgDumpTbHashsRes(SCtgTask* pTask) {
  if (pTask->subTask) {
    return TSDB_CODE_SUCCESS;
  }

  SCtgJob* pJob = pTask->pJob;

  pJob->jobRes.pTableHash = pTask->res;

  return TSDB_CODE_SUCCESS;
}

int32_t ctgDumpTbIndexRes(SCtgTask* pTask) {
  if (pTask->subTask) {
    return TSDB_CODE_SUCCESS;
  }

  SCtgJob* pJob = pTask->pJob;
  if (NULL == pJob->jobRes.pTableIndex) {
    SArray* pRes = taosArrayInit(pJob->tbIndexNum, sizeof(SMetaRes));
    if (NULL == pRes) {
      CTG_ERR_RET(terrno);
    }
    
    if (atomic_val_compare_exchange_ptr(&pJob->jobRes.pTableIndex, NULL, pRes)) {
      taosArrayDestroy(pRes);
    }

    if (NULL == pJob->jobRes.pTableIndex) {
      CTG_ERR_RET(TSDB_CODE_CTG_INTERNAL_ERROR);
    }
  }

  SMetaRes res = {.code = pTask->code, .pRes = pTask->res};
  if (NULL == taosArrayPush(pJob->jobRes.pTableIndex, &res)) {
    CTG_ERR_RET(terrno);
  }

  return TSDB_CODE_SUCCESS;
}

int32_t ctgDumpTbCfgRes(SCtgTask* pTask) {
  if (pTask->subTask) {
    return TSDB_CODE_SUCCESS;
  }

  SCtgJob* pJob = pTask->pJob;
  if (NULL == pJob->jobRes.pTableCfg) {
    SArray* pRes = taosArrayInit(pJob->tbCfgNum, sizeof(SMetaRes));
    if (NULL == pRes) {
      CTG_ERR_RET(terrno);
    }

    if (atomic_val_compare_exchange_ptr(&pJob->jobRes.pTableCfg, NULL, pRes)) {
      taosArrayDestroy(pRes);
    }

    if (NULL == pJob->jobRes.pTableCfg) {
      CTG_ERR_RET(TSDB_CODE_CTG_INTERNAL_ERROR);
    }
  }

  SMetaRes res = {.code = pTask->code, .pRes = pTask->res};
  if (NULL == taosArrayPush(pJob->jobRes.pTableCfg, &res)) {
    CTG_ERR_RET(terrno);
  }

  return TSDB_CODE_SUCCESS;
}

int32_t ctgDumpTbTagRes(SCtgTask* pTask) {
  if (pTask->subTask) {
    return TSDB_CODE_SUCCESS;
  }

  SCtgJob* pJob = pTask->pJob;
  if (NULL == pJob->jobRes.pTableTag) {
    SArray* pRes = taosArrayInit(pJob->tbTagNum, sizeof(SMetaRes));
    if (NULL == pRes) {
      CTG_ERR_RET(terrno);
    }

    if (atomic_val_compare_exchange_ptr(&pJob->jobRes.pTableTag, NULL, pRes)) {
      taosArrayDestroy(pRes);
    }

    if (NULL == pJob->jobRes.pTableTag) {
      CTG_ERR_RET(TSDB_CODE_CTG_INTERNAL_ERROR);
    }
  }

  SMetaRes res = {.code = pTask->code, .pRes = pTask->res};
  if (NULL == taosArrayPush(pJob->jobRes.pTableTag, &res)) {
    CTG_ERR_RET(terrno);
  }

  return TSDB_CODE_SUCCESS;
}

int32_t ctgDumpIndexRes(SCtgTask* pTask) {
  if (pTask->subTask) {
    return TSDB_CODE_SUCCESS;
  }

  SCtgJob* pJob = pTask->pJob;
  if (NULL == pJob->jobRes.pIndex) {
    pJob->jobRes.pIndex = taosArrayInit(pJob->indexNum, sizeof(SMetaRes));
    if (NULL == pJob->jobRes.pIndex) {
      CTG_ERR_RET(terrno);
    }
  }

  SMetaRes res = {.code = pTask->code, .pRes = pTask->res};
  if (NULL == taosArrayPush(pJob->jobRes.pIndex, &res)) {
    CTG_ERR_RET(terrno);
  }

  return TSDB_CODE_SUCCESS;
}

int32_t ctgDumpQnodeRes(SCtgTask* pTask) {
  if (pTask->subTask) {
    return TSDB_CODE_SUCCESS;
  }

  SCtgJob* pJob = pTask->pJob;
  if (NULL == pJob->jobRes.pQnodeList) {
    pJob->jobRes.pQnodeList = taosArrayInit(1, sizeof(SMetaRes));
    if (NULL == pJob->jobRes.pQnodeList) {
      CTG_ERR_RET(terrno);
    }
  }

  SMetaRes res = {.code = pTask->code, .pRes = pTask->res};
  if (NULL == taosArrayPush(pJob->jobRes.pQnodeList, &res)) {
    CTG_ERR_RET(terrno);
  }

  return TSDB_CODE_SUCCESS;
}

int32_t ctgDumpDnodeRes(SCtgTask* pTask) {
  if (pTask->subTask) {
    return TSDB_CODE_SUCCESS;
  }

  SCtgJob* pJob = pTask->pJob;
  if (NULL == pJob->jobRes.pDnodeList) {
    pJob->jobRes.pDnodeList = taosArrayInit(1, sizeof(SMetaRes));
    if (NULL == pJob->jobRes.pDnodeList) {
      CTG_ERR_RET(terrno);
    }
  }

  SMetaRes res = {.code = pTask->code, .pRes = pTask->res};
  if (NULL == taosArrayPush(pJob->jobRes.pDnodeList, &res)) {
    CTG_ERR_RET(terrno);
  }

  return TSDB_CODE_SUCCESS;
}

int32_t ctgDumpDbCfgRes(SCtgTask* pTask) {
  if (pTask->subTask) {
    return TSDB_CODE_SUCCESS;
  }

  SCtgJob* pJob = pTask->pJob;
  if (NULL == pJob->jobRes.pDbCfg) {
    pJob->jobRes.pDbCfg = taosArrayInit(pJob->dbCfgNum, sizeof(SMetaRes));
    if (NULL == pJob->jobRes.pDbCfg) {
      CTG_ERR_RET(terrno);
    }
  }

  SMetaRes res = {.code = pTask->code, .pRes = pTask->res};
  if (NULL == taosArrayPush(pJob->jobRes.pDbCfg, &res)) {
    CTG_ERR_RET(terrno);
  }

  return TSDB_CODE_SUCCESS;
}

int32_t ctgDumpDbInfoRes(SCtgTask* pTask) {
  if (pTask->subTask) {
    return TSDB_CODE_SUCCESS;
  }

  SCtgJob* pJob = pTask->pJob;
  if (NULL == pJob->jobRes.pDbInfo) {
    pJob->jobRes.pDbInfo = taosArrayInit(pJob->dbInfoNum, sizeof(SMetaRes));
    if (NULL == pJob->jobRes.pDbInfo) {
      CTG_ERR_RET(terrno);
    }
  }

  SMetaRes res = {.code = pTask->code, .pRes = pTask->res};
  if (NULL == taosArrayPush(pJob->jobRes.pDbInfo, &res)) {
    CTG_ERR_RET(terrno);
  }

  return TSDB_CODE_SUCCESS;
}

int32_t ctgDumpUdfRes(SCtgTask* pTask) {
  if (pTask->subTask) {
    return TSDB_CODE_SUCCESS;
  }

  SCtgJob* pJob = pTask->pJob;
  if (NULL == pJob->jobRes.pUdfList) {
    pJob->jobRes.pUdfList = taosArrayInit(pJob->udfNum, sizeof(SMetaRes));
    if (NULL == pJob->jobRes.pUdfList) {
      CTG_ERR_RET(terrno);
    }
  }

  SMetaRes res = {.code = pTask->code, .pRes = pTask->res};
  if (NULL == taosArrayPush(pJob->jobRes.pUdfList, &res)) {
    CTG_ERR_RET(terrno);
  }

  return TSDB_CODE_SUCCESS;
}

int32_t ctgDumpUserRes(SCtgTask* pTask) {
  if (pTask->subTask) {
    return TSDB_CODE_SUCCESS;
  }

  SCtgJob* pJob = pTask->pJob;
  if (NULL == pJob->jobRes.pUser) {
    pJob->jobRes.pUser = taosArrayInit(pJob->userNum, sizeof(SMetaRes));
    if (NULL == pJob->jobRes.pUser) {
      CTG_ERR_RET(terrno);
    }
  }

  SMetaRes res = {.code = pTask->code, .pRes = pTask->res};
  if (NULL == taosArrayPush(pJob->jobRes.pUser, &res)) {
    CTG_ERR_RET(terrno);
  }

  return TSDB_CODE_SUCCESS;
}

int32_t ctgDumpSvrVer(SCtgTask* pTask) {
  if (pTask->subTask) {
    return TSDB_CODE_SUCCESS;
  }

  SCtgJob* pJob = pTask->pJob;
  if (NULL == pJob->jobRes.pSvrVer) {
    pJob->jobRes.pSvrVer = taosMemoryCalloc(1, sizeof(SMetaRes));
    if (NULL == pJob->jobRes.pSvrVer) {
      CTG_ERR_RET(terrno);
    }
  }

  pJob->jobRes.pSvrVer->code = pTask->code;
  pJob->jobRes.pSvrVer->pRes = pTask->res;

  return TSDB_CODE_SUCCESS;
}

int32_t ctgDumpViewsRes(SCtgTask* pTask) {
  if (pTask->subTask) {
    return TSDB_CODE_SUCCESS;
  }

  SCtgJob* pJob = pTask->pJob;

  pJob->jobRes.pView = pTask->res;

  return TSDB_CODE_SUCCESS;
}

int32_t ctgDumpVStbRefDbsRes(SCtgTask* pTask) {
  if (pTask->subTask) {
    return TSDB_CODE_SUCCESS;
  }

  SCtgVStbRefDbsCtx* pCtx = (SCtgVStbRefDbsCtx*)pTask->taskCtx;
  SCatalog*          pCtg = pTask->pJob->pCtg;

  SCtgJob* pJob = pTask->pJob;
  if (NULL == pJob->jobRes.pVStbRefDbs) {
    SArray* pRes = taosArrayInit(pJob->vstbRefDbNum, sizeof(SMetaRes));
    if (NULL == pRes) {
      CTG_ERR_RET(terrno);
    }

    if (atomic_val_compare_exchange_ptr(&pJob->jobRes.pVStbRefDbs, NULL, pRes)) {
      taosArrayDestroy(pRes);
    }

    if (NULL == pJob->jobRes.pVStbRefDbs) {
      CTG_ERR_RET(TSDB_CODE_CTG_INTERNAL_ERROR);
    }
  }

  SMetaRes res = {.code = pTask->code, .pRes = pTask->res};
  if (NULL == taosArrayPush(pJob->jobRes.pVStbRefDbs, &res)) {
    CTG_ERR_RET(terrno);
  }
  pTask->res = NULL;  // jobRes owns this completed leaf from this point on.

  return TSDB_CODE_SUCCESS;
}

/*
 * Get the task-level message context used by parent/subtask handoff.
 * pTask is any catalog async task.
 * Return the shared task-level msg ctx, or NULL if pTask is NULL.
 */
static SCtgMsgCtx* ctgGetTaskLinkMsgCtx(SCtgTask* pTask) {
  return pTask ? &pTask->msgCtx : NULL;
}

/*
 * Resolve the batch container carried by one task request.
 * pReq is the current task request, which may come from a callback or a launch path.
 * The returned batch container is the callback-local batchs first, then request/task/job fallbacks.
 * Return the batch container pointer, or NULL if no valid task/job exists.
 */
static SHashObj* ctgGetReqBatchs(SCtgTaskReq* pReq) {
  if (NULL == pReq || NULL == pReq->pTask || NULL == pReq->pTask->pJob) {
    return NULL;
  }

  if (NULL != pReq->pBatchs) {
    return pReq->pBatchs;
  }

  SCtgMsgCtx* pMsgCtx =
      (pReq->msgIdx >= 0) ? CTG_GET_TASK_MSGCTX(pReq->pTask, pReq->msgIdx) : ctgGetTaskLinkMsgCtx(pReq->pTask);
  if (NULL != pMsgCtx && NULL != pMsgCtx->pBatchs) {
    return pMsgCtx->pBatchs;
  }

  if (NULL != pReq->pTask->msgCtx.pBatchs) {
    return pReq->pTask->msgCtx.pBatchs;
  }

  return pReq->pTask->pJob->pBatchs;
}

/*
 * Build one task request with the best-effort batch container for the given task and msg index.
 * pTask is the target catalog async task.
 * msgIdx identifies the request-level msg ctx, or -1 for task-level flows.
 * Return a fully initialized task request value.
 */
static SCtgTaskReq ctgMakeTaskReq(SCtgTask* pTask, int32_t msgIdx) {
  SCtgTaskReq req = {.pTask = pTask, .msgIdx = msgIdx, .autoCreateCtb = 0, .pBatchs = NULL};
  req.pBatchs = ctgGetReqBatchs(&req);
  return req;
}

/*
 * Initialize one per-request msg ctx with the batch container inherited by its task.
 * pReq carries the current callback batch container explicitly.
 * pMsgCtx is one request-level context of a batch task.
 * Return success on success, otherwise an error code.
 */
static int32_t ctgInitTaskMsgCtxBatchs(SCtgTaskReq* pReq, SCtgMsgCtx* pMsgCtx) {
  if (NULL == pReq || NULL == pReq->pTask || NULL == pMsgCtx) {
    CTG_ERR_RET(TSDB_CODE_CTG_INTERNAL_ERROR);
  }

  SCtgTask* pTask = pReq->pTask;
  if (!CTG_IS_BATCH_TASK(pTask->type)) {
    qError("unexpected non-batch task:%d enters ctgInitTaskMsgCtxBatchs", pTask->type);
    CTG_ERR_RET(TSDB_CODE_CTG_INTERNAL_ERROR);
  }

  pMsgCtx->pBatchs = ctgGetReqBatchs(pReq);
  if (NULL == pMsgCtx->pBatchs) {
    qError("fail to resolve batch container for task:%d, type:%d", pTask->taskId, pTask->type);
    CTG_ERR_RET(TSDB_CODE_CTG_INTERNAL_ERROR);
  }

  return TSDB_CODE_SUCCESS;
}

static int32_t ctgCallParentSubCb(SCtgJob* pJob, SCtgTaskReq* pReq, int32_t parentTaskId, int32_t* pRet) {
  int32_t    code = TSDB_CODE_SUCCESS;
  SCtgTask*  pParent = NULL;
  SCtgMsgCtx* pParentMsgCtx = NULL;
  SHashObj*  pPrevParentBatchs = NULL;

  if (NULL == pJob || NULL == pReq || NULL == pRet) {
    CTG_ERR_RET(TSDB_CODE_CTG_INTERNAL_ERROR);
  }

  pParent = ctgGetTask(pJob, parentTaskId);
  if (NULL == pParent) {
    qError("fail to get parent task:%d before sub cb", parentTaskId);
    CTG_ERR_RET(TSDB_CODE_CTG_INTERNAL_ERROR);
  }

  pReq->pTask = pParent;
  pParentMsgCtx = ctgGetTaskLinkMsgCtx(pParent);
  if (NULL == pParentMsgCtx) {
    qError("fail to get parent task:%d link SCtgMsgCtx before sub cb", parentTaskId);
    CTG_ERR_RET(TSDB_CODE_CTG_INTERNAL_ERROR);
  }

  pPrevParentBatchs = pParentMsgCtx->pBatchs;
  pParentMsgCtx->pBatchs = pReq->pBatchs;

  *pRet = pParent->subRes.fp(pReq);

  pParent = ctgGetTask(pJob, parentTaskId);
  if (NULL == pParent) {
    qError("fail to get parent task:%d after sub cb", parentTaskId);
    CTG_ERR_RET(TSDB_CODE_CTG_INTERNAL_ERROR);
  }

  pReq->pTask = pParent;
  pParentMsgCtx = ctgGetTaskLinkMsgCtx(pParent);
  if (NULL == pParentMsgCtx) {
    qError("fail to get parent task:%d link SCtgMsgCtx after sub cb", parentTaskId);
    CTG_ERR_RET(TSDB_CODE_CTG_INTERNAL_ERROR);
  }

  pParentMsgCtx->pBatchs = pPrevParentBatchs;

  return TSDB_CODE_SUCCESS;
}

static int32_t ctgCallSubCb(SCtgTaskReq* pReq, const SArray* pParentIds) {
  int32_t   code = 0;
  SCtgTask* pTask = pReq ? pReq->pTask : NULL;
  if (NULL == pTask) {
    CTG_ERR_RET(TSDB_CODE_CTG_INTERNAL_ERROR);
  }

  SCtgJob* pJob = pTask->pJob;
  int32_t  taskId = pTask->taskId;

  int32_t parentNum = taosArrayGetSize(pParentIds);
  for (int32_t i = 0; i < parentNum; ++i) {
    int32_t* pParentTaskId = taosArrayGet(pParentIds, i);
    if (NULL == pParentTaskId) {
      qError("taosArrayGet the %dth parent task id failed", i);
      CTG_ERR_JRET(TSDB_CODE_CTG_INTERNAL_ERROR);
    }

    pTask = ctgGetTask(pJob, taskId);
    if (NULL == pTask) {
      qError("fail to get task:%d before sub cb", taskId);
      CTG_ERR_JRET(TSDB_CODE_CTG_INTERNAL_ERROR);
    }

    SCtgTask* pParent = ctgGetTask(pJob, *pParentTaskId);
    if (NULL == pParent) {
      qError("fail to get parent task:%d before sub cb", *pParentTaskId);
      CTG_ERR_JRET(TSDB_CODE_CTG_INTERNAL_ERROR);
    }

    ctgClearSubTaskRes(&pParent->subRes);
    pParent->subRes.type = pTask->type;
    pParent->subRes.code = pTask->code;
    if (TSDB_CODE_SUCCESS == pTask->code) {
      code = (*gCtgAsyncFps[pTask->type].cloneFp)(pTask, &pParent->subRes.res);
      if (code) {
        pParent->subRes.code = code;
      }
    }

    SCtgTaskReq parentReq = ctgMakeTaskReq(pParent, -1);
    parentReq.pBatchs = ctgGetReqBatchs(pReq);

    int32_t ret = TSDB_CODE_SUCCESS;
    // all parents' cb should be called even if one fails
    CTG_ERR_JRET(ctgCallParentSubCb(pJob, &parentReq, *pParentTaskId, &ret));
    if (ret) {
      code = ret;
      qDebug("QID:0x%" PRIx64 ", job:0x%" PRIx64
             ", task:%d, type:%d,%s,  subTask:%d, target:%s, call sub cb failed, error:%s",
             pJob->queryId, pJob->refId, pTask->taskId, pTask->type, ctgTaskTypeStr(pTask->type),
             pTask->subTask, pTask->msgCtx.target, tstrerror(ret));
    }
  }

_return:
  CTG_RET(code);
}

int32_t ctgCallUserCb(void* param) {
  SCtgJob* pJob = (SCtgJob*)param;

  qDebug("QID:0x%" PRIx64 ", catalog start to call user cb with rsp, code:%s", pJob->queryId, tstrerror(pJob->jobResCode));

  (*pJob->userFp)(&pJob->jobRes, pJob->userParam, pJob->jobResCode);

  qDebug("QID:0x%" PRIx64 ", catalog end to call user cb", pJob->queryId);

  int64_t refId = pJob->refId;
  int32_t code = taosRemoveRef(pJob->refPool, refId);
  if (code) {
    qError("QID:0x%" PRIx64 ", job:0x%" PRIx64 ", remove catalog job from jobPool failed, error:%s", pJob->queryId, refId,
           tstrerror(code));
  }

  return TSDB_CODE_SUCCESS;
}

void ctgUpdateJobErrCode(SCtgJob* pJob, int32_t errCode) {
  if (!NEED_CLIENT_REFRESH_VG_ERROR(errCode) || errCode == TSDB_CODE_SUCCESS) return;

  atomic_store_32(&pJob->jobResCode, errCode);
  qDebug("QID:0x%" PRIx64 ", catalog job errCode updated to %s", pJob->queryId, tstrerror(errCode));
  return;
}

static int32_t ctgHandleTaskEndByReq(SCtgTaskReq* pReq, int32_t rspCode) {
  SCtgTask* pTask = pReq ? pReq->pTask : NULL;
  if (NULL == pTask) {
    CTG_ERR_RET(TSDB_CODE_CTG_INTERNAL_ERROR);
  }

  SCtgJob* pJob = pTask->pJob;
  int32_t  code = 0;
  int32_t  taskId = pTask->taskId;
  int32_t  taskType = pTask->type;

  // Take the pending notifications under the subscription lock. Later subscribers
  // see DONE and receive the result directly, including when allocation failed.
  CTG_LOCK(CTG_WRITE, &pTask->lock);
  if (CTG_TASK_DONE == pTask->status) {
    CTG_UNLOCK(CTG_WRITE, &pTask->lock);
    return TSDB_CODE_SUCCESS;
  }
  pTask->code = rspCode;
  pTask->status = CTG_TASK_DONE;
  SArray parents = {.elemSize = sizeof(int32_t)};
  taosArraySwap(&parents, pTask->pParents);
  CTG_UNLOCK(CTG_WRITE, &pTask->lock);

  qDebug("QID:0x%" PRIx64 ", job:0x%" PRIx64 ", task:%d end with result:%s", pJob->queryId, pJob->refId, pTask->taskId,
         tstrerror(rspCode));

  // Should not return directly, need to update job errCode and check whether all tasks are done. Otherwise, jobs may
  // not end properly and cause memory leak.
  code = ctgCallSubCb(pReq, &parents);
  taosMemoryFree(parents.pData);

  int32_t taskDone = atomic_add_fetch_32(&pJob->taskDone, 1);
  if (taskDone < taosArrayGetSize(pJob->pTasks)) {
    qDebug("QID:0x%" PRIx64 ", job:0x%" PRIx64 ", task:%d,%s, task done:%d, total:%d", pJob->queryId, pJob->refId,
           taskId, ctgTaskTypeStr(taskType), taskDone, (int32_t)taosArrayGetSize(pJob->pTasks));

    ctgUpdateJobErrCode(pJob, rspCode);
    return TSDB_CODE_SUCCESS;
  }

  CTG_ERR_JRET(ctgMakeAsyncRes(pJob));

_return:

  ctgUpdateJobErrCode(pJob, rspCode);

  if (!pJob->syncBatches && taosAsyncExec(ctgCallUserCb, pJob, NULL) != 0) {
    // The outer catalog entry will deliver this callback after releasing its read lock.
    atomic_store_8(&pJob->inlineCallback, 1);
  }

  CTG_RET(code);
}

int32_t ctgHandleTaskEnd(SCtgTask* pTask, int32_t rspCode) {
  SCtgTaskReq tReq = ctgMakeTaskReq(pTask, -1);

  return ctgHandleTaskEndByReq(&tReq, rspCode);
}

/*
 * The optional column-range frame follows the table-meta frame in the same response. Returns
 * true and fills pRange when this task asked for a sample and the response carried one.
 */
static bool ctgParseColumnRangeRsp(SCtgTask* pTask, const SName* pName, const SDataBuf* pMsg,
                                   SCtgColumnRange* pRange) {
  if (NULL == pTask || NULL == pName || NULL == pMsg || NULL == pMsg->pData || NULL == pRange ||
      pMsg->len < (int32_t)(2 * sizeof(int32_t))) {
    return false;
  }
  SCatalog* pCtg = pTask->pJob->pCtg;
  STableRangeReq* pReq = ctgFindTableRangeReq(pTask->pJob, pName);
  int32_t frameLen = 0;
  memcpy(&frameLen, pMsg->pData, sizeof(frameLen));
  int32_t off = frameLen + (int32_t)sizeof(frameLen);
  if (NULL == pReq) {
    return false;
  }
  if (frameLen < 0 || off + (int32_t)sizeof(int32_t) > pMsg->len) {
    return false;
  }
  STableColumnRangeRsp rsp = {0};
  int32_t              dcode = tDeserializeSTableColumnRangeRsp((char*)pMsg->pData + off, pMsg->len - off, &rsp);
  if (dcode != 0 || rsp.version != TABLE_COLUMN_RANGE_VERSION) {
    return false;
  }
  memset(pRange, 0, sizeof(*pRange));
  pRange->colId = rsp.colId;
  pRange->type = rsp.type;
  pRange->have = rsp.have != 0;
  pRange->lo = rsp.lo;
  pRange->hi = rsp.hi;
  pRange->rows = rsp.rows;
  pRange->distinct = rsp.distinct;
  pRange->sampledAtMs = taosGetTimestampMs();
  tstrncpy(pRange->colName, pReq->colName, sizeof(pRange->colName));
  /* Store it right away: the response that carried it may trigger a follow-up fetch and return
   * before the common cache-update step. A skipped sort-key sample on a non-super table is not
   * a real observation, so it must not hide a later sampling request for another query. */
  if (!((pReq->flags & (TABLE_COLUMN_RANGE_FLAG_SORT_KEY | TABLE_COLUMN_RANGE_FLAG_TIME_RANGE)) && !rsp.have)) {
    (void)catalogPutCachedColumnRange(pCtg, pName, pReq->colName, &rsp);
  }
  return true;
}

/*
 * A stable's schema comes from mnode while its data lives on the vnodes. When such a meta fetch
 * asked for a sample, follow it with the same vnode table-meta request (carrying the sample) for
 * one vgroup; the vnode response completes the task through the regular handler.
 */
static int32_t ctgFetchStableSampleFromVnode(SCtgTask* pTask, SCtgTaskReq* tReq, const SName* pName, int32_t flag,
                                             bool* pLaunched) {
  *pLaunched = false;
  SCatalog* pCtg = pTask->pJob->pCtg;
  STableRangeReq* pRangeReq = ctgFindTableRangeReq(pTask->pJob, pName);
  if (NULL == pRangeReq || !CTG_FLAG_IS_STB(flag)) {
    return TSDB_CODE_SUCCESS;
  }

  SCatalogColumnRange cached = {0};
  if (catalogGetCachedColumnRange(pCtg, pName, pRangeReq->colName, &cached) == TSDB_CODE_SUCCESS && !cached.expired) {
    return TSDB_CODE_SUCCESS;
  }

  char dbFName[TSDB_DB_FNAME_LEN] = {0};
  (void)tNameGetFullDbName(pName, dbFName);
  SCtgDBCache* dbCache = NULL;
  CTG_ERR_RET(ctgAcquireVgInfoFromCache(pCtg, dbFName, &dbCache));
  if (NULL == dbCache) {
    return TSDB_CODE_SUCCESS;
  }

  SVgroupInfo vgInfo = {0};
  int32_t     code = ctgGetVgInfoFromHashValue(pCtg, &pTask->pJob->conn.mgmtEps, dbCache->vgCache.vgInfo, pName, &vgInfo);
  ctgReleaseVgInfoToCache(pCtg, dbCache);
  CTG_ERR_RET(code);

  *pLaunched = true;
  return ctgGetTbMetaFromVnode(pCtg, &pTask->pJob->conn, pName, &vgInfo, NULL, tReq);
}

int32_t ctgHandleGetTbMetaRsp(SCtgTaskReq* tReq, int32_t reqType, const SDataBuf* pMsg, int32_t rspCode) {
  int32_t           code = 0;
  SCtgDBCache*      dbCache = NULL;
  SCtgTask*         pTask = tReq->pTask;
  SCatalog*         pCtg = pTask->pJob->pCtg;
  SRequestConnInfo* pConn = &pTask->pJob->conn;
  SCtgMsgCtx*       pMsgCtx = CTG_GET_TASK_MSGCTX(pTask, tReq->msgIdx);
  SCtgTbMetaCtx*    ctx = (SCtgTbMetaCtx*)pTask->taskCtx;
  SName*            pName = ctx->pName;
  int32_t           flag = ctx->flag;
  int32_t*          vgId = &ctx->vgId;

  if (NULL == pMsgCtx) {
    ctgError("fail to get task msgCtx, taskType:%d", pTask->type);
    CTG_ERR_JRET(TSDB_CODE_CTG_INTERNAL_ERROR);
  }

  CTG_ERR_JRET(ctgProcessRspMsg(pMsgCtx->out, reqType, pMsg->pData, pMsg->len, rspCode, pMsgCtx->target));

  SCtgColumnRange range = {0};
  bool            hasRange = ctgParseColumnRangeRsp(pTask, pName, pMsg, &range);
  (void)hasRange;

  switch (reqType) {
    case TDMT_MND_USE_DB: {
      SUseDbOutput* pOut = (SUseDbOutput*)pMsgCtx->out;

      SVgroupInfo vgInfo = {0};
      CTG_ERR_JRET(ctgGetVgInfoFromHashValue(pCtg, &pConn->mgmtEps, pOut->dbVgroup, pName, &vgInfo));

      ctgDebug("tb:%s, will refresh tbmeta, not supposed to be stb, flag:%d", tNameGetTableName(pName), flag);

      *vgId = vgInfo.vgId;
      CTG_ERR_JRET(ctgGetTbMetaFromVnode(pCtg, pConn, pName, &vgInfo, NULL, tReq));

      return TSDB_CODE_SUCCESS;
    }
    case TDMT_MND_TABLE_META: {
      STableMetaOutput* pOut = (STableMetaOutput*)pMsgCtx->out;

      if (CTG_IS_META_NULL(pOut->metaType)) {
        if (CTG_FLAG_IS_STB(flag)) {
          char dbFName[TSDB_DB_FNAME_LEN] = {0};
          (void)tNameGetFullDbName(pName, dbFName);

          CTG_ERR_RET(ctgAcquireVgInfoFromCache(pCtg, dbFName, &dbCache));
          if (NULL != dbCache) {
            SVgroupInfo vgInfo = {0};
            CTG_ERR_JRET(ctgGetVgInfoFromHashValue(pCtg, &pConn->mgmtEps, dbCache->vgCache.vgInfo, pName, &vgInfo));

            ctgDebug("will refresh tbmeta, supposed to be stb, tbName:%s, flag:%d", tNameGetTableName(pName), flag);

            *vgId = vgInfo.vgId;
            CTG_ERR_JRET(ctgGetTbMetaFromVnode(pCtg, pConn, pName, &vgInfo, NULL, tReq));

            ctgReleaseVgInfoToCache(pCtg, dbCache);
            dbCache = NULL;
          } else {
            SBuildUseDBInput input = {0};

            tstrncpy(input.db, dbFName, tListLen(input.db));
            input.vgVersion = CTG_DEFAULT_INVALID_VERSION;

            CTG_ERR_JRET(ctgGetDBVgInfoFromMnode(pCtg, pConn, &input, NULL, tReq));
          }

          return TSDB_CODE_SUCCESS;
        }

        ctgError("no tbmeta got, tbName:%s", tNameGetTableName(pName));
        (void)ctgRemoveTbMetaFromCache(pCtg, pName, false, false);  // update cache not fatal error

        CTG_ERR_JRET(CTG_ERR_CODE_TABLE_NOT_EXIST);
      }

      if (pMsgCtx->lastOut) {
        TSWAP(pMsgCtx->out, pMsgCtx->lastOut);
        STableMetaOutput* pLastOut = (STableMetaOutput*)pMsgCtx->out;
        TSWAP(pLastOut->tbMeta, pOut->tbMeta);
      }

      break;
    }
    case TDMT_VND_TABLE_META: {
      STableMetaOutput* pOut = (STableMetaOutput*)pMsgCtx->out;

      if (CTG_IS_META_NULL(pOut->metaType)) {
        ctgError("no tbmeta got, tbName:%s", tNameGetTableName(pName));
        (void)ctgRemoveTbMetaFromCache(pCtg, pName, false, false);  // update cache not fatal error
        CTG_ERR_JRET(CTG_ERR_CODE_TABLE_NOT_EXIST);
      }

      if (CTG_FLAG_IS_STB(flag)) {
        break;
      }

      if (CTG_IS_META_TABLE(pOut->metaType) && TSDB_SUPER_TABLE == pOut->tbMeta->tableType) {
        ctgDebug("will continue to refresh tbmeta since got stb, tbName:%s", tNameGetTableName(pName));

        taosMemoryFreeClear(pOut->tbMeta);

        CTG_RET(ctgGetTbMetaFromMnode(pCtg, pConn, pName, NULL, tReq));
      } else if (CTG_IS_META_BOTH(pOut->metaType) || CTG_IS_META_VBOTH(pOut->metaType)) {
        int32_t exist = 0;
        if (!CTG_FLAG_IS_FORCE_UPDATE(flag)) {
          SName stbName = *pName;
          tstrncpy(stbName.tname, pOut->tbName, sizeof(stbName.tname));
          SCtgTbMetaCtx stbCtx = {0};
          stbCtx.flag = flag;
          stbCtx.pName = &stbName;

          taosMemoryFreeClear(pOut->tbMeta);
          // Batch meta txn: a super table modified by this txn must be fetched with the txnId, the
          // shared cache only has its committed view.
          if (!ctgIsCachedMetaTouchedByTxn(pConn, &stbName, NULL)) {
            CTG_ERR_JRET(ctgReadTbMetaFromCache(pCtg, &stbCtx, &pOut->tbMeta));
            if (pOut->tbMeta) {
              exist = 1;
            }
          }
        }

        if (0 == exist) {
          TSWAP(pMsgCtx->lastOut, pMsgCtx->out);
          CTG_RET(ctgGetTbMetaFromMnodeImpl(pCtg, pConn, pOut->dbFName, pOut->tbName, NULL, tReq));
        }
      }
      break;
    }
    default:
      ctgError("invalid reqType %d", reqType);
      CTG_ERR_JRET(TSDB_CODE_INVALID_MSG);
  }

  STableMetaOutput* pOut = (STableMetaOutput*)pMsgCtx->out;

  if (ctgIsMetaTouchedByTxn(pConn, pOut)) {
    // Batch meta txn: for a table touched by the txn never write txn-aware (possibly overlaid, uncommitted) meta into the shared cache.
    ctgDebug("txn:%" PRId64 ", table touched by txn, skip updating shared cache", (int64_t)pConn->txnId);
  } else {
    CTG_ERR_JRET(ctgUpdateTbMetaToCache(pCtg, pOut, flag & CTG_FLAG_SYNC_OP));
  }

  if (CTG_IS_META_BOTH(pOut->metaType)) {
    TAOS_MEMCPY(pOut->tbMeta, &pOut->ctbMeta, sizeof(pOut->ctbMeta));
  }

  if (CTG_IS_META_VBOTH(pOut->metaType)) {
    if (pOut->tbMeta) {
      // pOut->tbMeta is built from the response msg (never a cache object); the merge
      // realloc's it and inserts the vchild own columns in place.
      TAOS_MEMCPY(pOut->tbMeta, pOut->vctbMeta, sizeof(SVCTableMeta));
      code = ctgMergeVctbOwnMeta(&pOut->tbMeta, pOut->vctbMeta);
      if (TSDB_CODE_SUCCESS != code) {
        queryFreeTableMeta(pOut->tbMeta);
        pOut->tbMeta = NULL;
        taosMemoryFreeClear(pOut->vctbMeta);
        goto _return;
      }
    } else  {
      // tbMeta is NULL, allocate as SVCTableMeta + colRef + tagRef
      // Note: SVCTableMeta and STableMeta have the same layout for the common fields
      int32_t colRefSize = pOut->vctbMeta->numOfColRefs * sizeof(SColRef);
      int32_t tagRefSize = pOut->vctbMeta->numOfTagRefs * sizeof(SColRef);
      int32_t allocSize = sizeof(STableMeta) + colRefSize + tagRefSize;
      pOut->tbMeta = taosMemoryRealloc(pOut->tbMeta, allocSize);
      if (pOut->tbMeta == NULL) {
        CTG_ERR_JRET(terrno);
      }
      memset(pOut->tbMeta, 0, allocSize);
      // Copy SVCTableMeta structure
      TAOS_MEMCPY(pOut->tbMeta, pOut->vctbMeta, sizeof(SVCTableMeta));
      // Degenerate meta without a schema area: own columns/tags cannot be indexed here,
      // drop them (the packed ownSchemas/ownTagSchemas areas stay inside vctbMeta and are
      // freed with it). Unreachable in practice: both VBOTH producers call
      // queryCreateTableMetaFromMsg for the stb side right after queryCreateVCTableMetaFromMsg
      // and propagate its failure, so a VBOTH output reaching here has a non-NULL tbMeta.
      // Complain loudly if that invariant ever breaks so the data loss is diagnosable.
      if (pOut->vctbMeta->numOfOwnCols > 0 || pOut->vctbMeta->numOfOwnTags > 0) {
        ctgError("vctb meta for %s carries %d own cols / %d own tags but tbMeta is NULL; dropping them",
                 pOut->ctbName, pOut->vctbMeta->numOfOwnCols, pOut->vctbMeta->numOfOwnTags);
      }
      pOut->tbMeta->numOfOwnCols = 0;
      pOut->tbMeta->ownSchemas = NULL;
      pOut->tbMeta->ownSchemaExt = NULL;
      pOut->tbMeta->numOfOwnTags = 0;
      pOut->tbMeta->ownTagSchemas = NULL;
      // guard the degenerate copies the same way as ctgHandleGetTbMetasRsp /
      // ctgHandleGetTbNamesRsp: a zero-size memcpy from a NULL source is UB
      if (colRefSize > 0 && pOut->vctbMeta->colRef) {
        pOut->tbMeta->colRef = (SColRef *)((char *)pOut->tbMeta + sizeof(STableMeta));
        TAOS_MEMCPY(pOut->tbMeta->colRef, pOut->vctbMeta->colRef, colRefSize);
      } else {
        pOut->tbMeta->colRef = NULL;
      }
      if (pOut->vctbMeta->tagRef && tagRefSize > 0) {
        pOut->tbMeta->tagRef = (SColRef *)((char *)pOut->tbMeta + sizeof(STableMeta) + colRefSize);
        TAOS_MEMCPY(pOut->tbMeta->tagRef, pOut->vctbMeta->tagRef, tagRefSize);
      } else {
        pOut->tbMeta->tagRef = NULL;
      }
      pOut->tbMeta->numOfColRefs = pOut->vctbMeta->numOfColRefs;
      pOut->tbMeta->numOfTagRefs = pOut->vctbMeta->numOfTagRefs;
      pOut->tbMeta->rversion = pOut->vctbMeta->rversion;
    }
    taosMemoryFreeClear(pOut->vctbMeta);
  }

  /*
    else if (CTG_IS_META_CTABLE(pOut->metaType)) {
      SName stbName = *pName;
      tstrncpy(stbName.tname, pOut->tbName);
      SCtgTbMetaCtx stbCtx = {0};
      stbCtx.flag = flag;
      stbCtx.pName = &stbName;

      CTG_ERR_JRET(ctgReadTbMetaFromCache(pCtg, &stbCtx, &pOut->tbMeta));
      if (NULL == pOut->tbMeta) {
        ctgDebug("stb no longer exist, stbName:%s", stbName.tname);
        CTG_ERR_JRET(ctgRelaunchGetTbMetaTask(pTask));

        return TSDB_CODE_SUCCESS;
      }

      TAOS_MEMCPY(pOut->tbMeta, &pOut->ctbMeta, sizeof(pOut->ctbMeta));
    }
  */

  TSWAP(pTask->res, pOut->tbMeta);

_return:

  if (dbCache) {
    ctgReleaseVgInfoToCache(pCtg, dbCache);
  }

  if (code) {
    ctgTaskError("Get table %d.%s.%s meta failed with error %s", pName->acctId, pName->dbname, pName->tname,
                 tstrerror(code));
  }
  if (pTask->res || code) {
    int32_t newCode = ctgHandleTaskEndByReq(tReq, code);
    if (TSDB_CODE_SUCCESS == code && TSDB_CODE_SUCCESS != newCode) {
      code = newCode;
    }
  }

  CTG_RET(code);
}

/*
 * A batch response that cannot be mapped to any fetch of its task means the
 * reply the task is waiting for will never be processed. This happens when a
 * stale or foreign reply is routed to the task, or when the task state is
 * inconsistent. Fail the task with the catalog error instead of crashing on a
 * NULL fetch or leaving the caller waiting forever. The task's result list is
 * deliberately left untouched: the task may still be under construction and a
 * concurrent launch thread owns it.
 */
static void ctgFailBatchTaskOnStaleRsp(SCtgTaskReq* tReq, int32_t code) {
  SCtgTask* pTask = tReq ? tReq->pTask : NULL;
  if (NULL == pTask || NULL == pTask->pJob) {
    return;
  }

  SCtgJob* pJob = pTask->pJob;

  if (CTG_TASK_DONE == pTask->status || NULL != pTask->res) {
    qWarn("QID:0x%" PRIx64 ", job:0x%" PRIx64
          ", task:%d(%s) received an extra unmatched batch response, msgIdx:%d, ignored",
          pJob->queryId, pJob->refId, pTask->taskId, ctgTaskTypeStr(pTask->type), tReq->msgIdx);
    return;
  }

  qError("QID:0x%" PRIx64 ", job:0x%" PRIx64
         ", task:%d(%s) has no matching fetch for a batch response, msgIdx:%d, failing the task with %s",
         pJob->queryId, pJob->refId, pTask->taskId, ctgTaskTypeStr(pTask->type), tReq->msgIdx, tstrerror(code));

  if (NULL == pTask->res) {
    pTask->res = taosArrayInit(0, sizeof(SMetaRes));
  }

  (void)ctgHandleTaskEndByReq(tReq, code);
}

int32_t ctgHandleGetTbMetasRsp(SCtgTaskReq* tReq, int32_t reqType, const SDataBuf* pMsg, int32_t rspCode) {
  int32_t           code = 0;
  SCtgDBCache*      dbCache = NULL;
  SCtgTask*         pTask = tReq->pTask;
  SCatalog*         pCtg = pTask->pJob->pCtg;
  SRequestConnInfo* pConn = &pTask->pJob->conn;
  SCtgMsgCtx*       pMsgCtx = CTG_GET_TASK_MSGCTX(pTask, tReq->msgIdx);
  SCtgTbMetasCtx*   ctx = (SCtgTbMetasCtx*)pTask->taskCtx;
  SCtgFetch*        pFetch = NULL;
  SName*            pName = NULL;
  bool              taskDone = false;

  if (NULL == pMsgCtx) {
    ctgError("fail to get task msgCtx, taskType:%d", pTask->type);
    CTG_ERR_JRET(TSDB_CODE_CTG_INTERNAL_ERROR);
  }

  pFetch = taosArrayGet(ctx->pFetchs, tReq->msgIdx);
  if (NULL == pFetch) {
    ctgError("fail to get the %dth fetch, fetchNum:%d", tReq->msgIdx, (int32_t)taosArrayGetSize(ctx->pFetchs));
    CTG_ERR_JRET(TSDB_CODE_CTG_INTERNAL_ERROR);
  }

  int32_t  flag = pFetch->flag;
  int32_t* vgId = &pFetch->vgId;
  CTG_ERR_JRET(ctgGetFetchName(ctx->pNames, pFetch, &pName));

  CTG_ERR_JRET(ctgProcessRspMsg(pMsgCtx->out, reqType, pMsg->pData, pMsg->len, rspCode, pMsgCtx->target));

  SCtgColumnRange range = {0};
  bool            hasRange = ctgParseColumnRangeRsp(pTask, pName, pMsg, &range);
  (void)hasRange;

  switch (reqType) {
    case TDMT_MND_USE_DB: {
      SUseDbOutput* pOut = (SUseDbOutput*)pMsgCtx->out;

      SVgroupInfo vgInfo = {0};
      CTG_ERR_JRET(ctgGetVgInfoFromHashValue(pCtg, &pConn->mgmtEps, pOut->dbVgroup, pName, &vgInfo));

      ctgTaskDebug("tb:%s, will refresh tbmeta, not supposed to be stb, flag:%d", tNameGetTableName(pName), flag);

      *vgId = vgInfo.vgId;
      CTG_ERR_JRET(ctgGetTbMetaFromVnode(pCtg, pConn, pName, &vgInfo, NULL, tReq));

      return TSDB_CODE_SUCCESS;
    }
    case TDMT_MND_TABLE_META: {
      STableMetaOutput* pOut = (STableMetaOutput*)pMsgCtx->out;

      if (CTG_IS_META_NULL(pOut->metaType)) {
        if (CTG_FLAG_IS_STB(flag)) {
          char dbFName[TSDB_DB_FNAME_LEN] = {0};
          (void)tNameGetFullDbName(pName, dbFName);

          CTG_ERR_RET(ctgAcquireVgInfoFromCache(pCtg, dbFName, &dbCache));
          if (NULL != dbCache) {
            SVgroupInfo vgInfo = {0};
            CTG_ERR_JRET(ctgGetVgInfoFromHashValue(pCtg, &pConn->mgmtEps, dbCache->vgCache.vgInfo, pName, &vgInfo));

            ctgTaskDebug("will refresh tbmeta, supposed to be stb, tbName:%s, flag:%d", tNameGetTableName(pName), flag);

            *vgId = vgInfo.vgId;
            CTG_ERR_JRET(ctgGetTbMetaFromVnode(pCtg, pConn, pName, &vgInfo, NULL, tReq));

            ctgReleaseVgInfoToCache(pCtg, dbCache);
            dbCache = NULL;
          } else {
            SBuildUseDBInput input = {0};

            tstrncpy(input.db, dbFName, tListLen(input.db));
            input.vgVersion = CTG_DEFAULT_INVALID_VERSION;

            CTG_ERR_JRET(ctgGetDBVgInfoFromMnode(pCtg, pConn, &input, NULL, tReq));
          }

          return TSDB_CODE_SUCCESS;
        }

        ctgTaskError("no tbmeta got, tbName:%s", tNameGetTableName(pName));
        (void)ctgRemoveTbMetaFromCache(pCtg, pName, false, false);  // cache update not fatal error

        CTG_ERR_JRET(CTG_ERR_CODE_TABLE_NOT_EXIST);
      }

      if (pMsgCtx->lastOut) {
        TSWAP(pMsgCtx->out, pMsgCtx->lastOut);
        STableMetaOutput* pLastOut = (STableMetaOutput*)pMsgCtx->out;
        TSWAP(pLastOut->tbMeta, pOut->tbMeta);
      }

      if (CTG_IS_META_TABLE(pOut->metaType) && NULL != pOut->tbMeta &&
          TSDB_SUPER_TABLE == pOut->tbMeta->tableType && !pOut->tbMeta->virtualStb) {
        bool    launched = false;
        int32_t sampleCode = ctgFetchStableSampleFromVnode(pTask, tReq, pName, flag, &launched);
        if (TSDB_CODE_SUCCESS != sampleCode) {
          CTG_ERR_JRET(sampleCode);
        }
        if (launched) {
          return TSDB_CODE_SUCCESS;
        }
      }

      break;
    }
    case TDMT_VND_TABLE_META: {
      STableMetaOutput* pOut = (STableMetaOutput*)pMsgCtx->out;

      if (CTG_IS_META_NULL(pOut->metaType)) {
        ctgTaskError("no tbmeta got, tbName:%s", tNameGetTableName(pName));
        (void)ctgRemoveTbMetaFromCache(pCtg, pName, false, false);  // cache update not fatal error
        CTG_ERR_JRET(CTG_ERR_CODE_TABLE_NOT_EXIST);
      }

      if (CTG_FLAG_IS_STB(flag)) {
        break;
      }

      if (CTG_IS_META_TABLE(pOut->metaType) && TSDB_SUPER_TABLE == pOut->tbMeta->tableType) {
        ctgTaskDebug("will continue to refresh tbmeta since got stb, tbName:%s", tNameGetTableName(pName));

        taosMemoryFreeClear(pOut->tbMeta);

        CTG_RET(ctgGetTbMetaFromMnode(pCtg, pConn, pName, NULL, tReq));
      } else if (CTG_IS_META_BOTH(pOut->metaType) || CTG_IS_META_VBOTH(pOut->metaType)) {
        int32_t exist = 0;
        if (!CTG_FLAG_IS_FORCE_UPDATE(flag)) {
          SName stbName = *pName;
          tstrncpy(stbName.tname, pOut->tbName, tListLen(stbName.tname));
          SCtgTbMetaCtx stbCtx = {0};
          stbCtx.flag = flag;
          stbCtx.pName = &stbName;

          STableMeta* stbMeta = NULL;
          if (!ctgIsCachedMetaTouchedByTxn(pConn, &stbName, NULL)) {
            CTG_ERR_JRET(ctgReadTbMetaFromCache(pCtg, &stbCtx, &stbMeta));
          }
          if (stbMeta && stbMeta->sversion >= pOut->tbMeta->sversion) {
            ctgTaskDebug("use cached stb meta, tbName:%s", tNameGetTableName(pName));
            exist = 1;
            taosMemoryFreeClear(stbMeta);
          } else {
            ctgTaskDebug("need to get/update stb meta, tbName:%s", tNameGetTableName(pName));
            taosMemoryFreeClear(pOut->tbMeta);
            taosMemoryFreeClear(stbMeta);
          }
        }

        if (0 == exist) {
          TSWAP(pMsgCtx->lastOut, pMsgCtx->out);
          CTG_RET(ctgGetTbMetaFromMnodeImpl(pCtg, pConn, pOut->dbFName, pOut->tbName, NULL, tReq));
        }
      }
      break;
    }
    default:
      ctgTaskError("invalid reqType %d", reqType);
      CTG_ERR_JRET(TSDB_CODE_INVALID_MSG);
  }

  STableMetaOutput* pOut = (STableMetaOutput*)pMsgCtx->out;

  if (ctgIsMetaTouchedByTxn(pConn, pOut)) {
    // Batch meta txn: for a table touched by the txn never write txn-aware (possibly overlaid, uncommitted) meta into the shared cache.
    ctgDebug("txn:%" PRId64 ", table touched by txn, skip updating shared cache", (int64_t)pConn->txnId);
  } else {
    (void)ctgUpdateTbMetaToCache(pCtg, pOut, false);  // cache update not fatal error
  }

  if (CTG_IS_META_BOTH(pOut->metaType)) {
    TAOS_MEMCPY(pOut->tbMeta, &pOut->ctbMeta, sizeof(pOut->ctbMeta));
  }

  if (CTG_IS_META_VBOTH(pOut->metaType)) {
    ctgTaskDebug("MetasRsp VBOTH: vctb tagRef=%p numOfTagRefs=%d tbMeta=%p",
                 pOut->vctbMeta->tagRef, pOut->vctbMeta->numOfTagRefs, pOut->tbMeta);
    if (pOut->tbMeta) {
      // pOut->tbMeta is built from the response msg (never a cache object); the merge
      // realloc's it and inserts the vchild own columns in place.
      TAOS_MEMCPY(pOut->tbMeta, pOut->vctbMeta, sizeof(SVCTableMeta));
      code = ctgMergeVctbOwnMeta(&pOut->tbMeta, pOut->vctbMeta);
      if (TSDB_CODE_SUCCESS != code) {
        queryFreeTableMeta(pOut->tbMeta);
        pOut->tbMeta = NULL;
        taosMemoryFreeClear(pOut->vctbMeta);
        goto _return;
      }
    } else  {
      // tbMeta is NULL, allocate as SVCTableMeta + colRef + tagRef
      int32_t colRefSize = pOut->vctbMeta->numOfColRefs * sizeof(SColRef);
      int32_t tagRefSize = pOut->vctbMeta->numOfTagRefs * sizeof(SColRef);
      pOut->tbMeta = taosMemoryRealloc(pOut->tbMeta, sizeof(STableMeta) + colRefSize + tagRefSize);
      if (pOut->tbMeta == NULL) {
        CTG_ERR_JRET(terrno);
      }
      memset(pOut->tbMeta, 0, sizeof(STableMeta) + colRefSize + tagRefSize);
      TAOS_MEMCPY(pOut->tbMeta, pOut->vctbMeta, sizeof(SVCTableMeta));
      // Degenerate meta without a schema area: own columns/tags cannot be indexed here,
      // drop them (the packed ownSchemas/ownTagSchemas areas stay inside vctbMeta and are
      // freed with it).
      if (pOut->vctbMeta->numOfOwnCols > 0 || pOut->vctbMeta->numOfOwnTags > 0) {
        ctgError("vctb meta for %s carries %d own cols / %d own tags but tbMeta is NULL; dropping them",
                 pOut->ctbName, pOut->vctbMeta->numOfOwnCols, pOut->vctbMeta->numOfOwnTags);
      }
      pOut->tbMeta->numOfOwnCols = 0;
      pOut->tbMeta->ownSchemas = NULL;
      pOut->tbMeta->ownSchemaExt = NULL;
      pOut->tbMeta->numOfOwnTags = 0;
      pOut->tbMeta->ownTagSchemas = NULL;
      // same as ctgHandleGetTbMetaRsp: a zero-ref meta reports colRef == NULL
      // instead of a non-NULL in-block pointer
      if (colRefSize > 0 && pOut->vctbMeta->colRef) {
        pOut->tbMeta->colRef = (SColRef *)((char *)pOut->tbMeta + sizeof(STableMeta));
        TAOS_MEMCPY(pOut->tbMeta->colRef, pOut->vctbMeta->colRef, colRefSize);
      } else {
        pOut->tbMeta->colRef = NULL;
      }
      if (pOut->vctbMeta->tagRef && tagRefSize > 0) {
        pOut->tbMeta->tagRef = (SColRef *)((char *)pOut->tbMeta + sizeof(STableMeta) + colRefSize);
        TAOS_MEMCPY(pOut->tbMeta->tagRef, pOut->vctbMeta->tagRef, tagRefSize);
      } else {
        pOut->tbMeta->tagRef = NULL;
      }
      pOut->tbMeta->numOfColRefs = pOut->vctbMeta->numOfColRefs;
      pOut->tbMeta->numOfTagRefs = pOut->vctbMeta->numOfTagRefs;
      pOut->tbMeta->rversion = pOut->vctbMeta->rversion;
    }
    taosMemoryFreeClear(pOut->vctbMeta);
  }
  /*
    else if (CTG_IS_META_CTABLE(pOut->metaType)) {
      SName stbName = *pName;
      tstrncpy(stbName.tname, pOut->tbName);
      SCtgTbMetaCtx stbCtx = {0};
      stbCtx.flag = flag;
      stbCtx.pName = &stbName;

      CTG_ERR_JRET(ctgReadTbMetaFromCache(pCtg, &stbCtx, &pOut->tbMeta));
      if (NULL == pOut->tbMeta) {
        ctgDebug("stb no longer exist, stbName:%s", stbName.tname);
        CTG_ERR_JRET(ctgRelaunchGetTbMetaTask(pTask));

        return TSDB_CODE_SUCCESS;
      }

      TAOS_MEMCPY(pOut->tbMeta, &pOut->ctbMeta, sizeof(pOut->ctbMeta));
    }
  */

  SMetaRes* pRes = taosArrayGet(ctx->pResList, pFetch->resIdx);
  if (NULL == pRes) {
    ctgTaskError("fail to get the %dth res in pResList, resNum:%d", pFetch->resIdx,
                 (int32_t)taosArrayGetSize(ctx->pResList));
    CTG_ERR_JRET(TSDB_CODE_CTG_INTERNAL_ERROR);
  }

  pRes->code = 0;
  pRes->pRes = pOut->tbMeta;
  pOut->tbMeta = NULL;
  pOut->vctbMeta = NULL;
  if (0 == atomic_sub_fetch_32(&ctx->fetchNum, 1)) {
    TSWAP(pTask->res, ctx->pResList);
    taskDone = true;
  }

_return:

  if (dbCache) {
    ctgReleaseVgInfoToCache(pCtg, dbCache);
  }

  if (code) {
    if (NULL == pFetch) {
      ctgTaskError("Get table meta failed with error %s, no fetch for msgIdx:%d, fetchNum:%d, msgCtxNum:%d, resNum:%d",
                   tstrerror(code), tReq->msgIdx, (int32_t)taosArrayGetSize(ctx->pFetchs),
                   (int32_t)taosArrayGetSize(pTask->msgCtxs), (int32_t)taosArrayGetSize(ctx->pResList));
      ctgFailBatchTaskOnStaleRsp(tReq, code);
      CTG_RET(code);
    }

    SMetaRes* pRes = taosArrayGet(ctx->pResList, pFetch->resIdx);
    if (NULL == pRes) {
      ctgTaskError("fail to get the %dth res in pResList, resNum:%d", pFetch->resIdx,
                   (int32_t)taosArrayGetSize(ctx->pResList));
    } else {
      pRes->code = code;
      pRes->pRes = NULL;
      if (NULL != pName) {
        ctgTaskError("Get table %d.%s.%s meta failed with error %s", pName->acctId, pName->dbname, pName->tname,
                     tstrerror(code));
      }
      if (pTask->subTask && ctgDeferMissingVStbSource(pTask->pJob, code)) {
        // The parent needs all per-table results even if the last reply reports a missing source.
        code = TSDB_CODE_SUCCESS;
      }
      if (0 == atomic_sub_fetch_32(&ctx->fetchNum, 1)) {
        TSWAP(pTask->res, ctx->pResList);
        taskDone = true;
      }
    }
  }

  if (pTask->res && taskDone) {
    int32_t newCode = ctgHandleTaskEndByReq(tReq, code);
    if (newCode && TSDB_CODE_SUCCESS == code) {
      code = newCode;
    }
  }

  CTG_RET(code);
}

static int32_t ctgTbNameRspCodePriority(int32_t code) {
  if (TSDB_CODE_SUCCESS == code) {
    return 0;
  }

  if (NEED_CLIENT_RM_TBLMETA_ERROR(code)) {
    return 1;
  }

  if (NEED_CLIENT_REFRESH_VG_ERROR(code)) {
    return 2;
  }

  return 3;
}

static void ctgUpdateTbNameRspCode(SMetaRes* pRes, int32_t code) {
  if (NULL != pRes->pRes) {
    return;
  }

  if (ctgTbNameRspCodePriority(code) > ctgTbNameRspCodePriority(pRes->code)) {
    pRes->code = code;
  }
}

static int32_t ctgGetTbNamesRspCode(const SCtgTbNamesCtx* pCtx) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t resNum = taosArrayGetSize(pCtx->pResList);

  for (int32_t i = 0; i < resNum; ++i) {
    SMetaRes* pRes = taosArrayGet(pCtx->pResList, i);
    if (NULL == pRes) {
      return TSDB_CODE_CTG_INTERNAL_ERROR;
    }

    if (ctgTbNameRspCodePriority(pRes->code) > ctgTbNameRspCodePriority(code)) {
      code = pRes->code;
    }
  }

  return code;
}

static int32_t ctgFetchTbNameFromVgroups(SCtgTaskReq* tReq, SName* pName, int32_t flag, SArray* pVgArray) {
  SCtgTask*         pTask = tReq->pTask;
  SCatalog*         pCtg = pTask->pJob->pCtg;
  SRequestConnInfo* pConn = &pTask->pJob->conn;
  SCtgTbNamesCtx*   ctx = (SCtgTbNamesCtx*)pTask->taskCtx;
  int32_t           vgSize = taosArrayGetSize(pVgArray);

  if (vgSize <= 0) {
    ctgTaskError("no vgroup got, dbName:%s", pName->dbname);
    CTG_ERR_RET(TSDB_CODE_CTG_INTERNAL_ERROR);
  }

  for (int32_t i = 0; i < vgSize; ++i) {
    SVgroupInfo* vgInfo = TARRAY_GET_ELEM(pVgArray, i);
    if (NULL == vgInfo) {
      ctgTaskError("fail to get the %dth vgInfo, vgSize:%d", i, vgSize);
      CTG_ERR_RET(TSDB_CODE_CTG_INTERNAL_ERROR);
    }

    ctgTaskDebug("tb:%s, will fetch table name by uid, flag:%d, vgId:%d", tNameGetTableName(pName), flag,
                 vgInfo->vgId);
    if (i > 0) atomic_add_fetch_32(&ctx->fetchNum, 1);
    CTG_ERR_RET(ctgGetTbMetaFromVnode(pCtg, pConn, pName, vgInfo, NULL, tReq));
  }

  return TSDB_CODE_SUCCESS;
}

static int32_t ctgHandleGetTbNamesRsp(SCtgTaskReq* tReq, int32_t reqType, const SDataBuf* pMsg, int32_t rspCode) {
  int32_t           code = 0;
  SCtgDBCache*      dbCache = NULL;
  SCtgTask*         pTask = tReq->pTask;
  SCatalog*         pCtg = pTask->pJob->pCtg;
  SRequestConnInfo* pConn = &pTask->pJob->conn;
  SCtgMsgCtx*       pMsgCtx = CTG_GET_TASK_MSGCTX(pTask, tReq->msgIdx);
  SCtgTbNamesCtx*   ctx = (SCtgTbNamesCtx*)pTask->taskCtx;
  SCtgFetch*        pFetch = NULL;
  SName*            pName = NULL;
  bool              taskDone = false;
  bool              lock = false;
  int32_t           taskCode = TSDB_CODE_SUCCESS;

  if (NULL == pMsgCtx) {
    ctgError("fail to get task msgCtx, taskType:%d", pTask->type);
    CTG_ERR_JRET(TSDB_CODE_CTG_INTERNAL_ERROR);
  }

  pFetch = taosArrayGet(ctx->pFetchs, tReq->msgIdx);
  if (NULL == pFetch) {
    ctgError("fail to get the %dth fetch, fetchNum:%d", tReq->msgIdx, (int32_t)taosArrayGetSize(ctx->pFetchs));
    CTG_ERR_JRET(TSDB_CODE_CTG_INTERNAL_ERROR);
  }

  int32_t  flag = pFetch->flag;
  int32_t* vgId = &pFetch->vgId;
  CTG_ERR_JRET(ctgGetFetchName(ctx->pNames, pFetch, &pName));

  // A whole-batch failure has no subresponse type. Preserve UID fanout locking
  // and result aggregation using the type saved when the request was sent.
  if (reqType == -1) {
    reqType = pMsgCtx->reqType;
  }

  if (reqType == TDMT_VND_TABLE_NAME) {
    taosWLockLatch(&ctx->lock);
    lock = true;
  }

  CTG_ERR_JRET(ctgProcessRspMsg(pMsgCtx->out, reqType, pMsg->pData, pMsg->len, rspCode, pMsgCtx->target));

  switch (reqType) {
    case TDMT_MND_USE_DB: {
      SUseDbOutput* pOut = (SUseDbOutput*)pMsgCtx->out;
      CTG_ERR_RET(ctgMakeVgArray(pOut->dbVgroup, pName->dbname, false));
      SArray* pVgArray = NULL;
      TSWAP(pVgArray, pOut->dbVgroup->vgArray);
      code = ctgFetchTbNameFromVgroups(tReq, pName, flag, pVgArray);
      taosArrayDestroy(pVgArray);
      CTG_ERR_JRET(code);

      return TSDB_CODE_SUCCESS;
    }
    case TDMT_MND_TABLE_META: {
      STableMetaOutput* pOut = (STableMetaOutput*)pMsgCtx->out;

      if (CTG_IS_META_NULL(pOut->metaType)) {
        if (CTG_FLAG_IS_STB(flag)) {
          char dbFName[TSDB_DB_FNAME_LEN] = {0};
          (void)tNameGetFullDbName(pName, dbFName);

          CTG_ERR_RET(ctgAcquireVgInfoFromCache(pCtg, dbFName, &dbCache));
          if (NULL != dbCache) {
            SVgroupInfo vgInfo = {0};
            CTG_ERR_JRET(ctgGetVgInfoFromHashValue(pCtg, &pConn->mgmtEps, dbCache->vgCache.vgInfo, pName, &vgInfo));

            ctgTaskDebug("will refresh tbmeta, supposed to be stb, tbName:%s, flag:%d", tNameGetTableName(pName), flag);

            *vgId = vgInfo.vgId;
            CTG_ERR_JRET(ctgGetTbMetaFromVnode(pCtg, pConn, pName, &vgInfo, NULL, tReq));

            ctgReleaseVgInfoToCache(pCtg, dbCache);
            dbCache = NULL;
          } else {
            SBuildUseDBInput input = {0};

            tstrncpy(input.db, dbFName, tListLen(input.db));
            input.vgVersion = CTG_DEFAULT_INVALID_VERSION;

            CTG_ERR_JRET(ctgGetDBVgInfoFromMnode(pCtg, pConn, &input, NULL, tReq));
          }

          return TSDB_CODE_SUCCESS;
        }

        ctgTaskError("no tbmeta got, tbName:%s", tNameGetTableName(pName));
        (void)ctgRemoveTbMetaFromCache(pCtg, pName, false, false);  // cache update not fatal error

        CTG_ERR_JRET(CTG_ERR_CODE_TABLE_NOT_EXIST);
      }

      if (pMsgCtx->lastOut) {
        TSWAP(pMsgCtx->out, pMsgCtx->lastOut);
        STableMetaOutput* pLastOut = (STableMetaOutput*)pMsgCtx->out;
        TSWAP(pLastOut->tbMeta, pOut->tbMeta);
      }

      break;
    }
    case TDMT_VND_TABLE_NAME: {
      STableMetaOutput* pOut = (STableMetaOutput*)pMsgCtx->out;

      if (CTG_IS_META_NULL(pOut->metaType)) {
        ctgTaskError("no tbmeta got, tbName:%s", tNameGetTableName(pName));
        CTG_ERR_JRET(CTG_ERR_CODE_TABLE_NOT_EXIST);
      }

      break;
    }
    default:
      ctgTaskError("invalid reqType %d", reqType);
      CTG_ERR_JRET(TSDB_CODE_INVALID_MSG);
  }

  STableMetaOutput* pOut = (STableMetaOutput*)pMsgCtx->out;
  if (CTG_IS_META_BOTH(pOut->metaType)) {
    TAOS_MEMCPY(pOut->tbMeta, &pOut->ctbMeta, sizeof(pOut->ctbMeta));
  }

  if (CTG_IS_META_VBOTH(pOut->metaType)) {
    if (pOut->tbMeta) {
      // pOut->tbMeta is built from the response msg (never a cache object); the merge
      // realloc's it and inserts the vchild own columns in place.
      TAOS_MEMCPY(pOut->tbMeta, pOut->vctbMeta, sizeof(SVCTableMeta));
      code = ctgMergeVctbOwnMeta(&pOut->tbMeta, pOut->vctbMeta);
      if (TSDB_CODE_SUCCESS != code) {
        queryFreeTableMeta(pOut->tbMeta);
        pOut->tbMeta = NULL;
        taosMemoryFreeClear(pOut->vctbMeta);
        goto _return;
      }
    } else  {
      int32_t colRefSize = pOut->vctbMeta->numOfColRefs * sizeof(SColRef);
      int32_t tagRefSize = pOut->vctbMeta->numOfTagRefs * sizeof(SColRef);
      pOut->tbMeta = taosMemoryRealloc(pOut->tbMeta, sizeof(STableMeta) + colRefSize + tagRefSize);
      if (pOut->tbMeta == NULL) {
        CTG_ERR_JRET(terrno);
      }
      memset(pOut->tbMeta, 0, sizeof(STableMeta) + colRefSize + tagRefSize);
      TAOS_MEMCPY(pOut->tbMeta, pOut->vctbMeta, sizeof(SVCTableMeta));
      // Degenerate meta without a schema area: own columns/tags cannot be indexed here,
      // drop them (the packed ownSchemas/ownTagSchemas areas stay inside vctbMeta and are
      // freed with it).
      if (pOut->vctbMeta->numOfOwnCols > 0 || pOut->vctbMeta->numOfOwnTags > 0) {
        ctgError("vctb meta for %s carries %d own cols / %d own tags but tbMeta is NULL; dropping them",
                 pOut->ctbName, pOut->vctbMeta->numOfOwnCols, pOut->vctbMeta->numOfOwnTags);
      }
      pOut->tbMeta->numOfOwnCols = 0;
      pOut->tbMeta->ownSchemas = NULL;
      pOut->tbMeta->ownSchemaExt = NULL;
      pOut->tbMeta->numOfOwnTags = 0;
      pOut->tbMeta->ownTagSchemas = NULL;
      // same as ctgHandleGetTbMetaRsp: a zero-ref meta reports colRef == NULL
      // instead of a non-NULL in-block pointer
      if (colRefSize > 0 && pOut->vctbMeta->colRef) {
        pOut->tbMeta->colRef = (SColRef *)((char *)pOut->tbMeta + sizeof(STableMeta));
        TAOS_MEMCPY(pOut->tbMeta->colRef, pOut->vctbMeta->colRef, colRefSize);
      } else {
        pOut->tbMeta->colRef = NULL;
      }
      if (pOut->vctbMeta->tagRef && tagRefSize > 0) {
        pOut->tbMeta->tagRef = (SColRef *)((char *)pOut->tbMeta + sizeof(STableMeta) + colRefSize);
        TAOS_MEMCPY(pOut->tbMeta->tagRef, pOut->vctbMeta->tagRef, tagRefSize);
      } else {
        pOut->tbMeta->tagRef = NULL;
      }
      pOut->tbMeta->numOfColRefs = pOut->vctbMeta->numOfColRefs;
      pOut->tbMeta->numOfTagRefs = pOut->vctbMeta->numOfTagRefs;
      pOut->tbMeta->rversion = pOut->vctbMeta->rversion;
    }

    int32_t metaSize = TABLE_META_FULL_SIZE(pOut->tbMeta);
    int32_t tbNameSize = strlen(pOut->ctbName) + 1;
    STableMeta *pTbMeta = taosMemoryRealloc(pOut->tbMeta, metaSize + tbNameSize);
    if (NULL == pTbMeta) {
      CTG_ERR_JRET(terrno);
    }
    pOut->tbMeta = pTbMeta;
    tableMetaResetPointers(pOut->tbMeta);
    tstrncpy((char*)pOut->tbMeta + metaSize, pOut->ctbName, tbNameSize);
    taosMemoryFreeClear(pOut->vctbMeta);
  }

  SMetaRes* pRes = taosArrayGet(ctx->pResList, pFetch->resIdx);
  if (NULL == pRes) {
    ctgTaskError("fail to get the %dth res in pResList, resNum:%d", pFetch->resIdx,
                 (int32_t)taosArrayGetSize(ctx->pResList));
    CTG_ERR_JRET(TSDB_CODE_CTG_INTERNAL_ERROR);
  }

  if (!pRes->pRes) {
    pRes->code = 0;
    pRes->pRes = pOut->tbMeta;
    taosMemoryFreeClear(pOut->vctbMeta);
    pOut->tbMeta = NULL;
  } else {
    taosMemoryFreeClear(pOut->vctbMeta);
    taosMemoryFreeClear(pOut->tbMeta);
  }

  if (0 == atomic_sub_fetch_32(&ctx->fetchNum, 1)) {
    taskCode = ctgGetTbNamesRspCode(ctx);
    TSWAP(pTask->res, ctx->pResList);
    taskDone = true;
  }

_return:
  if (dbCache) {
    ctgReleaseVgInfoToCache(pCtg, dbCache);
  }

  if (code) {
    if (NULL == pFetch) {
      ctgTaskError("Get table name failed with error %s, no fetch for msgIdx:%d, fetchNum:%d, msgCtxNum:%d, resNum:%d",
                   tstrerror(code), tReq->msgIdx, (int32_t)taosArrayGetSize(ctx->pFetchs),
                   (int32_t)taosArrayGetSize(pTask->msgCtxs), (int32_t)taosArrayGetSize(ctx->pResList));
      ctgFailBatchTaskOnStaleRsp(tReq, code);
      CTG_RET(code);
    }

    SMetaRes* pRes = taosArrayGet(ctx->pResList, pFetch->resIdx);
    if (NULL == pRes) {
      ctgTaskError("fail to get the %dth res in pResList, resNum:%d", pFetch->resIdx,
                   (int32_t)taosArrayGetSize(ctx->pResList));
    } else {
      if (TDMT_VND_TABLE_NAME == reqType) {
        ctgUpdateTbNameRspCode(pRes, code);
      } else {
        pRes->pRes = NULL;
        pRes->code = code;
      }
      if (0 == atomic_sub_fetch_32(&ctx->fetchNum, 1)) {
        taskCode = ctgGetTbNamesRspCode(ctx);
        TSWAP(pTask->res, ctx->pResList);
        taskDone = true;
      }
      if (taskDone == true && NULL != pName) {
        ctgTaskError("Get table %d.%s.%s meta failed with error %s", pName->acctId, pName->dbname, pName->tname,
                     tstrerror(code));
      }
    }
  }

  if (pTask->res && taskDone) {
    int32_t newCode = ctgHandleTaskEndByReq(tReq, taskCode);
    if (newCode && TSDB_CODE_SUCCESS == code) {
      code = newCode;
    }
  }

  if (lock) {
    taosWUnLockLatch(&ctx->lock);
  }

  CTG_RET(code);
}

int32_t ctgHandleGetDbVgRsp(SCtgTaskReq* tReq, int32_t reqType, const SDataBuf* pMsg, int32_t rspCode) {
  int32_t      code = 0;
  SCtgTask*    pTask = tReq->pTask;
  SCtgDbVgCtx* ctx = (SCtgDbVgCtx*)pTask->taskCtx;
  SCatalog*    pCtg = pTask->pJob->pCtg;
  int32_t      newCode = TSDB_CODE_SUCCESS;

  CTG_ERR_JRET(ctgProcessRspMsg(pTask->msgCtx.out, reqType, pMsg->pData, pMsg->len, rspCode, pTask->msgCtx.target));

  switch (reqType) {
    case TDMT_MND_USE_DB: {
      SUseDbOutput* pOut = (SUseDbOutput*)pTask->msgCtx.out;
      SDBVgInfo*    pDb = NULL;

      CTG_ERR_JRET(ctgGenerateVgList(pCtg, pOut->dbVgroup->vgHash, (SArray**)&pTask->res, ctx->dbFName));

      CTG_ERR_JRET(cloneDbVgInfo(pOut->dbVgroup, &pDb));
      CTG_ERR_JRET(ctgUpdateVgroupEnqueue(pCtg, ctx->dbFName, pOut->dbId, pDb, false));

      break;
    }
    default:
      ctgError("invalid reqType %d", reqType);
      CTG_ERR_JRET(TSDB_CODE_INVALID_MSG);
  }

_return:

  newCode = ctgHandleTaskEndByReq(tReq, code);
  if (newCode && TSDB_CODE_SUCCESS == code) {
    code = newCode;
  }

  CTG_RET(code);
}

int32_t ctgHandleGetTbHashRsp(SCtgTaskReq* tReq, int32_t reqType, const SDataBuf* pMsg, int32_t rspCode) {
  int32_t        code = 0;
  SCtgTask*      pTask = tReq->pTask;
  SCtgTbHashCtx* ctx = (SCtgTbHashCtx*)pTask->taskCtx;
  SCatalog*      pCtg = pTask->pJob->pCtg;
  int32_t        newCode = TSDB_CODE_SUCCESS;

  CTG_ERR_JRET(ctgProcessRspMsg(pTask->msgCtx.out, reqType, pMsg->pData, pMsg->len, rspCode, pTask->msgCtx.target));

  switch (reqType) {
    case TDMT_MND_USE_DB: {
      SUseDbOutput* pOut = (SUseDbOutput*)pTask->msgCtx.out;

      pTask->res = taosMemoryMalloc(sizeof(SVgroupInfo));
      if (NULL == pTask->res) {
        CTG_ERR_JRET(terrno);
      }

      CTG_ERR_JRET(ctgGetVgInfoFromHashValue(pCtg, &pTask->pJob->conn.mgmtEps, pOut->dbVgroup, ctx->pName,
                                             (SVgroupInfo*)pTask->res));

      CTG_ERR_JRET(ctgUpdateVgroupEnqueue(pCtg, ctx->dbFName, pOut->dbId, pOut->dbVgroup, false));
      pOut->dbVgroup = NULL;

      break;
    }
    default:
      ctgError("invalid reqType %d", reqType);
      CTG_ERR_JRET(TSDB_CODE_INVALID_MSG);
  }

_return:

  newCode = ctgHandleTaskEndByReq(tReq, code);
  if (newCode && TSDB_CODE_SUCCESS == code) {
    code = newCode;
  }

  CTG_RET(code);
}

int32_t ctgHandleGetTbHashsRsp(SCtgTaskReq* tReq, int32_t reqType, const SDataBuf* pMsg, int32_t rspCode) {
  int32_t         code = 0;
  SCtgTask*       pTask = tReq->pTask;
  SCtgTbHashsCtx* ctx = (SCtgTbHashsCtx*)pTask->taskCtx;
  SCatalog*       pCtg = pTask->pJob->pCtg;
  SCtgFetch*      pFetch = NULL;
  bool            taskDone = false;
  SCtgMsgCtx*     pMsgCtx = CTG_GET_TASK_MSGCTX(pTask, tReq->msgIdx);
  if (NULL == pMsgCtx) {
    ctgError("fail to get task msgCtx, taskType:%d", pTask->type);
    CTG_ERR_JRET(TSDB_CODE_CTG_INTERNAL_ERROR);
  }

  pFetch = taosArrayGet(ctx->pFetchs, tReq->msgIdx);
  if (NULL == pFetch) {
    ctgError("fail to get the %dth fetch, fetchNum:%d", tReq->msgIdx, (int32_t)taosArrayGetSize(ctx->pFetchs));
    CTG_ERR_JRET(TSDB_CODE_CTG_INTERNAL_ERROR);
  }

  CTG_ERR_JRET(ctgProcessRspMsg(pMsgCtx->out, reqType, pMsg->pData, pMsg->len, rspCode, pMsgCtx->target));

  switch (reqType) {
    case TDMT_MND_USE_DB: {
      SUseDbOutput* pOut = (SUseDbOutput*)pMsgCtx->out;

      STablesReq* pReq = taosArrayGet(ctx->pNames, pFetch->dbIdx);
      if (NULL == pReq) {
        ctgError("fail to get the %dth tb in ctx->pNames, reqNum:%d", pFetch->dbIdx,
                 (int32_t)taosArrayGetSize(ctx->pNames));
        CTG_ERR_JRET(TSDB_CODE_CTG_INTERNAL_ERROR);
      }

      CTG_ERR_JRET(ctgGetVgInfosFromHashValue(pCtg, &pTask->pJob->conn.mgmtEps, tReq, pOut->dbVgroup, ctx,
                                              pMsgCtx->target, pReq->pTables, true));

      CTG_ERR_JRET(ctgUpdateVgroupEnqueue(pCtg, pMsgCtx->target, pOut->dbId, pOut->dbVgroup, false));
      pOut->dbVgroup = NULL;

      break;
    }
    default:
      ctgError("invalid reqType %d", reqType);
      CTG_ERR_JRET(TSDB_CODE_INVALID_MSG);
  }

  if (0 == atomic_sub_fetch_32(&ctx->fetchNum, 1)) {
    TSWAP(pTask->res, ctx->pResList);
    taskDone = true;
  }

_return:

  if (code) {
    if (NULL == pFetch) {
      ctgError("Get table hash failed with error %s, no fetch for msgIdx:%d, fetchNum:%d, msgCtxNum:%d, resNum:%d",
               tstrerror(code), tReq->msgIdx, (int32_t)taosArrayGetSize(ctx->pFetchs),
               (int32_t)taosArrayGetSize(pTask->msgCtxs), (int32_t)taosArrayGetSize(ctx->pResList));
      ctgFailBatchTaskOnStaleRsp(tReq, code);
      CTG_RET(code);
    }

    STablesReq* pReq = taosArrayGet(ctx->pNames, pFetch->dbIdx);
    if (NULL == pReq) {
      ctgError("fail to get the %dth tb in ctx->pNames, reqNum:%d", pFetch->dbIdx,
               (int32_t)taosArrayGetSize(ctx->pNames));
    } else {
      int32_t num = taosArrayGetSize(pReq->pTables);
      for (int32_t i = 0; i < num; ++i) {
        SMetaRes* pRes = taosArrayGet(ctx->pResList, pFetch->resIdx + i);
        if (NULL == pRes) {
          ctgError("fail to get the %dth res in ctx->pResList, resNum:%d", pFetch->resIdx + i,
                   (int32_t)taosArrayGetSize(ctx->pResList));
        } else {
          pRes->code = code;
          pRes->pRes = NULL;
        }
      }

      if (0 == atomic_sub_fetch_32(&ctx->fetchNum, 1)) {
        TSWAP(pTask->res, ctx->pResList);
        taskDone = true;
      }
    }
  }

  if (pTask->res && taskDone) {
    int32_t newCode = ctgHandleTaskEndByReq(tReq, code);
    if (newCode && TSDB_CODE_SUCCESS == code) {
      code = newCode;
    }
  }

  CTG_RET(code);
}

int32_t ctgHandleGetTbIndexRsp(SCtgTaskReq* tReq, int32_t reqType, const SDataBuf* pMsg, int32_t rspCode) {
  int32_t   code = 0;
  SCtgTask* pTask = tReq->pTask;
  int32_t   newCode = TSDB_CODE_SUCCESS;

  CTG_ERR_JRET(ctgProcessRspMsg(pTask->msgCtx.out, reqType, pMsg->pData, pMsg->len, rspCode, pTask->msgCtx.target));

  STableIndex* pOut = (STableIndex*)pTask->msgCtx.out;
  SArray*      pInfo = NULL;
  CTG_ERR_JRET(ctgCloneTableIndex(pOut->pIndex, &pInfo));
  pTask->res = pInfo;

  CTG_ERR_JRET(ctgUpdateTbIndexEnqueue(pTask->pJob->pCtg, (STableIndex**)&pTask->msgCtx.out, false));

_return:

  if (TSDB_CODE_MND_DB_INDEX_NOT_EXIST == code) {
    code = TSDB_CODE_SUCCESS;
  }

  newCode = ctgHandleTaskEndByReq(tReq, code);
  if (newCode && TSDB_CODE_SUCCESS == code) {
    code = newCode;
  }

  CTG_RET(code);
}

int32_t ctgHandleGetTbCfgRsp(SCtgTaskReq* tReq, int32_t reqType, const SDataBuf* pMsg, int32_t rspCode) {
  int32_t   code = 0;
  SCtgTask* pTask = tReq->pTask;
  int32_t   newCode = TSDB_CODE_SUCCESS;

  CTG_ERR_JRET(ctgProcessRspMsg(&pTask->msgCtx.out, reqType, pMsg->pData, pMsg->len, rspCode, pTask->msgCtx.target));

  TSWAP(pTask->res, pTask->msgCtx.out);

_return:

  newCode = ctgHandleTaskEndByReq(tReq, code);
  if (newCode && TSDB_CODE_SUCCESS == code) {
    code = newCode;
  }

  CTG_RET(code);
}

int32_t ctgHandleGetTbTagRsp(SCtgTaskReq* tReq, int32_t reqType, const SDataBuf* pMsg, int32_t rspCode) {
  int32_t   code = 0;
  SCtgTask* pTask = tReq->pTask;
  SCatalog* pCtg = pTask->pJob->pCtg;
  int32_t   newCode = TSDB_CODE_SUCCESS;

  CTG_ERR_JRET(ctgProcessRspMsg(&pTask->msgCtx.out, reqType, pMsg->pData, pMsg->len, rspCode, pTask->msgCtx.target));

  STableCfgRsp* pRsp = (STableCfgRsp*)pTask->msgCtx.out;
  if (NULL == pRsp->pTags || pRsp->tagsLen <= 0) {
    ctgError("invalid tag in tbCfg rsp, pTags:%p, len:%d", pRsp->pTags, pRsp->tagsLen);
    CTG_ERR_JRET(TSDB_CODE_INVALID_MSG);
  }

  SArray* pTagVals = NULL;
  STag*   pTag = (STag*)pRsp->pTags;

  if (tTagIsJson(pTag)) {
    pTagVals = taosArrayInit(1, sizeof(STagVal));
    if (NULL == pTagVals) {
      CTG_ERR_JRET(terrno);
    }

    char* pJson = NULL;
    parseTagDatatoJson(pTag, &pJson, NULL);
    if (NULL == pJson) {
      taosArrayDestroy(pTagVals);
      CTG_ERR_JRET(terrno);
    }
    STagVal tagVal;
    tagVal.cid = 0;
    tagVal.type = TSDB_DATA_TYPE_JSON;
    tagVal.pData = pJson;
    tagVal.nData = strlen(pJson);
    if (NULL == taosArrayPush(pTagVals, &tagVal)) {
      taosMemoryFree(pJson);
      taosArrayDestroy(pTagVals);
      CTG_ERR_JRET(terrno);
    }
  } else {
    CTG_ERR_JRET(tTagToValArray((const STag*)pRsp->pTags, &pTagVals));
  }

  pTask->res = pTagVals;

_return:

  newCode = ctgHandleTaskEndByReq(tReq, code);
  if (newCode && TSDB_CODE_SUCCESS == code) {
    code = newCode;
  }

  CTG_RET(code);
}

int32_t ctgHandleGetDbCfgRsp(SCtgTaskReq* tReq, int32_t reqType, const SDataBuf* pMsg, int32_t rspCode) {
  int32_t       code = 0;
  SCtgTask*     pTask = tReq->pTask;
  SCtgDbCfgCtx* ctx = pTask->taskCtx;
  int32_t       newCode = TSDB_CODE_SUCCESS;

  CTG_ERR_JRET(ctgProcessRspMsg(pTask->msgCtx.out, reqType, pMsg->pData, pMsg->len, rspCode, pTask->msgCtx.target));

  SDbCfgInfo* pCfg = NULL;
  CTG_ERR_JRET(ctgCloneDbCfgInfo(pTask->msgCtx.out, &pCfg));

  CTG_ERR_RET(ctgUpdateDbCfgEnqueue(pTask->pJob->pCtg, ctx->dbFName, pCfg->dbId, pCfg, false));

  TSWAP(pTask->res, pTask->msgCtx.out);

_return:

  newCode = ctgHandleTaskEndByReq(tReq, code);
  if (newCode && TSDB_CODE_SUCCESS == code) {
    code = newCode;
  }

  CTG_RET(code);
}

int32_t ctgHandleGetDbInfoRsp(SCtgTaskReq* tReq, int32_t reqType, const SDataBuf* pMsg, int32_t rspCode) {
  CTG_RET(TSDB_CODE_APP_ERROR);
}

int32_t ctgHandleGetQnodeRsp(SCtgTaskReq* tReq, int32_t reqType, const SDataBuf* pMsg, int32_t rspCode) {
  int32_t   code = 0;
  SCtgTask* pTask = tReq->pTask;
  int32_t   newCode = TSDB_CODE_SUCCESS;
  CTG_ERR_JRET(ctgProcessRspMsg(pTask->msgCtx.out, reqType, pMsg->pData, pMsg->len, rspCode, pTask->msgCtx.target));

  TSWAP(pTask->res, pTask->msgCtx.out);

_return:

  newCode = ctgHandleTaskEndByReq(tReq, code);
  if (newCode && TSDB_CODE_SUCCESS == code) {
    code = newCode;
  }

  CTG_RET(code);
}

int32_t ctgHandleGetDnodeRsp(SCtgTaskReq* tReq, int32_t reqType, const SDataBuf* pMsg, int32_t rspCode) {
  int32_t   code = 0;
  SCtgTask* pTask = tReq->pTask;
  int32_t   newCode = TSDB_CODE_SUCCESS;

  CTG_ERR_JRET(ctgProcessRspMsg(&pTask->msgCtx.out, reqType, pMsg->pData, pMsg->len, rspCode, pTask->msgCtx.target));

  TSWAP(pTask->res, pTask->msgCtx.out);

_return:

  newCode = ctgHandleTaskEndByReq(tReq, code);
  if (newCode && TSDB_CODE_SUCCESS == code) {
    code = newCode;
  }

  CTG_RET(code);
}

int32_t ctgHandleGetIndexRsp(SCtgTaskReq* tReq, int32_t reqType, const SDataBuf* pMsg, int32_t rspCode) {
  int32_t   code = 0;
  SCtgTask* pTask = tReq->pTask;
  int32_t   newCode = TSDB_CODE_SUCCESS;
  CTG_ERR_JRET(ctgProcessRspMsg(pTask->msgCtx.out, reqType, pMsg->pData, pMsg->len, rspCode, pTask->msgCtx.target));

  TSWAP(pTask->res, pTask->msgCtx.out);

_return:

  newCode = ctgHandleTaskEndByReq(tReq, code);
  if (newCode && TSDB_CODE_SUCCESS == code) {
    code = newCode;
  }

  CTG_RET(code);
}

int32_t ctgHandleGetUdfRsp(SCtgTaskReq* tReq, int32_t reqType, const SDataBuf* pMsg, int32_t rspCode) {
  int32_t   code = 0;
  SCtgTask* pTask = tReq->pTask;
  int32_t   newCode = TSDB_CODE_SUCCESS;
  CTG_ERR_JRET(ctgProcessRspMsg(pTask->msgCtx.out, reqType, pMsg->pData, pMsg->len, rspCode, pTask->msgCtx.target));

  TSWAP(pTask->res, pTask->msgCtx.out);

_return:

  newCode = ctgHandleTaskEndByReq(tReq, code);
  if (newCode && TSDB_CODE_SUCCESS == code) {
    code = newCode;
  }

  CTG_RET(code);
}

int32_t ctgHandleGetUserRsp(SCtgTaskReq* tReq, int32_t reqType, const SDataBuf* pMsg, int32_t rspCode) {
  int32_t          code = 0;
  SCtgTask*        pTask = tReq->pTask;
  SCatalog*        pCtg = pTask->pJob->pCtg;
  SGetUserAuthRsp* pOut = (SGetUserAuthRsp*)pTask->msgCtx.out;
  int32_t          newCode = TSDB_CODE_SUCCESS;

  CTG_ERR_JRET(ctgProcessRspMsg(pTask->msgCtx.out, reqType, pMsg->pData, pMsg->len, rspCode, pTask->msgCtx.target));

  (void)ctgUpdateUserEnqueue(pCtg, pOut, true);  // cache update not fatal error
  taosMemoryFreeClear(pTask->msgCtx.out);

  CTG_ERR_JRET((*gCtgAsyncFps[pTask->type].launchFp)(pTask));

  return TSDB_CODE_SUCCESS;

_return:

  newCode = ctgHandleTaskEndByReq(tReq, code);
  if (newCode && TSDB_CODE_SUCCESS == code) {
    code = newCode;
  }

  CTG_RET(code);
}

int32_t ctgHandleGetSvrVerRsp(SCtgTaskReq* tReq, int32_t reqType, const SDataBuf* pMsg, int32_t rspCode) {
  int32_t   code = 0;
  SCtgTask* pTask = tReq->pTask;
  int32_t   newCode = TSDB_CODE_SUCCESS;

  CTG_ERR_JRET(ctgProcessRspMsg(&pTask->msgCtx.out, reqType, pMsg->pData, pMsg->len, rspCode, pTask->msgCtx.target));

  TSWAP(pTask->res, pTask->msgCtx.out);

_return:

  newCode = ctgHandleTaskEndByReq(tReq, code);
  if (newCode && TSDB_CODE_SUCCESS == code) {
    code = newCode;
  }

  CTG_RET(code);
}

int32_t ctgHandleGetViewsRsp(SCtgTaskReq* tReq, int32_t reqType, const SDataBuf* pMsg, int32_t rspCode) {
  int32_t           code = 0;
  SCtgTask*         pTask = tReq->pTask;
  SCatalog*         pCtg = pTask->pJob->pCtg;
  SRequestConnInfo* pConn = &pTask->pJob->conn;
  SCtgMsgCtx*       pMsgCtx = CTG_GET_TASK_MSGCTX(pTask, tReq->msgIdx);
  SCtgViewsCtx*     ctx = (SCtgViewsCtx*)pTask->taskCtx;
  SCtgFetch*        pFetch = taosArrayGet(ctx->pFetchs, tReq->msgIdx);
  bool              taskDone = false;

  if (NULL == pMsgCtx) {
    ctgError("fail to get task msgCtx, taskType:%d", pTask->type);
    CTG_ERR_JRET(TSDB_CODE_CTG_INTERNAL_ERROR);
  }

  if (NULL == pFetch) {
    ctgError("fail to get the %dth fetch, fetchNum:%d", tReq->msgIdx, (int32_t)taosArrayGetSize(ctx->pFetchs));
    CTG_ERR_JRET(TSDB_CODE_CTG_INTERNAL_ERROR);
  }

  int32_t  flag = pFetch->flag;
  int32_t* vgId = &pFetch->vgId;
  SName*   pName = NULL;

  CTG_ERR_JRET(ctgGetFetchName(ctx->pNames, pFetch, &pName));

  CTG_ERR_JRET(ctgProcessRspMsg(pMsgCtx->out, reqType, pMsg->pData, pMsg->len, rspCode, pMsgCtx->target));

  SViewMetaRsp* pRsp = *(SViewMetaRsp**)pMsgCtx->out;
  SViewMeta*    pViewMeta = taosMemoryCalloc(1, sizeof(SViewMeta));
  if (NULL == pViewMeta) {
    CTG_ERR_JRET(terrno);
  }

  code = dupViewMetaFromRsp(pRsp, pViewMeta);
  if (TSDB_CODE_SUCCESS != code) {
    ctgFreeSViewMeta(pViewMeta);
    taosMemoryFree(pViewMeta);
    CTG_ERR_JRET(code);
  }

  ctgDebug("start to update view meta to cache, view:%s, querySQL:%s", pRsp->name, pRsp->querySql);
  (void)ctgUpdateViewMetaToCache(pCtg, pRsp, false);  // cache update not fatal error
  taosMemoryFreeClear(pMsgCtx->out);
  pRsp = NULL;

  SMetaRes* pRes = taosArrayGet(ctx->pResList, pFetch->resIdx);
  if (NULL == pRes) {
    ctgTaskError("fail to get the %dth res in ctx->pResList, totalResNum:%d", pFetch->resIdx,
                 (int32_t)taosArrayGetSize(ctx->pResList));
    CTG_ERR_JRET(TSDB_CODE_CTG_INTERNAL_ERROR);
  }

  pRes->code = 0;
  pRes->pRes = pViewMeta;
  if (0 == atomic_sub_fetch_32(&ctx->fetchNum, 1)) {
    TSWAP(pTask->res, ctx->pResList);
    taskDone = true;
  }

_return:

  if (code) {
    if (NULL == pFetch) {
      ctgTaskError("Get view meta failed with error %s, no fetch for msgIdx:%d, fetchNum:%d, msgCtxNum:%d, resNum:%d",
                   tstrerror(code), tReq->msgIdx, (int32_t)taosArrayGetSize(ctx->pFetchs),
                   (int32_t)taosArrayGetSize(pTask->msgCtxs), (int32_t)taosArrayGetSize(ctx->pResList));
      ctgFailBatchTaskOnStaleRsp(tReq, code);
      CTG_RET(code);
    }

    SMetaRes* pRes = taosArrayGet(ctx->pResList, pFetch->resIdx);
    if (NULL == pRes) {
      ctgTaskError("fail to get the %dth res in ctx->pResList, totalResNum:%d", pFetch->resIdx,
                   (int32_t)taosArrayGetSize(ctx->pResList));
    } else {
      pRes->code = code;
      pRes->pRes = NULL;
      if (NULL != pName && TSDB_CODE_MND_VIEW_NOT_EXIST == code) {
        ctgTaskDebug("Get view %d.%s.%s meta failed with %s", pName->acctId, pName->dbname, pName->tname,
                     tstrerror(code));
      } else if (NULL != pName) {
        ctgTaskError("Get view %d.%s.%s meta failed with error %s", pName->acctId, pName->dbname, pName->tname,
                     tstrerror(code));
      }
      if (0 == atomic_sub_fetch_32(&ctx->fetchNum, 1)) {
        TSWAP(pTask->res, ctx->pResList);
        taskDone = true;
      }
    }
  }

  if (pTask->res && taskDone) {
    int32_t newCode = ctgHandleTaskEndByReq(tReq, code);
    if (newCode && TSDB_CODE_SUCCESS == code) {
      code = newCode;
    }
  }

  CTG_RET(code);
}

static int32_t ctgTsmaFetchStreamProgress(SCtgTaskReq* tReq, const STableTSMAInfoRsp* pTsmas) {
  int32_t           code = 0;
  SCtgTask*         pTask = tReq->pTask;
  SCatalog*         pCtg = pTask->pJob->pCtg;
  SCtgTbTSMACtx*    pCtx = pTask->taskCtx;
  SRequestConnInfo* pConn = &pTask->pJob->conn;
  SVgroupInfo*      pVgInfo = NULL;
  SCtgTSMAFetch*    pFetch = taosArrayGet(pCtx->pFetches, tReq->msgIdx);
  int32_t           subFetchIdx = 0;
  if (NULL == pFetch) {
    ctgError("fail to get the %dth SCtgTSMAFetch, totalNum:%d", tReq->msgIdx,
             (int32_t)taosArrayGetSize(pCtx->pFetches));
    CTG_ERR_RET(TSDB_CODE_CTG_INTERNAL_ERROR);
  }

  STablesReq* pTbReq = taosArrayGet(pCtx->pNames, pFetch->dbIdx);
  if (NULL == pTbReq) {
    ctgError("fail to get the %dth STablesReq, totalNum:%d", pFetch->dbIdx, (int32_t)taosArrayGetSize(pCtx->pNames));
    CTG_ERR_RET(TSDB_CODE_CTG_INTERNAL_ERROR);
  }

  const SName* pTbName = taosArrayGet(pTbReq->pTables, pFetch->tbIdx);
  if (NULL == pTbName) {
    ctgError("fail to get the %dth SName, totalNum:%d", pFetch->tbIdx, (int32_t)taosArrayGetSize(pTbReq->pTables));
    CTG_ERR_RET(TSDB_CODE_CTG_INTERNAL_ERROR);
  }

  for (int32_t i = 0; i < taosArrayGetSize(pTsmas->pTsmas); ++i) {
    STableTSMAInfo* pTsmaInfo = taosArrayGetP(pTsmas->pTsmas, i);
    if (NULL == pTsmaInfo) {
      ctgError("fail to get the %dth STableTSMAInfo, totalNum:%d", i, (int32_t)taosArrayGetSize(pTsmas->pTsmas));
      CTG_ERR_RET(TSDB_CODE_CTG_INTERNAL_ERROR);
    }

    SStreamTaskAddr* pStreamAddr = pTsmaInfo->streamAddr;
    if (NULL == pStreamAddr) {
      ctgError("invalid NULL streamAddr for the %dth tsma, name:%s, streamUid:%" PRId64, i, pTsmaInfo->name,
               pTsmaInfo->streamUid);
      CTG_ERR_RET(TSDB_CODE_INVALID_MSG);
    }

    pTsmaInfo->reqTs = taosGetTimestampMs();
    // make StreamProgressReq, send it
    SStreamProgressReq req = {.fetchIdx = i,
                              .streamId = pTsmaInfo->streamUid,
                              .taskId = pStreamAddr->taskId};
    SRequestConnInfo vConn = {.pTrans = pConn->pTrans,
                              .requestId = pConn->requestId,
                              .requestObjRefId = pConn->requestObjRefId,
                              .mgmtEps = pStreamAddr->epset};

    CTG_ERR_JRET(ctgGetStreamProgressFromMnode(pCtg, &vConn, pTbName, NULL, tReq, &req, pStreamAddr->nodeId));

    pFetch->subFetchNum++;
  }

_return:

  CTG_RET(code);
}

int32_t ctgHandleGetTSMARsp(SCtgTaskReq* tReq, int32_t reqType, const SDataBuf* pMsg, int32_t rspCode) {
  int32_t        code = 0;
  SCtgTask*      pTask = tReq->pTask;
  SCatalog*      pCtg = pTask->pJob->pCtg;
  SCtgTbTSMACtx* pCtx = pTask->taskCtx;
  int32_t        newCode = TSDB_CODE_SUCCESS;
  SCtgMsgCtx*    pMsgCtx = CTG_GET_TASK_MSGCTX(pTask, tReq->msgIdx);
  if (NULL == pMsgCtx) {
    ctgError("fail to get the %dth SCtgMsgCtx", tReq->msgIdx);
    CTG_ERR_RET(TSDB_CODE_CTG_INTERNAL_ERROR);
  }

  STablesReq* pTbReq = taosArrayGet(pCtx->pNames, 0);
  if (NULL == pTbReq) {
    ctgError("fail to get the 0th STablesReq, totalNum:%d", (int32_t)taosArrayGetSize(pCtx->pNames));
    CTG_ERR_RET(TSDB_CODE_CTG_INTERNAL_ERROR);
  }

  SName* pName = taosArrayGet(pTbReq->pTables, 0);
  if (NULL == pName) {
    ctgError("fail to get the 0th SName, totalNum:%d", (int32_t)taosArrayGetSize(pTbReq->pTables));
    CTG_ERR_RET(TSDB_CODE_CTG_INTERNAL_ERROR);
  }

  SRequestConnInfo* pConn = &pTask->pJob->conn;
  CTG_ERR_JRET(ctgProcessRspMsg(pMsgCtx->out, reqType, pMsg->pData, pMsg->len, rspCode, pMsgCtx->target));

  switch (reqType) {
    case TDMT_MND_TABLE_META: {
      STableMetaOutput* pOut = (STableMetaOutput*)pMsgCtx->out;
      if (!CTG_IS_META_NULL(pOut->metaType)) {
        CTG_ERR_JRET(ctgUpdateTbMetaToCache(pCtg, pOut, CTG_FLAG_SYNC_OP));
      }

      break;
    }
    case TDMT_MND_GET_TSMA: {
      SMetaRes* pRes = taosArrayGet(pCtx->pResList, 0);
      if (NULL == pRes) {
        ctgError("fail to get the 0th SMetaRes, totalNum:%d", (int32_t)taosArrayGetSize(pCtx->pResList));
        CTG_ERR_RET(TSDB_CODE_CTG_INTERNAL_ERROR);
      }

      STableTSMAInfoRsp* pOut = pMsgCtx->out;
      pRes->code = 0;
      if (1 != pOut->pTsmas->size) {
        ctgError("invalid tsma num:%d", (int32_t)pOut->pTsmas->size);
        CTG_ERR_RET(TSDB_CODE_CTG_INTERNAL_ERROR);
      }

      pRes->pRes = pOut;
      pMsgCtx->out = NULL;
      TSWAP(pTask->res, pCtx->pResList);

      STableTSMAInfo* pTsma = taosArrayGetP(pOut->pTsmas, 0);
      if (NULL == pTsma) {
        ctgError("fail to get the 0th STableTSMAInfo, totalNum:%d", (int32_t)taosArrayGetSize(pOut->pTsmas));
        CTG_ERR_RET(TSDB_CODE_CTG_INTERNAL_ERROR);
      }

      int32_t exists = false;
      CTG_ERR_JRET(ctgTbMetaExistInCache(pCtg, pTsma->targetDbFName, pTsma->targetTb, &exists));
      if (!exists) {
        TSWAP(pMsgCtx->lastOut, pMsgCtx->out);
        CTG_RET(ctgGetTbMetaFromMnodeImpl(pCtg, pConn, pTsma->targetDbFName, pTsma->targetTb, NULL, tReq));
      }

      break;
    }
    default:
      ctgError("invalid reqType:%d while getting tsma rsp", reqType);
      CTG_ERR_RET(TSDB_CODE_CTG_INTERNAL_ERROR);
  }

_return:

  if (code) {
    if (TSDB_CODE_MND_SMA_NOT_EXIST == code) {
      code = TSDB_CODE_SUCCESS;
    } else {
      ctgTaskError("get tsma for %d.%s.%s failed with err:%s", pName->acctId, pName->dbname, pName->tname,
                   tstrerror(code));
    }
  }

  newCode = ctgHandleTaskEndByReq(tReq, code);
  if (newCode && TSDB_CODE_SUCCESS == code) {
    code = newCode;
  }

  CTG_RET(code);
}

int32_t ctgHandleGetTbTSMARsp(SCtgTaskReq* tReq, int32_t reqType, const SDataBuf* pMsg, int32_t rspCode) {
  bool              taskDone = false;
  int32_t           code = 0;
  SCtgTask*         pTask = tReq->pTask;
  SCatalog*         pCtg = pTask->pJob->pCtg;
  SCtgTbTSMACtx*    pCtx = pTask->taskCtx;
  SArray*           pTsmas = NULL;
  SHashObj*         pVgHash = NULL;
  SCtgDBCache*      pDbCache = NULL;
  STableTSMAInfo*   pTsma = NULL;
  SRequestConnInfo* pConn = &pTask->pJob->conn;

  SCtgMsgCtx* pMsgCtx = CTG_GET_TASK_MSGCTX(pTask, tReq->msgIdx);
  if (NULL == pMsgCtx) {
    ctgError("fail to get the %dth SCtgMsgCtx", tReq->msgIdx);
    CTG_ERR_RET(TSDB_CODE_CTG_INTERNAL_ERROR);
  }

  SCtgTSMAFetch* pFetch = taosArrayGet(pCtx->pFetches, tReq->msgIdx);
  if (NULL == pFetch) {
    ctgError("fail to get the %dth SCtgTSMAFetch, totalNum:%d", tReq->msgIdx,
             (int32_t)taosArrayGetSize(pCtx->pFetches));
    CTG_ERR_RET(TSDB_CODE_CTG_INTERNAL_ERROR);
  }

  SMetaRes* pRes = taosArrayGet(pCtx->pResList, pFetch->resIdx);
  if (NULL == pRes) {
    ctgError("fail to get the %dth SMetaRes, totalNum:%d", pFetch->resIdx, (int32_t)taosArrayGetSize(pCtx->pResList));
    CTG_ERR_RET(TSDB_CODE_CTG_INTERNAL_ERROR);
  }

  STablesReq* pTbReq = taosArrayGet(pCtx->pNames, pFetch->dbIdx);
  if (NULL == pTbReq) {
    ctgError("fail to get the %dth STablesReq, totalNum:%d", pFetch->dbIdx, (int32_t)taosArrayGetSize(pCtx->pNames));
    CTG_ERR_RET(TSDB_CODE_CTG_INTERNAL_ERROR);
  }

  SName* pTbName = taosArrayGet(pTbReq->pTables, pFetch->tbIdx);
  if (NULL == pTbName) {
    ctgError("fail to get the %dth SName, totalNum:%d", pFetch->tbIdx, (int32_t)taosArrayGetSize(pTbReq->pTables));
    CTG_ERR_RET(TSDB_CODE_CTG_INTERNAL_ERROR);
  }

  if (reqType != TDMT_MND_GET_STREAM_PROGRESS)
    CTG_ERR_JRET(ctgProcessRspMsg(pMsgCtx->out, reqType, pMsg->pData, pMsg->len, rspCode, pMsgCtx->target));

  switch (reqType) {
    case TDMT_MND_GET_TABLE_TSMA: {
      STableTSMAInfoRsp* pOut = pMsgCtx->out;
      pFetch->fetchType = FETCH_TSMA_STREAM_PROGRESS;
      pRes->pRes = pOut;
      pMsgCtx->out = NULL;

      if (pOut->pTsmas && taosArrayGetSize(pOut->pTsmas) > 0) {
        // fetch progress
        CTG_ERR_JRET(ctgTsmaFetchStreamProgress(tReq, pOut));
      } else {
        // no tsmas
        if (atomic_sub_fetch_32(&pCtx->fetchNum, 1) == 0) {
          TSWAP(pTask->res, pCtx->pResList);
          taskDone = true;
        }
      }

      break;
    }
    case TDMT_MND_GET_STREAM_PROGRESS: {
      SStreamProgressRsp rsp = {0};
      CTG_ERR_JRET(ctgProcessRspMsg(&rsp, reqType, pMsg->pData, pMsg->len, rspCode, pMsgCtx->target));

      // update progress into res
      STableTSMAInfoRsp*  pTsmasRsp = pRes->pRes;
      SArray*             pTsmaArray = pTsmasRsp->pTsmas;
      SStreamProgressRsp* pRsp = &rsp;
      STableTSMAInfo*     pTsmaInfo = taosArrayGetP(pTsmaArray, pRsp->fetchIdx);
      if (NULL == pTsmaInfo) {
        ctgError("fail to get STableTSMAInfo, totalNum:%d", (int32_t)taosArrayGetSize(pTsmaArray));
        CTG_ERR_RET(TSDB_CODE_CTG_INTERNAL_ERROR);
      }

      if (pTsmaInfo->rspTs == 0) {
        pTsmaInfo->fillHistoryFinished = true;
      }

      pTsmaInfo->rspTs = taosGetTimestampMs();
      pTsmaInfo->delayDuration = TMAX(pRsp->progressDelay, pTsmaInfo->delayDuration);
      pTsmaInfo->fillHistoryFinished = pTsmaInfo->fillHistoryFinished && pRsp->fillHisFinished;

      qDebug("received stream progress for tsma %s rsp history:%d  delay:%" PRId64, pTsmaInfo->name,
             pRsp->fillHisFinished, pRsp->progressDelay);

      if (atomic_add_fetch_32(&pFetch->finishedSubFetchNum, 1) == pFetch->subFetchNum) {
        // subfetch all finished
        for (int32_t i = 0; i < taosArrayGetSize(pTsmaArray); ++i) {
          STableTSMAInfo* pInfo = taosArrayGetP(pTsmaArray, i);
          CTG_ERR_JRET(tCloneTbTSMAInfo(pInfo, &pTsma));
          CTG_ERR_JRET(ctgUpdateTbTSMAEnqueue(pCtg, &pTsma, 0, false));
        }

        if (atomic_sub_fetch_32(&pCtx->fetchNum, 1) == 0) {
          TSWAP(pTask->res, pCtx->pResList);
          taskDone = true;
        }
      }


      break;
    }
    case TDMT_MND_USE_DB: {
      SUseDbOutput* pOut = (SUseDbOutput*)pMsgCtx->out;

      switch (pFetch->fetchType) {
        case FETCH_TSMA_SOURCE_TB_META: {
          SVgroupInfo vgInfo = {0};
          CTG_ERR_JRET(ctgGetVgInfoFromHashValue(pCtg, &pConn->mgmtEps, pOut->dbVgroup, pTbName, &vgInfo));

          pFetch->vgId = vgInfo.vgId;
          CTG_ERR_JRET(ctgGetTbMetaFromVnode(pCtg, pConn, pTbName, &vgInfo, NULL, tReq));

          break;
        }
        case FETCH_TSMA_STREAM_PROGRESS: {
          STableTSMAInfoRsp* pTsmaInfo = pRes->pRes;
          CTG_ERR_JRET(ctgTsmaFetchStreamProgress(tReq, pTsmaInfo));

          break;
        }
        default:
          ctgError("invalid fetchType:%d while getting tb tsma rsp", pFetch->fetchType);
          CTG_ERR_RET(TSDB_CODE_CTG_INTERNAL_ERROR);
      }

      break;
    }
    case TDMT_VND_TABLE_META: {
      // handle source tb meta
      STableMetaOutput* pOut = (STableMetaOutput*)pMsgCtx->out;
      pFetch->fetchType = FETCH_TB_TSMA;
      pFetch->tsmaSourceTbName = *pTbName;

      if (CTG_IS_META_NULL(pOut->metaType)) {
        ctgTaskError("no tbmeta found when fetching tsma source tb meta:%s.%s", pTbName->dbname, pTbName->tname);
        (void)ctgRemoveTbMetaFromCache(pCtg, pTbName, false, false);  // ignore cache error
        CTG_ERR_JRET(CTG_ERR_CODE_TABLE_NOT_EXIST);
      }

      if (META_TYPE_BOTH_TABLE == pOut->metaType) {
        // rewrite tsma fetch table with it's super table name
        (void)snprintf(pFetch->tsmaSourceTbName.tname, sizeof(pFetch->tsmaSourceTbName.tname), "%s", pOut->tbName);
      }

      CTG_ERR_JRET(ctgGetTbTSMAFromMnode(pCtg, pConn, &pFetch->tsmaSourceTbName, NULL, tReq, TDMT_MND_GET_TABLE_TSMA));

      break;
    }
    default:
      ctgError("invalid reqType:%d while getting tsma rsp", reqType);
      CTG_ERR_RET(TSDB_CODE_CTG_INTERNAL_ERROR);
  }

_return:

  if (pDbCache) {
    ctgReleaseVgInfoToCache(pCtg, pDbCache);
  }
  if (pTsma) {
    tFreeAndClearTableTSMAInfo(pTsma);
    pTsma = NULL;
  }
  if (pVgHash) {
    taosHashCleanup(pVgHash);
  }
  if (code) {
    int32_t   newCode = TSDB_CODE_SUCCESS;
    SMetaRes* pRes = taosArrayGet(pCtx->pResList, pFetch->resIdx);
    if (NULL == pRes) {
      ctgError("fail to get the %dth SMetaRes, totalNum:%d", pFetch->resIdx, (int32_t)taosArrayGetSize(pCtx->pResList));
      newCode = TSDB_CODE_CTG_INTERNAL_ERROR;
    } else {
      pRes->code = code;
      if (TSDB_CODE_MND_SMA_NOT_EXIST == code) {
        code = TSDB_CODE_SUCCESS;
      } else {
        ctgTaskError("get tsma for %d.%s.%s failed with err:%s", pTbName->acctId, pTbName->dbname, pTbName->tname,
                     tstrerror(code));
      }
    }

    if (newCode && TSDB_CODE_SUCCESS == code) {
      code = newCode;
    }

    bool allSubFetchFinished = false;
    if (pMsgCtx->reqType == TDMT_MND_GET_STREAM_PROGRESS) {
      allSubFetchFinished = atomic_add_fetch_32(&pFetch->finishedSubFetchNum, 1) >= pFetch->subFetchNum;
    }
    if ((allSubFetchFinished || pFetch->subFetchNum == 0) && 0 == atomic_sub_fetch_32(&pCtx->fetchNum, 1)) {
      TSWAP(pTask->res, pCtx->pResList);
      taskDone = true;
    }
  }

  if (pTask->res && taskDone) {
    int32_t newCode = ctgHandleTaskEndByReq(tReq, code);
    if (newCode && TSDB_CODE_SUCCESS == code) {
      code = newCode;
    }
  }

  CTG_RET(code);
}

int32_t ctgHandleGetVStbRefDbsRsp(SCtgTaskReq* tReq, int32_t reqType, const SDataBuf* pMsg, int32_t rspCode) {
  int32_t            code = 0;
  SCtgTask*          pTask = tReq->pTask;
  int32_t            newCode = TSDB_CODE_SUCCESS;
  SCtgVStbRefDbsCtx* pCtx = (SCtgVStbRefDbsCtx*)pTask->taskCtx;
  int32_t            resIdx = atomic_fetch_add_32(&pCtx->resIdx, 1);
  SVSubTablesRsp*    pRsp = NULL;

  if (TDMT_VND_VSUBTABLES_META != reqType) {
    // A failed batch lacks a request type but still completes this vgroup.
    code = rspCode ? rspCode : TSDB_CODE_CTG_INTERNAL_ERROR;
  } else {
    pRsp = taosArrayGet(pCtx->pSubTablesList, resIdx);
    if (NULL == pRsp) {
      code = TSDB_CODE_CTG_INTERNAL_ERROR;
    } else {
      code = ctgProcessRspMsg(pRsp, reqType, pMsg->pData, pMsg->len, rspCode, pTask->msgCtx.target);
    }
  }

  if (code) {
    (void)atomic_val_compare_exchange_32(&pCtx->resCode, TSDB_CODE_SUCCESS, code);
  }

  int32_t doneNum = atomic_add_fetch_32(&pCtx->resDoneNum, 1);
  if (doneNum != pCtx->vgNum) {
    return code;
  }

  code = atomic_load_32(&pCtx->resCode);
  if (code) {
    goto _return;
  }

  CTG_ERR_JRET(ctgBuildVStbFirstLayerRefs(pCtx->pSubTablesList, &pCtx->pLayerRefs, &pCtx->pFinalDbs,
                                          &pCtx->pFinalExtSources, &pCtx->numOfColRefs, &pCtx->pColRefCols,
                                          &pCtx->numOfTagRefs, &pCtx->pTagRefCols));
  pCtx->refLayer = 1;

  if (NULL == pCtx->pLayerRefs || taosArrayGetSize(pCtx->pLayerRefs) <= 0) {
    return ctgFinalizeVStbRefDbsTask(pTask);
  }

  CTG_ERR_JRET(ctgLaunchVStbLayerMetaTask(tReq));
  return TSDB_CODE_SUCCESS;

_return:

  newCode = ctgHandleTaskEndByReq(tReq, code);
  if (newCode && TSDB_CODE_SUCCESS == code) {
    code = newCode;
  }

  CTG_RET(code);
}

int32_t ctgAsyncRefreshTbMeta(SCtgTaskReq* tReq, int32_t flag, SName* pName, int32_t* vgId) {
  SCtgTask*         pTask = tReq->pTask;
  SCatalog*         pCtg = pTask->pJob->pCtg;
  SRequestConnInfo* pConn = &pTask->pJob->conn;
  int32_t           code = 0;
  bool              dbExist = false;
  bool              extSourceExist = false;

  if (CTG_FLAG_IS_SYS_DB(flag)) {
    ctgDebug("will refresh sys db tbmeta, tbName:%s", tNameGetTableName(pName));

    CTG_RET(ctgGetTbMetaFromMnodeImpl(pCtg, pConn, (char*)pName->dbname, (char*)pName->tname, NULL, tReq));
  }

  if (CTG_FLAG_IS_STB(flag)) {
    ctgDebug("will refresh tbmeta, supposed to be stb, tbName:%s", tNameGetTableName(pName));

    // if get from mnode failed, will not try vnode
    CTG_RET(ctgGetTbMetaFromMnode(pCtg, pConn, pName, NULL, tReq));
  }

  SCtgDBCache* dbCache = NULL;
  char         dbFName[TSDB_DB_FNAME_LEN] = {0};
  (void)tNameGetFullDbName(pName, dbFName);

  CTG_ERR_RET(ctgAcquireVgInfoFromCache(pCtg, dbFName, &dbCache));
  if (dbCache) {
    if (CTG_TASK_GET_TB_NAME == pTask->type) {
      CTG_ERR_JRET(ctgMakeVgArray(dbCache->vgCache.vgInfo, pName->dbname, false));
      CTG_ERR_JRET(ctgFetchTbNameFromVgroups(tReq, pName, flag, dbCache->vgCache.vgInfo->vgArray));
    } else {
      SVgroupInfo vgInfo = {0};
      CTG_ERR_JRET(ctgGetVgInfoFromHashValue(pCtg, &pConn->mgmtEps, dbCache->vgCache.vgInfo, pName, &vgInfo));

      ctgDebug("tb:%s, will refresh tbmeta, not supposed to be stb, flag:%d", tNameGetTableName(pName), flag);

      *vgId = vgInfo.vgId;
      CTG_ERR_JRET(ctgGetTbMetaFromVnode(pCtg, pConn, pName, &vgInfo, NULL, tReq));
    }
  } else {
    CTG_ERR_JRET(ctgCheckDbCacheExist(pCtg, dbFName, &dbExist));
    if (!dbExist) {
      CTG_ERR_JRET(ctgCheckExtSourceCacheExistByDbFName(pCtg, dbFName, &extSourceExist));
      if (extSourceExist) {
        ctgDebug("tb:%s, skip local db fetch because ext source cache already exists, db:%s",
                 tNameGetTableName(pName), dbFName);
        CTG_ERR_JRET(CTG_ERR_CODE_TABLE_NOT_EXIST);
      }
    }

    SBuildUseDBInput input = {0};

    tstrncpy(input.db, dbFName, tListLen(input.db));
    input.vgVersion = CTG_DEFAULT_INVALID_VERSION;

    CTG_ERR_JRET(ctgGetDBVgInfoFromMnode(pCtg, pConn, &input, NULL, tReq));
  }

_return:

  if (dbCache) {
    ctgReleaseVgInfoToCache(pCtg, dbCache);
  }

  CTG_RET(code);
}

int32_t ctgLaunchGetTbMetaTask(SCtgTask* pTask) {
  int32_t           code = TSDB_CODE_SUCCESS;
  SCatalog*         pCtg = pTask->pJob->pCtg;
  SRequestConnInfo* pConn = &pTask->pJob->conn;
  SCtgJob*          pJob = pTask->pJob;
  SCtgMsgCtx*       pMsgCtx = CTG_GET_TASK_MSGCTX(pTask, -1);
  if (NULL == pMsgCtx) {
    ctgError("fail to get task msgCtx, taskType:%d", pTask->type);
    CTG_ERR_RET(TSDB_CODE_CTG_INTERNAL_ERROR);
  }

  if (NULL == pMsgCtx->pBatchs) {
    pMsgCtx->pBatchs = pJob->pBatchs;
  }

  CTG_ERR_RET(ctgGetTbMetaFromCache(pCtg, pConn, (SCtgTbMetaCtx*)pTask->taskCtx, (STableMeta**)&pTask->res));
  if (pTask->res) {
    CTG_ERR_RET(ctgHandleTaskEnd(pTask, 0));
    return TSDB_CODE_SUCCESS;
  }

  SCtgTbMetaCtx* pCtx = (SCtgTbMetaCtx*)pTask->taskCtx;
  SCtgTaskReq    tReq = ctgMakeTaskReq(pTask, -1);
  code = ctgAsyncRefreshTbMeta(&tReq, pCtx->flag, pCtx->pName, &pCtx->vgId);
  if (CTG_ERR_CODE_TABLE_NOT_EXIST == code) {
    CTG_ERR_RET(ctgHandleTaskEnd(pTask, code));
    return TSDB_CODE_SUCCESS;
  }
  CTG_ERR_RET(code);

  return TSDB_CODE_SUCCESS;
}

int32_t ctgLaunchGetTbMetasTask(SCtgTask* pTask) {
  SCatalog*         pCtg = pTask->pJob->pCtg;
  SRequestConnInfo* pConn = &pTask->pJob->conn;
  SCtgTbMetasCtx*   pCtx = (SCtgTbMetasCtx*)pTask->taskCtx;
  SName*            pName = NULL;
  bool              autoCreate = false;

  int32_t dbNum = taosArrayGetSize(pCtx->pNames);
  int32_t fetchIdx = 0;
  int32_t baseResIdx = 0;
  for (int32_t i = 0; i < dbNum; ++i) {
    STablesReq* pReq = taosArrayGet(pCtx->pNames, i);
    if (NULL == pReq) {
      ctgError("fail to get the %dth STablesReq, num:%d", i, dbNum);
      CTG_ERR_RET(TSDB_CODE_CTG_INVALID_INPUT);
    }
    autoCreate = pReq->autoCreate;

    ctgDebug("QID:0x%" PRIx64 ", job:0x%" PRIx64 ", check tb metas in db:%s, tbNum:%d", pTask->pJob->queryId,
             pTask->pJob->refId, pReq->dbFName, (int32_t)taosArrayGetSize(pReq->pTables));
    CTG_ERR_RET(ctgGetTbMetasFromCache(pCtg, pConn, pCtx, pTask->pJob, i, &fetchIdx, baseResIdx, pReq->pTables, autoCreate));

    baseResIdx += taosArrayGetSize(pReq->pTables);
  }

  pCtx->fetchNum = taosArrayGetSize(pCtx->pFetchs);
  if (pCtx->fetchNum <= 0) {
    TSWAP(pTask->res, pCtx->pResList);

    CTG_ERR_RET(ctgHandleTaskEnd(pTask, 0));
    return TSDB_CODE_SUCCESS;
  }

  pTask->msgCtxs = taosArrayInit_s(sizeof(SCtgMsgCtx), pCtx->fetchNum);
  if (NULL == pTask->msgCtxs) {
    ctgError("taosArrayInit_s %d SCtgMsgCtx %d failed", pCtx->fetchNum, (int32_t)sizeof(SCtgMsgCtx));
    CTG_ERR_RET(terrno);
  }

  for (int32_t i = 0; i < pCtx->fetchNum; ++i) {
    SCtgFetch* pFetch = taosArrayGet(pCtx->pFetchs, i);
    if (NULL == pFetch) {
      ctgError("fail to get the %dth fetch in pCtx->pFetchs, fetchNum:%d", i, pCtx->fetchNum);
      CTG_ERR_RET(TSDB_CODE_CTG_INTERNAL_ERROR);
    }

    CTG_ERR_RET(ctgGetFetchName(pCtx->pNames, pFetch, &pName));

    SCtgMsgCtx* pMsgCtx = CTG_GET_TASK_MSGCTX(pTask, pFetch->fetchIdx);
    if (NULL == pMsgCtx) {
      ctgError("fail to get the %dth pMsgCtx", pFetch->fetchIdx);
      CTG_ERR_RET(TSDB_CODE_CTG_INTERNAL_ERROR);
    }

    SCtgTaskReq tReq = ctgMakeTaskReq(pTask, pFetch->fetchIdx);
    tReq.autoCreateCtb = (pFetch->flag & CTG_FLAG_NOT_STB) ? 1 : 0;
    CTG_ERR_RET(ctgInitTaskMsgCtxBatchs(&tReq, pMsgCtx));
    CTG_ERR_RET(ctgAsyncRefreshTbMeta(&tReq, pFetch->flag, pName, &pFetch->vgId));
  }

  return TSDB_CODE_SUCCESS;
}

int32_t ctgLaunchGetDbVgTask(SCtgTask* pTask) {
  int32_t           code = 0;
  SCatalog*         pCtg = pTask->pJob->pCtg;
  SRequestConnInfo* pConn = &pTask->pJob->conn;
  SCtgDBCache*      dbCache = NULL;
  bool              dbExist = false;
  bool              extSourceExist = false;
  SCtgDbVgCtx*      pCtx = (SCtgDbVgCtx*)pTask->taskCtx;
  SCtgJob*          pJob = pTask->pJob;
  SCtgMsgCtx*       pMsgCtx = CTG_GET_TASK_MSGCTX(pTask, -1);
  if (NULL == pMsgCtx) {
    ctgError("fail to get the %dth pMsgCtx", -1);
    CTG_ERR_RET(TSDB_CODE_CTG_INTERNAL_ERROR);
  }

  if (NULL == pMsgCtx->pBatchs) {
    pMsgCtx->pBatchs = pJob->pBatchs;
  }

  CTG_ERR_RET(ctgAcquireVgInfoFromCache(pCtg, pCtx->dbFName, &dbCache));
  if (NULL != dbCache) {
    if (pTask->subTask) {
      pMsgCtx->reqType = TDMT_MND_USE_DB;
      CTG_ERR_JRET(ctgBuildUseDbOutput((SUseDbOutput**)&pMsgCtx->out, dbCache->vgCache.vgInfo));
    }

    CTG_ERR_JRET(ctgGenerateVgList(pCtg, dbCache->vgCache.vgInfo->vgHash, (SArray**)&pTask->res, pCtx->dbFName));

    ctgReleaseVgInfoToCache(pCtg, dbCache);
    dbCache = NULL;

    CTG_ERR_JRET(ctgHandleTaskEnd(pTask, 0));
  } else {
    CTG_ERR_JRET(ctgCheckDbCacheExist(pCtg, pCtx->dbFName, &dbExist));
    if (!dbExist) {
      CTG_ERR_JRET(ctgCheckExtSourceCacheExistByDbFName(pCtg, pCtx->dbFName, &extSourceExist));
      if (extSourceExist) {
        ctgDebug("db:%s, skip db vgroup fetch because ext source cache already exists", pCtx->dbFName);
        CTG_ERR_JRET(ctgHandleTaskEnd(pTask, TSDB_CODE_MND_DB_NOT_EXIST));
        goto _return;
      }
    }

    SBuildUseDBInput input = {0};

    tstrncpy(input.db, pCtx->dbFName, tListLen(input.db));
    input.vgVersion = CTG_DEFAULT_INVALID_VERSION;

    SCtgTaskReq tReq = ctgMakeTaskReq(pTask, -1);
    CTG_ERR_RET(ctgGetDBVgInfoFromMnode(pCtg, pConn, &input, NULL, &tReq));
  }

_return:

  if (dbCache) {
    ctgReleaseVgInfoToCache(pCtg, dbCache);
  }

  CTG_RET(code);
}

int32_t ctgLaunchGetTbHashTask(SCtgTask* pTask) {
  int32_t           code = 0;
  SCatalog*         pCtg = pTask->pJob->pCtg;
  SRequestConnInfo* pConn = &pTask->pJob->conn;
  SCtgDBCache*      dbCache = NULL;
  SCtgTbHashCtx*    pCtx = (SCtgTbHashCtx*)pTask->taskCtx;
  SCtgJob*          pJob = pTask->pJob;
  SCtgMsgCtx*       pMsgCtx = CTG_GET_TASK_MSGCTX(pTask, -1);
  if (NULL == pMsgCtx) {
    ctgError("fail to get the %dth pMsgCtx", -1);
    CTG_ERR_RET(TSDB_CODE_CTG_INTERNAL_ERROR);
  }

  if (NULL == pMsgCtx->pBatchs) {
    pMsgCtx->pBatchs = pJob->pBatchs;
  }

  CTG_ERR_RET(ctgAcquireVgInfoFromCache(pCtg, pCtx->dbFName, &dbCache));
  if (NULL != dbCache) {
    pTask->res = taosMemoryMalloc(sizeof(SVgroupInfo));
    if (NULL == pTask->res) {
      CTG_ERR_JRET(terrno);
    }
    CTG_ERR_JRET(ctgGetVgInfoFromHashValue(pCtg, &pConn->mgmtEps, dbCache->vgCache.vgInfo, pCtx->pName,
                                           (SVgroupInfo*)pTask->res));

    ctgReleaseVgInfoToCache(pCtg, dbCache);
    dbCache = NULL;

    CTG_ERR_JRET(ctgHandleTaskEnd(pTask, 0));
  } else {
    SBuildUseDBInput input = {0};

    tstrncpy(input.db, pCtx->dbFName, tListLen(input.db));
    input.vgVersion = CTG_DEFAULT_INVALID_VERSION;

    SCtgTaskReq tReq = ctgMakeTaskReq(pTask, -1);
    CTG_ERR_RET(ctgGetDBVgInfoFromMnode(pCtg, pConn, &input, NULL, &tReq));
  }

_return:

  if (dbCache) {
    ctgReleaseVgInfoToCache(pCtg, dbCache);
  }

  CTG_RET(code);
}

int32_t ctgLaunchGetTbHashsTask(SCtgTask* pTask) {
  SCatalog*         pCtg = pTask->pJob->pCtg;
  SRequestConnInfo* pConn = &pTask->pJob->conn;
  SCtgTbHashsCtx*   pCtx = (SCtgTbHashsCtx*)pTask->taskCtx;
  SCtgDBCache*      dbCache = NULL;
  int32_t           dbNum = taosArrayGetSize(pCtx->pNames);
  int32_t           fetchIdx = 0;
  int32_t           baseResIdx = 0;
  int32_t           code = 0;

  for (int32_t i = 0; i < dbNum; ++i) {
    STablesReq* pReq = taosArrayGet(pCtx->pNames, i);
    if (NULL == pReq) {
      ctgError("fail to get the %dth STablesReq, dbNum:%d", i, dbNum);
      CTG_ERR_RET(TSDB_CODE_CTG_INTERNAL_ERROR);
    }

    CTG_ERR_RET(ctgAcquireVgInfoFromCache(pCtg, pReq->dbFName, &dbCache));

    if (NULL != dbCache) {
      SCtgTaskReq tReq = ctgMakeTaskReq(pTask, -1);
      CTG_ERR_JRET(ctgGetVgInfosFromHashValue(pCtg, &pConn->mgmtEps, &tReq, dbCache->vgCache.vgInfo, pCtx,
                                              pReq->dbFName, pReq->pTables, false));

      ctgReleaseVgInfoToCache(pCtg, dbCache);
      dbCache = NULL;

      baseResIdx += taosArrayGetSize(pReq->pTables);
    } else {
      CTG_ERR_JRET(ctgAddFetch(&pCtx->pFetchs, i, -1, &fetchIdx, baseResIdx, 0));

      baseResIdx += taosArrayGetSize(pReq->pTables);
      int32_t inc = baseResIdx - taosArrayGetSize(pCtx->pResList);
      for (int32_t j = 0; j < inc; ++j) {
        if (NULL == taosArrayPush(pCtx->pResList, &(SMetaRes){0})) {
          CTG_ERR_JRET(terrno);
        }
      }
    }
  }

  pCtx->fetchNum = taosArrayGetSize(pCtx->pFetchs);
  if (pCtx->fetchNum <= 0) {
    TSWAP(pTask->res, pCtx->pResList);

    CTG_ERR_JRET(ctgHandleTaskEnd(pTask, 0));
    return TSDB_CODE_SUCCESS;
  }

  pTask->msgCtxs = taosArrayInit_s(sizeof(SCtgMsgCtx), pCtx->fetchNum);
  if (NULL == pTask->msgCtxs) {
    ctgError("taosArrayInit_s %d SCtgMsgCtx %d failed", pCtx->fetchNum, (int32_t)sizeof(SCtgMsgCtx));
    CTG_ERR_RET(terrno);
  }

  for (int32_t i = 0; i < pCtx->fetchNum; ++i) {
    SCtgFetch* pFetch = taosArrayGet(pCtx->pFetchs, i);
    if (NULL == pFetch) {
      ctgError("fail to get the %dth SCtgFetch, fetchNum:%d", i, pCtx->fetchNum);
      CTG_ERR_JRET(TSDB_CODE_CTG_INTERNAL_ERROR);
    }

    STablesReq* pReq = taosArrayGet(pCtx->pNames, pFetch->dbIdx);
    if (NULL == pFetch) {
      ctgError("fail to get the %dth SCtgFetch, fetchNum:%d", i, pCtx->fetchNum);
      CTG_ERR_JRET(TSDB_CODE_CTG_INTERNAL_ERROR);
    }

    SCtgMsgCtx* pMsgCtx = CTG_GET_TASK_MSGCTX(pTask, pFetch->fetchIdx);
    if (NULL == pFetch) {
      ctgError("fail to get the %dth SCtgMsgCtx", pFetch->fetchIdx);
      CTG_ERR_JRET(TSDB_CODE_CTG_INTERNAL_ERROR);
    }

    SCtgTaskReq tReq = ctgMakeTaskReq(pTask, pFetch->fetchIdx);
    CTG_ERR_JRET(ctgInitTaskMsgCtxBatchs(&tReq, pMsgCtx));

    SBuildUseDBInput input = {0};
    tstrncpy(input.db, pReq->dbFName, tListLen(input.db));

    input.vgVersion = CTG_DEFAULT_INVALID_VERSION;
    CTG_ERR_RET(ctgGetDBVgInfoFromMnode(pCtg, pConn, &input, NULL, &tReq));
  }

_return:

  if (dbCache) {
    ctgReleaseVgInfoToCache(pCtg, dbCache);
  }

  return code;
}

int32_t ctgLaunchGetTbIndexTask(SCtgTask* pTask) {
  int32_t           code = 0;
  SCatalog*         pCtg = pTask->pJob->pCtg;
  SRequestConnInfo* pConn = &pTask->pJob->conn;
  SCtgTbIndexCtx*   pCtx = (SCtgTbIndexCtx*)pTask->taskCtx;
  SArray*           pRes = NULL;
  SCtgJob*          pJob = pTask->pJob;
  SCtgMsgCtx*       pMsgCtx = CTG_GET_TASK_MSGCTX(pTask, -1);
  if (NULL == pMsgCtx) {
    ctgError("fail to get the %dth pMsgCtx", -1);
    CTG_ERR_RET(TSDB_CODE_CTG_INTERNAL_ERROR);
  }

  if (NULL == pMsgCtx->pBatchs) {
    pMsgCtx->pBatchs = pJob->pBatchs;
  }

  CTG_ERR_RET(ctgReadTbIndexFromCache(pCtg, pCtx->pName, &pRes));
  if (pRes) {
    pTask->res = pRes;

    CTG_ERR_RET(ctgHandleTaskEnd(pTask, 0));
    return TSDB_CODE_SUCCESS;
  }

  CTG_ERR_RET(ctgGetTbIndexFromMnode(pCtg, pConn, pCtx->pName, NULL, pTask));
  return TSDB_CODE_SUCCESS;
}

int32_t ctgLaunchGetTbCfgTask(SCtgTask* pTask) {
  int32_t           code = 0;
  SCatalog*         pCtg = pTask->pJob->pCtg;
  SRequestConnInfo* pConn = &pTask->pJob->conn;
  SCtgTbCfgCtx*     pCtx = (SCtgTbCfgCtx*)pTask->taskCtx;
  SArray*           pRes = NULL;
  SCtgJob*          pJob = pTask->pJob;
  char              dbFName[TSDB_DB_FNAME_LEN];
  (void)tNameGetFullDbName(pCtx->pName, dbFName);

  SCtgMsgCtx* pMsgCtx = CTG_GET_TASK_MSGCTX(pTask, -1);
  if (NULL == pMsgCtx) {
    ctgError("fail to get the %dth pMsgCtx", -1);
    CTG_ERR_RET(TSDB_CODE_CTG_INTERNAL_ERROR);
  }

  if (NULL == pMsgCtx->pBatchs) {
    pMsgCtx->pBatchs = pJob->pBatchs;
  }

  CTG_CACHE_NHIT_INC(CTG_CI_TBL_CFG, 1);

  if (pCtx->tbType <= 0) {
    CTG_ERR_JRET(ctgReadTbTypeFromCache(pCtg, dbFName, pCtx->pName->tname, &pCtx->tbType));
    if (pCtx->tbType <= 0) {
      SCtgTbMetaParam param;
      param.pName = pCtx->pName;
      param.flag = 0;
      SCtgTaskReq tReq = ctgMakeTaskReq(pTask, -1);
      CTG_ERR_JRET(ctgLaunchSubTask(&tReq, CTG_TASK_GET_TB_META, ctgGetTbCfgCb, &param));
      return TSDB_CODE_SUCCESS;
    }
  }

  if (TSDB_SUPER_TABLE == pCtx->tbType || TSDB_SYSTEM_TABLE == pCtx->tbType) {
    CTG_ERR_JRET(ctgGetTableCfgFromMnode(pCtg, pConn, pCtx->pName, NULL, pTask));
  } else {
    if (NULL == pCtx->pVgInfo) {
      CTG_ERR_JRET(ctgGetTbHashVgroupFromCache(pCtg, pCtx->pName, &pCtx->pVgInfo));
      if (NULL == pCtx->pVgInfo) {
        SCtgTaskReq tReq = ctgMakeTaskReq(pTask, -1);
        CTG_ERR_JRET(ctgLaunchSubTask(&tReq, CTG_TASK_GET_DB_VGROUP, ctgGetTbCfgCb, dbFName));
        return TSDB_CODE_SUCCESS;
      }
    }

    CTG_ERR_JRET(ctgGetTableCfgFromVnode(pCtg, pConn, pCtx->pName, pCtx->pVgInfo, NULL, pTask));
  }

  return TSDB_CODE_SUCCESS;

_return:

  if (CTG_TASK_LAUNCHED == pTask->status) {
    int32_t newCode = ctgHandleTaskEnd(pTask, code);
    if (newCode && TSDB_CODE_SUCCESS == code) {
      code = newCode;
    }
  }

  CTG_RET(code);
}

int32_t ctgLaunchGetTbTagTask(SCtgTask* pTask) {
  int32_t           code = 0;
  SCatalog*         pCtg = pTask->pJob->pCtg;
  SRequestConnInfo* pConn = &pTask->pJob->conn;
  SCtgTbTagCtx*     pCtx = (SCtgTbTagCtx*)pTask->taskCtx;
  SArray*           pRes = NULL;
  SCtgJob*          pJob = pTask->pJob;
  char              dbFName[TSDB_DB_FNAME_LEN];
  (void)tNameGetFullDbName(pCtx->pName, dbFName);

  SCtgMsgCtx* pMsgCtx = CTG_GET_TASK_MSGCTX(pTask, -1);
  if (NULL == pMsgCtx) {
    ctgError("fail to get the %dth pMsgCtx", -1);
    CTG_ERR_RET(TSDB_CODE_CTG_INTERNAL_ERROR);
  }

  if (NULL == pMsgCtx->pBatchs) {
    pMsgCtx->pBatchs = pJob->pBatchs;
  }

  if (NULL == pCtx->pVgInfo) {
    CTG_ERR_JRET(ctgGetTbHashVgroupFromCache(pCtg, pCtx->pName, &pCtx->pVgInfo));
    if (NULL == pCtx->pVgInfo) {
      SCtgTaskReq tReq = ctgMakeTaskReq(pTask, -1);
      CTG_ERR_JRET(ctgLaunchSubTask(&tReq, CTG_TASK_GET_DB_VGROUP, ctgGetTbTagCb, dbFName));
      return TSDB_CODE_SUCCESS;
    }
  }

  CTG_CACHE_NHIT_INC(CTG_CI_TBL_TAG, 1);

  CTG_ERR_JRET(ctgGetTableCfgFromVnode(pCtg, pConn, pCtx->pName, pCtx->pVgInfo, NULL, pTask));

  return TSDB_CODE_SUCCESS;

_return:

  if (CTG_TASK_LAUNCHED == pTask->status) {
    int32_t newCode = ctgHandleTaskEnd(pTask, code);
    if (newCode && TSDB_CODE_SUCCESS == code) {
      code = newCode;
    }
  }

  CTG_RET(code);
}

int32_t ctgLaunchGetQnodeTask(SCtgTask* pTask) {
  SCatalog*         pCtg = pTask->pJob->pCtg;
  SRequestConnInfo* pConn = &pTask->pJob->conn;
  SCtgJob*          pJob = pTask->pJob;
  SCtgMsgCtx*       pMsgCtx = CTG_GET_TASK_MSGCTX(pTask, -1);
  if (NULL == pMsgCtx) {
    ctgError("fail to get the %dth pMsgCtx", -1);
    CTG_ERR_RET(TSDB_CODE_CTG_INTERNAL_ERROR);
  }

  if (NULL == pMsgCtx->pBatchs) {
    pMsgCtx->pBatchs = pJob->pBatchs;
  }

  CTG_CACHE_NHIT_INC(CTG_CI_QNODE, 1);
  CTG_ERR_RET(ctgGetQnodeListFromMnode(pCtg, pConn, NULL, pTask));

  return TSDB_CODE_SUCCESS;
}

int32_t ctgLaunchGetDnodeTask(SCtgTask* pTask) {
  SCatalog*         pCtg = pTask->pJob->pCtg;
  SRequestConnInfo* pConn = &pTask->pJob->conn;
  SCtgJob*          pJob = pTask->pJob;
  SCtgMsgCtx*       pMsgCtx = CTG_GET_TASK_MSGCTX(pTask, -1);
  if (NULL == pMsgCtx) {
    ctgError("fail to get the %dth pMsgCtx", -1);
    CTG_ERR_RET(TSDB_CODE_CTG_INTERNAL_ERROR);
  }

  if (NULL == pMsgCtx->pBatchs) {
    pMsgCtx->pBatchs = pJob->pBatchs;
  }

  CTG_CACHE_NHIT_INC(CTG_CI_DNODE, 1);
  CTG_ERR_RET(ctgGetDnodeListFromMnode(pCtg, pConn, NULL, pTask));

  return TSDB_CODE_SUCCESS;
}

int32_t ctgLaunchGetDbCfgTask(SCtgTask* pTask) {
  SCatalog*         pCtg = pTask->pJob->pCtg;
  SRequestConnInfo* pConn = &pTask->pJob->conn;
  SCtgDbCfgCtx*     pCtx = (SCtgDbCfgCtx*)pTask->taskCtx;
  SCtgJob*          pJob = pTask->pJob;
  SCtgMsgCtx*       pMsgCtx = CTG_GET_TASK_MSGCTX(pTask, -1);
  bool              dbExist = false;
  bool              extSourceExist = false;
  if (NULL == pMsgCtx) {
    ctgError("fail to get the %dth pMsgCtx", -1);
    CTG_ERR_RET(TSDB_CODE_CTG_INTERNAL_ERROR);
  }

  if (NULL == pMsgCtx->pBatchs) {
    pMsgCtx->pBatchs = pJob->pBatchs;
  }

  SDbCfgInfo cfgInfo;
  CTG_ERR_RET(ctgReadDBCfgFromCache(pCtg, pCtx->dbFName, &cfgInfo));

  if (cfgInfo.cfgVersion < 0) {
    CTG_ERR_RET(ctgCheckDbCacheExist(pCtg, pCtx->dbFName, &dbExist));
    if (!dbExist) {
      CTG_ERR_RET(ctgCheckExtSourceCacheExistByDbFName(pCtg, pCtx->dbFName, &extSourceExist));
      if (extSourceExist) {
        ctgDebug("db:%s, skip db cfg fetch because ext source cache already exists", pCtx->dbFName);
        CTG_ERR_RET(ctgHandleTaskEnd(pTask, TSDB_CODE_MND_DB_NOT_EXIST));
        return TSDB_CODE_SUCCESS;
      }
    }

    CTG_ERR_RET(ctgGetDBCfgFromMnode(pCtg, pConn, pCtx->dbFName, NULL, pTask));
  } else {
    pTask->res = taosMemoryCalloc(1, sizeof(SDbCfgInfo));
    if (NULL == pTask->res) {
      CTG_ERR_RET(terrno);
    }

    TAOS_MEMCPY(pTask->res, &cfgInfo, sizeof(cfgInfo));
    CTG_ERR_RET(ctgHandleTaskEnd(pTask, 0));
  }

  return TSDB_CODE_SUCCESS;
}

int32_t ctgLaunchGetDbInfoTask(SCtgTask* pTask) {
  int32_t        code = 0;
  SCatalog*      pCtg = pTask->pJob->pCtg;
  SCtgDBCache*   dbCache = NULL;
  bool           dbExist = false;
  bool           extSourceExist = false;
  SCtgDbInfoCtx* pCtx = (SCtgDbInfoCtx*)pTask->taskCtx;
  SCtgJob*       pJob = pTask->pJob;
  SCtgMsgCtx*    pMsgCtx = CTG_GET_TASK_MSGCTX(pTask, -1);
  if (NULL == pMsgCtx) {
    ctgError("fail to get the %dth pMsgCtx", -1);
    CTG_ERR_RET(TSDB_CODE_CTG_INTERNAL_ERROR);
  }

  if (NULL == pMsgCtx->pBatchs) {
    pMsgCtx->pBatchs = pJob->pBatchs;
  }

  pTask->res = taosMemoryCalloc(1, sizeof(SDbInfo));
  if (NULL == pTask->res) {
    CTG_ERR_RET(terrno);
  }

  SDbInfo* pInfo = (SDbInfo*)pTask->res;
  CTG_ERR_RET(ctgAcquireVgInfoFromCache(pCtg, pCtx->dbFName, &dbCache));
  if (NULL != dbCache) {
    pInfo->vgVer = dbCache->vgCache.vgInfo->vgVersion;
    pInfo->dbId = dbCache->dbId;
    pInfo->tbNum = dbCache->vgCache.vgInfo->numOfTable;
    pInfo->stateTs = dbCache->vgCache.vgInfo->stateTs;

    CTG_CACHE_HIT_INC(CTG_CI_DB_INFO, 1);

    ctgReleaseVgInfoToCache(pCtg, dbCache);
    dbCache = NULL;
  } else {
    CTG_ERR_JRET(ctgCheckDbCacheExist(pCtg, pCtx->dbFName, &dbExist));
    if (!dbExist) {
      CTG_ERR_JRET(ctgCheckExtSourceCacheExistByDbFName(pCtg, pCtx->dbFName, &extSourceExist));
      if (extSourceExist) {
        ctgDebug("db:%s, skip db info fetch because ext source cache already exists", pCtx->dbFName);
        CTG_ERR_JRET(ctgHandleTaskEnd(pTask, TSDB_CODE_MND_DB_NOT_EXIST));
        goto _return;
      }
    }

    pInfo->vgVer = CTG_DEFAULT_INVALID_VERSION;

    CTG_CACHE_NHIT_INC(CTG_CI_DB_INFO, 1);
  }

  CTG_ERR_JRET(ctgHandleTaskEnd(pTask, 0));

_return:

  CTG_RET(code);
}

int32_t ctgLaunchGetIndexTask(SCtgTask* pTask) {
  SCatalog*         pCtg = pTask->pJob->pCtg;
  SRequestConnInfo* pConn = &pTask->pJob->conn;
  SCtgIndexCtx*     pCtx = (SCtgIndexCtx*)pTask->taskCtx;
  SCtgJob*          pJob = pTask->pJob;
  SCtgMsgCtx*       pMsgCtx = CTG_GET_TASK_MSGCTX(pTask, -1);
  if (NULL == pMsgCtx) {
    ctgError("fail to get the %dth pMsgCtx", -1);
    CTG_ERR_RET(TSDB_CODE_CTG_INTERNAL_ERROR);
  }

  if (NULL == pMsgCtx->pBatchs) {
    pMsgCtx->pBatchs = pJob->pBatchs;
  }

  CTG_CACHE_NHIT_INC(CTG_CI_INDEX_INFO, 1);

  CTG_ERR_RET(ctgGetIndexInfoFromMnode(pCtg, pConn, pCtx->indexFName, NULL, pTask));

  return TSDB_CODE_SUCCESS;
}

int32_t ctgLaunchGetUdfTask(SCtgTask* pTask) {
  SCatalog*         pCtg = pTask->pJob->pCtg;
  SRequestConnInfo* pConn = &pTask->pJob->conn;
  SCtgUdfCtx*       pCtx = (SCtgUdfCtx*)pTask->taskCtx;
  SCtgJob*          pJob = pTask->pJob;
  SCtgMsgCtx*       pMsgCtx = CTG_GET_TASK_MSGCTX(pTask, -1);
  if (NULL == pMsgCtx) {
    ctgError("fail to get the %dth pMsgCtx", -1);
    CTG_ERR_RET(TSDB_CODE_CTG_INTERNAL_ERROR);
  }

  if (NULL == pMsgCtx->pBatchs) {
    pMsgCtx->pBatchs = pJob->pBatchs;
  }

  CTG_CACHE_NHIT_INC(CTG_CI_UDF, 1);

  CTG_ERR_RET(ctgGetUdfInfoFromMnode(pCtg, pConn, pCtx->udfName, NULL, pTask));

  return TSDB_CODE_SUCCESS;
}

int32_t ctgLaunchGetUserTask(SCtgTask* pTask) {
  int32_t           code = 0;
  SCatalog*         pCtg = pTask->pJob->pCtg;
  SRequestConnInfo* pConn = &pTask->pJob->conn;
  SCtgUserCtx*      pCtx = (SCtgUserCtx*)pTask->taskCtx;
  bool              inCache = false;
  SCtgAuthRsp       rsp = {0};
  SCtgJob*          pJob = pTask->pJob;
  bool              tbNotExists = false;
  SCtgMsgCtx*       pMsgCtx = CTG_GET_TASK_MSGCTX(pTask, -1);
  if (NULL == pMsgCtx) {
    ctgError("fail to get the %dth pMsgCtx", -1);
    CTG_ERR_JRET(TSDB_CODE_CTG_INTERNAL_ERROR);
  }

  if (NULL == pMsgCtx->pBatchs) {
    pMsgCtx->pBatchs = pJob->pBatchs;
  }

  rsp.pRawRes = taosMemoryCalloc(1, sizeof(SUserAuthRes));
  if (NULL == rsp.pRawRes) {
    CTG_ERR_JRET(terrno);
  }

  if (TSDB_CODE_SUCCESS != pCtx->subTaskCode) {
    if (CTG_TABLE_NOT_EXIST(pCtx->subTaskCode)) {
      tbNotExists = true;
      pCtx->subTaskCode = 0;
    } else {
      CTG_ERR_JRET(pCtx->subTaskCode);
    }
  }

  // the meta fetched by the previous sub task, if any, decides the check; the cache is only the fallback
  const STableMeta* pFetchedMeta = NULL;
  if (CTG_TASK_GET_TB_META == pTask->subRes.type && TSDB_CODE_SUCCESS == pTask->subRes.code && pTask->subRes.res) {
    pFetchedMeta = (const STableMeta*)pTask->subRes.res;
  }

  code = ctgChkAuthFromCacheWithMeta(pCtg, &pCtx->user, tbNotExists, pFetchedMeta, &inCache, &rsp);
  // The fetched meta has been consumed; a later launch must not see it again.
  ctgClearSubTaskRes(&pTask->subRes);
  pFetchedMeta = NULL;
  CTG_ERR_JRET(code);
  if (inCache) {
    pTask->res = rsp.pRawRes;

    ctgTaskDebug("job:0x%" PRIx64 ", got final res, pass:[%d,%d], pCond:[%p,%p]", pTask->pJob->refId,
                 rsp.pRawRes->pass[0], rsp.pRawRes->pass[1], rsp.pRawRes->pCond[0], rsp.pRawRes->pCond[1]);

    CTG_ERR_RET(ctgHandleTaskEnd(pTask, 0));
    return TSDB_CODE_SUCCESS;
  }

  taosMemoryFreeClear(rsp.pRawRes);

  if (rsp.metaNotExists) {
    if (pCtx->metaFetchTimes >= CTG_USER_META_FETCH_MAX) {
      // the sub task callback calls this function again on the same stack, bound it to avoid a stack overflow
      ctgError("job:0x%" PRIx64 ", user:%s, db:%s, tb:%s, meta still not in cache after %d fetches, give up",
               pJob->refId, pCtx->user.user, pCtx->user.tbName.dbname, pCtx->user.tbName.tname,
               (int32_t)pCtx->metaFetchTimes);
      CTG_ERR_JRET(TSDB_CODE_CTG_INTERNAL_ERROR);
    }

    SCtgTbMetaParam param;
    param.pName = &pCtx->user.tbName;
    param.flag = CTG_FLAG_SYNC_OP | (pCtx->metaFetchTimes > 0 ? CTG_FLAG_FORCE_UPDATE : 0);
    pCtx->metaFetchTimes++;
    SCtgTaskReq tReq = ctgMakeTaskReq(pTask, -1);
    CTG_ERR_JRET(ctgLaunchSubTask(&tReq, CTG_TASK_GET_TB_META, ctgGetUserCb, &param));
  } else {
    CTG_ERR_JRET(ctgGetUserDbAuthFromMnode(pCtg, pConn, pCtx->user.user, NULL, pTask));
  }

  return TSDB_CODE_SUCCESS;

_return:

  taosMemoryFreeClear(rsp.pRawRes);

  if (CTG_TASK_LAUNCHED == pTask->status) {
    int32_t newCode = ctgHandleTaskEnd(pTask, code);
    if (newCode && TSDB_CODE_SUCCESS == code) {
      code = newCode;
    }
  }

  CTG_RET(code);
}

int32_t ctgLaunchGetSvrVerTask(SCtgTask* pTask) {
  SCatalog*         pCtg = pTask->pJob->pCtg;
  SRequestConnInfo* pConn = &pTask->pJob->conn;
  SCtgJob*          pJob = pTask->pJob;
  SCtgMsgCtx*       pMsgCtx = CTG_GET_TASK_MSGCTX(pTask, -1);
  if (NULL == pMsgCtx) {
    ctgError("fail to get the %dth pMsgCtx", -1);
    CTG_ERR_RET(TSDB_CODE_CTG_INTERNAL_ERROR);
  }

  if (NULL == pMsgCtx->pBatchs) {
    pMsgCtx->pBatchs = pJob->pBatchs;
  }

  CTG_CACHE_NHIT_INC(CTG_CI_SVR_VER, 1);

  CTG_ERR_RET(ctgGetSvrVerFromMnode(pCtg, pConn, NULL, pTask));

  return TSDB_CODE_SUCCESS;
}

int32_t ctgLaunchGetViewsTask(SCtgTask* pTask) {
  SCatalog*         pCtg = pTask->pJob->pCtg;
  SRequestConnInfo* pConn = &pTask->pJob->conn;
  SCtgViewsCtx*     pCtx = (SCtgViewsCtx*)pTask->taskCtx;
  SCtgJob*          pJob = pTask->pJob;
  bool              tbMetaDone = false;
  SName*            pName = NULL;

  ctgIsTaskDone(pJob, CTG_TASK_GET_TB_META_BATCH, &tbMetaDone);
  if (tbMetaDone && !pCtx->forceFetch) {
    CTG_ERR_RET(ctgBuildViewNullRes(pTask, pCtx));
    TSWAP(pTask->res, pCtx->pResList);

    CTG_ERR_RET(ctgHandleTaskEnd(pTask, 0));
    return TSDB_CODE_SUCCESS;
  }

  int32_t dbNum = taosArrayGetSize(pCtx->pNames);
  int32_t fetchIdx = 0;
  int32_t baseResIdx = 0;
  for (int32_t i = 0; i < dbNum; ++i) {
    STablesReq* pReq = taosArrayGet(pCtx->pNames, i);
    if (NULL == pReq) {
      ctgError("fail to get the %dth STablesReq, dbNum:%d", i, dbNum);
      CTG_ERR_RET(TSDB_CODE_CTG_INTERNAL_ERROR);
    }

    ctgDebug("start to check views in db %s, viewNum %ld", pReq->dbFName, taosArrayGetSize(pReq->pTables));
    CTG_ERR_RET(ctgGetViewsFromCache(pCtg, pConn, pCtx, i, &fetchIdx, baseResIdx, pReq->pTables));
    baseResIdx += taosArrayGetSize(pReq->pTables);
  }

  pCtx->fetchNum = taosArrayGetSize(pCtx->pFetchs);
  if (pCtx->fetchNum <= 0) {
    TSWAP(pTask->res, pCtx->pResList);

    CTG_ERR_RET(ctgHandleTaskEnd(pTask, 0));
    return TSDB_CODE_SUCCESS;
  }

  pTask->msgCtxs = taosArrayInit_s(sizeof(SCtgMsgCtx), pCtx->fetchNum);
  if (NULL == pTask->msgCtxs) {
    ctgError("taosArrayInit_s %d SCtgMsgCtx %d failed", pCtx->fetchNum, (int32_t)sizeof(SCtgMsgCtx));
    CTG_ERR_RET(terrno);
  }

  for (int32_t i = 0; i < pCtx->fetchNum; ++i) {
    SCtgFetch* pFetch = taosArrayGet(pCtx->pFetchs, i);
    if (NULL == pFetch) {
      ctgError("fail to get the %dth SCtgFetch, fetchNum:%d", i, pCtx->fetchNum);
      CTG_ERR_RET(TSDB_CODE_CTG_INTERNAL_ERROR);
    }

    CTG_ERR_RET(ctgGetFetchName(pCtx->pNames, pFetch, &pName));

    SCtgMsgCtx* pMsgCtx = CTG_GET_TASK_MSGCTX(pTask, pFetch->fetchIdx);
    if (NULL == pMsgCtx) {
      ctgError("fail to get the %dth SCtgMsgCtx", pFetch->fetchIdx);
      CTG_ERR_RET(TSDB_CODE_CTG_INTERNAL_ERROR);
    }

    SCtgTaskReq tReq = ctgMakeTaskReq(pTask, pFetch->fetchIdx);
    CTG_ERR_RET(ctgInitTaskMsgCtxBatchs(&tReq, pMsgCtx));
    CTG_ERR_RET(ctgGetViewInfoFromMnode(pCtg, pConn, pName, NULL, &tReq));
  }

  return TSDB_CODE_SUCCESS;
}

int32_t ctgAsyncRefreshTbTsma(SCtgTaskReq* pReq, const SCtgTSMAFetch* pFetch) {
  int32_t           code = 0;
  SCtgTask*         pTask = pReq->pTask;
  SCatalog*         pCtg = pTask->pJob->pCtg;
  SRequestConnInfo* pConn = &pTask->pJob->conn;
  SCtgTbTSMACtx*    pTaskCtx = pTask->taskCtx;

  SCtgDBCache* pDbCache = NULL;
  STablesReq*  pTbReq = taosArrayGet(pTaskCtx->pNames, pFetch->dbIdx);
  if (NULL == pTbReq) {
    ctgError("fail to get the %dth STablesReq, totalNum:%d", pFetch->dbIdx,
             (int32_t)taosArrayGetSize(pTaskCtx->pNames));
    CTG_ERR_RET(TSDB_CODE_CTG_INTERNAL_ERROR);
  }

  (void)ctgAcquireVgInfoFromCache(pCtg, pTbReq->dbFName, &pDbCache);  // ignore error
  if (pDbCache) {
    ctgReleaseVgInfoToCache(pCtg, pDbCache);
  } else {
    SBuildUseDBInput input = {0};
    tstrncpy(input.db, pTbReq->dbFName, tListLen(input.db));
    input.vgVersion = CTG_DEFAULT_INVALID_VERSION;

    CTG_ERR_JRET(ctgGetDBVgInfoFromMnode(pCtg, pConn, &input, NULL, pReq));
  }

_return:

  return code;
}

int32_t ctgLaunchGetTbTSMATask(SCtgTask* pTask) {
  SCatalog*         pCtg = pTask->pJob->pCtg;
  SCtgTbTSMACtx*    pCtx = (SCtgTbTSMACtx*)pTask->taskCtx;
  SRequestConnInfo* pConn = &pTask->pJob->conn;
  SArray*           pRes = NULL;

  int32_t dbNum = taosArrayGetSize(pCtx->pNames);
  int32_t fetchIdx = 0, baseResIdx = 0;

  for (int32_t idx = 0; idx < dbNum; ++idx) {
    STablesReq* pReq = taosArrayGet(pCtx->pNames, idx);
    if (NULL == pReq) {
      ctgError("fail to get the %dth STablesReq, dbNum:%d", idx, dbNum);
      CTG_ERR_RET(TSDB_CODE_CTG_INTERNAL_ERROR);
    }

    CTG_ERR_RET(ctgGetTbTSMAFromCache(pCtg, pCtx, idx, &fetchIdx, baseResIdx, pReq->pTables));
    baseResIdx += taosArrayGetSize(pReq->pTables);
  }

  pCtx->fetchNum = taosArrayGetSize(pCtx->pFetches);
  if (pCtx->fetchNum <= 0) {
    TSWAP(pTask->res, pCtx->pResList);
    CTG_ERR_RET(ctgHandleTaskEnd(pTask, 0));
    return TSDB_CODE_SUCCESS;
  }

  pTask->msgCtxs = taosArrayInit_s(sizeof(SCtgMsgCtx), pCtx->fetchNum);
  if (NULL == pTask->msgCtxs) {
    ctgError("taosArrayInit_s %d SCtgMsgCtx %d failed", pCtx->fetchNum, (int32_t)sizeof(SCtgMsgCtx));
    CTG_ERR_RET(terrno);
  }

  for (int32_t i = 0; i < pCtx->fetchNum; ++i) {
    SCtgTSMAFetch* pFetch = taosArrayGet(pCtx->pFetches, i);
    if (NULL == pFetch) {
      ctgError("fail to get the %dth SCtgTSMAFetch, fetchNum:%d", i, pCtx->fetchNum);
      CTG_ERR_RET(TSDB_CODE_CTG_INTERNAL_ERROR);
    }

    STablesReq* pReq = taosArrayGet(pCtx->pNames, pFetch->dbIdx);
    if (NULL == pReq) {
      ctgError("fail to get the %dth STablesReq, totalNum:%d", pFetch->dbIdx, (int32_t)taosArrayGetSize(pCtx->pNames));
      CTG_ERR_RET(TSDB_CODE_CTG_INTERNAL_ERROR);
    }

    SName* pName = taosArrayGet(pReq->pTables, pFetch->tbIdx);
    if (NULL == pName) {
      ctgError("fail to get the %dth SName, totalNum:%d", pFetch->tbIdx, (int32_t)taosArrayGetSize(pReq->pTables));
      CTG_ERR_RET(TSDB_CODE_CTG_INTERNAL_ERROR);
    }

    SCtgMsgCtx* pMsgCtx = CTG_GET_TASK_MSGCTX(pTask, pFetch->fetchIdx);
    if (NULL == pMsgCtx) {
      ctgError("fail to get the %dth pMsgCtx", pFetch->fetchIdx);
      CTG_ERR_RET(TSDB_CODE_CTG_INTERNAL_ERROR);
    }

    SCtgTaskReq tReq = ctgMakeTaskReq(pTask, pFetch->fetchIdx);
    CTG_ERR_RET(ctgInitTaskMsgCtxBatchs(&tReq, pMsgCtx));

    switch (pFetch->fetchType) {
      case FETCH_TSMA_SOURCE_TB_META: {
        CTG_ERR_RET(ctgAsyncRefreshTbMeta(&tReq, pFetch->flag, pName, &pFetch->vgId));
        break;
      }
      case FETCH_TB_TSMA: {
        CTG_ERR_RET(
            ctgGetTbTSMAFromMnode(pCtg, pConn, &pFetch->tsmaSourceTbName, NULL, &tReq, TDMT_MND_GET_TABLE_TSMA));
        break;
      }
      default:
        ctgError("invalid fetchType:%d in getting tb tsma task", pFetch->fetchType);
        CTG_ERR_RET(TSDB_CODE_CTG_INTERNAL_ERROR);
        break;
    }
  }

  return TSDB_CODE_SUCCESS;
}

int32_t ctgLaunchGetTSMATask(SCtgTask* pTask) {
  SCatalog*         pCtg = pTask->pJob->pCtg;
  SCtgTbTSMACtx*    pCtx = (SCtgTbTSMACtx*)pTask->taskCtx;
  SRequestConnInfo* pConn = &pTask->pJob->conn;
  SArray*           pRes = NULL;

  // currently, only support fetching one tsma
  STablesReq* pReq = taosArrayGet(pCtx->pNames, 0);
  if (NULL == pReq) {
    ctgError("fail to get the 0th STablesReq, totalNum:%d", (int32_t)taosArrayGetSize(pCtx->pNames));
    CTG_ERR_RET(TSDB_CODE_CTG_INTERNAL_ERROR);
  }

  SName* pTsmaName = taosArrayGet(pReq->pTables, 0);
  if (NULL == pReq) {
    ctgError("fail to get the 0th SName, totalNum:%d", (int32_t)taosArrayGetSize(pReq->pTables));
    CTG_ERR_RET(TSDB_CODE_CTG_INTERNAL_ERROR);
  }

  // Recursive creation requests both the TSMA and its output table. Fetch
  // the TSMA from the mnode so two stale cache entries cannot agree on a
  // dropped table UID. A standalone TSMA lookup can still use the cache.
  if (pTask->pJob->tbMetaNum == 0) {
    CTG_ERR_RET(ctgGetTSMAFromCache(pCtg, pCtx, pTsmaName));
  }

  if (pCtx->pResList->size == 0) {
    SCtgMsgCtx* pMsgCtx = &pTask->msgCtx;
    if (NULL == pMsgCtx->pBatchs) {
      pMsgCtx->pBatchs = pTask->pJob->pBatchs;
    }
    if (NULL == pMsgCtx->pBatchs) {
      ctgError("fail to resolve batch container for tsma task:%d", pTask->taskId);
      CTG_ERR_RET(TSDB_CODE_CTG_INTERNAL_ERROR);
    }

    SCtgTaskReq tReq = ctgMakeTaskReq(pTask, 0);
    if (NULL == taosArrayPush(pCtx->pResList, &(SMetaRes){0})) {
      ctgError("taosArrayPush SMetaRes failed, code:%x", terrno);
      CTG_ERR_RET(terrno);
    }

    CTG_ERR_RET(ctgGetTbTSMAFromMnode(pCtg, pConn, pTsmaName, NULL, &tReq, TDMT_MND_GET_TSMA));
  } else {
    SMetaRes* pRes = taosArrayGet(pCtx->pResList, 0);
    if (NULL == pRes) {
      ctgError("fail to get the 0th SMetaRes, totalNum:%d", (int32_t)taosArrayGetSize(pCtx->pResList));
      CTG_ERR_RET(TSDB_CODE_CTG_INTERNAL_ERROR);
    }

    STableTSMAInfoRsp* pRsp = (STableTSMAInfoRsp*)pRes->pRes;

    const STSMACache* pTsma = taosArrayGetP(pRsp->pTsmas, 0);
    if (NULL == pTsma) {
      ctgError("fail to get the 0th STSMACache, totalNum:%d", (int32_t)taosArrayGetSize(pRsp->pTsmas));
      CTG_ERR_RET(TSDB_CODE_CTG_INTERNAL_ERROR);
    }

    TSWAP(pTask->res, pCtx->pResList);
    // get tsma target stable meta if not existed in cache
    int32_t exists = false;
    CTG_ERR_RET(ctgTbMetaExistInCache(pCtg, pTsma->targetDbFName, pTsma->targetTb, &exists));
    if (!exists) {
      SCtgTaskReq tReq = ctgMakeTaskReq(pTask, 0);
      SCtgMsgCtx* pMsgCtx = CTG_GET_TASK_MSGCTX(pTask, 0);
      if (!pMsgCtx->pBatchs) pMsgCtx->pBatchs = pTask->pJob->pBatchs;
      CTG_RET(ctgGetTbMetaFromMnodeImpl(pCtg, pConn, pTsma->targetDbFName, pTsma->targetTb, NULL, &tReq));
    } else {
      CTG_ERR_RET(ctgHandleTaskEnd(pTask, 0));
    }

    return TSDB_CODE_SUCCESS;
  }

  return TSDB_CODE_SUCCESS;
}

static int32_t ctgLaunchGetTbNamesTask(SCtgTask* pTask) {
  SCatalog*         pCtg = pTask->pJob->pCtg;
  SRequestConnInfo* pConn = &pTask->pJob->conn;
  SCtgTbNamesCtx*   pCtx = (SCtgTbNamesCtx*)pTask->taskCtx;
  SName*            pName = NULL;

  int32_t dbNum = taosArrayGetSize(pCtx->pNames);
  int32_t fetchIdx = 0;
  int32_t baseResIdx = 0;
  for (int32_t i = 0; i < dbNum; ++i) {
    STablesReq* pReq = TARRAY_GET_ELEM(pCtx->pNames, i);
    if (NULL == pReq) {
      ctgError("fail to get the %dth STablesReq, num:%d", i, dbNum);
      CTG_ERR_RET(TSDB_CODE_CTG_INVALID_INPUT);
    }

    ctgDebug("start to check tbname metas in db:%s, tbNum:%d", pReq->dbFName, (int32_t)taosArrayGetSize(pReq->pTables));
    CTG_ERR_RET(ctgGetTbNamesFromCache(pCtg, pConn, pCtx, i, &fetchIdx, baseResIdx, pReq->pTables));
    baseResIdx += taosArrayGetSize(pReq->pTables);
  }

  int32_t fetchNum = taosArrayGetSize(pCtx->pFetchs);
  pCtx->fetchNum = fetchNum;
  if (fetchNum <= 0) {
    TSWAP(pTask->res, pCtx->pResList);

    CTG_ERR_RET(ctgHandleTaskEnd(pTask, 0));
    return TSDB_CODE_SUCCESS;
  }

  pTask->msgCtxs = taosArrayInit_s(sizeof(SCtgMsgCtx), fetchNum);
  if (NULL == pTask->msgCtxs) {
    ctgError("taosArrayInit_s %d SCtgMsgCtx %d failed", fetchNum, (int32_t)sizeof(SCtgMsgCtx));
    CTG_ERR_RET(terrno);
  }

  for (int32_t i = 0; i < fetchNum; ++i) {
    SCtgFetch* pFetch = taosArrayGet(pCtx->pFetchs, i);
    if (NULL == pFetch) {
      ctgError("fail to get the %dth fetch in pCtx->pFetchs, fetchNum:%d", i, pCtx->fetchNum);
      CTG_ERR_RET(TSDB_CODE_CTG_INTERNAL_ERROR);
    }

    CTG_ERR_RET(ctgGetFetchName(pCtx->pNames, pFetch, &pName));

    SCtgMsgCtx* pMsgCtx = CTG_GET_TASK_MSGCTX(pTask, pFetch->fetchIdx);
    if (NULL == pMsgCtx) {
      ctgError("fail to get the %dth pMsgCtx", pFetch->fetchIdx);
      CTG_ERR_RET(TSDB_CODE_CTG_INTERNAL_ERROR);
    }

    SCtgTaskReq tReq = ctgMakeTaskReq(pTask, pFetch->fetchIdx);
    CTG_ERR_RET(ctgInitTaskMsgCtxBatchs(&tReq, pMsgCtx));
    CTG_ERR_RET(ctgAsyncRefreshTbMeta(&tReq, pFetch->flag, pName, &pFetch->vgId));
  }

  return TSDB_CODE_SUCCESS;
}

static int32_t ctgLaunchGetVStbRefDbsTaskByReq(SCtgTaskReq* pReq) {
  SCtgTask*          pTask = pReq ? pReq->pTask : NULL;
  if (NULL == pTask) {
    CTG_ERR_RET(TSDB_CODE_CTG_INTERNAL_ERROR);
  }

  SCatalog*          pCtg = pTask->pJob->pCtg;
  SRequestConnInfo*  pConn = &pTask->pJob->conn;
  SCtgVStbRefDbsCtx* pCtx = (SCtgVStbRefDbsCtx*)pTask->taskCtx;
  SCtgJob*           pJob = pTask->pJob;
  char               dbFName[TSDB_DB_FNAME_LEN];
  SCtgDBCache*       dbCache = NULL;
  int32_t            code = TSDB_CODE_SUCCESS;
  SCtgMsgCtx*        pMsgCtx = CTG_GET_TASK_MSGCTX(pTask, -1);
  if (NULL == pMsgCtx) {
    ctgError("fail to get the %dth pMsgCtx", -1);
    CTG_ERR_RET(TSDB_CODE_CTG_INTERNAL_ERROR);
  }

  if (NULL == pMsgCtx->pBatchs) {
    pMsgCtx->pBatchs = pJob->pBatchs;
  }

  if (NULL == pMsgCtx->target) {
    pMsgCtx->target = taosMemoryMalloc(TSDB_TABLE_FNAME_LEN);
    if (NULL == pMsgCtx->target) {
      ctgError("taosMemoryMalloc %d failed", TSDB_TABLE_FNAME_LEN);
      CTG_ERR_RET(terrno);
    }

    CTG_ERR_RET(tNameExtractFullName(pCtx->pNames, pMsgCtx->target));
  }

  (void)tNameGetFullDbName(pCtx->pNames, dbFName);

  if (NULL == pCtx->pMeta) {
    SCtgTbMetaCtx metaCtx = {0};
    metaCtx.pName = pCtx->pNames;
    CTG_ERR_RET(ctgReadTbMetaFromCache(pCtg, &metaCtx, &pCtx->pMeta));
    if (NULL == pCtx->pMeta) {
      SCtgTbMetaParam param;
      param.pName = pCtx->pNames;
      param.flag = 0;
      CTG_ERR_RET(ctgLaunchSubTask(pReq, CTG_TASK_GET_TB_META, ctgGetVStbRefDbsCb, &param));
      return TSDB_CODE_SUCCESS;
    }
  }

  if (!pCtx->pMeta->virtualStb || pCtx->pMeta->tableType != TSDB_SUPER_TABLE) {
    if (NULL == pCtx->pLayerRefs && NULL == pCtx->pResList) {
      CTG_ERR_RET(ctgSetReferenceRouting(pTask->pJob, pCtx->pNames, pCtx->pMeta));
      CTG_ERR_RET(ctgBuildVTableFirstLayerRefs(pCtx->pMeta, &pCtx->pLayerRefs, &pCtx->pFinalDbs,
                                               &pCtx->pFinalExtSources, &pCtx->numOfColRefs, &pCtx->pColRefCols,
                                               &pCtx->pResolvedColRefs, &pCtx->numOfTagRefs,
                                               &pCtx->pTagRefCols));
      pCtx->refLayer = 1;
    }

    if (NULL == pCtx->pLayerRefs || taosArrayGetSize(pCtx->pLayerRefs) <= 0) {
      return ctgFinalizeVStbRefDbsTask(pTask);
    }

    CTG_ERR_RET(ctgLaunchVStbLayerMetaTask(pReq));
    return TSDB_CODE_SUCCESS;
  }

  if (NULL == pCtx->pVgroups) {
    CTG_ERR_RET(ctgAcquireVgInfoFromCache(pCtg, dbFName, &dbCache));
    if (NULL == dbCache) {
      CTG_ERR_RET(ctgLaunchSubTask(pReq, CTG_TASK_GET_DB_VGROUP, ctgGetVStbRefDbsCb, dbFName));
      return TSDB_CODE_SUCCESS;
    }

    pCtx->pVgroups = dbCache->vgCache.vgInfo->vgArray;
  }

  if (NULL != pCtx->pSubTablesList) {
    if (dbCache) {
      ctgReleaseVgInfoToCache(pCtg, dbCache);
    }
    return TSDB_CODE_SUCCESS;
  }

  pCtx->vgNum = taosArrayGetSize(pCtx->pVgroups);
  if (pCtx->vgNum <= 0) {
    if (dbCache) {
      ctgReleaseVgInfoToCache(pCtg, dbCache);
    }
    return ctgFinalizeVStbRefDbsTask(pTask);
  }

  pCtx->pSubTablesList = taosArrayInit(pCtx->vgNum, sizeof(SVSubTablesRsp));
  if (NULL == pCtx->pSubTablesList) {
    ctgError("taosArrayInit %d SVSubTablesRsp failed", pCtx->vgNum);
    CTG_ERR_JRET(terrno);
  }

  if (NULL == pTask->msgCtxs) {
    pTask->msgCtxs = taosArrayInit_s(sizeof(SCtgMsgCtx), pCtx->vgNum);
    if (NULL == pTask->msgCtxs) {
      ctgError("taosArrayInit_s %d SCtgMsgCtx %d failed", pCtx->vgNum, (int32_t)sizeof(SCtgMsgCtx));
      CTG_ERR_JRET(terrno);
    }
  }

  for (int32_t i = 0; i < pCtx->vgNum; ++i) {
    SVgroupInfo* pVg = (SVgroupInfo*)taosArrayGet(pCtx->pVgroups, i);

    if (NULL == taosArrayPush(pCtx->pSubTablesList, &(SVSubTablesRsp){0})) {
      ctgError("taosArrayPush SVSubTablesRsp failed, code:%x", terrno);
      CTG_ERR_JRET(terrno);
    }

    SCtgMsgCtx*  pReqMsgCtx = CTG_GET_TASK_MSGCTX(pTask, i);
    if (NULL == pReqMsgCtx) {
      ctgError("fail to get the %dth pMsgCtx", i);
      CTG_ERR_JRET(TSDB_CODE_CTG_INTERNAL_ERROR);
    }

    pReqMsgCtx->pBatchs = pMsgCtx->pBatchs;

    SCtgTaskReq tReq = (SCtgTaskReq) {.pTask = pTask,
                                      .msgIdx = i,
                                      .autoCreateCtb = 0};

    CTG_ERR_JRET(ctgGetVSubtablesMetaFromVnode(pCtg, pConn, pCtx->pMeta->suid, pVg, &tReq));
  }

  if (dbCache) {
    ctgReleaseVgInfoToCache(pCtg, dbCache);
  }

  return TSDB_CODE_SUCCESS;

_return:

  if (dbCache) {
    ctgReleaseVgInfoToCache(pCtg, dbCache);
  }

  if (CTG_TASK_LAUNCHED == pTask->status) {
    int32_t newCode = ctgHandleTaskEnd(pTask, code);
    if (newCode && TSDB_CODE_SUCCESS == code) {
      code = newCode;
    }
  }

  CTG_RET(code);
}

int32_t ctgLaunchGetVStbRefDbsTask(SCtgTask* pTask) {
  SCtgTaskReq tReq = ctgMakeTaskReq(pTask, -1);
  return ctgLaunchGetVStbRefDbsTaskByReq(&tReq);
}

int32_t ctgDumpTbTSMARes(SCtgTask* pTask) {
  if (pTask->subTask) {
    return TSDB_CODE_SUCCESS;
  }

  SCtgJob* pJob = pTask->pJob;
  pJob->jobRes.pTableTsmas = pTask->res;
  return TSDB_CODE_SUCCESS;
}

int32_t ctgDumpTSMARes(SCtgTask* pTask) {
  if (pTask->subTask) {
    return TSDB_CODE_SUCCESS;
  }

  SCtgJob* pJob = pTask->pJob;
  pJob->jobRes.pTsmas = pTask->res;
  return TSDB_CODE_SUCCESS;
}

int32_t ctgRelaunchGetTbMetaTask(SCtgTask* pTask) {
  ctgResetTbMetaTask(pTask);

  CTG_ERR_RET(ctgLaunchGetTbMetaTask(pTask));

  return TSDB_CODE_SUCCESS;
}

int32_t ctgGetTbCfgCb(SCtgTaskReq* pReq) {
  int32_t code = 0;
  SCtgTask* pTask = pReq ? pReq->pTask : NULL;
  if (NULL == pTask) {
    CTG_ERR_RET(TSDB_CODE_CTG_INTERNAL_ERROR);
  }

  CTG_ERR_JRET(pTask->subRes.code);

  SCtgTbCfgCtx* pCtx = (SCtgTbCfgCtx*)pTask->taskCtx;
  if (CTG_TASK_GET_TB_META == pTask->subRes.type) {
    pCtx->tbType = ((STableMeta*)pTask->subRes.res)->tableType;
  } else if (CTG_TASK_GET_DB_VGROUP == pTask->subRes.type) {
    SDBVgInfo* pDb = (SDBVgInfo*)pTask->subRes.res;

    pCtx->pVgInfo = taosMemoryCalloc(1, sizeof(SVgroupInfo));
    if (NULL == pCtx->pVgInfo) {
      CTG_ERR_JRET(terrno);
    }

    CTG_ERR_JRET(
        ctgGetVgInfoFromHashValue(pTask->pJob->pCtg, &pTask->pJob->conn.mgmtEps, pDb, pCtx->pName, pCtx->pVgInfo));
  }

  CTG_RET(ctgLaunchGetTbCfgTask(pTask));

_return:

  CTG_RET(ctgHandleTaskEndByReq(pReq, code ? code : pTask->subRes.code));
}

int32_t ctgGetVStbRefDbsCb(SCtgTaskReq* pReq) {
  int32_t code = 0;
  SCtgTask* pTask = pReq ? pReq->pTask : NULL;
  if (NULL == pTask) {
    CTG_ERR_RET(TSDB_CODE_CTG_INTERNAL_ERROR);
  }

  CTG_ERR_JRET(pTask->subRes.code);

  SCtgVStbRefDbsCtx* pCtx = (SCtgVStbRefDbsCtx*)pTask->taskCtx;
  switch (pTask->subRes.type) {
    case CTG_TASK_GET_TB_META: {
      TSWAP(pCtx->pMeta, pTask->subRes.res);
      break;
    }
    case CTG_TASK_GET_DB_VGROUP: {
      SDBVgInfo* pDb = (SDBVgInfo*)pTask->subRes.res;

      if (NULL == pDb || NULL == pDb->vgHash) {
        CTG_ERR_JRET(TSDB_CODE_CTG_INTERNAL_ERROR);
      }

      // cloneDbVgInfo leaves vgArray unset. The parent owns it across subtasks.
      CTG_ERR_JRET(ctgMakeVgArray(pDb, pCtx->pNames->dbname, false));
      TSWAP(pCtx->pVgroups, pDb->vgArray);
      pCtx->clonedVgroups = true;
      break;
    }
    case CTG_TASK_GET_TB_META_BATCH: {
      SArray* pMetaRes = (SArray*)pTask->subRes.res;
      SArray* pNextLayerRefs = NULL;

      CTG_ERR_JRET(
          ctgBuildVStbNextLayerReqs(pTask->pJob, pCtx, pCtx->pLayerRefs,
                                    pCtx->pLayerReqs, pMetaRes,
                                    &pCtx->pFinalDbs,
                                    &pCtx->pFinalExtSources, pCtx->numOfColRefs, pCtx->pColRefCols,
                                    pCtx->pResolvedColRefs, pCtx->numOfTagRefs, pCtx->pTagRefCols,
                                    &pNextLayerRefs));

      taosArrayDestroy(pCtx->pLayerRefs);
      pCtx->pLayerRefs = pNextLayerRefs;
      pNextLayerRefs = NULL;
      ctgDestroyVStbLayerReqs(pCtx->pLayerReqs);
      pCtx->pLayerReqs = NULL;

      if (NULL == pCtx->pLayerRefs || taosArrayGetSize(pCtx->pLayerRefs) <= 0) {
        return ctgFinalizeVStbRefDbsTask(pTask);
      }

      ++pCtx->refLayer;
      CTG_ERR_JRET(ctgLaunchVStbLayerMetaTask(pReq));
      return TSDB_CODE_SUCCESS;
    }
    default:
      qError("unexpected sub task type:%d in VStbRefDbs callback", pTask->subRes.type);
      CTG_ERR_JRET(TSDB_CODE_CTG_INTERNAL_ERROR);
      break;
  }

  CTG_ERR_JRET(ctgLaunchGetVStbRefDbsTaskByReq(pReq));
  return TSDB_CODE_SUCCESS;

_return:

  CTG_RET(ctgHandleTaskEndByReq(pReq, code));
}

int32_t ctgGetTbTagCb(SCtgTaskReq* pReq) {
  int32_t code = 0;
  SCtgTask* pTask = pReq ? pReq->pTask : NULL;
  if (NULL == pTask) {
    CTG_ERR_RET(TSDB_CODE_CTG_INTERNAL_ERROR);
  }

  CTG_ERR_JRET(pTask->subRes.code);

  SCtgTbTagCtx* pCtx = (SCtgTbTagCtx*)pTask->taskCtx;
  SDBVgInfo*    pDb = (SDBVgInfo*)pTask->subRes.res;

  if (NULL == pCtx->pVgInfo) {
    pCtx->pVgInfo = taosMemoryCalloc(1, sizeof(SVgroupInfo));
    if (NULL == pCtx->pVgInfo) {
      CTG_ERR_JRET(terrno);
    }

    CTG_ERR_JRET(
        ctgGetVgInfoFromHashValue(pTask->pJob->pCtg, &pTask->pJob->conn.mgmtEps, pDb, pCtx->pName, pCtx->pVgInfo));
  }

  CTG_RET(ctgLaunchGetTbTagTask(pTask));

_return:

  CTG_RET(ctgHandleTaskEndByReq(pReq, pTask->subRes.code));
}

int32_t ctgGetUserCb(SCtgTaskReq* pReq) {
  int32_t code = 0;
  SCtgTask* pTask = pReq ? pReq->pTask : NULL;
  if (NULL == pTask) {
    CTG_ERR_RET(TSDB_CODE_CTG_INTERNAL_ERROR);
  }

  SCtgUserCtx* pCtx = (SCtgUserCtx*)pTask->taskCtx;
  pCtx->subTaskCode = pTask->subRes.code;

  CTG_RET(ctgLaunchGetUserTask(pTask));

_return:

  CTG_RET(ctgHandleTaskEndByReq(pReq, pTask->subRes.code));
}

int32_t ctgCompDbVgTasks(SCtgTask* pTask, void* param, bool* equal) {
  SCtgDbVgCtx* ctx = pTask->taskCtx;

  *equal = (0 == strcmp(ctx->dbFName, param));

  return TSDB_CODE_SUCCESS;
}

int32_t ctgCompTbMetaTasks(SCtgTask* pTask, void* param, bool* equal) {
  SCtgTbMetaCtx*   ctx = pTask->taskCtx;
  SCtgTbMetaParam* pParam = (SCtgTbMetaParam*)param;

  // a forced update must fetch again, not replay the result of a finished task
  *equal = !CTG_FLAG_IS_FORCE_UPDATE(pParam->flag) && tNameTbNameEqual(ctx->pName, (SName*)pParam->pName);
  if (*equal) {
    ctx->flag |= pParam->flag;
  }

  return TSDB_CODE_SUCCESS;
}

int32_t ctgCloneTbMeta(SCtgTask* pTask, void** pRes) {
  STableMeta* pMeta = (STableMeta*)pTask->res;

  CTG_RET(cloneTableMeta(pMeta, (STableMeta**)pRes));
}

int32_t ctgCloneDbVg(SCtgTask* pTask, void** pRes) {
  SUseDbOutput* pOut = (SUseDbOutput*)pTask->msgCtx.out;

  CTG_RET(cloneDbVgInfo(pOut->dbVgroup, (SDBVgInfo**)pRes));
}

// -----------------------------------------------------------------------------
// Federated query Phase A: CTG_TASK_GET_EXT_SOURCE task
// -----------------------------------------------------------------------------

int32_t ctgInitGetExtSourceTask(SCtgJob* pJob, int32_t taskId, void* param) {
  SCtgTask task = {0};
  task.type   = CTG_TASK_GET_EXT_SOURCE;
  task.taskId = taskId;
  task.pJob   = pJob;

  SCtgExtSourceCtx* pCtx = (SCtgExtSourceCtx*)taosMemoryCalloc(1, sizeof(SCtgExtSourceCtx));
  if (NULL == pCtx) {
    qError("ctgInitGetExtSourceTask: calloc SCtgExtSourceCtx failed, error:%s", tstrerror(terrno));
    CTG_ERR_RET(terrno);
  }
  pCtx->sourceName = (char*)param;  // pointer into pReq->pExtSourceCheck element
  task.taskCtx = pCtx;

  if (NULL == taosArrayPush(pJob->pTasks, &task)) {
    qError("ctgInitGetExtSourceTask: taosArrayPush task failed, error:%s", tstrerror(terrno));
    ctgFreeTask(&task, true);
    CTG_ERR_RET(terrno);
  }
  return TSDB_CODE_SUCCESS;
}

int32_t ctgLaunchGetExtSourceTask(SCtgTask* pTask) {
  SCatalog*          pCtg = pTask->pJob->pCtg;
  SRequestConnInfo*  pConn = &pTask->pJob->conn;
  SCtgExtSourceCtx*  pCtx = (SCtgExtSourceCtx*)pTask->taskCtx;
  SCtgJob*           pJob = pTask->pJob;
  SCtgMsgCtx*        pMsgCtx = CTG_GET_TASK_MSGCTX(pTask, -1);
  bool               dbExist = false;
  if (NULL == pMsgCtx) {
    ctgError("fail to get the %dth pMsgCtx", -1);
    CTG_ERR_RET(TSDB_CODE_CTG_INTERNAL_ERROR);
  }
  if (!tsFederatedQueryEnable) {
    ctgDebug("source:%s, skip ext source fetch because federated query is disabled", pCtx->sourceName);
    CTG_ERR_RET(ctgHandleTaskEnd(pTask, TSDB_CODE_EXT_SOURCE_NOT_FOUND));
    return TSDB_CODE_SUCCESS;
  }
  if (NULL == pMsgCtx->pBatchs) {
    pMsgCtx->pBatchs = pJob->pBatchs;
  }

  // Check cache first.
  // ctgAcquireExtSource acquires extHashLatch READ lock and calls taosHashAcquire.
  // The READ lock is kept held until ctgReleaseExtSource, which guarantees that
  // a concurrent ctgOpReplaceExtSourceCache (WRITE lock) cannot swap+cleanup the
  // hash while we hold a reference into it.  pHash captures the exact hash the
  // node was acquired from  -  ctgReleaseExtSource passes it back to taosHashRelease
  // so taosHashReleaseNode searches the correct bucket chain.
  SHashObj*             pHash   = NULL;
  void*                 pHandle = NULL;
  SExtSourceCacheEntry* pEntry  = NULL;
  if (!pJob->cqSourceBinding) {
    CTG_ERR_RET(ctgAcquireExtSource(pCtg, pCtx->sourceName, &pHash, &pHandle, &pEntry));
  }
  if (pEntry) {
    // Cache hit: copy fields under read lock so they cannot be torn by
    // a concurrent ctgOpUpdateExtSource / ctgOpUpdateExtCap on the write thread.
    SExtSourceInfo* pInfo = (SExtSourceInfo*)taosMemoryCalloc(1, sizeof(SExtSourceInfo));
    if (NULL == pInfo) {
      ctgError("ctgLaunchGetExtSourceTask: calloc SExtSourceInfo (cache-hit) failed, error:%s", tstrerror(terrno));
      ctgReleaseExtSource(pCtg, pHash, pHandle);
      CTG_ERR_RET(terrno);
    }
    CTG_LOCK(CTG_READ, &pEntry->entryLock);
    tstrncpy(pInfo->source_name, pEntry->source.source_name, TSDB_EXT_SOURCE_NAME_LEN);
    pInfo->type         = pEntry->source.type;
    tstrncpy(pInfo->host, pEntry->source.host, sizeof(pInfo->host));
    pInfo->port         = pEntry->source.port;
    tstrncpy(pInfo->user, pEntry->source.user, TSDB_EXT_SOURCE_USER_LEN);
    tstrncpy(pInfo->password, pEntry->source.password, TSDB_EXT_SOURCE_PASSWORD_LEN);
    tstrncpy(pInfo->database, pEntry->source.database, TSDB_EXT_SOURCE_DATABASE_LEN);
    tstrncpy(pInfo->schema_name, pEntry->source.schema_name, TSDB_EXT_SOURCE_SCHEMA_LEN);
    tstrncpy(pInfo->options, pEntry->source.options, sizeof(pInfo->options));
    pInfo->meta_version = pEntry->source.meta_version;
    pInfo->create_time  = pEntry->source.create_time;
    pInfo->sourceInstanceId = pEntry->source.sourceInstanceId;
    int32_t cloneCode = extCapClone(&pEntry->capability, &pInfo->capability);
    if (TSDB_CODE_SUCCESS != cloneCode) {
      CTG_UNLOCK(CTG_READ, &pEntry->entryLock);
      ctgReleaseExtSource(pCtg, pHash, pHandle);
      taosMemoryFree(pInfo);
      CTG_ERR_RET(cloneCode);
    }
    CTG_UNLOCK(CTG_READ, &pEntry->entryLock);
    cloneCode = extLoadSourceDialectDefaults(pInfo->type, pInfo->options, &pInfo->capability);
    if (TSDB_CODE_SUCCESS != cloneCode) {
      extCapDestroy(&pInfo->capability);
      ctgReleaseExtSource(pCtg, pHash, pHandle);
      taosMemoryFree(pInfo);
      CTG_ERR_RET(cloneCode);
    }
    // Release ref + READ lock.  When this is the last reference and a drop is
    // pending, ctgExtSourceHashFreeFp frees the entry here  -  entryLock is already
    // released above so no double-lock issue.
    ctgReleaseExtSource(pCtg, pHash, pHandle);
    pTask->res = pInfo;
    CTG_ERR_RET(ctgHandleTaskEnd(pTask, 0));
    return TSDB_CODE_SUCCESS;
  }

  CTG_ERR_RET(ctgCheckDbCacheExistBySourceName(pTask->pJob, pCtx->sourceName, &dbExist));
  if (dbExist) {
    ctgDebug("source:%s, skip ext source fetch because local db cache already exists", pCtx->sourceName);
    CTG_ERR_RET(ctgHandleTaskEnd(pTask, TSDB_CODE_EXT_SOURCE_NOT_FOUND));
    return TSDB_CODE_SUCCESS;
  }

  // Cache miss: fetch from mnode
  CTG_ERR_RET(ctgGetExtSourceFromMnode(pCtg, pConn, pCtx->sourceName, NULL, pTask, pJob->cqSourceBinding));
  return TSDB_CODE_SUCCESS;
}

int32_t ctgHandleGetExtSourceRsp(SCtgTaskReq* tReq, int32_t reqType, const SDataBuf* pMsg, int32_t rspCode) {
  int32_t           code = 0;
  SCtgTask*         pTask = tReq->pTask;
  SCtgExtSourceCtx* pCtx  = (SCtgExtSourceCtx*)pTask->taskCtx;
  SCatalog*         pCtg  = pTask->pJob->pCtg;
  int32_t           newCode = TSDB_CODE_SUCCESS;

  code = ctgProcessRspMsg(pTask->msgCtx.out, reqType, pMsg->pData, pMsg->len, rspCode, pTask->msgCtx.target);
  if (code) {
    if (TSDB_CODE_EXT_SOURCE_NOT_FOUND == code) {
      ctgDebug("ctgHandleGetExtSourceRsp: source '%s' not found", pCtx->sourceName);
    } else {
      ctgError("ctgHandleGetExtSourceRsp: ctgProcessRspMsg failed, error:%s", tstrerror(code));
    }
    goto _return;
  }

  SGetExtSourceRsp* pRsp = (SGetExtSourceRsp*)pTask->msgCtx.out;

  // Update cache (async, no wait)
  code = ctgUpdateExtSourceEnqueue(pCtg, pCtx->sourceName, pRsp, false);
  if (code) {
    ctgError("ctgHandleGetExtSourceRsp: ctgUpdateExtSourceEnqueue failed for source:'%s', error:%s",
             pCtx->sourceName, tstrerror(code));
    goto _return;
  }

  // Build SExtSourceInfo result
  SExtSourceInfo* pInfo = (SExtSourceInfo*)taosMemoryCalloc(1, sizeof(SExtSourceInfo));
  if (NULL == pInfo) {
    ctgError("ctgHandleGetExtSourceRsp: calloc SExtSourceInfo failed, error:%s", tstrerror(terrno));
    CTG_ERR_JRET(terrno);
  }
  tstrncpy(pInfo->source_name, pRsp->source_name, TSDB_EXT_SOURCE_NAME_LEN);
  pInfo->type         = pRsp->type;
  tstrncpy(pInfo->host, pRsp->host, sizeof(pInfo->host));
  pInfo->port         = pRsp->port;
  tstrncpy(pInfo->user, pRsp->user, TSDB_EXT_SOURCE_USER_LEN);
  tstrncpy(pInfo->password, pRsp->password, TSDB_EXT_SOURCE_PASSWORD_LEN);
  tstrncpy(pInfo->database, pRsp->database, TSDB_EXT_SOURCE_DATABASE_LEN);
  tstrncpy(pInfo->schema_name, pRsp->schema_name, TSDB_EXT_SOURCE_SCHEMA_LEN);
  tstrncpy(pInfo->options, pRsp->options, sizeof(pInfo->options));
  pInfo->meta_version = pRsp->meta_version;
  pInfo->create_time  = pRsp->create_time;
  pInfo->sourceInstanceId = pRsp->sourceInstanceId;
  code = extLoadSourceDialectDefaults(pInfo->type, pInfo->options, &pInfo->capability);
  if (TSDB_CODE_SUCCESS != code) {
    taosMemoryFree(pInfo);
    goto _return;
  }

  int32_t capCode = ctgUpdateExtCapEnqueue(pCtg, pCtx->sourceName, &pInfo->capability, 0, false);
  if (TSDB_CODE_SUCCESS != capCode) {
    ctgWarn("ctgHandleGetExtSourceRsp: ctgUpdateExtCapEnqueue failed for source:'%s', error:%s",
            pCtx->sourceName, tstrerror(capCode));
  }
  pTask->res = pInfo;

_return:
  newCode = ctgHandleTaskEnd(pTask, code);
  if (newCode && TSDB_CODE_SUCCESS == code) code = newCode;
  CTG_RET(code);
}

int32_t ctgDumpExtSourceRes(SCtgTask* pTask) {
  if (pTask->subTask) return TSDB_CODE_SUCCESS;
  SCtgJob* pJob = pTask->pJob;
  if (NULL == pJob->jobRes.pExtSourceInfo) {
    pJob->jobRes.pExtSourceInfo = taosArrayInit(pJob->extSourceCheckNum, sizeof(SMetaRes));
    if (NULL == pJob->jobRes.pExtSourceInfo) {
      qError("ctgDumpExtSourceRes: taosArrayInit pExtSourceInfo failed, error:%s", tstrerror(terrno));
      CTG_ERR_RET(terrno);
    }
  }
  SMetaRes res = {.code = pTask->code, .pRes = pTask->res};
  if (NULL == taosArrayPush(pJob->jobRes.pExtSourceInfo, &res)) {
    qError("ctgDumpExtSourceRes: taosArrayPush ext source result failed, error:%s", tstrerror(terrno));
    CTG_ERR_RET(terrno);
  }
  return TSDB_CODE_SUCCESS;
}

// Attach the connector's remote-side detail to a per-table result.  The parser
// reads errMsg back through getExtTableMetaFromCache() and appends it to the
// client-visible error text.  A NULL detail (no remote information, e.g. pool
// exhaustion) leaves the message empty.
static void ctgSetExtTableErrMsg(SMetaRes* pRes, const SExtConnectorError* pErr) {
  if (NULL == pRes || NULL == pErr || pRes->errMsg != NULL) {
    return;
  }
  char detail[TSDB_EXT_ERR_MSG_LEN] = {0};
  if (TSDB_CODE_SUCCESS != extFormatErrorDetail(pErr, detail, (int32_t)sizeof(detail))) {
    return;
  }
  pRes->errMsg = taosStrdup(detail);
}

// -----------------------------------------------------------------------------
// Federated query Phase B: ctgFetchExtTableMetas
//
// Called synchronously from ctgMakeAsyncRes after all Phase A task results
// have been dumped.  For each requested table, checks the catalog cache first;
// on miss, opens a connector handle, fetches the schema, writes the result into
// pJob->jobRes.pExtTableMetaRsp, updates the cache, and closes the handle.
// extConnectorOpen manages connection pooling internally, so there is no need
// for a local handle map here.
// -----------------------------------------------------------------------------
int32_t ctgFetchExtTableMetas(SCtgJob* pJob) {
  int32_t  code = 0;
  SCatalog* pCtg = pJob->pCtg;
  SArray*   pReqs = pJob->pExtTableMetaReqs;  // SArray<SExtTableMetaReq>
  int32_t   nReqs = (int32_t)taosArrayGetSize(pReqs);

  pJob->jobRes.pExtTableMetaRsp = taosArrayInit(nReqs, sizeof(SMetaRes));
  if (NULL == pJob->jobRes.pExtTableMetaRsp) {
    qError("ctgFetchExtTableMetas: taosArrayInit pExtTableMetaRsp failed, error:%s", tstrerror(terrno));
    CTG_ERR_RET(terrno);
  }
  if (!tsFederatedQueryEnable) {
    for (int32_t i = 0; i < nReqs; ++i) {
      SMetaRes res = {.code = TSDB_CODE_EXT_SOURCE_NOT_FOUND, .pRes = NULL};
      if (NULL == taosArrayPush(pJob->jobRes.pExtTableMetaRsp, &res)) {
        CTG_ERR_RET(terrno);
      }
    }
    return TSDB_CODE_SUCCESS;
  }

  for (int32_t i = 0; i < nReqs; ++i) {
    SExtTableMetaReq* pReq = (SExtTableMetaReq*)taosArrayGet(pReqs, i);
    SMetaRes          res  = {0};

    // -- Cache lookup -----------------------------------------------------
    // Pattern mirrors ctgAcquireTbMetaFromCache:
    //   taosHashAcquire(pDbHash) + taosHashAcquire(pTableHash) + CTG_LOCK(READ, metaLock)  ->  clone
    // All inner refs held while extHashLatch READ lock is live; safe against concurrent swap.
    char dbKey[TSDB_DB_NAME_LEN * 2 + 2] = {0};
    tstrncpy(dbKey, pReq->rawMidSegs[0], TSDB_DB_NAME_LEN);
    tstrncpy(dbKey + TSDB_DB_NAME_LEN + 1, pReq->rawMidSegs[1], TSDB_DB_NAME_LEN);
    bool cacheHit = false;
    if (!pJob->cqSourceBinding) {
      SHashObj*             pSrcHash   = NULL;
      void*                 pSrcHandle = NULL;
      SExtSourceCacheEntry* pSrc       = NULL;
      int32_t acqRc = ctgAcquireExtSource(pCtg, pReq->sourceName, &pSrcHash, &pSrcHandle, &pSrc);
      if (acqRc != TSDB_CODE_SUCCESS) {
        ctgWarn("ctgFetchExtTableMetas: ctgAcquireExtSource failed (non-fatal, treat as miss), source='%s' rc=%d",
                pReq->sourceName, acqRc);
        pSrc = NULL;
      }
      if (pSrc) {
        // taosHashAcquire on pDbHash - HASH_ENTRY_LOCK, no external lock needed.
        size_t dbKeyLen = TSDB_DB_NAME_LEN * 2 + 2;
        if (dbKeyLen == 0) {
          dbKeyLen = 1;
        }
        void* ppDbHandle = taosHashAcquire(pSrc->pDbHash, dbKey, dbKeyLen);
        if (ppDbHandle) {
          SExtDbCache* pDb = *(SExtDbCache**)ppDbHandle;
          // taosHashAcquire on pTableHash  -  fine-grained bucket lock.
          void* ppTEHandle = taosHashAcquire(pDb->pTableHash, pReq->tableName, strlen(pReq->tableName));
          if (ppTEHandle) {
            SExtTableCacheEntry* pTE = *(SExtTableCacheEntry**)ppTEHandle;
            // Per-entry metaLock READ  -  minimum granularity for pMeta access.
            CTG_LOCK(CTG_READ, &pTE->metaLock);
            SExtTableMeta* pMetaCopy = extConnectorCloneTableSchema(pTE->pMeta);
            CTG_UNLOCK(CTG_READ, &pTE->metaLock);
            taosHashRelease(pDb->pTableHash, ppTEHandle);
            if (pMetaCopy) {
              res.pRes  = pMetaCopy;
              cacheHit  = true;
              ctgDebug("ctgFetchExtTableMetas: cache hit source='%s' db='%s' table='%s'",
                       pReq->sourceName, dbKey, pReq->tableName);
            }
          }
          taosHashRelease(pSrc->pDbHash, ppDbHandle);
        }
        ctgReleaseExtSource(pCtg, pSrcHash, pSrcHandle);
      }
    }
    if (cacheHit) {
      if (NULL == taosArrayPush(pJob->jobRes.pExtTableMetaRsp, &res)) {
        if (res.pRes) extConnectorFreeTableSchema((SExtTableMeta*)res.pRes);
        code = terrno;
        break;
      }
      continue;
    }
    // -- End cache lookup -------------------------------------------------

    // Locate source info from Phase A tasks/results
    SExtSourceInfo* pSrcInfo = NULL;
    int32_t         srcCode = TSDB_CODE_CTG_INVALID_INPUT;
    SCtgTask*       pSrcTask = ctgFindExtSourceTaskByName(pJob, pReq->sourceName);
    if (NULL != pSrcTask) {
      srcCode = pSrcTask->code;
      if (TSDB_CODE_SUCCESS == pSrcTask->code) {
        pSrcInfo = (SExtSourceInfo*)pSrcTask->res;
      }
    }

    if (NULL == pSrcInfo) {
      if (TSDB_CODE_CTG_INVALID_INPUT == srcCode) {
        qError("Phase B: ext source '%s' not found in Phase A tasks", pReq->sourceName);
      } else {
        ctgDebug("Phase B: reuse ext source task code for '%s', code:%s", pReq->sourceName, tstrerror(srcCode));
      }
      res.code = srcCode;
      if (NULL == taosArrayPush(pJob->jobRes.pExtTableMetaRsp, &res)) {
        code = terrno;
        break;
      }
      continue;
    }

    // Open connector, fetch schema, then close.  extConnectorOpen manages
    // connection pooling internally; no local handle map is needed here.
    SExtSourceCfg cfg = {0};
    tstrncpy(cfg.source_name,       pSrcInfo->source_name, TSDB_EXT_SOURCE_NAME_LEN);
    cfg.source_type =               (int8_t)pSrcInfo->type;
    tstrncpy(cfg.host,              pSrcInfo->host, sizeof(cfg.host));
    cfg.port =                      pSrcInfo->port;
    tstrncpy(cfg.user,              pSrcInfo->user, TSDB_EXT_SOURCE_USER_LEN);
    tstrncpy(cfg.password,          pSrcInfo->password, TSDB_EXT_SOURCE_PASSWORD_LEN);
    // For connectors that require per-database connections (e.g. PostgreSQL):
    //   4-segment path  src.db.schema.table   ->  rawMidSegs[0]=db, rawMidSegs[1]=schema
    //                   Use rawMidSegs[0] as the connection database.
    //   3-segment path  src.schema.table      ->  rawMidSegs[0]=schema, rawMidSegs[1]=""
    //   2-segment path  src.table             ->  rawMidSegs[0]="",     rawMidSegs[1]=""
    //                   Both: use the source's configured database (pSrcInfo->database).
    // PostgreSQL, SQL Server and Oracle all carry a schema (not a database) in the
    // middle segment, so they always connect to the source-configured database;
    // Oracle's "database" is the service name and must never be replaced by a schema.
    if (pReq->rawMidSegs[1][0] != '\0' && pSrcInfo->type != EXT_SOURCE_ORACLE) {
      // 4-segment path (src.db.schema.table): rawMidSegs[0] is the database.
      tstrncpy(cfg.default_database, pReq->rawMidSegs[0], TSDB_EXT_SOURCE_DATABASE_LEN);
    } else if (pReq->rawMidSegs[0][0] != '\0' && pSrcInfo->type != EXT_SOURCE_POSTGRESQL &&
               pSrcInfo->type != EXT_SOURCE_SQLSERVER && pSrcInfo->type != EXT_SOURCE_ORACLE) {
      // 3-segment non-PG path (src.db.table) or a USE-ns keyed reservation
      // (rawMidSegs[0] = USE namespace = database).
      // For PostgreSQL rawMidSegs[0] is the schema, not the database, so PG is
      // excluded and always uses pSrcInfo->database for the connection.
      tstrncpy(cfg.default_database, pReq->rawMidSegs[0], TSDB_EXT_SOURCE_DATABASE_LEN);
    } else {
      // 2-segment path or a schema-carrying source (PG / SQL Server / Oracle):
      // use the source-configured default database.
      tstrncpy(cfg.default_database, pSrcInfo->database, TSDB_EXT_SOURCE_DATABASE_LEN);
    }
    tstrncpy(cfg.default_schema,    pSrcInfo->schema_name, TSDB_EXT_SOURCE_SCHEMA_LEN);
    tstrncpy(cfg.options,           pSrcInfo->options, sizeof(cfg.options));
    cfg.meta_version =              pSrcInfo->meta_version;

    // A fetch with no database is guaranteed to fail (InfluxDB returns Unauthenticated,
    // MySQL/PG cannot connect without a target database).  Skip the connector call and
    // store a precise error so the caller sees the real cause instead of a misleading
    // authentication or connection error.
    if (cfg.default_database[0] == '\0') {
      qDebug("Phase B: skip fetch for source='%s' table='%s' - no database (mid0='%s' srcDb='%s')",
             pReq->sourceName, pReq->tableName, pReq->rawMidSegs[0], pSrcInfo->database);
      res.code = TSDB_CODE_EXT_DEFAULT_NS_MISSING;
      if (NULL == taosArrayPush(pJob->jobRes.pExtTableMetaRsp, &res)) { code = terrno; break; }
      continue;
    }

    SExtConnectorHandle* pHandle = NULL;
    // On TSDB_CODE_EXT_RESOURCE_EXHAUSTED the error propagates to the user callback;
    // the client must retry asynchronously using pJob->refId (not a pointer) so that
    // the reference stays valid even if the job is freed before the retry fires.
    SExtConnectorError openErr = {0};
    int32_t rc = extConnectorOpenEx(&cfg, &pHandle, &openErr);
    if (0 != rc) {
      qError("Phase B: extConnectorOpen for source '%s' failed, code:%d", pReq->sourceName, rc);
      res.code = rc;
      ctgSetExtTableErrMsg(&res, &openErr);
      if (NULL == taosArrayPush(pJob->jobRes.pExtTableMetaRsp, &res)) { code = terrno; break; }
      continue;
    }

    // Build SExtTableNode describing which table to fetch
    SExtTableNode tblNode;
    (void)memset(&tblNode, 0, sizeof(tblNode));
    tblNode.table.node.type = QUERY_NODE_EXTERNAL_TABLE;
    tstrncpy(tblNode.table.tableName, pReq->tableName, TSDB_TABLE_NAME_LEN);
    tstrncpy(tblNode.sourceName, pReq->sourceName, TSDB_EXT_SOURCE_NAME_LEN);
    if (pReq->rawMidSegs[0][0] != '\0') {
      if (pReq->rawMidSegs[1][0] == '\0' && pSrcInfo->type == EXT_SOURCE_POSTGRESQL) {
        // A single middle segment for PG is ambiguous: it is either a column
        // reference (src.db.table.col  ->  rawMidSegs[0] = database) or a table
        // path (src.schema.table  ->  rawMidSegs[0] = schema).  A PG connection is
        // bound to one database, so a column ref's db segment always equals the
        // source's configured database; use that to disambiguate.
        if (0 == strcasecmp(pReq->rawMidSegs[0], pSrcInfo->database)) {
          // Column reference: rawMidSegs[0] is the database.  Leave schemaName
          // empty so the PG default-schema block below fills the configured schema.
          tstrncpy(tblNode.table.dbName, pReq->rawMidSegs[0], TSDB_DB_NAME_LEN);
        } else {
          // Table path: rawMidSegs[0] is the schema; connect to the configured db.
          tstrncpy(tblNode.table.dbName, cfg.default_database, TSDB_DB_NAME_LEN);
          tstrncpy(tblNode.schemaName, pReq->rawMidSegs[0], TSDB_DB_NAME_LEN);
        }
      } else if (pReq->rawMidSegs[1][0] == '\0' && pSrcInfo->type == EXT_SOURCE_SQLSERVER) {
        // SQL Server 3-segment path src.schema.table: rawMidSegs[0] is the schema
        // and the database stays the effective (source/connection) one.
        // A 4-segment column ref src.db.schema.table.col arrives with
        // rawMidSegs[1] set and is handled by the generic branch below.
        tstrncpy(tblNode.table.dbName, cfg.default_database, TSDB_DB_NAME_LEN);
        tstrncpy(tblNode.schemaName, pReq->rawMidSegs[0], TSDB_DB_NAME_LEN);
      } else if (pSrcInfo->type == EXT_SOURCE_ORACLE) {
        // Oracle has a single namespace level: the middle segment is the schema.
        // table.dbName must stay empty - it would otherwise be forwarded as a
        // database (the service name) by the provider.
        tstrncpy(tblNode.schemaName, pReq->rawMidSegs[0], TSDB_DB_NAME_LEN);
      } else {
        tstrncpy(tblNode.table.dbName, pReq->rawMidSegs[0], TSDB_DB_NAME_LEN);
      }
    } else if (cfg.default_database[0] != '\0' && pSrcInfo->type != EXT_SOURCE_ORACLE) {
      // 2-segment path (src.table): propagate the effective database so that
      // provider getTableSchema can filter by TABLE_SCHEMA correctly.
      // Without this, e.g. MySQL's mysqlGetTableSchema has no TABLE_SCHEMA filter
      // and may match system tables (e.g. performance_schema.users) that share
      // the same table name.
      // Oracle is excluded: its only namespace level is the schema, filled from
      // the default-schema block below; dbName must stay empty.
      tstrncpy(tblNode.table.dbName, cfg.default_database, TSDB_DB_NAME_LEN);
    }
    if (pReq->rawMidSegs[1][0] != '\0') {
      tstrncpy(tblNode.schemaName, pReq->rawMidSegs[1], TSDB_DB_NAME_LEN);
    }

    // Sources whose namespace is schema-first (PG, SQL Server, Oracle) fill the
    // configured default schema for 2-segment paths; the lookup cannot proceed
    // without it.
    if (tblNode.schemaName[0] == '\0' &&
        (pSrcInfo->type == EXT_SOURCE_POSTGRESQL || pSrcInfo->type == EXT_SOURCE_SQLSERVER ||
         pSrcInfo->type == EXT_SOURCE_ORACLE)) {
      if (pSrcInfo->schema_name[0] == '\0') {
        qError("ctgAsync: source '%s' (type %d) has no default schema configured", pReq->sourceName,
               (int)pSrcInfo->type);
        extConnectorClose(pHandle);
        res.code = TSDB_CODE_EXT_DEFAULT_NS_MISSING;
        if (NULL == taosArrayPush(pJob->jobRes.pExtTableMetaRsp, &res)) {
          code = terrno;
          break;
        }
        continue;
      }
      tstrncpy(tblNode.schemaName, pSrcInfo->schema_name, TSDB_DB_NAME_LEN);
    }

    SExtTableMeta* pMeta = NULL;
    SExtConnectorError schemaErr = {0};
    rc = extConnectorGetTableSchemaEx(pHandle, &tblNode, &pMeta, &schemaErr);
    extConnectorClose(pHandle);

    if (0 != rc) {
      qError("Phase B: getTableSchema source='%s' table='%s' failed, code:%d, detail:%s",
             pReq->sourceName, pReq->tableName, rc,
             schemaErr.remoteMessage[0] != '\0' ? schemaErr.remoteMessage : "(none)");
      res.code = rc;
      ctgSetExtTableErrMsg(&res, &schemaErr);
    } else {
      // Write a clone to the catalog cache (async, non-blocking); original goes to the caller.
      SExtTableMeta* pCacheCopy = extConnectorCloneTableSchema(pMeta);
      if (pCacheCopy) {
        int32_t cacheRc = ctgUpdateExtTableMetaEnqueue(pCtg, pReq->sourceName, dbKey,
                                                       pReq->tableName, pCacheCopy, false);
        if (cacheRc) {
          ctgWarn("Phase B: failed to cache schema source='%s' table='%s' code=%d (non-fatal)",
                  pReq->sourceName, pReq->tableName, cacheRc);
        }
      }
      // pMeta ownership transferred to pRes; caller frees via extConnectorFreeTableSchema
      res.pRes = pMeta;
    }

    if (NULL == taosArrayPush(pJob->jobRes.pExtTableMetaRsp, &res)) {
      if (res.pRes) extConnectorFreeTableSchema((SExtTableMeta*)res.pRes);
      code = terrno;
      break;
    }
  }

  CTG_RET(code);
}

/*
 * Disable task reuse for layered batch-meta subtasks created by vstb ref resolution.
 * pTask/param are ignored because every layer request should keep an independent lifecycle.
 * equal is always set to false.
 * Return success on success, otherwise an error code.
 */
int32_t ctgCompTbMetasTasks(SCtgTask* pTask, void* param, bool* equal) {
  (void)pTask;
  (void)param;
  *equal = false;
  return TSDB_CODE_SUCCESS;
}

/*
 * Clone the result array of a CTG_TASK_GET_TB_META_BATCH subtask for its parent task.
 * pTask->res is SArray<SMetaRes> whose pRes payload is STableMeta*.
 * pRes receives a deep-cloned SArray<SMetaRes>.
 * Return success on success, otherwise an error code.
 */
int32_t ctgCloneTbMetas(SCtgTask* pTask, void** pRes) {
  int32_t code = TSDB_CODE_SUCCESS;
  SArray* pSrc = (SArray*)pTask->res;
  SArray* pDst = NULL;

  if (NULL == pSrc) {
    *pRes = NULL;
    return TSDB_CODE_SUCCESS;
  }

  pDst = taosArrayInit(TMAX(taosArrayGetSize(pSrc), 1), sizeof(SMetaRes));
  if (NULL == pDst) {
    CTG_ERR_RET(terrno);
  }

  int32_t resNum = taosArrayGetSize(pSrc);
  for (int32_t i = 0; i < resNum; ++i) {
    SMetaRes* pSrcRes = taosArrayGet(pSrc, i);
    SMetaRes  dstRes = {0};

    if (NULL == pSrcRes) {
      CTG_ERR_JRET(TSDB_CODE_CTG_INTERNAL_ERROR);
    }

    dstRes.code = pSrcRes->code;
    if (NULL != pSrcRes->pRes) {
      CTG_ERR_JRET(cloneTableMeta((STableMeta*)pSrcRes->pRes, (STableMeta**)&dstRes.pRes));
    }

    if (NULL == taosArrayPush(pDst, &dstRes)) {
      taosMemoryFreeClear(dstRes.pRes);
      CTG_ERR_JRET(terrno);
    }
  }

  *pRes = pDst;
  return TSDB_CODE_SUCCESS;

_return:

  taosArrayDestroyEx(pDst, ctgFreeBatchMeta);
  CTG_RET(code);
}
SCtgAsyncFps gCtgAsyncFps[] = {
    {ctgInitGetQnodeTask, ctgLaunchGetQnodeTask, ctgHandleGetQnodeRsp, ctgDumpQnodeRes, NULL, NULL, 1},
    {ctgInitGetDnodeTask, ctgLaunchGetDnodeTask, ctgHandleGetDnodeRsp, ctgDumpDnodeRes, NULL, NULL, 1},
    {ctgInitGetDbVgTask, ctgLaunchGetDbVgTask, ctgHandleGetDbVgRsp, ctgDumpDbVgRes, ctgCompDbVgTasks, ctgCloneDbVg, 1},
    {ctgInitGetDbCfgTask, ctgLaunchGetDbCfgTask, ctgHandleGetDbCfgRsp, ctgDumpDbCfgRes, NULL, NULL, 1},
    {ctgInitGetDbInfoTask, ctgLaunchGetDbInfoTask, ctgHandleGetDbInfoRsp, ctgDumpDbInfoRes, NULL, NULL, 1},
    {ctgInitGetTbMetaTask, ctgLaunchGetTbMetaTask, ctgHandleGetTbMetaRsp, ctgDumpTbMetaRes, ctgCompTbMetaTasks,
     ctgCloneTbMeta, 1},
    {ctgInitGetTbHashTask, ctgLaunchGetTbHashTask, ctgHandleGetTbHashRsp, ctgDumpTbHashRes, NULL, NULL, 1},
    {ctgInitGetTbIndexTask, ctgLaunchGetTbIndexTask, ctgHandleGetTbIndexRsp, ctgDumpTbIndexRes, NULL, NULL, 1},
    {ctgInitGetTbCfgTask, ctgLaunchGetTbCfgTask, ctgHandleGetTbCfgRsp, ctgDumpTbCfgRes, NULL, NULL, 2},
    {ctgInitGetIndexTask, ctgLaunchGetIndexTask, ctgHandleGetIndexRsp, ctgDumpIndexRes, NULL, NULL, 1},
    {ctgInitGetUdfTask, ctgLaunchGetUdfTask, ctgHandleGetUdfRsp, ctgDumpUdfRes, NULL, NULL, 1},
    {ctgInitGetUserTask, ctgLaunchGetUserTask, ctgHandleGetUserRsp, ctgDumpUserRes, NULL, NULL, 2},
    {ctgInitGetSvrVerTask, ctgLaunchGetSvrVerTask, ctgHandleGetSvrVerRsp, ctgDumpSvrVer, NULL, NULL, 1},
    {ctgInitGetTbMetasTask, ctgLaunchGetTbMetasTask, ctgHandleGetTbMetasRsp, ctgDumpTbMetasRes, ctgCompTbMetasTasks,
     ctgCloneTbMetas, 1},
    {ctgInitGetTbHashsTask, ctgLaunchGetTbHashsTask, ctgHandleGetTbHashsRsp, ctgDumpTbHashsRes, NULL, NULL, 1},
    {ctgInitGetTbTagTask, ctgLaunchGetTbTagTask, ctgHandleGetTbTagRsp, ctgDumpTbTagRes, NULL, NULL, 2},
    {ctgInitGetViewsTask, ctgLaunchGetViewsTask, ctgHandleGetViewsRsp, ctgDumpViewsRes, NULL, NULL, 1},
    {ctgInitGetTbTSMATask, ctgLaunchGetTbTSMATask, ctgHandleGetTbTSMARsp, ctgDumpTbTSMARes, NULL, NULL, 1},
    {ctgInitGetTSMATask, ctgLaunchGetTSMATask, ctgHandleGetTSMARsp, ctgDumpTSMARes, NULL, NULL, 1},
    {ctgInitGetTbNamesTask, ctgLaunchGetTbNamesTask, ctgHandleGetTbNamesRsp, ctgDumpTbNamesRes, NULL, NULL, 1},
    {ctgInitGetVStbRefDbsTask, ctgLaunchGetVStbRefDbsTask, ctgHandleGetVStbRefDbsRsp, ctgDumpVStbRefDbsRes, NULL, NULL, 8},
    {NULL, NULL, NULL, NULL, NULL, NULL, 0},   // CTG_TASK_GET_RSMA = 21 (stub  -  not dispatched via ctgInitTask)
    {ctgInitGetExtSourceTask, ctgLaunchGetExtSourceTask, ctgHandleGetExtSourceRsp, ctgDumpExtSourceRes, NULL, NULL, 1},
};

int32_t ctgMakeAsyncRes(SCtgJob* pJob) {
  int32_t code = 0;
  int32_t taskNum = taosArrayGetSize(pJob->pTasks);

  for (int32_t i = 0; i < taskNum; ++i) {
    SCtgTask* pTask = taosArrayGet(pJob->pTasks, i);
    CTG_ERR_RET((*gCtgAsyncFps[pTask->type].dumpResFp)(pTask));
  }

  // Federated query Phase B: after all Phase A tasks have dumped their
  // SExtSourceInfo results, synchronously fetch ext table schemas via connector.
  if (pJob->pExtTableMetaReqs && taosArrayGetSize(pJob->pExtTableMetaReqs) > 0) {
    CTG_ERR_RET(ctgFetchExtTableMetas(pJob));
  }

  return TSDB_CODE_SUCCESS;
}

int32_t ctgSearchExistingTask(SCtgJob* pJob, CTG_TASK_TYPE type, void* param, int32_t* taskId) {
  bool      equal = false;
  SCtgTask* pTask = NULL;
  int32_t   code = 0;

  CTG_LOCK(CTG_READ, &pJob->taskLock);

  int32_t taskNum = taosArrayGetSize(pJob->pTasks);
  for (int32_t i = 0; i < taskNum; ++i) {
    pTask = taosArrayGet(pJob->pTasks, i);
    if (NULL == pTask) {
      qError("fail to get the %dth task, taskNum:%d", i, taskNum);
      CTG_ERR_JRET(TSDB_CODE_CTG_INTERNAL_ERROR);
    }

    if (type != pTask->type) {
      continue;
    }

    CTG_ERR_JRET((*gCtgAsyncFps[type].compFp)(pTask, param, &equal));
    if (equal) {
      break;
    }
  }

_return:

  CTG_UNLOCK(CTG_READ, &pJob->taskLock);
  if (equal) {
    *taskId = pTask->taskId;
  }

  CTG_RET(code);
}

int32_t ctgSetSubTaskCb(SCtgTask* pSub, SCtgTaskReq* pReq) {
  int32_t code = 0;
  SCtgTask* pTask = pReq ? pReq->pTask : NULL;
  if (NULL == pTask) {
    CTG_ERR_RET(TSDB_CODE_CTG_INTERNAL_ERROR);
  }

  SCtgJob* pJob = pTask->pJob;
  int32_t  taskId = pTask->taskId;
  bool     callCb = false;

  CTG_LOCK(CTG_WRITE, &pSub->lock);
  if (CTG_TASK_DONE == pSub->status) {
    pTask->subRes.code = pSub->code;
    if (TSDB_CODE_SUCCESS == pSub->code) {
      pTask->subRes.code = (*gCtgAsyncFps[pSub->type].cloneFp)(pSub, &pTask->subRes.res);
    }
    callCb = true;
  } else {
    if (NULL == pSub->pParents) {
      pSub->pParents = taosArrayInit(4, sizeof(taskId));
      if (NULL == pSub->pParents) {
        CTG_ERR_JRET(terrno);
      }
    }

    if (NULL == taosArrayPush(pSub->pParents, &taskId)) {
      CTG_ERR_JRET(terrno);
    }
  }

_return:

  CTG_UNLOCK(CTG_WRITE, &pSub->lock);
  if (TSDB_CODE_SUCCESS == code && callCb) {
    int32_t ret = pTask->subRes.fp(pReq);
    if (TSDB_CODE_SUCCESS != ret) {
      code = ret;
    }

    pReq->pTask = ctgGetTask(pJob, taskId);
    if (NULL == pReq->pTask) {
      qError("fail to get parent task:%d after direct sub cb", taskId);
      if (TSDB_CODE_SUCCESS == code) {
        CTG_RET(TSDB_CODE_CTG_INTERNAL_ERROR);
      }

      CTG_RET(code);
    }

    CTG_ERR_RET(code);
  }

  CTG_RET(code);
}

SCtgTask* ctgGetTask(SCtgJob* pJob, int32_t taskId) {
  SCtgTask* pRet = NULL;

  CTG_LOCK(CTG_READ, &pJob->taskLock);

  int32_t taskNum = taosArrayGetSize(pJob->pTasks);
  for (int32_t i = 0; i < taskNum; ++i) {
    SCtgTask* pTask = taosArrayGet(pJob->pTasks, i);
    if (pTask->taskId == taskId) {
      pRet = pTask;
      break;
    }
  }

  CTG_UNLOCK(CTG_READ, &pJob->taskLock);

  return pRet;
}

int32_t ctgLaunchSubTask(SCtgTaskReq* pReq, CTG_TASK_TYPE type, ctgSubTaskCbFp fp, void* param) {
  SCtgTask* pTask = pReq ? pReq->pTask : NULL;
  if (NULL == pTask) {
    CTG_ERR_RET(TSDB_CODE_CTG_INTERNAL_ERROR);
  }

  SCtgJob* pJob = pTask->pJob;
  int32_t  subTaskId = -1;
  bool     newTask = false;
  int32_t  taskId = pTask->taskId;

  ctgClearSubTaskRes(&pTask->subRes);
  pTask->subRes.type = type;
  pTask->subRes.fp = fp;

  CTG_ERR_RET(ctgSearchExistingTask(pJob, type, param, &subTaskId));
  if (subTaskId < 0) {
    int32_t initCode = ctgInitTask(pJob, type, param, &subTaskId);
    pReq->pTask = ctgGetTask(pJob, taskId);
    if (NULL == pReq->pTask) {
      qError("fail to get parent task:%d after init subtask", taskId);
      CTG_ERR_RET(TSDB_CODE_CTG_INTERNAL_ERROR);
    }
    CTG_ERR_RET(initCode);
    newTask = true;
    pTask = pReq->pTask;
  }

  SCtgTask* pSub = taosArrayGet(pJob->pTasks, subTaskId);
  if (NULL == pSub) {
    qError("fail to get the %dth sub SCtgTask, taskNum:%d", subTaskId, (int32_t)taosArrayGetSize(pJob->pTasks));
    CTG_ERR_RET(TSDB_CODE_CTG_INTERNAL_ERROR);
  }

  if (newTask) {
    pSub->subTask = true;
  }

  int32_t code = ctgSetSubTaskCb(pSub, pReq);
  if (code) {
    if (newTask) {
      (void)ctgHandleTaskEnd(pSub, code);
    }
    CTG_RET(code);
  }

  if (newTask) {
    SCtgMsgCtx* pMsgCtx = ctgGetTaskLinkMsgCtx(pTask);
    if (NULL == pMsgCtx) {
      qError("fail to get parent link SCtgMsgCtx");
      CTG_ERR_RET(TSDB_CODE_CTG_INTERNAL_ERROR);
    }

    SCtgMsgCtx* pSubMsgCtx = ctgGetTaskLinkMsgCtx(pSub);
    if (NULL == pSubMsgCtx) {
      qError("fail to get subtask link SCtgMsgCtx");
      CTG_ERR_RET(TSDB_CODE_CTG_INTERNAL_ERROR);
    }

    SHashObj* pPrevSubBatchs = pSubMsgCtx->pBatchs;
    SHashObj* pLaunchBatchs = ctgGetReqBatchs(pReq);
    if (NULL == pLaunchBatchs) {
      pLaunchBatchs = pMsgCtx->pBatchs;
    }
    pSubMsgCtx->pBatchs = pLaunchBatchs;

    int32_t ret = (*gCtgAsyncFps[pSub->type].launchFp)(pSub);
    pSub = taosArrayGet(pJob->pTasks, subTaskId);
    if (NULL == pSub) {
      qError("fail to get the %dth sub SCtgTask after launch", subTaskId);
      CTG_ERR_RET(TSDB_CODE_CTG_INTERNAL_ERROR);
    }
    pSubMsgCtx = ctgGetTaskLinkMsgCtx(pSub);
    if (NULL == pSubMsgCtx) {
      qError("fail to get subtask link SCtgMsgCtx after launch");
      CTG_ERR_RET(TSDB_CODE_CTG_INTERNAL_ERROR);
    }
    pSubMsgCtx->pBatchs = pPrevSubBatchs;
    if (ret) {
      // A registered child counts towards job completion even if its first request fails.
      SCtgTaskReq failedReq = {.pTask = pSub, .msgIdx = -1, .pBatchs = pLaunchBatchs};
      return ctgHandleTaskEndByReq(&failedReq, ret);
    }
    (void)atomic_val_compare_exchange_32((int32_t*)&pSub->status, 0, CTG_TASK_LAUNCHED);
  }

  return TSDB_CODE_SUCCESS;
}

int32_t ctgLaunchJob(SCtgJob* pJob) {
  int32_t taskNum = taosArrayGetSize(pJob->pTasks);

  for (int32_t i = 0; i < taskNum; ++i) {
    SCtgTask* pTask = taosArrayGet(pJob->pTasks, i);
    if (NULL == pTask) {
      qError("fail to get the %dth task, taskNum:%d", i, taskNum);
      CTG_ERR_RET(TSDB_CODE_CTG_INTERNAL_ERROR);
    }

    qDebug("QID:0x%" PRIx64 ", job:0x%" PRIx64 ", catalog launch [%dth] task", pJob->queryId, pJob->refId,
           pTask->taskId);
    CTG_ERR_RET((*gCtgAsyncFps[pTask->type].launchFp)(pTask));

    pTask = taosArrayGet(pJob->pTasks, i);
    if (NULL == pTask) {
      qError("QID:0x%" PRIx64 ", job:0x%" PRIx64 ", failed to get the %dth task, taskNum:%d", pJob->queryId,
             pJob->refId, i, taskNum);
      CTG_ERR_RET(TSDB_CODE_CTG_INTERNAL_ERROR);
    }

    (void)atomic_val_compare_exchange_32((int32_t*)&pTask->status, 0, CTG_TASK_LAUNCHED);
  }

  if (taskNum <= 0) {
    qDebug("QID:0x%" PRIx64 ", job:0x%" PRIx64 ", catalog call user callback with rsp %s", pJob->queryId,
           pJob->refId, tstrerror(pJob->jobResCode));

    if (!pJob->syncBatches && taosAsyncExec(ctgCallUserCb, pJob, NULL) != 0) {
      atomic_store_8(&pJob->inlineCallback, 1);
    }
#if CTG_BATCH_FETCH
  } else {
    CTG_ERR_RET(ctgLaunchBatchs(pJob->pCtg, pJob, pJob->pBatchs));
#endif
  }

  return TSDB_CODE_SUCCESS;
}
