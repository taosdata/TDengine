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

#include "meta.h"
#include "tdTestSeam.h"
#include "storageapi.h"
#include "tsdb.h"
#include "vnodeInt.h"
#include "vnodeStreamVTable.h"

static void initTsdbReaderAPI(TsdReader* pReader);
static void initMetadataAPI(SStoreMeta* pMeta);
static void initTqAPI(SStoreTqReader* pTq);
static void initMetaReaderAPI(SStoreMetaReader* pMetaReader);
static void initMetaFilterAPI(SMetaDataFilterAPI* pFilter);
static void initCacheFn(SStoreCacheReader* pCache);
static void initSnapshotFn(SStoreSnapshotFn* pSnapshot);

static int32_t tsVnodeDnodeId = 0;

void vnodeSetDnodeId(int32_t dnodeId) { atomic_store_32(&tsVnodeDnodeId, dnodeId); }

int32_t vnodeGetDnodeId(void) { return atomic_load_32(&tsVnodeDnodeId); }

void initStorageAPI(SStorageAPI* pAPI) {
  TD_SEAM_VOID(initStorageAPI, void (*)(SStorageAPI*), (pAPI));
  initTsdbReaderAPI(&pAPI->tsdReader);
  initMetadataAPI(&pAPI->metaFn);
  initMetaReaderAPI(&pAPI->metaReaderFn);
  initMetaFilterAPI(&pAPI->metaFilter);
  initTqAPI(&pAPI->tqReaderFn);
  initCacheFn(&pAPI->cacheFn);
  initSnapshotFn(&pAPI->snapshotFn);
}

void initTsdbReaderAPI(TsdReader* pReader) {
  pReader->tsdReaderOpen = tsdbReaderOpen2;
  pReader->tsdReaderOpenGroup = tsdbReaderOpenGroup2;
  pReader->tsdReaderActivateGroup = tsdbReaderActivateGroup2;
  pReader->tsdReaderClose = tsdbReaderClose2;
  pReader->tsdReaderAttachHistoryBlock = tsdbReaderAttachHistoryBlock;
  pReader->tsdReaderDestroyHistoryBlock = tsdbReaderDestroyHistoryBlock;

  pReader->tsdNextDataBlock = tsdbNextDataBlock2;
  pReader->tsdReaderFilesetEnd = tsdbReaderFilesetEnd2;
  pReader->tsdNextDataBlockWithCutoff = tsdbNextDataBlockWithCutoff2;

  pReader->tsdReaderRetrieveDataBlock = tsdbRetrieveDataBlock2;
  pReader->tsdReaderReleaseDataBlock = tsdbReleaseDataBlock2;

  pReader->tsdReaderRetrieveBlockSMAInfo = tsdbRetrieveDatablockSMA2;
  pReader->tsdReaderGetFilterBlock = tsdbReaderGetFilterBlock;
  pReader->tsdReaderSetLastScanCandidate = tsdbReaderSetLastScanCandidate;
  pReader->tsdReaderRetrieveSelectedDataBlock =
      tsdbReaderRetrieveSelectedDataBlock;
  pReader->tsdReaderSetBlockSmaMode = tsdbReaderSetBlockSmaMode;

  pReader->tsdReaderNotifyClosing = (void (*)(void*))tsdbReaderSetCloseFlag;
  pReader->tsdReaderResetStatus = tsdbReaderReset2;

  pReader->tsdReaderGetDataBlockDistInfo = tsdbGetFileBlocksDistInfo2;
  pReader->tsdReaderGetDatablock = tsdbGetDataBlock;
  pReader->tsdReaderSetDatablock = tsdbSetDataBlock;
  pReader->tsdReaderSetCapacity = tsdbSetReaderCapacity;
  pReader->tsdReaderGetNumOfInMemRows = tsdbGetNumOfRowsInMemTable2;  // todo this function should be moved away

  pReader->tsdSetQueryTableList = tsdbSetTableList2;
  pReader->tsdSetReaderTaskId = tsdbReaderSetId;

  pReader->tsdSetFilesetDelimited = (void (*)(void*))tsdbSetFilesetDelimited;
  pReader->tsdSetSetNotifyCb = (void (*)(void*, TsdReaderNotifyCbFn, void*))tsdbReaderSetNotifyCb;

  // file set iterate
  pReader->fileSetReaderOpen = tsdbFileSetReaderOpen;
  pReader->fileSetReadNext = tsdbFileSetReaderNext;
  pReader->fileSetGetEntryField = tsdbFileSetGetEntryField;
  pReader->fileSetReaderClose = tsdbFileSetReaderClose;
  pReader->collectTableFileRanges = tsdbCollectTableFileRanges;
  pReader->countBlocksInRange = tsdbCountBlocksInRange;

  // retrieve first/last ts for each table
  pReader->tsdCreateFirstLastTsIter = tsdbCreateFirstLastTsIter;
  pReader->tsdNextFirstLastTsBlock = tsdbNextFirstLastTsBlock;
  pReader->tsdDestroyFirstLastTsIter = tsdbDestroyFirstLastTsIter;
  pReader->tsdReaderStepDone = (int32_t (*)(void*, int64_t))tsdbReaderStepDone;
  pReader->tsdReaderSetExecInfo =
    (void (*)(const void*, STableScanAnalyzeInfo*))tsdbReaderSetExecInfo;
}

void initMetadataAPI(SStoreMeta* pMeta) {
  pMeta->isTableExisted = metaIsTableExist;

  pMeta->openTableMetaCursor = metaOpenTbCursor;
  pMeta->closeTableMetaCursor = metaCloseTbCursor;
  pMeta->pauseTableMetaCursor = metaPauseTbCursor;
  pMeta->resumeTableMetaCursor = metaResumeTbCursor;
  pMeta->cursorNext = metaTbCursorNext;
  pMeta->cursorPrev = metaTbCursorPrev;

  pMeta->getBasicInfo = vnodeGetInfo;
  pMeta->tbNameInHashRange = vnodeTbNameInHashRange;
  pMeta->getSecurityLevel = vnodeGetSecurityLevel;
  pMeta->getVnodePrecision = vnodeGetTsdbPrecision;
  pMeta->getNumOfChildTables = metaGetStbStats;
  pMeta->getVtableGen = metaGetVtableGenFromVnode;
  pMeta->getVtableSuidGen = metaGetVtableSuidGenFromVnode;
  pMeta->getRegisteredVtableSuidGen = metaGetRegisteredVtableSuidGenFromVnode;
  pMeta->getVtableGenForAll = metaGetVtableGenForAllFromVnode;

  pMeta->getChildTableList = vnodeGetCtbIdList;

  pMeta->storeGetIndexInfo = vnodeGetIdx;
  pMeta->getInvertIndex = vnodeGetIvtIdx;

  pMeta->extractTagVal = (const void* (*)(const void*, int16_t, STagVal*))metaGetTableTagVal;
  pMeta->getTableTags = metaGetTableTags;
  pMeta->getTableTagsByUidVersion = metaGetTableTagsByUidsVersion;
  pMeta->resolveVTableTagChain    = vnodeResolveVTableTagChain;
  pMeta->resolveStreamVTableFilterTags = vnodeResolveStreamVTableFilterTags;
  pMeta->getStreamLiteralTagGeneration = vnodeGetStreamLiteralTagGeneration;
  pMeta->isVirtualSuperTable      = vnodeIsVirtualSuperTable;

  pMeta->getTableUidByName = metaGetTableUidByName;
  pMeta->getTableUidsByNames = metaGetTableUidsByNames;
  pMeta->getTableInfosByNames = metaGetTableInfosByNames;
  pMeta->getTableTypeSuidByName = metaGetTableTypeSuidByName;
  pMeta->getTableNameByUid = metaGetTableNameByUid;

  pMeta->getTableSchema = vnodeGetTableSchema;
  pMeta->storeGetTableList = vnodeGetTableList;

  pMeta->getCachedTableList = metaGetCachedTableUidList;
  pMeta->putCachedTableList = metaUidFilterCachePut;
  pMeta->getStableCachedTableList = metaStableTagFilterCacheGet;
  pMeta->warmupStableCachedTableList = metaWarmupStableTagFilterCache;
  pMeta->putStableCachedTableList = metaStableTagFilterCachePut;

  pMeta->metaGetCachedTbGroup = metaGetCachedTbGroup;
  pMeta->metaPutTbGroupToCache = metaPutTbGroupToCache;

  pMeta->openCtbCursor = metaOpenCtbCursor;
  pMeta->resumeCtbCursor = metaResumeCtbCursor;
  pMeta->pauseCtbCursor = metaPauseCtbCursor;
  pMeta->closeCtbCursor = metaCloseCtbCursor;
  pMeta->ctbCursorNext = metaCtbCursorNext;
  pMeta->getDBSize = vnodeGetDBSize;
  pMeta->getLastCacheStats = vnodeGetLastCacheStats;
  pMeta->getLastCacheStatsBasic = vnodeGetLastCacheStatsBasic;

  pMeta->metaGetCachedRefDbs = metaGetCachedRefDbs;
  pMeta->metaPutRefDbsToCache = metaPutRefDbsToCache;
  pMeta->hasPendingTxnEntries = vnodeHasPendingTxnEntries;
  pMeta->metaGetCachedExtSources = metaGetCachedExtSources;
  pMeta->metaPutExtSourcesToCache = metaPutExtSourcesToCache;
}

void initTqAPI(SStoreTqReader* pTq) {
#ifdef USE_TQ
  pTq->tqReaderOpen = tqReaderOpen;

  pTq->tqReaderClose = tqReaderClose;
  pTq->tqReaderSeek = tqReaderSeek;

  pTq->tqGetTablePrimaryKey = tqGetTablePrimaryKey;
  pTq->tqSetTablePrimaryKey = tqSetTablePrimaryKey;
  pTq->tqReaderNextBlockInWal = tqNextBlockInWal;
  pTq->tqUpdateTableTagCache = tqUpdateTableTagCache;

  pTq->tqReaderAddTables = tqReaderAddTbUidList;
  pTq->tqReaderSetQueryTableList = tqReaderSetTbUidList;

  pTq->tqReaderRemoveTables = tqReaderRemoveTbUidList;

  pTq->tqReaderIsQueriedTable = tqReaderIsQueriedTable;
  pTq->tqReaderCurrentBlockConsumed = tqCurrentBlockConsumed;

  pTq->tqReaderGetWalReader = tqGetWalReader;  // todo remove it

  pTq->tqReaderSetSubmitMsg = tqReaderSetSubmitMsg;  // todo remove it

  pTq->tqGetResultBlockTime = tqGetResultBlockTime;
#endif
}

void initMetaReaderAPI(SStoreMetaReader* pMetaReader) {
  pMetaReader->initReader = _metaReaderInit;
  pMetaReader->clearReader = metaReaderClear;

  pMetaReader->getTableEntryByUid = metaReaderGetTableEntryByUid;
  pMetaReader->getTableEntryByVersionUid = metaReaderGetTableEntryByVersionUid;

  pMetaReader->getEntryGetUidCache = metaReaderGetTableEntryByUidCache;
  pMetaReader->getTableEntryByName = metaGetTableEntryByName;
  pMetaReader->getTableEntryByVersionName = metaGetTableEntryByVersionName;

  pMetaReader->readerReleaseLock = metaReaderReleaseLock;
}

void initMetaFilterAPI(SMetaDataFilterAPI* pFilter) {
  pFilter->metaFilterCreateTime = metaFilterCreateTime;
  pFilter->metaFilterTableIds = metaFilterTableIds;
  pFilter->metaFilterTableName = metaFilterTableName;
  pFilter->metaFilterTtl = metaFilterTtl;
  pFilter->metaJsonIndexSearch = metaJsonIndexSearch;
}

void initCacheFn(SStoreCacheReader* pCache) {
  pCache->openReader = tsdbCacherowsReaderOpen;
  pCache->closeReader = tsdbCacherowsReaderClose;
  pCache->retrieveRows = tsdbRetrieveCacheRows;
  pCache->reuseReader = tsdbReuseCacherowsReader;
}

void initSnapshotFn(SStoreSnapshotFn* pSnapshot) {
  pSnapshot->taosXGetTablePrimaryKey = taosXGetTablePrimaryKey;
  pSnapshot->taosXSetTablePrimaryKey = taosXSetTablePrimaryKey;
  pSnapshot->setForSnapShot = setForSnapShot;
  pSnapshot->destroySnapshot = destroySnapContext;
  pSnapshot->getMetaTableInfoFromSnapshot = getMetaTableInfoFromSnapshot;
  pSnapshot->getTableInfoFromSnapshot = getTableInfoFromSnapshot;
}
