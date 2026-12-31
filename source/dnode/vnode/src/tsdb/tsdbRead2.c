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

#include "osDef.h"
#include "tcommon.h"
#include "tcompare.h"
#include "tdatablock.h"
#include "thash.h"
#include "tRealloc.h"
#include "tsdb.h"
#include "tsdbDataFileRW.h"
#include "tsdbFS2.h"
#include "tsdbMerge.h"
#include "tsdbReadUtil.h"
#include "tsdbSttFileRW.h"
#include "tsdbUtil2.h"
#include "tsimplehash.h"
#include "vnode.h"
#include "wal.h"
#include "tutil.h"

#define ASCENDING_TRAVERSE(o)       (o == TSDB_ORDER_ASC)
#define getCurrentKeyInSttBlock(_r) (&((_r)->currentKey))
#define tColRowGetKeyDeepCopy(_pBlock, _irow, _slotId, _pKey, _pkBytes)                         \
  do {                                                                                          \
    (_pKey)->ts = (_pBlock)->aTSKEY[(_irow)];                                                   \
    (_pKey)->numOfPKs = 0;                                                                      \
    if ((_slotId) != -1) {                                                                      \
      code = tsdbBlockDataGetPrimaryKeyDeepCopy(_pBlock, _irow, _slotId, _pKey, (_pkBytes));    \
      TSDB_CHECK_CODE(code, lino, _end);                                                        \
    }                                                                                           \
  } while (0)

#define outOfTimeWindow(_ts, _window) (((_ts) > (_window)->ekey) || ((_ts) < (_window)->skey))

typedef struct {
  bool overlapWithNeighborBlock;
  bool hasDupTs;
  bool overlapWithDelInfo;
  bool overlapWithSttBlock;
  bool overlapWithKeyInBuf;
  bool partiallyRequired;
  bool moreThanCapcity;
} SDataBlockToLoadInfo;

static void releaseSharedFileBlock(STsdbReader* reader) {
  if (reader->pSharedFileBlock != NULL) {
    tsdbScanBlockCacheRelease(reader->pTsdb, reader->pSharedFileBlock);
    reader->pSharedFileBlock = NULL;
    reader->status.fileBlockData = (SBlockData){0};
  }
}

static void resetFileBlockData(STsdbReader* reader) {
  releaseSharedFileBlock(reader);
  tBlockDataReset(&reader->status.fileBlockData);
}

static void clearLastScanBlock(STsdbReader* reader) {
  if (reader->lastScan.active) {
    (void)tsdbRetainDataBlockPages(reader->pFileReader, false);
    resetFileBlockData(reader);
  }
  blockDataDestroy(reader->lastScan.pFilterBlock);
  taosMemoryFree(reader->lastScan.pRowMap);
  memset(&reader->lastScan, 0, sizeof(reader->lastScan));
  if (reader->resBlockInfo.pResBlock != NULL) {
    reader->resBlockInfo.pResBlock->info.lastScanCandidate = false;
  }
}

static bool isLastScanMode(ELastScanType mode) {
  return mode >= LAST_SCAN_LAST_ONLY && mode <= LAST_SCAN_MIXED;
}

static int32_t setLastScanPolicy(STsdbReader* reader,
                                 const SQueryTableDataCond* cond) {
  clearLastScanBlock(reader);
  reader->info.allowLastScanTail = false;
  reader->info.lastScanType = LAST_SCAN_NONE;
  tsdbDataFileReaderSetBatchRead(reader->pFileReader, false);
  taosArrayDestroy(reader->info.pFilterInputColIds);
  taosArrayDestroy(reader->info.pLastInputColIds);
  reader->info.pFilterInputColIds = NULL;
  reader->info.pLastInputColIds = NULL;
  if (!isLastScanMode(cond->lastScanType)) return TSDB_CODE_SUCCESS;

  SArray* filters = NULL;
  SArray* lasts = NULL;
  if (cond->pFilterInputColIds != NULL) {
    filters = taosArrayDup(cond->pFilterInputColIds, NULL);
    if (filters == NULL) return terrno;
  }
  if (cond->pLastInputColIds != NULL) {
    lasts = taosArrayDup(cond->pLastInputColIds, NULL);
    if (lasts == NULL) {
      taosArrayDestroy(filters);
      return terrno;
    }
  }
  reader->info.pFilterInputColIds = filters;
  reader->info.pLastInputColIds = lasts;
  reader->info.lastScanType = cond->lastScanType;
  reader->info.allowLastScanTail = cond->allowLastScanTail;
  tsdbDataFileReaderSetBatchRead(reader->pFileReader, true);
  return TSDB_CODE_SUCCESS;
}

static int32_t getCurrentBlockInfo(SDataBlockIter* pBlockIter, SFileDataBlockInfo** pInfo, const char* idStr);
static int32_t buildDataBlockFromBufImpl(STableBlockScanInfo* pBlockScanInfo, int64_t endKey, int32_t capacity,
                                         STsdbReader* pReader);
static int32_t getValidMemRow(SIterInfo* pIter, const SArray* pDelList, STsdbReader* pReader, TSDBROW** pRes);
static int32_t doMergeRowsInFileBlocks(SBlockData* pBlockData, STableBlockScanInfo* pScanInfo, SRowKey* pKey,
                                       STsdbReader* pReader);
static int32_t doMergeRowsInSttBlock(SSttBlockReader* pSttBlockReader, STableBlockScanInfo* pScanInfo,
                                     SRowMerger* pMerger, int32_t pkSrcSlot, SVersionRange* pVerRange, const char* id);
static int32_t doMergeRowsInBuf(SIterInfo* pIter, uint64_t uid, SRowKey* pCurKey, SArray* pDelList,
                                STsdbReader* pReader);
static int32_t doAppendRowFromTSRow(SSDataBlock* pBlock, STsdbReader* pReader, SRow* pTSRow,
                                    STableBlockScanInfo* pScanInfo);
static int32_t doAppendRowFromFileBlock(SSDataBlock* pResBlock, STsdbReader* pReader, SBlockData* pBlockData,
                                        int32_t rowIndex);
static void    setComposedBlockFlag(STsdbReader* pReader, bool composed);
static int32_t hasBeenDropped(const SArray* pDelList, int32_t* index, int64_t key, int64_t ver, int32_t order,
                              SVersionRange* pVerRange, bool hasPk, bool* dropped);

static int32_t doMergeMemTableMultiRows(TSDBROW* pRow, SRowKey* pKey, uint64_t uid, SIterInfo* pIter, SArray* pDelList,
                                        TSDBROW* pResRow, STsdbReader* pReader, bool* freeTSRow);
static int32_t doMergeMemIMemRows(TSDBROW* pRow, SRowKey* pRowKey, TSDBROW* piRow, SRowKey* piRowKey,
                                  STableBlockScanInfo* pBlockScanInfo, STsdbReader* pReader, SRow** pTSRow);
static int32_t mergeRowsInFileBlocks(SBlockData* pBlockData, STableBlockScanInfo* pBlockScanInfo, SRowKey* pKey,
                                     STsdbReader* pReader);
static int32_t mergeRowsInSttBlocks(SSttBlockReader* pSttBlockReader, STableBlockScanInfo* pScanInfo,
                                    STsdbReader* pReader);

static int32_t initDelSkylineIterator(STableBlockScanInfo* pBlockScanInfo, int32_t order, SReadCostSummary* pCost);
static void getTsdbByRetentions(SVnode* pVnode, SQueryTableDataCond* pCond, SRetention* retentions, const char* idstr,
                                int8_t* pLevel, STsdb** pTsdb);
static SVersionRange getQueryVerRange(SVnode* pVnode, SQueryTableDataCond* pCond);
static int32_t       doBuildDataBlock(STsdbReader* pReader);
static int32_t       getCurrentKeyInBuf(STableBlockScanInfo* pScanInfo, STsdbReader* pReader, TSDBKEY* key);
static bool          hasDataInFileBlock(const SBlockData* pBlockData, const SFileBlockDumpInfo* pDumpInfo);
static bool          hasDataInSttBlock(STableBlockScanInfo* pInfo);
static int32_t       initBlockDumpInfo(STsdbReader* pReader, SDataBlockIter* pBlockIter);
static int32_t       getInitialDelIndex(const SArray* pDelSkyline, int32_t order);
static int32_t       resetTableListIndex(SReaderStatus* pStatus, const char* id);
static void          getMemTableTimeRange(STsdbReader* pReader, int64_t* pMaxKey, int64_t* pMinKey);
static void          updateComposedBlockInfo(STsdbReader* pReader, double el, STableBlockScanInfo* pBlockScanInfo);
static int32_t       buildFromPreFilesetBuffer(STsdbReader* pReader);

static void resetPreFilesetMemTableListIndex(SReaderStatus* pStatus);
int32_t     tsdbReaderSuspend2(STsdbReader* pReader);
static int32_t takeReaderSnapshot(STsdbReader* pReader);

FORCE_INLINE int32_t pkCompEx(SRowKey* p1, SRowKey* p2) {
  if (p2 == NULL) {
    return 1;
  }

  if (p1 == NULL) {
    return -1;
  }

  if (p1->ts < p2->ts) {
    return -1;
  } else if (p1->ts > p2->ts) {
    return 1;
  }

  if (p1->numOfPKs == 0) {
    return 0;
  } else {
    return tRowKeyCompare(p1, p2);
  }
}

// the pk value length comes from the file/row, it must fit the schema-sized key buffer (without var header)
int32_t tsdbCheckPkDataLen(int32_t nData, int32_t pkBytes) {
  if (nData < 0 || pkBytes < (int32_t)VARSTR_HEADER_SIZE || nData > pkBytes - (int32_t)VARSTR_HEADER_SIZE) {
    return TSDB_CODE_INVALID_PARA;
  }
  return TSDB_CODE_SUCCESS;
}

int32_t tsdbBlockDataGetPrimaryKeyDeepCopy(SBlockData* pBlock, int32_t irow, int32_t slotId, SRowKey* pKey,
                                           int32_t pkBytes) {
  int32_t   code = TSDB_CODE_SUCCESS;
  int32_t   lino = 0;
  SColData* pColData = NULL;
  SColVal   cv;

  TSDB_CHECK_CONDITION((pBlock != NULL) && (pBlock->aColData != NULL), code, lino, _end, TSDB_CODE_INVALID_PARA);
  TSDB_CHECK_NULL(pKey, code, lino, _end, TSDB_CODE_INVALID_PARA);

  TSDB_CHECK_CONDITION(slotId >= 0 && slotId < pBlock->nColData, code, lino, _end, TSDB_CODE_INVALID_PARA);
  pColData = &pBlock->aColData[slotId];

  code = tColDataGetValue(pColData, irow, &cv);
  TSDB_CHECK_CODE(code, lino, _end);

  pKey->numOfPKs = 1;
  pKey->pks[0].type = cv.value.type;

  if (IS_SCALAR_PRIMARY_KEY_TYPE(cv.value.type)) {
    valueCloneDatum(pKey->pks, &cv.value, cv.value.type);
  } else {
    code = tsdbCheckPkDataLen(cv.value.nData, pkBytes);
    TSDB_CHECK_CODE(code, lino, _end);
    TSDB_CHECK_NULL(pKey->pks[0].pData, code, lino, _end, TSDB_CODE_INVALID_PARA);
    pKey->pks[0].nData = cv.value.nData;
    if (cv.value.nData > 0) {
      TSDB_CHECK_NULL(cv.value.pData, code, lino, _end, TSDB_CODE_INVALID_PARA);
      TAOS_MEMCPY(pKey->pks[0].pData, cv.value.pData, cv.value.nData);
    }
  }

_end:
  if (code != TSDB_CODE_SUCCESS) {
    tsdbError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

// for test purpose, todo remove it
static int32_t tGetPrimaryKeyIndex(uint8_t* p, SPrimaryKeyIndex* index) {
  int32_t n = 0;
  n += tGetI8(p + n, &index->type);
  n += tGetU32v(p + n, &index->offset);
  return n;
}

int32_t tsdbRowGetPrimaryKeyDeepCopy(SRow* pRow, SRowKey* pKey, int32_t pkBytes) {
  int32_t          code = TSDB_CODE_SUCCESS;
  int32_t          lino = 0;
  SPrimaryKeyIndex indices[TD_MAX_PK_COLS];
  uint8_t*         data = NULL;
  int32_t          len = 0;

  TSDB_CHECK_NULL(pRow, code, lino, _end, TSDB_CODE_INVALID_PARA);
  if (pRow->numOfPKs > 0) {
    TSDB_CHECK_NULL(pRow->data, code, lino, _end, TSDB_CODE_INVALID_PARA);
    TSDB_CHECK_NULL(pKey, code, lino, _end, TSDB_CODE_INVALID_PARA);
  }

  TSDB_CHECK_CONDITION(pRow->numOfPKs <= TD_MAX_PK_COLS, code, lino, _end, TSDB_CODE_INVALID_PARA);

  data = pRow->data;
  for (int32_t i = 0; i < pRow->numOfPKs; i++) {
    data += tGetPrimaryKeyIndex(data, &indices[i]);
  }

  // primary keys
  for (int32_t i = 0; i < pRow->numOfPKs; i++) {
    pKey->pks[i].type = indices[i].type;

    uint8_t* tdata = data + indices[i].offset;
    if (pRow->flag >> 4) {
      tdata += tGetI16v(tdata, NULL);
    }

    if (IS_VAR_DATA_TYPE(indices[i].type)) {
      uint32_t nData = 0;
      tdata += tGetU32v(tdata, &nData);
      code = tsdbCheckPkDataLen((int32_t)nData, pkBytes);
      TSDB_CHECK_CODE(code, lino, _end);
      TSDB_CHECK_NULL(pKey->pks[i].pData, code, lino, _end, TSDB_CODE_INVALID_PARA);
      pKey->pks[i].nData = nData;
      TAOS_MEMCPY(pKey->pks[i].pData, tdata, nData);
    } else {
      valueSetDatum(pKey->pks + i, indices[i].type, data + indices[i].offset, tDataTypes[pKey->pks[i].type].bytes);
    }
  }

_end:
  if (code != TSDB_CODE_SUCCESS) {
    tsdbError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

static int32_t setColumnIdSlotList(SBlockLoadSuppInfo* pSupInfo, SColumnInfo* pCols, const int32_t* pSlotIdList,
                                   int32_t numOfCols) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;

  TSDB_CHECK_NULL(pSupInfo, code, lino, _end, TSDB_CODE_INVALID_PARA);
  if (numOfCols > 0) {
    TSDB_CHECK_NULL(pSlotIdList, code, lino, _end, TSDB_CODE_INVALID_PARA);
    TSDB_CHECK_NULL(pCols, code, lino, _end, TSDB_CODE_INVALID_PARA);
  }

  pSupInfo->pk.pk = 0;
  pSupInfo->numOfPks = 0;
  pSupInfo->pkSrcSlot = -1;
  pSupInfo->pkDstSlot = -1;
  pSupInfo->smaValid = true;
  pSupInfo->smaOnAnyCol = false;
  pSupInfo->numOfCols = numOfCols;

  pSupInfo->colId = taosMemoryCalloc(numOfCols, sizeof(int16_t) * 2 + POINTER_BYTES + sizeof(bool));
  TSDB_CHECK_NULL(pSupInfo->colId, code, lino, _end, terrno);

  pSupInfo->slotId = (int16_t*)((char*)pSupInfo->colId + (sizeof(int16_t) * numOfCols));
  pSupInfo->buildBuf = (char**)((char*)pSupInfo->slotId + (sizeof(int16_t) * numOfCols));
  // Zeroed by the calloc above: a reader that never gets a schema keeps every
  // column "unknown", which is the conservative answer.
  pSupInfo->colHasSma = (bool*)((char*)pSupInfo->buildBuf + POINTER_BYTES * numOfCols);
  // pCols must be in ascending colId order. The merge walks that fill the
  // aggregate arrays (updateBlockSMAInfo, doFillNullColSMA) and the fill-back
  // loop in tsdbRetrieveDatablockSMA2 all rely on that order.
  for (int32_t i = 0; i < numOfCols; ++i) {
    TSDB_CHECK_CONDITION(pSlotIdList[i] >= 0 && pSlotIdList[i] <= INT16_MAX, code, lino, _end,
                         TSDB_CODE_INVALID_PARA);
    pSupInfo->colId[i] = pCols[i].colId;
    pSupInfo->slotId[i] = pSlotIdList[i];

    if (pCols[i].pk) {
      pSupInfo->pk = pCols[i];
      pSupInfo->pkSrcSlot = i - 1;
      pSupInfo->pkDstSlot = pSlotIdList[i];
      pSupInfo->numOfPks += 1;
    }

    if (IS_VAR_DATA_TYPE(pCols[i].type)) {
      pSupInfo->buildBuf[i] = taosMemoryMalloc(pCols[i].bytes);
      if (pSupInfo->buildBuf[i] == NULL) {
        tsdbError("failed to prepare memory for set columnId slot list, size:%d, code:%s", pCols[i].bytes,
                  tstrerror(terrno));
      }
      TSDB_CHECK_NULL(pSupInfo->buildBuf[i], code, lino, _end, terrno);
    } else {
      pSupInfo->buildBuf[i] = NULL;
    }
  }

_end:
  if (code != TSDB_CODE_SUCCESS) {
    tsdbError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

// Fills the per-column "block SMA enabled" cache used by the per-block synthesis
// (doFillNullColSMA). Callers must pass a resolved schema: pSupInfo->colId is in
// ascending order and so are the schema columns, so both are walked in a single
// merged pass. A requested column that is not in the schema stays false ("unknown
// statistics"); it must never get a synthesized all-NULL aggregate that could
// prune real values.
static void cacheBlockSmaFlags(const STSchema* pSchema, SBlockLoadSuppInfo* pSupInfo) {
  if (pSchema == NULL || pSupInfo == NULL || pSupInfo->colHasSma == NULL) {
    return;
  }

  int32_t si = 0;
  pSupInfo->smaOnAnyCol = false;
  for (int32_t k = 0; k < pSupInfo->numOfCols; ++k) {
    int16_t colId = pSupInfo->colId[k];
    if (PRIMARYKEY_TIMESTAMP_COL_ID == colId) {
      pSupInfo->colHasSma[k] = true;
      continue;
    }
    while (si < pSchema->numOfCols && pSchema->columns[si].colId < colId) {
      si += 1;
    }
    pSupInfo->colHasSma[k] =
        si < pSchema->numOfCols && pSchema->columns[si].colId == colId && IS_BSMA_ON(&pSchema->columns[si]);
    if (pSupInfo->colHasSma[k]) {
      pSupInfo->smaOnAnyCol = true;
    }
  }
}

static int32_t updateBlockSMAInfo(STSchema* pSchema, SBlockLoadSuppInfo* pSupInfo) {
  int32_t   code = TSDB_CODE_SUCCESS;
  int32_t   lino = 0;
  int32_t   i = 0, j = 0;
  STColumn* pTCol = NULL;

  TSDB_CHECK_NULL(pSchema, code, lino, _end, TSDB_CODE_INVALID_PARA);
  TSDB_CHECK_NULL(pSupInfo, code, lino, _end, TSDB_CODE_INVALID_PARA);

  // A missing schema (TMQ replay, or a table dropped while the reader is alive)
  // leaves smaOnAnyCol false. Callers then skip the per-column synthesis and read
  // the data blocks: conservative and correct, the all-NULL synthesis must never
  // run without knowing which columns enable block SMA.

  while (i < pSchema->numOfCols && j < pSupInfo->numOfCols) {
    pTCol = &pSchema->columns[i];
    if (pTCol->colId == pSupInfo->colId[j]) {
      if (!IS_BSMA_ON(pTCol) && (PRIMARYKEY_TIMESTAMP_COL_ID != pTCol->colId)) {
        pSupInfo->smaValid = false;
        goto _end;
      }

      i += 1;
      j += 1;
    } else if (pTCol->colId < pSupInfo->colId[j]) {  // do nothing
      i += 1;
    } else {
      code = TSDB_CODE_TDB_INVALID_TABLE_SCHEMA_VER;
      TSDB_CHECK_CODE(code, lino, _end);
    }
  }

_end:
  // LAST_NULL_ONLY and MAX_ONLY consume the block SMA column by column, so a
  // record can still serve them when only some queried columns have block SMA
  // enabled. Remember whether any (non primary key) column does; the record
  // read is skipped entirely otherwise, see tsdbRetrieveDatablockSMA2.
  //
  // The per-column answer is cached here, once per reader, because the per-block
  // synthesis (doFillNullColSMA) would otherwise rescan the schema for every
  // requested column of every block read. pSchema is non-NULL here: the entry
  // TSDB_CHECK_NULL above turns a missing schema into a non-success code before
  // this label is reached, so the cache is never filled from an unknown schema.
  // A reader whose schema only becomes known later refreshes the cache in
  // getTableSchemaImpl().
  if (code == TSDB_CODE_SUCCESS) {
    cacheBlockSmaFlags(pSchema, pSupInfo);
  }
  if (code != TSDB_CODE_SUCCESS) {
    tsdbError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

static bool isEmptyQueryTimeWindow(const STimeWindow* pWindow) {
  return (pWindow == NULL) || (pWindow->skey > pWindow->ekey);
}

// Update the query time window according to the data time to live(TTL) information, in order to avoid to return
// the expired data to client, even it is queried already.
static int32_t updateQueryTimeWindow(STsdb* pTsdb, STimeWindow* pWindow, STimeWindow* out) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  int64_t earlyTs = 0;

  TSDB_CHECK_NULL(pTsdb, code, lino, _end, TSDB_CODE_INVALID_PARA);
  TSDB_CHECK_NULL(pWindow, code, lino, _end, TSDB_CODE_INVALID_PARA);
  TSDB_CHECK_NULL(out, code, lino, _end, TSDB_CODE_INVALID_PARA);

  earlyTs = tsdbGetEarliestTs(pTsdb);
  *out = *pWindow;
  if (out->skey < earlyTs) {
    out->skey = earlyTs;
  }

_end:
  if (code != TSDB_CODE_SUCCESS) {
    tsdbError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

// init file iterator
static int32_t initFilesetIterator(SFilesetIter* pIter, TFileSetArray* pFileSetArray, STsdbReader* pReader) {
  int32_t             code = TSDB_CODE_SUCCESS;
  int32_t             lino = 0;
  SBlockLoadSuppInfo* pInfo = NULL;
  SSttBlockReader*    pSttReader = NULL;
  size_t              numOfFileset = 0;
  bool                asc = false;

  TSDB_CHECK_NULL(pIter, code, lino, _end, TSDB_CODE_INVALID_PARA);
  TSDB_CHECK_NULL(pFileSetArray, code, lino, _end, TSDB_CODE_INVALID_PARA);
  TSDB_CHECK_NULL(pReader, code, lino, _end, TSDB_CODE_INVALID_PARA);

  pInfo = &pReader->suppInfo;
  numOfFileset = TARRAY2_SIZE(pFileSetArray);
  asc = ASCENDING_TRAVERSE(pReader->info.order);

  pIter->index = asc ? -1 : numOfFileset;
  pIter->order = pReader->info.order;
  pIter->pFilesetList = pFileSetArray;
  pIter->numOfFiles = numOfFileset;
  if (pReader->groupReader) {
    int32_t lo = 0, hi = numOfFileset;
    while (lo < hi) {
      int32_t     mid = lo + (hi - lo) / 2;
      STimeWindow window;
      tsdbFidKeyRange(pFileSetArray->data[mid]->fid, pReader->pTsdb->keepCfg.days, pReader->pTsdb->keepCfg.precision,
                      &window.skey, &window.ekey);
      if (asc ? window.ekey < pReader->info.window.skey : window.skey <= pReader->info.window.ekey)
        lo = mid + 1;
      else
        hi = mid;
    }
    pIter->index = asc ? lo - 1 : lo;
  }

  if (pIter->pSttBlockReader == NULL) {
    pIter->pSttBlockReader = taosMemoryCalloc(1, sizeof(struct SSttBlockReader));
    if (pIter->pSttBlockReader == NULL) {
      tsdbError("failed to prepare the last block iterator, since:%s %s", tstrerror(terrno), pReader->idStr);
    }
    TSDB_CHECK_NULL(pIter->pSttBlockReader, code, lino, _end, terrno);
  }

  pSttReader = pIter->pSttBlockReader;
  pSttReader->order = pReader->info.order;
  pSttReader->window = pReader->info.window;
  pSttReader->verRange = pReader->info.verRange;
  pSttReader->numOfPks = pReader->suppInfo.numOfPks;
  pSttReader->pkBytes = pReader->suppInfo.pk.bytes;
  pSttReader->uid = 0;

  tMergeTreeClose(&pSttReader->mergeTree);
  code = initRowKey(&pSttReader->currentKey, INT64_MIN, pInfo->numOfPks, pInfo->pk.type, pInfo->pk.bytes, asc);
  if (code != TSDB_CODE_SUCCESS) {
    tsdbError("failed init row key, %s", pReader->idStr);
  } else {
    tsdbDebug("init fileset iterator, total files:%d %s", pIter->numOfFiles, pReader->idStr);
  }
  TSDB_CHECK_CODE(code, lino, _end);

_end:
  if (code != TSDB_CODE_SUCCESS) {
    tsdbError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

/*
 * ---- per-fileset STT iterator cache helpers ----
 *
 * The cache stores SLDataIter arrays (containing open SSttFileReader handles
 * and decompressed SSttBlockLoadInfo) keyed by fileset fid.  It is safe to
 * reuse across groups because:
 *   1. The reader holds a read snapshot (tsdbTakeReadSnap2) for
 *      its entire lifetime.
 *   2. STT files are immutable  -  new writes or compactions create new files;
 *      existing files are never modified in-place.
 *   3. The snapshot pins file versions, so cached file handles and decompressed
 *      stats remain valid as long as the snapshot is held.
 *
 * On suspend (tsdbReaderSuspend2), the snapshot is released and a new one is
 * acquired on resume.  The new snapshot may reference a different set of STT
 * files (compaction may have merged or removed files), so all cached handles
 * become stale and must be destroyed.  See destroyFilesetSttCache() call in
 * doSuspendCurrentReader().
 */
static void destroyFilesetSttCache(STsdbReader* pReader) {
  if (pReader->pFilesetSttCache == NULL) {
    return;
  }

  void* pIter = taosHashIterate(pReader->pFilesetSttCache, NULL);
  while (pIter != NULL) {
    SArray* pCached = *(SArray**)pIter;
    destroySttBlockReader(pCached, &pReader->cost.sttCost);
    pIter = taosHashIterate(pReader->pFilesetSttCache, pIter);
  }

  taosHashCleanup(pReader->pFilesetSttCache);
  pReader->pFilesetSttCache = NULL;
}

static int32_t saveSttIterArrayToCache(STsdbReader* pReader, int32_t fid,
                                       SArray* pLDataIterArray) {
  if (pLDataIterArray == NULL) {
    return TSDB_CODE_SUCCESS;
  }
  if (pReader->pFilesetSttCache == NULL) {
    pReader->pFilesetSttCache =
        taosHashInit(16, taosGetDefaultHashFunction(TSDB_DATA_TYPE_INT),
                     false, HASH_NO_LOCK);
    if (pReader->pFilesetSttCache == NULL) {
      return terrno;
    }
  }
  /* Drop each reader's page I/O buffers before caching to cut footprint; see
   * tsdbSttFileReaderTrimBuffers for exactly what is kept (fd, metadata, blockData). */
  int32_t numOfLevel = taosArrayGetSize(pLDataIterArray);
  for (int32_t i = 0; i < numOfLevel; ++i) {
    SArray* pList = taosArrayGetP(pLDataIterArray, i);
    for (int32_t j = 0; j < taosArrayGetSize(pList); ++j) {
      SLDataIter* pIter = taosArrayGetP(pList, j);
      tsdbSttFileReaderTrimBuffers(pIter->pReader);
      if (pReader->groupReader) {
        SSttFileReader*    file = pIter->pReader;
        SSttBlockLoadInfo* info = pIter->pBlockLoadInfo;
        memset(pIter, 0, sizeof(*pIter));
        pIter->pReader = file;
        pIter->pBlockLoadInfo = info;
      }
    }
  }

  return taosHashPut(pReader->pFilesetSttCache, &fid, sizeof(fid),
                     &pLDataIterArray, sizeof(void*));
}

static SArray* restoreSttIterArrayFromCache(STsdbReader* pReader, int32_t fid) {
  if (pReader->pFilesetSttCache == NULL) {
    return NULL;
  }
  SArray** ppCached = taosHashGet(pReader->pFilesetSttCache, &fid, sizeof(fid));
  if (ppCached == NULL) {
    return NULL;
  }
  SArray* pCached = *ppCached;
  TAOS_UNUSED(taosHashRemove(pReader->pFilesetSttCache, &fid, sizeof(fid)));
  return pCached;
}

// ---- end cache helpers ----

/*
 * Per-fileset STT uid set.
 *
 * Every STT file carries a table directory (uid -> first/last key, row count). The union of
 * those directories over one fileset's STT files answers, in one lookup, the question the
 * per-table merge-tree open spends two binary searches per file to answer: does this table
 * hold an STT block here? A table absent from the union has none, so its merge-tree open can
 * be skipped entirely. The set is only built when every STT file of the fileset has complete
 * statistics; otherwise a negative answer could not be trusted and the set stays NULL.
 */
static void clearSttUidSet(SSttBlockReader* pSttBlockReader) {
  if (pSttBlockReader == NULL) {
    return;
  }
  if (pSttBlockReader->pUidSet != NULL) {
    tSimpleHashCleanup(pSttBlockReader->pUidSet);
    pSttBlockReader->pUidSet = NULL;
  }
  taosMemoryFreeClear(pSttBlockReader->uidArr);
  pSttBlockReader->uidArrSize = 0;
  pSttBlockReader->uidSetFid = -1;
}

static int32_t buildSttUidSet(SSttBlockReader* pSttBlockReader, STsdbReader* pReader) {
  if (pSttBlockReader == NULL || pReader == NULL || pReader->status.pCurrentFileset == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  SArray* pLevels = pReader->status.pLDataIterArray;
  if (pLevels == NULL) {
    return TSDB_CODE_SUCCESS;
  }

  int32_t uidCount = 0;
  for (int32_t j = 0; j < (int32_t)taosArrayGetSize(pLevels); ++j) {
    SArray* pList = taosArrayGetP(pLevels, j);
    if (pList == NULL) continue;
    for (int32_t i = 0; i < (int32_t)taosArrayGetSize(pList); ++i) {
      SLDataIter* pIter = taosArrayGetP(pList, i);
      /*
       * A missing iterator or missing statistics means the directory is unknown, not empty.
       * A negative answer built on that would skip a table that may hold STT blocks, so the
       * set is refused entirely and every table keeps the full per-table open.
       */
      if (pIter == NULL || pIter->pBlockLoadInfo == NULL || !pIter->pBlockLoadInfo->statisLoaded) {
        clearSttUidSet(pSttBlockReader);
        return TSDB_CODE_SUCCESS;
      }
      if (pIter->pBlockLoadInfo->info.pUid != NULL) {
        uidCount += (int32_t)taosArrayGetSize(pIter->pBlockLoadInfo->info.pUid);
      }
    }
  }

  int64_t setBuildT0 = taosGetTimestampUs();
  uint64_t* pUidArr = NULL;
  int32_t   numOfUids = 0;
  if (uidCount > 0) {
    pUidArr = taosMemoryMalloc(sizeof(uint64_t) * (size_t)uidCount);
    if (pUidArr == NULL) {
      return terrno;
    }
    for (int32_t j = 0; j < (int32_t)taosArrayGetSize(pLevels); ++j) {
      SArray* pList = taosArrayGetP(pLevels, j);
      if (pList == NULL) continue;
      for (int32_t i = 0; i < (int32_t)taosArrayGetSize(pList); ++i) {
        SLDataIter* pIter = taosArrayGetP(pList, i);
        if (pIter == NULL || pIter->pBlockLoadInfo == NULL) continue;
        SArray* pUids = pIter->pBlockLoadInfo->info.pUid;
        if (pUids == NULL) continue;
        for (int32_t k = 0; k < (int32_t)taosArrayGetSize(pUids); ++k) {
          int64_t* pUid = taosArrayGet(pUids, k);
          if (pUid == NULL) continue;
          pUidArr[numOfUids++] = (uint64_t)(*pUid);
        }
      }
    }
    taosSort(pUidArr, numOfUids, sizeof(uint64_t), uidComparFunc);
    int32_t w = 0;
    for (int32_t r = 0; r < numOfUids; ++r) {
      if (w == 0 || pUidArr[w - 1] != pUidArr[r]) {
        pUidArr[w++] = pUidArr[r];
      }
    }
    numOfUids = w;
  }

  SSHashObj* pSet = tSimpleHashInit(numOfUids > 0 ? numOfUids : 64,
                                    taosGetDefaultHashFunction(TSDB_DATA_TYPE_UBIGINT));
  if (pSet == NULL) {
    taosMemoryFree(pUidArr);
    return terrno;
  }
  for (int32_t k = 0; k < numOfUids; ++k) {
    uint64_t uid = pUidArr[k];
    int32_t  code = tSimpleHashPut(pSet, &uid, sizeof(uid), NULL, 0);
    if (code != TSDB_CODE_SUCCESS) {
      tSimpleHashCleanup(pSet);
      taosMemoryFree(pUidArr);
      return code;
    }
  }

  clearSttUidSet(pSttBlockReader);
  pSttBlockReader->pUidSet = pSet;
  pSttBlockReader->uidArr = pUidArr;
  pSttBlockReader->uidArrSize = numOfUids;
  pSttBlockReader->uidSetFid = pReader->status.pCurrentFileset->fid;
  return TSDB_CODE_SUCCESS;
}

static int32_t filesetIteratorNext(SFilesetIter* pIter, STsdbReader* pReader, bool* hasNext) {
  int32_t           code = TSDB_CODE_SUCCESS;
  int32_t           lino = 0;
  bool              asc = false;
  int32_t           step = 0;
  SReadCostSummary* pCost = NULL;
  STFileObj**       pFileObj = NULL;

  TSDB_CHECK_NULL(pIter, code, lino, _end, TSDB_CODE_INVALID_PARA);
  TSDB_CHECK_NULL(pReader, code, lino, _end, TSDB_CODE_INVALID_PARA);
  TSDB_CHECK_NULL(hasNext, code, lino, _end, TSDB_CODE_INVALID_PARA);

  asc = ASCENDING_TRAVERSE(pIter->order);
  step = asc ? 1 : -1;
  *hasNext = false;

  pIter->index += step;
  if ((asc && pIter->index >= pIter->numOfFiles) || ((!asc) && pIter->index < 0)) {
    *hasNext = false;
    goto _end;
  }

  pCost = &pReader->cost;

  TSDB_CHECK_NULL(pIter->pSttBlockReader, code, lino, _end, TSDB_CODE_INVALID_PARA);
  pIter->pSttBlockReader->uid = 0;
  clearSttUidSet(pIter->pSttBlockReader);
  tMergeTreeClose(&pIter->pSttBlockReader->mergeTree);

  /*
   * Save old STT iterators to cache (keyed by current fileset fid) or destroy
   * them.
   */
  bool retain = pReader->groupReader && !pReader->bFilesetDelimited;
  bool cached = false;
  if (pReader->bFilesetDelimited && pReader->status.pCurrentFileset != NULL) {
    int32_t oldFid = pReader->status.pCurrentFileset->fid;
    int32_t rc = saveSttIterArrayToCache(pReader, oldFid, pReader->status.pLDataIterArray);
    cached = (rc == TSDB_CODE_SUCCESS);
    if (!cached) {
      /*
       * Best-effort cache: the save failed, most likely because the query memory
       * pool is exhausted (taosHashInit/taosHashPut returned a memory error). We
       * fall back to destroying the iterators (the old, uncached read path) and
       * keep whatever is already cached  -  existing cache is never released for
       * the sake of one failed write. Count the skip for end-of-query reporting
       * and log at debug level to avoid spam when the pool stays full across many
       * fileset transitions. The caller owns pLDataIterArray; it is replaced
       * below regardless.
       */
      ++pReader->sttCacheSkipCnt;
      tsdbTrace("%p skip caching STT iterators for fid:%d, code:%s, keep old "
                "cache and use uncached read, %s",
                pReader, oldFid, tstrerror(rc), pReader->idStr);
    }
  }
  if (!cached && !retain) {
    destroySttBlockReader(pReader->status.pLDataIterArray, &pCost->sttCost);
  }

  /*
   * The replacement array is allocated after the fileset is resolved (below),
   * so that a cache hit restores the cached array directly instead of paying an
   * alloc/free round-trip on every fileset transition.
   */
  if (!retain) pReader->status.pLDataIterArray = NULL;

  // Check the envelope before acquiring a file resource.
  pReader->status.pCurrentFileset = NULL;
  STimeWindow win = {0};

  while (1) {
    TSDB_CHECK_CONDITION(pIter->index < pIter->pFilesetList->size, code, lino, _end, TSDB_CODE_INTERNAL_ERROR);
    STFileSet* fileset = pIter->pFilesetList->data[pIter->index];

    int32_t fid = fileset->fid;
    tsdbFidKeyRange(fid, pReader->pTsdb->keepCfg.days, pReader->pTsdb->keepCfg.precision, &win.skey, &win.ekey);

    // current file are no longer overlapped with query time window, ignore remain files
    if ((asc && win.skey > pReader->info.window.ekey) || (!asc && win.ekey < pReader->info.window.skey)) {
      tsdbDebug("%p remain files are not qualified for qrange:%" PRId64 "-%" PRId64 ", ignore, %s", pReader,
                pReader->info.window.skey, pReader->info.window.ekey, pReader->idStr);
      *hasNext = false;
      break;
    }

    if ((asc && (win.ekey < pReader->info.window.skey)) || ((!asc) && (win.skey > pReader->info.window.ekey))) {
      pIter->index += step;
      if ((asc && pIter->index >= pIter->numOfFiles) || ((!asc) && pIter->index < 0)) {
        *hasNext = false;
        break;
      }
      continue;
    }

    if (pReader->bFilesetDelimited && pReader->notifyFn &&
        pReader->type == TIMEWINDOW_RANGE_CONTAINED) {
      STsdReaderNotifyInfo info = {0};
      info.fileRange.window = win;
      pReader->notifyFn(TSD_READER_CHECK_FILESET, &info, pReader->notifyParam);
      if (info.fileRange.skip) {
        // Later filesets are farther away. The caller still drains memory.
        *hasNext = false;
        break;
      }
    }

    pReader->status.pCurrentFileset = fileset;
    if (pReader->brinTimeSummary.pFileset != fileset || pReader->brinTimeSummary.pSnapshot != pReader->pReadSnap ||
        pReader->brinTimeSummary.pHead != fileset->farr[TSDB_FTYPE_HEAD]) {
      clearBrinTimeSummary(pReader);
    }
    if (retain && pReader->pGroupSttFileset != fileset) {
      destroySttBlockReader(pReader->status.pLDataIterArray, &pCost->sttCost);
      pReader->status.pLDataIterArray = NULL;
      pReader->pGroupSttFileset = NULL;
    }
    clearLastScanBlock(pReader);
    tsdbDataFileReaderClose(&pReader->pFileReader);
    pFileObj = pReader->status.pCurrentFileset->farr;
    if (pFileObj[0] != NULL || pFileObj[3] != NULL) {
      SDataFileReaderConfig conf = {.tsdb = pReader->pTsdb, .szPage = pReader->pTsdb->pVnode->config.tsdbPageSize};

      conf.enableBatchRead = isLastScanMode(pReader->info.lastScanType);
      const char* filesName[4] = {0};

      if (pFileObj[0] != NULL) {
        conf.files[0].file = *pFileObj[0]->f;
        conf.files[0].exist = true;
        filesName[0] = pFileObj[0]->fname;

        conf.files[1].file = *pFileObj[1]->f;
        conf.files[1].exist = true;
        filesName[1] = pFileObj[1]->fname;

        // A head-only repair drops the sma file when it cannot be read, so a
        // file set with head and data but no sma is a valid state to read.
        if (pFileObj[2] != NULL) {
          conf.files[2].file = *pFileObj[2]->f;
          conf.files[2].exist = true;
          filesName[2] = pFileObj[2]->fname;
        }
      }

      if (pFileObj[3] != NULL) {
        conf.files[3].exist = true;
        conf.files[3].file = *pFileObj[3]->f;
        filesName[3] = pFileObj[3]->fname;
      }

      code = tsdbDataFileReaderOpen(filesName, &conf, &pReader->pFileReader);
      if (code != TSDB_CODE_SUCCESS && pReader->groupReader) tsdbDataFileReaderClose(&pReader->pFileReader);
      TSDB_CHECK_CODE(code, lino, _end);

      pReader->cost.headFileLoad += 1;
    }

    tsdbDebug("%p file found fid:%d for qrange:%" PRId64 "-%" PRId64 ", %s", pReader, fid, pReader->info.window.skey,
              pReader->info.window.ekey, pReader->idStr);

    *hasNext = true;
    break;
  }
  /*
   * Try to restore cached STT iterators for the resolved fileset.
   * This is safe because the read snapshot is still held - STT files are
   * immutable and pinned, so the cached SSttFileReader handles and
   * SSttBlockLoadInfo (with sttBlockLoaded=true) remain valid. tMergeTreeOpen2
   * will see non-NULL pReader and pBlockLoadInfo in each SLDataIter and skip
   * re-opening files; tLDataIterOpen2 will see sttBlockLoaded=true and skip the
   * expensive doLoadSttFilesBlk (LZ4 decompression of statistics blocks).
   */
  if (*hasNext && pReader->bFilesetDelimited) {
    pReader->status.pLDataIterArray =
      restoreSttIterArrayFromCache(pReader,
                                   pReader->status.pCurrentFileset->fid);
    if (pReader->status.pLDataIterArray != NULL) {
      tsdbDebug("%p restored cached STT iterators for fid:%d, %s", pReader,
                pReader->status.pCurrentFileset->fid, pReader->idStr);
    }
  }

  if (pReader->status.pLDataIterArray == NULL) {
    pReader->status.pLDataIterArray = taosArrayInit(4, POINTER_BYTES);
    TSDB_CHECK_NULL(pReader->status.pLDataIterArray, code, lino, _end, terrno);
  }
  if (retain && *hasNext) pReader->pGroupSttFileset = pReader->status.pCurrentFileset;

_end:
  if (code != TSDB_CODE_SUCCESS) {
    tsdbError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

bool shouldFreePkBuf(SBlockLoadSuppInfo* pSupp) {
  return (pSupp != NULL) && (pSupp->numOfPks > 0) && (IS_VAR_DATA_TYPE(pSupp->pk.type) || pSupp->pk.type == TSDB_DATA_TYPE_DECIMAL);
}

int32_t resetDataBlockIterator(SDataBlockIter* pIter, int32_t order, bool needFree, const char* id) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;

  TSDB_CHECK_NULL(pIter, code, lino, _end, TSDB_CODE_INVALID_PARA);

  pIter->order = order;
  pIter->index = -1;
  pIter->numOfBlocks = 0;

  if (pIter->blockList == NULL) {
    pIter->blockList = taosArrayInit(4, sizeof(SFileDataBlockInfo));
    if (pIter->blockList == NULL) {
      tsdbError("%s failed to reset block iter, func:%s at line:%d code:%s", id, __func__, __LINE__, tstrerror(terrno));
    }
    TSDB_CHECK_NULL(pIter->blockList, code, lino, _end, terrno);
  } else {
    clearDataBlockIterator(pIter, needFree);
  }

_end:
  if (code != TSDB_CODE_SUCCESS) {
    tsdbError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

static void initReaderStatus(SReaderStatus* pStatus) {
  if (pStatus == NULL) {
    return;
  }
  pStatus->pTableIter = NULL;
  pStatus->loadFromFile = true;
}

static int32_t createResBlock(SQueryTableDataCond* pCond, int32_t capacity, SSDataBlock** pResBlock) {
  int32_t      code = TSDB_CODE_SUCCESS;
  int32_t      lino = 0;
  SSDataBlock* pBlock = NULL;

  TSDB_CHECK_NULL(pCond, code, lino, _end, TSDB_CODE_INVALID_PARA);
  TSDB_CHECK_CONDITION(capacity >= 0, code, lino, _end, TSDB_CODE_INVALID_PARA);
  TSDB_CHECK_NULL(pResBlock, code, lino, _end, TSDB_CODE_INVALID_PARA);

  code = createDataBlock(&pBlock);
  TSDB_CHECK_CODE(code, lino, _end);

  for (int32_t i = 0; i < pCond->numOfCols; ++i) {
    SColumnInfoData colInfo = {0};
    colInfo.info = pCond->colList[i];
    code = blockDataAppendColInfo(pBlock, &colInfo);
    TSDB_CHECK_CODE(code, lino, _end);
  }

  code = blockDataEnsureCapacity(pBlock, capacity);
  TSDB_CHECK_CODE(code, lino, _end);

  *pResBlock = pBlock;
  pBlock = NULL;

_end:
  if (code != TSDB_CODE_SUCCESS) {
    tsdbError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  if (pBlock) {
    taosArrayDestroy(pBlock->pDataBlock);
    taosMemoryFreeClear(pBlock);
  }
  return code;
}

static int32_t tsdbInitReaderLock(STsdbReader* pReader) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;

  TSDB_CHECK_NULL(pReader, code, lino, _end, TSDB_CODE_INVALID_PARA);

  code = taosThreadMutexInit(&pReader->readerMutex, NULL);
  tsdbTrace("tsdb/read: %p, post-init read mutex: %p, code: %d", pReader, &pReader->readerMutex, code);
  TSDB_CHECK_CODE(code, lino, _end);

_end:
  if (code != TSDB_CODE_SUCCESS) {
    tsdbError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

static int32_t tsdbUninitReaderLock(STsdbReader* pReader) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;

  TSDB_CHECK_NULL(pReader, code, lino, _end, TSDB_CODE_INVALID_PARA);

  tsdbTrace("tsdb/read: %p, pre-uninit read mutex: %p, code: %d", pReader, &pReader->readerMutex, code);
  code = taosThreadMutexDestroy(&pReader->readerMutex);
  tsdbTrace("tsdb/read: %p, post-uninit read mutex: %p, code: %d", pReader, &pReader->readerMutex, code);
  TSDB_CHECK_CODE(code, lino, _end);

_end:
  if (code != TSDB_CODE_SUCCESS) {
    tsdbError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

static int32_t tsdbAcquireReader(STsdbReader* pReader) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;

  TSDB_CHECK_CONDITION((pReader != NULL) && (pReader->idStr != NULL), code, lino, _end, TSDB_CODE_INVALID_PARA);

  tsdbTrace("tsdb/read: %s, pre-take read mutex: %p",
            pReader->idStr, &pReader->readerMutex);
  code = taosThreadMutexLock(&pReader->readerMutex);
  if (code != TSDB_CODE_SUCCESS) {
    tsdbError("tsdb/read: %s, failed to lock reader mutex, code:%d - %s",
              pReader->idStr, code, tstrerror(code));
  } else {
    tsdbTrace("tsdb/read: %s, post-take read mutex: %p, code: %d", pReader->idStr, &pReader->readerMutex, code);
  }
  TSDB_CHECK_CODE(code, lino, _end);

_end:
  if (code != TSDB_CODE_SUCCESS) {
    tsdbError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

static int32_t tsdbTryAcquireReader(STsdbReader* pReader) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;

  TSDB_CHECK_NULL(pReader, code, lino, _end, TSDB_CODE_INVALID_PARA);

  code = taosThreadMutexTryLock(&pReader->readerMutex);
  if (code != TSDB_CODE_SUCCESS) {
    // Failing to acquire the lock is reasonable, not an error
    tsdbWarn("tsdb/read: %p, post-trytake read mutex: %p, code: %d", pReader, &pReader->readerMutex, code);
  } else {
    tsdbTrace("tsdb/read: %p, post-trytask read mutex: %p", pReader, &pReader->readerMutex);
  }
  return code;

_end:
  if (code != TSDB_CODE_SUCCESS) {
    tsdbError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

static int32_t tsdbReleaseReader(STsdbReader* pReader) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;

  TSDB_CHECK_NULL(pReader, code, lino, _end, TSDB_CODE_INVALID_PARA);

  code = taosThreadMutexUnlock(&pReader->readerMutex);
  if (code != TSDB_CODE_SUCCESS) {
    tsdbError("tsdb/read: %p post-untake read mutex:%p failed, code:%d", pReader, &pReader->readerMutex, code);
  } else {
    tsdbTrace("tsdb/read: %p, post-untake read mutex: %p", pReader, &pReader->readerMutex);
  }
  TSDB_CHECK_CODE(code, lino, _end);

_end:
  if (code != TSDB_CODE_SUCCESS) {
    tsdbError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

void tsdbReleaseDataBlock2(void* p) {
  if (p == NULL) return;

  STsdbReader* pReader = (STsdbReader*)p;
  SReaderStatus* pStatus = &pReader->status;
  clearLastScanBlock(pReader);
  if (!pStatus->composedDataBlock) {
    (void)tsdbReleaseReader(pReader);
  }
}

// The row append loops index the result block by the slot ids without checking them, so every slot id must address a
// column of the block that is bound to the reader.
static int32_t checkSlotIdsInResBlock(const SBlockLoadSuppInfo* pSup, const SSDataBlock* pBlock) {
  if (pBlock == NULL || pSup->slotId == NULL) return TSDB_CODE_SUCCESS;
  size_t num = taosArrayGetSize(pBlock->pDataBlock);
  for (int32_t i = 0; i < pSup->numOfCols; ++i) {
    if (pSup->slotId[i] < 0 || (size_t)pSup->slotId[i] >= num) {
      tsdbError("slot id %d of column %d exceeds the %d columns of the result block", pSup->slotId[i], i, (int32_t)num);
      return TSDB_CODE_INVALID_PARA;
    }
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t initResBlockInfo(SResultBlockInfo* pResBlockInfo, int64_t capacity, SSDataBlock* pResBlock,
                                SQueryTableDataCond* pCond, SBlockLoadSuppInfo* pSup) {
  int32_t      code = TSDB_CODE_SUCCESS;
  int32_t      lino = 0;
  SSDataBlock* p = NULL;

  TSDB_CHECK_NULL(pResBlockInfo, code, lino, _end, TSDB_CODE_INVALID_PARA);
  TSDB_CHECK_CONDITION((pResBlockInfo->pResBlock != NULL) || (pSup != NULL), code, lino, _end, TSDB_CODE_INVALID_PARA);

  pResBlockInfo->capacity = capacity;
  pResBlockInfo->pResBlock = pResBlock;

  if (pResBlockInfo->pResBlock == NULL) {
    pResBlockInfo->freeBlock = true;
    code = createResBlock(pCond, pResBlockInfo->capacity, &pResBlockInfo->pResBlock);
    TSDB_CHECK_CODE(code, lino, _end);
  } else {
    pResBlockInfo->freeBlock = false;
    // A reader can borrow a result block whose current capacity is smaller
    // than this reader's row limit. Grow it before any rows are written.
    code = blockDataEnsureCapacity(pResBlockInfo->pResBlock,
                                   pResBlockInfo->capacity);
    TSDB_CHECK_CODE(code, lino, _end);
  }

  if (pSup->numOfPks > 0) {
    p = pResBlockInfo->pResBlock;
    p->info.pks[0].type = pSup->pk.type;
    p->info.pks[1].type = pSup->pk.type;

    if (IS_VAR_DATA_TYPE(pSup->pk.type) && (p->info.pks[0].pData == NULL)) {
      p->info.pks[0].pData = taosMemoryCalloc(1, pSup->pk.bytes);
      TSDB_CHECK_NULL(p->info.pks[0].pData, code, lino, _end, terrno);

      p->info.pks[1].pData = taosMemoryCalloc(1, pSup->pk.bytes);
      TSDB_CHECK_NULL(p->info.pks[1].pData, code, lino, _end, terrno);

      p->info.pks[0].nData = pSup->pk.bytes;
      p->info.pks[1].nData = pSup->pk.bytes;
    }
  }

_end:
  if (code != TSDB_CODE_SUCCESS) {
    tsdbError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

static int32_t tsdbReaderCreate(SVnode* pVnode, SQueryTableDataCond* pCond, void** ppReader, int32_t capacity,
                                SSDataBlock* pResBlock, const char* idstr) {
  int32_t             code = TSDB_CODE_SUCCESS;
  int32_t             lino = 0;
  int8_t              level = 0;
  STsdbReader*        pReader = NULL;
  SBlockLoadSuppInfo* pSup = NULL;

  TSDB_CHECK_NULL(pVnode, code, lino, _end, TSDB_CODE_INVALID_PARA);
  TSDB_CHECK_NULL(pCond, code, lino, _end, TSDB_CODE_INVALID_PARA);
  TSDB_CHECK_NULL(ppReader, code, lino, _end, TSDB_CODE_INVALID_PARA);

  *ppReader = NULL;
  pReader = (STsdbReader*)taosMemoryCalloc(1, sizeof(*pReader));
  TSDB_CHECK_NULL(pReader, code, lino, _end, terrno);

  initReaderStatus(&pReader->status);
  getTsdbByRetentions(pVnode, pCond, pVnode->config.tsdbCfg.retentions, idstr, &level, &pReader->pTsdb);

  pReader->info.suid = pCond->suid;
  pReader->info.order = pCond->order;
  code = setLastScanPolicy(pReader, pCond);
  TSDB_CHECK_CODE(code, lino, _end);
  pReader->info.blockRowLimit = pCond->blockRowLimit;
  pReader->info.verRange = getQueryVerRange(pVnode, pCond);
  code = updateQueryTimeWindow(pReader->pTsdb, &pCond->twindows, &pReader->info.window);
  TSDB_CHECK_CODE(code, lino, _end);

  if (idstr == NULL) {
    idstr = "";
  }
  pReader->idStr = taosStrdup(idstr);
  TSDB_CHECK_NULL(pReader->idStr, code, lino, _end, terrno);

  pReader->type = pCond->type;
  pReader->mainFirst = pCond->mainFirst;
  pReader->bFilesetDelimited = false;
  pReader->blockInfoBuf.numPerBucket = 1000;  // 1000 tables per bucket

  if (pCond->numOfCols <= 0) {
    tsdbError("vgId:%d, invalid column number %d in query cond, %s", TD_VID(pVnode), pCond->numOfCols, idstr);
    TSDB_CHECK_CONDITION(pCond->numOfCols > 0, code, lino, _end, TSDB_CODE_INVALID_PARA);
  }

  // allocate buffer in order to load data blocks from file
  pSup = &pReader->suppInfo;
  pSup->tsColAgg.colId = PRIMARYKEY_TIMESTAMP_COL_ID;
  pSup->blockSmaMode = TSD_READER_BLOCK_SMA_MODE_NORMAL;
  code = setColumnIdSlotList(pSup, pCond->colList, pCond->pSlotList, pCond->numOfCols);
  TSDB_CHECK_CODE(code, lino, _end);

  code = initResBlockInfo(&pReader->resBlockInfo, capacity, pResBlock, pCond, pSup);
  TSDB_CHECK_CODE(code, lino, _end);

  code = checkSlotIdsInResBlock(pSup, pReader->resBlockInfo.pResBlock);
  TSDB_CHECK_CODE(code, lino, _end);

  code = tBlockDataCreate(&pReader->status.fileBlockData);
  TSDB_CHECK_CODE(code, lino, _end);

  if (pReader->suppInfo.colId[0] != PRIMARYKEY_TIMESTAMP_COL_ID) {
    tsdbError("the first column is not primary timestamp, %d, %s", pReader->suppInfo.colId[0], pReader->idStr);
    TSDB_CHECK_CONDITION(pReader->suppInfo.colId[0] == PRIMARYKEY_TIMESTAMP_COL_ID, code, lino, _end,
                         TSDB_CODE_INVALID_PARA);
  }

  pReader->status.pPrimaryTsCol = taosArrayGet(pReader->resBlockInfo.pResBlock->pDataBlock, pSup->slotId[0]);
  TSDB_CHECK_NULL(pReader->status.pPrimaryTsCol, code, lino, _end, terrno);

  int32_t type = pReader->status.pPrimaryTsCol->info.type;
  if (type != TSDB_DATA_TYPE_TIMESTAMP) {
    tsdbError("the first column is not primary timestamp in result block, actual: %s, %s", tDataTypes[type].name,
              pReader->idStr);
    TSDB_CHECK_CONDITION(type == TSDB_DATA_TYPE_TIMESTAMP, code, lino, _end, TSDB_CODE_INVALID_PARA);
  }

  code = tsdbInitReaderLock(pReader);
  TSDB_CHECK_CODE(code, lino, _end);

  pSup->args = pReader->pTsdb->pVnode->pBse;

  code = tsem_init(&pReader->resumeAfterSuspend, 0, 0);
  TSDB_CHECK_CODE(code, lino, _end);

  *ppReader = pReader;
  pReader = NULL;

_end:
  if (code != TSDB_CODE_SUCCESS) {
    tsdbError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  if (pReader) {
    tsdbReaderClose2(pReader);
  }
  return code;
}

static int32_t doLoadBlockIndex(STsdbReader* pReader, SDataFileReader* pFileReader, SArray* pIndexList) {
  int32_t              code = TSDB_CODE_SUCCESS;
  int32_t              lino = 0;
  int32_t              st = 0;
  int32_t              et1 = 0;
  int32_t              et2 = 0;
  int32_t              numOfTables = 0;
  const TBrinBlkArray* pBlkArray = NULL;
  STableUidList*       pList = NULL;
  SBrinBlk*            pBrinBlk = NULL;

  if (pFileReader == NULL) {
    goto _end;
  }

  TSDB_CHECK_NULL(pReader, code, lino, _end, TSDB_CODE_INVALID_PARA);
  TSDB_CHECK_NULL(pIndexList, code, lino, _end, TSDB_CODE_INVALID_PARA);

  st = taosGetTimestampUs();
  numOfTables = pReader->status.uidList.numOfTables;

  code = tsdbDataFileReadBrinBlk(pFileReader, &pBlkArray);
  TSDB_CHECK_CODE(code, lino, _end);
  prepareBrinTimeSummary(pReader, pBlkArray);

#if 0
  LRUHandle* handle = NULL;

  int32_t    code = tsdbCacheGetBlockIdx(pFileReader->pTsdb->biCache, pFileReader, &handle);
  if (code != TSDB_CODE_SUCCESS || handle == NULL) {
    goto _end;
  }


  SArray* aBlockIdx = (SArray*)taosLRUCacheValue(pFileReader->pTsdb->biCache, handle);
  size_t  num = taosArrayGetSize(aBlockIdx);
  if (num == 0) {
    tsdbBICacheRelease(pFileReader->pTsdb->biCache, handle);
    return TSDB_CODE_SUCCESS;
  }
#endif

  // todo binary search to the start position
  et1 = taosGetTimestampUs();

  pList = &pReader->status.uidList;

  int32_t i = 0;
  int32_t j = 0;
  while (i < TARRAY2_SIZE(pBlkArray)) {
    pBrinBlk = &pBlkArray->data[i];
    if (pBrinBlk->maxTbid.suid < pReader->info.suid) {
      i += 1;
      continue;
    }

    if (pBrinBlk->minTbid.suid > pReader->info.suid) {  // not include the queried table/super table, quit the loop
      break;
    }

    TSDB_CHECK_CONDITION(
        (pBrinBlk->minTbid.suid <= pReader->info.suid) && (pBrinBlk->maxTbid.suid >= pReader->info.suid), code, lino,
        _end, TSDB_CODE_INTERNAL_ERROR);

    if (pBrinBlk->maxTbid.suid == pReader->info.suid && pBrinBlk->maxTbid.uid < pList->tableUidList[j]) {
      i += 1;
      continue;
    }

    if (pBrinBlk->minTbid.suid == pReader->info.suid && pBrinBlk->minTbid.uid > pList->tableUidList[numOfTables - 1]) {
      break;
    }

    const void* p1 = taosArrayPush(pIndexList, pBrinBlk);
    TSDB_CHECK_NULL(p1, code, lino, _end, terrno);

    i += 1;
    if (pBrinBlk->maxTbid.suid == pReader->info.suid) {
      while (j < numOfTables && pList->tableUidList[j] < pBrinBlk->maxTbid.uid) {
        j++;
      }
      if (j >= numOfTables) {
        break;
      }
    }
  }

  et2 = taosGetTimestampUs();
  tsdbDebug("load block index for %d/%d tables completed, elapsed time:%.2f ms, set BrinBlk:%.2f ms, size:%.2f Kb %s",
            numOfTables, (int32_t)pBlkArray->size, (et1 - st) / 1000.0, (et2 - et1) / 1000.0,
            pBlkArray->size * sizeof(SBrinBlk) / 1024.0, pReader->idStr);

  pReader->cost.headFileLoadTime += (et1 - st) / 1000.0;

_end:
  if (code != TSDB_CODE_SUCCESS) {
    tsdbError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

static int32_t loadFileBlockBrinInfo(STsdbReader* pReader, SArray* pIndexList, SBlockNumber* pBlockNum,
                                     SArray* pTableScanInfoList) {
  int32_t         code = TSDB_CODE_SUCCESS;
  int32_t         lino = 0;
  int64_t         st = 0;
  bool            asc = false;
  STimeWindow     w = {0};
  SBrinRecordIter iter = {0};
  int32_t         numOfTables = 0;
  SBrinRecord*    pRecord = NULL;
  int32_t         k = 0;
  size_t          sizeInDisk = 0;

  TSDB_CHECK_NULL(pReader, code, lino, _end, TSDB_CODE_INVALID_PARA);
  TSDB_CHECK_NULL(pBlockNum, code, lino, _end, TSDB_CODE_INVALID_PARA);
  TSDB_CHECK_NULL(pTableScanInfoList, code, lino, _end, TSDB_CODE_INVALID_PARA);

  st = taosGetTimestampUs();
  asc = ASCENDING_TRAVERSE(pReader->info.order);
  w = pReader->info.window;
  numOfTables = pReader->status.uidList.numOfTables;

  // clear info for the new file: only the tables that carry per-fileset state
  {
    int64_t dbgClUs = taosGetTimestampUs();
    int64_t dbgTables = pReader->status.pFilesetDirty == NULL
                            ? 0
                            : (int64_t)taosArrayGetSize(pReader->status.pFilesetDirty);
    cleanupDirtyTablesForNextFileset(pReader);
    pReader->cost.cleanupAllCalls += 1;
    pReader->cost.cleanupAllTables += dbgTables;
    pReader->cost.cleanupAllElapsed += (double)(taosGetTimestampUs() - dbgClUs) / 1000.0;
  }
  initBrinRecordIter(&iter, pReader->pFileReader, pIndexList, pReader);

  while (1) {
    code = getNextBrinRecord(&iter, &pRecord);
    TSDB_CHECK_CODE(code, lino, _end);

    if (pRecord == NULL) {
      break;
    }

    if (pRecord->suid > pReader->info.suid) {
      break;
    }

    uint64_t uid = pReader->status.uidList.tableUidList[k];
    if (pRecord->suid < pReader->info.suid) {
      continue;
    }

    if (uid < pRecord->uid) {  // forward the table uid index
      while (k < numOfTables && pReader->status.uidList.tableUidList[k] < pRecord->uid) {
        k += 1;
      }

      if (k >= numOfTables) {
        break;
      }

      uid = pReader->status.uidList.tableUidList[k];
    }

    if (pRecord->uid < uid) {
      continue;
    }

    TSDB_CHECK_CONDITION((pRecord->suid == pReader->info.suid) && (uid == pRecord->uid), code, lino, _end,
                         TSDB_CODE_INTERNAL_ERROR);

    if (pReader->lazyScanInfo &&
        (pRecord->firstKey.key.ts > pReader->info.window.ekey ||
         pRecord->lastKey.key.ts < pReader->info.window.skey)) {
      continue;
    }

    STableBlockScanInfo* pScanInfo = NULL;
    code = getTableBlockScanInfo(pReader->status.pTableMap, uid, &pScanInfo, pReader->idStr);
    TSDB_CHECK_CODE(code, lino, _end);

    w = *tableScanWindow(pReader, pScanInfo);
    // here we should find the first timestamp that is greater than the lastProcKey
    // the window is an open interval NOW.
    if (asc) {
      w.skey = pScanInfo->lastProcKey.ts;
    } else {
      w.ekey = pScanInfo->lastProcKey.ts;
    }

    // NOTE: specialized for open interval
    if (((w.skey < INT64_MAX) && ((w.skey + 1) > w.ekey)) || (w.skey == INT64_MAX)) {
      k += 1;
      if (k >= numOfTables) {
        break;
      } else {
        continue;
      }
    }

    // 1. time range check
    if (pRecord->firstKey.key.ts > w.ekey || pRecord->lastKey.key.ts < w.skey) {
      continue;
    }
    // The data block's time range must intersect with the query time range
    if (pRecord->firstKey.key.ts > tableScanWindow(pReader, pScanInfo)->ekey ||
        pRecord->lastKey.key.ts < tableScanWindow(pReader, pScanInfo)->skey) {
      continue;
    }

    if (asc) {
      if (pkCompEx(&pRecord->lastKey.key, &pScanInfo->lastProcKey) <= 0) {
        continue;
      }
    } else {
      if (pkCompEx(&pRecord->firstKey.key, &pScanInfo->lastProcKey) >= 0) {
        continue;
      }
    }

    // 2. version range check, version range is an CLOSED interval
    if (pRecord->minVer > pReader->info.verRange.maxVer || pRecord->maxVer < pReader->info.verRange.minVer) {
      continue;
    }

    if (pScanInfo->pBlockList == NULL) {
      pScanInfo->pBlockList = taosArrayInit(4, sizeof(SFileDataBlockInfo));
      TSDB_CHECK_NULL(pScanInfo->pBlockList, code, lino, _end, terrno);
    }

    if (pScanInfo->pBlockIdxList == NULL) {
      pScanInfo->pBlockIdxList = taosArrayInit(4, sizeof(STableDataBlockIdx));
      TSDB_CHECK_NULL(pScanInfo->pBlockIdxList, code, lino, _end, terrno);
    }

    // when the query reads the pk column, the pk layout recorded in the file must match the query schema,
    // otherwise the pk union is mis-typed. A reader that does not read the pk never touches the pks.
    if (pReader->suppInfo.numOfPks > 0 &&
        (pRecord->firstKey.key.numOfPKs != pReader->suppInfo.numOfPks ||
         pRecord->lastKey.key.numOfPKs != pReader->suppInfo.numOfPks ||
         pRecord->firstKey.key.pks[0].type != pReader->suppInfo.pk.type ||
         pRecord->lastKey.key.pks[0].type != pReader->suppInfo.pk.type)) {
      tsdbError("%s brin record pk layout mismatches schema, numOfPKs:%d/%d expect:%d", pReader->idStr,
                pRecord->firstKey.key.numOfPKs, pRecord->lastKey.key.numOfPKs, pReader->suppInfo.numOfPks);
      code = TSDB_CODE_FILE_CORRUPTED;
      TSDB_CHECK_CODE(code, lino, _end);
    }

    SFileDataBlockInfo blockInfo = {.tbBlockIdx = TARRAY_SIZE(pScanInfo->pBlockList)};
    code = recordToBlockInfo(&blockInfo, pRecord);
    TSDB_CHECK_CODE(code, lino, _end);
    sizeInDisk += blockInfo.blockSize;

    const void* p1 = taosArrayPush(pScanInfo->pBlockList, &blockInfo);
    TSDB_CHECK_NULL(p1, code, lino, _end, terrno);

    code = markTableDirtyForNextFileset(pReader, pScanInfo);
    TSDB_CHECK_CODE(code, lino, _end);

    // todo: refactor to record the fileset skey/ekey
    if (pScanInfo->filesetWindow.skey > pRecord->firstKey.key.ts) {
      pScanInfo->filesetWindow.skey = pRecord->firstKey.key.ts;
    }

    if (pScanInfo->filesetWindow.ekey < pRecord->lastKey.key.ts) {
      pScanInfo->filesetWindow.ekey = pRecord->lastKey.key.ts;
    }

    pBlockNum->numOfBlocks += 1;
    if (taosArrayGetSize(pTableScanInfoList) == 0) {
      p1 = taosArrayPush(pTableScanInfoList, &pScanInfo);
      TSDB_CHECK_NULL(p1, code, lino, _end, terrno);
    } else {
      STableBlockScanInfo** p = taosArrayGetLast(pTableScanInfoList);
      TSDB_CHECK_NULL(p, code, lino, _end, TSDB_CODE_INVALID_PARA);

      if ((*p)->uid != uid) {
        p1 = taosArrayPush(pTableScanInfoList, &pScanInfo);
        TSDB_CHECK_NULL(p1, code, lino, _end, terrno);
      }
    }
  }

  pBlockNum->numOfSttFiles = pReader->status.pCurrentFileset->lvlArr->size;

  double el = (taosGetTimestampUs() - st) / 1000.0;
  tsdbDebug(
      "load block of %d tables completed, blocks:%d in %d tables, stt-files:%d, block-info-size:%.2f Kb, elapsed "
      "time:%.2f ms %s",
      numOfTables, pBlockNum->numOfBlocks, (int32_t)taosArrayGetSize(pTableScanInfoList), pBlockNum->numOfSttFiles,
      sizeInDisk / 1000.0, el, pReader->idStr);

  /*
   * file_load_blocks must count only data-file blocks actually enumerated here.
   * STT file loads are accounted separately through pReader->cost.sttCost
   * (reported as stt_load_blocks); folding the STT file count into numOfBlocks
   * mis-attributes STT structure into the file I/O metric and inflates
   * file_load_blocks in EXPLAIN ANALYZE.
   */
  pReader->cost.numOfBlocks += pBlockNum->numOfBlocks;
  pReader->cost.headFileLoadTime += el;

_end:
  if (code != TSDB_CODE_SUCCESS) {
    tsdbError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  clearBrinBlockIter(&iter);
  return code;
}

static void setBlockAllDumped(SFileBlockDumpInfo* pDumpInfo, int64_t maxKey, int32_t order) {
  if (pDumpInfo != NULL) {
    pDumpInfo->allDumped = true;
  }
}

static int32_t updateLastKeyInfo(SRowKey* pKey, SFileDataBlockInfo* pBlockInfo, SDataBlockInfo* pInfo, int32_t numOfPks,
                                 bool asc) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;

  TSDB_CHECK_NULL(pKey, code, lino, _end, TSDB_CODE_INVALID_PARA);
  TSDB_CHECK_NULL(pInfo, code, lino, _end, TSDB_CODE_INVALID_PARA);

  pKey->ts = asc ? pInfo->window.ekey : pInfo->window.skey;
  pKey->numOfPKs = numOfPks;
  if (pKey->numOfPKs <= 0) {
    goto _end;
  }

  TSDB_CHECK_NULL(pBlockInfo, code, lino, _end, TSDB_CODE_INVALID_PARA);
  if (IS_SCALAR_PRIMARY_KEY_TYPE(pKey->pks[0].type)) {
    VALUE_SET_TRIVIAL_DATUM(pKey->pks, asc ? pBlockInfo->lastPk.val : pBlockInfo->firstPk.val);
  } else {
    uint8_t* p = asc ? pBlockInfo->lastPk.pData : pBlockInfo->firstPk.pData;
    pKey->pks[0].nData = asc ? varDataLen(pBlockInfo->lastPk.pData) : varDataLen(pBlockInfo->firstPk.pData);
    TAOS_MEMCPY(pKey->pks[0].pData, p, pKey->pks[0].nData);
  }

_end:
  if (code != TSDB_CODE_SUCCESS) {
    tsdbError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

int32_t doGetValueFromBseBySeq(void* arg, uint8_t* pKey, int32_t keyLen, uint8_t** pValue, int32_t* len) {
  int32_t  code = TSDB_CODE_SUCCESS;
  int32_t  lino = 0;
  uint64_t seq = 0;
  if (arg == NULL || pValue == NULL || len == NULL || (keyLen > 0 && pKey == NULL)) {
    tsdbError("%s failed at line %d, failed to get value from bse by seq since %s",
              __func__, __LINE__, tstrerror(TSDB_CODE_INVALID_PARA));
    return TSDB_CODE_INVALID_PARA;
  }

  if (keyLen <= 0) {
    *len = 0;
    return code;
  } else {
    TAOS_UNUSED(tGetU64(pKey, &seq));
  }
 
  if (seq == 0) {
    tsdbError("failed to get value from bse by seq since seq is 0");
    return TSDB_CODE_INVALID_PARA;
  }
  *len = 0;
  code = bseGet((SBse*)arg, seq, pValue, len);
  TSDB_CHECK_CODE(code, lino, _end);

_end:
  if (code != TSDB_CODE_SUCCESS) {
    tsdbError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

static int32_t doReallocBuf(SBlockLoadSuppInfo* pSup, int32_t colIndex, SColumnInfo* pInfo, int32_t len) {
  int32_t code = 0;
  int32_t bytes = pInfo->bytes;
  int32_t extraSize = VARSTR_HEADER_SIZE;

  if (IS_STR_DATA_BLOB(pInfo->type)) {
    if (len + BLOBSTR_HEADER_SIZE > TSDB_MAX_BLOB_LEN) {
      tsdbWarn("column cid:%d actual data len %d is bigger than schema len %d", pSup->colId[colIndex], len, bytes);
      return TSDB_CODE_TDB_INVALID_TABLE_SCHEMA_VER;
    }
    extraSize = BLOBSTR_HEADER_SIZE;

  } else {
    if (len + VARSTR_HEADER_SIZE > pInfo->bytes) {
      tsdbWarn("column cid:%d actual data len %d is bigger than schema len %d", pSup->colId[colIndex], len, bytes);
      return TSDB_CODE_TDB_INVALID_TABLE_SCHEMA_VER;
    }
  }

  char* p = taosMemoryRealloc(pSup->buildBuf[colIndex], len + extraSize);
  if (p == NULL) {
    return terrno;
  }

  pSup->buildBuf[colIndex] = p;

  if (IS_STR_DATA_BLOB(pInfo->type)) {
    blobDataSetLen(pSup->buildBuf[colIndex], len);
  } else {
    varDataSetLen(pSup->buildBuf[colIndex], len);
  }

  return code;
}
static int32_t doCopyColVal(SColumnInfoData* pColInfoData, int32_t rowIndex, int32_t colIndex, SColVal* pColVal,
                            SBlockLoadSuppInfo* pSup) {
  int32_t code = TSDB_CODE_SUCCESS;
int32_t lino = 0;

  uint8_t* pValue = 0;
  int32_t  len = 0;
  TSDB_CHECK_NULL(pColInfoData, code, lino, _end, TSDB_CODE_INVALID_PARA);
  TSDB_CHECK_NULL(pColVal, code, lino, _end, TSDB_CODE_INVALID_PARA);

  if (IS_VAR_DATA_TYPE(pColVal->value.type)) {
    if (!COL_VAL_IS_VALUE(pColVal)) {
      colDataSetNULL(pColInfoData, rowIndex);
    } else {
      if (IS_STR_DATA_BLOB(pColVal->value.type)) {
        if (pColVal->value.nData != 0) {
          code = doGetValueFromBseBySeq(pSup->args, pColVal->value.pData, pColVal->value.nData, &pValue, &len);
          if (code != 0) {
            colDataSetNULL(pColInfoData, rowIndex);
            return 0;
          } else {
            TSDB_CHECK_CODE(code, lino, _end);
          }
        }

        if (IS_STR_DATA_BLOB(pColVal->value.type)) {
          code = doReallocBuf(pSup, colIndex, &pColInfoData->info, len);
        } else {
          varDataSetLen(pSup->buildBuf[colIndex], len);
          if ((len + VARSTR_HEADER_SIZE) > pColInfoData->info.bytes) {
            tsdbWarn("column cid:%d actual data len %d is bigger than schema len %d", pColVal->cid, len,
                     pColInfoData->info.bytes);
            code = TSDB_CODE_TDB_INVALID_TABLE_SCHEMA_VER;
            TSDB_CHECK_CODE(code, lino, _end);
          }
        }

        if (len > 0) {
          if (IS_STR_DATA_BLOB(pColVal->value.type)) {
            (void)memcpy(blobDataVal(pSup->buildBuf[colIndex]), pValue, len);
          } else {
            (void)memcpy(varDataVal(pSup->buildBuf[colIndex]), pValue, len);
          }
        }
        code = colDataSetVal(pColInfoData, rowIndex, pSup->buildBuf[colIndex], false);
        taosMemFreeClear(pValue);

        TSDB_CHECK_CODE(code, lino, _end);
      } else {
        TSDB_CHECK_NULL(pSup, code, lino, _end, TSDB_CODE_INVALID_PARA);
        varDataSetLen(pSup->buildBuf[colIndex], pColVal->value.nData);
        tsdbDebug("column cid:%d data len %d, schema bytes %d, colIndex:%d", pColVal->cid, pColVal->value.nData,
                  pColInfoData->info.bytes, colIndex);
        if ((pColVal->value.nData + VARSTR_HEADER_SIZE) > pColInfoData->info.bytes) {
          tsdbWarn("column cid:%d actual data len %d is bigger than schema len %d", pColVal->cid, pColVal->value.nData,
                   pColInfoData->info.bytes);
          code = TSDB_CODE_TDB_INVALID_TABLE_SCHEMA_VER;
          TSDB_CHECK_CODE(code, lino, _end);
        }

        if (pColVal->value.nData > 0) {  // pData may be null, if nData is 0
          (void)memcpy(varDataVal(pSup->buildBuf[colIndex]), pColVal->value.pData, pColVal->value.nData);
        }

        code = colDataSetVal(pColInfoData, rowIndex, pSup->buildBuf[colIndex], false);
        TSDB_CHECK_CODE(code, lino, _end);
      }
    }
  } else {
    code = colDataSetVal(pColInfoData, rowIndex, VALUE_GET_DATUM(&pColVal->value, pColVal->value.type),
                         !COL_VAL_IS_VALUE(pColVal));
    TSDB_CHECK_CODE(code, lino, _end);
  }

_end:
  if (code != TSDB_CODE_SUCCESS) {
    tsdbError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

static int32_t getCurrentBlockInfo(SDataBlockIter* pBlockIter, SFileDataBlockInfo** pInfo, const char* id) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;

  TSDB_CHECK_NULL(pBlockIter, code, lino, _end, TSDB_CODE_INVALID_PARA);
  TSDB_CHECK_NULL(pInfo, code, lino, _end, TSDB_CODE_INVALID_PARA);
  TSDB_CHECK_NULL(pBlockIter->blockList, code, lino, _end, TSDB_CODE_INVALID_PARA);

  *pInfo = NULL;

  size_t num = TARRAY_SIZE(pBlockIter->blockList);
  if (num == 0) {
    // Some callers would attempt to call this function. Filter out certain normal cases and return directly to avoid
    // generating excessive unnecessary error logs.
    TSDB_CHECK_CONDITION(num == pBlockIter->numOfBlocks, code, lino, _end, TSDB_CODE_INVALID_PARA);
    return TSDB_CODE_INVALID_PARA;
  }

  *pInfo = taosArrayGet(pBlockIter->blockList, pBlockIter->index);
  TSDB_CHECK_NULL(*pInfo, code, lino, _end, TSDB_CODE_INVALID_PARA);

_end:
  if (code != TSDB_CODE_SUCCESS) {
    tsdbError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

static int32_t doBinarySearchKey(const TSKEY* keyList, int num, int pos, TSKEY key, int order) {
  // start end position
  int s, e;
  s = pos;

  // check
  if (!(keyList != NULL && pos >= 0 && pos < num && num > 0)) {
    return -1;
  }
  if (order == TSDB_ORDER_ASC) {
    // find the first position which is smaller than the key
    e = num - 1;
    if (key < keyList[pos]) return -1;
    while (1) {
      // check can return
      if (key >= keyList[e]) return e;
      if (key <= keyList[s]) return s;
      if (e - s <= 1) return s;

      // change start or end position
      int mid = s + (e - s + 1) / 2;
      if (keyList[mid] > key)
        e = mid;
      else if (keyList[mid] < key)
        s = mid;
      else
        return mid;
    }
  } else {  // DESC
    // find the first position which is bigger than the key
    e = 0;
    if (key > keyList[pos]) return -1;
    while (1) {
      // check can return
      if (key <= keyList[e]) return e;
      if (key >= keyList[s]) return s;
      if (s - e <= 1) return s;

      // change start or end position
      int mid = s - (s - e + 1) / 2;
      if (keyList[mid] < key)
        e = mid;
      else if (keyList[mid] > key)
        s = mid;
      else
        return mid;
    }
  }
}

// handle the repeat ts cases.
static int32_t findFirstPos(const int64_t* pTsList, int32_t num, int32_t startPos, bool asc) {
  int32_t i = startPos;
  int64_t startTs = pTsList[startPos];
  if (asc) {
    while (i < num && (pTsList[i] == startTs)) {
      i++;
    }
    return i - 1;
  } else {
    while (i >= 0 && (pTsList[i] == startTs)) {
      i--;
    }
    return i + 1;
  }
}

static int32_t getEndPosInDataBlock(STsdbReader* pReader, SBlockData* pBlockData, SBrinRecord* pRecord, int32_t pos,
                                    const STimeWindow* window) {
  // NOTE: reverse the order to find the end position in data block
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  int32_t endPos = -1;
  bool    asc = false;

  TSDB_CHECK_NULL(pReader, code, lino, _end, TSDB_CODE_INVALID_PARA);
  TSDB_CHECK_NULL(pRecord, code, lino, _end, TSDB_CODE_INVALID_PARA);

  asc = ASCENDING_TRAVERSE(pReader->info.order);

  if (asc && window->ekey >= pRecord->lastKey.key.ts) {
    endPos = pRecord->numRow - 1;
  } else if (!asc && window->skey <= pRecord->firstKey.key.ts) {
    endPos = 0;
  } else {
    int64_t key = asc ? window->ekey : window->skey;
    endPos = doBinarySearchKey(pBlockData->aTSKEY, pRecord->numRow, pos, key, pReader->info.order);
    if (endPos == -1) {
      goto _end;
    }

    endPos = findFirstPos(pBlockData->aTSKEY, pRecord->numRow, endPos, asc);
  }

  if ((pReader->info.verRange.maxVer >= pRecord->minVer && pReader->info.verRange.maxVer < pRecord->maxVer) ||
      (pReader->info.verRange.minVer <= pRecord->maxVer && pReader->info.verRange.minVer > pRecord->minVer)) {
    int32_t i = endPos;

    if (asc) {
      for (; i >= 0; --i) {
        if (pBlockData->aVersion[i] <= pReader->info.verRange.maxVer) {
          break;
        }
      }
    } else {
      for (; i < pRecord->numRow; ++i) {
        if (pBlockData->aVersion[i] >= pReader->info.verRange.minVer) {
          break;
        }
      }
    }

    endPos = i;
  }

_end:
  if (code != TSDB_CODE_SUCCESS) {
    tsdbError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return endPos;
}

static int32_t copyPrimaryTsCol(const SBlockData* pBlockData, SFileBlockDumpInfo* pDumpInfo, SColumnInfoData* pColData,
                                int32_t dumpedRows, bool asc) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;

  TSDB_CHECK_CONDITION((pBlockData != NULL) && (pBlockData->aTSKEY != NULL), code, lino, _end, TSDB_CODE_INVALID_PARA);
  TSDB_CHECK_NULL(pDumpInfo, code, lino, _end, TSDB_CODE_INVALID_PARA);
  TSDB_CHECK_NULL(pColData, code, lino, _end, TSDB_CODE_INVALID_PARA);
  TSDB_CHECK_CONDITION(dumpedRows >= 0, code, lino, _end, TSDB_CODE_INVALID_PARA);

  if (asc) {
    TAOS_MEMCPY(pColData->pData, &pBlockData->aTSKEY[pDumpInfo->rowIndex], dumpedRows * sizeof(int64_t));
  } else {
    int32_t startIndex = pDumpInfo->rowIndex - dumpedRows + 1;
    TAOS_MEMCPY(pColData->pData, &pBlockData->aTSKEY[startIndex], dumpedRows * sizeof(int64_t));

    // todo: opt perf by extract the loop
    // reverse the array list
    int32_t  mid = dumpedRows >> 1u;
    int64_t* pts = (int64_t*)pColData->pData;
    for (int32_t j = 0; j < mid; ++j) {
      int64_t t = pts[j];
      pts[j] = pts[dumpedRows - j - 1];
      pts[dumpedRows - j - 1] = t;
    }
  }

_end:
  if (code != TSDB_CODE_SUCCESS) {
    tsdbError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

// a faster version of copy procedure.
int32_t tsdbCopyNumericCols(const SColData* pData, SFileBlockDumpInfo* pDumpInfo, SColumnInfoData* pColData,
                            int32_t dumpedRows, bool asc) {
  int32_t  code = TSDB_CODE_SUCCESS;
  int32_t  lino = 0;
  uint8_t* p = NULL;
  int32_t  step = asc ? 1 : -1;

  TSDB_CHECK_NULL(pData, code, lino, _end, TSDB_CODE_INVALID_PARA);
  TSDB_CHECK_NULL(pDumpInfo, code, lino, _end, TSDB_CODE_INVALID_PARA);
  TSDB_CHECK_NULL(pColData, code, lino, _end, TSDB_CODE_INVALID_PARA);
  TSDB_CHECK_CONDITION(dumpedRows >= 0, code, lino, _end, TSDB_CODE_INVALID_PARA);

  // the file block type must match the result column type (sized from the query plan) exactly
  TSDB_CHECK_CONDITION(pData->type == pColData->info.type, code, lino, _end, TSDB_CODE_INVALID_PARA);
  TSDB_CHECK_CONDITION(tDataTypes[pData->type].bytes == pColData->info.bytes, code, lino, _end,
                       TSDB_CODE_INVALID_PARA);
  TSDB_CHECK_NULL(pColData->pData, code, lino, _end, TSDB_CODE_INVALID_PARA);
  TSDB_CHECK_NULL(pData->pData, code, lino, _end, TSDB_CODE_INVALID_PARA);
  if (asc) {
    p = pData->pData + tDataTypes[pData->type].bytes * pDumpInfo->rowIndex;
  } else {
    int32_t startIndex = pDumpInfo->rowIndex - dumpedRows + 1;
    p = pData->pData + tDataTypes[pData->type].bytes * startIndex;
  }

  // make sure it is aligned to 8bit, the allocated memory address is aligned to 256bit

  // 1. copy data in a batch model
  TAOS_MEMCPY(pColData->pData, p, dumpedRows * tDataTypes[pData->type].bytes);

  // 2. reverse the array list in case of descending order scan data block
  if (!asc) {
    switch (pColData->info.type) {
      case TSDB_DATA_TYPE_TIMESTAMP:
      case TSDB_DATA_TYPE_DOUBLE:
      case TSDB_DATA_TYPE_BIGINT:
      case TSDB_DATA_TYPE_DECIMAL64:
      case TSDB_DATA_TYPE_UBIGINT: {
        int32_t  mid = dumpedRows >> 1u;
        int64_t* pts = (int64_t*)pColData->pData;
        for (int32_t j = 0; j < mid; ++j) {
          int64_t t = pts[j];
          pts[j] = pts[dumpedRows - j - 1];
          pts[dumpedRows - j - 1] = t;
        }
        break;
      }

      case TSDB_DATA_TYPE_BOOL:
      case TSDB_DATA_TYPE_TINYINT:
      case TSDB_DATA_TYPE_UTINYINT: {
        int32_t mid = dumpedRows >> 1u;
        int8_t* pts = (int8_t*)pColData->pData;
        for (int32_t j = 0; j < mid; ++j) {
          int8_t t = pts[j];
          pts[j] = pts[dumpedRows - j - 1];
          pts[dumpedRows - j - 1] = t;
        }
        break;
      }

      case TSDB_DATA_TYPE_SMALLINT:
      case TSDB_DATA_TYPE_USMALLINT: {
        int32_t  mid = dumpedRows >> 1u;
        int16_t* pts = (int16_t*)pColData->pData;
        for (int32_t j = 0; j < mid; ++j) {
          int64_t t = pts[j];
          pts[j] = pts[dumpedRows - j - 1];
          pts[dumpedRows - j - 1] = t;
        }
        break;
      }

      case TSDB_DATA_TYPE_FLOAT:
      case TSDB_DATA_TYPE_INT:
      case TSDB_DATA_TYPE_UINT: {
        int32_t  mid = dumpedRows >> 1u;
        int32_t* pts = (int32_t*)pColData->pData;
        for (int32_t j = 0; j < mid; ++j) {
          int32_t t = pts[j];
          pts[j] = pts[dumpedRows - j - 1];
          pts[dumpedRows - j - 1] = t;
        }
        break;
      }
      case TSDB_DATA_TYPE_DECIMAL: {
        int32_t      mid = dumpedRows >> 1u;
        DecimalWord* pDec = (DecimalWord*)pColData->pData;
        DecimalWord  tmp[2] = {0};
        for (int32_t j = 0; j < mid; ++j) {
          tmp[0] = pDec[2 * j];
          tmp[1] = pDec[2 * j + 1];
          pDec[2 * j] = pDec[2 * (dumpedRows - j - 1)];
          pDec[2 * j + 1] = pDec[2 * (dumpedRows - j - 1) + 1];
          pDec[2 * (dumpedRows - j - 1)] = tmp[0];
          pDec[2 * (dumpedRows - j - 1) + 1] = tmp[1];
        }
        break;
      }
    }
  }

  // 3. if the  null value exists, check items one-by-one
  if (pData->flag != HAS_VALUE) {
    int32_t rowIndex = 0;

    for (int32_t j = pDumpInfo->rowIndex; rowIndex < dumpedRows; j += step, rowIndex++) {
      uint8_t v = tColDataGetBitValue(pData, j);
      if (v == 0 || v == 1) {
        colDataSetNull_f(pColData->nullbitmap, rowIndex);
        pColData->hasNull = true;
      }
    }
  }

_end:
  if (code != TSDB_CODE_SUCCESS) {
    tsdbError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

// Copy string columns directly from the decoded SColData value buffer into the result block,
// avoiding the per-row SColVal round trip, scratch buffer and per-value realloc checks.
static int32_t tsdbCopyVarCols(const SColData* pData, SFileBlockDumpInfo* pDumpInfo, SColumnInfoData* pColData,
                               int32_t dumpedRows, bool asc) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  int32_t step = asc ? 1 : -1;

  TSDB_CHECK_NULL(pData, code, lino, _end, TSDB_CODE_INVALID_PARA);
  TSDB_CHECK_NULL(pDumpInfo, code, lino, _end, TSDB_CODE_INVALID_PARA);
  TSDB_CHECK_NULL(pColData, code, lino, _end, TSDB_CODE_INVALID_PARA);
  TSDB_CHECK_NULL(pData->aOffset, code, lino, _end, TSDB_CODE_INVALID_PARA);
  TSDB_CHECK_NULL(pColData->varmeta.offset, code, lino, _end, TSDB_CODE_INVALID_PARA);
  TSDB_CHECK_NULL(pColData->pData, code, lino, _end, TSDB_CODE_INVALID_PARA);
  if (pData->nData > 0) {
    TSDB_CHECK_NULL(pData->pData, code, lino, _end, TSDB_CODE_INVALID_PARA);
  }
  TSDB_CHECK_CONDITION(pData->type == pColData->info.type, code, lino, _end, TSDB_CODE_INVALID_PARA);
  TSDB_CHECK_CONDITION(IS_STR_DATA_TYPE(pData->type), code, lino, _end, TSDB_CODE_INVALID_PARA);

  const int32_t* inOff = pData->aOffset;
  const uint8_t* inData = pData->pData;
  const int32_t  nVal = pData->nVal;
  const int32_t  nData = pData->nData;
  const int8_t   flag = pData->flag;
  const uint8_t* bitmap = pData->pBitMap;
  const int32_t  maxValLen = pColData->info.bytes - (int32_t)VARSTR_HEADER_SIZE;
  char*          outData = pColData->pData;
  uint32_t       outLen = pColData->varmeta.length;
  uint32_t       allocLen = pColData->varmeta.allocLen;
  bool           hasNull = false;
  int32_t        rowIndex = 0;

  if (flag == HAS_VALUE) {
    for (int32_t j = pDumpInfo->rowIndex; rowIndex < dumpedRows; j += step, rowIndex++) {
      TSDB_CHECK_CONDITION(j >= 0 && j < nVal, code, lino, _end, TSDB_CODE_INVALID_PARA);
      int32_t start = inOff[j];
      int32_t end = (j + 1 < nVal) ? inOff[j + 1] : nData;
      int32_t len = end - start;
      TSDB_CHECK_CONDITION(start >= 0 && end <= nData && len >= 0 && len <= maxValLen &&
                               len <= (int32_t)UINT16_MAX,
                           code, lino, _end, TSDB_CODE_TDB_INVALID_TABLE_SCHEMA_VER);
      TSDB_CHECK_CONDITION((uint64_t)outLen + VARSTR_HEADER_SIZE + (uint64_t)len <= allocLen, code, lino, _end,
                           TSDB_CODE_QRY_NOT_ENOUGH_BUFFER);
      pColData->varmeta.offset[rowIndex] = (int32_t)outLen;
      VarDataLenT hdr = (VarDataLenT)len;
      memcpy(outData + outLen, &hdr, VARSTR_HEADER_SIZE);
      if (len > 0) {
        memcpy(outData + outLen + VARSTR_HEADER_SIZE, inData + start, (size_t)len);
      }
      outLen += VARSTR_HEADER_SIZE + (uint32_t)len;
    }
  } else {
    for (int32_t j = pDumpInfo->rowIndex; rowIndex < dumpedRows; j += step, rowIndex++) {
      TSDB_CHECK_CONDITION(j >= 0 && j < nVal, code, lino, _end, TSDB_CODE_INVALID_PARA);
      bool isValue;
      if (flag == (HAS_VALUE | HAS_NULL | HAS_NONE)) {
        isValue = GET_BIT2(bitmap, j) == 2;
      } else {
        isValue = GET_BIT1(bitmap, j) != 0;
      }
      if (!isValue) {
        pColData->varmeta.offset[rowIndex] = -1;
        hasNull = true;
        continue;
      }
      int32_t start = inOff[j];
      int32_t end = (j + 1 < nVal) ? inOff[j + 1] : nData;
      int32_t len = end - start;
      TSDB_CHECK_CONDITION(start >= 0 && end <= nData && len >= 0 && len <= maxValLen &&
                               len <= (int32_t)UINT16_MAX,
                           code, lino, _end, TSDB_CODE_TDB_INVALID_TABLE_SCHEMA_VER);
      TSDB_CHECK_CONDITION((uint64_t)outLen + VARSTR_HEADER_SIZE + (uint64_t)len <= allocLen, code, lino, _end,
                           TSDB_CODE_QRY_NOT_ENOUGH_BUFFER);
      pColData->varmeta.offset[rowIndex] = (int32_t)outLen;
      VarDataLenT hdr = (VarDataLenT)len;
      memcpy(outData + outLen, &hdr, VARSTR_HEADER_SIZE);
      if (len > 0) {
        memcpy(outData + outLen + VARSTR_HEADER_SIZE, inData + start, (size_t)len);
      }
      outLen += VARSTR_HEADER_SIZE + (uint32_t)len;
    }
  }

  pColData->varmeta.length = outLen;
  if (hasNull) {
    pColData->hasNull = true;
  }

_end:
  if (code != TSDB_CODE_SUCCESS) {
    tsdbError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

static void blockInfoToRecord(SBrinRecord* record, SFileDataBlockInfo* pBlockInfo, SBlockLoadSuppInfo* pSupp) {
  record->uid = pBlockInfo->uid;
  record->firstKey = (STsdbRowKey){.key = {.ts = pBlockInfo->firstKey, .numOfPKs = pSupp->numOfPks}};
  record->lastKey = (STsdbRowKey){.key = {.ts = pBlockInfo->lastKey, .numOfPKs = pSupp->numOfPks}};

  if (pSupp->numOfPks > 0) {
    SValue* pFirst = &record->firstKey.key.pks[0];
    SValue* pLast = &record->lastKey.key.pks[0];

    pFirst->type = pSupp->pk.type;
    pLast->type = pSupp->pk.type;

    if (IS_VAR_DATA_TYPE(pFirst->type)) {
      if (IS_STR_DATA_BLOB(pFirst->type)) {
        pFirst->pData = (uint8_t*)blobDataVal(pBlockInfo->firstPk.pData);
        pFirst->nData = blobDataLen(pBlockInfo->firstPk.pData);

        pLast->pData = (uint8_t*)blobDataVal(pBlockInfo->lastPk.pData);
        pLast->nData = blobDataLen(pBlockInfo->lastPk.pData);

      } else {
        pFirst->pData = (uint8_t*)varDataVal(pBlockInfo->firstPk.pData);
        pFirst->nData = varDataLen(pBlockInfo->firstPk.pData);

        pLast->pData = (uint8_t*)varDataVal(pBlockInfo->lastPk.pData);
        pLast->nData = varDataLen(pBlockInfo->lastPk.pData);
      }
    } else {
      VALUE_SET_TRIVIAL_DATUM(pFirst, pBlockInfo->firstPk.val);
      VALUE_SET_TRIVIAL_DATUM(pLast, pBlockInfo->lastPk.val);
    }
  }

  record->minVer = pBlockInfo->minVer;
  record->maxVer = pBlockInfo->maxVer;
  record->blockOffset = pBlockInfo->blockOffset;
  record->smaOffset = pBlockInfo->smaOffset;
  record->blockSize = pBlockInfo->blockSize;
  record->blockKeySize = pBlockInfo->blockKeySize;
  record->smaSize = pBlockInfo->smaSize;
  record->numRow = pBlockInfo->numRow;
  record->count = pBlockInfo->count;
}

static bool isPrimaryKeyColumn(const SBlockLoadSuppInfo* pSupInfo, int32_t colIndex) {
  return PRIMARYKEY_TIMESTAMP_COL_ID == pSupInfo->colId[colIndex] ||
         (pSupInfo->numOfPks > 0 && pSupInfo->pk.colId == pSupInfo->colId[colIndex]);
}

static int32_t canUseLastOnlyBlockTail(const SBlockLoadSuppInfo* pSupInfo, SBlockData* pBlockData, int32_t rowIndex,
                                       bool* pCanUse) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t colIndex = 0;

  *pCanUse = false;
  for (int32_t i = 0; i < pSupInfo->numOfCols; ++i) {
    if (isPrimaryKeyColumn(pSupInfo, i)) {
      continue;
    }

    while (colIndex < pBlockData->nColData) {
      SColData* pData = tBlockDataGetColDataByIdx(pBlockData, colIndex);
      if (pData->cid >= pSupInfo->colId[i]) {
        break;
      }
      colIndex += 1;
    }
    if (colIndex >= pBlockData->nColData) {
      return TSDB_CODE_SUCCESS;
    }

    SColData* pData = tBlockDataGetColDataByIdx(pBlockData, colIndex);
    if (pData->cid != pSupInfo->colId[i]) {
      return TSDB_CODE_SUCCESS;
    }

    SColVal cv = {0};
    code = tColDataGetValue(pData, rowIndex, &cv);
    if (TSDB_CODE_SUCCESS != code) {
      return code;
    }
    if (!COL_VAL_IS_VALUE(&cv)) {
      return TSDB_CODE_SUCCESS;
    }
  }

  *pCanUse = true;
  return TSDB_CODE_SUCCESS;
}

static int32_t copyBlockDataToSDataBlock(STsdbReader* pReader, SRowKey* pLastProcKey, bool allowLastOnlyTail) {
  int32_t             code = TSDB_CODE_SUCCESS;
  int32_t             lino = 0;
  SReaderStatus*      pStatus = NULL;
  SDataBlockIter*     pBlockIter = NULL;
  SBlockLoadSuppInfo* pSupInfo = NULL;
  SFileBlockDumpInfo* pDumpInfo = NULL;
  SBlockData*         pBlockData = NULL;
  SFileDataBlockInfo* pBlockInfo = NULL;
  SSDataBlock*        pResBlock = NULL;
  int32_t             numOfOutputCols = 0;
  int64_t             st = 0;
  bool                asc = false;
  int32_t             step = 0;
  SColVal             cv = {0};
  SBrinRecord         tmp;
  SBrinRecord*        pRecord = NULL;

  TSDB_CHECK_NULL(pReader, code, lino, _end, TSDB_CODE_INVALID_PARA);

  tsdbDebug("copy block data, %s, allowLastOnlyTail:%d, lastOnly:%d",
            pReader->idStr, allowLastOnlyTail,
            pReader->info.lastScanType == LAST_SCAN_LAST_ONLY);

  pStatus = &pReader->status;
  pBlockIter = &pStatus->blockIter;
  pSupInfo = &pReader->suppInfo;

  pSupInfo->args = pReader->pTsdb->pVnode->pBse;
  pDumpInfo = &pReader->status.fBlockDumpInfo;

  pBlockData = &pStatus->fileBlockData;
  pResBlock = pReader->resBlockInfo.pResBlock;
  numOfOutputCols = pSupInfo->numOfCols;
  st = taosGetTimestampUs();
  asc = ASCENDING_TRAVERSE(pReader->info.order);
  step = asc ? 1 : -1;

  code = getCurrentBlockInfo(pBlockIter, &pBlockInfo, pReader->idStr);
  TSDB_CHECK_CODE(code, lino, _end);

  STableBlockScanInfo* scan = NULL;
  code = getTableBlockScanInfo(pReader->status.pTableMap, pBlockInfo->uid, &scan, pReader->idStr);
  TSDB_CHECK_CODE(code, lino, _end);
  const STimeWindow* window = tableScanWindow(pReader, scan);

  blockInfoToRecord(&tmp, pBlockInfo, pSupInfo);
  pRecord = &tmp;

  // no data exists, return directly.
  if (pBlockData->nRow == 0 || pBlockData->aTSKEY == 0) {
    tsdbWarn("%p no need to copy since no data in blockData, table uid:%" PRIu64 " has been dropped, %s", pReader,
             pBlockInfo->uid, pReader->idStr);
    pResBlock->info.rows = 0;
    goto _end;
  }

  TSDB_CHECK_CONDITION((pDumpInfo->rowIndex >= 0) && (pDumpInfo->rowIndex < pRecord->numRow), code, lino, _end,
                       TSDB_CODE_INVALID_PARA);

  // row index of dump info remain the initial position, let's find the appropriate start position.
  if (((pDumpInfo->rowIndex == 0) && asc) || ((pDumpInfo->rowIndex == (pRecord->numRow - 1)) && (!asc))) {
    if (asc && window->skey <= pRecord->firstKey.key.ts && pReader->info.verRange.minVer <= pRecord->minVer) {
      // pDumpInfo->rowIndex = 0;
    } else if (!asc && window->ekey >= pRecord->lastKey.key.ts && pReader->info.verRange.maxVer >= pRecord->maxVer) {
      // pDumpInfo->rowIndex = pRecord->numRow - 1;
    } else {  // find the appropriate the start position in current block, and set it to be the current rowIndex
      int32_t pos = asc ? pRecord->numRow - 1 : 0;
      int32_t order = asc ? TSDB_ORDER_DESC : TSDB_ORDER_ASC;
      int64_t key = asc ? window->skey : window->ekey;
      pDumpInfo->rowIndex = doBinarySearchKey(pBlockData->aTSKEY, pRecord->numRow, pos, key, order);

      if (pDumpInfo->rowIndex < 0) {
        tsdbError(
            "%p failed to locate the start position in current block, global index:%d, table index:%d, brange:%" PRId64
            "-%" PRId64 ", minVer:%" PRId64 ", maxVer:%" PRId64 " %s",
            pReader, pBlockIter->index, pBlockInfo->tbBlockIdx, pRecord->firstKey.key.ts, pRecord->lastKey.key.ts,
            pRecord->minVer, pRecord->maxVer, pReader->idStr);
        code = TSDB_CODE_INVALID_PARA;
        TSDB_CHECK_CODE(code, lino, _end);
      }

      pDumpInfo->rowIndex = findFirstPos(pBlockData->aTSKEY, pRecord->numRow, pDumpInfo->rowIndex, (!asc));

      TSDB_CHECK_CONDITION(
          (pReader->info.verRange.minVer <= pRecord->maxVer && pReader->info.verRange.maxVer >= pRecord->minVer), code,
          lino, _end, TSDB_CODE_INVALID_PARA);

      // find the appropriate start position that satisfies the version requirement.
      if ((pReader->info.verRange.maxVer >= pRecord->minVer && pReader->info.verRange.maxVer < pRecord->maxVer) ||
          (pReader->info.verRange.minVer <= pRecord->maxVer && pReader->info.verRange.minVer > pRecord->minVer)) {
        int32_t i = pDumpInfo->rowIndex;
        if (asc) {
          for (; i < pRecord->numRow; ++i) {
            if (pBlockData->aVersion[i] >= pReader->info.verRange.minVer) {
              break;
            }
          }
        } else {
          for (; i >= 0; --i) {
            if (pBlockData->aVersion[i] <= pReader->info.verRange.maxVer) {
              break;
            }
          }
        }

        pDumpInfo->rowIndex = i;
      }
    }
  }

  // time window check
  int32_t endIndex = getEndPosInDataBlock(pReader, pBlockData, pRecord, pDumpInfo->rowIndex, window);
  if (endIndex == -1) {
    setBlockAllDumped(pDumpInfo, window->ekey, pReader->info.order);
    goto _end;
  }

  endIndex += step;
  int32_t dumpedRows = asc ? (endIndex - pDumpInfo->rowIndex) : (pDumpInfo->rowIndex - endIndex);
  if (dumpedRows > pReader->resBlockInfo.capacity) {  // output buffer check
    dumpedRows = pReader->resBlockInfo.capacity;
  } else if (dumpedRows <= 0) {  // no qualified rows in current data block, quit directly.
    setBlockAllDumped(pDumpInfo, window->ekey, pReader->info.order);
    goto _end;
  }

  int32_t processedRows = dumpedRows;
  if (pReader->info.blockRowLimit > 0 && dumpedRows > pReader->info.blockRowLimit) {
    dumpedRows = pReader->info.blockRowLimit;
  }
  if (allowLastOnlyTail && pReader->info.allowLastScanTail &&
      pReader->info.lastScanType == LAST_SCAN_LAST_ONLY && !asc &&
      dumpedRows > 1) {
    bool canUseTail = false;
    code = canUseLastOnlyBlockTail(pSupInfo, pBlockData, pDumpInfo->rowIndex, &canUseTail);
    TSDB_CHECK_CODE(code, lino, _end);
    tsdbDebug("last-only tail probe ran, %s, canUseTail:%d, dumpedRows:%d, rowIndex:%d", pReader->idStr, canUseTail,
              dumpedRows, pDumpInfo->rowIndex);
    if (canUseTail) {
      dumpedRows = 1;
    }
  }

  int32_t i = 0;
  int32_t rowIndex = 0;

  SColumnInfoData* pColData = taosArrayGet(pResBlock->pDataBlock, pSupInfo->slotId[i]);
  TSDB_CHECK_NULL(pColData, code, lino, _end, TSDB_CODE_INVALID_PARA);

  if (pSupInfo->colId[i] == PRIMARYKEY_TIMESTAMP_COL_ID) {
    code = copyPrimaryTsCol(pBlockData, pDumpInfo, pColData, dumpedRows, asc);
    TSDB_CHECK_CODE(code, lino, _end);
    i += 1;
  }

  int32_t colIndex = 0;
  int32_t num = pBlockData->nColData;
  SBlobColInfo blobCols = blockDataGetBlobCol(pResBlock);
  while (i < numOfOutputCols && colIndex < num) {
    rowIndex = 0;

    SColData* pData = tBlockDataGetColDataByIdx(pBlockData, colIndex);
    if (pData->cid < pSupInfo->colId[i]) {
      colIndex += 1;
    } else if (pData->cid == pSupInfo->colId[i]) {
      pColData = taosArrayGet(pResBlock->pDataBlock, pSupInfo->slotId[i]);
      TSDB_CHECK_NULL(pColData, code, lino, _end, TSDB_CODE_INVALID_PARA);

      if (pData->flag == HAS_NONE || pData->flag == HAS_NULL || pData->flag == (HAS_NULL | HAS_NONE)) {
        colDataSetNNULL(pColData, 0, dumpedRows);
      } else {
        if (IS_MATHABLE_TYPE(pColData->info.type)) {
          code = tsdbCopyNumericCols(pData, pDumpInfo, pColData, dumpedRows, asc);
          TSDB_CHECK_CODE(code, lino, _end);
        } else {  // varchar/nchar type
          /* One reservation for the whole block instead of a growth step per value: the per-value
           * path reallocs the column's var buffer as it fills, and those allocations are both a
           * serialising point in the allocator and a copy of everything written so far. */
          int64_t need = (int64_t)pColData->varmeta.length + (int64_t)dumpedRows * pColData->info.bytes +
                         (int64_t)dumpedRows * VARSTR_HEADER_SIZE;
          if (need < INT32_MAX && pColData->varmeta.allocLen < need) {
            code = colDataReserve(pColData, (int32_t)need);
            TSDB_CHECK_CODE(code, lino, _end);
          }
          bool fastVar = IS_STR_DATA_TYPE(pData->type) && pColData->info.type == pData->type &&
                         pData->flag != (HAS_NULL | HAS_NONE) && pColData->varmeta.length == 0 &&
                         pData->aOffset != NULL && pColData->varmeta.offset != NULL &&
                         pColData->pData != NULL && (pData->nData == 0 || pData->pData != NULL) &&
                         need < INT32_MAX;
          if (fastVar) {
            code = tsdbCopyVarCols(pData, pDumpInfo, pColData, dumpedRows, asc);
            TSDB_CHECK_CODE(code, lino, _end);
            rowIndex = dumpedRows;
          } else {
            for (int32_t j = pDumpInfo->rowIndex; rowIndex < dumpedRows; j += step) {
              code = tColDataGetValue(pData, j, &cv);
              TSDB_CHECK_CODE(code, lino, _end);
              code = doCopyColVal(pColData, rowIndex++, i, &cv, pSupInfo);
              TSDB_CHECK_CODE(code, lino, _end);
              if (IS_STR_DATA_BLOB(pColData->info.type) && blockDataBlobInfoExceedLimit(&blobCols, pResBlock)) {
                // Bound materialized bytes, not metadata rows: a row cap would
                // force clean blocks to bypass SMA even for COUNT(blob).
                dumpedRows = rowIndex;
                processedRows = rowIndex;
                break;
              }
            }
          }
        }
      }

      colIndex += 1;
      i += 1;
    } else {  // the specified column does not exist in file block, fill with null data
      pColData = taosArrayGet(pResBlock->pDataBlock, pSupInfo->slotId[i]);
      TSDB_CHECK_NULL(pColData, code, lino, _end, TSDB_CODE_INVALID_PARA);

      colDataSetNNULL(pColData, 0, dumpedRows);
      i += 1;
    }
  }

  // fill the mis-matched columns with null value
  while (i < numOfOutputCols) {
    pColData = taosArrayGet(pResBlock->pDataBlock, pSupInfo->slotId[i]);
    TSDB_CHECK_NULL(pColData, code, lino, _end, TSDB_CODE_INVALID_PARA);

    colDataSetNNULL(pColData, 0, dumpedRows);
    i += 1;
  }

  pResBlock->info.dataLoad = 1;
  pResBlock->info.rows = dumpedRows;
  pDumpInfo->rowIndex += step * processedRows;

  tColRowGetKeyDeepCopy(pBlockData, pDumpInfo->rowIndex - step, pSupInfo->pkSrcSlot, pLastProcKey, pSupInfo->pk.bytes);

  // check if current block are all handled
  if (pDumpInfo->rowIndex >= 0 && pDumpInfo->rowIndex < pRecord->numRow) {
    int64_t ts = pBlockData->aTSKEY[pDumpInfo->rowIndex];

    // the remain data has out of query time window, ignore current block
    if (outOfTimeWindow(ts, window)) {
      setBlockAllDumped(pDumpInfo, ts, pReader->info.order);
    }
  } else {
    int64_t ts = asc ? pRecord->lastKey.key.ts : pRecord->firstKey.key.ts;
    setBlockAllDumped(pDumpInfo, ts, pReader->info.order);
  }

  double elapsedTime = (taosGetTimestampUs() - st) / 1000.0;
  pReader->cost.blockLoadTime += elapsedTime;
  pReader->cost.copyCalls += 1;
  pReader->cost.copyElapsed += elapsedTime;

  int32_t unDumpedRows = asc ? pRecord->numRow - pDumpInfo->rowIndex : pDumpInfo->rowIndex + 1;
  tsdbDebug("%p copy file block to sdatablock, global index:%d, table index:%d, brange:%" PRId64 "-%" PRId64
            ", rows:%d, remain:%d, minVer:%" PRId64 ", maxVer:%" PRId64 ", uid:%" PRIu64 " elapsed time:%.2f ms, %s",
            pReader, pBlockIter->index, pBlockInfo->tbBlockIdx, pRecord->firstKey.key.ts, pRecord->lastKey.key.ts,
            dumpedRows, unDumpedRows, pRecord->minVer, pRecord->maxVer, pBlockInfo->uid, elapsedTime, pReader->idStr);

_end:
  if (code != TSDB_CODE_SUCCESS) {
    tsdbError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

static FORCE_INLINE STSchema* getTableSchemaImpl(STsdbReader* pReader, uint64_t uid) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;

  TSDB_CHECK_CONDITION((pReader != NULL) && (pReader->info.pSchema == NULL), code, lino, _end, TSDB_CODE_INVALID_PARA);

  code = metaGetTbTSchemaEx(pReader->pTsdb->pVnode->pMeta, pReader->info.suid, uid, -1, &pReader->info.pSchema);
  if (code != TSDB_CODE_SUCCESS || pReader->info.pSchema == NULL) {
    terrno = code;
    tsdbError("failed to get table schema, suid:%"PRIu64",uid:%" PRIu64 ", it may have been dropped, ver:-1, %s", pReader->info.suid, uid, pReader->idStr);
  }
  TSDB_CHECK_CODE(code, lino, _end);
  TSDB_CHECK_NULL(pReader->info.pSchema, code, lino, _end, TSDB_CODE_INTERNAL_ERROR);

  code = tsdbRowMergerInit(&pReader->status.merger, pReader->info.pSchema);
  TSDB_CHECK_CODE(code, lino, _end);

  // The reader was created without a schema (e.g. a TMQ replay or a table that was
  // not visible yet), so the per-column block-SMA flags were never cached and the
  // per-block synthesis would treat every column as unknown for its whole life.
  // The schema is known now, cache the flags from it.
  cacheBlockSmaFlags(pReader->info.pSchema, &pReader->suppInfo);

_end:
  if (code != TSDB_CODE_SUCCESS) {
    tsdbError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
    terrno = code;
    return NULL;
  }
  return pReader->info.pSchema;
}

enum { HISTORY_BLOCK_MAX_COLUMNS = 8, HISTORY_BLOCK_MAX_ROWS = 4096, HISTORY_BLOCK_MAX_BYTES = 512 * 1024 };

typedef struct {
  int32_t      fileType;
  STsdb*       tsdb;
  int64_t      headCommit;
  int64_t      dataCommit;
  int64_t      dataSize;
  int64_t      offset;
  int64_t      uid;
  int64_t      suid;
  int32_t      diskLevel;
  int32_t      diskId;
  int32_t      fileId;
  int32_t      chunk;
  int32_t      migration;
  int32_t      size;
  int32_t      keySize;
  int32_t      rows;
  int32_t      schemaVersion;
  int32_t      numCols;
  struct {
    int16_t id;
    int8_t  type;
    int8_t  flags;
  } cols[HISTORY_BLOCK_MAX_COLUMNS];
} SHistoryBlockKey;

typedef struct {
  SHistoryBlockKey key;
  STsdbReader*     owner;
  SBlockData       data;
} SHistoryBlock;

enum { LOGICAL_SCAN_MAX_BYTES = 256 * 1024, LOGICAL_SCAN_MAX_COLS = 8, LOGICAL_SCAN_MAX_BLOCKS = 32 };

typedef struct {
  int32_t       kind;
  int32_t       order;
  uint64_t      uid;
  uint64_t      suid;
  uint64_t      generation;
  STimeWindow   window;
  SVersionRange versions;
  int32_t       schemaVersion;
  uint32_t      capacity;
  int32_t       numCols;
  struct {
    int16_t colId;
    int16_t slot;
    int32_t bytes;
    int8_t  type;
    int8_t  precision;
    int8_t  scale;
  } cols[LOGICAL_SCAN_MAX_COLS];
} SLogicalScanKey;

typedef struct SLogicalScanCache {
  SLogicalScanKey key;
  SSDataBlock*    blocks[LOGICAL_SCAN_MAX_BLOCKS];
  int32_t         numBlocks;
  size_t          bytes;
  bool            waitingForBlock;
  bool            reserved;
} SLogicalScanCache;

static void destroyLogicalScanResult(SLogicalScanCache* result) {
  for (int32_t index = 0; index < result->numBlocks; ++index) {
    blockDataDestroy(result->blocks[index]);
  }
  taosMemoryFree(result);
}

static void clearLogicalScanCandidate(STsdbReader* reader) {
  SLogicalScanCache* candidate = reader->pLogicalScan;
  if (candidate != NULL) {
    const bool reserved = candidate->reserved;
    destroyLogicalScanResult(candidate);
    if (reserved) {
      tsdbReleasePendingScanCache(reader->pTsdb, LOGICAL_SCAN_MAX_BYTES);
    }
    reader->pLogicalScan = NULL;
  }
}

static void releaseLogicalScanReplay(STsdbReader* reader) {
  if (reader->pLogicalScanReplay != NULL) {
    tsdbScanBlockCacheRelease(reader->pTsdb, reader->pLogicalScanReplay);
    reader->pLogicalScanReplay = NULL;
  }
  reader->logicalScanReplayIndex = 0;
}

static bool logicalScanSourceIsOnDisk(const STsdbReader* reader, uint64_t uid) {
  const STsdbReadSnap* snapshot = reader->pReadSnap;
  if (snapshot->pMem == NULL && snapshot->pIMem == NULL) return true;

  SWal* wal = reader->pTsdb->pVnode->pWal;
  if (wal == NULL || walGetAppliedVer(wal) < reader->info.verRange.maxVer) return false;

  uint64_t suid = reader->info.suid;
  return (snapshot->pMem == NULL || tsdbGetTbDataFromMemTable(snapshot->pMem, suid, uid) == NULL) &&
         (snapshot->pIMem == NULL || tsdbGetTbDataFromMemTable(snapshot->pIMem, suid, uid) == NULL);
}

static int64_t logicalScanDiskVersion(const STsdbReadSnap* snapshot, int64_t visibleVersion) {
  int64_t maxVersion = VERSION_MIN;
  const STFileSet* fileset;
  TARRAY2_FOREACH(snapshot->pfSetArray, fileset) {
    for (int type = TSDB_FTYPE_DATA; type <= TSDB_FTYPE_TOMB; ++type) {
      if (type == TSDB_FTYPE_SMA || fileset->farr[type] == NULL) continue;
      int64_t version = fileset->farr[type]->f->maxVer;
      if (version <= VERSION_MIN || version > visibleVersion) return visibleVersion;
      maxVersion = TMAX(maxVersion, version);
    }
    const SSttLvl* level;
    TARRAY2_FOREACH(fileset->lvlArr, level) {
      const STFileObj* file;
      TARRAY2_FOREACH(level->fobjArr, file) {
        int64_t version = file->f->maxVer;
        if (version <= VERSION_MIN || version > visibleVersion) return visibleVersion;
        maxVersion = TMAX(maxVersion, version);
      }
    }
  }
  return maxVersion;
}

static bool buildLogicalScanKey(STsdbReader* reader, SLogicalScanKey* key) {
  const STsdbReadSnap* snapshot = reader->pReadSnap;
  const SBlockLoadSuppInfo* columns = &reader->suppInfo;
  const SSDataBlock* result = reader->resBlockInfo.pResBlock;
  if (!reader->info.cacheLogicalScan || reader->groupReader || reader->bFilesetDelimited ||
      reader->type != TIMEWINDOW_RANGE_CONTAINED ||
      (reader->pIgnoreTables != NULL && taosHashGetSize(*reader->pIgnoreTables) != 0) ||
      reader->info.blockRowLimit != 0 || isLastScanMode(reader->info.lastScanType) || reader->info.pSchema == NULL ||
      snapshot == NULL ||
      tSimpleHashGetSize(reader->status.pTableMap) != 1 || columns->numOfPks != 0 ||
      columns->numOfCols <= 0 || columns->numOfCols > LOGICAL_SCAN_MAX_COLS || result == NULL ||
      taosArrayGetSize(result->pDataBlock) != columns->numOfCols ||
      reader->resBlockInfo.capacity <= 0 || reader->resBlockInfo.capacity > UINT32_MAX) {
    return false;
  }

  int32_t iter = 0;
  STableBlockScanInfo** scan = tSimpleHashIterate(reader->status.pTableMap, NULL, &iter);
  if (scan == NULL || *scan == NULL || (*scan)->hasTableRange) return false;
  if (!logicalScanSourceIsOnDisk(reader, (*scan)->uid)) return false;

  key->kind = TSDB_FTYPE_MAX;
  key->order = reader->info.order;
  key->uid = (*scan)->uid;
  key->suid = reader->info.suid;
  key->generation = snapshot->scanGeneration;
  key->window = reader->info.window;
  key->versions = reader->info.verRange;
  key->versions.maxVer = logicalScanDiskVersion(snapshot, key->versions.maxVer);
  key->schemaVersion = reader->info.pSchema->version;
  key->capacity = reader->resBlockInfo.capacity;
  key->numCols = columns->numOfCols;
  for (int32_t col = 0; col < key->numCols; ++col) {
    int32_t slot = columns->slotId[col];
    const SColumnInfoData* output = taosArrayGet(result->pDataBlock, slot);
    if (output == NULL || IS_VAR_DATA_TYPE(output->info.type)) return false;
    key->cols[col].colId = columns->colId[col];
    key->cols[col].slot = slot;
    key->cols[col].bytes = output->info.bytes;
    key->cols[col].type = output->info.type;
    key->cols[col].precision = output->info.precision;
    key->cols[col].scale = output->info.scale;
  }
  return true;
}

static void destroyLogicalScanEntry(const void* key, size_t keyLen, void* value, void* arg) {
  destroyLogicalScanResult(value);
}

static void startLogicalScan(STsdbReader* reader) {
  reader->logicalScanStarted = true;
  SLogicalScanKey key;
  memset(&key, 0, sizeof(key));
  if (!buildLogicalScanKey(reader, &key)) {
    if (reader->info.cacheLogicalScan) {
      tsdbTrace("source scan replay skipped, mem:%d, imem:%d, schema:%d, ignoredTables:%d, cols:%d, %s",
                reader->pReadSnap != NULL && reader->pReadSnap->pMem != NULL,
                reader->pReadSnap != NULL && reader->pReadSnap->pIMem != NULL, reader->info.pSchema != NULL,
                reader->pIgnoreTables == NULL ? 0 : taosHashGetSize(*reader->pIgnoreTables), reader->suppInfo.numOfCols,
                reader->idStr);
    }
    return;
  }
  SLRUCache* cache = tsdbGetScanBlockCache(reader->pTsdb);
  if (cache == NULL) return;

  LRUHandle* handle = taosLRUCacheLookup(cache, &key, sizeof(key));
  if (handle != NULL) {
    if (!atomic_load_8(&reader->pTsdb->scanBlockCacheDisabled)) {
      reader->pLogicalScanReplay = handle;
      const SLogicalScanCache* result = taosLRUCacheValue(cache, handle);
      tsdbDebug("replayed complete source scan, uid:%" PRIu64 ", blocks:%d, %s",
                key.uid, result->numBlocks, reader->idStr);
    } else {
      tsdbScanBlockCacheRelease(reader->pTsdb, handle);
    }
    return;
  }

  SLogicalScanCache* candidate = taosMemoryCalloc(1, sizeof(*candidate));
  if (candidate != NULL) {
    memcpy(&candidate->key, &key, sizeof(key));
    candidate->bytes = sizeof(*candidate) + sizeof(key) + 128;
    reader->pLogicalScan = candidate;
  }
}

static int32_t replayLogicalScanBlock(STsdbReader* reader, bool* hasNext) {
  SLRUCache* cache = atomic_load_ptr(&reader->pTsdb->scanBlockCache);
  const SLogicalScanCache* cached = taosLRUCacheValue(cache, reader->pLogicalScanReplay);
  SSDataBlock* result = reader->resBlockInfo.pResBlock;
  int32_t blockId = result->info.id.blockId;
  int32_t code = copyDataBlock(result, cached->blocks[reader->logicalScanReplayIndex]);
  result->info.id.blockId = blockId;
  if (code != TSDB_CODE_SUCCESS) return code;

  result->info.version = reader->info.verRange.maxVer;
  reader->status.composedDataBlock = true;
  *hasNext = true;
  if (++reader->logicalScanReplayIndex == cached->numBlocks) {
    reader->logicalScanFinished = true;
    releaseLogicalScanReplay(reader);
  }
  return TSDB_CODE_SUCCESS;
}

static void captureLogicalScanBlock(STsdbReader* reader, const SSDataBlock* block) {
  SLogicalScanCache* candidate = reader->pLogicalScan;
  if (candidate == NULL || !candidate->waitingForBlock) return;

  if (block == NULL || !block->info.dataLoad || block->info.rows <= 0 || block->info.smaSourceRows != 0 ||
      block->info.id.uid != candidate->key.uid ||
      candidate->numBlocks == LOGICAL_SCAN_MAX_BLOCKS ||
      blockDataGetMemorySize(block) > LOGICAL_SCAN_MAX_BYTES - candidate->bytes) {
    clearLogicalScanCandidate(reader);
    return;
  }
  if (!candidate->reserved) {
    candidate->reserved = tsdbReservePendingScanCache(reader->pTsdb, LOGICAL_SCAN_MAX_BYTES);
  }
  if (!candidate->reserved) {
    tsdbTrace("source scan replay candidate skipped because pending cache budget is full, uid:%" PRIu64,
              candidate->key.uid);
    clearLogicalScanCandidate(reader);
    return;
  }
  SSDataBlock* copy = NULL;
  if (createOneDataBlock(block, true, &copy) != TSDB_CODE_SUCCESS) {
    clearLogicalScanCandidate(reader);
    return;
  }
  size_t bytes = blockDataGetMemorySize(copy);
  if (bytes > LOGICAL_SCAN_MAX_BYTES - candidate->bytes) {
    blockDataDestroy(copy);
    clearLogicalScanCandidate(reader);
    return;
  }
  candidate->blocks[candidate->numBlocks++] = copy;
  candidate->bytes += bytes;
  candidate->waitingForBlock = false;
}

static void finishLogicalScan(STsdbReader* reader) {
  SLogicalScanCache* candidate = reader->pLogicalScan;
  if (candidate == NULL) return;

  SLRUCache* cache = tsdbGetScanBlockCache(reader->pTsdb);
  if (cache != NULL && candidate->numBlocks > 0 && !candidate->waitingForBlock &&
      (reader->pIgnoreTables == NULL || taosHashGetSize(*reader->pIgnoreTables) == 0)) {
    const uint64_t uid = candidate->key.uid;
    const uint64_t generation = candidate->key.generation;
    const bool reserved = candidate->reserved;
    reader->pLogicalScan = NULL;
    LRUHandle* handle = NULL;
    LRUStatus status = taosLRUCacheInsert(cache, &candidate->key, sizeof(candidate->key), candidate, candidate->bytes,
                                          destroyLogicalScanEntry, NULL, &handle, TAOS_LRU_PRIORITY_LOW, NULL);
    if (reserved) tsdbReleasePendingScanCache(reader->pTsdb, LOGICAL_SCAN_MAX_BYTES);
    if (status == TAOS_LRU_STATUS_OK || status == TAOS_LRU_STATUS_OK_OVERWRITTEN) {
      tsdbScanBlockCacheRelease(reader->pTsdb, handle);
      tsdbTrace("cached complete source scan, uid:%" PRIu64 ", generation:%" PRIu64 ", %s",
                uid, generation, reader->idStr);
    }
  }
  clearLogicalScanCandidate(reader);
}

void tsdbReaderAttachHistoryBlock(void* ptr, void** block) {
  STsdbReader* reader = ptr;
  if (reader != NULL && !reader->groupReader && reader->type == TIMEWINDOW_RANGE_CONTAINED &&
      !isLastScanMode(reader->info.lastScanType)) {
    reader->ppHistoryBlock = block;
  }
}

void tsdbReaderDestroyHistoryBlock(void** block) {
  SHistoryBlock* cache = *block;
  if (cache == NULL) return;
  tBlockDataDestroy(&cache->data);
  taosMemoryFreeClear(*block);
}

static bool makeHistoryBlockKey(const STsdbReader* reader, const SBrinRecord* record, const STSchema* schema,
                                SHistoryBlockKey* key) {
  const STFileSet* fileset = reader->status.pCurrentFileset;
  const SBlockLoadSuppInfo* columns = &reader->suppInfo;
  if (fileset == NULL || fileset->farr[TSDB_FTYPE_HEAD] == NULL || fileset->farr[TSDB_FTYPE_DATA] == NULL ||
      columns->numOfCols <= 0 || columns->numOfCols > HISTORY_BLOCK_MAX_COLUMNS ||
      columns->numOfPks != 0 || record->numRow <= 0 || record->numRow > HISTORY_BLOCK_MAX_ROWS) {
    return false;
  }
  const STFile* data = fileset->farr[TSDB_FTYPE_DATA]->f;
  key->fileType = TSDB_FTYPE_DATA;
  key->tsdb = reader->pTsdb;
  key->headCommit = fileset->farr[TSDB_FTYPE_HEAD]->f->cid;
  key->dataCommit = data->cid;
  key->dataSize = data->size;
  key->offset = record->blockOffset;
  key->uid = record->uid;
  key->suid = reader->info.suid;
  key->diskLevel = data->did.level;
  key->diskId = data->did.id;
  key->fileId = data->fid;
  key->chunk = data->lcn;
  key->migration = data->mid;
  key->size = record->blockSize;
  key->keySize = record->blockKeySize;
  key->rows = record->numRow;
  key->schemaVersion = schema->version;
  key->numCols = columns->numOfCols;
  for (int32_t col = 0; col < columns->numOfCols; ++col) {
    const STColumn* pColumn = tTSchemaSearchColumn(schema, columns->colId[col]);
    if (pColumn == NULL) return false;
    key->cols[col].id = pColumn->colId;
    key->cols[col].type = pColumn->type;
    key->cols[col].flags = pColumn->flags;
  }
  return true;
}

static void retainHistoryBlock(STsdbReader* reader) {
  if (reader->ppHistoryBlock == NULL) return;
  SHistoryBlock* cache = *reader->ppHistoryBlock;
  if (cache == NULL || cache->owner != reader) return;
  cache->owner = NULL;
  SBlockData* data = &reader->status.fileBlockData;
  if (reader->code != TSDB_CODE_SUCCESS || data->uid != cache->key.uid || data->nRow != cache->key.rows) return;
  size_t bytes = data->aColData == NULL ? 0 : taosMemorySize(data->aColData);
  bytes += tReallocCapacity(data->aUid) + tReallocCapacity(data->aVersion) + tReallocCapacity(data->aTSKEY);
  for (int32_t col = 0; col < data->nColData; ++col) {
    const SColData* value = &data->aColData[col];
    bytes += tReallocCapacity(value->pData) + tReallocCapacity(value->aOffset) + tReallocCapacity(value->pBitMap);
  }
  if (bytes <= HISTORY_BLOCK_MAX_BYTES) {
    cache->data = *data;
    *data = (SBlockData){0};
    tsdbTrace("retained history data block, uid:%" PRId64 ", bytes:%zu, %s", cache->key.uid, bytes, reader->idStr);
  }
}

static int32_t doLoadFileBlockData(STsdbReader* pReader, SDataBlockIter* pBlockIter, uint64_t uid) {
  int32_t             code = TSDB_CODE_SUCCESS;
  int32_t             lino = 0;
  STSchema*           pSchema = NULL;
  SFileDataBlockInfo* pBlockInfo = NULL;
  SBlockLoadSuppInfo* pSup = NULL;
  SFileBlockDumpInfo* pDumpInfo = NULL;
  int64_t             st = 0;
  SBrinRecord         tmp;
  SBrinRecord*        pRecord = NULL;

  TSDB_CHECK_NULL(pReader, code, lino, _end, TSDB_CODE_INVALID_PARA);
  SBlockData* pBlockData = &pReader->status.fileBlockData;

  pSchema = pReader->info.pSchema;
  st = taosGetTimestampUs();
  pSup = &pReader->suppInfo;

  SHistoryBlock* cache = pReader->ppHistoryBlock == NULL ? NULL : *pReader->ppHistoryBlock;
  if (cache != NULL && cache->owner == pReader) cache->owner = NULL;
  resetFileBlockData(pReader);

  if (pReader->info.pSchema == NULL) {
    pSchema = getTableSchemaImpl(pReader, uid);
    if (pSchema == NULL) {
      tsdbError("%p table uid:%" PRIu64 " failed to get tableschema, code:%s, %s", pReader, uid, tstrerror(code),
                pReader->idStr);
      TSDB_CHECK_NULL(pSchema, code, lino, _end, terrno);
    }
  }

  code = getCurrentBlockInfo(pBlockIter, &pBlockInfo, pReader->idStr);
  TSDB_CHECK_CODE(code, lino, _end);

  pDumpInfo = &pReader->status.fBlockDumpInfo;

  blockInfoToRecord(&tmp, pBlockInfo, pSup);
  pRecord = &tmp;
  SHistoryBlockKey key;
  memset(&key, 0, sizeof(key));
  bool share = pReader->info.cacheSttStatis && !pReader->groupReader && pReader->type == TIMEWINDOW_RANGE_CONTAINED &&
               !isLastScanMode(pReader->info.lastScanType);
  bool eligible = (share || pReader->ppHistoryBlock != NULL) &&
                  !atomic_load_8(&pReader->pTsdb->scanBlockCacheDisabled) &&
                  makeHistoryBlockKey(pReader, pRecord, pSchema, &key);
  SBlockData* pShared = share && eligible
                            ? tsdbScanBlockCacheLookup(pReader->pTsdb, &key, sizeof(key), &pReader->pSharedFileBlock)
                            : NULL;
  bool cached = pShared != NULL;
  if (cached) {
    tBlockDataDestroy(pBlockData);
    *pBlockData = *pShared;
    tsdbTrace("reused shared data scan block, uid:%" PRId64 ", fid:%d, offset:%" PRId64 ", %s",
              key.uid, key.fileId, key.offset, pReader->idStr);
  } else if (eligible && cache != NULL && cache->data.nRow != 0 && memcmp(&key, &cache->key, sizeof(key)) == 0) {
    cached = true;
    tBlockDataDestroy(pBlockData);
    *pBlockData = cache->data;
    cache->data = (SBlockData){0};
    tsdbTrace("reused history data block, uid:%" PRId64 ", rows:%d, %s", key.uid, key.rows, pReader->idStr);
  } else {
    code = tsdbDataFileReadBlockDataByColumn(pReader->pFileReader, pRecord, pBlockData, pSchema, &pSup->colId[1],
                                             pSup->numOfCols - 1);
  }
  if (code != TSDB_CODE_SUCCESS) {
    tsdbError("%p error occurs in loading file block, global index:%d, table index:%d, brange:%" PRId64 "-%" PRId64
              ", rows:%d, code:%s %s",
              pReader, pBlockIter->index, pBlockInfo->tbBlockIdx, pBlockInfo->firstKey, pBlockInfo->lastKey,
              pBlockInfo->numRow, tstrerror(code), pReader->idStr);
    TSDB_CHECK_CODE(code, lino, _end);
  }
  if (share && eligible && pShared == NULL && pBlockData->uid == key.uid && pBlockData->nRow == key.rows) {
    pShared = tsdbScanBlockCacheStore(pReader->pTsdb, &key, sizeof(key), pBlockData, &pReader->pSharedFileBlock);
    if (pShared != NULL) *pBlockData = *pShared;
  }
  if (eligible && pReader->ppHistoryBlock != NULL && pShared == NULL) {
    if (cache == NULL) {
      cache = taosMemoryCalloc(1, sizeof(*cache));
      if (cache != NULL) *pReader->ppHistoryBlock = cache;
    }
    if (cache != NULL) {
      tBlockDataDestroy(&cache->data);
      cache->data = (SBlockData){0};
      memcpy(&cache->key, &key, sizeof(key));
      cache->owner = pReader;
    }
  }

  double elapsedTime = (taosGetTimestampUs() - st) / 1000.0;
  pReader->cost.fileLoadCalls += !cached;
  pReader->cost.fileLoadElapsed += elapsedTime;

  tsdbDebug("%p load file block into buffer, global index:%d, index in table block list:%d, brange:%" PRId64 "-%" PRId64
            ", rows:%d, minVer:%" PRId64 ", maxVer:%" PRId64 ", cacheHit:%d, elapsed time:%.2f ms, %s",
            pReader, pBlockIter->index, pBlockInfo->tbBlockIdx, pRecord->firstKey.key.ts, pRecord->lastKey.key.ts,
            pRecord->numRow, pRecord->minVer, pRecord->maxVer, cached, elapsedTime, pReader->idStr);

  pReader->cost.blockLoadTime += elapsedTime;
  pDumpInfo->allDumped = false;

_end:
  if (code != TSDB_CODE_SUCCESS) {
    tsdbError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

/**
 * This is an two rectangles overlap cases.
 */
static int32_t dataBlockPartiallyRequired(const STimeWindow* pWindow, SVersionRange* pVerRange,
                                          SFileDataBlockInfo* pBlock) {
  return (pWindow->ekey < pBlock->lastKey && pWindow->ekey >= pBlock->firstKey) ||
         (pWindow->skey > pBlock->firstKey && pWindow->skey <= pBlock->lastKey) ||
         (pVerRange->minVer > pBlock->minVer && pVerRange->minVer <= pBlock->maxVer) ||
         (pVerRange->maxVer < pBlock->maxVer && pVerRange->maxVer >= pBlock->minVer);
}

static int32_t getNeighborBlockOfTable(SDataBlockIter* pBlockIter, SFileDataBlockInfo* pBlockInfo,
                                       STableBlockScanInfo* pScanInfo, int32_t* nextIndex, int32_t order,
                                       SBrinRecord* pRecord, SBlockLoadSuppInfo* pSupInfo, bool* res) {
  int32_t             code = TSDB_CODE_SUCCESS;
  int32_t             lino = 0;
  bool                asc = false;
  int32_t             step = 0;
  STableDataBlockIdx* pTableDataBlockIdx = NULL;
  SFileDataBlockInfo* p = NULL;

  TSDB_CHECK_NULL(pBlockInfo, code, lino, _end, TSDB_CODE_INVALID_PARA);
  TSDB_CHECK_NULL(pScanInfo, code, lino, _end, TSDB_CODE_INVALID_PARA);
  TSDB_CHECK_NULL(res, code, lino, _end, TSDB_CODE_INVALID_PARA);

  *res = false;
  asc = ASCENDING_TRAVERSE(order);
  step = asc ? 1 : -1;

  if (asc && pBlockInfo->tbBlockIdx >= taosArrayGetSize(pScanInfo->pBlockIdxList) - 1) {
    *res = false;
  } else if (!asc && pBlockInfo->tbBlockIdx == 0) {
    *res = false;
  } else {
    TSDB_CHECK_NULL(pBlockIter, code, lino, _end, TSDB_CODE_INVALID_PARA);
    TSDB_CHECK_NULL(nextIndex, code, lino, _end, TSDB_CODE_INVALID_PARA);
    TSDB_CHECK_NULL(pRecord, code, lino, _end, TSDB_CODE_INVALID_PARA);
    TSDB_CHECK_NULL(pSupInfo, code, lino, _end, TSDB_CODE_INVALID_PARA);

    pTableDataBlockIdx = taosArrayGet(pScanInfo->pBlockIdxList, pBlockInfo->tbBlockIdx + step);
    TSDB_CHECK_NULL(pTableDataBlockIdx, code, lino, _end, TSDB_CODE_INVALID_PARA);

    p = taosArrayGet(pBlockIter->blockList, pTableDataBlockIdx->globalIndex);
    TSDB_CHECK_NULL(p, code, lino, _end, TSDB_CODE_INVALID_PARA);

    blockInfoToRecord(pRecord, p, pSupInfo);

    *nextIndex = pBlockInfo->tbBlockIdx + step;
    *res = true;
  }

_end:
  if (code != TSDB_CODE_SUCCESS) {
    tsdbError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

static int32_t setFileBlockActiveInBlockIter(STsdbReader* pReader, SDataBlockIter* pBlockIter, int32_t index,
                                             int32_t step) {
  int32_t              code = TSDB_CODE_SUCCESS;
  int32_t              lino = 0;
  const void*          p = NULL;
  SFileDataBlockInfo   fblock;
  SFileDataBlockInfo*  pBlockInfo = NULL;
  STableBlockScanInfo* pBlockScanInfo = NULL;
  STableDataBlockIdx*  pTableDataBlockIdx = NULL;

  TSDB_CHECK_NULL(pBlockIter, code, lino, _end, TSDB_CODE_INVALID_PARA);
  TSDB_CHECK_CONDITION((index >= 0) && (index < pBlockIter->numOfBlocks), code, lino, _end, TSDB_CODE_INVALID_PARA);

  p = taosArrayGet(pBlockIter->blockList, index);
  TSDB_CHECK_NULL(p, code, lino, _end, TSDB_CODE_INVALID_PARA);

  fblock = *(SFileDataBlockInfo*)p;
  pBlockIter->index += step;

  if (index != pBlockIter->index) {
    if (index > pBlockIter->index) {
      for (int32_t i = index - 1; i >= pBlockIter->index; --i) {
        pBlockInfo = taosArrayGet(pBlockIter->blockList, i);
        TSDB_CHECK_NULL(pBlockInfo, code, lino, _end, TSDB_CODE_INVALID_PARA);

        code = getTableBlockScanInfo(pReader->status.pTableMap, pBlockInfo->uid, &pBlockScanInfo, pReader->idStr);
        TSDB_CHECK_CODE(code, lino, _end);

        pTableDataBlockIdx = taosArrayGet(pBlockScanInfo->pBlockIdxList, pBlockInfo->tbBlockIdx);
        TSDB_CHECK_NULL(pTableDataBlockIdx, code, lino, _end, TSDB_CODE_INVALID_PARA);

        pTableDataBlockIdx->globalIndex = i + 1;

        taosArraySet(pBlockIter->blockList, i + 1, pBlockInfo);
      }
    } else if (index < pBlockIter->index) {
      for (int32_t i = index + 1; i <= pBlockIter->index; ++i) {
        pBlockInfo = taosArrayGet(pBlockIter->blockList, i);
        TSDB_CHECK_NULL(pBlockInfo, code, lino, _end, TSDB_CODE_INVALID_PARA);

        code = getTableBlockScanInfo(pReader->status.pTableMap, pBlockInfo->uid, &pBlockScanInfo, pReader->idStr);
        TSDB_CHECK_CODE(code, lino, _end);

        pTableDataBlockIdx = taosArrayGet(pBlockScanInfo->pBlockIdxList, pBlockInfo->tbBlockIdx);
        TSDB_CHECK_NULL(pTableDataBlockIdx, code, lino, _end, TSDB_CODE_INVALID_PARA);

        pTableDataBlockIdx->globalIndex = i - 1;
        taosArraySet(pBlockIter->blockList, i - 1, pBlockInfo);
      }
    }

    taosArraySet(pBlockIter->blockList, pBlockIter->index, &fblock);
    pBlockScanInfo = NULL;
    code = getTableBlockScanInfo(pReader->status.pTableMap, fblock.uid, &pBlockScanInfo, pReader->idStr);
    TSDB_CHECK_CODE(code, lino, _end);

    pTableDataBlockIdx = taosArrayGet(pBlockScanInfo->pBlockIdxList, fblock.tbBlockIdx);
    TSDB_CHECK_NULL(pTableDataBlockIdx, code, lino, _end, TSDB_CODE_INVALID_PARA);

    pTableDataBlockIdx->globalIndex = pBlockIter->index;
  }

_end:
  if (code != TSDB_CODE_SUCCESS) {
    tsdbError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

// todo: this attribute could be acquired during extractin the global ordered block list.
static bool overlapWithNeighborBlock2(SFileDataBlockInfo* pBlock, SBrinRecord* pRec, int32_t order, int32_t pkType,
                                      int32_t numOfPk) {
  // it is the last block in current file, no chance to overlap with neighbor blocks.
  if (ASCENDING_TRAVERSE(order)) {
    if (pBlock->lastKey == pRec->firstKey.key.ts) {
      if (numOfPk > 0) {
        SValue v1 = {.type = pkType};
        if (IS_VAR_DATA_TYPE(pkType)) {
          if (IS_STR_DATA_BLOB(pkType)) {
            v1.pData = (uint8_t*)blobDataVal(pBlock->lastPk.pData), v1.nData = blobDataLen(pBlock->lastPk.pData);
          } else {
            v1.pData = (uint8_t*)varDataVal(pBlock->lastPk.pData), v1.nData = varDataLen(pBlock->lastPk.pData);
          }
        } else {
          VALUE_SET_TRIVIAL_DATUM(&v1, pBlock->lastPk.val);
        }
        return (tValueCompare(&v1, &pRec->firstKey.key.pks[0]) == 0);
      } else {  // no pk
        return true;
      }
    } else {
      return false;
    }
  } else {
    if (pBlock->firstKey == pRec->lastKey.key.ts) {
      if (numOfPk > 0) {
        SValue v1 = {.type = pkType};
        if (IS_VAR_DATA_TYPE(pkType)) {
          if (IS_STR_DATA_BLOB(pkType)) {
            v1.pData = (uint8_t*)blobDataVal(pBlock->firstPk.pData), v1.nData = blobDataLen(pBlock->firstPk.pData);

          } else {
            v1.pData = (uint8_t*)varDataVal(pBlock->firstPk.pData), v1.nData = varDataLen(pBlock->firstPk.pData);
          }
        } else {
          VALUE_SET_TRIVIAL_DATUM(&v1, pBlock->firstPk.val);
        }
        return (tValueCompare(&v1, &pRec->lastKey.key.pks[0]) == 0);
      } else {  // no pk
        return true;
      }
    } else {
      return false;
    }
  }
}

static int64_t getBoarderKeyInFiles(SFileDataBlockInfo* pBlock, STableBlockScanInfo* pScanInfo, int32_t order) {
  bool ascScan = ASCENDING_TRAVERSE(order);

  int64_t key = 0;
  if (pScanInfo->sttKeyInfo.status == STT_FILE_HAS_DATA) {
    int64_t keyInStt = pScanInfo->sttKeyInfo.nextProcKey.ts;
    key = ascScan ? TMIN(pBlock->firstKey, keyInStt) : TMAX(pBlock->lastKey, keyInStt);
  } else {
    key = ascScan ? pBlock->firstKey : pBlock->lastKey;
  }

  return key;
}

static bool bufferDataInFileBlockGap(TSDBKEY keyInBuf, SFileDataBlockInfo* pBlock, STableBlockScanInfo* pScanInfo,
                                     int32_t order) {
  bool    ascScan = ASCENDING_TRAVERSE(order);
  int64_t key = getBoarderKeyInFiles(pBlock, pScanInfo, order);

  return (ascScan && (keyInBuf.ts != TSKEY_INITIAL_VAL && keyInBuf.ts < key)) ||
         (!ascScan && (keyInBuf.ts != TSKEY_INITIAL_VAL && keyInBuf.ts > key));
}

static bool keyOverlapFileBlock(TSDBKEY key, SFileDataBlockInfo* pBlock, SVersionRange* pVerRange) {
  return (key.ts >= pBlock->firstKey && key.ts <= pBlock->lastKey) && (pBlock->maxVer >= pVerRange->minVer) &&
         (pBlock->minVer <= pVerRange->maxVer);
}

static int32_t getBlockToLoadInfo(SDataBlockToLoadInfo* pInfo, SFileDataBlockInfo* pBlockInfo,
                                  STableBlockScanInfo* pScanInfo, TSDBKEY keyInBuf, STsdbReader* pReader) {
  int32_t             code = TSDB_CODE_SUCCESS;
  int32_t             lino = 0;
  SBrinRecord         rec = {0};
  int32_t             neighborIndex = 0;
  int32_t             order = 0;
  SBlockLoadSuppInfo* pSupInfo = NULL;
  SBrinRecord         pRecord;
  bool                hasNeighbor = false;

  TSDB_CHECK_NULL(pInfo, code, lino, _end, TSDB_CODE_INVALID_PARA);
  TSDB_CHECK_NULL(pReader, code, lino, _end, TSDB_CODE_INVALID_PARA);

  order = pReader->info.order;
  pSupInfo = &pReader->suppInfo;

  code = getNeighborBlockOfTable(&pReader->status.blockIter, pBlockInfo, pScanInfo, &neighborIndex, order, &rec,
                                 pSupInfo, &hasNeighbor);
  TSDB_CHECK_CODE(code, lino, _end);

  // overlap with neighbor
  if (hasNeighbor) {
    pInfo->overlapWithNeighborBlock =
        overlapWithNeighborBlock2(pBlockInfo, &rec, order, pSupInfo->pk.type, pSupInfo->numOfPks);
  }

  blockInfoToRecord(&pRecord, pBlockInfo, pSupInfo);

  // has duplicated ts of different version in this block
  pInfo->hasDupTs = (pBlockInfo->numRow > pBlockInfo->count) || (pBlockInfo->count <= 0);
  pInfo->overlapWithDelInfo = overlapWithDelSkyline(pScanInfo, &pRecord, order);

  // todo handle the primary key overlap case
  if (pScanInfo->sttKeyInfo.status == STT_FILE_HAS_DATA) {
    int64_t nextProcKeyInStt = pScanInfo->sttKeyInfo.nextProcKey.ts;
    pInfo->overlapWithSttBlock = !(pBlockInfo->lastKey < nextProcKeyInStt || pBlockInfo->firstKey > nextProcKeyInStt);
  }

  pInfo->moreThanCapcity = pBlockInfo->numRow > pReader->resBlockInfo.capacity;
  pInfo->partiallyRequired =
      dataBlockPartiallyRequired(tableScanWindow(pReader, pScanInfo), &pReader->info.verRange, pBlockInfo);
  pInfo->overlapWithKeyInBuf = keyOverlapFileBlock(keyInBuf, pBlockInfo, &pReader->info.verRange);

_end:
  if (code != TSDB_CODE_SUCCESS) {
    tsdbError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

// 1. the version of all rows should be less than the endVersion
// 2. current block should not overlap with next neighbor block
// 3. current timestamp should not be overlap with each other
// 4. output buffer should be large enough to hold all rows in current block
// 5. delete info should not overlap with current block data
// 6. current block should not contain the duplicated ts
static bool canProbeLastScanBlock(STsdbReader* reader,
                                  const SFileDataBlockInfo* block,
                                  const SDataBlockToLoadInfo* info) {
  if (!isLastScanMode(reader->info.lastScanType) ||
      ASCENDING_TRAVERSE(reader->info.order) ||
      reader->type == TIMEWINDOW_RANGE_EXTERNAL ||
      reader->info.execMode == READER_EXEC_ROWS ||
      info->overlapWithNeighborBlock || info->hasDupTs ||
      info->overlapWithKeyInBuf || info->moreThanCapcity ||
      info->overlapWithDelInfo || info->overlapWithSttBlock ||
      block->minVer < reader->info.verRange.minVer ||
      block->maxVer > reader->info.verRange.maxVer) {
    return false;
  }
  SBlockLoadSuppInfo* sup = &reader->suppInfo;
  if (sup->numOfPks > 1) return false;
  if (sup->numOfPks > 0 && !IS_SCALAR_PRIMARY_KEY_TYPE(sup->pk.type) &&
      sup->pk.type != TSDB_DATA_TYPE_VARCHAR) {
    return false;
  }
  SSDataBlock* output = reader->resBlockInfo.pResBlock;
  for (int32_t i = 0; i < sup->numOfCols; ++i) {
    SColumnInfoData* col = taosArrayGet(output->pDataBlock, sup->slotId[i]);
    if (col == NULL || IS_INVALID_TYPE(col->info.type) ||
        IS_STR_DATA_BLOB(col->info.type)) {
      return false;
    }
  }
  for (int32_t i = 0;
       i < taosArrayGetSize(reader->info.pFilterInputColIds); ++i) {
    int16_t cid = *(int16_t*)taosArrayGet(reader->info.pFilterInputColIds, i);
    bool mapped = false;
    for (int32_t j = 0; j < sup->numOfCols; ++j) {
      if (cid == sup->colId[j]) mapped = true;
    }
    if (!mapped) return false;
  }
  return true;
}

static int32_t fileBlockShouldLoad(STsdbReader* pReader, SFileDataBlockInfo* pBlockInfo, STableBlockScanInfo* pScanInfo,
                                   TSDBKEY keyInBuf, bool* load, bool* probe,
                                   bool* independent) {
  int32_t              code = TSDB_CODE_SUCCESS;
  int32_t              lino = 0;
  SDataBlockToLoadInfo info = {0};

  TSDB_CHECK_NULL(load, code, lino, _end, TSDB_CODE_INVALID_PARA);

  *load = false;
  code = getBlockToLoadInfo(&info, pBlockInfo, pScanInfo, keyInBuf, pReader);
  TSDB_CHECK_CODE(code, lino, _end);

  *load = (info.overlapWithNeighborBlock || info.hasDupTs || info.partiallyRequired || info.overlapWithKeyInBuf ||
           info.moreThanCapcity || info.overlapWithDelInfo || info.overlapWithSttBlock);

  *independent = !info.overlapWithNeighborBlock && !info.hasDupTs &&
                 !info.overlapWithDelInfo && !info.overlapWithKeyInBuf &&
                 !info.overlapWithSttBlock;
  *probe = canProbeLastScanBlock(pReader, pBlockInfo, &info);
  if (*probe) *load = false;

  // log the reason why load the datablock for profile
  if (*load) {
    tsdbDebug("%p uid:%" PRIu64
              " need to load the datablock, overlapneighbor:%d, hasDup:%d, partiallyRequired:%d, "
              "overlapWithKey:%d, greaterThanBuf:%d, overlapWithDel:%d, overlapWithSttBlock:%d, %s",
              pReader, pBlockInfo->uid, info.overlapWithNeighborBlock, info.hasDupTs, info.partiallyRequired,
              info.overlapWithKeyInBuf, info.moreThanCapcity, info.overlapWithDelInfo, info.overlapWithSttBlock,
              pReader->idStr);
  }

_end:
  if (code != TSDB_CODE_SUCCESS) {
    tsdbError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

static int32_t isCleanFileDataBlock(STsdbReader* pReader, SFileDataBlockInfo* pBlockInfo,
                                    STableBlockScanInfo* pScanInfo, TSDBKEY keyInBuf, bool* res) {
  int32_t              code = TSDB_CODE_SUCCESS;
  int32_t              lino = 0;
  SDataBlockToLoadInfo info = {0};

  TSDB_CHECK_NULL(res, code, lino, _end, TSDB_CODE_INVALID_PARA);

  *res = false;
  code = getBlockToLoadInfo(&info, pBlockInfo, pScanInfo, keyInBuf, pReader);
  TSDB_CHECK_CODE(code, lino, _end);

  *res = !(info.overlapWithNeighborBlock || info.hasDupTs || info.overlapWithKeyInBuf || info.overlapWithDelInfo ||
           info.overlapWithSttBlock);

_end:
  if (code != TSDB_CODE_SUCCESS) {
    tsdbError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

static int32_t initRowMergeIfNeeded(STsdbReader* pReader, int64_t uid) {
  int32_t     code = TSDB_CODE_SUCCESS;
  int32_t     lino = 0;
  SRowMerger* pMerger = NULL;
  STSchema*   ps = NULL;

  TSDB_CHECK_NULL(pReader, code, lino, _end, TSDB_CODE_INVALID_PARA);

  pMerger = &pReader->status.merger;

  if (pMerger->pArray == NULL) {
    ps = getTableSchemaImpl(pReader, uid);
    TSDB_CHECK_NULL(ps, code, lino, _end, terrno);
  }

_end:
  if (code != TSDB_CODE_SUCCESS) {
    tsdbError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

static int32_t buildDataBlockFromBuf(STsdbReader* pReader, STableBlockScanInfo* pBlockScanInfo, int64_t endKey) {
  int32_t      code = TSDB_CODE_SUCCESS;
  int32_t      lino = 0;
  int64_t      st = 0;
  SSDataBlock* pBlock = NULL;

  TSDB_CHECK_NULL(pBlockScanInfo, code, lino, _end, TSDB_CODE_INVALID_PARA);

  if (!(pBlockScanInfo->iiter.hasVal || pBlockScanInfo->iter.hasVal)) {
    goto _end;
  }

  code = initRowMergeIfNeeded(pReader, pBlockScanInfo->uid);
  TSDB_CHECK_CODE(code, lino, _end);

  st = taosGetTimestampUs();
  pBlock = pReader->resBlockInfo.pResBlock;
  code = buildDataBlockFromBufImpl(pBlockScanInfo, endKey, pReader->resBlockInfo.capacity, pReader);
  TSDB_CHECK_CODE(code, lino, _end);

  double el = (taosGetTimestampUs() - st) / 1000.0;
  updateComposedBlockInfo(pReader, el, pBlockScanInfo);

  tsdbDebug("%p build data block from cache completed, elapsed time:%.2f ms, numOfRows:%" PRId64 ", brange:%" PRId64
            " - %" PRId64 ", uid:%" PRIu64 ",  %s",
            pReader, el, pBlock->info.rows, pBlock->info.window.skey, pBlock->info.window.ekey, pBlockScanInfo->uid,
            pReader->idStr);

  pReader->cost.buildmemBlock += el;
  pReader->cost.memBlocks++;

_end:
  if (code != TSDB_CODE_SUCCESS) {
    tsdbError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

static int32_t tryCopyDistinctRowFromFileBlock(STsdbReader* pReader, SBlockData* pBlockData, SRowKey* pKey,
                                               SFileBlockDumpInfo* pDumpInfo, bool* copied) {
  // opt version
  // 1. it is not a border point
  // 2. the direct next point is not an duplicated timestamp
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  bool    asc = false;

  TSDB_CHECK_NULL(pReader, code, lino, _end, TSDB_CODE_INVALID_PARA);
  TSDB_CHECK_NULL(pDumpInfo, code, lino, _end, TSDB_CODE_INVALID_PARA);
  TSDB_CHECK_NULL(copied, code, lino, _end, TSDB_CODE_INVALID_PARA);

  *copied = false;
  asc = (pReader->info.order == TSDB_ORDER_ASC);
  if ((pDumpInfo->rowIndex < pDumpInfo->totalRows - 1 && asc) || (pDumpInfo->rowIndex > 0 && (!asc))) {
    int32_t step = ASCENDING_TRAVERSE(pReader->info.order) ? 1 : -1;

    SRowKey nextRowKey;
    TSDB_CHECK_NULL(pBlockData, code, lino, _end, TSDB_CODE_INVALID_PARA);
    tColRowGetKey(pBlockData, pDumpInfo->rowIndex + step, &nextRowKey);

    if (pkCompEx(pKey, &nextRowKey) != 0) {  // merge is not needed
      code = doAppendRowFromFileBlock(pReader->resBlockInfo.pResBlock, pReader, pBlockData, pDumpInfo->rowIndex);
      TSDB_CHECK_CODE(code, lino, _end);
      pDumpInfo->rowIndex += step;
      *copied = true;
    }
  }

_end:
  if (code != TSDB_CODE_SUCCESS) {
    tsdbError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

static int32_t nextRowFromSttBlocks(SSttBlockReader* pSttBlockReader, STableBlockScanInfo* pScanInfo, int32_t pkSrcSlot,
                                    SVersionRange* pVerRange) {
  int32_t  code = TSDB_CODE_SUCCESS;
  int32_t  lino = 0;
  int32_t  order = 0;
  int32_t  step = 0;
  SRowKey* pNextProc = NULL;

  TSDB_CHECK_NULL(pSttBlockReader, code, lino, _end, TSDB_CODE_INVALID_PARA);
  TSDB_CHECK_NULL(pScanInfo, code, lino, _end, TSDB_CODE_INVALID_PARA);

  order = pSttBlockReader->order;
  step = ASCENDING_TRAVERSE(order) ? 1 : -1;
  pNextProc = &pScanInfo->sttKeyInfo.nextProcKey;

  while (1) {
    bool hasVal = false;
    code = tMergeTreeNext(&pSttBlockReader->mergeTree, &hasVal);
    if (code) {
      tsdbError("failed to iter the next row in stt-file merge tree, code:%s, %s", tstrerror(code),
                pSttBlockReader->mergeTree.idStr);
      TSDB_CHECK_CODE(code, lino, _end);
    }

    if (!hasVal) {  // the next value will be the accessed key in stt
      pScanInfo->sttKeyInfo.status = STT_FILE_NO_DATA;

      // next file, the timestamps in the next file must be greater than those in current
      pNextProc->ts += step;
      if (pSttBlockReader->numOfPks > 0) {
        if (IS_SCALAR_PRIMARY_KEY_TYPE(pNextProc->pks[0].type)) {
          VALUE_SET_TRIVIAL_DATUM(pNextProc->pks, INT64_MAX);
        } else {
          memset(pNextProc->pks[0].pData, 0, pNextProc->pks[0].nData);
        }
      }
      goto _end;
    }

    TSDBROW*           pRow = tMergeTreeGetRow(&pSttBlockReader->mergeTree);
    int64_t            key = pRow->pBlockData->aTSKEY[pRow->iRow];
    int64_t            ver = pRow->pBlockData->aVersion[pRow->iRow];
    const STimeWindow* pEffWin = pScanInfo->hasTableRange ? &pScanInfo->window : &pSttBlockReader->window;
    if (outOfTimeWindow(key, pEffWin)) {
      if ((step > 0 && key > pEffWin->ekey) || (step < 0 && key < pEffWin->skey)) {
        pScanInfo->sttKeyInfo.status = STT_FILE_NO_DATA;
        goto _end;
      }
      continue;
    }

    if (pSttBlockReader->numOfPks == 0) {
      pSttBlockReader->currentKey.ts = key;
    } else {
      tColRowGetKeyDeepCopy(pRow->pBlockData, pRow->iRow, pkSrcSlot, &pSttBlockReader->currentKey,
                             pSttBlockReader->pkBytes);
    }

    tColRowGetKeyDeepCopy(pRow->pBlockData, pRow->iRow, pkSrcSlot, pNextProc, pSttBlockReader->pkBytes);

    if (pScanInfo->delSkyline != NULL && TARRAY_SIZE(pScanInfo->delSkyline) > 0) {
      bool dropped = false;
      code = hasBeenDropped(pScanInfo->delSkyline, &pScanInfo->sttBlockDelIndex, key, ver, order, pVerRange,
                            pSttBlockReader->numOfPks > 0, &dropped);
      TSDB_CHECK_CODE(code, lino, _end);
      if (!dropped) {
        pScanInfo->sttKeyInfo.status = STT_FILE_HAS_DATA;
        goto _end;
      }
    } else {
      pScanInfo->sttKeyInfo.status = STT_FILE_HAS_DATA;
      goto _end;
    }
  }

_end:
  if (code != TSDB_CODE_SUCCESS) {
    tsdbError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

static void doPinSttBlock(SSttBlockReader* pSttBlockReader) { tMergeTreePinSttBlock(&pSttBlockReader->mergeTree); }

static void doUnpinSttBlock(SSttBlockReader* pSttBlockReader) { tMergeTreeUnpinSttBlock(&pSttBlockReader->mergeTree); }

static int32_t tryCopyDistinctRowFromSttBlock(TSDBROW* fRow, SSttBlockReader* pSttBlockReader,
                                              STableBlockScanInfo* pScanInfo, SRowKey* pSttKey, STsdbReader* pReader,
                                              bool* copied) {
  int32_t  code = TSDB_CODE_SUCCESS;
  int32_t  lino = 0;
  SRowKey* pNext = NULL;

  TSDB_CHECK_NULL(pSttBlockReader, code, lino, _end, TSDB_CODE_INVALID_PARA);
  TSDB_CHECK_NULL(pReader, code, lino, _end, TSDB_CODE_INVALID_PARA);
  TSDB_CHECK_NULL(copied, code, lino, _end, TSDB_CODE_INVALID_PARA);

  *copied = false;

  // avoid the fetch next row replace the referenced stt block in buffer
  doPinSttBlock(pSttBlockReader);
  code = nextRowFromSttBlocks(pSttBlockReader, pScanInfo, pReader->suppInfo.pkSrcSlot, &pReader->info.verRange);
  doUnpinSttBlock(pSttBlockReader);
  TSDB_CHECK_CODE(code, lino, _end);

  if (hasDataInSttBlock(pScanInfo)) {
    pNext = getCurrentKeyInSttBlock(pSttBlockReader);
    if (pkCompEx(pSttKey, pNext) != 0) {
      code = doAppendRowFromFileBlock(pReader->resBlockInfo.pResBlock, pReader, fRow->pBlockData, fRow->iRow);
      *copied = (code == TSDB_CODE_SUCCESS);
      TSDB_CHECK_CODE(code, lino, _end);
    }
  } else {
    code = doAppendRowFromFileBlock(pReader->resBlockInfo.pResBlock, pReader, fRow->pBlockData, fRow->iRow);
    *copied = (code == TSDB_CODE_SUCCESS);
    TSDB_CHECK_CODE(code, lino, _end);
  }

_end:
  if (code != TSDB_CODE_SUCCESS) {
    tsdbError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

static FORCE_INLINE STSchema* doGetSchemaForTSRow(int32_t sversion, STsdbReader* pReader, uint64_t uid) {
  int32_t   code = TSDB_CODE_SUCCESS;
  int32_t   lino = 0;
  STSchema* ps = NULL;
  void**    p = NULL;
  const char* stage = "latest-schema";

  TSDB_CHECK_NULL(pReader, code, lino, _end, TSDB_CODE_INVALID_PARA);

  // always set the newest schema version in pReader->info.pSchema
  if (pReader->info.pSchema == NULL) {
    ps = getTableSchemaImpl(pReader, uid);
    TSDB_CHECK_NULL(ps, code, lino, _end, terrno);
  }

  if (pReader->info.pSchema && sversion == pReader->info.pSchema->version) {
    ps = pReader->info.pSchema;
    goto _end;
  }

  p = tSimpleHashGet(pReader->pSchemaMap, &sversion, sizeof(sversion));
  if (p != NULL) {
    ps = *(STSchema**)p;
    goto _end;
  }

  stage = "requested-schema";
  code = metaGetTbTSchemaEx(pReader->pTsdb->pVnode->pMeta, pReader->info.suid, uid, sversion, &ps);
  TSDB_CHECK_CODE(code, lino, _end);

  stage = "schema-cache-insert";
  code = tSimpleHashPut(pReader->pSchemaMap, &sversion, sizeof(sversion), &ps, POINTER_BYTES);
  TSDB_CHECK_CODE(code, lino, _end);

_end:
  if (code != TSDB_CODE_SUCCESS) {
    // Replace the existing error rather than logging on the per-row fast path.
    // readerSver is the reader's cached latest schema, not a fresh meta lookup.
    if (pReader != NULL && pReader->pTsdb != NULL && pReader->pTsdb->pVnode != NULL) {
      tsdbError("vgId:%d, schema resolution failed, stage:%s, suid:%" PRIu64
                ", uid:%" PRIu64 ", rowSver:%d, readerSver:%d, schemaCacheSize:%d"
                ", queryVer:[%" PRId64 ",%" PRId64 "], code:0x%x(%s), %s",
                TD_VID(pReader->pTsdb->pVnode), stage, pReader->info.suid, uid,
                sversion, pReader->info.pSchema ? pReader->info.pSchema->version : -1,
                pReader->pSchemaMap ? tSimpleHashGetSize(pReader->pSchemaMap) : 0,
                pReader->info.verRange.minVer, pReader->info.verRange.maxVer,
                code, tstrerror(code), pReader->idStr ? pReader->idStr : "QID:0x0");
    } else {
      tsdbError("schema resolution failed, reader context is unavailable, uid:%" PRIu64
                ", rowSver:%d, code:0x%x(%s)", uid, sversion, code, tstrerror(code));
    }
    terrno = code;
    return NULL;
  }
  return ps;
}

// deep copy the primary key, to avoid ref invalid buffer if the primary key is varchar or something.
static int32_t primaryKeyDup(SRowKey* pKey) {
  if (pKey->numOfPKs > 0) {
    if (!IS_SCALAR_PRIMARY_KEY_TYPE(pKey->pks[0].type)) {
      void* p = taosMemoryMalloc(pKey->pks[0].nData);
      if (p == NULL)  {
        tsdbError("%s failed at %s:%d since %s", __func__, __FILE__, __LINE__, tstrerror(terrno));
        // memory allocation failed, set pData to NULL to avoid freeing original buffer
        pKey->pks[0].pData = NULL;
        return terrno;
      }

      TAOS_MEMCPY(p, pKey->pks[0].pData, pKey->pks[0].nData);
      pKey->pks[0].pData = p;
    }
  }

  return 0;
}

static int32_t doMergeBufAndFileRows(STsdbReader* pReader, STableBlockScanInfo* pBlockScanInfo, TSDBROW* pRow,
                                     SIterInfo* pIter, SSttBlockReader* pSttBlockReader) {
  int32_t             code = TSDB_CODE_SUCCESS;
  int32_t             lino = 0;
  SRowMerger*         pMerger = NULL;
  SRow*               pTSRow = NULL;
  SBlockData*         pBlockData = NULL;
  SFileBlockDumpInfo* pDumpInfo = NULL;
  SRowKey*            pSttKey = NULL;
  int32_t             pkSrcSlot = 0;
  SRowKey             k = {0};
  STSchema*           pSchema = NULL;

  TSDB_CHECK_NULL(pReader, code, lino, _end, TSDB_CODE_INVALID_PARA);
  TSDB_CHECK_NULL(pBlockScanInfo, code, lino, _end, TSDB_CODE_INVALID_PARA);
  TSDB_CHECK_NULL(pRow, code, lino, _end, TSDB_CODE_INVALID_PARA);

  pMerger = &pReader->status.merger;
  pMerger->arg = pReader->pTsdb->pVnode->pBse;

  pBlockData = &pReader->status.fileBlockData;
  pDumpInfo = &pReader->status.fBlockDumpInfo;
  pkSrcSlot = pReader->suppInfo.pkSrcSlot;

  if (hasDataInSttBlock(pBlockScanInfo) && (!pBlockScanInfo->cleanSttBlocks)) {
    pSttKey = getCurrentKeyInSttBlock(pSttBlockReader);
  }

  tRowGetKeyEx(pRow, &k);

  if (pRow->type == TSDBROW_ROW_FMT) {
    pSchema = doGetSchemaForTSRow(TSDBROW_SVERSION(pRow), pReader, pBlockScanInfo->uid);
    TSDB_CHECK_NULL(pSchema, code, lino, _end, terrno);
  }

  SRowKey* pfKey = &(SRowKey){0};
  if (hasDataInFileBlock(pBlockData, pDumpInfo)) {
    tColRowGetKey(pBlockData, pDumpInfo->rowIndex, pfKey);
    code = primaryKeyDup(pfKey);
    TSDB_CHECK_CODE(code, lino, _end);
  } else {
    pfKey = NULL;
  }

  TSDBROW fRow = tsdbRowFromBlockData(pBlockData, pDumpInfo->rowIndex);

  // merge is not initialized yet, due to the fact that the pReader->info.pSchema is not initialized
  code = initRowMergeIfNeeded(pReader, pBlockScanInfo->uid);
  TSDB_CHECK_CODE(code, lino, _end);

  SRowKey minKey = k;
  if (pReader->info.order == TSDB_ORDER_ASC) {
    if (pfKey != NULL && pkCompEx(pfKey, &minKey) < 0) {
      minKey = *pfKey;
    }

    if (pSttKey != NULL && pkCompEx(pSttKey, &minKey) < 0) {
      minKey = *pSttKey;
    }
  } else {
    if (pfKey != NULL && pkCompEx(pfKey, &minKey) > 0) {
      minKey = *pfKey;
    }

    if (pSttKey != NULL && pkCompEx(pSttKey, &minKey) > 0) {
      minKey = *pSttKey;
    }
  }

  // copy the last key before the time of stt reader loading the next stt block, in which the underlying data block may
  // be changed, resulting in the corresponding changing of the value of sttRowKey
  tRowKeyAssign(&pBlockScanInfo->lastProcKey, &minKey);

  // file block ---> stt block -----> mem
  if (pkCompEx(&pBlockScanInfo->lastProcKey, pfKey) == 0) {
    code = tsdbRowMergerAdd(pMerger, &fRow, NULL);
    TSDB_CHECK_CODE(code, lino, _end);

    code = doMergeRowsInFileBlocks(pBlockData, pBlockScanInfo, pfKey, pReader);
    TSDB_CHECK_CODE(code, lino, _end);
  }

  if (pkCompEx(&pBlockScanInfo->lastProcKey, pSttKey) == 0) {
    TSDBROW* fRow1 = tMergeTreeGetRow(&pSttBlockReader->mergeTree);
    code = tsdbRowMergerAdd(pMerger, fRow1, NULL);
    TSDB_CHECK_CODE(code, lino, _end);
    code = doMergeRowsInSttBlock(pSttBlockReader, pBlockScanInfo, pMerger, pkSrcSlot, &pReader->info.verRange,
                                 pReader->idStr);
    TSDB_CHECK_CODE(code, lino, _end);
  }

  if (pkCompEx(&pBlockScanInfo->lastProcKey, &k) == 0) {
    code = tsdbRowMergerAdd(pMerger, pRow, pSchema);
    TSDB_CHECK_CODE(code, lino, _end);

    code = doMergeRowsInBuf(pIter, pBlockScanInfo->uid, &k, pBlockScanInfo->delSkyline, pReader);
    TSDB_CHECK_CODE(code, lino, _end);
  }

  code = tsdbRowMergerGetRow(pMerger, &pTSRow);
  TSDB_CHECK_CODE(code, lino, _end);

  code = doAppendRowFromTSRow(pReader->resBlockInfo.pResBlock, pReader, pTSRow, pBlockScanInfo);

  taosMemoryFreeClear(pTSRow);
  tsdbRowMergerClear(pMerger);
  TSDB_CHECK_CODE(code, lino, _end);

_end:
  clearRowKey(pfKey);
  if (code != TSDB_CODE_SUCCESS) {
    tsdbError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

static int32_t mergeFileBlockAndSttBlock(STsdbReader* pReader, SSttBlockReader* pSttBlockReader, SRowKey* pKey,
                                         STableBlockScanInfo* pBlockScanInfo, SBlockData* pBlockData) {
  int32_t             code = TSDB_CODE_SUCCESS;
  int32_t             lino = 0;
  SFileBlockDumpInfo* pDumpInfo = NULL;
  SRowMerger*         pMerger = NULL;
  SRow*               pTSRow = NULL;
  int32_t             pkSrcSlot = 0;

  TSDB_CHECK_NULL(pReader, code, lino, _end, TSDB_CODE_INVALID_PARA);
  TSDB_CHECK_NULL(pBlockScanInfo, code, lino, _end, TSDB_CODE_INVALID_PARA);
  TSDB_CHECK_NULL(pBlockData, code, lino, _end, TSDB_CODE_INVALID_PARA);

  pDumpInfo = &pReader->status.fBlockDumpInfo;
  pMerger = &pReader->status.merger;
  pMerger->arg = pReader->pTsdb->pVnode->pBse;

  pkSrcSlot = pReader->suppInfo.pkSrcSlot;

  // merge is not initialized yet, due to the fact that the pReader->info.pSchema is not initialized
  code = initRowMergeIfNeeded(pReader, pBlockScanInfo->uid);
  TSDB_CHECK_CODE(code, lino, _end);

  bool dataInDataFile = hasDataInFileBlock(pBlockData, pDumpInfo);
  bool dataInSttFile = hasDataInSttBlock(pBlockScanInfo);

  if (dataInDataFile && (!dataInSttFile)) {
    // no stt file block available, only data block exists
    code = mergeRowsInFileBlocks(pBlockData, pBlockScanInfo, pKey, pReader);
    TSDB_CHECK_CODE(code, lino, _end);
  } else if ((!dataInDataFile) && dataInSttFile) {
    // no data in data file exists
    code = mergeRowsInSttBlocks(pSttBlockReader, pBlockScanInfo, pReader);
    TSDB_CHECK_CODE(code, lino, _end);
  } else if (pBlockScanInfo->cleanSttBlocks && pReader->info.execMode == READER_EXEC_ROWS) {
    // opt model for count data in stt file, which is not overlap with data blocks in files.
    code = mergeRowsInFileBlocks(pBlockData, pBlockScanInfo, pKey, pReader);
    TSDB_CHECK_CODE(code, lino, _end);
  } else {
    TSDB_CHECK_NULL(pKey, code, lino, _end, TSDB_CODE_INVALID_PARA);
    // row in both stt file blocks and data file blocks
    TSDBROW  fRow = tsdbRowFromBlockData(pBlockData, pDumpInfo->rowIndex);
    SRowKey* pSttKey = getCurrentKeyInSttBlock(pSttBlockReader);

    int32_t ret = pkCompEx(pKey, pSttKey);

    if (ASCENDING_TRAVERSE(pReader->info.order)) {
      if (ret < 0) {  // asc
        code = mergeRowsInFileBlocks(pBlockData, pBlockScanInfo, pKey, pReader);
        TSDB_CHECK_CODE(code, lino, _end);
      } else if (ret > 0) {
        code = mergeRowsInSttBlocks(pSttBlockReader, pBlockScanInfo, pReader);
        TSDB_CHECK_CODE(code, lino, _end);
      }
    } else {  // desc
      if (ret > 0) {
        code = mergeRowsInFileBlocks(pBlockData, pBlockScanInfo, pKey, pReader);
        TSDB_CHECK_CODE(code, lino, _end);
      } else if (ret < 0) {
        code = mergeRowsInSttBlocks(pSttBlockReader, pBlockScanInfo, pReader);
        TSDB_CHECK_CODE(code, lino, _end);
      }
    }
    if (ret != 0) {
      goto _end;
    }

    // pKey == pSttKey
    tRowKeyAssign(&pBlockScanInfo->lastProcKey, pKey);

    // the following for key == sttKey->key.ts
    // file block ------> stt  block

    code = tsdbRowMergerAdd(pMerger, &fRow, NULL);
    TSDB_CHECK_CODE(code, lino, _end);

    code = doMergeRowsInFileBlocks(pBlockData, pBlockScanInfo, pKey, pReader);
    TSDB_CHECK_CODE(code, lino, _end);

    TSDBROW* pRow1 = tMergeTreeGetRow(&pSttBlockReader->mergeTree);
    code = tsdbRowMergerAdd(pMerger, pRow1, NULL);
    TSDB_CHECK_CODE(code, lino, _end);

    // pSttKey will be changed when sttBlockReader iterates to the next row, so use pKey instead.
    code = doMergeRowsInSttBlock(pSttBlockReader, pBlockScanInfo, pMerger, pkSrcSlot, &pReader->info.verRange,
                                 pReader->idStr);
    TSDB_CHECK_CODE(code, lino, _end);

    code = tsdbRowMergerGetRow(pMerger, &pTSRow);
    TSDB_CHECK_CODE(code, lino, _end);

    code = doAppendRowFromTSRow(pReader->resBlockInfo.pResBlock, pReader, pTSRow, pBlockScanInfo);

    taosMemoryFreeClear(pTSRow);
    tsdbRowMergerClear(pMerger);
    TSDB_CHECK_CODE(code, lino, _end);
  }

_end:
  if (code != TSDB_CODE_SUCCESS) {
    tsdbError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

static int32_t doMergeMultiLevelRows(STsdbReader* pReader, STableBlockScanInfo* pBlockScanInfo, SBlockData* pBlockData,
                                     SSttBlockReader* pSttBlockReader) {
  int32_t             code = TSDB_CODE_SUCCESS;
  int32_t             lino = 0;
  SRowMerger*         pMerger = NULL;
  SRow*               pTSRow = NULL;
  SFileBlockDumpInfo* pDumpInfo = NULL;
  SArray*             pDelList = NULL;
  int32_t             pkSrcSlot = 0;
  TSDBROW*            pRow = NULL;
  TSDBROW*            piRow = NULL;
  SRowKey*            pSttKey = NULL;

  TSDB_CHECK_NULL(pReader, code, lino, _end, TSDB_CODE_INVALID_PARA);
  TSDB_CHECK_NULL(pBlockScanInfo, code, lino, _end, TSDB_CODE_INVALID_PARA);
  TSDB_CHECK_NULL(pBlockData, code, lino, _end, TSDB_CODE_INVALID_PARA);

  pMerger = &pReader->status.merger;
  pDumpInfo = &pReader->status.fBlockDumpInfo;
  pDelList = pBlockScanInfo->delSkyline;
  pkSrcSlot = pReader->suppInfo.pkSrcSlot;

  code = getValidMemRow(&pBlockScanInfo->iter, pDelList, pReader, &pRow);
  TSDB_CHECK_CODE(code, lino, _end);
  code = getValidMemRow(&pBlockScanInfo->iiter, pDelList, pReader, &piRow);
  TSDB_CHECK_CODE(code, lino, _end);

  if (hasDataInSttBlock(pBlockScanInfo) && (!pBlockScanInfo->cleanSttBlocks)) {
    pSttKey = getCurrentKeyInSttBlock(pSttBlockReader);
  }

  SRowKey* pfKey = &(SRowKey){0};
  if (hasDataInFileBlock(pBlockData, pDumpInfo)) {
    tColRowGetKey(pBlockData, pDumpInfo->rowIndex, pfKey);
  } else {
    pfKey = NULL;
  }

  SRowKey k = {0}, ik = {0};
  tRowGetKeyEx(pRow, &k);
  tRowGetKeyEx(piRow, &ik);

  STSchema* pSchema = NULL;
  if (pRow->type == TSDBROW_ROW_FMT) {
    pSchema = doGetSchemaForTSRow(TSDBROW_SVERSION(pRow), pReader, pBlockScanInfo->uid);
    TSDB_CHECK_NULL(pSchema, code, lino, _end, terrno);
  }

  STSchema* piSchema = NULL;
  if (piRow->type == TSDBROW_ROW_FMT) {
    piSchema = doGetSchemaForTSRow(TSDBROW_SVERSION(piRow), pReader, pBlockScanInfo->uid);
    TSDB_CHECK_NULL(piSchema, code, lino, _end, terrno);
  }

  // merge is not initialized yet, due to the fact that the pReader->info.pSchema is not initialized
  code = initRowMergeIfNeeded(pReader, pBlockScanInfo->uid);
  TSDB_CHECK_CODE(code, lino, _end);

  SRowKey minKey = k;
  if (ASCENDING_TRAVERSE(pReader->info.order)) {
    if (pkCompEx(&ik, &minKey) < 0) {  // minKey > ik.key.ts) {
      minKey = ik;
    }

    if ((pfKey != NULL) && (pkCompEx(pfKey, &minKey) < 0)) {
      minKey = *pfKey;
    }

    if ((pSttKey != NULL) && (pkCompEx(pSttKey, &minKey) < 0)) {
      minKey = *pSttKey;
    }
  } else {
    if (pkCompEx(&ik, &minKey) > 0) {
      minKey = ik;
    }

    if ((pfKey != NULL) && (pkCompEx(pfKey, &minKey) > 0)) {
      minKey = *pfKey;
    }

    if ((pSttKey != NULL) && (pkCompEx(pSttKey, &minKey) > 0)) {
      minKey = *pSttKey;
    }
  }

  tRowKeyAssign(&pBlockScanInfo->lastProcKey, &minKey);

  // file block -----> stt block -----> imem -----> mem
  if (pkCompEx(&pBlockScanInfo->lastProcKey, pfKey) == 0) {
    TSDBROW fRow = tsdbRowFromBlockData(pBlockData, pDumpInfo->rowIndex);
    code = tsdbRowMergerAdd(pMerger, &fRow, NULL);
    TSDB_CHECK_CODE(code, lino, _end);

    code = doMergeRowsInFileBlocks(pBlockData, pBlockScanInfo, pfKey, pReader);
    TSDB_CHECK_CODE(code, lino, _end);
  }

  if (pkCompEx(&pBlockScanInfo->lastProcKey, pSttKey) == 0) {
    TSDBROW* pRow1 = tMergeTreeGetRow(&pSttBlockReader->mergeTree);
    code = tsdbRowMergerAdd(pMerger, pRow1, NULL);
    TSDB_CHECK_CODE(code, lino, _end);

    code = doMergeRowsInSttBlock(pSttBlockReader, pBlockScanInfo, pMerger, pkSrcSlot, &pReader->info.verRange,
                                 pReader->idStr);
    TSDB_CHECK_CODE(code, lino, _end);
  }

  if (pkCompEx(&pBlockScanInfo->lastProcKey, &ik) == 0) {
    code = tsdbRowMergerAdd(pMerger, piRow, piSchema);
    TSDB_CHECK_CODE(code, lino, _end);

    code = doMergeRowsInBuf(&pBlockScanInfo->iiter, pBlockScanInfo->uid, &ik, pBlockScanInfo->delSkyline, pReader);
    TSDB_CHECK_CODE(code, lino, _end);
  }

  if (pkCompEx(&pBlockScanInfo->lastProcKey, &k) == 0) {
    code = tsdbRowMergerAdd(pMerger, pRow, pSchema);
    TSDB_CHECK_CODE(code, lino, _end);

    code = doMergeRowsInBuf(&pBlockScanInfo->iter, pBlockScanInfo->uid, &k, pBlockScanInfo->delSkyline, pReader);
    TSDB_CHECK_CODE(code, lino, _end);
  }

  code = tsdbRowMergerGetRow(pMerger, &pTSRow);
  TSDB_CHECK_CODE(code, lino, _end);

  code = doAppendRowFromTSRow(pReader->resBlockInfo.pResBlock, pReader, pTSRow, pBlockScanInfo);

  taosMemoryFreeClear(pTSRow);
  tsdbRowMergerClear(pMerger);
  TSDB_CHECK_CODE(code, lino, _end);

_end:
  if (code != TSDB_CODE_SUCCESS) {
    tsdbError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

int32_t doInitMemDataIter(STsdbReader* pReader, STbData** pData, STableBlockScanInfo* pBlockScanInfo, STsdbRowKey* pKey,
                          SMemTable* pMem, SIterInfo* pIter, const char* type) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  int32_t backward = false;

  TSDB_CHECK_NULL(pReader, code, lino, _end, TSDB_CODE_INVALID_PARA);
  TSDB_CHECK_NULL(pBlockScanInfo, code, lino, _end, TSDB_CODE_INVALID_PARA);
  TSDB_CHECK_NULL(pIter, code, lino, _end, TSDB_CODE_INVALID_PARA);
  TSDB_CHECK_NULL(type, code, lino, _end, TSDB_CODE_INVALID_PARA);

  backward = (!ASCENDING_TRAVERSE(pReader->info.order));
  pIter->hasVal = false;

  if (pMem != NULL) {
    TSDB_CHECK_NULL(pData, code, lino, _end, TSDB_CODE_INVALID_PARA);
    *pData = tsdbGetTbDataFromMemTable(pMem, pReader->info.suid, pBlockScanInfo->uid);

    if ((*pData) != NULL) {
      code = tsdbTbDataIterCreate((*pData), pKey, backward, &pIter->iter);
      if (code == TSDB_CODE_SUCCESS) {
        pIter->hasVal = (tsdbTbDataIterGet(pIter->iter) != NULL);

        tsdbDebug("%p uid:%" PRIu64 ", check data in %s from skey:%" PRId64 ", order:%d, ts range in buf:%" PRId64
                  "-%" PRId64 " %s",
                  pReader, pBlockScanInfo->uid, type, pKey->key.ts, pReader->info.order, (*pData)->minKey,
                  (*pData)->maxKey, pReader->idStr);
      } else {
        tsdbError("%p uid:%" PRIu64 ", failed to create iterator for %s, code:%s, %s", pReader, pBlockScanInfo->uid,
                  type, tstrerror(code), pReader->idStr);
        TSDB_CHECK_CODE(code, lino, _end);
      }
    }
  } else {
    tsdbDebug("%p uid:%" PRIu64 ", no data in %s, %s", pReader, pBlockScanInfo->uid, type, pReader->idStr);
  }

_end:
  if (code != TSDB_CODE_SUCCESS) {
    tsdbError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

static int32_t doForwardDataIter(SRowKey* pKey, SIterInfo* pIter, STableBlockScanInfo* pBlockScanInfo,
                                 STsdbReader* pReader) {
  int32_t  code = TSDB_CODE_SUCCESS;
  int32_t  lino = 0;
  SRowKey  rowKey = {0};
  TSDBROW* pRow = NULL;

  while (1) {
    code = getValidMemRow(pIter, pBlockScanInfo->delSkyline, pReader, &pRow);
    TSDB_CHECK_CODE(code, lino, _end);
    if (!pIter->hasVal) {
      break;
    }

    tRowGetKeyEx(pRow, &rowKey);
    int32_t ret = pkCompEx(pKey, &rowKey);
    if (ret == 0) {
      pIter->hasVal = tsdbTbDataIterNext(pIter->iter);
    } else {
      break;
    }
  }

_end:
  if (code != TSDB_CODE_SUCCESS) {
    tsdbError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

// handle the open interval issue. Find the first row key that is greater than the given one.
static int32_t forwardDataIter(SRowKey* pKey, STableBlockScanInfo* pBlockScanInfo, STsdbReader* pReader) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;

  TSDB_CHECK_NULL(pKey, code, lino, _end, TSDB_CODE_INVALID_PARA);
  TSDB_CHECK_NULL(pBlockScanInfo, code, lino, _end, TSDB_CODE_INVALID_PARA);

  code = doForwardDataIter(pKey, &pBlockScanInfo->iter, pBlockScanInfo, pReader);
  TSDB_CHECK_CODE(code, lino, _end);
  code = doForwardDataIter(pKey, &pBlockScanInfo->iiter, pBlockScanInfo, pReader);
  TSDB_CHECK_CODE(code, lino, _end);

_end:
  if (code != TSDB_CODE_SUCCESS) {
    tsdbError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

static int32_t initMemDataIterator(STableBlockScanInfo* pBlockScanInfo, STsdbReader* pReader) {
  int32_t        code = TSDB_CODE_SUCCESS;
  int32_t        lino = 0;
  STbData*       d = NULL;
  STbData*       di = NULL;
  bool           asc = false;
  bool           forward = true;
  STsdbReadSnap* pSnap = NULL;
  const STimeWindow* pWindow = NULL;
  STsdbRowKey    startKey;

  TSDB_CHECK_NULL(pBlockScanInfo, code, lino, _end, TSDB_CODE_INVALID_PARA);
  TSDB_CHECK_NULL(pReader, code, lino, _end, TSDB_CODE_INVALID_PARA);

  asc = ASCENDING_TRAVERSE(pReader->info.order);
  pSnap = pReader->pReadSnap;
  pWindow = tableScanWindow(pReader, pBlockScanInfo);
  pBlockScanInfo->iter.window = *pWindow;
  pBlockScanInfo->iiter.window = *pWindow;

  if (pBlockScanInfo->iterInit) {
    goto _end;
  }

  startKey.key = pBlockScanInfo->lastProcKey;
  startKey.version = asc ? pReader->info.verRange.minVer : pReader->info.verRange.maxVer;
  if ((asc && (startKey.key.ts < pWindow->skey)) || ((!asc) && startKey.key.ts > pWindow->ekey)) {
    startKey.key.ts = asc ? pWindow->skey : pWindow->ekey;
    forward = false;
  }

  code = doInitMemDataIter(pReader, &d, pBlockScanInfo, &startKey, pSnap->pMem, &pBlockScanInfo->iter, "mem");
  TSDB_CHECK_CODE(code, lino, _end);

  code = doInitMemDataIter(pReader, &di, pBlockScanInfo, &startKey, pSnap->pIMem, &pBlockScanInfo->iiter, "imem");
  TSDB_CHECK_CODE(code, lino, _end);

  code = loadMemTombData(&pBlockScanInfo->pMemDelData, d, di, pReader->info.verRange.maxVer);
  TSDB_CHECK_CODE(code, lino, _end);
  if (taosArrayGetSize(pBlockScanInfo->pMemDelData) > 0) {
    pReader->status.hasDelData = true;
  }

  if (forward) {
    code = forwardDataIter(&startKey.key, pBlockScanInfo, pReader);
    TSDB_CHECK_CODE(code, lino, _end);
  }

  pBlockScanInfo->iterInit = true;

_end:
  if (code != TSDB_CODE_SUCCESS) {
    tsdbError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

static int32_t isValidFileBlockRow(SBlockData* pBlockData, int32_t rowIndex, STableBlockScanInfo* pBlockScanInfo,
                                   bool asc, STsdbReaderInfo* pInfo, STsdbReader* pReader, bool* valid) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;

  TSDB_CHECK_NULL(pBlockData, code, lino, _end, TSDB_CODE_INVALID_PARA);
  TSDB_CHECK_NULL(valid, code, lino, _end, TSDB_CODE_INVALID_PARA);

  *valid = false;
  // it is an multi-table data block
  if (pBlockData->aUid != NULL) {
    uint64_t uid = pBlockData->aUid[rowIndex];
    if (uid != pBlockScanInfo->uid) {  // move to next row
      *valid = false;
      goto _end;
    }
  }

  TSDB_CHECK_NULL(pInfo, code, lino, _end, TSDB_CODE_INVALID_PARA);
  // check for version and time range
  int64_t ver = pBlockData->aVersion[rowIndex];
  if (ver > pInfo->verRange.maxVer || ver < pInfo->verRange.minVer) {
    *valid = false;
    goto _end;
  }

  int64_t ts = pBlockData->aTSKEY[rowIndex];
  if (outOfTimeWindow(ts, tableScanWindow(pReader, pBlockScanInfo))) {
    *valid = false;
    goto _end;
  }

  TSDB_CHECK_NULL(pBlockScanInfo, code, lino, _end, TSDB_CODE_INVALID_PARA);
  if ((asc && (ts < pBlockScanInfo->lastProcKey.ts)) || ((!asc) && (ts > pBlockScanInfo->lastProcKey.ts))) {
    *valid = false;
    goto _end;
  }

  if (ts == pBlockScanInfo->lastProcKey.ts) {  // todo opt perf
    SRowKey nextRowKey;                        // lazy eval
    tColRowGetKey(pBlockData, rowIndex, &nextRowKey);
    if (pkCompEx(&pBlockScanInfo->lastProcKey, &nextRowKey) == 0) {
      *valid = false;
      goto _end;
    }
  }

  if (pBlockScanInfo->delSkyline != NULL && TARRAY_SIZE(pBlockScanInfo->delSkyline) > 0) {
    bool dropped = false;
    code = hasBeenDropped(pBlockScanInfo->delSkyline, &pBlockScanInfo->fileDelIndex, ts, ver, pInfo->order,
                          &pInfo->verRange, pReader->suppInfo.numOfPks > 0, &dropped);
    TSDB_CHECK_CODE(code, lino, _end);
    if (dropped) {
      *valid = false;
      goto _end;
    }
  }

  *valid = true;

_end:
  if (code != TSDB_CODE_SUCCESS) {
    tsdbError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

static bool snapshotMemEmpty(STsdbReader* pReader);

/*
 * Mark the in-memory merge state empty without allocating/forwarding skip-list
 * iterators. Safe only when the snapshot itself has no in-memory rows or
 * deletes; the file/STT paths then check iter.hasVal (false) and skip the
 * buffer merge, exactly as an initialized empty iterator would.
 */
static void initEmptyMemScanState(STableBlockScanInfo* pScanInfo, STsdbReader* pReader) {
  const STimeWindow* pWindow = tableScanWindow(pReader, pScanInfo);
  pScanInfo->iter.window = *pWindow;
  pScanInfo->iiter.window = *pWindow;
  pScanInfo->iter.hasVal = false;
  pScanInfo->iiter.hasVal = false;
  pScanInfo->iterInit = true;
}

static void initSttBlockReader(SSttBlockReader* pSttBlockReader, STableBlockScanInfo* pScanInfo, STsdbReader* pReader) {
  int32_t              code = TSDB_CODE_SUCCESS;
  int32_t              lino = 0;
  int32_t              order = 0;
  bool                 asc = false;
  int64_t              st = 0;
  SSttDataInfoForTable info = (SSttDataInfoForTable){0};

  TSDB_CHECK_NULL(pSttBlockReader, code, lino, _end, TSDB_CODE_INVALID_PARA);
  TSDB_CHECK_NULL(pScanInfo, code, lino, _end, TSDB_CODE_INVALID_PARA);
  TSDB_CHECK_NULL(pReader, code, lino, _end, TSDB_CODE_INVALID_PARA);

  order = pReader->info.order;
  asc = ASCENDING_TRAVERSE(order);

  pReader->cost.sttInitCalls += 1;

  /*
   * A table whose fileset holds only STT files has no file block record, so
   * loadFileBlockBrinInfo never marks it dirty. It still owns per-fileset STT state
   * (cleanSttBlocks/sttBlockReturned/sttRange/filesetWindow) set up below; register it here so
   * the next fileset transition resets that state. Without this a ROWS-mode reader (COUNT(*))
   * carries "STT blocks already returned" into the next fileset and skips its STT data.
   */
  code = markTableDirtyForNextFileset(pReader, pScanInfo);
  TSDB_CHECK_CODE(code, lino, _end);

  // the stt block reader has been initialized for this table.
  if (pSttBlockReader->uid == pScanInfo->uid) {
    goto _end;
  }

  if (pSttBlockReader->uid != 0) {
    tMergeTreeClose(&pSttBlockReader->mergeTree);
  }

  pSttBlockReader->uid = pScanInfo->uid;

  // second or third time init stt block reader
  if (pScanInfo->cleanSttBlocks && (pReader->info.execMode == READER_EXEC_ROWS)) {
    // only allowed to retrieve clean stt blocks for count once
    if (pScanInfo->sttBlockReturned) {
      pScanInfo->sttKeyInfo.status = STT_FILE_NO_DATA;
      tsdbDebug("uid:%" PRIu64 " set no stt-file data after stt-block retrieved, %s", pScanInfo->uid, pReader->idStr);
    }
    goto _end;
  }

  STimeWindow w = *tableScanWindow(pReader, pScanInfo);
  if (asc) {
    w.skey = pScanInfo->sttKeyInfo.nextProcKey.ts;
  } else {
    w.ekey = pScanInfo->sttKeyInfo.nextProcKey.ts;
  }

  // early filter for invalid time window
  if (w.skey > w.ekey) {
    pScanInfo->sttKeyInfo.status = STT_FILE_NO_DATA;
    tsdbDebug("uid:%" PRIu64 " set no stt-file data, skey:%" PRId64 " > ekey:%" PRId64 " %s",
              pScanInfo->uid, w.skey, w.ekey, pReader->idStr);
    goto _end;
  }

  /*
   * Lazy: a fileset without any STT level cannot hold an STT block for this table, so there
   * is no merge tree to open and no STT row to merge. The in-memory iterator is still
   * initialized because in-memory rows must merge with the file block, and so is the delete
   * skyline because delete data is independent of the STT files.
   */
  STFileSet* pFset = pReader->status.pCurrentFileset;
  bool emptyMem = !pReader->status.hasDelData && snapshotMemEmpty(pReader);
  if (pFset == NULL || pFset->lvlArr == NULL || TARRAY2_SIZE(pFset->lvlArr) == 0) {
    if (emptyMem) {
      initEmptyMemScanState(pScanInfo, pReader);
    } else {
      code = initMemDataIterator(pScanInfo, pReader);
      TSDB_CHECK_CODE(code, lino, _end);
      /* Nothing to rebuild without delete data: the skyline only filters deleted rows. */
      if (pReader->status.hasDelData) {
        code = initDelSkylineIterator(pScanInfo, pReader->info.order, &pReader->cost);
        TSDB_CHECK_CODE(code, lino, _end);
      }
    }
    pScanInfo->sttKeyInfo.status = STT_FILE_NO_DATA;
    pScanInfo->cleanSttBlocks = false;
    pScanInfo->sttBlockReturned = false;
    pReader->cost.sttInitSkipped += 1;
    goto _end;
  }

  /*
   * One membership lookup replaces the per-table, per-file directory searches when the table
   * is absent from every STT file of this fileset: there is no STT block to merge.
   */
  if (pSttBlockReader->pUidSet != NULL && pSttBlockReader->uidSetFid == pFset->fid &&
      NULL == tSimpleHashGet(pSttBlockReader->pUidSet, &pScanInfo->uid, sizeof(uint64_t))) {
    if (emptyMem) {
      initEmptyMemScanState(pScanInfo, pReader);
    } else {
      code = initMemDataIterator(pScanInfo, pReader);
      TSDB_CHECK_CODE(code, lino, _end);
      if (pReader->status.hasDelData) {
        code = initDelSkylineIterator(pScanInfo, pReader->info.order, &pReader->cost);
        TSDB_CHECK_CODE(code, lino, _end);
      }
    }
    pScanInfo->sttKeyInfo.status = STT_FILE_NO_DATA;
    pScanInfo->cleanSttBlocks = false;
    pScanInfo->sttBlockReturned = false;
    pReader->cost.sttUidMiss += 1;
    goto _end;
  }

  pReader->cost.sttInitFull += 1;
  st = taosGetTimestampUs();
  tsdbDebug("init stt block reader, window:%" PRId64 "-%" PRId64 ", uid:%" PRIu64 ", %s", w.skey, w.ekey,
            pScanInfo->uid, pReader->idStr);

  SMergeTreeConf conf = {
      .uid = pScanInfo->uid,
      .suid = pReader->info.suid,
      .pTsdb = pReader->pTsdb,
      .timewindow = w,
      .verRange = pSttBlockReader->verRange,
      .strictTimeRange = false,
      .cacheStatis = pReader->info.cacheSttStatis,
      .skipByTableStats = pReader->groupReader,
      .pSchema = pReader->info.pSchema,
      .pCurrentFileset = pReader->status.pCurrentFileset,
      .backward = (pSttBlockReader->order == TSDB_ORDER_DESC),
      .pSttFileBlockIterArray = pReader->status.pLDataIterArray,
      .pCols = pReader->suppInfo.colId,
      .numOfCols = pReader->suppInfo.numOfCols,
      .loadTombFn = loadSttTombDataForAll,
      .pCurRowKey = &pScanInfo->sttKeyInfo.nextProcKey,
      .pReader = pReader,
      .idstr = pReader->idStr,
      .rspRows = (pReader->info.execMode == READER_EXEC_ROWS),
      .pSttLoadCost = &pReader->cost.sttCost,
      /* last(col) only: a block with no value for the requested columns cannot
       * contribute, so the iterator does not select it. last_row keeps every
       * block because it needs the row itself. */
  };

  /*
   * Reuse the key-range array across tables and filesets instead of allocating and freeing
   * one for every table: this open runs once per table per fileset.
   */
  if (pSttBlockReader->pKeyRangeList == NULL) {
    pSttBlockReader->pKeyRangeList = taosArrayInit(4, sizeof(SSttKeyRange));
    TSDB_CHECK_NULL(pSttBlockReader->pKeyRangeList, code, lino, _end, terrno);
  } else {
    taosArrayClear(pSttBlockReader->pKeyRangeList);
  }
  info.pKeyRangeList = pSttBlockReader->pKeyRangeList;

  code = tMergeTreeOpen2(&pSttBlockReader->mergeTree, &conf, &info);
  TSDB_CHECK_CODE(code, lino, _end);

  /*
   * The open above loaded every STT file's block directory and table statistics of this
   * fileset, so the uid union can be built once here and reused by every later table.
   */
  if (pSttBlockReader->pUidSet == NULL || pSttBlockReader->uidSetFid != pFset->fid) {
    code = buildSttUidSet(pSttBlockReader, pReader);
    TSDB_CHECK_CODE(code, lino, _end);
  }

  // Opening the STT merge tree loads its tomb records and may set hasDelData, so the empty
  // snapshot test has to be evaluated again here before deciding to skip the delete skyline.
  if (!pReader->status.hasDelData && snapshotMemEmpty(pReader)) {
    initEmptyMemScanState(pScanInfo, pReader);
  } else {
    code = initMemDataIterator(pScanInfo, pReader);
    TSDB_CHECK_CODE(code, lino, _end);

    /* Nothing to rebuild without delete data: the skyline only filters deleted rows. */
    if (pReader->status.hasDelData) {
      code = initDelSkylineIterator(pScanInfo, pReader->info.order, &pReader->cost);
      TSDB_CHECK_CODE(code, lino, _end);
    }
  }

  if (conf.rspRows) {
    pScanInfo->cleanSttBlocks =
        isCleanSttBlock(info.pKeyRangeList, tableScanWindow(pReader, pScanInfo), pScanInfo, order);
    if (pScanInfo->cleanSttBlocks) {
      pScanInfo->numOfRowsInStt = info.numOfRows;

      // calculate the time window for data in stt files
      for (int32_t i = 0; i < taosArrayGetSize(info.pKeyRangeList); ++i) {
        SSttKeyRange* pKeyRange = taosArrayGet(info.pKeyRangeList, i);
        if (pKeyRange == NULL) {
          continue;
        }

        if (pkCompEx(&pScanInfo->sttRange.skey, &pKeyRange->skey) > 0) {
          tRowKeyAssign(&pScanInfo->sttRange.skey, &pKeyRange->skey);
        }

        if (pkCompEx(&pScanInfo->sttRange.ekey, &pKeyRange->ekey) < 0) {
          tRowKeyAssign(&pScanInfo->sttRange.ekey, &pKeyRange->ekey);
        }
      }

      pScanInfo->sttKeyInfo.status = taosArrayGetSize(info.pKeyRangeList) ? STT_FILE_HAS_DATA : STT_FILE_NO_DATA;

      SRowKey* p = asc ? &pScanInfo->sttRange.skey : &pScanInfo->sttRange.ekey;
      tRowKeyAssign(&pScanInfo->sttKeyInfo.nextProcKey, p);
    } else {                                // not clean stt blocks
      INIT_KEYRANGE(&pScanInfo->sttRange);  // reset the time window
      code = nextRowFromSttBlocks(pSttBlockReader, pScanInfo, pReader->suppInfo.pkSrcSlot, &pReader->info.verRange);
      if (code != TSDB_CODE_SUCCESS) {
        pScanInfo->sttBlockReturned = false;
        TSDB_CHECK_CODE(code, lino, _end);
      }
    }
  } else {
    pScanInfo->cleanSttBlocks = false;
    INIT_KEYRANGE(&pScanInfo->sttRange);  // reset the time window
    code = nextRowFromSttBlocks(pSttBlockReader, pScanInfo, pReader->suppInfo.pkSrcSlot, &pReader->info.verRange);
    if (code != TSDB_CODE_SUCCESS) {
      pScanInfo->sttBlockReturned = false;
      TSDB_CHECK_CODE(code, lino, _end);
    }
  }

  pScanInfo->sttBlockReturned = false;
  int64_t el = taosGetTimestampUs() - st;
  pReader->cost.initSttBlockReader += (el / 1000.0);

  tsdbDebug("init stt block reader completed, elapsed time:%" PRId64 "us %s", el, pReader->idStr);

_end:
  if (code != TSDB_CODE_SUCCESS) {
    tsdbError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
    if (pReader) {
      pReader->code = code;
    }
  }
  /* pKeyRangeList is owned by pSttBlockReader and reused across opens; keep it, including
   * on the error path, so a failed fileset does not turn into an allocation storm on the
   * next one. */
}

static bool hasDataInSttBlock(STableBlockScanInfo* pInfo) { return pInfo->sttKeyInfo.status == STT_FILE_HAS_DATA; }

bool hasDataInFileBlock(const SBlockData* pBlockData, const SFileBlockDumpInfo* pDumpInfo) {
  if ((pBlockData->nRow > 0) && (pBlockData->nRow != pDumpInfo->totalRows)) {
    return false;  // this is an invalid result.
  }
  return pBlockData->nRow > 0 && (!pDumpInfo->allDumped);
}

int32_t mergeRowsInFileBlocks(SBlockData* pBlockData, STableBlockScanInfo* pBlockScanInfo, SRowKey* pKey,
                              STsdbReader* pReader) {
  int32_t             code = TSDB_CODE_SUCCESS;
  int32_t             lino = 0;
  SRow*               pTSRow = NULL;
  SRowMerger*         pMerger = NULL;
  SFileBlockDumpInfo* pDumpInfo = NULL;
  bool                copied = false;

  TSDB_CHECK_NULL(pBlockScanInfo, code, lino, _end, TSDB_CODE_INVALID_PARA);
  TSDB_CHECK_NULL(pKey, code, lino, _end, TSDB_CODE_INVALID_PARA);
  TSDB_CHECK_NULL(pReader, code, lino, _end, TSDB_CODE_INVALID_PARA);

  pMerger = &pReader->status.merger;
  pDumpInfo = &pReader->status.fBlockDumpInfo;

  code = tryCopyDistinctRowFromFileBlock(pReader, pBlockData, pKey, pDumpInfo, &copied);
  TSDB_CHECK_CODE(code, lino, _end);

  // merge is not initialized yet, due to the fact that the pReader->info.pSchema is not initialized
  code = initRowMergeIfNeeded(pReader, pBlockScanInfo->uid);
  TSDB_CHECK_CODE(code, lino, _end);

  tRowKeyAssign(&pBlockScanInfo->lastProcKey, pKey);

  if (copied) {
    goto _end;
  }

  TSDBROW fRow = tsdbRowFromBlockData(pBlockData, pDumpInfo->rowIndex);

  code = tsdbRowMergerAdd(pMerger, &fRow, NULL);
  TSDB_CHECK_CODE(code, lino, _end);

  code = doMergeRowsInFileBlocks(pBlockData, pBlockScanInfo, pKey, pReader);
  TSDB_CHECK_CODE(code, lino, _end);

  code = tsdbRowMergerGetRow(pMerger, &pTSRow);
  TSDB_CHECK_CODE(code, lino, _end);

  code = doAppendRowFromTSRow(pReader->resBlockInfo.pResBlock, pReader, pTSRow, pBlockScanInfo);

  taosMemoryFreeClear(pTSRow);
  tsdbRowMergerClear(pMerger);
  TSDB_CHECK_CODE(code, lino, _end);

_end:
  if (code != TSDB_CODE_SUCCESS) {
    tsdbError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

int32_t mergeRowsInSttBlocks(SSttBlockReader* pSttBlockReader, STableBlockScanInfo* pScanInfo, STsdbReader* pReader) {
  int32_t     code = TSDB_CODE_SUCCESS;
  int32_t     lino = 0;
  SRow*       pTSRow = NULL;
  int32_t     pkSrcSlot = 0;
  SRowMerger* pMerger = NULL;
  bool        copied = false;

  TSDB_CHECK_NULL(pSttBlockReader, code, lino, _end, TSDB_CODE_INVALID_PARA);
  TSDB_CHECK_NULL(pScanInfo, code, lino, _end, TSDB_CODE_INVALID_PARA);
  TSDB_CHECK_NULL(pReader, code, lino, _end, TSDB_CODE_INVALID_PARA);

  pkSrcSlot = pReader->suppInfo.pkSrcSlot;
  pMerger = &pReader->status.merger;

  // let's record the last processed key
  tRowKeyAssign(&pScanInfo->lastProcKey, getCurrentKeyInSttBlock(pSttBlockReader));

  TSDBROW* pRow = tMergeTreeGetRow(&pSttBlockReader->mergeTree);
  TSDBROW  fRow = {.iRow = pRow->iRow, .type = TSDBROW_COL_FMT, .pBlockData = pRow->pBlockData};

  if (IS_VAR_DATA_TYPE(pScanInfo->lastProcKey.pks[0].type)) {
    tsdbTrace("fRow ptr:%p, %d, uid:%" PRIu64 ", ts:%" PRId64 " pk:%s %s", pRow->pBlockData, pRow->iRow,
              pSttBlockReader->uid, fRow.pBlockData->aTSKEY[fRow.iRow], pScanInfo->lastProcKey.pks[0].pData,
              pReader->idStr);
  }

  code = tryCopyDistinctRowFromSttBlock(&fRow, pSttBlockReader, pScanInfo, &pScanInfo->lastProcKey, pReader, &copied);
  TSDB_CHECK_CODE(code, lino, _end);

  if (copied) {
    goto _end;
  }

  code = tsdbRowMergerAdd(pMerger, &fRow, NULL);
  TSDB_CHECK_CODE(code, lino, _end);

  TSDBROW* pRow1 = tMergeTreeGetRow(&pSttBlockReader->mergeTree);
  code = tsdbRowMergerAdd(pMerger, pRow1, NULL);
  TSDB_CHECK_CODE(code, lino, _end);

  code = doMergeRowsInSttBlock(pSttBlockReader, pScanInfo, pMerger, pkSrcSlot, &pReader->info.verRange, pReader->idStr);
  TSDB_CHECK_CODE(code, lino, _end);

  code = tsdbRowMergerGetRow(pMerger, &pTSRow);
  TSDB_CHECK_CODE(code, lino, _end);

  code = doAppendRowFromTSRow(pReader->resBlockInfo.pResBlock, pReader, pTSRow, pScanInfo);

  taosMemoryFreeClear(pTSRow);
  tsdbRowMergerClear(pMerger);
  TSDB_CHECK_CODE(code, lino, _end);

_end:
  if (code != TSDB_CODE_SUCCESS) {
    tsdbError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

static int32_t buildComposedDataBlockImpl(STsdbReader* pReader, STableBlockScanInfo* pBlockScanInfo,
                                          SBlockData* pBlockData, SSttBlockReader* pSttBlockReader) {
  int32_t             code = TSDB_CODE_SUCCESS;
  int32_t             lino = 0;
  SFileBlockDumpInfo* pDumpInfo = NULL;
  TSDBROW*            pRow = NULL;
  TSDBROW*            piRow = NULL;
  SRowKey*            pKey = &(SRowKey){0};

  TSDB_CHECK_NULL(pReader, code, lino, _end, TSDB_CODE_INVALID_PARA);
  TSDB_CHECK_NULL(pBlockScanInfo, code, lino, _end, TSDB_CODE_INVALID_PARA);
  TSDB_CHECK_NULL(pBlockData, code, lino, _end, TSDB_CODE_INVALID_PARA);

  pDumpInfo = &pReader->status.fBlockDumpInfo;

  if (hasDataInFileBlock(pBlockData, pDumpInfo)) {
    tColRowGetKey(pBlockData, pDumpInfo->rowIndex, pKey);
    code = primaryKeyDup(pKey);
    TSDB_CHECK_CODE(code, lino, _end);
    lino = __LINE__;
  } else {
    pKey = NULL;
  }

  if (pBlockScanInfo->iter.hasVal) {
    code = getValidMemRow(&pBlockScanInfo->iter, pBlockScanInfo->delSkyline, pReader, &pRow);
    TSDB_CHECK_CODE(code, lino, _end);
  }

  if (pBlockScanInfo->iiter.hasVal) {
    code = getValidMemRow(&pBlockScanInfo->iiter, pBlockScanInfo->delSkyline, pReader, &piRow);
    TSDB_CHECK_CODE(code, lino, _end);
  }

  if (pRow != NULL && piRow != NULL) {
    // imem + mem + file + stt block
    // two levels of mem-table does contain the valid rows
    code = doMergeMultiLevelRows(pReader, pBlockScanInfo, pBlockData, pSttBlockReader);
    TSDB_CHECK_CODE(code, lino, _end);
  } else if (pBlockScanInfo->iiter.hasVal) {
    // imem + file + stt block
    code = doMergeBufAndFileRows(pReader, pBlockScanInfo, piRow, &pBlockScanInfo->iiter, pSttBlockReader);
    TSDB_CHECK_CODE(code, lino, _end);
  } else if (pBlockScanInfo->iter.hasVal) {
    // mem + file + stt block
    code = doMergeBufAndFileRows(pReader, pBlockScanInfo, pRow, &pBlockScanInfo->iter, pSttBlockReader);
    TSDB_CHECK_CODE(code, lino, _end);
  } else {
    // files data blocks + stt block
    code = mergeFileBlockAndSttBlock(pReader, pSttBlockReader, pKey, pBlockScanInfo, pBlockData);
    TSDB_CHECK_CODE(code, lino, _end);
  }

_end:
  clearRowKey(pKey);
  if (code != TSDB_CODE_SUCCESS) {
    tsdbError("%s %s failed at line %d since %s", pReader->idStr, __func__, lino, tstrerror(code));
  }
  return code;
}

static int32_t loadNeighborIfOverlap(SFileDataBlockInfo* pBlockInfo, STableBlockScanInfo* pBlockScanInfo,
                                     STsdbReader* pReader, bool* loadNeighbor) {
  int32_t             code = TSDB_CODE_SUCCESS;
  int32_t             lino = 0;
  int32_t             order = 0;
  SDataBlockIter*     pIter = NULL;
  SBlockLoadSuppInfo* pSupInfo = NULL;
  int32_t             step = 0;
  int32_t             nextIndex = -1;
  SBrinRecord         rec = {0};
  bool                hasNeighbor = false;

  TSDB_CHECK_NULL(pReader, code, lino, _end, TSDB_CODE_INVALID_PARA);
  TSDB_CHECK_NULL(loadNeighbor, code, lino, _end, TSDB_CODE_INVALID_PARA);

  order = pReader->info.order;
  pIter = &pReader->status.blockIter;
  pSupInfo = &pReader->suppInfo;
  step = ASCENDING_TRAVERSE(order) ? 1 : -1;

  *loadNeighbor = false;
  code = getNeighborBlockOfTable(pIter, pBlockInfo, pBlockScanInfo, &nextIndex, order, &rec, pSupInfo, &hasNeighbor);
  TSDB_CHECK_CODE(code, lino, _end);
  if (!hasNeighbor) {  // do nothing
    goto _end;
  }

  // load next block
  if (overlapWithNeighborBlock2(pBlockInfo, &rec, order, pReader->suppInfo.pk.type, pReader->suppInfo.numOfPks)) {
    const STimeWindow* pWin = tableScanWindow(pReader, pBlockScanInfo);
    if ((step > 0 && rec.firstKey.key.ts > pWin->ekey) || (step < 0 && rec.lastKey.key.ts < pWin->skey)) {
      goto _end;
    }
    SReaderStatus*  pStatus = &pReader->status;
    SDataBlockIter* pBlockIter = &pStatus->blockIter;

    // 1. find the next neighbor block in the scan block list
    STableDataBlockIdx* tableDataBlockIdx = taosArrayGet(pBlockScanInfo->pBlockIdxList, nextIndex);
    TSDB_CHECK_NULL(tableDataBlockIdx, code, lino, _end, TSDB_CODE_INVALID_PARA);

    // 2. remove it from the scan block list
    int32_t neighborIndex = tableDataBlockIdx->globalIndex;
    code = setFileBlockActiveInBlockIter(pReader, pBlockIter, neighborIndex, step);
    TSDB_CHECK_CODE(code, lino, _end);

    // 3. load the neighbor block, and set it to be the currently accessed file data block
    code = doLoadFileBlockData(pReader, pBlockIter, pBlockInfo->uid);
    TSDB_CHECK_CODE(code, lino, _end);

    // 4. check the data values
    code = initBlockDumpInfo(pReader, pBlockIter);
    TSDB_CHECK_CODE(code, lino, _end);
    *loadNeighbor = true;
  }

_end:
  if (code != TSDB_CODE_SUCCESS) {
    tsdbError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

void updateComposedBlockInfo(STsdbReader* pReader, double el, STableBlockScanInfo* pBlockScanInfo) {
  SSDataBlock* pResBlock = pReader->resBlockInfo.pResBlock;

  pResBlock->info.id.uid = (pBlockScanInfo != NULL) ? pBlockScanInfo->uid : 0;
  pResBlock->info.dataLoad = 1;
  pResBlock->info.version = pReader->info.verRange.maxVer;

  int32_t code = blockDataUpdateTsWindow(pResBlock, pReader->suppInfo.slotId[0]);
  code = blockDataUpdatePkRange(pResBlock, pReader->suppInfo.pkDstSlot, ASCENDING_TRAVERSE(pReader->info.order));
  setComposedBlockFlag(pReader, true);

  pReader->cost.composedBlocks += 1;
  pReader->cost.buildComposedBlockTime += el;
}

static int32_t buildComposedDataBlock(STsdbReader* pReader) {
  int32_t              code = TSDB_CODE_SUCCESS;
  int32_t              lino = 0;
  bool                 asc = false;
  int64_t              st = 0;
  double               el = 0;
  int32_t              step = 0;
  SSDataBlock*         pResBlock = NULL;
  SFileDataBlockInfo*  pBlockInfo = NULL;
  SSttBlockReader*     pSttBlockReader = NULL;
  SFileBlockDumpInfo*  pDumpInfo = NULL;
  STableBlockScanInfo* pBlockScanInfo = NULL;
  TSDBKEY              keyInBuf;

  TSDB_CHECK_NULL(pReader, code, lino, _end, TSDB_CODE_INVALID_PARA);

  asc = ASCENDING_TRAVERSE(pReader->info.order);
  st = taosGetTimestampUs();
  step = asc ? 1 : -1;
  pResBlock = pReader->resBlockInfo.pResBlock;
  pSttBlockReader = pReader->status.fileIter.pSttBlockReader;
  pDumpInfo = &pReader->status.fBlockDumpInfo;

  code = getCurrentBlockInfo(&pReader->status.blockIter, &pBlockInfo, pReader->idStr);
  if (code != TSDB_CODE_SUCCESS) {
    return 0;
  }

  if (pReader->pIgnoreTables && taosHashGet(*pReader->pIgnoreTables, &pBlockInfo->uid, sizeof(pBlockInfo->uid))) {
    setBlockAllDumped(pDumpInfo, pBlockInfo->lastKey, pReader->info.order);
    return code;
  }

  code = getTableBlockScanInfo(pReader->status.pTableMap, pBlockInfo->uid, &pBlockScanInfo, pReader->idStr);
  TSDB_CHECK_CODE(code, lino, _end);

  code = getCurrentKeyInBuf(pBlockScanInfo, pReader, &keyInBuf);
  TSDB_CHECK_CODE(code, lino, _end);

  // it is a clean block, load it directly
  int64_t cap = pReader->resBlockInfo.capacity;
  bool    isClean = false;
  code = isCleanFileDataBlock(pReader, pBlockInfo, pBlockScanInfo, keyInBuf, &isClean);
  TSDB_CHECK_CODE(code, lino, _end);
  bool directCopy = isClean && (pBlockInfo->numRow <= cap) && (pBlockScanInfo->sttKeyInfo.status == STT_FILE_NO_DATA) &&
                    ((asc && ((pBlockInfo->lastKey < keyInBuf.ts) || (keyInBuf.ts == INT64_MIN))) ||
                     (!asc && (pBlockInfo->lastKey > keyInBuf.ts)));
  if (directCopy) {
    code = copyBlockDataToSDataBlock(pReader, &pBlockScanInfo->lastProcKey,
                                     pReader->info.lastScanType ==
                                         LAST_SCAN_LAST_ONLY && !asc);
    TSDB_CHECK_CODE(code, lino, _end);
    goto _end;
  }

  SBlockData* pBlockData = &pReader->status.fileBlockData;
  initSttBlockReader(pSttBlockReader, pBlockScanInfo, pReader);
  code = pReader->code;
  TSDB_CHECK_CODE(code, lino, _end);

  // Resolve the BLOB column once for this block fill; the row loop below only compares it.
  SBlobColInfo blobCols = blockDataGetBlobCol(pResBlock);

  while (1) {
    bool hasBlockData = false;
    {
      while (pBlockData->nRow > 0 && pBlockData->uid == pBlockScanInfo->uid) {
        // find the first qualified row in data block
        bool valid = false;
        code =
            isValidFileBlockRow(pBlockData, pDumpInfo->rowIndex, pBlockScanInfo, asc, &pReader->info, pReader, &valid);
        TSDB_CHECK_CODE(code, lino, _end);
        if (valid) {
          hasBlockData = true;
          break;
        }

        pDumpInfo->rowIndex += step;

        if (pDumpInfo->rowIndex >= pBlockData->nRow || pDumpInfo->rowIndex < 0) {
          // NOTE: get the new block info
          code = getCurrentBlockInfo(&pReader->status.blockIter, &pBlockInfo, pReader->idStr);
          TSDB_CHECK_CODE(code, lino, _end);

          // continue check for the next file block if the last ts in the current block
          // is overlapped with the next neighbor block
          bool loadNeighbor = false;
          code = loadNeighborIfOverlap(pBlockInfo, pBlockScanInfo, pReader, &loadNeighbor);
          if ((!loadNeighbor) || (code != 0)) {
            lino = __LINE__;
            setBlockAllDumped(pDumpInfo, pBlockInfo->lastKey, pReader->info.order);
            break;
          }
        }
      }
    }

    // no data in last block and block, no need to proceed.
    if (hasBlockData == false) {
      break;
    }

    code = buildComposedDataBlockImpl(pReader, pBlockScanInfo, pBlockData, pSttBlockReader);
    TSDB_CHECK_CODE(code, lino, _end);

    // currently loaded file data block is consumed
    if ((pBlockData->nRow > 0) && (pDumpInfo->rowIndex >= pBlockData->nRow || pDumpInfo->rowIndex < 0)) {
      setBlockAllDumped(pDumpInfo, pBlockInfo->lastKey, pReader->info.order);
      break;
    }

    // Close the block once a BLOB column's int32 byte offsets would overflow, even when
    // capacity was set by an external (larger) block.
    if (pResBlock->info.rows >= pReader->resBlockInfo.capacity ||
        blockDataBlobInfoExceedLimit(&blobCols, pResBlock)) {
      break;
    }
  }

_end:
  if (pReader) {
    el = (taosGetTimestampUs() - st) / 1000.0;
    updateComposedBlockInfo(pReader, el, pBlockScanInfo);
  }

  if (pResBlock && pResBlock->info.rows > 0) {
    tsdbDebug("%p uid:%" PRIu64 ", composed data block created, brange:%" PRIu64 "-%" PRIu64 " rows:%" PRId64
              ", elapsed time:%.2f ms %s",
              pReader, pResBlock->info.id.uid, pResBlock->info.window.skey, pResBlock->info.window.ekey,
              pResBlock->info.rows, el, pReader->idStr);
  }

  if (code != TSDB_CODE_SUCCESS) {
    tsdbError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

void setComposedBlockFlag(STsdbReader* pReader, bool composed) { pReader->status.composedDataBlock = composed; }

int32_t getInitialDelIndex(const SArray* pDelSkyline, int32_t order) {
  if (pDelSkyline == NULL) {
    return 0;
  }

  return ASCENDING_TRAVERSE(order) ? 0 : taosArrayGetSize(pDelSkyline) - 1;
}

int32_t initDelSkylineIterator(STableBlockScanInfo* pBlockScanInfo, int32_t order, SReadCostSummary* pCost) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  int32_t newDelDataInFile = 0;
  int64_t st = 0;
  SArray* pSource = NULL;

  TSDB_CHECK_NULL(pBlockScanInfo, code, lino, _end, TSDB_CODE_INVALID_PARA);
  if (pCost != NULL) pCost->skylineCalls += 1;

  newDelDataInFile = taosArrayGetSize(pBlockScanInfo->pFileDelData);
  if (newDelDataInFile == 0 &&
      ((pBlockScanInfo->delSkyline != NULL) || (pBlockScanInfo->pMemDelData == NULL) ||
       (TARRAY_SIZE(pBlockScanInfo->pMemDelData) == 0))) {
    goto _end;
  }

  st = taosGetTimestampUs();

  if (pBlockScanInfo->delSkyline != NULL) {
    taosArrayClear(pBlockScanInfo->delSkyline);
  } else {
    pBlockScanInfo->delSkyline = taosArrayInit(4, sizeof(TSDBKEY));
    TSDB_CHECK_NULL(pBlockScanInfo->delSkyline, code, lino, _end, terrno);
  }

  pSource = pBlockScanInfo->pFileDelData;
  if (pSource == NULL) {
    pSource = pBlockScanInfo->pMemDelData;
  } else if (pBlockScanInfo->pMemDelData != NULL) {
    const void* p1 = taosArrayAddAll(pSource, pBlockScanInfo->pMemDelData);
    TSDB_CHECK_NULL(p1, code, lino, _end, terrno);
  }

  code = tsdbBuildDeleteSkyline(pSource, 0, taosArrayGetSize(pSource) - 1, pBlockScanInfo->delSkyline);

  taosArrayClear(pBlockScanInfo->pFileDelData);
  int32_t index = getInitialDelIndex(pBlockScanInfo->delSkyline, order);

  pBlockScanInfo->iter.index = index;
  pBlockScanInfo->iiter.index = index;
  pBlockScanInfo->fileDelIndex = index;
  pBlockScanInfo->sttBlockDelIndex = index;
  TSDB_CHECK_CODE(code, lino, _end);

  TSDB_CHECK_NULL(pCost, code, lino, _end, TSDB_CODE_INVALID_PARA);
  double el = taosGetTimestampUs() - st;
  pCost->createSkylineIterTime = el / 1000.0;

_end:
  if (code != TSDB_CODE_SUCCESS) {
    tsdbError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

int32_t getCurrentKeyInBuf(STableBlockScanInfo* pScanInfo, STsdbReader* pReader, TSDBKEY* pkey) {
  int32_t  code = TSDB_CODE_SUCCESS;
  int32_t  lino = 0;
  bool     asc = false;
  bool     hasKey = false;
  bool     hasIKey = false;
  TSDBROW* pRow = NULL;
  TSDBROW* pIRow = NULL;
  TSDBKEY  key = {.ts = TSKEY_INITIAL_VAL};
  TSDBKEY  ikey = {.ts = TSKEY_INITIAL_VAL};

  TSDB_CHECK_NULL(pScanInfo, code, lino, _end, TSDB_CODE_INVALID_PARA);
  TSDB_CHECK_NULL(pReader, code, lino, _end, TSDB_CODE_INVALID_PARA);
  TSDB_CHECK_NULL(pkey, code, lino, _end, TSDB_CODE_INVALID_PARA);

  asc = ASCENDING_TRAVERSE(pReader->info.order);

  code = getValidMemRow(&pScanInfo->iter, pScanInfo->delSkyline, pReader, &pRow);
  TSDB_CHECK_CODE(code, lino, _end);
  if (pRow != NULL) {
    hasKey = true;
    key = TSDBROW_KEY(pRow);
  }

  code = getValidMemRow(&pScanInfo->iiter, pScanInfo->delSkyline, pReader, &pIRow);
  TSDB_CHECK_CODE(code, lino, _end);
  if (pIRow != NULL) {
    hasIKey = true;
    ikey = TSDBROW_KEY(pIRow);
  }

  if (hasKey) {
    if (hasIKey) {  // has data in mem & imem
      if (asc) {
        *pkey = key.ts <= ikey.ts ? key : ikey;
      } else {
        *pkey = key.ts <= ikey.ts ? ikey : key;
      }
    } else {  // no data in imem
      *pkey = key;
    }
  } else {
    // no data in mem & imem, return the initial value
    // only imem has data, return ikey
    *pkey = ikey;
  }

_end:
  if (code != TSDB_CODE_SUCCESS) {
    tsdbError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

static void prepareDurationForNextFileSet(STsdbReader* pReader) {
  if (pReader->status.bProcMemFirstFileset) {
    pReader->status.prevFilesetStartKey = INT64_MIN;
    pReader->status.prevFilesetEndKey = INT64_MAX;
    pReader->status.bProcMemFirstFileset = false;
  }

  int32_t     fid = pReader->status.pCurrentFileset->fid;
  STimeWindow winFid = {0};
  tsdbFidKeyRange(fid, pReader->pTsdb->keepCfg.days, pReader->pTsdb->keepCfg.precision, &winFid.skey, &winFid.ekey);

  if (ASCENDING_TRAVERSE(pReader->info.order)) {
    pReader->status.bProcMemPreFileset = !(pReader->status.memTableMaxKey < pReader->status.prevFilesetStartKey ||
                                           (winFid.skey - 1) < pReader->status.memTableMinKey);
  } else {
    pReader->status.bProcMemPreFileset = !(pReader->status.memTableMaxKey < (winFid.ekey + 1) ||
                                           pReader->status.prevFilesetEndKey < pReader->status.memTableMinKey);
  }

  if (pReader->status.bProcMemPreFileset) {
    tsdbDebug("will start pre-fileset %d buffer processing. %s", fid, pReader->idStr);
    pReader->status.procMemUidList.tableUidList = pReader->status.uidList.tableUidList;
    pReader->status.procMemUidList.tableScanInfoList = pReader->status.uidList.tableScanInfoList;
    pReader->status.procMemUidList.numOfTables = pReader->status.uidList.numOfTables;
    resetPreFilesetMemTableListIndex(&pReader->status);
  }

  if (!pReader->status.bProcMemPreFileset) {
    if (pReader->notifyFn) {
      STsdReaderNotifyInfo info = {0};
      info.duration.filesetId = fid;
      pReader->notifyFn(TSD_READER_NOTIFY_DURATION_START, &info, pReader->notifyParam);
      tsdbDebug("new duration %d start notification when no buffer preceding fileset, %s", fid, pReader->idStr);
    }
  }

  pReader->status.prevFilesetStartKey = winFid.skey;
  pReader->status.prevFilesetEndKey = winFid.ekey;
}

static int32_t moveToNextFile(STsdbReader* pReader, SBlockNumber* pBlockNum, SArray* pTableList) {
  int32_t        code = TSDB_CODE_SUCCESS;
  int32_t        lino = 0;
  SReaderStatus* pStatus = NULL;
  SArray*        pIndexList = NULL;
  size_t         numOfTables = 0;

  TSDB_CHECK_NULL(pReader, code, lino, _end, TSDB_CODE_INVALID_PARA);
  TSDB_CHECK_NULL(pBlockNum, code, lino, _end, TSDB_CODE_INVALID_PARA);

  pStatus = &pReader->status;
  pBlockNum->numOfBlocks = 0;
  pBlockNum->numOfSttFiles = 0;

  numOfTables = pReader->status.uidList.numOfTables;
  pIndexList = taosArrayInit(16, sizeof(SBrinBlk));
  TSDB_CHECK_NULL(pIndexList, code, lino, _end, terrno);

  while (1) {
    // only check here, since the iterate data in memory is very fast.
    if (pReader->code != TSDB_CODE_SUCCESS) {
      tsdbWarn("tsdb reader is stopped ASAP, code:%s, %s", tstrerror(pReader->code), pReader->idStr);
      code = pReader->code;
      TSDB_CHECK_CODE(code, lino, _end);
    }

    bool hasNext = false;
    code = filesetIteratorNext(&pStatus->fileIter, pReader, &hasNext);
    TSDB_CHECK_CODE(code, lino, _end);

    if (!hasNext) {  // no data files on disk
      break;
    }

    taosArrayClear(pIndexList);
    code = doLoadBlockIndex(pReader, pReader->pFileReader, pIndexList);
    TSDB_CHECK_CODE(code, lino, _end);

    if (taosArrayGetSize(pIndexList) > 0 || pReader->status.pCurrentFileset->lvlArr->size > 0) {
      code = loadFileBlockBrinInfo(pReader, pIndexList, pBlockNum, pTableList);
      TSDB_CHECK_CODE(code, lino, _end);

      if (pBlockNum->numOfBlocks + pBlockNum->numOfSttFiles > 0) {
        if (pReader->bFilesetDelimited) {
          prepareDurationForNextFileSet(pReader);
        }
        break;
      }
    }

    // no blocks in current file, try next files
  }

  code = loadDataFileTombDataForAll(pReader);
  TSDB_CHECK_CODE(code, lino, _end);

_end:
  if (code != TSDB_CODE_SUCCESS) {
    tsdbError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  if (pIndexList) {
    taosArrayDestroy(pIndexList);
  }
  return code;
}

/*
 * The query's uids are sorted and carry their scan-info pointers in a parallel array. Table
 * iteration only needs "the next table's state": index the aligned array instead of hashing
 * every uid. The array is absent only if the alignment fill hit a miss, in which case the
 * lookup falls back to the hash.
 */
static inline STableBlockScanInfo** tableScanInfoAt(STableUidList* pList, SReaderStatus* pStatus, int32_t idx) {
  if (pList->tableScanInfoList != NULL) {
    if (pList->tableScanInfoList[idx] == NULL && pStatus->pTableMap != NULL) {
      STableBlockScanInfo* pInfo = NULL;
      if (getTableBlockScanInfo(pStatus->pTableMap, pList->tableUidList[idx], &pInfo, "") != TSDB_CODE_SUCCESS) {
        return NULL;
      }
    }
    return &pList->tableScanInfoList[idx];
  }
  uint64_t uid = pList->tableUidList[idx];
  return tSimpleHashGet(pStatus->pTableMap, &uid, sizeof(uid));
}

// pTableIter can be NULL, no need to handle the return value
static int32_t resetTableListIndex(SReaderStatus* pStatus, const char* id) {
  int32_t        code = TSDB_CODE_SUCCESS;
  int32_t        lino = 0;
  STableUidList* pList = NULL;

  TSDB_CHECK_NULL(pStatus, code, lino, _end, TSDB_CODE_INVALID_PARA);

  pList = &pStatus->uidList;

  pList->currentIndex = 0;
  uint64_t uid = pList->tableUidList[0];
  pStatus->pTableIter = tableScanInfoAt(pList, pStatus, 0);
  if (pStatus->pTableIter == NULL) {
    tsdbError("%s failed to load tableBlockScanInfo for uid:%" PRId64 ", code: internal error", id, uid);
    TSDB_CHECK_NULL(pStatus->pTableIter, code, lino, _end, TSDB_CODE_INTERNAL_ERROR);
  }

_end:
  if (code != TSDB_CODE_SUCCESS) {
    tsdbError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

static void resetPreFilesetMemTableListIndex(SReaderStatus* pStatus) {
  STableUidList* pList = &pStatus->procMemUidList;

  pList->currentIndex = 0;
  uint64_t uid = pList->tableUidList[0];
  pStatus->pProcMemTableIter = tableScanInfoAt(pList, pStatus, 0);
}

static bool moveToNextTable(STableUidList* pOrderedCheckInfo, SReaderStatus* pStatus) {
  pOrderedCheckInfo->currentIndex += 1;
  if (pOrderedCheckInfo->currentIndex >= pStatus->uidList.numOfTables) {
    pStatus->pTableIter = NULL;
    return false;
  }

  uint64_t uid = pOrderedCheckInfo->tableUidList[pOrderedCheckInfo->currentIndex];
  pStatus->pTableIter = tableScanInfoAt(pOrderedCheckInfo, pStatus, pOrderedCheckInfo->currentIndex);
  return (pStatus->pTableIter != NULL);
}

/*
 * Member-driven advance for the rows-only STT walk. The walk only has merge work for tables
 * that carry STT data in the current fileset, i.e. the members of pR->uidArr. Jump the shared
 * table cursor straight to the next member -- strictly after the current table when advancing,
 * at-or-after it when positioning on entry -- instead of visiting every table of the fileset.
 * Returns false when no further member exists in this reader's table list.
 */
static bool moveToNextSttMember(STableUidList* pList, SReaderStatus* pStatus, const SSttBlockReader* pR,
                                bool strictlyAfter) {
  int32_t n = pStatus->uidList.numOfTables;
  int32_t i = pList->currentIndex;
  if (i < 0 || i >= n || pR->uidArr == NULL || pR->uidArrSize <= 0) {
    pStatus->pTableIter = NULL;
    return false;
  }

  uint64_t key = pList->tableUidList[i];
  if (pStatus->pTableIter != NULL && strictlyAfter) {
    if (key == UINT64_MAX) {
      pStatus->pTableIter = NULL;
      return false;
    }
    key += 1;
  }

  int32_t lo = 0, hi = pR->uidArrSize;
  while (lo < hi) {
    int32_t mid = lo + ((hi - lo) >> 1);
    if (pR->uidArr[mid] < key) {
      lo = mid + 1;
    } else {
      hi = mid;
    }
  }
  while (lo < pR->uidArrSize) {
    uint64_t member = pR->uidArr[lo];
    int32_t  l2 = 0, h2 = n;
    while (l2 < h2) {
      int32_t m2 = l2 + ((h2 - l2) >> 1);
      if (pList->tableUidList[m2] < member) {
        l2 = m2 + 1;
      } else {
        h2 = m2;
      }
    }
    if (l2 < n && pList->tableUidList[l2] == member) {
      pList->currentIndex = l2;
      pStatus->pTableIter = tableScanInfoAt(pList, pStatus, l2);
      return (pStatus->pTableIter != NULL);
    }
    /* The member belongs to another shard's table list. */
    lo += 1;
  }
  pStatus->pTableIter = NULL;
  return false;
}

static inline bool sttWalkAdvance(STableUidList* pList, SReaderStatus* pStatus, const SSttBlockReader* pR,
                                  bool canSkipMerge) {
  bool memberMode = canSkipMerge && pR->pUidSet != NULL && pStatus->pCurrentFileset != NULL &&
                    pR->uidSetFid == pStatus->pCurrentFileset->fid && pR->uidArr != NULL;
  return memberMode ? moveToNextSttMember(pList, pStatus, pR, true) : moveToNextTable(pList, pStatus);
}

static bool moveToNextTableForPreFileSetMem(SReaderStatus* pStatus) {
  STableUidList* pUidList = &pStatus->procMemUidList;
  pUidList->currentIndex += 1;
  if (pUidList->currentIndex >= pStatus->uidList.numOfTables) {
    pStatus->pProcMemTableIter = NULL;
    return false;
  }

  uint64_t uid = pUidList->tableUidList[pUidList->currentIndex];
  pStatus->pProcMemTableIter = tableScanInfoAt(pUidList, pStatus, pUidList->currentIndex);
  return (pStatus->pProcMemTableIter != NULL);
}

static int32_t buildCleanBlockFromSttFiles(STsdbReader* pReader, STableBlockScanInfo* pScanInfo) {
  int32_t          code = TSDB_CODE_SUCCESS;
  int32_t          lino = 0;
  SReaderStatus*   pStatus = NULL;
  SSttBlockReader* pSttBlockReader = NULL;
  SSDataBlock*     pResBlock = NULL;
  SDataBlockInfo*  pInfo = NULL;
  bool             asc = false;

  TSDB_CHECK_NULL(pReader, code, lino, _end, TSDB_CODE_INVALID_PARA);
  TSDB_CHECK_NULL(pScanInfo, code, lino, _end, TSDB_CODE_INVALID_PARA);

  pStatus = &pReader->status;
  pSttBlockReader = pStatus->fileIter.pSttBlockReader;
  pResBlock = pReader->resBlockInfo.pResBlock;

  asc = ASCENDING_TRAVERSE(pReader->info.order);
  code = blockDataEnsureCapacity(pResBlock, pScanInfo->numOfRowsInStt);
  TSDB_CHECK_CODE(code, lino, _end);

  pInfo = &pResBlock->info;
  pInfo->rows = pScanInfo->numOfRowsInStt;
  pInfo->id.uid = pScanInfo->uid;
  pInfo->dataLoad = 1;
  pInfo->window.skey = pScanInfo->sttRange.skey.ts;
  pInfo->window.ekey = pScanInfo->sttRange.ekey.ts;

  setComposedBlockFlag(pReader, true);

  pScanInfo->sttKeyInfo.nextProcKey.ts = asc ? pScanInfo->sttRange.ekey.ts + 1 : pScanInfo->sttRange.skey.ts - 1;
  pScanInfo->sttKeyInfo.status = STT_FILE_NO_DATA;

  if (asc) {
    tRowKeyAssign(&pScanInfo->lastProcKey, &pScanInfo->sttRange.ekey);
  } else {
    tRowKeyAssign(&pScanInfo->lastProcKey, &pScanInfo->sttRange.skey);
  }

  pScanInfo->sttBlockReturned = true;
  pSttBlockReader->mergeTree.pIter = NULL;

  tsdbDebug("%p uid:%" PRId64 " return clean stt block as one, brange:%" PRId64 "-%" PRId64 " rows:%" PRId64 " %s",
            pReader, pResBlock->info.id.uid, pResBlock->info.window.skey, pResBlock->info.window.ekey,
            pResBlock->info.rows, pReader->idStr);

_end:
  if (code != TSDB_CODE_SUCCESS) {
    tsdbError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

static int32_t buildCleanBlockFromDataFiles(STsdbReader* pReader, STableBlockScanInfo* pScanInfo,
                                            SFileDataBlockInfo* pBlockInfo, int32_t blockIndex) {
  int32_t         code = TSDB_CODE_SUCCESS;
  int32_t         lino = 0;
  SReaderStatus*  pStatus = NULL;
  SDataBlockInfo* pInfo = NULL;
  bool            asc = false;

  TSDB_CHECK_NULL(pReader, code, lino, _end, TSDB_CODE_INVALID_PARA);
  TSDB_CHECK_NULL(pScanInfo, code, lino, _end, TSDB_CODE_INVALID_PARA);
  TSDB_CHECK_NULL(pBlockInfo, code, lino, _end, TSDB_CODE_INVALID_PARA);

  // whole data block is required, return it directly
  pStatus = &pReader->status;
  pInfo = &pReader->resBlockInfo.pResBlock->info;
  asc = ASCENDING_TRAVERSE(pReader->info.order);

  pInfo->rows = pBlockInfo->numRow;
  pInfo->id.uid = pScanInfo->uid;
  pInfo->dataLoad = 0;
  pInfo->version = pReader->info.verRange.maxVer;
  pInfo->window = (STimeWindow){.skey = pBlockInfo->firstKey, .ekey = pBlockInfo->lastKey};

  if (pReader->suppInfo.numOfPks > 0) {
    if (IS_SCALAR_PRIMARY_KEY_TYPE(pReader->suppInfo.pk.type)) {
      VALUE_SET_TRIVIAL_DATUM(pInfo->pks, pBlockInfo->firstPk.val);
      VALUE_SET_TRIVIAL_DATUM(pInfo->pks + 1, pBlockInfo->lastPk.val);
    } else {
      (void)memcpy(pInfo->pks[0].pData, varDataVal(pBlockInfo->firstPk.pData), varDataLen(pBlockInfo->firstPk.pData));
      (void)memcpy(pInfo->pks[1].pData, varDataVal(pBlockInfo->lastPk.pData), varDataLen(pBlockInfo->lastPk.pData));

      pInfo->pks[0].nData = varDataLen(pBlockInfo->firstPk.pData);
      pInfo->pks[1].nData = varDataLen(pBlockInfo->lastPk.pData);
    }
  }

  // update the last key for the corresponding table
  setComposedBlockFlag(pReader, false);
  setBlockAllDumped(&pStatus->fBlockDumpInfo, pBlockInfo->lastKey, pReader->info.order);
  code = updateLastKeyInfo(&pScanInfo->lastProcKey, pBlockInfo, pInfo, pReader->suppInfo.numOfPks, asc);
  TSDB_CHECK_CODE(code, lino, _end);

  tsdbDebug("%p uid:%" PRIu64
            " clean file block retrieved from file, global index:%d, "
            "table index:%d, rows:%d, brange:%" PRId64 "-%" PRId64 ", %s",
            pReader, pScanInfo->uid, blockIndex, pBlockInfo->tbBlockIdx, pBlockInfo->numRow, pBlockInfo->firstKey,
            pBlockInfo->lastKey, pReader->idStr);

_end:
  if (code != TSDB_CODE_SUCCESS) {
    tsdbError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

static int32_t loadLastScanKeys(STsdbReader* reader) {
  SLastScanBlock* state = &reader->lastScan;
  if (state->header.nRow > 0) return TSDB_CODE_SUCCESS;
  SBlockData* data = &reader->status.fileBlockData;
  int64_t start = taosGetTimestampUs();
  int32_t code = tsdbRetainDataBlockPages(reader->pFileReader, true);
  if (code != TSDB_CODE_SUCCESS) return code;
  code = tsdbDataFileReadBlockKeys(reader->pFileReader, &state->record, data,
                                   &state->header);
  double elapsed = (taosGetTimestampUs() - start) / 1000.0;
  reader->cost.fileLoadElapsed += elapsed;
  reader->cost.blockLoadTime += elapsed;
  if (code != TSDB_CODE_SUCCESS) return code;
  if (data->nRow <= 0 || data->aTSKEY == NULL) {
    return TSDB_CODE_FILE_CORRUPTED;
  }
  reader->cost.fileLoadCalls++;
  return TSDB_CODE_SUCCESS;
}

static int32_t prepareLastScanBlock(STsdbReader* reader) {
  SLastScanBlock* state = &reader->lastScan;
  SFileDataBlockInfo* block = NULL;
  if (!state->active || state->pFileReader != reader->pFileReader) {
    return TSDB_CODE_INVALID_PARA;
  }
  int32_t code = getCurrentBlockInfo(&reader->status.blockIter, &block,
                                     reader->idStr);
  if (code != TSDB_CODE_SUCCESS) return code;
  if (block->uid != state->record.uid ||
      block->blockOffset != state->record.blockOffset ||
      block->blockKeySize != state->record.blockKeySize ||
      block->blockSize != state->record.blockSize ||
      block->numRow != state->record.numRow) {
    return TSDB_CODE_INVALID_PARA;
  }

  return loadLastScanKeys(reader);
}

static int32_t setLastScanCandidate(STsdbReader* reader, int32_t row) {
  int32_t code = prepareLastScanBlock(reader);
  if (code != TSDB_CODE_SUCCESS) return code;
  SLastScanBlock* state = &reader->lastScan;
  if (row < state->lo || row > state->hi) return TSDB_CODE_INVALID_PARA;
  SBlockData* data = &reader->status.fileBlockData;
  SDataBlockInfo* out = &reader->resBlockInfo.pResBlock->info;
  int64_t ts = data->aTSKEY[row];
  out->window = (STimeWindow){.skey = ts, .ekey = ts};
  if (reader->suppInfo.numOfPks > 0) {
    SColData* pk = tBlockDataGetColData(data, reader->suppInfo.pk.colId);
    if (pk == NULL) return TSDB_CODE_FILE_CORRUPTED;
    SColVal value = {0};
    code = tColDataGetValue(pk, row, &value);
    if (code != TSDB_CODE_SUCCESS) return code;
    if (!COL_VAL_IS_VALUE(&value)) return TSDB_CODE_FILE_CORRUPTED;
    for (int32_t i = 0; i < 2; ++i) {
      if (IS_VAR_DATA_TYPE(pk->type)) {
        if (value.value.nData > reader->suppInfo.pk.bytes ||
            out->pks[i].pData == NULL) {
          return TSDB_CODE_FILE_CORRUPTED;
        }
        memcpy(out->pks[i].pData, value.value.pData, value.value.nData);
        out->pks[i].nData = value.value.nData;
      } else {
        VALUE_SET_TRIVIAL_DATUM(&out->pks[i], value.value.val);
      }
    }
  }
  out->rows = 1;
  out->dataLoad = false;
  out->lastScanCandidate = true;
  return TSDB_CODE_SUCCESS;
}

static int32_t loadLastScanColumns(STsdbReader* reader) {
  SLastScanBlock* state = &reader->lastScan;
  if (state->columnsLoaded) return TSDB_CODE_SUCCESS;
  STSchema* schema = reader->info.pSchema;
  if (schema == NULL) {
    schema = getTableSchemaImpl(reader, reader->lastScan.record.uid);
    if (schema == NULL) return terrno;
  }
  int64_t start = taosGetTimestampUs();
  SBlockData* data = &reader->status.fileBlockData;
  int32_t loadedCols = data->nColData;
  SBlockLoadSuppInfo* sup = &reader->suppInfo;
  int32_t code = tsdbDataFileReadBlockColumns(reader->pFileReader,
                                              &state->record, data, schema,
                                              &state->header, sup->colId + 1,
                                              sup->numOfCols - 1);
  state->columnsLoaded = (code == TSDB_CODE_SUCCESS);
  double elapsed = (taosGetTimestampUs() - start) / 1000.0;
  if (code == TSDB_CODE_SUCCESS && data->nColData > loadedCols) {
    reader->cost.fileLoadCalls += 1;
  }
  reader->cost.fileLoadElapsed += elapsed;
  reader->cost.blockLoadTime += elapsed;
  return code;
}

static int32_t buildLastScanBlockHeader(STsdbReader* reader,
                                        STableBlockScanInfo* scan,
                                        SFileDataBlockInfo* block) {
  clearLastScanBlock(reader);
  SLastScanBlock* state = &reader->lastScan;
  state->active = true;
  state->pFileReader = reader->pFileReader;
  blockInfoToRecord(&state->record, block, &reader->suppInfo);
  state->record.suid = reader->info.suid;
  const STimeWindow* window = tableScanWindow(reader, scan);
  int32_t code = TSDB_CODE_SUCCESS;
  if (block->numRow > 0 && window->skey <= block->firstKey &&
      window->ekey >= block->lastKey &&
      (reader->suppInfo.numOfPks == 0 ||
       IS_SCALAR_PRIMARY_KEY_TYPE(reader->suppInfo.pk.type))) {
    code = buildCleanBlockFromDataFiles(reader, scan, block,
                                        reader->status.blockIter.index);
    if (code != TSDB_CODE_SUCCESS) goto _error;
    SDataBlockInfo* out = &reader->resBlockInfo.pResBlock->info;
    out->window.skey = out->window.ekey;
    if (reader->suppInfo.numOfPks > 0) {
      VALUE_SET_TRIVIAL_DATUM(out->pks, block->lastPk.val);
    }
    out->rows = 1;
    out->lastScanCandidate = true;
    state->hi = block->numRow - 1;
    return TSDB_CODE_SUCCESS;
  }

  code = loadLastScanKeys(reader);
  if (code != TSDB_CODE_SUCCESS) goto _error;
  SBlockData* data = &reader->status.fileBlockData;
  int32_t left = 0;
  int32_t right = data->nRow;
  while (left < right) {
    int32_t mid = left + (right - left) / 2;
    if (data->aTSKEY[mid] < window->skey) left = mid + 1;
    else right = mid;
  }
  state->lo = left;
  right = data->nRow;
  while (left < right) {
    int32_t mid = left + (right - left) / 2;
    if (data->aTSKEY[mid] <= window->ekey) left = mid + 1;
    else right = mid;
  }
  state->hi = left - 1;
  code = buildCleanBlockFromDataFiles(reader, scan, block,
                                      reader->status.blockIter.index);
  if (code != TSDB_CODE_SUCCESS) goto _error;
  scan->lastProcKey.ts = data->aTSKEY[0];
  scan->lastProcKey.numOfPKs = reader->suppInfo.numOfPks;
  if (reader->suppInfo.numOfPks > 0) {
    SColData* pk = tBlockDataGetColData(data, reader->suppInfo.pk.colId);
    SColVal value = {0};
    if (pk == NULL) {
      code = TSDB_CODE_FILE_CORRUPTED;
      goto _error;
    }
    code = tColDataGetValue(pk, 0, &value);
    if (code != TSDB_CODE_SUCCESS) goto _error;
    if (!COL_VAL_IS_VALUE(&value)) {
      code = TSDB_CODE_FILE_CORRUPTED;
      goto _error;
    }
    if (IS_VAR_DATA_TYPE(pk->type)) {
      if (value.value.nData > reader->suppInfo.pk.bytes ||
          scan->lastProcKey.pks[0].pData == NULL) {
        code = TSDB_CODE_FILE_CORRUPTED;
        goto _error;
      }
      memcpy(scan->lastProcKey.pks[0].pData, value.value.pData,
             value.value.nData);
      scan->lastProcKey.pks[0].nData = value.value.nData;
    } else {
      VALUE_SET_TRIVIAL_DATUM(scan->lastProcKey.pks, value.value.val);
    }
  }
  if (state->lo > state->hi) {
    reader->resBlockInfo.pResBlock->info.rows = 0;
    clearLastScanBlock(reader);
    return TSDB_CODE_SUCCESS;
  }
  code = setLastScanCandidate(reader, state->hi);
  if (code == TSDB_CODE_SUCCESS) return code;
_error:
  clearLastScanBlock(reader);
  return code;
}

static int32_t lastScanTailSize(STsdbReader* reader, const int32_t* rows,
                                int32_t count, int32_t* outRows) {
  ELastScanType mode = reader->info.lastScanType;
  SLastScanBlock* state = &reader->lastScan;
  SBlockData* data = &reader->status.fileBlockData;
  *outRows = count;
  if (mode == LAST_SCAN_LAST_ROW_ONLY) {
    *outRows = 1;
    return TSDB_CODE_SUCCESS;
  }
  if (mode == LAST_SCAN_LAST_ONLY) {
    bool single = false;
    int32_t row = rows ? rows[count - 1] : state->hi;
    int32_t code = canUseLastOnlyBlockTail(&reader->suppInfo, data, row,
                                          &single);
    if (code == TSDB_CODE_SUCCESS && single) *outRows = 1;
    return code;
  }
  SArray* lasts = reader->info.pLastInputColIds;
  if (mode != LAST_SCAN_MIXED || taosArrayGetSize(lasts) == 0) {
    return TSDB_CODE_SUCCESS;
  }
  // Keep the newest row and every row through the oldest LAST winner.
  int32_t first = count - 1;
  for (int32_t i = 0; i < taosArrayGetSize(lasts); ++i) {
    int16_t cid = *(int16_t*)taosArrayGet(lasts, i);
    if (cid == PRIMARYKEY_TIMESTAMP_COL_ID ||
        (reader->suppInfo.numOfPks > 0 && cid == reader->suppInfo.pk.colId)) {
      continue;
    }
    SColData* col = tBlockDataGetColData(data, cid);
    if (col == NULL || !(col->flag & HAS_VALUE)) return TSDB_CODE_SUCCESS;
    if (col->flag == HAS_VALUE) continue;
    int32_t pos = count - 1;
    for (; pos >= 0; --pos) {
      int32_t row = rows ? rows[pos] : state->lo + pos;
      if (tColDataGetBitValue(col, row) == 2) break;
    }
    if (pos < 0) return TSDB_CODE_SUCCESS;
    first = TMIN(first, pos);
  }
  *outRows = count - first;
  return TSDB_CODE_SUCCESS;
}

static int32_t copyLastScanRows(STsdbReader* reader, SSDataBlock* output,
                                const int32_t* rows, int32_t count,
                                bool filterView, bool allowTail) {
  SLastScanBlock* state = &reader->lastScan;
  SBlockLoadSuppInfo* sup = &reader->suppInfo;
  SBlockData* data = &reader->status.fileBlockData;
  bool asc = filterView || ASCENDING_TRAVERSE(reader->info.order);
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t outRows = count;
  if (count > 0 && allowTail) {
    code = lastScanTailSize(reader, rows, count, &outRows);
    if (code != TSDB_CODE_SUCCESS) return code;
  }
  int32_t skipped = count - outRows;
  int32_t first = state->lo + skipped;
  int32_t last = state->hi;
  bool contiguous = true;
  if (rows != NULL && outRows > 0) {
    rows += skipped;
    first = rows[0];
    last = rows[outRows - 1];
    contiguous = last - first == outRows - 1;
  }
  SFileBlockDumpInfo dump = {.rowIndex = asc ? first : last};
  blockDataEmpty(output);
  if (!filterView) {
    code = blockDataEnsureCapacity(output, outRows);
    if (code != TSDB_CODE_SUCCESS) return code;
  }
  for (int32_t c = 0; c < sup->numOfCols; ++c) {
    int16_t cid = sup->colId[c];
    if (filterView && !isPrimaryKeyColumn(sup, c)) {
      const SArray* filters = reader->info.pFilterInputColIds;
      if (!filters || !taosArraySearch(filters, &cid, compareInt16Val, TD_EQ)) {
        continue;
      }
    }
    SColData* col = tBlockDataGetColData(data, cid);
    if (filterView && cid != PRIMARYKEY_TIMESTAMP_COL_ID && !col) {
      return TSDB_CODE_FILE_CORRUPTED;
    }
    SColumnInfoData* dst = taosArrayGet(output->pDataBlock, sup->slotId[c]);
    if (dst == NULL) return TSDB_CODE_INVALID_PARA;
    if (filterView) {
      code = colInfoDataEnsureCapacity(dst, outRows, true);
      if (code != TSDB_CODE_SUCCESS) return code;
    }
    if (outRows > 0 && contiguous && cid == PRIMARYKEY_TIMESTAMP_COL_ID) {
      code = copyPrimaryTsCol(data, &dump, dst, outRows, asc);
      if (code != TSDB_CODE_SUCCESS) return code;
      continue;
    }
    if (col != NULL && (col->flag & HAS_VALUE) == 0) {
      colDataSetNNULL(dst, 0, outRows);
      continue;
    }
    if (outRows > 0 && contiguous && col != NULL &&
        IS_MATHABLE_TYPE(dst->info.type)) {
      code = tsdbCopyNumericCols(col, &dump, dst, outRows, asc);
      if (code != TSDB_CODE_SUCCESS) return code;
      continue;
    }
    for (int32_t i = 0; i < outRows; ++i) {
      int32_t source = asc ? i : outRows - i - 1;
      int32_t row = rows == NULL ? first + source : rows[source];
      if (cid == PRIMARYKEY_TIMESTAMP_COL_ID) {
        code = colDataSetVal(dst, i, (const char*)&data->aTSKEY[row], false);
      } else if (col == NULL) {
        colDataSetNULL(dst, i);
      } else {
        SColVal value = {0};
        code = tColDataGetValue(col, row, &value);
        if (code == TSDB_CODE_SUCCESS) {
          code = doCopyColVal(dst, i, c, &value, sup);
        }
      }
      if (code != TSDB_CODE_SUCCESS) return code;
    }
  }
  output->info.capacity = TMAX(output->info.capacity, outRows);
  output->info.rows = outRows;
  output->info.dataLoad = true;
  output->info.id.uid = state->record.uid;
  output->info.version = reader->info.verRange.maxVer;
  output->info.lastScanCandidate = false;
  if (outRows > 0) {
    code = blockDataUpdateTsWindow(output, sup->slotId[0]);
    if (code == TSDB_CODE_SUCCESS && sup->numOfPks > 0 &&
        !filterView) {
      code = blockDataUpdatePkRange(output, sup->pkDstSlot, asc);
    }
  }
  return code;
}

static int32_t retrieveLastScanBlock(STsdbReader* reader,
                                     const int32_t* rows, int32_t count,
                                     bool filtered, SSDataBlock** output) {
  int32_t code = prepareLastScanBlock(reader);
  if (code != TSDB_CODE_SUCCESS) goto _end;
  SLastScanBlock* state = &reader->lastScan;
  bool wasCandidate = reader->resBlockInfo.pResBlock->info.lastScanCandidate;
  reader->resBlockInfo.pResBlock->info.lastScanCandidate = false;
  if (!wasCandidate) {
    code = TSDB_CODE_INVALID_PARA;
    goto _end;
  }
  if (filtered) {
    if (count < 0 || (count > 0 && rows == NULL)) {
      code = TSDB_CODE_INVALID_PARA;
      goto _end;
    }
    for (int32_t i = 0; i < count; ++i) {
      if (rows[i] < state->lo || rows[i] > state->hi ||
          (i > 0 && rows[i] <= rows[i - 1])) {
        code = TSDB_CODE_INVALID_PARA;
        goto _end;
      }
    }
  } else {
    count = state->hi - state->lo + 1;
  }
  code = loadLastScanColumns(reader);
  if (code != TSDB_CODE_SUCCESS) goto _end;
  code = copyLastScanRows(reader, reader->resBlockInfo.pResBlock, rows, count,
                           false, filtered || reader->info.allowLastScanTail);
  if (code == TSDB_CODE_SUCCESS) *output = reader->resBlockInfo.pResBlock;
_end:
  clearLastScanBlock(reader);
  return code;
}

int32_t tsdbReaderGetFilterBlock(void* ptr, SSDataBlock** view,
                                 const int32_t** rowMap) {
  STsdbReader* reader = ptr;
  if (reader == NULL || view == NULL || rowMap == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  *view = NULL;
  *rowMap = NULL;
  int32_t code = prepareLastScanBlock(reader);
  if (code != TSDB_CODE_SUCCESS) goto _error;
  SLastScanBlock* state = &reader->lastScan;
  if (!reader->resBlockInfo.pResBlock->info.lastScanCandidate) {
    return TSDB_CODE_INVALID_PARA;
  }
  if (state->pFilterBlock == NULL) {
    if (taosArrayGetSize(reader->info.pFilterInputColIds) > 0) {
      code = loadLastScanColumns(reader);
      if (code != TSDB_CODE_SUCCESS) goto _error;
    }
    code = createOneDataBlock(reader->resBlockInfo.pResBlock, false,
                               &state->pFilterBlock);
    if (code != TSDB_CODE_SUCCESS) goto _error;
  }
  int32_t count = state->hi - state->lo + 1;
  code = copyLastScanRows(reader, state->pFilterBlock, NULL, count, true,
                           false);
  if (code != TSDB_CODE_SUCCESS) goto _error;
  taosMemoryFreeClear(state->pRowMap);
  state->pRowMap = taosMemoryMalloc((size_t)count * sizeof(int32_t));
  if (state->pRowMap == NULL) {
    code = terrno;
    goto _error;
  }
  for (int32_t i = 0; i < count; ++i) state->pRowMap[i] = state->lo + i;
  *view = state->pFilterBlock;
  *rowMap = state->pRowMap;
  return TSDB_CODE_SUCCESS;
_error:
  clearLastScanBlock(reader);
  return code;
}

int32_t tsdbReaderSetLastScanCandidate(void* ptr, int32_t row) {
  STsdbReader* reader = ptr;
  if (reader == NULL) return TSDB_CODE_INVALID_PARA;
  int32_t code = setLastScanCandidate(reader, row);
  if (code != TSDB_CODE_SUCCESS) clearLastScanBlock(reader);
  return code;
}

int32_t tsdbReaderRetrieveSelectedDataBlock(void* ptr, const int32_t* rows,
                                            int32_t count,
                                            SSDataBlock** output) {
  STsdbReader* reader = ptr;
  if (reader == NULL || output == NULL) return TSDB_CODE_INVALID_PARA;
  *output = NULL;
  int32_t code = retrieveLastScanBlock(reader, rows, count, true, output);
  (void)tsdbReleaseReader(reader);
  return code;
}

/*
 * True when the reader's snapshot holds no in-memory rows and no in-memory delete records.
 * The reader refs the memtables current at snapshot time; their nRow/nDel only grow, so a
 * zero read here also held at snapshot time. Only then may a count scan skip the per-table
 * STT pass, whose sole remaining purpose would be merging in-memory data.
 */
static bool snapshotMemEmpty(STsdbReader* pReader) {
  STsdbReadSnap* pSnap = pReader->pReadSnap;
  if (pSnap == NULL) {
    return false;
  }
  if (pSnap->pMem != NULL && (pSnap->pMem->nRow > 0 || pSnap->pMem->nDel > 0)) {
    return false;
  }
  if (pSnap->pIMem != NULL && (pSnap->pIMem->nRow > 0 || pSnap->pIMem->nDel > 0)) {
    return false;
  }
  return true;
}

static int32_t doLoadSttBlockSequentially(STsdbReader* pReader) {
  int32_t              code = TSDB_CODE_SUCCESS;
  int32_t              lino = 0;
  SReaderStatus*       pStatus = NULL;
  SSttBlockReader*     pSttBlockReader = NULL;
  STableUidList*       pUidList = NULL;
  SSDataBlock*         pResBlock = NULL;
  STableBlockScanInfo* pScanInfo = NULL;

  TSDB_CHECK_NULL(pReader, code, lino, _end, TSDB_CODE_INVALID_PARA);

  pStatus = &pReader->status;
  pSttBlockReader = pStatus->fileIter.pSttBlockReader;
  pUidList = &pStatus->uidList;

  if (pStatus->uidList.numOfTables == 0) {
    goto _end;
  }

  /*
   * The sequential STT pass merges the fileset's STT blocks, in-memory rows and delete data
   * per table. A rows-only (count) scan with none of the three present could only produce
   * empty rows, yet the old code walks the whole table list once per fileset -- measured as
   * ~1.4M table visits and the dominant CPU cost of a counted supertable scan (W7 spans 81
   * filesets). Gate the skip on the reader snapshot and delete flag; the data path keeps its
   * original flow untouched.
   */
  bool canSkipMerge = !pStatus->hasDelData && snapshotMemEmpty(pReader);
  if (canSkipMerge) {
    STFileSet* pFset = pStatus->pCurrentFileset;
    bool       hasSttLevels = pFset != NULL && pFset->lvlArr != NULL && TARRAY2_SIZE(pFset->lvlArr) > 0;
    /* No STT file in this fileset: the whole walk can only produce empty rows. */
    if (!hasSttLevels) {
      pReader->cost.sttWalkSkipped += 1;
      pStatus->pTableIter = NULL;
      return TSDB_CODE_SUCCESS;
    }
  }

  /*
   * Continuation entries already have this fileset's uid set: position the cursor on the first
   * STT member at-or-after it before sweeping. On a fresh fileset the set is only built by the
   * first full open of the sweep; the advances below switch to member jumps from then on.
   */
  if (canSkipMerge && pSttBlockReader->pUidSet != NULL &&
      pSttBlockReader->uidSetFid == pStatus->pCurrentFileset->fid && pSttBlockReader->uidArr != NULL) {
    if (!moveToNextSttMember(pUidList, pStatus, pSttBlockReader, false)) {
      pReader->cost.sttWalkSkipped += 1;
      return TSDB_CODE_SUCCESS;
    }
  }

  pResBlock = pReader->resBlockInfo.pResBlock;

  while (1) {
    if (pReader->code != TSDB_CODE_SUCCESS) {
      tsdbWarn("tsdb reader is stopped ASAP, code:%s, %s", tstrerror(pReader->code), pReader->idStr);
      code = pReader->code;
      TSDB_CHECK_CODE(code, lino, _end);
    }

    // load the last data block of current table
    if (pStatus->pTableIter == NULL) {
      tsdbError("table Iter is null, invalid pScanInfo, try next table %s", pReader->idStr);
      bool hasNexTable = sttWalkAdvance(pUidList, pStatus, pSttBlockReader, canSkipMerge);
      if (!hasNexTable) {
        break;
      }

      continue;
    } else {
      pScanInfo = *(STableBlockScanInfo**)pStatus->pTableIter;
    }

    if (pReader->pIgnoreTables && taosHashGet(*pReader->pIgnoreTables, &pScanInfo->uid, sizeof(pScanInfo->uid))) {
      // reset the index in last block when handing a new file
      bool hasNexTable = sttWalkAdvance(pUidList, pStatus, pSttBlockReader, canSkipMerge);
      if (!hasNexTable) {
        break;
      }

      continue;
    }

    /*
     * A table absent from every STT file of the current fileset has nothing to merge here:
     * the per-table open would only record the no-data status. The uid set is built from the
     * complete file statistics and is only trusted when it belongs to this fileset.
     */
    if (canSkipMerge && pSttBlockReader->pUidSet != NULL &&
        pSttBlockReader->uidSetFid == pStatus->pCurrentFileset->fid &&
        NULL == tSimpleHashGet(pSttBlockReader->pUidSet, &pScanInfo->uid, sizeof(uint64_t))) {
      pReader->cost.sttWalkSkipped += 1;
      bool hasNexTable = sttWalkAdvance(pUidList, pStatus, pSttBlockReader, canSkipMerge);
      if (!hasNexTable) {
        break;
      }
      continue;
    }

    initSttBlockReader(pSttBlockReader, pScanInfo, pReader);
    code = pReader->code;
    TSDB_CHECK_CODE(code, lino, _end);

    if (!hasDataInSttBlock(pScanInfo)) {
      bool hasNexTable = sttWalkAdvance(pUidList, pStatus, pSttBlockReader, canSkipMerge);
      if (!hasNexTable) {
        break;
      }

      continue;
    }

    // if only require the total rows, no need to load data from stt file if it is clean stt blocks
    if (pReader->info.execMode == READER_EXEC_ROWS && pScanInfo->cleanSttBlocks) {
      code = buildCleanBlockFromSttFiles(pReader, pScanInfo);
      TSDB_CHECK_CODE(code, lino, _end);
      break;
    }

    int64_t st = taosGetTimestampUs();
    SBlobColInfo blobCols = blockDataGetBlobCol(pResBlock);
    while (1) {
      // no data in stt block and block, no need to proceed.
      if (!hasDataInSttBlock(pScanInfo)) {
        break;
      }

      code = buildComposedDataBlockImpl(pReader, pScanInfo, &pReader->status.fileBlockData, pSttBlockReader);
      TSDB_CHECK_CODE(code, lino, _end);

      if (pResBlock->info.rows >= pReader->resBlockInfo.capacity ||
          blockDataBlobInfoExceedLimit(&blobCols, pResBlock)) {
        break;
      }
    }

    double el = (taosGetTimestampUs() - st) / 1000.0;
    updateComposedBlockInfo(pReader, el, pScanInfo);

    if (pResBlock->info.rows > 0) {
      tsdbDebug("%p uid:%" PRIu64 ", composed data block created, brange:%" PRIu64 "-%" PRIu64 " rows:%" PRId64
                ", elapsed time:%.2f ms %s",
                pReader, pResBlock->info.id.uid, pResBlock->info.window.skey, pResBlock->info.window.ekey,
                pResBlock->info.rows, el, pReader->idStr);
      break;
    }

    // current table is exhausted, let's try next table
    bool hasNexTable = sttWalkAdvance(pUidList, pStatus, pSttBlockReader, canSkipMerge);
    if (!hasNexTable) {
      break;
    }
  }

_end:
  if (code != TSDB_CODE_SUCCESS) {
    tsdbError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

// current active data block not overlap with the stt-files/stt-blocks
static bool notOverlapWithFiles(SFileDataBlockInfo* pBlockInfo, STableBlockScanInfo* pScanInfo, bool asc) {
  if ((!hasDataInSttBlock(pScanInfo)) || (pScanInfo->cleanSttBlocks == true)) {
    return true;
  } else {
    int64_t keyInStt = pScanInfo->sttKeyInfo.nextProcKey.ts;
    return (asc && pBlockInfo->lastKey < keyInStt) || (!asc && pBlockInfo->firstKey > keyInStt);
  }
}

static int32_t doBuildDataBlock(STsdbReader* pReader) {
  int32_t              code = TSDB_CODE_SUCCESS;
  int32_t              lino = 0;
  SReaderStatus*       pStatus = NULL;
  SDataBlockIter*      pBlockIter = NULL;
  STableBlockScanInfo* pScanInfo = NULL;
  SFileDataBlockInfo*  pBlockInfo = NULL;
  SSttBlockReader*     pSttBlockReader = NULL;
  TSDBKEY              keyInBuf;
  bool                 asc = false;

  TSDB_CHECK_NULL(pReader, code, lino, _end, TSDB_CODE_INVALID_PARA);

  pStatus = &pReader->status;
  pBlockIter = &pStatus->blockIter;
  pSttBlockReader = pReader->status.fileIter.pSttBlockReader;
  asc = ASCENDING_TRAVERSE(pReader->info.order);

  code = getCurrentBlockInfo(pBlockIter, &pBlockInfo, pReader->idStr);
  TSDB_CHECK_CODE(code, lino, _end);

  if (pReader->pIgnoreTables && taosHashGet(*pReader->pIgnoreTables, &pBlockInfo->uid, sizeof(pBlockInfo->uid))) {
    setBlockAllDumped(&pStatus->fBlockDumpInfo, pBlockInfo->lastKey, pReader->info.order);
    goto _end;
  }

  code = pReader->code;
  TSDB_CHECK_CODE(code, lino, _end);

  /*
   * The block iterator yields blocks in ascending uid order within one fileset, and the reader
   * keeps the query's uids sorted with their scan-info pointers aligned. Resolve the block's
   * table by advancing one cursor; a miss (descending scan, rewind, foreign uid) falls back to
   * the hash so semantics are unchanged.
   */
  int32_t cursorCode = TSDB_CODE_NOT_FOUND;
  if (pReader->status.uidList.tableScanInfoList != NULL && pReader->status.uidList.tableUidList != NULL) {
    SReaderStatus* st = &pReader->status;
    int32_t        n = st->uidList.numOfTables;
    int32_t        fid = st->pCurrentFileset != NULL ? st->pCurrentFileset->fid : -1;
    if (!st->uidCursorValid || st->uidCursorFid != fid) {
      st->uidCursor = 0;
      st->uidCursorFid = fid;
      st->uidCursorValid = true;
    }
    int32_t i = st->uidCursor;
    if (i < 0) i = 0;
    while (i < n && st->uidList.tableUidList[i] < pBlockInfo->uid) {
      ++i;
    }
    st->uidCursor = i;
    if (i < n && st->uidList.tableUidList[i] == pBlockInfo->uid) {
      pScanInfo = st->uidList.tableScanInfoList[i];
      cursorCode = TSDB_CODE_SUCCESS;
    }
  }
  if (cursorCode != TSDB_CODE_SUCCESS) {
    code = getTableBlockScanInfo(pReader->status.pTableMap, pBlockInfo->uid, &pScanInfo, pReader->idStr);
    TSDB_CHECK_CODE(code, lino, _end);
  }

  const STimeWindow* pWin = tableScanWindow(pReader, pScanInfo);
  if ((asc && pBlockInfo->firstKey > pWin->ekey) || (!asc && pBlockInfo->lastKey < pWin->skey)) {
    setBlockAllDumped(&pStatus->fBlockDumpInfo, pBlockInfo->lastKey, pReader->info.order);
    goto _end;
  }

  if ((pScanInfo->sttKeyInfo.status == STT_FILE_READER_UNINIT) || (pSttBlockReader->uid != pScanInfo->uid)) {
    initSttBlockReader(pSttBlockReader, pScanInfo, pReader);
    code = pReader->code;
    TSDB_CHECK_CODE(code, lino, _end);
  }

  code = getCurrentKeyInBuf(pScanInfo, pReader, &keyInBuf);
  TSDB_CHECK_CODE(code, lino, _end);
  bool load = false;
  bool probe = false;
  bool independent = false;
  code = fileBlockShouldLoad(pReader, pBlockInfo, pScanInfo, keyInBuf, &load,
                             &probe, &independent);
  TSDB_CHECK_CODE(code, lino, _end);
  if (load) {
    // Only retire a file block when no buffered source needs to precede it.
    if (independent && pReader->bFilesetDelimited && pReader->notifyFn &&
        pReader->type == TIMEWINDOW_RANGE_CONTAINED &&
        !pStatus->bProcMemPreFileset && !hasDataInSttBlock(pScanInfo) &&
        keyInBuf.ts == TSKEY_INITIAL_VAL) {
      STsdReaderNotifyInfo info = {0};
      info.fileRange.window.skey = pBlockInfo->firstKey;
      info.fileRange.window.ekey = pBlockInfo->lastKey;
      pReader->notifyFn(TSD_READER_CHECK_FILE_BLOCK, &info,
                        pReader->notifyParam);
      if (info.fileRange.skip) {
        setBlockAllDumped(&pStatus->fBlockDumpInfo, pBlockInfo->lastKey,
                          pReader->info.order);
        goto _end;
      }
    }
    code = doLoadFileBlockData(pReader, pBlockIter, pScanInfo->uid);
    TSDB_CHECK_CODE(code, lino, _end);

    // build composed data block
    code = buildComposedDataBlock(pReader);
    TSDB_CHECK_CODE(code, lino, _end);
  } else if (bufferDataInFileBlockGap(keyInBuf, pBlockInfo, pScanInfo, pReader->info.order)) {
    // data in memory that are earlier than current file block and stt blocks
    // rows in buffer should be less than the file block in asc, greater than file block in desc
    int64_t endKey = getBoarderKeyInFiles(pBlockInfo, pScanInfo, pReader->info.order);
    code = buildDataBlockFromBuf(pReader, pScanInfo, endKey);
    TSDB_CHECK_CODE(code, lino, _end);
  } else {
    if (notOverlapWithFiles(pBlockInfo, pScanInfo, asc)) {
      int64_t keyInStt = pScanInfo->sttKeyInfo.nextProcKey.ts;

      // make sure the pSttBlock match the current data block
      // actually the pSttBlockReader may not fit current data block, but 
      // it's OK since we only need the clean datablock or clean stt block.
      initSttBlockReader(pSttBlockReader, pScanInfo, pReader);
      code = pReader->code;
      TSDB_CHECK_CODE(code, lino, _end);

      if ((!hasDataInSttBlock(pScanInfo)) || (asc && pBlockInfo->lastKey < keyInStt) ||
          (!asc && pBlockInfo->firstKey > keyInStt)) {
        // the stt blocks may located in the gap of different data block, but the whole sttRange may overlap with the
        // data block, so the overlap check is invalid actually.
        if (probe) {
          code = buildLastScanBlockHeader(pReader, pScanInfo, pBlockInfo);
        } else {
          code = buildCleanBlockFromDataFiles(pReader, pScanInfo, pBlockInfo,
                                              pBlockIter->index);
        }
        TSDB_CHECK_CODE(code, lino, _end);
      } else {  // clean stt block
        TSDB_CHECK_CONDITION((pReader->info.execMode == READER_EXEC_ROWS) && (pSttBlockReader->mergeTree.pIter == NULL),
                             code, lino, _end, TSDB_CODE_INTERNAL_ERROR);
        code = buildCleanBlockFromSttFiles(pReader, pScanInfo);
        TSDB_CHECK_CODE(code, lino, _end);
      }
    } else {
      resetFileBlockData(pReader);

      SSDataBlock* pResBlock = pReader->resBlockInfo.pResBlock;

      tsdbDebug("load data in stt block firstly %s", pReader->idStr);
      int64_t st = taosGetTimestampUs();

      SBlobColInfo blobCols = blockDataGetBlobCol(pResBlock);

      // let's load data from stt files, make sure clear the cleanStt block flag before load the data from stt files
      initSttBlockReader(pSttBlockReader, pScanInfo, pReader);
      code = pReader->code;
      TSDB_CHECK_CODE(code, lino, _end);

      // no data in stt block, no need to proceed.
      while (hasDataInSttBlock(pScanInfo)) {
        TSDB_CHECK_CONDITION(pScanInfo->sttKeyInfo.status == STT_FILE_HAS_DATA, code, lino, _end,
                             TSDB_CODE_INTERNAL_ERROR);

        code = buildComposedDataBlockImpl(pReader, pScanInfo, &pReader->status.fileBlockData, pSttBlockReader);
        TSDB_CHECK_CODE(code, lino, _end);

        if (pResBlock->info.rows >= pReader->resBlockInfo.capacity ||
            blockDataBlobInfoExceedLimit(&blobCols, pResBlock)) {
          break;
        }

        // data in stt now overlaps with current active file data block, need to composed with file data block.
        SRowKey* pSttKey = getCurrentKeyInSttBlock(pSttBlockReader);
        if ((pSttKey->ts >= pBlockInfo->firstKey && asc) || (pSttKey->ts <= pBlockInfo->lastKey && (!asc))) {
          tsdbDebug("%p lastKeyInStt:%" PRId64 ", overlap with file block, brange:%" PRId64 "-%" PRId64 " %s", pReader,
                    pSttKey->ts, pBlockInfo->firstKey, pBlockInfo->lastKey, pReader->idStr);
          break;
        }
      }

      double el = (taosGetTimestampUs() - st) / 1000.0;
      updateComposedBlockInfo(pReader, el, pScanInfo);

      if (pResBlock->info.rows > 0) {
        tsdbDebug("%p uid:%" PRIu64 ", composed data block created, brange:%" PRIu64 "-%" PRIu64 " rows:%" PRId64
                  ", elapsed time:%.2f ms %s",
                  pReader, pResBlock->info.id.uid, pResBlock->info.window.skey, pResBlock->info.window.ekey,
                  pResBlock->info.rows, el, pReader->idStr);
      }
    }
  }

  code = pReader->code;
  TSDB_CHECK_CODE(code, lino, _end);

_end:
  if (code != TSDB_CODE_SUCCESS) {
    tsdbError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

static int32_t buildBlockFromBufferSeqForPreFileset(STsdbReader* pReader, int64_t endKey) {
  int32_t        code = TSDB_CODE_SUCCESS;
  int32_t        lino = 0;
  SReaderStatus* pStatus = NULL;

  TSDB_CHECK_NULL(pReader, code, lino, _end, TSDB_CODE_INVALID_PARA);

  pStatus = &pReader->status;

  tsdbDebug("seq load data blocks from cache that precedes fileset %d, %s", pReader->status.pCurrentFileset->fid,
            pReader->idStr);

  if (!pStatus->hasDelData && snapshotMemEmpty(pReader) &&
      pReader->resBlockInfo.pResBlock->info.rows == 0) {
    pStatus->pProcMemTableIter = NULL;
    pStatus->procMemUidList.currentIndex = pStatus->uidList.numOfTables;
    return TSDB_CODE_SUCCESS;
  }

  while (1) {
    if (pReader->code != TSDB_CODE_SUCCESS) {
      tsdbWarn("tsdb reader is stopped ASAP, code:%s, %s", tstrerror(pReader->code), pReader->idStr);
      code = pReader->code;
      TSDB_CHECK_CODE(code, lino, _end);
    }

    STableBlockScanInfo** pBlockScanInfo = pStatus->pProcMemTableIter;
    if (pReader->pIgnoreTables &&
        taosHashGet(*pReader->pIgnoreTables, &(*pBlockScanInfo)->uid, sizeof((*pBlockScanInfo)->uid))) {
      bool hasNexTable = moveToNextTableForPreFileSetMem(pStatus);
      if (!hasNexTable) {
        break;
      }
      continue;
    }

    code = initMemDataIterator(*pBlockScanInfo, pReader);
    TSDB_CHECK_CODE(code, lino, _end);

    /* Nothing to rebuild without delete data: the skyline only filters deleted rows. */
    if (pReader->status.hasDelData) {
      code = initDelSkylineIterator(*pBlockScanInfo, pReader->info.order, &pReader->cost);
      TSDB_CHECK_CODE(code, lino, _end);
    }

    code = buildDataBlockFromBuf(pReader, *pBlockScanInfo, endKey);
    TSDB_CHECK_CODE(code, lino, _end);

    if (pReader->resBlockInfo.pResBlock->info.rows > 0) {
      break;
    }

    // current table is exhausted, let's try next table
    bool hasNexTable = moveToNextTableForPreFileSetMem(pStatus);
    if (!hasNexTable) {
      break;
    }
  }

_end:
  if (code != TSDB_CODE_SUCCESS) {
    tsdbError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

static int32_t buildBlockFromBufferSequentially(STsdbReader* pReader, int64_t endKey) {
  int32_t        code = TSDB_CODE_SUCCESS;
  int32_t        lino = 0;
  SReaderStatus* pStatus = NULL;
  STableUidList* pUidList = NULL;

  TSDB_CHECK_NULL(pReader, code, lino, _end, TSDB_CODE_INVALID_PARA);

  pStatus = &pReader->status;
  pUidList = &pStatus->uidList;

  tsdbDebug("seq load data blocks from cache, %s", pReader->idStr);

  if (!pStatus->hasDelData && snapshotMemEmpty(pReader) &&
      pReader->resBlockInfo.pResBlock->info.rows == 0) {
    pStatus->pTableIter = NULL;
    pUidList->currentIndex = pStatus->uidList.numOfTables;
    return TSDB_CODE_SUCCESS;
  }

  while (1) {
    if (pReader->code != TSDB_CODE_SUCCESS) {
      tsdbWarn("tsdb reader is stopped ASAP, code:%s, %s", tstrerror(pReader->code), pReader->idStr);
      code = pReader->code;
      TSDB_CHECK_CODE(code, lino, _end);
    }

    STableBlockScanInfo** pBlockScanInfo = pStatus->pTableIter;
    if (pBlockScanInfo == NULL || *pBlockScanInfo == NULL) {
      break;
    }

    if (pReader->pIgnoreTables &&
        taosHashGet(*pReader->pIgnoreTables, &(*pBlockScanInfo)->uid, sizeof((*pBlockScanInfo)->uid))) {
      bool hasNexTable = moveToNextTable(pUidList, pStatus);
      if (!hasNexTable) {
        break;
      }
      continue;
    }

    code = initMemDataIterator(*pBlockScanInfo, pReader);
    TSDB_CHECK_CODE(code, lino, _end);

    /* Nothing to rebuild without delete data: the skyline only filters deleted rows. */
    if (pReader->status.hasDelData) {
      code = initDelSkylineIterator(*pBlockScanInfo, pReader->info.order, &pReader->cost);
      TSDB_CHECK_CODE(code, lino, _end);
    }

    code = buildDataBlockFromBuf(pReader, *pBlockScanInfo, endKey);
    TSDB_CHECK_CODE(code, lino, _end);

    if (pReader->resBlockInfo.pResBlock->info.rows > 0) {
      break;
    }

    // current table is exhausted, let's try next table
    bool hasNexTable = moveToNextTable(pUidList, pStatus);
    if (!hasNexTable) {
      break;
    }
  }

_end:
  if (code != TSDB_CODE_SUCCESS) {
    tsdbError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

// set the correct start position in case of the first/last file block, according to the query time window
static int32_t initBlockDumpInfo(STsdbReader* pReader, SDataBlockIter* pBlockIter) {
  int32_t             code = TSDB_CODE_SUCCESS;
  int32_t             lino = 0;
  SFileDataBlockInfo* pBlockInfo = NULL;
  SReaderStatus*      pStatus = NULL;
  SFileBlockDumpInfo* pDumpInfo = NULL;

  TSDB_CHECK_NULL(pReader, code, lino, _end, TSDB_CODE_INVALID_PARA);

  pStatus = &pReader->status;
  pDumpInfo = &pStatus->fBlockDumpInfo;

  code = getCurrentBlockInfo(pBlockIter, &pBlockInfo, pReader->idStr);
  if (code == TSDB_CODE_SUCCESS) {
    pDumpInfo->totalRows = pBlockInfo->numRow;
    pDumpInfo->rowIndex = ASCENDING_TRAVERSE(pReader->info.order) ? 0 : pBlockInfo->numRow - 1;
  } else {
    pDumpInfo->totalRows = 0;
    pDumpInfo->rowIndex = 0;
    code = TSDB_CODE_SUCCESS;
  }

  pDumpInfo->allDumped = false;

_end:
  if (code != TSDB_CODE_SUCCESS) {
    tsdbError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

static int32_t initForFirstBlockInFile(STsdbReader* pReader, SDataBlockIter* pBlockIter) {
  int32_t      code = TSDB_CODE_SUCCESS;
  int32_t      lino = 0;
  SBlockNumber num = {0};
  SArray*      pTableList = NULL;

  pTableList = taosArrayInit(40, POINTER_BYTES);
  TSDB_CHECK_NULL(pTableList, code, lino, _end, terrno);

  code = moveToNextFile(pReader, &num, pTableList);
  TSDB_CHECK_CODE(code, lino, _end);

  // all data files are consumed, try data in buffer
  if (num.numOfBlocks + num.numOfSttFiles == 0) {
    pReader->status.loadFromFile = false;
    goto _end;
  }

  // initialize the block iterator for a new fileset
  if (num.numOfBlocks > 0) {
    code = initBlockIterator(pReader, pBlockIter, num.numOfBlocks, pTableList);
    TSDB_CHECK_CODE(code, lino, _end);
  } else {  // no block data, only last block exists
    resetFileBlockData(pReader);
    code = resetDataBlockIterator(pBlockIter, pReader->info.order, shouldFreePkBuf(&pReader->suppInfo), pReader->idStr);
    TSDB_CHECK_CODE(code, lino, _end);

    code = resetTableListIndex(&pReader->status, pReader->idStr);
    TSDB_CHECK_CODE(code, lino, _end);
  }

  code = initBlockDumpInfo(pReader, pBlockIter);
  TSDB_CHECK_CODE(code, lino, _end);

_end:
  if (code != TSDB_CODE_SUCCESS) {
    tsdbError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  if (pTableList) {
    taosArrayDestroy(pTableList);
  }
  return code;
}

static int32_t prepareLogicalScanFile(STsdbReader* reader) {
  reader->logicalScanFilePending = reader->info.cacheLogicalScan && !reader->logicalScanStarted &&
                                   reader->type == TIMEWINDOW_RANGE_CONTAINED && !reader->groupReader &&
                                   !reader->bFilesetDelimited &&
                                   !atomic_load_8(&reader->pTsdb->scanBlockCacheDisabled);
  if (reader->logicalScanFilePending) return TSDB_CODE_SUCCESS;
  return initForFirstBlockInFile(reader, &reader->status.blockIter);
}

static bool fileBlockPartiallyRead(SFileBlockDumpInfo* pDumpInfo, bool asc) {
  return (!pDumpInfo->allDumped) &&
         ((pDumpInfo->rowIndex > 0 && asc) || (pDumpInfo->rowIndex < (pDumpInfo->totalRows - 1) && (!asc)));
}

typedef enum {
  TSDB_READ_RETURN = 0x1,
  TSDB_READ_CONTINUE = 0x2,
} ERetrieveType;

static int32_t doReadDataFromSttFiles(STsdbReader* pReader, ERetrieveType* pReturnType) {
  int32_t         code = TSDB_CODE_SUCCESS;
  int32_t         lino = 0;
  SSDataBlock*    pResBlock = NULL;
  SDataBlockIter* pBlockIter = NULL;

  TSDB_CHECK_NULL(pReader, code, lino, _end, TSDB_CODE_INVALID_PARA);
  TSDB_CHECK_NULL(pReturnType, code, lino, _end, TSDB_CODE_INVALID_PARA);

  pResBlock = pReader->resBlockInfo.pResBlock;
  pBlockIter = &pReader->status.blockIter;

  *pReturnType = TSDB_READ_RETURN;

  tsdbDebug("seq load data blocks from stt files %s", pReader->idStr);

  while (1) {
    code = doLoadSttBlockSequentially(pReader);
    TSDB_CHECK_CODE(code, lino, _end);

    if (pResBlock->info.rows > 0) {
      goto _end;
    }

    // all data blocks are checked in this stt file, now let's try the next file set
    TSDB_CHECK_CONDITION(pReader->status.pTableIter == NULL, code, lino, _end, TSDB_CODE_INTERNAL_ERROR);

    code = initForFirstBlockInFile(pReader, pBlockIter);
    TSDB_CHECK_CODE(code, lino, _end);

    // all the data files are completely checked
    if (pReader->status.loadFromFile == false) {
      goto _end;
    }

    if (pReader->status.bProcMemPreFileset) {
      code = buildFromPreFilesetBuffer(pReader);
      TSDB_CHECK_CODE(code, lino, _end);
      if (pResBlock->info.rows > 0) {
        pReader->status.processingMemPreFileSet = true;
        goto _end;
      }
    }

    if (pBlockIter->numOfBlocks > 0) {  // there are data blocks existed.
      *pReturnType = TSDB_READ_CONTINUE;
      goto _end;
    } else {  // all blocks in data file are checked, let's check the data in stt-files
      code = resetTableListIndex(&pReader->status, pReader->idStr);
      TSDB_CHECK_CODE(code, lino, _end);
    }
  }

_end:
  if (code != TSDB_CODE_SUCCESS) {
    tsdbError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

static int32_t buildBlockFromFiles(STsdbReader* pReader) {
  int32_t             code = TSDB_CODE_SUCCESS;
  int32_t             lino = 0;
  SDataBlockIter*     pBlockIter = NULL;
  SSDataBlock*        pResBlock = NULL;
  SFileBlockDumpInfo* pDumpInfo = NULL;
  SBlockData*         pBlockData = NULL;
  const char*         id = NULL;
  bool                asc = false;

  TSDB_CHECK_NULL(pReader, code, lino, _end, TSDB_CODE_INVALID_PARA);

  asc = ASCENDING_TRAVERSE(pReader->info.order);

  pBlockIter = &pReader->status.blockIter;
  pResBlock = pReader->resBlockInfo.pResBlock;
  pDumpInfo = &pReader->status.fBlockDumpInfo;
  pBlockData = &pReader->status.fileBlockData;
  id = pReader->idStr;

  if (pBlockIter->numOfBlocks == 0) {
    // let's try to extract data from stt files.
    ERetrieveType type = 0;
    code = doReadDataFromSttFiles(pReader, &type);
    TSDB_CHECK_CODE(code, lino, _end);
    if (type == TSDB_READ_RETURN) {
      goto _end;
    }

    code = doBuildDataBlock(pReader);
    TSDB_CHECK_CODE(code, lino, _end);
    if (pResBlock->info.rows > 0) {
      goto _end;
    }
  }

  while (1) {
    if (fileBlockPartiallyRead(pDumpInfo, asc)) {  // file data block is partially loaded
      code = buildComposedDataBlock(pReader);
      TSDB_CHECK_CODE(code, lino, _end);
    } else {
      // current block are exhausted, try the next file block
      if (pDumpInfo->allDumped) {
        // try next data block in current file
        bool hasNext = blockIteratorNext(&pReader->status.blockIter);
        if (hasNext) {  // check for the next block in the block accessed order list
          code = initBlockDumpInfo(pReader, pBlockIter);
          TSDB_CHECK_CODE(code, lino, _end);
        } else {
          // all data blocks in files are checked, let's check the data in last files.
          // data blocks in current file are exhausted, let's try the next file now
          retainHistoryBlock(pReader);
          releaseSharedFileBlock(pReader);
          if (pBlockData->uid != 0) {
            tBlockDataClear(pBlockData);
          }

          tBlockDataReset(pBlockData);
          code = resetDataBlockIterator(pBlockIter, pReader->info.order, shouldFreePkBuf(&pReader->suppInfo), id);
          TSDB_CHECK_CODE(code, lino, _end);

          code = resetTableListIndex(&pReader->status, id);
          TSDB_CHECK_CODE(code, lino, _end);

          ERetrieveType type = 0;
          code = doReadDataFromSttFiles(pReader, &type);
          TSDB_CHECK_CODE(code, lino, _end);
          if (type == TSDB_READ_RETURN) {
            break;
          }
        }
      }

      code = doBuildDataBlock(pReader);
      TSDB_CHECK_CODE(code, lino, _end);
    }

    if (pResBlock->info.rows > 0) {
      break;
    }
  }

_end:
  if (code != TSDB_CODE_SUCCESS) {
    tsdbError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

static void getTsdbByRetentions(SVnode* pVnode, SQueryTableDataCond* pCond, SRetention* retentions, const char* idStr,
                                int8_t* pLevel, STsdb** pTsdb) {
  if (pTsdb == NULL) {
    return;
  }

  *pTsdb = NULL;
#if 0
  if (VND_IS_RSMA(pVnode) && !pCond->skipRollup) {
    int8_t  level = 0;
    int8_t  precision = pVnode->config.tsdbCfg.precision;
    int64_t now = taosGetTimestamp(precision);
    int64_t offset = tsQueryRsmaTolerance * ((precision == TSDB_TIME_PRECISION_MILLI)   ? 1L
                                             : (precision == TSDB_TIME_PRECISION_MICRO) ? 1000L
                                                                                        : 1000000L);

    for (int32_t i = 0; i < TSDB_RETENTION_MAX; ++i) {
      SRetention* pRetention = retentions + level;
      if (pRetention->keep <= 0) {
        if (level > 0) {
          --level;
        }
        break;
      }
      if ((now - pRetention->keep) <= (pCond->twindows.skey + offset)) {
        break;
      }
      ++level;
    }

    const char* str = (idStr != NULL) ? idStr : "";

    if (level == TSDB_RETENTION_L0) {
      *pLevel = TSDB_RETENTION_L0;
      tsdbDebug("vgId:%d, rsma level %d is selected to query %s", TD_VID(pVnode), TSDB_RETENTION_L0, str);
      *pTsdb = VND_RSMA0(pVnode);
      return;
    } else if (level == TSDB_RETENTION_L1) {
      *pLevel = TSDB_RETENTION_L1;
      tsdbDebug("vgId:%d, rsma level %d is selected to query %s", TD_VID(pVnode), TSDB_RETENTION_L1, str);
      *pTsdb = VND_RSMA1(pVnode);
      return;
    } else {
      *pLevel = TSDB_RETENTION_L2;
      tsdbDebug("vgId:%d, rsma level %d is selected to query %s", TD_VID(pVnode), TSDB_RETENTION_L2, str);
      *pTsdb = VND_RSMA2(pVnode);
      return;
    }
  }
#endif
  *pTsdb = VND_TSDB(pVnode);
}

// -1 means the user did not specify an end version, so the vnode's current
// maximum applies; an explicit version is never allowed above it.
static int64_t clipEndVersion(int64_t endVersion, int64_t appliedVersion) {
  if (endVersion == -1 || endVersion > appliedVersion) {
    return appliedVersion;
  }
  return endVersion;
}

SVersionRange getQueryVerRange(SVnode* pVnode, SQueryTableDataCond* pCond) {
  int64_t startVer = (pCond->startVersion == -1) ? 0 : pCond->startVersion;
  int64_t endVer = clipEndVersion(pCond->endVersion, pVnode->state.applied);

  return (SVersionRange){.minVer = startVer, .maxVer = endVer};
}

// Return the next external-reader step without performing phase setup. The
// two orders are separate tables so LEGACY cannot inherit MAIN_FIRST
// transitions.
EContentData tsdbReaderNextExternalStep(bool mainFirst,
                                        EContentData currentStep) {
  static const EContentData kNextStep[2][EXTERNAL_ROWS_DONE + 1] = {
      // LEGACY: INIT -> PREV -> MAIN -> NEXT -> DONE
      {[EXTERNAL_ROWS_INIT] = EXTERNAL_ROWS_PREV,
       [EXTERNAL_ROWS_PREV] = EXTERNAL_ROWS_MAIN,
       [EXTERNAL_ROWS_MAIN] = EXTERNAL_ROWS_NEXT,
       [EXTERNAL_ROWS_NEXT] = EXTERNAL_ROWS_DONE,
       [EXTERNAL_ROWS_DONE] = EXTERNAL_ROWS_DONE},
      // MAIN_FIRST: INIT -> MAIN -> NEXT -> PREV -> DONE
      {[EXTERNAL_ROWS_INIT] = EXTERNAL_ROWS_MAIN,
       [EXTERNAL_ROWS_MAIN] = EXTERNAL_ROWS_NEXT,
       [EXTERNAL_ROWS_NEXT] = EXTERNAL_ROWS_PREV,
       [EXTERNAL_ROWS_PREV] = EXTERNAL_ROWS_DONE,
       [EXTERNAL_ROWS_DONE] = EXTERNAL_ROWS_DONE},
  };

  // Preserve the former switch default before indexing the transition table.
  if ((uint32_t)currentStep > (uint32_t)EXTERNAL_ROWS_DONE) {
    return EXTERNAL_ROWS_DONE;
  }
  return kNextStep[mainFirst][currentStep];
}

// True when the early-stopped step is the last step of the active ordering,
// i.e. the state machine can finish now instead of waiting for the next
// tsdbNextDataBlock2 call to discover the following step is empty.
static bool isLastExternalStep(bool mainFirst, EContentData step) {
  return tsdbReaderNextExternalStep(mainFirst, step) == EXTERNAL_ROWS_DONE;
}

// LEGACY blocks remain MAIN; MAIN_FIRST exposes its active scan segment.
int8_t tsdbReaderExternalStepPhase(bool mainFirst,
                                   EContentData currentStep) {
  if (!mainFirst) {
    return SCAN_PHASE_MAIN;
  }
  if (currentStep == EXTERNAL_ROWS_NEXT) {
    return SCAN_PHASE_NEXT;
  }
  if (currentStep == EXTERNAL_ROWS_PREV) {
    return SCAN_PHASE_PREV;
  }
  return SCAN_PHASE_MAIN;
}

// The first and last side readers follow the main traversal direction. For
// MAIN_FIRST the main direction is ASC, so they are PREV/DESC and NEXT/ASC.
void tsdbReaderInitExternalConds(const SQueryTableDataCond* pMainCond,
                                 SQueryTableDataCond* pFirstCond,
                                 SQueryTableDataCond* pLastCond) {
  *pFirstCond = *pMainCond;
  *pLastCond = *pMainCond;
  if (pMainCond->order == TSDB_ORDER_ASC) {
    pFirstCond->twindows = pMainCond->extTwindows[0];
    pFirstCond->order = TSDB_ORDER_DESC;
    pLastCond->twindows = pMainCond->extTwindows[1];
  } else {
    pFirstCond->twindows = pMainCond->extTwindows[1];
    pFirstCond->order = TSDB_ORDER_ASC;
    pLastCond->twindows = pMainCond->extTwindows[0];
  }
}

// Pin all phase readers to the same applied-version upper bound. An explicit
// lower end version remains unchanged.
void tsdbReaderPinEndVersion(SQueryTableDataCond* pCond,
                             int64_t appliedVersion) {
  pCond->endVersion = clipEndVersion(pCond->endVersion, appliedVersion);
}

static int32_t reverseSearchStartPos(const SArray* pDelList, int32_t index, int64_t key, bool asc, int32_t* start) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  size_t  num = 0;

  num = taosArrayGetSize(pDelList);
  *start = index;

  if (asc) {
    if (*start >= num - 1) {
      *start = num - 1;
    }

    TSDBKEY* p = taosArrayGet(pDelList, *start);
    TSDB_CHECK_NULL(p, code, lino, _end, TSDB_CODE_INVALID_PARA);

    while (p->ts >= key && *start > 0) {
      *start -= 1;
    }
  } else {
    if (index <= 0) {
      *start = 0;
    }

    TSDBKEY* p = taosArrayGet(pDelList, *start);
    TSDB_CHECK_NULL(p, code, lino, _end, TSDB_CODE_INVALID_PARA);

    while (p->ts <= key && *start < num - 1) {
      *start += 1;
    }
  }

_end:
  if (code != TSDB_CODE_SUCCESS) {
    tsdbError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

int32_t hasBeenDropped(const SArray* pDelList, int32_t* index, int64_t key, int64_t ver, int32_t order,
                       SVersionRange* pVerRange, bool hasPk, bool* dropped) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  size_t  num = 0;
  int32_t step = 0;
  bool    asc = false;

  *dropped = false;

  if (pDelList == NULL || (TARRAY_SIZE(pDelList) == 0)) {
    goto _end;
  }

  num = taosArrayGetSize(pDelList);
  asc = ASCENDING_TRAVERSE(order);
  step = asc ? 1 : -1;

  if (hasPk) {  // handle the case where duplicated timestamps existed.
    code = reverseSearchStartPos(pDelList, *index, key, asc, index);
    TSDB_CHECK_CODE(code, lino, _end);
  }

  if (asc) {
    if (*index >= num - 1) {
      TSDBKEY* last = taosArrayGetLast(pDelList);
      if (last == NULL) {
        goto _end;
      }

      if (key > last->ts) {
        goto _end;
      } else if (key == last->ts) {
        TSDBKEY* prev = taosArrayGet(pDelList, num - 2);
        if (prev == NULL) {
          goto _end;
        }

        *dropped = (prev->version >= ver && prev->version <= pVerRange->maxVer && prev->version >= pVerRange->minVer);
      }
    } else {
      TSDBKEY* pCurrent = taosArrayGet(pDelList, *index);
      TSDBKEY* pNext = taosArrayGet(pDelList, (*index) + 1);
      if (pCurrent == NULL || pNext == NULL) {
        goto _end;
      }

      if (key < pCurrent->ts) {
        goto _end;
      }

      if (pCurrent->ts <= key && pNext->ts >= key && pCurrent->version >= ver &&
          pVerRange->maxVer >= pCurrent->version) {
        *dropped = true;
        goto _end;
      }

      while (pNext->ts <= key && (*index) < num - 1) {
        (*index) += 1;

        if ((*index) < num - 1) {
          pCurrent = taosArrayGet(pDelList, *index);
          pNext = taosArrayGet(pDelList, (*index) + 1);
          if (pCurrent == NULL || pNext == NULL) {
            break;
          }

          // it is not a consecutive deletion range, ignore it
          if (pCurrent->version == 0 && pNext->version > 0) {
            continue;
          }

          if (pCurrent->ts <= key && pNext->ts >= key && pCurrent->version >= ver &&
              pVerRange->maxVer >= pCurrent->version) {
            *dropped = true;
            break;
          }
        }
      }
    }
  } else {
    if (*index <= 0) {
      TSDBKEY* pFirst = taosArrayGet(pDelList, 0);
      if (pFirst == NULL) {
        goto _end;
      }

      if (key < pFirst->ts) {
        goto _end;
      } else if (key == pFirst->ts) {
        *dropped = pFirst->version >= ver;
      } else {
        tsdbError("unexpected error, key:%" PRId64 ", first:%" PRId64, key, pFirst->ts);
      }
    } else {
      TSDBKEY* pCurrent = taosArrayGet(pDelList, *index);
      TSDBKEY* pPrev = taosArrayGet(pDelList, (*index) - 1);
      if (pCurrent == NULL || pPrev == NULL) {
        goto _end;
      }

      if (key > pCurrent->ts) {
        goto _end;
      }

      if (pPrev->ts <= key && pCurrent->ts >= key && pPrev->version >= ver) {
        *dropped = true;
        goto _end;
      }

      while (pPrev->ts >= key && (*index) > 1) {
        (*index) += step;

        if ((*index) >= 1) {
          pCurrent = taosArrayGet(pDelList, *index);
          pPrev = taosArrayGet(pDelList, (*index) - 1);
          if (pCurrent == NULL || pPrev == NULL) {
            break;
          }

          // it is not a consecutive deletion range, ignore it
          if (pCurrent->version > 0 && pPrev->version == 0) {
            continue;
          }

          if (pPrev->ts <= key && pCurrent->ts >= key && pPrev->version >= ver) {
            *dropped = true;
            break;
          }
        }
      }
    }
  }

_end:
  if (code != TSDB_CODE_SUCCESS) {
    tsdbError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

FORCE_INLINE int32_t getValidMemRow(SIterInfo* pIter, const SArray* pDelList, STsdbReader* pReader, TSDBROW** pRes) {
  int32_t  code = TSDB_CODE_SUCCESS;
  int32_t  lino = 0;
  int32_t  order = 0;
  TSDBROW* pRow = NULL;
  TSDBKEY  key;

  TSDB_CHECK_NULL(pIter, code, lino, _end, TSDB_CODE_INVALID_PARA);
  TSDB_CHECK_NULL(pRes, code, lino, _end, TSDB_CODE_INVALID_PARA);

  *pRes = NULL;

  if (!pIter->hasVal) {
    goto _end;
  }

  TSDB_CHECK_NULL(pReader, code, lino, _end, TSDB_CODE_INVALID_PARA);
  order = pReader->info.order;
  pRow = tsdbTbDataIterGet(pIter->iter);

  TSDBROW_INIT_KEY(pRow, key);
  if (outOfTimeWindow(key.ts, &pIter->window)) {
    pIter->hasVal = false;
    goto _end;
  }

  // it is a valid data version
  if (key.version <= pReader->info.verRange.maxVer && key.version >= pReader->info.verRange.minVer) {
    if (pDelList == NULL || TARRAY_SIZE(pDelList) == 0) {
      *pRes = pRow;
      goto _end;
    } else {
      bool dropped = false;
      code = hasBeenDropped(pDelList, &pIter->index, key.ts, key.version, order, &pReader->info.verRange,
                            pReader->suppInfo.numOfPks > 0, &dropped);
      TSDB_CHECK_CODE(code, lino, _end);
      if (!dropped) {
        *pRes = pRow;
        goto _end;
      }
    }
  }

  while (1) {
    pIter->hasVal = tsdbTbDataIterNext(pIter->iter);
    if (!pIter->hasVal) {
      goto _end;
    }

    pRow = tsdbTbDataIterGet(pIter->iter);

    TSDBROW_INIT_KEY(pRow, key);
    if (outOfTimeWindow(key.ts, &pIter->window)) {
      pIter->hasVal = false;
      goto _end;
    }

    if (key.version <= pReader->info.verRange.maxVer && key.version >= pReader->info.verRange.minVer) {
      if (pDelList == NULL || TARRAY_SIZE(pDelList) == 0) {
        *pRes = pRow;
        goto _end;
      } else {
        bool dropped = false;
        code = hasBeenDropped(pDelList, &pIter->index, key.ts, key.version, order, &pReader->info.verRange,
                              pReader->suppInfo.numOfPks > 0, &dropped);
        TSDB_CHECK_CODE(code, lino, _end);
        if (!dropped) {
          *pRes = pRow;
          goto _end;
        }
      }
    }
  }

_end:
  if (code != TSDB_CODE_SUCCESS) {
    tsdbError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

int32_t doMergeRowsInBuf(SIterInfo* pIter, uint64_t uid, SRowKey* pCurKey, SArray* pDelList, STsdbReader* pReader) {
  int32_t     code = TSDB_CODE_SUCCESS;
  int32_t     lino = 0;
  SRowMerger* pMerger = NULL;

  TSDB_CHECK_NULL(pIter, code, lino, _end, TSDB_CODE_INVALID_PARA);
  TSDB_CHECK_NULL(pReader, code, lino, _end, TSDB_CODE_INVALID_PARA);

  pMerger = &pReader->status.merger;

  while (1) {
    pIter->hasVal = tsdbTbDataIterNext(pIter->iter);
    if (!pIter->hasVal) {
      break;
    }

    // data exists but not valid
    TSDBROW* pRow = NULL;
    code = getValidMemRow(pIter, pDelList, pReader, &pRow);
    TSDB_CHECK_CODE(code, lino, _end);
    if (pRow == NULL) {
      break;
    }

    // ts is not identical, quit
    if (TSDBROW_TS(pRow) != pCurKey->ts) {
      break;
    }

    if (pCurKey->numOfPKs > 0) {
      SRowKey nextKey = {0};
      tRowGetKeyEx(pRow, &nextKey);
      if (pkCompEx(pCurKey, &nextKey) != 0) {
        break;
      }
    }

    STSchema* pTSchema = NULL;
    if (pRow->type == TSDBROW_ROW_FMT) {
      pTSchema = doGetSchemaForTSRow(TSDBROW_SVERSION(pRow), pReader, uid);
      TSDB_CHECK_NULL(pTSchema, code, lino, _end, terrno);
    }

    code = tsdbRowMergerAdd(pMerger, pRow, pTSchema);
    TSDB_CHECK_CODE(code, lino, _end);
  }

_end:
  if (code != TSDB_CODE_SUCCESS) {
    tsdbError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

static int32_t doMergeRowsInFileBlockImpl(SBlockData* pBlockData, int32_t* rowIndex, SRowKey* pKey, SRowMerger* pMerger,
                                          SVersionRange* pVerRange, int32_t step) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;

  TSDB_CHECK_NULL(pBlockData, code, lino, _end, TSDB_CODE_INVALID_PARA);
  TSDB_CHECK_NULL(rowIndex, code, lino, _end, TSDB_CODE_INVALID_PARA);

  while ((*rowIndex) < pBlockData->nRow && (*rowIndex) >= 0) {
    SRowKey cur;
    tColRowGetKey(pBlockData, (*rowIndex), &cur);
    if (pkCompEx(&cur, pKey) != 0) {
      break;
    }

    if (pBlockData->aVersion[(*rowIndex)] > pVerRange->maxVer ||
        pBlockData->aVersion[(*rowIndex)] < pVerRange->minVer) {
      (*rowIndex) += step;
      continue;
    }

    TSDBROW fRow = tsdbRowFromBlockData(pBlockData, (*rowIndex));
    code = tsdbRowMergerAdd(pMerger, &fRow, NULL);
    TSDB_CHECK_CODE(code, lino, _end);
    (*rowIndex) += step;
  }

_end:
  if (code != TSDB_CODE_SUCCESS) {
    tsdbError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

typedef enum {
  CHECK_FILEBLOCK_CONT = 0x1,
  CHECK_FILEBLOCK_QUIT = 0x2,
} CHECK_FILEBLOCK_STATE;

static int32_t checkForNeighborFileBlock(STsdbReader* pReader, STableBlockScanInfo* pScanInfo,
                                         SFileDataBlockInfo* pFBlock, SRowMerger* pMerger, SRowKey* pKey,
                                         CHECK_FILEBLOCK_STATE* state) {
  int32_t             code = TSDB_CODE_SUCCESS;
  int32_t             lino = 0;
  SFileBlockDumpInfo* pDumpInfo = NULL;
  SBlockData*         pBlockData = NULL;
  bool                asc = false;
  SVersionRange*      pVerRange = NULL;
  bool                loadNeighbor = true;
  int32_t             step = 0;

  TSDB_CHECK_NULL(pReader, code, lino, _end, TSDB_CODE_INVALID_PARA);
  TSDB_CHECK_NULL(state, code, lino, _end, TSDB_CODE_INVALID_PARA);

  pDumpInfo = &pReader->status.fBlockDumpInfo;
  pBlockData = &pReader->status.fileBlockData;
  asc = ASCENDING_TRAVERSE(pReader->info.order);
  pVerRange = &pReader->info.verRange;
  step = ASCENDING_TRAVERSE(pReader->info.order) ? 1 : -1;

  *state = CHECK_FILEBLOCK_QUIT;
  code = loadNeighborIfOverlap(pFBlock, pScanInfo, pReader, &loadNeighbor);
  TSDB_CHECK_CODE(code, lino, _end);

  if (loadNeighbor) {
    code = doMergeRowsInFileBlockImpl(pBlockData, &pDumpInfo->rowIndex, pKey, pMerger, pVerRange, step);
    TSDB_CHECK_CODE(code, lino, _end);
    if ((pDumpInfo->rowIndex >= pDumpInfo->totalRows && asc) || (pDumpInfo->rowIndex < 0 && !asc)) {
      *state = CHECK_FILEBLOCK_CONT;
    }
  }

_end:
  if (code != TSDB_CODE_SUCCESS) {
    tsdbError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

int32_t doMergeRowsInFileBlocks(SBlockData* pBlockData, STableBlockScanInfo* pScanInfo, SRowKey* pKey,
                                STsdbReader* pReader) {
  int32_t             code = TSDB_CODE_SUCCESS;
  int32_t             lino = 0;
  SFileBlockDumpInfo* pDumpInfo = NULL;
  SRowMerger*         pMerger = NULL;
  bool                asc = false;
  int32_t             step = 0;
  SVersionRange*      pRange = NULL;

  TSDB_CHECK_NULL(pBlockData, code, lino, _end, TSDB_CODE_INVALID_PARA);
  TSDB_CHECK_NULL(pReader, code, lino, _end, TSDB_CODE_INVALID_PARA);

  pDumpInfo = &pReader->status.fBlockDumpInfo;
  pMerger = &pReader->status.merger;
  asc = ASCENDING_TRAVERSE(pReader->info.order);
  step = asc ? 1 : -1;
  pRange = &pReader->info.verRange;

  pDumpInfo->rowIndex += step;
  if ((pDumpInfo->rowIndex <= pBlockData->nRow - 1 && asc) || (pDumpInfo->rowIndex >= 0 && !asc)) {
    code = doMergeRowsInFileBlockImpl(pBlockData, &pDumpInfo->rowIndex, pKey, pMerger, pRange, step);
    TSDB_CHECK_CODE(code, lino, _end);
  }

  // all rows are consumed, let's try next file block
  if ((pDumpInfo->rowIndex >= pBlockData->nRow && asc) || (pDumpInfo->rowIndex < 0 && !asc)) {
    while (1) {
      SFileDataBlockInfo* pFileBlockInfo = NULL;
      code = getCurrentBlockInfo(&pReader->status.blockIter, &pFileBlockInfo, pReader->idStr);
      TSDB_CHECK_CODE(code, lino, _end);

      if (pFileBlockInfo == NULL) {
        break;
      }

      CHECK_FILEBLOCK_STATE st = CHECK_FILEBLOCK_QUIT;
      code = checkForNeighborFileBlock(pReader, pScanInfo, pFileBlockInfo, pMerger, pKey, &st);
      TSDB_CHECK_CODE(code, lino, _end);
      if (st == CHECK_FILEBLOCK_QUIT) {
        break;
      }
    }
  }

_end:
  if (code != TSDB_CODE_SUCCESS) {
    tsdbError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

int32_t doMergeRowsInSttBlock(SSttBlockReader* pSttBlockReader, STableBlockScanInfo* pScanInfo, SRowMerger* pMerger,
                              int32_t pkSrcSlot, SVersionRange* pVerRange, const char* idStr) {
  int32_t  code = TSDB_CODE_SUCCESS;
  int32_t  lino = 0;
  SRowKey* pRowKey = NULL;
  SRowKey* pNextKey = NULL;

  TSDB_CHECK_NULL(pScanInfo, code, lino, _end, TSDB_CODE_INVALID_PARA);

  pRowKey = &pScanInfo->lastProcKey;

  while (1) {
    code = nextRowFromSttBlocks(pSttBlockReader, pScanInfo, pkSrcSlot, pVerRange);
    TSDB_CHECK_CODE(code, lino, _end);
    if (!hasDataInSttBlock(pScanInfo)) {
      break;
    }

    pNextKey = getCurrentKeyInSttBlock(pSttBlockReader);

    int32_t ret = pkCompEx(pRowKey, pNextKey);
    if (ret == 0) {
      TSDBROW* pRow1 = tMergeTreeGetRow(&pSttBlockReader->mergeTree);
      code = tsdbRowMergerAdd(pMerger, pRow1, NULL);
      TSDB_CHECK_CODE(code, lino, _end);
    } else {
      tsdbTrace("uid:%" PRIu64 " last del index:%d, del range:%d, lastKeyInStt:%" PRId64 ", %s", pScanInfo->uid,
                pScanInfo->sttBlockDelIndex, (int32_t)taosArrayGetSize(pScanInfo->delSkyline),
                pScanInfo->sttKeyInfo.nextProcKey.ts, idStr);
      break;
    }
  }

_end:
  if (code != TSDB_CODE_SUCCESS) {
    tsdbError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

int32_t doMergeMemTableMultiRows(TSDBROW* pRow, SRowKey* pKey, uint64_t uid, SIterInfo* pIter, SArray* pDelList,
                                 TSDBROW* pResRow, STsdbReader* pReader, bool* freeTSRow) {
  int32_t     code = TSDB_CODE_SUCCESS;
  int32_t     lino = 0;
  SRowMerger* pMerger = NULL;
  TSDBROW*    pNextRow = NULL;
  STSchema*   pTSchema = NULL;
  STSchema*   pTSchema1 = NULL;
  TSDBROW     current;

  TSDB_CHECK_NULL(pRow, code, lino, _end, TSDB_CODE_INVALID_PARA);
  TSDB_CHECK_NULL(pIter, code, lino, _end, TSDB_CODE_INVALID_PARA);
  TSDB_CHECK_NULL(pResRow, code, lino, _end, TSDB_CODE_INVALID_PARA);
  TSDB_CHECK_NULL(pReader, code, lino, _end, TSDB_CODE_INVALID_PARA);
  TSDB_CHECK_NULL(freeTSRow, code, lino, _end, TSDB_CODE_INVALID_PARA);

  pMerger = &pReader->status.merger;
  pMerger->arg = pReader->pTsdb->pVnode->pBse;

  current = *pRow;

  {  // if the timestamp of the next valid row has a different ts, return current row directly
    pIter->hasVal = tsdbTbDataIterNext(pIter->iter);

    if (!pIter->hasVal) {
      *pResRow = *pRow;
      *freeTSRow = false;
      goto _end;
    } else {  // has next point in mem/imem
      code = getValidMemRow(pIter, pDelList, pReader, &pNextRow);
      TSDB_CHECK_CODE(code, lino, _end);
      if (pNextRow == NULL) {
        *pResRow = current;
        *freeTSRow = false;
        goto _end;
      }

      if (TSDBROW_TS(&current) != TSDBROW_TS(pNextRow)) {
        *pResRow = current;
        *freeTSRow = false;
        goto _end;
      }

      if (pKey->numOfPKs > 0) {
        SRowKey nextRowKey = {0};
        tRowGetKeyEx(pNextRow, &nextRowKey);
        if (pkCompEx(pKey, &nextRowKey) != 0) {
          *pResRow = current;
          *freeTSRow = false;
          goto _end;
        }
      }
    }
  }

  // start to merge duplicated rows
  if (current.type == TSDBROW_ROW_FMT) {  // get the correct schema for row-wise data in memory
    pTSchema = doGetSchemaForTSRow(current.pTSRow->sver, pReader, uid);
    TSDB_CHECK_NULL(pTSchema, code, lino, _end, terrno);
  }

  code = tsdbRowMergerAdd(pMerger, &current, pTSchema);
  TSDB_CHECK_CODE(code, lino, _end);

  if (pNextRow->type == TSDBROW_ROW_FMT) {  // get the correct schema for row-wise data in memory
    pTSchema1 = doGetSchemaForTSRow(pNextRow->pTSRow->sver, pReader, uid);
    TSDB_CHECK_NULL(pTSchema1, code, lino, _end, terrno);
  }

  code = tsdbRowMergerAdd(pMerger, pNextRow, pTSchema1);
  TSDB_CHECK_CODE(code, lino, _end);

  code = doMergeRowsInBuf(pIter, uid, pKey, pDelList, pReader);
  TSDB_CHECK_CODE(code, lino, _end);

  code = tsdbRowMergerGetRow(pMerger, &pResRow->pTSRow);
  TSDB_CHECK_CODE(code, lino, _end);

  pResRow->type = TSDBROW_ROW_FMT;
  tsdbRowMergerClear(pMerger);
  *freeTSRow = true;

_end:
  if (code != TSDB_CODE_SUCCESS) {
    tsdbError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

int32_t doMergeMemIMemRows(TSDBROW* pRow, SRowKey* pRowKey, TSDBROW* piRow, SRowKey* piRowKey,
                           STableBlockScanInfo* pBlockScanInfo, STsdbReader* pReader, SRow** pTSRow) {
  int32_t     code = TSDB_CODE_SUCCESS;
  int32_t     lino = 0;
  SRowMerger* pMerger = NULL;
  STSchema*   pSchema = NULL;
  STSchema*   piSchema = NULL;

  TSDB_CHECK_NULL(pRow, code, lino, _end, TSDB_CODE_INVALID_PARA);
  TSDB_CHECK_NULL(piRow, code, lino, _end, TSDB_CODE_INVALID_PARA);
  TSDB_CHECK_NULL(pBlockScanInfo, code, lino, _end, TSDB_CODE_INVALID_PARA);
  TSDB_CHECK_NULL(pReader, code, lino, _end, TSDB_CODE_INVALID_PARA);

  pMerger = &pReader->status.merger;
  pMerger->arg = pReader->pTsdb->pVnode->pBse;

  if (pRow->type == TSDBROW_ROW_FMT) {
    pSchema = doGetSchemaForTSRow(TSDBROW_SVERSION(pRow), pReader, pBlockScanInfo->uid);
    TSDB_CHECK_NULL(pSchema, code, lino, _end, terrno);
  }

  if (piRow->type == TSDBROW_ROW_FMT) {
    piSchema = doGetSchemaForTSRow(TSDBROW_SVERSION(piRow), pReader, pBlockScanInfo->uid);
    TSDB_CHECK_NULL(piSchema, code, lino, _end, terrno);
  }

  if (ASCENDING_TRAVERSE(pReader->info.order)) {  // ascending order imem --> mem
    code = tsdbRowMergerAdd(pMerger, piRow, piSchema);
    TSDB_CHECK_CODE(code, lino, _end);

    code = doMergeRowsInBuf(&pBlockScanInfo->iiter, pBlockScanInfo->uid, piRowKey, pBlockScanInfo->delSkyline, pReader);
    TSDB_CHECK_CODE(code, lino, _end);

    code = tsdbRowMergerAdd(pMerger, pRow, pSchema);
    TSDB_CHECK_CODE(code, lino, _end);

    code = doMergeRowsInBuf(&pBlockScanInfo->iter, pBlockScanInfo->uid, pRowKey, pBlockScanInfo->delSkyline, pReader);
    TSDB_CHECK_CODE(code, lino, _end);
  } else {
    code = tsdbRowMergerAdd(pMerger, pRow, pSchema);
    TSDB_CHECK_CODE(code, lino, _end);

    code = doMergeRowsInBuf(&pBlockScanInfo->iter, pBlockScanInfo->uid, pRowKey, pBlockScanInfo->delSkyline, pReader);
    TSDB_CHECK_CODE(code, lino, _end);

    code = tsdbRowMergerAdd(pMerger, piRow, piSchema);
    TSDB_CHECK_CODE(code, lino, _end);

    code = doMergeRowsInBuf(&pBlockScanInfo->iiter, pBlockScanInfo->uid, piRowKey, pBlockScanInfo->delSkyline, pReader);
    TSDB_CHECK_CODE(code, lino, _end);
  }

  tRowKeyAssign(&pBlockScanInfo->lastProcKey, pRowKey);

  code = tsdbRowMergerGetRow(pMerger, pTSRow);
  tsdbRowMergerClear(pMerger);
  TSDB_CHECK_CODE(code, lino, _end);

_end:
  if (code != TSDB_CODE_SUCCESS) {
    tsdbError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

static int32_t tsdbGetNextRowInMem(STableBlockScanInfo* pBlockScanInfo, STsdbReader* pReader, TSDBROW* pResRow,
                                   int64_t endKey, bool* freeTSRow) {
  int32_t    code = TSDB_CODE_SUCCESS;
  int32_t    lino = 0;
  TSDBROW*   pRow = NULL;
  TSDBROW*   piRow = NULL;
  SArray*    pDelList = NULL;
  uint64_t   uid = 0;
  SIterInfo* piter = NULL;
  SIterInfo* piiter = NULL;
  SRowKey    rowKey = {0};
  SRowKey    irowKey = {0};
  bool       asc = false;

  TSDB_CHECK_NULL(pBlockScanInfo, code, lino, _end, TSDB_CODE_INVALID_PARA);
  TSDB_CHECK_NULL(pResRow, code, lino, _end, TSDB_CODE_INVALID_PARA);
  TSDB_CHECK_NULL(freeTSRow, code, lino, _end, TSDB_CODE_INVALID_PARA);

  code = getValidMemRow(&pBlockScanInfo->iter, pBlockScanInfo->delSkyline, pReader, &pRow);
  TSDB_CHECK_CODE(code, lino, _end);
  code = getValidMemRow(&pBlockScanInfo->iiter, pBlockScanInfo->delSkyline, pReader, &piRow);
  TSDB_CHECK_CODE(code, lino, _end);

  pDelList = pBlockScanInfo->delSkyline;
  uid = pBlockScanInfo->uid;
  piter = &pBlockScanInfo->iter;
  piiter = &pBlockScanInfo->iiter;

  // todo refactor
  asc = ASCENDING_TRAVERSE(pReader->info.order);
  if (piter->hasVal) {
    tRowGetKeyEx(pRow, &rowKey);
    if ((rowKey.ts >= endKey && asc) || (rowKey.ts <= endKey && !asc)) {
      pRow = NULL;
    }
  }

  if (piiter->hasVal) {
    tRowGetKeyEx(piRow, &irowKey);
    if ((irowKey.ts >= endKey && asc) || (irowKey.ts <= endKey && !asc)) {
      piRow = NULL;
    }
  }

  if (pRow != NULL && piRow != NULL) {
    if (rowKey.numOfPKs == 0) {
      if ((rowKey.ts > irowKey.ts && asc) || (rowKey.ts < irowKey.ts && (!asc))) {  // ik.ts < k.ts
        code = doMergeMemTableMultiRows(piRow, &irowKey, uid, piiter, pDelList, pResRow, pReader, freeTSRow);
        TSDB_CHECK_CODE(code, lino, _end);
      } else if ((rowKey.ts < irowKey.ts && asc) || (rowKey.ts > irowKey.ts && (!asc))) {
        code = doMergeMemTableMultiRows(pRow, &rowKey, uid, piter, pDelList, pResRow, pReader, freeTSRow);
        TSDB_CHECK_CODE(code, lino, _end);
      } else {  // ik.ts == k.ts
        pResRow->type = TSDBROW_ROW_FMT;
        code = doMergeMemIMemRows(pRow, &rowKey, piRow, &irowKey, pBlockScanInfo, pReader, &pResRow->pTSRow);
        TSDB_CHECK_CODE(code, lino, _end);
        *freeTSRow = true;
      }
    } else {
      int32_t ret = pkCompEx(&rowKey, &irowKey);
      if (ret != 0) {
        if ((ret > 0 && asc) || (ret < 0 && (!asc))) {  // ik.ts < k.ts
          code = doMergeMemTableMultiRows(piRow, &irowKey, uid, piiter, pDelList, pResRow, pReader, freeTSRow);
          TSDB_CHECK_CODE(code, lino, _end);
        } else if ((ret < 0 && asc) || (ret > 0 && (!asc))) {
          code = doMergeMemTableMultiRows(pRow, &rowKey, uid, piter, pDelList, pResRow, pReader, freeTSRow);
          TSDB_CHECK_CODE(code, lino, _end);
        }
      } else {  // ik.ts == k.ts
        pResRow->type = TSDBROW_ROW_FMT;
        code = doMergeMemIMemRows(pRow, &rowKey, piRow, &irowKey, pBlockScanInfo, pReader, &pResRow->pTSRow);
        TSDB_CHECK_CODE(code, lino, _end);
        *freeTSRow = true;
      }
    }
  } else if (piter->hasVal && pRow != NULL) {
    code = doMergeMemTableMultiRows(pRow, &rowKey, uid, piter, pDelList, pResRow, pReader, freeTSRow);
    TSDB_CHECK_CODE(code, lino, _end);
  } else if (piiter->hasVal && piRow != NULL) {
    code = doMergeMemTableMultiRows(piRow, &irowKey, uid, piiter, pDelList, pResRow, pReader, freeTSRow);
    TSDB_CHECK_CODE(code, lino, _end);
  }

_end:
  if (code != TSDB_CODE_SUCCESS) {
    tsdbError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

int32_t doAppendRowFromTSRow(SSDataBlock* pBlock, STsdbReader* pReader, SRow* pTSRow, STableBlockScanInfo* pScanInfo) {
  int32_t             code = TSDB_CODE_SUCCESS;
  int32_t             lino = 0;
  int32_t             outputRowIndex = 0;
  int64_t             uid = 0;
  SBlockLoadSuppInfo* pSupInfo = NULL;
  STSchema*           pSchema = NULL;
  SColVal             colVal = {0};
  SColVal             dstVal = {0};
  int32_t             i = 0, j = 0;

  TSDB_CHECK_NULL(pBlock, code, lino, _end, TSDB_CODE_INVALID_PARA);
  TSDB_CHECK_NULL(pReader, code, lino, _end, TSDB_CODE_INVALID_PARA);
  TSDB_CHECK_NULL(pTSRow, code, lino, _end, TSDB_CODE_INVALID_PARA);
  TSDB_CHECK_NULL(pScanInfo, code, lino, _end, TSDB_CODE_INVALID_PARA);

  outputRowIndex = pBlock->info.rows;
  uid = pScanInfo->uid;

  pSupInfo = &pReader->suppInfo;
  pSupInfo->args = pReader->pTsdb->pVnode->pBse;

  pSchema = doGetSchemaForTSRow(pTSRow->sver, pReader, uid);
  TSDB_CHECK_NULL(pSchema, code, lino, _end, terrno);

  if (pSupInfo->colId[i] == PRIMARYKEY_TIMESTAMP_COL_ID) {
    SColumnInfoData* pColData = taosArrayGet(pBlock->pDataBlock, pSupInfo->slotId[i]);
    TSDB_CHECK_NULL(pColData, code, lino, _end, TSDB_CODE_INVALID_PARA);

    ((int64_t*)pColData->pData)[outputRowIndex] = pTSRow->ts;
    i += 1;
  }

  while (i < pSupInfo->numOfCols && j < pSchema->numOfCols) {
    col_id_t colId = pSupInfo->colId[i];

    if (colId == pSchema->columns[j].colId) {
      SColumnInfoData* pColInfoData = taosArrayGet(pBlock->pDataBlock, pSupInfo->slotId[i]);
      TSDB_CHECK_NULL(pColInfoData, code, lino, _end, TSDB_CODE_INVALID_PARA);

      code = tRowGet(pTSRow, pSchema, j, &colVal);
      TSDB_CHECK_CODE(code, lino, _end);
      code = doCopyColVal(pColInfoData, outputRowIndex, i, &colVal, pSupInfo);
      TSDB_CHECK_CODE(code, lino, _end);
      i += 1;
      j += 1;
    } else if (colId < pSchema->columns[j].colId) {
      SColumnInfoData* pColInfoData = taosArrayGet(pBlock->pDataBlock, pSupInfo->slotId[i]);
      TSDB_CHECK_NULL(pColInfoData, code, lino, _end, TSDB_CODE_INVALID_PARA);

      colDataSetNULL(pColInfoData, outputRowIndex);
      i += 1;
    } else if (colId > pSchema->columns[j].colId) {
      j += 1;
    }
  }

  // set null value since current column does not exist in the "pSchema"
  while (i < pSupInfo->numOfCols) {
    SColumnInfoData* pColInfoData = taosArrayGet(pBlock->pDataBlock, pSupInfo->slotId[i]);
    TSDB_CHECK_NULL(pColInfoData, code, lino, _end, TSDB_CODE_INVALID_PARA);

    colDataSetNULL(pColInfoData, outputRowIndex);
    i += 1;
  }

  pBlock->info.dataLoad = 1;
  pBlock->info.rows += 1;

_end:
  if (code != TSDB_CODE_SUCCESS) {
    if (code != TSDB_CODE_INVALID_PARA && pReader != NULL && pTSRow != NULL &&
        pScanInfo != NULL && pReader->pTsdb != NULL && pReader->pTsdb->pVnode != NULL) {
      // Only inspect the fixed header already used by this path; do not dump
      // row payload or trust its length when diagnosing possible corruption.
      tsdbError("vgId:%d, append TSRow failed, suid:%" PRIu64
                ", uid:%" PRIu64 ", rowSver:%u, rowTs:%" PRId64
                ", rowLen:%u, rowFlags:%u, rowPKs:%u, code:0x%x(%s), %s",
                TD_VID(pReader->pTsdb->pVnode), pReader->info.suid,
                pScanInfo->uid, (unsigned)pTSRow->sver, pTSRow->ts,
                pTSRow->len, (unsigned)pTSRow->flag, (unsigned)pTSRow->numOfPKs,
                code, tstrerror(code), pReader->idStr ? pReader->idStr : "QID:0x0");
    } else {
      tsdbError("append TSRow failed with invalid arguments, code:0x%x(%s)",
                code, tstrerror(code));
    }
  }
  return code;
}
int32_t doAppendRowFromFileBlock(SSDataBlock* pResBlock, STsdbReader* pReader, SBlockData* pBlockData,
                                 int32_t rowIndex) {
  int32_t             code = TSDB_CODE_SUCCESS;
  int32_t             lino = 0;
  int32_t             i = 0, j = 0;
  int32_t             outputRowIndex = 0;
  SBlockLoadSuppInfo* pSupInfo = NULL;
  SColVal             cv = {0};
  int32_t             numOfInputCols = 0;
  int32_t             numOfOutputCols = 0;

  TSDB_CHECK_NULL(pResBlock, code, lino, _end, TSDB_CODE_INVALID_PARA);
  TSDB_CHECK_NULL(pReader, code, lino, _end, TSDB_CODE_INVALID_PARA);
  TSDB_CHECK_NULL(pBlockData, code, lino, _end, TSDB_CODE_INVALID_PARA);

  outputRowIndex = pResBlock->info.rows;

  pSupInfo = &pReader->suppInfo;
  pSupInfo->args = pReader->pTsdb->pVnode->pBse;

  ((int64_t*)pReader->status.pPrimaryTsCol->pData)[outputRowIndex] = pBlockData->aTSKEY[rowIndex];
  i += 1;

  numOfInputCols = pBlockData->nColData;
  numOfOutputCols = pSupInfo->numOfCols;

  while (i < numOfOutputCols && j < numOfInputCols) {
    SColData* pData = tBlockDataGetColDataByIdx(pBlockData, j);
    if (pData->cid < pSupInfo->colId[i]) {
      j += 1;
      continue;
    }
    SColumnInfoData* pCol = TARRAY_GET_ELEM(pResBlock->pDataBlock, pSupInfo->slotId[i]);
    if (pData->cid == pSupInfo->colId[i]) {
      int32_t bytes = pCol->info.bytes;
      if (pData->flag == HAS_VALUE && pData->type == pCol->info.type && IS_MATHABLE_TYPE(pData->type) &&
          pData->pData != NULL && tDataTypes[pData->type].bytes == bytes && pCol->pData != NULL) {
        memcpy(pCol->pData + (size_t)outputRowIndex * bytes, pData->pData + (size_t)rowIndex * bytes,
               (size_t)bytes);
        if (pCol->nullbitmap != NULL) {
          colDataClearNull_f(pCol->nullbitmap, outputRowIndex);
        }
      } else {
        code = tColDataGetValue(pData, rowIndex, &cv);
        TSDB_CHECK_CODE(code, lino, _end);

        code = doCopyColVal(pCol, outputRowIndex, i, &cv, pSupInfo);
        TSDB_CHECK_CODE(code, lino, _end);
      }
      j += 1;
    } else if (pData->cid > pCol->info.colId) {
      // the specified column does not exist in file block, fill with null data
      colDataSetNULL(pCol, outputRowIndex);
    }

    i += 1;
  }

  while (i < numOfOutputCols) {
    SColumnInfoData* pCol = TARRAY_GET_ELEM(pResBlock->pDataBlock, pSupInfo->slotId[i]);

    colDataSetNULL(pCol, outputRowIndex);
    i += 1;
  }

  pResBlock->info.dataLoad = 1;
  pResBlock->info.rows += 1;

_end:
  if (code != TSDB_CODE_SUCCESS) {
    tsdbError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

int32_t buildDataBlockFromBufImpl(STableBlockScanInfo* pBlockScanInfo, int64_t endKey, int32_t capacity,
                                  STsdbReader* pReader) {
  int32_t      code = TSDB_CODE_SUCCESS;
  int32_t      lino = 0;
  SSDataBlock* pBlock = NULL;

  TSDB_CHECK_NULL(pReader, code, lino, _end, TSDB_CODE_INVALID_PARA);

  pBlock = pReader->resBlockInfo.pResBlock;

  SBlobColInfo blobCols = blockDataGetBlobCol(pBlock);

  do {
    TSDBROW row = {.type = -1};
    bool    freeTSRow = false;
    code = tsdbGetNextRowInMem(pBlockScanInfo, pReader, &row, endKey, &freeTSRow);
    TSDB_CHECK_CODE(code, lino, _end);

    if (row.type == -1) {
      break;
    }

    if (row.type == TSDBROW_ROW_FMT) {
      code = doAppendRowFromTSRow(pBlock, pReader, row.pTSRow, pBlockScanInfo);
      if (code != TSDB_CODE_SUCCESS) {
        if (freeTSRow) {
          taosMemoryFreeClear(row.pTSRow);
        }
        TSDB_CHECK_CODE(code, lino, _end);
      }
      pBlockScanInfo->lastProcKey.ts = row.pTSRow->ts;
      pBlockScanInfo->lastProcKey.numOfPKs = row.pTSRow->numOfPKs;
      if (row.pTSRow->numOfPKs > 0) {
        code = tsdbRowGetPrimaryKeyDeepCopy(row.pTSRow, &pBlockScanInfo->lastProcKey, pReader->suppInfo.pk.bytes);
        if (code != TSDB_CODE_SUCCESS) {
          if (freeTSRow) {
            taosMemoryFreeClear(row.pTSRow);
          }
          TSDB_CHECK_CODE(code, lino, _end);
        }
      }

      if (freeTSRow) {
        taosMemoryFreeClear(row.pTSRow);
      }
    } else {
      code = doAppendRowFromFileBlock(pBlock, pReader, row.pBlockData, row.iRow);
      TSDB_CHECK_CODE(code, lino, _end);

      tColRowGetKeyDeepCopy(row.pBlockData, row.iRow, pReader->suppInfo.pkSrcSlot, &pBlockScanInfo->lastProcKey,
                             pReader->suppInfo.pk.bytes);
    }

    // no data in buffer, return immediately
    if (!(pBlockScanInfo->iter.hasVal || pBlockScanInfo->iiter.hasVal)) {
      break;
    }

    if (pBlock->info.rows >= capacity || blockDataBlobInfoExceedLimit(&blobCols, pBlock)) {
      break;
    }
  } while (1);

_end:
  if (code != TSDB_CODE_SUCCESS) {
    tsdbError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

static void clearReaderTableState(STsdbReader* pReader) {
  STableBlockScanInfo** p = NULL;
  int32_t               iter = 0;
  bool                  lazy = tSimpleHashGetUserData(pReader->status.pTableMap) != NULL;

  while ((p = tSimpleHashIterate(pReader->status.pTableMap, p, &iter)) != NULL) {
    if (p != NULL && *p != NULL) {
      clearBlockScanInfo(*p);
      if (lazy) {
        taosMemoryFree(*p);
        *p = NULL;
      }
    }
  }

  tSimpleHashSetUserData(pReader->status.pTableMap, NULL);
  tSimpleHashClear(pReader->status.pTableMap);
  pReader->lazyScanInfo = false;
  pReader->lazyResetValid = false;
  pReader->status.pTableIter = NULL;
  taosMemoryFreeClear(pReader->status.uidList.tableUidList);
  taosMemoryFreeClear(pReader->status.uidList.tableScanInfoList);
  pReader->status.uidCursorValid = false;
  pReader->status.uidList.currentIndex = 0;
  pReader->status.uidList.numOfTables = 0;
  clearBlockScanInfoBuf(&pReader->blockInfoBuf);
  pReader->blockInfoBuf.numOfTables = 0;
}

// TODO refactor: with createDataBlockScanInfo
static int32_t installReaderTables(STsdbReader* pReader, const void* pTableList, const STableScanRange* ranges,
                                   int32_t num) {
  int32_t               code = TSDB_CODE_SUCCESS;
  int32_t               lino = 0;
  int32_t               size = 0;
  STableBlockScanInfo** p = NULL;
  STableUidList*        pUidList = NULL;
  int32_t               iter = 0;
  bool                  tableStateDiscarded = false;

  TSDB_CHECK_NULL(pReader, code, lino, _end, TSDB_CODE_INVALID_PARA);

  TSDB_CHECK_CONDITION(num >= 0, code, lino, _end, TSDB_CODE_INVALID_PARA);
  TSDB_CHECK_CONDITION(num == 0 || pTableList != NULL || ranges != NULL, code, lino, _end, TSDB_CODE_INVALID_PARA);
  TSDB_CHECK_NULL(pReader->status.pTableMap, code, lino, _end, TSDB_CODE_INTERNAL_ERROR);

  bool lazy = tSimpleHashGetUserData(pReader->status.pTableMap) != NULL;
  size = pReader->status.uidList.numOfTables;

  while ((p = tSimpleHashIterate(pReader->status.pTableMap, p, &iter)) != NULL) {
    if (p != NULL && *p != NULL) {
      clearBlockScanInfo(*p);
      if (lazy) {
        taosMemoryFree(*p);
        *p = NULL;
      }
    }
  }

  tSimpleHashSetUserData(pReader->status.pTableMap, NULL);
  tSimpleHashClear(pReader->status.pTableMap);
  pReader->lazyScanInfo = false;
  pReader->lazyResetValid = false;
  pReader->status.pTableIter = NULL;
  tableStateDiscarded = true;
  /*
   * The dirty list names scan infos whose per-fileset state this install has just
   * cleared and whose buckets ensureBlockScanInfoBuf may free below. Drop the stale
   * pointers; the re-initialized scan infos start with fresh state anyway. Keep the
   * array object itself because inner readers may share it.
   */
  if (pReader->status.pFilesetDirty != NULL) {
    taosArrayClear(pReader->status.pFilesetDirty);
  }

  code = ensureBlockScanInfoBuf(&pReader->blockInfoBuf, num);
  TSDB_CHECK_CODE(code, lino, _end);

  if (size < num || pReader->status.uidList.tableUidList == NULL || pReader->status.uidList.tableScanInfoList == NULL) {
    char* p1 = taosMemoryRealloc(pReader->status.uidList.tableUidList, sizeof(uint64_t) * num);
    TSDB_CHECK_NULL(p1, code, lino, _end, terrno);

    pReader->status.uidList.tableUidList = (uint64_t*)p1;

    char* p2 = taosMemoryRealloc(pReader->status.uidList.tableScanInfoList, sizeof(STableBlockScanInfo*) * num);
    TSDB_CHECK_NULL(p2, code, lino, _end, terrno);
    pReader->status.uidList.tableScanInfoList = (STableBlockScanInfo**)p2;
  }

  pUidList = &pReader->status.uidList;
  pUidList->currentIndex = 0;
  pUidList->numOfTables = num;

  STableKeyInfo* pList = (STableKeyInfo*)pTableList;
  for (int32_t i = 0; i < num; ++i) {
    pUidList->tableUidList[i] = (ranges != NULL ? ranges[i].table.uid : pList[i].uid);

    STableBlockScanInfo* pInfo = NULL;
    code = getPosInBlockInfoBuf(&pReader->blockInfoBuf, i, &pInfo);
    TSDB_CHECK_CODE(code, lino, _end);

    code = initTableBlockScanInfo(pInfo, (ranges != NULL ? ranges[i].table.uid : pList[i].uid),
                                  pReader->status.pTableMap, pReader, ranges != NULL ? &ranges[i] : NULL);
    TSDB_CHECK_CODE(code, lino, _end);
  }

  if (num > 1) {
    taosSort(pUidList->tableUidList, num, sizeof(uint64_t), uidComparFunc);
  }
  pReader->status.uidCursorValid = false;
  if (pUidList->tableScanInfoList != NULL) {
    for (int32_t i = 0; i < num; ++i) {
      STableBlockScanInfo** pp = tSimpleHashGet(pReader->status.pTableMap, &pUidList->tableUidList[i], sizeof(uint64_t));
      if (pp == NULL) {
        taosMemoryFreeClear(pUidList->tableScanInfoList);
        break;
      }
      pUidList->tableScanInfoList[i] = *pp;
    }
  }

_end:
  if (code != TSDB_CODE_SUCCESS && tableStateDiscarded) {
    clearReaderTableState(pReader);
  }
  if (code != TSDB_CODE_SUCCESS) {
    tsdbError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

int32_t tsdbSetTableList2(void* ptr, const void* pTableList, int32_t num) {
  STsdbReader* reader = ptr;
  int32_t      code = tsdbAcquireReader(reader);
  if (code != TSDB_CODE_SUCCESS) return code;
  clearLogicalScanCandidate(reader);
  releaseLogicalScanReplay(reader);
  reader->logicalScanStarted = false;
  reader->logicalScanFinished = false;
  code = installReaderTables(reader, pTableList, NULL, num);
  (void)tsdbReleaseReader(reader);
  return code;
}

uint64_t tsdbGetReaderMaxVersion2(STsdbReader* pReader) { return pReader->info.verRange.maxVer; }

static int32_t doOpenReaderImpl(STsdbReader* pReader) {
  int32_t         code = TSDB_CODE_SUCCESS;
  int32_t         lino = 0;
  SReaderStatus*  pStatus = NULL;

  TSDB_CHECK_NULL(pReader, code, lino, _end, TSDB_CODE_INVALID_PARA);

  pStatus = &pReader->status;
  pReader->logicalScanFilePending = false;

  if (pReader->bFilesetDelimited) {
    getMemTableTimeRange(pReader, &pReader->status.memTableMaxKey, &pReader->status.memTableMinKey);
    pReader->status.bProcMemFirstFileset = true;
  }

  code = initFilesetIterator(&pStatus->fileIter, pReader->pReadSnap->pfSetArray, pReader);
  TSDB_CHECK_CODE(code, lino, _end);

  code = resetDataBlockIterator(&pStatus->blockIter, pReader->info.order, shouldFreePkBuf(&pReader->suppInfo),
                                pReader->idStr);
  TSDB_CHECK_CODE(code, lino, _end);

  if (pStatus->fileIter.numOfFiles == 0) {
    pStatus->loadFromFile = false;
  } else {
    code = prepareLogicalScanFile(pReader);
    TSDB_CHECK_CODE(code, lino, _end);
  }

  if (!pStatus->loadFromFile) {
    code = resetTableListIndex(pStatus, pReader->idStr);
    TSDB_CHECK_CODE(code, lino, _end);
  }

_end:
  if (code != TSDB_CODE_SUCCESS) {
    tsdbError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

static void freeSchemaFunc(void* param) {
  void** p = (void**)param;
  taosMemoryFreeClear(*p);
}

static void clearSharedPtr(STsdbReader* p) {
  if (p) {
    p->status.pTableMap = NULL;
    p->status.pFilesetDirty = NULL;
    p->status.uidList.tableUidList = NULL;
    /* setSharedPtr copies the whole uid list, including the scan-info pointer array; drop it
     * here too or closing the inner reader frees the parent's array a second time. */
    p->status.uidList.tableScanInfoList = NULL;
    p->info.pSchema = NULL;
    p->pReadSnap = NULL;
    p->pSchemaMap = NULL;
  }
}

static int32_t setSharedPtr(STsdbReader* pDst, STsdbReader* pSrc) {
  /*
   * The dirty set is owned by the parent reader: the inner readers share the
   * pointer and clearSharedPtr() just drops it. Allocate the array here, before
   * the first share, so an inner reader that registers a table can never create
   * a private array that nobody destroys.
   */
  if (pSrc->status.pFilesetDirty == NULL) {
    pSrc->status.pFilesetDirty = taosArrayInit(64, POINTER_BYTES);
    if (pSrc->status.pFilesetDirty == NULL) {
      return terrno;
    }
  }

  pDst->status.pTableMap = pSrc->status.pTableMap;
  pDst->status.pFilesetDirty = pSrc->status.pFilesetDirty;
  pDst->status.uidList = pSrc->status.uidList;
  pDst->info.pSchema = pSrc->info.pSchema;
  pDst->pSchemaMap = pSrc->pSchemaMap;
  pDst->pReadSnap = pSrc->pReadSnap;
  pDst->pReadSnap->pfSetArray = pSrc->pReadSnap->pfSetArray;

  if (pDst->info.pSchema) {
    // The inner reader may have been created before the schema was known; keep its
    // block-SMA flag cache in sync with the schema it now shares.
    cacheBlockSmaFlags(pDst->info.pSchema, &pDst->suppInfo);
    return tsdbRowMergerInit(&pDst->status.merger, pDst->info.pSchema);
  }

  return TSDB_CODE_SUCCESS;
}

// Map an external reader step to the reader that owns that phase. INIT keeps
// the legacy PREV seed while MAIN_FIRST starts from the main reader.
static STsdbReader* getExternalStepReader(STsdbReader* pReader) {
  switch (pReader->step) {
    case EXTERNAL_ROWS_INIT:
      return pReader->mainFirst ? pReader : pReader->innerReader[0];
    case EXTERNAL_ROWS_PREV:
      return pReader->innerReader[0];
    case EXTERNAL_ROWS_MAIN:
      return pReader;
    case EXTERNAL_ROWS_NEXT:
      return pReader->innerReader[1];
    default:
      return NULL;
  }
}

// DONE can follow an empty final phase, so use the reader that was actually
// opened or read instead of inferring ownership from the phase order.
STsdbReader* tsdbReaderGetExternalSuspendReader(STsdbReader* pReader) {
  if (pReader->step == EXTERNAL_ROWS_DONE) {
    return pReader->pLastActiveReader;
  }
  return getExternalStepReader(pReader);
}

// ====================================== EXPOSED APIs ======================================
static int32_t openReaderWithRanges(void* pVnode, SQueryTableDataCond* pCond, void* pTableList, int32_t numOfTables,
                                    SSDataBlock* pResBlock, void** ppReader, const char* idstr,
                                    SHashObj** pIgnoreTables, const STableScanRange* ranges, bool groupReader) {
  int32_t      code = TSDB_CODE_SUCCESS;
  int32_t      lino = 0;
  SVnodeCfg*   pConf = NULL;
  STsdbReader* pReader = NULL;
  int32_t      capacity = 0;
  bool         skipInitialCleanup = false;

  *ppReader = NULL;
  if (pCond->type == TIMEWINDOW_RANGE_EXTERNAL && pCond->mainFirst &&
      pCond->order != TSDB_ORDER_ASC) {
    return TSDB_CODE_INVALID_PARA;
  }

  pConf = &(((SVnode*)pVnode)->config);

  if (pCond->type == TIMEWINDOW_RANGE_EXTERNAL && pCond->mainFirst) {
    // Pin the effective upper version before any phase reader is created.
    // Reopens reuse the value written back through the scan condition.
    tsdbReaderPinEndVersion(pCond, ((SVnode*)pVnode)->state.applied);
  }

  capacity = pConf->tsdbCfg.maxRows;
  skipInitialCleanup = pCond->type != TIMEWINDOW_RANGE_EXTERNAL &&
                       (pResBlock == NULL ||
                        (pResBlock->info.capacity == 0 && pResBlock->info.rows == 0 && pResBlock->pBlockAgg == NULL));
  if (pResBlock != NULL) {
    code = blockDataEnsureCapacity(pResBlock, capacity);
    TSDB_CHECK_CODE(code, lino, _end);
  }

  code = tsdbReaderCreate(pVnode, pCond, ppReader, capacity, pResBlock, idstr);
  TSDB_CHECK_CODE(code, lino, _end);

  pReader = *ppReader;
  pReader->resBlockInfo.skipInitialCleanup = skipInitialCleanup;
  pReader->groupReader = groupReader;
  pReader->groupOrder = pCond->order;

  if (pCond->type == TIMEWINDOW_RANGE_EXTERNAL) {
    // Side readers borrow the same column arrays. Separate shallow copies
    // keep the caller's main condition unchanged on success and failure.
    SQueryTableDataCond firstCond = {0};
    SQueryTableDataCond lastCond = {0};
    tsdbReaderInitExternalConds(pCond, &firstCond, &lastCond);

    /*
      Inner readers needs to fetch data until found a valid row,
      so we set a proper capacity instead of 1 for them, to avoid
      the overhead of reallocating buffers and copying data.
    */
    int32_t innerCapacity = TMIN(capacity, 1024);
    code = tsdbReaderCreate(pVnode, &firstCond,
                            (void**)&((STsdbReader*)pReader)->innerReader[0],
                            innerCapacity, pResBlock, idstr);
    TSDB_CHECK_CODE(code, lino, _end);
    pReader->step = tsdbReaderNextExternalStep(pCond->mainFirst,
                                               EXTERNAL_ROWS_INIT);

    code = tsdbReaderCreate(pVnode, &lastCond,
                            (void**)&((STsdbReader*)pReader)->innerReader[1],
                            innerCapacity, pResBlock, idstr);
    TSDB_CHECK_CODE(code, lino, _end);
  }

  // NOTE: the endVersion in pCond is the data version not schema version, so pCond->endVersion is not correct here.
  //  no valid error code set in metaGetTbTSchema, so let's set the error code here.
  //  we should proceed in case of tmq processing.
  if (pCond->suid != 0) {
    code = metaGetTbTSchemaMaybeNull(pReader->pTsdb->pVnode->pMeta, pReader->info.suid, -1, 1, &pReader->info.pSchema);
    TSDB_CHECK_CODE(code, lino, _end);
    if (pReader->info.pSchema == NULL) {
      tsdbWarn("failed to get table schema, suid:%" PRIu64 ", ver:-1, %s", pReader->info.suid, pReader->idStr);
    }
  } else if (numOfTables > 0) {
    const STableKeyInfo* pKey = ranges != NULL ? &ranges[0].table : pTableList;
    code = metaGetTbTSchemaMaybeNull(pReader->pTsdb->pVnode->pMeta, pKey->uid, -1, 1, &pReader->info.pSchema);
    TSDB_CHECK_CODE(code, lino, _end);
    if (pReader->info.pSchema == NULL) {
      tsdbWarn("failed to get table schema, uid:%" PRIu64 ", ver:-1, %s", pKey->uid, pReader->idStr);
    }
  }

  if (pReader->info.pSchema != NULL) {
    code = tsdbRowMergerInit(&pReader->status.merger, pReader->info.pSchema);
    TSDB_CHECK_CODE(code, lino, _end);
  }

  pReader->pSchemaMap = tSimpleHashInit(8, taosFastHash);
  if (pReader->pSchemaMap == NULL) {
    tsdbError("failed init schema hash for reader %s", pReader->idStr);
    TSDB_CHECK_NULL(pReader->pSchemaMap, code, lino, _end, terrno);
  }

  tSimpleHashSetFreeFp(pReader->pSchemaMap, freeSchemaFunc);
  if (pReader->info.pSchema != NULL) {
    code = updateBlockSMAInfo(pReader->info.pSchema, &pReader->suppInfo);
    TSDB_CHECK_CODE(code, lino, _end);
  }

  STsdbReader* p = pReader;
  if (!pReader->mainFirst && pReader->innerReader[0] != NULL) {
    p = pReader->innerReader[0];
  }

  bool allowLazy = (pCond->type == TIMEWINDOW_RANGE_CONTAINED) && !groupReader && (pResBlock != NULL);
  code = createDataBlockScanInfo(p, &pReader->blockInfoBuf, pTableList, &pReader->status.uidList, numOfTables,
                                 &pReader->status.pTableMap, ranges, allowLazy);
  TSDB_CHECK_CODE(code, lino, _end);

  pReader->status.pLDataIterArray = taosArrayInit(4, POINTER_BYTES);
  TSDB_CHECK_NULL(pReader->status.pLDataIterArray, code, lino, _end, terrno);

  pReader->flag = READER_STATUS_SUSPEND;
  pReader->info.execMode = pCond->notLoadData ? READER_EXEC_ROWS : READER_EXEC_DATA;
  pReader->info.cacheSttStatis = pCond->cacheSttStatis;
  pReader->info.cacheLogicalScan = pCond->cacheLogicalScan;

  pReader->pIgnoreTables = pIgnoreTables;
  tsdbDebug("%p total numOfTable:%d, window:%" PRId64 " - %" PRId64 ", verRange:%" PRId64 " - %" PRId64
            " in this query %s",
            pReader, numOfTables, pReader->info.window.skey, pReader->info.window.ekey, pReader->info.verRange.minVer,
            pReader->info.verRange.maxVer, pReader->idStr);

  // NOTE: simulate the suspend operation after the reader is suspended, ref: TD-38007.
  // tsdbReaderSuspend2(pReader);

_end:
  if (code != TSDB_CODE_SUCCESS) {
    tsdbError("%s failed at line %d since %s, %s", __func__, lino, tstrerror(code), idstr);
    tsdbReaderClose2(*ppReader);
    *ppReader = NULL;  // reset the pointer value.
  }
  return code;
}

int32_t tsdbReaderOpen2(void* vnode, SQueryTableDataCond* cond, void* tables, int32_t numTables, SSDataBlock* output,
                        void** reader, const char* id, SHashObj** ignoreTables) {
  return openReaderWithRanges(vnode, cond, tables, numTables, output, reader, id, ignoreTables, NULL, false);
}

static int32_t groupTimeWindow(const STableScanRange* ranges, int32_t numTables, STimeWindow* window) {
  if (numTables < 0 || (numTables > 0 && ranges == NULL)) return TSDB_CODE_INVALID_PARA;
  *window = (STimeWindow){INT64_MAX, INT64_MIN};
  for (int32_t i = 0; i < numTables; ++i) {
    if (ranges[i].table.uid == 0) return TSDB_CODE_INVALID_PARA;
    if (!ranges[i].valid) continue;
    if (ranges[i].window.skey > ranges[i].window.ekey) return TSDB_CODE_INVALID_PARA;
    window->skey = TMIN(window->skey, ranges[i].window.skey);
    window->ekey = TMAX(window->ekey, ranges[i].window.ekey);
  }
  return TSDB_CODE_SUCCESS;
}

int32_t tsdbReaderOpenGroup2(void* vnode, SQueryTableDataCond* cond, const STableScanRange* ranges, int32_t numTables,
                             SSDataBlock* output, void** reader, const char* id, SHashObj** ignoreTables) {
  if (reader == NULL) return TSDB_CODE_INVALID_PARA;
  *reader = NULL;
  if (vnode == NULL || cond == NULL || cond->type != TIMEWINDOW_RANGE_CONTAINED) return TSDB_CODE_INVALID_PARA;
  SQueryTableDataCond groupCond = *cond;
  int32_t             code = groupTimeWindow(ranges, numTables, &groupCond.twindows);
  if (code != TSDB_CODE_SUCCESS) return code;
  code = openReaderWithRanges(vnode, &groupCond, NULL, numTables, output, reader, id, ignoreTables, ranges, true);
  return code;
}

// Discard group cursors before table objects are replaced. The snapshot is still pinned.
static int32_t clearReaderGroupResources(STsdbReader* reader) {
  SReaderStatus* status = &reader->status;
  clearLastScanBlock(reader);
  tsdbDataFileReaderClose(&reader->pFileReader);
  if (status->fileIter.pSttBlockReader != NULL) {
    tMergeTreeClose(&status->fileIter.pSttBlockReader->mergeTree);
    status->fileIter.pSttBlockReader->uid = 0;
  }
  int32_t code = resetSttBlockReaderForGroup(status->pLDataIterArray);
  if (code != TSDB_CODE_SUCCESS) return code;
  // Cached arrays can be restored later in this group and need fresh tomb installation too.
  void* pCached = taosHashIterate(reader->pFilesetSttCache, NULL);
  while (pCached != NULL) {
    code = resetSttBlockReaderForGroup(*(SArray**)pCached);
    if (code != TSDB_CODE_SUCCESS) {
      taosHashCancelIterate(reader->pFilesetSttCache, pCached);
      return code;
    }
    pCached = taosHashIterate(reader->pFilesetSttCache, pCached);
  }
  bool retain = reader->groupReader && !reader->bFilesetDelimited;
  bool cached = false;
  if (reader->bFilesetDelimited && status->pCurrentFileset != NULL) {
    cached = saveSttIterArrayToCache(reader, status->pCurrentFileset->fid, status->pLDataIterArray) == 0;
    if (!cached) ++reader->sttCacheSkipCnt;
  }
  if (!retain) {
    if (!cached) destroySttBlockReader(status->pLDataIterArray, &reader->cost.sttCost);
    status->pLDataIterArray = NULL;
    reader->pGroupSttFileset = NULL;
  }
  clearDataBlockIterator(&status->blockIter, shouldFreePkBuf(&reader->suppInfo));
  resetFileBlockData(reader);
  status->pCurrentFileset = NULL;
  status->pTableIter = NULL;
  status->pProcMemTableIter = NULL;
  status->uidList.currentIndex = 0;
  status->composedDataBlock = false;
  status->loadFromFile = true;
  status->fBlockDumpInfo = (SFileBlockDumpInfo){0};
  reader->step = EXTERNAL_ROWS_INIT;
  reader->currentStepDone = false;
  memset(&reader->suppInfo.tsColAgg, 0, sizeof(SColumnDataAgg));
  reader->suppInfo.tsColAgg.colId = PRIMARYKEY_TIMESTAMP_COL_ID;
  reader->suppInfo.blockSmaMode = TSD_READER_BLOCK_SMA_MODE_NORMAL;
  if (status->pLDataIterArray == NULL) status->pLDataIterArray = taosArrayInit(4, POINTER_BYTES);
  return status->pLDataIterArray != NULL ? TSDB_CODE_SUCCESS : terrno;
}

static int32_t startReaderGroup(STsdbReader* reader) {
  if (isEmptyQueryTimeWindow(&reader->info.window) || reader->status.uidList.numOfTables == 0) {
    reader->status.loadFromFile = false;
    return TSDB_CODE_SUCCESS;
  }
  if (reader->flag == READER_STATUS_NORMAL && reader->pReadSnap == NULL) return TSDB_CODE_INTERNAL_ERROR;
  int32_t code = TSDB_CODE_SUCCESS;
  if (reader->pReadSnap == NULL) code = takeReaderSnapshot(reader);
  if (code == TSDB_CODE_SUCCESS) code = doOpenReaderImpl(reader);
  return code;
}

int32_t tsdbReaderActivateGroup2(void* ptr, const STableScanRange* ranges, int32_t numTables) {
  STsdbReader* reader = ptr;
  if (reader == NULL || !reader->groupReader) return TSDB_CODE_INVALID_PARA;
  STimeWindow window;
  int32_t     code = groupTimeWindow(ranges, numTables, &window);
  if (code != TSDB_CODE_SUCCESS) return code;
  // A clean file block retains this mutex until retrieve/release.
  code = tsdbTryAcquireReader(reader);
  if (code != TSDB_CODE_SUCCESS) return code;
  int32_t lino = 0;
  code = reader->code;
  TSDB_CHECK_CODE(code, lino, _end);
  code = clearReaderGroupResources(reader);
  TSDB_CHECK_CODE(code, lino, _end);
  reader->info.order = reader->groupOrder;
  code = updateQueryTimeWindow(reader->pTsdb, &window, &reader->info.window);
  TSDB_CHECK_CODE(code, lino, _end);
  code = installReaderTables(reader, NULL, ranges, numTables);
  TSDB_CHECK_CODE(code, lino, _end);
  code = startReaderGroup(reader);
_end:
  if (code != TSDB_CODE_SUCCESS) reader->code = code;
  (void)tsdbReleaseReader(reader);
  return code;
}

void tsdbReaderClose2(void* ptr) {
  if (ptr == NULL) {
    return;
  }

  STsdbReader* pReader = (STsdbReader*)ptr;
  int32_t code = tsdbAcquireReader(pReader);
  if (code) {
    return;
  }

  {
    if (pReader->innerReader[0] != NULL || pReader->innerReader[1] != NULL) {
      STsdbReader* p = pReader->innerReader[0];
      clearSharedPtr(p);

      p = pReader->innerReader[1];
      clearSharedPtr(p);

      tsdbReaderClose2(pReader->innerReader[0]);
      tsdbReaderClose2(pReader->innerReader[1]);
    }
  }

  clearBrinTimeSummary(pReader);
  // The executor may have already destroyed a borrowed result block.
  if (!pReader->resBlockInfo.freeBlock) {
    pReader->resBlockInfo.pResBlock = NULL;
  }
  clearLastScanBlock(pReader);
  clearLogicalScanCandidate(pReader);
  releaseLogicalScanReplay(pReader);
  retainHistoryBlock(pReader);
  releaseSharedFileBlock(pReader);
  taosArrayDestroy(pReader->info.pFilterInputColIds);
  taosArrayDestroy(pReader->info.pLastInputColIds);

  SBlockLoadSuppInfo* pSupInfo = &pReader->suppInfo;
  TARRAY2_DESTROY(&pSupInfo->colAggArray, NULL);

  if (pSupInfo->buildBuf) {
    for (int32_t i = 0; i < pSupInfo->numOfCols; ++i) {
      if (pSupInfo->buildBuf[i] != NULL) {
        taosMemoryFreeClear(pSupInfo->buildBuf[i]);
      }
    }
  }

  if (pReader->resBlockInfo.freeBlock) {
    blockDataDestroy(pReader->resBlockInfo.pResBlock);
    pReader->resBlockInfo.pResBlock = NULL;
  }

  taosMemoryFree(pSupInfo->colId);
  tBlockDataDestroy(&pReader->status.fileBlockData);
  cleanupDataBlockIterator(&pReader->status.blockIter, shouldFreePkBuf(&pReader->suppInfo));

  size_t numOfTables = pReader->status.uidList.numOfTables;
  if (pReader->status.pTableMap != NULL) {
    destroyAllBlockScanInfo(&pReader->status.pTableMap);
  }
  if (pReader->status.pFilesetDirty != NULL) {
    taosArrayDestroy(pReader->status.pFilesetDirty);
    pReader->status.pFilesetDirty = NULL;
  }
  clearBlockScanInfoBuf(&pReader->blockInfoBuf);

  if (pReader->pFileReader != NULL) {
    tsdbDataFileReaderClose(&pReader->pFileReader);
  }

  SReadCostSummary* pCost = &pReader->cost;
  SFilesetIter*     pFilesetIter = &pReader->status.fileIter;
  if (pFilesetIter->pSttBlockReader != NULL) {
    SSttBlockReader* pSttBlockReader = pFilesetIter->pSttBlockReader;
    tMergeTreeClose(&pSttBlockReader->mergeTree);

    clearSttUidSet(pSttBlockReader);
    taosArrayDestroy(pSttBlockReader->pKeyRangeList);
    clearRowKey(&pSttBlockReader->currentKey);
    taosMemoryFree(pSttBlockReader);
  }

  destroySttBlockReader(pReader->status.pLDataIterArray, &pCost->sttCost);
  pReader->status.pLDataIterArray = NULL;
  pReader->pGroupSttFileset = NULL;
  pReader->status.pCurrentFileset = NULL;
  tsdbDebug("%p STT fileset cache skipped %" PRId64 " retain(s) due to query "
            "memory pool exhaustion, %s",
            pReader, pReader->sttCacheSkipCnt, pReader->idStr);
  destroyFilesetSttCache(pReader);
  taosMemoryFreeClear(pReader->status.uidList.tableUidList);
  taosMemoryFreeClear(pReader->status.uidList.tableScanInfoList);

  tsdbTrace("tsdb/reader-close: %p, untake snapshot", pReader);
  void* p = pReader->pReadSnap;
  if ((p == atomic_val_compare_exchange_ptr((void**)&pReader->pReadSnap, p, NULL)) && (p != NULL)) {
    tsdbUntakeReadSnap2(pReader, p, true);
    pReader->pReadSnap = NULL;
  }

  code = tsem_destroy(&pReader->resumeAfterSuspend);
  if (code != 0) {
    tsdbWarn("failed to destroy tsem");
  }
  (void)tsdbReleaseReader(pReader);
  (void)tsdbUninitReaderLock(pReader);

  if (getenv("TSDB_TRACE_SCANINFO")) {
    tsdbDebug("scaninfo-probe reader:%p tables:%zu execMode:%d scanInfoMs:%.2f initSttMs:%.2f "
             "headFile:%" PRIu64 "/%.1fms sma:%" PRId64 "/%.1fms fileBlocks:%" PRId64 "/%.1fms "
             "memBlocks:%" PRId64 "/build:%.1fms sttBlocks:%" PRId64 "/%.1fms composed:%" PRId64 "/%.1fms "
             "retrieve:%" PRId64 "/%.1fms sttWalkSkipped:%" PRId64 " sttInitSkipped:%" PRId64,
             pReader, numOfTables, (int)pReader->info.execMode, pCost->createScanInfoList,
             pCost->initSttBlockReader, pCost->headFileLoad, pCost->headFileLoadTime, pCost->smaDataLoad,
             pCost->smaLoadTime, pCost->numOfBlocks, pCost->blockLoadTime, pCost->memBlocks,
             pCost->buildmemBlock, pCost->sttCost.loadBlocks, pCost->sttCost.blockElapsedTime,
             pCost->composedBlocks, pCost->buildComposedBlockTime, pCost->retrieveCalls, pCost->retrieveElapsed,
             pCost->sttWalkSkipped, pCost->sttInitSkipped);
  }
  tsdbDebug(
      "%p :io-cost summary: head-file:%" PRIu64 ", head-file time:%.3f ms, "
      "SMA:%" PRId64 ", SMA-time:%.3f ms, fileBlocks:%" PRId64 ", fileBlocks-load-time:%.3f ms, "
      "in-memory-blocks:%" PRId64 ", build in-memory-block-time:%.3f ms, sttBlocks:%" PRId64 ", sttBlocks-time:%.3f ms, "
      "sttStatisBlock:%" PRId64 ", stt-statis-Block-time:%.3f ms, composed-blocks:%" PRId64 ", composed-blocks-time:%.3fms, "
      "STableBlockScanInfo size:%.3f Kb, createTime:%.3f ms,createSkylineIterTime:%.3f "
      "ms, initSttBlockReader:%.3fms, %s",
      pReader, pCost->headFileLoad, pCost->headFileLoadTime,
      pCost->smaDataLoad, pCost->smaLoadTime, pCost->numOfBlocks, pCost->blockLoadTime,
      pCost->memBlocks, pCost->buildmemBlock, pCost->sttCost.loadBlocks, pCost->sttCost.blockElapsedTime,
      pCost->sttCost.loadStatisBlocks, pCost->sttCost.statisElapsedTime, pCost->composedBlocks, pCost->buildComposedBlockTime,
      numOfTables * sizeof(STableBlockScanInfo) / 1000.0, pCost->createScanInfoList,
      pCost->createSkylineIterTime, pCost->initSttBlockReader, pReader->idStr);

  if (tsdbDebugFlag & DEBUG_TRACE) {
    tsdbTrace("reader per-fileset setup: cleanup %" PRId64 " transitions over %" PRId64
              " tables in %.3f ms, skyline calls:%" PRId64 ", stt init calls:%" PRId64
              " (full:%" PRId64 ", uidMiss:%" PRId64 ", %.3f ms); %s",
              pCost->cleanupAllCalls, pCost->cleanupAllTables, pCost->cleanupAllElapsed,
              pCost->skylineCalls, pCost->sttInitCalls, pCost->sttInitFull, pCost->sttUidMiss,
              pCost->initSttBlockReader, pReader->idStr);
  }

  taosMemoryFree(pReader->idStr);

  tsdbRowMergerCleanup(&pReader->status.merger);
  taosMemoryFree(pReader->info.pSchema);

  tSimpleHashCleanup(pReader->pSchemaMap);
  taosMemoryFreeClear(pReader);
}

static int32_t doSuspendCurrentReader(STsdbReader* pCurrentReader) {
  int32_t               code = TSDB_CODE_SUCCESS;
  int32_t               lino = 0;
  SReaderStatus*        pStatus = NULL;
  STableBlockScanInfo** p = NULL;

  TSDB_CHECK_NULL(pCurrentReader, code, lino, _end, TSDB_CODE_INVALID_PARA);

  pStatus = &pCurrentReader->status;
  clearBrinTimeSummary(pCurrentReader);

  if (pStatus->loadFromFile || pCurrentReader->groupReader) {
    clearLastScanBlock(pCurrentReader);
    tsdbDataFileReaderClose(&pCurrentReader->pFileReader);
    if (pStatus->fileIter.pSttBlockReader != NULL) {
      tMergeTreeClose(&pStatus->fileIter.pSttBlockReader->mergeTree);
      /* The iterators (and the statistics the set was built from) are dropped here. */
      clearSttUidSet(pStatus->fileIter.pSttBlockReader);
    }

    SReadCostSummary* pCost = &pCurrentReader->cost;
    destroySttBlockReader(pStatus->pLDataIterArray, &pCost->sttCost);
    pStatus->pLDataIterArray = NULL;
    pCurrentReader->pGroupSttFileset = NULL;
    pStatus->pCurrentFileset = NULL;

    /*
     * Drop the cache on suspend: it releases the read snapshot, and the snapshot
     * acquired on resume may reference a different set of STT files (compaction
     * may have merged/removed them), leaving cached handles stale. The first pass
     * after resume is therefore cache-cold, which is acceptable since suspend is
     * infrequent and correctness requires it.
     */
    destroyFilesetSttCache(pCurrentReader);
    pStatus->pLDataIterArray = taosArrayInit(4, POINTER_BYTES);
    TSDB_CHECK_NULL(pStatus->pLDataIterArray, code, lino, _end, terrno);
  }

  // resetDataBlockScanInfo excluding lastKey
  int32_t step = ASCENDING_TRAVERSE(pCurrentReader->info.order) ? 1 : -1;
  int32_t iter = 0;
  while ((p = tSimpleHashIterate(pStatus->pTableMap, p, &iter)) != NULL) {
    STableBlockScanInfo* pInfo = *(STableBlockScanInfo**)p;
    clearBlockScanInfoLoadInfo(pInfo);
  }

  pStatus->uidList.currentIndex = 0;
  initReaderStatus(pStatus);

_end:
  if (code != TSDB_CODE_SUCCESS) {
    tsdbError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

int32_t tsdbReaderSuspend2(STsdbReader* pReader) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;

  TSDB_CHECK_NULL(pReader, code, lino, _end, TSDB_CODE_INVALID_PARA);

  // save reader's base state & reset top state to be reconstructed from base state
  pReader->status.suspendInvoked = true;  // record the suspend status
  clearLogicalScanCandidate(pReader);

  if (pReader->type == TIMEWINDOW_RANGE_EXTERNAL) {
    STsdbReader* pCurrentReader = tsdbReaderGetExternalSuspendReader(pReader);
    if (pCurrentReader != NULL) {
      code = doSuspendCurrentReader(pCurrentReader);
    }
  } else {
    code = doSuspendCurrentReader(pReader);
  }

  // make sure only release once
  void* p = pReader->pReadSnap;
  if ((p == atomic_val_compare_exchange_ptr((void**)&pReader->pReadSnap, p, NULL)) && (p != NULL)) {
    tsdbUntakeReadSnap2(pReader, p, false);
  }

  if (pReader->bFilesetDelimited) {
    pReader->status.memTableMinKey = INT64_MAX;
    pReader->status.memTableMaxKey = INT64_MIN;
  }
  pReader->flag = READER_STATUS_SUSPEND;

  if (pReader->type == TIMEWINDOW_RANGE_EXTERNAL) {
    clearSharedPtr(pReader->innerReader[0]);
    clearSharedPtr(pReader->innerReader[1]);
  }

#if SUSPEND_RESUME_TEST
  tsem_post(&pReader->resumeAfterSuspend);
#endif

  tsdbDebug("reader: %p suspended in this query %s, step:%d", pReader, pReader->idStr, pReader->step);

_end:
  if (code != TSDB_CODE_SUCCESS) {
    tsdbError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

static int32_t tsdbSetQueryReseek(void* pQHandle) {
  int32_t      code = 0;
  STsdbReader* pReader = pQHandle;

  code = tsdbTryAcquireReader(pReader);
  if (code == 0) {
    if (pReader->flag == READER_STATUS_SUSPEND) {
      code = tsdbReleaseReader(pReader);
      return code;
    }

    code = tsdbReaderSuspend2(pReader);
    (void)tsdbReleaseReader(pReader);
    return code;
  } else if (code == EBUSY) {
    return TSDB_CODE_VND_QUERY_BUSY;
  } else {
    terrno = TAOS_SYSTEM_ERROR(code);
    return TSDB_CODE_FAILED;
  }
}

static int32_t takeReaderSnapshot(STsdbReader* pReader) {
  tsdbTrace("tsdb/reader: %p, take snapshot", pReader);
  int32_t code = tsdbTakeReadSnap2(pReader, tsdbSetQueryReseek, &pReader->pReadSnap, pReader->idStr);
  if (code == TSDB_CODE_SUCCESS) {
    pReader->flag = READER_STATUS_NORMAL;
  }
  return code;
}

/*
  Resume the suspended reader. If the reader is TIMEWINDOW_RANGE_EXTERNAL type,
  we need to resume its inner readers as well. We can choose correct reader to
  open according to the step value.
*/
int32_t tsdbReaderResume2(STsdbReader* pReader) {
  int32_t               code = TSDB_CODE_SUCCESS;
  int32_t               lino = 0;
  STableBlockScanInfo** pBlockScanInfo = NULL;
  int32_t               numOfTables = 0;

  TSDB_CHECK_NULL(pReader, code, lino, _end, TSDB_CODE_INVALID_PARA);

  pBlockScanInfo = pReader->status.pTableIter;

  //  restore reader's state, task snapshot
  numOfTables = pReader->status.uidList.numOfTables;
  if (numOfTables > 0) {
    code = takeReaderSnapshot(pReader);
    TSDB_CHECK_CODE(code, lino, _end);

    if (pReader->type == TIMEWINDOW_RANGE_CONTAINED) {
      code = doOpenReaderImpl(pReader);
      TSDB_CHECK_CODE(code, lino, _end);
    } else {
      STsdbReader* pPrevReader = pReader->innerReader[0];
      STsdbReader* pNextReader = pReader->innerReader[1];

      code = setSharedPtr(pPrevReader, pReader);
      TSDB_CHECK_CODE(code, lino, _end);

      code = setSharedPtr(pNextReader, pReader);
      TSDB_CHECK_CODE(code, lino, _end);

      STsdbReader* pCurrentReader = getExternalStepReader(pReader);
      if (pCurrentReader != NULL) {
        code = doOpenReaderImpl(pCurrentReader);
        TSDB_CHECK_CODE(code, lino, _end);
        pReader->pLastActiveReader = pCurrentReader;
      }
    }
  }

  tsdbDebug("reader: %p resumed uid %" PRIu64 ", numOfTable:%" PRId32 ", in this query %s", pReader,
            pBlockScanInfo ? (*pBlockScanInfo)->uid : 0, numOfTables, pReader->idStr);

_end:
  if (code != TSDB_CODE_SUCCESS) {
    tsdbError("%s failed at line %d since %s, %s", __func__, lino, tstrerror(code),
              (pReader && pReader->idStr) ? pReader->idStr : "");
  }
  return code;
}

static int32_t buildFromPreFilesetBuffer(STsdbReader* pReader) {
  int32_t        code = TSDB_CODE_SUCCESS;
  int32_t        lino = 0;
  SReaderStatus* pStatus = NULL;
  SSDataBlock*   pBlock = NULL;
  int32_t        fid = 0;
  STimeWindow    win = {0};

  TSDB_CHECK_NULL(pReader, code, lino, _end, TSDB_CODE_INVALID_PARA);

  pStatus = &pReader->status;
  pBlock = pReader->resBlockInfo.pResBlock;
  fid = pReader->status.pCurrentFileset->fid;
  tsdbFidKeyRange(fid, pReader->pTsdb->keepCfg.days, pReader->pTsdb->keepCfg.precision, &win.skey, &win.ekey);

  int64_t endKey = (ASCENDING_TRAVERSE(pReader->info.order)) ? win.skey : win.ekey;
  code = buildBlockFromBufferSeqForPreFileset(pReader, endKey);
  TSDB_CHECK_CODE(code, lino, _end);
  if (pBlock->info.rows <= 0) {
    tsdbDebug("finished pre-fileset %d buffer processing. %s", fid, pReader->idStr);
    pStatus->bProcMemPreFileset = false;
    pStatus->processingMemPreFileSet = false;
    if (pReader->notifyFn) {
      STsdReaderNotifyInfo info = {0};
      info.duration.filesetId = fid;
      pReader->notifyFn(TSD_READER_NOTIFY_DURATION_START, &info, pReader->notifyParam);
      tsdbDebug("new duration %d start notification when buffer pre-fileset, %s", fid, pReader->idStr);
    }
  }

_end:
  if (code != TSDB_CODE_SUCCESS) {
    tsdbError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

static int32_t doTsdbNextDataBlockFilesetDelimited(STsdbReader* pReader) {
  int32_t        code = TSDB_CODE_SUCCESS;
  int32_t        lino = 0;
  SReaderStatus* pStatus = NULL;
  SSDataBlock*   pBlock = NULL;

  TSDB_CHECK_NULL(pReader, code, lino, _end, TSDB_CODE_INVALID_PARA);

  pStatus = &pReader->status;
  pBlock = pReader->resBlockInfo.pResBlock;

  if (pStatus->loadFromFile) {
    if (pStatus->bProcMemPreFileset) {
      code = buildFromPreFilesetBuffer(pReader);
      TSDB_CHECK_CODE(code, lino, _end);
      if (pBlock->info.rows > 0) {
        goto _end;
      }
    }

    code = buildBlockFromFiles(pReader);
    TSDB_CHECK_CODE(code, lino, _end);

    tsdbTrace("block from file rows: %" PRId64 ", will process pre-file set buffer: %d. %s", pBlock->info.rows,
              pStatus->bProcMemFirstFileset, pReader->idStr);
    if (pStatus->bProcMemPreFileset) {
      if (pBlock->info.rows > 0) {
        if (pReader->notifyFn && !pReader->status.processingMemPreFileSet) {
          int32_t              fid = pReader->status.pCurrentFileset->fid;
          STsdReaderNotifyInfo info = {0};
          info.duration.filesetId = fid;
          pReader->notifyFn(TSD_READER_NOTIFY_NEXT_DURATION_BLOCK, &info, pReader->notifyParam);
        }
      } else {
        pStatus->bProcMemPreFileset = false;
      }
    }

    if (pBlock->info.rows <= 0) {
      code = resetTableListIndex(&pReader->status, pReader->idStr);
      TSDB_CHECK_CODE(code, lino, _end);

      int64_t endKey = (ASCENDING_TRAVERSE(pReader->info.order)) ? INT64_MAX : INT64_MIN;
      code = buildBlockFromBufferSequentially(pReader, endKey);
      TSDB_CHECK_CODE(code, lino, _end);
    }
  } else {  // no data in files, let's try the buffer
    int64_t endKey = (ASCENDING_TRAVERSE(pReader->info.order)) ? INT64_MAX : INT64_MIN;
    code = buildBlockFromBufferSequentially(pReader, endKey);
    TSDB_CHECK_CODE(code, lino, _end);
  }

_end:
  if (code != TSDB_CODE_SUCCESS) {
    tsdbError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

static int32_t doTsdbNextDataBlockFiles(STsdbReader* pReader) {
  int32_t        code = TSDB_CODE_SUCCESS;
  int32_t        lino = 0;
  SReaderStatus* pStatus = NULL;
  SSDataBlock*   pBlock = NULL;

  TSDB_CHECK_NULL(pReader, code, lino, _end, TSDB_CODE_INVALID_PARA);

  pStatus = &pReader->status;
  pBlock = pReader->resBlockInfo.pResBlock;

  if (pStatus->loadFromFile) {
    code = buildBlockFromFiles(pReader);
    TSDB_CHECK_CODE(code, lino, _end);

    if (pBlock->info.rows <= 0) {
      code = resetTableListIndex(&pReader->status, pReader->idStr);
      TSDB_CHECK_CODE(code, lino, _end);

      int64_t endKey = (ASCENDING_TRAVERSE(pReader->info.order)) ? INT64_MAX : INT64_MIN;
      code = buildBlockFromBufferSequentially(pReader, endKey);
      TSDB_CHECK_CODE(code, lino, _end);
    }
  } else {  // no data in files, let's try the buffer
    int64_t endKey = (ASCENDING_TRAVERSE(pReader->info.order)) ? INT64_MAX : INT64_MIN;
    code = buildBlockFromBufferSequentially(pReader, endKey);
    TSDB_CHECK_CODE(code, lino, _end);
  }

_end:
  if (code != TSDB_CODE_SUCCESS) {
    tsdbError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

static int32_t doTsdbNextDataBlock2(STsdbReader* pReader, bool* hasNext) {
  int32_t      code = TSDB_CODE_SUCCESS;
  int32_t      lino = 0;
  SSDataBlock* pBlock = NULL;
  int64_t      startUs = taosGetTimestampUs();

  TSDB_CHECK_NULL(pReader, code, lino, _end, TSDB_CODE_INVALID_PARA);

  clearLastScanBlock(pReader);
  // cleanup the data that belongs to the previous data block
  pBlock = pReader->resBlockInfo.pResBlock;
  if (pReader->resBlockInfo.skipInitialCleanup) {
    pReader->resBlockInfo.skipInitialCleanup = false;
    // the block was never filled: payload and null bitmap are already clean (the bitmap was
    // zeroed by blockDataEnsureCapacity() when the reader was opened), but the per-column flags
    // still carry the conservative createColumnInfoData() default. Leaving hasNull set would
    // force every downstream operator onto its slow per-row null-check path.
    blockDataResetColFlags(pBlock);
  } else {
    int64_t cleanupStartUs = taosGetTimestampUs();
    blockDataCleanup(pBlock);
    pReader->cost.cleanupCalls += 1;
    pReader->cost.cleanupElapsed += (double)(taosGetTimestampUs() - cleanupStartUs) / 1000.0;
  }

  *hasNext = false;

  if (pReader->logicalScanFinished) goto _end;
  if (!pReader->logicalScanStarted) {
    startLogicalScan(pReader);
    if (pReader->pLogicalScanReplay != NULL && pReader->logicalScanFilePending) {
      pReader->logicalScanFilePending = false;
      tsdbTrace("skipped file scan initialization on source scan replay, %s", pReader->idStr);
    }
  }
  if (pReader->pLogicalScanReplay != NULL) {
    code = replayLogicalScanBlock(pReader, hasNext);
    TSDB_CHECK_CODE(code, lino, _end);
    goto _end;
  }

  SReaderStatus* pStatus = &pReader->status;
  if (pStatus->uidList.numOfTables == 0) {
    goto _end;
  }

  if (pReader->logicalScanFilePending) {
    pReader->logicalScanFilePending = false;
    code = initForFirstBlockInFile(pReader, &pStatus->blockIter);
    TSDB_CHECK_CODE(code, lino, _end);
    if (!pStatus->loadFromFile) {
      code = resetTableListIndex(pStatus, pReader->idStr);
      TSDB_CHECK_CODE(code, lino, _end);
    }
  }

  if (!pReader->bFilesetDelimited) {
    code = doTsdbNextDataBlockFiles(pReader);
  } else {
    code = doTsdbNextDataBlockFilesetDelimited(pReader);
  }

  *hasNext = pBlock->info.rows > 0;
  TSDB_CHECK_CODE(code, lino, _end);
  if (pReader->pLogicalScan != NULL) {
    if (!*hasNext) {
      finishLogicalScan(pReader);
    } else if (pReader->pLogicalScan->waitingForBlock) {
      clearLogicalScanCandidate(pReader);
    } else {
      pReader->pLogicalScan->waitingForBlock = true;
      if (pStatus->composedDataBlock || pReader->info.execMode == READER_EXEC_ROWS) {
        captureLogicalScanBlock(pReader, pBlock);
      }
    }
  }

_end:
  if (pReader != NULL) {
    pReader->cost.nextCalls += 1;
    pReader->cost.nextElapsed += (double)(taosGetTimestampUs() - startUs) / 1000.0;
  }
  if (code != TSDB_CODE_SUCCESS) {
    if (pReader != NULL) {
      clearLastScanBlock(pReader);
      clearLogicalScanCandidate(pReader);
      releaseLogicalScanReplay(pReader);
    }
    tsdbError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

static int32_t nextExternalReaderBlock(STsdbReader* pReader,
                                       STsdbReader* pActiveReader,
                                       bool* hasNext) {
  pReader->pLastActiveReader = pActiveReader;
  return doTsdbNextDataBlock2(pActiveReader, hasNext);
}

// Release the read mutex early when the produced block was assembled from
// multiple on-disk blocks. Mirrors the same unlock-if-composed pattern the
// LEGACY branches below repeat per step; kept as its own helper here so this
// call site does not add a fourth inlined copy.
static int32_t releaseReaderIfComposed(STsdbReader* pReader,
                                       bool composedDataBlock,
                                       bool* acquired) {
  if (!composedDataBlock) {
    return TSDB_CODE_SUCCESS;
  }
  tsdbTrace("tsdb/read: %p, unlock read mutex", pReader);
  int32_t code = tsdbReleaseReader(pReader);
  *acquired = false;
  return code;
}

static int32_t nextContainedBlockUnderLock(STsdbReader* pReader, bool* hasNext, bool* acquired) {
  int32_t code = TSDB_CODE_SUCCESS;
  if (pReader->flag == READER_STATUS_SUSPEND) {
    code = tsdbReaderResume2(pReader);
    if (code != TSDB_CODE_SUCCESS) {
      return code;
    }
  }
  code = doTsdbNextDataBlock2(pReader, hasNext);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }
  if (*hasNext) {
    code = releaseReaderIfComposed(pReader, pReader->status.composedDataBlock, acquired);
  }
  return code;
}

static void setExternalBlockScanPhase(STsdbReader* pReader,
                                      SSDataBlock* pBlock) {
  if (pBlock != NULL && pReader->type == TIMEWINDOW_RANGE_EXTERNAL) {
    pBlock->info.scanPhase =
        tsdbReaderExternalStepPhase(pReader->mainFirst, pReader->step);
  }
}

// Open the side reader that owns the phase MAIN_FIRST is entering and seed it
// from the main window edge it continues away from. An empty side window is
// not an error: the caller's phase loop skips straight to the next phase.
static int32_t openMainFirstSideReader(STsdbReader* pReader, bool isNext) {
  STsdbReader* pSide = pReader->innerReader[isNext ? 1 : 0];
  if (pSide == NULL || isEmptyQueryTimeWindow(&pSide->info.window)) {
    return TSDB_CODE_SUCCESS;
  }

  int32_t code = TSDB_CODE_SUCCESS;
  if (pSide->status.uidList.numOfTables > 0) {
    code = doOpenReaderImpl(pSide);
  }
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }

  int64_t seedKey = isNext ? pReader->info.window.ekey
                           : pReader->info.window.skey;
  return resetAllDataBlockScanInfo(pSide->status.pTableMap, seedKey,
                                   isNext ? 1 : -1,
                                   &pSide->suppInfo);
}

// Read one block from the active MAIN_FIRST phase. Empty or early-stopped
// phases advance internally so callers only observe one final end-of-stream.
// On success the reader that produced the block is pLastActiveReader.
static int32_t nextMainFirstExternalBlock(STsdbReader* pReader,
                                          bool* hasNext) {
  int32_t code = TSDB_CODE_SUCCESS;

  while (pReader->step != EXTERNAL_ROWS_DONE) {
    STsdbReader* pActiveReader = getExternalStepReader(pReader);

    if (!pReader->currentStepDone && pActiveReader != NULL &&
        !isEmptyQueryTimeWindow(&pActiveReader->info.window)) {
      code = nextExternalReaderBlock(pReader, pActiveReader, hasNext);
      if (code != TSDB_CODE_SUCCESS || *hasNext) {
        return code;
      }
    }

    // The finished step (MAIN/NEXT/PREV; INIT never reaches here) decides
    // which side reader, if any, MAIN_FIRST opens next. Only PREV has no
    // successor reader to open, so it alone re-arms currentStepDone.
    EContentData finishedStep = pReader->step;
    pReader->step = tsdbReaderNextExternalStep(true, finishedStep);
    pReader->currentStepDone = (finishedStep == EXTERNAL_ROWS_PREV);
    if (finishedStep == EXTERNAL_ROWS_MAIN) {
      code = openMainFirstSideReader(pReader, true);
    } else if (finishedStep == EXTERNAL_ROWS_NEXT) {
      code = openMainFirstSideReader(pReader, false);
    }

    if (code != TSDB_CODE_SUCCESS) {
      return code;
    }
  }

  return code;
}

int32_t tsdbNextDataBlock2(void* p, bool* hasNext) {
  int32_t        code = TSDB_CODE_SUCCESS;
  int32_t        lino = 0;
  SReaderStatus* pStatus = NULL;
  bool           acquired = false;

  STsdbReader* pReader = (STsdbReader*)p;
  TSDB_CHECK_NULL(pReader, code, lino, _end, TSDB_CODE_INVALID_PARA);
  TSDB_CHECK_NULL(hasNext, code, lino, _end, TSDB_CODE_INVALID_PARA);

  *hasNext = false;

  code = pReader->code;
  TSDB_CHECK_CODE(code, lino, _end);

  if ((pReader->type != TIMEWINDOW_RANGE_EXTERNAL &&
       isEmptyQueryTimeWindow(&pReader->info.window)) ||
      pReader->step == EXTERNAL_ROWS_DONE) {
    goto _end;
  }

  pStatus = &pReader->status;

  // NOTE: the following codes is used to perform test for suspend/resume for tsdbReader when it blocks the commit
  // the data should be ingested in round-robin and all the child tables should be createted before ingesting data
  // the version range of query will be used to identify the correctness of suspend/resume functions.
  // this function will be blocked before loading the SECOND block from vnode-buffer, and restart itself from sst-files
#if SUSPEND_RESUME_TEST
  if (!pReader->status.suspendInvoked && !pReader->status.loadFromFile) {
    tsem_wait(&pReader->resumeAfterSuspend);
  }
#endif

  code = tsdbAcquireReader(pReader);
  TSDB_CHECK_CODE(code, lino, _end);
  acquired = true;

  tsdbTrace("tsdb/read: %p, take read mutex, code: %d", pReader, code);

  if (pReader->type == TIMEWINDOW_RANGE_CONTAINED &&
      pReader->innerReader[0] == NULL && pReader->innerReader[1] == NULL) {
    code = nextContainedBlockUnderLock(pReader, hasNext, &acquired);
    TSDB_CHECK_CODE(code, lino, _end);
    if (*hasNext) {
      return code;
    }
    goto _release;
  }

  if (pReader->flag == READER_STATUS_SUSPEND) {
    code = tsdbReaderResume2(pReader);
    TSDB_CHECK_CODE(code, lino, _end);
  }

  if (pReader->type == TIMEWINDOW_RANGE_EXTERNAL &&
      pReader->mainFirst) {
    code = nextMainFirstExternalBlock(pReader, hasNext);
    TSDB_CHECK_CODE(code, lino, _end);

    if (*hasNext) {
      STsdbReader* pActiveReader = pReader->pLastActiveReader;
      setExternalBlockScanPhase(pReader,
                                pActiveReader->resBlockInfo.pResBlock);
      code = releaseReaderIfComposed(
          pReader, pActiveReader->status.composedDataBlock, &acquired);
      TSDB_CHECK_CODE(code, lino, _end);
      return code;
    }
    goto _release;
  }

  if (pReader->innerReader[0] != NULL &&
      pReader->step == EXTERNAL_ROWS_PREV &&
      !pReader->currentStepDone) {
    if (isEmptyQueryTimeWindow(&pReader->innerReader[0]->info.window)) {
      *hasNext = false;
    } else {
      code = nextExternalReaderBlock(
          pReader, pReader->innerReader[0], hasNext);
      TSDB_CHECK_CODE(code, lino, _end);
    }

    if (*hasNext) {
      pStatus = &pReader->innerReader[0]->status;
      if (pStatus->composedDataBlock) {
        tsdbTrace("tsdb/read: %p, unlock read mutex", pReader);
        code = tsdbReleaseReader(pReader);
        acquired = false;
        TSDB_CHECK_CODE(code, lino, _end);
      }
      return code;
    }
  }

  if (pReader->step == EXTERNAL_ROWS_PREV &&
      (pReader->currentStepDone || !*hasNext)) {
    /*
      PREV scan is done or has no more data or doesn't exist,
      move to the MAIN scan and prepare for it
    */
    pReader->step = tsdbReaderNextExternalStep(false, pReader->step);
    pReader->currentStepDone = false;

    if (!isEmptyQueryTimeWindow(&pReader->info.window)) {
      STsdbReader* pPrev = pReader->innerReader[0];
      bool prevWindowEmpty = pPrev != NULL &&
                             isEmptyQueryTimeWindow(&pPrev->info.window);
      if (prevWindowEmpty) {
        // A pruned PREV has no cursor boundary to hand off to MAIN.
        bool asc = ASCENDING_TRAVERSE(pReader->info.order);
        int64_t seedKey = asc ? pReader->info.window.skey
                              : pReader->info.window.ekey;
        bool saturated = asc ? seedKey == INT64_MIN : seedKey == INT64_MAX;
        if (!saturated) {
          seedKey += asc ? -1 : 1;
        }
        code = resetAllDataBlockScanInfo(pReader->status.pTableMap, seedKey,
                                         asc ? 1 : -1, &pReader->suppInfo);
        TSDB_CHECK_CODE(code, lino, _end);
        if (saturated) {
          // An unshiftable MAIN boundary is inclusive for STT.
          int32_t iter = 0;
          STableBlockScanInfo** ppInfo = NULL;
          while ((ppInfo = tSimpleHashIterate(pReader->status.pTableMap, ppInfo,
                                              &iter)) != NULL) {
            if (*ppInfo != NULL) {
              (*ppInfo)->sttKeyInfo.nextProcKey.ts = seedKey;
            }
          }
        }
      }

      if (pReader->status.uidList.numOfTables > 0) {
        code = doOpenReaderImpl(pReader);
      }
      TSDB_CHECK_CODE(code, lino, _end);

      if (pPrev != NULL && !prevWindowEmpty) {
        code = resetAllDataBlockScanInfo(pReader->status.pTableMap,
                                         pPrev->info.window.ekey, 1,
                                         &pReader->suppInfo);
        TSDB_CHECK_CODE(code, lino, _end);
      }
    }
  }

  // For external readers the main window must only be scanned while the MAIN
  // step is active and not finished early via tsdbReaderStepDone. Without the
  // step check, calls arriving after the MAIN -> NEXT transition would resume
  // draining the main reader, which may still hold data when the executor has
  // notified that all interpolation points are already produced.
  bool mainStepActive = (pReader->type == TIMEWINDOW_RANGE_CONTAINED) ||
                        (pReader->step == EXTERNAL_ROWS_MAIN && !pReader->currentStepDone);
  if (!isEmptyQueryTimeWindow(&pReader->info.window) && mainStepActive) {
    if (pReader->type == TIMEWINDOW_RANGE_EXTERNAL) {
      code = nextExternalReaderBlock(pReader, pReader, hasNext);
    } else {
      code = doTsdbNextDataBlock2(pReader, hasNext);
    }
    TSDB_CHECK_CODE(code, lino, _end);
  } else {
    *hasNext = false;
  }
  
  if (*hasNext) {
    pStatus = &pReader->status;
    if (pStatus->composedDataBlock) {
      tsdbTrace("tsdb/read: %p, unlock read mutex", pReader);
      code = tsdbReleaseReader(pReader);
      acquired = false;
      TSDB_CHECK_CODE(code, lino, _end);
    }
    return code;
  }

  if (pReader->step == EXTERNAL_ROWS_MAIN && !*hasNext &&
      pReader->innerReader[1] != NULL) {
    /*
      MAIN has no more data, prepare for the NEXT scan
    */
    pReader->step = tsdbReaderNextExternalStep(false, pReader->step);
    pReader->currentStepDone = false;

    if (!isEmptyQueryTimeWindow(&pReader->innerReader[1]->info.window)) {
      if (pReader->innerReader[1]->status.uidList.numOfTables > 0) {
        code = doOpenReaderImpl(pReader->innerReader[1]);
      }
      TSDB_CHECK_CODE(code, lino, _end);

      int32_t step = 1;
      code = resetAllDataBlockScanInfo(
          pReader->innerReader[1]->status.pTableMap,
          pReader->info.window.ekey, step,
          &pReader->innerReader[1]->suppInfo);
      TSDB_CHECK_CODE(code, lino, _end);
    }
  }

  if (pReader->innerReader[1] != NULL &&
      pReader->step == EXTERNAL_ROWS_NEXT &&
      !pReader->currentStepDone) {
    if (isEmptyQueryTimeWindow(&pReader->innerReader[1]->info.window)) {
      *hasNext = false;
    } else {
      code = nextExternalReaderBlock(
          pReader, pReader->innerReader[1], hasNext);
      TSDB_CHECK_CODE(code, lino, _end);
    }

    if (*hasNext) {
      pStatus = &pReader->innerReader[1]->status;
      if (pStatus->composedDataBlock) {
        tsdbTrace("tsdb/read: %p, unlock read mutex", pReader);
        code = tsdbReleaseReader(pReader);
        acquired = false;
        TSDB_CHECK_CODE(code, lino, _end);
      }
      return code;
    } else {
      pReader->currentStepDone = true;
      pReader->step = tsdbReaderNextExternalStep(false, pReader->step);
    }
  }

_release:
  tsdbTrace("tsdb/read: %p, unlock read mutex", pReader);
  code = tsdbReleaseReader(pReader);
  acquired = false;
  TSDB_CHECK_CODE(code, lino, _end);

_end:
  if (code != TSDB_CODE_SUCCESS) {
    tsdbError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  if (acquired) {
    tsdbTrace("tsdb/read: %p, unlock read mutex", pReader);
    (void)tsdbReleaseReader(pReader);
  }
  return code;
}

static void tightenReaderCutoffUnderLock(STsdbReader* pReader, STableBlockScanInfo* pScanInfo, int64_t cutoffTs) {
  bool asc = ASCENDING_TRAVERSE(pReader->info.order);
  if (asc) {
    if (cutoffTs < pReader->info.window.ekey) {
      pReader->info.window.ekey = cutoffTs;
    }
  } else {
    if (cutoffTs > pReader->info.window.skey) {
      pReader->info.window.skey = cutoffTs;
    }
  }

  if (pScanInfo->hasTableRange) {
    if (pReader->info.window.skey > pScanInfo->window.skey) {
      pScanInfo->window.skey = pReader->info.window.skey;
    }
    if (pReader->info.window.ekey < pScanInfo->window.ekey) {
      pScanInfo->window.ekey = pReader->info.window.ekey;
    }
  }

  if (pReader->flag != READER_STATUS_NORMAL) {
    return;
  }

  const STimeWindow* pEffWin = tableScanWindow(pReader, pScanInfo);
  pScanInfo->iter.window = *pEffWin;
  pScanInfo->iiter.window = *pEffWin;

  SSttBlockReader* pSttBlockReader = pReader->status.fileIter.pSttBlockReader;
  if (pSttBlockReader != NULL) {
    pSttBlockReader->window = *pEffWin;
    if (pScanInfo->sttKeyInfo.status == STT_FILE_HAS_DATA) {
      int64_t headTs = pSttBlockReader->currentKey.ts;
      if ((asc && headTs > pEffWin->ekey) || (!asc && headTs < pEffWin->skey)) {
        pScanInfo->sttKeyInfo.status = STT_FILE_NO_DATA;
      }
    }
  }

  SArray* pLevels = pReader->status.pLDataIterArray;
  if (pLevels != NULL) {
    int32_t numLevels = (int32_t)taosArrayGetSize(pLevels);
    for (int32_t lvl = 0; lvl < numLevels; ++lvl) {
      SArray* pFileIters = taosArrayGetP(pLevels, lvl);
      if (pFileIters == NULL) {
        continue;
      }
      int32_t numIters = (int32_t)taosArrayGetSize(pFileIters);
      for (int32_t idx = 0; idx < numIters; ++idx) {
        SLDataIter* pLIter = taosArrayGetP(pFileIters, idx);
        if (pLIter == NULL) {
          continue;
        }
        if (asc) {
          if (pEffWin->ekey < pLIter->timeWindow.ekey) {
            pLIter->timeWindow.ekey = pEffWin->ekey;
          }
        } else {
          if (pEffWin->skey > pLIter->timeWindow.skey) {
            pLIter->timeWindow.skey = pEffWin->skey;
          }
        }
      }
    }
  }
}

// A suspended reader has released its scan state. Let its next read resume it.
bool tsdbReaderFilesetEnd2(void* ptr, int64_t* endTs) {
  STsdbReader* reader = ptr;
  if (tsdbAcquireReader(reader) != TSDB_CODE_SUCCESS) {
    return false;
  }
  SReaderStatus* status = &reader->status;
  SDataBlockIter* blocks = &status->blockIter;
  bool asc = ASCENDING_TRAVERSE(reader->info.order);
  bool known = false;
  if (reader->flag == READER_STATUS_NORMAL && status->loadFromFile &&
      reader->type == TIMEWINDOW_RANGE_CONTAINED && status->pCurrentFileset &&
      status->fBlockDumpInfo.allDumped && blocks->numOfBlocks > 0 &&
      blocks->index == (asc ? blocks->numOfBlocks - 1 : 0) &&
      tSimpleHashGetSize(status->pTableMap) == 1) {
    int32_t iter = 0;
    STableBlockScanInfo** scan =
        tSimpleHashIterate(status->pTableMap, NULL, &iter);
    if (scan && *scan && (*scan)->iterInit && !(*scan)->iter.hasVal &&
        !(*scan)->iiter.hasVal &&
        (*scan)->sttKeyInfo.status == STT_FILE_NO_DATA) {
      int32_t fid = status->pCurrentFileset->fid;
      const STsdbKeepCfg* cfg = &reader->pTsdb->keepCfg;
      if (fid > tsdbKeyFid(INT64_MIN, cfg->days, cfg->precision) &&
          fid < tsdbKeyFid(INT64_MAX, cfg->days, cfg->precision)) {
        STimeWindow win;
        tsdbFidKeyRange(fid, cfg->days, cfg->precision, &win.skey, &win.ekey);
        *endTs = asc ? win.ekey : win.skey;
        known = true;
      }
    }
  }
  (void)tsdbReleaseReader(reader);
  return known;
}

int32_t tsdbNextDataBlockWithCutoff2(void* p, int64_t cutoffTs, bool* hasNext) {
  int32_t              code = TSDB_CODE_SUCCESS;
  int32_t              lino = 0;
  bool                 acquired = false;
  int32_t              iter = 0;
  STableBlockScanInfo* pScanInfo = NULL;

  STsdbReader* pReader = (STsdbReader*)p;
  TSDB_CHECK_NULL(pReader, code, lino, _end, TSDB_CODE_INVALID_PARA);
  TSDB_CHECK_NULL(hasNext, code, lino, _end, TSDB_CODE_INVALID_PARA);

  *hasNext = false;

  code = tsdbAcquireReader(pReader);
  TSDB_CHECK_CODE(code, lino, _end);
  acquired = true;

  tsdbTrace("tsdb/read-cutoff: %p, take read mutex, cutoff:%" PRId64, pReader, cutoffTs);

  code = pReader->code;
  TSDB_CHECK_CODE(code, lino, _end);

  if (pReader->type != TIMEWINDOW_RANGE_CONTAINED || pReader->groupReader || pReader->bFilesetDelimited ||
      pReader->innerReader[0] != NULL || pReader->innerReader[1] != NULL ||
      pReader->info.execMode == READER_EXEC_ROWS || pReader->status.pTableMap == NULL ||
      tSimpleHashGetSize(pReader->status.pTableMap) != 1) {
    code = TSDB_CODE_INVALID_PARA;
    TSDB_CHECK_CODE(code, lino, _end);
  }

  STableBlockScanInfo** ppInfo = tSimpleHashIterate(pReader->status.pTableMap, NULL, &iter);
  if (ppInfo == NULL || *ppInfo == NULL) {
    code = TSDB_CODE_INTERNAL_ERROR;
    TSDB_CHECK_CODE(code, lino, _end);
  }
  pScanInfo = *ppInfo;

  tightenReaderCutoffUnderLock(pReader, pScanInfo, cutoffTs);

  if (isEmptyQueryTimeWindow(tableScanWindow(pReader, pScanInfo))) {
    clearLastScanBlock(pReader);
    goto _release;
  }

  code = nextContainedBlockUnderLock(pReader, hasNext, &acquired);
  TSDB_CHECK_CODE(code, lino, _end);

  if (*hasNext) {
    return code;
  }

_release:
  tsdbTrace("tsdb/read-cutoff: %p, unlock read mutex", pReader);
  code = tsdbReleaseReader(pReader);
  acquired = false;
  TSDB_CHECK_CODE(code, lino, _end);

_end:
  if (code != TSDB_CODE_SUCCESS) {
    tsdbError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  if (acquired) {
    tsdbTrace("tsdb/read-cutoff: %p, unlock read mutex", pReader);
    (void)tsdbReleaseReader(pReader);
  }
  return code;
}

// Block SMA is enabled per column. A column without it has no statistics in any
// block, so its absence from the block SMA means "unknown", not "all NULL".
// Synthesizing an all-NULL aggregate for it would let MAX/LAST prune a block
// that may hold values, so those columns are left unknown (colId -1). Columns
// with block SMA enabled but missing from this block's record still get the
// synthesized all-NULL aggregate LAST needs.
//
// The enabled-but-missing branch rests on two invariants:
//   1. A column's block-SMA flag is fixed at creation (CREATE TABLE ... SMA(...)).
//      ALTER STB ADD COLUMN carries no field flags, so columns added later are
//      SMA-enabled by default and existing flags never change. The flag thus
//      identifies one fixed set of columns for the lifetime of the data. The
//      only path that rewrites existing flags is the create-as-alter replay of
//      SML/TAOX (mndBuildStbFromAlter), which no user statement reaches.
//   2. When a block is written, the writer emits one aggregate for every
//      SMA-enabled column that has at least one value in that block
//      (tsdbDataFileDoWriteBlockData). A missing record therefore means the
//      column had no value there: either the whole column was NULL, or the
//      column did not exist yet. In both cases numOfNull == numOfRows is exact.
//      A head-only repair that cannot read the SMA file keeps the data blocks
//      but drops the .sma from the file set (tsdbRepairBuildHeadOnlyBrinRecord)
//      and leaves empty records for blocks that do hold values, so the
//      synthesis in tsdbRetrieveDatablockSMA2 only applies to a file set that
//      still has its sma file.
//
// Cross-version note: when reading data files written by an older release, the
// synthesis is safe as long as that release also wrote block SMA for every
// enabled column, and for columns added later the missing record is still the
// all-NULL case. Do not extend the synthesis to a column whose enablement is
// unknown; updateBlockSMAInfo deliberately caches "unknown" as false for a
// column it cannot find in the schema.
static int32_t doFillNullColSMA(SBlockLoadSuppInfo* pSup, int32_t numOfRows, int32_t numOfCols,
                                SColumnDataAgg* pTsAgg) {
  // do fill all null column value SMA info
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  int32_t i = 0, j = 0;
  int32_t size = 0;
  // LAST_NULL_ONLY and MAX_ONLY may bypass the smaValid gate, so either can
  // see a column whose block SMA is disabled. Both apply the per-column flags
  // cached by updateBlockSMAInfo: disabled columns stay unknown, while enabled
  // ones absent from this block's record get the synthesized all-NULL
  // aggregate. The other synthesized mode already requires every requested
  // column to have SMA enabled.
  bool onlySmaEnabledCols =
      pSup != NULL && (pSup->blockSmaMode == TSD_READER_BLOCK_SMA_MODE_LAST_NULL_ONLY ||
                       pSup->blockSmaMode == TSD_READER_BLOCK_SMA_MODE_MAX_ONLY);

  TSDB_CHECK_NULL(pSup, code, lino, _end, TSDB_CODE_INVALID_PARA);

  size = (int32_t)TARRAY2_SIZE(&pSup->colAggArray);
  code = TARRAY2_INSERT_PTR(&pSup->colAggArray, 0, pTsAgg);
  TSDB_CHECK_CODE(code, lino, _end);

  size++;

  while (j < numOfCols && i < size) {
    SColumnDataAgg* pAgg = &pSup->colAggArray.data[i];
    if (pAgg->colId == pSup->colId[j]) {
      i += 1;
      j += 1;
    } else if (pAgg->colId < pSup->colId[j]) {
      i += 1;
    } else if (pSup->colId[j] < pAgg->colId) {
      if (pSup->colId[j] != PRIMARYKEY_TIMESTAMP_COL_ID &&
          (!onlySmaEnabledCols || pSup->colHasSma[j])) {
        SColumnDataAgg nullColAgg = {.colId = pSup->colId[j], .numOfNull = numOfRows};
        code = TARRAY2_INSERT_PTR(&pSup->colAggArray, i, &nullColAgg);
        TSDB_CHECK_CODE(code, lino, _end);

        i += 1;
        size++;
      }
      j += 1;
    }
  }

  while (j < numOfCols) {
    if (pSup->colId[j] != PRIMARYKEY_TIMESTAMP_COL_ID &&
        (!onlySmaEnabledCols || pSup->colHasSma[j])) {
      SColumnDataAgg nullColAgg = {.colId = pSup->colId[j], .numOfNull = numOfRows};
      code = TARRAY2_INSERT_PTR(&pSup->colAggArray, i, &nullColAgg);
      TSDB_CHECK_CODE(code, lino, _end);

      i += 1;
    }
    j++;
  }

_end:
  if (code != TSDB_CODE_SUCCESS) {
    tsdbError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

static int32_t doInsertPrimaryTsColSMA(SBlockLoadSuppInfo* pSup, SColumnDataAgg* pTsAgg) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;

  TSDB_CHECK_NULL(pSup, code, lino, _end, TSDB_CODE_INVALID_PARA);
  TSDB_CHECK_NULL(pTsAgg, code, lino, _end, TSDB_CODE_INVALID_PARA);

  code = TARRAY2_INSERT_PTR(&pSup->colAggArray, 0, pTsAgg);
  TSDB_CHECK_CODE(code, lino, _end);

_end:
  if (code != TSDB_CODE_SUCCESS) {
    tsdbError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

int32_t tsdbRetrieveDatablockSMA2(void* reader, SSDataBlock* pDataBlock,
                                  bool* allHave, bool* hasNullSMA,
                                  int64_t* pSourceRows) {
  STsdbReader* pReader = reader;
  if (pSourceRows != NULL) *pSourceRows = 0;
  int32_t             code = TSDB_CODE_SUCCESS;
  int32_t             lino = 0;
  SColumnDataAgg**    pBlockSMA = NULL;
  SFileDataBlockInfo* pBlockInfo = NULL;
  bool                synthesizeAllNullSma = false;

  TSDB_CHECK_NULL(pReader, code, lino, _end, TSDB_CODE_INVALID_PARA);
  TSDB_CHECK_NULL(pDataBlock, code, lino, _end, TSDB_CODE_INVALID_PARA);
  TSDB_CHECK_NULL(allHave, code, lino, _end, TSDB_CODE_INVALID_PARA);

  pBlockSMA = &pDataBlock->pBlockAgg;
  *allHave = false;
  *pBlockSMA = NULL;

  if (pReader->type == TIMEWINDOW_RANGE_EXTERNAL) {
    goto _end;
  }

  SBlockLoadSuppInfo* pSup = &pReader->suppInfo;
  bool remoteFilter = pSup->blockSmaMode == TSD_READER_BLOCK_SMA_MODE_REMOTE_FILTER;
  // LAST needs complete column statistics to infer NULL values. LAST_NULL_ONLY
  // and MAX_ONLY both bypass the smaValid gate below and share the same safety
  // check in doFillNullColSMA: columns whose SMA is enabled but absent from
  // this block get a synthesized all-NULL aggregate, while columns with SMA
  // disabled stay unknown so MAX/LAST cannot mistake "no statistics" for
  // "all NULL". They consume the record column by column, so the bypass only
  // pays off when some queried column has block SMA enabled; when none does,
  // every queried column would stay unknown and the block is read as data
  // anyway, so the record read is skipped.
  bool perColumnSma = pSup->smaOnAnyCol &&
                      (pSup->blockSmaMode == TSD_READER_BLOCK_SMA_MODE_LAST_NULL_ONLY ||
                       pSup->blockSmaMode == TSD_READER_BLOCK_SMA_MODE_MAX_ONLY);
  if (pReader->status.composedDataBlock || (!pSup->smaValid && !remoteFilter && !perColumnSma)) {
    goto _end;
  }

  code = getCurrentBlockInfo(&pReader->status.blockIter, &pBlockInfo, pReader->idStr);
  TSDB_CHECK_CODE(code, lino, _end);

  SSDataBlock* pResBlock = pReader->resBlockInfo.pResBlock;
  if (pResBlock->info.id.uid != pBlockInfo->uid) {
    goto _end;
  }

  int64_t st = taosGetTimestampUs();
  TARRAY2_CLEAR(&pSup->colAggArray, 0);

  SBrinRecord pRecord;
  blockInfoToRecord(&pRecord, pBlockInfo, pSup);
  code = tsdbDataFileReadBlockSma(pReader->pFileReader, &pRecord, &pSup->colAggArray);
  if (code != TSDB_CODE_SUCCESS) {
    tsdbDebug("vgId:%d, failed to load block SMA for uid %" PRIu64 ", code:%s, %s", 0, pBlockInfo->uid, tstrerror(code),
              pReader->idStr);
    TSDB_CHECK_CODE(code, lino, _end);
  }

  // Filters can use individual persisted aggregates even when another projected column has SMA disabled.
  *allHave = !remoteFilter || pSup->smaValid;
  // The writer leaves a record empty for a block in which no SMA-enabled column had a value,
  // and the modes below synthesize all-NULL for such a block as long as the file set still has
  // its sma file. A head-only repair that could not read that file drops it from the file set
  // and writes empty records for blocks that do hold values; without the file nothing is known,
  // so the block is read as data instead.
  bool smaFilePresent = tsdbDataFileReaderHasSma(pReader->pFileReader);
  synthesizeAllNullSma = smaFilePresent &&
                         ((pSup->blockSmaMode == TSD_READER_BLOCK_SMA_MODE_LAST_NULL_ONLY) ||
                          (pSup->blockSmaMode == TSD_READER_BLOCK_SMA_MODE_MAX_ONLY) ||
                          (pSup->blockSmaMode == TSD_READER_BLOCK_SMA_MODE_NUM_OF_NULL_ONLY &&
                           pSup->colAggArray.size <= 0));
  if (pSup->colAggArray.size <= 0 && !synthesizeAllNullSma) {
    *allHave = false;
    goto _end;
  }

  // always load the first primary timestamp column data
  SColumnDataAgg* pTsAgg = &pSup->tsColAgg;

  pTsAgg->numOfNull = 0;
  pTsAgg->colId = PRIMARYKEY_TIMESTAMP_COL_ID;
  if (pResBlock->info.lastScanCandidate) {
    pTsAgg->min = pBlockInfo->firstKey;
    pTsAgg->max = pBlockInfo->lastKey;
  } else {
    pTsAgg->min = pResBlock->info.window.skey;
    pTsAgg->max = pResBlock->info.window.ekey;
  }

  // update the number of NULL data rows
  size_t numOfCols = pSup->numOfCols;

  size_t num = taosArrayGetSize(pResBlock->pDataBlock);
  if (pResBlock->pBlockAggBuf == NULL || pResBlock->pBlockAggBufSize != num) {
    SColumnDataAgg* pBlockAggBuf = taosMemoryRealloc(pResBlock->pBlockAggBuf, num * sizeof(SColumnDataAgg));
    TSDB_CHECK_NULL(pBlockAggBuf, code, lino, _end, terrno);
    pResBlock->pBlockAggBuf = pBlockAggBuf;
    pResBlock->pBlockAggBufSize = num;
  }
  pResBlock->pBlockAgg = pResBlock->pBlockAggBuf;
  for (size_t i = 0; i < num; ++i) {
    pResBlock->pBlockAgg[i].colId = -1;
  }

  for (size_t k = 0; k < numOfCols; ++k) {
    TSDB_CHECK_CONDITION(pSup->slotId[k] >= 0 && (size_t)pSup->slotId[k] < num, code, lino, _end,
                         TSDB_CODE_INVALID_PARA);
  }

  if (synthesizeAllNullSma) {
    code = doFillNullColSMA(pSup, pBlockInfo->numRow, numOfCols, pTsAgg);
  } else {
    code = doInsertPrimaryTsColSMA(pSup, pTsAgg);
  }
  TSDB_CHECK_CODE(code, lino, _end);

  size_t size = pSup->colAggArray.size;

  int32_t i = 0, j = 0;
  while (j < numOfCols && i < size) {
    SColumnDataAgg* pAgg = &pSup->colAggArray.data[i];
    if (pAgg->colId == pSup->colId[j]) {
      pResBlock->pBlockAgg[pSup->slotId[j]] = *pAgg;
      i += 1;
      j += 1;
    } else if (pAgg->colId < pSup->colId[j]) {
      i += 1;
    } else if (pSup->colId[j] < pAgg->colId) {
      pResBlock->pBlockAgg[pSup->slotId[j]].colId = -1;
      *allHave = false;
      j += 1;
    }
  }

  while (j < numOfCols) {
    pResBlock->pBlockAgg[pSup->slotId[j]].colId = -1;
    *allHave = false;
    j += 1;
  }

  *pBlockSMA = pResBlock->pBlockAgg;
  if (pSourceRows != NULL) *pSourceRows = pBlockInfo->numRow;
  pReader->cost.smaDataLoad += 1;

  double elapsedTime = (taosGetTimestampUs() - st) / 1000.0;
  pReader->cost.smaLoadTime += elapsedTime;

  tsdbDebug("vgId:%d, succeed to load block SMA for uid %" PRIu64 ", %s", 0, pBlockInfo->uid, pReader->idStr);

_end:
  if (code != TSDB_CODE_SUCCESS) {
    tsdbError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

static int32_t doRetrieveDataBlock(STsdbReader* pReader, SSDataBlock** pBlock) {
  int32_t              code = TSDB_CODE_SUCCESS;
  int32_t              lino = 0;
  SReaderStatus*       pStatus = NULL;
  SFileDataBlockInfo*  pBlockInfo = NULL;
  STableBlockScanInfo* pBlockScanInfo = NULL;
  bool                 reset = false;

  TSDB_CHECK_NULL(pReader, code, lino, _end, TSDB_CODE_INVALID_PARA);
  TSDB_CHECK_NULL(pBlock, code, lino, _end, TSDB_CODE_INVALID_PARA);

  pStatus = &pReader->status;
  *pBlock = NULL;

  code = getCurrentBlockInfo(&pStatus->blockIter, &pBlockInfo, pReader->idStr);
  TSDB_CHECK_CODE(code, lino, _end);

  code = pReader->code;
  TSDB_CHECK_CODE(code, lino, _end);

  code = getTableBlockScanInfo(pStatus->pTableMap, pBlockInfo->uid, &pBlockScanInfo, pReader->idStr);
  TSDB_CHECK_CODE(code, lino, _end);

  if (pReader->lastScan.active) {
    return retrieveLastScanBlock(pReader, NULL, 0, false, pBlock);
  }

  reset = true;
  code = doLoadFileBlockData(pReader, &pStatus->blockIter, pBlockScanInfo->uid);
  TSDB_CHECK_CODE(code, lino, _end);

  code = copyBlockDataToSDataBlock(pReader, &pBlockScanInfo->lastProcKey, false);
  TSDB_CHECK_CODE(code, lino, _end);

  *pBlock = pReader->resBlockInfo.pResBlock;

_end:
  if (code != TSDB_CODE_SUCCESS) {
    tsdbError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
    if (reset) {
      resetFileBlockData(pReader);
    }
  }
  return code;
}

int32_t tsdbRetrieveDataBlock2(void* p, SSDataBlock** pBlock) {
  int32_t      code = TSDB_CODE_SUCCESS;
  int32_t      lino = 0;
  STsdbReader* pTReader = NULL;
  int64_t      startUs = taosGetTimestampUs();

  STsdbReader* pReader = (STsdbReader*)p;
  TSDB_CHECK_NULL(pReader, code, lino, _end, TSDB_CODE_INVALID_PARA);
  TSDB_CHECK_NULL(pBlock, code, lino, _end, TSDB_CODE_INVALID_PARA);

  *pBlock = NULL;

  pTReader = pReader;
  if (pReader->type == TIMEWINDOW_RANGE_EXTERNAL) {
    pTReader = getExternalStepReader(pReader);
    if (pTReader == NULL) {
      // Retrieve is valid only after next reports a block; DONE is misuse.
      code = TSDB_CODE_INVALID_PARA;
      TSDB_CHECK_CODE(code, lino, _end);
    }
  }

  SReaderStatus* pStatus = &pTReader->status;
  if (pStatus->composedDataBlock || pReader->info.execMode == READER_EXEC_ROWS) {
    //    tsdbReaderSuspend2(pReader);
    //    tsdbReaderResume2(pReader);
    *pBlock = pTReader->resBlockInfo.pResBlock;
    setExternalBlockScanPhase(pReader, *pBlock);
    goto _end;
  }

  code = doRetrieveDataBlock(pTReader, pBlock);
  if (code == TSDB_CODE_SUCCESS) captureLogicalScanBlock(pTReader, *pBlock);
  else clearLogicalScanCandidate(pTReader);
  setExternalBlockScanPhase(pReader, *pBlock);

  tsdbTrace("tsdb/read-retrieve: %p, unlock read mutex", pReader);
  (void)tsdbReleaseReader(pReader);
  TSDB_CHECK_CODE(code, lino, _end);

  //  tsdbReaderSuspend2(pReader);
  //  tsdbReaderResume2(pReader);
_end:
  if (pReader != NULL) {
    pReader->cost.retrieveCalls += 1;
    pReader->cost.retrieveElapsed += (double)(taosGetTimestampUs() - startUs) / 1000.0;
  }
  if (code != TSDB_CODE_SUCCESS) {
    tsdbError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

int32_t tsdbReaderReset2(void* p, SQueryTableDataCond* pCond) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  bool    acquired = false;

  STsdbReader* pReader = (STsdbReader*)p;
  tsdbTrace("tsdb/reader-reset: %p, take read mutex", pReader);
  code = tsdbAcquireReader(pReader);
  TSDB_CHECK_CODE(code, lino, _end);
  acquired = true;

  TSDB_CHECK_NULL(pCond, code, lino, _end, TSDB_CODE_INVALID_PARA);

  clearLogicalScanCandidate(pReader);
  releaseLogicalScanReplay(pReader);
  pReader->logicalScanStarted = false;
  pReader->logicalScanFinished = false;
  pReader->logicalScanFilePending = false;

  if (pReader->type == TIMEWINDOW_RANGE_EXTERNAL || pReader->innerReader[0] != NULL ||
      pReader->innerReader[1] != NULL) {
    // Defect guard: reset unconditionally drops the reader to
    // TIMEWINDOW_RANGE_CONTAINED below, which would orphan the prev/next
    // inner readers and silently break the 3-segment external scan. The
    // interp reuse paths re-open the reader (close + open) instead of
    // resetting it, so this is currently unreachable; fail loudly rather
    // than corrupt results if a future caller hits it.
    tsdbError("%s tsdbReaderReset2 is not supported for external (3-segment) readers", pReader->idStr);
    code = TSDB_CODE_INVALID_PARA;
    TSDB_CHECK_CODE(code, lino, _end);
  }

  code = setLastScanPolicy(pReader, pCond);
  TSDB_CHECK_CODE(code, lino, _end);


  if (pReader->groupReader) {
    code = pReader->code;
    TSDB_CHECK_CODE(code, lino, _end);
    code = clearReaderGroupResources(pReader);
    TSDB_CHECK_CODE(code, lino, _end);
    pReader->info.order = pCond->order;
    code = resetAllDataBlockScanInfo(pReader->status.pTableMap, 0, ASCENDING_TRAVERSE(pCond->order) ? 1 : -1,
                                     &pReader->suppInfo);
    TSDB_CHECK_CODE(code, lino, _end);
    code = startReaderGroup(pReader);
    TSDB_CHECK_CODE(code, lino, _end);
    goto _release;
  }

  pReader->step = EXTERNAL_ROWS_INIT;
  pReader->currentStepDone = false;

  SReaderStatus*  pStatus = &pReader->status;
  SDataBlockIter* pBlockIter = &pStatus->blockIter;

  pReader->info.order = pCond->order;
  pReader->info.blockRowLimit = pCond->blockRowLimit;
  pReader->type = TIMEWINDOW_RANGE_CONTAINED;
  code = updateQueryTimeWindow(pReader->pTsdb, &pCond->twindows, &pReader->info.window);
  TSDB_CHECK_CODE(code, lino, _end);

  if (pReader->flag == READER_STATUS_NORMAL && pReader->pReadSnap == NULL) {
    code = TSDB_CODE_INTERNAL_ERROR;
    TSDB_CHECK_CODE(code, lino, _end);
  }

  if (isEmptyQueryTimeWindow(&pReader->info.window)) {
    pStatus->loadFromFile = false;
    pStatus->pTableIter = NULL;
    pStatus->pProcMemTableIter = NULL;
    pStatus->pCurrentFileset = NULL;
    tsdbDataFileReaderClose(&pReader->pFileReader);
    clearDataBlockIterator(pBlockIter, shouldFreePkBuf(&pReader->suppInfo));

    bool    asc = ASCENDING_TRAVERSE(pReader->info.order);
    int32_t step = asc ? 1 : -1;
    int64_t ts = 0;
    if (asc) {
      ts = (pReader->info.window.skey > INT64_MIN) ? pReader->info.window.skey - 1 : pReader->info.window.skey;
    } else {
      ts = (pReader->info.window.ekey < INT64_MAX) ? pReader->info.window.ekey + 1 : pReader->info.window.ekey;
    }
    code = resetAllDataBlockScanInfo(pStatus->pTableMap, ts, step,
                                     &pReader->suppInfo);
    TSDB_CHECK_CODE(code, lino, _end);
    goto _release;
  }

  int32_t numOfTables = pStatus->uidList.numOfTables;
  if (numOfTables == 0) {
    goto _release;
  }

  if (pReader->flag == READER_STATUS_SUSPEND && pReader->pReadSnap == NULL) {
    code = takeReaderSnapshot(pReader);
    TSDB_CHECK_CODE(code, lino, _end);
  }

  pStatus->loadFromFile = true;
  pStatus->pTableIter = NULL;

  // allocate buffer in order to load data blocks from file
  memset(&pReader->suppInfo.tsColAgg, 0, sizeof(SColumnDataAgg));

  // colHasSma/smaOnAnyCol are intentionally not reset here: the requested column
  // list (colId) is fixed at tsdbReaderCreate and the reset keeps the same schema,
  // so the cached per-column block-SMA flags still describe this reader.
  pReader->suppInfo.tsColAgg.colId = PRIMARYKEY_TIMESTAMP_COL_ID;
  pReader->suppInfo.blockSmaMode = TSD_READER_BLOCK_SMA_MODE_NORMAL;
  tsdbDataFileReaderClose(&pReader->pFileReader);

  code = initFilesetIterator(&pStatus->fileIter, pReader->pReadSnap->pfSetArray, pReader);
  TSDB_CHECK_CODE(code, lino, _end);

  code = resetDataBlockIterator(pBlockIter, pReader->info.order, shouldFreePkBuf(&pReader->suppInfo), pReader->idStr);
  TSDB_CHECK_CODE(code, lino, _end);

  code = resetTableListIndex(&pReader->status, pReader->idStr);
  TSDB_CHECK_CODE(code, lino, _end);

  bool    asc = ASCENDING_TRAVERSE(pReader->info.order);
  int32_t step = asc ? 1 : -1;
  int64_t ts = 0;
  if (asc) {
    ts = (pReader->info.window.skey > INT64_MIN) ? pReader->info.window.skey - 1 : pReader->info.window.skey;
  } else {
    ts = (pReader->info.window.ekey < INT64_MAX) ? pReader->info.window.ekey + 1 : pReader->info.window.ekey;
  }
  code = resetAllDataBlockScanInfo(pStatus->pTableMap, ts, step,
                                   &pReader->suppInfo);
  TSDB_CHECK_CODE(code, lino, _end);

  // no data in files, let's try buffer in memory
  if (pStatus->fileIter.numOfFiles == 0) {
    pStatus->loadFromFile = false;
    code = resetTableListIndex(pStatus, pReader->idStr);
    TSDB_CHECK_CODE(code, lino, _end);
  } else {
    code = prepareLogicalScanFile(pReader);
    if (code != TSDB_CODE_SUCCESS) {
      tsdbError("%p reset reader failed, numOfTables:%d, query range:%" PRId64 " - %" PRId64 " in query %s", pReader,
                numOfTables, pReader->info.window.skey, pReader->info.window.ekey, pReader->idStr);
      TSDB_CHECK_CODE(code, lino, _end);
    }
  }

  tsdbDebug("%p reset reader, suid:%" PRIu64 ", numOfTables:%d, skey:%" PRId64 ", query range:%" PRId64 " - %" PRId64
            " in query %s",
            pReader, pReader->info.suid, numOfTables, pCond->twindows.skey, pReader->info.window.skey,
            pReader->info.window.ekey, pReader->idStr);

_release:
  code = tsdbReleaseReader(pReader);
  acquired = false;
  TSDB_CHECK_CODE(code, lino, _end);

_end:
  if (code != TSDB_CODE_SUCCESS) {
    tsdbError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  if (acquired) {
    (void)tsdbReleaseReader(pReader);
  }
  return code;
}

int32_t tsdbGetBucketIndex(int32_t startRow, int32_t bucketRange, int32_t numOfRows, int32_t numOfBucket) {
  if (numOfBucket <= 0 || bucketRange <= 0 || numOfRows < startRow) {
    return 0;
  }
  // numOfRows - startRow can exceed INT32_MAX, so compute it in 64 bits and clamp to the last bucket
  int64_t bucketIndex = ((int64_t)numOfRows - startRow) / bucketRange;
  return bucketIndex > numOfBucket - 1 ? numOfBucket - 1 : (int32_t)bucketIndex;
}

void tsdbGetDataBlock(STsdbReader* pReader, SSDataBlock** pBlock) {
  *pBlock = pReader->resBlockInfo.pResBlock;
}

int32_t tsdbSetReaderCapacity(void* pReaderArg, int32_t capacity) {
  STsdbReader* pReader = (STsdbReader*)pReaderArg;
  if (pReader == NULL || capacity <= 0) {
    return TSDB_CODE_INVALID_PARA;
  }
  if (pReader->resBlockInfo.pResBlock != NULL &&
      pReader->resBlockInfo.pResBlock->info.capacity < capacity) {
    int32_t code = blockDataEnsureCapacity(pReader->resBlockInfo.pResBlock, (uint32_t)capacity);
    if (code != TSDB_CODE_SUCCESS) {
      return code;
    }
  }
  pReader->resBlockInfo.capacity = capacity;
  return TSDB_CODE_SUCCESS;
}

int32_t tsdbSetDataBlock(STsdbReader* pReader, SSDataBlock* pBlock) {
  SColumnInfoData* pPrimaryTsCol = NULL;
  int32_t          code = checkSlotIdsInResBlock(&pReader->suppInfo, pBlock);
  if (code == TSDB_CODE_SUCCESS && pBlock != NULL) {
    code = bdGetColumnInfoData(pBlock, pReader->suppInfo.slotId[0], &pPrimaryTsCol);
  }
  if (code != TSDB_CODE_SUCCESS) {
    tsdbError("%s failed to bind the result block since %s, %s", __func__, tstrerror(code), pReader->idStr);
    return code;
  }

  // External scan phases share the same slot layout and borrowed output.
  // A cached side reader may resume after the executor frees the old block.
  pReader->resBlockInfo.pResBlock = pBlock;
  pReader->status.pPrimaryTsCol = pPrimaryTsCol;
  for (size_t i = 0; i < ARRAY_SIZE(pReader->innerReader); ++i) {
    STsdbReader* pInner = pReader->innerReader[i];
    if (pInner != NULL && !pInner->resBlockInfo.freeBlock) {
      pInner->resBlockInfo.pResBlock = pBlock;
      pInner->status.pPrimaryTsCol = pPrimaryTsCol;
    }
  }
  return TSDB_CODE_SUCCESS;
}

int32_t tsdbGetFileBlocksDistInfo2(STsdbReader* pReader, STableBlockDistInfo* pTableBlockInfo) {
  int32_t       code = TSDB_CODE_SUCCESS;
  int32_t       lino = 0;
  const int32_t numOfBuckets = 20.0;
  bool          acquired = false;

  TSDB_CHECK_NULL(pTableBlockInfo, code, lino, _end, TSDB_CODE_INVALID_PARA);

  pTableBlockInfo->totalSize = 0;
  pTableBlockInfo->totalRows = 0;
  pTableBlockInfo->numOfVgroups = 1;

  // find the start data block in file
  code = tsdbAcquireReader(pReader);
  TSDB_CHECK_CODE(code, lino, _end);
  acquired = true;

  if (pReader->flag == READER_STATUS_SUSPEND) {
    code = tsdbReaderResume2(pReader);
    TSDB_CHECK_CODE(code, lino, _end);
  }

  SMergeTreeConf conf = {
      .pReader = pReader,
      .pSchema = pReader->info.pSchema,
      .pCols = pReader->suppInfo.colId,
      .numOfCols = pReader->suppInfo.numOfCols,
      .suid = pReader->info.suid,
  };

  SReaderStatus* pStatus = &pReader->status;
  if (pStatus->pCurrentFileset != NULL) {
    pTableBlockInfo->numOfSttRows += tsdbGetRowsInSttFiles(pStatus->pCurrentFileset, pStatus->pLDataIterArray,
                                                           pReader->pTsdb, &conf, pReader->idStr);
  }

  STsdbCfg* pc = &pReader->pTsdb->pVnode->config.tsdbCfg;
  pTableBlockInfo->defMinRows = pc->minRows;
  pTableBlockInfo->defMaxRows = pc->maxRows;

  int32_t bucketRange = ceil(((double)(pc->maxRows - pc->minRows)) / numOfBuckets);
  if (bucketRange <= 0) bucketRange = 1;

  pTableBlockInfo->numOfFiles += 1;

  int32_t numOfTables = pStatus->uidList.numOfTables;

  SDataBlockIter* pBlockIter = &pStatus->blockIter;
  pTableBlockInfo->numOfFiles += pStatus->fileIter.numOfFiles;

  if (pBlockIter->numOfBlocks > 0) {
    pTableBlockInfo->numOfBlocks += pBlockIter->numOfBlocks;
  }

  pTableBlockInfo->numOfTables = numOfTables;
  bool hasNext = (pBlockIter->numOfBlocks > 0);

  while (true) {
    if (hasNext) {
      SFileDataBlockInfo* pBlockInfo = NULL;
      code = getCurrentBlockInfo(pBlockIter, &pBlockInfo, pReader->idStr);
      TSDB_CHECK_CODE(code, lino, _end);

      int32_t numOfRows = pBlockInfo->numRow;

      pTableBlockInfo->totalRows += numOfRows;

      if (numOfRows > pTableBlockInfo->maxRows) {
        pTableBlockInfo->maxRows = numOfRows;
      }

      if (numOfRows < pTableBlockInfo->minRows) {
        pTableBlockInfo->minRows = numOfRows;
      }

      pTableBlockInfo->totalSize += pBlockInfo->blockSize;

      int32_t bucketIndex = tsdbGetBucketIndex(pTableBlockInfo->defMinRows, bucketRange, numOfRows, numOfBuckets);
      pTableBlockInfo->blockRowsHisto[bucketIndex]++;

      // fixed-size row-count histogram
      if (numOfRows <= 64)        pTableBlockInfo->blockRowsHistoFixed[0]++;
      else if (numOfRows <= 128)   pTableBlockInfo->blockRowsHistoFixed[1]++;
      else if (numOfRows <= 256)   pTableBlockInfo->blockRowsHistoFixed[2]++;
      else if (numOfRows <= 512)   pTableBlockInfo->blockRowsHistoFixed[3]++;
      else if (numOfRows <= 1024)  pTableBlockInfo->blockRowsHistoFixed[4]++;
      else if (numOfRows <= 2048)  pTableBlockInfo->blockRowsHistoFixed[5]++;
      else if (numOfRows <= 4096)  pTableBlockInfo->blockRowsHistoFixed[6]++;
      else                         pTableBlockInfo->blockRowsHistoFixed[7]++;

      hasNext = blockIteratorNext(&pStatus->blockIter);
    } else {
      code = initForFirstBlockInFile(pReader, pBlockIter);
      TSDB_CHECK_CODE(code, lino, _end);
      if (pStatus->loadFromFile == false) {
        break;
      }

      // add the data in stt files of new fileset
      if (pStatus->pCurrentFileset != NULL) {
        pTableBlockInfo->numOfSttRows += tsdbGetRowsInSttFiles(pStatus->pCurrentFileset, pStatus->pLDataIterArray,
                                                               pReader->pTsdb, &conf, pReader->idStr);
      }

      pTableBlockInfo->numOfBlocks += pBlockIter->numOfBlocks;
      hasNext = (pBlockIter->numOfBlocks > 0);
    }
  }

  // record the data in stt files
_end:
  if (code != TSDB_CODE_SUCCESS) {
    tsdbError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }

  if (acquired) {
    (void)tsdbReleaseReader(pReader);
  }
  return code;
}

static void getMemTableTimeRange(STsdbReader* pReader, int64_t* pMaxKey, int64_t* pMinKey) {
  SReaderStatus* pStatus = &pReader->status;

  int64_t maxKey = INT64_MIN;
  int64_t minKey = INT64_MAX;
  int32_t numOfTables = pStatus->uidList.numOfTables;
  for (int32_t i = 0; i < numOfTables; ++i) {
    uint64_t uid = pStatus->uidList.tableUidList[i];

    STbData* d = NULL;
    if (pReader->pReadSnap->pMem != NULL) {
      d = tsdbGetTbDataFromMemTable(pReader->pReadSnap->pMem, pReader->info.suid, uid);
      if (d != NULL) {
        if (d->maxKey > maxKey) {
          maxKey = d->maxKey;
        }
        if (d->minKey < minKey) {
          minKey = d->minKey;
        }
      }
    }

    STbData* di = NULL;
    if (pReader->pReadSnap->pIMem != NULL) {
      di = tsdbGetTbDataFromMemTable(pReader->pReadSnap->pIMem, pReader->info.suid, uid);
      if (di != NULL) {
        if (di->maxKey > maxKey) {
          maxKey = di->maxKey;
        }
        if (di->minKey < minKey) {
          minKey = di->minKey;
        }
      }
    }
  }

  *pMaxKey = maxKey;
  *pMinKey = minKey;
}

int64_t tsdbGetNumOfRowsInMemTable2(STsdbReader* pReader, uint32_t* rows) {
  int32_t        code = TSDB_CODE_SUCCESS;
  int32_t        lino = 0;
  SReaderStatus* pStatus = NULL;
  bool           acquired = false;

  TSDB_CHECK_NULL(pReader, code, lino, _end, TSDB_CODE_INVALID_PARA);
  TSDB_CHECK_NULL(rows, code, lino, _end, TSDB_CODE_INVALID_PARA);

  *rows = 0;
  pStatus = &pReader->status;
  code = tsdbAcquireReader(pReader);
  TSDB_CHECK_CODE(code, lino, _end);
  acquired = true;

  if (pReader->flag == READER_STATUS_SUSPEND) {
    code = tsdbReaderResume2(pReader);
    TSDB_CHECK_CODE(code, lino, _end);
  }

  int32_t numOfTables = pStatus->uidList.numOfTables;
  for (int32_t i = 0; i < numOfTables; ++i) {
    uint64_t uid = pStatus->uidList.tableUidList[i];

    STbData* d = NULL;
    if (pReader->pReadSnap->pMem != NULL) {
      d = tsdbGetTbDataFromMemTable(pReader->pReadSnap->pMem, pReader->info.suid, uid);
      if (d != NULL) {
        *rows += tsdbGetNRowsInTbData(d);
      }
    }

    STbData* di = NULL;
    if (pReader->pReadSnap->pIMem != NULL) {
      di = tsdbGetTbDataFromMemTable(pReader->pReadSnap->pIMem, pReader->info.suid, uid);
      if (di != NULL) {
        *rows += tsdbGetNRowsInTbData(di);
      }
    }
  }

_end:
  if (code != TSDB_CODE_SUCCESS) {
    tsdbError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  if (acquired) {
    (void)tsdbReleaseReader(pReader);
  }
  return code;
}

int32_t tsdbGetTableSchema(SMeta* pMeta, int64_t uid, STSchema** pSchema, int64_t* suid, SSchemaWrapper** pTagSchema) {
  SMetaReader mr = {0};
  metaReaderDoInit(&mr, pMeta, META_READER_LOCK, 0);
  int32_t code = metaReaderGetTableEntryByUidCache(&mr, uid);
  if (code != TSDB_CODE_SUCCESS) {
    code = TSDB_CODE_TDB_INVALID_TABLE_ID;
    metaReaderClear(&mr);
    return code;
  }

  *suid = 0;

  if (mr.me.type == TSDB_CHILD_TABLE) {
    tDecoderClear(&mr.coder);
    *suid = mr.me.ctbEntry.suid;
    code = metaReaderGetTableEntryByUidCache(&mr, *suid);
    if (code != TSDB_CODE_SUCCESS) {
      code = TSDB_CODE_TDB_INVALID_TABLE_ID;
      metaReaderClear(&mr);
      return code;
    }
  } else if (mr.me.type == TSDB_NORMAL_TABLE || mr.me.type == TSDB_VIRTUAL_NORMAL_TABLE) {
    // normal/virtual-normal tables may own tags (ntbEntry.schemaTag); expose them to the catalog
    *pTagSchema = NULL;
    if (mr.me.ntbEntry.schemaTag.nCols > 0) {
      *pTagSchema = tCloneSSchemaWrapper(&mr.me.ntbEntry.schemaTag);
      if (NULL == *pTagSchema) {
        code = terrno;
        metaReaderClear(&mr);
        return code;
      }
    }
  } else if (mr.me.type == TSDB_SUPER_TABLE) {
    // The entry was already read by uid above and suid is that same uid, so a
    // second read would decode the identical record. Keep the decoder alive
    // (do not clear mr.coder) because the tag schema points into its pool.
    *suid = uid;
    *pTagSchema = tCloneSSchemaWrapper(&mr.me.stbEntry.schemaTag);
  } else {
    code = TSDB_CODE_INVALID_PARA;
    tsdbError("invalid mr.me.type:%d, code:%s", mr.me.type, tstrerror(code));
    metaReaderClear(&mr);
    return code;
  }

  metaReaderClear(&mr);

  // get the newest table schema version
  code = metaGetTbTSchemaEx(pMeta, *suid, uid, -1, pSchema);
  return code;
}

int32_t tsdbTakeReadSnap2(STsdbReader* pReader, _query_reseek_func_t reseek, STsdbReadSnap** ppSnap, const char* id) {
  int32_t        code = 0;
  STsdb*         pTsdb = pReader->pTsdb;
  SVersionRange* pRange = &pReader->info.verRange;
  int32_t        lino = 0;
  *ppSnap = NULL;

  // lock
  code = taosThreadMutexLock(&pTsdb->mutex);
  if (code != TSDB_CODE_SUCCESS) {
    tsdbError("%s failed to lock tsdb, code:%s", id, tstrerror(code));
    return code;
  }

  // alloc
  STsdbReadSnap* pSnap = (STsdbReadSnap*)taosMemoryCalloc(1, sizeof(STsdbReadSnap));
  if (pSnap == NULL) {
    (void)taosThreadMutexUnlock(&pTsdb->mutex);
    TSDB_CHECK_NULL(pSnap, code, lino, _exit, terrno);
  }

  // take snapshot
  if (pTsdb->mem && (pRange->minVer <= pTsdb->mem->maxVer && pRange->maxVer >= pTsdb->mem->minVer)) {
    pSnap->pMem = pTsdb->mem;
    pSnap->pNode = taosMemoryMalloc(sizeof(*pSnap->pNode));
    if (pSnap->pNode == NULL) {
      (void)taosThreadMutexUnlock(&pTsdb->mutex);
      TSDB_CHECK_NULL(pSnap->pNode, code, lino, _exit, terrno);
    }

    pSnap->pNode->pQHandle = pReader;
    pSnap->pNode->reseek = reseek;

    code = tsdbRefMemTable(pTsdb->mem, pSnap->pNode);
    TSDB_CHECK_CODE(code, lino, _exit);
  }

  if (pTsdb->imem && (pRange->minVer <= pTsdb->imem->maxVer && pRange->maxVer >= pTsdb->imem->minVer)) {
    pSnap->pIMem = pTsdb->imem;
    pSnap->pINode = taosMemoryMalloc(sizeof(*pSnap->pINode));
    if (pSnap->pINode == NULL) {
      code = terrno;

      if (pTsdb->mem && pSnap->pNode) {
        tsdbUnrefMemTable(pTsdb->mem, pSnap->pNode, true);  // unref the previous refed mem
      }

      (void)taosThreadMutexUnlock(&pTsdb->mutex);
      goto _exit;
    }

    pSnap->pINode->pQHandle = pReader;
    pSnap->pINode->reseek = reseek;

    code = tsdbRefMemTable(pTsdb->imem, pSnap->pINode);
    TSDB_CHECK_CODE(code, lino, _exit);
  }

  // fs
  pSnap->scanGeneration = pTsdb->scanSnapshotGeneration;
  if (pReader->info.cacheLogicalScan && pReader->type == TIMEWINDOW_RANGE_CONTAINED &&
      !atomic_load_8(&pTsdb->scanBlockCacheDisabled)) {
    code = tsdbFSAcquireReadFileSetSnapshot(pTsdb->pFS, pSnap, id);
  } else {
    code = tsdbFSCreateRefSnapshotWithoutLock(pTsdb->pFS, &pSnap->pfSetArray);
  }
  if (code) {
    if (pSnap->pNode) {
      tsdbUnrefMemTable(pTsdb->mem, pSnap->pNode, true);  // unref the previous refed mem
    }

    if (pSnap->pINode) {
      tsdbUnrefMemTable(pTsdb->imem, pSnap->pINode, true);
    }

    (void)taosThreadMutexUnlock(&pTsdb->mutex);
    TSDB_CHECK_CODE(code, lino, _exit);
  }

  // unlock
  (void)taosThreadMutexUnlock(&pTsdb->mutex);
  *ppSnap = pSnap;

  tsdbTrace("%s vgId:%d, take read snapshot", id, TD_VID(pTsdb->pVnode));
  return code;

_exit:
  tsdbError("%s vgId:%d take read snapshot failed, line:%d code:%s", id, TD_VID(pTsdb->pVnode), lino, tstrerror(code));

  if (pSnap) {
    if (pSnap->pNode) taosMemoryFree(pSnap->pNode);
    if (pSnap->pINode) taosMemoryFree(pSnap->pINode);
    taosMemoryFree(pSnap);
  }
  return code;
}

void tsdbUntakeReadSnap2(STsdbReader* pReader, STsdbReadSnap* pSnap, bool proactive) {
  STsdb* pTsdb = pReader->pTsdb;

  if (pSnap) {
    if (pSnap->pMem) {
      tsdbUnrefMemTable(pSnap->pMem, pSnap->pNode, proactive);
    }

    if (pSnap->pIMem) {
      tsdbUnrefMemTable(pSnap->pIMem, pSnap->pINode, proactive);
    }

    if (pSnap->pNode) taosMemoryFree(pSnap->pNode);
    if (pSnap->pINode) taosMemoryFree(pSnap->pINode);

    tsdbFSReleaseReadFileSetSnapshot(pSnap);

    taosMemoryFree(pSnap);
  }
  tsdbTrace("vgId:%d, untake read snapshot", TD_VID(pTsdb->pVnode));
}

// if failed, do nothing
int32_t tsdbReaderSetId(void* p, const char* idstr) {
  int32_t      code = TSDB_CODE_SUCCESS;
  int32_t      lino = 0;
  STsdbReader* pReader = (STsdbReader*)p;

  TSDB_CHECK_NULL(pReader, code, lino, _end, TSDB_CODE_INVALID_PARA);

  taosMemoryFreeClear(pReader->idStr);
  pReader->idStr = taosStrdup(idstr);
  TSDB_CHECK_NULL(pReader->idStr, code, lino, _end, terrno);

  pReader->status.fileIter.pSttBlockReader->mergeTree.idStr = pReader->idStr;

_end:
  if (code != TSDB_CODE_SUCCESS) {
    tsdbError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

int32_t tsdbReaderSetBlockSmaMode(void* p, ETsdReaderBlockSmaMode mode) {
  int32_t      code = TSDB_CODE_SUCCESS;
  int32_t      lino = 0;
  STsdbReader* pReader = (STsdbReader*)p;

  TSDB_CHECK_NULL(pReader, code, lino, _end, TSDB_CODE_INVALID_PARA);
  TSDB_CHECK_CONDITION(mode == TSD_READER_BLOCK_SMA_MODE_NORMAL || mode == TSD_READER_BLOCK_SMA_MODE_NUM_OF_NULL_ONLY ||
                           mode == TSD_READER_BLOCK_SMA_MODE_LAST_NULL_ONLY ||
                           mode == TSD_READER_BLOCK_SMA_MODE_MAX_ONLY || mode == TSD_READER_BLOCK_SMA_MODE_REMOTE_FILTER,
                       code, lino, _end, TSDB_CODE_INVALID_PARA);

  pReader->suppInfo.blockSmaMode = mode;

_end:
  if (code != TSDB_CODE_SUCCESS) {
    tsdbError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

void tsdbReaderSetCloseFlag(STsdbReader* pReader) { /*pReader->code = TSDB_CODE_TSC_QUERY_CANCELLED;*/
}

void tsdbSetFilesetDelimited(STsdbReader* pReader) {
  pReader->bFilesetDelimited = true;
  clearBrinTimeSummary(pReader);
}

void tsdbReaderSetNotifyCb(STsdbReader* pReader, TsdReaderNotifyCbFn notifyFn, void* param) {
  pReader->notifyFn = notifyFn;
  pReader->notifyParam = param;
}

static int32_t initQueryTableCond(SMeta* meta, SQueryTableDataCond* pCond, uint64_t suid, const STimeWindow* pWindow,
                                  const SVersionRange* pRange, int32_t order, const char* id) {


  bool            hasPrimaryKey = false;
  SSchemaWrapper* schema = metaGetTableSchema(meta, suid, -1, 1, NULL, 0, false);
  if (schema && schema->nCols >= 2 && schema->pSchema[1].flags & COL_IS_KEY) {
    hasPrimaryKey = true;
  }

  pCond->numOfCols = hasPrimaryKey ? 2 : 1;

  pCond->colList = taosMemoryCalloc(pCond->numOfCols, sizeof(SColumnInfo));
  if (pCond->colList == NULL) {
    tDeleteSchemaWrapper(schema);
    tsdbError("failed to prepare col list for query cond, code:%s, %s", tstrerror(terrno), id);
    return terrno;
  }                                  

  pCond->colList[0].colId = 1;
  pCond->colList[0].type = TSDB_DATA_TYPE_TIMESTAMP;
  pCond->colList[0].bytes = sizeof(int64_t);

  if (hasPrimaryKey) {
    SSchema* s = schema->pSchema + 1;
    pCond->colList[1].colId = s->colId;
    pCond->colList[1].type = s->type;
    pCond->colList[1].bytes = s->bytes;
    pCond->colList[1].pk = 1;
  }

  tDeleteSchemaWrapper(schema);

  pCond->pSlotList = taosMemoryMalloc(sizeof(int32_t) * pCond->numOfCols);
  if (pCond->pSlotList == NULL) {
    taosMemoryFree(pCond->colList);
    tsdbError("failed to prepare slot list for query cond, code:%s, %s", tstrerror(terrno), id);
    return terrno;
  }

  pCond->pSlotList[0] = 0;
  if (hasPrimaryKey) {
    pCond->pSlotList[1] = 1;
  }
  pCond->twindows = *pWindow;

  pCond->startVersion = pRange->minVer;
  pCond->endVersion = pRange->maxVer;

  pCond->order = order;  // return the first timestamp/last timestamp
  pCond->type = TIMEWINDOW_RANGE_CONTAINED;
  pCond->suid = suid;

  return TSDB_CODE_SUCCESS;
}

static void clearQueryTableCond(SQueryTableDataCond* pCond) {
  if (pCond == NULL) {
    return;
  }

  taosMemoryFree(pCond->colList);
  taosMemoryFree(pCond->pSlotList);
}

int32_t tsdbCreateFirstLastTsIter(void* pVnode, STimeWindow* pWindow, SVersionRange* pVerRange, uint64_t suid, void* pTableList,
                                  int32_t numOfTables, int32_t order, void** pIter, const char* idstr) {
  int32_t             code = TSDB_CODE_SUCCESS;
  int32_t             lino = 0;
  bool                hasNext = false;
  SSDataBlock*        pRes = NULL;
  STsdbReader*        pReader = NULL;
  SHashObj*           pIgnoreMap = NULL;
  SQueryTableDataCond cond = {0};
  STableFirstLastTsIter* pTsIter = NULL;
  
  TSDB_CHECK_NULL(pVnode, code, lino, _end, TSDB_CODE_INVALID_PARA);
  TSDB_CHECK_NULL(pWindow, code, lino, _end, TSDB_CODE_INVALID_PARA);
  TSDB_CHECK_NULL(pVerRange, code, lino, _end, TSDB_CODE_INVALID_PARA);
  TSDB_CHECK_NULL(pTableList, code, lino, _end, TSDB_CODE_INVALID_PARA);

  code = initQueryTableCond(((SVnode*)pVnode)->pMeta, &cond, suid, pWindow, pVerRange, order, idstr);
  TSDB_CHECK_CODE(code, lino, _end);

  pTsIter = taosMemoryCalloc(1, sizeof(STableFirstLastTsIter));
  TSDB_CHECK_NULL(pTsIter, code, lino, _end, terrno);

  pIgnoreMap = taosHashInit(32, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT), false, HASH_NO_LOCK);
  TSDB_CHECK_NULL(pIgnoreMap, code, lino, _end, terrno);

  code = tsdbReaderOpen2(pVnode, &cond, pTableList, numOfTables, NULL, (void**)&pReader, idstr, &pTsIter->pIgnoreTables);
  TSDB_CHECK_CODE(code, lino, _end);

  pReader->resBlockInfo.capacity = 1; // set the limitation of the output of each table 

  pTsIter->pReader = pReader;
  pTsIter->pIgnoreTables = pIgnoreMap;
  pTsIter->hasNext = true;

  *pIter = pTsIter;


_end:
  if (code != TSDB_CODE_SUCCESS) {
    tsdbError("%s %s failed at line %d since %s", idstr, __func__, lino, tstrerror(code));
    taosHashCleanup(pIgnoreMap);
    taosMemoryFree(pTsIter);
    tsdbReaderClose2(pReader);
  }

  clearQueryTableCond(&cond);
  return code;
}

int32_t tsdbNextFirstLastTsBlock(void* pIter, SSDataBlock* pRes, bool* hasNext) {
  int32_t          code = 0;
  int32_t          lino = 0;
  const char*      idstr = NULL;
  SColumnInfoData* pCol = NULL;
  SColumnInfoData* pTsCol = NULL;
  SColumnInfoData* pUidCol = NULL;

  TSDB_CHECK_NULL(pIter, code, lino, _end, TSDB_CODE_INVALID_PARA);
  TSDB_CHECK_NULL(pRes, code, lino, _end, TSDB_CODE_INVALID_PARA);

  STableFirstLastTsIter* pTsIter = pIter;
  idstr = pTsIter->pReader->idStr;
  *hasNext = true;
  // no data now, return directly.
  if (!pTsIter->hasNext) {
    *hasNext = false;
    return TSDB_CODE_SUCCESS;
  }

  int64_t numOfRows = 0;
  while (1) {
    code = tsdbNextDataBlock2(pTsIter->pReader, &pTsIter->hasNext);
    TSDB_CHECK_CODE(code, lino, _end);

    // no more data, jump out
    if (!pTsIter->hasNext) {
      *hasNext = false;
      break;
    }

    // retrieve only one row for each table
    code = tsdbRetrieveDataBlock2(pTsIter->pReader, &pTsIter->pBlock);
    TSDB_CHECK_CODE(code, lino, _end);

    // do build results
    code = bdGetColumnInfoData(pTsIter->pBlock, 0, &pCol);
    void* pVal = colDataGetNumData(pCol, 0);

    int32_t rowIndex = pRes->info.rows;

    code = bdGetColumnInfoData(pRes, 0, &pTsCol);
    TSDB_CHECK_CODE(code, lino, _end);

    code = bdGetColumnInfoData(pRes, 1, &pUidCol);
    TSDB_CHECK_CODE(code, lino, _end);

    colDataSetInt64(pTsCol, rowIndex, pVal);
    colDataSetInt64(pUidCol, rowIndex, (void*)&pTsIter->pBlock->info.id.uid);

    pRes->info.rows += 1;

    // set the pDumpInfo, and add the table into ignore table list.
    code = taosHashPut(pTsIter->pIgnoreTables, &pTsIter->pBlock->info.id.uid, sizeof(uint64_t), NULL, 0);
    TSDB_CHECK_CODE(code, lino, _end);

    pTsIter->pReader->status.fBlockDumpInfo.allDumped = true;

    // enough result already, return now
    if (numOfRows++ >= 4096) {
      break;
    }
  }

_end:
  if (code != TSDB_CODE_SUCCESS) {
    tsdbError("%s %s failed at line %d since %s", idstr, __func__, lino, tstrerror(code));
  }

  return code;
}

void tsdbDestroyFirstLastTsIter(void* pIter) {
  if (pIter == NULL) {
    return;
  }

  STableFirstLastTsIter* pTsIter = pIter;
  tsdbDebug("%s destroy first/last iter", pTsIter->pReader->idStr);

  taosHashCleanup(pTsIter->pIgnoreTables);
  tsdbReaderClose2(pTsIter->pReader);

  taosMemoryFree(pIter);
}

/**
  @brief Mark the current step done, so next step will be triggered.
  @param pReader the reader to mark the step done
  @param notifyTs the timestamp to notify, used to determine whether  
         to mark the current step as done
*/
int32_t tsdbReaderStepDone(STsdbReader* pReader, int64_t notifyTs) {
  if (pReader == NULL) {
    return TSDB_CODE_SUCCESS;
  }

  int32_t lino = 0;
  int32_t code = tsdbAcquireReader(pReader);
  TSDB_CHECK_CODE(code, lino, _end);

  if (pReader->step == EXTERNAL_ROWS_PREV && NULL != pReader->innerReader[0]) {
    /*
      If current step is PREV and the notify timestamp is
      less than or equal to the end timestamp of the PREV window,
      mark the current step as done.
    */
    if (notifyTs <= pReader->innerReader[0]->info.window.ekey) {
      pReader->currentStepDone = true;
      if (isLastExternalStep(pReader->mainFirst, EXTERNAL_ROWS_PREV)) {
        pReader->step = EXTERNAL_ROWS_DONE;
      }
      tsdbDebug("%s, %s, step: PREV, notifyTs: %" PRId64
                ", window.ekey: %" PRId64, pReader->idStr, __func__, notifyTs,
                (int64_t)pReader->innerReader[0]->info.window.ekey);
    }
  }

  if (pReader->step == EXTERNAL_ROWS_MAIN) {
    // If current step is MAIN and the notify timestamp is beyond the main
    // window, the executor has produced all interpolation points and needs
    // no more rows from the main window; mark the step as done so the next
    // tsdbNextDataBlock2 call moves directly to the NEXT step.
    if (notifyTs > pReader->info.window.ekey) {
      pReader->currentStepDone = true;
      tsdbDebug("%s, %s, step: MAIN, notifyTs: %" PRId64
                ", window.ekey: %" PRId64, pReader->idStr, __func__, notifyTs,
                pReader->info.window.ekey);
    }
  }

  if (pReader->step == EXTERNAL_ROWS_NEXT && NULL != pReader->innerReader[1]) {
    /*
      If current step is NEXT and the notify timestamp is
      greater than or equal to the start timestamp of the NEXT window,
      mark the current step as done.
    */
    if (notifyTs >= pReader->innerReader[1]->info.window.skey) {
      pReader->currentStepDone = true;
      // NEXT is the final LEGACY phase but MAIN_FIRST's middle phase, so only
      // LEGACY can finish here; MAIN_FIRST advances to PREV on the next read.
      if (isLastExternalStep(pReader->mainFirst, EXTERNAL_ROWS_NEXT)) {
        pReader->step = EXTERNAL_ROWS_DONE;
      }
      tsdbDebug("%s, %s, step: NEXT done, notifyTs: %" PRId64
                ", window.skey: %" PRId64, pReader->idStr, __func__, notifyTs,
                (int64_t)pReader->innerReader[1]->info.window.skey);
    }
  }

  code = tsdbReleaseReader(pReader);
  TSDB_CHECK_CODE(code, lino, _end);

_end:
  if (TSDB_CODE_SUCCESS != code) {
    tsdbError("%s failed at %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

/*
 * Accumulate live STT block load costs from a not-yet-destroyed iterator
 * array into pCost, leaving the iterators intact (unlike destroySttBlockReader).
 */
static void accumulateLiveSttIterCost(SArray *pLDataIterArray, SSttBlockLoadCostInfo *pCost) {
  if (pLDataIterArray == NULL) {
    return;
  }
  int32_t numOfLevel = taosArrayGetSize(pLDataIterArray);
  for (int32_t i = 0; i < numOfLevel; ++i) {
    SArray *pList = taosArrayGetP(pLDataIterArray, i);
    for (int32_t j = 0; j < taosArrayGetSize(pList); ++j) {
      SLDataIter *pIter = taosArrayGetP(pList, j);
      if (pIter != NULL && pIter->pBlockLoadInfo != NULL) {
        tSttBlockLoadCostAdd(pCost, &pIter->pBlockLoadInfo->cost);
      }
    }
  }
}

/*
 * Same as accumulateLiveSttIterCost, but over every iterator array still held
 * in the fileset cache.  NULL-safe so callers need not guard pCache.
 */
static void accumulateCachedSttIterCost(SHashObj *pCache,
                                        SSttBlockLoadCostInfo *pCost) {
  if (pCache == NULL) {
    return;
  }
  void *pIter = taosHashIterate(pCache, NULL);
  while (pIter != NULL) {
    accumulateLiveSttIterCost(*(SArray **)pIter, pCost);
    pIter = taosHashIterate(pCache, pIter);
  }
}

/*
 * Single source of truth for a reader's *complete* current STT block-load cost:
 * the cost already flushed into pReader->cost.sttCost (from destroyed iterators)
 * plus the cost still held by live iterators  -  the current fileset's array and
 * every array retained in the fileset cache.  Adds into *pCost (caller-owned),
 * leaving all iterators intact, so it is safe to call repeatedly.
 */
static void collectReaderSttCost(const STsdbReader *pReader, SSttBlockLoadCostInfo *pCost) {
  tSttBlockLoadCostAdd(pCost, &pReader->cost.sttCost);
  accumulateLiveSttIterCost(pReader->status.pLDataIterArray, pCost);
  accumulateCachedSttIterCost((SHashObj *)pReader->pFilesetSttCache, pCost);
}

/**
  @brief Transfer the execution information from the reader to table scan operator
  @param pReader the reader to get the execution information
  @param pExecInfo the target execution information to set
*/
void tsdbReaderSetExecInfo(const STsdbReader* pReader, STableScanAnalyzeInfo* pExecInfo) {
  if (pReader == NULL || pExecInfo == NULL) {
    return;
  }

  pExecInfo->fileLoadBlocks  += pReader->cost.numOfBlocks;
  pExecInfo->fileLoadElapsed += pReader->cost.blockLoadTime;

  tsdbDebug("%s reader timing reader:%p file:%" PRId64 "/%.3fms next:%" PRId64 "/%.3fms retrieve:%" PRId64
            "/%.3fms copy:%" PRId64 "/%.3fms cleanup:%" PRId64 "/%.3fms",
           pReader->idStr, pReader, pReader->cost.fileLoadCalls, pReader->cost.fileLoadElapsed,
           pReader->cost.nextCalls, pReader->cost.nextElapsed, pReader->cost.retrieveCalls,
           pReader->cost.retrieveElapsed, pReader->cost.copyCalls, pReader->cost.copyElapsed,
           pReader->cost.cleanupCalls, pReader->cost.cleanupElapsed);

  /*
   * pReader->cost.sttCost is only flushed when iterators are destroyed (at
   * tsdReaderClose).  Table Merge Scan calls this *before* close, so compute the
   * complete cost (flushed + live + cached) into a local copy via the single
   * collectReaderSttCost helper; the local copy keeps this idempotent across
   * repeated calls.
   */
  SSttBlockLoadCostInfo sttCost = {0};
  collectReaderSttCost(pReader, &sttCost);

  pExecInfo->sttLoadBlocks   += sttCost.loadBlocks;
  pExecInfo->sttLoadElapsed  += sttCost.blockElapsedTime;

  pExecInfo->memLoadBlocks   += pReader->cost.memBlocks;
  pExecInfo->memLoadElapsed  += pReader->cost.buildmemBlock;
  pExecInfo->smaLoadBlocks   += pReader->cost.smaDataLoad;
  pExecInfo->smaLoadElapsed  += pReader->cost.smaLoadTime;
  pExecInfo->composedBlocks  += pReader->cost.composedBlocks;
  pExecInfo->composedElapsed += pReader->cost.buildComposedBlockTime;

  tsdbReaderSetExecInfo(pReader->innerReader[0], pExecInfo);
  tsdbReaderSetExecInfo(pReader->innerReader[1], pExecInfo);
}
