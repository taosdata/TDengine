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

#include "storageapi.h"
#include "tlrucache.h"
#include "tsdb.h"
#include "tsdbFSet2.h"
#include "tsdbMerge.h"
#include "tsdbReadUtil.h"
#include "tsdbSttFileRW.h"
#include "ttypes.h"

typedef struct SSttStatisCacheKey {
  int64_t suid;
  int32_t vgId;
  int32_t fid;
  int64_t lastEdit;
} SSttStatisCacheKey;

typedef struct SSttStatisCacheValue {
  int32_t numOfLevels;
  SArray *pFileCntPerLvl;  // SArray<int32_t>
  SArray *pLevel;          // SArray<SArray<SSttTableRowsInfo>>
} SSttStatisCacheValue;

typedef struct SSttStatisFileCacheInfo {
  SLRUCache *    pStatisFileCache;
  TdThreadMutex  lock;
} SSttStatisFileCacheInfo;

static SSttStatisFileCacheInfo statisCacheInfo;
static TdThreadOnce tsCacheInit = PTHREAD_ONCE_INIT;

int32_t        sttRowInfoDeepCopy(SSttTableRowsInfo *pDst, SSttTableRowsInfo *pInfo, int32_t numOfPKs);
static int32_t getSttTableRowsInfo(SSttStatisCacheValue *pValue, int32_t numOfPKs, int32_t levelIdx, int32_t fileIdx,
                                   SSttTableRowsInfo *pSttTableRowsInfo);
static int32_t buildSttTableRowsInfoValue(SMergeTreeConf *pConf, SSttStatisCacheValue **pValue);
static void    clearStatisInfoCache(SLRUCache *pStatisCache, SSttStatisCacheKey *pKey, LRUHandle **pHandle);
static int32_t putStatisInfoIntoCache(SLRUCache *pCache, SSttStatisCacheKey *pKey, SSttStatisCacheValue *pValue,
                                      const char *id);
static int32_t getStatisInfoFromCache(SLRUCache *pCache, SSttStatisCacheKey *pKey, SSttStatisCacheValue **pValue,
                                      LRUHandle **pHandle, const char *id);
static void    releaseCacheHandle(SLRUCache *pCache, LRUHandle **pHandle, bool lock);
static void    freeStatisFileItems(const void *key, size_t keyLen, void *value, void *ud);
static size_t  getCacheValueSize(const SSttStatisCacheValue *pValue);

static void tLDataIterClose2(SLDataIter *pIter);

// SLDataIter =================================================
int32_t tCreateSttBlockLoadInfo(STSchema *pSchema, int16_t *colList, int32_t numOfCols, SSttBlockLoadInfo **pInfo) {
  *pInfo = NULL;

  SSttBlockLoadInfo *pLoadInfo = taosMemoryCalloc(1, sizeof(SSttBlockLoadInfo));
  if (pLoadInfo == NULL) {
    return terrno;
  }

  pLoadInfo->blockData[0].sttBlockIndex = -1;
  pLoadInfo->blockData[1].sttBlockIndex = -1;

  pLoadInfo->currentLoadBlockIndex = 1;

  int32_t code = tBlockDataCreate(&pLoadInfo->blockData[0].data);
  if (code) {
    taosMemoryFreeClear(pLoadInfo);
    return code;
  }

  code = tBlockDataCreate(&pLoadInfo->blockData[1].data);
  if (code) {
    taosMemoryFreeClear(pLoadInfo);
    return code;
  }

  pLoadInfo->aSttBlk = taosArrayInit(4, sizeof(SSttBlk));
  if (pLoadInfo->aSttBlk == NULL) {
    taosMemoryFreeClear(pLoadInfo);
    return terrno;
  }

  pLoadInfo->pSchema = pSchema;
  pLoadInfo->colIds = colList;
  pLoadInfo->numOfCols = numOfCols;

  *pInfo = pLoadInfo;
  return code;
}

static void freeItem(void *pValue) {
  SValue *p = (SValue *)pValue;
  if (IS_VAR_DATA_TYPE(p->type) || p->type == TSDB_DATA_TYPE_DECIMAL) {
    taosMemoryFree(p->pData);
  }
}

static void clearSttTableRowsInfo(SSttTableRowsInfo *info) {
  taosArrayDestroy(info->pUid);
  taosArrayDestroy(info->pCount);
  taosArrayDestroy(info->pFirstTs);
  taosArrayDestroy(info->pLastTs);
  taosArrayDestroyEx(info->pFirstKey, freeItem);
  taosArrayDestroyEx(info->pLastKey, freeItem);
  memset(info, 0, sizeof(*info));
}

// Drop the buffered stt blocks when the caller asks for a different column
// list than they were loaded with. The cache-rows reader keeps one load info
// per stt file across tables and requests, so a block loaded for {ts, w}
// must not be served to a later request for {ts, v}: the missing column would
// read as NONE and hide the real last value.
static int32_t sttBlockLoadInfoSyncCols(SSttBlockLoadInfo *pLoadInfo, const int16_t *pCols, int32_t numOfCols) {
  bool same = (pLoadInfo->loadedNumOfCols == numOfCols) &&
              (numOfCols == 0 || (pLoadInfo->loadedColIds != NULL && pCols != NULL &&
                                  memcmp(pLoadInfo->loadedColIds, pCols, (size_t)numOfCols * sizeof(int16_t)) == 0));
  if (same) {
    return TSDB_CODE_SUCCESS;
  }

  for (int32_t k = 0; k < 2; ++k) {
    SBlockDataInfo *pSlot = &pLoadInfo->blockData[k];
    if (pSlot->pin) {
      continue;
    }
    tsdbSttFileReleaseScanBlock(pSlot);
    pSlot->sttBlockIndex = -1;
  }

  taosMemoryFreeClear(pLoadInfo->loadedColIds);
  pLoadInfo->loadedNumOfCols = 0;
  if (numOfCols > 0 && pCols != NULL) {
    pLoadInfo->loadedColIds = taosMemoryMalloc((size_t)numOfCols * sizeof(int16_t));
    if (pLoadInfo->loadedColIds == NULL) {
      return terrno;
    }
    memcpy(pLoadInfo->loadedColIds, pCols, (size_t)numOfCols * sizeof(int16_t));
  }
  pLoadInfo->loadedNumOfCols = numOfCols;
  return TSDB_CODE_SUCCESS;
}

void destroySttBlockLoadInfo(SSttBlockLoadInfo *pLoadInfo) {
  if (pLoadInfo == NULL) {
    return;
  }

  taosMemoryFreeClear(pLoadInfo->loadedColIds);
  pLoadInfo->loadedNumOfCols = 0;
  pLoadInfo->currentLoadBlockIndex = 1;

  SBlockDataInfo *pInfo = &pLoadInfo->blockData[0];
  tsdbSttFileReleaseScanBlock(pInfo);
  tBlockDataDestroy(&pInfo->data);
  pInfo->sttBlockIndex = -1;
  pInfo->pin = false;

  pInfo = &pLoadInfo->blockData[1];
  tsdbSttFileReleaseScanBlock(pInfo);
  tBlockDataDestroy(&pInfo->data);
  pInfo->sttBlockIndex = -1;
  pInfo->pin = false;

  clearSttTableRowsInfo(&pLoadInfo->info);

  taosArrayDestroy(pLoadInfo->aSttBlk);
  taosMemoryFree(pLoadInfo);
}

void destroyLDataIter(SLDataIter *pIter) {
  tLDataIterClose2(pIter);
  destroySttBlockLoadInfo(pIter->pBlockLoadInfo);
  taosMemoryFree(pIter);
}

void tSttBlockLoadCostAdd(SSttBlockLoadCostInfo *pDst, const SSttBlockLoadCostInfo *pSrc) {
  if (pDst == NULL || pSrc == NULL) {
    return;
  }
  pDst->loadBlocks += pSrc->loadBlocks;
  pDst->loadStatisBlocks += pSrc->loadStatisBlocks;
  pDst->blockElapsedTime += pSrc->blockElapsedTime;
  pDst->statisElapsedTime += pSrc->statisElapsedTime;
}

void destroySttBlockReader(SArray *pLDataIterArray, SSttBlockLoadCostInfo *pLoadCost) {
  if (pLDataIterArray == NULL) {
    return;
  }

  int32_t numOfLevel = taosArrayGetSize(pLDataIterArray);
  for (int32_t i = 0; i < numOfLevel; ++i) {
    SArray *pList = taosArrayGetP(pLDataIterArray, i);
    for (int32_t j = 0; j < taosArrayGetSize(pList); ++j) {
      SLDataIter *pIter = taosArrayGetP(pList, j);
      if (pIter->pBlockLoadInfo != NULL) {
        tSttBlockLoadCostAdd(pLoadCost, &pIter->pBlockLoadInfo->cost);
      }

      destroyLDataIter(pIter);
    }

    taosArrayDestroy(pList);
  }

  taosArrayDestroy(pLDataIterArray);
}

// Called after closing the merge tree, before replacing group table state.
int32_t resetSttBlockReaderForGroup(SArray *pLDataIterArray) {
  for (int32_t i = 0; i < taosArrayGetSize(pLDataIterArray); ++i) {
    SArray *pList = taosArrayGetP(pLDataIterArray, i);
    for (int32_t j = 0; j < taosArrayGetSize(pList); ++j) {
      SLDataIter        *pIter = taosArrayGetP(pList, j);
      SSttFileReader    *pFile = pIter->pReader;
      SSttBlockLoadInfo *pInfo = pIter->pBlockLoadInfo;
      memset(pIter, 0, sizeof(*pIter));
      pIter->pReader = pFile;
      pIter->pBlockLoadInfo = pInfo;
      pIter->iSttBlk = -1;
      pIter->iRow = -1;
      if (pInfo != NULL) {
        pInfo->tombLoaded = false;
        pInfo->pSchema = NULL;
        pInfo->colIds = NULL;
        pInfo->numOfCols = 0;
        taosMemoryFreeClear(pInfo->loadedColIds);
        pInfo->loadedNumOfCols = 0;
        pInfo->checkRemainingRow = false;
        pInfo->isLast = false;
        pInfo->currentLoadBlockIndex = 1;
        for (int32_t k = 0; k < 2; ++k) {
          SBlockDataInfo *pSlot = &pInfo->blockData[k];
          tsdbSttFileReleaseScanBlock(pSlot);
          tBlockDataDestroy(&pSlot->data);
          memset(pSlot, 0, sizeof(*pSlot));
          pSlot->sttBlockIndex = -1;
          int32_t code = tBlockDataCreate(&pSlot->data);
          if (code != TSDB_CODE_SUCCESS) return code;
        }
      }
      if (pFile != NULL) tsdbSttFileReaderTrimBuffers(pFile);
    }
  }
  return TSDB_CODE_SUCCESS;
}

// choose the unpinned slot to load next data block
static void updateBlockLoadSlot(SSttBlockLoadInfo *pLoadInfo) {
  int32_t nextSlotIndex = pLoadInfo->currentLoadBlockIndex ^ 1;
  if (pLoadInfo->blockData[nextSlotIndex].pin) {
    nextSlotIndex = nextSlotIndex ^ 1;
  }

  pLoadInfo->currentLoadBlockIndex = nextSlotIndex;
}

static SBlockData *getSttScanBlockData(SBlockDataInfo *pSlot) {
  return pSlot->pSharedData != NULL ? pSlot->pSharedData : &pSlot->data;
}

static int32_t loadLastBlock(SLDataIter *pIter, const char *idStr, SBlockData **pResBlock) {
  if (pResBlock != NULL) {
    *pResBlock = NULL;
  }

  int32_t            code = 0;
  SSttBlockLoadInfo *pInfo = pIter->pBlockLoadInfo;

  if (pInfo->blockData[0].sttBlockIndex == pIter->iSttBlk) {
    if (pInfo->currentLoadBlockIndex != 0) {
      tsdbDebug("current load index is set to 0, block index:%d, fileVer:%" PRId64 ", due to uid:%" PRIu64
                ", load data, %s",
                pIter->iSttBlk, pIter->cid, pIter->uid, idStr);
      pInfo->currentLoadBlockIndex = 0;
    }

    *pResBlock = getSttScanBlockData(&pInfo->blockData[0]);
    return code;
  }

  if (pInfo->blockData[1].sttBlockIndex == pIter->iSttBlk) {
    if (pInfo->currentLoadBlockIndex != 1) {
      tsdbDebug("current load index is set to 1, block index:%d, fileVer:%" PRId64 ", due to uid:%" PRIu64
                ", load data, %s",
                pIter->iSttBlk, pIter->cid, pIter->uid, idStr);
      pInfo->currentLoadBlockIndex = 1;
    }

    *pResBlock = getSttScanBlockData(&pInfo->blockData[1]);
    return code;
  }

  if (pIter->pSttBlk == NULL || pInfo->pSchema == NULL) {
    return code;
  }

  updateBlockLoadSlot(pInfo);
  int64_t st = taosGetTimestampUs();

  SBlockDataInfo *pSlot = &pInfo->blockData[pInfo->currentLoadBlockIndex];
  pSlot->sttBlockIndex = -1;
  bool cacheHit = false;
  code = tsdbSttFileLoadScanBlock(pIter->pReader, pIter->pSttBlk, pSlot, pInfo->pSchema, &pInfo->colIds[1],
                                 pInfo->numOfCols - 1, pInfo->shareDataBlocks, &cacheHit);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }

  SBlockData *pBlock = getSttScanBlockData(pSlot);
  double el = (taosGetTimestampUs() - st) / 1000.0;
  pInfo->cost.blockElapsedTime += el;
  pInfo->cost.loadBlocks += !cacheHit;

  tsdbDebug("read stt block, total load:%" PRId64 ", trigger by uid:%" PRIu64 ", stt-fileVer:%" PRId64
            ", last block index:%d, entry:%d, cacheHit:%d, rows:%d, uidRange:%" PRId64 "-%" PRId64
            " tsRange:%" PRId64 "-%" PRId64
            " %p, elapsed time:%.2f ms, %s",
            pInfo->cost.loadBlocks, pIter->uid, pIter->cid, pIter->iSttBlk, pInfo->currentLoadBlockIndex, cacheHit,
            pBlock->nRow,
            pIter->pSttBlk->minUid, pIter->pSttBlk->maxUid, pIter->pSttBlk->minKey, pIter->pSttBlk->maxKey, pBlock, el,
            idStr);

  pSlot->sttBlockIndex = pIter->iSttBlk;
  pIter->iRow = pIter->backward ? pBlock->nRow : -1;

  tsdbDebug("last block index list:%d, %d, rowIndex:%d %s", pInfo->blockData[0].sttBlockIndex,
            pInfo->blockData[1].sttBlockIndex, pIter->iRow, idStr);

  *pResBlock = pBlock;
  return code;
}

// find the earliest block that contains the required records
static FORCE_INLINE int32_t findEarliestIndex(int32_t index, uint64_t uid, const SSttBlk *pBlockList, int32_t num,
                                              int32_t backward) {
  int32_t i = index;
  int32_t step = backward ? 1 : -1;
  while (i >= 0 && i < num && uid >= pBlockList[i].minUid && uid <= pBlockList[i].maxUid) {
    i += step;
  }
  return i - step;
}

static int32_t binarySearchForStartBlock(SSttBlk *pBlockList, int32_t num, uint64_t uid, int32_t backward) {
  int32_t midPos = -1;
  if (num <= 0) {
    return -1;
  }

  int32_t firstPos = 0;
  int32_t lastPos = num - 1;

  // find the first position which is bigger than the key
  if ((uid > pBlockList[lastPos].maxUid) || (uid < pBlockList[firstPos].minUid)) {
    return -1;
  }

  while (1) {
    if (uid >= pBlockList[firstPos].minUid && uid <= pBlockList[firstPos].maxUid) {
      return findEarliestIndex(firstPos, uid, pBlockList, num, backward);
    }

    if (uid > pBlockList[lastPos].maxUid || uid < pBlockList[firstPos].minUid) {
      return -1;
    }

    int32_t numOfRows = lastPos - firstPos + 1;
    midPos = (numOfRows >> 1u) + firstPos;

    if (uid < pBlockList[midPos].minUid) {
      lastPos = midPos - 1;
    } else if (uid > pBlockList[midPos].maxUid) {
      firstPos = midPos + 1;
    } else {
      return findEarliestIndex(midPos, uid, pBlockList, num, backward);
    }
  }
}

static FORCE_INLINE int32_t findEarliestRow(int32_t index, uint64_t uid, const uint64_t *uidList, int32_t num,
                                            int32_t backward) {
  int32_t i = index;
  int32_t step = backward ? 1 : -1;
  while (i >= 0 && i < num && uid == uidList[i]) {
    i += step;
  }
  return i - step;
}

static int32_t binarySearchForStartRowIndex(uint64_t *uidList, int32_t num, uint64_t uid, int32_t backward) {
  int32_t firstPos = 0;
  int32_t lastPos = num - 1;

  // find the first position which is bigger than the key
  if ((uid > uidList[lastPos]) || (uid < uidList[firstPos])) {
    return -1;
  }

  while (1) {
    if (uid == uidList[firstPos]) {
      return findEarliestRow(firstPos, uid, uidList, num, backward);
    }

    if (uid > uidList[lastPos] || uid < uidList[firstPos]) {
      return -1;
    }

    int32_t numOfRows = lastPos - firstPos + 1;
    int32_t midPos = (numOfRows >> 1u) + firstPos;

    if (uid < uidList[midPos]) {
      lastPos = midPos - 1;
    } else if (uid > uidList[midPos]) {
      firstPos = midPos + 1;
    } else {
      return findEarliestRow(midPos, uid, uidList, num, backward);
    }
  }
}

static int32_t extractSttBlockInfo(SLDataIter *pIter, const TSttBlkArray *pArray, SSttBlockLoadInfo *pBlockLoadInfo,
                                   uint64_t suid) {
  void   *px = NULL;
  int32_t code = TSDB_CODE_SUCCESS;
  if (TARRAY2_SIZE(pArray) <= 0) {
    return code;
  }

  SSttBlk *pStart = &pArray->data[0];
  SSttBlk *pEnd = &pArray->data[TARRAY2_SIZE(pArray) - 1];

  // all identical
  if (pStart->suid == pEnd->suid) {
    if (pStart->suid != suid) {  // no qualified stt block existed
      taosArrayClear(pBlockLoadInfo->aSttBlk);
      pIter->iSttBlk = -1;
      return TSDB_CODE_SUCCESS;
    } else {  // all blocks are qualified
      taosArrayClear(pBlockLoadInfo->aSttBlk);
      px = taosArrayAddBatch(pBlockLoadInfo->aSttBlk, pArray->data, pArray->size);
      if (px == NULL) {
        return terrno;
      }
    }
  } else {
    SArray *pTmp = taosArrayInit(TARRAY2_SIZE(pArray), sizeof(SSttBlk));
    if (pTmp == NULL) {
      return terrno;
    }

    for (int32_t i = 0; i < TARRAY2_SIZE(pArray); ++i) {
      SSttBlk *p = &pArray->data[i];
      if (p->suid < suid) {
        continue;
      }

      if (p->suid == suid) {
        void *px = taosArrayPush(pTmp, p);
        if (px == NULL) {
          code = terrno;
          break;
        }
      } else if (p->suid > suid) {
        break;
      }
    }

    taosArrayDestroy(pBlockLoadInfo->aSttBlk);
    pBlockLoadInfo->aSttBlk = pTmp;
  }

  return code;
}

static int32_t tValueDupPayload(SValue *pVal) {
  if (IS_VAR_DATA_TYPE(pVal->type) || pVal->type == TSDB_DATA_TYPE_DECIMAL) {
    char *p = (char *)pVal->pData;
    char *pBuf = taosMemoryMalloc(pVal->nData);
    if (pBuf == NULL) {
      return terrno;
    }

    memcpy(pBuf, p, pVal->nData);
    pVal->pData = (uint8_t *)pBuf;
  }

  return TSDB_CODE_SUCCESS;
}

static int32_t loadSttStatisticsBlockData(SSttFileReader *pSttFileReader, SSttBlockLoadInfo *pBlockLoadInfo,
                                          TStatisBlkArray *pStatisBlkArray, uint64_t suid, const char *id) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  void   *px = NULL;
  int32_t startIndex = 0;
  int32_t ret = 0;

  int32_t numOfBlocks = TARRAY2_SIZE(pStatisBlkArray);
  if (numOfBlocks <= 0) {
    return code;
  }

  while ((startIndex < numOfBlocks) && (pStatisBlkArray->data[startIndex].maxTbid.suid < suid)) {
    ++startIndex;
  }

  if (startIndex >= numOfBlocks || pStatisBlkArray->data[startIndex].minTbid.suid > suid) {
    return 0;
  }

  int32_t endIndex = startIndex;
  while (endIndex < numOfBlocks && pStatisBlkArray->data[endIndex].minTbid.suid <= suid) {
    ++endIndex;
  }

  int32_t num = endIndex - startIndex;
  pBlockLoadInfo->cost.loadStatisBlocks += num;

  STbStatisBlock block;
  code = tStatisBlockInit(&block);
  QUERY_CHECK_CODE(code, lino, _end);

  int64_t st = taosGetTimestampUs();

  for (int32_t k = startIndex; k < endIndex; ++k) {
    code = tsdbSttFileReadStatisBlock(pSttFileReader, &pStatisBlkArray->data[k], &block);
    QUERY_CHECK_CODE(code, lino, _end);

    int32_t i = 0;
    int32_t rows = block.numOfRecords;
    while (i < rows && ((int64_t *)block.suids.data)[i] != suid) {
      ++i;
    }

    // existed
    if (i < rows) {
      SSttTableRowsInfo *pInfo = &pBlockLoadInfo->info;

      if (pInfo->pUid == NULL) {
        pInfo->pUid = taosArrayInit(rows, sizeof(int64_t));
        pInfo->pFirstTs = taosArrayInit(rows, sizeof(int64_t));
        pInfo->pLastTs = taosArrayInit(rows, sizeof(int64_t));
        pInfo->pCount = taosArrayInit(rows, sizeof(int64_t));

        pInfo->pFirstKey = taosArrayInit(rows, sizeof(SValue));
        pInfo->pLastKey = taosArrayInit(rows, sizeof(SValue));

        if (pInfo->pUid == NULL || pInfo->pFirstTs == NULL || pInfo->pLastTs == NULL || pInfo->pCount == NULL ||
            pInfo->pFirstKey == NULL || pInfo->pLastKey == NULL) {
          code = terrno;
          goto _end;
        }
      }

      if (pStatisBlkArray->data[k].maxTbid.suid == suid) {
        int32_t size = rows - i;
        int32_t offset = i * sizeof(int64_t);

        px = taosArrayAddBatch(pInfo->pUid, tBufferGetDataAt(&block.uids, offset), size);
        TSDB_CHECK_NULL(px, code, lino, _end, terrno);

        px = taosArrayAddBatch(pInfo->pFirstTs, tBufferGetDataAt(&block.firstKeyTimestamps, offset), size);
        TSDB_CHECK_NULL(px, code, lino, _end, terrno);

        px = taosArrayAddBatch(pInfo->pLastTs, tBufferGetDataAt(&block.lastKeyTimestamps, offset), size);
        TSDB_CHECK_NULL(px, code, lino, _end, terrno);

        px = taosArrayAddBatch(pInfo->pCount, tBufferGetDataAt(&block.counts, offset), size);
        TSDB_CHECK_NULL(px, code, lino, _end, terrno);

        if (block.numOfPKs > 0) {
          SValue vFirst = {0}, vLast = {0};
          for (int32_t f = i; f < rows; ++f) {
            code = tValueColumnGet(&block.firstKeyPKs[0], f, &vFirst);
            TSDB_CHECK_CODE(code, lino, _end);

            code = tValueDupPayload(&vFirst);
            TSDB_CHECK_CODE(code, lino, _end);

            px = taosArrayPush(pInfo->pFirstKey, &vFirst);
            TSDB_CHECK_NULL(px, code, lino, _end, terrno);

            // todo add api to clone the original data
            code = tValueColumnGet(&block.lastKeyPKs[0], f, &vLast);
            TSDB_CHECK_CODE(code, lino, _end);

            code = tValueDupPayload(&vLast);
            TSDB_CHECK_CODE(code, lino, _end);

            px = taosArrayPush(pInfo->pLastKey, &vLast);
            TSDB_CHECK_NULL(px, code, lino, _end, terrno);
          }
        } else {
          // SValue vFirst = {0}; is equal array init with zeroed data
          px = taosArrayReserve(pInfo->pFirstKey, size);
          TSDB_CHECK_NULL(px, code, lino, _end, terrno);
          px = taosArrayReserve(pInfo->pLastKey, size);
          TSDB_CHECK_NULL(px, code, lino, _end, terrno);
        }
      } else {
        STbStatisRecord record = {0};
        while (i < rows) {
          code = tStatisBlockGet(&block, i, &record);
          TSDB_CHECK_CODE(code, lino, _end);

          if (record.suid != suid) {
            break;
          }

          px = taosArrayPush(pInfo->pUid, &record.uid);
          TSDB_CHECK_NULL(px, code, lino, _end, terrno);

          px = taosArrayPush(pInfo->pCount, &record.count);
          TSDB_CHECK_NULL(px, code, lino, _end, terrno);

          px = taosArrayPush(pInfo->pFirstTs, &record.firstKey.ts);
          TSDB_CHECK_NULL(px, code, lino, _end, terrno);

          px = taosArrayPush(pInfo->pLastTs, &record.lastKey.ts);
          TSDB_CHECK_NULL(px, code, lino, _end, terrno);

          if (record.firstKey.numOfPKs > 0) {
            SValue first = record.firstKey.pks[0];
            code = tValueDupPayload(&first);
            TSDB_CHECK_CODE(code, lino, _end);

            px = taosArrayPush(pInfo->pFirstKey, &first);
            TSDB_CHECK_NULL(px, code, lino, _end, terrno);

            SValue last = record.lastKey.pks[0];
            code = tValueDupPayload(&last);
            TSDB_CHECK_CODE(code, lino, _end);

            px = taosArrayPush(pInfo->pLastKey, &last);
            TSDB_CHECK_NULL(px, code, lino, _end, terrno);
          } else {
            // append empty value, SValue v = {0}; 
            px = taosArrayReserve(pInfo->pFirstKey, 1);
            TSDB_CHECK_NULL(px, code, lino, _end, terrno);

            px = taosArrayReserve(pInfo->pLastKey, 1);
            TSDB_CHECK_NULL(px, code, lino, _end, terrno);
          }

          i += 1;
        }
      }
    }
  }

_end:
  tStatisBlockDestroy(&block);
  if (code != 0) {
    tsdbError("%s error happens at:%s line number: %d, code:%s", id, __func__, lino, tstrerror(code));
  } else {
    double el = (taosGetTimestampUs() - st) / 1000.0;
    pBlockLoadInfo->cost.statisElapsedTime += el;

    tsdbDebug("%s load %d statis blocks into buf, elapsed time:%.2fms", id, num, el);
  }
  return code;
}

static int32_t doLoadSttFilesBlk(SSttBlockLoadInfo *pBlockLoadInfo, SLDataIter *pIter, int64_t suid, const char *idStr,
                                 bool loadFromDisk) {
  int64_t st = taosGetTimestampUs();

  const TSttBlkArray *pSttBlkArray = NULL;
  // load the stt block info for each stt-block
  int32_t code = tsdbSttFileReadSttBlk(pIter->pReader, &pSttBlkArray);
  if (code != TSDB_CODE_SUCCESS) {
    tsdbError("load stt blk failed, code:%s, %s", tstrerror(code), idStr);
    return code;
  }

  // load the stt block info for each stt file block
  code = extractSttBlockInfo(pIter, pSttBlkArray, pBlockLoadInfo, suid);
  if (code != TSDB_CODE_SUCCESS) {
    tsdbError("load stt block info failed, code:%s, %s", tstrerror(code), idStr);
    return code;
  }

  if (loadFromDisk) {
    // load stt statistics block for all stt-blocks, to decide if the data of queried table exists in current stt file
    TStatisBlkArray *pStatisBlkArray = NULL;
    code = tsdbSttFileReadStatisBlk(pIter->pReader, (const TStatisBlkArray **)&pStatisBlkArray);
    if (code != TSDB_CODE_SUCCESS) {
      tsdbError("failed to load stt block statistics, code:%s, %s", tstrerror(code), idStr);
      return code;
    }

    // load statistics block for all tables in current stt file
    clearSttTableRowsInfo(&pBlockLoadInfo->info);
    code = loadSttStatisticsBlockData(pIter->pReader, pIter->pBlockLoadInfo, pStatisBlkArray, suid, idStr);
    if (code != TSDB_CODE_SUCCESS) {
      tsdbError("failed to load stt statistics block data, code:%s, %s", tstrerror(code), idStr);
      clearSttTableRowsInfo(&pBlockLoadInfo->info);
      return code;
    }
    pBlockLoadInfo->statisLoaded = true;
  } else {
    tsdbDebug("stt block statis info loaded from cache, %s", idStr);
  }

  pBlockLoadInfo->sttBlockLoaded = true;

  double el = (taosGetTimestampUs() - st) / 1000.0;
  tsdbDebug("load the stt file blk info completed, elapsed time:%.2fms, %s", el, idStr);
  return code;
}

static int32_t uidComparFn(const void *p1, const void *p2) {
  const uint64_t *pFirst = p1;
  const uint64_t *pVal = p2;

  if (*pFirst == *pVal) {
    return 0;
  } else {
    return *pFirst < *pVal ? -1 : 1;
  }
}

typedef enum { STT_TABLE_UNKNOWN, STT_TABLE_SCAN, STT_TABLE_NO_UID, STT_TABLE_OUTSIDE_TIME } ESttTableMatch;

static ESttTableMatch setSttInfoForCurrentTable(SSttBlockLoadInfo *info, uint64_t uid, const STimeWindow *window,
                                                SSttKeyRange *range, int64_t *numOfRows) {
  if (!info->statisLoaded) return STT_TABLE_UNKNOWN;
  if (taosArrayGetSize(info->info.pUid) == 0) return STT_TABLE_NO_UID;
  int32_t index = taosArraySearchIdx(info->info.pUid, &uid, uidComparFn, TD_EQ);
  if (index < 0) return STT_TABLE_NO_UID;

  int64_t firstTs = *(int64_t *)taosArrayGet(info->info.pFirstTs, index);
  int64_t lastTs = *(int64_t *)taosArrayGet(info->info.pLastTs, index);
  if (range != NULL) {
    range->skey.ts = firstTs;
    range->ekey.ts = lastTs;
    *numOfRows += *(int64_t *)taosArrayGet(info->info.pCount, index);
    if (range->skey.numOfPKs > 0) {
      memcpy(&range->skey.pks[0], taosArrayGet(info->info.pFirstKey, index), sizeof(SValue));
      memcpy(&range->ekey.pks[0], taosArrayGet(info->info.pLastKey, index), sizeof(SValue));
    }
  }
  return lastTs < window->skey || firstTs > window->ekey ? STT_TABLE_OUTSIDE_TIME : STT_TABLE_SCAN;
}

void tLDataIterNextBlock(SLDataIter *pIter, const char *idStr);

int32_t tLDataIterOpen2(SLDataIter *pIter, SSttFileReader *pSttFileReader, int32_t cid, int8_t backward,
                        SMergeTreeConf *pConf, SSttBlockLoadInfo *pBlockLoadInfo, SSttKeyRange *pKeyRange,
                        int64_t *numOfRows, const char *idStr, bool loadFromDisk) {
  int32_t code = TSDB_CODE_SUCCESS;

  pIter->uid = pConf->uid;
  pIter->cid = cid;
  pIter->backward = backward;
  pIter->verRange.minVer = pConf->verRange.minVer;
  pIter->verRange.maxVer = pConf->verRange.maxVer;
  pIter->timeWindow.skey = pConf->timewindow.skey;
  pIter->timeWindow.ekey = pConf->timewindow.ekey;

  pIter->pStartRowKey = pConf->pCurRowKey;
  pIter->pReader = pSttFileReader;
  pIter->pBlockLoadInfo = pBlockLoadInfo;
  pBlockLoadInfo->pSchema = pConf->pSchema;
  pBlockLoadInfo->colIds = pConf->pCols;
  pBlockLoadInfo->numOfCols = pConf->numOfCols;
  pBlockLoadInfo->pTsdb = pConf->pTsdb;
  pBlockLoadInfo->shareDataBlocks = pConf->cacheStatis;

  code = sttBlockLoadInfoSyncCols(pBlockLoadInfo, pConf->pCols, pConf->numOfCols);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }

  // open stt file failed, ignore and continue
  if (pIter->pReader == NULL) {
    tsdbError("stt file reader is null, %s", idStr);
    pIter->pSttBlk = NULL;
    pIter->iSttBlk = -1;
    return TSDB_CODE_SUCCESS;
  }

  if (!pBlockLoadInfo->sttBlockLoaded) {
    code = doLoadSttFilesBlk(pBlockLoadInfo, pIter, pConf->suid, idStr, loadFromDisk);
    if (code != TSDB_CODE_SUCCESS) {
      return code;
    }
  }

  if (!pBlockLoadInfo->tombLoaded) {
    code = pConf->loadTombFn(pConf->pReader, pIter->pReader, pBlockLoadInfo);
    if (code != TSDB_CODE_SUCCESS) {
      return code;
    }
    pBlockLoadInfo->tombLoaded = true;
  }

  SSttKeyRange   range = {0};
  ESttTableMatch match = setSttInfoForCurrentTable(pBlockLoadInfo, pConf->uid, &pConf->timewindow,
                                                   pKeyRange != NULL ? pKeyRange : &range, numOfRows);
  /*
   * A table the STT file has no block for cannot contribute an iterator, whatever the caller
   * asked for: skip the start-block search instead of letting it prove the same thing. The
   * time-window skip stays gated on the caller's table-stats option.
   */
  if (match == STT_TABLE_NO_UID || (pConf->skipByTableStats && match == STT_TABLE_OUTSIDE_TIME)) {
    if (backward && match == STT_TABLE_OUTSIDE_TIME) {
      const SSttKeyRange *tableRange = pKeyRange != NULL ? pKeyRange : &range;
      pIter->ignoreEarlierTs = tableRange->ekey.ts < pConf->timewindow.skey;
    }
    pIter->pSttBlk = NULL;
    pIter->iSttBlk = -1;
    return TSDB_CODE_SUCCESS;
  }

  // find the start block, actually we could load the position to avoid repeatly searching for the start position when
  // the skey is updated.
  size_t size = taosArrayGetSize(pBlockLoadInfo->aSttBlk);
  pIter->iSttBlk = binarySearchForStartBlock(pBlockLoadInfo->aSttBlk->pData, size, pConf->uid, backward);
  if (pIter->iSttBlk != -1) {
    pIter->pSttBlk = taosArrayGet(pBlockLoadInfo->aSttBlk, pIter->iSttBlk);
    pIter->iRow = (pIter->backward) ? pIter->pSttBlk->nRow : -1;

    if ((!backward) && ((pConf->strictTimeRange && pIter->pSttBlk->minKey >= pIter->timeWindow.ekey) ||
                        (!pConf->strictTimeRange && pIter->pSttBlk->minKey > pIter->timeWindow.ekey))) {
      pIter->pSttBlk = NULL;
    }

    if (backward && ((pConf->strictTimeRange && pIter->pSttBlk->maxKey <= pIter->timeWindow.skey) ||
                     (!pConf->strictTimeRange && pIter->pSttBlk->maxKey < pIter->timeWindow.skey))) {
      pIter->pSttBlk = NULL;
      pIter->ignoreEarlierTs = true;
    }
  }

  return code;
}

void tLDataIterClose2(SLDataIter *pIter) {
  tsdbSttFileReaderClose(&pIter->pReader);
  pIter->pReader = NULL;
}

void tLDataIterNextBlock(SLDataIter *pIter, const char *idStr) {
  int32_t step = pIter->backward ? -1 : 1;
  int32_t oldIndex = pIter->iSttBlk;

  pIter->iSttBlk += step;

  int32_t index = -1;
  size_t  size = pIter->pBlockLoadInfo->aSttBlk->size;
  for (int32_t i = pIter->iSttBlk; i < size && i >= 0; i += step) {
    SSttBlk *p = taosArrayGet(pIter->pBlockLoadInfo->aSttBlk, i);
    if ((!pIter->backward) && p->minUid > pIter->uid) {
      break;
    }

    if (pIter->backward && p->maxUid < pIter->uid) {
      break;
    }

    // check uid firstly
    if (p->minUid <= pIter->uid && p->maxUid >= pIter->uid) {
      if ((!pIter->backward) && p->minKey > pIter->timeWindow.ekey) {
        break;
      }

      if (pIter->backward && p->maxKey < pIter->timeWindow.skey) {
        break;
      }

      // check time range secondly
      if (p->minKey <= pIter->timeWindow.ekey && p->maxKey >= pIter->timeWindow.skey) {
        if ((!pIter->backward) && p->minVer > pIter->verRange.maxVer) {
          break;
        }

        if (pIter->backward && p->maxVer < pIter->verRange.minVer) {
          break;
        }

        if (p->minVer <= pIter->verRange.maxVer && p->maxVer >= pIter->verRange.minVer) {
          index = i;
          break;
        }
      }
    }
  }

  pIter->pSttBlk = NULL;
  if (index != -1) {
    SSttBlk *p = taosArrayGet(pIter->pBlockLoadInfo->aSttBlk, index);

    pIter->iSttBlk = index;
    pIter->pSttBlk = (SSttBlk *)taosArrayGet(pIter->pBlockLoadInfo->aSttBlk, pIter->iSttBlk);
    tsdbDebug("try next stt-file block:%d from %d, trigger by uid:%" PRIu64 ", stt-fileVer:%" PRId64
              ", uidRange:%" PRId64 "-%" PRId64 " %s",
              pIter->iSttBlk, oldIndex, pIter->uid, pIter->cid, p->minUid, p->maxUid, idStr);
  } else {
    tsdbDebug("no more last block qualified, uid:%" PRIu64 ", stt-file block:%d, %s", pIter->uid, oldIndex, idStr);
  }
}

static int32_t findNextValidRow(SLDataIter *pIter, const char *idStr) {
  bool        hasVal = false;
  int32_t     step = pIter->backward ? -1 : 1;
  int32_t     i = pIter->iRow;
  SBlockData *pData = NULL;

  int32_t code = loadLastBlock(pIter, idStr, &pData);
  if (code) {
    tsdbError("failed to load stt block, code:%s, %s", tstrerror(code), idStr);
    return code;
  }

  // mostly we only need to find the start position for a given table
  if ((((i == 0) && (!pIter->backward)) || (i == pData->nRow - 1 && pIter->backward)) && pData->aUid != NULL) {
    i = binarySearchForStartRowIndex((uint64_t *)pData->aUid, pData->nRow, pIter->uid, pIter->backward);
    if (i == -1) {
      tsdbDebug("failed to find the data in pBlockData, uid:%" PRIu64 " , %s", pIter->uid, idStr);
      pIter->iRow = -1;
      return code;
    }
  }

  for (; i < pData->nRow && i >= 0; i += step) {
    if (pData->aUid != NULL) {
      if (!pIter->backward) {
        if (pData->aUid[i] > pIter->uid) {
          break;
        }
      } else {
        if (pData->aUid[i] < pIter->uid) {
          break;
        }
      }
    }

    int64_t ts = pData->aTSKEY[i];
    if (!pIter->backward) {               // asc
      if (ts > pIter->timeWindow.ekey) {  // no more data
        break;
      } else {
        if (ts < pIter->timeWindow.skey) {
          continue;
        }

        if (ts == pIter->timeWindow.skey && pIter->pStartRowKey->numOfPKs > 0) {
          SRowKey key;
          tColRowGetKey(pData, i, &key);
          int32_t ret = pkCompEx(&key, pIter->pStartRowKey);
          if (ret < 0) {
            continue;
          }
        }
      }
    } else {
      if (ts < pIter->timeWindow.skey) {
        break;
      } else {
        if (ts > pIter->timeWindow.ekey) {
          continue;
        }

        if (ts == pIter->timeWindow.ekey && pIter->pStartRowKey->numOfPKs > 0) {
          SRowKey key;
          tColRowGetKey(pData, i, &key);
          int32_t ret = pkCompEx(&key, pIter->pStartRowKey);
          if (ret > 0) {
            continue;
          }
        }
      }
    }

    int64_t ver = pData->aVersion[i];
    if (ver < pIter->verRange.minVer) {
      continue;
    }

    // todo opt handle desc case
    if (ver > pIter->verRange.maxVer) {
      continue;
    }

    hasVal = true;
    break;
  }

  pIter->iRow = (hasVal) ? i : -1;
  return code;
}

int32_t tLDataIterNextRow(SLDataIter *pIter, const char *idStr, bool *hasNext) {
  int32_t     step = pIter->backward ? -1 : 1;
  int32_t     code = 0;
  int32_t     iBlockL = pIter->iSttBlk;
  SBlockData *pBlockData = NULL;
  int32_t     lino = 0;

  *hasNext = false;

  // no qualified last file block in current file, no need to fetch row
  if (pIter->pSttBlk == NULL) {
    return code;
  }

  code = loadLastBlock(pIter, idStr, &pBlockData);
  if (pBlockData == NULL || code != TSDB_CODE_SUCCESS) {
    lino = __LINE__;
    goto _exit;
  }

  pIter->iRow += step;

  while (1) {
    bool skipBlock = false;
    code = findNextValidRow(pIter, idStr);
    TSDB_CHECK_CODE(code, lino, _exit);

    if (pIter->pBlockLoadInfo->checkRemainingRow) {
      skipBlock = true;
      int16_t *aCols = pIter->pBlockLoadInfo->colIds;
      int      nCols = pIter->pBlockLoadInfo->numOfCols;
      bool     isLast = pIter->pBlockLoadInfo->isLast;
      for (int inputColIndex = 0; inputColIndex < nCols; ++inputColIndex) {
        for (int colIndex = 0; colIndex < pBlockData->nColData; ++colIndex) {
          SColData *pColData = &pBlockData->aColData[colIndex];
          int16_t   cid = pColData->cid;

          if (cid == aCols[inputColIndex]) {
            if (isLast && (pColData->flag & HAS_VALUE)) {
              skipBlock = false;
              break;
            } else if (pColData->flag & (HAS_VALUE | HAS_NULL)) {
              skipBlock = false;
              break;
            }
          }
        }
      }
    }

    if (skipBlock || pIter->iRow >= pBlockData->nRow || pIter->iRow < 0) {
      tLDataIterNextBlock(pIter, idStr);
      if (pIter->pSttBlk == NULL) {  // no more data
        goto _exit;
      }
    } else {
      break;
    }

    if (iBlockL != pIter->iSttBlk) {
      code = loadLastBlock(pIter, idStr, &pBlockData);
      if ((pBlockData == NULL) || (code != 0)) {
        lino = __LINE__;
        goto _exit;
      }

      // set start row index
      pIter->iRow = pIter->backward ? pBlockData->nRow - 1 : 0;
    }
  }

  pIter->rInfo.suid = pBlockData->suid;
  pIter->rInfo.uid = pBlockData->uid;
  pIter->rInfo.row = tsdbRowFromBlockData(pBlockData, pIter->iRow);

_exit:
  if (code) {
    tsdbError("failed to exec stt-file nextIter, lino:%d, code:%s, %s", lino, tstrerror(code), idStr);
  }

  *hasNext = (code == TSDB_CODE_SUCCESS) && (pIter->pSttBlk != NULL) && (pBlockData != NULL);
  return code;
}

// SMergeTree =================================================
static FORCE_INLINE int32_t tLDataIterCmprFn(const SRBTreeNode *p1, const SRBTreeNode *p2) {
  SLDataIter *pIter1 = (SLDataIter *)(((uint8_t *)p1) - offsetof(SLDataIter, node));
  SLDataIter *pIter2 = (SLDataIter *)(((uint8_t *)p2) - offsetof(SLDataIter, node));

  SRowKey rkey1 = {0}, rkey2 = {0};
  tRowGetKeyEx(&pIter1->rInfo.row, &rkey1);
  tRowGetKeyEx(&pIter2->rInfo.row, &rkey2);

  int32_t ret = tRowKeyCompare(&rkey1, &rkey2);
  if (ret < 0) {
    return -1;
  } else if (ret > 0) {
    return 1;
  } else {
    int64_t ver1 = TSDBROW_VERSION(&pIter1->rInfo.row);
    int64_t ver2 = TSDBROW_VERSION(&pIter2->rInfo.row);

    if (ver1 < ver2) {
      return -1;
    } else if (ver1 > ver2) {
      return 1;
    } else {
      return 0;
    }
  }
}

static FORCE_INLINE int32_t tLDataIterDescCmprFn(const SRBTreeNode *p1, const SRBTreeNode *p2) {
  return -1 * tLDataIterCmprFn(p1, p2);
}

static void clearTableRowsInfoCache(void) {
  int32_t items = (statisCacheInfo.pStatisFileCache != NULL)? taosLRUCacheGetElems(statisCacheInfo.pStatisFileCache):0;
  tsdbDebug("start to free %d items in statisCache", items);

  taosLRUCacheCleanup(statisCacheInfo.pStatisFileCache);
  (void)taosThreadMutexDestroy(&statisCacheInfo.lock);
}

// init the statis file cache, 10MiB by default
static void initTableRowsInfoCache(void) {
  statisCacheInfo.pStatisFileCache = taosLRUCacheInit(40 * 1024 * 1024, -1, 0.5);
  (void)taosThreadMutexInit(&statisCacheInfo.lock, NULL);
  (void) atexit(clearTableRowsInfoCache);
}

int32_t tMergeTreeOpen2(SMergeTree *pMTree, SMergeTreeConf *pConf, SSttDataInfoForTable *pSttDataInfo) {
  int32_t               code = TSDB_CODE_SUCCESS;
  STFileSet *           pFset = (STFileSet *)pConf->pCurrentFileset;
  bool                  loadStatisFromDisk = true;
  int32_t               lino = 0;
  int32_t               numOfLevels = pFset->lvlArr->size;
  SSttStatisCacheValue* pValue = NULL;
  LRUHandle*            pHandle = NULL;
  SSttStatisCacheKey    key = {
      .suid = pConf->suid, .vgId = TD_VID(pConf->pTsdb->pVnode), .fid = pFset->fid, .lastEdit = pFset->lastEdit};

  (void)taosThreadOnce(&tsCacheInit, initTableRowsInfoCache);

  pMTree->pIter = NULL;
  pMTree->backward = pConf->backward;
  pMTree->idStr = pConf->idstr;

  if (!pMTree->backward) {  // asc
    tRBTreeCreate(&pMTree->rbt, tLDataIterCmprFn);
  } else {  // desc
    tRBTreeCreate(&pMTree->rbt, tLDataIterDescCmprFn);
  }

  pMTree->ignoreEarlierTs = false;

  // no data exists, go to end
  if (numOfLevels == 0) {
    goto _end;
  }

  /*
   * pConf->pSttLoadCost (set by the tsdb reader, NULL for other callers) receives
   * the accumulated load cost of any iterators dropped while shrinking the array,
   * so the cost is not silently freed and stt_load_blocks stays accurate in
   * EXPLAIN ANALYZE.
   */
  code = adjustSttDataIters(pConf->pSttFileBlockIterArray, pConf->pCurrentFileset, pConf->pSttLoadCost);
  if (code) {
    goto _end;
  }


  bool statsRetained = true;
  for (int32_t j = 0; j < numOfLevels && statsRetained; ++j) {
    SArray *list = taosArrayGetP(pConf->pSttFileBlockIterArray, j);
    for (int32_t i = 0; i < taosArrayGetSize(list); ++i) {
      SLDataIter *iter = taosArrayGetP(list, i);
      if (iter->pBlockLoadInfo == NULL || !iter->pBlockLoadInfo->statisLoaded) {
        statsRetained = false;
        break;
      }
    }
  }

  if (pConf->cacheStatis && !statsRetained) {
    int32_t ret = getStatisInfoFromCache(statisCacheInfo.pStatisFileCache, &key, &pValue, &pHandle, pConf->idstr);
    if (ret == TSDB_CODE_SUCCESS) {
      // Validate the layout in case a fileset edit did not advance its version.
      bool layoutMatch = (pValue->numOfLevels == numOfLevels);
      if (layoutMatch) {
        for (int32_t j = 0; j < numOfLevels; ++j) {
          SSttLvl *pSttLevel = ((STFileSet *)pConf->pCurrentFileset)->lvlArr->data[j];
          int32_t  cachedCnt = *(int32_t *)taosArrayGet(pValue->pFileCntPerLvl, j);
          if (cachedCnt != TARRAY2_SIZE(pSttLevel->fobjArr)) {
            layoutMatch = false;
            break;
          }
        }
      }

      if (layoutMatch) {
        loadStatisFromDisk = false;
      } else {
        clearStatisInfoCache(statisCacheInfo.pStatisFileCache, &key, &pHandle);
        tsdbInfo("STT statis cache layout mismatch, reload from disk, vgId:%d, fid:%d, suid:%" PRId64 ", lastEdit:%" PRId64,
                 key.vgId, key.fid, key.suid, key.lastEdit);
      }
    } else {
      tsdbDebug("STT statis cache miss, vgId:%d, fid:%d, suid:%" PRId64 ", lastEdit:%" PRId64,
                key.vgId, key.fid, key.suid, key.lastEdit);
    }
  }

  for (int32_t j = 0; j < numOfLevels; ++j) {
    SSttLvl *pSttLevel = ((STFileSet *)pConf->pCurrentFileset)->lvlArr->data[j];
    SArray  *pList = taosArrayGetP(pConf->pSttFileBlockIterArray, j);

    for (int32_t i = 0; i < TARRAY2_SIZE(pSttLevel->fobjArr); ++i) {  // open all last file
      SLDataIter *pIter = taosArrayGetP(pList, i);

      SSttFileReader    *pSttFileReader = pIter->pReader;
      SSttBlockLoadInfo *pLoadInfo = pIter->pBlockLoadInfo;

      // open stt file reader if not opened yet
      // if failed to open this stt file, ignore the error and try next one
      if (pSttFileReader == NULL) {
        int32_t pgSize = pConf->pTsdb->pVnode->config.tsdbPageSize;

        SSttFileReaderConfig conf = {
            .tsdb = pConf->pTsdb, .szPage = pgSize, .file[0] = *pSttLevel->fobjArr->data[i]->f};

        code = tsdbSttFileReaderOpen(pSttLevel->fobjArr->data[i]->fname, &conf, &pSttFileReader);
        if (code != TSDB_CODE_SUCCESS) {
          tsdbError("open stt file reader error. file name %s, code %s, %s", pSttLevel->fobjArr->data[i]->fname,
                    tstrerror(code), pMTree->idStr);
        }
      }

      // Keep the open file owned by the iterator if LoadInfo allocation fails.
      pIter->pReader = pSttFileReader;
      if (pLoadInfo == NULL) {
        code = tCreateSttBlockLoadInfo(pConf->pSchema, pConf->pCols, pConf->numOfCols, &pLoadInfo);
        if (code != TSDB_CODE_SUCCESS) {
          goto _end;
        }
      }

      pIter->pBlockLoadInfo = pLoadInfo;

      // Per-file fallback flag: normally mirrors the outer loadStatisFromDisk
      // decision, but can be forced to true below for this single file if
      // the cached snapshot turns out not to cover this (level, file) index.
      bool loadStatisForFile = loadStatisFromDisk;

      if (!loadStatisFromDisk && !pLoadInfo->statisLoaded) {
        code = getSttTableRowsInfo(pValue, pConf->pCurRowKey->numOfPKs, j, i, &pLoadInfo->info);
        if (code == TSDB_CODE_NOT_FOUND) {
          // Defense-in-depth bottom rung: even though the P0 (version) and P1
          // (layout shape) checks above passed, this specific (level, file)
          // index was not present in the cached snapshot -- e.g. a future
          // edit path that changed the fileset layout without going through
          // edit_fs()/bumping lastEdit. Do not treat this as a fatal error:
          // fall back to loading just this file's statistics from disk, the
          // same way an outright cache miss would.
          tsdbDebug("stt statis cache miss for level:%d file:%d despite layout check, reload from disk, %s", j, i,
                    pMTree->idStr);
          code = TSDB_CODE_SUCCESS;
          loadStatisForFile = true;
        } else if (code != TSDB_CODE_SUCCESS) {
          goto _end;
        } else {
          pLoadInfo->statisLoaded = true;
        }
      }

      memset(pIter, 0, sizeof(SLDataIter));

      SSttKeyRange range = {.skey.numOfPKs = pConf->pCurRowKey->numOfPKs, .ekey.numOfPKs = pConf->pCurRowKey->numOfPKs};
      int64_t      numOfRows = 0;
      int64_t      cid = pSttLevel->fobjArr->data[i]->f->cid;

      code = tLDataIterOpen2(pIter, pSttFileReader, cid, pMTree->backward, pConf, pLoadInfo, &range, &numOfRows,
                             pMTree->idStr, loadStatisForFile);
      if (code != TSDB_CODE_SUCCESS) {
        goto _end;
      }

      bool hasVal = NULL;
      code = tLDataIterNextRow(pIter, pMTree->idStr, &hasVal);
      if (code) {
        goto _end;
      }

      if (hasVal) {
        tMergeTreeAddIter(pMTree, pIter);

        // let's record the time window for current table of uid in the stt files
        if (pSttDataInfo != NULL && numOfRows > 0) {
          void *px = taosArrayPush(pSttDataInfo->pKeyRangeList, &range);
          QUERY_CHECK_NULL(px, code, lino, _end, terrno);

          pSttDataInfo->numOfRows += numOfRows;
        }
      } else {
        if (!pMTree->ignoreEarlierTs) {
          pMTree->ignoreEarlierTs = pIter->ignoreEarlierTs;
        }
      }
    }
  }

  if (pConf->cacheStatis && loadStatisFromDisk && !statsRetained) {
    SSttStatisCacheValue *pVal = NULL;

    code = buildSttTableRowsInfoValue(pConf, &pVal);
    if (code == TSDB_CODE_SUCCESS && pVal != NULL) {
      code = putStatisInfoIntoCache(statisCacheInfo.pStatisFileCache, &key, pVal, pConf->idstr);
    }
  }

  if (pHandle != NULL && pConf->cacheStatis) {
    releaseCacheHandle(statisCacheInfo.pStatisFileCache, &pHandle, true);
  }

  return code;

_end:
  if (pHandle != NULL && pConf->cacheStatis) {
    releaseCacheHandle(statisCacheInfo.pStatisFileCache, &pHandle, true);
  }

  tMergeTreeClose(pMTree);
  return code;
}

void tMergeTreeAddIter(SMergeTree *pMTree, SLDataIter *pIter) {
  SRBTreeNode *node = tRBTreePut(&pMTree->rbt, (SRBTreeNode *)pIter);
}

bool tMergeTreeIgnoreEarlierTs(SMergeTree *pMTree) { return pMTree->ignoreEarlierTs; }

static void tLDataIterPinSttBlock(SLDataIter *pIter, const char *id) {
  SSttBlockLoadInfo *pInfo = pIter->pBlockLoadInfo;

  if (pInfo->blockData[0].sttBlockIndex == pIter->iSttBlk) {
    pInfo->blockData[0].pin = true;
    tsdbTrace("pin stt-block, blockIndex:%d, stt-fileVer:%" PRId64 " %s", pIter->iSttBlk, pIter->cid, id);
    return;
  }

  if (pInfo->blockData[1].sttBlockIndex == pIter->iSttBlk) {
    pInfo->blockData[1].pin = true;
    tsdbTrace("pin stt-block, blockIndex:%d, stt-fileVer:%" PRId64 " %s", pIter->iSttBlk, pIter->cid, id);
    return;
  }

  tsdbError("failed to pin any stt block, sttBlock:%d stt-fileVer:%" PRId64 " %s", pIter->iSttBlk, pIter->cid, id);
}

static void tLDataIterUnpinSttBlock(SLDataIter *pIter, const char *id) {
  SSttBlockLoadInfo *pInfo = pIter->pBlockLoadInfo;
  if (pInfo->blockData[0].pin) {
    pInfo->blockData[0].pin = false;
    tsdbTrace("unpin stt-block:%d, stt-fileVer:%" PRId64 " %s", pInfo->blockData[0].sttBlockIndex, pIter->cid, id);
    return;
  }

  if (pInfo->blockData[1].pin) {
    pInfo->blockData[1].pin = false;
    tsdbTrace("unpin stt-block:%d, stt-fileVer:%" PRId64 " %s", pInfo->blockData[1].sttBlockIndex, pIter->cid, id);
    return;
  }

  tsdbError("failed to unpin any stt block, sttBlock:%d stt-fileVer:%" PRId64 " %s", pIter->iSttBlk, pIter->cid, id);
}

void tMergeTreePinSttBlock(SMergeTree *pMTree) {
  if (pMTree->pIter == NULL) {
    return;
  }

  SLDataIter *pIter = pMTree->pIter;
  pMTree->pPinnedBlockIter = pIter;
  tLDataIterPinSttBlock(pIter, pMTree->idStr);
}

void tMergeTreeUnpinSttBlock(SMergeTree *pMTree) {
  if (pMTree->pPinnedBlockIter == NULL) {
    return;
  }

  SLDataIter *pIter = pMTree->pPinnedBlockIter;
  pMTree->pPinnedBlockIter = NULL;
  tLDataIterUnpinSttBlock(pIter, pMTree->idStr);
}

int32_t tMergeTreeNext(SMergeTree *pMTree, bool *pHasNext) {
  int32_t code = 0;
  if (pHasNext == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }

  *pHasNext = false;
  while (pMTree->pIter) {
    SLDataIter *pIter = pMTree->pIter;
    bool        hasVal = false;
    code = tLDataIterNextRow(pIter, pMTree->idStr, &hasVal);
    if (!hasVal || (code != 0)) {
      if (code == TSDB_CODE_FILE_CORRUPTED) {
        code = 0;  // suppress the file corrupt error to enable all queries within this cluster can run without failed.
      }

      pMTree->pIter = NULL;
    }

    // compare with min in RB Tree
    pIter = (SLDataIter *)tRBTreeMin(&pMTree->rbt);
    if (pMTree->pIter && pIter) {
      int32_t c = pMTree->rbt.cmprFn(&pMTree->pIter->node, &pIter->node);
      if (c > 0) {
        (void)tRBTreePut(&pMTree->rbt, (SRBTreeNode *)pMTree->pIter);
        pMTree->pIter = NULL;
      } else if (!c) {
        continue;
      }
    }

    break;
  }

  if (pMTree->pIter == NULL) {
    pMTree->pIter = (SLDataIter *)tRBTreeMin(&pMTree->rbt);
    if (pMTree->pIter) {
      tRBTreeDrop(&pMTree->rbt, (SRBTreeNode *)pMTree->pIter);
    }
  }

  *pHasNext = (pMTree->pIter != NULL);
  return code;
}

void tMergeTreeClose(SMergeTree *pMTree) {
  pMTree->pIter = NULL;
  pMTree->pPinnedBlockIter = NULL;
}

static int32_t buildSttTableRowsInfoValue(SMergeTreeConf *pConf, SSttStatisCacheValue **pValue) {
  int32_t    code = TSDB_CODE_SUCCESS;
  STFileSet *pFset = (STFileSet *)pConf->pCurrentFileset;
  int32_t    numOfLevels = TARRAY2_SIZE(pFset->lvlArr);
  *pValue = NULL;
  // Cache entries contain only complete statistics; unknown is never a valid empty entry.
  for (int32_t j = 0; j < numOfLevels; ++j) {
    SArray *list = taosArrayGetP(pConf->pSttFileBlockIterArray, j);
    for (int32_t i = 0; i < taosArrayGetSize(list); ++i) {
      SLDataIter *iter = taosArrayGetP(list, i);
      if (iter->pBlockLoadInfo == NULL || !iter->pBlockLoadInfo->statisLoaded) return TSDB_CODE_SUCCESS;
    }
  }
  *pValue = taosMemoryCalloc(1, sizeof(SSttStatisCacheValue));
  if (*pValue == NULL) return terrno;
  (*pValue)->numOfLevels = numOfLevels;
  (*pValue)->pFileCntPerLvl = taosArrayInit(numOfLevels, sizeof(int32_t));
  if ((*pValue)->pFileCntPerLvl == NULL) {
    code = terrno;
    goto _exit;
  }
  (*pValue)->pLevel = taosArrayInit(numOfLevels, POINTER_BYTES);
  if ((*pValue)->pLevel == NULL) {
    code = terrno;
    goto _exit;
  }
  for (int32_t j = 0; j < numOfLevels; ++j) {
    SSttLvl *level = pFset->lvlArr->data[j];
    SArray  *list = taosArrayGetP(pConf->pSttFileBlockIterArray, j);
    int32_t  fileCnt = TARRAY2_SIZE(level->fobjArr);
    if (taosArrayPush((*pValue)->pFileCntPerLvl, &fileCnt) == NULL) {
      code = terrno;
      goto _exit;
    }
    SArray  *infos = taosArrayInit(fileCnt, sizeof(SSttTableRowsInfo));
    if (infos == NULL) {
      code = terrno;
      goto _exit;
    }
    if (taosArrayPush((*pValue)->pLevel, &infos) == NULL) {
      taosArrayDestroy(infos);
      code = terrno;
      goto _exit;
    }
    for (int32_t i = 0; i < TARRAY2_SIZE(level->fobjArr); ++i) {
      SLDataIter        *iter = taosArrayGetP(list, i);
      SSttTableRowsInfo  empty = {0};
      SSttTableRowsInfo *dst = taosArrayPush(infos, &empty);
      if (dst == NULL) {
        code = terrno;
        goto _exit;
      }
      code = sttRowInfoDeepCopy(dst, &iter->pBlockLoadInfo->info, pConf->pCurRowKey->numOfPKs);
      if (code != TSDB_CODE_SUCCESS) goto _exit;
    }
  }
_exit:
  if (code != TSDB_CODE_SUCCESS) {
    freeStatisFileItems(NULL, 0, *pValue, NULL);
    *pValue = NULL;
  }
  return code;
}

int32_t getStatisInfoFromCache(SLRUCache *pCache, SSttStatisCacheKey *pKey, SSttStatisCacheValue **pValue,
                               LRUHandle **pHandle, const char *id) {
  *pValue = NULL;
  *pHandle = NULL;

  (void)taosThreadMutexLock(&statisCacheInfo.lock);
  LRUHandle *pItemHandle = taosLRUCacheLookup(pCache, pKey, sizeof(SSttStatisCacheKey));
  if (pItemHandle == NULL) {
    (void)taosThreadMutexUnlock(&statisCacheInfo.lock);
    return TSDB_CODE_NOT_FOUND;
  }

  void *p = taosLRUCacheValue(pCache, pItemHandle);

  *pValue = p;
  *pHandle = pItemHandle;

  tsdbDebug("get statis info from cache suid:%" PRId64 ", vgId:%d, fid:%d, %s, lastEdit:%" PRId64, pKey->suid,
            pKey->vgId, pKey->fid, id, pKey->lastEdit);

  // (*pEntry)->hitTimes += 1;
  (void)taosThreadMutexUnlock(&statisCacheInfo.lock);
  return TSDB_CODE_SUCCESS;
}

void releaseCacheHandle(SLRUCache *pCache, LRUHandle **pHandle, bool lock) {
  if (lock) {
    (void)taosThreadMutexLock(&statisCacheInfo.lock);
  }

  bool ret = taosLRUCacheRelease(pCache, *pHandle, false);
  *pHandle = NULL;

  if (lock) {
    (void)taosThreadMutexUnlock(&statisCacheInfo.lock);
  }
}

void freeStatisFileItems(const void* key, size_t keyLen, void* value, void* ud) {
  (void)ud;

  if (value == NULL) {
    return;
  }

  SSttStatisCacheKey *  pKey = (SSttStatisCacheKey *)key;
  SSttStatisCacheValue *pVal = value;

  for(int32_t i = 0; i < taosArrayGetSize(pVal->pLevel); ++i) {
    SArray* pInfos = taosArrayGetP(pVal->pLevel, i);

    for(int32_t j = 0; j < taosArrayGetSize(pInfos); ++j) {
      SSttTableRowsInfo* p = taosArrayGet(pInfos, j);
      clearSttTableRowsInfo(p);
    }

    taosArrayDestroy(pInfos);
  }

  taosArrayDestroy(pVal->pLevel);
  taosArrayDestroy(pVal->pFileCntPerLvl);
  taosMemoryFree(pVal);
}

int32_t putStatisInfoIntoCache(SLRUCache *pCache, SSttStatisCacheKey *pKey, SSttStatisCacheValue *pValue,
                               const char *id) {
  size_t charge = getCacheValueSize(pValue);
  (void)taosThreadMutexLock(&statisCacheInfo.lock);

  // LRU insertion consumes the value, including failures that invoke its deleter.
  LRUStatus status = taosLRUCacheInsert(pCache, pKey, sizeof(SSttStatisCacheKey), pValue, charge, freeStatisFileItems,
                                      NULL, NULL, TAOS_LRU_PRIORITY_LOW, NULL);
  if (status != TAOS_LRU_STATUS_OK) {
    if (status == TAOS_LRU_STATUS_FAIL) {
      tsdbError("%s failed to insert items into statis cache, status:%d, charge:%zu", id, status, charge);
    }
  } else {
    int32_t total = taosLRUCacheGetElems(pCache);
    tsdbDebug("%s put statis info into cache, total:%d suid:%" PRId64 ", vgId:%d, fid:%d, lastEdit:%" PRId64 ", charge:%zu",
              id, total, pKey->suid, pKey->vgId, pKey->fid, pKey->lastEdit, charge);
  }

  (void)taosThreadMutexUnlock(&statisCacheInfo.lock);
  return TSDB_CODE_SUCCESS;
}

void clearStatisInfoCache(SLRUCache *pStatisCache, SSttStatisCacheKey *pKey, LRUHandle** pHandle) {
  (void)taosThreadMutexLock(&statisCacheInfo.lock);
  releaseCacheHandle(statisCacheInfo.pStatisFileCache, pHandle, false);
  taosLRUCacheErase(pStatisCache, pKey, sizeof(SSttStatisCacheKey));
  (void)taosThreadMutexUnlock(&statisCacheInfo.lock);
}

static int32_t dupPlayload(SValue *p){
  if (p != NULL){
    int32_t code = tValueDupPayload(p);
    if (code != TSDB_CODE_SUCCESS) {
      return code;
    }
  }
  return 0;
}

int32_t sttRowInfoDeepCopy(SSttTableRowsInfo *pDst, SSttTableRowsInfo *pInfo, int32_t numOfPKs) {
  int32_t           code = TSDB_CODE_SUCCESS;
  SSttTableRowsInfo copy = {0};
  (void)numOfPKs;
  // A complete empty result need not have allocated arrays.
  if (pInfo->pUid == NULL) {
    clearSttTableRowsInfo(pDst);
    return TSDB_CODE_SUCCESS;
  }
  copy.pCount = taosArrayDup(pInfo->pCount, NULL);
  if (copy.pCount == NULL) {
    code = terrno;
    goto _exit;
  }
  copy.pFirstKey = taosArrayDup(pInfo->pFirstKey, NULL);
  if (copy.pFirstKey == NULL) {
    code = terrno;
    goto _exit;
  }
  memset(copy.pFirstKey->pData, 0, copy.pFirstKey->size * sizeof(SValue));
  copy.pLastKey = taosArrayDup(pInfo->pLastKey, NULL);
  if (copy.pLastKey == NULL) {
    code = terrno;
    goto _exit;
  }
  memset(copy.pLastKey->pData, 0, copy.pLastKey->size * sizeof(SValue));
  copy.pFirstTs = taosArrayDup(pInfo->pFirstTs, NULL);
  if (copy.pFirstTs == NULL) {
    code = terrno;
    goto _exit;
  }
  copy.pLastTs = taosArrayDup(pInfo->pLastTs, NULL);
  if (copy.pLastTs == NULL) {
    code = terrno;
    goto _exit;
  }
  copy.pUid = taosArrayDup(pInfo->pUid, NULL);
  if (copy.pUid == NULL) {
    code = terrno;
    goto _exit;
  }
  for (int32_t i = 0; i < taosArrayGetSize(copy.pFirstKey); ++i) {
    SValue first = *(SValue *)taosArrayGet(pInfo->pFirstKey, i);
    code = tValueDupPayload(&first);
    if (code != TSDB_CODE_SUCCESS) goto _exit;
    *(SValue *)taosArrayGet(copy.pFirstKey, i) = first;
    if (IS_VAR_DATA_TYPE(first.type) || first.type == TSDB_DATA_TYPE_DECIMAL) {
      copy.keyPayloadBytes += first.nData;
    }
    SValue last = *(SValue *)taosArrayGet(pInfo->pLastKey, i);
    code = tValueDupPayload(&last);
    if (code != TSDB_CODE_SUCCESS) goto _exit;
    *(SValue *)taosArrayGet(copy.pLastKey, i) = last;
    if (IS_VAR_DATA_TYPE(last.type) || last.type == TSDB_DATA_TYPE_DECIMAL) {
      copy.keyPayloadBytes += last.nData;
    }
  }
  clearSttTableRowsInfo(pDst);
  *pDst = copy;
  return TSDB_CODE_SUCCESS;
_exit:
  clearSttTableRowsInfo(&copy);
  return code;
}

// Recoverable "not a fresh match for the current fileset layout" case: an
// out-of-range level/file index means the cached statis snapshot was taken
// for a different fileset layout than the one being queried now (e.g. a
// concurrent STT merge changed the level/file count after this value was
// cached). The caller must treat this as a cache miss and reload the
// statistics from disk -- NOT as a fatal/programming error -- otherwise a
// stream reader hitting a stale cache entry would abort with INVALID_PARA
// and get its whole stream stopped by mnode.
int32_t getSttTableRowsInfo(SSttStatisCacheValue *pValue, int32_t numOfPKs, int32_t levelIdx, int32_t fileIdx,
                            SSttTableRowsInfo *pRowInfo) {
  if (levelIdx >= taosArrayGetSize(pValue->pLevel)) {
    return TSDB_CODE_NOT_FOUND;
  }

  SArray *pRowsInfoArr = *(SArray **)taosArrayGet(pValue->pLevel, levelIdx);
  if (pRowsInfoArr == NULL) {
    return TSDB_CODE_NOT_FOUND;
  }

  if (fileIdx >= taosArrayGetSize(pRowsInfoArr)) {
    return TSDB_CODE_NOT_FOUND;
  }

  void* p = (SSttTableRowsInfo *)taosArrayGet(pRowsInfoArr, fileIdx);
  if (p == NULL) {
    return TSDB_CODE_NOT_FOUND;
  }

  return sttRowInfoDeepCopy(pRowInfo, p, numOfPKs);
}

static size_t getSttArrayBytes(const SArray *array) {
  return array == NULL ? 0 : sizeof(*array) + (size_t)array->capacity * array->elemSize;
}

static size_t getCacheValueSize(const SSttStatisCacheValue *pValue) {
  size_t size = sizeof(*pValue) + getSttArrayBytes(pValue->pFileCntPerLvl) + getSttArrayBytes(pValue->pLevel);
  for (size_t level = 0; level < taosArrayGetSize(pValue->pLevel); ++level) {
    const SArray *rows = taosArrayGetP(pValue->pLevel, level);
    size += getSttArrayBytes(rows);
    for (size_t file = 0; file < taosArrayGetSize(rows); ++file) {
      const SSttTableRowsInfo *info = taosArrayGet(rows, file);
      size += getSttArrayBytes(info->pUid) + getSttArrayBytes(info->pFirstTs) + getSttArrayBytes(info->pLastTs) +
              getSttArrayBytes(info->pCount) + getSttArrayBytes(info->pFirstKey) + getSttArrayBytes(info->pLastKey) +
              info->keyPayloadBytes;
    }
  }

  return size;
}
