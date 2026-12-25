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

#include "dataSinkInt.h"
#include "resultBlockBuilder.h"
#include "dataSinkMgt.h"
#include "blockHandoff.h"
#include "executorInt.h"
#include "lz4.h"
#include "planner.h"
#include "tcompression.h"
#include "tdatablock.h"
#include "tglobal.h"
#include "tqueue.h"
#include "ttypes.h"

extern SDataSinkStat gDataSinkStat;

typedef struct SDataDispatchBuf {
  int32_t          useSize;
  int32_t          allocSize;
  int64_t          rows;
  char*            pData;  // encoded payload; in local block exchange mode, the handed-over SSDataBlock*
  SRBSealedBlock*  pSealed; // incremental result block; pData is NULL when this is set
  // Who produced a handed-over block. Filled in local block exchange mode only, where it is the
  // block's only way home: the sink does not know what the consumer does with the block, and the
  // consumer has no way to name the producer except through these ids.
  SLocalBlockOrigin origin;
  bool              hasOrigin;
} SDataDispatchBuf;

typedef struct SDataCacheEntry {
  int32_t rawLen;
  int32_t dataLen;
  int32_t numOfRows;
  int32_t numOfCols;
  int8_t  compressed;
  char    data[];
} SDataCacheEntry;

typedef struct SDataInputNode {
  struct SDataInputNode* next;
  SSDataBlock*           pBlock;
  SLocalBlockOrigin      origin;
  void*                  pTask;  // producer task, the shortest way back into its block pool
  bool                   hasOrigin;
  volatile int64_t       refs;   // columns still to append this block
} SDataInputNode;

/* How many queued blocks one producer's put drains per column before returning to scanning. */
#define RB_COLUMN_BATCH 8
#define RB_SLOT_RING 1024

typedef struct SRBSlot {
  SRBBuilder*       pBuilder;
  /*
   * Handed-off blocks waiting to be published. This must be a FIFO: publishing appends rows to
   * the result block in ring-sequence order, so a block that arrives later has to be published
   * later. A LIFO stack reverses every block that queues up behind a full ring, which corrupts
   * the time order of the sealed block.
   */
  SDataInputNode*   pInputHead;
  SDataInputNode*   pInputTail;
  volatile int32_t  inputLock;       // serializes queue pushes and drains
  SDataInputNode*   ring[RB_SLOT_RING];
  volatile int64_t  tailSeq;         // published blocks
  volatile int64_t  consumedSeq;     // blocks every column has finished
  volatile int64_t  encoding;        // the publishing role
  volatile int64_t  state;           // 0 current/open, 1 closing, 2 idle
  volatile int64_t  producers;       // puts that committed to publish into this slot
  volatile int64_t  builderRows;
  volatile int64_t  builderBytes;
  int64_t*          colCursor;       // per column: next sequence to append
  volatile int64_t* colBusy;
  int32_t           numCols;
  int64_t           targetSeq;
  bool              targetSet;
} SRBSlot;

/* Per-column arrays replaced by a schema change. A producer doing column work without the
 * encoding role may still be inside the old ones, so they are retired instead of freed and
 * released only when the dispatcher is destroyed. */
typedef struct SRBRetiredCols {
  int64_t*          cursor;
  volatile int64_t* busy;
} SRBRetiredCols;

typedef struct SDataDispatchHandle {
  SDataSinkHandle     sink;
  SDataSinkManager*   pManager;
  SDataBlockDescNode* pSchema;
  SDataSinkNode*      pSinkNode;
  STaosQueue*         pDataBlocks;
  SDataDispatchBuf    nextOutput;
  int32_t             outPutColCounts;
  int32_t             status;
  bool                queryEnd;
  uint64_t            useconds;
  uint64_t            cachedSize;
  int64_t             queuedRows;
  uint64_t            flags;
  void*               pCompressBuf;
  int32_t             bufSize;
  bool                dynamicSchema;
  bool                localBlockExchange;

  /*
   * Incremental result block: each put appends its rows to the builder's per-column streams and a
   * fetch seals whatever has been appended so far. The builder is touched only while holding
   * `mutex`, so puts and fetches are serialized exactly like the queue paths they share.
   */
  int32_t             mergeBytes;
  volatile int32_t    fetchWindow;    /* client-declared in-flight fetch depth; >1 selects the per-producer encode */
  SArray*             pParaBuilders;  /* SParaBuilder*, one per producer, parallel-fetch mode only */
  void*               pParaSlots[1024];  /* lock-free paraId -> SParaBuilder; one owner per slot */
  volatile int64_t    paraBuilderBytes; /* bytes sitting in the per-producer builders (status/backpressure) */
  SRBSlot             slots[2];       /* A/B: one closing for a fetch, one current */
  SArray*             colRetired;     /* per-column array pairs replaced by schema changes */
  volatile int32_t    currentSlot;
  SRBBuilder*         pBuilder;       /* fallback builder for borrowed (non handed-off) puts */
  volatile void*      pInputHead;      /* lock-free stack of handed-off input blocks */
  volatile int64_t    encoding;        /* one thread owns the builder at a time */
  volatile int64_t    sealRole;        /* one thread closes result slots at a time */
  volatile int64_t    sealRequested;   /* a fetch wants the current result block closed */
  volatile int64_t    builderRows;     /* snapshots so status never reads the builder */
  volatile int64_t    builderBytes;
  volatile int32_t    producerParaId;  /* first producer seen by the handoff path */
  volatile int32_t    multiProducer;   /* more than one producer feeds this sink */
  volatile int64_t    handoffOwner; /* thread that read nextOutput in getDataLength */
  volatile int32_t    errCode;      /* latched failure: every later fetch fails instead of returning EOF */
  TdThreadMutex       mutex;
} SDataDispatchHandle;

static void latchDispatcherError(SDataDispatchHandle* d, int32_t code) {
  if (d == NULL || TSDB_CODE_SUCCESS == code) {
    return;
  }
  int32_t expected = TSDB_CODE_SUCCESS;
  (void)atomic_val_compare_exchange_32(&d->errCode, expected, code);
}

static void dsDispatcherDumpState(SDataSinkHandle* pHandle) {
  if (pHandle == NULL) {
    return;
  }
  SDataDispatchHandle* pDispatcher = (SDataDispatchHandle*)pHandle;
  (void)taosThreadMutexLock(&pDispatcher->mutex);
  int32_t queuedBlocks = pDispatcher->pDataBlocks == NULL ? -1 : (int32_t)taosQueueItemSize(pDispatcher->pDataBlocks);
  qDebug("dispatcher state dump, sink:%p, status:%d, queryEnd:%d, queuedBlocks:%d, queuedRows:%" PRId64
        ", cachedSize:%" PRIu64 ", localBlock:%d, hasNextOutput:%d",
        pDispatcher, pDispatcher->status, (int32_t)pDispatcher->queryEnd, queuedBlocks, pDispatcher->queuedRows,
        pDispatcher->cachedSize, (int32_t)pDispatcher->localBlockExchange,
        (int32_t)(pDispatcher->nextOutput.pData != NULL));
  (void)taosThreadMutexUnlock(&pDispatcher->mutex);
}

static int32_t inputSafetyCheck(SDataDispatchHandle* pHandle, const SInputData* pInput)  {
  if(tsSafetyCheckLevel == TSDB_SAFETY_CHECK_LEVELL_NEVER) {
    return TSDB_CODE_SUCCESS;
  }
  if (pInput == NULL || pInput->pData == NULL || pInput->pData->info.rows <= 0) {
    qError("invalid input data");
    return TSDB_CODE_QRY_INVALID_INPUT;
  }
  SDataBlockDescNode* pSchema = pHandle->pSchema;
  if (pSchema == NULL) {
    qError("invalid schema");
    return TSDB_CODE_QRY_INVALID_INPUT;
  }
  // For DECIMAL types, the schema totalRowSize uses packed bytes (encoding precision/scale),
  // but the data block info.rowSize uses actual bytes (16/8). Compute adjusted totalRowSize.
  int32_t adjustedTotalRowSize = pSchema->totalRowSize;
  SNode*  pTmpNode;
  FOREACH(pTmpNode, pSchema->pSlots) {
    SSlotDescNode* pTmpSlot = (SSlotDescNode*)pTmpNode;
    if (pTmpSlot->output && IS_DECIMAL_TYPE(pTmpSlot->dataType.type)) {
      adjustedTotalRowSize -= pTmpSlot->dataType.bytes;
      adjustedTotalRowSize += tDataTypes[pTmpSlot->dataType.type].bytes;
    }
  }
  if (adjustedTotalRowSize != pInput->pData->info.rowSize) {
    qError("invalid schema, totalRowSize:%d (adjusted:%d), rowSize:%d",
           pSchema->totalRowSize, adjustedTotalRowSize, pInput->pData->info.rowSize);
    return TSDB_CODE_QRY_INVALID_INPUT;
  }

  if (pHandle->outPutColCounts > taosArrayGetSize(pInput->pData->pDataBlock)) {
    qError("invalid column number, schema:%d, input:%zu", pHandle->outPutColCounts, taosArrayGetSize(pInput->pData->pDataBlock));
    return TSDB_CODE_QRY_INVALID_INPUT;
  }

  SNode*  pNode;
  int32_t colNum = 0;
  FOREACH(pNode, pHandle->pSchema->pSlots) {
    SSlotDescNode* pSlotDesc = (SSlotDescNode*)pNode;
    if (pSlotDesc->output) {
      SColumnInfoData* pColInfoData = taosArrayGet(pInput->pData->pDataBlock, colNum);
      if (pColInfoData == NULL) {
        return -1;
      }
      if (pColInfoData->info.bytes < 0) {
        qError("invalid column bytes, schema:%d, input:%d", pSlotDesc->dataType.bytes, pColInfoData->info.bytes);
        return TSDB_CODE_TSC_INTERNAL_ERROR;
      }
      if (!IS_VAR_DATA_TYPE(pColInfoData->info.type) &&
          TYPE_BYTES[pColInfoData->info.type] != pColInfoData->info.bytes) {
        qError("invalid column bytes, schema:%d, input:%d", TYPE_BYTES[pColInfoData->info.type],
               pColInfoData->info.bytes);
        return TSDB_CODE_TSC_INTERNAL_ERROR;
      }
      if (pColInfoData->info.type != pSlotDesc->dataType.type) {
        qError("invalid column type, colNum:%d slotId:%d, schema:%d/%d, input:%d/%d, colId:%d, blockId:%" PRId64 ", totalCols:%zu",
               colNum, pSlotDesc->slotId, pSlotDesc->dataType.type, pSlotDesc->dataType.bytes,
               pColInfoData->info.type, pColInfoData->info.bytes, pColInfoData->info.colId,
               pInput->pData->info.id.blockId, taosArrayGetSize(pInput->pData->pDataBlock));
        for (int32_t di = 0; di < (int32_t)taosArrayGetSize(pInput->pData->pDataBlock); di++) {
          SColumnInfoData* pDbg = taosArrayGet(pInput->pData->pDataBlock, di);
          if (pDbg) qError("  col[%d]: type=%d bytes=%d colId=%d", di, pDbg->info.type, pDbg->info.bytes, pDbg->info.colId);
        }
        return TSDB_CODE_QRY_INVALID_INPUT;
      }
      if (pColInfoData->info.bytes != pSlotDesc->dataType.bytes) {
        // For DECIMAL types, slot desc has packed bytes but column has actual bytes
        if (!IS_DECIMAL_TYPE(pColInfoData->info.type) ||
            pColInfoData->info.bytes != tDataTypes[pColInfoData->info.type].bytes) {
          qError("invalid column bytes, schema:%d, input:%d", pSlotDesc->dataType.bytes, pColInfoData->info.bytes);
          return TSDB_CODE_QRY_INVALID_INPUT;
        }
      }

      if (IS_INVALID_TYPE(pColInfoData->info.type)) {
        qError("invalid column type, type:%d", pColInfoData->info.type);
        return TSDB_CODE_TSC_INTERNAL_ERROR;
      }
      ++colNum;
    }
  }


  return TSDB_CODE_SUCCESS;
}

static int32_t inputSafetyCheckForDynamicSchema(const SInputData* pInput)  {
  if(tsSafetyCheckLevel == TSDB_SAFETY_CHECK_LEVELL_NEVER) {
    return TSDB_CODE_SUCCESS;
  }
  if (pInput == NULL || pInput->pData == NULL || pInput->pData->info.rows <= 0) {
    qError("invalid input data");
    return TSDB_CODE_QRY_INVALID_INPUT;
  }

  for (int32_t colNum = 0; colNum < taosArrayGetSize(pInput->pData->pDataBlock); colNum++) {
    SColumnInfoData* pColInfoData = taosArrayGet(pInput->pData->pDataBlock, colNum);
    if (pColInfoData == NULL) {
      return -1;
    }
    if (pColInfoData->info.bytes < 0) {
      qError("invalid column bytes, input:%d", pColInfoData->info.bytes);
      return TSDB_CODE_TSC_INTERNAL_ERROR;
    }
    if (!IS_VAR_DATA_TYPE(pColInfoData->info.type) &&
        TYPE_BYTES[pColInfoData->info.type] != pColInfoData->info.bytes) {
      qError("invalid column bytes, schema:%d, input:%d", TYPE_BYTES[pColInfoData->info.type],
             pColInfoData->info.bytes);
      return TSDB_CODE_TSC_INTERNAL_ERROR;
    }

    if (IS_INVALID_TYPE(pColInfoData->info.type)) {
      qError("invalid column type, type:%d", pColInfoData->info.type);
      return TSDB_CODE_TSC_INTERNAL_ERROR;
    }
  }

  return TSDB_CODE_SUCCESS;
}

// clang-format off
// data format:
// +----------------+------------------+--------------+--------------+------------------+--------------------------------------------+------------------------------------+-------------+-----------+-------------+-----------+
// |SDataCacheEntry |  version         | total length | numOfRows    |     group id     | col1_schema | col2_schema | col3_schema... | column#1 length, column#2 length...| col1 bitmap | col1 data | col2 bitmap | col2 data |
// |                |  sizeof(int32_t) |sizeof(int32) | sizeof(int32)| sizeof(uint64_t) | (sizeof(int8_t)+sizeof(int32_t))*numOfCols | sizeof(int32_t) * numOfCols        | actual size |           |                         |
// +----------------+------------------+--------------+--------------+------------------+--------------------------------------------+------------------------------------+-------------+-----------+-------------+-----------+
// The length of bitmap is decided by number of rows of this data block, and the length of each column data is
// recorded in the first segment, next to the struct header
// clang-format on
static int32_t toDataCacheEntry(SDataDispatchHandle* pHandle, const SInputData* pInput, SDataDispatchBuf* pBuf) {
  int32_t numOfCols = 0;
  SNode*  pNode;
  int32_t code = TSDB_CODE_SUCCESS;

  if (pHandle->dynamicSchema) {
    code = inputSafetyCheckForDynamicSchema(pInput);
    if (code) {
      qError("failed to check input data for dynamic schema, code:%d", code);
      return code;
    }
    numOfCols = taosArrayGetSize(pInput->pData->pDataBlock);
  } else {
    code = inputSafetyCheck(pHandle, pInput);
    if (code) {
      qError("failed to check input data, code:%d", code);
      return code;
    }

    FOREACH(pNode, pHandle->pSchema->pSlots) {
      SSlotDescNode* pSlotDesc = (SSlotDescNode*)pNode;
      if (pSlotDesc->output) {
        ++numOfCols;
      }
    }
  }

  SDataCacheEntry* pEntry = (SDataCacheEntry*)pBuf->pData;
  pEntry->compressed = 0;
  pEntry->numOfRows = pInput->pData->info.rows;
  pEntry->numOfCols = numOfCols;
  pEntry->dataLen = 0;
  pEntry->rawLen = 0;

  pBuf->useSize = sizeof(SDataCacheEntry);

  {
    size_t dataBufSize = pBuf->allocSize - sizeof(SDataCacheEntry);
    // allocate additional 8 bytes to avoid invalid write if compress failed to reduce the size
    size_t dataEncodeBufSize = dataBufSize + 8;
    if ((pBuf->allocSize > tsCompressMsgSize) && (tsCompressMsgSize > 0) && pHandle->pManager->cfg.compress) {
      if (pHandle->pCompressBuf == NULL) {
        pHandle->pCompressBuf = taosMemoryMalloc(dataEncodeBufSize);
        if (NULL == pHandle->pCompressBuf) {
          QRY_RET(terrno);
        }
        pHandle->bufSize = dataEncodeBufSize;
      } else {
        if (pHandle->bufSize < dataEncodeBufSize) {
          pHandle->bufSize = dataEncodeBufSize;
          void* p = taosMemoryRealloc(pHandle->pCompressBuf, pHandle->bufSize);
          if (p != NULL) {
            pHandle->pCompressBuf = p;
          } else {
            qError("failed to prepare compress buf:%d, code: %x", pHandle->bufSize, terrno);
            return terrno;
          }
        }
      }

      int32_t dataLen = blockEncode(pInput->pData, pHandle->pCompressBuf, dataEncodeBufSize, numOfCols);
      if(dataLen < 0) {
        qError("failed to encode data block, code: %d", dataLen);
        return terrno;
      }
      int32_t len =
          tsCompressString(pHandle->pCompressBuf, dataLen, 1, pEntry->data, dataBufSize, ONE_STAGE_COMP, NULL, 0);
      if (len < dataLen) {
        pEntry->compressed = 1;
        pEntry->dataLen = len;
        pEntry->rawLen = dataLen;
      } else {  // no need to compress data
        pEntry->compressed = 0;
        pEntry->dataLen = dataLen;
        pEntry->rawLen = dataLen;
        TAOS_MEMCPY(pEntry->data, pHandle->pCompressBuf, dataLen);
      }
    } else {
      pEntry->dataLen =
          pHandle->dynamicSchema
              ? blockEncodeInternal(pInput->pData, pEntry->data, dataBufSize, numOfCols)
              : blockEncode(pInput->pData, pEntry->data, dataBufSize, numOfCols);
      if(pEntry->dataLen < 0) {
        qError("failed to encode data block, code: %d", pEntry->dataLen);
        return terrno;
      }
      pEntry->rawLen = pEntry->dataLen;
    }
  }

  pBuf->useSize += pEntry->dataLen;

  (void)atomic_add_fetch_64(&pHandle->cachedSize, pEntry->dataLen);
  (void)atomic_add_fetch_64(&gDataSinkStat.cachedSize, pEntry->dataLen);

  return TSDB_CODE_SUCCESS;
}

static int32_t allocBuf(SDataDispatchHandle* pDispatcher, const SInputData* pInput, SDataDispatchBuf* pBuf) {
  /*
    uint32_t capacity = pDispatcher->pManager->cfg.maxDataBlockNumPerQuery;
    if (taosQueueItemSize(pDispatcher->pDataBlocks) > capacity) {
      qError("SinkNode queue is full, no capacity, max:%d, current:%d, no capacity", capacity,
             taosQueueItemSize(pDispatcher->pDataBlocks));
      return false;
    }
  */

  int32_t dataEncodeSize = pDispatcher->dynamicSchema ? blockGetInternalEncodeSize(pInput->pData)
                                                      : blockGetEncodeSize(pInput->pData);
  if (dataEncodeSize <= 0) {
    qError("invalid data encode size:%d in data dispatcher", dataEncodeSize);
    return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  }

  size_t dataBufSize = dataEncodeSize;
  size_t totalEncodeSize = sizeof(SDataCacheEntry) + dataBufSize;
  if ((totalEncodeSize > tsCompressMsgSize) && (tsCompressMsgSize > 0) && pDispatcher->pManager->cfg.compress) {
    int32_t compressBound = LZ4_compressBound(dataEncodeSize);
    if (compressBound <= 0) {
      qError("failed to get lz4 compress bound, data encode size:%d", dataEncodeSize);
      return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
    }
    dataBufSize = TMAX(dataBufSize, (size_t)compressBound + 1);
    totalEncodeSize = sizeof(SDataCacheEntry) + dataBufSize;
  }

  if (totalEncodeSize > INT32_MAX) {
    qError("data dispatcher buffer too large, dataEncodeSize:%d, dataBufSize:%zu, total:%zu", dataEncodeSize,
           dataBufSize, totalEncodeSize);
    return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  }

  pBuf->allocSize = (int32_t)totalEncodeSize;

  pBuf->pData = taosMemoryMalloc(pBuf->allocSize);
  if (pBuf->pData == NULL) {
    qError("SinkNode failed to malloc memory, size:%d, code:%x", pBuf->allocSize, terrno);
    return terrno;
  }

  return TSDB_CODE_SUCCESS;
}

/*
 * Encode one block into a fresh queue item and publish it. The encoded payload is the same shape a
 * non-merging put produces, so the fetch side and the response builder do not change.
 */
static int32_t encodeBlockToQueue(SDataDispatchHandle* pDispatcher, const SInputData* pInput) {
  SDataDispatchBuf* pBuf = NULL;

  int32_t code = taosAllocateQitem(sizeof(SDataDispatchBuf), DEF_QITEM, 0, (void**)&pBuf);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }
  pBuf->pSealed = NULL;

  code = allocBuf(pDispatcher, pInput, pBuf);
  if (code != TSDB_CODE_SUCCESS) {
    taosFreeQitem(pBuf);
    return code;
  }

  code = toDataCacheEntry(pDispatcher, pInput, pBuf);
  if (code != TSDB_CODE_SUCCESS) {
    taosMemoryFreeClear(pBuf->pData);
    taosFreeQitem(pBuf);
    return code;
  }

  code = taosWriteQitem(pDispatcher->pDataBlocks, pBuf);
  if (code != TSDB_CODE_SUCCESS) {
    taosMemoryFreeClear(pBuf->pData);
    taosFreeQitem(pBuf);
    return code;
  }

  return TSDB_CODE_SUCCESS;
}

static int32_t sealResultBlock(SDataDispatchHandle* pDispatcher) {
  if (pDispatcher->pBuilder == NULL) {
    return TSDB_CODE_SUCCESS;
  }
  if (rbRows(pDispatcher->pBuilder) <= 0) {
    rbDestroy(pDispatcher->pBuilder);
    pDispatcher->pBuilder = NULL;
    return TSDB_CODE_SUCCESS;
  }

  SRBSealedBlock* pSealed = NULL;
  int32_t         code = rbSeal(pDispatcher->pBuilder, &pSealed);
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed to seal result block, dispatcher:%p, code:%s", __func__, pDispatcher, tstrerror(code));
    latchDispatcherError(pDispatcher, code);
    return code;
  }
  pDispatcher->pBuilder = NULL;  // consumed by pSealed

  SDataDispatchBuf* pBuf = NULL;
  code = taosAllocateQitem(sizeof(SDataDispatchBuf), DEF_QITEM, 0, (void**)&pBuf);
  if (code != TSDB_CODE_SUCCESS) {
    rbSealedDestroy(pSealed);
    latchDispatcherError(pDispatcher, code);
    return code;
  }
  memset(pBuf, 0, sizeof(SDataDispatchBuf));
  pBuf->pSealed = pSealed;
  pBuf->pData = NULL;
  pBuf->useSize = pSealed->totalLen;
  pBuf->rows = pSealed->numOfRows;

  code = taosWriteQitem(pDispatcher->pDataBlocks, pBuf);
  if (code != TSDB_CODE_SUCCESS) {
    rbSealedDestroy(pSealed);
    taosFreeQitem(pBuf);
    latchDispatcherError(pDispatcher, code);
    return code;
  }

  (void)atomic_add_fetch_64(&pDispatcher->cachedSize, pSealed->totalLen);
  (void)atomic_add_fetch_64(&gDataSinkStat.cachedSize, pSealed->totalLen);
  (void)atomic_add_fetch_64(&pDispatcher->queuedRows, pSealed->numOfRows);
  return TSDB_CODE_SUCCESS;
}

static void updateBuilderSnapshot(SDataDispatchHandle* pDispatcher) {
  int64_t rows = pDispatcher->pBuilder != NULL ? rbRows(pDispatcher->pBuilder) : 0;
  int64_t bytes = pDispatcher->pBuilder != NULL ? rbEstBytes(pDispatcher->pBuilder) : 0;
  (void)atomic_store_64(&pDispatcher->builderRows, rows);
  (void)atomic_store_64(&pDispatcher->builderBytes, bytes);
}

static int32_t appendBlockUnlocked(SDataDispatchHandle* pDispatcher, const SSDataBlock* pBlock) {
  int32_t code = TSDB_CODE_SUCCESS;

  if (pDispatcher->pBuilder != NULL && !rbBlockCompatible(pDispatcher->pBuilder, pBlock)) {
    code = sealResultBlock(pDispatcher);
    if (code != TSDB_CODE_SUCCESS) {
      return code;
    }
  }
  if (pDispatcher->pBuilder == NULL) {
    code = rbCreateWithCols(pBlock, pDispatcher->dynamicSchema,
                            pDispatcher->dynamicSchema ? 0 : pDispatcher->outPutColCounts,
                            &pDispatcher->pBuilder);
    if (code != TSDB_CODE_SUCCESS) {
      return code;
    }
  }

  code = rbAppend(pDispatcher->pBuilder, pBlock);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }
  updateBuilderSnapshot(pDispatcher);

  if (atomic_load_64(&pDispatcher->builderBytes) >= pDispatcher->mergeBytes) {
    code = sealResultBlock(pDispatcher);
    updateBuilderSnapshot(pDispatcher);
  }
  return code;
}

/* Seal the borrowed-block fallback builder. Handed-off puts use the slot seal instead. */
static int32_t requestSeal(SDataDispatchHandle* pDispatcher) {
  if (pDispatcher->mergeBytes <= 0) {
    return TSDB_CODE_SUCCESS;
  }
  if (atomic_load_64(&pDispatcher->builderRows) <= 0) {
    return TSDB_CODE_SUCCESS;
  }

  (void)atomic_store_64(&pDispatcher->sealRequested, 1);
  for (;;) {
    if (atomic_val_compare_exchange_64(&pDispatcher->encoding, 0, 1) == 0) {
      (void)atomic_store_64(&pDispatcher->sealRequested, 0);
      int32_t code = sealResultBlock(pDispatcher);
      updateBuilderSnapshot(pDispatcher);
      (void)atomic_store_64(&pDispatcher->encoding, 0);
      if (code != TSDB_CODE_SUCCESS) {
        qError("%s failed to seal result block on fetch, dispatcher:%p, code:%s", __func__, pDispatcher,
               tstrerror(code));
      }
      return code;
    }

    if (atomic_load_64(&pDispatcher->sealRequested) == 0) {
      return TSDB_CODE_SUCCESS;  // the encoder closed the block for us
    }
    sched_yield();
  }
}

static int32_t appendResultBlock(SDataDispatchHandle* pDispatcher, const SInputData* pInput) {
  for (;;) {
    if (atomic_val_compare_exchange_64(&pDispatcher->encoding, 0, 1) == 0) {
      break;
    }
    sched_yield();
  }
  int32_t code = appendBlockUnlocked(pDispatcher, pInput->pData);
  if (atomic_load_64(&pDispatcher->sealRequested) != 0) {
    int32_t sealCode = sealResultBlock(pDispatcher);
    if (sealCode != TSDB_CODE_SUCCESS) {
      code = sealCode;
    }
    updateBuilderSnapshot(pDispatcher);
    (void)atomic_store_64(&pDispatcher->sealRequested, 0);
  }
  (void)atomic_store_64(&pDispatcher->encoding, 0);
  return code;
}

static void rbsInputLock(SRBSlot* s) {
  while (atomic_val_compare_exchange_32((int32_t volatile*)&s->inputLock, 0, 1) != 0) {
    sched_yield();
  }
}

static void rbsInputUnlock(SRBSlot* s) { (void)atomic_store_32((int32_t volatile*)&s->inputLock, 0); }

/* Append the chain to the tail of the slot's FIFO queue. */
static void rbsPushList(SRBSlot* s, SDataInputNode* list) {
  if (list == NULL) return;
  SDataInputNode* last = list;
  while (last->next != NULL) last = last->next;
  rbsInputLock(s);
  last->next = NULL;
  if (s->pInputTail == NULL) {
    s->pInputHead = list;
  } else {
    s->pInputTail->next = list;
  }
  s->pInputTail = last;
  rbsInputUnlock(s);
}

/* Put a chain back at the head of the queue. Only the single publisher uses this: the chain it
 * could not publish is older than anything a producer appended while it held the queue, so it
 * must stay ahead of those blocks. */
static void rbsPushFront(SRBSlot* s, SDataInputNode* list) {
  if (list == NULL) return;
  SDataInputNode* last = list;
  while (last->next != NULL) last = last->next;
  rbsInputLock(s);
  last->next = s->pInputHead;
  s->pInputHead = list;
  if (s->pInputTail == NULL) {
    s->pInputTail = last;
  }
  rbsInputUnlock(s);
}

/* Detach every queued block, oldest first. */
static SDataInputNode* rbsPopList(SRBSlot* s) {
  rbsInputLock(s);
  SDataInputNode* list = s->pInputHead;
  s->pInputHead = NULL;
  s->pInputTail = NULL;
  rbsInputUnlock(s);
  return list;
}

static void rbsReturnNode(SDataInputNode* node) {
  /*
   * A producer task can finish and be destroyed while its blocks are still queued here -- that is
   * normal for a parallel plan, where one para retires long before the query ends. Its task handle
   * is a raw pointer, so returning through it would write into whatever memory has since been
   * reused (in one observed case the freed task context became this very result block's chunk).
   * The ids the block carries are resolved through the qworker's live-task table under the latch
   * that also guards teardown, and report "not found" once the producer is gone, in which case the
   * block is released. They are therefore the only safe way back whenever they are present; the
   * raw handle is kept for producers that carry no ids at all.
   */
  if (node->hasOrigin) {
    qReturnHandoffBlockByIds(&node->origin, node->pBlock);
  } else if (node->pTask != NULL) {
    qReturnHandoffBlock(node->pTask, node->pBlock);
  } else {
    qReturnHandoffBlockByIds(NULL, node->pBlock);
  }
  taosMemoryFree(node);
}

static int32_t rbsOpen(SDataDispatchHandle* d, SRBSlot* s, const SSDataBlock* first) {
  int32_t code = rbCreateWithCols(first, d->dynamicSchema, d->dynamicSchema ? 0 : d->outPutColCounts,
                                  &s->pBuilder);
  if (code != TSDB_CODE_SUCCESS) return code;
  int32_t numCols = (int32_t)taosArrayGetSize(first->pDataBlock);
  /* The builder serializes only the plan's output columns; reserved tail columns of the
   * producing operator's blocks are not part of the result and are not worked. */
  if (!d->dynamicSchema && d->outPutColCounts > 0 && numCols > d->outPutColCounts) {
    numCols = d->outPutColCounts;
  }
  if (s->colCursor != NULL && s->colBusy != NULL && s->numCols == numCols) {
    return TSDB_CODE_SUCCESS;
  }
  /*
   * Other producers read the per-column arrays without the encoding role, so the arrays must be
   * in place before the column count that makes them reachable is published: publish the
   * pointers first, the count last. Arrays a reader may still be using are retired rather than
   * freed; the dispatcher releases them once it is torn down and no producer is left.
   */
  int64_t*          cursor = (int64_t*)taosMemoryCalloc(numCols > 0 ? numCols : 1, sizeof(int64_t));
  volatile int64_t* busy =
      (volatile int64_t*)taosMemoryCalloc(numCols > 0 ? numCols : 1, sizeof(int64_t));
  if (cursor == NULL || busy == NULL) {
    taosMemoryFree(cursor);
    taosMemoryFree((void*)busy);
    return terrno;
  }
  if (s->colCursor != NULL || s->colBusy != NULL) {
    if (d->colRetired == NULL) {
      d->colRetired = taosArrayInit(2, sizeof(SRBRetiredCols));
    }
    SRBRetiredCols old = {.cursor = s->colCursor, .busy = s->colBusy};
    if (d->colRetired != NULL) {
      taosArrayPush(d->colRetired, &old);
    }
  }
  (void)atomic_store_ptr((void*)&s->colCursor, (void*)cursor);
  (void)atomic_store_ptr((void*)&s->colBusy, (void*)busy);
  (void)atomic_store_32((int32_t*)&s->numCols, numCols);
  return TSDB_CODE_SUCCESS;
}

/* Publish handed-off blocks into the slot ring, oldest first. Publishing runs under the slot's
 * encoding role, so only one publisher drains the queue at a time; the FIFO preserves the
 * producers' arrival order across ring-full stalls. */
static void rbsPublish(SDataDispatchHandle* d, SRBSlot* s) {
  for (;;) {
    SDataInputNode* list = rbsPopList(s);
    if (list == NULL) {
      return;
    }
    while (list != NULL) {
      SDataInputNode* node = list;
      list = node->next;
      node->next = NULL;

      if (s->pBuilder == NULL) {
        if (rbsOpen(d, s, node->pBlock) != TSDB_CODE_SUCCESS) {
          rbsReturnNode(node);
          continue;
        }
      }
      if ((s->tailSeq - s->consumedSeq) >= RB_SLOT_RING) {
        node->next = list;
        rbsPushFront(s, node);
        return;
      }
      node->refs = s->numCols > 0 ? s->numCols : 1;
      s->ring[(int32_t)(s->tailSeq % RB_SLOT_RING)] = node;
      s->tailSeq++;
      (void)atomic_add_fetch_64(&s->builderRows, node->pBlock->info.rows);
      (void)atomic_add_fetch_64(&s->builderBytes, blockGetEncodeSize(node->pBlock));
    }
  }
}

static int32_t rbsWorkColumn(SDataDispatchHandle* d, SRBSlot* s, int32_t col, int64_t limit, int32_t maxBlocks) {
  int32_t progress = 0;
  while (s->colCursor[col] < limit && progress < maxBlocks) {
    int32_t         idx = (int32_t)(s->colCursor[col] % RB_SLOT_RING);
    SDataInputNode* node = s->ring[idx];
    if (node == NULL) {
      return progress;
    }

    int32_t code = rbAppendOneColumn(s->pBuilder, col, node->pBlock);
    if (code != TSDB_CODE_SUCCESS) {
      qError("%s append column failed, col:%d, code:%s", __func__, col, tstrerror(code));
    }
    s->colCursor[col]++;
    progress++;
    if (atomic_sub_fetch_64(&node->refs, 1) == 0) {
      s->ring[idx] = NULL;
      (void)atomic_add_fetch_64(&s->consumedSeq, 1);
      rbsReturnNode(node);
    }
  }
  return progress;
}

/* Let the calling thread work a free column, skip busy ones and try them again. Returns the number
 * of blocks appended to columns.
 *
 * A producer calls this once per put and must not be held up by the columns it does not work: the
 * seal and the other producers own the rest of the queue, and busy-waiting here only takes the
 * producer away from scanning. The seal, which must see every column reach its target, waits. */
static int32_t rbsWorkColumnsEx(SDataDispatchHandle* d, SRBSlot* s, bool useTarget, bool wait) {
  /* The arrays are published before the count, but a reader that raced a re-open may still see an
   * old count against the new arrays: skip the pass, someone else will do the work. */
  if (s->pBuilder == NULL || s->numCols <= 0 || s->colCursor == NULL || s->colBusy == NULL) return 0;
  int32_t progress = 0;
  int32_t maxBlocks = wait ? INT32_MAX : RB_COLUMN_BATCH;
  for (;;) {
    bool    any = false;
    int64_t limit = useTarget ? s->targetSeq : s->tailSeq;
    for (int32_t c = 0; c < s->numCols; ++c) {
      if (s->colCursor[c] >= limit) continue;
      if (atomic_val_compare_exchange_64(&s->colBusy[c], 0, 1) != 0) continue;
      int32_t n = rbsWorkColumn(d, s, c, limit, maxBlocks);
      (void)atomic_store_64(&s->colBusy[c], 0);
      if (n > 0) {
        any = true;
        progress += n;
      }
    }
    bool done = true;
    for (int32_t c = 0; c < s->numCols; ++c) {
      int64_t lim = useTarget ? s->targetSeq : atomic_load_64(&s->tailSeq);
      if (s->colCursor[c] < lim) {
        done = false;
        break;
      }
    }
    if (done) break;
    if (!wait) break;
    if (!any) {
      bool allBusy = true;
      for (int32_t c = 0; c < s->numCols; ++c) {
        if (atomic_load_64(&s->colBusy[c]) == 0) {
          allBusy = false;
          break;
        }
      }
      if (!allBusy) {
        for (int32_t c = 0; c < s->numCols; ++c) {
          if (s->colCursor[c] < limit && atomic_load_64(&s->colBusy[c]) == 0) {
            qError("%s column %d has work but no block to append, slot:%p, cursor:%" PRId64 ", limit:%" PRId64,
                   __func__, c, (void*)s, s->colCursor[c], limit);
            break;
          }
        }
      }
      sched_yield();
    }
  }
  return progress;
}

static int32_t rbsWorkColumns(SDataDispatchHandle* d, SRBSlot* s, bool useTarget) {
  return rbsWorkColumnsEx(d, s, useTarget, true);
}

static int32_t rbsEnqueueSealed(SDataDispatchHandle* d, SRBSealedBlock* pSealed) {
  SDataDispatchBuf* pBuf = NULL;
  int32_t           code = taosAllocateQitem(sizeof(SDataDispatchBuf), DEF_QITEM, 0, (void**)&pBuf);
  if (code != TSDB_CODE_SUCCESS) {
    rbSealedDestroy(pSealed);
    return code;
  }
  memset(pBuf, 0, sizeof(SDataDispatchBuf));
  pBuf->pSealed = pSealed;
  pBuf->useSize = pSealed->totalLen;
  pBuf->rows = pSealed->numOfRows;

  code = taosWriteQitem(d->pDataBlocks, pBuf);
  if (code != TSDB_CODE_SUCCESS) {
    rbSealedDestroy(pSealed);
    taosFreeQitem(pBuf);
    return code;
  }
  (void)atomic_add_fetch_64(&d->cachedSize, pSealed->totalLen);
  (void)atomic_add_fetch_64(&gDataSinkStat.cachedSize, pSealed->totalLen);
  (void)atomic_add_fetch_64(&d->queuedRows, pSealed->numOfRows);
  return TSDB_CODE_SUCCESS;
}

/*
 * Parallel-fetch encode: every producer keeps its own result builder, appends its own blocks and
 * seals them itself. The two-slot merged builder below stays for the one-fetch-at-a-time client;
 * with several fetches in flight it funnels all producers through one builder and one sealer, so
 * the encode does not scale with the scan. Here the sealed blocks simply queue up to the client's
 * in-flight depth.
 */
typedef struct SParaBuilder {
  int32_t     paraId;
  SRBBuilder* pBuilder;
  int64_t     rows;
  int64_t     bytes;
} SParaBuilder;

static SParaBuilder* findParaBuilder(SDataDispatchHandle* d, int32_t paraId, bool create) {
  if (paraId < 0 || paraId >= 1024) {
    return NULL;  /* the parallel plan never reaches this; do not grow state under a lock */
  }
  SParaBuilder* found = (SParaBuilder*)atomic_load_ptr(&d->pParaSlots[paraId]);
  if (found == NULL && create) {
    /* One producer owns this id, so only that thread stores here: no contention, no lock. The
     * builder is also linked into the array (under the mutex, once per producer) so destroy can
     * reach every builder without scanning the slot table. */
    SParaBuilder* pb = (SParaBuilder*)taosMemoryCalloc(1, sizeof(SParaBuilder));
    if (pb != NULL) {
      pb->paraId = paraId;
      (void)taosThreadMutexLock(&d->mutex);
      if (d->pParaBuilders == NULL) {
        d->pParaBuilders = taosArrayInit(8, sizeof(SParaBuilder*));
      }
      if (d->pParaBuilders == NULL || taosArrayPush(d->pParaBuilders, &pb) == NULL) {
        taosMemoryFree(pb);
        pb = NULL;
      }
      (void)taosThreadMutexUnlock(&d->mutex);
      if (pb != NULL) {
        atomic_store_ptr(&d->pParaSlots[paraId], pb);
        found = pb;
      }
    }
  }
  return found;
}

static int32_t sealParaBuilder(SDataDispatchHandle* d, SParaBuilder* pb) {
  if (pb->pBuilder == NULL || pb->rows <= 0) {
    return TSDB_CODE_SUCCESS;
  }
  SRBSealedBlock* pSealed = NULL;
  int32_t         code = rbSealWithRows(pb->pBuilder, pb->rows, &pSealed);
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed to seal result block, dispatcher:%p, paraId:%d, code:%s", __func__, d, pb->paraId,
           tstrerror(code));
    latchDispatcherError(d, code);
    rbDestroy(pb->pBuilder);
    pb->pBuilder = NULL;
    pb->rows = 0;
    pb->bytes = 0;
    return code;
  }
  pb->pBuilder = NULL;  /* the sealed block took the column streams with it */
  int64_t sealedRows = pb->rows;
  pb->rows = 0;
  pb->bytes = 0;
  int32_t enqCode = rbsEnqueueSealed(d, pSealed);
  if (getenv("TSDB_FETCH_LAT") != NULL && pSealed != NULL) {
    qDebug("SEL ts=%" PRId64 " rows=%" PRId64 " queued=%d", (int64_t)taosGetTimestampUs(), sealedRows,
          (int32_t)taosQueueItemSize(d->pDataBlocks));
  }
  if (enqCode != TSDB_CODE_SUCCESS) {
    latchDispatcherError(d, enqCode);
  }
  return enqCode;
}

static int32_t sealAllParaBuilders(SDataDispatchHandle* d) {
  int32_t firstCode = TSDB_CODE_SUCCESS;
  (void)taosThreadMutexLock(&d->mutex);
  int32_t num = d->pParaBuilders == NULL ? 0 : (int32_t)taosArrayGetSize(d->pParaBuilders);
  for (int32_t i = 0; i < num; ++i) {
    SParaBuilder* pb = (SParaBuilder*)taosArrayGetP(d->pParaBuilders, i);
    if (pb != NULL && pb->pBuilder != NULL && pb->rows > 0) {
      int64_t sealedBytes = pb->bytes;
      int32_t code = sealParaBuilder(d, pb);
      (void)atomic_sub_fetch_64(&d->paraBuilderBytes, sealedBytes);
      if (code != TSDB_CODE_SUCCESS) {
        if (TSDB_CODE_SUCCESS == firstCode) {
          firstCode = code;
        }
        qError("%s failed to flush a result block at the end of the stream, dispatcher:%p, paraId:%d, code:%s",
               __func__, d, pb->paraId, tstrerror(code));
      }
    }
  }
  (void)taosThreadMutexUnlock(&d->mutex);
  if (TSDB_CODE_SUCCESS != firstCode) {
    latchDispatcherError(d, firstCode);
  }
  return firstCode;
}

static int32_t putParallel(SDataDispatchHandle* d, const SInputData* pInput, bool* pContinue) {
  SSDataBlock*  pBlock = (SSDataBlock*)pInput->pData;
  int32_t       paraId = pInput->pOrigin != NULL ? pInput->pOrigin->paraId : -1;
  SParaBuilder* pb = findParaBuilder(d, paraId, true);
  if (pb == NULL) {
    *pContinue = false;
    return terrno;
  }

  int32_t code = TSDB_CODE_SUCCESS;
  if (pb->pBuilder != NULL && !rbBlockCompatible(pb->pBuilder, pBlock)) {
    int64_t sealedBytes = pb->bytes;
    code = sealParaBuilder(d, pb);
    (void)atomic_sub_fetch_64(&d->paraBuilderBytes, sealedBytes);
    if (code != TSDB_CODE_SUCCESS) {
      *pContinue = false;
      return code;
    }
  }
  if (pb->pBuilder == NULL) {
    code = rbCreateWithCols(pBlock, d->dynamicSchema, d->dynamicSchema ? 0 : d->outPutColCounts, &pb->pBuilder);
    if (code != TSDB_CODE_SUCCESS) {
      *pContinue = false;
      return code;
    }
  }
  code = rbAppend(pb->pBuilder, pBlock);
  if (code != TSDB_CODE_SUCCESS) {
    *pContinue = false;
    return code;
  }
  int64_t appended = blockGetEncodeSize(pBlock);
  pb->rows += pBlock->info.rows;
  pb->bytes += appended;
  (void)atomic_add_fetch_64(&d->paraBuilderBytes, appended);

  /* The rows live in this producer's builder now; a handed-off block goes back to its producer. */
  if (pInput->handedOff) {
    if (pInput->pOrigin != NULL) {
      qReturnHandoffBlockByIds(pInput->pOrigin, pBlock);
    } else if (pInput->pTask != NULL) {
      qReturnHandoffBlock(pInput->pTask, pBlock);
    } else {
      qReturnHandoffBlockByIds(NULL, pBlock);
    }
  }

  if (pb->bytes >= d->mergeBytes) {
    int64_t sealedBytes = pb->bytes;
    code = sealParaBuilder(d, pb);
    (void)atomic_sub_fetch_64(&d->paraBuilderBytes, sealedBytes);
    if (code != TSDB_CODE_SUCCESS) {
      *pContinue = false;
      return code;
    }
  }

  /* Two sealed blocks per fetch in flight, the same headroom the serial path keeps in its two
   * slots: one block is being handed to a fetch while the next is already sealed. With only one
   * per fetch the producers stop the moment the queue reaches the window, every producer waits,
   * and they all resume together -- the pipeline then runs in bursts instead of streaming. */
  int32_t queued = (int32_t)taosQueueItemSize(d->pDataBlocks);
  int32_t budget = 2 * atomic_load_32((int32_t*)&d->fetchWindow);
  /* The queue is headroom, not a fetch window: nothing requires its depth to match how many
   * fetches the client keeps in flight. Decoupling lets a shallow client window (less cache and
   * memory-bandwidth contention on the receive side) coexist with a deep queue, so the producers
   * do not stop whenever the consumer is busy verifying a block. */
  const char* qb = getenv("TSDB_SINK_QUEUE_BLOCKS");
  if (qb != NULL) {
    int32_t v = atoi(qb);
    if (v > 0) budget = v;
  }
  *pContinue = queued < budget;
  return TSDB_CODE_SUCCESS;
}

static bool rbsEmpty(SRBSlot* s) {
  return (SDataInputNode*)atomic_load_ptr(&s->pInputHead) == NULL &&
         (SDataInputNode*)atomic_load_ptr(&s->pInputTail) == NULL && atomic_load_64(&s->tailSeq) == 0 &&
         s->pBuilder == NULL;
}

static void rbsResetSlot(SRBSlot* s) {
  /* The seal loop leaves the queue empty; anything still queued here belongs to its producer and
   * is handed back instead of being dropped with the slot. */
  SDataInputNode* stale = rbsPopList(s);
  while (stale != NULL) {
    SDataInputNode* next = stale->next;
    rbsReturnNode(stale);
    stale = next;
  }
  for (int32_t i = 0; i < RB_SLOT_RING; ++i) s->ring[i] = NULL;
  if (s->colCursor != NULL) {
    for (int32_t c = 0; c < s->numCols; ++c) {
      s->colCursor[c] = 0;
      s->colBusy[c] = 0;
    }
  }
  s->tailSeq = 0;
  s->consumedSeq = 0;
  s->targetSeq = 0;
  s->targetSet = false;
  s->builderRows = 0;
  s->builderBytes = 0;
}

/* Close the current slot, complete every published block's columns, seal and queue it. Producers
 * that already committed to this slot are waited for, so nothing they push can miss the seal. */
static int32_t rbsSealCurrentLocked(SDataDispatchHandle* d) {
  int32_t  cur = atomic_load_32((int32_t*)&d->currentSlot) & 1;
  SRBSlot* s = &d->slots[cur];
  if (rbsEmpty(s)) {
    int32_t  o = 1 - cur;
    SRBSlot* os = &d->slots[o];
    if (atomic_load_64(&os->state) != 0 || rbsEmpty(os)) {
      return TSDB_CODE_SUCCESS;
    }
    cur = o;
    s = os;
  }
  int32_t  other = 1 - cur;
  SRBSlot* os = &d->slots[other];

  // Claim the close: concurrent fetches may both see work here, but only one may seal the builder.
  if (atomic_val_compare_exchange_64(&s->state, 0, 1) != 0) {
    return TSDB_CODE_SUCCESS;
  }
  // Re-arm the other slot and hand it to the producers. The seal role guarantees it is idle here
  // (2); the compare-exchange still refuses to reopen a slot that somehow is not.
  (void)atomic_val_compare_exchange_64(&os->state, 2, 0);
  (void)atomic_store_32((int32_t*)&d->currentSlot, other);

  while (atomic_load_64(&s->producers) != 0) {
    sched_yield();
  }
  while (atomic_val_compare_exchange_64(&s->encoding, 0, 1) != 0) {
    sched_yield();
  }

  int32_t code = TSDB_CODE_SUCCESS;
  for (;;) {
    rbsPublish(d, s);
    if (s->pInputHead == NULL) break;
    rbsWorkColumns(d, s, false);
    sched_yield();
  }
  s->targetSeq = s->tailSeq;
  s->targetSet = true;
  int64_t rows = atomic_load_64(&s->builderRows);
  (void)atomic_store_64(&s->encoding, 0);

  rbsWorkColumns(d, s, true);

  if (s->pBuilder != NULL && rows > 0) {
    SRBSealedBlock* pSealed = NULL;
    code = rbSealWithRows(s->pBuilder, rows, &pSealed);
    if (code != TSDB_CODE_SUCCESS) {
      qError("%s seal failed, code:%s", __func__, tstrerror(code));
      rbDestroy(s->pBuilder);
    }
    s->pBuilder = NULL;
    if (code == TSDB_CODE_SUCCESS) {
      code = rbsEnqueueSealed(d, pSealed);
    }
  }
  rbsResetSlot(s);
  (void)atomic_store_64(&s->state, 2);
  return code;
}

/*
 * Only one thread may close result slots at a time. Both the prologue (re-arm the other slot and
 * make it current) and the epilogue (mark this one idle) mutate the pair's state, so a second
 * sealer entering while the first is still building would reopen the slot being sealed and then
 * call rbSealWithRows on the same builder -- the second seal finds its columns already released.
 * A fetch that finds the role taken reports "no data now" and asks again; endPut must wait,
 * because it is the producers' last chance to get their rows sealed before the end marker.
 */
static int32_t rbsSealCurrent(SDataDispatchHandle* d, bool wait) {
  if (atomic_val_compare_exchange_64(&d->sealRole, 0, 1) != 0) {
    if (!wait) {
      return TSDB_CODE_SUCCESS;
    }
    while (atomic_val_compare_exchange_64(&d->sealRole, 0, 1) != 0) {
      sched_yield();
    }
  }
  int32_t code = rbsSealCurrentLocked(d);
  (void)atomic_store_64(&d->sealRole, 0);
  return code;
}

static int32_t rbsPutHandedOff(SDataDispatchHandle* d, const SInputData* pInput, bool* pContinue) {
  SSDataBlock* pBlock = (SSDataBlock*)pInput->pData;
  if (pBlock->info.rows <= 0) {
    // Same rule as every other return here: the ids, when present, are the only identity that
    // survives the producer's teardown.
    if (pInput->pOrigin != NULL) {
      qReturnHandoffBlockByIds(pInput->pOrigin, pBlock);
    } else if (pInput->pTask != NULL) {
      qReturnHandoffBlock(pInput->pTask, pBlock);
    } else {
      qReturnHandoffBlockByIds(NULL, pBlock);
    }
    return TSDB_CODE_SUCCESS;
  }

  SDataInputNode* node = (SDataInputNode*)taosMemoryMalloc(sizeof(SDataInputNode));
  if (node == NULL) {
    return terrno;
  }
  memset(node, 0, sizeof(*node));
  node->pBlock = pBlock;
  node->pTask = pInput->pTask;
  node->hasOrigin = pInput->pOrigin != NULL;
  if (node->hasOrigin) {
    node->origin = *pInput->pOrigin;
  }

  // Commit to the current slot, then check again: a fetch may have closed it in between, in which
  // case back out and use the new current slot. Once committed, the slot's seal waits for us.
  SRBSlot* s = NULL;
  int32_t  cur = 0;
  for (;;) {
    cur = atomic_load_32((int32_t*)&d->currentSlot) & 1;
    s = &d->slots[cur];
    (void)atomic_add_fetch_64(&s->producers, 1);
    if ((atomic_load_32((int32_t*)&d->currentSlot) & 1) == cur && atomic_load_64(&s->state) == 0) {
      break;
    }
    (void)atomic_sub_fetch_64(&s->producers, 1);
  }
  rbsPushList(s, node);
  /* The reference taken above is held until every piece of work this put does on the slot is
   * done. It has to span the publish and the column passes below, not just the push: between
   * dropping it early and taking it again for the column work, the seal could see zero producers,
   * reset the slot, and then race the column pass against the seal, the reset, or a re-open. */

  if (atomic_val_compare_exchange_64(&s->encoding, 0, 1) == 0) {
    rbsPublish(d, s);
    (void)atomic_store_64(&s->encoding, 0);
  }

  // Producers help with the column work when several of them feed this sink: that is when the
  // fetch thread, not the scan, is the bottleneck. A single producer is itself the scan; encoding
  // inline would only take it away from producing, so it leaves the work to the fetch.
  if (pInput->pOrigin != NULL) {
    int32_t paraId = pInput->pOrigin->paraId;
    int32_t first = atomic_load_32((int32_t*)&d->producerParaId);
    if (first == -1) {
      (void)atomic_val_compare_exchange_32((int32_t*)&d->producerParaId, -1, paraId);
    } else if (first != paraId) {
      (void)atomic_store_32((int32_t*)&d->multiProducer, 1);
    }
  } else {
    (void)atomic_store_32((int32_t*)&d->multiProducer, 1);
  }
  if (atomic_load_32((int32_t*)&d->multiProducer) != 0) {
    /* Contribute a slice of column work and go back to scanning; the queue belongs to the slot,
     * not to this put, and other producers plus the seal make progress on the rest. The producer
     * reference taken at commit is still held, so the seal cannot reset this slot under the
     * working thread. */
    rbsWorkColumnsEx(d, s, false, false);
  }

  *pContinue = true;
  // Cache-full backpressure: only a slot that has actually reached the byte budget and is still
  // waiting for its fetch stops the producers. A slot a fetch closed early is not full; its rows
  // are already being sent, and puts keep flowing into the other slot.
  SRBSlot* os = &d->slots[1 - cur];
  if (atomic_load_64(&os->state) == 1 && atomic_load_64(&os->builderBytes) >= d->mergeBytes) {
    *pContinue = false;
  }
  if (atomic_load_64(&s->builderBytes) >= d->mergeBytes) {
    *pContinue = false;
  }
  if (!*pContinue && atomic_load_32((int32_t*)&d->multiProducer) != 0) {
    /* The sink is full, so this producer is about to be paused anyway: finish the slot's column
     * work now, in parallel with the other producers, instead of leaving the whole slot for the
     * fetch thread to copy alone before it can seal. The producer reference taken at commit is
     * still held, so the seal cannot reset the slot while the columns are being worked. */
    rbsWorkColumnsEx(d, s, false, true);
  }
  (void)atomic_sub_fetch_64(&s->producers, 1);
  return TSDB_CODE_SUCCESS;
}

static int32_t getDispatcherStatusLocked(SDataDispatchHandle* pDispatcher) {
  int32_t blockNums = taosQueueItemSize(pDispatcher->pDataBlocks);
  uint64_t cachedSize = atomic_load_64(&pDispatcher->cachedSize);
  if (pDispatcher->localBlockExchange && pDispatcher->nextOutput.pData != NULL) {
    ++blockNums;
  }
  bool pendingRows = false;
  if (pDispatcher->mergeBytes > 0) {
    // Rows still in the builders are part of the buffered result even though they are not a queue
    // entry yet. The writers publish atomic snapshots, so status never touches a builder.
    for (int32_t i = 0; i < 2; ++i) {
      cachedSize += (uint64_t)atomic_load_64(&pDispatcher->slots[i].builderBytes);
      if (atomic_load_64(&pDispatcher->slots[i].builderRows) > 0) pendingRows = true;
    }
    cachedSize += (uint64_t)atomic_load_64(&pDispatcher->builderBytes);
    /* In the parallel fetch mode every producer owns a builder that is part of the pipeline's
     * normal working set, each already bounded by mergeBytes and sealed once full. Counting all
     * of them as buffered result makes the sink report FULL as soon as the pool of producers is
     * merely working, which stops every producer after each block. The depth limit there is the
     * fetch window, enforced by putParallel. */
    if (atomic_load_32((int32_t*)&pDispatcher->fetchWindow) <= 1) {
      cachedSize += (uint64_t)atomic_load_64(&pDispatcher->paraBuilderBytes);
    }
    if (atomic_load_64(&pDispatcher->builderRows) > 0) pendingRows = true;
  }
  if (0 == blockNums && !(pDispatcher->mergeBytes > 0 && pendingRows)) {
    return DS_BUF_EMPTY;
  }

  uint32_t maxDataBlockNum = pDispatcher->pManager->cfg.maxDataBlockNumPerQuery;
  if (pDispatcher->localBlockExchange) {
    uint32_t localBlockMax = pDispatcher->pManager->cfg.maxDataBlockNumPerLocalBlockQuery;
    if (localBlockMax > 0) {
      maxDataBlockNum = localBlockMax;
    }
  }

  bool full = pDispatcher->mergeBytes == 0 && blockNums >= maxDataBlockNum;
  /* In the parallel fetch mode the queue is bounded by 2 x fetchWindow blocks (putParallel), so
   * the result bytes are bounded by that and by the per-producer builders; the query-wide byte
   * cap must not stop the producers below that budget, or the depth above is unreachable. */
  if (pDispatcher->pManager->cfg.maxDataBytesPerQuery > 0 &&
      atomic_load_32((int32_t*)&pDispatcher->fetchWindow) <= 1 &&
      (int64_t)cachedSize >= pDispatcher->pManager->cfg.maxDataBytesPerQuery) {
    full = true;
  }
  if (pDispatcher->localBlockExchange && pDispatcher->pManager->cfg.maxDataRowsPerQuery > 0 &&
      atomic_load_64(&pDispatcher->queuedRows) >= pDispatcher->pManager->cfg.maxDataRowsPerQuery) {
    full = true;
  }

  return full ? DS_BUF_FULL : DS_BUF_LOW;
}

static int32_t updateStatus(SDataDispatchHandle* pDispatcher) {
  /* Every input is an atomic counter or an immutable config value: the status is computed and
   * published without taking the sink mutex, so a producer's put never waits on another's. */
  int32_t status = getDispatcherStatusLocked(pDispatcher);
  atomic_store_32(&pDispatcher->status, status);
  return status;
}

static int32_t getStatus(SDataDispatchHandle* pDispatcher) {
  (void)taosThreadMutexLock(&pDispatcher->mutex);
  int32_t status = pDispatcher->status;
  (void)taosThreadMutexUnlock(&pDispatcher->mutex);
  return status;
}

static int32_t putDataBlock(SDataSinkHandle* pHandle, const SInputData* pInput, bool* pContinue) {
  int32_t              code = 0;
  SDataDispatchHandle* pDispatcher = (SDataDispatchHandle*)pHandle;
  SDataDispatchBuf*    pBuf = NULL;

  int32_t latched = atomic_load_32(&pDispatcher->errCode);
  if (TSDB_CODE_SUCCESS != latched) {
    return latched;
  }

  if (pDispatcher->localBlockExchange) {
    if (pInput == NULL || pInput->pData == NULL || pInput->pData->info.rows <= 0) {
      return TSDB_CODE_QRY_INVALID_INPUT;
    }
    code = taosAllocateQitem(sizeof(SDataDispatchBuf), DEF_QITEM, 0, (void**)&pBuf);
    if (code != TSDB_CODE_SUCCESS) {
      return code;
    }
    // Local exchange transfers the result block pointer without serializing it. From this point on
    // the sink holds the block, and the ids are recorded with it so that whoever ends up holding it
    // can give it back: the block still belongs to the task that produced it, and only those ids can
    // name that task later, when the producing task itself is long out of sight.
    pBuf->pSealed = NULL;
    pBuf->pData = (char*)pInput->pData;
    pBuf->rows = pInput->pData->info.rows;
    pBuf->allocSize = -1;
    pBuf->hasOrigin = pInput->pOrigin != NULL;
    if (pBuf->hasOrigin) {
      pBuf->origin = *pInput->pOrigin;
    }
    (void)atomic_add_fetch_64(&pDispatcher->queuedRows, pBuf->rows);
    code = taosWriteQitem(pDispatcher->pDataBlocks, pBuf);
    if (code != TSDB_CODE_SUCCESS) {
      (void)atomic_sub_fetch_64(&pDispatcher->queuedRows, pBuf->rows);
      taosFreeQitem(pBuf);
      return code;
    }
    int32_t status = updateStatus(pDispatcher);
    *pContinue = (status == DS_BUF_LOW || status == DS_BUF_EMPTY) && !(pDispatcher->flags & DS_FLAG_PROCESS_ONE_BLOCK);
    return TSDB_CODE_SUCCESS;
  }

  if (pDispatcher->mergeBytes > 0) {
    // Rows from several producer blocks are appended into one result block; the fetch side still
    // receives ordinary encoded blocks, just fewer and larger ones.
    if (pInput == NULL || pInput->pData == NULL) {
      return TSDB_CODE_QRY_INVALID_INPUT;
    }
    if (pInput->pData->info.rows <= 0) {
      // An empty block contributes no rows; the query end is signalled by endPut.
      *pContinue = true;
      return TSDB_CODE_SUCCESS;
    }
    bool slotContinue = true;
    if (atomic_load_32((int32_t*)&pDispatcher->fetchWindow) > 1) {
      // Parallel fetch: each producer encodes and seals its own blocks.
      code = putParallel(pDispatcher, pInput, &slotContinue);
    } else {
      code = pInput->handedOff ? rbsPutHandedOff(pDispatcher, pInput, &slotContinue)
                               : appendResultBlock(pDispatcher, pInput);
    }
    if (code != TSDB_CODE_SUCCESS) {
      return code;
    }
    int32_t status = updateStatus(pDispatcher);
    *pContinue = (status == DS_BUF_LOW || status == DS_BUF_EMPTY) && !(pDispatcher->flags & DS_FLAG_PROCESS_ONE_BLOCK) &&
                 slotContinue;
    return TSDB_CODE_SUCCESS;
  }

  code = taosAllocateQitem(sizeof(SDataDispatchBuf), DEF_QITEM, 0, (void**)&pBuf);
  if (code) {
    return code;
  }
  pBuf->pSealed = NULL;

  code = allocBuf(pDispatcher, pInput, pBuf);
  if (code) {
    taosFreeQitem(pBuf);
    return code;
  }

  QRY_ERR_JRET(toDataCacheEntry(pDispatcher, pInput, pBuf));
  QRY_ERR_JRET(taosWriteQitem(pDispatcher->pDataBlocks, pBuf));

  int32_t status = updateStatus(pDispatcher);
  *pContinue = (status == DS_BUF_LOW || status == DS_BUF_EMPTY) && !(pDispatcher->flags & DS_FLAG_PROCESS_ONE_BLOCK);
  return TSDB_CODE_SUCCESS;

_return:

  taosMemoryFreeClear(pBuf->pData);
  taosFreeQitem(pBuf);
  return code;
}

static void endPut(struct SDataSinkHandle* pHandle, uint64_t useconds) {
  SDataDispatchHandle* pDispatcher = (SDataDispatchHandle*)pHandle;
  int32_t code = TSDB_CODE_SUCCESS;
  if (pDispatcher->mergeBytes > 0 && atomic_load_32((int32_t*)&pDispatcher->fetchWindow) > 1) {
    // Every producer sealed its own tail as it ended; flush anything a producer did not close.
    code = sealAllParaBuilders(pDispatcher);
  } else if (pDispatcher->mergeBytes > 0) {
    // All puts have completed; whatever is still queued or in the builder must reach the queue
    // before the end marker, otherwise a fetch could see queryEnd and never receive those rows.
    for (int32_t i = 0; i < 2; ++i) {
      int32_t c = rbsSealCurrent(pDispatcher, true);
      if (c != TSDB_CODE_SUCCESS) code = c;
    }
    int32_t fallback = requestSeal(pDispatcher);
    if (fallback != TSDB_CODE_SUCCESS) code = fallback;
    if (code != TSDB_CODE_SUCCESS) {
      qError("%s failed to seal result block at end of put, dispatcher:%p, code:%s", __func__, pDispatcher,
             tstrerror(code));
    }
  }
  if (code != TSDB_CODE_SUCCESS) {
    // A failed tail seal or enqueue lost rows the producers had already accepted. Latch the error
    // so the next FETCH reports it instead of presenting the missing tail as a normal EOF.
    latchDispatcherError(pDispatcher, code);
  }
  (void)taosThreadMutexLock(&pDispatcher->mutex);
  pDispatcher->queryEnd = true;
  pDispatcher->useconds = useconds;
  (void)taosThreadMutexUnlock(&pDispatcher->mutex);
}

static void resetDispatcher(struct SDataSinkHandle* pHandle) {
  SDataDispatchHandle* pDispatcher = (SDataDispatchHandle*)pHandle;
  (void)atomic_store_32(&pDispatcher->errCode, TSDB_CODE_SUCCESS);
  (void)taosThreadMutexLock(&pDispatcher->mutex);
  pDispatcher->queryEnd = false;
  (void)taosThreadMutexUnlock(&pDispatcher->mutex);
}

static void getDataLength(SDataSinkHandle* pHandle, int64_t* pLen, int64_t* pRowLen, bool* pQueryEnd) {
  SDataDispatchHandle* pDispatcher = (SDataDispatchHandle*)pHandle;
  SDataCacheEntry*     pEntry = NULL;

  if (TSDB_CODE_SUCCESS != atomic_load_32(&pDispatcher->errCode)) {
    // Report the stream as ended so the caller asks getDataBlock, which returns the latched error.
    *pLen = 0;
    if (pRowLen != NULL) *pRowLen = 0;
    if (pQueryEnd != NULL) *pQueryEnd = true;
    return;
  }

  // In the parallel mode blocks are already sealed by their producers; nothing to close here.
  if (pDispatcher->mergeBytes > 0 && atomic_load_32((int32_t*)&pDispatcher->fetchWindow) <= 1) {
    // A fetch that can already take a sealed block does not end the block being built: only when
    // there is nothing to take does the fetch close the current one. Otherwise the builder keeps
    // accumulating while the client drains what was already queued.
    bool haveQueued = !taosQueueEmpty(pDispatcher->pDataBlocks) ||
                      atomic_load_ptr(&pDispatcher->nextOutput.pData) != NULL ||
                      atomic_load_ptr(&pDispatcher->nextOutput.pSealed) != NULL;
    if (!haveQueued) {
      /*
       * Do not cut a block the fetch would only have to come back for. Below the minimum the
       * fetch reports "no data now" and the producers keep filling the builder, so the response
       * carries a useful payload instead of a few thousand rows. The end of the stream still
       * flushes whatever is left, so a short result never waits for a threshold it cannot reach.
       */
      int64_t minSealBytes = pDispatcher->mergeBytes / 8;
      (void)taosThreadMutexLock(&pDispatcher->mutex);
      bool queryEnd = pDispatcher->queryEnd;
      (void)taosThreadMutexUnlock(&pDispatcher->mutex);
      int32_t curSlot = atomic_load_32((int32_t*)&pDispatcher->currentSlot) & 1;
      int64_t pendingBytes = atomic_load_64(&pDispatcher->slots[curSlot].builderBytes) +
                             atomic_load_64(&pDispatcher->builderBytes);
      if (!queryEnd && minSealBytes > 0 && pendingBytes < minSealBytes) {
        *pLen = 0;
        if (pRowLen != NULL) *pRowLen = 0;
        if (pQueryEnd != NULL) *pQueryEnd = false;
        return;
      }

      int32_t sealCode = rbsSealCurrent(pDispatcher, false);
      if (sealCode == TSDB_CODE_SUCCESS) {
        sealCode = requestSeal(pDispatcher);
      }
      if (sealCode != TSDB_CODE_SUCCESS) {
        latchDispatcherError(pDispatcher, sealCode);
        *pLen = 0;
        if (pRowLen != NULL) *pRowLen = 0;
        if (pQueryEnd != NULL) *pQueryEnd = true;
        return;
      }
    }
  }

  (void)taosThreadMutexLock(&pDispatcher->mutex);
  int64_t self = taosGetSelfPthreadId();

  pEntry = (SDataCacheEntry*)pDispatcher->nextOutput.pData;
  if ((pEntry != NULL || pDispatcher->nextOutput.pSealed != NULL) && pDispatcher->handoffOwner != 0 &&
      pDispatcher->handoffOwner != self) {
    // Another fetch has already taken this entry into nextOutput and is about to copy it out.
    // Report "no data now" instead of letting two fetches share one entry: the second one would
    // find nextOutput empty in getDataBlock and fail the task.
    *pLen = 0;
    if (pRowLen != NULL) *pRowLen = 0;
    // This fetch did not see the whole stream: the entry it could not claim may hold the last
    // block. Reporting the stream end here would let the caller send the completed marker ahead
    // of that block, so the answer is "nothing for you right now, ask again".
    if (pQueryEnd != NULL) *pQueryEnd = false;
    (void)taosThreadMutexUnlock(&pDispatcher->mutex);
    return;
  }

  if (pEntry == NULL && pDispatcher->nextOutput.pSealed == NULL) {
    if (taosQueueEmpty(pDispatcher->pDataBlocks)) {
      if (pQueryEnd != NULL) {
        *pQueryEnd = pDispatcher->queryEnd;
      }
      *pLen = 0;
      (void)taosThreadMutexUnlock(&pDispatcher->mutex);
      return;
    }

    SDataDispatchBuf* pBuf = NULL;
    taosReadQitem(pDispatcher->pDataBlocks, (void**)&pBuf);
    if (pBuf != NULL) {
      TAOS_MEMCPY(&pDispatcher->nextOutput, pBuf, sizeof(SDataDispatchBuf));
      taosFreeQitem(pBuf);
      pDispatcher->handoffOwner = self;
    }

    pEntry = (SDataCacheEntry*)pDispatcher->nextOutput.pData;
  }

  if (pDispatcher->nextOutput.pSealed != NULL) {
    *pLen = pDispatcher->nextOutput.pSealed->totalLen;
    if (pRowLen != NULL) *pRowLen = pDispatcher->nextOutput.pSealed->totalLen;
    if (pQueryEnd != NULL) *pQueryEnd = pDispatcher->queryEnd;
    qDebug("got result block len %" PRId64 ", rows:%d in sink", *pLen, pDispatcher->nextOutput.pSealed->numOfRows);
    (void)taosThreadMutexUnlock(&pDispatcher->mutex);
    return;
  }

  if (pEntry == NULL) {
    if (pQueryEnd != NULL) {
      *pQueryEnd = pDispatcher->queryEnd;
    }
    *pLen = 0;
    (void)taosThreadMutexUnlock(&pDispatcher->mutex);
    return;
  }

  if (pDispatcher->localBlockExchange) {
    // The caller is about to receive one SLocalFetchBlock payload, so that is the unit length --
    // the same convention as an encoded block, just with a different payload shape.
    *pLen = (int64_t)sizeof(SLocalFetchBlock);
    if (pRowLen != NULL) *pRowLen = (int64_t)sizeof(SLocalFetchBlock);
    if (pQueryEnd != NULL) *pQueryEnd = pDispatcher->queryEnd;
    (void)taosThreadMutexUnlock(&pDispatcher->mutex);
    return;
  }

  *pLen = pEntry->dataLen;
  if (pRowLen != NULL) *pRowLen = pEntry->rawLen;

  if (pQueryEnd != NULL) {
    *pQueryEnd = pDispatcher->queryEnd;
  }
  qDebug("got data len %" PRId64 ", row num %d in sink", *pLen, pEntry->numOfRows);
  (void)taosThreadMutexUnlock(&pDispatcher->mutex);
}

static int32_t getDataBlock(SDataSinkHandle* pHandle, SOutputData* pOutput) {
  SDataDispatchHandle* pDispatcher = (SDataDispatchHandle*)pHandle;

  (void)taosThreadMutexLock(&pDispatcher->mutex);
  int32_t latched = atomic_load_32(&pDispatcher->errCode);
  if (TSDB_CODE_SUCCESS != latched) {
    (void)taosThreadMutexUnlock(&pDispatcher->mutex);
    qError("%s reporting latched dispatcher failure, dispatcher:%p, code:%s", __func__, pDispatcher,
           tstrerror(latched));
    return latched;
  }
  int64_t self = taosGetSelfPthreadId();
  if ((pDispatcher->nextOutput.pData != NULL || pDispatcher->nextOutput.pSealed != NULL) &&
      pDispatcher->handoffOwner != 0 && pDispatcher->handoffOwner != self) {
    // Only the fetch that claimed the entry in getDataLength may take it. A second fetch reaching
    // here would consume data whose length it never saw; let it retry instead.
    pOutput->useconds = pDispatcher->useconds;
    pOutput->precision = pDispatcher->pSchema->precision;
    pOutput->bufStatus = DS_BUF_EMPTY;
    pOutput->queryEnd = pDispatcher->queryEnd;
    (void)taosThreadMutexUnlock(&pDispatcher->mutex);
    return TSDB_CODE_SUCCESS;
  }

  if (pDispatcher->nextOutput.pSealed != NULL) {
    SRBSealedBlock* pSealed = pDispatcher->nextOutput.pSealed;
    pDispatcher->nextOutput.pSealed = NULL;
    pDispatcher->handoffOwner = 0;
    pOutput->numOfRows = pSealed->numOfRows;
    pOutput->numOfCols = pSealed->numOfCols;
    pOutput->numOfBlocks = 1;
    pOutput->compressed = 0;
    (void)atomic_sub_fetch_64(&pDispatcher->cachedSize, pSealed->totalLen);
    (void)atomic_sub_fetch_64(&gDataSinkStat.cachedSize, pSealed->totalLen);
    (void)atomic_sub_fetch_64(&pDispatcher->queuedRows, pSealed->numOfRows);
    pOutput->compressed = 0;
    if (pOutput->wantSegments) {
      // Hand the pieces over; the transport sends them after the header and releases the sealed
      // block when the write completes. A compressed block hands over its LZ4 frame instead of the
      // raw pieces; the response then says so and qworker sizes the frame accordingly.
      if (pSealed->compressed) {
        pOutput->pSegs = (SDataSeg*)pSealed->pCompSegs;
        pOutput->numSegs = pSealed->numOfCompSegs;
        pOutput->compressed = 1;
      } else {
        pOutput->pSegs = (SDataSeg*)pSealed->pSegs;
        pOutput->numSegs = pSealed->numOfSegs;
      }
      pOutput->pSegOwner = pSealed;
      pOutput->releaseSegOwner = (void (*)(void*))rbSealedDestroy;
    } else {
      if (pOutput->pData == NULL) {
        rbSealedDestroy(pSealed);
        (void)taosThreadMutexUnlock(&pDispatcher->mutex);
        qError("%s result block has no destination buffer, dispatcher:%p", __func__, pDispatcher);
        return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
      }
      rbSealedCopy(pSealed, pOutput->pData);
      rbSealedDestroy(pSealed);
    }
    pOutput->queryEnd = pDispatcher->queryEnd;
    pOutput->useconds = pDispatcher->useconds;
    pOutput->precision = pDispatcher->pSchema->precision;
    (void)taosThreadMutexUnlock(&pDispatcher->mutex);
    pOutput->bufStatus = updateStatus(pDispatcher);
    return TSDB_CODE_SUCCESS;
  }

  char* pData = atomic_exchange_ptr(&pDispatcher->nextOutput.pData, NULL);
  pDispatcher->handoffOwner = 0;

  if (pOutput->segsOnly && pData != NULL) {
    // The consumer sized its buffer for the prefix only; a copied block cannot be delivered, and
    // copying it anyway would overrun that buffer. This must not happen while every queued result
    // is a sealed block; fail loudly instead of corrupting memory if that ever changes.
    if (pDispatcher->localBlockExchange) {
      qReturnHandoffBlockByIds(pDispatcher->nextOutput.hasOrigin ? &pDispatcher->nextOutput.origin : NULL,
                               (SSDataBlock*)pData);
    } else {
      taosMemoryFree(pData);
    }
    (void)taosThreadMutexUnlock(&pDispatcher->mutex);
    qError("%s sealed-only fetch got a copied block, dispatcher:%p, tid:%" PRId64, __func__, pDispatcher,
           taosGetSelfPthreadId());
    return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  }

  if (NULL == pData) {
    if (!pDispatcher->queryEnd) {
      qError("empty res while query not end in data dispatcher, dispatcher:%p, tid:%" PRId64, pDispatcher,
             taosGetSelfPthreadId());
      (void)taosThreadMutexUnlock(&pDispatcher->mutex);
      return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
    }

    pOutput->useconds = pDispatcher->useconds;
    pOutput->precision = pDispatcher->pSchema->precision;
    pOutput->bufStatus = DS_BUF_EMPTY;
    pOutput->queryEnd = pDispatcher->queryEnd;
    (void)taosThreadMutexUnlock(&pDispatcher->mutex);
    return TSDB_CODE_SUCCESS;
  }

  if (pDispatcher->localBlockExchange) {
    if (pOutput->pData == NULL) {
      // The block has already been detached from nextOutput, so the sink is still its holder and
      // has to release it itself; there is no caller to hand it to.
      qReturnHandoffBlockByIds(pDispatcher->nextOutput.hasOrigin ? &pDispatcher->nextOutput.origin : NULL,
                               (SSDataBlock*)pData);
      (void)taosThreadMutexUnlock(&pDispatcher->mutex);
      qError("%s local block exchange sink got no output buffer, dispatcher:%p, tid:%" PRId64, __func__,
             pDispatcher, taosGetSelfPthreadId());
      return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
    }

    (void)atomic_sub_fetch_64(&pDispatcher->queuedRows, pDispatcher->nextOutput.rows);
    int32_t status = getDispatcherStatusLocked(pDispatcher);
    pDispatcher->status = status;
    bool queryEnd = pDispatcher->queryEnd && status == DS_BUF_EMPTY;

    // The block travels as a pointer inside an ordinary payload. Nothing between this sink and the
    // consumer needs to know what the payload means; the consumer knows from its own plan that this
    // source was planned for handoff and interprets it.
    //
    // Handing it out moves the block out of this sink's hands: the consumer holds it from here on
    // and is the one who returns it, using the ids stamped here.
    SLocalFetchBlock local = {
        .magic = LOCAL_FETCH_BLOCK_MAGIC, .queryEnd = queryEnd, .pBlock = (SSDataBlock*)pData};
    if (pDispatcher->nextOutput.hasOrigin) {
      local.origin = pDispatcher->nextOutput.origin;
    }
    TAOS_MEMCPY(pOutput->pData, &local, sizeof(local));

    pOutput->numOfRows = local.pBlock->info.rows;
    pOutput->numOfCols = (int32_t)taosArrayGetSize(local.pBlock->pDataBlock);
    pOutput->numOfBlocks = 1;
    pOutput->useconds = pDispatcher->useconds;
    pOutput->precision = pDispatcher->pSchema->precision;
    pOutput->queryEnd = queryEnd;
    (void)taosThreadMutexUnlock(&pDispatcher->mutex);
    pOutput->bufStatus = status;
    return TSDB_CODE_SUCCESS;
  }

  SDataCacheEntry* pEntry = (SDataCacheEntry*)pData;
  TAOS_MEMCPY(pOutput->pData, pEntry->data, pEntry->dataLen);
  pOutput->numOfRows = pEntry->numOfRows;
  pOutput->numOfCols = pEntry->numOfCols;
  pOutput->compressed = pEntry->compressed;

  (void)atomic_sub_fetch_64(&pDispatcher->cachedSize, pEntry->dataLen);
  (void)atomic_sub_fetch_64(&gDataSinkStat.cachedSize, pEntry->dataLen);

  taosMemoryFree(pData);  // todo persistent
  pOutput->queryEnd = pDispatcher->queryEnd;
  pOutput->useconds = pDispatcher->useconds;
  pOutput->precision = pDispatcher->pSchema->precision;
  (void)taosThreadMutexUnlock(&pDispatcher->mutex);
  pOutput->bufStatus = updateStatus(pDispatcher);

  return TSDB_CODE_SUCCESS;
}

static int32_t setFetchWindow(SDataSinkHandle* pHandle, int32_t window) {
  SDataDispatchHandle* d = (SDataDispatchHandle*)pHandle;
  (void)atomic_store_32((int32_t*)&d->fetchWindow, window > 1 ? window : 0);
  /* From here every producer seals its block before it is queued, so the fetch side can take the
   * payload as zero-copy segments and needs no full-size response buffer. */
  int64_t flags = atomic_load_64(&d->flags);
  if (window > 1 && d->mergeBytes > 0) {
    flags |= DS_FLAG_SEALED_OUTPUT;
  } else {
    flags &= ~DS_FLAG_SEALED_OUTPUT;
  }
  (void)atomic_store_64(&d->flags, flags);
  return TSDB_CODE_SUCCESS;
}

static void endProducer(SDataSinkHandle* pHandle, int32_t paraId, int32_t* pCode) {
  SDataDispatchHandle* d = (SDataDispatchHandle*)pHandle;
  if (d->mergeBytes <= 0 || atomic_load_32((int32_t*)&d->fetchWindow) <= 1) {
    return;
  }
  SParaBuilder* pb = findParaBuilder(d, paraId, false);
  if (pb != NULL && pb->pBuilder != NULL && pb->rows > 0) {
    int64_t sealedBytes = pb->bytes;
    int32_t code = sealParaBuilder(d, pb);
    (void)atomic_sub_fetch_64(&d->paraBuilderBytes, sealedBytes);
    if (code != TSDB_CODE_SUCCESS) {
      latchDispatcherError(d, code);
      if (pCode != NULL) {
        *pCode = code;
      }
    }
  }
}

static int32_t destroyDataSinker(SDataSinkHandle* pHandle) {
  SDataDispatchHandle* pDispatcher = (SDataDispatchHandle*)pHandle;
  (void)atomic_sub_fetch_64(&gDataSinkStat.cachedSize, pDispatcher->cachedSize);
  (void)taosThreadMutexLock(&pDispatcher->mutex);
  char* pData = atomic_exchange_ptr(&pDispatcher->nextOutput.pData, NULL);
  if (pData != NULL) {
    qWarn("destroy sink dispatcher:%p releasing pending nextOutput:%p, tid:%" PRId64, pDispatcher, pData,
          taosGetSelfPthreadId());
    if (pDispatcher->localBlockExchange) {
      // Still held by the sink when it is torn down, so the sink releases it -- back to the task that
      // produced it, exactly as a consumer would. Never handed out, so its ids are still here.
      qReturnHandoffBlockByIds(pDispatcher->nextOutput.hasOrigin ? &pDispatcher->nextOutput.origin : NULL,
                               (SSDataBlock*)pData);
    } else {
      taosMemoryFree(pData);
    }
  }
  if (pDispatcher->nextOutput.pSealed != NULL) {
    rbSealedDestroy(pDispatcher->nextOutput.pSealed);
    pDispatcher->nextOutput.pSealed = NULL;
  }
  SDataInputNode* pendingInput = (SDataInputNode*)atomic_exchange_ptr(&pDispatcher->pInputHead, NULL);
  while (pendingInput != NULL) {
    SDataInputNode* next = pendingInput->next;
    rbsReturnNode(pendingInput);
    pendingInput = next;
  }
  if (pDispatcher->pBuilder != NULL) {
    rbDestroy(pDispatcher->pBuilder);
    pDispatcher->pBuilder = NULL;
  }
  for (int32_t i = 0; i < 2; ++i) {
    SRBSlot* s = &pDispatcher->slots[i];
    if (s->pBuilder != NULL) {
      rbDestroy(s->pBuilder);
      s->pBuilder = NULL;
    }
    SDataInputNode* node = rbsPopList(s);
    while (node != NULL) {
      SDataInputNode* next = node->next;
      rbsReturnNode(node);
      node = next;
    }
    // Blocks already published into the ring but not yet appended by every column still belong to
    // their producers. The query is being torn down, so no column will ever release them here.
    for (int64_t seq = atomic_load_64(&s->consumedSeq); seq < atomic_load_64(&s->tailSeq); ++seq) {
      int32_t         idx = (int32_t)(seq % RB_SLOT_RING);
      SDataInputNode* ringNode = s->ring[idx];
      if (ringNode != NULL) {
        s->ring[idx] = NULL;
        rbsReturnNode(ringNode);
      }
    }
    taosMemoryFreeClear(s->colCursor);
    taosMemoryFreeClear(s->colBusy);
  }
  if (pDispatcher->colRetired != NULL) {
    for (int32_t i = 0; i < (int32_t)taosArrayGetSize(pDispatcher->colRetired); ++i) {
      SRBRetiredCols* old = (SRBRetiredCols*)taosArrayGet(pDispatcher->colRetired, i);
      taosMemoryFree(old->cursor);
      taosMemoryFree((void*)old->busy);
    }
    taosArrayDestroy(pDispatcher->colRetired);
    pDispatcher->colRetired = NULL;
  }
  if (pDispatcher->pParaBuilders != NULL) {
    int32_t num = (int32_t)taosArrayGetSize(pDispatcher->pParaBuilders);
    for (int32_t i = 0; i < num; ++i) {
      SParaBuilder* pb = (SParaBuilder*)taosArrayGetP(pDispatcher->pParaBuilders, i);
      if (pb != NULL) {
        if (pb->pBuilder != NULL) {
          rbDestroy(pb->pBuilder);
        }
        taosMemoryFree(pb);
      }
    }
    taosArrayDestroy(pDispatcher->pParaBuilders);
    pDispatcher->pParaBuilders = NULL;
  }
  (void)taosThreadMutexUnlock(&pDispatcher->mutex);
  nodesDestroyNode((SNode*)pDispatcher->pSinkNode);

  while (!taosQueueEmpty(pDispatcher->pDataBlocks)) {
    SDataDispatchBuf* pBuf = NULL;
    taosReadQitem(pDispatcher->pDataBlocks, (void**)&pBuf);
    if (pBuf != NULL) {
      if (pBuf->pSealed != NULL) {
        rbSealedDestroy(pBuf->pSealed);
      } else if (pDispatcher->localBlockExchange) {
        // Queued and never handed out: the sink is still the holder, so it gives the block back the
        // same way a consumer would.
        qReturnHandoffBlockByIds(pBuf->hasOrigin ? &pBuf->origin : NULL, (SSDataBlock*)pBuf->pData);
      } else {
        taosMemoryFreeClear(pBuf->pData);
      }
      taosFreeQitem(pBuf);
    }
  }

  taosCloseQueue(pDispatcher->pDataBlocks);
  taosMemoryFreeClear(pDispatcher->pCompressBuf);
  pDispatcher->bufSize = 0;

  (void)taosThreadMutexDestroy(&pDispatcher->mutex);
  taosMemoryFree(pDispatcher->pManager);
  return TSDB_CODE_SUCCESS;
}

static int32_t getCacheSize(struct SDataSinkHandle* pHandle, uint64_t* size) {
  SDataDispatchHandle* pDispatcher = (SDataDispatchHandle*)pHandle;

  *size = atomic_load_64(&pDispatcher->cachedSize);
  return TSDB_CODE_SUCCESS;
}

static int32_t getSinkFlags(struct SDataSinkHandle* pHandle, uint64_t* pFlags) {
  SDataDispatchHandle* pDispatcher = (SDataDispatchHandle*)pHandle;

  *pFlags = atomic_load_64(&pDispatcher->flags);
  return TSDB_CODE_SUCCESS;
}

/*
 * A handed-over payload that is being dropped instead of delivered. Nobody downstream ever saw it,
 * so the block it names is still this sink's to give back -- and the payload carries everything
 * needed to do that, which is why its holder never had to understand it.
 */
static void releaseOutputData(struct SDataSinkHandle* pHandle, const void* pPayload) {
  const SLocalFetchBlock* pLocal = pPayload;
  if (pLocal->magic != LOCAL_FETCH_BLOCK_MAGIC) {
    qError("%s payload %p is not a handed-over block, sink:%p", __func__, pPayload, pHandle);
    return;
  }

  qReturnHandoffBlockByIds(&pLocal->origin, pLocal->pBlock);
}

static int32_t blockDescNodeCheck(SDataBlockDescNode* pInputDataBlockDesc)  {
  if(tsSafetyCheckLevel == TSDB_SAFETY_CHECK_LEVELL_NEVER) {
    return TSDB_CODE_SUCCESS;
  }

  if (pInputDataBlockDesc == NULL) {
    qError("invalid schema");
    return TSDB_CODE_QRY_INVALID_INPUT;
  }

  SNode*  pNode;
  int32_t realOutputRowSize = 0;
  FOREACH(pNode, pInputDataBlockDesc->pSlots) {
    SSlotDescNode* pSlotDesc = (SSlotDescNode*)pNode;
    if (pSlotDesc->output) {
      realOutputRowSize += pSlotDesc->dataType.bytes;
    } else {
      // Slots must be sorted, and slots with 'output' set to true must come first
      break;
    }
  }
  if (realOutputRowSize !=  pInputDataBlockDesc->outputRowSize) {
    qError("invalid schema, realOutputRowSize:%d, outputRowSize:%d", realOutputRowSize, pInputDataBlockDesc->outputRowSize);
    return TSDB_CODE_QRY_INVALID_INPUT;
  }
  return TSDB_CODE_SUCCESS;
}

int32_t getOutputColCounts(SDataBlockDescNode* pInputDataBlockDesc) {
  if (pInputDataBlockDesc == NULL) {
    qError("invalid schema");
    return 0;
  }
  SNode*  pNode;
  int32_t numOfCols = 0;
  FOREACH(pNode, pInputDataBlockDesc->pSlots) {
    SSlotDescNode* pSlotDesc = (SSlotDescNode*)pNode;
    if (pSlotDesc->output) {
      ++numOfCols;
    } else {
      // Slots must be sorted, and slots with 'output' set to true must come first
      break;
    }
  }
  return numOfCols;
}

int32_t createDataDispatcher(SDataSinkManager* pManager, SDataSinkNode** ppDataSink, DataSinkHandle* pHandle, bool processOneBlock) {
  int32_t code;
  SDataSinkNode* pDataSink = *ppDataSink;
  SDataDispatchHandle* dispatcher = NULL;
  code = blockDescNodeCheck(pDataSink->pInputDataBlockDesc);
  if (code) {
    qError("failed to check input data block desc, code:%d", code);
    goto _return;
  }

  SDataDispatcherNode* pDispatherNode = (SDataDispatcherNode*)pDataSink;
  dispatcher = taosMemoryCalloc(1, sizeof(SDataDispatchHandle));
  if (NULL == dispatcher) {
    goto _return;
  }

  dispatcher->sink.fPut = putDataBlock;
  dispatcher->sink.fEndPut = endPut;
  dispatcher->sink.fReset = resetDispatcher;
  dispatcher->sink.fGetLen = getDataLength;
  dispatcher->sink.fGetData = getDataBlock;
  dispatcher->sink.fDestroy = destroyDataSinker;
  dispatcher->sink.fGetCacheSize = getCacheSize;
  dispatcher->sink.fGetFlags = getSinkFlags;
  dispatcher->sink.fSetFetchWindow = setFetchWindow;
  dispatcher->sink.fEndProducer = endProducer;
  dispatcher->sink.fDumpState = dsDispatcherDumpState;
  dispatcher->pManager = pManager;
  pManager = NULL;
  dispatcher->dynamicSchema = pDispatherNode->dynamicSchema;
  dispatcher->localBlockExchange = pDispatherNode->localBlockExchange;
  // Only a handed-over payload owns anything beyond its bytes; an encoded one is plain memory the
  // carrier frees itself. Leaving this unset in copy mode is what keeps the hook a no-op there.
  dispatcher->sink.fReleaseOutputData = dispatcher->localBlockExchange ? releaseOutputData : NULL;
  dispatcher->mergeBytes = (!processOneBlock && !dispatcher->localBlockExchange && tsQueryResultMergeBytes > 0)
                               ? tsQueryResultMergeBytes
                               : 0;
  dispatcher->pSchema = pDataSink->pInputDataBlockDesc;
  dispatcher->pSinkNode = pDataSink;
  *ppDataSink = NULL;
  dispatcher->outPutColCounts = getOutputColCounts(dispatcher->pSchema);
  dispatcher->status = DS_BUF_EMPTY;
  dispatcher->queryEnd = false;
  dispatcher->producerParaId = -1;
  code = taosOpenQueue(&dispatcher->pDataBlocks);
  if (code) {
    terrno = code;
    goto _return;
  }
  code = taosThreadMutexInit(&dispatcher->mutex, NULL);
  if (code) {
    terrno = code;
    goto _return;
  }

  // A local block exchange sink must not allocate from the caller's mempool session: the block it
  // queues outlives the call and is freed on the consumer's thread, which would account it against
  // that thread's session. The sink decides this itself -- the caller is not told which kind of
  // sink it is talking to.
  dispatcher->flags = dispatcher->localBlockExchange ? 0 : DS_FLAG_USE_MEMPOOL;
  if (processOneBlock) {
    dispatcher->flags |= DS_FLAG_PROCESS_ONE_BLOCK;
  }

  *pHandle = dispatcher;
  return TSDB_CODE_SUCCESS;

_return:

  taosMemoryFree(pManager);
  
  if (dispatcher) {
    dsDestroyDataSinker(dispatcher);
  }

  nodesDestroyNode((SNode *)*ppDataSink);
  *ppDataSink = NULL;
  
  return terrno;
}
