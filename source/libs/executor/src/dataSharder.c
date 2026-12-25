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

/*
 * The output-shard sink.
 *
 * A subplan whose parallel contract asks for output shards publishes its result as N independent
 * streams instead of one: each stream is fetched separately, and which producer's rows appear in
 * which stream is decided by the sink, not by the consumer. That is the whole of its behaviour.
 *
 * It is a sink like any other -- same vtable, same lifecycle calls, created by the same
 * dsCreateDataSinker() from the same kind of plan node, with no caller-side special case. The
 * parts of its behaviour the other sinks do not have (immutable routes, per-shard reads, per-shard
 * wakeup selection) are optional vtable entries in SDataSinkHandle: dataSinkMgt.c forwards to them
 * when the handle publishes them and never learns which sink it is talking to. Everything that
 * only the sink manager knows -- the producer registry, the published shard catalogue -- stays
 * there, and this file reaches it through the same public calls every other sink uses.
 *
 * What the plan decides and the node therefore carries: the routing mode, the shard count when it
 * is independent of the producer set (hash routing), and the GROUP BY key slots. What the plan
 * cannot know is how many producers admission will grant, so that arrives later through
 * dsPrepareProducers() -> fPrepareProducers(), which is where the outputs and routes are built.
 */

#include "dataSinkMgt.h"
#include "resultBlockBuilder.h"
#include "dataSinkInt.h"

#include "executor.h"
#include "os.h"
#include "tarray.h"
#include "tdatablock.h"
#include "tglobal.h"
#include "tlog.h"

/*
 * One queued output entry.
 *
 * A sink that copies results queues encoded bytes; a local-block sink queues the block itself.
 * Which one is set is fixed by the sink's decision, taken from the plan when it was created, so a
 * given sink only ever uses one of the two carriers.
 *
 * Ownership is a single rule: whoever holds the entry is responsible for what it holds, and releasing
 * it means giving it back to the task that produced it, or destroying it when that task is gone. A
 * block a route could not take is released right there in the put's cleanup; a block queued in an
 * output is released when it is fetched or when the sink is destroyed; a block handed to a consumer
 * belongs to that consumer. The producer's identity therefore travels with every entry, as ids.
 *
 * `ownsBlock` says who disposes of the block if the put does not complete: a block this sink built
 * (a copy) is the sink's to destroy, while the block the producer handed in belongs to the producer
 * until the sink accepts it.
 */
typedef struct SDataSharderBlock {
  char*           pData;    /* encoded payload, copy-mode sinks only */
  SRBSealedBlock* pSealed;  /* sealed builder with an ordered segment list */
  SSDataBlock*    pBlock;   /* handed-over block, local-block sinks only */
  bool          ownsBlock;
  int32_t       dataLen;  /* encoded length, copy-mode sinks only */
  int32_t       numOfRows;
  int32_t       numOfCols;
  int64_t       cachedSize; /* what this entry adds to the output's cached-byte count */
  /* Who produced a handed-over block. It is the block's only way home once it leaves this sink: the
   * sharder copies a block to several routes, and every copy -- like the original -- belongs to the
   * pool of the task that produced the input. Ids, not a pointer, for the usual reason: producer and
   * consumer are separate tasks and the pointer could be freed first. */
  SLocalBlockOrigin origin;
  bool              hasOrigin;
} SDataSharderBlock;

typedef struct SDataSharderConsumer {
  uint64_t exchangeId;
  int32_t  firstBlock;
  int64_t  fetchedRows;
  int64_t  fetchCalls;
  /* Thread that claimed this consumer's head block in its length question. Serialized per
   * consumer so different exchanges on one replay shard can fetch concurrently. */
  volatile int64_t handoffOwner;
} SDataSharderConsumer;

/*
 * One queued block in a producer's stream, linked by the producer and released by the consumer.
 * The block entry itself is the same SDataSharderBlock the output's shared queue holds: the drain
 * copies it over, so the fetch protocol, the fan-out cursors and the release frontier are
 * untouched by where a block was queued.
 */
typedef struct SDataSharderPending {
  SDataSharderBlock          block;
  struct SDataSharderPending* pNext;
} SDataSharderPending;

/*
 * One producer's stream into one output shard. The producer is the only writer: rows are batched
 * in its private staging block, sealed into blocks and linked onto pHead/pLast without any lock.
 * The consumer drains the list into the output's shared block queue under the output's mutex, so
 * a put never contends with a fetch or with other producers. The staging block and the builder
 * belong to the producer too; their compatibility checks keep rows of different layouts or group
 * windows apart.
 */
typedef struct SDataSharderStream {
  int32_t              paraId;
  SDataSharderPending* pHead;  /* dummy node; the consumer advances it as it drains */
  SDataSharderPending* pLast;  /* producer-private tail new nodes are linked after */
  SSDataBlock*         pStaging; /* producer-private row batch, NULL when unbatched */
  SDataBlockInfo       batchInfo; /* metadata of the rows staged in pStaging */
  SRBBuilder*          pBuilder; /* producer-private; sealed at the output's mergeBytes */
  int64_t              stagingRows;
  int64_t              builderRows;
  /* Who produced the staged rows. A handoff sink gives the batch block away as a pointer, and
   * the consumer returns it through these ids. Constant for the stream's lifetime: one producer
   * task owns every append. */
  SLocalBlockOrigin    origin;
  bool                 hasOrigin;
  /* The producer task itself. A handoff sink recycles its batch blocks from this task's pool;
   * using the handle the put carried avoids a global producer lookup on every flush. */
  void*                ownerTask;
  volatile int8_t      ended; /* producer finished this stream */
} SDataSharderStream;

typedef struct SDataSharderOutput {
  TdThreadMutex mutex;
  int32_t       shardId;
  int32_t       expectedProducers;
  int32_t       endedProducers;
  bool          shardEnd;
  bool          fetchInProgress;
  uint64_t      cachedBytes;
  int32_t       firstBlock;
  int64_t       putRows;   /* rows accepted into this output since creation */
  int64_t       fetchedRows; /* rows handed to consumers since creation */
  int64_t       fetchCalls;  /* blocks handed to consumers since creation */
  SArray*       pBlocks; /* SArray<SDataSharderBlock> */
  SArray*       pConsumers; /* SArray<SDataSharderConsumer> */
  SArray*       pStreams; /* SArray<SDataSharderStream>, one per producer, indexed by paraId */

  int32_t          mergeBytes;
  /* Rows per staged batch. A sink with few output shards has few consumers draining it, and
   * every batch costs its consumer a fetch round trip; those sinks stage larger batches. */
  int32_t          stageRows;
  /* Queue blocks in the internal encoding: the consumer of a virtual-table scan reads the
   * per-column slot ids from it to place each column in its own result row. */
  bool             dynamicSchema;
  /* Range sinks feed a sort, so their batches may mix row groups (see the staging check). */
  bool             groupIdBatched;
  /*
   * Handoff output: the staged row batch is passed on as a block pointer instead of being
   * encoded. Only meaningful for a local-block sink; remote consumers serialize on demand.
   */
  bool             handoffBlocks;
  volatile int64_t cachedBytesAtomic; /* mirror of every enqueued, not yet fetched block */
  /* A fetch for this shard has been left waiting with an empty queue.  While it stays
   * empty its producer may finish sealing one block even when the sink-wide cache limit
   * is already full; otherwise producers for other shards keep refilling the budget and
   * the waiting shard can never make progress. */
  volatile bool    fetchWake;
  volatile int64_t handoffOwner; /* thread that claimed the head block in getLen */
  int32_t          drainErr;     /* latched failure while draining producer streams */
  struct SDataSharderSink* pSink; /* owner, for the diagnostic counters below */
} SDataSharderOutput;

typedef struct SDataSharderRoute {
  int32_t paraId;
  int32_t shardId;
} SDataSharderRoute;

typedef struct SDataSharderKeyPart {
  const char* pData;
  int32_t     dataLen;
  int8_t      type;
  bool        isNull;
} SDataSharderKeyPart;

typedef struct SDataSharderGroupCacheEntry {
  uint64_t fingerprint;
  int32_t  row;
  int32_t  shardId;
  bool     numericKey;
  bool     keyNull;
  bool     occupied;
} SDataSharderGroupCacheEntry;

typedef struct SDataSharderSink {
  SDataSinkHandle   sink;
  TdThreadMutex     mutex;
  /* Owned by this sink: the manager's configuration and the plan node it was built from. */
  SDataSinkManager* pManager;
  SDataSinkNode*    pSinkNode;
  EOutputShardMode  outputMode;
  /* From the plan. Zero means "one output per producer", which only admission can resolve. */
  int32_t           outputShardCount;
  /* True when the plan hands result blocks over instead of copying them. */
  bool              localBlockExchange;
  /* Byte budget of a merged output block. 0 keeps one encoded block per put. */
  int32_t           mergeBytes;
  /* From the plan: encode queued blocks with per-column slot ids (virtual-table scan sources). */
  bool              dynamicSchema;
  /* Leading columns of the sink's input descriptor that the plan publishes as its targets. The
   * producing operator's blocks may carry more (reserved tail slots internal to the operator);
   * those never travel to a consumer, whose exchange descriptor describes the targets only. */
  int32_t           outputColCount;
  int32_t           precision;
  /* Producers admission granted; zero until fPrepareProducers() has run. */
  int32_t           preparedProducers;
  bool              taskEnd;
  bool              singleSubplan;
  SArray*           pOutputs;      /* SArray<SDataSharderOutput> */
  SArray*           pRoutes;       /* SArray<SDataSharderRoute> */
  SArray*           pGroupKeySlots; /* SArray<int16_t>, NULL keeps legacy block group routing. */
  /* OUTPUT_SHARD_RANGE: route each row by the sort-key value in rangeKeySlot; pRangeBounds holds
   * the outputShardCount - 1 interior boundaries (SArray<int64_t>, order-preserving). */
  int16_t           rangeKeySlot;
  int8_t            rangeKeyType;
  SArray*           pRangeBounds;
  /* Serve the outputs in shard-id order from the whole-sink fetch. */
  bool              shardOrderedOutput;
  int32_t           orderedFetchShard;
  /* Every consumer replays the whole output stream from its own cursor; queued blocks stay
   * reserved until the sink is destroyed so a late consumer still reads them. */
  bool              replayOutput;
  /* OUTPUT_SHARD_ROUND_ROBIN: blocks too small to slice are handed whole to the next output in
   * rotation, so the rotation position has to survive across puts. */
  volatile int64_t  rrBlockSeq;
  /* Monotonic totals of queued vs fetched blocks, summed over all outputs: a lock-free
   * "does this sink hold anything right now" probe for the wake-up path. They only grow, so a
   * dropped block (a reset shard) can never make the probe under-report. */
  volatile int64_t  enqueuedBlocks;
  volatile int64_t  fetchedBlocks;

  /* Thread that has already been told the length of the current shard's next block and has not
   * pulled it yet. The length and the data must describe the same block: while this is set, no
   * other fetch may advance the ordered cursor or read a length. */
  int64_t           orderedFetchOwner;
} SDataSharderSink;

static SDataSharderOutput* dsSharderFindOutput(SDataSharderSink* pSink, int32_t shardId);
static int32_t             dsSharderAddProducerRoutes(SDataSinkHandle* pHandle, int32_t paraId, int32_t sourceParaId);
static int32_t             dsSharderRemoveProducerRoutes(SDataSinkHandle* pHandle, int32_t paraId);
static int32_t             dsSharderPrepareProducers(SDataSinkHandle* pHandle, int32_t expectedProducerCount);
static void                dsSharderDumpState(SDataSinkHandle* pHandle);
static int32_t             dsSharderSelectParasByShard(SDataSinkHandle* pHandle, int32_t outputShardId,
                                                       SArray* pParaIds);
static int32_t             dsSharderGetById(SDataSharderSink* pSink, int32_t shardId, SOutputData* pOutput);
static SDataSharderConsumer* dsSharderFindConsumer(SDataSharderOutput* output, uint64_t exchangeId, bool create);
static int32_t             dsSharderGetByShard(SDataSinkHandle* pHandle, int32_t shardId, SOutputData* pOutput);
static void                dsSharderGetLenByShard(SDataSinkHandle* pHandle, int32_t shardId, int64_t* pLen,
                                                  int64_t* pRawLen, bool* pQueryEnd);
static void                dsSharderEndProducer(SDataSinkHandle* pHandle, int32_t paraId, int32_t* pCode);
static int32_t             dsSharderPutByProducer(SDataSharderSink* pSink, int32_t paraId, const SInputData* pInput,
                                                  bool* pContinue);
static int32_t             dsSharderPutByProducerHandle(SDataSinkHandle* pHandle, int32_t paraId,
                                                        const SInputData* pInput, bool* pContinue);
static int32_t             dsSharderPutRejected(SDataSinkHandle* pHandle, const SInputData* pInput, bool* pContinue);
static void                dsSharderEnd(SDataSinkHandle* pHandle, uint64_t useconds);
static void                dsSharderGetLen(SDataSinkHandle* pHandle, int64_t* pLen, int64_t* pRawLen,
                                           bool* pQueryEnd);
static int32_t             dsSharderGet(SDataSinkHandle* pHandle, SOutputData* pOutput);
static int32_t             dsSharderDestroy(SDataSinkHandle* pHandle);
static int32_t             dsSharderGetCacheSize(SDataSinkHandle* pHandle, uint64_t* pSize);
static int32_t             dsSharderGetFlags(SDataSinkHandle* pHandle, uint64_t* pFlags);
static void                dsSharderGetLenOrdered(SDataSharderSink* sink, int64_t* pLen, int64_t* pRawLen,
                                                  bool* pQueryEnd);
static int32_t             dsSharderGetOrdered(SDataSharderSink* sink, SOutputData* pOutput);

static bool dsSharderTaskEnded(const SDataSharderSink* pSink) {
  return atomic_load_8((int8_t*)&pSink->taskEnd) != 0;
}

/*
 * Direct element access for the hot paths. taosArrayGet() is an out-of-line call that bounds-
 * checks, logs on a miss and writes terrno; the routing and appending loops ask for the same
 * columns and streams a million times, so they read the public container layout directly after
 * checking the index themselves.
 */
static FORCE_INLINE void* dsArrayAt(const SArray* pArray, int32_t index) {
  if (pArray == NULL || index < 0 || (size_t)index >= pArray->size) {
    return NULL;
  }
  return TARRAY_GET_ELEM(pArray, (size_t)index);
}

static FORCE_INLINE int32_t dsArraySize(const SArray* pArray) { return pArray == NULL ? 0 : (int32_t)pArray->size; }

static int32_t dsSharderPendingBlocks(const SDataSharderOutput* pOutput) {
  if (NULL == pOutput || NULL == pOutput->pBlocks) return 0;
  int32_t total = (int32_t)taosArrayGetSize(pOutput->pBlocks);
  return pOutput->firstBlock < total ? total - pOutput->firstBlock : 0;
}

static int32_t dsCompareSharderRoute(const void* pLeft, const void* pRight) {
  const SDataSharderRoute* pL = pLeft;
  const SDataSharderRoute* pR = pRight;
  if (pL->shardId == pR->shardId) {
    return 0;
  }
  return pL->shardId < pR->shardId ? -1 : 1;
}

static int32_t dsCompareInt32(const void* pLeft, const void* pRight) {
  const int32_t left = *(const int32_t*)pLeft;
  const int32_t right = *(const int32_t*)pRight;
  if (left == right) {
    return 0;
  }
  return left < right ? -1 : 1;
}

static SDataSharderOutput* dsSharderFindOutput(SDataSharderSink* pSink, int32_t shardId) {
  if (NULL == pSink || NULL == pSink->pOutputs) {
    return NULL;
  }
  for (int32_t i = 0; i < (int32_t)taosArrayGetSize(pSink->pOutputs); ++i) {
    SDataSharderOutput* pOutput = taosArrayGet(pSink->pOutputs, i);
    if (pOutput != NULL && pOutput->shardId == shardId) return pOutput;
  }
  return NULL;
}

/* Routed outputs are created in dense [0, outputCount) order; try the index before scanning. */
static inline SDataSharderOutput* dsSharderOutputById(SDataSharderSink* pSink, int32_t shardId) {
  if (pSink != NULL) {
    SDataSharderOutput* pOutput = (SDataSharderOutput*)dsArrayAt(pSink->pOutputs, shardId);
    if (pOutput != NULL && pOutput->shardId == shardId) {
      return pOutput;
    }
  }
  return dsSharderFindOutput(pSink, shardId);
}

static int32_t dsSharderEncodeBlock(const SInputData* pInput, bool dynamicSchema, int32_t outputCols,
                                    SDataSharderBlock* pBlock) {
  if (pInput == NULL || pInput->pData == NULL || pBlock == NULL) return TSDB_CODE_INVALID_PARA;
  int32_t numOfCols = blockDataGetNumOfCols(pInput->pData);
  if (!dynamicSchema && outputCols > 0 && outputCols < numOfCols) {
    /* A consumer's exchange descriptor is the producer's target list; the operator's reserved
     * tail slots stay inside the producing task. */
    numOfCols = outputCols;
  }
  int32_t len = dynamicSchema ? blockGetInternalEncodeSize(pInput->pData) : blockGetEncodeSize(pInput->pData);
  if (len <= 0) return len < 0 ? len : TSDB_CODE_QRY_INVALID_INPUT;
  pBlock->pData = taosMemoryMalloc(len);
  if (pBlock->pData == NULL) return terrno;
  int32_t encoded =
      dynamicSchema ? blockEncodeInternal(pInput->pData, pBlock->pData, len, numOfCols)
                    : blockEncode(pInput->pData, pBlock->pData, len, numOfCols);
  if (encoded < 0 || encoded > len) {
    int32_t code = encoded < 0 ? encoded : TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
    taosMemoryFreeClear(pBlock->pData);
    return code;
  }
  pBlock->dataLen = encoded;
  pBlock->numOfRows = pInput->pData->info.rows;
  pBlock->numOfCols = numOfCols;
  pBlock->cachedSize = encoded;
  return TSDB_CODE_SUCCESS;
}

static int32_t dsSharderEncodeSelectedRows(const SSDataBlock* pInputBlock, const int32_t* pRowIndexes,
                                           int32_t numOfRows, SDataSharderBlock* pBlock) {
  if (NULL == pInputBlock || NULL == pRowIndexes || numOfRows <= 0 || NULL == pBlock) {
    return TSDB_CODE_INVALID_PARA;
  }
  int32_t len = 0;
  int32_t code = blockGetEncodeMaxSizeOfSelectedRows(pInputBlock, numOfRows, &len);
  if (TSDB_CODE_SUCCESS != code) {
    return code;
  }
  pBlock->pData = taosMemoryMalloc(len);
  if (NULL == pBlock->pData) {
    return terrno;
  }
  int32_t encodedLen = 0;
  code = blockEncodeSelectedRows(pInputBlock, pBlock->pData, len, blockDataGetNumOfCols(pInputBlock), pRowIndexes,
                                 numOfRows, &encodedLen);
  if (TSDB_CODE_SUCCESS != code) {
    taosMemoryFreeClear(pBlock->pData);
    return TSDB_CODE_SUCCESS != code ? code : TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  }
  pBlock->dataLen = encodedLen;
  pBlock->numOfRows = numOfRows;
  pBlock->numOfCols = blockDataGetNumOfCols(pInputBlock);
  pBlock->cachedSize = encodedLen;
  return TSDB_CODE_SUCCESS;
}

/*
 * Copy the chosen rows of one block into a block of the same layout.
 *
 * This is the local-mode twin of dsSharderEncodeSelectedRows(): the consumer wants a block, not
 * bytes, so the rows are copied with the same primitive every merge operator uses. The rows are
 * taken one at a time with blockDataMergeNRows(..., 1) rather than as one memcpy because the
 * selected rows are not contiguous.
 *
 * `pBlock` may carry a borrowed block from the producing task's pool; anything else is allocated
 * from the input's own layout.
 */
static int32_t dsSharderCopySelectedRows(const SSDataBlock* pInputBlock, const int32_t* pRowIndexes, int32_t numOfRows,
                                         SDataSharderBlock* pBlock) {
  if (NULL == pInputBlock || NULL == pRowIndexes || numOfRows <= 0 || NULL == pBlock) {
    return TSDB_CODE_INVALID_PARA;
  }

  SSDataBlock* pNew = pBlock->pBlock;
  if (NULL == pNew) {
    int32_t code = createOneDataBlock(pInputBlock, false, &pNew);
    if (TSDB_CODE_SUCCESS != code) {
      return code;
    }
  }

  int32_t code = blockDataEnsureCapacity(pNew, (uint32_t)numOfRows);
  if (TSDB_CODE_SUCCESS != code) {
    blockDataDestroy(pNew);
    return code;
  }

  for (int32_t i = 0; i < numOfRows; ++i) {
    code = blockDataMergeNRows(pNew, pInputBlock, pRowIndexes[i], 1);
    if (TSDB_CODE_SUCCESS != code) {
      qError("%s failed to copy row, row:%d, rows:%d, code:%s", __func__, pRowIndexes[i], numOfRows, tstrerror(code));
      blockDataDestroy(pNew);
      return code;
    }
  }

  pBlock->pBlock = pNew;
  pBlock->numOfRows = numOfRows;
  pBlock->numOfCols = (int32_t)taosArrayGetSize(pNew->pDataBlock);
  pBlock->cachedSize = (int64_t)blockDataGetSize(pNew);
  return TSDB_CODE_SUCCESS;
}

/*
 * Copy a whole block into a block of the same layout.
 *
 * The copy is built by this sink and therefore owned by it: it is destroyed here when the put does
 * not complete, and by the consumer once it has been fetched.
 */
static int32_t dsSharderCopyBlock(const SSDataBlock* pInputBlock, SDataSharderBlock* pBlock) {
  if (NULL == pInputBlock || NULL == pBlock) {
    return TSDB_CODE_INVALID_PARA;
  }

  SSDataBlock* pNew = pBlock->pBlock;
  if (NULL == pNew) {
    int32_t code = createOneDataBlock(pInputBlock, true, &pNew);
    if (TSDB_CODE_SUCCESS != code) {
      return code;
    }
  } else {
    int32_t code = copyDataBlock(pNew, pInputBlock);
    if (TSDB_CODE_SUCCESS != code) {
      blockDataDestroy(pNew);
      return code;
    }
  }

  pBlock->pBlock = pNew;
  pBlock->numOfRows = (int32_t)pNew->info.rows;
  pBlock->numOfCols = (int32_t)taosArrayGetSize(pNew->pDataBlock);
  pBlock->cachedSize = (int64_t)blockDataGetSize(pNew);
  return TSDB_CODE_SUCCESS;
}

/* Producer-batched rows per staging block. Large enough to amortise the per-block builder work,
 * small enough that a stream's staged rows stay within a few hundred kilobytes. */
#define DS_SHARD_STAGE_ROWS 8192

static SDataSharderStream* dsSharderStreamFor(SDataSharderOutput* output, int32_t paraId) {
  if (output == NULL || paraId < 0) {
    return NULL;
  }
  return (SDataSharderStream*)dsArrayAt(output->pStreams, paraId);
}

/*
 * Every output owns one stream per producer, indexed by paraId. The whole set is created before
 * any producer can register (or, for dynamic shards, for the plan's upper bound), so the array is
 * never resized while a producer holds a stream pointer.
 */
static int32_t dsSharderCreateStreams(SDataSharderOutput* output, int32_t count) {
  if (count <= 0) {
    count = 1;
  }
  output->pStreams = taosArrayInit((size_t)count, sizeof(SDataSharderStream));
  if (output->pStreams == NULL) {
    return terrno;
  }
  for (int32_t i = 0; i < count; ++i) {
    SDataSharderStream stream = {.paraId = i};
    stream.pHead = taosMemoryCalloc(1, sizeof(SDataSharderPending));
    if (stream.pHead == NULL) {
      return terrno;
    }
    stream.pLast = stream.pHead;
    if (taosArrayPush(output->pStreams, &stream) == NULL) {
      taosMemoryFree(stream.pHead);
      return terrno;
    }
  }
  return TSDB_CODE_SUCCESS;
}

/* Release whatever payload a queued block entry still owns. */
static void dsSharderReleaseBlock(SDataSharderBlock* block) {
  if (block == NULL) {
    return;
  }
  taosMemoryFreeClear(block->pData);
  if (block->pSealed != NULL) {
    rbSealedDestroy(block->pSealed);
    block->pSealed = NULL;
  }
  if (block->pBlock != NULL) {
    qReturnHandoffBlockByIds(block->hasOrigin ? &block->origin : NULL, block->pBlock);
    block->pBlock = NULL;
  }
}

static void dsSharderStreamDestroy(SDataSharderStream* stream) {
  if (stream == NULL) {
    return;
  }
  /* Nodes the consumer never drained still own their payload; the head node does not (its block
   * was copied into the output queue when it was taken). */
  SDataSharderPending* node = stream->pHead == NULL ? NULL : stream->pHead->pNext;
  while (node != NULL) {
    SDataSharderPending* next = node->pNext;
    dsSharderReleaseBlock(&node->block);
    taosMemoryFree(node);
    node = next;
  }
  taosMemoryFree(stream->pHead);
  stream->pHead = NULL;
  stream->pLast = NULL;
  if (stream->pStaging != NULL) {
    blockDataDestroy(stream->pStaging);
    stream->pStaging = NULL;
  }
  if (stream->pBuilder != NULL) {
    rbDestroy(stream->pBuilder);
    stream->pBuilder = NULL;
  }
}

/*
 * Link one block onto the producer's stream. This is the producer's hot path and stays lock-free:
 * the producer is the only writer of the list, the consumer reads pHead->pNext with an acquire
 * load, and every node the consumer lets go of is already past its reach.
 */
static int32_t dsSharderStreamEnqueue(SDataSharderStream* stream, const SDataSharderBlock* block) {
  SDataSharderPending* node = taosMemoryMalloc(sizeof(*node));
  if (node == NULL) {
    return terrno;
  }
  node->block = *block;
  node->pNext = NULL;
  atomic_store_ptr(&stream->pLast->pNext, node);
  stream->pLast = node;
  return TSDB_CODE_SUCCESS;
}

/* Move every producer-queued block into the output's shared queue. The caller holds output->mutex;
 * this is the consumer side, and it preserves the queue the fetch protocol and the fan-out cursors
 * already work on. */
static int32_t dsSharderDrainStreamsLocked(SDataSharderOutput* output) {
  if (output == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  if (output->drainErr != 0) {
    return output->drainErr;
  }
  if (output->pStreams == NULL) {
    return TSDB_CODE_SUCCESS;
  }
  int32_t numOfStreams = (int32_t)taosArrayGetSize(output->pStreams);
  bool    any = true;
  while (any) {
    any = false;
    for (int32_t i = 0; i < numOfStreams; ++i) {
      SDataSharderStream* stream = taosArrayGet(output->pStreams, i);
      if (stream == NULL || stream->pHead == NULL) {
        continue;
      }
      SDataSharderPending* node = (SDataSharderPending*)atomic_load_ptr(&stream->pHead->pNext);
      if (node == NULL) {
        continue;
      }
      any = true;
      int32_t code = taosArrayEnsureCap(output->pBlocks, taosArrayGetSize(output->pBlocks) + 1);
      void*   slot = code == TSDB_CODE_SUCCESS ? taosArrayReserve(output->pBlocks, 1) : NULL;
      if (slot == NULL) {
        if (code == TSDB_CODE_SUCCESS) {
          code = terrno != 0 ? terrno : TSDB_CODE_OUT_OF_MEMORY;
        }
        output->drainErr = code;
        qError("%s failed to queue drained block, shard:%d, code:%s", __func__, output->shardId,
               tstrerror(code));
        return code;
      }
      TAOS_MEMCPY(slot, &node->block, sizeof(node->block));
      output->cachedBytes += (uint64_t)node->block.cachedSize;
      output->putRows += node->block.numOfRows;
      SDataSharderPending* previous = stream->pHead;
      stream->pHead = node;
      taosMemoryFree(previous);
    }
  }
  return TSDB_CODE_SUCCESS;
}

/* True while any producer stream still owns queued nodes the consumer has not moved yet. */
static bool dsSharderStreamsHavePending(const SDataSharderOutput* output) {
  if (output == NULL || output->pStreams == NULL) {
    return false;
  }
  for (int32_t i = 0; i < (int32_t)taosArrayGetSize(output->pStreams); ++i) {
    const SDataSharderStream* stream = taosArrayGet(output->pStreams, i);
    if (stream != NULL && stream->pHead != NULL &&
        atomic_load_ptr(&stream->pHead->pNext) != NULL) {
      return true;
    }
  }
  return false;
}

/*
 * The stream may report EOF only after every producer stream has been drained and no drain
 * failure remains latched. A failed transfer must never look like a successful end of data.
 */
static bool dsSharderOutputEnded(const SDataSharderSink* sink, const SDataSharderOutput* output) {
  if (output == NULL || output->drainErr != 0 || dsSharderStreamsHavePending(output)) {
    return false;
  }
  return output->shardEnd || dsSharderTaskEnded(sink);
}

static bool dsSharderStreamEnded(const SDataSharderStream* stream) {
  return stream != NULL && atomic_load_8((int8_t*)&stream->ended) != 0;
}

static bool dsSharderAllStreamsEnded(const SDataSharderOutput* output) {
  if (output->pStreams == NULL) {
    return false;
  }
  for (int32_t i = 0; i < (int32_t)taosArrayGetSize(output->pStreams); ++i) {
    const SDataSharderStream* stream = taosArrayGet(output->pStreams, i);
    if (!dsSharderStreamEnded(stream)) {
      return false;
    }
  }
  return true;
}

/* The staging block keeps its column layout across resets (type/bytes/slot id survive), while the
 * block-level metadata (group id, scan phase, ...) is reset, so the batch's own copy is what the
 * next block is compared against. */
static bool dsSharderStagingCompatible(const SDataSharderStream* stream, const SSDataBlock* pBlock,
                                       bool groupIdBatched) {
  const SDataBlockInfo* pInfo = &stream->batchInfo;
  /* A range sink feeds a sort, which orders rows by the sort key alone, so rows of different
   * groups may share a batch -- a supertable scan emits one block per subtable and every subtable
   * carries its own group id, which would otherwise force a flush per block and turn the sort's
   * input into tiny pieces. Every other sink keeps the group boundary intact. */
  if (!groupIdBatched && pInfo->id.groupId != pBlock->info.id.groupId) {
    return false;
  }
  if (pInfo->id.baseGId != pBlock->info.id.baseGId || pInfo->scanPhase != pBlock->info.scanPhase ||
      pInfo->blankFill != pBlock->info.blankFill || pInfo->scanFlag != pBlock->info.scanFlag) {
    return false;
  }
  const SSDataBlock* staging = stream->pStaging;
  int32_t            numOfCols = (int32_t)taosArrayGetSize(pBlock->pDataBlock);
  if (staging == NULL || numOfCols != (int32_t)taosArrayGetSize(staging->pDataBlock)) {
    return false;
  }
  for (int32_t i = 0; i < numOfCols; ++i) {
    const SColumnInfoData* a = (const SColumnInfoData*)dsArrayAt(staging->pDataBlock, i);
    const SColumnInfoData* b = (const SColumnInfoData*)dsArrayAt(pBlock->pDataBlock, i);
    if (a == NULL || b == NULL || a->info.type != b->info.type || a->info.bytes != b->info.bytes ||
        a->info.precision != b->info.precision || a->info.scale != b->info.scale || a->info.slotId != b->info.slotId) {
      return false;
    }
  }
  return true;
}

/*
 * Seal the stream's builder and queue its block. Ownership of the builder moves into the sealed
 * block, so the builder pointer is cleared without destroying it.
 */
static int32_t dsSharderStreamSealBuilder(SDataSharderStream* stream, SDataSharderOutput* output) {
  int32_t    shardId = output->shardId;
  if (stream->pBuilder == NULL || stream->builderRows <= 0) {
    return TSDB_CODE_SUCCESS;
  }
  SRBSealedBlock* pSealed = NULL;
  int32_t         code = rbSealWithRows(stream->pBuilder, stream->builderRows, &pSealed);
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed to seal result block, shard:%d, code:%s", __func__, shardId, tstrerror(code));
    /* A failed seal does not consume the builder; destroy it here so the stream does not lose the
     * only owner of its column chunks. */
    rbDestroy(stream->pBuilder);
    stream->pBuilder = NULL;
    stream->builderRows = 0;
    return code;
  }
  stream->pBuilder = NULL;
  stream->builderRows = 0;
  SDataSharderBlock block = {0};
  block.pSealed = pSealed;
  block.dataLen = pSealed->totalLen;
  block.numOfRows = pSealed->numOfRows;
  block.numOfCols = pSealed->numOfCols;
  block.cachedSize = pSealed->totalLen;
  code = dsSharderStreamEnqueue(stream, &block);
  if (code != TSDB_CODE_SUCCESS) {
    rbSealedDestroy(pSealed);
  } else {
    /* The backpressure sum reads this mirror; a block queued in a producer stream is as much
     * in-flight memory as one in the output queue. The consumer subtracts it on fetch. */
    (void)atomic_add_fetch_64(&output->cachedBytesAtomic, block.cachedSize);
    if (output->pSink != NULL) {
      (void)atomic_add_fetch_64(&output->pSink->enqueuedBlocks, 1);
    }
  }
  return code;
}

/* Turn the staged rows into queued blocks: append to the stream's builder (or encode the batch
 * directly when merging is off) and reset the staging block for the next batch. */
static int32_t dsSharderStreamFlush(SDataSharderStream* stream, SDataSharderOutput* output) {
  if (stream->pStaging == NULL || stream->stagingRows <= 0) {
    return TSDB_CODE_SUCCESS;
  }
  SSDataBlock* pStaging = stream->pStaging;
  pStaging->info.rows = (int64_t)stream->stagingRows;
  /* A reset block carries no block-level metadata; the batch's copy is what the builder and the
   * consumer must see. */
  pStaging->info.id = stream->batchInfo.id;
  pStaging->info.scanPhase = stream->batchInfo.scanPhase;
  pStaging->info.blankFill = stream->batchInfo.blankFill;
  pStaging->info.scanFlag = stream->batchInfo.scanFlag;
  pStaging->info.window = stream->batchInfo.window;

  int32_t code = TSDB_CODE_SUCCESS;
  if (output->mergeBytes > 0) {
    if (stream->pBuilder == NULL) {
      code = rbCreateWithCols(pStaging, output->dynamicSchema,
                              output->dynamicSchema || output->pSink == NULL ? 0 : output->pSink->outputColCount,
                              &stream->pBuilder);
      if (code != TSDB_CODE_SUCCESS) {
        qError("%s failed to create result block builder, shard:%d, code:%s", __func__, output->shardId,
               tstrerror(code));
      }
    }
    if (code == TSDB_CODE_SUCCESS) {
      code = rbAppend(stream->pBuilder, pStaging);
      if (code != TSDB_CODE_SUCCESS) {
        qError("%s failed to append block, shard:%d, code:%s", __func__, output->shardId, tstrerror(code));
      } else {
        stream->builderRows += stream->stagingRows;
        if (rbEstBytes(stream->pBuilder) >= (int64_t)output->mergeBytes) {
          code = dsSharderStreamSealBuilder(stream, output);
        }
      }
    }
  } else if (output->handoffBlocks) {
    /*
     * Handoff sink: the staged row batch goes out as a block pointer. The batch block is
     * sink-built and ownership moves to the queue; the stream allocates a fresh staging block
     * on its next append. The producer's input block was only copied from, so it can be refilled
     * as soon as this put returns.
     */
    SDataSharderBlock block = {0};
    block.pBlock = pStaging;
    block.ownsBlock = true;
    block.numOfRows = (int32_t)stream->stagingRows;
    block.numOfCols = (int32_t)taosArrayGetSize(pStaging->pDataBlock);
    block.cachedSize = (int64_t)blockDataGetMemorySize(pStaging);
    if (stream->hasOrigin) {
      block.origin = stream->origin;
      block.hasOrigin = true;
    }
    code = dsSharderStreamEnqueue(stream, &block);
    if (TSDB_CODE_SUCCESS == code) {
      (void)atomic_add_fetch_64(&output->cachedBytesAtomic, block.cachedSize);
      if (output->pSink != NULL) {
        (void)atomic_add_fetch_64(&output->pSink->enqueuedBlocks, 1);
      }
      stream->pStaging = NULL;
      stream->stagingRows = 0;
    }
    return code;
  } else {
    SDataSharderBlock block = {0};
    SInputData        input = {.pData = pStaging};
    code = dsSharderEncodeBlock(&input, output->dynamicSchema,
                                output->pSink == NULL ? 0 : output->pSink->outputColCount, &block);
    if (code == TSDB_CODE_SUCCESS) {
      code = dsSharderStreamEnqueue(stream, &block);
      if (code != TSDB_CODE_SUCCESS) {
        dsSharderReleaseBlock(&block);
      } else {
        (void)atomic_add_fetch_64(&output->cachedBytesAtomic, block.cachedSize);
        if (output->pSink != NULL) {
          (void)atomic_add_fetch_64(&output->pSink->enqueuedBlocks, 1);
        }
      }
    }
  }
  if (code == TSDB_CODE_SUCCESS) {
    blockDataReset(pStaging);
    stream->stagingRows = 0;
  }
  return code;
}

/* Queue a whole block from this producer into the stream, keeping any staged rows ahead of it. */
static int32_t dsSharderStreamAppendBlock(SDataSharderStream* stream, SDataSharderOutput* output,
                                          const SSDataBlock* pBlock) {
  if (pBlock == NULL || pBlock->info.rows <= 0) {
    return TSDB_CODE_SUCCESS;
  }
  int32_t code = dsSharderStreamFlush(stream, output);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }
  if (output->mergeBytes <= 0) {
    SDataSharderBlock block = {0};
    SInputData        input = {.pData = pBlock};
    code = dsSharderEncodeBlock(&input, output->dynamicSchema,
                                output->pSink == NULL ? 0 : output->pSink->outputColCount, &block);
    if (code == TSDB_CODE_SUCCESS) {
      code = dsSharderStreamEnqueue(stream, &block);
      if (code != TSDB_CODE_SUCCESS) {
        dsSharderReleaseBlock(&block);
      }
    }
    return code;
  }
  if (stream->pBuilder == NULL) {
    code = rbCreateWithCols(pBlock, output->dynamicSchema,
                            output->dynamicSchema || output->pSink == NULL ? 0 : output->pSink->outputColCount,
                            &stream->pBuilder);
    if (code != TSDB_CODE_SUCCESS) {
      qError("%s failed to create result block builder, shard:%d, code:%s", __func__, output->shardId,
             tstrerror(code));
      return code;
    }
  } else if (!rbBlockCompatible(stream->pBuilder, pBlock)) {
    code = dsSharderStreamSealBuilder(stream, output);
    if (code != TSDB_CODE_SUCCESS) {
      return code;
    }
    code = rbCreateWithCols(pBlock, output->dynamicSchema,
                            output->dynamicSchema || output->pSink == NULL ? 0 : output->pSink->outputColCount,
                            &stream->pBuilder);
    if (code != TSDB_CODE_SUCCESS) {
      qError("%s failed to create result block builder, shard:%d, code:%s", __func__, output->shardId,
             tstrerror(code));
      return code;
    }
  }
  code = rbAppend(stream->pBuilder, pBlock);
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed to append block, shard:%d, code:%s", __func__, output->shardId, tstrerror(code));
    return code;
  }
  stream->builderRows += pBlock->info.rows;
  if (rbEstBytes(stream->pBuilder) >= (int64_t)output->mergeBytes) {
    code = dsSharderStreamSealBuilder(stream, output);
  }
  return code;
}

/*
 * Make sure the stream can stage one more append of `rowCount` rows with this input block's
 * layout: roll to a fresh batch when the current one cannot take them, and (re)create the
 * staging block at its fixed capacity when there is none.
 *
 * The staging is sized once at DS_SHARD_STAGE_ROWS rows and a batch never grows past it: when
 * the next append would not fit, the batch is flushed (handed off) and a new one starts. Growing
 * into the next block instead reallocated -- and recopied -- the batch buffers mid-batch, a cost
 * paid on roughly every eighth append for no gain in batch size.
 *
 * A handoff sink can take a recycled block from the producer's pool: consumers return every
 * handed-off block there, and allocating a fresh staging block per flush instead would let the
 * pool grow while the allocator keeps asking the system for more (query memory exhausted at half
 * the table). The pool only holds this producer's output blocks, so their column layout matches
 * the staging layout; a mismatch (a different producer shape) is destroyed and replaced.
 */
static int32_t dsSharderStreamGrowStaging(SDataSharderStream* stream, int32_t extraRows, int32_t stageRows);

static int32_t dsSharderStreamEnsureStaging(SDataSharderStream* stream, SDataSharderOutput* output,
                                            const SSDataBlock* pBlock, int32_t rowCount) {
  int32_t code = TSDB_CODE_SUCCESS;
  if (stream->pStaging != NULL && !dsSharderStagingCompatible(stream, pBlock, output->groupIdBatched)) {
    code = dsSharderStreamFlush(stream, output);
    if (code != TSDB_CODE_SUCCESS) {
      return code;
    }
    /*
     * The flush hands the staging block away in handoff mode (pStaging becomes NULL); in copy
     * mode it is reset and reused. Whatever is left is incompatible with this block's layout.
     */
    if (stream->pStaging != NULL) {
      blockDataDestroy(stream->pStaging);
      stream->pStaging = NULL;
    }
  }
  if (stream->pStaging != NULL && stream->stagingRows > 0 &&
      (int64_t)stream->stagingRows + rowCount > (int64_t)stream->pStaging->info.capacity) {
    code = dsSharderStreamFlush(stream, output);
    if (code != TSDB_CODE_SUCCESS) {
      return code;
    }
  }
  if (stream->pStaging == NULL) {
    if (output->handoffBlocks && stream->ownerTask != NULL) {
      SSDataBlock* pRecycled = qGetHandoffBlock((qTaskInfo_t)stream->ownerTask);
      if (pRecycled != NULL) {
        bool layoutOk = pRecycled->pDataBlock != NULL &&
                        taosArrayGetSize(pRecycled->pDataBlock) == taosArrayGetSize(pBlock->pDataBlock);
        for (int32_t c = 0; layoutOk && c < (int32_t)taosArrayGetSize(pBlock->pDataBlock); ++c) {
          const SColumnInfoData* a = (const SColumnInfoData*)dsArrayAt(pRecycled->pDataBlock, c);
          const SColumnInfoData* b = (const SColumnInfoData*)dsArrayAt(pBlock->pDataBlock, c);
          layoutOk = a != NULL && b != NULL && a->info.type == b->info.type && a->info.bytes == b->info.bytes &&
                     a->info.precision == b->info.precision && a->info.scale == b->info.scale &&
                     a->info.slotId == b->info.slotId;
        }
        if (layoutOk) {
          stream->pStaging = pRecycled;
        } else {
          blockDataDestroy(pRecycled);
        }
      }
    }
    if (stream->pStaging == NULL) {
      code = createOneDataBlock(pBlock, false, &stream->pStaging);
      if (code != TSDB_CODE_SUCCESS) {
        return code;
      }
    }
    stream->batchInfo = pBlock->info;
    stream->stagingRows = 0;
    if ((int64_t)stream->pStaging->info.capacity < (int64_t)output->stageRows) {
      code = blockDataEnsureCapacity(stream->pStaging, (uint32_t)output->stageRows);
      if (code != TSDB_CODE_SUCCESS) {
        return code;
      }
    }
  }
  return dsSharderStreamGrowStaging(stream, rowCount, output->stageRows);
}

/*
 * Grow the staging capacity geometrically. blockDataEnsureCapacity allocates exactly the row
 * count it is given and copies the rows already staged, so asking for exactly
 * stagingRows + rowCount reallocated and recopied the whole batch on every append -- the cost
 * grew with the square of the append count, which is why more shards (fewer rows per append)
 * made the query dramatically slower.
 */
static int32_t dsSharderStreamGrowStaging(SDataSharderStream* stream, int32_t extraRows, int32_t stageRows) {
  int64_t need = stream->stagingRows + extraRows;
  if ((int64_t)stream->pStaging->info.capacity >= need) {
    return TSDB_CODE_SUCCESS;
  }
  uint32_t grown = stream->pStaging->info.capacity > 0 ? (uint32_t)stream->pStaging->info.capacity : 1024;
  uint32_t ceiling = (uint32_t)stageRows * 2;
  while ((int64_t)grown < need) {
    grown = grown < ceiling ? grown * 2 : ceiling;
    if (grown >= ceiling) {
      break;
    }
  }
  if ((int64_t)grown < need) {
    grown = (uint32_t)need;
  }
  return blockDataEnsureCapacity(stream->pStaging, grown);
}

/*
 * Clear the NULL bits of a fixed-width column for the contiguous row range [start, start + count).
 * The bitmap is MSB-first per byte; whole bytes in the middle are zeroed, the two edge bytes are
 * masked.
 */
static void dsSharderClearNullRange(char* bm, int64_t start, int64_t count) {
  int64_t firstByte = start >> 3;
  int64_t lastByte = (start + count - 1) >> 3;
  int64_t firstBit = start & 7;
  int64_t lastBit = (start + count - 1) & 7;
  if (firstByte == lastByte) {
    for (int64_t b = firstBit; b <= lastBit; ++b) {
      bm[firstByte] &= (char)(~(1u << (7 - b)));
    }
    return;
  }
  for (int64_t b = firstBit; b < 8; ++b) {
    bm[firstByte] &= (char)(~(1u << (7 - b)));
  }
  if (lastByte > firstByte + 1) {
    memset(bm + firstByte + 1, 0, (size_t)(lastByte - firstByte - 1));
  }
  for (int64_t b = 0; b <= lastBit; ++b) {
    bm[lastByte] &= (char)(~(1u << (7 - b)));
  }
}

/* Finish one staged append of `rowCount` rows: publish the new row count and flush a full batch. */
static int32_t dsSharderStreamStageDone(SDataSharderStream* stream, SDataSharderOutput* output, int32_t rowCount) {
  stream->stagingRows += rowCount;
  stream->pStaging->info.rows = stream->stagingRows;
  if (stream->stagingRows >= output->stageRows) {
    return dsSharderStreamFlush(stream, output);
  }
  return TSDB_CODE_SUCCESS;
}

/*
 * Copy the selected rows of an input block into the producer's staging block. Rows are batched
 * here instead of being appended to a shared builder per input block, so a supertable scan's many
 * tiny blocks pay one batch flush instead of one builder append per block and shard.
 *
 * This variant takes an explicit row-id list and is used when the selected rows are scattered.
 */
static int32_t dsSharderStreamAppendRows(SDataSharderStream* stream, SDataSharderOutput* output,
                                         const SSDataBlock* pBlock, const int32_t* rowIds, int32_t rowCount) {
  if (rowCount <= 0) {
    return TSDB_CODE_SUCCESS;
  }
  int32_t code = dsSharderStreamEnsureStaging(stream, output, pBlock, rowCount);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }
  /*
   * Copy the selected values column by column. A per-row block merge would call into the generic
   * column assign for every row of every tiny input block a supertable scan emits; hoisting the
   * type dispatch out of the loop leaves only a memcpy and a null-bit update per value.
   */
  int32_t numOfCols = (int32_t)taosArrayGetSize(pBlock->pDataBlock);
  int64_t dstRow = stream->stagingRows;
  for (int32_t c = 0; TSDB_CODE_SUCCESS == code && c < numOfCols; ++c) {
    const SColumnInfoData* src = (const SColumnInfoData*)dsArrayAt(pBlock->pDataBlock, c);
    SColumnInfoData*       dst = (SColumnInfoData*)dsArrayAt(stream->pStaging->pDataBlock, c);
    if (src == NULL || dst == NULL) {
      code = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
      break;
    }
    if (src->info.noData) {
      continue;
    }
    if (IS_VAR_DATA_TYPE(src->info.type)) {
      for (int32_t r = 0; r < rowCount; ++r) {
        int32_t row = rowIds[r];
        if (colDataIsNull_s(src, row)) {
          colDataSetNull_var(dst, (uint32_t)(dstRow + r));
          dst->hasNull = true;
        } else {
          code = colDataSetVal(dst, (uint32_t)(dstRow + r), colDataGetVarData(src, row), false);
          if (TSDB_CODE_SUCCESS != code) {
            break;
          }
        }
      }
      continue;
    }
    int32_t bytes = src->info.bytes;
    for (int32_t r = 0; r < rowCount; ++r) {
      int32_t row = rowIds[r];
      uint32_t dstPos = (uint32_t)(dstRow + r);
      if (src->hasNull && colDataIsNull_s(src, row)) {
        if (dst->nullbitmap != NULL) {
          colDataSetNull_f(dst->nullbitmap, dstPos);
        }
        dst->hasNull = true;
        continue;
      }
      TAOS_MEMCPY(dst->pData + (int64_t)dstPos * bytes, src->pData + (int64_t)row * bytes, bytes);
      if (dst->nullbitmap != NULL) {
        colDataClearNull_f(dst->nullbitmap, dstPos);
      }
    }
  }
  if (TSDB_CODE_SUCCESS != code) {
    return code;
  }
  return dsSharderStreamStageDone(stream, output, rowCount);
}

/*
 * Copy the contiguous rows [startRow, startRow + rowCount) of an input block into the producer's
 * staging block, one bulk copy per column.
 *
 * This is the range-sink path: consecutive rows of a scan block usually carry consecutive key
 * values and therefore land in the same shard, so routing them as a run moves whole stretches of
 * a column with a single memcpy instead of copying value by value.
 */
static bool dsSharderFixedHasNullRange(const SColumnInfoData* pCol, int32_t start, int32_t count);

static int32_t dsSharderStreamAppendRange(SDataSharderStream* stream, SDataSharderOutput* output,
                                          const SSDataBlock* pBlock, int32_t startRow, int32_t rowCount) {
  if (rowCount <= 0) {
    return TSDB_CODE_SUCCESS;
  }
  int32_t code = dsSharderStreamEnsureStaging(stream, output, pBlock, rowCount);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }
  int32_t numOfCols = (int32_t)taosArrayGetSize(pBlock->pDataBlock);
  int64_t dstRow = stream->stagingRows;
  for (int32_t c = 0; TSDB_CODE_SUCCESS == code && c < numOfCols; ++c) {
    const SColumnInfoData* src = (const SColumnInfoData*)dsArrayAt(pBlock->pDataBlock, c);
    SColumnInfoData*       dst = (SColumnInfoData*)dsArrayAt(stream->pStaging->pDataBlock, c);
    if (src == NULL || dst == NULL) {
      code = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
      break;
    }
    if (src->info.noData) {
      continue;
    }
    if (IS_VAR_DATA_TYPE(src->info.type)) {
      /* Variable-length payloads are not contiguous in the source; fall back to per-row copies. */
      for (int32_t r = 0; r < rowCount; ++r) {
        int32_t row = startRow + r;
        if (colDataIsNull_s(src, row)) {
          colDataSetNull_var(dst, (uint32_t)(dstRow + r));
          dst->hasNull = true;
        } else {
          code = colDataSetVal(dst, (uint32_t)(dstRow + r), colDataGetVarData(src, row), false);
          if (TSDB_CODE_SUCCESS != code) {
            break;
          }
        }
      }
      continue;
    }
    int32_t bytes = src->info.bytes;
    TAOS_MEMCPY(dst->pData + dstRow * bytes, src->pData + (int64_t)startRow * bytes, (int64_t)rowCount * bytes);
    if (dst->nullbitmap != NULL) {
      dsSharderClearNullRange(dst->nullbitmap, dstRow, rowCount);
    }
    if (src->hasNull && dsSharderFixedHasNullRange(src, startRow, rowCount)) {
      for (int32_t r = 0; r < rowCount; ++r) {
        if (colDataIsNull_s(src, startRow + r)) {
          if (dst->nullbitmap != NULL) {
            colDataSetNull_f(dst->nullbitmap, (uint32_t)(dstRow + r));
          }
          dst->hasNull = true;
        }
      }
    }
  }
  if (TSDB_CODE_SUCCESS != code) {
    return code;
  }
  return dsSharderStreamStageDone(stream, output, rowCount);
}

/* Flush everything the producer still holds for this shard and mark the stream finished. */
static int32_t dsSharderStreamFinish(SDataSharderStream* stream, SDataSharderOutput* output) {
  int32_t code = dsSharderStreamFlush(stream, output);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }
  code = dsSharderStreamSealBuilder(stream, output);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }
  atomic_store_8((int8_t*)&stream->ended, 1);
  return TSDB_CODE_SUCCESS;
}

/*
 * Finalise a routing fingerprint with the MurmurHash3 64-bit mixer. The raw group-key encodings
 * are highly structured (arithmetic timestamp or modulo sequences), so routing on their low bits
 * alone collapses every row onto a parity subset of the output shards: timestamps are even, the
 * odd multiplier preserves bit 0, and fingerprint % outputCount then only reaches half the shards.
 * Mixing all 64 bits before taking the modulus gives every shard an even share.
 */
static FORCE_INLINE uint64_t dsSharderMixFingerprint(uint64_t x) {
  x ^= x >> 33;
  x *= UINT64_C(0xff51afd7ed558ccd);
  x ^= x >> 33;
  x *= UINT64_C(0xc4ceb9fe1a85ec53);
  x ^= x >> 33;
  return x;
}

static uint64_t dsSharderGroupKeyFingerprint(const SDataSharderKeyPart* pParts, int32_t numParts) {
  uint64_t fingerprint = 0;
  for (int32_t i = 0; i < numParts; ++i) {
    const SDataSharderKeyPart* pPart = &pParts[i];
    fingerprint = fingerprint * UINT64_C(131) + (uint8_t)pPart->type;
    fingerprint = fingerprint * UINT64_C(131) + (pPart->isNull ? 0U : 1U);
    if (pPart->isNull) {
      continue;
    }

    fingerprint = fingerprint * UINT64_C(131) + (uint32_t)pPart->dataLen;
    if (!IS_VAR_DATA_TYPE(pPart->type)) {
      uint64_t value = 0;
      int32_t copyLen = pPart->dataLen < (int32_t)sizeof(value) ? pPart->dataLen : (int32_t)sizeof(value);
      TAOS_MEMCPY(&value, pPart->pData, copyLen);
      fingerprint = fingerprint * UINT64_C(131) + value;
    } else {
      int32_t sampleLen = pPart->dataLen < (int32_t)sizeof(uint64_t) ? pPart->dataLen : (int32_t)sizeof(uint64_t);
      uint64_t sample = 0;
      TAOS_MEMCPY(&sample, pPart->pData, sampleLen);
      fingerprint = fingerprint * UINT64_C(131) + sample;
      if (pPart->dataLen > sampleLen) {
        fingerprint = fingerprint * UINT64_C(131) + (uint8_t)pPart->pData[pPart->dataLen - 1];
      }
    }
  }
  return dsSharderMixFingerprint(fingerprint);
}

static bool dsSharderIsFixedNumericType(int8_t type) {
  switch (type) {
    case TSDB_DATA_TYPE_TINYINT:
    case TSDB_DATA_TYPE_SMALLINT:
    case TSDB_DATA_TYPE_INT:
    case TSDB_DATA_TYPE_BIGINT:
    case TSDB_DATA_TYPE_FLOAT:
    case TSDB_DATA_TYPE_DOUBLE:
    case TSDB_DATA_TYPE_UTINYINT:
    case TSDB_DATA_TYPE_USMALLINT:
    case TSDB_DATA_TYPE_UINT:
    case TSDB_DATA_TYPE_UBIGINT:
      return true;
    default:
      return false;
  }
}

static int32_t dsSharderLoadNumericFingerprint(const SColumnInfoData* pColumn, int32_t row, uint64_t* pFingerprint,
                                               bool* pKeyNull) {
  if (NULL == pColumn || NULL == pFingerprint || NULL == pKeyNull || row < 0 ||
      !dsSharderIsFixedNumericType(pColumn->info.type) ||
      pColumn->info.bytes <= 0 || pColumn->info.bytes > (int32_t)sizeof(uint64_t)) {
    return TSDB_CODE_INVALID_PARA;
  }
  *pKeyNull = colDataIsNull_s(pColumn, row);
  if (*pKeyNull) {
    *pFingerprint = dsSharderMixFingerprint(UINT64_C(0x9e3779b97f4a7c15) ^ (uint64_t)(uint8_t)pColumn->info.type);
    return TSDB_CODE_SUCCESS;
  }
  const char* pData = colDataGetData(pColumn, row);
  if (NULL == pColumn->pData || NULL == pData) {
    return TSDB_CODE_QRY_INVALID_INPUT;
  }
  uint64_t value = 0;
  TAOS_MEMCPY(&value, pData, pColumn->info.bytes);
  *pFingerprint = dsSharderMixFingerprint((value ^ (uint64_t)(uint8_t)pColumn->info.type) *
                                          UINT64_C(0x9e3779b185ebca87));
  return TSDB_CODE_SUCCESS;
}

static int32_t dsSharderLoadGroupKeyParts(const int16_t* pKeySlots, int32_t keyCount, const SSDataBlock* pBlock,
                                          int32_t row, SDataSharderKeyPart* pParts, uint64_t* pFingerprint) {
  if (NULL == pKeySlots || keyCount <= 0 || NULL == pBlock || NULL == pParts || NULL == pFingerprint || row < 0 ||
      row >= pBlock->info.rows) {
    return TSDB_CODE_INVALID_PARA;
  }

  for (int32_t i = 0; i < keyCount; ++i) {
    int16_t slotId = pKeySlots[i];
    if (slotId < 0 || slotId >= taosArrayGetSize(pBlock->pDataBlock)) {
      qError("%s invalid group-key slot, slot:%d, columns:%d", __func__, slotId,
             (int32_t)taosArrayGetSize(pBlock->pDataBlock));
      return TSDB_CODE_QRY_INVALID_INPUT;
    }
    const SColumnInfoData* pColumn = taosArrayGet(pBlock->pDataBlock, slotId);
    if (NULL == pColumn) {
      qError("%s missing group-key column, slot:%d", __func__, slotId);
      return TSDB_CODE_QRY_INVALID_INPUT;
    }

    SDataSharderKeyPart* pPart = &pParts[i];
    pPart->pData = NULL;
    pPart->dataLen = 0;
    pPart->type = pColumn->info.type;
    bool isNull = colDataIsNull_s(pColumn, row);
    pPart->isNull = isNull;
    if (isNull) {
      continue;
    }
    if (NULL == pColumn->pData || pColumn->info.bytes <= 0) {
      qError("%s invalid non-null group-key data, slot:%d, bytes:%d", __func__, slotId, pColumn->info.bytes);
      return TSDB_CODE_QRY_INVALID_INPUT;
    }

    const char* pData = colDataGetData(pColumn, row);
    int32_t dataLen = pColumn->info.bytes;
    if (IS_VAR_DATA_TYPE(pColumn->info.type)) {
      if (pColumn->varmeta.offset[row] < 0 || pColumn->varmeta.offset[row] >= pColumn->varmeta.length) {
        qError("%s invalid variable group-key offset, slot:%d, row:%d", __func__, slotId, row);
        return TSDB_CODE_QRY_INVALID_INPUT;
      }
      if (pColumn->info.type == TSDB_DATA_TYPE_JSON) {
        dataLen = getJsonValueLen(pData);
      } else if (IS_STR_DATA_BLOB(pColumn->info.type)) {
        dataLen = blobDataTLen(pData);
      } else {
        dataLen = varDataTLen(pData);
      }
      if (dataLen <= 0 || dataLen > pColumn->varmeta.length - pColumn->varmeta.offset[row]) {
        qError("%s invalid variable group-key length, slot:%d, row:%d, len:%d", __func__, slotId, row, dataLen);
        return TSDB_CODE_QRY_INVALID_INPUT;
      }
    }
    pPart->pData = pData;
    pPart->dataLen = dataLen;
  }
  *pFingerprint = dsSharderGroupKeyFingerprint(pParts, keyCount);
  return TSDB_CODE_SUCCESS;
}

static bool dsSharderGroupKeyPartsEqual(const int16_t* pKeySlots, int32_t keyCount, const SSDataBlock* pBlock,
                                        const SDataSharderKeyPart* pParts, int32_t representativeRow) {
  for (int32_t i = 0; i < keyCount; ++i) {
    const SColumnInfoData* pColumn = taosArrayGet(pBlock->pDataBlock, pKeySlots[i]);
    if (pColumn == NULL || colDataIsNull_s(pColumn, representativeRow) != pParts[i].isNull) return false;
    if (pParts[i].isNull) continue;

    const char* pRepresentative = colDataGetData(pColumn, representativeRow);
    if (pRepresentative == NULL || pParts[i].pData == NULL) return false;
    int32_t representativeLen = pColumn->info.bytes;
    if (IS_VAR_DATA_TYPE(pColumn->info.type)) {
      if (pColumn->varmeta.offset[representativeRow] < 0 ||
          pColumn->varmeta.offset[representativeRow] >= pColumn->varmeta.length) {
        return false;
      }
      if (pColumn->info.type == TSDB_DATA_TYPE_JSON) {
        representativeLen = getJsonValueLen(pRepresentative);
      } else if (IS_STR_DATA_BLOB(pColumn->info.type)) {
        representativeLen = blobDataTLen(pRepresentative);
      } else {
        representativeLen = varDataTLen(pRepresentative);
      }
    }
    if (representativeLen != pParts[i].dataLen ||
        memcmp(pParts[i].pData, pRepresentative, pParts[i].dataLen) != 0) {
      return false;
    }
  }
  return true;
}

static int32_t dsSharderSplitGroupBlock(SDataSharderSink* pSink, int32_t paraId, const SInputData* pInput,
                                        SArray* pTargets, SDataSharderBlock* pBlocks) {
  const SSDataBlock* pInputBlock = pInput->pData;
  const bool localBlockExchange = pSink->localBlockExchange;
  int32_t outputCount = (int32_t)taosArrayGetSize(pSink->pOutputs);
  int32_t keyCount = (int32_t)taosArrayGetSize(pSink->pGroupKeySlots);
  const int16_t* pKeySlots = (const int16_t*)TARRAY_DATA(pSink->pGroupKeySlots);
  const SColumnInfoData* pNumericColumn = NULL;
  bool numericFast = false;
  if (keyCount == 1 && pKeySlots[0] >= 0 && pKeySlots[0] < taosArrayGetSize(pInputBlock->pDataBlock)) {
    pNumericColumn = taosArrayGet(pInputBlock->pDataBlock, pKeySlots[0]);
    numericFast = pNumericColumn != NULL && dsSharderIsFixedNumericType(pNumericColumn->info.type);
  }
  size_t cacheCapacity = 1;
  size_t wantedCapacity = (size_t)pInputBlock->info.rows * 2U;
  SArray** pShardRows = taosMemoryCalloc(outputCount, sizeof(*pShardRows));
  SDataSharderKeyPart* pKeyParts = numericFast ? NULL : taosMemoryMalloc((size_t)keyCount * sizeof(*pKeyParts));
  while (cacheCapacity < wantedCapacity && cacheCapacity <= SIZE_MAX / 2U) cacheCapacity <<= 1U;
  if (cacheCapacity < wantedCapacity || cacheCapacity > SIZE_MAX / sizeof(SDataSharderGroupCacheEntry)) {
    taosMemoryFree(pKeyParts);
    pKeyParts = NULL;
    cacheCapacity = 0;
  }
  SDataSharderGroupCacheEntry* pCache = cacheCapacity == 0 ? NULL : taosMemoryCalloc(cacheCapacity, sizeof(*pCache));
  int32_t code = TSDB_CODE_SUCCESS;
  if (NULL == pShardRows || (!numericFast && NULL == pKeyParts) || NULL == pCache) {
    code = terrno;
    goto _return;
  }

  // Route and append each row in one pass. The cache prevents repeated hashing
  // for the same partition value, while each shard owns its row-index array.
  for (int32_t row = 0; row < pInputBlock->info.rows; ++row) {
    uint64_t fingerprint = 0;
    bool keyNull = false;
    if (numericFast) {
      code = dsSharderLoadNumericFingerprint(pNumericColumn, row, &fingerprint, &keyNull);
    } else {
      code = dsSharderLoadGroupKeyParts(pKeySlots, keyCount, pInputBlock, row, pKeyParts, &fingerprint);
    }
    if (TSDB_CODE_SUCCESS != code) goto _return;
    size_t cacheSlot = (size_t)fingerprint & (cacheCapacity - 1U);
    int32_t shardId = -1;
    for (size_t probe = 0; probe < cacheCapacity; ++probe) {
      SDataSharderGroupCacheEntry* pEntry = &pCache[cacheSlot];
      if (!pEntry->occupied) {
        shardId = (int32_t)(fingerprint % (uint64_t)outputCount);
        pEntry->fingerprint = fingerprint;
        pEntry->row = row;
        pEntry->shardId = shardId;
        pEntry->numericKey = numericFast;
        pEntry->keyNull = keyNull;
        pEntry->occupied = true;
        break;
      }
      if (pEntry->fingerprint == fingerprint &&
          ((numericFast && pEntry->numericKey && pEntry->keyNull == keyNull) ||
           (!numericFast && !pEntry->numericKey &&
            dsSharderGroupKeyPartsEqual(pKeySlots, keyCount, pInputBlock, pKeyParts, pEntry->row)))) {
        shardId = pEntry->shardId;
        break;
      }
      cacheSlot = (cacheSlot + 1U) & (cacheCapacity - 1U);
    }
    if (shardId < 0) {
      shardId = (int32_t)(fingerprint % (uint64_t)outputCount);
    }
    if (NULL == pShardRows[shardId]) {
      pShardRows[shardId] = taosArrayInit(8, sizeof(int32_t));
      if (NULL == pShardRows[shardId]) {
        code = terrno;
        goto _return;
      }
      if (NULL == taosArrayPush(pTargets, &shardId)) {
        code = terrno;
        goto _return;
      }
    }
    if (NULL == taosArrayPush(pShardRows[shardId], &row)) {
      code = terrno;
      goto _return;
    }
  }
  for (int32_t i = 0; i < taosArrayGetSize(pTargets); ++i) {
    const int32_t shardId = *(const int32_t*)taosArrayGet(pTargets, i);
    SArray* rows = pShardRows[shardId];
    if (localBlockExchange) {
      // A local-block fan-out hands out blocks, not bytes. Each shard gets a block of its own: the
      // input belongs to the producer and is about to be handed on whole, so it can never be
      // written into or shared.
      code = dsSharderCopySelectedRows(pInputBlock, (const int32_t*)TARRAY_DATA(rows), taosArrayGetSize(rows),
                                       &pBlocks[i]);
      pBlocks[i].ownsBlock = TSDB_CODE_SUCCESS == code;
    } else {
      // The selected rows are batched in the producer's stream for this shard; no per-put entry
      // is built and no lock is taken.
      SDataSharderOutput* output = dsSharderFindOutput(pSink, shardId);
      SDataSharderStream* stream = dsSharderStreamFor(output, paraId);
      if (output == NULL || stream == NULL) {
        code = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
      } else {
        code = dsSharderStreamAppendRows(stream, output, pInputBlock, (const int32_t*)TARRAY_DATA(rows),
                                         taosArrayGetSize(rows));
      }
    }
    if (TSDB_CODE_SUCCESS != code) goto _return;
    // The put backpressure sums cachedSize; a local block needs its footprint where an encoded
    // entry has its byte length.
    if (pBlocks[i].pBlock != NULL) {
      pBlocks[i].cachedSize = (int64_t)blockDataGetMemorySize(pBlocks[i].pBlock);
    }
  }

_return:
  if (pShardRows != NULL) {
    for (int32_t shardId = 0; shardId < outputCount; ++shardId) {
      taosArrayDestroy(pShardRows[shardId]);
    }
  }
  taosMemoryFree(pShardRows);
  taosMemoryFree(pCache);
  taosMemoryFree(pKeyParts);
  return code;
}

/*
 * OUTPUT_SHARD_RANGE: encode the sort-key value of one row into the order-preserving int64
 * domain used by the boundary table. Integers and timestamps encode as themselves and rely on
 * dsSharderRangeFindShardRaw's signed-order mapping; DOUBLE goes through the IEEE mapping (flip
 * every bit for negatives, flip the sign bit otherwise), so an unsigned compare orders the
 * original values.
 */
static bool dsSharderRangeEncodeValue(const SColumnInfoData* pColumn, int32_t row, uint64_t* pKey, bool* pNull) {
  if (pColumn == NULL || pKey == NULL || pNull == NULL) return false;
  *pNull = colDataIsNull_s(pColumn, row);
  if (*pNull) {
    *pKey = 0;
    return true;
  }
  const char* pData = colDataGetData(pColumn, row);
  if (pData == NULL) return false;
  switch (pColumn->info.type) {
    case TSDB_DATA_TYPE_TINYINT:   { int8_t v;  TAOS_MEMCPY(&v, pData, sizeof(v));  *pKey = (uint64_t)(int64_t)v; break; }
    case TSDB_DATA_TYPE_SMALLINT:  { int16_t v; TAOS_MEMCPY(&v, pData, sizeof(v));  *pKey = (uint64_t)(int64_t)v; break; }
    case TSDB_DATA_TYPE_INT:       { int32_t v; TAOS_MEMCPY(&v, pData, sizeof(v));  *pKey = (uint64_t)(int64_t)v; break; }
    case TSDB_DATA_TYPE_BIGINT:
    case TSDB_DATA_TYPE_TIMESTAMP: { int64_t v; TAOS_MEMCPY(&v, pData, sizeof(v));  *pKey = (uint64_t)v; break; }
    case TSDB_DATA_TYPE_UTINYINT:  { uint8_t v;  TAOS_MEMCPY(&v, pData, sizeof(v));  *pKey = (uint64_t)v; break; }
    case TSDB_DATA_TYPE_USMALLINT: { uint16_t v; TAOS_MEMCPY(&v, pData, sizeof(v));  *pKey = (uint64_t)v; break; }
    case TSDB_DATA_TYPE_UINT:      { uint32_t v; TAOS_MEMCPY(&v, pData, sizeof(v));  *pKey = (uint64_t)v; break; }
    case TSDB_DATA_TYPE_UBIGINT:   { uint64_t v; TAOS_MEMCPY(&v, pData, sizeof(v));  *pKey = v; break; }
    case TSDB_DATA_TYPE_FLOAT: {
      float f;
      TAOS_MEMCPY(&f, pData, sizeof(f));
      uint32_t bits;
      TAOS_MEMCPY(&bits, &f, sizeof(bits));
      uint64_t mapped = (bits & 0x80000000U) ? (~(uint64_t)bits & 0xffffffffULL) : ((uint64_t)bits | 0x80000000ULL);
      *pKey = mapped << 32;
      break;
    }
    case TSDB_DATA_TYPE_DOUBLE: {
      double d;
      TAOS_MEMCPY(&d, pData, sizeof(d));
      uint64_t bits;
      TAOS_MEMCPY(&bits, &d, sizeof(bits));
      *pKey = (bits & 0x8000000000000000ULL) ? ~bits : (bits | 0x8000000000000000ULL);
      break;
    }
    default:
      return false;
  }
  return true;
}

/*
 * Signed integer range keys are stored as their two's-complement bit pattern while the boundary
 * table is compared with an unsigned ordering (the DOUBLE/FLOAT encodings reserve the full
 * unsigned range).  Mapping a signed key to the unsigned order space is a sign-bit flip; for
 * unsigned integers and the IEEE float/double encodings the raw value is already ordered.
 */
static inline bool dsSharderRangeSignedOrder(int8_t keyType) {
  switch (keyType) {
    case TSDB_DATA_TYPE_TINYINT:
    case TSDB_DATA_TYPE_SMALLINT:
    case TSDB_DATA_TYPE_INT:
    case TSDB_DATA_TYPE_BIGINT:
    case TSDB_DATA_TYPE_TIMESTAMP:
      return true;
    default:
      return false;
  }
}

static inline uint64_t dsSharderRangeOrderKey(uint64_t key, bool signedOrder) {
  return signedOrder ? (key ^ 0x8000000000000000ULL) : key;
}

static inline int32_t dsSharderRangeFindShardRaw(const int64_t* pBounds, int32_t count, uint64_t key,
                                                  int32_t hint, bool signedOrder) {
  uint64_t orderKey = dsSharderRangeOrderKey(key, signedOrder);
  if (hint >= 0 && hint <= count) {
    uint64_t lower = hint == 0 ? 0 : dsSharderRangeOrderKey((uint64_t)pBounds[hint - 1], signedOrder);
    uint64_t upper = hint == count ? UINT64_MAX
                                   : dsSharderRangeOrderKey((uint64_t)pBounds[hint], signedOrder);
    if (orderKey >= lower && (hint == count || orderKey < upper)) {
      return hint;
    }
  }
  int32_t lo = 0;
  int32_t hi = count;
  while (lo < hi) {
    int32_t mid = lo + (hi - lo) / 2;
    if (orderKey < dsSharderRangeOrderKey((uint64_t)pBounds[mid], signedOrder)) {
      hi = mid;
    } else {
      lo = mid + 1;
    }
  }
  return lo;
}

#if defined(BUILD_TEST)
/* Test hook for the signed/unsigned range-key ordering contract. */
int32_t dsTestRangeFindShard(const int64_t* pBounds, int32_t count, uint64_t key, int32_t hint, int8_t keyType) {
  return dsSharderRangeFindShardRaw(pBounds, count, key, hint, dsSharderRangeSignedOrder(keyType));
}
#endif

/* Route one run of consecutive rows to its shard. */
/* Probe the actual null bitmap of a fixed-width column over [start, start + count). */
static bool dsSharderFixedHasNullRange(const SColumnInfoData* pCol, int32_t start, int32_t count) {
  if (pCol == NULL || !pCol->hasNull) {
    return false;
  }
  if (IS_VAR_DATA_TYPE(pCol->info.type)) {
    return true;
  }
  if (pCol->nullbitmap == NULL) {
    return false;
  }
  const unsigned char* bm = (const unsigned char*)pCol->nullbitmap;
  int32_t              end = start + count;
  int32_t              b = start >> 3;
  int32_t              lastB = (end - 1) >> 3;
  if (b == lastB) {
    int32_t lo = start & 7;
    int32_t hi = ((end - 1) & 7);
    unsigned char mask = (unsigned char)((0xFFu << (7 - hi)) & (0xFFu >> lo));
    return (bm[b] & mask) != 0;
  }
  if ((bm[b] & (unsigned char)(0xFFu >> (start & 7))) != 0) {
    return true;
  }
  for (int32_t i = b + 1; i < lastB; ++i) {
    if (bm[i] != 0) {
      return true;
    }
  }
  int32_t hi = ((end - 1) & 7);
  unsigned char mask = (unsigned char)(0xFFu << (7 - hi));
  return (bm[lastB] & mask) != 0;
}

static int32_t dsSharderRouteRows(SDataSharderSink* pSink, int32_t paraId, const SInputData* pInput,
                                  int32_t shardId, const int32_t* rowIds, int32_t rowCount) {
  SDataSharderOutput* output = dsSharderOutputById(pSink, shardId);
  SDataSharderStream* stream = dsSharderStreamFor(output, paraId);
  if (output == NULL || stream == NULL) {
    return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  }
  if (pInput->pOrigin != NULL) {
    stream->origin = *pInput->pOrigin;
    stream->hasOrigin = true;
  }
  stream->ownerTask = pInput->pTask;
  int32_t offset = 0;
  while (offset < rowCount) {
    int32_t room = rowCount - offset;
    if (output->stageRows > 0) {
      int64_t left = (int64_t)output->stageRows - stream->stagingRows;
      if (left <= 0) {
        int32_t code = dsSharderStreamFlush(stream, output);
        if (code != TSDB_CODE_SUCCESS) return code;
        left = output->stageRows;
      }
      if (left < room) room = (int32_t)left;
    }
    int32_t code = dsSharderStreamAppendRows(stream, output, pInput->pData, rowIds + offset, room);
    if (code != TSDB_CODE_SUCCESS) return code;
    offset += room;
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t dsSharderRouteRun(SDataSharderSink* pSink, int32_t paraId, const SInputData* pInput,
                                 int32_t shardId, int32_t runStart, int32_t runRows) {
  SDataSharderOutput* output = dsSharderOutputById(pSink, shardId);
  SDataSharderStream* stream = dsSharderStreamFor(output, paraId);
  if (output == NULL || stream == NULL) {
    return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  }
  if (pInput->pOrigin != NULL) {
    stream->origin = *pInput->pOrigin;
    stream->hasOrigin = true;
  }
  stream->ownerTask = pInput->pTask;
  return dsSharderStreamAppendRange(stream, output, pInput->pData, runStart, runRows);
}

/*
 * Route one input block's rows into the output shards' streams by key value.
 *
 * Rows are handled as runs: every row is classified, but the rows only move when the shard
 * changes, and each run of consecutive rows moves in one bulk copy per column. A scan emits rows
 * in key order and therefore mostly in shard order too, so a block is usually one or two runs;
 * the per-row scatter path this replaces copied every value through a row-id indirection for the
 * same result.
 *
 * A run that has to go back to an earlier shard (unordered input) is still handled correctly: its
 * rows are appended to that shard's own stream in order, which is all the shard needs.
 */
static int32_t dsSharderSplitRangeBlock(SDataSharderSink* pSink, int32_t paraId, const SInputData* pInput) {
  const SSDataBlock* pInputBlock = pInput->pData;
  int32_t outputCount = (int32_t)taosArrayGetSize(pSink->pOutputs);
  if (pSink->rangeKeySlot < 0 || pSink->rangeKeySlot >= taosArrayGetSize(pInputBlock->pDataBlock) ||
      pSink->pRangeBounds == NULL || taosArrayGetSize(pSink->pRangeBounds) != outputCount - 1) {
    qError("%s invalid range contract, slot:%d, bounds:%d, outputs:%d", __func__, pSink->rangeKeySlot,
           pSink->pRangeBounds == NULL ? -1 : (int32_t)taosArrayGetSize(pSink->pRangeBounds), outputCount);
    return TSDB_CODE_QRY_INVALID_INPUT;
  }
  const SColumnInfoData* pColumn = taosArrayGet(pInputBlock->pDataBlock, pSink->rangeKeySlot);
  if (pColumn == NULL) {
    return TSDB_CODE_QRY_INVALID_INPUT;
  }
  int32_t rows = (int32_t)pInputBlock->info.rows;
  if (rows <= 0) {
    return TSDB_CODE_SUCCESS;
  }

  const int32_t  nBounds = (int32_t)taosArrayGetSize(pSink->pRangeBounds);
  const int64_t* pBounds = nBounds > 0 ? (const int64_t*)taosArrayGet(pSink->pRangeBounds, 0) : NULL;
  /* A key column with no NULLs skips the per-row NULL probe entirely. */
  const bool   keyNoNull = pColumn->pData != NULL && !dsSharderFixedHasNullRange(pColumn, 0, rows);
  const int8_t keyType = pColumn->info.type;
  const bool   signedOrder = dsSharderRangeSignedOrder(keyType);

  int32_t code = TSDB_CODE_SUCCESS;
  int32_t runShard = -1;
  int32_t runStart = 0;

#define DS_ROUTE_RUNS(KEY_AT)                                                                    \
  for (int32_t row = 0; row < rows; ++row) {                                                     \
    int32_t shardId = dsSharderRangeFindShardRaw(pBounds, nBounds, (KEY_AT), runShard, signedOrder); \
    if (shardId < 0 || shardId >= outputCount) {                                                 \
      return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;                                              \
    }                                                                                            \
    if (row == 0) {                                                                              \
      runShard = shardId;                                                                        \
      continue;                                                                                  \
    }                                                                                            \
    if (shardId == runShard) {                                                                   \
      continue;                                                                                  \
    }                                                                                            \
    code = dsSharderRouteRun(pSink, paraId, pInput, runShard, runStart, row - runStart);         \
    if (TSDB_CODE_SUCCESS != code) {                                                             \
      return code;                                                                               \
    }                                                                                            \
    runShard = shardId;                                                                          \
    runStart = row;                                                                              \
  }

  if (keyNoNull && keyType == TSDB_DATA_TYPE_INT) {
    const int32_t* pVals = (const int32_t*)pColumn->pData;
    DS_ROUTE_RUNS((uint64_t)(int64_t)pVals[row]);
  } else if (keyNoNull && (keyType == TSDB_DATA_TYPE_BIGINT || keyType == TSDB_DATA_TYPE_TIMESTAMP)) {
    const int64_t* pVals = (const int64_t*)pColumn->pData;
    DS_ROUTE_RUNS((uint64_t)pVals[row]);
  } else if (keyNoNull && keyType == TSDB_DATA_TYPE_DOUBLE) {
    /* Scan rows arrive in timestamp order while the range key is arbitrary, so most
     * blocks scatter into many one-row runs. Classify the block once and, for a
     * scattered block, hand each shard all of its rows in one staged append instead
     * of paying the staging checks and row metadata update once per row. */
    int32_t* shardIds = taosMemoryMalloc((size_t)rows * sizeof(int32_t));
    if (shardIds == NULL) return terrno;
    const double* pVals = (const double*)pColumn->pData;
    int32_t       prevShard = -1;
    int32_t       runs = 0;
    for (int32_t row = 0; row < rows; ++row) {
      double   d = pVals[row];
      uint64_t bits = 0;
      memcpy(&bits, &d, sizeof(bits));
      uint64_t key = (bits & 0x8000000000000000ULL) ? ~bits : (bits | 0x8000000000000000ULL);
      int32_t shardId = dsSharderRangeFindShardRaw(pBounds, nBounds, key, prevShard, signedOrder);
      if (shardId < 0 || shardId >= outputCount) {
        taosMemoryFree(shardIds);
        return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
      }
      shardIds[row] = shardId;
      if (shardId != prevShard) {
        ++runs;
        prevShard = shardId;
      }
    }
    if ((int64_t)runs * 4 > (int64_t)rows) {
      int32_t* counts = taosMemoryCalloc((size_t)outputCount, sizeof(int32_t));
      int32_t* offsets = taosMemoryMalloc((size_t)outputCount * sizeof(int32_t));
      int32_t* rowIds = taosMemoryMalloc((size_t)rows * sizeof(int32_t));
      if (counts == NULL || offsets == NULL || rowIds == NULL) {
        taosMemoryFree(counts);
        taosMemoryFree(offsets);
        taosMemoryFree(rowIds);
        taosMemoryFree(shardIds);
        return terrno != 0 ? terrno : TSDB_CODE_OUT_OF_MEMORY;
      }
      for (int32_t row = 0; row < rows; ++row) counts[shardIds[row]]++;
      int32_t sum = 0;
      for (int32_t shardId = 0; shardId < outputCount; ++shardId) {
        offsets[shardId] = sum;
        sum += counts[shardId];
      }
      int32_t* pos = counts;
      for (int32_t shardId = 0; shardId < outputCount; ++shardId) pos[shardId] = offsets[shardId];
      for (int32_t row = 0; row < rows; ++row) {
        int32_t shardId = shardIds[row];
        rowIds[pos[shardId]++] = row;
      }
      for (int32_t shardId = 0; shardId < outputCount; ++shardId) {
        int32_t count = pos[shardId] - offsets[shardId];
        if (count > 0) {
          code = dsSharderRouteRows(pSink, paraId, pInput, shardId, rowIds + offsets[shardId], count);
          if (code != TSDB_CODE_SUCCESS) break;
        }
      }
      taosMemoryFree(counts);
      taosMemoryFree(offsets);
      taosMemoryFree(rowIds);
      taosMemoryFree(shardIds);
      return code;
    }
    int32_t runStart = 0;
    int32_t runShard = shardIds[0];
    for (int32_t row = 1; row < rows; ++row) {
      if (shardIds[row] != runShard) {
        code = dsSharderRouteRun(pSink, paraId, pInput, runShard, runStart, row - runStart);
        if (code != TSDB_CODE_SUCCESS) {
          taosMemoryFree(shardIds);
          return code;
        }
        runShard = shardIds[row];
        runStart = row;
      }
    }
    code = dsSharderRouteRun(pSink, paraId, pInput, runShard, runStart, rows - runStart);
    taosMemoryFree(shardIds);
    return code;
  } else {
    for (int32_t row = 0; row < rows; ++row) {
      uint64_t key = 0;
      bool     isNull = false;
      if (!dsSharderRangeEncodeValue(pColumn, row, &key, &isNull)) {
        qError("%s unsupported or unreadable range key, slot:%d, row:%d, type:%d", __func__,
               pSink->rangeKeySlot, row, pColumn->info.type);
        return TSDB_CODE_QRY_INVALID_INPUT;
      }
      int32_t shardId = isNull ? 0 : dsSharderRangeFindShardRaw(pBounds, nBounds, key, runShard, signedOrder);
      if (shardId < 0 || shardId >= outputCount) {
        return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
      }
      if (row == 0) {
        runShard = shardId;
        continue;
      }
      if (shardId == runShard) {
        continue;
      }
      code = dsSharderRouteRun(pSink, paraId, pInput, runShard, runStart, row - runStart);
      if (TSDB_CODE_SUCCESS != code) {
        return code;
      }
      runShard = shardId;
      runStart = row;
    }
  }
#undef DS_ROUTE_RUNS
  return dsSharderRouteRun(pSink, paraId, pInput, runShard, runStart, rows - runStart);
}

/* A round-robin slice below this many rows says nothing about balance and only multiplies the
 * staging appends, so such a block travels whole instead. */
#define DS_RR_MIN_ROWS_PER_SHARD 4

/*
 * Round-robin split of one producer block. A block that can give every output shard a few rows is
 * cut into outputCount equal contiguous multi-row slices, one per shard: each shard receives its
 * rows in one bulk copy and every block spreads over all shards, which balances the shards
 * exactly. A block too small for that is handed whole to the next shard in rotation, which keeps
 * tiny inputs from paying one staging append per shard. Both are valid partitions of the
 * producer's rows: every output row is derived from its own input row, so any split is allowed.
 */
static int32_t dsSharderSplitBlockRoundRobin(SDataSharderSink* pSink, int32_t paraId, const SInputData* pInput) {
  const SSDataBlock* pInputBlock = pInput->pData;
  int32_t            outputCount = (int32_t)taosArrayGetSize(pSink->pOutputs);
  if (NULL == pInputBlock || outputCount <= 0) {
    return TSDB_CODE_QRY_INVALID_INPUT;
  }
  int32_t rows = (int32_t)pInputBlock->info.rows;
  if (rows <= 0) {
    return TSDB_CODE_SUCCESS;
  }
  if ((int64_t)rows < (int64_t)outputCount * DS_RR_MIN_ROWS_PER_SHARD) {
    int64_t seq = atomic_add_fetch_64(&pSink->rrBlockSeq, 1);
    int32_t shardId = (int32_t)((uint64_t)seq % (uint64_t)outputCount);
    return dsSharderRouteRun(pSink, paraId, pInput, shardId, 0, rows);
  }
  int32_t runStart = 0;
  for (int32_t shardId = 0; shardId < outputCount && runStart < rows; ++shardId) {
    int32_t end = (int32_t)(((int64_t)(shardId + 1) * rows) / outputCount);
    if (end <= runStart) {
      continue;
    }
    int32_t code = dsSharderRouteRun(pSink, paraId, pInput, shardId, runStart, end - runStart);
    if (TSDB_CODE_SUCCESS != code) {
      return code;
    }
    runStart = end;
  }
  if (runStart < rows) {
    int32_t code = dsSharderRouteRun(pSink, paraId, pInput, outputCount - 1, runStart, rows - runStart);
    if (TSDB_CODE_SUCCESS != code) {
      return code;
    }
  }
  return TSDB_CODE_SUCCESS;
}

/*
 * Cache-full backpressure: the queued and still-being-built result blocks of this sink are
 * bounded the same way the dispatcher bounds its queue. Without this a slow consumer lets the
 * outputs grow without limit. The ordered-output and value-range sinks keep every block by
 * design, so they never stop their producers.
 */
static bool dsSharderCacheHasRoom(const SDataSharderSink* pSink, const SArray* pTargets) {
  int64_t limit = pSink->pManager == NULL ? 0 : pSink->pManager->cfg.maxDataBytesPerQuery;
  if (pSink->replayOutput || pSink->shardOrderedOutput || limit <= 0 ||
      (pSink->outputMode == OUTPUT_SHARD_RANGE && !pSink->localBlockExchange)) {
    return true;
  }
  uint64_t cached = 0;
  for (int32_t i = 0; i < (int32_t)taosArrayGetSize(pSink->pOutputs); ++i) {
    SDataSharderOutput* output = taosArrayGet(pSink->pOutputs, i);
    if (output != NULL) {
      int64_t queued = atomic_load_64(&output->cachedBytesAtomic);
      // A mirror that ever dips below zero must not read as a huge unsigned sum; treat the
      // component as empty instead of stopping the producer for the rest of the query.
      cached += queued > 0 ? (uint64_t)queued : 0;
    }
  }
  if (cached < (uint64_t)limit) {
    return true;
  }
  /*
   * One waiting fetch must be able to get a whole block even when the other shards have
   * already consumed the query-wide byte budget.  Allow a producer that feeds such an empty
   * shard to keep filling its per-producer builder until the block seals; once queued the
   * shard is non-empty and the normal budget applies again, so each wake adds at most the
   * block the consumer asked for.
   */
  if (pTargets != NULL) {
    for (int32_t i = 0; i < (int32_t)taosArrayGetSize(pTargets); ++i) {
      const int32_t* pShardId = taosArrayGet(pTargets, i);
      if (pShardId == NULL) {
        continue;
      }
      for (int32_t j = 0; j < (int32_t)taosArrayGetSize(pSink->pOutputs); ++j) {
        SDataSharderOutput* output = taosArrayGet(pSink->pOutputs, j);
        if (output != NULL && output->shardId == *pShardId && output->fetchWake &&
            atomic_load_64(&output->cachedBytesAtomic) == 0) {
          return true;
        }
      }
    }
  }
  return false;
}

static int32_t dsSharderPutByProducer(SDataSharderSink* pSink, int32_t paraId, const SInputData* pInput,
                                      bool* pContinue) {
  if (pSink == NULL || pInput == NULL || pContinue == NULL) return TSDB_CODE_INVALID_PARA;
  if (pSink->outputMode == OUTPUT_SHARD_ROUND_ROBIN) {
    if (pInput->pData == NULL || taosArrayGetSize(pSink->pOutputs) <= 0) {
      return TSDB_CODE_INVALID_PARA;
    }
    if (pInput->pData->info.rows <= 0) {
      *pContinue = true;
      return TSDB_CODE_SUCCESS;
    }
    int32_t code = dsSharderSplitBlockRoundRobin(pSink, paraId, pInput);
    if (TSDB_CODE_SUCCESS != code) {
      *pContinue = false;
      return code;
    }
    *pContinue = dsSharderCacheHasRoom(pSink, NULL);
    return TSDB_CODE_SUCCESS;
  }
  bool groupKeyRouting = pSink->outputMode == OUTPUT_SHARD_HASH_GROUP && NULL != pSink->pGroupKeySlots;
  bool rangeRouting = pSink->outputMode == OUTPUT_SHARD_RANGE && NULL != pSink->pRangeBounds;
  if (rangeRouting) {
    /*
     * Range routing moves the rows straight into the shards' producer streams. There is no
     * per-target block to build and no route list, so this path neither allocates the target
     * array nor the block table the routed-copy paths need -- on a scan putting one block per
     * thousand rows, those allocations would otherwise be paid a million times for nothing.
     */
    if (pInput->pData == NULL || taosArrayGetSize(pSink->pOutputs) <= 0) {
      return TSDB_CODE_INVALID_PARA;
    }
    if (pInput->pData->info.rows <= 0) {
      *pContinue = true;
      return TSDB_CODE_SUCCESS;
    }
    if (pInput->pData->info.rows > INT32_MAX) {
      return TSDB_CODE_QRY_INVALID_INPUT;
    }
    int32_t code = TSDB_CODE_SUCCESS;
    if (dsSharderTaskEnded(pSink)) {
      code = TSDB_CODE_QRY_INVALID_INPUT;
    } else {
      code = dsSharderSplitRangeBlock(pSink, paraId, pInput);
    }
    if (TSDB_CODE_SUCCESS != code) {
      *pContinue = false;
      return code;
    }
    *pContinue = dsSharderCacheHasRoom(pSink, NULL);
    return TSDB_CODE_SUCCESS;
  }
  SArray* targets = taosArrayInit(2, sizeof(int32_t));
  if (targets == NULL) return terrno;
  if (pSink->outputMode == OUTPUT_SHARD_HASH_GROUP) {
    int32_t outputCount = (int32_t)taosArrayGetSize(pSink->pOutputs);
    if (pInput->pData == NULL || outputCount <= 0) {
      taosArrayDestroy(targets);
      return TSDB_CODE_INVALID_PARA;
    }
    if (NULL == pSink->pGroupKeySlots) {
      int32_t shardId = (int32_t)(pInput->pData->info.id.groupId % (uint64_t)outputCount);
      if (taosArrayPush(targets, &shardId) == NULL) {
        int32_t code = terrno;
        taosArrayDestroy(targets);
        return code;
      }
    }
  } else if (rangeRouting) {
    if (pInput->pData == NULL || taosArrayGetSize(pSink->pOutputs) <= 0) {
      taosArrayDestroy(targets);
      return TSDB_CODE_INVALID_PARA;
    }
    /* The targets are discovered while routing the rows by value. */
  } else {
    for (int32_t i = 0; i < (int32_t)taosArrayGetSize(pSink->pRoutes); ++i) {
      SDataSharderRoute* route = taosArrayGet(pSink->pRoutes, i);
      if (route != NULL && route->paraId == paraId && taosArrayPush(targets, &route->shardId) == NULL) {
        int32_t code = terrno;
        taosArrayDestroy(targets);
        return code;
      }
    }
  }
  /* A range put discovers its targets while routing the rows; only fixed routes must already
   * name a target here. */
  if (!groupKeyRouting && !rangeRouting && taosArrayGetSize(targets) == 0) {
    taosArrayDestroy(targets);
    qError("%s missing route, paraId:%d", __func__, paraId);
    return TSDB_CODE_QRY_INVALID_INPUT;
  }
  if (!groupKeyRouting) {
    taosArraySort(targets, dsCompareInt32);
    for (int32_t i = 1; i < (int32_t)taosArrayGetSize(targets); ++i) {
      const int32_t previous = *(const int32_t*)taosArrayGet(targets, i - 1);
      const int32_t current = *(const int32_t*)taosArrayGet(targets, i);
      if (previous == current) {
        qError("%s duplicate route, paraId:%d, shardId:%d", __func__, paraId, current);
        taosArrayDestroy(targets);
        return TSDB_CODE_QRY_INVALID_INPUT;
      }
    }
  }
  if ((groupKeyRouting || rangeRouting) && (pInput->pData->info.rows <= 0 || pInput->pData->info.rows > INT32_MAX)) {
    taosArrayDestroy(targets);
    if (pInput->pData->info.rows <= 0) {
      *pContinue = true;
      return TSDB_CODE_SUCCESS;
    }
    return TSDB_CODE_QRY_INVALID_INPUT;
  }
  SDataSharderBlock* blocks = NULL;
  if (groupKeyRouting || rangeRouting) {
    blocks = taosMemoryCalloc(taosArrayGetSize(pSink->pOutputs), sizeof(SDataSharderBlock));
  } else {
    blocks = taosMemoryCalloc(taosArrayGetSize(targets), sizeof(SDataSharderBlock));
  }
  if (blocks == NULL) {
    taosArrayDestroy(targets);
    return terrno;
  }
  int32_t code = TSDB_CODE_SUCCESS;
  if (groupKeyRouting) {
    code = dsSharderSplitGroupBlock(pSink, paraId, pInput, targets, blocks);
  } else if (pSink->localBlockExchange) {
    // Every route of this producer gets the same rows. The producer handed the block over, so the
    // first route takes that very block and the others get copies of it: the same pointer may not
    // appear in two output streams, because each stream's consumer owns what it is given.
    //
    // Ownership is decided here and nowhere else: a block is either the producer's (it handed it in
    // and the put failed), or one this sink built, or one an output -- and later a consumer -- holds.
    int32_t targetCount = (int32_t)taosArrayGetSize(targets);
    for (int32_t i = 0; i < targetCount; ++i) {
      if (i == 0) {
        blocks[i].pBlock = (SSDataBlock*)pInput->pData;
        blocks[i].numOfRows = (int32_t)pInput->pData->info.rows;
        blocks[i].numOfCols = (int32_t)taosArrayGetSize(pInput->pData->pDataBlock);
      } else {
        code = dsSharderCopyBlock(pInput->pData, &blocks[i]);
        if (code != TSDB_CODE_SUCCESS) break;
        blocks[i].ownsBlock = true;
      }
      /*
       * The cache-full backpressure in dsSharderPutByProducer sums cachedSize over the outputs.
       * A handed-over block must carry its memory footprint like an encoded entry carries its
       * byte length; otherwise the sum stays zero and a producer that runs ahead of its consumer
       * is never stopped.
       */
      blocks[i].cachedSize = (int64_t)blockDataGetMemorySize(blocks[i].pBlock);
    }
  } else if (pSink->mergeBytes > 0) {
    // Whole-block put: append the block to this producer's stream for each target shard instead of
    // encoding a separate entry. The builder is producer-private and seals at the byte budget or at
    // producer end, so no lock is taken on the put path.
    for (int32_t i = 0; i < (int32_t)taosArrayGetSize(targets); ++i) {
      int32_t             shardId = *(int32_t*)taosArrayGet(targets, i);
      SDataSharderOutput* output = dsSharderFindOutput(pSink, shardId);
      SDataSharderStream* stream = dsSharderStreamFor(output, paraId);
      if (output == NULL || stream == NULL) {
        code = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
        break;
      }
      code = dsSharderStreamAppendBlock(stream, output, pInput->pData);
      if (code != TSDB_CODE_SUCCESS) break;
    }
  } else {
    for (int32_t i = 0; i < (int32_t)taosArrayGetSize(targets); ++i) {
      code = dsSharderEncodeBlock(pInput, pSink->dynamicSchema, pSink->outputColCount, &blocks[i]);
      if (code != TSDB_CODE_SUCCESS) break;
    }
  }
  if (pSink->localBlockExchange) {
    // Every entry of this put -- the block the producer handed in and every copy this sink built
    // from it -- came from the same producer and goes back to the same pool, so the ids are stamped
    // once, here, instead of at each hand-out point.
    for (int32_t i = 0; i < (int32_t)taosArrayGetSize(targets); ++i) {
      if (pInput->pOrigin != NULL) {
        blocks[i].origin = *pInput->pOrigin;
        blocks[i].hasOrigin = true;
      }
    }
  }
  if (code == TSDB_CODE_SUCCESS && taosArrayGetSize(targets) == 0) {
    code = TSDB_CODE_QRY_INVALID_INPUT;
  }
  if (code == TSDB_CODE_SUCCESS) {
    SDataSharderOutput** outputs = taosMemoryCalloc(taosArrayGetSize(targets), sizeof(SDataSharderOutput*));
    if (outputs == NULL) {
      code = terrno;
      goto _cleanup;
    }
    /*
     * No sink-wide lock and no output lock on the put path. A put runs under the producer state's
     * read lock, which already excludes route changes and the producer/sink end paths (they take
     * the write side), and each block is linked onto the producer's own stream, which only that
     * producer writes. The consumer drains the streams into the output queue under the output's
     * mutex.
     */
    if (dsSharderTaskEnded(pSink)) {
      code = TSDB_CODE_QRY_INVALID_INPUT;
    }
    for (int32_t i = 0; TSDB_CODE_SUCCESS == code && i < (int32_t)taosArrayGetSize(targets); ++i) {
      int32_t shardId = *(int32_t*)taosArrayGet(targets, i);
      // Hash-group output IDs are created in dense [0, outputCount) order;
      // avoid a linear scan for every target in the hot routing path.
      outputs[i] = (groupKeyRouting || rangeRouting) && shardId >= 0 &&
                           shardId < (int32_t)taosArrayGetSize(pSink->pOutputs)
                       ? taosArrayGet(pSink->pOutputs, shardId)
                       : dsSharderFindOutput(pSink, shardId);
      // A merged put has no entry of its own: its rows are already in the stream's staging.
      if (blocks[i].pData == NULL && blocks[i].pBlock == NULL) {
        continue;
      }
      SDataSharderStream* stream = dsSharderStreamFor(outputs[i], paraId);
      if (outputs[i] == NULL || stream == NULL) {
        code = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
        break;
      }
      code = dsSharderStreamEnqueue(stream, &blocks[i]);
      if (code == TSDB_CODE_SUCCESS) {
        // The stream owns the entry now. Whatever it holds is released when it is fetched or when
        // the sink is destroyed, so the put must not release it a second time.
        (void)atomic_add_fetch_64(&outputs[i]->cachedBytesAtomic, blocks[i].cachedSize);
        blocks[i].pData = NULL;
        blocks[i].pBlock = NULL;
        blocks[i].ownsBlock = false;
      }
    }
    taosMemoryFree(outputs);
  }
_cleanup:
  for (int32_t i = 0; i < (int32_t)taosArrayGetSize(targets); ++i) {
    taosMemoryFree(blocks[i].pData);
    // Only a block this sink built is the sink's to destroy. The block the producer handed in is
    // still the producer's until an output accepts it, and the producer takes it back itself when
    // this call fails.
    if (blocks[i].ownsBlock) {
      blockDataDestroy(blocks[i].pBlock);
    }
  }
  taosMemoryFree(blocks);
  bool cacheHasRoom = TSDB_CODE_SUCCESS == code ? dsSharderCacheHasRoom(pSink, targets) : false;
  taosArrayDestroy(targets);

  if (TSDB_CODE_SUCCESS != code) {
    *pContinue = false;
  } else {
    *pContinue = cacheHasRoom;
  }
  return code;
}

/*
 * A put without a producer identity is a protocol error: every producer of this sink is one of the
 * promised output streams, so the sink must know which one is publishing. Rejecting it here is
 * cheaper than guessing paraId 0, which is what the old entry point did.
 */
static int32_t dsSharderPutRejected(SDataSinkHandle* pHandle, const SInputData* pInput, bool* pContinue) {
  (void)pInput;
  if (pContinue != NULL) {
    *pContinue = false;
  }
  qError("%s sink:%p published without a producer identity, use the per-producer put", __func__, pHandle);
  return TSDB_CODE_QRY_INVALID_INPUT;
}

static int32_t dsSharderPutByProducerHandle(SDataSinkHandle* pHandle, int32_t paraId, const SInputData* pInput,
                                            bool* pContinue) {
  if (NULL == pHandle) {
    return TSDB_CODE_INVALID_PARA;
  }
  return dsSharderPutByProducer((SDataSharderSink*)pHandle, paraId, pInput, pContinue);
}

static void dsSharderEndProducer(SDataSinkHandle* pHandle, int32_t paraId, int32_t* pCode) {
  if (pHandle == NULL || pCode == NULL || paraId < 0) {
    if (pCode != NULL) {
      *pCode = TSDB_CODE_INVALID_PARA;
    }
    return;
  }
  SDataSharderSink* sink = (SDataSharderSink*)pHandle;
  int32_t           code = taosThreadMutexLock(&sink->mutex);
  if (code != TSDB_CODE_SUCCESS) {
    *pCode = code;
    return;
  }
  int32_t matchedRoutes = 0;
  for (int32_t i = 0; i < (int32_t)taosArrayGetSize(sink->pRoutes); ++i) {
    SDataSharderRoute* route = taosArrayGet(sink->pRoutes, i);
    if (route == NULL || route->paraId != paraId) continue;
    ++matchedRoutes;
    SDataSharderOutput* output = dsSharderFindOutput(sink, route->shardId);
    SDataSharderStream* stream = dsSharderStreamFor(output, paraId);
    if (output == NULL || stream == NULL) {
      code = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
      break;
    }
    // Queue this producer's staged rows before the end bookkeeping can declare the shard done.
    code = dsSharderStreamFinish(stream, output);
    if (code != TSDB_CODE_SUCCESS) {
      qError("%s failed to finish stream, shard:%d, para:%d, code:%s", __func__, output->shardId, paraId,
             tstrerror(code));
      break;
    }
    if (taosThreadMutexLock(&output->mutex) != TSDB_CODE_SUCCESS) {
      code = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
      break;
    }
    code = dsSharderDrainStreamsLocked(output);
    if (code != TSDB_CODE_SUCCESS) {
      taosThreadMutexUnlock(&output->mutex);
      break;
    }
    if (++output->endedProducers > output->expectedProducers) {
      --output->endedProducers;
      code = TSDB_CODE_QRY_INVALID_INPUT;
      qError("%s duplicate producer end, para:%d, shard:%d", __func__, paraId, route->shardId);
    } else if (output->endedProducers == output->expectedProducers && dsSharderPendingBlocks(output) == 0) {
      output->shardEnd = true;
      qDebug("sharder output ended, shard:%d, producers:%d/%d", output->shardId, output->endedProducers,
            output->expectedProducers);
    } else {
      qDebug("sharder producer ended, shard:%d, producers:%d/%d, pendingBlocks:%d", output->shardId,
            output->endedProducers, output->expectedProducers, dsSharderPendingBlocks(output));
    }
    taosThreadMutexUnlock(&output->mutex);
    if (code != TSDB_CODE_SUCCESS) break;
  }
  taosThreadMutexUnlock(&sink->mutex);
  if (matchedRoutes == 0) {
    qWarn("sharder producer end has no route, paraId:%d", paraId);
  }
  *pCode = code;
}

static void dsSharderEnd(SDataSinkHandle* pHandle, uint64_t useconds) {
  (void)useconds;
  SDataSharderSink* sink = (SDataSharderSink*)pHandle;
  taosThreadMutexLock(&sink->mutex);
  // Every producer flushes and seals its own streams in EndProducer, which runs before this
  // task-end marker; nothing producer-held can still be staged here.
  atomic_store_8((int8_t*)&sink->taskEnd, true);
  taosThreadMutexUnlock(&sink->mutex);
}

static void dsSharderGetLenByShardLocal(SDataSharderSink* sink, int32_t shardId, int64_t* pLen, int64_t* pRawLen,
                                        bool* pQueryEnd) {
  SDataSharderOutput* output = dsSharderFindOutput(sink, shardId);
  *pLen = 0;
  if (pRawLen != NULL) *pRawLen = 0;
  if (pQueryEnd != NULL) *pQueryEnd = false;
  if (output == NULL) return;
  int64_t self = taosGetSelfPthreadId();
  for (int32_t waits = 0;; ++waits) {
    taosThreadMutexLock(&output->mutex);
    if (!output->fetchInProgress && (output->handoffOwner == 0 || output->handoffOwner == self)) {
      break;
    }
    taosThreadMutexUnlock(&output->mutex);
    if (waits >= 20000) {
      return;
    }
    taosUsleep(50);
  }
  // Take everything the producers have queued so the fetch sees a complete answer; their streams
  // are lock-free on the producer side and drained here, on the consumer side.
  int32_t drainCode = dsSharderDrainStreamsLocked(output);
  if (drainCode != TSDB_CODE_SUCCESS) {
    *pLen = -1;
    if (pQueryEnd != NULL) *pQueryEnd = false;
    taosThreadMutexUnlock(&output->mutex);
    return;
  }
  SDataSharderBlock* block = dsSharderPendingBlocks(output) > 0
                                 ? taosArrayGet(output->pBlocks, output->firstBlock)
                                 : NULL;
  if (block != NULL) output->handoffOwner = self;
  if (block != NULL) {
    if (sink->localBlockExchange) {
      // A local-block sink hands out a pointer inside an ordinary payload, so the "length" the
      // consumer sees is the size of that payload -- the same convention the dispatcher uses. There
      // is no encoded payload to size.
      *pLen = (int64_t)sizeof(SLocalFetchBlock);
      if (pRawLen != NULL) *pRawLen = (int64_t)sizeof(SLocalFetchBlock);
    } else {
      *pLen = block->dataLen;
      if (pRawLen != NULL) *pRawLen = block->dataLen;
    }
  } else if (pQueryEnd != NULL) {
    *pQueryEnd = dsSharderOutputEnded(sink, output);
  }
  taosThreadMutexUnlock(&output->mutex);
}


static void dsSharderGetLenByShardConsumer(SDataSinkHandle* pHandle, int32_t shardId, uint64_t exchangeId,
                                           int64_t* pLen, int64_t* pRawLen, bool* pQueryEnd) {
  SDataSharderSink* sink = (SDataSharderSink*)pHandle;
  /* An ordered-output sink is only ever read by the client, whichever fetch variant it arrives
   * through; keep that read on the ordered iterator. */
  if (sink->shardOrderedOutput) {
    dsSharderGetLenOrdered(sink, pLen, pRawLen, pQueryEnd);
    return;
  }
  SDataSharderOutput* output = dsSharderFindOutput(sink, shardId);
  *pLen = 0;
  if (pRawLen != NULL) *pRawLen = 0;
  if (pQueryEnd != NULL) *pQueryEnd = false;
  if (output == NULL) return;
  int64_t self = taosGetSelfPthreadId();
  SDataSharderConsumer* consumer = NULL;
  for (int32_t waits = 0;; ++waits) {
    taosThreadMutexLock(&output->mutex);
    consumer = dsSharderFindConsumer(output, exchangeId, true);
    if (consumer == NULL) {
      taosThreadMutexUnlock(&output->mutex);
      return;
    }
    if (consumer->handoffOwner == 0 || consumer->handoffOwner == self) {
      break;
    }
    taosThreadMutexUnlock(&output->mutex);
    if (waits >= 20000) {
      return;
    }
    taosUsleep(50);
  }
  int32_t drainCode = dsSharderDrainStreamsLocked(output);
  if (drainCode != TSDB_CODE_SUCCESS) {
    *pLen = -1;
    if (pQueryEnd != NULL) *pQueryEnd = false;
    taosThreadMutexUnlock(&output->mutex);
    return;
  }
  int32_t total = (int32_t)taosArrayGetSize(output->pBlocks);
  SDataSharderBlock* block = consumer->firstBlock < total ? taosArrayGet(output->pBlocks, consumer->firstBlock)
                                                          : NULL;
  if (block != NULL) consumer->handoffOwner = self;
  if (block != NULL) {
    if (sink->localBlockExchange) {
      *pLen = (int64_t)sizeof(SLocalFetchBlock);
      if (pRawLen != NULL) *pRawLen = (int64_t)sizeof(SLocalFetchBlock);
    } else {
      *pLen = block->dataLen;
      if (pRawLen != NULL) *pRawLen = block->dataLen;
    }
  } else if (pQueryEnd != NULL) {
    *pQueryEnd = dsSharderOutputEnded(sink, output);
  }
  taosThreadMutexUnlock(&output->mutex);
}

/* A shard of an ordered-output sink can advance only once every producer feeding it has ended
 * and the queue is empty; a shard still being filled must hold the cursor, even when it has no
 * block queued at this instant. */
static bool dsSharderOrderedShardDone(SDataSharderSink* sink, int32_t shardId) {
  SDataSharderOutput* output = dsSharderFindOutput(sink, shardId);
  if (output == NULL) return true;
  if (taosThreadMutexLock(&output->mutex) != TSDB_CODE_SUCCESS) return false;
  bool done = false;
  if (dsSharderDrainStreamsLocked(output) == TSDB_CODE_SUCCESS) {
    done = sink->preparedProducers > 0 && dsSharderPendingBlocks(output) == 0 &&
           !dsSharderStreamsHavePending(output) &&
           (output->shardEnd || output->endedProducers >= output->expectedProducers);
  }
  taosThreadMutexUnlock(&output->mutex);
  return done;
}

/*
 * Ordered-output whole fetch: the sink hands out its internal outputs in shard-id order. Shard k
 * is served until all of its producers have ended and its queue has drained; only then does the
 * cursor move to k+1, so concatenating the streams yields the sorted result without a merge.
 */
static void dsSharderGetLenOrdered(SDataSharderSink* sink, int64_t* pLen, int64_t* pRawLen, bool* pQueryEnd) {
  *pLen = 0;
  if (pRawLen != NULL) *pRawLen = 0;
  if (pQueryEnd != NULL) *pQueryEnd = false;
  if (taosThreadMutexLock(&sink->mutex) != TSDB_CODE_SUCCESS) return;
  int64_t self = taosGetSelfPthreadId();
  if (sink->orderedFetchOwner != 0 && sink->orderedFetchOwner != self) {
    /* Another fetch is between its length question and its data pull on this very shard; a
     * second length would let one of them pair a length with the other's block. */
    taosThreadMutexUnlock(&sink->mutex);
    return;
  }
  int32_t total = sink->pOutputs == NULL ? 0 : (int32_t)taosArrayGetSize(sink->pOutputs);
  for (;;) {
    if (sink->orderedFetchShard >= total) {
      if (pQueryEnd != NULL) *pQueryEnd = true;
      break;
    }
    int32_t shard = sink->orderedFetchShard;
    bool    shardEnded = false;
    /*
     * The shard-local end is not the stream's end: a finished shard only lets the cursor move on.
     * Handing it out as stream end makes the caller ask for a final marker while later shards
     * still hold data.
     */
    dsSharderGetLenByShardLocal(sink, shard, pLen, pRawLen, &shardEnded);
    if (*pLen < 0) {
      break;
    }
    if (*pLen > 0) {
      sink->orderedFetchOwner = self;
      break;
    }
    if (shardEnded || dsSharderOrderedShardDone(sink, shard)) {
      sink->orderedFetchShard = shard + 1;
      continue;
    }
    break;
  }
  taosThreadMutexUnlock(&sink->mutex);
}

static int32_t dsSharderGetOrdered(SDataSharderSink* sink, SOutputData* pOutput) {
  int32_t code = TSDB_CODE_SUCCESS;
  if (pOutput != NULL) pOutput->precision = sink->precision;
  if (taosThreadMutexLock(&sink->mutex) != TSDB_CODE_SUCCESS) {
    return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  }
  int64_t self = taosGetSelfPthreadId();
  if (sink->orderedFetchOwner != 0 && sink->orderedFetchOwner != self) {
    pOutput->queryEnd = false;
    pOutput->bufStatus = DS_BUF_EMPTY;
    taosThreadMutexUnlock(&sink->mutex);
    return TSDB_CODE_SUCCESS;
  }
  int32_t total = sink->pOutputs == NULL ? 0 : (int32_t)taosArrayGetSize(sink->pOutputs);
  for (;;) {
    if (sink->orderedFetchShard >= total) {
      pOutput->queryEnd = true;
      pOutput->bufStatus = DS_BUF_EMPTY;
      break;
    }
    int32_t shard = sink->orderedFetchShard;
    code = dsSharderGetById(sink, shard, pOutput);
    sink->orderedFetchOwner = 0;
    if (code != TSDB_CODE_SUCCESS) break;
    /*
     * A delivered block ends this get, whichever status it carries: the last block of a shard is
     * also reported as an empty buffer, and continuing past it would overwrite the caller's
     * block with the next shard's block -- the caller's buffer was sized for the one it asked.
     */
    if (pOutput->numOfRows > 0 || pOutput->numOfBlocks > 0) break;
    if (pOutput->bufStatus != DS_BUF_EMPTY) break;
    if (pOutput->queryEnd) break;
    if (dsSharderOrderedShardDone(sink, shard)) {
      sink->orderedFetchShard = shard + 1;
      continue;
    }
    break;
  }
  taosThreadMutexUnlock(&sink->mutex);
  return code;
}

static void dsSharderGetLenByShard(SDataSinkHandle* pHandle, int32_t shardId, int64_t* pLen, int64_t* pRawLen,
                                   bool* pQueryEnd) {
  if (pHandle == NULL || pLen == NULL) {
    return;
  }
  SDataSharderSink* sink = (SDataSharderSink*)pHandle;
  /*
   * The client-facing fetch names the sink's first shard; for an ordered-output sink the stream
   * it must actually read is the whole shard sequence, so the request is served by the ordered
   * iterator regardless of the id it names.
   */
  if (sink->shardOrderedOutput) {
    dsSharderGetLenOrdered(sink, pLen, pRawLen, pQueryEnd);
    return;
  }
  dsSharderGetLenByShardLocal(sink, shardId, pLen, pRawLen, pQueryEnd);
}

static void dsSharderGetLen(SDataSinkHandle* pHandle, int64_t* pLen, int64_t* pRawLen, bool* pQueryEnd) {
  if (pHandle == NULL || pLen == NULL) {
    return;
  }
  SDataSharderSink* sink = (SDataSharderSink*)pHandle;
  if (sink->shardOrderedOutput) {
    dsSharderGetLenOrdered(sink, pLen, pRawLen, pQueryEnd);
    return;
  }
  dsSharderGetLenByShard(pHandle, 0, pLen, pRawLen, pQueryEnd);
}

typedef struct SSharderSegOwner {
  SDataSeg seg;
  char*    pData;
} SSharderSegOwner;

static void dsSharderFreeSegOwner(void* p) {
  SSharderSegOwner* pOwner = (SSharderSegOwner*)p;
  if (pOwner != NULL) {
    taosMemoryFree(pOwner->pData);
    taosMemoryFree(pOwner);
  }
}

static int32_t dsSharderGetById(SDataSharderSink* sink, int32_t shardId, SOutputData* pOutput) {
  SDataSharderOutput* output = dsSharderFindOutput(sink, shardId);
  if (output == NULL || pOutput == NULL) return TSDB_CODE_QRY_INVALID_INPUT;
  pOutput->precision = sink->precision;
  int32_t code = taosThreadMutexLock(&output->mutex);
  if (code != TSDB_CODE_SUCCESS) return code;
  if (output->fetchInProgress) {
    taosThreadMutexUnlock(&output->mutex);
    return TSDB_CODE_QRY_IN_EXEC;
  }
  output->fetchInProgress = true;
  int32_t drainCode = dsSharderDrainStreamsLocked(output);
  if (drainCode != TSDB_CODE_SUCCESS) {
    output->fetchInProgress = false;
    taosThreadMutexUnlock(&output->mutex);
    return drainCode;
  }
  int32_t pendingBlocks = dsSharderPendingBlocks(output);
  SDataSharderBlock* block = pendingBlocks > 0 ? taosArrayGet(output->pBlocks, output->firstBlock) : NULL;
  if (block == NULL) {
    output->handoffOwner = 0;
    /* An ordered-output sink ends its stream in the ordered iterator, never per shard: a shard
     * that has no more blocks only means the cursor may advance. */
    pOutput->queryEnd = !sink->shardOrderedOutput && dsSharderOutputEnded(sink, output);
    pOutput->bufStatus = DS_BUF_EMPTY;
  } else {
    if (pendingBlocks == 1 && output->endedProducers == output->expectedProducers) {
      output->shardEnd = true;
    }
    bool queryEnd = !sink->shardOrderedOutput && dsSharderOutputEnded(sink, output) && pendingBlocks == 1;

    if (sink->localBlockExchange) {
      // The block travels as a pointer inside an ordinary payload, copied into the caller's buffer
      // exactly as an encoded block would be. The ids stamped on that payload are how the consumer
      // gives the block back when it is done with it.
      if (pOutput->pData == NULL) {
        taosThreadMutexUnlock(&output->mutex);
        qError("%s local block exchange sink got no output buffer, shard:%d", __func__, shardId);
        return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
      }
      if (block->pBlock != NULL && block->numOfRows != block->pBlock->info.rows) {
        qWarn("queued handoff block row count changed, shard:%d, recordedRows:%d, blockRows:%" PRId64,
              shardId, block->numOfRows, block->pBlock->info.rows);
      }
      SLocalFetchBlock local = {.magic = LOCAL_FETCH_BLOCK_MAGIC, .queryEnd = queryEnd, .pBlock = block->pBlock};
      if (block->hasOrigin) {
        local.origin = block->origin;
      }
      TAOS_MEMCPY(pOutput->pData, &local, sizeof(local));
      block->pBlock = NULL;
      pOutput->numOfBlocks = 1;
    } else if (block->pSealed != NULL) {
      SRBSealedBlock* pSealed = block->pSealed;
      block->pSealed = NULL;
      if (pOutput->wantSegments) {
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
      } else if (pOutput->pData != NULL) {
        rbSealedCopy(pSealed, pOutput->pData);
        rbSealedDestroy(pSealed);
      } else {
        rbSealedDestroy(pSealed);
        output->fetchInProgress = false;
        taosThreadMutexUnlock(&output->mutex);
        qError("%s sealed result block requires an output buffer, shard:%d", __func__, shardId);
        return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
      }
      pOutput->numOfBlocks = 1;
    } else if (pOutput->segsOnly) {
      if (block->pData == NULL || block->dataLen <= 0) {
        output->fetchInProgress = false;
        output->handoffOwner = 0;
        taosThreadMutexUnlock(&output->mutex);
        qError("%s missing encoded result payload, shard:%d", __func__, shardId);
        return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
      }
      SSharderSegOwner* pOwner = (SSharderSegOwner*)taosMemoryMalloc(sizeof(*pOwner));
      if (NULL == pOwner) {
        output->fetchInProgress = false;
        output->handoffOwner = 0;
        taosThreadMutexUnlock(&output->mutex);
        return terrno;
      }
      pOwner->pData = block->pData;
      pOwner->seg.pData = block->pData;
      pOwner->seg.len = block->dataLen;
      pOutput->pSegs = &pOwner->seg;
      pOutput->numSegs = 1;
      pOutput->pSegOwner = pOwner;
      pOutput->releaseSegOwner = dsSharderFreeSegOwner;
    } else if (pOutput->pData != NULL) {
      TAOS_MEMCPY(pOutput->pData, block->pData, block->dataLen);
      taosMemoryFree(block->pData);
    } else {
      pOutput->pData = block->pData;
    }
    block->pData = NULL;
    output->fetchedRows += block->numOfRows;
    ++output->fetchCalls;
    if (getenv("TSDB_TRACE_SINK_FETCH") != NULL) {
      qDebug("sink fetch trace, sink:%p, shard:%d, rows:%d, pendingAfter:%d, fetchedRows:%" PRId64
            ", fetchCalls:%" PRId64 ", ended:%d/%d, shardEnd:%d, taskEnd:%d, queryEnd:%d",
            sink, shardId, block->numOfRows, dsSharderPendingBlocks(output) - 1, output->fetchedRows,
            output->fetchCalls, output->endedProducers, output->expectedProducers, (int32_t)output->shardEnd,
            (int32_t)dsSharderTaskEnded(sink), (int32_t)queryEnd);
    }
    pOutput->numOfRows = block->numOfRows;
    pOutput->numOfCols = block->numOfCols;
    pOutput->queryEnd = queryEnd;
    pOutput->bufStatus = pendingBlocks > 1 ? DS_BUF_LOW : DS_BUF_EMPTY;
    output->cachedBytes -= (uint64_t)block->cachedSize;
    (void)atomic_sub_fetch_64(&output->cachedBytesAtomic, block->cachedSize);
    if (output->pSink != NULL) {
      (void)atomic_add_fetch_64(&output->pSink->fetchedBlocks, 1);
    }
    output->handoffOwner = 0;
    ++output->firstBlock;
    if (output->firstBlock == (int32_t)taosArrayGetSize(output->pBlocks)) {
      taosArrayClear(output->pBlocks);
      output->firstBlock = 0;
    }
  }
  output->fetchInProgress = false;
  taosThreadMutexUnlock(&output->mutex);
  return code;
}


static SDataSharderConsumer* dsSharderFindConsumer(SDataSharderOutput* output, uint64_t exchangeId,
                                                   bool create) {
  if (NULL == output) {
    return NULL;
  }
  for (int32_t i = 0; i < (int32_t)taosArrayGetSize(output->pConsumers); ++i) {
    SDataSharderConsumer* c = taosArrayGet(output->pConsumers, i);
    if (c != NULL && c->exchangeId == exchangeId) {
      return c;
    }
  }
  if (!create) {
    return NULL;
  }
  SDataSharderConsumer c = {.exchangeId = exchangeId};
  return taosArrayPush(output->pConsumers, &c);
}

/*
 * Release every block that no consumer can still read. Each exchange advances its own cursor, so a
 * block is releasable once the slowest consumer has passed it. Releasing means exactly what it
 * means on the single-cursor path: drop the cached size so producer backpressure can drain, free the
 * payload, and give a handed-over block back to the task that produced it. Once every consumer has
 * caught up the queue itself is reset, keeping the indices stable for the common single-consumer
 * case.
 */
static void dsSharderReleaseConsumedBlocks(SDataSharderOutput* output) {
  int32_t total = (int32_t)taosArrayGetSize(output->pBlocks);
  if (total == 0) {
    return;
  }

  int32_t frontier = total;
  for (int32_t i = 0; i < (int32_t)taosArrayGetSize(output->pConsumers); ++i) {
    const SDataSharderConsumer* c = taosArrayGet(output->pConsumers, i);
    if (c != NULL && c->firstBlock < frontier) {
      frontier = c->firstBlock;
    }
  }

  for (int32_t i = output->firstBlock; i < frontier; ++i) {
    SDataSharderBlock* block = taosArrayGet(output->pBlocks, i);
    if (block == NULL) {
      continue;
    }
    taosMemoryFreeClear(block->pData);
    if (block->pSealed != NULL) {
      rbSealedDestroy(block->pSealed);
      block->pSealed = NULL;
    }
    if (block->pBlock != NULL) {
      qReturnHandoffBlockByIds(block->hasOrigin ? &block->origin : NULL, block->pBlock);
      block->pBlock = NULL;
    }
    if (output->cachedBytes >= (uint64_t)block->cachedSize) {
      output->cachedBytes -= (uint64_t)block->cachedSize;
    } else {
      output->cachedBytes = 0;
    }
    (void)atomic_sub_fetch_64(&output->cachedBytesAtomic, block->cachedSize);
    if (output->pSink != NULL) {
      (void)atomic_add_fetch_64(&output->pSink->fetchedBlocks, 1);
    }
  }
  output->firstBlock = frontier;

  if (frontier == total) {
    taosArrayClear(output->pBlocks);
    output->firstBlock = 0;
    for (int32_t i = 0; i < (int32_t)taosArrayGetSize(output->pConsumers); ++i) {
      SDataSharderConsumer* c = taosArrayGet(output->pConsumers, i);
      if (c != NULL) {
        c->firstBlock = 0;
      }
    }
  }
}

static int32_t dsSharderGetByIdConsumer(SDataSharderSink* sink, int32_t shardId, uint64_t exchangeId,
                                        SOutputData* pOutput) {
  SDataSharderOutput* output = dsSharderFindOutput(sink, shardId);
  if (output == NULL || pOutput == NULL) return TSDB_CODE_QRY_INVALID_INPUT;
  pOutput->precision = sink->precision;
  int32_t code = taosThreadMutexLock(&output->mutex);
  if (code != TSDB_CODE_SUCCESS) return code;
  if (output->fetchInProgress) {
    taosThreadMutexUnlock(&output->mutex);
    return TSDB_CODE_QRY_IN_EXEC;
  }
  output->fetchInProgress = true;
  int32_t drainCode = dsSharderDrainStreamsLocked(output);
  if (drainCode != TSDB_CODE_SUCCESS) {
    output->fetchInProgress = false;
    taosThreadMutexUnlock(&output->mutex);
    return drainCode;
  }
  SDataSharderConsumer* consumer = dsSharderFindConsumer(output, exchangeId, true);
  if (consumer == NULL) {
    output->fetchInProgress = false;
    taosThreadMutexUnlock(&output->mutex);
    return terrno;
  }
  int32_t total = (int32_t)taosArrayGetSize(output->pBlocks);
  int32_t pendingBlocks = consumer->firstBlock < total ? total - consumer->firstBlock : 0;
  SDataSharderBlock* block = pendingBlocks > 0 ? taosArrayGet(output->pBlocks, consumer->firstBlock) : NULL;
  if (block == NULL) {
    consumer->handoffOwner = 0;
    /* An ordered-output sink ends its stream in the ordered iterator, never per shard: a shard
     * that has no more blocks only means the cursor may advance. */
    pOutput->queryEnd = !sink->shardOrderedOutput && dsSharderOutputEnded(sink, output);
    pOutput->bufStatus = DS_BUF_EMPTY;
  } else {
    if (pendingBlocks == 1 && output->endedProducers == output->expectedProducers) {
      output->shardEnd = true;
    }
    bool queryEnd = !sink->shardOrderedOutput && dsSharderOutputEnded(sink, output) && pendingBlocks == 1;
    if (sink->localBlockExchange) {
      if (pOutput->pData == NULL) {
        consumer->handoffOwner = 0;
        output->fetchInProgress = false;
        taosThreadMutexUnlock(&output->mutex);
        qError("%s local block exchange sink got no output buffer, shard:%d", __func__, shardId);
        return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
      }
      if (block->pBlock == NULL) {
        consumer->handoffOwner = 0;
        output->fetchInProgress = false;
        taosThreadMutexUnlock(&output->mutex);
        qError("%s handed-over block already belongs to another consumer, shard:%d, exchange:%" PRIu64,
               __func__, shardId, exchangeId);
        return TSDB_CODE_QRY_INVALID_INPUT;
      }
      SLocalFetchBlock local = {.magic = LOCAL_FETCH_BLOCK_MAGIC, .queryEnd = queryEnd, .pBlock = block->pBlock};
      if (block->hasOrigin) {
        local.origin = block->origin;
      }
      TAOS_MEMCPY(pOutput->pData, &local, sizeof(local));
      // Ownership of the handed-over block moves to this exchange; the sink must not give it back
      // again when the queue entry is released.
      block->pBlock = NULL;
      pOutput->numOfBlocks = 1;
    } else if (block->pSealed != NULL) {
      if (pOutput->pData == NULL) {
        consumer->handoffOwner = 0;
        output->fetchInProgress = false;
        taosThreadMutexUnlock(&output->mutex);
        qError("%s consumer fetch requires an output buffer, shard:%d, exchange:%" PRIu64, __func__, shardId,
               exchangeId);
        return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
      }
      rbSealedCopy(block->pSealed, pOutput->pData);
      pOutput->numOfBlocks = 1;
    } else if (pOutput->pData != NULL) {
      TAOS_MEMCPY(pOutput->pData, block->pData, block->dataLen);
    } else {
      consumer->handoffOwner = 0;
      output->fetchInProgress = false;
      taosThreadMutexUnlock(&output->mutex);
      qError("%s consumer fetch requires an output buffer, shard:%d, exchange:%" PRIu64, __func__, shardId,
             exchangeId);
      return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
    }
    consumer->fetchedRows += block->numOfRows;
    ++consumer->fetchCalls;
    ++consumer->firstBlock;
    output->fetchedRows += block->numOfRows;
    ++output->fetchCalls;
    /* A replay output keeps every block for the whole task: consumers join at arbitrary times
     * and each replays from block 0, so there is no moment at which the queued prefix is known
     * to be dead. */
    if (!sink->replayOutput) {
      dsSharderReleaseConsumedBlocks(output);
    }
    consumer->handoffOwner = 0;
    pOutput->numOfRows = block->numOfRows;
    pOutput->numOfCols = block->numOfCols;
    pOutput->queryEnd = queryEnd;
    pOutput->bufStatus = pendingBlocks > 1 ? DS_BUF_LOW : DS_BUF_EMPTY;
  }
  output->fetchInProgress = false;
  taosThreadMutexUnlock(&output->mutex);
  return code;
}

static int32_t dsSharderGetByShardConsumer(SDataSinkHandle* pHandle, int32_t shardId, uint64_t exchangeId,
                                           SOutputData* pOutput) {
  if (pHandle == NULL || pOutput == NULL || shardId < 0) {
    return TSDB_CODE_INVALID_PARA;
  }
  SDataSharderSink* sink = (SDataSharderSink*)pHandle;
  if (sink->shardOrderedOutput) {
    return dsSharderGetOrdered(sink, pOutput);
  }
  return dsSharderGetByIdConsumer(sink, shardId, exchangeId, pOutput);
}

/*
 * Lock-free probe for the local wake-up path. cachedBytesAtomic is bumped when a block is queued
 * (sealed or flushed) and dropped when one is fetched, so it is exactly "this shard holds a block
 * the consumer has not taken yet". It also covers blocks still sitting in a producer stream:
 * those are queued blocks the next fetch drains.
 */
static bool dsSharderSinkHasQueuedData(SDataSinkHandle* pHandle) {
  SDataSharderSink* pSink = (SDataSharderSink*)pHandle;
  return atomic_load_64(&pSink->enqueuedBlocks) > atomic_load_64(&pSink->fetchedBlocks);
}

static bool dsSharderShardHasQueuedData(SDataSinkHandle* pHandle, int32_t shardId) {
  SDataSharderSink* pSink = (SDataSharderSink*)pHandle;
  SDataSharderOutput* output = dsSharderOutputById(pSink, shardId);
  if (output == NULL) {
    /* Unknown shard: let the caller's claim path answer with whatever the sink reports rather
     * than silently leaving the fetch parked. */
    return true;
  }
  return atomic_load_64(&output->cachedBytesAtomic) > 0;
}

static int32_t dsSharderGetByShard(SDataSinkHandle* pHandle, int32_t shardId, SOutputData* pOutput) {
  if (pHandle == NULL || pOutput == NULL || shardId < 0) {
    return TSDB_CODE_INVALID_PARA;
  }
  SDataSharderSink* sink = (SDataSharderSink*)pHandle;
  if (sink->shardOrderedOutput) {
    return dsSharderGetOrdered(sink, pOutput);
  }
  return dsSharderGetById(sink, shardId, pOutput);
}

static int32_t dsSharderGet(SDataSinkHandle* pHandle, SOutputData* pOutput) {
  if (pHandle == NULL || pOutput == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  SDataSharderSink* sink = (SDataSharderSink*)pHandle;
  if (sink->shardOrderedOutput) {
    return dsSharderGetOrdered(sink, pOutput);
  }
  return dsSharderGetById(sink, 0, pOutput);
}

static void dsSharderDestroyOutputs(SArray* pOutputs) {
  if (pOutputs == NULL) {
    return;
  }
  for (int32_t i = 0; i < (int32_t)taosArrayGetSize(pOutputs); ++i) {
    SDataSharderOutput* output = taosArrayGet(pOutputs, i);
    if (output == NULL) {
      continue;
    }
    int32_t leftoverBlocks = 0;
    int64_t leftoverRows = 0;
    for (int32_t j = 0; j < (int32_t)taosArrayGetSize(output->pBlocks); ++j) {
      SDataSharderBlock* block = taosArrayGet(output->pBlocks, j);
      if (block == NULL) {
        continue;
      }
      ++leftoverBlocks;
      leftoverRows += block->numOfRows;
      // Whatever is still queued was never consumed, so the sink is still its holder and must
      // release it: an encoded payload is freed, and a handed-over block goes back to the task that
      // produced it, exactly as a consumer would return it.
      taosMemoryFreeClear(block->pData);
      if (block->pSealed != NULL) {
        rbSealedDestroy(block->pSealed);
        block->pSealed = NULL;
      }
      if (block->pBlock != NULL) {
        qReturnHandoffBlockByIds(block->hasOrigin ? &block->origin : NULL, block->pBlock);
        block->pBlock = NULL;
      }
    }
    qDebug("sharder output destroyed, shard:%d, putRows:%" PRId64 ", fetchedRows:%" PRId64
          ", fetchCalls:%" PRId64 ", leftoverBlocks:%d, leftoverRows:%" PRId64 ", producers:%d/%d",
          output->shardId, output->putRows, output->fetchedRows, output->fetchCalls, leftoverBlocks,
          leftoverRows, output->endedProducers, output->expectedProducers);
    if (output->pStreams != NULL) {
      for (int32_t k = 0; k < (int32_t)taosArrayGetSize(output->pStreams); ++k) {
        SDataSharderStream* stream = taosArrayGet(output->pStreams, k);
        if (stream != NULL) {
          dsSharderStreamDestroy(stream);
        }
      }
      taosArrayDestroy(output->pStreams);
      output->pStreams = NULL;
    }
    taosArrayDestroy(output->pBlocks);
    taosArrayDestroy(output->pConsumers);
    taosThreadMutexDestroy(&output->mutex);
  }
  taosArrayDestroy(pOutputs);
}

static int32_t dsSharderDestroy(SDataSinkHandle* pHandle) {
  SDataSharderSink* sink = (SDataSharderSink*)pHandle;
  dsSharderDestroyOutputs(sink->pOutputs);
  sink->pOutputs = NULL;
  taosArrayDestroy(sink->pRoutes);
  sink->pRoutes = NULL;
  taosArrayDestroy(sink->pGroupKeySlots);
  sink->pGroupKeySlots = NULL;
  taosArrayDestroy(sink->pRangeBounds);
  sink->pRangeBounds = NULL;
  taosThreadMutexDestroy(&sink->mutex);
  nodesDestroyNode((SNode*)sink->pSinkNode);
  sink->pSinkNode = NULL;
  taosMemoryFree(sink->pManager);
  sink->pManager = NULL;
  return TSDB_CODE_SUCCESS;
}

static int32_t dsSharderGetCacheSize(SDataSinkHandle* pHandle, uint64_t* pSize) {
  if (NULL == pHandle || NULL == pSize) return TSDB_CODE_INVALID_PARA;
  SDataSharderSink* sink = (SDataSharderSink*)pHandle;
  int32_t code = taosThreadMutexLock(&sink->mutex);
  if (TSDB_CODE_SUCCESS != code) return code;
  uint64_t cachedBytes = 0;
  for (int32_t i = 0; i < (int32_t)taosArrayGetSize(sink->pOutputs); ++i) {
    SDataSharderOutput* output = taosArrayGet(sink->pOutputs, i);
    if (NULL == output) {
      continue;
    }
    code = taosThreadMutexLock(&output->mutex);
    if (TSDB_CODE_SUCCESS != code) {
      break;
    }
    cachedBytes += output->cachedBytes;
    int32_t unlockCode = taosThreadMutexUnlock(&output->mutex);
    if (TSDB_CODE_SUCCESS == code && TSDB_CODE_SUCCESS != unlockCode) {
      code = unlockCode;
      break;
    }
  }
  int32_t unlockCode = taosThreadMutexUnlock(&sink->mutex);
  if (TSDB_CODE_SUCCESS == code && TSDB_CODE_SUCCESS != unlockCode) {
    code = unlockCode;
  }
  if (TSDB_CODE_SUCCESS == code) {
    *pSize = cachedBytes;
  }
  return code;
}

/*
 * What the rest of the executor has to know about this sink.
 *
 * There is deliberately no flag saying "this sink hands out block pointers": a sink that does so
 * reports a payload size like any other and writes the pointer inside that payload, so no caller has
 * to know which kind of sink it is talking to. The only thing the caller needs is whether it may
 * allocate from its mempool session, and a local-block sink must not -- its blocks are consumed and
 * eventually freed on the consumer's thread, which would account them against that thread's session.
 */
static int32_t dsSharderGetFlags(SDataSinkHandle* pHandle, uint64_t* pFlags) {
  if (pHandle == NULL || pFlags == NULL) return TSDB_CODE_INVALID_PARA;
  SDataSharderSink* sink = (SDataSharderSink*)pHandle;
  *pFlags = sink->localBlockExchange ? 0 : (DS_FLAG_USE_MEMPOOL | DS_FLAG_COPY_INPUT);
  if (!sink->localBlockExchange && !sink->shardOrderedOutput) {
    /* An unordered copy-mode sharder keeps each output block as a self-contained encoded payload;
     * the client-facing fetch can send it as a segment without copying into a response buffer. */
    *pFlags |= DS_FLAG_SEALED_OUTPUT;
  }
  bool copiesInput = sink->localBlockExchange &&
                     (sink->outputMode == OUTPUT_SHARD_ROUND_ROBIN ||
                      (sink->outputMode == OUTPUT_SHARD_RANGE && NULL != sink->pRangeBounds) ||
                      (sink->outputMode == OUTPUT_SHARD_HASH_GROUP && NULL != sink->pGroupKeySlots));
  if (copiesInput) {
    /* Round-robin, value-range and key-routed group sharding copy the input rows into per-shard
     * blocks; the put block itself stays the caller's and must be returned to the producer after
     * the put. */
    *pFlags |= DS_FLAG_COPY_INPUT;
  }
  return TSDB_CODE_SUCCESS;
}

/*
 * A handed-over payload that is being dropped instead of delivered. Nobody downstream ever saw it,
 * so the block it names has to go back to the task that produced it -- and the payload carries
 * everything needed to do that, which is why its holder never had to understand it.
 */
static void dsSharderReleaseOutputData(SDataSinkHandle* pHandle, const void* pPayload) {
  const SLocalFetchBlock* pLocal = pPayload;
  if (pLocal->magic != LOCAL_FETCH_BLOCK_MAGIC) {
    qError("%s payload %p is not a handed-over block, sink:%p", __func__, pPayload, pHandle);
    return;
  }

  qReturnHandoffBlockByIds(&pLocal->origin, pLocal->pBlock);
}

/*
 * Build the outputs and routes for the producer set admission granted.
 *
 * The sink knows the routing mode and, for the routed modes, the shard count from the plan;
 * everything else follows from how many producers there are:
 *
 *   KEEP_INPUT   one output per producer, each fed by exactly that producer;
 *   STATIC_ROUTE a fixed number of outputs; every producer feeds the outputs named by the
 *                static route table, which may forward its blocks to any listed shard;
 *   HASH_GROUP   a fixed number of outputs, every producer feeds every output, and the row's key
 *                decides which one;
 *   ROUND_ROBIN  a fixed number of outputs, every producer feeds every output, and each input
 *                block is cut into equal contiguous row slices, one per output;
 *   RANGE        a fixed number of outputs on the value axis, every producer feeds every output.
 *
 * Called from dsPrepareProducers(), which runs before any producer registers, so nothing can
 * observe a half-built sink. A repeated call with the same count is a no-op: task creation can be
 * retried against an existing handle, and the topology cannot change once it has been prepared.
 */
static int32_t dsSharderPrepareProducers(SDataSinkHandle* pHandle, int32_t expectedProducerCount) {
  if (NULL == pHandle || expectedProducerCount <= 0) {
    qError("%s invalid parameter, sink:%p, expectedProducers:%d", __func__, pHandle, expectedProducerCount);
    return TSDB_CODE_INVALID_PARA;
  }

  SDataSharderSink* sink = (SDataSharderSink*)pHandle;
  int32_t           code = taosThreadMutexLock(&sink->mutex);
  if (TSDB_CODE_SUCCESS != code) {
    qError("%s failed to lock sink:%p, code:%s", __func__, sink, tstrerror(code));
    return code;
  }
  if (sink->preparedProducers > 0) {
    bool same = sink->preparedProducers == expectedProducerCount;
    (void)taosThreadMutexUnlock(&sink->mutex);
    if (!same) {
      qError("%s producer set already prepared, sink:%p, prepared:%d, requested:%d", __func__, sink,
             sink->preparedProducers, expectedProducerCount);
      return TSDB_CODE_QRY_INVALID_INPUT;
    }
    return TSDB_CODE_SUCCESS;
  }
  if (dsSharderTaskEnded(sink)) {
    (void)taosThreadMutexUnlock(&sink->mutex);
    qError("%s sink already ended, sink:%p, requested:%d", __func__, sink, expectedProducerCount);
    return TSDB_CODE_ACTION_IN_PROGRESS;
  }
  bool fixedOutputCount = sink->outputMode == OUTPUT_SHARD_HASH_GROUP ||
                          sink->outputMode == OUTPUT_SHARD_STATIC_ROUTE || sink->outputMode == OUTPUT_SHARD_RANGE ||
                          sink->outputMode == OUTPUT_SHARD_ROUND_ROBIN;
  /* In every fixed-count mode the shard a row lands in is decided per row (or per row slice), so
   * any producer can feed any output. KEEP_INPUT is the only mode that pins one output per
   * producer. */
  bool routesEveryProducer = fixedOutputCount;
  int32_t outputCount = fixedOutputCount && sink->outputShardCount > 0 ? sink->outputShardCount
                                                                       : expectedProducerCount;
  (void)taosThreadMutexUnlock(&sink->mutex);

  // Publish the shard catalogue first. It takes the sink manager's registry lock, so it has to run
  // outside this sink's own lock; the manager's order is registry, producer state, sink.
  /* An ordered-output sink exposes a single stream to the scheduler; the shard concatenation
   * happens inside the sink, in shard-id order. */
  int32_t publishedCount = sink->shardOrderedOutput ? 1 : outputCount;
  code = dsConfigureOutputShards(pHandle, sink->outputMode, publishedCount, 1);
  if (TSDB_CODE_SUCCESS != code) {
    qError("%s failed to publish output shards, sink:%p, mode:%d, shards:%d, code:%s", __func__, sink,
           sink->outputMode, outputCount, tstrerror(code));
    return code;
  }

  SArray* pOutputs = taosArrayInit(outputCount, sizeof(SDataSharderOutput));
  if (NULL == pOutputs) {
    qError("%s failed to allocate outputs, sink:%p, count:%d, code:%s", __func__, sink, outputCount, tstrerror(terrno));
    return terrno;
  }
  SArray* pRoutes = taosArrayInit(routesEveryProducer ? (size_t)expectedProducerCount * outputCount
                                                      : (size_t)expectedProducerCount,
                                  sizeof(SDataSharderRoute));
  if (NULL == pRoutes) {
    code = terrno;
    qError("%s failed to allocate routes, sink:%p, producers:%d, shards:%d, code:%s", __func__, sink,
           expectedProducerCount, outputCount, tstrerror(code));
    goto _error;
  }

  for (int32_t i = 0; i < outputCount; ++i) {
    int32_t stageRows = DS_SHARD_STAGE_ROWS;
    if (outputCount <= 4) {
      stageRows *= 4;
    } else if (outputCount <= 8) {
      stageRows *= 2;
    }
    SDataSharderOutput output = {.shardId = i,
                                 .expectedProducers = routesEveryProducer ? expectedProducerCount : 1,
                                 .mergeBytes = sink->mergeBytes,
                                 .stageRows = stageRows,
                                 .dynamicSchema = sink->dynamicSchema,
                                 .groupIdBatched = sink->outputMode == OUTPUT_SHARD_RANGE,
                                 .handoffBlocks = sink->localBlockExchange,
                                 .pSink = sink};
    /* A dynamic-shard subplan registers producers beyond the initial set on demand.  Their
     * streams are indexed by paraId, so size the array for the declared bound now; resizing it
     * later would invalidate stream pointers that producers already hold. */
    int32_t streamCount = TMAX(expectedProducerCount, sink->sink.producerCapacity);
    code = taosThreadMutexInit(&output.mutex, NULL);
    if (TSDB_CODE_SUCCESS != code) {
      qError("%s failed to initialize output lock, sink:%p, shard:%d, code:%s", __func__, sink, i, tstrerror(code));
      goto _error;
    }
    output.pBlocks = taosArrayInit(4, sizeof(SDataSharderBlock));
    output.pConsumers = taosArrayInit(1, sizeof(SDataSharderConsumer));
    if (output.pBlocks == NULL || output.pConsumers == NULL) {
      code = terrno;
    } else {
      code = dsSharderCreateStreams(&output, streamCount);
    }
    if (code != TSDB_CODE_SUCCESS || taosArrayPush(pOutputs, &output) == NULL) {
      if (code == TSDB_CODE_SUCCESS) {
        code = terrno;
      }
      if (output.pStreams != NULL) {
        for (int32_t k = 0; k < (int32_t)taosArrayGetSize(output.pStreams); ++k) {
          SDataSharderStream* stream = taosArrayGet(output.pStreams, k);
          if (stream != NULL) {
            dsSharderStreamDestroy(stream);
          }
        }
        taosArrayDestroy(output.pStreams);
      }
      taosArrayDestroy(output.pBlocks);
      taosArrayDestroy(output.pConsumers);
      (void)taosThreadMutexDestroy(&output.mutex);
      qError("%s failed to build output, sink:%p, shard:%d, code:%s", __func__, sink, i, tstrerror(code));
      goto _error;
    }
  }

  for (int32_t i = 0; i < expectedProducerCount; ++i) {
    int32_t routeCount = routesEveryProducer ? outputCount : 1;
    for (int32_t j = 0; j < routeCount; ++j) {
      SDataSharderRoute route = {.paraId = i, .shardId = routesEveryProducer ? j : i};
      if (taosArrayPush(pRoutes, &route) == NULL) {
        code = terrno;
        qError("%s failed to append route, sink:%p, paraId:%d, shard:%d, code:%s", __func__, sink, route.paraId,
               route.shardId, tstrerror(code));
        goto _error;
      }
    }
  }

  code = taosThreadMutexLock(&sink->mutex);
  if (TSDB_CODE_SUCCESS != code) {
    qError("%s failed to lock sink:%p, code:%s", __func__, sink, tstrerror(code));
    goto _error;
  }
  sink->pOutputs = pOutputs;
  sink->pRoutes = pRoutes;
  sink->singleSubplan = expectedProducerCount == 1;
  sink->preparedProducers = expectedProducerCount;
  (void)taosThreadMutexUnlock(&sink->mutex);
  return TSDB_CODE_SUCCESS;

_error:
  dsSharderDestroyOutputs(pOutputs);
  taosArrayDestroy(pRoutes);
  return code;
}

/*
 * Producers that can still replenish one output shard.
 *
 * With outputShardId < 0 this answers the unrouted question -- which producers may run at all --
 * and the answer is "those feeding an output that is not full and not closed". That is the same
 * per-shard low-water walk dsSelectWakeupParas() used to do by recognising this sink by type.
 */
static void dsSharderDumpState(SDataSinkHandle* pHandle) {
  if (pHandle == NULL) {
    return;
  }
  SDataSharderSink* sink = (SDataSharderSink*)pHandle;
  if (taosThreadMutexLock(&sink->mutex) != TSDB_CODE_SUCCESS) {
    return;
  }
  int32_t numOutputs = sink->pOutputs == NULL ? 0 : (int32_t)taosArrayGetSize(sink->pOutputs);
  int32_t numRoutes = sink->pRoutes == NULL ? 0 : (int32_t)taosArrayGetSize(sink->pRoutes);
  qDebug("sharder state dump, sink:%p, mode:%d, outputs:%d, routes:%d, prepared:%d, taskEnd:%d, singleSubplan:%d",
        sink, (int32_t)sink->outputMode, numOutputs, numRoutes, sink->preparedProducers,
        (int32_t)atomic_load_8((int8_t*)&sink->taskEnd), (int32_t)sink->singleSubplan);
  for (int32_t i = 0; i < numOutputs; ++i) {
    SDataSharderOutput* output = taosArrayGet(sink->pOutputs, i);
    if (output == NULL || taosThreadMutexLock(&output->mutex) != TSDB_CODE_SUCCESS) {
      continue;
    }
    qDebug("sharder output dump, sink:%p, shard:%d, expectedProducers:%d, endedProducers:%d, pendingBlocks:%d, "
          "putRows:%" PRId64 ", fetchedRows:%" PRId64 ", shardEnd:%d",
          sink, output->shardId, output->expectedProducers, output->endedProducers,
          dsSharderPendingBlocks(output), output->putRows, output->fetchedRows, (int32_t)output->shardEnd);
    taosThreadMutexUnlock(&output->mutex);
  }
  taosThreadMutexUnlock(&sink->mutex);
}

static int32_t dsSharderSelectParasByShard(SDataSinkHandle* pHandle, int32_t outputShardId, SArray* pParaIds) {
  if (pHandle == NULL || pParaIds == NULL) {
    qError("%s invalid parameter, sink:%p, paraIds:%p", __func__, pHandle, pParaIds);
    return TSDB_CODE_INVALID_PARA;
  }
  SDataSharderSink* sharder = (SDataSharderSink*)pHandle;
  int32_t           code = taosThreadMutexLock(&sharder->mutex);
  if (code != TSDB_CODE_SUCCESS) return code;
  bool outputFound = false;
  for (int32_t i = 0; code == TSDB_CODE_SUCCESS && i < (int32_t)taosArrayGetSize(sharder->pOutputs); ++i) {
    SDataSharderOutput* output = taosArrayGet(sharder->pOutputs, i);
    if (outputShardId >= 0 && (output == NULL || output->shardId != outputShardId)) {
      continue;
    }
    if (outputShardId >= 0) {
      outputFound = true;
    }
    if (output == NULL || taosThreadMutexLock(&output->mutex) != TSDB_CODE_SUCCESS) {
      code = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
      break;
    }
    code = dsSharderDrainStreamsLocked(output);
    if (code != TSDB_CODE_SUCCESS) {
      taosThreadMutexUnlock(&output->mutex);
      break;
    }
    bool low = !output->shardEnd && dsSharderPendingBlocks(output) < DS_BUF_LOW;
    if (low && outputShardId >= 0 && atomic_load_64(&output->cachedBytesAtomic) == 0) {
      output->fetchWake = true;
    }
    if (getenv("TSDB_FETCH_LAT") != NULL) {
      qDebug("SELW ts=%" PRId64 " tid=%" PRId64 " shard=%d pending=%d low=%d",
            (int64_t)taosGetTimestampUs(), (int64_t)taosGetSelfPthreadId(), output->shardId,
            dsSharderPendingBlocks(output), (int32_t)low);
    }
    taosThreadMutexUnlock(&output->mutex);
    if (!low) continue;
    for (int32_t j = 0; j < (int32_t)taosArrayGetSize(sharder->pRoutes); ++j) {
      SDataSharderRoute* route = taosArrayGet(sharder->pRoutes, j);
      if (route == NULL || route->shardId != output->shardId) continue;
      bool duplicate = false;
      for (int32_t k = 0; k < (int32_t)taosArrayGetSize(pParaIds); ++k) {
        if (*(int32_t*)taosArrayGet(pParaIds, k) == route->paraId) {
          duplicate = true;
          break;
        }
      }
      if (!duplicate && taosArrayPush(pParaIds, &route->paraId) == NULL) {
        code = terrno;
        break;
      }
    }
  }
  taosThreadMutexUnlock(&sharder->mutex);
  if (TSDB_CODE_SUCCESS == code && outputShardId >= 0 && !outputFound) {
    code = TSDB_CODE_QRY_INVALID_INPUT;
  }
  return code;
}

/*
 * Give a newly admitted producer the same immutable route set as the producer it grew out of.
 *
 * Only the routing mode decides what "the same routes" means; the manager has already checked that
 * both producers belong to this sink, that the new one is not registered yet, and that the source
 * one exists. Everything here is about this sink's own arrays and per-output producer counts.
 */
static int32_t dsSharderAddProducerRoutes(SDataSinkHandle* pHandle, int32_t paraId, int32_t sourceParaId) {
  if (NULL == pHandle || paraId < 0 || sourceParaId < 0) {
    return TSDB_CODE_INVALID_PARA;
  }
  SDataSharderSink* pSink = (SDataSharderSink*)pHandle;

  SArray* pSourceRoutes = taosArrayInit(2, sizeof(SDataSharderRoute));
  if (NULL == pSourceRoutes) {
    return terrno;
  }

  int32_t code = taosThreadMutexLock(&pSink->mutex);
  if (TSDB_CODE_SUCCESS != code) {
    taosArrayDestroy(pSourceRoutes);
    return code;
  }
  if (pSink->taskEnd) {
    code = TSDB_CODE_ACTION_IN_PROGRESS;
    goto _return;
  }

  if (pSink->outputMode == OUTPUT_SHARD_HASH_GROUP) {
    for (int32_t i = 0; i < (int32_t)taosArrayGetSize(pSink->pOutputs); ++i) {
      const SDataSharderOutput* pOutput = taosArrayGet(pSink->pOutputs, i);
      SDataSharderRoute route = {.paraId = sourceParaId, .shardId = NULL == pOutput ? -1 : pOutput->shardId};
      if (route.shardId < 0 || NULL == taosArrayPush(pSourceRoutes, &route)) {
        code = route.shardId < 0 ? TSDB_CODE_QRY_INVALID_INPUT : terrno;
        goto _return;
      }
    }
  } else {
    for (int32_t i = 0; i < (int32_t)taosArrayGetSize(pSink->pRoutes); ++i) {
      const SDataSharderRoute* pRoute = taosArrayGet(pSink->pRoutes, i);
      if (NULL != pRoute && pRoute->paraId == sourceParaId &&
          NULL == taosArrayPush(pSourceRoutes, pRoute)) {
        code = terrno;
        goto _return;
      }
    }
  }
  if (0 == taosArrayGetSize(pSourceRoutes)) {
    qError("%s source producer has no output route, sourceParaId:%d", __func__, sourceParaId);
    code = TSDB_CODE_QRY_INVALID_INPUT;
    goto _return;
  }
  taosArraySort(pSourceRoutes, dsCompareSharderRoute);

  int32_t routeCount = (int32_t)taosArrayGetSize(pSourceRoutes);
  SDataSharderOutput** pOutputs = taosMemoryCalloc(routeCount, sizeof(*pOutputs));
  if (NULL == pOutputs) {
    code = terrno;
    goto _return;
  }
  code = taosArrayEnsureCap(pSink->pRoutes, taosArrayGetSize(pSink->pRoutes) + routeCount);
  if (TSDB_CODE_SUCCESS != code) {
    taosMemoryFree(pOutputs);
    goto _return;
  }
  int32_t lockedOutputCount = 0;
  for (int32_t i = 0; i < routeCount; ++i) {
    const SDataSharderRoute* pSource = taosArrayGet(pSourceRoutes, i);
    pOutputs[i] = NULL == pSource ? NULL : dsSharderFindOutput(pSink, pSource->shardId);
    if (NULL == pOutputs[i]) {
      qError("%s missing output shard for source route, sourceParaId:%d, shardId:%d", __func__, sourceParaId,
             NULL == pSource ? -1 : pSource->shardId);
      code = TSDB_CODE_QRY_INVALID_INPUT;
      break;
    }
    code = taosThreadMutexLock(&pOutputs[i]->mutex);
    if (TSDB_CODE_SUCCESS != code) {
      break;
    }
    ++lockedOutputCount;
    if (pOutputs[i]->shardEnd) {
      code = TSDB_CODE_ACTION_IN_PROGRESS;
      break;
    }
  }

  if (TSDB_CODE_SUCCESS == code) {
    for (int32_t i = 0; i < routeCount; ++i) {
      const SDataSharderRoute* pSource = taosArrayGet(pSourceRoutes, i);
      SDataSharderRoute route = {.paraId = paraId, .shardId = pSource->shardId};
      void* pSlot = taosArrayReserve(pSink->pRoutes, 1);
      if (NULL == pSlot) {
        code = terrno;
        for (int32_t j = i - 1; j >= 0; --j) {
          --pOutputs[j]->expectedProducers;
          TAOS_UNUSED(taosArrayPop(pSink->pRoutes));
        }
        break;
      }
      TAOS_MEMCPY(pSlot, &route, sizeof(route));
      ++pOutputs[i]->expectedProducers;
    }
  }
  for (int32_t i = lockedOutputCount - 1; i >= 0; --i) {
    (void)taosThreadMutexUnlock(&pOutputs[i]->mutex);
  }
  taosMemoryFree(pOutputs);

_return:
  (void)taosThreadMutexUnlock(&pSink->mutex);
  taosArrayDestroy(pSourceRoutes);
  return code;
}

/*
 * Reset one output shard for the next execution of the same dynamic shard. Everything queued here
 * belongs to the previous execution: the consumer has already been told that execution ended, so
 * leftover blocks are released (an encoded payload is freed, a handed-over block goes back to its
 * producer), the staging builder is dropped, and the completion flags and counters start over.
 */
static int32_t dsSharderResetOutputShard(SDataSinkHandle* pHandle, int32_t outputShardId) {
  if (NULL == pHandle || outputShardId < 0) {
    return TSDB_CODE_INVALID_PARA;
  }
  SDataSharderSink* pSink = (SDataSharderSink*)pHandle;
  int32_t           code = taosThreadMutexLock(&pSink->mutex);
  if (TSDB_CODE_SUCCESS != code) {
    return code;
  }
  SDataSharderOutput* output = dsSharderFindOutput(pSink, outputShardId);
  if (NULL == output) {
    (void)taosThreadMutexUnlock(&pSink->mutex);
    return TSDB_CODE_QRY_INVALID_INPUT;
  }
  code = taosThreadMutexLock(&output->mutex);
  if (TSDB_CODE_SUCCESS != code) {
    (void)taosThreadMutexUnlock(&pSink->mutex);
    return code;
  }
  for (int32_t j = 0; j < (int32_t)taosArrayGetSize(output->pBlocks); ++j) {
    SDataSharderBlock* block = taosArrayGet(output->pBlocks, j);
    if (block != NULL) {
      dsSharderReleaseBlock(block);
    }
  }
  taosArrayClear(output->pBlocks);
  taosArrayClear(output->pConsumers);
  /* The previous execution's producer is over; its stream still holds any undrained blocks and
   * its per-shard batch. Both belong to the execution being reset, not to the next one. */
  if (output->pStreams != NULL) {
    for (int32_t k = 0; k < (int32_t)taosArrayGetSize(output->pStreams); ++k) {
      SDataSharderStream* stream = taosArrayGet(output->pStreams, k);
      if (stream == NULL) {
        continue;
      }
      dsSharderStreamDestroy(stream);
      SDataSharderStream fresh = {.paraId = stream->paraId};
      fresh.pHead = taosMemoryCalloc(1, sizeof(SDataSharderPending));
      if (fresh.pHead == NULL) {
        code = terrno;
        break;
      }
      fresh.pLast = fresh.pHead;
      TAOS_MEMCPY(stream, &fresh, sizeof(fresh));
    }
  }
  output->firstBlock = 0;
  /* A dynamic shard keeps one producer alive across children; only the output state cycles. */
  output->expectedProducers = 1;
  output->endedProducers = 0;
  output->shardEnd = false;
  output->fetchInProgress = false;
  output->cachedBytes = 0;
  (void)atomic_store_64(&output->cachedBytesAtomic, 0);
  output->putRows = 0;
  output->fetchedRows = 0;
  output->fetchCalls = 0;
  int32_t unlockCode = taosThreadMutexUnlock(&output->mutex);
  int32_t sinkUnlockCode = taosThreadMutexUnlock(&pSink->mutex);
  if (TSDB_CODE_SUCCESS == code) {
    code = unlockCode;
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = sinkUnlockCode;
  }
  return code;
}

/* A dynamic shard's producer belongs to exactly the shard the fetch named. */
/* Close a dynamic shard's stream for its consumer; the producer behind it stays alive. */
static int32_t dsSharderEndOutputShard(SDataSinkHandle* pHandle, int32_t outputShardId) {
  if (NULL == pHandle || outputShardId < 0) {
    return TSDB_CODE_INVALID_PARA;
  }
  SDataSharderSink* pSink = (SDataSharderSink*)pHandle;
  int32_t           code = taosThreadMutexLock(&pSink->mutex);
  if (TSDB_CODE_SUCCESS != code) {
    return code;
  }
  SDataSharderOutput* output = dsSharderFindOutput(pSink, outputShardId);
  if (NULL == output) {
    (void)taosThreadMutexUnlock(&pSink->mutex);
    return TSDB_CODE_QRY_INVALID_INPUT;
  }
  /* A dynamic shard is fed by exactly the producer whose id it carries; finish that stream so
   * its batch is queued before the shard is declared done for the consumer. */
  SDataSharderStream* stream = dsSharderStreamFor(output, outputShardId);
  if (stream != NULL) {
    code = dsSharderStreamFinish(stream, output);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = taosThreadMutexLock(&output->mutex);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = dsSharderDrainStreamsLocked(output);
    if (TSDB_CODE_SUCCESS == code) {
      output->shardEnd = true;
    }
    int32_t unlockCode = taosThreadMutexUnlock(&output->mutex);
    if (TSDB_CODE_SUCCESS != unlockCode) {
      code = unlockCode;
    }
  }
  int32_t sinkUnlockCode = taosThreadMutexUnlock(&pSink->mutex);
  if (TSDB_CODE_SUCCESS == code && TSDB_CODE_SUCCESS != sinkUnlockCode) {
    code = sinkUnlockCode;
  }
  return code;
}

static int32_t dsSharderAddProducerRoutesToShard(SDataSinkHandle* pHandle, int32_t paraId, int32_t outputShardId) {
  if (NULL == pHandle || paraId < 0 || outputShardId < 0) {
    return TSDB_CODE_INVALID_PARA;
  }
  SDataSharderSink* pSink = (SDataSharderSink*)pHandle;
  int32_t           code = taosThreadMutexLock(&pSink->mutex);
  if (TSDB_CODE_SUCCESS != code) {
    return code;
  }
  if (pSink->taskEnd) {
    (void)taosThreadMutexUnlock(&pSink->mutex);
    return TSDB_CODE_ACTION_IN_PROGRESS;
  }
  SDataSharderOutput* output = dsSharderFindOutput(pSink, outputShardId);
  if (NULL == output) {
    (void)taosThreadMutexUnlock(&pSink->mutex);
    return TSDB_CODE_QRY_INVALID_INPUT;
  }
  /*
   * The plan may already have published this producer's route: a keep-input sink is prepared
   * for the whole shard capacity, so every producer it can ever take already has its route.
   * Adding it again would both duplicate the route (which the put path rejects) and wait for
   * one producer too many at end of stream.
   */
  for (int32_t i = 0; i < (int32_t)taosArrayGetSize(pSink->pRoutes); ++i) {
    const SDataSharderRoute* pRoute = taosArrayGet(pSink->pRoutes, i);
    if (NULL != pRoute && pRoute->paraId == paraId && pRoute->shardId == outputShardId) {
      (void)taosThreadMutexUnlock(&pSink->mutex);
      return TSDB_CODE_SUCCESS;
    }
  }
  code = taosThreadMutexLock(&output->mutex);
  if (TSDB_CODE_SUCCESS == code) {
    if (output->shardEnd) {
      code = TSDB_CODE_ACTION_IN_PROGRESS;
    } else {
      SDataSharderRoute route = {.paraId = paraId, .shardId = outputShardId};
      if (taosArrayPush(pSink->pRoutes, &route) == NULL) {
        code = terrno;
      } else {
        ++output->expectedProducers;
      }
    }
    int32_t unlockCode = taosThreadMutexUnlock(&output->mutex);
    if (TSDB_CODE_SUCCESS == code && TSDB_CODE_SUCCESS != unlockCode) {
      code = unlockCode;
    }
  }
  int32_t sinkUnlockCode = taosThreadMutexUnlock(&pSink->mutex);
  if (TSDB_CODE_SUCCESS == code && TSDB_CODE_SUCCESS != sinkUnlockCode) {
    code = sinkUnlockCode;
  }
  return code;
}

/*
 * Undo a dynamic route during qworker rollback. The producer has been checked by the manager to be
 * registered-but-not-started; here its routes are dropped and every output it fed forgets it.
 */
static int32_t dsSharderRemoveProducerRoutes(SDataSinkHandle* pHandle, int32_t paraId) {
  if (NULL == pHandle || paraId < 0) {
    return TSDB_CODE_INVALID_PARA;
  }
  SDataSharderSink* pSharder = (SDataSharderSink*)pHandle;
  int32_t           code = taosThreadMutexLock(&pSharder->mutex);
  if (TSDB_CODE_SUCCESS != code) {
    return code;
  }
  SArray* pOutputs = taosArrayInit(2, POINTER_BYTES);
  if (NULL == pOutputs) {
    code = terrno;
    goto _return_sharder;
  }
  for (int32_t i = 0; i < (int32_t)taosArrayGetSize(pSharder->pRoutes); ++i) {
    const SDataSharderRoute* pRoute = taosArrayGet(pSharder->pRoutes, i);
    if (NULL == pRoute || pRoute->paraId != paraId) {
      continue;
    }
    SDataSharderOutput* pOutput = dsSharderFindOutput(pSharder, pRoute->shardId);
    if (NULL == pOutput || NULL == taosArrayPush(pOutputs, &pOutput)) {
      code = NULL == pOutput ? TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR : terrno;
      goto _return_outputs;
    }
  }
  if (0 == taosArrayGetSize(pOutputs)) {
    qError("%s producer has no output route, sink:%p, paraId:%d", __func__, pSharder, paraId);
    code = TSDB_CODE_QRY_INVALID_INPUT;
    goto _return_outputs;
  }
  int32_t lockedCount = 0;
  for (; lockedCount < (int32_t)taosArrayGetSize(pOutputs); ++lockedCount) {
    SDataSharderOutput* pOutput = *(SDataSharderOutput**)taosArrayGet(pOutputs, lockedCount);
    code = taosThreadMutexLock(&pOutput->mutex);
    if (TSDB_CODE_SUCCESS != code) {
      break;
    }
    if (pOutput->expectedProducers <= pOutput->endedProducers) {
      code = TSDB_CODE_ACTION_IN_PROGRESS;
      ++lockedCount;
      break;
    }
  }
  if (TSDB_CODE_SUCCESS == code) {
    for (int32_t i = (int32_t)taosArrayGetSize(pSharder->pRoutes) - 1; i >= 0; --i) {
      const SDataSharderRoute* pRoute = taosArrayGet(pSharder->pRoutes, i);
      if (NULL != pRoute && pRoute->paraId == paraId) {
        taosArrayRemove(pSharder->pRoutes, i);
      }
    }
    for (int32_t i = 0; i < (int32_t)taosArrayGetSize(pOutputs); ++i) {
      SDataSharderOutput* pOutput = *(SDataSharderOutput**)taosArrayGet(pOutputs, i);
      --pOutput->expectedProducers;
    }
  }
  for (int32_t i = lockedCount - 1; i >= 0; --i) {
    SDataSharderOutput* pOutput = *(SDataSharderOutput**)taosArrayGet(pOutputs, i);
    (void)taosThreadMutexUnlock(&pOutput->mutex);
  }

_return_outputs:
  taosArrayDestroy(pOutputs);

_return_sharder:
  (void)taosThreadMutexUnlock(&pSharder->mutex);
  return code;
}

/*
 * Build the sink from the plan node.
 *
 * Nothing here depends on the producer set: the mode, the hash shard count and the GROUP BY slots
 * come from the node, and the producer count arrives through dsPrepareProducers(). Like every
 * other sink, this one takes ownership of the manager and of the node it was built from.
 */
/*
 * Number of leading slots the plan publishes as its targets. The producing operator's blocks can
 * carry additional reserved slots for its own use; a sink serializes only the published part,
 * which is exactly the schema the consumer's exchange was planned with.
 */
static int32_t dsSharderDescOutputCols(const SDataBlockDescNode* pDesc) {
  if (pDesc == NULL || pDesc->pSlots == NULL) {
    return 0;
  }
  int32_t n = 0;
  SNode*  pSlotNode = NULL;
  FOREACH(pSlotNode, pDesc->pSlots) {
    const SSlotDescNode* pSlot = (const SSlotDescNode*)pSlotNode;
    if (!pSlot->output) {
      break;
    }
    ++n;
  }
  return n;
}

int32_t createDataSharder(SDataSinkManager* pManager, SDataSinkNode** ppDataSink, DataSinkHandle* pHandle) {
  if (NULL == pManager || NULL == ppDataSink || NULL == *ppDataSink || NULL == pHandle) {
    qError("%s invalid parameter, manager:%p, node:%p, handle:%p", __func__, pManager,
           NULL == ppDataSink ? NULL : *ppDataSink, pHandle);
    taosMemoryFree(pManager);
    return TSDB_CODE_INVALID_PARA;
  }
  if (nodeType(*ppDataSink) != QUERY_NODE_PHYSICAL_PLAN_SHARDER) {
    qError("%s unexpected plan node, type:%d", __func__, nodeType(*ppDataSink));
    taosMemoryFree(pManager);
    return TSDB_CODE_QRY_INVALID_INPUT;
  }

  SDataSharderNode* pNode = (SDataSharderNode*)*ppDataSink;
  if (OUTPUT_SHARD_NONE == pNode->outputMode || pNode->outputShardCount < 0 ||
      (pNode->replayOutput && pNode->localBlockExchange) ||
      (NULL != pNode->pGroupKeySlots &&
       (pNode->pGroupKeySlots->elemSize != sizeof(int16_t) || taosArrayGetSize(pNode->pGroupKeySlots) <= 0))) {
    qError("%s invalid sharder plan, mode:%d, shardCount:%d, replay:%d, handoff:%d, groupKeySlots:%p", __func__,
           pNode->outputMode, pNode->outputShardCount, (int32_t)pNode->replayOutput,
           (int32_t)pNode->localBlockExchange, pNode->pGroupKeySlots);
    nodesDestroyNode((SNode*)*ppDataSink);
    *ppDataSink = NULL;
    taosMemoryFree(pManager);
    return TSDB_CODE_QRY_INVALID_INPUT;
  }

  SDataSharderSink* sink = taosMemoryCalloc(1, sizeof(*sink));
  if (NULL == sink) {
    int32_t code = terrno;
    qError("%s failed to allocate sink, code:%s", __func__, tstrerror(code));
    nodesDestroyNode((SNode*)*ppDataSink);
    *ppDataSink = NULL;
    taosMemoryFree(pManager);
    return code;
  }

  int32_t code = taosThreadMutexInit(&sink->mutex, NULL);
  if (TSDB_CODE_SUCCESS != code) {
    qError("%s failed to initialize sink lock, code:%s", __func__, tstrerror(code));
    taosMemoryFree(sink);
    nodesDestroyNode((SNode*)*ppDataSink);
    *ppDataSink = NULL;
    taosMemoryFree(pManager);
    return code;
  }

  if (NULL != pNode->pGroupKeySlots) {
    sink->pGroupKeySlots = taosArrayDup(pNode->pGroupKeySlots, NULL);
    if (NULL == sink->pGroupKeySlots) {
      code = terrno;
      qError("%s failed to copy group-key slots, code:%s", __func__, tstrerror(code));
      (void)taosThreadMutexDestroy(&sink->mutex);
      taosMemoryFree(sink);
      nodesDestroyNode((SNode*)*ppDataSink);
      *ppDataSink = NULL;
      taosMemoryFree(pManager);
      return code;
    }
  }
  sink->rangeKeySlot = pNode->rangeKeySlot;
  sink->rangeKeyType = pNode->rangeKeyType;
  sink->shardOrderedOutput = pNode->shardOrderedOutput;
  sink->orderedFetchOwner = 0;
  if (NULL != pNode->pRangeBounds) {
    sink->pRangeBounds = taosArrayDup(pNode->pRangeBounds, NULL);
    if (NULL == sink->pRangeBounds) {
      code = terrno;
      qError("%s failed to copy range bounds, code:%s", __func__, tstrerror(code));
      taosArrayDestroy(sink->pGroupKeySlots);
      (void)taosThreadMutexDestroy(&sink->mutex);
      taosMemoryFree(sink);
      nodesDestroyNode((SNode*)*ppDataSink);
      *ppDataSink = NULL;
      taosMemoryFree(pManager);
      return code;
    }
  }

  sink->sink.fPut = dsSharderPutRejected;
  sink->sink.fPutByProducer = dsSharderPutByProducerHandle;
  sink->sink.producerPutEnabled = true;
  sink->sink.fEndPut = dsSharderEnd;
  sink->sink.fGetLen = dsSharderGetLen;
  sink->sink.fGetData = dsSharderGet;
  sink->sink.fDestroy = dsSharderDestroy;
  sink->sink.fGetCacheSize = dsSharderGetCacheSize;
  sink->sink.fGetFlags = dsSharderGetFlags;
  sink->sink.fPrepareProducers = dsSharderPrepareProducers;
  sink->sink.fEndProducer = dsSharderEndProducer;
  sink->sink.fDumpState = dsSharderDumpState;
  sink->sink.fAddProducerRoutes = dsSharderAddProducerRoutes;
  sink->sink.fRemoveProducerRoutes = dsSharderRemoveProducerRoutes;
  sink->sink.fSelectParasByShard = dsSharderSelectParasByShard;
  sink->sink.fGetDataByShard = dsSharderGetByShard;
  sink->sink.fGetDataByShardConsumer = dsSharderGetByShardConsumer;
  sink->sink.fShardHasQueuedData = dsSharderShardHasQueuedData;
  sink->sink.fSinkHasQueuedData = dsSharderSinkHasQueuedData;
  sink->sink.fGetDataLengthByShardConsumer = dsSharderGetLenByShardConsumer;
  sink->sink.fGetDataLengthByShard = dsSharderGetLenByShard;
  sink->sink.fResetOutputShard = dsSharderResetOutputShard;
  sink->sink.fAddProducerRoutesToShard = dsSharderAddProducerRoutesToShard;
  sink->sink.fEndOutputShard = dsSharderEndOutputShard;

  sink->pManager = pManager;
  sink->pSinkNode = *ppDataSink;
  sink->outputColCount = dsSharderDescOutputCols(pNode->sink.pInputDataBlockDesc);
  sink->precision = pNode->sink.pInputDataBlockDesc != NULL ? pNode->sink.pInputDataBlockDesc->precision : 0;
  sink->outputMode = pNode->outputMode;
  sink->outputShardCount = pNode->outputShardCount;
  sink->localBlockExchange = pNode->localBlockExchange;
  sink->replayOutput = pNode->replayOutput;
  /*
   * An ordered-output sink keeps whole encoded blocks: it must never drop or coalesce entries
   * (the shard sequence is the result), and the client-facing fetch then reads ordinary encoded
   * blocks instead of sealed segments.
   */
  sink->mergeBytes = (!sink->localBlockExchange && !sink->shardOrderedOutput && tsQueryResultMergeBytes > 0)
                         ? tsQueryResultMergeBytes
                         : 0;
  sink->dynamicSchema = pNode->dynamicSchema;
  // Only a handed-over payload owns anything beyond its bytes; an encoded one is plain memory the
  // carrier frees itself. Leaving this unset in copy mode is what keeps the hook a no-op there.
  sink->sink.fReleaseOutputData = sink->localBlockExchange ? dsSharderReleaseOutputData : NULL;

  *ppDataSink = NULL;
  *pHandle = (DataSinkHandle)sink;
  return TSDB_CODE_SUCCESS;
}
