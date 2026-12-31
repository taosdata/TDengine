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

#ifndef _DATA_SINK_MGT_H
#define _DATA_SINK_MGT_H

#include <stdint.h>
#ifdef __cplusplus
extern "C" {
#endif

#include "executor.h"
#include "os.h"
#include "plannodes.h"
#include "thash.h"

#define DS_BUF_LOW   1
#define DS_BUF_FULL  2
#define DS_BUF_EMPTY 3

/* The sink allocates its buffers from the caller's mempool session. */
#define DS_FLAG_USE_MEMPOOL (1 << 0)
#define DS_FLAG_PROCESS_ONE_BLOCK (1 << 1)
// Every queued result is a sealed block, so the fetch side can take it as zero-copy segments and
// does not need a full-size response buffer.
#define DS_FLAG_SEALED_OUTPUT (1 << 2)
// A handoff sink whose routing COPIES the put block's rows into its own batches: the caller still
// owns the input block after a successful put and must give it back to the block pool itself.
#define DS_FLAG_COPY_INPUT (1 << 3)

#define DS_LOCAL_BLOCK_EXCHANGE_MAX_BLOCKS_PER_QUERY 2U
#define DS_LOCAL_BLOCK_EXCHANGE_MAX_ROWS_PER_QUERY   4194304ULL


struct SSDataBlock;

typedef struct SDeleterRes {
  uint64_t suid;
  SArray*  uidList;
  int64_t  skey;
  int64_t  ekey;
  int64_t  affectedRows;
  char     tableName[TSDB_TABLE_NAME_LEN];
  char     tsColName[TSDB_COL_NAME_LEN];
  int8_t   secureDelete;
  // SArray<SDeleteInterval>, set only when a column filter drives the delete. In-process only:
  // never encoded onto the wire (mirrors SDeleteRes.pSplitPoints in tmsg.h, which this field is
  // copied into by qwGetDeleteResFromSink). Ownership: the producer (dataDeleter.c's
  // putRangeDeleteRes) transfers ownership into pIntervals and nulls its own copy of the pointer,
  // so every SDeleterRes instance must be zero-initialized before use -- an uninitialized
  // pIntervals here would otherwise be read/freed as a garbage pointer by whoever destroys it.
  SArray*  pIntervals;
} SDeleterRes;

typedef struct SDeleterParam {
  uint64_t suid;
  SArray*  pUidList;
  int8_t   secureDelete;
} SDeleterParam;

typedef enum {
  AUTO_CREATE_TABLE_UNKNOWN = 0,
  AUTO_CREATE_TABLE_STABLE,
  AUTO_CREATE_TABLE_STREAM_STABLE,
  AUTO_CREATE_TABLE_STREAM_NORMAL,
} AUTO_CREATE_TABLE_MODE;

typedef struct SInserterParam {
  SReadHandle*          readHandle;
  SStreamInserterParam* streamInserterParam;
} SInserterParam;

typedef struct SDataSinkStat {
  uint64_t cachedSize;
} SDataSinkStat;

typedef struct SDataSinkMgtCfg {
  int8_t   compress;
  uint32_t maxDataBlockNum;  // todo: this should be numOfRows?
  uint32_t maxDataBlockNumPerQuery;
  uint32_t maxDataBlockNumPerLocalBlockQuery;
  uint64_t maxDataRowsPerQuery;
  // Byte budget for the ENCODED result data a single query may buffer in its sink.  Counting
  // queued blocks is not enough to bound the byte count when values are multi-megabyte, so the
  // sink also reports DS_BUF_FULL once it holds this many encoded bytes.  <= 0 disables the
  // byte test and keeps the legacy block-count-only behaviour.
  //
  // What is counted is the queued payload length (the buffer's `dataLen`, i.e. the COMPRESSED
  // length when compression is on), not the heap footprint: each queued entry is allocated for
  // the uncompressed (or LZ4-bound) size, so with compression enabled the process memory can
  // exceed this budget by the compression factor.  That is deliberate - the same counter backs
  // the qnode-load statistic `cacheDataSize` (dsDataSinkGetCacheSize -> qload.cacheDataSize),
  // which is meant to report cached encoded data, and compressed bytes are what actually has
  // to be held for the query.  Do not read this as a hard process-memory cap; the large-value
  // case it exists for (BLOB) does not compress, so the two coincide there.
  int64_t maxDataBytesPerQuery;
} SDataSinkMgtCfg;

// Decide the buffer status of a result sink from what it currently holds.  Both the number of
// queued blocks and the encoded byte count are considered: the byte limit is what bounds the
// accumulated payload for large values, while the block limit also covers many tiny blocks.
// Whichever is reached first applies.  blockNums == 0 is EMPTY so that an idle sink never looks
// FULL.  `cachedBytes` is the encoded payload the sink holds, not its heap footprint - see the
// note on maxDataBytesPerQuery.
static inline int32_t dsCalcBufStatus(const SDataSinkMgtCfg* pCfg, int32_t blockNums, uint64_t cachedBytes) {
  if (blockNums <= 0) {
    return DS_BUF_EMPTY;
  }

  if ((uint32_t)blockNums >= pCfg->maxDataBlockNumPerQuery) {
    return DS_BUF_FULL;
  }

  if (pCfg->maxDataBytesPerQuery > 0 && (int64_t)cachedBytes >= pCfg->maxDataBytesPerQuery) {
    return DS_BUF_FULL;
  }

  return DS_BUF_LOW;
}

int32_t dsDataSinkMgtInit(SDataSinkMgtCfg* cfg, SStorageAPI* pAPI, void** ppSinkManager);

typedef struct SStreamCreateTable {
  char    name[TSDB_TABLE_NAME_LEN];
  SArray* tagVals;
} SStreamCreateTable;

typedef struct SStreamDataInserterInfo {
  bool    isAutoCreateTable;
  int8_t  triggerPrecision;  // trigger precision + 1; zero disables expired-row filtering
  int64_t affectedRows;      // -1 uses the original block count; otherwise the filtered submit reply
  int64_t streamId;
  int64_t groupId;
  char*   tbName;
  SArray* pTagVals;  // SArray<SStreamTagInfo>
  const struct SStreamResultAdmission* resultAdmission;
  struct SStreamResultWait*            resultWait;
  SArray*                              createGroups;   // SArray<SStreamCreateGroup>, results returned in place
  SArray*                              createTables;   // SArray<SStreamCreateTable>, borrowed on the initial call
  int64_t                              createStartUs;  // local monotonic start of the precreate request budget
} SStreamDataInserterInfo;

typedef struct SInputData {
  const struct SSDataBlock* pData;
  SStreamDataInserterInfo*  pStreamDataInserterInfo;
  void*                     pTask;
  // Who produced pData, for a sink that hands the block over instead of copying it. The sink keeps
  // these ids with the queued block and stamps them on the payload it later emits, which is how the
  // block finds its way back to the pool it came from. Borrowed for the duration of the call only.
  //
  // NULL means the caller has no producer identity to give (and means the same as "not handoff" to
  // every sink, since a sink only reads it when its own plan says blocks are handed over).
  const SLocalBlockOrigin* pOrigin;
  // True when the caller transferred ownership: the sink may keep the block (read it later) and must
  // return it to pOrigin's owner when it is done. False means the block is borrowed for this call.
  bool handedOff;
} SInputData;

typedef struct SDataSeg {
  void*   pData;
  int32_t len;
} SDataSeg;

typedef struct SOutputData {
  int32_t numOfBlocks;
  int64_t numOfRows; // int32_t changed to int64_t
  int32_t numOfCols;
  int8_t  compressed;
  char*   pData;
  bool    queryEnd;
  int32_t bufStatus;
  int64_t useconds;
  int8_t  precision;
  // A sink that keeps the payload in pieces (the incremental result block builder) can hand the
  // pieces out instead of copying them into pData. The consumer owns them until releaseSegOwner
  // runs, and must send them in order after the payload prefix.
  bool      wantSegments;
  // Set by a consumer that sized its buffer for the prefix only and can therefore take nothing
  // but the zero-copy pieces. A sink holding a copied block must fail instead of writing it into
  // that undersized buffer.
  bool      segsOnly;
  SDataSeg* pSegs;
  int32_t   numSegs;
  void*     pSegOwner;
  void    (*releaseSegOwner)(void*);
} SOutputData;

typedef struct SDataSinkProducerHandle SDataSinkProducerHandle;
typedef SDataSinkProducerHandle* DataSinkProducerHandle;

/* Per-producer DML completion state.  A sink owns the instance and updates it
 * only while holding its result lock; callers observe a stable code and row
 * count after the producer has ended. */
typedef struct SProducerCommitResult {
  int32_t paraId;
  int32_t code;
  int64_t affectedRows;
  bool    callbackDone;
} SProducerCommitResult;

/* Runtime output-shard metadata.  The dispatcher remains the compatibility
 * implementation for sinks which do not publish shards. */
typedef struct SDataSinkOutputShardDesc {
  int32_t  outputShardId;
  uint64_t outputShardVersion;
} SDataSinkOutputShardDesc;

#define LOCAL_FETCH_BLOCK_MAGIC ((uint32_t)0x5344424c)
// One result block travelling as a pointer instead of encoded bytes.
//
// This is an ordinary payload as far as every carrier between the sink and the consumer is
// concerned: the sink reports its size as the "length" of one unit of result and copies these bytes
// into the caller's buffer exactly as it copies an encoded block. Nothing on the way needs to know
// what it means; only the consumer interprets it, and it knows from its own plan that this source
// was planned for block handoff.
//
// Ownership: whoever holds the block is responsible for it. Releasing it means returning it to the
// task named by `origin` -- see qReturnHandoffBlockByIds(); when that task can no longer be found,
// the holder is its only owner and destroys it. The identity travels with the block as ids rather
// than as a task pointer, because producer and consumer are separate tasks: a pointer captured here
// can be freed while the block is still being read.
typedef struct SLocalFetchBlock {
  uint32_t            magic;
  bool                queryEnd;  // the producer will publish nothing after this block
  SLocalBlockOrigin   origin;
  struct SSDataBlock* pBlock;
} SLocalFetchBlock;

int32_t dsPrepareProducers(DataSinkHandle sink, int32_t expectedProducerCount);

/* Declare the highest producer id a dynamic-shard subplan may register later.  Must be called
 * before dsPrepareProducers(); it sizes per-producer state for that bound without making those
 * producers part of the initial set (they still register and end on demand). */
void dsSetProducerCapacity(DataSinkHandle sink, int32_t capacity);

/* Logs the sink's own progress state at WARN level when the sink implements it. Diagnostics only. */
void dsDumpSinkState(DataSinkHandle sink);
/**
 * Reserve one additional producer which will publish to the same immutable
 * output-shard route set as an existing producer. The caller must register
 * the returned paraId with dsRegisterProducer() before it can put data.
 */
int32_t dsAddProducerRoutes(DataSinkHandle sink, int32_t paraId, int32_t sourceParaId);
/**
 * Undo a dynamic route during qworker rollback. A producer may have been
 * registered, but it must not have started, ended, or failed.
 */
int32_t dsRemoveProducerRoutes(DataSinkHandle sink, int32_t paraId);
/**
 * Reset one output shard for the next execution of the same dynamic shard: drop queued blocks,
 * clear the staged builder and the completed/closed flags, and reset the per-output counters. The
 * shard's producer is expected to be released (or replaced) by the caller.
 */
int32_t dsResetOutputShard(DataSinkHandle sink, int32_t outputShardId);
/**
 * Close one output shard for its consumer without ending the producer behind it. A dynamic
 * shard keeps one producer for the whole query and cycles children: each child's stream ends
 * here, and the next child resets the same output.
 */
int32_t dsEndOutputShard(DataSinkHandle sink, int32_t outputShardId);
/**
 * Add one producer route that publishes to exactly this output shard. This is the KEEP_INPUT
 * shape used by dynamic shards: the producer is bound to the shard the fetch named, not to the
 * route set of another producer.
 */
int32_t dsAddProducerRoutesToShard(DataSinkHandle sink, int32_t paraId, int32_t outputShardId);

int32_t dsRegisterProducer(DataSinkHandle sink, int32_t paraId, DataSinkProducerHandle* ppProducer);
int32_t dsPutDataBlockByProducer(DataSinkProducerHandle producer, const SInputData* pInput, bool* pContinue);
int32_t dsEndPutByProducer(DataSinkProducerHandle producer, uint64_t useconds);

/* Declare the client's in-flight fetch depth to the sink. Sinks without a parallel result path
 * ignore it. */
int32_t dsSetFetchWindow(DataSinkHandle sink, int32_t window);
int32_t dsFailProducer(DataSinkProducerHandle producer, int32_t code);
void    dsReleaseProducer(DataSinkProducerHandle producer);
int32_t dsSelectWakeupParas(DataSinkHandle sink, SArray* pParaIds);
/** Select unfinished producers which can replenish one output shard. */
int32_t dsSelectWakeupParasByOutputShard(DataSinkHandle sink, int32_t outputShardId, SArray* pParaIds);
int32_t dsGetOutputShard(DataSinkHandle sink, int32_t outputShardId, SOutputData* pOutput);
int32_t dsGetOutputShardForConsumer(DataSinkHandle sink, int32_t outputShardId, uint64_t exchangeId,
                                    SOutputData* pOutput);
int32_t dsGetOutputShardLength(DataSinkHandle sink, int32_t outputShardId, int64_t* pLen, int64_t* pRawLen,
                               bool* pQueryEnd);
int32_t dsGetOutputShardLengthForConsumer(DataSinkHandle sink, int32_t outputShardId, uint64_t exchangeId,
                                          int64_t* pLen, int64_t* pRawLen, bool* pQueryEnd);
/*
 * Whether one output shard has a block queued (or on its way) right now.
 *
 * A waiter woken by a producer put uses this to skip shards that hold nothing: waking a fetch that
 * has no data to take means claiming and re-queueing its request, and doing that for every shard on
 * every put turns the wake-up path into the query's bottleneck. The check is a lock-free read of a
 * counter and only answers for what the sink has accepted so far; a sink that does not publish the
 * counter reports true, which keeps the caller's original behaviour.
 */
bool dsShardHasQueuedData(DataSinkHandle sink, int32_t outputShardId);

/*
 * Whether the sink holds any block at all right now (any output shard). A producer put wakes
 * parked fetches only when this is true: with nothing queued there is nothing to hand out, and
 * the wake-up walk would just take the task lock for every parked request. Same contract as
 * dsShardHasQueuedData(): a sink that cannot answer reports true.
 */
bool dsSinkHasQueuedData(DataSinkHandle sink);
int32_t dsConfigureOutputShards(DataSinkHandle sink, EOutputShardMode mode, int32_t shardCount,
                                uint64_t version);
int32_t dsGetOutputShardList(DataSinkHandle sink, SArray** ppShards, uint64_t* pVersion);

/**
 * Create a subplan's datasinker handle for all later operations.
 * @param pDataSink
 * @param pHandle output
 * @return error code
 */
int32_t dsCreateDataSinker(void* pSinkManager, SDataSinkNode** ppDataSink, DataSinkHandle* pHandle, void* pParam, const char* id, bool processOneBlock);

int32_t dsDataSinkGetCacheSize(SDataSinkStat* pStat);

/**
 * Put the result set returned by the executor into datasinker.
 * @param handle
 * @param pRes
 * @return error code
 */
int32_t dsPutDataBlock(DataSinkHandle handle, const SInputData* pInput, bool* pContinue);

void dsEndPut(DataSinkHandle handle, uint64_t useconds);

void dsReset(DataSinkHandle handle);

/**
 * Get the length of the data returned by the next call to dsGetDataBlock.
 * @param handle
 * @param pLen data length
 */
void dsGetDataLength(DataSinkHandle handle, int64_t* pLen, int64_t* pRawLen, bool* pQueryEnd);

/**
 * Get data, the caller needs to allocate data memory.
 * @param handle
 * @param pOutput output
 * @param pStatus output
 * @return error code
 */
int32_t dsGetDataBlock(DataSinkHandle handle, SOutputData* pOutput);

/**
 * Release what one output payload carries beyond its bytes, for a payload that will be dropped
 * instead of delivered.
 *
 * Most payloads own nothing but their bytes, and the carrier frees those. A payload may however
 * hand over something that the bytes only point at -- a result block travelling as a pointer, for
 * instance -- and then freeing the bytes alone leaks it. The carrier cannot tell the two apart and
 * must not try to: it reports the payload it is dropping and the sink decides. A sink whose payload
 * owns nothing leaves the hook unset, which makes this a no-op.
 *
 * @param handle   the sink that produced the payload
 * @param pPayload the payload bytes, exactly as the sink filled them in
 */
void dsReleaseOutputData(DataSinkHandle handle, const void* pPayload);

int32_t dsGetCacheSize(DataSinkHandle handle, uint64_t* pSize);

/**
 * After dsGetStatus returns DS_NEED_SCHEDULE, the caller need to put this into the work queue.
 * @param ahandle
 * @param pItem
 */
void dsScheduleProcess(void* ahandle, void* pItem);

/**
 * Destroy the datasinker handle.
 * @param handle
 */
void dsDestroyDataSinker(DataSinkHandle handle);

int32_t dsGetSinkFlags(DataSinkHandle handle, uint64_t* pFlags);


#ifdef __cplusplus
}
#endif

#endif /*_DATA_SINK_MGT_H*/
