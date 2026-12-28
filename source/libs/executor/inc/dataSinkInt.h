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

#ifndef _DATA_SINK_INT_H
#define _DATA_SINK_INT_H

#ifdef __cplusplus
extern "C" {
#endif

#include "dataSinkMgt.h"
#include "plannodes.h"
#include "storageapi.h"
#include "tcommon.h"

struct SDataSinkHandle;

typedef struct SDataSinkManager {
  SDataSinkMgtCfg cfg;
  SStorageAPI*    pAPI;
} SDataSinkManager;

typedef int32_t (*FPutDataBlock)(struct SDataSinkHandle* pHandle, const SInputData* pInput, bool* pContinue);
typedef int32_t (*FPutDataBlockByProducer)(struct SDataSinkHandle* pHandle, int32_t paraId,
                                           const SInputData* pInput, bool* pContinue);
typedef void (*FEndPut)(struct SDataSinkHandle* pHandle, uint64_t useconds);
typedef void (*FReset)(struct SDataSinkHandle* pHandle);
typedef void (*FGetDataLength)(struct SDataSinkHandle* pHandle, int64_t* pLen, int64_t* pRowLen, bool* pQueryEnd);
typedef int32_t (*FGetDataBlock)(struct SDataSinkHandle* pHandle, SOutputData* pOutput);
typedef int32_t (*FDestroyDataSinker)(struct SDataSinkHandle* pHandle);
typedef int32_t (*FGetCacheSize)(struct SDataSinkHandle* pHandle, uint64_t* size);
typedef int32_t (*FGetSinkFlags)(struct SDataSinkHandle* pHandle, uint64_t* flags);

/*
 * Optional per-sink behaviour. Every entry below is NULL for a sink that does not need it, and the
 * sink manager asks the handle instead of remembering which sinks exist. That is what keeps
 * dataSinkMgt.c free of any single sink's internals: it owns the producer registry and the output
 * shard catalogue, and forwards everything else to the handle it was given.
 */

/* The plan knows how many producers a sink will have only after admission has run, so the count
 * arrives through dsPrepareProducers(). A sink that indexes its outputs by producer derives them
 * here; the ones that do not leave this NULL. */
typedef int32_t (*FPrepareProducers)(struct SDataSinkHandle* pHandle, int32_t expectedProducerCount);

/* One producer finished. A sink that must close output shards per producer tracks it here; the
 * registry's own end accounting is done by the sink manager either way. */
typedef void (*FEndProducer)(struct SDataSinkHandle* pHandle, int32_t paraId, int32_t* pCode);
/* Depth of the client's in-flight fetches; > 1 enables a sink path that lets each producer
 * encode and seal its own result blocks. NULL/0 keeps the legacy behaviour. */
typedef int32_t (*FSetFetchWindow)(struct SDataSinkHandle* pHandle, int32_t window);

/* Immutable output-shard routes: which output shards a producer publishes to. Only a routed sink
 * implements these, so dsAddProducerRoutes()/dsRemoveProducerRoutes() fail on any other sink. */
typedef int32_t (*FAddProducerRoutes)(struct SDataSinkHandle* pHandle, int32_t paraId, int32_t sourceParaId);
typedef int32_t (*FRemoveProducerRoutes)(struct SDataSinkHandle* pHandle, int32_t paraId);

/* Producers that can still replenish one output shard. NULL means "every unfinished producer can",
 * which is what a single-output sink always wants. */
typedef int32_t (*FSelectParasByShard)(struct SDataSinkHandle* pHandle, int32_t outputShardId, SArray* pParaIds);

/* Per-shard reads. NULL means the sink has exactly one output, shard 0, served by fGetData/fGetLen. */
typedef int32_t (*FGetDataByShard)(struct SDataSinkHandle* pHandle, int32_t outputShardId, SOutputData* pOutput);
typedef void (*FGetDataLengthByShard)(struct SDataSinkHandle* pHandle, int32_t outputShardId, int64_t* pLen,
                                      int64_t* pRawLen, bool* pQueryEnd);
/* Per-consumer variants: exchangeId identifies the consumer exchange. NULL falls back to the
 * legacy per-shard callback. */
typedef int32_t (*FGetDataByShardConsumer)(struct SDataSinkHandle* pHandle, int32_t outputShardId,
                                           uint64_t exchangeId, SOutputData* pOutput);
typedef void (*FGetDataLengthByShardConsumer)(struct SDataSinkHandle* pHandle, int32_t outputShardId,
                                              uint64_t exchangeId, int64_t* pLen, int64_t* pRawLen,
                                              bool* pQueryEnd);

/* Lock-free "does this shard hold a block right now" probe for the local wake-up path. NULL means
 * the sink cannot answer, which callers read as "assume it does". See dsShardHasQueuedData(). */
typedef bool (*FShardHasQueuedData)(struct SDataSinkHandle* pHandle, int32_t outputShardId);
typedef bool (*FSinkHasQueuedData)(struct SDataSinkHandle* pHandle);

/* Release what one output payload owns beyond its bytes. NULL for a sink whose payload owns nothing,
 * which is every sink that emits encoded bytes only. See dsReleaseOutputData(). */
typedef void (*FReleaseOutputData)(struct SDataSinkHandle* pHandle, const void* pPayload);

/* Human-readable state dump for diagnostics. Called when a scheduler observes a task stuck in a
 * state no producer can advance; the sink logs its own progress counters at WARN level. */
typedef void (*FDumpState)(struct SDataSinkHandle* pHandle);

/* Dynamic shard producer: a shard's producer has finished one execution and the next execution
 * on the same shard starts from a clean output (no queued blocks, no ended producer, closed flag
 * cleared). The sink that indexes outputs by producer implements it; every other sink leaves it
 * NULL. */
typedef int32_t (*FResetOutputShard)(struct SDataSinkHandle* pHandle, int32_t outputShardId);
typedef int32_t (*FEndOutputShard)(struct SDataSinkHandle* pHandle, int32_t outputShardId);

/* Add one producer route that targets exactly this output shard. Unlike FAddProducerRoutes, which
 * models the new producer on an existing one's routes, this is the KEEP_INPUT shape: the dynamic
 * shard's producer belongs to the shard the fetch named. */
typedef int32_t (*FAddProducerRoutesToShard)(struct SDataSinkHandle* pHandle, int32_t paraId,
                                             int32_t outputShardId);

typedef struct SDataSinkHandle {
  FPutDataBlock      fPut;
  FEndPut            fEndPut;
  FReset             fReset;
  FGetDataLength     fGetLen;
  FGetDataBlock      fGetData;
  FDestroyDataSinker fDestroy;
  FGetCacheSize      fGetCacheSize;
  FGetSinkFlags      fGetFlags;
  /* Optional extension kept after the legacy vtable for ABI compatibility. */
  FPutDataBlockByProducer fPutByProducer;
  bool               producerPutEnabled;
  /* Optional per-sink behaviour, see the typedef comments above. All NULL by default. */
  FPrepareProducers       fPrepareProducers;
  FEndProducer            fEndProducer;
  FSetFetchWindow         fSetFetchWindow;
  FAddProducerRoutes      fAddProducerRoutes;
  FRemoveProducerRoutes   fRemoveProducerRoutes;
  FSelectParasByShard     fSelectParasByShard;
  FGetDataByShard         fGetDataByShard;
  FGetDataLengthByShard   fGetDataLengthByShard;
  FGetDataByShardConsumer fGetDataByShardConsumer;
  FGetDataLengthByShardConsumer fGetDataLengthByShardConsumer;
  FShardHasQueuedData     fShardHasQueuedData;
  FSinkHasQueuedData      fSinkHasQueuedData;
  FReleaseOutputData      fReleaseOutputData;
  FDumpState              fDumpState;
  FResetOutputShard       fResetOutputShard;
  FAddProducerRoutesToShard fAddProducerRoutesToShard;
  FEndOutputShard         fEndOutputShard;
  /* Upper bound on the producer ids a dynamic-shard subplan may ever register.  The producer set
   * itself is still grown on demand; a sink that indexes per-producer state (the sharder's
   * streams) sizes its arrays for this bound so they never have to be resized while a producer
   * holds a stream pointer.  0 means "no static bound". */
  int32_t producerCapacity;
} SDataSinkHandle;

int32_t createDataDispatcher(SDataSinkManager* pManager, SDataSinkNode** ppDataSink, DataSinkHandle* pHandle,
                             bool processOneBlock);
int32_t createDataSharder(SDataSinkManager* pManager, SDataSinkNode** ppDataSink, DataSinkHandle* pHandle);
int32_t createDataDeleter(SDataSinkManager* pManager, SDataSinkNode** ppDataSink, DataSinkHandle* pHandle,
                          void* pParam);
int32_t createDataInserter(SDataSinkManager* pManager, SDataSinkNode** ppDataSink, DataSinkHandle* pHandle,
                           void* pParam);
int32_t createStreamDataInserter(SDataSinkManager* pManager, DataSinkHandle* pHandle, void* pParam);

#ifdef __cplusplus
}
#endif

#endif /*_DATA_SINK_INT_H*/
