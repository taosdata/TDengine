/*
 * Copyright (c) 2025 TAOS Data, Inc. <jhtao@taosdata.com>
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

#ifndef _TD_STREAM_NOTIFY_PERSIST_H_
#define _TD_STREAM_NOTIFY_PERSIST_H_

#include "executor.h"

#ifdef __cplusplus
extern "C" {
#endif

/*
 * Per-task notification buffering.
 *
 * A task owns one context. Every execution of that task takes one round from it. A round buffers
 * complete event JSON objects, packs them into rows that never exceed STREAM_NOTIFY_PERSIST_ROW_MAX_BYTES
 * once the whole row is serialized, and hands sealed rows to the fixed-target inserter while holding
 * the task's send lease. Everything a round has buffered, and everything in flight, counts against
 * the task budget, so a waiting execution cannot flush past it.
 *
 * Nothing here takes a task or execMgr lock while holding its own: the context lock is released
 * before any submit, and a waiting round blocks on the context condition until budget is released
 * or the drop commits.
 */

#define STREAM_NOTIFY_PERSIST_ROW_MAX_BYTES 32768
#define STREAM_NOTIFY_PERSIST_BUDGET_BYTES  (1024 * 1024)

typedef struct SStreamNotifyPersistContext SStreamNotifyPersistContext;
typedef struct SStreamNotifyPersistRound   SStreamNotifyPersistRound;

typedef struct SStreamNotifyPersistOpenParam {
  SStreamNotifyTarget     target;
  int64_t                 streamId;
  int64_t                 taskId;
  char                    streamName[TSDB_STREAM_FNAME_LEN];
  int32_t                 budgetBytes;  // 0 = STREAM_NOTIFY_PERSIST_BUDGET_BYTES
  int32_t                 rowMaxBytes;  // 0 = STREAM_NOTIFY_PERSIST_ROW_MAX_BYTES
  FStreamNotifyUnitSubmit submitFp;
  void                   *submitParam;
  FStreamNotifyConfirmRows confirmRowsFp;
  void                   *confirmRowsParam;
} SStreamNotifyPersistOpenParam;

typedef struct SStreamNotifyPersistStats {
  int32_t numOfEvents;     // events this round accepted
  int32_t numOfRows;       // complete rows this round sealed
  int32_t numOfOversize;   // events refused because one row cannot hold them
  int32_t numOfRejected;   // events or rows discarded before the sink accepted them
  int32_t numOfSubmitted;  // rows the sink accepted
  int32_t numOfSkipped;    // rows the target already held
  int32_t numOfFailed;     // rows the sink could not store
  int32_t numOfUnconfirmed;  // rows sent without a definitive outcome
  int32_t numOfRetried;    // attempts the sink repeated
  int32_t numOfDropped;    // rows discarded because the drop was already committed
  int32_t code;            // first sink error the round saw, TSDB_CODE_SUCCESS if none
  uint64_t confirmedLogicalRows;
} SStreamNotifyPersistStats;

// Bytes a complete row occupies for `numOfEvents` events totalling `eventBytes` of JSON, including
// the stream name escaped, the key names, the commas and the two closing brackets.
int32_t streamNotifyPersistRowEnvelopeBytes(const char *streamName, int32_t numOfEvents, int32_t eventBytes);

int32_t streamNotifyPersistOpen(const SStreamNotifyPersistOpenParam *pParam, SStreamNotifyPersistContext **ppContext);
// Refuses once the context is closing: a stopped task must not collect new notifications.
int32_t streamNotifyPersistBeginRound(SStreamNotifyPersistContext *pContext, SStreamNotifyPersistRound **ppRound);
// Appends one complete event, copying it. Flushes the round's own sealed rows first when the task
// budget is short, and waits for other rounds to release theirs when it has nothing to flush.
int32_t streamNotifyPersistAppend(SStreamNotifyPersistRound *pRound, const char *pEventJson, int32_t eventBytes);
int32_t streamNotifyPersistAppendResult(SStreamNotifyPersistRound *pRound, const char *pEventJson, int32_t eventBytes,
                                        uint64_t logicalRows);
// Defers logical row accounting until the owner knows the outcome of this batch's push.
int32_t streamNotifyPersistAppendDeferred(SStreamNotifyPersistRound *pRound, const char *pEventJson,
                                          int32_t eventBytes, uint64_t logicalRows);
uint64_t streamNotifyPersistResolveDeferred(SStreamNotifyPersistRound *pRound, bool pushed);
int32_t streamNotifyPersistEventMaxBytes(const SStreamNotifyPersistRound *pRound);
void    streamNotifyPersistRejectEvent(SStreamNotifyPersistRound *pRound, int32_t code, bool oversize);
// Staging for work whose effect is not committed yet: staged events become committable only on
// commit, and a rollback frees them without them ever reaching a row.
int32_t streamNotifyPersistStage(SStreamNotifyPersistRound *pRound, const char *pEventJson, int32_t eventBytes);
int32_t streamNotifyPersistCommitStage(SStreamNotifyPersistRound *pRound);
int32_t streamNotifyPersistRollbackStage(SStreamNotifyPersistRound *pRound);
// Flushes what is left of this round, releases its producer reference and sets *ppRound to NULL.
int32_t streamNotifyPersistEndRound(SStreamNotifyPersistRound **ppRound, SStreamNotifyPersistStats *pStats);
// Discards everything this round buffered, then releases it like EndRound: a round whose effect was
// rolled back must not leave rows behind.
int32_t streamNotifyPersistAbortRound(SStreamNotifyPersistRound **ppRound);
// Collects one execution's notifications in a single round. The caller serializes each event once
// and hands every event of the execution over here, so a notification that goes to N destinations
// is still one row. `pStats` may be NULL when the caller has no result to report.
int32_t streamNotifyPersistCollectEvents(SStreamNotifyPersistContext *pContext, const char *const *ppEventJson,
                                         const int32_t *pEventBytes, int32_t numOfEvents,
                                         SStreamNotifyPersistStats *pStats);
// Stops collecting, waits for producers and the send lease, then frees everything. `dropCommitted`
// discards still buffered rows instead of sending them.
int32_t streamNotifyPersistClose(SStreamNotifyPersistContext **ppContext, bool dropCommitted);
// Bytes this context currently holds against the task budget, including rows in flight.
int64_t streamNotifyPersistReservedBytes(SStreamNotifyPersistContext *pContext);

#ifdef __cplusplus
}
#endif

#endif /*_TD_STREAM_NOTIFY_PERSIST_H_*/
