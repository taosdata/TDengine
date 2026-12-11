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

#include "streamNotifyPersist.h"

#include "os.h"
#include "stream.h"
#include "taoserror.h"
#include "tarray.h"
#include "tstrbuild.h"

// {"streamName":"  then the escaped name,  ","events":[  then the events,  ]}
#define NOTIFY_ROW_HEAD_BYTES 15
#define NOTIFY_ROW_MID_BYTES  12
#define NOTIFY_ROW_TAIL_BYTES 2

typedef struct SNotifyBufferedEvent {
  char   *pJson;
  int32_t bytes;
  uint64_t logicalRows;
  uint64_t deferredLogicalRows;
} SNotifyBufferedEvent;

typedef struct SNotifySealedRow {
  char    *pJson;
  int32_t  bytes;
  int64_t  reservedBytes;
  uint64_t logicalRows;
  uint64_t deferredLogicalRows;
  int64_t  ts;
  char     messageId[STREAM_NOTIFY_MESSAGE_ID_LEN + 1];
} SNotifySealedRow;

struct SStreamNotifyPersistContext {
  TdThreadMutex lock;
  TdThreadCond  cond;
  bool          stopping;
  bool          dropCommitted;
  int32_t       numOfProducers;
  bool          sendLeaseHeld;
  int64_t       reservedBytes;
  int64_t       budgetBytes;
  int32_t       rowMaxBytes;
  char          streamName[TSDB_STREAM_FNAME_LEN];
  char         *pEscapedName;
  int32_t       escapedNameBytes;
  SStreamNotifyInserter *pInserter;
};

struct SStreamNotifyPersistRound {
  SStreamNotifyPersistContext *pContext;
  SArray      *pEvents;  // SNotifyBufferedEvent of the row being filled
  SArray      *pRows;    // SNotifySealedRow waiting for the send lease
  SArray      *pStaged;  // SNotifyBufferedEvent of a stage that is not committed yet
  int32_t      bufferedBytes;
  int64_t      bufferedReservedBytes;
  int64_t      reservedBytes;
  uint64_t     confirmedDeferredRows;
  SStreamNotifyPersistStats stats;
};

static uint64_t notifyAddRows(uint64_t a, uint64_t b) {
  return UINT64_MAX - a < b ? UINT64_MAX : a + b;
}

static void notifyAppendEscapedChar(SStringBuilder *pBuilder, char c) {
  switch (c) {
    case '"':
      taosStringBuilderAppendStringLen(pBuilder, "\\\"", 2);
      return;
    case '\\':
      taosStringBuilderAppendStringLen(pBuilder, "\\\\", 2);
      return;
    case '\b':
      taosStringBuilderAppendStringLen(pBuilder, "\\b", 2);
      return;
    case '\f':
      taosStringBuilderAppendStringLen(pBuilder, "\\f", 2);
      return;
    case '\n':
      taosStringBuilderAppendStringLen(pBuilder, "\\n", 2);
      return;
    case '\r':
      taosStringBuilderAppendStringLen(pBuilder, "\\r", 2);
      return;
    case '\t':
      taosStringBuilderAppendStringLen(pBuilder, "\\t", 2);
      return;
    default:
      break;
  }

  if ((unsigned char)c < 0x20) {
    char escape[7] = {0};
    (void)snprintf(escape, sizeof(escape), "\\u%04x", (unsigned int)(unsigned char)c);
    taosStringBuilderAppendStringLen(pBuilder, escape, 6);
    return;
  }

  taosStringBuilderAppendChar(pBuilder, c);
}

// The escaped form is what the row holds, so it is also what the row size is measured against.
static char *notifyEscapeString(const char *pSrc, int32_t *pBytes) {
  SStringBuilder builder = {0};
  if (taosStringBuilderSetJmp(&builder) != 0) {
    taosStringBuilderDestroy(&builder);
    return NULL;
  }

  taosStringBuilderEnsureCapacity(&builder, 256);
  for (const char *p = pSrc; *p != '\0'; ++p) {
    notifyAppendEscapedChar(&builder, *p);
  }

  size_t len = 0;
  char  *pResult = taosStringBuilderGetResult(&builder, &len);
  if (pBytes != NULL) {
    *pBytes = (int32_t)len;
  }
  return pResult;
}

int32_t streamNotifyPersistRowEnvelopeBytes(const char *streamName, int32_t numOfEvents, int32_t eventBytes) {
  if (streamName == NULL || numOfEvents < 0 || eventBytes < 0) {
    return 0;
  }

  // Measured, not estimated: the row this function describes is the row the sink is given.
  int32_t escapedBytes = 0;
  char   *pEscaped = notifyEscapeString(streamName, &escapedBytes);
  if (pEscaped == NULL) {
    return 0;
  }
  taosMemoryFree(pEscaped);

  const int32_t separators = numOfEvents > 1 ? numOfEvents - 1 : 0;
  return NOTIFY_ROW_HEAD_BYTES + escapedBytes + NOTIFY_ROW_MID_BYTES + eventBytes + separators + NOTIFY_ROW_TAIL_BYTES;
}

static void notifyFreeEvent(void *pItem) {
  SNotifyBufferedEvent *pEvent = (SNotifyBufferedEvent *)pItem;
  taosMemoryFree(pEvent->pJson);
}

static void notifyFreeRow(void *pItem) {
  SNotifySealedRow *pRow = (SNotifySealedRow *)pItem;
  taosMemoryFree(pRow->pJson);
}

static char *notifyCopyEvent(const char *pJson, int32_t bytes) {
  char *pCopy = taosMemoryMalloc(bytes + 1);
  if (pCopy == NULL) {
    return NULL;
  }
  memcpy(pCopy, pJson, bytes);
  pCopy[bytes] = '\0';
  return pCopy;
}

// A complete event is one non-empty JSON object. Refusing anything else here is what keeps a broken
// event from making a whole row unreadable later.
static bool notifyIsCompleteEvent(const char *pJson, int32_t bytes) {
  if (pJson == NULL || bytes <= 1 || pJson[0] != '{' || pJson[bytes - 1] != '}') {
    return false;
  }
  return true;
}

static int32_t notifyReserveOnLocked(SStreamNotifyPersistRound *pRound, int64_t bytes) {
  SStreamNotifyPersistContext *pContext = pRound->pContext;
  pContext->reservedBytes += bytes;
  pRound->reservedBytes += bytes;
  return TSDB_CODE_SUCCESS;
}

static void notifyReleaseOnLocked(SStreamNotifyPersistRound *pRound, int64_t bytes) {
  SStreamNotifyPersistContext *pContext = pRound->pContext;
  pContext->reservedBytes -= bytes;
  pRound->reservedBytes -= bytes;
  if (pContext->reservedBytes < 0) {
    pContext->reservedBytes = 0;
  }
  if (pRound->reservedBytes < 0) {
    pRound->reservedBytes = 0;
  }
  (void)taosThreadCondBroadcast(&pContext->cond);
}

static int64_t notifyRowEnvelopeBytes(const SStreamNotifyPersistContext *pContext, int32_t numOfEvents,
                                      int64_t eventBytes) {
  const int64_t separators = numOfEvents > 1 ? numOfEvents - 1 : 0;
  return NOTIFY_ROW_HEAD_BYTES + pContext->escapedNameBytes + NOTIFY_ROW_MID_BYTES + eventBytes + separators +
         NOTIFY_ROW_TAIL_BYTES;
}

// Turns the events buffered so far into one immutable row. Caller holds the context lock.
static int32_t notifySealRow(SStreamNotifyPersistRound *pRound) {
  SStreamNotifyPersistContext *pContext = pRound->pContext;
  const int32_t numOfEvents = (int32_t)taosArrayGetSize(pRound->pEvents);
  if (numOfEvents == 0) {
    return TSDB_CODE_SUCCESS;
  }

  const int32_t totalBytes =
      (int32_t)notifyRowEnvelopeBytes(pContext, numOfEvents, pRound->bufferedBytes);
  char *pJson = taosMemoryMalloc(totalBytes + 1);
  if (pJson == NULL) {
    return TSDB_CODE_OUT_OF_MEMORY;
  }

  char *p = pJson;
  memcpy(p, "{\"streamName\":\"", NOTIFY_ROW_HEAD_BYTES);
  p += NOTIFY_ROW_HEAD_BYTES;
  memcpy(p, pContext->pEscapedName, pContext->escapedNameBytes);
  p += pContext->escapedNameBytes;
  memcpy(p, "\",\"events\":[", NOTIFY_ROW_MID_BYTES);
  p += NOTIFY_ROW_MID_BYTES;
  for (int32_t i = 0; i < numOfEvents; ++i) {
    const SNotifyBufferedEvent *pEvent = (const SNotifyBufferedEvent *)taosArrayGet(pRound->pEvents, i);
    if (i > 0) {
      *p++ = ',';
    }
    memcpy(p, pEvent->pJson, pEvent->bytes);
    p += pEvent->bytes;
  }
  memcpy(p, "]}", NOTIFY_ROW_TAIL_BYTES);
  p += NOTIFY_ROW_TAIL_BYTES;
  *p = '\0';
  if (p - pJson != totalBytes) {
    taosMemoryFree(pJson);
    return TSDB_CODE_INTERNAL_ERROR;
  }

  SNotifySealedRow row = {
      .pJson = pJson,
      .bytes = totalBytes,
      .reservedBytes = pRound->bufferedReservedBytes,
      .ts = taosGetTimestampUs(),
  };
  for (int32_t i = 0; i < numOfEvents; ++i) {
    const SNotifyBufferedEvent *pEvent = taosArrayGet(pRound->pEvents, i);
    row.logicalRows = notifyAddRows(row.logicalRows, pEvent->logicalRows);
    row.deferredLogicalRows = notifyAddRows(row.deferredLogicalRows, pEvent->deferredLogicalRows);
  }
  int32_t code = taosGetSystemUUIDLimit36(row.messageId, sizeof(row.messageId));
  if (code != TSDB_CODE_SUCCESS) {
    taosMemoryFree(pJson);
    stWarn("failed to generate notification message id since %s", tstrerror(code));
    return code;
  }
  if (taosArrayPush(pRound->pRows, &row) == NULL) {
    taosMemoryFree(pJson);
    return TSDB_CODE_OUT_OF_MEMORY;
  }

  stTrace("sealed notify row ts:%" PRId64 " messageId:%s bytes:%d", row.ts, row.messageId, row.bytes);
  pRound->stats.numOfRows++;
  pRound->bufferedBytes = 0;
  pRound->bufferedReservedBytes = 0;
  taosArrayClearEx(pRound->pEvents, notifyFreeEvent);
  return TSDB_CODE_SUCCESS;
}

// Hands every sealed row to the inserter while holding the task's send lease. The context lock is
// released across the submit, so a slow sink never blocks another round's append for the lock.
static int32_t notifyFlushRound(SStreamNotifyPersistRound *pRound) {
  SStreamNotifyPersistContext *pContext = pRound->pContext;
  int32_t                      code = TSDB_CODE_SUCCESS;

  taosThreadMutexLock(&pContext->lock);
  code = notifySealRow(pRound);
  const int32_t numOfRows = (int32_t)taosArrayGetSize(pRound->pRows);
  if (code != TSDB_CODE_SUCCESS || numOfRows == 0) {
    taosThreadMutexUnlock(&pContext->lock);
    return code;
  }

  if (pContext->sendLeaseHeld && !pContext->dropCommitted) {
    stTrace("notification stream %s waiting to submit %d sealed rows", pContext->streamName, numOfRows);
  }
  while (pContext->sendLeaseHeld && !pContext->dropCommitted) {
    code = taosThreadCondWait(&pContext->cond, &pContext->lock);
    if (code != TSDB_CODE_SUCCESS) {
      taosThreadMutexUnlock(&pContext->lock);
      stError("notification stream %s failed waiting to submit %d sealed rows: %s",
              pContext->streamName, numOfRows, tstrerror(code));
      return code;
    }
  }

  if (pContext->dropCommitted) {
    // The drop that owns this task already committed: the target is on its way out, so the rows this
    // round gathered are discarded here instead of being written to an object that must not survive.
    int64_t droppedBytes = 0;
    for (int32_t i = 0; i < numOfRows; ++i) {
      const SNotifySealedRow *pRow = (const SNotifySealedRow *)taosArrayGet(pRound->pRows, i);
      droppedBytes += pRow->reservedBytes;
    }
    pRound->stats.numOfDropped += numOfRows;
    taosArrayClearEx(pRound->pRows, notifyFreeRow);
    notifyReleaseOnLocked(pRound, droppedBytes);
    stDebug("notification stream %s discarded %d sealed rows after drop committed", pContext->streamName, numOfRows);
    taosThreadMutexUnlock(&pContext->lock);
    return TSDB_CODE_SUCCESS;
  }

  pContext->sendLeaseHeld = true;

  SStreamNotifyRow *pRows = taosMemoryCalloc(numOfRows, sizeof(SStreamNotifyRow));
  int64_t           releasedBytes = 0;
  for (int32_t i = 0; i < numOfRows; ++i) {
    const SNotifySealedRow *pRow = (const SNotifySealedRow *)taosArrayGet(pRound->pRows, i);
    releasedBytes += pRow->reservedBytes;
  }
  if (pRows == NULL) {
    code = TSDB_CODE_OUT_OF_MEMORY;
  } else {
    for (int32_t i = 0; i < numOfRows; ++i) {
      const SNotifySealedRow *pRow = (const SNotifySealedRow *)taosArrayGet(pRound->pRows, i);
      pRows[i].ts = pRow->ts;
      tstrncpy(pRows[i].messageId, pRow->messageId, sizeof(pRows[i].messageId));
      pRows[i].len = pRow->bytes;
      pRows[i].data = pRow->pJson;
      pRows[i].logicalRows = pRow->logicalRows;
      pRows[i].deferredLogicalRows = pRow->deferredLogicalRows;
    }
  }
  taosThreadMutexUnlock(&pContext->lock);

  SStreamNotifySubmitStat insertStat = {0};
  if (code == TSDB_CODE_SUCCESS) {
    code = streamNotifyInserterSubmit(pContext->pInserter, pRows, numOfRows, &insertStat);
  }
  taosMemoryFree(pRows);

  taosThreadMutexLock(&pContext->lock);
  pRound->stats.numOfSubmitted += insertStat.numOfSucceeded;
  pRound->stats.numOfSkipped += insertStat.numOfSkipped;
  pRound->stats.numOfFailed += insertStat.numOfFailed;
  pRound->stats.numOfUnconfirmed += insertStat.numOfUnconfirmed;
  pRound->stats.numOfRetried += insertStat.numOfRetried;
  pRound->stats.confirmedLogicalRows =
      notifyAddRows(pRound->stats.confirmedLogicalRows, insertStat.numOfConfirmedLogicalRows);
  pRound->confirmedDeferredRows = notifyAddRows(pRound->confirmedDeferredRows, insertStat.numOfConfirmedDeferredRows);
  if (code != TSDB_CODE_SUCCESS && pRound->stats.code == TSDB_CODE_SUCCESS) {
    pRound->stats.code = code;
  }
  if (code != TSDB_CODE_SUCCESS && pRows == NULL) {
    pRound->stats.numOfRejected += numOfRows;
  }
  taosArrayClearEx(pRound->pRows, notifyFreeRow);
  notifyReleaseOnLocked(pRound, releasedBytes);
  pContext->sendLeaseHeld = false;
  (void)taosThreadCondBroadcast(&pContext->cond);
  taosThreadMutexUnlock(&pContext->lock);
  return code;
}

static int32_t notifyReserveBudget(SStreamNotifyPersistRound *pRound, int32_t eventBytes, int64_t *pReserved) {
  SStreamNotifyPersistContext *pContext = pRound->pContext;
  const int64_t rowBytes = notifyRowEnvelopeBytes(pContext, 1, eventBytes);

  taosThreadMutexLock(&pContext->lock);
  bool waiting = false;
  for (;;) {
    if (pContext->dropCommitted) {
      taosThreadMutexUnlock(&pContext->lock);
      return TSDB_CODE_STREAM_EXEC_CANCELLED;
    }
    int64_t bytes = taosArrayGetSize(pRound->pEvents) == 0 ? rowBytes : eventBytes + 1;
    if (bytes > pContext->budgetBytes) {
      taosThreadMutexUnlock(&pContext->lock);
      return TSDB_CODE_STREAM_INVALID_NOTIFY;
    }
    if (pContext->reservedBytes + bytes <= pContext->budgetBytes) {
      notifyReserveOnLocked(pRound, bytes);
      *pReserved = bytes;
      taosThreadMutexUnlock(&pContext->lock);
      return TSDB_CODE_SUCCESS;
    }

    const bool hasOwnContent =
        taosArrayGetSize(pRound->pRows) > 0 || taosArrayGetSize(pRound->pEvents) > 0;
    if (hasOwnContent) {
      taosThreadMutexUnlock(&pContext->lock);
      int32_t code = notifyFlushRound(pRound);
      taosThreadMutexLock(&pContext->lock);
      if (code != TSDB_CODE_SUCCESS &&
          (taosArrayGetSize(pRound->pRows) > 0 || taosArrayGetSize(pRound->pEvents) > 0)) {
        taosThreadMutexUnlock(&pContext->lock);
        return code;
      }
      continue;
    }

    if (!waiting) {
      stTrace("notification stream %s waiting for %" PRId64 " bytes of task budget", pContext->streamName, bytes);
      waiting = true;
    }
    int32_t code = taosThreadCondWait(&pContext->cond, &pContext->lock);
    if (code != TSDB_CODE_SUCCESS) {
      taosThreadMutexUnlock(&pContext->lock);
      return code;
    }
  }
}

int32_t streamNotifyPersistOpen(const SStreamNotifyPersistOpenParam *pParam, SStreamNotifyPersistContext **ppContext) {
  if (pParam == NULL || ppContext == NULL || pParam->submitFp == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  *ppContext = NULL;

  SStreamNotifyPersistContext *pContext = taosMemoryCalloc(1, sizeof(SStreamNotifyPersistContext));
  if (pContext == NULL) {
    return TSDB_CODE_OUT_OF_MEMORY;
  }

  pContext->budgetBytes = pParam->budgetBytes > 0 ? pParam->budgetBytes : STREAM_NOTIFY_PERSIST_BUDGET_BYTES;
  pContext->rowMaxBytes = pParam->rowMaxBytes > 0 ? pParam->rowMaxBytes : STREAM_NOTIFY_PERSIST_ROW_MAX_BYTES;
  // A row that cannot hold the two brackets of an empty envelope would refuse every event.
  if (pContext->rowMaxBytes <= NOTIFY_ROW_HEAD_BYTES + NOTIFY_ROW_MID_BYTES + NOTIFY_ROW_TAIL_BYTES) {
    taosMemoryFree(pContext);
    return TSDB_CODE_INVALID_PARA;
  }
  tstrncpy(pContext->streamName, pParam->streamName, sizeof(pContext->streamName));
  pContext->pEscapedName = notifyEscapeString(pContext->streamName, &pContext->escapedNameBytes);
  if (pContext->pEscapedName == NULL) {
    taosMemoryFree(pContext);
    return TSDB_CODE_OUT_OF_MEMORY;
  }

  SStreamNotifyInsertConfig config = {0};
  config.target = pParam->target;
  config.streamId = pParam->streamId;
  config.taskId = pParam->taskId;
  tstrncpy(config.streamName, pParam->streamName, sizeof(config.streamName));
  config.submitFp = pParam->submitFp;
  config.submitParam = pParam->submitParam;
  config.confirmRowsFp = pParam->confirmRowsFp;
  config.confirmRowsParam = pParam->confirmRowsParam;
  int32_t code = createStreamNotifyInserter(&config, &pContext->pInserter);
  if (code != TSDB_CODE_SUCCESS) {
    taosMemoryFree(pContext->pEscapedName);
    taosMemoryFree(pContext);
    return code;
  }

  code = taosThreadMutexInit(&pContext->lock, NULL);
  if (code != TSDB_CODE_SUCCESS) {
    destroyStreamNotifyInserter(pContext->pInserter);
    taosMemoryFree(pContext->pEscapedName);
    taosMemoryFree(pContext);
    return code;
  }
  code = taosThreadCondInit(&pContext->cond, NULL);
  if (code != TSDB_CODE_SUCCESS) {
    taosThreadMutexDestroy(&pContext->lock);
    destroyStreamNotifyInserter(pContext->pInserter);
    taosMemoryFree(pContext->pEscapedName);
    taosMemoryFree(pContext);
    return code;
  }

  *ppContext = pContext;
  return TSDB_CODE_SUCCESS;
}

int32_t streamNotifyPersistBeginRound(SStreamNotifyPersistContext *pContext, SStreamNotifyPersistRound **ppRound) {
  if (pContext == NULL || ppRound == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  *ppRound = NULL;

  SStreamNotifyPersistRound *pRound = taosMemoryCalloc(1, sizeof(SStreamNotifyPersistRound));
  if (pRound == NULL) {
    return TSDB_CODE_OUT_OF_MEMORY;
  }
  pRound->pEvents = taosArrayInit(4, sizeof(SNotifyBufferedEvent));
  pRound->pRows = taosArrayInit(4, sizeof(SNotifySealedRow));
  pRound->pStaged = taosArrayInit(4, sizeof(SNotifyBufferedEvent));
  if (pRound->pEvents == NULL || pRound->pRows == NULL || pRound->pStaged == NULL) {
    taosArrayDestroy(pRound->pEvents);
    taosArrayDestroy(pRound->pRows);
    taosArrayDestroy(pRound->pStaged);
    taosMemoryFree(pRound);
    return TSDB_CODE_OUT_OF_MEMORY;
  }
  pRound->pContext = pContext;

  taosThreadMutexLock(&pContext->lock);
  if (pContext->stopping) {
    taosThreadMutexUnlock(&pContext->lock);
    taosArrayDestroy(pRound->pEvents);
    taosArrayDestroy(pRound->pRows);
    taosArrayDestroy(pRound->pStaged);
    taosMemoryFree(pRound);
    return TSDB_CODE_STREAM_EXEC_CANCELLED;
  }
  pContext->numOfProducers++;
  taosThreadMutexUnlock(&pContext->lock);

  *ppRound = pRound;
  return TSDB_CODE_SUCCESS;
}

int32_t streamNotifyPersistEventMaxBytes(const SStreamNotifyPersistRound *pRound) {
  const SStreamNotifyPersistContext *pContext = pRound->pContext;
  return pContext->rowMaxBytes - (int32_t)notifyRowEnvelopeBytes(pContext, 1, 0);
}

void streamNotifyPersistRejectEvent(SStreamNotifyPersistRound *pRound, int32_t code, bool oversize) {
  SStreamNotifyPersistContext *pContext = pRound->pContext;
  taosThreadMutexLock(&pContext->lock);
  if (oversize) {
    (void)notifySealRow(pRound);
    pRound->stats.numOfOversize++;
  }
  pRound->stats.numOfRejected++;
  if (pRound->stats.code == TSDB_CODE_SUCCESS) pRound->stats.code = code;
  taosThreadMutexUnlock(&pContext->lock);
}

int32_t streamNotifyPersistAppend(SStreamNotifyPersistRound *pRound, const char *pEventJson, int32_t eventBytes) {
  return streamNotifyPersistAppendResult(pRound, pEventJson, eventBytes, 0);
}

static int32_t notifyAppendResult(SStreamNotifyPersistRound *pRound, const char *pEventJson, int32_t eventBytes,
                                  uint64_t logicalRows, bool deferRows) {
  if (pRound == NULL || pEventJson == NULL || eventBytes <= 0) {
    return TSDB_CODE_INVALID_PARA;
  }
  if (!notifyIsCompleteEvent(pEventJson, eventBytes)) {
    streamNotifyPersistRejectEvent(pRound, TSDB_CODE_STREAM_INVALID_NOTIFY, false);
    return TSDB_CODE_STREAM_INVALID_NOTIFY;
  }

  SStreamNotifyPersistContext *pContext = pRound->pContext;
  if (eventBytes > streamNotifyPersistEventMaxBytes(pRound)) {
    // Refused for itself only: the current row is closed so the next event cannot share it with an
    // event that was meant to stand alone.
    streamNotifyPersistRejectEvent(pRound, TSDB_CODE_STREAM_INVALID_NOTIFY, true);
    return TSDB_CODE_STREAM_INVALID_NOTIFY;
  }

  taosThreadMutexLock(&pContext->lock);
  int32_t numOfBuffered = (int32_t)taosArrayGetSize(pRound->pEvents);
  if (numOfBuffered > 0 &&
      notifyRowEnvelopeBytes(pContext, numOfBuffered + 1, pRound->bufferedBytes + eventBytes) >
          pContext->rowMaxBytes) {
    int32_t sealCode = notifySealRow(pRound);
    if (sealCode != TSDB_CODE_SUCCESS) {
      taosThreadMutexUnlock(&pContext->lock);
      streamNotifyPersistRejectEvent(pRound, sealCode, false);
      return sealCode;
    }
  }
  taosThreadMutexUnlock(&pContext->lock);

  int64_t reservedForEvent = 0;
  int32_t code = notifyReserveBudget(pRound, eventBytes, &reservedForEvent);
  if (code != TSDB_CODE_SUCCESS) {
    streamNotifyPersistRejectEvent(pRound, code, false);
    return code;
  }

  char *pCopy = notifyCopyEvent(pEventJson, eventBytes);
  if (pCopy == NULL) {
    taosThreadMutexLock(&pContext->lock);
    notifyReleaseOnLocked(pRound, reservedForEvent);
    taosThreadMutexUnlock(&pContext->lock);
    streamNotifyPersistRejectEvent(pRound, TSDB_CODE_OUT_OF_MEMORY, false);
    return TSDB_CODE_OUT_OF_MEMORY;
  }

  taosThreadMutexLock(&pContext->lock);
  SNotifyBufferedEvent event = {.pJson = pCopy, .bytes = eventBytes,
                                .logicalRows = deferRows ? 0 : logicalRows,
                                .deferredLogicalRows = deferRows ? logicalRows : 0};
  if (taosArrayPush(pRound->pEvents, &event) == NULL) {
    notifyReleaseOnLocked(pRound, reservedForEvent);
    taosThreadMutexUnlock(&pContext->lock);
    taosMemoryFree(pCopy);
    streamNotifyPersistRejectEvent(pRound, TSDB_CODE_OUT_OF_MEMORY, false);
    return TSDB_CODE_OUT_OF_MEMORY;
  }
  pRound->bufferedBytes += eventBytes;
  pRound->bufferedReservedBytes += reservedForEvent;
  pRound->stats.numOfEvents++;
  taosThreadMutexUnlock(&pContext->lock);
  return TSDB_CODE_SUCCESS;
}

int32_t streamNotifyPersistAppendResult(SStreamNotifyPersistRound *pRound, const char *pEventJson, int32_t eventBytes,
                                        uint64_t logicalRows) {
  return notifyAppendResult(pRound, pEventJson, eventBytes, logicalRows, false);
}

int32_t streamNotifyPersistAppendDeferred(SStreamNotifyPersistRound *pRound, const char *pEventJson,
                                          int32_t eventBytes, uint64_t logicalRows) {
  return notifyAppendResult(pRound, pEventJson, eventBytes, logicalRows, true);
}

uint64_t streamNotifyPersistResolveDeferred(SStreamNotifyPersistRound *pRound, bool pushed) {
  if (pRound == NULL) return 0;

  SStreamNotifyPersistContext *pContext = pRound->pContext;
  taosThreadMutexLock(&pContext->lock);
  uint64_t confirmedRows = pushed ? 0 : pRound->confirmedDeferredRows;
  pRound->confirmedDeferredRows = 0;
  pRound->stats.confirmedLogicalRows = notifyAddRows(pRound->stats.confirmedLogicalRows, confirmedRows);

  // If push failed, later submits account for the remaining rows via the normal confirmation path.
  for (int32_t i = 0; i < taosArrayGetSize(pRound->pEvents); ++i) {
    SNotifyBufferedEvent *pEvent = taosArrayGet(pRound->pEvents, i);
    if (!pushed) pEvent->logicalRows = notifyAddRows(pEvent->logicalRows, pEvent->deferredLogicalRows);
    pEvent->deferredLogicalRows = 0;
  }
  for (int32_t i = 0; i < taosArrayGetSize(pRound->pRows); ++i) {
    SNotifySealedRow *pRow = taosArrayGet(pRound->pRows, i);
    if (!pushed) pRow->logicalRows = notifyAddRows(pRow->logicalRows, pRow->deferredLogicalRows);
    pRow->deferredLogicalRows = 0;
  }
  taosThreadMutexUnlock(&pContext->lock);
  return confirmedRows;
}

int32_t streamNotifyPersistStage(SStreamNotifyPersistRound *pRound, const char *pEventJson, int32_t eventBytes) {
  if (pRound == NULL || pEventJson == NULL || eventBytes <= 0) {
    return TSDB_CODE_INVALID_PARA;
  }
  if (!notifyIsCompleteEvent(pEventJson, eventBytes)) {
    return TSDB_CODE_STREAM_INVALID_NOTIFY;
  }

  // Staged events hold no task budget: they are not committable yet, so no other round is denied
  // room for them. Committing them reserves budget and appends them like any other event.
  char *pCopy = notifyCopyEvent(pEventJson, eventBytes);
  if (pCopy == NULL) {
    return TSDB_CODE_OUT_OF_MEMORY;
  }
  SNotifyBufferedEvent event = {.pJson = pCopy, .bytes = eventBytes};
  if (taosArrayPush(pRound->pStaged, &event) == NULL) {
    taosMemoryFree(pCopy);
    return TSDB_CODE_OUT_OF_MEMORY;
  }
  return TSDB_CODE_SUCCESS;
}

int32_t streamNotifyPersistRollbackStage(SStreamNotifyPersistRound *pRound) {
  if (pRound == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  taosArrayClearEx(pRound->pStaged, notifyFreeEvent);
  return TSDB_CODE_SUCCESS;
}

int32_t streamNotifyPersistCommitStage(SStreamNotifyPersistRound *pRound) {
  if (pRound == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }

  const int32_t numOfStaged = (int32_t)taosArrayGetSize(pRound->pStaged);
  for (int32_t i = 0; i < numOfStaged; ++i) {
    const SNotifyBufferedEvent *pEvent = (const SNotifyBufferedEvent *)taosArrayGet(pRound->pStaged, i);
    int32_t code = streamNotifyPersistAppend(pRound, pEvent->pJson, pEvent->bytes);
    if (code == TSDB_CODE_OUT_OF_MEMORY) {
      taosArrayClearEx(pRound->pStaged, notifyFreeEvent);
      return code;
    }
    // An event the row cannot hold or the budget cannot afford is counted by Append, not fatal here:
    // the effect is committed and the notification loss is visible in the round's stats.
  }
  taosArrayClearEx(pRound->pStaged, notifyFreeEvent);
  return TSDB_CODE_SUCCESS;
}

int32_t streamNotifyPersistEndRound(SStreamNotifyPersistRound **ppRound, SStreamNotifyPersistStats *pStats) {
  if (ppRound == NULL || *ppRound == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }

  SStreamNotifyPersistRound   *pRound = *ppRound;
  SStreamNotifyPersistContext *pContext = pRound->pContext;
  // A sink failure is reported through the round's stats: persisting a notification must not change
  // the result of the execution that produced it.
  int32_t flushCode = notifyFlushRound(pRound);

  taosThreadMutexLock(&pContext->lock);
  if (flushCode != TSDB_CODE_SUCCESS) {
    if (pRound->stats.code == TSDB_CODE_SUCCESS) pRound->stats.code = flushCode;
    pRound->stats.numOfRejected +=
        (int32_t)taosArrayGetSize(pRound->pRows) + (int32_t)taosArrayGetSize(pRound->pEvents);
  }
  taosArrayClearEx(pRound->pEvents, notifyFreeEvent);
  taosArrayClearEx(pRound->pRows, notifyFreeRow);
  taosArrayClearEx(pRound->pStaged, notifyFreeEvent);
  pContext->reservedBytes -= pRound->reservedBytes;
  if (pContext->reservedBytes < 0) {
    pContext->reservedBytes = 0;
  }
  pRound->reservedBytes = 0;
  pContext->numOfProducers--;
  (void)taosThreadCondBroadcast(&pContext->cond);
  taosThreadMutexUnlock(&pContext->lock);

  if (pStats != NULL) {
    *pStats = pRound->stats;
  }
  taosArrayDestroy(pRound->pEvents);
  taosArrayDestroy(pRound->pRows);
  taosArrayDestroy(pRound->pStaged);
  taosMemoryFree(pRound);
  *ppRound = NULL;
  return TSDB_CODE_SUCCESS;
}

int32_t streamNotifyPersistAbortRound(SStreamNotifyPersistRound **ppRound) {
  if (ppRound == NULL || *ppRound == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }

  SStreamNotifyPersistRound   *pRound = *ppRound;
  SStreamNotifyPersistContext *pContext = pRound->pContext;

  // Nothing this round buffered is sent: the effect it described was rolled back.
  taosThreadMutexLock(&pContext->lock);
  taosArrayClearEx(pRound->pEvents, notifyFreeEvent);
  taosArrayClearEx(pRound->pRows, notifyFreeRow);
  taosArrayClearEx(pRound->pStaged, notifyFreeEvent);
  pContext->reservedBytes -= pRound->reservedBytes;
  if (pContext->reservedBytes < 0) {
    pContext->reservedBytes = 0;
  }
  pRound->reservedBytes = 0;
  pContext->numOfProducers--;
  (void)taosThreadCondBroadcast(&pContext->cond);
  taosThreadMutexUnlock(&pContext->lock);

  taosArrayDestroy(pRound->pEvents);
  taosArrayDestroy(pRound->pRows);
  taosArrayDestroy(pRound->pStaged);
  taosMemoryFree(pRound);
  *ppRound = NULL;
  return TSDB_CODE_SUCCESS;
}

int32_t streamNotifyPersistCollectEvents(SStreamNotifyPersistContext *pContext, const char *const *ppEventJson,
                                         const int32_t *pEventBytes, int32_t numOfEvents,
                                         SStreamNotifyPersistStats *pStats) {
  if (pStats != NULL) {
    memset(pStats, 0, sizeof(*pStats));
  }
  if (pContext == NULL) {
    return TSDB_CODE_SUCCESS;
  }
  if (numOfEvents < 0 || (numOfEvents > 0 && (ppEventJson == NULL || pEventBytes == NULL))) {
    return TSDB_CODE_INVALID_PARA;
  }
  if (numOfEvents == 0) {
    return TSDB_CODE_SUCCESS;
  }

  SStreamNotifyPersistRound *pRound = NULL;
  int32_t                    code = streamNotifyPersistBeginRound(pContext, &pRound);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }

  int32_t firstError = TSDB_CODE_SUCCESS;
  for (int32_t i = 0; i < numOfEvents; ++i) {
    if (ppEventJson[i] == NULL || pEventBytes[i] <= 0) {
      continue;
    }
    code = streamNotifyPersistAppend(pRound, ppEventJson[i], pEventBytes[i]);
    if (code != TSDB_CODE_SUCCESS) {
      // One refused event must not cost the rest of the round: Append counted the loss in the
      // round's statistics and the execution continues with what did fit.
      if (firstError == TSDB_CODE_SUCCESS) {
        firstError = code;
      }
    }
  }

  SStreamNotifyPersistStats localStats = {0};
  code = streamNotifyPersistEndRound(&pRound, pStats != NULL ? pStats : &localStats);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }
  return firstError;
}

int32_t streamNotifyPersistClose(SStreamNotifyPersistContext **ppContext, bool dropCommitted) {
  if (ppContext == NULL || *ppContext == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }

  SStreamNotifyPersistContext *pContext = *ppContext;
  taosThreadMutexLock(&pContext->lock);
  pContext->stopping = true;
  pContext->dropCommitted = dropCommitted;
  (void)taosThreadCondBroadcast(&pContext->cond);

  const int64_t deadlineMs = taosGetTimestampMs() + 60000;
  while (pContext->numOfProducers > 0 || pContext->sendLeaseHeld) {
    const int64_t remaining = deadlineMs - taosGetTimestampMs();
    if (remaining <= 0) {
      // Freeing now would be a use-after-free: the context leaks instead and the caller sees it.
      taosThreadMutexUnlock(&pContext->lock);
      return TSDB_CODE_TIMEOUT_ERROR;
    }
    const int64_t   wakeMs = taosGetTimestampMs() + remaining;
    struct timespec abstime = {0};
    abstime.tv_sec = (time_t)(wakeMs / 1000);
    abstime.tv_nsec = (long)((wakeMs % 1000) * 1000000);
    (void)taosThreadCondTimedWait(&pContext->cond, &pContext->lock, &abstime);
  }
  taosThreadMutexUnlock(&pContext->lock);

  destroyStreamNotifyInserter(pContext->pInserter);
  taosMemoryFree(pContext->pEscapedName);
  taosThreadCondDestroy(&pContext->cond);
  taosThreadMutexDestroy(&pContext->lock);
  taosMemoryFree(pContext);
  *ppContext = NULL;
  return TSDB_CODE_SUCCESS;
}

int64_t streamNotifyPersistReservedBytes(SStreamNotifyPersistContext *pContext) {
  if (pContext == NULL) {
    return 0;
  }
  taosThreadMutexLock(&pContext->lock);
  const int64_t bytes = pContext->reservedBytes;
  taosThreadMutexUnlock(&pContext->lock);
  return bytes;
}
