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

// Writes persisted stream notifications to the child table whose identity was fixed at deploy time.
// Unlike the ordinary data inserter there is no routing, no table creation and no shared insert
// schema: the target cannot move, so the only work left is splitting the rows into requests and
// retrying the bytes that were not acknowledged.

#include "executor.h"
#include "os.h"
#include "talgo.h"
#include "taoserror.h"
#include "tglobal.h"

struct SStreamNotifyInserter {
  SStreamNotifyInsertConfig config;  // deep copy: the caller's struct may die first
};

static bool streamNotifyIsSchemaMismatch(int32_t code) {
  return code == TSDB_CODE_STREAM_INSERT_SCHEMA_NOT_MATCH || code == TSDB_CODE_TDB_INVALID_TABLE_SCHEMA_VER;
}

int32_t createStreamNotifyInserter(const SStreamNotifyInsertConfig* pConfig, SStreamNotifyInserter** ppInserter) {
  if (pConfig == NULL || ppInserter == NULL || pConfig->submitFp == NULL ||
      pConfig->target.notifyDbFName[0] == '\0' || pConfig->target.ctbName[0] == '\0') {
    return TSDB_CODE_INVALID_PARA;
  }

  SStreamNotifyInserter* pInserter = taosMemoryCalloc(1, sizeof(SStreamNotifyInserter));
  if (pInserter == NULL) {
    return TSDB_CODE_OUT_OF_MEMORY;
  }

  pInserter->config = *pConfig;
  if (pInserter->config.maxUnitBytes <= 0) {
    pInserter->config.maxUnitBytes = STREAM_NOTIFY_UNIT_MAX_BYTES;
  }
  if (pInserter->config.maxAttempts <= 0) {
    pInserter->config.maxAttempts = STREAM_NOTIFY_UNIT_MAX_ATTEMPTS;
  }
  if (pInserter->config.maxAttempts > STREAM_NOTIFY_UNIT_ATTEMPT_LIMIT) {
    pInserter->config.maxAttempts = STREAM_NOTIFY_UNIT_ATTEMPT_LIMIT;
  }

  *ppInserter = pInserter;
  return TSDB_CODE_SUCCESS;
}

void destroyStreamNotifyInserter(SStreamNotifyInserter* pInserter) { taosMemoryFree(pInserter); }

int32_t streamNotifyInserterIdentity(const SStreamNotifyInserter* pInserter, SStreamNotifyTarget* pTarget,
                                     int64_t* pStreamId, int64_t* pTaskId, char* streamName, int32_t nameLen) {
  if (pInserter == NULL || pTarget == NULL || streamName == NULL || nameLen <= 0) {
    return TSDB_CODE_INVALID_PARA;
  }

  *pTarget = pInserter->config.target;
  if (pStreamId != NULL) {
    *pStreamId = pInserter->config.streamId;
  }
  if (pTaskId != NULL) {
    *pTaskId = pInserter->config.taskId;
  }
  tstrncpy(streamName, pInserter->config.streamName, nameLen);
  return TSDB_CODE_SUCCESS;
}

static void streamNotifyUnitBoundary(const SStreamNotifyInsertConfig* pConfig, const SStreamNotifyRow* pRows,
                                     int32_t numOfRows, int32_t start, int32_t* pNumOfRows, int32_t* pDataLen) {
  int32_t num = 0;
  int32_t len = 0;
  int64_t encodedUpperBound = sizeof(SSubmitReq2Msg) + 64;
  for (int32_t i = start; i < numOfRows; ++i) {
    const int32_t rowLen = pRows[i].len;
    // A row is never split across units, so an oversized row still travels alone.
    if (num > 0 && encodedUpperBound + rowLen + 128 > pConfig->maxUnitBytes) {
      break;
    }
    len += rowLen;
    encodedUpperBound += rowLen + 128;
    ++num;
  }

  *pNumOfRows = num;
  *pDataLen = len;
}

static int32_t streamNotifyRowCompare(const void* pLeft, const void* pRight, const void* param) {
  (void)param;
  const SStreamNotifyRow* left = pLeft;
  const SStreamNotifyRow* right = pRight;
  if (left->ts < right->ts) return -1;
  if (left->ts > right->ts) return 1;
  return memcmp(left->messageId, right->messageId, STREAM_NOTIFY_MESSAGE_ID_LEN);
}

static bool streamNotifyRowSameKey(const SStreamNotifyRow* left, const SStreamNotifyRow* right) {
  return left->ts == right->ts &&
         memcmp(left->messageId, right->messageId, STREAM_NOTIFY_MESSAGE_ID_LEN) == 0;
}

static bool streamNotifyRowSamePayload(const SStreamNotifyRow* left, const SStreamNotifyRow* right) {
  return left->len == right->len && memcmp(left->data, right->data, left->len) == 0;
}

static bool streamNotifySubmitErrorMayRecover(int32_t code) {
  switch (code) {
    case TSDB_CODE_RPC_NETWORK_UNAVAIL:
    case TSDB_CODE_RPC_FQDN_ERROR:
    case TSDB_CODE_RPC_BROKEN_LINK:
    case TSDB_CODE_RPC_TIMEOUT:
    case TSDB_CODE_RPC_SOMENODE_NOT_CONNECTED:
    case TSDB_CODE_RPC_SOMENODE_BROKEN_LINK:
    case TSDB_CODE_RPC_NETWORK_ERROR:
    case TSDB_CODE_RPC_NETWORK_BUSY:
    case TSDB_CODE_VND_INVALID_VGROUP_ID:
      return true;
    default:
      return false;
  }
}

// Sends one unit, resending the very same bytes while the target has not stored them. A schema
// mismatch is final: the same rows would be rejected again.
static int32_t streamNotifySubmitUnit(SStreamNotifyInserter* pInserter, const SStreamNotifyUnit* pUnit,
                                      int8_t* pResult, int32_t* pNumOfRetries, bool* pUnconfirmed) {
  const int32_t maxAttempts = pInserter->config.maxAttempts;
  int32_t       code = TSDB_CODE_SUCCESS;
  for (int32_t attempt = 0; attempt < maxAttempts; ++attempt) {
    *pResult = STREAM_NOTIFY_SUBMIT_OK;
    code = pInserter->config.submitFp(pInserter->config.submitParam, pUnit, pResult);
    if (code == TSDB_CODE_SUCCESS && (*pResult == STREAM_NOTIFY_SUBMIT_OK || *pResult == STREAM_NOTIFY_SUBMIT_SKIPPED)) {
      *pUnconfirmed = false;
      return TSDB_CODE_SUCCESS;
    }
    if (code == TSDB_CODE_SUCCESS && *pResult == STREAM_NOTIFY_SUBMIT_UNACKED) *pUnconfirmed = true;
    if (code != TSDB_CODE_SUCCESS && streamNotifyIsSchemaMismatch(code)) {
      return code;
    }
    if (code != TSDB_CODE_SUCCESS && !streamNotifySubmitErrorMayRecover(code)) {
      return code;
    }
    if (attempt + 1 < maxAttempts) {
      ++(*pNumOfRetries);
      continue;
    }
    if (code == TSDB_CODE_SUCCESS) {
      // The response never came back, so the target may or may not hold the rows.
      code = TSDB_CODE_TIMEOUT_ERROR;
    }
  }

  return code;
}

int32_t streamNotifyInserterSubmit(SStreamNotifyInserter* pInserter, const SStreamNotifyRow* pRows, int32_t numOfRows,
                                   SStreamNotifySubmitStat* pStat) {
  if (pInserter == NULL || pStat == NULL || numOfRows < 0 || (numOfRows > 0 && pRows == NULL)) {
    return TSDB_CODE_INVALID_PARA;
  }

  memset(pStat, 0, sizeof(*pStat));
  if (numOfRows == 0) {
    return TSDB_CODE_SUCCESS;
  }

  SStreamNotifyRow* sortedRows = taosMemoryMalloc((size_t)numOfRows * sizeof(*sortedRows));
  if (sortedRows == NULL) {
    return terrno == TSDB_CODE_SUCCESS ? TSDB_CODE_OUT_OF_MEMORY : terrno;
  }
  memcpy(sortedRows, pRows, (size_t)numOfRows * sizeof(*sortedRows));
  int32_t sortCode = taosqsort(sortedRows, numOfRows, sizeof(*sortedRows), NULL, streamNotifyRowCompare);
  if (sortCode != TSDB_CODE_SUCCESS) {
    taosMemoryFree(sortedRows);
    return sortCode;
  }

  int32_t uniqueRows = 0;
  for (int32_t i = 0; i < numOfRows; ++i) {
    if (uniqueRows > 0 && streamNotifyRowSameKey(&sortedRows[uniqueRows - 1], &sortedRows[i])) {
      if (!streamNotifyRowSamePayload(&sortedRows[uniqueRows - 1], &sortedRows[i])) {
        pStat->numOfSkipped = 0;
        pStat->numOfFailed = numOfRows;
        taosMemoryFree(sortedRows);
        return TSDB_CODE_STREAM_INVALID_NOTIFY;
      }
      pStat->numOfSkipped++;
      continue;
    }
    if (uniqueRows != i) sortedRows[uniqueRows] = sortedRows[i];
    uniqueRows++;
  }

  int32_t code = TSDB_CODE_SUCCESS;
  int32_t start = 0;
  while (start < uniqueRows) {
    SStreamNotifyUnit unit = {0};
    streamNotifyUnitBoundary(&pInserter->config, sortedRows, uniqueRows, start, &unit.numOfRows, &unit.dataLen);
    unit.pRows = &sortedRows[start];

    int8_t        result = STREAM_NOTIFY_SUBMIT_OK;
    bool          unconfirmed = false;
    const int32_t unitCode = streamNotifySubmitUnit(pInserter, &unit, &result, &pStat->numOfRetried, &unconfirmed);
    pStat->numOfUnits++;
    if (unitCode == TSDB_CODE_SUCCESS && result == STREAM_NOTIFY_SUBMIT_SKIPPED) {
      pStat->numOfSkipped += unit.numOfRows;
    } else if (unitCode == TSDB_CODE_SUCCESS) {
      pStat->numOfSucceeded += unit.numOfRows;
    } else {
      if (unconfirmed) {
        pStat->numOfUnconfirmed += unit.numOfRows;
      } else {
        pStat->numOfFailed += unit.numOfRows;
      }
      if (code == TSDB_CODE_SUCCESS) {
        code = unitCode;
      }
      bool schemaMismatch = streamNotifyIsSchemaMismatch(unitCode);
      if (schemaMismatch || unitCode == TSDB_CODE_STREAM_NOTIFY_DB_INVALID) {
        pStat->stoppedOnSchema = schemaMismatch;
        pStat->numOfFailed += uniqueRows - start - unit.numOfRows;
        qDebug("stream notification submit stopped for fixed target, remaining rows:%d, code:%s",
               uniqueRows - start - unit.numOfRows, tstrerror(unitCode));
        break;
      }
    }
    if (unitCode == TSDB_CODE_SUCCESS) {
      uint64_t confirmedRows = 0;
      for (int32_t i = 0; i < unit.numOfRows; ++i) {
        uint64_t rows = unit.pRows[i].logicalRows;
        confirmedRows = UINT64_MAX - confirmedRows < rows ? UINT64_MAX : confirmedRows + rows;
        uint64_t deferredRows = unit.pRows[i].deferredLogicalRows;
        pStat->numOfConfirmedDeferredRows = UINT64_MAX - pStat->numOfConfirmedDeferredRows < deferredRows
                                                ? UINT64_MAX : pStat->numOfConfirmedDeferredRows + deferredRows;
      }
      pStat->numOfConfirmedLogicalRows = UINT64_MAX - pStat->numOfConfirmedLogicalRows < confirmedRows
                                             ? UINT64_MAX : pStat->numOfConfirmedLogicalRows + confirmedRows;
      if (confirmedRows > 0 && pInserter->config.confirmRowsFp != NULL) {
        pInserter->config.confirmRowsFp(pInserter->config.confirmRowsParam, confirmedRows);
      }
    }

    start += unit.numOfRows;
  }

  taosMemoryFree(sortedRows);
  return code;
}
