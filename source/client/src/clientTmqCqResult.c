/*
 * Copyright (c) 2026 TAOS Data, Inc.
 *
 * SPDX-License-Identifier: AGPL-3.0-or-later
 */

#include "clientTmqCqResult.h"
#ifdef BUILD_TEST_SEAM
static int32_t gCqResultWrapFailures = 0;
#endif

static char* cqAdjustDataPointer(char* pointer, const char* source, char* destination, int32_t length) {
  if (pointer == NULL) return NULL;
  uintptr_t pointerAddr = (uintptr_t)pointer;
  uintptr_t sourceAddr = (uintptr_t)source;
  if (pointerAddr < sourceAddr || pointerAddr > sourceAddr + (uintptr_t)length) return (char*)-1;
  return destination + (pointerAddr - sourceAddr);
}

static int32_t cqCloneConvertedColumn(SReqResultInfo* destination, const SReqResultInfo* source, int32_t column,
                                     bool* pOffsetsCloned) {
  const TAOS_FIELD_E* field = &source->fields[column];
  const char*         converted = source->convertBuf[column];
  int64_t              bytes = 0;
  int32_t              offsetsSize = 0;
  bool                 offsetsCloned = false;
  if (pOffsetsCloned != NULL) *pOffsetsCloned = false;
  if (converted == NULL) return TSDB_CODE_TMQ_CQ_NOT_SUPPORTED;
  if (field->type == TSDB_DATA_TYPE_NCHAR) {
    // convertNcharColumn() keeps [row offsets][data] in the converted buffer and points pData past the offsets.
    // That whole layout is cloned as-is; only a data-only buffer keeps its offsets in the wire payload, and then
    // the data length has to come from the records themselves instead of the last row that has an offset.
    offsetsSize = (int32_t)(source->numOfRows * sizeof(int32_t));
    offsetsCloned = source->pCol[column].pData == converted + offsetsSize;
    const int32_t* offsets = offsetsCloned ? (const int32_t*)converted : source->pCol[column].offset;
    const char*    dataStart = offsetsCloned ? converted + offsetsSize : source->pCol[column].pData;
    int32_t        dataBytes = 0;
    for (uint64_t row = 0; row < source->numOfRows; ++row) {
      if (offsets == NULL || offsets[row] < 0) continue;
      int32_t end = offsets[row] + (int32_t)varDataTLen(dataStart + offsets[row]);
      if (end > dataBytes) dataBytes = end;
    }
    bytes = offsetsCloned ? (int64_t)offsetsSize + dataBytes : (int64_t)dataBytes;
  } else if (IS_DECIMAL_TYPE(field->type) && field->bytes > 0 &&
             source->numOfRows <= (uint64_t)INT64_MAX / field->bytes) {
    bytes = (int64_t)source->numOfRows * field->bytes;
  } else {
    return TSDB_CODE_TMQ_CQ_NOT_SUPPORTED;
  }

  char* data = taosMemoryMalloc(TMAX(bytes, 1));
  if (data == NULL) return terrno;
  if (bytes > 0) memcpy(data, converted, (size_t)bytes);
  destination->convertBuf[column] = data;
  if (offsetsCloned) {
    destination->pCol[column].offset = (int32_t*)data;
    destination->pCol[column].pData = data + offsetsSize;
    destination->row[column] = data + offsetsSize;
  } else {
    destination->pCol[column].pData = data;
    destination->row[column] = data;
  }
  if (pOffsetsCloned != NULL) *pOffsetsCloned = offsetsCloned;
  tscDebug("cloned CQ converted column, column:%d, type:%d, bytes:%" PRId64 ", embeddedOffsets:%d", column,
           field->type, bytes, (int32_t)offsetsCloned);
  return TSDB_CODE_SUCCESS;
}

static int32_t cqCloneResultInfo(SReqResultInfo* destination, const SReqResultInfo* source) {
  if (destination == NULL || source == NULL || source->pRspMsg == NULL || source->numOfCols == 0 ||
      source->fields == NULL || source->userFields == NULL || source->length == NULL ||
      source->row == NULL || source->pCol == NULL || (source->numOfRows > 0 && source->pData == NULL)) {
    tscError("invalid CQ result source, pRspMsg:%p cols:%d fields:%p userFields:%p lengths:%p "
             "rows:%p columns:%p data:%p rowCount:%" PRId64,
             source == NULL ? NULL : source->pRspMsg, source == NULL ? 0 : source->numOfCols,
             source == NULL ? NULL : source->fields, source == NULL ? NULL : source->userFields,
             source == NULL ? NULL : source->length, source == NULL ? NULL : source->row,
             source == NULL ? NULL : source->pCol, source == NULL ? NULL : source->pData,
             source == NULL ? 0 : source->numOfRows);
    return TSDB_CODE_TMQ_CQ_NOT_SUPPORTED;
  }

  memcpy(destination, source, sizeof(*destination));
  destination->pRspMsg = NULL;
  destination->decompBuf = NULL;
  destination->convertJson = NULL;
  destination->convertBuf = NULL;
  destination->fields = NULL;
  destination->userFields = NULL;
  destination->length = NULL;
  destination->row = NULL;
  destination->pCol = NULL;
  destination->pData = NULL;
  destination->fields = taosMemoryCalloc(source->numOfCols, sizeof(TAOS_FIELD_E));
  destination->userFields = taosMemoryCalloc(source->numOfCols, sizeof(TAOS_FIELD));
  destination->length = taosMemoryCalloc(source->numOfCols, sizeof(int32_t));
  destination->row = taosMemoryCalloc(source->numOfCols, sizeof(char*));
  destination->pCol = taosMemoryCalloc(source->numOfCols, sizeof(SResultColumn));
  destination->convertBuf = taosMemoryCalloc(source->numOfCols, sizeof(char*));
  if (destination->fields == NULL || destination->userFields == NULL || destination->length == NULL ||
      destination->row == NULL || destination->pCol == NULL || destination->convertBuf == NULL) {
    doFreeReqResultInfo(destination);
    return TSDB_CODE_OUT_OF_MEMORY;
  }
  memcpy(destination->fields, source->fields, source->numOfCols * sizeof(TAOS_FIELD_E));
  memcpy(destination->userFields, source->userFields, source->numOfCols * sizeof(TAOS_FIELD));
  memcpy(destination->length, source->length, source->numOfCols * sizeof(int32_t));
  destination->numOfCols = source->numOfCols;
  destination->charsetCxt = source->charsetCxt;
  destination->timezone = source->timezone;
  destination->convertUcs4 = false;
  destination->current = 0;

  if (source->pData != NULL && source->payloadLen > 0) {
    destination->pData = taosMemoryMalloc(source->payloadLen);
    if (destination->pData == NULL) {
      doFreeReqResultInfo(destination);
      return TSDB_CODE_OUT_OF_MEMORY;
    }
    destination->decompBuf = (char*)destination->pData;
    memcpy((char*)destination->pData, source->pData, source->payloadLen);

    for (int32_t i = 0; i < source->numOfCols; ++i) {
      // A converted column owns its own buffer: NCHAR keeps [offsets][data] there and DECIMAL a fixed width
      // rendering, so its pointers must not be relocated inside the wire payload. The buffer presence is what
      // marks the column as converted; NCHAR's pData is offset past its offsets array and never equals it.
      bool converted = source->convertBuf != NULL && source->convertBuf[i] != NULL;
      bool offsetsCloned = false;
      if (converted) {
        int32_t code = cqCloneConvertedColumn(destination, source, i, &offsetsCloned);
        if (code != TSDB_CODE_SUCCESS) {
          tscError("failed to clone CQ converted column, column:%d, code:%s", i, tstrerror(code));
          doFreeReqResultInfo(destination);
          destination->pData = NULL;
          return code;
        }
      } else {
        destination->pCol[i].pData =
            cqAdjustDataPointer(source->pCol[i].pData, source->pData, (char*)destination->pData, source->payloadLen);
        destination->row[i] =
            cqAdjustDataPointer(source->row[i], source->pData, (char*)destination->pData, source->payloadLen);
      }
      if (destination->pCol[i].pData == (char*)-1 || destination->row[i] == (char*)-1) {
        tscError("invalid CQ result column pointer, column:%d data:%p row:%p source:%p payload:%d",
                 i, source->pCol[i].pData, source->row[i], source->pData, source->payloadLen);
        doFreeReqResultInfo(destination);
        destination->pData = NULL;
        return TSDB_CODE_TMQ_CQ_NOT_SUPPORTED;
      }

      if (!offsetsCloned && source->pCol[i].offset != NULL && IS_VAR_DATA_TYPE(source->fields[i].type)) {
        destination->pCol[i].offset =
            (int32_t*)cqAdjustDataPointer((char*)source->pCol[i].offset, source->pData,
                                          (char*)destination->pData, source->payloadLen);
        if (destination->pCol[i].offset == (int32_t*)-1) {
          tscError("invalid CQ result offset pointer, column:%d offset:%p source:%p payload:%d",
                   i, source->pCol[i].offset, source->pData, source->payloadLen);
          doFreeReqResultInfo(destination);
          destination->pData = NULL;
          return TSDB_CODE_TMQ_CQ_NOT_SUPPORTED;
        }
      }
      // The union member is an offset for variable-length columns and a bitmap for fixed-length ones. A
      // converted variable-length column may keep its offsets inside its own buffer, which does not belong to
      // the wire payload; relocating that address against the payload would fail. Variable-length offsets were
      // already handled above, so only fixed-length bitmaps are relocated here.
      if (!IS_VAR_DATA_TYPE(source->fields[i].type) && source->pCol[i].nullbitmap != NULL) {
        destination->pCol[i].nullbitmap =
            cqAdjustDataPointer((char*)source->pCol[i].nullbitmap, source->pData,
                                (char*)destination->pData, source->payloadLen);
        if (destination->pCol[i].nullbitmap == (char*)-1) {
          tscError("invalid CQ result bitmap pointer, column:%d bitmap:%p source:%p payload:%d",
                   i, source->pCol[i].nullbitmap, source->pData, source->payloadLen);
          doFreeReqResultInfo(destination);
          destination->pData = NULL;
          return TSDB_CODE_TMQ_CQ_NOT_SUPPORTED;
        }
      }
    }
  }
  destination->totalRows = source->totalRows;
  return TSDB_CODE_SUCCESS;
}

SCqRspObj* tmqCqResultCreate(tmq_t* tmq, const SCqClientTopic* topic, const SCqFetchOutcome* outcome,
                             int64_t resultCommitOffset, bool hasResultCommitOffset,
                             bool retainSource) {
  if (tmq == NULL || topic == NULL || outcome == NULL || outcome->result == NULL) {
    terrno = TSDB_CODE_INVALID_PARA;
    return NULL;
  }
#ifdef BUILD_TEST_SEAM
  if (gCqResultWrapFailures > 0) {
    --gCqResultWrapFailures;
    terrno = TSDB_CODE_OUT_OF_MEMORY;
    return NULL;
  }
#endif

  SCqRspObj* result = (SCqRspObj*)taosMemoryCalloc(1, sizeof(*result));
  if (result == NULL) {
    terrno = TSDB_CODE_OUT_OF_MEMORY;
    return NULL;
  }

  if (tmq->refId > 0) {
    if (tmqMgmt.rsetId <= 0) {
      taosMemoryFree(result);
      terrno = TSDB_CODE_TSC_INTERNAL_ERROR;
      return NULL;
    }
    tmq_t* consumer = (tmq_t*)taosAcquireRef(tmqMgmt.rsetId, tmq->refId);
    if (consumer == NULL) {
      taosMemoryFree(result);
      terrno = TSDB_CODE_TMQ_CONSUMER_CLOSED;
      return NULL;
    }
    result->consumerRefId = tmq->refId;
    result->consumerRefHeld = 1;
  }

  result->resType = RES_TYPE__CQ;
  result->code = outcome->code;
  tstrncpy(result->errstr, tstrerror(outcome->code), sizeof(result->errstr));
  tstrncpy(result->topic, topic->topic, sizeof(result->topic));
  if (topic->definition != NULL) {
    tstrncpy(result->db, topic->definition->creationDb, sizeof(result->db));
  }
  result->vgId = 0;
  result->windowStart = outcome->windowStart;
  result->windowEnd = outcome->windowEnd;
  result->resultCommitOffset = resultCommitOffset;
  result->hasResultCommitOffset = hasResultCommitOffset ? 1 : 0;
  result->queryGeneration = outcome->queryGeneration;
  result->instanceId = topic->instanceId;
  result->ownerEpoch = topic->ownerEpoch;
  if (TD_RES_QUERY(outcome->result)) {
    const SReqResultInfo* source = &((SRequestObj*)outcome->result)->body.resInfo;
    int32_t cloneCode = cqCloneResultInfo(&result->resInfo, source);
    if (cloneCode == TSDB_CODE_SUCCESS) {
      result->ownsResInfo = 1;
      if (!retainSource) {
        result->result = outcome->result;
        ((SCqFetchOutcome*)outcome)->result = NULL;
        ((SCqFetchOutcome*)outcome)->ownsResult = false;
      }
    } else {
      terrno = cloneCode;
      if (retainSource && ((SRequestObj*)outcome->result)->requestId != 0) {
        tmqCqResultDestroy(result);
        terrno = TSDB_CODE_TMQ_CQ_CONTEXT_LOST;
        return NULL;
      }
      result->result = outcome->result;
      ((SCqFetchOutcome*)outcome)->result = NULL;
      ((SCqFetchOutcome*)outcome)->ownsResult = false;
    }
  } else {
    result->result = outcome->result;
    ((SCqFetchOutcome*)outcome)->result = NULL;
    ((SCqFetchOutcome*)outcome)->ownsResult = false;
  }

  tqDebugC("consumer:0x%" PRIx64 " wrapped CQ result topic:%s window:%" PRId64 "-%" PRId64
           " commit:%" PRId64 "/%d generation:%" PRId64,
           tmq->consumerId, result->topic, result->windowStart, result->windowEnd,
           result->resultCommitOffset, result->hasResultCommitOffset, result->queryGeneration);
  return result;
}

void tmqCqResultDestroy(SCqRspObj* result) {
  if (result == NULL) return;
  int64_t consumerRefId = result->consumerRefHeld ? result->consumerRefId : 0;
  TAOS_RES* delegated = result->result;
  bool ownsResInfo = result->ownsResInfo != 0;
  result->result = NULL;
  result->consumerRefHeld = 0;
  if (ownsResInfo) {
    doFreeReqResultInfo(&result->resInfo);
  }
  taosMemoryFree(result);
  if (delegated != NULL) {
#ifdef BUILD_TEST_SEAM
    if (TD_RES_QUERY(delegated) && ((SRequestObj*)delegated)->requestId == 0) {
      tqDebugC("skip destroying synthetic CQ query result:%p", delegated);
    } else
#endif
    {
      taos_free_result(delegated);
    }
  }
  if (consumerRefId > 0) {
    int32_t code = taosReleaseRef(tmqMgmt.rsetId, consumerRefId);
    if (code != TSDB_CODE_SUCCESS) {
      tqWarnC("failed to release CQ result consumer ref:%" PRId64 ", code:%s", consumerRefId,
              tstrerror(code));
    }
  }
}

TAOS_RES* tmqCqResultDelegate(TAOS_RES* result) {
  return result != NULL && TD_RES_CQ(result) ? ((SCqRspObj*)result)->result : NULL;
}

bool tmqCqResultStopped(TAOS_RES* result) {
  return result == NULL || !TD_RES_CQ(result) || ((SCqRspObj*)result)->stopped != 0;
}

#ifdef BUILD_TEST_SEAM
void tmqCqTestSetResultWrapFailures(int32_t count) {
  gCqResultWrapFailures = count < 0 ? 0 : count;
}
#endif
