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

#include "streamMsg.h"
#include "tconv.h"
#include <limits.h>
#include "os.h"
#include "taos.h"
#include "tarray.h"
#include "tcommon.h"
#include "tdatablock.h"
#include "thash.h"
#include "tlist.h"
#include "tlog.h"
#include "tmsg.h"
#include "tsimplehash.h"

struct SExtColTypeMapping {
  char      extTypeName[64];
  SDataType tdType;
  int8_t    tsPrecision;
  char      colName[65];
};

/* Keep the local declaration in sync with the authoritative one in plannodes.h: the deployment
 * messages encode/decode these mappings field by field, so a divergent layout would silently
 * corrupt the wire format. The offset constraints pin the field order and the packed layout of
 * the authoritative definition (extTypeName[64], SDataType (8 bytes), tsPrecision, colName[65]). */
#define STREAM_MSG_STATIC_ASSERT(cond, name) typedef char name[(cond) ? 1 : -1]
STREAM_MSG_STATIC_ASSERT(offsetof(SExtColTypeMapping, tdType) == 64, extMappingTdTypeOffsetAssert);
STREAM_MSG_STATIC_ASSERT(offsetof(SExtColTypeMapping, tsPrecision) == 72, extMappingTsPrecOffsetAssert);
STREAM_MSG_STATIC_ASSERT(offsetof(SExtColTypeMapping, colName) == 73, extMappingColNameOffsetAssert);

// Defined with the notify-persistence frame helpers below; the response encoder above uses it.
static int32_t tStreamNotifyPersistTaskAddOptions(const SStmTaskDeploy* pTask);

static int32_t streamEncoderEnsureSize(const SEncoder* encoder, uint64_t bytes) {
  if (bytes > (uint64_t)INT32_MAX || (uint64_t)encoder->pos > (uint64_t)INT32_MAX - bytes) {
    terrno = TSDB_CODE_OUT_OF_BUFFER;
    return TSDB_CODE_OUT_OF_BUFFER;
  }
  return TSDB_CODE_SUCCESS;
}

int32_t tValidateSStreamRunnerFetchFrame(const SStreamRunnerFetchFrame* pFrame, int64_t rows) {
  if (pFrame == NULL || pFrame->baseGId == 0) return TSDB_CODE_INVALID_MSG;

  size_t lineageSize = pFrame->pLineage == NULL ? 0 : taosArrayGetSize(pFrame->pLineage);
  if (lineageSize > STREAM_MULTI_GROUP_CALC_REQ_MAX_WIN_NUM) return TSDB_CODE_INVALID_MSG;
  int32_t lineageCount = (int32_t)lineageSize;

  switch (pFrame->type) {
    case STREAM_RUNNER_FETCH_DATA: {
      if (rows <= 0 || lineageCount == 0) return TSDB_CODE_INVALID_MSG;

      int64_t previousStart = -1;
      for (int32_t i = 0; i < lineageCount; ++i) {
        const int64_t* pPacked = taosArrayGet(pFrame->pLineage, i);
        if (pPacked == NULL) return TSDB_CODE_INVALID_MSG;

        uint64_t lineageBits = (uint64_t)(*pPacked);
        if ((lineageBits & UINT32_MAX) > INT32_MAX) return TSDB_CODE_INVALID_MSG;
        uint64_t rowStartBits = lineageBits >> 32;
        if (rowStartBits > INT32_MAX) return TSDB_CODE_INVALID_MSG;
        int64_t rowStart = (int64_t)rowStartBits;
        if ((i == 0 && rowStart != 0) || rowStart <= previousStart || rowStart >= rows) {
          return TSDB_CODE_INVALID_MSG;
        }
        previousStart = rowStart;
      }
      return TSDB_CODE_SUCCESS;
    }
    case STREAM_RUNNER_FETCH_EOG:
      return rows == 0 && pFrame->pLineage == NULL ? TSDB_CODE_SUCCESS : TSDB_CODE_INVALID_MSG;
    default:
      return TSDB_CODE_INVALID_MSG;
  }
}

int32_t tSerializeSStreamRunnerFetchFrame(void* buf, int32_t bufLen, const SStreamRunnerFetchFrame* pFrame) {
  int32_t  code = TSDB_CODE_SUCCESS;
  int32_t  lino = 0;
  int32_t  encodedLen = 0;
  SEncoder encoder = {0};

  if (bufLen < 0 || (buf == NULL && bufLen != 0)) return TSDB_CODE_INVALID_MSG;
  TAOS_CHECK_EXIT(tValidateSStreamRunnerFetchFrame(
      pFrame, pFrame != NULL && pFrame->type == STREAM_RUNNER_FETCH_DATA ? INT64_MAX : 0));

  int32_t  lineageCount = pFrame->pLineage == NULL ? 0 : taosArrayGetSize(pFrame->pLineage);
  uint32_t frameLen = sizeof(uint8_t) + sizeof(int8_t) + sizeof(uint64_t) + sizeof(uint32_t) +
                      (uint32_t)lineageCount * sizeof(uint64_t);
  tEncoderInit(&encoder, buf, bufLen);
  TAOS_CHECK_EXIT(tEncodeU32(&encoder, htobe32(frameLen)));
  TAOS_CHECK_EXIT(tEncodeU8(&encoder, STREAM_RUNNER_FETCH_FRAME_VERSION));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, (int8_t)pFrame->type));
  TAOS_CHECK_EXIT(tEncodeU64(&encoder, htobe64(pFrame->baseGId)));

  TAOS_CHECK_EXIT(tEncodeU32(&encoder, htobe32((uint32_t)lineageCount)));
  for (int32_t i = 0; i < lineageCount; ++i) {
    const int64_t* pPacked = taosArrayGet(pFrame->pLineage, i);
    TAOS_CHECK_EXIT(tEncodeU64(&encoder, htobe64((uint64_t)*pPacked)));
  }

_exit:
  encodedLen = code == TSDB_CODE_SUCCESS ? (int32_t)encoder.pos : code;
  tEncoderClear(&encoder);
  return encodedLen;
}

int32_t tDeserializeSStreamRunnerFetchFrame(const void* buf, int32_t bufLen, SStreamRunnerFetchFrame* pFrame) {
  SDecoder decoder = {0};
  int32_t  code = TSDB_CODE_SUCCESS;
  int32_t  lino = 0;

  if (pFrame == NULL) return TSDB_CODE_INVALID_MSG;
  tDestroySStreamRunnerFetchFrame(pFrame);
  if (buf == NULL ||
      bufLen < (int32_t)(sizeof(uint32_t) + sizeof(uint8_t) + sizeof(int8_t) + sizeof(uint64_t) + sizeof(uint32_t))) {
    return TSDB_CODE_INVALID_MSG;
  }

  tDecoderInit(&decoder, (void*)buf, bufLen);
  uint32_t frameLen = 0;
  TAOS_CHECK_EXIT(tDecodeU32(&decoder, &frameLen));
  frameLen = be32toh(frameLen);
  if (frameLen != (uint32_t)(bufLen - (int32_t)sizeof(frameLen))) TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);

  uint8_t version = 0;
  TAOS_CHECK_EXIT(tDecodeU8(&decoder, &version));
  if (version != STREAM_RUNNER_FETCH_FRAME_VERSION) TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);

  int8_t type = STREAM_RUNNER_FETCH_LEGACY;
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &type));
  if (type != STREAM_RUNNER_FETCH_DATA && type != STREAM_RUNNER_FETCH_EOG) {
    TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
  }
  pFrame->type = (EStreamRunnerFetchType)type;
  uint64_t baseGId = 0;
  TAOS_CHECK_EXIT(tDecodeU64(&decoder, &baseGId));
  pFrame->baseGId = be64toh(baseGId);

  uint32_t lineageCount = 0;
  TAOS_CHECK_EXIT(tDecodeU32(&decoder, &lineageCount));
  lineageCount = be32toh(lineageCount);
  uint32_t expectedFrameLen =
      sizeof(uint8_t) + sizeof(int8_t) + sizeof(uint64_t) + sizeof(uint32_t) + lineageCount * sizeof(uint64_t);
  if (lineageCount > STREAM_MULTI_GROUP_CALC_REQ_MAX_WIN_NUM || frameLen != expectedFrameLen) {
    TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
  }

  if (lineageCount > 0) {
    pFrame->pLineage = taosArrayInit_s(sizeof(int64_t), (int32_t)lineageCount);
    TSDB_CHECK_NULL(pFrame->pLineage, code, lino, _exit, terrno);
    for (uint32_t i = 0; i < lineageCount; ++i) {
      uint64_t packed = 0;
      TAOS_CHECK_EXIT(tDecodeU64(&decoder, &packed));
      *(int64_t*)TARRAY_GET_ELEM(pFrame->pLineage, i) = (int64_t)be64toh(packed);
    }
  }
  if (!tDecodeIsEnd(&decoder)) TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
  TAOS_CHECK_EXIT(tValidateSStreamRunnerFetchFrame(pFrame, pFrame->type == STREAM_RUNNER_FETCH_DATA ? INT64_MAX : 0));

_exit:
  tDecoderClear(&decoder);
  if (code != TSDB_CODE_SUCCESS) tDestroySStreamRunnerFetchFrame(pFrame);
  return code;
}

void tDestroySStreamRunnerFetchFrame(SStreamRunnerFetchFrame* pFrame) {
  if (pFrame == NULL) return;

  taosArrayDestroy(pFrame->pLineage);
  pFrame->pLineage = NULL;
  pFrame->baseGId = 0;
  pFrame->type = STREAM_RUNNER_FETCH_LEGACY;
}

int32_t tValidateSStreamRunnerFetchBatch(const SStreamRunnerFetchBatch* pBatch) {
  if (pBatch == NULL || (pBatch->pEogGids != NULL && pBatch->pEogGids->elemSize != sizeof(uint64_t))) {
    return TSDB_CODE_INVALID_MSG;
  }
  size_t eogCount = taosArrayGetSize(pBatch->pEogGids);
  if (eogCount > STREAM_RUNNER_EOG_BATCH_MAX || (pBatch->pBlock == NULL && eogCount == 0)) {
    return TSDB_CODE_INVALID_MSG;
  }
  if (pBatch->pBlock != NULL) {
    if (pBatch->dataFrame.type != STREAM_RUNNER_FETCH_DATA ||
        pBatch->pBlock->info.id.baseGId != pBatch->dataFrame.baseGId ||
        pBatch->pBlock->info.id.groupId != pBatch->dataFrame.baseGId) {
      return TSDB_CODE_INVALID_MSG;
    }
    int32_t code = tValidateSStreamRunnerFetchFrame(&pBatch->dataFrame, pBatch->pBlock->info.rows);
    if (code != TSDB_CODE_SUCCESS) return code;
  } else if (pBatch->dataFrame.type != STREAM_RUNNER_FETCH_LEGACY || pBatch->dataFrame.baseGId != 0 ||
             pBatch->dataFrame.pLineage != NULL) {
    return TSDB_CODE_INVALID_MSG;
  }
  for (size_t i = 0; i < eogCount; ++i) {
    const uint64_t* pGid = taosArrayGet(pBatch->pEogGids, i);
    if (pGid == NULL || *pGid == 0 || (i == 0 && pBatch->pBlock != NULL && *pGid != pBatch->dataFrame.baseGId)) {
      return TSDB_CODE_INVALID_MSG;
    }
    for (size_t j = 0; j < i; ++j) {
      if (*pGid == *(const uint64_t*)taosArrayGet(pBatch->pEogGids, j)) return TSDB_CODE_INVALID_MSG;
    }
  }
  return TSDB_CODE_SUCCESS;
}

int32_t tSerializeSStreamRunnerFetchBatch(void* buf, int32_t bufLen, const SStreamRunnerFetchBatch* pBatch) {
  int32_t  code = TSDB_CODE_SUCCESS;
  int32_t  lino = 0;
  int32_t  blockLen = 0;
  int32_t  frameLen = 0;
  SEncoder encoder = {0};

  if (bufLen < 0 || (buf == NULL && bufLen != 0)) return TSDB_CODE_INVALID_MSG;
  TAOS_CHECK_EXIT(tValidateSStreamRunnerFetchBatch(pBatch));
  if (pBatch->pBlock != NULL) {
    blockLen = blockGetInternalEncodeSize(pBatch->pBlock);
    frameLen = tSerializeSStreamRunnerFetchFrame(NULL, 0, &pBatch->dataFrame);
    if (frameLen < 0) TAOS_CHECK_EXIT(frameLen);
    if (blockLen <= 0) TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
  }
  uint32_t eogCount = taosArrayGetSize(pBatch->pEogGids);
  // Fixed header: payload length, version, hasData, block length, DATA frame length, EOG count.
  int64_t encodedLen =
      4 * sizeof(uint32_t) + 2 * sizeof(uint8_t) + (int64_t)blockLen + frameLen + (int64_t)eogCount * sizeof(uint64_t);
  if (encodedLen > INT32_MAX || (buf != NULL && bufLen < encodedLen)) TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);

  tEncoderInit(&encoder, buf, bufLen);
  TAOS_CHECK_EXIT(tEncodeU32(&encoder, htobe32((uint32_t)encodedLen - sizeof(uint32_t))));
  TAOS_CHECK_EXIT(tEncodeU8(&encoder, STREAM_RUNNER_FETCH_BATCH_VERSION));
  TAOS_CHECK_EXIT(tEncodeU8(&encoder, pBatch->pBlock != NULL ? 1 : 0));
  TAOS_CHECK_EXIT(tEncodeU32(&encoder, htobe32((uint32_t)blockLen)));
  TAOS_CHECK_EXIT(tEncodeU32(&encoder, htobe32((uint32_t)frameLen)));
  TAOS_CHECK_EXIT(tEncodeU32(&encoder, htobe32(eogCount)));
  if (pBatch->pBlock != NULL) {
    if (buf != NULL) {
      int32_t actualLen = blockEncodeInternal(pBatch->pBlock, (char*)encoder.data + encoder.pos, blockLen,
                                              taosArrayGetSize(pBatch->pBlock->pDataBlock));
      if (actualLen < 0) TAOS_CHECK_EXIT(terrno != TSDB_CODE_SUCCESS ? terrno : TSDB_CODE_INVALID_MSG);
      if (actualLen != blockLen) TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
    }
    encoder.pos += blockLen;
    if (buf != NULL) {
      int32_t actualLen = tSerializeSStreamRunnerFetchFrame(encoder.data + encoder.pos, frameLen, &pBatch->dataFrame);
      if (actualLen < 0) TAOS_CHECK_EXIT(actualLen);
      if (actualLen != frameLen) TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
    }
    encoder.pos += frameLen;
  }
  for (uint32_t i = 0; i < eogCount; ++i) {
    TAOS_CHECK_EXIT(tEncodeU64(&encoder, htobe64(*(const uint64_t*)taosArrayGet(pBatch->pEogGids, i))));
  }

_exit:
  if (code == TSDB_CODE_SUCCESS) code = encoder.pos;
  tEncoderClear(&encoder);
  return code;
}

int32_t tDeserializeSStreamRunnerFetchBatch(const void* buf, int32_t bufLen, SStreamRunnerFetchBatch* pBatch) {
  int32_t  code = TSDB_CODE_SUCCESS;
  int32_t  lino = 0;
  SDecoder decoder = {0};
  uint32_t payloadLen = 0;
  uint32_t blockLen = 0;
  uint32_t frameLen = 0;
  uint32_t eogCount = 0;
  uint8_t  version = 0;
  uint8_t  hasData = 0;

  if (pBatch == NULL) return TSDB_CODE_INVALID_MSG;
  tDestroySStreamRunnerFetchBatch(pBatch);
  if (buf == NULL || bufLen < (int32_t)(4 * sizeof(uint32_t) + 2 * sizeof(uint8_t))) {
    return TSDB_CODE_INVALID_MSG;
  }
  tDecoderInit(&decoder, (void*)buf, bufLen);
  TAOS_CHECK_EXIT(tDecodeU32(&decoder, &payloadLen));
  TAOS_CHECK_EXIT(tDecodeU8(&decoder, &version));
  TAOS_CHECK_EXIT(tDecodeU8(&decoder, &hasData));
  TAOS_CHECK_EXIT(tDecodeU32(&decoder, &blockLen));
  TAOS_CHECK_EXIT(tDecodeU32(&decoder, &frameLen));
  TAOS_CHECK_EXIT(tDecodeU32(&decoder, &eogCount));
  payloadLen = be32toh(payloadLen);
  blockLen = be32toh(blockLen);
  frameLen = be32toh(frameLen);
  eogCount = be32toh(eogCount);
  if (payloadLen != (uint32_t)bufLen - sizeof(uint32_t) || version != STREAM_RUNNER_FETCH_BATCH_VERSION ||
      hasData > 1 || eogCount > STREAM_RUNNER_EOG_BATCH_MAX ||
      (hasData == 0 && (blockLen != 0 || frameLen != 0 || eogCount == 0)) ||
      (hasData == 1 && (blockLen == 0 || frameLen == 0)) ||
      (uint64_t)blockLen + frameLen + (uint64_t)eogCount * sizeof(uint64_t) != TD_CODER_REMAIN_CAPACITY(&decoder)) {
    TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
  }

  if (hasData == 1) {
    const char* pBlockData = (const char*)decoder.data + decoder.pos;
    const char* pBlockEnd = NULL;
    pBatch->pBlock = taosMemoryCalloc(1, sizeof(SSDataBlock));
    TSDB_CHECK_NULL(pBatch->pBlock, code, lino, _exit, terrno);
    TAOS_CHECK_EXIT(blockDecodeInternalBounded(pBatch->pBlock, pBlockData, blockLen, &pBlockEnd));
    if (pBlockEnd != pBlockData + blockLen) TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
    TAOS_CHECK_EXIT(tDecodeFixed(&decoder, NULL, blockLen));
    TAOS_CHECK_EXIT(tDeserializeSStreamRunnerFetchFrame(decoder.data + decoder.pos, frameLen, &pBatch->dataFrame));
    TAOS_CHECK_EXIT(tDecodeFixed(&decoder, NULL, frameLen));
  }
  if (eogCount > 0) {
    pBatch->pEogGids = taosArrayInit_s(sizeof(uint64_t), eogCount);
    TSDB_CHECK_NULL(pBatch->pEogGids, code, lino, _exit, terrno);
    for (uint32_t i = 0; i < eogCount; ++i) {
      uint64_t gid = 0;
      TAOS_CHECK_EXIT(tDecodeU64(&decoder, &gid));
      *(uint64_t*)TARRAY_GET_ELEM(pBatch->pEogGids, i) = be64toh(gid);
    }
  }
  if (!tDecodeIsEnd(&decoder)) TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
  TAOS_CHECK_EXIT(tValidateSStreamRunnerFetchBatch(pBatch));

_exit:
  tDecoderClear(&decoder);
  if (code != TSDB_CODE_SUCCESS) tDestroySStreamRunnerFetchBatch(pBatch);
  return code;
}

void tDestroySStreamRunnerFetchBatch(SStreamRunnerFetchBatch* pBatch) {
  if (pBatch == NULL) return;
  blockDataDestroy(pBatch->pBlock);
  pBatch->pBlock = NULL;
  tDestroySStreamRunnerFetchFrame(&pBatch->dataFrame);
  taosArrayDestroy(pBatch->pEogGids);
  pBatch->pEogGids = NULL;
}

void tDestroyStreamReaderFetchItem(void* pItem) {
  if (pItem == NULL) return;

  SStreamReaderFetchItem* pFetchItem = pItem;
  blockDataDestroy(pFetchItem->pBlock);
  pFetchItem->pBlock = NULL;
  pFetchItem->baseGId = 0;
  pFetchItem->type = STREAM_RUNNER_FETCH_LEGACY;
}

int32_t tDecodeStreamReaderFetchBatch(const void* pData, int32_t len, SArray** ppItems) {
  SDecoder decoder = {0};
  SArray*  pItems = NULL;
  int32_t  code = TSDB_CODE_SUCCESS;
  int32_t  lino = 0;

  if (ppItems == NULL) return TSDB_CODE_INVALID_PARA;
  *ppItems = NULL;
  if (pData == NULL || len < (int32_t)(sizeof(uint8_t) + sizeof(int32_t))) return TSDB_CODE_INVALID_MSG;

  tDecoderInit(&decoder, (void*)pData, len);
  uint8_t version = 0;
  TAOS_CHECK_EXIT(tDecodeU8(&decoder, &version));
  if (version != STREAM_READER_FETCH_BATCH_VERSION) TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);

  int32_t itemCount = 0;
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &itemCount));
  const size_t minimumItemSize = sizeof(uint8_t) + sizeof(uint64_t) + sizeof(uint8_t);
  if (itemCount < 0 || itemCount > STREAM_MULTI_GROUP_CALC_REQ_MAX_WIN_NUM ||
      (size_t)itemCount > TD_CODER_REMAIN_CAPACITY(&decoder) / minimumItemSize) {
    TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
  }

  pItems = taosArrayInit(itemCount, sizeof(SStreamReaderFetchItem));
  TSDB_CHECK_NULL(pItems, code, lino, _exit, terrno);
  for (int32_t i = 0; i < itemCount; ++i) {
    SStreamReaderFetchItem item = {0};
    uint8_t                type = 0;
    uint8_t*               pBlockData = NULL;
    uint32_t               blockLen = 0;
    TAOS_CHECK_EXIT(tDecodeU8(&decoder, &type));
    if (type != STREAM_RUNNER_FETCH_DATA && type != STREAM_RUNNER_FETCH_EOG) {
      TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
    }
    item.type = (int8_t)type;
    TAOS_CHECK_EXIT(tDecodeU64(&decoder, &item.baseGId));
    if (item.baseGId == 0) TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
    TAOS_CHECK_EXIT(tDecodeBinary(&decoder, &pBlockData, &blockLen));

    if (item.type == STREAM_RUNNER_FETCH_EOG) {
      if (blockLen != 0) TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
    } else {
      if (blockLen == 0) TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
      item.pBlock = taosMemoryCalloc(1, sizeof(SSDataBlock));
      TSDB_CHECK_NULL(item.pBlock, code, lino, _exit, terrno);
      const char* pBlockEnd = NULL;
      code = blockDecodeInternalBounded(item.pBlock, (const char*)pBlockData, blockLen, &pBlockEnd);
      if (code != TSDB_CODE_SUCCESS || pBlockEnd != (const char*)pBlockData + blockLen || item.pBlock->info.rows <= 0 ||
          item.pBlock->info.id.baseGId != item.baseGId) {
        tDestroyStreamReaderFetchItem(&item);
        if (code == TSDB_CODE_SUCCESS) code = TSDB_CODE_INVALID_MSG;
        goto _exit;
      }
    }
    if (taosArrayPush(pItems, &item) == NULL) {
      tDestroyStreamReaderFetchItem(&item);
      TAOS_CHECK_EXIT(terrno);
    }
  }
  if (!tDecodeIsEnd(&decoder)) TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);

  *ppItems = pItems;
  pItems = NULL;

_exit:
  tDecoderClear(&decoder);
  taosArrayDestroyEx(pItems, tDestroyStreamReaderFetchItem);
  return code;
}

void tCleanupSStreamExtTriggerSpec(SStreamExtTriggerSpec* pSpec) {
  if (pSpec == NULL) return;

  taosArrayDestroy(pSpec->triggerColumns);
  taosMemoryFree(pSpec->pColMappings);
  taosArrayDestroy(pSpec->calcColumns);
  taosMemoryFree(pSpec->pCalcMappings);
  taosMemoryFree(pSpec->prefilter);
  taosMemoryFree(pSpec->triggerPrefilter);
  taosMemoryFree(pSpec->triggerPrefilterAst);
  taosMemoryFree(pSpec->tagCondJson);
  taosArrayDestroy(pSpec->partitionTagCols);
  taosArrayDestroyP(pSpec->partitionTagExprs, NULL);
  pSpec->triggerColumns = NULL;
  pSpec->pColMappings = NULL;
  pSpec->calcColumns = NULL;
  pSpec->pCalcMappings = NULL;
  pSpec->prefilter = NULL;
  pSpec->triggerPrefilter = NULL;
  pSpec->triggerPrefilterAst = NULL;
  pSpec->tagCondJson = NULL;
  pSpec->tagCondLen = 0;
  pSpec->partitionTagCols = NULL;
  pSpec->partitionTagExprs = NULL;
  pSpec->numColMappings = 0;
  pSpec->numCalcMappings = 0;
}

void tFreeSStreamExtTriggerSpec(SStreamExtTriggerSpec* pSpec) {
  if (pSpec == NULL) return;
  tCleanupSStreamExtTriggerSpec(pSpec);
  taosMemoryFree(pSpec);
}

static int32_t tValidateStreamExtOrigTblReaderCount(int32_t count) {
  if (count < 0 || count > STREAM_EXT_ORIGTBL_READER_MAX_BINDINGS) {
    uError("invalid external reader binding count:%d, max:%d", count, STREAM_EXT_ORIGTBL_READER_MAX_BINDINGS);
    return TSDB_CODE_INVALID_MSG;
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t tValidateStreamExtOrigTblReaderWireCount(const SDecoder* pDecoder, int32_t count,
                                                       uint32_t minEntrySize) {
  TAOS_CHECK_RETURN(tValidateStreamExtOrigTblReaderCount(count));
  if (pDecoder->pos > pDecoder->size || (uint32_t)count > (pDecoder->size - pDecoder->pos) / minEntrySize) {
    uError("truncated external reader array, count:%d, position:%u, size:%u, minEntrySize:%u", count,
           pDecoder->pos, pDecoder->size, minEntrySize);
    return TSDB_CODE_INVALID_MSG;
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t tValidateStreamInternalReaderCount(int32_t count) {
  const int32_t maxCount = TSDB_MAX_MSG_SIZE / sizeof(SStreamDbTableName);
  if (count < 0 || count > maxCount) {
    uError("invalid mixed original reader count:%d, max:%d", count, maxCount);
    return TSDB_CODE_INVALID_MSG;
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t tValidateStreamExtOrigTblReaderString(const char* value, int32_t valueSize) {
  return strnlen(value, valueSize) >= (size_t)valueSize ? TSDB_CODE_INVALID_MSG : TSDB_CODE_SUCCESS;
}

static int32_t tEncodeStreamExtOrigTblReaderString(SEncoder* pEncoder, const char* value, int32_t valueSize) {
  TAOS_CHECK_RETURN(tValidateStreamExtOrigTblReaderString(value, valueSize));
  size_t len = strnlen(value, valueSize);
  return tEncodeCStrWithLen(pEncoder, value, len);
}

static int32_t tValidateSStreamExtOrigTblReaderBinding(const SStreamExtOrigTblReaderBinding* pBinding) {
  if (pBinding == NULL ||
      (pBinding->kind != STREAM_EXT_ORIGTBL_READER_BINDING_TRIGGER &&
       pBinding->kind != STREAM_EXT_ORIGTBL_READER_BINDING_CALC)) {
    return TSDB_CODE_INVALID_MSG;
  }
  return tValidateStreamExtOrigTblReaderString(pBinding->externalColumn, sizeof(pBinding->externalColumn));
}

static int32_t tValidateSStreamExtOrigTblReaderTagCond(const SStreamExtOrigTblReaderReq* pReq) {
  if (pReq == NULL || pReq->tagCondLen < 0 || pReq->tagCondLen > STREAM_EXT_SOURCE_IDENTITY_MAX_TAG_COND_LEN ||
      (pReq->tagCondLen > 0 && pReq->tagCondJson == NULL)) {
    return TSDB_CODE_INVALID_MSG;
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t tValidateSStreamExtOrigTblReaderIdentity(const SStreamExtOrigTblReaderIdentity* pIdentity) {
  if (pIdentity == NULL) {
    return TSDB_CODE_INVALID_MSG;
  }
  TAOS_CHECK_RETURN(tValidateStreamExtOrigTblReaderString(pIdentity->sourceName, sizeof(pIdentity->sourceName)));
  TAOS_CHECK_RETURN(tValidateStreamExtOrigTblReaderString(pIdentity->dbName, sizeof(pIdentity->dbName)));
  TAOS_CHECK_RETURN(tValidateStreamExtOrigTblReaderString(pIdentity->schemaName, sizeof(pIdentity->schemaName)));
  return tValidateStreamExtOrigTblReaderString(pIdentity->tableName, sizeof(pIdentity->tableName));
}

static int32_t tDecodeStreamExtOrigTblReaderString(SDecoder* pDecoder, char* value, int32_t valueSize) {
  uint8_t* decoded = NULL;
  uint32_t rawLen = 0;
  int32_t  code = tDecodeBinary(pDecoder, &decoded, &rawLen);
  if (code != 0) {
    return code;
  }
  if (rawLen == 0 || decoded[rawLen - 1] != '\0') {
    return TSDB_CODE_INVALID_MSG;
  }
  if (rawLen > (uint32_t)valueSize) {
    return TSDB_CODE_INVALID_MSG;
  }
  memcpy(value, decoded, rawLen);
  return TSDB_CODE_SUCCESS;
}

static int32_t tValidateSStreamExtReaderSpecCount(int32_t count) {
  return count < 0 || count > STREAM_EXT_ORIGTBL_READER_MAX_COLUMNS + 1 ? TSDB_CODE_INVALID_MSG : TSDB_CODE_SUCCESS;
}

static int32_t tEncodeSStreamExtFixedStringArray(SEncoder* pEncoder, const SArray* pArray, int32_t elemSize) {
  int32_t count = pArray != NULL ? (int32_t)taosArrayGetSize(pArray) : 0;
  TAOS_CHECK_RETURN(tValidateSStreamExtReaderSpecCount(count));
  TAOS_CHECK_RETURN(tEncodeI32(pEncoder, count));
  for (int32_t i = 0; i < count; ++i) {
    const char* value = (const char*)taosArrayGet(pArray, i);
    TAOS_CHECK_RETURN(tEncodeStreamExtOrigTblReaderString(pEncoder, value, elemSize));
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t tDecodeSStreamExtFixedStringArray(SDecoder* pDecoder, SArray** ppArray, int32_t elemSize) {
  int32_t count = 0;
  TAOS_CHECK_RETURN(tDecodeI32(pDecoder, &count));
  TAOS_CHECK_RETURN(tValidateSStreamExtReaderSpecCount(count));
  if (count == 0) {
    *ppArray = NULL;
    return TSDB_CODE_SUCCESS;
  }

  SArray* pArray = taosArrayInit(count, elemSize);
  if (pArray == NULL) {
    return terrno;
  }
  for (int32_t i = 0; i < count; ++i) {
    char value[TSDB_COL_NAME_LEN] = {0};
    int32_t code = tDecodeStreamExtOrigTblReaderString(pDecoder, value, elemSize);
    if (code != TSDB_CODE_SUCCESS) {
      taosArrayDestroy(pArray);
      return code;
    }
    if (taosArrayPush(pArray, value) == NULL) {
      code = terrno;
      taosArrayDestroy(pArray);
      return code;
    }
  }
  *ppArray = pArray;
  return TSDB_CODE_SUCCESS;
}

static int32_t tEncodeSStreamExtColTypeMappings(SEncoder* pEncoder, const SExtColTypeMapping* pMappings,
                                                int32_t count) {
  TAOS_CHECK_RETURN(tValidateSStreamExtReaderSpecCount(count));
  if (count > 0 && pMappings == NULL) {
    return TSDB_CODE_INVALID_MSG;
  }
  TAOS_CHECK_RETURN(tEncodeI32(pEncoder, count));
  for (int32_t i = 0; i < count; ++i) {
    const SExtColTypeMapping* pMapping = pMappings + i;
    TAOS_CHECK_RETURN(tEncodeStreamExtOrigTblReaderString(pEncoder, pMapping->extTypeName,
                                                          sizeof(pMapping->extTypeName)));
    TAOS_CHECK_RETURN(tEncodeU8(pEncoder, pMapping->tdType.type));
    TAOS_CHECK_RETURN(tEncodeU8(pEncoder, pMapping->tdType.precision));
    TAOS_CHECK_RETURN(tEncodeU8(pEncoder, pMapping->tdType.scale));
    TAOS_CHECK_RETURN(tEncodeI32(pEncoder, pMapping->tdType.bytes));
    TAOS_CHECK_RETURN(tEncodeI8(pEncoder, pMapping->tsPrecision));
    TAOS_CHECK_RETURN(tEncodeStreamExtOrigTblReaderString(pEncoder, pMapping->colName, sizeof(pMapping->colName)));
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t tDecodeSStreamExtColTypeMappings(SDecoder* pDecoder, SExtColTypeMapping** ppMappings,
                                                int32_t* pCount) {
  int32_t count = 0;
  int32_t code = TSDB_CODE_SUCCESS;
  TAOS_CHECK_RETURN(tDecodeI32(pDecoder, &count));
  TAOS_CHECK_RETURN(tValidateSStreamExtReaderSpecCount(count));
  *pCount = count;
  if (count == 0) {
    *ppMappings = NULL;
    return TSDB_CODE_SUCCESS;
  }

  SExtColTypeMapping* pMappings = taosMemoryCalloc(count, sizeof(SExtColTypeMapping));
  if (pMappings == NULL) {
    return terrno;
  }
  for (int32_t i = 0; i < count; ++i) {
    SExtColTypeMapping* pMapping = pMappings + i;
    code = tDecodeStreamExtOrigTblReaderString(pDecoder, pMapping->extTypeName, sizeof(pMapping->extTypeName));
    if (code != TSDB_CODE_SUCCESS) goto _error;
    code = tDecodeU8(pDecoder, &pMapping->tdType.type);
    if (code != TSDB_CODE_SUCCESS) goto _error;
    code = tDecodeU8(pDecoder, &pMapping->tdType.precision);
    if (code != TSDB_CODE_SUCCESS) goto _error;
    code = tDecodeU8(pDecoder, &pMapping->tdType.scale);
    if (code != TSDB_CODE_SUCCESS) goto _error;
    code = tDecodeI32(pDecoder, &pMapping->tdType.bytes);
    if (code != TSDB_CODE_SUCCESS) goto _error;
    code = tDecodeI8(pDecoder, &pMapping->tsPrecision);
    if (code != TSDB_CODE_SUCCESS) goto _error;
    code = tDecodeStreamExtOrigTblReaderString(pDecoder, pMapping->colName, sizeof(pMapping->colName));
    if (code != TSDB_CODE_SUCCESS) goto _error;
  }
  *ppMappings = pMappings;
  return TSDB_CODE_SUCCESS;

_error:
  taosMemoryFree(pMappings);
  *ppMappings = NULL;
  *pCount = 0;
  return code;
}

static int32_t tValidateSStreamExtSourceIdentityReq(const SStreamExtSourceIdentityReq* pReq) {
  if (pReq == NULL || pReq->tagCondLen < 0 || pReq->tagCondLen > STREAM_EXT_SOURCE_IDENTITY_MAX_TAG_COND_LEN ||
      (pReq->tagCondLen > 0 && pReq->tagCondJson == NULL)) {
    return TSDB_CODE_INVALID_MSG;
  }
  TAOS_CHECK_RETURN(tValidateStreamExtOrigTblReaderString(pReq->sourceName, sizeof(pReq->sourceName)));
  TAOS_CHECK_RETURN(tValidateStreamExtOrigTblReaderString(pReq->schemaName, sizeof(pReq->schemaName)));
  TAOS_CHECK_RETURN(tValidateStreamExtOrigTblReaderString(pReq->dbName, sizeof(pReq->dbName)));
  return tValidateStreamExtOrigTblReaderString(pReq->tableName, sizeof(pReq->tableName));
}

void tFreeSStreamExtSourceIdentityReq(SStreamExtSourceIdentityReq* pReq) {
  if (pReq != NULL) {
    taosMemoryFreeClear(pReq->tagCondJson);
    pReq->tagCondLen = 0;
  }
}

void tFreeSStreamExtSourceIdentityRsp(SStreamExtSourceIdentityRsp* pRsp) {
  if (pRsp != NULL) {
    tFreeSStreamExtSourceIdentityReq(&pRsp->req);
  }
}

int32_t tCloneSStreamExtSourceIdentityReq(const SStreamExtSourceIdentityReq* pSrc, SStreamExtSourceIdentityReq** ppDst) {
  if (ppDst == NULL) {
    return TSDB_CODE_INVALID_MSG;
  }
  *ppDst = NULL;
  TAOS_CHECK_RETURN(tValidateSStreamExtSourceIdentityReq(pSrc));

  SStreamExtSourceIdentityReq* pDst = taosMemoryCalloc(1, sizeof(*pDst));
  if (pDst == NULL) {
    return terrno;
  }
  memcpy(pDst, pSrc, sizeof(*pDst));
  pDst->tagCondJson = NULL;
  if (pSrc->tagCondLen > 0) {
    pDst->tagCondJson = taosMemoryMalloc((size_t)pSrc->tagCondLen + 1);
    if (pDst->tagCondJson == NULL) {
      taosMemoryFree(pDst);
      return terrno;
    }
    memcpy(pDst->tagCondJson, pSrc->tagCondJson, pSrc->tagCondLen);
    pDst->tagCondJson[pSrc->tagCondLen] = '\0';
  }
  *ppDst = pDst;
  return TSDB_CODE_SUCCESS;
}

int32_t tCloneSStreamExtSourceIdentityRsp(const SStreamExtSourceIdentityRsp* pSrc, SStreamExtSourceIdentityRsp** ppDst) {
  if (ppDst == NULL) {
    return TSDB_CODE_INVALID_MSG;
  }
  *ppDst = NULL;
  if (pSrc == NULL) {
    return TSDB_CODE_INVALID_MSG;
  }

  SStreamExtSourceIdentityReq* pReq = NULL;
  TAOS_CHECK_RETURN(tCloneSStreamExtSourceIdentityReq(&pSrc->req, &pReq));
  SStreamExtSourceIdentityRsp* pDst = taosMemoryCalloc(1, sizeof(*pDst));
  if (pDst == NULL) {
    tFreeSStreamExtSourceIdentityReq(pReq);
    taosMemoryFree(pReq);
    return terrno;
  }
  pDst->req = *pReq;
  pDst->sourceType = pSrc->sourceType;
  pDst->sourceConfigVersion = pSrc->sourceConfigVersion;
  pDst->code = pSrc->code;
  taosMemoryFree(pReq);
  *ppDst = pDst;
  return TSDB_CODE_SUCCESS;
}

int32_t tEncodeSStreamExtSourceIdentityReq(SEncoder* pEncoder, const SStreamExtSourceIdentityReq* pReq) {
  TAOS_CHECK_RETURN(tValidateSStreamExtSourceIdentityReq(pReq));
  TAOS_CHECK_RETURN(tEncodeStreamExtOrigTblReaderString(pEncoder, pReq->sourceName, sizeof(pReq->sourceName)));
  TAOS_CHECK_RETURN(tEncodeStreamExtOrigTblReaderString(pEncoder, pReq->schemaName, sizeof(pReq->schemaName)));
  TAOS_CHECK_RETURN(tEncodeStreamExtOrigTblReaderString(pEncoder, pReq->dbName, sizeof(pReq->dbName)));
  TAOS_CHECK_RETURN(tEncodeStreamExtOrigTblReaderString(pEncoder, pReq->tableName, sizeof(pReq->tableName)));
  TAOS_CHECK_RETURN(tEncodeI32(pEncoder, pReq->tagCondLen));
  if (pReq->tagCondLen > 0) {
    TAOS_CHECK_RETURN(tEncodeBinary(pEncoder, (const uint8_t*)pReq->tagCondJson, pReq->tagCondLen));
  }
  return TSDB_CODE_SUCCESS;
}

int32_t tDecodeSStreamExtSourceIdentityReq(SDecoder* pDecoder, SStreamExtSourceIdentityReq* pReq) {
  if (pReq == NULL) {
    return TSDB_CODE_INVALID_MSG;
  }
  int32_t  code = 0;
  uint8_t* pTagCond = NULL;
  uint32_t tagCondLen = 0;
  TAOS_CHECK_RETURN(tDecodeStreamExtOrigTblReaderString(pDecoder, pReq->sourceName, sizeof(pReq->sourceName)));
  TAOS_CHECK_RETURN(tDecodeStreamExtOrigTblReaderString(pDecoder, pReq->schemaName, sizeof(pReq->schemaName)));
  TAOS_CHECK_RETURN(tDecodeStreamExtOrigTblReaderString(pDecoder, pReq->dbName, sizeof(pReq->dbName)));
  TAOS_CHECK_RETURN(tDecodeStreamExtOrigTblReaderString(pDecoder, pReq->tableName, sizeof(pReq->tableName)));
  TAOS_CHECK_RETURN(tDecodeI32(pDecoder, &pReq->tagCondLen));
  if (pReq->tagCondLen < 0 || pReq->tagCondLen > STREAM_EXT_SOURCE_IDENTITY_MAX_TAG_COND_LEN) {
    return TSDB_CODE_INVALID_MSG;
  }
  if (pReq->tagCondLen == 0) {
    return TSDB_CODE_SUCCESS;
  }
  code = tDecodeBinary(pDecoder, &pTagCond, &tagCondLen);
  if (code != 0 || (int32_t)tagCondLen != pReq->tagCondLen) {
    return code != 0 ? code : TSDB_CODE_INVALID_MSG;
  }
  pReq->tagCondJson = taosMemoryMalloc((size_t)pReq->tagCondLen + 1);
  if (pReq->tagCondJson == NULL) {
    return terrno;
  }
  memcpy(pReq->tagCondJson, pTagCond, pReq->tagCondLen);
  pReq->tagCondJson[pReq->tagCondLen] = '\0';
  return TSDB_CODE_SUCCESS;
}

int32_t tEncodeSStreamExtSourceIdentityRsp(SEncoder* pEncoder, const SStreamExtSourceIdentityRsp* pRsp) {
  if (pRsp == NULL) {
    return TSDB_CODE_INVALID_MSG;
  }
  TAOS_CHECK_RETURN(tEncodeSStreamExtSourceIdentityReq(pEncoder, &pRsp->req));
  TAOS_CHECK_RETURN(tEncodeI8(pEncoder, pRsp->sourceType));
  TAOS_CHECK_RETURN(tEncodeI64(pEncoder, pRsp->sourceConfigVersion));
  return tEncodeI32(pEncoder, pRsp->code);
}

int32_t tDecodeSStreamExtSourceIdentityRsp(SDecoder* pDecoder, SStreamExtSourceIdentityRsp* pRsp) {
  if (pRsp == NULL) {
    return TSDB_CODE_INVALID_MSG;
  }
  int32_t code = tDecodeSStreamExtSourceIdentityReq(pDecoder, &pRsp->req);
  if (code != 0) {
    return code;
  }
  code = tDecodeI8(pDecoder, &pRsp->sourceType);
  if (code == 0) {
    code = tDecodeI64(pDecoder, &pRsp->sourceConfigVersion);
  }
  if (code == 0) {
    code = tDecodeI32(pDecoder, &pRsp->code);
  }
  if (code != 0) {
    tFreeSStreamExtSourceIdentityRsp(pRsp);
  }
  return code;
}

static int32_t tEncodeSStreamExtOrigTblReaderBinding(SEncoder* pEncoder,
                                                       const SStreamExtOrigTblReaderBinding* pBinding) {
  TAOS_CHECK_RETURN(tValidateSStreamExtOrigTblReaderBinding(pBinding));
  int32_t code = 0;
  int32_t lino = 0;

  TAOS_CHECK_EXIT(tEncodeI64(pEncoder, pBinding->bindingId));
  TAOS_CHECK_EXIT(tEncodeI64(pEncoder, pBinding->virtualUid));
  TAOS_CHECK_EXIT(tEncodeI64(pEncoder, pBinding->virtualGid));
  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, pBinding->virtualSlot));
  TAOS_CHECK_EXIT(tEncodeI8(pEncoder, pBinding->kind));
  TAOS_CHECK_EXIT(tEncodeStreamExtOrigTblReaderString(pEncoder, pBinding->externalColumn,
                                                       sizeof(pBinding->externalColumn)));
  TAOS_CHECK_EXIT(tEncodeI8(pEncoder, pBinding->expectedType));
  TAOS_CHECK_EXIT(tEncodeI8(pEncoder, pBinding->expectedPrecision));
  TAOS_CHECK_EXIT(tEncodeI8(pEncoder, pBinding->expectedScale));
  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, pBinding->resultColumnSlot));

_exit:
  return code;
}

static int32_t tDecodeSStreamExtOrigTblReaderBinding(SDecoder* pDecoder, SStreamExtOrigTblReaderBinding* pBinding) {
  int32_t code = 0;
  int32_t lino = 0;

  TAOS_CHECK_EXIT(tDecodeI64(pDecoder, &pBinding->bindingId));
  TAOS_CHECK_EXIT(tDecodeI64(pDecoder, &pBinding->virtualUid));
  TAOS_CHECK_EXIT(tDecodeI64(pDecoder, &pBinding->virtualGid));
  TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &pBinding->virtualSlot));
  TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &pBinding->kind));
  TAOS_CHECK_EXIT(tDecodeStreamExtOrigTblReaderString(pDecoder, pBinding->externalColumn,
                                                       sizeof(pBinding->externalColumn)));
  TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &pBinding->expectedType));
  TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &pBinding->expectedPrecision));
  TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &pBinding->expectedScale));
  TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &pBinding->resultColumnSlot));
  TAOS_CHECK_EXIT(tValidateSStreamExtOrigTblReaderBinding(pBinding));

_exit:
  return code;
}

void tFreeSStreamExtOrigTblReaderReq(SStreamExtOrigTblReaderReq* pReq) {
  if (pReq != NULL) {
    taosMemoryFreeClear(pReq->tagCondJson);
    pReq->tagCondLen = 0;
    taosArrayDestroy(pReq->bindings);
    pReq->bindings = NULL;
  }
}

void tFreeSStreamExtOrigTblReaderRsp(SStreamExtOrigTblReaderRsp* pRsp) {
  if (pRsp != NULL) {
    taosArrayDestroy(pRsp->results);
    pRsp->results = NULL;
  }
}

int32_t tCloneSStreamExtOrigTblReaderReq(const SStreamExtOrigTblReaderReq* pSrc, SStreamExtOrigTblReaderReq** ppDst) {
  if (ppDst == NULL) {
    return TSDB_CODE_INVALID_MSG;
  }
  *ppDst = NULL;
  if (pSrc == NULL) {
    return TSDB_CODE_SUCCESS;
  }
  TAOS_CHECK_RETURN(tValidateSStreamExtOrigTblReaderIdentity(&pSrc->identity));
  TAOS_CHECK_RETURN(tValidateSStreamExtOrigTblReaderTagCond(pSrc));
  int32_t count = pSrc->bindings == NULL ? 0 : taosArrayGetSize(pSrc->bindings);
  TAOS_CHECK_RETURN(tValidateStreamExtOrigTblReaderCount(count));
  for (int32_t i = 0; i < count; ++i) {
    TAOS_CHECK_RETURN(tValidateSStreamExtOrigTblReaderBinding(taosArrayGet(pSrc->bindings, i)));
  }

  SStreamExtOrigTblReaderReq* pDst = taosMemoryCalloc(1, sizeof(*pDst));
  if (pDst == NULL) {
    return terrno;
  }
  memcpy(pDst, pSrc, sizeof(*pDst));
  pDst->tagCondJson = NULL;
  if (pSrc->tagCondLen > 0) {
    pDst->tagCondJson = taosMemoryMalloc((size_t)pSrc->tagCondLen + 1);
    if (pDst->tagCondJson == NULL) {
      taosMemoryFree(pDst);
      return terrno;
    }
    memcpy(pDst->tagCondJson, pSrc->tagCondJson, pSrc->tagCondLen);
    pDst->tagCondJson[pSrc->tagCondLen] = '\0';
  }
  pDst->bindings = pSrc->bindings == NULL ? NULL : taosArrayDup(pSrc->bindings, NULL);
  if (pSrc->bindings != NULL && pDst->bindings == NULL) {
    taosMemoryFree(pDst->tagCondJson);
    taosMemoryFree(pDst);
    return terrno;
  }
  *ppDst = pDst;
  return TSDB_CODE_SUCCESS;
}

int32_t tCloneSStreamExtOrigTblReaderRsp(const SStreamExtOrigTblReaderRsp* pSrc, SStreamExtOrigTblReaderRsp** ppDst) {
  if (ppDst == NULL) {
    return TSDB_CODE_INVALID_MSG;
  }
  *ppDst = NULL;
  if (pSrc == NULL) {
    return TSDB_CODE_SUCCESS;
  }
  int32_t count = pSrc->results == NULL ? 0 : taosArrayGetSize(pSrc->results);
  TAOS_CHECK_RETURN(tValidateStreamExtOrigTblReaderCount(count));
  TAOS_CHECK_RETURN(tValidateSStreamExtOrigTblReaderIdentity(&pSrc->identity));
  for (int32_t i = 0; i < count; ++i) {
    const SStreamExtOrigTblReaderResult* pResult = taosArrayGet(pSrc->results, i);
    TAOS_CHECK_RETURN(pResult == NULL ? TSDB_CODE_INVALID_MSG
                                      : tValidateSStreamExtOrigTblReaderBinding(&pResult->binding));
  }

  SStreamExtOrigTblReaderRsp* pDst = taosMemoryCalloc(1, sizeof(*pDst));
  if (pDst == NULL) {
    return terrno;
  }
  memcpy(pDst, pSrc, sizeof(*pDst));
  pDst->results = pSrc->results == NULL ? NULL : taosArrayDup(pSrc->results, NULL);
  if (pSrc->results != NULL && pDst->results == NULL) {
    taosMemoryFree(pDst);
    return terrno;
  }
  *ppDst = pDst;
  return TSDB_CODE_SUCCESS;
}

static int32_t tEncodeSStreamExtOrigTblReaderBindings(SEncoder* pEncoder, const SArray* pBindings) {
  int32_t count = pBindings == NULL ? 0 : taosArrayGetSize(pBindings);
  int32_t code = tValidateStreamExtOrigTblReaderCount(count);
  if (code != 0) {
    return code;
  }
  TAOS_CHECK_RETURN(tEncodeI32(pEncoder, count));
  for (int32_t i = 0; i < count; ++i) {
    TAOS_CHECK_RETURN(tEncodeSStreamExtOrigTblReaderBinding(
        pEncoder, (const SStreamExtOrigTblReaderBinding*)taosArrayGet(pBindings, i)));
  }
  return TSDB_CODE_SUCCESS;
}

int32_t tDecodeSStreamExtOrigTblReaderBindings(SDecoder* pDecoder, SArray** ppBindings) {
  if (ppBindings == NULL) {
    return TSDB_CODE_INVALID_MSG;
  }
  *ppBindings = NULL;
  int32_t count = 0;
  TAOS_CHECK_RETURN(tDecodeI32(pDecoder, &count));
  const uint32_t minBindingSize = 3 * sizeof(int64_t) + 2 * sizeof(int32_t) + 4 * sizeof(int8_t) + 2;
  TAOS_CHECK_RETURN(tValidateStreamExtOrigTblReaderWireCount(pDecoder, count, minBindingSize));
  if (count == 0) {
    return TSDB_CODE_SUCCESS;
  }

  SArray* pBindings = taosArrayInit_s(sizeof(SStreamExtOrigTblReaderBinding), count);
  if (pBindings == NULL) {
    return terrno;
  }
  for (int32_t i = 0; i < count; ++i) {
    SStreamExtOrigTblReaderBinding* pBinding = taosArrayGet(pBindings, i);
    int32_t code = tDecodeSStreamExtOrigTblReaderBinding(pDecoder, pBinding);
    if (code != 0) {
      taosArrayDestroy(pBindings);
      return code;
    }
  }
  *ppBindings = pBindings;
  return TSDB_CODE_SUCCESS;
}

int32_t tEncodeSStreamExtOrigTblReaderReq(SEncoder* pEncoder, const SStreamExtOrigTblReaderReq* pReq) {
  if (pReq == NULL) {
    return TSDB_CODE_INVALID_MSG;
  }
  int32_t code = 0;
  int32_t lino = 0;
  TAOS_CHECK_EXIT(tValidateSStreamExtOrigTblReaderTagCond(pReq));
  TAOS_CHECK_EXIT(tEncodeI64(pEncoder, pReq->registryEntryId));
  TAOS_CHECK_EXIT(tEncodeI64(pEncoder, pReq->deploymentGeneration));
  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, pReq->protocolVersion));
  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, pReq->capabilities));
  TAOS_CHECK_EXIT(tEncodeI8(pEncoder, pReq->sourceType));
  TAOS_CHECK_EXIT(tEncodeI64(pEncoder, pReq->sourceConfigVersion));
  TAOS_CHECK_EXIT(tEncodeStreamExtOrigTblReaderString(pEncoder, pReq->identity.sourceName,
                                                       sizeof(pReq->identity.sourceName)));
  TAOS_CHECK_EXIT(tEncodeStreamExtOrigTblReaderString(pEncoder, pReq->identity.dbName,
                                                       sizeof(pReq->identity.dbName)));
  TAOS_CHECK_EXIT(tEncodeStreamExtOrigTblReaderString(pEncoder, pReq->identity.schemaName,
                                                       sizeof(pReq->identity.schemaName)));
  TAOS_CHECK_EXIT(tEncodeStreamExtOrigTblReaderString(pEncoder, pReq->identity.tableName,
                                                       sizeof(pReq->identity.tableName)));
  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, pReq->tagCondLen));
  if (pReq->tagCondLen > 0) {
    TAOS_CHECK_EXIT(tEncodeBinary(pEncoder, (const uint8_t*)pReq->tagCondJson, pReq->tagCondLen));
  }
  TAOS_CHECK_EXIT(tEncodeSStreamExtOrigTblReaderBindings(pEncoder, pReq->bindings));
_exit:
  return code;
}

int32_t tDecodeSStreamExtOrigTblReaderReq(SDecoder* pDecoder, SStreamExtOrigTblReaderReq* pReq) {
  if (pReq == NULL) {
    return TSDB_CODE_INVALID_MSG;
  }
  int32_t code = 0;
  int32_t lino = 0;
  uint8_t* pTagCond = NULL;
  uint32_t tagCondLen = 0;
  TAOS_CHECK_EXIT(tDecodeI64(pDecoder, &pReq->registryEntryId));
  TAOS_CHECK_EXIT(tDecodeI64(pDecoder, &pReq->deploymentGeneration));
  TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &pReq->protocolVersion));
  if (pReq->protocolVersion != STREAM_EXT_ORIGTBL_READER_PROTOCOL_VERSION) {
    uError("unsupported external original reader protocol version:%d, expected:%d, registry:%" PRId64,
           pReq->protocolVersion, STREAM_EXT_ORIGTBL_READER_PROTOCOL_VERSION, pReq->registryEntryId);
    code = TSDB_CODE_INVALID_MSG;
    goto _exit;
  }
  TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &pReq->capabilities));
  TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &pReq->sourceType));
  TAOS_CHECK_EXIT(tDecodeI64(pDecoder, &pReq->sourceConfigVersion));
  TAOS_CHECK_EXIT(tDecodeStreamExtOrigTblReaderString(pDecoder, pReq->identity.sourceName,
                                                       sizeof(pReq->identity.sourceName)));
  TAOS_CHECK_EXIT(tDecodeStreamExtOrigTblReaderString(pDecoder, pReq->identity.dbName,
                                                       sizeof(pReq->identity.dbName)));
  TAOS_CHECK_EXIT(tDecodeStreamExtOrigTblReaderString(pDecoder, pReq->identity.schemaName,
                                                       sizeof(pReq->identity.schemaName)));
  TAOS_CHECK_EXIT(tDecodeStreamExtOrigTblReaderString(pDecoder, pReq->identity.tableName,
                                                       sizeof(pReq->identity.tableName)));
  TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &pReq->tagCondLen));
  if (pReq->tagCondLen < 0 || pReq->tagCondLen > STREAM_EXT_SOURCE_IDENTITY_MAX_TAG_COND_LEN) {
    code = TSDB_CODE_INVALID_MSG;
    goto _exit;
  }
  if (pReq->tagCondLen > 0) {
    TAOS_CHECK_EXIT(tDecodeBinary(pDecoder, &pTagCond, &tagCondLen));
    if ((int32_t)tagCondLen != pReq->tagCondLen) {
      code = TSDB_CODE_INVALID_MSG;
      goto _exit;
    }
    pReq->tagCondJson = taosMemoryMalloc((size_t)pReq->tagCondLen + 1);
    if (pReq->tagCondJson == NULL) {
      code = terrno;
      goto _exit;
    }
    memcpy(pReq->tagCondJson, pTagCond, pReq->tagCondLen);
    pReq->tagCondJson[pReq->tagCondLen] = '\0';
  }
  TAOS_CHECK_EXIT(tDecodeSStreamExtOrigTblReaderBindings(pDecoder, &pReq->bindings));
_exit:
  if (code != 0) {
    tFreeSStreamExtOrigTblReaderReq(pReq);
  }
  return code;
}

int32_t tEncodeSStreamExtOrigTblReaderRsp(SEncoder* pEncoder, const SStreamExtOrigTblReaderRsp* pRsp) {
  if (pRsp == NULL) {
    return TSDB_CODE_INVALID_MSG;
  }
  int32_t count = pRsp->results == NULL ? 0 : taosArrayGetSize(pRsp->results);
  int32_t code = tValidateStreamExtOrigTblReaderCount(count);
  if (code != 0) {
    return code;
  }
  TAOS_CHECK_RETURN(tEncodeI64(pEncoder, pRsp->registryEntryId));
  TAOS_CHECK_RETURN(tEncodeI64(pEncoder, pRsp->deploymentGeneration));
  TAOS_CHECK_RETURN(tEncodeI32(pEncoder, pRsp->protocolVersion));
  TAOS_CHECK_RETURN(tEncodeI32(pEncoder, pRsp->capabilities));
  TAOS_CHECK_RETURN(tValidateSStreamExtOrigTblReaderIdentity(&pRsp->identity));
  TAOS_CHECK_RETURN(tEncodeStreamExtOrigTblReaderString(pEncoder, pRsp->identity.sourceName,
                                                         sizeof(pRsp->identity.sourceName)));
  TAOS_CHECK_RETURN(tEncodeStreamExtOrigTblReaderString(pEncoder, pRsp->identity.dbName,
                                                         sizeof(pRsp->identity.dbName)));
  TAOS_CHECK_RETURN(tEncodeStreamExtOrigTblReaderString(pEncoder, pRsp->identity.schemaName,
                                                         sizeof(pRsp->identity.schemaName)));
  TAOS_CHECK_RETURN(tEncodeStreamExtOrigTblReaderString(pEncoder, pRsp->identity.tableName,
                                                         sizeof(pRsp->identity.tableName)));
  TAOS_CHECK_RETURN(tEncodeSStreamTaskAddr(pEncoder, &pRsp->readerTaskAddr));
  TAOS_CHECK_RETURN(tEncodeI32(pEncoder, pRsp->acceptedTriggerBindingCount));
  TAOS_CHECK_RETURN(tEncodeI32(pEncoder, pRsp->acceptedCalcBindingCount));
  TAOS_CHECK_RETURN(tEncodeI32(pEncoder, pRsp->code));
  TAOS_CHECK_RETURN(tEncodeI32(pEncoder, count));
  for (int32_t i = 0; i < count; ++i) {
    const SStreamExtOrigTblReaderResult* pResult = taosArrayGet(pRsp->results, i);
    TAOS_CHECK_RETURN(tEncodeSStreamExtOrigTblReaderBinding(pEncoder, &pResult->binding));
    TAOS_CHECK_RETURN(tEncodeI8(pEncoder, pResult->actualType));
    TAOS_CHECK_RETURN(tEncodeI32(pEncoder, pResult->code));
  }
  return TSDB_CODE_SUCCESS;
}

int32_t tDecodeSStreamExtOrigTblReaderRsp(SDecoder* pDecoder, SStreamExtOrigTblReaderRsp* pRsp) {
  if (pRsp == NULL) {
    return TSDB_CODE_INVALID_MSG;
  }
  int32_t count = 0;
  TAOS_CHECK_RETURN(tDecodeI64(pDecoder, &pRsp->registryEntryId));
  TAOS_CHECK_RETURN(tDecodeI64(pDecoder, &pRsp->deploymentGeneration));
  TAOS_CHECK_RETURN(tDecodeI32(pDecoder, &pRsp->protocolVersion));
  if (pRsp->protocolVersion != STREAM_EXT_ORIGTBL_READER_PROTOCOL_VERSION) {
    uError("unsupported external original reader response protocol version:%d, expected:%d, registry:%" PRId64,
           pRsp->protocolVersion, STREAM_EXT_ORIGTBL_READER_PROTOCOL_VERSION, pRsp->registryEntryId);
    return TSDB_CODE_INVALID_MSG;
  }
  TAOS_CHECK_RETURN(tDecodeI32(pDecoder, &pRsp->capabilities));
  TAOS_CHECK_RETURN(tDecodeStreamExtOrigTblReaderString(pDecoder, pRsp->identity.sourceName,
                                                         sizeof(pRsp->identity.sourceName)));
  TAOS_CHECK_RETURN(tDecodeStreamExtOrigTblReaderString(pDecoder, pRsp->identity.dbName,
                                                         sizeof(pRsp->identity.dbName)));
  TAOS_CHECK_RETURN(tDecodeStreamExtOrigTblReaderString(pDecoder, pRsp->identity.schemaName,
                                                         sizeof(pRsp->identity.schemaName)));
  TAOS_CHECK_RETURN(tDecodeStreamExtOrigTblReaderString(pDecoder, pRsp->identity.tableName,
                                                         sizeof(pRsp->identity.tableName)));
  TAOS_CHECK_RETURN(tDecodeSStreamTaskAddr(pDecoder, &pRsp->readerTaskAddr));
  TAOS_CHECK_RETURN(tDecodeI32(pDecoder, &pRsp->acceptedTriggerBindingCount));
  TAOS_CHECK_RETURN(tDecodeI32(pDecoder, &pRsp->acceptedCalcBindingCount));
  TAOS_CHECK_RETURN(tDecodeI32(pDecoder, &pRsp->code));
  TAOS_CHECK_RETURN(tDecodeI32(pDecoder, &count));
  const uint32_t minResultSize = 3 * sizeof(int64_t) + 3 * sizeof(int32_t) + 5 * sizeof(int8_t) + 2;
  TAOS_CHECK_RETURN(tValidateStreamExtOrigTblReaderWireCount(pDecoder, count, minResultSize));
  if (count == 0) {
    // Zero bindings is a valid SERIES-bound reader (the stream projection may
    // reference no external column, e.g. COUNT(*) over %%trows).  Keep the
    // decoded results non-NULL to mirror the encoder, which always serialises
    // a (possibly empty) results array; the trigger validates results != NULL.
    pRsp->results = taosArrayInit(0, sizeof(SStreamExtOrigTblReaderResult));
    if (pRsp->results == NULL) {
      return terrno;
    }
    return TSDB_CODE_SUCCESS;
  }
  pRsp->results = taosArrayInit_s(sizeof(SStreamExtOrigTblReaderResult), count);
  if (pRsp->results == NULL) {
    return terrno;
  }
  for (int32_t i = 0; i < count; ++i) {
    SStreamExtOrigTblReaderResult* pResult = taosArrayGet(pRsp->results, i);
    int32_t code = tDecodeSStreamExtOrigTblReaderBinding(pDecoder, &pResult->binding);
    if (code == 0) {
      code = tDecodeI8(pDecoder, &pResult->actualType);
    }
    if (code == 0) {
      code = tDecodeI32(pDecoder, &pResult->code);
    }
    if (code != 0) {
      tFreeSStreamExtOrigTblReaderRsp(pRsp);
      return code;
    }
  }
  return TSDB_CODE_SUCCESS;
}

int32_t tEncodeSStreamMgmtReq(SEncoder* pEncoder, const SStreamMgmtReq* pReq) {
  int32_t code = 0;
  int32_t lino = 0;
  TAOS_CHECK_EXIT(tEncodeI64(pEncoder, pReq->reqId));
  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, pReq->type));
  switch (pReq->type) {
    case STREAM_MGMT_REQ_TRIGGER_ORIGTBL_READER: {
      if (pReq->cont.pReqs) {
        int32_t num = taosArrayGetSize(pReq->cont.pReqs);
        TAOS_CHECK_EXIT(tEncodeI32(pEncoder, num));
        for (int32_t i = 0; i < num; ++i) {
          SStreamDbTableName* pName = taosArrayGet(pReq->cont.pReqs, i);
          TAOS_CHECK_EXIT(tEncodeCStrWithLen(pEncoder, pName->dbFName, strlen(pName->dbFName)));
          TAOS_CHECK_EXIT(tEncodeCStrWithLen(pEncoder, pName->tbName, strlen(pName->tbName)));
        }
      } else {
        TAOS_CHECK_EXIT(tEncodeI32(pEncoder, 0));
      }
      break;
    }
    case STREAM_MGMT_REQ_RUNNER_ORIGTBL_READER: {
      if (pReq->cont.pReqs) {
        int32_t num = taosArrayGetSize(pReq->cont.pReqs);
        TAOS_CHECK_EXIT(tEncodeI32(pEncoder, num));
        for (int32_t i = 0; i < num; ++i) {
          SStreamOReaderDeployReq* pDeploy = taosArrayGet(pReq->cont.pReqs, i);
          int32_t vgIdNum = taosArrayGetSize(pDeploy->vgIds);
          TAOS_CHECK_EXIT(tEncodeI32(pEncoder, pDeploy->execId));
          TAOS_CHECK_EXIT(tEncodeI64(pEncoder, pDeploy->uid));
          TAOS_CHECK_EXIT(tEncodeI32(pEncoder, vgIdNum));
          for (int32_t n = 0; n < vgIdNum; ++n) {
            TAOS_CHECK_EXIT(tEncodeI32(pEncoder, *(int32_t*)taosArrayGet(pDeploy->vgIds, n)));
          }
        }
      } else {
        TAOS_CHECK_EXIT(tEncodeI32(pEncoder, 0));
      }
      break;
    }
    case STREAM_MGMT_REQ_TRIGGER_EXT_ORIGTBL_READER:
      TAOS_CHECK_EXIT(tEncodeSStreamExtOrigTblReaderReq(pEncoder, pReq->cont.pExtOrigTblReader));
      break;
    case STREAM_MGMT_REQ_TRIGGER_EXT_SOURCE_IDENTITY:
      TAOS_CHECK_EXIT(tEncodeSStreamExtSourceIdentityReq(pEncoder, pReq->cont.pExtSourceIdentity));
      break;
    case STREAM_MGMT_REQ_TRIGGER_MIXED_ORIGTBL_READER: {
      int32_t internalNum = pReq->cont.pReqs == NULL ? 0 : taosArrayGetSize(pReq->cont.pReqs);
      int32_t externalNum = pReq->cont.pExtOrigTblReaders == NULL ? 0 : taosArrayGetSize(pReq->cont.pExtOrigTblReaders);
      TAOS_CHECK_EXIT(tValidateStreamInternalReaderCount(internalNum));
      TAOS_CHECK_EXIT(tEncodeI32(pEncoder, internalNum));
      for (int32_t i = 0; i < internalNum; ++i) {
        SStreamDbTableName* pName = taosArrayGet(pReq->cont.pReqs, i);
        TAOS_CHECK_EXIT(tEncodeCStrWithLen(pEncoder, pName->dbFName, strlen(pName->dbFName)));
        TAOS_CHECK_EXIT(tEncodeCStrWithLen(pEncoder, pName->tbName, strlen(pName->tbName)));
      }
      TAOS_CHECK_EXIT(tEncodeI32(pEncoder, externalNum));
      for (int32_t i = 0; i < externalNum; ++i) {
        TAOS_CHECK_EXIT(tEncodeSStreamExtOrigTblReaderReq(pEncoder, taosArrayGet(pReq->cont.pExtOrigTblReaders, i)));
      }
      break;
    }
    default:
      code = TSDB_CODE_STREAM_INVALID_TASK_TYPE;
      break;
  }

_exit:

  return code;
}

void tFreeRunnerOReaderDeployReq(void* param) {
  SStreamOReaderDeployReq* pReq = (SStreamOReaderDeployReq*)param;
  if (pReq) {
    taosArrayDestroy(pReq->vgIds);
  }
}

void tFreeSStreamMgmtReq(SStreamMgmtReq* pReq) {
  if (NULL == pReq) {
    return;
  }

  switch (pReq->type) {
    case STREAM_MGMT_REQ_TRIGGER_ORIGTBL_READER:
      taosArrayDestroy(pReq->cont.pReqs);
      break;
    case STREAM_MGMT_REQ_RUNNER_ORIGTBL_READER:
      taosArrayDestroyEx(pReq->cont.pReqs, tFreeRunnerOReaderDeployReq);
      break;
    case STREAM_MGMT_REQ_TRIGGER_EXT_ORIGTBL_READER:
      tFreeSStreamExtOrigTblReaderReq(pReq->cont.pExtOrigTblReader);
      taosMemoryFree(pReq->cont.pExtOrigTblReader);
      pReq->cont.pExtOrigTblReader = NULL;
      break;
    case STREAM_MGMT_REQ_TRIGGER_EXT_SOURCE_IDENTITY:
      tFreeSStreamExtSourceIdentityReq(pReq->cont.pExtSourceIdentity);
      taosMemoryFree(pReq->cont.pExtSourceIdentity);
      pReq->cont.pExtSourceIdentity = NULL;
      break;
    case STREAM_MGMT_REQ_TRIGGER_MIXED_ORIGTBL_READER:
      taosArrayDestroy(pReq->cont.pReqs);
      taosArrayDestroyEx(pReq->cont.pExtOrigTblReaders, (FDelete)tFreeSStreamExtOrigTblReaderReq);
      pReq->cont.pReqs = NULL;
      pReq->cont.pExtOrigTblReaders = NULL;
      break;
    default:
      break;
  }
}


int32_t tCloneSStreamMgmtReq(SStreamMgmtReq* pSrc, SStreamMgmtReq** ppDst) {
  *ppDst = NULL;

  if (NULL == pSrc) {
    return TSDB_CODE_SUCCESS;
  }

  int32_t code = 0, lino = 0;
  *ppDst = taosMemoryCalloc(1, sizeof(SStreamMgmtReq));
  TSDB_CHECK_NULL(*ppDst, code, lino, _exit, terrno);

  memcpy(*ppDst, pSrc, sizeof(*pSrc));
  // The request payload contains owning pointers. Clear them before any deep
  // copy so failure cleanup can never release memory still owned by pSrc.
  (*ppDst)->cont.pReqs = NULL;
  (*ppDst)->cont.pExtOrigTblReaders = NULL;
  if (pSrc->type == STREAM_MGMT_REQ_TRIGGER_EXT_ORIGTBL_READER) {
    (*ppDst)->cont.pExtOrigTblReader = NULL;
    code = tCloneSStreamExtOrigTblReaderReq(pSrc->cont.pExtOrigTblReader, &(*ppDst)->cont.pExtOrigTblReader);
  } else if (pSrc->type == STREAM_MGMT_REQ_TRIGGER_EXT_SOURCE_IDENTITY) {
    (*ppDst)->cont.pExtSourceIdentity = NULL;
    code = tCloneSStreamExtSourceIdentityReq(pSrc->cont.pExtSourceIdentity, &(*ppDst)->cont.pExtSourceIdentity);
  }
  if (code == 0 && pSrc->type == STREAM_MGMT_REQ_TRIGGER_MIXED_ORIGTBL_READER) {
    int32_t extNum = pSrc->cont.pExtOrigTblReaders == NULL ? 0 : taosArrayGetSize(pSrc->cont.pExtOrigTblReaders);
    (*ppDst)->cont.pReqs = pSrc->cont.pReqs == NULL ? NULL : taosArrayDup(pSrc->cont.pReqs, NULL);
    if (pSrc->cont.pReqs != NULL && (*ppDst)->cont.pReqs == NULL) code = terrno;
    if (code == 0 && extNum > 0) {
      (*ppDst)->cont.pExtOrigTblReaders = taosArrayInit(extNum, sizeof(SStreamExtOrigTblReaderReq));
      if ((*ppDst)->cont.pExtOrigTblReaders == NULL) code = terrno;
    }
    for (int32_t i = 0; code == 0 && i < extNum; ++i) {
      SStreamExtOrigTblReaderReq* pClone = NULL;
      code = tCloneSStreamExtOrigTblReaderReq(taosArrayGet(pSrc->cont.pExtOrigTblReaders, i), &pClone);
      if (code == 0) {
        if (taosArrayPush((*ppDst)->cont.pExtOrigTblReaders, pClone) == NULL) {
          code = terrno;
        } else {
          // Transfer nested allocations to the structure copied into the destination array.
          pClone->tagCondJson = NULL;
          pClone->bindings = NULL;
        }
      }
      if (pClone != NULL) {
        tFreeSStreamExtOrigTblReaderReq(pClone);
        taosMemoryFree(pClone);
      }
    }
  }
  if (code == 0 && pSrc->type != STREAM_MGMT_REQ_TRIGGER_MIXED_ORIGTBL_READER && pSrc->cont.pReqs) {
    switch (pSrc->type) {
      case STREAM_MGMT_REQ_TRIGGER_ORIGTBL_READER:
        (*ppDst)->cont.pReqs = taosArrayDup(pSrc->cont.pReqs, NULL);
        TSDB_CHECK_NULL((*ppDst)->cont.pReqs, code, lino, _exit, terrno);
        break;
      case STREAM_MGMT_REQ_RUNNER_ORIGTBL_READER: {
        int32_t reqNum = taosArrayGetSize(pSrc->cont.pReqs);
        (*ppDst)->cont.pReqs = taosArrayInit_s(sizeof(SStreamOReaderDeployReq), reqNum);
        TSDB_CHECK_NULL((*ppDst)->cont.pReqs, code, lino, _exit, terrno);
        for (int32_t i = 0; i < reqNum; ++i) {
          SStreamOReaderDeployReq* pNew = taosArrayGet((*ppDst)->cont.pReqs, i);
          SStreamOReaderDeployReq* pReq = taosArrayGet(pSrc->cont.pReqs, i);
          pNew->vgIds = taosArrayDup(pReq->vgIds, NULL);
          TSDB_CHECK_NULL(pNew->vgIds, code, lino, _exit, terrno);
          pNew->execId = pReq->execId;
          pNew->uid = pReq->uid;
        }
        break;
      }
      default:
        break;
    }
  }

_exit:

  if (code) {
    tFreeSStreamMgmtReq(*ppDst);
    taosMemoryFreeClear(*ppDst);
    uError("%s failed at line %d since %s", __FUNCTION__, lino, tstrerror(code));
  }
  
  return code;
}


int32_t tDecodeSStreamMgmtReq(SDecoder* pDecoder, SStreamMgmtReq* pReq) {
  int32_t code = 0;
  int32_t lino = 0;

  TAOS_CHECK_EXIT(tDecodeI64(pDecoder, &pReq->reqId));
  TAOS_CHECK_EXIT(tDecodeI32(pDecoder, (int32_t*)&pReq->type));
  switch (pReq->type) {
    case STREAM_MGMT_REQ_TRIGGER_ORIGTBL_READER: {
      int32_t num = 0;
      TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &num));
      if (num > 0) {
        pReq->cont.pReqs = taosArrayInit(num, sizeof(SStreamDbTableName));
        TSDB_CHECK_NULL(pReq->cont.pReqs, code, lino, _exit, terrno);
        for (int32_t i = 0; i < num; ++i) {
          SStreamDbTableName* p = taosArrayReserve(pReq->cont.pReqs, 1);
          TAOS_CHECK_EXIT(tDecodeCStrToFixed(pDecoder, p->dbFName, sizeof(p->dbFName)));
          TAOS_CHECK_EXIT(tDecodeCStrToFixed(pDecoder, p->tbName, sizeof(p->tbName)));
        }
      }
      break;
    }
    case STREAM_MGMT_REQ_RUNNER_ORIGTBL_READER: {
      int32_t num = 0, vgIdNum = 0;
      TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &num));
      if (num > 0) {
        pReq->cont.pReqs = taosArrayInit_s(sizeof(SStreamOReaderDeployReq), num);
        TSDB_CHECK_NULL(pReq->cont.pReqs, code, lino, _exit, terrno);
        for (int32_t i = 0; i < num; ++i) {
          SStreamOReaderDeployReq* p = taosArrayGet(pReq->cont.pReqs, i);
          TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &p->execId));
          TAOS_CHECK_EXIT(tDecodeI64(pDecoder, &p->uid));
          TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &vgIdNum));
          if (vgIdNum > 0) {
            p->vgIds = taosArrayInit_s(sizeof(int32_t), vgIdNum);
            TSDB_CHECK_NULL(p->vgIds, code, lino, _exit, terrno);
          }
          for (int32_t n = 0; n < vgIdNum; ++n) {
            int32_t* vgId = taosArrayGet(p->vgIds, n);
            TAOS_CHECK_EXIT(tDecodeI32(pDecoder, vgId));
          }
        }
      }
      break;
    }
    case STREAM_MGMT_REQ_TRIGGER_EXT_ORIGTBL_READER: {
      pReq->cont.pExtOrigTblReader = taosMemoryCalloc(1, sizeof(SStreamExtOrigTblReaderReq));
      TSDB_CHECK_NULL(pReq->cont.pExtOrigTblReader, code, lino, _exit, terrno);
      TAOS_CHECK_EXIT(tDecodeSStreamExtOrigTblReaderReq(pDecoder, pReq->cont.pExtOrigTblReader));
      break;
    }
    case STREAM_MGMT_REQ_TRIGGER_EXT_SOURCE_IDENTITY: {
      pReq->cont.pExtSourceIdentity = taosMemoryCalloc(1, sizeof(SStreamExtSourceIdentityReq));
      TSDB_CHECK_NULL(pReq->cont.pExtSourceIdentity, code, lino, _exit, terrno);
      TAOS_CHECK_EXIT(tDecodeSStreamExtSourceIdentityReq(pDecoder, pReq->cont.pExtSourceIdentity));
      break;
    }
    case STREAM_MGMT_REQ_TRIGGER_MIXED_ORIGTBL_READER: {
      int32_t internalNum = 0, externalNum = 0;
      TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &internalNum));
      TAOS_CHECK_EXIT(tValidateStreamInternalReaderCount(internalNum));
      uint32_t remainingBytes = pDecoder->size - pDecoder->pos;
      if (remainingBytes < sizeof(int32_t) || internalNum > (remainingBytes - sizeof(int32_t)) / 4) {
        uError("truncated mixed original reader request, count:%d, remainingBytes:%u", internalNum, remainingBytes);
        code = TSDB_CODE_INVALID_MSG;
        goto _exit;
      }
      if (internalNum > 0) {
        pReq->cont.pReqs = taosArrayInit_s(sizeof(SStreamDbTableName), internalNum);
        TSDB_CHECK_NULL(pReq->cont.pReqs, code, lino, _exit, terrno);
      }
      for (int32_t i = 0; i < internalNum; ++i) {
        SStreamDbTableName* pName = taosArrayGet(pReq->cont.pReqs, i);
        TAOS_CHECK_EXIT(tDecodeCStrToFixed(pDecoder, pName->dbFName, sizeof(pName->dbFName)));
        TAOS_CHECK_EXIT(tDecodeCStrToFixed(pDecoder, pName->tbName, sizeof(pName->tbName)));
      }
      TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &externalNum));
      if (externalNum > TSDB_MAX_MSG_SIZE / (int32_t)sizeof(SStreamExtOrigTblReaderReq)) {
        uError("invalid external reader request count:%d", externalNum);
        code = TSDB_CODE_INVALID_MSG;
        goto _exit;
      }
      const uint32_t minRequestSize = 3 * sizeof(int64_t) + 4 * sizeof(int32_t) + sizeof(int8_t) + 8;
      TAOS_CHECK_EXIT(tValidateStreamExtOrigTblReaderWireCount(pDecoder, externalNum, minRequestSize));
      if (externalNum > 0) {
        pReq->cont.pExtOrigTblReaders = taosArrayInit_s(sizeof(SStreamExtOrigTblReaderReq), externalNum);
        TSDB_CHECK_NULL(pReq->cont.pExtOrigTblReaders, code, lino, _exit, terrno);
      }
      for (int32_t i = 0; i < externalNum; ++i) {
        TAOS_CHECK_EXIT(tDecodeSStreamExtOrigTblReaderReq(pDecoder, taosArrayGet(pReq->cont.pExtOrigTblReaders, i)));
      }
      break;
    }
    default:
      code = TSDB_CODE_STREAM_INVALID_TASK_TYPE;
      break;
  }

_exit:

  return code;  
}

// Older nodes reject aligned deployments in the common header before installing the task.
#define STREAM_WIRE_ALIGNED_READER_DEPLOY INT32_C(0x41524452)
#define STREAM_WIRE_ALIGNED_TRIGGER_DEPLOY INT32_C(0x41545247)
#define STREAM_WIRE_ALIGNED_RUNNER_DEPLOY  INT32_C(0x4152554E)
// A peer that cannot enforce the checkpoint floor must reject this deployment before installing it.
#define STREAM_WIRE_RELOADED_TRIGGER_DEPLOY INT32_C(0x52545247)

static int32_t tEncodeStreamTaskHeader(SEncoder* pEncoder, const SStreamTask* pTask, int32_t wireType) {
  int32_t code = 0;
  int32_t lino;

  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, wireType));
  TAOS_CHECK_EXIT(tEncodeI64(pEncoder, pTask->streamId));
  TAOS_CHECK_EXIT(tEncodeI64(pEncoder, pTask->taskId));

  TAOS_CHECK_EXIT(tEncodeI64(pEncoder, pTask->flags));
  TAOS_CHECK_EXIT(tEncodeI64(pEncoder, pTask->seriousId));
  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, pTask->deployId));
  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, pTask->nodeId));
  // SKIP SESSIONID
  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, pTask->taskIdx));
  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, pTask->status));
  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, pTask->detailStatus));
  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, pTask->errorCode));
  if (pTask->pMgmtReq) {
    TAOS_CHECK_EXIT(tEncodeI32(pEncoder, 1));
    TAOS_CHECK_EXIT(tEncodeSStreamMgmtReq(pEncoder, pTask->pMgmtReq));
  } else {
    TAOS_CHECK_EXIT(tEncodeI32(pEncoder, 0));
  }

_exit:

  return code;
}

int32_t tEncodeStreamTask(SEncoder* pEncoder, const SStreamTask* pTask) {
  return tEncodeStreamTaskHeader(pEncoder, pTask, pTask->type);
}

static int32_t tDecodeStreamTaskHeader(SDecoder* pDecoder, SStreamTask* pTask, int32_t* deploymentType) {
  int32_t code = 0;
  int32_t lino;

  int32_t wireType = 0;
  TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &wireType));
  if (deploymentType) {
    *deploymentType = wireType;
    if (wireType == STREAM_WIRE_ALIGNED_READER_DEPLOY) wireType = STREAM_READER_TASK;
    if (wireType == STREAM_WIRE_ALIGNED_TRIGGER_DEPLOY) wireType = STREAM_TRIGGER_TASK;
    if (wireType == STREAM_WIRE_RELOADED_TRIGGER_DEPLOY) wireType = STREAM_TRIGGER_TASK;
    if (wireType == STREAM_WIRE_ALIGNED_RUNNER_DEPLOY) wireType = STREAM_RUNNER_TASK;
  }
  pTask->type = (EStreamTaskType)wireType;
  TAOS_CHECK_EXIT(tDecodeI64(pDecoder, &pTask->streamId));
  TAOS_CHECK_EXIT(tDecodeI64(pDecoder, &pTask->taskId));
  
  TAOS_CHECK_EXIT(tDecodeI64(pDecoder, &pTask->flags));
  TAOS_CHECK_EXIT(tDecodeI64(pDecoder, &pTask->seriousId));
  TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &pTask->deployId));
  TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &pTask->nodeId));
  // SKIP SESSIONID
  TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &pTask->taskIdx));
  TAOS_CHECK_EXIT(tDecodeI32(pDecoder, (int32_t*)&pTask->status));
  // Wire-supplied type/status are later used as indices into the static
  // gStreamTaskTypeStr / gStreamStatusStr tables (logging macros and SHOW STREAM
  // TASKS). Reject the message immediately if either is out of its enum range so
  // that no downstream code ever indexes the tables with an attacker-controlled
  // value (CWE-129). This is the single decode point for every stream task
  // message (heartbeat, task start/undeploy/deploy, mgmt response).
  if (pTask->type < STREAM_READER_TASK || pTask->type > STREAM_RUNNER_TASK) {
    terrno = TSDB_CODE_MSG_DECODE_ERROR;
    code = TSDB_CODE_MSG_DECODE_ERROR;
    goto _exit;
  }
  if (pTask->status < STREAM_STATUS_UNDEPLOYED || pTask->status > STREAM_STATUS_DROPPING) {
    terrno = TSDB_CODE_MSG_DECODE_ERROR;
    code = TSDB_CODE_MSG_DECODE_ERROR;
    goto _exit;
  }
  TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &pTask->detailStatus));
  TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &pTask->errorCode));
  int32_t req = 0;
  TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &req));
  if (req) {
    pTask->pMgmtReq = taosMemoryCalloc(1, sizeof(SStreamMgmtReq));
    TSDB_CHECK_NULL(pTask->pMgmtReq, code, lino, _exit, terrno);
    TAOS_CHECK_EXIT(tDecodeSStreamMgmtReq(pDecoder, pTask->pMgmtReq));
  }

_exit:

  return code;
}

int32_t tDecodeStreamTask(SDecoder* pDecoder, SStreamTask* pTask) {
  return tDecodeStreamTaskHeader(pDecoder, pTask, NULL);
}

int32_t tEncodeSSTriggerRecalcProgress(SEncoder* pEncoder, const SSTriggerRecalcProgress* pProgress) {
  int32_t code = 0;
  int32_t lino;

  TAOS_CHECK_EXIT(tEncodeI64(pEncoder, pProgress->recalcId));
  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, pProgress->progress));
  TAOS_CHECK_EXIT(tEncodeI64(pEncoder, pProgress->start));
  TAOS_CHECK_EXIT(tEncodeI64(pEncoder, pProgress->end));

_exit:

  return code;
}

int32_t tDecodeSSTriggerRecalcProgress(SDecoder* pDecoder, SSTriggerRecalcProgress* pProgress) {
  int32_t code = 0;
  int32_t lino;

  TAOS_CHECK_EXIT(tDecodeI64(pDecoder, &pProgress->recalcId));
  TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &pProgress->progress));
  TAOS_CHECK_EXIT(tDecodeI64(pDecoder, &pProgress->start));
  TAOS_CHECK_EXIT(tDecodeI64(pDecoder, &pProgress->end));

_exit:

  return code;
}


int32_t tEncodeSSTriggerRuntimeStatus(SEncoder* pEncoder, const SSTriggerRuntimeStatus* pStatus) {
  int32_t code = 0;
  int32_t lino;

  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, pStatus->autoRecalcNum));
  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, pStatus->realtimeSessionNum));
  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, pStatus->historySessionNum));
  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, pStatus->recalcSessionNum));
  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, pStatus->histroyProgress));

  int32_t recalcNum = (int32_t)taosArrayGetSize(pStatus->userRecalcs);
  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, recalcNum));
  for (int32_t i = 0; i < recalcNum; ++i) {
    SSTriggerRecalcProgress* pProgress = taosArrayGet(pStatus->userRecalcs, i);
    TAOS_CHECK_EXIT(tEncodeSSTriggerRecalcProgress(pEncoder, pProgress));
  }

_exit:

  return code;
}

int32_t tDecodeSSTriggerRuntimeStatus(SDecoder* pDecoder, SSTriggerRuntimeStatus* pStatus) {
  int32_t code = 0;
  int32_t lino;

  TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &pStatus->autoRecalcNum));
  TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &pStatus->realtimeSessionNum));
  TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &pStatus->historySessionNum));
  TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &pStatus->recalcSessionNum));
  TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &pStatus->histroyProgress));

  int32_t recalcNum = 0;
  TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &recalcNum));
  if (recalcNum > 0) {
    pStatus->userRecalcs = taosArrayInit_s(sizeof(SSTriggerRecalcProgress), recalcNum);
    if (NULL == pStatus->userRecalcs) {
      code = terrno;
      goto _exit;
    }
  }

  for (int32_t i = 0; i < recalcNum; ++i) {
    SSTriggerRecalcProgress* pProgress = taosArrayGet(pStatus->userRecalcs, i);
    TAOS_CHECK_EXIT(tDecodeSSTriggerRecalcProgress(pDecoder, pProgress));
  }

_exit:

  return code;
}

#define STREAM_HB_METRICS_FIXED_PAYLOAD_SIZE \
  (sizeof(uint64_t) * 7 + sizeof(int8_t) * 2 + sizeof(int64_t) + sizeof(int32_t) * 2)
#define STREAM_HB_RECALC_WIRE_SIZE          (sizeof(int64_t) * 3 + sizeof(int32_t) * 2)
#define STREAM_HB_METRICS_ENTRY_HEADER_SIZE (sizeof(int32_t) * 2 + sizeof(int64_t) * 3)
#define STREAM_HB_RECALC_DETAIL_MIN_WIRE_SIZE (sizeof(int64_t) + sizeof(int32_t) * 2 + sizeof(uint8_t))

static bool tStreamRecalcDetailValid(const SStreamRecalcDetail* pDetail) {
  return pDetail != NULL && pDetail->recalcId != 0 && pDetail->retryOrdinal >= 0 &&
         pDetail->retryOrdinal <= STREAM_RECALC_MAX_ATTEMPT_ORDINAL &&
         !((pDetail->errorCode == 0 && pDetail->errorText != NULL && pDetail->errorText[0] != 0) ||
           (pDetail->errorCode != 0 &&
            (pDetail->errorText == NULL || strcmp(pDetail->errorText, tstrerror(pDetail->errorCode)) != 0)));
}

static int32_t tGetStreamRecalcDetailsSize(const SArray* pDetails, int32_t* pSize) {
  int32_t  code = 0;
  int32_t  lino = 0;
  size_t   detailNum = taosArrayGetSize(pDetails);
  uint64_t detailSize = sizeof(int32_t);
  if (detailNum > INT32_MAX ||
      detailNum > (INT32_MAX - (int32_t)sizeof(int32_t)) / STREAM_HB_RECALC_DETAIL_MIN_WIRE_SIZE) {
    TAOS_CHECK_EXIT(TSDB_CODE_OUT_OF_RANGE);
  }

  for (int32_t i = 0; i < (int32_t)detailNum; ++i) {
    const SStreamRecalcDetail* pDetail = taosArrayGet(pDetails, i);
    if (!tStreamRecalcDetailValid(pDetail)) {
      TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
    }
    size_t errorTextLength = 0;
    if (pDetail->errorText != NULL) {
      errorTextLength = strlen(pDetail->errorText);
    }
    if (errorTextLength >= INT32_MAX) {
      TAOS_CHECK_EXIT(TSDB_CODE_OUT_OF_RANGE);
    }
    if (pDetail->errorText != NULL) ++errorTextLength;
    uint32_t binaryLength = (uint32_t)errorTextLength;
    uint32_t binaryPrefix = 1;
    while (binaryLength >= 0x80) {
      ++binaryPrefix;
      binaryLength >>= 7;
    }
    detailSize += sizeof(int64_t) + sizeof(int32_t) * 2 + binaryPrefix + errorTextLength;
    if (detailSize > INT32_MAX) {
      TAOS_CHECK_EXIT(TSDB_CODE_OUT_OF_RANGE);
    }
  }
  *pSize = (int32_t)detailSize;

_exit:
  return code;
}

static int32_t tEncodeStreamRecalcDetails(SEncoder* pEncoder, const SArray* pDetails) {
  int32_t code = 0;
  int32_t lino = 0;
  int32_t detailSize = 0;
  size_t  detailNum = taosArrayGetSize(pDetails);
  TAOS_CHECK_EXIT(tGetStreamRecalcDetailsSize(pDetails, &detailSize));

  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, (int32_t)detailNum));
  for (int32_t i = 0; i < (int32_t)detailNum; ++i) {
    const SStreamRecalcDetail* pDetail = taosArrayGet(pDetails, i);
    uint32_t errorTextLength = pDetail->errorText == NULL ? 0 : (uint32_t)strlen(pDetail->errorText) + 1;
    TAOS_CHECK_EXIT(tEncodeI64(pEncoder, pDetail->recalcId));
    TAOS_CHECK_EXIT(tEncodeI32(pEncoder, pDetail->retryOrdinal));
    TAOS_CHECK_EXIT(tEncodeI32(pEncoder, pDetail->errorCode));
    TAOS_CHECK_EXIT(tEncodeBinary(pEncoder, (const uint8_t*)pDetail->errorText, errorTextLength));
  }

_exit:
  return code;
}

static int32_t tEncodeStreamRecalcDetailsExtension(SEncoder* pEncoder, const SArray* pDetails) {
  int32_t code = 0;
  int32_t lino = 0;
  int32_t detailLength = 0;

  TAOS_CHECK_EXIT(tGetStreamRecalcDetailsSize(pDetails, &detailLength));
  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, STREAM_HB_RECALC_DETAIL_VERSION_V1));
  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, detailLength));
  TAOS_CHECK_EXIT(tEncodeStreamRecalcDetails(pEncoder, pDetails));

_exit:
  return code;
}

static int32_t tEncodeStreamTaskMetricsPayload(SEncoder* pEncoder, const SStreamTaskMetricsEntry* pEntry) {
  int32_t code = 0;
  int32_t lino = 0;

  TAOS_CHECK_EXIT(tEncodeU64(pEncoder, pEntry->snapshot.applicableMask));
  TAOS_CHECK_EXIT(tEncodeU64(pEncoder, pEntry->snapshot.validMask));
  TAOS_CHECK_EXIT(tEncodeI8(pEncoder, pEntry->snapshot.windowReady));
  TAOS_CHECK_EXIT(tEncodeU64(pEncoder, pEntry->snapshot.physicalInputRows1m));
  TAOS_CHECK_EXIT(tEncodeU64(pEncoder, pEntry->snapshot.logicalInputRows1m));
  TAOS_CHECK_EXIT(tEncodeU64(pEncoder, pEntry->snapshot.deliveredOutputRows1m));
  TAOS_CHECK_EXIT(tEncodeU64(pEncoder, pEntry->snapshot.resultLatencyUs1m));
  TAOS_CHECK_EXIT(tEncodeU64(pEncoder, pEntry->snapshot.resultLatencySamples1m));
  TAOS_CHECK_EXIT(tEncodeI64(pEncoder, pEntry->snapshot.realtimeLagMs));
  TAOS_CHECK_EXIT(tEncodeI8(pEncoder, pEntry->snapshot.historyProgressValid));
  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, pEntry->snapshot.historyProgressPct));

  size_t recalcNum = taosArrayGetSize(pEntry->snapshot.pRecalculates);
  if (recalcNum > INT32_MAX) {
    TAOS_CHECK_EXIT(TSDB_CODE_OUT_OF_RANGE);
  }
  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, (int32_t)recalcNum));
  for (int32_t i = 0; i < (int32_t)recalcNum; ++i) {
    SStreamRecalcSnapshot* pRecalc = taosArrayGet(pEntry->snapshot.pRecalculates, i);
    if (pRecalc == NULL) {
      TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
    }
    TAOS_CHECK_EXIT(tEncodeI64(pEncoder, pRecalc->recalcId));
    TAOS_CHECK_EXIT(tEncodeI64(pEncoder, pRecalc->start));
    TAOS_CHECK_EXIT(tEncodeI64(pEncoder, pRecalc->end));
    TAOS_CHECK_EXIT(tEncodeI32(pEncoder, pRecalc->progressPct));
    TAOS_CHECK_EXIT(tEncodeI32(pEncoder, pRecalc->status));
  }
  if (pEntry->snapshot.pRecalcDetails != NULL) {
    TAOS_CHECK_EXIT(tEncodeStreamRecalcDetailsExtension(pEncoder, pEntry->snapshot.pRecalcDetails));
  }

_exit:
  return code;
}

static int32_t tGetStreamTaskMetricsPayloadSize(const SStreamTaskMetricsEntry* pEntry, int32_t* pSize) {
  int32_t  code = 0;
  int32_t  lino = 0;
  size_t   recalcNum = taosArrayGetSize(pEntry->snapshot.pRecalculates);
  SEncoder encoder = {0};
  if (recalcNum > (INT32_MAX - STREAM_HB_METRICS_FIXED_PAYLOAD_SIZE) / STREAM_HB_RECALC_WIRE_SIZE) {
    TAOS_CHECK_EXIT(TSDB_CODE_OUT_OF_RANGE);
  }

  tEncoderInit(&encoder, NULL, 0);
  TAOS_CHECK_EXIT(tEncodeStreamTaskMetricsPayload(&encoder, pEntry));
  if (encoder.pos > INT32_MAX) {
    TAOS_CHECK_EXIT(TSDB_CODE_OUT_OF_RANGE);
  }
  *pSize = (int32_t)encoder.pos;

_exit:
  tEncoderClear(&encoder);
  return code;
}

static int32_t tEncodeStreamHbObservabilityTail(SEncoder* pEncoder, const SStreamHbMsg* pReq) {
  int32_t code = 0;
  int32_t lino = 0;
  size_t  entryNum = taosArrayGetSize(pReq->pTaskMetrics);
  if (entryNum > INT32_MAX) {
    TAOS_CHECK_EXIT(TSDB_CODE_OUT_OF_RANGE);
  }

  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, (int32_t)entryNum));
  for (int32_t i = 0; i < (int32_t)entryNum; ++i) {
    SStreamTaskMetricsEntry* pEntry = taosArrayGet(pReq->pTaskMetrics, i);
    if (pEntry == NULL) {
      TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
    }
    int32_t entryLength = 0;
    TAOS_CHECK_EXIT(tGetStreamTaskMetricsPayloadSize(pEntry, &entryLength));
    TAOS_CHECK_EXIT(tEncodeI32(pEncoder, pEntry->taskStatusIndex));
    TAOS_CHECK_EXIT(tEncodeI64(pEncoder, pEntry->streamId));
    TAOS_CHECK_EXIT(tEncodeI64(pEncoder, pEntry->taskId));
    TAOS_CHECK_EXIT(tEncodeI64(pEncoder, pEntry->seriousId));
    TAOS_CHECK_EXIT(tEncodeI32(pEncoder, entryLength));
    TAOS_CHECK_EXIT(tEncodeStreamTaskMetricsPayload(pEncoder, pEntry));
  }

_exit:
  return code;
}

static int32_t tGetStreamHbObservabilityTailSize(const SStreamHbMsg* pReq, int32_t* pSize) {
  int32_t  code = 0;
  int32_t  lino = 0;
  size_t   entryNum = taosArrayGetSize(pReq->pTaskMetrics);
  uint64_t totalSize = sizeof(int32_t);
  SEncoder encoder = {0};
  if (entryNum > INT32_MAX) {
    TAOS_CHECK_EXIT(TSDB_CODE_OUT_OF_RANGE);
  }

  for (int32_t i = 0; i < (int32_t)entryNum; ++i) {
    SStreamTaskMetricsEntry* pEntry = taosArrayGet(pReq->pTaskMetrics, i);
    if (pEntry == NULL) {
      TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
    }
    int32_t entryLength = 0;
    TAOS_CHECK_EXIT(tGetStreamTaskMetricsPayloadSize(pEntry, &entryLength));
    totalSize += STREAM_HB_METRICS_ENTRY_HEADER_SIZE + (uint32_t)entryLength;
    if (totalSize > INT32_MAX) {
      TAOS_CHECK_EXIT(TSDB_CODE_OUT_OF_RANGE);
    }
  }

  tEncoderInit(&encoder, NULL, 0);
  TAOS_CHECK_EXIT(tEncodeStreamHbObservabilityTail(&encoder, pReq));
  if (encoder.pos != totalSize || encoder.pos > INT32_MAX) {
    TAOS_CHECK_EXIT(TSDB_CODE_OUT_OF_RANGE);
  }
  *pSize = (int32_t)encoder.pos;

_exit:
  tEncoderClear(&encoder);
  return code;
}

static void tFreeSStreamRecalcDetail(void* param);

static int32_t tDecodeStreamTaskMetricsPayload(SDecoder* pDecoder, SStreamTaskMetricsEntry* pEntry) {
  int32_t    code = 0;
  int32_t    lino = 0;
  int8_t     windowReady = 0;
  int8_t     historyProgressValid = 0;
  int8_t     present = 1;
  SSHashObj* pRecalcIds = NULL;
  SSHashObj* pDetailIds = NULL;
  pEntry->recalcDetailState = STREAM_RECALC_DETAIL_ABSENT;
  pEntry->snapshot.pRecalcDetails = NULL;

  if (tDecodeU64(pDecoder, &pEntry->snapshot.applicableMask) != 0 ||
      tDecodeU64(pDecoder, &pEntry->snapshot.validMask) != 0 || tDecodeI8(pDecoder, &windowReady) != 0 ||
      tDecodeU64(pDecoder, &pEntry->snapshot.physicalInputRows1m) != 0 ||
      tDecodeU64(pDecoder, &pEntry->snapshot.logicalInputRows1m) != 0 ||
      tDecodeU64(pDecoder, &pEntry->snapshot.deliveredOutputRows1m) != 0 ||
      tDecodeU64(pDecoder, &pEntry->snapshot.resultLatencyUs1m) != 0 ||
      tDecodeU64(pDecoder, &pEntry->snapshot.resultLatencySamples1m) != 0 ||
      tDecodeI64(pDecoder, &pEntry->snapshot.realtimeLagMs) != 0 || tDecodeI8(pDecoder, &historyProgressValid) != 0 ||
      tDecodeI32(pDecoder, &pEntry->snapshot.historyProgressPct) != 0) {
    TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
  }
  pEntry->snapshot.windowReady = windowReady;
  pEntry->snapshot.historyProgressValid = historyProgressValid;

  int32_t recalcNum = 0;
  if (tDecodeI32(pDecoder, &recalcNum) != 0 || recalcNum < 0 ||
      (uint32_t)recalcNum > TD_CODER_REMAIN_CAPACITY(pDecoder) / STREAM_HB_RECALC_WIRE_SIZE) {
    TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
  }
  if (recalcNum > 0) {
    pEntry->snapshot.pRecalculates = taosArrayInit(recalcNum, sizeof(SStreamRecalcSnapshot));
    if (pEntry->snapshot.pRecalculates == NULL) {
      code = terrno;
      goto _exit;
    }
  }

  for (int32_t i = 0; i < recalcNum; ++i) {
    SStreamRecalcSnapshot recalc = {0};
    int32_t               status = 0;
    if (tDecodeI64(pDecoder, &recalc.recalcId) != 0 || tDecodeI64(pDecoder, &recalc.start) != 0 ||
        tDecodeI64(pDecoder, &recalc.end) != 0 || tDecodeI32(pDecoder, &recalc.progressPct) != 0 ||
        tDecodeI32(pDecoder, &status) != 0) {
      TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
    }
    recalc.status = status;
    if (taosArrayPush(pEntry->snapshot.pRecalculates, &recalc) == NULL) {
      code = terrno;
      goto _exit;
    }
  }

  if (pDecoder->pos == pDecoder->size) {
    goto _exit;
  }

  uint32_t entryEnd = pDecoder->size;
  int32_t  detailVersion = 0;
  int32_t  detailLength = 0;
  if (tDecodeI32(pDecoder, &detailVersion) != 0 || tDecodeI32(pDecoder, &detailLength) != 0 || detailLength < 0 ||
      (uint32_t)detailLength > TD_CODER_REMAIN_CAPACITY(pDecoder)) {
    pEntry->recalcDetailState = STREAM_RECALC_DETAIL_INVALID;
    code = TSDB_CODE_INVALID_MSG;
    goto _exit;
  }
  uint32_t detailEnd = pDecoder->pos + (uint32_t)detailLength;
  if (detailVersion != STREAM_HB_RECALC_DETAIL_VERSION_V1) {
    pEntry->recalcDetailState = STREAM_RECALC_DETAIL_UNKNOWN_VERSION;
    pDecoder->pos = detailEnd;
    goto _exit;
  }

  if (detailEnd != entryEnd) {
    pEntry->recalcDetailState = STREAM_RECALC_DETAIL_INVALID;
    code = TSDB_CODE_INVALID_MSG;
    goto _exit;
  }
  pDecoder->size = detailEnd;
  int32_t detailNum = 0;
  if (tDecodeI32(pDecoder, &detailNum) != 0 || detailNum < 0 ||
      (uint32_t)detailNum > TD_CODER_REMAIN_CAPACITY(pDecoder) / STREAM_HB_RECALC_DETAIL_MIN_WIRE_SIZE) {
    goto _detail_invalid;
  }
  pRecalcIds = tSimpleHashInit(recalcNum, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT));
  if (pRecalcIds == NULL) {
    code = terrno;
    goto _detail_fatal;
  }
  for (int32_t i = 0; i < recalcNum; ++i) {
    const SStreamRecalcSnapshot* pRecalc = taosArrayGet(pEntry->snapshot.pRecalculates, i);
    code = tSimpleHashPut(pRecalcIds, &pRecalc->recalcId, sizeof(pRecalc->recalcId), &present, sizeof(present));
    if (code != TSDB_CODE_SUCCESS) {
      goto _detail_fatal;
    }
  }
  if (detailNum > 0) {
    pEntry->snapshot.pRecalcDetails = taosArrayInit(detailNum, sizeof(SStreamRecalcDetail));
    if (pEntry->snapshot.pRecalcDetails == NULL) {
      code = terrno;
      goto _detail_fatal;
    }
  }
  pDetailIds = tSimpleHashInit(detailNum, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT));
  if (pDetailIds == NULL) {
    code = terrno;
    goto _detail_fatal;
  }
  for (int32_t i = 0; i < detailNum; ++i) {
    SStreamRecalcDetail detail = {0};
    uint64_t            errorTextLength = 0;
    if (tDecodeI64(pDecoder, &detail.recalcId) != 0 || tDecodeI32(pDecoder, &detail.retryOrdinal) != 0 ||
        tDecodeI32(pDecoder, &detail.errorCode) != 0) {
      goto _detail_invalid;
    }
    code = tDecodeBinaryAlloc(pDecoder, (void**)&detail.errorText, &errorTextLength);
    if (code != TSDB_CODE_SUCCESS) {
      taosMemoryFreeClear(detail.errorText);
      if (code == TSDB_CODE_INVALID_MSG) goto _detail_invalid;
      goto _detail_fatal;
    }
    if ((detail.errorText != NULL && (errorTextLength == 0 || detail.errorText[errorTextLength - 1] != '\0' ||
                                      errorTextLength != strlen(detail.errorText) + 1)) ||
        !tStreamRecalcDetailValid(&detail)) {
      taosMemoryFreeClear(detail.errorText);
      goto _detail_invalid;
    }
    if (tSimpleHashGet(pRecalcIds, &detail.recalcId, sizeof(detail.recalcId)) == NULL) {
      taosMemoryFreeClear(detail.errorText);
      goto _detail_invalid;
    }
    if (tSimpleHashGet(pDetailIds, &detail.recalcId, sizeof(detail.recalcId)) != NULL) {
      taosMemoryFreeClear(detail.errorText);
      goto _detail_invalid;
    }
    code = tSimpleHashPut(pDetailIds, &detail.recalcId, sizeof(detail.recalcId), &present, sizeof(present));
    if (code != TSDB_CODE_SUCCESS) {
      taosMemoryFreeClear(detail.errorText);
      goto _detail_fatal;
    }
    if (taosArrayPush(pEntry->snapshot.pRecalcDetails, &detail) == NULL) {
      taosMemoryFreeClear(detail.errorText);
      code = terrno;
      goto _detail_fatal;
    }
  }
  if (pDecoder->pos != detailEnd) {
    goto _detail_invalid;
  }
  pEntry->recalcDetailState = STREAM_RECALC_DETAIL_RECOGNIZED_VALID;
  pDecoder->size = entryEnd;
  goto _exit;

_detail_invalid:
  pDecoder->size = entryEnd;
  taosArrayDestroyEx(pEntry->snapshot.pRecalcDetails, tFreeSStreamRecalcDetail);
  pEntry->snapshot.pRecalcDetails = NULL;
  pEntry->recalcDetailState = STREAM_RECALC_DETAIL_INVALID;
  code = TSDB_CODE_INVALID_MSG;
  goto _exit;

_detail_fatal:
  pDecoder->size = entryEnd;
  taosArrayDestroyEx(pEntry->snapshot.pRecalcDetails, tFreeSStreamRecalcDetail);
  pEntry->snapshot.pRecalcDetails = NULL;

_exit:
  tSimpleHashCleanup(pRecalcIds);
  tSimpleHashCleanup(pDetailIds);
  return code;
}

static void tFreeSStreamRecalcDetail(void* param) {
  SStreamRecalcDetail* pDetail = param;
  if (pDetail == NULL) return;
  taosMemoryFreeClear(pDetail->errorText);
}

static void tFreeSStreamTaskMetricsEntry(void* param) {
  SStreamTaskMetricsEntry* pEntry = param;
  if (pEntry == NULL) {
    return;
  }
  taosArrayDestroy(pEntry->snapshot.pRecalculates);
  pEntry->snapshot.pRecalculates = NULL;
  taosArrayDestroyEx(pEntry->snapshot.pRecalcDetails, tFreeSStreamRecalcDetail);
  pEntry->snapshot.pRecalcDetails = NULL;
}

static int32_t tDecodeStreamHbObservabilityTail(SDecoder* pDecoder, SStreamHbMsg* pReq) {
  int32_t code = 0;
  int32_t lino = 0;
  int32_t entryNum = 0;
  if (tDecodeI32(pDecoder, &entryNum) != 0 || entryNum < 0 ||
      (uint32_t)entryNum > TD_CODER_REMAIN_CAPACITY(pDecoder) / STREAM_HB_METRICS_ENTRY_HEADER_SIZE) {
    TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
  }

  pReq->pTaskMetrics = taosArrayInit(entryNum, sizeof(SStreamTaskMetricsEntry));
  if (pReq->pTaskMetrics == NULL) {
    code = terrno;
    goto _exit;
  }

  for (int32_t i = 0; i < entryNum; ++i) {
    SStreamTaskMetricsEntry entry = {0};
    int32_t                 entryLength = 0;
    if (tDecodeI32(pDecoder, &entry.taskStatusIndex) != 0 || tDecodeI64(pDecoder, &entry.streamId) != 0 ||
        tDecodeI64(pDecoder, &entry.taskId) != 0 || tDecodeI64(pDecoder, &entry.seriousId) != 0 ||
        tDecodeI32(pDecoder, &entryLength) != 0 || entryLength < 0 ||
        (uint32_t)entryLength > TD_CODER_REMAIN_CAPACITY(pDecoder)) {
      TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
    }

    uint32_t entryEnd = pDecoder->pos + (uint32_t)entryLength;
    uint32_t tailEnd = pDecoder->size;
    pDecoder->size = entryEnd;
    entry.decodeCode = tDecodeStreamTaskMetricsPayload(pDecoder, &entry);
    pDecoder->size = tailEnd;
    pDecoder->pos = entryEnd;
    if (entry.decodeCode != TSDB_CODE_SUCCESS) {
      if (entry.recalcDetailState != STREAM_RECALC_DETAIL_INVALID) {
        tFreeSStreamTaskMetricsEntry(&entry);
        memset(&entry.snapshot, 0, sizeof(entry.snapshot));
      }
      if (entry.decodeCode != TSDB_CODE_INVALID_MSG) {
        code = entry.decodeCode;
        goto _exit;
      }
    }

    if (taosArrayPush(pReq->pTaskMetrics, &entry) == NULL) {
      tFreeSStreamTaskMetricsEntry(&entry);
      code = terrno;
      goto _exit;
    }
    entry.snapshot.pRecalculates = NULL;
    entry.snapshot.pRecalcDetails = NULL;
  }

_exit:
  return code;
}

static int32_t tEncodeReaderRuntime(SEncoder* encoder, const SStreamReaderRuntime* runtime) {
  if (!runtime->id) return 0;
  TAOS_CHECK_RETURN(tStartEncodeStreamTailFrame(encoder, STREAM_HB_READER_RUNTIME_MAGIC, 1, 0));
  TAOS_CHECK_RETURN(tEncodeI64(encoder, runtime->id));
  TAOS_CHECK_RETURN(tEncodeI64(encoder, runtime->challenge));
  tEndEncodeStreamTailFrame(encoder);
  return 0;
}

static int32_t tDecodeReaderRuntime(SStreamTailFrameDecoder* frame, SStreamReaderRuntime* runtime) {
  if (runtime->id || frame->flags || tDecodeI64(&frame->payloadDecoder, &runtime->id) || !runtime->id ||
      tDecodeI64(&frame->payloadDecoder, &runtime->challenge) || !tDecodeIsEnd(&frame->payloadDecoder))
    return TSDB_CODE_INVALID_MSG;
  return 0;
}

static int32_t tEncodeReaderDeployEpoch(SEncoder* encoder, int64_t epoch) {
  if (!epoch) return TSDB_CODE_SUCCESS;
  TAOS_CHECK_RETURN(tStartEncodeStreamTailFrame(encoder, STREAM_HB_READER_DEPLOY_EPOCH_MAGIC, 1, 0));
  TAOS_CHECK_RETURN(tEncodeI64(encoder, epoch));
  tEndEncodeStreamTailFrame(encoder);
  return TSDB_CODE_SUCCESS;
}

static int32_t tDecodeReaderDeployEpoch(SStreamTailFrameDecoder* frame, int64_t* epoch) {
  if (*epoch || frame->flags || tDecodeI64(&frame->payloadDecoder, epoch) || !*epoch ||
      !tDecodeIsEnd(&frame->payloadDecoder))
    return TSDB_CODE_INVALID_MSG;
  return TSDB_CODE_SUCCESS;
}

static int32_t tEncodeStreamRecalcProgress(SEncoder* encoder, const SArray* metrics) {
  bool frameStarted = false;
  for (size_t i = 0; i < taosArrayGetSize(metrics); ++i) {
    const SStreamTaskMetricsEntry* entry = taosArrayGet(metrics, i);
    const SArray* recalculates = entry->snapshot.pRecalculates;
    for (size_t j = 0; j < taosArrayGetSize(recalculates); ++j) {
      const SStreamRecalcSnapshot* recalc = taosArrayGet(recalculates, j);
      if (recalc->progressTenths % STREAM_RECALC_PROGRESS_SCALE == 0) continue;
      if (!frameStarted) {
        TAOS_CHECK_RETURN(tStartEncodeStreamTailFrame(encoder, STREAM_HB_RECALC_PROGRESS_MAGIC, 1, 0));
        frameStarted = true;
      }
      TAOS_CHECK_RETURN(tEncodeI32(encoder, (int32_t)i));
      TAOS_CHECK_RETURN(tEncodeI32(encoder, (int32_t)j));
      TAOS_CHECK_RETURN(tEncodeI32(encoder, recalc->progressTenths));
    }
  }
  if (frameStarted) tEndEncodeStreamTailFrame(encoder);
  return TSDB_CODE_SUCCESS;
}

static int32_t tDecodeStreamRecalcProgress(SStreamTailFrameDecoder* frame, SArray* metrics) {
  if (frame->flags != 0) return TSDB_CODE_INVALID_MSG;
  SDecoder* decoder = &frame->payloadDecoder;
  while (!tDecodeIsEnd(decoder)) {
    int32_t metricIndex = 0, recalcIndex = 0, progress = 0;
    if (tDecodeI32(decoder, &metricIndex) || tDecodeI32(decoder, &recalcIndex) ||
        tDecodeI32(decoder, &progress) || metricIndex < 0 || (size_t)metricIndex >= taosArrayGetSize(metrics) ||
        recalcIndex < 0 || progress <= 0 || progress >= STREAM_RECALC_PROGRESS_FULL) {
      return TSDB_CODE_INVALID_MSG;
    }
    SStreamTaskMetricsEntry* entry = taosArrayGet(metrics, metricIndex);
    if ((size_t)recalcIndex >= taosArrayGetSize(entry->snapshot.pRecalculates)) {
      if (entry->decodeCode != TSDB_CODE_SUCCESS) continue;
      return TSDB_CODE_INVALID_MSG;
    }
    SStreamRecalcSnapshot* recalc = taosArrayGet(entry->snapshot.pRecalculates, recalcIndex);
    if (recalc->progressTenths != 0 || recalc->progressPct != progress / STREAM_RECALC_PROGRESS_SCALE ||
        recalc->status == STREAM_RECALC_STATUS_PENDING || recalc->status == STREAM_RECALC_STATUS_FINISHED) {
      return TSDB_CODE_INVALID_MSG;
    }
    recalc->progressTenths = progress;
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t tEncodeStreamRecalcFinishTimes(SEncoder* encoder, const SArray* metrics) {
  bool frameStarted = false;
  for (size_t metricIndex = 0; metricIndex < taosArrayGetSize(metrics); ++metricIndex) {
    const SStreamTaskMetricsEntry* entry = taosArrayGet(metrics, metricIndex);
    const SArray* recalculates = entry->snapshot.pRecalculates;
    for (size_t recalcIndex = 0; recalcIndex < taosArrayGetSize(recalculates); ++recalcIndex) {
      const SStreamRecalcSnapshot* recalc = taosArrayGet(recalculates, recalcIndex);
      if (recalc->finishTimeMs <= 0 ||
          (recalc->status != STREAM_RECALC_STATUS_FINISHED && recalc->status != STREAM_RECALC_STATUS_FAILED)) {
        continue;
      }
      if (!frameStarted) {
        TAOS_CHECK_RETURN(tStartEncodeStreamTailFrame(encoder, STREAM_HB_RECALC_FINISH_TIME_MAGIC, 1, 0));
        frameStarted = true;
      }
      TAOS_CHECK_RETURN(tEncodeI32(encoder, (int32_t)metricIndex));
      TAOS_CHECK_RETURN(tEncodeI32(encoder, (int32_t)recalcIndex));
      TAOS_CHECK_RETURN(tEncodeI64(encoder, recalc->finishTimeMs));
    }
  }
  if (frameStarted) tEndEncodeStreamTailFrame(encoder);
  return TSDB_CODE_SUCCESS;
}

static int32_t tDecodeStreamRecalcFinishTimes(SStreamTailFrameDecoder* frame, SArray* metrics) {
  if (frame->flags != 0) return TSDB_CODE_INVALID_MSG;
  SDecoder* decoder = &frame->payloadDecoder;
  while (!tDecodeIsEnd(decoder)) {
    int32_t metricIndex = 0;
    int32_t recalcIndex = 0;
    int64_t finishTimeMs = 0;
    if (tDecodeI32(decoder, &metricIndex) || tDecodeI32(decoder, &recalcIndex) ||
        tDecodeI64(decoder, &finishTimeMs) || metricIndex < 0 || (size_t)metricIndex >= taosArrayGetSize(metrics) ||
        recalcIndex < 0 || finishTimeMs <= 0) {
      return TSDB_CODE_INVALID_MSG;
    }
    SStreamTaskMetricsEntry* entry = taosArrayGet(metrics, metricIndex);
    if (entry->decodeCode != TSDB_CODE_SUCCESS) continue;
    if ((size_t)recalcIndex >= taosArrayGetSize(entry->snapshot.pRecalculates)) return TSDB_CODE_INVALID_MSG;
    SStreamRecalcSnapshot* recalc = taosArrayGet(entry->snapshot.pRecalculates, recalcIndex);
    if (recalc->finishTimeMs != 0 ||
        (recalc->status != STREAM_RECALC_STATUS_FINISHED && recalc->status != STREAM_RECALC_STATUS_FAILED)) {
      return TSDB_CODE_INVALID_MSG;
    }
    recalc->finishTimeMs = finishTimeMs;
  }
  return TSDB_CODE_SUCCESS;
}

int32_t tEncodeStreamHbMsg(SEncoder* pEncoder, const SStreamHbMsg* pReq) {
  int32_t code = 0;
  int32_t lino;

  TAOS_CHECK_EXIT(tStartEncode(pEncoder));
  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, pReq->dnodeId));
  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, pReq->streamGId));
  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, pReq->snodeId));
  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, pReq->runnerThreadNum));

  int32_t vgLeaderNum = taosArrayGetSize(pReq->pVgLeaders);
  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, vgLeaderNum));
  for (int32_t i = 0; i < vgLeaderNum; ++i) {
    int32_t* vgId = taosArrayGet(pReq->pVgLeaders, i);
    TAOS_CHECK_EXIT(tEncodeI32(pEncoder, *vgId));
  }

  int32_t statusNum = taosArrayGetSize(pReq->pStreamStatus);
  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, statusNum));
  for (int32_t i = 0; i < statusNum; ++i) {
    SStmTaskStatusMsg* pStatus = taosArrayGet(pReq->pStreamStatus, i);
    TAOS_CHECK_EXIT(tEncodeStreamTask(pEncoder, (SStreamTask*)pStatus));
  }

  int32_t reqNum = taosArrayGetSize(pReq->pStreamReq);
  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, reqNum));
  for (int32_t i = 0; i < reqNum; ++i) {
    int32_t* idx = taosArrayGet(pReq->pStreamReq, i);
    TAOS_CHECK_EXIT(tEncodeI32(pEncoder, *idx));
  }

  int32_t triggerNum = taosArrayGetSize(pReq->pTriggerStatus);
  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, triggerNum));
  for (int32_t i = 0; i < triggerNum; ++i) {
    SSTriggerRuntimeStatus* pTrigger = taosArrayGet(pReq->pTriggerStatus, i);
    TAOS_CHECK_EXIT(tEncodeSSTriggerRuntimeStatus(pEncoder, pTrigger));
  }

  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, statusNum));
  for (int32_t i = 0; i < statusNum; ++i) {
    SStmTaskStatusMsg* pStatus = taosArrayGet(pReq->pStreamStatus, i);
    TAOS_CHECK_EXIT(tEncodeCStr(pEncoder, pStatus->extraErrMsg));
  }

  if (pReq->observabilityVersion != 0 || pReq->supportsTriggerSourceCols) {
    if (pReq->observabilityVersion != 0 && pReq->observabilityVersion != STREAM_HB_OBSERVABILITY_VERSION_V1) {
      TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
    }
    int32_t tailLength = 0;
    TAOS_CHECK_EXIT(tGetStreamHbObservabilityTailSize(pReq, &tailLength));
    TAOS_CHECK_EXIT(tEncodeI32(pEncoder, pReq->observabilityVersion));
    TAOS_CHECK_EXIT(tEncodeI32(pEncoder, tailLength));
    TAOS_CHECK_EXIT(tEncodeStreamHbObservabilityTail(pEncoder, pReq));
    // Older mnodes finish decoding at the end of the observability section.
    bool ackFrame = false;
    for (int32_t i = 0; i < statusNum; ++i) {
      const SStmTaskStatusMsg* task = taosArrayGet(pReq->pStreamStatus, i);
      if (task->type == STREAM_TRIGGER_TASK && task->ackedSchemaReqId != 0) {
        if (!ackFrame) {
          TAOS_CHECK_EXIT(tStartEncodeStreamTailFrame(pEncoder, STREAM_HB_SCHEMA_ACK_MAGIC, 1, 0));
          ackFrame = true;
        }
        TAOS_CHECK_EXIT(tEncodeI32(pEncoder, i));
        TAOS_CHECK_EXIT(tEncodeI64(pEncoder, task->ackedSchemaReqId));
      }
    }
    if (ackFrame) tEndEncodeStreamTailFrame(pEncoder);
    TAOS_CHECK_EXIT(tEncodeReaderRuntime(pEncoder, &pReq->readerRuntime));
    TAOS_CHECK_EXIT(tEncodeReaderDeployEpoch(pEncoder, pReq->readerDeployEpoch));
    TAOS_CHECK_EXIT(tEncodeStreamRecalcProgress(pEncoder, pReq->pTaskMetrics));
    TAOS_CHECK_EXIT(tEncodeStreamRecalcFinishTimes(pEncoder, pReq->pTaskMetrics));
    if (pReq->supportsTriggerSourceCols) {
      TAOS_CHECK_EXIT(tStartEncodeStreamTailFrame(pEncoder, STREAM_HB_TRIGGER_SOURCE_COLS_MAGIC, 1, 0));
      tEndEncodeStreamTailFrame(pEncoder);
    }
  }

  if (pEncoder->pos > INT32_MAX) {
    code = TSDB_CODE_OUT_OF_RANGE;
    goto _exit;
  }
  tEndEncode(pEncoder);
  if (pEncoder->pos > INT32_MAX) {
    code = TSDB_CODE_OUT_OF_RANGE;
    goto _exit;
  }

_exit:
  if (code) {
    return code;
  } else {
    return pEncoder->pos;
  }
}

int32_t tDecodeStreamHbMsg(SDecoder* pDecoder, SStreamHbMsg* pReq) {
  int32_t code = 0;
  int32_t lino;

  pReq->observabilityVersion = 0;
  pReq->readerDeployEpoch = 0;
  pReq->readerRuntime = (SStreamReaderRuntime){0};
  pReq->supportsTriggerSourceCols = false;
  pReq->pTaskMetrics = NULL;

  TAOS_CHECK_EXIT(tStartDecode(pDecoder));
  TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &pReq->dnodeId));
  TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &pReq->streamGId));
  TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &pReq->snodeId));
  TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &pReq->runnerThreadNum));

  int32_t vgLearderNum = 0;
  TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &vgLearderNum));
  if (vgLearderNum > 0) {
    pReq->pVgLeaders = taosArrayInit(vgLearderNum, sizeof(int32_t));
    if (NULL == pReq->pVgLeaders) {
      code = terrno;
      goto _exit;
    }
  }
  for (int32_t i = 0; i < vgLearderNum; ++i) {
    int32_t vgId = 0;
    TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &vgId));
    if (NULL == taosArrayPush(pReq->pVgLeaders, &vgId)) {
      code = terrno;
      goto _exit;
    }
  }


  int32_t statusNum = 0;
  TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &statusNum));
  if (statusNum > 0) {
    pReq->pStreamStatus = taosArrayInit_s(sizeof(SStmTaskStatusMsg), statusNum);
    if (NULL == pReq->pStreamStatus) {
      code = terrno;
      goto _exit;
    }
  }
  for (int32_t i = 0; i < statusNum; ++i) {
    SStmTaskStatusMsg* pTask = taosArrayGet(pReq->pStreamStatus, i);
    if (NULL == pTask) {
      code = terrno;
      goto _exit;
    }
    TAOS_CHECK_EXIT(tDecodeStreamTask(pDecoder, (SStreamTask*)pTask));
  }


  int32_t reqNum = 0;
  TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &reqNum));
  if (reqNum > 0) {
    pReq->pStreamReq = taosArrayInit_s(sizeof(int32_t), reqNum);
    if (NULL == pReq->pStreamReq) {
      code = terrno;
      goto _exit;
    }
  }
  for (int32_t i = 0; i < reqNum; ++i) {
    int32_t* pIdx = taosArrayGet(pReq->pStreamReq, i);
    if (NULL == pIdx) {
      code = terrno;
      goto _exit;
    }
    TAOS_CHECK_EXIT(tDecodeI32(pDecoder, pIdx));
  }


  int32_t triggerNum = 0;
  TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &triggerNum));
  if (triggerNum > 0) {
    pReq->pTriggerStatus = taosArrayInit_s(sizeof(SSTriggerRuntimeStatus), triggerNum);
    if (NULL == pReq->pTriggerStatus) {
      code = terrno;
      goto _exit;
    }
  }
  for (int32_t i = 0; i < triggerNum; ++i) {
    SSTriggerRuntimeStatus* pStatus = taosArrayGet(pReq->pTriggerStatus, i);
    if (NULL == pStatus) {
      code = terrno;
      goto _exit;
    }
    TAOS_CHECK_EXIT(tDecodeSSTriggerRuntimeStatus(pDecoder, pStatus));
  }

  if (!tDecodeIsEnd(pDecoder)) {
    int32_t errMsgNum = 0;
    TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &errMsgNum));
    if (errMsgNum < 0 || errMsgNum > statusNum) {
      TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
    }

    for (int32_t i = 0; i < errMsgNum; ++i) {
      SStmTaskStatusMsg* pTask = taosArrayGet(pReq->pStreamStatus, i);
      if (NULL == pTask) {
        code = terrno;
        goto _exit;
      }
      TAOS_CHECK_EXIT(tDecodeCStrAllocChecked(pDecoder, (void**)&pTask->extraErrMsg, NULL));
    }
  }

  if (!tDecodeIsEnd(pDecoder)) {
    int32_t tailLength = 0;
    if (tDecodeI32(pDecoder, &pReq->observabilityVersion) != 0 || tDecodeI32(pDecoder, &tailLength) != 0 ||
        tailLength < 0 || (uint32_t)tailLength > TD_CODER_REMAIN_CAPACITY(pDecoder)) {
      TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
    }

    uint32_t tailEnd = pDecoder->pos + (uint32_t)tailLength;
    if (pReq->observabilityVersion == STREAM_HB_OBSERVABILITY_VERSION_V1) {
      uint32_t messageEnd = pDecoder->size;
      pDecoder->size = tailEnd;
      code = tDecodeStreamHbObservabilityTail(pDecoder, pReq);
      pDecoder->size = messageEnd;
      if (code != TSDB_CODE_SUCCESS) {
        goto _exit;
      }
    }
    pDecoder->pos = tailEnd;
    while (!tDecodeIsEnd(pDecoder)) {
      SStreamTailFrameDecoder frame = {0};
      TAOS_CHECK_EXIT(tDecodeNextStreamTailFrame(pDecoder, &frame));
      if (frame.magic == STREAM_HB_SCHEMA_ACK_MAGIC && frame.version == 1) {
        while (!tDecodeIsEnd(&frame.payloadDecoder)) {
          int32_t index = 0;
          int64_t ack = 0;
          if (tDecodeI32(&frame.payloadDecoder, &index) || tDecodeI64(&frame.payloadDecoder, &ack) || index < 0 ||
              index >= statusNum || ack == 0 || ack < -1) {
            code = TSDB_CODE_INVALID_MSG;
            break;
          }
          SStmTaskStatusMsg* task = taosArrayGet(pReq->pStreamStatus, index);
          if (task->type != STREAM_TRIGGER_TASK || task->ackedSchemaReqId != 0) {
            code = TSDB_CODE_INVALID_MSG;
            break;
          }
          task->ackedSchemaReqId = ack;
        }
      } else if (frame.magic == STREAM_HB_READER_RUNTIME_MAGIC && frame.version == 1) {
        code = tDecodeReaderRuntime(&frame, &pReq->readerRuntime);
      } else if (frame.magic == STREAM_HB_READER_DEPLOY_EPOCH_MAGIC && frame.version == 1) {
        code = tDecodeReaderDeployEpoch(&frame, &pReq->readerDeployEpoch);
      } else if (frame.magic == STREAM_HB_RECALC_PROGRESS_MAGIC && frame.version == 1 &&
                 pReq->observabilityVersion == STREAM_HB_OBSERVABILITY_VERSION_V1) {
        code = tDecodeStreamRecalcProgress(&frame, pReq->pTaskMetrics);
      } else if (frame.magic == STREAM_HB_RECALC_FINISH_TIME_MAGIC && frame.version == 1 &&
                 pReq->observabilityVersion == STREAM_HB_OBSERVABILITY_VERSION_V1) {
        code = tDecodeStreamRecalcFinishTimes(&frame, pReq->pTaskMetrics);
      } else if (frame.magic == STREAM_HB_TRIGGER_SOURCE_COLS_MAGIC && frame.version == 1) {
        pReq->supportsTriggerSourceCols = true;
      }
      (void)tFinishDecodeStreamTailFrame(&frame, false);
      TAOS_CHECK_EXIT(code);
    }
  }

  tEndDecode(pDecoder);

_exit:
  return code;
}

void tFreeSSTriggerRuntimeStatus(void* param) {
  SSTriggerRuntimeStatus* pStatus = (SSTriggerRuntimeStatus*)param;
  if (NULL == pStatus) {
    return;
  }
  taosArrayDestroy(pStatus->userRecalcs);
}

void tCleanupStreamHbMsg(SStreamHbMsg* pMsg, bool deepClean) {
  if (pMsg == NULL) {
    return;
  }

  taosArrayDestroy(pMsg->pVgLeaders);
  if (deepClean) {
    int32_t reqNum = taosArrayGetSize(pMsg->pStreamReq);
    for (int32_t i = 0; i < reqNum; ++i) {
      int32_t* idx = taosArrayGet(pMsg->pStreamReq, i);
      SStmTaskStatusMsg* pTask = taosArrayGet(pMsg->pStreamStatus, *idx);
      if (NULL == pTask) {
        continue;
      }

      tFreeSStreamMgmtReq(pTask->pMgmtReq);
      taosMemoryFree(pTask->pMgmtReq);
    }
  }
  int32_t statusNum = taosArrayGetSize(pMsg->pStreamStatus);
  for (int32_t i = 0; i < statusNum; ++i) {
    SStmTaskStatusMsg* pTask = taosArrayGet(pMsg->pStreamStatus, i);
    if (pTask != NULL) {
      taosMemoryFreeClear(pTask->extraErrMsg);
    }
  }
  taosArrayDestroy(pMsg->pStreamReq);
  taosArrayDestroy(pMsg->pStreamStatus);
  taosArrayDestroyEx(pMsg->pTriggerStatus, tFreeSSTriggerRuntimeStatus);
  taosArrayDestroyEx(pMsg->pTaskMetrics, tFreeSStreamTaskMetricsEntry);
  pMsg->pVgLeaders = NULL;
  pMsg->pStreamReq = NULL;
  pMsg->pStreamStatus = NULL;
  pMsg->pTriggerStatus = NULL;
  pMsg->pTaskMetrics = NULL;
}

int32_t tEncodeSStreamReaderDeployFromTrigger(SEncoder* pEncoder, const SStreamReaderDeployFromTrigger* pMsg) {
  int32_t code = 0;
  int32_t lino;

  TAOS_CHECK_EXIT(tEncodeBinary(pEncoder, (const uint8_t*)pMsg->triggerTblName, pMsg->triggerTblName == NULL ? 0 : (int32_t)strlen(pMsg->triggerTblName) + 1));
  TAOS_CHECK_EXIT(tEncodeI64(pEncoder, pMsg->triggerTblUid));
  TAOS_CHECK_EXIT(tEncodeI64(pEncoder, pMsg->triggerTblSuid));
  TAOS_CHECK_EXIT(tEncodeI8(pEncoder, pMsg->triggerTblType));
  TAOS_CHECK_EXIT(tEncodeI8(pEncoder, pMsg->isTriggerTblVirt));
  TAOS_CHECK_EXIT(tEncodeI8(pEncoder, pMsg->deleteReCalc));
  TAOS_CHECK_EXIT(tEncodeI8(pEncoder, pMsg->deleteOutTbl));
  TAOS_CHECK_EXIT(tEncodeBinary(pEncoder, pMsg->partitionCols, pMsg->partitionCols == NULL ? 0 : (int32_t)strlen(pMsg->partitionCols) + 1));
  TAOS_CHECK_EXIT(tEncodeBinary(pEncoder, pMsg->rollupTagCols,
                                pMsg->rollupTagCols == NULL ? 0 : (int32_t)strlen(pMsg->rollupTagCols) + 1));
  TAOS_CHECK_EXIT(tEncodeBinary(pEncoder, pMsg->triggerCols, pMsg->triggerCols == NULL ? 0 : (int32_t)strlen(pMsg->triggerCols) + 1));
  //TAOS_CHECK_EXIT(tEncodeBinary(pEncoder, pMsg->triggerPrevFilter, pMsg->triggerPrevFilter == NULL ? 0 : (int32_t)strlen(pMsg->triggerPrevFilter) + 1));
  TAOS_CHECK_EXIT(tEncodeBinary(pEncoder, pMsg->triggerScanPlan, pMsg->triggerScanPlan == NULL ? 0 : (int32_t)strlen(pMsg->triggerScanPlan) + 1));
  TAOS_CHECK_EXIT(tEncodeBinary(pEncoder, pMsg->calcCacheScanPlan, pMsg->calcCacheScanPlan == NULL ? 0 : (int32_t)strlen(pMsg->calcCacheScanPlan) + 1));

_exit:

  return code;
}

int32_t tEncodeSStreamReaderDeployFromCalc(SEncoder* pEncoder, const SStreamReaderDeployFromCalc* pMsg) {
  int32_t code = 0;
  int32_t lino;

  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, pMsg->execReplica));
  TAOS_CHECK_EXIT(tEncodeBinary(pEncoder, pMsg->calcScanPlan, pMsg->calcScanPlan == NULL ? 0 : (int32_t)strlen(pMsg->calcScanPlan) + 1));
  /* Per-scan ext table identity (federated multi-source calc). */
  TAOS_CHECK_EXIT(tEncodeCStr(pEncoder, pMsg->extTable));
  TAOS_CHECK_EXIT(tEncodeCStr(pEncoder, pMsg->tsColumn));

_exit:

  return code;
}

// The reader kind is one byte in every deployed task. All trigger reader kinds share the same payload layout.
enum {
  STREAM_DEPLOY_CALC_READER = 0,
  STREAM_DEPLOY_TRIGGER_READER = 1,
  STREAM_DEPLOY_TIME_ALIGN_READER = 2,
  STREAM_DEPLOY_TIME_ALIGN_METADATA_READER = 3,
};

int32_t tEncodeSStreamReaderDeployMsg(SEncoder* pEncoder, const SStreamReaderDeployMsg* pMsg) {
  int32_t code = 0;
  int32_t lino;

  int8_t kind = STREAM_DEPLOY_CALC_READER;
  if (pMsg->triggerReader) {
    kind = STREAM_DEPLOY_TRIGGER_READER;
    if (pMsg->msg.trigger.timeAlignConsumer) {
      kind = STREAM_DEPLOY_TIME_ALIGN_READER;
    } else if (pMsg->msg.trigger.requireLocalVtableRefs) {
      kind = STREAM_DEPLOY_TIME_ALIGN_METADATA_READER;
    }
  }
  TAOS_CHECK_EXIT(tEncodeI8(pEncoder, kind));
  if (pMsg->triggerReader) {
    TAOS_CHECK_EXIT(tEncodeSStreamReaderDeployFromTrigger(pEncoder, &pMsg->msg.trigger));
  } else {
    TAOS_CHECK_EXIT(tEncodeSStreamReaderDeployFromCalc(pEncoder, &pMsg->msg.calc));
  }

  /* Encode pExtSpec for federated (ext-source) trigger readers.
   * A hasExtSpec flag (int8) distinguishes NULL from non-NULL.
   * When present, all SStreamExtTriggerSpec fields are written in order,
   * including encryptedPassword bytes (mnode fills these from sdb in P1 B2). */
  int8_t hasExtSpec = (pMsg->pExtSpec != NULL) ? 1 : 0;
  TAOS_CHECK_EXIT(tEncodeI8(pEncoder, hasExtSpec));
  if (hasExtSpec) {
    const SStreamExtTriggerSpec *pSpec = pMsg->pExtSpec;
    TAOS_CHECK_EXIT(tEncodeCStr(pEncoder, pSpec->sourceName));
    TAOS_CHECK_EXIT(tEncodeI8(pEncoder, pSpec->sourceType));
    TAOS_CHECK_EXIT(tEncodeCStr(pEncoder, pSpec->extDb));
    TAOS_CHECK_EXIT(tEncodeCStr(pEncoder, pSpec->extSchema));
    TAOS_CHECK_EXIT(tEncodeCStr(pEncoder, pSpec->extTable));
    TAOS_CHECK_EXIT(tEncodeCStr(pEncoder, pSpec->tsColumn));
    TAOS_CHECK_EXIT(tEncodeI8(pEncoder, pSpec->precision));
    TAOS_CHECK_EXIT(tEncodeCStr(pEncoder, pSpec->host));
    TAOS_CHECK_EXIT(tEncodeU16(pEncoder, pSpec->port));
    TAOS_CHECK_EXIT(tEncodeCStr(pEncoder, pSpec->user));
    TAOS_CHECK_EXIT(tEncodeBinary(pEncoder, pSpec->encryptedPassword, sizeof(pSpec->encryptedPassword)));
    TAOS_CHECK_EXIT(tEncodeU64(pEncoder, pSpec->connCfgVersion));
    TAOS_CHECK_EXIT(tEncodeCStr(pEncoder, pSpec->options));
    TAOS_CHECK_EXIT(tEncodeI8(pEncoder, pSpec->partitionByTag));
    TAOS_CHECK_EXIT(tEncodeI8(pEncoder, pSpec->partitionByTbname));
    /* Encode prefilter (calc reader WHERE) and triggerPrefilter (trigger reader
     * PRE_FILTER) as nullable C strings: NULL encodes as an empty entry and the
     * length is carried by the string itself. */
    TAOS_CHECK_EXIT(tEncodeCStr(pEncoder, pSpec->prefilter));
    TAOS_CHECK_EXIT(tEncodeCStr(pEncoder, pSpec->triggerPrefilter));
    TAOS_CHECK_EXIT(tEncodeCStr(pEncoder, pSpec->tagCondJson));
    /* Reader deploy must carry the mnode-confirmed external column lists and
     * type mappings, so the snode reader selects remote columns instead of
     * virtual-table column names. */
    TAOS_CHECK_EXIT(tEncodeSStreamExtFixedStringArray(pEncoder, pSpec->triggerColumns, TSDB_COL_NAME_LEN));
    TAOS_CHECK_EXIT(tEncodeSStreamExtColTypeMappings(pEncoder, pSpec->pColMappings, pSpec->numColMappings));
    TAOS_CHECK_EXIT(tEncodeSStreamExtFixedStringArray(pEncoder, pSpec->calcColumns, TSDB_COL_NAME_LEN));
    TAOS_CHECK_EXIT(tEncodeSStreamExtColTypeMappings(pEncoder, pSpec->pCalcMappings, pSpec->numCalcMappings));
    /* partitionTagCols: one entry per PARTITION BY list item, in order. A
     * bare tag stores its name, a complete expression stores an empty name,
     * and a bare tbname stores the dedicated sentinel. The parallel
     * partitionTagExprs array carries every complete expression AST. */
    int32_t numPartTags =
        (pSpec->partitionTagCols != NULL) ? (int32_t)taosArrayGetSize(pSpec->partitionTagCols) : 0;
    TAOS_CHECK_EXIT(tEncodeI32(pEncoder, numPartTags));
    for (int32_t j = 0; j < numPartTags; ++j) {
      TAOS_CHECK_EXIT(tEncodeCStr(pEncoder, (char*)taosArrayGet(pSpec->partitionTagCols, j)));
    }
    /* partitionTagExprs: parallel to partitionTagCols, same length whenever
     * partitionTagCols is non-empty (buildExtSpecs always allocates/frees
     * them together -- see SStreamExtTriggerSpec.partitionTagExprs in
     * streamMsg.h). SArray<char*>, same encode shape as pNotifyAddrUrls. */
    int32_t numPartExprs =
        (pSpec->partitionTagExprs != NULL) ? (int32_t)taosArrayGetSize(pSpec->partitionTagExprs) : 0;
    TAOS_CHECK_EXIT(tEncodeI32(pEncoder, numPartExprs));
    for (int32_t j = 0; j < numPartExprs; ++j) {
      TAOS_CHECK_EXIT(tEncodeCStr(pEncoder, (char*)taosArrayGetP(pSpec->partitionTagExprs, j)));
    }
    /* The rendered SQL fragment is dialect-specific; the InfluxDB 1.8 reader needs the
     * PRE_FILTER AST so the provider can render InfluxQL itself.  The AST is *not* part of
     * this spec: a reader deploy message nested in the heartbeat response has no length
     * frame, so a trailing field here would be decoded as the next reader/action by a peer
     * that predates it.  It travels in STREAM_EXT_PREFILTER_AST_FRAME_MAGIC instead. */
  }

_exit:

  return code;
}

int32_t tEncodeSStreamTaskAddr(SEncoder* pEncoder, const SStreamTaskAddr* pMsg) {
  int32_t code = 0;
  int32_t lino;

  TAOS_CHECK_EXIT(tEncodeI64(pEncoder, pMsg->taskId));
  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, pMsg->nodeId));
  TAOS_CHECK_EXIT(tEncodeSEpSet(pEncoder, &pMsg->epset));

_exit:

  return code;
}

int32_t tEncodeSStreamRunnerTarget(SEncoder* pEncoder, const SStreamRunnerTarget* pMsg) {
  int32_t code = 0;
  int32_t lino;

  TAOS_CHECK_EXIT(tEncodeSStreamTaskAddr(pEncoder, &pMsg->addr));
  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, pMsg->execReplica));

_exit:

  return code;
}

/*
 * Duration-tag references are carried in the existing duration slots instead of
 * appending fields to SStreamTriggerDeployMsg.  Trigger deploy messages are not
 * length-delimited inside the heartbeat response, so an old decoder would
 * otherwise consume the appended bytes as the next task/section.
 *
 * Literal durations are always non-negative.  Reserve the values immediately
 * above INT64_MIN for tag column ids.
 */
static int64_t encodeDurationTagRef(int64_t duration, col_id_t colId) {
  return colId > 0 ? INT64_MIN + (int64_t)colId : duration;
}

static bool decodeDurationTagRef(int64_t* pDuration, col_id_t* pColId) {
  int64_t maxTagRef = INT64_MIN + INT16_MAX;
  if (*pDuration <= INT64_MIN || *pDuration > maxTagRef) {
    return false;
  }

  *pColId = (col_id_t)(*pDuration - INT64_MIN);
  *pDuration = 0;
  return true;
}

static int32_t encodeCountTagRef(int32_t count, col_id_t colId) {
  return colId > 0 ? INT32_MIN + (int32_t)colId : count;
}

static bool decodeCountTagRef(int32_t* pCount, col_id_t* pColId) {
  int32_t maxTagRef = INT32_MIN + INT16_MAX;
  if (*pCount <= INT32_MIN || *pCount > maxTagRef) {
    return false;
  }

  *pColId = (col_id_t)(*pCount - INT32_MIN);
  *pCount = 0;
  return true;
}

int32_t tEncodeSStreamTriggerDeployMsg(SEncoder* pEncoder, const SStreamTriggerDeployMsg* pMsg) {
  int32_t code = 0;
  int32_t lino;
  int32_t addOptions = pMsg->addOptions;
  if (pMsg->timeConfig.timezone[0] != '\0') {
    BIT_FLAG_SET_MASK(addOptions, STREAM_OPTION_TIME_CONFIG_PRESENT);
  }
  if (pMsg->pCalcReadVgIds != NULL) {
    BIT_FLAG_SET_MASK(addOptions, STREAM_OPTION_CALC_READ_VGROUPS);
  }
  if (pMsg->triggerSourceColIds != NULL && taosArrayGetSize(pMsg->triggerSourceColIds) > 0) {
    BIT_FLAG_SET_MASK(addOptions, STREAM_OPTION_TRIGGER_SOURCE_COLS);
  }

  TAOS_CHECK_EXIT(tEncodeI8(pEncoder, pMsg->triggerType));
  TAOS_CHECK_EXIT(tEncodeI8(pEncoder, pMsg->igDisorder));
  TAOS_CHECK_EXIT(tEncodeI8(pEncoder, pMsg->fillHistory));
  TAOS_CHECK_EXIT(tEncodeI8(pEncoder, pMsg->fillHistoryFirst));
  TAOS_CHECK_EXIT(tEncodeI8(pEncoder, pMsg->lowLatencyCalc));
  TAOS_CHECK_EXIT(tEncodeI8(pEncoder, pMsg->igNoDataTrigger));
  TAOS_CHECK_EXIT(tEncodeI8(pEncoder, pMsg->enableMultiGroupCalc));
  TAOS_CHECK_EXIT(tEncodeI8(pEncoder, pMsg->isTriggerTblVirt));
  TAOS_CHECK_EXIT(tEncodeI8(pEncoder, pMsg->triggerHasPF));
  TAOS_CHECK_EXIT(tEncodeI8(pEncoder, pMsg->isTriggerTblStb));
  int32_t partitionColsLen = pMsg->partitionCols == NULL ? 0 : (int32_t)strlen((char*)pMsg->partitionCols) + 1;
  TAOS_CHECK_EXIT(tEncodeBinary(pEncoder, pMsg->partitionCols, partitionColsLen));
  int32_t len = pMsg->rollupTagCols == NULL ? 0 : (int32_t)strlen((char*)pMsg->rollupTagCols) + 1;
  TAOS_CHECK_EXIT(tEncodeBinary(pEncoder, pMsg->rollupTagCols, len));

  int32_t addrSize = (int32_t)taosArrayGetSize(pMsg->pNotifyAddrUrls);
  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, addrSize));
  for (int32_t i = 0; i < addrSize; ++i) {
    const char *url = taosArrayGetP(pMsg->pNotifyAddrUrls, i);
    TAOS_CHECK_EXIT(tEncodeBinary(pEncoder, url, NULL == url ? 0 : (int32_t)strlen(url) + 1));
  }
  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, pMsg->notifyEventTypes));
  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, addOptions));
  TAOS_CHECK_EXIT(tEncodeI8(pEncoder, pMsg->notifyHistory));

  TAOS_CHECK_EXIT(tEncodeI64(pEncoder, encodeDurationTagRef(pMsg->maxDelay, pMsg->maxDelayTagColId)));
  TAOS_CHECK_EXIT(tEncodeI64(pEncoder, pMsg->fillHistoryStartTime));
  TAOS_CHECK_EXIT(tEncodeI64(pEncoder, pMsg->watermark));
  TAOS_CHECK_EXIT(tEncodeI64(pEncoder, pMsg->expiredTime));
  TAOS_CHECK_EXIT(tEncodeI64(pEncoder, pMsg->idleTimeoutMs));

  switch (pMsg->triggerType) {
    case WINDOW_TYPE_SESSION: {
      // session trigger
      TAOS_CHECK_EXIT(tEncodeI16(pEncoder, pMsg->trigger.session.slotId));
      TAOS_CHECK_EXIT(tEncodeI64(pEncoder, pMsg->trigger.session.sessionVal));
      break;
    }
    case WINDOW_TYPE_STATE: {
      /*
       * state trigger - always v2 format:
       * I16(STATE_WIN_SLOT_SENTINEL_V2) + I32(slotNum)
       *   + N*I16(slotId) + ...
       */
      int32_t slotNum = pMsg->trigger.stateWin.pSlotIds == NULL ?
        0 : taosArrayGetSize(pMsg->trigger.stateWin.pSlotIds);
      TAOS_CHECK_EXIT(
        tEncodeI16(pEncoder, STATE_WIN_SLOT_SENTINEL_V2));
      TAOS_CHECK_EXIT(tEncodeI32(pEncoder, slotNum));
      for (int32_t i = 0; i < slotNum; ++i) {
        TAOS_CHECK_EXIT(tEncodeI16(
          pEncoder,
          *(int16_t*)taosArrayGet(
            pMsg->trigger.stateWin.pSlotIds, i)));
      }
      TAOS_CHECK_EXIT(tEncodeI16(pEncoder, pMsg->trigger.stateWin.extend));
      TAOS_CHECK_EXIT(tEncodeI32(pEncoder, pMsg->trigger.stateWin.trueForType));
      TAOS_CHECK_EXIT(tEncodeI32(pEncoder, encodeCountTagRef(pMsg->trigger.stateWin.trueForCount,
                                                            pMsg->trigger.stateWin.trueForCountTagColId)));
      TAOS_CHECK_EXIT(tEncodeI64(pEncoder, encodeDurationTagRef(pMsg->trigger.stateWin.trueForDuration,
                                                                pMsg->trigger.stateWin.trueForDurationTagColId)));
      int32_t stateWindowZerothLen =
          pMsg->trigger.stateWin.zeroth == NULL ? 0 : (int32_t)strlen((char*)pMsg->trigger.stateWin.zeroth) + 1;
      TAOS_CHECK_EXIT(tEncodeBinary(pEncoder, pMsg->trigger.stateWin.zeroth, stateWindowZerothLen));
      int32_t stateWindowExprLen =
          pMsg->trigger.stateWin.expr == NULL ? 0 : (int32_t)strlen((char*)pMsg->trigger.stateWin.expr) + 1;
      TAOS_CHECK_EXIT(tEncodeBinary(pEncoder, pMsg->trigger.stateWin.expr, stateWindowExprLen));
      break;
    }
    case WINDOW_TYPE_INTERVAL: {
      // slide trigger
      TAOS_CHECK_EXIT(tEncodeI8(pEncoder, pMsg->trigger.sliding.intervalUnit));
      TAOS_CHECK_EXIT(tEncodeI8(pEncoder, pMsg->trigger.sliding.slidingUnit));
      TAOS_CHECK_EXIT(tEncodeI8(pEncoder, pMsg->trigger.sliding.offsetUnit));
      TAOS_CHECK_EXIT(tEncodeI8(pEncoder, pMsg->trigger.sliding.soffsetUnit));
      TAOS_CHECK_EXIT(tEncodeI8(pEncoder, pMsg->trigger.sliding.precision));
      TAOS_CHECK_EXIT(tEncodeI64(pEncoder, pMsg->trigger.sliding.interval));
      TAOS_CHECK_EXIT(tEncodeI64(pEncoder, pMsg->trigger.sliding.offset));
      TAOS_CHECK_EXIT(tEncodeI64(pEncoder, pMsg->trigger.sliding.sliding));
      TAOS_CHECK_EXIT(tEncodeI64(pEncoder, pMsg->trigger.sliding.soffset));
      break;
    }
    case WINDOW_TYPE_EVENT: {
      // event trigger
      int32_t eventWindowStartCondLen = pMsg->trigger.event.startCond == NULL ? 0 : (int32_t)strlen((char*)pMsg->trigger.event.startCond) + 1;
      int32_t eventWindowEndCondLen = pMsg->trigger.event.endCond == NULL ? 0 : (int32_t)strlen((char*)pMsg->trigger.event.endCond) + 1;

      TAOS_CHECK_EXIT(tEncodeBinary(pEncoder, pMsg->trigger.event.startCond, eventWindowStartCondLen));
      TAOS_CHECK_EXIT(tEncodeBinary(pEncoder, pMsg->trigger.event.endCond, eventWindowEndCondLen));
      TAOS_CHECK_EXIT(tEncodeI32(pEncoder, pMsg->trigger.event.trueForType));
      TAOS_CHECK_EXIT(tEncodeI32(pEncoder, encodeCountTagRef(pMsg->trigger.event.trueForCount,
                                                              pMsg->trigger.event.trueForCountTagColId)));
      TAOS_CHECK_EXIT(tEncodeI64(pEncoder, encodeDurationTagRef(pMsg->trigger.event.trueForDuration,
                                                                pMsg->trigger.event.trueForDurationTagColId)));
      TAOS_CHECK_EXIT(tEncodeI32(pEncoder, pMsg->trigger.event.startTrueForType));
      TAOS_CHECK_EXIT(tEncodeI32(pEncoder, encodeCountTagRef(pMsg->trigger.event.startTrueForCount,
                                                              pMsg->trigger.event.startTrueForCountTagColId)));
      TAOS_CHECK_EXIT(tEncodeI64(pEncoder, encodeDurationTagRef(pMsg->trigger.event.startTrueForDuration,
                                                                pMsg->trigger.event.startTrueForDurationTagColId)));
      TAOS_CHECK_EXIT(tEncodeI32(pEncoder, pMsg->trigger.event.endTrueForType));
      TAOS_CHECK_EXIT(tEncodeI32(pEncoder, encodeCountTagRef(pMsg->trigger.event.endTrueForCount,
                                                              pMsg->trigger.event.endTrueForCountTagColId)));
      TAOS_CHECK_EXIT(tEncodeI64(pEncoder, encodeDurationTagRef(pMsg->trigger.event.endTrueForDuration,
                                                                pMsg->trigger.event.endTrueForDurationTagColId)));
      break;
    }
    case WINDOW_TYPE_COUNT: {
      // count trigger
      int32_t countWindowCondColsLen = pMsg->trigger.count.condCols == NULL ? 0 : (int32_t)strlen((char*)pMsg->trigger.count.condCols) + 1;
      TAOS_CHECK_EXIT(tEncodeBinary(pEncoder, pMsg->trigger.count.condCols, countWindowCondColsLen));

      TAOS_CHECK_EXIT(tEncodeI64(pEncoder, pMsg->trigger.count.countVal));
      TAOS_CHECK_EXIT(tEncodeI64(pEncoder, pMsg->trigger.count.sliding));
      break;
    }
    case WINDOW_TYPE_PERIOD: {
      // period trigger
      TAOS_CHECK_EXIT(tEncodeI8(pEncoder, pMsg->trigger.period.periodUnit));
      TAOS_CHECK_EXIT(tEncodeI8(pEncoder, pMsg->trigger.period.offsetUnit));
      TAOS_CHECK_EXIT(tEncodeI8(pEncoder, pMsg->trigger.period.precision));
      TAOS_CHECK_EXIT(tEncodeI64(pEncoder, pMsg->trigger.period.period));
      TAOS_CHECK_EXIT(tEncodeI64(pEncoder, pMsg->trigger.period.offset));
      break;
    }
    default:
      TAOS_CHECK_EXIT(TSDB_CODE_MND_STREAM_INTERNAL_ERROR);
      break;
  }

  TAOS_CHECK_EXIT(tEncodeI64(pEncoder, pMsg->eventTypes));
  TAOS_CHECK_EXIT(tEncodeI64(pEncoder, pMsg->placeHolderBitmap));
  TAOS_CHECK_EXIT(tEncodeI16(pEncoder, pMsg->calcTsSlotId));
  TAOS_CHECK_EXIT(tEncodeI16(pEncoder, pMsg->triTsSlotId));
  TAOS_CHECK_EXIT(tEncodeI16(pEncoder, pMsg->calcPkSlotId));
  TAOS_CHECK_EXIT(tEncodeI16(pEncoder, pMsg->triPkSlotId));
  int32_t triggerPrevFilterLen = (pMsg->triggerPrevFilter == NULL) ? 0 : ((int32_t)strlen(pMsg->triggerPrevFilter) + 1);
  TAOS_CHECK_EXIT(tEncodeBinary(pEncoder, pMsg->triggerPrevFilter, triggerPrevFilterLen));
  int32_t triggerScanPlanLen = (pMsg->triggerScanPlan == NULL) ? 0 : ((int32_t)strlen(pMsg->triggerScanPlan) + 1);
  TAOS_CHECK_EXIT(tEncodeBinary(pEncoder, pMsg->triggerScanPlan, triggerScanPlanLen));
  int32_t calcCacheScanPlanLen = (pMsg->calcCacheScanPlan == NULL) ? 0 : ((int32_t)strlen(pMsg->calcCacheScanPlan) + 1);
  TAOS_CHECK_EXIT(tEncodeBinary(pEncoder, pMsg->calcCacheScanPlan, calcCacheScanPlanLen));
  int32_t readerNum = taosArrayGetSize(pMsg->readerList);
  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, readerNum));
  for (int32_t i = 0; i < readerNum; ++i) {
    SStreamTaskAddr* pAddr = (SStreamTaskAddr*)taosArrayGet(pMsg->readerList, i);
    TAOS_CHECK_EXIT(tEncodeSStreamTaskAddr(pEncoder, pAddr));
  }

  int32_t runnerNum = taosArrayGetSize(pMsg->runnerList);
  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, runnerNum));
  for (int32_t i = 0; i < runnerNum; ++i) {
    SStreamRunnerTarget* pTarget = (SStreamRunnerTarget*)taosArrayGet(pMsg->runnerList, i);
    TAOS_CHECK_EXIT(tEncodeSStreamRunnerTarget(pEncoder, pTarget));
  }

  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, pMsg->leaderSnodeId));
  TAOS_CHECK_EXIT(tEncodeBinary(pEncoder, pMsg->streamName, (int32_t)strlen(pMsg->streamName) + 1));
  TAOS_CHECK_EXIT(tEncodeI8(pEncoder, pMsg->precision));
  TAOS_CHECK_EXIT(tEncodeI8(pEncoder, pMsg->nodelayCreateSubtable));
  if (BIT_FLAG_TEST_MASK(addOptions, STREAM_OPTION_TIME_CONFIG_PRESENT)) {
    TAOS_CHECK_EXIT(tEncodeCStr(pEncoder, pMsg->timeConfig.timezone));
    TAOS_CHECK_EXIT(tEncodeI8(pEncoder, pMsg->timeConfig.firstDayOfWeek));
  }
  // State START/END requires a full-cluster upgrade; mixed-version deployment is unsupported,
  // so these appended fields do not need a connected-server version gate.
  if (pMsg->triggerType == WINDOW_TYPE_STATE) {
    TAOS_CHECK_EXIT(tEncodeI32(pEncoder, pMsg->trigger.stateWin.startTrueForType));
    TAOS_CHECK_EXIT(tEncodeI32(pEncoder, pMsg->trigger.stateWin.startTrueForCount));
    TAOS_CHECK_EXIT(tEncodeI64(pEncoder, pMsg->trigger.stateWin.startTrueForDuration));
    TAOS_CHECK_EXIT(tEncodeI32(pEncoder, pMsg->trigger.stateWin.endTrueForType));
    TAOS_CHECK_EXIT(tEncodeI32(pEncoder, pMsg->trigger.stateWin.endTrueForCount));
    TAOS_CHECK_EXIT(tEncodeI64(pEncoder, pMsg->trigger.stateWin.endTrueForDuration));
  }
  if (pMsg->pCalcReadVgIds != NULL) {
    int32_t vgCount = taosArrayGetSize(pMsg->pCalcReadVgIds);
    TAOS_CHECK_EXIT(tEncodeI32(pEncoder, vgCount));
    for (int32_t i = 0; i < vgCount; ++i) {
      const int32_t* pVgId = taosArrayGet(pMsg->pCalcReadVgIds, i);
      TAOS_CHECK_EXIT(tEncodeI32(pEncoder, *pVgId));
    }
  }
  if (BIT_FLAG_TEST_MASK(addOptions, STREAM_OPTION_TRIGGER_SOURCE_COLS)) {
    int32_t sourceColNum = taosArrayGetSize(pMsg->triggerSourceColIds);
    TAOS_CHECK_EXIT(tEncodeI32(pEncoder, sourceColNum));
    for (int32_t i = 0; i < sourceColNum; ++i) {
      TAOS_CHECK_EXIT(tEncodeI16(pEncoder, *(col_id_t*)taosArrayGet(pMsg->triggerSourceColIds, i)));
    }
  }

_exit:

  return code;
}


int32_t tSerializeSFieldWithOptions(SEncoder* pEncoder, const SFieldWithOptions *pField) {
  int32_t code = 0;
  int32_t lino;

  TAOS_CHECK_EXIT(tEncodeCStr(pEncoder, pField->name));
  TAOS_CHECK_EXIT(tEncodeU8(pEncoder, pField->type));
  TAOS_CHECK_EXIT(tEncodeI8(pEncoder, pField->flags));
  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, pField->bytes));
  TAOS_CHECK_EXIT(tEncodeU32(pEncoder, pField->compress));
  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, pField->typeMod));

_exit:

  return code;
}


int32_t tEncodeSStreamRunnerDeployMsg(SEncoder* pEncoder, const SStreamRunnerDeployMsg* pMsg) {
  int32_t code = 0;
  int32_t lino;

  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, pMsg->execReplica));
  TAOS_CHECK_EXIT(tEncodeBinary(pEncoder, pMsg->streamName, (int32_t)strlen(pMsg->streamName) + 1));
  TAOS_CHECK_EXIT(tEncodeBinary(pEncoder, pMsg->pPlan, NULL == pMsg->pPlan ? 0 : (int32_t)strlen(pMsg->pPlan) + 1));
  TAOS_CHECK_EXIT(tEncodeBinary(pEncoder, pMsg->outDBFName, NULL == pMsg->outDBFName ? 0 : (int32_t)strlen(pMsg->outDBFName) + 1));
  TAOS_CHECK_EXIT(tEncodeBinary(pEncoder, pMsg->outTblName, NULL == pMsg->outTblName ? 0 : (int32_t)strlen(pMsg->outTblName) + 1));
  TAOS_CHECK_EXIT(tEncodeI8(pEncoder, pMsg->outTblType));
  TAOS_CHECK_EXIT(tEncodeI8(pEncoder, pMsg->calcNotifyOnly));
  TAOS_CHECK_EXIT(tEncodeI8(pEncoder, pMsg->topPlan));

  int32_t addrSize = (int32_t)taosArrayGetSize(pMsg->pNotifyAddrUrls);
  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, addrSize));
  for (int32_t i = 0; i < addrSize; ++i) {
    const char *url = taosArrayGetP(pMsg->pNotifyAddrUrls, i);
    TAOS_CHECK_EXIT(tEncodeBinary(pEncoder, url, NULL == url ? 0 : (int32_t)strlen(url) + 1));
  }
  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, pMsg->addOptions));

  int32_t outColNum = (int32_t)taosArrayGetSize(pMsg->outCols);
  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, outColNum));
  for (int32_t i = 0; i < outColNum; ++i) {
    SFieldWithOptions *pCol = taosArrayGet(pMsg->outCols, i);
    TAOS_CHECK_EXIT(tSerializeSFieldWithOptions(pEncoder, pCol));
  }

  int32_t outTagNum = (int32_t)taosArrayGetSize(pMsg->outTags);
  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, outTagNum));
  for (int32_t i = 0; i < outTagNum; ++i) {
    SFieldWithOptions *pTag = taosArrayGet(pMsg->outTags, i);
    TAOS_CHECK_EXIT(tSerializeSFieldWithOptions(pEncoder, pTag));
  }

  TAOS_CHECK_EXIT(tEncodeU64(pEncoder, pMsg->outStbUid));
  TAOS_CHECK_EXIT(tEncodeI64(pEncoder, pMsg->outStbSversion));

  TAOS_CHECK_EXIT(tEncodeBinary(pEncoder, pMsg->subTblNameExpr, NULL == pMsg->subTblNameExpr ? 0 : (int32_t)strlen(pMsg->subTblNameExpr) + 1));
  TAOS_CHECK_EXIT(tEncodeBinary(pEncoder, pMsg->tagValueExpr, NULL == pMsg->tagValueExpr ? 0 : (int32_t)strlen(pMsg->tagValueExpr) + 1));

  int32_t forceOutColsSize = (int32_t)taosArrayGetSize(pMsg->forceOutCols);
  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, forceOutColsSize));
  for (int32_t i = 0; i < forceOutColsSize; ++i) {
    SStreamOutCol *pCoutCol = (SStreamOutCol*)taosArrayGet(pMsg->forceOutCols, i);
    int32_t        exprLen = pCoutCol->expr == NULL ? 0 : (int32_t)strlen((char*)pCoutCol->expr) + 1;

    TAOS_CHECK_EXIT(tEncodeBinary(pEncoder, pCoutCol->expr, exprLen));
    TAOS_CHECK_EXIT(tEncodeU8(pEncoder, pCoutCol->type.type));
    TAOS_CHECK_EXIT(tEncodeU8(pEncoder, pCoutCol->type.precision));
    TAOS_CHECK_EXIT(tEncodeU8(pEncoder, pCoutCol->type.scale));
    TAOS_CHECK_EXIT(tEncodeI32(pEncoder, pCoutCol->type.bytes));
  }

  TAOS_CHECK_EXIT(tEncodeI8(pEncoder, pMsg->lowLatencyCalc));

  // colCids and tagCids - always encode size (0 if NULL) for compatibility
  int32_t colCidsSize = (int32_t)taosArrayGetSize(pMsg->colCids);
  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, colCidsSize));
  if (colCidsSize > 0) {
    for (int32_t i = 0; i < colCidsSize; ++i) {
      int16_t* pCid = (int16_t*)taosArrayGet(pMsg->colCids, i);
      TAOS_CHECK_EXIT(tEncodeI16(pEncoder, *pCid));
    }
  }

  int32_t tagCidsSize = (int32_t)taosArrayGetSize(pMsg->tagCids);
  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, tagCidsSize));
  if (tagCidsSize > 0) {
    for (int32_t i = 0; i < tagCidsSize; ++i) {
      int16_t* pCid = (int16_t*)taosArrayGet(pMsg->tagCids, i);
      TAOS_CHECK_EXIT(tEncodeI16(pEncoder, *pCid));
    }
  }

  int32_t outStbFullColNum = (int32_t)taosArrayGetSize(pMsg->outStbFullCols);
  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, outStbFullColNum));
  for (int32_t i = 0; i < outStbFullColNum; ++i) {
    SFieldWithOptions* pCol = taosArrayGet(pMsg->outStbFullCols, i);
    TAOS_CHECK_EXIT(tSerializeSFieldWithOptions(pEncoder, pCol));
  }

  int32_t outStbFullColCidsSize = (int32_t)taosArrayGetSize(pMsg->outStbFullColCids);
  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, outStbFullColCidsSize));
  if (outStbFullColCidsSize > 0) {
    for (int32_t i = 0; i < outStbFullColCidsSize; ++i) {
      int16_t* pCid = (int16_t*)taosArrayGet(pMsg->outStbFullColCids, i);
      TAOS_CHECK_EXIT(tEncodeI16(pEncoder, *pCid));
    }
  }

_exit:

  return code;
}

static bool isAlignedReaderDeployment(const SStreamReaderDeployMsg* reader) {
  return reader->triggerReader && (reader->msg.trigger.timeAlignConsumer || reader->msg.trigger.requireLocalVtableRefs);
}

static bool isAlignedRunnerDeployment(const SStreamRunnerDeployMsg* runner) {
  return runner->topPlan && BIT_FLAG_TEST_MASK(runner->addOptions, STREAM_OPTION_TIME_ALIGN);
}

int32_t tEncodeSStmTaskDeploy(SEncoder* pEncoder, const SStmTaskDeploy* pTask) {
  int32_t code = 0;
  int32_t lino;

  int32_t wireType = pTask->task.type;
  if (wireType == STREAM_READER_TASK && isAlignedReaderDeployment(&pTask->msg.reader)) {
    wireType = STREAM_WIRE_ALIGNED_READER_DEPLOY;
  } else if (wireType == STREAM_TRIGGER_TASK && pTask->msg.trigger.reloadCheckpointVersion > 0) {
    wireType = STREAM_WIRE_RELOADED_TRIGGER_DEPLOY;
  } else if (wireType == STREAM_TRIGGER_TASK &&
             BIT_FLAG_TEST_MASK(pTask->msg.trigger.addOptions, STREAM_OPTION_TIME_ALIGN)) {
    wireType = STREAM_WIRE_ALIGNED_TRIGGER_DEPLOY;
  } else if (wireType == STREAM_RUNNER_TASK && isAlignedRunnerDeployment(&pTask->msg.runner)) {
    wireType = STREAM_WIRE_ALIGNED_RUNNER_DEPLOY;
  }
  TAOS_CHECK_EXIT(tEncodeStreamTaskHeader(pEncoder, (const SStreamTask*)&pTask->task, wireType));
  switch (pTask->task.type) {
    case STREAM_READER_TASK:
      TAOS_CHECK_EXIT(tEncodeSStreamReaderDeployMsg(pEncoder, &pTask->msg.reader));
      break;
    case STREAM_TRIGGER_TASK:
      TAOS_CHECK_EXIT(tEncodeSStreamTriggerDeployMsg(pEncoder, &pTask->msg.trigger));
      if (wireType == STREAM_WIRE_RELOADED_TRIGGER_DEPLOY) {
        TAOS_CHECK_EXIT(tEncodeI32(pEncoder, pTask->msg.trigger.reloadCheckpointVersion));
      }
      break;
    case STREAM_RUNNER_TASK:
      TAOS_CHECK_EXIT(tEncodeSStreamRunnerDeployMsg(pEncoder, &pTask->msg.runner));
      break;
    default:
      TAOS_CHECK_EXIT(TSDB_CODE_MND_STREAM_INTERNAL_ERROR);
      break;
  }
  
_exit:

  return code;
}


int32_t tEncodeSStmStreamDeploy(SEncoder* pEncoder, const SStmStreamDeploy* pStream) {
  int32_t code = 0;
  int32_t lino;

  TAOS_CHECK_EXIT(tEncodeI64(pEncoder, pStream->streamId));

  int32_t readerNum = taosArrayGetSize(pStream->readerTasks);
  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, readerNum));
  for (int32_t i = 0; i < readerNum; ++i) {
    SStmTaskDeploy* pDeploy = taosArrayGet(pStream->readerTasks, i);
    TAOS_CHECK_EXIT(tEncodeSStmTaskDeploy(pEncoder, pDeploy));
  }

  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, pStream->triggerTask ? 1 : 0));
  if (pStream->triggerTask) {
    TAOS_CHECK_EXIT(tEncodeSStmTaskDeploy(pEncoder, pStream->triggerTask));
  }
  
  int32_t runnerNum = taosArrayGetSize(pStream->runnerTasks);
  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, runnerNum));
  for (int32_t i = 0; i < runnerNum; ++i) {
    SStmTaskDeploy* pDeploy = taosArrayGet(pStream->runnerTasks, i);
    TAOS_CHECK_EXIT(tEncodeSStmTaskDeploy(pEncoder, pDeploy));
  }

_exit:

  return code;
}

int32_t tEncodeSStreamMsg(SEncoder* pEncoder, const SStreamMsg* pMsg) {
  int32_t code = 0;
  int32_t lino = 0;

  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, pMsg->msgType));

_exit:
  return code;
}

int32_t tDecodeSStreamMsg(SDecoder* pDecoder, SStreamMsg* pMsg) {
  int32_t code = 0;
  int32_t lino;

  int32_t type = 0;
  TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &type));
  pMsg->msgType = type;

_exit:
  return code;
}

int32_t tEncodeSStreamStartTaskMsg(SEncoder* pEncoder, const SStreamStartTaskMsg* pStart) {
  int32_t code = 0;
  int32_t lino;

  TAOS_CHECK_EXIT(tEncodeSStreamMsg(pEncoder, &pStart->header));

_exit:

  return code;
}

int32_t tEncodeSStreamTaskStart(SEncoder* pEncoder, const SStreamTaskStart* pTask) {
  int32_t code = 0;
  int32_t lino;

  TAOS_CHECK_EXIT(tEncodeStreamTask(pEncoder, (SStreamTask*)&pTask->task));
  TAOS_CHECK_EXIT(tEncodeSStreamStartTaskMsg(pEncoder, (SStreamStartTaskMsg*)&pTask->startMsg));

_exit:

  return code;
}

int32_t tSerializeStreamReloadProbe(void* buf, int32_t len, const SStreamReloadProbe* probe) {
  SEncoder enc = {0};
  tEncoderInit(&enc, buf, len);
  int32_t code = tStartEncode(&enc);
  if (!code) code = tEncodeI8(&enc, probe->mode);
  if (!code) code = tEncodeI64(&enc, probe->streamId);
  if (!code) code = tEncodeI64(&enc, probe->taskId);
  if (!code) code = tEncodeI64(&enc, probe->seriousId);
  if (!code) code = tEncodeI64(&enc, probe->operation);
  if (!code) code = tEncodeI32(&enc, probe->transaction);
  if (!code) code = tEncodeI32(&enc, probe->version);
  if (!code) tEndEncode(&enc);
  int32_t result = code ? code : enc.pos;
  tEncoderClear(&enc);
  return result;
}

int32_t tDeserializeStreamReloadProbe(const void* buf, int32_t len, SStreamReloadProbe* probe) {
  SDecoder dec = {0};
  if (!buf || len <= 0) return TSDB_CODE_INVALID_MSG;
  tDecoderInit(&dec, (void*)buf, len);
  int32_t code = tStartDecode(&dec);
  if (!code) code = tDecodeI8(&dec, &probe->mode);
  if (!code) code = tDecodeI64(&dec, &probe->streamId);
  if (!code) code = tDecodeI64(&dec, &probe->taskId);
  if (!code) code = tDecodeI64(&dec, &probe->seriousId);
  if (!code) code = tDecodeI64(&dec, &probe->operation);
  if (!code) code = tDecodeI32(&dec, &probe->transaction);
  if (!code) code = tDecodeI32(&dec, &probe->version);
  if (!code && (!tDecodeIsEnd(&dec) || !probe->streamId || !probe->taskId || probe->mode < STREAM_RELOAD_OBSERVE ||
                probe->mode > STREAM_RELOAD_VERIFY_CANDIDATE_STOP))
    code = TSDB_CODE_INVALID_MSG;
  tDecoderClear(&dec);
  return code;
}

int32_t tEncodeSStreamUndeployTaskMsg(SEncoder* pEncoder, const SStreamUndeployTaskMsg* pUndeploy) {
  int32_t code = 0;
  int32_t lino;

  TAOS_CHECK_EXIT(tEncodeSStreamMsg(pEncoder, &pUndeploy->header));
  TAOS_CHECK_EXIT(tEncodeI8(pEncoder, pUndeploy->doCheckpoint));
  TAOS_CHECK_EXIT(tEncodeI8(pEncoder, pUndeploy->doCleanup));

_exit:

  return code;
}

int32_t tEncodeSStreamTaskUndeploy(SEncoder* pEncoder, const SStreamTaskUndeploy* pTask) {
  int32_t code = 0;
  int32_t lino;

  TAOS_CHECK_EXIT(tEncodeStreamTask(pEncoder, (SStreamTask*)&pTask->task));
  TAOS_CHECK_EXIT(tEncodeSStreamUndeployTaskMsg(pEncoder, (SStreamUndeployTaskMsg*)&pTask->undeployMsg));

_exit:

  return code;
}


int32_t tEncodeSStreamRecalcReq(SEncoder* pEncoder, const SStreamRecalcReq* recalc) {
  int32_t code = 0;
  int32_t lino;

  TAOS_CHECK_EXIT(tEncodeI64(pEncoder, recalc->recalcId));
  TAOS_CHECK_EXIT(tEncodeI64(pEncoder, recalc->start));
  TAOS_CHECK_EXIT(tEncodeI64(pEncoder, recalc->end));

_exit:

  return code;
}

int32_t tEncodeSStreamMgmtRspCont(SEncoder* pEncoder, SStreamMsgType msgType, const SStreamMgmtRspCont* pRsp) {
  int32_t code = 0;
  int32_t lino;

  switch (msgType) {
    case STREAM_MSG_ORIGTBL_READER_INFO:
    case STREAM_MSG_MIXED_ORIGTBL_READER_INFO: {
      int32_t vgNum = taosArrayGetSize(pRsp->vgIds);
      TAOS_CHECK_EXIT(tEncodeI32(pEncoder, vgNum));

      for (int32_t i = 0; i < vgNum; ++i) {
        int32_t* vgId = taosArrayGet(pRsp->vgIds, i);
        TAOS_CHECK_EXIT(tEncodeI32(pEncoder, *vgId));
      }

      int32_t readerNum = taosArrayGetSize(pRsp->readerList);
      TAOS_CHECK_EXIT(tEncodeI32(pEncoder, readerNum));
      
      for (int32_t i = 0; i < readerNum; ++i) {
        SStreamTaskAddr* addr = taosArrayGet(pRsp->readerList, i);
        TAOS_CHECK_EXIT(tEncodeSStreamTaskAddr(pEncoder, addr));
      }
      if (msgType == STREAM_MSG_MIXED_ORIGTBL_READER_INFO) {
        int32_t externalNum = pRsp->pExtOrigTblReaders == NULL ? 0 : taosArrayGetSize(pRsp->pExtOrigTblReaders);
        TAOS_CHECK_EXIT(tEncodeI32(pEncoder, externalNum));
        for (int32_t i = 0; i < externalNum; ++i) {
          TAOS_CHECK_EXIT(tEncodeSStreamExtOrigTblReaderRsp(pEncoder, taosArrayGet(pRsp->pExtOrigTblReaders, i)));
        }
      }
      break;
    }
    case STREAM_MSG_UPDATE_RUNNER: {
      int32_t runnerNum = taosArrayGetSize(pRsp->runnerList);
      TAOS_CHECK_EXIT(tEncodeI32(pEncoder, runnerNum));
      
      for (int32_t i = 0; i < runnerNum; ++i) {
        SStreamRunnerTarget* target = taosArrayGet(pRsp->runnerList, i);
        TAOS_CHECK_EXIT(tEncodeSStreamRunnerTarget(pEncoder, target));
      }
      break;
    }
    case STREAM_MSG_USER_RECALC: {
      int32_t recalcNum = taosArrayGetSize(pRsp->recalcList);
      TAOS_CHECK_EXIT(tEncodeI32(pEncoder, recalcNum));
      
      for (int32_t i = 0; i < recalcNum; ++i) {
        SStreamRecalcReq* recalc = taosArrayGet(pRsp->recalcList, i);
        TAOS_CHECK_EXIT(tEncodeSStreamRecalcReq(pEncoder, recalc));
      }
      break;
    }
    case STREAM_MSG_RUNNER_ORIGTBL_READER: {
      int32_t rspNum = taosArrayGetSize(pRsp->execRspList);
      TAOS_CHECK_EXIT(tEncodeI32(pEncoder, rspNum));
      
      for (int32_t i = 0; i < rspNum; ++i) {
        SStreamOReaderDeployRsp* pDeployRsp = taosArrayGet(pRsp->execRspList, i);
        TAOS_CHECK_EXIT(tEncodeI32(pEncoder, pDeployRsp->execId));
        int32_t vgNum = taosArrayGetSize(pDeployRsp->vgList);
        TAOS_CHECK_EXIT(tEncodeI32(pEncoder, vgNum));
        for (int32_t n = 0; n < vgNum; ++n) {
          TAOS_CHECK_EXIT(tEncodeSStreamTaskAddr(pEncoder, taosArrayGet(pDeployRsp->vgList, n)));
        }
      }
      break;
    }
    case STREAM_MSG_EXT_ORIGTBL_READER_INFO:
      TAOS_CHECK_EXIT(tEncodeSStreamExtOrigTblReaderRsp(pEncoder, pRsp->pExtOrigTblReader));
      break;
    case STREAM_MSG_EXT_SOURCE_IDENTITY_INFO:
      TAOS_CHECK_EXIT(tEncodeSStreamExtSourceIdentityRsp(pEncoder, pRsp->pExtSourceIdentity));
      break;
    default:
      break;
  }

_exit:

  return code;
}

int32_t tEncodeSStreamMgmtRsp(SEncoder* pEncoder, const SStreamMgmtRsp* pRsp) {
  int32_t code = 0;
  int32_t lino;

  TAOS_CHECK_EXIT(tEncodeSStreamMsg(pEncoder, &pRsp->header));
  TAOS_CHECK_EXIT(tEncodeI64(pEncoder, pRsp->reqId));
  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, pRsp->code));
  TAOS_CHECK_EXIT(tEncodeStreamTask(pEncoder, &pRsp->task));
  TAOS_CHECK_EXIT(tEncodeSStreamMgmtRspCont(pEncoder, pRsp->header.msgType, (SStreamMgmtRspCont*)&pRsp->cont));

_exit:

  return code;
}

int32_t tStartEncodeStreamTailFrame(SEncoder* pEncoder, uint32_t magic, uint16_t version, uint16_t flags) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;

  TAOS_CHECK_EXIT(tEncodeU32(pEncoder, magic));
  TAOS_CHECK_EXIT(tEncodeU16(pEncoder, version));
  TAOS_CHECK_EXIT(tEncodeU16(pEncoder, flags));
  TAOS_CHECK_EXIT(tStartEncode(pEncoder));

_exit:
  return code;
}

void tEndEncodeStreamTailFrame(SEncoder* pEncoder) { tEndEncode(pEncoder); }

int32_t tDecodeNextStreamTailFrame(SDecoder* pParent, SStreamTailFrameDecoder* pFrame) {
  if (pParent == NULL || pFrame == NULL ||
      TD_CODER_REMAIN_CAPACITY(pParent) < sizeof(uint32_t) * 2 + sizeof(uint16_t) * 2) {
    return TSDB_CODE_INVALID_MSG;
  }

  memset(pFrame, 0, sizeof(*pFrame));
  int32_t code = tDecodeU32(pParent, &pFrame->magic);
  if (code == TSDB_CODE_SUCCESS) code = tDecodeU16(pParent, &pFrame->version);
  if (code == TSDB_CODE_SUCCESS) code = tDecodeU16(pParent, &pFrame->flags);
  if (code == TSDB_CODE_SUCCESS) code = tDecodeU32(pParent, &pFrame->payloadLength);
  if (code != TSDB_CODE_SUCCESS || pFrame->payloadLength > INT32_MAX ||
      pFrame->payloadLength > TD_CODER_REMAIN_CAPACITY(pParent)) {
    return code == TSDB_CODE_SUCCESS ? TSDB_CODE_INVALID_MSG : code;
  }

  tDecoderInit(&pFrame->payloadDecoder, TD_CODER_CURRENT(pParent), pFrame->payloadLength);
  pParent->pos += pFrame->payloadLength;
  return TSDB_CODE_SUCCESS;
}

int32_t tFinishDecodeStreamTailFrame(SStreamTailFrameDecoder* pFrame, bool requirePayloadEnd) {
  if (pFrame == NULL) return TSDB_CODE_INVALID_PARA;
  const int32_t code =
      requirePayloadEnd && !tDecodeIsEnd(&pFrame->payloadDecoder) ? TSDB_CODE_INVALID_MSG : TSDB_CODE_SUCCESS;
  tDecoderClear(&pFrame->payloadDecoder);
  return code;
}

// Collects the notification records the deploy tasks declared. The temp array only borrows the
// target pointers: the frame encoder reads them and never takes ownership.
static int32_t tEncodeStreamHbNotifyPersistFrame(SEncoder* pEncoder, const SMStreamHbRspMsg* pRsp) {
  const int32_t streamNum = taosArrayGetSize(pRsp->deploy.streamList);
  SArray*       pDeploys = NULL;
  int32_t       code = TSDB_CODE_SUCCESS;

  for (int32_t i = 0; i < streamNum; ++i) {
    const SStmStreamDeploy* pStream = taosArrayGet(pRsp->deploy.streamList, i);
    if (pStream == NULL) {
      continue;
    }
    const int32_t runnerNum = taosArrayGetSize(pStream->runnerTasks);
    for (int32_t j = 0; j <= runnerNum; ++j) {
      const SStmTaskDeploy* pTask = (j == runnerNum) ? pStream->triggerTask : taosArrayGet(pStream->runnerTasks, j);
      if (pTask == NULL) {
        continue;
      }
      const bool required = BIT_FLAG_TEST_MASK(tStreamNotifyPersistTaskAddOptions(pTask), STREAM_OPTION_NOTIFY_PERSIST);
      // A declared task without a target (or a target without the declaration) is a builder bug:
      // sending it would let the receiver publish a task that can never persist.
      if (required != (pTask->pNotifyTarget != NULL)) {
        taosArrayDestroy(pDeploys);
        return TSDB_CODE_INVALID_PARA;
      }
      if (!required) {
        continue;
      }
      if (pDeploys == NULL && (pDeploys = taosArrayInit(4, sizeof(SStreamNotifyPersistDeploy))) == NULL) {
        return terrno;
      }
      SStreamNotifyPersistDeploy deploy = {.key = {.streamId = pTask->task.streamId,
                                                   .taskId = pTask->task.taskId,
                                                   .seriousId = pTask->task.seriousId,
                                                   .taskType = (int8_t)pTask->task.type},
                                           .protocolVersion = STREAM_NOTIFY_PERSIST_VERSION};
      deploy.target = *pTask->pNotifyTarget;
      if (taosArrayPush(pDeploys, &deploy) == NULL) {
        taosArrayDestroy(pDeploys);
        return terrno;
      }
    }
  }

  if (pDeploys != NULL) {
    code = tEncodeStreamNotifyPersistFrame(pEncoder, pDeploys);
    taosArrayDestroy(pDeploys);
  }
  return code;
}

int32_t tValidateStreamTimeAlignSpec(const SStreamTimeAlignSpec* pSpec) {
  if (pSpec == NULL || pSpec->pRowsetColIds == NULL || pSpec->pColumns == NULL ||
      pSpec->pRowsetColIds->elemSize != sizeof(col_id_t) ||
      pSpec->pColumns->elemSize != sizeof(SStreamTimeAlignColumn) || pSpec->timezone == NULL ||
      strlen(pSpec->timezone) >= TD_TIMEZONE_LEN || pSpec->precision < 0 || pSpec->precision > TSDB_TIME_PRECISION_NANO)
    return TSDB_CODE_INVALID_MSG;
  int32_t n = taosArrayGetSize(pSpec->pRowsetColIds);
  int32_t m = taosArrayGetSize(pSpec->pColumns);
  if (n <= 0 || n > TSDB_MAX_COLUMNS || m <= 0 || m > TSDB_MAX_COLUMNS) return TSDB_CODE_INVALID_MSG;
  int32_t    code = 0, lino = 0, selectedCount = 0;
  SSHashObj* outputNames = NULL;
  SSHashObj* rowset = tSimpleHashInit(n, taosGetDefaultHashFunction(TSDB_DATA_TYPE_SMALLINT));
  TSDB_CHECK_NULL(rowset, code, lino, _exit, terrno);
  outputNames = tSimpleHashInit(m, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY));
  TSDB_CHECK_NULL(outputNames, code, lino, _exit, terrno);
  for (int32_t i = 0; i < n; ++i) {
    col_id_t cid = *(col_id_t*)taosArrayGet(pSpec->pRowsetColIds, i);
    if (cid <= PRIMARYKEY_TIMESTAMP_COL_ID) TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
    bool selected = false;
    TAOS_CHECK_EXIT(tSimpleHashPut(rowset, &cid, sizeof(cid), &selected, sizeof(selected)));
  }
  if (tSimpleHashGetSize(rowset) != n) TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
  for (int32_t i = 0; i < m; ++i) {
    const SStreamTimeAlignColumn* pCol = taosArrayGet(pSpec->pColumns, i);
    if (!isValidDataType(pCol->type.type) || pCol->type.type == TSDB_DATA_TYPE_NULL || pCol->type.bytes <= 0 ||
        (!IS_VAR_DATA_TYPE(pCol->type.type) && pCol->type.bytes != tDataTypes[pCol->type.type].bytes) ||
        pCol->outName[0] == 0 || memchr(pCol->outName, 0, sizeof(pCol->outName)) == NULL ||
        (!pCol->hasSpan && (pCol->amount != 0 || pCol->unit != 0)) ||
        (pCol->hasSpan && (pCol->amount < 0 || pCol->unit == 0 || strchr("buasmhdwny", pCol->unit) == NULL)))
      TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
    bool* selected = tSimpleHashGet(rowset, &pCol->srcColId, sizeof(pCol->srcColId));
    if (!selected) TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
    if (!*selected) {
      *selected = true;
      ++selectedCount;
    }
    TAOS_CHECK_EXIT(tSimpleHashPut(outputNames, pCol->outName, strlen(pCol->outName), NULL, 0));
  }
  if (tSimpleHashGetSize(outputNames) != m || (!pSpec->outputRaw && selectedCount != n)) code = TSDB_CODE_INVALID_MSG;
_exit:
  tSimpleHashCleanup(outputNames);
  tSimpleHashCleanup(rowset);
  return code;
}

void tDestroyStreamTimeAlignSpec(SStreamTimeAlignSpec** ppSpec) {
  if (ppSpec == NULL || *ppSpec == NULL) return;
  taosArrayDestroy((*ppSpec)->pRowsetColIds);
  taosArrayDestroy((*ppSpec)->pColumns);
  taosMemoryFree((*ppSpec)->timezone);
  taosMemoryFreeClear(*ppSpec);
}

int32_t tCloneStreamTimeAlignSpec(const SStreamTimeAlignSpec* pSrc, SStreamTimeAlignSpec** ppDst) {
  int32_t code = 0, lino = 0;
  if (ppDst == NULL || *ppDst != NULL) return TSDB_CODE_INVALID_PARA;
  if (pSrc == NULL) return TSDB_CODE_SUCCESS;
  TAOS_CHECK_RETURN(tValidateStreamTimeAlignSpec(pSrc));
  SStreamTimeAlignSpec* pDst = taosMemoryCalloc(1, sizeof(*pDst));
  TSDB_CHECK_NULL(pDst, code, lino, _exit, terrno);
  pDst->precision = pSrc->precision;
  pDst->outputRaw = pSrc->outputRaw;
  pDst->pRowsetColIds = taosArrayDup(pSrc->pRowsetColIds, NULL);
  TSDB_CHECK_NULL(pDst->pRowsetColIds, code, lino, _exit, terrno);
  pDst->pColumns = taosArrayDup(pSrc->pColumns, NULL);
  TSDB_CHECK_NULL(pDst->pColumns, code, lino, _exit, terrno);
  pDst->timezone = taosStrdup(pSrc->timezone);
  TSDB_CHECK_NULL(pDst->timezone, code, lino, _exit, terrno);
  *ppDst = pDst;
  return TSDB_CODE_SUCCESS;
_exit:
  tDestroyStreamTimeAlignSpec(&pDst);
  return code;
}

int32_t tEncodeStreamTimeAlignSpec(SEncoder* pEncoder, const SStreamTimeAlignSpec* pSpec) {
  TAOS_CHECK_RETURN(tValidateStreamTimeAlignSpec(pSpec));
  TAOS_CHECK_RETURN(tStartEncode(pEncoder));
  TAOS_CHECK_RETURN(tEncodeU16(pEncoder, STREAM_TIME_ALIGN_FRAME_VERSION));
  TAOS_CHECK_RETURN(tEncodeBool(pEncoder, pSpec->outputRaw));
  int32_t n = taosArrayGetSize(pSpec->pRowsetColIds);
  TAOS_CHECK_RETURN(tEncodeI32(pEncoder, n));
  for (int32_t i = 0; i < n; ++i) {
    TAOS_CHECK_RETURN(tEncodeI16(pEncoder, *(col_id_t*)taosArrayGet(pSpec->pRowsetColIds, i)));
  }
  n = taosArrayGetSize(pSpec->pColumns);
  TAOS_CHECK_RETURN(tEncodeI32(pEncoder, n));
  for (int32_t i = 0; i < n; ++i) {
    const SStreamTimeAlignColumn* pCol = taosArrayGet(pSpec->pColumns, i);
    TAOS_CHECK_RETURN(tEncodeI16(pEncoder, pCol->srcColId));
    TAOS_CHECK_RETURN(tEncodeU8(pEncoder, pCol->type.type));
    TAOS_CHECK_RETURN(tEncodeU8(pEncoder, pCol->type.precision));
    TAOS_CHECK_RETURN(tEncodeU8(pEncoder, pCol->type.scale));
    TAOS_CHECK_RETURN(tEncodeI32(pEncoder, pCol->type.bytes));
    TAOS_CHECK_RETURN(tEncodeCStr(pEncoder, pCol->outName));
    TAOS_CHECK_RETURN(tEncodeBool(pEncoder, pCol->hasSpan));
    TAOS_CHECK_RETURN(tEncodeI64(pEncoder, pCol->amount));
    TAOS_CHECK_RETURN(tEncodeI8(pEncoder, pCol->unit));
  }
  TAOS_CHECK_RETURN(tEncodeI8(pEncoder, pSpec->precision));
  TAOS_CHECK_RETURN(tEncodeCStr(pEncoder, pSpec->timezone));
  tEndEncode(pEncoder);
  return TSDB_CODE_SUCCESS;
}

static int32_t tDecodeStreamTimeAlignString(SDecoder* decoder, char* dest, uint32_t capacity) {
  uint8_t* data = NULL;
  uint32_t length = 0;
  TAOS_CHECK_RETURN(tDecodeBinary(decoder, &data, &length));
  if (length == 0 || length > capacity || memchr(data, 0, length) != data + length - 1) return TSDB_CODE_INVALID_MSG;
  memcpy(dest, data, length);
  return TSDB_CODE_SUCCESS;
}

int32_t tDecodeStreamTimeAlignSpec(SDecoder* pDecoder, SStreamTimeAlignSpec** ppSpec) {
  int32_t               code = 0, lino = 0, n = 0;
  uint16_t              version = 0;
  SStreamTimeAlignSpec* pSpec = NULL;
  if (ppSpec == NULL || *ppSpec != NULL) return TSDB_CODE_INVALID_PARA;
  TAOS_CHECK_EXIT(tStartDecode(pDecoder));
  TAOS_CHECK_EXIT(tDecodeU16(pDecoder, &version));
  if (version != STREAM_TIME_ALIGN_FRAME_VERSION) TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
  pSpec = taosMemoryCalloc(1, sizeof(*pSpec));
  TSDB_CHECK_NULL(pSpec, code, lino, _exit, terrno);
  TAOS_CHECK_EXIT(tDecodeBool(pDecoder, &pSpec->outputRaw));
  TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &n));
  if (n <= 0 || n > TSDB_MAX_COLUMNS || n > TD_CODER_REMAIN_CAPACITY(pDecoder) / sizeof(int16_t))
    TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
  pSpec->pRowsetColIds = taosArrayInit(n, sizeof(col_id_t));
  TSDB_CHECK_NULL(pSpec->pRowsetColIds, code, lino, _exit, terrno);
  for (int32_t i = 0; i < n; ++i) {
    col_id_t cid = 0;
    TAOS_CHECK_EXIT(tDecodeI16(pDecoder, &cid));
    if (taosArrayPush(pSpec->pRowsetColIds, &cid) == NULL) TAOS_CHECK_EXIT(terrno);
  }
  TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &n));
  if (n <= 0 || n > TSDB_MAX_COLUMNS || n > TD_CODER_REMAIN_CAPACITY(pDecoder) / 16)
    TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
  pSpec->pColumns = taosArrayInit(n, sizeof(SStreamTimeAlignColumn));
  TSDB_CHECK_NULL(pSpec->pColumns, code, lino, _exit, terrno);
  for (int32_t i = 0; i < n; ++i) {
    SStreamTimeAlignColumn col = {0};
    TAOS_CHECK_EXIT(tDecodeI16(pDecoder, &col.srcColId));
    TAOS_CHECK_EXIT(tDecodeU8(pDecoder, &col.type.type));
    TAOS_CHECK_EXIT(tDecodeU8(pDecoder, &col.type.precision));
    TAOS_CHECK_EXIT(tDecodeU8(pDecoder, &col.type.scale));
    TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &col.type.bytes));
    TAOS_CHECK_EXIT(tDecodeStreamTimeAlignString(pDecoder, col.outName, sizeof(col.outName)));
    TAOS_CHECK_EXIT(tDecodeBool(pDecoder, &col.hasSpan));
    TAOS_CHECK_EXIT(tDecodeI64(pDecoder, &col.amount));
    TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &col.unit));
    if (taosArrayPush(pSpec->pColumns, &col) == NULL) TAOS_CHECK_EXIT(terrno);
  }
  TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &pSpec->precision));
  char timezone[TD_TIMEZONE_LEN];
  TAOS_CHECK_EXIT(tDecodeStreamTimeAlignString(pDecoder, timezone, sizeof(timezone)));
  pSpec->timezone = taosStrdup(timezone);
  TSDB_CHECK_NULL(pSpec->timezone, code, lino, _exit, terrno);
  TAOS_CHECK_EXIT(tValidateStreamTimeAlignSpec(pSpec));
  if (!tDecodeIsEnd(pDecoder)) TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
  tEndDecode(pDecoder);
  *ppSpec = pSpec;
  return TSDB_CODE_SUCCESS;
_exit:
  tDestroyStreamTimeAlignSpec(&pSpec);
  return code;
}

static int32_t tEncodeStreamHbWindowPlanFrame(SEncoder* pEncoder, const SMStreamHbRspMsg* pRsp) {
  int32_t       nestedNum = 0;
  const int32_t deployNum = taosArrayGetSize(pRsp->deploy.streamList);
  for (int32_t i = 0; i < deployNum; ++i) {
    const SStmStreamDeploy* pStream = taosArrayGet(pRsp->deploy.streamList, i);
    if (pStream->triggerTask == NULL) continue;
    const SStreamTriggerDeployMsg* pTrigger = &pStream->triggerTask->msg.trigger;
    const bool                     nested = BIT_FLAG_TEST_MASK(pTrigger->addOptions, STREAM_OPTION_NESTED_WINDOW_PLAN);
    if (nested != (pTrigger->pWindowPlan != NULL)) return TSDB_CODE_INVALID_PARA;
    if (nested) ++nestedNum;
  }
  if (nestedNum == 0) return TSDB_CODE_SUCCESS;

  int32_t code =
      tStartEncodeStreamTailFrame(pEncoder, STREAM_WINDOW_PLAN_FRAME_MAGIC, STREAM_WINDOW_PLAN_FRAME_VERSION, 0);
  if (code != TSDB_CODE_SUCCESS) return code;
  code = tEncodeU32(pEncoder, (uint32_t)nestedNum);
  for (int32_t i = 0; code == TSDB_CODE_SUCCESS && i < deployNum; ++i) {
    const SStmStreamDeploy* pStream = taosArrayGet(pRsp->deploy.streamList, i);
    if (pStream->triggerTask == NULL) continue;
    const SStreamTriggerDeployMsg* pTrigger = &pStream->triggerTask->msg.trigger;
    if (!BIT_FLAG_TEST_MASK(pTrigger->addOptions, STREAM_OPTION_NESTED_WINDOW_PLAN)) continue;
    code = tEncodeI64(pEncoder, pStream->streamId);
    if (code == TSDB_CODE_SUCCESS) code = tEncodeI64(pEncoder, pStream->triggerTask->task.taskId);
    if (code == TSDB_CODE_SUCCESS) code = tEncodeStreamWindowPlan(pEncoder, pTrigger->pWindowPlan);
  }
  tEndEncodeStreamTailFrame(pEncoder);
  return code;
}

static int32_t tEncodeStreamHbTimeAlignFrame(SEncoder* pEncoder, const SMStreamHbRspMsg* pRsp) {
  int32_t       alignNum = 0;
  const int32_t deployNum = taosArrayGetSize(pRsp->deploy.streamList);
  for (int32_t i = 0; i < deployNum; ++i) {
    const SStmStreamDeploy* pStream = taosArrayGet(pRsp->deploy.streamList, i);
    if (pStream->triggerTask == NULL) continue;
    const SStreamTriggerDeployMsg* pTrigger = &pStream->triggerTask->msg.trigger;
    const bool                     aligned = BIT_FLAG_TEST_MASK(pTrigger->addOptions, STREAM_OPTION_TIME_ALIGN);
    if (aligned != (pTrigger->pTimeAlign != NULL)) return TSDB_CODE_INVALID_PARA;
    if (aligned) {
      if (pStream->streamId != pStream->triggerTask->task.streamId) return TSDB_CODE_INVALID_PARA;
      ++alignNum;
    }
  }
  if (alignNum == 0) return TSDB_CODE_SUCCESS;

  int32_t code =
      tStartEncodeStreamTailFrame(pEncoder, STREAM_TIME_ALIGN_FRAME_MAGIC, STREAM_TIME_ALIGN_FRAME_VERSION, 0);
  if (code != TSDB_CODE_SUCCESS) return code;
  code = tEncodeU32(pEncoder, (uint32_t)alignNum);
  for (int32_t i = 0; code == TSDB_CODE_SUCCESS && i < deployNum; ++i) {
    const SStmStreamDeploy* pStream = taosArrayGet(pRsp->deploy.streamList, i);
    if (pStream->triggerTask == NULL) continue;
    const SStreamTriggerDeployMsg* pTrigger = &pStream->triggerTask->msg.trigger;
    if (!BIT_FLAG_TEST_MASK(pTrigger->addOptions, STREAM_OPTION_TIME_ALIGN)) continue;
    code = tEncodeI64(pEncoder, pStream->streamId);
    if (code == TSDB_CODE_SUCCESS) code = tEncodeI64(pEncoder, pStream->triggerTask->task.taskId);
    if (code == TSDB_CODE_SUCCESS) code = tEncodeStreamTimeAlignSpec(pEncoder, pTrigger->pTimeAlign);
  }
  tEndEncodeStreamTailFrame(pEncoder);
  return code;
}

/* Locate the PRE_FILTER AST a reader task in this heartbeat carries, if any. */
static const char* tStreamHbReaderExtPrefilterAst(const SStmTaskDeploy* pTask) {
  const SStreamExtTriggerSpec* pSpec = pTask->msg.reader.pExtSpec;
  if (pSpec == NULL || pSpec->triggerPrefilterAst == NULL || pSpec->triggerPrefilterAst[0] == '\0') {
    return NULL;
  }
  return pSpec->triggerPrefilterAst;
}

/* Carry the PRE_FILTER AST of every ext trigger reader in a versioned tail frame.
 *
 * The reader deploy messages nested in this response have no length frame, so appending the
 * AST to SStreamExtTriggerSpec would shift every following reader, the trigger flag, the
 * runner list and the rest of the heartbeat for a peer that predates the field; the peer
 * would then decode garbage or fail the whole deploy.  A tail frame is skipped by such a
 * peer (unknown magic) and leaves the deploy layout untouched, which matters because the
 * transport version check does not exclude maintenance versions. */
static int32_t tEncodeStreamHbExtPrefilterAstFrame(SEncoder* pEncoder, const SMStreamHbRspMsg* pRsp) {
  int32_t       astNum = 0;
  const int32_t deployNum = taosArrayGetSize(pRsp->deploy.streamList);
  for (int32_t i = 0; i < deployNum; ++i) {
    const SStmStreamDeploy* pStream = taosArrayGet(pRsp->deploy.streamList, i);
    const int32_t           readerNum = taosArrayGetSize(pStream->readerTasks);
    for (int32_t j = 0; j < readerNum; ++j) {
      const SStmTaskDeploy* pTask = taosArrayGet(pStream->readerTasks, j);
      if (tStreamHbReaderExtPrefilterAst(pTask) != NULL) ++astNum;
    }
  }
  if (astNum == 0) return TSDB_CODE_SUCCESS;

  int32_t code = tStartEncodeStreamTailFrame(pEncoder, STREAM_EXT_PREFILTER_AST_FRAME_MAGIC,
                                             STREAM_EXT_PREFILTER_AST_FRAME_VERSION, 0);
  if (code == TSDB_CODE_SUCCESS) code = tEncodeU32(pEncoder, (uint32_t)astNum);
  for (int32_t i = 0; code == TSDB_CODE_SUCCESS && i < deployNum; ++i) {
    const SStmStreamDeploy* pStream = taosArrayGet(pRsp->deploy.streamList, i);
    const int32_t           readerNum = taosArrayGetSize(pStream->readerTasks);
    for (int32_t j = 0; code == TSDB_CODE_SUCCESS && j < readerNum; ++j) {
      const SStmTaskDeploy* pTask = taosArrayGet(pStream->readerTasks, j);
      const char*           pAst = tStreamHbReaderExtPrefilterAst(pTask);
      if (pAst == NULL) continue;
      code = tEncodeI64(pEncoder, pStream->streamId);
      if (code == TSDB_CODE_SUCCESS) code = tEncodeI64(pEncoder, pTask->task.taskId);
      if (code == TSDB_CODE_SUCCESS) code = tEncodeCStr(pEncoder, pAst);
    }
  }
  tEndEncodeStreamTailFrame(pEncoder);
  return code;
}

// Task deploys are unframed. Keep charset metadata in a skippable outer frame
// so older readers can still parse every task and ignore this extension.
enum { STREAM_CHARSET_FRAME_MAGIC = 0x53435331 };

static const char *streamDeployCharset(const SStmStreamDeploy *stream) {
  if (stream->triggerTask != NULL) return stream->triggerTask->task.charset;
  if (taosArrayGetSize(stream->readerTasks) > 0)
    return ((SStmTaskDeploy *)taosArrayGet(stream->readerTasks, 0))->task.charset;
  if (taosArrayGetSize(stream->runnerTasks) > 0)
    return ((SStmTaskDeploy *)taosArrayGet(stream->runnerTasks, 0))->task.charset;
  return "";
}

#define STREAM_RECALC_NOTIFY_FRAME_MAGIC 0x52434E46  // RCNF

static int32_t tEncodeStreamRecalcNotifications(SEncoder *pEncoder, const SMStreamHbRspMsg *pRsp) {
  bool hasNotifications = false;
  for (int32_t i = 0; i < taosArrayGetSize(pRsp->rsps.rspList); ++i) {
    const SStreamMgmtRsp *pMgmt = taosArrayGet(pRsp->rsps.rspList, i);
    if (pMgmt->header.msgType != STREAM_MSG_USER_RECALC) continue;
    for (int32_t j = 0; j < taosArrayGetSize(pMgmt->cont.recalcList); ++j) {
      const SStreamRecalcReq *pReq = taosArrayGet(pMgmt->cont.recalcList, j);
      hasNotifications |= pReq->notifyHistory;
    }
  }
  if (!hasNotifications) return TSDB_CODE_SUCCESS;

  TAOS_CHECK_RETURN(tStartEncodeStreamTailFrame(pEncoder, STREAM_RECALC_NOTIFY_FRAME_MAGIC, 1, 0));
  for (int32_t i = 0; i < taosArrayGetSize(pRsp->rsps.rspList); ++i) {
    const SStreamMgmtRsp *pMgmt = taosArrayGet(pRsp->rsps.rspList, i);
    if (pMgmt->header.msgType != STREAM_MSG_USER_RECALC) continue;
    for (int32_t j = 0; j < taosArrayGetSize(pMgmt->cont.recalcList); ++j) {
      const SStreamRecalcReq *pReq = taosArrayGet(pMgmt->cont.recalcList, j);
      TAOS_CHECK_RETURN(tEncodeI8(pEncoder, pReq->notifyHistory));
    }
  }
  tEndEncodeStreamTailFrame(pEncoder);
  return TSDB_CODE_SUCCESS;
}

static int32_t tDecodeStreamRecalcNotifications(SStreamTailFrameDecoder *pFrame, SMStreamHbRspMsg *pRsp) {
  if (pFrame->version != 1 || pFrame->flags != 0) return TSDB_CODE_INVALID_MSG;

  for (int32_t i = 0; i < taosArrayGetSize(pRsp->rsps.rspList); ++i) {
    SStreamMgmtRsp *pMgmt = taosArrayGet(pRsp->rsps.rspList, i);
    if (pMgmt->header.msgType != STREAM_MSG_USER_RECALC) continue;
    for (int32_t j = 0; j < taosArrayGetSize(pMgmt->cont.recalcList); ++j) {
      SStreamRecalcReq *pReq = taosArrayGet(pMgmt->cont.recalcList, j);
      int8_t notifyHistory = 0;
      TAOS_CHECK_RETURN(tDecodeI8(&pFrame->payloadDecoder, &notifyHistory));
      if (notifyHistory != 0 && notifyHistory != 1) return TSDB_CODE_INVALID_MSG;
      pReq->notifyHistory = notifyHistory;
    }
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t tEncodeStreamCharsets(SEncoder *encoder, const SMStreamHbRspMsg *rsp) {
  int32_t count = taosArrayGetSize(rsp->deploy.streamList);
  bool hasCharset = false;
  for (int32_t i = 0; i < count; ++i) {
    const SStmStreamDeploy *stream = taosArrayGet(rsp->deploy.streamList, i);
    if (streamDeployCharset(stream)[0] != 0) hasCharset = true;
  }
  if (!hasCharset) return 0;
  TAOS_CHECK_RETURN(tStartEncodeStreamTailFrame(encoder, STREAM_CHARSET_FRAME_MAGIC, 1, 0));
  TAOS_CHECK_RETURN(tEncodeI32(encoder, count));
  for (int32_t i = 0; i < count; ++i) {
    const SStmStreamDeploy *stream = taosArrayGet(rsp->deploy.streamList, i);
    TAOS_CHECK_RETURN(tEncodeI64(encoder, stream->streamId));
    TAOS_CHECK_RETURN(tEncodeCStr(encoder, streamDeployCharset(stream)));
  }
  tEndEncodeStreamTailFrame(encoder);
  return 0;
}

static int32_t tDecodeStreamCharsets(SStreamTailFrameDecoder *frame, SMStreamHbRspMsg *rsp) {
  if (frame->version != 1 || frame->flags != 0) return TSDB_CODE_INVALID_MSG;
  SDecoder *decoder = &frame->payloadDecoder;
  int32_t count = 0;
  TAOS_CHECK_RETURN(tDecodeI32(decoder, &count));
  if (count != taosArrayGetSize(rsp->deploy.streamList)) return TSDB_CODE_INVALID_MSG;
  for (int32_t i = 0; i < count; ++i) {
    SStmStreamDeploy *stream = taosArrayGet(rsp->deploy.streamList, i);
    int64_t id = 0;
    char *charset = NULL;
    TAOS_CHECK_RETURN(tDecodeI64(decoder, &id));
    TAOS_CHECK_RETURN(tDecodeBoundedCStr(decoder, &charset, TD_CHARSET_LEN));
    if (id != stream->streamId) return TSDB_CODE_INVALID_MSG;
    if (charset == NULL) charset = "";
    if (charset[0] != 0 && taosConvInit(charset) == NULL) return TSDB_CODE_CHARSET_CONVERT_ERROR;
    if (stream->triggerTask != NULL)
      tstrncpy(stream->triggerTask->task.charset, charset, TD_CHARSET_LEN);
    SArray *arrays[] = {stream->readerTasks, stream->runnerTasks};
    for (int32_t j = 0; j < 2; ++j) {
      for (int32_t k = 0; k < taosArrayGetSize(arrays[j]); ++k) {
        SStmTaskDeploy *task = taosArrayGet(arrays[j], k);
        tstrncpy(task->task.charset, charset, TD_CHARSET_LEN);
      }
    }
  }
  return 0;
}

int32_t tEncodeStreamHbRsp(SEncoder* pEncoder, const SMStreamHbRspMsg* pRsp) {
  int32_t code = 0;
  int32_t lino;

  TAOS_CHECK_EXIT(tStartEncode(pEncoder));
  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, pRsp->streamGId));
  int32_t deployNum = taosArrayGetSize(pRsp->deploy.streamList);
  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, deployNum));
  for (int32_t i = 0; i < deployNum; ++i) {
    SStmStreamDeploy* pStream = (SStmStreamDeploy*)taosArrayGet(pRsp->deploy.streamList, i);
    TAOS_CHECK_EXIT(tEncodeSStmStreamDeploy(pEncoder, pStream));
  }

  int32_t startNum = taosArrayGetSize(pRsp->start.taskList);
  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, startNum));
  for (int32_t i = 0; i < startNum; ++i) {
    SStreamTaskStart* pTask = (SStreamTaskStart*)taosArrayGet(pRsp->start.taskList, i);
    TAOS_CHECK_EXIT(tEncodeSStreamTaskStart(pEncoder, pTask));
  }

  TAOS_CHECK_EXIT(tEncodeI8(pEncoder, pRsp->undeploy.undeployAll));
  if (!pRsp->undeploy.undeployAll) {
    int32_t undeployNum = taosArrayGetSize(pRsp->undeploy.taskList);
    TAOS_CHECK_EXIT(tEncodeI32(pEncoder, undeployNum));
    for (int32_t i = 0; i < undeployNum; ++i) {
      SStreamTaskUndeploy* pTask = (SStreamTaskUndeploy*)taosArrayGet(pRsp->undeploy.taskList, i);
      TAOS_CHECK_EXIT(tEncodeSStreamTaskUndeploy(pEncoder, pTask));
    }
  }

  int32_t rspNum = taosArrayGetSize(pRsp->rsps.rspList);
  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, rspNum));
  for (int32_t i = 0; i < rspNum; ++i) {
    SStreamMgmtRsp* pMgmtRsp = (SStreamMgmtRsp*)taosArrayGet(pRsp->rsps.rspList, i);
    TAOS_CHECK_EXIT(tEncodeSStreamMgmtRsp(pEncoder, pMgmtRsp));
  }
  TAOS_CHECK_EXIT(tEncodeStreamHbWindowPlanFrame(pEncoder, pRsp));
  TAOS_CHECK_EXIT(tEncodeStreamHbTimeAlignFrame(pEncoder, pRsp));
  TAOS_CHECK_EXIT(tEncodeStreamHbExtPrefilterAstFrame(pEncoder, pRsp));
  TAOS_CHECK_EXIT(tEncodeReaderRuntime(pEncoder, &pRsp->readerRuntime));
  TAOS_CHECK_EXIT(tEncodeReaderDeployEpoch(pEncoder, pRsp->readerDeployEpoch));
  TAOS_CHECK_EXIT(tEncodeStreamHbNotifyPersistFrame(pEncoder, pRsp));
  TAOS_CHECK_EXIT(tEncodeStreamCharsets(pEncoder, pRsp));
  TAOS_CHECK_EXIT(tEncodeStreamRecalcNotifications(pEncoder, pRsp));

_exit:

  tEndEncode(pEncoder);

  return code;
}

int32_t tDecodeSStreamReaderDeployFromTrigger(SDecoder* pDecoder, SStreamReaderDeployFromTrigger* pMsg) {
  int32_t code = 0;
  int32_t lino;

  TAOS_CHECK_EXIT(tDecodeCStrAllocChecked(pDecoder, (void**)&pMsg->triggerTblName, NULL));
  TAOS_CHECK_EXIT(tDecodeI64(pDecoder, &pMsg->triggerTblUid));
  TAOS_CHECK_EXIT(tDecodeI64(pDecoder, &pMsg->triggerTblSuid));
  TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &pMsg->triggerTblType));
  TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &pMsg->isTriggerTblVirt));
  TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &pMsg->deleteReCalc));
  TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &pMsg->deleteOutTbl));
  TAOS_CHECK_EXIT(tDecodeCStrAllocChecked(pDecoder, (void**)&pMsg->partitionCols, NULL));
  TAOS_CHECK_EXIT(tDecodeCStrAllocChecked(pDecoder, (void**)&pMsg->rollupTagCols, NULL));
  TAOS_CHECK_EXIT(tDecodeCStrAllocChecked(pDecoder, (void**)&pMsg->triggerCols, NULL));
  TAOS_CHECK_EXIT(tDecodeCStrAllocChecked(pDecoder, (void**)&pMsg->triggerScanPlan, NULL));
  TAOS_CHECK_EXIT(tDecodeCStrAllocChecked(pDecoder, (void**)&pMsg->calcCacheScanPlan, NULL));

_exit:

  return code;
}


int32_t tDecodeSStreamReaderDeployFromCalc(SDecoder* pDecoder, SStreamReaderDeployFromCalc* pMsg) {
  int32_t code = 0;
  int32_t lino;

  TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &pMsg->execReplica));
  TAOS_CHECK_EXIT(tDecodeCStrAllocChecked(pDecoder, (void**)&pMsg->calcScanPlan, NULL));
  /* Per-scan ext table identity (federated multi-source calc). */
  TAOS_CHECK_EXIT(tDecodeCStrTo(pDecoder, pMsg->extTable));
  TAOS_CHECK_EXIT(tDecodeCStrTo(pDecoder, pMsg->tsColumn));

_exit:

  return code;
}


int32_t tDecodeSStreamReaderDeployMsg(SDecoder* pDecoder, SStreamReaderDeployMsg* pMsg) {
  int32_t code = 0;
  int32_t lino;

  int8_t kind = 0;
  TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &kind));
  if (kind < STREAM_DEPLOY_CALC_READER || kind > STREAM_DEPLOY_TIME_ALIGN_METADATA_READER)
    TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
  pMsg->triggerReader = kind != STREAM_DEPLOY_CALC_READER;
  if (pMsg->triggerReader) {
    pMsg->msg.trigger.timeAlignConsumer = kind == STREAM_DEPLOY_TIME_ALIGN_READER;
    pMsg->msg.trigger.requireLocalVtableRefs =
        kind == STREAM_DEPLOY_TIME_ALIGN_READER || kind == STREAM_DEPLOY_TIME_ALIGN_METADATA_READER;
    TAOS_CHECK_EXIT(tDecodeSStreamReaderDeployFromTrigger(pDecoder, &pMsg->msg.trigger));
  } else {
    TAOS_CHECK_EXIT(tDecodeSStreamReaderDeployFromCalc(pDecoder, &pMsg->msg.calc));
  }

  /* Decode pExtSpec for federated (ext-source) trigger readers.
   * Mirrors tEncodeSStreamReaderDeployMsg encoding above. */
  int8_t hasExtSpec = 0;
  TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &hasExtSpec));
  if (hasExtSpec) {
    SStreamExtTriggerSpec *pSpec = (SStreamExtTriggerSpec *)taosMemoryCalloc(1, sizeof(SStreamExtTriggerSpec));
    if (pSpec == NULL) {
      code = terrno;
      lino = __LINE__;
      goto _exit;
    }
    /* Assign early so tFreeSStreamReaderDeployMsg can free pSpec on error. */
    pMsg->pExtSpec = pSpec;
    TAOS_CHECK_EXIT(tDecodeCStrTo(pDecoder, pSpec->sourceName));
    TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &pSpec->sourceType));
    TAOS_CHECK_EXIT(tDecodeCStrTo(pDecoder, pSpec->extDb));
    TAOS_CHECK_EXIT(tDecodeCStrTo(pDecoder, pSpec->extSchema));
    TAOS_CHECK_EXIT(tDecodeCStrTo(pDecoder, pSpec->extTable));
    TAOS_CHECK_EXIT(tDecodeCStrTo(pDecoder, pSpec->tsColumn));
    TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &pSpec->precision));
    TAOS_CHECK_EXIT(tDecodeCStrTo(pDecoder, pSpec->host));
    TAOS_CHECK_EXIT(tDecodeU16(pDecoder, &pSpec->port));
    TAOS_CHECK_EXIT(tDecodeCStrTo(pDecoder, pSpec->user));
    {
      uint64_t binaryLen = 0;
      void *pBuf = NULL;
      TAOS_CHECK_EXIT(tDecodeBinaryAlloc(pDecoder, &pBuf, &binaryLen));
      if (binaryLen > sizeof(pSpec->encryptedPassword)) {
        taosMemoryFree(pBuf);
        code = TSDB_CODE_INVALID_MSG;
        lino = __LINE__;
        goto _exit;
      }
      if (binaryLen > 0 && pBuf != NULL) {
        memcpy(pSpec->encryptedPassword, pBuf, binaryLen);
      }
      taosMemoryFree(pBuf);
    }
    TAOS_CHECK_EXIT(tDecodeU64(pDecoder, &pSpec->connCfgVersion));
    TAOS_CHECK_EXIT(tDecodeCStrTo(pDecoder, pSpec->options));
    TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &pSpec->partitionByTag));
    TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &pSpec->partitionByTbname));
    /* Decode prefilter / triggerPrefilter as nullable, null-terminated C strings
     * (mirror of the tEncodeCStr calls above; empty entry decodes back to NULL).
     * Use the checked decoder so a blob whose last byte is not '\0' is refused here
     * instead of being read past the exact-size allocation by the strlen/%s consumers
     * below and downstream (tEncodeCStr always writes the terminator on the wire). */
    uint64_t tagCondBlobLen = 0;
    TAOS_CHECK_EXIT(tDecodeCStrAllocChecked(pDecoder, (void**)&pSpec->prefilter, NULL));
    TAOS_CHECK_EXIT(tDecodeCStrAllocChecked(pDecoder, (void**)&pSpec->triggerPrefilter, NULL));
    TAOS_CHECK_EXIT(tDecodeCStrAllocChecked(pDecoder, (void**)&pSpec->tagCondJson, &tagCondBlobLen));
    pSpec->tagCondLen = tagCondBlobLen > 0 ? (int32_t)(tagCondBlobLen - 1) : 0;  /* exclude NUL */
    /* Column lists and type mappings are produced by mnode and consumed by the
     * snode stream reader when building trigger/calc external SELECT lists. */
    TAOS_CHECK_EXIT(tDecodeSStreamExtFixedStringArray(pDecoder, &pSpec->triggerColumns, TSDB_COL_NAME_LEN));
    TAOS_CHECK_EXIT(tDecodeSStreamExtColTypeMappings(pDecoder, &pSpec->pColMappings, &pSpec->numColMappings));
    TAOS_CHECK_EXIT(tDecodeSStreamExtFixedStringArray(pDecoder, &pSpec->calcColumns, TSDB_COL_NAME_LEN));
    TAOS_CHECK_EXIT(tDecodeSStreamExtColTypeMappings(pDecoder, &pSpec->pCalcMappings, &pSpec->numCalcMappings));
    /* partitionTagCols (mirror of encode above). */
    int32_t numPartTags = 0;
    TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &numPartTags));
    if (numPartTags > 0) {
      pSpec->partitionTagCols = taosArrayInit(numPartTags, TSDB_COL_NAME_LEN);
      if (pSpec->partitionTagCols == NULL) {
        TAOS_CHECK_EXIT(terrno);
      }
      for (int32_t j = 0; j < numPartTags; ++j) {
        char colName[TSDB_COL_NAME_LEN] = {0};
        TAOS_CHECK_EXIT(tDecodeCStrTo(pDecoder, colName));
        if (taosArrayPush(pSpec->partitionTagCols, colName) == NULL) {
          TAOS_CHECK_EXIT(terrno);
        }
      }
    }
    /* partitionTagExprs (mirror of encode above; same shape as pNotifyAddrUrls). */
    int32_t numPartExprs = 0;
    TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &numPartExprs));
    if (numPartExprs > 0) {
      pSpec->partitionTagExprs = taosArrayInit_s(POINTER_BYTES, numPartExprs);
      if (pSpec->partitionTagExprs == NULL) {
        TAOS_CHECK_EXIT(terrno);
      }
      for (int32_t j = 0; j < numPartExprs; ++j) {
        char **pExpr = taosArrayGet(pSpec->partitionTagExprs, j);
        /* Same NUL-termination requirement: elements are later read with taosStrdup/%s. */
        TAOS_CHECK_EXIT(tDecodeCStrAllocChecked(pDecoder, (void**)pExpr, NULL));
      }
    }
    /* pSpec->triggerPrefilterAst is not on the wire here; tDecodeStreamHbRsp binds it from
     * STREAM_EXT_PREFILTER_AST_FRAME_MAGIC after the deploy sections. */
  } else {
    pMsg->pExtSpec = NULL;
  }

_exit:

  return code;
}


int32_t tDecodeSStreamTaskAddr(SDecoder* pDecoder, SStreamTaskAddr* pMsg) {
  int32_t code = 0;
  int32_t lino;

  TAOS_CHECK_EXIT(tDecodeI64(pDecoder, &pMsg->taskId));
  TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &pMsg->nodeId));
  TAOS_CHECK_EXIT(tDecodeSEpSet(pDecoder, &pMsg->epset));

_exit:

  return code;
}


int32_t tDecodeSStreamRunnerTarget(SDecoder* pDecoder, SStreamRunnerTarget* pMsg) {
  int32_t code = 0;
  int32_t lino;

  TAOS_CHECK_EXIT(tDecodeSStreamTaskAddr(pDecoder, &pMsg->addr));
  TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &pMsg->execReplica));

_exit:

  return code;
}


int32_t tDecodeSStreamTriggerDeployMsg(SDecoder* pDecoder, SStreamTriggerDeployMsg* pMsg) {
  int32_t code = 0;
  int32_t lino;
  bool    timeConfigPresent = false;

  TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &pMsg->triggerType));
  TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &pMsg->igDisorder));
  TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &pMsg->fillHistory));
  TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &pMsg->fillHistoryFirst));
  TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &pMsg->lowLatencyCalc));
  TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &pMsg->igNoDataTrigger));
  TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &pMsg->enableMultiGroupCalc));
  TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &pMsg->isTriggerTblVirt));
  TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &pMsg->triggerHasPF));
  TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &pMsg->isTriggerTblStb));
  TAOS_CHECK_EXIT(tDecodeCStrAllocChecked(pDecoder, (void**)&pMsg->partitionCols, NULL));
  TAOS_CHECK_EXIT(tDecodeCStrAllocChecked(pDecoder, (void**)&pMsg->rollupTagCols, NULL));

  int32_t addrSize = 0;
  TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &addrSize));
  if (addrSize > 0) {
    pMsg->pNotifyAddrUrls = taosArrayInit_s(POINTER_BYTES, addrSize);
    TSDB_CHECK_NULL(pMsg->pNotifyAddrUrls, code, lino, _exit, terrno);
  }
  for (int32_t i = 0; i < addrSize; ++i) {
    const char **url = taosArrayGet(pMsg->pNotifyAddrUrls, i);
    TAOS_CHECK_EXIT(tDecodeCStrAllocChecked(pDecoder, (void**)url, NULL));
  }
  TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &pMsg->notifyEventTypes));
  TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &pMsg->addOptions));
  timeConfigPresent = BIT_FLAG_TEST_MASK(pMsg->addOptions, STREAM_OPTION_TIME_CONFIG_PRESENT);
  BIT_FLAG_UNSET_MASK(pMsg->addOptions, STREAM_OPTION_TIME_CONFIG_PRESENT);
  TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &pMsg->notifyHistory));

  TAOS_CHECK_EXIT(tDecodeI64(pDecoder, &pMsg->maxDelay));
  (void)decodeDurationTagRef(&pMsg->maxDelay, &pMsg->maxDelayTagColId);
  TAOS_CHECK_EXIT(tDecodeI64(pDecoder, &pMsg->fillHistoryStartTime));
  TAOS_CHECK_EXIT(tDecodeI64(pDecoder, &pMsg->watermark));
  TAOS_CHECK_EXIT(tDecodeI64(pDecoder, &pMsg->expiredTime));
  TAOS_CHECK_EXIT(tDecodeI64(pDecoder, &pMsg->idleTimeoutMs));

  switch (pMsg->triggerType) {
    case WINDOW_TYPE_SESSION:
      // session trigger
      TAOS_CHECK_EXIT(tDecodeI16(pDecoder, &pMsg->trigger.session.slotId));
      TAOS_CHECK_EXIT(tDecodeI64(pDecoder, &pMsg->trigger.session.sessionVal));
      break;
    case WINDOW_TYPE_STATE: {
      /*
        state trigger
        v1 format: single slotId as int16 (may be -1 for expression key)
        v2 format: first int16 is STATE_WIN_SLOT_SENTINEL_V2 (-2), then slotIds array
        decoder is compatible with v1/v2 (to support reading legacy or old-end data).
      */
      int16_t firstI16 = 0;
      TAOS_CHECK_EXIT(tDecodeI16(pDecoder, &firstI16));
      if (firstI16 == STATE_WIN_SLOT_SENTINEL_V2) {
        // v2 format: sentinel + I32(slotNum) + N*I16(slotId)
        int32_t slotNum = 0;
        TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &slotNum));
        if (slotNum > 0) {
          pMsg->trigger.stateWin.pSlotIds = taosArrayInit(slotNum, sizeof(int16_t));
          TSDB_CHECK_NULL(pMsg->trigger.stateWin.pSlotIds, code, lino, _exit, terrno);
        }
        for (int32_t i = 0; i < slotNum; ++i) {
          int16_t slotId = -1;
          TAOS_CHECK_EXIT(tDecodeI16(pDecoder, &slotId));
          TSDB_CHECK_NULL(taosArrayPush(pMsg->trigger.stateWin.pSlotIds, &slotId), code, lino, _exit, terrno);
        }
      } else {
        // v1 format: firstI16 is the single slotId (>= 0 for column, -1 for expr)
        pMsg->trigger.stateWin.pSlotIds = taosArrayInit(1, sizeof(int16_t));
        TSDB_CHECK_NULL(pMsg->trigger.stateWin.pSlotIds, code, lino, _exit, terrno);
        TSDB_CHECK_NULL(taosArrayPush(pMsg->trigger.stateWin.pSlotIds, &firstI16), code, lino, _exit, terrno);
      }
      TAOS_CHECK_EXIT(tDecodeI16(pDecoder, &pMsg->trigger.stateWin.extend));
      TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &pMsg->trigger.stateWin.trueForType));
      TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &pMsg->trigger.stateWin.trueForCount));
      (void)decodeCountTagRef(&pMsg->trigger.stateWin.trueForCount, &pMsg->trigger.stateWin.trueForCountTagColId);
      TAOS_CHECK_EXIT(tDecodeI64(pDecoder, &pMsg->trigger.stateWin.trueForDuration));
      (void)decodeDurationTagRef(&pMsg->trigger.stateWin.trueForDuration,
                                 &pMsg->trigger.stateWin.trueForDurationTagColId);
      TAOS_CHECK_EXIT(tDecodeCStrAllocChecked(pDecoder, (void**)&pMsg->trigger.stateWin.zeroth, NULL));
      TAOS_CHECK_EXIT(tDecodeCStrAllocChecked(pDecoder, (void**)&pMsg->trigger.stateWin.expr, NULL));
      break;
    }
    
    case WINDOW_TYPE_INTERVAL:
      // slide trigger
      TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &pMsg->trigger.sliding.intervalUnit));
      TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &pMsg->trigger.sliding.slidingUnit));
      TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &pMsg->trigger.sliding.offsetUnit));
      TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &pMsg->trigger.sliding.soffsetUnit));
      TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &pMsg->trigger.sliding.precision));
      TAOS_CHECK_EXIT(tDecodeI64(pDecoder, &pMsg->trigger.sliding.interval));
      TAOS_CHECK_EXIT(tDecodeI64(pDecoder, &pMsg->trigger.sliding.offset));
      TAOS_CHECK_EXIT(tDecodeI64(pDecoder, &pMsg->trigger.sliding.sliding));
      TAOS_CHECK_EXIT(tDecodeI64(pDecoder, &pMsg->trigger.sliding.soffset));
      break;
    
    case WINDOW_TYPE_EVENT:
      // event trigger
      TAOS_CHECK_EXIT(tDecodeCStrAllocChecked(pDecoder, (void**)&pMsg->trigger.event.startCond, NULL));
      TAOS_CHECK_EXIT(tDecodeCStrAllocChecked(pDecoder, (void**)&pMsg->trigger.event.endCond, NULL));
      TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &pMsg->trigger.event.trueForType));
      TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &pMsg->trigger.event.trueForCount));
      (void)decodeCountTagRef(&pMsg->trigger.event.trueForCount, &pMsg->trigger.event.trueForCountTagColId);
      TAOS_CHECK_EXIT(tDecodeI64(pDecoder, &pMsg->trigger.event.trueForDuration));
      (void)decodeDurationTagRef(&pMsg->trigger.event.trueForDuration, &pMsg->trigger.event.trueForDurationTagColId);
      TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &pMsg->trigger.event.startTrueForType));
      TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &pMsg->trigger.event.startTrueForCount));
      (void)decodeCountTagRef(&pMsg->trigger.event.startTrueForCount, &pMsg->trigger.event.startTrueForCountTagColId);
      TAOS_CHECK_EXIT(tDecodeI64(pDecoder, &pMsg->trigger.event.startTrueForDuration));
      (void)decodeDurationTagRef(&pMsg->trigger.event.startTrueForDuration,
                                 &pMsg->trigger.event.startTrueForDurationTagColId);
      TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &pMsg->trigger.event.endTrueForType));
      TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &pMsg->trigger.event.endTrueForCount));
      (void)decodeCountTagRef(&pMsg->trigger.event.endTrueForCount, &pMsg->trigger.event.endTrueForCountTagColId);
      TAOS_CHECK_EXIT(tDecodeI64(pDecoder, &pMsg->trigger.event.endTrueForDuration));
      (void)decodeDurationTagRef(&pMsg->trigger.event.endTrueForDuration,
                                 &pMsg->trigger.event.endTrueForDurationTagColId);
      break;
    
    case WINDOW_TYPE_COUNT:
      // count trigger
      TAOS_CHECK_EXIT(tDecodeCStrAllocChecked(pDecoder, (void**)&pMsg->trigger.count.condCols, NULL));
      
      TAOS_CHECK_EXIT(tDecodeI64(pDecoder, &pMsg->trigger.count.countVal));
      TAOS_CHECK_EXIT(tDecodeI64(pDecoder, &pMsg->trigger.count.sliding));
      break;
    
    case WINDOW_TYPE_PERIOD:
      // period trigger
      TAOS_CHECK_EXIT(tDecodeI8(pDecoder, (int8_t*)&pMsg->trigger.period.periodUnit));
      TAOS_CHECK_EXIT(tDecodeI8(pDecoder, (int8_t*)&pMsg->trigger.period.offsetUnit));
      TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &pMsg->trigger.period.precision));
      TAOS_CHECK_EXIT(tDecodeI64(pDecoder, &pMsg->trigger.period.period));
      TAOS_CHECK_EXIT(tDecodeI64(pDecoder, &pMsg->trigger.period.offset));
      break;
    default:
      TAOS_CHECK_EXIT(TSDB_CODE_MND_STREAM_INTERNAL_ERROR);
      break;
  }

  TAOS_CHECK_EXIT(tDecodeI64(pDecoder, &pMsg->eventTypes));
  TAOS_CHECK_EXIT(tDecodeI64(pDecoder, &pMsg->placeHolderBitmap));
  TAOS_CHECK_EXIT(tDecodeI16(pDecoder, &pMsg->calcTsSlotId));
  TAOS_CHECK_EXIT(tDecodeI16(pDecoder, &pMsg->triTsSlotId));
  TAOS_CHECK_EXIT(tDecodeI16(pDecoder, &pMsg->calcPkSlotId));
  TAOS_CHECK_EXIT(tDecodeI16(pDecoder, &pMsg->triPkSlotId));
  TAOS_CHECK_EXIT(tDecodeCStrAllocChecked(pDecoder, (void**)&pMsg->triggerPrevFilter, NULL));
  TAOS_CHECK_EXIT(tDecodeCStrAllocChecked(pDecoder, (void**)&pMsg->triggerScanPlan, NULL));
  TAOS_CHECK_EXIT(tDecodeCStrAllocChecked(pDecoder, (void**)&pMsg->calcCacheScanPlan, NULL));

  int32_t readerNum = 0;
  TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &readerNum));
  if (readerNum > 0) {
    pMsg->readerList = taosArrayInit_s(sizeof(SStreamTaskAddr), readerNum);
    TSDB_CHECK_NULL(pMsg->readerList, code, lino, _exit, terrno);
  }
  for (int32_t i = 0; i < readerNum; ++i) {
    SStreamTaskAddr* pAddr = (SStreamTaskAddr*)taosArrayGet(pMsg->readerList, i);
    TAOS_CHECK_EXIT(tDecodeSStreamTaskAddr(pDecoder, pAddr));
  }

  int32_t runnerNum = 0;
  TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &runnerNum));
  if (runnerNum > 0) {
    pMsg->runnerList = taosArrayInit_s(sizeof(SStreamRunnerTarget), runnerNum);
    TSDB_CHECK_NULL(pMsg->runnerList, code, lino, _exit, terrno);
  }
  for (int32_t i = 0; i < runnerNum; ++i) {
    SStreamRunnerTarget* pTarget = (SStreamRunnerTarget*)taosArrayGet(pMsg->runnerList, i);
    TAOS_CHECK_EXIT(tDecodeSStreamRunnerTarget(pDecoder, pTarget));
  }

  TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &pMsg->leaderSnodeId));
  TAOS_CHECK_EXIT(tDecodeCStrAllocChecked(pDecoder, (void**)&pMsg->streamName, NULL));
  if (!tDecodeIsEnd(pDecoder)) {
    TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &pMsg->precision));
  }
  if (!tDecodeIsEnd(pDecoder)) {
    TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &pMsg->nodelayCreateSubtable));
  }
  if (timeConfigPresent) {
    TAOS_CHECK_EXIT(tDecodeCStrTo(pDecoder, pMsg->timeConfig.timezone));
    TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &pMsg->timeConfig.firstDayOfWeek));
  }
  // EOF handles a standalone old payload. An old deploy record nested in a larger message
  // has no local length boundary; mixed-version binary deployment is unsupported.
  if (pMsg->triggerType == WINDOW_TYPE_STATE && !tDecodeIsEnd(pDecoder)) {
    TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &pMsg->trigger.stateWin.startTrueForType));
    TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &pMsg->trigger.stateWin.startTrueForCount));
    TAOS_CHECK_EXIT(tDecodeI64(pDecoder, &pMsg->trigger.stateWin.startTrueForDuration));
    TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &pMsg->trigger.stateWin.endTrueForType));
    TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &pMsg->trigger.stateWin.endTrueForCount));
    TAOS_CHECK_EXIT(tDecodeI64(pDecoder, &pMsg->trigger.stateWin.endTrueForDuration));
  }
  if (BIT_FLAG_TEST_MASK(pMsg->addOptions, STREAM_OPTION_CALC_READ_VGROUPS)) {
    BIT_FLAG_UNSET_MASK(pMsg->addOptions, STREAM_OPTION_CALC_READ_VGROUPS);
    int32_t vgCount = 0;
    TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &vgCount));
    if (vgCount < 0 || (uint32_t)vgCount > TD_CODER_REMAIN_CAPACITY(pDecoder) / sizeof(int32_t)) {
      TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
    }
    pMsg->pCalcReadVgIds = taosArrayInit(vgCount, sizeof(int32_t));
    TSDB_CHECK_NULL(pMsg->pCalcReadVgIds, code, lino, _exit, terrno);
    int32_t prevVgId = 0;
    for (int32_t i = 0; i < vgCount; ++i) {
      int32_t vgId = 0;
      TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &vgId));
      if (vgId <= prevVgId) TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
      TSDB_CHECK_NULL(taosArrayPush(pMsg->pCalcReadVgIds, &vgId), code, lino, _exit, terrno);
      prevVgId = vgId;
    }
  }
  if (BIT_FLAG_TEST_MASK(pMsg->addOptions, STREAM_OPTION_TRIGGER_SOURCE_COLS)) {
    int32_t sourceColNum = 0;
    TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &sourceColNum));
    if (sourceColNum <= 0 || sourceColNum > TSDB_MAX_COLUMNS) {
      TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
    }
    pMsg->triggerSourceColIds = taosArrayInit(sourceColNum, sizeof(col_id_t));
    TSDB_CHECK_NULL(pMsg->triggerSourceColIds, code, lino, _exit, terrno);
    for (int32_t i = 0; i < sourceColNum; ++i) {
      col_id_t colId = 0;
      TAOS_CHECK_EXIT(tDecodeI16(pDecoder, &colId));
      if (colId <= PRIMARYKEY_TIMESTAMP_COL_ID) TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
      TSDB_CHECK_NULL(taosArrayPush(pMsg->triggerSourceColIds, &colId), code, lino, _exit, terrno);
    }
    BIT_FLAG_UNSET_MASK(pMsg->addOptions, STREAM_OPTION_TRIGGER_SOURCE_COLS);
  }

_exit:

  return code;
}



int32_t tDeserializeSFieldWithOptions(SDecoder *pDecoder, SFieldWithOptions *pField) {
  int32_t code = 0;
  int32_t lino;

  TAOS_CHECK_EXIT(tDecodeCStrTo(pDecoder, pField->name));
  TAOS_CHECK_EXIT(tDecodeU8(pDecoder, &pField->type));
  TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &pField->flags));
  TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &pField->bytes));
  TAOS_CHECK_EXIT(tDecodeU32(pDecoder, &pField->compress));
  TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &pField->typeMod));

_exit:

  return code;
}

void destroySStreamOutCols(void* p){
  if (p == NULL) return;
  SStreamOutCol* col = (SStreamOutCol*)p;
  taosMemoryFreeClear(col->expr);
}

int32_t tDecodeSStreamRunnerDeployMsg(SDecoder* pDecoder, SStreamRunnerDeployMsg* pMsg) {
  int32_t code = 0;
  int32_t lino;

  TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &pMsg->execReplica));
  TAOS_CHECK_EXIT(tDecodeCStrAllocChecked(pDecoder, (void**)&pMsg->streamName, NULL));
  TAOS_CHECK_EXIT(tDecodeCStrAllocChecked(pDecoder, (void**)&pMsg->pPlan, NULL));
  TAOS_CHECK_EXIT(tDecodeCStrAllocChecked(pDecoder, (void**)&pMsg->outDBFName, NULL));
  TAOS_CHECK_EXIT(tDecodeCStrAllocChecked(pDecoder, (void**)&pMsg->outTblName, NULL));
  TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &pMsg->outTblType));
  TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &pMsg->calcNotifyOnly));
  TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &pMsg->topPlan));

  int32_t addrSize = 0;
  TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &addrSize));
  if (addrSize > 0) {
    pMsg->pNotifyAddrUrls = taosArrayInit_s(POINTER_BYTES, addrSize);
    TSDB_CHECK_NULL(pMsg->pNotifyAddrUrls, code, lino, _exit, terrno);
  }
  for (int32_t i = 0; i < addrSize; ++i) {
    const char **url = taosArrayGet(pMsg->pNotifyAddrUrls, i);
    TAOS_CHECK_EXIT(tDecodeCStrAllocChecked(pDecoder, (void**)url, NULL));
  }
  TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &pMsg->addOptions));

  int32_t outColNum = 0;
  TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &outColNum));
  if (outColNum > 0) {
    pMsg->outCols = taosArrayInit_s(sizeof(SFieldWithOptions), outColNum);
    TSDB_CHECK_NULL(pMsg->outCols, code, lino, _exit, terrno);
  }
  for (int32_t i = 0; i < outColNum; ++i) {
    SFieldWithOptions *pCol = taosArrayGet(pMsg->outCols, i);
    TAOS_CHECK_EXIT(tDeserializeSFieldWithOptions(pDecoder, pCol));
  }

  int32_t outTagNum = 0;
  TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &outTagNum));
  if (outTagNum > 0) {
    pMsg->outTags = taosArrayInit_s(sizeof(SFieldWithOptions), outTagNum);
    TSDB_CHECK_NULL(pMsg->outTags, code, lino, _exit, terrno);
  }
  for (int32_t i = 0; i < outTagNum; ++i) {
    SFieldWithOptions *pTag = taosArrayGet(pMsg->outTags, i);
    TAOS_CHECK_EXIT(tDeserializeSFieldWithOptions(pDecoder, pTag));
  }

  TAOS_CHECK_EXIT(tDecodeU64(pDecoder, &pMsg->outStbUid));
  TAOS_CHECK_EXIT(tDecodeI64(pDecoder, &pMsg->outStbSversion));

  TAOS_CHECK_EXIT(tDecodeCStrAllocChecked(pDecoder, (void**)&pMsg->subTblNameExpr, NULL));
  TAOS_CHECK_EXIT(tDecodeCStrAllocChecked(pDecoder, (void**)&pMsg->tagValueExpr, NULL));

  int32_t forceOutColsSize = 0;
  TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &forceOutColsSize));
  if (forceOutColsSize > 0) {
    pMsg->forceOutCols = taosArrayInit_s(sizeof(SStreamOutCol), forceOutColsSize);
    TSDB_CHECK_NULL(pMsg->forceOutCols, code, lino, _exit, terrno);
  }
  for (int32_t i = 0; i < forceOutColsSize; ++i) {
    SStreamOutCol *pCoutCol = (SStreamOutCol*)taosArrayGet(pMsg->forceOutCols, i);

    TAOS_CHECK_EXIT(tDecodeCStrAllocChecked(pDecoder, (void**)&pCoutCol->expr, NULL));
    TAOS_CHECK_EXIT(tDecodeU8(pDecoder, &pCoutCol->type.type));
    TAOS_CHECK_EXIT(tDecodeU8(pDecoder, &pCoutCol->type.precision));
    TAOS_CHECK_EXIT(tDecodeU8(pDecoder, &pCoutCol->type.scale));
    TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &pCoutCol->type.bytes));
  }

  if (!tDecodeIsEnd(pDecoder)) {
    TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &pMsg->lowLatencyCalc));
  }

  // colCids and tagCids - always decode size, create array only if size > 0
  // For backward compatibility, check if there's more data before decoding
  if (!tDecodeIsEnd(pDecoder)) {
    int32_t colCidsSize = 0;
    TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &colCidsSize));
    if (colCidsSize < 0 || colCidsSize > TSDB_MAX_COLUMNS) {
      TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
    }
    if (colCidsSize > 0) {
      pMsg->colCids = taosArrayInit(colCidsSize, sizeof(int16_t));
      TSDB_CHECK_NULL(pMsg->colCids, code, lino, _exit, terrno);
      for (int32_t i = 0; i < colCidsSize; ++i) {
        int16_t cid = 0;
        TAOS_CHECK_EXIT(tDecodeI16(pDecoder, &cid));
        if (taosArrayPush(pMsg->colCids, &cid) == NULL) {
          TAOS_CHECK_EXIT(terrno);
        }
      }
    }
  }
  // Try to decode tagCids if there's more data
  if (!tDecodeIsEnd(pDecoder)) {
    int32_t tagCidsSize = 0;
    TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &tagCidsSize));
    if (tagCidsSize < 0 || tagCidsSize > TSDB_MAX_TAGS) {
      TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
    }
    if (tagCidsSize > 0) {
      pMsg->tagCids = taosArrayInit(tagCidsSize, sizeof(int16_t));
      TSDB_CHECK_NULL(pMsg->tagCids, code, lino, _exit, terrno);
      for (int32_t i = 0; i < tagCidsSize; ++i) {
        int16_t cid = 0;
        TAOS_CHECK_EXIT(tDecodeI16(pDecoder, &cid));
        if (taosArrayPush(pMsg->tagCids, &cid) == NULL) {
          TAOS_CHECK_EXIT(terrno);
        }
      }
    }
  }

  if (!tDecodeIsEnd(pDecoder)) {
    int32_t outStbFullColNum = 0;
    TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &outStbFullColNum));
    if (outStbFullColNum < 0 || outStbFullColNum > TSDB_MAX_COLUMNS) {
      TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
    }
    if (outStbFullColNum > 0) {
      pMsg->outStbFullCols = taosArrayInit_s(sizeof(SFieldWithOptions), outStbFullColNum);
      TSDB_CHECK_NULL(pMsg->outStbFullCols, code, lino, _exit, terrno);
      for (int32_t i = 0; i < outStbFullColNum; ++i) {
        SFieldWithOptions* pCol = taosArrayGet(pMsg->outStbFullCols, i);
        TAOS_CHECK_EXIT(tDeserializeSFieldWithOptions(pDecoder, pCol));
      }
    }
  }

  if (!tDecodeIsEnd(pDecoder)) {
    int32_t outStbFullColCidsSize = 0;
    TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &outStbFullColCidsSize));
    if (outStbFullColCidsSize < 0 || outStbFullColCidsSize > TSDB_MAX_COLUMNS) {
      TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
    }
    if (outStbFullColCidsSize > 0) {
      pMsg->outStbFullColCids = taosArrayInit(outStbFullColCidsSize, sizeof(int16_t));
      TSDB_CHECK_NULL(pMsg->outStbFullColCids, code, lino, _exit, terrno);
      for (int32_t i = 0; i < outStbFullColCidsSize; ++i) {
        int16_t cid = 0;
        TAOS_CHECK_EXIT(tDecodeI16(pDecoder, &cid));
        if (taosArrayPush(pMsg->outStbFullColCids, &cid) == NULL) {
          TAOS_CHECK_EXIT(terrno);
        }
      }
    }
  }

_exit:

  return code;
}

int32_t tDecodeSStmTaskDeploy(SDecoder* pDecoder, SStmTaskDeploy* pTask) {
  int32_t code = 0;
  int32_t lino;

  int32_t deploymentType = 0;
  TAOS_CHECK_EXIT(tDecodeStreamTaskHeader(pDecoder, (SStreamTask*)&pTask->task, &deploymentType));
  switch (pTask->task.type) {
    case STREAM_READER_TASK:
      TAOS_CHECK_EXIT(tDecodeSStreamReaderDeployMsg(pDecoder, &pTask->msg.reader));
      if (deploymentType == STREAM_WIRE_ALIGNED_READER_DEPLOY && !isAlignedReaderDeployment(&pTask->msg.reader))
        TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
      break;
    case STREAM_TRIGGER_TASK:
      TAOS_CHECK_EXIT(tDecodeSStreamTriggerDeployMsg(pDecoder, &pTask->msg.trigger));
      if (deploymentType == STREAM_WIRE_ALIGNED_TRIGGER_DEPLOY &&
          !BIT_FLAG_TEST_MASK(pTask->msg.trigger.addOptions, STREAM_OPTION_TIME_ALIGN)) {
        TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
      }
      if (deploymentType == STREAM_WIRE_RELOADED_TRIGGER_DEPLOY) {
        TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &pTask->msg.trigger.reloadCheckpointVersion));
        if (pTask->msg.trigger.reloadCheckpointVersion <= 0) TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
      }
      break;
    case STREAM_RUNNER_TASK:
      TAOS_CHECK_EXIT(tDecodeSStreamRunnerDeployMsg(pDecoder, &pTask->msg.runner));
      if (deploymentType == STREAM_WIRE_ALIGNED_RUNNER_DEPLOY && !isAlignedRunnerDeployment(&pTask->msg.runner))
        TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
      break;
    default:
      TAOS_CHECK_EXIT(TSDB_CODE_MND_STREAM_INTERNAL_ERROR);
      break;
  }
  
_exit:

  return code;
}


int32_t tDecodeSStmStreamDeploy(SDecoder* pDecoder, SStmStreamDeploy* pStream) {
  int32_t code = 0;
  int32_t lino;

  TAOS_CHECK_EXIT(tDecodeI64(pDecoder, &pStream->streamId));

  int32_t readerNum = 0;
  TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &readerNum));
  if (readerNum > 0) {
    pStream->readerTasks = taosArrayInit_s(sizeof(SStmTaskDeploy), readerNum);
    TSDB_CHECK_NULL(pStream->readerTasks, code, lino, _exit, terrno);
  }
  for (int32_t i = 0; i < readerNum; ++i) {
    SStmTaskDeploy* pTask = taosArrayGet(pStream->readerTasks, i);
    TAOS_CHECK_EXIT(tDecodeSStmTaskDeploy(pDecoder, pTask));
    if (pTask->task.type != STREAM_READER_TASK) {
      TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
    }
  }

  int32_t triggerTask = 0;
  TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &triggerTask));
  if (triggerTask) {
    pStream->triggerTask = taosMemoryCalloc(1, sizeof(SStmTaskDeploy));
    TSDB_CHECK_NULL(pStream->triggerTask, code, lino, _exit, terrno);
    TAOS_CHECK_EXIT(tDecodeSStmTaskDeploy(pDecoder, pStream->triggerTask));
    if (pStream->triggerTask->task.type != STREAM_TRIGGER_TASK) {
      TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
    }
  }
  
  int32_t runnerNum = 0;
  TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &runnerNum));
  if (runnerNum > 0) {
    pStream->runnerTasks = taosArrayInit_s(sizeof(SStmTaskDeploy), runnerNum);
    TSDB_CHECK_NULL(pStream->runnerTasks, code, lino, _exit, terrno);
  }
  for (int32_t i = 0; i < runnerNum; ++i) {
    SStmTaskDeploy* pTask = taosArrayGet(pStream->runnerTasks, i);
    TAOS_CHECK_EXIT(tDecodeSStmTaskDeploy(pDecoder, pTask));
    if (pTask->task.type != STREAM_RUNNER_TASK) {
      TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
    }
  }

_exit:

  return code;
}


int32_t tDecodeSStreamStartTaskMsg(SDecoder* pDecoder, SStreamStartTaskMsg* pStart) {
  int32_t code = 0;
  int32_t lino;

  TAOS_CHECK_EXIT(tDecodeSStreamMsg(pDecoder, &pStart->header));

_exit:

  return code;
}


int32_t tDecodeSStreamTaskStart(SDecoder* pDecoder, SStreamTaskStart* pTask) {
  int32_t code = 0;
  int32_t lino;

  TAOS_CHECK_EXIT(tDecodeStreamTask(pDecoder, (SStreamTask*)&pTask->task));
  TAOS_CHECK_EXIT(tDecodeSStreamStartTaskMsg(pDecoder, (SStreamStartTaskMsg*)&pTask->startMsg));

_exit:

  return code;
}


int32_t tDecodeSStreamUndeployTaskMsg(SDecoder* pDecoder, SStreamUndeployTaskMsg* pUndeploy) {
  int32_t code = 0;
  int32_t lino;

  TAOS_CHECK_EXIT(tDecodeSStreamMsg(pDecoder, &pUndeploy->header));
  TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &pUndeploy->doCheckpoint));
  TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &pUndeploy->doCleanup));

_exit:

  return code;
}


int32_t tDecodeSStreamTaskUndeploy(SDecoder* pDecoder, SStreamTaskUndeploy* pTask) {
  int32_t code = 0;
  int32_t lino;

  TAOS_CHECK_EXIT(tDecodeStreamTask(pDecoder, (SStreamTask*)&pTask->task));
  TAOS_CHECK_EXIT(tDecodeSStreamUndeployTaskMsg(pDecoder, (SStreamUndeployTaskMsg*)&pTask->undeployMsg));

_exit:

  return code;
}

int32_t tDecodeSStreamRecalcReq(SDecoder* pDecoder, SStreamRecalcReq* recalc) {
  int32_t code = 0;
  int32_t lino;

  recalc->notifyHistory = false;

  TAOS_CHECK_EXIT(tDecodeI64(pDecoder, &recalc->recalcId));
  TAOS_CHECK_EXIT(tDecodeI64(pDecoder, &recalc->start));
  TAOS_CHECK_EXIT(tDecodeI64(pDecoder, &recalc->end));

_exit:

  return code;
}

int32_t tDecodeSStreamMgmtRspCont(SDecoder* pDecoder, SStreamMsgType msgType, SStreamMgmtRspCont* pCont) {
  int32_t code = 0;
  int32_t lino;

  switch (msgType) {
    case STREAM_MSG_ORIGTBL_READER_INFO:
    case STREAM_MSG_MIXED_ORIGTBL_READER_INFO: {
      int32_t vgNum = 0;
      TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &vgNum));
      if (vgNum < 0 || vgNum > (pDecoder->size - pDecoder->pos) / (int32_t)sizeof(int32_t)) {
        uError("invalid original reader vgId count:%d", vgNum);
        code = TSDB_CODE_INVALID_MSG;
        goto _exit;
      }
      if (vgNum > 0) {
        pCont->vgIds = taosArrayInit_s(sizeof(int32_t), vgNum);
        TSDB_CHECK_NULL(pCont->vgIds, code, lino, _exit, terrno);
      }
      for (int32_t i = 0; i < vgNum; ++i) {
        int32_t *vgId = taosArrayGet(pCont->vgIds, i);
        TAOS_CHECK_EXIT(tDecodeI32(pDecoder, vgId));  
      }

      int32_t readerNum = 0;
      TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &readerNum));  
      if (readerNum < 0 ||
          readerNum > (pDecoder->size - pDecoder->pos) / (int32_t)sizeof(SStreamTaskAddr)) {
        uError("invalid original reader count:%d", readerNum);
        code = TSDB_CODE_INVALID_MSG;
        goto _exit;
      }
      if (readerNum > 0) {
        pCont->readerList = taosArrayInit_s(sizeof(SStreamTaskAddr), readerNum);
        TSDB_CHECK_NULL(pCont->readerList, code, lino, _exit, terrno);
      }
      for (int32_t i = 0; i < readerNum; ++i) {
        SStreamTaskAddr *addr = taosArrayGet(pCont->readerList, i);
        TAOS_CHECK_EXIT(tDecodeSStreamTaskAddr(pDecoder, addr));  
      }
      if (msgType == STREAM_MSG_MIXED_ORIGTBL_READER_INFO) {
        int32_t externalNum = 0;
        TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &externalNum));
        if (externalNum > TSDB_MAX_MSG_SIZE / (int32_t)sizeof(SStreamExtOrigTblReaderRsp)) {
          uError("invalid external reader response count:%d", externalNum);
          code = TSDB_CODE_INVALID_MSG;
          goto _exit;
        }
        TAOS_CHECK_EXIT(tValidateStreamExtOrigTblReaderWireCount(pDecoder, externalNum,
                                                               2 * sizeof(int64_t) + 2 * sizeof(int32_t) + 8));
        if (externalNum > 0) {
          pCont->pExtOrigTblReaders = taosArrayInit_s(sizeof(SStreamExtOrigTblReaderRsp), externalNum);
          TSDB_CHECK_NULL(pCont->pExtOrigTblReaders, code, lino, _exit, terrno);
        }
        for (int32_t i = 0; i < externalNum; ++i) {
          TAOS_CHECK_EXIT(tDecodeSStreamExtOrigTblReaderRsp(pDecoder,
                                                             taosArrayGet(pCont->pExtOrigTblReaders, i)));
        }
      }
      break;
    }
    case STREAM_MSG_UPDATE_RUNNER: {
      int32_t runnerNum = 0;
      TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &runnerNum));  
      if (runnerNum > 0) {
        pCont->runnerList = taosArrayInit_s(sizeof(SStreamRunnerTarget), runnerNum);
        TSDB_CHECK_NULL(pCont->runnerList, code, lino, _exit, terrno);
      }
      for (int32_t i = 0; i < runnerNum; ++i) {
        SStreamRunnerTarget *target = taosArrayGet(pCont->runnerList, i);
        TAOS_CHECK_EXIT(tDecodeSStreamRunnerTarget(pDecoder, target));  
      }
      break;
    }
    case STREAM_MSG_USER_RECALC: {
      int32_t recalcNum = 0;
      TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &recalcNum));  
      if (recalcNum > 0) {
        pCont->recalcList = taosArrayInit_s(sizeof(SStreamRecalcReq), recalcNum);
        TSDB_CHECK_NULL(pCont->recalcList, code, lino, _exit, terrno);
      }
      for (int32_t i = 0; i < recalcNum; ++i) {
        SStreamRecalcReq *recalc = taosArrayGet(pCont->recalcList, i);
        TAOS_CHECK_EXIT(tDecodeSStreamRecalcReq(pDecoder, recalc));  
      }
      break;
    }
    case STREAM_MSG_RUNNER_ORIGTBL_READER: {
      int32_t rspNum = 0, vgNum = 0;
      TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &rspNum));  
      if (rspNum > 0) {
        pCont->execRspList = taosArrayInit_s(sizeof(SStreamOReaderDeployRsp), rspNum);
        TSDB_CHECK_NULL(pCont->execRspList, code, lino, _exit, terrno);
      }
      for (int32_t i = 0; i < rspNum; ++i) {
        SStreamOReaderDeployRsp *pDeployRsp = taosArrayGet(pCont->execRspList, i);
        TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &pDeployRsp->execId));  
        TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &vgNum));
        if (vgNum > 0) {
          pDeployRsp->vgList = taosArrayInit_s(sizeof(SStreamTaskAddr), vgNum);
          TSDB_CHECK_NULL(pDeployRsp->vgList, code, lino, _exit, terrno);
        }
        for (int32_t n = 0; n < vgNum; ++n) {
          SStreamTaskAddr* pAddr = taosArrayGet(pDeployRsp->vgList, n);
          TAOS_CHECK_EXIT(tDecodeSStreamTaskAddr(pDecoder, pAddr));  
        }
      }
      break;
    }
    case STREAM_MSG_EXT_ORIGTBL_READER_INFO: {
      pCont->pExtOrigTblReader = taosMemoryCalloc(1, sizeof(SStreamExtOrigTblReaderRsp));
      TSDB_CHECK_NULL(pCont->pExtOrigTblReader, code, lino, _exit, terrno);
      TAOS_CHECK_EXIT(tDecodeSStreamExtOrigTblReaderRsp(pDecoder, pCont->pExtOrigTblReader));
      break;
    }
    case STREAM_MSG_EXT_SOURCE_IDENTITY_INFO: {
      pCont->pExtSourceIdentity = taosMemoryCalloc(1, sizeof(SStreamExtSourceIdentityRsp));
      TSDB_CHECK_NULL(pCont->pExtSourceIdentity, code, lino, _exit, terrno);
      TAOS_CHECK_EXIT(tDecodeSStreamExtSourceIdentityRsp(pDecoder, pCont->pExtSourceIdentity));
      break;
    }
    default:
      break;
  }

_exit:

  return code;
}


int32_t tDecodeSStreamMgmtRsp(SDecoder* pDecoder, SStreamMgmtRsp* pRsp) {
  int32_t code = 0;
  int32_t lino;

  TAOS_CHECK_EXIT(tDecodeSStreamMsg(pDecoder, &pRsp->header));
  TAOS_CHECK_EXIT(tDecodeI64(pDecoder, &pRsp->reqId));
  TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &pRsp->code));
  TAOS_CHECK_EXIT(tDecodeStreamTask(pDecoder, &pRsp->task));
  TAOS_CHECK_EXIT(tDecodeSStreamMgmtRspCont(pDecoder, pRsp->header.msgType, &pRsp->cont));

_exit:
  // The task in a management reply is a wire-compatibility snapshot; only the
  // live task owns pMgmtReq, so drop any decoded copy on success and failure.
  if (pRsp->task.pMgmtReq != NULL) {
    tFreeSStreamMgmtReq(pRsp->task.pMgmtReq);
    taosMemoryFreeClear(pRsp->task.pMgmtReq);
  }

  return code;
}

void tFreeSStreamOReaderDeployRsp(void* param) {
  if (NULL == param) {
    return;
  }

  SStreamOReaderDeployRsp* pRsp = (SStreamOReaderDeployRsp*)param;
  taosArrayDestroy(pRsp->vgList);
}

void tFreeSStreamMgmtRsp(void* param) {
  if (NULL == param) {
    return;
  }
  
  SStreamMgmtRsp* pRsp = (SStreamMgmtRsp*)param;

  taosArrayDestroy(pRsp->cont.vgIds);
  taosArrayDestroy(pRsp->cont.readerList);
  taosArrayDestroy(pRsp->cont.runnerList);
  taosArrayDestroy(pRsp->cont.recalcList);
  taosArrayDestroyEx(pRsp->cont.execRspList, tFreeSStreamOReaderDeployRsp);
  tFreeSStreamExtOrigTblReaderRsp(pRsp->cont.pExtOrigTblReader);
  taosMemoryFree(pRsp->cont.pExtOrigTblReader);
  pRsp->cont.pExtOrigTblReader = NULL;
  tFreeSStreamExtSourceIdentityRsp(pRsp->cont.pExtSourceIdentity);
  taosMemoryFree(pRsp->cont.pExtSourceIdentity);
  pRsp->cont.pExtSourceIdentity = NULL;
  taosArrayDestroyEx(pRsp->cont.pExtOrigTblReaders, (FDelete)tFreeSStreamExtOrigTblReaderRsp);
  pRsp->cont.pExtOrigTblReaders = NULL;
}

void tFreeSStreamReaderDeployMsg(SStreamReaderDeployMsg* pReader) {
  if (NULL == pReader) {
    return;
  }

  if (pReader->triggerReader) {
    SStreamReaderDeployFromTrigger* pMsg = (SStreamReaderDeployFromTrigger*)&pReader->msg.trigger;
    taosMemoryFree(pMsg->triggerTblName);
    taosMemoryFree(pMsg->partitionCols);
    taosMemoryFree(pMsg->rollupTagCols);
    taosMemoryFree(pMsg->triggerCols);
    taosMemoryFree(pMsg->triggerScanPlan);
    taosMemoryFree(pMsg->calcCacheScanPlan);
  } else {
    SStreamReaderDeployFromCalc* pMsg = (SStreamReaderDeployFromCalc*)&pReader->msg.calc;
    taosMemoryFree(pMsg->calcScanPlan);
  }

  /* Free ext spec allocated by tDecodeSStreamReaderDeployMsg for federated readers. */
  if (pReader->pExtSpec != NULL) {
    tFreeSStreamExtTriggerSpec(pReader->pExtSpec);
    pReader->pExtSpec = NULL;
  }
}

void tFreeStreamNotifyUrl(void* param) {
  if (NULL == param) {
    return;
  }

  taosMemoryFree(*(void**)param);
}

void tFreeSStreamTriggerDeployMsg(SStreamTriggerDeployMsg* pTrigger) {
  if (NULL == pTrigger) {
    return;
  }
  
  taosArrayDestroyEx(pTrigger->pNotifyAddrUrls, tFreeStreamNotifyUrl);
  switch (pTrigger->triggerType) {
    case WINDOW_TYPE_STATE:
      taosArrayDestroy(pTrigger->trigger.stateWin.pSlotIds);
      taosMemoryFree(pTrigger->trigger.stateWin.zeroth);
      taosMemoryFree(pTrigger->trigger.stateWin.expr);
      break;
    case WINDOW_TYPE_EVENT:
      taosMemoryFree(pTrigger->trigger.event.startCond);
      taosMemoryFree(pTrigger->trigger.event.endCond);
      break;
    case WINDOW_TYPE_COUNT:
      taosMemoryFree(pTrigger->trigger.count.condCols);  
      break;
    default:
      break;
  }

  taosMemoryFree(pTrigger->partitionCols);
  taosMemoryFree(pTrigger->rollupTagCols);
  taosMemoryFree(pTrigger->triggerPrevFilter);
  taosMemoryFree(pTrigger->triggerScanPlan);
  taosMemoryFree(pTrigger->calcCacheScanPlan);

  taosArrayDestroy(pTrigger->readerList);
  taosArrayDestroy(pTrigger->runnerList);
  taosArrayDestroy(pTrigger->pCalcReadVgIds);
  taosArrayDestroy(pTrigger->triggerSourceColIds);
  taosMemoryFree(pTrigger->streamName);
  tDestroyStreamWindowPlan(&pTrigger->pWindowPlan);
  tDestroyStreamTimeAlignSpec(&pTrigger->pTimeAlign);
}

void tFreeSStreamOutCol(void* param) {
  if (NULL == param) {
    return;
  }

  SStreamOutCol* pOut = (SStreamOutCol*)param;
  taosMemoryFree(pOut->expr);
}

void tFreeSStreamRunnerDeployMsg(SStreamRunnerDeployMsg* pRunner) {
  if (NULL == pRunner) {
    return;
  }

  taosMemoryFree(pRunner->streamName);
  taosMemoryFree(pRunner->pPlan);
  taosMemoryFree(pRunner->outDBFName);
  taosMemoryFree(pRunner->outTblName);

  taosArrayDestroyEx(pRunner->pNotifyAddrUrls, tFreeStreamNotifyUrl);
  taosArrayDestroy(pRunner->outCols);
  taosArrayDestroy(pRunner->outStbFullCols);
  taosArrayDestroy(pRunner->outStbFullColCids);
  taosArrayDestroy(pRunner->outTags);

  taosMemoryFree(pRunner->subTblNameExpr);
  taosMemoryFree(pRunner->tagValueExpr);
  taosArrayDestroyEx(pRunner->forceOutCols, tFreeSStreamOutCol);
}

void tFreeSStmTaskDeploy(void* param) {
  if (NULL == param) {
    return;
  }

  SStmTaskDeploy* pTask = (SStmTaskDeploy*)param;
  if (pTask->pNotifyTarget != NULL) {
    streamNotifyPersistTargetClear(pTask->pNotifyTarget);
    taosMemoryFreeClear(pTask->pNotifyTarget);
  }
  switch (pTask->task.type)  {
    case STREAM_READER_TASK:
      tFreeSStreamReaderDeployMsg(&pTask->msg.reader);
      break;
    case STREAM_TRIGGER_TASK:
      tFreeSStreamTriggerDeployMsg(&pTask->msg.trigger);
      break;
    case STREAM_RUNNER_TASK:
      tFreeSStreamRunnerDeployMsg(&pTask->msg.runner);
      break;
    default:
      break;
  }
}


void tFreeSStmStreamDeploy(void* param) {
  if (NULL == param) {
    return;
  }
  
  SStmStreamDeploy* pDeploy = (SStmStreamDeploy*)param;
  int32_t readerNum = taosArrayGetSize(pDeploy->readerTasks);
  for (int32_t i = 0; i < readerNum; ++i) {
    SStmTaskDeploy* pReader = taosArrayGet(pDeploy->readerTasks, i);
    if (pReader->msg.reader.ownsExtSpec && pReader->msg.reader.pExtSpec != NULL) {
      tFreeSStreamExtTriggerSpec(pReader->msg.reader.pExtSpec);
      pReader->msg.reader.pExtSpec = NULL;
      pReader->msg.reader.ownsExtSpec = false;
    }
    if (!pReader->msg.reader.triggerReader && pReader->msg.reader.msg.calc.freeScanPlan) {
      taosMemoryFreeClear(pReader->msg.reader.msg.calc.calcScanPlan);
    }
  }
  taosArrayDestroy(pDeploy->readerTasks);

  if (pDeploy->triggerTask) {
    taosArrayDestroy(pDeploy->triggerTask->msg.trigger.readerList);
    taosArrayDestroy(pDeploy->triggerTask->msg.trigger.runnerList);
    taosArrayDestroy(pDeploy->triggerTask->msg.trigger.pCalcReadVgIds);
    tDestroyStreamWindowPlan(&pDeploy->triggerTask->msg.trigger.pWindowPlan);
    tDestroyStreamTimeAlignSpec(&pDeploy->triggerTask->msg.trigger.pTimeAlign);
    taosArrayDestroy(pDeploy->triggerTask->msg.trigger.triggerSourceColIds);
    taosMemoryFree(pDeploy->triggerTask);
  }

  int32_t runnerNum = taosArrayGetSize(pDeploy->runnerTasks);
  for (int32_t i = 0; i < runnerNum; ++i) {
    SStmTaskDeploy* pRunner = taosArrayGet(pDeploy->runnerTasks, i);
    taosMemoryFree(pRunner->msg.runner.pPlan);
  }
  taosArrayDestroy(pDeploy->runnerTasks);
}

void tDeepFreeSStmStreamDeploy(void* param) {
  if (NULL == param) {
    return;
  }
  
  SStmStreamDeploy* pDeploy = (SStmStreamDeploy*)param;
  taosArrayDestroyEx(pDeploy->readerTasks, tFreeSStmTaskDeploy);
  tFreeSStmTaskDeploy(pDeploy->triggerTask);
  taosMemoryFree(pDeploy->triggerTask);
  taosArrayDestroyEx(pDeploy->runnerTasks, tFreeSStmTaskDeploy);
}


void tFreeSMStreamHbRspMsg(SMStreamHbRspMsg* pRsp) {
  if (NULL == pRsp) {
    return;
  }
  taosArrayDestroyEx(pRsp->deploy.streamList, tFreeSStmStreamDeploy);
  taosArrayDestroy(pRsp->start.taskList);
  taosArrayDestroy(pRsp->undeploy.taskList);
  taosArrayDestroyEx(pRsp->rsps.rspList, tFreeSStreamMgmtRsp);
}

void tDeepFreeSMStreamHbRspMsg(SMStreamHbRspMsg* pRsp) {
  if (NULL == pRsp) {
    return;
  }
  taosArrayDestroyEx(pRsp->deploy.streamList, tDeepFreeSStmStreamDeploy);
  taosArrayDestroy(pRsp->start.taskList);
  taosArrayDestroy(pRsp->undeploy.taskList);
  taosArrayDestroyEx(pRsp->rsps.rspList, tFreeSStreamMgmtRsp);
}

typedef struct {
  int64_t               streamId;
  int64_t               triggerTaskId;
  SStreamTimeAlignSpec* pTimeAlign;
  SStreamTriggerDeployMsg* target;
} SStreamHbTimeAlignEntry;

static void tFreeStreamHbTimeAlignEntry(void* pParam) {
  SStreamHbTimeAlignEntry* pEntry = pParam;
  tDestroyStreamTimeAlignSpec(&pEntry->pTimeAlign);
}

typedef struct {
  int64_t            streamId;
  int64_t            triggerTaskId;
  SStreamWindowPlan* pWindowPlan;
} SStreamHbWindowPlanEntry;

static void tFreeStreamHbWindowPlanEntry(void* pParam) {
  SStreamHbWindowPlanEntry* pEntry = pParam;
  tDestroyStreamWindowPlan(&pEntry->pWindowPlan);
}

static int32_t tCountStreamHbTriggerDeploys(const SMStreamHbRspMsg* pRsp) {
  int32_t       count = 0;
  const int32_t deployNum = taosArrayGetSize(pRsp->deploy.streamList);
  for (int32_t i = 0; i < deployNum; ++i) {
    const SStmStreamDeploy* pStream = taosArrayGet(pRsp->deploy.streamList, i);
    if (pStream->triggerTask != NULL) ++count;
  }
  return count;
}

static SStreamTriggerDeployMsg* tFindStreamHbTriggerDeploy(SMStreamHbRspMsg* pRsp, int64_t streamId,
                                                           int64_t triggerTaskId) {
  const int32_t deployNum = taosArrayGetSize(pRsp->deploy.streamList);
  for (int32_t i = 0; i < deployNum; ++i) {
    SStmStreamDeploy* pStream = taosArrayGet(pRsp->deploy.streamList, i);
    if (pStream->streamId == streamId && pStream->triggerTask != NULL &&
        pStream->triggerTask->task.taskId == triggerTaskId) {
      return &pStream->triggerTask->msg.trigger;
    }
  }
  return NULL;
}

static int32_t tDecodeStreamHbWindowPlanFrame(SStreamTailFrameDecoder* pFrame, SMStreamHbRspMsg* pRsp,
                                              SArray** ppEntries) {
  uint32_t      entryNum = 0;
  int32_t       code = tDecodeU32(&pFrame->payloadDecoder, &entryNum);
  const int32_t triggerNum = tCountStreamHbTriggerDeploys(pRsp);
  if (code != TSDB_CODE_SUCCESS || entryNum > (uint32_t)triggerNum) {
    return code == TSDB_CODE_SUCCESS ? TSDB_CODE_INVALID_MSG : code;
  }

  SArray* pEntries = taosArrayInit(entryNum, sizeof(SStreamHbWindowPlanEntry));
  if (pEntries == NULL) return terrno;
  for (uint32_t i = 0; i < entryNum; ++i) {
    SStreamHbWindowPlanEntry entry = {0};
    code = tDecodeI64(&pFrame->payloadDecoder, &entry.streamId);
    if (code == TSDB_CODE_SUCCESS) code = tDecodeI64(&pFrame->payloadDecoder, &entry.triggerTaskId);
    for (int32_t j = 0; code == TSDB_CODE_SUCCESS && j < taosArrayGetSize(pEntries); ++j) {
      const SStreamHbWindowPlanEntry* pPrior = taosArrayGet(pEntries, j);
      if (pPrior->streamId == entry.streamId && pPrior->triggerTaskId == entry.triggerTaskId) {
        code = TSDB_CODE_INVALID_MSG;
      }
    }
    SStreamTriggerDeployMsg* pTarget =
        code == TSDB_CODE_SUCCESS ? tFindStreamHbTriggerDeploy(pRsp, entry.streamId, entry.triggerTaskId) : NULL;
    if (code == TSDB_CODE_SUCCESS &&
        (pTarget == NULL || !BIT_FLAG_TEST_MASK(pTarget->addOptions, STREAM_OPTION_NESTED_WINDOW_PLAN))) {
      code = TSDB_CODE_INVALID_MSG;
    }
    if (code == TSDB_CODE_SUCCESS) code = tDecodeStreamWindowPlan(&pFrame->payloadDecoder, &entry.pWindowPlan);
    if (code == TSDB_CODE_SUCCESS && taosArrayPush(pEntries, &entry) == NULL) code = terrno;
    if (code != TSDB_CODE_SUCCESS) {
      tDestroyStreamWindowPlan(&entry.pWindowPlan);
      taosArrayDestroyEx(pEntries, tFreeStreamHbWindowPlanEntry);
      return code;
    }
  }
  *ppEntries = pEntries;
  return TSDB_CODE_SUCCESS;
}

static int32_t tBindStreamHbWindowPlans(SMStreamHbRspMsg* pRsp, SArray* pEntries) {
  const int32_t deployNum = taosArrayGetSize(pRsp->deploy.streamList);
  for (int32_t i = 0; i < deployNum; ++i) {
    SStmStreamDeploy* pStream = taosArrayGet(pRsp->deploy.streamList, i);
    if (pStream->triggerTask == NULL) continue;
    SStreamTriggerDeployMsg* pTrigger = &pStream->triggerTask->msg.trigger;
    const bool               required = BIT_FLAG_TEST_MASK(pTrigger->addOptions, STREAM_OPTION_NESTED_WINDOW_PLAN);
    if (required) {
      for (int32_t j = 0; j < i; ++j) {
        const SStmStreamDeploy* pPrior = taosArrayGet(pRsp->deploy.streamList, j);
        if (pPrior->triggerTask != NULL && pPrior->streamId == pStream->streamId &&
            pPrior->triggerTask->task.taskId == pStream->triggerTask->task.taskId &&
            BIT_FLAG_TEST_MASK(pPrior->triggerTask->msg.trigger.addOptions, STREAM_OPTION_NESTED_WINDOW_PLAN)) {
          return TSDB_CODE_INVALID_MSG;
        }
      }
    }
    int32_t                  match = -1;
    for (int32_t j = 0; j < taosArrayGetSize(pEntries); ++j) {
      const SStreamHbWindowPlanEntry* pEntry = taosArrayGet(pEntries, j);
      if (pEntry->streamId == pStream->streamId && pEntry->triggerTaskId == pStream->triggerTask->task.taskId) {
        match = j;
        break;
      }
    }
    if (required != (match >= 0)) return TSDB_CODE_INVALID_MSG;
  }

  for (int32_t i = 0; i < taosArrayGetSize(pEntries); ++i) {
    SStreamHbWindowPlanEntry* pEntry = taosArrayGet(pEntries, i);
    SStreamTriggerDeployMsg*  pTarget = tFindStreamHbTriggerDeploy(pRsp, pEntry->streamId, pEntry->triggerTaskId);
    TSWAP(pTarget->pWindowPlan, pEntry->pWindowPlan);
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t tDecodeStreamHbTimeAlignFrame(SStreamTailFrameDecoder* pFrame, SMStreamHbRspMsg* pRsp,
                                             SArray** ppEntries) {
  uint32_t      entryNum = 0;
  int32_t       code = tDecodeU32(&pFrame->payloadDecoder, &entryNum);
  const int32_t triggerNum = tCountStreamHbTriggerDeploys(pRsp);
  if (code != TSDB_CODE_SUCCESS || entryNum == 0 || entryNum > (uint32_t)triggerNum) {
    return code == TSDB_CODE_SUCCESS ? TSDB_CODE_INVALID_MSG : code;
  }

  SArray* pEntries = taosArrayInit(entryNum, sizeof(SStreamHbTimeAlignEntry));
  if (pEntries == NULL) return terrno;
  for (uint32_t i = 0; i < entryNum; ++i) {
    SStreamHbTimeAlignEntry entry = {0};
    code = tDecodeI64(&pFrame->payloadDecoder, &entry.streamId);
    if (code == TSDB_CODE_SUCCESS) code = tDecodeI64(&pFrame->payloadDecoder, &entry.triggerTaskId);
    if (code == TSDB_CODE_SUCCESS) code = tDecodeStreamTimeAlignSpec(&pFrame->payloadDecoder, &entry.pTimeAlign);
    if (code == TSDB_CODE_SUCCESS && taosArrayPush(pEntries, &entry) == NULL) code = terrno;
    if (code != TSDB_CODE_SUCCESS) {
      tDestroyStreamTimeAlignSpec(&entry.pTimeAlign);
      taosArrayDestroyEx(pEntries, tFreeStreamHbTimeAlignEntry);
      return code;
    }
  }
  *ppEntries = pEntries;
  return TSDB_CODE_SUCCESS;
}

static int32_t tBindStreamHbTimeAligns(SMStreamHbRspMsg* pRsp, SArray* pEntries) {
  const int32_t entryNum = taosArrayGetSize(pEntries);
  SSHashObj*    byTask = NULL;
  int32_t       code = TSDB_CODE_SUCCESS, lino = 0;
  if (entryNum) {
    byTask = tSimpleHashInit(entryNum, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY));
    if (!byTask) return terrno;
    for (int32_t i = 0; i < entryNum; ++i) {
      SStreamHbTimeAlignEntry* entry = taosArrayGet(pEntries, i);
      int64_t                  key[] = {entry->streamId, entry->triggerTaskId};
      TAOS_CHECK_EXIT(tSimpleHashPut(byTask, key, sizeof(key), &entry, sizeof(entry)));
    }
    if (tSimpleHashGetSize(byTask) != entryNum) TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
  }
  int32_t matched = 0;
  for (int32_t i = 0; i < taosArrayGetSize(pRsp->deploy.streamList); ++i) {
    SStmStreamDeploy* stream = taosArrayGet(pRsp->deploy.streamList, i);
    if (!stream->triggerTask) continue;
    SStreamTriggerDeployMsg*  trigger = &stream->triggerTask->msg.trigger;
    bool                      required = BIT_FLAG_TEST_MASK(trigger->addOptions, STREAM_OPTION_TIME_ALIGN);
    int64_t                   key[] = {stream->streamId, stream->triggerTask->task.taskId};
    SStreamHbTimeAlignEntry** entry = tSimpleHashGet(byTask, key, sizeof(key));
    if (required != (entry != NULL)) TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
    if (entry) {
      if ((*entry)->target || stream->streamId != stream->triggerTask->task.streamId)
        TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
      (*entry)->target = trigger;
      ++matched;
    }
  }
  if (matched != entryNum) TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
  for (int32_t i = 0; i < entryNum; ++i) {
    SStreamHbTimeAlignEntry* entry = taosArrayGet(pEntries, i);
    TSWAP(entry->target->pTimeAlign, entry->pTimeAlign);
  }
_exit:
  tSimpleHashCleanup(byTask);
  return code;
}

typedef struct {
  int64_t streamId;
  int64_t readerTaskId;
  char*   pAst;
} SStreamHbExtPrefilterAstEntry;

static void tFreeStreamHbExtPrefilterAstEntry(void* pParam) {
  SStreamHbExtPrefilterAstEntry* pEntry = pParam;
  taosMemoryFreeClear(pEntry->pAst);
}

static SStreamReaderDeployMsg* tFindStreamHbReaderDeploy(SMStreamHbRspMsg* pRsp, int64_t streamId,
                                                         int64_t readerTaskId) {
  const int32_t deployNum = taosArrayGetSize(pRsp->deploy.streamList);
  for (int32_t i = 0; i < deployNum; ++i) {
    SStmStreamDeploy* pStream = taosArrayGet(pRsp->deploy.streamList, i);
    if (pStream->streamId != streamId) continue;
    const int32_t readerNum = taosArrayGetSize(pStream->readerTasks);
    for (int32_t j = 0; j < readerNum; ++j) {
      SStmTaskDeploy* pTask = taosArrayGet(pStream->readerTasks, j);
      if (pTask->task.taskId == readerTaskId) return &pTask->msg.reader;
    }
  }
  return NULL;
}

static int32_t tDecodeStreamHbExtPrefilterAstFrame(SStreamTailFrameDecoder* pFrame, SMStreamHbRspMsg* pRsp,
                                                   SArray** ppEntries) {
  uint32_t      entryNum = 0;
  int32_t       code = tDecodeU32(&pFrame->payloadDecoder, &entryNum);
  int32_t       readerTotal = 0;
  const int32_t deployNum = taosArrayGetSize(pRsp->deploy.streamList);
  for (int32_t i = 0; i < deployNum; ++i) {
    const SStmStreamDeploy* pStream = taosArrayGet(pRsp->deploy.streamList, i);
    readerTotal += (int32_t)taosArrayGetSize(pStream->readerTasks);
  }
  if (code != TSDB_CODE_SUCCESS || entryNum > (uint32_t)readerTotal) {
    return code == TSDB_CODE_SUCCESS ? TSDB_CODE_INVALID_MSG : code;
  }

  SArray* pEntries = taosArrayInit(entryNum, sizeof(SStreamHbExtPrefilterAstEntry));
  if (pEntries == NULL) return terrno;
  for (uint32_t i = 0; i < entryNum; ++i) {
    SStreamHbExtPrefilterAstEntry entry = {0};
    code = tDecodeI64(&pFrame->payloadDecoder, &entry.streamId);
    if (code == TSDB_CODE_SUCCESS) code = tDecodeI64(&pFrame->payloadDecoder, &entry.readerTaskId);
    for (int32_t j = 0; code == TSDB_CODE_SUCCESS && j < taosArrayGetSize(pEntries); ++j) {
      const SStreamHbExtPrefilterAstEntry* pPrior = taosArrayGet(pEntries, j);
      if (pPrior->streamId == entry.streamId && pPrior->readerTaskId == entry.readerTaskId) {
        code = TSDB_CODE_INVALID_MSG;
      }
    }
    SStreamReaderDeployMsg* pTarget =
        code == TSDB_CODE_SUCCESS ? tFindStreamHbReaderDeploy(pRsp, entry.streamId, entry.readerTaskId) : NULL;
    if (code == TSDB_CODE_SUCCESS && (pTarget == NULL || pTarget->pExtSpec == NULL)) {
      code = TSDB_CODE_INVALID_MSG;
    }
    if (code == TSDB_CODE_SUCCESS) code = tDecodeCStrAlloc(&pFrame->payloadDecoder, &entry.pAst);
    if (code == TSDB_CODE_SUCCESS && (entry.pAst == NULL || entry.pAst[0] == '\0')) {
      code = TSDB_CODE_INVALID_MSG;
    }
    if (code == TSDB_CODE_SUCCESS && taosArrayPush(pEntries, &entry) == NULL) code = terrno;
    if (code != TSDB_CODE_SUCCESS) {
      taosMemoryFreeClear(entry.pAst);
      taosArrayDestroyEx(pEntries, tFreeStreamHbExtPrefilterAstEntry);
      return code;
    }
  }
  *ppEntries = pEntries;
  return TSDB_CODE_SUCCESS;
}

/* Hand every decoded AST to the reader task it belongs to.  The frame is produced only for
 * readers that have an ext spec, so a mismatch means the frame and the deploy disagree. */
static int32_t tBindStreamHbExtPrefilterAsts(SMStreamHbRspMsg* pRsp, SArray* pEntries) {
  for (int32_t i = 0; i < taosArrayGetSize(pEntries); ++i) {
    SStreamHbExtPrefilterAstEntry* pEntry = taosArrayGet(pEntries, i);
    SStreamReaderDeployMsg*        pTarget =
        tFindStreamHbReaderDeploy(pRsp, pEntry->streamId, pEntry->readerTaskId);
    if (pTarget == NULL || pTarget->pExtSpec == NULL) return TSDB_CODE_INVALID_MSG;
    taosMemoryFreeClear(pTarget->pExtSpec->triggerPrefilterAst);
    pTarget->pExtSpec->triggerPrefilterAst = pEntry->pAst;
    pEntry->pAst = NULL;
  }
  return TSDB_CODE_SUCCESS;
}

int32_t tDecodeStreamHbRsp(SDecoder* pDecoder, SMStreamHbRspMsg* pRsp) {
  int32_t code = 0;
  int32_t lino;
  bool    timeAlignFrameSeen = false;
  SArray* pTimeAlignEntries = NULL;
  bool    windowPlanFrameSeen = false;
  bool    charsetFrameSeen = false;
  bool    recalcNotifyFrameSeen = false;
  bool    extPrefilterAstFrameSeen = false;
  bool    notifyPersistFrameSeen = false;
  SArray* pWindowPlanEntries = NULL;
  SArray* pExtPrefilterAstEntries = NULL;
  SArray* pNotifyPersistDeploys = NULL;
  pRsp->readerDeployEpoch = 0;
  pRsp->readerRuntime = (SStreamReaderRuntime){0};

  TAOS_CHECK_EXIT(tStartDecode(pDecoder));
  TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &pRsp->streamGId));
  int32_t deployNum = 0;
  TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &deployNum));
  if (deployNum > 0) {
    pRsp->deploy.streamList = taosArrayInit_s(sizeof(SStmStreamDeploy), deployNum);
    TSDB_CHECK_NULL(pRsp->deploy.streamList, code, lino, _exit, terrno);
  }
  for (int32_t i = 0; i < deployNum; ++i) {
    SStmStreamDeploy* pStream = taosArrayGet(pRsp->deploy.streamList, i);
    TAOS_CHECK_EXIT(tDecodeSStmStreamDeploy(pDecoder, pStream));
  }

  int32_t startNum = 0;
  TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &startNum));
  if (startNum > 0) {
    pRsp->start.taskList = taosArrayInit_s(sizeof(SStreamTaskStart), startNum);
    TSDB_CHECK_NULL(pRsp->start.taskList, code, lino, _exit, terrno);
  }
  for (int32_t i = 0; i < startNum; ++i) {
    SStreamTaskStart* pTask = (SStreamTaskStart*)taosArrayGet(pRsp->start.taskList, i);
    TAOS_CHECK_EXIT(tDecodeSStreamTaskStart(pDecoder, pTask));
  }

  TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &pRsp->undeploy.undeployAll));
  if (!pRsp->undeploy.undeployAll) {
    int32_t undeployNum = 0;
    TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &undeployNum));
    if (undeployNum > 0) {
      pRsp->undeploy.taskList = taosArrayInit_s(sizeof(SStreamTaskUndeploy), undeployNum);
      TSDB_CHECK_NULL(pRsp->undeploy.taskList, code, lino, _exit, terrno);
    }
    for (int32_t i = 0; i < undeployNum; ++i) {
      SStreamTaskUndeploy* pTask = (SStreamTaskUndeploy*)taosArrayGet(pRsp->undeploy.taskList, i);
      TAOS_CHECK_EXIT(tDecodeSStreamTaskUndeploy(pDecoder, pTask));
    }
  }

  int32_t rspNum = 0;
  TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &rspNum));
  if (rspNum > 0) {
    pRsp->rsps.rspList = taosArrayInit_s(sizeof(SStreamMgmtRsp), rspNum);
    TSDB_CHECK_NULL(pRsp->rsps.rspList, code, lino, _exit, terrno);
    for (int32_t i = 0; i < rspNum; ++i) {
      SStreamMgmtRsp* pMgmtRsp = (SStreamMgmtRsp*)taosArrayGet(pRsp->rsps.rspList, i);
      TAOS_CHECK_EXIT(tDecodeSStreamMgmtRsp(pDecoder, pMgmtRsp));
    }
  }

  while (!tDecodeIsEnd(pDecoder)) {
    SStreamTailFrameDecoder frame = {0};
    TAOS_CHECK_EXIT(tDecodeNextStreamTailFrame(pDecoder, &frame));
    if (frame.magic == STREAM_TIME_ALIGN_FRAME_MAGIC) {
      if (timeAlignFrameSeen || frame.version != STREAM_TIME_ALIGN_FRAME_VERSION || frame.flags != 0) {
        tFinishDecodeStreamTailFrame(&frame, false);
        TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
      }
      timeAlignFrameSeen = true;
      code = tDecodeStreamHbTimeAlignFrame(&frame, pRsp, &pTimeAlignEntries);
      if (code == TSDB_CODE_SUCCESS)
        code = tFinishDecodeStreamTailFrame(&frame, true);
      else
        tFinishDecodeStreamTailFrame(&frame, false);
      TAOS_CHECK_EXIT(code);
    } else if (frame.magic == STREAM_RECALC_NOTIFY_FRAME_MAGIC) {
      if (recalcNotifyFrameSeen) {
        tFinishDecodeStreamTailFrame(&frame, false);
        TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
      }
      recalcNotifyFrameSeen = true;
      code = tDecodeStreamRecalcNotifications(&frame, pRsp);
      int32_t finishCode = tFinishDecodeStreamTailFrame(&frame, code == TSDB_CODE_SUCCESS);
      TAOS_CHECK_EXIT(code);
      TAOS_CHECK_EXIT(finishCode);
    } else if (frame.magic == STREAM_CHARSET_FRAME_MAGIC) {
      if (charsetFrameSeen) {
        tFinishDecodeStreamTailFrame(&frame, false);
        TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
      }
      charsetFrameSeen = true;
      code = tDecodeStreamCharsets(&frame, pRsp);
      int32_t finishCode = tFinishDecodeStreamTailFrame(&frame, code == 0);
      TAOS_CHECK_EXIT(code);
      TAOS_CHECK_EXIT(finishCode);
    } else if (frame.magic == STREAM_WINDOW_PLAN_FRAME_MAGIC) {
      if (windowPlanFrameSeen || frame.version != STREAM_WINDOW_PLAN_FRAME_VERSION || frame.flags != 0) {
        tFinishDecodeStreamTailFrame(&frame, false);
        TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
      }
      windowPlanFrameSeen = true;
      code = tDecodeStreamHbWindowPlanFrame(&frame, pRsp, &pWindowPlanEntries);
      if (code == TSDB_CODE_SUCCESS)
        code = tFinishDecodeStreamTailFrame(&frame, true);
      else
        tFinishDecodeStreamTailFrame(&frame, false);
      TAOS_CHECK_EXIT(code);
    } else if (frame.magic == STREAM_EXT_PREFILTER_AST_FRAME_MAGIC) {
      if (extPrefilterAstFrameSeen || frame.version != STREAM_EXT_PREFILTER_AST_FRAME_VERSION ||
          frame.flags != 0) {
        tFinishDecodeStreamTailFrame(&frame, false);
        TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
      }
      extPrefilterAstFrameSeen = true;
      code = tDecodeStreamHbExtPrefilterAstFrame(&frame, pRsp, &pExtPrefilterAstEntries);
      if (code == TSDB_CODE_SUCCESS)
        code = tFinishDecodeStreamTailFrame(&frame, true);
      else
        tFinishDecodeStreamTailFrame(&frame, false);
      TAOS_CHECK_EXIT(code);
    } else if (frame.magic == STREAM_HB_READER_RUNTIME_MAGIC && frame.version == 1) {
      code = tDecodeReaderRuntime(&frame, &pRsp->readerRuntime);
      tFinishDecodeStreamTailFrame(&frame, false);
      TAOS_CHECK_EXIT(code);
    } else if (frame.magic == STREAM_HB_READER_DEPLOY_EPOCH_MAGIC && frame.version == 1) {
      code = tDecodeReaderDeployEpoch(&frame, &pRsp->readerDeployEpoch);
      tFinishDecodeStreamTailFrame(&frame, false);
      TAOS_CHECK_EXIT(code);
    } else if (frame.magic == STREAM_HB_NOTIFY_PERSIST_MAGIC) {
      if (notifyPersistFrameSeen) {
        tFinishDecodeStreamTailFrame(&frame, false);
        TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
      }
      if (frame.version != STREAM_NOTIFY_PERSIST_VERSION || frame.flags != 0) {
        tFinishDecodeStreamTailFrame(&frame, false);
        TAOS_CHECK_EXIT(TSDB_CODE_VERSION_NOT_COMPATIBLE);
      }
      notifyPersistFrameSeen = true;
      code = tDecodeStreamNotifyPersistFrame(&frame, &pNotifyPersistDeploys);
      if (code == TSDB_CODE_SUCCESS)
        code = tFinishDecodeStreamTailFrame(&frame, true);
      else
        tFinishDecodeStreamTailFrame(&frame, false);
      TAOS_CHECK_EXIT(code);
    } else {
      TAOS_CHECK_EXIT(tFinishDecodeStreamTailFrame(&frame, false));
    }
  }
  TAOS_CHECK_EXIT(tBindStreamHbWindowPlans(pRsp, pWindowPlanEntries));
  TAOS_CHECK_EXIT(tBindStreamHbTimeAligns(pRsp, pTimeAlignEntries));
  TAOS_CHECK_EXIT(tBindStreamHbExtPrefilterAsts(pRsp, pExtPrefilterAstEntries));
  // Notification records are decoded from their tail frame inside the loop above, then bound to
  // their tasks. Nothing is published until the whole list is consistent.
  TAOS_CHECK_EXIT(tBindStreamNotifyPersistDeploys(pRsp->deploy.streamList, pNotifyPersistDeploys));

  tEndDecode(pDecoder);

_exit:
  taosArrayDestroyEx(pWindowPlanEntries, tFreeStreamHbWindowPlanEntry);
  taosArrayDestroyEx(pTimeAlignEntries, tFreeStreamHbTimeAlignEntry);
  taosArrayDestroyEx(pExtPrefilterAstEntries, tFreeStreamHbExtPrefilterAstEntry);
  taosArrayDestroyEx(pNotifyPersistDeploys, tFreeSStreamNotifyPersistDeploy);
  return code;
}

int32_t tEncodeStreamTaskRunReq (SEncoder* pEncoder, const SStreamTaskRunReq* pReq) {
  int32_t code = 0;
  int32_t lino;

  TAOS_CHECK_EXIT(tStartEncode(pEncoder));
  TAOS_CHECK_EXIT(tEncodeI64(pEncoder, pReq->streamId));
  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, pReq->taskId));
  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, pReq->reqType));
  tEndEncode(pEncoder);

_exit:
  return code;
}

int32_t tDecodeStreamTaskRunReq(SDecoder* pDecoder, SStreamTaskRunReq* pReq) {
  int32_t code = 0;
  int32_t lino;

  TAOS_CHECK_EXIT(tStartDecode(pDecoder));
  TAOS_CHECK_EXIT(tDecodeI64(pDecoder, &pReq->streamId));
  TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &pReq->taskId));
  TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &pReq->reqType));
  tEndDecode(pDecoder);

_exit:
  return code;
}

int32_t tEncodeStreamTaskStopReq(SEncoder* pEncoder, const SStreamTaskStopReq* pReq) {
  int32_t code = 0;
  int32_t lino;

  TAOS_CHECK_EXIT(tStartEncode(pEncoder));
  TAOS_CHECK_EXIT(tEncodeI64(pEncoder, pReq->streamId));
  tEndEncode(pEncoder);

_exit:
  return code;
}

int32_t tDecodeStreamTaskStopReq(SDecoder* pDecoder, SStreamTaskStopReq* pReq) {
  int32_t code = 0;
  int32_t lino;

  TAOS_CHECK_EXIT(tStartDecode(pDecoder));
  TAOS_CHECK_EXIT(tDecodeI64(pDecoder, &pReq->streamId));
  tEndDecode(pDecoder);

_exit:
  return code;

}

// A nonnegative first word is the legacy frame length. Aligned CREATE requests and
// persisted stream definitions share the version prefix so old mnodes refuse both.
#define STREAM_DEFINITION_ALIGNED_V1 (-INT32_C(1))

int32_t tStartEncodeStreamDefinition(SEncoder* encoder, const SCMCreateStreamReq* req) {
  if (req == NULL) return TSDB_CODE_MND_STREAM_INTERNAL_ERROR;
  if (BIT_FLAG_TEST_MASK(req->addOptions, STREAM_OPTION_TIME_ALIGN)) {
    TAOS_CHECK_RETURN(tEncodeI32(encoder, STREAM_DEFINITION_ALIGNED_V1));
  }
  return tStartEncode(encoder);
}

int32_t tStartDecodeStreamDefinition(SDecoder* decoder, bool* aligned) {
  uint32_t start = decoder->pos;
  int32_t  prefix = 0;
  TAOS_CHECK_RETURN(tDecodeI32(decoder, &prefix));
  *aligned = prefix == STREAM_DEFINITION_ALIGNED_V1;
  if (!*aligned) decoder->pos = start;
  return tStartDecode(decoder);
}

int32_t tSerializeSCMCreateStreamReqImpl(SEncoder* pEncoder, const SCMCreateStreamReq *pReq) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;

  char*   json = NULL;
  int32_t jsonLen = 0;
  TAOS_CHECK_EXIT(scmCreateStreamReqToJson(pReq, false, &json, &jsonLen));
  TAOS_CHECK_EXIT(tEncodeCStrWithLen(pEncoder, json, jsonLen));

_exit:
  taosMemoryFreeClear(json);
  if (code) {
    return code;
  }
  
  return 0;
}

int32_t tSerializeSCMCreateStreamReq(void *buf, int32_t bufLen, const SCMCreateStreamReq *pReq) {
  SEncoder encoder = {0};
  tEncoderInit(&encoder, buf, bufLen);
  int32_t code = 0;
  int32_t lino;

  TAOS_CHECK_EXIT(tStartEncodeStreamDefinition(&encoder, pReq));

  TAOS_CHECK_EXIT(tSerializeSCMCreateStreamReqImpl(&encoder, pReq));

  // batch-meta-txn (stream phase 2): appended after the JSON body, outside
  // tSerializeSCMCreateStreamReqImpl, so it is never persisted into SDB along
  // with pCreate. Old servers stop at the JSON body and ignore these fields.
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->txnId));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->outTblExists));

  tEndEncode(&encoder);

_exit:
  if (code) {
    tEncoderClear(&encoder);
    return code;
  } else {
    int32_t tlen = encoder.pos;
    tEncoderClear(&encoder);
    return tlen;
  }
  return 0;
}

// Old version deserialization for backward compatibility,
// especially for stream version number 7
int32_t tDeserializeSCMCreateStreamReqImplOld(SDecoder *pDecoder, SCMCreateStreamReq *pReq, int32_t leftBytes) {
  int32_t code = 0;
  int32_t lino;
  pReq->calcPkSlotId = -1;
  pReq->triPkSlotId = -1;

  TAOS_CHECK_EXIT(tDecodeI64(pDecoder, &pReq->streamId));

  // The old serializer (3.3.7 and earlier) encoded these strings as strlen(...) + 1 bytes, i.e.
  // always including the terminating '\0'. Refuse a payload whose last byte is not the
  // terminator so they cannot be read past the message buffer downstream (tstrncpy / %s).
  TAOS_CHECK_EXIT(tDecodeCStrAllocChecked(pDecoder, (void**)&pReq->name, NULL));
  TAOS_CHECK_EXIT(tDecodeCStrAllocChecked(pDecoder, (void**)&pReq->sql, NULL));
  TAOS_CHECK_EXIT(tDecodeCStrAllocChecked(pDecoder, (void**)&pReq->outDB, NULL));
  TAOS_CHECK_EXIT(tDecodeCStrAllocChecked(pDecoder, (void**)&pReq->streamDB, NULL));
  TAOS_CHECK_EXIT(tDecodeCStrAllocChecked(pDecoder, (void**)&pReq->triggerDB, NULL));
  TAOS_CHECK_EXIT(tDecodeCStrAllocChecked(pDecoder, (void**)&pReq->triggerTblName, NULL));
  TAOS_CHECK_EXIT(tDecodeCStrAllocChecked(pDecoder, (void**)&pReq->outTblName, NULL));

  int32_t calcDbSize = 0;
  TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &calcDbSize));
  pReq->calcDB = taosArrayInit(calcDbSize, POINTER_BYTES);
  if (pReq->calcDB == NULL) {
    TAOS_CHECK_EXIT(terrno);
  }
  for (int32_t i = 0; i < calcDbSize; ++i) {
    uint8_t *calcDb = NULL;
    uint32_t calcDbLen = 0;
    TAOS_CHECK_EXIT(tDecodeBinary(pDecoder, &calcDb, &calcDbLen));
    // The wire length only bounds the bytes; taosStrndup below treats the payload as a C string,
    // so the terminator has to be inside the declared range.
    if (calcDbLen == 0 || calcDb[calcDbLen - 1] != '\0') {
      TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
    }
    char *calcDbName = taosStrndup((char*)calcDb, TSDB_DB_FNAME_LEN);
    if (calcDbName == NULL) {
      TAOS_CHECK_EXIT(terrno);
    }
    if (taosArrayPush(pReq->calcDB, &calcDbName) == NULL) {
      taosMemoryFree(calcDbName);
      TAOS_CHECK_EXIT(terrno);
    }
  }

  TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &pReq->igExists));
  TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &pReq->triggerType));
  TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &pReq->igDisorder));
  TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &pReq->deleteReCalc));
  TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &pReq->deleteOutTbl));
  TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &pReq->fillHistory));
  TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &pReq->fillHistoryFirst));
  TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &pReq->calcNotifyOnly));
  TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &pReq->lowLatencyCalc));
  TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &pReq->igNoDataTrigger));

  int32_t addrSize = 0;
  TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &addrSize));
  if (addrSize > 0) {
    pReq->pNotifyAddrUrls = taosArrayInit(addrSize, POINTER_BYTES);
    if (pReq->pNotifyAddrUrls == NULL) {
      TAOS_CHECK_EXIT(terrno);
    }
  }
  for (int32_t i = 0; i < addrSize; ++i) {
    uint8_t *url = NULL;
    uint32_t urlLen = 0;
    TAOS_CHECK_EXIT(tDecodeBinary(pDecoder, &url, &urlLen));
    // Same as calcDb above: taosStrndup reads the payload as a C string.
    if (urlLen == 0 || url[urlLen - 1] != '\0') {
      TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
    }
    char *urlName = taosStrndup((char*)url, TSDB_STREAM_NOTIFY_URL_LEN);
    if (urlName == NULL) {
      TAOS_CHECK_EXIT(terrno);
    }
    if (taosArrayPush(pReq->pNotifyAddrUrls, &urlName) == NULL) {
      taosMemoryFree(urlName);
      TAOS_CHECK_EXIT(terrno);
    }
  }
  TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &pReq->notifyEventTypes));
  TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &pReq->addOptions));
  TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &pReq->notifyHistory));

  // Same root cause as name/sql/... above: tCloneStreamCreateDeployPointers and the deploy
  // encoders read these as C strings (taosStrdup / strlen / nodesStringToList).
  TAOS_CHECK_EXIT(tDecodeCStrAllocChecked(pDecoder, (void**)&pReq->triggerFilterCols, NULL));
  TAOS_CHECK_EXIT(tDecodeCStrAllocChecked(pDecoder, (void**)&pReq->triggerCols, NULL));
  TAOS_CHECK_EXIT(tDecodeCStrAllocChecked(pDecoder, (void**)&pReq->partitionCols, NULL));

  int32_t outColSize = 0;
  TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &outColSize));
  if (outColSize > 0) {
    pReq->outCols = taosArrayInit_s(sizeof(SFieldWithOptions), outColSize);
    if (pReq->outCols == NULL) {
      TAOS_CHECK_EXIT(terrno);
    }

    for (int32_t i = 0; i < outColSize; ++i) {
      SFieldWithOptions* pField = taosArrayGet(pReq->outCols, i);
      TAOS_CHECK_EXIT(tDeserializeSFieldWithOptions(pDecoder, pField));
    }
  }

  int32_t outTagSize = 0;
  TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &outTagSize));
  if (outTagSize > 0) {
    pReq->outTags = taosArrayInit(outTagSize, sizeof(SFieldWithOptions));
    if (pReq->outTags == NULL) {
      TAOS_CHECK_EXIT(terrno);
    }

    for (int32_t i = 0; i < outTagSize; ++i) {
      SFieldWithOptions field = {0};
      TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &field.type));
      TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &field.flags));
      TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &field.bytes));
      TAOS_CHECK_EXIT(tDecodeCStrTo(pDecoder, field.name));
      if (taosArrayPush(pReq->outTags, &field) == NULL) {
        TAOS_CHECK_EXIT(terrno);
      }
    }
  }

  TAOS_CHECK_EXIT(tDecodeI64(pDecoder, &pReq->maxDelay));
  TAOS_CHECK_EXIT(tDecodeI64(pDecoder, &pReq->fillHistoryStartTime));
  TAOS_CHECK_EXIT(tDecodeI64(pDecoder, &pReq->watermark));
  TAOS_CHECK_EXIT(tDecodeI64(pDecoder, &pReq->expiredTime));

  switch (pReq->triggerType) {
    case WINDOW_TYPE_SESSION: {
      // session trigger
      TAOS_CHECK_EXIT(tDecodeI16(pDecoder, &pReq->trigger.session.slotId));
      TAOS_CHECK_EXIT(tDecodeI64(pDecoder, &pReq->trigger.session.sessionVal));
      break;
    }
      case WINDOW_TYPE_STATE: {
        // state trigger
        int16_t slotId = -1;
        TAOS_CHECK_EXIT(tDecodeI16(pDecoder, &slotId));
        pReq->trigger.stateWin.pSlotIds = taosArrayInit(1, sizeof(int16_t));
        TSDB_CHECK_NULL(pReq->trigger.stateWin.pSlotIds, code, lino, _exit, terrno);
        TSDB_CHECK_NULL(taosArrayPush(pReq->trigger.stateWin.pSlotIds, &slotId), code, lino, _exit, terrno);
        pReq->trigger.stateWin.extend = 0;
        pReq->trigger.stateWin.trueForType = 0;
        pReq->trigger.stateWin.trueForCount = 0;
        TAOS_CHECK_EXIT(tDecodeI64(pDecoder, &pReq->trigger.stateWin.trueForDuration));
        break;
      }
      case WINDOW_TYPE_INTERVAL: {
        // slide trigger
        TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &pReq->trigger.sliding.intervalUnit));
        TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &pReq->trigger.sliding.slidingUnit));
        TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &pReq->trigger.sliding.offsetUnit));
        TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &pReq->trigger.sliding.soffsetUnit));
        TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &pReq->trigger.sliding.precision));
        TAOS_CHECK_EXIT(tDecodeI64(pDecoder, &pReq->trigger.sliding.interval));
        TAOS_CHECK_EXIT(tDecodeI64(pDecoder, &pReq->trigger.sliding.offset));
        TAOS_CHECK_EXIT(tDecodeI64(pDecoder, &pReq->trigger.sliding.sliding));
        TAOS_CHECK_EXIT(tDecodeI64(pDecoder, &pReq->trigger.sliding.soffset));
        break;
      }
      case WINDOW_TYPE_EVENT: {
        // event trigger
        TAOS_CHECK_EXIT(tDecodeCStrAllocChecked(pDecoder, (void**)&pReq->trigger.event.startCond, NULL));
        TAOS_CHECK_EXIT(tDecodeCStrAllocChecked(pDecoder, (void**)&pReq->trigger.event.endCond, NULL));
        pReq->trigger.event.trueForType = 0;
        pReq->trigger.event.trueForCount = 0;
        TAOS_CHECK_EXIT(tDecodeI64(pDecoder, &pReq->trigger.event.trueForDuration));
        break;
      }
      case WINDOW_TYPE_COUNT: {
        TAOS_CHECK_EXIT(tDecodeCStrAllocChecked(pDecoder, (void**)&pReq->trigger.count.condCols, NULL));

        TAOS_CHECK_EXIT(tDecodeI64(pDecoder, &pReq->trigger.count.countVal));
        TAOS_CHECK_EXIT(tDecodeI64(pDecoder, &pReq->trigger.count.sliding));
        break;
      }
      case WINDOW_TYPE_PERIOD: {
        // period trigger
        TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &pReq->trigger.period.precision));
        TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &pReq->trigger.period.periodUnit));
        TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &pReq->trigger.period.offsetUnit));
        TAOS_CHECK_EXIT(tDecodeI64(pDecoder, &pReq->trigger.period.period));
        TAOS_CHECK_EXIT(tDecodeI64(pDecoder, &pReq->trigger.period.offset));
        break;
      }
      default:
        TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
  }

  TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &pReq->triggerTblType));
  TAOS_CHECK_EXIT(tDecodeU64(pDecoder, &pReq->triggerTblUid));
  TAOS_CHECK_EXIT(tDecodeU64(pDecoder, &pReq->triggerTblSuid));
  TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &pReq->vtableCalc));
  TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &pReq->outTblType));
  TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &pReq->outStbExists));
  TAOS_CHECK_EXIT(tDecodeU64(pDecoder, &pReq->outStbUid));
  TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &pReq->outStbSversion));
  TAOS_CHECK_EXIT(tDecodeI64(pDecoder, &pReq->eventTypes));
  TAOS_CHECK_EXIT(tDecodeI64(pDecoder, &pReq->flags));
  TAOS_CHECK_EXIT(tDecodeI64(pDecoder, &pReq->tsmaId));
  TAOS_CHECK_EXIT(tDecodeI64(pDecoder, &pReq->placeHolderBitmap));
  TAOS_CHECK_EXIT(tDecodeI16(pDecoder, &pReq->calcTsSlotId));
  TAOS_CHECK_EXIT(tDecodeI16(pDecoder, &pReq->triTsSlotId));

  TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &pReq->triggerTblVgId));
  TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &pReq->outTblVgId));

  TAOS_CHECK_EXIT(tDecodeCStrAllocChecked(pDecoder, (void**)&pReq->triggerScanPlan, NULL));

  TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &pReq->triggerHasPF));
  TAOS_CHECK_EXIT(tDecodeCStrAllocChecked(pDecoder, (void**)&pReq->triggerPrevFilter, NULL));

  int32_t calcScanPlanListSize = 0;
  TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &calcScanPlanListSize));
  if (calcScanPlanListSize > 0) {
    pReq->calcScanPlanList = taosArrayInit(calcScanPlanListSize, sizeof(SStreamCalcScan));
    if (pReq->calcScanPlanList == NULL) {
      TAOS_CHECK_EXIT(terrno);
    }
    for (int32_t i = 0; i < calcScanPlanListSize; ++i) {
      SStreamCalcScan calcScan = {0};
      int32_t         vgListSize = 0;
      TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &vgListSize));
      if (vgListSize > 0) {
        calcScan.vgList = taosArrayInit(vgListSize, sizeof(int32_t));
        if (calcScan.vgList == NULL) {
          TAOS_CHECK_EXIT(terrno);
        }
        for (int32_t j = 0; j < vgListSize; ++j) {
          int32_t vgId = 0;
          TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &vgId));
          if (taosArrayPush(calcScan.vgList, &vgId) == NULL) {
            TAOS_CHECK_EXIT(terrno);
          }
        }
      }
      TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &calcScan.readFromCache));
      TAOS_CHECK_EXIT(tDecodeCStrAllocChecked(pDecoder, (void**)&calcScan.scanPlan, NULL));
      if (taosArrayPush(pReq->calcScanPlanList, &calcScan) == NULL) {
        TAOS_CHECK_EXIT(terrno);
      }
    }
  }

  TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &pReq->numOfCalcSubplan));
  TAOS_CHECK_EXIT(tDecodeCStrAllocChecked(pDecoder, (void**)&pReq->calcPlan, NULL));
  TAOS_CHECK_EXIT(tDecodeCStrAllocChecked(pDecoder, (void**)&pReq->subTblNameExpr, NULL));
  TAOS_CHECK_EXIT(tDecodeCStrAllocChecked(pDecoder, (void**)&pReq->tagValueExpr, NULL));

  int32_t forceOutColsSize = 0;
  TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &forceOutColsSize));
  if (forceOutColsSize > 0) {
    pReq->forceOutCols = taosArrayInit(forceOutColsSize, sizeof(SStreamOutCol));
    if (pReq->forceOutCols == NULL) {
      TAOS_CHECK_EXIT(terrno);
    }
    for (int32_t i = 0; i < forceOutColsSize; ++i) {
      SStreamOutCol outCol = {0};
      TAOS_CHECK_EXIT(tDecodeCStrAllocChecked(pDecoder, (void**)&outCol.expr, NULL));
      TAOS_CHECK_EXIT(tDecodeU8(pDecoder, &outCol.type.type));
      TAOS_CHECK_EXIT(tDecodeU8(pDecoder, &outCol.type.precision));
      TAOS_CHECK_EXIT(tDecodeU8(pDecoder, &outCol.type.scale));
      TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &outCol.type.bytes));
      if (taosArrayPush(pReq->forceOutCols, &outCol) == NULL) {
        TAOS_CHECK_EXIT(terrno);
      }
    }
  }

  // LeftBytes is the size of all fields at the tail of SStreamObj.
  // If there are more data in the buffer, then it means
  // the new fields are added in SStreamObj, need to decode them.
  if (pDecoder->size - pDecoder->pos > leftBytes) {
    switch (pReq->triggerType) {
      case WINDOW_TYPE_STATE: {
        // state trigger
        if (!tDecodeIsEnd(pDecoder)) {
          TAOS_CHECK_EXIT(tDecodeCStrAllocChecked(pDecoder, (void**)&pReq->trigger.stateWin.expr, NULL));
        }
        if (!tDecodeIsEnd(pDecoder)) {
          TAOS_CHECK_EXIT(tDecodeI16(pDecoder, &pReq->trigger.stateWin.extend));
        }
        break;
      }
      case WINDOW_TYPE_INTERVAL: {
        if (!tDecodeIsEnd(pDecoder)) {
          TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &pReq->trigger.sliding.overlap));
        }
        break;
      }
      default:
        break;
    }
  }

  if (pDecoder->size - pDecoder->pos > leftBytes) {
    if (!tDecodeIsEnd(pDecoder)) {
      TAOS_CHECK_EXIT(tDecodeU8(pDecoder, &pReq->triggerPrec));
    }
  }

_exit:

  return code;
}

// New deserialization using JSON
// start from taosd ver-3.3.8.6, stream version number 8
static int32_t tDecodeStreamCreateJson(SDecoder* pDecoder, SCMCreateStreamReq* pReq, bool* parsed) {
  int32_t code = 0;
  int32_t lino;

  char* json = NULL;
  SJson* pJson = NULL;
  // tDecodeBinaryAlloc below allocates exactly the declared wire length and appends no '\0',
  // while tjsonParse -> cJSON_Parse reads the payload with strlen. Require the terminator to be
  // part of the payload (tEncodeCStrWithLen always writes strlen + 1 bytes).
  TAOS_CHECK_EXIT(tDecodeCStrAllocChecked(pDecoder, (void**)&json, NULL));
  pJson = tjsonParse(json);
  if (pJson == NULL) {
    TAOS_CHECK_EXIT(TSDB_CODE_MND_STREAM_INVALID_JSON);
  }
  *parsed = true;
  TAOS_CHECK_EXIT(jsonToSCMCreateStreamReq(pJson, pReq));

_exit:
  taosMemoryFreeClear(json);
  if (NULL != pJson) {
    tjsonDelete(pJson);
  }

  return code;
}

int32_t tDeserializeSCMCreateStreamReqImpl(SDecoder* pDecoder, SCMCreateStreamReq* pReq) {
  bool parsed = false;
  return tDecodeStreamCreateJson(pDecoder, pReq, &parsed);
}

int32_t tDeserializeSCMCreateStreamReq(void *buf, int32_t bufLen, SCMCreateStreamReq *pReq) {
  SDecoder decoder = {0};
  tDecoderInit(&decoder, buf, bufLen);
  int32_t code = 0;
  int32_t lino;

  bool aligned = false;
  TAOS_CHECK_EXIT(tStartDecodeStreamDefinition(&decoder, &aligned));

  bool parsed = false;
  code = tDecodeStreamCreateJson(&decoder, pReq, &parsed);
  if ((aligned || parsed) && code != 0) goto _exit;
  if (aligned && !pReq->pTimeAlign) TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
  if (TSDB_CODE_MND_STREAM_INVALID_JSON == code) {
    uError("invalid json for stream create request, try old deserialization");
    // try old deserialization for backward compatibility
    tDecoderClear(&decoder);
    tDecoderInit(&decoder, buf, bufLen);
    TAOS_CHECK_EXIT(tStartDecode(&decoder));
    TAOS_CHECK_EXIT(tDeserializeSCMCreateStreamReqImplOld(&decoder, pReq, 0));
  } else if (TSDB_CODE_INVALID_MSG == code) {
    // The new-format decoder rejects a length-prefixed string that is not NUL-terminated. A
    // legacy (stream version <= 7) request can trip the same check: its first field is a
    // random i64 streamId, which the JSON decoder reads as a length prefix followed by bytes
    // that usually do not end in '\0'. Retry the legacy decoder so old clients keep working;
    // keep the new-format INVALID_MSG when the payload is not a valid legacy request either.
    int32_t newFormatCode = code;
    tDecoderClear(&decoder);
    tDecoderInit(&decoder, buf, bufLen);
    code = tStartDecode(&decoder);
    if (code == TSDB_CODE_SUCCESS) {
      code = tDeserializeSCMCreateStreamReqImplOld(&decoder, pReq, 0);
    }
    if (code != TSDB_CODE_SUCCESS) {
      TAOS_CHECK_EXIT(newFormatCode);
    }
  }

  TAOS_CHECK_EXIT(code);

  // batch-meta-txn (stream phase 2): absent from older clients, which correctly
  // leaves txnId = 0 (non-txn path). Decode order must match the encode order above;
  // each field is guarded separately so a client that only carries txnId still works.
  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->txnId));
  }
  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->outTblExists));
  }

  tEndDecode(&decoder);

_exit:

  tDecoderClear(&decoder);
  return code;
}


int32_t tSerializeSMDropStreamReq(void *buf, int32_t bufLen, const SMDropStreamReq *pReq) {
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  SEncoder encoder = {0};
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));

  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->count));
  for (int32_t i = 0; i < pReq->count; i++) {
    int32_t nameLen = pReq->name[i] == NULL ? 0 : (int32_t)strlen(pReq->name[i]) + 1;
    TAOS_CHECK_EXIT(tEncodeBinary(&encoder, pReq->name[i], nameLen));
  }
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->igNotExists));

  // batch-meta-txn (stream phase 2): trailing field; old servers ignore it.
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->txnId));

  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSMDropStreamReq(void *buf, int32_t bufLen, SMDropStreamReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->count));
  if (pReq->count > 0) {
    pReq->name = taosMemoryCalloc(pReq->count, sizeof(char*));
    if (pReq->name == NULL) {
      code = terrno;
      goto _exit;
    }
    for (int32_t i = 0; i < pReq->count; i++) {
      // Stream names are consumed with strlen() downstream (sdbGetkeySize), so require the
      // terminator to be part of the payload and reject empty names.
      uint64_t nameLen = 0;
      TAOS_CHECK_EXIT(tDecodeCStrAllocChecked(&decoder, (void**)&pReq->name[i], &nameLen));
      if (nameLen == 0) {
        TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
      }
    }
  }
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->igNotExists));

  TAOS_CHECK_EXIT(code);

  // batch-meta-txn (stream phase 2): absent from older clients -> txnId stays 0.
  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->txnId));
  }

  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

void tFreeMDropStreamReq(SMDropStreamReq *pReq) {
  if (NULL == pReq) {
    return;
  }
  if (pReq->name) {
    for (int32_t i = 0; i < pReq->count; i++) {
      taosMemoryFreeClear(pReq->name[i]);
    }
    taosMemoryFreeClear(pReq->name);
  }
}

static FORCE_INLINE void tFreeStreamCalcScan(void* pScan) {
  if (pScan == NULL) {
    return;
  }
  SStreamCalcScan *pCalcScan = (SStreamCalcScan *)pScan;
  taosArrayDestroy(pCalcScan->vgList);
  taosMemoryFreeClear(pCalcScan->scanPlan);
}

void tFreeStreamOutCol(void* pCol) {
  if (pCol == NULL) {
    return;
  }
  SStreamOutCol *pOutCol = (SStreamOutCol *)pCol;
  taosMemoryFreeClear(pOutCol->expr);
}



void tFreeSCMCreateStreamReq(SCMCreateStreamReq *pReq) {
  if (NULL == pReq) {
    return;
  }
  taosMemoryFreeClear(pReq->name);
  taosMemoryFreeClear(pReq->sql);
  taosMemoryFreeClear(pReq->streamDB);
  taosMemoryFreeClear(pReq->triggerDB);
  taosMemoryFreeClear(pReq->outDB);
  taosMemoryFreeClear(pReq->triggerTblName);
  taosMemoryFreeClear(pReq->outTblName);

  taosArrayDestroyP(pReq->calcDB, NULL);
  pReq->calcDB = NULL;
  taosArrayDestroyP(pReq->pNotifyAddrUrls, NULL);
  pReq->pNotifyAddrUrls = NULL;
  taosMemoryFreeClear(pReq->notifyDb);

  taosMemoryFreeClear(pReq->triggerFilterCols);
  taosMemoryFreeClear(pReq->triggerCols);
  taosMemoryFreeClear(pReq->partitionCols);
  taosMemoryFreeClear(pReq->durationTagCols);
  taosMemoryFreeClear(pReq->derivativeTagCols);
  taosMemoryFreeClear(pReq->rollupTagCols);

  taosArrayDestroy(pReq->outTags);
  pReq->outTags = NULL;
  taosArrayDestroy(pReq->outCols);
  pReq->outCols = NULL;
  taosArrayDestroy(pReq->outStbFullCols);
  pReq->outStbFullCols = NULL;
  taosArrayDestroy(pReq->outStbFullColCids);
  pReq->outStbFullColCids = NULL;

  switch (pReq->triggerType) {
    case WINDOW_TYPE_STATE:
      taosArrayDestroy(pReq->trigger.stateWin.pSlotIds);
      pReq->trigger.stateWin.pSlotIds = NULL;
      taosMemoryFreeClear(pReq->trigger.stateWin.zeroth);
      taosMemoryFreeClear(pReq->trigger.stateWin.expr);
      break;
    case WINDOW_TYPE_EVENT:
      taosMemoryFreeClear(pReq->trigger.event.startCond);
      taosMemoryFreeClear(pReq->trigger.event.endCond);
      break;
    default:
      break;
  }

  taosMemoryFreeClear(pReq->triggerScanPlan);
  taosArrayDestroyEx(pReq->calcScanPlanList, tFreeStreamCalcScan);
  pReq->calcScanPlanList = NULL;
  taosMemoryFreeClear(pReq->triggerPrevFilter);

  taosMemoryFreeClear(pReq->calcPlan);
  taosMemoryFreeClear(pReq->subTblNameExpr);
  taosMemoryFreeClear(pReq->tagValueExpr);
  taosArrayDestroyEx(pReq->forceOutCols, tFreeStreamOutCol);
  pReq->forceOutCols = NULL;
  taosArrayDestroy(pReq->colCids);
  pReq->colCids = NULL;
  taosArrayDestroy(pReq->tagCids);
  pReq->tagCids = NULL;
  taosArrayDestroy(pReq->triggerSourceColIds);
  pReq->triggerSourceColIds = NULL;

  // Federated query: free extSpecs SArray (each spec owns triggerColumns +
  // prefilter heap). Pt A6 / P1 B6 will also free those inner allocations
  // when wire format is wired up; for now extSpecs entries hold only static
  // fixed-size fields so a simple element-free suffices.
  if (pReq->extSpecs != NULL) {
    int32_t n = (int32_t)taosArrayGetSize(pReq->extSpecs);
    for (int32_t i = 0; i < n; ++i) {
      SStreamExtTriggerSpec* pSpec = *(SStreamExtTriggerSpec**)taosArrayGet(pReq->extSpecs, i);
      if (pSpec == NULL) continue;
      tFreeSStreamExtTriggerSpec(pSpec);
    }
    taosArrayDestroy(pReq->extSpecs);
    pReq->extSpecs = NULL;
    pReq->numOfExtSpecs = 0;
  }
  tDestroyStreamWindowPlan(&pReq->pWindowPlan);
  tDestroyStreamTimeAlignSpec(&pReq->pTimeAlign);
}

int32_t streamNotifyPersistTargetValidate(const SStreamNotifyPersistTarget* pTarget,
                                          bool                             requireIdentity) {
  if (pTarget == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }

  const SStreamNotifyPersistConfig* pConfig = &pTarget->config;
  if (!pConfig->enabled) {
    // A disabled feature must not carry a sink: leaving stale members here would let a later
    // clone/clear path observe a half-configured target.
    bool hasIdentity = pConfig->dbFName != NULL || pTarget->dbUid != 0 || pTarget->stbUid != 0 ||
                       pTarget->schemaVersion != 0 || pTarget->ctbUid != 0 || pTarget->ctbName[0] != '\0' ||
                       pTarget->vgId != 0 || pTarget->pSchema != NULL;
    return hasIdentity ? TSDB_CODE_INVALID_PARA : TSDB_CODE_SUCCESS;
  }

  if (pConfig->dbFName == NULL || pConfig->dbFName[0] == '\0') {
    return TSDB_CODE_STREAM_NOTIFY_DB_INVALID;
  }

  if (!requireIdentity) {
    return TSDB_CODE_SUCCESS;
  }

  if (pTarget->dbUid <= 0 || pTarget->stbUid == 0 || pTarget->ctbUid == 0 ||
      pTarget->schemaVersion <= 0 || pTarget->vgId <= 0 || pTarget->ctbName[0] == '\0' ||
      pTarget->pSchema == NULL || pTarget->pSchema->nCols <= 0 || pTarget->pSchema->pSchema == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }

  return TSDB_CODE_SUCCESS;
}

void streamNotifyPersistTargetClear(SStreamNotifyPersistTarget* pTarget) {
  if (pTarget == NULL) {
    return;
  }

  taosMemoryFreeClear(pTarget->config.dbFName);
  if (pTarget->pSchema != NULL) {
    tDeleteSchemaWrapper(pTarget->pSchema);
    pTarget->pSchema = NULL;
  }
  memset(pTarget, 0, sizeof(*pTarget));
}

int32_t streamNotifyPersistTargetBuildDeploy(const SCMCreateStreamReq* pCreate, const char* ctbName,
                                             const SSchema* pCols, int32_t numOfCols,
                                             SStreamNotifyPersistTarget* pTarget) {
  int32_t code = TSDB_CODE_SUCCESS;
  if (pCreate == NULL || pTarget == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }

  streamNotifyPersistTargetClear(pTarget);
  if (!pCreate->notifyPersist) {
    return TSDB_CODE_SUCCESS;
  }

  if (pCreate->notifyDb == NULL || ctbName == NULL || ctbName[0] == '\0' || pCols == NULL || numOfCols <= 0) {
    return TSDB_CODE_INVALID_PARA;
  }

  pTarget->config.enabled = 1;
  pTarget->dbUid = pCreate->notifyDbUid;
  pTarget->stbUid = pCreate->notifyStbSuid;
  pTarget->schemaVersion = pCreate->notifyStbColVer > 0 ? pCreate->notifyStbColVer : pCreate->notifyStbSver;
  pTarget->ctbUid = pCreate->notifyCtbUid;
  pTarget->vgId = pCreate->notifyVgId;
  tstrncpy(pTarget->ctbName, ctbName, sizeof(pTarget->ctbName));

  pTarget->config.dbFName = taosStrdup(pCreate->notifyDb);
  if (pTarget->config.dbFName == NULL) {
    code = TSDB_CODE_OUT_OF_MEMORY;
  }

  if (code == TSDB_CODE_SUCCESS) {
    pTarget->pSchema = taosMemoryCalloc(1, sizeof(SSchemaWrapper));
    if (pTarget->pSchema == NULL) {
      code = TSDB_CODE_OUT_OF_MEMORY;
    } else {
      pTarget->pSchema->pSchema = taosMemoryCalloc(numOfCols, sizeof(SSchema));
      if (pTarget->pSchema->pSchema == NULL) {
        code = TSDB_CODE_OUT_OF_MEMORY;
      } else {
        memcpy(pTarget->pSchema->pSchema, pCols, numOfCols * sizeof(SSchema));
        pTarget->pSchema->nCols = numOfCols;
        pTarget->pSchema->version = pTarget->schemaVersion;
      }
    }
  }

  // The identity is what makes the target addressable, so a partially assigned one is refused here
  // instead of surfacing at the first flush.
  if (code == TSDB_CODE_SUCCESS) {
    code = streamNotifyPersistTargetValidate(pTarget, true);
  }

  if (code != TSDB_CODE_SUCCESS) {
    streamNotifyPersistTargetClear(pTarget);
  }
  return code;
}

int32_t streamNotifyPersistTargetClone(const SStreamNotifyPersistTarget* pSrc,
                                       SStreamNotifyPersistTarget*       pDst) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;

  TSDB_CHECK_NULL(pDst, code, lino, _exit, TSDB_CODE_INVALID_PARA);
  if (pSrc == NULL) {
    streamNotifyPersistTargetClear(pDst);
    return TSDB_CODE_SUCCESS;
  }

  if (pSrc == pDst) {
    return TSDB_CODE_SUCCESS;
  }

  streamNotifyPersistTargetClear(pDst);

  if (pSrc->pSchema != NULL && (pSrc->pSchema->pSchema == NULL || pSrc->pSchema->nCols <= 0)) {
    // tCloneSSchemaWrapper signals this by returning NULL, which is indistinguishable from OOM;
    // reject the malformed source up front so the caller gets an accurate code.
    code = TSDB_CODE_INVALID_PARA;
    TSDB_CHECK_CODE(code, lino, _exit);
  }

  pDst->config.enabled = pSrc->config.enabled;
  pDst->dbUid = pSrc->dbUid;
  pDst->stbUid = pSrc->stbUid;
  pDst->schemaVersion = pSrc->schemaVersion;
  pDst->ctbUid = pSrc->ctbUid;
  pDst->vgId = pSrc->vgId;
  tstrncpy(pDst->ctbName, pSrc->ctbName, sizeof(pDst->ctbName));

  if (pSrc->config.dbFName != NULL) {
    pDst->config.dbFName = taosStrdup(pSrc->config.dbFName);
    TSDB_CHECK_NULL(pDst->config.dbFName, code, lino, _exit, TSDB_CODE_OUT_OF_MEMORY);
  }

  if (pSrc->pSchema != NULL) {
    pDst->pSchema = tCloneSSchemaWrapper(pSrc->pSchema);
    TSDB_CHECK_NULL(pDst->pSchema, code, lino, _exit, TSDB_CODE_OUT_OF_MEMORY);
  }

_exit:
  if (code != TSDB_CODE_SUCCESS) {
    streamNotifyPersistTargetClear(pDst);
  }
  return code;
}

void tFreeSStreamNotifyPersistDeploy(void* param) {
  SStreamNotifyPersistDeploy* pDeploy = param;
  if (pDeploy == NULL) {
    return;
  }
  streamNotifyPersistTargetClear(&pDeploy->target);
}

static int32_t tEncodeStreamNotifyPersistTarget(SEncoder* pEncoder, const SStreamNotifyPersistTarget* pTarget) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;

  TAOS_CHECK_EXIT(tEncodeI8(pEncoder, pTarget->config.enabled));
  TAOS_CHECK_EXIT(tEncodeCStr(pEncoder, pTarget->config.dbFName));
  TAOS_CHECK_EXIT(tEncodeI64(pEncoder, pTarget->dbUid));
  TAOS_CHECK_EXIT(tEncodeU64(pEncoder, pTarget->stbUid));
  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, pTarget->schemaVersion));
  TAOS_CHECK_EXIT(tEncodeU64(pEncoder, pTarget->ctbUid));
  TAOS_CHECK_EXIT(tEncodeCStr(pEncoder, pTarget->ctbName));
  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, pTarget->vgId));
  TAOS_CHECK_EXIT(tEncodeSSchemaWrapper(pEncoder, pTarget->pSchema));

_exit:
  return code;
}

static int32_t tDecodeStreamNotifyPersistTarget(SDecoder* pDecoder, SStreamNotifyPersistTarget* pTarget) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;

  TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &pTarget->config.enabled));
  TAOS_CHECK_EXIT(tDecodeCStrAllocChecked(pDecoder, (void**)&pTarget->config.dbFName, NULL));
  TAOS_CHECK_EXIT(tDecodeI64(pDecoder, &pTarget->dbUid));
  TAOS_CHECK_EXIT(tDecodeU64(pDecoder, &pTarget->stbUid));
  TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &pTarget->schemaVersion));
  TAOS_CHECK_EXIT(tDecodeU64(pDecoder, &pTarget->ctbUid));
  TAOS_CHECK_EXIT(tDecodeCStrTo(pDecoder, pTarget->ctbName));
  TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &pTarget->vgId));

  pTarget->pSchema = taosMemoryCalloc(1, sizeof(SSchemaWrapper));
  TSDB_CHECK_NULL(pTarget->pSchema, code, lino, _exit, TSDB_CODE_OUT_OF_MEMORY);
  TAOS_CHECK_EXIT(tDecodeSSchemaWrapper(pDecoder, pTarget->pSchema));

  code = streamNotifyPersistTargetValidate(pTarget, true);

_exit:
  return code;
}

int32_t tEncodeStreamNotifyPersistFrame(SEncoder* pEncoder, const SArray* pDeploys) {
  int32_t       code = TSDB_CODE_SUCCESS;
  int32_t       lino = 0;
  const int32_t num = taosArrayGetSize(pDeploys);
  if (num <= 0) {
    return TSDB_CODE_SUCCESS;
  }

  TAOS_CHECK_EXIT(tStartEncodeStreamTailFrame(pEncoder, STREAM_HB_NOTIFY_PERSIST_MAGIC, STREAM_NOTIFY_PERSIST_VERSION, 0));
  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, num));
  for (int32_t i = 0; i < num; ++i) {
    const SStreamNotifyPersistDeploy* pDeploy = taosArrayGet(pDeploys, i);
    TAOS_CHECK_EXIT(streamNotifyPersistTargetValidate(&pDeploy->target, true));
    TAOS_CHECK_EXIT(tEncodeI64(pEncoder, pDeploy->key.streamId));
    TAOS_CHECK_EXIT(tEncodeI64(pEncoder, pDeploy->key.taskId));
    TAOS_CHECK_EXIT(tEncodeI64(pEncoder, pDeploy->key.seriousId));
    TAOS_CHECK_EXIT(tEncodeI8(pEncoder, pDeploy->key.taskType));
    TAOS_CHECK_EXIT(tEncodeI16(pEncoder, pDeploy->protocolVersion));
    TAOS_CHECK_EXIT(tEncodeStreamNotifyPersistTarget(pEncoder, &pDeploy->target));
  }
  tEndEncodeStreamTailFrame(pEncoder);

_exit:
  return code;
}

int32_t tDecodeStreamNotifyPersistFrame(SStreamTailFrameDecoder* pFrame, SArray** ppDeploys) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;

  if (ppDeploys == NULL) return TSDB_CODE_INVALID_PARA;
  *ppDeploys = NULL;
  if (pFrame == NULL) return TSDB_CODE_INVALID_PARA;

  const size_t minimumKeySize = 3 * sizeof(int64_t) + sizeof(int8_t) + sizeof(int16_t);
  const size_t minimumTargetSize = 3 * sizeof(int64_t) + 2 * sizeof(int32_t) + 5 * sizeof(int8_t);
  int32_t num = 0;
  code = tDecodeI32(&pFrame->payloadDecoder, &num);
  if (code != TSDB_CODE_SUCCESS || num <= 0 || num > INT32_MAX / (int32_t)sizeof(SStreamNotifyPersistDeploy) ||
      (size_t)num > TD_CODER_REMAIN_CAPACITY(&pFrame->payloadDecoder) / (minimumKeySize + minimumTargetSize)) {
    uDebug("invalid stream notify persist frame record count:%d, payload length:%u", num, pFrame->payloadLength);
    code = TSDB_CODE_INVALID_MSG;
    TSDB_CHECK_CODE(code, lino, _exit);
  }

  *ppDeploys = taosArrayInit(num, sizeof(SStreamNotifyPersistDeploy));
  if (*ppDeploys == NULL) {
    code = terrno;
    TSDB_CHECK_CODE(code, lino, _exit);
  }

  for (int32_t i = 0; i < num; ++i) {
    SStreamNotifyPersistDeploy deploy = {0};
    code = tDecodeI64(&pFrame->payloadDecoder, &deploy.key.streamId);
    if (code == TSDB_CODE_SUCCESS) code = tDecodeI64(&pFrame->payloadDecoder, &deploy.key.taskId);
    if (code == TSDB_CODE_SUCCESS) code = tDecodeI64(&pFrame->payloadDecoder, &deploy.key.seriousId);
    if (code == TSDB_CODE_SUCCESS) code = tDecodeI8(&pFrame->payloadDecoder, &deploy.key.taskType);
    if (code == TSDB_CODE_SUCCESS) code = tDecodeI16(&pFrame->payloadDecoder, &deploy.protocolVersion);
    if (code == TSDB_CODE_SUCCESS) code = tDecodeStreamNotifyPersistTarget(&pFrame->payloadDecoder, &deploy.target);
    if (code != TSDB_CODE_SUCCESS) {
      tFreeSStreamNotifyPersistDeploy(&deploy);
      TSDB_CHECK_CODE(code, lino, _exit);
    }
    if (taosArrayPush(*ppDeploys, &deploy) == NULL) {
      tFreeSStreamNotifyPersistDeploy(&deploy);
      code = terrno;
      TSDB_CHECK_CODE(code, lino, _exit);
    }
  }

_exit:
  if (code != TSDB_CODE_SUCCESS) {
    taosArrayDestroyEx(*ppDeploys, tFreeSStreamNotifyPersistDeploy);
    *ppDeploys = NULL;
  }
  return code;
}

static int32_t tStreamNotifyPersistTaskAddOptions(const SStmTaskDeploy* pTask) {
  switch (pTask->task.type) {
    case STREAM_TRIGGER_TASK:
      return pTask->msg.trigger.addOptions;
    case STREAM_RUNNER_TASK:
      return pTask->msg.runner.addOptions;
    default:
      return 0;
  }
}

typedef struct SStreamNotifyPersistBinding {
  SStmTaskDeploy*                   task;
  const SStreamNotifyPersistDeploy* record;
  SStreamNotifyPersistTarget*       target;
} SStreamNotifyPersistBinding;

static int32_t tIndexStreamNotifyPersistTask(SHashObj* index, SStmTaskDeploy* task) {
  if (task == NULL || !BIT_FLAG_TEST_MASK(tStreamNotifyPersistTaskAddOptions(task), STREAM_OPTION_NOTIFY_PERSIST)) {
    return TSDB_CODE_SUCCESS;
  }
  if (index == NULL) return TSDB_CODE_INVALID_MSG;

  int64_t key[] = {task->task.streamId, task->task.taskId, task->task.seriousId, (int8_t)task->task.type};
  SStreamNotifyPersistBinding binding = {.task = task};
  int32_t code = taosHashPut(index, key, sizeof(key), &binding, sizeof(binding));
  return code == TSDB_CODE_DUP_KEY ? TSDB_CODE_INVALID_MSG : code;
}

static void tFreeStreamNotifyPersistBinding(void* param) {
  SStreamNotifyPersistBinding* binding = param;
  streamNotifyPersistTargetClear(binding->target);
  taosMemoryFree(binding->target);
}

int32_t tBindStreamNotifyPersistDeploys(const SArray* pStreamList, SArray* pDeploys) {
  int32_t     code = TSDB_CODE_SUCCESS;
  int32_t     lino = 0;
  const int32_t deployNum = taosArrayGetSize(pDeploys);
  const int32_t streamNum = taosArrayGetSize(pStreamList);
  SHashObj*   index = NULL;
  SStreamNotifyPersistBinding* binding = NULL;

  if (deployNum > 0) {
    index = taosHashInit(deployNum, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), false, HASH_NO_LOCK);
    TSDB_CHECK_NULL(index, code, lino, _exit, terrno);
    taosHashSetFreeFp(index, tFreeStreamNotifyPersistBinding);
  }

  for (int32_t i = 0; i < streamNum; ++i) {
    SStmStreamDeploy* stream = taosArrayGet(pStreamList, i);
    if (stream == NULL) continue;

    for (int32_t j = 0; j < taosArrayGetSize(stream->runnerTasks); ++j) {
      TAOS_CHECK_EXIT(tIndexStreamNotifyPersistTask(index, taosArrayGet(stream->runnerTasks, j)));
    }
    TAOS_CHECK_EXIT(tIndexStreamNotifyPersistTask(index, stream->triggerTask));
  }

  if (index == NULL) return TSDB_CODE_SUCCESS;
  if (taosHashGetSize(index) != deployNum) TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);

  for (int32_t i = 0; i < deployNum; ++i) {
    const SStreamNotifyPersistDeploy* record = taosArrayGet(pDeploys, i);
    int64_t key[] = {record->key.streamId, record->key.taskId, record->key.seriousId, record->key.taskType};
    SStreamNotifyPersistBinding* match = taosHashGet(index, key, sizeof(key));
    if (match == NULL || match->record != NULL || record->protocolVersion != STREAM_NOTIFY_PERSIST_VERSION) {
      TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
    }
    match->record = record;
  }

  while ((binding = taosHashIterate(index, binding)) != NULL) {
    binding->target = taosMemoryCalloc(1, sizeof(SStreamNotifyPersistTarget));
    TSDB_CHECK_NULL(binding->target, code, lino, _exit, TSDB_CODE_OUT_OF_MEMORY);
    TAOS_CHECK_EXIT(streamNotifyPersistTargetClone(&binding->record->target, binding->target));
  }

  while ((binding = taosHashIterate(index, binding)) != NULL) {
    streamNotifyPersistTargetClear(binding->task->pNotifyTarget);
    taosMemoryFree(binding->task->pNotifyTarget);
    binding->task->pNotifyTarget = binding->target;
    binding->target = NULL;
  }

_exit:
  if (binding != NULL) taosHashCancelIterate(index, binding);
  taosHashCleanup(index);
  if (code != TSDB_CODE_SUCCESS) {
    uDebug("failed to bind stream notify persist targets, records:%d, line:%d, error:%s",
           deployNum, lino, tstrerror(code));
  }
  return code;
}

int32_t tCloneStreamCreateDeployPointers(SCMCreateStreamReq *pSrc, SCMCreateStreamReq** ppDst) {
  int32_t code = 0, lino = 0;
  if (NULL == pSrc) {
    return code;
  } 

  void* p = NULL;
  int32_t num = 0;
  *ppDst = taosMemoryCalloc(1, sizeof(SCMCreateStreamReq));
  TSDB_CHECK_NULL(*ppDst, code, lino, _exit, terrno);

  SCMCreateStreamReq* pDst = *ppDst;
  tstrncpy(pDst->charset, pSrc->charset, sizeof(pDst->charset));

  TAOS_CHECK_EXIT(tCloneStreamTimeAlignSpec(pSrc->pTimeAlign, &pDst->pTimeAlign));
  if (pSrc->triggerSourceColIds != NULL) {
    pDst->triggerSourceColIds = taosArrayDup(pSrc->triggerSourceColIds, NULL);
    TSDB_CHECK_NULL(pDst->triggerSourceColIds, code, lino, _exit, terrno);
  }

  if (pSrc->pWindowPlan != NULL) {
    TAOS_CHECK_EXIT(tCloneStreamWindowPlan(pSrc->pWindowPlan, &pDst->pWindowPlan));
  }

  if (pSrc->outDB) {
    pDst->outDB = COPY_STR(pSrc->outDB);
    TSDB_CHECK_NULL(pDst->outDB, code, lino, _exit, terrno);
  }
  
  if (pSrc->triggerTblName) {
    pDst->triggerTblName = COPY_STR(pSrc->triggerTblName);
    TSDB_CHECK_NULL(pDst->triggerTblName, code, lino, _exit, terrno);
  }
  
  if (pSrc->outTblName) {
    pDst->outTblName = COPY_STR(pSrc->outTblName);
    TSDB_CHECK_NULL(pDst->outTblName, code, lino, _exit, terrno);
  }
  
  if (pSrc->pNotifyAddrUrls) {
    num = taosArrayGetSize(pSrc->pNotifyAddrUrls);
    if (num > 0) {
      pDst->pNotifyAddrUrls = taosArrayInit(num, POINTER_BYTES);
      TSDB_CHECK_NULL(pDst->pNotifyAddrUrls, code, lino, _exit, terrno);
    }
    for (int32_t i = 0; i < num; ++i) {
      p = taosStrdup(taosArrayGetP(pSrc->pNotifyAddrUrls, i));
      TSDB_CHECK_NULL(p, code, lino, _exit, terrno);
      TSDB_CHECK_NULL(taosArrayPush(pDst->pNotifyAddrUrls, &p), code, lino, _exit, terrno);
    }
  }

  if (pSrc->notifyDb) {
    pDst->notifyDb = COPY_STR(pSrc->notifyDb);
    TSDB_CHECK_NULL(pDst->notifyDb, code, lino, _exit, terrno);
  }
  
  if (pSrc->triggerFilterCols) {
    pDst->triggerFilterCols = COPY_STR(pSrc->triggerFilterCols);
    TSDB_CHECK_NULL(pDst->triggerFilterCols, code, lino, _exit, terrno);
  }
  
  if (pSrc->triggerCols) {
    pDst->triggerCols = COPY_STR(pSrc->triggerCols);
    TSDB_CHECK_NULL(pDst->triggerCols, code, lino, _exit, terrno);
  }
  
  if (pSrc->partitionCols) {
    pDst->partitionCols = COPY_STR(pSrc->partitionCols);
    TSDB_CHECK_NULL(pDst->partitionCols, code, lino, _exit, terrno);
  }

  if (pSrc->durationTagCols) {
    pDst->durationTagCols = COPY_STR(pSrc->durationTagCols);
    TSDB_CHECK_NULL(pDst->durationTagCols, code, lino, _exit, terrno);
  }
  if (pSrc->derivativeTagCols) {
    pDst->derivativeTagCols = COPY_STR(pSrc->derivativeTagCols);
    TSDB_CHECK_NULL(pDst->derivativeTagCols, code, lino, _exit, terrno);
  }

  if (pSrc->rollupTagCols) {
    pDst->rollupTagCols = COPY_STR(pSrc->rollupTagCols);
    TSDB_CHECK_NULL(pDst->rollupTagCols, code, lino, _exit, terrno);
  }

  if (pSrc->outCols) {
    pDst->outCols = taosArrayDup(pSrc->outCols, NULL);
    TSDB_CHECK_NULL(pDst->outCols, code, lino, _exit, terrno);
  }

  if (pSrc->outStbFullCols) {
    pDst->outStbFullCols = taosArrayDup(pSrc->outStbFullCols, NULL);
    TSDB_CHECK_NULL(pDst->outStbFullCols, code, lino, _exit, terrno);
  }

  if (pSrc->outStbFullColCids) {
    pDst->outStbFullColCids = taosArrayDup(pSrc->outStbFullColCids, NULL);
    TSDB_CHECK_NULL(pDst->outStbFullColCids, code, lino, _exit, terrno);
  }
  
  if (pSrc->outTags) {
    pDst->outTags = taosArrayDup(pSrc->outTags, NULL);
    TSDB_CHECK_NULL(pDst->outTags, code, lino, _exit, terrno);
  }

  pDst->triggerType = pSrc->triggerType;
  
  switch (pSrc->triggerType) {
    case WINDOW_TYPE_STATE:
      if (pSrc->trigger.stateWin.pSlotIds) {
        pDst->trigger.stateWin.pSlotIds = taosArrayDup(pSrc->trigger.stateWin.pSlotIds, NULL);
        TSDB_CHECK_NULL(pDst->trigger.stateWin.pSlotIds, code, lino, _exit, terrno);
      }
      pDst->trigger.stateWin.extend = pSrc->trigger.stateWin.extend;
      pDst->trigger.stateWin.trueForType = pSrc->trigger.stateWin.trueForType;
      pDst->trigger.stateWin.trueForCount = pSrc->trigger.stateWin.trueForCount;
      pDst->trigger.stateWin.trueForDuration = pSrc->trigger.stateWin.trueForDuration;
      pDst->trigger.stateWin.trueForDurationTagColId = pSrc->trigger.stateWin.trueForDurationTagColId;
      pDst->trigger.stateWin.trueForCountTagColId = pSrc->trigger.stateWin.trueForCountTagColId;
      pDst->trigger.stateWin.startTrueForType = pSrc->trigger.stateWin.startTrueForType;
      pDst->trigger.stateWin.startTrueForCount = pSrc->trigger.stateWin.startTrueForCount;
      pDst->trigger.stateWin.startTrueForDuration = pSrc->trigger.stateWin.startTrueForDuration;
      pDst->trigger.stateWin.endTrueForType = pSrc->trigger.stateWin.endTrueForType;
      pDst->trigger.stateWin.endTrueForCount = pSrc->trigger.stateWin.endTrueForCount;
      pDst->trigger.stateWin.endTrueForDuration = pSrc->trigger.stateWin.endTrueForDuration;
      if (pSrc->trigger.stateWin.zeroth) {
        pDst->trigger.stateWin.zeroth = COPY_STR(pSrc->trigger.stateWin.zeroth);
        TSDB_CHECK_NULL(pDst->trigger.stateWin.zeroth, code, lino, _exit, terrno);
      }
      if (pSrc->trigger.stateWin.expr) {
        pDst->trigger.stateWin.expr = COPY_STR(pSrc->trigger.stateWin.expr);
        TSDB_CHECK_NULL(pDst->trigger.stateWin.expr, code, lino, _exit, terrno);
      }
      break;
    case WINDOW_TYPE_EVENT:
      if (pSrc->trigger.event.startCond) {
        pDst->trigger.event.startCond = COPY_STR(pSrc->trigger.event.startCond);
        TSDB_CHECK_NULL(pDst->trigger.event.startCond, code, lino, _exit, terrno);
      }
      
      if (pSrc->trigger.event.endCond) {
        pDst->trigger.event.endCond = COPY_STR(pSrc->trigger.event.endCond);
        TSDB_CHECK_NULL(pDst->trigger.event.endCond, code, lino, _exit, terrno);
      }
      pDst->trigger.event.trueForType = pSrc->trigger.event.trueForType;
      pDst->trigger.event.trueForCount = pSrc->trigger.event.trueForCount;
      pDst->trigger.event.trueForDuration = pSrc->trigger.event.trueForDuration;
      pDst->trigger.event.startTrueForType = pSrc->trigger.event.startTrueForType;
      pDst->trigger.event.startTrueForCount = pSrc->trigger.event.startTrueForCount;
      pDst->trigger.event.startTrueForDuration = pSrc->trigger.event.startTrueForDuration;
      pDst->trigger.event.endTrueForType = pSrc->trigger.event.endTrueForType;
      pDst->trigger.event.endTrueForCount = pSrc->trigger.event.endTrueForCount;
      pDst->trigger.event.endTrueForDuration = pSrc->trigger.event.endTrueForDuration;
      pDst->trigger.event.trueForDurationTagColId = pSrc->trigger.event.trueForDurationTagColId;
      pDst->trigger.event.startTrueForDurationTagColId = pSrc->trigger.event.startTrueForDurationTagColId;
      pDst->trigger.event.endTrueForDurationTagColId = pSrc->trigger.event.endTrueForDurationTagColId;
      pDst->trigger.event.trueForCountTagColId = pSrc->trigger.event.trueForCountTagColId;
      pDst->trigger.event.startTrueForCountTagColId = pSrc->trigger.event.startTrueForCountTagColId;
      pDst->trigger.event.endTrueForCountTagColId = pSrc->trigger.event.endTrueForCountTagColId;
      break;
    case WINDOW_TYPE_COUNT:
      pDst->trigger.count.countVal = pSrc->trigger.count.countVal;
      pDst->trigger.count.sliding = pSrc->trigger.count.sliding;
      if (pSrc->trigger.count.condCols) {
        pDst->trigger.count.condCols = COPY_STR(pSrc->trigger.count.condCols);
        TSDB_CHECK_NULL(pDst->trigger.count.condCols, code, lino, _exit, terrno);
      }
      break;
    default:
      pDst->trigger = pSrc->trigger;
      break;
  }


  if (pSrc->triggerScanPlan) {
    pDst->triggerScanPlan = COPY_STR(pSrc->triggerScanPlan);
    TSDB_CHECK_NULL(pDst->triggerScanPlan, code, lino, _exit, terrno);
  }
  
  if (pSrc->calcScanPlanList) {
    num = taosArrayGetSize(pSrc->calcScanPlanList);
    if (num > 0) {
      pDst->calcScanPlanList = taosArrayInit(num, sizeof(SStreamCalcScan));
      TSDB_CHECK_NULL(pDst->calcScanPlanList, code, lino, _exit, terrno);
    }
    for (int32_t i = 0; i < num; ++i) {
      SStreamCalcScan* sscan = taosArrayGet(pSrc->calcScanPlanList, i);
      SStreamCalcScan  dscan = {.readFromCache = sscan->readFromCache};

      // Persisted zero-partition scans decode with a NULL list.
      if (sscan->vgList) {
        dscan.vgList = taosArrayDup(sscan->vgList, NULL);
        TSDB_CHECK_NULL(dscan.vgList, code, lino, _exit, terrno);
      }

      dscan.scanPlan = COPY_STR(sscan->scanPlan);
      TSDB_CHECK_NULL(dscan.scanPlan, code, lino, _exit, terrno);

      /* Per-scan ext source identity (fixed-size arrays; federated multi-source calc). */
      tstrncpy(dscan.sourceName, sscan->sourceName, sizeof(dscan.sourceName));
      tstrncpy(dscan.extTable, sscan->extTable, sizeof(dscan.extTable));
      tstrncpy(dscan.tsColumn, sscan->tsColumn, sizeof(dscan.tsColumn));
      
      TSDB_CHECK_NULL(taosArrayPush(pDst->calcScanPlanList, &dscan), code, lino, _exit, terrno);
    }
  }
  
  if (pSrc->triggerPrevFilter) {
    pDst->triggerPrevFilter = COPY_STR(pSrc->triggerPrevFilter);
    TSDB_CHECK_NULL(pDst->triggerPrevFilter, code, lino, _exit, terrno);
  }
  
  if (pSrc->calcPlan) {
    pDst->calcPlan = COPY_STR(pSrc->calcPlan);
    TSDB_CHECK_NULL(pDst->calcPlan, code, lino, _exit, terrno);
  }
  
  if (pSrc->subTblNameExpr) {
    pDst->subTblNameExpr = COPY_STR(pSrc->subTblNameExpr);
    TSDB_CHECK_NULL(pDst->subTblNameExpr, code, lino, _exit, terrno);
  }
  
  if (pSrc->tagValueExpr) {
    pDst->tagValueExpr = COPY_STR(pSrc->tagValueExpr);
    TSDB_CHECK_NULL(pDst->tagValueExpr, code, lino, _exit, terrno);
  }
  
  if (pSrc->forceOutCols) {
    num = taosArrayGetSize(pSrc->forceOutCols);
    if (num > 0) {
      pDst->forceOutCols = taosArrayInit(num, sizeof(SStreamOutCol));
      TSDB_CHECK_NULL(pDst->forceOutCols, code, lino, _exit, terrno);
    }
    for (int32_t i = 0; i < num; ++i) {
      SStreamOutCol* scol = taosArrayGet(pSrc->forceOutCols, i);
      SStreamOutCol  dcol = {.type = scol->type};

      dcol.expr = COPY_STR(scol->expr);
      TSDB_CHECK_NULL(dcol.expr, code, lino, _exit, terrno);
      
      TSDB_CHECK_NULL(taosArrayPush(pDst->forceOutCols, &dcol), code, lino, _exit, terrno);
    }
  }

  if (pSrc->colCids) {
    pDst->colCids = taosArrayDup(pSrc->colCids, NULL);
    TSDB_CHECK_NULL(pDst->colCids, code, lino, _exit, terrno);
  }

  if (pSrc->tagCids) {
    pDst->tagCids = taosArrayDup(pSrc->tagCids, NULL);
    TSDB_CHECK_NULL(pDst->tagCids, code, lino, _exit, terrno);
  }

  pDst->triggerTblUid = pSrc->triggerTblUid;
  pDst->triggerTblSuid = pSrc->triggerTblSuid;
  pDst->triggerTblType = pSrc->triggerTblType;
  pDst->triggerPrec = pSrc->triggerPrec;
  pDst->deleteReCalc = pSrc->deleteReCalc;
  pDst->deleteOutTbl = pSrc->deleteOutTbl;
  pDst->flags = pSrc->flags;
  
_exit:

  if (code) {
    tFreeSCMCreateStreamReq(pDst);
    uError("%s failed at line %d since %s", __FUNCTION__, lino, tstrerror(code));
  }

  return code;
}


int32_t tSerializeSMReloadStreamReq(void *buf, int32_t len, const SMReloadStreamReq *req) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino = 0;
  tEncoderInit(&encoder, buf, len);
  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, req->db));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, req->stream));
  tEndEncode(&encoder);
  code = encoder.pos;
_exit:
  tEncoderClear(&encoder);
  return code;
}

int32_t tDeserializeSMReloadStreamReq(void *buf, int32_t len, SMReloadStreamReq *req) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino = 0;
  tDecoderInit(&decoder, buf, len);
  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeCStrToFixed(&decoder, req->db, sizeof(req->db)));
  TAOS_CHECK_EXIT(tDecodeCStrToFixed(&decoder, req->stream, sizeof(req->stream)));
  if (!req->db[0]) TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
  tEndDecode(&decoder);
_exit:
  tDecoderClear(&decoder);
  return code;
}

int32_t tSerializeSMPauseStreamReq(void *buf, int32_t bufLen, const SMPauseStreamReq *pReq) {
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  SEncoder encoder = {0};
  tEncoderInit(&encoder, buf, bufLen);
  TAOS_CHECK_EXIT(tStartEncode(&encoder));

  int32_t nameLen = pReq->name == NULL ? 0 : (int32_t)strlen(pReq->name) + 1;
  TAOS_CHECK_EXIT(tEncodeBinary(&encoder, pReq->name, nameLen));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->igNotExists));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->txnId));
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSMPauseStreamReq(void *buf, int32_t bufLen, SMPauseStreamReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;

  tDecoderInit(&decoder, buf, bufLen);
  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  // Stream names are consumed with strlen() downstream (sdbGetkeySize), so require the
  // terminator to be part of the payload and reject empty names.
  uint64_t nameLen = 0;
  TAOS_CHECK_EXIT(tDecodeCStrAllocChecked(&decoder, (void**)&pReq->name, &nameLen));
  if (nameLen == 0) {
    TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
  }
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->igNotExists));
  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->txnId));
  } else {
    pReq->txnId = 0;
  }
  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

void tFreeMPauseStreamReq(SMPauseStreamReq *pReq) {
  taosMemoryFreeClear(pReq->name);
}

int32_t tSerializeSMResumeStreamReq(void *buf, int32_t bufLen, const SMResumeStreamReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);
  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  int32_t nameLen = pReq->name == NULL ? 0 : (int32_t)strlen(pReq->name) + 1;
  TAOS_CHECK_EXIT(tEncodeBinary(&encoder, pReq->name, nameLen));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->igNotExists));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->igUntreated));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->txnId));
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSMResumeStreamReq(void *buf, int32_t bufLen, SMResumeStreamReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;

  tDecoderInit(&decoder, buf, bufLen);
  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  // Stream names are consumed with strlen() downstream (sdbGetkeySize), so require the
  // terminator to be part of the payload and reject empty names.
  uint64_t nameLen = 0;
  TAOS_CHECK_EXIT(tDecodeCStrAllocChecked(&decoder, (void**)&pReq->name, &nameLen));
  if (nameLen == 0) {
    TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
  }
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->igNotExists));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->igUntreated));
  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->txnId));
  } else {
    pReq->txnId = 0;
  }
  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

void tFreeMResumeStreamReq(SMResumeStreamReq *pReq) {
  taosMemoryFreeClear(pReq->name);
}

int32_t tSerializeSMRecalcStreamReq(void *buf, int32_t bufLen, const SMRecalcStreamReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);
  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  int32_t nameLen = pReq->name == NULL ? 0 : (int32_t)strlen(pReq->name) + 1;
  TAOS_CHECK_EXIT(tEncodeBinary(&encoder, pReq->name, nameLen));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->calcAll));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->timeRange.skey));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->timeRange.ekey));
  if (pReq->notifyHistory) TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->notifyHistory));
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSMRecalcStreamReq(void *buf, int32_t bufLen, SMRecalcStreamReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;

  tDecoderInit(&decoder, buf, bufLen);
  TAOS_CHECK_EXIT(tStartDecode(&decoder));

  // Stream names are consumed with strlen() downstream (sdbGetkeySize), so require the
  // terminator to be part of the payload and reject empty names.
  uint64_t nameLen = 0;
  TAOS_CHECK_EXIT(tDecodeCStrAllocChecked(&decoder, (void**)&pReq->name, &nameLen));
  if (nameLen == 0) {
    TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
  }
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->calcAll));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->timeRange.skey));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->timeRange.ekey));
  pReq->notifyHistory = 0;
  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->notifyHistory));
    if (pReq->notifyHistory != 1 || !tDecodeIsEnd(&decoder)) TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
  }
  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

void tFreeMRecalcStreamReq(SMRecalcStreamReq *pReq) {
  taosMemoryFreeClear(pReq->name);
}

static int32_t tEncodeStreamProgressReq(SEncoder *pEncoder, const SStreamProgressReq *pReq) {
  int32_t code = 0;
  int32_t lino;

  TAOS_CHECK_EXIT(tEncodeI64(pEncoder, pReq->streamId));
  TAOS_CHECK_EXIT(tEncodeI64(pEncoder, pReq->taskId));
  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, pReq->fetchIdx));

_exit:
  return code;
}

int32_t tSerializeStreamProgressReq(void *buf, int32_t bufLen, const SStreamProgressReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeStreamProgressReq(&encoder, pReq));

  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

static int32_t tDecodeStreamProgressReq(SDecoder *pDecoder, SStreamProgressReq *pReq) {
  int32_t code = 0;
  int32_t lino;

  TAOS_CHECK_EXIT(tDecodeI64(pDecoder, &pReq->streamId));
  TAOS_CHECK_EXIT(tDecodeI64(pDecoder, &pReq->taskId));
  TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &pReq->fetchIdx));

_exit:
  return code;
}

int32_t tDeserializeStreamProgressReq(void *buf, int32_t bufLen, SStreamProgressReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;

  tDecoderInit(&decoder, (char *)buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeStreamProgressReq(&decoder, pReq));

  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

static int32_t tEncodeStreamProgressRsp(SEncoder *pEncoder, const SStreamProgressRsp *pRsp) {
  int32_t code = 0;
  int32_t lino;

  TAOS_CHECK_EXIT(tEncodeI64(pEncoder, pRsp->streamId));
  TAOS_CHECK_EXIT(tEncodeI8(pEncoder, pRsp->fillHisFinished));
  TAOS_CHECK_EXIT(tEncodeI64(pEncoder, pRsp->progressDelay));
  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, pRsp->fetchIdx));

_exit:
  return code;
}

int32_t tSerializeStreamProgressRsp(void *buf, int32_t bufLen, const SStreamProgressRsp *pRsp) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeStreamProgressRsp(&encoder, pRsp));

  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

static int32_t tDecodeStreamProgressRsp(SDecoder *pDecoder, SStreamProgressRsp *pRsp) {
  int32_t code = 0;
  int32_t lino;

  TAOS_CHECK_EXIT(tDecodeI64(pDecoder, &pRsp->streamId));
  TAOS_CHECK_EXIT(tDecodeI8(pDecoder, (int8_t *)&pRsp->fillHisFinished));
  TAOS_CHECK_EXIT(tDecodeI64(pDecoder, &pRsp->progressDelay));
  TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &pRsp->fetchIdx));

_exit:
  return code;
}

int32_t tDeserializeSStreamProgressRsp(void *buf, int32_t bufLen, SStreamProgressRsp *pRsp) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;

  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeStreamProgressRsp(&decoder, pRsp));

  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

int32_t tSerializeSTriggerOrigTableInfoRsp(void* buf, int32_t bufLen, const SSTriggerOrigTableInfoRsp* pRsp){
  SEncoder encoder = {0};
  int32_t  code = TSDB_CODE_SUCCESS;
  int32_t  lino = 0;
  int32_t  tlen = 0;

  tEncoderInit(&encoder, buf, bufLen);
  TAOS_CHECK_EXIT(tStartEncode(&encoder));

  int32_t size = taosArrayGetSize(pRsp->cols);
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, size));
  for (int32_t i = 0; i < size; ++i) {
    OTableInfoRsp* oInfo = taosArrayGet(pRsp->cols, i);
    if (oInfo == NULL) {
      uError("col id is NULL at index %d", i);
      code = TSDB_CODE_INVALID_PARA;
      goto _exit;
    }
    TAOS_CHECK_EXIT(tEncodeI64(&encoder, oInfo->suid));
    TAOS_CHECK_EXIT(tEncodeI64(&encoder, oInfo->uid));
    TAOS_CHECK_EXIT(tEncodeI16(&encoder, oInfo->cid));
  }

  for (int32_t i = 0; i < size; ++i) {
    const OTableInfoRsp* col = taosArrayGet(pRsp->cols, i);
    TAOS_CHECK_EXIT(tEncodeI32(&encoder, col->bytes));
  }
  tEndEncode(&encoder);

_exit:
  if (code != TSDB_CODE_SUCCESS) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDserializeSTriggerOrigTableInfoRsp(void* buf, int32_t bufLen, SSTriggerOrigTableInfoRsp* pRsp){
  SDecoder decoder = {0};
  int32_t  code = TSDB_CODE_SUCCESS;
  int32_t  lino = 0;

  tDecoderInit(&decoder, buf, bufLen);
  TAOS_CHECK_EXIT(tStartDecode(&decoder));

  int32_t size = 0;
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &size));
  pRsp->cols = taosArrayInit(size, sizeof(OTableInfoRsp));
  if (pRsp->cols == NULL) {
    code = terrno;
    uError("failed to allocate memory for cids, size: %d, errno: %d", size, code);
    goto _exit;
  }
  for (int32_t i = 0; i < size; ++i) {
    OTableInfoRsp* oInfo = taosArrayReserve(pRsp->cols, 1);
    if (oInfo == NULL) {
      code = terrno;
      uError("failed to reserve memory for OTableInfo, size: %d, errno: %d", size, code);
      goto _exit;
    }
    TAOS_CHECK_RETURN(tDecodeI64(&decoder, &oInfo->suid));
    TAOS_CHECK_RETURN(tDecodeI64(&decoder, &oInfo->uid));
    TAOS_CHECK_RETURN(tDecodeI16(&decoder, &oInfo->cid));
  }

  if (!tDecodeIsEnd(&decoder)) {
    for (int32_t i = 0; i < size; ++i) {
      OTableInfoRsp* col = taosArrayGet(pRsp->cols, i);
      TAOS_CHECK_EXIT(tDecodeI32(&decoder, &col->bytes));
    }
    if (!tDecodeIsEnd(&decoder)) TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
  }
  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

void    tDestroySTriggerOrigTableInfoRsp(SSTriggerOrigTableInfoRsp* pRsp){
  taosArrayDestroy(pRsp->cols);
}

void tDestroySTriggerPullRequest(SSTriggerPullRequestUnion* pReq) {
  if (pReq != NULL && pReq->base.type == STRIGGER_PULL_GROUP_COL_VALUE_BATCH) {
    taosArrayDestroy(pReq->groupColValueReq.gids);
    pReq->groupColValueReq.gids = NULL;
  }
  if (pReq != NULL && pReq->base.type == STRIGGER_PULL_FIRST_TS) {
    taosArrayDestroy(pReq->firstTsReq.uids);
    pReq->firstTsReq.uids = NULL;
    taosArrayDestroy(pReq->firstTsReq.recalcEnds);
    pReq->firstTsReq.recalcEnds = NULL;
  }
  if (pReq == NULL) return;
  if (pReq->base.type == STRIGGER_PULL_TSDB_META || pReq->base.type == STRIGGER_PULL_TSDB_META_NEXT) {
    taosArrayDestroy(pReq->tsdbMetaReq.uids);
    pReq->tsdbMetaReq.uids = NULL;
  }
  if (pReq->base.type == STRIGGER_PULL_WAL_META_NEW) {
    taosArrayDestroy(pReq->walMetaNewReq.historyGroups);
    pReq->walMetaNewReq.historyGroups = NULL;
  }
  if (pReq->base.type == STRIGGER_PULL_WAL_META_DATA_NEW) {
    taosArrayDestroy(pReq->walMetaDataNewReq.historyGroups);
    pReq->walMetaDataNewReq.historyGroups = NULL;
  }
  if (pReq->base.type == STRIGGER_PULL_TIME_ALIGN_WAL_RANGE) {
    taosArrayDestroy(pReq->walRangeReq.uids);
    pReq->walRangeReq.uids = NULL;
  }
  if (pReq->base.type == STRIGGER_PULL_TIME_ALIGN_WAL_CHECK) {
    taosArrayDestroy(pReq->walCheckReq.cells);
    pReq->walCheckReq.cells = NULL;
  }
  if (pReq->base.type == STRIGGER_PULL_WAL_DATA_NEW || pReq->base.type == STRIGGER_PULL_WAL_CALC_DATA_NEW) {
    SSTriggerWalDataNewRequest* pRequest = (SSTriggerWalDataNewRequest*)pReq;
    taosArrayDestroy(pRequest->versions);
    tSimpleHashCleanup(pRequest->ranges);
  } else if (pReq->base.type == STRIGGER_PULL_TIME_ALIGN_DATA) {
    taosArrayDestroy(pReq->timeAlignDataReq.cids);
    pReq->timeAlignDataReq.cids = NULL;
  } else if (pReq->base.type == STRIGGER_PULL_TSDB_DATA) {
    SSTriggerTsdbDataRequest* pRequest = (SSTriggerTsdbDataRequest*)pReq;
    if (pRequest->cids != NULL) {
      taosArrayDestroy(pRequest->cids);
      pRequest->cids = NULL;
    }
  } else if (pReq->base.type == STRIGGER_PULL_VTABLE_INFO) {
    SSTriggerVirTableInfoRequest* pRequest = (SSTriggerVirTableInfoRequest*)pReq;
    if (pRequest->cids != NULL) {
      taosArrayDestroy(pRequest->cids);
      pRequest->cids = NULL;
    }
    if (pRequest->uids != NULL) {
      taosArrayDestroy(pRequest->uids);
      pRequest->uids = NULL;
    }
  } else if (pReq->base.type == STRIGGER_PULL_VTABLE_PSEUDO_COL) {
    SSTriggerVirTablePseudoColRequest *pRequest = (SSTriggerVirTablePseudoColRequest*)pReq;
    if (pRequest->cids != NULL) {
      taosArrayDestroy(pRequest->cids);
      pRequest->cids = NULL;
    }
  } else if (pReq->base.type == STRIGGER_PULL_OTABLE_INFO) {
    SSTriggerOrigTableInfoRequest* pRequest = (SSTriggerOrigTableInfoRequest*)pReq;
    if (pRequest->cols != NULL) {
      taosArrayDestroy(pRequest->cols);
      pRequest->cols = NULL;
    }
  } else if (pReq->base.type == STRIGGER_PULL_SET_TABLE) {
    SSTriggerSetTableRequest* pRequest = (SSTriggerSetTableRequest*)pReq;
    tSimpleHashCleanup(pRequest->uidInfoTrigger);
    tSimpleHashCleanup(pRequest->uidInfoCalc);
    taosArrayDestroy(pRequest->physicalAliases[0]);
    taosArrayDestroy(pRequest->physicalAliases[1]);
    taosArrayDestroy(pRequest->physicalWidths[0]);
    taosArrayDestroy(pRequest->physicalWidths[1]);
  } else if (pReq->base.type == STRIGGER_PULL_LAST_TS_EXT || pReq->base.type == STRIGGER_PULL_META_EXT ||
             pReq->base.type == STRIGGER_PULL_DATA_EXT || pReq->base.type == STRIGGER_PULL_META_DATA_EXT ||
             pReq->base.type == STRIGGER_PULL_CALC_DATA_EXT || pReq->base.type == STRIGGER_PULL_GROUP_COL_VALUE_EXT) {
    SSTriggerExtPullReq* pExtReq = (SSTriggerExtPullReq*)pReq;
    tSimpleHashCleanup(pExtReq->pUidMaxTs);
    pExtReq->pUidMaxTs = NULL;
    tSimpleHashCleanup(pExtReq->pUidWindow);
    pExtReq->pUidWindow = NULL;
  }
  pReq->base.progressStepId = 0;
  pReq->base.progressRequestToken = 0;
}

int32_t encodePlainArray(SEncoder *encoder, SArray *pArr) {
  int32_t  code = TSDB_CODE_SUCCESS;
  int32_t  lino = 0;
  int32_t  nEle = taosArrayGetSize(pArr);
  uint8_t* buf = (nEle > 0) ? TARRAY_DATA(pArr) : NULL;
  int32_t  len = (nEle > 0) ? (nEle * pArr->elemSize) : 0;
  TAOS_CHECK_EXIT(tEncodeBinary(encoder, buf, len));

_exit:
  return code;
}

int32_t decodePlainArray(SDecoder* decoder, SArray** ppArr, uint32_t elemSize) {
  int32_t  code = TSDB_CODE_SUCCESS;
  int32_t  lino = 0;
  void*    buf = NULL;
  uint64_t len = 0;
  TAOS_CHECK_EXIT(tDecodeBinaryAlloc(decoder, &buf, &len));

  if (len > 0) {
    *ppArr = taosArrayInit(0, elemSize);
    TSDB_CHECK_NULL(*ppArr, code, lino, _exit, terrno);
    TSWAP((*ppArr)->pData, buf);
    (*ppArr)->size = (*ppArr)->capacity = len / elemSize;
  }

_exit:
  if (buf != NULL) {
    taosMemoryFree(buf);
  }
  return code;
}

static int32_t encodeSetTableMapInfo(SEncoder* encoder, SSHashObj* pInfo) {
  int32_t  code = TSDB_CODE_SUCCESS;
  int32_t  lino = 0;
  int32_t size = tSimpleHashGetSize(pInfo);
  TAOS_CHECK_EXIT(tEncodeI32(encoder, size));
  int32_t iter = 0;
  void*   px = tSimpleHashIterate(pInfo, NULL, &iter);
  while (px != NULL) {
    int64_t* uid = tSimpleHashGetKey(px, NULL);
    TAOS_CHECK_EXIT(tEncodeI64(encoder, *uid));
    TAOS_CHECK_EXIT(tEncodeI64(encoder, *(uid + 1)));
    SSHashObj* info = *(SSHashObj**)px;
    int32_t len = tSimpleHashGetSize(info);
    TAOS_CHECK_EXIT(tEncodeI32(encoder, len));
    int32_t iter1 = 0;
    void*   px1 = tSimpleHashIterate(info, NULL, &iter1);
    while (px1 != NULL) {
      int16_t* slot = tSimpleHashGetKey(px1, NULL);
      int16_t* cid = (int16_t*)px1;
      TAOS_CHECK_EXIT(tEncodeI16(encoder, *slot));
      TAOS_CHECK_EXIT(tEncodeI16(encoder, *cid));

      px1 = tSimpleHashIterate(info, px1, &iter1);
    }

    px = tSimpleHashIterate(pInfo, px, &iter);
  }
  
_exit:
  return code;
}

int32_t tSerializeSTriggerTimeAlignWalRangeRsp(void* buf, int32_t len, const SSTriggerTimeAlignWalRangeRsp* rsp) {
  SEncoder encoder = {0};
  int32_t  code = 0, lino = 0;
  tEncoderInit(&encoder, buf, len);
  TAOS_CHECK_EXIT(tEncodeU64(&encoder, rsp->roundId));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, rsp->firstVer));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, rsp->nextVer));
  TAOS_CHECK_EXIT(tEncodeU8(&encoder, rsp->changed));
  code = encoder.pos;
_exit:
  tEncoderClear(&encoder);
  return code;
}

int32_t tDeserializeSTriggerTimeAlignWalRangeRsp(void* buf, int32_t len, SSTriggerTimeAlignWalRangeRsp* rsp) {
  if (!buf || len <= 0 || !rsp) return TSDB_CODE_INVALID_MSG;
  SDecoder decoder = {0};
  int32_t  code = 0, lino = 0;
  uint8_t  changed = 0;
  tDecoderInit(&decoder, buf, len);
  TAOS_CHECK_EXIT(tDecodeU64(&decoder, &rsp->roundId));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &rsp->firstVer));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &rsp->nextVer));
  TAOS_CHECK_EXIT(tDecodeU8(&decoder, &changed));
  if (!rsp->roundId || rsp->firstVer < 0 || rsp->nextVer < rsp->firstVer || changed > 1 || !tDecodeIsEnd(&decoder))
    TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
  rsp->changed = changed;
_exit:
  tDecoderClear(&decoder);
  return code;
}

int32_t tDecodeTimeAlignWalCheckRsp(const void* buf, int32_t len, uint64_t pageId, STimeAlignWalProbe* cells,
                                    int32_t n) {
  if (!buf || !cells || !pageId || n <= 0 || n > STREAM_TIME_ALIGN_WAL_CHECK_CELLS || len != sizeof(pageId) + n ||
      memcmp(buf, &pageId, sizeof(pageId)))
    return TSDB_CODE_INVALID_MSG;
  const uint8_t* written = (const uint8_t*)buf + sizeof(pageId);
  for (int32_t i = 0; i < n; ++i) {
    if (written[i] > 1) return TSDB_CODE_INVALID_MSG;
  }
  for (int32_t i = 0; i < n; ++i) cells[i].written = written[i];
  return 0;
}

int32_t tCompareTimeAlignWalProbe(const void* lhs, const void* rhs) {
  const STimeAlignWalProbe* l = lhs;
  const STimeAlignWalProbe* r = rhs;
  if (l->version != r->version) return l->version < r->version ? -1 : 1;
  if (l->uid != r->uid) return l->uid < r->uid ? -1 : 1;
  if (l->ts != r->ts) return l->ts < r->ts ? -1 : 1;
  if (l->cid != r->cid) return (int32_t)l->cid - r->cid;
  return (int32_t)l->physical - r->physical;
}

static int32_t encodeWalProbes(SEncoder* enc, const SArray* cells) {
  int32_t n = taosArrayGetSize(cells);
  if (n <= 0 || n > STREAM_TIME_ALIGN_WAL_CHECK_CELLS) return TSDB_CODE_INVALID_PARA;
  TAOS_CHECK_RETURN(tEncodeI32(enc, n));
  bool hasPhysical = false;
  for (int32_t i = 0; i < n; ++i) {
    const STimeAlignWalProbe* cell = taosArrayGet(cells, i);
    TAOS_CHECK_RETURN(tEncodeI64(enc, cell->version));
    TAOS_CHECK_RETURN(tEncodeI64(enc, cell->uid));
    TAOS_CHECK_RETURN(tEncodeI64(enc, cell->ts));
    TAOS_CHECK_RETURN(tEncodeI16(enc, cell->cid));
    hasPhysical |= cell->physical;
  }
  if (hasPhysical) {
    for (int32_t i = 0; i < n; ++i) {
      const STimeAlignWalProbe* cell = taosArrayGet(cells, i);
      TAOS_CHECK_RETURN(tEncodeBool(enc, cell->physical));
    }
  }
  return 0;
}

static int32_t decodeWalProbes(SDecoder* dec, SArray** cells) {
  int32_t n = 0;
  TAOS_CHECK_RETURN(tDecodeI32(dec, &n));
  if (n <= 0 || n > STREAM_TIME_ALIGN_WAL_CHECK_CELLS) return TSDB_CODE_INVALID_MSG;
  *cells = taosArrayInit_s(sizeof(STimeAlignWalProbe), n);
  if (!*cells) return terrno;
  for (int32_t i = 0; i < n; ++i) {
    STimeAlignWalProbe* cell = taosArrayGet(*cells, i);
    TAOS_CHECK_RETURN(tDecodeI64(dec, &cell->version));
    TAOS_CHECK_RETURN(tDecodeI64(dec, &cell->uid));
    TAOS_CHECK_RETURN(tDecodeI64(dec, &cell->ts));
    TAOS_CHECK_RETURN(tDecodeI16(dec, &cell->cid));
    if (cell->version < 0 || !cell->uid || cell->cid < PRIMARYKEY_TIMESTAMP_COL_ID) return TSDB_CODE_INVALID_MSG;
  }
  bool extended = !tDecodeIsEnd(dec);
  for (int32_t i = 0; i < n; ++i) {
    STimeAlignWalProbe* cell = taosArrayGet(*cells, i);
    if (extended) TAOS_CHECK_RETURN(tDecodeBool(dec, &cell->physical));
    if (i && tCompareTimeAlignWalProbe(cell - 1, cell) >= 0) return TSDB_CODE_INVALID_MSG;
  }
  return 0;
}

enum {
  STREAM_PULL_FLAG_TASK_NOT_READY = 1,
  STREAM_PULL_FLAG_WINDOW_PRESENCE = 2,
  STREAM_PULL_FLAG_RECALC_BOUNDS = 4,
  STREAM_PULL_FLAG_RESTART_REPLAY = 8,
  STREAM_PULL_FLAG_BATCH_PRESENCE_PAGES = 16,
};

int32_t tSerializeSTriggerPullRequest(void* buf, int32_t bufLen, const SSTriggerPullRequest* pReq) {
  SEncoder encoder = {0};
  int32_t  code = TSDB_CODE_SUCCESS;
  int32_t  lino = 0;
  int32_t  tlen = 0;

  tEncoderInit(&encoder, buf, bufLen);
  TAOS_CHECK_EXIT(tStartEncode(&encoder));

  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->type));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->streamId));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->readerTaskId));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->sessionId));

  switch (pReq->type) {
    case STRIGGER_PULL_SET_TABLE: {
      SSTriggerSetTableRequest* pRequest = (SSTriggerSetTableRequest*)pReq;
      TAOS_CHECK_EXIT(encodeSetTableMapInfo(&encoder, pRequest->uidInfoTrigger));
      TAOS_CHECK_EXIT(encodeSetTableMapInfo(&encoder, pRequest->uidInfoCalc));
      if (pRequest->timeAlignPrecision) {
        TAOS_CHECK_EXIT(tEncodeI8(&encoder, pRequest->timeAlignPrecision));
        for (int i = 0; i < 2; ++i) {
          size_t n = taosArrayGetSize(pRequest->physicalAliases[i]);
          if (n >= INT16_MAX) TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
          TAOS_CHECK_EXIT(tEncodeI16(&encoder, (int16_t)n));
          for (size_t j = 0; j < n; ++j)
            TAOS_CHECK_EXIT(tEncodeI16(&encoder, *(const int16_t*)taosArrayGet(pRequest->physicalAliases[i], j)));
        }
        if (pRequest->physicalWalKeys || taosArrayGetSize(pRequest->physicalWidths[0]) ||
            taosArrayGetSize(pRequest->physicalWidths[1])) {
          for (int i = 0; i < 2; ++i) {
            size_t n = taosArrayGetSize(pRequest->physicalWidths[i]);
            if (n >= INT16_MAX) TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
            TAOS_CHECK_EXIT(tEncodeI16(&encoder, n));
            for (size_t j = 0; j < n; ++j) {
              const SStreamWalSlotWidth* width = taosArrayGet(pRequest->physicalWidths[i], j);
              TAOS_CHECK_EXIT(tEncodeI16(&encoder, width->slot));
              TAOS_CHECK_EXIT(tEncodeI32(&encoder, width->bytes));
            }
          }
        }
        if (pRequest->physicalWalKeys) TAOS_CHECK_EXIT(tEncodeU8(&encoder, pRequest->physicalWalCells ? 2 : 1));
      }
      break;
    }
    case STRIGGER_PULL_LAST_TS: {
      break;
    }
    case STRIGGER_PULL_FIRST_TS: {
      SSTriggerFirstTsRequest* pRequest = (SSTriggerFirstTsRequest*)pReq;
      TAOS_CHECK_EXIT(tEncodeI64(&encoder, pRequest->gid));
      TAOS_CHECK_EXIT(tEncodeI64(&encoder, pRequest->startTime));
      TAOS_CHECK_EXIT(tEncodeI64(&encoder, pRequest->ver));
      if (pRequest->roundId || pRequest->uids != NULL) TAOS_CHECK_EXIT(tEncodeU64(&encoder, pRequest->roundId));
      if (pRequest->uids != NULL) {
        int32_t count = taosArrayGetSize(pRequest->uids);
        TAOS_CHECK_EXIT(tEncodeI32(&encoder, count));
        for (int32_t index = 0; index < count; ++index) {
          TAOS_CHECK_EXIT(tEncodeI64(&encoder, *(int64_t*)taosArrayGet(pRequest->uids, index)));
        }
      }
      break;
    }
    case STRIGGER_PULL_TSDB_META: {
      SSTriggerTsdbMetaRequest* pRequest = (SSTriggerTsdbMetaRequest*)pReq;
      TAOS_CHECK_EXIT(tEncodeI64(&encoder, pRequest->startTime));
      TAOS_CHECK_EXIT(tEncodeI64(&encoder, pRequest->endTime));
      TAOS_CHECK_EXIT(tEncodeI64(&encoder, pRequest->gid));
      TAOS_CHECK_EXIT(tEncodeI8(&encoder, pRequest->order));
      TAOS_CHECK_EXIT(tEncodeI64(&encoder, pRequest->ver));
      // Aligned opens and continuations both carry a stable page identity.
    }
    /* fall through */
    case STRIGGER_PULL_TSDB_META_NEXT: {
      SSTriggerTsdbMetaRequest* meta = (SSTriggerTsdbMetaRequest*)pReq;
      if (meta->roundId || meta->uids != NULL) {
        if ((meta->roundId == 0) != (meta->requestId == 0)) TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
        TAOS_CHECK_EXIT(tEncodeU64(&encoder, meta->roundId));
        TAOS_CHECK_EXIT(tEncodeU64(&encoder, meta->requestId));
        if (meta->uids != NULL) {
          int32_t count = taosArrayGetSize(meta->uids);
          TAOS_CHECK_EXIT(tEncodeI32(&encoder, count));
          for (int32_t index = 0; index < count; ++index) {
            TAOS_CHECK_EXIT(tEncodeI64(&encoder, *(int64_t*)taosArrayGet(meta->uids, index)));
          }
        }
      }
      break;
    }
    case STRIGGER_PULL_TSDB_TS_DATA: {
      SSTriggerTsdbTsDataRequest* pRequest = (SSTriggerTsdbTsDataRequest*)pReq;
      TAOS_CHECK_EXIT(tEncodeI64(&encoder, pRequest->suid));
      TAOS_CHECK_EXIT(tEncodeI64(&encoder, pRequest->uid));
      TAOS_CHECK_EXIT(tEncodeI64(&encoder, pRequest->skey));
      TAOS_CHECK_EXIT(tEncodeI64(&encoder, pRequest->ekey));
      TAOS_CHECK_EXIT(tEncodeI64(&encoder, pRequest->ver));
      if (pRequest->historyTagVersion != 0) {
        TAOS_CHECK_EXIT(tEncodeI64(&encoder, pRequest->historyTagVersion));
      }
      break;
    }
    case STRIGGER_PULL_TSDB_TRIGGER_DATA:
    case STRIGGER_PULL_TSDB_TRIGGER_DATA_NEXT: {
      const SSTriggerTsdbTriggerDataRequest* pRequest = (const SSTriggerTsdbTriggerDataRequest*)pReq;
      if (pReq->type == STRIGGER_PULL_TSDB_TRIGGER_DATA) {
        TAOS_CHECK_EXIT(tEncodeI64(&encoder, pRequest->startTime));
        TAOS_CHECK_EXIT(tEncodeI64(&encoder, pRequest->gid));
        TAOS_CHECK_EXIT(tEncodeI8(&encoder, pRequest->order));
        TAOS_CHECK_EXIT(tEncodeI64(&encoder, pRequest->ver));
      }
      if (pRequest->historyTagVersion != 0) {
        TAOS_CHECK_EXIT(tEncodeI64(&encoder, pRequest->historyTagVersion));
      }
      break;
    }
    case STRIGGER_PULL_TSDB_CALC_DATA: {
      SSTriggerTsdbCalcDataRequest* pRequest = (SSTriggerTsdbCalcDataRequest*)pReq;
      TAOS_CHECK_EXIT(tEncodeI64(&encoder, pRequest->gid));
      TAOS_CHECK_EXIT(tEncodeI64(&encoder, pRequest->skey));
      TAOS_CHECK_EXIT(tEncodeI64(&encoder, pRequest->ekey));
      TAOS_CHECK_EXIT(tEncodeI64(&encoder, pRequest->ver));
      if (pRequest->historyTagVersion != 0) {
        TAOS_CHECK_EXIT(tEncodeI64(&encoder, pRequest->historyTagVersion));
      }
      break;
    }
    case STRIGGER_PULL_TSDB_CALC_DATA_NEXT: {
      SSTriggerTsdbCalcDataRequest* pRequest = (SSTriggerTsdbCalcDataRequest*)pReq;
      if (pRequest->historyTagVersion != 0) {
        TAOS_CHECK_EXIT(tEncodeI64(&encoder, pRequest->historyTagVersion));
      }
      break;
    }
    case STRIGGER_PULL_TIME_ALIGN_BOUND:
    case STRIGGER_PULL_TIME_ALIGN_VALIDATE:
    case STRIGGER_PULL_TIME_ALIGN_RELEASE: {
      SSTriggerTimeAlignRoundRequest* request = (SSTriggerTimeAlignRoundRequest*)pReq;
      TAOS_CHECK_EXIT(tEncodeU64(&encoder, request->roundId));
      if (!request->roundId) TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
      if (request->base.type != STRIGGER_PULL_TIME_ALIGN_BOUND) break;
      TAOS_CHECK_EXIT(tEncodeI64(&encoder, request->window.skey));
      TAOS_CHECK_EXIT(tEncodeI64(&encoder, request->window.ekey));
      if (request->window.skey > request->window.ekey) TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
      if (request->resumeWal) {
        if (pReq->sessionId != STREAM_TRIGGER_REALTIME_SESSIONID) TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
        TAOS_CHECK_EXIT(tEncodeU8(&encoder, 1));
      }
      break;
    }
    case STRIGGER_PULL_TIME_ALIGN_DATA_NEXT:
    case STRIGGER_PULL_TIME_ALIGN_DATA_CLOSE:
    case STRIGGER_PULL_TIME_ALIGN_DATA: {
      SSTriggerTimeAlignDataRequest* pRequest = (SSTriggerTimeAlignDataRequest*)pReq;
      TAOS_CHECK_EXIT(tEncodeU64(&encoder, pRequest->roundId));
      TAOS_CHECK_EXIT(tEncodeI64(&encoder, pRequest->roundSessionId));
      TAOS_CHECK_EXIT(tEncodeU64(&encoder, pRequest->scanId));
      TAOS_CHECK_EXIT(tEncodeU64(&encoder, pRequest->batchId));
      if (pRequest->base.type != STRIGGER_PULL_TIME_ALIGN_DATA) break;
      TAOS_CHECK_EXIT(tEncodeI64(&encoder, pRequest->suid));
      TAOS_CHECK_EXIT(tEncodeI64(&encoder, pRequest->uid));
      TAOS_CHECK_EXIT(tEncodeI64(&encoder, pRequest->skey));
      TAOS_CHECK_EXIT(tEncodeI64(&encoder, pRequest->ekey));
      TAOS_CHECK_EXIT(encodePlainArray(&encoder, pRequest->cids));
      TAOS_CHECK_EXIT(tEncodeI8(&encoder, pRequest->order));
      TAOS_CHECK_EXIT(tEncodeI64(&encoder, pRequest->ver));
      break;
    }
    case STRIGGER_PULL_TSDB_DATA: {
      SSTriggerTsdbDataRequest* pRequest = (SSTriggerTsdbDataRequest*)pReq;
      TAOS_CHECK_EXIT(tEncodeI64(&encoder, pRequest->suid));
      TAOS_CHECK_EXIT(tEncodeI64(&encoder, pRequest->uid));
      TAOS_CHECK_EXIT(tEncodeI64(&encoder, pRequest->skey));
      TAOS_CHECK_EXIT(tEncodeI64(&encoder, pRequest->ekey));
      TAOS_CHECK_EXIT(encodePlainArray(&encoder, pRequest->cids));
      TAOS_CHECK_EXIT(tEncodeI8(&encoder, pRequest->order));
      TAOS_CHECK_EXIT(tEncodeI64(&encoder, pRequest->ver));
      break;
    }
    case STRIGGER_PULL_TSDB_DATA_NEXT: {
      break;
    }
    case STRIGGER_PULL_TIME_ALIGN_WAL_RANGE: {
      const SSTriggerTimeAlignWalRangeRequest* req = (const SSTriggerTimeAlignWalRangeRequest*)pReq;
      int32_t                                  n = taosArrayGetSize(req->uids);
      if (pReq->sessionId != STREAM_TRIGGER_HISTORY_SESSIONID || !req->roundId || req->firstVer < 0 ||
          (!n && !req->selectionId))
        TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
      TAOS_CHECK_EXIT(tEncodeU64(&encoder, req->roundId));
      TAOS_CHECK_EXIT(tEncodeI64(&encoder, req->firstVer));
      TAOS_CHECK_EXIT(tEncodeI64(&encoder, req->throughTs));
      TAOS_CHECK_EXIT(tEncodeI32(&encoder, n));
      for (int32_t i = 0; i < n; ++i) {
        const int64_t* uid = taosArrayGet(req->uids, i);
        if (!*uid || (i && *uid <= uid[-1])) TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
        TAOS_CHECK_EXIT(tEncodeI64(&encoder, *uid));
      }
      if (req->selectionId) {
        TAOS_CHECK_EXIT(tEncodeU8(&encoder, req->hasFromTs));
        TAOS_CHECK_EXIT(tEncodeU64(&encoder, req->selectionId));
      }
      if (req->hasFromTs) TAOS_CHECK_EXIT(tEncodeI64(&encoder, req->fromTs));
      break;
    }
    case STRIGGER_PULL_TIME_ALIGN_WAL_CHECK: {
      const SSTriggerTimeAlignWalCheckRequest* request = (const SSTriggerTimeAlignWalCheckRequest*)pReq;
      if (!request->metaRequest || !pReq->timeAlignWalRound || !pReq->timeAlignWalRequest)
        TAOS_CHECK_EXIT(TSDB_CODE_INVALID_PARA);
      TAOS_CHECK_EXIT(tEncodeU64(&encoder, pReq->timeAlignWalRound));
      TAOS_CHECK_EXIT(tEncodeU64(&encoder, pReq->timeAlignWalRequest));
      TAOS_CHECK_EXIT(tEncodeU64(&encoder, request->metaRequest));
      TAOS_CHECK_EXIT(encodeWalProbes(&encoder, request->cells));
      break;
    }
    case STRIGGER_PULL_WAL_META_NEW: {
      SSTriggerWalMetaNewRequest* pRequest = (SSTriggerWalMetaNewRequest*)pReq;
      TAOS_CHECK_EXIT(tEncodeI64(&encoder, pRequest->lastVer));
      TAOS_CHECK_EXIT(tEncodeI64(&encoder, pRequest->ctime));
      if (pRequest->withGroupColVals || pReq->timeAlignWalRound || pRequest->requireAllVersions) {
        TAOS_CHECK_EXIT(tEncodeBool(&encoder, pRequest->withGroupColVals));
        TAOS_CHECK_EXIT(tEncodeU64(&encoder, pRequest->requestId));
      }
      break;
    }
    case STRIGGER_PULL_WAL_DATA_NEW:
    case STRIGGER_PULL_WAL_CALC_DATA_NEW: {
      SSTriggerWalDataNewRequest* pRequest = (SSTriggerWalDataNewRequest*)pReq;
      int32_t                     nVersion = taosArrayGetSize(pRequest->versions);
      TAOS_CHECK_EXIT(tEncodeI32(&encoder, nVersion));
      for (int32_t i = 0; i < nVersion; i++) {
        int64_t ver = *(int64_t*)TARRAY_GET_ELEM(pRequest->versions, i);
        TAOS_CHECK_EXIT(tEncodeI64(&encoder, ver));
      }
      int32_t nRanges = tSimpleHashGetSize(pRequest->ranges);
      TAOS_CHECK_EXIT(tEncodeI32(&encoder, nRanges));
      int32_t iter = 0;
      void*   px = tSimpleHashIterate(pRequest->ranges, NULL, &iter);
      while (nRanges > 0 && px != NULL) {
        uint64_t* gid = tSimpleHashGetKey(px, NULL);
        TAOS_CHECK_EXIT(tEncodeU64(&encoder, *gid));
        int64_t* key = (int64_t*)px;
        TAOS_CHECK_EXIT(tEncodeI64(&encoder, key[0]));
        TAOS_CHECK_EXIT(tEncodeI64(&encoder, key[1]));

        px = tSimpleHashIterate(pRequest->ranges, px, &iter);
      }
      break;
    }
    case STRIGGER_PULL_WAL_META_DATA_NEW: {
      SSTriggerWalMetaDataNewRequest* pRequest = (SSTriggerWalMetaDataNewRequest*)pReq;
      TAOS_CHECK_EXIT(tEncodeI64(&encoder, pRequest->lastVer));
      TAOS_CHECK_EXIT(tEncodeI64(&encoder, pRequest->endVer));
      if (pRequest->withGroupColVals || pReq->timeAlignWalRound || pRequest->requireAllVersions) {
        TAOS_CHECK_EXIT(tEncodeBool(&encoder, pRequest->withGroupColVals));
        TAOS_CHECK_EXIT(tEncodeU64(&encoder, pRequest->requestId));
      }
      break;
    }
    case STRIGGER_PULL_GROUP_COL_VALUE_BATCH: {
      const SArray* gids = ((const SSTriggerGroupColValueRequest*)pReq)->gids;
      size_t        count = taosArrayGetSize(gids);
      if (!count || count > STREAM_CREATE_TABLE_BATCH_SIZE || gids->elemSize != sizeof(int64_t)) {
        TAOS_CHECK_EXIT(TSDB_CODE_INVALID_PARA);
      }
      TAOS_CHECK_EXIT(tEncodeI32(&encoder, (int32_t)count));
      for (size_t i = 0; i < count; ++i) {
        TAOS_CHECK_EXIT(tEncodeI64(&encoder, *(int64_t*)taosArrayGet(gids, i)));
      }
      break;
    }
    case STRIGGER_PULL_GROUP_COL_VALUE: {
      SSTriggerGroupColValueRequest* pRequest = (SSTriggerGroupColValueRequest*)pReq;
      TAOS_CHECK_EXIT(tEncodeI64(&encoder, pRequest->gid));
      break;
    }
    case STRIGGER_PULL_VTABLE_INFO: {
      SSTriggerVirTableInfoRequest* pRequest = (SSTriggerVirTableInfoRequest*)pReq;
      TAOS_CHECK_EXIT(encodePlainArray(&encoder, pRequest->cids));
      TAOS_CHECK_EXIT(encodePlainArray(&encoder, pRequest->uids));
      TAOS_CHECK_EXIT(tEncodeBool(&encoder, pRequest->fetchAllTable));
      TAOS_CHECK_EXIT(tEncodeI64(&encoder, pRequest->ver));
      break;
    }
    case STRIGGER_PULL_VTABLE_PSEUDO_COL: {
      SSTriggerVirTablePseudoColRequest* pRequest = (SSTriggerVirTablePseudoColRequest*)pReq;
      TAOS_CHECK_EXIT(tEncodeI64(&encoder, pRequest->uid));
      TAOS_CHECK_EXIT(encodePlainArray(&encoder, pRequest->cids));
      TAOS_CHECK_EXIT(tEncodeI64(&encoder, pRequest->ver));
      break;
    }
    case STRIGGER_PULL_OTABLE_INFO: {
      SSTriggerOrigTableInfoRequest* pRequest = (SSTriggerOrigTableInfoRequest*)pReq;
      int32_t size = taosArrayGetSize(pRequest->cols);
      TAOS_CHECK_EXIT(tEncodeI32(&encoder, size));
      for (int32_t i = 0; i < size; ++i) {
        OTableInfo* oInfo = taosArrayGet(pRequest->cols, i);
        if (oInfo == NULL) {
          uError("col id is NULL at index %d", i);
          code = TSDB_CODE_INVALID_PARA;
          goto _exit;
        }
        TAOS_CHECK_EXIT(tEncodeCStr(&encoder, oInfo->refTableName));
        TAOS_CHECK_EXIT(tEncodeCStr(&encoder, oInfo->refColName));
      }
      TAOS_CHECK_EXIT(tEncodeI64(&encoder, pRequest->ver));
      break;
    }
    case STRIGGER_PULL_LAST_TS_EXT:
    case STRIGGER_PULL_META_EXT:
    case STRIGGER_PULL_DATA_EXT:
    case STRIGGER_PULL_META_DATA_EXT:
    case STRIGGER_PULL_CALC_DATA_EXT:
    case STRIGGER_PULL_GROUP_COL_VALUE_EXT: {
      SSTriggerExtPullReq* pExtReq = (SSTriggerExtPullReq*)pReq;
      TAOS_CHECK_EXIT(tEncodeI64(&encoder, pExtReq->gid));
      TAOS_CHECK_EXIT(tEncodeI64(&encoder, pExtReq->deploymentGeneration));
      /* encode pUidMaxTs: count + (uid, maxTs) pairs */
      int32_t nMaxTs = (pExtReq->pUidMaxTs != NULL) ? tSimpleHashGetSize(pExtReq->pUidMaxTs) : 0;
      TAOS_CHECK_EXIT(tEncodeI32(&encoder, nMaxTs));
      if (nMaxTs > 0) {
        int32_t iter = 0;
        void*   px = tSimpleHashIterate(pExtReq->pUidMaxTs, NULL, &iter);
        while (px != NULL) {
          int64_t* uid   = tSimpleHashGetKey(px, NULL);
          int64_t  maxTs = *(int64_t*)px;
          TAOS_CHECK_EXIT(tEncodeI64(&encoder, *uid));
          TAOS_CHECK_EXIT(tEncodeI64(&encoder, maxTs));
          px = tSimpleHashIterate(pExtReq->pUidMaxTs, px, &iter);
        }
      }
      /* encode pUidWindow: count + (uid, skey, ekey) triples */
      int32_t nWin = (pExtReq->pUidWindow != NULL) ? tSimpleHashGetSize(pExtReq->pUidWindow) : 0;
      TAOS_CHECK_EXIT(tEncodeI32(&encoder, nWin));
      if (nWin > 0) {
        int32_t iter = 0;
        void*   px = tSimpleHashIterate(pExtReq->pUidWindow, NULL, &iter);
        while (px != NULL) {
          int64_t*       uid = tSimpleHashGetKey(px, NULL);
          SExtUidWindow* win = (SExtUidWindow*)px;
          TAOS_CHECK_EXIT(tEncodeI64(&encoder, *uid));
          TAOS_CHECK_EXIT(tEncodeI64(&encoder, win->skey));
          TAOS_CHECK_EXIT(tEncodeI64(&encoder, win->ekey));
          px = tSimpleHashIterate(pExtReq->pUidWindow, px, &iter);
        }
      }
      TAOS_CHECK_EXIT(tEncodeBool(&encoder, pExtReq->withGroupColVals));
      break;
    }
    default: {
      uError("unknown pull type %d", pReq->type);
      code = TSDB_CODE_INVALID_PARA;
      break;
    }
  }

  if (pReq->type == STRIGGER_PULL_WAL_META_NEW || pReq->type == STRIGGER_PULL_WAL_META_DATA_NEW ||
      pReq->type == STRIGGER_PULL_WAL_DATA_NEW || pReq->type == STRIGGER_PULL_WAL_CALC_DATA_NEW) {
    bool requireAllVersions = false;
    int64_t historyVersion = 0;
    const SArray* historyGroups = NULL;
    const SSTriggerWalDataNewRequest* data = NULL;
    if (pReq->type == STRIGGER_PULL_WAL_META_NEW) {
      requireAllVersions = ((const SSTriggerWalMetaNewRequest*)pReq)->requireAllVersions;
      historyVersion = ((const SSTriggerWalMetaNewRequest*)pReq)->historyVersion;
      historyGroups = ((const SSTriggerWalMetaNewRequest*)pReq)->historyGroups;
    } else if (pReq->type == STRIGGER_PULL_WAL_META_DATA_NEW) {
      requireAllVersions = ((const SSTriggerWalMetaDataNewRequest*)pReq)->requireAllVersions;
      historyVersion = ((const SSTriggerWalMetaDataNewRequest*)pReq)->historyVersion;
      historyGroups = ((const SSTriggerWalMetaDataNewRequest*)pReq)->historyGroups;
    } else {
      data = (const SSTriggerWalDataNewRequest*)pReq;
      requireAllVersions = data->requireAllVersions;
    }
    int32_t historyCount = taosArrayGetSize(historyGroups);
    if (historyVersion < 0 || (historyVersion == 0 && historyCount > 0) ||
        (historyVersion > 0 && (!requireAllVersions || pReq->timeAlignWalRound))) {
      TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
    }
    if (pReq->timeAlignWalRound && !pReq->timeAlignWalRequest) TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
    if (pReq->timeAlignWalRound || requireAllVersions) {
      // Preserve the existing alignment tail; zero IDs introduce a replay-only extension.
      TAOS_CHECK_EXIT(tEncodeU64(&encoder, pReq->timeAlignWalRound));
      TAOS_CHECK_EXIT(tEncodeU64(&encoder, pReq->timeAlignWalRound ? pReq->timeAlignWalRequest : 0));
      if (requireAllVersions) TAOS_CHECK_EXIT(tEncodeBool(&encoder, requireAllVersions));
      if (historyVersion > 0) {
        TAOS_CHECK_EXIT(tEncodeI64(&encoder, historyVersion));
        TAOS_CHECK_EXIT(tEncodeI32(&encoder, historyCount));
        for (int32_t index = 0; index < historyCount; ++index) {
          TAOS_CHECK_EXIT(tEncodeI64(&encoder, *(const int64_t*)taosArrayGet(historyGroups, index)));
        }
      }
    }
  }
  tEndEncode(&encoder);
  if (pReq->type != STRIGGER_PULL_TIME_ALIGN_BOUND) {
    uint8_t flags = STREAM_PULL_FLAG_TASK_NOT_READY;
    if (pReq->type == STRIGGER_PULL_TSDB_META || pReq->type == STRIGGER_PULL_TSDB_META_NEXT) {
      const SSTriggerTsdbMetaRequest* meta = (const SSTriggerTsdbMetaRequest*)pReq;
      if (meta->withWindowPresence) flags |= STREAM_PULL_FLAG_WINDOW_PRESENCE;
      if (meta->batchPresencePages) flags |= STREAM_PULL_FLAG_BATCH_PRESENCE_PAGES;
    }
    if (pReq->type == STRIGGER_PULL_FIRST_TS && ((const SSTriggerFirstTsRequest*)pReq)->withRecalcBounds) {
      flags |= STREAM_PULL_FLAG_RECALC_BOUNDS;
    }
    bool encodeRestartReplay = false;
    if (pReq->type == STRIGGER_PULL_WAL_META_NEW) {
      const SSTriggerWalMetaNewRequest* meta = (const SSTriggerWalMetaNewRequest*)pReq;
      encodeRestartReplay = meta->restartReplayLookup || meta->restartReplayEndVer > 0;
    } else if (pReq->type == STRIGGER_PULL_WAL_META_DATA_NEW) {
      const SSTriggerWalMetaDataNewRequest* meta = (const SSTriggerWalMetaDataNewRequest*)pReq;
      encodeRestartReplay = meta->restartReplayLookup || meta->restartReplayEndVer > 0;
    }
    if (encodeRestartReplay) {
      const int64_t endVer =
          pReq->type == STRIGGER_PULL_WAL_META_NEW
              ? ((const SSTriggerWalMetaNewRequest*)pReq)->restartReplayEndVer
              : ((const SSTriggerWalMetaDataNewRequest*)pReq)->restartReplayEndVer;
      if (endVer <= 0) TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
      flags |= STREAM_PULL_FLAG_RESTART_REPLAY;
    }
    TAOS_CHECK_EXIT(tEncodeU8(&encoder, flags));
    if (flags & STREAM_PULL_FLAG_RECALC_BOUNDS) {
      const SSTriggerFirstTsRequest* first = (const SSTriggerFirstTsRequest*)pReq;
      TAOS_CHECK_EXIT(tEncodeI64(&encoder, first->recalcBounds.skey));
      TAOS_CHECK_EXIT(tEncodeI64(&encoder, first->recalcBounds.ekey));
      int32_t count = taosArrayGetSize(first->recalcEnds);
      TAOS_CHECK_EXIT(tEncodeI32(&encoder, count));
      for (int32_t index = 0; index < count; ++index) {
        const TSKEY* end = taosArrayGet(first->recalcEnds, index);
        TAOS_CHECK_EXIT(tEncodeI64(&encoder, *end));
      }
    }
    if (flags & STREAM_PULL_FLAG_RESTART_REPLAY) {
      const int64_t cutoffUs =
          pReq->type == STRIGGER_PULL_WAL_META_NEW
              ? ((const SSTriggerWalMetaNewRequest*)pReq)->restartReplayCutoffUs
              : ((const SSTriggerWalMetaDataNewRequest*)pReq)->restartReplayCutoffUs;
      const int64_t endVer =
          pReq->type == STRIGGER_PULL_WAL_META_NEW
              ? ((const SSTriggerWalMetaNewRequest*)pReq)->restartReplayEndVer
              : ((const SSTriggerWalMetaDataNewRequest*)pReq)->restartReplayEndVer;
      const bool lookup =
          pReq->type == STRIGGER_PULL_WAL_META_NEW
              ? ((const SSTriggerWalMetaNewRequest*)pReq)->restartReplayLookup
              : ((const SSTriggerWalMetaDataNewRequest*)pReq)->restartReplayLookup;
      TAOS_CHECK_EXIT(tEncodeI64(&encoder, cutoffUs));
      TAOS_CHECK_EXIT(tEncodeI64(&encoder, endVer));
      TAOS_CHECK_EXIT(tEncodeBool(&encoder, lookup));
    }
  }

_exit:
  if (code != TSDB_CODE_SUCCESS) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

static void destroyHash(void* data){
  if (data){
    SSHashObj* tmp = *(SSHashObj**)data;
    tSimpleHashCleanup(tmp);
  }
}

static int32_t decodeSetTableMapInfo(SDecoder* decoder, SSHashObj** ppInfo) {
  int32_t  code = TSDB_CODE_SUCCESS;
  int32_t  lino = 0;
  int32_t size = 0;
  TAOS_CHECK_EXIT(tDecodeI32(decoder, &size));
  *ppInfo = tSimpleHashInit(size, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY));
  if (*ppInfo == NULL) {
    TAOS_CHECK_EXIT(terrno);
  }
  tSimpleHashSetFreeFp(*ppInfo, destroyHash);
  
  for (int32_t i = 0; i < size; ++i) {
    int64_t id[2] = {0};
    TAOS_CHECK_EXIT(tDecodeI64(decoder, id));
    TAOS_CHECK_EXIT(tDecodeI64(decoder, id+1));
    int32_t len = 0;
    TAOS_CHECK_EXIT(tDecodeI32(decoder, &len));
    SSHashObj* tmp = tSimpleHashInit(len, taosGetDefaultHashFunction(TSDB_DATA_TYPE_SMALLINT));
    if (tmp == NULL) {
      TAOS_CHECK_EXIT(terrno);
    }
    TAOS_CHECK_EXIT(tSimpleHashPut(*ppInfo, id, sizeof(id), &tmp, POINTER_BYTES));

    for (int32_t j = 0; j < len; ++j) {
      int16_t slotId = 0;
      int16_t cid = 0;
      TAOS_CHECK_EXIT(tDecodeI16(decoder, &slotId));
      TAOS_CHECK_EXIT(tDecodeI16(decoder, &cid));
      TAOS_CHECK_EXIT(tSimpleHashPut(tmp, &slotId, sizeof(slotId), &cid, sizeof(cid)));
    }
  }
_exit:
  if (code != TSDB_CODE_SUCCESS) {
    tSimpleHashCleanup(*ppInfo);
    *ppInfo = NULL;
  }
  return code;
}

int32_t tDeserializeSTriggerPullRequest(void* buf, int32_t bufLen, SSTriggerPullRequestUnion* pReq) {
  SDecoder decoder = {0};
  int32_t  code = TSDB_CODE_SUCCESS;
  int32_t  lino = 0;
  int32_t               type = 0;
  SSTriggerPullRequest* pBase = &(pReq->base);
  pBase->progressStepId = 0;
  pBase->progressRequestToken = 0;
  pBase->retryCount = 0;
  pBase->timeAlignWalRound = 0;
  pBase->timeAlignWalRequest = 0;
  pBase->supportsTaskNotReady = false;

  tDecoderInit(&decoder, buf, bufLen);
  TAOS_CHECK_EXIT(tStartDecode(&decoder));

  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &type));
  pBase->type = type;
  if (type == STRIGGER_PULL_FIRST_TS) {
    pReq->firstTsReq.uids = NULL;
    pReq->firstTsReq.withRecalcBounds = false;
    pReq->firstTsReq.recalcEnds = NULL;
  }
  if (type == STRIGGER_PULL_TSDB_META || type == STRIGGER_PULL_TSDB_META_NEXT) {
    pReq->tsdbMetaReq.uids = NULL;
    pReq->tsdbMetaReq.withWindowPresence = false;
  }
  if (type == STRIGGER_PULL_WAL_META_NEW) {
    pReq->walMetaNewReq.historyVersion = 0;
    pReq->walMetaNewReq.historyGroups = NULL;
    pReq->walMetaNewReq.restartReplayCutoffUs = 0;
    pReq->walMetaNewReq.restartReplayEndVer = 0;
    pReq->walMetaNewReq.restartReplayLookup = false;
  }
  if (type == STRIGGER_PULL_WAL_META_DATA_NEW) {
    pReq->walMetaDataNewReq.historyVersion = 0;
    pReq->walMetaDataNewReq.historyGroups = NULL;
    pReq->walMetaDataNewReq.restartReplayCutoffUs = 0;
    pReq->walMetaDataNewReq.restartReplayEndVer = 0;
    pReq->walMetaDataNewReq.restartReplayLookup = false;
  }
  if (type == STRIGGER_PULL_TIME_ALIGN_WAL_CHECK) pReq->walCheckReq.cells = NULL;
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pBase->streamId));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pBase->readerTaskId));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pBase->sessionId));

  switch (type) {
    case STRIGGER_PULL_SET_TABLE: {
      SSTriggerSetTableRequest* pRequest = &(pReq->setTableReq);
      pRequest->timeAlignPrecision = 0;
      pRequest->physicalWalKeys = false;
      pRequest->physicalWalCells = false;
      pRequest->physicalWidths[0] = pRequest->physicalWidths[1] = NULL;
      pRequest->physicalAliases[0] = pRequest->physicalAliases[1] = NULL;
      TAOS_CHECK_EXIT(decodeSetTableMapInfo(&decoder, &pRequest->uidInfoTrigger));
      TAOS_CHECK_EXIT(decodeSetTableMapInfo(&decoder, &pRequest->uidInfoCalc));
      if (!tDecodeIsEnd(&decoder)) {
        TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pRequest->timeAlignPrecision));
        if (pRequest->timeAlignPrecision < 1 || pRequest->timeAlignPrecision > TSDB_TIME_PRECISION_NANO + 1)
          TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
        for (int i = 0; i < 2; ++i) {
          int16_t n = 0;
          TAOS_CHECK_EXIT(tDecodeI16(&decoder, &n));
          if (n < 0 || (size_t)n * sizeof(int16_t) > TD_CODER_REMAIN_CAPACITY(&decoder))
            TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
          if (!n) continue;
          pRequest->physicalAliases[i] = taosArrayInit_s(sizeof(int16_t), n);
          TSDB_CHECK_NULL(pRequest->physicalAliases[i], code, lino, _exit, terrno);
          for (int j = 0; j < n; ++j) {
            int16_t* slot = taosArrayGet(pRequest->physicalAliases[i], j);
            TAOS_CHECK_EXIT(tDecodeI16(&decoder, slot));
            if (*slot < 0) TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
          }
        }
        if (!tDecodeIsEnd(&decoder)) {
          for (int i = 0; i < 2; ++i) {
            int16_t n;
            TAOS_CHECK_EXIT(tDecodeI16(&decoder, &n));
            if (n < 0 || n > TD_CODER_REMAIN_CAPACITY(&decoder) / 6) TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
            if (!n) continue;
            pRequest->physicalWidths[i] = taosArrayInit_s(sizeof(SStreamWalSlotWidth), n);
            TSDB_CHECK_NULL(pRequest->physicalWidths[i], code, lino, _exit, terrno);
            for (int j = 0; j < n; ++j) {
              SStreamWalSlotWidth* width = taosArrayGet(pRequest->physicalWidths[i], j);
              TAOS_CHECK_EXIT(tDecodeI16(&decoder, &width->slot));
              TAOS_CHECK_EXIT(tDecodeI32(&decoder, &width->bytes));
              if (width->slot < 0 || width->bytes <= 0) TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
            }
          }
        }
        if (!tDecodeIsEnd(&decoder)) {
          uint8_t keys = 0;
          TAOS_CHECK_EXIT(tDecodeU8(&decoder, &keys));
          if ((keys != 1 && keys != 2) || !tDecodeIsEnd(&decoder)) TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
          pRequest->physicalWalCells = keys == 2;
          pRequest->physicalWalKeys = true;
        }
      }
      break;
    }
    case STRIGGER_PULL_LAST_TS: {
      break;
    }
    case STRIGGER_PULL_FIRST_TS: {
      SSTriggerFirstTsRequest* pRequest = &(pReq->firstTsReq);
      TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pRequest->gid));
      TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pRequest->startTime));
      TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pRequest->ver));
      pRequest->roundId = 0;
      if (!tDecodeIsEnd(&decoder)) TAOS_CHECK_EXIT(tDecodeU64(&decoder, &pRequest->roundId));
      if (!tDecodeIsEnd(&decoder)) {
        int32_t count = 0;
        TAOS_CHECK_EXIT(tDecodeI32(&decoder, &count));
        if (count < 0 || count > (decoder.size - decoder.pos) / sizeof(int64_t)) {
          TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
        }
        pRequest->uids = taosArrayInit(count, sizeof(int64_t));
        if (pRequest->uids == NULL) TAOS_CHECK_EXIT(terrno);
        for (int32_t index = 0; index < count; ++index) {
          int64_t uid = 0;
          TAOS_CHECK_EXIT(tDecodeI64(&decoder, &uid));
          if (taosArrayPush(pRequest->uids, &uid) == NULL) TAOS_CHECK_EXIT(terrno);
        }
      }
      break;
    }
    case STRIGGER_PULL_TSDB_META: {
      SSTriggerTsdbMetaRequest* pRequest = &(pReq->tsdbMetaReq);
      TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pRequest->startTime));
      TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pRequest->endTime));
      TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pRequest->gid));
      TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pRequest->order));
      TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pRequest->ver));
    }
    /* fall through */
    case STRIGGER_PULL_TSDB_META_NEXT: {
      SSTriggerTsdbMetaRequest* meta = &pReq->tsdbMetaReq;
      meta->roundId = meta->requestId = 0;
      meta->uids = NULL;
      if (!tDecodeIsEnd(&decoder)) {
        TAOS_CHECK_EXIT(tDecodeU64(&decoder, &meta->roundId));
        TAOS_CHECK_EXIT(tDecodeU64(&decoder, &meta->requestId));
        if ((meta->roundId == 0) != (meta->requestId == 0)) TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
        if (!tDecodeIsEnd(&decoder)) {
          int32_t count = 0;
          TAOS_CHECK_EXIT(tDecodeI32(&decoder, &count));
          if (count < 0 || count > (decoder.size - decoder.pos) / sizeof(int64_t)) {
            TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
          }
          meta->uids = taosArrayInit(count, sizeof(int64_t));
          if (meta->uids == NULL) TAOS_CHECK_EXIT(terrno);
          for (int32_t index = 0; index < count; ++index) {
            int64_t uid = 0;
            TAOS_CHECK_EXIT(tDecodeI64(&decoder, &uid));
            if (taosArrayPush(meta->uids, &uid) == NULL) TAOS_CHECK_EXIT(terrno);
          }
        }
        if ((!meta->roundId && meta->uids == NULL) || !tDecodeIsEnd(&decoder)) {
          TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
        }
      }
      break;
    }
    case STRIGGER_PULL_TSDB_TS_DATA: {
      SSTriggerTsdbTsDataRequest* pRequest = &(pReq->tsdbTsDataReq);
      TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pRequest->suid));
      TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pRequest->uid));
      TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pRequest->skey));
      TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pRequest->ekey));
      TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pRequest->ver));
      pRequest->historyTagVersion = 0;
      if (!tDecodeIsEnd(&decoder)) {
        TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pRequest->historyTagVersion));
        if (pRequest->historyTagVersion <= 0 || pRequest->historyTagVersion != pRequest->ver ||
            !tDecodeIsEnd(&decoder)) TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
      }
      break;
    }
    case STRIGGER_PULL_TSDB_TRIGGER_DATA:
    case STRIGGER_PULL_TSDB_TRIGGER_DATA_NEXT: {
      SSTriggerTsdbTriggerDataRequest* pRequest = &pReq->tsdbTriggerDataReq;
      if (type == STRIGGER_PULL_TSDB_TRIGGER_DATA) {
        TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pRequest->startTime));
        TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pRequest->gid));
        TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pRequest->order));
        TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pRequest->ver));
      }
      pRequest->historyTagVersion = 0;
      if (!tDecodeIsEnd(&decoder)) {
        TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pRequest->historyTagVersion));
        if (pRequest->historyTagVersion <= 0 ||
            (type == STRIGGER_PULL_TSDB_TRIGGER_DATA && pRequest->historyTagVersion != pRequest->ver) ||
            !tDecodeIsEnd(&decoder)) TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
      }
      break;
    }
    case STRIGGER_PULL_TSDB_CALC_DATA: {
      SSTriggerTsdbCalcDataRequest* pRequest = &(pReq->tsdbCalcDataReq);
      TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pRequest->gid));
      TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pRequest->skey));
      TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pRequest->ekey));
      TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pRequest->ver));
      pRequest->historyTagVersion = 0;
      if (!tDecodeIsEnd(&decoder)) {
        TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pRequest->historyTagVersion));
        if (pRequest->historyTagVersion <= 0 || pRequest->historyTagVersion != pRequest->ver ||
            !tDecodeIsEnd(&decoder)) TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
      }
      break;
    }
    case STRIGGER_PULL_TSDB_CALC_DATA_NEXT: {
      SSTriggerTsdbCalcDataRequest* pRequest = &pReq->tsdbCalcDataReq;
      pRequest->historyTagVersion = 0;
      if (!tDecodeIsEnd(&decoder)) {
        TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pRequest->historyTagVersion));
        if (pRequest->historyTagVersion <= 0 || !tDecodeIsEnd(&decoder)) TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
      }
      break;
    }
    case STRIGGER_PULL_TIME_ALIGN_BOUND:
    case STRIGGER_PULL_TIME_ALIGN_VALIDATE:
    case STRIGGER_PULL_TIME_ALIGN_RELEASE: {
      SSTriggerTimeAlignRoundRequest* request = &pReq->timeAlignRoundReq;
      request->resumeWal = false;
      TAOS_CHECK_EXIT(tDecodeU64(&decoder, &request->roundId));
      if (!request->roundId) TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
      if (request->base.type != STRIGGER_PULL_TIME_ALIGN_BOUND) break;
      TAOS_CHECK_EXIT(tDecodeI64(&decoder, &request->window.skey));
      TAOS_CHECK_EXIT(tDecodeI64(&decoder, &request->window.ekey));
      if (request->window.skey > request->window.ekey) TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
      if (!tDecodeIsEnd(&decoder)) {
        uint8_t resume = 0;
        TAOS_CHECK_EXIT(tDecodeU8(&decoder, &resume));
        if (resume != 1 || !tDecodeIsEnd(&decoder) || request->base.sessionId != STREAM_TRIGGER_REALTIME_SESSIONID)
          TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
        request->resumeWal = true;
      }
      break;
    }
    case STRIGGER_PULL_TIME_ALIGN_DATA_NEXT:
    case STRIGGER_PULL_TIME_ALIGN_DATA_CLOSE:
    case STRIGGER_PULL_TIME_ALIGN_DATA: {
      SSTriggerTimeAlignDataRequest* pRequest = &(pReq->timeAlignDataReq);
      TAOS_CHECK_EXIT(tDecodeU64(&decoder, &pRequest->roundId));
      TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pRequest->roundSessionId));
      TAOS_CHECK_EXIT(tDecodeU64(&decoder, &pRequest->scanId));
      TAOS_CHECK_EXIT(tDecodeU64(&decoder, &pRequest->batchId));
      if (pRequest->base.type != STRIGGER_PULL_TIME_ALIGN_DATA) break;
      TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pRequest->suid));
      TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pRequest->uid));
      TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pRequest->skey));
      TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pRequest->ekey));
      TAOS_CHECK_EXIT(decodePlainArray(&decoder, &pRequest->cids, sizeof(col_id_t)));
      TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pRequest->order));
      TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pRequest->ver));
      break;
    }
    case STRIGGER_PULL_TSDB_DATA: {
      SSTriggerTsdbDataRequest* pRequest = &(pReq->tsdbDataReq);
      TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pRequest->suid));
      TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pRequest->uid));
      TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pRequest->skey));
      TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pRequest->ekey));
      TAOS_CHECK_EXIT(decodePlainArray(&decoder, &pRequest->cids, sizeof(col_id_t)));
      TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pRequest->order));
      TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pRequest->ver));
      break;
    }
    case STRIGGER_PULL_TSDB_DATA_NEXT: {
      break;
    }
    case STRIGGER_PULL_TIME_ALIGN_WAL_RANGE: {
      SSTriggerTimeAlignWalRangeRequest* req = &pReq->walRangeReq;
      req->uids = NULL;
      int32_t n = 0;
      TAOS_CHECK_EXIT(tDecodeU64(&decoder, &req->roundId));
      TAOS_CHECK_EXIT(tDecodeI64(&decoder, &req->firstVer));
      TAOS_CHECK_EXIT(tDecodeI64(&decoder, &req->throughTs));
      TAOS_CHECK_EXIT(tDecodeI32(&decoder, &n));
      uint64_t uidBytes = (uint64_t)n * sizeof(int64_t);
      uint64_t remaining = TD_CODER_REMAIN_CAPACITY(&decoder);
      if (pBase->sessionId != STREAM_TRIGGER_HISTORY_SESSIONID || !req->roundId || req->firstVer < 0 || n < 0 ||
          remaining < uidBytes)
        TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
      uint64_t tail = remaining - uidBytes;
      bool     registered = tail == 1 + sizeof(uint64_t) || tail == 1 + 2 * sizeof(uint64_t);
      if (!registered && (!n || (tail && tail != sizeof(int64_t)))) TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
      if (n) {
        req->uids = taosArrayInit_s(sizeof(int64_t), n);
        TSDB_CHECK_NULL(req->uids, code, lino, _exit, terrno);
      }
      for (int32_t i = 0; i < n; ++i) {
        int64_t* uid = taosArrayGet(req->uids, i);
        TAOS_CHECK_EXIT(tDecodeI64(&decoder, uid));
        if (!*uid || (i && *uid <= uid[-1])) TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
      }
      req->selectionId = 0;
      req->hasFromTs = tail != 0;
      if (registered) {
        uint8_t hasFrom = 0;
        TAOS_CHECK_EXIT(tDecodeU8(&decoder, &hasFrom));
        TAOS_CHECK_EXIT(tDecodeU64(&decoder, &req->selectionId));
        if (!req->selectionId || hasFrom > 1 || (bool)hasFrom != !tDecodeIsEnd(&decoder))
          TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
        req->hasFromTs = hasFrom;
      }
      req->fromTs = INT64_MIN;
      if (req->hasFromTs) TAOS_CHECK_EXIT(tDecodeI64(&decoder, &req->fromTs));
      break;
    }
    case STRIGGER_PULL_TIME_ALIGN_WAL_CHECK: {
      TAOS_CHECK_EXIT(tDecodeU64(&decoder, &pBase->timeAlignWalRound));
      TAOS_CHECK_EXIT(tDecodeU64(&decoder, &pBase->timeAlignWalRequest));
      TAOS_CHECK_EXIT(tDecodeU64(&decoder, &pReq->walCheckReq.metaRequest));
      if (!pReq->walCheckReq.metaRequest || !pBase->timeAlignWalRound || !pBase->timeAlignWalRequest)
        TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
      TAOS_CHECK_EXIT(decodeWalProbes(&decoder, &pReq->walCheckReq.cells));
      if (!tDecodeIsEnd(&decoder)) TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
      break;
    }
    case STRIGGER_PULL_WAL_META_NEW: {
      SSTriggerWalMetaNewRequest* pRequest = &(pReq->walMetaNewReq);
      TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pRequest->lastVer));
      TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pRequest->ctime));
      pRequest->withGroupColVals = false;
      pRequest->requestId = 0;
      if (!tDecodeIsEnd(&decoder)) {
        TAOS_CHECK_EXIT(tDecodeBool(&decoder, &pRequest->withGroupColVals));
      }
      if (!tDecodeIsEnd(&decoder)) {
        TAOS_CHECK_EXIT(tDecodeU64(&decoder, &pRequest->requestId));
      }
      pRequest->requireAllVersions = false;
      break;
    }
    case STRIGGER_PULL_WAL_DATA_NEW:
    case STRIGGER_PULL_WAL_CALC_DATA_NEW: {
      SSTriggerWalDataNewRequest* pRequest = &(pReq->walDataNewReq);
      int32_t                     nVersion = 0;
      TAOS_CHECK_EXIT(tDecodeI32(&decoder, &nVersion));
      if (nVersion < 0 || (uint32_t)nVersion > TD_CODER_REMAIN_CAPACITY(&decoder) / sizeof(int64_t)) {
        TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
      }
      pRequest->versions = taosArrayInit_s(sizeof(int64_t), nVersion);
      if (pRequest->versions == NULL) {
        TAOS_CHECK_EXIT(terrno);
      }
      for (int32_t i = 0; i < nVersion; i++) {
        int64_t* pVer = TARRAY_GET_ELEM(pRequest->versions, i);
        TAOS_CHECK_EXIT(tDecodeI64(&decoder, pVer));
      }
      int32_t nRanges = 0;
      TAOS_CHECK_EXIT(tDecodeI32(&decoder, &nRanges));
      pRequest->ranges = tSimpleHashInit(nRanges, taosGetDefaultHashFunction(TSDB_DATA_TYPE_UBIGINT));
      if (pRequest->ranges == NULL) {
        TAOS_CHECK_EXIT(terrno);
      }
      for (int32_t i = 0; i < nRanges; i++) {
        uint64_t gid = 0;
        int64_t pRange[2] = {0};
        TAOS_CHECK_EXIT(tDecodeU64(&decoder, &gid));
        TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pRange[0]));
        TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pRange[1]));
        TAOS_CHECK_EXIT(tSimpleHashPut(pRequest->ranges, &gid, sizeof(gid), pRange, sizeof(pRange)));
      }
      pRequest->requireAllVersions = false;
      break;
    }
    case STRIGGER_PULL_WAL_META_DATA_NEW: {
      SSTriggerWalMetaDataNewRequest* pRequest = &(pReq->walMetaDataNewReq);
      TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pRequest->lastVer));
      pRequest->endVer = 0;
      pRequest->withGroupColVals = false;
      pRequest->requestId = 0;
      if (!tDecodeIsEnd(&decoder)) {
        TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pRequest->endVer));
      }
      if (!tDecodeIsEnd(&decoder)) {
        TAOS_CHECK_EXIT(tDecodeBool(&decoder, &pRequest->withGroupColVals));
      }
      if (!tDecodeIsEnd(&decoder)) {
        TAOS_CHECK_EXIT(tDecodeU64(&decoder, &pRequest->requestId));
      }
      pRequest->requireAllVersions = false;
      break;
    }
    case STRIGGER_PULL_GROUP_COL_VALUE_BATCH: {
      int32_t count = 0;
      TAOS_CHECK_EXIT(tDecodeI32(&decoder, &count));
      if (count <= 0 || count > STREAM_CREATE_TABLE_BATCH_SIZE) TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
      SArray* gids = pReq->groupColValueReq.gids = taosArrayInit_s(sizeof(int64_t), count);
      if (!gids) TAOS_CHECK_EXIT(terrno);
      for (int32_t i = 0; i < count; ++i) {
        TAOS_CHECK_EXIT(tDecodeI64(&decoder, taosArrayGet(gids, i)));
      }
      pReq->groupColValueReq.gid = *(int64_t*)taosArrayGet(gids, 0);
      break;
    }
    case STRIGGER_PULL_GROUP_COL_VALUE: {
      SSTriggerGroupColValueRequest* pRequest = &(pReq->groupColValueReq);
      TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pRequest->gid));
      break;
    }
    case STRIGGER_PULL_VTABLE_INFO: {
      SSTriggerVirTableInfoRequest* pRequest = &(pReq->virTableInfoReq);
      TAOS_CHECK_EXIT(decodePlainArray(&decoder, &pRequest->cids, sizeof(col_id_t)));
      TAOS_CHECK_EXIT(decodePlainArray(&decoder, &pRequest->uids, sizeof(int64_t)));
      TAOS_CHECK_EXIT(tDecodeBool(&decoder, &pRequest->fetchAllTable));
      TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pRequest->ver));
      break;
    }
    case STRIGGER_PULL_VTABLE_PSEUDO_COL: {
      SSTriggerVirTablePseudoColRequest* pRequest = &(pReq->virTablePseudoColReq);
      TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pRequest->uid));
      TAOS_CHECK_EXIT(decodePlainArray(&decoder, &pRequest->cids, sizeof(col_id_t)));
      TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pRequest->ver));
      break;
    }
    case STRIGGER_PULL_OTABLE_INFO: {
      SSTriggerOrigTableInfoRequest* pRequest = &(pReq->origTableInfoReq);
      int32_t size = 0;
      TAOS_CHECK_EXIT(tDecodeI32(&decoder, &size));
      pRequest->cols = taosArrayInit(size, sizeof(OTableInfo));
      if (pRequest->cols == NULL) {
        code = terrno;
        uError("failed to allocate memory for cids, size: %d, errno: %d", size, code);
        goto _exit;
      }
      for (int32_t i = 0; i < size; ++i) {
        OTableInfo* oInfo = taosArrayReserve(pRequest->cols, 1);
        if (oInfo == NULL) {
          code = terrno;
          uError("failed to reserve memory for OTableInfo, size: %d, errno: %d", size, code);
          goto _exit;
        }
        TAOS_CHECK_RETURN(tDecodeCStrTo(&decoder, oInfo->refTableName));
        TAOS_CHECK_RETURN(tDecodeCStrTo(&decoder, oInfo->refColName));
      }
      TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pRequest->ver));

      break;
    }
    case STRIGGER_PULL_LAST_TS_EXT:
    case STRIGGER_PULL_META_EXT:
    case STRIGGER_PULL_DATA_EXT:
    case STRIGGER_PULL_META_DATA_EXT:
    case STRIGGER_PULL_CALC_DATA_EXT:
    case STRIGGER_PULL_GROUP_COL_VALUE_EXT: {
      SSTriggerExtPullReq* pExtReq = &(pReq->extPullReq);
      TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pExtReq->gid));
      TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pExtReq->deploymentGeneration));
      /* decode pUidMaxTs */
      int32_t nMaxTs = 0;
      TAOS_CHECK_EXIT(tDecodeI32(&decoder, &nMaxTs));
      if (nMaxTs > 0) {
        pExtReq->pUidMaxTs = tSimpleHashInit(nMaxTs, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT));
        if (pExtReq->pUidMaxTs == NULL) {
          TAOS_CHECK_EXIT(terrno);
        }
        for (int32_t i = 0; i < nMaxTs; i++) {
          int64_t uid = 0, maxTs = 0;
          TAOS_CHECK_EXIT(tDecodeI64(&decoder, &uid));
          TAOS_CHECK_EXIT(tDecodeI64(&decoder, &maxTs));
          TAOS_CHECK_EXIT(tSimpleHashPut(pExtReq->pUidMaxTs, &uid, sizeof(uid), &maxTs, sizeof(maxTs)));
        }
      }
      /* decode pUidWindow */
      int32_t nWin = 0;
      TAOS_CHECK_EXIT(tDecodeI32(&decoder, &nWin));
      if (nWin > 0) {
        pExtReq->pUidWindow = tSimpleHashInit(nWin, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT));
        if (pExtReq->pUidWindow == NULL) {
          TAOS_CHECK_EXIT(terrno);
        }
        for (int32_t i = 0; i < nWin; i++) {
          int64_t uid = 0;
          SExtUidWindow win = {0};
          TAOS_CHECK_EXIT(tDecodeI64(&decoder, &uid));
          TAOS_CHECK_EXIT(tDecodeI64(&decoder, &win.skey));
          TAOS_CHECK_EXIT(tDecodeI64(&decoder, &win.ekey));
          TAOS_CHECK_EXIT(tSimpleHashPut(pExtReq->pUidWindow, &uid, sizeof(uid), &win, sizeof(win)));
        }
      }
      if (!tDecodeIsEnd(&decoder)) {
        TAOS_CHECK_EXIT(tDecodeBool(&decoder, &pExtReq->withGroupColVals));
      }
      break;
    }
    default: {
      uError("unknown pull type %d", type);
      code = TSDB_CODE_INVALID_PARA;
      break;
    }
  }

  if ((type == STRIGGER_PULL_WAL_META_NEW || type == STRIGGER_PULL_WAL_META_DATA_NEW ||
       type == STRIGGER_PULL_WAL_DATA_NEW || type == STRIGGER_PULL_WAL_CALC_DATA_NEW) &&
      !tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeU64(&decoder, &pBase->timeAlignWalRound));
    TAOS_CHECK_EXIT(tDecodeU64(&decoder, &pBase->timeAlignWalRequest));
    if (!!pBase->timeAlignWalRound != !!pBase->timeAlignWalRequest ||
        (!pBase->timeAlignWalRound && tDecodeIsEnd(&decoder)))
      TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
    if (!tDecodeIsEnd(&decoder)) {
      bool requireAllVersions = false;
      TAOS_CHECK_EXIT(tDecodeBool(&decoder, &requireAllVersions));
      if (type == STRIGGER_PULL_WAL_META_NEW) {
        pReq->walMetaNewReq.requireAllVersions = requireAllVersions;
      } else if (type == STRIGGER_PULL_WAL_META_DATA_NEW) {
        pReq->walMetaDataNewReq.requireAllVersions = requireAllVersions;
      } else {
        pReq->walDataNewReq.requireAllVersions = requireAllVersions;
      }
      if ((type == STRIGGER_PULL_WAL_META_NEW || type == STRIGGER_PULL_WAL_META_DATA_NEW) &&
          !tDecodeIsEnd(&decoder)) {
        int64_t* historyVersion = type == STRIGGER_PULL_WAL_META_NEW ? &pReq->walMetaNewReq.historyVersion
                                                                   : &pReq->walMetaDataNewReq.historyVersion;
        SArray** historyGroups = type == STRIGGER_PULL_WAL_META_NEW ? &pReq->walMetaNewReq.historyGroups
                                                                  : &pReq->walMetaDataNewReq.historyGroups;
        int32_t count = 0;
        TAOS_CHECK_EXIT(tDecodeI64(&decoder, historyVersion));
        TAOS_CHECK_EXIT(tDecodeI32(&decoder, &count));
        if (*historyVersion <= 0 || !requireAllVersions || pBase->timeAlignWalRound || count < 0 ||
            (uint32_t)count > TD_CODER_REMAIN_CAPACITY(&decoder) / sizeof(int64_t)) {
          TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
        }
        *historyGroups = taosArrayInit(count, sizeof(int64_t));
        if (*historyGroups == NULL) TAOS_CHECK_EXIT(terrno);
        for (int32_t index = 0; index < count; ++index) {
          int64_t gid = 0;
          TAOS_CHECK_EXIT(tDecodeI64(&decoder, &gid));
          if (taosArrayPush(*historyGroups, &gid) == NULL) TAOS_CHECK_EXIT(terrno);
        }
      } else if (!pBase->timeAlignWalRound && !requireAllVersions) {
        TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
      }
    }
    if (!tDecodeIsEnd(&decoder)) TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
  }
  tEndDecode(&decoder);
  if (type == STRIGGER_PULL_TIME_ALIGN_BOUND && !tDecodeIsEnd(&decoder)) TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
  if (!tDecodeIsEnd(&decoder)) {
    uint8_t flags = 0;
    TAOS_CHECK_EXIT(tDecodeU8(&decoder, &flags));
    pBase->supportsTaskNotReady = (flags & STREAM_PULL_FLAG_TASK_NOT_READY) != 0;
    if (type == STRIGGER_PULL_TSDB_META || type == STRIGGER_PULL_TSDB_META_NEXT) {
      pReq->tsdbMetaReq.withWindowPresence = (flags & STREAM_PULL_FLAG_WINDOW_PRESENCE) != 0;
      pReq->tsdbMetaReq.batchPresencePages = (flags & STREAM_PULL_FLAG_BATCH_PRESENCE_PAGES) != 0;
    }
    if (type == STRIGGER_PULL_FIRST_TS && (flags & STREAM_PULL_FLAG_RECALC_BOUNDS)) {
      SSTriggerFirstTsRequest* first = &pReq->firstTsReq;
      TAOS_CHECK_EXIT(tDecodeI64(&decoder, &first->recalcBounds.skey));
      TAOS_CHECK_EXIT(tDecodeI64(&decoder, &first->recalcBounds.ekey));
      if (first->roundId || first->recalcBounds.skey > first->recalcBounds.ekey) {
        TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
      }
      int32_t count = 0;
      TAOS_CHECK_EXIT(tDecodeI32(&decoder, &count));
      if (count < 0 || count > STREAM_RECALC_MAX_BOUNDARY_ENDS ||
          (size_t)count > TD_CODER_REMAIN_CAPACITY(&decoder) / sizeof(TSKEY)) {
        TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
      }
      if (count > 0) {
        first->recalcEnds = taosArrayInit_s(sizeof(TSKEY), count);
        if (first->recalcEnds == NULL) TAOS_CHECK_EXIT(terrno);
        for (int32_t index = 0; index < count; ++index) {
          TSKEY* end = taosArrayGet(first->recalcEnds, index);
          TAOS_CHECK_EXIT(tDecodeI64(&decoder, end));
          if (*end < first->recalcBounds.skey || *end >= first->recalcBounds.ekey ||
              (index > 0 && end[-1] >= *end)) {
            TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
          }
        }
      }
      first->withRecalcBounds = true;
    }
    if (flags & STREAM_PULL_FLAG_RESTART_REPLAY) {
      if (type != STRIGGER_PULL_WAL_META_NEW && type != STRIGGER_PULL_WAL_META_DATA_NEW) {
        TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
      }
      int64_t cutoffUs = 0;
      int64_t endVer = 0;
      bool    lookup = false;
      TAOS_CHECK_EXIT(tDecodeI64(&decoder, &cutoffUs));
      TAOS_CHECK_EXIT(tDecodeI64(&decoder, &endVer));
      TAOS_CHECK_EXIT(tDecodeBool(&decoder, &lookup));
      if (endVer <= 0) TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
      if (type == STRIGGER_PULL_WAL_META_NEW) {
        pReq->walMetaNewReq.restartReplayCutoffUs = cutoffUs;
        pReq->walMetaNewReq.restartReplayEndVer = endVer;
        pReq->walMetaNewReq.restartReplayLookup = lookup;
      } else {
        pReq->walMetaDataNewReq.restartReplayCutoffUs = cutoffUs;
        pReq->walMetaDataNewReq.restartReplayEndVer = endVer;
        pReq->walMetaDataNewReq.restartReplayLookup = lookup;
      }
    }
    if (!tDecodeIsEnd(&decoder)) TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
  }

_exit:
  if (code && (type == STRIGGER_PULL_WAL_META_NEW || type == STRIGGER_PULL_WAL_META_DATA_NEW ||
               type == STRIGGER_PULL_FIRST_TS)) {
    tDestroySTriggerPullRequest(pReq);
  }
  if (code && type == STRIGGER_PULL_TIME_ALIGN_WAL_RANGE) {
    taosArrayDestroy(pReq->walRangeReq.uids);
    pReq->walRangeReq.uids = NULL;
  }
  if (code && type == STRIGGER_PULL_TIME_ALIGN_WAL_CHECK) {
    taosArrayDestroy(pReq->walCheckReq.cells);
    pReq->walCheckReq.cells = NULL;
  }
  /* On a partial-decode failure of an EXT pull, free the uid hashes that were
   * already allocated - callers leave reqDecoded=false and do not destroy pReq
   * in that case, so they would otherwise leak. tSimpleHashCleanup + NULL is
   * idempotent, so this is safe even if a caller also destroys pReq. */
  if (code != TSDB_CODE_SUCCESS &&
      (type == STRIGGER_PULL_LAST_TS_EXT || type == STRIGGER_PULL_META_EXT ||
       type == STRIGGER_PULL_DATA_EXT || type == STRIGGER_PULL_META_DATA_EXT ||
       type == STRIGGER_PULL_CALC_DATA_EXT || type == STRIGGER_PULL_GROUP_COL_VALUE_EXT)) {
    SSTriggerExtPullReq* pExtReq = &(pReq->extPullReq);
    tSimpleHashCleanup(pExtReq->pUidMaxTs);
    pExtReq->pUidMaxTs = NULL;
    tSimpleHashCleanup(pExtReq->pUidWindow);
    pExtReq->pUidWindow = NULL;
  }
  tDecoderClear(&decoder);
  return code;
}

void tCopySTriggerCalcParamValues(SSTriggerCalcParam* pDest, const SSTriggerCalcParam* pSource) {
  memcpy(pDest, pSource, offsetof(SSTriggerCalcParam, notifyType));
  pDest->hasPrevWindow = pSource->hasPrevWindow;
  pDest->prevWstart = pSource->hasPrevWindow ? pSource->prevWstart : 0;
  pDest->prevWend = pSource->hasPrevWindow ? pSource->prevWend : 0;
  pDest->countWindowIndex = pSource->countWindowIndex;
  pDest->snapshotEventType = pSource->snapshotEventType;
}

bool tEqualSTriggerCalcParamValues(const SSTriggerCalcParam* pLeft, const SSTriggerCalcParam* pRight) {
  return pLeft != NULL && pRight != NULL &&
         memcmp(pLeft, pRight, offsetof(SSTriggerCalcParam, notifyType)) == 0 &&
         pLeft->hasPrevWindow == pRight->hasPrevWindow &&
         (!pLeft->hasPrevWindow || (pLeft->prevWstart == pRight->prevWstart && pLeft->prevWend == pRight->prevWend));
}

typedef enum EStreamPrevWindowParamKind {
  STREAM_PREV_WINDOW_SINGLE_PARAM = 0,
  STREAM_PREV_WINDOW_GROUP_PARAM = 1,
  STREAM_PREV_WINDOW_READ_FIRST = 2,
  STREAM_PREV_WINDOW_READ_LAST = 3,
  STREAM_PREV_WINDOW_CURRENT_READ_FIRST = 4,
  STREAM_PREV_WINDOW_CURRENT_READ_LAST = 5,
} EStreamPrevWindowParamKind;

typedef struct SStreamPrevWindowCodecView {
  int64_t    gid;
  SArray*    pParams;
  SSHashObj* pGroupCalcInfos;
  SSHashObj* pGroupReadInfos;
  SArray*    pCurrentGroupRead;
} SStreamPrevWindowCodecView;

static int32_t tEncodeStreamPrevWindowValue(SEncoder* pEncoder, const SSTriggerCalcParam* pParam, int8_t kind,
                                            int64_t owner, int32_t index, int32_t* pCount) {
  if (pParam == NULL) return TSDB_CODE_INVALID_PARA;
  // Missing entries mean NULL. Streams without previous-window values retain their original bytes.
  if (!pParam->hasPrevWindow) return TSDB_CODE_SUCCESS;
  if (*pCount == INT32_MAX) return TSDB_CODE_INVALID_PARA;
  ++*pCount;
  if (pEncoder == NULL) return TSDB_CODE_SUCCESS;
  TAOS_CHECK_RETURN(tEncodeI8(pEncoder, kind));
  TAOS_CHECK_RETURN(tEncodeI64(pEncoder, owner));
  TAOS_CHECK_RETURN(tEncodeI32(pEncoder, index));
  TAOS_CHECK_RETURN(tEncodeI64(pEncoder, pParam->prevWstart));
  return tEncodeI64(pEncoder, pParam->prevWend);
}

static int32_t tEncodeStreamPrevWindowParams(SEncoder* pEncoder, const SArray* pParams, int8_t kind, int64_t owner,
                                             int32_t* pCount) {
  for (int32_t i = 0; i < taosArrayGetSize(pParams); ++i) {
    TAOS_CHECK_RETURN(tEncodeStreamPrevWindowValue(pEncoder, taosArrayGet(pParams, i), kind, owner, i, pCount));
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t tEncodeStreamPrevWindowReads(SEncoder* pEncoder, const SArray* pReads, int8_t kind, int64_t owner,
                                            int32_t* pCount) {
  const size_t size = taosArrayGetSize(pReads);
  if (size > INT32_MAX) return TSDB_CODE_INVALID_PARA;
  for (int32_t i = 0; i < (int32_t)size; ++i) {
    const SSTriggerGroupReadInfo* pRead = TARRAY_GET_ELEM(pReads, i);
    TAOS_CHECK_RETURN(tEncodeStreamPrevWindowValue(pEncoder, &pRead->firstParam, kind, owner, i, pCount));
    TAOS_CHECK_RETURN(tEncodeStreamPrevWindowValue(pEncoder, &pRead->lastParam, kind + 1, owner, i, pCount));
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t tEncodeStreamPrevWindowEntries(SEncoder* pEncoder, const SStreamPrevWindowCodecView* pView,
                                              int32_t* pCount) {
  TAOS_CHECK_RETURN(tEncodeStreamPrevWindowParams(pEncoder, pView->pParams, STREAM_PREV_WINDOW_SINGLE_PARAM,
                                                   pView->gid, pCount));
  int32_t                 iter = 0;
  SSTriggerGroupCalcInfo* pCalc = tSimpleHashIterate(pView->pGroupCalcInfos, NULL, &iter);
  while (pCalc != NULL) {
    const int64_t* pGid = tSimpleHashGetKey(pCalc, NULL);
    TAOS_CHECK_RETURN(tEncodeStreamPrevWindowParams(pEncoder, pCalc->pParams, STREAM_PREV_WINDOW_GROUP_PARAM,
                                                     *pGid, pCount));
    pCalc = tSimpleHashIterate(pView->pGroupCalcInfos, pCalc, &iter);
  }
  iter = 0;
  SArray** ppReads = tSimpleHashIterate(pView->pGroupReadInfos, NULL, &iter);
  while (ppReads != NULL) {
    const int32_t* pVgId = tSimpleHashGetKey(ppReads, NULL);
    TAOS_CHECK_RETURN(tEncodeStreamPrevWindowReads(pEncoder, *ppReads, STREAM_PREV_WINDOW_READ_FIRST, *pVgId, pCount));
    ppReads = tSimpleHashIterate(pView->pGroupReadInfos, ppReads, &iter);
  }
  return tEncodeStreamPrevWindowReads(pEncoder, pView->pCurrentGroupRead, STREAM_PREV_WINDOW_CURRENT_READ_FIRST,
                                       0, pCount);
}

static int32_t tEncodeStreamPrevWindowFrame(SEncoder* pEncoder, const SStreamPrevWindowCodecView* pView) {
  int32_t count = 0;
  TAOS_CHECK_RETURN(tEncodeStreamPrevWindowEntries(NULL, pView, &count));
  if (count == 0) return TSDB_CODE_SUCCESS;
  TAOS_CHECK_RETURN(tStartEncodeStreamTailFrame(pEncoder, STREAM_PREV_WINDOW_FRAME_MAGIC,
                                                 STREAM_PREV_WINDOW_FRAME_VERSION, 0));
  TAOS_CHECK_RETURN(tEncodeI32(pEncoder, count));
  if (pEncoder->data == NULL) {
    const uint64_t bytes = (uint64_t)count * (sizeof(int8_t) + sizeof(int32_t) + 3 * sizeof(int64_t));
    TAOS_CHECK_RETURN(streamEncoderEnsureSize(pEncoder, bytes));
    pEncoder->pos += (uint32_t)bytes;
    return TSDB_CODE_SUCCESS;
  }
  count = 0;
  TAOS_CHECK_RETURN(tEncodeStreamPrevWindowEntries(pEncoder, pView, &count));
  tEndEncodeStreamTailFrame(pEncoder);
  return TSDB_CODE_SUCCESS;
}

static SSTriggerCalcParam* tFindStreamPrevWindowParam(const SStreamPrevWindowCodecView* pView, int8_t kind,
                                                     int64_t owner, int32_t index) {
  if (index < 0) return NULL;
  SArray* pArray = NULL;
  switch (kind) {
    case STREAM_PREV_WINDOW_SINGLE_PARAM:
      if (owner != pView->gid) return NULL;
      pArray = pView->pParams;
      break;
    case STREAM_PREV_WINDOW_GROUP_PARAM: {
      SSTriggerGroupCalcInfo* pCalc = tSimpleHashGet(pView->pGroupCalcInfos, &owner, sizeof(owner));
      if (pCalc == NULL) return NULL;
      pArray = pCalc->pParams;
      break;
    }
    case STREAM_PREV_WINDOW_READ_FIRST:
    case STREAM_PREV_WINDOW_READ_LAST: {
      if (owner < INT32_MIN || owner > INT32_MAX) return NULL;
      const int32_t vgId = owner;
      SArray** ppReads = tSimpleHashGet(pView->pGroupReadInfos, &vgId, sizeof(vgId));
      if (ppReads == NULL) return NULL;
      pArray = *ppReads;
      break;
    }
    case STREAM_PREV_WINDOW_CURRENT_READ_FIRST:
    case STREAM_PREV_WINDOW_CURRENT_READ_LAST:
      if (owner != 0) return NULL;
      pArray = pView->pCurrentGroupRead;
      break;
    default:
      return NULL;
  }
  if (index >= taosArrayGetSize(pArray)) return NULL;
  if (kind == STREAM_PREV_WINDOW_SINGLE_PARAM || kind == STREAM_PREV_WINDOW_GROUP_PARAM) {
    return taosArrayGet(pArray, index);
  }
  SSTriggerGroupReadInfo* pRead = taosArrayGet(pArray, index);
  if (pRead == NULL) return NULL;
  return kind == STREAM_PREV_WINDOW_READ_FIRST || kind == STREAM_PREV_WINDOW_CURRENT_READ_FIRST
             ? &pRead->firstParam
             : &pRead->lastParam;
}

static int32_t tDecodeStreamPrevWindowFrame(SDecoder* pDecoder, const SStreamPrevWindowCodecView* pView) {
  int32_t count = 0;
  TAOS_CHECK_RETURN(tDecodeI32(pDecoder, &count));
  const uint32_t entrySize = sizeof(int8_t) + sizeof(int64_t) * 3 + sizeof(int32_t);
  if (count <= 0 || (uint32_t)count > (pDecoder->size - pDecoder->pos) / entrySize) {
    return TSDB_CODE_INVALID_MSG;
  }
  for (int32_t i = 0; i < count; ++i) {
    int8_t  kind = 0;
    int64_t owner = 0;
    int32_t index = 0;
    TAOS_CHECK_RETURN(tDecodeI8(pDecoder, &kind));
    TAOS_CHECK_RETURN(tDecodeI64(pDecoder, &owner));
    TAOS_CHECK_RETURN(tDecodeI32(pDecoder, &index));
    SSTriggerCalcParam* pParam = tFindStreamPrevWindowParam(pView, kind, owner, index);
    if (pParam == NULL || pParam->hasPrevWindow) return TSDB_CODE_INVALID_MSG;
    TAOS_CHECK_RETURN(tDecodeI64(pDecoder, &pParam->prevWstart));
    TAOS_CHECK_RETURN(tDecodeI64(pDecoder, &pParam->prevWend));
    pParam->hasPrevWindow = true;
  }
  return TSDB_CODE_SUCCESS;
}

static SStreamPrevWindowCodecView tMakeCalcPrevWindowView(const SSTriggerCalcRequest* pReq) {
  SStreamPrevWindowCodecView view = {0};
  if (pReq->isMultiGroupCalc) {
    view.pGroupCalcInfos = pReq->pGroupCalcInfos;
    view.pGroupReadInfos = pReq->pGroupReadInfos;
  } else {
    view.gid = pReq->gid;
    view.pParams = pReq->params;
  }
  return view;
}

int32_t tEncodeStreamRuntimePrevWindowFrame(SEncoder* pEncoder, const SStreamRuntimeFuncInfo* pInfo,
                                             bool needStreamRtInfo, bool needStreamGrpInfo) {
  if (pInfo == NULL || !needStreamRtInfo) return TSDB_CODE_SUCCESS;
  SStreamPrevWindowCodecView view = {0};
  if (pInfo->isMultiGroupCalc) {
    view.pGroupCalcInfos = pInfo->pGroupCalcInfos;
    if (needStreamGrpInfo) {
      view.pCurrentGroupRead = pInfo->curGrpRead;
    } else {
      view.pGroupReadInfos = pInfo->pGroupReadInfos;
    }
  } else {
    view.gid = pInfo->groupId;
    view.pParams = pInfo->pStreamPesudoFuncVals;
  }
  return tEncodeStreamPrevWindowFrame(pEncoder, &view);
}

int32_t tDecodeStreamRuntimePrevWindowFrame(SDecoder* pDecoder, SStreamRuntimeFuncInfo* pInfo) {
  if (pInfo == NULL) return TSDB_CODE_INVALID_MSG;
  SStreamPrevWindowCodecView view = {0};
  if (pInfo->isMultiGroupCalc) {
    view.pGroupCalcInfos = pInfo->pGroupCalcInfos;
    view.pGroupReadInfos = pInfo->pGroupReadInfos;
    view.pCurrentGroupRead = pInfo->curGrpRead;
  } else {
    view.gid = pInfo->groupId;
    view.pParams = pInfo->pStreamPesudoFuncVals;
  }
  return tDecodeStreamPrevWindowFrame(pDecoder, &view);
}

static int32_t tSerializeSTriggerCalcParam(SEncoder* pEncoder, SArray* pParams, bool ignoreNotificationInfo, bool full) {
  const size_t   count = full ? taosArrayGetSize(pParams) : 0;
  const uint32_t paramBytes = offsetof(SSTriggerCalcParam, notifyType);
  int32_t        code = 0;
  int32_t        lino = 0;
  if (count > INT32_MAX) return TSDB_CODE_OUT_OF_RANGE;
  const int32_t size = (int32_t)count;
  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, size));
  if (ignoreNotificationInfo && pEncoder->data == NULL) {
    const uint64_t bytes = (uint64_t)size * paramBytes;
    if (bytes > UINT32_MAX - pEncoder->pos) return TSDB_CODE_OUT_OF_RANGE;
    return tEncodeFixed(pEncoder, NULL, (uint32_t)bytes);
  }
  for (int32_t i = 0; i < size; ++i) {
    SSTriggerCalcParam* param = taosArrayGet(pParams, i);
    if (param == NULL) {
      TAOS_CHECK_EXIT(terrno);
    }
    TAOS_CHECK_EXIT(tEncodeFixed(pEncoder, param, paramBytes));

    if (!ignoreNotificationInfo) {
      TAOS_CHECK_EXIT(tEncodeI32(pEncoder, param->notifyType));
      const char* path = (param->eventConditionPath != NULL) ? param->eventConditionPath : "";
      uint64_t    pathLen = strlen(path) + 1;
      TAOS_CHECK_EXIT(tEncodeBinary(pEncoder, (const uint8_t*)path, pathLen));
      uint64_t len = (param->extraNotifyContent != NULL) ? strlen(param->extraNotifyContent) + 1 : 0;
      TAOS_CHECK_EXIT(tEncodeBinary(pEncoder, (uint8_t*)param->extraNotifyContent, len));
    }
  }
_exit:
  return code;
}

void tDestroySSTriggerCalcParam(void* ptr) {
  SSTriggerCalcParam* pParam = ptr;
  if (pParam != NULL) {
    taosArrayDestroy(pParam->stateEndKey);
    pParam->stateEndKey = NULL;
  }
  if (pParam && pParam->eventConditionPath != NULL) {
    taosMemoryFreeClear(pParam->eventConditionPath);
  }
  if (pParam && pParam->extraNotifyContent != NULL) {
    taosMemoryFreeClear(pParam->extraNotifyContent);
  }
  if (pParam && pParam->resultNotifyContent != NULL) {
    taosMemoryFreeClear(pParam->resultNotifyContent);
  }
  if (pParam && pParam->pExternalWindowData != NULL) {
    taosArrayDestroyEx(pParam->pExternalWindowData, tDestroySStreamGroupValue);
    pParam->pExternalWindowData = NULL;
  }
}

void tDestroySSTriggerGroupCalcInfo(void* ptr) {
  SSTriggerGroupCalcInfo* pCalcInfo = ptr;
  if (pCalcInfo && pCalcInfo->pParams != NULL) {
    taosArrayDestroyEx(pCalcInfo->pParams, tDestroySSTriggerCalcParam);
    pCalcInfo->pParams = NULL;
  }
  if (pCalcInfo && pCalcInfo->pGroupColVals != NULL) {
    taosArrayDestroyEx(pCalcInfo->pGroupColVals, tDestroySStreamGroupValue);
    pCalcInfo->pGroupColVals = NULL;
  }
}

void tDestroySSTriggerGroupReadInfo(void* ptr) {
  SSTriggerGroupReadInfo* pReadInfo = ptr;
  if (pReadInfo && pReadInfo->pTables) {
    taosArrayDestroy(pReadInfo->pTables);
    pReadInfo->pTables = NULL;
  }
}

void tDestroySSTriggerGroupReadInfoArray(void* ptr) {
  if (ptr != NULL && *(SArray**)ptr != NULL) {
    SArray* pArray = *(SArray**)ptr;
    taosArrayDestroyEx(pArray, tDestroySSTriggerGroupReadInfo);
    *(SArray**)ptr = NULL;
  }
}

void tDestroySStreamGroupValue(void* ptr) {
  SStreamGroupValue* pValue = ptr;
  if ((pValue != NULL) && (IS_VAR_DATA_TYPE(pValue->data.type) || pValue->data.type == TSDB_DATA_TYPE_DECIMAL)) {
    taosMemoryFreeClear(pValue->data.pData);
    pValue->data.nData = 0;
  }
}

int32_t tGetStreamRollupGroupLeaf(const SStreamGroupValue* pValue, const char** ppLeaf, int32_t* pLeafLen) {
  if (pValue == NULL || ppLeaf == NULL || pLeafLen == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }

  *ppLeaf = NULL;
  *pLeafLen = 0;
  if (pValue->isNull) {
    return TSDB_CODE_SUCCESS;
  }
  if (pValue->data.pData == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }

  if (pValue->data.type == TSDB_DATA_TYPE_NCHAR) {
    if (pValue->data.nData % TSDB_NCHAR_SIZE != 0) {
      return TSDB_CODE_INVALID_MSG;
    }

    int32_t       start = 0;
    int32_t       numOfChars = pValue->data.nData / TSDB_NCHAR_SIZE;
    const TdUcs4* pUcs4 = (const TdUcs4*)pValue->data.pData;
    for (int32_t i = 0; i < numOfChars; ++i) {
      if (pUcs4[i] == '.') {
        start = i + 1;
      }
    }

    *ppLeaf = (const char*)pValue->data.pData + start * TSDB_NCHAR_SIZE;
    *pLeafLen = pValue->data.nData - start * TSDB_NCHAR_SIZE;
    return TSDB_CODE_SUCCESS;
  }

  if (pValue->data.type == TSDB_DATA_TYPE_VARCHAR || pValue->data.type == TSDB_DATA_TYPE_BINARY) {
    int32_t start = 0;
    for (int32_t i = 0; i < pValue->data.nData; ++i) {
      if (((const char*)pValue->data.pData)[i] == '.') {
        start = i + 1;
      }
    }

    *ppLeaf = (const char*)pValue->data.pData + start;
    *pLeafLen = pValue->data.nData - start;
    return TSDB_CODE_SUCCESS;
  }

  return TSDB_CODE_INVALID_MSG;
}

static int32_t tDeserializeSTriggerCalcParam(SDecoder* pDecoder, SArray**ppParams, bool ignoreNotificationInfo) {
  int32_t size = 0, code = 0, lino = 0;
  TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &size));
  if (size < 0) {
    return TSDB_CODE_INVALID_MSG;
  }
  if (size == 0) {
    return code;
  }
  const uint32_t plainFieldSize = offsetof(SSTriggerCalcParam, notifyType);
  const uint32_t minEncodedSize = plainFieldSize + (ignoreNotificationInfo ? 0 : sizeof(int32_t) + 1);
  if ((uint32_t)size > (pDecoder->size - pDecoder->pos) / minEncodedSize) return TSDB_CODE_INVALID_MSG;

  *ppParams = taosArrayInit(size, sizeof(SSTriggerCalcParam));
  if (*ppParams == NULL) {
    TAOS_CHECK_EXIT(terrno);
  }
  for (int32_t i = 0; i < size; ++i) {
    SSTriggerCalcParam* param = taosArrayReserve(*ppParams, 1);
    if (param == NULL) {
      TAOS_CHECK_EXIT(terrno);
    }
    TAOS_CHECK_EXIT(tDecodeFixed(pDecoder, param, plainFieldSize));

    if (!ignoreNotificationInfo) {
      TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &param->notifyType));
      TAOS_CHECK_EXIT(tDecodeCStrAllocChecked(pDecoder, (void**)&param->eventConditionPath, NULL));
      TAOS_CHECK_EXIT(tDecodeCStrAllocChecked(pDecoder, (void**)&param->extraNotifyContent, NULL));
    }
  }

_exit:
  return code;
}

static int32_t tSerializeStriggerGroupColVals(SEncoder* pEncoder, SArray* pGroupColVals, int32_t vgId) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;

  TAOS_CHECK_EXIT(streamEncoderEnsureSize(pEncoder, sizeof(int32_t)));
  int32_t size = taosArrayGetSize(pGroupColVals);
  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, size));
  for (int32_t i = 0; i < size; ++i) {
    SStreamGroupValue* pValue = taosArrayGet(pGroupColVals, i);
    if (pValue == NULL) {
      TAOS_CHECK_EXIT(terrno);
    }
    TAOS_CHECK_EXIT(streamEncoderEnsureSize(pEncoder, sizeof(bool)));
    TAOS_CHECK_EXIT(tEncodeBool(pEncoder, pValue->isNull));
    if (pValue->isNull) {
      continue;
    }
    TAOS_CHECK_EXIT(streamEncoderEnsureSize(pEncoder, sizeof(bool)));
    TAOS_CHECK_EXIT(tEncodeBool(pEncoder, pValue->isTbname));
    if (pValue->isTbname) {
      TAOS_CHECK_EXIT(streamEncoderEnsureSize(pEncoder, sizeof(int64_t) + sizeof(int32_t)));
      TAOS_CHECK_EXIT(tEncodeI64(pEncoder, pValue->uid));
      if (vgId != -1) {
        pValue->vgId = vgId;
      }
      TAOS_CHECK_EXIT(tEncodeI32(pEncoder, pValue->vgId));
    }
    TAOS_CHECK_EXIT(streamEncoderEnsureSize(pEncoder, sizeof(int8_t)));
    TAOS_CHECK_EXIT(tEncodeI8(pEncoder, pValue->data.type));
    if (IS_VAR_DATA_TYPE(pValue->data.type) || pValue->data.type == TSDB_DATA_TYPE_DECIMAL) {
      const uint64_t lenPrefixBytes = (sizeof(uint32_t) * (uint64_t)CHAR_BIT + 6) / 7;
      TAOS_CHECK_EXIT(streamEncoderEnsureSize(pEncoder, lenPrefixBytes + pValue->data.nData));
      TAOS_CHECK_EXIT(tEncodeBinary(pEncoder, pValue->data.pData, pValue->data.nData));
    } else {
      TAOS_CHECK_EXIT(streamEncoderEnsureSize(pEncoder, sizeof(int64_t)));
      TAOS_CHECK_EXIT(tEncodeI64(pEncoder, pValue->data.val));
    }
  }

_exit:
  return code;
}

static int32_t tDeserializeStriggerGroupColVals(SDecoder* pDecoder, SArray** ppGroupColVals) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  int32_t size = 0;

  TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &size));
  taosArrayClearEx(*ppGroupColVals, tDestroySStreamGroupValue);
  if (size > 0) {
    if (*ppGroupColVals == NULL) {
      *ppGroupColVals = taosArrayInit(size, sizeof(SStreamGroupValue));
      if (*ppGroupColVals == NULL) {
        TAOS_CHECK_EXIT(terrno);
      }
    } else {
      TAOS_CHECK_EXIT(taosArrayEnsureCap(*ppGroupColVals, size));
    }
  }
  for (int32_t i = 0; i < size; ++i) {
    SStreamGroupValue* pValue = taosArrayReserve(*ppGroupColVals, 1);
    if (pValue == NULL) {
      TAOS_CHECK_EXIT(terrno);
    }
    TAOS_CHECK_EXIT(tDecodeBool(pDecoder, &pValue->isNull));
    if (pValue->isNull) {
      continue;
    }
    TAOS_CHECK_EXIT(tDecodeBool(pDecoder, &pValue->isTbname));
    if (pValue->isTbname) {
      TAOS_CHECK_EXIT(tDecodeI64(pDecoder, &pValue->uid));
      TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &pValue->vgId));
    }
    TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &pValue->data.type));
    if (IS_VAR_DATA_TYPE(pValue->data.type) || pValue->data.type == TSDB_DATA_TYPE_DECIMAL) {
      uint64_t len = 0;
      TAOS_CHECK_EXIT(tDecodeBinaryAlloc(pDecoder, (void**)&pValue->data.pData, &len));
      pValue->data.nData = len;
    } else {
      TAOS_CHECK_EXIT(tDecodeI64(pDecoder, &pValue->data.val));
    }
  }
_exit:
  return code;
}

void tDestroyStreamCreateGroup(void* group) {
  SStreamCreateGroup* item = group;
  taosArrayDestroyEx(item->groupColVals, tDestroySStreamGroupValue);
  item->groupColVals = NULL;
}

static int32_t tEncodeCreateGroups(SEncoder* encoder, const SArray* groups, int32_t vgId) {
  size_t count = taosArrayGetSize(groups);
  if (!count || count > STREAM_CREATE_TABLE_BATCH_SIZE || groups->elemSize != sizeof(SStreamCreateGroup)) {
    return TSDB_CODE_INVALID_PARA;
  }
  TAOS_CHECK_RETURN(tEncodeI32(encoder, (int32_t)count));
  for (size_t i = 0; i < count; ++i) {
    const SStreamCreateGroup* group = taosArrayGet(groups, i);
    TAOS_CHECK_RETURN(tEncodeI64(encoder, group->gid));
    TAOS_CHECK_RETURN(tEncodeI32(encoder, group->code));
    TAOS_CHECK_RETURN(tEncodeI64(encoder, group->uid));
    TAOS_CHECK_RETURN(tEncodeI32(encoder, group->rollupTbCount));
    TAOS_CHECK_RETURN(tSerializeStriggerGroupColVals(encoder, group->groupColVals, vgId));
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t tDecodeCreateGroups(SDecoder* decoder, SArray** groups) {
  int32_t count = 0;
  TAOS_CHECK_RETURN(tDecodeI32(decoder, &count));
  if (count <= 0 || count > STREAM_CREATE_TABLE_BATCH_SIZE || *groups) return TSDB_CODE_INVALID_MSG;
  *groups = taosArrayInit_s(sizeof(SStreamCreateGroup), count);
  if (!*groups) return terrno;
  for (int32_t i = 0; i < count; ++i) {
    SStreamCreateGroup* group = taosArrayGet(*groups, i);
    TAOS_CHECK_RETURN(tDecodeI64(decoder, &group->gid));
    TAOS_CHECK_RETURN(tDecodeI32(decoder, &group->code));
    TAOS_CHECK_RETURN(tDecodeI64(decoder, &group->uid));
    TAOS_CHECK_RETURN(tDecodeI32(decoder, &group->rollupTbCount));
    TAOS_CHECK_RETURN(tDeserializeStriggerGroupColVals(decoder, &group->groupColVals));
  }
  return TSDB_CODE_SUCCESS;
}

int32_t tSerializeStreamCreateGroups(void* buf, int32_t len, const SArray* groups, int32_t vgId) {
  SEncoder encoder = {0};
  int32_t  code = 0, lino = 0;
  tEncoderInit(&encoder, buf, len);
  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeCreateGroups(&encoder, groups, vgId));
  tEndEncode(&encoder);
  code = encoder.pos;
_exit:
  tEncoderClear(&encoder);
  return code;
}

int32_t tDeserializeStreamCreateGroups(void* buf, int32_t len, SArray** groups) {
  if (!buf || len <= 0 || !groups || *groups) return TSDB_CODE_INVALID_MSG;
  SDecoder decoder = {0};
  int32_t  code = 0, lino = 0;
  tDecoderInit(&decoder, buf, len);
  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeCreateGroups(&decoder, groups));
  if (!tDecodeIsEnd(&decoder)) TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
  tEndDecode(&decoder);
  if (!tDecodeIsEnd(&decoder)) TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
_exit:
  if (code) {
    taosArrayDestroyEx(*groups, tDestroyStreamCreateGroup);
    *groups = NULL;
  }
  tDecoderClear(&decoder);
  return code;
}

int32_t tSerializeSStreamGroupInfo(void* buf, int32_t bufLen, const SStreamGroupInfo* gInfo, int32_t vgId) {
  SEncoder encoder = {0};
  int32_t  code = TSDB_CODE_SUCCESS;
  int32_t  lino = 0;
  int32_t  tlen = 0;

  tEncoderInit(&encoder, buf, bufLen);
  TAOS_CHECK_EXIT(tStartEncode(&encoder));

  TAOS_CHECK_EXIT(tSerializeStriggerGroupColVals(&encoder, gInfo->gInfo, vgId));

  tEndEncode(&encoder);

_exit:
  if (code != TSDB_CODE_SUCCESS) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSStreamGroupInfo(void* buf, int32_t bufLen, SStreamGroupInfo* gInfo) {
  SDecoder decoder = {0};
  int32_t  code = TSDB_CODE_SUCCESS;
  int32_t  lino = 0;
  int32_t  size = 0;

  tDecoderInit(&decoder, buf, bufLen);
  TAOS_CHECK_EXIT(tStartDecode(&decoder));

  TAOS_CHECK_EXIT(tDeserializeStriggerGroupColVals(&decoder, &gInfo->gInfo));

  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

int32_t tEncodeStreamDerivativeLogFrame(SEncoder* pEncoder, int64_t epoch, SSHashObj* pGroups) {
  int32_t count = 0;
  int32_t iter = 0;
  SSTriggerGroupCalcInfo* pGroup = tSimpleHashIterate(pGroups, NULL, &iter);
  while (pGroup != NULL) {
    if (pGroup->derivativeLogEpoch != 0) ++count;
    pGroup = tSimpleHashIterate(pGroups, pGroup, &iter);
  }
  if (epoch == 0 && count == 0) return TSDB_CODE_SUCCESS;
  uint16_t version = count == 0 ? STREAM_DERIVATIVE_LOG_FRAME_VERSION : STREAM_DERIVATIVE_CONFIG_FRAME_VERSION;
  TAOS_CHECK_RETURN(tStartEncodeStreamTailFrame(pEncoder, STREAM_DERIVATIVE_LOG_FRAME_MAGIC, version, 0));
  TAOS_CHECK_RETURN(tEncodeI64(pEncoder, epoch));
  if (count != 0) {
    TAOS_CHECK_RETURN(tEncodeI32(pEncoder, count));
    iter = 0;
    pGroup = tSimpleHashIterate(pGroups, NULL, &iter);
    while (pGroup != NULL) {
      if (pGroup->derivativeLogEpoch != 0) {
        int64_t* pGid = tSimpleHashGetKey(pGroup, NULL);
        TAOS_CHECK_RETURN(tEncodeI64(pEncoder, *pGid));
        TAOS_CHECK_RETURN(tEncodeI64(pEncoder, pGroup->derivativeLogEpoch));
      }
      pGroup = tSimpleHashIterate(pGroups, pGroup, &iter);
    }
  }
  tEndEncodeStreamTailFrame(pEncoder);
  return TSDB_CODE_SUCCESS;
}

int32_t tDecodeStreamDerivativeLogFrame(SStreamTailFrameDecoder* pFrame, int64_t* pEpoch, SSHashObj* pGroups) {
  if (pFrame->flags != 0 || (pFrame->version != STREAM_DERIVATIVE_LOG_FRAME_VERSION &&
                            pFrame->version != STREAM_DERIVATIVE_CONFIG_FRAME_VERSION)) {
    return TSDB_CODE_INVALID_MSG;
  }
  SDecoder* pDecoder = &pFrame->payloadDecoder;
  TAOS_CHECK_RETURN(tDecodeI64(pDecoder, pEpoch));
  if (pFrame->version == STREAM_DERIVATIVE_CONFIG_FRAME_VERSION) {
    int32_t count = 0;
    TAOS_CHECK_RETURN(tDecodeI32(pDecoder, &count));
    if (count <= 0 || count > tSimpleHashGetSize(pGroups)) return TSDB_CODE_INVALID_MSG;
    for (int32_t i = 0; i < count; ++i) {
      int64_t gid = 0, epoch = 0;
      TAOS_CHECK_RETURN(tDecodeI64(pDecoder, &gid));
      TAOS_CHECK_RETURN(tDecodeI64(pDecoder, &epoch));
      SSTriggerGroupCalcInfo* pGroup = tSimpleHashGet(pGroups, &gid, sizeof(gid));
      if (pGroup == NULL || pGroup->derivativeLogEpoch != 0 || epoch == 0) return TSDB_CODE_INVALID_MSG;
      pGroup->derivativeLogEpoch = epoch;
    }
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t tSerializeSSTriggerGroupCalcInfo(SEncoder* pEncoder, SSTriggerGroupCalcInfo* pInfo) {
  int32_t code = 0;
  int32_t lino = 0;

  TAOS_CHECK_EXIT(tSerializeSTriggerCalcParam(pEncoder, pInfo->pParams, false, true));
  TAOS_CHECK_EXIT(tSerializeStriggerGroupColVals(pEncoder, pInfo->pGroupColVals, -1));
  TAOS_CHECK_EXIT(tEncodeI8(pEncoder, pInfo->createTable));
  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, pInfo->rollupTbCount));

_exit:
  return code;
}

static int32_t tSerializeSSTriggerGroupReadInfo(SEncoder* pEncoder, SSTriggerGroupReadInfo* pInfo) {
  int32_t code = 0;
  int32_t lino = 0;

  TAOS_CHECK_EXIT(tEncodeI64(pEncoder, pInfo->gid));
  int64_t plainFieldSize = offsetof(SSTriggerCalcParam, notifyType);
  if (pEncoder->data) {
    TAOS_MEMCPY(pEncoder->data + pEncoder->pos, &pInfo->firstParam, plainFieldSize);
  }
  pEncoder->pos += plainFieldSize;
  if (pEncoder->data) {
    TAOS_MEMCPY(pEncoder->data + pEncoder->pos, &pInfo->lastParam, plainFieldSize);
  }
  pEncoder->pos += plainFieldSize;

  int32_t nTables = taosArrayGetSize(pInfo->pTables);
  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, nTables));
  if (pEncoder->data && nTables > 0) {
    TAOS_MEMCPY(pEncoder->data + pEncoder->pos, pInfo->pTables->pData, nTables * sizeof(int64_t));
  }
  pEncoder->pos += nTables * sizeof(int64_t);

_exit:
  return code;
}

static bool tIsAncestorWindowType(int8_t type) {
  return type == WINDOW_TYPE_INTERVAL || type == WINDOW_TYPE_SESSION || type == WINDOW_TYPE_STATE ||
         type == WINDOW_TYPE_EVENT || type == WINDOW_TYPE_COUNT;
}

static void tDestroyWindowLineage(SWindowLineage* pLineage) {
  if (pLineage == NULL) return;
  taosArrayDestroy(pLineage->pScopes);
  pLineage->pScopes = NULL;
}

static void tDestroyAncestorParamContext(void* pValue) {
  SStreamAncestorParamContext* pContext = pValue;
  if (pContext == NULL) return;
  tDestroyWindowLineage(&pContext->leafIdentity.lineage);
  taosArrayDestroy(pContext->pSnapshots);
  pContext->pSnapshots = NULL;
}

static void tDestroyReadScopeBinding(void* pValue) {
  SStreamReadScopeBinding* pBinding = pValue;
  if (pBinding == NULL) return;
  tDestroyWindowLineage(&pBinding->scope.lineage);
}

void tDestroyStreamAncestorContext(SStreamAncestorContext** ppContext) {
  if (ppContext == NULL || *ppContext == NULL) return;
  SStreamAncestorContext* pContext = *ppContext;
  tSimpleHashCleanup(pContext->pParamIndex);
  pContext->pParamIndex = NULL;
  taosArrayDestroyEx(pContext->pParamContexts, tDestroyAncestorParamContext);
  taosArrayDestroyEx(pContext->pReadScopeBindings, tDestroyReadScopeBinding);
  taosMemoryFree(pContext);
  *ppContext = NULL;
}

void tDestroyStreamContextPolicy(SStreamContextPolicy** ppPolicy) {
  if (ppPolicy == NULL || *ppPolicy == NULL) return;
  SStreamContextPolicy* pPolicy = *ppPolicy;
  taosArrayDestroy(pPolicy->pEntries);
  taosMemoryFree(pPolicy);
  *ppPolicy = NULL;
}

typedef struct {
  int32_t offset;
  int32_t length;
} SStreamContextEntryRef;

static void tRecordStreamContextEntry(SArray** ppRefs, int32_t start, int32_t end) {
  if (ppRefs == NULL || *ppRefs == NULL) return;
  SStreamContextEntryRef ref = {.offset = start, .length = end - start};
  if (taosArrayPush(*ppRefs, &ref) == NULL) {
    taosArrayDestroy(*ppRefs);
    *ppRefs = NULL;
  }
}

void tDestroyStreamContextFrames(SStreamContextFrames** ppFrames) {
  if (ppFrames == NULL || *ppFrames == NULL) return;
  SStreamContextFrames* pFrames = *ppFrames;
  taosArrayDestroy(pFrames->pPolicyRefs);
  taosArrayDestroy(pFrames->pParamRefs);
  taosArrayDestroy(pFrames->pBindingRefs);
  taosMemoryFree(pFrames->pData);
  taosMemoryFree(pFrames);
  *ppFrames = NULL;
}

static void tRebaseStreamContextRefs(SArray** ppRefs, int32_t payloadStart, int32_t frameStart, int32_t frameLength,
                                     int32_t retainedStart) {
  if (ppRefs == NULL || *ppRefs == NULL) return;
  const int32_t payloadOffset = payloadStart - frameStart;
  if (frameStart < 0 || payloadOffset < 0 || payloadOffset > frameLength || retainedStart > INT32_MAX - payloadOffset) {
    taosArrayDestroy(*ppRefs);
    *ppRefs = NULL;
    return;
  }
  for (int32_t i = 0; i < taosArrayGetSize(*ppRefs); ++i) {
    SStreamContextEntryRef* pRef = taosArrayGet(*ppRefs, i);
    if (pRef == NULL || pRef->offset < 0 || pRef->length < 0 || pRef->offset > frameLength - payloadOffset ||
        pRef->length > frameLength - payloadOffset - pRef->offset ||
        pRef->offset > INT32_MAX - retainedStart - payloadOffset) {
      taosArrayDestroy(*ppRefs);
      *ppRefs = NULL;
      return;
    }
    pRef->offset += retainedStart + payloadOffset;
  }
}

void tTryRetainStreamContextFrames(const SDecoder* pDecoder, int32_t policyStart, int32_t policyLength,
                                   int32_t ancestorStart, int32_t ancestorLength, const SStreamContextPolicy* pPolicy,
                                   const SStreamAncestorContext* pContext, SArray** ppPolicyRefs,
                                   int32_t policyPayloadStart, SArray** ppParamRefs, SArray** ppBindingRefs,
                                   int32_t ancestorPayloadStart, SStreamContextFrames** ppFrames) {
  if (ppFrames == NULL) goto _exit;
  *ppFrames = NULL;
  if (pDecoder == NULL || policyLength <= 0 || policyStart < 0 || ancestorLength < 0 ||
      policyLength > INT32_MAX - ancestorLength || policyLength > (int32_t)pDecoder->size - policyStart ||
      (ancestorLength > 0 && (ancestorStart < 0 || ancestorLength > (int32_t)pDecoder->size - ancestorStart))) {
    goto _exit;
  }

  SStreamContextFrames* pFrames = taosMemoryMalloc(sizeof(*pFrames));
  if (pFrames == NULL) goto _exit;
  memset(pFrames, 0, sizeof(*pFrames));
  pFrames->size = policyLength + ancestorLength;
  pFrames->pData = taosMemoryMalloc(pFrames->size);
  if (pFrames->pData == NULL) {
    tDestroyStreamContextFrames(&pFrames);
    goto _exit;
  }
  TAOS_MEMCPY(pFrames->pData, pDecoder->data + policyStart, policyLength);
  if (ancestorLength > 0) {
    TAOS_MEMCPY((char*)pFrames->pData + policyLength, pDecoder->data + ancestorStart, ancestorLength);
  }
  pFrames->pContextPolicy = pPolicy;
  pFrames->pAncestorContext = pContext;
  tRebaseStreamContextRefs(ppPolicyRefs, policyPayloadStart, policyStart, policyLength, 0);
  tRebaseStreamContextRefs(ppParamRefs, ancestorPayloadStart, ancestorStart, ancestorLength, policyLength);
  tRebaseStreamContextRefs(ppBindingRefs, ancestorPayloadStart, ancestorStart, ancestorLength, policyLength);
  if (ppPolicyRefs != NULL) {
    pFrames->pPolicyRefs = *ppPolicyRefs;
    *ppPolicyRefs = NULL;
  }
  if (ppParamRefs != NULL) {
    pFrames->pParamRefs = *ppParamRefs;
    *ppParamRefs = NULL;
  }
  if (ppBindingRefs != NULL) {
    pFrames->pBindingRefs = *ppBindingRefs;
    *ppBindingRefs = NULL;
  }
  *ppFrames = pFrames;
_exit:
  if (ppPolicyRefs != NULL) {
    taosArrayDestroy(*ppPolicyRefs);
    *ppPolicyRefs = NULL;
  }
  if (ppParamRefs != NULL) {
    taosArrayDestroy(*ppParamRefs);
    *ppParamRefs = NULL;
  }
  if (ppBindingRefs != NULL) {
    taosArrayDestroy(*ppBindingRefs);
    *ppBindingRefs = NULL;
  }
}

static int32_t tCompareStreamContextPolicyKey(const SStreamContextPolicyEntry* pLeft,
                                              const SStreamContextPolicyEntry* pRight) {
  if (pLeft->gid < pRight->gid) return -1;
  if (pLeft->gid > pRight->gid) return 1;
  if (pLeft->paramIndex < pRight->paramIndex) return -1;
  if (pLeft->paramIndex > pRight->paramIndex) return 1;
  return 0;
}

static int32_t tValidateStreamContextPolicy(const SStreamContextPolicy* pPolicy) {
  if (pPolicy == NULL) return TSDB_CODE_INVALID_PARA;
  if (pPolicy->pEntries != NULL && pPolicy->pEntries->elemSize != sizeof(SStreamContextPolicyEntry)) {
    return TSDB_CODE_INVALID_PARA;
  }

  const int32_t count = taosArrayGetSize(pPolicy->pEntries);
  if (count > 1024 * 1024) return TSDB_CODE_INVALID_PARA;
  const SStreamContextPolicyEntry* pPrior = NULL;
  for (int32_t i = 0; i < count; ++i) {
    const SStreamContextPolicyEntry* pEntry = taosArrayGet(pPolicy->pEntries, i);
    if (pEntry == NULL || pEntry->paramIndex < 0 ||
        (pEntry->contextPolicy != STREAM_CONTEXT_POLICY_NONE &&
         pEntry->contextPolicy != STREAM_CONTEXT_POLICY_ANCESTOR) ||
        (pPrior != NULL && tCompareStreamContextPolicyKey(pPrior, pEntry) >= 0)) {
      return TSDB_CODE_INVALID_PARA;
    }
    pPrior = pEntry;
  }
  return TSDB_CODE_SUCCESS;
}

int32_t tEncodeStreamContextPolicy(SEncoder* pEncoder, const SStreamContextPolicy* pPolicy) {
  if (pEncoder == NULL) return TSDB_CODE_INVALID_PARA;
  int32_t code = tValidateStreamContextPolicy(pPolicy);
  if (code != TSDB_CODE_SUCCESS) return code;
  int32_t lino = 0;

  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, STREAM_CONTEXT_POLICY_VERSION));
  const int32_t count = taosArrayGetSize(pPolicy->pEntries);
  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, count));
  for (int32_t i = 0; i < count; ++i) {
    const SStreamContextPolicyEntry* pEntry = taosArrayGet(pPolicy->pEntries, i);
    TAOS_CHECK_EXIT(tEncodeI64(pEncoder, pEntry->gid));
    TAOS_CHECK_EXIT(tEncodeI32(pEncoder, pEntry->paramIndex));
    TAOS_CHECK_EXIT(tEncodeI8(pEncoder, pEntry->contextPolicy));
  }

_exit:
  return code;
}

static int32_t tDecodeStreamContextPolicyImpl(SDecoder* pDecoder, SStreamContextPolicy** ppPolicy, SArray** ppRefs) {
  if (ppPolicy == NULL) return TSDB_CODE_INVALID_PARA;
  *ppPolicy = NULL;
  if (ppRefs != NULL) *ppRefs = NULL;
  if (pDecoder == NULL) return TSDB_CODE_INVALID_PARA;

  int32_t               code = TSDB_CODE_SUCCESS;
  int32_t               lino = 0;
  int32_t               version = 0;
  int32_t               count = 0;
  SStreamContextPolicy* pPolicy = NULL;
  TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &version));
  QUERY_CHECK_CONDITION(version == STREAM_CONTEXT_POLICY_VERSION, code, lino, _exit, TSDB_CODE_INVALID_MSG);
  TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &count));
  QUERY_CHECK_CONDITION(count >= 0 && count <= 1024 * 1024, code, lino, _exit, TSDB_CODE_INVALID_MSG);
  QUERY_CHECK_CONDITION(
      (uint32_t)count <= TD_CODER_REMAIN_CAPACITY(pDecoder) / (sizeof(int64_t) + sizeof(int32_t) + sizeof(int8_t)),
      code, lino, _exit, TSDB_CODE_INVALID_MSG);

  pPolicy = taosMemoryCalloc(1, sizeof(*pPolicy));
  QUERY_CHECK_NULL(pPolicy, code, lino, _exit, terrno);
  pPolicy->pEntries = taosArrayInit(count == 0 ? 1 : count, sizeof(SStreamContextPolicyEntry));
  QUERY_CHECK_NULL(pPolicy->pEntries, code, lino, _exit, terrno);
  if (ppRefs != NULL) *ppRefs = taosArrayInit(count == 0 ? 1 : count, sizeof(SStreamContextEntryRef));
  for (int32_t i = 0; i < count; ++i) {
    const int32_t             start = pDecoder->pos;
    SStreamContextPolicyEntry entry = {0};
    TAOS_CHECK_EXIT(tDecodeI64(pDecoder, &entry.gid));
    TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &entry.paramIndex));
    TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &entry.contextPolicy));
    QUERY_CHECK_NULL(taosArrayPush(pPolicy->pEntries, &entry), code, lino, _exit, terrno);
    tRecordStreamContextEntry(ppRefs, start, pDecoder->pos);
  }
  TAOS_CHECK_EXIT(tValidateStreamContextPolicy(pPolicy));
  *ppPolicy = pPolicy;
  pPolicy = NULL;

_exit:
  if (code != TSDB_CODE_SUCCESS && ppRefs != NULL) {
    taosArrayDestroy(*ppRefs);
    *ppRefs = NULL;
  }
  tDestroyStreamContextPolicy(&pPolicy);
  return code;
}

int32_t tDecodeStreamContextPolicy(SDecoder* pDecoder, SStreamContextPolicy** ppPolicy) {
  return tDecodeStreamContextPolicyImpl(pDecoder, ppPolicy, NULL);
}

int32_t tDecodeStreamContextPolicyWithOffsets(SDecoder* pDecoder, SStreamContextPolicy** ppPolicy, SArray** ppRefs) {
  if (ppRefs == NULL) return TSDB_CODE_INVALID_PARA;
  return tDecodeStreamContextPolicyImpl(pDecoder, ppPolicy, ppRefs);
}

int32_t tCloneStreamContextPolicy(const SStreamContextPolicy* pSrc, SStreamContextPolicy** ppDst) {
  if (ppDst == NULL) return TSDB_CODE_INVALID_PARA;
  *ppDst = NULL;
  int32_t code = tValidateStreamContextPolicy(pSrc);
  if (code != TSDB_CODE_SUCCESS) return code;

  SStreamContextPolicy* pDst = taosMemoryCalloc(1, sizeof(*pDst));
  if (pDst == NULL) return terrno;
  pDst->pEntries = taosArrayDup(pSrc->pEntries, NULL);
  if (pDst->pEntries == NULL) {
    code = terrno;
    tDestroyStreamContextPolicy(&pDst);
    return code;
  }
  *ppDst = pDst;
  return TSDB_CODE_SUCCESS;
}

static int32_t tValidateWindowLineage(const SWindowLineage* pLineage, bool requireAncestor) {
  if (pLineage == NULL) return TSDB_CODE_INVALID_PARA;
  if (pLineage->pScopes != NULL && pLineage->pScopes->elemSize != sizeof(SScopeInstanceId)) {
    return TSDB_CODE_INVALID_PARA;
  }
  const int32_t count = taosArrayGetSize(pLineage->pScopes);
  if ((requireAncestor && count == 0) || count >= STREAM_WINDOW_MAX_LAYERS) return TSDB_CODE_INVALID_PARA;
  for (int32_t i = 0; i < count; ++i) {
    const SScopeInstanceId* pScope = taosArrayGet(pLineage->pScopes, i);
    if (pScope == NULL || pScope->layerIndex != i || !tIsAncestorWindowType(pScope->triggerType)) {
      return TSDB_CODE_INVALID_PARA;
    }
  }
  return TSDB_CODE_SUCCESS;
}

static bool tWindowLineageEqual(const SWindowLineage* pLeft, const SWindowLineage* pRight) {
  const int32_t leftCount = taosArrayGetSize(pLeft == NULL ? NULL : pLeft->pScopes);
  const int32_t rightCount = taosArrayGetSize(pRight == NULL ? NULL : pRight->pScopes);
  if (leftCount != rightCount) return false;
  for (int32_t i = 0; i < leftCount; ++i) {
    const SScopeInstanceId* pLeftScope = taosArrayGet(pLeft->pScopes, i);
    const SScopeInstanceId* pRightScope = taosArrayGet(pRight->pScopes, i);
    if (pLeftScope->layerIndex != pRightScope->layerIndex || pLeftScope->triggerType != pRightScope->triggerType ||
        pLeftScope->openingTs != pRightScope->openingTs ||
        pLeftScope->nativeDiscriminator != pRightScope->nativeDiscriminator) {
      return false;
    }
  }
  return true;
}

typedef struct {
  int64_t gid;
  int32_t paramIndex;
  int32_t reserved;
} SStreamContextParamKey;

typedef struct {
  int32_t layerIndex;
  int8_t  triggerType;
  int8_t  reserved[3];
  TSKEY   openingTs;
  int64_t nativeDiscriminator;
} SStreamContextLineageScopeKey;

typedef struct {
  int64_t                       gid;
  int32_t                       scopeCount;
  int32_t                       reserved;
  SStreamContextLineageScopeKey scopes[STREAM_WINDOW_MAX_LAYERS - 1];
} SStreamContextLineageKey;

typedef struct {
  int32_t vgId;
  int32_t readInfoIndex;
} SStreamContextReadKey;

typedef struct {
  SStreamContextLineageKey lineage;
  SSTriggerCalcParam       firstParam;
  SSTriggerCalcParam       lastParam;
} SStreamContextReadSegmentKey;

typedef struct {
  SSHashObj* pParams;
  SSHashObj* pLineages;
  SSHashObj* pReadBindings;
} SStreamAncestorContextIndex;

static SStreamContextParamKey tMakeStreamContextParamKey(int64_t gid, int32_t paramIndex) {
  SStreamContextParamKey key = {0};
  key.gid = gid;
  key.paramIndex = paramIndex;
  return key;
}

static SStreamContextReadKey tMakeStreamContextReadKey(int32_t vgId, int32_t readInfoIndex) {
  SStreamContextReadKey key = {0};
  key.vgId = vgId;
  key.readInfoIndex = readInfoIndex;
  return key;
}

static int32_t tMakeStreamContextLineageKey(int64_t gid, const SWindowLineage* pLineage,
                                            SStreamContextLineageKey* pKey) {
  if (pKey == NULL) return TSDB_CODE_INVALID_PARA;
  memset(pKey, 0, sizeof(*pKey));
  pKey->gid = gid;
  pKey->scopeCount = taosArrayGetSize(pLineage == NULL ? NULL : pLineage->pScopes);
  if (pKey->scopeCount <= 0 || pKey->scopeCount >= STREAM_WINDOW_MAX_LAYERS) {
    return TSDB_CODE_INVALID_PARA;
  }
  for (int32_t i = 0; i < pKey->scopeCount; ++i) {
    const SScopeInstanceId* pScope = taosArrayGet(pLineage->pScopes, i);
    if (pScope == NULL) return TSDB_CODE_INVALID_PARA;
    pKey->scopes[i].layerIndex = pScope->layerIndex;
    pKey->scopes[i].triggerType = pScope->triggerType;
    pKey->scopes[i].openingTs = pScope->openingTs;
    pKey->scopes[i].nativeDiscriminator = pScope->nativeDiscriminator;
  }
  return TSDB_CODE_SUCCESS;
}

static void tCleanupStreamAncestorContextIndex(SStreamAncestorContextIndex* pIndex) {
  if (pIndex == NULL) return;
  tSimpleHashCleanup(pIndex->pParams);
  tSimpleHashCleanup(pIndex->pLineages);
  tSimpleHashCleanup(pIndex->pReadBindings);
  memset(pIndex, 0, sizeof(*pIndex));
}

static int32_t tInitStreamAncestorContextIndex(int32_t paramCount, int32_t bindingCount,
                                               SStreamAncestorContextIndex* pIndex) {
  if (pIndex == NULL) return TSDB_CODE_INVALID_PARA;
  memset(pIndex, 0, sizeof(*pIndex));
  pIndex->pParams = tSimpleHashInit(paramCount, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY));
  pIndex->pLineages = tSimpleHashInit(paramCount, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY));
  pIndex->pReadBindings = tSimpleHashInit(bindingCount, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY));
  if (pIndex->pParams == NULL || pIndex->pLineages == NULL || pIndex->pReadBindings == NULL) {
    int32_t code = terrno;
    tCleanupStreamAncestorContextIndex(pIndex);
    return code;
  }
  return TSDB_CODE_SUCCESS;
}

typedef enum {
  STREAM_ANCESTOR_SNAPSHOT_SLIDING = 0,
  STREAM_ANCESTOR_SNAPSHOT_WINDOW = 1,
} EStreamAncestorSnapshotRepresentation;

static int32_t tClassifyAncestorSnapshot(const SWindowAncestorSnapshot*         pSnapshot,
                                         EStreamAncestorSnapshotRepresentation* pRepresentation) {
  if (pSnapshot == NULL || pRepresentation == NULL) return TSDB_CODE_INVALID_PARA;
  const int64_t slidingMask = PLACE_HOLDER_PREV_TS | PLACE_HOLDER_CURRENT_TS | PLACE_HOLDER_NEXT_TS;
  const int64_t windowMask = PLACE_HOLDER_WSTART | PLACE_HOLDER_WEND | PLACE_HOLDER_PREV_WSTART |
                             PLACE_HOLDER_PREV_WEND | PLACE_HOLDER_WDURATION | PLACE_HOLDER_WROWNUM;
  const int64_t allowedMask = slidingMask | windowMask;
  if ((pSnapshot->placeholderMask & ~allowedMask) != 0) return TSDB_CODE_INVALID_PARA;

  const bool hasSliding = (pSnapshot->placeholderMask & slidingMask) != 0;
  const bool hasWindow = (pSnapshot->placeholderMask & windowMask) != 0;
  if (hasSliding && (hasWindow || pSnapshot->triggerType != WINDOW_TYPE_INTERVAL)) {
    return TSDB_CODE_INVALID_PARA;
  }
  *pRepresentation = hasSliding ? STREAM_ANCESTOR_SNAPSHOT_SLIDING : STREAM_ANCESTOR_SNAPSHOT_WINDOW;
  return TSDB_CODE_SUCCESS;
}

static int32_t tValidateAncestorParamContext(const SStreamAncestorParamContext* pParam) {
  if (pParam == NULL || pParam->paramIndex < 0 || !tIsAncestorWindowType(pParam->leafIdentity.triggerType)) {
    return TSDB_CODE_INVALID_PARA;
  }
  int32_t code = tValidateWindowLineage(&pParam->leafIdentity.lineage, true);
  if (code != TSDB_CODE_SUCCESS) return code;
  if (pParam->pSnapshots == NULL || pParam->pSnapshots->elemSize != sizeof(SWindowAncestorSnapshot)) {
    return TSDB_CODE_INVALID_PARA;
  }
  const int32_t lineageCount = taosArrayGetSize(pParam->leafIdentity.lineage.pScopes);
  if (taosArrayGetSize(pParam->pSnapshots) != lineageCount) return TSDB_CODE_INVALID_PARA;
  for (int32_t i = 0; i < lineageCount; ++i) {
    const SScopeInstanceId*        pScope = taosArrayGet(pParam->leafIdentity.lineage.pScopes, i);
    const SWindowAncestorSnapshot* pSnapshot = taosArrayGet(pParam->pSnapshots, i);
    if (pSnapshot == NULL || pSnapshot->layerIndex != i || pSnapshot->layerIndex != pScope->layerIndex ||
        pSnapshot->triggerType != pScope->triggerType) {
      return TSDB_CODE_INVALID_PARA;
    }
    EStreamAncestorSnapshotRepresentation representation = STREAM_ANCESTOR_SNAPSHOT_WINDOW;
    if (tClassifyAncestorSnapshot(pSnapshot, &representation) != TSDB_CODE_SUCCESS) return TSDB_CODE_INVALID_PARA;
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t tBuildStreamAncestorContextIndex(const SStreamAncestorContext* pContext,
                                                SStreamAncestorContextIndex*  pIndex) {
  if (pContext == NULL || pContext->pParamContexts == NULL ||
      pContext->pParamContexts->elemSize != sizeof(SStreamAncestorParamContext) ||
      taosArrayGetSize(pContext->pParamContexts) <= 0) {
    return TSDB_CODE_INVALID_PARA;
  }
  if (pContext->pReadScopeBindings != NULL &&
      pContext->pReadScopeBindings->elemSize != sizeof(SStreamReadScopeBinding)) {
    return TSDB_CODE_INVALID_PARA;
  }

  const int32_t paramCount = taosArrayGetSize(pContext->pParamContexts);
  const int32_t bindingCount = taosArrayGetSize(pContext->pReadScopeBindings);
  int32_t       code = tInitStreamAncestorContextIndex(paramCount, bindingCount, pIndex);
  if (code != TSDB_CODE_SUCCESS) return code;

  for (int32_t i = 0; i < paramCount; ++i) {
    const SStreamAncestorParamContext* pParam = taosArrayGet(pContext->pParamContexts, i);
    code = tValidateAncestorParamContext(pParam);
    if (code != TSDB_CODE_SUCCESS) goto _exit;

    const SStreamContextParamKey paramKey = tMakeStreamContextParamKey(pParam->leafIdentity.gid, pParam->paramIndex);
    if (tSimpleHashGet(pIndex->pParams, &paramKey, sizeof(paramKey)) != NULL) {
      code = TSDB_CODE_INVALID_PARA;
      goto _exit;
    }
    TAOS_CHECK_GOTO(tSimpleHashPut(pIndex->pParams, &paramKey, sizeof(paramKey), &i, sizeof(i)), NULL, _exit);

    SStreamContextLineageKey lineageKey = {0};
    TAOS_CHECK_GOTO(tMakeStreamContextLineageKey(pParam->leafIdentity.gid, &pParam->leafIdentity.lineage, &lineageKey),
                    NULL, _exit);
    int32_t* pLineageCount = tSimpleHashGet(pIndex->pLineages, &lineageKey, sizeof(lineageKey));
    if (pLineageCount == NULL) {
      const int32_t one = 1;
      TAOS_CHECK_GOTO(tSimpleHashPut(pIndex->pLineages, &lineageKey, sizeof(lineageKey), &one, sizeof(one)), NULL,
                      _exit);
    } else {
      ++*pLineageCount;
    }
  }

  for (int32_t i = 0; i < bindingCount; ++i) {
    const SStreamReadScopeBinding* pBinding = taosArrayGet(pContext->pReadScopeBindings, i);
    if (pBinding == NULL || pBinding->readInfoIndex < 0 ||
        tValidateWindowLineage(&pBinding->scope.lineage, true) != TSDB_CODE_SUCCESS) {
      code = TSDB_CODE_INVALID_PARA;
      goto _exit;
    }

    const SStreamContextReadKey readKey = tMakeStreamContextReadKey(pBinding->vgId, pBinding->readInfoIndex);
    if (tSimpleHashGet(pIndex->pReadBindings, &readKey, sizeof(readKey)) != NULL) {
      code = TSDB_CODE_INVALID_PARA;
      goto _exit;
    }
    TAOS_CHECK_GOTO(tSimpleHashPut(pIndex->pReadBindings, &readKey, sizeof(readKey), &i, sizeof(i)), NULL, _exit);

    SStreamContextLineageKey lineageKey = {0};
    TAOS_CHECK_GOTO(tMakeStreamContextLineageKey(pBinding->scope.gid, &pBinding->scope.lineage, &lineageKey), NULL,
                    _exit);
    if (tSimpleHashGet(pIndex->pLineages, &lineageKey, sizeof(lineageKey)) == NULL) {
      code = TSDB_CODE_INVALID_PARA;
      goto _exit;
    }
  }

  return TSDB_CODE_SUCCESS;

_exit:
  tCleanupStreamAncestorContextIndex(pIndex);
  return code;
}

int32_t tPrepareStreamAncestorParamIndex(SStreamAncestorContext* pContext) {
  if (pContext == NULL) return TSDB_CODE_INVALID_PARA;
  if (pContext->pParamIndex != NULL) return TSDB_CODE_SUCCESS;

  SStreamAncestorContextIndex index = {0};
  int32_t                     code = tBuildStreamAncestorContextIndex(pContext, &index);
  if (code == TSDB_CODE_SUCCESS) {
    pContext->pParamIndex = index.pParams;
    index.pParams = NULL;
  }
  tCleanupStreamAncestorContextIndex(&index);
  return code;
}

int32_t tLookupStreamAncestorParam(const SStreamAncestorContext* pContext, int64_t gid, int32_t paramIndex,
                                   const SStreamAncestorParamContext** ppParam) {
  if (ppParam == NULL) return TSDB_CODE_INVALID_PARA;
  *ppParam = NULL;
  if (pContext == NULL || pContext->pParamContexts == NULL || paramIndex < 0) return TSDB_CODE_INVALID_PARA;

  if (pContext->pParamIndex != NULL) {
    const SStreamContextParamKey key = tMakeStreamContextParamKey(gid, paramIndex);
    const int32_t*               pIndex = tSimpleHashGet(pContext->pParamIndex, &key, sizeof(key));
    if (pIndex == NULL || *pIndex < 0 || *pIndex >= taosArrayGetSize(pContext->pParamContexts)) {
      return TSDB_CODE_INVALID_PARA;
    }
    const SStreamAncestorParamContext* pMatch = taosArrayGet(pContext->pParamContexts, *pIndex);
    if (pMatch == NULL || pMatch->leafIdentity.gid != gid || pMatch->paramIndex != paramIndex) {
      return TSDB_CODE_INVALID_PARA;
    }
    *ppParam = pMatch;
    return TSDB_CODE_SUCCESS;
  }

  for (int32_t i = 0; i < taosArrayGetSize(pContext->pParamContexts); ++i) {
    const SStreamAncestorParamContext* pMatch = taosArrayGet(pContext->pParamContexts, i);
    if (pMatch != NULL && pMatch->leafIdentity.gid == gid && pMatch->paramIndex == paramIndex) {
      if (*ppParam != NULL) {
        *ppParam = NULL;
        return TSDB_CODE_INVALID_PARA;
      }
      *ppParam = pMatch;
    }
  }
  return *ppParam == NULL ? TSDB_CODE_INVALID_PARA : TSDB_CODE_SUCCESS;
}

static int32_t tValidateStreamAncestorContext(const SStreamAncestorContext* pContext) {
  SStreamAncestorContextIndex index = {0};
  int32_t                     code = tBuildStreamAncestorContextIndex(pContext, &index);
  tCleanupStreamAncestorContextIndex(&index);
  return code;
}

static const SStreamContextPolicyEntry* tFindStreamContextPolicyEntry(const SStreamContextPolicy* pPolicy, int64_t gid,
                                                                      int32_t paramIndex) {
  int32_t low = 0;
  int32_t high = taosArrayGetSize(pPolicy == NULL ? NULL : pPolicy->pEntries) - 1;
  while (low <= high) {
    const int32_t                    mid = low + (high - low) / 2;
    const SStreamContextPolicyEntry* pEntry = taosArrayGet(pPolicy->pEntries, mid);
    if (pEntry == NULL) return NULL;
    if (pEntry->gid == gid && pEntry->paramIndex == paramIndex) return pEntry;
    if (pEntry->gid < gid || (pEntry->gid == gid && pEntry->paramIndex < paramIndex)) {
      low = mid + 1;
    } else {
      high = mid - 1;
    }
  }
  return NULL;
}

int32_t tAdmitStreamContext(const SStreamContextPolicy* pPolicy, const SStreamAncestorContext* pContext,
                            bool requiresContextPolicy) {
  if (!requiresContextPolicy) {
    return pPolicy == NULL && pContext == NULL ? TSDB_CODE_SUCCESS : TSDB_CODE_INVALID_PARA;
  }
  int32_t code = tValidateStreamContextPolicy(pPolicy);
  if (code != TSDB_CODE_SUCCESS) return code;

  int32_t ancestorCount = 0;
  for (int32_t i = 0; i < taosArrayGetSize(pPolicy->pEntries); ++i) {
    const SStreamContextPolicyEntry* pEntry = taosArrayGet(pPolicy->pEntries, i);
    if (pEntry->contextPolicy == STREAM_CONTEXT_POLICY_ANCESTOR) ++ancestorCount;
  }

  if (ancestorCount == 0) return pContext == NULL ? TSDB_CODE_SUCCESS : TSDB_CODE_INVALID_PARA;

  SStreamAncestorContextIndex index = {0};
  code = tBuildStreamAncestorContextIndex(pContext, &index);
  if (code != TSDB_CODE_SUCCESS) return code;
  if (taosArrayGetSize(pContext->pParamContexts) != ancestorCount) {
    code = TSDB_CODE_INVALID_PARA;
    goto _exit;
  }
  for (int32_t i = 0; i < taosArrayGetSize(pPolicy->pEntries); ++i) {
    const SStreamContextPolicyEntry* pEntry = taosArrayGet(pPolicy->pEntries, i);
    if (pEntry->contextPolicy != STREAM_CONTEXT_POLICY_ANCESTOR) continue;
    const SStreamContextParamKey paramKey = tMakeStreamContextParamKey(pEntry->gid, pEntry->paramIndex);
    if (tSimpleHashGet(index.pParams, &paramKey, sizeof(paramKey)) == NULL) {
      code = TSDB_CODE_INVALID_PARA;
      goto _exit;
    }
  }
  for (int32_t i = 0; i < taosArrayGetSize(pContext->pParamContexts); ++i) {
    const SStreamAncestorParamContext* pParam = taosArrayGet(pContext->pParamContexts, i);
    const SStreamContextPolicyEntry*   pEntry =
        tFindStreamContextPolicyEntry(pPolicy, pParam->leafIdentity.gid, pParam->paramIndex);
    if (pEntry == NULL || pEntry->contextPolicy != STREAM_CONTEXT_POLICY_ANCESTOR) {
      code = TSDB_CODE_INVALID_PARA;
      goto _exit;
    }
  }

_exit:
  tCleanupStreamAncestorContextIndex(&index);
  return code;
}

static int32_t tEncodeWindowLineage(SEncoder* pEncoder, const SWindowLineage* pLineage) {
  int32_t       code = TSDB_CODE_SUCCESS;
  int32_t       lino = 0;
  const int32_t count = taosArrayGetSize(pLineage->pScopes);
  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, count));
  for (int32_t i = 0; i < count; ++i) {
    const SScopeInstanceId* pScope = taosArrayGet(pLineage->pScopes, i);
    TAOS_CHECK_EXIT(tEncodeI32(pEncoder, pScope->layerIndex));
    TAOS_CHECK_EXIT(tEncodeI8(pEncoder, pScope->triggerType));
    TAOS_CHECK_EXIT(tEncodeI64(pEncoder, pScope->openingTs));
    TAOS_CHECK_EXIT(tEncodeI64(pEncoder, pScope->nativeDiscriminator));
  }
_exit:
  return code;
}

static int32_t tEncodeAncestorSnapshot(SEncoder* pEncoder, const SWindowAncestorSnapshot* pSnapshot) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  EStreamAncestorSnapshotRepresentation representation = STREAM_ANCESTOR_SNAPSHOT_WINDOW;
  TAOS_CHECK_EXIT(tClassifyAncestorSnapshot(pSnapshot, &representation));
  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, pSnapshot->layerIndex));
  TAOS_CHECK_EXIT(tEncodeI8(pEncoder, pSnapshot->triggerType));
  TAOS_CHECK_EXIT(tEncodeI64(pEncoder, pSnapshot->placeholderMask));
  if (representation == STREAM_ANCESTOR_SNAPSHOT_SLIDING) {
    TAOS_CHECK_EXIT(tEncodeI64(pEncoder, pSnapshot->values.sliding.prevTs));
    TAOS_CHECK_EXIT(tEncodeI64(pEncoder, pSnapshot->values.sliding.currentTs));
    TAOS_CHECK_EXIT(tEncodeI64(pEncoder, pSnapshot->values.sliding.nextTs));
  } else {
    TAOS_CHECK_EXIT(tEncodeI64(pEncoder, pSnapshot->values.window.start));
    TAOS_CHECK_EXIT(tEncodeI64(pEncoder, pSnapshot->values.window.end));
    TAOS_CHECK_EXIT(tEncodeI64(pEncoder, pSnapshot->values.window.duration));
    TAOS_CHECK_EXIT(tEncodeI64(pEncoder, pSnapshot->values.window.rownum));
    if (pSnapshot->placeholderMask & (PLACE_HOLDER_PREV_WSTART | PLACE_HOLDER_PREV_WEND)) {
      TAOS_CHECK_EXIT(tEncodeI8(pEncoder, pSnapshot->values.window.hasPrevWindow ? 1 : 0));
      if (pSnapshot->values.window.hasPrevWindow) {
        TAOS_CHECK_EXIT(tEncodeI64(pEncoder, pSnapshot->values.window.prevStart));
        TAOS_CHECK_EXIT(tEncodeI64(pEncoder, pSnapshot->values.window.prevEnd));
      }
    }
  }
_exit:
  return code;
}

int32_t tEncodeStreamAncestorContext(SEncoder* pEncoder, const SStreamAncestorContext* pContext) {
  if (pEncoder == NULL) return TSDB_CODE_INVALID_PARA;
  int32_t code = tValidateStreamAncestorContext(pContext);
  int32_t lino = 0;
  if (code != TSDB_CODE_SUCCESS) return code;
  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, STREAM_ANCESTOR_CONTEXT_VERSION));
  const int32_t paramCount = taosArrayGetSize(pContext->pParamContexts);
  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, paramCount));
  for (int32_t i = 0; i < paramCount; ++i) {
    const SStreamAncestorParamContext* pParam = taosArrayGet(pContext->pParamContexts, i);
    TAOS_CHECK_EXIT(tEncodeI32(pEncoder, pParam->paramIndex));
    TAOS_CHECK_EXIT(tEncodeI64(pEncoder, pParam->leafIdentity.gid));
    TAOS_CHECK_EXIT(tEncodeWindowLineage(pEncoder, &pParam->leafIdentity.lineage));
    TAOS_CHECK_EXIT(tEncodeI8(pEncoder, pParam->leafIdentity.triggerType));
    TAOS_CHECK_EXIT(tEncodeI64(pEncoder, pParam->leafIdentity.openingTs));
    TAOS_CHECK_EXIT(tEncodeI64(pEncoder, pParam->leafIdentity.nativeDiscriminator));
    const int32_t snapshotCount = taosArrayGetSize(pParam->pSnapshots);
    TAOS_CHECK_EXIT(tEncodeI32(pEncoder, snapshotCount));
    for (int32_t j = 0; j < snapshotCount; ++j) {
      TAOS_CHECK_EXIT(tEncodeAncestorSnapshot(pEncoder, taosArrayGet(pParam->pSnapshots, j)));
    }
  }
  const int32_t bindingCount = taosArrayGetSize(pContext->pReadScopeBindings);
  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, bindingCount));
  for (int32_t i = 0; i < bindingCount; ++i) {
    const SStreamReadScopeBinding* pBinding = taosArrayGet(pContext->pReadScopeBindings, i);
    TAOS_CHECK_EXIT(tEncodeI32(pEncoder, pBinding->vgId));
    TAOS_CHECK_EXIT(tEncodeI32(pEncoder, pBinding->readInfoIndex));
    TAOS_CHECK_EXIT(tEncodeI64(pEncoder, pBinding->scope.gid));
    TAOS_CHECK_EXIT(tEncodeWindowLineage(pEncoder, &pBinding->scope.lineage));
  }
_exit:
  return code;
}

static int32_t tDecodeAncestorCount(SDecoder* pDecoder, uint32_t minimumBytes, int32_t* pCount) {
  int32_t code = tDecodeI32(pDecoder, pCount);
  if (code != TSDB_CODE_SUCCESS) return code;
  if (*pCount < 0 || (minimumBytes > 0 && (uint32_t)*pCount > TD_CODER_REMAIN_CAPACITY(pDecoder) / minimumBytes)) {
    return TSDB_CODE_INVALID_MSG;
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t tDecodeWindowLineage(SDecoder* pDecoder, SWindowLineage* pLineage) {
  int32_t count = 0;
  int32_t code = tDecodeAncestorCount(pDecoder, sizeof(int32_t) + sizeof(int8_t) + sizeof(int64_t) * 2, &count);
  int32_t lino = 0;
  if (code != TSDB_CODE_SUCCESS || count >= STREAM_WINDOW_MAX_LAYERS) {
    return code == TSDB_CODE_SUCCESS ? TSDB_CODE_INVALID_MSG : code;
  }
  if (count > 0) {
    pLineage->pScopes = taosArrayInit(count, sizeof(SScopeInstanceId));
    QUERY_CHECK_NULL(pLineage->pScopes, code, lino, _exit, terrno);
  }
  for (int32_t i = 0; i < count; ++i) {
    SScopeInstanceId scope = {0};
    TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &scope.layerIndex));
    TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &scope.triggerType));
    TAOS_CHECK_EXIT(tDecodeI64(pDecoder, &scope.openingTs));
    TAOS_CHECK_EXIT(tDecodeI64(pDecoder, &scope.nativeDiscriminator));
    QUERY_CHECK_NULL(taosArrayPush(pLineage->pScopes, &scope), code, lino, _exit, terrno);
  }
_exit:
  return code;
}

static int32_t tDecodeAncestorSnapshot(SDecoder* pDecoder, SWindowAncestorSnapshot* pSnapshot) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &pSnapshot->layerIndex));
  TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &pSnapshot->triggerType));
  TAOS_CHECK_EXIT(tDecodeI64(pDecoder, &pSnapshot->placeholderMask));
  EStreamAncestorSnapshotRepresentation representation = STREAM_ANCESTOR_SNAPSHOT_WINDOW;
  TAOS_CHECK_EXIT(tClassifyAncestorSnapshot(pSnapshot, &representation));
  if (representation == STREAM_ANCESTOR_SNAPSHOT_SLIDING) {
    TAOS_CHECK_EXIT(tDecodeI64(pDecoder, &pSnapshot->values.sliding.prevTs));
    TAOS_CHECK_EXIT(tDecodeI64(pDecoder, &pSnapshot->values.sliding.currentTs));
    TAOS_CHECK_EXIT(tDecodeI64(pDecoder, &pSnapshot->values.sliding.nextTs));
  } else {
    TAOS_CHECK_EXIT(tDecodeI64(pDecoder, &pSnapshot->values.window.start));
    TAOS_CHECK_EXIT(tDecodeI64(pDecoder, &pSnapshot->values.window.end));
    TAOS_CHECK_EXIT(tDecodeI64(pDecoder, &pSnapshot->values.window.duration));
    TAOS_CHECK_EXIT(tDecodeI64(pDecoder, &pSnapshot->values.window.rownum));
    if (pSnapshot->placeholderMask & (PLACE_HOLDER_PREV_WSTART | PLACE_HOLDER_PREV_WEND)) {
      int8_t hasPrevWindow = 0;
      TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &hasPrevWindow));
      if (hasPrevWindow != 0 && hasPrevWindow != 1) {
        code = TSDB_CODE_INVALID_MSG;
        goto _exit;
      }
      pSnapshot->values.window.hasPrevWindow = hasPrevWindow != 0;
      if (pSnapshot->values.window.hasPrevWindow) {
        TAOS_CHECK_EXIT(tDecodeI64(pDecoder, &pSnapshot->values.window.prevStart));
        TAOS_CHECK_EXIT(tDecodeI64(pDecoder, &pSnapshot->values.window.prevEnd));
      }
    }
  }
_exit:
  return code;
}

static int32_t tDecodeStreamAncestorContextImpl(SDecoder* pDecoder, SStreamAncestorContext** ppContext,
                                                SArray** ppParamRefs, SArray** ppBindingRefs) {
  if (ppContext == NULL) return TSDB_CODE_INVALID_PARA;
  *ppContext = NULL;
  if (ppParamRefs != NULL) *ppParamRefs = NULL;
  if (ppBindingRefs != NULL) *ppBindingRefs = NULL;
  if (pDecoder == NULL) return TSDB_CODE_INVALID_PARA;
  int32_t version = 0;
  int32_t code = tDecodeI32(pDecoder, &version);
  int32_t lino = 0;
  if (code != TSDB_CODE_SUCCESS || version != STREAM_ANCESTOR_CONTEXT_VERSION) {
    return code == TSDB_CODE_SUCCESS ? TSDB_CODE_INVALID_MSG : code;
  }
  SStreamAncestorContext* pContext = taosMemoryCalloc(1, sizeof(*pContext));
  QUERY_CHECK_NULL(pContext, code, lino, _exit, terrno);

  int32_t paramCount = 0;
  TAOS_CHECK_EXIT(tDecodeAncestorCount(pDecoder, sizeof(int32_t) + sizeof(int64_t), &paramCount));
  QUERY_CHECK_CONDITION(paramCount > 0, code, lino, _exit, TSDB_CODE_INVALID_MSG);
  pContext->pParamContexts = taosArrayInit(paramCount, sizeof(SStreamAncestorParamContext));
  QUERY_CHECK_NULL(pContext->pParamContexts, code, lino, _exit, terrno);
  if (ppParamRefs != NULL) *ppParamRefs = taosArrayInit(paramCount, sizeof(SStreamContextEntryRef));
  for (int32_t i = 0; i < paramCount; ++i) {
    const int32_t               start = pDecoder->pos;
    SStreamAncestorParamContext param = {0};
    TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &param.paramIndex));
    TAOS_CHECK_EXIT(tDecodeI64(pDecoder, &param.leafIdentity.gid));
    code = tDecodeWindowLineage(pDecoder, &param.leafIdentity.lineage);
    if (code != TSDB_CODE_SUCCESS) {
      tDestroyAncestorParamContext(&param);
      goto _exit;
    }
    code = tDecodeI8(pDecoder, &param.leafIdentity.triggerType);
    if (code == TSDB_CODE_SUCCESS) code = tDecodeI64(pDecoder, &param.leafIdentity.openingTs);
    if (code == TSDB_CODE_SUCCESS) code = tDecodeI64(pDecoder, &param.leafIdentity.nativeDiscriminator);
    int32_t snapshotCount = 0;
    if (code == TSDB_CODE_SUCCESS)
      code = tDecodeAncestorCount(pDecoder, sizeof(int32_t) + sizeof(int8_t), &snapshotCount);
    if (code == TSDB_CODE_SUCCESS && snapshotCount > 0) {
      param.pSnapshots = taosArrayInit(snapshotCount, sizeof(SWindowAncestorSnapshot));
      if (param.pSnapshots == NULL) code = terrno;
    }
    for (int32_t j = 0; code == TSDB_CODE_SUCCESS && j < snapshotCount; ++j) {
      SWindowAncestorSnapshot snapshot = {0};
      code = tDecodeAncestorSnapshot(pDecoder, &snapshot);
      if (code == TSDB_CODE_SUCCESS && taosArrayPush(param.pSnapshots, &snapshot) == NULL) code = terrno;
    }
    if (code != TSDB_CODE_SUCCESS || taosArrayPush(pContext->pParamContexts, &param) == NULL) {
      if (code == TSDB_CODE_SUCCESS) code = terrno;
      tDestroyAncestorParamContext(&param);
      goto _exit;
    }
    tRecordStreamContextEntry(ppParamRefs, start, pDecoder->pos);
  }

  int32_t bindingCount = 0;
  TAOS_CHECK_EXIT(tDecodeAncestorCount(pDecoder, sizeof(int32_t) * 2 + sizeof(int64_t), &bindingCount));
  if (bindingCount > 0) {
    pContext->pReadScopeBindings = taosArrayInit(bindingCount, sizeof(SStreamReadScopeBinding));
    QUERY_CHECK_NULL(pContext->pReadScopeBindings, code, lino, _exit, terrno);
  }
  if (ppBindingRefs != NULL)
    *ppBindingRefs = taosArrayInit(bindingCount == 0 ? 1 : bindingCount, sizeof(SStreamContextEntryRef));
  for (int32_t i = 0; i < bindingCount; ++i) {
    const int32_t           start = pDecoder->pos;
    SStreamReadScopeBinding binding = {0};
    code = tDecodeI32(pDecoder, &binding.vgId);
    if (code == TSDB_CODE_SUCCESS) code = tDecodeI32(pDecoder, &binding.readInfoIndex);
    if (code == TSDB_CODE_SUCCESS) code = tDecodeI64(pDecoder, &binding.scope.gid);
    if (code == TSDB_CODE_SUCCESS) code = tDecodeWindowLineage(pDecoder, &binding.scope.lineage);
    if (code != TSDB_CODE_SUCCESS || taosArrayPush(pContext->pReadScopeBindings, &binding) == NULL) {
      if (code == TSDB_CODE_SUCCESS) code = terrno;
      tDestroyReadScopeBinding(&binding);
      goto _exit;
    }
    tRecordStreamContextEntry(ppBindingRefs, start, pDecoder->pos);
  }
  TAOS_CHECK_EXIT(tPrepareStreamAncestorParamIndex(pContext));
  *ppContext = pContext;
  pContext = NULL;

_exit:
  if (code != TSDB_CODE_SUCCESS) {
    if (ppParamRefs != NULL) {
      taosArrayDestroy(*ppParamRefs);
      *ppParamRefs = NULL;
    }
    if (ppBindingRefs != NULL) {
      taosArrayDestroy(*ppBindingRefs);
      *ppBindingRefs = NULL;
    }
  }
  tDestroyStreamAncestorContext(&pContext);
  return code;
}

int32_t tDecodeStreamAncestorContext(SDecoder* pDecoder, SStreamAncestorContext** ppContext) {
  return tDecodeStreamAncestorContextImpl(pDecoder, ppContext, NULL, NULL);
}

int32_t tDecodeStreamAncestorContextWithOffsets(SDecoder* pDecoder, SStreamAncestorContext** ppContext,
                                                SArray** ppParamRefs, SArray** ppBindingRefs) {
  if (ppParamRefs == NULL || ppBindingRefs == NULL) return TSDB_CODE_INVALID_PARA;
  return tDecodeStreamAncestorContextImpl(pDecoder, ppContext, ppParamRefs, ppBindingRefs);
}

int32_t tCloneStreamAncestorContext(const SStreamAncestorContext* pSrc, SStreamAncestorContext** ppDst) {
  if (ppDst == NULL) return TSDB_CODE_INVALID_PARA;
  *ppDst = NULL;
  int32_t code = tValidateStreamAncestorContext(pSrc);
  if (code != TSDB_CODE_SUCCESS) return code;
  SEncoder sizer = {0};
  tEncoderInit(&sizer, NULL, 0);
  code = tEncodeStreamAncestorContext(&sizer, pSrc);
  const int32_t size = sizer.pos;
  tEncoderClear(&sizer);
  if (code != TSDB_CODE_SUCCESS) return code;
  void* pBuffer = taosMemoryMalloc(size);
  if (pBuffer == NULL) return terrno;
  SEncoder encoder = {0};
  tEncoderInit(&encoder, pBuffer, size);
  code = tEncodeStreamAncestorContext(&encoder, pSrc);
  tEncoderClear(&encoder);
  if (code == TSDB_CODE_SUCCESS) {
    SDecoder decoder = {0};
    tDecoderInit(&decoder, pBuffer, size);
    code = tDecodeStreamAncestorContext(&decoder, ppDst);
    if (code == TSDB_CODE_SUCCESS && !tDecodeIsEnd(&decoder)) code = TSDB_CODE_INVALID_MSG;
    tDecoderClear(&decoder);
  }
  if (code != TSDB_CODE_SUCCESS) tDestroyStreamAncestorContext(ppDst);
  taosMemoryFree(pBuffer);
  return code;
}

int32_t tProjectStreamAncestorContext(const SStreamAncestorContext* pSrc, int64_t gid, int32_t srcParamIndex,
                                      int32_t dstParamIndex, SStreamAncestorContext** ppDst) {
  if (ppDst == NULL) return TSDB_CODE_INVALID_PARA;
  *ppDst = NULL;
  if (dstParamIndex < 0) return TSDB_CODE_INVALID_PARA;
  int32_t code = tValidateStreamAncestorContext(pSrc);
  if (code != TSDB_CODE_SUCCESS) return code;
  const SStreamAncestorParamContext* pMatch = NULL;
  const int32_t                      paramCount = taosArrayGetSize(pSrc->pParamContexts);
  for (int32_t i = 0; i < paramCount; ++i) {
    const SStreamAncestorParamContext* pParam = taosArrayGet(pSrc->pParamContexts, i);
    if (pParam->leafIdentity.gid == gid && pParam->paramIndex == srcParamIndex) {
      if (pMatch != NULL) return TSDB_CODE_INVALID_PARA;
      pMatch = pParam;
    }
  }
  if (pMatch == NULL) return TSDB_CODE_INVALID_PARA;

  SStreamAncestorContext selected = {0};
  selected.pParamContexts = taosArrayInit(1, sizeof(SStreamAncestorParamContext));
  if (selected.pParamContexts == NULL) return terrno;
  SStreamAncestorParamContext projectedParam = *pMatch;
  projectedParam.paramIndex = dstParamIndex;
  if (taosArrayPush(selected.pParamContexts, &projectedParam) == NULL) {
    taosArrayDestroy(selected.pParamContexts);
    return terrno;
  }
  const int32_t bindingCount = taosArrayGetSize(pSrc->pReadScopeBindings);
  for (int32_t i = 0; i < bindingCount; ++i) {
    const SStreamReadScopeBinding* pBinding = taosArrayGet(pSrc->pReadScopeBindings, i);
    if (pBinding->scope.gid == gid && tWindowLineageEqual(&pBinding->scope.lineage, &pMatch->leafIdentity.lineage)) {
      if (selected.pReadScopeBindings == NULL) {
        selected.pReadScopeBindings = taosArrayInit(1, sizeof(SStreamReadScopeBinding));
        if (selected.pReadScopeBindings == NULL) {
          taosArrayDestroy(selected.pParamContexts);
          return terrno;
        }
      }
      if (taosArrayPush(selected.pReadScopeBindings, pBinding) == NULL) {
        taosArrayDestroy(selected.pParamContexts);
        taosArrayDestroy(selected.pReadScopeBindings);
        return terrno;
      }
    }
  }
  code = tCloneStreamAncestorContext(&selected, ppDst);
  taosArrayDestroy(selected.pParamContexts);
  taosArrayDestroy(selected.pReadScopeBindings);
  return code;
}

static const SStreamAncestorParamContext* tFindAncestorParamContext(const SStreamAncestorContext* pContext, int64_t gid,
                                                                    int32_t paramIndex) {
  for (int32_t i = 0; i < taosArrayGetSize(pContext == NULL ? NULL : pContext->pParamContexts); ++i) {
    const SStreamAncestorParamContext* pParam = taosArrayGet(pContext->pParamContexts, i);
    if (pParam->leafIdentity.gid == gid && pParam->paramIndex == paramIndex) return pParam;
  }
  return NULL;
}

static const SStreamReadScopeBinding* tFindFetchReadBinding(const SStreamRuntimeFuncInfo* pInfo,
                                                            int32_t                       readInfoIndex) {
  int32_t sourceReadInfoIndex = readInfoIndex;
  if (pInfo->curGrpRead != NULL && pInfo->pGroupReadInfos != NULL) {
    SArray** ppNodeReads = tSimpleHashGet(pInfo->pGroupReadInfos, &pInfo->curNodeId, sizeof(pInfo->curNodeId));
    if (ppNodeReads == NULL || *ppNodeReads == NULL) return NULL;
    int32_t projectedIndex = 0;
    sourceReadInfoIndex = -1;
    for (int32_t i = 0; i < taosArrayGetSize(*ppNodeReads); ++i) {
      const SSTriggerGroupReadInfo* pRead = taosArrayGet(*ppNodeReads, i);
      if (pRead == NULL) continue;
      if (projectedIndex++ == readInfoIndex) {
        sourceReadInfoIndex = i;
        break;
      }
    }
    if (sourceReadInfoIndex < 0) return NULL;
  }
  for (int32_t i = 0;
       i < taosArrayGetSize(pInfo->pAncestorContext == NULL ? NULL : pInfo->pAncestorContext->pReadScopeBindings);
       ++i) {
    const SStreamReadScopeBinding* pBinding = taosArrayGet(pInfo->pAncestorContext->pReadScopeBindings, i);
    if (pBinding->vgId == pInfo->curNodeId && pBinding->readInfoIndex == sourceReadInfoIndex) return pBinding;
  }
  return NULL;
}

static bool tReadBindingMatchesParam(const SStreamReadScopeBinding*     pBinding,
                                     const SStreamAncestorParamContext* pParam) {
  return pBinding != NULL && pParam != NULL && pBinding->scope.gid == pParam->leafIdentity.gid &&
         tWindowLineageEqual(&pBinding->scope.lineage, &pParam->leafIdentity.lineage);
}

static const SStreamAncestorParamContext* tGetIndexedAncestorParamContext(const SStreamAncestorContext*      pContext,
                                                                          const SStreamAncestorContextIndex* pIndex,
                                                                          int64_t gid, int32_t paramIndex) {
  const SStreamContextParamKey key = tMakeStreamContextParamKey(gid, paramIndex);
  const int32_t*               pArrayIndex = tSimpleHashGet(pIndex->pParams, &key, sizeof(key));
  return pArrayIndex == NULL ? NULL : taosArrayGet(pContext->pParamContexts, *pArrayIndex);
}

typedef struct SStreamCalcContextGroupBuilder {
  int64_t                gid;
  SStreamContextPolicy   policy;
  SStreamAncestorContext context;
} SStreamCalcContextGroupBuilder;

static void tCleanupStreamCalcContextGroupBuilder(void* pValue) {
  SStreamCalcContextGroupBuilder* pBuilder = pValue;
  if (pBuilder == NULL) return;
  taosArrayDestroy(pBuilder->policy.pEntries);
  taosArrayDestroy(pBuilder->context.pParamContexts);
  taosArrayDestroy(pBuilder->context.pReadScopeBindings);
  memset(pBuilder, 0, sizeof(*pBuilder));
}

static void tDestroyStreamCalcContextGroupView(void* pValue) {
  SStreamCalcContextGroupView* pView = pValue;
  if (pView == NULL) return;
  tDestroyStreamContextPolicy(&pView->pContextPolicy);
  tDestroyStreamAncestorContext(&pView->pAncestorContext);
}

void tDestroyStreamCalcContextGroupViews(SArray** ppViews) {
  if (ppViews == NULL || *ppViews == NULL) return;
  taosArrayDestroyEx(*ppViews, tDestroyStreamCalcContextGroupView);
  *ppViews = NULL;
}

static int32_t tAppendStreamCalcContextGroupBuilder(SArray* pBuilders, SSHashObj* pGroupIndex,
                                                    const SStreamContextPolicyEntry* pEntry,
                                                    SStreamCalcContextGroupBuilder** ppBuilder) {
  int32_t                        code = TSDB_CODE_SUCCESS;
  int32_t                        lino = 0;
  SStreamCalcContextGroupBuilder builder = {.gid = pEntry->gid};
  builder.policy.pEntries = taosArrayInit(1, sizeof(SStreamContextPolicyEntry));
  QUERY_CHECK_NULL(builder.policy.pEntries, code, lino, _exit, terrno);
  QUERY_CHECK_NULL(taosArrayPush(pBuilders, &builder), code, lino, _exit, terrno);
  builder.policy.pEntries = NULL;

  int32_t builderIndex = taosArrayGetSize(pBuilders) - 1;
  TAOS_CHECK_EXIT(tSimpleHashPut(pGroupIndex, &pEntry->gid, sizeof(pEntry->gid), &builderIndex, sizeof(builderIndex)));
  *ppBuilder = taosArrayGet(pBuilders, builderIndex);

_exit:
  taosArrayDestroy(builder.policy.pEntries);
  return code;
}

int32_t tProjectStreamCalcContextForAllGroups(const SStreamContextPolicy*   pPolicy,
                                              const SStreamAncestorContext* pContext, SArray** ppViews) {
  if (ppViews == NULL) return TSDB_CODE_INVALID_PARA;
  *ppViews = NULL;
  if (pPolicy == NULL && pContext == NULL) {
    *ppViews = taosArrayInit(1, sizeof(SStreamCalcContextGroupView));
    return *ppViews == NULL ? terrno : TSDB_CODE_SUCCESS;
  }

  int32_t code = tAdmitStreamContext(pPolicy, pContext, true);
  if (code != TSDB_CODE_SUCCESS) return code;

  int32_t                     lino = 0;
  SArray*                     pBuilders = NULL;
  SSHashObj*                  pGroupIndex = NULL;
  SStreamAncestorContextIndex contextIndex = {0};
  const int32_t               policyCount = taosArrayGetSize(pPolicy->pEntries);
  pBuilders = taosArrayInit(TMAX(policyCount, 1), sizeof(SStreamCalcContextGroupBuilder));
  QUERY_CHECK_NULL(pBuilders, code, lino, _exit, terrno);
  pGroupIndex = tSimpleHashInit(TMAX(policyCount, 1), taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT));
  QUERY_CHECK_NULL(pGroupIndex, code, lino, _exit, terrno);
  *ppViews = taosArrayInit(TMAX(policyCount, 1), sizeof(SStreamCalcContextGroupView));
  QUERY_CHECK_NULL(*ppViews, code, lino, _exit, terrno);
  if (pContext != NULL) {
    TAOS_CHECK_EXIT(tBuildStreamAncestorContextIndex(pContext, &contextIndex));
  }

  SStreamCalcContextGroupBuilder* pBuilder = NULL;
  for (int32_t i = 0; i < policyCount; ++i) {
    const SStreamContextPolicyEntry* pEntry = taosArrayGet(pPolicy->pEntries, i);
    QUERY_CHECK_NULL(pEntry, code, lino, _exit, TSDB_CODE_INVALID_PARA);
    if (pBuilder == NULL || pBuilder->gid != pEntry->gid) {
      TAOS_CHECK_EXIT(tAppendStreamCalcContextGroupBuilder(pBuilders, pGroupIndex, pEntry, &pBuilder));
      QUERY_CHECK_NULL(pBuilder, code, lino, _exit, terrno);
    }
    QUERY_CHECK_NULL(taosArrayPush(pBuilder->policy.pEntries, pEntry), code, lino, _exit, terrno);

    if (pEntry->contextPolicy == STREAM_CONTEXT_POLICY_ANCESTOR) {
      const SStreamAncestorParamContext* pParam =
          tGetIndexedAncestorParamContext(pContext, &contextIndex, pEntry->gid, pEntry->paramIndex);
      QUERY_CHECK_NULL(pParam, code, lino, _exit, TSDB_CODE_INVALID_PARA);
      if (pBuilder->context.pParamContexts == NULL) {
        pBuilder->context.pParamContexts = taosArrayInit(1, sizeof(SStreamAncestorParamContext));
        QUERY_CHECK_NULL(pBuilder->context.pParamContexts, code, lino, _exit, terrno);
      }
      QUERY_CHECK_NULL(taosArrayPush(pBuilder->context.pParamContexts, pParam), code, lino, _exit, terrno);
    }
  }

  for (int32_t i = 0; i < taosArrayGetSize(pContext == NULL ? NULL : pContext->pReadScopeBindings); ++i) {
    const SStreamReadScopeBinding* pBinding = taosArrayGet(pContext->pReadScopeBindings, i);
    QUERY_CHECK_NULL(pBinding, code, lino, _exit, TSDB_CODE_INVALID_PARA);
    const int32_t* pBuilderIndex = tSimpleHashGet(pGroupIndex, &pBinding->scope.gid, sizeof(pBinding->scope.gid));
    QUERY_CHECK_NULL(pBuilderIndex, code, lino, _exit, TSDB_CODE_INVALID_PARA);
    pBuilder = taosArrayGet(pBuilders, *pBuilderIndex);
    QUERY_CHECK_NULL(pBuilder, code, lino, _exit, TSDB_CODE_INVALID_PARA);

    bool matches = false;
    for (int32_t j = 0; j < taosArrayGetSize(pBuilder->context.pParamContexts); ++j) {
      if (tReadBindingMatchesParam(pBinding, taosArrayGet(pBuilder->context.pParamContexts, j))) {
        matches = true;
        break;
      }
    }
    QUERY_CHECK_CONDITION(matches, code, lino, _exit, TSDB_CODE_INVALID_PARA);
    if (pBuilder->context.pReadScopeBindings == NULL) {
      pBuilder->context.pReadScopeBindings = taosArrayInit(1, sizeof(SStreamReadScopeBinding));
      QUERY_CHECK_NULL(pBuilder->context.pReadScopeBindings, code, lino, _exit, terrno);
    }
    QUERY_CHECK_NULL(taosArrayPush(pBuilder->context.pReadScopeBindings, pBinding), code, lino, _exit, terrno);
  }

  for (int32_t i = 0; i < taosArrayGetSize(pBuilders); ++i) {
    pBuilder = taosArrayGet(pBuilders, i);
    QUERY_CHECK_NULL(pBuilder, code, lino, _exit, TSDB_CODE_INVALID_PARA);
    SStreamCalcContextGroupView view = {.gid = pBuilder->gid};
    code = tCloneStreamContextPolicy(&pBuilder->policy, &view.pContextPolicy);
    if (code == TSDB_CODE_SUCCESS && pBuilder->context.pParamContexts != NULL) {
      code = tCloneStreamAncestorContext(&pBuilder->context, &view.pAncestorContext);
    }
    if (code == TSDB_CODE_SUCCESS) {
      code = tAdmitStreamContext(view.pContextPolicy, view.pAncestorContext, true);
    }
    if (code == TSDB_CODE_SUCCESS && taosArrayPush(*ppViews, &view) == NULL) {
      code = terrno;
    }
    if (code != TSDB_CODE_SUCCESS) {
      tDestroyStreamCalcContextGroupView(&view);
      lino = __LINE__;
      goto _exit;
    }
  }

_exit:
  tCleanupStreamAncestorContextIndex(&contextIndex);
  tSimpleHashCleanup(pGroupIndex);
  taosArrayDestroyEx(pBuilders, tCleanupStreamCalcContextGroupBuilder);
  if (code != TSDB_CODE_SUCCESS) {
    tDestroyStreamCalcContextGroupViews(ppViews);
  }
  return code;
}

int32_t tProjectStreamCalcContextForGroup(const SStreamContextPolicy* pPolicy, const SStreamAncestorContext* pContext,
                                          int64_t gid, SStreamContextPolicy** ppPolicy,
                                          SStreamAncestorContext** ppContext) {
  if (ppPolicy == NULL || ppContext == NULL) return TSDB_CODE_INVALID_PARA;
  *ppPolicy = NULL;
  *ppContext = NULL;
  if (pPolicy == NULL && pContext == NULL) return TSDB_CODE_SUCCESS;

  int32_t code = tAdmitStreamContext(pPolicy, pContext, true);
  if (code != TSDB_CODE_SUCCESS) return code;

  SStreamContextPolicy        selectedPolicy = {0};
  SStreamAncestorContext      selectedContext = {0};
  SStreamAncestorContextIndex contextIndex = {0};
  const int32_t               policyCount = taosArrayGetSize(pPolicy->pEntries);
  selectedPolicy.pEntries = taosArrayInit(policyCount, sizeof(SStreamContextPolicyEntry));
  if (selectedPolicy.pEntries == NULL) return terrno;

  int32_t ancestorCount = 0;
  for (int32_t i = 0; i < policyCount; ++i) {
    const SStreamContextPolicyEntry* pEntry = taosArrayGet(pPolicy->pEntries, i);
    if (pEntry->gid != gid) continue;
    if (taosArrayPush(selectedPolicy.pEntries, pEntry) == NULL) {
      code = terrno;
      goto _exit;
    }
    if (pEntry->contextPolicy == STREAM_CONTEXT_POLICY_ANCESTOR) ++ancestorCount;
  }
  if (taosArrayGetSize(selectedPolicy.pEntries) == 0) {
    code = TSDB_CODE_INVALID_PARA;
    goto _exit;
  }

  if (ancestorCount > 0) {
    TAOS_CHECK_GOTO(tBuildStreamAncestorContextIndex(pContext, &contextIndex), NULL, _exit);
    selectedContext.pParamContexts = taosArrayInit(ancestorCount, sizeof(SStreamAncestorParamContext));
    if (selectedContext.pParamContexts == NULL) {
      code = terrno;
      goto _exit;
    }
    for (int32_t i = 0; i < taosArrayGetSize(selectedPolicy.pEntries); ++i) {
      const SStreamContextPolicyEntry* pEntry = taosArrayGet(selectedPolicy.pEntries, i);
      if (pEntry->contextPolicy != STREAM_CONTEXT_POLICY_ANCESTOR) continue;
      const SStreamAncestorParamContext* pParam =
          tGetIndexedAncestorParamContext(pContext, &contextIndex, gid, pEntry->paramIndex);
      if (pParam == NULL || taosArrayPush(selectedContext.pParamContexts, pParam) == NULL) {
        code = pParam == NULL ? TSDB_CODE_INVALID_PARA : terrno;
        goto _exit;
      }
    }

    const int32_t bindingCount = taosArrayGetSize(pContext->pReadScopeBindings);
    for (int32_t i = 0; i < bindingCount; ++i) {
      const SStreamReadScopeBinding* pBinding = taosArrayGet(pContext->pReadScopeBindings, i);
      if (pBinding->scope.gid != gid) continue;
      bool matches = false;
      for (int32_t j = 0; j < taosArrayGetSize(selectedContext.pParamContexts); ++j) {
        if (tReadBindingMatchesParam(pBinding, taosArrayGet(selectedContext.pParamContexts, j))) {
          matches = true;
          break;
        }
      }
      if (!matches) {
        code = TSDB_CODE_INVALID_PARA;
        goto _exit;
      }
      if (selectedContext.pReadScopeBindings == NULL) {
        selectedContext.pReadScopeBindings = taosArrayInit(1, sizeof(SStreamReadScopeBinding));
        if (selectedContext.pReadScopeBindings == NULL) {
          code = terrno;
          goto _exit;
        }
      }
      if (taosArrayPush(selectedContext.pReadScopeBindings, pBinding) == NULL) {
        code = terrno;
        goto _exit;
      }
    }
  }

  TAOS_CHECK_GOTO(tCloneStreamContextPolicy(&selectedPolicy, ppPolicy), NULL, _exit);
  if (ancestorCount > 0) {
    TAOS_CHECK_GOTO(tCloneStreamAncestorContext(&selectedContext, ppContext), NULL, _exit);
  }
  TAOS_CHECK_GOTO(tAdmitStreamContext(*ppPolicy, *ppContext, true), NULL, _exit);

_exit:
  tCleanupStreamAncestorContextIndex(&contextIndex);
  taosArrayDestroy(selectedPolicy.pEntries);
  taosArrayDestroy(selectedContext.pParamContexts);
  taosArrayDestroy(selectedContext.pReadScopeBindings);
  if (code != TSDB_CODE_SUCCESS) {
    tDestroyStreamContextPolicy(ppPolicy);
    tDestroyStreamAncestorContext(ppContext);
  }
  return code;
}

static bool tBindingSelectsAncestorParam(const SStreamRuntimeFuncInfo* pInfo, const SStreamContextPolicyEntry* pEntry) {
  const SStreamAncestorParamContext* pParam =
      tFindAncestorParamContext(pInfo->pAncestorContext, pEntry->gid, pEntry->paramIndex);
  if (pParam == NULL) return false;

  for (int32_t i = 0; i < taosArrayGetSize(pInfo->curGrpRead); ++i) {
    const SSTriggerGroupReadInfo*  pRead = taosArrayGet(pInfo->curGrpRead, i);
    const SStreamReadScopeBinding* pBinding = tFindFetchReadBinding(pInfo, i);
    if (pRead == NULL || pBinding == NULL || pBinding->scope.gid != pRead->gid ||
        !tReadBindingMatchesParam(pBinding, pParam)) {
      continue;
    }

    for (int32_t j = 0; j < taosArrayGetSize(pInfo->pContextPolicy->pEntries); ++j) {
      const SStreamContextPolicyEntry* pCandidate = taosArrayGet(pInfo->pContextPolicy->pEntries, j);
      if (pCandidate->contextPolicy != STREAM_CONTEXT_POLICY_ANCESTOR) continue;
      const SStreamAncestorParamContext* pCandidateParam =
          tFindAncestorParamContext(pInfo->pAncestorContext, pCandidate->gid, pCandidate->paramIndex);
      if (tReadBindingMatchesParam(pBinding, pCandidateParam)) return pCandidate == pEntry;
    }
  }
  return false;
}

static int32_t tValidateFetchBindingDependencies(const SStreamRuntimeFuncInfo* pInfo) {
  for (int32_t i = 0; i < taosArrayGetSize(pInfo->curGrpRead); ++i) {
    const SSTriggerGroupReadInfo*  pRead = taosArrayGet(pInfo->curGrpRead, i);
    const SStreamReadScopeBinding* pBinding = tFindFetchReadBinding(pInfo, i);
    if (pRead == NULL || pBinding == NULL || pBinding->scope.gid != pRead->gid) {
      return TSDB_CODE_INVALID_PARA;
    }
    bool hasDependency = false;
    for (int32_t j = 0; j < taosArrayGetSize(pInfo->pContextPolicy->pEntries); ++j) {
      const SStreamContextPolicyEntry* pEntry = taosArrayGet(pInfo->pContextPolicy->pEntries, j);
      if (pEntry->contextPolicy != STREAM_CONTEXT_POLICY_ANCESTOR) continue;
      const SStreamAncestorParamContext* pParam =
          tFindAncestorParamContext(pInfo->pAncestorContext, pEntry->gid, pEntry->paramIndex);
      if (tReadBindingMatchesParam(pBinding, pParam)) {
        hasDependency = true;
        break;
      }
    }
    if (!hasDependency) return TSDB_CODE_INVALID_PARA;
  }
  return TSDB_CODE_SUCCESS;
}

static const SStreamReadScopeBinding* tGetIndexedReadScopeBinding(const SStreamAncestorContext*      pContext,
                                                                  const SStreamAncestorContextIndex* pIndex,
                                                                  int32_t vgId, int32_t readInfoIndex) {
  const SStreamContextReadKey key = tMakeStreamContextReadKey(vgId, readInfoIndex);
  const int32_t*              pArrayIndex = tSimpleHashGet(pIndex->pReadBindings, &key, sizeof(key));
  return pArrayIndex == NULL ? NULL : taosArrayGet(pContext->pReadScopeBindings, *pArrayIndex);
}

static int32_t tMakeReadSegmentKey(int64_t gid, const SWindowLineage* pLineage, const SSTriggerCalcParam* pFirstParam,
                                   const SSTriggerCalcParam* pLastParam, SStreamContextReadSegmentKey* pKey) {
  if (pFirstParam == NULL || pLastParam == NULL || pKey == NULL) return TSDB_CODE_INVALID_PARA;
  memset(pKey, 0, sizeof(*pKey));
  int32_t code = tMakeStreamContextLineageKey(gid, pLineage, &pKey->lineage);
  if (code != TSDB_CODE_SUCCESS) return code;
  tCopySTriggerCalcParamValues(&pKey->firstParam, pFirstParam);
  tCopySTriggerCalcParamValues(&pKey->lastParam, pLastParam);
  return TSDB_CODE_SUCCESS;
}

static int32_t tAddReadSegment(SSHashObj* pSegments, int64_t gid, const SWindowLineage* pLineage, const SArray* pParams,
                               int32_t first, int32_t last) {
  SStreamContextReadSegmentKey key = {0};
  int32_t code = tMakeReadSegmentKey(gid, pLineage, taosArrayGet(pParams, first), taosArrayGet(pParams, last), &key);
  if (code != TSDB_CODE_SUCCESS) return code;
  const bool present = true;
  return tSimpleHashPut(pSegments, &key, sizeof(key), &present, sizeof(present));
}

static int32_t tBuildReadSegmentIndexes(SSHashObj* pGroupCalcInfos, const SStreamAncestorContext* pContext,
                                        const SStreamAncestorContextIndex* pContextIndex, SSHashObj** ppSegments,
                                        SSHashObj** ppAncestorGids) {
  *ppSegments = NULL;
  *ppAncestorGids = NULL;
  const int32_t contextCount = taosArrayGetSize(pContext->pParamContexts);
  SSHashObj*    pSegments = tSimpleHashInit(contextCount, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY));
  SSHashObj*    pAncestorGids = tSimpleHashInit(contextCount, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT));
  if (pSegments == NULL || pAncestorGids == NULL) {
    int32_t code = terrno;
    tSimpleHashCleanup(pSegments);
    tSimpleHashCleanup(pAncestorGids);
    return code;
  }

  int32_t    code = TSDB_CODE_SUCCESS;
  const bool present = true;
  for (int32_t i = 0; i < contextCount; ++i) {
    const SStreamAncestorParamContext* pParam = taosArrayGet(pContext->pParamContexts, i);
    code = tSimpleHashPut(pAncestorGids, &pParam->leafIdentity.gid, sizeof(pParam->leafIdentity.gid), &present,
                          sizeof(present));
    if (code != TSDB_CODE_SUCCESS) goto _exit;
  }

  int32_t iter = 0;
  void*   px = tSimpleHashIterate(pGroupCalcInfos, NULL, &iter);
  while (px != NULL) {
    const int64_t                 gid = *(int64_t*)tSimpleHashGetKey(px, NULL);
    const SSTriggerGroupCalcInfo* pCalcInfo = px;
    const SWindowLineage*         pLineage = NULL;
    int32_t                       first = -1;
    int32_t                       last = -1;
    for (int32_t i = 0; i <= taosArrayGetSize(pCalcInfo->pParams); ++i) {
      const SStreamAncestorParamContext* pParam = i < taosArrayGetSize(pCalcInfo->pParams)
                                                      ? tGetIndexedAncestorParamContext(pContext, pContextIndex, gid, i)
                                                      : NULL;
      if (pLineage != NULL && pParam != NULL && tWindowLineageEqual(pLineage, &pParam->leafIdentity.lineage)) {
        last = i;
        continue;
      }
      if (pLineage != NULL) {
        code = tAddReadSegment(pSegments, gid, pLineage, pCalcInfo->pParams, first, last);
        if (code != TSDB_CODE_SUCCESS) goto _exit;
      }
      pLineage = pParam == NULL ? NULL : &pParam->leafIdentity.lineage;
      first = pParam == NULL ? -1 : i;
      last = first;
    }
    px = tSimpleHashIterate(pGroupCalcInfos, px, &iter);
  }

  *ppSegments = pSegments;
  *ppAncestorGids = pAncestorGids;
  return TSDB_CODE_SUCCESS;

_exit:
  tSimpleHashCleanup(pSegments);
  tSimpleHashCleanup(pAncestorGids);
  return code;
}

static int32_t tValidateGroupReadBindings(SSHashObj* pGroupCalcInfos, SSHashObj* pGroupReadInfos,
                                          const SStreamAncestorContext* pContext) {
  const int32_t bindingCount = taosArrayGetSize(pContext == NULL ? NULL : pContext->pReadScopeBindings);
  if (pContext == NULL || pGroupReadInfos == NULL) {
    return bindingCount == 0 ? TSDB_CODE_SUCCESS : TSDB_CODE_INVALID_PARA;
  }
  if (pGroupCalcInfos == NULL) return TSDB_CODE_INVALID_PARA;

  SStreamAncestorContextIndex contextIndex = {0};
  SSHashObj*                  pSegments = NULL;
  SSHashObj*                  pAncestorGids = NULL;
  int32_t                     code = tBuildStreamAncestorContextIndex(pContext, &contextIndex);
  if (code != TSDB_CODE_SUCCESS) return code;
  code = tBuildReadSegmentIndexes(pGroupCalcInfos, pContext, &contextIndex, &pSegments, &pAncestorGids);
  if (code != TSDB_CODE_SUCCESS) goto _exit;

  int32_t expectedCount = 0;
  int32_t iter = 0;
  void*   px = tSimpleHashIterate(pGroupReadInfos, NULL, &iter);
  while (px != NULL) {
    const int32_t vgId = *(int32_t*)tSimpleHashGetKey(px, NULL);
    const SArray* pInfos = *(SArray**)px;
    for (int32_t i = 0; i < taosArrayGetSize(pInfos); ++i) {
      const SSTriggerGroupReadInfo* pRead = taosArrayGet(pInfos, i);
      if (pRead == NULL) {
        code = TSDB_CODE_INVALID_PARA;
        goto _exit;
      }
      if (tSimpleHashGet(pAncestorGids, &pRead->gid, sizeof(pRead->gid)) == NULL) continue;

      ++expectedCount;
      const SStreamContextReadKey readKey = tMakeStreamContextReadKey(vgId, i);
      const int32_t*              pBindingIndex = tSimpleHashGet(contextIndex.pReadBindings, &readKey, sizeof(readKey));
      const SStreamReadScopeBinding* pBinding =
          pBindingIndex == NULL ? NULL : taosArrayGet(pContext->pReadScopeBindings, *pBindingIndex);
      if (pBinding == NULL || pBinding->scope.gid != pRead->gid) {
        code = TSDB_CODE_INVALID_PARA;
        goto _exit;
      }
      SStreamContextReadSegmentKey segmentKey = {0};
      code = tMakeReadSegmentKey(pBinding->scope.gid, &pBinding->scope.lineage, &pRead->firstParam, &pRead->lastParam,
                                 &segmentKey);
      if (code != TSDB_CODE_SUCCESS || tSimpleHashGet(pSegments, &segmentKey, sizeof(segmentKey)) == NULL) {
        code = TSDB_CODE_INVALID_PARA;
        goto _exit;
      }
    }
    px = tSimpleHashIterate(pGroupReadInfos, px, &iter);
  }
  code = expectedCount == bindingCount ? TSDB_CODE_SUCCESS : TSDB_CODE_INVALID_PARA;

_exit:
  tCleanupStreamAncestorContextIndex(&contextIndex);
  tSimpleHashCleanup(pSegments);
  tSimpleHashCleanup(pAncestorGids);
  return code;
}

static bool tFetchPolicyEntrySelected(const SStreamRuntimeFuncInfo* pInfo, const SStreamContextPolicyEntry* pEntry,
                                      bool needStreamRtInfo, bool bindingOnly) {
  if (bindingOnly) {
    if (pEntry->contextPolicy != STREAM_CONTEXT_POLICY_ANCESTOR) return false;
    return tBindingSelectsAncestorParam(pInfo, pEntry);
  }
  if (pInfo->isMultiGroupCalc) {
    if (needStreamRtInfo) return true;
    return pEntry->gid == pInfo->groupId && pEntry->paramIndex == pInfo->curIdx;
  }
  if (pEntry->gid != pInfo->groupId) return false;
  return needStreamRtInfo || pEntry->paramIndex == pInfo->curIdx;
}

static int32_t tProjectFetchAncestorContext(const SStreamRuntimeFuncInfo* pInfo,
                                            const SStreamContextPolicy* pProjectedPolicy, bool filteredBindings,
                                            bool actualNodeOnly, SStreamAncestorContext** ppContext) {
  *ppContext = NULL;
  int32_t ancestorCount = 0;
  for (int32_t i = 0; i < taosArrayGetSize(pProjectedPolicy->pEntries); ++i) {
    const SStreamContextPolicyEntry* pEntry = taosArrayGet(pProjectedPolicy->pEntries, i);
    if (pEntry->contextPolicy == STREAM_CONTEXT_POLICY_ANCESTOR) ++ancestorCount;
  }
  if (ancestorCount == 0) return TSDB_CODE_SUCCESS;

  int32_t                     code = TSDB_CODE_SUCCESS;
  SStreamAncestorContext      selected = {0};
  SStreamAncestorContextIndex contextIndex = {0};
  SSHashObj*                  pSelectedLineages = NULL;
  code = tBuildStreamAncestorContextIndex(pInfo->pAncestorContext, &contextIndex);
  if (code != TSDB_CODE_SUCCESS) return code;
  pSelectedLineages = tSimpleHashInit(ancestorCount, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY));
  if (pSelectedLineages == NULL) {
    code = terrno;
    goto _exit;
  }
  selected.pParamContexts = taosArrayInit(ancestorCount, sizeof(SStreamAncestorParamContext));
  if (selected.pParamContexts == NULL) {
    code = terrno;
    goto _exit;
  }
  for (int32_t i = 0; i < taosArrayGetSize(pProjectedPolicy->pEntries); ++i) {
    const SStreamContextPolicyEntry* pEntry = taosArrayGet(pProjectedPolicy->pEntries, i);
    if (pEntry->contextPolicy != STREAM_CONTEXT_POLICY_ANCESTOR) continue;
    const SStreamAncestorParamContext* pParam =
        tGetIndexedAncestorParamContext(pInfo->pAncestorContext, &contextIndex, pEntry->gid, pEntry->paramIndex);
    if (pParam == NULL || taosArrayPush(selected.pParamContexts, pParam) == NULL) {
      code = pParam == NULL ? TSDB_CODE_INVALID_PARA : terrno;
      goto _exit;
    }
    SStreamContextLineageKey lineageKey = {0};
    code = tMakeStreamContextLineageKey(pParam->leafIdentity.gid, &pParam->leafIdentity.lineage, &lineageKey);
    if (code != TSDB_CODE_SUCCESS) goto _exit;
    const bool selectedLineage = true;
    code =
        tSimpleHashPut(pSelectedLineages, &lineageKey, sizeof(lineageKey), &selectedLineage, sizeof(selectedLineage));
    if (code != TSDB_CODE_SUCCESS) goto _exit;
  }

  if (pInfo->isMultiGroupCalc && filteredBindings) {
    selected.pReadScopeBindings = taosArrayInit(taosArrayGetSize(pInfo->curGrpRead), sizeof(SStreamReadScopeBinding));
    if (selected.pReadScopeBindings == NULL) {
      code = terrno;
      goto _exit;
    }
    for (int32_t i = 0; i < taosArrayGetSize(pInfo->curGrpRead); ++i) {
      const SSTriggerGroupReadInfo*  pRead = taosArrayGet(pInfo->curGrpRead, i);
      const SStreamReadScopeBinding* pMatch =
          tGetIndexedReadScopeBinding(pInfo->pAncestorContext, &contextIndex, pInfo->curNodeId, i);
      if (pRead == NULL || pMatch == NULL || pMatch->scope.gid != pRead->gid) {
        code = TSDB_CODE_INVALID_PARA;
        goto _exit;
      }
      SStreamContextLineageKey lineageKey = {0};
      code = tMakeStreamContextLineageKey(pMatch->scope.gid, &pMatch->scope.lineage, &lineageKey);
      if (code != TSDB_CODE_SUCCESS || tSimpleHashGet(pSelectedLineages, &lineageKey, sizeof(lineageKey)) == NULL) {
        if (code == TSDB_CODE_SUCCESS) code = TSDB_CODE_INVALID_PARA;
        goto _exit;
      }
      if (pMatch->vgId != pInfo->curNodeId || pMatch->readInfoIndex != i) {
        code = TSDB_CODE_INVALID_PARA;
        goto _exit;
      }
      SStreamReadScopeBinding projected = *pMatch;
      projected.readInfoIndex = i;
      if (taosArrayPush(selected.pReadScopeBindings, &projected) == NULL) {
        code = terrno;
        goto _exit;
      }
    }
  } else if (pInfo->isMultiGroupCalc && taosArrayGetSize(pInfo->pAncestorContext->pReadScopeBindings) > 0) {
    selected.pReadScopeBindings =
        taosArrayInit(taosArrayGetSize(pInfo->pAncestorContext->pReadScopeBindings), sizeof(SStreamReadScopeBinding));
    if (selected.pReadScopeBindings == NULL) {
      code = terrno;
      goto _exit;
    }
    for (int32_t i = 0; i < taosArrayGetSize(pInfo->pAncestorContext->pReadScopeBindings); ++i) {
      const SStreamReadScopeBinding* pBinding = taosArrayGet(pInfo->pAncestorContext->pReadScopeBindings, i);
      SStreamContextLineageKey       lineageKey = {0};
      code = tMakeStreamContextLineageKey(pBinding->scope.gid, &pBinding->scope.lineage, &lineageKey);
      if (code != TSDB_CODE_SUCCESS) goto _exit;
      if (tSimpleHashGet(pSelectedLineages, &lineageKey, sizeof(lineageKey)) != NULL &&
          (!actualNodeOnly || pInfo->curNodeId <= 0 || pBinding->vgId == pInfo->curNodeId)) {
        if (taosArrayPush(selected.pReadScopeBindings, pBinding) == NULL) {
          code = terrno;
          goto _exit;
        }
      }
    }
  }

  code = tCloneStreamAncestorContext(&selected, ppContext);

_exit:
  taosArrayDestroy(selected.pParamContexts);
  taosArrayDestroy(selected.pReadScopeBindings);
  tSimpleHashCleanup(pSelectedLineages);
  tCleanupStreamAncestorContextIndex(&contextIndex);
  return code;
}

int32_t tValidateStreamCalcContextForFetch(const SStreamRuntimeFuncInfo* pInfo, bool needStreamRtInfo,
                                           bool effectiveNeedStreamGrpInfo) {
  if (pInfo == NULL) return TSDB_CODE_SUCCESS;
  const bool requiresContextPolicy = BIT_FLAG_TEST_MASK(pInfo->addOptions, STREAM_OPTION_NESTED_WINDOW_PLAN);
  int32_t    code = tAdmitStreamContext(pInfo->pContextPolicy, pInfo->pAncestorContext, requiresContextPolicy);
  if (code != TSDB_CODE_SUCCESS) return code;
  if (!requiresContextPolicy) return TSDB_CODE_SUCCESS;

  if (!pInfo->isMultiGroupCalc) {
    const int32_t paramCount = taosArrayGetSize(pInfo->pStreamPesudoFuncVals);
    if (taosArrayGetSize(pInfo->pContextPolicy->pEntries) != paramCount) return TSDB_CODE_INVALID_PARA;
    for (int32_t i = 0; i < paramCount; ++i) {
      if (tFindStreamContextPolicyEntry(pInfo->pContextPolicy, pInfo->groupId, i) == NULL) {
        return TSDB_CODE_INVALID_PARA;
      }
    }
  } else if (pInfo->pGroupCalcInfos != NULL) {
    int32_t                 expectedCount = 0;
    int32_t                 iter = 0;
    SSTriggerGroupCalcInfo* pCalcInfo = tSimpleHashIterate(pInfo->pGroupCalcInfos, NULL, &iter);
    while (pCalcInfo != NULL) {
      int64_t* pGid = tSimpleHashGetKey(pCalcInfo, NULL);
      for (int32_t i = 0; i < taosArrayGetSize(pCalcInfo->pParams); ++i) {
        if (tFindStreamContextPolicyEntry(pInfo->pContextPolicy, *pGid, i) == NULL) {
          return TSDB_CODE_INVALID_PARA;
        }
        ++expectedCount;
      }
      pCalcInfo = tSimpleHashIterate(pInfo->pGroupCalcInfos, pCalcInfo, &iter);
    }
    if (taosArrayGetSize(pInfo->pContextPolicy->pEntries) != expectedCount) return TSDB_CODE_INVALID_PARA;
    if (needStreamRtInfo && !effectiveNeedStreamGrpInfo) {
      code = tValidateGroupReadBindings(pInfo->pGroupCalcInfos, pInfo->pGroupReadInfos, pInfo->pAncestorContext);
      if (code != TSDB_CODE_SUCCESS) return code;
    }
  }
  return TSDB_CODE_SUCCESS;
}

int32_t tValidateStreamDimensionReaderContext(const SStreamRuntimeFuncInfo* pInfo, bool requiresContextPolicy) {
  if (pInfo == NULL || !pInfo->isMultiGroupCalc || pInfo->pGroupCalcInfos == NULL ||
      tSimpleHashGetSize(pInfo->pGroupReadInfos) != 0 || taosArrayGetSize(pInfo->curGrpRead) != 0 ||
      taosArrayGetSize(pInfo->pAncestorContext == NULL ? NULL : pInfo->pAncestorContext->pReadScopeBindings) != 0) {
    return TSDB_CODE_INVALID_PARA;
  }
  int32_t code = tAdmitStreamContext(pInfo->pContextPolicy, pInfo->pAncestorContext, requiresContextPolicy);
  if (code != TSDB_CODE_SUCCESS) return code;
  SSTriggerCalcRequest request = {0};
  request.isMultiGroupCalc = true;
  request.pGroupCalcInfos = pInfo->pGroupCalcInfos;
  request.pGroupReadInfos = pInfo->pGroupReadInfos;
  request.pContextPolicy = pInfo->pContextPolicy;
  request.pAncestorContext = pInfo->pAncestorContext;
  code = tValidateSTriggerCalcRequest(&request);
  if (code != TSDB_CODE_SUCCESS || !requiresContextPolicy) return code;
  return tValidateSTriggerCalcRequestAncestorContext(&request, true);
}

int32_t tProjectStreamCalcContextForFetch(const SStreamRuntimeFuncInfo* pInfo, bool needStreamRtInfo,
                                          bool effectiveNeedStreamGrpInfo, SStreamContextPolicy** ppPolicy,
                                          SStreamAncestorContext** ppContext) {
  if (ppPolicy == NULL || ppContext == NULL) return TSDB_CODE_INVALID_PARA;
  *ppPolicy = NULL;
  *ppContext = NULL;
  int32_t code = tValidateStreamCalcContextForFetch(pInfo, needStreamRtInfo, effectiveNeedStreamGrpInfo);
  if (code != TSDB_CODE_SUCCESS || pInfo == NULL ||
      !BIT_FLAG_TEST_MASK(pInfo->addOptions, STREAM_OPTION_NESTED_WINDOW_PLAN)) {
    return code;
  }

  SStreamRuntimeFuncInfo  groupedInfo = {0};
  SStreamContextPolicy*   pProjectedPolicy = NULL;
  SStreamContextPolicy*   pGroupPolicy = NULL;
  SStreamAncestorContext* pGroupContext = NULL;
  if (pInfo->isMultiGroupCalc && !needStreamRtInfo) {
    code = tProjectStreamCalcContextForGroup(pInfo->pContextPolicy, pInfo->pAncestorContext, pInfo->groupId,
                                             &pGroupPolicy, &pGroupContext);
    if (code != TSDB_CODE_SUCCESS) return code;
    groupedInfo = *pInfo;
    groupedInfo.pContextPolicy = pGroupPolicy;
    groupedInfo.pAncestorContext = pGroupContext;
    pInfo = &groupedInfo;
  }

  const bool bindingOnly = false;
  if (pInfo->isMultiGroupCalc && needStreamRtInfo && effectiveNeedStreamGrpInfo && pInfo->curGrpRead != NULL) {
    if (!bindingOnly || pInfo->pGroupCalcInfos != NULL) {
      const int32_t readCount = taosArrayGetSize(pInfo->curGrpRead);
      if (readCount <= 0) {
        code = TSDB_CODE_INVALID_PARA;
        goto _exit;
      }
      for (int32_t i = 0; i < readCount; ++i) {
        const SSTriggerGroupReadInfo* pRead = taosArrayGet(pInfo->curGrpRead, i);
        if (pRead == NULL || tSimpleHashGet(pInfo->pGroupCalcInfos, &pRead->gid, sizeof(pRead->gid)) == NULL) {
          code = TSDB_CODE_INVALID_PARA;
          goto _exit;
        }
      }
    }
  }

  if (bindingOnly) {
    code = tValidateFetchBindingDependencies(pInfo);
    if (code != TSDB_CODE_SUCCESS) goto _exit;
  }

  pProjectedPolicy = taosMemoryCalloc(1, sizeof(*pProjectedPolicy));
  if (pProjectedPolicy == NULL) {
    code = terrno;
    goto _exit;
  }
  pProjectedPolicy->pEntries =
      taosArrayInit(taosArrayGetSize(pInfo->pContextPolicy->pEntries) + 1, sizeof(SStreamContextPolicyEntry));
  if (pProjectedPolicy->pEntries == NULL) {
    code = terrno;
    goto _exit;
  }
  for (int32_t i = 0; i < taosArrayGetSize(pInfo->pContextPolicy->pEntries); ++i) {
    const SStreamContextPolicyEntry* pEntry = taosArrayGet(pInfo->pContextPolicy->pEntries, i);
    if (tFetchPolicyEntrySelected(pInfo, pEntry, needStreamRtInfo, bindingOnly) &&
        taosArrayPush(pProjectedPolicy->pEntries, pEntry) == NULL) {
      code = terrno;
      goto _exit;
    }
  }
  TAOS_CHECK_GOTO(tValidateStreamContextPolicy(pProjectedPolicy), NULL, _exit);
  TAOS_CHECK_GOTO(
      tProjectFetchAncestorContext(pInfo, pProjectedPolicy, pInfo->isMultiGroupCalc && effectiveNeedStreamGrpInfo,
                                   pInfo->isMultiGroupCalc && !needStreamRtInfo, ppContext),
      NULL, _exit);
  if (pInfo->isMultiGroupCalc && !needStreamRtInfo) {
    const SStreamContextPolicyEntry* pEntry = taosArrayGet(pProjectedPolicy->pEntries, 0);
    if (taosArrayGetSize(pProjectedPolicy->pEntries) != 1 || pEntry == NULL || pEntry->gid != pInfo->groupId ||
        pEntry->paramIndex != pInfo->curIdx) {
      code = TSDB_CODE_INVALID_PARA;
      goto _exit;
    }
    const int32_t bindingCount = taosArrayGetSize(*ppContext == NULL ? NULL : (*ppContext)->pReadScopeBindings);
    if (pEntry->contextPolicy == STREAM_CONTEXT_POLICY_ANCESTOR && bindingCount != 1) {
      code = TSDB_CODE_INVALID_PARA;
      goto _exit;
    }
  }
  TAOS_CHECK_GOTO(tAdmitStreamContext(pProjectedPolicy, *ppContext, true), NULL, _exit);
  *ppPolicy = pProjectedPolicy;
  pProjectedPolicy = NULL;

_exit:
  if (code != TSDB_CODE_SUCCESS) tDestroyStreamAncestorContext(ppContext);
  tDestroyStreamContextPolicy(&pProjectedPolicy);
  tDestroyStreamContextPolicy(&pGroupPolicy);
  tDestroyStreamAncestorContext(&pGroupContext);
  return code;
}

int32_t tPrepareStreamReaderFetchView(const SStreamRuntimeFuncInfo* pSource, int32_t nodeId,
                                      SStreamReaderFetchView* pView) {
  if (pView == NULL) return TSDB_CODE_INVALID_PARA;
  memset(pView, 0, sizeof(*pView));
  if (pSource == NULL || !pSource->isMultiGroupCalc || pSource->pGroupCalcInfos == NULL ||
      pSource->pGroupReadInfos == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }

  SSTriggerCalcRequest sourceRequest = {0};
  sourceRequest.isMultiGroupCalc = true;
  sourceRequest.pGroupCalcInfos = pSource->pGroupCalcInfos;
  sourceRequest.pGroupReadInfos = pSource->pGroupReadInfos;
  sourceRequest.pContextPolicy = pSource->pContextPolicy;
  sourceRequest.pAncestorContext = pSource->pAncestorContext;
  int32_t code = tValidateSTriggerCalcRequest(&sourceRequest);
  if (code != TSDB_CODE_SUCCESS) return code;
  code = tValidateStreamCalcContextForFetch(pSource, true, false);
  if (code != TSDB_CODE_SUCCESS) return code;
  if (nodeId != pSource->curNodeId || pSource->curGrpRead == NULL || taosArrayGetSize(pSource->curGrpRead) <= 0) {
    return TSDB_CODE_INVALID_PARA;
  }

  pView->runtime = *pSource;
  pView->runtime.pGroupCalcInfos = NULL;
  pView->runtime.pGroupReadInfos = NULL;
  pView->runtime.pGroupCalcOrder = NULL;
  pView->runtime.curGrpCalc = NULL;
  pView->runtime.pContextPolicy = NULL;
  pView->runtime.pAncestorContext = NULL;
  pView->runtime.curGrpReadOwnership = STREAM_GRP_READ_BORROWED;

  const int32_t readCount = taosArrayGetSize(pSource->curGrpRead);
  pView->runtime.pGroupCalcInfos = tSimpleHashInit(readCount, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT));
  pView->runtime.pGroupReadInfos = tSimpleHashInit(1, taosGetDefaultHashFunction(TSDB_DATA_TYPE_INT));
  if (pView->runtime.pGroupCalcInfos == NULL || pView->runtime.pGroupReadInfos == NULL) {
    code = terrno;
    goto _exit;
  }
  for (int32_t i = 0; i < readCount; ++i) {
    const SSTriggerGroupReadInfo* pRead = taosArrayGet(pSource->curGrpRead, i);
    const SSTriggerGroupCalcInfo* pCalc =
        pRead == NULL ? NULL : tSimpleHashGet(pSource->pGroupCalcInfos, &pRead->gid, sizeof(pRead->gid));
    if (pCalc == NULL) {
      code = TSDB_CODE_INVALID_PARA;
      goto _exit;
    }
    if (tSimpleHashGet(pView->runtime.pGroupCalcInfos, &pRead->gid, sizeof(pRead->gid)) == NULL) {
      code = tSimpleHashPut(pView->runtime.pGroupCalcInfos, &pRead->gid, sizeof(pRead->gid), pCalc, sizeof(*pCalc));
      if (code != TSDB_CODE_SUCCESS) goto _exit;
    }
  }
  code = tSimpleHashPut(pView->runtime.pGroupReadInfos, &nodeId, sizeof(nodeId), &pSource->curGrpRead, POINTER_BYTES);
  if (code != TSDB_CODE_SUCCESS) goto _exit;

  if (pSource->pContextPolicy != NULL) {
    pView->policy.pEntries =
        taosArrayInit(taosArrayGetSize(pSource->pContextPolicy->pEntries), sizeof(SStreamContextPolicyEntry));
    if (pView->policy.pEntries == NULL) {
      code = terrno;
      goto _exit;
    }
    for (int32_t i = 0; i < taosArrayGetSize(pSource->pContextPolicy->pEntries); ++i) {
      const SStreamContextPolicyEntry* pEntry = taosArrayGet(pSource->pContextPolicy->pEntries, i);
      if (pEntry != NULL && tSimpleHashGet(pView->runtime.pGroupCalcInfos, &pEntry->gid, sizeof(pEntry->gid)) != NULL &&
          taosArrayPush(pView->policy.pEntries, pEntry) == NULL) {
        code = terrno;
        goto _exit;
      }
    }
    pView->runtime.pContextPolicy = &pView->policy;
  }

  if (pSource->pAncestorContext != NULL) {
    for (int32_t i = 0; i < taosArrayGetSize(pSource->pAncestorContext->pParamContexts); ++i) {
      const SStreamAncestorParamContext* pParam = taosArrayGet(pSource->pAncestorContext->pParamContexts, i);
      if (pParam == NULL || tSimpleHashGet(pView->runtime.pGroupCalcInfos, &pParam->leafIdentity.gid,
                                           sizeof(pParam->leafIdentity.gid)) == NULL) {
        continue;
      }
      if (pView->ancestor.pParamContexts == NULL) {
        pView->ancestor.pParamContexts = taosArrayInit(taosArrayGetSize(pSource->pAncestorContext->pParamContexts),
                                                       sizeof(SStreamAncestorParamContext));
        if (pView->ancestor.pParamContexts == NULL) {
          code = terrno;
          goto _exit;
        }
      }
      if (taosArrayPush(pView->ancestor.pParamContexts, pParam) == NULL) {
        code = terrno;
        goto _exit;
      }
    }
    for (int32_t i = 0; i < taosArrayGetSize(pSource->pAncestorContext->pReadScopeBindings); ++i) {
      const SStreamReadScopeBinding* pBinding = taosArrayGet(pSource->pAncestorContext->pReadScopeBindings, i);
      if (pBinding == NULL || pBinding->vgId != nodeId) continue;
      if (pView->ancestor.pReadScopeBindings == NULL) {
        pView->ancestor.pReadScopeBindings = taosArrayInit(readCount, sizeof(SStreamReadScopeBinding));
        if (pView->ancestor.pReadScopeBindings == NULL) {
          code = terrno;
          goto _exit;
        }
      }
      if (taosArrayPush(pView->ancestor.pReadScopeBindings, pBinding) == NULL) {
        code = terrno;
        goto _exit;
      }
    }
    if (pView->ancestor.pParamContexts != NULL) pView->runtime.pAncestorContext = &pView->ancestor;
  }

  SSTriggerCalcRequest viewRequest = {0};
  viewRequest.isMultiGroupCalc = true;
  viewRequest.pGroupCalcInfos = pView->runtime.pGroupCalcInfos;
  viewRequest.pGroupReadInfos = pView->runtime.pGroupReadInfos;
  viewRequest.pContextPolicy = pView->runtime.pContextPolicy;
  viewRequest.pAncestorContext = pView->runtime.pAncestorContext;
  code = tValidateSTriggerCalcRequest(&viewRequest);
  if (code == TSDB_CODE_SUCCESS) code = tValidateStreamCalcContextForFetch(&pView->runtime, true, false);

_exit:
  if (code != TSDB_CODE_SUCCESS) tClearStreamReaderFetchView(pView);
  return code;
}

void tClearStreamReaderFetchView(SStreamReaderFetchView* pView) {
  if (pView == NULL) return;
  if (pView->borrowedDimensionBatch) {
    memset(pView, 0, sizeof(*pView));
    return;
  }
  tSimpleHashCleanup(pView->runtime.pGroupCalcInfos);
  tSimpleHashCleanup(pView->runtime.pGroupReadInfos);
  taosArrayDestroy(pView->policy.pEntries);
  taosArrayDestroy(pView->ancestor.pParamContexts);
  taosArrayDestroy(pView->ancestor.pReadScopeBindings);
  memset(pView, 0, sizeof(*pView));
}

typedef struct {
  int32_t groupIndex;
  int32_t sourceIndex;
} SStreamFetchParamIndex;

typedef enum {
  STREAM_FETCH_SELECTION_GROUP,
  STREAM_FETCH_SELECTION_NODE,
  STREAM_FETCH_SELECTION_DIMENSION,
} EStreamFetchSelectionKind;

struct SStreamFetchContextSelection {
  const SStreamPreparedFetchContext* pPrepared;
  int32_t                            index;
  EStreamFetchSelectionKind          kind;
  int32_t                            policyCount;
  int32_t                            paramCount;
  int32_t                            bindingCount;
  int64_t                            contextBytes;
};

typedef struct {
  int64_t                      gid;
  int32_t                      policyStart;
  int32_t                      policyCount;
  int32_t                      paramStart;
  int32_t                      paramCount;
  SStreamFetchContextSelection selection;
} SStreamPreparedFetchGroup;

typedef struct {
  int32_t                      nodeId;
  SArray*                      pGroupIndices;
  SArray*                      pBindingIndices;
  SStreamFetchContextSelection selection;
} SStreamPreparedFetchNode;

struct SStreamPreparedFetchContext {
  const SStreamRuntimeFuncInfo* pSource;
  const SSHashObj*              pGroupCalcInfos;
  const SSHashObj*              pGroupReadInfos;
  const SStreamContextPolicy*   pPolicy;
  const SStreamAncestorContext* pAncestor;
  const SArray*                 pPolicyEntries;
  const SArray*                 pAncestorParams;
  const SArray*                 pBindings;
  const SStreamContextFrames*   pSourceFrames;
  const void*                   pSourceFrameData;
  int32_t                       sourceFrameSize;
  SStreamContextFrames*         pOwnedFrames;
  const SStreamContextFrames*   pFrames;
  SArray*                       pGroups;
  SArray*                       pNodes;
  SArray*                       pParamOrder;
  SStreamFetchContextSelection  dimensionSelection;
};

static int32_t tCompareStreamFetchParamIndex(const void* pLeft, const void* pRight) {
  const SStreamFetchParamIndex* pA = pLeft;
  const SStreamFetchParamIndex* pB = pRight;
  if (pA->groupIndex != pB->groupIndex) return pA->groupIndex < pB->groupIndex ? -1 : 1;
  return pA->sourceIndex < pB->sourceIndex ? -1 : pA->sourceIndex > pB->sourceIndex;
}

static int32_t tCompareStreamFetchInt(const void* pLeft, const void* pRight) {
  const int32_t a = *(const int32_t*)pLeft;
  const int32_t b = *(const int32_t*)pRight;
  return a < b ? -1 : a > b;
}

static int32_t tFindStreamFetchGroup(const SArray* pGroups, int64_t gid) {
  int32_t low = 0;
  int32_t high = taosArrayGetSize(pGroups);
  while (low < high) {
    const int32_t                    middle = low + (high - low) / 2;
    const SStreamPreparedFetchGroup* pGroup = taosArrayGet(pGroups, middle);
    if (pGroup->gid < gid)
      low = middle + 1;
    else
      high = middle;
  }
  const SStreamPreparedFetchGroup* pGroup = taosArrayGet(pGroups, low);
  return pGroup != NULL && pGroup->gid == gid ? low : -1;
}

static int32_t tEncodeStreamFetchSourceFrames(SEncoder* pEncoder, const SStreamRuntimeFuncInfo* pSource) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  TAOS_CHECK_EXIT(
      tStartEncodeStreamTailFrame(pEncoder, STREAM_CONTEXT_POLICY_FRAME_MAGIC, STREAM_CONTEXT_POLICY_FRAME_VERSION, 0));
  TAOS_CHECK_EXIT(tEncodeStreamContextPolicy(pEncoder, pSource->pContextPolicy));
  tEndEncodeStreamTailFrame(pEncoder);
  if (pSource->pAncestorContext != NULL) {
    TAOS_CHECK_EXIT(
        tStartEncodeStreamTailFrame(pEncoder, STREAM_ANCESTOR_FRAME_MAGIC, STREAM_ANCESTOR_FRAME_VERSION, 0));
    TAOS_CHECK_EXIT(tEncodeStreamAncestorContext(pEncoder, pSource->pAncestorContext));
    tEndEncodeStreamTailFrame(pEncoder);
  }
_exit:
  return code;
}

static int32_t tBuildStreamFetchSourceFrames(const SStreamRuntimeFuncInfo* pSource, SStreamContextFrames** ppFrames) {
  *ppFrames = NULL;
  int32_t  code = TSDB_CODE_SUCCESS;
  SEncoder sizer = {0};
  tEncoderInit(&sizer, NULL, 0);
  code = tEncodeStreamFetchSourceFrames(&sizer, pSource);
  const int32_t size = sizer.pos;
  tEncoderClear(&sizer);
  if (code != TSDB_CODE_SUCCESS) return code;
  SStreamContextFrames* pFrames = taosMemoryCalloc(1, sizeof(*pFrames));
  if (pFrames == NULL) return terrno;
  pFrames->size = size;
  pFrames->pData = taosMemoryMalloc(size);
  if (pFrames->pData == NULL) {
    code = terrno;
    goto _exit;
  }
  SEncoder encoder = {0};
  tEncoderInit(&encoder, pFrames->pData, size);
  code = tEncodeStreamFetchSourceFrames(&encoder, pSource);
  tEncoderClear(&encoder);
  if (code != TSDB_CODE_SUCCESS) goto _exit;

  SDecoder decoder = {0};
  tDecoderInit(&decoder, pFrames->pData, size);
  SStreamTailFrameDecoder frame = {0};
  SStreamContextPolicy*   pDecodedPolicy = NULL;
  SStreamAncestorContext* pDecodedAncestor = NULL;
  code = tDecodeNextStreamTailFrame(&decoder, &frame);
  if (code == TSDB_CODE_SUCCESS) {
    const int32_t payloadStart = (int32_t)(frame.payloadDecoder.data - decoder.data);
    code = tDecodeStreamContextPolicyWithOffsets(&frame.payloadDecoder, &pDecodedPolicy, &pFrames->pPolicyRefs);
    if (code == TSDB_CODE_SUCCESS)
      code = tFinishDecodeStreamTailFrame(&frame, true);
    else
      tFinishDecodeStreamTailFrame(&frame, false);
    tRebaseStreamContextRefs(&pFrames->pPolicyRefs, payloadStart, 0, decoder.pos, 0);
  }
  if (code == TSDB_CODE_SUCCESS && pSource->pAncestorContext != NULL) {
    const int32_t frameStart = decoder.pos;
    code = tDecodeNextStreamTailFrame(&decoder, &frame);
    if (code == TSDB_CODE_SUCCESS) {
      const int32_t payloadStart = (int32_t)(frame.payloadDecoder.data - decoder.data);
      code = tDecodeStreamAncestorContextWithOffsets(&frame.payloadDecoder, &pDecodedAncestor, &pFrames->pParamRefs,
                                                     &pFrames->pBindingRefs);
      if (code == TSDB_CODE_SUCCESS)
        code = tFinishDecodeStreamTailFrame(&frame, true);
      else
        tFinishDecodeStreamTailFrame(&frame, false);
      tRebaseStreamContextRefs(&pFrames->pParamRefs, payloadStart, frameStart, decoder.pos - frameStart, frameStart);
      tRebaseStreamContextRefs(&pFrames->pBindingRefs, payloadStart, frameStart, decoder.pos - frameStart, frameStart);
    }
  }
  tDestroyStreamContextPolicy(&pDecodedPolicy);
  tDestroyStreamAncestorContext(&pDecodedAncestor);
  tDecoderClear(&decoder);
  if (code == TSDB_CODE_SUCCESS &&
      (pFrames->pPolicyRefs == NULL ||
       (pSource->pAncestorContext != NULL && (pFrames->pParamRefs == NULL || pFrames->pBindingRefs == NULL)))) {
    code = terrno;
  }
  if (code == TSDB_CODE_SUCCESS) {
    pFrames->pContextPolicy = pSource->pContextPolicy;
    pFrames->pAncestorContext = pSource->pAncestorContext;
    *ppFrames = pFrames;
    return TSDB_CODE_SUCCESS;
  }
_exit:
  tDestroyStreamContextFrames(&pFrames);
  return code;
}

static int32_t tValidateStreamFetchRefs(const SArray* pRefs, int32_t count, int32_t frameSize) {
  if (pRefs == NULL || taosArrayGetSize(pRefs) != count || pRefs->elemSize != sizeof(SStreamContextEntryRef)) {
    return TSDB_CODE_INVALID_PARA;
  }
  for (int32_t i = 0; i < count; ++i) {
    const SStreamContextEntryRef* pRef = taosArrayGet(pRefs, i);
    if (pRef == NULL || pRef->offset < 0 || pRef->length < 0 || pRef->offset > frameSize ||
        pRef->length > frameSize - pRef->offset) {
      return TSDB_CODE_INVALID_PARA;
    }
  }
  return TSDB_CODE_SUCCESS;
}

static int64_t tSumStreamFetchRefs(const SArray* pRefs, int32_t start, int32_t count, const SArray* pOrder) {
  int64_t bytes = 0;
  for (int32_t i = 0; i < count; ++i) {
    int32_t index = start + i;
    if (pOrder != NULL) {
      const SStreamFetchParamIndex* pParam = taosArrayGet(pOrder, index);
      index = pParam->sourceIndex;
    }
    const SStreamContextEntryRef* pRef = taosArrayGet(pRefs, index);
    bytes += pRef->length;
  }
  return bytes;
}

static void tFinalizeStreamFetchSelection(SStreamFetchContextSelection* pSelection) {
  const SStreamPreparedFetchContext* pPrepared = pSelection->pPrepared;
  int64_t                            bytes = 12 + 8;
  if (pSelection->kind == STREAM_FETCH_SELECTION_NODE) {
    const SStreamPreparedFetchNode* pNode = taosArrayGet(pPrepared->pNodes, pSelection->index);
    for (int32_t i = 0; i < taosArrayGetSize(pNode->pGroupIndices); ++i) {
      const int32_t*                   pIndex = taosArrayGet(pNode->pGroupIndices, i);
      const SStreamPreparedFetchGroup* pGroup = taosArrayGet(pPrepared->pGroups, *pIndex);
      pSelection->policyCount += pGroup->policyCount;
      pSelection->paramCount += pGroup->paramCount;
      bytes += tSumStreamFetchRefs(pPrepared->pFrames->pPolicyRefs, pGroup->policyStart, pGroup->policyCount, NULL);
      bytes += tSumStreamFetchRefs(pPrepared->pFrames->pParamRefs, pGroup->paramStart, pGroup->paramCount,
                                   pPrepared->pParamOrder);
    }
    pSelection->bindingCount = taosArrayGetSize(pNode->pBindingIndices);
    for (int32_t i = 0; i < pSelection->bindingCount; ++i) {
      const int32_t*                pIndex = taosArrayGet(pNode->pBindingIndices, i);
      const SStreamContextEntryRef* pRef = taosArrayGet(pPrepared->pFrames->pBindingRefs, *pIndex);
      bytes += pRef->length;
    }
  } else if (pSelection->kind == STREAM_FETCH_SELECTION_GROUP) {
    const SStreamPreparedFetchGroup* pGroup = taosArrayGet(pPrepared->pGroups, pSelection->index);
    pSelection->policyCount = pGroup->policyCount;
    pSelection->paramCount = pGroup->paramCount;
    bytes += tSumStreamFetchRefs(pPrepared->pFrames->pPolicyRefs, pGroup->policyStart, pGroup->policyCount, NULL);
    bytes += tSumStreamFetchRefs(pPrepared->pFrames->pParamRefs, pGroup->paramStart, pGroup->paramCount,
                                 pPrepared->pParamOrder);
  } else if (pSelection->kind == STREAM_FETCH_SELECTION_DIMENSION) {
    pSelection->policyCount = taosArrayGetSize(pPrepared->pPolicyEntries);
    pSelection->paramCount = taosArrayGetSize(pPrepared->pAncestorParams);
    bytes += tSumStreamFetchRefs(pPrepared->pFrames->pPolicyRefs, 0, pSelection->policyCount, NULL);
    bytes += tSumStreamFetchRefs(pPrepared->pFrames->pParamRefs, 0, pSelection->paramCount, NULL);
  }
  if (pSelection->paramCount > 0) bytes += 12 + 12;
  pSelection->contextBytes = bytes;
}

void tDestroyStreamFetchContext(SStreamPreparedFetchContext** ppPrepared) {
  if (ppPrepared == NULL || *ppPrepared == NULL) return;
  SStreamPreparedFetchContext* pPrepared = *ppPrepared;
  for (int32_t i = 0; i < taosArrayGetSize(pPrepared->pNodes); ++i) {
    SStreamPreparedFetchNode* pNode = taosArrayGet(pPrepared->pNodes, i);
    taosArrayDestroy(pNode->pGroupIndices);
    taosArrayDestroy(pNode->pBindingIndices);
  }
  taosArrayDestroy(pPrepared->pGroups);
  taosArrayDestroy(pPrepared->pNodes);
  taosArrayDestroy(pPrepared->pParamOrder);
  tDestroyStreamContextFrames(&pPrepared->pOwnedFrames);
  taosMemoryFree(pPrepared);
  *ppPrepared = NULL;
}

int32_t tPrepareStreamFetchContext(const SStreamRuntimeFuncInfo* pSource, const SStreamContextFrames* pFrames,
                                   SStreamPreparedFetchContext** ppPrepared) {
  if (ppPrepared == NULL) return TSDB_CODE_INVALID_PARA;
  *ppPrepared = NULL;
  if (pSource == NULL || !pSource->isMultiGroupCalc || pSource->pGroupCalcInfos == NULL ||
      pSource->pGroupReadInfos == NULL || pSource->pContextPolicy == NULL ||
      !BIT_FLAG_TEST_MASK(pSource->addOptions, STREAM_OPTION_NESTED_WINDOW_PLAN)) {
    return TSDB_CODE_INVALID_PARA;
  }
  SSTriggerCalcRequest request = {0};
  request.isMultiGroupCalc = true;
  request.pGroupCalcInfos = pSource->pGroupCalcInfos;
  request.pGroupReadInfos = pSource->pGroupReadInfos;
  request.pContextPolicy = pSource->pContextPolicy;
  request.pAncestorContext = pSource->pAncestorContext;
  int32_t code = tValidateSTriggerCalcRequest(&request);
  if (code != TSDB_CODE_SUCCESS) return code;
  code = tValidateStreamCalcContextForFetch(pSource, true, false);
  if (code != TSDB_CODE_SUCCESS) return code;
  if (pFrames != NULL &&
      (pFrames->pContextPolicy != pSource->pContextPolicy || pFrames->pAncestorContext != pSource->pAncestorContext)) {
    return TSDB_CODE_INVALID_PARA;
  }

  SStreamPreparedFetchContext* pPrepared = taosMemoryCalloc(1, sizeof(*pPrepared));
  if (pPrepared == NULL) return terrno;
  pPrepared->pSource = pSource;
  pPrepared->pGroupCalcInfos = pSource->pGroupCalcInfos;
  pPrepared->pGroupReadInfos = pSource->pGroupReadInfos;
  pPrepared->pPolicy = pSource->pContextPolicy;
  pPrepared->pAncestor = pSource->pAncestorContext;
  pPrepared->pPolicyEntries = pSource->pContextPolicy->pEntries;
  pPrepared->pAncestorParams = pSource->pAncestorContext == NULL ? NULL : pSource->pAncestorContext->pParamContexts;
  pPrepared->pBindings = pSource->pAncestorContext == NULL ? NULL : pSource->pAncestorContext->pReadScopeBindings;
  pPrepared->pSourceFrames = pFrames;
  pPrepared->pSourceFrameData = pFrames == NULL ? NULL : pFrames->pData;
  pPrepared->sourceFrameSize = pFrames == NULL ? 0 : pFrames->size;
  const int32_t policyCount = taosArrayGetSize(pPrepared->pPolicyEntries);
  const int32_t paramCount = taosArrayGetSize(pPrepared->pAncestorParams);
  const int32_t bindingCount = taosArrayGetSize(pPrepared->pBindings);

  if (pFrames != NULL &&
      ((pFrames->pPolicyRefs != NULL &&
        tValidateStreamFetchRefs(pFrames->pPolicyRefs, policyCount, pFrames->size) != TSDB_CODE_SUCCESS) ||
       (pFrames->pParamRefs != NULL &&
        tValidateStreamFetchRefs(pFrames->pParamRefs, paramCount, pFrames->size) != TSDB_CODE_SUCCESS) ||
       (pFrames->pBindingRefs != NULL &&
        tValidateStreamFetchRefs(pFrames->pBindingRefs, bindingCount, pFrames->size) != TSDB_CODE_SUCCESS) ||
       (pFrames->pData == NULL &&
        (pFrames->pPolicyRefs != NULL || pFrames->pParamRefs != NULL || pFrames->pBindingRefs != NULL)))) {
    code = TSDB_CODE_INVALID_PARA;
    goto _exit;
  }
  if (pFrames != NULL && pFrames->pData != NULL && pFrames->pPolicyRefs != NULL &&
      (pPrepared->pAncestor == NULL || (pFrames->pParamRefs != NULL && pFrames->pBindingRefs != NULL))) {
    pPrepared->pFrames = pFrames;
  } else {
    code = tBuildStreamFetchSourceFrames(pSource, &pPrepared->pOwnedFrames);
    if (code != TSDB_CODE_SUCCESS) goto _exit;
    pPrepared->pFrames = pPrepared->pOwnedFrames;
  }

  pPrepared->pGroups = taosArrayInit(TMAX(policyCount, 1), sizeof(SStreamPreparedFetchGroup));
  pPrepared->pNodes =
      taosArrayInit(TMAX(tSimpleHashGetSize(pSource->pGroupReadInfos), 1), sizeof(SStreamPreparedFetchNode));
  pPrepared->pParamOrder = taosArrayInit(TMAX(paramCount, 1), sizeof(SStreamFetchParamIndex));
  if (pPrepared->pGroups == NULL || pPrepared->pNodes == NULL || pPrepared->pParamOrder == NULL) {
    code = terrno;
    goto _exit;
  }

  for (int32_t i = 0; i < policyCount; ++i) {
    const SStreamContextPolicyEntry* pEntry = taosArrayGet(pPrepared->pPolicyEntries, i);
    SStreamPreparedFetchGroup*       pGroup = taosArrayGetLast(pPrepared->pGroups);
    if (pGroup == NULL || pGroup->gid != pEntry->gid) {
      SStreamPreparedFetchGroup group = {.gid = pEntry->gid, .policyStart = i};
      if (taosArrayPush(pPrepared->pGroups, &group) == NULL) {
        code = terrno;
        goto _exit;
      }
      pGroup = taosArrayGetLast(pPrepared->pGroups);
    }
    ++pGroup->policyCount;
  }
  for (int32_t i = 0; i < paramCount; ++i) {
    const SStreamAncestorParamContext* pParam = taosArrayGet(pPrepared->pAncestorParams, i);
    const int32_t                      groupIndex = tFindStreamFetchGroup(pPrepared->pGroups, pParam->leafIdentity.gid);
    if (groupIndex < 0) {
      code = TSDB_CODE_INVALID_PARA;
      goto _exit;
    }
    SStreamFetchParamIndex entry = {.groupIndex = groupIndex, .sourceIndex = i};
    if (taosArrayPush(pPrepared->pParamOrder, &entry) == NULL) {
      code = terrno;
      goto _exit;
    }
  }
  taosArraySort(pPrepared->pParamOrder, tCompareStreamFetchParamIndex);
  for (int32_t i = 0; i < paramCount; ++i) {
    const SStreamFetchParamIndex* pEntry = taosArrayGet(pPrepared->pParamOrder, i);
    SStreamPreparedFetchGroup*    pGroup = taosArrayGet(pPrepared->pGroups, pEntry->groupIndex);
    if (pGroup->paramCount == 0) pGroup->paramStart = i;
    ++pGroup->paramCount;
  }

  int32_t iter = 0;
  void*   pReadSlot = tSimpleHashIterate(pSource->pGroupReadInfos, NULL, &iter);
  while (pReadSlot != NULL) {
    const int32_t*           pNodeId = tSimpleHashGetKey(pReadSlot, NULL);
    SArray*                  pReads = *(SArray**)pReadSlot;
    SStreamPreparedFetchNode node = {.nodeId = *pNodeId};
    node.pGroupIndices = taosArrayInit(TMAX(taosArrayGetSize(pReads), 1), sizeof(int32_t));
    if (node.pGroupIndices == NULL) {
      code = terrno;
      goto _exit;
    }
    for (int32_t i = 0; i < taosArrayGetSize(pReads); ++i) {
      const SSTriggerGroupReadInfo* pRead = taosArrayGet(pReads, i);
      const int32_t                 groupIndex = tFindStreamFetchGroup(pPrepared->pGroups, pRead->gid);
      if (groupIndex < 0) {
        taosArrayDestroy(node.pGroupIndices);
        code = TSDB_CODE_INVALID_PARA;
        goto _exit;
      }
      if (taosArrayPush(node.pGroupIndices, &groupIndex) == NULL) {
        taosArrayDestroy(node.pGroupIndices);
        code = terrno;
        goto _exit;
      }
    }
    taosArraySort(node.pGroupIndices, tCompareStreamFetchInt);
    int32_t unique = 0;
    for (int32_t i = 0; i < taosArrayGetSize(node.pGroupIndices); ++i) {
      const int32_t value = *(int32_t*)taosArrayGet(node.pGroupIndices, i);
      if (unique == 0 || value != *(int32_t*)taosArrayGet(node.pGroupIndices, unique - 1)) {
        *(int32_t*)taosArrayGet(node.pGroupIndices, unique++) = value;
      }
    }
    node.pGroupIndices->size = unique;
    if (taosArrayPush(pPrepared->pNodes, &node) == NULL) {
      taosArrayDestroy(node.pGroupIndices);
      code = terrno;
      goto _exit;
    }
    pReadSlot = tSimpleHashIterate(pSource->pGroupReadInfos, pReadSlot, &iter);
  }
  for (int32_t i = 0; i < bindingCount; ++i) {
    const SStreamReadScopeBinding* pBinding = taosArrayGet(pPrepared->pBindings, i);
    for (int32_t j = 0; j < taosArrayGetSize(pPrepared->pNodes); ++j) {
      SStreamPreparedFetchNode* pNode = taosArrayGet(pPrepared->pNodes, j);
      if (pNode->nodeId != pBinding->vgId) continue;
      if (pNode->pBindingIndices == NULL) {
        pNode->pBindingIndices = taosArrayInit(1, sizeof(int32_t));
        if (pNode->pBindingIndices == NULL) {
          code = terrno;
          goto _exit;
        }
      }
      if (taosArrayPush(pNode->pBindingIndices, &i) == NULL) {
        code = terrno;
        goto _exit;
      }
      break;
    }
  }
  for (int32_t i = 0; i < taosArrayGetSize(pPrepared->pGroups); ++i) {
    SStreamPreparedFetchGroup* pGroup = taosArrayGet(pPrepared->pGroups, i);
    pGroup->selection = (SStreamFetchContextSelection){.pPrepared = pPrepared, .index = i};
    tFinalizeStreamFetchSelection(&pGroup->selection);
  }
  for (int32_t i = 0; i < taosArrayGetSize(pPrepared->pNodes); ++i) {
    SStreamPreparedFetchNode* pNode = taosArrayGet(pPrepared->pNodes, i);
    pNode->selection =
        (SStreamFetchContextSelection){.pPrepared = pPrepared, .index = i, .kind = STREAM_FETCH_SELECTION_NODE};
    tFinalizeStreamFetchSelection(&pNode->selection);
  }
  pPrepared->dimensionSelection =
      (SStreamFetchContextSelection){.pPrepared = pPrepared, .kind = STREAM_FETCH_SELECTION_DIMENSION};
  tFinalizeStreamFetchSelection(&pPrepared->dimensionSelection);
  *ppPrepared = pPrepared;
  return TSDB_CODE_SUCCESS;

_exit:
  tDestroyStreamFetchContext(&pPrepared);
  return code;
}

static bool tStreamFetchSourceMatches(const SStreamPreparedFetchContext* pPrepared,
                                      const SStreamRuntimeFuncInfo*      pSource) {
  if (pPrepared == NULL || pSource == NULL || pPrepared->pSource != pSource ||
      pPrepared->pGroupCalcInfos != pSource->pGroupCalcInfos ||
      pPrepared->pGroupReadInfos != pSource->pGroupReadInfos || pPrepared->pPolicy != pSource->pContextPolicy ||
      pPrepared->pAncestor != pSource->pAncestorContext ||
      pPrepared->pPolicyEntries != pSource->pContextPolicy->pEntries ||
      pPrepared->pAncestorParams !=
          (pSource->pAncestorContext == NULL ? NULL : pSource->pAncestorContext->pParamContexts) ||
      pPrepared->pBindings !=
          (pSource->pAncestorContext == NULL ? NULL : pSource->pAncestorContext->pReadScopeBindings)) {
    return false;
  }
  if (pPrepared->pSourceFrames != NULL && (pPrepared->pSourceFrames->pData != pPrepared->pSourceFrameData ||
                                           pPrepared->pSourceFrames->size != pPrepared->sourceFrameSize ||
                                           pPrepared->pSourceFrames->pContextPolicy != pPrepared->pPolicy ||
                                           pPrepared->pSourceFrames->pAncestorContext != pPrepared->pAncestor)) {
    return false;
  }
  return true;
}

int32_t tSelectStreamFetchContextForNode(const SStreamPreparedFetchContext* pPrepared,
                                         const SStreamRuntimeFuncInfo* pSource, int32_t nodeId,
                                         const SStreamFetchContextSelection** ppSelection) {
  if (ppSelection == NULL) return TSDB_CODE_INVALID_PARA;
  *ppSelection = NULL;
  if (!tStreamFetchSourceMatches(pPrepared, pSource)) return TSDB_CODE_INVALID_PARA;
  for (int32_t i = 0; i < taosArrayGetSize(pPrepared->pNodes); ++i) {
    const SStreamPreparedFetchNode* pNode = taosArrayGet(pPrepared->pNodes, i);
    if (pNode->nodeId == nodeId && taosArrayGetSize(pNode->pGroupIndices) > 0) {
      *ppSelection = &pNode->selection;
      return TSDB_CODE_SUCCESS;
    }
  }
  return TSDB_CODE_INVALID_PARA;
}

int32_t tSelectStreamFetchContextForGroup(const SStreamPreparedFetchContext* pPrepared,
                                          const SStreamRuntimeFuncInfo* pSource, int64_t gid,
                                          const SStreamFetchContextSelection** ppSelection) {
  if (ppSelection == NULL) return TSDB_CODE_INVALID_PARA;
  *ppSelection = NULL;
  if (!tStreamFetchSourceMatches(pPrepared, pSource)) return TSDB_CODE_INVALID_PARA;
  const int32_t index = tFindStreamFetchGroup(pPrepared->pGroups, gid);
  if (index < 0) return TSDB_CODE_INVALID_PARA;
  const SStreamPreparedFetchGroup* pGroup = taosArrayGet(pPrepared->pGroups, index);
  *ppSelection = &pGroup->selection;
  return TSDB_CODE_SUCCESS;
}

int32_t tSelectStreamFetchContextForDimensionBatch(const SStreamPreparedFetchContext*   pPrepared,
                                                   const SStreamRuntimeFuncInfo*        pSource,
                                                   const SStreamFetchContextSelection** ppSelection) {
  if (ppSelection == NULL) return TSDB_CODE_INVALID_PARA;
  *ppSelection = NULL;
  if (!tStreamFetchSourceMatches(pPrepared, pSource)) return TSDB_CODE_INVALID_PARA;
  *ppSelection = &pPrepared->dimensionSelection;
  return TSDB_CODE_SUCCESS;
}

bool tStreamFetchSelectionBelongsToPrepared(const SStreamPreparedFetchContext*  pPrepared,
                                            const SStreamFetchContextSelection* pSelection) {
  return pPrepared != NULL && pSelection != NULL && pSelection->pPrepared == pPrepared;
}

static int32_t tCollectStreamFetchParamIndices(const SStreamFetchContextSelection* pSelection, SArray** ppIndices) {
  *ppIndices = NULL;
  if (pSelection->paramCount == 0) return TSDB_CODE_SUCCESS;
  const SStreamPreparedFetchContext* pPrepared = pSelection->pPrepared;
  SArray*                            pIndices = taosArrayInit(pSelection->paramCount, sizeof(int32_t));
  if (pIndices == NULL) return terrno;
  const SStreamPreparedFetchNode* pNode =
      pSelection->kind == STREAM_FETCH_SELECTION_NODE ? taosArrayGet(pPrepared->pNodes, pSelection->index) : NULL;
  const int32_t groupCount = pNode == NULL ? 1 : taosArrayGetSize(pNode->pGroupIndices);
  for (int32_t i = 0; i < groupCount; ++i) {
    const int32_t groupIndex = pNode == NULL ? pSelection->index : *(int32_t*)taosArrayGet(pNode->pGroupIndices, i);
    const SStreamPreparedFetchGroup* pGroup = taosArrayGet(pPrepared->pGroups, groupIndex);
    for (int32_t j = 0; j < pGroup->paramCount; ++j) {
      const SStreamFetchParamIndex* pEntry = taosArrayGet(pPrepared->pParamOrder, pGroup->paramStart + j);
      if (taosArrayPush(pIndices, &pEntry->sourceIndex) == NULL) {
        taosArrayDestroy(pIndices);
        return terrno;
      }
    }
  }
  taosArraySort(pIndices, tCompareStreamFetchInt);
  *ppIndices = pIndices;
  return TSDB_CODE_SUCCESS;
}

int32_t tPrepareStreamFetchRuntimeView(const SStreamFetchContextSelection* pSelection,
                                       const SStreamRuntimeFuncInfo* pBatch, const SStreamRuntimeFuncInfo* pCurrent,
                                       SStreamReaderFetchView* pView) {
  if (pView == NULL) return TSDB_CODE_INVALID_PARA;
  memset(pView, 0, sizeof(*pView));
  if (pSelection == NULL || pCurrent == NULL || !tStreamFetchSourceMatches(pSelection->pPrepared, pBatch)) {
    return TSDB_CODE_INVALID_PARA;
  }
  const SStreamPreparedFetchContext* pPrepared = pSelection->pPrepared;
  const SStreamPreparedFetchNode*    pNode =
      pSelection->kind == STREAM_FETCH_SELECTION_NODE ? taosArrayGet(pPrepared->pNodes, pSelection->index) : NULL;
  if (pSelection->kind == STREAM_FETCH_SELECTION_DIMENSION) {
    if (pCurrent != pBatch || !pBatch->isMultiGroupCalc || pBatch->pGroupCalcInfos == NULL) {
      return TSDB_CODE_INVALID_PARA;
    }
    pView->runtime = *pBatch;
    pView->policy = *pBatch->pContextPolicy;
    pView->runtime.pContextPolicy = &pView->policy;
    pView->runtime.pGroupReadInfos = NULL;
    pView->runtime.curGrpRead = NULL;
    pView->runtime.curGrpReadOwnership = STREAM_GRP_READ_BORROWED;
    pView->runtime.curGrpCalc = NULL;
    pView->ancestor = pBatch->pAncestorContext == NULL ? (SStreamAncestorContext){0} : *pBatch->pAncestorContext;
    pView->ancestor.pReadScopeBindings = NULL;
    pView->runtime.pAncestorContext = pBatch->pAncestorContext == NULL ? NULL : &pView->ancestor;
    pView->borrowedDimensionBatch = true;
    return TSDB_CODE_SUCCESS;
  }
  if ((pNode != NULL && (!pCurrent->isMultiGroupCalc || pCurrent->curNodeId != pNode->nodeId ||
                         pCurrent->curGrpRead == NULL || taosArrayGetSize(pCurrent->curGrpRead) == 0)) ||
      (pNode == NULL &&
       (pCurrent->isMultiGroupCalc ||
        pCurrent->groupId != ((SStreamPreparedFetchGroup*)taosArrayGet(pPrepared->pGroups, pSelection->index))->gid))) {
    return TSDB_CODE_INVALID_PARA;
  }
  if (pNode != NULL) {
    SArray** ppCanonical = tSimpleHashGet(pBatch->pGroupReadInfos, &pNode->nodeId, sizeof(pNode->nodeId));
    if (ppCanonical == NULL || *ppCanonical == NULL ||
        taosArrayGetSize(*ppCanonical) != taosArrayGetSize(pCurrent->curGrpRead)) {
      return TSDB_CODE_INVALID_PARA;
    }
    if (*ppCanonical != pCurrent->curGrpRead) {
      const size_t readCount = taosArrayGetSize(*ppCanonical);
      for (size_t readIndex = 0; readIndex < readCount; ++readIndex) {
        const SSTriggerGroupReadInfo* pExpected = taosArrayGet(*ppCanonical, readIndex);
        const SSTriggerGroupReadInfo* pActual = taosArrayGet(pCurrent->curGrpRead, readIndex);
        if (pExpected == NULL || pActual == NULL || memcmp(pExpected, pActual, sizeof(*pExpected)) != 0) {
          return TSDB_CODE_INVALID_PARA;
        }
      }
    }
  }

  int32_t code = TSDB_CODE_SUCCESS;
  pView->runtime = *pCurrent;
  pView->runtime.pGroupCalcInfos = NULL;
  pView->runtime.pGroupReadInfos = NULL;
  pView->runtime.pGroupCalcOrder = NULL;
  pView->runtime.curGrpCalc = NULL;
  pView->runtime.pContextPolicy = NULL;
  pView->runtime.pAncestorContext = NULL;
  pView->runtime.curGrpReadOwnership = STREAM_GRP_READ_BORROWED;
  if (pNode != NULL) {
    const int32_t groupCount = taosArrayGetSize(pNode->pGroupIndices);
    pView->runtime.pGroupCalcInfos = tSimpleHashInit(groupCount, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT));
    pView->runtime.pGroupReadInfos = tSimpleHashInit(1, taosGetDefaultHashFunction(TSDB_DATA_TYPE_INT));
    if (pView->runtime.pGroupCalcInfos == NULL || pView->runtime.pGroupReadInfos == NULL) {
      code = terrno;
      goto _exit;
    }
    for (int32_t i = 0; i < groupCount; ++i) {
      const int32_t                    groupIndex = *(int32_t*)taosArrayGet(pNode->pGroupIndices, i);
      const SStreamPreparedFetchGroup* pGroup = taosArrayGet(pPrepared->pGroups, groupIndex);
      const SSTriggerGroupCalcInfo* pCalc = tSimpleHashGet(pBatch->pGroupCalcInfos, &pGroup->gid, sizeof(pGroup->gid));
      if (pCalc == NULL) {
        code = TSDB_CODE_INVALID_PARA;
        goto _exit;
      }
      code = tSimpleHashPut(pView->runtime.pGroupCalcInfos, &pGroup->gid, sizeof(pGroup->gid), pCalc, sizeof(*pCalc));
      if (code != TSDB_CODE_SUCCESS) goto _exit;
    }
    code = tSimpleHashPut(pView->runtime.pGroupReadInfos, &pNode->nodeId, sizeof(pNode->nodeId), &pCurrent->curGrpRead,
                          POINTER_BYTES);
    if (code != TSDB_CODE_SUCCESS) goto _exit;
  }

  pView->policy.pEntries = taosArrayInit(TMAX(pSelection->policyCount, 1), sizeof(SStreamContextPolicyEntry));
  if (pView->policy.pEntries == NULL) {
    code = terrno;
    goto _exit;
  }
  const int32_t groupCount = pNode == NULL ? 1 : taosArrayGetSize(pNode->pGroupIndices);
  for (int32_t i = 0; i < groupCount; ++i) {
    const int32_t groupIndex = pNode == NULL ? pSelection->index : *(int32_t*)taosArrayGet(pNode->pGroupIndices, i);
    const SStreamPreparedFetchGroup* pGroup = taosArrayGet(pPrepared->pGroups, groupIndex);
    for (int32_t j = 0; j < pGroup->policyCount; ++j) {
      const SStreamContextPolicyEntry* pEntry = taosArrayGet(pPrepared->pPolicyEntries, pGroup->policyStart + j);
      if (taosArrayPush(pView->policy.pEntries, pEntry) == NULL) {
        code = terrno;
        goto _exit;
      }
    }
  }
  pView->runtime.pContextPolicy = &pView->policy;
  if (pSelection->paramCount > 0) {
    SArray* pIndices = NULL;
    code = tCollectStreamFetchParamIndices(pSelection, &pIndices);
    if (code != TSDB_CODE_SUCCESS) goto _exit;
    pView->ancestor.pParamContexts = taosArrayInit(pSelection->paramCount, sizeof(SStreamAncestorParamContext));
    if (pView->ancestor.pParamContexts == NULL) {
      taosArrayDestroy(pIndices);
      code = terrno;
      goto _exit;
    }
    for (int32_t i = 0; i < pSelection->paramCount; ++i) {
      const int32_t                      index = *(int32_t*)taosArrayGet(pIndices, i);
      const SStreamAncestorParamContext* pParam = taosArrayGet(pPrepared->pAncestorParams, index);
      if (taosArrayPush(pView->ancestor.pParamContexts, pParam) == NULL) {
        taosArrayDestroy(pIndices);
        code = terrno;
        goto _exit;
      }
    }
    taosArrayDestroy(pIndices);
    if (pNode != NULL && pSelection->bindingCount > 0) {
      pView->ancestor.pReadScopeBindings = taosArrayInit(pSelection->bindingCount, sizeof(SStreamReadScopeBinding));
      if (pView->ancestor.pReadScopeBindings == NULL) {
        code = terrno;
        goto _exit;
      }
      for (int32_t i = 0; i < pSelection->bindingCount; ++i) {
        const int32_t                  index = *(int32_t*)taosArrayGet(pNode->pBindingIndices, i);
        const SStreamReadScopeBinding* pBinding = taosArrayGet(pPrepared->pBindings, index);
        if (taosArrayPush(pView->ancestor.pReadScopeBindings, pBinding) == NULL) {
          code = terrno;
          goto _exit;
        }
      }
    }
    pView->runtime.pAncestorContext = &pView->ancestor;
  }
  return TSDB_CODE_SUCCESS;

_exit:
  tClearStreamReaderFetchView(pView);
  return code;
}

static int32_t tEncodeStreamFetchRef(SEncoder* pEncoder, const SStreamContextFrames* pFrames, const SArray* pRefs,
                                     int32_t index) {
  const SStreamContextEntryRef* pRef = taosArrayGet(pRefs, index);
  if (pRef == NULL || pRef->offset < 0 || pRef->length < 0 || pRef->offset > pFrames->size ||
      pRef->length > pFrames->size - pRef->offset) {
    return TSDB_CODE_INVALID_PARA;
  }
  return tEncodeFixed(pEncoder, (const char*)pFrames->pData + pRef->offset, pRef->length);
}

int32_t tEncodeStreamFetchContext(SEncoder* pEncoder, const SStreamFetchContextSelection* pSelection) {
  if (pEncoder == NULL || pSelection == NULL || pSelection->pPrepared == NULL || pSelection->contextBytes > INT32_MAX)
    return TSDB_CODE_INVALID_PARA;
  if (pEncoder->data == NULL) {
    if (pEncoder->pos > INT32_MAX || pSelection->contextBytes > INT32_MAX - pEncoder->pos) {
      return TSDB_CODE_OUT_OF_RANGE;
    }
    pEncoder->pos += (uint32_t)pSelection->contextBytes;
    return TSDB_CODE_SUCCESS;
  }
  const SStreamPreparedFetchContext* pPrepared = pSelection->pPrepared;
  const SStreamPreparedFetchNode*    pNode =
      pSelection->kind == STREAM_FETCH_SELECTION_NODE ? taosArrayGet(pPrepared->pNodes, pSelection->index) : NULL;
  int32_t groupCount = pNode == NULL ? 1 : taosArrayGetSize(pNode->pGroupIndices);
  if (pSelection->kind == STREAM_FETCH_SELECTION_DIMENSION) groupCount = taosArrayGetSize(pPrepared->pGroups);
  int32_t       code = TSDB_CODE_SUCCESS;
  int32_t       lino = 0;
  SArray*       pParamIndices = NULL;
  TAOS_CHECK_EXIT(
      tStartEncodeStreamTailFrame(pEncoder, STREAM_CONTEXT_POLICY_FRAME_MAGIC, STREAM_CONTEXT_POLICY_FRAME_VERSION, 0));
  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, STREAM_CONTEXT_POLICY_VERSION));
  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, pSelection->policyCount));
  for (int32_t i = 0; i < groupCount; ++i) {
    int32_t groupIndex = pNode == NULL ? pSelection->index : *(int32_t*)taosArrayGet(pNode->pGroupIndices, i);
    if (pSelection->kind == STREAM_FETCH_SELECTION_DIMENSION) groupIndex = i;
    const SStreamPreparedFetchGroup* pGroup = taosArrayGet(pPrepared->pGroups, groupIndex);
    for (int32_t j = 0; j < pGroup->policyCount; ++j) {
      TAOS_CHECK_EXIT(tEncodeStreamFetchRef(pEncoder, pPrepared->pFrames, pPrepared->pFrames->pPolicyRefs,
                                            pGroup->policyStart + j));
    }
  }
  tEndEncodeStreamTailFrame(pEncoder);
  if (pSelection->paramCount > 0) {
    if (pSelection->kind != STREAM_FETCH_SELECTION_DIMENSION) {
      TAOS_CHECK_EXIT(tCollectStreamFetchParamIndices(pSelection, &pParamIndices));
    }
    TAOS_CHECK_EXIT(
        tStartEncodeStreamTailFrame(pEncoder, STREAM_ANCESTOR_FRAME_MAGIC, STREAM_ANCESTOR_FRAME_VERSION, 0));
    TAOS_CHECK_EXIT(tEncodeI32(pEncoder, STREAM_ANCESTOR_CONTEXT_VERSION));
    TAOS_CHECK_EXIT(tEncodeI32(pEncoder, pSelection->paramCount));
    for (int32_t i = 0; i < pSelection->paramCount; ++i) {
      const int32_t index = pParamIndices == NULL ? i : *(int32_t*)taosArrayGet(pParamIndices, i);
      TAOS_CHECK_EXIT(tEncodeStreamFetchRef(pEncoder, pPrepared->pFrames, pPrepared->pFrames->pParamRefs, index));
    }
    TAOS_CHECK_EXIT(tEncodeI32(pEncoder, pSelection->bindingCount));
    if (pNode != NULL) {
      for (int32_t i = 0; i < pSelection->bindingCount; ++i) {
        const int32_t index = *(int32_t*)taosArrayGet(pNode->pBindingIndices, i);
        TAOS_CHECK_EXIT(tEncodeStreamFetchRef(pEncoder, pPrepared->pFrames, pPrepared->pFrames->pBindingRefs, index));
      }
    }
    tEndEncodeStreamTailFrame(pEncoder);
  }
_exit:
  taosArrayDestroy(pParamIndices);
  return code;
}

static int32_t tGetContextPolicyCalcParam(const SSTriggerCalcRequest* pReq, int64_t gid, int32_t paramIndex,
                                          const SSTriggerCalcParam** ppParam) {
  *ppParam = NULL;
  if (paramIndex < 0) return TSDB_CODE_INVALID_PARA;
  SArray* pParams = NULL;
  if (!pReq->isMultiGroupCalc) {
    if (pReq->gid != gid) return TSDB_CODE_INVALID_PARA;
    pParams = pReq->params;
  } else {
    SSTriggerGroupCalcInfo* pInfo = tSimpleHashGet(pReq->pGroupCalcInfos, &gid, sizeof(gid));
    if (pInfo == NULL) return TSDB_CODE_INVALID_PARA;
    pParams = pInfo->pParams;
  }
  if (paramIndex >= taosArrayGetSize(pParams)) return TSDB_CODE_INVALID_PARA;
  *ppParam = taosArrayGet(pParams, paramIndex);
  return *ppParam == NULL ? TSDB_CODE_INVALID_PARA : TSDB_CODE_SUCCESS;
}

static int32_t tValidateContextPolicyParamArray(const SStreamContextPolicy* pPolicy, int64_t gid,
                                                const SArray* pParams) {
  for (int32_t i = 0; i < taosArrayGetSize(pParams); ++i) {
    if (tFindStreamContextPolicyEntry(pPolicy, gid, i) == NULL) return TSDB_CODE_INVALID_PARA;
  }
  return TSDB_CODE_SUCCESS;
}

static bool tArrayIsSemanticallyEmpty(const SArray* pArray) { return taosArrayGetSize(pArray) == 0; }

static bool tHashIsSemanticallyEmpty(const SSHashObj* pHash) { return pHash == NULL || tSimpleHashGetSize(pHash) == 0; }

static bool tIsSyntheticCreateParam(const SSTriggerCalcParam* pParam) {
  if (pParam == NULL || pParam->notifyType != 0 || pParam->extraNotifyContent != NULL ||
      pParam->pExternalWindowData != NULL || pParam->hasPrevWindow) {
    return false;
  }
  const SSTriggerCalcParam empty = {0};
  return memcmp(pParam, &empty, offsetof(SSTriggerCalcParam, notifyType)) == 0;
}

static bool tIsLegacyCreateOnlyRequest(const SSTriggerCalcRequest* pReq) {
  return pReq != NULL && !pReq->isMultiGroupCalc && pReq->createTable == 1 && tArrayIsSemanticallyEmpty(pReq->params) &&
         tHashIsSemanticallyEmpty(pReq->pGroupCalcInfos) && tHashIsSemanticallyEmpty(pReq->pGroupReadInfos);
}

static bool tIsCanonicalCreateOnlyRequest(const SSTriggerCalcRequest* pReq) {
  return pReq != NULL && !pReq->isMultiGroupCalc && pReq->createTable == 1 && taosArrayGetSize(pReq->params) == 1 &&
         tIsSyntheticCreateParam(taosArrayGet(pReq->params, 0)) && tHashIsSemanticallyEmpty(pReq->pGroupCalcInfos) &&
         tHashIsSemanticallyEmpty(pReq->pGroupReadInfos);
}

static int32_t tPrepareCreateOnlyCodecView(const SSTriggerCalcRequest* pReq, SSTriggerCalcRequest* pView,
                                           SArray** ppOwnedParams) {
  *pView = *pReq;
  *ppOwnedParams = NULL;
  if (!tIsLegacyCreateOnlyRequest(pReq)) return TSDB_CODE_SUCCESS;

  *ppOwnedParams = taosArrayInit_s(sizeof(SSTriggerCalcParam), 1);
  if (*ppOwnedParams == NULL) return terrno;
  pView->params = *ppOwnedParams;
  return TSDB_CODE_SUCCESS;
}

static int32_t tMaterializeDecodedCreateOnlyParam(SSTriggerCalcRequest* pReq) {
  if (!tIsLegacyCreateOnlyRequest(pReq)) return TSDB_CODE_SUCCESS;
  SArray* pParams = taosArrayInit_s(sizeof(SSTriggerCalcParam), 1);
  if (pParams == NULL) return terrno;
  taosArrayDestroy(pReq->params);
  pReq->params = pParams;
  return TSDB_CODE_SUCCESS;
}

static int32_t tValidateCalcParamArray(const SArray* pParams, uint64_t maxWindows, uint64_t* pTotal) {
  if (pParams == NULL || pParams->elemSize != sizeof(SSTriggerCalcParam)) return TSDB_CODE_INVALID_PARA;
  const uint64_t count = taosArrayGetSize(pParams);
  if (count == 0 || count > maxWindows || *pTotal > maxWindows - count) {
    return TSDB_CODE_INVALID_PARA;
  }
  *pTotal += count;
  return TSDB_CODE_SUCCESS;
}

static int32_t tValidateGroupCalcInfos(const SSTriggerCalcRequest* pReq, uint64_t* pTotal) {
  if (pReq->pGroupCalcInfos == NULL || tSimpleHashGetSize(pReq->pGroupCalcInfos) <= 0) {
    return TSDB_CODE_INVALID_PARA;
  }

  int32_t                 iter = 0;
  SSTriggerGroupCalcInfo* pInfo = tSimpleHashIterate(pReq->pGroupCalcInfos, NULL, &iter);
  while (pInfo != NULL) {
    size_t keyLen = 0;
    if (tSimpleHashGetKey(pInfo, &keyLen) == NULL || keyLen != sizeof(int64_t) ||
        (pInfo->pGroupColVals != NULL && pInfo->pGroupColVals->elemSize != sizeof(SStreamGroupValue))) {
      return TSDB_CODE_INVALID_PARA;
    }
    int32_t code = tValidateCalcParamArray(pInfo->pParams, STREAM_MULTI_GROUP_CALC_REQ_MAX_WIN_NUM, pTotal);
    if (code != TSDB_CODE_SUCCESS) return code;
    if (pInfo->createTable && taosArrayGetSize(pInfo->pParams) == 1 &&
        tIsSyntheticCreateParam(taosArrayGet(pInfo->pParams, 0))) {
      return TSDB_CODE_INVALID_PARA;
    }
    pInfo = tSimpleHashIterate(pReq->pGroupCalcInfos, pInfo, &iter);
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t tValidateGroupReadInfos(const SSTriggerCalcRequest* pReq) {
  if (pReq->pGroupReadInfos == NULL || tSimpleHashGetSize(pReq->pGroupReadInfos) == 0) return TSDB_CODE_SUCCESS;

  int32_t iter = 0;
  void*   px = tSimpleHashIterate(pReq->pGroupReadInfos, NULL, &iter);
  while (px != NULL) {
    size_t   keyLen = 0;
    int32_t* pVgId = tSimpleHashGetKey(px, &keyLen);
    SArray*  pInfos = *(SArray**)px;
    if (pVgId == NULL || keyLen != sizeof(*pVgId) || pInfos == NULL ||
        pInfos->elemSize != sizeof(SSTriggerGroupReadInfo)) {
      return TSDB_CODE_INVALID_PARA;
    }
    for (int32_t i = 0; i < taosArrayGetSize(pInfos); ++i) {
      const SSTriggerGroupReadInfo* pRead = taosArrayGet(pInfos, i);
      if (pRead == NULL || tSimpleHashGet(pReq->pGroupCalcInfos, &pRead->gid, sizeof(pRead->gid)) == NULL ||
          (pRead->pTables != NULL && pRead->pTables->elemSize != sizeof(uint64_t))) {
        return TSDB_CODE_INVALID_PARA;
      }
    }
    px = tSimpleHashIterate(pReq->pGroupReadInfos, px, &iter);
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t tValidateCalcRequestContextTail(const SSTriggerCalcRequest* pReq) {
  if (pReq->pContextPolicy == NULL && pReq->pAncestorContext == NULL) return TSDB_CODE_SUCCESS;

  int32_t code = tAdmitStreamContext(pReq->pContextPolicy, pReq->pAncestorContext, true);
  if (code != TSDB_CODE_SUCCESS) return code;
  for (int32_t i = 0; i < taosArrayGetSize(pReq->pContextPolicy->pEntries); ++i) {
    const SStreamContextPolicyEntry* pEntry = taosArrayGet(pReq->pContextPolicy->pEntries, i);
    const SSTriggerCalcParam*        pParam = NULL;
    if (pEntry == NULL ||
        tGetContextPolicyCalcParam(pReq, pEntry->gid, pEntry->paramIndex, &pParam) != TSDB_CODE_SUCCESS) {
      return TSDB_CODE_INVALID_PARA;
    }
  }
  if (taosArrayGetSize(pReq->pAncestorContext == NULL ? NULL : pReq->pAncestorContext->pReadScopeBindings) == 0) {
    return TSDB_CODE_SUCCESS;
  }
  if (!pReq->isMultiGroupCalc) return TSDB_CODE_INVALID_PARA;
  return tValidateGroupReadBindings(pReq->pGroupCalcInfos, pReq->pGroupReadInfos, pReq->pAncestorContext);
}

static bool streamResultAdmissionValid(const SStreamResultAdmission* a) {
  return a && a->streamId && a->triggerTaskId && a->runnerTaskId && a->roundId && (a->calcToken || a->calcTokenHi) &&
         a->triggerDnodeId > 0 &&
         (a->sessionId == STREAM_TRIGGER_REALTIME_SESSIONID || a->sessionId == STREAM_TRIGGER_HISTORY_SESSIONID);
}

int32_t tSerializeStreamResultAdmission(void* buf, int32_t len, const SStreamResultAdmission* a) {
  if (!streamResultAdmissionValid(a) || (buf && len < (int32_t)STREAM_RESULT_ADMISSION_WIRE_SIZE))
    return TSDB_CODE_INVALID_MSG;
  SEncoder enc = {0};
  tEncoderInit(&enc, buf, len);
  int32_t code = 0, lino = 0;
  TAOS_CHECK_EXIT(tEncodeU8(&enc, STREAM_RESULT_ADMISSION_VERSION));
  TAOS_CHECK_EXIT(tEncodeI64(&enc, a->streamId));
  TAOS_CHECK_EXIT(tEncodeI64(&enc, a->triggerTaskId));
  TAOS_CHECK_EXIT(tEncodeI64(&enc, a->runnerTaskId));
  TAOS_CHECK_EXIT(tEncodeI64(&enc, a->sessionId));
  TAOS_CHECK_EXIT(tEncodeU64(&enc, a->roundId));
  TAOS_CHECK_EXIT(tEncodeU64(&enc, a->calcToken));
  TAOS_CHECK_EXIT(tEncodeU64(&enc, a->calcTokenHi));
  TAOS_CHECK_EXIT(tEncodeI32(&enc, a->triggerDnodeId));
_exit:
  len = enc.pos;
  tEncoderClear(&enc);
  return code ? code : len;
}

int32_t tDeserializeStreamResultAdmission(void* buf, int32_t len, SStreamResultAdmission* admission) {
  if (!admission || !buf || len != (int32_t)STREAM_RESULT_ADMISSION_WIRE_SIZE) return TSDB_CODE_INVALID_MSG;
  SDecoder dec = {0};
  tDecoderInit(&dec, buf, len);
  SStreamResultAdmission a = {0};
  uint8_t                version = 0;
  int32_t                code = 0, lino = 0;
  TAOS_CHECK_EXIT(tDecodeU8(&dec, &version));
  if (version != STREAM_RESULT_ADMISSION_VERSION) TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
  TAOS_CHECK_EXIT(tDecodeI64(&dec, &a.streamId));
  TAOS_CHECK_EXIT(tDecodeI64(&dec, &a.triggerTaskId));
  TAOS_CHECK_EXIT(tDecodeI64(&dec, &a.runnerTaskId));
  TAOS_CHECK_EXIT(tDecodeI64(&dec, &a.sessionId));
  TAOS_CHECK_EXIT(tDecodeU64(&dec, &a.roundId));
  TAOS_CHECK_EXIT(tDecodeU64(&dec, &a.calcToken));
  TAOS_CHECK_EXIT(tDecodeU64(&dec, &a.calcTokenHi));
  TAOS_CHECK_EXIT(tDecodeI32(&dec, &a.triggerDnodeId));
  if (!streamResultAdmissionValid(&a)) TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
  *admission = a;
_exit:
  tDecoderClear(&dec);
  return code;
}

int32_t tAttachStreamResultAdmission(void** buf, int32_t* len, const SStreamResultAdmission* admission) {
  if (!buf || !*buf || !len || *len <= (int32_t)sizeof(SSubmitReq2Msg) ||
      *len > INT32_MAX - (int32_t)STREAM_RESULT_ADMISSION_WIRE_SIZE)
    return TSDB_CODE_INVALID_MSG;
  SSubmitReq2Msg* msg = *buf;
  if (be64toh(msg->version) != 1 || ntohl(msg->header.contLen) != *len) return TSDB_CODE_INVALID_MSG;
  uint8_t wire[STREAM_RESULT_ADMISSION_WIRE_SIZE];
  int32_t size = tSerializeStreamResultAdmission(wire, sizeof(wire), admission);
  if (size < 0) return size;
  msg = taosMemoryRealloc(msg, *len + size);
  if (!msg) return terrno;
  memcpy((char*)msg + *len, wire, size);
  *len += size;
  msg->version = htobe64(STREAM_CONDITIONAL_SUBMIT_VERSION);
  msg->header.contLen = htonl(*len);
  *buf = msg;
  return 0;
}

int32_t tValidateSTriggerCalcRequest(const SSTriggerCalcRequest* pReq) {
  if (pReq == NULL) return TSDB_CODE_INVALID_PARA;
  if (pReq->createGroups) {
    size_t count = taosArrayGetSize(pReq->createGroups);
    if (!tIsCanonicalCreateOnlyRequest(pReq) || !tArrayIsSemanticallyEmpty(pReq->groupColVals) || !count ||
        count > STREAM_CREATE_TABLE_BATCH_SIZE || pReq->createGroups->elemSize != sizeof(SStreamCreateGroup) ||
        pReq->vtableCompletedWins || pReq->countWindowSize || pReq->rollupTbCount) {
      return TSDB_CODE_INVALID_PARA;
    }
    for (size_t i = 0; i < count; ++i) {
      const SStreamCreateGroup* group = taosArrayGet(pReq->createGroups, i);
      if ((!i && group->gid != pReq->gid) || group->uid || group->code ||
          (group->groupColVals && group->groupColVals->elemSize != sizeof(SStreamGroupValue))) {
        return TSDB_CODE_INVALID_PARA;
      }
    }
  }

  const SStreamResultAdmission* a = &pReq->resultAdmission;
  if (a->streamId || a->triggerTaskId || a->runnerTaskId || a->sessionId || a->roundId || a->calcToken ||
      a->calcTokenHi || a->triggerDnodeId) {
    if (!streamResultAdmissionValid(a) || a->streamId != pReq->streamId || a->runnerTaskId != pReq->runnerTaskId ||
        a->sessionId != pReq->sessionId)
      return TSDB_CODE_INVALID_MSG;
  }

  uint64_t total = 0;
  int32_t  code = TSDB_CODE_SUCCESS;
  if (!pReq->isMultiGroupCalc) {
    if (!tHashIsSemanticallyEmpty(pReq->pGroupCalcInfos) || !tHashIsSemanticallyEmpty(pReq->pGroupReadInfos)) {
      return TSDB_CODE_INVALID_PARA;
    }
    if (pReq->groupColVals != NULL && pReq->groupColVals->elemSize != sizeof(SStreamGroupValue)) {
      return TSDB_CODE_INVALID_PARA;
    }
    code = tValidateCalcParamArray(pReq->params, STREAM_CALC_REQ_MAX_WIN_NUM, &total);
  } else {
    if (pReq->gid != 0 || !tArrayIsSemanticallyEmpty(pReq->params) || !tArrayIsSemanticallyEmpty(pReq->groupColVals) ||
        pReq->createTable != 0 || pReq->rollupTbCount != 0) {
      return TSDB_CODE_INVALID_PARA;
    }
    code = tValidateGroupCalcInfos(pReq, &total);
    if (code == TSDB_CODE_SUCCESS) code = tValidateGroupReadInfos(pReq);
  }
  if (code != TSDB_CODE_SUCCESS || total == 0) {
    return code == TSDB_CODE_SUCCESS ? TSDB_CODE_INVALID_PARA : code;
  }
  if (pReq->vtableCompletedWins < 0 || pReq->vtableCompletedWins > STREAM_CALC_REQ_MAX_WIN_NUM ||
      (pReq->isMultiGroupCalc ? pReq->vtableCompletedWins != 0 : (uint64_t)pReq->vtableCompletedWins > total)) {
    return TSDB_CODE_INVALID_PARA;
  }
  return tValidateCalcRequestContextTail(pReq);
}

int32_t tValidateSTriggerCalcRequestAncestorContext(const SSTriggerCalcRequest* pReq, bool nested) {
  if (pReq == NULL) return TSDB_CODE_INVALID_PARA;
  int32_t code = tAdmitStreamContext(pReq->pContextPolicy, pReq->pAncestorContext, nested);
  if (code != TSDB_CODE_SUCCESS || !nested) return code;

  for (int32_t i = 0; i < taosArrayGetSize(pReq->pContextPolicy->pEntries); ++i) {
    const SStreamContextPolicyEntry* pEntry = taosArrayGet(pReq->pContextPolicy->pEntries, i);
    const SSTriggerCalcParam*        pParam = NULL;
    if (tGetContextPolicyCalcParam(pReq, pEntry->gid, pEntry->paramIndex, &pParam) != TSDB_CODE_SUCCESS) {
      return TSDB_CODE_INVALID_PARA;
    }
  }

  if (!pReq->isMultiGroupCalc) {
    if (pReq->pAncestorContext != NULL && taosArrayGetSize(pReq->pAncestorContext->pReadScopeBindings) != 0) {
      return TSDB_CODE_INVALID_PARA;
    }
    code = tValidateContextPolicyParamArray(pReq->pContextPolicy, pReq->gid, pReq->params);
    if (code != TSDB_CODE_SUCCESS) return code;
  } else {
    int32_t                 iter = 0;
    SSTriggerGroupCalcInfo* pInfo = tSimpleHashIterate(pReq->pGroupCalcInfos, NULL, &iter);
    while (pInfo != NULL) {
      int64_t* pGid = tSimpleHashGetKey(pInfo, NULL);
      code = tValidateContextPolicyParamArray(pReq->pContextPolicy, *pGid, pInfo->pParams);
      if (code != TSDB_CODE_SUCCESS) return code;
      pInfo = tSimpleHashIterate(pReq->pGroupCalcInfos, pInfo, &iter);
    }
    code = tValidateGroupReadBindings(pReq->pGroupCalcInfos, pReq->pGroupReadInfos, pReq->pAncestorContext);
    if (code != TSDB_CODE_SUCCESS) return code;
  }
  return TSDB_CODE_SUCCESS;
}

int32_t tSerializeSTriggerCalcRequest(void* buf, int32_t bufLen, const SSTriggerCalcRequest* pReq) {
  SEncoder encoder = {0};
  SSTriggerCalcRequest        codecReq = {0};
  const SSTriggerCalcRequest* pCodecReq = &codecReq;
  SArray*                     pOwnedParams = NULL;
  int32_t  code = TSDB_CODE_SUCCESS;
  int32_t  lino = 0;
  int32_t  tlen = 0;

  if (pReq == NULL) return TSDB_CODE_INVALID_PARA;
  code = tPrepareCreateOnlyCodecView(pReq, &codecReq, &pOwnedParams);
  if (code != TSDB_CODE_SUCCESS) return code;
  code = tValidateSTriggerCalcRequest(pCodecReq);
  if (code != TSDB_CODE_SUCCESS) goto _exit;

  tEncoderInit(&encoder, buf, bufLen);
  TAOS_CHECK_EXIT(tStartEncode(&encoder));

  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pCodecReq->streamId));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pCodecReq->runnerTaskId));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pCodecReq->sessionId));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pCodecReq->triggerType));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pCodecReq->isMultiGroupCalc));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pCodecReq->stbPartByTbname));

  if (!pCodecReq->isMultiGroupCalc) {
    TAOS_CHECK_EXIT(tEncodeI64(&encoder, pCodecReq->gid));
    SArray* pWireParams = tIsCanonicalCreateOnlyRequest(pCodecReq) ? NULL : pCodecReq->params;
    TAOS_CHECK_EXIT(tSerializeSTriggerCalcParam(&encoder, pWireParams, false, true));
    TAOS_CHECK_EXIT(tSerializeStriggerGroupColVals(&encoder, pCodecReq->groupColVals, -1));
    TAOS_CHECK_EXIT(tEncodeI8(&encoder, pCodecReq->createTable));
    TAOS_CHECK_EXIT(tEncodeI32(&encoder, pCodecReq->rollupTbCount));
  } else {
    int32_t nGroups = tSimpleHashGetSize(pCodecReq->pGroupCalcInfos);
    TAOS_CHECK_EXIT(tEncodeI32(&encoder, nGroups));
    int32_t                 iter1 = 0;
    SSTriggerGroupCalcInfo* pCalcInfo = tSimpleHashIterate(pCodecReq->pGroupCalcInfos, NULL, &iter1);
    while (pCalcInfo != NULL) {
      int64_t* gid = tSimpleHashGetKey(pCalcInfo, NULL);
      TAOS_CHECK_EXIT(tEncodeI64(&encoder, *gid));
      TAOS_CHECK_EXIT(tSerializeSSTriggerGroupCalcInfo(&encoder, pCalcInfo));
      pCalcInfo = tSimpleHashIterate(pCodecReq->pGroupCalcInfos, pCalcInfo, &iter1);
    }

    int32_t nVnodes = tSimpleHashGetSize(pCodecReq->pGroupReadInfos);
    TAOS_CHECK_EXIT(tEncodeI32(&encoder, nVnodes));
    int32_t iter2 = 0;
    void*   px = tSimpleHashIterate(pCodecReq->pGroupReadInfos, NULL, &iter2);
    while (px != NULL) {
      int32_t* vgId = tSimpleHashGetKey(px, NULL);
      TAOS_CHECK_EXIT(tEncodeI32(&encoder, *vgId));
      SArray* pInfos = *(SArray**)px;
      int32_t nGroups = taosArrayGetSize(pInfos);
      TAOS_CHECK_EXIT(tEncodeI32(&encoder, nGroups));
      for (int32_t i = 0; i < nGroups; ++i) {
        SSTriggerGroupReadInfo* pReadInfo = TARRAY_GET_ELEM(pInfos, i);
        TAOS_CHECK_EXIT(tSerializeSSTriggerGroupReadInfo(&encoder, pReadInfo));
      }
      px = tSimpleHashIterate(pCodecReq->pGroupReadInfos, px, &iter2);
    }
  }

  TAOS_CHECK_EXIT(tEncodeBool(&encoder, pCodecReq->isWindowTrigger));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pCodecReq->precision));

  if (pCodecReq->pContextPolicy != NULL || pCodecReq->pAncestorContext != NULL) {
    TAOS_CHECK_EXIT(tStartEncodeStreamTailFrame(&encoder, STREAM_CONTEXT_POLICY_FRAME_MAGIC,
                                                STREAM_CONTEXT_POLICY_FRAME_VERSION, 0));
    TAOS_CHECK_EXIT(tEncodeStreamContextPolicy(&encoder, pCodecReq->pContextPolicy));
    tEndEncodeStreamTailFrame(&encoder);
  }
  if (pCodecReq->pAncestorContext != NULL) {
    TAOS_CHECK_EXIT(
        tStartEncodeStreamTailFrame(&encoder, STREAM_ANCESTOR_FRAME_MAGIC, STREAM_ANCESTOR_FRAME_VERSION, 0));
    TAOS_CHECK_EXIT(tEncodeStreamAncestorContext(&encoder, pCodecReq->pAncestorContext));
    tEndEncodeStreamTailFrame(&encoder);
  }

  const SStreamPrevWindowCodecView prevWindowView = tMakeCalcPrevWindowView(pCodecReq);
  TAOS_CHECK_EXIT(tEncodeStreamPrevWindowFrame(&encoder, &prevWindowView));

  TAOS_CHECK_EXIT(tEncodeStreamDerivativeLogFrame(&encoder, pCodecReq->derivativeLogEpoch,
                                                    pCodecReq->isMultiGroupCalc ? pCodecReq->pGroupCalcInfos : NULL));

  if (pCodecReq->resultAdmission.roundId) {
    uint8_t wire[STREAM_RESULT_ADMISSION_WIRE_SIZE];
    int32_t len = tSerializeStreamResultAdmission(wire, sizeof(wire), &pCodecReq->resultAdmission);
    if (len < 0) TAOS_CHECK_EXIT(len);
    TAOS_CHECK_EXIT(
        tStartEncodeStreamTailFrame(&encoder, STREAM_RESULT_ADMISSION_FRAME_MAGIC, STREAM_RESULT_ADMISSION_VERSION, 0));
    TAOS_CHECK_EXIT(tEncodeFixed(&encoder, wire, len));
    tEndEncodeStreamTailFrame(&encoder);
  }
  if (pCodecReq->vtableCompletedWins > 0) {
    TAOS_CHECK_EXIT(tStartEncodeStreamTailFrame(&encoder, STREAM_VTABLE_RETRY_PROGRESS_FRAME_MAGIC,
                                                STREAM_VTABLE_RETRY_PROGRESS_FRAME_VERSION, 0));
    TAOS_CHECK_EXIT(tEncodeI32(&encoder, pCodecReq->vtableCompletedWins));
    tEndEncodeStreamTailFrame(&encoder);
  }
  if (pCodecReq->createGroups) {
    TAOS_CHECK_EXIT(
        tStartEncodeStreamTailFrame(&encoder, STREAM_CREATE_GROUPS_FRAME_MAGIC, STREAM_CREATE_GROUPS_FRAME_VERSION, 0));
    TAOS_CHECK_EXIT(tEncodeCreateGroups(&encoder, pCodecReq->createGroups, -1));
    tEndEncodeStreamTailFrame(&encoder);
  }
  if (pCodecReq->countWindowSize > 0 && taosArrayGetSize(pCodecReq->params) > 1) {
    TAOS_CHECK_EXIT(tStartEncodeStreamTailFrame(&encoder, STREAM_COUNT_WINDOW_DEF_FRAME_MAGIC,
                                                STREAM_COUNT_WINDOW_DEF_FRAME_VERSION, 0));
    TAOS_CHECK_EXIT(tEncodeI64(&encoder, pCodecReq->countWindowSize));
    tEndEncodeStreamTailFrame(&encoder);
  }

  tEndEncode(&encoder);

_exit:
  if (code != TSDB_CODE_SUCCESS) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  taosArrayDestroyEx(pOwnedParams, tDestroySSTriggerCalcParam);
  return tlen;
}

static int32_t tDeserializeSSTriggerGroupCalcInfo(SDecoder* pDecoder, SSTriggerGroupCalcInfo* pInfo) {
  int32_t code = 0;
  int32_t lino = 0;

  TAOS_CHECK_EXIT(tDeserializeSTriggerCalcParam(pDecoder, &pInfo->pParams, false));
  TAOS_CHECK_EXIT(tDeserializeStriggerGroupColVals(pDecoder, &pInfo->pGroupColVals));
  TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &pInfo->createTable));
  TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &pInfo->rollupTbCount));

_exit:
  return code;
}

static int32_t tDeserializeSSTriggerGroupReadInfo(SDecoder* pDecoder, SSTriggerGroupReadInfo* pInfo) {
  int32_t code = 0;
  int32_t lino = 0;

  TAOS_CHECK_EXIT(tDecodeI64(pDecoder, &pInfo->gid));
  const uint32_t plainFieldSize = offsetof(SSTriggerCalcParam, notifyType);
  TAOS_CHECK_EXIT(tDecodeFixed(pDecoder, &pInfo->firstParam, plainFieldSize));
  TAOS_CHECK_EXIT(tDecodeFixed(pDecoder, &pInfo->lastParam, plainFieldSize));

  int32_t nTables = 0;
  TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &nTables));
  if (nTables < 0 || (uint32_t)nTables > (pDecoder->size - pDecoder->pos) / sizeof(int64_t)) {
    return TSDB_CODE_INVALID_MSG;
  }
  if (nTables > 0) {
    pInfo->pTables = taosArrayInit_s(sizeof(int64_t), nTables);
    QUERY_CHECK_NULL(pInfo->pTables, code, lino, _exit, terrno);
    TAOS_CHECK_EXIT(tDecodeFixed(pDecoder, pInfo->pTables->pData, nTables * sizeof(int64_t)));
  }

_exit:
  return code;
}

static int32_t tDeserializeSTriggerCalcRequestImpl(void* buf, int32_t bufLen, SSTriggerCalcRequest* pReq,
                                                   bool retainContextFrames) {
  SDecoder                decoder = {0};
  int32_t                 code = TSDB_CODE_SUCCESS;
  int32_t                 lino = 0;
  SStreamContextPolicy*   pContextPolicy = NULL;
  SStreamAncestorContext* pAncestorContext = NULL;
  int32_t                 policyFrameStart = -1;
  int32_t                 policyFrameLength = 0;
  int32_t                 policyPayloadStart = -1;
  int32_t                 ancestorFrameStart = -1;
  int32_t                 ancestorFrameLength = 0;
  int32_t                 ancestorPayloadStart = -1;
  SArray*                 pPolicyRefs = NULL;
  SArray*                 pParamRefs = NULL;
  SArray*                 pBindingRefs = NULL;

  if (buf == NULL || pReq == NULL || bufLen < (int32_t)sizeof(int32_t)) return TSDB_CODE_INVALID_MSG;
  pReq->pContextFrames = NULL;
  int32_t frameLen = 0;
  TAOS_MEMCPY(&frameLen, buf, sizeof(frameLen));
  if (frameLen < 0 || frameLen > bufLen - (int32_t)sizeof(frameLen)) return TSDB_CODE_INVALID_MSG;

  tDecoderInit(&decoder, buf, bufLen);
  pReq->progressStepId = 0;
  pReq->progressRequestToken = 0;
  TAOS_CHECK_EXIT(tStartDecode(&decoder));

  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->streamId));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->runnerTaskId));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->sessionId));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->triggerType));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->isMultiGroupCalc));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->stbPartByTbname));

  if (!pReq->isMultiGroupCalc) {
    TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->gid));
    TAOS_CHECK_EXIT(tDeserializeSTriggerCalcParam(&decoder, &pReq->params, false));
    TAOS_CHECK_EXIT(tDeserializeStriggerGroupColVals(&decoder, &pReq->groupColVals));
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->createTable));
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->rollupTbCount));
  } else {
    int32_t nGroups = 0;
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &nGroups));
    if (nGroups < 0 || nGroups > STREAM_MULTI_GROUP_CALC_REQ_MAX_WIN_NUM ||
        (uint32_t)nGroups > (decoder.size - decoder.pos) / (sizeof(int64_t) + sizeof(int32_t) * 3 + 1)) {
      TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
    }
    pReq->pGroupCalcInfos = tSimpleHashInit(TMAX(nGroups, 1), taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT));
    QUERY_CHECK_NULL(pReq->pGroupCalcInfos, code, lino, _exit, terrno);
    tSimpleHashSetFreeFp(pReq->pGroupCalcInfos, tDestroySSTriggerGroupCalcInfo);
    for (int32_t i = 0; i < nGroups; i++) {
      int64_t gid = 0;
      TAOS_CHECK_EXIT(tDecodeI64(&decoder, &gid));
      if (tSimpleHashGet(pReq->pGroupCalcInfos, &gid, sizeof(gid)) != NULL) {
        TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
      }
      SSTriggerGroupCalcInfo info = {0};
      code = tDeserializeSSTriggerGroupCalcInfo(&decoder, &info);
      if (code == TSDB_CODE_SUCCESS) {
        code = tSimpleHashPut(pReq->pGroupCalcInfos, &gid, sizeof(gid), &info, sizeof(info));
      }
      if (code != TSDB_CODE_SUCCESS) {
        tDestroySSTriggerGroupCalcInfo(&info);
        goto _exit;
      }
    }

    int32_t nVnodes = 0;
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &nVnodes));
    if (nVnodes < 0 || (uint32_t)nVnodes > (decoder.size - decoder.pos) / (sizeof(int32_t) * 2)) {
      TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
    }
    pReq->pGroupReadInfos = tSimpleHashInit(TMAX(nVnodes, 1), taosGetDefaultHashFunction(TSDB_DATA_TYPE_INT));
    QUERY_CHECK_NULL(pReq->pGroupReadInfos, code, lino, _exit, terrno);
    tSimpleHashSetFreeFp(pReq->pGroupReadInfos, tDestroySSTriggerGroupReadInfoArray);
    for (int32_t i = 0; i < nVnodes; i++) {
      int32_t vgId = 0;
      TAOS_CHECK_EXIT(tDecodeI32(&decoder, &vgId));
      if (tSimpleHashGet(pReq->pGroupReadInfos, &vgId, sizeof(vgId)) != NULL) {
        TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
      }
      int32_t nGroups = 0;
      TAOS_CHECK_EXIT(tDecodeI32(&decoder, &nGroups));
      const uint32_t minReadInfoSize = sizeof(int64_t) + offsetof(SSTriggerCalcParam, notifyType) * 2 + sizeof(int32_t);
      if (nGroups < 0 || (uint32_t)nGroups > (decoder.size - decoder.pos) / minReadInfoSize) {
        TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
      }
      SArray* pInfos = taosArrayInit_s(sizeof(SSTriggerGroupReadInfo), nGroups);
      QUERY_CHECK_NULL(pInfos, code, lino, _exit, terrno);
      for (int32_t j = 0; j < nGroups; ++j) {
        SSTriggerGroupReadInfo* pReadInfo = TARRAY_GET_ELEM(pInfos, j);
        code = tDeserializeSSTriggerGroupReadInfo(&decoder, pReadInfo);
        if (code != TSDB_CODE_SUCCESS) break;
      }
      if (code == TSDB_CODE_SUCCESS) {
        code = tSimpleHashPut(pReq->pGroupReadInfos, &vgId, sizeof(vgId), &pInfos, POINTER_BYTES);
      }
      if (code != TSDB_CODE_SUCCESS) {
        taosArrayDestroyEx(pInfos, tDestroySSTriggerGroupReadInfo);
        goto _exit;
      }
    }
  }

  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeBool(&decoder, &pReq->isWindowTrigger));
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->precision));
  }

  bool policySeen = false;
  bool ancestorSeen = false;
  bool prevWindowSeen = false;
  bool vtableRetrySeen = false;
  bool countWindowDefSeen = false;
  pReq->resultAdmission = (SStreamResultAdmission){0};
  bool derivativeLogSeen = false;
  pReq->derivativeLogEpoch = 0;
  pReq->vtableCompletedWins = 0;
  pReq->countWindowSize = 0;
  while (!tDecodeIsEnd(&decoder)) {
    SStreamTailFrameDecoder frame = {0};
    const int32_t           frameStart = decoder.pos;
    TAOS_CHECK_EXIT(tDecodeNextStreamTailFrame(&decoder, &frame));
    if (frame.magic == STREAM_RESULT_ADMISSION_FRAME_MAGIC) {
      if (pReq->resultAdmission.roundId || frame.version != STREAM_RESULT_ADMISSION_VERSION || frame.flags != 0) {
        tFinishDecodeStreamTailFrame(&frame, false);
        TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
      }
      code = tDeserializeStreamResultAdmission(frame.payloadDecoder.data, frame.payloadDecoder.size,
                                               &pReq->resultAdmission);
      tFinishDecodeStreamTailFrame(&frame, false);
      TAOS_CHECK_EXIT(code);
      continue;
    }
    if (frame.magic == STREAM_DERIVATIVE_LOG_FRAME_MAGIC) {
      if (derivativeLogSeen) {
        code = TSDB_CODE_INVALID_MSG;
        tFinishDecodeStreamTailFrame(&frame, false);
        goto _exit;
      }
      derivativeLogSeen = true;
      code = tDecodeStreamDerivativeLogFrame(&frame, &pReq->derivativeLogEpoch, pReq->pGroupCalcInfos);
      if (code == TSDB_CODE_SUCCESS)
        code = tFinishDecodeStreamTailFrame(&frame, true);
      else
        tFinishDecodeStreamTailFrame(&frame, false);
      TAOS_CHECK_EXIT(code);
      continue;
    }
    if (frame.magic == STREAM_CONTEXT_POLICY_FRAME_MAGIC) {
      if (policySeen || ancestorSeen || frame.version != STREAM_CONTEXT_POLICY_FRAME_VERSION || frame.flags != 0) {
        code = TSDB_CODE_INVALID_MSG;
        tFinishDecodeStreamTailFrame(&frame, false);
        goto _exit;
      }
      policySeen = true;
      policyPayloadStart = (int32_t)(frame.payloadDecoder.data - decoder.data);
      code = retainContextFrames
                 ? tDecodeStreamContextPolicyWithOffsets(&frame.payloadDecoder, &pContextPolicy, &pPolicyRefs)
                 : tDecodeStreamContextPolicy(&frame.payloadDecoder, &pContextPolicy);
      if (code == TSDB_CODE_SUCCESS)
        code = tFinishDecodeStreamTailFrame(&frame, true);
      else
        tFinishDecodeStreamTailFrame(&frame, false);
      TAOS_CHECK_EXIT(code);
      policyFrameStart = frameStart;
      policyFrameLength = decoder.pos - frameStart;
      continue;
    }
    if (frame.magic == STREAM_PREV_WINDOW_FRAME_MAGIC) {
      if (prevWindowSeen || frame.version != STREAM_PREV_WINDOW_FRAME_VERSION || frame.flags != 0) {
        code = TSDB_CODE_INVALID_MSG;
        tFinishDecodeStreamTailFrame(&frame, false);
        goto _exit;
      }
      prevWindowSeen = true;
      const SStreamPrevWindowCodecView view = tMakeCalcPrevWindowView(pReq);
      code = tDecodeStreamPrevWindowFrame(&frame.payloadDecoder, &view);
      if (code == TSDB_CODE_SUCCESS)
        code = tFinishDecodeStreamTailFrame(&frame, true);
      else
        tFinishDecodeStreamTailFrame(&frame, false);
      TAOS_CHECK_EXIT(code);
      continue;
    }
    if (frame.magic == STREAM_VTABLE_RETRY_PROGRESS_FRAME_MAGIC) {
      if (vtableRetrySeen || frame.version != STREAM_VTABLE_RETRY_PROGRESS_FRAME_VERSION || frame.flags != 0) {
        code = TSDB_CODE_INVALID_MSG;
        tFinishDecodeStreamTailFrame(&frame, false);
        goto _exit;
      }
      vtableRetrySeen = true;
      code = tDecodeI32(&frame.payloadDecoder, &pReq->vtableCompletedWins);
      if (code == TSDB_CODE_SUCCESS)
        code = tFinishDecodeStreamTailFrame(&frame, true);
      else
        tFinishDecodeStreamTailFrame(&frame, false);
      TAOS_CHECK_EXIT(code);
      continue;
    }
    if (frame.magic == STREAM_CREATE_GROUPS_FRAME_MAGIC) {
      if (frame.version != STREAM_CREATE_GROUPS_FRAME_VERSION || frame.flags != 0 || pReq->createGroups) {
        tFinishDecodeStreamTailFrame(&frame, false);
        TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
      }
      code = tDecodeCreateGroups(&frame.payloadDecoder, &pReq->createGroups);
      if (code == TSDB_CODE_SUCCESS)
        code = tFinishDecodeStreamTailFrame(&frame, true);
      else
        tFinishDecodeStreamTailFrame(&frame, false);
      TAOS_CHECK_EXIT(code);
      continue;
    }
    if (frame.magic == STREAM_COUNT_WINDOW_DEF_FRAME_MAGIC) {
      if (countWindowDefSeen || frame.version != STREAM_COUNT_WINDOW_DEF_FRAME_VERSION || frame.flags != 0) {
        code = TSDB_CODE_INVALID_MSG;
        tFinishDecodeStreamTailFrame(&frame, false);
        goto _exit;
      }
      countWindowDefSeen = true;
      code = tDecodeI64(&frame.payloadDecoder, &pReq->countWindowSize);
      if (code == TSDB_CODE_SUCCESS && pReq->countWindowSize <= 0) code = TSDB_CODE_INVALID_MSG;
      if (code == TSDB_CODE_SUCCESS)
        code = tFinishDecodeStreamTailFrame(&frame, true);
      else
        tFinishDecodeStreamTailFrame(&frame, false);
      TAOS_CHECK_EXIT(code);
      continue;
    }
    if (frame.magic != STREAM_ANCESTOR_FRAME_MAGIC) {
      code = TSDB_CODE_INVALID_MSG;
      tFinishDecodeStreamTailFrame(&frame, false);
      goto _exit;
    }
    if (ancestorSeen || frame.version != STREAM_ANCESTOR_FRAME_VERSION || frame.flags != 0) {
      code = TSDB_CODE_INVALID_MSG;
      tFinishDecodeStreamTailFrame(&frame, false);
      goto _exit;
    }
    ancestorSeen = true;
    ancestorPayloadStart = (int32_t)(frame.payloadDecoder.data - decoder.data);
    code = retainContextFrames ? tDecodeStreamAncestorContextWithOffsets(&frame.payloadDecoder, &pAncestorContext,
                                                                         &pParamRefs, &pBindingRefs)
                               : tDecodeStreamAncestorContext(&frame.payloadDecoder, &pAncestorContext);
    if (code == TSDB_CODE_SUCCESS)
      code = tFinishDecodeStreamTailFrame(&frame, true);
    else
      tFinishDecodeStreamTailFrame(&frame, false);
    TAOS_CHECK_EXIT(code);
    ancestorFrameStart = frameStart;
    ancestorFrameLength = decoder.pos - frameStart;
  }
  pReq->pContextPolicy = pContextPolicy;
  pContextPolicy = NULL;
  pReq->pAncestorContext = pAncestorContext;
  pAncestorContext = NULL;

  TAOS_CHECK_EXIT(tMaterializeDecodedCreateOnlyParam(pReq));
  TAOS_CHECK_EXIT(tValidateSTriggerCalcRequest(pReq));
  if (retainContextFrames && pReq->isMultiGroupCalc) {
    tTryRetainStreamContextFrames(&decoder, policyFrameStart, policyFrameLength, ancestorFrameStart,
                                  ancestorFrameLength, pReq->pContextPolicy, pReq->pAncestorContext, &pPolicyRefs,
                                  policyPayloadStart, &pParamRefs, &pBindingRefs, ancestorPayloadStart,
                                  &pReq->pContextFrames);
  }

  tEndDecode(&decoder);

_exit:
  taosArrayDestroy(pPolicyRefs);
  taosArrayDestroy(pParamRefs);
  taosArrayDestroy(pBindingRefs);
  tDestroyStreamContextPolicy(&pContextPolicy);
  tDestroyStreamAncestorContext(&pAncestorContext);
  tDecoderClear(&decoder);
  return code;
}

int32_t tDeserializeSTriggerCalcRequest(void* buf, int32_t bufLen, SSTriggerCalcRequest* pReq) {
  return tDeserializeSTriggerCalcRequestImpl(buf, bufLen, pReq, false);
}

int32_t tDeserializeSTriggerCalcRequestWithContextFrames(void* buf, int32_t bufLen, SSTriggerCalcRequest* pReq) {
  return tDeserializeSTriggerCalcRequestImpl(buf, bufLen, pReq, true);
}

int32_t tSerializeSTriggerCalcResponse(void* buf, int32_t bufLen, const SSTriggerCalcResponse* pRsp) {
  if (pRsp == NULL || pRsp->vtableCompletedWins < 0 ||
      pRsp->vtableCompletedWins > STREAM_CALC_REQ_MAX_WIN_NUM) {
    return TSDB_CODE_INVALID_PARA;
  }
  if (pRsp->vtableCompletedWins == 0) {
    return 0;
  }

  // Fixed layout: outer frame length, tail frame header, inner payload length,
  // and the completed-window count. Encode directly so this path allocates
  // nothing after the first window has been executed.
  const int32_t framePayloadLen = 16;
  const int32_t valuePayloadLen = (int32_t)sizeof(int32_t);
  const int32_t totalLen = (int32_t)(sizeof(int32_t) + sizeof(uint32_t) + 2 * sizeof(uint16_t) +
                                     2 * sizeof(int32_t));
  if (buf == NULL) {
    return totalLen;
  }
  if (bufLen < totalLen) {
    return TSDB_CODE_OUT_OF_RANGE;
  }

  SEncoder encoder = {0};
  int32_t  code = TSDB_CODE_SUCCESS;
  int32_t  lino = 0;
  tEncoderInit(&encoder, buf, bufLen);
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, framePayloadLen));
  TAOS_CHECK_EXIT(tEncodeU32(&encoder, STREAM_VTABLE_RETRY_PROGRESS_FRAME_MAGIC));
  TAOS_CHECK_EXIT(tEncodeU16(&encoder, STREAM_VTABLE_RETRY_PROGRESS_FRAME_VERSION));
  TAOS_CHECK_EXIT(tEncodeU16(&encoder, 0));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, valuePayloadLen));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pRsp->vtableCompletedWins));
  code = encoder.pos;

_exit:
  tEncoderClear(&encoder);
  return code;
}

int32_t tDeserializeSTriggerCalcResponse(const void* buf, int32_t bufLen, SSTriggerCalcResponse* pRsp) {
  if (pRsp == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  *pRsp = (SSTriggerCalcResponse){0};
  if (buf == NULL || bufLen == 0) {
    return TSDB_CODE_SUCCESS;
  }
  if (bufLen < 0) {
    return TSDB_CODE_INVALID_MSG;
  }

  SDecoder decoder = {0};
  int32_t  code = TSDB_CODE_SUCCESS;
  int32_t  lino = 0;
  bool     progressSeen = false;
  tDecoderInit(&decoder, (uint8_t*)buf, bufLen);
  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  while (!tDecodeIsEnd(&decoder)) {
    SStreamTailFrameDecoder frame = {0};
    TAOS_CHECK_EXIT(tDecodeNextStreamTailFrame(&decoder, &frame));
    if (frame.magic != STREAM_VTABLE_RETRY_PROGRESS_FRAME_MAGIC) {
      tFinishDecodeStreamTailFrame(&frame, false);
      continue;
    }
    if (progressSeen || frame.version != STREAM_VTABLE_RETRY_PROGRESS_FRAME_VERSION || frame.flags != 0) {
      tFinishDecodeStreamTailFrame(&frame, false);
      TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
    }
    progressSeen = true;
    code = tDecodeI32(&frame.payloadDecoder, &pRsp->vtableCompletedWins);
    if (code == TSDB_CODE_SUCCESS) {
      code = tFinishDecodeStreamTailFrame(&frame, true);
    } else {
      tFinishDecodeStreamTailFrame(&frame, false);
    }
    TAOS_CHECK_EXIT(code);
  }
  tEndDecode(&decoder);
  if (pRsp->vtableCompletedWins < 0 || pRsp->vtableCompletedWins > STREAM_CALC_REQ_MAX_WIN_NUM) {
    TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
  }

_exit:
  if (code != TSDB_CODE_SUCCESS) {
    *pRsp = (SSTriggerCalcResponse){0};
  }
  tDecoderClear(&decoder);
  return code;
}

void tDestroySTriggerCalcRequest(SSTriggerCalcRequest* pReq) {
  if (pReq != NULL) {
    taosArrayDestroyEx(pReq->createGroups, tDestroyStreamCreateGroup);
    pReq->createGroups = NULL;
    if (pReq->params != NULL) {
      taosArrayDestroyEx(pReq->params, tDestroySSTriggerCalcParam);
      pReq->params = NULL;
    }
    if (pReq->groupColVals != NULL) {
      taosArrayDestroyEx(pReq->groupColVals, tDestroySStreamGroupValue);
      pReq->groupColVals = NULL;
    }
    if (pReq->pGroupCalcInfos != NULL) {
      tSimpleHashCleanup(pReq->pGroupCalcInfos);
      pReq->pGroupCalcInfos = NULL;
    }
    if (pReq->pGroupReadInfos != NULL) {
      tSimpleHashCleanup(pReq->pGroupReadInfos);
      pReq->pGroupReadInfos = NULL;
    }
    tDestroyStreamContextPolicy(&pReq->pContextPolicy);
    tDestroyStreamAncestorContext(&pReq->pAncestorContext);
    tDestroyStreamContextFrames(&pReq->pContextFrames);
    blockDataDestroy(pReq->pOutBlock);
    pReq->pOutBlock = NULL;
    tDestroySStreamRunnerFetchFrame(&pReq->outFrame);
    tDestroySStreamRunnerFetchBatch(&pReq->outBatch);
    pReq->progressStepId = 0;
    pReq->progressRequestToken = 0;
  }
}

int32_t tSerializeSTriggerDropTableRequest(void* buf, int32_t bufLen, const SSTriggerDropRequest* pReq) {
  SEncoder encoder = {0};
  int32_t  code = TSDB_CODE_SUCCESS;
  int32_t  lino = 0;
  int32_t  tlen = 0;

  tEncoderInit(&encoder, buf, bufLen);
  TAOS_CHECK_EXIT(tStartEncode(&encoder));

  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->streamId));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->runnerTaskId));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->sessionId));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->gid));

  TAOS_CHECK_EXIT(tSerializeStriggerGroupColVals(&encoder, pReq->groupColVals, -1));

  tEndEncode(&encoder);

_exit:
  if (code != TSDB_CODE_SUCCESS) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSTriggerDropTableRequest(void* buf, int32_t bufLen, SSTriggerDropRequest* pReq) {
  SDecoder decoder = {0};
  int32_t  code = TSDB_CODE_SUCCESS;
  int32_t  lino = 0;

  tDecoderInit(&decoder, buf, bufLen);
  TAOS_CHECK_EXIT(tStartDecode(&decoder));

  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->streamId));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->runnerTaskId));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->sessionId));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->gid));

  TAOS_CHECK_EXIT(tDeserializeStriggerGroupColVals(&decoder, &pReq->groupColVals));

  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

void tDestroySSTriggerDropRequest(SSTriggerDropRequest* pReq) {
  if (pReq != NULL) {
    if (pReq->groupColVals != NULL) {
      taosArrayDestroyEx(pReq->groupColVals, tDestroySStreamGroupValue);
      pReq->groupColVals = NULL;
    }
  }
}

int32_t tSerializeSTriggerCtrlRequest(void* buf, int32_t bufLen, const SSTriggerCtrlRequest* pReq) {
  SEncoder encoder = {0};
  int32_t  code = TSDB_CODE_SUCCESS;
  int32_t  lino = 0;
  int32_t  tlen = 0;

  tEncoderInit(&encoder, buf, bufLen);
  TAOS_CHECK_EXIT(tStartEncode(&encoder));

  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->type));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->streamId));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->taskId));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->sessionId));
  if (pReq->type == STRIGGER_CTRL_REBIND_READER || pReq->type == STRIGGER_CTRL_READER_BOUND) {
    TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->readerTaskId));
  }

  tEndEncode(&encoder);

_exit:
  if (code != TSDB_CODE_SUCCESS) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSTriggerCtrlRequest(void* buf, int32_t bufLen, SSTriggerCtrlRequest* pReq) {
  SDecoder decoder = {0};
  int32_t  code = TSDB_CODE_SUCCESS;
  int32_t  lino = 0;

  tDecoderInit(&decoder, buf, bufLen);
  TAOS_CHECK_EXIT(tStartDecode(&decoder));

  int32_t type = 0;
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &type));
  pReq->type = type;
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->streamId));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->taskId));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->sessionId));
  if (pReq->type == STRIGGER_CTRL_REBIND_READER || pReq->type == STRIGGER_CTRL_READER_BOUND) {
    TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->readerTaskId));
  }

  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

int32_t tSerializeStRtFuncInfo(SEncoder* pEncoder, const SStreamRuntimeFuncInfo* pInfo, bool needStreamRtInfo,
                               bool needStreamGrpInfo) {
  int32_t code = 0, lino = 0;
  TAOS_CHECK_EXIT(tEncodeI8(pEncoder, pInfo->isMultiGroupCalc));
  TAOS_CHECK_EXIT(tEncodeI8(pEncoder, pInfo->stbPartByTbname));
  TAOS_CHECK_EXIT(tEncodeBool(pEncoder, needStreamRtInfo));
  TAOS_CHECK_EXIT(tEncodeBool(pEncoder, needStreamGrpInfo));
  if (pInfo->isMultiGroupCalc) {
    if (needStreamRtInfo) {
      if (needStreamGrpInfo) {
        int32_t nGroups = taosArrayGetSize(pInfo->curGrpRead);
        TAOS_CHECK_EXIT(tEncodeI32(pEncoder, nGroups));
        const int8_t withGrpCalcInfo = 1;
        for (int32_t i = 0; i < nGroups; ++i) {
          SSTriggerGroupReadInfo* pReadInfo = TARRAY_GET_ELEM(pInfo->curGrpRead, i);
          TAOS_CHECK_EXIT(tSerializeSSTriggerGroupReadInfo(pEncoder, pReadInfo));
        }

        TAOS_CHECK_EXIT(tEncodeI8(pEncoder, withGrpCalcInfo));
        if (withGrpCalcInfo) {
          const int32_t nCalcGroups = tSimpleHashGetSize(pInfo->pGroupCalcInfos);
          TAOS_CHECK_EXIT(tEncodeI32(pEncoder, nCalcGroups));
          int32_t                 iter = 0;
          SSTriggerGroupCalcInfo* pCalcInfo = tSimpleHashIterate(pInfo->pGroupCalcInfos, NULL, &iter);
          while (pCalcInfo != NULL) {
            int64_t* gid = tSimpleHashGetKey(pCalcInfo, NULL);
            TAOS_CHECK_EXIT(tEncodeI64(pEncoder, *gid));
            TAOS_CHECK_EXIT(tSerializeSSTriggerGroupCalcInfo(pEncoder, pCalcInfo));
            pCalcInfo = tSimpleHashIterate(pInfo->pGroupCalcInfos, pCalcInfo, &iter);
          }
        }
      } else {
        int32_t nGroups = tSimpleHashGetSize(pInfo->pGroupCalcInfos);
        TAOS_CHECK_EXIT(tEncodeI32(pEncoder, nGroups));
        int32_t                 iter1 = 0;
        SSTriggerGroupCalcInfo* pCalcInfo = tSimpleHashIterate(pInfo->pGroupCalcInfos, NULL, &iter1);
        while (pCalcInfo != NULL) {
          int64_t* gid = tSimpleHashGetKey(pCalcInfo, NULL);
          TAOS_CHECK_EXIT(tEncodeI64(pEncoder, *gid));
          TAOS_CHECK_EXIT(tSerializeSSTriggerGroupCalcInfo(pEncoder, pCalcInfo));
          pCalcInfo = tSimpleHashIterate(pInfo->pGroupCalcInfos, pCalcInfo, &iter1);
        }

        int32_t nVnodes = tSimpleHashGetSize(pInfo->pGroupReadInfos);
        TAOS_CHECK_EXIT(tEncodeI32(pEncoder, nVnodes));
        int32_t iter2 = 0;
        void*   px = tSimpleHashIterate(pInfo->pGroupReadInfos, NULL, &iter2);
        while (px != NULL) {
          int32_t* vgId = tSimpleHashGetKey(px, NULL);
          TAOS_CHECK_EXIT(tEncodeI32(pEncoder, *vgId));
          SArray* pInfos = *(SArray**)px;
          int32_t nGroups = taosArrayGetSize(pInfos);
          TAOS_CHECK_EXIT(tEncodeI32(pEncoder, nGroups));
          for (int32_t i = 0; i < nGroups; ++i) {
            SSTriggerGroupReadInfo* pReadInfo = TARRAY_GET_ELEM(pInfos, i);
            TAOS_CHECK_EXIT(tSerializeSSTriggerGroupReadInfo(pEncoder, pReadInfo));
          }
          px = tSimpleHashIterate(pInfo->pGroupReadInfos, px, &iter2);
        }
      }
    }
  } else {
    TAOS_CHECK_EXIT(tSerializeSTriggerCalcParam(pEncoder, pInfo->pStreamPesudoFuncVals, true, needStreamRtInfo));
    TAOS_CHECK_EXIT(tSerializeStriggerGroupColVals(pEncoder, pInfo->pStreamPartColVals, -1));
    TAOS_CHECK_EXIT(tEncodeI64(pEncoder, pInfo->groupId));
    TAOS_CHECK_EXIT(tEncodeI32(pEncoder, pInfo->rollupTbCount));
  }

  TAOS_CHECK_EXIT(tEncodeI64(pEncoder, pInfo->curWindow.skey));
  TAOS_CHECK_EXIT(tEncodeI64(pEncoder, pInfo->curWindow.ekey));
  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, pInfo->curIdx));
  TAOS_CHECK_EXIT(tEncodeI64(pEncoder, pInfo->sessionId));
  TAOS_CHECK_EXIT(tEncodeBool(pEncoder, pInfo->withExternalWindow));
  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, pInfo->triggerType));
  TAOS_CHECK_EXIT(tEncodeBool(pEncoder, pInfo->isWindowTrigger));
  TAOS_CHECK_EXIT(tEncodeI8(pEncoder, pInfo->precision));
  TAOS_CHECK_EXIT(tEncodeU64(pEncoder, pInfo->streamGen));
  const char* path = (pInfo->curEventConditionPath != NULL) ? pInfo->curEventConditionPath : "";
  TAOS_CHECK_EXIT(tEncodeBinary(pEncoder, (const uint8_t*)path, strlen(path) + 1));
_exit:
  return code;
}

int32_t tDeserializeStRtFuncInfo(SDecoder* pDecoder, SStreamRuntimeFuncInfo* pInfo) {
  int32_t code = 0, lino = 0;
  int32_t size = 0;
  bool needStreamRtInfo = false;
  bool needStreamGrpInfo = false;
  
  TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &pInfo->isMultiGroupCalc));
  TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &pInfo->stbPartByTbname));
  TAOS_CHECK_EXIT(tDecodeBool(pDecoder, &needStreamRtInfo));
  TAOS_CHECK_EXIT(tDecodeBool(pDecoder, &needStreamGrpInfo));
  
  if (pInfo->isMultiGroupCalc) {
    if (needStreamRtInfo) {
      if (needStreamGrpInfo) {
        int32_t nGroups = 0;
        TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &nGroups));
        if (nGroups > 0) {
          pInfo->curGrpRead = taosArrayInit_s(sizeof(SSTriggerGroupReadInfo), nGroups);
          QUERY_CHECK_NULL(pInfo->curGrpRead, code, lino, _exit, terrno);
          pInfo->curGrpReadOwnership = STREAM_GRP_READ_OWNED_DEEP;
        }
        for (int32_t j = 0; j < nGroups; ++j) {
          SSTriggerGroupReadInfo* pReadInfo = TARRAY_GET_ELEM(pInfo->curGrpRead, j);
          TAOS_CHECK_EXIT(tDeserializeSSTriggerGroupReadInfo(pDecoder, pReadInfo));
        }
        int8_t withGrpCalcInfo = 0;
        TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &withGrpCalcInfo));
        if (withGrpCalcInfo) {
          int32_t nGroups = 0;
          TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &nGroups));
          pInfo->pGroupCalcInfos = tSimpleHashInit(nGroups, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT));
          QUERY_CHECK_NULL(pInfo->pGroupCalcInfos, code, lino, _exit, terrno);
          tSimpleHashSetFreeFp(pInfo->pGroupCalcInfos, tDestroySSTriggerGroupCalcInfo);

          for (int32_t i = 0; i < nGroups; i++) {
            int64_t gid = 0;
            TAOS_CHECK_EXIT(tDecodeI64(pDecoder, &gid));
            SSTriggerGroupCalcInfo info = {0};
            TAOS_CHECK_EXIT(tSimpleHashPut(pInfo->pGroupCalcInfos, &gid, sizeof(int64_t), &info, sizeof(info)));
            SSTriggerGroupCalcInfo* pCalcInfo = tSimpleHashGet(pInfo->pGroupCalcInfos, &gid, sizeof(int64_t));
            QUERY_CHECK_NULL(pCalcInfo, code, lino, _exit, TSDB_CODE_INTERNAL_ERROR);
            TAOS_CHECK_EXIT(tDeserializeSSTriggerGroupCalcInfo(pDecoder, pCalcInfo));
          }
        }
      } else {
        int32_t nGroups = 0;
        TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &nGroups));
        pInfo->pGroupCalcInfos = tSimpleHashInit(nGroups, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT));
        QUERY_CHECK_NULL(pInfo->pGroupCalcInfos, code, lino, _exit, terrno);
        tSimpleHashSetFreeFp(pInfo->pGroupCalcInfos, tDestroySSTriggerGroupCalcInfo);

        for (int32_t i = 0; i < nGroups; i++) {
          int64_t gid = 0;
          TAOS_CHECK_EXIT(tDecodeI64(pDecoder, &gid));
          SSTriggerGroupCalcInfo info = {0};
          TAOS_CHECK_EXIT(tSimpleHashPut(pInfo->pGroupCalcInfos, &gid, sizeof(int64_t), &info, sizeof(info)));
          SSTriggerGroupCalcInfo* pCalcInfo = tSimpleHashGet(pInfo->pGroupCalcInfos, &gid, sizeof(int64_t));
          QUERY_CHECK_NULL(pCalcInfo, code, lino, _exit, TSDB_CODE_INTERNAL_ERROR);
          TAOS_CHECK_EXIT(tDeserializeSSTriggerGroupCalcInfo(pDecoder, pCalcInfo));
        }

        int32_t nVnodes = 0;
        TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &nVnodes));
        pInfo->pGroupReadInfos = tSimpleHashInit(8, taosGetDefaultHashFunction(TSDB_DATA_TYPE_INT));
        QUERY_CHECK_NULL(pInfo->pGroupReadInfos, code, lino, _exit, terrno);
        tSimpleHashSetFreeFp(pInfo->pGroupReadInfos, tDestroySSTriggerGroupReadInfoArray);
        for (int32_t i = 0; i < nVnodes; i++) {
          int32_t vgId = 0;
          TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &vgId));
          int32_t nGroups = 0;
          TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &nGroups));
          SArray* pInfos = taosArrayInit_s(sizeof(SSTriggerGroupReadInfo), nGroups);
          QUERY_CHECK_NULL(pInfos, code, lino, _exit, terrno);
          code = tSimpleHashPut(pInfo->pGroupReadInfos, &vgId, sizeof(int32_t), &pInfos, POINTER_BYTES);
          if (code != TSDB_CODE_SUCCESS) {
            taosArrayDestroy(pInfos);
            TAOS_CHECK_EXIT(code);
          }
          for (int32_t j = 0; j < nGroups; ++j) {
            SSTriggerGroupReadInfo* pReadInfo = TARRAY_GET_ELEM(pInfos, j);
            TAOS_CHECK_EXIT(tDeserializeSSTriggerGroupReadInfo(pDecoder, pReadInfo));
          }
        }
      }
    }
  } else {
    TAOS_CHECK_EXIT(tDeserializeSTriggerCalcParam(pDecoder, &pInfo->pStreamPesudoFuncVals, true));
    TAOS_CHECK_EXIT(tDeserializeStriggerGroupColVals(pDecoder, &pInfo->pStreamPartColVals));
    TAOS_CHECK_EXIT(tDecodeI64(pDecoder, &pInfo->groupId));
    TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &pInfo->rollupTbCount));
  }

  TAOS_CHECK_EXIT(tDecodeI64(pDecoder, &pInfo->curWindow.skey));
  TAOS_CHECK_EXIT(tDecodeI64(pDecoder, &pInfo->curWindow.ekey));
  TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &pInfo->curIdx));
  TAOS_CHECK_EXIT(tDecodeI64(pDecoder, &pInfo->sessionId));
  TAOS_CHECK_EXIT(tDecodeBool(pDecoder, &pInfo->withExternalWindow));
  TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &pInfo->triggerType));
  if (!tDecodeIsEnd(pDecoder)) {
    TAOS_CHECK_EXIT(tDecodeBool(pDecoder, &pInfo->isWindowTrigger));
    TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &pInfo->precision));
  }
  if (!tDecodeIsEnd(pDecoder)) {
    TAOS_CHECK_EXIT(tDecodeU64(pDecoder, &pInfo->streamGen));
  }
  if (!tDecodeIsEnd(pDecoder)) {
    TAOS_CHECK_EXIT(tDecodeCStrAllocChecked(pDecoder, (void**)&pInfo->curEventConditionPath, NULL));
  }
_exit:
  return code;
}

void tClearStreamCurrentGroupRead(SStreamRuntimeFuncInfo* pInfo) {
  if (pInfo == NULL) return;
  if (pInfo->curGrpRead != NULL) {
    switch (pInfo->curGrpReadOwnership) {
      case STREAM_GRP_READ_BORROWED:
        break;
      case STREAM_GRP_READ_OWNED_SHALLOW_VIEW:
        taosArrayDestroy(pInfo->curGrpRead);
        break;
      case STREAM_GRP_READ_OWNED_DEEP:
        taosArrayDestroyEx(pInfo->curGrpRead, tDestroySSTriggerGroupReadInfo);
        break;
      default:
        uError("invalid current group read ownership:%d", pInfo->curGrpReadOwnership);
        break;
    }
  }
  pInfo->curGrpRead = NULL;
  pInfo->curGrpReadOwnership = STREAM_GRP_READ_BORROWED;
}

void tDestroyStRtFuncInfo(SStreamRuntimeFuncInfo* pInfo) {
  if (pInfo == NULL) return;
  tClearStreamCurrentGroupRead(pInfo);
  if (pInfo->pStreamPesudoFuncVals != NULL) {
    taosArrayDestroyEx(pInfo->pStreamPesudoFuncVals, tDestroySSTriggerCalcParam);
    pInfo->pStreamPesudoFuncVals = NULL;
  }
  if (pInfo->pStreamPartColVals != NULL) {
    taosArrayDestroyEx(pInfo->pStreamPartColVals, tDestroySStreamGroupValue);
    pInfo->pStreamPartColVals = NULL;
  }
  if (pInfo->pGroupCalcInfos != NULL) {
    tSimpleHashCleanup(pInfo->pGroupCalcInfos);
    pInfo->pGroupCalcInfos = NULL;
  }
  taosArrayDestroy(pInfo->pGroupCalcOrder);
  pInfo->pGroupCalcOrder = NULL;
  if (pInfo->pGroupReadInfos != NULL) {
    tSimpleHashCleanup(pInfo->pGroupReadInfos);
    pInfo->pGroupReadInfos = NULL;
  }
  if (pInfo->curEventConditionPath != NULL) {
    taosMemoryFreeClear(pInfo->curEventConditionPath);
  }
  tDestroyStreamContextPolicy(&pInfo->pContextPolicy);
  tDestroyStreamAncestorContext(&pInfo->pAncestorContext);
  if (pInfo->outNormalTable != NULL) {
    taosMemoryFreeClear(pInfo->outNormalTable);
  }
}

int32_t tSerializeSStreamMsgVTableInfo(void* buf, int32_t bufLen, const SStreamMsgVTableInfo* pRsp){
  SEncoder encoder = {0};
  int32_t  code = TSDB_CODE_SUCCESS;
  int32_t  lino = 0;
  int32_t  tlen = 0;

  tEncoderInit(&encoder, buf, bufLen);
  TAOS_CHECK_EXIT(tStartEncode(&encoder));

  int32_t size = taosArrayGetSize(pRsp->infos);
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, size));
  for (int32_t i = 0; i < size; ++i) {
    VTableInfo* info = taosArrayGet(pRsp->infos, i);
    if (info == NULL) {
      TAOS_CHECK_EXIT(terrno);
    }
    TAOS_CHECK_EXIT(tEncodeI64(&encoder, info->gId));
    TAOS_CHECK_EXIT(tEncodeI64(&encoder, info->uid));
    TAOS_CHECK_EXIT(tEncodeCStr(&encoder, info->tbName));
    TAOS_CHECK_EXIT(tEncodeSColRefWrapper(&encoder, &info->cols));
  }

  tEndEncode(&encoder);

_exit:
  if (code != TSDB_CODE_SUCCESS) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSStreamMsgVTableInfo(void* buf, int32_t bufLen, SStreamMsgVTableInfo *vTableInfo){
  SDecoder decoder = {0};
  int32_t  code = TSDB_CODE_SUCCESS;
  int32_t  lino = 0;
  int32_t  size = 0;

  tDecoderInit(&decoder, buf, bufLen);
  TAOS_CHECK_EXIT(tStartDecode(&decoder));

  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &size));
  vTableInfo->infos = taosArrayInit(size, sizeof(VTableInfo));
  if (vTableInfo->infos == NULL) {
    TAOS_CHECK_EXIT(terrno);
  }
  for (int32_t i = 0; i < size; ++i) {
    VTableInfo* info = taosArrayReserve(vTableInfo->infos, 1);
    if (info == NULL) {
      TAOS_CHECK_EXIT(terrno);
    }
    TAOS_CHECK_EXIT(tDecodeI64(&decoder, &info->gId));
    TAOS_CHECK_EXIT(tDecodeI64(&decoder, &info->uid));
    TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, info->tbName));
    TAOS_CHECK_EXIT(tDecodeSColRefWrapperEx(&decoder, &info->cols));
  }

  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}


void tDestroyVTableInfo(void *ptr) {
  if (NULL == ptr) {
    return;
  }
  VTableInfo* pTable = (VTableInfo*)ptr;
  tFreeSColRefArray(pTable->cols.pColRef, pTable->cols.nCols);
  tFreeSColRefArray(pTable->cols.pTagRef, pTable->cols.nTagRefs);
  taosMemoryFree(pTable->cols.pColRef);
  taosMemoryFree(pTable->cols.pTagRef);
}

void tDestroySStreamMsgVTableInfo(SStreamMsgVTableInfo *ptr) {
  if (ptr == NULL) return;
  taosArrayDestroyEx(ptr->infos, tDestroyVTableInfo);
  ptr->infos = NULL;
}

static int32_t encodeStreamTsInfo(SEncoder* encoder, const SArray* info) {
  int32_t size = taosArrayGetSize(info);
  TAOS_CHECK_RETURN(tEncodeI32(encoder, size));
  for (int32_t i = 0; i < size; ++i) {
    const STsInfo* point = taosArrayGet(info, i);
    TAOS_CHECK_RETURN(tEncodeI64(encoder, point->gId));
    TAOS_CHECK_RETURN(tEncodeI64(encoder, point->ts));
  }
  return TSDB_CODE_SUCCESS;
}

int32_t tSerializeSStreamTsResponse(void* buf, int32_t bufLen, const SStreamTsResponse* pRsp) {
  SEncoder encoder = {0};
  int32_t  code = TSDB_CODE_SUCCESS;
  int32_t  lino = 0;
  int32_t  tlen = 0;

  tEncoderInit(&encoder, buf, bufLen);
  TAOS_CHECK_EXIT(tStartEncode(&encoder));

  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pRsp->ver));
  TAOS_CHECK_EXIT(encodeStreamTsInfo(&encoder, pRsp->tsInfo));
  if (pRsp->withRecalcBounds) {
    TAOS_CHECK_EXIT(encodeStreamTsInfo(&encoder, pRsp->recalcFirst));
    int32_t count = taosArrayGetSize(pRsp->recalcLast);
    TAOS_CHECK_EXIT(tEncodeI32(&encoder, count));
    for (int32_t index = 0; index < count; ++index) {
      const SStreamRecalcTail* tail = taosArrayGet(pRsp->recalcLast, index);
      TAOS_CHECK_EXIT(tEncodeI64(&encoder, tail->point.gId));
      TAOS_CHECK_EXIT(tEncodeI64(&encoder, tail->point.ts));
      TAOS_CHECK_EXIT(tEncodeI64(&encoder, tail->end));
    }
  }

  if (pRsp->sourceId) TAOS_CHECK_EXIT(tEncodeU64(&encoder, pRsp->sourceId));
  tEndEncode(&encoder);

_exit:
  if (code != TSDB_CODE_SUCCESS) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

static int32_t decodeStreamTsInfo(SDecoder* decoder, SArray** info) {
  int32_t size = 0;
  TAOS_CHECK_RETURN(tDecodeI32(decoder, &size));
  if (size < 0 || (uint32_t)size > (decoder->size - decoder->pos) / (2 * sizeof(int64_t))) {
    return TSDB_CODE_INVALID_MSG;
  }
  if (size == 0) return TSDB_CODE_SUCCESS;
  *info = taosArrayInit_s(sizeof(STsInfo), size);
  if (*info == NULL) return terrno;
  for (int32_t i = 0; i < size; ++i) {
    STsInfo* point = taosArrayGet(*info, i);
    TAOS_CHECK_RETURN(tDecodeI64(decoder, &point->gId));
    TAOS_CHECK_RETURN(tDecodeI64(decoder, &point->ts));
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t decodeStreamTsResponse(void* buf, int32_t bufLen, void* pBlock, uint64_t* sourceId,
                                      SStreamTsResponse* bounds) {
  SDecoder decoder = {0};
  int32_t  code = TSDB_CODE_SUCCESS;
  int32_t  lino = 0;
  SSDataBlock *pResBlock = pBlock;

  tDecoderInit(&decoder, buf, bufLen);
  TAOS_CHECK_EXIT(tStartDecode(&decoder));

  TAOS_CHECK_EXIT(tDecodeI64(&decoder, (int64_t*)&pResBlock->info.id.groupId));
  int32_t numOfCols = 2;
  if (pResBlock->pDataBlock == NULL) {
    pResBlock->pDataBlock = taosArrayInit_s(sizeof(SColumnInfoData), numOfCols);
    if (pResBlock->pDataBlock == NULL) {
      TAOS_CHECK_EXIT(terrno);
    }
    for (int32_t i = 0; i< numOfCols; ++i) {
      SColumnInfoData *pColInfoData = taosArrayGet(pResBlock->pDataBlock, i);
      if (pColInfoData == NULL) {
        TAOS_CHECK_EXIT(terrno);
      }
      pColInfoData->info.type = TSDB_DATA_TYPE_BIGINT;
      pColInfoData->info.bytes = sizeof(int64_t);
    }
  }
  int32_t numOfRows = 0;
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &numOfRows));
  if (numOfRows < 0 || (uint32_t)numOfRows > (decoder.size - decoder.pos) / (2 * sizeof(int64_t)))
    TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
  TAOS_CHECK_EXIT(blockDataEnsureCapacity(pResBlock, numOfRows));
  for (int32_t i = 0; i < numOfRows; ++i) {
    for (int32_t j = 0; j < numOfCols; ++j) {
      SColumnInfoData *pColInfoData = taosArrayGet(pResBlock->pDataBlock, j);
      if (pColInfoData == NULL) {
        TAOS_CHECK_EXIT(terrno);
      }
      int64_t value = 0;
      TAOS_CHECK_EXIT(tDecodeI64(&decoder, &value));
      colDataSetInt64(pColInfoData, i, &value);
    }
  }

  pResBlock->info.dataLoad = 1;
  pResBlock->info.rows = numOfRows;

  if (sourceId) {
    uint64_t id = 0;
    TAOS_CHECK_EXIT(tDecodeU64(&decoder, &id));
    if (!id || !tDecodeIsEnd(&decoder)) TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
    *sourceId = id;
  }
  if (bounds != NULL && !tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(decodeStreamTsInfo(&decoder, &bounds->recalcFirst));
    int32_t count = 0;
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &count));
    if (count < 0 || (size_t)count > TD_CODER_REMAIN_CAPACITY(&decoder) / (3 * sizeof(int64_t))) {
      TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
    }
    if (count > 0) {
      bounds->recalcLast = taosArrayInit_s(sizeof(SStreamRecalcTail), count);
      if (bounds->recalcLast == NULL) TAOS_CHECK_EXIT(terrno);
      for (int32_t index = 0; index < count; ++index) {
        SStreamRecalcTail* tail = taosArrayGet(bounds->recalcLast, index);
        TAOS_CHECK_EXIT(tDecodeI64(&decoder, &tail->point.gId));
        TAOS_CHECK_EXIT(tDecodeI64(&decoder, &tail->point.ts));
        TAOS_CHECK_EXIT(tDecodeI64(&decoder, &tail->end));
      }
    }
    if (!tDecodeIsEnd(&decoder)) TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
    bounds->withRecalcBounds = true;
  }
  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

int32_t tDeserializeSStreamTsResponse(void* buf, int32_t bufLen, void* block) {
  return decodeStreamTsResponse(buf, bufLen, block, NULL, NULL);
}

int32_t tDeserializeTimeAlignBoundRsp(void* buf, int32_t bufLen, void* block, uint64_t* sourceId) {
  return decodeStreamTsResponse(buf, bufLen, block, sourceId, NULL);
}

int32_t tDeserializeStreamFirstTsResponse(void* buf, int32_t bufLen, void* block, SStreamTsResponse* bounds) {
  return decodeStreamTsResponse(buf, bufLen, block, NULL, bounds);
}

static int32_t encodeData(SEncoder* encoder, void* pBlock, SSHashObj* indexHash) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  int32_t len = 0;
  if (encoder->data == NULL){
    len = blockGetEncodeSize(pBlock);
    if (len < 0) {
      TAOS_CHECK_EXIT(terrno);
    }
  } else {
    len = blockEncode(pBlock, (char*)(encoder->data + encoder->pos), encoder->size - encoder->pos, blockDataGetNumOfCols(pBlock));
    if (len < 0) {
      TAOS_CHECK_EXIT(terrno);
    }
  }
  TAOS_CHECK_EXIT(streamEncoderEnsureSize(encoder, (uint64_t)len));
  encoder->pos += (uint32_t)len;

  if (indexHash == NULL) {
    goto _exit;
  } 
  
  TAOS_CHECK_EXIT(streamEncoderEnsureSize(encoder, sizeof(uint32_t)));
  uint32_t pos = encoder->pos;
  encoder->pos += sizeof(uint32_t); // reserve space for tables
  int32_t tables = 0;
  
  void*   pe = NULL;
  int32_t iter = 0;
  while ((pe = tSimpleHashIterate(indexHash, pe, &iter)) != NULL) {
    SStreamWalDataSlice* pInfo = (SStreamWalDataSlice*)pe;
    if (pInfo->gId == -1){
      continue;
    }
    int64_t uid = pInfo->uid;
    if (uid == 0) {
      uid = *(int64_t*)(tSimpleHashGetKey(pe, NULL));
    }
    TAOS_CHECK_EXIT(streamEncoderEnsureSize(
        encoder, sizeof(int64_t) + sizeof(uint64_t) + 2 * sizeof(int32_t)));
    TAOS_CHECK_EXIT(tEncodeI64(encoder, uid));
    TAOS_CHECK_EXIT(tEncodeU64(encoder, pInfo->gId));
    TAOS_CHECK_EXIT(tEncodeI32(encoder, pInfo->startRowIdx));
    TAOS_CHECK_EXIT(tEncodeI32(encoder, pInfo->numRows));
    tables++;
  }
  uint32_t tmpPos = encoder->pos;
  encoder->pos = pos;
  TAOS_CHECK_EXIT(tEncodeI32(encoder, tables));
  encoder->pos = tmpPos;
_exit:
  return code;
}

int32_t tStreamWalPhysicalTsSlot(const SSDataBlock* block) {
  int32_t n = block ? blockDataGetNumOfCols(block) : 0;
  if (n < 2) return -1;
  const SColumnInfoData* col = taosArrayGet(block->pDataBlock, n - 2);
  return col->info.colId == STREAM_WAL_PHYSICAL_TS_COL_ID ? n - 2 : -1;
}

// Each mask describes 64 projected slots. A set bit distinguishes explicit NULL from an omitted value.
static int32_t walMaskStart(int32_t end) { return end - (end + 64) / 65; }

int32_t tStreamWalNullMaskSlot(const SSDataBlock* block) {
  int32_t end = block ? blockDataGetNumOfCols(block) - 1 : 0;
  if (tStreamWalPhysicalTsSlot(block) >= 0) --end;
  if (end < 2) return -1;
  const SColumnInfoData* last = taosArrayGet(block->pDataBlock, end - 1);
  return last->info.colId == STREAM_WAL_NULL_MASK_COL_ID ? walMaskStart(end) : -1;
}

enum {
  WAL_DATA_WITH_PHYSICAL_TS = 2,
  WAL_DATA_WITH_MASKS = 3,
  WAL_DATA_WITH_MASKS_AND_TS = 4,
  WAL_DATA_HAS_REPLAY_START = 8,
  WAL_DATA_BLOCK_MASK = WAL_DATA_HAS_REPLAY_START - 1,
};

static bool walPhysicalKeyColumnsValid(const SSDataBlock* block) {
  int32_t n = blockDataGetNumOfCols(block);
  if (n < 3) return false;
  for (int32_t slot = n - 2; slot < n; ++slot) {
    const SColumnInfoData* col = taosArrayGet(block->pDataBlock, slot);
    if (col->info.type != TSDB_DATA_TYPE_BIGINT || col->info.bytes != sizeof(int64_t) || !col->pData) return false;
  }
  return true;
}

static int32_t encodeBlock(SEncoder* encoder, void* block, SSHashObj* indexHash, bool replayStartResolved,
                           int64_t replayStartVer) {
  int32_t  code = TSDB_CODE_SUCCESS;
  int32_t  lino = 0;
  TAOS_CHECK_EXIT(streamEncoderEnsureSize(encoder, sizeof(int8_t)));
  if (block != NULL && ((SSDataBlock*)block)->info.rows > 0) {
    int8_t flag = indexHash && tStreamWalPhysicalTsSlot(block) >= 0 ? WAL_DATA_WITH_PHYSICAL_TS : 1;
    if (flag == WAL_DATA_WITH_PHYSICAL_TS && !walPhysicalKeyColumnsValid(block)) TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
    if (indexHash && tStreamWalNullMaskSlot(block) >= 0)
      flag = flag == WAL_DATA_WITH_PHYSICAL_TS ? WAL_DATA_WITH_MASKS_AND_TS : WAL_DATA_WITH_MASKS;
    if (replayStartResolved) flag |= WAL_DATA_HAS_REPLAY_START;
    TAOS_CHECK_EXIT(tEncodeI8(encoder, flag));
    if (replayStartResolved) {
      TAOS_CHECK_EXIT(streamEncoderEnsureSize(encoder, sizeof(int64_t)));
      TAOS_CHECK_EXIT(tEncodeI64(encoder, replayStartVer));
    }
    TAOS_CHECK_EXIT(encodeData(encoder, block, indexHash));
  } else {
    int8_t flag = replayStartResolved ? WAL_DATA_HAS_REPLAY_START : 0;
    TAOS_CHECK_EXIT(tEncodeI8(encoder, flag));
    if (replayStartResolved) {
      TAOS_CHECK_EXIT(streamEncoderEnsureSize(encoder, sizeof(int64_t)));
      TAOS_CHECK_EXIT(tEncodeI64(encoder, replayStartVer));
    }
  }

_exit:
  return code;
}

static int32_t encodeGroupInfos(SEncoder* pEncoder, const SArray* pGroupInfos) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  int32_t size = pGroupInfos == NULL ? 0 : taosArrayGetSize(pGroupInfos);

  TAOS_CHECK_EXIT(streamEncoderEnsureSize(pEncoder, sizeof(int32_t)));
  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, size));
  for (int32_t i = 0; i < size; ++i) {
    SStreamGroupInfoWithId* pInfo = taosArrayGet(pGroupInfos, i);
    TAOS_CHECK_EXIT(streamEncoderEnsureSize(pEncoder, sizeof(int64_t)));
    TAOS_CHECK_EXIT(tEncodeI64(pEncoder, pInfo->gid));
    TAOS_CHECK_EXIT(tSerializeStriggerGroupColVals(pEncoder, pInfo->gInfo, -1));
  }

_exit:
  return code;
}

static void destroyGroupInfoWithId(void* ptr) {
  SStreamGroupInfoWithId* pInfo = ptr;
  taosArrayDestroyEx(pInfo->gInfo, tDestroySStreamGroupValue);
  pInfo->gInfo = NULL;
}

static int32_t decodeGroupInfos(SDecoder* pDecoder, SArray** ppGroupInfos) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  int32_t size = 0;

  TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &size));
  // Each group encodes at least its gid and the group-column count.
  const uint32_t minGroupBytes = sizeof(int64_t) + sizeof(int32_t);
  TAOS_CHECK_EXIT(size < 0 || pDecoder->pos > pDecoder->size ||
                          (uint32_t)size > (pDecoder->size - pDecoder->pos) / minGroupBytes
                      ? TSDB_CODE_INVALID_MSG
                      : TSDB_CODE_SUCCESS);
  if (size == 0) {
    return TSDB_CODE_SUCCESS;
  }
  *ppGroupInfos = taosArrayInit(size, sizeof(SStreamGroupInfoWithId));
  TAOS_CHECK_EXIT(*ppGroupInfos == NULL ? terrno : TSDB_CODE_SUCCESS);
  for (int32_t i = 0; i < size; ++i) {
    SStreamGroupInfoWithId info = {0};
    TAOS_CHECK_EXIT(tDecodeI64(pDecoder, &info.gid));
    code = tDeserializeStriggerGroupColVals(pDecoder, &info.gInfo);
    if (code != TSDB_CODE_SUCCESS) {
      destroyGroupInfoWithId(&info);
      goto _exit;
    }
    if (taosArrayPush(*ppGroupInfos, &info) == NULL) {
      destroyGroupInfoWithId(&info);
      TAOS_CHECK_EXIT(terrno);
    }
  }

_exit:
  if (code != TSDB_CODE_SUCCESS) {
    taosArrayDestroyEx(*ppGroupInfos, destroyGroupInfoWithId);
    *ppGroupInfos = NULL;
  }
  return code;
}

int32_t tSerializeSStreamWalDataResponse(void* buf, int32_t bufLen, SSTriggerWalNewRsp* rsp) {
  SEncoder encoder = {0};
  int32_t  code = TSDB_CODE_SUCCESS;
  int32_t  lino = 0;
  int32_t  tlen = 0;

  tEncoderInit(&encoder, buf, bufLen);
  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(streamEncoderEnsureSize(&encoder, 0));

  TAOS_CHECK_EXIT(encodeBlock(&encoder, rsp->dataBlock, rsp->indexHash, rsp->restartReplayResolved,
                              rsp->replayStartVer));
  TAOS_CHECK_EXIT(encodeBlock(&encoder, rsp->metaBlock, NULL, false, 0));
  TAOS_CHECK_EXIT(encodeBlock(&encoder, rsp->deleteBlock, NULL, false, 0));
  TAOS_CHECK_EXIT(encodeBlock(&encoder, rsp->tableBlock, NULL, false, 0));

  TAOS_CHECK_EXIT(streamEncoderEnsureSize(&encoder, 2 * sizeof(int64_t)));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, rsp->ver));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, rsp->verTime));
  // walScanIncomplete is a trailing int8. Emit empty groupInfos first when needed so a
  // truncated optional tail of 1 byte cannot be mistaken for that flag.
  if (rsp->groupInfos != NULL || rsp->checkedHistoryVersion > 0 || rsp->walScanIncomplete) {
    TAOS_CHECK_EXIT(encodeGroupInfos(&encoder, rsp->groupInfos));
  }
  if (rsp->checkedHistoryVersion > 0) {
    TAOS_CHECK_EXIT(streamEncoderEnsureSize(&encoder, sizeof(int64_t)));
    TAOS_CHECK_EXIT(tEncodeI64(&encoder, rsp->checkedHistoryVersion));
  }
  if (rsp->walScanIncomplete) {
    TAOS_CHECK_EXIT(streamEncoderEnsureSize(&encoder, sizeof(int8_t)));
    TAOS_CHECK_EXIT(tEncodeI8(&encoder, 1));
  }
  TAOS_CHECK_EXIT(streamEncoderEnsureSize(&encoder, 0));
  tEndEncode(&encoder);

_exit:
  if (code != TSDB_CODE_SUCCESS) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

static int32_t decodeBlock(SDecoder* decoder, SSDataBlock* pBlock) {
  int32_t  code = TSDB_CODE_SUCCESS;
  int32_t  lino = 0;
  
  int8_t hasData = false;
  TAOS_CHECK_EXIT(tDecodeI8(decoder, &hasData));
  if (hasData) {
    TAOS_CHECK_EXIT(pBlock != NULL ? TSDB_CODE_SUCCESS : TSDB_CODE_INVALID_PARA);
    TAOS_CHECK_EXIT(decoder->pos <= decoder->size ? TSDB_CODE_SUCCESS : TSDB_CODE_INVALID_MSG);
    // Metadata must expose this response's columns, without tails from a previous block.
    int64_t version = pBlock->info.version;
    blockDataFreeRes(pBlock);
    pBlock->info.version = version;
    const char* pEndPos = NULL;
    TAOS_CHECK_EXIT(
        blockDecodeBounded(pBlock, (char*)decoder->data + decoder->pos, decoder->size - decoder->pos, &pEndPos));
    decoder->pos = (const uint8_t*)pEndPos - decoder->data;
  } else if (pBlock != NULL) {
    blockDataEmpty(pBlock);
  }

_exit:
  return code;
}

int32_t tDecodeSStreamWalDataRestartReplay(const void* buf, int32_t bufLen, bool* pResolved,
                                           int64_t* pReplayStartVer) {
  if (buf == NULL || bufLen <= 0 || pResolved == NULL || pReplayStartVer == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }

  SDecoder decoder = {0};
  int32_t  code = TSDB_CODE_SUCCESS;
  int32_t  lino = 0;
  int8_t   dataMarker = 0;

  *pResolved = false;
  *pReplayStartVer = 0;
  tDecoderInit(&decoder, (void*)buf, bufLen);
  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &dataMarker));
  int32_t unknownFlags = (int32_t)dataMarker & ~(int32_t)(WAL_DATA_BLOCK_MASK | WAL_DATA_HAS_REPLAY_START);
  TAOS_CHECK_EXIT(unknownFlags == 0 ? TSDB_CODE_SUCCESS : TSDB_CODE_INVALID_MSG);
  *pResolved = (dataMarker & WAL_DATA_HAS_REPLAY_START) != 0;
  if (*pResolved) {
    TAOS_CHECK_EXIT(tDecodeI64(&decoder, pReplayStartVer));
    if (*pReplayStartVer < 0) TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
  }

_exit:
  tDecoderClear(&decoder);
  return code;
}

int32_t tDeserializeSStreamWalDataResponse(void* buf, int32_t bufLen, SSTriggerWalNewRsp* pRsp, SArray* pSlices){
  SDecoder     decoder = {0};
  int32_t      code = TSDB_CODE_SUCCESS;
  int32_t      lino = 0;
  SSDataBlock* pBlock = NULL;

  TAOS_CHECK_EXIT(buf != NULL && bufLen > 0 && pRsp != NULL ? TSDB_CODE_SUCCESS : TSDB_CODE_INVALID_PARA);
  pRsp->checkedHistoryVersion = 0;
  pRsp->walScanIncomplete = false;
  pRsp->restartReplayResolved = false;
  pRsp->replayStartVer = 0;
  tDecoderInit(&decoder, buf, bufLen);
  TAOS_CHECK_EXIT(tStartDecode(&decoder));

  // decode data block
  int8_t dataMarker = 0;
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &dataMarker));
  int32_t unknownFlags =
      (int32_t)dataMarker & ~(int32_t)(WAL_DATA_BLOCK_MASK | WAL_DATA_HAS_REPLAY_START);
  TAOS_CHECK_EXIT(unknownFlags == 0 ? TSDB_CODE_SUCCESS : TSDB_CODE_INVALID_MSG);
  pRsp->restartReplayResolved = (dataMarker & WAL_DATA_HAS_REPLAY_START) != 0;
  if (pRsp->restartReplayResolved) {
    TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pRsp->replayStartVer));
  }
  int8_t hasData = dataMarker & WAL_DATA_BLOCK_MASK;
  pBlock = pRsp->dataBlock;
  if (hasData) {
    TAOS_CHECK_EXIT(hasData >= 1 && hasData <= WAL_DATA_WITH_MASKS_AND_TS ? 0 : TSDB_CODE_INVALID_MSG);
    bool physical = hasData == WAL_DATA_WITH_PHYSICAL_TS || hasData == WAL_DATA_WITH_MASKS_AND_TS;
    bool masks = hasData == WAL_DATA_WITH_MASKS || hasData == WAL_DATA_WITH_MASKS_AND_TS;
    TAOS_CHECK_EXIT(pBlock != NULL ? TSDB_CODE_SUCCESS : TSDB_CODE_INVALID_PARA);
    TAOS_CHECK_EXIT(pSlices != NULL ? TSDB_CODE_SUCCESS : TSDB_CODE_INVALID_PARA);
    TAOS_CHECK_EXIT(decoder.pos <= decoder.size ? TSDB_CODE_SUCCESS : TSDB_CODE_INVALID_MSG);
    if ((tStreamWalPhysicalTsSlot(pBlock) >= 0) != physical || (tStreamWalNullMaskSlot(pBlock) >= 0) != masks)
      blockDataFreeRes(pBlock);
    const char* pEndPos = NULL;
    TAOS_CHECK_EXIT(
        blockDecodeBounded(pBlock, (char*)decoder.data + decoder.pos, decoder.size - decoder.pos, &pEndPos));
    decoder.pos = (const uint8_t*)pEndPos - decoder.data;

    if (masks) {
      int32_t end = blockDataGetNumOfCols(pBlock) - physical - 1;
      int32_t start = walMaskStart(end);
      if (start <= 0 || end - start != (start + 63) / 64) TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
      for (int32_t i = start; i < end; ++i) {
        SColumnInfoData* mask = taosArrayGet(pBlock->pDataBlock, i);
        if (mask->info.type != TSDB_DATA_TYPE_UBIGINT || mask->info.bytes != sizeof(uint64_t) || !mask->pData)
          TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
        colDataUpdateHasNull(mask, pBlock->info.rows);
        if (mask->hasNull) TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
        mask->info.colId = STREAM_WAL_NULL_MASK_COL_ID;
      }
      const SColumnInfoData* versionCol = taosArrayGetLast(pBlock->pDataBlock);
      if (versionCol->info.type != TSDB_DATA_TYPE_BIGINT || versionCol->info.bytes != sizeof(int64_t) ||
          !versionCol->pData)
        TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
    }
    if (physical) {
      int32_t n = blockDataGetNumOfCols(pBlock);
      TAOS_CHECK_EXIT(walPhysicalKeyColumnsValid(pBlock) ? 0 : TSDB_CODE_INVALID_MSG);
      SColumnInfoData* key = taosArrayGet(pBlock->pDataBlock, n - 2);
      colDataUpdateHasNull(key, pBlock->info.rows);
      TAOS_CHECK_EXIT(key->hasNull ? TSDB_CODE_INVALID_MSG : 0);
      key->info.colId = STREAM_WAL_PHYSICAL_TS_COL_ID;
    }
    int32_t nSlices = 0;
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &nSlices));
    TAOS_CHECK_EXIT(nSlices >= 0 && decoder.pos <= decoder.size &&
                            (uint32_t)nSlices <=
                                (decoder.size - decoder.pos) / (2 * sizeof(int64_t) + 2 * sizeof(int32_t))
                        ? TSDB_CODE_SUCCESS
                        : TSDB_CODE_INVALID_MSG);
    TAOS_CHECK_EXIT(taosArrayEnsureCap(pSlices, nSlices));
    taosArrayClear(pSlices);
    int64_t  uid = 0;
    uint64_t gid = 0;
    int32_t  startIdx = 0;
    int32_t  numRows = 0;
    for (int32_t i = 0; i < nSlices; i++) {
      TAOS_CHECK_EXIT(tDecodeI64(&decoder, &uid));
      TAOS_CHECK_EXIT(tDecodeU64(&decoder, &gid));
      TAOS_CHECK_EXIT(tDecodeI32(&decoder, &startIdx));
      TAOS_CHECK_EXIT(tDecodeI32(&decoder, &numRows));
      TAOS_CHECK_EXIT(startIdx >= 0 && numRows >= 0 && startIdx <= pBlock->info.rows &&
                              numRows <= pBlock->info.rows - startIdx
                          ? TSDB_CODE_SUCCESS
                          : TSDB_CODE_INVALID_MSG);
      int32_t endIdx = startIdx + numRows;
      int64_t value[3] = {gid, uid, (int64_t)startIdx << 32 | endIdx};
      void*   px = taosArrayPush(pSlices, value);
      if (px == NULL) {
        code = terrno;
        goto _exit;
      }
    }
  } else if (pBlock != NULL) {
    blockDataEmpty(pBlock);
    taosArrayClear(pSlices);
  }

  TAOS_CHECK_EXIT(decodeBlock(&decoder, pRsp->metaBlock));
  TAOS_CHECK_EXIT(decodeBlock(&decoder, pRsp->deleteBlock));
  TAOS_CHECK_EXIT(decodeBlock(&decoder, pRsp->tableBlock));
  
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pRsp->ver));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pRsp->verTime));
  if (!tDecodeIsEnd(&decoder)) {
    // A lone trailing byte is a truncated groupInfos count, not walScanIncomplete.
    TAOS_CHECK_EXIT(decoder.size - decoder.pos > (uint32_t)sizeof(int8_t) ? TSDB_CODE_SUCCESS
                                                                        : TSDB_CODE_INVALID_MSG);
    TAOS_CHECK_EXIT(decodeGroupInfos(&decoder, &pRsp->groupInfos));
  }
  if (!tDecodeIsEnd(&decoder) && decoder.size - decoder.pos > (uint32_t)sizeof(int8_t)) {
    TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pRsp->checkedHistoryVersion));
    if (pRsp->checkedHistoryVersion <= 0) TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
  }
  if (!tDecodeIsEnd(&decoder)) {
    int8_t incomplete = 0;
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &incomplete));
    TAOS_CHECK_EXIT((incomplete == 0 || incomplete == 1) ? TSDB_CODE_SUCCESS : TSDB_CODE_INVALID_MSG);
    pRsp->walScanIncomplete = incomplete == 1;
  }

  TAOS_CHECK_EXIT(tDecodeIsEnd(&decoder) ? TSDB_CODE_SUCCESS : TSDB_CODE_INVALID_MSG);
  tEndDecode(&decoder);

_exit:
  if (code != TSDB_CODE_SUCCESS) {
    uError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
    taosArrayDestroyEx(pRsp->groupInfos, destroyGroupInfoWithId);
    pRsp->groupInfos = NULL;
  }
  tDecoderClear(&decoder);
  return code;
}

// ========== SVTableRefResolve serde ==========

int32_t tSerializeSVTableRefResolveReq(void *buf, int32_t bufLen, const SVTableRefResolveReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino = 0;

  tEncoderInit(&encoder, buf, bufLen);
  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->ver));

  // Table-grouped format: each group = (dbName, tableName, cols[])
  int32_t nGroups = (pReq->groups != NULL) ? taosArrayGetSize(pReq->groups) : 0;
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, nGroups));
  for (int32_t i = 0; i < nGroups; ++i) {
    SVTableRefResolveGroupItem *g = taosArrayGet(pReq->groups, i);
    TAOS_CHECK_EXIT(tEncodeCStr(&encoder, g->dbName));
    TAOS_CHECK_EXIT(tEncodeCStr(&encoder, g->tableName));
    int32_t nCols = (g->cols != NULL) ? taosArrayGetSize(g->cols) : 0;
    TAOS_CHECK_EXIT(tEncodeI32(&encoder, nCols));
    for (int32_t j = 0; j < nCols; ++j) {
      SVTableRefResolveColSpec *c = taosArrayGet(g->cols, j);
      TAOS_CHECK_EXIT(tEncodeCStr(&encoder, c->colName));
      TAOS_CHECK_EXIT(tEncodeI8(&encoder, c->kind));
    }
  }

  // Trailing optional field. It sits after the group payload on purpose so a peer
  // built before txn propagation simply stops decoding earlier and still parses
  // the frame; it then resolves against the committed snapshot like it used to.
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->txnId));

  tEndEncode(&encoder);

_exit:
  if (code) {
    tEncoderClear(&encoder);
    return -1;
  } else {
    int32_t tlen = encoder.pos;
    tEncoderClear(&encoder);
    return tlen;
  }
}

int32_t tDeserializeSVTableRefResolveReq(void *buf, int32_t bufLen, SVTableRefResolveReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino = 0;
  SArray  *pendingCols = NULL;  // track cols not yet pushed to groups

  tDecoderInit(&decoder, buf, bufLen);
  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->ver));

  // Table-grouped format
  int32_t nGroups = 0;
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &nGroups));
  if (nGroups > 0) {
    pReq->groups = taosArrayInit(nGroups, sizeof(SVTableRefResolveGroupItem));
    if (pReq->groups == NULL) {
      code = terrno;
      goto _exit;
    }
  }

  for (int32_t i = 0; i < nGroups; ++i) {
    SVTableRefResolveGroupItem g = {0};
    TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, g.dbName));
    TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, g.tableName));
    int32_t nCols = 0;
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &nCols));
    if (nCols > 0) {
      g.cols = taosArrayInit(nCols, sizeof(SVTableRefResolveColSpec));
      if (g.cols == NULL) {
        code = terrno;
        goto _exit;
      }
    }
    pendingCols = g.cols;  // track in case we fail before push
    for (int32_t j = 0; j < nCols; ++j) {
      SVTableRefResolveColSpec c = {0};
      TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, c.colName));
      TAOS_CHECK_EXIT(tDecodeI8(&decoder, &c.kind));
      if (taosArrayPush(g.cols, &c) == NULL) {
        code = terrno;
        goto _exit;
      }
    }
    if (taosArrayPush(pReq->groups, &g) == NULL) {
      if (g.cols != NULL) taosArrayDestroy(g.cols);
      pendingCols = NULL;
      code = terrno;
      goto _exit;
    }
    pendingCols = NULL;  // ownership transferred to groups
  }

  // Trailing optional field: absent in frames produced before txn propagation
  // existed. Missing it degrades this request to the committed snapshot instead
  // of failing the whole RPC, so a mixed-version cluster keeps resolving refs.
  if (decoder.size - decoder.pos >= (int32_t)sizeof(int64_t)) {
    TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->txnId));
  } else {
    pReq->txnId = 0;
  }

  tEndDecode(&decoder);

_exit:
  if (code) {
    // Free cols array that was allocated but never pushed to groups.
    taosArrayDestroy(pendingCols);
    if (pReq->groups != NULL) {
      for (int32_t i = 0; i < taosArrayGetSize(pReq->groups); ++i) {
        SVTableRefResolveGroupItem *g = taosArrayGet(pReq->groups, i);
        taosArrayDestroy(g->cols);
      }
      taosArrayDestroy(pReq->groups);
      pReq->groups = NULL;
    }
    tDecoderClear(&decoder);
    return -1;
  }
  tDecoderClear(&decoder);
  return 0;
}

void tFreeSVTableRefResolveReq(SVTableRefResolveReq *pReq) {
  if (pReq == NULL) return;
  if (pReq->groups != NULL) {
    for (int32_t i = 0; i < taosArrayGetSize(pReq->groups); ++i) {
      SVTableRefResolveGroupItem *g = taosArrayGet(pReq->groups, i);
      taosArrayDestroy(g->cols);
    }
    taosArrayDestroy(pReq->groups);
    pReq->groups = NULL;
  }
}

int32_t tSerializeSVTableRefResolveRsp(void *buf, int32_t bufLen, const SVTableRefResolveRsp *pRsp) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino = 0;

  tEncoderInit(&encoder, buf, bufLen);
  TAOS_CHECK_EXIT(tStartEncode(&encoder));

  int32_t n = (pRsp->items != NULL) ? taosArrayGetSize(pRsp->items) : 0;
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, n));

  for (int32_t i = 0; i < n; ++i) {
    SVTableRefResolveRspItem *p = taosArrayGet(pRsp->items, i);
    TAOS_CHECK_EXIT(tEncodeI32(&encoder, p->code));
    TAOS_CHECK_EXIT(tEncodeI8 (&encoder, p->terminated));
    TAOS_CHECK_EXIT(tEncodeI8 (&encoder, p->nextRef.kind));
    TAOS_CHECK_EXIT(tEncodeBool(&encoder, p->nextRef.hasRef));
    TAOS_CHECK_EXIT(tEncodeI8 (&encoder, p->nextRef.refType));
    TAOS_CHECK_EXIT(tEncodeCStr(&encoder, p->nextRef.refSourceName));
    TAOS_CHECK_EXIT(tEncodeCStr(&encoder, p->nextRef.refSchemaName));
    TAOS_CHECK_EXIT(tEncodeCStr(&encoder, p->nextRef.refDbName));
    TAOS_CHECK_EXIT(tEncodeCStr(&encoder, p->nextRef.refTableName));
    TAOS_CHECK_EXIT(tEncodeCStr(&encoder, p->nextRef.refColName));
    TAOS_CHECK_EXIT(tEncodeI8 (&encoder, p->tagType));
    TAOS_CHECK_EXIT(tEncodeI32(&encoder, p->tagLen));

    // Only write tagData when terminated=true AND kind=TAG
    if (p->terminated && p->nextRef.kind == STREAM_VREF_KIND_TAG && p->tagLen > 0) {
      TAOS_CHECK_EXIT(tEncodeBinary(&encoder, (const uint8_t*)p->tagData, p->tagLen));
    }
  }

  // Append an optional extension after the legacy item array. Older readers
  // skip this tail; newer readers also accept responses without the extension.
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, 1));
  for (int32_t i = 0; i < n; ++i) {
    SVTableRefResolveRspItem *p = taosArrayGet(pRsp->items, i);
    QUERY_CHECK_CONDITION(p->nextRef.tagCondLen >= 0 &&
                              p->nextRef.tagCondLen <= STREAM_EXT_SOURCE_IDENTITY_MAX_TAG_COND_LEN,
                          code, lino, _exit, TSDB_CODE_INVALID_MSG);
    TAOS_CHECK_EXIT(tEncodeI32(&encoder, p->nextRef.tagCondLen));
    if (p->nextRef.tagCondLen > 0) {
      QUERY_CHECK_CONDITION(p->nextRef.tagCondJson != NULL, code, lino, _exit, TSDB_CODE_INVALID_MSG);
      TAOS_CHECK_EXIT(tEncodeBinary(&encoder, (const uint8_t *)p->nextRef.tagCondJson, p->nextRef.tagCondLen));
    }
  }

  // Keep the legacy item and tagCond layouts intact. Older readers skip this
  // optional tail; a response without it retains the legacy zero-length NULL.
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, 1));
  for (int32_t i = 0; i < n; ++i) {
    SVTableRefResolveRspItem* p = taosArrayGet(pRsp->items, i);
    bool emptyTag = p->terminated && p->nextRef.kind == STREAM_VREF_KIND_TAG && IS_VAR_DATA_TYPE(p->tagType) &&
                    p->tagLen == 0 && p->tagData != NULL;
    TAOS_CHECK_EXIT(tEncodeBool(&encoder, emptyTag));
  }

  // Optional physical identity tail; old peers skip it. Keep the legacy frame
  // byte-for-byte compatible when no identity is available. This is the final
  // extension: if omitted, no later extension may follow without a format change.
  bool hasPhysicalIdentity = false;
  for (int32_t i = 0; i < n; ++i) {
    SVTableRefResolveRspItem* p = taosArrayGet(pRsp->items, i);
    hasPhysicalIdentity = hasPhysicalIdentity || p->physicalUid != 0;
  }
  if (hasPhysicalIdentity) {
    TAOS_CHECK_EXIT(tEncodeI8(&encoder, 1));
    for (int32_t i = 0; i < n; ++i) {
      SVTableRefResolveRspItem* p = taosArrayGet(pRsp->items, i);
      TAOS_CHECK_EXIT(tEncodeI64(&encoder, p->physicalUid));
    }
  }

  tEndEncode(&encoder);

_exit:
  if (code) {
    tEncoderClear(&encoder);
    return -1;
  } else {
    int32_t tlen = encoder.pos;
    tEncoderClear(&encoder);
    return tlen;
  }
}

int32_t tDeserializeSVTableRefResolveRsp(void *buf, int32_t bufLen, SVTableRefResolveRsp *pRsp) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino = 0;
  SVTableRefResolveRspItem item = {0};

  tDecoderInit(&decoder, buf, bufLen);
  TAOS_CHECK_EXIT(tStartDecode(&decoder));

  int32_t n = 0;
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &n));
  if (n > 0) {
    pRsp->items = taosArrayInit(n, sizeof(SVTableRefResolveRspItem));
    if (pRsp->items == NULL) {
      code = terrno;
      goto _exit;
    }
  }

  for (int32_t i = 0; i < n; ++i) {
    memset(&item, 0, sizeof(item));
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &item.code));
    TAOS_CHECK_EXIT(tDecodeI8 (&decoder, (int8_t*)&item.terminated));
    TAOS_CHECK_EXIT(tDecodeI8 (&decoder, &item.nextRef.kind));
    TAOS_CHECK_EXIT(tDecodeBool(&decoder, &item.nextRef.hasRef));
    TAOS_CHECK_EXIT(tDecodeI8 (&decoder, &item.nextRef.refType));
    TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, item.nextRef.refSourceName));
    TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, item.nextRef.refSchemaName));
    TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, item.nextRef.refDbName));
    TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, item.nextRef.refTableName));
    TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, item.nextRef.refColName));
    TAOS_CHECK_EXIT(tDecodeI8 (&decoder, &item.tagType));
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &item.tagLen));

    // Only read tagData when terminated=true AND kind=TAG AND tagLen>0
    if (item.terminated && item.nextRef.kind == STREAM_VREF_KIND_TAG && item.tagLen > 0) {
      item.tagData = taosMemoryMalloc(item.tagLen);
      if (item.tagData == NULL) {
        code = terrno;
        goto _exit;
      }
      // Free the just-allocated tagData on decode failure: the stack-local
      // `item` is not in pRsp->items yet, so the _exit cleanup loop would
      // otherwise miss it and leak this buffer.
      code = tDecodeBinaryTo(&decoder, (uint8_t*)item.tagData, item.tagLen);
      if (code) {
        taosMemoryFreeClear(item.tagData);
        lino = __LINE__;
        goto _exit;
      }
    } else {
      item.tagData = NULL;
    }

    if (taosArrayPush(pRsp->items, &item) == NULL) {
      if (item.tagData != NULL) {
        taosMemoryFreeClear(item.tagData);
      }
      taosMemoryFreeClear(item.nextRef.tagCondJson);
      code = terrno;
      goto _exit;
    }
    item.tagData = NULL;
    item.nextRef.tagCondJson = NULL;
  }

  if (!tDecodeIsEnd(&decoder)) {
    int8_t extensionVersion = 0;
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &extensionVersion));
    QUERY_CHECK_CONDITION(extensionVersion == 1, code, lino, _exit, TSDB_CODE_INVALID_MSG);
    for (int32_t i = 0; i < n; ++i) {
      SVTableRefResolveRspItem *p = taosArrayGet(pRsp->items, i);
      TAOS_CHECK_EXIT(tDecodeI32(&decoder, &p->nextRef.tagCondLen));
      QUERY_CHECK_CONDITION(p->nextRef.tagCondLen >= 0 &&
                                p->nextRef.tagCondLen <= STREAM_EXT_SOURCE_IDENTITY_MAX_TAG_COND_LEN,
                            code, lino, _exit, TSDB_CODE_INVALID_MSG);
      if (p->nextRef.tagCondLen > 0) {
        uint8_t *data = NULL;
        uint32_t dataLen = 0;
        TAOS_CHECK_EXIT(tDecodeBinary(&decoder, &data, &dataLen));
        QUERY_CHECK_CONDITION(dataLen == p->nextRef.tagCondLen, code, lino, _exit, TSDB_CODE_INVALID_MSG);
        p->nextRef.tagCondJson = taosMemoryMalloc((size_t)dataLen + 1);
        QUERY_CHECK_NULL(p->nextRef.tagCondJson, code, lino, _exit, terrno);
        memcpy(p->nextRef.tagCondJson, data, dataLen);
        p->nextRef.tagCondJson[dataLen] = '\0';
      }
    }
  }

  if (!tDecodeIsEnd(&decoder)) {
    int8_t extensionVersion = 0;
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &extensionVersion));
    QUERY_CHECK_CONDITION(extensionVersion == 1, code, lino, _exit, TSDB_CODE_INVALID_MSG);
    for (int32_t i = 0; i < n; ++i) {
      SVTableRefResolveRspItem* p = taosArrayGet(pRsp->items, i);
      bool                      emptyTag = false;
      TAOS_CHECK_EXIT(tDecodeBool(&decoder, &emptyTag));
      if (emptyTag) {
        QUERY_CHECK_CONDITION(
            p->terminated && p->nextRef.kind == STREAM_VREF_KIND_TAG && IS_VAR_DATA_TYPE(p->tagType) && p->tagLen == 0,
            code, lino, _exit, TSDB_CODE_INVALID_MSG);
        p->tagData = taosMemoryCalloc(1, 1);
        QUERY_CHECK_NULL(p->tagData, code, lino, _exit, terrno);
      }
    }
  }

  if (!tDecodeIsEnd(&decoder)) {
    int8_t extensionVersion = 0;
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &extensionVersion));
    QUERY_CHECK_CONDITION(extensionVersion == 1, code, lino, _exit, TSDB_CODE_INVALID_MSG);
    for (int32_t i = 0; i < n; ++i) {
      SVTableRefResolveRspItem* p = taosArrayGet(pRsp->items, i);
      TAOS_CHECK_EXIT(tDecodeI64(&decoder, &p->physicalUid));
    }
  }

  tEndDecode(&decoder);

_exit:
  if (code) {
    taosMemoryFreeClear(item.tagData);
    taosMemoryFreeClear(item.nextRef.tagCondJson);
    if (pRsp->items != NULL) {
      for (int32_t i = 0; i < taosArrayGetSize(pRsp->items); ++i) {
        SVTableRefResolveRspItem *p = taosArrayGet(pRsp->items, i);
        taosMemoryFreeClear(p->tagData);
        taosMemoryFreeClear(p->nextRef.tagCondJson);
      }
      taosArrayDestroy(pRsp->items);
      pRsp->items = NULL;
    }
    tDecoderClear(&decoder);
    return -1;
  }
  tDecoderClear(&decoder);
  return 0;
}

void tFreeSVTableRefResolveRsp(SVTableRefResolveRsp *pRsp) {
  if (pRsp == NULL) return;
  if (pRsp->items != NULL) {
    for (int32_t i = 0; i < taosArrayGetSize(pRsp->items); ++i) {
      SVTableRefResolveRspItem *p = taosArrayGet(pRsp->items, i);
      taosMemoryFreeClear(p->tagData);
      taosMemoryFreeClear(p->nextRef.tagCondJson);
    }
    taosArrayDestroy(pRsp->items);
    pRsp->items = NULL;
  }
}

int32_t tSerializeGetStreamCreateSqlReq(void* buf, int32_t bufLen, const SGetStreamCreateSqlReq* pReq) {
  SEncoder encoder = {0};
  tEncoderInit(&encoder, buf, bufLen);
  int32_t code = 0, lino = 0;
  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->name));
  tEndEncode(&encoder);
_exit:
  if (code) uError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  int32_t len = encoder.pos;
  tEncoderClear(&encoder);
  return (code != 0) ? code : len;
}

int32_t tDeserializeGetStreamCreateSqlReq(void* buf, int32_t bufLen, SGetStreamCreateSqlReq* pReq) {
  SDecoder decoder = {0};
  tDecoderInit(&decoder, buf, bufLen);
  int32_t  code = 0, lino = 0;
  char*    nameStr = NULL;
  uint32_t wireLen = 0;
  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeBinary(&decoder, (uint8_t**)&nameStr, &wireLen));
  if (wireLen == 0 || wireLen > sizeof(pReq->name) || nameStr[wireLen - 1] != '\0') {
    TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
  }
  TAOS_MEMCPY(pReq->name, nameStr, wireLen);
  tEndDecode(&decoder);
_exit:
  if (code) uError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  tDecoderClear(&decoder);
  return code;
}

int32_t tSerializeGetStreamCreateSqlRsp(void* buf, int32_t bufLen, const SGetStreamCreateSqlRsp* pRsp) {
  SEncoder encoder = {0};
  tEncoderInit(&encoder, buf, bufLen);
  int32_t code = 0, lino = 0;
  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pRsp->sql ? pRsp->sql : ""));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pRsp->triggerDB ? pRsp->triggerDB : ""));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pRsp->triggerTblName ? pRsp->triggerTblName : ""));
  tEndEncode(&encoder);
_exit:
  if (code) uError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  int32_t len = encoder.pos;
  tEncoderClear(&encoder);
  return (code != 0) ? code : len;
}

int32_t tDeserializeGetStreamCreateSqlRsp(void* buf, int32_t bufLen, SGetStreamCreateSqlRsp* pRsp) {
  SDecoder decoder = {0};
  tDecoderInit(&decoder, buf, bufLen);
  int32_t code = 0, lino = 0;
  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeCStrAlloc(&decoder, &pRsp->sql));
  if (decoder.pos < decoder.size) {
    TAOS_CHECK_EXIT(tDecodeCStrAlloc(&decoder, &pRsp->triggerDB));
  }
  if (decoder.pos < decoder.size) {
    TAOS_CHECK_EXIT(tDecodeCStrAlloc(&decoder, &pRsp->triggerTblName));
  }
  tEndDecode(&decoder);
_exit:
  if (code) uError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  tDecoderClear(&decoder);
  return code;
}

void tFreeGetStreamCreateSqlRsp(SGetStreamCreateSqlRsp* pRsp) {
  if (pRsp) {
    taosMemoryFreeClear(pRsp->sql);
    taosMemoryFreeClear(pRsp->triggerDB);
    taosMemoryFreeClear(pRsp->triggerTblName);
  }
}

/* ---------------------------------------------------------------------------
 * SSTriggerExtPullRsp serialize / deserialize / destroy
 *
 * Wire format:
 *   I32  pullType
 *   I32  code
 *   I64  deploymentGeneration
 *   I8   hasLastTsArr  [if 1: I32 count + (I64 uid, I64 gid, I64 ts) * count]
 *   I8   hasMetaBlock  [if 1: blockEncode(pMetaBlock)]
 *   I8   hasDataBlock  [if 1: blockEncode(pDataBlock) +
 *                              I32 nIndex + (I64 uid, I32 startRow, I32 rowCount) * nIndex]
 * --------------------------------------------------------------------------- */

int32_t tSerializeSSTriggerExtPullRsp(void* buf, int32_t bufLen, const SSTriggerExtPullRsp* pRsp) {
  SEncoder encoder = {0};
  int32_t  code = TSDB_CODE_SUCCESS;
  int32_t  lino = 0;
  int32_t  tlen = 0;

  tEncoderInit(&encoder, buf, bufLen);
  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(streamEncoderEnsureSize(&encoder, 0));

  TAOS_CHECK_EXIT(streamEncoderEnsureSize(
      &encoder, 2 * sizeof(int32_t) + sizeof(int64_t)));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, (int32_t)pRsp->pullType));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pRsp->code));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pRsp->deploymentGeneration));

  /* pLastTsArr */
  int32_t nLastTs = (pRsp->pLastTsArr != NULL) ? (int32_t)taosArrayGetSize(pRsp->pLastTsArr) : 0;
  if (nLastTs > 0) {
    TAOS_CHECK_EXIT(streamEncoderEnsureSize(&encoder, sizeof(int8_t) + sizeof(int32_t)));
    TAOS_CHECK_EXIT(tEncodeI8(&encoder, 1));
    TAOS_CHECK_EXIT(tEncodeI32(&encoder, nLastTs));
    for (int32_t i = 0; i < nLastTs; i++) {
      SExtLastTsInfo* p = taosArrayGet(pRsp->pLastTsArr, i);
      TAOS_CHECK_EXIT(streamEncoderEnsureSize(&encoder, 3 * sizeof(int64_t)));
      TAOS_CHECK_EXIT(tEncodeI64(&encoder, p->uid));
      TAOS_CHECK_EXIT(tEncodeI64(&encoder, p->gid));
      TAOS_CHECK_EXIT(tEncodeI64(&encoder, p->ts));
    }
  } else {
    TAOS_CHECK_EXIT(streamEncoderEnsureSize(&encoder, sizeof(int8_t)));
    TAOS_CHECK_EXIT(tEncodeI8(&encoder, 0));
  }

  /* pMetaBlock */
  TAOS_CHECK_EXIT(encodeBlock(&encoder, pRsp->pMetaBlock, NULL, false, 0));

  /* pDataBlock + pIndexHash */
  if (pRsp->pDataBlock != NULL && pRsp->pDataBlock->info.rows > 0) {
    TAOS_CHECK_EXIT(streamEncoderEnsureSize(&encoder, sizeof(int8_t)));
    TAOS_CHECK_EXIT(tEncodeI8(&encoder, 1));
    /* encode data block */
    int32_t len = 0;
    if (encoder.data == NULL) {
      len = blockGetEncodeSize(pRsp->pDataBlock);
      if (len < 0) {
        TAOS_CHECK_EXIT(terrno);
      }
    } else {
      len = blockEncode(pRsp->pDataBlock, (char*)(encoder.data + encoder.pos),
                        encoder.size - encoder.pos,
                        (int32_t)blockDataGetNumOfCols(pRsp->pDataBlock));
      if (len < 0) TAOS_CHECK_EXIT(terrno);
    }
    TAOS_CHECK_EXIT(streamEncoderEnsureSize(&encoder, (uint64_t)len));
    encoder.pos += (uint32_t)len;
    /* encode pIndexHash */
    int32_t nIdx = (pRsp->pIndexHash != NULL) ? tSimpleHashGetSize(pRsp->pIndexHash) : 0;
    TAOS_CHECK_EXIT(streamEncoderEnsureSize(&encoder, sizeof(int32_t)));
    TAOS_CHECK_EXIT(tEncodeI32(&encoder, nIdx));
    if (nIdx > 0) {
      int32_t iter = 0;
      void*   px = tSimpleHashIterate(pRsp->pIndexHash, NULL, &iter);
      while (px != NULL) {
        int64_t*       uid = tSimpleHashGetKey(px, NULL);
        SExtIndexEntry* e  = (SExtIndexEntry*)px;
        TAOS_CHECK_EXIT(streamEncoderEnsureSize(&encoder, sizeof(int64_t) + 2 * sizeof(int32_t)));
        TAOS_CHECK_EXIT(tEncodeI64(&encoder, *uid));
        TAOS_CHECK_EXIT(tEncodeI32(&encoder, e->startRow));
        TAOS_CHECK_EXIT(tEncodeI32(&encoder, e->rowCount));
        px = tSimpleHashIterate(pRsp->pIndexHash, px, &iter);
      }
    }
  } else {
    TAOS_CHECK_EXIT(streamEncoderEnsureSize(&encoder, sizeof(int8_t)));
    TAOS_CHECK_EXIT(tEncodeI8(&encoder, 0));
  }

  /* pGroupColVals */
  TAOS_CHECK_EXIT(tSerializeStriggerGroupColVals(&encoder, pRsp->pGroupColVals, -1));

  const SSDataBlock* blocks[] = {pRsp->pMetaBlock, pRsp->pDataBlock};
  for (int32_t blockIdx = 0; blockIdx < 2; ++blockIdx) {
    const SSDataBlock* block = blocks[blockIdx];
    if (block == NULL || block->info.rows == 0) continue;
    for (int32_t col = 0; col < blockDataGetNumOfCols(block); ++col) {
      const SColumnInfoData* column = taosArrayGet(block->pDataBlock, col);
      if (column->info.type == TSDB_DATA_TYPE_TIMESTAMP) {
        TAOS_CHECK_EXIT(streamEncoderEnsureSize(&encoder, sizeof(uint8_t)));
        TAOS_CHECK_EXIT(tEncodeU8(&encoder, column->info.precision));
      }
    }
  }
  // Keep the legacy TIMESTAMP precision trailer before optional extensions.
  TAOS_CHECK_EXIT(encodeGroupInfos(&encoder, pRsp->pGroupInfos));

  TAOS_CHECK_EXIT(streamEncoderEnsureSize(&encoder, 0));
  tEndEncode(&encoder);

_exit:
  if (code != TSDB_CODE_SUCCESS) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSSTriggerExtPullRsp(void* buf, int32_t bufLen, SSTriggerExtPullRsp* pRsp) {
  SDecoder decoder = {0};
  int32_t  code = TSDB_CODE_SUCCESS;
  int32_t  lino = 0;

  if (buf == NULL || pRsp == NULL || bufLen < (int32_t)sizeof(int32_t)) return TSDB_CODE_INVALID_MSG;
  int32_t frameLen = 0;
  memcpy(&frameLen, buf, sizeof(frameLen));
  if (frameLen < 0 || frameLen > bufLen - (int32_t)sizeof(frameLen)) return TSDB_CODE_INVALID_MSG;

  tDecoderInit(&decoder, buf, bufLen);
  TAOS_CHECK_EXIT(tStartDecode(&decoder));

  int32_t pullType = 0;
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pullType));
  pRsp->pullType = (ESTriggerPullType)pullType;
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pRsp->code));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pRsp->deploymentGeneration));

  /* pLastTsArr */
  int8_t hasLastTs = 0;
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &hasLastTs));
  if (hasLastTs) {
    int32_t nLastTs = 0;
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &nLastTs));
    pRsp->pLastTsArr = taosArrayInit(nLastTs, sizeof(SExtLastTsInfo));
    if (pRsp->pLastTsArr == NULL) TAOS_CHECK_EXIT(terrno);
    for (int32_t i = 0; i < nLastTs; i++) {
      SExtLastTsInfo info = {0};
      TAOS_CHECK_EXIT(tDecodeI64(&decoder, &info.uid));
      TAOS_CHECK_EXIT(tDecodeI64(&decoder, &info.gid));
      TAOS_CHECK_EXIT(tDecodeI64(&decoder, &info.ts));
      if (taosArrayPush(pRsp->pLastTsArr, &info) == NULL) TAOS_CHECK_EXIT(terrno);
    }
  }

  /* pMetaBlock */
  int8_t hasMetaBlock = 0;
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &hasMetaBlock));
  if (hasMetaBlock) {
    /* Allocate a bare block (pDataBlock=NULL) so blockDecode's taosArrayInit_s branch fires.
     * createDataBlock pre-initialises pDataBlock to an empty array (size=0), which defeats
     * the NULL check in blockDecodeImpl and causes taosArrayGet to fail on index 0. */
    pRsp->pMetaBlock = taosMemoryCalloc(1, sizeof(SSDataBlock));
    if (pRsp->pMetaBlock == NULL) TAOS_CHECK_EXIT(terrno);
    const char* pEnd = NULL;
    TAOS_CHECK_EXIT(decoder.pos <= decoder.size ? TSDB_CODE_SUCCESS : TSDB_CODE_INVALID_MSG);
    TAOS_CHECK_EXIT(blockDecodeBounded(pRsp->pMetaBlock, (char*)decoder.data + decoder.pos,
                                       decoder.size - decoder.pos, &pEnd));
    decoder.pos = (uint8_t*)pEnd - decoder.data;
  }

  /* pDataBlock + pIndexHash */
  int8_t hasDataBlock = 0;
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &hasDataBlock));
  if (hasDataBlock) {
    /* Same reasoning as pMetaBlock: use a bare calloc instead of createDataBlock. */
    pRsp->pDataBlock = taosMemoryCalloc(1, sizeof(SSDataBlock));
    if (pRsp->pDataBlock == NULL) TAOS_CHECK_EXIT(terrno);
    const char* pEnd = NULL;
    TAOS_CHECK_EXIT(decoder.pos <= decoder.size ? TSDB_CODE_SUCCESS : TSDB_CODE_INVALID_MSG);
    TAOS_CHECK_EXIT(blockDecodeBounded(pRsp->pDataBlock, (char*)decoder.data + decoder.pos,
                                       decoder.size - decoder.pos, &pEnd));
    decoder.pos = (uint8_t*)pEnd - decoder.data;

    int32_t nIdx = 0;
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &nIdx));
    if (nIdx > 0) {
      pRsp->pIndexHash = tSimpleHashInit(nIdx, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT));
      if (pRsp->pIndexHash == NULL) TAOS_CHECK_EXIT(terrno);
      for (int32_t i = 0; i < nIdx; i++) {
        int64_t uid = 0;
        SExtIndexEntry e = {0};
        TAOS_CHECK_EXIT(tDecodeI64(&decoder, &uid));
        TAOS_CHECK_EXIT(tDecodeI32(&decoder, &e.startRow));
        TAOS_CHECK_EXIT(tDecodeI32(&decoder, &e.rowCount));
        TAOS_CHECK_EXIT(tSimpleHashPut(pRsp->pIndexHash, &uid, sizeof(uid), &e, sizeof(e)));
      }
    }
  }

  /* pGroupColVals */
  TAOS_CHECK_EXIT(tDeserializeStriggerGroupColVals(&decoder, &pRsp->pGroupColVals));

  if (!tDecodeIsEnd(&decoder)) {
    SSDataBlock* blocks[] = {pRsp->pMetaBlock, pRsp->pDataBlock};
    for (int32_t blockIdx = 0; blockIdx < 2; ++blockIdx) {
      SSDataBlock* block = blocks[blockIdx];
      if (block == NULL || block->info.rows == 0) continue;
      for (int32_t col = 0; col < blockDataGetNumOfCols(block); ++col) {
        SColumnInfoData* column = taosArrayGet(block->pDataBlock, col);
        if (column->info.type == TSDB_DATA_TYPE_TIMESTAMP) {
          TAOS_CHECK_EXIT(tDecodeU8(&decoder, &column->info.precision));
          if (column->info.precision != TSDB_TIME_PRECISION_MILLI &&
              column->info.precision != TSDB_TIME_PRECISION_MICRO &&
              column->info.precision != TSDB_TIME_PRECISION_NANO) {
            uError("invalid external timestamp precision:%d", (int)column->info.precision);
            code = TSDB_CODE_INVALID_MSG;
            goto _exit;
          }
          uDebug("decode stream ext pull: type=%d block=%d col=%d timestamp precision=%d",
                 (int)pRsp->pullType, blockIdx, col, (int)column->info.precision);
        }
      }
    }
  }
  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(decodeGroupInfos(&decoder, &pRsp->pGroupInfos));
  }

  tEndDecode(&decoder);

_exit:
  if (code != TSDB_CODE_SUCCESS) {
    uError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
    tDestroySSTriggerExtPullRsp(pRsp);
  }
  tDecoderClear(&decoder);
  return code;
}

void tDestroySSTriggerExtPullRsp(SSTriggerExtPullRsp* pRsp) {
  if (pRsp == NULL) return;
  taosArrayDestroy(pRsp->pLastTsArr);
  pRsp->pLastTsArr = NULL;
  blockDataDestroy(pRsp->pMetaBlock);
  pRsp->pMetaBlock = NULL;
  blockDataDestroy(pRsp->pDataBlock);
  pRsp->pDataBlock = NULL;
  tSimpleHashCleanup(pRsp->pIndexHash);
  pRsp->pIndexHash = NULL;
  taosArrayDestroyEx(pRsp->pGroupColVals, tDestroySStreamGroupValue);
  pRsp->pGroupColVals = NULL;
  taosArrayDestroyEx(pRsp->pGroupInfos, destroyGroupInfoWithId);
  pRsp->pGroupInfos = NULL;
}

int32_t tSerializeSTriggerTimeAlignDataRsp(void* buf, int32_t len, const SSTriggerTimeAlignDataRsp* rsp) {
  if (!rsp || len < 0 || (!rsp->done && !rsp->pBlock)) return TSDB_CODE_INVALID_MSG;
  int32_t       blockLen = rsp->pBlock ? tEncodeDataBlock(NULL, rsp->pBlock) : 0;
  const int32_t header = 2 * sizeof(uint64_t) + sizeof(uint8_t) + sizeof(int32_t);
  if (blockLen < 0 || (rsp->pBlock && !blockLen) || blockLen > INT32_MAX - header) return TSDB_CODE_INVALID_MSG;
  if (!buf) return header + blockLen;
  if (len < header + blockLen) return TSDB_CODE_INVALID_MSG;
  SEncoder encoder = {0};
  int32_t  code = 0, lino = 0;
  tEncoderInit(&encoder, buf, len);
  TAOS_CHECK_EXIT(tEncodeU64(&encoder, rsp->scanId));
  TAOS_CHECK_EXIT(tEncodeU64(&encoder, rsp->batchId));
  TAOS_CHECK_EXIT(tEncodeU8(&encoder, rsp->done));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, blockLen));
  void* data = encoder.data + encoder.pos;
  if (blockLen && tEncodeDataBlock(&data, rsp->pBlock) != blockLen) {
    TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
  }
  code = header + blockLen;
_exit:
  tEncoderClear(&encoder);
  return code;
}

void tDestroySTriggerTimeAlignDataRsp(SSTriggerTimeAlignDataRsp* rsp) {
  if (!rsp) return;
  blockDataDestroy(rsp->pBlock);
  rsp->pBlock = NULL;
}

int32_t tDeserializeSTriggerTimeAlignDataRsp(void* buf, int32_t len, SSTriggerTimeAlignDataRsp* rsp) {
  if (!buf || !rsp || len <= 0) return TSDB_CODE_INVALID_MSG;
  SDecoder                  decoder = {0};
  int32_t                   code = 0, lino = 0, blockLen = 0;
  uint8_t                   done = 0;
  SSTriggerTimeAlignDataRsp tmp = {0};
  tDecoderInit(&decoder, buf, len);
  TAOS_CHECK_EXIT(tDecodeU64(&decoder, &tmp.scanId));
  TAOS_CHECK_EXIT(tDecodeU64(&decoder, &tmp.batchId));
  TAOS_CHECK_EXIT(tDecodeU8(&decoder, &done));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &blockLen));
  if (done > 1 || blockLen < 0 || (!done && !blockLen) || blockLen != TD_CODER_REMAIN_CAPACITY(&decoder)) {
    TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
  }
  tmp.done = done;
  if (blockLen) {
    const char* data = (const char*)decoder.data + decoder.pos;
    int32_t     consumed = 0;
    tmp.pBlock = taosMemoryCalloc(1, sizeof(SSDataBlock));
    TSDB_CHECK_NULL(tmp.pBlock, code, lino, _exit, terrno);
    TAOS_CHECK_EXIT(tDecodeDataBlockBounded(data, blockLen, tmp.pBlock, &consumed));
    if (consumed != blockLen) TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
  }
  tDestroySTriggerTimeAlignDataRsp(rsp);
  *rsp = tmp;
  tmp.pBlock = NULL;
_exit:
  tDestroySTriggerTimeAlignDataRsp(&tmp);
  tDecoderClear(&decoder);
  return code;
}
