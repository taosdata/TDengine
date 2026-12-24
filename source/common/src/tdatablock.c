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

#define _DEFAULT_SOURCE
#include "tdatablock.h"
#include "tcompare.h"
#include "tglobal.h"
#include "tlog.h"
#include "tname.h"

#define MALLOC_ALIGN_BYTES 32
#define BLOCK_CODEC_MAX_ROWS (INT32_MAX - 7)

void colDataUpdateHasNull(SColumnInfoData* pColumnInfoData, int32_t numOfRows) {
  pColumnInfoData->hasNull = false;
  if (numOfRows <= 0) {
    return;
  }

  if (IS_VAR_DATA_TYPE(pColumnInfoData->info.type)) {
    if (pColumnInfoData->varmeta.offset == NULL) {
      return;
    }
    for (int32_t i = 0; i < numOfRows; ++i) {
      if (pColumnInfoData->varmeta.offset[i] == -1) {
        pColumnInfoData->hasNull = true;
        return;
      }
    }
    return;
  }

  if (pColumnInfoData->nullbitmap == NULL) {
    return;
  }

  // Whole bytes first, then the bits of the trailing partial byte: the
  // padding bits past numOfRows are not guaranteed to be zero.
  int32_t numOfFullBytes = numOfRows >> NBIT;
  for (int32_t i = 0; i < numOfFullBytes; ++i) {
    if (pColumnInfoData->nullbitmap[i] != 0) {
      pColumnInfoData->hasNull = true;
      return;
    }
  }
  for (int32_t r = numOfFullBytes << NBIT; r < numOfRows; ++r) {
    if (BMIsNull(pColumnInfoData->nullbitmap, r)) {
      pColumnInfoData->hasNull = true;
      return;
    }
  }
}

// flagSegment wire layout: bit 31 indicates that column metadata is present,
// and bits 30-29 encode EScanPhase. Bits 28-0 are reserved and remain zero.
// Keeping phase below bit 31 preserves decoders that only inspect bit 31.
enum {
  BLOCK_FLAG_COLUMN_INFO_SHIFT = 31,
  BLOCK_FLAG_SCAN_PHASE_SHIFT = 29,
  BLOCK_FLAG_SCAN_PHASE_VALUE_MASK = 3,
};

static bool blockScanPhaseValid(int8_t scanPhase) {
  return scanPhase >= SCAN_PHASE_MAIN && scanPhase < SCAN_PHASE_COUNT;
}

// Packs column-info presence and scan phase into the wire flag segment.
static int32_t blockEncodeFlagSegment(const SSDataBlock* pBlock,
                                      uint32_t* pFlagSegment) {
  // Keep value 3 reserved and the phase bits below column-info bit 31.
  COMPILE_TIME_ASSERT(SCAN_PHASE_MAIN == 0);
  COMPILE_TIME_ASSERT(SCAN_PHASE_NEXT == SCAN_PHASE_MAIN + 1);
  COMPILE_TIME_ASSERT(SCAN_PHASE_PREV == SCAN_PHASE_NEXT + 1);
  COMPILE_TIME_ASSERT(
      (uint32_t)SCAN_PHASE_COUNT <=
      (uint32_t)BLOCK_FLAG_SCAN_PHASE_VALUE_MASK);
  COMPILE_TIME_ASSERT(
      (((uint32_t)BLOCK_FLAG_SCAN_PHASE_VALUE_MASK
        << BLOCK_FLAG_SCAN_PHASE_SHIFT) &
       (1u << BLOCK_FLAG_COLUMN_INFO_SHIFT)) == 0);

  if (!blockScanPhaseValid(pBlock->info.scanPhase)) {
    return TSDB_CODE_INVALID_PARA;
  }

  uint32_t scanPhase = (uint32_t)pBlock->info.scanPhase;
  *pFlagSegment = (1u << BLOCK_FLAG_COLUMN_INFO_SHIFT) |
                  (scanPhase << BLOCK_FLAG_SCAN_PHASE_SHIFT);
  return TSDB_CODE_SUCCESS;
}

// Extracts the column-info presence flag from the wire flag segment.
static int32_t blockDecodeHasColumnInfo(uint32_t flagSegment) {
  return (int32_t)(flagSegment >> BLOCK_FLAG_COLUMN_INFO_SHIFT);
}

// Extracts scan phase; zero phase bits in legacy blocks decode as MAIN.
static int32_t blockDecodeScanPhase(uint32_t flagSegment,
                                    int8_t* pScanPhase) {
  int8_t scanPhase =
      (int8_t)((flagSegment >> BLOCK_FLAG_SCAN_PHASE_SHIFT) &
               BLOCK_FLAG_SCAN_PHASE_VALUE_MASK);
  if (!blockScanPhaseValid(scanPhase)) {
    return TSDB_CODE_MSG_DECODE_ERROR;
  }

  *pScanPhase = scanPhase;
  return TSDB_CODE_SUCCESS;
}

int32_t colDataGetLength(const SColumnInfoData* pColumnInfoData, int32_t numOfRows) {
  if (IS_VAR_DATA_TYPE(pColumnInfoData->info.type)) {
    if (pColumnInfoData->reassigned && NULL != pColumnInfoData->pData) {
      int32_t totalSize = 0;
      for (int32_t row = 0; row < numOfRows; ++row) {
        int32_t offset = pColumnInfoData->varmeta.offset[row];
        if (offset < 0) {
          continue;
        }

        char*   pColData = pColumnInfoData->pData + offset;
        int32_t colSize = calcStrBytesByType(pColumnInfoData->info.type, pColData);
        totalSize += colSize;
      }
      return totalSize;
    }
    return pColumnInfoData->varmeta.length;
  } else {
    if (pColumnInfoData->info.type == TSDB_DATA_TYPE_NULL) {
      return 0;
    } else {
      return pColumnInfoData->info.bytes * numOfRows;
    }
  }
}

int32_t colDataGetRowLength(const SColumnInfoData* pColumnInfoData, int32_t rowIdx) {
  if (colDataIsNull_s(pColumnInfoData, rowIdx)) {
    return 0;
  }

  if (!IS_VAR_DATA_TYPE(pColumnInfoData->info.type)) {
    return pColumnInfoData->info.bytes;
  } else {
    return calcStrBytesByType(pColumnInfoData->info.type, colDataGetData(pColumnInfoData, rowIdx));
  }
  // if (pColumnInfoData->info.type == TSDB_DATA_TYPE_JSON) {
  //   return getJsonValueLen(colDataGetData(pColumnInfoData, rowIdx));
  // } else if (IS_STR_DATA_BLOB(pColumnInfoData->info.type)) {
  //   return blobDataTLen(colDataGetData(pColumnInfoData, rowIdx));
  // } else {
  //   return varDataTLen(colDataGetData(pColumnInfoData, rowIdx));
  // }
}

static int64_t blockDataVarRecordLen(int8_t colType, const char* pRec, int64_t avail);

static int32_t colDataGetPayloadLength(const SColumnInfoData* pColumnInfoData,
                                       int32_t numOfRows, size_t* pLength) {
  *pLength = 0;
  if (pColumnInfoData == NULL || numOfRows < 0) {
    return TSDB_CODE_INVALID_PARA;
  }
  if (numOfRows == 0) {
    return TSDB_CODE_SUCCESS;
  }

  if (IS_VAR_DATA_TYPE(pColumnInfoData->info.type)) {
    if (pColumnInfoData->pData == NULL) {
      if (pColumnInfoData->varmeta.length > (uint32_t)INT32_MAX) {
        return TSDB_CODE_OUT_OF_BUFFER;
      }
      if (pColumnInfoData->varmeta.offset != NULL) {
        for (int32_t row = 0; row < numOfRows; ++row) {
          int32_t offset = pColumnInfoData->varmeta.offset[row];
          if (offset == -1) {
            continue;
          }
          if (pColumnInfoData->varmeta.length == 0 && offset == 0) {
            continue;
          }
          return TSDB_CODE_INVALID_PARA;
        }
      }
      *pLength = pColumnInfoData->varmeta.length;
      return TSDB_CODE_SUCCESS;
    }
    if (!pColumnInfoData->reassigned && pColumnInfoData->varmeta.length > (uint32_t)INT32_MAX) {
      return TSDB_CODE_OUT_OF_BUFFER;
    }
    if (pColumnInfoData->varmeta.offset == NULL) {
      return TSDB_CODE_INVALID_PARA;
    }

    bool    reassigned = pColumnInfoData->reassigned;
    size_t  total = 0;
    bool    hasLast = false;
    int32_t lastOffset = 0;
    int64_t lastLength = 0;
    for (int32_t row = 0; row < numOfRows; ++row) {
      int32_t offset = pColumnInfoData->varmeta.offset[row];
      if (offset == -1) {
        continue;
      }
      // The decoder normalizes zero offsets in an empty variable column to NULL.
      if (!reassigned && pColumnInfoData->varmeta.length == 0 && offset == 0) {
        continue;
      }
      if (offset < 0 || (uint32_t)offset >= pColumnInfoData->varmeta.length) {
        return TSDB_CODE_INVALID_PARA;
      }

      int64_t colLength = 0;
      if (hasLast && offset == lastOffset) {
        colLength = lastLength;
      } else {
        int64_t available = (int64_t)pColumnInfoData->varmeta.length - offset;
        colLength = blockDataVarRecordLen(pColumnInfoData->info.type,
                                          pColumnInfoData->pData + offset, available);
        if (colLength <= 0 || colLength > available) {
          return TSDB_CODE_INVALID_PARA;
        }
        if (IS_STR_DATA_BLOB(pColumnInfoData->info.type) && colLength > TSDB_MAX_BLOB_LEN) {
          return TSDB_CODE_INVALID_PARA;
        }
        hasLast = true;
        lastOffset = offset;
        lastLength = colLength;
      }
      if (reassigned) {
        if ((uint64_t)colLength > (uint64_t)INT32_MAX - total) {
          return TSDB_CODE_OUT_OF_BUFFER;
        }
        total += (size_t)colLength;
      }
    }

    *pLength = reassigned ? total : pColumnInfoData->varmeta.length;
    return TSDB_CODE_SUCCESS;
  }

  if (pColumnInfoData->info.type == TSDB_DATA_TYPE_NULL) {
    return TSDB_CODE_SUCCESS;
  }
  if (pColumnInfoData->info.bytes < 0) {
    return TSDB_CODE_INVALID_PARA;
  }

  const size_t rows = (size_t)numOfRows;
  const size_t width = (size_t)pColumnInfoData->info.bytes;
  if (width > 0 && rows > SIZE_MAX / width) {
    return TSDB_CODE_OUT_OF_BUFFER;
  }
  const size_t length = width * rows;
  if (length > (size_t)INT32_MAX) {
    return TSDB_CODE_OUT_OF_BUFFER;
  }

  *pLength = length;
  return TSDB_CODE_SUCCESS;
}

// Returns the serialized column size, or SIZE_MAX with terrno set on failure.
size_t colDataGetFullLength(const SColumnInfoData* pColumnInfoData, int32_t numOfRows) {
  if (pColumnInfoData == NULL || numOfRows <= 0) {
    return 0;
  }

  size_t  payloadLen = 0;
  int32_t code = colDataGetPayloadLength(pColumnInfoData, numOfRows, &payloadLen);
  if (code != TSDB_CODE_SUCCESS) {
    terrno = code;
    return SIZE_MAX;
  }

  const size_t rows = (size_t)numOfRows;
  if (IS_VAR_DATA_TYPE(pColumnInfoData->info.type)) {
    if (rows > SIZE_MAX / sizeof(int32_t) ||
        payloadLen > SIZE_MAX - sizeof(int32_t) * rows) {
      terrno = TSDB_CODE_OUT_OF_BUFFER;
      return SIZE_MAX;
    }
    return payloadLen + sizeof(int32_t) * rows;
  }

  const size_t bitmapLen = BitmapLen(rows);
  if (payloadLen > SIZE_MAX - bitmapLen) {
    terrno = TSDB_CODE_OUT_OF_BUFFER;
    return SIZE_MAX;
  }
  return payloadLen + bitmapLen;
}

int32_t getJsonValueLen(const char* data) {
  int32_t dataLen = 0;
  if (*data == TSDB_DATA_TYPE_NULL) {
    dataLen = CHAR_BYTES;
  } else if (*data == TSDB_DATA_TYPE_NCHAR) {
    VarDataLenT valueLen = 0;
    memcpy(&valueLen, data + CHAR_BYTES, sizeof(valueLen));
    dataLen = CHAR_BYTES + VARSTR_HEADER_SIZE + valueLen;
  } else if (*data == TSDB_DATA_TYPE_DOUBLE) {
    dataLen = DOUBLE_BYTES + CHAR_BYTES;
  } else if (*data == TSDB_DATA_TYPE_BOOL) {
    dataLen = CHAR_BYTES + CHAR_BYTES;
  } else if (tTagIsJson(data)) {  // json string
    dataLen = ((STag*)(data))->len;
  } else {
    uError("Invalid data type:%d in Json", *data);
  }
  return dataLen;
}

int32_t compareJsonQueryKeys(const void* left, const void* right, bool nullFirst, int32_t order) {
  bool leftNull = left == NULL || tTagIsJsonNull((void*)left);
  bool rightNull = right == NULL || tTagIsJsonNull((void*)right);
  if (leftNull || rightNull) return leftNull == rightNull ? 0 : (leftNull == nullFirst ? -1 : 1);
  int32_t leftLen = getJsonValueLen(left), rightLen = getJsonValueLen(right);
  int32_t cmp = memcmp(left, right, TMIN(leftLen, rightLen));
  if (cmp == 0) cmp = (leftLen > rightLen) - (leftLen < rightLen);
  return order == TSDB_ORDER_ASC ? cmp : (cmp < 0) - (cmp > 0);
}

static int32_t getDataLen(int32_t type, const char* pData) {
  if (pData == NULL) {
    return 0;
  }
  int32_t dataLen = 0;
  if (type == TSDB_DATA_TYPE_JSON) {
    dataLen = getJsonValueLen(pData);
  } else if (IS_STR_DATA_BLOB(type)) {
    dataLen = blobDataTLen(pData);
  } else {
    VarDataLenT len = 0;
    memcpy(&len, pData, sizeof(len));
    dataLen = VARSTR_HEADER_SIZE + len;
  }
  return dataLen;
}

int32_t calcStrBytesByType(int8_t type, char* data) { return getDataLen(type, data); }

static int32_t checkAllocLen(SColumnInfoData* pColumnInfoData, char** pData, int32_t dataLen){
  SVarColAttr* pAttr = &pColumnInfoData->varmeta;
  char* buf = NULL;

  // A var-length column records each row's byte offset into its payload as an int32_t
  // (VarDataOffsetT), so one block can never hold more than INT32_MAX bytes in a single
  // var-length column.  BLOB is the only var-length type that can reach this limit
  // (others are capped at TSDB_MAX_FIELD_LEN).  Report it with a dedicated code so the
  // row-appending loops can close the current block instead of wrapping the offsets
  // negative and later computing wild pointers (SIGSEGV).
  // Keep BLOBSTR_HEADER_SIZE of headroom rather than allowing the exact INT32_MAX: the
  // resulting length would sit right at the boundary of the signed range that the per-row
  // offsets are, and a value stored there ends at INT32_MAX leaving nothing to represent
  // the length header of whatever follows it.
  if ((uint64_t)pAttr->length + (uint64_t)dataLen + (uint64_t)BLOBSTR_HEADER_SIZE > (uint64_t)INT32_MAX) {
    return TSDB_CODE_QRY_NOT_ENOUGH_BUFFER;
  }

  if (pAttr->allocLen < pAttr->length + dataLen) {
    uint32_t newSize = pAttr->allocLen;
    if (newSize <= 1) {
      newSize = 8;
    }

    while (newSize < pAttr->length + dataLen) {
      newSize = newSize * 1.5;
      if (newSize > UINT32_MAX) {
        return TSDB_CODE_OUT_OF_MEMORY;
      }
    }

    buf = taosMemoryRealloc(*pData, newSize);
    if (buf == NULL) {
      return terrno;
    }

    *pData = buf;
    pAttr->allocLen = newSize;
  }
  return 0;
}

static int32_t colDataSetValHelp(SColumnInfoData* pColumnInfoData, uint32_t rowIndex, const char* pData, bool isNull) {
  if (isNull || pData == NULL) {
    // There is a placehold for each NULL value of binary or nchar type.
    if (IS_VAR_DATA_TYPE(pColumnInfoData->info.type)) {
      pColumnInfoData->varmeta.offset[rowIndex] = -1;  // it is a null value of VAR type.
    } else {
      colDataSetNull_f_s(pColumnInfoData, rowIndex);
    }

    pColumnInfoData->hasNull = true;
    return 0;
  }

  int32_t type = pColumnInfoData->info.type;
  if (IS_VAR_DATA_TYPE(type)) {
    int32_t dataLen = getDataLen(type, pData);
    if (pColumnInfoData->varmeta.offset[rowIndex] > 0) {
      pColumnInfoData->varmeta.length = pColumnInfoData->varmeta.offset[rowIndex];
    }

    bool overlap = false;
    uint64_t offset = 0;
    if ((uint64_t)pData >= (uint64_t)pColumnInfoData->pData && ((uint64_t)pData + dataLen) <= ((uint64_t)pColumnInfoData->pData + pColumnInfoData->varmeta.allocLen)) {
      overlap = true;
      offset = (uint64_t)pData - (uint64_t)pColumnInfoData->pData;
    }

    int32_t code = checkAllocLen(pColumnInfoData, &pColumnInfoData->pData, dataLen);
    if (code != TSDB_CODE_SUCCESS) {
      return code;
    }

    uint32_t len = pColumnInfoData->varmeta.length;
    pColumnInfoData->varmeta.offset[rowIndex] = len;

    (void)memmove(pColumnInfoData->pData + len, overlap ? (pColumnInfoData->pData + offset) : pData, dataLen);
    pColumnInfoData->varmeta.length += dataLen;
  } else {
    // [FIX-ITEM-333] For fixed-width types the copy must never exceed the canonical type width.
    // The column's info.bytes is taken from the persisted schema; a malformed / attacker-controlled
    // width larger than the SValue union (which holds the source datum) would over-read vnode
    // stack/heap here. Clamp the copy to the canonical width (equal to info.bytes for a well-formed
    // schema). Defense-in-depth: the mnode already rejects such widths at CREATE/ALTER STB time.
    int32_t copyBytes = pColumnInfoData->info.bytes;
    if (copyBytes > tDataTypes[type].bytes) {
      copyBytes = tDataTypes[type].bytes;
    }
    memcpy(pColumnInfoData->pData + pColumnInfoData->info.bytes * rowIndex, pData, (size_t)copyBytes);
    colDataClearNull_f(pColumnInfoData->nullbitmap, rowIndex);
  }

  return 0;
}

int32_t colDataSetVal(SColumnInfoData* pColumnInfoData, uint32_t rowIndex, const char* pData, bool isNull) {
  if (IS_VAR_DATA_TYPE(pColumnInfoData->info.type)) {
    pColumnInfoData->varmeta.offset[rowIndex] = -1;
  }

  return colDataSetValHelp(pColumnInfoData, rowIndex, pData, isNull);
}

int32_t colDataSetValOrCover(SColumnInfoData* pColumnInfoData, uint32_t rowIndex, const char* pData, bool isNull) {
  return colDataSetValHelp(pColumnInfoData, rowIndex, pData, isNull);
}

int32_t varColSetVarData(SColumnInfoData* pColumnInfoData, uint32_t rowIndex, const char* pVarData, int32_t varDataLen,
                         bool isNull) {
  if (!IS_VAR_DATA_TYPE(pColumnInfoData->info.type)) {
    return TSDB_CODE_INVALID_PARA;
  }

  if (isNull || pVarData == NULL) {
    pColumnInfoData->varmeta.offset[rowIndex] = -1;  // it is a null value of VAR type.
    pColumnInfoData->hasNull = true;
    return TSDB_CODE_SUCCESS;
  }

  int32_t headerSize = IS_STR_DATA_BLOB(pColumnInfoData->info.type) ?
                         BLOBSTR_HEADER_SIZE : VARSTR_HEADER_SIZE;
  int32_t dataLen = headerSize + varDataLen;
  if (pColumnInfoData->varmeta.offset[rowIndex] > 0) {
    pColumnInfoData->varmeta.length = pColumnInfoData->varmeta.offset[rowIndex];
  }

  int32_t code = checkAllocLen(pColumnInfoData, &pColumnInfoData->pData, dataLen);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }

  uint32_t len = pColumnInfoData->varmeta.length;
  pColumnInfoData->varmeta.offset[rowIndex] = len;

  if (IS_STR_DATA_BLOB(pColumnInfoData->info.type)) {
    (void)memmove(blobDataVal(pColumnInfoData->pData + len), pVarData, varDataLen);
    blobDataSetLen(pColumnInfoData->pData + len, varDataLen);

  } else {
    (void)memmove(varDataVal(pColumnInfoData->pData + len), pVarData, varDataLen);
    varDataSetLen(pColumnInfoData->pData + len, varDataLen);
  }
  pColumnInfoData->varmeta.length += dataLen;
  return TSDB_CODE_SUCCESS;
}

int32_t colDataReassignVal(SColumnInfoData* pColumnInfoData, uint32_t dstRowIdx, uint32_t srcRowIdx,
                           const char* pData) {
  int32_t type = pColumnInfoData->info.type;
  if (IS_VAR_DATA_TYPE(type)) {
    pColumnInfoData->varmeta.offset[dstRowIdx] = pColumnInfoData->varmeta.offset[srcRowIdx];
    pColumnInfoData->reassigned = true;
  } else {
    memcpy(pColumnInfoData->pData + pColumnInfoData->info.bytes * dstRowIdx, pData, pColumnInfoData->info.bytes);
    colDataClearNull_f(pColumnInfoData->nullbitmap, dstRowIdx);
  }

  return 0;
}

/* Reserve room for a var-length column's payload. Filling a column value by value otherwise
 * grows this buffer on demand, and every growth copies what was written so far; callers that
 * know how much a whole block needs reserve it once. */
int32_t colDataReserve(SColumnInfoData* pColumnInfoData, size_t newSize) {
  if (!IS_VAR_DATA_TYPE(pColumnInfoData->info.type)) {
    return TSDB_CODE_SUCCESS;
  }

  if (pColumnInfoData->varmeta.allocLen >= newSize) {
    return TSDB_CODE_SUCCESS;
  }

  uint32_t sizeTmp = pColumnInfoData->varmeta.allocLen;
  if (sizeTmp <= 1) {
    sizeTmp = 8;
  }
  while (sizeTmp < newSize) {
    sizeTmp = sizeTmp * 1.5;
    if (sizeTmp > UINT32_MAX) {
      return TSDB_CODE_OUT_OF_MEMORY;
    }
  }
  if (pColumnInfoData->varmeta.allocLen < newSize) {
    char* buf = taosMemoryRealloc(pColumnInfoData->pData, newSize);
    if (buf == NULL) {
      return terrno;
    }

    pColumnInfoData->pData = buf;
    pColumnInfoData->varmeta.allocLen = newSize;
  }

  return TSDB_CODE_SUCCESS;
}

static bool colDataPointsIntoPayload(const SColumnInfoData* pColumnInfoData, const char* pData, size_t* pOffset) {
  if (pColumnInfoData->pData == NULL || pData == NULL) {
    return false;
  }
  uintptr_t base = (uintptr_t)pColumnInfoData->pData;
  uintptr_t source = (uintptr_t)pData;
  if (source < base || source - base >= pColumnInfoData->varmeta.allocLen) {
    return false;
  }
  *pOffset = source - base;
  return true;
}

static inline void colDataClearNullBitsRange(char* bitmap, int32_t start, int32_t numRows);

int32_t doCopyNItems(struct SColumnInfoData* pColumnInfoData, int32_t currentRow, const char* pData,
                            int32_t itemLen, int32_t numOfRows, bool trimValue) {
  if (numOfRows <= 0) {
    return TSDB_CODE_SUCCESS;
  }
  if (itemLen <= 0 || currentRow < 0 || pData == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }

  if (pColumnInfoData->info.bytes < itemLen) {
    uWarn("column/tag actual data len %d is bigger than schema len %d, trim it:%d", itemLen,
          pColumnInfoData->info.bytes, trimValue);
    if (trimValue) {
      itemLen = pColumnInfoData->info.bytes;
    } else {
      return TSDB_CODE_TDB_INVALID_TABLE_SCHEMA_VER;
    }
  }

  uint64_t copyBytes = (uint64_t)numOfRows * (uint64_t)itemLen;
  bool     isVar = IS_VAR_DATA_TYPE(pColumnInfoData->info.type);
  if (!isVar && pColumnInfoData->nullbitmap != NULL) {
    /* A reused output block may carry stale null bits from earlier NULL rows; every row written
     * here is non-NULL, so its null bit must be cleared along with the payload copy. */
    colDataClearNullBitsRange(pColumnInfoData->nullbitmap, currentRow, numOfRows);
  }
  size_t   startOffset = isVar ? pColumnInfoData->varmeta.length : (size_t)currentRow * itemLen;
  if (isVar) {
    if ((uint64_t)startOffset + copyBytes + BLOBSTR_HEADER_SIZE > INT32_MAX) {
      return TSDB_CODE_QRY_NOT_ENOUGH_BUFFER;
    }
    size_t sourceOffset = 0;
    bool selfRef = colDataPointsIntoPayload(pColumnInfoData, pData, &sourceOffset);
    if (selfRef && (size_t)itemLen > pColumnInfoData->varmeta.allocLen - sourceOffset) {
      return TSDB_CODE_INVALID_PARA;
    }
    // Callers must allocate offset entries through currentRow + numOfRows.
    int32_t code = colDataReserve(pColumnInfoData, startOffset + copyBytes);
    if (code != TSDB_CODE_SUCCESS) {
      return code;
    }
    if (selfRef) {
      pData = pColumnInfoData->pData + sourceOffset;
    }
  }
  size_t copied = 1;

  // the first item
  memmove(pColumnInfoData->pData + startOffset, pData, itemLen);

  // Double the initialized span without calculating a logarithm for each call.
  while (copied < (size_t)numOfRows) {
    size_t copyRows = TMIN(copied, (size_t)numOfRows - copied);
    memcpy(pColumnInfoData->pData + startOffset + copied * itemLen, pColumnInfoData->pData + startOffset,
           copyRows * itemLen);
    copied += copyRows;
  }

  if (isVar) {
    for (int32_t i = 0; i < numOfRows; ++i) {
      pColumnInfoData->varmeta.offset[i + currentRow] =
          (int32_t)((uint64_t)startOffset + (uint64_t)i * itemLen);
    }

    pColumnInfoData->varmeta.length += (uint32_t)copyBytes;
  }

  return TSDB_CODE_SUCCESS;
}

int32_t colDataSetNItems(SColumnInfoData* pColumnInfoData, uint32_t currentRow, const char* pData, uint32_t numOfRows, uint32_t capacity,
                         bool trimValue) {
  if (numOfRows == 0) {
    return TSDB_CODE_SUCCESS;
  }
  if (pData == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  if (currentRow > INT32_MAX || numOfRows > INT32_MAX || currentRow + (uint64_t)numOfRows > INT32_MAX) {
    return TSDB_CODE_QRY_NOT_ENOUGH_BUFFER;
  }
  int32_t len = pColumnInfoData->info.bytes;
  if (IS_VAR_DATA_TYPE(pColumnInfoData->info.type)) {
    len = calcStrBytesByType(pColumnInfoData->info.type, (char*)pData);
    if (len <= 0) {
      return TSDB_CODE_INVALID_PARA;
    }
    size_t sourceOffset = 0;
    bool selfRef = colDataPointsIntoPayload(pColumnInfoData, pData, &sourceOffset);
    if (selfRef && (size_t)len > pColumnInfoData->varmeta.allocLen - sourceOffset) {
      return TSDB_CODE_INVALID_PARA;
    }
    // if (pColumnInfoData->info.type == TSDB_DATA_TYPE_JSON) {
    //   len = getJsonValueLen(pData);
    // } else if (IS_STR_DATA_BLOB(pColumnInfoData->info.type)) {
    //   len = blobDataTLen(pData);
    // } else {
    //   len = varDataTLen(pData);
    // }
    // capacity is the caller's payload reservation multiplier; zero still reserves the written rows.
    uint32_t reserveFactor = TMAX(capacity, 1);
    uint64_t perCopyBytes = (uint64_t)numOfRows * (uint32_t)len;
    if (perCopyBytes == 0) {
      return TSDB_CODE_INVALID_PARA;
    }
    // Match checkAllocLen's headroom so signed row offsets remain representable.
    if ((uint64_t)pColumnInfoData->varmeta.length + BLOBSTR_HEADER_SIZE > INT32_MAX ||
        reserveFactor > (INT32_MAX - BLOBSTR_HEADER_SIZE - (uint64_t)pColumnInfoData->varmeta.length) /
                            perCopyBytes) {
      return TSDB_CODE_QRY_NOT_ENOUGH_BUFFER;
    }
    uint64_t required = (uint64_t)reserveFactor * perCopyBytes + pColumnInfoData->varmeta.length;
    if (pColumnInfoData->varmeta.allocLen < required) {
      int32_t code = colDataReserve(pColumnInfoData, (size_t)required);
      if (code != TSDB_CODE_SUCCESS) {
        return code;
      }
    }
    if (selfRef) {
      pData = pColumnInfoData->pData + sourceOffset;
    }
  }

  return doCopyNItems(pColumnInfoData, currentRow, pData, len, numOfRows, trimValue);
}

void colDataSetNItemsNull(SColumnInfoData* pColumnInfoData, uint32_t currentRow, uint32_t numOfRows) {
  pColumnInfoData->hasNull = true;

  if (IS_VAR_DATA_TYPE(pColumnInfoData->info.type)) {
    memset(&pColumnInfoData->varmeta.offset[currentRow], -1, sizeof(int32_t) * numOfRows);
  } else {
    if (numOfRows < 16) {
      for (int32_t i = 0; i < numOfRows; ++i) {
        colDataSetNull_f(pColumnInfoData->nullbitmap, currentRow + i);
      }
    } else {
      int32_t i = 0;
      for (; i < numOfRows; ++i) {
        if (BitPos(currentRow + i)) {
          colDataSetNull_f(pColumnInfoData->nullbitmap, currentRow + i);
        } else {
          break;
        }
      }

      int32_t bytes = (numOfRows - i) / 8;
      memset(&BMCharPos(pColumnInfoData->nullbitmap, currentRow + i), 0xFF, bytes);
      i += bytes * 8;

      for (; i < numOfRows; ++i) {
        colDataSetNull_f(pColumnInfoData->nullbitmap, currentRow + i);
      }
    }
  }
}

int32_t colDataCopyAndReassign(SColumnInfoData* pColumnInfoData, uint32_t currentRow, const char* pData,
                               uint32_t numOfRows) {
  int32_t code = colDataSetVal(pColumnInfoData, currentRow, pData, false);
  if (code) {
    return code;
  }

  if (numOfRows > 1) {
    int32_t* pOffset = pColumnInfoData->varmeta.offset;
    for (uint32_t i = 1; i < numOfRows; ++i) {
      pOffset[currentRow + i] = pOffset[currentRow];
    }
    pColumnInfoData->reassigned = true;
  }

  return code;
}

int32_t colDataCopyNItems(SColumnInfoData* pColumnInfoData, uint32_t currentRow, const char* pData, uint32_t numOfRows,
                          bool isNull) {
  int32_t len = pColumnInfoData->info.bytes;
  if (isNull) {
    colDataSetNItemsNull(pColumnInfoData, currentRow, numOfRows);
    pColumnInfoData->hasNull = true;
    return 0;
  }

  if (IS_VAR_DATA_TYPE(pColumnInfoData->info.type)) {
    return colDataCopyAndReassign(pColumnInfoData, currentRow, pData, numOfRows);
  } else {
    int32_t  colBytes = pColumnInfoData->info.bytes;
    int32_t  colOffset = currentRow * colBytes;
    uint32_t num = 1;

    void* pStart = pColumnInfoData->pData + colOffset;
    memcpy(pStart, pData, colBytes);
    colOffset += num * colBytes;

    while (num < numOfRows) {
      int32_t maxNum = num << 1;
      int32_t tnum = maxNum > numOfRows ? (numOfRows - num) : num;

      memcpy(pColumnInfoData->pData + colOffset, pStart, tnum * colBytes);
      colOffset += tnum * colBytes;
      num += tnum;
    }
  }

  return TSDB_CODE_SUCCESS;
}

static void doBitmapMerge(SColumnInfoData* pColumnInfoData, int32_t numOfRow1, const SColumnInfoData* pSource,
                          int32_t numOfRow2) {
  if (numOfRow2 <= 0) return;

  uint32_t total = numOfRow1 + numOfRow2;

  uint32_t remindBits = BitPos(numOfRow1);
  uint32_t shiftBits = 8 - remindBits;

  if (remindBits == 0) {  // no need to shift bits of bitmap
    memcpy(pColumnInfoData->nullbitmap + BitmapLen(numOfRow1), pSource->nullbitmap, BitmapLen(numOfRow2));
    return;
  }

  uint8_t* p = (uint8_t*)pSource->nullbitmap;
  pColumnInfoData->nullbitmap[BitmapLen(numOfRow1) - 1] &= (0B11111111 << shiftBits);  // clear remind bits
  pColumnInfoData->nullbitmap[BitmapLen(numOfRow1) - 1] |= (p[0] >> remindBits);       // copy remind bits

  if (BitmapLen(numOfRow1) == BitmapLen(total)) {
    return;
  }

  int32_t len = BitmapLen(numOfRow2);
  int32_t i = 0;

  uint8_t* start = (uint8_t*)&pColumnInfoData->nullbitmap[BitmapLen(numOfRow1)];
  int32_t  overCount = BitmapLen(total) - BitmapLen(numOfRow1);
  memset(start, 0, overCount);
  while (i < len) {  // size limit of pSource->nullbitmap
    if (i >= 1) {
      start[i - 1] |= (p[i] >> remindBits);  // copy remind bits
    }

    if (i >= overCount) {  // size limit of pColumnInfoData->nullbitmap
      return;
    }

    start[i] |= (p[i] << shiftBits);  // copy shift bits
    i += 1;
  }
}

int32_t colDataMergeCol(SColumnInfoData* pColumnInfoData, int32_t numOfRow1, int32_t* capacity,
                        const SColumnInfoData* pSource, int32_t numOfRow2) {
  if (pColumnInfoData->info.type != pSource->info.type) {
    return TSDB_CODE_INVALID_PARA;
  }

  if (numOfRow2 == 0) {
    return TSDB_CODE_SUCCESS;
  }

  if (pSource->hasNull) {
    pColumnInfoData->hasNull = pSource->hasNull;
  }

  uint32_t finalNumOfRows = numOfRow1 + numOfRow2;
  if (IS_VAR_DATA_TYPE(pColumnInfoData->info.type)) {
    // A var-length column stores one int32_t offset per row and one uint32_t total length,
    // so a single block can never legitimately hold more than INT32_MAX bytes of payload.
    // Without this guard `srcLen + dstLen` can wrap and the memcpy writes at
    // `pData + dstLen` off the end of the buffer (SIGSEGV). Refuse
    // before touching either the offsets or the data; callers that can split work, such as
    // the projection merge loop, decide to emit the destination block instead of merging.
    // Same BLOBSTR_HEADER_SIZE headroom as checkAllocLen() so a merged block can never reach
    // a length the append path would have refused.
    if ((uint64_t)pColumnInfoData->varmeta.length + (uint64_t)pSource->varmeta.length + (uint64_t)BLOBSTR_HEADER_SIZE > (uint64_t)INT32_MAX) {
      return TSDB_CODE_QRY_NOT_ENOUGH_BUFFER;
    }

    // Handle the bitmap
    if (finalNumOfRows > (*capacity)) {
      char* p = taosMemoryRealloc(pColumnInfoData->varmeta.offset, sizeof(int32_t) * (numOfRow1 + numOfRow2));
      if (p == NULL) {
        return terrno;
      }

      *capacity = finalNumOfRows;
      pColumnInfoData->varmeta.offset = (int32_t*)p;
    }

    for (int32_t i = 0; i < numOfRow2; ++i) {
      if (pSource->varmeta.offset[i] == -1) {
        pColumnInfoData->varmeta.offset[i + numOfRow1] = -1;
      } else {
        pColumnInfoData->varmeta.offset[i + numOfRow1] = pSource->varmeta.offset[i] + pColumnInfoData->varmeta.length;
      }
    }

    // copy data
    uint32_t len = pSource->varmeta.length;
    uint32_t oldLen = pColumnInfoData->varmeta.length;
    // Repeated small merges must not copy the accumulated payload on every append.
    int32_t code = checkAllocLen(pColumnInfoData, &pColumnInfoData->pData, len);
    if (code != TSDB_CODE_SUCCESS) {
      return code;
    }

    if (pColumnInfoData->pData && pSource->pData) {  // TD-20382
      memcpy(pColumnInfoData->pData + oldLen, pSource->pData, len);
    }
    pColumnInfoData->varmeta.length = len + oldLen;
    pColumnInfoData->reassigned |= pSource->reassigned;
  } else {
    // The destination is sized by its own width while the copy below uses the source width (e.g. a CHAR_BYTES-wide
    // NULL-type source into a 0-byte destination), so refuse a wider source. A source without data is not copied, so
    // an all-NULL column of a different width stays acceptable.
    if (pSource->pData != NULL && pSource->info.bytes > pColumnInfoData->info.bytes) {
      uError("merge column bytes mismatch, dst:%d src:%d type:%d", pColumnInfoData->info.bytes, pSource->info.bytes,
             pSource->info.type);
      return TSDB_CODE_INVALID_PARA;
    }

    if (finalNumOfRows > (*capacity)) {
      // all data may be null, when the pColumnInfoData->info.type == 0, bytes == 0;
      char* tmp = taosMemoryRealloc(pColumnInfoData->pData, finalNumOfRows * pColumnInfoData->info.bytes);
      if (tmp == NULL) {
        return terrno;
      }

      pColumnInfoData->pData = tmp;
      if (BitmapLen(numOfRow1) < BitmapLen(finalNumOfRows)) {
        char* btmp = taosMemoryRealloc(pColumnInfoData->nullbitmap, BitmapLen(finalNumOfRows));
        if (btmp == NULL) {
          return terrno;
        }
        uint32_t extend = BitmapLen(finalNumOfRows) - BitmapLen(numOfRow1);
        memset(btmp + BitmapLen(numOfRow1), 0, extend);
        pColumnInfoData->nullbitmap = btmp;
      }

      *capacity = finalNumOfRows;
    }

    doBitmapMerge(pColumnInfoData, numOfRow1, pSource, numOfRow2);

    if (pSource->pData) {
      int32_t offset = pColumnInfoData->info.bytes * numOfRow1;
      memcpy(pColumnInfoData->pData + offset, pSource->pData, pSource->info.bytes * numOfRow2);
    }
  }

  return TSDB_CODE_SUCCESS;
}

int32_t colDataAssign(SColumnInfoData* pColumnInfoData, const SColumnInfoData* pSource, int32_t numOfRows,
                      const SDataBlockInfo* pBlockInfo) {
  if (numOfRows <= 0) {
    return numOfRows;
  }

  if (NULL == pColumnInfoData || NULL == pSource) {
    return TSDB_CODE_INVALID_PARA;
  }

  if (pColumnInfoData->info.type != pSource->info.type || (pBlockInfo != NULL && pBlockInfo->capacity < numOfRows)) {
    return TSDB_CODE_INVALID_PARA;
  }

  if (IS_VAR_DATA_TYPE(pColumnInfoData->info.type)) {
    int32_t newLen = pSource->varmeta.length;
    memcpy(pColumnInfoData->varmeta.offset, pSource->varmeta.offset, sizeof(int32_t) * numOfRows);
    if (pColumnInfoData->varmeta.allocLen < newLen) {
      char* tmp = taosMemoryRealloc(pColumnInfoData->pData, newLen);
      if (tmp == NULL) {
        return terrno;
      }

      pColumnInfoData->pData = tmp;
      pColumnInfoData->varmeta.allocLen = newLen;
    }

    pColumnInfoData->varmeta.length = newLen;
    if (pColumnInfoData->pData != NULL && pSource->pData != NULL) {
      memcpy(pColumnInfoData->pData, pSource->pData, newLen);
    }
  } else {
    // The destination buffer was allocated with its own width; a wider source would overrun it.
    // type equality was already enforced above, so this also covers the NULL/NULL pair where
    // a CHAR_BYTES-wide source must not be copied into a 0-byte destination buffer. A source without data is not
    // copied, so an all-NULL column of a different width stays acceptable.
    if (pSource->pData != NULL && pSource->info.bytes > pColumnInfoData->info.bytes) {
      uError("assign column bytes mismatch, dst:%d src:%d type:%d", pColumnInfoData->info.bytes, pSource->info.bytes,
             pSource->info.type);
      return TSDB_CODE_INVALID_PARA;
    }
    memcpy(pColumnInfoData->nullbitmap, pSource->nullbitmap, BitmapLen(numOfRows));
    if (pSource->pData != NULL) {
      memcpy(pColumnInfoData->pData, pSource->pData, pSource->info.bytes * numOfRows);
    }
  }

  pColumnInfoData->hasNull = pSource->hasNull;
  pColumnInfoData->reassigned = pSource->reassigned;
  int16_t slotId = pColumnInfoData->info.slotId;
  pColumnInfoData->info = pSource->info;
  pColumnInfoData->info.slotId = slotId;
  return 0;
}

static int32_t colDataMeasureVarRows(const SColumnInfoData* pCol, int32_t start,
                                     int32_t end, int32_t* pOffset,
                                     int64_t* pLen, bool* pContiguous);

static int32_t colDataAssignVarRows(SColumnInfoData* pDst, int32_t dstIdx,
                                    const SColumnInfoData* pSrc, int32_t srcIdx,
                                    int32_t rows, bool allowShared) {
  if (pSrc->pData == NULL) {
    // A nullable column can have zero-initialized offsets and no payload.
    if (!pSrc->hasNull) {
      if (pSrc->varmeta.offset == NULL) {
        return TSDB_CODE_INVALID_PARA;
      }
      for (int32_t i = 0; i < rows; ++i) {
        if (pSrc->varmeta.offset[srcIdx + i] >= 0) {
          return TSDB_CODE_INVALID_PARA;
        }
      }
    }
    colDataSetNItemsNull(pDst, dstIdx, rows);
    return TSDB_CODE_SUCCESS;
  }
  if (pSrc->varmeta.offset == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }

  const int32_t* offsets = pSrc->varmeta.offset + srcIdx;
  bool shared = allowShared && dstIdx == 0 && pDst->varmeta.length == 0 &&
                pSrc->reassigned && rows > 1;
  for (int32_t i = 1; shared && i < rows; ++i) {
    shared = offsets[i] == offsets[0];
  }

  int32_t first = 0;
  int64_t bytes = 0;
  bool contiguous = true;
  int32_t end = shared ? srcIdx : srcIdx + rows - 1;
  int32_t code = colDataMeasureVarRows(pSrc, srcIdx, end, &first, &bytes,
                                       &contiguous);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }
  if (bytes == 0) {
    colDataSetNItemsNull(pDst, dstIdx, rows);
    return TSDB_CODE_SUCCESS;
  }
  if (bytes > INT32_MAX) {
    return TSDB_CODE_QRY_NOT_ENOUGH_BUFFER;
  }
  code = checkAllocLen(pDst, &pDst->pData, (int32_t)bytes);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }

  // Rows outside the assigned range can still reference the old payload.
  int32_t start = (int32_t)pDst->varmeta.length;
  int32_t pos = start;
  if (contiguous) {
    memcpy(pDst->pData + start, pSrc->pData + first, (size_t)bytes);
  }
  // For overlapping slices of one column, snapshot the offsets before use.
  if (pDst == pSrc) {
    memmove(pDst->varmeta.offset + dstIdx, offsets, rows * sizeof(*offsets));
    offsets = pDst->varmeta.offset + dstIdx;
  }
  for (int32_t i = 0; i < rows; ++i) {
    int32_t offset = offsets[i];
    if (offset < 0) {
      pDst->varmeta.offset[dstIdx + i] = -1;
      pDst->hasNull = true;
    } else if (contiguous) {
      pDst->varmeta.offset[dstIdx + i] = start + (offset - first);
    } else {
      const char* data = pSrc->pData + offset;
      int32_t len = getDataLen(pSrc->info.type, data);
      memcpy(pDst->pData + pos, data, len);
      pDst->varmeta.offset[dstIdx + i] = pos;
      pos += len;
    }
  }
  pDst->varmeta.length += (uint32_t)bytes;
  pDst->reassigned |= shared;
  return TSDB_CODE_SUCCESS;
}

static int64_t blockDataVarRecordLen(int8_t colType, const char* pRec,
                                     int64_t avail);

static bool colDataReuseBroadcast(SColumnInfoData* pDst, int32_t dstIdx,
                                  const SColumnInfoData* pSrc, int32_t srcIdx,
                                  int32_t count) {
  int64_t len = pDst->varmeta.length;
  if (pDst->pData == NULL || pSrc->pData == NULL ||
      pSrc->varmeta.offset == NULL || len != pSrc->varmeta.length ||
      len == 0 || len > INT32_MAX ||
      blockDataVarRecordLen(pDst->info.type, pDst->pData, len) != len) {
    return false;
  }
  const int32_t* offsets = pSrc->varmeta.offset + srcIdx;
  bool hasNull = false;
  for (int32_t i = 0; i < count; ++i) {
    if (offsets[i] != 0 && offsets[i] != -1) {
      return false;
    }
    hasNull |= offsets[i] == -1;
  }
  if (memcmp(pDst->pData, pSrc->pData, (size_t)len) != 0) {
    return false;
  }

  memmove(pDst->varmeta.offset + dstIdx, offsets, count * sizeof(*offsets));
  pDst->hasNull |= hasNull;
  return true;
}

static inline void colDataClearNullBitsRange(char* bitmap, int32_t start, int32_t numRows) {
  if (bitmap == NULL || numRows <= 0) {
    return;
  }
  uint8_t* bm = (uint8_t*)bitmap;
  int32_t  end = start + numRows;
  int32_t  startByte = start >> NBIT;
  int32_t  startBit = start & ((1 << NBIT) - 1);
  int32_t  endByte = end >> NBIT;
  int32_t  endBit = end & ((1 << NBIT) - 1);
  if (startByte == endByte) {
    uint8_t mask = (uint8_t)(((1u << numRows) - 1u) << (8 - startBit - numRows));
    bm[startByte] &= (uint8_t)~mask;
    return;
  }
  if (startBit != 0) {
    uint8_t mask = (uint8_t)((1u << (8 - startBit)) - 1u);
    bm[startByte] &= (uint8_t)~mask;
    startByte++;
  }
  int32_t fullEnd = end >> NBIT;
  if (fullEnd > startByte) {
    memset(bm + startByte, 0, (size_t)(fullEnd - startByte));
  }
  if (endBit != 0) {
    uint8_t mask = (uint8_t)(0xFFu << (8 - endBit));
    bm[endByte] &= (uint8_t)~mask;
  }
}

/* Copy numRows NULL bits between possibly unaligned ranges; returns true if any copied bit is set. */
static inline bool colDataCopyNullBitsRange(char* dst, int32_t dstStart, const char* src, int32_t srcStart,
                                            int32_t numRows) {
  uint8_t*       dbm = (uint8_t*)dst;
  const uint8_t* sbm = (const uint8_t*)src;
  bool           any = false;
  int32_t        done = 0;
  while (done < numRows) {
    int32_t  db = (dstStart + done) & ((1 << NBIT) - 1);
    int32_t  sb = (srcStart + done) & ((1 << NBIT) - 1);
    int32_t  chunk = TMIN(numRows - done, TMIN(8 - db, 8 - sb));
    uint32_t mask = ((1u << chunk) - 1u);
    uint32_t val = ((uint32_t)sbm[(srcStart + done) >> NBIT] >> (8 - sb - chunk)) & mask;
    if (val != 0) {
      any = true;
    }
    int32_t  dShift = 8 - db - chunk;
    uint32_t dmask = mask << dShift;
    int32_t  dByte = (dstStart + done) >> NBIT;
    dbm[dByte] = (uint8_t)((dbm[dByte] & ~dmask) | (val << dShift));
    done += chunk;
  }
  return any;
}

int32_t colDataAssignNRows(SColumnInfoData* pDst, int32_t dstIdx,
                           const SColumnInfoData* pSrc, int32_t srcIdx,
                           int32_t numOfRows) {
  return colDataAssignNRowsExt(pDst, dstIdx, pSrc, srcIdx, numOfRows, true);
}

int32_t colDataAssignNRowsExt(SColumnInfoData* pDst, int32_t dstIdx,
                              const SColumnInfoData* pSrc, int32_t srcIdx,
                              int32_t numOfRows, bool allowShared) {
  if (pDst->info.type != pSrc->info.type ||
      pDst->info.bytes != pSrc->info.bytes) {
    return TSDB_CODE_INVALID_PARA;
  }
  if (numOfRows <= 0) {
    return numOfRows;
  }
  if (srcIdx < 0 || srcIdx > INT32_MAX - numOfRows ||
      dstIdx < 0 || dstIdx > INT32_MAX - numOfRows) {
    return TSDB_CODE_INVALID_PARA;
  }

  if (IS_VAR_DATA_TYPE(pDst->info.type)) {
    if (pDst->varmeta.offset == NULL) {
      return TSDB_CODE_INVALID_PARA;
    }
    if (allowShared && pDst->reassigned &&
        colDataReuseBroadcast(pDst, dstIdx, pSrc, srcIdx, numOfRows)) {
      return TSDB_CODE_SUCCESS;
    }
    return colDataAssignVarRows(pDst, dstIdx, pSrc, srcIdx, numOfRows,
                                allowShared);
  } else {
    if (pSrc->reassigned) {
      return TSDB_CODE_INVALID_PARA;
    }
    if (pSrc->hasNull) {
      bool optimized = false;
      if (pSrc->nullbitmap != NULL && pDst->nullbitmap != NULL) {
        if (pDst->nullbitmap != pSrc->nullbitmap || dstIdx == srcIdx) {
          bool any = colDataCopyNullBitsRange(pDst->nullbitmap, dstIdx, pSrc->nullbitmap, srcIdx, numOfRows);
          if (any) {
            pDst->hasNull = true;
          }
          optimized = true;
        }
      } else if (pSrc->nullbitmap == NULL && pSrc->pData != NULL && pDst->nullbitmap != NULL) {
        colDataClearNullBitsRange(pDst->nullbitmap, dstIdx, numOfRows);
        optimized = true;
      }
      if (!optimized) {
        for (int32_t i = 0; i < numOfRows; ++i) {
          if (colDataIsNull_f(pSrc, srcIdx + i)) {
            colDataSetNull_f(pDst->nullbitmap, dstIdx + i);
            pDst->hasNull = true;
          } else {
            colDataClearNull_f(pDst->nullbitmap, dstIdx + i);
          }
        }
      }
    } else if (NULL != pDst->nullbitmap) {
      // Destination buffers can be reused after a NULL-producing operation.
      // A non-NULL source must overwrite those stale bitmap bits as well.
      colDataClearNullBitsRange(pDst->nullbitmap, dstIdx, numOfRows);
    }

    if (pSrc->pData != NULL) {
      char*       dst = pDst->pData + pDst->info.bytes * dstIdx;
      const char* src = pSrc->pData + pSrc->info.bytes * srcIdx;
      int32_t     bytes = pDst->info.bytes;
      if (1 == numOfRows) {
        if (8 == bytes) {
          uint64_t v = 0;
          memcpy(&v, src, 8);
          memcpy(dst, &v, 8);
        } else if (4 == bytes) {
          uint32_t v = 0;
          memcpy(&v, src, 4);
          memcpy(dst, &v, 4);
        } else if (2 == bytes) {
          uint16_t v = 0;
          memcpy(&v, src, 2);
          memcpy(dst, &v, 2);
        } else if (1 == bytes) {
          dst[0] = src[0];
        } else {
          memcpy(dst, src, (size_t)bytes);
        }
      } else {
        memcpy(dst, src, (size_t)bytes * numOfRows);
      }
    }
  }

  return 0;
}

size_t blockDataGetNumOfCols(const SSDataBlock* pBlock) { return taosArrayGetSize(pBlock->pDataBlock); }

size_t blockDataGetNumOfRows(const SSDataBlock* pBlock) { return pBlock->info.rows; }

// blockDataFromBufWithCapacity() restores NULL markers without updating
// hasNull. Raise the flag where needed, preserving any existing mark.
void blockDataUpdateHasNull(SSDataBlock* pDataBlock) {
  if (pDataBlock == NULL) {
    return;
  }

  size_t numOfCols = taosArrayGetSize(pDataBlock->pDataBlock);
  for (size_t i = 0; i < numOfCols; ++i) {
    SColumnInfoData* pCol = taosArrayGet(pDataBlock->pDataBlock, i);
    if (pCol == NULL || pCol->hasNull) {
      continue;
    }

    if (IS_VAR_DATA_TYPE(pCol->info.type)) {
      // VAR-length types encode NULL as varmeta.offset[r] == -1
      if (pCol->varmeta.offset == NULL) {
        continue;
      }
      for (int32_t r = 0; r < pDataBlock->info.rows; ++r) {
        if (pCol->varmeta.offset[r] == -1) {
          pCol->hasNull = true;
          break;
        }
      }
    } else if (pCol->nullbitmap != NULL) {
      for (int32_t r = 0; r < pDataBlock->info.rows; ++r) {
        if (colDataIsNull_f(pCol, r)) {
          pCol->hasNull = true;
          break;
        }
      }
    }
  }
}

int32_t blockDataUpdateTsWindow(SSDataBlock* pDataBlock, int32_t tsColumnIndex) {
  if (pDataBlock == NULL || pDataBlock->info.rows <= 0 || pDataBlock->info.dataLoad == 0) {
    return 0;
  }

  size_t numOfCols = taosArrayGetSize(pDataBlock->pDataBlock);
  if (numOfCols <= 0) {
    return 0;
  }

  int32_t index = (tsColumnIndex == -1) ? 0 : tsColumnIndex;

  SColumnInfoData* pColInfoData = taosArrayGet(pDataBlock->pDataBlock, index);
  if (pColInfoData == NULL) {
    return 0;
  }

  if (pColInfoData->info.type != TSDB_DATA_TYPE_TIMESTAMP) {
    return 0;
  }

  TSKEY skey = *(TSKEY*)colDataGetData(pColInfoData, 0);
  TSKEY ekey = *(TSKEY*)colDataGetData(pColInfoData, (pDataBlock->info.rows - 1));

  pDataBlock->info.window.skey = TMIN(skey, ekey);
  pDataBlock->info.window.ekey = TMAX(skey, ekey);

  return 0;
}

int32_t blockDataUpdatePkRange(SSDataBlock* pDataBlock, int32_t pkColumnIndex, bool asc) {
  if (pDataBlock == NULL || pDataBlock->info.rows <= 0 || pDataBlock->info.dataLoad == 0 || pkColumnIndex == -1) {
    return 0;
  }

  size_t numOfCols = taosArrayGetSize(pDataBlock->pDataBlock);
  if (numOfCols <= 0) {
    return -1;
  }

  SDataBlockInfo*  pInfo = &pDataBlock->info;
  SColumnInfoData* pColInfoData = taosArrayGet(pDataBlock->pDataBlock, pkColumnIndex);
  if (pColInfoData == NULL) {
    return terrno;
  }

  int8_t pkType = pColInfoData->info.type;
  bool   isScalarPk = IS_NUMERIC_TYPE(pkType) || pkType == TSDB_DATA_TYPE_TIMESTAMP;

  if (!isScalarPk && (pkType != TSDB_DATA_TYPE_VARCHAR)) {
    return 0;
  }

  void* skey = colDataGetData(pColInfoData, 0);
  void* ekey = colDataGetData(pColInfoData, (pInfo->rows - 1));

  int64_t val = 0;
  if (asc) {
    if (isScalarPk) {
      GET_TYPED_DATA(val, int64_t, pkType, skey, typeGetTypeModFromColInfo(&pColInfoData->info));
      VALUE_SET_TRIVIAL_DATUM(&pInfo->pks[0], val);
      GET_TYPED_DATA(val, int64_t, pkType, ekey, typeGetTypeModFromColInfo(&pColInfoData->info));
      VALUE_SET_TRIVIAL_DATUM(&pInfo->pks[1], val);
    } else {  // todo refactor
      memcpy(pInfo->pks[0].pData, varDataVal(skey), varDataLen(skey));
      pInfo->pks[0].nData = varDataLen(skey);

      memcpy(pInfo->pks[1].pData, varDataVal(ekey), varDataLen(ekey));
      pInfo->pks[1].nData = varDataLen(ekey);
    }
  } else {
    if (isScalarPk) {
      GET_TYPED_DATA(val, int64_t, pkType, ekey, typeGetTypeModFromColInfo(&pColInfoData->info));
      VALUE_SET_TRIVIAL_DATUM(&pInfo->pks[0], val);
      GET_TYPED_DATA(val, int64_t, pkType, skey, typeGetTypeModFromColInfo(&pColInfoData->info));
      VALUE_SET_TRIVIAL_DATUM(&pInfo->pks[1], val);
    } else {  // todo refactor
      memcpy(pInfo->pks[0].pData, varDataVal(ekey), varDataLen(ekey));
      pInfo->pks[0].nData = varDataLen(ekey);

      memcpy(pInfo->pks[1].pData, varDataVal(skey), varDataLen(skey));
      pInfo->pks[1].nData = varDataLen(skey);
    }
  }

  return 0;
}

// Resolves the BLOB column of a block once, so a row-append loop can bound it with a single
// pointer comparison instead of walking every column for every appended row.  CREATE TABLE
// accepts at most one BLOB column per table, so this normally yields exactly one; when a
// block does carry several, pCol is left NULL and blockDataBlobInfoExceedLimit() falls back
// to the column walk.
SBlobColInfo blockDataGetBlobCol(const SSDataBlock* pBlock) {
  SBlobColInfo info = {.pCol = NULL, .numOfBlobCols = 0};
  if (pBlock == NULL || pBlock->pDataBlock == NULL) {
    return info;
  }

  int32_t numOfCols = (int32_t)taosArrayGetSize(pBlock->pDataBlock);
  for (int32_t i = 0; i < numOfCols; ++i) {
    SColumnInfoData* pCol = taosArrayGet(pBlock->pDataBlock, i);
    if (pCol == NULL || !IS_STR_DATA_BLOB(pCol->info.type)) {
      continue;
    }

    if (++info.numOfBlobCols > 1) {
      // Several BLOB columns: one cached column cannot bound the block, the caller falls back.
      info.pCol = NULL;
      break;
    }
    info.pCol = pCol;
  }
  return info;
}

// Returns true when the block must be closed before another row is appended: it already
// holds as much BLOB payload as a result block is allowed to (see
// TSDB_MAX_BLOB_BYTES_PER_BLOCK), or one more maximum-sized value would push it over that
// budget.  Only BLOB needs this: RPC cannot carry a block above TRANS_PACKET_LIMIT, and the
// row-count limits that bound every other var-length type are useless for multi-megabyte
// values.  Callers test it as their loop's close condition - the headroom keeps the row that
// was just appended safe, and the following row starts a fresh block.
//
// This is the exact, always-correct form: it walks every column.  Row-append loops use
// blockDataGetBlobCol() + blockDataBlobInfoExceedLimit() instead so that the walk happens
// once per block rather than once per row; that helper comes back here for the multi-BLOB
// case where a single resolved column cannot bound the block.
bool blockDataBlobExceedLimit(const SSDataBlock* pBlock) {
  if (pBlock == NULL || pBlock->pDataBlock == NULL) {
    return false;
  }

  int32_t numOfCols = (int32_t)taosArrayGetSize(pBlock->pDataBlock);
  for (int32_t i = 0; i < numOfCols; ++i) {
    SColumnInfoData* pCol = taosArrayGet(pBlock->pDataBlock, i);
    if (pCol == NULL || !IS_STR_DATA_BLOB(pCol->info.type)) {
      continue;
    }

    // Leave room for one more (max sized) value so the appended row itself cannot overflow.
    if ((uint64_t)pCol->varmeta.length + (uint64_t)TSDB_MAX_BLOB_LEN > (uint64_t)TSDB_MAX_BLOB_BYTES_PER_BLOCK) {
      return true;
    }
  }
  return false;
}

// True when merging pSrc into pDest would push a BLOB column past the per-block payload
// budget, i.e. when the merged block could no longer be sent as a single RPC message (and,
// long before that, would be uselessly large).  blockDataMerge() cannot split a value across
// blocks, so a caller that merges repeatedly (e.g. the projection operator accumulating
// upstream blocks) uses this to decide where to stop and emit pDest.
//
// Two calling conventions are supported, so the caller does not have to be able to ask before
// merging:
//   - before: pSrc is the block about to be merged - the exact test.
//   - after:  pSrc is the block that was just merged.  pDest then already contains it, so
//             the sum over-counts by exactly one pSrc and the answer means "would one more
//             block of this size fit?".  This stops marginally earlier, which only shifts
//             block boundaries and is therefore safe.
// The row-count thresholds that normally bound such loops are useless for multi-megabyte
// values: 16 rows of a 16MB BLOB already fill the 256MB budget, and 128 rows overflow the
// int32 range the per-row offsets live in.
bool blockDataMergeExceedLimit(const SSDataBlock* pDest, const SSDataBlock* pSrc) {
  if (pDest == NULL || pSrc == NULL || pDest->pDataBlock == NULL || pSrc->pDataBlock == NULL) {
    return false;
  }

  int32_t numOfCols = (int32_t)taosArrayGetSize(pDest->pDataBlock);
  int32_t numOfSrcCols = (int32_t)taosArrayGetSize(pSrc->pDataBlock);
  if (numOfCols > numOfSrcCols) {
    numOfCols = numOfSrcCols;
  }

  for (int32_t i = 0; i < numOfCols; ++i) {
    SColumnInfoData* pDstCol = taosArrayGet(pDest->pDataBlock, i);
    SColumnInfoData* pSrcCol = taosArrayGet(pSrc->pDataBlock, i);
    if (pDstCol == NULL || pSrcCol == NULL || !IS_STR_DATA_BLOB(pDstCol->info.type)) {
      continue;
    }

    if ((uint64_t)pDstCol->varmeta.length + (uint64_t)pSrcCol->varmeta.length >
        (uint64_t)TSDB_MAX_BLOB_BYTES_PER_BLOCK) {
      return true;
    }
  }
  return false;
}

int32_t blockDataMerge(SSDataBlock* pDest, const SSDataBlock* pSrc) {
  int32_t code = 0;
  int32_t capacity = pDest->info.capacity;
  size_t  numOfCols = taosArrayGetSize(pDest->pDataBlock);
  for (int32_t i = 0; i < numOfCols; ++i) {
    SColumnInfoData* pCol2 = taosArrayGet(pDest->pDataBlock, i);
    SColumnInfoData* pCol1 = taosArrayGet(pSrc->pDataBlock, i);
    if (pCol1 == NULL || pCol2 == NULL) {
      return terrno;
    }

    capacity = pDest->info.capacity;
    int32_t ret = colDataMergeCol(pCol2, pDest->info.rows, &capacity, pCol1, pSrc->info.rows);
    if (ret < 0) {  // error occurs
      code = ret;
      return code;
    }
  }

  pDest->info.capacity = capacity;
  pDest->info.rows += pSrc->info.rows;
  return code;
}

void blockDataTransform(SSDataBlock* pDest, const SSDataBlock* pSrc) {
  size_t  numOfCols = taosArrayGetSize(pDest->pDataBlock);
  size_t  numOfColsSrc = taosArrayGetSize(pSrc->pDataBlock);
  for (int32_t i = 0; i < numOfCols; ++i) {
    SColumnInfoData* pCol1 = taosArrayGet(pDest->pDataBlock, i);
    for (int32_t j = 0; j < numOfColsSrc; ++j) {
      SColumnInfoData* pCol2 = taosArrayGet(pSrc->pDataBlock, j);
      if (pCol1->info.colId == pCol2->info.colId) {
        TSWAP(*pCol1, *pCol2);
        break;
      }
    }
  }

  pDest->info.rows = pSrc->info.rows;
  pDest->info.capacity = pSrc->info.rows;
}

int32_t blockDataMergeNRows(SSDataBlock* pDest, const SSDataBlock* pSrc, int32_t srcIdx, int32_t numOfRows) {
  int32_t code = 0, lino = 0;
  if (pDest->info.rows + numOfRows > pDest->info.capacity) {
    uError("block capacity %d not enough to merge %d rows, currRows:%" PRId64, pDest->info.capacity, numOfRows, pDest->info.rows);
    TAOS_CHECK_EXIT(TSDB_CODE_INVALID_PARA);
  }

  size_t numOfCols = taosArrayGetSize(pDest->pDataBlock);
  for (int32_t i = 0; i < numOfCols; ++i) {
    SColumnInfoData* pCol2 = taosArrayGet(pDest->pDataBlock, i);
    TSDB_CHECK_NULL(pCol2, code, lino, _exit, terrno);
    SColumnInfoData* pCol1 = taosArrayGet(pSrc->pDataBlock, i);
    TSDB_CHECK_NULL(pCol1, code, lino, _exit, terrno);

    TAOS_CHECK_EXIT(colDataAssignNRows(pCol2, pDest->info.rows, pCol1, srcIdx, numOfRows));
  }

  pDest->info.rows += numOfRows;

_exit:

  if (code) {
    uError("%s failed at line %d since %s", __FUNCTION__, lino, tstrerror(code));
  }
  
  return code;
}

// Shared variable columns reference payloads directly and are not compacted when rows are cut.
// Recompute the retained payload extent instead of using the first removed row's offset.
static void colDataRecalcReassignedVarLength(SColumnInfoData* pCol, size_t numOfRows) {
  if (!pCol->reassigned || pCol->pData == NULL || pCol->varmeta.offset == NULL) {
    return;
  }

  uint32_t oldLength = pCol->varmeta.length;
  if (oldLength == 0) {
    return;
  }

  int64_t newLength = 0;
  bool    hasLast = false;
  int32_t lastOffset = 0;
  int64_t lastRecordLen = 0;
  for (size_t row = 0; row < numOfRows; ++row) {
    int32_t offset = pCol->varmeta.offset[row];
    if (offset == -1) {
      continue;
    }

    int64_t recordLen = 0;
    if (hasLast && offset == lastOffset) {
      recordLen = lastRecordLen;
    } else {
      if (offset < 0 || (uint32_t)offset >= oldLength) {
        return;
      }

      int64_t available = (int64_t)oldLength - offset;
      recordLen = blockDataVarRecordLen(pCol->info.type, pCol->pData + offset, available);
      if (recordLen <= 0 || recordLen > available) {
        return;
      }
      hasLast = true;
      lastOffset = offset;
      lastRecordLen = recordLen;
    }

    int64_t end = (int64_t)offset + recordLen;
    if (end > newLength) {
      newLength = end;
    }
  }

  pCol->varmeta.length = (uint32_t)newLength;
}

static void colDataKeepFirstVarRows(SColumnInfoData* pCol, size_t keep,
                                    size_t total) {
  int32_t* offsets = pCol->varmeta.offset;
  if (offsets == NULL) {
    return;
  }

  // A discarded row can share its payload with a retained row.
  if (pCol->reassigned) {
    colDataRecalcReassignedVarLength(pCol, keep);
  } else if (pCol->varmeta.length > 0) {
    int32_t end = offsets[keep];
    if (end < 0) {
      end = 0;
      for (size_t i = keep; i > 0; --i) {
        int32_t start = offsets[i - 1];
        if (start >= 0) {
          end = start + calcStrBytesByType(pCol->info.type,
                                          pCol->pData + start);
          break;
        }
      }
    }
    pCol->varmeta.length = end;
  }
  memset(offsets + keep, 0, (total - keep) * sizeof(*offsets));
}

void blockDataShrinkNRows(SSDataBlock* pBlock, int32_t numOfRows) {
  if (numOfRows == 0) {
    return;
  }

  if (numOfRows >= pBlock->info.rows) {
    blockDataCleanup(pBlock);
    return;
  }

  size_t numOfCols = taosArrayGetSize(pBlock->pDataBlock);
  for (int32_t i = 0; i < numOfCols; ++i) {
    SColumnInfoData* pCol = taosArrayGet(pBlock->pDataBlock, i);
    if (pCol == NULL) {
      continue;
    }

    if (IS_VAR_DATA_TYPE(pCol->info.type)) {
      colDataKeepFirstVarRows(pCol, pBlock->info.rows - numOfRows,
                              pBlock->info.rows);
    } else {
      int32_t i = pBlock->info.rows - numOfRows;
      for (; i < pBlock->info.rows; ++i) {
        if (BitPos(i)) {
          colDataClearNull_f(pCol->nullbitmap, i);
        } else {
          break;
        }
      }

      int32_t bytes = (pBlock->info.rows - i) / 8;
      memset(&BMCharPos(pCol->nullbitmap, i), 0, bytes);
      i += bytes * 8;

      for (; i < pBlock->info.rows; ++i) {
        colDataClearNull_f(pCol->nullbitmap, i);
      }
    }
  }

  pBlock->info.rows -= numOfRows;
}

size_t blockDataGetSize(const SSDataBlock* pBlock) {
  if (pBlock == NULL || pBlock->pDataBlock == NULL || pBlock->info.rows <= 0) {
    return 0;
  }
  if (pBlock->info.rows > INT32_MAX) {
    terrno = TSDB_CODE_OUT_OF_BUFFER;
    return SIZE_MAX;
  }

  const int32_t numOfRows = (int32_t)pBlock->info.rows;
  size_t total = 0;
  size_t numOfCols = taosArrayGetSize(pBlock->pDataBlock);
  for (size_t i = 0; i < numOfCols; ++i) {
    SColumnInfoData* pColInfoData = taosArrayGet(pBlock->pDataBlock, i);
    if (pColInfoData == NULL) {
      continue;
    }

    size_t colSize = colDataGetFullLength(pColInfoData, numOfRows);
    if (colSize == SIZE_MAX) {
      return SIZE_MAX;
    }
    if (colSize > SIZE_MAX - total) {
      terrno = TSDB_CODE_OUT_OF_BUFFER;
      return SIZE_MAX;
    }
    total += colSize;
  }

  return total;
}

static bool blockDataAddMemorySize(size_t* pTotal, size_t bytes) {
  if (*pTotal > SIZE_MAX - bytes) return false;
  *pTotal += bytes;
  return true;
}

static bool blockDataMultiplyMemorySize(size_t left, size_t right, size_t* pResult) {
  if (right != 0 && left > SIZE_MAX / right) return false;
  *pResult = left * right;
  return true;
}

size_t blockDataGetMemorySize(const SSDataBlock* pBlock) {
  if (pBlock == NULL) return 0;

  size_t total = sizeof(*pBlock);
  if (pBlock->pDataBlock == NULL) return total;
  if (!blockDataAddMemorySize(&total, sizeof(*pBlock->pDataBlock))) return SIZE_MAX;
  size_t arrayDataBytes = 0;
  if (pBlock->pDataBlock->pData != NULL &&
      (!blockDataMultiplyMemorySize(pBlock->pDataBlock->capacity, pBlock->pDataBlock->elemSize, &arrayDataBytes) ||
       !blockDataAddMemorySize(&total, arrayDataBytes))) {
    return SIZE_MAX;
  }

  size_t numOfCols = taosArrayGetSize(pBlock->pDataBlock);
  for (size_t i = 0; i < numOfCols; ++i) {
    const SColumnInfoData* pColumn = taosArrayGet(pBlock->pDataBlock, i);
    if (pColumn == NULL) continue;

    size_t dataBytes = 0;
    size_t auxiliaryBytes = 0;
    if (IS_VAR_DATA_TYPE(pColumn->info.type)) {
      if (pColumn->pData != NULL) dataBytes = pColumn->varmeta.allocLen;
      if (pColumn->varmeta.offset != NULL &&
          !blockDataMultiplyMemorySize(pBlock->info.capacity, sizeof(*pColumn->varmeta.offset), &auxiliaryBytes)) {
        return SIZE_MAX;
      }
    } else {
      if (pColumn->pData != NULL) {
        if (pColumn->info.bytes < 0 ||
            !blockDataMultiplyMemorySize((size_t)pColumn->info.bytes, pBlock->info.capacity, &dataBytes)) {
          return SIZE_MAX;
        }
      }
      if (pColumn->nullbitmap != NULL) {
        auxiliaryBytes = BitmapLen(pBlock->info.capacity);
      }
    }
    if (!blockDataAddMemorySize(&total, dataBytes) || !blockDataAddMemorySize(&total, auxiliaryBytes)) {
      return SIZE_MAX;
    }
  }

  if (pBlock->pBlockAgg != NULL) {
    size_t aggregateBytes = 0;
    if (!blockDataMultiplyMemorySize(numOfCols, sizeof(*pBlock->pBlockAgg), &aggregateBytes) ||
        !blockDataAddMemorySize(&total, aggregateBytes)) {
      return SIZE_MAX;
    }
  }
  return total;
}

// the number of tuples can be fit in one page.
// Actual data rows pluses the corresponding meta data must fit in one memory buffer of the given page size.
int32_t blockDataSplitRows(SSDataBlock* pBlock, bool hasVarCol, int32_t startIndex, int32_t* stopIndex,
                           int32_t pageSize) {
  size_t  numOfCols = taosArrayGetSize(pBlock->pDataBlock);
  int32_t numOfRows = pBlock->info.rows;

  int32_t bitmapChar = 1;

  size_t headerSize = sizeof(int32_t);
  size_t colHeaderSize = numOfCols * (sizeof(int32_t) + 2 * sizeof(uint8_t));

  // TODO speedup by checking if the whole page can fit in firstly.
  if (!hasVarCol) {
    size_t  rowSize = blockDataGetRowSize(pBlock);
    int32_t capacity = blockDataGetCapacityInRow(pBlock, pageSize, headerSize + colHeaderSize);
    if (capacity <= 0) {
      return terrno;
    }

    *stopIndex = startIndex + capacity - 1;
    if (*stopIndex >= numOfRows) {
      *stopIndex = numOfRows - 1;
    }

    return TSDB_CODE_SUCCESS;
  }
  // iterate the rows that can be fit in this buffer page
  int32_t size = (headerSize + colHeaderSize);
  for (int32_t j = startIndex; j < numOfRows; ++j) {
    for (int32_t i = 0; i < numOfCols; ++i) {
      SColumnInfoData* pColInfoData = TARRAY_GET_ELEM(pBlock->pDataBlock, i);
      if (IS_VAR_DATA_TYPE(pColInfoData->info.type)) {
        if (pColInfoData->varmeta.offset[j] != -1) {
          char* p = colDataGetData(pColInfoData, j);
          if (IS_STR_DATA_BLOB(pColInfoData->info.type)) {
            size += blobDataTLen(p);
          } else {
            size += varDataTLen(p);
          }
        }

        size += sizeof(pColInfoData->varmeta.offset[0]);
      } else {
        size += pColInfoData->info.bytes;

        if (((j - startIndex) & 0x07) == 0) {
          size += 1;  // the space for null bitmap
        }
      }
    }

    if (size > pageSize) {  // pageSize must be able to hold one row
      *stopIndex = j - 1;
      if (*stopIndex < startIndex) {
        return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
      }

      return TSDB_CODE_SUCCESS;
    }
  }

  // all fit in
  *stopIndex = numOfRows - 1;
  return TSDB_CODE_SUCCESS;
}

int32_t blockDataExtractBlock(SSDataBlock* pBlock, int32_t startIndex, int32_t rowCount, SSDataBlock** pResBlock) {
  int32_t code = 0;
  QRY_PARAM_CHECK(pResBlock);

  if (pBlock == NULL || startIndex < 0 || rowCount > pBlock->info.rows || rowCount + startIndex > pBlock->info.rows) {
    return TSDB_CODE_INVALID_PARA;
  }

  SSDataBlock* pDst = NULL;
  code = createOneDataBlock(pBlock, false, &pDst);
  if (code) {
    return code;
  }

  code = blockDataEnsureCapacity(pDst, rowCount);
  if (code) {
    blockDataDestroy(pDst);
    return code;
  }

  /* may have disorder varchar data, TODO
    for (int32_t i = 0; i < numOfCols; ++i) {
      SColumnInfoData* pColData = taosArrayGet(pBlock->pDataBlock, i);
      SColumnInfoData* pDstCol = taosArrayGet(pDst->pDataBlock, i);

      colDataAssignNRows(pDstCol, 0, pColData, startIndex, rowCount);
    }
  */

  size_t numOfCols = taosArrayGetSize(pBlock->pDataBlock);
  for (int32_t i = 0; i < numOfCols; ++i) {
    SColumnInfoData* pColData = taosArrayGet(pBlock->pDataBlock, i);
    SColumnInfoData* pDstCol = taosArrayGet(pDst->pDataBlock, i);
    if (pColData == NULL || pDstCol == NULL) {
      continue;
    }

    for (int32_t j = startIndex; j < (startIndex + rowCount); ++j) {
      bool isNull = false;
      if (pBlock->pBlockAgg == NULL) {
        isNull = colDataIsNull_s(pColData, j);
      } else {
        isNull = colDataIsNull(pColData, pBlock->info.rows, j, &pBlock->pBlockAgg[i]);
      }

      if (isNull) {
        colDataSetNULL(pDstCol, j - startIndex);
      } else {
        char* p = colDataGetData(pColData, j);
        code = colDataSetVal(pDstCol, j - startIndex, p, false);
        if (code) {
          blockDataDestroy(pDst);
          return code;
        }
      }
    }
  }

  pDst->info.rows = rowCount;
  *pResBlock = pDst;
  return code;
}

// Exactly the bytes blockDataToBuf (below) writes: the rows header, then
// per column precision(1) + scale(1), the meta and data counted by
// blockDataGetSize, and a 4-byte length. Keep in sync with the layout.
size_t blockDataGetBufSize(const SSDataBlock* pBlock) {
  if (pBlock == NULL || pBlock->pDataBlock == NULL || pBlock->info.rows < 0) {
    return SIZE_MAX;
  }

  size_t numOfCols = taosArrayGetSize(pBlock->pDataBlock);
  size_t dataSize = blockDataGetSize(pBlock);
  const size_t colMetaSize = sizeof(int32_t) + 2 * sizeof(uint8_t);
  if (dataSize == SIZE_MAX) {
    return SIZE_MAX;
  }
  if (numOfCols > (SIZE_MAX - sizeof(uint32_t)) / colMetaSize) {
    terrno = TSDB_CODE_OUT_OF_BUFFER;
    return SIZE_MAX;
  }

  size_t overhead = sizeof(uint32_t) + numOfCols * colMetaSize;
  if (dataSize > SIZE_MAX - overhead) {
    terrno = TSDB_CODE_OUT_OF_BUFFER;
    return SIZE_MAX;
  }
  return overhead + dataSize;
}

/**
 *
 * +------------------+---------------------------------------------+
 * |the number of rows|                         column #1                           |
 * |    (4 bytes)     |------------+-------------+-------------+----------+--------+
 * |                  | precision(1)| scale(1)   | null bitmap | len(4B)  | values |
 * +------------------+------------+-------------+-------------+----------+--------+
 * @param buf
 * @param pBlock
 * @return
 */
int32_t blockDataToBuf(char* buf, const SSDataBlock* pBlock) {
  if (buf == NULL || pBlock == NULL || pBlock->pDataBlock == NULL || pBlock->info.rows < 0 ||
      pBlock->info.rows > INT32_MAX) {
    return TSDB_CODE_INVALID_PARA;
  }

  // write the number of rows
  uint32_t rows = pBlock->info.rows;
  memcpy(buf, &rows, sizeof(rows));

  size_t  numOfCols = taosArrayGetSize(pBlock->pDataBlock);
  int32_t numOfRows = pBlock->info.rows;
  size_t  numOfRowsSz = (size_t)numOfRows;

  char* pStart = buf + sizeof(uint32_t);

  for (int32_t i = 0; i < numOfCols; ++i) {
    SColumnInfoData* pCol = taosArrayGet(pBlock->pDataBlock, i);
    if (pCol == NULL) {
      continue;
    }

    size_t  payloadLen = 0;
    int32_t code = colDataGetPayloadLength(pCol, numOfRows, &payloadLen);
    if (code != TSDB_CODE_SUCCESS) {
      return code;
    }

    *pStart++ = pCol->info.precision;
    *pStart++ = pCol->info.scale;

    char* encodedOffsets = pStart;
    if (IS_VAR_DATA_TYPE(pCol->info.type)) {
      if (numOfRowsSz > 0) {
        memcpy(pStart, pCol->varmeta.offset, numOfRowsSz * sizeof(int32_t));
      }
      pStart += numOfRowsSz * sizeof(int32_t);
    } else {
      size_t bitmapLen = BitmapLen(numOfRowsSz);
      if (bitmapLen > 0) {
        memcpy(pStart, pCol->nullbitmap, bitmapLen);
      }
      pStart += bitmapLen;
    }

    uint32_t dataSize = (uint32_t)payloadLen;

    memcpy(pStart, &dataSize, sizeof(dataSize));
    pStart += sizeof(int32_t);

    if (pCol->reassigned && IS_VAR_DATA_TYPE(pCol->info.type) && NULL != pCol->pData) {
      char* payload = pStart;
      for (int32_t row = 0; row < numOfRows; ++row) {
        int32_t offset = pCol->varmeta.offset[row];
        if (offset == -1) {
          continue;
        }

        int32_t encodedOffset = (int32_t)(pStart - payload);
        memcpy(encodedOffsets + (size_t)row * sizeof(encodedOffset),
               &encodedOffset, sizeof(encodedOffset));
        char*   pColData = pCol->pData + offset;
        int32_t colSize = calcStrBytesByType(pCol->info.type, pColData);
        // if (pCol->info.type == TSDB_DATA_TYPE_JSON) {
        //   colSize = getJsonValueLen(pColData);
        // } else if (IS_STR_DATA_BLOB(pCol->info.type)) {
        //   colSize = blobDataTLen(pColData);
        // } else {
        //   colSize = varDataTLen(pColData);
        // }
        memcpy(pStart, pColData, colSize);
        pStart += colSize;
      }
    } else {
      if (dataSize != 0) {
        // ubsan reports error if pCol->pData==NULL && dataSize==0
        memcpy(pStart, pCol->pData, dataSize);
      }
      pStart += dataSize;
    }
  }

  return 0;
}

// Returns the total serialized length of one var-type record, or a
// non-positive value when the record cannot be read within avail bytes.
static int64_t blockDataVarRecordLen(int8_t colType, const char* pRec,
                                     int64_t avail) {
  if (IS_STR_DATA_BLOB(colType)) {
    if (avail < (int64_t)BLOBSTR_HEADER_SIZE) {
      return -1;
    }
    // Blob lengths are uint32 and may exceed INT32_MAX in a corrupt
    // header; calcStrBytesByType returns int32 and would truncate such a
    // value into an in-bounds one. Widen each operand before the addition:
    // blobDataTLen's size_t arithmetic would already wrap on 32-bit
    // targets before any cast could preserve the value.
    uint32_t length = 0;
    memcpy(&length, pRec, sizeof(length));
    return (int64_t)BLOBSTR_HEADER_SIZE + length;
  }
  if (colType == TSDB_DATA_TYPE_JSON) {
    size_t recordLen = 0;
    if (avail <= 0 ||
        !blockDataValidateVariableValue(colType, pRec, (size_t)avail, &recordLen)) {
      return -1;
    }
    return (int64_t)recordLen;
  } else if (avail < (int64_t)VARSTR_HEADER_SIZE) {
    return -1;
  }
  return calcStrBytesByType(colType, (char*)pRec);
}

// Read-only walk over a blockDataToBuf-serialized buffer, checking every
// field against bufSize and the target schema before blockDataFromBuf may
// allocate from or copy the in-buffer sizes. Column order and skip rules
// mirror blockDataFromBuf exactly.
static int32_t blockDataValidateSerialized(const SSDataBlock* pBlock,
                                           const char* buf, int64_t bufSize) {
  if (bufSize < (int64_t)sizeof(uint32_t)) {
    return TSDB_CODE_FILE_CORRUPTED;
  }

  int32_t numOfRows = 0;
  memcpy(&numOfRows, buf, sizeof(numOfRows));
  size_t numOfCols = taosArrayGetSize(pBlock->pDataBlock);
  if (numOfRows <= 0 || numOfCols == 0) {
    return TSDB_CODE_FILE_CORRUPTED;
  }

  int64_t cursor = sizeof(uint32_t);
  for (int32_t i = 0; i < numOfCols; ++i) {
    SColumnInfoData* pCol = taosArrayGet(pBlock->pDataBlock, i);
    if (pCol == NULL) {
      continue;
    }
    if (pCol->info.noData) {
      // noData is a reader-side skip flag, while blockDataToBuf preserves
      // the full column layout. The caller must provide a materialized
      // decode schema when using the bounded reader.
      return TSDB_CODE_INVALID_PARA;
    }

    // Both branches widen to int64 before any arithmetic: BitmapLen's
    // int32 (_n)+7 would overflow for row counts near INT32_MAX.
    bool    isVarType = IS_VAR_DATA_TYPE(pCol->info.type);
    int64_t metaSize = isVarType ? (int64_t)numOfRows * sizeof(int32_t)
                                 : (((int64_t)numOfRows + 7) >> 3);
    int64_t colHeadSize = 2 * (int64_t)sizeof(uint8_t);
    if (cursor + colHeadSize + metaSize + (int64_t)sizeof(int32_t) >
        bufSize) {
      return TSDB_CODE_FILE_CORRUPTED;
    }
    cursor += colHeadSize;
    const char* pMeta = buf + cursor;
    cursor += metaSize;

    int32_t colLength = 0;
    memcpy(&colLength, buf + cursor, sizeof(colLength));
    cursor += sizeof(colLength);
    if (colLength < 0 || cursor + colLength > bufSize) {
      return TSDB_CODE_FILE_CORRUPTED;
    }

    if (isVarType) {
      // Offsets are consumed by row readers after deserialization; each
      // record (length header and payload) must lie fully inside the
      // column payload, and -1 marks NULL. An offset merely starting
      // in-bounds is not enough: its length header could cross the end.
      const char* pPayload = buf + cursor;
      for (int32_t r = 0; r < numOfRows; ++r) {
        int32_t offset = 0;
        memcpy(&offset, pMeta + (int64_t)r * sizeof(offset), sizeof(offset));
        if (offset == -1) {
          continue;
        }
        if (offset < 0 || offset >= colLength) {
          return TSDB_CODE_FILE_CORRUPTED;
        }
        int64_t recLen = blockDataVarRecordLen(pCol->info.type,
                                               pPayload + offset,
                                               (int64_t)colLength - offset);
        if (recLen <= 0 || offset + recLen > colLength) {
          return TSDB_CODE_FILE_CORRUPTED;
        }
      }
    } else {
      // Exactly what blockDataToBuf writes (colDataGetLength): 0 only for
      // NULL-type columns. Accepting a zeroed colLength for other fixed
      // columns would skip the copy and silently surface stale target data.
      int64_t expected = pCol->info.type == TSDB_DATA_TYPE_NULL
                             ? 0
                             : (int64_t)numOfRows * pCol->info.bytes;
      if (colLength != expected) {
        return TSDB_CODE_FILE_CORRUPTED;
      }
    }
    cursor += colLength;
  }

  // The writer produces exactly this many bytes; trailing bytes mean the
  // buffer does not match the serialized block.
  if (cursor != bufSize) {
    return TSDB_CODE_FILE_CORRUPTED;
  }
  return TSDB_CODE_SUCCESS;
}

int32_t blockDataFromBufBounded(SSDataBlock* pBlock, const char* buf,
                                int32_t bufSize) {
  if (pBlock == NULL || buf == NULL || bufSize < 0) {
    return TSDB_CODE_INVALID_PARA;
  }

  int32_t code = blockDataValidateSerialized(pBlock, buf, bufSize);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }
  return blockDataFromBuf(pBlock, buf);
}

// Validate the var-length columns of an already decoded block: every non-NULL
// offset must address a record that fits inside the decoded payload. This runs
// on the template's own buffers, so it stays meaningful even when the page the
// image came from is being rewritten.
//
// blockDataVarRecordLen() returns -1 when it cannot determine a record length
// (truncated header, invalid JSON tag, ...). A valid image is always
// self-consistent, so an undeterminable record here is treated as corruption and
// the query is failed: the only way such a record appears is a torn page, which
// is exactly what must not be decoded.
static int32_t blockDataValidateDecodedVarCols(const SSDataBlock* pBlock, int32_t numOfRows) {
  size_t numOfCols = taosArrayGetSize(pBlock->pDataBlock);

  for (int32_t i = 0; i < numOfCols; ++i) {
    const SColumnInfoData* pCol = taosArrayGet(pBlock->pDataBlock, i);
    if (pCol == NULL || pCol->info.noData || !IS_VAR_DATA_TYPE(pCol->info.type)) {
      continue;
    }

    int64_t payloadLen = pCol->varmeta.length;
    for (int32_t r = 0; r < numOfRows; ++r) {
      int32_t offset = pCol->varmeta.offset[r];
      if (offset == -1) {
        continue;  // NULL row
      }
      if (offset < 0 || (int64_t)offset >= payloadLen || pCol->pData == NULL) {
        return TSDB_CODE_FILE_CORRUPTED;
      }
      int64_t recLen =
          blockDataVarRecordLen(pCol->info.type, pCol->pData + offset, payloadLen - offset);
      if (recLen <= 0 || (int64_t)offset + recLen > payloadLen) {
        return TSDB_CODE_FILE_CORRUPTED;
      }
    }
  }
  return TSDB_CODE_SUCCESS;
}

// Smallest size the image of numOfRows rows can serialize to, computed from the
// template alone (no page read): the 4-byte row count, a 6-byte header per
// column, a null bitmap (fixed columns) or offset table (var columns) sized by
// numOfRows, and the fixed-column payload. blockDataToBuf() writes all of these
// for every column -- including a skipped (noData) column, whose bytes are still
// in the image -- and a NULL-type column still carries a bitmap even though it
// has no payload. Var payload is not counted (a valid empty record is 0 bytes),
// so this is an exact lower bound and never rejects a valid image. Returns
// FILE_CORRUPTED as soon as the running size exceeds cap.
static int32_t blockDataPageMinImageSize(const SSDataBlock* pBlock, int32_t numOfRows, int64_t cap) {
  int64_t minImageSize = (int64_t)sizeof(uint32_t);
  size_t  numOfCols = taosArrayGetSize(pBlock->pDataBlock);
  for (int32_t i = 0; i < numOfCols; ++i) {
    SColumnInfoData* pCol = taosArrayGet(pBlock->pDataBlock, i);
    if (pCol == NULL) {
      continue;
    }
    minImageSize += (int64_t)(2 * sizeof(uint8_t) + sizeof(int32_t));
    if (IS_VAR_DATA_TYPE(pCol->info.type)) {
      minImageSize += (int64_t)numOfRows * (int64_t)sizeof(int32_t);
    } else {
      minImageSize += ((int64_t)numOfRows + 7) >> 3;  // per-column null bitmap
      if (pCol->info.type != TSDB_DATA_TYPE_NULL) {
        minImageSize += (int64_t)numOfRows * (int64_t)pCol->info.bytes;
      }
    }
    if (minImageSize > cap) {
      return TSDB_CODE_FILE_CORRUPTED;
    }
  }
  return TSDB_CODE_SUCCESS;
}

// Decode one column of a page image, advancing *pCursor past it. Every length is
// range checked against cap and only then used, so the checked length is the
// copied length. A skipped (noData) column still occupies its header, bitmap or
// offset table and payload in the image, so all of them are consumed; only the
// data copy is skipped. Var offsets are validated later by
// blockDataValidateDecodedVarCols().
static int32_t blockDataPageReadColumn(SColumnInfoData* pCol, int32_t colIdx, const char* buf, int64_t* pCursor,
                                       int64_t cap, int32_t numOfRows) {
  int64_t cursor = *pCursor;
  if (cursor + 2 * (int64_t)sizeof(uint8_t) > cap) {
    return TSDB_CODE_FILE_CORRUPTED;
  }
  pCol->info.precision = (uint8_t)buf[cursor];
  pCol->info.scale = (uint8_t)buf[cursor + 1];
  cursor += 2 * (int64_t)sizeof(uint8_t);

  bool    isVarType = IS_VAR_DATA_TYPE(pCol->info.type);
  int64_t metaSize = isVarType ? (int64_t)numOfRows * sizeof(int32_t) : (((int64_t)numOfRows + 7) >> 3);
  if (cursor + metaSize > cap) {
    return TSDB_CODE_FILE_CORRUPTED;
  }
  // blockDataToBuf() writes every column, so a column the caller asked to skip
  // still occupies its bytes; the cursor has to walk over them or the next
  // column is read from the wrong place.
  if (!pCol->info.noData) {
    if (isVarType) {
      memcpy(pCol->varmeta.offset, buf + cursor, metaSize);
    } else {
      memcpy(pCol->nullbitmap, buf + cursor, metaSize);
    }
  }
  cursor += metaSize;
  if (!pCol->info.noData) {
    colDataUpdateHasNull(pCol, numOfRows);
  }

  if (cursor + (int64_t)sizeof(int32_t) > cap) {
    return TSDB_CODE_FILE_CORRUPTED;
  }
  int32_t colLength = 0;
  memcpy(&colLength, buf + cursor, sizeof(colLength));
  cursor += sizeof(int32_t);
  if (colLength < 0 || cursor + colLength > cap) {
    return TSDB_CODE_FILE_CORRUPTED;
  }

  if (isVarType) {
    // The offset table was consumed above and the payload by the cursor bump
    // below; var offsets are validated after decode. A noData var column is not
    // materialised, so only its bytes are consumed.
    if (!pCol->info.noData) {
      if (pCol->varmeta.allocLen < colLength) {
        char* tmp = taosMemoryRealloc(pCol->pData, colLength);
        if (tmp == NULL) {
          return terrno;
        }
        pCol->pData = tmp;
        pCol->varmeta.allocLen = colLength;
      }
      pCol->varmeta.length = colLength;
    }
  } else {
    // A zero length only belongs to a NULL-type column; every other fixed column
    // must be exactly numOfRows * info.bytes, and a non-NULL column with a zero
    // width cannot be materialised at all. Validate even for a skipped column: a
    // corrupt zero length would otherwise be accepted on the last column or
    // shift the next column's header.
    if (pCol->info.type != TSDB_DATA_TYPE_NULL && pCol->info.bytes <= 0) {
      uError("blockDataFromBufPage: fixed col %d type %d has invalid width %d", colIdx, pCol->info.type,
             pCol->info.bytes);
      return TSDB_CODE_FILE_CORRUPTED;
    }
    int64_t expected = pCol->info.type == TSDB_DATA_TYPE_NULL ? 0 : (int64_t)numOfRows * pCol->info.bytes;
    if (colLength != expected) {
      uError("blockDataFromBufPage: fixed col %d type %d length mismatch, colLen=%d expected=%" PRId64
             " (rows=%d bytes=%d)",
             colIdx, pCol->info.type, colLength, expected, numOfRows, pCol->info.bytes);
      return TSDB_CODE_FILE_CORRUPTED;
    }
  }

  if (colLength != 0 && !pCol->info.noData) {
    memcpy(pCol->pData, buf + cursor, colLength);
  }
  cursor += colLength;
  *pCursor = cursor;
  return TSDB_CODE_SUCCESS;
}

// Decode the block image stored at the start of a fixed-size page (external
// sort / window-function spill pages). The image carries no length of its own
// and usually ends before the page, so trailing slack is accepted.
//
// The image is consumed in a single pass: every field is range checked against
// pageSize and only then used, so the length that was checked is the length that
// is allocated and copied. One pass (rather than a validate-then-decode pair)
// guarantees a length cannot change between the check and its use; it assumes
// the page is content-stable for the call (the caller must serialise page
// lifetime against decoding, e.g. via the task owner claim -- see tdatablock.h).
int32_t blockDataFromBufPage(SSDataBlock* pBlock, const char* buf, size_t pageSize) {
  if (pBlock == NULL || buf == NULL || pageSize < sizeof(uint32_t) || pageSize > (size_t)INT32_MAX) {
    return TSDB_CODE_INVALID_PARA;
  }

  const int64_t cap = (int64_t)pageSize;
  pBlock->info.lastScanCandidate = false;
  // Rows are marked decoded only once the whole image has been consumed, so
  // every failure path below (including the early row-count checks) returns with
  // rows == 0 -- never a half-decoded block a caller could mistake for valid.
  pBlock->info.rows = 0;
  int32_t numOfRows = 0;
  memcpy(&numOfRows, buf, sizeof(numOfRows));
  // A row occupies at least one null bit or one var offset in the image (at most
  // 8 rows per byte), so a count above 8x the page size is corrupt and must not
  // size the template. A NULL-type column stores only a bitmap bit per row and
  // no payload, so a one-byte-per-row bound would wrongly reject it.
  if (numOfRows <= 0 || (int64_t)numOfRows > cap * 8) {
    return TSDB_CODE_FILE_CORRUPTED;
  }

  // Reject before sizing the template: the minimum serialized size is computed
  // from the template alone. A per-row minimum would miss the NULL-column
  // bitmaps and the fixed per-column headers, letting a page inflate the
  // template before the per-column checks reject it.
  int32_t code = blockDataPageMinImageSize(pBlock, numOfRows, cap);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }

  code = blockDataEnsureCapacity(pBlock, numOfRows);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }

  int64_t cursor = (int64_t)sizeof(uint32_t);
  size_t  numOfCols = taosArrayGetSize(pBlock->pDataBlock);
  for (int32_t i = 0; i < numOfCols; ++i) {
    SColumnInfoData* pCol = taosArrayGet(pBlock->pDataBlock, i);
    if (pCol == NULL) {
      continue;
    }
    code = blockDataPageReadColumn(pCol, i, buf, &cursor, cap, numOfRows);
    if (code != TSDB_CODE_SUCCESS) {
      return code;
    }
  }

  // Validate before publishing the row count: a corrupt var record must leave
  // the block empty (rows == 0), matching the documented failure contract.
  code = blockDataValidateDecodedVarCols(pBlock, numOfRows);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }
  pBlock->info.rows = numOfRows;
  return TSDB_CODE_SUCCESS;
}

int32_t blockDataFromBuf(SSDataBlock* pBlock, const char* buf) {
  pBlock->info.lastScanCandidate = false;
  int32_t numOfRows = 0;
  memcpy(&numOfRows, buf, sizeof(numOfRows));
  if (numOfRows == 0) {
    return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  }
  int32_t code = blockDataEnsureCapacity(pBlock, numOfRows);
  if (code) {
    return code;
  }

  pBlock->info.rows = numOfRows;
  size_t      numOfCols = taosArrayGetSize(pBlock->pDataBlock);
  const char* pStart = buf + sizeof(uint32_t);

  for (int32_t i = 0; i < numOfCols; ++i) {
    SColumnInfoData* pCol = taosArrayGet(pBlock->pDataBlock, i);
    if (pCol == NULL) {
      continue;
    }

    pCol->info.precision = *(uint8_t*)pStart;
    pStart += sizeof(uint8_t);
    pCol->info.scale = *(uint8_t*)pStart;
    pStart += sizeof(uint8_t);

    if (pCol->info.noData) {
      // The caller requested that this column not be decoded.
      continue;
    }

    if (IS_VAR_DATA_TYPE(pCol->info.type)) {
      size_t metaSize = pBlock->info.rows * sizeof(int32_t);
      memcpy(pCol->varmeta.offset, pStart, metaSize);
      pStart += metaSize;
    } else {
      memcpy(pCol->nullbitmap, pStart, BitmapLen(pBlock->info.rows));
      pStart += BitmapLen(pBlock->info.rows);
    }
    colDataUpdateHasNull(pCol, pBlock->info.rows);

    int32_t colLength = 0;
    memcpy(&colLength, pStart, sizeof(colLength));
    pStart += sizeof(int32_t);

    if (IS_VAR_DATA_TYPE(pCol->info.type)) {
      if (pCol->varmeta.allocLen < colLength) {
        char* tmp = taosMemoryRealloc(pCol->pData, colLength);
        if (tmp == NULL) {
          return terrno;
        }

        pCol->pData = tmp;
        pCol->varmeta.allocLen = colLength;
      }

      pCol->varmeta.length = colLength;
      if (pCol->varmeta.length > pCol->varmeta.allocLen) {
        return TSDB_CODE_FAILED;
      }
    } else {
      int32_t expected = colDataGetLength(pCol, pBlock->info.rows);
      if (colLength != 0 && colLength != expected) {
        // Fixed-length column: the serialized length must be exactly
        // numOfRows * info.bytes (that is what blockDataToBuf writes).
        // Any other value means the page column's width does not match this
        // template block (a read/write schema mismatch); the memcpy below would
        // then overflow pData or misread the block. Fail fast rather than only
        // guarding against over-length. (colLength == 0 is a NULL-type column.)
        uError("blockDataFromBuf: fixed col %d type %d length mismatch, "
               "colLen=%d expected=%" PRId64 " (rows=%d bytes=%d)",
               i, pCol->info.type, colLength, (int64_t)expected,
               (int32_t)pBlock->info.rows, pCol->info.bytes);
        return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
      }
    }
    if (colLength != 0) {
      // ubsan reports error if colLength==0 && pCol->pData == 0
      memcpy(pCol->pData, pStart, colLength);
    }
    pStart += colLength;
  }

  return TSDB_CODE_SUCCESS;
}

static int32_t checkBlockDataBufCapacity(const char* pStart, const char* pEnd, size_t required, int32_t col) {
  if (required > (size_t)(pEnd - pStart)) {
    uError("block data decode exceeds buffer: col:%d required:%zu remaining:%zu", col, required,
           (size_t)(pEnd - pStart));
    return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  }
  return TSDB_CODE_SUCCESS;
}

int32_t blockDataFromBufWithCapacity(SSDataBlock* pBlock, const char* buf, size_t capacity, int32_t numOfCols) {
  if (NULL == pBlock || NULL == buf || capacity < sizeof(int32_t) || numOfCols <= 0 ||
      numOfCols > taosArrayGetSize(pBlock->pDataBlock)) {
    return TSDB_CODE_INVALID_PARA;
  }

  pBlock->info.lastScanCandidate = false;
  const char* pStart = buf;
  const char* pEnd = buf + capacity;
  int32_t     numOfRows = 0;
  int32_t     code = TSDB_CODE_SUCCESS;
  memcpy(&numOfRows, pStart, sizeof(numOfRows));
  pStart += sizeof(numOfRows);

  if (numOfRows <= 0) {
    uError("block data decode has invalid row count:%d", numOfRows);
    return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  }

  code = blockDataEnsureCapacity(pBlock, numOfRows);
  if (TSDB_CODE_SUCCESS != code) {
    return code;
  }
  pBlock->info.rows = numOfRows;

  for (int32_t i = 0; i < numOfCols; ++i) {
    SColumnInfoData* pCol = taosArrayGet(pBlock->pDataBlock, i);
    if (NULL == pCol) {
      uError("block data decode gets null column:%d", i);
      return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
    }

    code = checkBlockDataBufCapacity(pStart, pEnd, 2 * sizeof(uint8_t), i);
    if (TSDB_CODE_SUCCESS != code) {
      return code;
    }
    pCol->info.precision = *(const uint8_t*)pStart++;
    pCol->info.scale = *(const uint8_t*)pStart++;

    if (pCol->info.noData) {
      continue;
    }

    size_t metaSize = IS_VAR_DATA_TYPE(pCol->info.type) ? (size_t)numOfRows * sizeof(int32_t) : BitmapLen(numOfRows);
    code = checkBlockDataBufCapacity(pStart, pEnd, metaSize, i);
    if (TSDB_CODE_SUCCESS != code) {
      return code;
    }
    if (IS_VAR_DATA_TYPE(pCol->info.type)) {
      memcpy(pCol->varmeta.offset, pStart, metaSize);
    } else {
      memcpy(pCol->nullbitmap, pStart, metaSize);
    }
    pStart += metaSize;

    code = checkBlockDataBufCapacity(pStart, pEnd, sizeof(int32_t), i);
    if (TSDB_CODE_SUCCESS != code) {
      return code;
    }
    int32_t colLength = 0;
    memcpy(&colLength, pStart, sizeof(colLength));
    pStart += sizeof(colLength);
    if (colLength < 0) {
      uError("block data decode has negative column length: col:%d length:%d", i, colLength);
      return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
    }

    code = checkBlockDataBufCapacity(pStart, pEnd, (size_t)colLength, i);
    if (TSDB_CODE_SUCCESS != code) {
      return code;
    }

    if (IS_VAR_DATA_TYPE(pCol->info.type)) {
      if (pCol->varmeta.allocLen < colLength) {
        char* pData = taosMemoryRealloc(pCol->pData, colLength);
        if (NULL == pData) {
          return terrno;
        }
        pCol->pData = pData;
        pCol->varmeta.allocLen = colLength;
      }
      pCol->varmeta.length = colLength;
    } else {
      int32_t expected = colDataGetLength(pCol, numOfRows);
      if (colLength != 0 && colLength != expected) {
        uError("block data decode has fixed column length mismatch: col:%d length:%d expected:%d", i, colLength,
               expected);
        return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
      }
    }

    if (colLength > 0) {
      memcpy(pCol->pData, pStart, colLength);
    }
    pStart += colLength;
  }

  if (pStart != pEnd) {
    uError("block data decode has trailing bytes:%zu", (size_t)(pEnd - pStart));
    return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  }
  return TSDB_CODE_SUCCESS;
}

size_t blockDataGetRowSize(SSDataBlock* pBlock) {
  if (pBlock->info.rowSize == 0) {
    size_t rowSize = 0;

    size_t numOfCols = taosArrayGetSize(pBlock->pDataBlock);
    for (int32_t i = 0; i < numOfCols; ++i) {
      SColumnInfoData* pColInfo = taosArrayGet(pBlock->pDataBlock, i);
      if (pColInfo == NULL) {
        continue;
      }

      rowSize += pColInfo->info.bytes;
    }

    pBlock->info.rowSize = rowSize;
  }

  return pBlock->info.rowSize;
}

size_t blockDataGetSerialMetaSizeImpl(uint32_t numOfCols, bool internal) {
  // | version | total length | total rows | blankFull | total columns | flag seg| block group id | column schema
  // | each column length
  // internal: | scanFlag baseGid |
  return sizeof(int32_t) + sizeof(int32_t) + sizeof(int32_t) + sizeof(bool) + sizeof(int32_t) + sizeof(int32_t) +
         sizeof(uint64_t) + numOfCols * (sizeof(int8_t) + sizeof(int32_t)) + numOfCols * sizeof(int32_t) + 
         (internal ? (sizeof(uint8_t) + sizeof(uint64_t) + numOfCols * sizeof(int16_t)) : 0);
}

size_t blockDataGetSerialMetaSizeInternal(uint32_t numOfCols) {
  return blockDataGetSerialMetaSizeImpl(numOfCols, true);
}

/**
 * @refitem blockDataToBuf for the meta size
 * @param pBlock
 * @return
 */
size_t blockDataGetSerialMetaSize(uint32_t numOfCols) {
  return blockDataGetSerialMetaSizeImpl(numOfCols, false);
}

double blockDataGetSerialRowSize(const SSDataBlock* pBlock) {
  double rowSize = 0;

  size_t numOfCols = taosArrayGetSize(pBlock->pDataBlock);
  for (int32_t i = 0; i < numOfCols; ++i) {
    SColumnInfoData* pColInfo = taosArrayGet(pBlock->pDataBlock, i);
    if (pColInfo == NULL) {
      continue;
    }

    rowSize += pColInfo->info.bytes;
    if (IS_VAR_DATA_TYPE(pColInfo->info.type)) {
      rowSize += sizeof(int32_t);
    } else {
      rowSize += 1 / 8.0;  // one bit for each record
    }
  }

  return rowSize;
}

typedef struct SSortKeyCell {
  SColumnInfoData* pCol;  // NULL when the order slot is invalid, key skipped
  __compar_fn_t    fn;    // resolved comparator, cached across comparisons
  bool             nullFirst;
  bool             isJson;
  bool             jsonQueryKey;
  int32_t          order;
} SSortKeyCell;

// kind of the specialized single-key comparison (fixed-length, no NULL)
enum {
  BLOCK_SORT_CMP_FN = 0,
  BLOCK_SORT_CMP_I8,
  BLOCK_SORT_CMP_I16,
  BLOCK_SORT_CMP_I32,
  BLOCK_SORT_CMP_I64,
  BLOCK_SORT_CMP_U8,
  BLOCK_SORT_CMP_U16,
  BLOCK_SORT_CMP_U32,
  BLOCK_SORT_CMP_U64,
  BLOCK_SORT_CMP_F32,
  BLOCK_SORT_CMP_F64,
};

typedef struct SSDataBlockSortHelper {
  SArray*      orderInfo;  // SArray<SBlockOrderInfo>
  SSDataBlock* pDataBlock;
  // compact key descriptors built once per sort; dataBlockCompar reads them
  // without touching the order array or re-checking key types per comparison
  int32_t          numOfKeys;
  SSortKeyCell*    pKeys;
  // single-key fast path (pOrderInfo.size == 1, fixed-length key, no NULL)
  int32_t          keyCmpKind;
  SColumnInfoData* pKeyCol;
  bool             keyDesc;
} SSDataBlockSortHelper;

#define BLOCK_SORT_CMP3(lv, rv) ((lv) > (rv) ? 1 : ((lv) < (rv) ? -1 : 0))

static FORCE_INLINE int32_t compareSingleKeyFloat(float p1, float p2) {
  if (isnan(p1) && isnan(p2)) {
    return 0;
  }
  if (isnan(p1)) {
    return -1;
  }
  if (isnan(p2)) {
    return 1;
  }
  if (FLT_EQUAL(p1, p2)) {
    return 0;
  }
  return FLT_GREATER(p1, p2) ? 1 : -1;
}

static FORCE_INLINE int32_t compareSingleKeyDouble(double p1, double p2) {
  if (isnan(p1) && isnan(p2)) {
    return 0;
  }
  if (isnan(p1)) {
    return -1;
  }
  if (isnan(p2)) {
    return 1;
  }
  if (DBL_EQUAL(p1, p2)) {
    return 0;
  }
  return DBL_GREATER(p1, p2) ? 1 : -1;
}

/*
 * Specialized copy of taosqsort_r's exact introsort sequence for an int32 row-index
 * array ordered by a non-NULL double key column. Keeping the same pivot and swap
 * operations preserves the deterministic order of equal keys while removing the
 * per-comparison indirect call and key-kind dispatch from the hot loop.
 */
static FORCE_INLINE int32_t blockDoubleKeyCmp(const int32_t* arr, const double* data, int32_t a, int32_t b, bool desc) {
  int32_t ret = compareSingleKeyDouble(data[arr[a]], data[arr[b]]);
  return desc ? -ret : ret;
}

static void blockSortIndexByDouble(int32_t* arr, const double* data, int32_t nelem, bool desc) {
  const int32_t MAX_THRESH = 6;
  if (nelem <= 0) return;
  int32_t stackLo[CHAR_BIT * sizeof(size_t)];
  int32_t stackHi[CHAR_BIT * sizeof(size_t)];
  int32_t top = 0;
  if (nelem > MAX_THRESH) {
    int32_t lo = 0;
    int32_t hi = nelem - 1;
    stackLo[top] = 0;
    stackHi[top] = 0;
    ++top;
    while (top > 0) {
      int32_t mid = lo + ((hi - lo) >> 1);
      if (blockDoubleKeyCmp(arr, data, mid, lo, desc) < 0) {
        int32_t t = arr[mid];
        arr[mid] = arr[lo];
        arr[lo] = t;
      }
      bool jumped = false;
      if (blockDoubleKeyCmp(arr, data, hi, mid, desc) < 0) {
        int32_t t = arr[mid];
        arr[mid] = arr[hi];
        arr[hi] = t;
      } else {
        jumped = true;
      }
      if (!jumped && blockDoubleKeyCmp(arr, data, mid, lo, desc) < 0) {
        int32_t t = arr[mid];
        arr[mid] = arr[lo];
        arr[lo] = t;
      }

      int32_t left = lo + 1;
      int32_t right = hi - 1;
      do {
        while (blockDoubleKeyCmp(arr, data, left, mid, desc) < 0) ++left;
        while (blockDoubleKeyCmp(arr, data, mid, right, desc) < 0) --right;
        if (left < right) {
          int32_t t = arr[left];
          arr[left] = arr[right];
          arr[right] = t;
          if (mid == left)
            mid = right;
          else if (mid == right)
            mid = left;
          ++left;
          --right;
        } else if (left == right) {
          ++left;
          --right;
          break;
        }
      } while (left <= right);

      if ((right - lo) >= 0 && (right - lo) <= MAX_THRESH) {
        if ((hi - left) >= 0 && (hi - left) <= MAX_THRESH) {
          --top;
          lo = stackLo[top];
          hi = stackHi[top];
        } else {
          lo = left;
        }
      } else if ((hi - left) >= 0 && (hi - left) <= MAX_THRESH) {
        hi = right;
      } else if ((right - lo) > (hi - left)) {
        stackLo[top] = lo;
        stackHi[top] = right;
        ++top;
        lo = left;
      } else {
        stackLo[top] = left;
        stackHi[top] = hi;
        ++top;
        hi = right;
      }
    }
  }

  int32_t  thresh = TMIN(nelem - 1, MAX_THRESH);
  int32_t  tmp = 0;
  for (int32_t run = 1; run <= thresh; ++run) {
    if (blockDoubleKeyCmp(arr, data, run, tmp, desc) < 0) {
      tmp = run;
    }
  }
  if (tmp != 0) {
    int32_t t = arr[tmp];
    arr[tmp] = arr[0];
    arr[0] = t;
  }
  for (int32_t run = 1; run < nelem; ++run) {
    int32_t t = run - 1;
    while (t >= 0 && blockDoubleKeyCmp(arr, data, run, t, desc) < 0) {
      --t;
    }
    ++t;
    if (t != run) {
      int32_t v = arr[run];
      for (int32_t j = run; j > t; --j) {
        arr[j] = arr[j - 1];
      }
      arr[t] = v;
    }
  }
}

static int32_t dataBlockSingleKeyCompar(const void* p1, const void* p2, const void* param) {
  const SSDataBlockSortHelper* pHelper = (const SSDataBlockSortHelper*)param;
  const SColumnInfoData*       pKeyCol = pHelper->pKeyCol;
  int32_t                      left = *(const int32_t*)p1;
  int32_t                      right = *(const int32_t*)p2;

  const char* pData = pKeyCol->pData;
  int32_t     ret = 0;
  switch (pHelper->keyCmpKind) {
    case BLOCK_SORT_CMP_I8:
      ret = BLOCK_SORT_CMP3(*(const int8_t*)(pData + left), *(const int8_t*)(pData + right));
      break;
    case BLOCK_SORT_CMP_U8:
      ret = BLOCK_SORT_CMP3(*(const uint8_t*)(pData + left), *(const uint8_t*)(pData + right));
      break;
    case BLOCK_SORT_CMP_I16:
      ret = BLOCK_SORT_CMP3(*(const int16_t*)(pData + (int64_t)left * 2),
                            *(const int16_t*)(pData + (int64_t)right * 2));
      break;
    case BLOCK_SORT_CMP_U16:
      ret = BLOCK_SORT_CMP3(*(const uint16_t*)(pData + (int64_t)left * 2),
                            *(const uint16_t*)(pData + (int64_t)right * 2));
      break;
    case BLOCK_SORT_CMP_I32:
      ret = BLOCK_SORT_CMP3(*(const int32_t*)(pData + (int64_t)left * 4),
                            *(const int32_t*)(pData + (int64_t)right * 4));
      break;
    case BLOCK_SORT_CMP_U32:
      ret = BLOCK_SORT_CMP3(*(const uint32_t*)(pData + (int64_t)left * 4),
                            *(const uint32_t*)(pData + (int64_t)right * 4));
      break;
    case BLOCK_SORT_CMP_I64:
      ret = BLOCK_SORT_CMP3(*(const int64_t*)(pData + (int64_t)left * 8), *(const int64_t*)(pData + (int64_t)right * 8));
      break;
    case BLOCK_SORT_CMP_U64:
      ret = BLOCK_SORT_CMP3(*(const uint64_t*)(pData + (int64_t)left * 8), *(const uint64_t*)(pData + (int64_t)right * 8));
      break;
    case BLOCK_SORT_CMP_F32:
      ret = compareSingleKeyFloat(*(const float*)(pData + (int64_t)left * 4),
                                  *(const float*)(pData + (int64_t)right * 4));
      break;
    case BLOCK_SORT_CMP_F64:
      ret = compareSingleKeyDouble(*(const double*)(pData + (int64_t)left * 8),
                                   *(const double*)(pData + (int64_t)right * 8));
      break;
    default: {
      // float/double and anything exotic: the library comparator obtained from
      // getKeyComparFunc already encodes the sort direction, so its result must
      // not be flipped again by keyDesc
      const SSortKeyCell* pKey = &pHelper->pKeys[0];
      int32_t             bytes = pKeyCol->info.bytes;
      return pKey->fn(pData + (int64_t)left * bytes, pData + (int64_t)right * bytes);
    }
  }
  return pHelper->keyDesc ? -ret : ret;
}

int32_t dataBlockCompar(const void* p1, const void* p2, const void* param) {
  const SSDataBlockSortHelper* pHelper = (const SSDataBlockSortHelper*)param;
  const SSortKeyCell*          pKeys = pHelper->pKeys;
  int32_t                      left = *(const int32_t*)p1;
  int32_t                      right = *(const int32_t*)p2;

  for (int32_t i = 0; i < pHelper->numOfKeys; ++i) {
    const SColumnInfoData* pColInfoData = pKeys[i].pCol;
    if (pColInfoData == NULL) {
      continue;
    }

    if (pKeys[i].jsonQueryKey) {
      int32_t cmp = compareJsonQueryKeys(blockJsonQueryKey(pColInfoData, left), blockJsonQueryKey(pColInfoData, right),
                                         pKeys[i].nullFirst, pKeys[i].order);
      if (cmp != 0) return cmp;
      continue;
    }
    if (pColInfoData->hasNull) {
      bool leftNull = colDataIsNull(pColInfoData, pHelper->pDataBlock->info.rows, left, NULL);
      bool rightNull = colDataIsNull(pColInfoData, pHelper->pDataBlock->info.rows, right, NULL);
      if (leftNull && rightNull) {
        continue;  // continue to next slot
      }

      if (rightNull) {
        return pKeys[i].nullFirst ? 1 : -1;
      }

      if (leftNull) {
        return pKeys[i].nullFirst ? -1 : 1;
      }
    }

    void* left1 = colDataGetData(pColInfoData, left);
    void* right1 = colDataGetData(pColInfoData, right);
    if (pKeys[i].isJson) {
      if (tTagIsJson(left1) || tTagIsJson(right1)) {
        terrno = TSDB_CODE_QRY_JSON_NOT_SUPPORT_ERROR;
        return 0;
      }
    }

    int ret = pKeys[i].fn(left1, right1);
    if (ret == 0) {
      continue;
    } else {
      return ret;
    }
  }

  return 0;
}

// Build the compact key descriptors for one sort. Keys whose slot is invalid
// get a NULL pCol and are skipped by the comparators, matching the previous
// behavior of resolving pOrder->pColData with a NULL check.
static int32_t blockDataSortBuildKeys(SSDataBlockSortHelper* pHelper) {
  SArray* pInfo = pHelper->orderInfo;
  int32_t numOfKeys = (int32_t)taosArrayGetSize(pInfo);

  int32_t numOfBlockCols = (int32_t)taosArrayGetSize(pHelper->pDataBlock->pDataBlock);

  for (int32_t i = 0; i < numOfKeys; ++i) {
    SBlockOrderInfo* pOrder = TARRAY_GET_ELEM(pInfo, i);
    if (pOrder == NULL || pOrder->slotId < 0 || pOrder->slotId >= numOfBlockCols) {
      continue;
    }

    // Resolve everything into this call's key cell only. Writing pColData or
    // compFn back to pOrder would hand a pointer that the gather step swaps
    // out (and a later call a comparator it never supplied), so the order
    // array stays exactly as the caller built it.
    SColumnInfoData* pColData = taosArrayGet(pHelper->pDataBlock->pDataBlock, pOrder->slotId);
    if (pColData == NULL) {
      continue;
    }
    // The single-key function path also uses this resolved comparator.
    __compar_fn_t fn =
        pOrder->compFn != NULL ? (__compar_fn_t)pOrder->compFn : getKeyComparFunc(pColData->info.type, pOrder->order);

    SSortKeyCell* pCell = &pHelper->pKeys[i];
    pCell->pCol = pColData;
    pCell->fn = fn;
    pCell->nullFirst = pOrder->nullFirst;
    pCell->order = pOrder->order;
    pCell->jsonQueryKey = pOrder->jsonQueryKey && pColData->info.type == TSDB_DATA_TYPE_JSON;
    pCell->isJson = (pColData->info.type == TSDB_DATA_TYPE_JSON);
  }

  return TSDB_CODE_SUCCESS;
}


struct SBlockSortScratch {
  int32_t*   index;
  int32_t    indexCap;  // allocated int32 elements
  // gather column buffers. After each sort the freshly gathered buffers are
  // swapped into the data block and the block's previous buffers stay here for
  // the next round, so a steady-state sort performs no allocation at all.
  int32_t          numOfCols;
  // row capacity of the buffers currently held for each column. After a swap
  // the held buffer is the one the block gave back, so the capacity is only
  // known per column and must be re-checked before the next gather.
  int32_t*         colCaps;
  SColumnInfoData* pCols;
  SSortKeyCell*    pKeys;
  int32_t          keyCap;
  // LSD radix sort workspaces for the single fixed-width key fast path. For
  // 1/2/4-byte keys each entry packs the normalized key in the high 32 bits and
  // the row index in the low 32 bits; for 8-byte keys radixA/B hold the full
  // key and radixIdxIn/Out hold the permutation.
  uint64_t* radixA;
  uint64_t* radixB;
  int32_t   radixCap;
  // 8-byte keys cannot pack key and index into one word: keep the keys in
  // radixA/B and the permutation in these two index arrays.
  int32_t* radixIdxIn;
  int32_t* radixIdxOut;
  int32_t  radixIdxCap;
};

static void blockDataSortScratchResetCols(SBlockSortScratch* pScratch) {
  if (pScratch->pCols != NULL) {
    for (int32_t i = 0; i < pScratch->numOfCols; ++i) {
      colDataDestroy(&pScratch->pCols[i]);
    }
    taosMemoryFreeClear(pScratch->pCols);
    pScratch->numOfCols = 0;
  }
  taosMemoryFreeClear(pScratch->colCaps);
}

// Release everything the scratch owns but keep the scratch struct itself. Used
// for the stack-allocated scratch of the self-contained blockDataSort call.
static void blockDataSortScratchDestroyContents(SBlockSortScratch* pScratch) {
  if (pScratch == NULL) {
    return;
  }
  taosMemoryFreeClear(pScratch->index);
  pScratch->indexCap = 0;
  blockDataSortScratchResetCols(pScratch);
  taosMemoryFreeClear(pScratch->pKeys);
  pScratch->keyCap = 0;
  taosMemoryFreeClear(pScratch->radixA);
  taosMemoryFreeClear(pScratch->radixB);
  pScratch->radixCap = 0;
  taosMemoryFreeClear(pScratch->radixIdxIn);
  taosMemoryFreeClear(pScratch->radixIdxOut);
  pScratch->radixIdxCap = 0;
}

static void blockDataSortScratchDestroy(SBlockSortScratch* pScratch) {
  if (pScratch == NULL) {
    return;
  }
  blockDataSortScratchDestroyContents(pScratch);
  taosMemoryFreeClear(pScratch);
}

void blockDataSortFreeScratch(SBlockSortScratch** ppScratch) {
  if (ppScratch == NULL || *ppScratch == NULL) {
    return;
  }
  blockDataSortScratchDestroy(*ppScratch);
  *ppScratch = NULL;
}

static int32_t blockDataSortScratchBuildCols(SBlockSortScratch* pScratch, const SSDataBlock* pDataBlock, int32_t cap) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  size_t  numOfCols = taosArrayGetSize(pDataBlock->pDataBlock);

  // Declared and NULLed before the first jump to _end: the cleanup exit frees
  // both pointers, so an allocation failure above must not observe an
  // uninitialized stack value here.
  int32_t* colCaps = NULL;

  SColumnInfoData* pCols = taosMemoryCalloc(numOfCols, sizeof(SColumnInfoData));
  QUERY_CHECK_NULL(pCols, code, lino, _end, terrno);

  for (size_t i = 0; i < numOfCols; ++i) {
    SColumnInfoData* pSrc = taosArrayGet(pDataBlock->pDataBlock, i);
    if (pSrc == NULL) {
      // Deterministic code: terrno can legitimately be 0 here, and returning
      // success would leave the caller with an unsorted block.
      code = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
      goto _end;
    }

    pCols[i].info = pSrc->info;
    if (IS_VAR_DATA_TYPE(pCols[i].info.type)) {
      pCols[i].varmeta.offset = taosMemoryCalloc(cap, sizeof(int32_t));
      if (pCols[i].varmeta.offset == NULL) {
        code = terrno;
        goto _end;
      }
      pCols[i].pData = NULL;  // grown lazily to the block's varmeta.length
      pCols[i].varmeta.length = 0;
      pCols[i].varmeta.allocLen = 0;
    } else {
      pCols[i].nullbitmap = taosMemoryCalloc(1, BitmapLen(cap));
      if (pCols[i].info.bytes > 0) {
        pCols[i].pData = taosMemoryCalloc(cap, pCols[i].info.bytes);
      }
      if (pCols[i].nullbitmap == NULL || (pCols[i].info.bytes > 0 && pCols[i].pData == NULL)) {
        code = terrno;
        goto _end;
      }
    }
  }

  colCaps = taosMemoryCalloc(numOfCols, sizeof(int32_t));
  if (colCaps == NULL) {
    code = terrno;
    goto _end;
  }
  for (size_t i = 0; i < numOfCols; ++i) {
    colCaps[i] = cap;
  }

  pScratch->pCols = pCols;
  pScratch->numOfCols = (int32_t)numOfCols;
  pScratch->colCaps = colCaps;

  return TSDB_CODE_SUCCESS;

_end:
  if (pCols != NULL) {
    for (size_t j = 0; j < numOfCols; ++j) {
      colDataDestroy(&pCols[j]);
    }
    taosMemoryFree(pCols);
  }
  taosMemoryFree(colCaps);
  uError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  return code;
}

// Grow/rebuild the scratch so it can gather `rows` rows of pDataBlock. The
// schema fingerprint is (numOfCols, per-column type/bytes/scale): any mismatch
// after a plan change drops the buffers and rebuilds them. scale is part of the
// fingerprint because the scratch columns keep the block's SColumnInfo and a
// DECIMAL key with a different scale must not reuse buffers described by the
// previous scale.
static int32_t blockDataSortScratchMatch(SBlockSortScratch* pScratch, const SSDataBlock* pDataBlock, int32_t cap) {
  size_t numOfCols = taosArrayGetSize(pDataBlock->pDataBlock);

  if (pScratch->numOfCols == (int32_t)numOfCols && pScratch->colCaps != NULL) {
    bool schemaSame = true;
    for (size_t i = 0; i < numOfCols; ++i) {
      SColumnInfoData* pSrc = taosArrayGet(pDataBlock->pDataBlock, i);
      if (pSrc == NULL || pSrc->info.type != pScratch->pCols[i].info.type ||
          pSrc->info.bytes != pScratch->pCols[i].info.bytes ||
          pSrc->info.scale != pScratch->pCols[i].info.scale || pScratch->colCaps[i] < cap) {
        schemaSame = false;
        break;
      }
    }
    if (schemaSame) {
      return TSDB_CODE_SUCCESS;
    }
  }

  blockDataSortScratchResetCols(pScratch);
  return blockDataSortScratchBuildCols(pScratch, pDataBlock, cap);
}

static void blockDataSortTypedGather(SColumnInfoData* pDst, const SColumnInfoData* pSrc, const int32_t* index,
                                     int32_t rows) {
  char*       d = pDst->pData;
  const char* s = pSrc->pData;

  switch (pDst->info.bytes) {
    case 1:
      for (int32_t j = 0; j < rows; ++j) ((uint8_t*)d)[j] = ((const uint8_t*)s)[index[j]];
      break;
    case 2:
      for (int32_t j = 0; j < rows; ++j) ((uint16_t*)d)[j] = ((const uint16_t*)s)[index[j]];
      break;
    case 4:
      for (int32_t j = 0; j < rows; ++j) ((uint32_t*)d)[j] = ((const uint32_t*)s)[index[j]];
      break;
    case 8:
      for (int32_t j = 0; j < rows; ++j) ((uint64_t*)d)[j] = ((const uint64_t*)s)[index[j]];
      break;
    case 16:
      for (int32_t j = 0; j < rows; ++j) memcpy(d + (size_t)j * 16, s + (size_t)index[j] * 16, 16);
      break;
    default:
      for (int32_t j = 0; j < rows; ++j) {
        memcpy(d + (size_t)j * pDst->info.bytes, s + (size_t)index[j] * pDst->info.bytes, pDst->info.bytes);
      }
      break;
  }
}

// Gather rows in `index` order into the scratch columns, then swap each
// scratch buffer with the block's own, leaving the gathered data owned by the
// block and the previous (same-capacity) buffers in the scratch for reuse.
// Every column is gathered before the first buffer is swapped: a failure in
// the middle (e.g. a payload realloc) then leaves the block completely
// untouched instead of half gathered and half in its original row order.
static int32_t blockDataGatherAndSwap(SBlockSortScratch* pScratch, SSDataBlock* pDataBlock, const int32_t* index) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  int32_t rows = pDataBlock->info.rows;
  int32_t swappedCap = (int32_t)pDataBlock->info.capacity;

  // The index is the permutation the sort just produced, but it can also be a
  // stale buffer (reused scratch, rows changed by the caller). Both gathers
  // below address the source payload through it, so validate it once here
  // instead of letting a bad entry read outside the block.
  if (index == NULL) {
    lino = __LINE__;
    code = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
    goto _end;
  }
  for (int32_t j = 0; j < rows; ++j) {
    if (index[j] < 0 || index[j] >= rows) {
      lino = __LINE__;
      code = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
      goto _end;
    }
  }

  // Pass 1: gather into the scratch columns only.
  for (int32_t i = 0; i < pScratch->numOfCols; ++i) {
    SColumnInfoData*       pDst = &pScratch->pCols[i];
    const SColumnInfoData* pSrc = taosArrayGet(pDataBlock->pDataBlock, i);
    QUERY_CHECK_NULL(pSrc, code, lino, _end, TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR);

    // NULL bits written by the gather below, carried to pass 2 on the scratch
    // column so the block column's hasNull flag describes the bitmap it
    // receives. hasNull is unused on a scratch column while gathering.
    pDst->hasNull = false;

    if (IS_VAR_DATA_TYPE(pSrc->info.type)) {
      // The gather writes the offset array the scratch holds. A swap can hand
      // back a NULL array when the block slot never allocated offsets; that
      // slot is recorded with capacity 0 below, so the match above rebuilds it
      // before it reaches here. Keep the dereference guarded anyway.
      QUERY_CHECK_NULL(pDst->varmeta.offset, code, lino, _end, TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR);
      if (pSrc->pData == NULL) {
        // Unmaterialized slots still need per-row NULL metadata for spilling.
        // Only the first `rows` offsets are handed to the block (the block
        // reports info.rows rows); the rest stays stale until the next fill.
        memset(pDst->varmeta.offset, -1, (size_t)rows * sizeof(int32_t));
        pDst->varmeta.length = 0;
        continue;
      }
      // A materialized var column addresses rows through the offset array; the
      // pData != NULL / offset == NULL combination has no valid row metadata.
      QUERY_CHECK_NULL(pSrc->varmeta.offset, code, lino, _end, TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR);
      if ((int32_t)pSrc->varmeta.length > 0) {
        if (pDst->varmeta.allocLen < pSrc->varmeta.length) {
          char* tmp = taosMemoryRealloc(pDst->pData, pSrc->varmeta.length);
          QUERY_CHECK_NULL(tmp, code, lino, _end, terrno);
          pDst->pData = tmp;
          pDst->varmeta.allocLen = pSrc->varmeta.length;
        }
        memcpy(pDst->pData, pSrc->pData, pSrc->varmeta.length);
      }
      pDst->varmeta.length = pSrc->varmeta.length;
      for (int32_t j = 0; j < rows; ++j) {
        pDst->varmeta.offset[j] = pSrc->varmeta.offset[index[j]];
      }
    } else {
      if (pSrc->pData == NULL) {
        // Unmaterialized slot: the block keeps pData == NULL, nothing to gather.
        continue;
      }

      // a fresh buffer is zeroed; a reused one may still carry the previous
      // round's null bits beyond the last partial byte. Only the first `rows`
      // bits are observable (info.rows == rows); blockDataEmpty clears the rest
      // of the buffer before the next fill.
      memset(pDst->nullbitmap, 0, BitmapLen(rows));

      if (!pSrc->hasNull) {
        blockDataSortTypedGather(pDst, pSrc, index, rows);
      } else {
        for (int32_t j = 0; j < rows; ++j) {
          if (colDataIsNull_f(pSrc, index[j])) {
            colDataSetNull_f_s(pDst, j);
            pDst->hasNull = true;
            continue;
          }
          memcpy(pDst->pData + (size_t)j * pDst->info.bytes, pSrc->pData + (size_t)index[j] * pDst->info.bytes,
                 pDst->info.bytes);
        }
      }
    }
  }

  // Pass 2: hand the gathered buffers to the block, keep the block's old ones.
  // Payload and metadata travel as a pair so that every varmeta.allocLen keeps
  // describing the payload buffer it was allocated for, on both sides.
  for (int32_t i = 0; i < pScratch->numOfCols; ++i) {
    SColumnInfoData* pDst = &pScratch->pCols[i];
    SColumnInfoData* pBlkCol = taosArrayGet(pDataBlock->pDataBlock, i);
    QUERY_CHECK_NULL(pBlkCol, code, lino, _end, TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR);

    if (IS_VAR_DATA_TYPE(pBlkCol->info.type)) {
      if (pBlkCol->pData == NULL) {
        // Unmaterialized slot: swap in the fresh offset array; the payload
        // stays NULL and the block's previous offset array moves to the scratch.
        int32_t* pTmpOff = pBlkCol->varmeta.offset;
        pBlkCol->varmeta.offset = pDst->varmeta.offset;
        pDst->varmeta.offset = pTmpOff;
        pBlkCol->varmeta.length = 0;
        pBlkCol->varmeta.allocLen = 0;
        // A slot that never allocated its offset array gives the scratch NULL.
        // It holds no rows, so record capacity 0: the next sort then rebuilds
        // this column instead of writing through the NULL pointer.
        pScratch->colCaps[i] = (pTmpOff != NULL) ? swappedCap : 0;
        continue;
      }
    } else if (pBlkCol->pData == NULL) {
      continue;  // unmaterialized fixed-width slot: nothing was gathered
    }

    char* tmpData = pBlkCol->pData;
    pBlkCol->pData = pDst->pData;
    pDst->pData = tmpData;

    if (IS_VAR_DATA_TYPE(pBlkCol->info.type)) {
      SVarColAttr tmpMeta = pBlkCol->varmeta;
      pBlkCol->varmeta = pDst->varmeta;
      pDst->varmeta = tmpMeta;
      // The scratch buffer now holds no live rows; keeping its length would
      // let a later zero-copy decision read past the rows it actually owns.
      pDst->varmeta.length = 0;
      if (pDst->pData == NULL) {
        pDst->varmeta.allocLen = 0;
      }
    } else {
      char* tmpBm = pBlkCol->nullbitmap;
      pBlkCol->nullbitmap = pDst->nullbitmap;
      pDst->nullbitmap = tmpBm;
      // The gathered bitmap is the truth for this column now; the flag must
      // follow it instead of carrying the previous fill's value.
      pBlkCol->hasNull = pDst->hasNull;
    }

    // the buffers now held by the scratch are the block's previous ones; the
    // block guarantees at least info.capacity rows for them
    pScratch->colCaps[i] = swappedCap;
  }

_end:
  if (code != TSDB_CODE_SUCCESS) {
    uError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

// LSD radix sort for one fixed-width integer key (1/2/4/8 bytes, no NULLs).
// 1/2/4-byte keys pack the key and row index into one word; 8-byte keys keep
// the full key in radixA/B and the permutation in radixIdxIn/Out.
// The kind switch below must stay in sync with the caller's fast-path kinds: a
// new kind that reaches the default simply falls back to the comparison sort,
// so adding a type here without a matching comparator is safe but silently
// slower.
// Compared with taosqsort_r this removes the O(n log n) comparisons and turns
// every pass into sequential reads/writes over the compact (key,index) pairs.
// Returns false when the sort is not applicable or the workspace cannot grow,
// so the caller can fall back to the comparison sort.
static bool blockDataRadixSortIndex(SBlockSortScratch* pScratch, const SColumnInfoData* pCol, int32_t kind,
                                    bool desc, int32_t rows) {
  // The packed key/index word and the int32 index array both assume
  // 0 < rows <= INT32_MAX; anything outside falls back to the comparison sort.
  if (rows <= 0 || rows > INT32_MAX) {
    return false;
  }

  int32_t keyBytes = 4;
  bool    isSigned = false;
  switch (kind) {
    case BLOCK_SORT_CMP_I8:  keyBytes = 1; isSigned = true;  break;
    case BLOCK_SORT_CMP_I16: keyBytes = 2; isSigned = true;  break;
    case BLOCK_SORT_CMP_I32: keyBytes = 4; isSigned = true;  break;
    case BLOCK_SORT_CMP_U8:  keyBytes = 1; isSigned = false; break;
    case BLOCK_SORT_CMP_U16: keyBytes = 2; isSigned = false; break;
    case BLOCK_SORT_CMP_U32: keyBytes = 4; isSigned = false; break;
    case BLOCK_SORT_CMP_I64: keyBytes = 8; isSigned = true;  break;
    case BLOCK_SORT_CMP_U64: keyBytes = 8; isSigned = false; break;
    default:
      return false;
  }

  if (pScratch->radixCap < rows) {
    // Grow both buffers first and commit only when both succeeded: a partial
    // failure leaves the scratch exactly as it was, so no recorded capacity
    // ever describes a buffer that was not actually resized.
    uint64_t* newA = taosMemoryRealloc(pScratch->radixA, (size_t)rows * sizeof(uint64_t));
    if (newA == NULL) {
      uWarn("%s:%d radix key buffer A unavailable, falling back to the comparison sort", __func__, __LINE__);
      return false;
    }
    uint64_t* newB = taosMemoryRealloc(pScratch->radixB, (size_t)rows * sizeof(uint64_t));
    if (newB == NULL) {
      // newA is already a valid (possibly moved) pointer; hand it back so the
      // scratch never keeps a freed address, then leave the capacity untouched.
      pScratch->radixA = newA;
      uWarn("%s:%d radix key buffer B unavailable, falling back to the comparison sort", __func__, __LINE__);
      return false;
    }
    pScratch->radixA = newA;
    pScratch->radixB = newB;
    pScratch->radixCap = rows;
  }

  const char* data = pCol->pData;

  if (keyBytes == 8) {
    // Index-based LSD sort: keys and the permutation both travel through a
    // pair of buffers so every pass stays a sequential histogram + scatter.
    if (pScratch->radixIdxCap < rows) {
      int32_t* newIn = taosMemoryRealloc(pScratch->radixIdxIn, (size_t)rows * sizeof(int32_t));
      if (newIn == NULL) {
        uWarn("%s:%d radix index buffer In unavailable, falling back to the comparison sort", __func__, __LINE__);
        return false;
      }
      int32_t* newOut = taosMemoryRealloc(pScratch->radixIdxOut, (size_t)rows * sizeof(int32_t));
      if (newOut == NULL) {
        pScratch->radixIdxIn = newIn;
        uWarn("%s:%d radix index buffer Out unavailable, falling back to the comparison sort", __func__, __LINE__);
        return false;
      }
      pScratch->radixIdxIn = newIn;
      pScratch->radixIdxOut = newOut;
      pScratch->radixIdxCap = rows;
    }

    // Descending order is produced by complementing the normalized key, not by
    // reversing the permutation: every LSD pass is stable, so equal keys keep
    // their input order in both directions.
    uint64_t  flip64 = isSigned ? 0x8000000000000000ULL : 0ULL;
    if (desc) flip64 ^= 0xFFFFFFFFFFFFFFFFULL;
    uint64_t* ka = pScratch->radixA;
    uint64_t* kb = pScratch->radixB;
    int32_t*  ia = pScratch->radixIdxIn;
    int32_t*  ib = pScratch->radixIdxOut;
    for (int32_t i = 0; i < rows; ++i) {
      uint64_t k = 0;
      memcpy(&k, data + (size_t)i * 8, sizeof(k));
      ka[i] = k ^ flip64;
      ia[i] = i;
    }

    for (int32_t pass = 0; pass < 8; ++pass) {
      size_t  count[256] = {0};
      int32_t shift = pass * 8;
      for (int32_t i = 0; i < rows; ++i) {
        count[(ka[i] >> shift) & 0xFFu]++;
      }
      size_t sum = 0;
      for (int32_t k = 0; k < 256; ++k) {
        size_t c = count[k];
        count[k] = sum;
        sum += c;
      }
      for (int32_t i = 0; i < rows; ++i) {
        size_t slot = count[(ka[i] >> shift) & 0xFFu]++;
        kb[slot] = ka[i];
        ib[slot] = ia[i];
      }
      uint64_t* tk = ka;
      ka = kb;
      kb = tk;
      int32_t* ti = ia;
      ia = ib;
      ib = ti;
    }

    // Eight passes (even) leave the result in radixIdxIn, which is `ia`. The
    // permutation is already in final order for both directions.
    for (int32_t i = 0; i < rows; ++i) {
      pScratch->index[i] = ia[i];
    }
    return true;
  }

  // Reached only for 1/2/4-byte keys: the packed word carries the whole key in
  // its high 32 bits, so the passes below stay below a 64-bit shift.
  uint64_t* a = pScratch->radixA;
  uint64_t* b = pScratch->radixB;
  uint32_t    signFlip = (keyBytes == 4) ? 0x80000000u : ((keyBytes == 2) ? 0x8000u : 0x80u);
  // Same key-complement trick as the 8-byte path: the packed row index in the
  // low 32 bits is never part of a radix pass, so equal keys keep input order.
  uint32_t    descFlip = desc ? 0xFFFFFFFFu : 0u;

  for (int32_t i = 0; i < rows; ++i) {
    // memcpy keeps the load alignment-safe and compiles to a single move.
    uint32_t key;
    if (keyBytes == 1) {
      key = (uint32_t)(uint8_t)data[i];
    } else if (keyBytes == 2) {
      uint16_t v16 = 0;
      memcpy(&v16, data + (size_t)i * 2, sizeof(v16));
      key = v16;
    } else {
      uint32_t v32 = 0;
      memcpy(&v32, data + (size_t)i * 4, sizeof(v32));
      key = v32;
    }
    if (isSigned) {
      key ^= signFlip;  // map signed order onto unsigned order
    }
    key ^= descFlip;  // complement so the stable ascending passes yield descending
    a[i] = ((uint64_t)key << 32) | (uint32_t)i;
  }

  for (int32_t pass = 0; pass < keyBytes; ++pass) {
    size_t  count[256] = {0};
    int32_t shift = 32 + pass * 8;
    for (int32_t i = 0; i < rows; ++i) {
      count[(a[i] >> shift) & 0xFFu]++;
    }
    size_t sum = 0;
    for (int32_t k = 0; k < 256; ++k) {
      size_t c = count[k];
      count[k] = sum;
      sum += c;
    }
    for (int32_t i = 0; i < rows; ++i) {
      uint64_t v = a[i];
      b[count[(v >> shift) & 0xFFu]++] = v;
    }
    uint64_t* tmp = a;
    a = b;
    b = tmp;
  }

  for (int32_t i = 0; i < rows; ++i) {
    pScratch->index[i] = (int32_t)(a[i] & 0xFFFFFFFFu);
  }
  return true;
}

// Decoded and merged blocks often carry a conservative `hasNull` flag even
// when no row is actually NULL. Before giving up the typed comparator and the
// radix path (which together cover the whole sort), check the real rows: one
// sticky flag would otherwise send a third of a large sort back to the
// comparison fallback.
// Answers "does any of the first `rows` rows actually hold NULL" and keeps the
// column's hasNull flag in step with the answer: when the scan proves the
// column clean, the flag is cleared so that every later consumer (comparators,
// gather, spilling) reaches the same conclusion instead of trusting a sticky
// "may contain NULL" bit. The flag is a conservative cache, so clearing it is
// always safe; setting it back happens in the code that writes a NULL bit.
// NOTE: despite the query-shaped name this function MUTATES the column it is
// given (it may clear hasNull). Callers pass a column owned by the block they
// are about to sort, so the cleared flag describes that same block from then
// on; never call it on a column another operator is still decoding.
static bool blockDataColumnProbeAndClearNull(SColumnInfoData* pCol, int32_t rows) {
  if (pCol->pData == NULL) {
    return true;  // unmaterialized slot: every row is NULL
  }
  if (!pCol->hasNull) {
    return false;
  }

  if (IS_VAR_DATA_TYPE(pCol->info.type)) {
    if (pCol->varmeta.offset == NULL) {
      return true;
    }
    for (int32_t i = 0; i < rows; ++i) {
      int32_t off = pCol->varmeta.offset[i];
      if (off == -1) {
        return true;
      }
      // An offset outside the payload means the block cannot be validated:
      // stay conservative and keep the flag, so no caller acts on a NULL-free
      // verdict for a block whose var data does not line up.
      if (off < 0 || (uint32_t)off > pCol->varmeta.length) {
        return true;
      }
    }
    pCol->hasNull = false;
    return false;
  }

  const unsigned char* pBm = (const unsigned char*)pCol->nullbitmap;
  if (pBm == NULL) {
    // hasNull without a bitmap cannot be verified (setting a NULL always
    // allocates one, so this is a defensive branch): stay conservative and let
    // the caller use the generic path instead of trusting the raw payload.
    return true;
  }
  int32_t fullBytes = rows >> 3;
  for (int32_t i = 0; i < fullBytes; ++i) {
    if (pBm[i] != 0) {
      return true;
    }
  }
  int32_t rem = rows & 7;
  if (rem != 0) {
    unsigned char mask = (unsigned char)(0xFFu << (8 - rem));
    if ((pBm[fullBytes] & mask) != 0) {
      return true;
    }
  }
  pCol->hasNull = false;
  return false;
}

int32_t blockDataSortEx(SSDataBlock* pDataBlock, SArray* pOrderInfo, SBlockSortScratch** ppScratch) {
  // Public entry point, so validate before touching any member: a NULL block or
  // order array would otherwise be dereferenced by the row/shape reads below,
  // and a block without a column array would crash in the scratch match.
  if (pDataBlock == NULL || pOrderInfo == NULL || pDataBlock->pDataBlock == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  if (pDataBlock->info.rows <= 1) {
    return TSDB_CODE_SUCCESS;
  }

  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  uint32_t rows = pDataBlock->info.rows;

  bool sortColumnHasNull = false;
  bool varTypeSort = false;
  int32_t numOfOrderCols = (int32_t)taosArrayGetSize(pOrderInfo);
  int32_t numOfBlockCols = (int32_t)taosArrayGetSize(pDataBlock->pDataBlock);

  for (int32_t i = 0; i < numOfOrderCols; ++i) {
    SBlockOrderInfo* pInfo = taosArrayGet(pOrderInfo, i);
    if (pInfo == NULL || pInfo->slotId < 0 || pInfo->slotId >= numOfBlockCols) {
      continue;
    }
    SColumnInfoData* pColInfoData = taosArrayGet(pDataBlock->pDataBlock, pInfo->slotId);
    if (pColInfoData == NULL) {
      continue;
    }

    if (IS_VAR_DATA_TYPE(pColInfoData->info.type)) {
      varTypeSort = true;
    }

    // Verify a sticky hasNull once per key column and clear it when the rows
    // prove clean. dataBlockCompar() and the gather both consult the flag per
    // row, so leaving a conservative flag in place would keep paying a NULL
    // check per row for the whole sort, including the multi-key sorts where
    // the typed/radix paths below never apply. sortColumnHasNull only gates
    // those single-key paths; the probe still runs for every key so the flag
    // and the payload it describes agree before either path reads it.
    if (pColInfoData->hasNull && blockDataColumnProbeAndClearNull(pColInfoData, (int32_t)rows)) {
      sortColumnHasNull = true;
    }
  }

  // single-column blocks with one fixed-length non-NULL key sort in place
  if (numOfOrderCols == 1 && (!sortColumnHasNull) && (!varTypeSort) && numOfBlockCols == 1) {
    SColumnInfoData* pColInfoData = taosArrayGet(pDataBlock->pDataBlock, 0);
    SBlockOrderInfo* pOrder = taosArrayGet(pOrderInfo, 0);
    if (pColInfoData == NULL || pOrder == NULL) {
      // Deterministic code: terrno can legitimately be 0 here, and returning
      // success would leave the caller with an unsorted block.
      return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
    }
    if (pColInfoData->pData == NULL) {
      // An unmaterialized column has no payload to reorder; every row reads as
      // NULL, so the block is already in order. Never hand a NULL array to the
      // sort.
      return TSDB_CODE_SUCCESS;
    }

    int64_t p0 = taosGetTimestampUs();

    // Resolve locally: writing the comparator back into the caller's order
    // info would look like a caller supplied comparator to a later sort and
    // silently disable the specialized single-key path.
    __compar_fn_t fn =
        pOrder->compFn ? (__compar_fn_t)pOrder->compFn : getKeyComparFunc(pColInfoData->info.type, pOrder->order);
    taosSort(pColInfoData->pData, pDataBlock->info.rows, pColInfoData->info.bytes, fn);

    uDebug("blockDataSort easy cost:%" PRId64 ", rows:%" PRId64 "\n", taosGetTimestampUs() - p0,
           (int64_t)pDataBlock->info.rows);

    return TSDB_CODE_SUCCESS;
  }

  SBlockSortScratch  stackScratch = {0};
  SBlockSortScratch* pScratch = NULL;
  // ownsScratch == true means the struct lives on this stack frame and only its
  // contents may be released on the way out; the struct itself must survive.
  bool ownsScratch = true;
  if (ppScratch == NULL) {
    pScratch = &stackScratch;
  } else {
    if (*ppScratch == NULL) {
      *ppScratch = taosMemoryCalloc(1, sizeof(SBlockSortScratch));
      // Route through _end so the failure is logged with a line number, and
      // never hand back a success code when terrno happens to be 0: the caller
      // would then reuse a NULL scratch and leave the block unsorted.
      QUERY_CHECK_NULL(*ppScratch, code, lino, _end, terrno != 0 ? terrno : TSDB_CODE_OUT_OF_MEMORY);
    }
    pScratch = *ppScratch;
    ownsScratch = false;
  }

  int32_t cap = TMAX((int32_t)pDataBlock->info.capacity, (int32_t)rows);
  code = blockDataSortScratchMatch(pScratch, pDataBlock, cap);
  QUERY_CHECK_CODE(code, lino, _end);

  if (pScratch->indexCap < (int32_t)rows) {
    int32_t* tmp = taosMemoryRealloc(pScratch->index, (size_t)rows * sizeof(int32_t));
    QUERY_CHECK_NULL(tmp, code, lino, _end, terrno);
    pScratch->index = tmp;
    pScratch->indexCap = (int32_t)rows;
  }
  for (int32_t i = 0; i < (int32_t)rows; ++i) {
    pScratch->index[i] = i;
  }

  if (pScratch->keyCap < numOfOrderCols) {
    SSortKeyCell* tmp = taosMemoryRealloc(pScratch->pKeys, (size_t)TMAX(numOfOrderCols, 1) * sizeof(SSortKeyCell));
    QUERY_CHECK_NULL(tmp, code, lino, _end, terrno);
    pScratch->pKeys = tmp;
    // record the allocated element count, which is what the capacity check
    // above compares against
    pScratch->keyCap = TMAX(numOfOrderCols, 1);
  }
  if (numOfOrderCols > 0) {
    memset(pScratch->pKeys, 0, (size_t)numOfOrderCols * sizeof(SSortKeyCell));
  }

  SSDataBlockSortHelper helper = {.pDataBlock = pDataBlock, .orderInfo = pOrderInfo};
  helper.numOfKeys = numOfOrderCols;
  helper.pKeys = pScratch->pKeys;

  __ext_compar_fn_t comparFn = dataBlockCompar;
  if (numOfOrderCols == 1 && (!sortColumnHasNull) && (!varTypeSort)) {
    SBlockOrderInfo* pOrder = taosArrayGet(pOrderInfo, 0);
    if (pOrder != NULL && pOrder->slotId >= 0 && pOrder->slotId < numOfBlockCols) {
      SColumnInfoData* pKeyCol = taosArrayGet(pDataBlock->pDataBlock, pOrder->slotId);
      // Typed and radix paths bypass the comparator. Only the floating-point
      // function path can accept a caller-supplied order here.
      if (pKeyCol != NULL && pKeyCol->pData != NULL && (pOrder->compFn == NULL || IS_FLOAT_TYPE(pKeyCol->info.type))) {
        bool fastEligible = true;
        switch (pKeyCol->info.type) {
          case TSDB_DATA_TYPE_TINYINT:
          case TSDB_DATA_TYPE_BOOL:
            helper.keyCmpKind = BLOCK_SORT_CMP_I8;
            break;
          case TSDB_DATA_TYPE_UTINYINT:
            helper.keyCmpKind = BLOCK_SORT_CMP_U8;
            break;
          case TSDB_DATA_TYPE_SMALLINT:
            helper.keyCmpKind = BLOCK_SORT_CMP_I16;
            break;
          case TSDB_DATA_TYPE_USMALLINT:
            helper.keyCmpKind = BLOCK_SORT_CMP_U16;
            break;
          case TSDB_DATA_TYPE_INT:
            helper.keyCmpKind = BLOCK_SORT_CMP_I32;
            break;
          case TSDB_DATA_TYPE_UINT:
            helper.keyCmpKind = BLOCK_SORT_CMP_U32;
            break;
          case TSDB_DATA_TYPE_BIGINT:
          case TSDB_DATA_TYPE_TIMESTAMP:
            helper.keyCmpKind = BLOCK_SORT_CMP_I64;
            break;
          case TSDB_DATA_TYPE_UBIGINT:
            helper.keyCmpKind = BLOCK_SORT_CMP_U64;
            break;
          case TSDB_DATA_TYPE_FLOAT:
            helper.keyCmpKind = pOrder->compFn == NULL ? BLOCK_SORT_CMP_F32 : BLOCK_SORT_CMP_FN;
            break;
          case TSDB_DATA_TYPE_DOUBLE:
            helper.keyCmpKind = pOrder->compFn == NULL ? BLOCK_SORT_CMP_F64 : BLOCK_SORT_CMP_FN;
            break;
          default:
            fastEligible = false;
            break;
        }
        if (fastEligible) {
          helper.pKeyCol = pKeyCol;
          helper.keyDesc = (pOrder->order == TSDB_ORDER_DESC);
          comparFn = dataBlockSingleKeyCompar;
        }
      }
    }
  }

  code = blockDataSortBuildKeys(&helper);
  QUERY_CHECK_CODE(code, lino, _end);

  int64_t p0 = taosGetTimestampUs();

  bool indexReady = false;
  // The radix path reads raw payload and has no NULL slot handling: require the
  // same "single key without NULLs" precondition the specialized comparator
  // was selected under, so the invariant is local and cannot drift.
  if (comparFn == dataBlockSingleKeyCompar && !sortColumnHasNull && rows >= 2048) {
    indexReady = blockDataRadixSortIndex(pScratch, helper.pKeyCol, helper.keyCmpKind, helper.keyDesc, (int32_t)rows);
  }

  terrno = 0;
  if (!indexReady) {
    if (comparFn == dataBlockSingleKeyCompar && helper.keyCmpKind == BLOCK_SORT_CMP_F64) {
      blockSortIndexByDouble(pScratch->index, (const double*)helper.pKeyCol->pData, (int32_t)rows, helper.keyDesc);
    } else {
      taosqsort_r(pScratch->index, rows, sizeof(int32_t), &helper, comparFn);
    }
  }
  if (terrno) {
    code = terrno;
    goto _end;
  }

  int64_t p1 = taosGetTimestampUs();

  code = blockDataGatherAndSwap(pScratch, pDataBlock, pScratch->index);
  QUERY_CHECK_CODE(code, lino, _end);

  uDebug("blockDataSort complex sort:%" PRId64 ", gather:%" PRId64 ", rows:%d\n", p1 - p0,
         taosGetTimestampUs() - p1, rows);

_end:
  if (ownsScratch) {
    blockDataSortScratchDestroyContents(pScratch);
  }
  if (code != TSDB_CODE_SUCCESS) {
    uError("blockDataSortEx failed at line %d since %s", lino, tstrerror(code));
  }
  return code;
}

int32_t blockDataSort(SSDataBlock* pDataBlock, SArray* pOrderInfo) {
  return blockDataSortEx(pDataBlock, pOrderInfo, NULL);
}

SConstTagColumn* blockDataGetConstTagColumn(const SSDataBlock* pBlock, int32_t slotId) {
  if (pBlock == NULL || pBlock->pConstTagCols == NULL) {
    return NULL;
  }
  for (int32_t i = 0; i < taosArrayGetSize(pBlock->pConstTagCols); ++i) {
    SConstTagColumn* pCol = taosArrayGet(pBlock->pConstTagCols, i);
    if (pCol->slotId == slotId) {
      return pCol;
    }
  }
  return NULL;
}

static void freeConstTagColumns(SSDataBlock* pBlock) {
  if (pBlock->pConstTagCols == NULL) return;
  for (int32_t i = 0; i < taosArrayGetSize(pBlock->pConstTagCols); ++i) {
    SConstTagColumn* pCol = taosArrayGet(pBlock->pConstTagCols, i);
    colDataDestroy(&pCol->column);
  }
  taosArrayDestroy(pBlock->pConstTagCols);
  pBlock->pConstTagCols = NULL;
}

static void resetConstTagColumns(SSDataBlock* pBlock) {
  if (pBlock->pConstTagCols == NULL) return;
  for (int32_t i = 0; i < taosArrayGetSize(pBlock->pConstTagCols); ++i) {
    SConstTagColumn* pCol = taosArrayGet(pBlock->pConstTagCols, i);
    pCol->uid = 0;
    colInfoDataCleanup(&pCol->column, 1);
  }
}

void blockDataCleanup(SSDataBlock* pDataBlock) {
  if(pDataBlock == NULL) {
    return;
  }
  blockDataEmpty(pDataBlock);
  SDataBlockInfo* pInfo = &pDataBlock->info;
  pInfo->id.uid = 0;
  pInfo->id.groupId = 0;
  pInfo->scanPhase = SCAN_PHASE_MAIN;
}

void blockDataEmpty(SSDataBlock* pDataBlock) {
  if (pDataBlock == NULL) {
    return;
  }
  resetConstTagColumns(pDataBlock);
  if (pDataBlock->pBlockAgg != pDataBlock->pBlockAggBuf) {
    taosMemoryFreeClear(pDataBlock->pBlockAgg);
  }
  pDataBlock->pBlockAgg = NULL;
  SDataBlockInfo* pInfo = &pDataBlock->info;
  pInfo->lastScanCandidate = false;
  if (pInfo->capacity == 0) {
    return;
  }

  // SMA materializes one logical row while retaining the reader block
  // capacity. Do not clear the unused raw-block bitmap/offset range.
  bool isOneRowSma = pInfo->smaSourceRows > 0 && pInfo->rows == 1;

  size_t numOfCols = taosArrayGetSize(pDataBlock->pDataBlock);
  for (int32_t i = 0; i < numOfCols; ++i) {
    SColumnInfoData* p = taosArrayGet(pDataBlock->pDataBlock, i);
    if (p == NULL) {
      continue;
    }

    if (isOneRowSma) {
      p->hasNull = false;
      p->reassigned = false;
      if (IS_VAR_DATA_TYPE(p->info.type)) {
        p->varmeta.length = 0;
      }
    } else {
      colInfoDataCleanup(p, pInfo->capacity);
    }
  }

  pInfo->rows = 0;
  pInfo->smaSourceRows = 0;
  pInfo->dataLoad = 0;
  pInfo->window.ekey = 0;
  pInfo->window.skey = 0;
}

void blockDataReset(SSDataBlock* pDataBlock) {
  resetConstTagColumns(pDataBlock);
  pDataBlock->pBlockAgg = NULL;
  SDataBlockInfo* pInfo = &pDataBlock->info;
  pInfo->lastScanCandidate = false;
  if (pInfo->capacity == 0) {
    return;
  }

  size_t numOfCols = taosArrayGetSize(pDataBlock->pDataBlock);
  for (int32_t i = 0; i < numOfCols; ++i) {
    SColumnInfoData* p = taosArrayGet(pDataBlock->pDataBlock, i);
    if (p == NULL) {
      continue;
    }

    colInfoDataResetFlags(p);
    if (IS_VAR_DATA_TYPE(p->info.type)) {
      p->varmeta.length = 0;
    }
  }

  pInfo->rows = 0;
  pInfo->smaSourceRows = 0;
  pInfo->dataLoad = 0;
  pInfo->window.ekey = 0;
  pInfo->window.skey = 0;
  pInfo->id.uid = 0;
  pInfo->id.groupId = 0;
  pInfo->scanPhase = SCAN_PHASE_MAIN;
}

/*
 * NOTE: the type of the input column may be TSDB_DATA_TYPE_NULL, which is used to denote
 * the all NULL value in this column. It is an internal representation of all NULL value column, and no visible to
 * any users. The length of TSDB_DATA_TYPE_NULL is 0, and it is an special case.
 */
int32_t doEnsureCapacity(SColumnInfoData* pColumn, const SDataBlockInfo* pBlockInfo, uint32_t numOfRows,
                         bool clearPayload) {
  if ((numOfRows <= 0) || (pBlockInfo && numOfRows <= pBlockInfo->capacity)) {
    return TSDB_CODE_SUCCESS;
  }

  int32_t existedRows = pBlockInfo ? pBlockInfo->rows : 0;

  if (IS_VAR_DATA_TYPE(pColumn->info.type)) {
    char* tmp = taosMemoryRealloc(pColumn->varmeta.offset, sizeof(int32_t) * numOfRows);
    if (tmp == NULL) {
      return terrno;
    }

    pColumn->varmeta.offset = (int32_t*)tmp;
    memset(&pColumn->varmeta.offset[existedRows], 0, sizeof(int32_t) * (numOfRows - existedRows));
  } else {
    // prepare for the null bitmap
    char* tmp = taosMemoryRealloc(pColumn->nullbitmap, BitmapLen(numOfRows));
    if (tmp == NULL) {
      return terrno;
    }

    int32_t oldLen = BitmapLen(existedRows);
    pColumn->nullbitmap = tmp;
    memset(&pColumn->nullbitmap[oldLen], 0, BitmapLen(numOfRows) - oldLen);
    if (pColumn->info.bytes == 0) {
      return TSDB_CODE_INVALID_PARA;
    }

    // here we employ the aligned malloc function, to make sure that the address of allocated memory is aligned
    // to MALLOC_ALIGN_BYTES
    // [FIX-ITEM-333] Guard against integer overflow in the capacity computation. numOfRows is uint32_t and
    // info.bytes is int32_t; their product was historically evaluated in uint32_t and could wrap for an
    // attacker-controlled (inflated) fixed-type width, yielding an undersized allocation whose later
    // per-row memcpy of info.bytes overflows the heap. Compute the size in uint64_t and reject it before
    // allocating if it no longer fits the original uint32_t arithmetic domain (i.e. it would have wrapped).
    uint64_t allocSize = (uint64_t)numOfRows * (uint64_t)pColumn->info.bytes;
    if (allocSize > (uint64_t)UINT32_MAX) {
      return TSDB_CODE_FAILED;
    }
    tmp = taosMemoryMallocAlign(MALLOC_ALIGN_BYTES, (size_t)allocSize);
    if (tmp == NULL) {
      return terrno;
    }
    // memset(tmp, 0, numOfRows * pColumn->info.bytes);

    // copy back the existed data
    if (pColumn->pData != NULL) {
      memcpy(tmp, pColumn->pData, existedRows * pColumn->info.bytes);
      taosMemoryFreeClear(pColumn->pData);
    }

    pColumn->pData = tmp;

    // check if the allocated memory is aligned to the requried bytes.
#if defined LINUX
    if ((((uint64_t)pColumn->pData) & (MALLOC_ALIGN_BYTES - 1)) != 0x0) {
      return TSDB_CODE_FAILED;
    }
#endif

    if (clearPayload) {
      memset(tmp + pColumn->info.bytes * existedRows, 0, pColumn->info.bytes * (numOfRows - existedRows));
    }
  }

  return TSDB_CODE_SUCCESS;
}

// Clear the per-column null/reassign state flags. Only these two flags are written: the payload,
// the null bitmap and every other field are left untouched, so the call has no precondition on
// the column state (empty, partially filled or reused) and is always safe.
void colInfoDataResetFlags(SColumnInfoData* pColumn) {
  if (NULL == pColumn) {
    return;
  }

  pColumn->hasNull = false;
  pColumn->reassigned = false;
}

// Clear the state flags of every column of the block without touching payload or bitmap.
// See colInfoDataResetFlags() for the exact scope; NULL-safe and state independent.
void blockDataResetColFlags(SSDataBlock* pDataBlock) {
  if (NULL == pDataBlock || NULL == pDataBlock->pDataBlock) {
    return;
  }

  size_t numOfCols = taosArrayGetSize(pDataBlock->pDataBlock);
  for (size_t i = 0; i < numOfCols; ++i) {
    colInfoDataResetFlags((SColumnInfoData*)taosArrayGet(pDataBlock->pDataBlock, i));
  }
}

void colInfoDataCleanup(SColumnInfoData* pColumn, uint32_t numOfRows) {
  pColumn->hasNull = false;
  pColumn->reassigned = false;

  if (IS_VAR_DATA_TYPE(pColumn->info.type)) {
    pColumn->varmeta.length = 0;
    if (pColumn->varmeta.offset != NULL) {
      memset(pColumn->varmeta.offset, 0, sizeof(int32_t) * numOfRows);
    }
  } else {
    if (pColumn->nullbitmap != NULL) {
      memset(pColumn->nullbitmap, 0, BitmapLen(numOfRows));
    }
  }
}

int32_t colInfoDataEnsureCapacity(SColumnInfoData* pColumn, uint32_t numOfRows, bool clearPayload) {
  SDataBlockInfo info = {0};
  return doEnsureCapacity(pColumn, &info, numOfRows, clearPayload);
}

int32_t blockDataEnsureCapacity(SSDataBlock* pDataBlock, uint32_t numOfRows) {
  int32_t code = 0;
  if (numOfRows == 0 || numOfRows <= pDataBlock->info.capacity) {
    return TSDB_CODE_SUCCESS;
  }

  size_t numOfCols = taosArrayGetSize(pDataBlock->pDataBlock);
  for (int32_t i = 0; i < numOfCols; ++i) {
    SColumnInfoData* p = taosArrayGet(pDataBlock->pDataBlock, i);
    if (p == NULL) {
      return terrno;
    }

    code = doEnsureCapacity(p, &pDataBlock->info, numOfRows, false);
    if (code) {
      return code;
    }
  }

  pDataBlock->info.capacity = numOfRows;
  return TSDB_CODE_SUCCESS;
}

void blockDataFreeRes(SSDataBlock* pBlock) {
  if (pBlock == NULL) {
    return;
  }

  freeConstTagColumns(pBlock);

  int32_t numOfOutput = taosArrayGetSize(pBlock->pDataBlock);
  for (int32_t i = 0; i < numOfOutput; ++i) {
    SColumnInfoData* pColInfoData = (SColumnInfoData*)taosArrayGet(pBlock->pDataBlock, i);
    if (pColInfoData == NULL) {
      continue;
    }

    colDataDestroy(pColInfoData);
  }

  taosArrayDestroy(pBlock->pDataBlock);
  pBlock->pDataBlock = NULL;

  if (pBlock->pBlockAgg != pBlock->pBlockAggBuf) {
    taosMemoryFreeClear(pBlock->pBlockAgg);
  } else {
    pBlock->pBlockAgg = NULL;
  }
  taosMemoryFreeClear(pBlock->pBlockAggBuf);
  pBlock->pBlockAggBufSize = 0;
  memset(&pBlock->info, 0, sizeof(SDataBlockInfo));
}

void blockDataFreeCols(SSDataBlock* pBlock) {
  if (pBlock == NULL) {
    return;
  }

  freeConstTagColumns(pBlock);

  int32_t numOfOutput = taosArrayGetSize(pBlock->pDataBlock);
  for (int32_t i = 0; i < numOfOutput; ++i) {
    SColumnInfoData* pColInfoData = (SColumnInfoData*)taosArrayGet(pBlock->pDataBlock, i);
    if (pColInfoData == NULL) {
      continue;
    }

    colDataDestroy(pColInfoData);
  }

  if (pBlock->pBlockAgg != pBlock->pBlockAggBuf) {
    taosMemoryFreeClear(pBlock->pBlockAgg);
  } else {
    pBlock->pBlockAgg = NULL;
  }
  taosMemoryFreeClear(pBlock->pBlockAggBuf);
  pBlock->pBlockAggBufSize = 0;
  memset(&pBlock->info, 0, sizeof(SDataBlockInfo));
}

void blockDataDestroy(SSDataBlock* pBlock) {
  if (pBlock == NULL) {
    return;
  }

  if (IS_VAR_DATA_TYPE(pBlock->info.pks[0].type)) {
    taosMemoryFreeClear(pBlock->info.pks[0].pData);
    taosMemoryFreeClear(pBlock->info.pks[1].pData);
  }

  blockDataFreeRes(pBlock);
  taosMemoryFreeClear(pBlock);
}

// todo remove it
int32_t assignOneDataBlock(SSDataBlock* dst, const SSDataBlock* src) {
  int32_t code = 0;

  dst->info = src->info;
  dst->info.lastScanCandidate = false;
  dst->info.pBlockAgg = NULL;
  dst->info.pks[0].pData = NULL;
  dst->info.pks[1].pData = NULL;
  dst->info.rows = 0;
  dst->info.capacity = 0;

  size_t numOfCols = taosArrayGetSize(src->pDataBlock);
  for (int32_t i = 0; i < numOfCols; ++i) {
    SColumnInfoData* p = taosArrayGet(src->pDataBlock, i);
    if (p == NULL) {
      return terrno;
    }

    SColumnInfoData colInfo = {.hasNull = true, .info = p->info};
    code = blockDataAppendColInfo(dst, &colInfo);
    if (code) {
      return code;
    }
  }

  code = blockDataEnsureCapacity(dst, src->info.rows);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }

  for (int32_t i = 0; i < numOfCols; ++i) {
    SColumnInfoData* pDst = taosArrayGet(dst->pDataBlock, i);
    SColumnInfoData* pSrc = taosArrayGet(src->pDataBlock, i);
    if (pSrc == NULL || pDst == NULL || (pSrc->pData == NULL && (!IS_VAR_DATA_TYPE(pSrc->info.type)))) {
      continue;
    }

    int32_t ret = colDataAssign(pDst, pSrc, src->info.rows, &src->info);
    if (ret < 0) {
      return ret;
    }
  }

  uint32_t cap = dst->info.capacity;
  dst->info = src->info;
  dst->info.lastScanCandidate = false;
  dst->info.pBlockAgg = NULL;
  dst->info.pks[0].pData = NULL;
  dst->info.pks[1].pData = NULL;
  dst->info.capacity = cap;
  uTrace("%s,parName:%s, groupId:%"PRIu64, __FUNCTION__, dst->info.parTbName, dst->info.id.groupId)
  return code;
}

int32_t copyDataBlock(SSDataBlock* pDst, const SSDataBlock* pSrc) {
  blockDataCleanup(pDst);

  int32_t code = blockDataEnsureCapacity(pDst, pSrc->info.rows);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }

  size_t numOfCols = taosArrayGetSize(pSrc->pDataBlock);
  for (int32_t i = 0; i < numOfCols; ++i) {
    SColumnInfoData* pDstCol = taosArrayGet(pDst->pDataBlock, i);
    SColumnInfoData* pSrcCol = taosArrayGet(pSrc->pDataBlock, i);
    if (pDstCol == NULL || pSrcCol == NULL) {
      continue;
    }

    int32_t ret = colDataAssign(pDstCol, pSrcCol, pSrc->info.rows, &pSrc->info);
    if (ret < 0) {
      code = ret;
      return code;
    }
  }

  uint32_t cap = pDst->info.capacity;

  if (IS_VAR_DATA_TYPE(pDst->info.pks[0].type)) {
    taosMemoryFreeClear(pDst->info.pks[0].pData);
  }

  if (IS_VAR_DATA_TYPE(pDst->info.pks[1].type)) {
    taosMemoryFreeClear(pDst->info.pks[1].pData);
  }

  pDst->info = pSrc->info;
  pDst->info.lastScanCandidate = false;
  pDst->info.pBlockAgg = NULL;
  code = copyPkVal(&pDst->info, &pSrc->info);
  if (code != TSDB_CODE_SUCCESS) {
    uError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(code));
    return code;
  }

  pDst->info.capacity = cap;
  return code;
}

int32_t blockCopyOneRow(const SSDataBlock* pDataBlock, int32_t rowIdx, SSDataBlock** pResBlock) {
  QRY_PARAM_CHECK(pResBlock);

  if (pDataBlock == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }

  SSDataBlock* pBlock = NULL;
  int32_t      code = createDataBlock(&pBlock);
  if (code) {
    return code;
  }

  pBlock->info = pDataBlock->info;
  pBlock->info.lastScanCandidate = false;
  pBlock->info.pBlockAgg = NULL;
  pBlock->info.pks[0].pData = NULL;
  pBlock->info.pks[1].pData = NULL;
  pBlock->info.rows = 0;
  pBlock->info.capacity = 0;

  size_t numOfCols = taosArrayGetSize(pDataBlock->pDataBlock);
  for (int32_t i = 0; i < numOfCols; ++i) {
    SColumnInfoData* p = taosArrayGet(pDataBlock->pDataBlock, i);
    if (p == NULL) {
      blockDataDestroy(pBlock);
      return terrno;
    }

    SColumnInfoData colInfo = {.hasNull = true, .info = p->info};
    code = blockDataAppendColInfo(pBlock, &colInfo);
    if (code) {
      blockDataDestroy(pBlock);
      return code;
    }
  }

  code = blockDataEnsureCapacity(pBlock, 1);
  if (code != TSDB_CODE_SUCCESS) {
    blockDataDestroy(pBlock);
    return code;
  }

  for (int32_t i = 0; i < numOfCols; ++i) {
    SColumnInfoData* pDst = taosArrayGet(pBlock->pDataBlock, i);
    SColumnInfoData* pSrc = taosArrayGet(pDataBlock->pDataBlock, i);
    if (pDst == NULL || pSrc == NULL) {
      blockDataDestroy(pBlock);
      return terrno;
    }

    bool  isNull = colDataIsNull(pSrc, pDataBlock->info.rows, rowIdx, NULL);
    void* pData = NULL;
    if (!isNull) {
      pData = colDataGetData(pSrc, rowIdx);
    }

    code = colDataSetVal(pDst, 0, pData, isNull);
    if (code) {
      blockDataDestroy(pBlock);
      return code;
    }
  }

  pBlock->info.rows = 1;

  *pResBlock = pBlock;
  return code;
}

int32_t copyPkVal(SDataBlockInfo* pDst, const SDataBlockInfo* pSrc) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  if (!IS_VAR_DATA_TYPE(pSrc->pks[0].type)) {
    return code;
  }

  // prepare the pk buffer if needed
  SValue* p = &pDst->pks[0];

  p->type = pSrc->pks[0].type;
  p->nData = pSrc->pks[0].nData;
  if (pSrc->pks[0].nData > 0 && pSrc->pks[0].pData != NULL) {
    p->pData = taosMemoryCalloc(1, pSrc->pks[0].nData);
    QUERY_CHECK_NULL(p->pData, code, lino, _end, terrno);
    memcpy(p->pData, pSrc->pks[0].pData, p->nData);
  } else {
    p->pData = NULL;
  }

  p = &pDst->pks[1];
  p->type = pSrc->pks[1].type;
  p->nData = pSrc->pks[1].nData;
  if (pSrc->pks[1].nData > 0 && pSrc->pks[1].pData != NULL) {
    p->pData = taosMemoryCalloc(1, pSrc->pks[1].nData);
    QUERY_CHECK_NULL(p->pData, code, lino, _end, terrno);
    memcpy(p->pData, pSrc->pks[1].pData, p->nData);
  } else {
    p->pData = NULL;
  }

_end:
  if (code != TSDB_CODE_SUCCESS) {
    uError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

int32_t createOneDataBlock(const SSDataBlock* pDataBlock, bool copyData, SSDataBlock** pResBlock) {
  int32_t code = 0, lino = 0;
  QRY_PARAM_CHECK(pResBlock);
  TSDB_CHECK_NULL(pDataBlock, code, lino, _exit, TSDB_CODE_INVALID_PARA);

  SSDataBlock* pDstBlock = NULL;
  TAOS_CHECK_EXIT(createDataBlock(&pDstBlock));

  pDstBlock->info = pDataBlock->info;
  pDstBlock->info.lastScanCandidate = false;
  pDstBlock->info.pBlockAgg = NULL;
  pDstBlock->info.pks[0].pData = NULL;
  pDstBlock->info.pks[1].pData = NULL;

  pDstBlock->info.rows = 0;
  pDstBlock->info.capacity = 0;
  pDstBlock->info.rowSize = 0;
  pDstBlock->info.id = pDataBlock->info.id;
  pDstBlock->info.blankFill = pDataBlock->info.blankFill;

  size_t numOfCols = taosArrayGetSize(pDataBlock->pDataBlock);
  for (int32_t i = 0; i < numOfCols; ++i) {
    SColumnInfoData* p = taosArrayGet(pDataBlock->pDataBlock, i);
    if (p == NULL) {
      blockDataDestroy(pDstBlock);
      TSDB_CHECK_NULL(p, code, lino, _exit, terrno);
    }

    SColumnInfoData colInfo = {.hasNull = true, .info = p->info};
    code = blockDataAppendColInfo(pDstBlock, &colInfo);
    if (code) {
      blockDataDestroy(pDstBlock);
      TAOS_CHECK_EXIT(code);
    }
  }

  code = copyPkVal(&pDstBlock->info, &pDataBlock->info);
  if (code != TSDB_CODE_SUCCESS) {
    blockDataDestroy(pDstBlock);
    uError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(code));
    TAOS_CHECK_EXIT(code);
  }

  if (copyData) {
    code = blockDataEnsureCapacity(pDstBlock, pDataBlock->info.rows);
    if (code != TSDB_CODE_SUCCESS) {
      blockDataDestroy(pDstBlock);
      TAOS_CHECK_EXIT(code);
    }

    SDataBlockInfo srcBlockInfo = pDataBlock->info;
    if (srcBlockInfo.capacity < srcBlockInfo.rows) {
      srcBlockInfo.capacity = srcBlockInfo.rows;
    }

    for (int32_t i = 0; i < numOfCols; ++i) {
      SColumnInfoData* pDst = taosArrayGet(pDstBlock->pDataBlock, i);
      SColumnInfoData* pSrc = taosArrayGet(pDataBlock->pDataBlock, i);
      if (pDst == NULL) {
        blockDataDestroy(pDstBlock);
        uError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(code));
        TSDB_CHECK_NULL(pDst, code, lino, _exit, terrno);
      }

      if (pSrc == NULL) {
        blockDataDestroy(pDstBlock);
        uError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(code));
        TSDB_CHECK_NULL(pSrc, code, lino, _exit, terrno);
      }

      int32_t ret = colDataAssign(pDst, pSrc, pDataBlock->info.rows, &srcBlockInfo);
      if (ret < 0) {
        code = ret;
        blockDataDestroy(pDstBlock);
        TAOS_CHECK_EXIT(code);
      }
    }

    pDstBlock->info.rows = pDataBlock->info.rows;
    pDstBlock->info.capacity = pDataBlock->info.rows;
  }

  *pResBlock = pDstBlock;

_exit:
  
  return code;
}

int32_t createOneDataBlockWithColArray(const SSDataBlock* pDataBlock, SArray* pColArray, SSDataBlock** pResBlock) {
  int32_t      code = TSDB_CODE_SUCCESS;
  int32_t      lino = 0;
  SSDataBlock* pDstBlock = NULL;

  QRY_PARAM_CHECK(pResBlock);
  QUERY_CHECK_NULL(pDataBlock, code, lino, _return, TSDB_CODE_INVALID_PARA);

  QUERY_CHECK_CODE(createDataBlock(&pDstBlock), lino, _return);

  pDstBlock->info = pDataBlock->info;
  pDstBlock->info.lastScanCandidate = false;
  pDstBlock->info.pBlockAgg = NULL;
  pDstBlock->info.pks[0].pData = NULL;
  pDstBlock->info.pks[1].pData = NULL;

  pDstBlock->info.rows = 0;
  pDstBlock->info.capacity = 0;
  pDstBlock->info.rowSize = 0;
  pDstBlock->info.id = pDataBlock->info.id;
  pDstBlock->info.blankFill = pDataBlock->info.blankFill;

  for (int32_t i = 0; i < taosArrayGetSize(pColArray); ++i) {
    SColIdSlotIdPair* pColPair = taosArrayGet(pColArray, i);
    QUERY_CHECK_NULL(pColPair, code, lino, _return, terrno);

    SColumnInfoData* p = NULL;
    for (int32_t j = 0; j < taosArrayGetSize(pDataBlock->pDataBlock); ++j) {
      SColumnInfoData* pCandidate = taosArrayGet(pDataBlock->pDataBlock, j);
      if (pCandidate != NULL && pCandidate->info.slotId == pColPair->vtbSlotId) {
        p = pCandidate;
        break;
      }
    }
    QUERY_CHECK_NULL(p, code, lino, _return, TSDB_CODE_INVALID_PARA);

    if (pColPair->orgColId == PRIMARYKEY_TIMESTAMP_COL_ID) {
      QUERY_CHECK_CONDITION(p->info.type == TSDB_DATA_TYPE_TIMESTAMP, code, lino, _return,
                            TSDB_CODE_INVALID_PARA);
      SColumnInfoData pTsCol = {.hasNull = false, .info = p->info};
      pTsCol.info.colId = pColPair->orgColId;
      QUERY_CHECK_CODE(blockDataAppendColInfo(pDstBlock, &pTsCol), lino, _return);
      continue;
    }

    SColumnInfoData pColInfo = {.hasNull = true, .info = p->info};
    pColInfo.info.colId = pColPair->orgColId;
    QUERY_CHECK_CODE(blockDataAppendColInfo(pDstBlock, &pColInfo), lino, _return);
  }

  *pResBlock = pDstBlock;
  return code;
_return:
  uError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  blockDataDestroy(pDstBlock);
  return code;
}

// create a new data block based on the template block, and fill data from the source block according to the column mapping
int32_t createOneDataBlockWithTwoBlock(const SSDataBlock* pSrcBlock, const SSDataBlock* pTemplateBlock, SArray* pColMap,
                                       SSDataBlock** pResBlock) {
  int32_t      code = TSDB_CODE_SUCCESS;
  int32_t      lino = 0;
  SSDataBlock* pDstBlock = NULL;

  QRY_PARAM_CHECK(pResBlock);
  QUERY_CHECK_NULL(pSrcBlock, code, lino, _return, TSDB_CODE_INVALID_PARA);
  QUERY_CHECK_NULL(pTemplateBlock, code, lino, _return, TSDB_CODE_INVALID_PARA);
  QUERY_CHECK_NULL(pColMap, code, lino, _return, TSDB_CODE_INVALID_PARA);

  code = createOneDataBlock(pTemplateBlock, false, &pDstBlock);
  QUERY_CHECK_CODE(code, lino, _return);
  code = blockDataEnsureCapacity(pDstBlock, pSrcBlock->info.rows);
  QUERY_CHECK_CODE(code, lino, _return);

  if (pSrcBlock->pBlockAgg) {
    size_t num = taosArrayGetSize(pDstBlock->pDataBlock);
    pDstBlock->pBlockAgg = taosMemoryCalloc(num, sizeof(SColumnDataAgg));
    QUERY_CHECK_NULL(pDstBlock->pBlockAgg, code, lino, _return, terrno);
    for (int i = 0; i < num; ++i) {
      pDstBlock->pBlockAgg[i].colId = i;
      pDstBlock->pBlockAgg[i].numOfNull = pSrcBlock->info.rows;
    }
  } else {
    for (int32_t i = 0; i < taosArrayGetSize(pDstBlock->pDataBlock); ++i) {
      SColumnInfoData* pDst = taosArrayGet(pDstBlock->pDataBlock, i);
      QUERY_CHECK_NULL(pDst, code, lino, _return, terrno);
      colDataSetNNULL(pDst, 0, pSrcBlock->info.rows);
    }
  }

  for (int32_t i = 0; i < taosArrayGetSize(pColMap); i++) {
    SColIdSlotIdPair* pColPair = taosArrayGet(pColMap, i);
    QUERY_CHECK_NULL(pColPair, code, lino, _return, terrno);
    int32_t srcSlotId = pColPair->vtbSlotId;
    for (int32_t j = 0; j < i; ++j) {
      SColIdSlotIdPair* pPrevPair = taosArrayGet(pColMap, j);
      QUERY_CHECK_NULL(pPrevPair, code, lino, _return, terrno);
      if (pPrevPair->orgColId == pColPair->orgColId) {
        srcSlotId = pPrevPair->vtbSlotId;
        break;
      }
    }
    for (int32_t j = 0; j < taosArrayGetSize(pSrcBlock->pDataBlock); j++) {
      SColumnInfoData* pSrcCol = taosArrayGet(pSrcBlock->pDataBlock, j);
      QUERY_CHECK_NULL(pSrcCol, code, lino, _return, terrno);
      if (pSrcCol->info.slotId == srcSlotId) {
        SColumnInfoData* pDstCol = NULL;
        int32_t dstIndex = -1;
        for (int32_t k = 0; k < taosArrayGetSize(pDstBlock->pDataBlock); ++k) {
          SColumnInfoData* pCandidate = taosArrayGet(pDstBlock->pDataBlock, k);
          if (pCandidate != NULL && pCandidate->info.slotId == pColPair->vtbSlotId) {
            pDstCol = pCandidate;
            dstIndex = k;
            break;
          }
        }
        QUERY_CHECK_NULL(pDstCol, code, lino, _return, TSDB_CODE_INVALID_PARA);
        QUERY_CHECK_CONDITION(
            pDstCol->info.type == pSrcCol->info.type &&
                (IS_VAR_DATA_TYPE(pDstCol->info.type) || pDstCol->info.bytes == pSrcCol->info.bytes) &&
                (!IS_DECIMAL_TYPE(pDstCol->info.type) ||
                 (pDstCol->info.precision == pSrcCol->info.precision &&
                  pDstCol->info.scale == pSrcCol->info.scale)),
            code, lino, _return, TSDB_CODE_INVALID_MSG);
        if (pSrcBlock->pBlockAgg) {
          (void)memcpy(&pDstBlock->pBlockAgg[dstIndex], &pSrcBlock->pBlockAgg[j], sizeof(SColumnDataAgg));
          pDstBlock->pBlockAgg[dstIndex].numOfNull = 0;
        } else {
          QUERY_CHECK_CODE(colDataAssign(pDstCol, pSrcCol, (int32_t)pSrcBlock->info.rows, &pSrcBlock->info), lino, _return);
        }
      }
    }
  }

  pDstBlock->info.rows = pSrcBlock->info.rows;
  pDstBlock->info.capacity = pSrcBlock->info.rows;
  pDstBlock->info.window = pSrcBlock->info.window;
  pDstBlock->info.dataLoad = pSrcBlock->info.dataLoad;
  pDstBlock->info.scanFlag = pSrcBlock->info.scanFlag;
  pDstBlock->info.scanPhase = pSrcBlock->info.scanPhase;

  *pResBlock = pDstBlock;
  return code;
_return:
  uError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  blockDataDestroy(pDstBlock);
  return code;
}

int32_t createDataBlock(SSDataBlock** pResBlock) {
  QRY_PARAM_CHECK(pResBlock);
  SSDataBlock* pBlock = taosMemoryCalloc(1, sizeof(SSDataBlock));
  if (pBlock == NULL) {
    return terrno;
  }

  pBlock->pDataBlock = taosArrayInit(4, sizeof(SColumnInfoData));
  if (pBlock->pDataBlock == NULL) {
    int32_t code = terrno;
    taosMemoryFree(pBlock);
    return code;
  }

  pBlock->info.scanPhase = SCAN_PHASE_MAIN;

  *pResBlock = pBlock;
  return 0;
}

int32_t blockDataAppendColInfo(SSDataBlock* pBlock, SColumnInfoData* pColInfoData) {
  if (pBlock->pDataBlock == NULL) {
    pBlock->pDataBlock = taosArrayInit(4, sizeof(SColumnInfoData));
    if (pBlock->pDataBlock == NULL) {
      return terrno;
    }
  }

  void* p = taosArrayPush(pBlock->pDataBlock, pColInfoData);
  if (p == NULL) {
    return terrno;
  }

  // todo disable it temporarily
  //  A S S E R T(pColInfoData->info.type != 0);
  if (IS_VAR_DATA_TYPE(pColInfoData->info.type)) {
    pBlock->info.hasVarCol = true;
  }
  pBlock->info.rowSize += pColInfoData->info.bytes;

  return TSDB_CODE_SUCCESS;
}

SColumnInfoData createColumnInfoData(int16_t type, int32_t bytes, int16_t colId) {
  SColumnInfoData col = {.hasNull = true};
  col.info.colId = colId;
  col.info.type = type;
  col.info.bytes = bytes;
  // if (type == TSDB_DATA_TYPE_BLOB || type == TSDB_DATA_TYPE_MEDIUMBLOB) {
  //   col.info.bytes = TSDB_MAX_BLOB_LEN;
  // }
  return col;
}

int32_t bdGetColumnInfoData(const SSDataBlock* pBlock, int32_t index, SColumnInfoData** pColInfoData) {
  int32_t code = 0;
  QRY_PARAM_CHECK(pColInfoData);

  if (index >= taosArrayGetSize(pBlock->pDataBlock)) {
    return TSDB_CODE_INVALID_PARA;
  }

  *pColInfoData = taosArrayGet(pBlock->pDataBlock, index);
  if (*pColInfoData == NULL) {
    code = terrno;
  }

  return code;
}

size_t blockDataGetCapacityInRow(const SSDataBlock* pBlock, size_t pageSize, int32_t extraSize) {
  size_t numOfCols = taosArrayGetSize(pBlock->pDataBlock);

  int32_t payloadSize = pageSize - extraSize;
  int32_t rowSize = pBlock->info.rowSize;
  int32_t nRows = payloadSize / rowSize;
  if (nRows < 1) {
    uError("rows %d in page is too small, payloadSize:%d, rowSize:%d", nRows, payloadSize, rowSize);
    terrno = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
    return -1;
  }

  int32_t numVarCols = 0;
  int32_t numFixCols = 0;
  for (int32_t i = 0; i < numOfCols; ++i) {
    SColumnInfoData* pCol = taosArrayGet(pBlock->pDataBlock, i);
    if (pCol == NULL) {
      return -1;
    }

    if (IS_VAR_DATA_TYPE(pCol->info.type)) {
      ++numVarCols;
    } else {
      ++numFixCols;
    }
  }

  // find the data payload whose size is greater than payloadSize
  int result = -1;
  int start = 1;
  int end = nRows;
  while (start <= end) {
    int mid = start + (end - start) / 2;
    // data size + var data type columns offset + fixed data type columns bitmap len
    int midSize = rowSize * mid + numVarCols * sizeof(int32_t) * mid + numFixCols * BitmapLen(mid);
    if (midSize > payloadSize) {
      result = mid;
      end = mid - 1;
    } else {
      start = mid + 1;
    }
  }

  int32_t newRows = (result != -1) ? result - 1 : nRows;
  // the true value must be less than the value of nRows
  if (newRows > nRows || newRows < 1) {
    uError("invalid newRows:%d, nRows:%d", newRows, nRows);
    terrno = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
    return -1;
  }

  return newRows;
}

void colDataDestroy(SColumnInfoData* pColData) {
  if (!pColData) {
    return;
  }

  if (IS_VAR_DATA_TYPE(pColData->info.type)) {
    taosMemoryFreeClear(pColData->varmeta.offset);
    pColData->varmeta.allocLen = 0;
    pColData->varmeta.length = 0;
  } else {
    taosMemoryFreeClear(pColData->nullbitmap);
  }

  taosMemoryFreeClear(pColData->pData);
}

static void doShiftBitmap(char* nullBitmap, size_t n, size_t total) {
  int32_t len = BitmapLen(total);

  int32_t newLen = BitmapLen(total - n);
  if (n % 8 == 0) {
    (void)memmove(nullBitmap, nullBitmap + n / 8, newLen);
  } else {
    int32_t  tail = n % 8;
    int32_t  i = 0;
    uint8_t* p = (uint8_t*)nullBitmap;

    if (n < 8) {
      while (i < len) {
        uint8_t v = p[i];  // source bitmap value
        p[i] = (v << tail);

        if (i < len - 1) {
          uint8_t next = p[i + 1];
          p[i] |= (next >> (8 - tail));
        }

        i += 1;
      }
    } else if (n > 8) {
      int32_t remain = (total % 8 != 0 && total % 8 <= tail) ? 1 : 0;
      int32_t gap = len - newLen - remain;
      while (i < newLen) {
        uint8_t v = p[i + gap];
        p[i] = (v << tail);

        if (i < newLen - 1 + remain) {
          uint8_t next = p[i + gap + 1];
          p[i] |= (next >> (8 - tail));
        }

        i += 1;
      }
    }
  }
}

static int32_t colDataMoveVarData(SColumnInfoData* pColInfoData, size_t start, size_t end) {
  int32_t dataOffset = -1;
  int32_t dataLen = 0;
  int32_t beigin = start;
  while (beigin < end) {
    int32_t offset = pColInfoData->varmeta.offset[beigin];
    if (offset == -1) {
      beigin++;
      continue;
    }
    if (start != 0) {
      pColInfoData->varmeta.offset[beigin] = dataLen;
    }
    char* data = pColInfoData->pData + offset;
    if (dataOffset == -1) dataOffset = offset;  // mark the begin of data
    int32_t type = pColInfoData->info.type;
    if (type == TSDB_DATA_TYPE_JSON) {
      dataLen += getJsonValueLen(data);
    } else {
      dataLen += varDataTLen(data);
    }
    beigin++;
  }

  if (dataOffset > 0) {
    (void)memmove(pColInfoData->pData, pColInfoData->pData + dataOffset, dataLen);
  }

  (void)memmove(pColInfoData->varmeta.offset, &pColInfoData->varmeta.offset[start], (end - start) * sizeof(int32_t));
  return dataLen;
}

static void colDataTrimFirstNRows(SColumnInfoData* pColInfoData, size_t n, size_t total) {
  if (IS_VAR_DATA_TYPE(pColInfoData->info.type)) {
    int32_t* offsets = pColInfoData->varmeta.offset;
    if (offsets == NULL) {
      return;
    }
    (void)memmove(offsets, offsets + n, (total - n) * sizeof(*offsets));
    memset(offsets + (total - n), 0, n * sizeof(*offsets));
    // Merging this column can leave a gap before the first retained value.
    if (pColInfoData->varmeta.length > 0) {
      pColInfoData->reassigned = true;
    }
  } else {
    int32_t bytes = pColInfoData->info.bytes;
    (void)memmove(pColInfoData->pData, ((char*)pColInfoData->pData + n * bytes), (total - n) * bytes);
    doShiftBitmap(pColInfoData->nullbitmap, n, total);
  }
}

// Reclaim the skipped payload when rows are stored back-to-back. Each
// retained row moves towards the start without overwriting unread rows.
// On failure leave the column untouched for the offset-only fallback.
static bool colDataTrimFirstNRowsCompact(SColumnInfoData* pColInfoData, size_t n, size_t total) {
  if (pColInfoData->pData == NULL || pColInfoData->varmeta.offset == NULL || pColInfoData->reassigned) {
    return false;
  }

  // validate the entire column before mutating it, so malformed data is never half compacted
  int32_t keptLen = 0;
  for (size_t i = n; i < total; ++i) {
    int32_t offset = pColInfoData->varmeta.offset[i];
    if (offset < 0) {  // NULL value, the -1 marker is preserved below
      continue;
    }
    if (offset >= pColInfoData->varmeta.length) {
      return false;
    }
    int32_t rowLen = calcStrBytesByType(pColInfoData->info.type, pColInfoData->pData + offset);
    if (rowLen <= 0 || rowLen > pColInfoData->varmeta.length - offset) {
      return false;
    }
    keptLen += rowLen;
    if (keptLen > pColInfoData->varmeta.length) {
      return false;
    }
  }

  int32_t len = 0;
  for (size_t i = n; i < total; ++i) {
    int32_t offset = pColInfoData->varmeta.offset[i];
    if (offset < 0) {
      pColInfoData->varmeta.offset[i - n] = offset;
      continue;
    }

    int32_t rowLen = calcStrBytesByType(pColInfoData->info.type, pColInfoData->pData + offset);
    if (offset != len) {
      (void)memmove(pColInfoData->pData + len, pColInfoData->pData + offset, rowLen);
    }
    pColInfoData->varmeta.offset[i - n] = len;
    len += rowLen;
  }

  pColInfoData->varmeta.length = len;
  return true;
}

int32_t blockDataTrimFirstRows(SSDataBlock* pBlock, size_t n) {
  if (n == 0) {
    return TSDB_CODE_SUCCESS;
  }

  if (pBlock->info.rows <= n) {
    blockDataEmpty(pBlock);
  } else {
    size_t numOfCols = taosArrayGetSize(pBlock->pDataBlock);
    for (int32_t i = 0; i < numOfCols; ++i) {
      SColumnInfoData* pColInfoData = taosArrayGet(pBlock->pDataBlock, i);
      if (pColInfoData == NULL) {
        return terrno;
      }

      colDataTrimFirstNRows(pColInfoData, n, pBlock->info.rows);
    }

    pBlock->info.rows -= n;
  }
  return TSDB_CODE_SUCCESS;
}

int32_t blockDataTrimFirstRowsCompact(SSDataBlock* pBlock, size_t n) {
  if (n == 0) {
    return TSDB_CODE_SUCCESS;
  }

  if (pBlock->info.rows <= n) {
    blockDataEmpty(pBlock);
    return TSDB_CODE_SUCCESS;
  }

  size_t numOfCols = taosArrayGetSize(pBlock->pDataBlock);
  for (int32_t i = 0; i < numOfCols; ++i) {
    SColumnInfoData* pColInfoData = taosArrayGet(pBlock->pDataBlock, i);
    if (pColInfoData == NULL) {
      return terrno;
    }

    if (!IS_VAR_DATA_TYPE(pColInfoData->info.type) ||
        !colDataTrimFirstNRowsCompact(pColInfoData, n, pBlock->info.rows)) {
      colDataTrimFirstNRows(pColInfoData, n, pBlock->info.rows);
    }
  }

  pBlock->info.rows -= n;
  return TSDB_CODE_SUCCESS;
}

static void colDataKeepFirstNRows(SColumnInfoData* pColInfoData, size_t n, size_t total) {
  if (n >= total || n == 0) return;
  if (IS_VAR_DATA_TYPE(pColInfoData->info.type)) {
    colDataKeepFirstVarRows(pColInfoData, n, total);
  }
}

void blockDataKeepFirstNRows(SSDataBlock* pBlock, size_t n) {
  if (n == 0) {
    blockDataEmpty(pBlock);
    return;
  }

  if (pBlock->info.rows <= n) {
    return;
  } else {
    size_t numOfCols = taosArrayGetSize(pBlock->pDataBlock);
    for (int32_t i = 0; i < numOfCols; ++i) {
      SColumnInfoData* pColInfoData = taosArrayGet(pBlock->pDataBlock, i);
      if (pColInfoData == NULL) {
        continue;
      }

      colDataKeepFirstNRows(pColInfoData, n, pBlock->info.rows);
    }

    pBlock->info.rows = n;
  }
}

int32_t tEncodeDataBlock(void** buf, const SSDataBlock* pBlock) {
  int64_t tbUid = pBlock->info.id.uid;
  int16_t numOfCols = taosArrayGetSize(pBlock->pDataBlock);
  int16_t hasVarCol = pBlock->info.hasVarCol;
  int64_t rows = pBlock->info.rows;
  int32_t sz = taosArrayGetSize(pBlock->pDataBlock);

  int32_t tlen = 0;
  tlen += taosEncodeFixedI64(buf, tbUid);
  tlen += taosEncodeFixedI16(buf, numOfCols);
  tlen += taosEncodeFixedI16(buf, hasVarCol);
  tlen += taosEncodeFixedI64(buf, rows);
  tlen += taosEncodeFixedI32(buf, sz);
  for (int32_t i = 0; i < sz; i++) {
    SColumnInfoData* pColData = (SColumnInfoData*)taosArrayGet(pBlock->pDataBlock, i);
    if (pColData == NULL) {
      return terrno;
    }

    tlen += taosEncodeFixedI16(buf, pColData->info.colId);
    tlen += taosEncodeFixedI8(buf, pColData->info.type);
    tlen += taosEncodeFixedI32(buf, pColData->info.bytes);
    tlen += taosEncodeFixedBool(buf, pColData->hasNull);

    if (IS_VAR_DATA_TYPE(pColData->info.type)) {
      if (pColData->reassigned) {
        int32_t encodedOffset = 0;
        for (int32_t row = 0; row < rows; ++row) {
          int32_t offset = pColData->varmeta.offset[row];
          int32_t nextOffset = offset < 0 || pColData->pData == NULL ? -1 : encodedOffset;
          tlen += taosEncodeBinary(buf, &nextOffset, sizeof(nextOffset));
          if (nextOffset >= 0) {
            encodedOffset += calcStrBytesByType(pColData->info.type, pColData->pData + offset);
          }
        }
      } else {
        tlen += taosEncodeBinary(buf, pColData->varmeta.offset, sizeof(int32_t) * rows);
      }
    } else {
      tlen += taosEncodeBinary(buf, pColData->nullbitmap, BitmapLen(rows));
    }

    int32_t len = colDataGetLength(pColData, rows);
    tlen += taosEncodeFixedI32(buf, len);

    if (pColData->reassigned && IS_VAR_DATA_TYPE(pColData->info.type) && pColData->pData != NULL) {
      for (int32_t row = 0; row < rows; ++row) {
        int32_t offset = pColData->varmeta.offset[row];
        if (offset < 0) {
          continue;
        }
        char*   pData = pColData->pData + offset;
        int32_t colSize = calcStrBytesByType(pColData->info.type, pData);
        // if (pColData->info.type == TSDB_DATA_TYPE_JSON) {
        //   colSize = getJsonValueLen(pData);
        // } else if (IS_STR_DATA_BLOB(pColData->info.type)) {
        //   colSize = blobDataTLen(pData);
        // } else {
        //   colSize = varDataTLen(pData);
        // }
        tlen += taosEncodeBinary(buf, pData, colSize);
      }
    } else {
      tlen += taosEncodeBinary(buf, pColData->pData, len);
    }
  }
  return tlen;
}

void* tDecodeDataBlock(const void* buf, SSDataBlock* pBlock) {
  pBlock->info.lastScanCandidate = false;
  int32_t sz = 0;
  int16_t numOfCols = taosArrayGetSize(pBlock->pDataBlock);

  buf = taosDecodeFixedU64(buf, &pBlock->info.id.uid);
  buf = taosDecodeFixedI16(buf, &numOfCols);
  buf = taosDecodeFixedI16(buf, &pBlock->info.hasVarCol);
  buf = taosDecodeFixedI64(buf, &pBlock->info.rows);
  buf = taosDecodeFixedI32(buf, &sz);

  pBlock->pDataBlock = taosArrayInit(sz, sizeof(SColumnInfoData));
  if (pBlock->pDataBlock == NULL) {
    return NULL;
  }

  for (int32_t i = 0; i < sz; i++) {
    SColumnInfoData data = {0};
    buf = taosDecodeFixedI16(buf, &data.info.colId);
    buf = taosDecodeFixedI8(buf, &data.info.type);
    buf = taosDecodeFixedI32(buf, &data.info.bytes);
    buf = taosDecodeFixedBool(buf, &data.hasNull);

    if (IS_VAR_DATA_TYPE(data.info.type)) {
      buf = taosDecodeBinary(buf, (void**)&data.varmeta.offset, pBlock->info.rows * sizeof(int32_t));
    } else {
      buf = taosDecodeBinary(buf, (void**)&data.nullbitmap, BitmapLen(pBlock->info.rows));
    }
    if (buf == NULL) {
      uError("failed to decode null bitmap/offset, type:%d", data.info.type);
      goto _error;
    }

    int32_t len = 0;
    buf = taosDecodeFixedI32(buf, &len);
    buf = taosDecodeBinary(buf, (void**)&data.pData, len);
    if (buf == NULL) {
      uError("failed to decode data, type:%d", data.info.type);
      goto _error;
    }
    if (IS_VAR_DATA_TYPE(data.info.type)) {
      data.varmeta.length = len;
      data.varmeta.allocLen = len;
    }

    void* px = taosArrayPush(pBlock->pDataBlock, &data);
    if (px == NULL) {
      return NULL;
    }
  }

  return (void*)buf;
_error:
  for (int32_t i = 0; i < sz; ++i) {
    SColumnInfoData* pColInfoData = (SColumnInfoData*)taosArrayGet(pBlock->pDataBlock, i);
    if (pColInfoData == NULL) {
      break;
    }
    colDataDestroy(pColInfoData);
  }
  return NULL;
}

static bool blockDecodeRead(const uint8_t** ppCursor, const uint8_t* pEnd, void* pValue, int64_t bytes) {
  if (bytes < 0 || bytes > pEnd - *ppCursor) {
    return false;
  }
  if (bytes > 0 && pValue != NULL) {
    (void)memcpy(pValue, *ppCursor, bytes);
  }
  *ppCursor += bytes;
  return true;
}

static bool blockDecodeU64(const uint8_t** ppCursor, const uint8_t* pEnd, uint64_t* pValue) {
  if (pEnd - *ppCursor < (int64_t)sizeof(*pValue)) {
    return false;
  }
  *ppCursor = taosDecodeFixedU64(*ppCursor, pValue);
  return true;
}

static bool blockDecodeI64(const uint8_t** ppCursor, const uint8_t* pEnd, int64_t* pValue) {
  if (pEnd - *ppCursor < (int64_t)sizeof(*pValue)) {
    return false;
  }
  *ppCursor = taosDecodeFixedI64(*ppCursor, pValue);
  return true;
}

static bool blockDecodeI32(const uint8_t** ppCursor, const uint8_t* pEnd, int32_t* pValue) {
  if (pEnd - *ppCursor < (int64_t)sizeof(*pValue)) {
    return false;
  }
  *ppCursor = taosDecodeFixedI32(*ppCursor, pValue);
  return true;
}

static bool blockDecodeI16(const uint8_t** ppCursor, const uint8_t* pEnd, int16_t* pValue) {
  if (pEnd - *ppCursor < (int64_t)sizeof(*pValue)) {
    return false;
  }
  *ppCursor = taosDecodeFixedI16(*ppCursor, pValue);
  return true;
}

static bool blockDecodeI8(const uint8_t** ppCursor, const uint8_t* pEnd, int8_t* pValue) {
  if (pEnd - *ppCursor < (int64_t)sizeof(*pValue)) {
    return false;
  }
  *ppCursor = taosDecodeFixedI8(*ppCursor, pValue);
  return true;
}

static bool blockDecodeBool(const uint8_t** ppCursor, const uint8_t* pEnd, bool* pValue) {
  if (pEnd - *ppCursor < (int64_t)sizeof(int8_t)) {
    return false;
  }
  *ppCursor = taosDecodeFixedBool(*ppCursor, pValue);
  return true;
}

static int32_t blockCompareOffsets(const void* pLeft, const void* pRight) {
  int32_t left = *(const int32_t*)pLeft;
  int32_t right = *(const int32_t*)pRight;
  return (left > right) - (left < right);
}

static int32_t blockValidateVarOffsets(SColumnInfoData* pData, int32_t rows, const uint8_t* pPayload,
                                        int32_t dataLen) {
  int32_t recordEnd = dataLen;
  int32_t row = rows - 1;
  for (; row >= 0; --row) {
    int32_t offset = pData->varmeta.offset[row];
    if (offset == -1) {
      continue;
    }
    if (offset < 0 || offset >= dataLen) {
      return TSDB_CODE_MSG_DECODE_ERROR;
    }
    if (offset > recordEnd) {
      break;
    }
    if (offset == recordEnd) {
      pData->reassigned = true;
      continue;
    }
    int64_t recordLen = blockDataVarRecordLen(pData->info.type, (const char*)pPayload + offset,
                                              recordEnd - offset);
    if (recordLen <= 0 || offset + recordLen > recordEnd) {
      return TSDB_CODE_MSG_DECODE_ERROR;
    }
    recordEnd = offset;
  }
  if (row < 0) {
    return TSDB_CODE_SUCCESS;
  }

  int32_t* sortedOffsets = taosMemoryMalloc((int64_t)rows * sizeof(int32_t));
  if (sortedOffsets == NULL && rows > 0) {
    return terrno;
  }

  int32_t count = 0;
  for (int32_t row = 0; row < rows; ++row) {
    int32_t offset = pData->varmeta.offset[row];
    if (offset == -1) {
      continue;
    }
    if (offset < 0 || offset >= dataLen) {
      taosMemoryFree(sortedOffsets);
      return TSDB_CODE_MSG_DECODE_ERROR;
    }
    sortedOffsets[count++] = offset;
  }

  if (count > 1) {
    taosSort(sortedOffsets, count, sizeof(int32_t), blockCompareOffsets);
  }
  for (int32_t index = 0; index < count; ++index) {
    int32_t offset = sortedOffsets[index];
    if (index > 0 && offset == sortedOffsets[index - 1]) {
      pData->reassigned = true;
      continue;
    }
    int32_t next = index + 1;
    while (next < count && sortedOffsets[next] == offset) {
      ++next;
    }
    int32_t recordEnd = next < count ? sortedOffsets[next] : dataLen;
    int64_t recordLen = blockDataVarRecordLen(pData->info.type, (const char*)pPayload + offset,
                                              recordEnd - offset);
    if (recordLen <= 0 || offset + recordLen > recordEnd) {
      taosMemoryFree(sortedOffsets);
      return TSDB_CODE_MSG_DECODE_ERROR;
    }
  }

  taosMemoryFree(sortedOffsets);
  return TSDB_CODE_SUCCESS;
}

int32_t tDecodeDataBlockBounded(const void* buf, int32_t bufLen, SSDataBlock* pBlock, int32_t* pConsumed) {
  enum { BLOCK_BITMAP_PAD_BITS = CHAR_BIT - 1 };

  if (buf == NULL || bufLen < 0 || pBlock == NULL || pConsumed == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  *pConsumed = 0;
  if (pBlock->pDataBlock != NULL || pBlock->pBlockAgg != NULL || pBlock->pBlockAggBuf != NULL ||
      (IS_VAR_DATA_TYPE(pBlock->info.pks[0].type) && pBlock->info.pks[0].pData != NULL) ||
      (IS_VAR_DATA_TYPE(pBlock->info.pks[1].type) && pBlock->info.pks[1].pData != NULL)) {
    return TSDB_CODE_INVALID_PARA;
  }

  const uint8_t* pStart = buf;
  const uint8_t* pCursor = pStart;
  const uint8_t* pEnd = pStart + bufLen;
  SDataBlockInfo decodedInfo = {0};
  int16_t        numOfCols = 0;
  int32_t        sz = 0;
  int64_t        tbUid = 0;
  if (!blockDecodeI64(&pCursor, pEnd, &tbUid) ||
      !blockDecodeI16(&pCursor, pEnd, &numOfCols) ||
      !blockDecodeI16(&pCursor, pEnd, &decodedInfo.hasVarCol) ||
      !blockDecodeI64(&pCursor, pEnd, &decodedInfo.rows) ||
      !blockDecodeI32(&pCursor, pEnd, &sz) || decodedInfo.rows < 0 ||
      decodedInfo.rows > INT32_MAX - BLOCK_BITMAP_PAD_BITS || sz < 0 || sz > TSDB_MAX_COLUMNS ||
      numOfCols != sz) {
    return TSDB_CODE_MSG_DECODE_ERROR;
  }
  decodedInfo.id.uid = (uint64_t)tbUid;
  pBlock->info = decodedInfo;

  pBlock->pDataBlock = taosArrayInit(sz, sizeof(SColumnInfoData));
  if (pBlock->pDataBlock == NULL) {
    return terrno;
  }

  int32_t code = TSDB_CODE_SUCCESS;
  for (int32_t i = 0; i < sz; ++i) {
    SColumnInfoData data = {0};
    if (!blockDecodeI16(&pCursor, pEnd, &data.info.colId) ||
        !blockDecodeI8(&pCursor, pEnd, &data.info.type) ||
        !blockDecodeI32(&pCursor, pEnd, &data.info.bytes) ||
        !blockDecodeBool(&pCursor, pEnd, &data.hasNull) ||
        data.info.type < TSDB_DATA_TYPE_NULL || data.info.type >= TSDB_DATA_TYPE_MAX || data.info.bytes < 0) {
      code = TSDB_CODE_MSG_DECODE_ERROR;
      goto _error;
    }

    bool    isVarType = IS_VAR_DATA_TYPE(data.info.type);
    int64_t metaBytes = isVarType ? pBlock->info.rows * (int64_t)sizeof(int32_t)
                                  : ((pBlock->info.rows + BLOCK_BITMAP_PAD_BITS) >> 3);
    void**  ppMeta = isVarType ? (void**)&data.varmeta.offset : (void**)&data.nullbitmap;
    if (metaBytes < 0 || metaBytes > pEnd - pCursor) {
      code = TSDB_CODE_MSG_DECODE_ERROR;
      goto _column_error;
    }
    if (metaBytes > 0) {
      *ppMeta = taosMemoryMalloc(metaBytes);
      if (*ppMeta == NULL) {
        code = terrno;
        goto _column_error;
      }
    }
    if (!blockDecodeRead(&pCursor, pEnd, *ppMeta, metaBytes)) {
      code = TSDB_CODE_MSG_DECODE_ERROR;
      goto _column_error;
    }

    int32_t dataLen = 0;
    if (!blockDecodeI32(&pCursor, pEnd, &dataLen) || dataLen < 0 || dataLen > pEnd - pCursor) {
      code = TSDB_CODE_MSG_DECODE_ERROR;
      goto _column_error;
    }
    if (!isVarType) {
      int64_t expected = data.info.type == TSDB_DATA_TYPE_NULL ? 0 : pBlock->info.rows * (int64_t)data.info.bytes;
      if ((data.info.type == TSDB_DATA_TYPE_NULL
               ? data.info.bytes != CHAR_BYTES && data.info.bytes != tDataTypes[data.info.type].bytes
               : data.info.bytes != tDataTypes[data.info.type].bytes) ||
          dataLen != expected) {
        code = TSDB_CODE_MSG_DECODE_ERROR;
        goto _column_error;
      }
    } else {
      code = blockValidateVarOffsets(&data, (int32_t)pBlock->info.rows, pCursor, dataLen);
      if (code != TSDB_CODE_SUCCESS) {
        goto _column_error;
      }
      data.varmeta.length = dataLen;
      data.varmeta.allocLen = dataLen;
    }
    if (dataLen > 0) {
      data.pData = taosMemoryMalloc(dataLen);
      if (data.pData == NULL) {
        code = terrno;
        goto _column_error;
      }
    }
    if (!blockDecodeRead(&pCursor, pEnd, data.pData, dataLen)) {
      code = TSDB_CODE_MSG_DECODE_ERROR;
      goto _column_error;
    }
    if (taosArrayPush(pBlock->pDataBlock, &data) == NULL) {
      code = terrno;
      goto _column_error;
    }
    continue;

_column_error:
    colDataDestroy(&data);
    goto _error;
  }

  pBlock->info.capacity = pBlock->info.rows;
  *pConsumed = (int32_t)(pCursor - pStart);
  return TSDB_CODE_SUCCESS;

_error:
  blockDataFreeRes(pBlock);
  return code;
}

static int32_t formatTimestamp(char* buf, size_t cap, int64_t val, int precision) {
  time_t  tt;
  int32_t ms = 0;
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  if (precision == TSDB_TIME_PRECISION_NANO) {
    tt = (time_t)(val / 1000000000);
    ms = val % 1000000000;
  } else if (precision == TSDB_TIME_PRECISION_MICRO) {
    tt = (time_t)(val / 1000000);
    ms = val % 1000000;
  } else {
    tt = (time_t)(val / 1000);
    ms = val % 1000;
  }

  if (tt <= 0 && ms < 0) {
    tt--;
    if (precision == TSDB_TIME_PRECISION_NANO) {
      ms += 1000000000;
    } else if (precision == TSDB_TIME_PRECISION_MICRO) {
      ms += 1000000;
    } else {
      ms += 1000;
    }
  }
  struct tm ptm = {0};
  if (taosLocalTime(&tt, &ptm, buf, cap, NULL) == NULL) {
    code = TSDB_CODE_INTERNAL_ERROR;
    TSDB_CHECK_CODE(code, lino, _end);
  }

  size_t pos = taosStrfTime(buf, cap, "%Y-%m-%d %H:%M:%S", &ptm);
  if (pos == 0) {
    code = TSDB_CODE_OUT_OF_BUFFER;
    TSDB_CHECK_CODE(code, lino, _end);
  }
  int32_t nwritten = 0;
  if (precision == TSDB_TIME_PRECISION_NANO) {
    nwritten = snprintf(buf + pos, cap - pos, ".%09d", ms);
  } else if (precision == TSDB_TIME_PRECISION_MICRO) {
    nwritten = snprintf(buf + pos, cap - pos, ".%06d", ms);
  } else {
    nwritten = snprintf(buf + pos, cap - pos, ".%03d", ms);
  }

  if (nwritten >= cap - pos) {
    code = TSDB_CODE_OUT_OF_BUFFER;
    TSDB_CHECK_CODE(code, lino, _end);
  }

_end:
  if (code != TSDB_CODE_SUCCESS) {
    uError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

// for debug
int32_t dumpBlockData(SSDataBlock* pDataBlock, const char* flag, char** pDataBuf, const char* taskIdStr, int64_t qId, void *charsetCxt) {
  int32_t lino = 0;
  int32_t size = 2048 * 1024;
  int32_t code = 0;
  char*   dumpBuf = NULL;
  char    pBuf[TD_TIME_STR_LEN] = {0};
  int32_t rows = pDataBlock->info.rows;
  int32_t len = 0;

  dumpBuf = taosMemoryCalloc(size, 1);
  if (dumpBuf == NULL) {
    return terrno;
  }

  int32_t colNum = taosArrayGetSize(pDataBlock->pDataBlock);
  len += tsnprintf(dumpBuf + len, size - len,
                  "%" PRIx64 " %s %s|child id %d|group id:%" PRIx64 "|uid:%" PRId64 "|rows:%" PRId64
                  "|version:%" PRIu64 "|cal start:%" PRIu64 "|cal end:%" PRIu64 "|tbl:%s\n",
                  qId, taskIdStr, flag, pDataBlock->info.childId,
                  pDataBlock->info.id.groupId, pDataBlock->info.id.uid, pDataBlock->info.rows, pDataBlock->info.version,
                  pDataBlock->info.calWin.skey, pDataBlock->info.calWin.ekey, pDataBlock->info.parTbName);
  if (len >= size - 1) {
    goto _exit;
  }

  for (int32_t j = 0; j < rows; j++) {
    len += snprintf(dumpBuf + len, size - len, "%" PRIx64 " %s|", qId, flag);
    if (len >= size - 1) {
      goto _exit;
    }

    for (int32_t k = 0; k < colNum; k++) {
      SColumnInfoData* pColInfoData = taosArrayGet(pDataBlock->pDataBlock, k);
      if (pColInfoData == NULL) {
        code = terrno;
        lino = __LINE__;
        goto _exit;
      }

      if (colDataIsNull(pColInfoData, rows, j, NULL) || !pColInfoData->pData) {
        len += snprintf(dumpBuf + len, size - len, " %15s |", "NULL");
        if (len >= size - 1) goto _exit;
        continue;
      }

      void* var = colDataGetData(pColInfoData, j);
      switch (pColInfoData->info.type) {
        case TSDB_DATA_TYPE_TIMESTAMP:
          memset(pBuf, 0, sizeof(pBuf));
          code = formatTimestamp(pBuf, sizeof(pBuf), *(uint64_t*)var, pColInfoData->info.precision);
          // uDebug("timestamp precision:%d, val:%"PRIu64, pColInfoData->info.precision, *(uint64_t*)var);
          if (code != TSDB_CODE_SUCCESS) {
            TAOS_UNUSED(snprintf(pBuf, sizeof(pBuf), "NaN"));
          }
          len += snprintf(dumpBuf + len, size - len, " %25s |", pBuf);
          if (len >= size - 1) goto _exit;
          break;
        case TSDB_DATA_TYPE_TINYINT:
          len += snprintf(dumpBuf + len, size - len, " %15d |", *(int8_t*)var);
          if (len >= size - 1) goto _exit;
          break;
        case TSDB_DATA_TYPE_UTINYINT:
          len += snprintf(dumpBuf + len, size - len, " %15d |", *(uint8_t*)var);
          if (len >= size - 1) goto _exit;
          break;
        case TSDB_DATA_TYPE_SMALLINT:
          len += snprintf(dumpBuf + len, size - len, " %15d |", *(int16_t*)var);
          if (len >= size - 1) goto _exit;
          break;
        case TSDB_DATA_TYPE_USMALLINT:
          len += snprintf(dumpBuf + len, size - len, " %15d |", *(uint16_t*)var);
          if (len >= size - 1) goto _exit;
          break;
        case TSDB_DATA_TYPE_INT:
          len += snprintf(dumpBuf + len, size - len, " %15d |", *(int32_t*)var);
          if (len >= size - 1) goto _exit;
          break;
        case TSDB_DATA_TYPE_UINT:
          len += snprintf(dumpBuf + len, size - len, " %15u |", *(uint32_t*)var);
          if (len >= size - 1) goto _exit;
          break;
        case TSDB_DATA_TYPE_BIGINT:
          len += snprintf(dumpBuf + len, size - len, " %15" PRId64 " |", *(int64_t*)var);
          if (len >= size - 1) goto _exit;
          break;
        case TSDB_DATA_TYPE_UBIGINT:
          len += snprintf(dumpBuf + len, size - len, " %15" PRIu64 " |", *(uint64_t*)var);
          if (len >= size - 1) goto _exit;
          break;
        case TSDB_DATA_TYPE_FLOAT:
          len += snprintf(dumpBuf + len, size - len, " %15f |", *(float*)var);
          if (len >= size - 1) goto _exit;
          break;
        case TSDB_DATA_TYPE_DOUBLE:
          len += snprintf(dumpBuf + len, size - len, " %15f |", *(double*)var);
          if (len >= size - 1) goto _exit;
          break;
        case TSDB_DATA_TYPE_BOOL:
          len += snprintf(dumpBuf + len, size - len, " %15d |", *(bool*)var);
          if (len >= size - 1) goto _exit;
          break;
        case TSDB_DATA_TYPE_VARCHAR:
        case TSDB_DATA_TYPE_VARBINARY:
        case TSDB_DATA_TYPE_GEOMETRY: {
          memset(pBuf, 0, sizeof(pBuf));
          char*   pData = colDataGetVarData(pColInfoData, j);
          int32_t dataSize = TMIN(sizeof(pBuf), varDataLen(pData));
          dataSize = TMIN(dataSize, 50);
          memcpy(pBuf, varDataVal(pData), dataSize);
          len += snprintf(dumpBuf + len, size - len, " %15s |", pBuf);
          if (len >= size - 1) goto _exit;
        } break;
        case TSDB_DATA_TYPE_NCHAR: {
          char*   pData = colDataGetVarData(pColInfoData, j);
          int32_t dataSize = TMIN(sizeof(pBuf), varDataLen(pData));
          memset(pBuf, 0, sizeof(pBuf));
          if (charsetCxt == NULL) { code = TSDB_CODE_CHARSET_CONVERT_ERROR; goto _exit; }
          code = taosUcs4ToMbs((TdUcs4*)varDataVal(pData),
                                                 dataSize, pBuf, charsetCxt);
          if (code < 0) {
            uError("func %s failed to convert to ucs charset since %s", __func__, tstrerror(code));
            lino = __LINE__;
            goto _exit;
          } else {  // reset the length value
            code = TSDB_CODE_SUCCESS;
          }
          len += snprintf(dumpBuf + len, size - len, " %15s |", pBuf);
          if (len >= size - 1) goto _exit;
        } break;
        case TSDB_DATA_TYPE_MEDIUMBLOB:
        case TSDB_DATA_TYPE_BLOB: {
          memset(pBuf, 0, sizeof(pBuf));
          char*   pData = colDataGetVarData(pColInfoData, j);
          int32_t dataSize = TMIN(sizeof(pBuf), blobDataLen(pData));
          dataSize = TMIN(dataSize, 50);
          memcpy(pBuf, blobDataVal(pData), dataSize);
          len += snprintf(dumpBuf + len, size - len, " %15s |", pBuf);
          if (len >= size - 1) goto _exit;
          break;
        }
      }
    }
    len += snprintf(dumpBuf + len, size - len, "%d\n", j);
    if (len >= size - 1) goto _exit;
  }
  len += snprintf(dumpBuf + len, size - len, "%s |end\n", flag);

_exit:
  if (code == TSDB_CODE_SUCCESS) {
    *pDataBuf = dumpBuf;
    dumpBuf = NULL;
  } else {
    uError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
    if (dumpBuf) {
      taosMemoryFree(dumpBuf);
    }
  }
  return code;
}

int32_t buildSubmitReqFromDataBlock(SSubmitReq2** ppReq, const SSDataBlock* pDataBlock, const STSchema* pTSchema,
                                    int64_t uid, int32_t vgId, tb_uid_t suid) {
  SSubmitReq2* pReq = *ppReq;
  SArray*      pVals = NULL;
  int32_t      sz = 1;
  int32_t      code = 0;
  *ppReq = NULL;
  terrno = 0;

  if (NULL == pReq) {
    if (!(pReq = taosMemoryCalloc(1, sizeof(SSubmitReq2)))) {
      code = terrno;
      goto _end;
    }

    if (!(pReq->aSubmitTbData = taosArrayInit(1, sizeof(SSubmitTbData)))) {
      code = terrno;
      goto _end;
    }
  }

  for (int32_t i = 0; i < sz; ++i) {
    int32_t colNum = taosArrayGetSize(pDataBlock->pDataBlock);
    int32_t rows = pDataBlock->info.rows;

    if (colNum <= 1) {  // invalid if only with TS col
      continue;
    }

    // the rsma result should has the same column number with schema.
    if (colNum != pTSchema->numOfCols) {
      uError("colNum %d is not equal to numOfCols %d", colNum, pTSchema->numOfCols);
      code = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
      goto _end;
    }

    SSubmitTbData tbData = {0};

    if (!(tbData.aRowP = taosArrayInit(rows, sizeof(SRow*)))) {
      code = terrno;
      goto _end;
    }

    tbData.suid = suid;
    tbData.uid = uid;
    tbData.sver = pTSchema->version;

    if (!pVals && !(pVals = taosArrayInit(colNum, sizeof(SColVal)))) {
      code = terrno;
      taosArrayDestroy(tbData.aRowP);
      goto _end;
    }

    for (int32_t j = 0; j < rows; ++j) {  // iterate by row

      taosArrayClear(pVals);

      bool    isStartKey = false;
      int32_t offset = 0;
      for (int32_t k = 0; k < colNum; ++k) {  // iterate by column
        SColumnInfoData* pColInfoData = taosArrayGet(pDataBlock->pDataBlock, k);
        if (pColInfoData == NULL) {
          return terrno;
        }

        const STColumn* pCol = &pTSchema->columns[k];
        void*           var = POINTER_SHIFT(pColInfoData->pData, j * pColInfoData->info.bytes);

        switch (pColInfoData->info.type) {
          case TSDB_DATA_TYPE_TIMESTAMP:
            if (pColInfoData->info.type != pCol->type) {
              uError("colType:%d mismatch with sechma colType:%d", pColInfoData->info.type, pCol->type);
              terrno = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
              return terrno;
            }
            if (!isStartKey) {
              isStartKey = true;
              if (PRIMARYKEY_TIMESTAMP_COL_ID != pCol->colId) {
                uError("the first timestamp colId %d is not primary colId", pCol->colId);
                terrno = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
                return terrno;
              }
              SValue val = {.type = pCol->type};
              VALUE_SET_TRIVIAL_DATUM(&val, *(TSKEY*)var);
              SColVal cv = COL_VAL_VALUE(pCol->colId, val);
              void*   px = taosArrayPush(pVals, &cv);
              if (px == NULL) {
                return terrno;
              }

            } else if (colDataIsNull_s(pColInfoData, j)) {
              SColVal cv = COL_VAL_NULL(pCol->colId, pCol->type);
              void*   px = taosArrayPush(pVals, &cv);
              if (px == NULL) {
                return terrno;
              }
            } else {
              SValue val = {.type = pCol->type};
              VALUE_SET_TRIVIAL_DATUM(&val, *(int64_t*)var);
              SColVal cv = COL_VAL_VALUE(pCol->colId, val);
              void*   px = taosArrayPush(pVals, &cv);
              if (px == NULL) {
                return terrno;
              }
            }
            break;
          case TSDB_DATA_TYPE_NCHAR:
          case TSDB_DATA_TYPE_VARBINARY:
          case TSDB_DATA_TYPE_VARCHAR: {  // TSDB_DATA_TYPE_BINARY
            if (pColInfoData->info.type != pCol->type) {
              uError("colType:%d mismatch with sechma colType:%d", pColInfoData->info.type, pCol->type);
              terrno = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
              return terrno;
            }
            if (colDataIsNull_s(pColInfoData, j)) {
              SColVal cv = COL_VAL_NULL(pCol->colId, pCol->type);
              void*   px = taosArrayPush(pVals, &cv);
              if (px == NULL) {
                goto _end;
              }
            } else {
              void*   data = colDataGetVarData(pColInfoData, j);
              SValue  sv = (SValue){.type = pCol->type,
                                    .nData = varDataLen(data),
                                    .pData = (uint8_t*)varDataVal(data)};  // address copy, no value
              SColVal cv = COL_VAL_VALUE(pCol->colId, sv);
              void*   px = taosArrayPush(pVals, &cv);
              if (px == NULL) {
                code = terrno;
                goto _end;
              }
            }
            break;
          }
          case TSDB_DATA_TYPE_DECIMAL:
          case TSDB_DATA_TYPE_MEDIUMBLOB:
          case TSDB_DATA_TYPE_BLOB:
            uError("the column type %" PRIi16 " is defined but not implemented yet", pColInfoData->info.type);
            terrno = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
            return terrno;
            break;
          case TSDB_DATA_TYPE_JSON:
            uError("the column type %" PRIi16 " is defined but not implemented yet", pColInfoData->info.type);
            terrno = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
            return terrno;
            break;
          default:
            if (pColInfoData->info.type < TSDB_DATA_TYPE_MAX && pColInfoData->info.type > TSDB_DATA_TYPE_NULL) {
              if (colDataIsNull_s(pColInfoData, j)) {
                SColVal cv = COL_VAL_NULL(pCol->colId, pCol->type);  // should use pCol->type
                void*   px = taosArrayPush(pVals, &cv);
                if (px == NULL) {
                  goto _end;
                }
              } else {
                SValue sv = {.type = pCol->type};
                if (pCol->type == pColInfoData->info.type) {
                  valueSetDatum(&sv, sv.type, var, tDataTypes[pCol->type].bytes);
                } else {
                  /**
                   *  1. sum/avg would convert to int64_t/uint64_t/double during aggregation
                   *  2. below conversion may lead to overflow or loss, the app should select the right data type.
                   */
                  char tv[DATUM_MAX_SIZE] = {0};
                  if (pColInfoData->info.type == TSDB_DATA_TYPE_FLOAT) {
                    float v = 0;
                    GET_TYPED_DATA(v, float, pColInfoData->info.type, var,
                                   typeGetTypeModFromColInfo(&pColInfoData->info));
                    SET_TYPED_DATA(&tv, pCol->type, v);
                  } else if (pColInfoData->info.type == TSDB_DATA_TYPE_DOUBLE) {
                    double v = 0;
                    GET_TYPED_DATA(v, double, pColInfoData->info.type, var,
                                   typeGetTypeModFromColInfo(&pColInfoData->info));
                    SET_TYPED_DATA(&tv, pCol->type, v);
                  } else if (IS_SIGNED_NUMERIC_TYPE(pColInfoData->info.type)) {
                    int64_t v = 0;
                    GET_TYPED_DATA(v, int64_t, pColInfoData->info.type, var,
                                   typeGetTypeModFromColInfo(&pColInfoData->info));
                    SET_TYPED_DATA(&tv, pCol->type, v);
                  } else {
                    uint64_t v = 0;
                    GET_TYPED_DATA(v, uint64_t, pColInfoData->info.type, var,
                                   typeGetTypeModFromColInfo(&pColInfoData->info));
                    SET_TYPED_DATA(&tv, pCol->type, v);
                  }
                  valueSetDatum(&sv, sv.type, tv, tDataTypes[pCol->type].bytes);
                }
                SColVal cv = COL_VAL_VALUE(pCol->colId, sv);
                void*   px = taosArrayPush(pVals, &cv);
                if (px == NULL) {
                  code = terrno;
                  goto _end;
                }
              }
            } else {
              uError("the column type %" PRIi16 " is undefined\n", pColInfoData->info.type);
              terrno = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
              return terrno;
            }
            break;
        }
      }
      SRow*             pRow = NULL;
      SRowBuildScanInfo sinfo = {0};
      if ((code = tRowBuild(pVals, pTSchema, &pRow, &sinfo)) < 0) {
        tDestroySubmitTbData(&tbData, TSDB_MSG_FLG_ENCODE);
        goto _end;
      }

      void* px = taosArrayPush(tbData.aRowP, &pRow);
      if (px == NULL) {
        code = terrno;
        goto _end;
      }
    }

    void* px = taosArrayPush(pReq->aSubmitTbData, &tbData);
    if (px == NULL) {
      code = terrno;
      goto _end;
    }
  }

_end:
  taosArrayDestroy(pVals);
  if (code != 0) {
    if (pReq) {
      tDestroySubmitReq(pReq, TSDB_MSG_FLG_ENCODE);
      taosMemoryFreeClear(pReq);
    }
  } else {
    *ppReq = pReq;
  }

  return code;
}

// Construct the child table name in the form of <ctbName>_<stbName>_<groupId> and store it in `ctbName`.
int32_t buildCtbNameAddGroupId(const char* stbName, char* ctbName, uint64_t groupId, size_t cap) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  char    tmp[TSDB_TABLE_NAME_LEN] = {0};

  if (ctbName == NULL || cap < TSDB_TABLE_NAME_LEN) {
    code = TSDB_CODE_INTERNAL_ERROR;
    TSDB_CHECK_CODE(code, lino, _end);
  }

  if (stbName == NULL) {
    snprintf(tmp, TSDB_TABLE_NAME_LEN, "_%" PRIu64, groupId);
  } else {
    int32_t i = strlen(stbName) - 1;
    for (; i >= 0; i--) {
      if (stbName[i] == '.') {
        break;
      }
    }
    snprintf(tmp, TSDB_TABLE_NAME_LEN, "_%s_%" PRIu64, stbName + i + 1, groupId);
  }

  ctbName[cap - strlen(tmp) - 1] = 0;  // put stbname + groupId to the end
  size_t prefixLen = strlen(ctbName);
  ctbName = strncat(ctbName, tmp, cap - prefixLen - 1);

  for (char* p = ctbName; *p; ++p) {
    if (*p == '.') *p = '_';
  }

_end:
  if (code != TSDB_CODE_SUCCESS) {
    uError("%s failed at line %d since %s, ctbName:%s", __func__, lino, tstrerror(code), ctbName);
  }
  return code;
}

// auto stream subtable name starts with 't_', followed by the first segment of MD5 digest for group vals.
// the total length is fixed to be 34 bytes.
bool isAutoTableName(char* ctbName) { return (strlen(ctbName) == 34 && ctbName[0] == 't' && ctbName[1] == '_'); }

bool alreadyAddGroupId(char* ctbName, int64_t groupId) {
  char tmp[64] = {0};
  snprintf(tmp, sizeof(tmp), "%" PRIu64, groupId);
  size_t len1 = strlen(ctbName);
  size_t len2 = strlen(tmp);
  if (len1 < len2) return false;
  return memcmp(ctbName + len1 - len2, tmp, len2) == 0;
}

int32_t buildCtbNameByGroupId(const char* stbFullName, uint64_t groupId, char** pName) {
  QRY_PARAM_CHECK(pName);

  char* pBuf = taosMemoryCalloc(1, TSDB_TABLE_NAME_LEN + 1);
  if (!pBuf) {
    return terrno;
  }

  int32_t code = buildCtbNameByGroupIdImpl(stbFullName, groupId, pBuf);
  if (code != TSDB_CODE_SUCCESS) {
    taosMemoryFree(pBuf);
  } else {
    *pName = pBuf;
  }

  return code;
}

int32_t buildCtbNameByGroupIdImpl(const char* stbFullName, uint64_t groupId, char* cname) {
  if (stbFullName[0] == 0) {
    return TSDB_CODE_INVALID_PARA;
  }

  SArray* tags = taosArrayInit(0, sizeof(SSmlKv));
  if (tags == NULL) {
    return terrno;
  }

  if (cname == NULL) {
    taosArrayDestroy(tags);
    return TSDB_CODE_INVALID_PARA;
  }

  int8_t      type = TSDB_DATA_TYPE_UBIGINT;
  const char* name = "group_id";
  int32_t     len = strlen(name);

  SSmlKv pTag = {.key = name, .keyLen = len, .type = type, .u = groupId, .length = sizeof(uint64_t)};
  void*  px = taosArrayPush(tags, &pTag);
  if (px == NULL) {
    return terrno;
  }

  RandTableName rname = {
      .tags = tags, .stbFullName = stbFullName, .stbFullNameLen = strlen(stbFullName), .ctbShortName = cname};

  int32_t code = buildChildTableName(&rname);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }

  taosArrayDestroy(tags);
  if ((rname.ctbShortName && rname.ctbShortName[0]) == 0) {
    return TSDB_CODE_INVALID_PARA;
  }

  return code;
}

int32_t buildSinkDestTableName(char* parTbName, const char* stbFullName, uint64_t gid, bool newSubTableRule,
                               char** dstTableName) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;

  if (parTbName[0]) {
    if (newSubTableRule && !isAutoTableName(parTbName) && !alreadyAddGroupId(parTbName, gid) && gid != 0 &&
        stbFullName) {
      *dstTableName = taosMemoryCalloc(1, TSDB_TABLE_NAME_LEN);
      TSDB_CHECK_NULL(*dstTableName, code, lino, _end, terrno);

      tstrncpy(*dstTableName, parTbName, TSDB_TABLE_NAME_LEN);
      code = buildCtbNameAddGroupId(stbFullName, *dstTableName, gid, TSDB_TABLE_NAME_LEN);
      TSDB_CHECK_CODE(code, lino, _end);
    } else {
      *dstTableName = taosStrdup(parTbName);
      TSDB_CHECK_NULL(*dstTableName, code, lino, _end, terrno);
    }
  } else {
    code = buildCtbNameByGroupId(stbFullName, gid, dstTableName);
    TSDB_CHECK_CODE(code, lino, _end);
  }

_end:
  return code;
}

static int32_t blockCheckSize(int64_t blockSize) {
  int32_t code = 0;
  if (blockSize <= 0 || blockSize >= INT32_MAX) {
    code = TSDB_CODE_OUT_OF_BUFFER;
    uError("block size:%" PRId64 ", limit %d since %s", blockSize, INT32_MAX, tstrerror(code));
  }
  return code;
}
// return length of encoded data, return -1 if failed
int32_t blockEncodeImpl(const SSDataBlock* pBlock, char* data, size_t dataBuflen, int32_t numOfCols, bool internal) {
  if (pBlock != NULL && pBlock->info.rows > BLOCK_CODEC_MAX_ROWS) {
    uError("block rows:%" PRId64 " exceeds encoded row limit:%d", pBlock->info.rows, BLOCK_CODEC_MAX_ROWS);
    terrno = TSDB_CODE_OUT_OF_BUFFER;
    return -1;
  }
  int32_t code = blockDataCheck(pBlock);
  if (code != TSDB_CODE_SUCCESS) {
    terrno = code;
    return -1;
  }
  int64_t blockSize = 0;

  int32_t dataLen = 0;

  // todo extract method
  int32_t* version = (int32_t*)data;
  *version = BLOCK_VERSION_1;
  data += sizeof(int32_t);

  int32_t* actualLen = (int32_t*)data;
  data += sizeof(int32_t);

  int32_t* rows = (int32_t*)data;
  *rows = pBlock->info.rows;
  data += sizeof(int32_t);
  if (*rows <= 0) {
    uError("Invalid rows %d in block", *rows);
    terrno = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
    return -1;
  }

  int32_t* cols = (int32_t*)data;
  *cols = numOfCols;
  data += sizeof(int32_t);

  // The top bit carries column-info presence; bits 30-29 carry scan phase.
  uint32_t* flagSegment = (uint32_t*)data;
  code = blockEncodeFlagSegment(pBlock, flagSegment);
  if (code != TSDB_CODE_SUCCESS) {
    terrno = code;
    return -1;
  }

  data += sizeof(int32_t);

  uint64_t* groupId = (uint64_t*)data;
  data += sizeof(uint64_t);

  for (int32_t i = 0; i < numOfCols; ++i) {
    SColumnInfoData* pColInfoData = taosArrayGet(pBlock->pDataBlock, i);
    if (pColInfoData == NULL) {
      return -1;
    }

    *((int8_t*)data) = pColInfoData->info.type;
    data += sizeof(int8_t);

    int32_t bytes = pColInfoData->info.bytes;
    *((int32_t*)data) = bytes;
    if (IS_DECIMAL_TYPE(pColInfoData->info.type)) {
      fillBytesForDecimalType((int32_t*)data, pColInfoData->info.type, pColInfoData->info.precision,
                              pColInfoData->info.scale);
    }
    data += sizeof(int32_t);
  }

  int32_t* colSizes = (int32_t*)data;
  data += numOfCols * sizeof(int32_t);

  dataLen = internal ? blockDataGetSerialMetaSizeInternal(numOfCols) : blockDataGetSerialMetaSize(numOfCols);
  blockSize = dataLen;

  int32_t numOfRows = pBlock->info.rows;
  for (int32_t col = 0; col < numOfCols; ++col) {
    SColumnInfoData* pColRes = (SColumnInfoData*)taosArrayGet(pBlock->pDataBlock, col);
    if (pColRes == NULL) {
      return -1;
    }

    // copy the null bitmap
    char* encodedOffsets = data;
    size_t metaSize = 0;
    if (IS_VAR_DATA_TYPE(pColRes->info.type)) {
      metaSize = numOfRows * sizeof(int32_t);
      if (dataLen + metaSize > dataBuflen) goto _exit;
      if (pColRes->varmeta.offset != NULL) {
        memcpy(data, pColRes->varmeta.offset, metaSize);
      } else {
        // A pruned (noData) column stores no offsets; -1 marks every row as NULL.
        memset(data, 0xFF, metaSize);
      }
    } else {
      metaSize = BitmapLen((size_t)numOfRows);
      if (dataLen + metaSize > dataBuflen) goto _exit;
      if (pColRes->nullbitmap != NULL) {
        memcpy(data, pColRes->nullbitmap, metaSize);
      } else if (pColRes->pData != NULL) {
        // No bitmap means the column has no NULLs.
        memset(data, 0, metaSize);
      } else {
        /*
         * A pruned (noData) column has no storage at all: its rows carry no value, so encode
         * every one of them as NULL. Writing the missing bitmap here keeps a scan whose
         * projection was pruned encodable -- the WAL response path serializes the block as-is.
         */
        memset(data, 0xFF, metaSize);
        if ((numOfRows & 7) != 0) {
          ((uint8_t*)data)[metaSize - 1] &= (uint8_t)(0xFFu << (8 - (numOfRows & 7)));
        }
      }
    }

    data += metaSize;
    dataLen += metaSize;
    blockSize += metaSize;
    TAOS_CHECK_GOTO(blockCheckSize(blockSize), NULL, _exit);

    if (pColRes->reassigned && IS_VAR_DATA_TYPE(pColRes->info.type) && NULL != pColRes->pData) {
      colSizes[col] = 0;
      for (int32_t row = 0; row < numOfRows; ++row) {
        int32_t offset = pColRes->varmeta.offset[row];
        if (offset < 0) {
          continue;
        }

        char*   pColData = pColRes->pData + offset;
        int32_t colSize = calcStrBytesByType(pColRes->info.type, pColData);

        memcpy(encodedOffsets + (size_t)row * sizeof(int32_t), &colSizes[col],
               sizeof(int32_t));
        colSizes[col] += colSize;
        dataLen += colSize;
        if (dataLen > dataBuflen) goto _exit;

        blockSize += colSize;
        TAOS_CHECK_GOTO(blockCheckSize(blockSize), NULL, _exit);

        (void)memmove(data, pColData, colSize);
        data += colSize;
      }
    } else {
      colSizes[col] = colDataGetLength(pColRes, numOfRows);
      dataLen += colSizes[col];
      if (dataLen > dataBuflen) goto _exit;

      blockSize += colSizes[col];
      TAOS_CHECK_GOTO(blockCheckSize(blockSize), NULL, _exit);

      if (pColRes->pData != NULL) {
        (void)memmove(data, pColRes->pData, colSizes[col]);
      } else {
        // A pruned (noData) column has no payload; keep the frame deterministic.
        memset(data, 0, colSizes[col]);
      }
      data += colSizes[col];
    }

    // A pruned (noData) column has no bitmap or offsets to inspect, and it is encoded as NULL
    // on purpose; only a column that carries null information can be diagnosed here.
    bool hasNullStorage = IS_VAR_DATA_TYPE(pColRes->info.type) ? (pColRes->varmeta.offset != NULL)
                                                               : (pColRes->nullbitmap != NULL);
    if (colSizes[col] <= 0 && hasNullStorage && !colDataIsNull_s(pColRes, 0) &&
        pColRes->info.type != TSDB_DATA_TYPE_NULL) {
      uWarn("Invalid colSize:%d colIdx:%d colType:%d while encoding block", colSizes[col], col, pColRes->info.type);
      //terrno = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
      //return -1;
    }

    colSizes[col] = htonl(colSizes[col]);
    //    uError("blockEncode col bytes:%d, type:%d, size:%d, htonl size:%d", pColRes->info.bytes, pColRes->info.type,
    //    htonl(colSizes[col]), colSizes[col]);
  }

  bool* blankFill = (bool*)data;
  *blankFill = pBlock->info.blankFill;
  data += sizeof(bool);

  if (internal) {
    uint8_t* scanFlag = (uint8_t*)data;
    *scanFlag = pBlock->info.scanFlag;
    data += sizeof(uint8_t);

    uint64_t* baseGid = (uint64_t*)data;
    *baseGid = pBlock->info.id.baseGId;
    data += sizeof(uint64_t);

    // Slot ids used only for virtual super table scan: each column's slotId here
    // refers to the slot position in virtual super table's datablock.
    for (int32_t i = 0; i < numOfCols; ++i) {
      SColumnInfoData* pColInfoData = taosArrayGet(pBlock->pDataBlock, i);
      if (pColInfoData == NULL) {
        return -1;
      }

      *((int16_t *)data) = pColInfoData->info.slotId;
      data += sizeof(int16_t);
    }
  }

  *actualLen = dataLen;
#ifndef NO_UNALIGNED_ACCESS
  *groupId = pBlock->info.id.groupId;
#else
  taosSetPUInt64Aligned(groupId, &pBlock->info.id.groupId);
#endif
  if (dataLen > dataBuflen) goto _exit;

  return dataLen;

_exit:
  uError("blockEncode dataLen:%d, dataBuflen:%zu", dataLen, dataBuflen);
  terrno = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  return -1;
}

// return length of encoded data, return -1 if failed
int32_t blockEncodeInternal(const SSDataBlock* pBlock, char* data, size_t dataBuflen, int32_t numOfCols) {
  return blockEncodeImpl(pBlock, data, dataBuflen, numOfCols, true);
}


// return length of encoded data, return -1 if failed
int32_t blockEncode(const SSDataBlock* pBlock, char* data, size_t dataBuflen, int32_t numOfCols) {
  return blockEncodeImpl(pBlock, data, dataBuflen, numOfCols, false);
}

static uint32_t blockDecodeColumnLength(int32_t version, int32_t encodedColLen) {
  return version == BLOCK_VERSION_2 ? (uint32_t)encodedColLen : ntohl((uint32_t)encodedColLen);
}

// Does not validate its input: untrusted data is checked by blockValidateEncoding in the *Bounded wrappers before it
// gets here. Add new format checks there, not here, so that there is a single validator to maintain.
static int32_t blockDecodeImpl(SSDataBlock* pBlock, const char* pData, const char** pEndPos, bool internal) {
  const char* pStart = pData;

  int32_t version = *(int32_t*)pStart;
  pStart += sizeof(int32_t);

  // total length sizeof(int32_t)
  int32_t dataLen = *(int32_t*)pStart;
  pStart += sizeof(int32_t);

  // total rows sizeof(int32_t)
  int32_t numOfRows = *(int32_t*)pStart;
  pStart += sizeof(int32_t);
  if (numOfRows <= 0) {
    uError("block decode numOfRows:%d error", numOfRows);
    terrno = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
    return terrno;
  }

  // total columns sizeof(int32_t)
  int32_t numOfCols = *(int32_t*)pStart;
  pStart += sizeof(int32_t);

  // Decode column-info presence and scan phase from the flag segment.
  uint32_t flagSeg = *(uint32_t*)pStart;
  int32_t  hasColumnInfo = blockDecodeHasColumnInfo(flagSeg);
  int32_t phaseCode =
      blockDecodeScanPhase(flagSeg, &pBlock->info.scanPhase);
  if (phaseCode != TSDB_CODE_SUCCESS) {
    terrno = phaseCode;
    return phaseCode;
  }
  pStart += sizeof(int32_t);

  // group id sizeof(uint64_t)
#ifndef NO_UNALIGNED_ACCESS
  pBlock->info.id.groupId = *(uint64_t*)pStart;
#else
  taosSetPUInt64Aligned(&pBlock->info.id.groupId, (uint64_t*)pStart);
#endif
  pStart += sizeof(uint64_t);

  if (pBlock->pDataBlock == NULL) {
    pBlock->pDataBlock = taosArrayInit_s(sizeof(SColumnInfoData), numOfCols);
    if (pBlock->pDataBlock == NULL) {
      return terrno;
    }
  }

  for (int32_t i = 0; i < numOfCols; ++i) {
    SColumnInfoData* pColInfoData = taosArrayGet(pBlock->pDataBlock, i);
    if (pColInfoData == NULL) {
      return terrno;
    }

    pColInfoData->info.type = *(int8_t*)pStart;
    pStart += sizeof(int8_t);

    pColInfoData->info.bytes = *(int32_t*)pStart;
    if (IS_DECIMAL_TYPE(pColInfoData->info.type)) {
      extractDecimalTypeInfoFromBytes(&pColInfoData->info.bytes, &pColInfoData->info.precision,
                                      &pColInfoData->info.scale);
    }
    pStart += sizeof(int32_t);

    if (IS_VAR_DATA_TYPE(pColInfoData->info.type)) {
      pBlock->info.hasVarCol = true;
    }
  }

  int32_t code = blockDataEnsureCapacity(pBlock, numOfRows);
  if (code) {
    return code;
  }

  int32_t* colLen = (int32_t*)pStart;
  pStart += sizeof(int32_t) * numOfCols;

  for (int32_t i = 0; i < numOfCols; ++i) {
    int32_t oneColsLen = blockDecodeColumnLength(version, colLen[i]);
    if (oneColsLen < 0) {
      uError("block decode colLen:%d error, colIdx:%d", oneColsLen, i);
      terrno = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
      return terrno;
    }

    SColumnInfoData* pColInfoData = taosArrayGet(pBlock->pDataBlock, i);
    if (pColInfoData == NULL) {
      return terrno;
    }

    if (IS_VAR_DATA_TYPE(pColInfoData->info.type)) {
      memcpy(pColInfoData->varmeta.offset, pStart, sizeof(int32_t) * numOfRows);
      pStart += sizeof(int32_t) * numOfRows;

      if (oneColsLen > 0 && pColInfoData->varmeta.allocLen < oneColsLen) {
        char* tmp = taosMemoryRealloc(pColInfoData->pData, oneColsLen);
        if (tmp == NULL) {
          return terrno;
        }

        pColInfoData->pData = tmp;
        pColInfoData->varmeta.allocLen = oneColsLen;
      }

      pColInfoData->varmeta.length = oneColsLen;
      if (oneColsLen == 0) {
        memset(pColInfoData->varmeta.offset, -1, sizeof(int32_t) * numOfRows);
      }
    } else {
      memcpy(pColInfoData->nullbitmap, pStart, BitmapLen(numOfRows));
      pStart += BitmapLen(numOfRows);
    }

    // TODO
    // setting this flag to true temporarily so aggregate function on stable will
    // examine NULL value for non-primary key column
    pColInfoData->hasNull = true;

    if (oneColsLen > 0) {
      memcpy(pColInfoData->pData, pStart, oneColsLen);
    } else if (!colDataIsNull_s(pColInfoData, 0) && pColInfoData->info.type != TSDB_DATA_TYPE_NULL) {
      uError("block decode colLen:%d error, colIdx:%d, type:%d", oneColsLen, i, pColInfoData->info.type);
      terrno = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
      return terrno;
    }

    pStart += oneColsLen;
  }

  bool blankFill = *(bool*)pStart;
  pStart += sizeof(bool);

  if (internal && (pStart - pData) < dataLen) {
    pBlock->info.scanFlag = *(uint8_t*)pStart;
    pStart += sizeof(uint8_t);

    pBlock->info.id.baseGId = *(uint64_t*)pStart;
    pStart += sizeof(uint64_t);
  }

  if (internal && (pStart - pData) < dataLen) {
    for (int32_t i = 0; i < numOfCols; ++i) {
      SColumnInfoData* pColInfoData = taosArrayGet(pBlock->pDataBlock, i);
      if (pColInfoData == NULL) {
        return terrno;
      }

      pColInfoData->info.slotId = *(int16_t*)pStart;
      pStart += sizeof(int16_t);
    }
  }

  pBlock->info.dataLoad = 1;
  pBlock->info.rows = numOfRows;
  pBlock->info.blankFill = blankFill;
  if (internal && (pStart - pData != dataLen)) {
    uError("block decode msg len error, pStart:%p, pData:%p, dataLen:%d", pStart, pData, dataLen);
    terrno = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
    return terrno;
  }

  if (pEndPos != NULL) {
    *pEndPos = pStart;
  }

  code = blockDataCheck(pBlock);
  if (code != TSDB_CODE_SUCCESS) {
    terrno = code;
    return code;
  }

  return TSDB_CODE_SUCCESS;
}

int32_t blockDecodeInternal(SSDataBlock* pBlock, const char* pData, const char** pEndPos) {
  return blockDecodeImpl(pBlock, pData, pEndPos, true);
}

static bool blockDecodeReadBounded(const char* pData, size_t dataLen, size_t* pOffset, void* pValue, size_t valueLen) {
  if (pData == NULL || pOffset == NULL || pValue == NULL || *pOffset > dataLen || valueLen > dataLen - *pOffset) {
    return false;
  }

  memcpy(pValue, pData + *pOffset, valueLen);
  *pOffset += valueLen;
  return true;
}

static bool blockDecodeSkipBounded(size_t dataLen, size_t* pOffset, size_t valueLen) {
  if (pOffset == NULL || *pOffset > dataLen || valueLen > dataLen - *pOffset) return false;
  *pOffset += valueLen;
  return true;
}

static bool blockDecodeMultiplyBounded(size_t left, size_t right, size_t* pResult) {
  if (pResult == NULL || (left != 0 && right > SIZE_MAX / left)) return false;
  *pResult = left * right;
  return true;
}

static int32_t blockDecodeInvalidMessage(void) {
  terrno = TSDB_CODE_INVALID_MSG;
  return terrno;
}

static bool blockDecodeLengthFits(size_t remaining, size_t headerLen, uint64_t payloadLen, size_t* pValueLen) {
  if (pValueLen == NULL || headerLen > remaining || payloadLen > remaining - headerLen) return false;
  *pValueLen = headerLen + (size_t)payloadLen;
  return *pValueLen > 0;
}

static bool blockDecodeU32vBounded(const uint8_t* pData, size_t remaining, uint32_t* pValue, size_t* pEncodedLen) {
  if (pData == NULL || pValue == NULL || pEncodedLen == NULL) return false;

  uint32_t value = 0;
  for (size_t i = 0; i < sizeof(uint32_t) + 1 && i < remaining; ++i) {
    uint8_t byte = pData[i];
    if (i == sizeof(uint32_t) && (byte & 0xf0) != 0) return false;
    value |= (uint32_t)(byte & 0x7f) << (7 * i);
    if ((byte & 0x80) == 0) {
      *pValue = value;
      *pEncodedLen = i + 1;
      return true;
    }
  }
  return false;
}

static bool blockValidateJsonTagEntry(const uint8_t* pData, size_t remaining, size_t* pEntryLen) {
  if (pData == NULL || pEntryLen == NULL) return false;

  uint32_t keyLen = 0;
  size_t   keyLenBytes = 0;
  if (!blockDecodeU32vBounded(pData, remaining, &keyLen, &keyLenBytes) || keyLen == 0 ||
      keyLen > remaining - keyLenBytes) {
    return false;
  }
  if (pData[keyLenBytes + keyLen - 1] != 0 || memchr(pData + keyLenBytes, 0, keyLen - 1) != NULL) return false;

  size_t offset = keyLenBytes + keyLen;
  if (offset >= remaining) return false;
  int8_t type = (int8_t)pData[offset++];
  if (type != TSDB_DATA_TYPE_NULL && type != TSDB_DATA_TYPE_BOOL && type != TSDB_DATA_TYPE_DOUBLE &&
      type != TSDB_DATA_TYPE_NCHAR) {
    return false;
  }

  if (IS_VAR_DATA_TYPE(type)) {
    uint32_t valueLen = 0;
    size_t   valueLenBytes = 0;
    if (!blockDecodeU32vBounded(pData + offset, remaining - offset, &valueLen, &valueLenBytes) ||
        valueLen > remaining - offset - valueLenBytes) {
      return false;
    }
    offset += valueLenBytes + valueLen;
  } else {
    int32_t valueLen = tDataTypes[type].bytes;
    if (valueLen < 0 || (size_t)valueLen > remaining - offset) return false;
    offset += (size_t)valueLen;
  }

  *pEntryLen = offset;
  return true;
}

static bool blockValidateJsonValue(const char* pData, size_t remaining, size_t* pValueLen) {
  if (pData == NULL || pValueLen == NULL || remaining < CHAR_BYTES) return false;

  int8_t type = TSDB_DATA_TYPE_NULL;
  memcpy(&type, pData, sizeof(type));
  if (type == TSDB_DATA_TYPE_NULL) {
    *pValueLen = CHAR_BYTES;
    return true;
  }
  if (type == TSDB_DATA_TYPE_NCHAR) {
    if (remaining < CHAR_BYTES + VARSTR_HEADER_SIZE) return false;
    VarDataLenT payloadLen = 0;
    memcpy(&payloadLen, pData + CHAR_BYTES, sizeof(payloadLen));
    return blockDecodeLengthFits(remaining, CHAR_BYTES + VARSTR_HEADER_SIZE, payloadLen, pValueLen);
  }
  if (type == TSDB_DATA_TYPE_DOUBLE) {
    return blockDecodeLengthFits(remaining, CHAR_BYTES + DOUBLE_BYTES, 0, pValueLen);
  }
  if (type == TSDB_DATA_TYPE_BOOL) {
    return blockDecodeLengthFits(remaining, CHAR_BYTES * 2, 0, pValueLen);
  }

  uint8_t flags = (uint8_t)type;
  uint8_t allowedFlags = TD_TAG_JSON | TD_TAG_LARGE;
  if ((flags & TD_TAG_JSON) == 0 || (flags & (uint8_t)~allowedFlags) != 0 || remaining < sizeof(STag)) return false;

  STag tag = {0};
  memcpy(&tag, pData, sizeof(tag));
  if (tag.len < (int16_t)sizeof(STag) || tag.nTag < 0) return false;

  size_t indexLen = 0;
  size_t indexWidth = (flags & TD_TAG_LARGE) != 0 ? sizeof(int16_t) : sizeof(int8_t);
  if (!blockDecodeMultiplyBounded((size_t)tag.nTag, indexWidth, &indexLen) || indexLen > SIZE_MAX - sizeof(STag)) {
    return false;
  }
  size_t minimumTagLen = sizeof(STag) + indexLen;
  if ((size_t)tag.len < minimumTagLen || (size_t)tag.len > remaining) return false;

  const uint8_t* pIndexes = (const uint8_t*)pData + sizeof(STag);
  const uint8_t* pEntries = (const uint8_t*)pData + minimumTagLen;
  size_t         entriesLen = (size_t)tag.len - minimumTagLen;
  size_t         expectedOffset = 0;
  for (int16_t i = 0; i < tag.nTag; ++i) {
    int16_t entryOffset = 0;
    if ((flags & TD_TAG_LARGE) != 0) {
      memcpy(&entryOffset, pIndexes + (size_t)i * sizeof(entryOffset), sizeof(entryOffset));
    } else {
      int8_t smallOffset = 0;
      memcpy(&smallOffset, pIndexes + (size_t)i * sizeof(smallOffset), sizeof(smallOffset));
      entryOffset = smallOffset;
    }
    if (entryOffset < 0 || (size_t)entryOffset != expectedOffset || expectedOffset >= entriesLen) return false;

    size_t entryLen = 0;
    if (!blockValidateJsonTagEntry(pEntries + expectedOffset, entriesLen - expectedOffset, &entryLen) ||
        entryLen > entriesLen - expectedOffset) {
      return false;
    }
    expectedOffset += entryLen;
  }
  if (expectedOffset != entriesLen) return false;

  *pValueLen = (size_t)tag.len;
  return true;
}

bool blockDataValidateVariableValue(int8_t type, const char* pData, size_t remaining, size_t* pValueLen) {
  if (pData == NULL || pValueLen == NULL) return false;
  if (type == TSDB_DATA_TYPE_JSON) return blockValidateJsonValue(pData, remaining, pValueLen);

  if (IS_STR_DATA_BLOB(type)) {
    if (remaining < BLOBSTR_HEADER_SIZE) return false;
    BlobDataLenT payloadLen = 0;
    memcpy(&payloadLen, pData, sizeof(payloadLen));
    return blockDecodeLengthFits(remaining, BLOBSTR_HEADER_SIZE, payloadLen, pValueLen);
  }

  if (remaining < VARSTR_HEADER_SIZE) return false;
  VarDataLenT payloadLen = 0;
  memcpy(&payloadLen, pData, sizeof(payloadLen));
  return blockDecodeLengthFits(remaining, VARSTR_HEADER_SIZE, payloadLen, pValueLen);
}

static bool blockValidateVariableColumn(const char* pData, size_t dataLen, size_t columnMetaOffset,
                                        size_t columnDataOffset, int32_t numOfRows, int8_t type,
                                        uint32_t decodedColLen) {
  if (pData == NULL || columnDataOffset > dataLen || decodedColLen > dataLen - columnDataOffset) return false;

  if (IS_STR_DATA_TYPE(type)) {
    const char*    pMeta = pData + columnMetaOffset;
    const uint8_t* pColumnData = (const uint8_t*)pData + columnDataOffset;
    if (decodedColLen < VARSTR_HEADER_SIZE) {
      for (int32_t row = 0; row < numOfRows; ++row) {
        int32_t valueOffset = 0;
        memcpy(&valueOffset, pMeta + (size_t)row * sizeof(int32_t), sizeof(valueOffset));
        if (valueOffset == -1) continue;
        // The decoder normalizes zero offsets in an empty variable column to NULL.
        if (decodedColLen == 0 && valueOffset == 0) continue;
        return false;
      }
      return columnMetaOffset + (size_t)numOfRows * sizeof(int32_t) == columnDataOffset;
    }

    const uint32_t maxOffset = decodedColLen - VARSTR_HEADER_SIZE;
    for (int32_t row = 0; row < numOfRows; ++row) {
      int32_t valueOffset = 0;
      memcpy(&valueOffset, pMeta + (size_t)row * sizeof(int32_t), sizeof(valueOffset));
      if (valueOffset == -1) continue;
      uint32_t uOffset = (uint32_t)valueOffset;
      if (uOffset > maxOffset) return false;
      VarDataLenT payloadLen = 0;
      memcpy(&payloadLen, pColumnData + uOffset, sizeof(payloadLen));
      if ((uint32_t)payloadLen > maxOffset - uOffset) return false;
    }
    return columnMetaOffset + (size_t)numOfRows * sizeof(int32_t) == columnDataOffset;
  }

  for (int32_t row = 0; row < numOfRows; ++row) {
    int32_t valueOffset = 0;
    if (!blockDecodeReadBounded(pData, dataLen, &columnMetaOffset, &valueOffset, sizeof(valueOffset))) return false;
    if (valueOffset == -1) continue;
    // The decoder normalizes zero offsets in an empty variable column to NULL.
    if (decodedColLen == 0 && valueOffset == 0) continue;
    if (valueOffset < 0 || (uint32_t)valueOffset >= decodedColLen) return false;

    size_t remaining = (size_t)decodedColLen - (size_t)valueOffset;
    size_t valueLen = 0;
    // Virtual columns can carry full source values wider than their declared width.
    if (!blockDataValidateVariableValue(type, pData + columnDataOffset + valueOffset, remaining, &valueLen) ||
        valueLen > remaining || (IS_STR_DATA_BLOB(type) && valueLen > TSDB_MAX_BLOB_LEN)) {
      return false;
    }
  }

  return columnMetaOffset == columnDataOffset;
}

typedef struct {
  size_t  encodedLen;
  size_t  schemaOffset;
  size_t  colLenOffset;
  size_t  columnDataOffset;
  int32_t version;
  int32_t numOfRows;
  int32_t numOfCols;
} SBlockDecodeEncodingInfo;

static int32_t blockValidateEncoding(const SSDataBlock* pBlock, const char* pData, size_t dataLen, bool internal,
                                     bool exactLength, SBlockDecodeEncodingInfo* pInfo) {
  if (pBlock == NULL || pData == NULL || pInfo == NULL) return blockDecodeInvalidMessage();

  size_t  offset = 0;
  int32_t version = 0;
  int32_t encodedLen = 0;
  if (!blockDecodeReadBounded(pData, dataLen, &offset, &version, sizeof(version)) ||
      !blockDecodeReadBounded(pData, dataLen, &offset, &encodedLen, sizeof(encodedLen)) || encodedLen <= 0 ||
      (size_t)encodedLen > dataLen || (exactLength && (size_t)encodedLen != dataLen) ||
      (version != BLOCK_VERSION_1 && version != BLOCK_VERSION_2)) {
    return blockDecodeInvalidMessage();
  }

  const size_t blockLen = (size_t)encodedLen;
  int32_t      numOfRows = 0;
  int32_t      numOfCols = 0;
  if (!blockDecodeReadBounded(pData, blockLen, &offset, &numOfRows, sizeof(numOfRows)) ||
      !blockDecodeReadBounded(pData, blockLen, &offset, &numOfCols, sizeof(numOfCols)) ||
      !blockDecodeSkipBounded(blockLen, &offset, sizeof(int32_t) + sizeof(uint64_t)) || numOfRows <= 0 ||
      numOfRows > BLOCK_CODEC_MAX_ROWS || numOfCols < 0) {
    return blockDecodeInvalidMessage();
  }

  size_t schemaLen = 0;
  size_t colLenSegmentLen = 0;
  size_t decodedSchemaLen = 0;
  if (!blockDecodeMultiplyBounded((size_t)numOfCols, sizeof(int8_t) + sizeof(int32_t), &schemaLen) ||
      !blockDecodeMultiplyBounded((size_t)numOfCols, sizeof(int32_t), &colLenSegmentLen) ||
      !blockDecodeMultiplyBounded((size_t)numOfCols, sizeof(SColumnInfoData), &decodedSchemaLen)) {
    return blockDecodeInvalidMessage();
  }
  (void)decodedSchemaLen;

  size_t existingCols = taosArrayGetSize(pBlock->pDataBlock);
  if (existingCols != 0 && existingCols < (size_t)numOfCols) {
    return blockDecodeInvalidMessage();
  }

  size_t schemaOffset = offset;
  if (!blockDecodeSkipBounded(blockLen, &offset, schemaLen)) return blockDecodeInvalidMessage();
  size_t colLenOffset = offset;
  if (!blockDecodeSkipBounded(blockLen, &offset, colLenSegmentLen)) return blockDecodeInvalidMessage();
  size_t columnDataOffset = offset;

  for (int32_t i = 0; i < numOfCols; ++i) {
    int8_t  type = TSDB_DATA_TYPE_NULL;
    int32_t bytes = 0;
    int32_t encodedColLen = 0;
    if (!blockDecodeReadBounded(pData, blockLen, &schemaOffset, &type, sizeof(type)) ||
        !blockDecodeReadBounded(pData, blockLen, &schemaOffset, &bytes, sizeof(bytes)) ||
        !blockDecodeReadBounded(pData, blockLen, &colLenOffset, &encodedColLen, sizeof(encodedColLen))) {
      return blockDecodeInvalidMessage();
    }

    if (IS_INVALID_TYPE(type)) return blockDecodeInvalidMessage();
    uint8_t precision = 0;
    uint8_t scale = 0;
    if (IS_DECIMAL_TYPE(type)) {
      extractDecimalTypeInfoFromBytes(&bytes, &precision, &scale);
    }
    if (bytes < 0) return blockDecodeInvalidMessage();

    if (existingCols != 0) {
      const SColumnInfoData* pExisting = taosArrayGet(pBlock->pDataBlock, i);
      if (pExisting == NULL || pExisting->info.type != type ||
          (!IS_VAR_DATA_TYPE(type) && pExisting->info.bytes != bytes) ||
          (IS_DECIMAL_TYPE(type) && (pExisting->info.precision != precision || pExisting->info.scale != scale))) {
        return blockDecodeInvalidMessage();
      }
    }

    uint32_t decodedColLen = blockDecodeColumnLength(version, encodedColLen);
    if (decodedColLen > INT32_MAX) return blockDecodeInvalidMessage();

    size_t columnMetaLen = 0;
    if (IS_VAR_DATA_TYPE(type)) {
      int32_t headerSize = IS_STR_DATA_BLOB(type) ? BLOBSTR_HEADER_SIZE : VARSTR_HEADER_SIZE;
      if (bytes < headerSize && !(IS_VAR_NULL_TYPE(type, bytes) && decodedColLen == 0)) {
        return blockDecodeInvalidMessage();
      }
      if (!blockDecodeMultiplyBounded((size_t)numOfRows, sizeof(int32_t), &columnMetaLen)) {
        return blockDecodeInvalidMessage();
      }
    } else {
      if (existingCols == 0 && ((type == TSDB_DATA_TYPE_NULL && bytes != CHAR_BYTES && bytes != TYPE_BYTES[type]) ||
                                (type != TSDB_DATA_TYPE_NULL && bytes != TYPE_BYTES[type]))) {
        return blockDecodeInvalidMessage();
      }
      columnMetaLen = ((size_t)numOfRows + 7) >> NBIT;
      if (type != TSDB_DATA_TYPE_NULL) {
        size_t fixedDataLen = 0;
        if (bytes <= 0 || !blockDecodeMultiplyBounded((size_t)numOfRows, (size_t)bytes, &fixedDataLen) ||
            fixedDataLen > INT32_MAX || fixedDataLen != decodedColLen) {
          return blockDecodeInvalidMessage();
        }
      } else if (decodedColLen != 0) {
        return blockDecodeInvalidMessage();
      }
    }

    size_t columnMetaOffset = offset;
    if (!blockDecodeSkipBounded(blockLen, &offset, columnMetaLen)) return blockDecodeInvalidMessage();
    size_t columnDataOffset = offset;
    if (!blockDecodeSkipBounded(blockLen, &offset, decodedColLen) ||
        (IS_VAR_DATA_TYPE(type) && !blockValidateVariableColumn(pData, blockLen, columnMetaOffset, columnDataOffset,
                                                                numOfRows, type, decodedColLen))) {
      return blockDecodeInvalidMessage();
    }
  }

  if (!blockDecodeSkipBounded(blockLen, &offset, sizeof(bool))) return blockDecodeInvalidMessage();
  if (internal && offset < blockLen && !blockDecodeSkipBounded(blockLen, &offset, sizeof(uint8_t) + sizeof(uint64_t))) {
    return blockDecodeInvalidMessage();
  }
  if (internal && offset < blockLen) {
    size_t slotIdsLen = 0;
    if (!blockDecodeMultiplyBounded((size_t)numOfCols, sizeof(int16_t), &slotIdsLen) ||
        !blockDecodeSkipBounded(blockLen, &offset, slotIdsLen)) {
      return blockDecodeInvalidMessage();
    }
  }
  if (offset != blockLen) return blockDecodeInvalidMessage();

  *pInfo = (SBlockDecodeEncodingInfo){.encodedLen = blockLen,
                                      .schemaOffset = schemaOffset - schemaLen,
                                      .colLenOffset = colLenOffset - colLenSegmentLen,
                                      .columnDataOffset = columnDataOffset,
                                      .version = version,
                                      .numOfRows = numOfRows,
                                      .numOfCols = numOfCols};
  return TSDB_CODE_SUCCESS;
}

int32_t blockDataValidateEncoding(const char* pData, size_t dataLen) {
  SSDataBlock              block = {0};
  SBlockDecodeEncodingInfo info = {0};
  return blockValidateEncoding(&block, pData, dataLen, false, false, &info);
}

static bool blockValidateTimestampColumn(const char* pData, const SBlockDecodeEncodingInfo* pInfo,
                                         int32_t tsColSlotId) {
  if (pData == NULL || pInfo == NULL || tsColSlotId < 0 || tsColSlotId >= pInfo->numOfCols) return false;

  size_t  schemaOffset = pInfo->schemaOffset + (size_t)tsColSlotId * (sizeof(int8_t) + sizeof(int32_t));
  int8_t  type = TSDB_DATA_TYPE_NULL;
  int32_t bytes = 0;
  if (!blockDecodeReadBounded(pData, pInfo->encodedLen, &schemaOffset, &type, sizeof(type)) ||
      !blockDecodeReadBounded(pData, pInfo->encodedLen, &schemaOffset, &bytes, sizeof(bytes)) ||
      type != TSDB_DATA_TYPE_TIMESTAMP || bytes != sizeof(TSKEY)) {
    return false;
  }

  size_t columnOffset = pInfo->columnDataOffset;
  for (int32_t i = 0; i <= tsColSlotId; ++i) {
    size_t  currentSchemaOffset = pInfo->schemaOffset + (size_t)i * (sizeof(int8_t) + sizeof(int32_t));
    size_t  currentColLenOffset = pInfo->colLenOffset + (size_t)i * sizeof(int32_t);
    int8_t  type = TSDB_DATA_TYPE_NULL;
    int32_t encodedColLen = 0;
    if (!blockDecodeReadBounded(pData, pInfo->encodedLen, &currentSchemaOffset, &type, sizeof(type)) ||
        !blockDecodeSkipBounded(pInfo->encodedLen, &currentSchemaOffset, sizeof(int32_t)) ||
        !blockDecodeReadBounded(pData, pInfo->encodedLen, &currentColLenOffset, &encodedColLen,
                                sizeof(encodedColLen))) {
      return false;
    }

    size_t columnMetaLen =
        IS_VAR_DATA_TYPE(type) ? (size_t)pInfo->numOfRows * sizeof(int32_t) : ((size_t)pInfo->numOfRows + 7) >> NBIT;
    if (i == tsColSlotId) {
      for (int32_t row = 0; row < pInfo->numOfRows; ++row) {
        if (BMIsNull(pData + columnOffset, row)) return false;
      }
      return true;
    }
    if (!blockDecodeSkipBounded(pInfo->encodedLen, &columnOffset, columnMetaLen) ||
        !blockDecodeSkipBounded(pInfo->encodedLen, &columnOffset,
                                blockDecodeColumnLength(pInfo->version, encodedColLen))) {
      return false;
    }
  }

  return false;
}

int32_t blockIsSingleNullColumnEncoded(const char* pData, size_t dataLen, bool* pIsNull) {
  if (pIsNull == NULL) return TSDB_CODE_INVALID_PARA;
  *pIsNull = false;

  SSDataBlock             emptyBlock = {0};
  SBlockDecodeEncodingInfo info = {0};
  int32_t code = blockValidateEncoding(&emptyBlock, pData, dataLen, true, true, &info);
  if (code != TSDB_CODE_SUCCESS) return code;
  if (info.numOfCols != 1) return TSDB_CODE_SUCCESS;

  int8_t type = TSDB_DATA_TYPE_NULL;
  memcpy(&type, pData + info.schemaOffset, sizeof(type));
  if (type != TSDB_DATA_TYPE_NULL) return TSDB_CODE_SUCCESS;

  for (int32_t row = 0; row < info.numOfRows; ++row) {
    if (!BMIsNull(pData + info.columnDataOffset, row)) return TSDB_CODE_SUCCESS;
  }
  *pIsNull = true;
  return TSDB_CODE_SUCCESS;
}

int32_t blockDecodeInternalBounded(SSDataBlock* pBlock, const char* pData, size_t dataLen, const char** pEndPos) {
  SBlockDecodeEncodingInfo info = {0};
  int32_t                  code = blockValidateEncoding(pBlock, pData, dataLen, true, true, &info);
  if (code != TSDB_CODE_SUCCESS) return code;
  if (pBlock->pDataBlock != NULL && taosArrayGetSize(pBlock->pDataBlock) == 0) blockDataFreeRes(pBlock);
  code = blockDecodeInternal(pBlock, pData, pEndPos);
  if (code == TSDB_CODE_SUCCESS && pEndPos != NULL) *pEndPos = pData + info.encodedLen;
  return code;
}

int32_t blockDecodeBounded(SSDataBlock* pBlock, const char* pData, size_t dataLen, const char** pEndPos) {
  SBlockDecodeEncodingInfo info = {0};
  int32_t                  code = blockValidateEncoding(pBlock, pData, dataLen, false, false, &info);
  if (code != TSDB_CODE_SUCCESS) return code;
  if (pBlock->pDataBlock != NULL && taosArrayGetSize(pBlock->pDataBlock) == 0) blockDataFreeRes(pBlock);
  code = blockDecode(pBlock, pData, pEndPos);
  if (code == TSDB_CODE_SUCCESS && pEndPos != NULL) *pEndPos = pData + info.encodedLen;
  return code;
}

int32_t blockDecode(SSDataBlock* pBlock, const char* pData, const char** pEndPos) {
  return blockDecodeImpl(pBlock, pData, pEndPos, false);
}

int32_t trimDataBlock(SSDataBlock* pBlock, int32_t totalRows, const bool* pBoolList) {
  //  int32_t totalRows = pBlock->info.rows;
  int32_t code = 0;
  int32_t bmLen = BitmapLen(totalRows);
  char*   pBitmap = NULL;
  int32_t maxRows = 0;

  size_t numOfCols = taosArrayGetSize(pBlock->pDataBlock);
  if (!pBoolList) {
    for (int32_t i = 0; i < numOfCols; ++i) {
      SColumnInfoData* pDst = taosArrayGet(pBlock->pDataBlock, i);
      // it is a reserved column for scalar function, and no data in this column yet.
      if (pDst->pData == NULL) {
        continue;
      }

      int32_t numOfRows = 0;
      if (IS_VAR_DATA_TYPE(pDst->info.type)) {
        pDst->varmeta.length = 0;
      } else {
        memset(pDst->nullbitmap, 0, bmLen);
      }
    }
    return code;
  }

  for (int32_t i = 0; i < numOfCols; ++i) {
    SColumnInfoData* pDst = taosArrayGet(pBlock->pDataBlock, i);
    // it is a reserved column for scalar function, and no data in this column yet.
    if (pDst->pData == NULL || (IS_VAR_DATA_TYPE(pDst->info.type) && pDst->varmeta.length == 0)) {
      continue;
    }

    int32_t numOfRows = 0;
    if (IS_VAR_DATA_TYPE(pDst->info.type)) {
      int32_t j = 0;
      int32_t oriLen = colDataGetLength(pDst, totalRows);
      char * tmp = (char*)taosMemoryMalloc(oriLen);
      if (tmp == NULL) {
        return terrno;
      }
      pDst->varmeta.length = 0;
      while (j < totalRows) {
        if (pBoolList[j] == 0) {
          j += 1;
          continue;
        }

        if (colDataIsNull_var(pDst, j)) {
          colDataSetNull_var(pDst, numOfRows);
        } else {
          char*   p1 = colDataGetVarData(pDst, j);
          int32_t len = calcStrBytesByType(pDst->info.type, p1);
          memcpy(tmp + pDst->varmeta.length, p1, len);
          pDst->varmeta.offset[numOfRows] = pDst->varmeta.length;
          pDst->varmeta.length += len;
        }
        numOfRows += 1;
        j += 1;
      }
      taosMemoryFree(pDst->pData);
      pDst->pData = tmp;
      pDst->varmeta.allocLen = oriLen;
      if (maxRows < numOfRows) {
        maxRows = numOfRows;
      }
    } else {
      if (pBitmap == NULL) {
        pBitmap = taosMemoryCalloc(1, bmLen);
        if (pBitmap == NULL) {
          return terrno;
        }
      }

      memcpy(pBitmap, pDst->nullbitmap, bmLen);
      memset(pDst->nullbitmap, 0, bmLen);

      int32_t j = 0;

      switch (pDst->info.type) {
        case TSDB_DATA_TYPE_BIGINT:
        case TSDB_DATA_TYPE_UBIGINT:
        case TSDB_DATA_TYPE_DOUBLE:
        case TSDB_DATA_TYPE_TIMESTAMP:
          while (j < totalRows) {
            if (pBoolList[j] == 0) {
              j += 1;
              continue;
            }

            if (BMIsNull(pBitmap, j)) {
              colDataSetNull_f(pDst->nullbitmap, numOfRows);
            } else {
              ((int64_t*)pDst->pData)[numOfRows] = ((int64_t*)pDst->pData)[j];
            }
            numOfRows += 1;
            j += 1;
          }
          break;
        case TSDB_DATA_TYPE_FLOAT:
        case TSDB_DATA_TYPE_INT:
        case TSDB_DATA_TYPE_UINT:
          while (j < totalRows) {
            if (pBoolList[j] == 0) {
              j += 1;
              continue;
            }
            if (BMIsNull(pBitmap, j)) {
              colDataSetNull_f(pDst->nullbitmap, numOfRows);
            } else {
              ((int32_t*)pDst->pData)[numOfRows] = ((int32_t*)pDst->pData)[j];
            }
            numOfRows += 1;
            j += 1;
          }
          break;
        case TSDB_DATA_TYPE_SMALLINT:
        case TSDB_DATA_TYPE_USMALLINT:
          while (j < totalRows) {
            if (pBoolList[j] == 0) {
              j += 1;
              continue;
            }
            if (BMIsNull(pBitmap, j)) {
              colDataSetNull_f(pDst->nullbitmap, numOfRows);
            } else {
              ((int16_t*)pDst->pData)[numOfRows] = ((int16_t*)pDst->pData)[j];
            }
            numOfRows += 1;
            j += 1;
          }
          break;
        case TSDB_DATA_TYPE_BOOL:
        case TSDB_DATA_TYPE_TINYINT:
        case TSDB_DATA_TYPE_UTINYINT:
          while (j < totalRows) {
            if (pBoolList[j] == 0) {
              j += 1;
              continue;
            }
            if (BMIsNull(pBitmap, j)) {
              colDataSetNull_f(pDst->nullbitmap, numOfRows);
            } else {
              ((int8_t*)pDst->pData)[numOfRows] = ((int8_t*)pDst->pData)[j];
            }
            numOfRows += 1;
            j += 1;
          }
          break;
        case TSDB_DATA_TYPE_DECIMAL64:
        case TSDB_DATA_TYPE_DECIMAL:
          while (j < totalRows) {
            if (pBoolList[j] == 0) {
              j += 1;
              continue;
            }
            if (BMIsNull(pBitmap, j)) {
              colDataSetNull_f(pDst->nullbitmap, numOfRows);
            } else {
              memcpy(pDst->pData + numOfRows * pDst->info.bytes, pDst->pData + j * pDst->info.bytes, pDst->info.bytes);
            }
            numOfRows += 1;
            j += 1;
          }
          break;
        case TSDB_DATA_TYPE_BLOB:
        case TSDB_DATA_TYPE_MEDIUMBLOB: {
          // impl later
          break;
        }
      }
    }

    if (maxRows < numOfRows) {
      maxRows = numOfRows;
    }
  }

  pBlock->info.rows = maxRows;
  if (pBitmap != NULL) {
    taosMemoryFree(pBitmap);
  }

  return code;
}

static int32_t blockGetEncodeSizeImpl(const SSDataBlock* pBlock, bool internal) {
  if (pBlock == NULL || pBlock->pDataBlock == NULL || pBlock->info.rows < 0) {
    terrno = TSDB_CODE_INVALID_PARA;
    return -1;
  }
  if (pBlock->info.rows > BLOCK_CODEC_MAX_ROWS) {
    terrno = TSDB_CODE_OUT_OF_BUFFER;
    return -1;
  }

  const size_t numOfCols = taosArrayGetSize(pBlock->pDataBlock);
  const size_t metaSize =
      internal ? blockDataGetSerialMetaSizeInternal(numOfCols) : blockDataGetSerialMetaSize(numOfCols);
  const size_t dataSize = blockDataGetSize(pBlock);
  if (dataSize == SIZE_MAX) {
    return -1;
  }
  if (metaSize > INT32_MAX || dataSize > (size_t)INT32_MAX - metaSize) {
    terrno = TSDB_CODE_OUT_OF_BUFFER;
    return -1;
  }
  return (int32_t)(metaSize + dataSize);
}

int32_t blockGetEncodeSize(const SSDataBlock* pBlock) {
  return blockGetEncodeSizeImpl(pBlock, false);
}

int32_t blockGetInternalEncodeSize(const SSDataBlock* pBlock) {
  return blockGetEncodeSizeImpl(pBlock, true);
}


// Row counts are non-negative, so the error sentinel must stay below zero.
// Error codes in this code base carry the high bit and are therefore already
// negative when read as int32_t; the helper keeps that invariant explicit and
// covers a hypothetical code without the high bit.
static int32_t blockDataRowCountError(int32_t code) {
  if (code < 0) {
    return code;
  }
  return (int32_t)(0x80000000u | (uint32_t)code);
}

int32_t blockDataGetSortedRowsEx(SSDataBlock* pDataBlock, SArray* pOrderInfo, SBlockSortScratch** ppScratch) {
  if (!pDataBlock || !pOrderInfo) return 0;

  int32_t numOfKeys = (int32_t)taosArrayGetSize(pOrderInfo);
  if (numOfKeys <= 0) {
    // No key means no ordering constraint: every row counts as ordered, the
    // same contract the previous implementation had.
    return pDataBlock->info.rows > 0 ? pDataBlock->info.rows : 1;
  }
  if (pDataBlock->info.rows <= 0) {
    // Historical answer for an empty block; callers subtract it from the row
    // count and expect the established value.
    return 1;
  }

  // The key cells live in the caller's scratch when one is supplied, so a
  // repeated call is allocation free. The same scratch as blockDataSortEx can
  // be reused: both rebuild the cells at the start of every call.
  SBlockSortScratch  stackScratch = {0};
  SBlockSortScratch* pScratch = NULL;
  bool               ownsScratch = true;
  if (ppScratch == NULL) {
    pScratch = &stackScratch;
  } else {
    if (*ppScratch == NULL) {
      *ppScratch = taosMemoryCalloc(1, sizeof(SBlockSortScratch));
      if (*ppScratch == NULL) {
        uError("%s failed to create the sort scratch: %s", __func__, tstrerror(terrno));
        return blockDataRowCountError(terrno != 0 ? terrno : TSDB_CODE_OUT_OF_MEMORY);
      }
    }
    pScratch = *ppScratch;
    ownsScratch = false;
  }

  int32_t ret = 1;
  if (pScratch->keyCap < numOfKeys) {
    int32_t       newCap = TMAX(numOfKeys, 1);
    SSortKeyCell* tmp = taosMemoryRealloc(pScratch->pKeys, (size_t)newCap * sizeof(SSortKeyCell));
    if (tmp == NULL) {
      ret = blockDataRowCountError(terrno != 0 ? terrno : TSDB_CODE_OUT_OF_MEMORY);
      uError("%s failed to grow the key cell array: %s", __func__, tstrerror(terrno));
      goto _end;
    }
    pScratch->pKeys = tmp;
    pScratch->keyCap = newCap;
  }
  memset(pScratch->pKeys, 0, (size_t)numOfKeys * sizeof(SSortKeyCell));

  {
    SSDataBlockSortHelper sortHelper = {.orderInfo = pOrderInfo,
                                        .pDataBlock = pDataBlock,
                                        .numOfKeys = numOfKeys,
                                        .pKeys = pScratch->pKeys};
    (void)blockDataSortBuildKeys(&sortHelper);

    // dataBlockCompar reads p1/p2 through a `const int32_t*`; these two locals
    // must stay int32_t for the addresses below to denote the row indices.
    int32_t rowIdx = 0, nextRowIdx = 1;
    for (; rowIdx < pDataBlock->info.rows && nextRowIdx < pDataBlock->info.rows; ++rowIdx, ++nextRowIdx) {
      if (dataBlockCompar(&nextRowIdx, &rowIdx, &sortHelper) < 0) {
        break;
      }
    }
    ret = nextRowIdx;
  }

_end:
  if (ownsScratch) {
    // Only the key cells were built in this path. Release exactly that array
    // instead of running the full scratch teardown, so a later refactor that
    // starts using the gather columns here cannot inherit a teardown written
    // under the "only key cells were touched" invariant.
    taosMemoryFreeClear(pScratch->pKeys);
    pScratch->keyCap = 0;
  }
  return ret;
}

int32_t blockDataGetSortedRows(SSDataBlock* pDataBlock, SArray* pOrderInfo) {
  return blockDataGetSortedRowsEx(pDataBlock, pOrderInfo, NULL);
}

#define BLOCK_DATA_CHECK_TRESSA(o)                      \
  if (!(o)) {                                           \
    uError("blockDataCheck failed! line:%d", __LINE__); \
    return TSDB_CODE_INTERNAL_ERROR;                    \
  }
int32_t blockDataCheck(const SSDataBlock* pDataBlock) {
  if (tsSafetyCheckLevel == TSDB_SAFETY_CHECK_LEVELL_NEVER || NULL == pDataBlock || pDataBlock->info.rows == 0) {
    return TSDB_CODE_SUCCESS;
  }

  BLOCK_DATA_CHECK_TRESSA(pDataBlock->info.rows > 0);
  if (!pDataBlock->info.dataLoad) {
    return TSDB_CODE_SUCCESS;
  }

  bool    isVarType = false;
  int32_t colLen = 0;
  int32_t nextPos = 0;
  int64_t checkRows = 0;
  int64_t typeValue = 0;
  int32_t colNum = taosArrayGetSize(pDataBlock->pDataBlock);
  for (int32_t i = 0; i < colNum; ++i) {
    SColumnInfoData* pCol = (SColumnInfoData*)taosArrayGet(pDataBlock->pDataBlock, i);
    BLOCK_DATA_CHECK_TRESSA(pCol != NULL);
    isVarType = IS_VAR_DATA_TYPE(pCol->info.type);
    checkRows = pDataBlock->info.rows;
    if (pCol->info.noData == true) continue;

    if (isVarType) {
      BLOCK_DATA_CHECK_TRESSA(pCol->varmeta.offset);
    } else {
      BLOCK_DATA_CHECK_TRESSA(pCol->nullbitmap);
    }

    nextPos = -1;
    for (int64_t r = 0; r < checkRows; ++r) {
      if (tsSafetyCheckLevel <= TSDB_SAFETY_CHECK_LEVELL_NORMAL) break;
      if (!colDataIsNull_s(pCol, r)) {
        BLOCK_DATA_CHECK_TRESSA(pCol->pData);
        BLOCK_DATA_CHECK_TRESSA(pCol->varmeta.length <= pCol->varmeta.allocLen);

        if (isVarType) {
          BLOCK_DATA_CHECK_TRESSA(pCol->varmeta.allocLen > 0);
          BLOCK_DATA_CHECK_TRESSA(pCol->varmeta.offset[r] <= pCol->varmeta.length);
          if (pCol->reassigned) {
            BLOCK_DATA_CHECK_TRESSA(pCol->varmeta.offset[r] >= 0);
          } else if (0 == r || nextPos == -1) {
            nextPos = pCol->varmeta.offset[r];
          } else {
            BLOCK_DATA_CHECK_TRESSA(pCol->varmeta.offset[r] == nextPos);
          }

          char*   pColData = pCol->pData + pCol->varmeta.offset[r];
          int32_t colSize = 0;
          if (pCol->info.type == TSDB_DATA_TYPE_JSON) {
            colLen = getJsonValueLen(pColData);
          } else if (IS_STR_DATA_BLOB(pCol->info.type)) {
            colLen = blobDataTLen(pColData);
          } else {
            colLen = varDataTLen(pColData);
          }

          if (pCol->info.type == TSDB_DATA_TYPE_JSON) {
            BLOCK_DATA_CHECK_TRESSA(colLen >= CHAR_BYTES);
          } else if (IS_STR_DATA_BLOB(pCol->info.type)) {
            // check or not
          } else {
            BLOCK_DATA_CHECK_TRESSA(colLen >= VARSTR_HEADER_SIZE);
          }
          if (pCol->reassigned) {
            BLOCK_DATA_CHECK_TRESSA((pCol->varmeta.offset[r] + colLen) <= pCol->varmeta.length);
          } else {
            nextPos += colLen;
            BLOCK_DATA_CHECK_TRESSA(nextPos <= pCol->varmeta.length);
          }
          typeValue = *(char*)(pCol->pData + pCol->varmeta.offset[r] + colLen - 1);
        } else {
          if (TSDB_DATA_TYPE_FLOAT == pCol->info.type) {
            float v = 0;
            GET_TYPED_DATA(v, float, pCol->info.type, colDataGetNumData(pCol, r),
                           typeGetTypeModFromColInfo(&pCol->info));
          } else if (TSDB_DATA_TYPE_DOUBLE == pCol->info.type) {
            double v = 0;
            GET_TYPED_DATA(v, double, pCol->info.type, colDataGetNumData(pCol, r),
                           typeGetTypeModFromColInfo(&pCol->info));
          } else if (IS_DECIMAL_TYPE(pCol->info.type)) {
            // SKIP for decimal types
          } else {
            GET_TYPED_DATA(typeValue, int64_t, pCol->info.type, colDataGetNumData(pCol, r),
                           typeGetTypeModFromColInfo(&pCol->info));
          }
        }
      }
    }
  }
  return TSDB_CODE_SUCCESS;
}

/*
 * A block that travels on its own must be readable without any other object.
 *
 * The only way a block can fail that is a var-len column whose stored offset falls outside the
 * buffer the column owns: the reader would then follow the offset into memory belonging to
 * somebody else, and no copy of the block would change that. Every other shape -- zero rows,
 * multi-group markers, SMA rows, shared payloads, borrowed page buffers -- is a layout the
 * consumer can read from the block alone, so none of them is inspected here.
 *
 * Handoff is the producer's contract, so this never restricts what may be transferred; it reports
 * a producer that built a block it cannot justify handing over.
 */
int32_t blockDataAssertSelfContained(const SSDataBlock* pBlock) {
  if (pBlock == NULL || pBlock->info.rows <= 0) {
    return TSDB_CODE_SUCCESS;
  }

  int32_t numOfCols = (int32_t)taosArrayGetSize(pBlock->pDataBlock);
  for (int32_t i = 0; i < numOfCols; ++i) {
    const SColumnInfoData* pCol = (const SColumnInfoData*)taosArrayGet(pBlock->pDataBlock, i);
    if (pCol == NULL || !IS_VAR_DATA_TYPE(pCol->info.type) || pCol->info.noData) {
      continue;
    }

    // A var-len column with rows but no offset array cannot be read at all. Its payload buffer may
    // legitimately stay NULL while every value is null, so that one is checked per row below.
    if (pCol->varmeta.offset == NULL) {
      uError("block handoff: column %d (slot %d) has %" PRId64 " rows but no var-len offsets", i, pCol->info.slotId,
             pBlock->info.rows);
      return TSDB_CODE_INTERNAL_ERROR;
    }

    for (int32_t r = 0; r < pBlock->info.rows; ++r) {
      int32_t offset = pCol->varmeta.offset[r];
      if (offset < 0) {
        continue;  // null value, signalled by a negative offset
      }

      // The offset has to name a payload that fits: at least a length header, and no more than
      // what is left of the column's own buffer.
      if (offset > pCol->varmeta.length ||
          pCol->varmeta.length - offset < (int32_t)VARSTR_HEADER_SIZE) {
        uError("block handoff: column %d (slot %d) row %d points at offset %d of a %d byte buffer", i,
               pCol->info.slotId, r, offset, pCol->varmeta.length);
        return TSDB_CODE_INTERNAL_ERROR;
      }
    }
  }

  return TSDB_CODE_SUCCESS;
}

int32_t getFirstNotSmallerThanTSRowNum(const char* pts, int32_t startRow, int32_t numOfRows, TSKEY ts) {
  int32_t rowNum = -1;
  if (numOfRows < 7) {
    for (int32_t i = startRow; i < numOfRows; ++i) {
      if (ts <= *(TSKEY*)(pts + i * sizeof(TSKEY))) {
        rowNum = i;
        break;
      }
    }
    return rowNum;
  }

  int32_t left = startRow;
  int32_t right = numOfRows - 1;
  rowNum = -1;

  while (left <= right) {
    int32_t mid = left + (right - left) / 2;
    TSKEY midValue = *(TSKEY*)(pts + mid * sizeof(TSKEY));

    if (midValue >= ts) {
      rowNum = mid;
      right = mid - 1;
    } else {
      left = mid + 1;
    }
  }

  return rowNum;
}

int32_t getFirstBiggerThanTSRowNum(const char* pts, int32_t startRow, int32_t numOfRows, TSKEY ts) {
  if (ts == INT64_MAX) return -1;
  int32_t rowNum = -1;
  if (numOfRows < 7) {
    for (int32_t i = 0; i < numOfRows; ++i) {
      if (ts < *(TSKEY*)(pts + i * sizeof(TSKEY))) {
        rowNum = i;
        break;
      }
    }
    return rowNum;
  }
  int32_t left = startRow;
  int32_t right = numOfRows - 1;
  rowNum = -1;
  while (left <= right) {
    int32_t mid = left + (right - left) / 2;
    TSKEY midValue = *(TSKEY*)(pts + mid * sizeof(TSKEY));

    if (midValue > ts) {
      rowNum = mid;
      right = mid - 1;
    } else {
      left = mid + 1;
    }
  }
  return rowNum;
}

int32_t getFirstNotBiggerThanTSRowNum(const char* pts, int32_t numOfRows, TSKEY ts) {
  int32_t rowNum = -1;
  for (int32_t i = numOfRows - 1; i >= 0; --i) {
    if (ts >= *(TSKEY*)(pts + i * sizeof(TSKEY))) {
      rowNum = i;
      break;
    }
  }
  return rowNum;
}

static int32_t resetVarDataOffset(int32_t* pOffset, int32_t numOfRows) {
  int32_t offset = 0;
  for (int32_t i = 0; i < numOfRows; ++i) {
    if (pOffset[i] < 0) {
      continue;
    } else {
      offset = pOffset[i];
      break;
    }
  }
  if (offset > 0) {
    for (int32_t i = 0; i < numOfRows; ++i) {
      if (pOffset[i] < 0) {
        continue;
      }
      pOffset[i] -= offset;
    }
  }
  return offset;
}

void colDataGetOffsetAndLen(const SColumnInfoData* pColumnInfoData, int32_t numOfRows, int32_t startIndex,  int32_t endIndex, int32_t* pOffset, int32_t* pLen) {
  *pOffset = 0;
  *pLen = 0;
  if (IS_VAR_DATA_TYPE(pColumnInfoData->info.type)) {
    for (int32_t row = startIndex; row <= endIndex; ++row) {
      if (pColumnInfoData->varmeta.offset[row] >= 0) {
        *pOffset = pColumnInfoData->varmeta.offset[row];
        break;
      }
    }
    if (endIndex + 1 < numOfRows) {
      for (int32_t row = endIndex + 1; row < numOfRows; ++row) {
        if (pColumnInfoData->varmeta.offset[row] >= 0) {
          *pLen = pColumnInfoData->varmeta.offset[row] - *pOffset;
          return;
        }
      }
    }
    *pLen = pColumnInfoData->varmeta.length - *pOffset;
  } else {
    if (pColumnInfoData->info.type == TSDB_DATA_TYPE_NULL) {
      return;
    } else {
      *pOffset = pColumnInfoData->info.bytes * startIndex;
      *pLen = pColumnInfoData->info.bytes * (endIndex - startIndex + 1);
    }
  }
}

// Compute the span that covers every var record referenced by [startIndex, endIndex].
//
// A broadcast column (see colDataCopyNItems()/colDataCopyAndReassign(), which set reassigned)
// keeps ONE copy of the payload while several rows point at the same offset. Expanding those
// rows one by one would multiply the encoded size by the row count, so the shared span is kept
// as long as every referenced record lies completely inside it.
static bool colDataSharedSpan(const SColumnInfoData* pColInfoData, int32_t startIndex, int32_t endIndex,
                              int32_t* pOffset, int64_t* pLen) {
  int32_t spanOffset = -1;
  int64_t spanEnd = -1;

  for (int32_t row = startIndex; row <= endIndex; ++row) {
    int32_t offset = pColInfoData->varmeta.offset[row];
    if (offset == -1) {
      continue;  // null value of var type
    }
    if (offset < 0) {
      return false;
    }

    if ((int64_t)offset >= (int64_t)pColInfoData->varmeta.length) {
      return false;  // corrupt offset, let the row-by-row walk below report it
    }

    int64_t rowLen = blockDataVarRecordLen(pColInfoData->info.type, pColInfoData->pData + offset,
                                           (int64_t)pColInfoData->varmeta.length - offset);
    if (rowLen <= 0 || (int64_t)offset + rowLen > (int64_t)pColInfoData->varmeta.length) {
      return false;
    }

    if (spanOffset < 0 || offset < spanOffset) {
      spanOffset = offset;
    }
    if ((int64_t)offset + rowLen > spanEnd) {
      spanEnd = (int64_t)offset + rowLen;
    }
  }

  if (spanOffset < 0 || spanEnd <= (int64_t)spanOffset) {
    return false;
  }

  *pOffset = spanOffset;
  *pLen = spanEnd - spanOffset;
  return true;
}

// Get the layout of the rows in [startIndex, endIndex].
//
// The var data of a column is NOT guaranteed to be stored in row order (for instance, the rows
// filled by the stream wal reader are appended in the write order, which may differ from the row
// index order), so the length must be accumulated row by row. Computing it as
// offset[endIndex + 1] - offset[startIndex] can return a negative value, which then turns into a
// huge size_t length and crashes the memmove/copy in blockEncodeAsRows.
static int32_t colDataGetRowsLayout(const SColumnInfoData* pColInfoData, int32_t numOfRows, int32_t startIndex,
                                    int32_t endIndex, int32_t* pOffset, int64_t* pLen, bool* pContiguous,
                                    bool* pAllNull) {
  *pOffset = 0;
  *pLen = 0;
  *pContiguous = true;
  *pAllNull = true;

  if (!IS_VAR_DATA_TYPE(pColInfoData->info.type)) {
    if (pColInfoData->info.type != TSDB_DATA_TYPE_NULL) {
      *pOffset = pColInfoData->info.bytes * startIndex;
      *pLen = (int64_t)pColInfoData->info.bytes * (endIndex - startIndex + 1);
      *pAllNull = false;
    }
    return TSDB_CODE_SUCCESS;
  }

  if (pColInfoData->pData == NULL || pColInfoData->varmeta.offset == NULL) {
    return TSDB_CODE_SUCCESS;
  }

  int32_t start = startIndex < 0 ? 0 : startIndex;
  int32_t end = endIndex < numOfRows ? endIndex : numOfRows - 1;
  if (start > end) {
    return TSDB_CODE_SUCCESS;
  }

  if (pColInfoData->reassigned) {
    int32_t sharedOffset = 0;
    int64_t sharedLen = 0;
    if (colDataSharedSpan(pColInfoData, start, end, &sharedOffset, &sharedLen)) {
      *pOffset = sharedOffset;
      *pLen = sharedLen;
      *pContiguous = true;
      *pAllNull = false;
      return TSDB_CODE_SUCCESS;
    }
    // the shared span does not cover every row, fall back to the row-by-row layout below
  }

  int32_t code = colDataMeasureVarRows(pColInfoData, start, end, pOffset, pLen,
                                       pContiguous);
  *pAllNull = *pLen == 0;
  return code;
}

static int32_t colDataMeasureVarRows(const SColumnInfoData* pCol, int32_t start,
                                     int32_t end, int32_t* pOffset,
                                     int64_t* pLen, bool* pContiguous) {
  *pContiguous = true;
  int64_t expectOffset = -1;
  int32_t firstOffset = -1;
  int64_t total = 0;
  for (int32_t row = start; row <= end; ++row) {
    int32_t offset = pCol->varmeta.offset[row];
    if (offset == -1) {
      continue;  // null value of var type
    }
    if (offset < 0) {
      uError("invalid var data offset:%d, length:%u, row:%d, colType:%d",
             offset, pCol->varmeta.length, row, pCol->info.type);
      return TSDB_CODE_INVALID_PARA;
    }

    int64_t available = (int64_t)pCol->varmeta.length - offset;
    if (available <= 0) {
      uError("invalid var data offset:%d, length:%u, row:%d, colType:%d",
             offset, pCol->varmeta.length, row, pCol->info.type);
      return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
    }

    const char* data = pCol->pData + offset;
    int64_t rowLen = blockDataVarRecordLen(pCol->info.type, data, available);
    if (rowLen <= 0 || rowLen > available) {
      uError("invalid var data len:%" PRId64 ", offset:%d, length:%u, "
             "row:%d, colType:%d", rowLen, offset, pCol->varmeta.length, row,
             pCol->info.type);
      return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
    }

    if (firstOffset < 0) {
      firstOffset = offset;
      expectOffset = offset;
    } else if (offset != expectOffset) {
      *pContiguous = false;
    }
    expectOffset = (int64_t)offset + rowLen;
    total += rowLen;
  }

  if (firstOffset >= 0) {
    *pOffset = firstOffset;
  }
  *pLen = total;
  return TSDB_CODE_SUCCESS;
}

size_t blockDataGetSizeOfRows(const SSDataBlock* pBlock, int32_t startIndex, int32_t endIndex) {
  size_t total = 0;
  size_t numOfCols = taosArrayGetSize(pBlock->pDataBlock);
  for (int32_t i = 0; i < numOfCols; ++i) {
    SColumnInfoData* pColInfoData = taosArrayGet(pBlock->pDataBlock, i);
    if (pColInfoData == NULL) {
      continue;
    }

    int32_t numOfRows = endIndex - startIndex + 1;

    int32_t offset = 0;
    int64_t colSize = 0;
    bool    contiguous = true;
    bool    allNull = true;
    if (colDataGetRowsLayout(pColInfoData, pBlock->info.rows, startIndex, endIndex, &offset, &colSize, &contiguous,
                             &allNull) != TSDB_CODE_SUCCESS) {
      return 0;
    }

    if (IS_VAR_DATA_TYPE(pColInfoData->info.type)) {
      total += sizeof(int32_t) * numOfRows;
    } else {
      total += BitmapLen(numOfRows);
    }
    total += colSize;
  }

  return total;
}

int64_t blockGetEncodeSizeOfRows(const SSDataBlock* pBlock, int32_t startIndex, int32_t endIndex) {
  if (pBlock == NULL || pBlock->pDataBlock == NULL || startIndex < 0 || startIndex > endIndex ||
      endIndex >= pBlock->info.rows) {
    return -1;
  }

  size_t bodySize = blockDataGetSizeOfRows(pBlock, startIndex, endIndex);
  if (bodySize == 0) {
    return -1;
  }

  return (int64_t)blockDataGetSerialMetaSize(taosArrayGetSize(pBlock->pDataBlock)) + (int64_t)bodySize;
}

// return error code if failed
// pLen: return length of encoded data
int32_t blockEncodeAsRows(const SSDataBlock* pBlock, char* data, size_t dataBuflen, int32_t numOfCols, int32_t startIndex, 
                          int32_t endIndex, int32_t* pLen) {
  *pLen = 0;
  int32_t code = blockDataCheck(pBlock);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }

  // keep the same contract as blockGetEncodeSizeOfRows(), so that a direct caller can not
  // walk out of the var data offsets/meta with a negative startIndex
  if (startIndex < 0 || startIndex > endIndex || endIndex >= pBlock->info.rows) {
    uError("invalid row range, startIndex:%d endIndex:%d, rows:%" PRId64, startIndex, endIndex, pBlock->info.rows);
    return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  }

  int64_t dataLen = 0;
  int64_t bufLimit = (dataBuflen > (size_t)INT64_MAX) ? INT64_MAX : (int64_t)dataBuflen;

  // todo extract method
  int32_t* version = (int32_t*)data;
  *version = BLOCK_VERSION_1;
  data += sizeof(int32_t);

  int32_t* actualLen = (int32_t*)data;
  data += sizeof(int32_t);

  int32_t* rows = (int32_t*)data;
  *rows = pBlock->info.rows;
  data += sizeof(int32_t);
  if (*rows <= 0) {
    uError("Invalid rows %d in block", *rows);
    return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  }
  if(*rows <= endIndex) {
    uError("Invalid endIndex %d, there are %d rows in block", endIndex, *rows);
    return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  }
  int32_t realRows = endIndex - startIndex + 1;
  *rows = realRows;

  int32_t* cols = (int32_t*)data;
  *cols = numOfCols;
  data += sizeof(int32_t);

  // The top bit carries column-info presence; bits 30-29 carry scan phase.
  uint32_t* flagSegment = (uint32_t*)data;
  code = blockEncodeFlagSegment(pBlock, flagSegment);
  if (code != TSDB_CODE_SUCCESS) {
    terrno = code;
    return code;
  }

  data += sizeof(int32_t);

  uint64_t* groupId = (uint64_t*)data;
  data += sizeof(uint64_t);

  for (int32_t i = 0; i < numOfCols; ++i) {
    SColumnInfoData* pColInfoData = taosArrayGet(pBlock->pDataBlock, i);
    if (pColInfoData == NULL) {
      return terrno;
    }

    *((int8_t*)data) = pColInfoData->info.type;
    data += sizeof(int8_t);

    int32_t bytes = pColInfoData->info.bytes;
    *((int32_t*)data) = bytes;
    if (IS_DECIMAL_TYPE(pColInfoData->info.type)) {
      fillBytesForDecimalType((int32_t*)data, pColInfoData->info.type, pColInfoData->info.precision,
                              pColInfoData->info.scale);
    }
    data += sizeof(int32_t);
  }

  int32_t* colSizes = (int32_t*)data;
  data += numOfCols * sizeof(int32_t);

  dataLen = blockDataGetSerialMetaSize(numOfCols);

  int32_t numOfRows = pBlock->info.rows;
  for (int32_t col = 0; col < numOfCols; ++col) {
    SColumnInfoData* pColRes = (SColumnInfoData*)taosArrayGet(pBlock->pDataBlock, col);
    if (pColRes == NULL) {
      return terrno;
    }

    // the var data may not be stored in row order, compute the layout of the range row by row
    int32_t skipOffset = 0;
    int64_t colSize = 0;
    bool    contiguous = true;
    bool    allNull = true;
    code = colDataGetRowsLayout(pColRes, numOfRows, startIndex, endIndex, &skipOffset, &colSize, &contiguous, &allNull);
    if (code != TSDB_CODE_SUCCESS) {
      uError("failed to get column data layout, colIdx:%d colType:%d since %s", col, pColRes->info.type,
             tstrerror(code));
      return code;
    }
    if (colSize > INT32_MAX) {
      uError("invalid colSize:%" PRId64 ", colIdx:%d colType:%d while encoding block", colSize, col,
             pColRes->info.type);
      return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
    }

    // copy the null bitmap
    size_t metaSize = 0;
    if (IS_VAR_DATA_TYPE(pColRes->info.type)) {
      metaSize = realRows * sizeof(int32_t);
      if (dataLen + (int64_t)metaSize > bufLimit) goto _exit;
      if (pColRes->varmeta.offset == NULL) {
        memset(data, 0xFF, metaSize);  // no var data at all, all rows are null
      } else if (contiguous) {
        TAOS_UNUSED(memcpy(data, (char*)pColRes->varmeta.offset + (startIndex * sizeof(int32_t)), metaSize));
        TAOS_UNUSED(resetVarDataOffset((int32_t*)data, realRows));
      } else {
        // rebuild the offsets according to the row order, since the data is packed in row order below
        int32_t* pOffsets = (int32_t*)data;
        int32_t  curOffset = 0;
        for (int32_t j = 0; j < realRows; ++j) {
          int32_t rowOffset = pColRes->varmeta.offset[j + startIndex];
          if (rowOffset < 0) {
            pOffsets[j] = -1;
            continue;
          }
          pOffsets[j] = curOffset;
          curOffset += calcStrBytesByType(pColRes->info.type, pColRes->pData + rowOffset);
        }
      }
    } else {
      metaSize = BitmapLen(realRows);
      if (dataLen + (int64_t)metaSize > bufLimit) goto _exit;
      for (int32_t j = 0; j < realRows; ++j) {
        if (colDataIsNull_f(pColRes, j + startIndex)) {
          colDataSetNull_f(data, j);
        }
      }
    }

    data += metaSize;
    dataLen += metaSize;

    colSizes[col] = (int32_t)colSize;
    dataLen += colSize;
    if (dataLen > bufLimit) goto _exit;

    if (colSize > 0 && pColRes->pData != NULL) {
      if (contiguous) {
        (void)memmove(data, pColRes->pData + skipOffset, colSize);
      } else {
        char* pDst = data;
        for (int32_t j = startIndex; j <= endIndex; ++j) {
          int32_t rowOffset = pColRes->varmeta.offset[j];
          if (rowOffset < 0) {
            continue;
          }
          int32_t rowLen = calcStrBytesByType(pColRes->info.type, pColRes->pData + rowOffset);
          (void)memmove(pDst, pColRes->pData + rowOffset, rowLen);
          pDst += rowLen;
        }
      }
    }
    data += (int32_t)colSize;

    if (colSizes[col] <= 0 && !allNull && pColRes->info.type != TSDB_DATA_TYPE_NULL) {
      uError("Invalid colSize:%d colIdx:%d colType:%d while encoding block", colSizes[col], col, pColRes->info.type);
      return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
    }
    
    colSizes[col] = htonl(colSizes[col]);
    //    uError("blockEncode col bytes:%d, type:%d, size:%d, htonl size:%d", pColRes->info.bytes, pColRes->info.type,
    //    htonl(colSizes[col]), colSizes[col]);
  }

  bool* blankFill = (bool*)data;
  *blankFill = pBlock->info.blankFill;
  data += sizeof(bool);

  *actualLen = (int32_t)dataLen;
#ifndef NO_UNALIGNED_ACCESS
  *groupId = pBlock->info.id.groupId;
#else
  taosSetPUInt64Aligned(groupId, &pBlock->info.id.groupId);
#endif
  if (dataLen > bufLimit) goto _exit;

  *pLen = (int32_t)dataLen;
  return TSDB_CODE_SUCCESS;
_exit:
  uError("blockEncode dataLen:%" PRId64 ", dataBuflen:%zu", dataLen, dataBuflen);
  return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
}

static int32_t blockGetSelectedVarDataLen(const SColumnInfoData* pColumn, const int32_t* pRowIndexes,
                                          int32_t numOfRows, int64_t* pDataLen) {
  int64_t dataLen = 0;
  for (int32_t i = 0; i < numOfRows; ++i) {
    int32_t row = pRowIndexes[i];
    if (colDataIsNull_s(pColumn, row)) {
      continue;
    }
    if (NULL == pColumn->pData || pColumn->varmeta.offset[row] < 0 ||
        pColumn->varmeta.offset[row] >= pColumn->varmeta.length) {
      return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
    }
    int32_t len = calcStrBytesByType(pColumn->info.type, colDataGetData(pColumn, row));
    if (len <= 0 || len > pColumn->varmeta.length - pColumn->varmeta.offset[row] || dataLen > INT32_MAX - len) {
      return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
    }
    dataLen += len;
  }
  *pDataLen = dataLen;
  return TSDB_CODE_SUCCESS;
}

static int32_t blockCheckSelectedRows(const SSDataBlock* pBlock, const int32_t* pRowIndexes, int32_t numOfRows) {
  if (NULL == pBlock || NULL == pRowIndexes || numOfRows <= 0 || numOfRows > pBlock->info.rows) {
    return TSDB_CODE_INVALID_PARA;
  }
  for (int32_t i = 0; i < numOfRows; ++i) {
    if (pRowIndexes[i] < 0 || pRowIndexes[i] >= pBlock->info.rows) {
      return TSDB_CODE_INVALID_PARA;
    }
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t blockGetSelectedEncodeSize(const SSDataBlock* pBlock, const int32_t* pRowIndexes, int32_t numOfRows,
                                          int32_t* pSize) {
  int32_t code = blockCheckSelectedRows(pBlock, pRowIndexes, numOfRows);
  if (TSDB_CODE_SUCCESS != code) {
    return code;
  }

  int64_t totalSize = blockDataGetSerialMetaSize(taosArrayGetSize(pBlock->pDataBlock));
  for (int32_t col = 0; col < (int32_t)taosArrayGetSize(pBlock->pDataBlock); ++col) {
    const SColumnInfoData* pColumn = taosArrayGet(pBlock->pDataBlock, col);
    if (NULL == pColumn) {
      return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
    }
    int64_t dataLen = 0;
    if (IS_VAR_DATA_TYPE(pColumn->info.type)) {
      code = blockGetSelectedVarDataLen(pColumn, pRowIndexes, numOfRows, &dataLen);
      if (TSDB_CODE_SUCCESS != code) {
        return code;
      }
      totalSize += (int64_t)numOfRows * sizeof(int32_t);
    } else if (pColumn->info.type != TSDB_DATA_TYPE_NULL) {
      if (pColumn->info.bytes <= 0 || (int64_t)pColumn->info.bytes * numOfRows > INT32_MAX) {
        return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
      }
      dataLen = (int64_t)pColumn->info.bytes * numOfRows;
    }
    if (!IS_VAR_DATA_TYPE(pColumn->info.type)) {
      totalSize += BitmapLen(numOfRows);
    }
    totalSize += dataLen;
    if (totalSize > INT32_MAX) {
      return TSDB_CODE_OUT_OF_BUFFER;
    }
  }
  *pSize = (int32_t)totalSize;
  return TSDB_CODE_SUCCESS;
}

int32_t blockGetEncodeSizeOfSelectedRows(const SSDataBlock* pBlock, const int32_t* pRowIndexes, int32_t numOfRows) {
  int32_t size = 0;
  int32_t code = blockGetSelectedEncodeSize(pBlock, pRowIndexes, numOfRows, &size);
  if (TSDB_CODE_SUCCESS != code) {
    terrno = code;
    return -1;
  }
  return size;
}

int32_t blockGetEncodeMaxSizeOfSelectedRows(const SSDataBlock* pBlock, int32_t numOfRows, int32_t* pSize) {
  if (NULL == pBlock || NULL == pSize || numOfRows <= 0) {
    return TSDB_CODE_INVALID_PARA;
  }
  if (numOfRows > pBlock->info.rows) {
    return TSDB_CODE_INVALID_PARA;
  }

  int32_t code = blockDataCheck(pBlock);
  if (TSDB_CODE_SUCCESS != code) {
    return code;
  }

  int64_t totalSize = blockDataGetSerialMetaSize(taosArrayGetSize(pBlock->pDataBlock));
  for (int32_t col = 0; col < (int32_t)taosArrayGetSize(pBlock->pDataBlock); ++col) {
    const SColumnInfoData* pColumn = taosArrayGet(pBlock->pDataBlock, col);
    if (NULL == pColumn || pColumn->info.bytes < 0) {
      return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
    }

    if (IS_VAR_DATA_TYPE(pColumn->info.type)) {
      totalSize += (int64_t)numOfRows * (sizeof(int32_t) + pColumn->info.bytes);
    } else {
      totalSize += BitmapLen(numOfRows);
      if (pColumn->info.type != TSDB_DATA_TYPE_NULL) {
        totalSize += (int64_t)numOfRows * pColumn->info.bytes;
      }
    }
    if (totalSize > INT32_MAX) {
      return TSDB_CODE_OUT_OF_BUFFER;
    }
  }

  *pSize = (int32_t)totalSize;
  return TSDB_CODE_SUCCESS;
}

int32_t blockEncodeSelectedRows(const SSDataBlock* pBlock, char* data, size_t dataBuflen, int32_t numOfCols,
                                const int32_t* pRowIndexes, int32_t numOfRows, int32_t* pLen) {
  if (NULL == pBlock || NULL == data || NULL == pLen || numOfCols <= 0) {
    return TSDB_CODE_INVALID_PARA;
  }
  *pLen = 0;
  if (numOfCols != taosArrayGetSize(pBlock->pDataBlock)) {
    return TSDB_CODE_INVALID_PARA;
  }
  int32_t code = blockDataCheck(pBlock);
  if (TSDB_CODE_SUCCESS != code) {
    return code;
  }
  code = blockCheckSelectedRows(pBlock, pRowIndexes, numOfRows);
  if (TSDB_CODE_SUCCESS != code) {
    return code;
  }
  int32_t encodedLen = blockDataGetSerialMetaSize(numOfCols);
  if (encodedLen <= 0 || (size_t)encodedLen > dataBuflen) {
    return TSDB_CODE_OUT_OF_BUFFER;
  }

  char* pData = data;
  *(int32_t*)pData = BLOCK_VERSION_1;
  pData += sizeof(int32_t);
  int32_t* pActualLen = (int32_t*)pData;
  pData += sizeof(int32_t);
  *(int32_t*)pData = numOfRows;
  pData += sizeof(int32_t);
  *(int32_t*)pData = numOfCols;
  pData += sizeof(int32_t);
  *(int32_t*)pData = (1 << 31);
  pData += sizeof(int32_t);
  uint64_t* pGroupId = (uint64_t*)pData;
  pData += sizeof(uint64_t);

  for (int32_t col = 0; col < numOfCols; ++col) {
    const SColumnInfoData* pColumn = taosArrayGet(pBlock->pDataBlock, col);
    if (NULL == pColumn) {
      return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
    }
    *((int8_t*)pData) = pColumn->info.type;
    pData += sizeof(int8_t);
    *((int32_t*)pData) = pColumn->info.bytes;
    if (IS_DECIMAL_TYPE(pColumn->info.type)) {
      fillBytesForDecimalType((int32_t*)pData, pColumn->info.type, pColumn->info.precision, pColumn->info.scale);
    }
    pData += sizeof(int32_t);
  }

  int32_t* pColSizes = (int32_t*)pData;
  pData += numOfCols * sizeof(int32_t);
  for (int32_t col = 0; col < numOfCols; ++col) {
    const SColumnInfoData* pColumn = taosArrayGet(pBlock->pDataBlock, col);
    if (NULL == pColumn) {
      return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
    }
    int32_t colDataLen = 0;
    if (IS_VAR_DATA_TYPE(pColumn->info.type)) {
      int32_t offsetLen = numOfRows * sizeof(int32_t);
      if (offsetLen > dataBuflen - encodedLen) {
        return TSDB_CODE_OUT_OF_BUFFER;
      }
      int32_t* pOffsets = (int32_t*)pData;
      pData += offsetLen;
      encodedLen += offsetLen;
      for (int32_t i = 0; i < numOfRows; ++i) {
        int32_t row = pRowIndexes[i];
        if (colDataIsNull_s(pColumn, row)) {
          pOffsets[i] = -1;
          continue;
        }
        if (NULL == pColumn->pData || pColumn->varmeta.offset[row] < 0 ||
            pColumn->varmeta.offset[row] >= pColumn->varmeta.length) {
          return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
        }
        int32_t valueLen = calcStrBytesByType(pColumn->info.type, colDataGetData(pColumn, row));
        if (valueLen <= 0 || valueLen > dataBuflen - encodedLen) {
          return TSDB_CODE_OUT_OF_BUFFER;
        }
        pOffsets[i] = colDataLen;
        TAOS_MEMCPY(pData, colDataGetData(pColumn, row), valueLen);
        pData += valueLen;
        colDataLen += valueLen;
        encodedLen += valueLen;
      }
    } else {
      int32_t bitmapLen = BitmapLen(numOfRows);
      if (bitmapLen > dataBuflen - encodedLen) {
        return TSDB_CODE_OUT_OF_BUFFER;
      }
      TAOS_MEMSET(pData, 0, bitmapLen);
      for (int32_t i = 0; i < numOfRows; ++i) {
        if (colDataIsNull_f(pColumn, pRowIndexes[i])) {
          colDataSetNull_f(pData, i);
        }
      }
      pData += bitmapLen;
      encodedLen += bitmapLen;
      if (pColumn->info.type != TSDB_DATA_TYPE_NULL) {
        if (NULL == pColumn->pData || pColumn->info.bytes <= 0 ||
            pColumn->info.bytes > INT32_MAX / numOfRows) {
          return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
        }
        colDataLen = pColumn->info.bytes * numOfRows;
        if (colDataLen <= 0 || colDataLen > dataBuflen - encodedLen) {
          return TSDB_CODE_OUT_OF_BUFFER;
        }
        for (int32_t i = 0; i < numOfRows; ++i) {
          TAOS_MEMCPY(pData, colDataGetData(pColumn, pRowIndexes[i]), pColumn->info.bytes);
          pData += pColumn->info.bytes;
        }
      }
    }
    if (!IS_VAR_DATA_TYPE(pColumn->info.type)) {
      encodedLen += colDataLen;
    }
    pColSizes[col] = htonl(colDataLen);
  }
  *(bool*)pData = pBlock->info.blankFill;
  *pActualLen = encodedLen;
#ifndef NO_UNALIGNED_ACCESS
  *pGroupId = pBlock->info.id.groupId;
#else
  taosSetPUInt64Aligned(pGroupId, &pBlock->info.id.groupId);
#endif
  *pLen = encodedLen;
  return TSDB_CODE_SUCCESS;
}

static int32_t getTsColDataOffset(SSDataBlock* pBlock, int32_t* colLen, int32_t version, int32_t numOfRows,
                                  int32_t tsColSlotId, int32_t* pOffset) {
  *pOffset = 0;
  for (int32_t i = 0; i <= tsColSlotId; ++i) {
    int32_t oneColsLen = blockDecodeColumnLength(version, colLen[i]);
    if (oneColsLen < 0) {
      uError("block decode colLen:%d error, colIdx:%d", oneColsLen, i);
      terrno = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
      return terrno;
    }

    SColumnInfoData* pColInfoData = taosArrayGet(pBlock->pDataBlock, i);
    if (pColInfoData == NULL) {
      return terrno;
    }

    if (IS_VAR_DATA_TYPE(pColInfoData->info.type)) {
      *pOffset += sizeof(int32_t) * numOfRows;
    } else {
      *pOffset += BitmapLen(numOfRows);
    }
    if (i != tsColSlotId) {
      *pOffset += oneColsLen;
    }
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t blockSpecialDecodeVariableColumn(SColumnInfoData* pColumn, const char* pOffsets, const char* pPayload,
                                                int32_t payloadLen, int32_t firstRowNum, int32_t realRows) {
  if (payloadLen == 0) {
    memset(pColumn->varmeta.offset, -1, sizeof(int32_t) * realRows);
    pColumn->varmeta.length = 0;
    pColumn->reassigned = false;
    return TSDB_CODE_SUCCESS;
  }
  size_t selectedLen = 0;
  for (int32_t row = firstRowNum; row < firstRowNum + realRows; ++row) {
    int32_t valueOffset = 0;
    memcpy(&valueOffset, pOffsets + (size_t)row * sizeof(valueOffset), sizeof(valueOffset));
    if (valueOffset == -1) continue;
    if (valueOffset < 0 || (size_t)valueOffset >= (size_t)payloadLen) return blockDecodeInvalidMessage();

    size_t valueLen = 0;
    if (!blockDataValidateVariableValue(pColumn->info.type, pPayload + valueOffset,
                                        (size_t)payloadLen - (size_t)valueOffset, &valueLen)) {
      return blockDecodeInvalidMessage();
    }
    if (valueLen > INT32_MAX - selectedLen) return blockDecodeInvalidMessage();
    selectedLen += valueLen;
  }

  if (selectedLen > 0 && pColumn->varmeta.allocLen < selectedLen) {
    char* tmp = taosMemoryRealloc(pColumn->pData, selectedLen);
    if (tmp == NULL) return terrno;
    pColumn->pData = tmp;
    pColumn->varmeta.allocLen = selectedLen;
  }

  int32_t destinationOffset = 0;
  for (int32_t row = firstRowNum; row < firstRowNum + realRows; ++row) {
    int32_t valueOffset = 0;
    memcpy(&valueOffset, pOffsets + (size_t)row * sizeof(valueOffset), sizeof(valueOffset));
    if (valueOffset == -1) {
      pColumn->varmeta.offset[row - firstRowNum] = -1;
      continue;
    }

    size_t valueLen = 0;
    if (!blockDataValidateVariableValue(pColumn->info.type, pPayload + valueOffset,
                                        (size_t)payloadLen - (size_t)valueOffset, &valueLen)) {
      return blockDecodeInvalidMessage();
    }
    pColumn->varmeta.offset[row - firstRowNum] = destinationOffset;
    memcpy(pColumn->pData + destinationOffset, pPayload + valueOffset, valueLen);
    destinationOffset += valueLen;
  }

  pColumn->varmeta.length = destinationOffset;
  pColumn->reassigned = false;
  return TSDB_CODE_SUCCESS;
}

static int32_t blockSpecialDecodeLaterPartImpl(SSDataBlock* pBlock, const char* pData, int32_t tsColSlotId, TSKEY start,
                                               TSKEY end, bool bounded) {
  int32_t code = TSDB_CODE_SUCCESS;

  const char* pStart = pData;

  int32_t version = *(int32_t*)pStart;
  pStart += sizeof(int32_t);

  // total length sizeof(int32_t)
  int32_t dataLen = *(int32_t*)pStart;
  pStart += sizeof(int32_t);

  // total rows sizeof(int32_t)
  int32_t numOfRows = *(int32_t*)pStart;
  pStart += sizeof(int32_t);
  if (numOfRows <= 0) {
    uError("block decode numOfRows:%d error", numOfRows);
    terrno = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
    return terrno;
  }

  // total columns sizeof(int32_t)
  int32_t numOfCols = *(int32_t*)pStart;
  pStart += sizeof(int32_t);

  // Decode column-info presence and scan phase from the flag segment.
  uint32_t flagSeg = *(uint32_t*)pStart;
  int32_t  hasColumnInfo = blockDecodeHasColumnInfo(flagSeg);
  code = blockDecodeScanPhase(flagSeg, &pBlock->info.scanPhase);
  if (code != TSDB_CODE_SUCCESS) {
    terrno = code;
    return code;
  }
  pStart += sizeof(int32_t);

  // group id sizeof(uint64_t)
#ifndef NO_UNALIGNED_ACCESS
  pBlock->info.id.groupId = *(uint64_t*)pStart;
#else
  taosSetPUInt64Aligned(&pBlock->info.id.groupId, (uint64_t*)pStart);
#endif
  pStart += sizeof(uint64_t);

  if (pBlock->pDataBlock == NULL) {
    pBlock->pDataBlock = taosArrayInit_s(sizeof(SColumnInfoData), numOfCols);
    if (pBlock->pDataBlock == NULL) {
      return terrno;
    }
  }

  for (int32_t i = 0; i < numOfCols; ++i) {
    SColumnInfoData* pColInfoData = taosArrayGet(pBlock->pDataBlock, i);
    if (pColInfoData == NULL) {
      return terrno;
    }

    pColInfoData->info.type = *(int8_t*)pStart;
    pStart += sizeof(int8_t);

    pColInfoData->info.bytes = *(int32_t*)pStart;
    if (IS_DECIMAL_TYPE(pColInfoData->info.type)) {
      extractDecimalTypeInfoFromBytes(&pColInfoData->info.bytes, &pColInfoData->info.precision,
                                      &pColInfoData->info.scale);
    }
    pStart += sizeof(int32_t);

    if (IS_VAR_DATA_TYPE(pColInfoData->info.type)) {
      pBlock->info.hasVarCol = true;
    }
  }

  int32_t* colLen = (int32_t*)pStart;
  pStart += sizeof(int32_t) * numOfCols;

  int32_t tsColOffset;
  code = getTsColDataOffset(pBlock, colLen, version, numOfRows, tsColSlotId, &tsColOffset);
  if (code) {
    return code;
  }
  const char* pts = pStart + tsColOffset;
  int32_t     firstRowNum = getFirstNotSmallerThanTSRowNum(pts, 0, numOfRows, start);
  if (firstRowNum < 0) {
    pBlock->info.rows = 0;
    return TSDB_CODE_SUCCESS;
  }
  int32_t lastRowNumNext = getFirstBiggerThanTSRowNum(pts, firstRowNum, numOfRows, end);
  if (lastRowNumNext < 0) {
    lastRowNumNext = numOfRows;
  } else if (lastRowNumNext == 0) {
    pBlock->info.rows = 0;
    return TSDB_CODE_SUCCESS;
  }

  int32_t realRows = lastRowNumNext - firstRowNum;
  if (bounded && realRows == 0) {
    pBlock->info.rows = 0;
    return TSDB_CODE_SUCCESS;
  }
  int32_t leftRows = numOfRows - lastRowNumNext;

  code = blockDataEnsureCapacity(pBlock, realRows);
  if (code) {
    return code;
  }

  for (int32_t i = 0; i < numOfCols; ++i) {
    int32_t oneColsLen = blockDecodeColumnLength(version, colLen[i]);
    int32_t offset = 0;
    int32_t leftlen = 0;
    if (oneColsLen < 0) {
      uError("block decode colLen:%d error, colIdx:%d", oneColsLen, i);
      terrno = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
      return terrno;
    }

    SColumnInfoData* pColInfoData = taosArrayGet(pBlock->pDataBlock, i);
    if (pColInfoData == NULL) {
      return terrno;
    }

    if (IS_VAR_DATA_TYPE(pColInfoData->info.type)) {
      const char* pOffsets = pStart;
      const char* pPayload = pOffsets + (size_t)numOfRows * sizeof(int32_t);
      if (bounded) {
        code = blockSpecialDecodeVariableColumn(pColInfoData, pOffsets, pPayload, oneColsLen, firstRowNum, realRows);
        if (code != TSDB_CODE_SUCCESS) return code;
        pStart = pPayload + oneColsLen;
        pColInfoData->hasNull = true;
        continue;
      }

      pStart += sizeof(int32_t) * firstRowNum;
      memcpy(pColInfoData->varmeta.offset, pStart, sizeof(int32_t) * realRows);
      pStart += sizeof(int32_t) * realRows;

      offset = resetVarDataOffset(pColInfoData->varmeta.offset, realRows);
      if (leftRows > 0) {
        for (int32_t j = 0; j < leftRows; ++j) {
          if (*((int32_t*)pStart + j) != -1) {
            leftlen = oneColsLen - *((int32_t*)pStart + j);
          }
        }
      }
      oneColsLen -= (offset + leftlen);
      pStart += sizeof(int32_t) * leftRows;

      if (oneColsLen > 0 && pColInfoData->varmeta.allocLen < oneColsLen) {
        char* tmp = taosMemoryRealloc(pColInfoData->pData, oneColsLen);
        if (tmp == NULL) {
          return terrno;
        }

        pColInfoData->pData = tmp;
        pColInfoData->varmeta.allocLen = oneColsLen;
      }

      pColInfoData->varmeta.length = oneColsLen;
    } else {
      offset = oneColsLen / numOfRows * firstRowNum;
      if (leftRows > 0) {
        leftlen = oneColsLen / numOfRows * leftRows;
      }
      oneColsLen -= (offset + leftlen);

      if (bounded) {
        memset(pColInfoData->nullbitmap, 0, BitmapLen(realRows));
      } else {
        memcpy(pColInfoData->nullbitmap, pStart, BitmapLen(realRows));
      }
      for (int32_t j = 0; j < realRows; ++j) {
        if (BMIsNull(pStart, j + firstRowNum)) {
          colDataSetNull_f(pColInfoData->nullbitmap, j);
        }
      }
      pStart += BitmapLen(numOfRows);
    }

    pColInfoData->hasNull = true;

    if (oneColsLen > 0) {
      pStart += offset;
      memcpy(pColInfoData->pData, pStart, oneColsLen);
    } else if (!colDataIsNull_s(pColInfoData, 0) && pColInfoData->info.type != TSDB_DATA_TYPE_NULL) {
      uError("block decode colLen:%d error, colIdx:%d, type:%d", oneColsLen, i, pColInfoData->info.type);
      terrno = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
      return terrno;
    }

    pStart += oneColsLen;
    pStart += leftlen;
  }

  bool blankFill = *(bool*)pStart;
  pStart += sizeof(bool);

  pBlock->info.dataLoad = 1;
  pBlock->info.rows = realRows;
  pBlock->info.blankFill = blankFill;
  if (pStart - pData != dataLen) {
    uError("block decode msg len error, pStart:%p, pData:%p, dataLen:%d", pStart, pData, dataLen);
    terrno = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
    return terrno;
  }

  code = blockDataCheck(pBlock);
  if (code != TSDB_CODE_SUCCESS) {
    terrno = code;
    return code;
  }

  return TSDB_CODE_SUCCESS;
}

int32_t blockSpecialDecodeLaterPart(SSDataBlock* pBlock, const char* pData, int32_t tsColSlotId, TSKEY start,
                                    TSKEY end) {
  return blockSpecialDecodeLaterPartImpl(pBlock, pData, tsColSlotId, start, end, false);
}

int32_t blockSpecialDecodeLaterPartBounded(SSDataBlock* pBlock, const char* pData, size_t dataLen, int32_t tsColSlotId,
                                           TSKEY start, TSKEY end, const char** pEndPos) {
  SBlockDecodeEncodingInfo info = {0};
  int32_t                  code = blockValidateEncoding(pBlock, pData, dataLen, false, false, &info);
  if (code != TSDB_CODE_SUCCESS || !blockValidateTimestampColumn(pData, &info, tsColSlotId)) {
    return code == TSDB_CODE_SUCCESS ? blockDecodeInvalidMessage() : code;
  }
  if (pBlock->pDataBlock != NULL && taosArrayGetSize(pBlock->pDataBlock) == 0) blockDataFreeRes(pBlock);
  code = blockSpecialDecodeLaterPartImpl(pBlock, pData, tsColSlotId, start, end, true);
  if (code == TSDB_CODE_SUCCESS && pEndPos != NULL) *pEndPos = pData + info.encodedLen;
  return code;
}

int32_t getStreamBlockTS(SSDataBlock* pBlock, int32_t tsColSlotId, int32_t row, TSKEY* ts) {
  if (pBlock == NULL || ts == NULL) {
    return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  }

  if (pBlock->info.rows <= 0) {
    return TSDB_CODE_SUCCESS;
  }
  int32_t cols = taosArrayGetSize(pBlock->pDataBlock);
  if (tsColSlotId < 0 || tsColSlotId >= cols) {
    uError("Invalid tsColSlotId %d, block has %d columns", tsColSlotId, cols);
    return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  }

  SColumnInfoData* pColInfoData = taosArrayGet(pBlock->pDataBlock, tsColSlotId);
  if (pColInfoData == NULL) {
    return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  }

  *ts = *(TSKEY*)(pColInfoData->pData + row * sizeof(TSKEY));
  return TSDB_CODE_SUCCESS;
}
