/*
 * Copyright (c) 2022 TAOS Data, Inc. <jhtao@taosdata.com>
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

#include <math.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "taosudf.h"

DLL_EXPORT int32_t udf2_init() { return 0; }

DLL_EXPORT int32_t udf2_destroy() { return 0; }

DLL_EXPORT int32_t udf2_start(SUdfInterBuf* buf) {
  if(buf->buf == NULL || buf->bufLen < (sizeof(int64_t))) return TSDB_CODE_UDF_INVALID_BUFSIZE;
  *(int64_t*)(buf->buf) = 0;
  buf->bufLen = sizeof(double);
  buf->numOfResult = 1;
  return 0;
}

DLL_EXPORT int32_t udf2(SUdfDataBlock* block, SUdfInterBuf* interBuf, SUdfInterBuf* newInterBuf) {
  if(newInterBuf->buf == NULL || newInterBuf->bufLen < (sizeof(double))) return TSDB_CODE_UDF_INVALID_BUFSIZE;
  double sumSquares = 0;
  if (interBuf->numOfResult == 1) {
    sumSquares = *(double*)interBuf->buf;
  }
  int8_t numNotNull = 0;
  for (int32_t i = 0; i < block->numOfCols; ++i) {
    SUdfColumn* col = block->udfCols[i];
    // Integer arithmetic keeps a 64-bit integer result since v3.5.0.0, so an
    // expression such as `c1 + 100` may reach the UDF as BIGINT instead of
    // DOUBLE; accept the whole integer family rather than only INT/DOUBLE.
    switch (col->colMeta.type) {
      case TSDB_DATA_TYPE_TINYINT:
      case TSDB_DATA_TYPE_SMALLINT:
      case TSDB_DATA_TYPE_INT:
      case TSDB_DATA_TYPE_BIGINT:
      case TSDB_DATA_TYPE_UTINYINT:
      case TSDB_DATA_TYPE_USMALLINT:
      case TSDB_DATA_TYPE_UINT:
      case TSDB_DATA_TYPE_UBIGINT:
      case TSDB_DATA_TYPE_DOUBLE:
        break;
      default:
        return TSDB_CODE_UDF_INVALID_INPUT;
    }
  }
  for (int32_t i = 0; i < block->numOfCols; ++i) {
    for (int32_t j = 0; j < block->numOfRows; ++j) {
      SUdfColumn* col = block->udfCols[i];
      if (udfColDataIsNull(col, j)) {
        continue;
      }
      switch (col->colMeta.type) {
        case TSDB_DATA_TYPE_TINYINT: {
          char*  cell = udfColDataGetData(col, j);
          double num = (double)*(int8_t*)cell;
          sumSquares += num * num;
          break;
        }
        case TSDB_DATA_TYPE_SMALLINT: {
          char*  cell = udfColDataGetData(col, j);
          double num = (double)*(int16_t*)cell;
          sumSquares += num * num;
          break;
        }
        case TSDB_DATA_TYPE_INT: {
          char*   cell = udfColDataGetData(col, j);
          int32_t num = *(int32_t*)cell;
          sumSquares += (double)num * num;
          break;
        }
        case TSDB_DATA_TYPE_BIGINT: {
          char*   cell = udfColDataGetData(col, j);
          int64_t num = *(int64_t*)cell;
          sumSquares += (double)num * (double)num;
          break;
        }
        case TSDB_DATA_TYPE_UTINYINT: {
          char*  cell = udfColDataGetData(col, j);
          double num = (double)*(uint8_t*)cell;
          sumSquares += num * num;
          break;
        }
        case TSDB_DATA_TYPE_USMALLINT: {
          char*  cell = udfColDataGetData(col, j);
          double num = (double)*(uint16_t*)cell;
          sumSquares += num * num;
          break;
        }
        case TSDB_DATA_TYPE_UINT: {
          char*  cell = udfColDataGetData(col, j);
          double num = (double)*(uint32_t*)cell;
          sumSquares += num * num;
          break;
        }
        case TSDB_DATA_TYPE_UBIGINT: {
          char*  cell = udfColDataGetData(col, j);
          double num = (double)*(uint64_t*)cell;
          sumSquares += num * num;
          break;
        }
        case TSDB_DATA_TYPE_DOUBLE: {
          char*  cell = udfColDataGetData(col, j);
          double num = *(double*)cell;
          sumSquares += num * num;
          break;
        }
        default:
          break;
      }
      ++numNotNull;
    }
  }

  *(double*)(newInterBuf->buf) = sumSquares;
  newInterBuf->bufLen = sizeof(double);

  if (interBuf->numOfResult == 0 && numNotNull == 0) {
    newInterBuf->numOfResult = 0;
  } else {
    newInterBuf->numOfResult = 1;
  }
  return 0;
}

DLL_EXPORT int32_t udf2_finish(SUdfInterBuf* buf, SUdfInterBuf* resultData) {
  if (buf->numOfResult == 0) {
    resultData->numOfResult = 0;
    return 0;
  }
  double sumSquares = *(double*)(buf->buf);
  *(double*)(resultData->buf) = sqrt(sumSquares);
  resultData->bufLen = sizeof(double);
  resultData->numOfResult = 1;
  return 0;
}
