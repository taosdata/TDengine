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

#include "meta.h"
#include "tsdb.h"
#include "ttime.h"
#include "tutil.h"
#include "vnd.h"

#define VNODE_GET_LOAD_RESET_VALS(pVar, oVal, vType, tags)                                                    \
  do {                                                                                                        \
    int##vType##_t newVal = atomic_sub_fetch_##vType(&(pVar), (oVal));                                        \
    if (newVal < 0) {                                                                                         \
      vWarn("vgId:%d, %s, abnormal val:%" PRIi64 ", old val:%" PRIi64, TD_VID(pVnode), tags, newVal, (oVal)); \
    }                                                                                                         \
  } while (0)

int vnodeQueryOpen(SVnode *pVnode) {
  return qWorkerInit(NODE_TYPE_VNODE, TD_VID(pVnode), (void **)&pVnode->pQuery, &pVnode->msgCb);
}

void vnodeQueryPreClose(SVnode *pVnode) { qWorkerStopAllTasks((void *)pVnode->pQuery); }

void vnodeQueryClose(SVnode *pVnode) { qWorkerDestroy((void **)&pVnode->pQuery); }

int32_t fillTableColCmpr(SMetaReader *reader, SSchemaExt *pExt, int32_t numOfCol) {
  int8_t tblType = reader->me.type;
  if (withColCompress(tblType)) {
    SColCmprWrapper *p = &(reader->me.colCmpr);
    if (numOfCol != p->nCols) {
      vError("fillTableColCmpr table type:%d, col num:%d, col cmpr num:%d mismatch", tblType, numOfCol, p->nCols);
      return TSDB_CODE_APP_ERROR;
    }
    for (int i = 0; i < p->nCols; i++) {
      SColCmpr *pCmpr = &p->pColCmpr[i];
      pExt[i].colId = pCmpr->id;
      pExt[i].compress = pCmpr->alg;
    }
  }
  return 0;
}

void vnodeDebugTableMeta(STableMetaRsp *pMeta) {
  if (!(qDebugFlag & DEBUG_DEBUG)) {
    return;
  }

  qDebug("tbName:%s", pMeta->tbName);
  qDebug("stbName:%s", pMeta->stbName);
  qDebug("dbFName:%s", pMeta->dbFName);
  qDebug("dbId:%" PRId64, pMeta->dbId);
  qDebug("numOfTags:%d", pMeta->numOfTags);
  qDebug("numOfColumns:%d", pMeta->numOfColumns);
  qDebug("precision:%d", pMeta->precision);
  qDebug("tableType:%d", pMeta->tableType);
  qDebug("sversion:%d", pMeta->sversion);
  qDebug("tversion:%d", pMeta->tversion);
  qDebug("suid:%" PRIu64, pMeta->suid);
  qDebug("tuid:%" PRIu64, pMeta->tuid);
  qDebug("vgId:%d", pMeta->vgId);
  qDebug("sysInfo:%d", pMeta->sysInfo);
  if (pMeta->pSchemas) {
    for (int32_t i = 0; i < (pMeta->numOfColumns + pMeta->numOfTags); ++i) {
      SSchema *pSchema = pMeta->pSchemas + i;
      qDebug("%d col/tag: type:%d, flags:%d, colId:%d, bytes:%d, name:%s", i, pSchema->type, pSchema->flags,
             pSchema->colId, pSchema->bytes, pSchema->name);
    }
  }
}

int32_t fillTableColRef(SMetaReader *reader, SColRef *pRef, int32_t numOfCol) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t line = 0;
  int8_t tblType = reader->me.type;
  if (hasColRef(tblType)) {
    SColRefWrapper *p = &(reader->me.colRef);
    if (numOfCol != p->nCols) {
      vError("fillTableColRef table type:%d, col num:%d, col cmpr num:%d mismatch", tblType, numOfCol, p->nCols);
      code = TSDB_CODE_APP_ERROR;
      goto _return;
    }
    for (int i = 0; i < p->nCols; i++) {
      SColRef *pColRef = &p->pColRef[i];
      pRef[i].hasRef = pColRef->hasRef;
      pRef[i].id = pColRef->id;
      if (pRef[i].hasRef) {
        pRef[i].refType = pColRef->refType;
        tstrncpy(pRef[i].refSourceName, pColRef->refSourceName, TSDB_EXT_SOURCE_NAME_LEN);
        tstrncpy(pRef[i].refSchemaName, pColRef->refSchemaName, TSDB_EXT_SOURCE_SCHEMA_LEN);
        tstrncpy(pRef[i].refDbName, pColRef->refDbName, TSDB_DB_NAME_LEN);
        tstrncpy(pRef[i].refTableName, pColRef->refTableName, TSDB_TABLE_NAME_LEN);
        tstrncpy(pRef[i].refColName, pColRef->refColName, TSDB_COL_NAME_LEN);
        if (pColRef->tagCondLen > 0 && pColRef->tagCondJson) {
          pRef[i].tagCondLen = pColRef->tagCondLen;
          pRef[i].tagCondJson = taosStrdup(pColRef->tagCondJson);
          QUERY_CHECK_NULL(pRef[i].tagCondJson, code, line, _return, terrno);
        } else {
          pRef[i].tagCondLen = 0;
          pRef[i].tagCondJson = NULL;
        }
        if (pColRef->filterCondLen > 0 && pColRef->filterCondJson) {
          pRef[i].filterCondLen = pColRef->filterCondLen;
          pRef[i].filterCondJson = taosStrdup(pColRef->filterCondJson);
          QUERY_CHECK_NULL(pRef[i].filterCondJson, code, line, _return, terrno);
        } else {
          pRef[i].filterCondLen = 0;
          pRef[i].filterCondJson = NULL;
        }
      }
    }
  }

_return:
  if (TSDB_CODE_SUCCESS != code) {
    qError("%s failed since %s", __func__, tstrerror(code));
  }
  return code;
}

int32_t fillTableTagRef(SMetaReader *reader, SColRef *pRef, int32_t numOfTagRefs) {
  int8_t tblType = reader->me.type;
  if (hasTagRef(tblType)) {
    SColRefWrapper *p = &(reader->me.colRef);
    if (numOfTagRefs != p->nTagRefs) {
      vError("fillTableTagRef table type:%d, tag ref num:%d, expected:%d mismatch", tblType, numOfTagRefs, p->nTagRefs);
      return TSDB_CODE_APP_ERROR;
    }
    for (int i = 0; i < p->nTagRefs; i++) {
      SColRef *pTagRef = &p->pTagRef[i];
      pRef[i].hasRef = pTagRef->hasRef;
      pRef[i].id = pTagRef->id;
      if (pRef[i].hasRef) {
        tstrncpy(pRef[i].refDbName, pTagRef->refDbName, TSDB_DB_NAME_LEN);
        tstrncpy(pRef[i].refTableName, pTagRef->refTableName, TSDB_TABLE_NAME_LEN);
        tstrncpy(pRef[i].refColName, pTagRef->refColName, TSDB_COL_NAME_LEN);
      }
    }
  }
  return 0;
}

/*
 * Optional column-range sample carried by the table-meta request.
 *
 * The vnode folds the block SMA of a small, spread-out set of blocks into the observed
 * [min, max] of one fixed-width column, exactly like the executor's value-range sampler. The
 * result feeds the plan-time choice between value-range and hash output routing; it is an
 * observed domain, not an exact statistic, and the plan treats keys outside it by clamping
 * them to the edge shards, so an approximate sample only costs balance.
 */
#define VNODE_SAMPLE_MAX_TABLES  1024
#define VNODE_SAMPLE_BLOCKS      128
#define VNODE_SAMPLE_ROWS        32768
#define VNODE_SAMPLE_EXTRA_BLOCKS 64
#define VNODE_SAMPLE_EXTRA_ROWS  16384
#define VNODE_SAMPLE_MAX_DISTINCT 65536
/* Blocks whose SMA is folded for the value domain. One block per table for the common
 * one-block-per-child layout, so the sampled domain reaches as many tables as this budget
 * allows; reading the SMA records does not touch the data pages. */
#define VNODE_SAMPLE_SMA_BLOCKS  2048

typedef struct SVnodeColumnSample {
  long double lo;
  long double hi;
  bool        have;
  int64_t     rows;
} SVnodeColumnSample;

static bool vnodeSampleKeyType(int8_t type) {
  switch (type) {
    case TSDB_DATA_TYPE_TINYINT:
    case TSDB_DATA_TYPE_SMALLINT:
    case TSDB_DATA_TYPE_INT:
    case TSDB_DATA_TYPE_BIGINT:
    case TSDB_DATA_TYPE_UTINYINT:
    case TSDB_DATA_TYPE_USMALLINT:
    case TSDB_DATA_TYPE_UINT:
    case TSDB_DATA_TYPE_UBIGINT:
    case TSDB_DATA_TYPE_FLOAT:
    case TSDB_DATA_TYPE_DOUBLE:
    case TSDB_DATA_TYPE_TIMESTAMP:
      return true;
    default:
      return false;
  }
}

/* Response sample keys are the observed value's raw bits: integral values as themselves and
 * floating values as their IEEE representation. */
static int64_t vnodeSampleEncodeKey(int8_t type, long double value) {
  switch (type) {
    case TSDB_DATA_TYPE_FLOAT: {
      float    f = (float)value;
      uint32_t bits = 0;
      memcpy(&bits, &f, sizeof(bits));
      return (int64_t)(uint64_t)bits;
    }
    case TSDB_DATA_TYPE_DOUBLE: {
      double   d = (double)value;
      uint64_t bits = 0;
      memcpy(&bits, &d, sizeof(bits));
      return (int64_t)bits;
    }
    case TSDB_DATA_TYPE_UTINYINT:
    case TSDB_DATA_TYPE_USMALLINT:
    case TSDB_DATA_TYPE_UINT:
    case TSDB_DATA_TYPE_UBIGINT:
      return (int64_t)(uint64_t)value;
    default:
      return (int64_t)value;
  }
}

/* Decode one numeric sample value into the numerical domain used to compare and interpolate. */
static long double vnodeSampleDecodeRaw(int8_t type, int64_t raw) {
  switch (type) {
    case TSDB_DATA_TYPE_FLOAT: {
      uint32_t bits = (uint32_t)(uint64_t)raw;
      float    f = 0;
      memcpy(&f, &bits, sizeof(f));
      return (long double)f;
    }
    case TSDB_DATA_TYPE_DOUBLE: {
      uint64_t bits = (uint64_t)raw;
      double   d = 0;
      memcpy(&d, &bits, sizeof(d));
      return (long double)d;
    }
    case TSDB_DATA_TYPE_UTINYINT:  return (long double)(uint8_t)raw;
    case TSDB_DATA_TYPE_USMALLINT: return (long double)(uint16_t)raw;
    case TSDB_DATA_TYPE_UINT:      return (long double)(uint32_t)raw;
    case TSDB_DATA_TYPE_UBIGINT:   return (long double)(uint64_t)raw;
    default:                       return (long double)raw;
  }
}

/* Block SMA stores both FLOAT and DOUBLE min/max as a double bit pattern in the int64 slot. */
static long double vnodeSampleDecodeSma(int8_t type, int64_t raw) {
  if (type == TSDB_DATA_TYPE_FLOAT || type == TSDB_DATA_TYPE_DOUBLE) {
    uint64_t bits = (uint64_t)raw;
    double   d = 0;
    memcpy(&d, &bits, sizeof(d));
    return (long double)d;
  }
  return vnodeSampleDecodeRaw(type, raw);
}

static int64_t vnodeSampleRawValue(const SColumnInfoData* pCol, int32_t row) {
  const char* p = colDataGetData(pCol, row);
  switch (pCol->info.type) {
    case TSDB_DATA_TYPE_TINYINT:   return (int64_t)*(int8_t*)p;
    case TSDB_DATA_TYPE_SMALLINT:  return (int64_t)*(int16_t*)p;
    case TSDB_DATA_TYPE_INT:       return (int64_t)*(int32_t*)p;
    case TSDB_DATA_TYPE_BIGINT:
    case TSDB_DATA_TYPE_TIMESTAMP: return *(int64_t*)p;
    case TSDB_DATA_TYPE_UTINYINT:  return (int64_t)*(uint8_t*)p;
    case TSDB_DATA_TYPE_USMALLINT: return (int64_t)*(uint16_t*)p;
    case TSDB_DATA_TYPE_UINT:      return (int64_t)*(uint32_t*)p;
    case TSDB_DATA_TYPE_UBIGINT:   return (int64_t)*(uint64_t*)p;
    case TSDB_DATA_TYPE_FLOAT: {
      uint32_t bits = 0;
      memcpy(&bits, p, sizeof(bits));
      return (int64_t)(uint64_t)bits;
    }
    case TSDB_DATA_TYPE_DOUBLE: {
      uint64_t bits = 0;
      memcpy(&bits, p, sizeof(bits));
      return (int64_t)bits;
    }
    default: return 0;
  }
}

static void vnodeSampleFold(SVnodeColumnSample* pOut, long double vMin, long double vMax) {
  if (!pOut->have) {
    pOut->lo = vMin;
    pOut->hi = vMax;
    pOut->have = true;
    return;
  }
  if (vMin < pOut->lo) pOut->lo = vMin;
  if (vMax > pOut->hi) pOut->hi = vMax;
}

/* One sampling pass over one time window; uses the block SMA when present and the leading
 * rows of a block otherwise. */
static int32_t vnodeSampleWindow(SVnode* pVnode, SStorageAPI* pApi, void* pTableList, int32_t numTables,
                                 int16_t tsColId, int16_t colId, int8_t type, int32_t bytes, uint64_t suid,
                                 STimeWindow win, int8_t order, int32_t maxBlocks, int64_t maxRows,
                                 SSHashObj* pDistinct, int32_t maxDistinct, SVnodeColumnSample* pOut) {
  SQueryTableDataCond cond = {0};
  cond.order = order;
  cond.numOfCols = 2;
  cond.colList = taosMemoryCalloc(2, sizeof(SColumnInfo));
  cond.pSlotList = taosMemoryMalloc(2 * sizeof(int32_t));
  if (NULL == cond.colList || NULL == cond.pSlotList) {
    taosMemoryFree(cond.colList);
    taosMemoryFree(cond.pSlotList);
    return terrno;
  }
  /* The reader requires the primary timestamp as the first projected column. */
  cond.colList[0].type = TSDB_DATA_TYPE_TIMESTAMP;
  cond.colList[0].bytes = sizeof(int64_t);
  cond.colList[0].colId = tsColId;
  cond.pSlotList[0] = 0;
  cond.colList[1].type = type;
  cond.colList[1].bytes = bytes;
  cond.colList[1].colId = colId;
  cond.pSlotList[1] = 1;
  cond.twindows = win;
  cond.suid = suid;
  cond.type = TIMEWINDOW_RANGE_CONTAINED;
  cond.startVersion = -1;
  cond.endVersion = -1;

  SSDataBlock* pRes = NULL;
  int32_t      code = createDataBlock(&pRes);
  if (TSDB_CODE_SUCCESS == code) {
    SColumnInfoData tsCol = {0};
    tsCol.info.type = TSDB_DATA_TYPE_TIMESTAMP;
    tsCol.info.bytes = sizeof(int64_t);
    tsCol.info.colId = tsColId;
    code = blockDataAppendColInfo(pRes, &tsCol);
  }
  if (TSDB_CODE_SUCCESS == code) {
    SColumnInfoData col = {0};
    col.info.type = type;
    col.info.bytes = bytes;
    col.info.colId = colId;
    code = blockDataAppendColInfo(pRes, &col);
  }

  void* reader = NULL;
  if (TSDB_CODE_SUCCESS == code) {
    code = pApi->tsdReader.tsdReaderOpen(pVnode, &cond, pTableList, numTables, pRes, &reader,
                                         "column-range-sample", NULL);
  }

  int32_t sampled = 0;
  /*
   * The row budget is per window, not for the whole sample: every window is placed at a
   * different part of the table and must get its own rows, or the first window exhausts the
   * budget and the tail and middle windows never read anything.
   */
  int64_t windowRows = 0;
  while (TSDB_CODE_SUCCESS == code && reader != NULL && sampled < maxBlocks &&
         (maxRows <= 0 || windowRows < maxRows)) {
    bool hasNext = false;
    code = pApi->tsdReader.tsdNextDataBlock(reader, &hasNext);
    if (TSDB_CODE_SUCCESS != code || !hasNext) {
      break;
    }
    SSDataBlock* pData = NULL;
    code = pApi->tsdReader.tsdReaderRetrieveDataBlock(reader, &pData);
    if (TSDB_CODE_SUCCESS != code || NULL == pData) {
      break;
    }
    pOut->rows += pData->info.rows;
    windowRows += pData->info.rows;

    if (NULL != pDistinct && NULL != pData->pDataBlock && taosArrayGetSize(pData->pDataBlock) >= 2) {
      const SColumnInfoData* pCol = taosArrayGet(pData->pDataBlock, 1);
      if (NULL != pCol && NULL != pCol->pData && (maxDistinct <= 0 || tSimpleHashGetSize(pDistinct) < maxDistinct)) {
        for (int32_t r = 0; r < (int32_t)pData->info.rows; ++r) {
          if (colDataIsNull_s(pCol, r)) {
            continue;
          }
          int64_t raw = vnodeSampleRawValue(pCol, r);
          if (TSDB_CODE_SUCCESS != tSimpleHashPut(pDistinct, &raw, sizeof(raw), NULL, 0)) {
            break;
          }
          if (maxDistinct > 0 && tSimpleHashGetSize(pDistinct) >= maxDistinct) {
            break;
          }
        }
      }
    }

    bool    counted = false;
    bool    allHave = false;
    bool    hasNull = false;
    int64_t srcRows = 0;
    code = pApi->tsdReader.tsdReaderRetrieveBlockSMAInfo(reader, pData, &allHave, &hasNull, &srcRows);
    if (TSDB_CODE_SUCCESS != code) {
      code = TSDB_CODE_SUCCESS;
    } else if (NULL != pData->pBlockAgg && taosArrayGetSize(pData->pDataBlock) >= 2) {
      const SColumnDataAgg* pAgg = &pData->pBlockAgg[1];
      if (pAgg->numOfNull >= 0 && pAgg->numOfNull < pData->info.rows) {
        vnodeSampleFold(pOut, vnodeSampleDecodeSma(type, pAgg->min), vnodeSampleDecodeSma(type, pAgg->max));
        counted = true;
      }
    }
    if (!counted && NULL != pData->pDataBlock && taosArrayGetSize(pData->pDataBlock) >= 2) {
      const SColumnInfoData* pCol = taosArrayGet(pData->pDataBlock, 1);
      if (NULL != pCol && NULL != pCol->pData) {
        int32_t rows = TMIN((int32_t)pData->info.rows, 128);
        long double vMin = 0;
        long double vMax = 0;
        bool        have = false;
        for (int32_t r = 0; r < rows; ++r) {
          if (colDataIsNull_s(pCol, r)) {
            continue;
          }
          long double v = vnodeSampleDecodeRaw(type, vnodeSampleRawValue(pCol, r));
          if (!have) {
            vMin = vMax = v;
            have = true;
          } else {
            if (v < vMin) vMin = v;
            if (v > vMax) vMax = v;
          }
        }
        if (have) {
          vnodeSampleFold(pOut, vMin, vMax);
          counted = true;
        }
      }
    }
    if (counted) {
      ++sampled;
    }
    pApi->tsdReader.tsdReaderReleaseDataBlock(reader);
  }

  if (reader != NULL) {
    pApi->tsdReader.tsdReaderClose(reader);
  }
  if (pRes != NULL) {
    blockDataDestroy(pRes);
  }
  taosMemoryFree(cond.colList);
  taosMemoryFree(cond.pSlotList);
  return code;
}

/* Domain coverage pass: fold the per-block SMA min/max of the sampled tables without reading
 * data pages, so the observed value domain covers as many tables as the block budget allows
 * instead of only the tables whose rows one window read happened to reach. */
static int32_t vnodeSampleSmaDomain(SVnode* pVnode, SStorageAPI* pApi, void* pTableList, int32_t numTables,
                                    int16_t tsColId, int16_t colId, int8_t type, int32_t bytes, uint64_t suid,
                                    STimeWindow win, SVnodeColumnSample* pOut) {
  SQueryTableDataCond cond = {0};
  cond.order = TSDB_ORDER_ASC;
  cond.numOfCols = 2;
  cond.colList = taosMemoryCalloc(2, sizeof(SColumnInfo));
  cond.pSlotList = taosMemoryMalloc(2 * sizeof(int32_t));
  if (NULL == cond.colList || NULL == cond.pSlotList) {
    taosMemoryFree(cond.colList);
    taosMemoryFree(cond.pSlotList);
    return terrno;
  }
  cond.colList[0].type = TSDB_DATA_TYPE_TIMESTAMP;
  cond.colList[0].bytes = sizeof(int64_t);
  cond.colList[0].colId = tsColId;
  cond.pSlotList[0] = 0;
  cond.colList[1].type = type;
  cond.colList[1].bytes = bytes;
  cond.colList[1].colId = colId;
  cond.pSlotList[1] = 1;
  cond.twindows = win;
  cond.suid = suid;
  cond.type = TIMEWINDOW_RANGE_CONTAINED;
  cond.startVersion = -1;
  cond.endVersion = -1;

  SSDataBlock* pRes = NULL;
  int32_t      code = createDataBlock(&pRes);
  if (TSDB_CODE_SUCCESS == code) {
    SColumnInfoData tsCol = {0};
    tsCol.info.type = TSDB_DATA_TYPE_TIMESTAMP;
    tsCol.info.bytes = sizeof(int64_t);
    tsCol.info.colId = tsColId;
    code = blockDataAppendColInfo(pRes, &tsCol);
  }
  if (TSDB_CODE_SUCCESS == code) {
    SColumnInfoData col = {0};
    col.info.type = type;
    col.info.bytes = bytes;
    col.info.colId = colId;
    code = blockDataAppendColInfo(pRes, &col);
  }

  void* reader = NULL;
  if (TSDB_CODE_SUCCESS == code) {
    code = pApi->tsdReader.tsdReaderOpen(pVnode, &cond, pTableList, numTables, pRes, &reader,
                                         "column-range-sma-domain", NULL);
  }

  int32_t visited = 0;
  while (TSDB_CODE_SUCCESS == code && reader != NULL && visited < VNODE_SAMPLE_SMA_BLOCKS) {
    bool hasNext = false;
    code = pApi->tsdReader.tsdNextDataBlock(reader, &hasNext);
    if (TSDB_CODE_SUCCESS != code || !hasNext) {
      break;
    }
    ++visited;
    bool    allHave = false;
    bool    hasNull = false;
    int64_t srcRows = 0;
    code = pApi->tsdReader.tsdReaderRetrieveBlockSMAInfo(reader, pRes, &allHave, &hasNull, &srcRows);
    if (TSDB_CODE_SUCCESS != code) {
      code = TSDB_CODE_SUCCESS;
    } else if (pRes->pBlockAgg != NULL && taosArrayGetSize(pRes->pDataBlock) >= 2) {
      const SColumnDataAgg* pAgg = &pRes->pBlockAgg[1];
      if (pAgg->numOfNull >= 0 && srcRows > 0 && pAgg->numOfNull < srcRows) {
        vnodeSampleFold(pOut, vnodeSampleDecodeSma(type, pAgg->min), vnodeSampleDecodeSma(type, pAgg->max));
      }
    }
    pApi->tsdReader.tsdReaderReleaseDataBlock(reader);
  }
  if (reader != NULL) {
    pApi->tsdReader.tsdReaderClose(reader);
  }
  if (pRes != NULL) {
    blockDataDestroy(pRes);
  }
  taosMemoryFree(cond.colList);
  taosMemoryFree(cond.pSlotList);
  return code;
}

/* The time span of the first few sampled tables, used to place the tail and middle passes. */
static bool vnodeSampleTableSpan(SVnode* pVnode, SStorageAPI* pApi, SArray* pTables, bool scanTail,
                                 int64_t* pFirst, int64_t* pLast) {
  if (NULL == pApi->tsdReader.collectTableFileRanges) {
    return false;
  }
  bool    have = false;
  int64_t first = 0;
  int64_t last = 0;
  int32_t num = (int32_t)taosArrayGetSize(pTables);
  /* The head places the window passes; a timestamp sample also reads the tail tables, whose
   * upper bound is the true end of a monotone primary key. */
  for (int32_t i = 0; i < num; ++i) {
    if (!scanTail && i >= 4) {
      break;
    }
    if (scanTail && num > 8 && i >= 4 && i < num - 4) {
      continue;
    }
    STableKeyInfo* pKey = taosArrayGet(pTables, i);
    if (NULL == pKey) {
      continue;
    }
    SArray* pRanges = NULL;
    if (TSDB_CODE_SUCCESS != pApi->tsdReader.collectTableFileRanges(pVnode, pKey->uid, INT64_MIN, INT64_MAX, &pRanges) ||
        NULL == pRanges) {
      taosArrayDestroy(pRanges);
      continue;
    }
    int32_t rangeNum = (int32_t)taosArrayGetSize(pRanges);
    for (int32_t j = 0; j < rangeNum; ++j) {
      const SFileRangeUnit* pUnit = taosArrayGet(pRanges, j);
      if (NULL == pUnit) {
        continue;
      }
      if (!have) {
        first = pUnit->firstKey;
        last = pUnit->lastKey;
        have = true;
      } else {
        if (pUnit->firstKey < first) first = pUnit->firstKey;
        if (pUnit->lastKey > last) last = pUnit->lastKey;
      }
    }
    taosArrayDestroy(pRanges);
  }
  if (have) {
    *pFirst = first;
    *pLast = last;
  }
  return have;
}

/*
 * Resolve one column of a table/stable and fold its sampled domain into pRsp. A column that is
 * missing, lacks SMA, or has a type the range contract cannot route yields have = 0, which the
 * planner treats as "no sample" (hash routing).
 */
static void vnodeSampleTableColumnRange(SVnode* pVnode, const char* tbName, const STableColumnRangeReq* pReq,
                                        STableColumnRangeRsp* pRsp) {
  int64_t t0Us = taosGetTimestampUs();
  pRsp->version = TABLE_COLUMN_RANGE_VERSION;
  pRsp->code = 0;
  pRsp->colId = -1;
  pRsp->have = 0;

  SMetaReader mr = {0};
  metaReaderDoInit(&mr, pVnode->pMeta, META_READER_LOCK, 0);
  if (metaGetTableEntryByName(&mr, tbName) < 0) {
    metaReaderClear(&mr);
    return;
  }

  int8_t   tbType = mr.me.type;
  if ((pReq->flags & (TABLE_COLUMN_RANGE_FLAG_SORT_KEY | TABLE_COLUMN_RANGE_FLAG_TIME_RANGE)) &&
      TSDB_SUPER_TABLE != tbType) {
    metaReaderClear(&mr);
    return;
  }
  uint64_t uid = mr.me.uid;
  uint64_t suid = 0;
  int16_t  colId = -1;
  int8_t   colType = 0;
  int32_t  colBytes = 0;
  int16_t  tsColId = 0;
  bool     smaOn = false;

  const SSchemaWrapper* pRowSchema = NULL;
  SMetaReader           stbReader = {0};
  bool                  stbReaderOpen = false;
  if (TSDB_SUPER_TABLE == tbType) {
    pRowSchema = &mr.me.stbEntry.schemaRow;
    suid = mr.me.uid;
  } else if (TSDB_NORMAL_TABLE == tbType) {
    pRowSchema = &mr.me.ntbEntry.schemaRow;
  } else if (TSDB_CHILD_TABLE == tbType) {
    suid = mr.me.ctbEntry.suid;
    metaReaderDoInit(&stbReader, pVnode->pMeta, META_READER_NOLOCK, 0);
    stbReaderOpen = true;
    if (metaReaderGetTableEntryByUid(&stbReader, suid) == 0) {
      pRowSchema = &stbReader.me.stbEntry.schemaRow;
    }
  }

  if (NULL != pRowSchema && pRowSchema->nCols > 0) {
    tsColId = pRowSchema->pSchema[0].colId;
    for (int32_t i = 0; i < pRowSchema->nCols; ++i) {
      const SSchema* pCol = &pRowSchema->pSchema[i];
      if (0 == taosStrcasecmp(pCol->name, pReq->colName)) {
        colId = pCol->colId;
        colType = pCol->type;
        colBytes = pCol->bytes;
        smaOn = IS_BSMA_ON(pCol);
        break;
      }
    }
  }
  if (stbReaderOpen) {
    metaReaderClear(&stbReader);
  }
  metaReaderClear(&mr);

  if (colId < 0 || !smaOn || !vnodeSampleKeyType(colType)) {
    return;
  }

  SArray* pTables = taosArrayInit(16, sizeof(STableKeyInfo));
  if (NULL == pTables) {
    return;
  }
  if (TSDB_SUPER_TABLE == tbType) {
    SArray* pChildren = NULL;
    if (metaGetChildUidsOfSuperTable(pVnode->pMeta, uid, &pChildren) != 0 || NULL == pChildren) {
      taosArrayDestroy(pChildren);
      taosArrayDestroy(pTables);
      return;
    }
    int32_t total = (int32_t)taosArrayGetSize(pChildren);
    int32_t pick = TMIN(total, VNODE_SAMPLE_MAX_TABLES);
    for (int32_t i = 0; i < pick; ++i) {
      int32_t      idx = (int32_t)((int64_t)i * total / pick);
      tb_uid_t*    pUid = taosArrayGet(pChildren, idx);
      STableKeyInfo key = {.uid = (NULL != pUid) ? *pUid : 0};
      if (0 != key.uid && NULL == taosArrayPush(pTables, &key)) {
        break;
      }
    }
    taosArrayDestroy(pChildren);
  } else {
    STableKeyInfo key = {.uid = uid};
    if (NULL == taosArrayPush(pTables, &key)) {
      taosArrayDestroy(pTables);
      return;
    }
  }
  int32_t numTables = (int32_t)taosArrayGetSize(pTables);
  if (numTables <= 0) {
    taosArrayDestroy(pTables);
    return;
  }
  SStorageAPI api = {0};
  initStorageAPI(&api);

  int64_t firstTs = 0;
  int64_t lastTs = 0;
  bool    haveSpan = vnodeSampleTableSpan(pVnode, &api, pTables, colId == tsColId, &firstTs, &lastTs);
  STimeWindow span = {.skey = haveSpan ? firstTs : INT64_MIN, .ekey = haveSpan ? lastTs : INT64_MAX};

  if (colId == tsColId) {
    /*
     * The primary timestamp is the reader's mandatory first projection, so the two-column
     * sample reader rejects a duplicate timestamp column and returns no rows. Its domain is
     * already known from the sampled tables' file ranges; skip the SMA and data passes.
     */
    if (haveSpan && lastTs >= firstTs) {
      pRsp->have = 1;
      pRsp->type = colType;
      pRsp->colId = colId;
      pRsp->lo = vnodeSampleEncodeKey(colType, (long double)firstTs);
      pRsp->hi = vnodeSampleEncodeKey(colType, (long double)lastTs);
      pRsp->rows = 1;
    }
    taosArrayDestroy(pTables);
    return;
  }

  SVnodeColumnSample sample = {0};
  SSHashObj* pDistinct = (pReq->flags & TABLE_COLUMN_RANGE_FLAG_DISTINCT) ? tSimpleHashInit(4096, taosFastHash) : NULL;

  /* The domain comes from the block SMA over as many tables as the budget allows; the window
   * reads below only sharpen the estimate and collect the distinct-count sample. */
  (void)vnodeSampleSmaDomain(pVnode, &api, TARRAY_DATA(pTables), numTables, tsColId, colId, colType, colBytes, suid,
                             span, &sample);

  int32_t code = vnodeSampleWindow(pVnode, &api, TARRAY_DATA(pTables), numTables, tsColId, colId, colType, colBytes,
                                   suid, span, TSDB_ORDER_ASC, VNODE_SAMPLE_BLOCKS,
                                   VNODE_SAMPLE_ROWS, pDistinct, VNODE_SAMPLE_MAX_DISTINCT, &sample);
  if (TSDB_CODE_SUCCESS == code && haveSpan && lastTs > firstTs + 16) {
    int64_t width = lastTs - firstTs;
    /*
     * The head pass reports the first rows' minimum, not the column's true end: a key that climbs
     * with the data (an id, a counter, a timestamp) reaches its maximum only near the last row.
     * A descending pass over the same span starts at that last row, so one extra small read gives
     * the real upper end. The middle window keeps the estimate honest for keys that are not
     * monotone.
     */
    (void)vnodeSampleWindow(pVnode, &api, TARRAY_DATA(pTables), numTables, tsColId, colId, colType, colBytes,
                            suid, span, TSDB_ORDER_DESC, VNODE_SAMPLE_EXTRA_BLOCKS,
                            VNODE_SAMPLE_EXTRA_ROWS, pDistinct, VNODE_SAMPLE_MAX_DISTINCT, &sample);
    STimeWindow mid = {.skey = firstTs + width / 2 - width / 64, .ekey = firstTs + width / 2 + width / 64};
    (void)vnodeSampleWindow(pVnode, &api, TARRAY_DATA(pTables), numTables, tsColId, colId, colType, colBytes,
                            suid, mid, TSDB_ORDER_ASC, VNODE_SAMPLE_EXTRA_BLOCKS,
                            VNODE_SAMPLE_EXTRA_ROWS, pDistinct, VNODE_SAMPLE_MAX_DISTINCT, &sample);
  }

  if (NULL != pDistinct) {
    pRsp->distinct = (int64_t)tSimpleHashGetSize(pDistinct);
    tSimpleHashCleanup(pDistinct);
  }
  if (sample.have) {
    pRsp->have = 1;
    pRsp->type = colType;
    pRsp->colId = colId;
    pRsp->lo = vnodeSampleEncodeKey(colType, sample.lo);
    pRsp->hi = vnodeSampleEncodeKey(colType, sample.hi);
    pRsp->rows = sample.rows;
  }
  vDebug("vgId:%d, column range sample tb:%s col:%s tables:%d have:%d rows:%" PRId64 " distinct:%" PRId64
        " lo:%" PRId64 " hi:%" PRId64 " took:%" PRId64 "us",
        TD_VID(pVnode), tbName, pReq->colName, numTables, (int)pRsp->have, pRsp->rows, pRsp->distinct, pRsp->lo,
        pRsp->hi, taosGetTimestampUs() - t0Us);
  taosArrayDestroy(pTables);
}

// Per-batch cache of decoded super table entries used by vnodeGetBatchMeta.
// A batch typically carries many children of the same super table and every
// child response needs the parent entry (name, suid, owner, security level,
// row/tag schema and column compression). The entry is decoded once under the
// caller's meta read lock and reused for the rest of the batch.
typedef struct SVnodeStbMetaCacheEntry {
  SMetaReader mr;
  int64_t     tableEntryGen;  // vnode metadata generation at decode time
  bool        valid;          // set only after a successful decode
} SVnodeStbMetaCacheEntry;

static void vnodeStbMetaCacheFree(void *p) {
  SVnodeStbMetaCacheEntry **ppEntry = (SVnodeStbMetaCacheEntry **)p;
  if (ppEntry != NULL && *ppEntry != NULL) {
    metaReaderClear(&(*ppEntry)->mr);
    taosMemoryFree(*ppEntry);
    *ppEntry = NULL;
  }
}

// Return the cached reader for suid, creating a NOLOCK reader on first use (or
// resetting one whose txn does not match). The caller holds the meta read lock
// through mer1, so a NOLOCK reader is safe to decode with here. *pNeedRead is
// true when the caller must issue metaReaderGetTableEntryByUid and then mark
// the entry valid.
static int32_t vnodeStbMetaCacheAcquire(SVnode *pVnode, SHashObj *pCache, tb_uid_t suid, int64_t txnId,
                                        SMetaReader **ppReader, SVnodeStbMetaCacheEntry **ppEntry,
                                        bool *pNeedRead) {
  // The caller holds the meta read lock through mer1. tableEntryGen is bumped by
  // every metadata entry update, so comparing it keeps a cached parent from going
  // stale after a concurrent ALTER/DROP between messages of the same batch while
  // staying an O(1), lock-free check.
  int64_t tableEntryGen = atomic_load_64(&pVnode->pMeta->tableEntryGen);

  SVnodeStbMetaCacheEntry **pSlot = (SVnodeStbMetaCacheEntry **)taosHashGet(pCache, &suid, sizeof(suid));
  SVnodeStbMetaCacheEntry  *pEntry = (pSlot != NULL) ? *pSlot : NULL;
  if (pEntry != NULL && pEntry->valid && pEntry->mr.txnId == txnId && pEntry->tableEntryGen == tableEntryGen) {
    *ppReader = &pEntry->mr;
    *ppEntry = pEntry;
    *pNeedRead = false;
    return TSDB_CODE_SUCCESS;
  }

  if (pEntry == NULL) {
    pEntry = (SVnodeStbMetaCacheEntry *)taosMemoryCalloc(1, sizeof(*pEntry));
    if (pEntry == NULL) {
      return terrno;
    }
    int32_t code = taosHashPut(pCache, &suid, sizeof(suid), &pEntry, sizeof(pEntry));
    if (code != 0) {
      taosMemoryFree(pEntry);
      return code;
    }
  } else {
    metaReaderClear(&pEntry->mr);
  }

  metaReaderDoInit(&pEntry->mr, pVnode->pMeta, META_READER_NOLOCK, txnId);
  pEntry->tableEntryGen = tableEntryGen;
  pEntry->valid = false;
  *ppReader = &pEntry->mr;
  *ppEntry = pEntry;
  *pNeedRead = true;
  return TSDB_CODE_SUCCESS;
}

static int32_t vnodeGetTableMetaImpl(SVnode *pVnode, SRpcMsg *pMsg, bool direct, SHashObj *pStbMetaCache) {
  STableInfoReq  infoReq = {0};
  STableMetaRsp  metaRsp = {0};
  SMetaReader    mer1 = {0};
  SMetaReader    mer2 = {0};
  SMetaReader   *pStbReader = NULL;
  char           tableFName[TSDB_TABLE_FNAME_LEN];
  bool           reqTbUid = false;
  SRpcMsg        rpcMsg = {0};
  int32_t        code = 0;
  int32_t        rspLen = 0;
  void          *pRsp = NULL;
  SSchemaWrapper schema = {0};
  SSchemaWrapper schemaTag = {0};
  uint8_t        autoCreateCtb = 0;
  SSchema       *pMergedCols = NULL;  // vchild: vstb row schema + own (extension) columns
  SColRef       *pMergedRefs = NULL;  // vchild: persisted colRef + own column refs
  int32_t        nMergedCols = 0;
  SSchema       *pMergedTags = NULL;  // vchild: vstb tag schema + own (extension) tags
  int32_t        nMergedTags = 0;

  // decode req
  if (tDeserializeSTableInfoReq(pMsg->pCont, pMsg->contLen, &infoReq) != 0) {
    code = terrno;
    goto _exit4;
  }
  autoCreateCtb = infoReq.autoCreateCtb;

  /*
   * An optional column-range request is appended after the table-meta body as its own frame.
   * The meta body starts with SMsgHead followed by the request frame; the appended frame begins
   * at the end of that frame.
   */
  bool                 hasRangeReq = false;
  STableColumnRangeReq rangeReq = {0};
  int32_t              reqHeadLen = (int32_t)sizeof(SMsgHead);
  if (pMsg->contLen >= reqHeadLen + (int32_t)sizeof(int32_t)) {
    int32_t frameLen = 0;
    memcpy(&frameLen, (const char*)pMsg->pCont + reqHeadLen, sizeof(frameLen));
    int64_t consumed = (int64_t)reqHeadLen + (int64_t)sizeof(int32_t) + frameLen;
    if (frameLen >= 0 && consumed + (int32_t)sizeof(int32_t) <= pMsg->contLen) {
      if (tDeserializeSTableColumnRangeReq((char*)pMsg->pCont + consumed, pMsg->contLen - (int32_t)consumed,
                                           &rangeReq) == 0 &&
          rangeReq.version == TABLE_COLUMN_RANGE_VERSION && rangeReq.colName[0] != '\0') {
        hasRangeReq = true;
      }
    }
  }

  if (infoReq.option == REQ_OPT_TBUID) reqTbUid = true;
  metaRsp.dbId = pVnode->config.dbId;
  tstrncpy(metaRsp.tbName, infoReq.tbName, TSDB_TABLE_NAME_LEN);
  (void)memcpy(metaRsp.dbFName, infoReq.dbFName, sizeof(metaRsp.dbFName));

  if (!reqTbUid) {
    (void)snprintf(tableFName, TSDB_TABLE_FNAME_LEN, "%s.%s", infoReq.dbFName, infoReq.tbName);
    if (pVnode->mounted) tTrimMountPrefix(tableFName);
    code = vnodeValidateTableHash(pVnode, tableFName);
    if (code) {
      goto _exit4;
    }
  }

  // query meta
  metaReaderDoInit(&mer1, pVnode->pMeta, META_READER_LOCK, infoReq.txnId);
  if (reqTbUid) {
    SET_ERRNO(0);
    uint64_t tbUid = taosStr2UInt64(infoReq.tbName, NULL, 10);
    if (ERRNO == ERANGE || tbUid == 0) {
      code = TSDB_CODE_TDB_TABLE_NOT_EXIST;
      goto _exit3;
    }
    // Read the entry by uid once. The by-name lookup that used to follow only
    // re-resolved the same record; both readers apply metaApplyTxnVisibility
    // with the request txn id, so the visibility rules are unchanged.
    if ((code = metaReaderGetTableEntryByUid(&mer1, tbUid)) < 0) {
      TAOS_CHECK_GOTO(code, NULL, _exit3);
    }
    tstrncpy(metaRsp.tbName, mer1.me.name, TSDB_TABLE_NAME_LEN);
  } else if (metaGetTableEntryByName(&mer1, infoReq.tbName) < 0) {
    code = terrno;
    goto _exit3;
  }

  metaRsp.tableType = mer1.me.type;
  metaRsp.vgId = TD_VID(pVnode);
  metaRsp.tuid = mer1.me.uid;
  metaRsp.isAudit = pVnode->config.isAudit ? 1 : 0;

  switch (mer1.me.type) {
    case TSDB_SUPER_TABLE: {
      tstrncpy(metaRsp.stbName, mer1.me.name, sizeof(metaRsp.stbName));
      schema = mer1.me.stbEntry.schemaRow;
      schemaTag = mer1.me.stbEntry.schemaTag;
      metaRsp.suid = mer1.me.uid;
      metaRsp.virtualStb = TABLE_IS_VIRTUAL(mer1.me.flags);
      metaRsp.ownerId = mer1.me.stbEntry.ownerId;
      metaRsp.secLvl = mer1.me.stbEntry.securityLevel;
      break;
    }
    case TSDB_CHILD_TABLE:
    case TSDB_VIRTUAL_CHILD_TABLE:{
      pStbReader = &mer2;
      bool needRead = true;
      // Reuse the cached parent only for plain children. A virtual child
      // validates its persisted colRef/tag refs against the parent's row/tag
      // schema, so sharing a parent snapshot across the batch could turn a
      // concurrent ALTER STB into a spurious mismatch error; read it fresh.
      if (pStbMetaCache != NULL && mer1.me.type == TSDB_CHILD_TABLE) {
        SVnodeStbMetaCacheEntry *pStbEntry = NULL;
        code = vnodeStbMetaCacheAcquire(pVnode, pStbMetaCache, mer1.me.ctbEntry.suid, infoReq.txnId, &pStbReader,
                                        &pStbEntry, &needRead);
        if (code != TSDB_CODE_SUCCESS) goto _exit2;
        if (needRead) {
          if ((code = metaReaderGetTableEntryByUid(pStbReader, mer1.me.ctbEntry.suid)) < 0) goto _exit2;
          pStbEntry->valid = true;
        }
      } else {
        metaReaderDoInit(&mer2, pVnode->pMeta, META_READER_NOLOCK, infoReq.txnId);
        if ((code = metaReaderGetTableEntryByUid(&mer2, mer1.me.ctbEntry.suid)) < 0) goto _exit2;
      }

      tstrncpy(metaRsp.stbName, pStbReader->me.name, sizeof(metaRsp.stbName));
      metaRsp.suid = pStbReader->me.uid;
      metaRsp.ownerId = pStbReader->me.stbEntry.ownerId;  // child table inherits ownerId from stb
      metaRsp.secLvl = pStbReader->me.stbEntry.securityLevel;  // child table inherits secLvl from stb
      schema = pStbReader->me.stbEntry.schemaRow;
      schemaTag = pStbReader->me.stbEntry.schemaTag;
      break;
    }
    case TSDB_NORMAL_TABLE:
      metaRsp.secLvl = pVnode->config.securityLevel;  // normal table inherits secLvl from vnode config
    case TSDB_VIRTUAL_NORMAL_TABLE: {
      schema = mer1.me.ntbEntry.schemaRow;
      schemaTag = mer1.me.ntbEntry.schemaTag;  // normal/virtual-normal tables may own tags
      metaRsp.ownerId = mer1.me.ntbEntry.ownerId;
      break;
    }
    default: {
      vError("vnodeGetTableMeta get invalid table type:%d", mer1.me.type);
      goto _exit3;
    }
  }

  // For a virtual child table, build the merged column view first: vstb row schema followed
  // by the vchild's own (extension) columns, persisted colRef followed by own column refs.
  nMergedCols = schema.nCols;
  if (mer1.me.type == TSDB_VIRTUAL_CHILD_TABLE) {
    code = metaBuildMergedColView(&mer1.me, &schema, &pMergedCols, &pMergedRefs, &nMergedCols);
    if (code) {
      vError("vgId:%d, vnodeGetTableMeta build merged col view for %s failed since %s", TD_VID(pVnode),
             infoReq.tbName, tstrerror(code));
      goto _exit;
    }
    // merged tag view: vstb tag schema followed by the vchild's own (extension) tags
    nMergedTags = schemaTag.nCols;
    code = metaBuildMergedTagView(&mer1.me, &schemaTag, &pMergedTags, &nMergedTags);
    if (code) {
      vError("vgId:%d, vnodeGetTableMeta build merged tag view for %s failed since %s", TD_VID(pVnode),
             infoReq.tbName, tstrerror(code));
      goto _exit;
    }
  }

  metaRsp.numOfTags = (mer1.me.type == TSDB_VIRTUAL_CHILD_TABLE) ? nMergedTags : schemaTag.nCols;
  metaRsp.numOfColumns = nMergedCols;
  metaRsp.precision = pVnode->config.tsdbCfg.precision;
  metaRsp.sversion = schema.version;
  metaRsp.tversion = schemaTag.version;
  metaRsp.pSchemas = (SSchema *)taosMemoryMalloc(sizeof(SSchema) * (metaRsp.numOfColumns + metaRsp.numOfTags));
  metaRsp.pSchemaExt = (SSchemaExt *)taosMemoryCalloc(metaRsp.numOfColumns, sizeof(SSchemaExt));
  if (NULL == metaRsp.pSchemas || NULL == metaRsp.pSchemaExt) {
    code = terrno;
    goto _exit;
  }
  if (pMergedCols) {
    (void)memcpy(metaRsp.pSchemas, pMergedCols, sizeof(SSchema) * nMergedCols);
  } else {
    (void)memcpy(metaRsp.pSchemas, schema.pSchema, sizeof(SSchema) * schema.nCols);
  }
  if (pMergedTags) {
    (void)memcpy(metaRsp.pSchemas + metaRsp.numOfColumns, pMergedTags, sizeof(SSchema) * nMergedTags);
  } else if (schemaTag.nCols) {
    (void)memcpy(metaRsp.pSchemas + metaRsp.numOfColumns, schemaTag.pSchema, sizeof(SSchema) * schemaTag.nCols);
  }
  if (metaRsp.pSchemaExt) {
    SMetaReader *pReader =
        (mer1.me.type == TSDB_CHILD_TABLE || mer1.me.type == TSDB_VIRTUAL_CHILD_TABLE) ? pStbReader : &mer1;
    // col compress/ext schema of the vstb part only; own columns keep zeroed ext schema
    code = fillTableColCmpr(pReader, metaRsp.pSchemaExt, schema.nCols);
    if (code < 0) {
      goto _exit;
    }
    for (int32_t i = 0; i < metaRsp.numOfColumns; i++) {
      metaRsp.pSchemaExt[i].colId = metaRsp.pSchemas[i].colId;
      if (i < schema.nCols) {
        if (pReader->me.pExtSchemas) {
          metaRsp.pSchemaExt[i].typeMod = pReader->me.pExtSchemas[i].typeMod;
        }
      } else if (mer1.me.type == TSDB_VIRTUAL_CHILD_TABLE && mer1.me.own.pOwnColExtSchemas != NULL &&
                 mer1.me.own.nOwnCols == metaRsp.numOfColumns - schema.nCols) {
        // every producer path allocates the own ext area with nOwnCols entries, so a non-NULL
        // array covers the whole own range; the count check keeps that local instead of assumed
        metaRsp.pSchemaExt[i].typeMod = mer1.me.own.pOwnColExtSchemas[i - schema.nCols].typeMod;
      }
    }
  } else {
    code = TSDB_CODE_OUT_OF_MEMORY;
    goto _exit;
  }
  if (hasColRef(mer1.me.type)) {
    metaRsp.rversion = mer1.me.colRef.version;
    if (pMergedRefs) {
      // merged view already validated (persisted colRef aligned with the vstb schema) and
      // deep-copied by metaBuildMergedColView; transfer ownership to the response
      metaRsp.pColRefs = pMergedRefs;
      pMergedRefs = NULL;
    } else {
      metaRsp.pColRefs = (SColRef*)taosMemoryCalloc(metaRsp.numOfColumns, sizeof(SColRef));
      if (metaRsp.pColRefs) {
        code = fillTableColRef(&mer1, metaRsp.pColRefs, metaRsp.numOfColumns);
        if (code < 0) {
          goto _exit;
        }
      }
    }
    metaRsp.numOfColRefs = metaRsp.numOfColumns;

    // Fill tag references
    if (mer1.me.colRef.nTagRefs > 0) {
      metaRsp.pTagRefs = (SColRef*)taosMemoryCalloc(mer1.me.colRef.nTagRefs, sizeof(SColRef));
      if (metaRsp.pTagRefs) {
        code = fillTableTagRef(&mer1, metaRsp.pTagRefs, mer1.me.colRef.nTagRefs);
        if (code < 0) {
          taosMemoryFreeClear(metaRsp.pTagRefs);
          goto _exit;
        }
      } else {
        code = terrno;
        goto _exit;
      }
      metaRsp.numOfTagRefs = mer1.me.colRef.nTagRefs;
    } else {
      metaRsp.pTagRefs = NULL;
      metaRsp.numOfTagRefs = 0;
    }
  } else {
    metaRsp.pColRefs = NULL;
    metaRsp.numOfColRefs = 0;
    metaRsp.pTagRefs = NULL;
    metaRsp.numOfTagRefs = 0;
  }

  // Fill series
  if (mer1.me.series.nSeries > 0) {
    metaRsp.numOfSeries = mer1.me.series.nSeries;
    metaRsp.pSeries = taosMemoryCalloc(mer1.me.series.nSeries, sizeof(SSeriesEntry));
    if (metaRsp.pSeries) {
      for (int32_t i = 0; i < mer1.me.series.nSeries; i++) {
        SSeriesEntry *src = &mer1.me.series.pSeries[i];
        SSeriesEntry *dst = &metaRsp.pSeries[i];
        tstrncpy(dst->alias, src->alias, TSDB_COL_NAME_LEN);
        tstrncpy(dst->sourceName, src->sourceName, TSDB_EXT_SOURCE_NAME_LEN);
        tstrncpy(dst->dbName, src->dbName, TSDB_DB_NAME_LEN);
        tstrncpy(dst->measurementName, src->measurementName, TSDB_TABLE_NAME_LEN);
        dst->tagCondLen = src->tagCondLen;
        dst->tagCondJson = src->tagCondJson ? taosStrdup(src->tagCondJson) : NULL;
      }
    } else {
      code = terrno;
      goto _exit;
    }
  } else {
    metaRsp.numOfSeries = 0;
    metaRsp.pSeries = NULL;
  }

  code = tCloneVtableReferenceExt(&mer1.me.referenceExt, &metaRsp.referenceExt);
  if (code != TSDB_CODE_SUCCESS) goto _exit;

  // RECORD_RECV_TIME: the hidden receive-time column (always the last column) is internal. Strip it from the meta
  // returned to clients and tell them through recordRecvTime that it exists, so the parser can resolve _recv_time.
  metaRsp.recordRecvTime = 0;
  if (!hasColRef(mer1.me.type) && HAS_RECV_TIME_COL(metaRsp.pSchemas, metaRsp.numOfColumns)) {
    if (metaRsp.numOfTags > 0) {
      (void)memmove(&metaRsp.pSchemas[metaRsp.numOfColumns - 1], &metaRsp.pSchemas[metaRsp.numOfColumns],
                    sizeof(SSchema) * metaRsp.numOfTags);
    }
    metaRsp.numOfColumns--;
    metaRsp.recordRecvTime = 1;
  }
  vnodeDebugTableMeta(&metaRsp);

  /*
   * Sample the requested column after releasing the meta readers: the sampler opens its own meta
   * reader, and a second read lock behind a queued writer could stall this handler.
   */
  STableColumnRangeRsp rangeRsp = {0};
  int32_t              rangeLen = 0;
  if (hasRangeReq) {
    metaReaderClear(&mer2);
    memset(&mer2, 0, sizeof(mer2));
    metaReaderClear(&mer1);
    memset(&mer1, 0, sizeof(mer1));

    vnodeSampleTableColumnRange(pVnode, infoReq.tbName, &rangeReq, &rangeRsp);
    rangeLen = tSerializeSTableColumnRangeRsp(NULL, 0, &rangeRsp);
    if (rangeLen < 0) {
      code = terrno;
      goto _exit;
    }
  }

  // encode and send response
  rspLen = tSerializeSTableMetaRsp(NULL, 0, &metaRsp);
  if (rspLen < 0) {
    code = terrno;
    goto _exit;
  }

  int32_t totalLen = rspLen + rangeLen;
  if (direct) {
    pRsp = rpcMallocCont(totalLen);
  } else {
    pRsp = taosMemoryCalloc(1, totalLen);
  }

  if (pRsp == NULL) {
    code = terrno;
    goto _exit;
  }

  int32_t metaLen = tSerializeSTableMetaRsp(pRsp, rspLen, &metaRsp);
  if (metaLen < 0) {
    code = terrno;
    goto _exit;
  }
  rspLen = metaLen;
  if (hasRangeReq) {
    int32_t n = tSerializeSTableColumnRangeRsp((char*)pRsp + metaLen, rangeLen, &rangeRsp);
    if (n < 0) {
      code = terrno;
      goto _exit;
    }
    rspLen = metaLen + n;
  }

_exit:
  taosMemoryFreeClear(pMergedCols);
  taosMemoryFreeClear(pMergedTags);
  if (pMergedRefs) {
    tFreeSColRefArray(pMergedRefs, nMergedCols);
    taosMemoryFreeClear(pMergedRefs);
  }
  tFreeSTableMetaRsp(&metaRsp);
_exit2:
  metaReaderClear(&mer2);
_exit3:
  metaReaderClear(&mer1);
_exit4:
  rpcMsg.info = pMsg->info;
  rpcMsg.pCont = pRsp;
  rpcMsg.contLen = rspLen;
  rpcMsg.code = code;
  rpcMsg.msgType = direct ? pMsg->msgType + 1 : pMsg->msgType;

  if (code == TSDB_CODE_PAR_TABLE_NOT_EXIST && autoCreateCtb == 1) {
    code = TSDB_CODE_SUCCESS;
  }

  if (code) {
    qError("vgId:%d, get table %s meta with %" PRIu8 " failed cause of %s", pVnode->config.vgId, infoReq.tbName,
           infoReq.option, tstrerror(code));
  }

  if (direct) {
    tmsgSendRsp(&rpcMsg);
  } else {
    *pMsg = rpcMsg;
  }

  return code;
}

int32_t vnodeGetTableCfg(SVnode *pVnode, SRpcMsg *pMsg, bool direct) {
  STableCfgReq   cfgReq = {0};
  STableCfgRsp   cfgRsp = {0};
  SMetaReader    mer1 = {0};
  SMetaReader    mer2 = {0};
  char           tableFName[TSDB_TABLE_FNAME_LEN];
  SRpcMsg        rpcMsg = {0};
  int32_t        code = 0;
  int32_t        rspLen = 0;
  void          *pRsp = NULL;
  SSchemaWrapper schema = {0};
  SSchemaWrapper schemaTag = {0};
  SSchema       *pMergedCols = NULL;  // vchild: vstb row schema + own (extension) columns
  SColRef       *pMergedRefs = NULL;  // vchild: persisted colRef + own column refs
  int32_t        nMergedCols = 0;
  SSchema       *pMergedTags = NULL;  // vchild: vstb tag schema + own (extension) tags
  int32_t        nMergedTags = 0;

  // decode req
  if (tDeserializeSTableCfgReq(pMsg->pCont, pMsg->contLen, &cfgReq) != 0) {
    code = terrno;
    goto _exit;
  }

  tstrncpy(cfgRsp.tbName, cfgReq.tbName, TSDB_TABLE_NAME_LEN);
  (void)memcpy(cfgRsp.dbFName, cfgReq.dbFName, sizeof(cfgRsp.dbFName));

  (void)snprintf(tableFName, TSDB_TABLE_FNAME_LEN, "%s.%s", cfgReq.dbFName, cfgReq.tbName);
  if (pVnode->mounted) tTrimMountPrefix(tableFName);
  code = vnodeValidateTableHash(pVnode, tableFName);
  if (code) {
    goto _exit;
  }

  // query meta
  metaReaderDoInit(&mer1, pVnode->pMeta, META_READER_LOCK, cfgReq.txnId);

  if (metaGetTableEntryByName(&mer1, cfgReq.tbName) < 0) {
    code = terrno;
    goto _exit;
  }

  cfgRsp.tableType = mer1.me.type;
  cfgRsp.isAudit = pVnode->config.isAudit ? 1 : 0;
  cfgRsp.secureDelete = pVnode->config.secureDelete;

  if (mer1.me.type == TSDB_SUPER_TABLE) {
    code = TSDB_CODE_VND_HASH_MISMATCH;
    goto _exit;
  } else if (mer1.me.type == TSDB_CHILD_TABLE || mer1.me.type == TSDB_VIRTUAL_CHILD_TABLE) {
    metaReaderDoInit(&mer2, pVnode->pMeta, META_READER_NOLOCK, cfgReq.txnId);
    if ((code = metaReaderGetTableEntryByUid(&mer2, mer1.me.ctbEntry.suid)) < 0) goto _exit;

    tstrncpy(cfgRsp.stbName, mer2.me.name, TSDB_TABLE_NAME_LEN);
    schema = mer2.me.stbEntry.schemaRow;
    schemaTag = mer2.me.stbEntry.schemaTag;
    cfgRsp.ownerId = mer2.me.stbEntry.ownerId;        // child table inherits ownerId from stb
    cfgRsp.securityLevel = mer2.me.stbEntry.securityLevel;  // child table inherits secLvl from stb
    cfgRsp.ttl = mer1.me.ctbEntry.ttlDays;
    cfgRsp.commentLen = mer1.me.ctbEntry.commentLen;
    if (mer1.me.ctbEntry.commentLen > 0) {
      cfgRsp.pComment = taosStrdup(mer1.me.ctbEntry.comment);
      if (NULL == cfgRsp.pComment) {
        code = terrno;
        goto _exit;
      }
    }
    STag *pTag = (STag *)mer1.me.ctbEntry.pTags;
    cfgRsp.tagsLen = pTag->len;
    cfgRsp.pTags = taosMemoryMalloc(cfgRsp.tagsLen);
    if (NULL == cfgRsp.pTags) {
      code = terrno;
      goto _exit;
    }
    (void)memcpy(cfgRsp.pTags, pTag, cfgRsp.tagsLen);
  } else if (mer1.me.type == TSDB_NORMAL_TABLE || mer1.me.type == TSDB_VIRTUAL_NORMAL_TABLE) {
    schema = mer1.me.ntbEntry.schemaRow;
    schemaTag = mer1.me.ntbEntry.schemaTag;  // normal/virtual-normal tables may own tags
    cfgRsp.ttl = mer1.me.ntbEntry.ttlDays;
    cfgRsp.ownerId = mer1.me.ntbEntry.ownerId;
    cfgRsp.securityLevel = mer1.me.type == TSDB_NORMAL_TABLE ? pVnode->config.securityLevel : 0;
    cfgRsp.commentLen = mer1.me.ntbEntry.commentLen;
    if (mer1.me.ntbEntry.commentLen > 0) {
      cfgRsp.pComment = taosStrdup(mer1.me.ntbEntry.comment);
      if (NULL == cfgRsp.pComment) {
        code = terrno;
        goto _exit;
      }
    }
    // owned tag values: copy ntbEntry.pTags so the executor's local-tag reading path
    // (which reads cfgRsp.pTags) can project them. Mirrors the child-table branch above.
    if (mer1.me.ntbEntry.schemaTag.nCols > 0 && mer1.me.ntbEntry.pTags != NULL) {
      STag *pTag = (STag *)mer1.me.ntbEntry.pTags;
      cfgRsp.tagsLen = pTag->len;
      cfgRsp.pTags = taosMemoryMalloc(cfgRsp.tagsLen);
      if (NULL == cfgRsp.pTags) {
        code = terrno;
        goto _exit;
      }
      (void)memcpy(cfgRsp.pTags, pTag, cfgRsp.tagsLen);
    }
  } else {
    vError("vnodeGetTableCfg get invalid table type:%d", mer1.me.type);
    code = TSDB_CODE_APP_ERROR;
    goto _exit;
  }

  // For a virtual child table, build the merged column view first: vstb row schema followed
  // by the vchild's own (extension) columns, persisted colRef followed by own column refs.
  nMergedCols = schema.nCols;
  if (mer1.me.type == TSDB_VIRTUAL_CHILD_TABLE) {
    code = metaBuildMergedColView(&mer1.me, &schema, &pMergedCols, &pMergedRefs, &nMergedCols);
    if (code) {
      vError("vgId:%d, vnodeGetTableCfg build merged col view for %s failed since %s", TD_VID(pVnode),
             cfgReq.tbName, tstrerror(code));
      goto _exit;
    }
    // merged tag view: vstb tag schema followed by the vchild's own (extension) tags
    nMergedTags = schemaTag.nCols;
    code = metaBuildMergedTagView(&mer1.me, &schemaTag, &pMergedTags, &nMergedTags);
    if (code) {
      vError("vgId:%d, vnodeGetTableCfg build merged tag view for %s failed since %s", TD_VID(pVnode),
             cfgReq.tbName, tstrerror(code));
      goto _exit;
    }
  }

  cfgRsp.numOfTags = (mer1.me.type == TSDB_VIRTUAL_CHILD_TABLE) ? nMergedTags : schemaTag.nCols;
  cfgRsp.numOfColumns = nMergedCols;
  cfgRsp.virtualStb = false; // vnode don't have super table, so it's always false
  cfgRsp.pSchemas = (SSchema *)taosMemoryMalloc(sizeof(SSchema) * (cfgRsp.numOfColumns + cfgRsp.numOfTags));
  cfgRsp.pSchemaExt = (SSchemaExt *)taosMemoryCalloc(cfgRsp.numOfColumns, sizeof(SSchemaExt));
  cfgRsp.pColRefs = (SColRef *)taosMemoryCalloc(cfgRsp.numOfColumns, sizeof(SColRef));
  cfgRsp.numOfTagRefs = 0;
  cfgRsp.pTagRefs = NULL;

  if (NULL == cfgRsp.pSchemas || NULL == cfgRsp.pSchemaExt || NULL == cfgRsp.pColRefs) {
    code = terrno;
    goto _exit;
  }
  if (pMergedCols) {
    (void)memcpy(cfgRsp.pSchemas, pMergedCols, sizeof(SSchema) * nMergedCols);
  } else {
    (void)memcpy(cfgRsp.pSchemas, schema.pSchema, sizeof(SSchema) * schema.nCols);
  }
  if (pMergedTags) {
    (void)memcpy(cfgRsp.pSchemas + cfgRsp.numOfColumns, pMergedTags, sizeof(SSchema) * nMergedTags);
  } else if (schemaTag.nCols) {
    (void)memcpy(cfgRsp.pSchemas + cfgRsp.numOfColumns, schemaTag.pSchema, sizeof(SSchema) * schemaTag.nCols);
  }

  SMetaReader    *pReader = (mer1.me.type == TSDB_CHILD_TABLE || mer1.me.type == TSDB_VIRTUAL_CHILD_TABLE) ? &mer2 : &mer1;
  SColRefWrapper *pColRef = &mer1.me.colRef;

  if (withExtSchema(cfgRsp.tableType)) {
    // col compress/ext schema of the vstb part; own columns carry typeMod (e.g. decimal
    // precision/scale) from the vchild entry's own-col ext area when present.
    code = fillTableColCmpr(pReader, cfgRsp.pSchemaExt, schema.nCols);
    if (code < 0) {
      goto _exit;
    }

    for (int32_t i = 0; i < cfgRsp.numOfColumns; i++) {
      SSchemaExt *pSchExt = cfgRsp.pSchemaExt + i;
      pSchExt->colId = cfgRsp.pSchemas[i].colId;
      if (i < schema.nCols) {
        if (pReader->me.pExtSchemas) {
          pSchExt->typeMod = pReader->me.pExtSchemas[i].typeMod;
        }
      } else if (mer1.me.type == TSDB_VIRTUAL_CHILD_TABLE && mer1.me.own.pOwnColExtSchemas != NULL &&
                 mer1.me.own.nOwnCols == cfgRsp.numOfColumns - schema.nCols) {
        // see the same guard in vnodeGetTableMeta: a non-NULL own ext area is sized nOwnCols;
        // verify the count so the index below is provably in range
        pSchExt->typeMod = mer1.me.own.pOwnColExtSchemas[i - schema.nCols].typeMod;
      }
    }
  }

  cfgRsp.virtualStb = false;
  if (hasColRef(cfgRsp.tableType)) {
    if (pMergedRefs) {
      // merged view already validated and deep-copied by metaBuildMergedColView;
      // transfer ownership to the response
      taosMemoryFreeClear(cfgRsp.pColRefs);
      cfgRsp.pColRefs = pMergedRefs;
      pMergedRefs = NULL;
    } else {
      for (int32_t i = 0; i < cfgRsp.numOfColumns; i++) {
        SColRef *pRef = &pColRef->pColRef[i];
        cfgRsp.pColRefs[i].hasRef = pRef->hasRef;
        cfgRsp.pColRefs[i].id = pRef->id;
        if (cfgRsp.pColRefs[i].hasRef) {
          cfgRsp.pColRefs[i].refType = pRef->refType;
          tstrncpy(cfgRsp.pColRefs[i].refSourceName, pRef->refSourceName, TSDB_EXT_SOURCE_NAME_LEN);
          tstrncpy(cfgRsp.pColRefs[i].refSchemaName, pRef->refSchemaName, TSDB_EXT_SOURCE_SCHEMA_LEN);
          tstrncpy(cfgRsp.pColRefs[i].refDbName, pRef->refDbName, TSDB_DB_NAME_LEN);
          tstrncpy(cfgRsp.pColRefs[i].refTableName, pRef->refTableName, TSDB_TABLE_NAME_LEN);
          tstrncpy(cfgRsp.pColRefs[i].refColName, pRef->refColName, TSDB_COL_NAME_LEN);
          if (pRef->tagCondJson) {
            cfgRsp.pColRefs[i].tagCondLen = pRef->tagCondLen;
            cfgRsp.pColRefs[i].tagCondJson = taosStrdup(pRef->tagCondJson);
          } else {
            cfgRsp.pColRefs[i].tagCondLen = 0;
            cfgRsp.pColRefs[i].tagCondJson = NULL;
          }
        }
        if (pRef->filterCondLen > 0 && pRef->filterCondJson) {
          cfgRsp.pColRefs[i].filterCondLen = pRef->filterCondLen;
          cfgRsp.pColRefs[i].filterCondJson = taosStrdup(pRef->filterCondJson);
          if (NULL == cfgRsp.pColRefs[i].filterCondJson) {
            code = terrno;
            goto _exit;
          }
        }
      }
    }

    cfgRsp.numOfTagRefs = pColRef->nTagRefs;
    if (cfgRsp.numOfTagRefs > 0) {
      if (NULL == pColRef->pTagRef) {
        code = TSDB_CODE_APP_ERROR;
        goto _exit;
      }
      cfgRsp.pTagRefs = (SColRef *)taosMemoryCalloc(cfgRsp.numOfTagRefs, sizeof(SColRef));
      if (NULL == cfgRsp.pTagRefs) {
        code = terrno;
        goto _exit;
      }

      for (int32_t i = 0; i < cfgRsp.numOfTagRefs; i++) {
        SColRef *pRef = &pColRef->pTagRef[i];
        cfgRsp.pTagRefs[i].hasRef = pRef->hasRef;
        cfgRsp.pTagRefs[i].id = pRef->id;
        if (cfgRsp.pTagRefs[i].hasRef) {
          cfgRsp.pTagRefs[i].refType = pRef->refType;
          tstrncpy(cfgRsp.pTagRefs[i].refSourceName, pRef->refSourceName, TSDB_EXT_SOURCE_NAME_LEN);
          tstrncpy(cfgRsp.pTagRefs[i].refSchemaName, pRef->refSchemaName, TSDB_EXT_SOURCE_SCHEMA_LEN);
          tstrncpy(cfgRsp.pTagRefs[i].refDbName, pRef->refDbName, TSDB_DB_NAME_LEN);
          tstrncpy(cfgRsp.pTagRefs[i].refTableName, pRef->refTableName, TSDB_TABLE_NAME_LEN);
          tstrncpy(cfgRsp.pTagRefs[i].refColName, pRef->refColName, TSDB_COL_NAME_LEN);
          if (pRef->tagCondJson) {
            cfgRsp.pTagRefs[i].tagCondLen = pRef->tagCondLen;
            cfgRsp.pTagRefs[i].tagCondJson = taosStrdup(pRef->tagCondJson);
            if (NULL == cfgRsp.pTagRefs[i].tagCondJson) {
              code = terrno;
              goto _exit;
            }
          }
          if (pRef->filterCondLen > 0 && pRef->filterCondJson) {
            cfgRsp.pTagRefs[i].filterCondLen = pRef->filterCondLen;
            cfgRsp.pTagRefs[i].filterCondJson = taosStrdup(pRef->filterCondJson);
            if (NULL == cfgRsp.pTagRefs[i].filterCondJson) {
              code = terrno;
              goto _exit;
            }
          }
        }
      }
    }
  }

  // RECORD_RECV_TIME: strip the hidden receive-time column (always last) from the cfg returned to clients
  // (SHOW CREATE TABLE, taosdump). The vnode does not store the option value of a normal table, so an existing
  // hidden column is reported as RECV_TIME_ON.
  if (!hasColRef(cfgRsp.tableType) && HAS_RECV_TIME_COL(cfgRsp.pSchemas, cfgRsp.numOfColumns)) {
    if (cfgRsp.numOfTags > 0) {
      (void)memmove(&cfgRsp.pSchemas[cfgRsp.numOfColumns - 1], &cfgRsp.pSchemas[cfgRsp.numOfColumns],
                    sizeof(SSchema) * cfgRsp.numOfTags);
    }
    cfgRsp.numOfColumns--;
    cfgRsp.recordRecvTime = RECV_TIME_ON;
  }

  code = tCloneVtableReferenceExt(&mer1.me.referenceExt, &cfgRsp.referenceExt);
  if (code != TSDB_CODE_SUCCESS) goto _exit;

  // populate series
  if (mer1.me.series.nSeries > 0) {
    cfgRsp.numOfSeries = mer1.me.series.nSeries;
    cfgRsp.pSeries = taosMemoryCalloc(mer1.me.series.nSeries, sizeof(SSeriesEntry));
    if (cfgRsp.pSeries) {
      for (int32_t i = 0; i < mer1.me.series.nSeries; i++) {
        SSeriesEntry *src = &mer1.me.series.pSeries[i];
        SSeriesEntry *dst = &cfgRsp.pSeries[i];
        tstrncpy(dst->alias, src->alias, TSDB_COL_NAME_LEN);
        tstrncpy(dst->sourceName, src->sourceName, TSDB_EXT_SOURCE_NAME_LEN);
        tstrncpy(dst->dbName, src->dbName, TSDB_DB_NAME_LEN);
        tstrncpy(dst->measurementName, src->measurementName, TSDB_TABLE_NAME_LEN);
        if (src->tagCondLen > 0) {
          dst->tagCondJson = taosStrdup(src->tagCondJson);
          dst->tagCondLen = src->tagCondLen;
        } else {
          dst->tagCondJson = NULL;
          dst->tagCondLen = 0;
        }
      }
    }
  }

  // encode and send response
  rspLen = tSerializeSTableCfgRsp(NULL, 0, &cfgRsp);
  if (rspLen < 0) {
    code = terrno;
    goto _exit;
  }

  if (direct) {
    pRsp = rpcMallocCont(rspLen);
  } else {
    pRsp = taosMemoryCalloc(1, rspLen);
  }

  if (pRsp == NULL) {
    code = terrno;
    goto _exit;
  }

  rspLen = tSerializeSTableCfgRsp(pRsp, rspLen, &cfgRsp);
  if (rspLen < 0) {
    code = terrno;
    goto _exit;
  }

_exit:
  rpcMsg.info = pMsg->info;
  rpcMsg.pCont = pRsp;
  rpcMsg.contLen = rspLen;
  rpcMsg.code = code;
  rpcMsg.msgType = pMsg->msgType;

  if (code) {
    qError("get table %s cfg failed cause of %s", cfgReq.tbName, tstrerror(code));
  }

  if (direct) {
    tmsgSendRsp(&rpcMsg);
  } else {
    *pMsg = rpcMsg;
  }

  tFreeSTableCfgRsp(&cfgRsp);
  taosMemoryFreeClear(pMergedCols);
  taosMemoryFreeClear(pMergedTags);
  if (pMergedRefs) {
    tFreeSColRefArray(pMergedRefs, nMergedCols);
    taosMemoryFreeClear(pMergedRefs);
  }
  metaReaderClear(&mer2);
  metaReaderClear(&mer1);
  return code;
}

int32_t vnodeGetTableMeta(SVnode *pVnode, SRpcMsg *pMsg, bool direct) {
  return vnodeGetTableMetaImpl(pVnode, pMsg, direct, NULL);
}

static FORCE_INLINE void vnodeFreeSBatchRspMsg(void *p) {
  if (NULL == p) {
    return;
  }

  SBatchRspMsg *pRsp = (SBatchRspMsg *)p;
  rpcFreeCont(pRsp->msg);
}

int32_t vnodeGetBatchMeta(SVnode *pVnode, SRpcMsg *pMsg) {
  int32_t      code = 0;
  int32_t      rspSize = 0;
  SBatchReq    batchReq = {0};
  SBatchMsg   *req = NULL;
  SBatchRspMsg rsp = {0};
  SBatchRsp    batchRsp = {0};
  SRpcMsg      reqMsg = *pMsg;
  SRpcMsg      rspMsg = {0};
  void        *pRsp = NULL;
  SHashObj    *stbMetaCache = NULL;

  if (tDeserializeSBatchReq(pMsg->pCont, pMsg->contLen, &batchReq)) {
    code = terrno;
    qError("tDeserializeSBatchReq failed");
    goto _exit;
  }

  int32_t msgNum = taosArrayGetSize(batchReq.pMsgs);
  if (msgNum >= MAX_META_MSG_IN_BATCH) {
    code = TSDB_CODE_INVALID_MSG;
    qError("too many msgs %d in vnode batch meta req", msgNum);
    goto _exit;
  }

  batchRsp.pRsps = taosArrayInit(msgNum, sizeof(SBatchRspMsg));
  if (NULL == batchRsp.pRsps) {
    code = terrno;
    qError("taosArrayInit %d SBatchRspMsg failed", msgNum);
    goto _exit;
  }

  // Many messages in one batch are children of the same super table; share the
  // decoded parent entry across them instead of decoding it once per child.
  stbMetaCache = taosHashInit(16, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT), true, HASH_NO_LOCK);
  if (NULL == stbMetaCache) {
    code = terrno;
    qError("taosHashInit for batch stb meta cache failed");
    goto _exit;
  }
  taosHashSetFreeFp(stbMetaCache, vnodeStbMetaCacheFree);

  for (int32_t i = 0; i < msgNum; ++i) {
    req = taosArrayGet(batchReq.pMsgs, i);
    if (req == NULL) {
      code = terrno;
      goto _exit;
    }

    reqMsg.msgType = req->msgType;
    reqMsg.pCont = req->msg;
    reqMsg.contLen = req->msgLen;

    switch (req->msgType) {
      case TDMT_VND_TABLE_META:
        // error code has been set into reqMsg, no need to handle it here.
        if (TSDB_CODE_SUCCESS != vnodeGetTableMetaImpl(pVnode, &reqMsg, false, stbMetaCache)) {
          qWarn("vnodeGetBatchMeta failed, msgType:%d", req->msgType);
        }
        break;
      case TDMT_VND_TABLE_NAME:
        // error code has been set into reqMsg, no need to handle it here.
        if (TSDB_CODE_SUCCESS != vnodeGetTableMetaImpl(pVnode, &reqMsg, false, stbMetaCache)) {
          qWarn("vnodeGetBatchName failed, msgType:%d", req->msgType);
        }
        break;
      case TDMT_VND_TABLE_CFG:
        // error code has been set into reqMsg, no need to handle it here.
        if (TSDB_CODE_SUCCESS != vnodeGetTableCfg(pVnode, &reqMsg, false)) {
          qWarn("vnodeGetBatchMeta failed, msgType:%d", req->msgType);
        }
        break;
      case TDMT_VND_VSUBTABLES_META:
        // error code has been set into reqMsg, no need to handle it here.
        if (TSDB_CODE_SUCCESS != vnodeGetVSubtablesMeta(pVnode, &reqMsg)) {
          qWarn("vnodeGetVSubtablesMeta failed, msgType:%d", req->msgType);
        }
        break;
      case TDMT_VND_VSTB_REF_DBS:
        // error code has been set into reqMsg, no need to handle it here.
        if (TSDB_CODE_SUCCESS != vnodeGetVStbRefDbs(pVnode, &reqMsg)) {
          qWarn("vnodeGetVStbRefDbs failed, msgType:%d", req->msgType);
        }
        break;
      case TDMT_VND_VTB_TAG_COND:
        // error code has been set into reqMsg, no need to handle it here.
        if (TSDB_CODE_SUCCESS != vnodeGetVTbTagCond(pVnode, &reqMsg, false)) {
          qWarn("vnodeGetVTbTagCond failed, msgType:%d", req->msgType);
        }
        break;
      default:
        qError("invalid req msgType %d", req->msgType);
        reqMsg.code = TSDB_CODE_INVALID_MSG;
        reqMsg.pCont = NULL;
        reqMsg.contLen = 0;
        break;
    }

    rsp.msgIdx = req->msgIdx;
    rsp.reqType = reqMsg.msgType;
    rsp.msgLen = reqMsg.contLen;
    rsp.rspCode = reqMsg.code;
    rsp.msg = reqMsg.pCont;

    if (NULL == taosArrayPush(batchRsp.pRsps, &rsp)) {
      qError("taosArrayPush failed");
      code = terrno;
      goto _exit;
    }
  }

  rspSize = tSerializeSBatchRsp(NULL, 0, &batchRsp);
  if (rspSize < 0) {
    qError("tSerializeSBatchRsp failed");
    code = terrno;
    goto _exit;
  }
  pRsp = rpcMallocCont(rspSize);
  if (pRsp == NULL) {
    qError("rpcMallocCont %d failed", rspSize);
    code = terrno;
    goto _exit;
  }
  if (tSerializeSBatchRsp(pRsp, rspSize, &batchRsp) < 0) {
    qError("tSerializeSBatchRsp %d failed", rspSize);
    code = terrno;
    goto _exit;
  }

_exit:

  rspMsg.info = pMsg->info;
  rspMsg.pCont = pRsp;
  rspMsg.contLen = rspSize;
  rspMsg.code = code;
  rspMsg.msgType = pMsg->msgType;

  if (code) {
    qError("vnd get batch meta failed cause of %s", tstrerror(code));
  }

  taosArrayDestroyEx(batchReq.pMsgs, tFreeSBatchReqMsg);
  taosArrayDestroyEx(batchRsp.pRsps, tFreeSBatchRspMsg);
  taosHashCleanup(stbMetaCache);

  tmsgSendRsp(&rspMsg);

  return code;
}

#define VNODE_DO_META_QUERY(pVnode, cmd)                 \
  do {                                                   \
    (void)taosThreadRwlockRdlock(&(pVnode)->metaRWLock); \
    cmd;                                                 \
    (void)taosThreadRwlockUnlock(&(pVnode)->metaRWLock); \
  } while (0)

int32_t vnodeReadVSubtables(SReadHandle* pHandle, int64_t suid, SArray** ppRes) {
  int32_t                    code = TSDB_CODE_SUCCESS;
  int32_t                    line = 0;
  SMetaReader                mr = {0};
  bool                       readerInit = false;
  SVCTableRefCols*           pTb = NULL;
  int32_t                    refColsNum = 0;
  char                       tbFName[TSDB_TABLE_FNAME_LEN];
  SSHashObj*                 pSrcTbls = NULL;
  SHashObj*                  pContentDedup = NULL;

  SArray *pList = taosArrayInit(10, sizeof(uint64_t));
  QUERY_CHECK_NULL(pList, code, line, _return, terrno);

  QUERY_CHECK_CODE(pHandle->api.metaFn.getChildTableList(pHandle->vnode, suid, pList), line, _return);

  size_t num = taosArrayGetSize(pList);
  *ppRes = taosArrayInit(num, POINTER_BYTES);
  QUERY_CHECK_NULL(*ppRes, code, line, _return, terrno);
  pSrcTbls = tSimpleHashInit(10, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY));
  QUERY_CHECK_NULL(pSrcTbls, code, line, _return, terrno);
  pContentDedup = tVctRefIndexCreate();
  QUERY_CHECK_NULL(pContentDedup, code, line, _return, terrno);

  for (int32_t i = 0; i < num; ++i) {
    uint64_t* id = taosArrayGet(pList, i);
    QUERY_CHECK_NULL(id, code, line, _return, terrno);
    pHandle->api.metaReaderFn.initReader(&mr, pHandle->vnode, META_READER_LOCK, &pHandle->api.metaFn, pHandle->txnId);
    QUERY_CHECK_CODE(pHandle->api.metaReaderFn.getTableEntryByUid(&mr, *id), line, _return);
    readerInit = true;

    int32_t nAllColRefs = mr.me.colRef.nCols + mr.me.own.nOwnCols;
    refColsNum = 0;
    for (int32_t j = 0; j < nAllColRefs; j++) {
      const SColRef *pCol = j < mr.me.colRef.nCols ? &mr.me.colRef.pColRef[j] :
          &mr.me.own.pOwnColRefs[j - mr.me.colRef.nCols];
      if (pCol->hasRef) {
        refColsNum++;
      }
    }

    int32_t tagRefColsNum = 0;
    for (int32_t j = 0; j < mr.me.colRef.nTagRefs; j++) {
      if (mr.me.colRef.pTagRef[j].hasRef) {
        tagRefColsNum++;
      }
    }

    if (refColsNum <= 0 && tagRefColsNum <= 0) {
      pHandle->api.metaReaderFn.clearReader(&mr);
      readerInit = false;
      continue;
    }

    // Size the compact block (entries + string arena) and count source tables.
    uint64_t arenaBytes = 0;
    tSimpleHashClear(pSrcTbls);
    for (int32_t j = 0; j < nAllColRefs; j++) {
      const SColRef *pCol = j < mr.me.colRef.nCols ? &mr.me.colRef.pColRef[j] :
          &mr.me.own.pOwnColRefs[j - mr.me.colRef.nCols];
      if (!pCol->hasRef) {
        continue;
      }

      const SVtableBindingLink *pLink = tVtableBindingForColumn(&mr.me.referenceExt, pCol->id);
      const SReferenceEntry *pReference = tVtableReferenceForColumn(&mr.me.referenceExt, pCol->id);
      if (pLink != NULL) arenaBytes += strlen(pLink->alias) + 1;
      if (pReference != NULL) arenaBytes += strlen(pReference->timeColumn) + 1;
      arenaBytes += strlen(pCol->refDbName) + 1;
      arenaBytes += strlen(pCol->refTableName) + 1;
      arenaBytes += strlen(pCol->refColName) + 1;
      if (pCol->refSourceName[0] != '\0') {
        arenaBytes += strlen(pCol->refSourceName) + 1;
      }
      if (pCol->refSchemaName[0] != '\0') {
        arenaBytes += strlen(pCol->refSchemaName) + 1;
      }

      snprintf(tbFName, sizeof(tbFName), "%s.%s", pCol->refDbName, pCol->refTableName);

      if (NULL == tSimpleHashGet(pSrcTbls, tbFName, strlen(tbFName))) {
        QUERY_CHECK_CODE(tSimpleHashPut(pSrcTbls, tbFName, strlen(tbFName), &code, sizeof(code)), line, _return);
      }
    }
    for (int32_t j = 0; j < mr.me.colRef.nTagRefs; j++) {
      if (!mr.me.colRef.pTagRef[j].hasRef) {
        continue;
      }

      arenaBytes += strlen(mr.me.colRef.pTagRef[j].refDbName) + 1;
      arenaBytes += strlen(mr.me.colRef.pTagRef[j].refTableName) + 1;
      arenaBytes += strlen(mr.me.colRef.pTagRef[j].refColName) + 1;
      if (mr.me.colRef.pTagRef[j].refSourceName[0] != '\0') {
        arenaBytes += strlen(mr.me.colRef.pTagRef[j].refSourceName) + 1;
      }
      if (mr.me.colRef.pTagRef[j].refSchemaName[0] != '\0') {
        arenaBytes += strlen(mr.me.colRef.pTagRef[j].refSchemaName) + 1;
      }

      snprintf(tbFName, sizeof(tbFName), "%s.%s", mr.me.colRef.pTagRef[j].refDbName, mr.me.colRef.pTagRef[j].refTableName);

      if (NULL == tSimpleHashGet(pSrcTbls, tbFName, strlen(tbFName))) {
        QUERY_CHECK_CODE(tSimpleHashPut(pSrcTbls, tbFName, strlen(tbFName), &code, sizeof(code)), line, _return);
      }
    }

    SVctRefContent* pContent = tVctRefContentAlloc(refColsNum, tagRefColsNum, arenaBytes);
    QUERY_CHECK_NULL(pContent, code, line, _return, terrno);

    uint32_t arenaPos = 0;
    int32_t  colIdx = 0;
    for (int32_t j = 0; j < nAllColRefs; j++) {
      const SColRef *pCol = j < mr.me.colRef.nCols ? &mr.me.colRef.pColRef[j] :
          &mr.me.own.pOwnColRefs[j - mr.me.colRef.nCols];
      if (!pCol->hasRef) {
        continue;
      }

      SRefColEntry* pEntry = vctContentColAt(pContent, colIdx);
      pEntry->colId = pCol->id;
      const SVtableBindingLink *pLink = tVtableBindingForColumn(&mr.me.referenceExt, pEntry->colId);
      const SReferenceEntry *pReference = tVtableReferenceForColumn(&mr.me.referenceExt, pEntry->colId);
      if (pLink != NULL) {
        pEntry->bindingKind = pLink->bindingKind;
        pEntry->aliasOff = tVctRefContentPutStr(pContent, &arenaPos, pLink->alias);
      }
      if (pReference != NULL) {
        pEntry->timeOff = tVctRefContentPutStr(pContent, &arenaPos, pReference->timeColumn);
      }
      if (pCol->filterCondLen > 0) {
        pEntry->flags |= VCT_REF_FLAG_HAS_FILTER_COND;
      }
      pEntry->dbOff = tVctRefContentPutStr(pContent, &arenaPos, pCol->refDbName);
      pEntry->tbOff = tVctRefContentPutStr(pContent, &arenaPos, pCol->refTableName);
      pEntry->colOff = tVctRefContentPutStr(pContent, &arenaPos, pCol->refColName);
      pEntry->srcOff = tVctRefContentPutStr(pContent, &arenaPos, pCol->refSourceName);
      pEntry->schemaOff = tVctRefContentPutStr(pContent, &arenaPos, pCol->refSchemaName);
      colIdx++;
    }

    // Fill tag refs
    int32_t tagIdx = 0;
    for (int32_t j = 0; j < mr.me.colRef.nTagRefs; j++) {
      if (!mr.me.colRef.pTagRef[j].hasRef) {
        continue;
      }

      SRefColEntry* pEntry = vctContentTagAt(pContent, tagIdx);
      pEntry->colId = mr.me.colRef.pTagRef[j].id;
      pEntry->dbOff = tVctRefContentPutStr(pContent, &arenaPos, mr.me.colRef.pTagRef[j].refDbName);
      pEntry->tbOff = tVctRefContentPutStr(pContent, &arenaPos, mr.me.colRef.pTagRef[j].refTableName);
      pEntry->colOff = tVctRefContentPutStr(pContent, &arenaPos, mr.me.colRef.pTagRef[j].refColName);
      pEntry->srcOff = tVctRefContentPutStr(pContent, &arenaPos, mr.me.colRef.pTagRef[j].refSourceName);
      pEntry->schemaOff = tVctRefContentPutStr(pContent, &arenaPos, mr.me.colRef.pTagRef[j].refSchemaName);
      tagIdx++;
    }

    pTb = tVctRefRecordNew(mr.me.uid, tSimpleHashGetSize(pSrcTbls), refColsNum,
                           tagRefColsNum, pContent);
    if (NULL == pTb) {
      code = terrno;
      taosMemoryFree(pContent);
      goto _return;
    }

    pTb->rversion = mr.me.colRef.version;
    QUERY_CHECK_NULL(taosArrayPush(*ppRes, &pTb), code, line, _return, terrno);
    code = tVctRefContentDedup(pContentDedup, pTb);
    if (code != TSDB_CODE_SUCCESS) {
      taosArrayPop(*ppRes);
      goto _return;
    }
    pTb = NULL;

    pHandle->api.metaReaderFn.clearReader(&mr);
    readerInit = false;
  }

_return:

  if (readerInit) {
    pHandle->api.metaReaderFn.clearReader(&mr);
  }

  taosArrayDestroy(pList);
  if (pTb != NULL) taosMemoryFree(pTb->pContent);
  taosMemoryFree(pTb);
  tSimpleHashCleanup(pSrcTbls);
  taosHashCleanup(pContentDedup);

  if (code) {
    qError("%s failed since %s", __func__, tstrerror(code));
  }
  return code;
}

int32_t vnodeReadVStbRefDbs(SReadHandle* pHandle, int64_t suid, SArray** ppDbs, SArray** ppExtSources) {
  int32_t                    code = TSDB_CODE_SUCCESS;
  int32_t                    line = 0;
  SMetaReader                mr = {0};
  bool                       readerInit = false;
  SSHashObj*                 pDbNameHash = NULL;
  SSHashObj*                 pExtSourceHash = NULL;
  SArray*                    pList = NULL;

  pList = taosArrayInit(10, sizeof(uint64_t));
  QUERY_CHECK_NULL(pList, code, line, _return, terrno);

  *ppDbs = taosArrayInit(10, POINTER_BYTES);
  QUERY_CHECK_NULL(*ppDbs, code, line, _return, terrno)

  *ppExtSources = taosArrayInit(4, POINTER_BYTES);
  QUERY_CHECK_NULL(*ppExtSources, code, line, _return, terrno)
  
  // lookup in cache
  code = pHandle->api.metaFn.metaGetCachedRefDbs(pHandle->vnode, suid, *ppDbs);
  QUERY_CHECK_CODE(code, line, _return);

  if (taosArrayGetSize(*ppDbs) > 0) {
    // found in cache, also get ext sources from cache
    code = pHandle->api.metaFn.metaGetCachedExtSources(pHandle->vnode, suid, *ppExtSources);
    QUERY_CHECK_CODE(code, line, _return);
    goto _return;
  } else {
    code = pHandle->api.metaFn.getChildTableList(pHandle->vnode, suid, pList);
    QUERY_CHECK_CODE(code, line, _return);

    size_t num = taosArrayGetSize(pList);
    pDbNameHash = tSimpleHashInit(10, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY));
    QUERY_CHECK_NULL(pDbNameHash, code, line, _return, terrno);

    pExtSourceHash = tSimpleHashInit(4, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY));
    QUERY_CHECK_NULL(pExtSourceHash, code, line, _return, terrno);

    for (int32_t i = 0; i < num; ++i) {
      uint64_t* id = taosArrayGet(pList, i);
      QUERY_CHECK_NULL(id, code, line, _return, terrno);

      pHandle->api.metaReaderFn.initReader(&mr, pHandle->vnode, META_READER_LOCK, &pHandle->api.metaFn, pHandle->txnId);
      readerInit = true;

      code = pHandle->api.metaReaderFn.getTableEntryByUid(&mr, *id);
      QUERY_CHECK_CODE(code, line, _return);

      for (int32_t j = 0; j < mr.me.colRef.nCols; j++) {
        if (mr.me.colRef.pColRef[j].hasRef) {
          if (mr.me.colRef.pColRef[j].refSourceName[0] != '\0') {
            const char* srcName = mr.me.colRef.pColRef[j].refSourceName;
            if (NULL == tSimpleHashGet(pExtSourceHash, srcName, strlen(srcName))) {
              char *dup = taosStrdup(srcName);
              QUERY_CHECK_NULL(dup, code, line, _return, terrno);
              QUERY_CHECK_NULL(taosArrayPush(*ppExtSources, &dup), code, line, _return, terrno);
              code = tSimpleHashPut(pExtSourceHash, srcName, strlen(srcName), NULL, 0);
              QUERY_CHECK_CODE(code, line, _return);
            }
          } else {
            if (NULL == tSimpleHashGet(pDbNameHash, mr.me.colRef.pColRef[j].refDbName, strlen(mr.me.colRef.pColRef[j].refDbName))) {
              char *refDbName = taosStrdup(mr.me.colRef.pColRef[j].refDbName);
              QUERY_CHECK_NULL(refDbName, code, line, _return, terrno);
              QUERY_CHECK_NULL(taosArrayPush(*ppDbs, &refDbName), code, line, _return, terrno);
              code = tSimpleHashPut(pDbNameHash, refDbName, strlen(refDbName), NULL, 0);
              QUERY_CHECK_CODE(code, line, _return);
            }
          }
        }
      }

      pHandle->api.metaReaderFn.clearReader(&mr);
      readerInit = false;
    }

    code = pHandle->api.metaFn.metaPutRefDbsToCache(pHandle->vnode, suid, *ppDbs);
    QUERY_CHECK_CODE(code, line, _return);

    code = pHandle->api.metaFn.metaPutExtSourcesToCache(pHandle->vnode, suid, *ppExtSources);
    QUERY_CHECK_CODE(code, line, _return);
  }

_return:

  if (readerInit) {
    pHandle->api.metaReaderFn.clearReader(&mr);
  }

  taosArrayDestroy(pList);
  tSimpleHashCleanup(pDbNameHash);
  tSimpleHashCleanup(pExtSourceHash);

  if (code) {
    qError("%s failed since %s", __func__, tstrerror(code));
  }
  return code;
}

int32_t vnodeGetVSubtablesMeta(SVnode *pVnode, SRpcMsg *pMsg) {
  int32_t        code = 0;
  int32_t        rspSize = 0;
  SVSubTablesReq req = {0};
  SVSubTablesRsp rsp = {0};
  SRpcMsg      rspMsg = {0};
  void        *pRsp = NULL;
  int32_t      line = 0;

  if (tDeserializeSVSubTablesReq(pMsg->pCont, pMsg->contLen, &req)) {
    code = terrno;
    qError("tDeserializeSVSubTablesReq failed");
    goto _return;
  }

  SReadHandle handle = {0};
  handle.vnode = pVnode;
  initStorageAPI(&handle.api);

  QUERY_CHECK_CODE(vnodeReadVSubtables(&handle, req.suid, &rsp.pTables), line, _return);
  rsp.vgId = TD_VID(pVnode);

  rspSize = tSerializeSVSubTablesRsp(NULL, 0, &rsp);
  if (rspSize < 0) {
    code = rspSize;
    qError("tSerializeSVSubTablesRsp failed, error:%d", rspSize);
    goto _return;
  }
  pRsp = taosMemoryCalloc(1, rspSize);
  if (pRsp == NULL) {
    code = terrno;
    qError("rpcMallocCont %d failed, error:%d", rspSize, terrno);
    goto _return;
  }
  rspSize = tSerializeSVSubTablesRsp(pRsp, rspSize, &rsp);
  if (rspSize < 0) {
    code = rspSize;
    qError("tSerializeSVSubTablesRsp failed, error:%d", rspSize);
    goto _return;
  }

_return:

  rspMsg.info = pMsg->info;
  rspMsg.pCont = pRsp;
  rspMsg.contLen = rspSize;
  rspMsg.code = code;
  rspMsg.msgType = pMsg->msgType;

  if (code) {
    qError("vnd get virtual subtables failed cause of %s", tstrerror(code));
  }

  *pMsg = rspMsg;
  
  tDestroySVSubTablesRsp(&rsp);

  //tmsgSendRsp(&rspMsg);

  return code;
}

int32_t vnodeProcessCheckHasCtbReq(SVnode *pVnode, SRpcMsg *pMsg) {
  SVCheckHasCtbReq req = {0};
  int32_t          code = 0;
  void            *pBuf = POINTER_SHIFT(pMsg->pCont, sizeof(SMsgHead));
  int32_t          bufLen = pMsg->contLen - sizeof(SMsgHead);

  code = tDeserializeSVCheckHasCtbReq(pBuf, bufLen, &req);
  if (code != 0) {
    vError("vgId:%d, failed to deserialize check-has-ctb req", TD_VID(pVnode));
    goto _exit;
  }

  SMCtbCursor *pCur = metaOpenCtbCursor(pVnode, req.suid, 0, 0);
  if (pCur == NULL) {
    code = (terrno != 0) ? terrno : TSDB_CODE_OUT_OF_MEMORY;
    vError("vgId:%d, failed to open ctb cursor for suid:%" PRId64 ", code:0x%x", TD_VID(pVnode), req.suid, code);
  } else {
    tb_uid_t id = metaCtbCursorNext(pCur);
    metaCloseCtbCursor(pCur);
    if (id != 0) {
      code = TSDB_CODE_MND_VST_PARENT_HAS_VCT;
    }
  }

_exit:;
  SRpcMsg rspMsg = {.info = pMsg->info, .code = code};
  tmsgSendRsp(&rspMsg);
  return 0;  // return 0 so fetch worker doesn't double-send response
}

// Pre-check for a virtual stb alter that introduces new column/tag names: fail with
// TSDB_CODE_VND_COL_ALREADY_EXISTS if any vchild table of the stb already owns one of the
// names as an own (extension) column/tag. Same check as the backstop in metaEntry2.c, run
// ahead of the real alter so the mnode-side trans can fail cleanly. On conflict the response
// also carries a text payload naming the conflicting child table (defect 7160321463): the
// mnode trans forwards it to the client so the error message points at the conflict source
// instead of a bare "Table column already exists".
int32_t vnodeProcessCheckStbAlterNameReq(SVnode *pVnode, SRpcMsg *pMsg) {
  SVCheckStbAlterNameReq req = {0};
  int32_t                code = 0;
  void                  *pBuf = POINTER_SHIFT(pMsg->pCont, sizeof(SMsgHead));
  int32_t                bufLen = pMsg->contLen - sizeof(SMsgHead);
  char                   errText[TSDB_TABLE_NAME_LEN * 2 + TSDB_COL_NAME_LEN + 128] = {0};

  code = tDeserializeSVCheckStbAlterNameReq(pBuf, bufLen, &req);
  if (code != 0) {
    vError("vgId:%d, failed to deserialize check-stb-alter-name req", TD_VID(pVnode));
    goto _exit;
  }

  {
    // single pass over the children for all names; the first conflict wins and is reported
    SOwnNameConflictInfo conflict = {0};
    // walks the child index and fetches child entries: take the read lock so the async txn vacuum thread cannot
    // mutate those B+ trees underneath us (the ALTER path calls the same function already holding the write lock)
    metaRLock(pVnode->pMeta);
    code = metaCheckOwnNameConflictsOfChildTables(pVnode->pMeta, req.suid, req.pNames, &conflict);
    metaULock(pVnode->pMeta);
    if (code != 0) {
      vError("vgId:%d, check-stb-alter-name failed for suid:%" PRId64 ", code:0x%x", TD_VID(pVnode), req.suid, code);
      if (code == TSDB_CODE_VND_COL_ALREADY_EXISTS && conflict.childName[0] != '\0') {
        // best-effort stable name (suid is the stb entry uid); a failed lookup only drops the
        // stable name from the message, child table and column names are already known
        char         stbName[TSDB_TABLE_NAME_LEN] = {0};
        SMetaEntry  *pStbEntry = NULL;
        metaRLock(pVnode->pMeta);
        int32_t stbFetchCode = metaFetchEntryByUid(pVnode->pMeta, req.suid, &pStbEntry);
        metaULock(pVnode->pMeta);
        if (stbFetchCode == 0 && pStbEntry != NULL) {
          tstrncpy(stbName, pStbEntry->name, sizeof(stbName));
          metaFetchEntryFree(&pStbEntry);
        }
        if (stbName[0] != '\0') {
          (void)snprintf(errText, sizeof(errText),
                         "Table column already exists on stable %s (conflicting child table: %s, %s: %s)", stbName,
                         conflict.childName, conflict.isTag ? "own tag" : "own column", conflict.colName);
        } else {
          (void)snprintf(errText, sizeof(errText), "Table column already exists (conflicting child table: %s, %s: %s)",
                         conflict.childName, conflict.isTag ? "own tag" : "own column", conflict.colName);
        }
      }
      goto _exit;
    }
  }

_exit:;
  tFreeSVCheckStbAlterNameReq(&req);
  SRpcMsg rspMsg = {.info = pMsg->info, .code = code};
  int32_t errLen = (int32_t)strlen(errText);
  if (errLen > 0) {
    // attach the conflict detail as the response body; the error code stays authoritative,
    // clients that ignore the body keep seeing the stock message for the code
    rspMsg.pCont = rpcMallocCont(errLen + 1);
    if (rspMsg.pCont != NULL) {
      memcpy(rspMsg.pCont, errText, errLen + 1);
      rspMsg.contLen = errLen + 1;
    }
  }
  tmsgSendRsp(&rspMsg);
  return 0;  // return 0 so fetch worker doesn't double-send response
}

int32_t vnodeGetVStbRefDbs(SVnode *pVnode, SRpcMsg *pMsg) {
  int32_t        code = 0;
  int32_t        rspSize = 0;
  SVStbRefDbsReq req = {0};
  SVStbRefDbsRsp rsp = {0};
  SRpcMsg        rspMsg = {0};
  void          *pRsp = NULL;
  int32_t        line = 0;

  if (tDeserializeSVStbRefDbsReq(pMsg->pCont, pMsg->contLen, &req)) {
    code = terrno;
    qError("tDeserializeSVSubTablesReq failed");
    goto _return;
  }

  SReadHandle handle = {0};
  handle.vnode = pVnode;
  initStorageAPI(&handle.api);

  code = vnodeReadVStbRefDbs(&handle, req.suid, &rsp.pDbs, &rsp.pExtSources);
  QUERY_CHECK_CODE(code, line, _return);
  rsp.vgId = TD_VID(pVnode);

  rspSize = tSerializeSVStbRefDbsRsp(NULL, 0, &rsp);
  if (rspSize < 0) {
    code = rspSize;
    qError("tSerializeSVStbRefDbsRsp failed, error:%d", rspSize);
    goto _return;
  }
  pRsp = taosMemoryCalloc(1, rspSize);
  if (pRsp == NULL) {
    code = terrno;
    qError("rpcMallocCont %d failed, error:%d", rspSize, terrno);
    goto _return;
  }
  rspSize = tSerializeSVStbRefDbsRsp(pRsp, rspSize, &rsp);
  if (rspSize < 0) {
    code = rspSize;
    qError("tSerializeSVStbRefDbsRsp failed, error:%d", rspSize);
    goto _return;
  }

_return:

  rspMsg.info = pMsg->info;
  rspMsg.pCont = pRsp;
  rspMsg.contLen = rspSize;
  rspMsg.code = code;
  rspMsg.msgType = pMsg->msgType;

  if (code) {
    qError("vnd get virtual stb ref db failed cause of %s", tstrerror(code));
  }

  *pMsg = rspMsg;

  tDestroySVStbRefDbsRsp(&rsp);

  return code;
}

int32_t vnodeGetVTbTagCond(SVnode *pVnode, SRpcMsg *pMsg, bool direct) {
  int32_t      code = TSDB_CODE_SUCCESS;
  int32_t      line = 0;
  int32_t      rspSize = 0;
  SVTagCondReq req = {0};
  SVTagCondRsp rsp = {0};
  SRpcMsg      rspMsg = {0};
  void        *pRsp = NULL;
  SMetaReader  mer = {0};

  if (tDeserializeSVTagCondReq(pMsg->pCont, pMsg->contLen, &req)) {
    code = terrno;
    qError("tDeserializeSVTagCondReq failed");
    goto _return;
  }

  metaReaderDoInit(&mer, pVnode->pMeta, META_READER_LOCK, 0);
  code = metaReaderGetTableEntryByUid(&mer, req.uid);
  QUERY_CHECK_CODE(code, line, _return);

  rsp.pEntries = taosArrayInit(8, sizeof(SVTagCondEntry));
  QUERY_CHECK_NULL(rsp.pEntries, code, line, _return, terrno);
  rsp.pFilterConds = taosArrayInit(8, sizeof(SVtbColFilterCond));
  QUERY_CHECK_NULL(rsp.pFilterConds, code, line, _return, terrno);

  rsp.rversion = mer.me.colRef.version;
  rsp.pBindings = taosArrayInit(8, sizeof(SVtableRuntimeBinding));
  QUERY_CHECK_NULL(rsp.pBindings, code, line, _return, terrno);
  if (hasColRef(mer.me.type)) {
    SColRefWrapper *p = &(mer.me.colRef);
    int32_t nOwnCols = mer.me.type == TSDB_VIRTUAL_CHILD_TABLE ? mer.me.own.nOwnCols : 0;
    for (int32_t i = 0; i < p->nCols + nOwnCols; ++i) {
      SColRef *pColRef = i < p->nCols ? &p->pColRef[i] : &mer.me.own.pOwnColRefs[i - p->nCols];
      const SVtableBindingLink *pLink =
          tVtableBindingForColumn(&mer.me.referenceExt, pColRef->id);
      if (pColRef->hasRef && pLink != NULL) {
        SVtableRuntimeBinding binding = {.colId = pColRef->id, .bindingKind = pLink->bindingKind};
        tstrncpy(binding.referenceAlias, pLink->alias, sizeof(binding.referenceAlias));
        const SReferenceEntry *pReference =
            tVtableReferenceForColumn(&mer.me.referenceExt, pColRef->id);
        if (pReference != NULL) {
          tstrncpy(binding.timeColumn, pReference->timeColumn, sizeof(binding.timeColumn));
        }
        void *pResult = taosArrayPush(rsp.pBindings, &binding);
        QUERY_CHECK_NULL(pResult, code, line, _return, terrno);
      }
      if (pColRef->hasRef && pColRef->tagCondLen > 0 && pColRef->tagCondJson != NULL) {
        SVTagCondEntry entry = {0};
        entry.colId = pColRef->id;
        entry.tagCondLen = pColRef->tagCondLen;
        entry.tagCondJson = taosStrdup(pColRef->tagCondJson);
        QUERY_CHECK_NULL(entry.tagCondJson, code, line, _return, terrno);
        void *pResult = taosArrayPush(rsp.pEntries, &entry);
        if (NULL == pResult) {
          taosMemoryFreeClear(entry.tagCondJson);
        }
        QUERY_CHECK_NULL(pResult, code, line, _return, terrno);
      }

      if (pColRef->hasRef && pColRef->filterCondLen > 0 && pColRef->filterCondJson != NULL) {
        SVtbColFilterCond filterCond = {0};
        filterCond.colId = pColRef->id;
        filterCond.filterCondLen = pColRef->filterCondLen;
        filterCond.filterCondJson = taosStrdup(pColRef->filterCondJson);
        QUERY_CHECK_NULL(filterCond.filterCondJson, code, line, _return, terrno);
        void *pResult = taosArrayPush(rsp.pFilterConds, &filterCond);
        if (NULL == pResult) {
          taosMemoryFreeClear(filterCond.filterCondJson);
        }
        QUERY_CHECK_NULL(pResult, code, line, _return, terrno);
      }
    }
  }
  rsp.numOfBindings = taosArrayGetSize(rsp.pBindings);
  rsp.numOfRefs = taosArrayGetSize(rsp.pEntries);
  rsp.numOfFilterConds = taosArrayGetSize(rsp.pFilterConds);

  rspSize = tSerializeSVTagCondRsp(NULL, 0, &rsp);
  if (rspSize < 0) {
    code = rspSize;
    qError("tSerializeSVTagCondRsp failed, error:%d", rspSize);
    goto _return;
  }
  if (direct) {
    pRsp = rpcMallocCont(rspSize);
  } else {
    pRsp = taosMemoryCalloc(1, rspSize);
  }
  QUERY_CHECK_NULL(pRsp, code, line, _return, terrno);
  rspSize = tSerializeSVTagCondRsp(pRsp, rspSize, &rsp);
  if (rspSize < 0) {
    code = rspSize;
    qError("tSerializeSVTagCondRsp failed, error:%d", rspSize);
    goto _return;
  }

_return:
  metaReaderClear(&mer);
  rspMsg.info = pMsg->info;
  rspMsg.pCont = pRsp;
  rspMsg.contLen = (code == 0) ? rspSize : 0;
  rspMsg.code = code;
  rspMsg.msgType = pMsg->msgType;
  if (code) {
    qError("%s failed at line %d since %s", __func__, line, tstrerror(code));
  }
  if (direct) {
    tmsgSendRsp(&rspMsg);
  } else {
    *pMsg = rspMsg;
  }
  tDestroySVTagCondRsp(&rsp);
  return code;
}

static int32_t vnodeGetCompStorage(SVnode *pVnode, int64_t *output) {
  int32_t code = 0;
#ifdef TD_ENTERPRISE
  int32_t now = taosGetTimestampSec();
  if (llabs(now - pVnode->config.vndStats.storageLastUpd) >= 30) {
    pVnode->config.vndStats.storageLastUpd = now;

    SDbSizeStatisInfo info = {0};
    if (0 == (code = vnodeGetDBSize(pVnode, &info))) {
      int64_t compSize =
          info.l1Size + info.l2Size + info.l3Size + info.cacheSize + info.walSize + info.metaSize + +info.ssSize;
      if (compSize >= 0) {
        pVnode->config.vndStats.compStorage = compSize;
      } else {
        vError("vnode get comp storage failed since compSize is negative:%" PRIi64, compSize);
        code = TSDB_CODE_APP_ERROR;
      }
    } else {
      vWarn("vnode get comp storage failed since %s", tstrerror(code));
    }
  }
  if (output) *output = pVnode->config.vndStats.compStorage;
#endif
  return code;
}

static void vnodeGetBufferInfo(SVnode *pVnode, int64_t *bufferSegmentUsed, int64_t *bufferSegmentSize) {
  *bufferSegmentUsed = 0;
  *bufferSegmentSize = 0;
  if (pVnode) {
    (void)taosThreadMutexLock(&pVnode->mutex);

    if (pVnode->inUse) {
      *bufferSegmentUsed = pVnode->inUse->size;
    }
    *bufferSegmentSize = pVnode->config.szBuf / VNODE_BUFPOOL_SEGMENTS;

    (void)taosThreadMutexUnlock(&pVnode->mutex);
  }
}

int32_t vnodeGetLoad(SVnode *pVnode, SVnodeLoad *pLoad) {
  SSyncState state = syncGetState(pVnode->sync);
  pLoad->syncAppliedIndex = pVnode->state.applied;
  syncGetCommitIndex(pVnode->sync, &pLoad->syncCommitIndex);

  pLoad->vgId = TD_VID(pVnode);
  pLoad->syncState = state.state;
  pLoad->syncRestore = state.restored;
  pLoad->syncTerm = state.term;
  pLoad->roleTimeMs = state.roleTimeMs;
  pLoad->startTimeMs = state.startTimeMs;
  pLoad->syncCanRead = state.canRead;
  pLoad->cacheUsage = tsdbCacheGetUsage(pVnode);
  pLoad->numOfCachedTables = tsdbCacheGetElems(pVnode);
  VNODE_DO_META_QUERY(pVnode, pLoad->numOfTables = metaGetTbNum(pVnode->pMeta));
  VNODE_DO_META_QUERY(pVnode, pLoad->numOfTimeSeries = metaGetTimeSeriesNum(pVnode->pMeta, 1));
  pLoad->totalStorage = (int64_t)3 * 1073741824;  // TODO
  (void)vnodeGetCompStorage(pVnode, &pLoad->compStorage);
  pLoad->pointsWritten = 100;
  pLoad->numOfSelectReqs = 1;
  pLoad->numOfInsertReqs = atomic_load_64(&pVnode->statis.nInsert);
  pLoad->numOfInsertSuccessReqs = atomic_load_64(&pVnode->statis.nInsertSuccess);
  pLoad->numOfBatchInsertReqs = atomic_load_64(&pVnode->statis.nBatchInsert);
  pLoad->numOfBatchInsertSuccessReqs = atomic_load_64(&pVnode->statis.nBatchInsertSuccess);
  vnodeGetBufferInfo(pVnode, &pLoad->bufferSegmentUsed, &pLoad->bufferSegmentSize);
  vDebug("vgId:%d, get vnode load, state:%s snapSeq:%d, learnerProgress:%d, totalIndex:%" PRId64, TD_VID(pVnode),
         syncStr(state.state), state.snapSeq, state.progress, state.totalIndex);
  pLoad->learnerProgress = state.progress;
  pLoad->snapSeq = state.snapSeq;
  pLoad->syncTotalIndex = state.totalIndex;
  pLoad->snapshotSending = syncSnapshotSending(pVnode->sync) ? 1 : 0;
  // Report per-target snapshot-send progress, so the mnode can display progress and compute the rate per target follower dnodeId.
  // Fetch the byte summary grouped by destDnodeId from tsdb, and convert each entry into an SVnodeSnapProgress filled into pLoad->pSnapProgress.
  pLoad->pSnapProgress = NULL;
  SArray *pSnapGroups = taosArrayInit(4, sizeof(STsdbSnapSendGroup));
  if (pSnapGroups != NULL) {
    tsdbGetSnapSendSummary(pVnode->pTsdb, pSnapGroups);
    int32_t numGroups = (int32_t)taosArrayGetSize(pSnapGroups);
    if (numGroups > 0) {
      pLoad->pSnapProgress = taosArrayInit(numGroups, sizeof(SVnodeSnapProgress));
      if (pLoad->pSnapProgress != NULL) {
        for (int32_t g = 0; g < numGroups; g++) {
          STsdbSnapSendGroup *pGroup = (STsdbSnapSendGroup *)taosArrayGet(pSnapGroups, g);
          if (pGroup == NULL) continue;
          SVnodeSnapProgress prog = {.destDnodeId = pGroup->destDnodeId,
                                     .snapTotalSize = pGroup->total,
                                     .snapTransferredSize = pGroup->transferred};
          if (taosArrayPush(pLoad->pSnapProgress, &prog) == NULL) {
            vError("vgId:%d, failed to push snap progress for destDnodeId:%d", TD_VID(pVnode), pGroup->destDnodeId);
          }
        }
        vDebug("vgId:%d, report snap send progress, numGroups:%d", TD_VID(pVnode), numGroups);
      } else {
        vError("vgId:%d, failed to alloc pSnapProgress array for vnode load", TD_VID(pVnode));
      }
    }
    taosArrayDestroy(pSnapGroups);
  } else {
    vError("vgId:%d, failed to alloc snap send groups array for vnode load", TD_VID(pVnode));
  }
  return 0;
}

int32_t vnodeGetLoadLite(SVnode *pVnode, SVnodeLoadLite *pLoad) {
  SSyncState syncState = syncGetState(pVnode->sync);
  if (syncState.state == TAOS_SYNC_STATE_LEADER || syncState.state == TAOS_SYNC_STATE_ASSIGNED_LEADER) {
    pLoad->vgId = TD_VID(pVnode);
    pLoad->nTimeSeries = metaGetTimeSeriesNum(pVnode->pMeta, 1);
    return 0;
  }
  return -1;
}
/**
 * @brief Reset the statistics value by monitor interval
 *
 * @param pVnode
 * @param pLoad
 */
void vnodeResetLoad(SVnode *pVnode, SVnodeLoad *pLoad) {
  VNODE_GET_LOAD_RESET_VALS(pVnode->statis.nInsert, pLoad->numOfInsertReqs, 64, "nInsert");
  VNODE_GET_LOAD_RESET_VALS(pVnode->statis.nInsertSuccess, pLoad->numOfInsertSuccessReqs, 64, "nInsertSuccess");
  VNODE_GET_LOAD_RESET_VALS(pVnode->statis.nBatchInsert, pLoad->numOfBatchInsertReqs, 64, "nBatchInsert");
  VNODE_GET_LOAD_RESET_VALS(pVnode->statis.nBatchInsertSuccess, pLoad->numOfBatchInsertSuccessReqs, 64,
                            "nBatchInsertSuccess");
}

void vnodeGetInfo(void *pVnode, const char **dbname, int32_t *vgId, SVnodeTableNums *pNums) {
  SVnode    *pVnodeObj = pVnode;
  SVnodeCfg *pConf = &pVnodeObj->config;

  if (dbname) {
    *dbname = pConf->dbname;
  }

  if (vgId) {
    *vgId = TD_VID(pVnodeObj);
  }

  if (pNums) {
    pNums->ntb = pConf->vndStats.numOfNTables;
    pNums->ctb = pConf->vndStats.numOfCTables;
    pNums->vtb = pConf->vndStats.numOfVTables;
    pNums->vctb = pConf->vndStats.numOfVCTables;
  }
}

int8_t vnodeGetSecurityLevel(void *pVnode) {
  SVnode *pVnodeObj = pVnode;
  return pVnodeObj->config.securityLevel;
}

// Same ownership rule as vnodeValidateTableHash, but takes the bare table name
// and returns a bool instead of raising TSDB_CODE_VND_HASH_MISMATCH, so scans
// can cheaply skip names this vnode cannot own. Mount-prefix trimming mirrors
// the create/lookup paths (metaFilterTableByHash, vnodeGetTableInfo).
bool vnodeTbNameInHashRange(void *pVnode, const char *tbName) {
  SVnode *pVnodeObj = pVnode;
  char    tbFName[TSDB_TABLE_FNAME_LEN + 1];
  (void)snprintf(tbFName, sizeof(tbFName), "%s.%s", pVnodeObj->config.dbname, tbName);
  tbFName[TSDB_TABLE_FNAME_LEN] = '\0';
  if (pVnodeObj->mounted) tTrimMountPrefix(tbFName);

  uint32_t hashValue = taosGetTbHashVal(tbFName, (int32_t)strlen(tbFName), pVnodeObj->config.hashMethod,
                                        pVnodeObj->config.hashPrefix, pVnodeObj->config.hashSuffix);
  return hashValue >= pVnodeObj->config.hashBegin && hashValue <= pVnodeObj->config.hashEnd;
}

int8_t vnodeGetTsdbPrecision(void *pVnode) {
  SVnode *pVnodeObj = pVnode;
  return pVnodeObj->config.tsdbCfg.precision;
}

bool vnodeHasPendingTxnEntries(void *pVnode) {
  SVnode *pVnodeObj = pVnode;
  return metaHasPendingTxnEntries(pVnodeObj->pMeta);
}

int32_t vnodeGetTableList(void *pVnode, int8_t type, SArray *pList) {
  if (type == TSDB_SUPER_TABLE) {
    return vnodeGetStbIdList(pVnode, 0, pList);
  } else {
    return TSDB_CODE_INVALID_PARA;
  }
}

int32_t vnodeGetAllTableList(SVnode *pVnode, uint64_t uid, SArray *list) {
  int32_t      code = TSDB_CODE_SUCCESS;
  SMCtbCursor *pCur = metaOpenCtbCursor(pVnode, uid, 1, 0);
  if (NULL == pCur) {
    qError("vnode get all table list failed");
    return terrno;
  }

  while (1) {
    tb_uid_t id = metaCtbCursorNext(pCur);
    if (id == 0) {
      break;
    }

    STableKeyInfo info = {uid = id};
    if (NULL == taosArrayPush(list, &info)) {
      qError("taosArrayPush failed");
      code = terrno;
      goto _exit;
    }
  }
_exit:
  metaCloseCtbCursor(pCur);
  return code;
}

int32_t vnodeGetCtbIdListByFilter(SVnode *pVnode, int64_t suid, SArray *list, bool (*filter)(void *arg), void *arg) {
  return 0;
}

int32_t vnodeGetCtbIdList(void *pVnode, int64_t suid, SArray *list) {
  int32_t      code = TSDB_CODE_SUCCESS;
  SVnode      *pVnodeObj = pVnode;
  SMCtbCursor *pCur = metaOpenCtbCursor(pVnodeObj, suid, 1, 0);
  if (NULL == pCur) {
    qError("vnode get ctb id list failed, suid:%" PRId64, suid);
    return terrno;
  }

  while (1) {
    tb_uid_t id = metaCtbCursorNext(pCur);
    if (id == 0) {
      break;
    }
    qTrace("vnodeGetCtbIdList: got ctb id %" PRId64 " for suid %" PRId64, id, suid);
    if (NULL == taosArrayPush(list, &id)) {
      qError("taosArrayPush failed");
      code = terrno;
      goto _exit;
    }
  }

_exit:
  metaCloseCtbCursor(pCur);
  return code;
}

int32_t vnodeGetStbIdList(SVnode *pVnode, int64_t suid, SArray *list) {
  int32_t      code = TSDB_CODE_SUCCESS;
  SMStbCursor *pCur = metaOpenStbCursor(pVnode->pMeta, suid);
  if (!pCur) {
    return TSDB_CODE_OUT_OF_MEMORY;
  }

  while (1) {
    tb_uid_t id = metaStbCursorNext(pCur);
    if (id == 0) {
      break;
    }

    if (NULL == taosArrayPush(list, &id)) {
      qError("taosArrayPush failed");
      code = terrno;
      goto _exit;
    }
  }

_exit:
  metaCloseStbCursor(pCur);
  return code;
}

int32_t vnodeGetStbIdListByFilter(SVnode *pVnode, int64_t suid, SArray *list, bool (*filter)(void *arg, void *arg1),
                                  void *arg) {
  int32_t      code = TSDB_CODE_SUCCESS;
  SMStbCursor *pCur = metaOpenStbCursor(pVnode->pMeta, suid);
  if (!pCur) {
    return terrno;
  }

  while (1) {
    tb_uid_t id = metaStbCursorNext(pCur);
    if (id == 0) {
      break;
    }

    if ((*filter) && (*filter)(arg, &id)) {
      continue;
    }

    if (NULL == taosArrayPush(list, &id)) {
      qError("taosArrayPush failed");
      code = terrno;
      goto _exit;
    }
  }

_exit:
  metaCloseStbCursor(pCur);
  return code;
}

int32_t vnodeGetCtbNum(SVnode *pVnode, int64_t suid, int64_t *num) {
  SMCtbCursor *pCur = metaOpenCtbCursor(pVnode, suid, 0, 0);
  if (!pCur) {
    return terrno;
  }

  *num = 0;
  while (1) {
    tb_uid_t id = metaCtbCursorNext(pCur);
    if (id == 0) {
      break;
    }

    ++(*num);
  }

  metaCloseCtbCursor(pCur);
  return TSDB_CODE_SUCCESS;
}

int32_t vnodeGetStbColumnNum(SVnode *pVnode, tb_uid_t suid, int *num) {
  SSchemaWrapper *pSW = metaGetTableSchema(pVnode->pMeta, suid, -1, 0, NULL, 0, false);
  if (pSW) {
    *num = pSW->nCols;
    tDeleteSchemaWrapper(pSW);
  } else {
    *num = 2;
  }

  return TSDB_CODE_SUCCESS;
}

int32_t vnodeGetStbInfo(SVnode *pVnode, tb_uid_t suid, int64_t *keep, int8_t *flags) {
  SMetaReader mr = {0};
  metaReaderDoInit(&mr, pVnode->pMeta, META_READER_NOLOCK, 0);

  int32_t code = metaReaderGetTableEntryByUid(&mr, suid);
  if (code == TSDB_CODE_SUCCESS) {
    if (keep) *keep = mr.me.stbEntry.keep;
    if (flags) *flags = mr.me.flags;
  } else {
    if (keep) *keep = 0;
    if (flags) *flags = 0;
  }

  metaReaderClear(&mr);
  return TSDB_CODE_SUCCESS;
}

bool vnodeIsTimeSeriesExcluded(SVnode *pVnode) {
  return grantIsTimeSeriesExcluded(pVnode);
}

int32_t vnodeGetTimeSeriesNum(SVnode *pVnode, int64_t *num) {
  SArray *suidList = NULL;

  if (vnodeIsTimeSeriesExcluded(pVnode)) {
    *num = 0;
    return TSDB_CODE_SUCCESS;
  }

  if (!(suidList = taosArrayInit(1, sizeof(tb_uid_t)))) {
    return terrno;
  }

  int32_t code = TSDB_CODE_SUCCESS;

  if (vnodeGetStbIdList(pVnode, 0, suidList) < 0) {
    qError("vgId:%d, failed to get stb id list error: %s", TD_VID(pVnode), terrstr());
    taosArrayDestroy(suidList);
    return terrno;
  }

  *num = 0;
  int64_t arrSize = taosArrayGetSize(suidList);
  for (int64_t i = 0; i < arrSize; ++i) {
    tb_uid_t suid = *(tb_uid_t *)taosArrayGet(suidList, i);

    int64_t ctbNum = 0;
    int32_t numOfCols = 0;
    int8_t  flags = 0;
    code = metaGetStbStats(pVnode, suid, &ctbNum, &numOfCols, &flags);
    if (TSDB_CODE_SUCCESS != code) {
      goto _exit;
    }
    if (!TABLE_IS_VIRTUAL(flags)) {
      *num += ctbNum * (numOfCols - 1);
    }
  }

_exit:
  taosArrayDestroy(suidList);
  return TSDB_CODE_SUCCESS;
}

int32_t vnodeGetAllCtbNum(SVnode *pVnode, int64_t *num) {
  SMStbCursor *pCur = metaOpenStbCursor(pVnode->pMeta, 0);
  if (!pCur) {
    return terrno;
  }

  *num = 0;
  while (1) {
    tb_uid_t id = metaStbCursorNext(pCur);
    if (id == 0) {
      break;
    }

    int64_t ctbNum = 0;
    int32_t code = vnodeGetCtbNum(pVnode, id, &ctbNum);
    if (TSDB_CODE_SUCCESS != code) {
      metaCloseStbCursor(pCur);
      return code;
    }

    *num += ctbNum;
  }

  metaCloseStbCursor(pCur);
  return TSDB_CODE_SUCCESS;
}

void *vnodeGetIdx(void *pVnode) {
  if (pVnode == NULL) {
    return NULL;
  }

  return metaGetIdx(((SVnode *)pVnode)->pMeta);
}

void *vnodeGetIvtIdx(void *pVnode) {
  if (pVnode == NULL) {
    return NULL;
  }
  return metaGetIvtIdx(((SVnode *)pVnode)->pMeta);
}

int32_t vnodeGetTableSchema(void *pVnode, int64_t uid, STSchema **pSchema, int64_t *suid, SSchemaWrapper **pTagSchema) {
  return tsdbGetTableSchema(((SVnode *)pVnode)->pMeta, uid, pSchema, suid, pTagSchema);
}

static FORCE_INLINE int32_t vnodeGetDBPrimaryInfo(SVnode *pVnode, SDbSizeStatisInfo *pInfo) {
  int32_t code = 0;
  char    path[TSDB_PATH_LEN] = {0};

  char   *dirName[] = {VNODE_TSDB_DIR, VNODE_WAL_DIR, VNODE_META_DIR, VNODE_TSDB_LAST_DIR};
  int64_t dirSize[4];

  vnodeGetPrimaryPath(pVnode, false, path, TSDB_PATH_LEN);
  int32_t offset = strlen(path);

  for (int i = 0; i < sizeof(dirName) / sizeof(dirName[0]); i++) {
    int64_t size = {0};
    (void)snprintf(path + offset, TSDB_PATH_LEN - offset, "%s%s", TD_DIRSEP, dirName[i]);
    if (taosDirExist(path)) {
      code = taosGetDirSize(path, &size);
      if (code != 0) {
        uWarn("vnode %d get dir %s %s size failed since %s", TD_VID(pVnode), path, dirName[i], tstrerror(code));
      }
    }
    path[offset] = 0;
    dirSize[i] = size;
  }

  pInfo->l1Size = 0;
  pInfo->walSize = dirSize[1];
  pInfo->metaSize = dirSize[2];
  pInfo->cacheSize = dirSize[3];
  return code;
}
int32_t vnodeGetDBSize(void *pVnode, SDbSizeStatisInfo *pInfo) {
  int32_t code = 0;
  int32_t lino = 0;
  SVnode *pVnodeObj = pVnode;
  if (pVnodeObj == NULL) {
    return TSDB_CODE_VND_NOT_EXIST;
  }
  code = vnodeGetDBPrimaryInfo(pVnode, pInfo);
  if (code != 0) goto _exit;

  code = tsdbGetFsSize(pVnodeObj->pTsdb, pInfo);
_exit:
  return code;
}

int32_t vnodeGetLastCacheStats(void *pVnode, SLastCacheStats *pStats) {
  SVnode *pVnodeObj = pVnode;
  if (pVnodeObj == NULL || pVnodeObj->pTsdb == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }

  int32_t code = tsdbGetLastCacheStats(pVnodeObj->pTsdb, pStats);
  if (code == 0) {
    pStats->dnodeId = vnodeGetDnodeId();
  }
  return code;
}

// Identity-only variant of vnodeGetLastCacheStats: reports whether this vnode has
// a last cache and its dnode id, without reading the RocksDB properties. Used by
// information_schema.ins_last_cache_stats when only dnode_id/vgroup_id/db_name
// are projected.
int32_t vnodeGetLastCacheStatsBasic(void *pVnode, int32_t *pDnodeId) {
  SVnode *pVnodeObj = pVnode;
  if (pVnodeObj == NULL || pVnodeObj->pTsdb == NULL || !tsdbHasLastCache(pVnodeObj->pTsdb)) {
    return TSDB_CODE_INVALID_PARA;
  }
  if (pDnodeId != NULL) {
    *pDnodeId = vnodeGetDnodeId();
  }
  return 0;
}

/*
 * Get raw write metrics for a vnode
 */
int32_t vnodeGetRawWriteMetrics(void *pVnode, SRawWriteMetrics *pRawMetrics) {
  if (pVnode == NULL || pRawMetrics == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }

  SVnode      *pVnode1 = (SVnode *)pVnode;
  SSyncMetrics syncMetrics = syncGetMetrics(pVnode1->sync);

  // Copy values following SRawWriteMetrics structure order
  pRawMetrics->total_requests = atomic_load_64(&pVnode1->writeMetrics.total_requests);
  pRawMetrics->total_rows = atomic_load_64(&pVnode1->writeMetrics.total_rows);
  pRawMetrics->total_bytes = atomic_load_64(&pVnode1->writeMetrics.total_bytes);
  pRawMetrics->fetch_batch_meta_time = atomic_load_64(&pVnode1->writeMetrics.fetch_batch_meta_time);
  pRawMetrics->fetch_batch_meta_count = atomic_load_64(&pVnode1->writeMetrics.fetch_batch_meta_count);
  pRawMetrics->preprocess_time = atomic_load_64(&pVnode1->writeMetrics.preprocess_time);
  pRawMetrics->wal_write_bytes = atomic_load_64(&syncMetrics.wal_write_bytes);
  pRawMetrics->wal_write_time = atomic_load_64(&syncMetrics.wal_write_time);
  pRawMetrics->apply_bytes = atomic_load_64(&pVnode1->writeMetrics.apply_bytes);
  pRawMetrics->apply_time = atomic_load_64(&pVnode1->writeMetrics.apply_time);
  pRawMetrics->commit_count = atomic_load_64(&pVnode1->writeMetrics.commit_count);
  pRawMetrics->commit_time = atomic_load_64(&pVnode1->writeMetrics.commit_time);
  pRawMetrics->memtable_wait_time = atomic_load_64(&pVnode1->writeMetrics.memtable_wait_time);
  pRawMetrics->blocked_commit_count = atomic_load_64(&pVnode1->writeMetrics.blocked_commit_count);
  pRawMetrics->blocked_commit_time = atomic_load_64(&pVnode1->writeMetrics.block_commit_time);
  pRawMetrics->merge_count = atomic_load_64(&pVnode1->writeMetrics.merge_count);
  pRawMetrics->merge_time = atomic_load_64(&pVnode1->writeMetrics.merge_time);
  pRawMetrics->last_cache_commit_time = atomic_load_64(&pVnode1->writeMetrics.last_cache_commit_time);
  pRawMetrics->last_cache_commit_count = atomic_load_64(&pVnode1->writeMetrics.last_cache_commit_count);

  return 0;
}

/*
 * Reset raw write metrics for a vnode by subtracting old values
 */
int32_t vnodeResetRawWriteMetrics(void *pVnode, const SRawWriteMetrics *pOldMetrics) {
  if (pVnode == NULL || pOldMetrics == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }

  SVnode *pVnode1 = (SVnode *)pVnode;

  // Reset vnode write metrics using atomic operations to subtract old values
  (void)atomic_sub_fetch_64(&pVnode1->writeMetrics.total_requests, pOldMetrics->total_requests);
  (void)atomic_sub_fetch_64(&pVnode1->writeMetrics.total_rows, pOldMetrics->total_rows);
  (void)atomic_sub_fetch_64(&pVnode1->writeMetrics.total_bytes, pOldMetrics->total_bytes);

  (void)atomic_sub_fetch_64(&pVnode1->writeMetrics.fetch_batch_meta_time, pOldMetrics->fetch_batch_meta_time);
  (void)atomic_sub_fetch_64(&pVnode1->writeMetrics.fetch_batch_meta_count, pOldMetrics->fetch_batch_meta_count);
  (void)atomic_sub_fetch_64(&pVnode1->writeMetrics.preprocess_time, pOldMetrics->preprocess_time);
  (void)atomic_sub_fetch_64(&pVnode1->writeMetrics.apply_bytes, pOldMetrics->apply_bytes);
  (void)atomic_sub_fetch_64(&pVnode1->writeMetrics.apply_time, pOldMetrics->apply_time);
  (void)atomic_sub_fetch_64(&pVnode1->writeMetrics.commit_count, pOldMetrics->commit_count);

  (void)atomic_sub_fetch_64(&pVnode1->writeMetrics.commit_time, pOldMetrics->commit_time);
  (void)atomic_sub_fetch_64(&pVnode1->writeMetrics.merge_time, pOldMetrics->merge_time);

  (void)atomic_sub_fetch_64(&pVnode1->writeMetrics.memtable_wait_time, pOldMetrics->memtable_wait_time);
  (void)atomic_sub_fetch_64(&pVnode1->writeMetrics.blocked_commit_count, pOldMetrics->blocked_commit_count);
  (void)atomic_sub_fetch_64(&pVnode1->writeMetrics.block_commit_time, pOldMetrics->blocked_commit_time);
  (void)atomic_sub_fetch_64(&pVnode1->writeMetrics.merge_count, pOldMetrics->merge_count);

  // Reset new cache metrics
  (void)atomic_sub_fetch_64(&pVnode1->writeMetrics.last_cache_commit_time, pOldMetrics->last_cache_commit_time);
  (void)atomic_sub_fetch_64(&pVnode1->writeMetrics.last_cache_commit_count, pOldMetrics->last_cache_commit_count);

  // Reset sync metrics
  SSyncMetrics syncMetrics = {
      .wal_write_bytes = pOldMetrics->wal_write_bytes,
      .wal_write_time = pOldMetrics->wal_write_time,
  };
  syncResetMetrics(pVnode1->sync, &syncMetrics);

  return 0;
}
