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

extern SDmNotifyHandle dmNotifyHdl;

int32_t metaAddTableColumn(SMeta *pMeta, int64_t version, SVAlterTbReq *pReq, STableMetaRsp *pRsp);
int32_t metaAddVChildOwnTag(SMeta *pMeta, int64_t version, SVAlterTbReq *pReq, STableMetaRsp *pRsp);
int32_t metaDropVChildOwnTag(SMeta *pMeta, int64_t version, SVAlterTbReq *pReq, STableMetaRsp *pRsp);
int32_t metaAddTableTag(SMeta *pMeta, int64_t version, SVAlterTbReq *pReq, STableMetaRsp *pRsp);
int32_t metaDropTableTag(SMeta *pMeta, int64_t version, SVAlterTbReq *pReq, STableMetaRsp *pRsp);
int32_t metaDropTableColumn(SMeta *pMeta, int64_t version, SVAlterTbReq *pReq, STableMetaRsp *pRsp);
int32_t metaAlterTableColumnName(SMeta *pMeta, int64_t version, SVAlterTbReq *pReq, STableMetaRsp *pRsp);
int32_t metaAlterTableTagName(SMeta *pMeta, int64_t version, SVAlterTbReq *pReq, STableMetaRsp *pRsp);
int32_t metaAlterTableColumnBytes(SMeta *pMeta, int64_t version, SVAlterTbReq *pReq, STableMetaRsp *pRsp);
int32_t metaUpdateTableMultiTableTagValue(SMeta *pMeta, int64_t version, SVAlterTbReq *pReq,
                                          STableMetaRsp *pMetaRsp);
int32_t metaUpdateTableChildTableTagValue(SMeta *pMeta, int64_t version, SVAlterTbReq *pReq,
                                          STableMetaRsp *pMetaRsp);
int32_t metaUpdateTableOptions2(SMeta *pMeta, int64_t version, SVAlterTbReq *pReq);
int32_t metaUpdateTableColCompress2(SMeta *pMeta, int64_t version, SVAlterTbReq *pReq);
int32_t metaAlterTableColumnRef(SMeta *pMeta, int64_t version, SVAlterTbReq *pReq, STableMetaRsp *pRsp);
int32_t metaRemoveTableColumnRef(SMeta *pMeta, int64_t version, SVAlterTbReq *pReq, STableMetaRsp *pRsp);
int32_t metaAlterTagRef(SMeta *pMeta, int64_t version, SVAlterTbReq *pReq, STableMetaRsp *pRsp);
int32_t metaAddTableSeries(SMeta *pMeta, int64_t version, SVAlterTbReq *pReq, STableMetaRsp *pRsp);
int32_t metaRemoveTableSeries(SMeta *pMeta, int64_t version, SVAlterTbReq *pReq, STableMetaRsp *pRsp);
int32_t metaSaveJsonVarToIdx(SMeta *pMeta, const SMetaEntry *pCtbEntry);

int32_t    metaDelJsonVarFromIdx(SMeta *pMeta, const SMetaEntry *pCtbEntry);
static int metaUpdateChangeTime(SMeta *pMeta, tb_uid_t uid, int64_t changeTimeMs);
static int metaDropTableByUid(SMeta *pMeta, tb_uid_t uid, int *type, tb_uid_t *pSuid, bool *pTsExcluded);
void       metaDestroyTagIdxKey(STagIdxKey *pTagIdxKey);
// opt ins_tables query
static int metaDeleteBtimeIdx(SMeta *pMeta, const SMetaEntry *pME);
static int metaDeleteNcolIdx(SMeta *pMeta, const SMetaEntry *pME);

int32_t updataTableColCmpr(SColCmprWrapper *pWp, SSchema *pSchema, int8_t add, uint32_t compress) {
  int32_t nCols = pWp->nCols;
  int32_t ver = pWp->version;
  if (add) {
    SColCmpr *p = taosMemoryRealloc(pWp->pColCmpr, sizeof(SColCmpr) * (nCols + 1));
    if (p == NULL) {
      return terrno;
    }
    pWp->pColCmpr = p;

    SColCmpr *pCol = p + nCols;
    pCol->id = pSchema->colId;
    pCol->alg = compress;
    pWp->nCols = nCols + 1;
    pWp->version = ver;
  } else {
    for (int32_t i = 0; i < nCols; i++) {
      SColCmpr *pOCmpr = &pWp->pColCmpr[i];
      if (pOCmpr->id == pSchema->colId) {
        int32_t left = (nCols - i - 1) * sizeof(SColCmpr);
        if (left) {
          memmove(pWp->pColCmpr + i, pWp->pColCmpr + i + 1, left);
        }
        nCols--;
        break;
      }
    }
    pWp->nCols = nCols;
    pWp->version = ver;
  }
  return 0;
}

int32_t addTableExtSchema(SMetaEntry *pEntry, const SSchema *pColumn, int32_t newColNum, SExtSchema *pExtSchema) {
  // no need to add ext schema when no column needs ext schemas
  if (!HAS_TYPE_MOD(pColumn) && !pEntry->pExtSchemas) return 0;
  if (!pEntry->pExtSchemas) {
    // add a column which needs ext schema
    // set all extschemas to zero for all columns alrady existed
    pEntry->pExtSchemas = (SExtSchema *)taosMemoryCalloc(newColNum, sizeof(SExtSchema));
  } else {
    // already has columns with ext schema
    pEntry->pExtSchemas = (SExtSchema *)taosMemoryRealloc(pEntry->pExtSchemas, sizeof(SExtSchema) * newColNum);
  }
  if (!pEntry->pExtSchemas) return terrno;
  pEntry->pExtSchemas[newColNum - 1] = *pExtSchema;
  return 0;
}

int32_t dropTableExtSchema(SMetaEntry *pEntry, int32_t dropColId, int32_t newColNum) {
  // no ext schema, no need to drop
  if (!pEntry->pExtSchemas) return 0;
  if (dropColId == newColNum) {
    // drop the last column
    pEntry->pExtSchemas[dropColId - 1] = (SExtSchema){0};
  } else {
    // drop a column in the middle
    memmove(pEntry->pExtSchemas + dropColId, pEntry->pExtSchemas + dropColId + 1,
            (newColNum - dropColId) * sizeof(SExtSchema));
  }
  for (int32_t i = 0; i < newColNum; i++) {
    if (hasExtSchema(pEntry->pExtSchemas + i)) return 0;
  }
  taosMemoryFreeClear(pEntry->pExtSchemas);
  return 0;
}

int32_t updataTableColRef(SColRefWrapper *pWp, const SSchema *pSchema, int8_t add, SColRef *pColRef) {
  int32_t nCols = pWp->nCols;
  if (add) {
    SColRef *p = taosMemoryRealloc(pWp->pColRef, sizeof(SColRef) * (nCols + 1));
    if (p == NULL) {
      return terrno;
    }
    pWp->pColRef = p;

    SColRef *pCol = p + nCols;
    // The element comes from realloc and is uninitialized; zero it so owned
    // condition pointers are NULL on every code path below.
    memset(pCol, 0, sizeof(SColRef));
    if (NULL == pColRef) {
      pCol->hasRef = false;
      pCol->id = pSchema->colId;
    } else {
      pCol->hasRef = pColRef->hasRef;
      pCol->id = pSchema->colId;
      if (pCol->hasRef) {
        pCol->refType = pColRef->refType;
        tstrncpy(pCol->refSourceName, pColRef->refSourceName, TSDB_EXT_SOURCE_NAME_LEN);
        tstrncpy(pCol->refSchemaName, pColRef->refSchemaName, TSDB_EXT_SOURCE_SCHEMA_LEN);
        tstrncpy(pCol->refDbName, pColRef->refDbName, TSDB_DB_NAME_LEN);
        tstrncpy(pCol->refTableName, pColRef->refTableName, TSDB_TABLE_NAME_LEN);
        tstrncpy(pCol->refColName, pColRef->refColName, TSDB_COL_NAME_LEN);
        if (pColRef->tagCondLen > 0) {
          pCol->tagCondLen = pColRef->tagCondLen;
          pCol->tagCondJson = taosStrdup(pColRef->tagCondJson);
          if (NULL == pCol->tagCondJson) {
            pCol->tagCondLen = 0;
            return terrno;
          }
        } else {
          pCol->tagCondLen = 0;
          pCol->tagCondJson = NULL;
        }
        if (pColRef->filterCondLen > 0) {
          pCol->filterCondLen = pColRef->filterCondLen;
          pCol->filterCondJson = taosStrdup(pColRef->filterCondJson);
          if (NULL == pCol->filterCondJson) {
            taosMemoryFreeClear(pCol->tagCondJson);
            pCol->tagCondLen = 0;
            pCol->filterCondLen = 0;
            return terrno;
          }
        }
      }
    }
    pWp->nCols = nCols + 1;
    pWp->version++;
  } else {
    for (int32_t i = 0; i < nCols; i++) {
      SColRef *pOColRef = &pWp->pColRef[i];
      if (pOColRef->id == pSchema->colId) {
        taosMemoryFreeClear(pOColRef->tagCondJson);
        taosMemoryFreeClear(pOColRef->filterCondJson);
        int32_t left = (nCols - i - 1) * sizeof(SColRef);
        if (left) {
          memmove(pWp->pColRef + i, pWp->pColRef + i + 1, left);
        }
        nCols--;
        break;
      }
    }
    pWp->nCols = nCols;
    pWp->version++;
  }
  return 0;
}

static int32_t metaFillRspSchemaExt(const SSchemaWrapper *pSchema, const SExtSchema *pExtSchemas,
                                    SSchemaExt *pSchemaExt);

int metaUpdateMetaRsp(tb_uid_t uid, char *tbName, SSchemaWrapper *pSchema, const SExtSchema *pExtSchemas,
                      int64_t ownerId, STableMetaRsp *pMetaRsp) {
  pMetaRsp->pSchemas = taosMemoryMalloc(pSchema->nCols * sizeof(SSchema));
  if (NULL == pMetaRsp->pSchemas) {
    return terrno;
  }

  pMetaRsp->pSchemaExt = taosMemoryCalloc(1, pSchema->nCols * sizeof(SSchemaExt));
  if (pMetaRsp->pSchemaExt == NULL) {
    taosMemoryFree(pMetaRsp->pSchemas);
    return terrno;
  }

  tstrncpy(pMetaRsp->tbName, tbName, TSDB_TABLE_NAME_LEN);
  pMetaRsp->numOfColumns = pSchema->nCols;
  pMetaRsp->tableType = TSDB_NORMAL_TABLE;
  pMetaRsp->sversion = pSchema->version;
  pMetaRsp->rversion = 1;
  pMetaRsp->tuid = uid;
  pMetaRsp->virtualStb = false; // super table will never be processed here
  if (ownerId != 0) pMetaRsp->ownerId = ownerId;

  memcpy(pMetaRsp->pSchemas, pSchema->pSchema, pSchema->nCols * sizeof(SSchema));

  // RECORD_RECV_TIME: the hidden receive-time column (always last) is internal. Strip it from the response and
  // tell the client through recordRecvTime that it exists. pSchemas/pSchemaExt keep their full size, only the
  // reported column count shrinks, so callers filling pSchemaExt by colCmpr stay in bounds.
  pMetaRsp->recordRecvTime = 0;
  if (HAS_RECV_TIME_COL(pMetaRsp->pSchemas, pMetaRsp->numOfColumns)) {
    pMetaRsp->numOfColumns--;
    pMetaRsp->recordRecvTime = 1;
  }

  return metaFillRspSchemaExt(pSchema, pExtSchemas, pMetaRsp->pSchemaExt);
}

static int32_t metaFillRspSchemaExt(const SSchemaWrapper *pSchema, const SExtSchema *pExtSchemas, SSchemaExt *pSchemaExt) {
  if (pSchema == NULL || pSchemaExt == NULL) {
    return TSDB_CODE_SUCCESS;
  }

  for (int32_t i = 0; i < pSchema->nCols; ++i) {
    pSchemaExt[i].colId = pSchema->pSchema[i].colId;
  }

  if (pExtSchemas != NULL) {
    for (int32_t i = 0; i < pSchema->nCols; ++i) {
      pSchemaExt[i].typeMod = pExtSchemas[i].typeMod;
    }
  }

  return TSDB_CODE_SUCCESS;
}

static int32_t metaCopyColRefEntries(const SColRef *pSrc, int32_t nRefs, SColRef *pDst) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  int32_t copied = 0;
  QUERY_CHECK_CONDITION(nRefs >= 0, code, lino, _return, TSDB_CODE_APP_ERROR);
  if (nRefs > 0) {
    QUERY_CHECK_NULL(pSrc, code, lino, _return, TSDB_CODE_APP_ERROR);
    QUERY_CHECK_NULL(pDst, code, lino, _return, TSDB_CODE_APP_ERROR);
  }
  for (int32_t i = 0; i < nRefs; i++) {
    pDst[i] = pSrc[i];
    pDst[i].tagCondJson = NULL;
    pDst[i].filterCondJson = NULL;
    copied++;
    QUERY_CHECK_CONDITION(pSrc[i].tagCondLen >= 0 && pSrc[i].filterCondLen >= 0, code, lino, _return,
                          TSDB_CODE_APP_ERROR);
    // Persisted lengths count payload bytes only; both copies retain a trailing NUL.
    if (pSrc[i].tagCondLen > 0) {
      QUERY_CHECK_NULL(pSrc[i].tagCondJson, code, lino, _return, TSDB_CODE_APP_ERROR);
      pDst[i].tagCondJson = taosMemoryMalloc((size_t)pSrc[i].tagCondLen + 1);
      QUERY_CHECK_NULL(pDst[i].tagCondJson, code, lino, _return, terrno);
      memcpy(pDst[i].tagCondJson, pSrc[i].tagCondJson, pSrc[i].tagCondLen);
      pDst[i].tagCondJson[pSrc[i].tagCondLen] = '\0';
    }
    if (pSrc[i].filterCondLen > 0) {
      QUERY_CHECK_NULL(pSrc[i].filterCondJson, code, lino, _return, TSDB_CODE_APP_ERROR);
      pDst[i].filterCondJson = taosMemoryMalloc((size_t)pSrc[i].filterCondLen + 1);
      QUERY_CHECK_NULL(pDst[i].filterCondJson, code, lino, _return, terrno);
      memcpy(pDst[i].filterCondJson, pSrc[i].filterCondJson, pSrc[i].filterCondLen);
      pDst[i].filterCondJson[pSrc[i].filterCondLen] = '\0';
    }
  }

_return:
  if (TSDB_CODE_SUCCESS != code) {
    tFreeSColRefArray(pDst, copied);
    for (int32_t i = 0; i < copied; i++) {
      pDst[i].tagCondLen = 0;
      pDst[i].filterCondLen = 0;
    }
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

int32_t metaBuildMergedColView(const SMetaEntry *pEntry, const SSchemaWrapper *pRowSchema,
                               SSchema **ppSchemas, SColRef **ppColRefs, int32_t *pNumCols) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t nCols = (pRowSchema != NULL) ? pRowSchema->nCols : 0;
  int32_t nOwnCols = 0;

  if (pEntry != NULL && pEntry->type == TSDB_VIRTUAL_CHILD_TABLE) {
    nOwnCols = pEntry->own.nOwnCols;
    if (pEntry->colRef.nCols != nCols) {
      // the persisted colRef array must stay position-aligned with the vstb row schema
      metaError("%s failed since vchild %s colRef num %d does not match vstb schema num %d", __func__,
                pEntry->name ? pEntry->name : "", pEntry->colRef.nCols, nCols);
      return TSDB_CODE_APP_ERROR;
    }
    // defensive: validate the own arrays up front regardless of which outputs the caller
    // requests (same guards as metaUpdateVtbMetaRsp); this exported API may be handed a
    // non-decoder-built entry
    if (nOwnCols > 0 && (pEntry->own.pOwnColSchemas == NULL || pEntry->own.pOwnColRefs == NULL)) {
      metaError("%s failed since vchild %s own col num %d but own col schemas/refs are NULL", __func__,
                pEntry->name ? pEntry->name : "", nOwnCols);
      return TSDB_CODE_APP_ERROR;
    }
  }

  int32_t nMerged = nCols + nOwnCols;
  if (nMerged <= 0) {
    if (ppSchemas) *ppSchemas = NULL;
    if (ppColRefs) *ppColRefs = NULL;
    if (pNumCols) *pNumCols = 0;
    return TSDB_CODE_SUCCESS;
  }

  SSchema *pSchemas = NULL;
  SColRef *pColRefs = NULL;
  if (ppSchemas) {
    pSchemas = (SSchema *)taosMemoryMalloc(nMerged * sizeof(SSchema));
    if (NULL == pSchemas) {
      return terrno;
    }
    if (nCols > 0) {
      memcpy(pSchemas, pRowSchema->pSchema, nCols * sizeof(SSchema));
    }
    for (int32_t i = 0; i < nOwnCols; i++) {
      pSchemas[nCols + i] = pEntry->own.pOwnColSchemas[i];
    }
  }

  if (ppColRefs) {
    pColRefs = (SColRef *)taosMemoryCalloc(nMerged, sizeof(SColRef));
    if (NULL == pColRefs) {
      taosMemoryFreeClear(pSchemas);
      return terrno;
    }
    // pEntry may legitimately be NULL (caller passes only the vstb schema with no child
    // entry): there is nothing to copy refs from then, the calloc'd zeros are the answer
    if (pEntry != NULL) {
      if (nCols > 0) {
        code = metaCopyColRefEntries(pEntry->colRef.pColRef, nCols, pColRefs);
        if (code) {
          goto _error;
        }
      }
      code = metaCopyColRefEntries(pEntry->own.pOwnColRefs, nOwnCols, pColRefs + nCols);
      if (code) {
        goto _error;
      }
    }
  }

  if (ppSchemas) *ppSchemas = pSchemas;
  if (ppColRefs) *ppColRefs = pColRefs;
  if (pNumCols) *pNumCols = nMerged;
  return TSDB_CODE_SUCCESS;

_error:
  if (pColRefs) {
    tFreeSColRefArray(pColRefs, nMerged);
    taosMemoryFreeClear(pColRefs);
  }
  taosMemoryFreeClear(pSchemas);
  return code;
}

int32_t metaBuildMergedTagView(const SMetaEntry *pEntry, const SSchemaWrapper *pTagSchema, SSchema **ppTags,
                               int32_t *pNumTags) {
  int32_t nTags = (pTagSchema != NULL) ? pTagSchema->nCols : 0;
  int32_t nOwnTags = 0;

  if (pEntry != NULL && pEntry->type == TSDB_VIRTUAL_CHILD_TABLE) {
    nOwnTags = pEntry->own.nOwnTags;
    // defensive: validate the own arrays up front regardless of which outputs the caller
    // requests (same guards as metaUpdateVtbMetaRsp); this exported API may be handed a
    // non-decoder-built entry
    if (nOwnTags > 0 && pEntry->own.pOwnTagSchemas == NULL) {
      metaError("%s failed since vchild %s own tag num %d but own tag schemas are NULL", __func__,
                pEntry->name ? pEntry->name : "", nOwnTags);
      return TSDB_CODE_APP_ERROR;
    }
  }

  int32_t nMerged = nTags + nOwnTags;
  if (nMerged <= 0) {
    if (ppTags) *ppTags = NULL;
    if (pNumTags) *pNumTags = 0;
    return TSDB_CODE_SUCCESS;
  }

  SSchema *pTags = NULL;
  if (ppTags) {
    pTags = (SSchema *)taosMemoryMalloc(nMerged * sizeof(SSchema));
    if (NULL == pTags) {
      return terrno;
    }
    if (nTags > 0) {
      memcpy(pTags, pTagSchema->pSchema, nTags * sizeof(SSchema));
    }
    // own tag colIds are allocated from TSDB_VCHILD_OWN_COL_ID_BASE upwards, so the merged
    // view stays ascending by colId, matching the cid-sorted shared pTags blob
    for (int32_t i = 0; i < nOwnTags; i++) {
      pTags[nTags + i] = pEntry->own.pOwnTagSchemas[i];
    }
  }

  if (ppTags) *ppTags = pTags;
  if (pNumTags) *pNumTags = nMerged;
  return TSDB_CODE_SUCCESS;
}

int32_t metaUpdateVtbMetaRsp(SMetaEntry *pEntry, char *tbName, const SSchemaWrapper *pSchema,
                             const SSchemaWrapper *pTagSchema, const SColRefWrapper *pRef,
                             const SExtSchema *pExtSchemas, int64_t ownerId, STableMetaRsp *pMetaRsp, int8_t tableType) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t line = 0;
  QUERY_CHECK_NULL(pRef, code, line, _return, TSDB_CODE_INVALID_PARA);

  // For a virtual child table the response carries the merged view: vstb row schema followed
  // by the vchild's own (extension) columns, and persisted colRef followed by own col refs.
  int32_t nOwnCols = (tableType == TSDB_VIRTUAL_CHILD_TABLE && pEntry) ? pEntry->own.nOwnCols : 0;
  // The tag region of pSchemas is filled only for virtual child tables: vstb tag schema
  // (pTagSchema) followed by the vchild's own (extension) tags. Own tag colIds are allocated
  // from TSDB_VCHILD_OWN_COL_ID_BASE upwards, so the merged tag region stays ascending by colId.
  int32_t nOwnTags = (tableType == TSDB_VIRTUAL_CHILD_TABLE && pEntry) ? pEntry->own.nOwnTags : 0;
  int32_t nStbTags = (tableType == TSDB_VIRTUAL_CHILD_TABLE && pTagSchema) ? pTagSchema->nCols : 0;

  // defensive: the own arrays must be present when the counters say so (an entry not built by
  // the decoder could violate this); same guards as metaBuildMergedColView/metaBuildMergedTagView
  if (nOwnCols > 0 && (pEntry->own.pOwnColSchemas == NULL || pEntry->own.pOwnColRefs == NULL)) {
    metaError("%s failed since vchild %s own col num %d but own col schemas/refs are NULL", __func__,
              pEntry->name ? pEntry->name : "", nOwnCols);
    return TSDB_CODE_APP_ERROR;
  }
  if (nOwnTags > 0 && pEntry->own.pOwnTagSchemas == NULL) {
    metaError("%s failed since vchild %s own tag num %d but own tag schemas are NULL", __func__,
              pEntry->name ? pEntry->name : "", nOwnTags);
    return TSDB_CODE_APP_ERROR;
  }
  // a virtual child response always needs the row schema: the merged view (vstb row schema +
  // own columns + tag region) is emitted as one pSchemas block inside `if (pSchema)`, so a
  // NULL pSchema would silently skip numOfColumns/numOfTags and the whole tag region. Every
  // current vchild caller passes &pSuper->stbEntry.schemaRow (never NULL); reject explicitly
  // rather than emit a half-filled response.
  if (tableType == TSDB_VIRTUAL_CHILD_TABLE && pSchema == NULL) {
    metaError("%s failed since vchild %s has no vstb row schema", __func__, tbName ? tbName : "");
    return TSDB_CODE_APP_ERROR;
  }

  if (pSchema) {
    int32_t nMergedCols = pSchema->nCols + nOwnCols;
    int32_t nMergedTags = nStbTags + nOwnTags;
    pMetaRsp->pSchemas = taosMemoryMalloc((nMergedCols + nMergedTags) * sizeof(SSchema));
    if (NULL == pMetaRsp->pSchemas) {
      code = terrno;
      goto _return;
    }

    pMetaRsp->pSchemaExt = taosMemoryCalloc(nMergedCols, sizeof(SSchemaExt));
    if (pMetaRsp->pSchemaExt == NULL) {
      code = terrno;
      goto _return;
    }

    pMetaRsp->numOfColumns = nMergedCols;
    pMetaRsp->numOfTags = nMergedTags;
    pMetaRsp->sversion = pSchema->version;
    // tversion keeps the vstb tag schema version; own tag changes are tracked by rversion
    if (pTagSchema) {
      pMetaRsp->tversion = pTagSchema->version;
    }
    memcpy(pMetaRsp->pSchemas, pSchema->pSchema, pSchema->nCols * sizeof(SSchema));
    for (int32_t i = 0; i < nOwnCols; i++) {
      pMetaRsp->pSchemas[pSchema->nCols + i] = pEntry->own.pOwnColSchemas[i];
    }
    if (nStbTags > 0) {
      memcpy(pMetaRsp->pSchemas + nMergedCols, pTagSchema->pSchema, nStbTags * sizeof(SSchema));
    }
    for (int32_t i = 0; i < nOwnTags; i++) {
      pMetaRsp->pSchemas[nMergedCols + nStbTags + i] = pEntry->own.pOwnTagSchemas[i];
    }

    // ext schema: vstb part from the super table; own columns carry typeMod (e.g. decimal
    // precision/scale) when the entry persisted own-col ext, otherwise stay zeroed.
    code = metaFillRspSchemaExt(pSchema, pExtSchemas, pMetaRsp->pSchemaExt);
    if (code != TSDB_CODE_SUCCESS) {
      goto _return;
    }
    for (int32_t i = 0; i < nOwnCols; i++) {
      pMetaRsp->pSchemaExt[pSchema->nCols + i].colId = pEntry->own.pOwnColSchemas[i].colId;
      if (pEntry->own.pOwnColExtSchemas != NULL) {
        pMetaRsp->pSchemaExt[pSchema->nCols + i].typeMod = pEntry->own.pOwnColExtSchemas[i].typeMod;
      }
    }
  }

  int32_t nColRefs = pRef->nCols + nOwnCols;
  if (nColRefs > 0) {
    pMetaRsp->pColRefs = taosMemoryCalloc(nColRefs, sizeof(SColRef));
    if (NULL == pMetaRsp->pColRefs) {
      code = terrno;
      goto _return;
    }
    // set early so the _return cleanup (tFreeSTableMetaRsp) frees any deep-copied
    // tagCondJson strings if one of the copy loops below fails midway
    pMetaRsp->numOfColRefs = nColRefs;

    code = metaCopyColRefEntries(pRef->pColRef, pRef->nCols, pMetaRsp->pColRefs);
    if (code != TSDB_CODE_SUCCESS) {
      goto _return;
    }
    if (nOwnCols > 0) {
      code = metaCopyColRefEntries(pEntry->own.pOwnColRefs, nOwnCols, pMetaRsp->pColRefs + pRef->nCols);
      if (code != TSDB_CODE_SUCCESS) {
        goto _return;
      }
    }
  } else {
    pMetaRsp->pColRefs = NULL;
  }

  tstrncpy(pMetaRsp->tbName, tbName, TSDB_TABLE_NAME_LEN);
  if (tableType == TSDB_VIRTUAL_NORMAL_TABLE || tableType == TSDB_NORMAL_TABLE) {
    pMetaRsp->tuid = pEntry->uid;
  } else if (tableType == TSDB_VIRTUAL_CHILD_TABLE) {
    pMetaRsp->tuid = pEntry->uid;
    pMetaRsp->suid = pEntry->ctbEntry.suid;
  }

  pMetaRsp->tableType = tableType;
  pMetaRsp->virtualStb = false; // super table will never be processed here
  pMetaRsp->numOfColRefs = nColRefs;
  pMetaRsp->rversion = pRef->version;
  if (ownerId != 0) pMetaRsp->ownerId = ownerId;

  // Populate tag references
  if (pRef->nTagRefs > 0 && pRef->pTagRef) {
    pMetaRsp->pTagRefs = taosMemoryCalloc(pRef->nTagRefs, sizeof(SColRef));
    if (NULL == pMetaRsp->pTagRefs) {
      code = terrno;
      goto _return;
    }
    // set early so the _return cleanup (tFreeSTableMetaRsp) frees any deep-copied
    // tagCondJson strings if the copy below fails midway
    pMetaRsp->numOfTagRefs = pRef->nTagRefs;
    // same copy semantics as the colRef path above: guard on tagCondLen and copy by length
    code = metaCopyColRefEntries(pRef->pTagRef, pRef->nTagRefs, pMetaRsp->pTagRefs);
    if (code != TSDB_CODE_SUCCESS) {
      goto _return;
    }
  } else {
    pMetaRsp->pTagRefs = NULL;
    pMetaRsp->numOfTagRefs = 0;
  }

  code = tCloneVtableReferenceExt(&pEntry->referenceExt, &pMetaRsp->referenceExt);
  QUERY_CHECK_CODE(code, line, _return);

  // Populate series
  if (pEntry->series.nSeries > 0) {
    pMetaRsp->numOfSeries = pEntry->series.nSeries;
    pMetaRsp->pSeries = taosMemoryCalloc(pEntry->series.nSeries, sizeof(SSeriesEntry));
    QUERY_CHECK_NULL(pMetaRsp->pSeries, code, line, _return, terrno);
    for (int32_t i = 0; i < pEntry->series.nSeries; i++) {
      SSeriesEntry *src = &pEntry->series.pSeries[i];
      SSeriesEntry *dst = &pMetaRsp->pSeries[i];
      tstrncpy(dst->alias, src->alias, TSDB_COL_NAME_LEN);
      tstrncpy(dst->sourceName, src->sourceName, TSDB_EXT_SOURCE_NAME_LEN);
      tstrncpy(dst->dbName, src->dbName, TSDB_DB_NAME_LEN);
      tstrncpy(dst->measurementName, src->measurementName, TSDB_TABLE_NAME_LEN);
      dst->tagCondLen = src->tagCondLen;
      if (src->tagCondJson) {
        dst->tagCondJson = taosStrdup(src->tagCondJson);
        QUERY_CHECK_NULL(dst->tagCondJson, code, line, _return, terrno);
      }
    }
  } else {
    pMetaRsp->numOfSeries = 0;
    pMetaRsp->pSeries = NULL;
  }

_return:
  if (TSDB_CODE_SUCCESS != code) {
    tFreeSTableMetaRsp(pMetaRsp);
    qError("%s failed at line %d since %s", __func__, line, tstrerror(code));
  }
  return code;
}

int metaSaveJsonVarToIdx(SMeta *pMeta, const SMetaEntry *pCtbEntry) {
  int32_t code = 0;

#ifdef USE_INVERTED_INDEX
  if (pMeta->pTagIvtIdx == NULL || pCtbEntry == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  void       *data = pCtbEntry->ctbEntry.pTags;

  tb_uid_t    suid = pCtbEntry->ctbEntry.suid;
  tb_uid_t    tuid = pCtbEntry->uid;

  SArray *pTagVals = NULL;
  code = tTagToValArray((const STag *)data, &pTagVals);
  if (code) {
    return code;
  }

  SIndexMultiTerm *terms = indexMultiTermCreate();
  if (terms == NULL) {
    code = terrno;
    taosArrayDestroy(pTagVals);
    return code;
  }

  int16_t nCols = taosArrayGetSize(pTagVals);
  for (int i = 0; i < nCols; i++) {
    STagVal *pTagVal = (STagVal *)taosArrayGet(pTagVals, i);
    char     type = pTagVal->type;

    char   *key = pTagVal->pKey;
    int32_t nKey = strlen(key);

    SIndexTerm *term = NULL;
    if (type == TSDB_DATA_TYPE_NULL) {
      term = indexTermCreate(suid, ADD_VALUE, TSDB_DATA_TYPE_VARCHAR, key, nKey, NULL, 0);
    } else if (type == TSDB_DATA_TYPE_NCHAR) {
      char *val = taosMemoryMalloc(pTagVal->nData + VARSTR_HEADER_SIZE);
      if (val == NULL) TAOS_CHECK_GOTO(terrno, NULL, _exception);
      varDataSetLen(val, pTagVal->nData);
      if (pTagVal->nData > 0) memcpy(varDataVal(val), pTagVal->pData, pTagVal->nData);
      term = indexTermCreate(suid, ADD_VALUE, TSDB_DATA_TYPE_NCHAR,
                               key, nKey, val, pTagVal->nData);
      taosMemoryFree(val);
    } else if (type == TSDB_DATA_TYPE_DOUBLE) {
      double val = *(double *)(&pTagVal->i64);
      int    len = sizeof(val);
      term = indexTermCreate(suid, ADD_VALUE, type, key, nKey, (const char *)&val, len);
    } else if (type == TSDB_DATA_TYPE_BOOL) {
      int val = *(int *)(&pTagVal->i64);
      int len = sizeof(val);
      term = indexTermCreate(suid, ADD_VALUE, TSDB_DATA_TYPE_BOOL, key, nKey, (const char *)&val, len);
    }

    if (term != NULL) {
      int32_t ret = indexMultiTermAdd(terms, term);
      if (ret < 0) {
        metaError("vgId:%d, failed to add term to multi term, uid: %" PRId64 ", key: %s, type: %d, ret: %d",
                  TD_VID(pMeta->pVnode), tuid, key, type, ret);
        indexTermDestroy(term);
        code = ret;
        goto _exception;
      }
    } else {
      code = terrno;
      goto _exception;
    }
  }
  code = indexJsonPut(pMeta->pTagIvtIdx, terms, tuid);
  indexMultiTermDestroy(terms);

  taosArrayDestroy(pTagVals);
  return code;
_exception:
  indexMultiTermDestroy(terms);
  taosArrayDestroy(pTagVals);
#endif
  return code;
}
int metaDelJsonVarFromIdx(SMeta *pMeta, const SMetaEntry *pCtbEntry) {
  int32_t code = 0;
#ifdef USE_INVERTED_INDEX
  if (pMeta->pTagIvtIdx == NULL || pCtbEntry == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  void       *data = pCtbEntry->ctbEntry.pTags;

  tb_uid_t    suid = pCtbEntry->ctbEntry.suid;
  tb_uid_t    tuid = pCtbEntry->uid;

  SArray *pTagVals = NULL;
  code = tTagToValArray((const STag *)data, &pTagVals);
  if (code) {
    return code;
  }

  SIndexMultiTerm *terms = indexMultiTermCreate();
  if (terms == NULL) {
    code = terrno;
    taosArrayDestroy(pTagVals);
    return code;
  }

  int16_t nCols = taosArrayGetSize(pTagVals);
  for (int i = 0; i < nCols; i++) {
    STagVal *pTagVal = (STagVal *)taosArrayGet(pTagVals, i);
    char     type = pTagVal->type;

    char   *key = pTagVal->pKey;
    int32_t nKey = strlen(key);

    SIndexTerm *term = NULL;
    if (type == TSDB_DATA_TYPE_NULL) {
      term = indexTermCreate(suid, DEL_VALUE, TSDB_DATA_TYPE_VARCHAR, key, nKey, NULL, 0);
    } else if (type == TSDB_DATA_TYPE_NCHAR) {
      char *val = taosMemoryMalloc(pTagVal->nData + VARSTR_HEADER_SIZE);
      if (val == NULL) TAOS_CHECK_GOTO(terrno, NULL, _exception);
      varDataSetLen(val, pTagVal->nData);
      if (pTagVal->nData > 0) memcpy(varDataVal(val), pTagVal->pData, pTagVal->nData);
      term = indexTermCreate(suid, DEL_VALUE, TSDB_DATA_TYPE_NCHAR,
                               key, nKey, val, pTagVal->nData);
      taosMemoryFree(val);
    } else if (type == TSDB_DATA_TYPE_DOUBLE) {
      double val = *(double *)(&pTagVal->i64);
      int    len = sizeof(val);
      term = indexTermCreate(suid, DEL_VALUE, type, key, nKey, (const char *)&val, len);
    } else if (type == TSDB_DATA_TYPE_BOOL) {
      int val = *(int *)(&pTagVal->i64);
      int len = sizeof(val);
      term = indexTermCreate(suid, DEL_VALUE, TSDB_DATA_TYPE_BOOL, key, nKey, (const char *)&val, len);
    }
    if (term != NULL) {
      int32_t ret = indexMultiTermAdd(terms, term);
      if (ret < 0) {
        metaError("vgId:%d, failed to add term to multi term, uid: %" PRId64 ", key: %s, type: %d, ret: %d",
                  TD_VID(pMeta->pVnode), tuid, key, type, ret);
        indexTermDestroy(term);
        code = ret;
        goto _exception;
      }
    } else {
      code = terrno;
      goto _exception;
    }
  }
  code = indexJsonPut(pMeta->pTagIvtIdx, terms, tuid);
  indexMultiTermDestroy(terms);
  taosArrayDestroy(pTagVals);
  return code;
_exception:
  indexMultiTermDestroy(terms);
  taosArrayDestroy(pTagVals);
#endif
  return code;
}

static int32_t metaDropTables(SMeta *pMeta, SArray *tbUids) {
  int32_t code = 0;
  if (taosArrayGetSize(tbUids) == 0) return TSDB_CODE_SUCCESS;

  int64_t    nCtbDropped = 0;
  SSHashObj *suidHash = tSimpleHashInit(16, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT));
  if (suidHash == NULL) {
    return terrno;
  }

  metaWLock(pMeta);
  for (int i = 0; i < taosArrayGetSize(tbUids); ++i) {
    tb_uid_t uid = *(tb_uid_t *)taosArrayGet(tbUids, i);
    tb_uid_t suid = 0;
    bool     tsExcluded = false;
    int      type;
    code = metaDropTableByUid(pMeta, uid, &type, &suid, &tsExcluded);
    if (code) {
      metaULock(pMeta);
      tSimpleHashCleanup(suidHash);
      return code;
    }
    if (!tsExcluded && type == TSDB_CHILD_TABLE && suid != 0 && suidHash) {
      int64_t *pVal = tSimpleHashGet(suidHash, &suid, sizeof(tb_uid_t));
      if (pVal) {
        nCtbDropped = *pVal + 1;
      } else {
        nCtbDropped = 1;
      }
      code = tSimpleHashPut(suidHash, &suid, sizeof(tb_uid_t), &nCtbDropped, sizeof(int64_t));
      if (code) {
        metaULock(pMeta);
        tSimpleHashCleanup(suidHash);
        return code;
      }
    }
    /*
    if (!TSDB_CACHE_NO(pMeta->pVnode->config)) {
      tsdbCacheDropTable(pMeta->pVnode->pTsdb, uid, suid, NULL);
    }
    */
    metaDebug("batch drop table:%" PRId64, uid);
  }
  metaULock(pMeta);

  // update timeseries
  void   *pCtbDropped = NULL;
  int32_t iter = 0;
  while ((pCtbDropped = tSimpleHashIterate(suidHash, pCtbDropped, &iter))) {
    tb_uid_t    *pSuid = tSimpleHashGetKey(pCtbDropped, NULL);
    int32_t      nCols = 0;
    int8_t       flags = 0;
    SVnodeStats *pStats = &pMeta->pVnode->config.vndStats;
    if (metaGetStbStats(pMeta->pVnode, *pSuid, NULL, &nCols, &flags) == 0) {
      if (!TABLE_IS_VIRTUAL(flags)) {
        pStats->numOfTimeSeries -= *(int64_t *)pCtbDropped * (nCols - 1);
      }
    }
  }
  tSimpleHashCleanup(suidHash);

  pMeta->changed = true;
  return 0;
}

static int32_t metaFilterTableByHash(SMeta *pMeta, SArray *uidList) {
  int32_t code = 0;
  // 1, tranverse table's
  // 2, validate table name using vnodeValidateTableHash
  // 3, push invalidated table's uid into uidList

  TBC *pCur;
  code = tdbTbcOpen(pMeta->pTbDb, &pCur, NULL);
  if (code < 0) {
    return code;
  }

  code = tdbTbcMoveToFirst(pCur);
  if (code) {
    tdbTbcClose(pCur);
    return code;
  }

  void *pData = NULL, *pKey = NULL;
  int   nData = 0, nKey = 0;

  while (tdbTbcIsValid(pCur)) {
    int32_t ret = tdbTbcNext(pCur, &pKey, &nKey, &pData, &nData);
    if (ret < 0) {
      code = ret;
      goto end;
    }

    SMetaEntry me = {0};
    SDecoder   dc = {0};
    tDecoderInit(&dc, pData, nData);
    code = metaDecodeEntry(&dc, &me);
    if (code < 0) {
      tDecoderClear(&dc);
      goto end;
    }

    if (me.type != TSDB_SUPER_TABLE) {
      char tbFName[TSDB_TABLE_FNAME_LEN + 1];
      snprintf(tbFName, sizeof(tbFName), "%s.%s", pMeta->pVnode->config.dbname, me.name);
      tbFName[TSDB_TABLE_FNAME_LEN] = '\0';
      if (pMeta->pVnode->mounted) tTrimMountPrefix(tbFName);
      ret = vnodeValidateTableHash(pMeta->pVnode, tbFName);
      if (ret < 0 && terrno == TSDB_CODE_VND_HASH_MISMATCH) {
        if (taosArrayPush(uidList, &me.uid) == NULL) {
          code = terrno;
          break;
        }
      }
    }
    tDecoderClear(&dc);
  }
end:
  tdbFree(pData);
  tdbFree(pKey);
  tdbTbcClose(pCur);

  return code;
}

int32_t metaTrimTables(SMeta *pMeta, int64_t version) {
  int32_t code = 0;

  SArray *tbUids = taosArrayInit(8, sizeof(int64_t));
  if (tbUids == NULL) {
    return terrno;
  }

  code = metaFilterTableByHash(pMeta, tbUids);
  if (code != 0) {
    goto end;
  }
  if (TARRAY_SIZE(tbUids) == 0) {
    goto end;
  }

  metaInfo("vgId:%d, trim %ld tables", TD_VID(pMeta->pVnode), taosArrayGetSize(tbUids));
  code = metaDropTables(pMeta, tbUids);
  if (code) goto end;

end:
  taosArrayDestroy(tbUids);

  return code;
}

int metaTtlFindExpired(SMeta *pMeta, int64_t timePointMs, SArray *tbUids, int32_t ttlDropMaxCount) {
  metaRLock(pMeta);

  int ret = ttlMgrFindExpired(pMeta->pTtlMgr, timePointMs, tbUids, ttlDropMaxCount);

  metaULock(pMeta);

  if (ret != 0) {
    metaError("ttl failed to find expired table, ret:%d", ret);
  }

  return ret;
}

static int metaBuildBtimeIdxKey(SBtimeIdxKey *btimeKey, const SMetaEntry *pME) {
  int64_t btime;
  if (pME->type == TSDB_CHILD_TABLE) {
    btime = pME->ctbEntry.btime;
  } else if (pME->type == TSDB_NORMAL_TABLE) {
    btime = pME->ntbEntry.btime;
  } else {
    return TSDB_CODE_FAILED;
  }

  btimeKey->btime = btime;
  btimeKey->uid = pME->uid;
  return 0;
}

static int metaBuildNColIdxKey(SNcolIdxKey *ncolKey, const SMetaEntry *pME) {
  if (pME->type == TSDB_NORMAL_TABLE) {
    ncolKey->ncol = pME->ntbEntry.schemaRow.nCols;
    ncolKey->uid = pME->uid;
  } else {
    return TSDB_CODE_FAILED;
  }
  return 0;
}

static void metaDeleteTtl(SMeta *pMeta, const SMetaEntry *pME) {
  if (pME->type != TSDB_CHILD_TABLE && pME->type != TSDB_NORMAL_TABLE) return;

  STtlDelTtlCtx ctx = {.uid = pME->uid, .pTxn = pMeta->txn};
  if (pME->type == TSDB_CHILD_TABLE) {
    ctx.ttlDays = pME->ctbEntry.ttlDays;
  } else {
    ctx.ttlDays = pME->ntbEntry.ttlDays;
  }

  int32_t ret = ttlMgrDeleteTtl(pMeta->pTtlMgr, &ctx);
  if (ret < 0) {
    metaError("vgId:%d, failed to delete ttl for table:%s uid:%" PRId64 " since %s", TD_VID(pMeta->pVnode), pME->name,
              pME->uid, tstrerror(ret));
  }
  return;
}

static int metaDropTableByUid(SMeta *pMeta, tb_uid_t uid, int *type, tb_uid_t *pSuid, bool *pTsExcluded) {
  void      *pData = NULL;
  int        nData = 0;
  int        rc = 0;
  SMetaEntry e = {0};
  SDecoder   dc = {0};
  int32_t    ret = 0;

  rc = tdbTbGet(pMeta->pUidIdx, &uid, sizeof(uid), &pData, &nData);
  if (rc < 0) {
    return rc;
  }
  int64_t version = ((SUidIdxVal *)pData)[0].version;

  rc = tdbTbGet(pMeta->pTbDb, &(STbDbKey){.version = version, .uid = uid}, sizeof(STbDbKey), &pData, &nData);
  if (rc < 0) {
    tdbFree(pData);
    return rc;
  }

  tDecoderInit(&dc, pData, nData);
  rc = metaDecodeEntry(&dc, &e);
  if (rc < 0) {
    tDecoderClear(&dc);
    return rc;
  }

  if (type) *type = e.type;

  if (e.type == TSDB_CHILD_TABLE) {
    if (pSuid) *pSuid = e.ctbEntry.suid;
    void *tData = NULL;
    int   tLen = 0;

    if (tdbTbGet(pMeta->pUidIdx, &e.ctbEntry.suid, sizeof(tb_uid_t), &tData, &tLen) == 0) {
      STbDbKey tbDbKey = {.uid = e.ctbEntry.suid, .version = ((SUidIdxVal *)tData)[0].version};
      if (tdbTbGet(pMeta->pTbDb, &tbDbKey, sizeof(tbDbKey), &tData, &tLen) == 0) {
        SDecoder   tdc = {0};
        SMetaEntry stbEntry = {0};

        tDecoderInit(&tdc, tData, tLen);
        ret = metaDecodeEntry(&tdc, &stbEntry);
        if (ret < 0) {
          tDecoderClear(&tdc);
          metaError("vgId:%d, failed to decode child table:%s uid:%" PRId64 " since %s", TD_VID(pMeta->pVnode), e.name,
                    e.ctbEntry.suid, tstrerror(ret));
          return ret;
        }

        if (pTsExcluded) *pTsExcluded = vnodeIsTimeSeriesExcluded(pMeta->pVnode);
        
        ret = metaStableTagFilterCacheUpdateUid(
          pMeta, &e, &stbEntry, STABLE_TAG_FILTER_CACHE_DROP_TABLE);
        if (ret < 0) {
          metaError("vgId:%d, failed to update stable tag filter cache:%s "
            "uid:%" PRId64 " since %s", TD_VID(pMeta->pVnode), e.name,
            e.ctbEntry.suid, tstrerror(ret));
        }

        SSchema        *pTagColumn = NULL;
        SSchemaWrapper *pTagSchema = &stbEntry.stbEntry.schemaTag;
        if (pTagSchema->nCols == 1 && pTagSchema->pSchema[0].type == TSDB_DATA_TYPE_JSON) {
          pTagColumn = &stbEntry.stbEntry.schemaTag.pSchema[0];
          ret = metaDelJsonVarFromIdx(pMeta, &e);
          if (ret < 0) {
            metaError("vgId:%d, failed to delete json var from idx:%s uid:%" PRId64 " since %s", TD_VID(pMeta->pVnode),
                      e.name, e.uid, tstrerror(ret));
          }
        } else {
          for (int i = 0; i < pTagSchema->nCols; i++) {
            pTagColumn = &stbEntry.stbEntry.schemaTag.pSchema[i];
            if (!IS_IDX_ON(pTagColumn)) continue;
            if (IS_INVALID_TYPE(pTagColumn->type)) continue;  // never indexed, see metaCreateTagIdxKey
            STagIdxKey *pTagIdxKey = NULL;
            int32_t     nTagIdxKey;

            const void *pTagData = NULL;
            int32_t     nTagData = 0;

            STagVal tagVal = {.cid = pTagColumn->colId};
            if (tTagGet((const STag *)e.ctbEntry.pTags, &tagVal)) {
              if (IS_VAR_DATA_TYPE(pTagColumn->type)) {
                pTagData = tagVal.pData;
                nTagData = (int32_t)tagVal.nData;
              } else {
                pTagData = &(tagVal.i64);
                nTagData = tDataTypes[pTagColumn->type].bytes;
              }
            } else {
              if (!IS_VAR_DATA_TYPE(pTagColumn->type)) {
                nTagData = tDataTypes[pTagColumn->type].bytes;
              }
            }

            if (metaCreateTagIdxKey(e.ctbEntry.suid, pTagColumn->colId, pTagData, nTagData, pTagColumn->type, uid,
                                    &pTagIdxKey, &nTagIdxKey) == 0) {
              ret = tdbTbDelete(pMeta->pTagIdx, pTagIdxKey, nTagIdxKey, pMeta->txn);
              if (ret < 0) {
                metaError("vgId:%d, failed to delete tag idx key:%s uid:%" PRId64 " since %s", TD_VID(pMeta->pVnode),
                          e.name, e.uid, tstrerror(ret));
              }
            }
            metaDestroyTagIdxKey(pTagIdxKey);
            pTagIdxKey = NULL;
          }
        }
        tDecoderClear(&tdc);
      }
      tdbFree(tData);
    }
  }

  ret = tdbTbDelete(pMeta->pTbDb, &(STbDbKey){.version = version, .uid = uid}, sizeof(STbDbKey), pMeta->txn);
  if (ret < 0) {
    metaError("vgId:%d, failed to delete table:%s uid:%" PRId64 " since %s", TD_VID(pMeta->pVnode), e.name, e.uid,
              tstrerror(ret));
  }
  ret = tdbTbDelete(pMeta->pNameIdx, e.name, strlen(e.name) + 1, pMeta->txn);
  if (ret < 0) {
    metaError("vgId:%d, failed to delete name idx:%s uid:%" PRId64 " since %s", TD_VID(pMeta->pVnode), e.name, e.uid,
              tstrerror(ret));
  }
  atomic_add_fetch_64(&pMeta->tableEntryGen, 1);
  ret = tdbTbDelete(pMeta->pUidIdx, &uid, sizeof(uid), pMeta->txn);
  if (ret < 0) {
    metaError("vgId:%d, failed to delete uid idx:%s uid:%" PRId64 " since %s", TD_VID(pMeta->pVnode), e.name, e.uid,
              tstrerror(ret));
  }

  if (e.type == TSDB_CHILD_TABLE || e.type == TSDB_NORMAL_TABLE) metaDeleteBtimeIdx(pMeta, &e);
  if (e.type == TSDB_NORMAL_TABLE) metaDeleteNcolIdx(pMeta, &e);

  if (e.type != TSDB_SUPER_TABLE) metaDeleteTtl(pMeta, &e);

  if (e.type == TSDB_CHILD_TABLE) {
    ret =
        tdbTbDelete(pMeta->pCtbIdx, &(SCtbIdxKey){.suid = e.ctbEntry.suid, .uid = uid}, sizeof(SCtbIdxKey), pMeta->txn);
    if (ret < 0) {
      metaError("vgId:%d, failed to delete ctb idx:%s uid:%" PRId64 " since %s", TD_VID(pMeta->pVnode), e.name, e.uid,
                tstrerror(ret));
    }

    --pMeta->pVnode->config.vndStats.numOfCTables;
    metaUpdateStbStats(pMeta, e.ctbEntry.suid, -1, 0, -1);
    ret = metaUidCacheClear(pMeta, e.ctbEntry.suid);
    if (ret < 0) {
      metaError("vgId:%d, failed to clear uid cache:%s uid:%" PRId64 " since %s", TD_VID(pMeta->pVnode), e.name,
                e.ctbEntry.suid, tstrerror(ret));
    }
    ret = metaTbGroupCacheClear(pMeta, e.ctbEntry.suid);
    if (ret < 0) {
      metaError("vgId:%d, failed to clear group cache:%s uid:%" PRId64 " since %s", TD_VID(pMeta->pVnode), e.name,
                e.ctbEntry.suid, tstrerror(ret));
    }
    /*
    if (!TSDB_CACHE_NO(pMeta->pVnode->config)) {
      tsdbCacheDropTable(pMeta->pVnode->pTsdb, e.uid, e.ctbEntry.suid, NULL);
    }
    */
  } else if (e.type == TSDB_NORMAL_TABLE) {
    // drop schema.db (todo)

    --pMeta->pVnode->config.vndStats.numOfNTables;
    pMeta->pVnode->config.vndStats.numOfNTimeSeries -= e.ntbEntry.schemaRow.nCols - 1;

    /*
    if (!TSDB_CACHE_NO(pMeta->pVnode->config)) {
      tsdbCacheDropTable(pMeta->pVnode->pTsdb, e.uid, -1, &e.ntbEntry.schemaRow);
    }
    */
  } else if (e.type == TSDB_SUPER_TABLE) {
    ret = tdbTbDelete(pMeta->pSuidIdx, &e.uid, sizeof(tb_uid_t), pMeta->txn);
    if (ret < 0) {
      metaError("vgId:%d, failed to delete suid idx:%s uid:%" PRId64 " since %s", TD_VID(pMeta->pVnode), e.name, e.uid,
                tstrerror(ret));
    }
    // drop schema.db (todo)

    ret = metaStatsCacheDrop(pMeta, uid);
    if (ret < 0) {
      metaError("vgId:%d, failed to drop stats cache:%s uid:%" PRId64 " since %s", TD_VID(pMeta->pVnode), e.name, e.uid,
                tstrerror(ret));
    }
    ret = metaUidCacheClear(pMeta, uid);
    if (ret < 0) {
      metaError("vgId:%d, failed to clear uid cache:%s uid:%" PRId64 " since %s", TD_VID(pMeta->pVnode), e.name, e.uid,
                tstrerror(ret));
    }
    ret = metaStableTagFilterCacheDropSTable(pMeta, uid);
    if (ret < 0) {
      metaError("vgId:%d, failed to clear stable tag filter cache:%s uid:%" PRId64 " since %s", TD_VID(pMeta->pVnode), e.name,
                e.uid, tstrerror(ret));
    }
    ret = metaTbGroupCacheClear(pMeta, uid);
    if (ret < 0) {
      metaError("vgId:%d, failed to clear group cache:%s uid:%" PRId64 " since %s", TD_VID(pMeta->pVnode), e.name,
                e.uid, tstrerror(ret));
    }
    --pMeta->pVnode->config.vndStats.numOfSTables;
  }

  ret = metaCacheDrop(pMeta, uid);
  if (ret < 0) {
    metaError("vgId:%d, failed to drop cache:%s uid:%" PRId64 " since %s", TD_VID(pMeta->pVnode), e.name, e.uid,
              tstrerror(ret));
  }

  tDecoderClear(&dc);
  tdbFree(pData);

  return 0;
}

static int metaDeleteBtimeIdx(SMeta *pMeta, const SMetaEntry *pME) {
  SBtimeIdxKey btimeKey = {0};
  if (metaBuildBtimeIdxKey(&btimeKey, pME) < 0) {
    return 0;
  }
  return tdbTbDelete(pMeta->pBtimeIdx, &btimeKey, sizeof(btimeKey), pMeta->txn);
}

int metaDeleteNcolIdx(SMeta *pMeta, const SMetaEntry *pME) {
  SNcolIdxKey ncolKey = {0};
  if (metaBuildNColIdxKey(&ncolKey, pME) < 0) {
    return 0;
  }
  return tdbTbDelete(pMeta->pNcolIdx, &ncolKey, sizeof(ncolKey), pMeta->txn);
}

// TSDB_ALTER_TABLE_ADD_TAG / DROP_TAG are shared by two features that are distinguished by table
// type rather than by action code: virtual child tables (own/extension tags, handled by
// metaAdd/DropVChildOwnTag) and normal/virtual normal tables (owned tags, handled by
// metaAdd/DropTableTag, which also covers TSDB_ALTER_TABLE_ADD_TAG_WITH_TAG_REF). Fetch the table
// type up front and route accordingly; each handler re-validates the type it supports.
static int32_t metaAlterTableTagDispatch(SMeta *pMeta, int64_t version, SVAlterTbReq *pReq,
                                         STableMetaRsp *pMetaRsp) {
  SMetaEntry *pEntry = NULL;
  metaRLock(pMeta);
  int32_t code = metaFetchEntryByName(pMeta, pReq->tbName, &pEntry);
  metaULock(pMeta);
  if (code) {
    metaError("vgId:%d, %s failed since table %s not found, version:%" PRId64, TD_VID(pMeta->pVnode), __func__,
              pReq->tbName, version);
    return code;
  }
  int8_t type = pEntry->type;
  metaFetchEntryFree(&pEntry);

  bool isDrop = (pReq->action == TSDB_ALTER_TABLE_DROP_TAG);
  if (type == TSDB_VIRTUAL_CHILD_TABLE && pReq->action != TSDB_ALTER_TABLE_ADD_TAG_WITH_TAG_REF) {
    return isDrop ? metaDropVChildOwnTag(pMeta, version, pReq, pMetaRsp)
                  : metaAddVChildOwnTag(pMeta, version, pReq, pMetaRsp);
  }
  return isDrop ? metaDropTableTag(pMeta, version, pReq, pMetaRsp)
                : metaAddTableTag(pMeta, version, pReq, pMetaRsp);
}

int32_t metaCheckReferenceVersion(SMeta *pMeta, const SVAlterTbReq *pReq);
int32_t metaAlterTableReference(SMeta *pMeta, int64_t version, SVAlterTbReq *pReq, STableMetaRsp *pRsp);

int metaAlterTable(SMeta *pMeta, int64_t version, SVAlterTbReq *pReq, STableMetaRsp *pMetaRsp) {
  TAOS_CHECK_RETURN(metaCheckReferenceVersion(pMeta, pReq));
  pMeta->changed = true;
  switch (pReq->action) {
    case TSDB_ALTER_TABLE_ADD_COLUMN:
    case TSDB_ALTER_TABLE_ADD_COLUMN_WITH_COMPRESS_OPTION:
    case TSDB_ALTER_TABLE_ADD_COLUMN_WITH_COLUMN_REF:
      return metaAddTableColumn(pMeta, version, pReq, pMetaRsp);
    case TSDB_ALTER_TABLE_ADD_TAG:
    case TSDB_ALTER_TABLE_ADD_TAG_WITH_TAG_REF:
    case TSDB_ALTER_TABLE_DROP_TAG:
      // super tables handle tag add/drop via the stable alter path (mnode ->
      // metaUpdateSuperTableTagSchema cascade) and never reach here
      return metaAlterTableTagDispatch(pMeta, version, pReq, pMetaRsp);
    case TSDB_ALTER_TABLE_DROP_COLUMN:
      return metaDropTableColumn(pMeta, version, pReq, pMetaRsp);
    case TSDB_ALTER_TABLE_UPDATE_COLUMN_BYTES:
      return metaAlterTableColumnBytes(pMeta, version, pReq, pMetaRsp);
    case TSDB_ALTER_TABLE_UPDATE_COLUMN_NAME:
      return metaAlterTableColumnName(pMeta, version, pReq, pMetaRsp);
    case TSDB_ALTER_TABLE_UPDATE_TAG_NAME:
      return metaAlterTableTagName(pMeta, version, pReq, pMetaRsp);
    case TSDB_ALTER_TABLE_UPDATE_MULTI_TABLE_TAG_VAL:
      return metaUpdateTableMultiTableTagValue(pMeta, version, pReq, pMetaRsp);
    case TSDB_ALTER_TABLE_UPDATE_CHILD_TABLE_TAG_VAL:
      return metaUpdateTableChildTableTagValue(pMeta, version, pReq, pMetaRsp);
    case TSDB_ALTER_TABLE_UPDATE_OPTIONS:
      return metaUpdateTableOptions2(pMeta, version, pReq);
    case TSDB_ALTER_TABLE_UPDATE_COLUMN_COMPRESS:
      return metaUpdateTableColCompress2(pMeta, version, pReq);
    case TSDB_ALTER_TABLE_ALTER_COLUMN_REF:
      return metaAlterTableColumnRef(pMeta, version, pReq, pMetaRsp);
    case TSDB_ALTER_TABLE_REMOVE_COLUMN_REF:
      return metaRemoveTableColumnRef(pMeta, version, pReq, pMetaRsp);
    case TSDB_ALTER_TABLE_ALTER_TAG_REF:
      return metaAlterTagRef(pMeta, version, pReq, pMetaRsp);
    case TSDB_ALTER_TABLE_ADD_REFERENCE:
    case TSDB_ALTER_TABLE_MODIFY_REFERENCE:
    case TSDB_ALTER_TABLE_REMOVE_REFERENCE:
      return metaAlterTableReference(pMeta, version, pReq, pMetaRsp);
    case TSDB_ALTER_TABLE_ADD_SERIES:
      return metaAddTableSeries(pMeta, version, pReq, pMetaRsp);
    case TSDB_ALTER_TABLE_REMOVE_SERIES:
      return metaRemoveTableSeries(pMeta, version, pReq, pMetaRsp);
    default:
      return terrno = TSDB_CODE_VND_INVALID_TABLE_ACTION;
      break;
  }
}

static int metaUpdateChangeTime(SMeta *pMeta, tb_uid_t uid, int64_t changeTimeMs) {
  if (!tsTtlChangeOnWrite) return 0;

  if (changeTimeMs <= 0) {
    metaWarn("Skip to change ttl deletion time on write, uid: %" PRId64, uid);
    return TSDB_CODE_VERSION_NOT_COMPATIBLE;
  }

  STtlUpdCtimeCtx ctx = {.uid = uid, .changeTimeMs = changeTimeMs, .pTxn = pMeta->txn};

  return ttlMgrUpdateChangeTime(pMeta->pTtlMgr, &ctx);
}

int metaUpdateChangeTimeWithLock(SMeta *pMeta, tb_uid_t uid, int64_t changeTimeMs) {
  if (!tsTtlChangeOnWrite) return 0;

  metaWLock(pMeta);
  int ret = metaUpdateChangeTime(pMeta, uid, changeTimeMs);
  metaULock(pMeta);
  return ret;
}

int metaCreateTagIdxKey(tb_uid_t suid, int32_t cid, const void *pTagData, int32_t nTagData, int8_t type, tb_uid_t uid,
                        STagIdxKey **ppTagIdxKey, int32_t *nTagIdxKey) {
  if (IS_INVALID_TYPE(type) || nTagData < 0) {
    return TSDB_CODE_INVALID_MSG;
  }
  if (IS_VAR_DATA_TYPE(type)) {
    *nTagIdxKey = sizeof(STagIdxKey) + nTagData + VARSTR_HEADER_SIZE + sizeof(tb_uid_t);
  } else {
    *nTagIdxKey = sizeof(STagIdxKey) + nTagData + sizeof(tb_uid_t);
  }

  *ppTagIdxKey = (STagIdxKey *)taosMemoryMalloc(*nTagIdxKey);
  if (*ppTagIdxKey == NULL) {
    return terrno;
  }

  taosSetInt64Aligned(&((*ppTagIdxKey)->suid), suid);
  (*ppTagIdxKey)->cid = cid;
  (*ppTagIdxKey)->isNull = (pTagData == NULL) ? 1 : 0;
  (*ppTagIdxKey)->type = type;

  // refactor
  if (IS_VAR_DATA_TYPE(type)) {
    memcpy((*ppTagIdxKey)->data, (uint16_t *)&nTagData, VARSTR_HEADER_SIZE);
    if (pTagData != NULL) memcpy((*ppTagIdxKey)->data + VARSTR_HEADER_SIZE, pTagData, nTagData);
    taosSetInt64Aligned((tb_uid_t *)((*ppTagIdxKey)->data + VARSTR_HEADER_SIZE + nTagData), uid);
  } else {
    if (pTagData != NULL) memcpy((*ppTagIdxKey)->data, pTagData, nTagData);
    taosSetInt64Aligned((tb_uid_t *)((*ppTagIdxKey)->data + nTagData), uid);
  }

  return 0;
}

void metaDestroyTagIdxKey(STagIdxKey *pTagIdxKey) {
  if (pTagIdxKey) taosMemoryFree(pTagIdxKey);
}

static void colCompressDebug(SHashObj *pColCmprObj) {
  void *p = taosHashIterate(pColCmprObj, NULL);
  while (p) {
    uint32_t cmprAlg = *(uint32_t *)p;
    col_id_t colId = *(col_id_t *)taosHashGetKey(p, NULL);
    p = taosHashIterate(pColCmprObj, p);

    uint8_t l1, l2, lvl;
    tcompressDebug(cmprAlg, &l1, &l2, &lvl);

    const char *l1str = columnEncodeStr(l1);
    const char *l2str = columnCompressStr(l2);
    const char *lvlstr = columnLevelStr(lvl);
    metaDebug("colId: %d, encode:%s, compress:%s,level:%s", colId, l1str, l2str, lvlstr);
  }
  return;
}

int32_t metaGetColCmpr(SMeta *pMeta, tb_uid_t uid, SHashObj **ppColCmprObj) {
  int rc = 0;

  SHashObj *pColCmprObj = taosHashInit(32, taosGetDefaultHashFunction(TSDB_DATA_TYPE_SMALLINT), false, HASH_NO_LOCK);
  if (pColCmprObj == NULL) {
    pColCmprObj = NULL;
    return TSDB_CODE_OUT_OF_MEMORY;
  }

  void      *pData = NULL;
  int        nData = 0;
  SMetaEntry e = {0};
  SDecoder   dc = {0};

  *ppColCmprObj = NULL;

  metaRLock(pMeta);
  rc = tdbTbGet(pMeta->pUidIdx, &uid, sizeof(uid), &pData, &nData);
  if (rc < 0) {
    taosHashCleanup(pColCmprObj);
    metaULock(pMeta);
    return TSDB_CODE_FAILED;
  }
  int64_t version = ((SUidIdxVal *)pData)[0].version;
  rc = tdbTbGet(pMeta->pTbDb, &(STbDbKey){.version = version, .uid = uid}, sizeof(STbDbKey), &pData, &nData);
  if (rc < 0) {
    metaULock(pMeta);
    taosHashCleanup(pColCmprObj);
    metaError("failed to get table entry");
    return rc;
  }

  tDecoderInit(&dc, pData, nData);
  rc = metaDecodeEntry(&dc, &e);
  if (rc < 0) {
    tDecoderClear(&dc);
    tdbFree(pData);
    metaULock(pMeta);
    taosHashCleanup(pColCmprObj);
    return rc;
  }
  if (withColCompress(e.type)) {
    SColCmprWrapper *p = &e.colCmpr;
    for (int32_t i = 0; i < p->nCols; i++) {
      SColCmpr *pCmpr = &p->pColCmpr[i];
      rc = taosHashPut(pColCmprObj, &pCmpr->id, sizeof(pCmpr->id), &pCmpr->alg, sizeof(pCmpr->alg));
      if (rc < 0) {
        tDecoderClear(&dc);
        tdbFree(pData);
        metaULock(pMeta);
        taosHashCleanup(pColCmprObj);
        return rc;
      }
    }
  } else {
    tDecoderClear(&dc);
    tdbFree(pData);
    metaULock(pMeta);
    taosHashCleanup(pColCmprObj);
    return 0;
  }
  tDecoderClear(&dc);
  tdbFree(pData);
  metaULock(pMeta);

  *ppColCmprObj = pColCmprObj;
  colCompressDebug(pColCmprObj);

  return 0;
}
// refactor later
void *metaGetIdx(SMeta *pMeta) { return pMeta->pTagIdx; }
void *metaGetIvtIdx(SMeta *pMeta) { return pMeta->pTagIvtIdx; }

// Search the JSON tag index under the meta read lock: "compact ... meta_only" closes and reopens it (metaCloseStorage())
// under the write lock. The search stays inside the index library and does not take the meta lock again.
int32_t metaJsonIndexSearch(void *pVnode, SIndexJsonMultiTermQuery *pQuery, SArray *pUids) {
  SMeta  *pMeta = ((SVnode *)pVnode)->pMeta;
  int32_t code = TSDB_CODE_INVALID_PARA;  // no index: the caller falls back to a scan
  metaRLock(pMeta);
  if (pMeta->pTagIvtIdx != NULL) {
    code = indexJsonSearch(pMeta->pTagIvtIdx, pQuery, pUids);
  }
  metaULock(pMeta);
  return code;
}
