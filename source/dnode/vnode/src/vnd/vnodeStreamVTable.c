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

// vnodeStreamVTable.c
//
// Virtual-table (vtable) reference-chain resolution helpers for the stream
// trigger reader path. Extracted from vnodeStream.c to keep that file at a
// manageable size. Functions here cover:
//   - per-uid VTableInfo packing from resolved chain results
//   - throttled vtable-cache recheck hook (WAL meta entry points)
//   - single-hop TDMT_VND_VTABLE_REF_RESOLVE server handler
//   - multi-hop driver that fans out RPCs and walks the ref chain
//   - vchild tag-chain resolver used by executor tag-ref scans

#include <stdbool.h>
#include <stdint.h>
#include <taos.h>
#include <tdef.h>
#include "executor.h"
#include "nodes.h"
#include "osMemPool.h"
#include "osMemory.h"
#include "osSemaphore.h"
#include "query.h"
#include "scalar.h"
#include "stream.h"
#include "streamReader.h"
#include "taosdef.h"
#include "taoserror.h"
#include "tarray.h"
#include "tcommon.h"
#include "tdatablock.h"
#include "tdb.h"
#include "tencode.h"
#include "tglobal.h"
#include "thash.h"
#include "tlist.h"
#include "tlockfree.h"
#include "tmsg.h"
#include "tsimplehash.h"
#include "ttime.h"
#include "ttypes.h"
#include "tutil.h"
#include "vnd.h"
#include "vnode.h"
#include "vnodeInt.h"
#include "meta.h"
#include "vnodeStreamVTable.h"

#include "functionMgt.h"

// ---------------------------------------------------------------------------
// Block A: per-uid VTableInfo helpers + cache commit
// ---------------------------------------------------------------------------

// Extract tag-typed column ids from the reader's partition-cols node list.
// On success returns a fresh SArray<col_id_t> (may be empty); caller frees it.
int32_t streamCollectTagCidsFromPartitionCols(SNodeList *partitionCols, SArray **ppTagCids) {
  *ppTagCids = NULL;
  SArray *tagCids = taosArrayInit(0, sizeof(col_id_t));
  if (tagCids == NULL) return terrno;
  SNode *pNode = NULL;
  FOREACH(pNode, partitionCols) {
    if (pNode == NULL || nodeType(pNode) != QUERY_NODE_COLUMN) continue;
    SColumnNode *c = (SColumnNode *)pNode;
    if (c->colType != COLUMN_TYPE_TAG) continue;
    col_id_t cid = c->colId;
    if (taosArrayPush(tagCids, &cid) == NULL) { taosArrayDestroy(tagCids); return terrno; }
  }
  *ppTagCids = tagCids;
  return 0;
}

// Whether any column or tag of the given virtual tables maps a source table.
// A virtual table that maps nothing has no source table to read and therefore
// nothing to be configured by the set table request of a vtable stream reader.
bool streamVTableInfoHasColumnRef(const SStreamMsgVTableInfo *pVTableInfo) {
  if (pVTableInfo == NULL || pVTableInfo->infos == NULL) {
    return false;
  }

  int32_t nInfos = taosArrayGetSize(pVTableInfo->infos);
  for (int32_t i = 0; i < nInfos; ++i) {
    const VTableInfo *pInfo = taosArrayGet(pVTableInfo->infos, i);
    if (pInfo == NULL) {
      continue;
    }
    for (int32_t j = 0; j < pInfo->cols.nCols; ++j) {
      if (pInfo->cols.pColRef[j].hasRef) {
        return true;
      }
    }
    for (int32_t j = 0; j < pInfo->cols.nTagRefs; ++j) {
      if (pInfo->cols.pTagRef[j].hasRef) {
        return true;
      }
    }
  }
  return false;
}

static int32_t streamVTableColRefCount(const SMetaEntry *pEntry, bool includeOwn) {
  return pEntry->colRef.nCols + (includeOwn && pEntry->type == TSDB_VIRTUAL_CHILD_TABLE ? pEntry->own.nOwnCols : 0);
}

static SColRef *streamVTableColRefAt(const SMetaEntry *pEntry, int32_t index) {
  return index < pEntry->colRef.nCols ? &pEntry->colRef.pColRef[index]
                                      : &pEntry->own.pOwnColRefs[index - pEntry->colRef.nCols];
}

static const SColRef *streamFindColRefByCid(const SMetaEntry *pEntry, col_id_t cid) {
  for (int32_t i = 0; i < streamVTableColRefCount(pEntry, true); ++i) {
    const SColRef *pRef = streamVTableColRefAt(pEntry, i);
    if (pRef->id == cid) {
      return pRef;
    }
  }
  return NULL;
}

int32_t streamValidateVTableColRef(const SColRef *pRef) {
  if (pRef != NULL && pRef->hasRef &&
      (pRef->filterCondLen != 0 || pRef->filterCondJson != NULL)) {
    stError("%s external column WHERE filters are not supported in streams, source:%s, table:%s.%s, column:%s, cid:%d",
            __func__, pRef->refSourceName, pRef->refDbName, pRef->refTableName, pRef->refColName, pRef->id);
    return TSDB_CODE_OPS_NOT_SUPPORT;
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t streamCopyColRefTagCond(SColRef *pDst, const SColRef *pSrc) {
  if (pDst == NULL || pSrc == NULL || pSrc->tagCondLen <= 0) {
    return TSDB_CODE_SUCCESS;
  }

  if (pSrc->tagCondJson == NULL) {
    return TSDB_CODE_INVALID_MSG;
  }

  int32_t tagCondLen = (int32_t)strnlen(pSrc->tagCondJson, (size_t)pSrc->tagCondLen);
  if (tagCondLen <= 0) {
    return TSDB_CODE_INVALID_MSG;
  }

  pDst->tagCondJson = taosMemoryMalloc(tagCondLen + 1);
  if (pDst->tagCondJson == NULL) {
    return terrno;
  }
  memcpy(pDst->tagCondJson, pSrc->tagCondJson, tagCondLen);
  pDst->tagCondJson[tagCondLen] = '\0';
  pDst->tagCondLen = tagCondLen;
  return TSDB_CODE_SUCCESS;
}

static int32_t streamCopyResolvedTagCond(SColRef *pDst, const SColResolveItem *pItem) {
  if (pDst == NULL || pItem == NULL || pItem->tagCondLen <= 0) {
    return TSDB_CODE_SUCCESS;
  }
  if (pItem->tagCondJson == NULL) {
    return TSDB_CODE_INVALID_MSG;
  }

  // nodesNodeToString() reports the length including the trailing NUL and the
  // resolver keeps that length, while the direct-reference path
  // (streamCopyColRefTagCond) stores the NUL-free strnlen() length. Follow the
  // same contract here: the external registry rejects a NUL inside the stored
  // range (stStreamExtCanonicalizeJson), so a multi-layer virtual table with an
  // Influx SERIES tag condition would otherwise fail stream initialization.
  int32_t tagCondLen = (int32_t)strnlen(pItem->tagCondJson, (size_t)pItem->tagCondLen);
  if (tagCondLen <= 0) {
    return TSDB_CODE_INVALID_MSG;
  }
  pDst->tagCondJson = taosMemoryMalloc((size_t)tagCondLen + 1);
  if (pDst->tagCondJson == NULL) {
    return terrno;
  }
  memcpy(pDst->tagCondJson, pItem->tagCondJson, tagCondLen);
  pDst->tagCondJson[tagCondLen] = '\0';
  pDst->tagCondLen = tagCondLen;
  return TSDB_CODE_SUCCESS;
}

static int32_t streamFillResolvedColRef(SVnode *pVnode, SStreamTriggerReaderInfo *sStreamReaderInfo, int64_t uid,
                                        SColRef *pDst, const SColResolveItem *pItem, const SColRef *pSourceRef) {
  int32_t code = TSDB_CODE_SUCCESS;

  pDst->hasRef = pItem->hasRef;
  if (pItem->hasRef) {
    pDst->refType = pItem->refType;
    tstrncpy(pDst->refSourceName, pItem->refSourceName, TSDB_EXT_SOURCE_NAME_LEN);
    tstrncpy(pDst->refSchemaName, pItem->refSchemaName, TSDB_EXT_SOURCE_SCHEMA_LEN);
    tstrncpy(pDst->refDbName, pItem->refDbName, TSDB_DB_NAME_LEN);
    tstrncpy(pDst->refTableName, pItem->refTableName, TSDB_TABLE_NAME_LEN);
    tstrncpy(pDst->refColName, pItem->refColName, TSDB_COL_NAME_LEN);
  }

  code = streamCopyColRefTagCond(pDst, pSourceRef);
  if (code == TSDB_CODE_SUCCESS && pDst->tagCondLen == 0) {
    code = streamCopyResolvedTagCond(pDst, pItem);
  }
  if (code == TSDB_CODE_SUCCESS && pDst->tagCondLen > 0) {
    stDebug("vgId:%d %s uid=%" PRId64 " cid=%d copied vtable series tag condition, tagLen:%d",
            TD_VID(pVnode), __func__, uid, pDst->id, pDst->tagCondLen);
  }
  return code;
}

// For a single resolved uid, fill one VTableInfo entry: copy each requested cid's
// resolved terminal SColResolveItem into pColRef[i] (hasRef + ref{Db,Table,Col}Name);
// id is the virtual cid itself. version is taken from metaReader if available.
int32_t streamFillVTableInfoFromResolved(SVnode *pVnode, SStreamTriggerReaderInfo *sStreamReaderInfo,
                                                int64_t uid, uint64_t gid, int64_t ver, SArray *cids,
                                                SVTableResolveResult *pRes, SMetaReader *metaReader,
                                                SArray *infos) {
  int32_t code = 0;
  int32_t lino = 0;
  void   *pTask = sStreamReaderInfo->pTask;

  VTableInfo *vTable = taosArrayReserve(infos, 1);
  STREAM_CHECK_NULL_GOTO(vTable, terrno);
  memset(vTable, 0, sizeof(*vTable));
  vTable->uid = uid;
  vTable->gId = gid;

  // cids==NULL means all columns visible from the trigger source. A supertable
  // exposes inherited refs only, even though the metadata entry is a child.
  // Soft-fail (leave version=0 / nCols=0) if the entry is gone.
  int32_t version  = 0;
  bool    haveMeta = false;
  code = sStreamReaderInfo->storageApi.metaReaderFn.getTableEntryByVersionUid(metaReader, ver, uid);
  if (code == 0) {
    version  = metaReader->me.colRef.version;
    haveMeta = true;
    tstrncpy(vTable->tbName, metaReader->me.name, sizeof(vTable->tbName));
  } else {
    code = 0;
  }
  if (vTable->tbName[0] == '\0') {
    code = sStreamReaderInfo->storageApi.metaReaderFn.getTableEntryByUid(metaReader, uid);
    if (code == 0) {
      version = metaReader->me.colRef.version;
      haveMeta = true;
      tstrncpy(vTable->tbName, metaReader->me.name, sizeof(vTable->tbName));
      ST_TASK_DLOG("vgId:%d %s loaded fallback metadata uid:%" PRId64 ", version:%d", TD_VID(pVnode), __func__,
                   uid, version);
    } else {
      ST_TASK_DLOG("vgId:%d %s table name lookup failed uid:%" PRId64 ", code:%d", TD_VID(pVnode), __func__, uid,
                   code);
      code = 0;
    }
  }
  ST_TASK_DLOG("vgId:%d %s put resolved vtable uid:%" PRId64 ", gid:%" PRIu64 ", tbname:%s", TD_VID(pVnode),
               __func__, uid, gid, vTable->tbName);

  int32_t nCols =
      cids
          ? (int32_t)taosArrayGetSize(cids)
          : (haveMeta ? streamVTableColRefCount(&metaReader->me, sStreamReaderInfo->tableType != TSDB_SUPER_TABLE) : 0);
  vTable->cols.version = version;
  if (nCols > 0) {
    vTable->cols.pColRef = taosMemoryCalloc(nCols, sizeof(SColRef));
    STREAM_CHECK_NULL_GOTO(vTable->cols.pColRef, terrno);
  }
  vTable->cols.nCols = nCols;
  for (int32_t i = 0; i < nCols; ++i) {
    const SColRef *source = cids ? NULL : streamVTableColRefAt(&metaReader->me, i);
    col_id_t       cid = cids ? *(col_id_t *)taosArrayGet(cids, i) : source->id;
    if (cids && haveMeta) source = streamFindColRefByCid(&metaReader->me, cid);
    SColResolveItem **pp = pRes && pRes->colMap ? tSimpleHashGet(pRes->colMap, &cid, sizeof(cid)) : NULL;
    SColResolveItem  *terminal = pp ? *pp : NULL;
    if (sStreamReaderInfo->requireLocalVtableRefs &&
        ((source && source->hasRef && (source->refType || source->refSourceName[0])) ||
         (terminal && !terminal->preserveOnly && terminal->hasRef &&
          (terminal->refType || terminal->refSourceName[0])))) {
      ST_TASK_ELOG("vgId:%d TIME_ALIGN requires a local reference for virtual table %s uid=%" PRId64 " cid=%d",
                   TD_VID(pVnode), vTable->tbName, uid, cid);
      code = TSDB_CODE_STREAM_INVALID_TRIGGER;
      goto end;
    }
    vTable->cols.pColRef[i].id = cid;
    if (terminal && !terminal->preserveOnly) {
      code = streamFillResolvedColRef(pVnode, sStreamReaderInfo, uid, &vTable->cols.pColRef[i], terminal, source);
      STREAM_CHECK_RET_GOTO(code);
    }
  }

  if (haveMeta) {
    tDecoderClear(&metaReader->coder);
  }

end:
  return code;
}

// Both latches are held in cache -> reader order. Prefix-free candidates retain their path for rechecking.
static bool streamReaderUidIsActive(const SStreamTriggerReaderInfo *reader, int64_t uid) {
  if (reader == NULL || reader->tableList.uIdMap == NULL) return false;
  if (reader->tableList.uIdMapMode == UIDMAP_MULTI) {
    SArray **pElements = (SArray **)taosHashGet(reader->tableList.uIdMap, &uid, sizeof(uid));
    if (pElements == NULL || *pElements == NULL) return false;
    for (int32_t i = 0; i < (int32_t)taosArrayGetSize(*pElements); ++i) {
      SStreamTableMapElement *pElement = (SStreamTableMapElement *)taosArrayGet(*pElements, i);
      if (pElement != NULL && pElement->table != NULL && !pElement->table->markedDeleted) return true;
    }
    return false;
  }
  SStreamTableMapElement *pElement = (SStreamTableMapElement *)taosHashGet(reader->tableList.uIdMap, &uid, sizeof(uid));
  return pElement != NULL && pElement->table != NULL && !pElement->table->markedDeleted;
}

bool streamCacheEvictInactiveGroup(SStreamTriggerReaderInfo *reader, int64_t uid) {
  if (reader == NULL || reader->vtbCache == NULL) return false;
  SHashObj *registry = reader->isRollupReader ? reader->tableList.rollupPaths : reader->tableList.partitionInputs;
  if (registry != NULL) {
    if (taosHashGet(registry, &uid, sizeof(uid)) && taosHashGet(reader->tableList.uIdMap, &uid, sizeof(uid))) {
      return false;
    }
  } else if (reader->isRollupReader || reader->tableList.uIdMap == NULL) {
    return false;
  } else if (streamReaderUidIsActive(reader, uid)) {
    return false;
  }
  if (tSimpleHashRemove(reader->vtbCache->uid2Result, &uid, sizeof(uid)) == TSDB_CODE_SUCCESS) {
    stTrace("%s evicted inactive virtual table uid:%" PRId64, __func__, uid);
  }
  return true;
}

static int32_t streamDiscardRetiredGroupResults(SStreamTriggerReaderInfo *reader, SSHashObj *results) {
  void   *iter = NULL;
  int32_t slot = 0;
  while ((iter = tSimpleHashIterate(results, iter, &slot))) {
    int64_t uid = *(int64_t *)tSimpleHashGetKey(iter, NULL);
    if (streamCacheEvictInactiveGroup(reader, uid)) {
      TAOS_CHECK_RETURN(tSimpleHashIterateRemove(results, &uid, sizeof(uid), &iter, &slot));
    }
  }
  return TSDB_CODE_SUCCESS;
}

static bool streamResolvedPhysicalTransitionNeedsRedeploy(const SVTableResolveResult *pOld,
                                                          const SVTableResolveResult *pNew,
                                                          const SArray *pRequestedCids);

int32_t streamCacheCommitResolved(SStreamTriggerReaderInfo *reader, int32_t fullScanTableCount, SArray *cids,
                                  SArray *tagCids, SSHashObj **ppUid2Result, int64_t genFloor) {
  int32_t code = 0;
  if (!reader || !reader->vtbCache || !ppUid2Result || !*ppUid2Result) return TSDB_CODE_INVALID_PARA;
  SStreamVTableInfoCache *pCache = reader->vtbCache;
  taosWLockLatch(&pCache->lock);
  if (pCache->terminalError != TSDB_CODE_SUCCESS) {
    code = pCache->terminalError;
    goto _exit;
  }
  bool fullScan = fullScanTableCount >= 0;
  if (reader->tableList.rollupPaths || reader->tableList.partitionInputs ||
      (!reader->isRollupReader && reader->tableList.uIdMap != NULL)) {
    taosRLockLatch(&reader->lock);
    code = streamDiscardRetiredGroupResults(reader, *ppUid2Result);
    // A newer registration can already have a cached result outside this full request's snapshot.
    fullScan = fullScan && fullScanTableCount == taosArrayGetSize(reader->tableList.pTableList);
    taosRUnLockLatch(&reader->lock);
    if (code) goto _exit;
  }
  if (pCache->valid) {
    void   *iter = NULL;
    int32_t it = 0;
    while ((iter = tSimpleHashIterate(*ppUid2Result, iter, &it)) != NULL) {
      int64_t                uid = *(int64_t *)tSimpleHashGetKey(iter, NULL);
      SVTableResolveResult  *newRes = *(SVTableResolveResult **)iter;
      if (newRes == NULL) continue;
      SVTableResolveResult **ppOld = (SVTableResolveResult **)tSimpleHashGet(pCache->uid2Result, &uid, sizeof(uid));
      SVTableResolveResult  *oldRes = (ppOld == NULL) ? NULL : *ppOld;
      if (oldRes != NULL && streamResolvedPhysicalTransitionNeedsRedeploy(oldRes, newRes, cids)) {
        stError("%s physical source transition while committing virtual table uid=%" PRId64 ", require redeploy",
                __func__, uid);
        pCache->terminalError = TSDB_CODE_STREAM_VTABLE_NEED_REDEPLOY;
        code = TSDB_CODE_STREAM_VTABLE_NEED_REDEPLOY;
        goto _exit;
      }
    }
  }
  if (fullScan) {
    TSWAP(pCache->uid2Result, *ppUid2Result);
  } else {
    void *iter = NULL; int32_t it = 0;
    while ((iter = tSimpleHashIterate(*ppUid2Result, iter, &it)) != NULL) {
      int64_t                uid = *(int64_t *)tSimpleHashGetKey(iter, NULL);
      SVTableResolveResult **pSlot = (SVTableResolveResult **)iter;
      SVTableResolveResult  *r     = *pSlot;
      if (r == NULL) continue;
      // tSimpleHashRemove() reports "not found" as a non-zero code, and the cache is
      // empty on the first commit, so a missing key is a normal case here rather than
      // a failure. Only drop the stale entry when it exists: tSimpleHashPut() updates
      // in place and would otherwise leak the previously owned resolve result.
      if (tSimpleHashGet(pCache->uid2Result, &uid, sizeof(uid)) != NULL) {
        code = tSimpleHashRemove(pCache->uid2Result, &uid, sizeof(uid));
        if (code != TSDB_CODE_SUCCESS) {
          goto _exit;
        }
      }
      if (r->skipGroupMapping) continue;  // The request still owns this validation-only result.
      code = tSimpleHashPut(pCache->uid2Result, &uid, sizeof(uid), &r, POINTER_BYTES);
      if (code != TSDB_CODE_SUCCESS) {
        goto _exit;
      }
      // Ownership moved into the reader cache: clear the source slot first so the
      // caller's tSimpleHashCleanup() cannot free the result the cache now owns,
      // then drop the emptied entry so the source hash only keeps results it
      // still owns.
      *pSlot = NULL;
      tSimpleHashIterateRemove(*ppUid2Result, &uid, sizeof(uid), &iter, &it);
      qDebug("streamCacheCommitResolved transferred partial vtable cache uid:%" PRId64, uid);
    }
  }

  taosArrayDestroy(pCache->reqColCids);
  pCache->reqColCids = NULL;
  if (cids != NULL) {
    pCache->reqColCids = taosArrayDup(cids, NULL);
    if (pCache->reqColCids == NULL) { code = terrno; goto _exit; }
  }
  taosArrayDestroy(pCache->reqTagCids);
  pCache->reqTagCids = NULL;
  if (tagCids != NULL) {
    pCache->reqTagCids = taosArrayDup(tagCids, NULL);
    if (pCache->reqTagCids == NULL) { code = terrno; goto _exit; }
  }
  if (fullScan) {
    pCache->genFloorSeen = genFloor;
    stDebug("committed full virtual table cache, generation:%" PRId64, genFloor);
  }
  pCache->lastCheckMs = taosGetTimestampMs();
  pCache->valid       = true;

_exit:
  taosWUnLockLatch(&pCache->lock);
  return code;
}

// ---------------------------------------------------------------------------
// Block B: throttled vtable cache recheck hook (and its small equality helpers)
// ---------------------------------------------------------------------------

// Compare two SColResolveItem ignoring physical table identity.
static bool streamColResolveItemSameRef(const SColResolveItem *pLeft, const SColResolveItem *pRight) {
  if (pLeft == NULL && pRight == NULL) return true;
  if (pLeft == NULL || pRight == NULL) return false;
  if (pLeft->hasRef != pRight->hasRef) return false;
  if (!pLeft->hasRef) return true;
  if (pLeft->tagCondLen != pRight->tagCondLen || pLeft->tagCondLen < 0) return false;
  if (pLeft->tagCondLen > 0 &&
      (pLeft->tagCondJson == NULL || pRight->tagCondJson == NULL ||
       memcmp(pLeft->tagCondJson, pRight->tagCondJson, pLeft->tagCondLen) != 0)) {
    return false;
  }
  return pLeft->refType == pRight->refType &&
         strcmp(pLeft->refSourceName, pRight->refSourceName) == 0 &&
         strcmp(pLeft->refSchemaName, pRight->refSchemaName) == 0 &&
         strcmp(pLeft->refDbName, pRight->refDbName) == 0 &&
         strcmp(pLeft->refTableName, pRight->refTableName) == 0 &&
         strcmp(pLeft->refColName, pRight->refColName) == 0;
}

// Compare two SColResolveItem; returns true if they publish the same terminal column.
bool streamColResolveItemEqual(const SColResolveItem *pLeft, const SColResolveItem *pRight) {
  if (!streamColResolveItemSameRef(pLeft, pRight)) return false;
  if (pLeft == NULL || pRight == NULL || !pLeft->hasRef) return true;
  return pLeft->physicalUid == pRight->physicalUid && pLeft->preserveOnly == pRight->preserveOnly;
}

// A same-name physical source recreation keeps the logical reference unchanged
// but changes the physical table UID behind it. The running task cannot safely
// swap that identity in place; fail visibly so the existing redeploy path
// rebuilds the binding against the new physical table.
static bool streamColResolvePhysicalIdentityChanged(const SColResolveItem *pOld, const SColResolveItem *pNew) {
  if (pOld == NULL || pNew == NULL || !pOld->hasRef || !pNew->hasRef) return false;
  return streamColResolveItemSameRef(pOld, pNew) && pOld->physicalUid != 0 && pNew->physicalUid != 0 &&
         pOld->physicalUid != pNew->physicalUid;
}

// Per-call failure targets. Names are deduplicated so a wide vtable referencing
// the same missing table/column set shares one target record; each origin only
// stores a compact target index.
typedef struct SStreamVTableResolveTarget {
  int8_t  kind;
  int32_t code;
  int32_t nextHash;
  char   *packed;
  char   *refDbName;
  char   *refTableName;
  char   *refColName;
} SStreamVTableResolveTarget;

typedef struct SStreamVTableResolveFailure {
  int64_t  originVtbUid;
  col_id_t originCid;
  int32_t  targetIdx;
} SStreamVTableResolveFailure;

typedef struct SStreamVTableResolveUnresolved {
  int64_t  originVtbUid;
  col_id_t originCid;
  int8_t   refType;
  char     refSourceName[TSDB_EXT_SOURCE_NAME_LEN];
  char     refSchemaName[TSDB_EXT_SOURCE_SCHEMA_LEN];
  char     refDbName[TSDB_DB_NAME_LEN];
  char     refTableName[TSDB_TABLE_NAME_LEN];
  char     refColName[TSDB_COL_NAME_LEN];
  int32_t  tagCondLen;
  char    *tagCondJson;
} SStreamVTableResolveUnresolved;

typedef struct SStreamVTableResolveResolvedPhysical {
  int64_t  originVtbUid;
  col_id_t originCid;
  int64_t  physicalUid;
  char     refDbName[TSDB_DB_NAME_LEN];
  char     refTableName[TSDB_TABLE_NAME_LEN];
  char     refColName[TSDB_COL_NAME_LEN];
} SStreamVTableResolveResolvedPhysical;

typedef struct SStreamVTableResolveFailureSet {
  SArray    *targets;          // SArray<SStreamVTableResolveTarget>
  SSHashObj *targetMap;        // target key -> int32_t index in targets
  SArray    *failures;         // SArray<SStreamVTableResolveFailure>
  SArray    *unresolved;       // SArray<SStreamVTableResolveUnresolved>: preserve old bindings on transient errors
  SArray    *resolvedPhysical; // SArray<SStreamVTableResolveResolvedPhysical>: current-hop successes before first error
} SStreamVTableResolveFailureSet;

static size_t streamResolveNameLen(const char *pName, size_t maxLen) {
  return pName == NULL ? 0 : strnlen(pName, maxLen);
}

static uint64_t streamHashResolveTargetFields(int8_t kind, const char *dbName, size_t dbLen, const char *tableName,
                                              size_t tableLen, const char *colName, size_t colLen) {
  uint64_t hash = 1469598103934665603ULL;
  hash ^= (uint8_t)kind;
  hash *= 1099511628211ULL;
  const char *fields[3] = {dbName, tableName, colName};
  size_t      lengths[3] = {dbLen, tableLen, colLen};
  for (int32_t i = 0; i < 3; ++i) {
    for (size_t j = 0; j < lengths[i]; ++j) {
      hash ^= (unsigned char)fields[i][j];
      hash *= 1099511628211ULL;
    }
    hash ^= 0xff;
    hash *= 1099511628211ULL;
  }
  return hash;
}

static bool streamResolveNameEquals(const char *pTargetName, const char *pWorkName, size_t maxLen) {
  size_t workLen = streamResolveNameLen(pWorkName, maxLen);
  return pTargetName != NULL && strlen(pTargetName) == workLen &&
         (workLen == 0 || memcmp(pTargetName, pWorkName, workLen) == 0);
}

static bool streamResolveTargetMatchesWork(const SStreamVTableResolveTarget *pTarget,
                                           const SResolveWorkItem *pWork) {
  return pTarget != NULL && pWork != NULL && pTarget->kind == pWork->kind &&
         streamResolveNameEquals(pTarget->refDbName, pWork->refDbName, TSDB_DB_NAME_LEN) &&
         streamResolveNameEquals(pTarget->refTableName, pWork->refTableName, TSDB_TABLE_NAME_LEN) &&
         streamResolveNameEquals(pTarget->refColName, pWork->refColName, TSDB_COL_NAME_LEN);
}

static int32_t streamInitResolveTarget(SStreamVTableResolveTarget *pTarget, const SResolveWorkItem *pWork,
                                       int32_t code, int32_t nextHash) {
  size_t dbLen = streamResolveNameLen(pWork->refDbName, TSDB_DB_NAME_LEN);
  size_t tableLen = streamResolveNameLen(pWork->refTableName, TSDB_TABLE_NAME_LEN);
  size_t colLen = streamResolveNameLen(pWork->refColName, TSDB_COL_NAME_LEN);
  size_t totalLen = dbLen + 1 + tableLen + 1 + colLen + 1;
  char *packed = taosMemoryMalloc(totalLen);
  if (packed == NULL) return terrno;

  pTarget->kind = pWork->kind;
  pTarget->code = code;
  pTarget->nextHash = nextHash;
  pTarget->packed = packed;
  pTarget->refDbName = packed;
  if (dbLen > 0) memcpy(packed, pWork->refDbName, dbLen);
  packed[dbLen] = '\0';
  packed += dbLen + 1;
  pTarget->refTableName = packed;
  if (tableLen > 0) memcpy(packed, pWork->refTableName, tableLen);
  packed[tableLen] = '\0';
  packed += tableLen + 1;
  pTarget->refColName = packed;
  if (colLen > 0) memcpy(packed, pWork->refColName, colLen);
  packed[colLen] = '\0';
  return TSDB_CODE_SUCCESS;
}

static void streamDestroyResolveFailureSet(SStreamVTableResolveFailureSet *pFailures) {
  if (pFailures == NULL) return;
  if (pFailures->targets != NULL) {
    for (int32_t i = 0; i < (int32_t)taosArrayGetSize(pFailures->targets); ++i) {
      SStreamVTableResolveTarget *pTarget = (SStreamVTableResolveTarget *)taosArrayGet(pFailures->targets, i);
      if (pTarget != NULL) taosMemoryFreeClear(pTarget->packed);
    }
    taosArrayDestroy(pFailures->targets);
  }
  tSimpleHashCleanup(pFailures->targetMap);
  taosArrayDestroy(pFailures->failures);
  if (pFailures->unresolved != NULL) {
    for (int32_t i = 0; i < (int32_t)taosArrayGetSize(pFailures->unresolved); ++i) {
      SStreamVTableResolveUnresolved *pUnresolved =
          (SStreamVTableResolveUnresolved *)taosArrayGet(pFailures->unresolved, i);
      if (pUnresolved != NULL) taosMemoryFreeClear(pUnresolved->tagCondJson);
    }
  }
  taosArrayDestroy(pFailures->unresolved);
  taosArrayDestroy(pFailures->resolvedPhysical);
  taosMemoryFree(pFailures);
}

static SStreamVTableResolveFailureSet *streamCreateResolveFailureSet(void) {
  SStreamVTableResolveFailureSet *pFailures = taosMemoryCalloc(1, sizeof(*pFailures));
  if (pFailures == NULL) return NULL;
  pFailures->targets = taosArrayInit(8, sizeof(SStreamVTableResolveTarget));
  pFailures->failures = taosArrayInit(16, sizeof(SStreamVTableResolveFailure));
  pFailures->unresolved = taosArrayInit(8, sizeof(SStreamVTableResolveUnresolved));
  pFailures->resolvedPhysical = taosArrayInit(8, sizeof(SStreamVTableResolveResolvedPhysical));
  pFailures->targetMap = tSimpleHashInit(8, taosGetDefaultHashFunction(TSDB_DATA_TYPE_UBIGINT));
  if (pFailures->targets == NULL || pFailures->failures == NULL || pFailures->unresolved == NULL ||
      pFailures->resolvedPhysical == NULL || pFailures->targetMap == NULL) {
    streamDestroyResolveFailureSet(pFailures);
    return NULL;
  }
  return pFailures;
}

static int32_t streamRecordResolveUnresolved(SStreamVTableResolveFailureSet *pSet,
                                             const SResolveWorkItem *pWork) {
  SStreamVTableResolveUnresolved unresolved = {0};
  unresolved.originVtbUid = pWork->originVtbUid;
  unresolved.originCid = pWork->originCid;
  unresolved.refType = pWork->refType;
  tstrncpy(unresolved.refSourceName, pWork->refSourceName, sizeof(unresolved.refSourceName));
  tstrncpy(unresolved.refSchemaName, pWork->refSchemaName, sizeof(unresolved.refSchemaName));
  tstrncpy(unresolved.refDbName, pWork->refDbName, sizeof(unresolved.refDbName));
  tstrncpy(unresolved.refTableName, pWork->refTableName, sizeof(unresolved.refTableName));
  tstrncpy(unresolved.refColName, pWork->refColName, sizeof(unresolved.refColName));
  unresolved.tagCondLen = pWork->tagCondLen;
  if (unresolved.tagCondLen > 0) {
    if (pWork->tagCondJson == NULL) return TSDB_CODE_INVALID_MSG;
    unresolved.tagCondJson = taosMemoryMalloc((size_t)unresolved.tagCondLen + 1);
    if (unresolved.tagCondJson == NULL) return terrno;
    memcpy(unresolved.tagCondJson, pWork->tagCondJson, (size_t)unresolved.tagCondLen);
    unresolved.tagCondJson[unresolved.tagCondLen] = '\0';
  }
  if (taosArrayPush(pSet->unresolved, &unresolved) == NULL) {
    taosMemoryFreeClear(unresolved.tagCondJson);
    return terrno;
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t streamRecordResolveFailureEx(SStreamVTableResolveFailureSet **ppFailures,
                                            const SResolveWorkItem *pWork, int32_t code, bool forceHash,
                                            uint64_t forcedHash) {
  if (ppFailures == NULL || pWork == NULL || pWork->kind != STREAM_VREF_KIND_COL) return TSDB_CODE_SUCCESS;
  if (code == TSDB_CODE_SUCCESS) return TSDB_CODE_SUCCESS;
  if (*ppFailures == NULL) {
    *ppFailures = streamCreateResolveFailureSet();
    if (*ppFailures == NULL) return terrno;
  }

  SStreamVTableResolveFailureSet *pSet = *ppFailures;
  if (code != TSDB_CODE_STREAM_VTB_REF_TABLE_NOT_EXIST && code != TSDB_CODE_STREAM_VTB_REF_COL_NOT_EXIST) {
    return streamRecordResolveUnresolved(pSet, pWork);
  }

  size_t dbLen = streamResolveNameLen(pWork->refDbName, TSDB_DB_NAME_LEN);
  size_t tableLen = streamResolveNameLen(pWork->refTableName, TSDB_TABLE_NAME_LEN);
  size_t colLen = streamResolveNameLen(pWork->refColName, TSDB_COL_NAME_LEN);
  uint64_t targetHash =
      forceHash ? forcedHash
                : streamHashResolveTargetFields(pWork->kind, pWork->refDbName, dbLen, pWork->refTableName,
                                                tableLen, pWork->refColName, colLen);
  int32_t *pHead = (int32_t *)tSimpleHashGet(pSet->targetMap, &targetHash, sizeof(targetHash));
  int32_t  nextHash = pHead == NULL ? -1 : *pHead;
  int32_t  targetIdx = -1;
  for (int32_t idx = nextHash; idx >= 0;) {
    SStreamVTableResolveTarget *pTarget = (SStreamVTableResolveTarget *)taosArrayGet(pSet->targets, idx);
    if (pTarget == NULL) break;
    if (streamResolveTargetMatchesWork(pTarget, pWork)) {
      targetIdx = idx;
      break;
    }
    idx = pTarget->nextHash;
  }
  if (targetIdx < 0) {
    SStreamVTableResolveTarget target = {0};
    int32_t packRc = streamInitResolveTarget(&target, pWork, code, nextHash);
    if (packRc != TSDB_CODE_SUCCESS) return packRc;
    targetIdx = (int32_t)taosArrayGetSize(pSet->targets);
    if (taosArrayPush(pSet->targets, &target) == NULL) {
      taosMemoryFree(target.packed);
      return terrno;
    }
    if (tSimpleHashPut(pSet->targetMap, &targetHash, sizeof(targetHash), &targetIdx, sizeof(targetIdx)) !=
        TSDB_CODE_SUCCESS) {
      return terrno;
    }
  }

  SStreamVTableResolveFailure failure = {0};
  failure.originVtbUid = pWork->originVtbUid;
  failure.originCid = pWork->originCid;
  failure.targetIdx = targetIdx;
  if (taosArrayPush(pSet->failures, &failure) == NULL) return terrno;
  return TSDB_CODE_SUCCESS;
}

static int32_t streamRecordResolveFailure(SStreamVTableResolveFailureSet **ppFailures,
                                          const SResolveWorkItem *pWork, int32_t code) {
  return streamRecordResolveFailureEx(ppFailures, pWork, code, false, 0);
}

int32_t streamTestResolveFailureTargets(int32_t code, bool forceSameHash,
                                        SStreamResolveFailureTargetTestStats *pStats) {
  if (pStats == NULL) return TSDB_CODE_INVALID_PARA;
  memset(pStats, 0, sizeof(*pStats));

  static const char *tables[3] = {"same", "uniq", "same"};
  SResolveWorkItem   works[3] = {0};
  for (int32_t i = 0; i < 3; ++i) {
    works[i].originVtbUid = 2 + i;
    works[i].originCid = 1;
    works[i].kind = STREAM_VREF_KIND_COL;
    tstrncpy(works[i].refDbName, "db", sizeof(works[i].refDbName));
    tstrncpy(works[i].refTableName, tables[i], sizeof(works[i].refTableName));
    tstrncpy(works[i].refColName, "c", sizeof(works[i].refColName));
  }

  SStreamVTableResolveFailureSet *pSet = NULL;
  int32_t                         status = TSDB_CODE_SUCCESS;
  for (int32_t i = 0; i < 3; ++i) {
    status = streamRecordResolveFailureEx(&pSet, &works[i], code, forceSameHash, 0x1234ULL);
    if (status != TSDB_CODE_SUCCESS) goto _end;
  }

  pStats->failureCount = (int32_t)taosArrayGetSize(pSet->failures);
  pStats->targetCount = (int32_t)taosArrayGetSize(pSet->targets);
  for (int32_t i = 0; i < pStats->failureCount && i < 3; ++i) {
    SStreamVTableResolveFailure *pFailure = taosArrayGet(pSet->failures, i);
    pStats->failureTargetIdx[i] = pFailure->targetIdx;
    if (pFailure->targetIdx >= 0 && pFailure->targetIdx < pStats->targetCount) {
      SStreamVTableResolveTarget *pTarget = taosArrayGet(pSet->targets, pFailure->targetIdx);
      pStats->failureMatchesWork[i] = streamResolveTargetMatchesWork(pTarget, &works[i]);
    }
  }
  for (int32_t i = 0; i < pStats->targetCount && i < 3; ++i) {
    SStreamVTableResolveTarget *pTarget = taosArrayGet(pSet->targets, i);
    if (pTarget == NULL) continue;
    pStats->targetNextHash[i] = pTarget->nextHash;
    pStats->dbLen[i] = (int32_t)strlen(pTarget->refDbName);
    pStats->tableLen[i] = (int32_t)strlen(pTarget->refTableName);
    pStats->colLen[i] = (int32_t)strlen(pTarget->refColName);
    tstrncpy(pStats->refDb[i], pTarget->refDbName, sizeof(pStats->refDb[i]));
    tstrncpy(pStats->refTable[i], pTarget->refTableName, sizeof(pStats->refTable[i]));
    tstrncpy(pStats->refCol[i], pTarget->refColName, sizeof(pStats->refCol[i]));
    pStats->packedCompact[i] =
        pTarget->refDbName == pTarget->packed &&
        pTarget->refTableName == pTarget->packed + pStats->dbLen[i] + 1 &&
        pTarget->refColName == pTarget->refTableName + pStats->tableLen[i] + 1;
  }

_end:
  streamDestroyResolveFailureSet(pSet);
  return status;
}

static int32_t streamAppendResolvedPhysical(SStreamVTableResolveFailureSet **ppFailures, int64_t originVtbUid,
                                            col_id_t originCid, int64_t physicalUid, const char *refDbName,
                                            const char *refTableName, const char *refColName) {
  if (ppFailures == NULL || physicalUid == 0) return TSDB_CODE_SUCCESS;
  if (*ppFailures == NULL) {
    *ppFailures = streamCreateResolveFailureSet();
    if (*ppFailures == NULL) return terrno;
  }

  SStreamVTableResolveResolvedPhysical resolved = {0};
  resolved.originVtbUid = originVtbUid;
  resolved.originCid = originCid;
  resolved.physicalUid = physicalUid;
  tstrncpy(resolved.refDbName, refDbName, sizeof(resolved.refDbName));
  tstrncpy(resolved.refTableName, refTableName, sizeof(resolved.refTableName));
  tstrncpy(resolved.refColName, refColName, sizeof(resolved.refColName));
  return taosArrayPush((*ppFailures)->resolvedPhysical, &resolved) == NULL ? terrno : TSDB_CODE_SUCCESS;
}

static int32_t streamRecordResolvedPhysical(SStreamVTableResolveFailureSet **ppFailures,
                                            const SResolveWorkItem *pWork,
                                            const SVTableRefResolveRspItem *pRsp) {
  if (pWork == NULL || pRsp == NULL || pWork->kind != STREAM_VREF_KIND_COL || !pRsp->terminated ||
      !pRsp->nextRef.hasRef) {
    return TSDB_CODE_SUCCESS;
  }
  return streamAppendResolvedPhysical(ppFailures, pWork->originVtbUid, pWork->originCid, pRsp->physicalUid,
                                      pRsp->nextRef.refDbName, pRsp->nextRef.refTableName, pRsp->nextRef.refColName);
}

static int32_t streamRecordCompletedBatchResults(SStreamVTableResolveFailureSet **ppFailures, SArray *batch,
                                                 SArray *outRspItems, SArray *dedupRspItems,
                                                 const int32_t *origToDedupIdx, int32_t n) {
  if (ppFailures == NULL) return TSDB_CODE_SUCCESS;
  int32_t outN   = outRspItems != NULL ? (int32_t)taosArrayGetSize(outRspItems) : 0;
  int32_t dedupN = dedupRspItems != NULL ? (int32_t)taosArrayGetSize(dedupRspItems) : 0;
  for (int32_t i = 0; i < n; ++i) {
    int32_t dedupIdx = origToDedupIdx[i];
    SVTableRefResolveRspItem *pRsp = NULL;
    if (dedupIdx < 0) {
      if (i >= outN) continue;
      pRsp = taosArrayGet(outRspItems, i);
    } else {
      if (dedupIdx >= dedupN) continue;
      pRsp = taosArrayGet(dedupRspItems, dedupIdx);
    }
    SResolveWorkItem         *pWork = taosArrayGet(batch, i);
    int32_t                   code  = TSDB_CODE_SUCCESS;
    if (pRsp->code != TSDB_CODE_SUCCESS) {
      code = streamRecordResolveFailure(ppFailures, pWork, pRsp->code);
    } else if (pRsp->terminated) {
      code = streamRecordResolvedPhysical(ppFailures, pWork, pRsp);
    }
    if (code != TSDB_CODE_SUCCESS) return code;
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t streamCopyColResolveItem(const SColResolveItem *pOld, SColResolveItem **ppNew) {
  SColResolveItem *pNew = taosMemoryCalloc(1, sizeof(*pNew));
  if (pNew == NULL) return terrno;
  *pNew = *pOld;
  pNew->tagCondJson = NULL;
  if (pOld->tagCondJson != NULL && pOld->tagCondLen > 0) {
    pNew->tagCondJson = taosMemoryMalloc((size_t)pOld->tagCondLen + 1);
    if (pNew->tagCondJson == NULL) {
      taosMemoryFree(pNew);
      return terrno;
    }
    memcpy(pNew->tagCondJson, pOld->tagCondJson, (size_t)pOld->tagCondLen);
    pNew->tagCondJson[pOld->tagCondLen] = '\0';
  } else {
    pNew->tagCondLen = 0;
  }
  *ppNew = pNew;
  return TSDB_CODE_SUCCESS;
}

static bool streamUnresolvedSameAsColResolveItem(const SStreamVTableResolveUnresolved *pUnresolved,
                                                 const SColResolveItem *pCached) {
  if (pUnresolved == NULL || pCached == NULL || !pCached->hasRef) return false;
  if (pUnresolved->tagCondLen != pCached->tagCondLen || pUnresolved->tagCondLen < 0) return false;
  if (pUnresolved->tagCondLen > 0 &&
      (pUnresolved->tagCondJson == NULL || pCached->tagCondJson == NULL ||
       memcmp(pUnresolved->tagCondJson, pCached->tagCondJson, (size_t)pUnresolved->tagCondLen) != 0)) {
    return false;
  }
  return pUnresolved->refType == pCached->refType &&
         strcmp(pUnresolved->refSourceName, pCached->refSourceName) == 0 &&
         strcmp(pUnresolved->refSchemaName, pCached->refSchemaName) == 0 &&
         strcmp(pUnresolved->refDbName, pCached->refDbName) == 0 &&
         strcmp(pUnresolved->refTableName, pCached->refTableName) == 0 &&
         strcmp(pUnresolved->refColName, pCached->refColName) == 0;
}

static int32_t streamRestoreUnresolvedBindings(SStreamVTableInfoCache *pCache, SSHashObj *uid2Result,
                                               const SStreamVTableResolveFailureSet *pFailures) {
  if (pCache == NULL || uid2Result == NULL || pFailures == NULL || pFailures->unresolved == NULL ||
      taosArrayGetSize(pFailures->unresolved) == 0) {
    return TSDB_CODE_SUCCESS;
  }

  int32_t code = TSDB_CODE_SUCCESS;
  int32_t count = (int32_t)taosArrayGetSize(pFailures->unresolved);
  taosRLockLatch(&pCache->lock);
  if (pCache->uid2Result == NULL) {
    taosRUnLockLatch(&pCache->lock);
    return TSDB_CODE_SUCCESS;
  }
  for (int32_t i = 0; i < count; ++i) {
    SStreamVTableResolveUnresolved *pUnresolved = taosArrayGet(pFailures->unresolved, i);
    SVTableResolveResult **ppOld = (SVTableResolveResult **)tSimpleHashGet(
        pCache->uid2Result, &pUnresolved->originVtbUid, sizeof(pUnresolved->originVtbUid));
    SVTableResolveResult *oldRes = ppOld == NULL ? NULL : *ppOld;
    if (oldRes == NULL || oldRes->colMap == NULL) continue;
    SColResolveItem **ppOldItem =
        (SColResolveItem **)tSimpleHashGet(oldRes->colMap, &pUnresolved->originCid, sizeof(pUnresolved->originCid));
    if (ppOldItem == NULL || *ppOldItem == NULL) continue;

    SVTableResolveResult **ppNew = (SVTableResolveResult **)tSimpleHashGet(
        uid2Result, &pUnresolved->originVtbUid, sizeof(pUnresolved->originVtbUid));
    SVTableResolveResult *newRes = ppNew == NULL ? NULL : *ppNew;
    if (newRes == NULL || newRes->colMap == NULL) continue;
    if (tSimpleHashGet(newRes->colMap, &pUnresolved->originCid, sizeof(pUnresolved->originCid)) != NULL) continue;

    SColResolveItem *pCopy = NULL;
    code = streamCopyColResolveItem(*ppOldItem, &pCopy);
    if (code != TSDB_CODE_SUCCESS) break;
    // Only a changed logical reference needs baseline-only retention. A
    // transient lookup error on the same binding must remain publishable.
    pCopy->preserveOnly = !streamUnresolvedSameAsColResolveItem(pUnresolved, *ppOldItem);
    if (tSimpleHashPut(newRes->colMap, &pUnresolved->originCid, sizeof(pUnresolved->originCid), &pCopy,
                       sizeof(pCopy)) != 0) {
      taosMemoryFreeClear(pCopy->tagCondJson);
      taosMemoryFree(pCopy);
      code = terrno;
      break;
    }
  }
  taosRUnLockLatch(&pCache->lock);
  return code;
}

static bool streamResolveFailureHitsPhysicalEndpoint(const SStreamVTableResolveTarget *pTarget,
                                                     const SColResolveItem *pOld) {
  if (pTarget == NULL || pOld == NULL || pTarget->kind != STREAM_VREF_KIND_COL ||
      !pOld->hasRef || pOld->physicalUid == 0) {
    return false;
  }
  return strcmp(pTarget->refDbName, pOld->refDbName) == 0 &&
         strcmp(pTarget->refTableName, pOld->refTableName) == 0 &&
         strcmp(pTarget->refColName, pOld->refColName) == 0;
}

// A pre-existing bound physical column that was requested again must still be
// resolved, and a same-name physical table recreation must keep the same UID.
// Missing new entries are checked separately against recorded failed targets;
// unrequested columns and explicit SET NULL are not physical transitions.
static bool streamResolvedPhysicalTransitionNeedsRedeploy(const SVTableResolveResult *pOld,
                                                          const SVTableResolveResult *pNew,
                                                          const SArray *pRequestedCids) {
  if (pOld == NULL || pNew == NULL || pOld->colMap == NULL || pOld->skipGroupMapping || pNew->skipGroupMapping) {
    return false;
  }

  if (pRequestedCids != NULL) {
    int32_t n = (int32_t)taosArrayGetSize(pRequestedCids);
    for (int32_t i = 0; i < n; ++i) {
      col_id_t          cid = *(col_id_t *)taosArrayGet(pRequestedCids, i);
      SColResolveItem **ppOld = (SColResolveItem **)tSimpleHashGet(pOld->colMap, &cid, sizeof(cid));
      SColResolveItem  *oldI = (ppOld == NULL) ? NULL : *ppOld;
      if (oldI == NULL || !oldI->hasRef || oldI->physicalUid == 0) continue;
      SColResolveItem **ppNew =
          (pNew->colMap == NULL) ? NULL : (SColResolveItem **)tSimpleHashGet(pNew->colMap, &cid, sizeof(cid));
      SColResolveItem *newI = (ppNew == NULL) ? NULL : *ppNew;
      if (newI != NULL && streamColResolvePhysicalIdentityChanged(oldI, newI)) return true;
    }
    return false;
  }

  void   *iter = NULL;
  int32_t slot = 0;
  while ((iter = tSimpleHashIterate(pOld->colMap, iter, &slot)) != NULL) {
    col_id_t          cid = *(col_id_t *)tSimpleHashGetKey(iter, NULL);
    SColResolveItem  *oldI = *(SColResolveItem **)iter;
    if (oldI == NULL || !oldI->hasRef || oldI->physicalUid == 0) continue;
    SColResolveItem **ppNew =
        (pNew->colMap == NULL) ? NULL : (SColResolveItem **)tSimpleHashGet(pNew->colMap, &cid, sizeof(cid));
    SColResolveItem *newI = (ppNew == NULL) ? NULL : *ppNew;
    if (newI != NULL && streamColResolvePhysicalIdentityChanged(oldI, newI)) return true;
  }
  return false;
}

// Caller holds pCache->lock in write mode. Checks both resolved UID changes and
// recorded failed targets matching cached physical endpoints before any
// tag/column update.
static bool streamPhysicalCheckSkipUid(SStreamTriggerReaderInfo *pReaderInfo, bool filterMembership,
                                       SSHashObj *pSkipUids, int64_t uid) {
  if (pSkipUids != NULL && tSimpleHashGet(pSkipUids, &uid, sizeof(uid)) != NULL) return true;
  return filterMembership && !streamReaderUidIsActive(pReaderInfo, uid);
}

static int32_t streamCacheCheckPhysicalRedeployLocked(SStreamTriggerReaderInfo *pReaderInfo,
                                                      SStreamVTableInfoCache *pCache,
                                                      const SArray *pRequestedCids, SSHashObj *pUid2Result,
                                                      const SStreamVTableResolveFailureSet *pFailures,
                                                      SSHashObj *pSkipUids) {
  if (pCache->terminalError != TSDB_CODE_SUCCESS) return pCache->terminalError;
  if (!pCache->valid || pCache->uid2Result == NULL) return TSDB_CODE_SUCCESS;
  int32_t result = TSDB_CODE_SUCCESS;
  bool filterMembership = pReaderInfo != NULL && !pReaderInfo->requireLocalVtableRefs &&
                          !pReaderInfo->isRollupReader && pReaderInfo->tableList.uIdMap != NULL;
  if (filterMembership) taosRLockLatch(&pReaderInfo->lock);

  if (pUid2Result != NULL) {
    void   *iter = NULL;
    int32_t slot = 0;
    while ((iter = tSimpleHashIterate(pUid2Result, iter, &slot)) != NULL) {
      int64_t uid = *(int64_t *)tSimpleHashGetKey(iter, NULL);
      if (streamPhysicalCheckSkipUid(pReaderInfo, filterMembership, pSkipUids, uid)) continue;
      SVTableResolveResult *newRes = *(SVTableResolveResult **)iter;
      if (newRes == NULL) continue;
      SVTableResolveResult **ppOld =
          (SVTableResolveResult **)tSimpleHashGet(pCache->uid2Result, &uid, sizeof(uid));
      SVTableResolveResult *oldRes = (ppOld == NULL) ? NULL : *ppOld;
      if (oldRes != NULL && streamResolvedPhysicalTransitionNeedsRedeploy(oldRes, newRes, pRequestedCids)) {
        stError("%s physical source transition uid=%" PRId64 ", require redeploy", __func__, uid);
        pCache->terminalError = TSDB_CODE_STREAM_VTABLE_NEED_REDEPLOY;
        result = pCache->terminalError;
        goto _exit;
      }
    }
  }

  if (pFailures != NULL && pFailures->failures != NULL && pFailures->targets != NULL) {
    int32_t nFailures = (int32_t)taosArrayGetSize(pFailures->failures);
    int32_t nTargets = (int32_t)taosArrayGetSize(pFailures->targets);
    for (int32_t i = 0; i < nFailures; ++i) {
      const SStreamVTableResolveFailure *pFailure =
          (const SStreamVTableResolveFailure *)taosArrayGet(pFailures->failures, i);
      if (pFailure == NULL || pFailure->targetIdx < 0 || pFailure->targetIdx >= nTargets) continue;
      if (streamPhysicalCheckSkipUid(pReaderInfo, filterMembership, pSkipUids, pFailure->originVtbUid)) {
        continue;
      }
      if (pUid2Result != NULL) {
        SVTableResolveResult **ppNew =
            (SVTableResolveResult **)tSimpleHashGet(pUid2Result, &pFailure->originVtbUid,
                                                    sizeof(pFailure->originVtbUid));
        SVTableResolveResult *newRes = (ppNew == NULL) ? NULL : *ppNew;
        if (newRes != NULL) {
          if (newRes->skipGroupMapping) continue;
          SColResolveItem **ppNewI =
              (newRes->colMap == NULL)
                  ? NULL
                  : (SColResolveItem **)tSimpleHashGet(newRes->colMap, &pFailure->originCid,
                                                       sizeof(pFailure->originCid));
          if (ppNewI != NULL && *ppNewI != NULL) continue;
        }
      }
      SVTableResolveResult **ppOld =
          (SVTableResolveResult **)tSimpleHashGet(pCache->uid2Result, &pFailure->originVtbUid,
                                                  sizeof(pFailure->originVtbUid));
      SVTableResolveResult *oldRes = (ppOld == NULL) ? NULL : *ppOld;
      if (oldRes == NULL || oldRes->colMap == NULL) continue;
      SColResolveItem **ppOldI =
          (SColResolveItem **)tSimpleHashGet(oldRes->colMap, &pFailure->originCid, sizeof(pFailure->originCid));
      SColResolveItem *oldI = (ppOldI == NULL) ? NULL : *ppOldI;
      const SStreamVTableResolveTarget *pTarget =
          (const SStreamVTableResolveTarget *)taosArrayGet(pFailures->targets, pFailure->targetIdx);
      if (streamResolveFailureHitsPhysicalEndpoint(pTarget, oldI)) {
        stError("%s bound physical source missing uid=%" PRId64 " cid=%d code=0x%x, require redeploy", __func__,
                pFailure->originVtbUid, (int32_t)pFailure->originCid, pTarget ? pTarget->code : 0);
        pCache->terminalError = TSDB_CODE_STREAM_VTABLE_NEED_REDEPLOY;
        result = pCache->terminalError;
        goto _exit;
      }
    }
  }

  if (pFailures != NULL && pFailures->resolvedPhysical != NULL && pCache->uid2Result != NULL) {
    int32_t nResolved = (int32_t)taosArrayGetSize(pFailures->resolvedPhysical);
    for (int32_t i = 0; i < nResolved; ++i) {
      const SStreamVTableResolveResolvedPhysical *pResolved =
          (const SStreamVTableResolveResolvedPhysical *)taosArrayGet(pFailures->resolvedPhysical, i);
      if (pResolved == NULL) continue;
      if (streamPhysicalCheckSkipUid(pReaderInfo, filterMembership, pSkipUids, pResolved->originVtbUid)) {
        continue;
      }
      SVTableResolveResult **ppOld =
          (SVTableResolveResult **)tSimpleHashGet(pCache->uid2Result, &pResolved->originVtbUid,
                                                  sizeof(pResolved->originVtbUid));
      SVTableResolveResult *oldRes = ppOld == NULL ? NULL : *ppOld;
      if (oldRes == NULL || oldRes->colMap == NULL) continue;
      SColResolveItem **ppOldI =
          (SColResolveItem **)tSimpleHashGet(oldRes->colMap, &pResolved->originCid, sizeof(pResolved->originCid));
      SColResolveItem *oldI = ppOldI == NULL ? NULL : *ppOldI;
      if (oldI == NULL || !oldI->hasRef || oldI->physicalUid == 0) continue;
      if (oldI->physicalUid != pResolved->physicalUid &&
          strcmp(oldI->refDbName, pResolved->refDbName) == 0 &&
          strcmp(oldI->refTableName, pResolved->refTableName) == 0 &&
          strcmp(oldI->refColName, pResolved->refColName) == 0) {
        stError("%s physical source transition uid=%" PRId64 " cid=%d (%" PRId64 " -> %" PRId64
                "), require redeploy",
                __func__, pResolved->originVtbUid, (int32_t)pResolved->originCid, oldI->physicalUid,
                pResolved->physicalUid);
        pCache->terminalError = TSDB_CODE_STREAM_VTABLE_NEED_REDEPLOY;
        result = pCache->terminalError;
        goto _exit;
      }
    }
  }
_exit:
  if (filterMembership) taosRUnLockLatch(&pReaderInfo->lock);
  return result;
}

static int32_t streamCacheCheckPhysicalRedeploy(SStreamTriggerReaderInfo *pReader, const SArray *pRequestedCids,
                                                SSHashObj *pUid2Result,
                                                const SStreamVTableResolveFailureSet *pFailures,
                                                SSHashObj *pSkipUids) {
  if (pReader == NULL || pReader->vtbCache == NULL) return TSDB_CODE_SUCCESS;
  SStreamVTableInfoCache *pCache = pReader->vtbCache;
  taosWLockLatch(&pCache->lock);
  int32_t code =
      streamCacheCheckPhysicalRedeployLocked(pReader, pCache, pRequestedCids, pUid2Result, pFailures, pSkipUids);
  taosWUnLockLatch(&pCache->lock);
  return code;
}

bool tagValueEqual(const STagValue *a, const STagValue *b) {
  if (a == NULL && b == NULL) return true;
  if (a == NULL || b == NULL) return false;
  if (a->type != b->type) return false;
  if (a->nLen != b->nLen) return false;
  if (a->pData == NULL || b->pData == NULL) return a->pData == b->pData;
  if (a->nLen == 0) return true;
  return memcmp(a->pData, b->pData, a->nLen) == 0;
}

// Sliced re-check tuning: every STREAM_VTB_RECHECK_INTERVAL_MS scans at most
// STREAM_VTB_RECHECK_SLICE_SIZE uids. A full sweep of N uids therefore takes
// roughly ceil(N / SLICE_SIZE) * INTERVAL_MS. With INTERVAL=5000 ms and
// SLICE=1000, up to 200 uids/sec are verified per vnode.
#define STREAM_VTB_RECHECK_INTERVAL_MS 5000
#define STREAM_VTB_RECHECK_SLICE_SIZE  1000
#define STREAM_VTB_RPC_TIMEOUT_MS      30000

// Resolve batching budgets (STREAM_VTB_RESOLVE_UID_CHUNK /
// STREAM_VTB_RESOLVE_MAX_ITEMS) are declared in vnodeStreamVTable.h so the unit
// test pins exactly the boundaries the resolver uses.
bool streamResolveBatchFull(int32_t seededUids, int32_t workItemCnt) {
  return seededUids >= STREAM_VTB_RESOLVE_UID_CHUNK || workItemCnt >= STREAM_VTB_RESOLVE_MAX_ITEMS;
}

// The live registries exclude dropped tables and include ROLLUP candidates with no output prefix.
static int32_t streamCollectActiveVtableUids(SStreamTriggerReaderInfo *reader, bool includeCandidates,
                                             SArray **result) {
  if (!reader) return TSDB_CODE_INVALID_PARA;
  int32_t code = 0;
  taosRLockLatch(&reader->lock);
  SHashObj *registry = reader->isRollupReader ? reader->tableList.rollupPaths : reader->tableList.partitionInputs;
  if (!includeCandidates) registry = NULL;
  SArray   *tables = reader->tableList.pTableList;
  SArray   *uids = taosArrayInit(registry ? taosHashGetSize(registry) : taosArrayGetSize(tables), sizeof(int64_t));
  if (!uids) {
    code = terrno;
    goto unlock;
  }
  if (registry) {
    void *entry = NULL;
    while ((entry = taosHashIterate(registry, entry))) {
      if (!taosArrayPush(uids, taosHashGetKey(entry, NULL))) {
        taosHashCancelIterate(registry, entry);
        code = terrno;
        goto unlock;
      }
    }
  } else {
    for (int32_t i = 0; i < taosArrayGetSize(tables); ++i) {
      SStreamTableKeyInfo *table = taosArrayGetP(tables, i);
      if (table && !table->markedDeleted && !taosArrayPush(uids, &table->uid)) {
        code = terrno;
        goto unlock;
      }
    }
  }
unlock:
  taosRUnLockLatch(&reader->lock);
  if (code) {
    taosArrayDestroy(uids);
    return code;
  }
  if (!registry && reader->isRollupReader) {
    taosArraySort(uids, compareInt64Val);
    taosArrayRemoveDuplicate(uids, compareInt64Val, NULL);
  }
  *result = uids;
  return code;
}

// Throttled hook called at the entry of every WAL meta request.
// A vnode vtable generation change bypasses the periodic throttle and uid slice for one immediate
// full sweep, so a virtual-table DDL is noticed before the reader advances past records using the
// new binding. Callers must not advance the WAL cursor when this hook appends a patch row.
// On tag change: returns TSDB_CODE_STREAM_VTB_TAG_CHANGED so caller bails out fast.
// On col-only change: appends affected uids into rsp->tableBlock as TABLE_BLOCK_ADD_RECHECK. The row
// version is this request's WAL cursor, not the version of a WAL record, so the trigger keeps these
// rows out of its replay dedup (several rechecks can share one cursor).
// All other cases: returns 0 and lets caller continue normal processing.
//
// Locking discipline: the resolver round-trip (RPC + tsem2_timewait) is expensive
// and MUST run outside the cache W-latch, otherwise WAL meta processing and
// the foreground vtable-info request path stall on every recheck tick. The
// hook therefore splits work into three phases:
//   1) under lock: throttle check + snapshot of reqColCids/reqTagCids and the
//      slice uid list, advance the slice cursor, and claim lastCheckMs = now
//      so concurrent callers see the throttle and skip;
//   2) without lock: streamResolveVTableRefChain over the snapshot;
//   3) under lock: diff the resolved result against the live cache and apply
//      M1-style per-uid updates / fail-fast on tag changes.
// Phase 1 of streamMaybeRecheckVTableCache: take the W-lock, do the double-
// checked throttle, refill uidSlice if the cursor wrapped, snapshot the
// current slice + reqCol/Tag cids, then advance the cursor and claim the
// throttle slot. Drops the lock before returning.
//
// On success returns 0 and:
//   *ppSliceUids != NULL when work should proceed (caller owns and frees).
//   *ppSliceUids == NULL when the recheck was throttled or the cache was
//                  empty -- caller should treat this as a no-op success.
// On failure returns the error code; all out-params are left NULL / 0.
static int64_t streamRecheckCurrentGenFloor(SVnode *pVnode, const SStreamTriggerReaderInfo *pInfo) {
  if (pVnode == NULL || pVnode->pMeta == NULL) return 0;
  if (pInfo != NULL && pInfo->storageApi.metaFn.getVtableGenForAll != NULL) {
    return pInfo->storageApi.metaFn.getVtableGenForAll(pVnode);
  }
  return metaGetVtableGenForAllFromVnode(pVnode);
}

static int32_t streamRecheckTakeSlice(SVnode *pVnode, SStreamVTableInfoCache *pCache,
                                      SStreamTriggerReaderInfo *pInfo,
                                      SArray **ppSliceUids, SArray **ppReqColCids,
                                      SArray **ppReqTagCids, int32_t *pBegin,
                                      int32_t *pEnd, int32_t *pTotal, int64_t *pGenFloor) {
  int32_t code       = 0;
  SArray *sliceUids  = NULL;
  SArray *reqColCids = NULL;
  SArray *reqTagCids = NULL;
  int32_t begin = 0, end = 0, total = 0;

  *ppSliceUids  = NULL;
  *ppReqColCids = NULL;
  *ppReqTagCids = NULL;
  *pBegin = *pEnd = *pTotal = 0;
  int64_t genFloor = streamRecheckCurrentGenFloor(pVnode, pInfo);
  *pGenFloor = genFloor;

  taosWLockLatch(&pCache->lock);
  if (pCache->terminalError != TSDB_CODE_SUCCESS) {
    code = pCache->terminalError;
    goto _unlock;
  }

  // A virtual-table DDL bumps the vnode generation: check immediately instead
  // of waiting for the periodic throttle, and sweep every active vtable so the
  // affected chain root is not hidden in a later slice.
  bool genChanged = pCache->genFloorSeen != genFloor;

  // Double-checked throttle: concurrent caller may have just done a sweep.
  int64_t now = taosGetTimestampMs();
  if (!genChanged && now - pCache->lastCheckMs < STREAM_VTB_RECHECK_INTERVAL_MS) {
    taosWUnLockLatch(&pCache->lock);
    return 0;
  }
  if (genChanged) pCache->sliceCursor = 0;

  // Refill uidSlice whenever the cursor wraps to 0 so newly registered vtables
  // (not yet in uid2Result) are picked up by the next sweep.
  if (pCache->sliceCursor == 0) {
    SArray *active = NULL;
    code = streamCollectActiveVtableUids(pInfo, true, &active);
    if (code) goto _unlock;
    taosArrayDestroy(pCache->uidSlice);
    pCache->uidSlice = active;
  }

  total = (int32_t)taosArrayGetSize(pCache->uidSlice);
  if (total == 0) {
    pCache->lastCheckMs = taosGetTimestampMs();
    pCache->genFloorSeen = genFloor;
    taosWUnLockLatch(&pCache->lock);
    stDebug("vgId:%d %s skip: cache empty", TD_VID(pVnode), __func__);
    return 0;
  }

  begin = pCache->sliceCursor;
  end   = genChanged ? total : TMIN(begin + STREAM_VTB_RECHECK_SLICE_SIZE, total);
  sliceUids = taosArrayInit(end - begin, sizeof(int64_t));
  if (sliceUids == NULL) { code = terrno; goto _unlock; }
  bool filterOrdinaryMembership = pInfo != NULL && !pInfo->isRollupReader && pInfo->tableList.uIdMap != NULL;
  if (filterOrdinaryMembership) taosRLockLatch(&pInfo->lock);
  for (int32_t i = begin; i < end; ++i) {
    int64_t uid = *(int64_t *)taosArrayGet(pCache->uidSlice, i);
    if (filterOrdinaryMembership && !streamReaderUidIsActive(pInfo, uid)) continue;
    if (taosArrayPush(sliceUids, &uid) == NULL) {
      if (filterOrdinaryMembership) taosRUnLockLatch(&pInfo->lock);
      code = terrno;
      goto _unlock;
    }
  }
  if (filterOrdinaryMembership) taosRUnLockLatch(&pInfo->lock);
  if (genChanged && taosArrayGetSize(sliceUids) == 0) {
    pCache->genFloorSeen = genFloor;
  }

  if (pCache->reqColCids != NULL) {
    reqColCids = taosArrayDup(pCache->reqColCids, NULL);
    if (reqColCids == NULL) { code = terrno; goto _unlock; }
  }
  if (pCache->reqTagCids != NULL) {
    reqTagCids = taosArrayDup(pCache->reqTagCids, NULL);
    if (reqTagCids == NULL) { code = terrno; goto _unlock; }
  }

  // Advance cursor and claim the throttle slot so concurrent callers skip.
  pCache->sliceCursor = genChanged ? 0 : ((end >= total) ? 0 : end);
  pCache->lastCheckMs = taosGetTimestampMs();

_unlock:
  taosWUnLockLatch(&pCache->lock);
  if (code != 0) {
    taosArrayDestroy(sliceUids);
    taosArrayDestroy(reqColCids);
    taosArrayDestroy(reqTagCids);
    return code;
  }
  if (sliceUids != NULL && taosArrayGetSize(sliceUids) == 0) {
    taosArrayDestroy(sliceUids);
    taosArrayDestroy(reqColCids);
    taosArrayDestroy(reqTagCids);
    return 0;
  }
  *ppSliceUids  = sliceUids;
  *ppReqColCids = reqColCids;
  *ppReqTagCids = reqTagCids;
  *pBegin = begin; *pEnd = end; *pTotal = total;
  return 0;
}

typedef struct {
  bool tag;
  bool tbname;
} SGroupExprInputs;

static EDealRes streamFindGroupExprInputs(SNode *node, void *param) {
  SGroupExprInputs *inputs = param;
  if (nodeType(node) == QUERY_NODE_COLUMN) {
    SColumnNode *col = (SColumnNode *)node;
    inputs->tag |= col->colType == COLUMN_TYPE_TAG;
    inputs->tbname |= col->colType == COLUMN_TYPE_TBNAME;
  } else if (nodeType(node) == QUERY_NODE_FUNCTION && ((SFunctionNode *)node)->funcType == FUNCTION_TYPE_TBNAME) {
    inputs->tbname = true;
  }
  return inputs->tag && inputs->tbname ? DEAL_RES_END : DEAL_RES_CONTINUE;
}

static bool streamGroupValueMatches(const SStreamGroupValue *registered, int8_t type, const void *data, int32_t size) {
  if (data == NULL) return registered->isNull;
  if (registered->isNull || registered->data.type != type) return false;
  int32_t registeredSize =
      IS_VAR_DATA_TYPE(type) || type == TSDB_DATA_TYPE_DECIMAL ? registered->data.nData : tDataTypes[type].bytes;
  return size == registeredSize && (size == 0 || memcmp(VALUE_GET_DATUM(&registered->data, type), data, size) == 0);
}

typedef struct {
  SStreamPartitionSample *sample;
  SArray                 *call;
} SPartitionCallUpdate;

typedef struct {
  SStreamPartitionInputs *saved;
  SArray                 *updates;
  int32_t                 keySlot;
  int32_t                 next;
} SPartitionSampleReplay;

static int32_t restorePartitionCall(const SArray *call, SScalarParam *output) {
  const SColumnInfoData *result = taosArrayGet(call, 0);
  SDataType              type = {.type = result->info.type,
                                 .bytes = result->info.bytes,
                                 .precision = result->info.precision,
                                 .scale = result->info.scale};
  TAOS_CHECK_RETURN(sclCreateColumnInfoData(&type, 1, output));
  return colDataAssignNRows(output->columnData, 0, result, 0, 1);
}

static int32_t replayPartitionSample(void *context, const SFunctionNode *node, const SScalarParam *input,
                                     int32_t inputNum, SScalarParam *output) {
  SPartitionSampleReplay *replay = context;
  // Keys with unchanged inputs are skipped entirely between two evaluated keys.
  while (replay->next < taosArrayGetSize(replay->saved->samples)) {
    SStreamPartitionSample *sample = taosArrayGet(replay->saved->samples, replay->next++);
    if (sample->keySlot < replay->keySlot) continue;
    if (sample->keySlot != replay->keySlot || sample->funcType != node->funcType) break;
    if (node->funcType == FUNCTION_TYPE_UDF || node->funcType == FUNCTION_TYPE_SLEEP) {
      if (qStreamPartitionCallMatches(sample->call, node, input)) return restorePartitionCall(sample->call, output);
      taosRLockLatch(&replay->saved->sampleLock);
      int32_t code = qStreamPartitionCallMatches(sample->lastCall, node, input)
                         ? restorePartitionCall(sample->lastCall, output)
                         : 0;
      taosRUnLockLatch(&replay->saved->sampleLock);
      return code;
    }
    SDataType type = node->node.resType;
    if (sample->type != type.type) break;
    if (node->funcType == FUNCTION_TYPE_RAND && sample->seed != scalarRandSeed(input, 0)) return 0;
    TAOS_CHECK_RETURN(sclCreateColumnInfoData(&type, 1, output));
    return colDataSetVal(output->columnData, 0, (const char *)&sample->valueBits, false);
  }
  return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
}

// Publish changed call results only if all partition keys still match the registered group.
static int32_t capturePartitionCallUpdate(void *context, const SFunctionNode *node, const SScalarParam *input,
                                          int32_t inputNum, const SScalarParam *output) {
  if (node->funcType != FUNCTION_TYPE_UDF && node->funcType != FUNCTION_TYPE_SLEEP) return 0;
  SPartitionSampleReplay *replay = context;
  if (output->numOfRows != 1) return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  if (!replay->updates) {
    replay->updates = taosArrayInit(1, sizeof(SPartitionCallUpdate));
    if (!replay->updates) return terrno;
  }
  SPartitionCallUpdate  value = {.sample = taosArrayGet(replay->saved->samples, replay->next - 1)};
  SPartitionCallUpdate *update = taosArrayPush(replay->updates, &value);
  if (!update) return terrno;
  return qSaveStreamPartitionCall(node, input, output, 0, &update->call);
}

static void finishPartitionCallUpdates(SPartitionSampleReplay *replay, bool valid) {
  if (!replay->updates) return;
  if (valid) {
    taosWLockLatch(&replay->saved->sampleLock);
    for (int32_t i = 0; i < taosArrayGetSize(replay->updates); ++i) {
      SPartitionCallUpdate *update = taosArrayGet(replay->updates, i);
      TSWAP(update->sample->lastCall, update->call);
    }
    taosWUnLockLatch(&replay->saved->sampleLock);
  }
  for (int32_t i = 0; i < taosArrayGetSize(replay->updates); ++i) {
    SPartitionCallUpdate *update = taosArrayGet(replay->updates, i);
    taosArrayDestroyEx(update->call, (FDelete)colDataDestroy);
  }
  taosArrayDestroy(replay->updates);
}

// Re-evaluate an expression against the already resolved TAGs, using the same
// scalar as group registration. Only its selected JSON member contributes.
static int32_t streamValidateGroupExpr(SNode *key, SVTableResolveResult *res, const SStreamGroupValue *registered,
                                       SPartitionSampleReplay *replay) {
  SNode          *expr = NULL;
  SArray         *cols = NULL, *blocks = NULL;
  SSDataBlock    *block = NULL;
  SDataType       type = ((SExprNode *)key)->resType;
  SColumnInfoData result = createColumnInfoData(type.type, type.bytes, 0);
  result.info.precision = type.precision;
  result.info.scale = type.scale;
  SScalarParam output = {.columnData = &result};
  int32_t      code = 0, lino = 0;
  TAOS_CHECK_EXIT(nodesCloneNode(key, &expr));
  TAOS_CHECK_EXIT(qGetColumnsFromNodeList(expr, false, &cols));
  TAOS_CHECK_EXIT(createDataBlock(&block));
  for (int32_t i = 0; i < taosArrayGetSize(cols); ++i) {
    SColumnInfo    *col = taosArrayGet(cols, i);
    SColumnInfoData data = {.info = *col};
    TAOS_CHECK_EXIT(blockDataAppendColInfo(block, &data));
  }
  TAOS_CHECK_EXIT(blockDataEnsureCapacity(block, 1));
  block->info.rows = 1;
  for (int32_t i = 0; i < taosArrayGetSize(cols); ++i) {
    SColumnInfoData *col = taosArrayGet(block->pDataBlock, i);
    col_id_t         cid = col->info.colId;
    if (cid == -1 && res->groupTableName == NULL) TAOS_CHECK_EXIT(TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR);
    STagValue **value = tSimpleHashGet(res->tagMap, &cid, sizeof(cid));
    if (cid == -1) {
      TAOS_CHECK_EXIT(varColSetVarData(col, 0, res->groupTableName, strlen(res->groupTableName), false));
    } else if (!value || !*value || (*value)->type != col->info.type) {
      TAOS_CHECK_EXIT(TSDB_CODE_STREAM_VTB_TAG_CHANGED);
    } else if (!(*value)->pData) {
      TAOS_CHECK_EXIT(colDataSetVal(col, 0, NULL, true));
    } else if (IS_VAR_DATA_TYPE(col->info.type) && col->info.type != TSDB_DATA_TYPE_JSON) {
      TAOS_CHECK_EXIT(varColSetVarData(col, 0, (*value)->pData, (*value)->nLen, false));
    } else {
      TAOS_CHECK_EXIT(colDataSetVal(col, 0, (*value)->pData, false));
    }
  }
  blocks = taosArrayInit(1, POINTER_BYTES);
  if (!blocks || !taosArrayPush(blocks, &block)) TAOS_CHECK_EXIT(terrno);
  TAOS_CHECK_EXIT(colInfoDataEnsureCapacity(&result, 1, true));
  SScalarExtraInfo extra = gTaskScalarExtra;
  extra.pStreamInfo = NULL;
  extra.pStreamRange = NULL;
  SScalarPartitionEval partitionEval = {
      .context = replay, .replay = replayPartitionSample, .capture = capturePartitionCallUpdate};
  extra.partitionEval = &partitionEval;
  TAOS_CHECK_EXIT(scalarCalculate(expr, blocks, &output, &extra));
  if (output.numOfRows != 1) TAOS_CHECK_EXIT(TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR);
  const void *data = NULL;
  int32_t     size = 0;
  if (!colDataIsNull_s(&result, 0)) {
    char *row = colDataGetData(&result, 0);
    if (type.type == TSDB_DATA_TYPE_JSON) {
      if (!tTagIsJsonNull(row)) {
        data = row;
        size = getJsonValueLen(row);
      }
    } else if (IS_VAR_DATA_TYPE(type.type)) {
      data = varDataVal(row);
      size = varDataLen(row);
    } else {
      data = row;
      size = result.info.bytes;
    }
  }
  if (!streamGroupValueMatches(registered, type.type, data, size)) code = TSDB_CODE_STREAM_VTB_TAG_CHANGED;

_exit:
  colDataDestroy(&result);
  taosArrayDestroy(blocks);
  blockDataDestroy(block);
  taosArrayDestroy(cols);
  nodesDestroyNode(expr);
  return code;
}

static bool streamGroupInputsMatchCache(SStreamTriggerReaderInfo *reader, int64_t uid, uint32_t slot,
                                        SVTableResolveResult *res) {
  // WAL appends a new table-list entry even if the same UID keeps the same gid.
  if (!reader->vtbCache || !slot) return false;
  SStreamVTableInfoCache *cache = reader->vtbCache;
  taosRLockLatch(&cache->lock);
  SVTableResolveResult **old = tSimpleHashGet(cache->uid2Result, &uid, sizeof(uid));
  bool                   same = old && *old && (*old)->validatedPartitionSlot == slot &&
              tSimpleHashGetSize((*old)->tagMap) == tSimpleHashGetSize(res->tagMap);
  if (same && (res->groupTableName || (*old)->groupTableName)) {
    same = res->groupTableName && (*old)->groupTableName && strcmp(res->groupTableName, (*old)->groupTableName) == 0;
  }
  void   *iter = NULL;
  int32_t index = 0;
  while (same && (iter = tSimpleHashIterate(res->tagMap, iter, &index))) {
    STagValue **cached = tSimpleHashGet((*old)->tagMap, tSimpleHashGetKey(iter, NULL), sizeof(col_id_t));
    same = cached && tagValueEqual(*cached, *(STagValue **)iter);
  }
  taosRUnLockLatch(&cache->lock);
  return same;
}

typedef struct {
  const SStreamPartitionInputs *registered;
  SVTableResolveResult         *resolved;
  bool                          same;
} SComparePartitionInputs;

bool streamJsonPartitionMemberMatches(const STag *registered, const STagValue *current, const char *key,
                                      EOperatorType op) {
  if (!current || current->type != TSDB_DATA_TYPE_JSON) return false;
  STagVal old = {.pKey = (char *)key}, next = {.pKey = (char *)key};
  bool    hadMember = false, hasMember = false;
  if ((registered && registered->nTag && !tTagGetJsonBounded(registered, registered->len, &old, &hadMember)) ||
      (current->pData && !tTagGetJsonBounded((const STag *)current->pData, current->nLen, &next, &hasMember))) {
    return false;
  }
  if (hadMember != hasMember) return false;
  if (!hadMember || op == OP_TYPE_JSON_CONTAINS) return true;
  if (old.type != next.type) return false;
  if (IS_VAR_DATA_TYPE(old.type)) {
    return old.nData == next.nData && memcmp(old.pData, next.pData, old.nData) == 0;
  }
  return old.type == TSDB_DATA_TYPE_NULL || memcmp(&old.i64, &next.i64, tDataTypes[old.type].bytes) == 0;
}

static EDealRes streamComparePartitionInput(SNode *node, void *param) {
  SComparePartitionInputs      *ctx = param;
  const SStreamPartitionInputs *registered = ctx->registered;
  col_id_t                      cid = 0;
  const char                   *member = qGetJsonTagMember(node, &cid);
  if (member) {
    STagValue **current = tSimpleHashGet(ctx->resolved->tagMap, &cid, sizeof(cid));
    ctx->same = streamJsonPartitionMemberMatches(registered->tags, current ? *current : NULL, member,
                                                 ((SOperatorNode *)node)->opType);
    // The operator consumed this member. Other uses of the same tag are separate nodes.
    return ctx->same ? DEAL_RES_IGNORE_CHILD : DEAL_RES_END;
  }
  if ((nodeType(node) == QUERY_NODE_FUNCTION && ((SFunctionNode *)node)->funcType == FUNCTION_TYPE_TBNAME) ||
      (nodeType(node) == QUERY_NODE_COLUMN && ((SColumnNode *)node)->colType == COLUMN_TYPE_TBNAME)) {
    ctx->same = registered->tbname && ctx->resolved->groupTableName &&
                strcmp(registered->tbname, ctx->resolved->groupTableName) == 0;
  } else if (nodeType(node) == QUERY_NODE_COLUMN && ((SColumnNode *)node)->colType == COLUMN_TYPE_TAG) {
    SColumnNode *col = (SColumnNode *)node;
    STagValue  **current = tSimpleHashGet(ctx->resolved->tagMap, &col->colId, sizeof(col->colId));
    STagValue    old = {.type = col->node.resType.type};
    STagVal      tag = {.cid = col->colId};
    if (old.type == TSDB_DATA_TYPE_JSON) {
      if (registered->tags && registered->tags->nTag) {
        old.pData = (char *)registered->tags;
        old.nLen = registered->tags->len;
      }
    } else if (registered->tags && tTagGet(registered->tags, &tag)) {
      old.pData = IS_VAR_DATA_TYPE(old.type) ? (char *)tag.pData : (char *)&tag.i64;
      old.nLen = IS_VAR_DATA_TYPE(old.type) ? tag.nData : tDataTypes[old.type].bytes;
    }
    ctx->same = current && tagValueEqual(&old, *current);
  }
  return ctx->same ? DEAL_RES_CONTINUE : DEAL_RES_END;
}

bool streamHasPartitionTagExpr(SNodeList *keys, bool withTbname) {
  SNode *key = NULL;
  FOREACH(key, keys) {
    if (nodeType(key) == QUERY_NODE_COLUMN) continue;
    SGroupExprInputs inputs = {0};
    nodesWalkExpr(key, streamFindGroupExprInputs, &inputs);
    if (inputs.tag && (!withTbname || inputs.tbname)) return true;
  }
  return false;
}

static int32_t streamValidatePartition(SNodeList *keys, SArray *values, SPartitionSampleReplay *replay,
                                       SVTableResolveResult *res) {
  int32_t              index = 0;
  SNode               *key = NULL;
  FOREACH(key, keys) {
    if (nodeType(key) == QUERY_NODE_VALUE) continue;
    SGroupExprInputs inputs = {0};
    nodesWalkExpr(key, streamFindGroupExprInputs, &inputs);
    int32_t slot = index++;
    if (!inputs.tag) continue;
    SStreamGroupValue *registered = slot < taosArrayGetSize(values) ? taosArrayGet(values, slot) : NULL;
    if (!registered) return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
    if (nodeType(key) == QUERY_NODE_COLUMN) {
      col_id_t    cid = ((SColumnNode *)key)->colId;
      STagValue **value = tSimpleHashGet(res->tagMap, &cid, sizeof(cid));
      if (!value || !*value || !streamGroupValueMatches(registered, (*value)->type, (*value)->pData, (*value)->nLen)) {
        return TSDB_CODE_STREAM_VTB_TAG_CHANGED;
      }
    } else {
      if (!replay->saved) return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
      SComparePartitionInputs ctx = {.registered = replay->saved, .resolved = res, .same = true};
      nodesWalkExpr(key, streamComparePartitionInput, &ctx);
      if (!ctx.same) {
        replay->keySlot = slot;
        TAOS_CHECK_RETURN(streamValidateGroupExpr(key, res, registered, replay));
      }
    }
  }
  return 0;
}

static int32_t streamCollectUidGroups(SStreamTriggerReaderInfo *reader, int64_t uid, SVTableResolveResult *res,
                                      SArray *tables) {
  int32_t       code = 0;
  SArray      **values = NULL;
  SStreamPartitionInputs *saved = NULL;
  STableKeyInfo table = {.uid = uid};
  uint32_t                registration = 0;
  taosRLockLatch(&reader->lock);
  if (reader->isRollupReader) {
    if (reader->tableList.rollupPaths) {
      void *path = taosHashGet(reader->tableList.rollupPaths, &uid, sizeof(uid));
      if (!path) {
        res->skipGroupMapping = true;
        goto unlock;  // retired during resolution
      }
      SColumnNode *col = (SColumnNode *)nodesListGetNode(reader->pRollupTagCols, 0);
      STagValue  **value = tSimpleHashGet(res->tagMap, &col->colId, sizeof(col->colId));
      if (!value || !*value || taosHashGetValueSize(path) != (*value)->nLen ||
          ((*value)->nLen && (!(*value)->pData || (*value)->type != col->node.resType.type ||
                              memcmp(path, (*value)->pData, (*value)->nLen) != 0))) {
        code = TSDB_CODE_STREAM_VTB_TAG_CHANGED;
        goto unlock;
      }
    }
    SArray **entries = taosHashGet(reader->tableList.uIdMap, &uid, sizeof(uid));
    if (res->skipGroupMapping && entries) {
      code = TSDB_CODE_STREAM_VTB_TAG_CHANGED;
      goto unlock;
    }
    if (!entries) res->skipGroupMapping = true;
    if (tables) {
      for (int32_t i = 0; entries && i < taosArrayGetSize(*entries); ++i) {
        SStreamTableMapElement *entry = taosArrayGet(*entries, i);
        if (!entry->table || entry->table->markedDeleted) continue;
        table.groupId = entry->table->groupId;
        if (!taosArrayPush(tables, &table)) {
          code = terrno;
          goto unlock;
        }
      }
    }
  } else {
    SStreamTableMapElement *entry = taosHashGet(reader->tableList.uIdMap, &uid, sizeof(uid));
    table.groupId = entry ? entry->table->groupId : (uint64_t)-1;
    if (!entry) goto unlock;
    registration = (uint32_t)entry->index + 1;
    if (reader->requireLocalVtableRefs && reader->partitionCols) {
      values = taosHashAcquire(reader->groupIdMap, &table.groupId, sizeof(table.groupId));
      if (reader->tableList.partitionInputs) {
        saved = taosHashAcquire(reader->tableList.partitionInputs, &uid, sizeof(uid));
        if (!saved) {
          // A DROP retains the historical entry but releases its live expression inputs.
          table.groupId = (uint64_t)-1;
          res->skipGroupMapping = true;
        }
      }
    }
  }

unlock:
  taosRUnLockLatch(&reader->lock);
  // The hash references pin inputs and results from the same registration during a WAL update.
  if (!code && reader->requireLocalVtableRefs && !reader->isRollupReader && table.groupId != (uint64_t)-1) {
    if (!values || !streamGroupInputsMatchCache(reader, uid, registration, res)) {
      SPartitionSampleReplay replay = {.saved = saved};
      code = streamValidatePartition(reader->partitionCols, values ? *values : NULL, &replay, res);
      finishPartitionCallUpdates(&replay, code == 0);
    }
    if (!code) res->validatedPartitionSlot = registration;
  }
  if (!code && !reader->isRollupReader && table.groupId != (uint64_t)-1 && tables && !taosArrayPush(tables, &table)) {
    code = terrno;
  }
  if (saved) taosHashRelease(reader->tableList.partitionInputs, saved);
  if (values) taosHashRelease(reader->groupIdMap, values);
  return code;
}

int32_t streamCollectVTableGroups(SStreamTriggerReaderInfo *reader, SArray *uids, SSHashObj *uid2Result,
                                  SArray *tables) {
  if (uids) {
    for (int32_t i = 0; i < taosArrayGetSize(uids); ++i) {
      int64_t                uid = *(int64_t *)taosArrayGet(uids, i);
      SVTableResolveResult **res = tSimpleHashGet(uid2Result, &uid, sizeof(uid));
      if (res && *res) TAOS_CHECK_RETURN(streamCollectUidGroups(reader, uid, *res, tables));
    }
  } else {
    void   *iter = NULL;
    int32_t slot = 0;
    while ((iter = tSimpleHashIterate(uid2Result, iter, &slot))) {
      int64_t               uid = *(int64_t *)tSimpleHashGetKey(iter, NULL);
      SVTableResolveResult *res = *(SVTableResolveResult **)iter;
      TAOS_CHECK_RETURN(streamCollectUidGroups(reader, uid, res, tables));
      // Full pulls transfer this hash as-is. Rechecks evict any previous mapping for an absent result.
      if (res->skipGroupMapping)
        TAOS_CHECK_RETURN(tSimpleHashIterateRemove(uid2Result, &uid, sizeof(uid), &iter, &slot));
    }
  }
  return 0;
}

// Phase 3 per-uid body of streamMaybeRecheckVTableCache: diff the freshly
// resolved newRes against the cached oldRes for one uid. The caller has already
// completed the whole-slice physical-transition precheck; on tag change return
// TSDB_CODE_STREAM_VTB_TAG_CHANGED so the caller bails out of the loop; on
// col change append uid to changedUids; otherwise replace the cache entry
// with newRes (ownership transferred from uid2Result).
//
// Must be called with pCache->lock held in write mode (caller's responsibility).
static int32_t streamRecheckDiffAndApplyOneUid(SVnode *pVnode, SStreamTriggerReaderInfo *pInfo, int64_t uid,
                                               SSHashObj *uid2Result, SArray *changedUids) {
  SStreamVTableInfoCache *pCache = pInfo->vtbCache;
  SVTableResolveResult **ppNew = (SVTableResolveResult **)tSimpleHashGet(uid2Result, &uid, sizeof(uid));
  SVTableResolveResult **ppOld = (SVTableResolveResult **)tSimpleHashGet(pCache->uid2Result, &uid, sizeof(uid));
  SVTableResolveResult  *newRes = (ppNew == NULL) ? NULL : *ppNew;
  SVTableResolveResult  *oldRes = (ppOld == NULL) ? NULL : *ppOld;

  // A dropped vtable or a ROLLUP child with no registered prefix has no column mapping.
  if (newRes == NULL) {
    if (oldRes != NULL) {
      stDebug("vgId:%d %s uid dropped: uid=%" PRId64, TD_VID(pVnode), __func__, uid);
      int32_t rc = tSimpleHashRemove(pCache->uid2Result, &uid, sizeof(uid));
      if (rc != 0) {
        stWarn("vgId:%d %s remove uid=%" PRId64 " from cache failed: 0x%x",
               TD_VID(pVnode), __func__, uid, rc);
      }
    }
    return 0;
  }

  // Fast path: both old and new resolve results point to the exact same
  // immutable shared colMap/tagMap payload, so neither columns nor tags changed.
  bool sameSharedPayload = (oldRes != NULL && oldRes->pShared != NULL && oldRes->pShared == newRes->pShared);

  // Only a partition-tag value change invalidates the stream's group assignment.
  // TIME_ALIGN also resolves tags in filters and projections to validate their source locality.
  if (!sameSharedPayload && !pInfo->requireLocalVtableRefs && oldRes && oldRes->tagMap) {
    SNode *key = NULL;
    FOREACH(key, pInfo->partitionCols) {
      if (nodeType(key) != QUERY_NODE_COLUMN || ((SColumnNode *)key)->colType != COLUMN_TYPE_TAG) continue;
      col_id_t    cid = ((SColumnNode *)key)->colId;
      STagValue **old = tSimpleHashGet(oldRes->tagMap, &cid, sizeof(cid));
      STagValue **next = tSimpleHashGet(newRes->tagMap, &cid, sizeof(cid));
      if (old && !tagValueEqual(*old, next ? *next : NULL)) return TSDB_CODE_STREAM_VTB_TAG_CHANGED;
    }
  }

  // Col diff -- collect uids that need re-publication.
  // A timestamp-only scan also depends on newly added visible columns.
  bool colChanged = !sameSharedPayload && pInfo->requireLocalVtableRefs && pCache->reqColCids == NULL &&
                    oldRes != NULL && tSimpleHashGetSize(oldRes->colMap) != tSimpleHashGetSize(newRes->colMap);
  if (!sameSharedPayload && !colChanged && oldRes != NULL && oldRes->colMap != NULL) {
    void *it2 = NULL; int32_t i2 = 0;
    while ((it2 = tSimpleHashIterate(oldRes->colMap, it2, &i2)) != NULL) {
      col_id_t          cid  = *(col_id_t *)tSimpleHashGetKey(it2, NULL);
      SColResolveItem  *oldI = *(SColResolveItem **)it2;
      SColResolveItem **ppNewI = (newRes->colMap == NULL) ? NULL :
                                 (SColResolveItem **)tSimpleHashGet(newRes->colMap, &cid, sizeof(cid));
      SColResolveItem  *newI   = (ppNewI == NULL) ? NULL : *ppNewI;
      if (!streamColResolveItemEqual(oldI, newI)) {
        stDebug("vgId:%d %s column reference changed: uid=%" PRId64 " cid=%d", TD_VID(pVnode), __func__,
                uid, (int32_t)cid);
        colChanged = true;
        break;
      }
    }
  }
  if (colChanged) {
    if (taosArrayPush(changedUids, &uid) == NULL) return terrno;
  }

  // Replace cache entry with the freshly resolved result; transfer ownership.
  if (tSimpleHashPut(pCache->uid2Result, &uid, sizeof(uid), &newRes, POINTER_BYTES) != 0) {
    return terrno;
  }

  streamVTableResolveResultDestroy(&oldRes);
  *ppNew = NULL;
  return 0;
}

static int32_t streamResolveVTableRefs(SVnode *pVnode, SStreamVTableInfoCache *pCache,
                                       SStreamTriggerReaderInfo *pReaderInfo, int64_t ver, SArray *vtbUids,
                                       SArray *virtColCids, SArray *virtTagCids, SSHashObj **ppUid2Result,
                                       int32_t *pItemErr, int64_t txnId, bool requireLocal, bool groupScan,
                                       SSHashObj **missingCandidates, SStreamVTableResolveFailureSet **ppFailures);

void streamVtResolveSampleGen(SVnode *pVnode, const SStreamTriggerReaderInfo *pReader, int64_t *pSuid,
                              int64_t *pVtableGen, int64_t *pGenFloor, int64_t (**ppGetRegGen)(void *, int64_t)) {
  if (pSuid) *pSuid = 0;
  if (pVtableGen) *pVtableGen = 0;
  if (pGenFloor) *pGenFloor = 0;
  if (ppGetRegGen) *ppGetRegGen = NULL;
  if (!tsStreamVtResolveShare || tsStreamVtResolveShareSize <= 0) {
    // Dynamic disable must not leave registry references behind even when the
    // caller has no suid/generation to sample.
    stStreamVtResolveCacheReleaseWhenDisabled();
    return;
  }
  if (pVnode == NULL || pReader == NULL || pVnode->pMeta == NULL) {
    return;
  }

  const SStoreMeta *pMetaFn = &pReader->storageApi.metaFn;
  if (pReader->suid != 0) {
    int64_t suid = (int64_t)pReader->suid;
    if (pSuid) *pSuid = suid;
    if (pMetaFn->getVtableSuidGen != NULL) {
      int64_t gen = pMetaFn->getVtableSuidGen(pVnode, suid);
      if (pVtableGen) *pVtableGen = gen;
      if (pGenFloor) {
        *pGenFloor = pMetaFn->getVtableGenForAll != NULL
                         ? pMetaFn->getVtableGenForAll(pVnode)
                         : (pVnode->pMeta != NULL ? metaGetVtableGenForAllFromVnode(pVnode) : 0);
      }
      if (ppGetRegGen) *ppGetRegGen = pMetaFn->getRegisteredVtableSuidGen;
    } else if (pMetaFn->getVtableGen != NULL) {
      int64_t gen = pMetaFn->getVtableGen(pVnode);
      if (pVtableGen) *pVtableGen = gen;
      if (pGenFloor) {
        *pGenFloor = pMetaFn->getVtableGenForAll != NULL
                         ? pMetaFn->getVtableGenForAll(pVnode)
                         : (pVnode->pMeta != NULL ? metaGetVtableGenForAllFromVnode(pVnode) : 0);
      }
    } else if (pVnode->pMeta != NULL) {
      int64_t gen = metaGetVtableSuidGen(pVnode->pMeta, suid);
      if (pVtableGen) *pVtableGen = gen;
      if (pGenFloor) *pGenFloor = metaGetVtableGenForAllFromVnode(pVnode);
      if (ppGetRegGen) *ppGetRegGen = metaGetRegisteredVtableSuidGenFromVnode;
    }
  } else if (pReader->uid != 0) {
    if (pSuid) *pSuid = (int64_t)pReader->uid;
    int64_t gen = 0;
    if (pMetaFn->getVtableGen != NULL) {
      gen = pMetaFn->getVtableGen(pVnode);
    } else if (pVnode->pMeta != NULL) {
      gen = metaGetVtableGen(pVnode->pMeta);
    }
    if (pVtableGen) *pVtableGen = gen;
    if (pGenFloor) {
      // Keep the per-vgId floor in the same dimension as the virtual super
      // table path (vtableGenForAll), never the raw vtableGen high-water mark:
      // a single-table reader must not raise the floor above another reader's
      // registered generation and evict that reader's groups.
      int64_t floor = 0;
      if (pMetaFn->getVtableGenForAll != NULL) {
        floor = pMetaFn->getVtableGenForAll(pVnode);
      } else if (pVnode->pMeta != NULL) {
        floor = metaGetVtableGenForAllFromVnode(pVnode);
      }
      *pGenFloor = floor;
    }
  }
}

void streamVtResolveShareUidMap(SVnode *pVnode, const SStreamTriggerReaderInfo *pReader, int64_t suid,
                                int64_t vtableGen, int64_t genFloor, int64_t (*getRegGen)(void *, int64_t),
                                const SArray *reqColCids, const SArray *reqTagCids, SSHashObj *uid2Result) {
  if (!tsStreamVtResolveShare || tsStreamVtResolveShareSize <= 0) {
    stStreamVtResolveCacheReleaseWhenDisabled();
    return;
  }
  if (pVnode == NULL || pReader == NULL || suid == 0 || vtableGen <= 0 || uid2Result == NULL) {
    return;
  }

  uint64_t tagFp[2] = {0, 0};
  if (pReader->tagFilterFingerprintValid) {
    tagFp[0] = pReader->tagFilterFingerprint[0];
    tagFp[1] = pReader->tagFilterFingerprint[1];
  } else {
    stStreamVtResolveComputeTagFilterFingerprint(pReader->pTagCond, pReader->pTagIndexCond, tagFp);
  }

  bool     includeOwn = pReader->tableType != TSDB_SUPER_TABLE;
  uint64_t reqFp[2] = {0, 0};
  stStreamVtResolveComputeRequestFingerprint(tagFp, reqColCids, reqTagCids, includeOwn, pReader->requireLocalVtableRefs,
                                             reqFp);

  int32_t vgId = TD_VID(pVnode);
  int32_t sharedCnt = 0;
  int32_t totalCnt = 0;
  void   *iter = NULL;
  int32_t slot = 0;
  while ((iter = tSimpleHashIterate(uid2Result, iter, &slot)) != NULL) {
    int64_t               uid = *(int64_t *)tSimpleHashGetKey(iter, NULL);
    SVTableResolveResult *pRes = *(SVTableResolveResult **)iter;
    if (pRes == NULL || pRes->skipGroupMapping) continue;
    ++totalCnt;
    if (stStreamVtResolveCacheInternChecked(vgId, suid, reqFp, vtableGen, genFloor, uid, pRes, pVnode, getRegGen)) {
      ++sharedCnt;
    }
  }

  if (totalCnt > 0) {
    SStreamVtResolveShareStats stats = {0};
    stStreamVtResolveCacheGetStats(&stats);
    stDebug("vgId:%d vt_resolve_share suid:%" PRId64 " gen:%" PRId64 " uids:%d/%d sharedBytes:%" PRId64
            " budget:%" PRId64 " entries:%" PRId64 " hits_incl_recheck:%" PRId64 " misses:%" PRId64
            " evictions:%" PRId64,
            vgId, suid, vtableGen, sharedCnt, totalCnt, stats.totalBytes, stats.budgetBytes, stats.entryCount,
            stats.hits, stats.misses, stats.evictions);
  }
}

int32_t streamMaybeRecheckVTableCache(SVnode *pVnode, SStreamTriggerReaderInfo *pInfo,
                                             int64_t walVer, SSTriggerWalNewRsp *pRsp) {
  if (pInfo == NULL || pInfo->vtbCache == NULL || !pInfo->vtbCache->valid) {
    return 0;
  }
  SStreamVTableInfoCache *pCache = pInfo->vtbCache;
  // Throttle check is done under lock in streamRecheckTakeSlice (Phase 1).

  int32_t    code         = 0;
  SArray    *sliceUids    = NULL;
  SArray    *reqColCids   = NULL;
  SArray    *reqTagCids   = NULL;
  SArray    *changedUids  = NULL;
  SSHashObj *missingCandidates = NULL;
  SSHashObj *uid2Result   = NULL;
  SStreamVTableResolveFailureSet *failures = NULL;
  int32_t    begin = 0, end = 0, total = 0;
  int64_t    genFloor = 0;
  int64_t    shareSuid = 0, shareGen = 0, shareFloor = 0;
  int64_t  (*shareGetRegGen)(void *, int64_t) = NULL;

  // ---- Phase 1: snapshot under lock ----
  code = streamRecheckTakeSlice(pVnode, pCache, pInfo, &sliceUids, &reqColCids, &reqTagCids,
                                &begin, &end, &total, &genFloor);
  if (code != 0) goto _cleanup;
  if (sliceUids == NULL) return 0;  // throttled or empty cache

  stDebug("vgId:%d %s walVer=%" PRId64 " total=%d slice=[%d,%d)",
          TD_VID(pVnode), __func__, walVer, total, begin, end);

  // Sample vtable generation before resolving so any concurrent DDL invalidates
  // the in-flight intern instead of publishing stale mappings.
  streamVtResolveSampleGen(pVnode, pInfo, &shareSuid, &shareGen, &shareFloor, &shareGetRegGen);

  // ---- Phase 2: resolver round-trip, no lock held ----
  code = streamResolveVTableRefs(pVnode, pCache, pInfo, walVer, sliceUids, reqColCids, reqTagCids, &uid2Result, NULL, 0,
                                 pInfo->requireLocalVtableRefs, true, &missingCandidates, &failures);
  if (code == TSDB_CODE_SUCCESS) {
    code = streamRestoreUnresolvedBindings(pCache, uid2Result, failures);
    if (code != TSDB_CODE_SUCCESS) goto _cleanup;
  }
  if (!code && pInfo->requireLocalVtableRefs && (pInfo->pRollupTagCols || pInfo->partitionCols)) {
    code = streamCollectVTableGroups(pInfo, NULL, uid2Result, NULL);
  }
  if (code != 0) {
    if (failures != NULL || code == TSDB_CODE_STREAM_VTB_TAG_CHANGED ||
        code == TSDB_CODE_STREAM_VTB_REF_TABLE_NOT_EXIST ||
        code == TSDB_CODE_STREAM_VTB_REF_COL_NOT_EXIST) {
      int32_t redeploy =
          streamCacheCheckPhysicalRedeploy(pInfo, reqColCids, uid2Result, failures, missingCandidates);
      if (redeploy != TSDB_CODE_SUCCESS) code = redeploy;
    }
    if (pInfo->requireLocalVtableRefs && code != TSDB_CODE_STREAM_VTABLE_NEED_REDEPLOY) {
      // A retry must validate the failed slice before a WAL pull can advance on the old mapping.
      taosWLockLatch(&pCache->lock);
      pCache->sliceCursor = begin;
      pCache->lastCheckMs = 0;
      taosWUnLockLatch(&pCache->lock);
    }
    goto _cleanup;
  }

  // Intern resolved colMap/tagMap payloads outside pCache->lock and pInfo->lock.
  streamVtResolveShareUidMap(pVnode, pInfo, shareSuid, shareGen, shareFloor, shareGetRegGen, reqColCids, reqTagCids,
                             uid2Result);

  changedUids = taosArrayInit(0, sizeof(int64_t));
  if (changedUids == NULL) { code = terrno; goto _cleanup; }

  // ---- Phase 3: diff + apply under lock ----
  taosWLockLatch(&pCache->lock);
  if (pCache->terminalError != TSDB_CODE_SUCCESS) {
    code = pCache->terminalError;
    taosWUnLockLatch(&pCache->lock);
    goto _cleanup;
  }
  if (pInfo->tableList.rollupPaths || pInfo->tableList.partitionInputs ||
      (!pInfo->isRollupReader && pInfo->tableList.uIdMap != NULL)) {
    taosRLockLatch(&pInfo->lock);
    code = streamDiscardRetiredGroupResults(pInfo, uid2Result);
    taosRUnLockLatch(&pInfo->lock);
  }
  if (!code) {
    code =
        streamCacheCheckPhysicalRedeployLocked(pInfo, pCache, reqColCids, uid2Result, failures, missingCandidates);
  }
  for (int32_t i = 0; !code && i < (int32_t)taosArrayGetSize(sliceUids); ++i) {
    int64_t uid = *(int64_t *)taosArrayGet(sliceUids, i);
    if (tSimpleHashGet(missingCandidates, &uid, sizeof(uid))) {
      // A new registration may already have published a mapping after the root lookup.
      taosRLockLatch(&pInfo->lock);
      (void)streamCacheEvictInactiveGroup(pInfo, uid);
      taosRUnLockLatch(&pInfo->lock);
      continue;
    }
    code = streamRecheckDiffAndApplyOneUid(pVnode, pInfo, uid, uid2Result, changedUids);
  }
  if (code == TSDB_CODE_STREAM_VTABLE_NEED_REDEPLOY) pCache->terminalError = code;
  if (code == TSDB_CODE_SUCCESS) pCache->genFloorSeen = genFloor;
  pCache->lastCheckMs = taosGetTimestampMs();
  taosWUnLockLatch(&pCache->lock);

_cleanup:
  tSimpleHashCleanup(uid2Result);
  tSimpleHashCleanup(missingCandidates);
  streamDestroyResolveFailureSet(failures);
  taosArrayDestroy(sliceUids);
  taosArrayDestroy(reqColCids);
  taosArrayDestroy(reqTagCids);

  if (code == TSDB_CODE_STREAM_VTB_TAG_CHANGED) {
    stWarn("vgId:%d %s tag changed, abort fast walVer=%" PRId64, TD_VID(pVnode), __func__, walVer);
    taosArrayDestroy(changedUids);
    return code;
  }
  if (code != 0) {
    stError("vgId:%d %s recheck failed since %s", TD_VID(pVnode), __func__, tstrerror(code));
    taosArrayDestroy(changedUids);
    return code;
  }
  if (pRsp != NULL && changedUids != NULL && taosArrayGetSize(changedUids) > 0) {
    int32_t rc = addUidListToBlock(changedUids, &pRsp->tableBlock, walVer, &pRsp->totalRows,
                                  TABLE_BLOCK_ADD_RECHECK);
    stDebug("vgId:%d %s appended %d changed uids walVer=%" PRId64, TD_VID(pVnode), __func__,
            (int32_t)taosArrayGetSize(changedUids), walVer);
    if (rc != 0) { taosArrayDestroy(changedUids); return rc; }
  }
  taosArrayDestroy(changedUids);
  return 0;
}

// ---------------------------------------------------------------------------
// Block C: vtable chain resolution
//
// This block has THREE sub-sections that should be kept distinct. Do NOT call
// internal helpers across sub-section boundaries; the only legal entry points
// across sub-sections are the public top-level functions listed below.
//
//   C1 (server)   - TDMT_VND_VTABLE_REF_RESOLVE single-hop server handler.
//                   Public entry: vnodeProcessVTableRefResolveReq.
//                   Statics:      vnodeFindVTableColRef, vnodeResolveTableGroup,
//                                 vnodeResolveOneHop (also reused by C2 local fast-path),
//                                 vnodeFillTagValueFromEntry.
//
//   C2 (driver)   - multi-hop client driver: fans out per-vgId RPCs, walks the
//                   chain, integrates with reader tblRefCache / dbVgInfo cache.
//                   Public entry: streamResolveVTableRefChain.
//
//   C3 (executor) - vchild-tag chain helper used by executor tag-ref scans.
//                   Public entry: vnodeResolveVTableTagChain.
//
// If a new RPC type is added in the future, prefer splitting C1 / C2 into
// dedicated files (vnodeStreamVTableRpc.c / vnodeStreamVTableDriver.c) over
// growing this file further.
// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// C1: single-hop RPC server (TDMT_VND_VTABLE_REF_RESOLVE)
// ---------------------------------------------------------------------------

// ============================================================================
// TDMT_VND_VTABLE_REF_RESOLVE  -  single-hop chain resolver for vtable references.
//
// Caller (driver A in stream-trigger reader info path) groups per-batch refs by
// vgId and sends one request per vgId. Each item carries (kind, refDb, refTbl,
// refCol). For every item we do exactly ONE hop:
//   - table not on this vnode               -> r.code = STREAM_VTB_REF_TABLE_NOT_EXIST
//   - column/tag name not found             -> r.code = STREAM_VTB_REF_COL_NOT_EXIST
//   - vtable + COL + hasRef                 -> r.terminated = false, r.nextRef = stored ref
//   - vtable + COL + !hasRef                -> r.terminated = true,  r.nextRef.hasRef = false
//                                              (terminal triple is meaningless; signals NULL value)
//   - vtable + TAG + hasRef                 -> r.terminated = false, r.nextRef = stored ref
//   - vchild + TAG + !hasRef                -> r.terminated = true,  r.nextRef.hasRef = false,
//                                              r.tagType/tagLen/tagData filled from local STag
//   - vnormal+ TAG + !hasRef                -> r.code = STREAM_VTB_REF_COL_NOT_EXIST
//                                              (normal vtable has no tag concept)
//   - physical table  + COL kind            -> r.terminated = true,  r.nextRef = current triple
//   - child table     + TAG kind            -> r.terminated = true,  r.tagType/tagLen/tagData filled
//   - normal table    + TAG kind            -> r.code = STREAM_VTB_REF_COL_NOT_EXIST
// Per-item errors never abort the batch  -  they are reported in r.code.
// ============================================================================

// Read one TAG constant out of a metadata entry. The tag is looked up by colId
// (preferred when > 0) or by colName; on-disk SColRef does not persist colName, so
// callers holding only a SColRef entry must pass the cid.
// Tag storage depends on the table type, and both kinds of table are legal tag-ref
// sources (see checkTagRef):
//   - child / virtual child: inherited tags are declared on the parent stable, a
//     virtual child may add owned tags, and the values sit in the child's shared
//     ctbEntry.pTags blob;
//   - normal / virtual normal: the table keeps its own tag schema in
//     ntbEntry.schemaTag and its values in ntbEntry.pTags.
//   pVnode      : owning vnode
//   pEntry      : decoded entry, one of CHILD/VIRTUAL_CHILD/NORMAL/VIRTUAL_NORMAL
//   tagColName  : inherited or owned tag name (used when tagColId <= 0)
// Outputs:
//   *outType    : tag SDataType
//   *outLen     : payload length; 0 when the tag is absent on this table
//   *outData    : newly allocated buffer (caller frees); NULL when *outLen==0
// Returns:
//   0                                          success (incl. "tag absent")
//   TSDB_CODE_STREAM_VTB_REF_TABLE_NOT_EXIST   parent stable not present on this vnode
//   TSDB_CODE_STREAM_VTB_REF_COL_NOT_EXIST     tag not in the table's visible schema
//   terrno                                     OOM
static int32_t streamReadTableTagConstValueImpl(SVnode *pVnode, const SMetaEntry *pEntry,
                                                col_id_t tagColId, const char *tagColName,
                                                int64_t txnId, int8_t *outType, int32_t *outLen,
                                                char **outData) {
  SMetaReader           stb        = {0};
  bool                  inited     = false;
  int32_t               code       = 0;
  const SSchemaWrapper *pSW        = NULL;
  uint8_t              *pTagValues = NULL;
  *outType = 0;
  *outLen  = 0;
  *outData = NULL;

  if (pEntry->type == TSDB_CHILD_TABLE || pEntry->type == TSDB_VIRTUAL_CHILD_TABLE) {
    metaReaderDoInit(&stb, pVnode->pMeta, META_READER_LOCK, txnId);
    inited = true;
    if (metaReaderGetTableEntryByUid(&stb, pEntry->ctbEntry.suid) != 0) {
      code = TSDB_CODE_STREAM_VTB_REF_TABLE_NOT_EXIST;
      goto _end;
    }
    pSW        = &stb.me.stbEntry.schemaTag;
    pTagValues = pEntry->ctbEntry.pTags;
  } else if (pEntry->type == TSDB_NORMAL_TABLE || pEntry->type == TSDB_VIRTUAL_NORMAL_TABLE) {
    pSW        = &pEntry->ntbEntry.schemaTag;
    pTagValues = pEntry->ntbEntry.pTags;
  } else {
    // Super tables and system entries carry no addressable tag value of their own.
    code = TSDB_CODE_STREAM_VTB_REF_COL_NOT_EXIST;
    goto _end;
  }

  const SSchema *pTagSchema = NULL;
  for (int32_t i = 0; i < pSW->nCols; ++i) {
    if (tagColId > 0) {
      if (pSW->pSchema[i].colId == tagColId) {
        pTagSchema = &pSW->pSchema[i];
        break;
      }
    } else if (tagColName != NULL &&
               strncmp(pSW->pSchema[i].name, tagColName, TSDB_COL_NAME_LEN) == 0) {
      pTagSchema = &pSW->pSchema[i];
      break;
    }
  }
  if (pTagSchema == NULL && pEntry->type == TSDB_VIRTUAL_CHILD_TABLE) {
    for (int32_t i = 0; i < pEntry->own.nOwnTags; ++i) {
      SSchema *pOwn = &pEntry->own.pOwnTagSchemas[i];
      if (tagColId > 0 ? pOwn->colId == tagColId
                       : (tagColName != NULL && strncmp(pOwn->name, tagColName, TSDB_COL_NAME_LEN) == 0)) {
        pTagSchema = pOwn;
        break;
      }
    }
  }
  if (pTagSchema == NULL) {
    code = TSDB_CODE_STREAM_VTB_REF_COL_NOT_EXIST;
    goto _end;
  }

  *outType = pTagSchema->type;

  STag   *pTag  = (STag *)pTagValues;
  if (pTagSchema->type == TSDB_DATA_TYPE_JSON) {
    // A JSON tag occupies the whole STag. Its entries are keyed by JSON member name.
    if (pTag != NULL && tTagIsJson(pTag) && !tTagIsJsonNull(pTag)) {
      *outLen = pTag->len;
      *outData = taosMemoryMalloc(*outLen);
      if (*outData == NULL) {
        code = terrno;
      } else {
        memcpy(*outData, pTag, *outLen);
      }
    }
    goto _end;
  }
  STagVal tv    = {.cid = pTagSchema->colId, .type = pTagSchema->type};
  bool    found = (pTag != NULL) && tTagGet(pTag, &tv);
  if (!found) {
    // tag has no value on this table: outLen=0 / outData=NULL
    goto _end;
  }

  if (IS_VAR_DATA_TYPE(pTagSchema->type)) {
    *outLen = (int32_t)tv.nData;
    // A present empty string still needs a buffer: NULL means SQL NULL.
    *outData = taosMemoryCalloc(1, *outLen > 0 ? *outLen : 1);
    if (*outData == NULL) {
      code = terrno;
      goto _end;
    }
    if (*outLen > 0) {
      memcpy(*outData, tv.pData, *outLen);
    }
  } else {
    *outLen  = (int32_t)tDataTypes[pTagSchema->type].bytes;
    *outData = taosMemoryMalloc(*outLen);
    if (*outData == NULL) { code = terrno; goto _end; }
    memcpy(*outData, &tv.i64, *outLen);
  }

_end:
  if (inited) metaReaderClear(&stb);
  return code;
}

// Look up by name (used by request-driven path where wire holds refColName).
// txnId comes from the resolve request: it keeps entries created by the
// caller's in-flight metadata transaction visible on this vnode.
static int32_t streamReadTableTagConstValue(SVnode *pVnode, const SMetaEntry *pEntry,
                                            const char *tagColName, int64_t txnId, int8_t *outType,
                                            int32_t *outLen, char **outData) {
  return streamReadTableTagConstValueImpl(pVnode, pEntry, 0, tagColName, txnId,
                                          outType, outLen, outData);
}

// Look up by cid (used by local seed where SColRef.colName is not persisted).
static int32_t streamReadTableTagConstValueByCid(SVnode *pVnode, const SMetaEntry *pEntry,
                                                 col_id_t tagColId, int64_t txnId, int8_t *outType,
                                                 int32_t *outLen, char **outData) {
  return streamReadTableTagConstValueImpl(pVnode, pEntry, tagColId, NULL, txnId,
                                          outType, outLen, outData);
}

static int32_t vnodeFillTagValueFromEntry(SVnode *pVnode, const SMetaEntry *pEntry,
                                          const char *tagColName, int64_t txnId,
                                          SVTableRefResolveRspItem *r) {
  r->terminated = true;
  int32_t code = streamReadTableTagConstValue(pVnode, pEntry, tagColName, txnId,
                                              &r->tagType, &r->tagLen, &r->tagData);
  vDebug("vgId:%d %s tag=%s code=0x%x type=%d len=%d", TD_VID(pVnode), __func__, tagColName, code,
         r->tagType, r->tagLen);
  if (code == TSDB_CODE_STREAM_VTB_REF_TABLE_NOT_EXIST ||
      code == TSDB_CODE_STREAM_VTB_REF_COL_NOT_EXIST) {
    // per-item soft error: surface via r->code, do not abort the batch.
    r->code = code;
    return 0;
  }
  return code;
}

// Lookup the SColRef on a vtable for (kind, colName), returning a pointer into
// the vtable's pColRef/pTagRef array (or NULL when the column name is not in
// the schema  -  this is a per-item soft miss, not a function error).
//
// For VIRTUAL_CHILD_TABLE the parent stable's schema is needed to translate
// colName -> cid. If the caller has already opened the parent stable entry
// (e.g. to share it across multiple columns of the same vchild), it can pass
// pStbEntry to avoid the extra meta read; otherwise pass NULL and the helper
// will open & close a temporary reader internally.
//
// Returns: 0 on success (*ppFoundRef set, may be NULL).
//          The mapped parent stable lookup error when pStbEntry==NULL and the
//          parent stable cannot be opened  -  the caller should surface this
//          via the per-item rsp.code.
static int32_t streamMapRefTableLookupError(int32_t code);

static int32_t vnodeFindVTableColRef(SVnode *pVnode, const SMetaEntry *pVtbEntry,
                                     const SMetaEntry *pStbEntry, EStreamVRefKind kind,
                                     const char *colName, int64_t txnId, SColRef **ppFoundRef) {
  *ppFoundRef = NULL;
  if (pVtbEntry->type != TSDB_VIRTUAL_NORMAL_TABLE &&
      pVtbEntry->type != TSDB_VIRTUAL_CHILD_TABLE) {
    return 0;
  }

  // A referenced child exposes its own columns regardless of the root source.
  if (kind == STREAM_VREF_KIND_COL && pVtbEntry->type == TSDB_VIRTUAL_CHILD_TABLE) {
    for (int32_t i = 0; i < pVtbEntry->own.nOwnCols; ++i) {
      if (strncmp(pVtbEntry->own.pOwnColSchemas[i].name, colName, TSDB_COL_NAME_LEN) == 0) {
        *ppFoundRef = &pVtbEntry->own.pOwnColRefs[i];
        return 0;
      }
    }
  }

  const SColRefWrapper *pWrap = &pVtbEntry->colRef;
  SColRef              *pArr  = (kind == STREAM_VREF_KIND_TAG) ? pWrap->pTagRef : pWrap->pColRef;
  int32_t               nArr  = (kind == STREAM_VREF_KIND_TAG) ? pWrap->nTagRefs : pWrap->nCols;

  SMetaReader           tmpStb    = {0};
  bool                  tmpInited = false;
  const SSchemaWrapper *pSW       = NULL;

  if (pVtbEntry->type == TSDB_VIRTUAL_NORMAL_TABLE) {
    // Normal vtable: own schema lives on the vtable entry itself. A TAG ref that
    // names such a table points at its table-level TAG, so translate the name
    // against the tag schema instead of the row schema.
    pSW = (kind == STREAM_VREF_KIND_TAG) ? &pVtbEntry->ntbEntry.schemaTag
                                         : &pVtbEntry->ntbEntry.schemaRow;
  } else if (pStbEntry != NULL) {
    // Caller pre-loaded parent stable  -  reuse it.
    pSW = (kind == STREAM_VREF_KIND_TAG) ? &pStbEntry->stbEntry.schemaTag
                                         : &pStbEntry->stbEntry.schemaRow;
  } else {
    // Open parent stable on the fly.
    metaReaderDoInit(&tmpStb, pVnode->pMeta, META_READER_LOCK, txnId);
    int32_t lookupRc = metaReaderGetTableEntryByUid(&tmpStb, pVtbEntry->ctbEntry.suid);
    if (lookupRc != 0) {
      vDebug("vgId:%d %s parent stable not found: suid=%" PRId64, TD_VID(pVnode), __func__,
             pVtbEntry->ctbEntry.suid);
      metaReaderClear(&tmpStb);
      return streamMapRefTableLookupError(lookupRc);
    }
    tmpInited = true;
    pSW = (kind == STREAM_VREF_KIND_TAG) ? &tmpStb.me.stbEntry.schemaTag
                                         : &tmpStb.me.stbEntry.schemaRow;
  }

  // Step 1: resolve colName -> cid using the chosen schema wrapper.
  col_id_t targetCid = 0;
  bool     cidFound  = false;
  for (int32_t k = 0; pSW != NULL && k < pSW->nCols; ++k) {
    if (strncmp(pSW->pSchema[k].name, colName, TSDB_COL_NAME_LEN) == 0) {
      targetCid = pSW->pSchema[k].colId;
      cidFound  = true;
      break;
    }
  }

  if (!cidFound && kind == STREAM_VREF_KIND_TAG && pVtbEntry->type == TSDB_VIRTUAL_CHILD_TABLE) {
    for (int32_t k = 0; k < pVtbEntry->own.nOwnTags; ++k) {
      if (strncmp(pVtbEntry->own.pOwnTagSchemas[k].name, colName, TSDB_COL_NAME_LEN) == 0) {
        targetCid = pVtbEntry->own.pOwnTagSchemas[k].colId;
        cidFound = true;
        break;
      }
    }
  }

  // Step 2: inherited and owned tags share the same ref array, indexed by cid.
  if (cidFound) {
    for (int32_t j = 0; j < nArr && pArr != NULL; ++j) {
      if (pArr[j].id == targetCid) {
        *ppFoundRef = &pArr[j];
        break;
      }
    }
  }

  if (tmpInited) metaReaderClear(&tmpStb);
  return 0;
}

// Fill a SVTableRefResolveRspItem based on the resolved SColRef (or lack thereof).
// Handles all vtable/physical-table x COL/TAG x hasRef/!hasRef combinations in
// one place so that both vnodeResolveTableGroup and vnodeResolveOneHop share the
// same branching logic without duplication.
//
// Parameters:
//   pVnode   - vnode handle (for vnodeFillTagValueFromEntry)
//   pEntry   - the meta entry of the table being resolved
//   pFound   - resolved SColRef, may be NULL (col not found)
//   kind     - STREAM_VREF_KIND_COL or STREAM_VREF_KIND_TAG
//   dbName   - database name for the physical-table terminal triple
//   tableName- table name for the physical-table terminal triple
//   colName  - column name (for tag value lookup)
//   isVtable - whether the table is a virtual table
//   r        - output response item (caller zeroes it before call)
//
// Returns 0 on success, or an error code for fatal failures (e.g. OOM in tag
// fill). Logical resolution errors (col-not-exist etc.) are written into r->code
// and the function still returns 0.
static int32_t vnodeFillResolveRspFromColRef(SVnode *pVnode, const SMetaEntry *pEntry,
                                             SColRef *pFound, int8_t kind,
                                             const char *dbName, const char *tableName,
                                             const char *colName, bool isVtable, int64_t txnId,
                                             SVTableRefResolveRspItem *r) {
  int32_t code = streamValidateVTableColRef(pFound);
  if (code != TSDB_CODE_SUCCESS) return code;
  // Resolve responses own a deep copy so the encoded payload remains valid
  // after the metadata reader releases its source column reference.
  if (pFound != NULL && pFound->tagCondLen > 0) {
    if (pFound->tagCondJson == NULL) return TSDB_CODE_INVALID_MSG;
    // Normalize to the NUL-free length contract used by the direct-reference path
    // (streamCopyColRefTagCond): the resolver may keep nodesNodeToString()'s length, which
    // includes the trailing NUL, and a NUL inside the stored range is later rejected by
    // stStreamExtCanonicalizeJson.
    int32_t tagCondLen = (int32_t)strnlen(pFound->tagCondJson, (size_t)pFound->tagCondLen);
    if (tagCondLen <= 0) return TSDB_CODE_INVALID_MSG;
    r->nextRef.tagCondJson = taosMemoryMalloc((size_t)tagCondLen + 1);
    if (r->nextRef.tagCondJson == NULL) return terrno;
    memcpy(r->nextRef.tagCondJson, pFound->tagCondJson, tagCondLen);
    r->nextRef.tagCondJson[tagCondLen] = '\0';
    r->nextRef.tagCondLen = tagCondLen;
  }
  if (isVtable) {
    if (pFound == NULL) {
      if (kind == STREAM_VREF_KIND_TAG && (pEntry->type == TSDB_VIRTUAL_CHILD_TABLE ||
                                          pEntry->type == TSDB_VIRTUAL_NORMAL_TABLE)) {
        // Owned literal tags need not have an entry in the sparse ref array.
        // The value reader still checks that the requested tag exists.
        r->nextRef.kind = STREAM_VREF_KIND_TAG;
        int32_t rc = vnodeFillTagValueFromEntry(pVnode, pEntry, colName, txnId, r);
        if (rc != 0) r->code = rc;
      } else {
        r->code = TSDB_CODE_STREAM_VTB_REF_COL_NOT_EXIST;
      }
      return 0;
    }
    if (pFound->hasRef) {
      r->terminated     = false;
      r->nextRef.kind   = kind;
      r->nextRef.hasRef = true;
      r->nextRef.refType = pFound->refType;
      tstrncpy(r->nextRef.refSourceName, pFound->refSourceName, TSDB_EXT_SOURCE_NAME_LEN);
      tstrncpy(r->nextRef.refSchemaName, pFound->refSchemaName, TSDB_EXT_SOURCE_SCHEMA_LEN);
      tstrncpy(r->nextRef.refDbName,    pFound->refDbName,    TSDB_DB_NAME_LEN);
      tstrncpy(r->nextRef.refTableName, pFound->refTableName, TSDB_TABLE_NAME_LEN);
      tstrncpy(r->nextRef.refColName,   pFound->refColName,   TSDB_COL_NAME_LEN);
      if (pFound->refType != 0) r->terminated = true;
      return 0;
    }
    // !hasRef
    if (kind == STREAM_VREF_KIND_TAG) {
      if (pEntry->type != TSDB_VIRTUAL_CHILD_TABLE && pEntry->type != TSDB_VIRTUAL_NORMAL_TABLE) {
        r->code = TSDB_CODE_STREAM_VTB_REF_COL_NOT_EXIST;
        return 0;
      }
      r->nextRef.kind            = STREAM_VREF_KIND_TAG;
      r->nextRef.hasRef          = false;
      r->nextRef.refDbName[0]    = '\0';
      r->nextRef.refTableName[0] = '\0';
      r->nextRef.refColName[0]   = '\0';
      int32_t rc = vnodeFillTagValueFromEntry(pVnode, pEntry, colName, txnId, r);
      if (rc != 0) r->code = rc;
      return 0;
    }
    // STREAM_VREF_KIND_COL on vtable with NULL ref: terminal empty
    r->terminated              = true;
    r->nextRef.kind            = STREAM_VREF_KIND_COL;
    r->nextRef.hasRef          = false;
    r->nextRef.refDbName[0]    = '\0';
    r->nextRef.refTableName[0] = '\0';
    r->nextRef.refColName[0]   = '\0';
    return 0;
  }

  // Physical table
  if (kind == STREAM_VREF_KIND_COL) {
    r->physicalUid    = pEntry->uid;
    r->terminated     = true;
    r->nextRef.kind   = STREAM_VREF_KIND_COL;
    r->nextRef.hasRef = true;
    tstrncpy(r->nextRef.refDbName,    dbName,    TSDB_DB_NAME_LEN);
    tstrncpy(r->nextRef.refTableName, tableName, TSDB_TABLE_NAME_LEN);
    tstrncpy(r->nextRef.refColName,   colName,   TSDB_COL_NAME_LEN);
    return 0;
  }

  // TAG on a physical table: a child table carries the value in its tag blob, a
  // normal table keeps its own table-level constant tags on the entry. Both are legal
  // tag-ref sources (checkTagRef accepts them); any other type has no tags at all.
  if (pEntry->type != TSDB_CHILD_TABLE && pEntry->type != TSDB_NORMAL_TABLE) {
    r->code = TSDB_CODE_STREAM_VTB_REF_COL_NOT_EXIST;
    return 0;
  }
  r->nextRef.kind   = STREAM_VREF_KIND_TAG;
  r->nextRef.hasRef = false;
  int32_t rc = vnodeFillTagValueFromEntry(pVnode, pEntry, colName, txnId, r);
  if (rc != 0) r->code = rc;
  return 0;
}

// Batch-resolve multiple columns within the same table. Opens meta once for the
// table, then resolves each (colName, kind) pair against the same metadata.
// Results are appended to pRspItems in the same order as pCols.
static int32_t streamMapRefTableLookupError(int32_t code) {
  if (code == TSDB_CODE_PAR_TABLE_NOT_EXIST || code == TSDB_CODE_TDB_TABLE_NOT_EXIST) {
    return TSDB_CODE_STREAM_VTB_REF_TABLE_NOT_EXIST;
  }
  return code;
}

static int32_t vnodeResolveTableGroup(SVnode *pVnode, const char *dbName, const char *tableName,
                                      SArray *pCols, int64_t txnId, SArray *pRspItems) {
  SMetaReader mr   = {0};
  int32_t     code = 0;
  int32_t     nCols = (pCols != NULL) ? (int32_t)taosArrayGetSize(pCols) : 0;

  vDebug("vgId:%d %s enter: db=%s table=%s nCols=%d txnId:%" PRId64, TD_VID(pVnode), __func__, dbName,
         tableName, nCols, txnId);

  metaReaderDoInit(&mr, pVnode->pMeta, META_READER_LOCK, txnId);
  int32_t lookupRc = metaGetTableEntryByName(&mr, tableName);
  if (lookupRc != 0) {
    int32_t itemCode = streamMapRefTableLookupError(lookupRc);
    vDebug("vgId:%d %s ref table lookup failed: %s code=0x%x", TD_VID(pVnode), __func__, tableName, lookupRc);
    // Preserve real metadata read failures; only confirmed absence maps to the
    // stream-level table-not-exist code used for physical-source loss.
    for (int32_t i = 0; i < nCols; ++i) {
      SVTableRefResolveRspItem r = {0};
      r.code = itemCode;
      if (taosArrayPush(pRspItems, &r) == NULL) { code = terrno; break; }
    }
    metaReaderClear(&mr);
    return code;
  }

  bool isVtable = (mr.me.type == TSDB_VIRTUAL_NORMAL_TABLE || mr.me.type == TSDB_VIRTUAL_CHILD_TABLE);

  // Release mr's meta read lock before opening any further LOCK readers below
  // (stbReader, and the per-column tag-value readers inside vnodeFillResolveRspFromColRef):
  // a nested META_READER_LOCK rdlock deadlocks once a writer is queued on the
  // meta rwlock (glibc blocks new readers behind a pending writer).
  // mr.me stays valid until metaReaderClear.
  metaReaderReleaseLock(&mr);

  // Pre-read parent stable info for virtual child table (shared across all columns)
  SMetaReader stbReader      = {0};
  bool        stbReaderInited = false;
  if (isVtable && mr.me.type == TSDB_VIRTUAL_CHILD_TABLE) {
    metaReaderDoInit(&stbReader, pVnode->pMeta, META_READER_LOCK, txnId);
    int32_t stbLookupRc = metaReaderGetTableEntryByUid(&stbReader, mr.me.ctbEntry.suid);
    if (stbLookupRc != 0) {
      int32_t itemCode = streamMapRefTableLookupError(stbLookupRc);
      // Parent stable lookup failed: all columns fail
      for (int32_t i = 0; i < nCols; ++i) {
        SVTableRefResolveRspItem r = {0};
        r.code = itemCode;
        if (taosArrayPush(pRspItems, &r) == NULL) { code = terrno; break; }
      }
      metaReaderClear(&stbReader);
      metaReaderClear(&mr);
      return code;
    }
    stbReaderInited = true;
    // Same as above: drop the lock before the per-column loop, which opens
    // further LOCK readers via vnodeFillResolveRspFromColRef. stbReader.me
    // stays valid until metaReaderClear.
    metaReaderReleaseLock(&stbReader);
  }

  for (int32_t ci = 0; ci < nCols; ++ci) {
    SVTableRefResolveColSpec *c = taosArrayGet(pCols, ci);
    SVTableRefResolveRspItem  r = {0};

    SColRef *pFound = NULL;
    if (isVtable) {
      (void)vnodeFindVTableColRef(pVnode, &mr.me, stbReaderInited ? &stbReader.me : NULL,
                                  c->kind, c->colName, txnId, &pFound);
    }
    code = vnodeFillResolveRspFromColRef(pVnode, &mr.me, pFound, c->kind,
                                         dbName, tableName, c->colName, isVtable, txnId, &r);
    if (code != 0) {
      taosMemoryFreeClear(r.tagData);
      taosMemoryFreeClear(r.nextRef.tagCondJson);
      break;
    }

    if (taosArrayPush(pRspItems, &r) == NULL) {
      taosMemoryFreeClear(r.tagData);
      taosMemoryFreeClear(r.nextRef.tagCondJson);
      code = terrno;
      break;
    }
  }

  if (stbReaderInited) metaReaderClear(&stbReader);
  metaReaderClear(&mr);
  return code;
}

static int32_t vnodeResolveOneHop(SVnode *pVnode, const SVTableRefResolveItem *q, int64_t txnId,
                                  SVTableRefResolveRspItem *r) {
  SMetaReader mr   = {0};
  int32_t     code = 0;

  vDebug("vgId:%d %s enter: kind=%d ref=%s.%s.%s txnId:%" PRId64, TD_VID(pVnode), __func__, q->kind,
         q->refDbName, q->refTableName, q->refColName, txnId);

  metaReaderDoInit(&mr, pVnode->pMeta, META_READER_LOCK, txnId);
  int32_t lookupRc = metaGetTableEntryByName(&mr, q->refTableName);
  if (lookupRc != 0) {
    r->code = streamMapRefTableLookupError(lookupRc);
    vDebug("vgId:%d %s ref table lookup failed: %s code=0x%x", TD_VID(pVnode), __func__, q->refTableName, lookupRc);
    metaReaderClear(&mr);
    return 0;
  }

  bool isVtable = (mr.me.type == TSDB_VIRTUAL_NORMAL_TABLE || mr.me.type == TSDB_VIRTUAL_CHILD_TABLE);
  vDebug("vgId:%d %s table found: name=%s type=%d isVtable=%d", TD_VID(pVnode), __func__,
         q->refTableName, mr.me.type, isVtable);

  // Release mr's meta read lock before the nested LOCK readers opened by
  // vnodeFindVTableColRef (tmpStb) and vnodeFillResolveRspFromColRef
  // (streamReadTableTagConstValueImpl): a nested rdlock deadlocks once a writer
  // is queued on the meta rwlock. mr.me stays valid until metaReaderClear.
  metaReaderReleaseLock(&mr);

  if (isVtable) {
    // Lookup the SColRef via shared helper. Pass NULL for pStbEntry  -  for
    // single-hop the per-call parent-stable open cost is acceptable.
    SColRef *pFound = NULL;
    int32_t  rc     = vnodeFindVTableColRef(pVnode, &mr.me, NULL, q->kind, q->refColName, txnId, &pFound);
    if (rc != 0) {
      r->code = rc;
      metaReaderClear(&mr);
      return 0;
    }

    code = vnodeFillResolveRspFromColRef(pVnode, &mr.me, pFound, q->kind,
                                        q->refDbName, q->refTableName, q->refColName,
                                        true, txnId, r);
    metaReaderClear(&mr);
    return code;
  }

  // Physical table
  (void)vnodeFillResolveRspFromColRef(pVnode, &mr.me, NULL, q->kind,
                                      q->refDbName, q->refTableName, q->refColName,
                                      false, txnId, r);
  metaReaderClear(&mr);
  return 0;
}

int32_t vnodeProcessVTableRefResolveReq(SVnode *pVnode, SRpcMsg *pMsg) {
  int32_t              code   = 0;
  int32_t              rspLen = 0;
  void                *pBuf   = NULL;
  SVTableRefResolveReq req    = {0};
  SVTableRefResolveRsp rsp    = {0};
  SRpcMsg              rspMsg = {0};

  vTrace("vgId:%d %s enter: contLen=%d msgType=%d", TD_VID(pVnode), __func__, pMsg->contLen,
         pMsg->msgType);

  if (tDeserializeSVTableRefResolveReq((char *)pMsg->pCont + sizeof(SMsgHead),
                                       pMsg->contLen - (int32_t)sizeof(SMsgHead), &req) < 0) {
    vError("vgId:%d %s deserialize failed", TD_VID(pVnode), __func__);
    code = TSDB_CODE_INVALID_MSG;
    goto _end;
  }

  {
    // Table-grouped format: resolve per-table batch (meta opened once per table)
    int32_t nGroups = (req.groups != NULL) ? (int32_t)taosArrayGetSize(req.groups) : 0;
    // Count total columns across all groups for pre-allocation
    int32_t totalCols = 0;
    for (int32_t i = 0; i < nGroups; ++i) {
      SVTableRefResolveGroupItem *g = taosArrayGet(req.groups, i);
      totalCols += (g->cols != NULL) ? (int32_t)taosArrayGetSize(g->cols) : 0;
    }
    vTrace("vgId:%d %s req: ver=%" PRId64 " txnId:%" PRId64 " groups=%d totalCols=%d",
           TD_VID(pVnode), __func__, req.ver, req.txnId, nGroups, totalCols);

    rsp.items = taosArrayInit(totalCols, sizeof(SVTableRefResolveRspItem));
    if (rsp.items == NULL) { code = terrno; goto _end; }

    for (int32_t i = 0; i < nGroups; ++i) {
      SVTableRefResolveGroupItem *g = taosArrayGet(req.groups, i);
      int32_t rc = vnodeResolveTableGroup(pVnode, g->dbName, g->tableName, g->cols, req.txnId,
                                          rsp.items);
      if (rc != 0) {
        code = rc;
        goto _end;
      }
    }
  }

  rspLen = tSerializeSVTableRefResolveRsp(NULL, 0, &rsp);
  if (rspLen < 0) {
    code = TSDB_CODE_OUT_OF_MEMORY;
    goto _end;
  }
  pBuf = rpcMallocCont(rspLen);
  if (pBuf == NULL) {
    code = terrno;
    goto _end;
  }
  if (tSerializeSVTableRefResolveRsp(pBuf, rspLen, &rsp) < 0) {
    rpcFreeCont(pBuf);
    pBuf = NULL;
    code = TSDB_CODE_OUT_OF_MEMORY;
    goto _end;
  }

_end:
  tFreeSVTableRefResolveReq(&req);
  tFreeSVTableRefResolveRsp(&rsp);

  rspMsg.info    = pMsg->info;
  rspMsg.pCont   = (code == 0) ? pBuf : NULL;
  rspMsg.contLen = (code == 0) ? rspLen : 0;
  rspMsg.code    = code;
  rspMsg.msgType = pMsg->msgType;

  if (code != 0) {
    vError("vgId:%d, vtable ref resolve failed since %s", TD_VID(pVnode), tstrerror(code));
    if (pBuf != NULL) rpcFreeCont(pBuf);
  }

  vDebug("vgId:%d %s send rsp: code=0x%x rspLen=%d", TD_VID(pVnode), __func__, code, rspMsg.contLen);
  tmsgSendRsp(&rspMsg);
  return 0;
}

// ============================================================================
// C2: multi-hop chain driver (client side)
// Task 6: chain resolution loop (single-vgId / local-vnode simplified version)
// ============================================================================

#define STREAM_VTB_MAX_HOPS 32

static void freeColMap(void* ptr) {
  SColResolveItem *pItem = *(SColResolveItem **)ptr;
  if (pItem != NULL) {
    taosMemoryFreeClear(pItem->tagCondJson);
    taosMemoryFree(pItem);
  }
}

static void freeTagMap(void* ptr) {
  STagValue **pp = (STagValue **)ptr;
  if (*pp) taosMemoryFreeClear((*pp)->pData);
  taosMemoryFreeClear(*pp);
}

// (SResolveWorkItem moved to vnodeStreamVTable.h for testability.)
static SVTableResolveResult *streamGetOrCreateUidResult(SSHashObj *uid2Result, int64_t uid) {
  SVTableResolveResult **ppRes = (SVTableResolveResult **)tSimpleHashGet(uid2Result, &uid, sizeof(uid));
  if (ppRes != NULL && *ppRes != NULL) {
    return *ppRes;
  }

  SVTableResolveResult *pRes = taosMemoryCalloc(1, sizeof(*pRes));
  if (pRes == NULL) return NULL;
  pRes->colMap = tSimpleHashInit(8, taosGetDefaultHashFunction(TSDB_DATA_TYPE_SMALLINT));
  pRes->tagMap = tSimpleHashInit(8, taosGetDefaultHashFunction(TSDB_DATA_TYPE_SMALLINT));

  if (pRes->colMap == NULL || pRes->tagMap == NULL) {
    streamVTableResolveResultDestroy(&pRes);
    return NULL;
  }
  tSimpleHashSetFreeFp(pRes->colMap, freeColMap);
  tSimpleHashSetFreeFp(pRes->tagMap, freeTagMap);

  if (tSimpleHashPut(uid2Result, &uid, sizeof(uid), &pRes, sizeof(pRes)) != 0) {
    streamVTableResolveResultDestroy(&pRes);
    return NULL;
  }
  return pRes;
}

static int32_t streamPushResolveWorkItem(SArray *workList, SResolveWorkItem *item, bool requireLocal) {
  if (requireLocal && (item->refType || item->refSourceName[0])) {
    stError("TIME_ALIGN requires a local reference for virtual table uid=%" PRId64 " cid=%d source=%s table=%s.%s.%s",
            item->originVtbUid, item->originCid, item->refSourceName, item->refDbName, item->refTableName,
            item->refColName);
    return TSDB_CODE_STREAM_INVALID_TRIGGER;
  }
  if (item->tagCondLen < 0 || item->tagCondLen > STREAM_EXT_SOURCE_IDENTITY_MAX_TAG_COND_LEN ||
      (item->tagCondLen > 0 && item->tagCondJson == NULL)) {
    return TSDB_CODE_INVALID_MSG;
  }
  if (item->tagCondLen > 0) {
    char *copy = taosMemoryMalloc((size_t)item->tagCondLen + 1);
    if (copy == NULL) return terrno;
    memcpy(copy, item->tagCondJson, item->tagCondLen);
    copy[item->tagCondLen] = '\0';
    item->tagCondJson = copy;
    item->ownsTagCond = true;
  }
  if (taosArrayPush(workList, item) == NULL) {
    int32_t code = terrno;
    if (item->ownsTagCond) taosMemoryFreeClear(item->tagCondJson);
    return code;
  }
  return TSDB_CODE_SUCCESS;
}

// Push initial work-items for a single vtable uid. Each requested cid (col or tag)
// is resolved against the local vtable entry's inherited/owned refs or pTagRef:
//   - COL hasRef=true   -> push next-hop work-item
//   - COL hasRef=false  -> directly write terminal SColResolveItem{hasRef=false} into colMap
//   - TAG hasRef=true   -> push next-hop work-item
//   - TAG hasRef=false  -> on a virtual child table the tag may be stored as a
//                          constant value on the vchild's own STag; read it locally
//                          and write a terminal STagValue into tagMap (no work-item).
//                          Virtual normal tables have no tag concept and fail.
//
// colCids == NULL means all visible columns (includeOwn distinguishes a direct
// child source from a supertable source). tagCids == NULL is treated as "no tag".
// Returns 0 on success; non-zero means whole-uid skip (table missing / cid missing / OOM).
static int32_t streamPushInitialWorkItemsForUid(SVnode *pVnode, int64_t uid, SArray *colCids, SArray *tagCids,
                                                bool includeOwn, bool requireLocal, bool keepGroupTableName,
                                                int64_t txnId, SArray *workList, SSHashObj *uid2Result,
                                                bool *rootMissing) {
  int32_t     code = 0;
  SMetaReader mr   = {0};
  metaReaderDoInit(&mr, pVnode->pMeta, META_READER_LOCK, txnId);

  // H2 v0.5: top-level vtable uid not present in local meta (concurrently
  // dropped) or entry type is not a vtable. Treat as a soft skip: log a
  // warning and return 0 without producing any uid2Result entry. The caller
  // (streamResolveVTableRefChain seed loop) sees rc==0 and simply continues;
  // downstream consumers that strictly require this uid (e.g. PSEUDO_COL
  // single-uid path) detect the missing entry and raise the error.
  int32_t lookup = metaReaderGetTableEntryByUid(&mr, uid);
  if (lookup != 0) {
    *rootMissing = lookup == TSDB_CODE_PAR_TABLE_NOT_EXIST || lookup == TSDB_CODE_TDB_TABLE_NOT_EXIST;
    stWarn("vgId:%d %s uid=%" PRId64 " META_NOT_FOUND -> H2 skip", TD_VID(pVnode), __func__, uid);
    goto _end;
  }
  if (mr.me.type != TSDB_VIRTUAL_NORMAL_TABLE && mr.me.type != TSDB_VIRTUAL_CHILD_TABLE) {
    stWarn("vgId:%d %s uid=%" PRId64 " type=%d not vtable -> H2 skip",
           TD_VID(pVnode), __func__, uid, mr.me.type);
    goto _end;
  }

  // Release mr's meta read lock: the tag loop below opens a nested LOCK reader
  // via streamReadTableTagConstValueByCid, and a nested rdlock deadlocks once a
  // writer is queued on the meta rwlock. mr.me stays valid until metaReaderClear.
  metaReaderReleaseLock(&mr);

  SVTableResolveResult *pRes = streamGetOrCreateUidResult(uid2Result, uid);
  if (pRes == NULL) {
    code = terrno;
    goto _end;
  }

  if (keepGroupTableName && pRes->groupTableName == NULL) {
    pRes->groupTableName = taosStrdup(mr.me.name);
    if (pRes->groupTableName == NULL) {
      code = terrno;
      goto _end;
    }
  }

  // Only the root's visible columns contribute timestamps in all-column mode.
  if (colCids == NULL) {
    for (int32_t j = 0; j < streamVTableColRefCount(&mr.me, includeOwn); ++j) {
      const SColRef *pRef = streamVTableColRefAt(&mr.me, j);
      col_id_t cid  = pRef->id;
      code = streamValidateVTableColRef(pRef);
      if (code != TSDB_CODE_SUCCESS) goto _end;
      if (!pRef->hasRef) {
        SColResolveItem *item = taosMemoryCalloc(1, sizeof(*item));
        if (item == NULL) { code = terrno; goto _end; }
        item->hasRef = false;
        // Snapshot old pointer before put; free it only after successful put so
        // the hash never holds a dangling pointer (avoids double-free on cleanup).
        SColResolveItem **ppOld = (SColResolveItem **)tSimpleHashGet(pRes->colMap, &cid, sizeof(cid));
        SColResolveItem  *oldItem = (ppOld && *ppOld) ? *ppOld : NULL;
        if (tSimpleHashPut(pRes->colMap, &cid, sizeof(cid), &item, sizeof(item)) != 0) {
          taosMemoryFree(item);
          code = terrno;
          goto _end;
        }
        if (oldItem) {
          taosMemoryFreeClear(oldItem->tagCondJson);
          taosMemoryFree(oldItem);
        }
        continue;
      }
      SResolveWorkItem w = {0};
      w.originVtbUid = uid;
      w.originCid    = cid;
      w.kind         = STREAM_VREF_KIND_COL;
      w.refType      = pRef->refType;
      w.hostPrecision = pVnode->config.tsdbCfg.precision;
      tstrncpy(w.refSourceName, pRef->refSourceName, TSDB_EXT_SOURCE_NAME_LEN);
      tstrncpy(w.refSchemaName, pRef->refSchemaName, TSDB_EXT_SOURCE_SCHEMA_LEN);
      tstrncpy(w.refDbName,    pRef->refDbName,    TSDB_DB_NAME_LEN);
      tstrncpy(w.refTableName, pRef->refTableName, TSDB_TABLE_NAME_LEN);
      tstrncpy(w.refColName,   pRef->refColName,   TSDB_COL_NAME_LEN);
      w.tagCondLen  = pRef->tagCondLen;
      w.tagCondJson = pRef->tagCondJson;
      code = streamPushResolveWorkItem(workList, &w, requireLocal);
      if (code != 0) goto _end;
    }
  } else {
    int32_t nCol = (int32_t)taosArrayGetSize(colCids);
    for (int32_t i = 0; i < nCol; ++i) {
      col_id_t cid    = *(col_id_t *)taosArrayGet(colCids, i);
      const SColRef *pFound = streamFindColRefByCid(&mr.me, cid);
      if (pFound == NULL) {
        stWarn("vgId:%d %s uid=%" PRId64 " COL cid=%d NOT_IN_COLREF -> uid skip",
               TD_VID(pVnode), __func__, uid, cid);
        code = TSDB_CODE_STREAM_VTB_REF_COL_NOT_EXIST;
        goto _end;
      }
      code = streamValidateVTableColRef(pFound);
      if (code != TSDB_CODE_SUCCESS) goto _end;
      if (!pFound->hasRef) {
        SColResolveItem *item = taosMemoryCalloc(1, sizeof(*item));
        if (item == NULL) { code = terrno; goto _end; }
        item->hasRef = false;
        if (tSimpleHashPut(pRes->colMap, &cid, sizeof(cid), &item, sizeof(item)) != 0) {
          taosMemoryFree(item);
          code = terrno;
          goto _end;
        }
        continue;
      }
      SResolveWorkItem w = {0};
      w.originVtbUid = uid;
      w.originCid    = cid;
      w.kind         = STREAM_VREF_KIND_COL;
      w.refType      = pFound->refType;
      w.hostPrecision = pVnode->config.tsdbCfg.precision;
      tstrncpy(w.refSourceName, pFound->refSourceName, TSDB_EXT_SOURCE_NAME_LEN);
      tstrncpy(w.refSchemaName, pFound->refSchemaName, TSDB_EXT_SOURCE_SCHEMA_LEN);
      tstrncpy(w.refDbName,    pFound->refDbName,    TSDB_DB_NAME_LEN);
      tstrncpy(w.refTableName, pFound->refTableName, TSDB_TABLE_NAME_LEN);
      tstrncpy(w.refColName,   pFound->refColName,   TSDB_COL_NAME_LEN);
      w.tagCondLen  = pFound->tagCondLen;
      w.tagCondJson = pFound->tagCondJson;
      code = streamPushResolveWorkItem(workList, &w, requireLocal);
      if (code != 0) goto _end;
    }
  }

  // resolve tag cids against pTagRef
  int32_t nTag = (tagCids != NULL) ? (int32_t)taosArrayGetSize(tagCids) : 0;
  for (int32_t i = 0; i < nTag; ++i) {
    col_id_t cid    = *(col_id_t *)taosArrayGet(tagCids, i);
    SColRef *pFound = NULL;
    for (int32_t j = 0; j < mr.me.colRef.nTagRefs; ++j) {
      if (mr.me.colRef.pTagRef[j].id == cid) {
        pFound = &mr.me.colRef.pTagRef[j];
        break;
      }
    }
    // For a VCT, a tag cid that is absent from pTagRef[] (or present with
    // hasRef=0) means the value is stored locally on the child entry as a
    // constant inherited from the parent vstable schemaTag. A VNT keeps its
    // table-level constant tags the same way (ntbEntry.schemaTag/pTags). Both go
    // through the local constant-read path; a tag missing from a super-table root
    // truly does not exist and skips the uid.
    if (pFound == NULL && mr.me.type != TSDB_VIRTUAL_CHILD_TABLE &&
        mr.me.type != TSDB_VIRTUAL_NORMAL_TABLE) {
      stWarn("vgId:%d %s uid=%" PRId64 " TAG cid=%d NOT_IN_TAGREF type=%d -> uid skip",
             TD_VID(pVnode), __func__, uid, cid, mr.me.type);
      code = TSDB_CODE_STREAM_VTB_REF_COL_NOT_EXIST;
      goto _end;
    }

    if (pFound == NULL || !pFound->hasRef) {
      // Constant tag: read locally, write terminal STagValue.
      STagValue *tv = taosMemoryCalloc(1, sizeof(*tv));
      if (tv == NULL) { code = terrno; goto _end; }
      // Use cid: SColRef.colName is not persisted for vtable on disk
      // (the field is "for tmq get json" only). Resolve the tag by colId in the
      // parent stable's schemaTag, or in ntbEntry.schemaTag for a virtual normal table.
      int32_t rc = streamReadTableTagConstValueByCid(pVnode, &mr.me, cid, txnId,
                                                    &tv->type, &tv->nLen, &tv->pData);
      if (rc != 0) {
        stWarn("vgId:%d %s uid=%" PRId64 " TAG cid=%d const-read err=0x%x -> uid skip",
               TD_VID(pVnode), __func__, uid, cid, rc);
        taosMemoryFreeClear(tv->pData);
        taosMemoryFree(tv);
        code = rc;
        goto _end;
      }
      if (tSimpleHashPut(pRes->tagMap, &cid, sizeof(cid), &tv, sizeof(tv)) != 0) {
        taosMemoryFreeClear(tv->pData);
        taosMemoryFree(tv);
        code = terrno;
        goto _end;
      }
      continue;
    }

    code = streamValidateVTableColRef(pFound);
    if (code != TSDB_CODE_SUCCESS) goto _end;
    SResolveWorkItem w = {0};
    w.originVtbUid = uid;
    w.originCid    = cid;
    w.kind         = STREAM_VREF_KIND_TAG;
    w.refType      = pFound->refType;
    tstrncpy(w.refSourceName, pFound->refSourceName, TSDB_EXT_SOURCE_NAME_LEN);
    tstrncpy(w.refSchemaName, pFound->refSchemaName, TSDB_EXT_SOURCE_SCHEMA_LEN);
    tstrncpy(w.refDbName,    pFound->refDbName,    TSDB_DB_NAME_LEN);
    tstrncpy(w.refTableName, pFound->refTableName, TSDB_TABLE_NAME_LEN);
    tstrncpy(w.refColName,   pFound->refColName,   TSDB_COL_NAME_LEN);
    w.tagCondLen  = pFound->tagCondLen;
    w.tagCondJson = pFound->tagCondJson;
    code = streamPushResolveWorkItem(workList, &w, requireLocal);
    if (code != 0) goto _end;
  }

_end:
  metaReaderClear(&mr);
  return code;
}

// Local hash comparator: search a hash value in a sorted SArray<SVgroupInfo>.
// Mirrors catalog/ctgUtil.c:ctgHashValueComp; keep them in sync.
static int32_t streamVgHashValueComp(void const *lp, void const *rp) {
  uint32_t    *key = (uint32_t *)lp;
  SVgroupInfo *pVg = (SVgroupInfo *)rp;
  if (*key < pVg->hashBegin) return -1;
  if (*key > pVg->hashEnd)   return 1;
  return 0;
}

static void streamDestroyResolveWorkList(SArray *pWorkList) {
  if (pWorkList == NULL) return;
  for (int32_t i = 0; i < TARRAY_SIZE(pWorkList); ++i) {
    SResolveWorkItem *pItem = TARRAY_GET_ELEM(pWorkList, i);
    if (pItem != NULL && pItem->ownsTagCond) {
      taosMemoryFreeClear(pItem->tagCondJson);
      pItem->tagCondLen = 0;
      pItem->ownsTagCond = false;
    }
  }
  taosArrayDestroy(pWorkList);
}

static int32_t streamVgInfoBeginComp(void const *lp, void const *rp) {
  SVgroupInfo *pLeft  = (SVgroupInfo *)lp;
  SVgroupInfo *pRight = (SVgroupInfo *)rp;
  if (pLeft->hashBegin < pRight->hashBegin) return -1;
  if (pLeft->hashBegin > pRight->hashBegin) return 1;
  return 0;
}

// Async-callback context used by streamFetchDbVgInfo to receive SUseDbRsp.
// Heap-allocated so the callback can safely access it even after caller timeout.
//
// Ownership is transferred via the `state` CAS:
//   FETCH_DBVG_INFLIGHT(0) -> FETCH_DBVG_CB_DONE(1)    : callback finished, driver owns ctx
//   FETCH_DBVG_INFLIGHT(0) -> FETCH_DBVG_DRIVER_GONE(2): driver timed out, callback owns ctx
// Whichever side wins the CAS is responsible for releasing ctx (and destroying the sem).
#define FETCH_DBVG_INFLIGHT    0
#define FETCH_DBVG_CB_DONE     1
#define FETCH_DBVG_DRIVER_GONE 2

typedef struct SStreamFetchDbVgCtx {
  tsem2_t    ready;
  SUseDbRsp *pRsp;
  int32_t    code;
  int8_t     state;
} SStreamFetchDbVgCtx;

static void streamDestroyFetchDbVgCtx(SStreamFetchDbVgCtx *pCtx) {
  if (pCtx == NULL) return;
  if (pCtx->pRsp != NULL) {
    tFreeSUsedbRsp(pCtx->pRsp);
    taosMemoryFree(pCtx->pRsp);
  }
  TAOS_UNUSED(tsem2_destroy(&pCtx->ready));
  taosMemoryFree(pCtx);
}

static int32_t streamProcessFetchDbVgRsp(void *param, SDataBuf *pMsg, int32_t code) {
  SStreamFetchDbVgCtx *pCtx = (SStreamFetchDbVgCtx *)param;
  if (code == TSDB_CODE_SUCCESS && pMsg != NULL && pMsg->pData != NULL && pMsg->len > 0) {
    pCtx->pRsp = taosMemoryCalloc(1, sizeof(SUseDbRsp));
    if (pCtx->pRsp == NULL) {
      code = terrno;
    } else {
      // Legacy responses can omit precision. Zero is a valid ms precision.
      pCtx->pRsp->precision = -1;
      if (tDeserializeSUseDbRsp(pMsg->pData, (int32_t)pMsg->len,
                                pCtx->pRsp) != 0) {
        code = TSDB_CODE_INVALID_MSG;
      }
    }
  } else if (code == TSDB_CODE_SUCCESS) {
    code = TSDB_CODE_INVALID_MSG;
  }
  pCtx->code = code;

  if (pMsg != NULL) {
    taosMemoryFreeClear(pMsg->pData);
    taosMemoryFreeClear(pMsg->pEpSet);
  }

  // Atomically claim ownership: CAS INFLIGHT -> CB_DONE.
  // If CAS fails, the driver already abandoned ctx; callback must clean up.
  int8_t prev = atomic_val_compare_exchange_8(&pCtx->state, FETCH_DBVG_INFLIGHT, FETCH_DBVG_CB_DONE);
  if (prev == FETCH_DBVG_DRIVER_GONE) {
    streamDestroyFetchDbVgCtx(pCtx);
    return code;
  }

  // Driver still owns ctx and is (or will be) waiting on the sem.
  TAOS_UNUSED(tsem2_post(&pCtx->ready));
  return code;
}

// Fetch SUseDbRsp asynchronously from mnode for dbFName ("acctId.dbName").
// Caller owns *ppOut on success and must call tFreeSUsedbRsp + free the pointer.
static int32_t streamFetchDbVgInfo(SVnode *pVnode, const char *dbFName, SUseDbRsp **ppOut) {
  int32_t              code      = 0;
  SUseDbReq            req       = {0};
  void                *pReqBuf   = NULL;
  SMsgSendInfo        *pSendInfo = NULL;
  SStreamFetchDbVgCtx *pCtx      = NULL;
  SEpSet               epSet     = {0};

  *ppOut = NULL;
  tstrncpy(req.db, dbFName, sizeof(req.db));
  req.vgVersion  = -1;
  req.dbId       = 0;
  req.numOfTable = 0;
  req.stateTs    = 0;

  void *clientRpc = pVnode->msgCb.clientRpc;
  if (clientRpc == NULL) { code = TSDB_CODE_INVALID_PARA; goto _end; }

  // Heap-allocate ctx so callback can safely access it after caller timeout.
  pCtx = taosMemoryCalloc(1, sizeof(SStreamFetchDbVgCtx));
  if (pCtx == NULL) { code = terrno; goto _end; }
  if (tsem2_init(&pCtx->ready, 0, 0) != 0) {
    // sem not initialized yet; free directly to avoid destroying an uninitialized sem.
    code = terrno;
    taosMemoryFree(pCtx);
    pCtx = NULL;
    goto _end;
  }

  int32_t reqLen = tSerializeSUseDbReq(NULL, 0, &req);
  if (reqLen < 0) { code = terrno; goto _end; }
  pReqBuf = taosMemoryCalloc(1, reqLen);
  if (pReqBuf == NULL) { code = terrno; goto _end; }
  if (tSerializeSUseDbReq(pReqBuf, reqLen, &req) < 0) { code = terrno; goto _end; }

  pSendInfo = taosMemoryCalloc(1, sizeof(SMsgSendInfo));
  if (pSendInfo == NULL) { code = terrno; goto _end; }

  pSendInfo->param          = pCtx;
  pSendInfo->msgInfo.pData  = pReqBuf;
  pSendInfo->msgInfo.len    = reqLen;
  pSendInfo->msgType        = TDMT_MND_GET_DB_INFO;
  pSendInfo->fp             = streamProcessFetchDbVgRsp;
  pReqBuf = NULL;  // ownership transferred to pSendInfo

  streamGetMnodeEpset(&epSet);

  code = asyncSendMsgToServer(clientRpc, &epSet, NULL, pSendInfo);
  pSendInfo = NULL;  // ownership transferred (freed by asyncSendMsgToServer on any path)
  if (code != 0) goto _end;

  if (tsem2_timewait(&pCtx->ready, STREAM_VTB_RPC_TIMEOUT_MS) != 0) {
    // Timewait reported timeout. Try to atomically claim "driver gives up".
    // If CAS succeeds, callback (whenever it fires) will free ctx.
    // If CAS fails, callback finished concurrently with the timeout; treat as success
    // and fall through to the normal data-handling path. The matching post may or may
    // not have already been observed -- drain it via tsem2_timewait so we can safely destroy.
    int8_t prev = atomic_val_compare_exchange_8(&pCtx->state, FETCH_DBVG_INFLIGHT, FETCH_DBVG_DRIVER_GONE);
    if (prev == FETCH_DBVG_INFLIGHT) {
      stWarn("vgId:%d %s timeout waiting for mnode db-vg-info rsp for %s",
             TD_VID(pVnode), __func__, dbFName);
      pCtx = NULL;  // ownership transferred to callback
      code = TSDB_CODE_TIMEOUT_ERROR;
      goto _end;
    }
    // Late win by callback: consume the pending post (non-blocking by design).
    TAOS_UNUSED(tsem2_wait(&pCtx->ready));
    stDebug("vgId:%d %s timewait raced with callback; proceeding with received rsp for %s",
            TD_VID(pVnode), __func__, dbFName);
  }

  if (pCtx->code != 0) { code = pCtx->code; goto _end; }
  if (pCtx->pRsp == NULL) { code = TSDB_CODE_INVALID_MSG; goto _end; }
  if (pCtx->pRsp->errCode != TSDB_CODE_SUCCESS) {
    code = pCtx->pRsp->errCode;
    goto _end;
  }

  // Sort vgroup array by hashBegin so we can binary-search for routing.
  if (pCtx->pRsp->pVgroupInfos != NULL) {
    taosArraySort(pCtx->pRsp->pVgroupInfos, streamVgInfoBeginComp);
  }

  *ppOut  = pCtx->pRsp;
  pCtx->pRsp = NULL;

_end:
  if (pReqBuf != NULL) taosMemoryFree(pReqBuf);
  if (pSendInfo != NULL) taosMemoryFree(pSendInfo);
  if (pCtx != NULL) {
    // Either the RPC never went out (state still INFLIGHT, no callback will fire),
    // or the callback already completed (state == CB_DONE). In both cases the driver
    // owns pCtx and is responsible for releasing it. The handoff CAS in the timeout
    // branch above sets pCtx=NULL on the abandoned path, so we never reach here with
    // ownership transferred away.
    streamDestroyFetchDbVgCtx(pCtx);
  }
  return code;
}

// Get SUseDbRsp for dbFName, using cache if available; otherwise fetch and insert.
// Returned *ppOut is owned by the cache (when pCache->dbVgInfo != NULL) or by
// the caller (otherwise); caller never frees the cached entry.
static int32_t streamGetOrFetchDbVgInfo(SVnode *pVnode, SStreamVTableInfoCache *pCache,
                                        const char *dbFName, SUseDbRsp **ppOut) {
  *ppOut = NULL;

  if (pCache != NULL && pCache->dbVgInfo != NULL) {
    SUseDbRsp *pHit = (SUseDbRsp *)taosHashGet(pCache->dbVgInfo, dbFName, strlen(dbFName));
    if (pHit != NULL) {
      *ppOut = pHit;
      return 0;
    }
  }

  SUseDbRsp *pNew = NULL;
  int32_t    code = streamFetchDbVgInfo(pVnode, dbFName, &pNew);
  if (code != 0) return code;

  if (pCache != NULL && pCache->dbVgInfo != NULL) {
    // taosHashPut copies the value bytes; we must still keep the inner array
    // alive (pVgroupInfos is a heap pointer the cached entry now owns).
    // The cache is shared (hash is allocated with HASH_ENTRY_LOCK and
    // enableUpdate=false), so a concurrent resolver may win the insert race:
    // DUP_KEY is the normal outcome there and must not be reported as failure.
    int32_t putCode = taosHashPut(pCache->dbVgInfo, dbFName, strlen(dbFName), pNew, sizeof(*pNew));
    if (putCode != TSDB_CODE_SUCCESS && putCode != TSDB_CODE_DUP_KEY) {
      tFreeSUsedbRsp(pNew);
      taosMemoryFree(pNew);
      return putCode;
    }
    // Hash now owns pVgroupInfos via the copied struct (or another thread's
    // identical entry does); drop our outer wrapper without freeing the array
    // (cleanup uses tFreeSUsedbRsp on hash entries).
    if (putCode == TSDB_CODE_DUP_KEY) {
      tFreeSUsedbRsp(pNew);
    }
    taosMemoryFree(pNew);
    *ppOut = (SUseDbRsp *)taosHashGet(pCache->dbVgInfo, dbFName, strlen(dbFName));
    if (*ppOut == NULL) return TSDB_CODE_INVALID_MSG;
    return 0;
  }

  *ppOut = pNew;
  return 0;
}

// Resolve target vgId/epSet for a (db, table) using cached SUseDbRsp routing info.
// dbFName is "acctId.dbName" (matches SUseDbRsp->db); tableName is the child name.
static int32_t streamRouteTableToVg(SUseDbRsp *pRsp, const char *dbFName, const char *tableName,
                                    int32_t *pVgId, SEpSet *pEpSet) {
  if (pRsp == NULL || pRsp->pVgroupInfos == NULL) return TSDB_CODE_INVALID_PARA;
  int32_t vgNum = (int32_t)taosArrayGetSize(pRsp->pVgroupInfos);
  if (vgNum <= 0) return TSDB_CODE_MND_DB_NOT_EXIST;

  char fullName[TSDB_TABLE_FNAME_LEN] = {0};
  int32_t n = tsnprintf(fullName, sizeof(fullName), "%s.%s", dbFName, tableName);
  if (n <= 0) return TSDB_CODE_INVALID_PARA;

  uint32_t hashValue = (uint32_t)taosGetTbHashVal(fullName, n, pRsp->hashMethod,
                                                  pRsp->hashPrefix, pRsp->hashSuffix);
  SVgroupInfo *pVg = (SVgroupInfo *)taosArraySearch(pRsp->pVgroupInfos, &hashValue,
                                                    streamVgHashValueComp, TD_EQ);
  if (pVg == NULL) return TSDB_CODE_MND_DB_NOT_EXIST;
  *pVgId  = pVg->vgId;
  *pEpSet = pVg->epSet;
  vDebug("stream route table:%s to vgId:%d, epSet inUse:%d numOfEps:%d",
        fullName, pVg->vgId, pVg->epSet.inUse, pVg->epSet.numOfEps);
  for (int32_t i = 0; i < pVg->epSet.numOfEps; ++i) {
    vDebug("stream route table:%s vgId:%d ep[%d]: %s:%u",
          fullName, pVg->vgId, i, pVg->epSet.eps[i].fqdn, pVg->epSet.eps[i].port);
  }
  return 0;
}

// Shared fan-out completion sync owned by streamBatchFanoutDrain. All fired
// handles point at the same instance via SStreamVgResolveCtx::pSync. The sync
// is heap-allocated so it can outlive the drain frame on the timeout path:
// any late callback can still safely deref pSync and (if it is the last
// reference) free it.
//
// Two atomic counters:
//   - pending: number of in-flight callbacks PLUS a "fan-out in progress"
//     reservation held by the driver. Gates the binary sem. The cb that
//     drives pending -> 0 posts the sem exactly once.
//   - refs:    lifetime refcount. Driver holds 1, each successful fire holds 1.
//     Whoever drives refs -> 0 (driver after wait, or the last cb on the
//     timeout-abandoned path) calls streamFanoutSyncDestroy.
//
// Why two counters? The driver releases its `pending` reservation BEFORE
// tsem2_timewait, but must keep `refs` so the sync stays alive while it's
// blocked. On a real timeout the driver decrements `refs` and walks away;
// the last late cb to dec refs frees the sync. This decouples "wakeup
// signalling" from "object lifetime" and avoids a destroy-vs-late-post race.
// SStreamFanoutSync moved to vnodeStreamVTable.h for testability.

SStreamFanoutSync *streamFanoutSyncCreate(void) {
  SStreamFanoutSync *p = taosMemoryCalloc(1, sizeof(*p));
  if (p == NULL) return NULL;
  if (tsem2_init(&p->sem, 0, 0) != 0) {
    taosMemoryFree(p);
    return NULL;
  }
  atomic_store_32(&p->pending, 0);
  atomic_store_32(&p->refs, 0);
  return p;
}

void streamFanoutSyncDestroy(SStreamFanoutSync *p) {
  if (p == NULL) return;
  TAOS_UNUSED(tsem2_destroy(&p->sem));
  taosMemoryFree(p);
}

// Release one ref to the shared sync. Caller MUST stop touching sync after
// this returns. Returns true if this call freed the sync (last reference).
bool streamFanoutSyncRelease(SStreamFanoutSync *p) {
  if (p == NULL) return false;
  int32_t r = atomic_sub_fetch_32(&p->refs, 1);
  if (r == 0) {
    streamFanoutSyncDestroy(p);
    return true;
  }
  return false;
}

// Async-callback context used by streamPrepareAndFireOneVgResolve /
// streamScatterOneVgResolve to receive SVTableRefResolveRsp from a
// remote vnode. One ctx is owned by each SStreamVgRpcHandle so callbacks can
// fire any time during the fan-out window without racing handle teardown.
typedef struct SStreamVgResolveCtx {
  SStreamFanoutSync   *pSync;    // borrowed: shared completion sync owned by drain
  SVTableRefResolveRsp rsp;
  int32_t              code;
} SStreamVgResolveCtx;

// Handle for an in-flight per-vg resolve RPC. Driver allocates one per remote
// vg in fan-out phase A; phase B then waits + scatters + destroys them all,
// possibly in parallel (each ctx is heap-resident so callbacks can fire any
// time during phase A without racing with stack teardown).
//
// `state` is an atomic CAS-arbitrated ownership word used to hand off the
// handle between callback and driver on the timeout path:
//   VG_HANDLE_INFLIGHT(0)   : cb hasn't completed yet, driver owns
//   VG_HANDLE_CB_DONE(1)    : cb completed normally, driver owns h
//   VG_HANDLE_DRIVER_GONE(2): driver gave up on this handle, cb owns h
// Whichever side wins the CAS becomes responsible for streamDestroyVgRpcHandle.
#define VG_HANDLE_INFLIGHT    0
#define VG_HANDLE_CB_DONE     1
#define VG_HANDLE_DRIVER_GONE 2

typedef struct SStreamVgRpcHandle {
  int32_t              vgId;
  int8_t               state;           // atomic, see header comment
  SArray              *indexList;       // borrowed: position list inside dedup batch
  int32_t              totalCols;       // expected rsp.items count = sum of group cols
  // scatterOrder[i] = dedupItems position of the i-th flattened column in req
  // (groups[0].cols[0], groups[0].cols[1], ..., groups[1].cols[0], ...).
  // This matches the server response order exactly and is the correct mapping
  // to use during scatter, replacing the incorrect indexList-order assumption.
  SArray              *scatterOrder;    // owned: SArray<int32_t>, freed on destroy
  SVTableRefResolveReq req;             // owned: tFreeSVTableRefResolveReq on destroy
  SStreamVgResolveCtx  ctx;            // owned: decoded rsp + shared-sem pointer
} SStreamVgRpcHandle;

static void streamDestroyVgRpcHandle(SStreamVgRpcHandle **ppHandle) {
  if (ppHandle == NULL || *ppHandle == NULL) return;
  SStreamVgRpcHandle *h = *ppHandle;
  tFreeSVTableRefResolveReq(&h->req);
  tFreeSVTableRefResolveRsp(&h->ctx.rsp);
  taosArrayDestroy(h->scatterOrder);
  h->scatterOrder = NULL;
  // Note: ctx.pSync is a refcounted shared sync; its lifetime is governed by
  // streamFanoutSyncRelease (called by both driver and each cb) and is NOT
  // released here.
  taosMemoryFree(h);
  *ppHandle = NULL;
}

static int32_t streamProcessVgResolveRsp(void *param, SDataBuf *pMsg, int32_t code) {
  SStreamVgResolveCtx *pCtx  = (SStreamVgResolveCtx *)param;
  SStreamFanoutSync   *pSync = pCtx->pSync;
  // Recover the enclosing handle from pCtx via offsetof: pCtx is the `ctx`
  // member of the SStreamVgRpcHandle that owns it.
  SStreamVgRpcHandle *h =
      (SStreamVgRpcHandle *)((char *)pCtx - offsetof(SStreamVgRpcHandle, ctx));

  stTrace("stream vtable resolve rsp arrived: code=0x%x len=%d pData=%p", code,
          pMsg ? (int32_t)pMsg->len : -1, pMsg ? pMsg->pData : NULL);
  if (code == TSDB_CODE_SUCCESS) {
    if (pMsg != NULL && pMsg->pData != NULL && pMsg->len > 0) {
      if (tDeserializeSVTableRefResolveRsp(pMsg->pData, (int32_t)pMsg->len, &pCtx->rsp) < 0) {
        code = TSDB_CODE_OUT_OF_MEMORY;
      }
    } else {
      code = TSDB_CODE_INVALID_MSG;
    }
  }
  pCtx->code = code;
  stTrace("stream vtable resolve rsp processed: code=0x%x rspItems=%d", code,
          pCtx->rsp.items ? (int32_t)taosArrayGetSize(pCtx->rsp.items) : 0);

  if (pMsg != NULL) {
    taosMemoryFreeClear(pMsg->pData);
    taosMemoryFreeClear(pMsg->pEpSet);
  }

  // Claim ownership of the handle: CAS INFLIGHT -> CB_DONE. If CAS fails
  // (state is VG_HANDLE_DRIVER_GONE), the driver abandoned this handle on
  // the timeout path and the cb is responsible for releasing it.
  int8_t prev = atomic_val_compare_exchange_8(&h->state,
                                              VG_HANDLE_INFLIGHT,
                                              VG_HANDLE_CB_DONE);
  if (prev == VG_HANDLE_DRIVER_GONE) {
    stTrace("stream vtable resolve cb: driver abandoned handle, cb destroys h=%p", h);
    streamDestroyVgRpcHandle(&h);
  }

  // Decrement shared pending; only the last completer posts the sem. The
  // atomic dec is a release barrier -- the drain's matching tsem2_timewait
  // acquire pairs with it so rsp/code stores above are visible after the wait.
  int32_t remaining = atomic_sub_fetch_32(&pSync->pending, 1);
  stTrace("stream vtable resolve cb done: code=0x%x remaining=%d", code, remaining);
  if (remaining == 0) {
    TAOS_UNUSED(tsem2_post(&pSync->sem));
  }

  // Release this cb's lifetime ref on the sync. If this was the last ref
  // (driver already walked away after timeout AND we are the last in-flight
  // cb), this frees the sync. After this call pSync must not be touched.
  TAOS_UNUSED(streamFanoutSyncRelease(pSync));
  return code;
}

// Phase A of fan-out: build a table-grouped request from the (batch, indexList)
// slice, serialize it with SMsgHead, and asyncSendMsgToServer it.
//
// The caller owns `h` (already pre-allocated and pushed into the drain's
// rpcHandles array) with h->vgId / h->indexList / h->ctx.pSync pre-filled.
// This function only fills in h->req / h->totalCols and fires the RPC.
//
// On success returns 0; the callback is guaranteed to fire and decrement the
// shared sync counter exactly once.
// On ANY failure (serialize / send) returns the error code; h stays owned by
// the caller and will be freed by the drain cleanup loop. The shared sync
// counter is left untouched in the failure case (no callback will fire).
static int32_t streamPrepareAndFireOneVgResolve(SVnode *pVnode, const SEpSet *pEpSet,
                                                int64_t ver, int64_t txnId, SArray *batch,
                                                SArray *indexList, SStreamVgRpcHandle *h) {
  int32_t       code         = 0;
  SHashObj     *tblGroupMap  = NULL;
  void         *pReqBuf      = NULL;
  SMsgSendInfo *pSendInfo    = NULL;
  SArray       *groupPosList = NULL;  // SArray<SArray<int32_t>*>, temp per-group pos lists

  int32_t cnt = (int32_t)taosArrayGetSize(indexList);
  stTrace("vgId:%d %s enter: targetVgId=%d ver=%" PRId64 " txnId:%" PRId64 " items=%d", TD_VID(pVnode),
          __func__, h->vgId, ver, txnId, cnt);

  h->req.ver    = ver;
  h->req.txnId  = txnId;
  h->req.groups = taosArrayInit(4, sizeof(SVTableRefResolveGroupItem));
  if (h->req.groups == NULL) { code = terrno; goto _capture; }

  // scatterOrder[i] records the dedupItems position of the i-th column in the
  // flattened request (groups[0].cols[0], groups[0].cols[1], ...,
  // groups[1].cols[0], ...).  The server returns responses in this same
  // flattened order, so scatter must use scatterOrder  -  not indexList  -  to map
  // rsp.items[i] back to its original slot in dedupRspItems.
  h->scatterOrder = taosArrayInit(cnt, sizeof(int32_t));
  if (h->scatterOrder == NULL) { code = terrno; goto _capture; }

  // Use a temp hash to map "dbName\0tableName" -> index in req.groups
  tblGroupMap = taosHashInit(16, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), true, HASH_NO_LOCK);
  if (tblGroupMap == NULL) { code = terrno; goto _capture; }

  // Two-pass grouping: iterate indexList to build per-table groups (re-grouping
  // interleaved columns like [t1.c1, t2.c1, t1.c2] into contiguous groups).
  // Track per-group column positions in groupPosList so we can flatten them in
  // group order into scatterOrder, which mirrors the server's response order.
  groupPosList = taosArrayInit(4, sizeof(SArray *));
  if (groupPosList == NULL) { code = terrno; goto _capture; }

  int32_t totalCols = 0;
  for (int32_t i = 0; i < cnt; ++i) {
    int32_t           pos = *(int32_t *)taosArrayGet(indexList, i);
    SResolveWorkItem *w   = taosArrayGet(batch, pos);

    char    tblKey[TSDB_DB_NAME_LEN + 1 + TSDB_TABLE_NAME_LEN];
    int32_t dLen = (int32_t)strlen(w->refDbName);
    int32_t tLen = (int32_t)strlen(w->refTableName);
    memcpy(tblKey, w->refDbName, dLen);
    tblKey[dLen] = '\0';
    memcpy(tblKey + dLen + 1, w->refTableName, tLen);
    int32_t keyLen = dLen + 1 + tLen;

    int32_t *pGroupIdx = taosHashGet(tblGroupMap, tblKey, keyLen);
    int32_t  groupIdx;
    if (pGroupIdx == NULL) {
      SVTableRefResolveGroupItem g = {0};
      tstrncpy(g.dbName, w->refDbName, TSDB_DB_NAME_LEN);
      tstrncpy(g.tableName, w->refTableName, TSDB_TABLE_NAME_LEN);
      g.cols = taosArrayInit(4, sizeof(SVTableRefResolveColSpec));
      if (g.cols == NULL) { code = terrno; goto _capture; }
      if (taosArrayPush(h->req.groups, &g) == NULL) {
        taosArrayDestroy(g.cols);
        code = terrno;
        goto _capture;
      }
      groupIdx = (int32_t)taosArrayGetSize(h->req.groups) - 1;
      // Abort on put failure: a duplicate group would break the rsp scatter
      // ordering assumption used by streamScatterOneVgResolve below.
      if (taosHashPut(tblGroupMap, tblKey, keyLen, &groupIdx, sizeof(groupIdx)) != 0) {
        code = terrno;
        goto _capture;
      }
      // Create a parallel position list for this new group.
      SArray *posList = taosArrayInit(4, sizeof(int32_t));
      if (posList == NULL) { code = terrno; goto _capture; }
      if (taosArrayPush(groupPosList, &posList) == NULL) {
        taosArrayDestroy(posList);
        code = terrno;
        goto _capture;
      }
    } else {
      groupIdx = *pGroupIdx;
    }

    SVTableRefResolveGroupItem *gp = taosArrayGet(h->req.groups, groupIdx);
    SVTableRefResolveColSpec    colSpec = {0};
    tstrncpy(colSpec.colName, w->refColName, TSDB_COL_NAME_LEN);
    colSpec.kind = w->kind;
    if (taosArrayPush(gp->cols, &colSpec) == NULL) {
      code = terrno;
      goto _capture;
    }
    // Record the dedupItems position in the per-group list; this mirrors the
    // column append order exactly, matching the server's response order.
    SArray *curPosList = *(SArray **)taosArrayGet(groupPosList, groupIdx);
    if (taosArrayPush(curPosList, &pos) == NULL) {
      code = terrno;
      goto _capture;
    }
    totalCols++;
  }

  // Flatten per-group position lists into scatterOrder in group order.
  // The server iterates groups[0], groups[1], ... and within each group
  // appends cols[0], cols[1], ..., so this produces the exact same order.
  int32_t nGroups = (int32_t)taosArrayGetSize(groupPosList);
  for (int32_t g = 0; g < nGroups; ++g) {
    SArray *posList = *(SArray **)taosArrayGet(groupPosList, g);
    int32_t nPos    = (int32_t)taosArrayGetSize(posList);
    for (int32_t j = 0; j < nPos; ++j) {
      int32_t p = *(int32_t *)taosArrayGet(posList, j);
      if (taosArrayPush(h->scatterOrder, &p) == NULL) {
        code = terrno;
        goto _capture;
      }
    }
  }
  // Free the temporary per-group position lists.
  for (int32_t g = 0; g < nGroups; ++g) {
    SArray *posList = *(SArray **)taosArrayGet(groupPosList, g);
    taosArrayDestroy(posList);
  }
  taosArrayDestroy(groupPosList);
  groupPosList = NULL;

  h->totalCols = totalCols;

  void *clientRpc = pVnode->msgCb.clientRpc;
  if (clientRpc == NULL) { code = TSDB_CODE_INVALID_PARA; goto _capture; }

  int32_t reqLen = tSerializeSVTableRefResolveReq(NULL, 0, &h->req);
  if (reqLen < 0) { code = terrno; goto _capture; }
  // Prepend SMsgHead so dnode dispatcher (vmPutMsgToQueue) can route by vgId.
  int32_t totalLen = reqLen + (int32_t)sizeof(SMsgHead);
  pReqBuf = taosMemoryCalloc(1, totalLen);
  if (pReqBuf == NULL) { code = terrno; goto _capture; }
  if (tSerializeSVTableRefResolveReq((char *)pReqBuf + sizeof(SMsgHead), reqLen, &h->req) < 0) {
    code = terrno;
    goto _capture;
  }
  ((SMsgHead *)pReqBuf)->vgId    = htonl(h->vgId);
  ((SMsgHead *)pReqBuf)->contLen = htonl(totalLen);

  pSendInfo = taosMemoryCalloc(1, sizeof(SMsgSendInfo));
  if (pSendInfo == NULL) { code = terrno; goto _capture; }

  pSendInfo->param         = &h->ctx;
  pSendInfo->msgInfo.pData = pReqBuf;
  pSendInfo->msgInfo.len   = totalLen;
  pSendInfo->msgType       = TDMT_VND_VTABLE_REF_RESOLVE;
  pSendInfo->fp            = streamProcessVgResolveRsp;
  pReqBuf = NULL;  // ownership transferred to pSendInfo

  // Reserve BOTH counters BEFORE asyncSend so a fast/synchronous callback
  // cannot race past us. `pending` gates the sem post; `refs` gates sync
  // lifetime. Both are rolled back if send is rejected.
  TAOS_UNUSED(atomic_add_fetch_32(&h->ctx.pSync->pending, 1));
  TAOS_UNUSED(atomic_add_fetch_32(&h->ctx.pSync->refs, 1));

  code = asyncSendMsgToServer(clientRpc, (SEpSet *)pEpSet, NULL, pSendInfo);
  pSendInfo = NULL;  // ownership transferred (or freed by asyncSendMsgToServer on error)
  stTrace("vgId:%d %s asyncSend done: targetVgId=%d code=0x%x reqLen=%d", TD_VID(pVnode), __func__,
          h->vgId, code, totalLen);
  if (code != 0) {
    // Send rejected -- no callback will fire, release both reservations.
    // The drain holds its own reservation on both counters, so neither can
    // cross 0 here.
    TAOS_UNUSED(atomic_sub_fetch_32(&h->ctx.pSync->pending, 1));
    TAOS_UNUSED(atomic_sub_fetch_32(&h->ctx.pSync->refs, 1));
    goto _capture;
  }

  // Successfully queued: callback will fire and decrement the shared counter.
  if (tblGroupMap != NULL) taosHashCleanup(tblGroupMap);
  return 0;

_capture:
  // Any failure before asyncSend accepted the request: no callback will fire.
  // h is owned by the caller (already in rpcHandles); free only local buffers.
  if (tblGroupMap != NULL) taosHashCleanup(tblGroupMap);
  if (pReqBuf != NULL) taosMemoryFree(pReqBuf);
  if (pSendInfo != NULL) taosMemoryFree(pSendInfo);
  if (groupPosList != NULL) {
    int32_t ngl = (int32_t)taosArrayGetSize(groupPosList);
    for (int32_t g = 0; g < ngl; ++g) {
      SArray *pl = *(SArray **)taosArrayGet(groupPosList, g);
      taosArrayDestroy(pl);
    }
    taosArrayDestroy(groupPosList);
  }
  return code;
}

// Phase B of fan-out: scatter a single completed RPC's rsp items into
// outRspItems using the scatterOrder mapping built during phase A. Items'
// tagData ownership is transferred from the rsp into outRspItems (rsp slots
// NULLed) to match the existing scatter semantics used downstream by the
// deep-copy step.
//
// Waiting for callback completion is NOT done here; it is centralized in
// streamBatchFanoutDrain via the shared SStreamFanoutSync. By the time the
// drain returns, every fired callback has completed (pending == 0) and the
// rsp/code fields are safely published.
//
// Returns 0 on success; non-zero on rsp decode error or size mismatch. Caller
// must still call streamDestroyVgRpcHandle to release ctx/req memory.
static int32_t streamScatterOneVgResolve(SVnode *pVnode, SStreamVgRpcHandle *h,
                                         SArray *outRspItems) {
  if (h == NULL) return TSDB_CODE_INVALID_PARA;

  stTrace("vgId:%d %s scatter: targetVgId=%d ctxCode=0x%x rspItems=%d", TD_VID(pVnode), __func__,
          h->vgId, h->ctx.code, h->ctx.rsp.items ? (int32_t)taosArrayGetSize(h->ctx.rsp.items) : 0);

  if (h->ctx.code != 0) return h->ctx.code;

  int32_t cnt = (int32_t)taosArrayGetSize(h->scatterOrder);
  int32_t m   = (h->ctx.rsp.items != NULL) ? (int32_t)taosArrayGetSize(h->ctx.rsp.items) : 0;
  // Both scatterOrder and rsp.items must match totalCols; cnt mismatch would
  // cause an out-of-bounds read in the loop below.
  if (cnt != m || m != h->totalCols) return TSDB_CODE_INVALID_MSG;

  // Move each rsp item back to its original dedupItems slot.
  // scatterOrder[i] is the dedupItems position of the i-th column in the
  // flattened request, which exactly matches the server response order
  // (groups[0].cols[0], groups[0].cols[1], ..., groups[1].cols[0], ...).
  // Using scatterOrder instead of indexList is correct even when columns of
  // the same table are interleaved across multiple tables in the original
  // vtable column list (e.g. [t1.c1, t2.c1, t1.c2]), where the grouping
  // re-orders them but scatterOrder tracks the mapping precisely.
  for (int32_t i = 0; i < cnt; ++i) {
    int32_t                   pos = *(int32_t *)taosArrayGet(h->scatterOrder, i);
    SVTableRefResolveRspItem *src = taosArrayGet(h->ctx.rsp.items, i);
    SVTableRefResolveRspItem *dst = taosArrayGet(outRspItems, pos);
    *dst = *src;
    src->tagData = NULL;
    src->tagLen  = 0;
    src->nextRef.tagCondJson = NULL;
    src->nextRef.tagCondLen = 0;
  }
  return 0;
}


// Drive one resolution round for a heterogeneous batch: group work-items by the
// target vgId of (refDbName, refTableName), issue one RPC per vg, and write
// responses back to outRspItems in batch order.
//
// pCache (optional): caches db routing info across hops/uids to avoid hammering
// mnode. NULL means no cache (every miss goes to mnode).
//
// outRspItems must be pre-sized with batch.size() default-zero entries; this
// function fills them in place.
//
// Build the local-reference cache key "dbName\0tableName\0colName". Tags
// and columns cannot share a name within the same physical table, so kind
// does not enter the key.
// Caller-provided buffer must hold at least
// TSDB_DB_NAME_LEN + TSDB_TABLE_NAME_LEN + TSDB_COL_NAME_LEN + 4 bytes.
// Example: db="mydb", tb="t1", col="voltage" => key="mydb\0t1\0voltage" (len=16)
void streamBuildTblColKey(const char *db, const char *tb, const char *col,
                                 char *out, int32_t *outLen) {
  int32_t n = 0;
  int32_t dbLen = (int32_t)strlen(db);
  memcpy(out + n, db, dbLen); n += dbLen;
  out[n++] = '\0';
  int32_t tbLen = (int32_t)strlen(tb);
  memcpy(out + n, tb, tbLen); n += tbLen;
  out[n++] = '\0';
  int32_t clLen = (int32_t)strlen(col);
  memcpy(out + n, col, clLen); n += clLen;
  *outLen = n;
}

// Phase-1 dedup must retain the complete terminal reference identity. In
// particular, two external sources may expose the same schema/table/column;
// collapsing those work items would bind the wrong source to a virtual table.
void streamBuildRefKey(const SResolveWorkItem *item, char *out, int32_t *outLen) {
  int32_t n = 0;
  out[n++] = (char)item->refType;
  const char *parts[] = {item->refSourceName, item->refSchemaName, item->refDbName,
                         item->refTableName, item->refColName};
  for (int32_t i = 0; i < (int32_t)(sizeof(parts) / sizeof(parts[0])); ++i) {
    int32_t len = (int32_t)strlen(parts[i]);
    memcpy(out + n, parts[i], len);
    n += len;
    out[n++] = '\0';
  }
  memcpy(out + n, &item->tagCondLen, sizeof(item->tagCondLen));
  n += sizeof(item->tagCondLen);
  if (item->tagCondLen > 0 && item->tagCondJson != NULL) {
    memcpy(out + n, item->tagCondJson, item->tagCondLen);
    n += item->tagCondLen;
  }
  *outLen = n;
}

static int32_t streamBuildTblColCondKey(const char *dbName, const char *tableName, const char *colName,
                                        const char *tagCondJson, int32_t tagCondLen, char **ppKey) {
  if (ppKey == NULL || dbName == NULL || tableName == NULL || colName == NULL || tagCondLen < 0 ||
      (tagCondLen > 0 && tagCondJson == NULL)) {
    return TSDB_CODE_INVALID_PARA;
  }
  size_t dbLen = strlen(dbName), tableLen = strlen(tableName), colLen = strlen(colName);
  size_t keyLen = dbLen + tableLen + colLen + 3 + sizeof(tagCondLen) + (size_t)tagCondLen;
  char *key = taosMemoryMalloc(keyLen);
  if (key == NULL) return terrno;
  size_t offset = 0;
  memcpy(key + offset, dbName, dbLen); offset += dbLen; key[offset++] = '\0';
  memcpy(key + offset, tableName, tableLen); offset += tableLen; key[offset++] = '\0';
  memcpy(key + offset, colName, colLen); offset += colLen; key[offset++] = '\0';
  memcpy(key + offset, &tagCondLen, sizeof(tagCondLen)); offset += sizeof(tagCondLen);
  if (tagCondLen > 0) memcpy(key + offset, tagCondJson, (size_t)tagCondLen);
  *ppKey = key;
  return (int32_t)keyLen;
}

// Helper: look up tblRefCache for a resolved column. Returns pointer to cached
// SVTableRefResolveRspItem or NULL if not cached.
SVTableRefResolveRspItem *streamTblRefCacheLookup(SStreamVTableInfoCache *pCache,
                                                          const char *dbName, const char *tableName,
                                                          const char *colName, int8_t kind) {
  return streamTblRefCacheLookupEx(pCache, dbName, tableName, colName, kind, NULL, 0);
}

SVTableRefResolveRspItem *streamTblRefCacheLookupEx(SStreamVTableInfoCache *pCache,
                                                           const char *dbName, const char *tableName,
                                                           const char *colName, int8_t kind,
                                                           const char *tagCondJson, int32_t tagCondLen) {
  (void)kind;  // tag and col cannot share a name within a table
  if (pCache == NULL || pCache->tblRefCache == NULL) return NULL;
  char *key = NULL;
  int32_t keyLen = streamBuildTblColCondKey(dbName, tableName, colName, tagCondJson, tagCondLen, &key);
  if (keyLen < 0) return NULL;
  SVTableRefResolveRspItem *pItem = (SVTableRefResolveRspItem *)taosHashGet(pCache->tblRefCache, key, keyLen);
  taosMemoryFree(key);
  return pItem;
}

// Helper: insert a resolved column result into tblRefCache.
void streamTblRefCacheInsert(SStreamVTableInfoCache *pCache,
                                     const char *dbName, const char *tableName,
                                     const char *colName, int8_t kind,
                                     const SVTableRefResolveRspItem *pItem) {
  streamTblRefCacheInsertEx(pCache, dbName, tableName, colName, kind, NULL, 0, pItem);
}

void streamTblRefCacheInsertEx(SStreamVTableInfoCache *pCache,
                                      const char *dbName, const char *tableName,
                                      const char *colName, int8_t kind,
                                      const char *tagCondJson, int32_t tagCondLen,
                                      const SVTableRefResolveRspItem *pItem) {
  (void)kind;  // tag and col cannot share a name within a table
  if (pCache == NULL || pCache->tblRefCache == NULL || pItem == NULL) return;
  char *key = NULL;
  int32_t keyLen = streamBuildTblColCondKey(dbName, tableName, colName, tagCondJson, tagCondLen, &key);
  if (keyLen < 0) return;
  // Store a deep copy including tagData so cache outlives the original rsp.
  SVTableRefResolveRspItem copy = *pItem;
  if (pItem->tagData != NULL && pItem->tagLen >= 0) {
    copy.tagData = taosMemoryCalloc(1, pItem->tagLen > 0 ? pItem->tagLen : 1);
    if (copy.tagData != NULL) {
      memcpy(copy.tagData, pItem->tagData, pItem->tagLen);
      copy.tagLen = pItem->tagLen;
    } else {
      stWarn("%s skip cache insert after tag allocation failed", __func__);
      taosMemoryFree(key);
      return;
    }
  } else {
    copy.tagData = NULL;
    copy.tagLen  = 0;
  }
  if (pItem->nextRef.tagCondJson != NULL && pItem->nextRef.tagCondLen > 0) {
    copy.nextRef.tagCondJson = taosMemoryMalloc((size_t)pItem->nextRef.tagCondLen + 1);
    if (copy.nextRef.tagCondJson == NULL) {
      taosMemoryFreeClear(copy.tagData);
      taosMemoryFree(key);
      return;
    }
    memcpy(copy.nextRef.tagCondJson, pItem->nextRef.tagCondJson, pItem->nextRef.tagCondLen);
    copy.nextRef.tagCondJson[pItem->nextRef.tagCondLen] = '\0';
  } else {
    copy.nextRef.tagCondJson = NULL;
    copy.nextRef.tagCondLen = 0;
  }
  if (taosHashPut(pCache->tblRefCache, key, keyLen, &copy, sizeof(copy)) != 0) {
    // Put failed (likely OOM/rehash); release the freshly deep-copied tagData
    // to avoid leaking it. Cache miss on next lookup will simply re-resolve.
    stWarn("%s taosHashPut failed for col=%s, code=0x%x", __func__, colName, terrno);
    taosMemoryFreeClear(copy.tagData);
    taosMemoryFreeClear(copy.nextRef.tagCondJson);
    copy.tagLen = 0;
  }
  taosMemoryFree(key);
}

// (dedup map and tblRefCache share streamBuildTblColKey above; no extra alias.)


// Phase 1 helper: deep-copy one rsp item from cache (or remote) into outRspItems[i].
int32_t streamWriteRspItemDeepCopy(const SVTableRefResolveRspItem *src,
                                          SVTableRefResolveRspItem *dst) {
  *dst = *src;
  if (src->tagData != NULL && src->tagLen >= 0) {
    dst->tagData = taosMemoryCalloc(1, src->tagLen > 0 ? src->tagLen : 1);
    if (dst->tagData == NULL) {
      // Mirror the existing graceful-degrade behavior: keep dst->code,
      // surface the missing payload by zeroing tagLen instead of failing
      // the entire batch.
      dst->tagLen = 0;
      dst->nextRef.tagCondJson = NULL;
      dst->nextRef.tagCondLen = 0;
      return terrno;
    }
    memcpy(dst->tagData, src->tagData, src->tagLen);
  } else {
    dst->tagData = NULL;
    dst->tagLen  = 0;
  }
  if (src->nextRef.tagCondJson != NULL && src->nextRef.tagCondLen > 0) {
    dst->nextRef.tagCondJson = taosMemoryMalloc((size_t)src->nextRef.tagCondLen + 1);
    if (dst->nextRef.tagCondJson == NULL) {
      taosMemoryFreeClear(dst->tagData);
      dst->tagLen = 0;
      dst->nextRef.tagCondJson = NULL;
      dst->nextRef.tagCondLen = 0;
      return terrno;
    }
    memcpy(dst->nextRef.tagCondJson, src->nextRef.tagCondJson, src->nextRef.tagCondLen);
    dst->nextRef.tagCondJson[src->nextRef.tagCondLen] = '\0';
  } else {
    dst->nextRef.tagCondJson = NULL;
    dst->nextRef.tagCondLen = 0;
  }
  return 0;
}

// Phase 1 of streamCallResolveBatched: walk batch[]; for each item, either
// resolve from tblRefCache (writing directly into outRspItems[i] and marking
// origToDedupIdx[i]=-1) or deduplicate by (db,table,col) into dedupItems and
// record origToDedupIdx[i] = dedup slot.
int32_t streamBatchTryCacheAndDedup(SStreamVTableInfoCache *pCache, SArray *batch,
                                           SArray *outRspItems, SHashObj *dedupMap,
                                           SArray *dedupItems, int32_t *origToDedupIdx,
                                           int32_t *pCacheHits) {
  int32_t n = (int32_t)taosArrayGetSize(batch);
  int32_t cacheHits = 0;
  for (int32_t i = 0; i < n; ++i) {
    SResolveWorkItem *w = taosArrayGet(batch, i);
    if (w->tagCondLen < 0 || w->tagCondLen > STREAM_EXT_SOURCE_IDENTITY_MAX_TAG_COND_LEN ||
        (w->tagCondLen > 0 && w->tagCondJson == NULL)) {
      stError("%s invalid SERIES condition length:%d", __func__, w->tagCondLen);
      return TSDB_CODE_INVALID_MSG;
    }

    // External references are terminal at this vnode. They identify a remote
    // source, not a TDengine table that can be routed to a local vgroup.
    if (w->refType != 0) {
      // External tables carry no tags: a TAG reference to a remote source has no resolvable
      // value. Reject it explicitly instead of synthesizing an empty STagValue that downstream
      // consumers would silently treat as an absent tag.
      if (w->kind == STREAM_VREF_KIND_TAG) {
        stError("%s external TAG reference is not supported, source:%s table:%s col:%s", __func__,
                w->refSourceName, w->refTableName, w->refColName);
        return TSDB_CODE_OPS_NOT_SUPPORT;
      }
      SVTableRefResolveRspItem *dst = taosArrayGet(outRspItems, i);
      dst->terminated = true;
      dst->nextRef.kind = w->kind;
      dst->nextRef.hasRef = true;
      dst->nextRef.refType = w->refType;
      tstrncpy(dst->nextRef.refSourceName, w->refSourceName, TSDB_EXT_SOURCE_NAME_LEN);
      tstrncpy(dst->nextRef.refSchemaName, w->refSchemaName, TSDB_EXT_SOURCE_SCHEMA_LEN);
      tstrncpy(dst->nextRef.refDbName, w->refDbName, TSDB_DB_NAME_LEN);
      tstrncpy(dst->nextRef.refTableName, w->refTableName, TSDB_TABLE_NAME_LEN);
      tstrncpy(dst->nextRef.refColName, w->refColName, TSDB_COL_NAME_LEN);
      if (w->tagCondLen > 0) {
        if (w->tagCondJson == NULL) return TSDB_CODE_INVALID_MSG;
        // Normalize to the NUL-free length contract used by the direct-reference path
        // (streamCopyColRefTagCond): the resolver may keep nodesNodeToString()'s length, which
        // includes the trailing NUL, and a NUL inside the stored range is later rejected by
        // stStreamExtCanonicalizeJson.
        int32_t tagCondLen = (int32_t)strnlen(w->tagCondJson, (size_t)w->tagCondLen);
        if (tagCondLen <= 0) return TSDB_CODE_INVALID_MSG;
        dst->nextRef.tagCondJson = taosMemoryMalloc((size_t)tagCondLen + 1);
        if (dst->nextRef.tagCondJson == NULL) return terrno;
        memcpy(dst->nextRef.tagCondJson, w->tagCondJson, tagCondLen);
        dst->nextRef.tagCondJson[tagCondLen] = '\0';
        dst->nextRef.tagCondLen = tagCondLen;
      }
      origToDedupIdx[i] = -1;
      continue;
    }

    SVTableRefResolveRspItem *cached = streamTblRefCacheLookupEx(pCache, w->refDbName, w->refTableName,
                                                                 w->refColName, w->kind, w->tagCondJson,
                                                                 w->tagCondLen);
    if (cached != NULL) {
      // Cache hit: deep copy into the caller-owned outRspItems slot directly.
      SVTableRefResolveRspItem *dst = taosArrayGet(outRspItems, i);
      int32_t rc = streamWriteRspItemDeepCopy(cached, dst);
      if (rc != 0) {
        // OOM: treat as cache miss so this item falls through to RPC path.
        stWarn("streamBatchTryCacheAndDedup deep copy failed (OOM), falling back to RPC: i=%d rc=0x%x", i, rc);
        dst->tagLen = 0;
        dst->tagData = NULL;
        // Fall through to dedup path below.
      } else {
        origToDedupIdx[i] = -1;
        cacheHits++;
        continue;
      }
    }

    // Dedup key includes source identity as well as the terminal table/column.
    char    dedupKey[1 + TSDB_EXT_SOURCE_NAME_LEN + TSDB_EXT_SOURCE_SCHEMA_LEN +
                     TSDB_DB_NAME_LEN + TSDB_TABLE_NAME_LEN + TSDB_COL_NAME_LEN + 5 + sizeof(int32_t) +
                     STREAM_EXT_SOURCE_IDENTITY_MAX_TAG_COND_LEN];
    int32_t dkLen = 0;
    streamBuildRefKey(w, dedupKey, &dkLen);

    int32_t *pExistIdx = (int32_t *)taosHashGet(dedupMap, dedupKey, dkLen);
    if (pExistIdx != NULL) {
      origToDedupIdx[i] = *pExistIdx;
    } else {
      int32_t newIdx = (int32_t)taosArrayGetSize(dedupItems);
      if (taosArrayPush(dedupItems, w) == NULL) return terrno;
      if (taosHashPut(dedupMap, dedupKey, dkLen, &newIdx, sizeof(newIdx)) != 0) return terrno;
      origToDedupIdx[i] = newIdx;
    }
  }
  *pCacheHits = cacheHits;
  return 0;
}

void streamDbRouteMemoInit(SStreamDbRouteMemo *pMemo) {
  memset(pMemo, 0, sizeof(*pMemo));
}

// Returns the memoized response for dbFName, or NULL on a miss.
SUseDbRsp *streamDbRouteMemoGet(SStreamDbRouteMemo *pMemo, const char *dbFName) {
  if (pMemo == NULL || dbFName == NULL) return NULL;

  for (int32_t i = 0; i < pMemo->num; ++i) {
    if (strcmp(pMemo->slots[i].dbFName, dbFName) == 0) return pMemo->slots[i].pRsp;
  }
  if (pMemo->pOverflow == NULL) return NULL;

  SUseDbRsp **ppRsp = (SUseDbRsp **)taosHashGet(pMemo->pOverflow, dbFName, strlen(dbFName));
  return (ppRsp == NULL) ? NULL : *ppRsp;
}

// Takes ownership of pRsp. Returns 0 when the memo now owns it; on any failure,
// including TSDB_CODE_DUP_KEY, the caller keeps ownership and must release pRsp
// after use.
int32_t streamDbRouteMemoPut(SStreamDbRouteMemo *pMemo, const char *dbFName, SUseDbRsp *pRsp) {
  if (pMemo == NULL || dbFName == NULL || pRsp == NULL) return TSDB_CODE_INVALID_PARA;

  if (pMemo->num < STREAM_VTB_LOCAL_DB_ROUTE_MAX) {
    tstrncpy(pMemo->slots[pMemo->num].dbFName, dbFName, sizeof(pMemo->slots[0].dbFName));
    pMemo->slots[pMemo->num].pRsp = pRsp;
    pMemo->num++;
    return TSDB_CODE_SUCCESS;
  }

  if (pMemo->pOverflow == NULL) {
    pMemo->pOverflow = taosHashInit(STREAM_VTB_LOCAL_DB_ROUTE_MAX,
                                    taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), false, HASH_NO_LOCK);
    if (pMemo->pOverflow == NULL) return terrno;
  }

  int32_t code = taosHashPut(pMemo->pOverflow, dbFName, strlen(dbFName), &pRsp, sizeof(pRsp));
  if (code == TSDB_CODE_DUP_KEY) {
    // The memo already holds an identical response and answers later lookups
    // with it. pRsp stays owned by the caller, which still routes with it and
    // releases it afterwards: freeing it here and reporting success would hand
    // the caller a response the memo had already freed.
    stDebug("%s db route memo already holds db:%s, keep caller ownership", __func__, dbFName);
    return TSDB_CODE_DUP_KEY;
  }
  return code;
}

void streamDbRouteMemoDestroy(SStreamDbRouteMemo *pMemo) {
  if (pMemo == NULL) return;

  for (int32_t i = 0; i < pMemo->num; ++i) {
    if (pMemo->slots[i].pRsp != NULL) {
      tFreeSUsedbRsp(pMemo->slots[i].pRsp);
      taosMemoryFree(pMemo->slots[i].pRsp);
      pMemo->slots[i].pRsp = NULL;
    }
  }
  pMemo->num = 0;

  if (pMemo->pOverflow != NULL) {
    void *p = NULL;
    while ((p = taosHashIterate(pMemo->pOverflow, p)) != NULL) {
      SUseDbRsp *pRsp = *(SUseDbRsp **)p;
      if (pRsp != NULL) {
        tFreeSUsedbRsp(pRsp);
        taosMemoryFree(pRsp);
      }
    }
    taosHashCleanup(pMemo->pOverflow);
    pMemo->pOverflow = NULL;
  }
}

static void streamLogTimeAlignRefError(SVnode *vnode, const SResolveWorkItem *work, int64_t txnId, int32_t code);

// Phase 2 of streamCallResolveBatched: route each dedup item to its target vg
// (via the mnode cache or live lookup) and bucket the dedup-index into
// vg2Idx[vgId]. Also records the SEpSet per vg in vg2Ep for the fan-out phase.
//
// Routing info is a property of the db, not of the item, while one batch can
// hold a very large number of items: one per (uid x ref column/tag) plus one per
// chain hop. When the caller passes pCache == NULL (the tag-only chain resolver)
// every item used to issue its own TDMT_MND_GET_DB_INFO to mnode, so resolving a
// virtual super table with N children and k ref tags became N*k mnode
// round-trips in one call.
//
// pMemo is owned by the resolve call (not by this pass) so it survives uid
// chunks: a whole resolve pays at most one GET_DB_INFO per distinct db.
static int32_t streamBatchRouteToVgs(SVnode *pVnode, SStreamVTableInfoCache *pCache, SArray *dedupItems,
                                     SHashObj *vg2Idx, SHashObj *vg2Ep, SStreamDbRouteMemo *pMemo, bool requireLocal,
                                     int64_t txnId) {
  int32_t acctId = 0;
  if (sscanf(pVnode->config.dbname, "%d.", &acctId) != 1) return TSDB_CODE_INVALID_PARA;

  int32_t code        = TSDB_CODE_SUCCESS;
  int32_t dedupN      = (int32_t)taosArrayGetSize(dedupItems);

  for (int32_t i = 0; i < dedupN; ++i) {
    SResolveWorkItem *w = taosArrayGet(dedupItems, i);

    char dbFName[TSDB_DB_FNAME_LEN] = {0};
    (void)tsnprintf(dbFName, sizeof(dbFName), "%d.%s", acctId, w->refDbName);

    SUseDbRsp *pRsp = streamDbRouteMemoGet(pMemo, dbFName);
    bool       owned = (pRsp != NULL);  // cache or memo already owns it

    if (pRsp == NULL) {
      // A remote database can be recreated under the same name. Share its
      // data-column route across this resolve only, including all uid chunks.
      bool crossDb = w->kind == STREAM_VREF_KIND_COL &&
                     strcmp(dbFName, pVnode->config.dbname) != 0;
      SStreamVTableInfoCache *shared = crossDb ? NULL : pCache;
      code = streamGetOrFetchDbVgInfo(pVnode, shared, dbFName, &pRsp);
      if (code != 0) {
        if (requireLocal && code == TSDB_CODE_MND_DB_NOT_EXIST) {
          streamLogTimeAlignRefError(pVnode, w, txnId, code);
        }
        stError("vgId:%d %s uid=%" PRId64 " getDbVgInfo db=%s rc=0x%x -> propagate",
                TD_VID(pVnode), __func__, w->originVtbUid, dbFName, code);
        goto _end;
      }
      if (shared != NULL && shared->dbVgInfo != NULL) {
        owned = true;  // the shared cache owns the response
      } else {
        int32_t memoRc = streamDbRouteMemoPut(pMemo, dbFName, pRsp);
        owned = (memoRc == TSDB_CODE_SUCCESS);
        if (!owned) {
          // The memo did not take ownership (duplicate db entry or overflow
          // hash failure), so pRsp stays private to this item and is released
          // after routing below.
          if (memoRc == TSDB_CODE_DUP_KEY) {
            stDebug("vgId:%d %s uid=%" PRId64 " route memo dup db=%s -> per-item response",
                    TD_VID(pVnode), __func__, w->originVtbUid, dbFName);
          } else {
            stWarn("vgId:%d %s uid=%" PRId64 " route memo put db=%s rc=0x%x -> per-item response",
                   TD_VID(pVnode), __func__, w->originVtbUid, dbFName, memoRc);
          }
        }
      }
    }

    int32_t vgId  = 0;
    SEpSet  epSet = {0};
    int32_t rc = streamRouteTableToVg(pRsp, dbFName, w->refTableName, &vgId, &epSet);
    if (!owned) {
      // The memo did not take ownership (duplicate entry or OOM): this response
      // stays private to the current item.
      tFreeSUsedbRsp(pRsp);
      taosMemoryFree(pRsp);
    }
    if (rc != 0) {
      stError("vgId:%d %s uid=%" PRId64 " routeTableToVg db=%s tb=%s rc=0x%x -> propagate",
              TD_VID(pVnode), __func__, w->originVtbUid, dbFName, w->refTableName, rc);
      code = rc;
      goto _end;
    }

    SArray **ppList = (SArray **)taosHashGet(vg2Idx, &vgId, sizeof(vgId));
    SArray  *pList  = NULL;
    if (ppList == NULL) {
      pList = taosArrayInit(4, sizeof(int32_t));
      if (pList == NULL) {
        code = terrno;
        goto _end;
      }
      if (taosHashPut(vg2Idx, &vgId, sizeof(vgId), &pList, sizeof(pList)) != 0) {
        taosArrayDestroy(pList);
        code = terrno;
        goto _end;
      }
      if (taosHashPut(vg2Ep, &vgId, sizeof(vgId), &epSet, sizeof(epSet)) != 0) {
        code = terrno;
        goto _end;
      }
    } else {
      pList = *ppList;
    }
    if (taosArrayPush(pList, &i) == NULL) {
      code = terrno;
      goto _end;
    }
  }

_end:
  return code;
}

// Phase 3a sub-step: run the local vg's items synchronously via vnodeResolveOneHop.
// Returns the first OOM (if any); other per-item errors are stashed in dst->code
// without aborting the loop, matching the original behavior.
static int32_t streamBatchExecuteLocalVg(SVnode *pVnode, SArray *dedupItems, SArray *pList,
                                         int64_t txnId, SArray *dedupRspItems) {
  int32_t cnt = (int32_t)taosArrayGetSize(pList);
  for (int32_t j = 0; j < cnt; ++j) {
    int32_t           pos = *(int32_t *)taosArrayGet(pList, j);
    SResolveWorkItem *w   = taosArrayGet(dedupItems, pos);
    SVTableRefResolveItem q = {0};
    q.kind   = w->kind;
    q.hasRef = true;
    q.refType = w->refType;
    tstrncpy(q.refSourceName, w->refSourceName, TSDB_EXT_SOURCE_NAME_LEN);
    tstrncpy(q.refSchemaName, w->refSchemaName, TSDB_EXT_SOURCE_SCHEMA_LEN);
    tstrncpy(q.refDbName,    w->refDbName,    TSDB_DB_NAME_LEN);
    tstrncpy(q.refTableName, w->refTableName, TSDB_TABLE_NAME_LEN);
    tstrncpy(q.refColName,   w->refColName,   TSDB_COL_NAME_LEN);
    SVTableRefResolveRspItem *dst = taosArrayGet(dedupRspItems, pos);
    int32_t one = vnodeResolveOneHop(pVnode, &q, txnId, dst);
    if (one != 0) {
      dst->code = one;
      if (one == TSDB_CODE_OUT_OF_MEMORY || one == TSDB_CODE_OPS_NOT_SUPPORT) return one;
    }
  }
  return 0;
}

// Phase 3 of streamCallResolveBatched: fan-out one RPC per remote vg + drain.
// See the header comment of streamCallResolveBatched for the concurrency model.
//
// Signalling: a single heap-allocated SStreamFanoutSync (binary sem + atomic
// pending + atomic refs) is shared across every fired RPC handle.
//   - pending gates the sem post: the cb that drives pending->0 posts the sem.
//   - refs gates sync lifetime: driver holds 1, each successful fire holds 1,
//     whichever side drives refs->0 destroys the sync.
//
// Wait uses tsem2_timewait. On timeout the driver atomically hands off each
// still-INFLIGHT handle to its (future) cb via a per-handle state CAS, so
// late cbs free both their handle and (when last) the shared sync without
// touching driver-frame storage. The driver then releases its sync ref and
// returns TSDB_CODE_TIMEOUT_ERROR.
static int32_t streamBatchFanoutDrain(SVnode *pVnode, int64_t ver, SArray *dedupItems,
                                      SHashObj *vg2Idx, SHashObj *vg2Ep, int64_t txnId,
                                      SArray *dedupRspItems) {
  int32_t            code        = 0;
  void              *pIter       = NULL;
  SStreamFanoutSync *pSync       = NULL;
  SArray            *rpcHandles  = NULL;

  // Pre-reserve capacity equal to the number of remote vgs so taosArrayPush
  // does not need to grow / allocate during fan-out.
  int32_t nRemoteVgs = taosHashGetSize(vg2Idx);
  if (nRemoteVgs < 1) nRemoteVgs = 1;
  rpcHandles = taosArrayInit(nRemoteVgs, sizeof(SStreamVgRpcHandle *));
  if (rpcHandles == NULL) {
    code = terrno;
    stError("vgId:%d %s init rpcHandles failed: code=0x%x", TD_VID(pVnode), __func__, code);
    goto _exit;
  }

  pSync = streamFanoutSyncCreate();
  if (pSync == NULL) {
    code = terrno;
    stError("vgId:%d %s create sync failed: code=0x%x", TD_VID(pVnode), __func__, code);
    goto _exit;
  }
  // Reserve a "fan-out in progress" slot so `pending` cannot transiently
  // hit 0 between firing handles; released right before tsem2_timewait.
  atomic_store_32(&pSync->pending, 1);
  // Driver holds one lifetime ref; each successful fire adds one. Whichever
  // party drives refs->0 calls streamFanoutSyncDestroy.
  atomic_store_32(&pSync->refs, 1);

  // Phase 3a: process local-vg in-process; fire async RPC for each remote vg.
  // On any error, stop iterating immediately and jump to cleanup; already
  // fired RPCs are still drained in _exit to preserve callback ownership.
  pIter = taosHashIterate(vg2Idx, NULL);
  while (pIter != NULL) {
    SArray  *pList  = *(SArray **)pIter;
    size_t   keyLen = 0;
    int32_t *pVgKey = (int32_t *)taosHashGetKey(pIter, &keyLen);
    int32_t  vgId   = *pVgKey;
    SEpSet  *pEpSet = (SEpSet *)taosHashGet(vg2Ep, &vgId, sizeof(vgId));

    if (vgId == TD_VID(pVnode)) {
      int32_t rc = streamBatchExecuteLocalVg(pVnode, dedupItems, pList, txnId, dedupRspItems);
      stTrace("vgId:%d %s local-vg done: targetVgId=%d items=%d rc=0x%x", TD_VID(pVnode),
              __func__, vgId, (int32_t)taosArrayGetSize(pList), rc);
      if (rc != 0) {
        code = rc;
        stError("vgId:%d %s local-vg failed: targetVgId=%d code=0x%x",
                TD_VID(pVnode), __func__, vgId, code);
        goto _exit;
      }
    } else {
      // Pre-allocate and push the handle BEFORE firing. This way the only
      // race-free failure modes are alloc/push (no RPC in flight) and
      // prepare-fire (handle owned by array; cleanup loop frees it).
      SStreamVgRpcHandle *h = taosMemoryCalloc(1, sizeof(SStreamVgRpcHandle));
      if (h == NULL) {
        code = terrno;
        stError("vgId:%d %s alloc handle failed: targetVgId=%d code=0x%x",
                TD_VID(pVnode), __func__, vgId, code);
        goto _exit;
      }
      h->vgId      = vgId;
      h->state     = VG_HANDLE_INFLIGHT;  // explicit; calloc already zeroed it
      h->indexList = pList;
      h->ctx.pSync = pSync;

      if (taosArrayPush(rpcHandles, &h) == NULL) {
        // Capacity was pre-reserved above so this should not happen.
        code = terrno;
        stError("vgId:%d %s push handle failed: targetVgId=%d code=0x%x",
                TD_VID(pVnode), __func__, vgId, code);
        streamDestroyVgRpcHandle(&h);
        goto _exit;
      }

      int32_t rc = streamPrepareAndFireOneVgResolve(pVnode, pEpSet, ver, txnId,
                                                    dedupItems, pList, h);
      if (rc != 0) {
        // h is already in rpcHandles; the cleanup loop in _exit frees it.
        // No callback fired, so sync counters are untouched.
        code = rc;
        stError("vgId:%d %s prepare/fire failed: targetVgId=%d code=0x%x",
                TD_VID(pVnode), __func__, vgId, code);
        goto _exit;
      }
    }
    pIter = taosHashIterate(vg2Idx, pIter);
  }

_exit:
  if (pIter != NULL) {
    taosHashCancelIterate(vg2Idx, pIter);
    pIter = NULL;
  }

  // Phase 3b: release the driver's pending reservation, then either skip
  // the wait (nothing in flight), wait normally, or time out and hand off.
  if (pSync != NULL) {
    int32_t remaining = atomic_sub_fetch_32(&pSync->pending, 1);
    stTrace("vgId:%d %s drain release: remaining=%d", TD_VID(pVnode), __func__, remaining);
    if (remaining != 0) {
      int32_t waitRc = tsem2_timewait(&pSync->sem, STREAM_VTB_RPC_TIMEOUT_MS);
      if (waitRc != 0) {
        // Real timeout (a post racing exactly with the deadline would have
        // been consumed by timewait itself). Atomically abandon every still
        // in-flight handle. Each successful CAS transfers ownership of that
        // handle to its (future) cb.
        stWarn("vgId:%d %s fan-out timed out after %dms; abandoning in-flight handles",
               TD_VID(pVnode), __func__, STREAM_VTB_RPC_TIMEOUT_MS);
        if (rpcHandles != NULL) {
          int32_t nHandles = (int32_t)taosArrayGetSize(rpcHandles);
          for (int32_t i = 0; i < nHandles; ++i) {
            SStreamVgRpcHandle **pSlot = (SStreamVgRpcHandle **)taosArrayGet(rpcHandles, i);
            SStreamVgRpcHandle  *h     = *pSlot;
            if (h == NULL) continue;
            int8_t prev = atomic_val_compare_exchange_8(&h->state,
                                                        VG_HANDLE_INFLIGHT,
                                                        VG_HANDLE_DRIVER_GONE);
            if (prev == VG_HANDLE_INFLIGHT) {
              // Handoff succeeded: cb will free this handle when it eventually
              // fires. Null the slot so the cleanup loop below skips it.
              *pSlot = NULL;
            }
            // else: cb already completed (state == VG_HANDLE_CB_DONE); the
            // driver still owns h and the cleanup loop will destroy it.
          }
        }
        code = TSDB_CODE_TIMEOUT_ERROR;
      }
    }
  }

  // Phase 3c: preserve the first error, but still scatter every callback that
  // completed successfully and is still owned by this thread. A sibling RPC
  // error or timeout must not hide a new physical UID returned by another
  // remote vgroup. NULL slots (abandoned on timeout) are owned by cbs.
  if (rpcHandles != NULL) {
    int32_t nHandles = (int32_t)taosArrayGetSize(rpcHandles);
    for (int32_t i = 0; i < nHandles; ++i) {
      SStreamVgRpcHandle **pSlot = (SStreamVgRpcHandle **)taosArrayGet(rpcHandles, i);
      SStreamVgRpcHandle  *h     = *pSlot;
      if (h == NULL) continue;
      if (atomic_load_8(&h->state) == VG_HANDLE_CB_DONE) {
        int32_t rc = streamScatterOneVgResolve(pVnode, h, dedupRspItems);
        stTrace("vgId:%d %s remote-vg done: targetVgId=%d items=%d rc=0x%x", TD_VID(pVnode),
                __func__, h->vgId, (int32_t)taosArrayGetSize(h->indexList), rc);
        if (rc != 0 && code == 0) {
          code = rc;
          stError("vgId:%d %s scatter failed: targetVgId=%d code=0x%x",
                  TD_VID(pVnode), __func__, h->vgId, code);
        } else if (rc != 0) {
          stWarn("vgId:%d %s scatter failed after first error: targetVgId=%d code=0x%x first=0x%x",
                 TD_VID(pVnode), __func__, h->vgId, rc, code);
        }
      }
      streamDestroyVgRpcHandle(&h);
      *pSlot = NULL;
    }
    taosArrayDestroy(rpcHandles);
  }

  // Release the driver's lifetime ref on the sync. If any cbs are still
  // pending (timeout path), the last one frees it; otherwise this call
  // does. After this point pSync must not be touched.
  TAOS_UNUSED(streamFanoutSyncRelease(pSync));
  return code;
}

// Phase 4 of streamCallResolveBatched: publish per-(table,col) results into
// the tblRefCache (so future hops in this resolve cycle see them) and scatter
// dedup results back to the caller's outRspItems[] positions, deep-copying
// tagData since one dedup slot may fan out to multiple original positions.
static int32_t streamBatchScatterAndPublish(SStreamVTableInfoCache *pCache, SArray *dedupItems,
                                            SArray *dedupRspItems, int32_t *origToDedupIdx,
                                            int32_t n, SArray *outRspItems) {
  int32_t dedupN = (int32_t)taosArrayGetSize(dedupItems);
  for (int32_t i = 0; i < dedupN; ++i) {
    SResolveWorkItem         *w   = taosArrayGet(dedupItems, i);
    SVTableRefResolveRspItem *rsp = taosArrayGet(dedupRspItems, i);
    if (rsp->code == TSDB_CODE_OPS_NOT_SUPPORT) {
      stError("%s external column filter rejected, table:%s.%s, column:%s", __func__, w->refDbName,
              w->refTableName, w->refColName);
      return rsp->code;
    }
    streamTblRefCacheInsertEx(pCache, w->refDbName, w->refTableName, w->refColName, w->kind,
                              w->tagCondJson, w->tagCondLen, rsp);
  }

  for (int32_t i = 0; i < n; ++i) {
    int32_t dedupIdx = origToDedupIdx[i];
    if (dedupIdx < 0) continue;  // already filled from cache in Phase 1
    SVTableRefResolveRspItem *src = taosArrayGet(dedupRspItems, dedupIdx);
    SVTableRefResolveRspItem *dst = taosArrayGet(outRspItems, i);
    int32_t rc = streamWriteRspItemDeepCopy(src, dst);
    if (rc != 0) {
      // OOM during scatter: dst has incomplete tagData; propagate error so
      // the caller can fail the batch rather than return corrupted results.
      return rc;
    }
  }
  return 0;
}

//
// streamCallResolveBatched: drive one hop of resolution with table-level dedup.
//
// Optimization (Issue 4): instead of sending per-(table,column) items blindly,
// we (a) check the local tblRefCache first, (b) deduplicate by (db,table,col)
// so the same physical column is only resolved once per RPC round, and (c) cache
// the results for use in subsequent hops.
//
// Concurrency (review finding #4): remote per-vg RPCs are FAN-OUT  -  phase 3a
// fires all asyncSends in a tight loop, phase 3b drains every fired handle.
// Total wall time is bounded by max(per-vg RTT) instead of sum(per-vg RTT).
// The local vg (if present) is still processed synchronously in phase 3a since
// it bypasses RPC entirely.
//
// H2 v0.5 strict: any per-vg routing/RPC failure is propagated upward as the
// return value. Per-item business errors are still reported through
// outRspItems[i].code so the caller can include the originating uid/cid in
// its log; the caller (streamResolveVTableRefChain) decides how to react.
//
// Returns 0 on success; non-zero on OOM, routing, or RPC failure.
//
// This driver is intentionally thin  -  each phase lives in its own helper
// (streamBatchTryCacheAndDedup / streamBatchRouteToVgs / streamBatchFanoutDrain
// / streamBatchScatterAndPublish) so the per-phase invariants are easier to
// read and modify in isolation.
static int32_t streamCallResolveBatched(SVnode *pVnode, SStreamVTableInfoCache *pCache, int64_t ver, SArray *batch,
                                        int64_t txnId, SArray *outRspItems, SStreamDbRouteMemo *pMemo,
                                        bool requireLocal, SStreamVTableResolveFailureSet **ppFailures) {
  int32_t   code     = 0;
  SHashObj *vg2Idx   = NULL;  // key: int32_t vgId, value: SArray<int32_t>* (positions in dedupItems)
  SHashObj *vg2Ep    = NULL;  // key: int32_t vgId, value: SEpSet
  SHashObj *dedupMap = NULL;  // key: "db\0table\0col", value: int32_t (position in dedupItems)
  SArray   *dedupItems    = NULL;  // SArray<SResolveWorkItem> unique items to send
  SArray   *dedupRspItems = NULL;  // SArray<SVTableRefResolveRspItem> responses for dedup items
  int32_t  *origToDedupIdx = NULL;  // batch index -> dedupItems index, or -1 if served from cache
  bool      phase1Done = false;

  int32_t n = (int32_t)taosArrayGetSize(batch);
  stDebug("vgId:%d %s enter: ver=%" PRId64 " txnId:%" PRId64 " batch=%d", TD_VID(pVnode), __func__, ver,
          txnId, n);
  // Pre-size outRspItems with n zero entries so positional writes are safe.
  for (int32_t i = (int32_t)taosArrayGetSize(outRspItems); i < n; ++i) {
    SVTableRefResolveRspItem zero = {0};
    if (taosArrayPush(outRspItems, &zero) == NULL) { code = terrno; goto _end; }
  }

  // ---- Phase 1: cache lookup + dedup ----
  dedupMap   = taosHashInit(n, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), false, HASH_NO_LOCK);
  dedupItems = taosArrayInit(n, sizeof(SResolveWorkItem));
  if (dedupMap == NULL || dedupItems == NULL) { code = terrno; goto _end; }
  origToDedupIdx = taosMemoryCalloc(n, sizeof(int32_t));
  if (origToDedupIdx == NULL) { code = terrno; goto _end; }

  int32_t cacheHits = 0;
  code = streamBatchTryCacheAndDedup(pCache, batch, outRspItems, dedupMap, dedupItems,
                                     origToDedupIdx, &cacheHits);
  if (code != 0) goto _end;
  phase1Done = true;

  int32_t dedupN = (int32_t)taosArrayGetSize(dedupItems);
  stDebug("vgId:%d %s dedup: batch=%d cacheHits=%d dedupItems=%d",
          TD_VID(pVnode), __func__, n, cacheHits, dedupN);
  if (dedupN == 0) goto _end;  // all items served from cache

  // ---- Phase 2: route dedup items to vg groups ----
  vg2Idx = taosHashInit(8, taosGetDefaultHashFunction(TSDB_DATA_TYPE_INT), false, HASH_NO_LOCK);
  vg2Ep  = taosHashInit(8, taosGetDefaultHashFunction(TSDB_DATA_TYPE_INT), false, HASH_NO_LOCK);
  if (vg2Idx == NULL || vg2Ep == NULL) { code = terrno; goto _end; }
  code = streamBatchRouteToVgs(pVnode, pCache, dedupItems, vg2Idx, vg2Ep, pMemo, requireLocal, txnId);
  if (code != 0) goto _end;

  // ---- Phase 3: fan-out + drain ----
  dedupRspItems = taosArrayInit(dedupN, sizeof(SVTableRefResolveRspItem));
  if (dedupRspItems == NULL) { code = terrno; goto _end; }
  for (int32_t i = 0; i < dedupN; ++i) {
    SVTableRefResolveRspItem zero = {0};
    if (taosArrayPush(dedupRspItems, &zero) == NULL) { code = terrno; goto _end; }
  }
  code = streamBatchFanoutDrain(pVnode, ver, dedupItems, vg2Idx, vg2Ep, txnId, dedupRspItems);
  if (code != 0) {
    stError("vgId:%d %s fan-out failed: rc=0x%x", TD_VID(pVnode), __func__, code);
    goto _end;
  }

  // ---- Phase 4: publish to cache + scatter to outRspItems ----
  code = streamBatchScatterAndPublish(pCache, dedupItems, dedupRspItems, origToDedupIdx, n, outRspItems);
  if (code != 0) {
    stError("vgId:%d %s scatter failed (OOM): rc=0x%x", TD_VID(pVnode), __func__, code);
  }

_end:
  if (code != TSDB_CODE_SUCCESS && phase1Done) {
    int32_t recordCode = streamRecordCompletedBatchResults(ppFailures, batch, outRspItems, dedupRspItems,
                                                           origToDedupIdx, n);
    if (recordCode != TSDB_CODE_SUCCESS) {
      stError("vgId:%d %s record completed results failed: rc=0x%x, keep first error:0x%x",
              TD_VID(pVnode), __func__, recordCode, code);
    }
  }
  stDebug("vgId:%d %s exit: code=0x%x", TD_VID(pVnode), __func__, code);
  taosMemoryFreeClear(origToDedupIdx);
  if (vg2Idx != NULL) {
    void *p = taosHashIterate(vg2Idx, NULL);
    while (p != NULL) {
      taosArrayDestroy(*(SArray **)p);
      p = taosHashIterate(vg2Idx, p);
    }
    taosHashCleanup(vg2Idx);
  }
  if (vg2Ep != NULL) taosHashCleanup(vg2Ep);
  if (dedupMap != NULL) taosHashCleanup(dedupMap);
  taosArrayDestroy(dedupItems);
  if (dedupRspItems != NULL) {
    // Free any remaining tagData in dedup responses that were not transferred
    int32_t sz = (int32_t)taosArrayGetSize(dedupRspItems);
    for (int32_t i = 0; i < sz; ++i) {
      SVTableRefResolveRspItem *r = taosArrayGet(dedupRspItems, i);
      taosMemoryFreeClear(r->tagData);
      taosMemoryFreeClear(r->nextRef.tagCondJson);
    }
    taosArrayDestroy(dedupRspItems);
  }
  return code;
}

// Function A: drive multi-hop chain resolution for a batch of vtable uids on the
// triggering vnode. Cross-vgId version: groups each batch by target vgId, then
// dispatches one TDMT_VND_VTABLE_REF_RESOLVE RPC per group via streamCallResolveBatched.
//
// H2 v0.5 strict error policy:
//   - top-level uid not in local meta (or not a vtable type) -> warn + skip
//     that uid; function returns 0 and uid simply has no entry in *ppUid2Result.
//   - any other error (mid-chain table/col/tag missing, RPC failure, OOM,
//     hop > MAX_HOPS, ref-triple inconsistency) -> A returns the underlying
//     errCode; caller (reader -> trigger -> mnode) propagates and fail-fasts.
// pCache (optional): caches db routing info (SUseDbRsp) across calls.
// pReaderInfo (optional): when vtbUids is NULL/empty, all live uids are pulled from
//                          qStreamGetTableArrayList(pReaderInfo). If both are NULL/empty
//                          this function returns INVALID_PARA.
// Output: *ppUid2Result is a fresh SSHashObj<uid -> SVTableResolveResult*>;
// caller owns it and must use streamVTableResolveResultDestroy + tSimpleHashCleanup.
// Only needed after a dependency fails. Resolve its virtual name locally so a multi-hop
// failure identifies both the column in the stream and the missing table at the failing hop.
static void streamLogTimeAlignRefError(SVnode *vnode, const SResolveWorkItem *work, int64_t txnId, int32_t code) {
  SMetaReader reader = {0};
  char        table[TSDB_TABLE_NAME_LEN] = "?";
  char        column[TSDB_COL_NAME_LEN] = "?";
  bool        tag = work->kind == STREAM_VREF_KIND_TAG;
  metaReaderDoInit(&reader, vnode->pMeta, META_READER_LOCK, txnId);
  if (metaReaderGetTableEntryByUid(&reader, work->originVtbUid) == 0) {
    SMetaEntry *entry = &reader.me;
    if (entry->name) tstrncpy(table, entry->name, sizeof(table));
    const SSchemaWrapper *schema = NULL;
    if (entry->type == TSDB_VIRTUAL_NORMAL_TABLE) {
      schema = tag ? &entry->ntbEntry.schemaTag : &entry->ntbEntry.schemaRow;
    } else if (entry->type == TSDB_VIRTUAL_CHILD_TABLE) {
      const SSchema *own = tag ? entry->own.pOwnTagSchemas : entry->own.pOwnColSchemas;
      int32_t        nOwn = tag ? entry->own.nOwnTags : entry->own.nOwnCols;
      for (int32_t i = 0; i < nOwn; ++i) {
        if (own[i].colId == work->originCid) {
          tstrncpy(column, own[i].name, sizeof(column));
          break;
        }
      }
      tb_uid_t suid = entry->ctbEntry.suid;
      tDecoderClear(&reader.coder);
      if (metaReaderGetTableEntryByUid(&reader, suid) == 0 && reader.me.type == TSDB_SUPER_TABLE) {
        schema = tag ? &reader.me.stbEntry.schemaTag : &reader.me.stbEntry.schemaRow;
      }
    }
    for (int32_t i = 0; schema && i < schema->nCols; ++i) {
      if (schema->pSchema[i].colId == work->originCid) {
        tstrncpy(column, schema->pSchema[i].name, sizeof(column));
        break;
      }
    }
  }
  metaReaderClear(&reader);
  stError("vgId:%d TIME_ALIGN virtual table %s uid=%" PRId64 " column=%s cid=%d source=%s.%s.%s: %s", TD_VID(vnode),
          table, work->originVtbUid, column, work->originCid, work->refDbName, work->refTableName, work->refColName,
          tstrerror(code));
}

static int32_t streamRefDbPrecision(SVnode *vnode, SStreamDbRouteMemo *memo,
                                    const char *db, int8_t *precision) {
  const char *sep = strchr(vnode->config.dbname, '.');
  if (sep == NULL) return TSDB_CODE_INVALID_PARA;
  if (strcmp(sep + 1, db) == 0) {
    *precision = vnode->config.tsdbCfg.precision;
    return TSDB_CODE_SUCCESS;
  }

  char name[TSDB_DB_FNAME_LEN] = {0};
  int32_t len = (int32_t)(sep - vnode->config.dbname);
  (void)tsnprintf(name, sizeof(name), "%.*s.%s", len, vnode->config.dbname, db);
  SUseDbRsp *route = streamDbRouteMemoGet(memo, name);
  if (route && route->precision >= TSDB_MIN_PRECISION &&
      route->precision <= TSDB_MAX_PRECISION) {
    *precision = route->precision;
    return TSDB_CODE_SUCCESS;
  }

  // A legacy reply or a failed memo insert must not imply milliseconds.
  SUseDbRsp *fresh = NULL;
  int32_t code = streamFetchDbVgInfo(vnode, name, &fresh);
  if (code != TSDB_CODE_SUCCESS) return code;
  if (fresh->precision < TSDB_MIN_PRECISION ||
      fresh->precision > TSDB_MAX_PRECISION ||
      (route && route->uid != fresh->uid)) {
    code = TSDB_CODE_INVALID_MSG;
  } else {
    *precision = fresh->precision;
    if (route) {
      route->precision = fresh->precision;
    } else if (streamDbRouteMemoPut(memo, name, fresh) == TSDB_CODE_SUCCESS) {
      return TSDB_CODE_SUCCESS;
    }
  }
  tFreeSUsedbRsp(fresh);
  taosMemoryFree(fresh);
  return code;
}

// Consume one hop's rspItems[]: for each (workItem, rspItem) pair, either
// propagate the per-item error, materialize the terminated result into
// uid2Result (colMap or tagMap), or push the follow-up work item into
// nextWorkList. This helper takes ownership of every rspItem.tagData (frees
// it on every path) so the caller only has to manage the array itself.
static int32_t streamConsumeOneHopResults(SVnode *pVnode, int32_t hop, SArray *workList, SArray *rspItems,
                                          SSHashObj *uid2Result, SArray *nextWorkList,
                                          SStreamVTableResolveFailureSet **ppFailures, int32_t *pFirstItemErr,
                                          bool requireLocal, int64_t txnId,
                                          SStreamDbRouteMemo *memo,
                                          SStreamTriggerReaderInfo *reader) {
  int32_t bn = (int32_t)taosArrayGetSize(workList);
  if (requireLocal) {
    // Fail-fast still applies to the returned code, but scan the complete hop
    // first so an earlier missing TAG cannot hide a later missing physical COL.
    int32_t firstErr = TSDB_CODE_SUCCESS;
    for (int32_t i = 0; i < bn; ++i) {
      SResolveWorkItem         *w = taosArrayGet(workList, i);
      SVTableRefResolveRspItem *r = taosArrayGet(rspItems, i);
      if (r->code == 0) {
        if (firstErr == TSDB_CODE_SUCCESS && r->nextRef.hasRef &&
            (r->nextRef.refType || r->nextRef.refSourceName[0])) {
          firstErr = TSDB_CODE_STREAM_INVALID_TRIGGER;
          stError("vgId:%d TIME_ALIGN requires a local reference for virtual table uid=%" PRId64
                  " cid=%d source=%s table=%s.%s.%s",
                  TD_VID(pVnode), w->originVtbUid, w->originCid, r->nextRef.refSourceName, r->nextRef.refDbName,
                  r->nextRef.refTableName, r->nextRef.refColName);
        }
        continue;
      }
      int32_t failRc = streamRecordResolveFailure(ppFailures, w, r->code);
      if (failRc != TSDB_CODE_SUCCESS) return failRc;
      if (firstErr == TSDB_CODE_SUCCESS) {
        firstErr = r->code;
        streamLogTimeAlignRefError(pVnode, w, txnId, r->code);
      }
    }
    if (firstErr != TSDB_CODE_SUCCESS) {
      for (int32_t i = 0; i < bn; ++i) {
        SResolveWorkItem         *w = taosArrayGet(workList, i);
        SVTableRefResolveRspItem *r = taosArrayGet(rspItems, i);
        if (r->code != 0) continue;
        int32_t recRc = streamRecordResolvedPhysical(ppFailures, w, r);
        if (recRc != TSDB_CODE_SUCCESS) return recRc;
      }
      return firstErr;
    }
  }

  for (int32_t i = 0; i < bn; ++i) {
    SResolveWorkItem         *w = taosArrayGet(workList, i);
    SVTableRefResolveRspItem *r = taosArrayGet(rspItems, i);

    if (r->code != 0) {
      int32_t failRc = streamRecordResolveFailure(ppFailures, w, r->code);
      if (failRc != TSDB_CODE_SUCCESS) return failRc;
      // H2 v0.5: any per-item business error (mid-chain ref-table missing,
      // ref-col missing, tag changed, etc.) is propagated upward.
      stError("vgId:%d %s hop=%d uid=%" PRId64 " kind=%d cid=%d rspCode=0x%x -> propagate",
              TD_VID(pVnode), __func__, hop, w->originVtbUid, w->kind, w->originCid, r->code);
      // The failing uid keeps no entry in uid2Result, so the caller only sees it as
      // "unresolved". Carry the first item code out so the caller can report the real
      // cause (e.g. REF_TABLE_NOT_EXIST) instead of a generic INVALID_MSG fallback.
      if (pFirstItemErr != NULL && *pFirstItemErr == TSDB_CODE_SUCCESS) {
        *pFirstItemErr = r->code;
      }
      taosMemoryFreeClear(r->tagData);
      continue;
    }

    if (requireLocal && r->nextRef.hasRef && (r->nextRef.refType || r->nextRef.refSourceName[0])) {
      stError("vgId:%d TIME_ALIGN requires a local reference for virtual table uid=%" PRId64
              " cid=%d source=%s table=%s.%s.%s",
              TD_VID(pVnode), w->originVtbUid, w->originCid, r->nextRef.refSourceName, r->nextRef.refDbName,
              r->nextRef.refTableName, r->nextRef.refColName);
      return TSDB_CODE_STREAM_INVALID_TRIGGER;
    }

    // The same source can feed different hosts after dedup or a cache hit.
    int8_t precision = -1;
    if (w->kind == STREAM_VREF_KIND_COL && w->refType == 0) {
      int32_t rc = streamRefDbPrecision(pVnode, memo, w->refDbName, &precision);
      if (rc != TSDB_CODE_SUCCESS) return rc;
      if (!isTimePrecisionCompatible(precision, w->hostPrecision,
                                     TS_PRECISION_NO_LOSS)) {
        if (precision < TSDB_MIN_PRECISION || precision > TSDB_MAX_PRECISION ||
            w->hostPrecision < TSDB_MIN_PRECISION ||
            w->hostPrecision > TSDB_MAX_PRECISION) {
          return TSDB_CODE_INVALID_MSG;
        }
        const char *const units[] = {"ms", "us", "ns"};
        SStreamReaderTask *task = reader ? reader->pTask : NULL;
        int64_t streamId = task ? task->task.streamId : 0;
        stError("vgId:%d stream:%" PRIx64 " vtable:%" PRId64
                " cid:%d hop:%d host precision:%s source:%s.%s.%s precision:%s",
                TD_VID(pVnode), streamId, w->originVtbUid, w->originCid,
                hop + 1, units[w->hostPrecision], w->refDbName, w->refTableName,
                w->refColName, units[precision]);
        return TSDB_CODE_STREAM_VTB_PRECISION_MISMATCH;
      }
    }

    if (r->terminated) {
      SVTableResolveResult *pRes = streamGetOrCreateUidResult(uid2Result, w->originVtbUid);
      if (pRes == NULL) { taosMemoryFreeClear(r->tagData); return terrno; }

      if (w->kind == STREAM_VREF_KIND_COL) {
        SColResolveItem *item = taosMemoryCalloc(1, sizeof(*item));
        if (item == NULL) { taosMemoryFreeClear(r->tagData); return terrno; }
        item->physicalUid = r->physicalUid;
        item->hasRef = r->nextRef.hasRef;
        if (item->hasRef) {
          item->refType = r->nextRef.refType;
          tstrncpy(item->refSourceName, r->nextRef.refSourceName, TSDB_EXT_SOURCE_NAME_LEN);
          tstrncpy(item->refSchemaName, r->nextRef.refSchemaName, TSDB_EXT_SOURCE_SCHEMA_LEN);
          tstrncpy(item->refDbName,    r->nextRef.refDbName,    TSDB_DB_NAME_LEN);
          tstrncpy(item->refTableName, r->nextRef.refTableName, TSDB_TABLE_NAME_LEN);
          tstrncpy(item->refColName,   r->nextRef.refColName,   TSDB_COL_NAME_LEN);
          const char *tagCond = w->tagCondLen > 0 ? w->tagCondJson : r->nextRef.tagCondJson;
          int32_t tagCondLen = w->tagCondLen > 0 ? w->tagCondLen : r->nextRef.tagCondLen;
          if (tagCondLen > 0) {
            if (tagCond == NULL) {
              taosMemoryFree(item);
              taosMemoryFreeClear(r->tagData);
              return TSDB_CODE_INVALID_MSG;
            }
            item->tagCondJson = taosMemoryMalloc((size_t)tagCondLen + 1);
            if (item->tagCondJson == NULL) {
              taosMemoryFree(item);
              taosMemoryFreeClear(r->tagData);
              return terrno;
            }
            memcpy(item->tagCondJson, tagCond, tagCondLen);
            item->tagCondJson[tagCondLen] = '\0';
            item->tagCondLen = tagCondLen;
          }
        }
        // Snapshot old pointer before put; free it only after successful put so
        // the hash never holds a dangling pointer (avoids double-free on cleanup).
        SColResolveItem **ppOld = (SColResolveItem **)tSimpleHashGet(pRes->colMap, &w->originCid, sizeof(w->originCid));
        SColResolveItem  *oldItem = (ppOld && *ppOld) ? *ppOld : NULL;
        if (tSimpleHashPut(pRes->colMap, &w->originCid, sizeof(w->originCid), &item, sizeof(item)) != 0) {
          taosMemoryFreeClear(item->tagCondJson);
          taosMemoryFree(item);
          taosMemoryFreeClear(r->tagData);
          return terrno;
        }
        if (oldItem) {
          taosMemoryFreeClear(oldItem->tagCondJson);
          taosMemoryFree(oldItem);
        }
        stDebug("vgId:%d %s hop=%d uid=%" PRId64 " COL cid=%d TERMINATED hasRef=%d ref=%s.%s.%s -> colMap",
                TD_VID(pVnode), __func__, hop, w->originVtbUid, w->originCid,
                item->hasRef, item->refDbName, item->refTableName, item->refColName);
        taosMemoryFreeClear(r->tagData);
      } else {
        STagValue *tv = taosMemoryCalloc(1, sizeof(*tv));
        if (tv == NULL) { taosMemoryFreeClear(r->tagData); return terrno; }
        tv->fromRef = true;
        tv->type  = r->tagType;
        tv->nLen  = r->tagLen;
        tv->pData = r->tagData;
        r->tagData = NULL;  // ownership transferred to STagValue
        // Snapshot old pointer before put; free it only after successful put so
        // the hash never holds a dangling pointer (avoids double-free on cleanup).
        STagValue **ppOldTag = (STagValue **)tSimpleHashGet(pRes->tagMap, &w->originCid, sizeof(w->originCid));
        STagValue  *oldTag   = (ppOldTag && *ppOldTag) ? *ppOldTag : NULL;
        if (tSimpleHashPut(pRes->tagMap, &w->originCid, sizeof(w->originCid), &tv, sizeof(tv)) != 0) {
          taosMemoryFreeClear(tv->pData);
          taosMemoryFree(tv);
          return terrno;
        }
        if (oldTag) { taosMemoryFreeClear(oldTag->pData); taosMemoryFree(oldTag); }
      }
    } else {
      SResolveWorkItem next = {0};
      next.originVtbUid = w->originVtbUid;
      next.originCid    = w->originCid;
      next.hostPrecision = precision;
      next.kind         = r->nextRef.kind;
      next.refType      = r->nextRef.refType;
      tstrncpy(next.refSourceName, r->nextRef.refSourceName, TSDB_EXT_SOURCE_NAME_LEN);
      tstrncpy(next.refSchemaName, r->nextRef.refSchemaName, TSDB_EXT_SOURCE_SCHEMA_LEN);
      tstrncpy(next.refDbName,    r->nextRef.refDbName,    TSDB_DB_NAME_LEN);
      tstrncpy(next.refTableName, r->nextRef.refTableName, TSDB_TABLE_NAME_LEN);
      tstrncpy(next.refColName,   r->nextRef.refColName,   TSDB_COL_NAME_LEN);
      next.tagCondLen = r->nextRef.tagCondLen > 0 ? r->nextRef.tagCondLen : w->tagCondLen;
      if (next.tagCondLen > 0) {
        const char *tagCond = r->nextRef.tagCondLen > 0 ? r->nextRef.tagCondJson : w->tagCondJson;
        if (tagCond == NULL) {
          taosMemoryFreeClear(r->tagData);
          return TSDB_CODE_INVALID_MSG;
        }
        next.tagCondJson = taosMemoryMalloc((size_t)next.tagCondLen + 1);
        if (next.tagCondJson == NULL) {
          taosMemoryFreeClear(r->tagData);
          return terrno;
        }
        memcpy(next.tagCondJson, tagCond, next.tagCondLen);
        next.tagCondJson[next.tagCondLen] = '\0';
        next.ownsTagCond = true;
      }
      if (taosArrayPush(nextWorkList, &next) == NULL) {
        taosMemoryFreeClear(next.tagCondJson);
        taosMemoryFreeClear(r->tagData);
        return terrno;
      }
      stDebug("vgId:%d %s hop=%d uid=%" PRId64 " kind=%d cid=%d NEXT-HOP -> %s.%s.%s",
              TD_VID(pVnode), __func__, hop, w->originVtbUid, next.kind, w->originCid,
              next.refDbName, next.refTableName, next.refColName);
      taosMemoryFreeClear(r->tagData);
    }
  }
  return 0;
}

// Debug-only dump of the final per-uid resolve result. Pure stDebug; called
// once at the end of streamResolveVTableRefChain to ease post-mortem.
static void streamLogFinalResolveResult(SVnode *pVnode, SSHashObj *uid2Result) {
  void   *p  = NULL;
  int32_t it = 0;
  while ((p = tSimpleHashIterate(uid2Result, p, &it)) != NULL) {
    int64_t               uid = *(int64_t *)tSimpleHashGetKey(p, NULL);
    SVTableResolveResult *res = *(SVTableResolveResult **)p;
    stDebug("vgId:%d %s FINAL uid=%" PRId64 " colMapSz=%d tagMapSz=%d",
            TD_VID(pVnode), __func__, uid,
            tSimpleHashGetSize(res->colMap),
            tSimpleHashGetSize(res->tagMap));
    void *cp = NULL; int32_t ci = 0;
    while ((cp = tSimpleHashIterate(res->colMap, cp, &ci)) != NULL) {
      col_id_t         cid  = *(col_id_t *)tSimpleHashGetKey(cp, NULL);
      SColResolveItem *item = *(SColResolveItem **)cp;
      stDebug("vgId:%d %s   FINAL uid=%" PRId64 " COL cid=%d hasRef=%d ref=%s.%s.%s",
              TD_VID(pVnode), __func__, uid, cid, item ? item->hasRef : -1,
              item ? item->refDbName : "", item ? item->refTableName : "",
              item ? item->refColName : "");
    }
    void *tp = NULL; int32_t ti = 0;
    while ((tp = tSimpleHashIterate(res->tagMap, tp, &ti)) != NULL) {
      col_id_t   cid = *(col_id_t *)tSimpleHashGetKey(tp, NULL);
      STagValue *tv  = *(STagValue **)tp;
      stDebug("vgId:%d %s   FINAL uid=%" PRId64 " TAG cid=%d type=%d nLen=%d",
              TD_VID(pVnode), __func__, uid, cid, tv ? tv->type : -1, tv ? tv->nLen : -1);
    }
  }
}

// Whether this batch's reference results are worth keeping in the call-private
// ref cache. Several refs can converge within the batch or across hops; a
// nonempty batch also needs to be kept when more uids are still unseeded,
// because constant tags contribute no work items and a later sparse batch can
// resolve the very same ref. Empty batches and a final single-ref batch stay on
// the allocation-free path.
bool streamResolveNeedsRefCache(int32_t workItemCnt, bool hasMoreUids) {
  return workItemCnt > 1 || (workItemCnt > 0 && hasMoreUids);
}

// Whether streamResolveVTableRefChain needs the call-private cache view:
// borrowed routing requires a struct to point at it, and cached reference
// results require one as well (see streamResolveNeedsRefCache).
bool streamResolveNeedsPrivateCacheView(const SStreamVTableInfoCache *pShared, bool needsRefCache) {
  return pShared != NULL || needsRefCache;
}

// Build the call-private cache view used by the resolver. Routing info is
// borrowed from the reader cache (db -> vgroup does not depend on the table
// version and is safe to share); ref results are private to this call so a
// concurrent resolve can never free entries this call is still copying. Every
// field of the struct is left in a valid state, so a future callee that takes
// lock/uid2Result fails loudly instead of reading stack garbage.
// pShared may be NULL (tag-only resolve): there is then no routing cache to
// borrow, and the view falls back to the call-level route memo.
// createRefCache == false leaves tblRefCache NULL; callers that cannot yet tell
// whether the ref cache is worth it use streamResolveCacheEnableRefCache() later.
int32_t streamResolveCacheInit(SStreamVTableInfoCache *pOut, const SStreamVTableInfoCache *pShared,
                               bool createRefCache) {
  memset(pOut, 0, sizeof(*pOut));
  taosInitRWLatch(&pOut->lock);
  if (pShared != NULL) {
    pOut->dbVgInfo = pShared->dbVgInfo;  // borrowed: owned by the reader cache
  }

  if (!createRefCache) return TSDB_CODE_SUCCESS;

  return streamResolveCacheEnableRefCache(pOut);
}

// Allocate the ref cache of a call-private view on demand. Idempotent, and a
// no-op for NULL views. Only refs resolved by the current call are ever visible
// here, so enabling it late cannot leak state across calls.
int32_t streamResolveCacheEnableRefCache(SStreamVTableInfoCache *pCache) {
  if (pCache == NULL || pCache->tblRefCache != NULL) return TSDB_CODE_SUCCESS;

  pCache->tblRefCache = taosHashInit(16, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), false, HASH_NO_LOCK);
  if (pCache->tblRefCache == NULL) return TSDB_CODE_OUT_OF_MEMORY;

  taosHashSetFreeFp(pCache->tblRefCache, streamTblRefCacheItemFree);
  return TSDB_CODE_SUCCESS;
}

void streamResolveCacheDestroy(SStreamVTableInfoCache *pCache) {
  if (pCache == NULL) return;
  taosHashCleanup(pCache->tblRefCache);  // NULL-safe
  pCache->tblRefCache = NULL;
  pCache->dbVgInfo    = NULL;            // borrowed, never freed here
}

int32_t streamResolveVTableRefChain(SVnode *pVnode, SStreamVTableInfoCache *pCache,
                                    SStreamTriggerReaderInfo *pReaderInfo, int64_t ver,
                                    SArray *vtbUids, SArray *virtColCids, SArray *virtTagCids,
                                    SSHashObj **ppUid2Result, int64_t txnId) {
  return streamResolveVTableRefChainWithErr(pVnode, pCache, pReaderInfo, ver, vtbUids, virtColCids,
                                            virtTagCids, ppUid2Result, NULL, txnId);
}

static int32_t streamResolveVTableRefs(SVnode *pVnode, SStreamVTableInfoCache *pCache,
                                       SStreamTriggerReaderInfo *pReaderInfo, int64_t ver, SArray *vtbUids,
                                       SArray *virtColCids, SArray *virtTagCids, SSHashObj **ppUid2Result,
                                       int32_t *pItemErr, int64_t txnId, bool requireLocal, bool groupScan,
                                       SSHashObj **missingCandidates, SStreamVTableResolveFailureSet **ppFailures) {
  int32_t    code         = 0;
  int32_t    itemErr      = TSDB_CODE_SUCCESS;
  SArray    *workList     = NULL;
  SArray    *nextWorkList = NULL;
  SArray    *rspItems     = NULL;
  SSHashObj *uid2Result   = NULL;
  SStreamVTableInfoCache resolveCache = {0};
  bool       resolveCacheInited = false;

  SArray    *fullUids     = NULL;

  // db -> routing memo owned by this resolve call, not by one route pass: it
  // also spans uid chunks, so a resolve pays at most one GET_DB_INFO per db.
  SStreamDbRouteMemo routeMemo;
  streamDbRouteMemoInit(&routeMemo);

  bool keepGroupTableName = requireLocal && pReaderInfo && streamHasPartitionTagExpr(pReaderInfo->partitionCols, true);
  if (pVnode == NULL || ppUid2Result == NULL) return TSDB_CODE_INVALID_PARA;
  *ppUid2Result = NULL;
  if (ppFailures != NULL) *ppFailures = NULL;

  stDebug("vgId:%d %s enter: ver=%" PRId64 " vtbUids=%d virtCols=%d virtTags=%d", TD_VID(pVnode),
          __func__, ver, (int32_t)taosArrayGetSize(vtbUids),
          (int32_t)taosArrayGetSize(virtColCids), (int32_t)taosArrayGetSize(virtTagCids));

  // Full-uid branch: pull live uids from the reader's table list.
  if (vtbUids == NULL || taosArrayGetSize(vtbUids) == 0) {
    code = streamCollectActiveVtableUids(pReaderInfo, groupScan, &fullUids);
    if (code != 0) goto _end;
    vtbUids = fullUids;
    stDebug("vgId:%d %s full-uid branch: activeUids=%d", TD_VID(pVnode), __func__, (int32_t)taosArrayGetSize(fullUids));
  }

  SColumnNode *rollup = groupScan && requireLocal && pReaderInfo && pReaderInfo->isRollupReader
                            ? (SColumnNode *)nodesListGetNode(pReaderInfo->pRollupTagCols, 0)
                            : NULL;
  SArray       noCols = {0};
  SArray  pathTag = {.size = 1, .capacity = 1, .elemSize = sizeof(col_id_t), .pData = rollup ? &rollup->colId : NULL};
  int32_t nUid = (int32_t)taosArrayGetSize(vtbUids);

  uid2Result = tSimpleHashInit(64, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT));
  if (uid2Result == NULL) { code = terrno; goto _end; }
  tSimpleHashSetFreeFp(uid2Result, streamVTableResolveResultDestroy);

  workList = taosArrayInit(64, sizeof(SResolveWorkItem));
  if (workList == NULL) { code = terrno; goto _end; }

  // 1. seed work-list, then run the hop loop, per bounded batch. H2 v0.5:
  //    streamPushInitialWorkItemsForUid swallows top-level uid-not-exist (warn
  //    + return 0 without entry); any other error (col/tag not in ref triple,
  //    OOM) is propagated upward so the caller (reader -> trigger -> mnode) can
  //    fail-fast and trigger a redeploy. Batches share workList/uid2Result, so
  //    the merged output is the same as resolving every uid in one pass.
  int32_t uidIdx = 0;
  while (uidIdx < nUid) {
    int32_t seedBegin = uidIdx;
    while (uidIdx < nUid) {
      // Always seed at least one uid per batch; after that, close the batch as
      // soon as either budget (uids or work items) is exhausted.
      if (uidIdx > seedBegin &&
          streamResolveBatchFull(uidIdx - seedBegin, (int32_t)taosArrayGetSize(workList))) {
        break;
      }

      int64_t uid = *(int64_t *)taosArrayGet(vtbUids, uidIdx);
      bool    includeOwn = pReaderInfo == NULL || pReaderInfo->tableType != TSDB_SUPER_TABLE;
      bool    pathOnly = false;
      uint64_t registrationGeneration = 0;
      if (rollup) {
        taosRLockLatch(&pReaderInfo->lock);
        bool retired = !taosHashGet(pReaderInfo->tableList.rollupPaths, &uid, sizeof(uid));
        pathOnly = !taosHashGet(pReaderInfo->tableList.uIdMap, &uid, sizeof(uid));
        registrationGeneration = pReaderInfo->rollupRegistrationGeneration;
        taosRUnLockLatch(&pReaderInfo->lock);
        if (retired) {
          ++uidIdx;
          continue;
        }
      }
      bool    rootMissing = false;
      int32_t rc = streamPushInitialWorkItemsForUid(pVnode, uid, pathOnly ? &noCols : virtColCids,
                                                    pathOnly ? &pathTag : virtTagCids, includeOwn, requireLocal,
                                                    keepGroupTableName, txnId, workList, uid2Result, &rootMissing);
      if (pathOnly && rootMissing && missingCandidates) {
        if (!*missingCandidates)
          *missingCandidates = tSimpleHashInit(8, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT));
        rc = *missingCandidates ? tSimpleHashPut(*missingCandidates, &uid, sizeof(uid), NULL, 0) : terrno;
        if (!rc) {
          // Retire the original path before the batch sends RPCs. Even a same-value WAL publication changes generation.
          taosWLockLatch(&pReaderInfo->lock);
          if (registrationGeneration == pReaderInfo->rollupRegistrationGeneration &&
              !taosHashGet(pReaderInfo->tableList.uIdMap, &uid, sizeof(uid))) {
            rc = qStreamRemoveRegisteredUid(pReaderInfo->tableList.rollupPaths, uid);
          }
          taosWUnLockLatch(&pReaderInfo->lock);
        }
      }
      if (!rc && pathOnly) {
        SVTableResolveResult **result = tSimpleHashGet(uid2Result, &uid, sizeof(uid));
        if (result) (*result)->skipGroupMapping = true;
      }
      if (rc != 0) {
        stError("vgId:%d %s seed uid=%" PRId64 " push rc=0x%x -> propagate (strict)",
                TD_VID(pVnode), __func__, uid, rc);
        code = rc;
        goto _end;
      }
      uidIdx++;
    }
    stDebug("vgId:%d %s after seed: uids=[%d,%d) workListSz=%d uid2ResultSz=%d",
            TD_VID(pVnode), __func__, seedBegin, uidIdx,
            (int32_t)taosArrayGetSize(workList),
            tSimpleHashGetSize(uid2Result));

    // Keep even a single ref for later uid batches. Constant tags do not
    // contribute work items, so sparse batches may each contain just one ref.
    int32_t workItems = (int32_t)taosArrayGetSize(workList);
    bool hasMoreUids = uidIdx < nUid;
    bool cacheRefs = streamResolveNeedsRefCache(workItems, hasMoreUids);
    if (!resolveCacheInited && streamResolveNeedsPrivateCacheView(pCache, cacheRefs)) {
      code = streamResolveCacheInit(&resolveCache, pCache, cacheRefs);
      if (code != TSDB_CODE_SUCCESS) {
        stError("vgId:%d %s create private ref cache failed, code:0x%x", TD_VID(pVnode), __func__, code);
        goto _end;
      }
      resolveCacheInited = true;
      pCache = &resolveCache;
      stDebug("vgId:%d %s private ref cache:%s, shared routing:%d, uids:%d workItems:%d moreUids:%d",
              TD_VID(pVnode), __func__, resolveCache.tblRefCache != NULL ? "on" : "off",
              resolveCache.dbVgInfo != NULL, uidIdx, workItems, hasMoreUids);
    } else if (resolveCacheInited && pCache->tblRefCache == NULL && cacheRefs) {
      // Earlier empty batches only borrowed routing; retain this batch's
      // refs now that another ref can occur in this or a later batch.
      code = streamResolveCacheEnableRefCache(pCache);
      if (code != TSDB_CODE_SUCCESS) {
        stError("vgId:%d %s enable private ref cache failed, code:0x%x", TD_VID(pVnode), __func__, code);
        goto _end;
      }
      stDebug("vgId:%d %s enabled private ref cache, seededUids:%d workItems:%d moreUids:%d", TD_VID(pVnode),
              __func__, uidIdx, workItems, hasMoreUids);
    }

    // 2. main hop loop
    for (int32_t hop = 0; hop < STREAM_VTB_MAX_HOPS; ++hop) {
      int32_t cur = (int32_t)taosArrayGetSize(workList);
      stDebug("vgId:%d %s hop=%d workListSz=%d", TD_VID(pVnode), __func__, hop, cur);
      if (cur == 0) break;

      rspItems = taosArrayInit(cur, sizeof(SVTableRefResolveRspItem));
      if (rspItems == NULL) { code = terrno; goto _end; }

      int32_t rc = streamCallResolveBatched(pVnode, pCache, ver, workList, txnId, rspItems, &routeMemo, requireLocal,
                                            ppFailures);
      if (rc != 0) {
        // H2 v0.5: any error (OOM, routing, RPC) propagates immediately.
        code = rc;
        goto _end;
      }

      nextWorkList = taosArrayInit(cur, sizeof(SResolveWorkItem));
      if (nextWorkList == NULL) { code = terrno; goto _end; }

      code = streamConsumeOneHopResults(pVnode, hop, workList, rspItems, uid2Result, nextWorkList, ppFailures,
                                        &itemErr, requireLocal, txnId,
                                        &routeMemo, pReaderInfo);
      if (code != 0) goto _end;

      SVTableRefResolveRsp completedRsp = {.items = rspItems};
      tFreeSVTableRefResolveRsp(&completedRsp);
      rspItems = NULL;
      streamDestroyResolveWorkList(workList);
      workList     = nextWorkList;
      nextWorkList = NULL;
    }

    // 3. hop overflow: any leftover work-items mean the chain exceeded MAX_HOPS.
    //    H2 v0.5: report TSDB_CODE_STREAM_VTB_REF_TOO_DEEP rather than silently
    //    skipping the offending uids.
    if (workList != NULL) {
      int32_t leftover = (int32_t)taosArrayGetSize(workList);
      if (leftover > 0) {
        for (int32_t i = 0; i < leftover; ++i) {
          SResolveWorkItem *w = taosArrayGet(workList, i);
          stError("vgId:%d %s OVERFLOW uid=%" PRId64 " kind=%d cid=%d ref=%s.%s.%s",
                  TD_VID(pVnode), __func__, w->originVtbUid, w->kind, w->originCid,
                  w->refDbName, w->refTableName, w->refColName);
        }
        stError("vgId:%d %s HOP_OVERFLOW leftover=%d -> propagate TOO_DEEP",
                TD_VID(pVnode), __func__, leftover);
        code = TSDB_CODE_STREAM_VTB_REF_TOO_DEEP;
        goto _end;
      }
    }
  }

  // Final dump: per-uid colMap/tagMap contents.
  streamLogFinalResolveResult(pVnode, uid2Result);

  // Item-level failures leave their uids without a result entry. Hand the first one
  // to the caller so it reports the real cause instead of TSDB_CODE_INVALID_MSG.
  if (pItemErr != NULL) *pItemErr = itemErr;

  *ppUid2Result = uid2Result;
  uid2Result    = NULL;

_end:
  if (code == TSDB_CODE_STREAM_VTB_PRECISION_MISMATCH && pReaderInfo &&
      pReaderInfo->vtbCache) {
    SStreamVTableInfoCache *cache = pReaderInfo->vtbCache;
    taosWLockLatch(&cache->lock);
    cache->terminalError = code;
    taosWUnLockLatch(&cache->lock);
  } else if (code != TSDB_CODE_SUCCESS && pReaderInfo &&
             pReaderInfo->vtbCache && uid2Result) {
    int32_t redeploy = streamCacheCheckPhysicalRedeploy(
        pReaderInfo, virtColCids, uid2Result, ppFailures != NULL ? *ppFailures : NULL,
        missingCandidates != NULL ? *missingCandidates : NULL);
    if (redeploy != TSDB_CODE_SUCCESS) code = redeploy;
  }
  stDebug("vgId:%d %s exit: code=0x%x outUidCnt=%d", TD_VID(pVnode), __func__, code,
          uid2Result ? tSimpleHashGetSize(uid2Result) :
          (*ppUid2Result ? tSimpleHashGetSize(*ppUid2Result) : 0));
  if (fullUids        != NULL) taosArrayDestroy(fullUids);
  if (workList     != NULL) streamDestroyResolveWorkList(workList);
  if (nextWorkList != NULL) streamDestroyResolveWorkList(nextWorkList);
  if (rspItems     != NULL) {
    int32_t m = (int32_t)taosArrayGetSize(rspItems);
    for (int32_t i = 0; i < m; ++i) {
      SVTableRefResolveRspItem *r = taosArrayGet(rspItems, i);
      taosMemoryFreeClear(r->tagData);
      taosMemoryFreeClear(r->nextRef.tagCondJson);
    }
    taosArrayDestroy(rspItems);
  }
  tSimpleHashCleanup(uid2Result);
  if (resolveCacheInited) streamResolveCacheDestroy(&resolveCache);
  streamDbRouteMemoDestroy(&routeMemo);
  if (code == TSDB_CODE_STREAM_VTB_PRECISION_MISMATCH) terrno = code;

  return code;
}

int32_t streamResolveVTableGroupRefs(SVnode *vnode, SStreamTriggerReaderInfo *reader, int64_t ver, SArray *uids,
                                     SArray *cols, SArray *tags, SSHashObj **results) {
  SStreamVTableResolveFailureSet *failures = NULL;
  int32_t    code = streamResolveVTableRefs(vnode, reader->vtbCache, reader, ver, uids, cols, tags, results, NULL, 0,
                                            reader->requireLocalVtableRefs, true, NULL, &failures);
  if (code == TSDB_CODE_SUCCESS) {
    code = streamRestoreUnresolvedBindings(reader->vtbCache, *results, failures);
  }
  if (code == TSDB_CODE_SUCCESS || failures != NULL || code == TSDB_CODE_STREAM_VTB_REF_TABLE_NOT_EXIST ||
      code == TSDB_CODE_STREAM_VTB_REF_COL_NOT_EXIST) {
    int32_t redeploy =
        streamCacheCheckPhysicalRedeploy(reader, cols, code == TSDB_CODE_SUCCESS ? *results : NULL, failures, NULL);
    if (redeploy != TSDB_CODE_SUCCESS) code = redeploy;
  }
  streamDestroyResolveFailureSet(failures);
  return code;
}

int32_t streamResolveVTableRefChainWithErr(SVnode *pVnode, SStreamVTableInfoCache *pCache,
                                           SStreamTriggerReaderInfo *pReaderInfo, int64_t ver, SArray *vtbUids,
                                           SArray *virtColCids, SArray *virtTagCids, SSHashObj **ppUid2Result,
                                           int32_t *pItemErr, int64_t txnId) {
  return streamResolveVTableRefs(pVnode, pCache, pReaderInfo, ver, vtbUids, virtColCids, virtTagCids, ppUid2Result,
                                 pItemErr, txnId, pReaderInfo && pReaderInfo->requireLocalVtableRefs, false, NULL, NULL);
}

// ============================================================================
// vnodeIsVirtualSuperTable
//
// Cheap metadata probe used by executor before it decides whether a tag
// condition may be served from the tag filter caches. TAG values of a virtual
// super table can come from ref chains resolved outside this vg, and a source
// TAG update only invalidates the caches of the source stable, so such
// conditions must not be cached until dependency-driven invalidation exists.
// ============================================================================
bool vnodeIsVirtualSuperTable(void *pVnode, int64_t suid, int64_t txnId) {
  if (pVnode == NULL) return false;

  SVnode *pVn = (SVnode *)pVnode;

  // Fast path: the per-stable stats cache answers the common "ordinary stable" case
  // without decoding the meta entry on every table-list build. The cached flag carries
  // the entry's TABLE_VIRTUAL bit, but a virtual *normal* table sets it too, so a
  // positive answer is confirmed against the entry type below.
  // The stats cache is only meaningful on the committed snapshot: inside a metadata
  // transaction a stable created by that same transaction may not be reflected yet,
  // so fall through to the transaction-aware meta reader instead of returning false.
  if (txnId == 0) {
    int64_t nTables   = 0;
    int8_t  statFlags = 0;
    if (metaGetStbStats(pVnode, suid, &nTables, NULL, &statFlags) != TSDB_CODE_SUCCESS ||
        !TABLE_IS_VIRTUAL(statFlags)) {
      return false;
    }
  }

  SMetaReader mr     = {0};
  bool        isVstb = false;

  metaReaderDoInit(&mr, pVn->pMeta, META_READER_LOCK, txnId);
  if (metaReaderGetTableEntryByUid(&mr, suid) == 0) {
    isVstb = (mr.me.type == TSDB_SUPER_TABLE && TABLE_IS_VIRTUAL(mr.me.flags));
  }
  metaReaderClear(&mr);

  stDebug("vgId:%d %s suid=%" PRId64 " txnId:%" PRId64 " isVirtualStable=%d", TD_VID(pVn), __func__,
          suid, txnId, (int32_t)isVstb);
  return isVstb;
}

// ============================================================================
// C3: vchild-tag chain helper (executor side)
// vnodeResolveVTableTagChain
//
// For trigger streams whose source is a virtual super table, executor's
// `getColInfoResultForGroupbyForStream` needs literal tag values per vchild to
// compute the partition groupId. The default `metaGetTableTagsByUidsVersion`
// only reads ctbEntry.pTags directly, so col-ref tags resolve to NULL and all
// vchildren collapse into the same group.
//
// This helper post-processes the STUidTagInfo list: when suid is a virtual
// stable, each vchild uid is fed into `streamResolveVTableRefChain` (which
// already handles multi-hop and cross-vnode resolution), and the returned tag
// values are repacked into a fresh STag sorted by cid. Failures
// are returned to the caller; failed resolution must not be treated as a NULL TAG.
//
// pTagCids narrows the resolve scope to the TAG columns the caller is going to
// read. NULL keeps the legacy behaviour of resolving every TAG of the stable;
// an empty array resolves nothing. Ref chains are resolved through cross-vnode
// RPC (bounded by STREAM_VTB_RPC_TIMEOUT_MS), so callers that only evaluate a
// few TAGs must not pay for unrelated ones. The STag rebuild preserves every
// existing literal outside pTagCids, including virtual-child owned tags.
// ============================================================================
static int32_t vnodeResolveVTableTags(void *pVnode, int64_t suid, SArray *pUidTagList, const SArray *pTagCids,
                                     int64_t txnId, bool requireLocal, bool *pLiteralOnly) {
  if (pVnode == NULL || pUidTagList == NULL) return 0;

  int32_t      code         = 0;
  SVnode      *pVn          = (SVnode *)pVnode;
  stTrace("vgId:%d %s ENTER suid=%" PRId64 " nUids=%d reqCids=%d", TD_VID(pVn), __func__, suid,
          (int32_t)taosArrayGetSize(pUidTagList),
          pTagCids == NULL ? -1 : (int32_t)taosArrayGetSize(pTagCids));
  SMetaReader  mr           = {0};
  bool         readerInited = false;
  SArray      *uids         = NULL;
  SArray      *tagCids      = NULL;
  SArray      *resolveCids  = NULL;
  SArray      *cidsToResolve = NULL;
  SArray      *noColCids    = NULL;
  SArray      *tagVals      = NULL;
  SArray      *literalVals = NULL;
  SSHashObj   *uid2Result = NULL;
  int32_t      nTagCols     = 0;
  int32_t      itemErrCode  = TSDB_CODE_SUCCESS;
  bool         literalOnly = true;
  int32_t nUids = (int32_t)taosArrayGetSize(pUidTagList);
  if (nUids == 0) return 0;

  int64_t schemaUid = suid;
  if (suid == 0) {
    if (!requireLocal || (pTagCids != NULL && taosArrayGetSize(pTagCids) == 0)) return 0;
    // A TIME_ALIGN scan of a virtual normal table has a single candidate with its own tag schema.
    schemaUid = ((STUidTagInfo *)taosArrayGet(pUidTagList, 0))->uid;
  }

  metaReaderDoInit(&mr, pVn->pMeta, META_READER_LOCK, txnId);
  readerInited = true;
  code = metaReaderGetTableEntryByUid(&mr, schemaUid);
  if (code != 0) {
    stError("vgId:%d %s metaReader failed uid=%" PRId64 " code:0x%x", TD_VID(pVn), __func__, schemaUid, code);
    goto _end;
  }
  const SSchemaWrapper *schema = NULL;
  if (requireLocal && mr.me.type == TSDB_VIRTUAL_NORMAL_TABLE) {
    schema = &mr.me.ntbEntry.schemaTag;
  } else if (mr.me.type == TSDB_SUPER_TABLE && TABLE_IS_VIRTUAL(mr.me.flags)) {
    schema = &mr.me.stbEntry.schemaTag;
  } else {
    stDebug("vgId:%d %s skip suid=%" PRId64 " type=%d flags=0x%x", TD_VID(pVn), __func__,
            suid, (int32_t)mr.me.type, (uint32_t)mr.me.flags);
    goto _end;
  }
  const SSchema *pTagSchema = schema->pSchema;
  nTagCols = schema->nCols;
  if (pTagSchema == NULL || nTagCols <= 0) {
    goto _end;
  }

  // JSON is always the sole tag. Batch callers keep the JSON blob from their metadata snapshot.
  bool jsonTag = pTagSchema[0].type == TSDB_DATA_TYPE_JSON;
  if (jsonTag && !requireLocal) goto _end;
  col_id_t jsonCid = pTagSchema[0].colId;

  stTrace("vgId:%d %s suid=%" PRId64 " nUids=%d nTagCols=%d", TD_VID(pVn), __func__,
          suid, nUids, nTagCols);

  tagCids = taosArrayInit(nTagCols, sizeof(col_id_t));
  if (tagCids == NULL) {
    code = terrno;
    goto _end;
  }
  for (int32_t i = 0; i < nTagCols; ++i) {
    col_id_t cid = pTagSchema[i].colId;
    if (taosArrayPush(tagCids, &cid) == NULL) {
      code = terrno;
      goto _end;
    }
  }

  metaReaderClear(&mr);
  readerInited = false;

  // 1b) narrow the resolve scope to the requested TAG CIDs. Nothing to resolve
  //     means no routing and no RPC at all, which is the common case for a tag
  //     condition written on literal TAGs.
  cidsToResolve = tagCids;
  if (pTagCids != NULL) {
    int32_t nReq = (int32_t)taosArrayGetSize(pTagCids);
    if (nReq == 0) {
      stDebug("vgId:%d %s suid=%" PRId64 " caller reads no TAG, skip chain resolve", TD_VID(pVn),
              __func__, suid);
      goto _end;
    }
    resolveCids = taosArrayInit(nReq, sizeof(col_id_t));
    if (resolveCids == NULL) {
      code = terrno;
      goto _end;
    }
    for (int32_t i = 0; i < nReq; ++i) {
      col_id_t *pCid = (col_id_t *)taosArrayGet(pTagCids, i);
      if (pCid == NULL) continue;
      if (taosArrayPush(resolveCids, pCid) == NULL) {
        code = terrno;
        goto _end;
      }
    }
    cidsToResolve = resolveCids;
    stDebug("vgId:%d %s suid=%" PRId64 " resolve %d of %d TAGs", TD_VID(pVn), __func__, suid, nReq,
            nTagCols);
  }

  // 2) build uid array for the chain resolver.
  uids = taosArrayInit(nUids, sizeof(int64_t));
  if (uids == NULL) { code = terrno; goto _end; }
  for (int32_t i = 0; i < nUids; ++i) {
    STUidTagInfo *p = taosArrayGet(pUidTagList, i);
    if (p == NULL) continue;
    int64_t uid = (int64_t)p->uid;
    if (taosArrayPush(uids, &uid) == NULL) { code = terrno; goto _end; }
  }

  // 3) chain-resolve. streamResolveVTableRefChain reads virtColCids == NULL as
  //    "resolve every column ref of the vtable", but this helper only consumes
  //    tagMap. Pass an empty (non-NULL) array so no column ref is expanded: on a
  //    vtable with 82 columns that was ~70% of the seed work items.
  noColCids = taosArrayInit(0, sizeof(col_id_t));
  if (noColCids == NULL) {
    code = terrno;
    goto _end;
  }
  code = streamResolveVTableRefs(pVn, NULL, NULL, -1, uids, noColCids, cidsToResolve, &uid2Result, &itemErrCode, txnId,
                                 requireLocal, false, NULL, NULL);
  if (code != 0 || uid2Result == NULL) {
    if (code == 0) code = TSDB_CODE_INVALID_MSG;
    stError("vgId:%d %s chain resolve rc=0x%x uid2Result=%p", TD_VID(pVn), __func__,
            code, (void *)uid2Result);
    goto _end;
  }

  // 4) rebuild STag per uid by merging:
  //      - literal STagVals already present in p->pTagVal (vchild may declare
  //        some tags as plain literals and only some as colRefs)
  //      - chain-resolved STagValues from streamResolveVTableRefChain
  //    Resolution is limited to cidsToResolve. Preserve all other literals,
  //    including owned TAGs absent from the parent stable schema.
  for (int32_t i = 0; i < nUids; ++i) {
    STUidTagInfo *p = taosArrayGet(pUidTagList, i);
    if (p == NULL) continue;
    int64_t uid = (int64_t)p->uid;

    SVTableResolveResult **ppRes =
        (SVTableResolveResult **)tSimpleHashGet(uid2Result, &uid, sizeof(uid));
    SVTableResolveResult  *pRes  = (ppRes != NULL) ? *ppRes : NULL;
    // A terminal NULL has an entry with an empty payload. A missing entry means
    // the resolver skipped an error or a disappeared child, not a SQL NULL.
    // Skip only this uid and keep rebuilding the others: the failure still reaches
    // the caller through the return code, but one broken ref must not leave the
    // remaining children with their unresolved placeholder tags, which a grouping
    // caller would then fold together as NULL.
    col_id_t unresolvedCid = 0;
    bool     unresolved    = false;
    for (int32_t j = 0; j < taosArrayGetSize(cidsToResolve); ++j) {
      col_id_t cid = *(col_id_t *)taosArrayGet(cidsToResolve, j);
      STagValue **ppTag = pRes == NULL ? NULL : tSimpleHashGet(pRes->tagMap, &cid, sizeof(cid));
      if (ppTag == NULL || *ppTag == NULL) {
        unresolved    = true;
        unresolvedCid = cid;
        break;
      }
      if ((*ppTag)->fromRef) literalOnly = false;
    }
    if (unresolved) {
      // A whole batch of failed refs would otherwise flood the error log; only the
      // first uid carries the error, the rest stay at debug level.
      if (code == 0) {
        // Report the code the chain resolver recorded for the failing item. The reader
        // and trigger only fail fast on the specific vtable ref codes (REF_TABLE_NOT_EXIST
        // / REF_COL_NOT_EXIST / TAG_CHANGED / TOO_DEEP); a generic INVALID_MSG hides the
        // cause and turns into a reader retry whose TASK_NOT_EXIST overwrites it.
        code = (itemErrCode != TSDB_CODE_SUCCESS) ? itemErrCode : TSDB_CODE_INVALID_MSG;
        stError("vgId:%d %s unresolved tag uid=%" PRId64 " cid=%d -> skip uid, code:0x%x", TD_VID(pVn),
                __func__, uid, (int32_t)unresolvedCid, code);
      } else {
        stDebug("vgId:%d %s unresolved tag uid=%" PRId64 " cid=%d -> skip uid", TD_VID(pVn), __func__, uid,
                (int32_t)unresolvedCid);
      }
      continue;
    }
    if (jsonTag) {
      STagValue **value = tSimpleHashGet(pRes->tagMap, &jsonCid, sizeof(jsonCid));
      if (value && (*value)->fromRef) {
        STagValue *tag = *value;
        if (tag->type != TSDB_DATA_TYPE_JSON) {
          code = TSDB_CODE_STREAM_VTB_TAG_CHANGED;
          goto _end;
        }
        if (tag->pData && (tTagValidate(tag->pData, tag->nLen) != 0 || !tTagIsJson(tag->pData))) {
          code = TSDB_CODE_INVALID_MSG;
          goto _end;
        }
        // Keep the caller's versioned blob for literals. A reference owns its resolved container.
        taosMemoryFree(p->pTagVal);
        p->pTagVal = tag->pData;
        tag->pData = NULL;
      }
      continue;
    }
    bool hasResolvedTags = (pRes != NULL && pRes->tagMap != NULL && tSimpleHashGetSize(pRes->tagMap) > 0);
    stTrace("vgId:%d %s merge uid=%" PRId64 " ppRes=%p pRes=%p tagMapSz=%d",
            TD_VID(pVn), __func__, uid, (void *)ppRes, (void *)pRes,
            (pRes && pRes->tagMap) ? tSimpleHashGetSize(pRes->tagMap) : -1);

    if (tagVals != NULL) {
      taosArrayClear(tagVals);
    } else {
      tagVals = taosArrayInit(nTagCols, sizeof(STagVal));
      if (tagVals == NULL) { code = terrno; goto _end; }
    }

    if (!hasResolvedTags) continue;

    // Values borrow from the old blob until tTagNew copies them. Keep only
    // literals absent from the result map: a resolved NULL also overrides a
    // stale literal and is represented by omitting its cid from the new STag.
    if (p->pTagVal != NULL) {
      int32_t rc = tTagToValArray((const STag *)p->pTagVal, &literalVals);
      if (rc != 0) {
        code = rc;
        goto _end;
      }
      for (int32_t j = 0; j < taosArrayGetSize(literalVals); ++j) {
        STagVal *v = taosArrayGet(literalVals, j);
        if (tSimpleHashGet(pRes->tagMap, &v->cid, sizeof(v->cid)) != NULL) continue;
        if (taosArrayPush(tagVals, v) == NULL) {
          code = terrno;
          goto _end;
        }
      }
      taosArrayDestroy(literalVals);
      literalVals = NULL;
    }

    // Iterate resolved cids, not the parent schema: the caller can request
    // owned TAG literals or references, even without any inherited TAG.
    void   *iter = NULL;
    int32_t iterIndex = 0;
    while ((iter = tSimpleHashIterate(pRes->tagMap, iter, &iterIndex)) != NULL) {
      STagValue *tv = *(STagValue **)iter;
      if (tv == NULL || tv->pData == NULL || tv->nLen < 0) continue;
      STagVal v = {0};
      v.cid = *(col_id_t *)tSimpleHashGetKey(iter, NULL);
      v.type = tv->type;
      if (IS_VAR_DATA_TYPE(tv->type)) {
        v.nData = (uint32_t)tv->nLen;
        v.pData = (uint8_t *)tv->pData;
      } else {
        int32_t copyLen = tv->nLen < (int32_t)sizeof(int64_t) ? tv->nLen : (int32_t)sizeof(int64_t);
        memcpy(&v.i64, tv->pData, copyLen);
      }
      if (taosArrayPush(tagVals, &v) == NULL) {
        code = terrno;
        goto _end;
      }
    }

    STag   *pNewTag = NULL;
    int32_t rc      = tTagNew(tagVals, 1, false, &pNewTag);
    if (rc != 0 || pNewTag == NULL) {
      code = rc != 0 ? rc : TSDB_CODE_OUT_OF_MEMORY;
      stError("vgId:%d %s uid=%" PRId64 " tTagNew failed code:0x%x", TD_VID(pVn),
              __func__, uid, code);
      goto _end;
    }
    if (p->pTagVal != NULL) taosMemoryFree(p->pTagVal);
    p->pTagVal = pNewTag;
    stDebug("vgId:%d %s uid=%" PRId64 " rebuilt STag with %d tag(s) (literals merged)",
            TD_VID(pVn), __func__, uid, (int32_t)taosArrayGetSize(tagVals));
  }

  // The specific item failure outranks the generic "some uid has no resolve result"
  // fallback and is never swallowed: when the loop above recorded only INVALID_MSG (or
  // nothing at all, e.g. a broken ref the request did not zoom in on for that uid), the
  // real cause has to be reported so the reader/trigger keeps its fail-fast path.
  if (itemErrCode != TSDB_CODE_SUCCESS &&
      (code == TSDB_CODE_SUCCESS || code == TSDB_CODE_INVALID_MSG)) {
    stError("vgId:%d %s chain resolve item failed suid=%" PRId64 " code:0x%x, replaced:0x%x", TD_VID(pVn),
            __func__, suid, itemErrCode, code);
    code = itemErrCode;
  }
  if (pLiteralOnly != NULL) *pLiteralOnly = literalOnly && code == TSDB_CODE_SUCCESS;

_end:
  if (readerInited) metaReaderClear(&mr);
  if (uids      != NULL) taosArrayDestroy(uids);
  if (tagCids   != NULL) taosArrayDestroy(tagCids);
  if (resolveCids != NULL) taosArrayDestroy(resolveCids);
  if (noColCids != NULL) taosArrayDestroy(noColCids);
  if (tagVals   != NULL) taosArrayDestroy(tagVals);
  if (literalVals != NULL) taosArrayDestroy(literalVals);
  tSimpleHashCleanup(uid2Result);
  return code;
}

int32_t vnodeResolveVTableTagChain(void *pVnode, int64_t suid, SArray *pUidTagList, const SArray *pTagCids,
                                   int64_t txnId) {
  return vnodeResolveVTableTags(pVnode, suid, pUidTagList, pTagCids, txnId, false, NULL);
}

typedef struct SStreamLiteralTagCache {
  int64_t  suid;
  int64_t  entryGen;
  int64_t  vtableGen;
  size_t   count;
  col_id_t cid;
  bool     allChildren;
  uint64_t uids[];
} SStreamLiteralTagCache;

static bool streamLiteralTagSnapshotMatches(SMeta *pMeta, const SStreamLiteralTagCache *pCache) {
  return pCache->entryGen == atomic_load_64(&pMeta->tableEntryGen) &&
         pCache->vtableGen == atomic_load_64(&pMeta->vtableGen) && !metaHasPendingTxnEntries(pMeta);
}

bool vnodeGetStreamLiteralTagGeneration(void *pVnode, int64_t suid, col_id_t cid, int64_t generation[2]) {
  SVnode *pVn = pVnode;
  SMeta *pMeta = pVn->pMeta;
  bool valid = false;
  metaRLock(pMeta);
  if (taosThreadMutexLock(&pMeta->vtableGenLock) == TSDB_CODE_SUCCESS) {
    const SStreamLiteralTagCache *pCache = pMeta->pStreamLiteralTagCache;
    if (cid == 0 && !metaHasPendingTxnEntries(pMeta)) {
      generation[0] = atomic_load_64(&pMeta->tableEntryGen);
      generation[1] = atomic_load_64(&pMeta->vtableGen);
      valid = true;
    } else if (pCache != NULL && pCache->allChildren && pCache->suid == suid && pCache->cid == cid &&
               streamLiteralTagSnapshotMatches(pMeta, pCache)) {
      generation[0] = pCache->entryGen;
      generation[1] = pCache->vtableGen;
      valid = true;
    }
    (void)taosThreadMutexUnlock(&pMeta->vtableGenLock);
  }
  metaULock(pMeta);
  return valid;
}

static int32_t streamLiteralTagsLookup(SMeta *pMeta, int64_t suid, col_id_t cid, SArray *pTags,
                                       const int64_t allChildrenGeneration[2], bool *pHit) {
  int32_t code = TSDB_CODE_SUCCESS;
  size_t count = taosArrayGetSize(pTags);
  *pHit = false;
  metaRLock(pMeta);
  if (taosThreadMutexLock(&pMeta->vtableGenLock) != TSDB_CODE_SUCCESS) {
    metaULock(pMeta);
    return TSDB_CODE_SUCCESS;
  }
  SStreamLiteralTagCache *pCache = pMeta->pStreamLiteralTagCache;
  if (pCache == NULL || pCache->suid != suid || pCache->cid != cid || pCache->count != count ||
      !streamLiteralTagSnapshotMatches(pMeta, pCache)) goto _end;
  for (size_t i = 0; i < count; ++i) {
    const STUidTagInfo *pTag = taosArrayGet(pTags, i);
    if (pTag->uid != pCache->uids[i]) goto _end;
  }

  const uint8_t *pData = (const uint8_t *)(pCache->uids + count);
  for (size_t i = 0; i < count; ++i) {
    STUidTagInfo *pTag = taosArrayGet(pTags, i);
    const STag *pValue = (const STag *)pData;
    void *pCopy = taosMemoryMalloc(pValue->len);
    if (pCopy == NULL) {
      code = terrno;
      goto _end;
    }
    memcpy(pCopy, pValue, pValue->len);
    pData += pValue->len;
    taosMemoryFree(pTag->pTagVal);
    pTag->pTagVal = pCopy;
  }
  // A trigger may have populated the cache before a scan proved this is the full child list.
  if (allChildrenGeneration != NULL && pCache->entryGen == allChildrenGeneration[0] &&
      pCache->vtableGen == allChildrenGeneration[1]) {
    pCache->allChildren = true;
  }
  *pHit = true;

_end:
  (void)taosThreadMutexUnlock(&pMeta->vtableGenLock);
  metaULock(pMeta);
  return code;
}

static void streamLiteralTagsStore(SMeta *pMeta, const SStreamLiteralTagCache *pSnapshot, SArray *pTags) {
  const size_t count = pSnapshot->count;
  size_t bytes = sizeof(*pSnapshot) + count * sizeof(uint64_t);
  for (size_t i = 0; i < count; ++i) {
    const STUidTagInfo *pTag = taosArrayGet(pTags, i);
    const STag *pValue = pTag->pTagVal;
    if (pValue == NULL || pValue->len < (int32_t)sizeof(STag)) return;
    bytes += pValue->len;
  }
  if (bytes > 4 * 1024 * 1024) return;

  SStreamLiteralTagCache *pCache = taosMemoryMalloc(bytes);
  if (pCache == NULL) return;
  *pCache = *pSnapshot;
  uint8_t *pData = (uint8_t *)(pCache->uids + count);
  for (size_t i = 0; i < count; ++i) {
    const STUidTagInfo *pTag = taosArrayGet(pTags, i);
    const STag *pValue = pTag->pTagVal;
    pCache->uids[i] = pTag->uid;
    memcpy(pData, pValue, pValue->len);
    pData += pValue->len;
  }
  metaRLock(pMeta);
  if (taosThreadMutexLock(&pMeta->vtableGenLock) == TSDB_CODE_SUCCESS) {
    if (streamLiteralTagSnapshotMatches(pMeta, pCache)) {
      taosMemoryFree(pMeta->pStreamLiteralTagCache);
      pMeta->pStreamLiteralTagCache = pCache;
      pCache = NULL;
    }
    (void)taosThreadMutexUnlock(&pMeta->vtableGenLock);
  }
  metaULock(pMeta);
  taosMemoryFree(pCache);
}

int32_t vnodeResolveStreamVTableFilterTags(void *pVnode, int64_t suid, SArray *pUidTagList, const SArray *pTagCids,
                                          const int64_t allChildrenGeneration[2]) {
  if (!tsStreamVcColsCache || tsStreamVcColsCacheSize <= 0) {
    stTrace("stream literal tag cache disabled, suid:%" PRId64, suid);
    return vnodeResolveVTableTagChain(pVnode, suid, pUidTagList, pTagCids, 0);
  }
  SVnode *pVn = pVnode;
  size_t count = taosArrayGetSize(pUidTagList);
  if (pVn == NULL || pVn->pMeta == NULL || suid == 0 || count == 0 || count > 4096 ||
      taosArrayGetSize(pTagCids) != 1 || metaHasPendingTxnEntries(pVn->pMeta)) {
    return vnodeResolveVTableTagChain(pVnode, suid, pUidTagList, pTagCids, 0);
  }

  SMeta *pMeta = pVn->pMeta;
  col_id_t cid = *(col_id_t *)taosArrayGet(pTagCids, 0);
  bool hit = false;
  int32_t code = streamLiteralTagsLookup(pMeta, suid, cid, pUidTagList, allChildrenGeneration, &hit);
  if (code != TSDB_CODE_SUCCESS || hit) {
    stDebug("vgId:%d stream literal tag lookup suid:%" PRId64 " cid:%d uids:%zu hit:%d code:0x%x",
            TD_VID(pVn), suid, cid, count, hit, code);
    return code;
  }

  SStreamLiteralTagCache snapshot = {.suid = suid, .cid = cid, .count = count,
                                     .entryGen = atomic_load_64(&pMeta->tableEntryGen),
                                     .vtableGen = atomic_load_64(&pMeta->vtableGen)};
  snapshot.allChildren = allChildrenGeneration != NULL && snapshot.entryGen == allChildrenGeneration[0] &&
                         snapshot.vtableGen == allChildrenGeneration[1];
  bool literalOnly = false;
  code = vnodeResolveVTableTags(pVnode, suid, pUidTagList, pTagCids, 0, false, &literalOnly);
  if (code == TSDB_CODE_SUCCESS && literalOnly) {
    streamLiteralTagsStore(pMeta, &snapshot, pUidTagList);
  }
  stDebug("vgId:%d stream literal tag refresh suid:%" PRId64 " cid:%d uids:%zu literal:%d code:0x%x",
          TD_VID(pVn), suid, cid, count, literalOnly, code);
  return code;
}

int32_t vnodeResolveLocalVTableTagChain(void *pVnode, int64_t suid, SArray *pUidTagList, const SArray *pTagCids,
                                        int64_t txnId) {
  return vnodeResolveVTableTags(pVnode, suid, pUidTagList, pTagCids, txnId, true, NULL);
}
