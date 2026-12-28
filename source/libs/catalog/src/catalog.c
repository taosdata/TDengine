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

#include "catalogInt.h"
#include <ctype.h>
#include "extDialect.h"
#include "query.h"
#include "systable.h"
#include "tname.h"
#include "tref.h"
#include "trpc.h"

SCatalogMgmt gCtgMgmt = {0};
static SRWLatch  catalogLifecycleLock;
static uintptr_t catalogTimerGeneration;

int32_t ctgGetDBVgInfo(SCatalog* pCtg, SRequestConnInfo* pConn, const char* dbFName, SCtgDBCache** dbCache,
                       SDBVgInfo** pInfo, bool* exists) {
  int32_t code = 0;

  CTG_ERR_RET(ctgAcquireVgInfoFromCache(pCtg, dbFName, dbCache));

  if (*dbCache) {
    if (exists) {
      *exists = true;
    }
    
    return TSDB_CODE_SUCCESS;
  }

  if (exists) {
    *exists = false;
    return TSDB_CODE_SUCCESS;
  }

  SUseDbOutput     DbOut = {0};
  SBuildUseDBInput input = {0};

  tstrncpy(input.db, dbFName, tListLen(input.db));
  input.vgVersion = CTG_DEFAULT_INVALID_VERSION;

  CTG_ERR_RET(ctgGetDBVgInfoFromMnode(pCtg, pConn, &input, &DbOut, NULL));

  CTG_ERR_JRET(ctgCloneVgInfo(DbOut.dbVgroup, pInfo));

  CTG_ERR_RET(ctgUpdateVgroupEnqueue(pCtg, dbFName, DbOut.dbId, DbOut.dbVgroup, false));

  return TSDB_CODE_SUCCESS;

_return:

  taosMemoryFreeClear(*pInfo);
  *pInfo = DbOut.dbVgroup;

  CTG_RET(code);
}

int32_t ctgRefreshDBVgInfo(SCatalog* pCtg, SRequestConnInfo* pConn, const char* dbFName) {
  int32_t      code = 0;
  SCtgDBCache* dbCache = NULL;

  CTG_ERR_RET(ctgAcquireVgInfoFromCache(pCtg, dbFName, &dbCache));

  SUseDbOutput     DbOut = {0};
  SBuildUseDBInput input = {0};
  tstrncpy(input.db, dbFName, tListLen(input.db));

  if (NULL != dbCache) {
    input.dbId = dbCache->dbId;

    ctgReleaseVgInfoToCache(pCtg, dbCache);
  }

  input.vgVersion = CTG_DEFAULT_INVALID_VERSION;
  input.numOfTable = 0;

  code = ctgGetDBVgInfoFromMnode(pCtg, pConn, &input, &DbOut, NULL);
  if (code) {
    if (CTG_DB_NOT_EXIST(code) && (NULL != dbCache)) {
      ctgDebug("db:%s, db no longer exist, dbId:0x%" PRIx64, input.db, input.dbId);
      CTG_ERR_RET(ctgDropDbCacheEnqueue(pCtg, input.db, input.dbId));
    }

    CTG_ERR_RET(code);
  }

  CTG_ERR_RET(ctgUpdateVgroupEnqueue(pCtg, dbFName, DbOut.dbId, DbOut.dbVgroup, true));

  return TSDB_CODE_SUCCESS;
}

int32_t ctgRefreshSysDbVgInfo(SCatalog* pCtg, SRequestConnInfo* pConn, const char* dbFName) {
  int32_t      code = 0;
  SCtgDBCache* dbCache = NULL;

  CTG_ERR_RET(ctgAcquireVgInfoFromCache(pCtg, dbFName, &dbCache));

  SUseDbOutput     DbOut = {0};
  SBuildUseDBInput input = {0};
  tstrncpy(input.db, dbFName, tListLen(input.db));
  input.vgVersion = CTG_DEFAULT_INVALID_VERSION;
  input.numOfTable = 0;

  if (NULL != dbCache) {
    input.dbId = dbCache->dbId;
    input.vgVersion = dbCache->vgCache.vgInfo->vgVersion;
    ctgReleaseVgInfoToCache(pCtg, dbCache);
  }

  code = ctgGetDBVgInfoFromMnode(pCtg, pConn, &input, &DbOut, NULL);
  if (code) {
    CTG_ERR_RET(code);
  }

  if (NULL == DbOut.dbVgroup) {
    return TSDB_CODE_CTG_INTERNAL_ERROR;
  }

  if (NULL == DbOut.dbVgroup->vgHash) {
    if (DbOut.dbVgroup->vgVersion == input.vgVersion) {
      // mnode returns no vgroup list when the cached version is current.
      freeVgInfo(DbOut.dbVgroup);
      return TSDB_CODE_SUCCESS;
    }
    // The version changed but the cluster now has no user vgroups (e.g. the
    // last database was dropped). Allocate an empty hash so the stale cached
    // list is replaced instead of being ignored as an unchanged response.
    DbOut.dbVgroup->vgHash = taosHashInit(4, taosGetDefaultHashFunction(TSDB_DATA_TYPE_INT), true, HASH_ENTRY_LOCK);
    if (NULL == DbOut.dbVgroup->vgHash) {
      int32_t oom = terrno;
      freeVgInfo(DbOut.dbVgroup);
      return oom;
    }
  }

  CTG_ERR_RET(ctgUpdateVgroupEnqueue(pCtg, dbFName, DbOut.dbId, DbOut.dbVgroup, true));
  return TSDB_CODE_SUCCESS;
}

int32_t ctgRefreshTbMeta(SCatalog* pCtg, SRequestConnInfo* pConn, SCtgTbMetaCtx* ctx, STableMetaOutput** pOutput,
                         bool syncReq) {
  SVgroupInfo vgroupInfo = {0};
  int32_t     code = 0;

  if (!CTG_FLAG_IS_SYS_DB(ctx->flag)) {
    CTG_ERR_RET(ctgGetTbHashVgroup(pCtg, pConn, ctx->pName, &vgroupInfo, NULL));
  }

  STableMetaOutput  moutput = {0};
  STableMetaOutput* output = taosMemoryCalloc(1, sizeof(STableMetaOutput));
  if (NULL == output) {
    ctgError("malloc %d failed", (int32_t)sizeof(STableMetaOutput));
    CTG_ERR_RET(terrno);
  }

  if (CTG_FLAG_IS_SYS_DB(ctx->flag)) {
    ctgDebug("tb:%s, will refresh tbmeta, supposed in information_schema", tNameGetTableName(ctx->pName));

    CTG_ERR_JRET(ctgGetTbMetaFromMnodeImpl(pCtg, pConn, (char*)ctx->pName->dbname, (char*)ctx->pName->tname, output, NULL));
  } else if (CTG_FLAG_IS_STB(ctx->flag)) {
    ctgDebug("tb:%s, will refresh tbmeta, supposed to be stb", tNameGetTableName(ctx->pName));

    // if get from mnode failed, will not try vnode
    CTG_ERR_JRET(ctgGetTbMetaFromMnode(pCtg, pConn, ctx->pName, output, NULL));

    if (CTG_IS_META_NULL(output->metaType)) {
      CTG_ERR_JRET(ctgGetTbMetaFromVnode(pCtg, pConn, ctx->pName, &vgroupInfo, output, NULL));
    }
  } else {
    ctgDebug("tb:%s, will refresh tbmeta, not supposed to be stb, flag:%d", tNameGetTableName(ctx->pName), ctx->flag);

    // if get from vnode failed or no table meta, will not try mnode
    CTG_ERR_JRET(ctgGetTbMetaFromVnode(pCtg, pConn, ctx->pName, &vgroupInfo, output, NULL));

    if (CTG_IS_META_TABLE(output->metaType) && TSDB_SUPER_TABLE == output->tbMeta->tableType) {
      ctgDebug("tb:%s, will continue to refresh tbmeta since got stb", tNameGetTableName(ctx->pName));

      taosMemoryFreeClear(output->tbMeta);

      CTG_ERR_JRET(ctgGetTbMetaFromMnodeImpl(pCtg, pConn, output->dbFName, output->tbName, output, NULL));
    } else if (CTG_IS_META_BOTH(output->metaType) || CTG_IS_META_VBOTH(output->metaType)) {
      int32_t exist = 0;
      if (!CTG_FLAG_IS_FORCE_UPDATE(ctx->flag)) {
        CTG_ERR_JRET(ctgTbMetaExistInCache(pCtg, output->dbFName, output->tbName, &exist));
        if (exist) {
          // Batch meta txn: the cached super table is the committed view; if this txn modified it, the
          // child's schema must come from the txn-aware super table meta fetched from mnode below.
          SName stbName = *ctx->pName;
          tstrncpy(stbName.tname, output->tbName, sizeof(stbName.tname));
          if (ctgIsCachedMetaTouchedByTxn(pConn, &stbName, NULL)) {
            exist = 0;
          }
        }
      }

      if (0 == exist) {
        CTG_ERR_JRET(ctgGetTbMetaFromMnodeImpl(pCtg, pConn, output->dbFName, output->tbName, &moutput, NULL));

        if (CTG_IS_META_NULL(moutput.metaType)) {
          SET_META_TYPE_NULL(output->metaType);
        }

        taosMemoryFreeClear(output->tbMeta);
        output->tbMeta = moutput.tbMeta;
        moutput.tbMeta = NULL;
      } else {
        taosMemoryFreeClear(output->tbMeta);

        if (CTG_IS_META_BOTH(output->metaType)) {
          SET_META_TYPE_CTABLE(output->metaType);
        } else {
          SET_META_TYPE_VCTABLE(output->metaType);
        }
      }
    }
  }

  if (CTG_IS_META_NULL(output->metaType)) {
    ctgError("tb:%s, no tbmeta got", tNameGetTableName(ctx->pName));
    CTG_ERR_JRET(ctgRemoveTbMetaFromCache(pCtg, ctx->pName, false, false));
    CTG_ERR_JRET(CTG_ERR_CODE_TABLE_NOT_EXIST);
  }

  if (CTG_IS_META_TABLE(output->metaType)) {
    ctgDebug("tb:%s, tbmeta got, db:%s, tbType:%d", output->tbName, output->dbFName, output->tbMeta->tableType);
  } else {
    ctgDebug("tb:%s, tbmeta got, db:%s, tbType:%d, stbMetaGot:%d", output->ctbName, output->dbFName,
             output->ctbMeta.tableType, CTG_IS_META_BOTH(output->metaType));
  }

  if (pOutput) {
    CTG_ERR_JRET(ctgCloneMetaOutput(output, pOutput));
  }

  if (ctgIsMetaTouchedByTxn(pConn, output)) {
    // Batch meta txn: this table is touched by the txn; a txn-aware response may carry this txn's
    // uncommitted overlay (e.g. an ALTER STB shadow op). The shared catalog cache is the committed
    // view seen by every session, so it must never be written with it.
    ctgDebug("tb:%s, txn:%" PRId64 ", touched by txn, skip updating shared cache", ctx->pName->tname,
             (int64_t)pConn->txnId);
    code = TSDB_CODE_SUCCESS;
    goto _return;
  }

  code = ctgUpdateTbMetaEnqueue(pCtg, output, syncReq);
  output = NULL;
  CTG_ERR_JRET(code);

  return TSDB_CODE_SUCCESS;

_return:

  // Not handed to the cache: free it with everything a (virtual) table meta owns on the heap (binding conditions,
  // series, external references). A bare free of the blocks would leak those, and the txn path above (a table
  // touched by the txn is never cached) makes this exit a common one.
  ctgFreeSTableMetaOutput(output);
  output = NULL;

  CTG_RET(code);
}

int32_t ctgGetTbMeta(SCatalog* pCtg, SRequestConnInfo* pConn, SCtgTbMetaCtx* ctx, STableMeta** pTableMeta) {
  int32_t           code = 0;
  STableMetaOutput* output = NULL;

  CTG_ERR_RET(ctgGetTbMetaFromCache(pCtg, pConn, ctx, pTableMeta));
  if (*pTableMeta || (ctx->flag & CTG_FLAG_ONLY_CACHE)) {
    goto _return;
  }

  while (true) {
    CTG_ERR_JRET(ctgRefreshTbMeta(pCtg, pConn, ctx, &output, ctx->flag & CTG_FLAG_SYNC_OP));

    if (CTG_IS_META_TABLE(output->metaType)) {
      *pTableMeta = output->tbMeta;
      goto _return;
    }

    if (CTG_IS_META_BOTH(output->metaType)) {
      TAOS_MEMCPY(output->tbMeta, &output->ctbMeta, sizeof(output->ctbMeta));

      *pTableMeta = output->tbMeta;
      goto _return;
    }

    if (CTG_IS_META_VBOTH(output->metaType)) {
      if (output->tbMeta) {
        // output->tbMeta is caller-owned (cloned by ctgCloneMetaOutput), never a cache
        // object; the merge reallocs it and inserts the vchild own columns in place.
        TAOS_MEMCPY(output->tbMeta, output->vctbMeta, sizeof(SVCTableMeta));
        code = ctgMergeVctbOwnMeta(&output->tbMeta, output->vctbMeta);
        if (code != TSDB_CODE_SUCCESS) {
          // Merge failed before taking ownership: both blocks are still wholly ours.
          // The sizeof(SVCTableMeta) memcpy above makes tbMeta->colRef alias
          // vctbMeta->colRef, so the shared tagCondJson strings must be freed exactly
          // once (via tbMeta here) before dropping both blocks.
          queryFreeTableMeta(output->tbMeta);
          output->tbMeta = NULL;
          taosMemoryFreeClear(output->vctbMeta);
          goto _return;
        }
      } else {
        ctgError("tb:%s, tbmeta got, but tbMeta is NULL", output->tbName);
        taosMemoryFreeClear(output->vctbMeta);
        CTG_ERR_JRET(TSDB_CODE_CTG_INTERNAL_ERROR);
      }
      taosMemoryFreeClear(output->vctbMeta);
      *pTableMeta = output->tbMeta;
      goto _return;
    }

    if ((!CTG_IS_META_CTABLE(output->metaType) && !CTG_IS_META_VCTABLE(output->metaType)) || output->tbMeta) {
      ctgError("invalid metaType:%d", output->metaType);
      taosMemoryFreeClear(output->vctbMeta);
      taosMemoryFreeClear(output->tbMeta);
      CTG_ERR_JRET(TSDB_CODE_CTG_INTERNAL_ERROR);
    }

    // HANDLE ONLY (VIRTUAL) CHILD TABLE META

    SName stbName = *ctx->pName;
    tstrncpy(stbName.tname, output->tbName, sizeof(stbName.tname));
    SCtgTbMetaCtx stbCtx = {0};
    stbCtx.flag = ctx->flag;
    stbCtx.pName = &stbName;

    CTG_ERR_JRET(ctgReadTbMetaFromCache(pCtg, &stbCtx, pTableMeta));
    if (NULL == *pTableMeta) {
      ctgDebug("tb:%s, stb no longer exist, db:%s", ctx->pName->tname, output->dbFName);
      continue;
    }
    if (CTG_IS_META_CTABLE(output->metaType)) {
      TAOS_MEMCPY(*pTableMeta, &output->ctbMeta, sizeof(output->ctbMeta));
    } else if (CTG_IS_META_VCTABLE(output->metaType)) {
      // *pTableMeta is a fresh clone of the cached vstb meta (cloneTableMeta via
      // ctgReadTbMetaFromCache), so the merge may realloc/extend it in place without
      // touching the shared vstb cache entry.
      TAOS_MEMCPY(*pTableMeta, output->vctbMeta, sizeof(SVCTableMeta));
      code = ctgMergeVctbOwnMeta(pTableMeta, output->vctbMeta);
      if (code != TSDB_CODE_SUCCESS) {
        // Merge failed before taking ownership: *pTableMeta (a fresh vstb clone with the
        // SVCTableMeta header copied in) and output->vctbMeta are still wholly ours.
        // (*pTableMeta)->colRef aliases vctbMeta->colRef via the memcpy above, so the
        // shared tagCondJson strings must be freed exactly once (via *pTableMeta here)
        // before dropping both blocks.
        queryFreeTableMeta(*pTableMeta);
        *pTableMeta = NULL;
        taosMemoryFreeClear(output->vctbMeta);
        goto _return;
      }
    }

    taosMemoryFreeClear(output->tbMeta);
    taosMemoryFreeClear(output->vctbMeta);

    break;
  }

_return:

  if (CTG_TABLE_NOT_EXIST(code) && ctx->tbInfo.inCache) {
    char dbFName[TSDB_DB_FNAME_LEN] = {0};
    if (CTG_FLAG_IS_SYS_DB(ctx->flag)) {
      tstrncpy(dbFName, ctx->pName->dbname, sizeof(dbFName));
    } else {
      (void)tNameGetFullDbName(ctx->pName, dbFName);
    }

    if (TSDB_SUPER_TABLE == ctx->tbInfo.tbType) {
      (void)ctgDropStbMetaEnqueue(pCtg, dbFName, ctx->tbInfo.dbId, ctx->pName->tname, ctx->tbInfo.suid, false); // already in error
    } else {
      (void)ctgDropTbMetaEnqueue(pCtg, dbFName, ctx->tbInfo.dbId, ctx->pName->tname, false); // already in error
    }
  }

  taosMemoryFreeClear(output);

  if (*pTableMeta) {
    ctgDebug("tb:%s, tbmeta returned, tbType:%d", ctx->pName->tname, (*pTableMeta)->tableType);
    ctgdShowTableMeta(pCtg, ctx->pName->tname, *pTableMeta);
  }

  CTG_RET(code);
}

int32_t ctgUpdateTbMeta(SCatalog* pCtg, STableMetaRsp* rspMsg, bool syncOp) {
  STableMetaOutput* output = taosMemoryCalloc(1, sizeof(STableMetaOutput));
  if (NULL == output) {
    ctgError("malloc %d failed", (int32_t)sizeof(STableMetaOutput));
    CTG_ERR_RET(terrno);
  }

  int32_t code = 0;

  tstrncpy(output->dbFName, rspMsg->dbFName, sizeof(output->dbFName));

  output->dbId = rspMsg->dbId;

  if (TSDB_CHILD_TABLE == rspMsg->tableType && NULL == rspMsg->pSchemas) {
    tstrncpy(output->ctbName, rspMsg->tbName, sizeof(output->ctbName));

    SET_META_TYPE_CTABLE(output->metaType);

    CTG_ERR_JRET(queryCreateCTableMetaFromMsg(rspMsg, &output->ctbMeta));
  } else if (TSDB_VIRTUAL_CHILD_TABLE == rspMsg->tableType) {
    tstrncpy(output->ctbName, rspMsg->tbName, sizeof(output->ctbName));

    SET_META_TYPE_VCTABLE(output->metaType);
    ctgDebug("ctgUpdateTbMeta VCTABLE path for tb:%s numColRefs=%d numTagRefs=%d pSchemas=%p",
             rspMsg->tbName, rspMsg->numOfColRefs, rspMsg->numOfTagRefs, rspMsg->pSchemas);

    CTG_ERR_JRET(queryCreateVCTableMetaFromMsg(rspMsg, &output->vctbMeta));
  } else {
    tstrncpy(output->tbName, rspMsg->tbName, sizeof(output->tbName));

    SET_META_TYPE_TABLE(output->metaType);

    CTG_ERR_JRET(queryCreateTableMetaFromMsg(rspMsg, rspMsg->tableType == TSDB_SUPER_TABLE, &output->tbMeta));
  }

  code = ctgUpdateTbMetaEnqueue(pCtg, output, syncOp);
  output = NULL;
  CTG_ERR_JRET(code);

  return TSDB_CODE_SUCCESS;

_return:

  if (output) {
    taosMemoryFreeClear(output->tbMeta);
    taosMemoryFreeClear(output->vctbMeta);
    taosMemoryFreeClear(output);
  }
  
  CTG_RET(code);
}

int32_t ctgChkAuth(SCatalog* pCtg, SRequestConnInfo* pConn, SUserAuthInfo *pReq, SUserAuthRes* pRes, SUserAuthRsp *pRsp) {
  bool    inCache = false;
  int32_t code = 0;
  SCtgAuthRsp rsp = {0};
  rsp.pRawRes = pRes;

  CTG_ERR_RET(ctgChkAuthFromCache(pCtg, pReq, false, &inCache, &rsp));

  if (pRsp) {
    pRsp->withInsertCond = rsp.withInsertCond;
  }

  if (inCache) {
    if (pRsp) {
      pRsp->exists = 1;
    }

    return TSDB_CODE_SUCCESS;
  } else if (pRsp) {
    pRsp->exists = 0;
    return TSDB_CODE_SUCCESS;
  }

  if (!pConn) return TSDB_CODE_SUCCESS;

  SCtgAuthReq req = {0};
  req.pRawReq = pReq;
  req.pConn = pConn;
  req.onlyCache = false;
  CTG_ERR_RET(ctgGetUserDbAuthFromMnode(pCtg, pConn, pReq->user, &req.authInfo, NULL));

  CTG_ERR_JRET(ctgChkSetAuthRes(pCtg, &req, &rsp));

_return:

  (void)ctgUpdateUserEnqueue(pCtg, &req.authInfo, false); // cache update not fatal error

  CTG_RET(code);
}

int32_t ctgGetTbType(SCatalog* pCtg, SRequestConnInfo* pConn, SName* pTableName, int32_t* tbType) {
  char dbFName[TSDB_DB_FNAME_LEN];
  (void)tNameGetFullDbName(pTableName, dbFName);
  CTG_ERR_RET(ctgReadTbTypeFromCache(pCtg, dbFName, pTableName->tname, tbType));
  if (*tbType > 0) {
    return TSDB_CODE_SUCCESS;
  }

  STableMeta*   pMeta = NULL;
  SCtgTbMetaCtx ctx = {0};
  ctx.pName = (SName*)pTableName;
  ctx.flag = CTG_FLAG_UNKNOWN_STB;
  CTG_ERR_RET(ctgGetTbMeta(pCtg, pConn, &ctx, &pMeta));

  *tbType = pMeta->tableType;
  taosMemoryFree(pMeta);

  return TSDB_CODE_SUCCESS;
}

int32_t ctgGetTbIndex(SCatalog* pCtg, SRequestConnInfo* pConn, SName* pTableName, SArray** pRes) {
  CTG_ERR_RET(ctgReadTbIndexFromCache(pCtg, pTableName, pRes));
  if (*pRes) {
    return TSDB_CODE_SUCCESS;
  }

  STableIndex* pIndex = taosMemoryCalloc(1, sizeof(STableIndex));
  if (NULL == pIndex) {
    CTG_ERR_RET(terrno);
  }

  int32_t code = ctgGetTbIndexFromMnode(pCtg, pConn, (SName*)pTableName, pIndex, NULL);
  if (TSDB_CODE_MND_DB_INDEX_NOT_EXIST == code) {
    code = 0;
    goto _return;
  }
  CTG_ERR_JRET(code);

  SArray* pInfo = NULL;
  CTG_ERR_JRET(ctgCloneTableIndex(pIndex->pIndex, &pInfo));

  *pRes = pInfo;

  CTG_ERR_JRET(ctgUpdateTbIndexEnqueue(pCtg, &pIndex, false));

  return TSDB_CODE_SUCCESS;

_return:

  tFreeSTableIndexRsp(pIndex);
  taosMemoryFree(pIndex);

  taosArrayDestroyEx(*pRes, tFreeSTableIndexInfo);
  *pRes = NULL;

  CTG_RET(code);
}

int32_t ctgGetTbCfg(SCatalog* pCtg, SRequestConnInfo* pConn, SName* pTableName, STableCfg** pCfg) {
  int32_t tbType = 0;
  int32_t code = ctgGetTbType(pCtg, pConn, pTableName, &tbType);

  // batch meta txn: if table type lookup fails (PRE_CREATE invisible), assume non-super-table
  // and go directly to VNode  -  super tables are on MNode, never part of batch meta txn
  if (pConn->txnId > 0 && (code == TSDB_CODE_PAR_TABLE_NOT_EXIST || code == TSDB_CODE_TDB_TABLE_NOT_EXIST)) {
    tbType = 0;
    code = TSDB_CODE_SUCCESS;
  }
  CTG_ERR_RET(code);

  if (TSDB_SUPER_TABLE == tbType) {
    CTG_ERR_RET(ctgGetTableCfgFromMnode(pCtg, pConn, pTableName, pCfg, NULL));
  } else {
    SVgroupInfo vgroupInfo = {0};
    CTG_ERR_RET(ctgGetTbHashVgroup(pCtg, pConn, pTableName, &vgroupInfo, NULL));
    CTG_ERR_RET(ctgGetTableCfgFromVnode(pCtg, pConn, pTableName, &vgroupInfo, pCfg, NULL));
  }

  CTG_RET(TSDB_CODE_SUCCESS);
}

#if 0
int32_t ctgGetTbTag(SCatalog* pCtg, SRequestConnInfo* pConn, SName* pTableName, SArray** pRes) {
  SVgroupInfo vgroupInfo = {0};
  STableCfg* pCfg = NULL;
  int32_t code = 0;

  CTG_ERR_RET(ctgGetTbHashVgroup(pCtg, pConn, pTableName, &vgroupInfo, NULL));
  CTG_ERR_RET(ctgGetTableCfgFromVnode(pCtg, pConn, pTableName, &vgroupInfo, &pCfg, NULL));

  if (NULL == pCfg->pTags || pCfg->tagsLen <= 0) {
    ctgError("invalid tag in tbCfg rsp, pTags:%p, len:%d", pCfg->pTags, pCfg->tagsLen);
    CTG_ERR_JRET(TSDB_CODE_INVALID_MSG);
  }

  SArray* pTagVals = NULL;
  STag*   pTag = (STag*)pCfg->pTags;

  if (tTagIsJson(pTag)) {
    pTagVals = taosArrayInit(1, sizeof(STagVal));
    if (NULL == pTagVals) {
      CTG_ERR_JRET(terrno);
    }

    char* pJson = NULL;
    parseTagDatatoJson(pTag, &pJson, NULL);
    if(NULL == pJson) {
      taosArrayDestroy(pTagVals);
      CTG_ERR_JRET(terrno);
    }
    STagVal tagVal;
    tagVal.cid = 0;
    tagVal.type = TSDB_DATA_TYPE_JSON;
    tagVal.pData = pJson;
    tagVal.nData = strlen(pJson);
    if (NULL == taosArrayPush(pTagVals, &tagVal)) {
      taosMemoryFree(pJson);
      taosArrayDestroy(pTagVals);
      CTG_ERR_JRET(terrno);
    }
  } else {
    CTG_ERR_JRET(tTagToValArray((const STag*)pCfg->pTags, &pTagVals));
  }

  *pRes = pTagVals;

_return:

  tFreeSTableCfgRsp((STableCfgRsp*)pCfg);
  
  CTG_RET(code);
}
#endif

int32_t ctgGetTbDistVgInfo(SCatalog* pCtg, SRequestConnInfo* pConn, SName* pTableName, SArray** pVgList) {
  STableMeta*   tbMeta = NULL;
  int32_t       code = 0;
  SVgroupInfo   vgroupInfo = {0};
  SCtgDBCache*  dbCache = NULL;
  SArray*       vgList = NULL;
  SDBVgInfo*    vgInfo = NULL;
  SCtgTbMetaCtx ctx = {0};
  ctx.pName = pTableName;
  ctx.flag = CTG_FLAG_UNKNOWN_STB;

  *pVgList = NULL;

  CTG_ERR_JRET(ctgGetTbMeta(pCtg, pConn, &ctx, &tbMeta));

  char db[TSDB_DB_FNAME_LEN] = {0};
  (void)tNameGetFullDbName(pTableName, db);

  SHashObj* vgHash = NULL;
  CTG_ERR_JRET(ctgGetDBVgInfo(pCtg, pConn, db, &dbCache, &vgInfo, NULL));

  if (dbCache) {
    vgHash = dbCache->vgCache.vgInfo->vgHash;
  } else {
    vgHash = vgInfo->vgHash;
  }

  if (tbMeta->tableType == TSDB_SUPER_TABLE) {
    CTG_ERR_JRET(ctgGenerateVgList(pCtg, vgHash, pVgList, db));
  } else {
    // USE HASH METHOD INSTEAD OF VGID IN TBMETA
    ctgError("tb:%s, invalid method to get none stb vgInfo, tbType:%d", pTableName->tname, tbMeta->tableType);
    CTG_ERR_JRET(TSDB_CODE_CTG_INVALID_INPUT);

#if 0  
    int32_t vgId = tbMeta->vgId;
    if (taosHashGetDup(vgHash, &vgId, sizeof(vgId), &vgroupInfo) != 0) {
      ctgWarn("table's vgId not found in vgroup list, vgId:%d, tbName:%s", vgId, tNameGetTableName(pTableName));
      CTG_ERR_JRET(TSDB_CODE_CTG_VG_META_MISMATCH);
    }

    vgList = taosArrayInit(1, sizeof(SVgroupInfo));
    if (NULL == vgList) {
      ctgError("taosArrayInit %d failed", (int32_t)sizeof(SVgroupInfo));
      CTG_ERR_JRET(terrno);    
    }

    if (NULL == taosArrayPush(vgList, &vgroupInfo)) {
      ctgError("taosArrayPush vgroupInfo to array failed, vgId:%d, tbName:%s", vgId, tNameGetTableName(pTableName));
      CTG_ERR_JRET(TSDB_CODE_CTG_INTERNAL_ERROR);
    }

    *pVgList = vgList;
    vgList = NULL;
#endif
  }

_return:

  if (dbCache) {
    ctgRUnlockVgInfo(dbCache);
    ctgReleaseDBCache(pCtg, dbCache);
  }

  taosMemoryFreeClear(tbMeta);

  if (vgInfo) {
    freeVgInfo(vgInfo);
  }

  if (vgList) {
    taosArrayDestroy(vgList);
    vgList = NULL;
  }

  CTG_RET(code);
}

int32_t ctgGetTbHashVgroup(SCatalog* pCtg, SRequestConnInfo* pConn, const SName* pTableName, SVgroupInfo* pVgroup, bool* exists) {
  if (IS_SYS_DBNAME(pTableName->dbname)) {
    ctgError("db:%s, no valid vgInfo for db", pTableName->dbname);
    CTG_ERR_RET(TSDB_CODE_CTG_INVALID_INPUT);
  }

  SCtgDBCache* dbCache = NULL;
  int32_t      code = 0;
  char         db[TSDB_DB_FNAME_LEN] = {0};
  (void)tNameGetFullDbName(pTableName, db);

  SDBVgInfo* vgInfo = NULL;
  CTG_ERR_JRET(ctgGetDBVgInfo(pCtg, pConn, db, &dbCache, &vgInfo, exists));

  if (exists && false == *exists) {
    ctgDebug("db:%s, vgInfo not in cache", pTableName->dbname);
    return TSDB_CODE_SUCCESS;
  }
  
  CTG_ERR_JRET(ctgGetVgInfoFromHashValue(pCtg, pConn ? &pConn->mgmtEps : NULL, vgInfo ? vgInfo : dbCache->vgCache.vgInfo, pTableName, pVgroup));

_return:

  if (dbCache) {
    ctgRUnlockVgInfo(dbCache);
    ctgReleaseDBCache(pCtg, dbCache);
  }

  if (vgInfo) {
    freeVgInfo(vgInfo);
  }

  CTG_RET(code);
}

int32_t ctgGetTbsHashVgId(SCatalog* pCtg, SRequestConnInfo* pConn, int32_t acctId, const char* pDb, const char* pTbs[], int32_t tbNum, int32_t* vgId) {
  if (IS_SYS_DBNAME(pDb)) {
    ctgError("db:%s, no valid vgInfo for db", pDb);
    CTG_ERR_RET(TSDB_CODE_CTG_INVALID_INPUT);
  }

  SCtgDBCache* dbCache = NULL;
  int32_t      code = 0;
  char         dbFName[TSDB_DB_FNAME_LEN] = {0};
  (void)snprintf(dbFName, TSDB_DB_FNAME_LEN, "%d.%s", acctId, pDb);

  SDBVgInfo* vgInfo = NULL;
  CTG_ERR_JRET(ctgGetDBVgInfo(pCtg, pConn, dbFName, &dbCache, &vgInfo, NULL));
  
  CTG_ERR_JRET(ctgGetVgIdsFromHashValue(pCtg, vgInfo ? vgInfo : dbCache->vgCache.vgInfo, dbFName, pTbs, tbNum, vgId));

_return:

  if (dbCache) {
    ctgRUnlockVgInfo(dbCache);
    ctgReleaseDBCache(pCtg, dbCache);
  }

  if (vgInfo) {
    freeVgInfo(vgInfo);
  }

  CTG_RET(code);
}


int32_t ctgGetCachedTbVgMeta(SCatalog* pCtg, const SName* pTableName, SVgroupInfo* pVgroup, STableMeta** pTableMeta) {
  int32_t      code = 0;
  char         db[TSDB_DB_FNAME_LEN] = {0};
  (void)tNameGetFullDbName(pTableName, db);
  SCtgDBCache *dbCache = NULL;
  SCtgTbCache *tbCache = NULL;

  CTG_ERR_RET(ctgAcquireVgMetaFromCache(pCtg, db, pTableName->tname, &dbCache, &tbCache));

  if (NULL == dbCache || NULL == tbCache) {
    *pTableMeta = NULL;
    return TSDB_CODE_SUCCESS;
  }

  CTG_ERR_JRET(ctgGetVgInfoFromHashValue(pCtg, NULL, dbCache->vgCache.vgInfo, pTableName, pVgroup));

  ctgRUnlockVgInfo(dbCache);

  SCtgTbMetaCtx ctx = {0};
  ctx.pName = (SName*)pTableName;
  ctx.flag = CTG_FLAG_UNKNOWN_STB;
  code = ctgCopyTbMeta(pCtg, &ctx, &dbCache, &tbCache, pTableMeta, db);

  ctgReleaseTbMetaToCache(pCtg, dbCache, tbCache);

  CTG_RET(code);

_return:
  
  ctgReleaseVgMetaToCache(pCtg, dbCache, tbCache);

  CTG_RET(code);
}


int32_t ctgRemoveTbMeta(SCatalog* pCtg, SName* pTableName, bool related) {
  int32_t code = 0;

  if (NULL == pCtg || NULL == pTableName) {
    CTG_ERR_RET(TSDB_CODE_CTG_INVALID_INPUT);
  }

  if (NULL == pCtg->dbCache) {
    return TSDB_CODE_SUCCESS;
  }

  CTG_ERR_JRET(ctgRemoveTbMetaFromCache(pCtg, pTableName, true, related));

_return:

  CTG_RET(code);
}


int32_t ctgRemoveViewMeta(SCatalog* pCtg, const char* dbFName, uint64_t dbId, const char* viewName, uint64_t viewId) {
  int32_t code = 0;

  if (NULL == pCtg || NULL == dbFName || NULL == viewName) {
    CTG_ERR_RET(TSDB_CODE_CTG_INVALID_INPUT);
  }

  if (NULL == pCtg->dbCache) {
    return TSDB_CODE_SUCCESS;
  }

  CTG_ERR_JRET(ctgDropViewMetaEnqueue(pCtg, dbFName, 0, viewName, viewId, true));

_return:

  CTG_RET(code);
}


static void ctgResetCacheTimerImpl(void) {
  if (atomic_load_8((int8_t *)&gCtgMgmt.exit)) {
    qDebug("catalog is exiting, skip reset cache monitor timer");
    return;
  }

  if (NULL == gCtgMgmt.timer) {
    qDebug("catalog timer is null, skip reset cache monitor timer");
    return;
  }

  if (taosTmrReset(ctgProcessTimerEvent, CTG_DEFAULT_CACHE_MON_MSEC, (void*)catalogTimerGeneration,
                   gCtgMgmt.timer, &gCtgMgmt.cacheTimer)) {
    qError("reset catalog cache monitor timer error, timer stopped");
  }
}

void ctgResetCacheTimer(void) {
  CTG_LOCK(CTG_READ, &gCtgMgmt.lock);
  ctgResetCacheTimerImpl();
  CTG_UNLOCK(CTG_READ, &gCtgMgmt.lock);
}

void ctgProcessTimerEvent(void *param, void *tmrId) {
  CTG_API_NENTER();
  // Stopping a timer does not cancel callbacks already dispatched by an earlier initialization.
  if (!gCtgMgmt.pCluster || (uintptr_t)param != catalogTimerGeneration) {
    CTG_API_NLEAVE();
  }

  ctgdShowCacheAndStatLocked();

  int32_t cacheMaxSize = atomic_load_32(&tsMetaCacheMaxSize);
  if (cacheMaxSize >= 0) {
    uint64_t cacheSize = 0;
    ctgGetGlobalCacheSize(&cacheSize);
    bool overflow = CTG_CACHE_OVERFLOW(cacheSize, cacheMaxSize);
    
    qDebug("catalog cache size: %" PRIu64"B, maxCaseSize:%dMB, %s", cacheSize, cacheMaxSize, overflow ? "overflow" : "NO overflow");

    if (overflow) {
      int32_t code = ctgClearCacheEnqueue(NULL, true, false);
      if (code) {
        qError("clear cache enqueue failed, error:%s", tstrerror(code));
        ctgResetCacheTimerImpl();
      }

      goto _return;
    }
  }

  qTrace("reset catalog timer");
  if (atomic_load_8((int8_t*)&gCtgMgmt.exit)) {
    goto _return;
  }

  ctgResetCacheTimerImpl();

_return:

  CTG_API_NLEAVE();
}

int32_t ctgGetDBCfg(SCatalog* pCtg, SRequestConnInfo* pConn, const char* dbFName, SDbCfgInfo* pDbCfg) {
  CTG_ERR_RET(ctgReadDBCfgFromCache(pCtg, dbFName, pDbCfg));

  if (pDbCfg->cfgVersion < 0) {
    CTG_ERR_RET(ctgGetDBCfgFromMnode(pCtg, pConn, dbFName, pDbCfg, NULL));
    SDbCfgInfo *pCfg = NULL;
    CTG_ERR_RET(ctgCloneDbCfgInfo(pDbCfg, &pCfg));    
    
    CTG_ERR_RET(ctgUpdateDbCfgEnqueue(pCtg, dbFName, pDbCfg->dbId, pCfg, false));
  }

  return TSDB_CODE_SUCCESS;
}


int32_t ctgGetTbTsmas(SCatalog* pCtg, SRequestConnInfo* pConn, SName* pTableName, SArray** ppRes) {
  STableTSMAInfoRsp tsmasRsp = {0};
  int32_t code = ctgGetTbTSMAFromMnode(pCtg, pConn, pTableName, &tsmasRsp, NULL, TDMT_MND_GET_TABLE_TSMA);
  if (code == TSDB_CODE_MND_SMA_NOT_EXIST) {
    code = 0;
    goto _return;
  }
  
  CTG_ERR_JRET(code);
  
  *ppRes = tsmasRsp.pTsmas;
  tsmasRsp.pTsmas = NULL;

  for (int32_t i = 0; i < (*ppRes)->size; ++i) {
    CTG_ERR_JRET(ctgUpdateTbTSMAEnqueue(pCtg, taosArrayGet((*ppRes), i), 0, false));
  }
  
  return TSDB_CODE_SUCCESS;

_return:

  if (tsmasRsp.pTsmas) {
    tFreeTableTSMAInfoRsp(&tsmasRsp);
  }
  CTG_RET(code);
}


int32_t ctgGetTsma(SCatalog* pCtg, SRequestConnInfo* pConn, const SName* pTsmaName, STableTSMAInfo** pTsma) {
  STableTSMAInfoRsp tsmaRsp = {0};
  int32_t code = ctgGetTbTSMAFromMnode(pCtg, pConn, pTsmaName, &tsmaRsp, NULL, TDMT_MND_GET_TSMA);
  if (code == TSDB_CODE_MND_SMA_NOT_EXIST) {
    code = 0;
    goto _return;
  }

  CTG_ERR_JRET(code);
  
  *pTsma = taosArrayGetP(tsmaRsp.pTsmas, 0);
  taosArrayDestroy(tsmaRsp.pTsmas);
  tsmaRsp.pTsmas = NULL;

_return:

  if (tsmaRsp.pTsmas) {
    tFreeTableTSMAInfoRsp(&tsmaRsp);
  }
  CTG_RET(code);
}


int32_t catalogInit(SCatalogCfg* cfg) {
  qInfo("catalog init");
  int32_t   code = TSDB_CODE_SUCCESS;
  bool      semReady = false;
  SHashObj* clusters = NULL;
  taosWLockLatch(&catalogLifecycleLock);
  CTG_LOCK(CTG_WRITE, &gCtgMgmt.lock);
  if (gCtgMgmt.pCluster) {
    CTG_UNLOCK(CTG_WRITE, &gCtgMgmt.lock);
    taosWUnLockLatch(&catalogLifecycleLock);
    qError("catalog already initialized");
    CTG_ERR_RET(TSDB_CODE_CTG_INVALID_INPUT);
  }

  atomic_store_8((int8_t*)&gCtgMgmt.exit, false);
  TAOS_MEMSET(&gCtgMgmt.cfg, 0, sizeof(gCtgMgmt.cfg));
  TAOS_MEMSET(&gCtgMgmt.queue, 0, sizeof(gCtgMgmt.queue));
  TAOS_MEMSET(&gCtgMgmt.statInfo, 0, sizeof(gCtgMgmt.statInfo));
  gCtgMgmt.jobPool = -1;

  if (cfg) {
    TAOS_MEMCPY(&gCtgMgmt.cfg, cfg, sizeof(*cfg));

    if (gCtgMgmt.cfg.maxDBCacheNum == 0) {
      gCtgMgmt.cfg.maxDBCacheNum = CTG_DEFAULT_CACHE_DB_NUMBER;
    }

    if (gCtgMgmt.cfg.maxTblCacheNum == 0) {
      gCtgMgmt.cfg.maxTblCacheNum = CTG_DEFAULT_CACHE_TBLMETA_NUMBER;
    }

    if (gCtgMgmt.cfg.maxViewCacheNum == 0) {
      gCtgMgmt.cfg.maxViewCacheNum = CTG_DEFAULT_CACHE_VIEW_NUMBER;
    }

    if (gCtgMgmt.cfg.maxTSMACacheNum == 0) {
      gCtgMgmt.cfg.maxTSMACacheNum = CTG_DEFAULT_CACHE_TSMA_NUMBER;
    }

    if (gCtgMgmt.cfg.dbRentSec == 0) {
      gCtgMgmt.cfg.dbRentSec = CTG_DEFAULT_RENT_SECOND;
    }

    if (gCtgMgmt.cfg.stbRentSec == 0) {
      gCtgMgmt.cfg.stbRentSec = CTG_DEFAULT_RENT_SECOND;
    }

    if (gCtgMgmt.cfg.viewRentSec == 0) {
      gCtgMgmt.cfg.viewRentSec = CTG_DEFAULT_RENT_SECOND;
    }
    
    if (gCtgMgmt.cfg.tsmaRentSec == 0) {
      gCtgMgmt.cfg.tsmaRentSec = CTG_DEFAULT_RENT_SECOND;
    }
  } else {
    gCtgMgmt.cfg.maxDBCacheNum = CTG_DEFAULT_CACHE_DB_NUMBER;
    gCtgMgmt.cfg.maxTblCacheNum = CTG_DEFAULT_CACHE_TBLMETA_NUMBER;
    gCtgMgmt.cfg.maxViewCacheNum = CTG_DEFAULT_CACHE_VIEW_NUMBER;
    gCtgMgmt.cfg.maxTSMACacheNum = CTG_DEFAULT_CACHE_TSMA_NUMBER;
    gCtgMgmt.cfg.dbRentSec = CTG_DEFAULT_RENT_SECOND;
    gCtgMgmt.cfg.stbRentSec = CTG_DEFAULT_RENT_SECOND;
    gCtgMgmt.cfg.viewRentSec = CTG_DEFAULT_RENT_SECOND;
    gCtgMgmt.cfg.tsmaRentSec = CTG_DEFAULT_RENT_SECOND;
  }

  clusters = taosHashInit(CTG_DEFAULT_CACHE_CLUSTER_NUMBER, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY),
                          false, HASH_ENTRY_LOCK);
  if (NULL == clusters) {
    qError("taosHashInit %d cluster cache failed", CTG_DEFAULT_CACHE_CLUSTER_NUMBER);
    code = TSDB_CODE_CTG_INTERNAL_ERROR;
    goto fail;
  }

  if (tsem_init(&gCtgMgmt.queue.reqSem, 0, 0)) {
    qError("tsem_init failed, terror:%s", tstrerror(terrno));
    code = TSDB_CODE_CTG_SYS_ERROR;
    goto fail;
  }
  semReady = true;

  gCtgMgmt.queue.head = taosMemoryCalloc(1, sizeof(SCtgQNode));
  if (NULL == gCtgMgmt.queue.head) {
    qError("calloc %d failed", (int32_t)sizeof(SCtgQNode));
    code = terrno ? terrno : TSDB_CODE_OUT_OF_MEMORY;
    goto fail;
  }
  gCtgMgmt.queue.tail = gCtgMgmt.queue.head;

  gCtgMgmt.jobPool = taosOpenRef(200, ctgFreeJob);
  if (gCtgMgmt.jobPool < 0) {
    code = gCtgMgmt.jobPool;
    qError("taosOpenRef failed, error:%s", tstrerror(code));
    goto fail;
  }

  gCtgMgmt.timer = taosTmrInit(0, 0, 0, "catalog");
  if (NULL == gCtgMgmt.timer) {
    qError("init timer failed, error:%s", tstrerror(terrno));
    code = terrno ? terrno : TSDB_CODE_CTG_SYS_ERROR;
    goto fail;
  }

  ++catalogTimerGeneration;
  gCtgMgmt.cacheTimer = taosTmrStart(ctgProcessTimerEvent, CTG_DEFAULT_CACHE_MON_MSEC,
                                     (void*)catalogTimerGeneration, gCtgMgmt.timer);
  if (NULL == gCtgMgmt.cacheTimer) {
    qError("start cache timer failed");
    code = terrno ? terrno : TSDB_CODE_CTG_SYS_ERROR;
    goto fail;
  }

  code = ctgStartUpdateThread();
  if (code) goto fail;

  // The hash is the readiness marker for both readers and synchronous cache queue requests.
  atomic_store_ptr(&gCtgMgmt.pCluster, clusters);
  CTG_UNLOCK(CTG_WRITE, &gCtgMgmt.lock);
  qInfo("catalog initialized, maxDb:%u, maxTbl:%u, dbRentSec:%u, stbRentSec:%u", gCtgMgmt.cfg.maxDBCacheNum,
        gCtgMgmt.cfg.maxTblCacheNum, gCtgMgmt.cfg.dbRentSec, gCtgMgmt.cfg.stbRentSec);
  taosWUnLockLatch(&catalogLifecycleLock);
  return TSDB_CODE_SUCCESS;

fail:
  CTG_UNLOCK(CTG_WRITE, &gCtgMgmt.lock);
  if (gCtgMgmt.cacheTimer && !taosTmrStopA(&gCtgMgmt.cacheTimer)) {
    qDebug("catalog cache timer already expired during initialization cleanup");
  }
  if (gCtgMgmt.timer) {
    taosTmrCleanUp(gCtgMgmt.timer);
    gCtgMgmt.timer = NULL;
  }
  if (gCtgMgmt.jobPool >= 0) taosCloseRef(gCtgMgmt.jobPool);
  gCtgMgmt.jobPool = -1;
  taosMemoryFreeClear(gCtgMgmt.queue.head);
  gCtgMgmt.queue.tail = NULL;
  if (semReady) {
    int32_t destroyCode = tsem_destroy(&gCtgMgmt.queue.reqSem);
    if (destroyCode) qError("failed to destroy catalog queue semaphore: %s", tstrerror(destroyCode));
  }
  taosHashCleanup(clusters);
  taosWUnLockLatch(&catalogLifecycleLock);
  CTG_RET(code);
}

static int32_t ctgGetHandle(int64_t clusterId, bool forStreamReload, SCatalog** catalogHandle) {
  if (NULL == catalogHandle) {
    CTG_ERR_RET(TSDB_CODE_CTG_INVALID_INPUT);
  }

  CTG_API_ENTER();

  if (NULL == gCtgMgmt.pCluster) {
    qError("catalog cluster cache are not ready, clusterId:0x%" PRIx64, clusterId);
    CTG_API_LEAVE(TSDB_CODE_CTG_NOT_READY);
  }

  int32_t   code = 0;
  SCatalog* clusterCtg = NULL;

  // The purpose is part of the local map key. Both handles use the real cluster ID for RPCs.
  const int64_t key[] = {clusterId, forStreamReload};
  while (true) {
    SCatalog** ctg = (SCatalog**)taosHashGet(gCtgMgmt.pCluster, key, sizeof(key));

    if (ctg && (*ctg)) {
      *catalogHandle = *ctg;
      CTG_STAT_HIT_INC(CTG_CI_CLUSTER, 1);
      qTrace("ctg:%p, get catalog handle from cache, clusterId:0x%" PRIx64, *ctg, clusterId);
      CTG_API_LEAVE(TSDB_CODE_SUCCESS);
    }

    CTG_STAT_NHIT_INC(CTG_CI_CLUSTER, 1);

    clusterCtg = taosMemoryCalloc(1, sizeof(SCatalog));
    if (NULL == clusterCtg) {
      qError("calloc %d failed", (int32_t)sizeof(SCatalog));
      CTG_API_LEAVE(terrno);
    }

    clusterCtg->clusterId = clusterId;

    CTG_ERR_JRET(ctgMetaRentInit(&clusterCtg->dbRent, gCtgMgmt.cfg.dbRentSec, CTG_RENT_DB, sizeof(SDbCacheInfo)));
    CTG_ERR_JRET(ctgMetaRentInit(&clusterCtg->stbRent, gCtgMgmt.cfg.stbRentSec, CTG_RENT_STABLE, sizeof(SSTableVersion)));
    CTG_ERR_JRET(ctgMetaRentInit(&clusterCtg->viewRent, gCtgMgmt.cfg.viewRentSec, CTG_RENT_VIEW, sizeof(SViewVersion)));
    CTG_ERR_JRET(ctgMetaRentInit(&clusterCtg->tsmaRent, gCtgMgmt.cfg.tsmaRentSec, CTG_RENT_TSMA, sizeof(STSMAVersion)));

    clusterCtg->dbCache = taosHashInit(gCtgMgmt.cfg.maxDBCacheNum, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY),
                                       false, HASH_ENTRY_LOCK);
    if (NULL == clusterCtg->dbCache) {
      qError("taosHashInit %d dbCache failed", CTG_DEFAULT_CACHE_DB_NUMBER);
      CTG_ERR_JRET(terrno);
    }

    clusterCtg->userCache = taosHashInit(gCtgMgmt.cfg.maxUserCacheNum,
                                         taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), false, HASH_ENTRY_LOCK);
    if (NULL == clusterCtg->userCache) {
      qError("taosHashInit %d user cache failed", gCtgMgmt.cfg.maxUserCacheNum);
      CTG_ERR_JRET(terrno);
    }

#ifdef TD_ENTERPRISE
    code = ctgInitExtSourceCache(clusterCtg);
    if (code) {
      qError("catalogGetHandle: ctgInitExtSourceCache failed, clusterId:0x%" PRIx64 ", error:%s",
             clusterId, tstrerror(code));
      goto _return;
    }
#endif

    code = taosHashPut(gCtgMgmt.pCluster, key, sizeof(key), &clusterCtg, POINTER_BYTES);
    if (code) {
      if (HASH_NODE_EXIST(code)) {
        ctgFreeHandleImpl(clusterCtg);
        continue;
      }

      qError("taosHashPut catalog to cache failed, clusterId:0x%" PRIx64, clusterId);
      CTG_ERR_JRET(TSDB_CODE_CTG_INTERNAL_ERROR);
    }

    qDebug("ctg:%p, add catalog to cache, clusterId:0x%" PRIx64, clusterCtg, clusterId);

    break;
  }

  *catalogHandle = clusterCtg;

  CTG_STAT_NUM_INC(CTG_CI_CLUSTER, 1);

  CTG_API_LEAVE(TSDB_CODE_SUCCESS);

_return:

  ctgFreeHandleImpl(clusterCtg);

  CTG_API_LEAVE(code);
}

int32_t catalogGetHandle(int64_t clusterId, SCatalog** catalogHandle) {
  return ctgGetHandle(clusterId, false, catalogHandle);
}

int32_t catalogGetStreamReloadHandle(int64_t clusterId, SCatalog** catalogHandle) {
  if (!catalogHandle) return TSDB_CODE_CTG_INVALID_INPUT;
  *catalogHandle = NULL;
  SCatalog* handle = NULL;
  CTG_ERR_RET(ctgGetHandle(clusterId, true, &handle));
  // The worker drains earlier updates to this handle before clearing it for the next compilation.
  CTG_ERR_RET(ctgClearCacheEnqueue(handle, false, true));
  *catalogHandle = handle;
  return TSDB_CODE_SUCCESS;
}

int32_t catalogGetDBVgVersion(SCatalog* pCtg, const char* dbFName, int32_t* version, int64_t* dbId, int32_t* tableNum, int64_t* pStateTs) {
  CTG_API_ENTER();

  if (NULL == pCtg || NULL == dbFName || NULL == version || NULL == dbId || NULL == tableNum || NULL == pStateTs) {
    CTG_API_LEAVE(TSDB_CODE_CTG_INVALID_INPUT);
  }

  SCtgDBCache* dbCache = NULL;
  int32_t      code = 0;

  CTG_ERR_JRET(ctgAcquireVgInfoFromCache(pCtg, dbFName, &dbCache));
  if (NULL == dbCache) {
    *version = CTG_DEFAULT_INVALID_VERSION;
    CTG_API_LEAVE(TSDB_CODE_SUCCESS);
  }

  *version = dbCache->vgCache.vgInfo->vgVersion;
  *dbId = dbCache->dbId;
  *tableNum = dbCache->vgCache.vgInfo->numOfTable;

  ctgReleaseVgInfoToCache(pCtg, dbCache);

  ctgDebug("db:%s, get db vgVersion from cache, vgVersion:%d", dbFName, *version);

  CTG_API_LEAVE(TSDB_CODE_SUCCESS);

_return:

  CTG_API_LEAVE(code);
}

int32_t catalogGetDBVgList(SCatalog* pCtg, SRequestConnInfo* pConn, const char* dbFName, SArray** vgroupList) {
  CTG_API_ENTER();

  if (NULL == pCtg || NULL == dbFName || NULL == pConn || NULL == vgroupList) {
    CTG_API_LEAVE(TSDB_CODE_CTG_INVALID_INPUT);
  }

  SCtgDBCache* dbCache = NULL;
  int32_t      code = 0;
  SArray*      vgList = NULL;
  SHashObj*    vgHash = NULL;
  SDBVgInfo*   vgInfo = NULL;
  CTG_ERR_JRET(ctgGetDBVgInfo(pCtg, pConn, dbFName, &dbCache, &vgInfo, NULL));
  if (dbCache) {
    vgHash = dbCache->vgCache.vgInfo->vgHash;
  } else {
    vgHash = vgInfo->vgHash;
  }

  CTG_ERR_JRET(ctgGenerateVgList(pCtg, vgHash, &vgList, dbFName));

  *vgroupList = vgList;
  vgList = NULL;

_return:

  if (dbCache) {
    ctgRUnlockVgInfo(dbCache);
    ctgReleaseDBCache(pCtg, dbCache);
  }

  if (vgInfo) {
    freeVgInfo(vgInfo);
  }

  CTG_API_LEAVE(code);
}

int32_t catalogGetDBVgInfo(SCatalog* pCtg, SRequestConnInfo* pConn, const char* dbFName, TAOS_DB_ROUTE_INFO* pInfo) {
  CTG_API_ENTER();

  if (NULL == pCtg || NULL == dbFName || NULL == pConn || NULL == pInfo) {
    CTG_API_LEAVE(TSDB_CODE_CTG_INVALID_INPUT);
  }

  SCtgDBCache* dbCache = NULL;
  int32_t      code = 0;
  SDBVgInfo*   dbInfo = NULL;
  CTG_ERR_JRET(ctgGetDBVgInfo(pCtg, pConn, dbFName, &dbCache, &dbInfo, NULL));
  if (dbCache) {
    dbInfo = dbCache->vgCache.vgInfo;
  }

  pInfo->routeVersion = dbInfo->vgVersion;
  pInfo->hashPrefix = dbInfo->hashPrefix;
  pInfo->hashSuffix = dbInfo->hashSuffix;
  pInfo->hashMethod = dbInfo->hashMethod;
  pInfo->vgNum = taosHashGetSize(dbInfo->vgHash);
  if (pInfo->vgNum <= 0) {
    ctgError("db:%s, invalid vgNum %d in db vgHash", dbFName, pInfo->vgNum);
    CTG_ERR_JRET(TSDB_CODE_CTG_INTERNAL_ERROR);
  }

  pInfo->vgHash = taosMemoryCalloc(pInfo->vgNum, sizeof(TAOS_VGROUP_HASH_INFO));
  if (NULL == pInfo->vgHash) {
    CTG_ERR_JRET(terrno);
  }

  SVgroupInfo* vgInfo = NULL;  
  int32_t i = 0;
  void* pIter = taosHashIterate(dbInfo->vgHash, NULL);
  while (pIter) {
    vgInfo = pIter;

    pInfo->vgHash[i].vgId = vgInfo->vgId;
    pInfo->vgHash[i].hashBegin = vgInfo->hashBegin;
    pInfo->vgHash[i].hashEnd = vgInfo->hashEnd;
    
    pIter = taosHashIterate(dbInfo->vgHash, pIter);
    vgInfo = NULL;
    ++i;
  }

_return:

  if (dbCache) {
    ctgRUnlockVgInfo(dbCache);
    ctgReleaseDBCache(pCtg, dbCache);
  } else if (dbInfo) {
    freeVgInfo(dbInfo);
  }

  CTG_API_LEAVE(code);
}

int32_t catalogUpdateDBVgInfo(SCatalog* pCtg, const char* dbFName, uint64_t dbId, SDBVgInfo* dbInfo) {
  CTG_API_ENTER();

  int32_t code = 0;

  if (NULL == pCtg || NULL == dbFName || NULL == dbInfo) {
    freeVgInfo(dbInfo);
    CTG_ERR_JRET(TSDB_CODE_CTG_INVALID_INPUT);
  }

  code = ctgUpdateVgroupEnqueue(pCtg, dbFName, dbId, dbInfo, false);

_return:

  CTG_API_LEAVE(code);
}

int32_t catalogUpdateDbCfg(SCatalog* pCtg, const char* dbFName, uint64_t dbId, SDbCfgInfo* cfgInfo) {
  CTG_API_ENTER();

  int32_t code = 0;

  if (NULL == pCtg || NULL == dbFName || NULL == cfgInfo) {
    freeDbCfgInfo(cfgInfo);
    CTG_ERR_JRET(TSDB_CODE_CTG_INVALID_INPUT);
  }

  code = ctgUpdateDbCfgEnqueue(pCtg, dbFName, dbId, cfgInfo, false);

_return:

  CTG_API_LEAVE(code);
}

int32_t catalogRemoveDB(SCatalog* pCtg, const char* dbFName, uint64_t dbId) {
  CTG_API_ENTER();

  int32_t code = 0;

  if (NULL == pCtg || NULL == dbFName) {
    CTG_API_LEAVE(TSDB_CODE_CTG_INVALID_INPUT);
  }

  if (NULL == pCtg->dbCache) {
    CTG_API_LEAVE(TSDB_CODE_SUCCESS);
  }

  CTG_ERR_JRET(ctgDropDbCacheEnqueue(pCtg, dbFName, dbId));

  CTG_API_LEAVE(TSDB_CODE_SUCCESS);

_return:

  CTG_API_LEAVE(code);
}

int32_t catalogUpdateVgEpSet(SCatalog* pCtg, const char* dbFName, int32_t vgId, SEpSet* epSet) {
  CTG_API_ENTER();

  int32_t code = 0;

  if (NULL == pCtg || NULL == dbFName || NULL == epSet) {
    CTG_API_LEAVE(TSDB_CODE_CTG_INVALID_INPUT);
  }

  CTG_ERR_JRET(ctgUpdateVgEpsetEnqueue(pCtg, (char*)dbFName, vgId, epSet));

_return:

  CTG_API_LEAVE(code);
}

int32_t catalogUpdateTableIndex(SCatalog* pCtg, STableIndexRsp* pRsp) {
  CTG_API_ENTER();

  int32_t code = 0;

  if (NULL == pCtg || NULL == pRsp) {
    CTG_API_LEAVE(TSDB_CODE_CTG_INVALID_INPUT);
  }

  STableIndex* pIndex = taosMemoryCalloc(1, sizeof(STableIndex));
  if (NULL == pIndex) {
    CTG_API_LEAVE(terrno);
  }

  TAOS_MEMCPY(pIndex, pRsp, sizeof(STableIndex));

  CTG_ERR_JRET(ctgUpdateTbIndexEnqueue(pCtg, &pIndex, false));

_return:

  CTG_API_LEAVE(code);
}

int32_t catalogRemoveTableMeta(SCatalog* pCtg, SName* pTableName) {
  CTG_API_ENTER();

  CTG_API_LEAVE(ctgRemoveTbMeta(pCtg, pTableName, false));
}

int32_t catalogRemoveTableRelatedMeta(SCatalog* pCtg, SName* pTableName) {
  CTG_API_ENTER();

  CTG_API_LEAVE(ctgRemoveTbMeta(pCtg, pTableName, true));
}


int32_t catalogRemoveStbMeta(SCatalog* pCtg, const char* dbFName, uint64_t dbId, const char* stbName, uint64_t suid) {
  CTG_API_ENTER();

  int32_t code = 0;

  if (NULL == pCtg || NULL == dbFName || NULL == stbName) {
    CTG_API_LEAVE(TSDB_CODE_CTG_INVALID_INPUT);
  }

  if (NULL == pCtg->dbCache) {
    CTG_API_LEAVE(TSDB_CODE_SUCCESS);
  }

  CTG_ERR_JRET(ctgDropStbMetaEnqueue(pCtg, dbFName, dbId, stbName, suid, true));

  CTG_API_LEAVE(TSDB_CODE_SUCCESS);

_return:

  CTG_API_LEAVE(code);
}

int32_t catalogGetTableMeta(SCatalog* pCtg, SRequestConnInfo* pConn, const SName* pTableName, STableMeta** pTableMeta) {
  CTG_API_ENTER();

  SCtgTbMetaCtx ctx = {0};
  ctx.pName = (SName*)pTableName;
  ctx.flag = CTG_FLAG_UNKNOWN_STB;

  CTG_API_LEAVE(ctgGetTbMeta(pCtg, pConn, &ctx, pTableMeta));
}

int32_t ctgGetCachedTbMeta(SCatalog* pCtg, const SName* pTableName, STableMeta** pTableMeta) {
  SCtgTbMetaCtx ctx = {.pName = (SName*)pTableName, .flag = CTG_FLAG_UNKNOWN_STB | CTG_FLAG_ONLY_CACHE};
  return ctgGetTbMeta(pCtg, NULL, &ctx, pTableMeta);
}

int32_t catalogGetCachedTableMeta(SCatalog* pCtg, const SName* pTableName, STableMeta** pTableMeta) {
  CTG_API_ENTER();
  CTG_API_LEAVE(ctgGetCachedTbMeta(pCtg, pTableName, pTableMeta));
}


int32_t catalogGetSTableMeta(SCatalog* pCtg, SRequestConnInfo* pConn, const SName* pTableName,
                             STableMeta** pTableMeta) {
  CTG_API_ENTER();

  SCtgTbMetaCtx ctx = {0};
  ctx.pName = (SName*)pTableName;
  ctx.flag = CTG_FLAG_STB;

  CTG_API_LEAVE(ctgGetTbMeta(pCtg, pConn, &ctx, pTableMeta));
}

int32_t catalogGetCachedSTableMeta(SCatalog* pCtg, const SName* pTableName,          STableMeta** pTableMeta) {
  CTG_API_ENTER();

  SCtgTbMetaCtx ctx = {0};
  ctx.pName = (SName*)pTableName;
  ctx.flag = CTG_FLAG_STB | CTG_FLAG_ONLY_CACHE;

  CTG_API_LEAVE(ctgGetTbMeta(pCtg, NULL, &ctx, pTableMeta));
}

int32_t catalogGetCachedTableTypeAndSuid(SCatalog* pCtg, const SName* pTableName, int8_t* pTableType, uint64_t* pSuid) {
  CTG_API_ENTER();
  CTG_API_LEAVE(ctgReadTbTypeAndSuidFromCache(pCtg, pTableName, pTableType, pSuid));
}

int32_t catalogUpdateTableMeta(SCatalog* pCtg, STableMetaRsp* pMsg) {
  CTG_API_ENTER();

  if (NULL == pCtg || NULL == pMsg) {
    CTG_API_LEAVE(TSDB_CODE_CTG_INVALID_INPUT);
  }

  int32_t code = 0;
  CTG_ERR_JRET(ctgUpdateTbMeta(pCtg, pMsg, true));

_return:

  CTG_API_LEAVE(code);
}

int32_t catalogAsyncUpdateTableMeta(SCatalog* pCtg, STableMetaRsp* pMsg) {
  CTG_API_ENTER();

  if (NULL == pCtg || NULL == pMsg) {
    CTG_API_LEAVE(TSDB_CODE_CTG_INVALID_INPUT);
  }

  int32_t code = 0;
  CTG_ERR_JRET(ctgUpdateTbMeta(pCtg, pMsg, false));

_return:

  CTG_API_LEAVE(code);
}


int32_t catalogChkTbMetaVersion(SCatalog* pCtg, SRequestConnInfo* pConn, SArray* pTables) {
  CTG_API_ENTER();

  if (NULL == pCtg || NULL == pConn || NULL == pTables) {
    CTG_API_LEAVE(TSDB_CODE_CTG_INVALID_INPUT);
  }

  int32_t code = TSDB_CODE_SUCCESS;
  SName   name = {0};
  int32_t sver = 0;
  int32_t tver = 0;
  int32_t rver = 0;
  int32_t tbNum = taosArrayGetSize(pTables);
  for (int32_t i = 0; i < tbNum; ++i) {
    STbSVersion* pTb = (STbSVersion*)taosArrayGet(pTables, i);
    if (NULL == pTb) {
      ctgError("fail to get the %dth table, tbNum:%d", i, tbNum);
      CTG_ERR_JRET(TSDB_CODE_CTG_INVALID_INPUT);
    }
    
    if (NULL == pTb->tbFName || 0 == pTb->tbFName[0]) {
      continue;
    }

    if (tNameFromString(&name, pTb->tbFName, T_NAME_ACCT | T_NAME_DB | T_NAME_TABLE)) {
      ctgError("invalid tbFName format, tbFName:%s, idx:%d", pTb->tbFName, i);
      CTG_ERR_JRET(TSDB_CODE_CTG_INVALID_INPUT);
    }

    if (IS_SYS_DBNAME(name.dbname)) {
      continue;
    }

    int32_t  tbType = 0;
    uint64_t suid = 0;
    char     stbName[TSDB_TABLE_FNAME_LEN];
    CTG_ERR_JRET(ctgReadTbVerFromCache(pCtg, &name, &sver, &tver, &rver, &tbType, &suid, stbName));
    if ((sver >= 0 && sver < pTb->sver) || (tver >= 0 && tver < pTb->tver) || (rver >= 0 && rver < pTb->rver)) {
      switch (tbType) {
        case TSDB_CHILD_TABLE: {
          SName stb = name;
          tstrncpy(stb.tname, stbName, sizeof(stb.tname));
          CTG_ERR_JRET(ctgRemoveTbMeta(pCtg, &stb, false));
          break;
        }
        case TSDB_VIRTUAL_CHILD_TABLE: {
          CTG_ERR_JRET(ctgRemoveTbMeta(pCtg, &name, false));
          break;
        }
        case TSDB_SUPER_TABLE:
        case TSDB_NORMAL_TABLE:
        case TSDB_VIRTUAL_NORMAL_TABLE: {
          CTG_ERR_JRET(ctgRemoveTbMeta(pCtg, &name, false));
          break;
        }
        default:
          ctgError("ignore table type %d", tbType);
          break;
      }
    }
  }

_return:

  CTG_API_LEAVE(code);
}

int32_t catalogRefreshDBVgInfo(SCatalog* pCtg, SRequestConnInfo* pConn, const char* dbFName) {
  CTG_API_ENTER();

  if (NULL == pCtg || NULL == pConn || NULL == dbFName) {
    CTG_API_LEAVE(TSDB_CODE_CTG_INVALID_INPUT);
  }

  CTG_API_LEAVE(ctgRefreshDBVgInfo(pCtg, pConn, dbFName));
}

int32_t catalogRefreshSysDbVgInfo(SCatalog* pCtg, SRequestConnInfo* pConn, const char* dbFName) {
  CTG_API_ENTER();

  if (NULL == pCtg || NULL == pConn || NULL == dbFName) {
    CTG_API_LEAVE(TSDB_CODE_CTG_INVALID_INPUT);
  }

  CTG_API_LEAVE(ctgRefreshSysDbVgInfo(pCtg, pConn, dbFName));
}

int32_t catalogRefreshTableMeta(SCatalog* pCtg, SRequestConnInfo* pConn, const SName* pTableName, int32_t isSTable) {
  CTG_API_ENTER();

  if (NULL == pCtg || NULL == pConn || NULL == pTableName) {
    CTG_API_LEAVE(TSDB_CODE_CTG_INVALID_INPUT);
  }

  SCtgTbMetaCtx ctx = {0};
  ctx.pName = (SName*)pTableName;
  ctx.flag = CTG_FLAG_FORCE_UPDATE | CTG_FLAG_MAKE_STB(isSTable);
  if (IS_SYS_DBNAME(ctx.pName->dbname)) {
    CTG_FLAG_SET_SYS_DB(ctx.flag);
  }

  CTG_API_LEAVE(ctgRefreshTbMeta(pCtg, pConn, &ctx, NULL, true));
}

int32_t catalogRefreshGetTableMeta(SCatalog* pCtg, SRequestConnInfo* pConn, const SName* pTableName,
                                   STableMeta** pTableMeta, int32_t isSTable) {
  CTG_API_ENTER();

  SCtgTbMetaCtx ctx = {0};
  ctx.pName = (SName*)pTableName;
  ctx.flag = CTG_FLAG_FORCE_UPDATE | CTG_FLAG_MAKE_STB(isSTable);

  CTG_API_LEAVE(ctgGetTbMeta(pCtg, pConn, &ctx, pTableMeta));
}

int32_t catalogGetTableDistVgInfo(SCatalog* pCtg, SRequestConnInfo* pConn, const SName* pTableName, SArray** pVgList) {
  CTG_API_ENTER();

  if (NULL == pCtg || NULL == pConn || NULL == pTableName || NULL == pVgList) {
    CTG_API_LEAVE(TSDB_CODE_CTG_INVALID_INPUT);
  }

  if (IS_SYS_DBNAME(pTableName->dbname)) {
    ctgError("no valid vgInfo for db, dbname:%s", pTableName->dbname);
    CTG_API_LEAVE(TSDB_CODE_CTG_INVALID_INPUT);
  }

  CTG_API_LEAVE(ctgGetTbDistVgInfo(pCtg, pConn, (SName*)pTableName, pVgList));
}

int32_t catalogGetTableHashVgroup(SCatalog* pCtg, SRequestConnInfo* pConn, const SName* pTableName,
                                  SVgroupInfo* pVgroup) {
  CTG_API_ENTER();

  CTG_API_LEAVE(ctgGetTbHashVgroup(pCtg, pConn, pTableName, pVgroup, NULL));
}

int32_t catalogGetTablesHashVgId(SCatalog* pCtg, SRequestConnInfo* pConn, int32_t acctId, const char* pDb, const char* pTableName[],
                                  int32_t tableNum, int32_t *vgId) {
  CTG_API_ENTER();

  CTG_API_LEAVE(ctgGetTbsHashVgId(pCtg, pConn, acctId, pDb, pTableName, tableNum, vgId));
}

int32_t catalogGetCachedTableHashVgroup(SCatalog* pCtg, const SName* pTableName,           SVgroupInfo* pVgroup, bool* exists) {
  CTG_API_ENTER();

  CTG_API_LEAVE(ctgGetTbHashVgroup(pCtg, NULL, pTableName, pVgroup, exists));
}

int32_t catalogGetCachedTableVgMeta(SCatalog* pCtg, const SName* pTableName,          SVgroupInfo* pVgroup, STableMeta** pTableMeta) {
  CTG_API_ENTER();

  CTG_API_LEAVE(ctgGetCachedTbVgMeta(pCtg, pTableName, pVgroup, pTableMeta));
}

#if 0
int32_t catalogGetAllMeta(SCatalog* pCtg, SRequestConnInfo* pConn, const SCatalogReq* pReq, SMetaData* pRsp) {
  CTG_API_ENTER();

  if (NULL == pCtg || NULL == pConn || NULL == pReq || NULL == pRsp) {
    CTG_API_LEAVE(TSDB_CODE_CTG_INVALID_INPUT);
  }

  int32_t code = 0;
  pRsp->pTableMeta = NULL;

  if (pReq->pTableMeta) {
    int32_t tbNum = (int32_t)taosArrayGetSize(pReq->pTableMeta);
    if (tbNum <= 0) {
      ctgError("empty table name list, tbNum:%d", tbNum);
      CTG_ERR_JRET(TSDB_CODE_CTG_INVALID_INPUT);
    }

    pRsp->pTableMeta = taosArrayInit(tbNum, POINTER_BYTES);
    if (NULL == pRsp->pTableMeta) {
      ctgError("taosArrayInit %d failed", tbNum);
      CTG_ERR_JRET(terrno);
    }

    for (int32_t i = 0; i < tbNum; ++i) {
      SName*        name = taosArrayGet(pReq->pTableMeta, i);
      STableMeta*   pTableMeta = NULL;
      SCtgTbMetaCtx ctx = {0};
      ctx.pName = name;
      ctx.flag = CTG_FLAG_UNKNOWN_STB;

      CTG_ERR_JRET(ctgGetTbMeta(pCtg, pConn, &ctx, &pTableMeta));

      if (NULL == taosArrayPush(pRsp->pTableMeta, &pTableMeta)) {
        ctgError("taosArrayPush failed, idx:%d", i);
        taosMemoryFreeClear(pTableMeta);
        CTG_ERR_JRET(terrno);
      }
    }
  }

  if (pReq->qNodeRequired) {
    pRsp->pQnodeList = taosArrayInit(10, sizeof(SQueryNodeLoad));
    CTG_ERR_JRET(ctgGetQnodeListFromMnode(pCtg, pConn, pRsp->pQnodeList, NULL));
  }

  CTG_API_LEAVE(TSDB_CODE_SUCCESS);

_return:

  if (pRsp->pTableMeta) {
    int32_t aSize = taosArrayGetSize(pRsp->pTableMeta);
    for (int32_t i = 0; i < aSize; ++i) {
      STableMeta* pMeta = taosArrayGetP(pRsp->pTableMeta, i);
      taosMemoryFreeClear(pMeta);
    }

    taosArrayDestroy(pRsp->pTableMeta);
    pRsp->pTableMeta = NULL;
  }

  CTG_API_LEAVE(code);
}
#endif

int32_t catalogAsyncGetAllMeta(SCatalog* pCtg, SRequestConnInfo* pConn, const SCatalogReq* pReq, catalogCallback fp,
                               void* param, int64_t* jobId) {
  CTG_API_ENTER();

  if (NULL == pCtg || NULL == pConn || NULL == pReq || NULL == fp || NULL == param) {
    CTG_API_LEAVE(TSDB_CODE_CTG_INVALID_INPUT);
  }

  int32_t  code = 0;
  SCtgJob* pJob = NULL;
  CTG_ERR_JRET(ctgInitJob(pCtg, pConn, &pJob, pReq, fp, param));

  CTG_ERR_JRET(ctgLaunchJob(pJob));

  // NOTE: here the assignment of jobId is invalid, may over-write the true scheduler created query job.
  //  *jobId = pJob->refId;

_return:
  CTG_UNLOCK(CTG_READ, &gCtgMgmt.lock);
  if (pJob) {
    const int32_t pool = pJob->refPool;
    const int64_t id = pJob->refId;
    if (atomic_exchange_8(&pJob->inlineCallback, 0)) {
      (void)ctgCallUserCb(pJob);
      code = 0;  // The callback delivered the outcome.
    } else if (code) {
      int32_t removeCode = taosRemoveRef(pool, id);
      if (removeCode) qError("catalog job:%" PRId64 " failed to remove reference: %s", id, tstrerror(removeCode));
    }
    int32_t releaseCode = taosReleaseRef(pool, id);
    if (releaseCode) qError("catalog job:%" PRId64 " failed to release reference: %s", id, tstrerror(releaseCode));
  }
  CTG_API_LEAVE_NOLOCK(code);
}

int32_t catalogGetQnodeList(SCatalog* pCtg, SRequestConnInfo* pConn, SArray* pQnodeList) {
  CTG_API_ENTER();

  int32_t code = 0;
  if (NULL == pCtg || NULL == pConn || NULL == pQnodeList) {
    CTG_API_LEAVE(TSDB_CODE_CTG_INVALID_INPUT);
  }

  CTG_CACHE_NHIT_INC(CTG_CI_QNODE, 1);
  CTG_ERR_JRET(ctgGetQnodeListFromMnode(pCtg, pConn, pQnodeList, NULL));

_return:

  CTG_API_LEAVE(code);
}

int32_t catalogGetDnodeList(SCatalog* pCtg, SRequestConnInfo* pConn, SArray** pDnodeList) {
  CTG_API_ENTER();

  int32_t code = 0;
  if (NULL == pCtg || NULL == pConn || NULL == pDnodeList) {
    CTG_API_LEAVE(TSDB_CODE_CTG_INVALID_INPUT);
  }

  CTG_CACHE_NHIT_INC(CTG_CI_DNODE, 1);
  CTG_ERR_JRET(ctgGetDnodeListFromMnode(pCtg, pConn, pDnodeList, NULL));

_return:

  CTG_API_LEAVE(code);
}

int32_t catalogGetExpiredSTables(SCatalog* pCtg, SSTableVersion** stables, uint32_t* num) {
  CTG_API_ENTER();

  if (NULL == pCtg || NULL == stables || NULL == num) {
    CTG_API_LEAVE(TSDB_CODE_CTG_INVALID_INPUT);
  }

  CTG_API_LEAVE(ctgMetaRentGet(&pCtg->stbRent, (void**)stables, num, sizeof(SSTableVersion)));
}

int32_t catalogGetExpiredViews(SCatalog* pCtg, int64_t reqId, SViewVersion** views, uint32_t* num,
                               SDynViewVersion** dynViewVersion) {
  CTG_API_ENTER();

  if (NULL == pCtg || NULL == views || NULL == num || NULL == dynViewVersion) {
    CTG_API_LEAVE(TSDB_CODE_CTG_INVALID_INPUT);
  }

  CTG_API_LEAVE(ctgGetViewsForHbCheck(pCtg, reqId, views, num, dynViewVersion));
}

int32_t catalogApplyViewHbVersion(SCatalog* pCtg, const SDynViewVersion* pVer, int64_t rspReqId) {
  CTG_API_ENTER();

  CTG_API_LEAVE(ctgApplyViewHbVersion(pCtg, pVer, rspReqId));
}

int32_t catalogViewSweepOnHbRspDone(SCatalog* pCtg, int64_t rspReqId, bool sawDynVer) {
  CTG_API_ENTER();

  CTG_API_LEAVE(ctgViewSweepOnHbRspDone(pCtg, rspReqId, sawDynVer));
}

int32_t catalogViewSweepTryCommit(SCatalog* pCtg) {
  CTG_API_ENTER();

  CTG_API_LEAVE(ctgViewSweepTryCommit(pCtg));
}

int32_t catalogViewSweepOnHbError(SCatalog* pCtg) {
  CTG_API_ENTER();

  CTG_API_LEAVE(ctgViewSweepOnHbError(pCtg));
}


int32_t catalogGetExpiredDBs(SCatalog* pCtg, SDbCacheInfo** dbs, uint32_t* num) {
  CTG_API_ENTER();

  if (NULL == pCtg || NULL == dbs || NULL == num) {
    CTG_API_LEAVE(TSDB_CODE_CTG_INVALID_INPUT);
  }

  CTG_API_LEAVE(ctgMetaRentGet(&pCtg->dbRent, (void**)dbs, num, sizeof(SDbCacheInfo)));
}

int32_t catalogGetExpiredUsers(SCatalog* pCtg, SUserAuthVersion** users, uint32_t* num) {
  CTG_API_ENTER();

  if (NULL == pCtg || NULL == users || NULL == num) {
    CTG_API_LEAVE(TSDB_CODE_CTG_INVALID_INPUT);
  }

  *num = taosHashGetSize(pCtg->userCache);
  if (*num <= 0) {
    CTG_API_LEAVE(TSDB_CODE_SUCCESS);
  }

  *users = taosMemoryCalloc(*num, sizeof(SUserAuthVersion));
  if (NULL == *users) {
    ctgError("calloc %d userAuthVersion failed", *num);
    CTG_API_LEAVE(terrno);
  }

  uint32_t      i = 0;
  SCtgUserAuth* pAuth = taosHashIterate(pCtg->userCache, NULL);
  while (pAuth != NULL) {
    size_t len = 0;
    void*  key = taosHashGetKey(pAuth, &len);
    TAOS_STRNCPY((*users)[i].user, key, len);
    (*users)[i].user[len] = 0;
    (*users)[i].version = pAuth->userAuth.version;
    ++i;
    if (i >= *num) {
      taosHashCancelIterate(pCtg->userCache, pAuth);
      break;
    }

    pAuth = taosHashIterate(pCtg->userCache, pAuth);
  }

  CTG_API_LEAVE(TSDB_CODE_SUCCESS);
}

int32_t catalogGetExpiredTsmas(SCatalog* pCtg, STSMAVersion** tsmas, uint32_t* num) {
  CTG_API_ENTER();

  if (!pCtg || !tsmas || !num) {
    CTG_API_LEAVE(TSDB_CODE_CTG_INVALID_INPUT);
  }

  CTG_API_LEAVE(ctgMetaRentGet(&pCtg->tsmaRent, (void**)tsmas, num, sizeof(STSMAVersion)));
}

int32_t catalogGetDBCfg(SCatalog* pCtg, SRequestConnInfo* pConn, const char* dbFName, SDbCfgInfo* pDbCfg) {
  CTG_API_ENTER();

  if (NULL == pCtg || NULL == pConn || NULL == dbFName || NULL == pDbCfg) {
    CTG_API_LEAVE(TSDB_CODE_CTG_INVALID_INPUT);
  }

  CTG_API_LEAVE(ctgGetDBCfg(pCtg, pConn, dbFName, pDbCfg));
}

int32_t catalogGetVstLeaves(SCatalog* pCtg, SRequestConnInfo* pConn, const char* dbFName, int64_t suid,
                            SVstLeavesRsp* pRsp) {
  CTG_API_ENTER();

  if (NULL == pCtg || NULL == pConn || NULL == dbFName || NULL == pRsp) {
    CTG_API_LEAVE(TSDB_CODE_CTG_INVALID_INPUT);
  }

  SVstLeavesReq req = {0};
  tstrncpy(req.dbFName, dbFName, sizeof(req.dbFName));
  req.suid = suid;

  int32_t reqLen = tSerializeSVstLeavesReq(NULL, 0, &req);
  if (reqLen < 0) {
    CTG_API_LEAVE(reqLen);
  }
  char   *msg = rpcMallocCont(reqLen);
  if (NULL == msg) {
    CTG_API_LEAVE(terrno);
  }
  if (tSerializeSVstLeavesReq(msg, reqLen, &req) < 0) {
    rpcFreeCont(msg);
    CTG_API_LEAVE(TSDB_CODE_INVALID_MSG);
  }

  SRpcMsg rpcMsg = {.msgType = TDMT_MND_GET_VST_LEAVES, .pCont = msg, .contLen = reqLen};
  SRpcMsg rpcRsp = {0};

  int32_t code = rpcSendRecv(pConn->pTrans, &pConn->mgmtEps, &rpcMsg, &rpcRsp);
  if (TSDB_CODE_SUCCESS == code) {
    code = rpcRsp.code;
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tDeserializeSVstLeavesRsp(rpcRsp.pCont, rpcRsp.contLen, pRsp);
  }
  rpcFreeCont(rpcRsp.pCont);

  CTG_API_LEAVE(code);
}

int32_t catalogChkColRefByPriv(SCatalog* pCtg, SRequestConnInfo* pConn, const char* tbFName, col_id_t colId,
                               const char* colName) {
  CTG_API_ENTER();

  if (NULL == pCtg || NULL == pConn || NULL == tbFName || NULL == colName) {
    CTG_API_LEAVE(TSDB_CODE_CTG_INVALID_INPUT);
  }

  SMndCheckColRefReq req = {0};
  tstrncpy(req.tbFName, tbFName, sizeof(req.tbFName));
  req.colId = colId;
  tstrncpy(req.colName, colName, sizeof(req.colName));

  int32_t reqLen = tSerializeSMndCheckColRefReq(NULL, 0, &req);
  if (reqLen < 0) {
    CTG_API_LEAVE(reqLen);
  }
  char* msg = rpcMallocCont(reqLen);
  if (NULL == msg) {
    CTG_API_LEAVE(terrno);
  }
  if (tSerializeSMndCheckColRefReq(msg, reqLen, &req) < 0) {
    rpcFreeCont(msg);
    CTG_API_LEAVE(TSDB_CODE_INVALID_MSG);
  }

  SRpcMsg rpcMsg = {.msgType = TDMT_MND_CHECK_COL_REF_BY_PRIV, .pCont = msg, .contLen = reqLen};
  SRpcMsg rpcRsp = {0};

  int32_t code = rpcSendRecv(pConn->pTrans, &pConn->mgmtEps, &rpcMsg, &rpcRsp);
  if (TSDB_CODE_SUCCESS == code) {
    code = rpcRsp.code;
  }
  if (TSDB_CODE_SUCCESS == code) {
    SMndCheckColRefRsp rsp = {0};
    code = tDeserializeSMndCheckColRefRsp(rpcRsp.pCont, rpcRsp.contLen, &rsp);
    if (TSDB_CODE_SUCCESS == code) {
      code = rsp.code;
    }
  }
  rpcFreeCont(rpcRsp.pCont);

  CTG_API_LEAVE(code);
}

int32_t catalogGetIndexMeta(SCatalog* pCtg, SRequestConnInfo* pConn, const char* indexName, SIndexInfo* pInfo) {
  CTG_API_ENTER();

  if (NULL == pCtg || NULL == pConn || NULL == indexName || NULL == pInfo) {
    CTG_API_LEAVE(TSDB_CODE_CTG_INVALID_INPUT);
  }

  CTG_API_LEAVE(ctgGetIndexInfoFromMnode(pCtg, pConn, indexName, pInfo, NULL));
}

int32_t catalogGetTableIndex(SCatalog* pCtg, SRequestConnInfo* pConn, const SName* pTableName, SArray** pRes) {
  CTG_API_ENTER();

  if (NULL == pCtg || NULL == pConn || NULL == pTableName || NULL == pRes) {
    CTG_API_LEAVE(TSDB_CODE_CTG_INVALID_INPUT);
  }

  int32_t code = 0;
  CTG_ERR_JRET(ctgGetTbIndex(pCtg, pConn, (SName*)pTableName, pRes));

_return:

  CTG_API_LEAVE(code);
}

#if 0
int32_t catalogGetTableTag(SCatalog* pCtg, SRequestConnInfo* pConn, const SName* pTableName, SArray** pRes) {
  CTG_API_ENTER();

  if (NULL == pCtg || NULL == pConn || NULL == pTableName || NULL == pRes) {
    CTG_API_LEAVE(TSDB_CODE_CTG_INVALID_INPUT);
  }

  int32_t code = 0;
  CTG_ERR_JRET(ctgGetTbTag(pCtg, pConn, (SName*)pTableName, pRes));

_return:

  CTG_API_LEAVE(code);
}
#endif

int32_t catalogRefreshGetTableCfg(SCatalog* pCtg, SRequestConnInfo* pConn, const SName* pTableName, STableCfg** pCfg) {
  CTG_API_ENTER();

  if (NULL == pCtg || NULL == pConn || NULL == pTableName || NULL == pCfg) {
    CTG_API_LEAVE(TSDB_CODE_CTG_INVALID_INPUT);
  }

  int32_t code = 0;
  CTG_ERR_JRET(ctgRemoveTbMeta(pCtg, (SName*)pTableName, false));

  CTG_ERR_JRET(ctgGetTbCfg(pCtg, pConn, (SName*)pTableName, pCfg));

_return:

  CTG_API_LEAVE(code);
}

int32_t catalogGetUdfInfo(SCatalog* pCtg, SRequestConnInfo* pConn, const char* funcName, SFuncInfo* pInfo) {
  CTG_API_ENTER();

  if (NULL == pCtg || NULL == pConn || NULL == funcName || NULL == pInfo) {
    CTG_API_LEAVE(TSDB_CODE_CTG_INVALID_INPUT);
  }

  CTG_CACHE_NHIT_INC(CTG_CI_UDF, 1);

  int32_t code = 0;
  CTG_ERR_JRET(ctgGetUdfInfoFromMnode(pCtg, pConn, funcName, pInfo, NULL));

_return:

  CTG_API_LEAVE(code);
}

int32_t catalogChkAuth(SCatalog* pCtg, SRequestConnInfo* pConn, SUserAuthInfo *pAuth, SUserAuthRes* pRes) {
  CTG_API_ENTER();

  if (NULL == pCtg || NULL == pConn || NULL == pAuth || NULL == pRes) {
    CTG_API_LEAVE(TSDB_CODE_CTG_INVALID_INPUT);
  }

  int32_t code = 0;
  CTG_ERR_JRET(ctgChkAuth(pCtg, pConn, pAuth, pRes, NULL));

_return:

  CTG_API_LEAVE(code);
}

int32_t catalogChkAuthFromCache(SCatalog* pCtg, SUserAuthInfo *pAuth, SUserAuthRes* pRes, SUserAuthRsp *pRsp) {
  CTG_API_ENTER();

  if (NULL == pCtg || NULL == pAuth || NULL == pRes) {
    CTG_API_LEAVE(TSDB_CODE_CTG_INVALID_INPUT);
  }

  int32_t code = 0;
  CTG_ERR_JRET(ctgChkAuth(pCtg, NULL, pAuth, pRes, pRsp));

_return:

  CTG_API_LEAVE(code);
}

static int32_t ctgGetUserAuth(SCatalog* pCtg, SRequestConnInfo* pConn, const char* user, SGetUserAuthRsp* pRsp) {
  bool    inCache = false;
  int32_t code = 0;

  CTG_ERR_RET(ctgGetUserAuthFromCache(pCtg, user, &inCache, pRsp));

  if (inCache) {
    return code;
  }

  CTG_ERR_RET(ctgGetUserDbAuthFromMnode(pCtg, pConn, user, pRsp, NULL));

  (void)ctgUpdateUserEnqueue(pCtg, pRsp, false);  // cache update not fatal error

  CTG_RET(code);
}

/**
 * @brief shallow copy, only applicable to use non-pointer fields, while pointer fields may become invalid after return,
 * caller should make deep copy if needed later.
 */
int32_t catalogGetUserAuth(SCatalog* pCtg, SRequestConnInfo* pConn, const char* user, SGetUserAuthRsp* pRes) {
  CTG_API_ENTER();

  if (NULL == pCtg || NULL == pConn || NULL == user || NULL == pRes) {
    CTG_API_LEAVE(TSDB_CODE_CTG_INVALID_INPUT);
  }

  int32_t code = 0;
  CTG_ERR_JRET(ctgGetUserAuth(pCtg, pConn, user, pRes));

_return:

  CTG_API_LEAVE(code);
}

int32_t catalogRefreshUserAuth(SCatalog* pCtg, SRequestConnInfo* pConn, const char* user) {
  CTG_API_ENTER();

  if (NULL == pCtg || NULL == pConn || NULL == user) {
    CTG_API_LEAVE(TSDB_CODE_CTG_INVALID_INPUT);
  }

  int32_t         code = 0;
  SGetUserAuthRsp authInfo = {0};
  CTG_ERR_JRET(ctgGetUserDbAuthFromMnode(pCtg, pConn, user, &authInfo, NULL));

  (void)ctgUpdateUserEnqueue(pCtg, &authInfo, false);  // cache update not fatal error

_return:

  CTG_API_LEAVE(code);
}

int32_t catalogGetServerVersion(SCatalog* pCtg, SRequestConnInfo* pConn, char** pVersion) {
  CTG_API_ENTER();

  if (NULL == pCtg || NULL == pConn || NULL == pVersion) {
    CTG_API_LEAVE(TSDB_CODE_CTG_INVALID_INPUT);
  }

  CTG_CACHE_NHIT_INC(CTG_CI_SVR_VER, 1);

  int32_t code = 0;
  CTG_ERR_JRET(ctgGetSvrVerFromMnode(pCtg, pConn, pVersion, NULL));

_return:

  CTG_API_LEAVE(code);
}

int32_t catalogUpdateUserAuthInfo(SCatalog* pCtg, SGetUserAuthRsp* pAuth) {
  CTG_API_ENTER();

  if (NULL == pCtg || NULL == pAuth) {
    CTG_API_LEAVE(TSDB_CODE_CTG_INVALID_INPUT);
  }

  CTG_API_LEAVE(ctgUpdateUserEnqueue(pCtg, pAuth, false));
}

void catalogFreeMetaData(SMetaData * pData) {
  ctgDestroySMetaData(pData);
}

int32_t catalogRemoveViewMeta(SCatalog* pCtg, const char* dbFName, uint64_t dbId, const char* viewName, uint64_t viewId) {
  CTG_API_ENTER();

  CTG_API_LEAVE(ctgRemoveViewMeta(pCtg, dbFName, dbId, viewName, viewId));
}


int32_t catalogUpdateDynViewVer(SCatalog* pCtg, SDynViewVersion* pVer) {
  CTG_API_ENTER();

  if (NULL == pCtg || NULL == pVer) {
    CTG_API_LEAVE(TSDB_CODE_CTG_INVALID_INPUT);
  }

  atomic_store_64(&pCtg->dynViewVer.svrBootTs, pVer->svrBootTs);
  atomic_store_64(&pCtg->dynViewVer.dynViewVer, pVer->dynViewVer);

  ctgDebug("clusterId:0x%" PRIx64 ", svrBootTs updated to %" PRId64, pCtg->clusterId, pVer->svrBootTs);
  ctgDebug("clusterId:0x%" PRIx64 ", dynViewVer updated to %" PRId64, pCtg->clusterId, pVer->dynViewVer);

  CTG_API_LEAVE(TSDB_CODE_SUCCESS);
}

int32_t catalogUpdateViewMeta(SCatalog* pCtg, SViewMetaRsp* pMsg) {
  CTG_API_ENTER();

  if (NULL == pCtg || NULL == pMsg) {
    tFreeSViewMetaRsp(pMsg);
    CTG_API_LEAVE(TSDB_CODE_CTG_INVALID_INPUT);
  }

  int32_t code = 0;
  CTG_ERR_JRET(ctgUpdateViewMetaToCache(pCtg, pMsg, true));

_return:

  CTG_API_LEAVE(code);
}

#if 0
int32_t catalogAsyncUpdateViewMeta(SCatalog* pCtg, SViewMetaRsp* pMsg) {
  CTG_API_ENTER();

  if (NULL == pCtg || NULL == pMsg) {
    CTG_API_LEAVE(TSDB_CODE_CTG_INVALID_INPUT);
  }

  int32_t code = 0;
  CTG_ERR_JRET(ctgUpdateViewMetaToCache(pCtg, pMsg, false));

_return:

  CTG_API_LEAVE(code);
}
#endif

int32_t catalogGetViewMeta(SCatalog* pCtg, SRequestConnInfo* pConn, const SName* pViewName, STableMeta** pTableMeta) {
  CTG_API_ENTER();

  CTG_API_LEAVE(TSDB_CODE_OPS_NOT_SUPPORT);
}

int32_t catalogAsyncUpdateTSMA(SCatalog* pCtg, STableTSMAInfo** ppTsma, int32_t tsmaVersion) {
  CTG_API_ENTER();
  if (!pCtg || !ppTsma) {
    CTG_API_LEAVE(TSDB_CODE_CTG_INVALID_INPUT);
  }
  
  int32_t code = 0;
  CTG_ERR_JRET(ctgUpdateTbTSMAEnqueue(pCtg, ppTsma, tsmaVersion, false));

_return:

  CTG_API_LEAVE(code);
}

int32_t catalogUpdateTSMA(SCatalog* pCtg, STableTSMAInfo** pTsma) {
  CTG_API_ENTER();
  if (!pCtg || !pTsma) {
    CTG_API_LEAVE(TSDB_CODE_CTG_INVALID_INPUT);
  }
  
  int32_t code = 0;
  CTG_ERR_JRET(ctgUpdateTbTSMAEnqueue(pCtg, pTsma, 0, true));

_return:

  CTG_API_LEAVE(code);
}

int32_t catalogRemoveTSMA(SCatalog* pCtg, const STableTSMAInfo* pTsma) {
  CTG_API_ENTER();
  int32_t code = 0;

  if (!pCtg || !pTsma) {
    CTG_API_LEAVE(TSDB_CODE_CTG_INVALID_INPUT);
  }

  if (!pCtg->dbCache) {
    goto _return;
  }
  
  CTG_ERR_JRET(ctgDropTbTSMAEnqueue(pCtg, pTsma, true));
  
_return:

  CTG_API_LEAVE(code);
}

int32_t catalogGetTableTsmas(SCatalog* pCtg, SRequestConnInfo* pConn, const SName* pTableName, SArray** pRes) {
  CTG_API_ENTER();

  if (NULL == pCtg || NULL == pConn || NULL == pTableName || NULL == pRes) {
    CTG_API_LEAVE(TSDB_CODE_CTG_INVALID_INPUT);
  }

  int32_t code = 0;
  CTG_ERR_JRET(ctgGetTbTsmas(pCtg, pConn, (SName*)pTableName, pRes));

_return:

  CTG_API_LEAVE(code);
}


int32_t catalogGetTsma(SCatalog* pCtg, SRequestConnInfo* pConn, const SName* pTsmaName, STableTSMAInfo** pTsma) {
  CTG_API_ENTER();

  if (!pCtg || !pConn || !pTsmaName) {
    CTG_API_LEAVE(TSDB_CODE_CTG_INVALID_INPUT);
  }

  int32_t code = 0;
  CTG_ERR_JRET(ctgGetTsma(pCtg, pConn, pTsmaName, pTsma));

_return:

  CTG_API_LEAVE(code);
}

int32_t catalogGetRsma(SCatalog* pCtg, SRequestConnInfo* pConn, const char* name, SRsmaInfoRsp** pRes) {
  CTG_API_ENTER();

  if (!pCtg || !pConn || !name) {
    CTG_API_LEAVE(TSDB_CODE_CTG_INVALID_INPUT);
  }

  SRsmaInfoRsp rsp = {0};

  int32_t code = ctgGetRsmaMetaFromMnode(pCtg, pConn, name, &rsp, NULL);

  if (code != 0) goto _return;

  SRsmaInfoRsp* result = taosMemoryMalloc(sizeof(SRsmaInfoRsp));
  if (!result) {
    code = terrno;
    goto _return;
  }
  *result = rsp;
  *pRes = result;

_return:
  if (code != 0) {
    tFreeRsmaInfoRsp(&rsp, true);
  }

  CTG_API_LEAVE(code);
}

int32_t catalogGetStreamCreateSQL(SCatalog* pCtg, SRequestConnInfo* pConn, const char* streamFName, char** ppSQL) {
  CTG_API_ENTER();

  if (!pCtg || !pConn || !streamFName || !ppSQL) {
    CTG_API_LEAVE(TSDB_CODE_CTG_INVALID_INPUT);
  }

  SGetStreamCreateSqlRsp rsp = {0};
  int32_t                code = ctgGetStreamCreateSqlFromMnode(pCtg, pConn, streamFName, &rsp);
  if (code != 0) {
    tFreeGetStreamCreateSqlRsp(&rsp);
    CTG_API_LEAVE(code);
  }

  *ppSQL = rsp.sql;
  rsp.sql = NULL;  // ownership transferred to caller

  tFreeGetStreamCreateSqlRsp(&rsp);
  CTG_API_LEAVE(TSDB_CODE_SUCCESS);
}

int32_t catalogGetStreamTriggerTable(SCatalog* pCtg, SRequestConnInfo* pConn, const char* streamFName,
                                     SName* pTriggerTable) {
  CTG_API_ENTER();

  if (!pCtg || !pConn || !streamFName || !pTriggerTable) {
    CTG_API_LEAVE(TSDB_CODE_CTG_INVALID_INPUT);
  }

  SGetStreamCreateSqlRsp rsp = {0};
  int32_t                code = ctgGetStreamCreateSqlFromMnode(pCtg, pConn, streamFName, &rsp);
  if (code != TSDB_CODE_SUCCESS) {
    tFreeGetStreamCreateSqlRsp(&rsp);
    CTG_API_LEAVE(code);
  }

  if (rsp.triggerDB && rsp.triggerDB[0] != '\0' && rsp.triggerTblName && rsp.triggerTblName[0] != '\0') {
    code = tNameFromString(pTriggerTable, rsp.triggerDB, T_NAME_ACCT | T_NAME_DB);
    if (code == TSDB_CODE_SUCCESS) {
      pTriggerTable->type = TSDB_TABLE_NAME_T;
      tstrncpy(pTriggerTable->tname, rsp.triggerTblName, TSDB_TABLE_NAME_LEN);
    } else if (code == TSDB_CODE_INVALID_PARA) {
      /* triggerDB has no valid local DB component (e.g. ext-source stream stores
       * "acctId." with an empty dbName).  There is no local table to check
       * privileges against, so treat this as "no trigger table" and succeed. */
      uInfo("catalogGetStreamTriggerTable: triggerDB='%s' has no local db part, skip (ext-source stream)",
            rsp.triggerDB);
      memset(pTriggerTable, 0, sizeof(*pTriggerTable));
      code = TSDB_CODE_SUCCESS;
    }
  }

  tFreeGetStreamCreateSqlRsp(&rsp);
  CTG_API_LEAVE(code);
}

int32_t catalogAsyncUpdateDbTsmaVersion(SCatalog* pCtg, int32_t tsmaVersion, const char* dbFName, int64_t dbId) {
  CTG_API_ENTER();
  if (!pCtg || !dbFName) {
    CTG_API_LEAVE(TSDB_CODE_CTG_INVALID_INPUT);
  }
  int32_t code = 0;
  CTG_ERR_JRET(ctgUpdateDbTsmaVersionEnqueue(pCtg, tsmaVersion, dbFName, dbId, false));

_return:
  CTG_API_LEAVE(code);
}

int32_t catalogClearCache(void) {
  CTG_API_ENTER_NOLOCK();

  qInfo("start to clear catalog cache");

  if (NULL == atomic_load_ptr(&gCtgMgmt.pCluster)) {
    CTG_API_LEAVE_NOLOCK(TSDB_CODE_SUCCESS);
  }

  int32_t code = ctgClearCacheEnqueue(NULL, false, true);

  qInfo("clear catalog cache end, code:%s", tstrerror(code));

  CTG_API_LEAVE_NOLOCK(code);
}

// -----------------------------------------------------------------------------
// Federated query: ext-source catalog public APIs
// -----------------------------------------------------------------------------

static void ctgNormalizeExtFuncName(const char* pIn, char* pOut, int32_t outLen) {
  if (NULL == pOut || outLen <= 0) {
    return;
  }

  pOut[0] = '\0';
  if (NULL == pIn) {
    return;
  }

  int32_t i = 0;
  for (; i < outLen - 1 && pIn[i] != '\0'; ++i) {
    pOut[i] = (char)tolower((unsigned char)pIn[i]);
  }
  pOut[i] = '\0';
}

static int32_t ctgCloneExtCapabilityFromCache(SCatalog* pCtg, const char* sourceName,
                                              SExtSourceCapability* pCap, int64_t* pCapFetchedAt,
                                              bool* pFound) {
  if (NULL == pCtg || NULL == sourceName || NULL == pCap) {
    return TSDB_CODE_CTG_INVALID_INPUT;
  }

  if (NULL != pFound) {
    *pFound = false;
  }
  if (NULL != pCapFetchedAt) {
    *pCapFetchedAt = 0;
  }

  SHashObj*             pHash = NULL;
  void*                 pHandle = NULL;
  SExtSourceCacheEntry* pEntry = NULL;
  int32_t               code = ctgAcquireExtSource(pCtg, sourceName, &pHash, &pHandle, &pEntry);
  if (TSDB_CODE_SUCCESS != code) {
    return code;
  }
  if (NULL == pEntry) {
    return TSDB_CODE_SUCCESS;
  }

  CTG_LOCK(CTG_READ, &pEntry->entryLock);
  code = extCapClone(&pEntry->capability, pCap);
  if (TSDB_CODE_SUCCESS == code && NULL != pCapFetchedAt) {
    *pCapFetchedAt = pEntry->capFetchedAt;
  }
  CTG_UNLOCK(CTG_READ, &pEntry->entryLock);
  ctgReleaseExtSource(pCtg, pHash, pHandle);

  if (TSDB_CODE_SUCCESS == code && NULL != pFound) {
    *pFound = true;
  }

  return code;
}

static void ctgClearExtCapabilityDemotions(SExtSourceCapability* pCap) {
  if (NULL == pCap) {
    return;
  }

  if (NULL != pCap->disabledFuncs) {
    taosHashClear(pCap->disabledFuncs);
  }
  if (NULL != pCap->disabledOps) {
    taosHashClear(pCap->disabledOps);
  }
  if (NULL != pCap->disabledTypes) {
    taosHashClear(pCap->disabledTypes);
  }
  if (NULL != pCap->disabledClauses) {
    taosHashClear(pCap->disabledClauses);
  }
}

static int32_t ctgClearExtCapabilityDemoteEntry(SExtSourceCapability* pCap, const SExtCapDemoteSpec* pSpec) {
  if (NULL == pCap || NULL == pSpec || EXT_DEMOTE_KIND_NONE == pSpec->kind) {
    return TSDB_CODE_CTG_INVALID_INPUT;
  }

  SHashObj*     pHash = NULL;
  const void*   pKey = NULL;
  int32_t       keyLen = 0;
  char          funcName[TSDB_FUNC_NAME_LEN] = {0};

  switch (pSpec->kind) {
    case EXT_DEMOTE_KIND_FUNC:
      if ('\0' == pSpec->detail.funcName[0]) {
        return TSDB_CODE_CTG_INVALID_INPUT;
      }
      pHash = pCap->disabledFuncs;
      ctgNormalizeExtFuncName(pSpec->detail.funcName, funcName, sizeof(funcName));
      if ('\0' == funcName[0]) {
        return TSDB_CODE_CTG_INVALID_INPUT;
      }
      pKey = funcName;
      keyLen = (int32_t)strlen(funcName) + 1;
      break;
    case EXT_DEMOTE_KIND_OP:
      pHash = pCap->disabledOps;
      pKey = &pSpec->detail.opType;
      keyLen = (int32_t)sizeof(EOperatorType);
      break;
    case EXT_DEMOTE_KIND_CLAUSE:
      pHash = pCap->disabledClauses;
      pKey = &pSpec->detail.clauseKind;
      keyLen = (int32_t)sizeof(EExtClauseKind);
      break;
    case EXT_DEMOTE_KIND_TYPE:
      pHash = pCap->disabledTypes;
      pKey = &pSpec->detail.tsdbTypeCode;
      keyLen = (int32_t)sizeof(int8_t);
      break;
    default:
      return TSDB_CODE_CTG_INVALID_INPUT;
  }

  if (NULL == pHash || NULL == pKey || keyLen <= 0) {
    return TSDB_CODE_SUCCESS;
  }

  if (NULL == taosHashGet(pHash, pKey, keyLen)) {
    return TSDB_CODE_SUCCESS;
  }

  if (0 != taosHashRemove(pHash, pKey, keyLen)) {
    return terrno;
  }

  return TSDB_CODE_SUCCESS;
}
int32_t catalogIsExtSource(SCatalog* pCtg, const char* sourceName, bool* pIsExtSource) {
  CTG_API_ENTER();
  if (NULL == pCtg || NULL == sourceName || NULL == pIsExtSource) {
    CTG_API_LEAVE(TSDB_CODE_CTG_INVALID_INPUT);
  }
  *pIsExtSource = false;
  if (!tsFederatedQueryEnable) {
    CTG_API_LEAVE(TSDB_CODE_SUCCESS);
  }
  SHashObj*              pHash = NULL;
  void*                  pHandle = NULL;
  SExtSourceCacheEntry*  pEntry = NULL;
  int32_t code = ctgAcquireExtSource(pCtg, sourceName, &pHash, &pHandle, &pEntry);
  if (TSDB_CODE_SUCCESS == code && NULL != pEntry) {
    *pIsExtSource = true;
    ctgReleaseExtSource(pCtg, pHash, pHandle);
  }
  CTG_API_LEAVE(code);
}

// The caller holds the catalog read lock. A pending cache clear blocks a second read acquisition.
static int32_t ctgGetCachedExtSourceInfo(SCatalog* pCtg, const char* sourceName, SExtSourceInfo** ppInfo) {
  int32_t code = 0;
  if (NULL == pCtg || NULL == sourceName || NULL == ppInfo) {
    CTG_RET(TSDB_CODE_CTG_INVALID_INPUT);
  }
  *ppInfo = NULL;
  if (!tsFederatedQueryEnable) {
    CTG_RET(TSDB_CODE_EXT_SOURCE_NOT_FOUND);
  }

  SHashObj*             pHash   = NULL;
  void*                 pHandle = NULL;
  SExtSourceCacheEntry* pEntry  = NULL;
  CTG_ERR_JRET(ctgAcquireExtSource(pCtg, sourceName, &pHash, &pHandle, &pEntry));
  if (NULL == pEntry) {
    CTG_RET(TSDB_CODE_EXT_SOURCE_NOT_FOUND);
  }

  SExtSourceInfo* pInfo = (SExtSourceInfo*)taosMemoryCalloc(1, sizeof(SExtSourceInfo));
  if (NULL == pInfo) {
    ctgReleaseExtSource(pCtg, pHash, pHandle);
    CTG_RET(terrno);
  }

  CTG_LOCK(CTG_READ, &pEntry->entryLock);
  tstrncpy(pInfo->source_name, pEntry->source.source_name, TSDB_EXT_SOURCE_NAME_LEN);
  pInfo->type = pEntry->source.type;
  tstrncpy(pInfo->host, pEntry->source.host, sizeof(pInfo->host));
  pInfo->port = pEntry->source.port;
  tstrncpy(pInfo->user, pEntry->source.user, TSDB_EXT_SOURCE_USER_LEN);
  tstrncpy(pInfo->password, pEntry->source.password, TSDB_EXT_SOURCE_PASSWORD_LEN);
  tstrncpy(pInfo->database, pEntry->source.database, TSDB_EXT_SOURCE_DATABASE_LEN);
  tstrncpy(pInfo->schema_name, pEntry->source.schema_name, TSDB_EXT_SOURCE_SCHEMA_LEN);
  tstrncpy(pInfo->options, pEntry->source.options, sizeof(pInfo->options));
  pInfo->meta_version = pEntry->source.meta_version;
  pInfo->create_time  = pEntry->source.create_time;
  pInfo->sourceInstanceId = pEntry->source.sourceInstanceId;
  code = extCapClone(&pEntry->capability, &pInfo->capability);
  CTG_UNLOCK(CTG_READ, &pEntry->entryLock);

  ctgReleaseExtSource(pCtg, pHash, pHandle);
  if (TSDB_CODE_SUCCESS != code) {
    taosMemoryFree(pInfo);
    CTG_RET(code);
  }
  *ppInfo = pInfo;

_return:
  CTG_RET(code);
}

int32_t catalogGetExtSourceInfo(SCatalog* pCtg, const char* sourceName, SExtSourceInfo** ppInfo) {
  CTG_API_ENTER();
  CTG_API_LEAVE(ctgGetCachedExtSourceInfo(pCtg, sourceName, ppInfo));
}

static int32_t catalogSyncGetExtSourceInfoImpl(SCatalog* pCtg, SRequestConnInfo* pConn, const char* sourceName,
                                              SExtSourceInfo** ppInfo, bool cqSourceBinding) {
  CTG_API_ENTER();
  int32_t code = 0;
  if (NULL == pCtg || NULL == pConn || NULL == sourceName || NULL == ppInfo) {
    CTG_API_LEAVE(TSDB_CODE_CTG_INVALID_INPUT);
  }
  *ppInfo = NULL;
  if (!tsFederatedQueryEnable) {
    CTG_API_LEAVE(TSDB_CODE_EXT_SOURCE_NOT_FOUND);
  }

  // Try local cache first.
  code = cqSourceBinding ? TSDB_CODE_SUCCESS : ctgGetCachedExtSourceInfo(pCtg, sourceName, ppInfo);
  if (TSDB_CODE_SUCCESS == code && NULL != *ppInfo) {
    CTG_API_LEAVE(TSDB_CODE_SUCCESS);
  }

  // Cache miss  -  sync fetch from mnode.
  SGetExtSourceRsp rsp = {0};
  code = ctgGetExtSourceFromMnode(pCtg, pConn, sourceName, &rsp, NULL, cqSourceBinding);
  if (TSDB_CODE_SUCCESS != code) {
    if (TSDB_CODE_EXT_SOURCE_NOT_FOUND == code) {
      ctgDebug("catalogSyncGetExtSourceInfo: source '%s' not found", sourceName);
    } else {
      ctgError("catalogSyncGetExtSourceInfo: sync fetch from mnode failed for source '%s', error:%s",
               sourceName, tstrerror(code));
    }
    CTG_API_LEAVE(code);
  }

  // Populate cache for subsequent lookups.
  (void)ctgUpdateExtSourceEnqueue(pCtg, sourceName, &rsp, false);

  // Build result.
  SExtSourceInfo* pInfo = (SExtSourceInfo*)taosMemoryCalloc(1, sizeof(SExtSourceInfo));
  if (NULL == pInfo) {
    CTG_API_LEAVE(terrno);
  }
  tstrncpy(pInfo->source_name, rsp.source_name, TSDB_EXT_SOURCE_NAME_LEN);
  pInfo->type = rsp.type;
  tstrncpy(pInfo->host, rsp.host, sizeof(pInfo->host));
  pInfo->port = rsp.port;
  tstrncpy(pInfo->user, rsp.user, TSDB_EXT_SOURCE_USER_LEN);
  tstrncpy(pInfo->password, rsp.password, TSDB_EXT_SOURCE_PASSWORD_LEN);
  tstrncpy(pInfo->database, rsp.database, TSDB_EXT_SOURCE_DATABASE_LEN);
  tstrncpy(pInfo->schema_name, rsp.schema_name, TSDB_EXT_SOURCE_SCHEMA_LEN);
  tstrncpy(pInfo->options, rsp.options, sizeof(pInfo->options));
  pInfo->meta_version = rsp.meta_version;
  pInfo->create_time  = rsp.create_time;
  pInfo->sourceInstanceId = rsp.sourceInstanceId;
  code = extLoadSourceDialectDefaults(pInfo->type, pInfo->options, &pInfo->capability);
  if (TSDB_CODE_SUCCESS != code) {
    extCapDestroy(&pInfo->capability);
    taosMemoryFree(pInfo);
    CTG_API_LEAVE(code);
  }

  *ppInfo = pInfo;
  CTG_API_LEAVE(TSDB_CODE_SUCCESS);
}

int32_t catalogSyncGetExtSourceInfo(SCatalog* pCtg, SRequestConnInfo* pConn, const char* sourceName,
                                    SExtSourceInfo** ppInfo) {
  return catalogSyncGetExtSourceInfoImpl(pCtg, pConn, sourceName, ppInfo, false);
}

int32_t catalogSyncGetCqSourceBinding(SCatalog* pCtg, SRequestConnInfo* pConn, const char* sourceName,
                                      SExtSourceInfo** ppInfo) {
  return catalogSyncGetExtSourceInfoImpl(pCtg, pConn, sourceName, ppInfo, true);
}
int32_t catalogRemoveExtSource(SCatalog* pCtg, const char* sourceName) {
  CTG_API_ENTER();
  if (NULL == pCtg || NULL == sourceName) {
    CTG_API_LEAVE(TSDB_CODE_CTG_INVALID_INPUT);
  }
  // Bump the local invalidation generation before dropping the entry.  A heartbeat
  // response that was requested before this point must not repopulate the cache
  // with a snapshot that may predate the caller's DDL.
  atomic_add_fetch_64(&pCtg->extSrcDdlGen, 1);
  CTG_API_LEAVE(ctgDropExtSourceEnqueue(pCtg, sourceName, true));
}

int32_t catalogGetExtTableMetaFromCache(SCatalog* pCtg, const char* sourceName, const char* dbName,
                                        const char* tableName, SExtTableMeta** ppMeta) {
  CTG_API_ENTER();
  int32_t code = 0;
  if (NULL == pCtg || NULL == sourceName || NULL == tableName || NULL == ppMeta) {
    CTG_API_LEAVE(TSDB_CODE_CTG_INVALID_INPUT);
  }
  *ppMeta = NULL;
  if (!tsFederatedQueryEnable) {
    CTG_API_LEAVE(TSDB_CODE_SUCCESS);
  }

  SHashObj*             pSrcHash   = NULL;
  void*                 pSrcHandle = NULL;
  SExtSourceCacheEntry* pSrc       = NULL;
  CTG_ERR_JRET(ctgAcquireExtSource(pCtg, sourceName, &pSrcHash, &pSrcHandle, &pSrc));
  if (NULL == pSrc) {
    CTG_API_LEAVE(TSDB_CODE_SUCCESS);  // not found, leave *ppMeta as NULL
  }

  const char* dbKey = (dbName && dbName[0] != '\0') ? dbName : "";
  size_t dbKeyLen = strlen(dbKey);
  if (dbKeyLen == 0) dbKeyLen = 1;

  void* ppDbHandle = taosHashAcquire(pSrc->pDbHash, dbKey, dbKeyLen);
  if (ppDbHandle) {
    SExtDbCache* pDb = *(SExtDbCache**)ppDbHandle;
    void* ppTEHandle = taosHashAcquire(pDb->pTableHash, tableName, strlen(tableName));
    if (ppTEHandle) {
      SExtTableCacheEntry* pTE = *(SExtTableCacheEntry**)ppTEHandle;
      CTG_LOCK(CTG_READ, &pTE->metaLock);
      *ppMeta = extConnectorCloneTableSchema(pTE->pMeta);
      CTG_UNLOCK(CTG_READ, &pTE->metaLock);
      taosHashRelease(pDb->pTableHash, ppTEHandle);
    }
    taosHashRelease(pSrc->pDbHash, ppDbHandle);
  }

  ctgReleaseExtSource(pCtg, pSrcHash, pSrcHandle);

_return:
  CTG_API_LEAVE(code);
}
int32_t catalogUpdateExtSourceCapability(SCatalog* pCtg, const char* sourceName,
                                          const SExtSourceCapability* pCap, int64_t capFetchedAt) {
  CTG_API_ENTER();
  if (NULL == pCtg || NULL == sourceName || NULL == pCap) {
    CTG_API_LEAVE(TSDB_CODE_CTG_INVALID_INPUT);
  }
  CTG_API_LEAVE(ctgUpdateExtCapEnqueue(pCtg, sourceName, pCap, capFetchedAt, true));
}

int32_t catalogDemoteExtSourceCapability(SCatalog* pCtg, const char* sourceName,
                                         const SExtCapDemoteSpec* pSpec) {
  CTG_API_ENTER();
  if (NULL == pCtg || NULL == sourceName || NULL == pSpec || EXT_DEMOTE_KIND_NONE == pSpec->kind) {
    CTG_API_LEAVE(TSDB_CODE_CTG_INVALID_INPUT);
  }

  SExtSourceCapability cap = {0};
  bool                 found = false;
  int64_t              capFetchedAt = 0;
  int32_t              code = ctgCloneExtCapabilityFromCache(pCtg, sourceName, &cap, &capFetchedAt, &found);
  if (TSDB_CODE_SUCCESS != code) {
    goto _return;
  }
  if (!found) {
    goto _return;
  }

  code = extCapDemoteApply(&cap, pSpec);
  if (TSDB_CODE_SUCCESS != code) {
    goto _return;
  }

  code = ctgUpdateExtCapEnqueue(pCtg, sourceName, &cap, capFetchedAt, true);

_return:
  extCapDestroy(&cap);
  CTG_API_LEAVE(code);
}

int32_t catalogGetExtSourceCapability(SCatalog* pCtg, const char* sourceName,
                                      SExtSourceCapability* pCap, bool* pFound) {
  CTG_API_ENTER();
  if (NULL == pCtg || NULL == sourceName || NULL == pCap) {
    CTG_API_LEAVE(TSDB_CODE_CTG_INVALID_INPUT);
  }

  bool    found = false;
  int32_t code = ctgCloneExtCapabilityFromCache(pCtg, sourceName, pCap, NULL, &found);
  if (TSDB_CODE_SUCCESS != code) {
    extCapDestroy(pCap);
    CTG_API_LEAVE(code);
  }

  if (NULL != pFound) {
    *pFound = found;
  }
  CTG_API_LEAVE(TSDB_CODE_SUCCESS);
}

int32_t catalogClearExtSourceDemotions(SCatalog* pCtg, const char* sourceName) {
  CTG_API_ENTER();
  if (NULL == pCtg || NULL == sourceName) {
    CTG_API_LEAVE(TSDB_CODE_CTG_INVALID_INPUT);
  }

  SExtSourceCapability cap = {0};
  bool                 found = false;
  int64_t              capFetchedAt = 0;
  int32_t              code = ctgCloneExtCapabilityFromCache(pCtg, sourceName, &cap, &capFetchedAt, &found);
  if (TSDB_CODE_SUCCESS != code) {
    goto _return;
  }
  if (!found) {
    goto _return;
  }

  ctgClearExtCapabilityDemotions(&cap);
  code = ctgUpdateExtCapEnqueue(pCtg, sourceName, &cap, capFetchedAt, true);

_return:
  extCapDestroy(&cap);
  CTG_API_LEAVE(code);
}

int32_t catalogClearExtSourceDemoteEntry(SCatalog* pCtg, const char* sourceName,
                                         const SExtCapDemoteSpec* pSpec) {
  CTG_API_ENTER();
  if (NULL == pCtg || NULL == sourceName || NULL == pSpec || EXT_DEMOTE_KIND_NONE == pSpec->kind) {
    CTG_API_LEAVE(TSDB_CODE_CTG_INVALID_INPUT);
  }

  SExtSourceCapability cap = {0};
  bool                 found = false;
  int64_t              capFetchedAt = 0;
  int32_t              code = ctgCloneExtCapabilityFromCache(pCtg, sourceName, &cap, &capFetchedAt, &found);
  if (TSDB_CODE_SUCCESS != code) {
    goto _return;
  }
  if (!found) {
    goto _return;
  }

  code = ctgClearExtCapabilityDemoteEntry(&cap, pSpec);
  if (TSDB_CODE_SUCCESS != code) {
    goto _return;
  }
  code = ctgUpdateExtCapEnqueue(pCtg, sourceName, &cap, capFetchedAt, true);

_return:
  extCapDestroy(&cap);
  CTG_API_LEAVE(code);
}
int32_t catalogGetExtSrcGlobalVer(SCatalog* pCtg, int64_t* pGlobalVer) {
  CTG_API_ENTER();
  if (NULL == pCtg || NULL == pGlobalVer) {
    CTG_API_LEAVE(TSDB_CODE_CTG_INVALID_INPUT);
  }
  *pGlobalVer = atomic_load_64(&pCtg->extSrcGlobalVer);
  CTG_API_LEAVE(TSDB_CODE_SUCCESS);
}
int32_t catalogGetExtSrcDdlGen(SCatalog* pCtg, int64_t* pDdlGen) {
  CTG_API_ENTER();
  if (NULL == pCtg || NULL == pDdlGen) {
    CTG_API_LEAVE(TSDB_CODE_CTG_INVALID_INPUT);
  }
  *pDdlGen = atomic_load_64(&pCtg->extSrcDdlGen);
  CTG_API_LEAVE(TSDB_CODE_SUCCESS);
}

// Replace the entire ext-source cache with the list pushed from mnode and update
// the global version.  Sources not present in pSources are dropped; sources in
// pSources are upserted.  globalVer is stored after all enqueue ops so that a
// concurrent heartbeat cannot report the new version before the data is applied.
int32_t catalogUpdateAllExtSources(SCatalog* pCtg, int64_t globalVer, SArray* pSources) {
  CTG_API_ENTER();
  if (NULL == pCtg) {
    CTG_API_LEAVE(TSDB_CODE_CTG_INVALID_INPUT);
  }

  // ctgReplaceExtSourceCacheEnqueue builds the complete new pExtSourceHash on the
  // calling thread (inside the function, before enqueue) and enqueues a single
  // CTG_OP_REPLACE_EXT_SOURCE_CACHE op.  The write thread does only an O(1)
  // pointer swap under extHashLatch, then cleans up the old hash.
  int32_t code = ctgReplaceExtSourceCacheEnqueue(pCtg, globalVer, pSources);
  if (code != TSDB_CODE_SUCCESS) {
    qError("catalogUpdateAllExtSources: ctgReplaceExtSourceCacheEnqueue failed, error:%s", tstrerror(code));
  }
  CTG_API_LEAVE(code);
}

int32_t catalogDisableExtSourceCapabilities(SCatalog* pCtg, const char* sourceName) {
  CTG_API_ENTER();
  if (NULL == pCtg || NULL == sourceName) {
    CTG_API_LEAVE(TSDB_CODE_CTG_INVALID_INPUT);
  }

  SExtSourceCapability cap = {0};
  bool                 found = false;
  int64_t              capFetchedAt = 0;
  int32_t              code = ctgCloneExtCapabilityFromCache(pCtg, sourceName, &cap, &capFetchedAt, &found);
  if (TSDB_CODE_SUCCESS != code) {
    goto _return;
  }
  if (!found) {
    goto _return;
  }

  SExtCapDemoteSpec spec = {.kind = EXT_DEMOTE_KIND_CLAUSE, .reasonCode = EXT_DEMOTE_REASON_USER_FORCED};
  spec.detail.clauseKind = EXT_CLAUSE_FILTER;
  code = extCapDemoteApply(&cap, &spec);
  if (TSDB_CODE_SUCCESS != code) goto _return;
  spec.detail.clauseKind = EXT_CLAUSE_PROJECTION;
  code = extCapDemoteApply(&cap, &spec);
  if (TSDB_CODE_SUCCESS != code) goto _return;
  spec.detail.clauseKind = EXT_CLAUSE_AGG;
  code = extCapDemoteApply(&cap, &spec);
  if (TSDB_CODE_SUCCESS != code) goto _return;
  spec.detail.clauseKind = EXT_CLAUSE_ORDER;
  code = extCapDemoteApply(&cap, &spec);
  if (TSDB_CODE_SUCCESS != code) goto _return;
  spec.detail.clauseKind = EXT_CLAUSE_LIMIT;
  code = extCapDemoteApply(&cap, &spec);
  if (TSDB_CODE_SUCCESS != code) goto _return;
  spec.detail.clauseKind = EXT_CLAUSE_JOIN;
  code = extCapDemoteApply(&cap, &spec);
  if (TSDB_CODE_SUCCESS != code) goto _return;

  code = ctgUpdateExtCapEnqueue(pCtg, sourceName, &cap, capFetchedAt, true);

_return:
  extCapDestroy(&cap);
  CTG_API_LEAVE(code);
}

int32_t catalogRestoreExtSourceCapabilities(SCatalog* pCtg, const char* sourceName) {
  return catalogClearExtSourceDemotions(pCtg, sourceName);
}

void catalogDestroy(void) {
  qInfo("start to destroy catalog");

  taosWLockLatch(&catalogLifecycleLock);
  if (NULL == gCtgMgmt.pCluster || atomic_load_8((int8_t*)&gCtgMgmt.exit)) {
    taosWUnLockLatch(&catalogLifecycleLock);
    return;
  }

  atomic_store_8((int8_t*)&gCtgMgmt.exit, true);

  /*
   * Drain catalog readers that entered before exit was set.  In particular,
   * ctgResetCacheTimer() may already have passed its exit check and be about
   * to re-arm the timer; this barrier lets those old readers finish before we
   * stop and clean up the timer handle.
   */
  CTG_LOCK(CTG_WRITE, &gCtgMgmt.lock);
  CTG_UNLOCK(CTG_WRITE, &gCtgMgmt.lock);

  if (gCtgMgmt.cacheTimer) {
    tmr_h cacheTimer = gCtgMgmt.cacheTimer;
    gCtgMgmt.cacheTimer = NULL;
    if (!taosTmrStop(cacheTimer)) {
      qDebug("catalog cacheTimer %" PRIuPTR " already executing or stopped", (uintptr_t)cacheTimer);
    }

    qDebug("catalog cacheTimer %" PRIuPTR " stop requested", (uintptr_t)cacheTimer);
  }

  if (gCtgMgmt.timer) {
    taosTmrCleanUp(gCtgMgmt.timer);
    gCtgMgmt.timer = NULL;
  }

  /*
   * taosTmrStop()/taosTmrCleanUp() do not wait for callbacks that have already
   * been dispatched or are executing.  The timer controller is now torn down so
   * no new ctgProcessTimerEvent() can be scheduled; take the catalog write lock
   * once more to wait for any in-flight callback that already entered under the
   * read lock to leave the catalog cache critical section before we free the
   * cache objects below.  (The barrier must come AFTER taosTmrCleanUp  -  placing
   * it before would still let a dispatched callback re-enter and touch
   * pCluster after taosHashCleanup().)
   */
  CTG_LOCK(CTG_WRITE, &gCtgMgmt.lock);
  CTG_UNLOCK(CTG_WRITE, &gCtgMgmt.lock);

  if (!taosCheckCurrentInDll()) {
    // Seal the queue before waking the worker. Shutdown must succeed without allocating a cache operation.
    CTG_LOCK(CTG_WRITE, &gCtgMgmt.queue.qlock);
    atomic_store_8((int8_t*)&gCtgMgmt.queue.stopQueue, true);
    int32_t wakeCode = tsem_post(&gCtgMgmt.queue.reqSem);
    if (wakeCode) qError("failed to wake catalog worker at shutdown: %s", tstrerror(wakeCode));
    CTG_UNLOCK(CTG_WRITE, &gCtgMgmt.queue.qlock);
    (void)taosThreadJoin(gCtgMgmt.updateThread, NULL);
    int32_t destroyCode = tsem_destroy(&gCtgMgmt.queue.reqSem);
    if (destroyCode) qError("failed to destroy catalog queue semaphore: %s", tstrerror(destroyCode));
    taosCloseRef(gCtgMgmt.jobPool);
    gCtgMgmt.jobPool = -1;
  }

  taosHashCleanup(gCtgMgmt.pCluster);
  atomic_store_ptr(&gCtgMgmt.pCluster, NULL);
  taosWUnLockLatch(&catalogLifecycleLock);

  qInfo("catalog destroyed");
}
