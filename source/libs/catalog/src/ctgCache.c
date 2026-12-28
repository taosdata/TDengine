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
#include "extConnector.h"
#include "extDialect.h"
#include "query.h"
#include "systable.h"
#include "tname.h"
#include "trpc.h"

SCtgOperation gCtgCacheOperation[CTG_OP_MAX] = {{CTG_OP_UPDATE_VGROUP, "update vgInfo", ctgOpUpdateVgroup},
                                                {CTG_OP_UPDATE_DB_CFG, "update dbCfg", ctgOpUpdateDbCfg},
                                                {CTG_OP_UPDATE_TB_META, "update tbMeta", ctgOpUpdateTbMeta},
                                                {CTG_OP_DROP_DB_CACHE, "drop DB", ctgOpDropDbCache},
                                                {CTG_OP_DROP_DB_VGROUP, "drop DBVgroup", ctgOpDropDbVgroup},
                                                {CTG_OP_DROP_STB_META, "drop stbMeta", ctgOpDropStbMeta},
                                                {CTG_OP_DROP_TB_META, "drop tbMeta", ctgOpDropTbMeta},
                                                {CTG_OP_UPDATE_USER, "update user", ctgOpUpdateUser},
                                                {CTG_OP_UPDATE_VG_EPSET, "update epset", ctgOpUpdateEpset},
                                                {CTG_OP_UPDATE_TB_INDEX, "update tbIndex", ctgOpUpdateTbIndex},
                                                {CTG_OP_DROP_TB_INDEX, "drop tbIndex", ctgOpDropTbIndex},
                                                {CTG_OP_UPDATE_VIEW_META, "update viewMeta", ctgOpUpdateViewMeta},
                                                {CTG_OP_DROP_VIEW_META, "drop viewMeta", ctgOpDropViewMeta},
                                                {CTG_OP_UPDATE_TB_TSMA, "update tbTSMA", ctgOpUpdateTbTSMA},
                                                {CTG_OP_DROP_TB_TSMA, "drop tbTSMA", ctgOpDropTbTSMA},
                                                {CTG_OP_CLEAR_CACHE, "clear cache", ctgOpClearCache},
                                                {CTG_OP_UPDATE_DB_TSMA_VERSION, "update dbTsmaVersion", ctgOpUpdateDbTsmaVersion},
                                                {CTG_OP_UPDATE_EXT_SOURCE, "update extSource", ctgOpUpdateExtSource},
                                                {CTG_OP_DROP_EXT_SOURCE, "drop extSource", ctgOpDropExtSource},
                                                {CTG_OP_UPDATE_EXT_TABLE_META, "update extTableMeta", ctgOpUpdateExtTableMeta},
                                                {CTG_OP_UPDATE_EXT_CAPABILITY, "update extCap", ctgOpUpdateExtCap},
                                                {CTG_OP_REPLACE_EXT_SOURCE_CACHE, "replace extSource cache", ctgOpReplaceExtSourceCache}};

#if defined(BUILD_TEST)
static int32_t g_ctgTestStopQueueDestroyCount = 0;
static bool    g_ctgTestStopQueueDestroyBeforeFree = false;

void ctgTestResetStopQueueDestroyState(void) {
  g_ctgTestStopQueueDestroyCount = 0;
  g_ctgTestStopQueueDestroyBeforeFree = false;
}

int32_t ctgTestGetStopQueueDestroyCount(void) { return g_ctgTestStopQueueDestroyCount; }

bool ctgTestDidStopQueueDestroyRspSemBeforeFree(void) { return g_ctgTestStopQueueDestroyBeforeFree; }
#endif

SCtgCacheItemInfo gCtgStatItem[CTG_CI_MAX_VALUE] = {
    {"Cluster   ", CTG_CI_FLAG_LEVEL_GLOBAL},  //CTG_CI_CLUSTER
    {"Dnode     ", CTG_CI_FLAG_LEVEL_CLUSTER}, //CTG_CI_DNODE,
    {"Qnode     ", CTG_CI_FLAG_LEVEL_CLUSTER}, //CTG_CI_QNODE,
    {"DB        ", CTG_CI_FLAG_LEVEL_CLUSTER}, //CTG_CI_DB,
    {"DbVgroup  ", CTG_CI_FLAG_LEVEL_DB},      //CTG_CI_DB_VGROUP,
    {"DbCfg     ", CTG_CI_FLAG_LEVEL_DB},      //CTG_CI_DB_CFG,
    {"DbInfo    ", CTG_CI_FLAG_LEVEL_DB},      //CTG_CI_DB_INFO,
    {"StbMeta   ", CTG_CI_FLAG_LEVEL_DB},      //CTG_CI_STABLE_META,
    {"NtbMeta   ", CTG_CI_FLAG_LEVEL_DB},      //CTG_CI_NTABLE_META,
    {"CtbMeta   ", CTG_CI_FLAG_LEVEL_DB},      //CTG_CI_CTABLE_META,
    {"SysTblMeta", CTG_CI_FLAG_LEVEL_DB},      //CTG_CI_SYSTABLE_META,
    {"OthTblMeta", CTG_CI_FLAG_LEVEL_DB},      //CTG_CI_OTHERTABLE_META,
    {"TblSMA    ", CTG_CI_FLAG_LEVEL_DB},      //CTG_CI_TBL_SMA,
    {"TblCfg    ", CTG_CI_FLAG_LEVEL_DB},      //CTG_CI_TBL_CFG,
    {"TblTag    ", CTG_CI_FLAG_LEVEL_DB},      //CTG_CI_TBL_TAG,
    {"IndexInfo ", CTG_CI_FLAG_LEVEL_DB},      //CTG_CI_INDEX_INFO,
    {"viewMeta  ", CTG_CI_FLAG_LEVEL_DB},      //CTG_CI_VIEW,
    {"TblTSMA   ", CTG_CI_FLAG_LEVEL_DB},      //CTG_CI_TBL_TSMA
    {"User      ", CTG_CI_FLAG_LEVEL_CLUSTER}, //CTG_CI_USER,
    {"UDF       ", CTG_CI_FLAG_LEVEL_CLUSTER}, //CTG_CI_UDF,
    {"SvrVer    ", CTG_CI_FLAG_LEVEL_CLUSTER}, //CTG_CI_SVR_VER,
    {"VsubTbls  ", CTG_CI_FLAG_LEVEL_DB},      //CTG_CI_VSUB_TBLS,
    {"ExtSource ", CTG_CI_FLAG_LEVEL_CLUSTER}, //CTG_CI_EXT_SOURCE,
};

#if defined(BUILD_TEST)
static threadlocal int32_t g_ctgTestDropTsmaForTbFailAfterOwnershipCode = TSDB_CODE_SUCCESS;
static threadlocal bool    g_ctgTestDropTsmaForTbOwnershipFailureFired = false;
static threadlocal int32_t g_ctgTestDropTsmaForTbCallerCleanupCount = 0;

void ctgTestResetDropTsmaForTbEnqueueState(void) {
  g_ctgTestDropTsmaForTbFailAfterOwnershipCode = TSDB_CODE_SUCCESS;
  g_ctgTestDropTsmaForTbOwnershipFailureFired = false;
  g_ctgTestDropTsmaForTbCallerCleanupCount = 0;
}

void ctgTestSetDropTsmaForTbEnqueueFailAfterOwnershipOnce(int32_t code) {
  g_ctgTestDropTsmaForTbFailAfterOwnershipCode = code;
}

bool ctgTestDidDropTsmaForTbEnqueueOwnershipFailureFire(void) {
  return g_ctgTestDropTsmaForTbOwnershipFailureFired;
}

int32_t ctgTestGetDropTsmaForTbCallerCleanupCount(void) {
  return g_ctgTestDropTsmaForTbCallerCleanupCount;
}
#endif

int32_t ctgRLockVgInfo(SCatalog *pCtg, SCtgDBCache *dbCache, bool *inCache) {
  CTG_LOCK(CTG_READ, &dbCache->vgCache.vgLock);

  if (dbCache->deleted) {
    CTG_UNLOCK(CTG_READ, &dbCache->vgCache.vgLock);

    ctgDebug("dbId:0x%" PRIx64 ", db is dropping", dbCache->dbId);

    *inCache = false;
    return TSDB_CODE_SUCCESS;
  }

  if (NULL == dbCache->vgCache.vgInfo) {
    CTG_UNLOCK(CTG_READ, &dbCache->vgCache.vgLock);

    *inCache = false;
    ctgDebug("dbId:0x%" PRIx64 ", db vgInfo is empty", dbCache->dbId);
    return TSDB_CODE_SUCCESS;
  }

  *inCache = true;

  return TSDB_CODE_SUCCESS;
}

int32_t ctgWLockVgInfo(SCatalog *pCtg, SCtgDBCache *dbCache) {
  CTG_LOCK(CTG_WRITE, &dbCache->vgCache.vgLock);

  if (dbCache->deleted) {
    ctgDebug("dbId:0x%" PRIx64 ", db is dropping", dbCache->dbId);
    CTG_UNLOCK(CTG_WRITE, &dbCache->vgCache.vgLock);
    CTG_ERR_RET(TSDB_CODE_CTG_DB_DROPPED);
  }

  return TSDB_CODE_SUCCESS;
}

void ctgRLockDbCfgInfo(SCtgDBCache *dbCache) {  CTG_LOCK(CTG_READ, &dbCache->cfgCache.cfgLock); }
void ctgWLockDbCfgInfo(SCtgDBCache *dbCache) {  CTG_LOCK(CTG_WRITE, &dbCache->cfgCache.cfgLock); }

void ctgRUnlockVgInfo(SCtgDBCache *dbCache) { CTG_UNLOCK(CTG_READ, &dbCache->vgCache.vgLock); }
void ctgWUnlockVgInfo(SCtgDBCache *dbCache) { CTG_UNLOCK(CTG_WRITE, &dbCache->vgCache.vgLock); }

void ctgRUnlockDbCfgInfo(SCtgDBCache *dbCache) { CTG_UNLOCK(CTG_READ, &dbCache->cfgCache.cfgLock); }
void ctgWUnlockDbCfgInfo(SCtgDBCache *dbCache) { CTG_UNLOCK(CTG_WRITE, &dbCache->cfgCache.cfgLock); }

void ctgReleaseDBCache(SCatalog *pCtg, SCtgDBCache *dbCache) {
  CTG_UNLOCK(CTG_READ, &dbCache->dbLock);
  taosHashRelease(pCtg->dbCache, dbCache);
}

int32_t ctgAcquireDBCacheImpl(SCatalog *pCtg, const char *dbFName, SCtgDBCache **pCache, bool acquire) {
  char *p = strchr(dbFName, '.');
  if (p && IS_SYS_DBNAME(p + 1)) {
    dbFName = p + 1;
  }

  SCtgDBCache *dbCache = NULL;

  if (acquire) {
    dbCache = (SCtgDBCache *)taosHashAcquire(pCtg->dbCache, dbFName, strlen(dbFName));
  } else {
    dbCache = (SCtgDBCache *)taosHashGet(pCtg->dbCache, dbFName, strlen(dbFName));
  }

  if (NULL == dbCache) {
    *pCache = NULL;
    CTG_CACHE_NHIT_INC(CTG_CI_DB, 1);
    ctgTrace("db:%s, db not in cache", dbFName);
    return TSDB_CODE_SUCCESS;
  }

  if (acquire) {
    CTG_LOCK(CTG_READ, &dbCache->dbLock);
  }

  if (dbCache->deleted) {
    if (acquire) {
      ctgReleaseDBCache(pCtg, dbCache);
    }

    *pCache = NULL;
    CTG_CACHE_NHIT_INC(CTG_CI_DB, 1);
    ctgDebug("db:%s, db is removing from cache", dbFName);
    return TSDB_CODE_SUCCESS;
  }

  *pCache = dbCache;
  CTG_CACHE_HIT_INC(CTG_CI_DB, 1);

  return TSDB_CODE_SUCCESS;
}

int32_t ctgAcquireDBCache(SCatalog *pCtg, const char *dbFName, SCtgDBCache **pCache) {
  CTG_RET(ctgAcquireDBCacheImpl(pCtg, dbFName, pCache, true));
}

int32_t ctgGetDBCache(SCatalog *pCtg, const char *dbFName, SCtgDBCache **pCache) {
  CTG_RET(ctgAcquireDBCacheImpl(pCtg, dbFName, pCache, false));
}

void ctgReleaseVgInfoToCache(SCatalog *pCtg, SCtgDBCache *dbCache) {
  ctgRUnlockVgInfo(dbCache);
  ctgReleaseDBCache(pCtg, dbCache);
}

void ctgReleaseTbMetaToCache(SCatalog *pCtg, SCtgDBCache *dbCache, SCtgTbCache *pCache) {
  if (pCache && dbCache) {
    CTG_UNLOCK(CTG_READ, &pCache->metaLock);
    taosHashRelease(dbCache->tbCache, pCache);
  }

  if (dbCache) {
    ctgReleaseDBCache(pCtg, dbCache);
  }
}

void ctgReleaseViewMetaToCache(SCatalog *pCtg, SCtgDBCache *dbCache, SCtgViewCache *pCache) {
  if (pCache && dbCache) {
    CTG_UNLOCK(CTG_READ, &pCache->viewLock);
    taosHashRelease(dbCache->viewCache, pCache);
  }

  if (dbCache) {
    ctgReleaseDBCache(pCtg, dbCache);
  }
}


void ctgReleaseTbIndexToCache(SCatalog *pCtg, SCtgDBCache *dbCache, SCtgTbCache *pCache) {
  if (pCache) {
    CTG_UNLOCK(CTG_READ, &pCache->indexLock);
    taosHashRelease(dbCache->tbCache, pCache);
  }

  if (dbCache) {
    ctgReleaseDBCache(pCtg, dbCache);
  }
}

void ctgReleaseVgMetaToCache(SCatalog *pCtg, SCtgDBCache *dbCache, SCtgTbCache *pCache) {
  if (pCache && dbCache) {
    CTG_UNLOCK(CTG_READ, &pCache->metaLock);
    taosHashRelease(dbCache->tbCache, pCache);
  }

  if (dbCache) {
    ctgRUnlockVgInfo(dbCache);
    ctgReleaseDBCache(pCtg, dbCache);
  }
}

void ctgReleaseTSMAToCache(SCatalog* pCtg, SCtgDBCache* dbCache, SCtgTSMACache* pCache) {
  if (pCache && dbCache) {
    CTG_UNLOCK(CTG_READ, &pCache->tsmaLock);
    taosHashRelease(dbCache->tsmaCache, pCache);
  }

  if (dbCache) {
    ctgReleaseDBCache(pCtg, dbCache);
  }
}

int32_t ctgAcquireVgInfoFromCache(SCatalog *pCtg, const char *dbFName, SCtgDBCache **pCache) {
  int32_t code = TSDB_CODE_SUCCESS;
  SCtgDBCache *dbCache = NULL;
  CTG_ERR_JRET(ctgAcquireDBCache(pCtg, dbFName, &dbCache));
  if (NULL == dbCache) {
    ctgTrace("db:%s, db not in cache", dbFName);
    goto _return;
  }

  bool inCache = false;
  CTG_ERR_JRET(ctgRLockVgInfo(pCtg, dbCache, &inCache));
  if (!inCache) {
    ctgDebug("db:%s, vgInfo not in cache", dbFName);
    goto _return;
  }

  *pCache = dbCache;

  CTG_CACHE_HIT_INC(CTG_CI_DB_VGROUP, 1);

  ctgTrace("db:%s, get db vgInfo from cache", dbFName);

  return TSDB_CODE_SUCCESS;

_return:

  if (dbCache) {
    ctgReleaseDBCache(pCtg, dbCache);
  }

  *pCache = NULL;

  CTG_CACHE_NHIT_INC(CTG_CI_DB_VGROUP, 1);

  return code;
}

int32_t ctgAcquireTbMetaFromCache(SCatalog *pCtg, const char *dbFName, const char *tbName, SCtgDBCache **pDb, SCtgTbCache **pTb) {
  SCtgDBCache *dbCache = NULL;
  SCtgTbCache *pCache = NULL;
  int32_t code = TSDB_CODE_SUCCESS;
  
  CTG_ERR_JRET(ctgAcquireDBCache(pCtg, dbFName, &dbCache));
  if (NULL == dbCache) {
    ctgDebug("tb:%s, db not in cache, db:%s", tbName, dbFName);
    goto _return;
  }

  pCache = taosHashAcquire(dbCache->tbCache, tbName, strlen(tbName));
  if (NULL == pCache) {
    ctgDebug("tb:%s, tb not in cache, db:%s", tbName, dbFName);
    goto _return;
  }

  CTG_LOCK(CTG_READ, &pCache->metaLock);
  if (NULL == pCache->pMeta) {
    ctgDebug("tb:%s, meta not in cache, db:%s", tbName, dbFName);
    goto _return;
  }

  *pDb = dbCache;
  *pTb = pCache;

  ctgTrace("tb:%s, meta get from cache, db:%s", tbName, dbFName);

  CTG_META_HIT_INC(pCache->pMeta->tableType);

  return TSDB_CODE_SUCCESS;

_return:

  ctgReleaseTbMetaToCache(pCtg, dbCache, pCache);

  CTG_META_NHIT_INC();

  return TSDB_CODE_SUCCESS;
}

int32_t ctgAcquireVgMetaFromCache(SCatalog *pCtg, const char *dbFName, const char *tbName, SCtgDBCache **pDb,
                                  SCtgTbCache **pTb) {
  SCtgDBCache *dbCache = NULL;
  SCtgTbCache *tbCache = NULL;
  bool         vgInCache = false;
  int32_t      code = TSDB_CODE_SUCCESS;

  CTG_ERR_JRET(ctgAcquireDBCache(pCtg, dbFName, &dbCache));
  if (NULL == dbCache) {
    ctgDebug("tb:%s, db not in cache, db:%s", tbName, dbFName);
    CTG_CACHE_NHIT_INC(CTG_CI_DB_VGROUP, 1);
    goto _return;
  }

  CTG_ERR_JRET(ctgRLockVgInfo(pCtg, dbCache, &vgInCache));
  if (!vgInCache) {
    ctgDebug("tb:%s, vgInfo of db not in cache, db:%s", tbName, dbFName);
    CTG_CACHE_NHIT_INC(CTG_CI_DB_VGROUP, 1);
    goto _return;
  }

  *pDb = dbCache;

  CTG_CACHE_HIT_INC(CTG_CI_DB_VGROUP, 1);

  ctgTrace("tb:%s, get db vgInfo from cache, db:%s", tbName, dbFName);

  tbCache = taosHashAcquire(dbCache->tbCache, tbName, strlen(tbName));
  if (NULL == tbCache) {
    ctgDebug("tb:%s, not in cache, db:%s", tbName, dbFName);
    CTG_META_NHIT_INC();
    goto _return;
  }

  CTG_LOCK(CTG_READ, &tbCache->metaLock);
  if (NULL == tbCache->pMeta) {
    ctgDebug("tb:%s, meta not in cache, db:%s", tbName, dbFName);
    CTG_META_NHIT_INC();
    goto _return;
  }

  *pTb = tbCache;

  ctgTrace("tb:%s, meta get from cache, db:%s", tbName, dbFName);

  CTG_META_HIT_INC(tbCache->pMeta->tableType);

  return TSDB_CODE_SUCCESS;

_return:

  if (tbCache) {
    CTG_UNLOCK(CTG_READ, &tbCache->metaLock);
    taosHashRelease(dbCache->tbCache, tbCache);
  }

  if (vgInCache) {
    ctgRUnlockVgInfo(dbCache);
  }

  if (dbCache) {
    ctgReleaseDBCache(pCtg, dbCache);
  }

  *pDb = NULL;
  *pTb = NULL;

  return TSDB_CODE_SUCCESS;
}

/*
int32_t ctgAcquireStbMetaFromCache(SCatalog *pCtg, char *dbFName, uint64_t suid, SCtgDBCache **pDb, SCtgTbCache **pTb) {
  SCtgDBCache *dbCache = NULL;
  SCtgTbCache *pCache = NULL;
  ctgAcquireDBCache(pCtg, dbFName, &dbCache);
  if (NULL == dbCache) {
    ctgDebug("db:%s, db not in cache", dbFName);
    goto _return;
  }

  char *stName = taosHashAcquire(dbCache->stbCache, &suid, sizeof(suid));
  if (NULL == stName) {
    ctgDebug("stb:0x%" PRIx64 ", not in cache, db:%s", suid, dbFName);
    goto _return;
  }

  pCache = taosHashAcquire(dbCache->tbCache, stName, strlen(stName));
  if (NULL == pCache) {
    ctgDebug("stb:0x%" PRIx64 ", name %s not in cache, db:%s", suid, stName, dbFName);
    taosHashRelease(dbCache->stbCache, stName);
    goto _return;
  }

  taosHashRelease(dbCache->stbCache, stName);

  CTG_LOCK(CTG_READ, &pCache->metaLock);
  if (NULL == pCache->pMeta) {
    ctgDebug("stb:0x%" PRIx64 ", meta not in cache, db:%s", suid, dbFName);
    goto _return;
  }

  *pDb = dbCache;
  *pTb = pCache;

  ctgDebug("stb:0x%" PRIx64 ", meta got in cache, db:%s", suid, dbFName);

  CTG_META_HIT_INC(pCache->pMeta->tableType, 1);

  return TSDB_CODE_SUCCESS;

_return:

  ctgReleaseTbMetaToCache(pCtg, dbCache, pCache);

  CTG_META_NHIT_INC(1);

  *pDb = NULL;
  *pTb = NULL;

  return TSDB_CODE_SUCCESS;
}
*/

int32_t ctgAcquireStbMetaFromCache(SCtgDBCache *dbCache, SCatalog *pCtg, char *dbFName, uint64_t suid,
                                   SCtgTbCache **pTb) {
  SCtgTbCache *pCache = NULL;
  char        *stName = taosHashAcquire(dbCache->stbCache, &suid, sizeof(suid));
  if (NULL == stName) {
    ctgDebug("stb:0x%" PRIx64 ", not in cache, db:%s", suid, dbFName);
    goto _return;
  }

  pCache = taosHashAcquire(dbCache->tbCache, stName, strlen(stName));
  if (NULL == pCache) {
    ctgDebug("stb:0x%" PRIx64 ", name %s not in cache, db:%s", suid, stName, dbFName);
    taosHashRelease(dbCache->stbCache, stName);
    goto _return;
  }

  taosHashRelease(dbCache->stbCache, stName);

  CTG_LOCK(CTG_READ, &pCache->metaLock);
  if (NULL == pCache->pMeta) {
    ctgDebug("stb:0x%" PRIx64 ", meta not in cache, db:%s", suid, dbFName);
    goto _return;
  }

  *pTb = pCache;

  ctgTrace("stb:0x%" PRIx64 ", meta get from cache, db:%s", suid, dbFName);

  CTG_META_HIT_INC(pCache->pMeta->tableType);

  return TSDB_CODE_SUCCESS;

_return:

  ctgReleaseTbMetaToCache(pCtg, dbCache, pCache);

  CTG_META_NHIT_INC();

  *pTb = NULL;

  return TSDB_CODE_SUCCESS;
}

int32_t ctgAcquireTbIndexFromCache(SCatalog *pCtg, char *dbFName, char *tbName, SCtgDBCache **pDb, SCtgTbCache **pTb) {
  SCtgDBCache *dbCache = NULL;
  SCtgTbCache *pCache = NULL;
  int32_t      code = TSDB_CODE_SUCCESS;
  
  CTG_ERR_JRET(ctgAcquireDBCache(pCtg, dbFName, &dbCache));
  if (NULL == dbCache) {
    ctgDebug("tb:%s, db not in cache, db:%s", tbName, dbFName);
    goto _return;
  }

  int32_t sz = 0;
  pCache = taosHashAcquire(dbCache->tbCache, tbName, strlen(tbName));
  if (NULL == pCache) {
    ctgDebug("tb:%s, tb not in cache, db:%s", tbName, dbFName);
    goto _return;
  }

  CTG_LOCK(CTG_READ, &pCache->indexLock);
  if (NULL == pCache->pIndex) {
    ctgDebug("tb:%s, index not in cache, db:%s", tbName, dbFName);
    goto _return;
  }

  *pDb = dbCache;
  *pTb = pCache;

  ctgDebug("tb:%s, index get from cache, db:%s", tbName, dbFName);

  CTG_CACHE_HIT_INC(CTG_CI_TBL_SMA, 1);

  return TSDB_CODE_SUCCESS;

_return:

  ctgReleaseTbIndexToCache(pCtg, dbCache, pCache);

  CTG_CACHE_NHIT_INC(CTG_CI_TBL_SMA, 1);

  return TSDB_CODE_SUCCESS;
}

int32_t ctgTbMetaExistInCache(SCatalog *pCtg, const char *dbFName, const char *tbName, int32_t *exist) {
  SCtgDBCache *dbCache = NULL;
  SCtgTbCache *tbCache = NULL;
  
  CTG_ERR_RET(ctgAcquireTbMetaFromCache(pCtg, dbFName, tbName, &dbCache, &tbCache));
  if (NULL == tbCache) {
    ctgReleaseTbMetaToCache(pCtg, dbCache, tbCache);

    *exist = 0;
    return TSDB_CODE_SUCCESS;
  }

  *exist = 1;
  ctgReleaseTbMetaToCache(pCtg, dbCache, tbCache);

  return TSDB_CODE_SUCCESS;
}

int32_t ctgCopyTbMeta(SCatalog *pCtg, SCtgTbMetaCtx *ctx, SCtgDBCache **pDb, SCtgTbCache **pTb, STableMeta **pTableMeta,
                      char *dbFName) {
  SCtgDBCache *dbCache = *pDb;
  SCtgTbCache *tbCache = *pTb;
  STableMeta  *tbMeta = tbCache->pMeta;
  ctx->tbInfo.inCache = true;
  ctx->tbInfo.dbId = dbCache->dbId;
  ctx->tbInfo.suid = tbMeta->suid;
  ctx->tbInfo.tbType = tbMeta->tableType;

  if (tbMeta->tableType != TSDB_CHILD_TABLE && tbMeta->tableType != TSDB_VIRTUAL_CHILD_TABLE) {
    int32_t code = cloneTableMeta(tbMeta, pTableMeta);
    CTG_ERR_RET(code);

    ctgDebug("tb:%s, get meta from cache, type:%d, db:%s", ctx->pName->tname, tbMeta->tableType, dbFName);
    return TSDB_CODE_SUCCESS;
  }

  // PROCESS FOR CHILD TABLE (both normal and virtual)
  // First, check if this is a virtual child table by checking if it has inline colRef/tagRef
  // Virtual child tables have SVCTableMeta structure with inline colRef/tagRef data
  bool isVirtualChild = false;
  int32_t colRefSize = 0;
  int32_t tagRefSize = 0;
  int32_t numOfColRefs = 0;
  int32_t numOfTagRefs = 0;
  int32_t rversion = 1;
  int32_t seriesNum = 0;
  SColRef *tmpColRef = NULL;
  SColRef *tmpTagRef = NULL;
  SSeriesEntry *tmpSeries = NULL;
  SVtableReferenceExt tmpReferenceExt = {0};

  // Check if tbMeta is a virtual child table by checking tableType
  // Virtual child tables are stored as SVCTableMeta with inline colRef/tagRef data
  // Normal child tables are stored as SCTableMeta (21 bytes)
  // Use tableType to distinguish - virtual child tables have TSDB_VIRTUAL_CHILD_TABLE
  int32_t  numOfOwnCols = 0;
  SSchema *tmpOwnSchemas = NULL;
  SSchemaExt *tmpOwnSchemaExt = NULL;
  int32_t  numOfOwnTags = 0;
  SSchema *tmpOwnTagSchemas = NULL;
  if (tbMeta->tableType == TSDB_VIRTUAL_CHILD_TABLE) {
    isVirtualChild = true;
    // For SVCTableMeta, we can safely access numOfColRefs/numOfTagRefs
    numOfColRefs = tbMeta->numOfColRefs;
    numOfTagRefs = tbMeta->numOfTagRefs;
    colRefSize = numOfColRefs * sizeof(SColRef);
    tagRefSize = numOfTagRefs * sizeof(SColRef);
    rversion = tbMeta->rversion;
    seriesNum = tbMeta->numOfSeries;
    // vchild own (extension) columns/tags, packed behind colRef/tagRef in the cached block
    if (tbMeta->numOfOwnCols > 0 && tbMeta->ownSchemas) {
      numOfOwnCols = tbMeta->numOfOwnCols;
    }
    if (tbMeta->numOfOwnTags > 0 && tbMeta->ownTagSchemas) {
      numOfOwnTags = tbMeta->numOfOwnTags;
    }

    ctgDebug("ctgCopyTbMeta vctb:%s tbType=%d numOfColRefs=%d numOfTagRefs=%d colRefSize=%d tagRefSize=%d "
             "numOfOwnCols=%d numOfOwnTags=%d",
             ctx->pName->tname, tbMeta->tableType, numOfColRefs, numOfTagRefs,
             colRefSize, tagRefSize, numOfOwnCols, numOfOwnTags);

  }

  if (isVirtualChild) {
    // Virtual child table - save colRef/tagRef to temp buffers, then merge with STB meta below
    if (colRefSize > 0) {
      tmpColRef = taosMemoryMalloc(colRefSize);
      if (NULL == tmpColRef) {
        CTG_ERR_RET(terrno);
      }
      TAOS_MEMCPY(tmpColRef, tbMeta->colRef, colRefSize);
      int32_t cloneCode = queryCloneColRefTagConds(tbMeta->colRef, numOfColRefs, tmpColRef);
      if (TSDB_CODE_SUCCESS != cloneCode) {
        taosMemoryFreeClear(tmpColRef);
        CTG_ERR_RET(cloneCode);
      }
    }
    if (tagRefSize > 0) {
      tmpTagRef = taosMemoryMalloc(tagRefSize);
      if (NULL == tmpTagRef) {
        queryFreeColRefTagConds(tmpColRef, numOfColRefs);
        taosMemoryFreeClear(tmpColRef);
        CTG_ERR_RET(terrno);
      }
      TAOS_MEMCPY(tmpTagRef, tbMeta->tagRef, tagRefSize);
      int32_t cloneCode = queryCloneColRefTagConds(tbMeta->tagRef, numOfTagRefs, tmpTagRef);
      if (TSDB_CODE_SUCCESS != cloneCode) {
        queryFreeColRefTagConds(tmpColRef, numOfColRefs);
        taosMemoryFreeClear(tmpColRef);
        taosMemoryFreeClear(tmpTagRef);
        CTG_ERR_RET(cloneCode);
      }
    }
    if (numOfOwnCols > 0) {
      tmpOwnSchemas = taosMemoryMalloc(numOfOwnCols * sizeof(SSchema));
      if (NULL == tmpOwnSchemas) {
        queryFreeColRefTagConds(tmpColRef, numOfColRefs);
        taosMemoryFreeClear(tmpColRef);
        queryFreeColRefTagConds(tmpTagRef, numOfTagRefs);
        taosMemoryFreeClear(tmpTagRef);
        CTG_ERR_RET(terrno);
      }
      TAOS_MEMCPY(tmpOwnSchemas, tbMeta->ownSchemas, numOfOwnCols * sizeof(SSchema));
    }
    // Own-column ext (decimal typeMod) is carried alongside ownSchemas in the cached SVCTableMeta.
    // Without it the stb-merge below drops every own column's typeMod, so a decimal own column read
    // from cache is seen as DECIMAL(0,0) and the planner rejects it (0x268f). Match the persistence/
    // wire condition: only present when at least one own column carries COL_HAS_TYPE_MOD.
    if (numOfOwnCols > 0 && tbMeta->ownSchemaExt != NULL) {
      tmpOwnSchemaExt = taosMemoryMalloc(numOfOwnCols * sizeof(SSchemaExt));
      if (NULL == tmpOwnSchemaExt) {
        queryFreeColRefTagConds(tmpColRef, numOfColRefs);
        taosMemoryFreeClear(tmpColRef);
        queryFreeColRefTagConds(tmpTagRef, numOfTagRefs);
        taosMemoryFreeClear(tmpTagRef);
        taosMemoryFreeClear(tmpOwnSchemas);
        taosMemoryFreeClear(tmpOwnSchemaExt);
        CTG_ERR_RET(terrno);
      }
      TAOS_MEMCPY(tmpOwnSchemaExt, tbMeta->ownSchemaExt, numOfOwnCols * sizeof(SSchemaExt));
    }
    if (numOfOwnTags > 0) {
      tmpOwnTagSchemas = taosMemoryMalloc(numOfOwnTags * sizeof(SSchema));
      if (NULL == tmpOwnTagSchemas) {
        queryFreeColRefTagConds(tmpColRef, numOfColRefs);
        taosMemoryFreeClear(tmpColRef);
        queryFreeColRefTagConds(tmpTagRef, numOfTagRefs);
        taosMemoryFreeClear(tmpTagRef);
        taosMemoryFreeClear(tmpOwnSchemas);
        taosMemoryFreeClear(tmpOwnSchemaExt);
        taosMemoryFreeClear(tmpOwnTagSchemas);
        CTG_ERR_RET(terrno);
      }
      TAOS_MEMCPY(tmpOwnTagSchemas, tbMeta->ownTagSchemas, numOfOwnTags * sizeof(SSchema));
    }

    ctgDebug("vctb:%s, get meta from cache, will continue to get its stb meta, tbType:%d, db:%s",
             ctx->pName->tname, tbMeta->tableType, dbFName);
  }

  // Deep-copy series entries (separately-allocated, attached after the stb merge below)
  if (seriesNum > 0 && tbMeta->seriesEntries) {
    int32_t cloneCode = queryCloneSeriesEntries(tbMeta->seriesEntries, seriesNum, &tmpSeries);
    if (TSDB_CODE_SUCCESS != cloneCode) {
      queryFreeColRefTagConds(tmpColRef, numOfColRefs);
      queryFreeColRefTagConds(tmpTagRef, numOfTagRefs);
      taosMemoryFreeClear(tmpColRef);
      taosMemoryFreeClear(tmpTagRef);
      taosMemoryFreeClear(tmpOwnSchemas);
      taosMemoryFreeClear(tmpOwnSchemaExt);
      taosMemoryFreeClear(tmpOwnTagSchemas);
      CTG_ERR_RET(cloneCode);
    }
    if (NULL == tmpSeries) {
      seriesNum = 0;
    }
  }
  if (isVirtualChild) {
    int32_t referenceCode = tCloneVtableReferenceExt(&tbMeta->referenceExt, &tmpReferenceExt);
    if (referenceCode != TSDB_CODE_SUCCESS) {
      queryFreeColRefTagConds(tmpColRef, numOfColRefs);
      queryFreeColRefTagConds(tmpTagRef, numOfTagRefs);
      taosMemoryFree(tmpColRef);
      taosMemoryFree(tmpTagRef);
      taosMemoryFree(tmpOwnSchemas);
      taosMemoryFree(tmpOwnSchemaExt);
      taosMemoryFree(tmpOwnTagSchemas);
      queryFreeSeriesEntries(tmpSeries, seriesNum);
      CTG_ERR_RET(referenceCode);
    }
  }
  // PROCESS FOR CHILD TABLE (both normal and virtual)
  ctgDebug("ctgCopyTbMeta ctb:%s tbType=%d", ctx->pName->tname, tbMeta->tableType);
  int32_t metaSize = sizeof(SCTableMeta);

  *pTableMeta = taosMemoryCalloc(1, metaSize);
  if (NULL == *pTableMeta) {
    queryFreeColRefTagConds(tmpColRef, numOfColRefs);
    taosMemoryFreeClear(tmpColRef);
    queryFreeColRefTagConds(tmpTagRef, numOfTagRefs);
    taosMemoryFreeClear(tmpTagRef);
    taosMemoryFreeClear(tmpOwnSchemas);
    taosMemoryFreeClear(tmpOwnSchemaExt);
    taosMemoryFreeClear(tmpOwnTagSchemas);
    queryFreeSeriesEntries(tmpSeries, seriesNum);
    tFreeVtableReferenceExt(&tmpReferenceExt);
    CTG_ERR_RET(terrno);
  }

  TAOS_MEMCPY(*pTableMeta, tbMeta, metaSize);

  CTG_UNLOCK(CTG_READ, &tbCache->metaLock);
  taosHashRelease(dbCache->tbCache, tbCache);
  *pTb = NULL;

  ctgDebug("ctb:%s, get meta from cache, will continue to get its stb meta, tbType:%d, db:%s", ctx->pName->tname,
           ctx->tbInfo.tbType, dbFName);

  int32_t stbCode = ctgAcquireStbMetaFromCache(dbCache, pCtg, dbFName, ctx->tbInfo.suid, &tbCache);
  if (stbCode != TSDB_CODE_SUCCESS) {
    queryFreeColRefTagConds(tmpColRef, numOfColRefs);
    taosMemoryFreeClear(tmpColRef);
    queryFreeColRefTagConds(tmpTagRef, numOfTagRefs);
    taosMemoryFreeClear(tmpTagRef);
    taosMemoryFreeClear(tmpOwnSchemas);
    taosMemoryFreeClear(tmpOwnSchemaExt);
    taosMemoryFreeClear(tmpOwnTagSchemas);
    queryFreeSeriesEntries(tmpSeries, seriesNum);
    tFreeVtableReferenceExt(&tmpReferenceExt);
    CTG_ERR_RET(stbCode);
  }
  if (NULL == tbCache) {
    queryFreeColRefTagConds(tmpColRef, numOfColRefs);
    queryFreeColRefTagConds(tmpTagRef, numOfTagRefs);
    taosMemoryFreeClear(tmpColRef);
    taosMemoryFreeClear(tmpTagRef);
    taosMemoryFreeClear(tmpOwnSchemas);
    taosMemoryFreeClear(tmpOwnSchemaExt);
    taosMemoryFreeClear(tmpOwnTagSchemas);
    queryFreeSeriesEntries(tmpSeries, seriesNum);
    tFreeVtableReferenceExt(&tmpReferenceExt);
    taosMemoryFreeClear(*pTableMeta);
    *pDb = NULL;
    ctgDebug("stb:0x%" PRIx64 ", meta not in cache", ctx->tbInfo.suid);
    return TSDB_CODE_SUCCESS;
  }

  *pTb = tbCache;

  STableMeta *stbMeta = tbCache->pMeta;
  if (stbMeta->suid != ctx->tbInfo.suid) {
    ctgError("stb:0x%" PRIx64 ", suid in stbCache mis-match, expected suid:0x%" PRIx64, stbMeta->suid, ctx->tbInfo.suid);
    taosMemoryFreeClear(*pTableMeta);
    queryFreeColRefTagConds(tmpColRef, numOfColRefs);
    queryFreeColRefTagConds(tmpTagRef, numOfTagRefs);
    taosMemoryFreeClear(tmpColRef);
    taosMemoryFreeClear(tmpTagRef);
    taosMemoryFreeClear(tmpOwnSchemas);
    taosMemoryFreeClear(tmpOwnSchemaExt);
    taosMemoryFreeClear(tmpOwnTagSchemas);
    queryFreeSeriesEntries(tmpSeries, seriesNum);
    tFreeVtableReferenceExt(&tmpReferenceExt);
    CTG_ERR_RET(TSDB_CODE_CTG_INTERNAL_ERROR);
  }

  metaSize = CTG_META_SIZE(stbMeta);
  int32_t schemaExtSize = 0;
  if (withExtSchema(stbMeta->tableType) && stbMeta->schemaExt) {
    schemaExtSize = stbMeta->tableInfo.numOfColumns * sizeof(SSchemaExt);
  }
  // Grow the block to hold the stb head + schema (+ schemaExt) only; for a virtual child
  // the refs and own columns are attached by ctgMergeVctbOwnMeta below.
  STableMeta* pTmp = taosMemoryRealloc(*pTableMeta, metaSize + schemaExtSize);
  if (NULL == pTmp) {
    queryFreeColRefTagConds(tmpColRef, numOfColRefs);
    queryFreeColRefTagConds(tmpTagRef, numOfTagRefs);
    taosMemoryFreeClear(tmpColRef);
    taosMemoryFreeClear(tmpTagRef);
    taosMemoryFreeClear(tmpOwnSchemas);
    taosMemoryFreeClear(tmpOwnSchemaExt);
    taosMemoryFreeClear(tmpOwnTagSchemas);
    queryFreeSeriesEntries(tmpSeries, seriesNum);
    tFreeVtableReferenceExt(&tmpReferenceExt);
    CTG_ERR_RET(terrno);
  }
  *pTableMeta = pTmp;

  TAOS_MEMCPY(&(*pTableMeta)->numOfColRefs, &stbMeta->numOfColRefs, metaSize - sizeof(SCTableMeta));
  if (withExtSchema(stbMeta->tableType) && stbMeta->schemaExt) {
    (*pTableMeta)->schemaExt = (SSchemaExt*)((char*)*pTableMeta + metaSize);
    TAOS_MEMCPY((*pTableMeta)->schemaExt, stbMeta->schemaExt, schemaExtSize);
  } else {
    (*pTableMeta)->schemaExt =  NULL;
  }

  if (isVirtualChild) {
    // Merge the cached vchild data (refs + own columns) into the fresh stb copy. The
    // stack SVCTableMeta only borrows the tmp buffers; ownership of the tagCondJson
    // strings transfers to the merged meta, the tmp buffers themselves are freed below.
    SVCTableMeta vctbMeta = {0};
    vctbMeta.numOfColRefs = numOfColRefs;
    vctbMeta.colRef = tmpColRef;
    vctbMeta.numOfTagRefs = numOfTagRefs;
    vctbMeta.tagRef = tmpTagRef;
    vctbMeta.rversion = rversion;
    vctbMeta.numOfOwnCols = numOfOwnCols;
    vctbMeta.ownSchemas = tmpOwnSchemas;
    vctbMeta.ownSchemaExt = tmpOwnSchemaExt;
    vctbMeta.numOfOwnTags = numOfOwnTags;
    vctbMeta.ownTagSchemas = tmpOwnTagSchemas;
    int32_t mergeCode = ctgMergeVctbOwnMeta(pTableMeta, &vctbMeta);
    if (TSDB_CODE_SUCCESS != mergeCode) {
      queryFreeColRefTagConds(tmpColRef, numOfColRefs);
      queryFreeColRefTagConds(tmpTagRef, numOfTagRefs);
      taosMemoryFreeClear(tmpColRef);
      taosMemoryFreeClear(tmpTagRef);
      taosMemoryFreeClear(tmpOwnSchemas);
      taosMemoryFreeClear(tmpOwnSchemaExt);
      taosMemoryFreeClear(tmpOwnTagSchemas);
      queryFreeSeriesEntries(tmpSeries, seriesNum);
      tFreeVtableReferenceExt(&tmpReferenceExt);
      CTG_ERR_RET(mergeCode);
    }
  } else {
    // mirror the non-virtual-child branch of ctgGetTbMetasFromCache: a normal child's meta
    // carries no refs, and rversion is forced to 1 (it was only meaningful for the vchild
    // cached block); without this the stbMeta memcpy above would leave a stale rversion
    (*pTableMeta)->colRef = NULL;
    (*pTableMeta)->numOfColRefs = 0;
    (*pTableMeta)->tagRef = NULL;
    (*pTableMeta)->numOfTagRefs = 0;
    (*pTableMeta)->rversion = rversion;
  }

  if (seriesNum > 0 && tmpSeries) {
    (*pTableMeta)->numOfSeries = seriesNum;
    (*pTableMeta)->seriesEntries = tmpSeries;
  } else {
    (*pTableMeta)->numOfSeries = 0;
    (*pTableMeta)->seriesEntries = NULL;
  }
  (*pTableMeta)->referenceExt = tmpReferenceExt;
  memset(&tmpReferenceExt, 0, sizeof(tmpReferenceExt));
  ctgDebug("ctgCopyTbMeta result:%s tagRef=%p numOfTagRefs=%d colRef=%p numOfColRefs=%d metaSize=%d schemaExt=%d colRef=%d tagRef=%d",
           ctx->pName->tname, (*pTableMeta)->tagRef, (*pTableMeta)->numOfTagRefs,
           (*pTableMeta)->colRef, (*pTableMeta)->numOfColRefs,
           metaSize, schemaExtSize, colRefSize, tagRefSize);
  taosMemoryFreeClear(tmpColRef);
  taosMemoryFreeClear(tmpTagRef);
  taosMemoryFreeClear(tmpOwnSchemas);
  taosMemoryFreeClear(tmpOwnSchemaExt);
  taosMemoryFreeClear(tmpOwnTagSchemas);
  return TSDB_CODE_SUCCESS;
}

int32_t ctgReadTbMetaFromCache(SCatalog *pCtg, SCtgTbMetaCtx *ctx, STableMeta **pTableMeta) {
  int32_t      code = 0;
  SCtgDBCache *dbCache = NULL;
  SCtgTbCache *tbCache = NULL;
  if(*pTableMeta)  {
    ctgError("Expected pTableMeta to be NULL, uid:0x%" PRIx64 ", suid:0x%" PRIx64, (*pTableMeta)->uid,
             (*pTableMeta)->suid);
    return TSDB_CODE_INVALID_PARA;
  }

  char dbFName[TSDB_DB_FNAME_LEN] = {0};
  if (CTG_FLAG_IS_SYS_DB(ctx->flag)) {
    tstrncpy(dbFName, ctx->pName->dbname, sizeof(dbFName));
  } else {
    (void)tNameGetFullDbName(ctx->pName, dbFName);
  }

  CTG_ERR_JRET(ctgAcquireTbMetaFromCache(pCtg, dbFName, ctx->pName->tname, &dbCache, &tbCache));
  if (NULL == tbCache) {
    ctgReleaseTbMetaToCache(pCtg, dbCache, tbCache);
    return TSDB_CODE_SUCCESS;
  }

  CTG_ERR_JRET(ctgCopyTbMeta(pCtg, ctx, &dbCache, &tbCache, pTableMeta, dbFName));

  ctgReleaseTbMetaToCache(pCtg, dbCache, tbCache);

  ctgDebug("tb:%s, get meta from cache, db:%s", ctx->pName->tname, dbFName);

  return TSDB_CODE_SUCCESS;

_return:

  ctgReleaseTbMetaToCache(pCtg, dbCache, tbCache);
  taosMemoryFreeClear(*pTableMeta);
  *pTableMeta = NULL;

  CTG_RET(code);
}

int32_t ctgReadTbTypeAndSuidFromCache(SCatalog *pCtg, const SName *pTableName, int8_t *pTableType, uint64_t *pSuid) {
  *pTableType = 0;
  *pSuid = 0;

  SCtgDBCache *dbCache = NULL;
  SCtgTbCache *tbCache = NULL;
  char         dbFName[TSDB_DB_FNAME_LEN] = {0};
  (void)tNameGetFullDbName(pTableName, dbFName);

  CTG_ERR_RET(ctgAcquireTbMetaFromCache(pCtg, dbFName, pTableName->tname, &dbCache, &tbCache));
  if (NULL == tbCache) {
    ctgReleaseTbMetaToCache(pCtg, dbCache, tbCache);
    return TSDB_CODE_SUCCESS;
  }

  STableMeta *tbMeta = tbCache->pMeta;
  *pTableType = tbMeta->tableType;
  *pSuid = tbMeta->suid;

  ctgReleaseTbMetaToCache(pCtg, dbCache, tbCache);
  return TSDB_CODE_SUCCESS;
}

int32_t ctgReadTbVerFromCache(SCatalog *pCtg, SName *pTableName, int32_t *sver, int32_t *tver, int32_t *rver, int32_t *tbType,
                              uint64_t *suid, char *stbName) {
  *sver = -1;
  *tver = -1;

  SCtgDBCache *dbCache = NULL;
  SCtgTbCache *tbCache = NULL;
  char         dbFName[TSDB_DB_FNAME_LEN] = {0};
  (void)tNameGetFullDbName(pTableName, dbFName);

  CTG_ERR_RET(ctgAcquireTbMetaFromCache(pCtg, dbFName, pTableName->tname, &dbCache, &tbCache));
  if (NULL == tbCache) {
    ctgReleaseTbMetaToCache(pCtg, dbCache, tbCache);
    return TSDB_CODE_SUCCESS;
  }

  STableMeta *tbMeta = tbCache->pMeta;
  *tbType = tbMeta->tableType;
  *suid = tbMeta->suid;
  *rver = hasColRef(*tbType) ? tbMeta->rversion : 1;

  if (*tbType != TSDB_CHILD_TABLE && *tbType != TSDB_VIRTUAL_CHILD_TABLE) {
    *sver = tbMeta->sversion;
    *tver = tbMeta->tversion;

    ctgDebug("tb:%s, get ver from cache, db:%s, tbType:%d, sver:%d, tver:%d, suid:0x%" PRIx64, pTableName->tname,
             dbFName, *tbType, *sver, *tver, *suid);

    ctgReleaseTbMetaToCache(pCtg, dbCache, tbCache);
    return TSDB_CODE_SUCCESS;
  }

  // PROCESS FOR CHILD TABLE AND VIRTUAL CHILD TABLE

  // ctgReleaseTbMetaToCache(pCtg, dbCache, tbCache);
  if (tbCache) {
    CTG_UNLOCK(CTG_READ, &tbCache->metaLock);
    taosHashRelease(dbCache->tbCache, tbCache);
  }

  ctgDebug("ctb:%s, get ver from cache, will continue to get its stb ver, db:%s", pTableName->tname, dbFName);

  CTG_ERR_RET(ctgAcquireStbMetaFromCache(dbCache, pCtg, dbFName, *suid, &tbCache));
  if (NULL == tbCache) {
    // ctgReleaseTbMetaToCache(pCtg, dbCache, tbCache);
    ctgDebug("stb:0x%" PRIx64 ", meta not in cache", *suid);
    return TSDB_CODE_SUCCESS;
  }

  STableMeta *stbMeta = tbCache->pMeta;
  if (stbMeta->suid != *suid) {
    ctgReleaseTbMetaToCache(pCtg, dbCache, tbCache);
    ctgError("stb:0x%" PRIx64 ", suid in stbCache mis-match, expected suid:0x%" PRIx64, stbMeta->suid, *suid);
    CTG_ERR_RET(TSDB_CODE_CTG_INTERNAL_ERROR);
  }

  size_t nameLen = 0;
  char  *name = taosHashGetKey(tbCache, &nameLen);

  TAOS_STRNCPY(stbName, name, nameLen);
  stbName[nameLen] = 0;

  *sver = stbMeta->sversion;
  *tver = stbMeta->tversion;

  ctgReleaseTbMetaToCache(pCtg, dbCache, tbCache);

  ctgDebug("tb:%s, get sver %d tver %d from cache, type:%d, db:%s", pTableName->tname, *sver, *tver, *tbType,
           dbFName);

  return TSDB_CODE_SUCCESS;
}

int32_t ctgReadTbTypeFromCache(SCatalog *pCtg, char *dbFName, char *tbName, int32_t *tbType) {
  SCtgDBCache *dbCache = NULL;
  SCtgTbCache *tbCache = NULL;
  CTG_ERR_RET(ctgAcquireTbMetaFromCache(pCtg, dbFName, tbName, &dbCache, &tbCache));
  if (NULL == tbCache) {
    ctgReleaseTbMetaToCache(pCtg, dbCache, tbCache);
    return TSDB_CODE_SUCCESS;
  }

  *tbType = tbCache->pMeta->tableType;
  ctgReleaseTbMetaToCache(pCtg, dbCache, tbCache);

  ctgDebug("tb:%s, get tbType %d from cache, db:%s", tbName, *tbType, dbFName);

  return TSDB_CODE_SUCCESS;
}

int32_t ctgReadTbTypeSuidFromCache(SCatalog *pCtg, char *dbFName, char *tbName, int32_t *tbType, int64_t* suid) {
  SCtgDBCache *dbCache = NULL;
  SCtgTbCache *tbCache = NULL;
  CTG_ERR_RET(ctgAcquireTbMetaFromCache(pCtg, dbFName, tbName, &dbCache, &tbCache));
  if (NULL == tbCache) {
    ctgReleaseTbMetaToCache(pCtg, dbCache, tbCache);
    return TSDB_CODE_SUCCESS;
  }

  *tbType = tbCache->pMeta->tableType;
  *suid = tbCache->pMeta->suid;
  ctgReleaseTbMetaToCache(pCtg, dbCache, tbCache);

  ctgDebug("Got tb %s tbType %d suid %" PRIu64 " from cache, dbFName:%s", tbName, *tbType, *suid, dbFName);

  return TSDB_CODE_SUCCESS;
}



int32_t ctgReadTbIndexFromCache(SCatalog *pCtg, SName *pTableName, SArray **pRes) {
  int32_t      code = 0;
  SCtgDBCache *dbCache = NULL;
  SCtgTbCache *tbCache = NULL;
  char         dbFName[TSDB_DB_FNAME_LEN] = {0};
  (void)tNameGetFullDbName(pTableName, dbFName);

  *pRes = NULL;

  CTG_ERR_RET(ctgAcquireTbIndexFromCache(pCtg, dbFName, pTableName->tname, &dbCache, &tbCache));
  if (NULL == tbCache) {
    ctgReleaseTbIndexToCache(pCtg, dbCache, tbCache);
    return TSDB_CODE_SUCCESS;
  }

  CTG_ERR_JRET(ctgCloneTableIndex(tbCache->pIndex->pIndex, pRes));

_return:

  ctgReleaseTbIndexToCache(pCtg, dbCache, tbCache);

  CTG_RET(code);
}

int32_t ctgReadDBCfgFromCache(SCatalog *pCtg, const char* dbFName, SDbCfgInfo* pDbCfg) {
  int32_t code = 0;
  SCtgDBCache *dbCache = NULL;
  
  CTG_ERR_RET(ctgAcquireDBCache(pCtg, dbFName, &dbCache));
  if (NULL == dbCache) {
    ctgTrace("db:%s, db not in cache", dbFName);
    pDbCfg->cfgVersion = -1;
    CTG_CACHE_NHIT_INC(CTG_CI_DB_CFG, 1);
    return TSDB_CODE_SUCCESS;
  }

  CTG_LOCK(CTG_READ, &dbCache->cfgCache.cfgLock);

  if (dbCache->cfgCache.cfgInfo) {
    SDbCfgInfo *pInfo = NULL;
    CTG_ERR_JRET(ctgCloneDbCfgInfo(dbCache->cfgCache.cfgInfo, &pInfo));
    
    TAOS_MEMCPY(pDbCfg, pInfo, sizeof(*pInfo));
    taosMemoryFree(pInfo);
    CTG_CACHE_HIT_INC(CTG_CI_DB_CFG, 1);
  } else {
    pDbCfg->cfgVersion = -1;
    CTG_CACHE_NHIT_INC(CTG_CI_DB_CFG, 1);
  }

_return:

  if (dbCache) {
    CTG_UNLOCK(CTG_READ, &dbCache->cfgCache.cfgLock);
    ctgReleaseDBCache(pCtg, dbCache);
  }
  
  return code;
}

int32_t ctgGetCachedStbNameFromSuid(SCatalog* pCtg, char* dbFName, uint64_t suid, char **stbName) {
  int32_t code = TSDB_CODE_SUCCESS;
  *stbName = NULL;

  SCtgDBCache *dbCache = NULL;
  CTG_ERR_RET(ctgAcquireDBCache(pCtg, dbFName, &dbCache));
  if (NULL == dbCache) {
    ctgDebug("stb:0x%" PRIx64 ", db not in cache, db:%s", suid, dbFName);
    return TSDB_CODE_SUCCESS;
  }  
  
  char *stb = taosHashAcquire(dbCache->stbCache, &suid, sizeof(suid));
  if (NULL == stb) {
    ctgDebug("stb:0x%" PRIx64 ", not in cache, db:%s", suid, dbFName);
    ctgReleaseDBCache(pCtg, dbCache);
    return TSDB_CODE_SUCCESS;
  }

  *stbName = taosStrdup(stb);
  if (NULL == *stbName) {
    code = terrno;
  }

  taosHashRelease(dbCache->stbCache, stb);
  ctgReleaseDBCache(pCtg, dbCache);

  return code;
}


int32_t ctgChkAuthFromCache(SCatalog *pCtg, SUserAuthInfo *pReq, bool tbNotExists, bool *inCache, SCtgAuthRsp *pRes) {
  return ctgChkAuthFromCacheWithMeta(pCtg, pReq, tbNotExists, NULL, inCache, pRes);
}

int32_t ctgChkAuthFromCacheWithMeta(SCatalog *pCtg, SUserAuthInfo *pReq, bool tbNotExists, const STableMeta *pFetchedMeta,
                                    bool *inCache, SCtgAuthRsp *pRes) {
  int32_t code = 0;

  SCtgUserAuth *pUser = (SCtgUserAuth *)taosHashGet(pCtg->userCache, pReq->user, strlen(pReq->user));
  if (NULL == pUser) {
    ctgTrace("user:%s, user not in cache", pReq->user);
    goto _return;
  }

  *inCache = true;

  ctgTrace("user:%s, get user from cache", pReq->user);
  CTG_CACHE_HIT_INC(CTG_CI_USER, 1);

  SCtgAuthReq req = {0};
  req.pRawReq = pReq;
  req.onlyCache = true;
  req.tbNotExists = tbNotExists;
  req.pFetchedMeta = pFetchedMeta;

  CTG_LOCK(CTG_READ, &pUser->lock);
  TAOS_MEMCPY(&req.authInfo, &pUser->userAuth, sizeof(pUser->userAuth));
  code = ctgChkSetAuthRes(pCtg, &req, pRes);
  CTG_UNLOCK(CTG_READ, &pUser->lock);
  CTG_ERR_JRET(code);

  if (pRes->metaNotExists) {
    goto _return;
  }

  CTG_RET(code);

_return:

  *inCache = false;
  CTG_CACHE_NHIT_INC(CTG_CI_USER, 1);
  ctgDebug("user:%s, get user from cache failed, metaNotExists:%d, code:0x%x", pReq->user, pRes->metaNotExists, code);

  return code;
}

int32_t ctgGetUserAuthFromCache(SCatalog *pCtg, const char *user, bool *inCache, SGetUserAuthRsp *pRes) {
  int32_t code = 0;

  SCtgUserAuth *pUser = (SCtgUserAuth *)taosHashGet(pCtg->userCache, user, strlen(user));
  if (NULL == pUser) {
    goto _return;
  }

  *inCache = true;

  CTG_CACHE_HIT_INC(CTG_CI_USER, 1);

  CTG_LOCK(CTG_READ, &pUser->lock);
  TAOS_MEMCPY(pRes, &pUser->userAuth, sizeof(pUser->userAuth));
  CTG_UNLOCK(CTG_READ, &pUser->lock);

  CTG_RET(code);

_return:

  *inCache = false;
  CTG_CACHE_NHIT_INC(CTG_CI_USER, 1);

  return code;
}

void ctgDequeue(SCtgCacheOperation **op) {
  SCtgQNode *orig = gCtgMgmt.queue.head;

  SCtgQNode *node = gCtgMgmt.queue.head->next;
  gCtgMgmt.queue.head = gCtgMgmt.queue.head->next;

  CTG_QUEUE_DEC();

  taosMemoryFreeClear(orig);

  *op = node->op;
}

int32_t ctgEnqueue(SCatalog *pCtg, SCtgCacheOperation *operation, bool *enqueued) {
  int32_t code = TSDB_CODE_SUCCESS;

#if defined(BUILD_TEST)
  if (CTG_OP_DROP_TB_TSMA == operation->opId &&
      TSDB_CODE_SUCCESS != g_ctgTestDropTsmaForTbFailAfterOwnershipCode) {
    code = g_ctgTestDropTsmaForTbFailAfterOwnershipCode;
    g_ctgTestDropTsmaForTbFailAfterOwnershipCode = TSDB_CODE_SUCCESS;
    g_ctgTestDropTsmaForTbOwnershipFailureFired = true;
    if (enqueued) {
      *enqueued = true;
    }
    taosMemoryFreeClear(operation->data);
    taosMemoryFreeClear(operation);
    return code;
  }
#endif

  SCtgQNode *node = taosMemoryCalloc(1, sizeof(SCtgQNode));
  if (NULL == node) {
    qError("calloc %d failed", (int32_t)sizeof(SCtgQNode));
    taosMemoryFree(operation->data);
    taosMemoryFree(operation);
    CTG_RET(terrno);
  }

  node->op = operation;

  bool  syncOp = operation->syncOp;
  char *opName = gCtgCacheOperation[operation->opId].name;
  if (operation->syncOp) {
    code = tsem_init(&operation->rspSem, 0, 0);
    if (TSDB_CODE_SUCCESS != code) {
      qError("tsem_init failed, code:%x", code);
      ctgFreeQNode(node);
      CTG_RET(code);
    }
  }
 
  CTG_LOCK(CTG_WRITE, &gCtgMgmt.queue.qlock);

  if (gCtgMgmt.queue.stopQueue) {
    if (syncOp) {
#if defined(BUILD_TEST)
      ++g_ctgTestStopQueueDestroyCount;
      g_ctgTestStopQueueDestroyBeforeFree = true;
#endif
      TAOS_UNUSED(tsem_destroy(&operation->rspSem));
    }
    ctgFreeQNode(node);
    operation = NULL;
    CTG_UNLOCK(CTG_WRITE, &gCtgMgmt.queue.qlock);
    CTG_ERR_JRET(TSDB_CODE_CTG_EXIT);
  }

  gCtgMgmt.queue.tail->next = node;
  gCtgMgmt.queue.tail = node;

  if (enqueued) {
    *enqueued = true;  // the ownership of operation is transferred to queue
  }

  ctgDebug("%sync action [%s] added into queue", syncOp ? "S": "As", opName);

  CTG_QUEUE_INC();
  CTG_STAT_RT_INC(numOfOpEnqueue, 1);

  // Shutdown may drain the queue and destroy reqSem as soon as this lock is released.
  code = tsem_post(&gCtgMgmt.queue.reqSem);
  CTG_UNLOCK(CTG_WRITE, &gCtgMgmt.queue.qlock);
  if (TSDB_CODE_SUCCESS != code) {
    qError("tsem_post failed, code:%x", code);
    CTG_ERR_JRET(code);
  }

  if (syncOp) {
    if (!operation->unLocked) {
      CTG_UNLOCK(CTG_READ, &gCtgMgmt.lock);
    }
    code = tsem_wait(&operation->rspSem);
    if (!operation->unLocked) {
      CTG_LOCK(CTG_READ, &gCtgMgmt.lock);
    }
    TAOS_UNUSED(tsem_destroy(&operation->rspSem));
    taosMemoryFreeClear(operation);
  }
  return code;

_return:
  if (syncOp && operation) {
#if defined(BUILD_TEST)
    ++g_ctgTestStopQueueDestroyCount;
#endif
    TAOS_UNUSED(tsem_destroy(&operation->rspSem));
  }
  return code;
}

int32_t ctgDropDbCacheEnqueue(SCatalog *pCtg, const char *dbFName, int64_t dbId) {
  int32_t             code = 0;
  SCtgCacheOperation *op = taosMemoryCalloc(1, sizeof(SCtgCacheOperation));
  if (NULL == op) {
    ctgError("malloc %d failed", (int32_t)sizeof(SCtgCacheOperation));
    CTG_ERR_RET(terrno);
  }
  
  op->opId = CTG_OP_DROP_DB_CACHE;
  op->syncOp = true;

  SCtgDropDBMsg *msg = taosMemoryMalloc(sizeof(SCtgDropDBMsg));
  if (NULL == msg) {
    ctgError("malloc %d failed", (int32_t)sizeof(SCtgDropDBMsg));
    taosMemoryFree(op);
    CTG_ERR_RET(terrno);
  }

  char *p = strchr(dbFName, '.');
  if (p && IS_SYS_DBNAME(p + 1)) {
    dbFName = p + 1;
  }

  msg->pCtg = pCtg;
  tstrncpy(msg->dbFName, dbFName, sizeof(msg->dbFName));
  msg->dbId = dbId;

  op->data = msg;

  CTG_ERR_JRET(ctgEnqueue(pCtg, op, NULL));

  return TSDB_CODE_SUCCESS;

_return:

  CTG_RET(code);
}

int32_t ctgDropDbVgroupEnqueue(SCatalog *pCtg, const char *dbFName, bool syncOp) {
  int32_t             code = 0;
  SCtgCacheOperation *op = taosMemoryCalloc(1, sizeof(SCtgCacheOperation));
  if (NULL == op) {
    ctgError("malloc %d failed", (int32_t)sizeof(SCtgCacheOperation));
    CTG_ERR_RET(terrno);
  }

  op->opId = CTG_OP_DROP_DB_VGROUP;
  op->syncOp = syncOp;

  SCtgDropDbVgroupMsg *msg = taosMemoryMalloc(sizeof(SCtgDropDbVgroupMsg));
  if (NULL == msg) {
    ctgError("malloc %d failed", (int32_t)sizeof(SCtgDropDbVgroupMsg));
    taosMemoryFree(op);
    CTG_ERR_RET(terrno);
  }

  char *p = strchr(dbFName, '.');
  if (p && IS_SYS_DBNAME(p + 1)) {
    dbFName = p + 1;
  }

  msg->pCtg = pCtg;
  tstrncpy(msg->dbFName, dbFName, sizeof(msg->dbFName));

  op->data = msg;

  CTG_ERR_JRET(ctgEnqueue(pCtg, op, NULL));

  return TSDB_CODE_SUCCESS;

_return:

  CTG_RET(code);
}

int32_t ctgDropStbMetaEnqueue(SCatalog *pCtg, const char *dbFName, int64_t dbId, const char *stbName, uint64_t suid,
                              bool syncOp) {
  int32_t             code = 0;
  SCtgCacheOperation *op = taosMemoryCalloc(1, sizeof(SCtgCacheOperation));
  if (NULL == op) {
    ctgError("malloc %d failed", (int32_t)sizeof(SCtgCacheOperation));
    CTG_ERR_RET(terrno);
  }

  op->opId = CTG_OP_DROP_STB_META;
  op->syncOp = syncOp;

  SCtgDropStbMetaMsg *msg = taosMemoryMalloc(sizeof(SCtgDropStbMetaMsg));
  if (NULL == msg) {
    ctgError("malloc %d failed", (int32_t)sizeof(SCtgDropStbMetaMsg));
    taosMemoryFree(op);
    CTG_ERR_RET(terrno);
  }

  msg->pCtg = pCtg;
  tstrncpy(msg->dbFName, dbFName, sizeof(msg->dbFName));
  if (stbName) {
    tstrncpy(msg->stbName, stbName, sizeof(msg->stbName));
  } else {
    msg->stbName[0] = 0;
  }
  msg->dbId = dbId;
  msg->suid = suid;

  op->data = msg;

  CTG_ERR_JRET(ctgEnqueue(pCtg, op, NULL));

  return TSDB_CODE_SUCCESS;

_return:

  CTG_RET(code);
}

int32_t ctgDropTbMetaEnqueue(SCatalog *pCtg, const char *dbFName, int64_t dbId, const char *tbName, bool syncOp) {
  int32_t             code = 0;
  SCtgCacheOperation *op = taosMemoryCalloc(1, sizeof(SCtgCacheOperation));
  if (NULL == op) {
    ctgError("malloc %d failed", (int32_t)sizeof(SCtgCacheOperation));
    CTG_ERR_RET(terrno);
  }

  op->opId = CTG_OP_DROP_TB_META;
  op->syncOp = syncOp;

  SCtgDropTblMetaMsg *msg = taosMemoryMalloc(sizeof(SCtgDropTblMetaMsg));
  if (NULL == msg) {
    ctgError("malloc %d failed", (int32_t)sizeof(SCtgDropTblMetaMsg));
    taosMemoryFree(op);
    CTG_ERR_RET(terrno);
  }

  msg->pCtg = pCtg;
  tstrncpy(msg->dbFName, dbFName, sizeof(msg->dbFName));
  tstrncpy(msg->tbName, tbName, sizeof(msg->tbName));
  msg->dbId = dbId;

  op->data = msg;

  CTG_ERR_JRET(ctgEnqueue(pCtg, op, NULL));

  return TSDB_CODE_SUCCESS;

_return:

  CTG_RET(code);
}

int32_t ctgUpdateVgroupEnqueue(SCatalog *pCtg, const char *dbFName, int64_t dbId, SDBVgInfo *dbInfo, bool syncOp) {
  int32_t             code = 0;
  SCtgCacheOperation *op = taosMemoryCalloc(1, sizeof(SCtgCacheOperation));
  if (NULL == op) {
    ctgError("malloc %d failed", (int32_t)sizeof(SCtgCacheOperation));
    CTG_ERR_RET(terrno);
  }

  op->opId = CTG_OP_UPDATE_VGROUP;
  op->syncOp = syncOp;

  SCtgUpdateVgMsg *msg = taosMemoryMalloc(sizeof(SCtgUpdateVgMsg));
  if (NULL == msg) {
    ctgError("malloc %d failed", (int32_t)sizeof(SCtgUpdateVgMsg));
    taosMemoryFree(op);
    freeVgInfo(dbInfo);
    CTG_ERR_RET(terrno);
  }

  char *p = strchr(dbFName, '.');
  if (p && IS_SYS_DBNAME(p + 1)) {
    dbFName = p + 1;
  }

  code = ctgMakeVgArray(dbInfo, dbFName, false);
  if (code) {
    taosMemoryFree(op);
    taosMemoryFree(msg);
    freeVgInfo(dbInfo);
    CTG_ERR_RET(code);
  }

  tstrncpy(msg->dbFName, dbFName, sizeof(msg->dbFName));
  msg->pCtg = pCtg;
  msg->dbId = dbId;
  msg->dbInfo = dbInfo;

  op->data = msg;

  CTG_ERR_JRET(ctgEnqueue(pCtg, op, NULL));

  return TSDB_CODE_SUCCESS;

_return:

  freeVgInfo(dbInfo);
  CTG_RET(code);
}


int32_t ctgUpdateDbCfgEnqueue(SCatalog *pCtg, const char *dbFName, int64_t dbId, SDbCfgInfo *cfgInfo, bool syncOp) {
  int32_t             code = 0;
  SCtgCacheOperation *op = taosMemoryCalloc(1, sizeof(SCtgCacheOperation));
  if (NULL == op) {
    ctgError("malloc %d failed", (int32_t)sizeof(SCtgCacheOperation));
    CTG_ERR_RET(terrno);
  }

  op->opId = CTG_OP_UPDATE_DB_CFG;
  op->syncOp = syncOp;

  SCtgUpdateDbCfgMsg *msg = taosMemoryMalloc(sizeof(SCtgUpdateDbCfgMsg));
  if (NULL == msg) {
    ctgError("malloc %d failed", (int32_t)sizeof(SCtgUpdateDbCfgMsg));
    taosMemoryFree(op);
    freeDbCfgInfo(cfgInfo);
    CTG_ERR_RET(terrno);
  }

  char *p = strchr(dbFName, '.');
  if (p && IS_SYS_DBNAME(p + 1)) {
    dbFName = p + 1;
  }

  tstrncpy(msg->dbFName, dbFName, sizeof(msg->dbFName));
  msg->pCtg = pCtg;
  msg->dbId = dbId;
  msg->cfgInfo = cfgInfo;

  op->data = msg;

  CTG_ERR_JRET(ctgEnqueue(pCtg, op, NULL));

  return TSDB_CODE_SUCCESS;

_return:

  freeDbCfgInfo(cfgInfo);
  CTG_RET(code);
}


static int32_t ctgPutColumnRangeToTable(SCtgDBCache* dbCache, const char* tbName, const SCtgColumnRange* pRange) {
  if (NULL == dbCache || NULL == dbCache->tbCache || NULL == tbName || NULL == pRange) {
    return TSDB_CODE_CTG_INVALID_INPUT;
  }
  SCtgTbCache* pCache = taosHashGet(dbCache->tbCache, tbName, strlen(tbName));
  if (NULL == pCache) {
    SCtgTbCache bare = {0};
    int32_t    putCode = taosHashPut(dbCache->tbCache, tbName, strlen(tbName), &bare, sizeof(bare));
    if (putCode != 0 && !HASH_NODE_EXIST(putCode)) {
      return putCode;
    }
    pCache = taosHashGet(dbCache->tbCache, tbName, strlen(tbName));
    if (NULL == pCache) {
      return TSDB_CODE_CTG_INTERNAL_ERROR;
    }
  }

  int32_t code = TSDB_CODE_SUCCESS;
  CTG_LOCK(CTG_WRITE, &pCache->metaLock);
  if (NULL == pCache->pColumnRanges) {
    pCache->pColumnRanges = taosArrayInit(4, sizeof(SCtgColumnRange));
  }
  if (NULL == pCache->pColumnRanges) {
    code = terrno;
  } else {
    bool updated = false;
    int32_t num = (int32_t)taosArrayGetSize(pCache->pColumnRanges);
    for (int32_t i = 0; i < num; ++i) {
      SCtgColumnRange* pEntry = taosArrayGet(pCache->pColumnRanges, i);
      if (NULL != pEntry && 0 == taosStrcasecmp(pEntry->colName, pRange->colName)) {
        *pEntry = *pRange;
        updated = true;
        break;
      }
    }
    if (!updated && NULL == taosArrayPush(pCache->pColumnRanges, pRange)) {
      code = terrno;
    }
  }
  CTG_UNLOCK(CTG_WRITE, &pCache->metaLock);
  return code;
}

int32_t catalogGetCachedColumnRange(SCatalog* pCtg, const SName* pName, const char* colName,
                                    SCatalogColumnRange* pRange) {
  if (NULL == pCtg || NULL == pName || NULL == colName || NULL == pRange) {
    return TSDB_CODE_CTG_INVALID_INPUT;
  }
  memset(pRange, 0, sizeof(*pRange));

  char dbFName[TSDB_DB_FNAME_LEN] = {0};
  (void)tNameGetFullDbName(pName, dbFName);
  const char* tbName = tNameGetTableName(pName);

  SCtgDBCache* dbCache = NULL;
  CTG_ERR_RET(ctgAcquireDBCache(pCtg, dbFName, &dbCache));
  if (NULL == dbCache) {
    return TSDB_CODE_NOT_FOUND;
  }

  SCtgTbCache* pCache = taosHashAcquire(dbCache->tbCache, tbName, strlen(tbName));
  if (NULL == pCache) {
    ctgReleaseDBCache(pCtg, dbCache);
    return TSDB_CODE_NOT_FOUND;
  }

  int32_t code = TSDB_CODE_NOT_FOUND;
  CTG_LOCK(CTG_READ, &pCache->metaLock);
  if (NULL != pCache->pColumnRanges) {
    int32_t num = (int32_t)taosArrayGetSize(pCache->pColumnRanges);
    for (int32_t i = 0; i < num; ++i) {
      SCtgColumnRange* pEntry = taosArrayGet(pCache->pColumnRanges, i);
      if (NULL == pEntry || 0 != taosStrcasecmp(pEntry->colName, colName)) {
        continue;
      }
      pRange->have = pEntry->have;
      pRange->type = pEntry->type;
      pRange->colId = pEntry->colId;
      pRange->lo = pEntry->lo;
      pRange->hi = pEntry->hi;
      pRange->rows = pEntry->rows;
      pRange->distinct = pEntry->distinct;
      pRange->sampledAtMs = pEntry->sampledAtMs;
      pRange->expired = (taosGetTimestampMs() - pEntry->sampledAtMs) > CTG_COLUMN_RANGE_TTL_MS;
      code = TSDB_CODE_SUCCESS;
      break;
    }
  }
  CTG_UNLOCK(CTG_READ, &pCache->metaLock);

  taosHashRelease(dbCache->tbCache, pCache);
  ctgReleaseDBCache(pCtg, dbCache);
  return code;
}

int32_t catalogPutCachedColumnRange(SCatalog* pCtg, const SName* pName, const char* colName,
                                    const STableColumnRangeRsp* pRsp) {
  if (NULL == pCtg || NULL == pName || NULL == colName || NULL == pRsp) {
    return TSDB_CODE_CTG_INVALID_INPUT;
  }
  SCtgColumnRange entry = {
      .colId = pRsp->colId,
      .type = pRsp->type,
      .have = pRsp->have != 0,
      .lo = pRsp->lo,
      .hi = pRsp->hi,
      .rows = pRsp->rows,
      .distinct = pRsp->distinct,
      .sampledAtMs = taosGetTimestampMs(),
  };
  tstrncpy(entry.colName, colName, sizeof(entry.colName));

  char dbFName[TSDB_DB_FNAME_LEN] = {0};
  (void)tNameGetFullDbName(pName, dbFName);
  SCtgDBCache* dbCache = NULL;
  CTG_ERR_RET(ctgAcquireDBCache(pCtg, dbFName, &dbCache));
  if (NULL == dbCache) {
    return TSDB_CODE_NOT_FOUND;
  }
  int32_t code = ctgPutColumnRangeToTable(dbCache, tNameGetTableName(pName), &entry);
  ctgReleaseDBCache(pCtg, dbCache);
  return code;
}

static int32_t ctgUpdateTbMetaEnqueueImpl(SCatalog *pCtg, STableMetaOutput *output, bool syncOp, bool hasRange,
                                               const SCtgColumnRange *pRange) {
  int32_t             code = 0;
  SCtgCacheOperation *op = taosMemoryCalloc(1, sizeof(SCtgCacheOperation));
  if (NULL == op) {
    ctgError("malloc %d failed", (int32_t)sizeof(SCtgCacheOperation));
    CTG_ERR_RET(terrno);
  }

  op->opId = CTG_OP_UPDATE_TB_META;
  op->syncOp = syncOp;

  SCtgUpdateTbMetaMsg *msg = taosMemoryMalloc(sizeof(SCtgUpdateTbMetaMsg));
  if (NULL == msg) {
    ctgError("malloc %d failed", (int32_t)sizeof(SCtgUpdateTbMetaMsg));
    taosMemoryFree(op);
    CTG_ERR_JRET(terrno);
  }

  char *p = strchr(output->dbFName, '.');
  if (p && IS_SYS_DBNAME(p + 1)) {
    int32_t len = strlen(p + 1);
    TAOS_MEMMOVE(output->dbFName, p + 1, len >= TSDB_DB_FNAME_LEN ? TSDB_DB_FNAME_LEN - 1 : len);
  }

  msg->pCtg = pCtg;
  msg->pMeta = output;
  msg->hasRange = hasRange;
  if (hasRange && NULL != pRange) {
    msg->range = *pRange;
  }

  op->data = msg;

  CTG_ERR_JRET(ctgEnqueue(pCtg, op, NULL));

  return TSDB_CODE_SUCCESS;

_return:

  if (output) {
    taosMemoryFree(output->tbMeta);
    taosMemoryFree(output->vctbMeta);
    taosMemoryFree(output);
  }

  CTG_RET(code);
}

int32_t ctgUpdateTbMetaEnqueue(SCatalog *pCtg, STableMetaOutput *output, bool syncOp) {
  return ctgUpdateTbMetaEnqueueImpl(pCtg, output, syncOp, false, NULL);
}

int32_t ctgUpdateVgEpsetEnqueue(SCatalog *pCtg, char *dbFName, int32_t vgId, SEpSet *pEpSet) {
  int32_t             code = 0;
  SCtgCacheOperation *op = taosMemoryCalloc(1, sizeof(SCtgCacheOperation));
  if (NULL == op) {
    ctgError("malloc %d failed", (int32_t)sizeof(SCtgCacheOperation));
    CTG_ERR_RET(terrno);
  }

  op->opId = CTG_OP_UPDATE_VG_EPSET;

  SCtgUpdateEpsetMsg *msg = taosMemoryMalloc(sizeof(SCtgUpdateEpsetMsg));
  if (NULL == msg) {
    ctgError("malloc %d failed", (int32_t)sizeof(SCtgUpdateEpsetMsg));
    taosMemoryFree(op);
    CTG_ERR_RET(terrno);
  }

  msg->pCtg = pCtg;
  tstrncpy(msg->dbFName, dbFName, sizeof(msg->dbFName));
  msg->vgId = vgId;
  msg->epSet = *pEpSet;

  op->data = msg;

  CTG_ERR_JRET(ctgEnqueue(pCtg, op, NULL));

  return TSDB_CODE_SUCCESS;

_return:

  CTG_RET(code);
}

int32_t ctgUpdateUserEnqueue(SCatalog *pCtg, SGetUserAuthRsp *pAuth, bool syncOp) {
  int32_t             code = 0;
  bool                enqueued = false;
  SCtgCacheOperation *op = taosMemoryCalloc(1, sizeof(SCtgCacheOperation));
  if (NULL == op) {
    ctgError("malloc %d failed", (int32_t)sizeof(SCtgCacheOperation));
    CTG_ERR_JRET(terrno);
  }

  op->opId = CTG_OP_UPDATE_USER;
  op->syncOp = syncOp;

  SCtgUpdateUserMsg *msg = taosMemoryMalloc(sizeof(SCtgUpdateUserMsg));
  if (NULL == msg) {
    ctgError("malloc %d failed", (int32_t)sizeof(SCtgUpdateUserMsg));
    taosMemoryFree(op);
    CTG_ERR_JRET(terrno);
  }

  msg->pCtg = pCtg;
  msg->userAuth = *pAuth;

  op->data = msg;

  code = ctgEnqueue(pCtg, op, &enqueued);
  // Clear source pointers to transfer ownership after successful enqueue
  if (enqueued) {
    pAuth->objPrivs = NULL;
    pAuth->selectTbs = NULL;
    pAuth->insertTbs = NULL;
    pAuth->deleteTbs = NULL;
    pAuth->tokens = NULL;
    pAuth->ownedDbs = NULL;
  }

_return:
  if (!enqueued) {
    tFreeSGetUserAuthRsp(pAuth);
  }

  CTG_RET(code);
}

int32_t ctgUpdateTbIndexEnqueue(SCatalog *pCtg, STableIndex **pIndex, bool syncOp) {
  int32_t             code = 0;
  SCtgCacheOperation *op = taosMemoryCalloc(1, sizeof(SCtgCacheOperation));
  if (NULL == op) {
    ctgError("malloc %d failed", (int32_t)sizeof(SCtgCacheOperation));
    CTG_ERR_RET(terrno);
  }

  op->opId = CTG_OP_UPDATE_TB_INDEX;
  op->syncOp = syncOp;

  SCtgUpdateTbIndexMsg *msg = taosMemoryMalloc(sizeof(SCtgUpdateTbIndexMsg));
  if (NULL == msg) {
    ctgError("malloc %d failed", (int32_t)sizeof(SCtgUpdateTbIndexMsg));
    taosMemoryFree(op);
    CTG_ERR_JRET(terrno);
  }

  msg->pCtg = pCtg;
  msg->pIndex = *pIndex;

  op->data = msg;

  CTG_ERR_JRET(ctgEnqueue(pCtg, op, NULL));

  *pIndex = NULL;
  return TSDB_CODE_SUCCESS;

_return:

  taosArrayDestroyEx((*pIndex)->pIndex, tFreeSTableIndexInfo);
  taosMemoryFreeClear(*pIndex);

  CTG_RET(code);
}

int32_t ctgDropTbIndexEnqueue(SCatalog *pCtg, SName *pName, bool syncOp) {
  int32_t             code = 0;
  SCtgCacheOperation *op = taosMemoryCalloc(1, sizeof(SCtgCacheOperation));
  if (NULL == op) {
    ctgError("malloc %d failed", (int32_t)sizeof(SCtgCacheOperation));
    CTG_ERR_RET(terrno);
  }

  op->opId = CTG_OP_DROP_TB_INDEX;
  op->syncOp = syncOp;

  SCtgDropTbIndexMsg *msg = taosMemoryMalloc(sizeof(SCtgDropTbIndexMsg));
  if (NULL == msg) {
    ctgError("malloc %d failed", (int32_t)sizeof(SCtgDropTbIndexMsg));
    taosMemoryFree(op);
    CTG_ERR_RET(terrno);
  }

  msg->pCtg = pCtg;
  (void)tNameGetFullDbName(pName, msg->dbFName);
  tstrncpy(msg->tbName, pName->tname, sizeof(msg->tbName));

  op->data = msg;

  CTG_ERR_JRET(ctgEnqueue(pCtg, op, NULL));

  return TSDB_CODE_SUCCESS;

_return:

  CTG_RET(code);
}

int32_t ctgClearCacheEnqueue(SCatalog *pCtg, bool clearMeta, bool syncOp) {
  int32_t             code = 0;
  SCtgCacheOperation *op = taosMemoryCalloc(1, sizeof(SCtgCacheOperation));
  if (NULL == op) {
    ctgError("malloc %d failed", (int32_t)sizeof(SCtgCacheOperation));
    CTG_ERR_RET(terrno);
  }
  
  op->opId = CTG_OP_CLEAR_CACHE;
  op->syncOp = syncOp;
  op->unLocked = true;

  SCtgClearCacheMsg *msg = taosMemoryMalloc(sizeof(SCtgClearCacheMsg));
  if (NULL == msg) {
    ctgError("malloc %d failed", (int32_t)sizeof(SCtgClearCacheMsg));
    taosMemoryFree(op);
    CTG_ERR_RET(terrno);
  }

  msg->pCtg = pCtg;
  msg->clearMeta = clearMeta;
  op->data = msg;

  CTG_ERR_JRET(ctgEnqueue(pCtg, op, NULL));

  return TSDB_CODE_SUCCESS;

_return:

  CTG_RET(code);
}

int32_t ctgUpdateViewMetaEnqueue(SCatalog *pCtg, SViewMetaRsp *pRsp, bool syncOp) {
  int32_t             code = 0;
  SCtgCacheOperation *op = taosMemoryCalloc(1, sizeof(SCtgCacheOperation));
  if (NULL == op) {
    ctgError("malloc %d failed", (int32_t)sizeof(SCtgCacheOperation));
    CTG_ERR_RET(terrno);
  }

  op->opId = CTG_OP_UPDATE_VIEW_META;
  op->syncOp = syncOp;

  SCtgUpdateViewMetaMsg *msg = taosMemoryMalloc(sizeof(SCtgUpdateViewMetaMsg));
  if (NULL == msg) {
    ctgError("malloc %d failed", (int32_t)sizeof(SCtgUpdateViewMetaMsg));
    taosMemoryFree(op);
    CTG_ERR_JRET(terrno);
  }

  char *p = strchr(pRsp->dbFName, '.');
  if (p && IS_SYS_DBNAME(p + 1)) {
    int32_t len = strlen(p + 1);
    TAOS_MEMMOVE(pRsp->dbFName, p + 1, len >= TSDB_DB_FNAME_LEN ? TSDB_DB_FNAME_LEN - 1 : len);
  }

  msg->pCtg = pCtg;
  msg->pRsp = pRsp;

  op->data = msg;

  CTG_ERR_RET(ctgEnqueue(pCtg, op, NULL));

  return TSDB_CODE_SUCCESS;


_return:

  if (pRsp) {
    tFreeSViewMetaRsp(pRsp);
    taosMemoryFree(pRsp);
  }

  CTG_RET(code);  
}

int32_t ctgDropViewMetaEnqueue(SCatalog *pCtg, const char *dbFName, uint64_t dbId, const char *viewName, uint64_t viewId, bool syncOp) {
  int32_t             code = 0;
  SCtgCacheOperation *op = taosMemoryCalloc(1, sizeof(SCtgCacheOperation));
  if (NULL == op) {
    ctgError("malloc %d failed", (int32_t)sizeof(SCtgCacheOperation));
    CTG_ERR_RET(terrno);
  }

  op->opId = CTG_OP_DROP_VIEW_META;
  op->syncOp = syncOp;

  SCtgDropViewMetaMsg *msg = taosMemoryMalloc(sizeof(SCtgDropViewMetaMsg));
  if (NULL == msg) {
    ctgError("malloc %d failed", (int32_t)sizeof(SCtgDropViewMetaMsg));
    taosMemoryFree(op);
    CTG_ERR_RET(terrno);
  }

  msg->pCtg = pCtg;
  tstrncpy(msg->dbFName, dbFName, sizeof(msg->dbFName));
  tstrncpy(msg->viewName, viewName, sizeof(msg->viewName));
  msg->dbId = dbId;
  msg->viewId = viewId;

  op->data = msg;

  CTG_ERR_JRET(ctgEnqueue(pCtg, op, NULL));

  return TSDB_CODE_SUCCESS;

_return:

  CTG_RET(code);
}

int32_t ctgUpdateTbTSMAEnqueue(SCatalog *pCtg, STSMACache **pTsma, int32_t tsmaVersion, bool syncOp) {
  int32_t             code = 0;
  SCtgCacheOperation *op = taosMemoryCalloc(1, sizeof(SCtgCacheOperation));
  if (NULL == op) {
    ctgError("malloc %d failed", (int32_t)sizeof(SCtgCacheOperation));
    CTG_ERR_RET(terrno);
  }

  op->opId = CTG_OP_UPDATE_TB_TSMA;
  op->syncOp = syncOp;

  SCtgUpdateTbTSMAMsg *msg = taosMemoryMalloc(sizeof(SCtgUpdateTbTSMAMsg));
  if (NULL == msg) {
    ctgError("malloc %d failed", (int32_t)sizeof(SCtgUpdateTbTSMAMsg));
    taosMemoryFree(op);
    CTG_ERR_JRET(terrno);
  }

  msg->pCtg = pCtg;
  msg->pTsma = *pTsma;
  msg->dbTsmaVersion = tsmaVersion;
  msg->dbId = (*pTsma)->dbId;

  op->data = msg;

  CTG_ERR_JRET(ctgEnqueue(pCtg, op, NULL));

  *pTsma = NULL;
  return TSDB_CODE_SUCCESS;

_return:

  CTG_RET(code);
}

int32_t  ctgDropTbTSMAEnqueue(SCatalog* pCtg, const STSMACache* pTsma, bool syncOp) {
  int32_t code = 0;
  SCtgCacheOperation* op = taosMemoryCalloc(1, sizeof(SCtgCacheOperation));
  if (NULL == op) {
    ctgError("malloc %d failed", (int32_t)sizeof(SCtgCacheOperation));
    CTG_ERR_RET(terrno);
  }

  op->opId = CTG_OP_DROP_TB_TSMA;
  op->syncOp = syncOp;

  SCtgDropTbTSMAMsg* msg = taosMemoryCalloc(1, sizeof(SCtgDropTbTSMAMsg));
  if (!msg) {
    ctgError("malloc %d failed", (int32_t)sizeof(SCtgDropTbTSMAMsg));
    taosMemoryFree(op);
    CTG_ERR_JRET(terrno);
  }

  msg->pCtg = pCtg;
  msg->dbId = pTsma->dbId;
  msg->tbId = pTsma->suid;
  msg->tsmaId = pTsma->tsmaId;
  tstrncpy(msg->dbFName, pTsma->dbFName, TSDB_DB_FNAME_LEN);
  tstrncpy(msg->tbName, pTsma->tb, TSDB_TABLE_NAME_LEN);
  tstrncpy(msg->tsmaName, pTsma->name, TSDB_TABLE_NAME_LEN);

  op->data = msg;
  CTG_ERR_JRET(ctgEnqueue(pCtg, op, NULL));
  
  return TSDB_CODE_SUCCESS;
  
_return:

  CTG_RET(code);
}


static int32_t createDropAllTbTsmaCtgCacheOp(SCatalog* pCtg, const STSMACache* pCache, bool syncOp, SCtgCacheOperation** ppOp) {
  SCtgCacheOperation* pOp = taosMemoryCalloc(1, sizeof(SCtgCacheOperation));
  if (NULL == pOp) {
    ctgError("malloc %d failed", (int32_t)sizeof(SCtgCacheOperation));
    CTG_ERR_RET(terrno);
  }

  SCtgDropTbTSMAMsg* pMsg = taosMemoryCalloc(1, sizeof(SCtgDropTbTSMAMsg));
  if (NULL == pMsg) {
    ctgError("malloc %d failed", (int32_t)sizeof(SCtgDropTbTSMAMsg));
    taosMemoryFree(pOp);
    CTG_ERR_RET(terrno);
  }
  
  pOp->opId = CTG_OP_DROP_TB_TSMA;
  pOp->syncOp = syncOp;
  pMsg->pCtg = pCtg;
  pMsg->dbId = pCache->dbId;
  pMsg->tbId = pCache->suid;
  pMsg->tsmaId = pCache->tsmaId;
  pMsg->dropAllForTb = true;
  tstrncpy(pMsg->tsmaName, pCache->name, TSDB_TABLE_NAME_LEN);
  tstrncpy(pMsg->dbFName, pCache->dbFName, TSDB_DB_FNAME_LEN);
  tstrncpy(pMsg->tbName, pCache->tb, TSDB_TABLE_NAME_LEN);
  pOp->data = pMsg;

  *ppOp = pOp;
  
  return TSDB_CODE_SUCCESS;
}

int32_t ctgDropTSMAForTbEnqueue(SCatalog *pCtg, SName *pName, bool syncOp) {
  ctgDebug("drop tsma meta for tb: %s.%s", pName->dbname, pName->tname);
  
  int32_t             code = 0;
  bool                enqueued = false;
  SCtgDBCache        *pDbCache = NULL;
  SCtgCacheOperation *pOp = NULL;
  char                dbFName[TSDB_DB_FNAME_LEN];
  SCtgTSMACache      *pCtgCache = NULL;
  (void)tNameGetFullDbName(pName, dbFName);
  
  CTG_ERR_JRET(ctgAcquireDBCache(pCtg, dbFName, &pDbCache));
  if (NULL == pDbCache || !pDbCache->tsmaCache) {
    goto _return;
  }

  pCtgCache = taosHashAcquire(pDbCache->tsmaCache, pName->tname, strlen(pName->tname));
  if (!pCtgCache) {
    goto _return;
  }

  CTG_LOCK(CTG_READ, &pCtgCache->tsmaLock);
  if (!pCtgCache->pTsmas || pCtgCache->pTsmas->size == 0) {
    CTG_UNLOCK(CTG_READ, &pCtgCache->tsmaLock);
    goto _return;
  }
  
  STSMACache *pCache = taosArrayGetP(pCtgCache->pTsmas, 0);
  if (NULL == pCache) {
    ctgError("fail to get the 0th STSMACache, total:%d", (int32_t)pCtgCache->pTsmas->size);
    code = TSDB_CODE_CTG_INTERNAL_ERROR;
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = createDropAllTbTsmaCtgCacheOp(pCtg, pCache, syncOp, &pOp);
  }
  CTG_UNLOCK(CTG_READ, &pCtgCache->tsmaLock);
  taosHashRelease(pDbCache->tsmaCache, pCtgCache);
  pCtgCache = NULL;
  ctgReleaseDBCache(pCtg, pDbCache);
  pDbCache = NULL;

  CTG_ERR_JRET(code);
  
  code = ctgEnqueue(pCtg, pOp, &enqueued);
  if (enqueued) {
    pOp = NULL;
  }
  CTG_ERR_JRET(code);
  
  return TSDB_CODE_SUCCESS;

_return:

  if (pCtgCache) {
    taosHashRelease(pDbCache->tsmaCache, pCtgCache);
  }
  if (pDbCache) {
    ctgReleaseDBCache(pCtg, pDbCache);
  }
  if (pOp) {
#if defined(BUILD_TEST)
    ++g_ctgTestDropTsmaForTbCallerCleanupCount;
#endif
    taosMemoryFree(pOp->data);
    pOp->data = NULL;
    taosMemoryFree(pOp);
    pOp = NULL;
  }
  
  CTG_RET(code);
}

int32_t ctgUpdateDbTsmaVersionEnqueue(SCatalog* pCtg, int32_t tsmaVersion, const char* dbFName, int64_t dbId, bool syncOp) {
  int32_t             code = 0;
  SCtgCacheOperation *op = taosMemoryCalloc(1, sizeof(SCtgCacheOperation));
  if (NULL == op) {
    ctgError("malloc %d failed", (int32_t)sizeof(SCtgCacheOperation));
    CTG_ERR_RET(terrno);
  }

  op->opId = CTG_OP_UPDATE_DB_TSMA_VERSION;
  op->syncOp = syncOp;

  SCtgUpdateTbTSMAMsg *msg = taosMemoryMalloc(sizeof(SCtgUpdateTbTSMAMsg));
  if (NULL == msg) {
    ctgError("malloc %d failed", (int32_t)sizeof(SCtgUpdateTbTSMAMsg));
    taosMemoryFree(op);
    CTG_ERR_JRET(terrno);
  }

  msg->pCtg = pCtg;
  msg->pTsma = NULL;
  msg->dbTsmaVersion = tsmaVersion;
  msg->dbId = dbId;
  memcpy(msg->dbFName, dbFName, TSDB_DB_FNAME_LEN);

  op->data = msg;

  CTG_ERR_JRET(ctgEnqueue(pCtg, op, NULL));

  return TSDB_CODE_SUCCESS;

_return:

  CTG_RET(code);
}


int32_t ctgAddNewDBCache(SCatalog *pCtg, const char *dbFName, uint64_t dbId) {
  int32_t code = 0;

  SCtgDBCache newDBCache = {0};
  newDBCache.dbId = dbId;

  newDBCache.tbCache = taosHashInit(gCtgMgmt.cfg.maxTblCacheNum, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY),
                                    true, HASH_ENTRY_LOCK);
  if (NULL == newDBCache.tbCache) {
    ctgError("taosHashInit %d tbCache failed", gCtgMgmt.cfg.maxTblCacheNum);
    CTG_ERR_RET(terrno);
  }

  newDBCache.stbCache = taosHashInit(gCtgMgmt.cfg.maxTblCacheNum, taosGetDefaultHashFunction(TSDB_DATA_TYPE_UBIGINT),
                                     true, HASH_ENTRY_LOCK);
  if (NULL == newDBCache.stbCache) {
    ctgError("taosHashInit %d stbCache failed", gCtgMgmt.cfg.maxTblCacheNum);
    CTG_ERR_JRET(terrno);
  }

  newDBCache.viewCache = taosHashInit(gCtgMgmt.cfg.maxViewCacheNum, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY),
                                    true, HASH_ENTRY_LOCK);
  if (NULL == newDBCache.viewCache) {
    ctgError("taosHashInit %d viewCache failed", gCtgMgmt.cfg.maxViewCacheNum);
    CTG_ERR_RET(terrno);
  }

  newDBCache.tsmaCache = taosHashInit(gCtgMgmt.cfg.maxTSMACacheNum, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY),
                                      true, HASH_ENTRY_LOCK);
  if (!newDBCache.tsmaCache) {
    ctgError("taosHashInit %d tsmaCache failed", gCtgMgmt.cfg.maxTSMACacheNum);
    CTG_ERR_RET(terrno);
  }

  code = taosHashPut(pCtg->dbCache, dbFName, strlen(dbFName), &newDBCache, sizeof(SCtgDBCache));
  if (code) {
    if (HASH_NODE_EXIST(code)) {
      ctgDebug("db:%s, db already in cache", dbFName);
      goto _return;
    }

    ctgError("db:%s, taosHashPut db to cache failed", dbFName);
    CTG_ERR_JRET(terrno);
  }

  CTG_CACHE_NUM_INC(CTG_CI_DB, 1);

  SDbCacheInfo dbCacheInfo = {.dbId = newDBCache.dbId, .vgVersion = -1, .stateTs = 0, .cfgVersion = -1, .tsmaVersion = -1};
  tstrncpy(dbCacheInfo.dbFName, dbFName, sizeof(dbCacheInfo.dbFName));

  ctgDebug("db:%s, db added to cache, dbId:0x%" PRIx64, dbFName, dbId);

  if (!IS_SYS_DBNAME(dbFName)) {
    CTG_ERR_RET(ctgMetaRentAdd(&pCtg->dbRent, &dbCacheInfo, dbId, sizeof(SDbCacheInfo)));

    ctgDebug("db:%s, db added to rent, vgVersion:%d, dbId:0x%" PRIx64, dbFName, dbCacheInfo.vgVersion, dbId);
  }

  return TSDB_CODE_SUCCESS;

_return:

  ctgFreeDbCache(&newDBCache);

  CTG_RET(code);
}

int32_t ctgRemoveDBFromCache(SCatalog *pCtg, SCtgDBCache *dbCache, const char *dbFName) {
  uint64_t dbId = dbCache->dbId;

  ctgInfo("db:%s, start to remove db from cache, dbId:0x%" PRIx64, dbFName, dbCache->dbId);

  CTG_LOCK(CTG_WRITE, &dbCache->dbLock);

  atomic_store_8(&dbCache->deleted, 1);
  ctgRemoveStbRent(pCtg, dbCache);
  ctgRemoveViewRent(pCtg, dbCache);
  ctgRemoveTSMARent(pCtg, dbCache);
  ctgFreeDbCache(dbCache);

  CTG_UNLOCK(CTG_WRITE, &dbCache->dbLock);

  CTG_ERR_RET(ctgMetaRentRemove(&pCtg->dbRent, dbId, ctgDbCacheInfoSortCompare, ctgDbCacheInfoSearchCompare));
  ctgDebug("db:%s, db removed from rent, dbId:0x%" PRIx64, dbFName, dbId);

  if (taosHashRemove(pCtg->dbCache, dbFName, strlen(dbFName))) {
    ctgInfo("db:%s, taosHashRemove from dbCache failed, may be removed", dbFName);
    CTG_ERR_RET(TSDB_CODE_CTG_DB_DROPPED);
  }

  CTG_CACHE_NUM_DEC(CTG_CI_DB, 1);
  ctgInfo("db:%s, db removed from cache, dbId:0x%" PRIx64, dbFName, dbId);

  return TSDB_CODE_SUCCESS;
}

int32_t ctgGetAddDBCache(SCatalog *pCtg, const char *dbFName, uint64_t dbId, SCtgDBCache **pCache) {
  int32_t      code = 0;
  SCtgDBCache *dbCache = NULL;
  CTG_ERR_RET(ctgGetDBCache(pCtg, dbFName, &dbCache));

  if (dbCache) {
    // TODO OPEN IT
#if 0    
    if (dbCache->dbId == dbId) {
      *pCache = dbCache;
      return TSDB_CODE_SUCCESS;
    }
#else
    if (0 == dbId) {
      *pCache = dbCache;
      return TSDB_CODE_SUCCESS;
    }

    if (dbId && (dbCache->dbId == 0)) {
      dbCache->dbId = dbId;
      *pCache = dbCache;
      return TSDB_CODE_SUCCESS;
    }

    if (dbCache->dbId == dbId) {
      *pCache = dbCache;
      return TSDB_CODE_SUCCESS;
    }
#endif
    CTG_ERR_RET(ctgRemoveDBFromCache(pCtg, dbCache, dbFName));
  }

  CTG_ERR_RET(ctgAddNewDBCache(pCtg, dbFName, dbId));

  CTG_ERR_RET(ctgGetDBCache(pCtg, dbFName, &dbCache));

  *pCache = dbCache;

  return TSDB_CODE_SUCCESS;
}

int32_t ctgWriteTbMetaToCache(SCatalog *pCtg, SCtgDBCache *dbCache, char *dbFName, uint64_t dbId, char *tbName,
                              STableMeta *meta) {
  if (NULL == dbCache->tbCache || NULL == dbCache->stbCache) {
    queryFreeTableMeta(meta);
    ctgError("db is dropping, dbId:0x%" PRIx64, dbCache->dbId);
    CTG_ERR_RET(TSDB_CODE_CTG_DB_DROPPED);
  }

  bool         isStb = meta->tableType == TSDB_SUPER_TABLE;
  SCtgTbCache *pCache = taosHashGet(dbCache->tbCache, tbName, strlen(tbName));
  STableMeta  *orig = (pCache ? pCache->pMeta : NULL);
  int8_t       origType = 0;
  int32_t      origSver = 0;
  int32_t      origTver = 0;

  if (orig) {
    origType = orig->tableType;
    // SCTableMeta (child) and SVCTableMeta (virtual child) are smaller than STableMeta
    // and do not contain sversion/tversion fields  -  reading them would overflow.
    if (origType != TSDB_CHILD_TABLE && origType != TSDB_VIRTUAL_CHILD_TABLE) {
      origSver = orig->sversion;
      origTver = orig->tversion;
    }

    if (origType == meta->tableType && orig->uid == meta->uid &&
        (origType == TSDB_CHILD_TABLE ||
         (origType == TSDB_VIRTUAL_CHILD_TABLE && orig->rversion >= meta->rversion) ||
         (orig->sversion >= meta->sversion && orig->tversion >= meta->tversion && orig->rversion >= meta->rversion))) {
      queryFreeTableMeta(meta);
      ctgDebug("ignore table %s meta update", tbName);
      return TSDB_CODE_SUCCESS;
    }

    if (origType == TSDB_SUPER_TABLE) {
      char *stbName = taosHashGet(dbCache->stbCache, &orig->suid, sizeof(orig->suid));
      if (stbName) {
        uint64_t metaSize = strlen(stbName) + 1 + sizeof(orig->suid);
        if (taosHashRemove(dbCache->stbCache, &orig->suid, sizeof(orig->suid))) {
          ctgError("stb does not exist in stbCache, db:%s, stb:%s, suid:0x%" PRIx64, dbFName, tbName, orig->suid);
        } else {
          ctgDebug("stb removed from stbCache, db:%s, stb:%s, suid:0x%" PRIx64, dbFName, tbName, orig->suid);
          (void)atomic_sub_fetch_64(&dbCache->dbCacheSize, metaSize);
        }
      }
    }
  }

  if (NULL == pCache) {
    SCtgTbCache cache = {0};
    cache.pMeta = meta;
    if (taosHashPut(dbCache->tbCache, tbName, strlen(tbName), &cache, sizeof(SCtgTbCache)) != 0) {
      ctgError("taosHashPut new tbCache failed, db:%s, tbName:%s, tbType:%d", dbFName, tbName, meta->tableType);
      queryFreeTableMeta(meta);
      CTG_ERR_RET(terrno);
    }

    (void)atomic_add_fetch_64(&dbCache->dbCacheSize, strlen(tbName) + sizeof(SCtgTbCache) + ctgGetTbMetaCacheSize(meta));

    pCache = taosHashGet(dbCache->tbCache, tbName, strlen(tbName));
    if (NULL == pCache) {
      CTG_ERR_RET(TSDB_CODE_CTG_INTERNAL_ERROR);
    }
  } else {
    CTG_LOCK(CTG_WRITE, &pCache->metaLock);
    if (orig) {
      CTG_META_NUM_DEC(origType);
    }

    (void)atomic_add_fetch_64(&dbCache->dbCacheSize, ctgGetTbMetaCacheSize(meta) - ctgGetTbMetaCacheSize(pCache->pMeta));

    queryFreeTableMeta(pCache->pMeta);
    pCache->pMeta = meta;
    
    CTG_UNLOCK(CTG_WRITE, &pCache->metaLock);
  }

  CTG_META_NUM_INC(pCache->pMeta->tableType);

  ctgDebug("tb:%s, tbmeta updated to cache, db:%s, tbType:%d", tbName, dbFName, meta->tableType);
  ctgdShowTableMeta(pCtg, tbName, meta);

  if (!isStb) {
    return TSDB_CODE_SUCCESS;
  }

  // When stb schema changes, invalidate cached virtual children whose colRef/tagRef
  // references stale column IDs. This follows the same pattern as 3.0's proactive
  // cache invalidation: detect staleness at the source (stb update), not at query time.
  if (origType == TSDB_SUPER_TABLE &&
      (origSver != meta->sversion || origTver != meta->tversion)) {
    ctgDebug("stb:%s schema changed (sver %d->%d, tver %d->%d), invalidating virtual children, db:%s",
             tbName, origSver, meta->sversion, origTver, meta->tversion, dbFName);

    // Pass 1: collect virtual child names to invalidate
    SArray *staleVctbs = taosArrayInit(4, TSDB_TABLE_NAME_LEN);
    if (staleVctbs == NULL) {
      ctgError("taosArrayInit failed for staleVctbs, db:%s", dbFName);
      CTG_ERR_RET(terrno);
    }
    {
      SCtgTbCache *pIter = taosHashIterate(dbCache->tbCache, NULL);
      while (pIter) {
        if (pIter->pMeta && pIter->pMeta->tableType == TSDB_VIRTUAL_CHILD_TABLE &&
            pIter->pMeta->suid == meta->suid) {
          size_t  len = 0;
          char   *key = taosHashGetKey(pIter, &len);
          char    name[TSDB_TABLE_NAME_LEN] = {0};
          int32_t copyLen = TMIN((int32_t)len, TSDB_TABLE_NAME_LEN - 1);
          TAOS_MEMCPY(name, key, copyLen);

          void *p = taosArrayPush(staleVctbs, name);
          if (p == NULL) {
            ctgError("taosArrayPush failed for staleVctbs, db:%s", dbFName);
            taosArrayDestroy(staleVctbs);
            CTG_ERR_RET(terrno);
          }
        }
        pIter = taosHashIterate(dbCache->tbCache, pIter);
      }

      // Pass 2: remove collected entries outside iteration
      int32_t num = taosArrayGetSize(staleVctbs);
      for (int32_t i = 0; i < num; ++i) {
        char        *vctbName = taosArrayGet(staleVctbs, i);
        SCtgTbCache *pTb = taosHashGet(dbCache->tbCache, vctbName, strlen(vctbName));
        if (pTb) {
          ctgDebug("invalidate stale virtual child:%s, db:%s, suid:0x%" PRIx64, vctbName, dbFName, meta->suid);
          int64_t cacheSize = strlen(vctbName) + sizeof(SCtgTbCache) +
                              ctgGetTbMetaCacheSize(pTb->pMeta) + ctgGetTbIndexCacheSize(pTb->pIndex);
          ctgFreeTbCacheImpl(pTb, true);
          TAOS_UNUSED(taosHashRemove(dbCache->tbCache, vctbName, strlen(vctbName)));
          (void)atomic_sub_fetch_64(&dbCache->dbCacheSize, cacheSize);
          CTG_META_NUM_DEC(TSDB_VIRTUAL_CHILD_TABLE);
        }
      }
      taosArrayDestroy(staleVctbs);
    }
  }

  if (taosHashPut(dbCache->stbCache, &meta->suid, sizeof(meta->suid), tbName, strlen(tbName) + 1) != 0) {
    ctgError("taosHashPut to stable cache failed, suid:0x%" PRIx64, meta->suid);
    CTG_ERR_RET(terrno);
  }

  (void)atomic_add_fetch_64(&dbCache->dbCacheSize, sizeof(meta->suid) + strlen(tbName) + 1);

  ctgDebug("stb:0x%" PRIx64 ", updated to cache, db:%s, tbName:%s, tbType:%d", meta->suid, dbFName, tbName,
           meta->tableType);

  CTG_ERR_RET(ctgUpdateRentStbVersion(pCtg, dbFName, tbName, dbId, meta->suid, pCache));

  return TSDB_CODE_SUCCESS;
}

int32_t ctgWriteTbIndexToCache(SCatalog *pCtg, SCtgDBCache *dbCache, char *dbFName, char *tbName, STableIndex **index) {
  if (NULL == dbCache->tbCache) {
    ctgFreeSTableIndex(*index);
    taosMemoryFreeClear(*index);
    ctgError("db is dropping, dbId:0x%" PRIx64, dbCache->dbId);
    CTG_ERR_RET(TSDB_CODE_CTG_DB_DROPPED);
  }

  STableIndex *pIndex = *index;
  uint64_t     suid = pIndex->suid;
  SCtgTbCache *pCache = taosHashGet(dbCache->tbCache, tbName, strlen(tbName));
  if (NULL == pCache) {
    SCtgTbCache cache = {0};
    cache.pIndex = pIndex;

    if (taosHashPut(dbCache->tbCache, tbName, strlen(tbName), &cache, sizeof(cache)) != 0) {
      ctgFreeSTableIndex(*index);
      taosMemoryFreeClear(*index);
      ctgError("taosHashPut new tbCache failed, tbName:%s", tbName);
      CTG_ERR_RET(terrno);
    }

    (void)atomic_add_fetch_64(&dbCache->dbCacheSize, strlen(tbName) + sizeof(SCtgTbCache) + ctgGetTbIndexCacheSize(pIndex));

    CTG_DB_NUM_INC(CTG_CI_TBL_SMA);

    *index = NULL;
    ctgDebug("table %s index updated to cache, ver:%d, num:%d", tbName, pIndex->version,
             (int32_t)taosArrayGetSize(pIndex->pIndex));

    if (suid) {
      CTG_ERR_RET(ctgUpdateRentStbVersion(pCtg, dbFName, tbName, dbCache->dbId, pIndex->suid, &cache));
    }

    return TSDB_CODE_SUCCESS;
  }

  CTG_LOCK(CTG_WRITE, &pCache->indexLock);

  if (pCache->pIndex) {
    (void)atomic_sub_fetch_64(&dbCache->dbCacheSize, ctgGetTbIndexCacheSize(pCache->pIndex));
    if (0 == suid) {
      suid = pCache->pIndex->suid;
    }
    taosArrayDestroyEx(pCache->pIndex->pIndex, tFreeSTableIndexInfo);
    taosMemoryFreeClear(pCache->pIndex);
  }

  pCache->pIndex = pIndex;
  CTG_UNLOCK(CTG_WRITE, &pCache->indexLock);

  (void)atomic_add_fetch_64(&dbCache->dbCacheSize, ctgGetTbIndexCacheSize(pIndex));

  *index = NULL;

  ctgDebug("table %s index updated to cache, ver:%d, num:%d", tbName, pIndex->version,
           (int32_t)taosArrayGetSize(pIndex->pIndex));

  if (suid) {
    CTG_ERR_RET(ctgUpdateRentStbVersion(pCtg, dbFName, tbName, dbCache->dbId, suid, pCache));
  }

  return TSDB_CODE_SUCCESS;
}

int32_t ctgWriteViewMetaToCache(SCatalog *pCtg, SCtgDBCache *dbCache, char *dbFName, char *viewName, SViewMeta *pMeta) {
  int32_t code = TSDB_CODE_SUCCESS;
  if (NULL == dbCache->viewCache) {
    ctgWarn("db is dropping, dbId:0x%" PRIx64, dbCache->dbId);
    CTG_ERR_JRET(TSDB_CODE_CTG_DB_DROPPED);
  }

  SCtgViewCache *pCache = taosHashGet(dbCache->viewCache, viewName, strlen(viewName));
  if (NULL == pCache) {
    SCtgViewCache cache = {0};
    cache.pMeta = pMeta;

    if (taosHashPut(dbCache->viewCache, viewName, strlen(viewName), &cache, sizeof(cache)) != 0) {
      ctgError("taosHashPut new tbCache failed, viewName:%s", viewName);
      CTG_ERR_JRET(terrno);
    }

    (void)atomic_add_fetch_64(&dbCache->dbCacheSize, strlen(viewName) + sizeof(SCtgViewCache) + ctgGetViewMetaCacheSize(pMeta));

    CTG_DB_NUM_INC(CTG_CI_VIEW);

    ctgDebug("new view meta updated to cache, view:%s, id:%" PRIu64 ", ver:%d, effectiveUser:%s, querySQL:%s", 
      viewName, pMeta->viewId, pMeta->version, pMeta->createUser, pMeta->querySql);

    CTG_ERR_RET(ctgUpdateRentViewVersion(pCtg, dbFName, viewName, dbCache->dbId, pMeta->viewId, &cache));

    return TSDB_CODE_SUCCESS;
  }

  uint64_t oldViewId = 0;
  int32_t  oldVersion = 0;

  CTG_LOCK(CTG_WRITE, &pCache->viewLock);

  if (pCache->pMeta) {
    oldViewId = pCache->pMeta->viewId;
    oldVersion = pCache->pMeta->version;

    // Reject stale updates: an older (or equal) version must not overwrite newer cached
    // metadata. View versions are monotonic per view name (CREATE OR REPLACE bumps the
    // version), so this also rejects an out-of-order response that still carries a
    // replaced instance (old viewId). A genuinely recreated view is installed only
    // after the old entry has been evicted (drop/heartbeat removal).
    if (pMeta->version <= oldVersion) {
      CTG_UNLOCK(CTG_WRITE, &pCache->viewLock);
      ctgDebug("ignore stale view meta update, view:%s, cached id:%" PRIu64 ", ver:%d, incoming id:%" PRIu64
               ", ver:%d",
               viewName, oldViewId, oldVersion, pMeta->viewId, pMeta->version);
      goto _return;
    }

    (void)atomic_sub_fetch_64(&dbCache->dbCacheSize, ctgGetViewMetaCacheSize(pCache->pMeta));
    ctgFreeSViewMeta(pCache->pMeta);
    taosMemoryFree(pCache->pMeta);
  }

  pCache->pMeta = pMeta;
  CTG_UNLOCK(CTG_WRITE, &pCache->viewLock);

  (void)atomic_add_fetch_64(&dbCache->dbCacheSize, ctgGetViewMetaCacheSize(pMeta));

  ctgDebug("view meta updated to cache, view:%s, id:%" PRIu64 ", ver:%d, effectiveUser:%s, querySQL:%s",
    viewName, pMeta->viewId, pMeta->version, pMeta->createUser, pMeta->querySql);

  // A replaced view has a new viewId; drop the rent entry of the old instance so it is
  // no longer reported in heartbeats.
  if (0 != oldViewId && oldViewId != pMeta->viewId) {
    int32_t rmCode = ctgMetaRentRemove(&pCtg->viewRent, (int64_t)oldViewId, ctgViewVersionSortCompare,
                                       ctgViewVersionSearchCompare);
    ctgDebug("view:%s, old viewId removed from rent, oldId:%" PRIu64 ", newId:%" PRIu64 ", code:0x%x", viewName,
             oldViewId, pMeta->viewId, rmCode);
  }

  CTG_ERR_RET(ctgUpdateRentViewVersion(pCtg, dbFName, viewName, dbCache->dbId, pMeta->viewId, pCache));

  pMeta = NULL;

_return:

  if (pMeta) {
    ctgFreeSViewMeta(pMeta);
    taosMemoryFree(pMeta);
  }

  CTG_RET(code);
}

int32_t ctgUpdateTbMetaToCache(SCatalog *pCtg, STableMetaOutput *pOut, bool syncReq) {
  STableMetaOutput *pOutput = NULL;
  int32_t           code = 0;

  CTG_ERR_RET(ctgCloneMetaOutput(pOut, &pOutput));
  code = ctgUpdateTbMetaEnqueue(pCtg, pOutput, syncReq);
  pOutput = NULL;
  CTG_ERR_JRET(code);

  return TSDB_CODE_SUCCESS;

_return:

  ctgFreeSTableMetaOutput(pOutput);
  CTG_RET(code);
}

int32_t ctgUpdateViewMetaToCache(SCatalog *pCtg, SViewMetaRsp *pRsp, bool syncReq) {
  CTG_RET(ctgUpdateViewMetaEnqueue(pCtg, pRsp, syncReq));
}


void ctgClearAllHandles(void) {
  SCatalog *pCtg = NULL;

  void *pIter = taosHashIterate(gCtgMgmt.pCluster, NULL);
  while (pIter) {
    pCtg = *(SCatalog **)pIter;

    if (pCtg) {
      ctgClearHandle(pCtg, true);
    }

    pIter = taosHashIterate(gCtgMgmt.pCluster, pIter);
  }
}

void ctgFreeAllHandles(void) {
  SCatalog *pCtg = NULL;

  void *pIter = taosHashIterate(gCtgMgmt.pCluster, NULL);
  while (pIter) {
    pCtg = *(SCatalog **)pIter;

    if (pCtg) {
      ctgFreeHandle(pCtg);
    }

    pIter = taosHashIterate(gCtgMgmt.pCluster, pIter);
  }

  taosHashClear(gCtgMgmt.pCluster);
}

int32_t ctgVgInfoIdCompId(void const *lp, void const *rp) {
  int32_t     *key = (int32_t *)lp;
  SVgroupInfo *pVg = (SVgroupInfo *)rp;

  if (*key < pVg->vgId) {
    return -1;
  } else if (*key > pVg->vgId) {
    return 1;
  }

  return 0;
}




int32_t ctgWriteTbTSMAToCache(SCatalog *pCtg, SCtgDBCache *dbCache, char *dbFName, char *tbName,
                              STSMACache **ppTsmaCache) {
  if (NULL == dbCache->tsmaCache) {
    ctgError("db is dropping, dbId:0x%" PRIx64, dbCache->dbId);
    CTG_ERR_RET(TSDB_CODE_CTG_DB_DROPPED);
  }

  STSMACache *pTsmaCache = *ppTsmaCache;
  int32_t     code = TSDB_CODE_SUCCESS;

  SCtgTSMACache* pCache = taosHashGet(dbCache->tsmaCache, tbName, strlen(tbName));
  if (!pCache) {
    SCtgTSMACache cache = {0};
    cache.pTsmas = taosArrayInit(4, sizeof(POINTER_BYTES));
    if (NULL == cache.pTsmas) {
      CTG_ERR_JRET(terrno);
    }
    
    if (NULL == taosArrayPush(cache.pTsmas, &pTsmaCache)) {
      CTG_ERR_JRET(terrno);
    }
    
    if (taosHashPut(dbCache->tsmaCache, tbName, strlen(tbName), &cache, sizeof(cache))) {
      ctgError("tb:%s.%s, taosHashPut new tsmacache for tb failed", dbFName, tbName);
      CTG_ERR_JRET(terrno);
    }
    
    (void)atomic_add_fetch_64(&dbCache->dbCacheSize, strlen(tbName) + sizeof(STSMACache) + ctgGetTbTSMACacheSize(pTsmaCache));
    
    CTG_DB_NUM_INC(CTG_CI_TBL_TSMA);
    ctgDebug("tb:%s, tsma updated to cache, name:%s", tbName, pTsmaCache->name);
    
    CTG_ERR_JRET(ctgUpdateRentTSMAVersion(pCtg, dbFName, pTsmaCache));
    *ppTsmaCache = NULL;
    
    goto _return;
  }

  CTG_LOCK(CTG_WRITE, &pCache->tsmaLock);

  if (pCache->pTsmas) {
    uint64_t cacheSize = 0;
    for (int32_t i = 0; i < pCache->pTsmas->size; ++i) {
      STableTSMAInfo* pInfo = taosArrayGetP(pCache->pTsmas, i);
      if (NULL == pInfo) {
        ctgError("fail to get the %dth STableTSMAInfo, total:%d", i, (int32_t)pCache->pTsmas->size);
        CTG_ERR_RET(TSDB_CODE_CTG_INTERNAL_ERROR);
      }
      
      if (pInfo->tsmaId == pTsmaCache->tsmaId) {
        ctgDebug("tsma:%s, removed from cache, history from %d to %d, reqTs from %" PRId64 " to %" PRId64
                 "rspTs from %" PRId64 " to %" PRId64 " delay from %" PRId64 " to %" PRId64,
                 pInfo->name, pInfo->fillHistoryFinished, pTsmaCache->fillHistoryFinished, pInfo->reqTs,
                 pTsmaCache->reqTs, pInfo->rspTs, pTsmaCache->rspTs, pInfo->delayDuration, pTsmaCache->delayDuration);
                 
        cacheSize = ctgGetTbTSMACacheSize(pInfo);
        taosArrayRemove(pCache->pTsmas, i);
        (void)atomic_sub_fetch_64(&dbCache->dbCacheSize, cacheSize);
        
        tFreeTableTSMAInfo(pInfo);
        taosMemoryFreeClear(pInfo);
        
        break;
      }
    }
  } else {
    pCache->pTsmas = taosArrayInit(4, sizeof(POINTER_BYTES));
    if (!pCache->pTsmas) {
      CTG_UNLOCK(CTG_WRITE, &pCache->tsmaLock);
      CTG_ERR_JRET(terrno);
    }
  }
  
  // push the new cache
  if (NULL == taosArrayPush(pCache->pTsmas, &pTsmaCache)) {
    code = terrno;
  } else {
    *ppTsmaCache = NULL;

    (void)atomic_add_fetch_64(&dbCache->dbCacheSize, ctgGetTbTSMACacheSize(pTsmaCache));
    
    CTG_ERR_RET(ctgUpdateRentTSMAVersion(pCtg, dbFName, pTsmaCache));

    ctgDebug("tb:%s, tsma updated to cache, tsma:%s", tbName, pTsmaCache->name);
  }

  CTG_UNLOCK(CTG_WRITE, &pCache->tsmaLock);
  
_return:

  CTG_RET(code);
}


int32_t ctgOpUpdateVgroup(SCtgCacheOperation *operation) {
  int32_t          code = 0;
  SCtgUpdateVgMsg *msg = operation->data;
  SDBVgInfo       *dbInfo = msg->dbInfo;
  char            *dbFName = msg->dbFName;
  SCatalog        *pCtg = msg->pCtg;

  if (pCtg->stopUpdate || NULL == dbInfo->vgHash) {
    goto _return;
  }

  if (dbInfo->vgVersion < 0 || (taosHashGetSize(dbInfo->vgHash) <= 0 && !IS_SYS_DBNAME(dbFName))) {
    ctgDebug("invalid db vgInfo, db:%s, vgHash:%p, vgVersion:%d, vgHashSize:%d", dbFName, dbInfo->vgHash,
             dbInfo->vgVersion, taosHashGetSize(dbInfo->vgHash));
    CTG_ERR_JRET(TSDB_CODE_APP_ERROR);
  }

  bool         newAdded = false;
  SDbCacheInfo dbCacheInfo = {
      .dbId = msg->dbId, .vgVersion = dbInfo->vgVersion, .cfgVersion = -1, .numOfTable = dbInfo->numOfTable, .stateTs = dbInfo->stateTs, .tsmaVersion = -1};

  SCtgDBCache *dbCache = NULL;
  CTG_ERR_JRET(ctgGetAddDBCache(msg->pCtg, dbFName, msg->dbId, &dbCache));
  if (NULL == dbCache) {
    ctgInfo("conflict db update, ignore this update, db:%s, dbId:0x%" PRIx64, dbFName, msg->dbId);
    CTG_ERR_JRET(TSDB_CODE_CTG_INTERNAL_ERROR);
  }

  SCtgVgCache *vgCache = &dbCache->vgCache;
  
  CTG_ERR_JRET(ctgWLockVgInfo(msg->pCtg, dbCache));

  if (vgCache->vgInfo) {
    SDBVgInfo *vgInfo = vgCache->vgInfo;

    if (dbInfo->vgVersion < vgInfo->vgVersion) {
      ctgDebug("db updateVgroup is ignored, db:%s, vgVer:%d, curVer:%d", dbFName, dbInfo->vgVersion,
               vgInfo->vgVersion);
      ctgWUnlockVgInfo(dbCache);

      goto _return;
    }

    if (dbInfo->vgVersion == vgInfo->vgVersion && dbInfo->numOfTable == vgInfo->numOfTable &&
        dbInfo->stateTs == vgInfo->stateTs) {
      ctgDebug("no new db vgroup update info, db:%s, vgVer:%d, numOfTable:%d, stateTs:%" PRId64, dbFName,
               dbInfo->vgVersion, dbInfo->numOfTable, dbInfo->stateTs);
      ctgWUnlockVgInfo(dbCache);

      goto _return;
    }

    uint64_t groupCacheSize = ctgGetDbVgroupCacheSize(vgCache->vgInfo);
    ctgDebug("sub dbGroupCacheSize %" PRIu64 " from db, db:%s", groupCacheSize, dbFName);

    (void)atomic_sub_fetch_64(&dbCache->dbCacheSize, groupCacheSize);
    
    freeVgInfo(vgInfo);
    CTG_DB_NUM_RESET(CTG_CI_DB_VGROUP);
  }

  if (dbCache->cfgCache.cfgInfo) {
    dbCacheInfo.cfgVersion = dbCache->cfgCache.cfgInfo->cfgVersion;
    dbCacheInfo.tsmaVersion = dbCache->tsmaVersion;
  }

  vgCache->vgInfo = dbInfo;
  msg->dbInfo = NULL;
  CTG_DB_NUM_SET(CTG_CI_DB_VGROUP);

  ctgDebug("db:%s, db vgInfo updated, vgVer:%d, stateTs:%" PRId64 ", dbId:0x%" PRIx64, dbFName,
           dbCacheInfo.vgVersion, dbCacheInfo.stateTs, dbCacheInfo.dbId);

  ctgWUnlockVgInfo(dbCache);

  uint64_t groupCacheSize = ctgGetDbVgroupCacheSize(vgCache->vgInfo);
  (void)atomic_add_fetch_64(&dbCache->dbCacheSize, groupCacheSize);
  ctgTrace("db:%s, add dbGroupCacheSize:%" PRIu64 " from db", dbFName, groupCacheSize);

  dbCache = NULL;

  // if (!IS_SYS_DBNAME(dbFName)) {
  tstrncpy(dbCacheInfo.dbFName, dbFName, sizeof(dbCacheInfo.dbFName));
  CTG_ERR_JRET(ctgMetaRentUpdate(&msg->pCtg->dbRent, &dbCacheInfo, dbCacheInfo.dbId, sizeof(SDbCacheInfo),
                                 ctgDbCacheInfoSortCompare, ctgDbCacheInfoSearchCompare));
  //}

_return:

  freeVgInfo(msg->dbInfo);
  taosMemoryFreeClear(msg);

  CTG_RET(code);
}

int32_t ctgOpUpdateDbCfg(SCtgCacheOperation *operation) {
  int32_t          code = 0;
  SCtgUpdateDbCfgMsg *msg = operation->data;
  SDbCfgInfo       *cfgInfo = msg->cfgInfo;
  char            *dbFName = msg->dbFName;
  SCatalog        *pCtg = msg->pCtg;

  if (pCtg->stopUpdate || NULL == cfgInfo) {
    goto _return;
  }

  if (cfgInfo->cfgVersion < 0) {
    ctgDebug("invalid db cfgInfo, db:%s, cfgVersion:%d", dbFName, cfgInfo->cfgVersion);
    CTG_ERR_JRET(TSDB_CODE_APP_ERROR);
  }

  SCtgDBCache *dbCache = NULL;
  CTG_ERR_JRET(ctgGetAddDBCache(msg->pCtg, dbFName, msg->dbId, &dbCache));
  if (NULL == dbCache) {
    ctgInfo("conflict db update, ignore this update, db:%s, dbId:0x%" PRIx64, dbFName, msg->dbId);
    CTG_ERR_JRET(TSDB_CODE_CTG_INTERNAL_ERROR);
  }

  SDbCacheInfo cacheInfo = {0};
  cacheInfo.dbId = dbCache->dbId;
  tstrncpy(cacheInfo.dbFName, dbFName, sizeof(cacheInfo.dbFName));
  cacheInfo.cfgVersion = cfgInfo->cfgVersion;

  SCtgVgCache *vgCache = &dbCache->vgCache;
  if (vgCache->vgInfo) {
    cacheInfo.vgVersion = vgCache->vgInfo->vgVersion;
    cacheInfo.numOfTable = vgCache->vgInfo->numOfTable;
    cacheInfo.stateTs = vgCache->vgInfo->stateTs;
  } else {
    cacheInfo.vgVersion = -1;
  }
  cacheInfo.tsmaVersion = dbCache->tsmaVersion;

  // Detect securityLevel change before overwriting old cfgInfo
  uint8_t oldSecLevel = dbCache->cfgCache.cfgInfo ? dbCache->cfgCache.cfgInfo->securityLevel : 0;
  uint8_t newSecLevel = cfgInfo->securityLevel;

  ctgWLockDbCfgInfo(dbCache);

  freeDbCfgInfo(dbCache->cfgCache.cfgInfo);
  dbCache->cfgCache.cfgInfo = cfgInfo;
  cfgInfo = NULL;
  
  ctgWUnlockDbCfgInfo(dbCache);

  ctgDebug("db:%s, db cfgInfo updated, cfgVer:%d", dbFName, dbCache->cfgCache.cfgInfo->cfgVersion);

  // If securityLevel changed, propagate to all cached normal table metas in this DB.
  // Normal tables inherit secLvl from DB; updating here avoids per-query DB config lookups.
  // All ctgOp* run serialized in the single update thread, so tbCache structure is stable
  // during iteration. tableType never changes after creation, so it can be read without a
  // lock. The write lock is only needed to guard the secLvl field against concurrent readers.
  if (oldSecLevel != newSecLevel && dbCache->tbCache) {
    SCtgTbCache *pTbCache = taosHashIterate(dbCache->tbCache, NULL);
    while (pTbCache != NULL) {
      if (pTbCache->pMeta && pTbCache->pMeta->tableType == TSDB_NORMAL_TABLE) {
        CTG_LOCK(CTG_WRITE, &pTbCache->metaLock);
        pTbCache->pMeta->secLvl = newSecLevel;
        CTG_UNLOCK(CTG_WRITE, &pTbCache->metaLock);
      }
      pTbCache = taosHashIterate(dbCache->tbCache, pTbCache);
    }
    ctgDebug("db:%s, updated secLvl of cached normal tables from %u to %u", dbFName, oldSecLevel, newSecLevel);
  }

  // if (!IS_SYS_DBNAME(dbFName)) {
  CTG_ERR_JRET(ctgMetaRentUpdate(&msg->pCtg->dbRent, &cacheInfo, cacheInfo.dbId, sizeof(SDbCacheInfo),
                                 ctgDbCacheInfoSortCompare, ctgDbCacheInfoSearchCompare));
  //}

_return:

  freeDbCfgInfo(cfgInfo);
  taosMemoryFreeClear(msg);

  CTG_RET(code);
}


int32_t ctgOpDropDbCache(SCtgCacheOperation *operation) {
  int32_t        code = 0;
  SCtgDropDBMsg *msg = operation->data;
  SCatalog      *pCtg = msg->pCtg;

  if (pCtg->stopUpdate) {
    goto _return;
  }

  SCtgDBCache *dbCache = NULL;
  CTG_ERR_RET(ctgGetDBCache(msg->pCtg, msg->dbFName, &dbCache));
  if (NULL == dbCache) {
    goto _return;
  }

  if (msg->dbId && dbCache->dbId != msg->dbId) {
    ctgInfo("db:%s, dbId already updated, dbId:0x%" PRIx64 ", targetId:0x%" PRIx64, msg->dbFName, dbCache->dbId,
            msg->dbId);
    goto _return;
  }

  CTG_ERR_JRET(ctgRemoveDBFromCache(pCtg, dbCache, msg->dbFName));

_return:

  taosMemoryFreeClear(msg);

  CTG_RET(code);
}

int32_t ctgOpDropDbVgroup(SCtgCacheOperation *operation) {
  int32_t              code = 0;
  SCtgDropDbVgroupMsg *msg = operation->data;
  SCatalog            *pCtg = msg->pCtg;

  if (pCtg->stopUpdate) {
    goto _return;
  }

  SCtgDBCache *dbCache = NULL;
  CTG_ERR_RET(ctgGetDBCache(msg->pCtg, msg->dbFName, &dbCache));
  if (NULL == dbCache) {
    goto _return;
  }

  CTG_ERR_JRET(ctgWLockVgInfo(pCtg, dbCache));

  (void)atomic_sub_fetch_64(&dbCache->dbCacheSize, ctgGetDbVgroupCacheSize(dbCache->vgCache.vgInfo));

  freeVgInfo(dbCache->vgCache.vgInfo);
  dbCache->vgCache.vgInfo = NULL;

  CTG_DB_NUM_RESET(CTG_CI_DB_VGROUP);
  ctgDebug("db:%s, db vgInfo removed", msg->dbFName);

  ctgWUnlockVgInfo(dbCache);

_return:

  taosMemoryFreeClear(msg);

  CTG_RET(code);
}

int32_t ctgOpUpdateTbMeta(SCtgCacheOperation *operation) {
  int32_t              code = 0;
  SCtgUpdateTbMetaMsg *msg = operation->data;
  SCatalog            *pCtg = msg->pCtg;
  STableMetaOutput    *pMeta = msg->pMeta;
  SCtgDBCache         *dbCache = NULL;

  if (pCtg->stopUpdate) {
    goto _return;
  }

  if ((!CTG_IS_META_CTABLE(pMeta->metaType) && !CTG_IS_META_VCTABLE(pMeta->metaType)) && NULL == pMeta->tbMeta) {
    ctgError("no valid tbmeta got from meta rsp, db:%s, tbName:%s", pMeta->dbFName, pMeta->tbName);
    CTG_ERR_JRET(TSDB_CODE_CTG_INTERNAL_ERROR);
  }

  if ((CTG_IS_META_BOTH(pMeta->metaType) ||
       CTG_IS_META_VBOTH(pMeta->metaType)) &&
      TSDB_SUPER_TABLE != pMeta->tbMeta->tableType) {
    ctgError("table type error, expected:%d, actual:%d", TSDB_SUPER_TABLE, pMeta->tbMeta->tableType);
    CTG_ERR_JRET(TSDB_CODE_CTG_INTERNAL_ERROR);
  }

  CTG_ERR_JRET(ctgGetAddDBCache(pCtg, pMeta->dbFName, pMeta->dbId, &dbCache));
  if (NULL == dbCache) {
    ctgInfo("db:%s, conflict db update, ignore this update, dbId:0x%" PRIx64, pMeta->dbFName, pMeta->dbId);
    CTG_ERR_JRET(TSDB_CODE_CTG_INTERNAL_ERROR);
  }

  if (CTG_IS_META_TABLE(pMeta->metaType) || CTG_IS_META_BOTH(pMeta->metaType) || CTG_IS_META_VBOTH(pMeta->metaType)) {
    code = ctgWriteTbMetaToCache(pCtg, dbCache, pMeta->dbFName, pMeta->dbId, pMeta->tbName, pMeta->tbMeta);
    pMeta->tbMeta = NULL;
    CTG_ERR_JRET(code);
  }

  if (CTG_IS_META_CTABLE(pMeta->metaType) || CTG_IS_META_BOTH(pMeta->metaType)) {
    SCTableMeta *ctbMeta = taosMemoryMalloc(sizeof(SCTableMeta));
    if (NULL == ctbMeta) {
      CTG_ERR_JRET(terrno);
    }
    TAOS_MEMCPY(ctbMeta, &pMeta->ctbMeta, sizeof(SCTableMeta));
    CTG_ERR_JRET(ctgWriteTbMetaToCache(pCtg, dbCache, pMeta->dbFName, pMeta->dbId, pMeta->ctbName,
                                       (STableMeta *)ctbMeta));
  }

  if (CTG_IS_META_VCTABLE(pMeta->metaType) || CTG_IS_META_VBOTH(pMeta->metaType)) {
    code = ctgWriteTbMetaToCache(pCtg, dbCache, pMeta->dbFName, pMeta->dbId, pMeta->ctbName, (STableMeta *)pMeta->vctbMeta);
    pMeta->vctbMeta = NULL;
    CTG_ERR_JRET(code);
  }

  if (msg->hasRange) {
    (void)ctgPutColumnRangeToTable(dbCache, pMeta->tbName, &msg->range);
  }

_return:

  queryFreeTableMeta(pMeta->tbMeta);
  pMeta->tbMeta = NULL;
  queryFreeTableMeta((STableMeta *)pMeta->vctbMeta);
  pMeta->vctbMeta = NULL;
  taosMemoryFreeClear(pMeta);

  taosMemoryFreeClear(msg);

  CTG_RET(code);
}

int32_t ctgOpDropStbMeta(SCtgCacheOperation *operation) {
  int32_t             code = 0;
  SCtgDropStbMetaMsg *msg = operation->data;
  SCatalog           *pCtg = msg->pCtg;
  int32_t             tblType = 0;

  if (pCtg->stopUpdate) {
    goto _return;
  }

  SCtgDBCache *dbCache = NULL;
  CTG_ERR_JRET(ctgGetDBCache(pCtg, msg->dbFName, &dbCache));
  if (NULL == dbCache) {
    goto _return;
  }

  if ((0 != msg->dbId) && (dbCache->dbId != msg->dbId)) {
    ctgDebug("stb:%s, dbId already modified, current:0x%" PRIx64 ", dbId:0x%" PRIx64 ", db:%s, suid:0x%" PRIx64,
      msg->stbName[0] ? msg->stbName : "null", dbCache->dbId, msg->dbId, msg->dbFName, msg->suid);

    goto _return;
  }

  char *stbName = taosHashGet(dbCache->stbCache, &msg->suid, sizeof(msg->suid));
  if (stbName) {
    if (0 == msg->stbName[0]) {
      tstrncpy(msg->stbName, stbName, sizeof(msg->stbName));
    }

    uint64_t metaSize = strlen(stbName) + 1 + sizeof(msg->suid);
    if (taosHashRemove(dbCache->stbCache, &msg->suid, sizeof(msg->suid))) {
      ctgDebug("stb:%s, stb does not exist in stbCache, may be removed, db:%s, suid:0x%" PRIx64, stbName, msg->dbFName,
               msg->suid);
    } else {
      (void)atomic_sub_fetch_64(&dbCache->dbCacheSize, metaSize);
    }
  } else if (0 == msg->stbName[0]) {
    ctgDebug("stb with suid:0x%" PRIx64 " already not in cache", msg->suid);
    goto _return;
  }
  
  SCtgTbCache *pTbCache = taosHashGet(dbCache->tbCache, msg->stbName, strlen(msg->stbName));
  if (NULL == pTbCache) {
    ctgDebug("stb:%s, already not in cache", msg->stbName);
    goto _return;
  }

  tblType = pTbCache->pMeta->tableType;
  (void)atomic_sub_fetch_64(&dbCache->dbCacheSize,
                      ctgGetTbMetaCacheSize(pTbCache->pMeta) + ctgGetTbIndexCacheSize(pTbCache->pIndex));
  ctgFreeTbCacheImpl(pTbCache, true);

  if (taosHashRemove(dbCache->tbCache, msg->stbName, strlen(msg->stbName))) {
    ctgError("stb:%s, stb does not exist in cache, db:%s, suid:0x%" PRIx64, msg->stbName, msg->dbFName, msg->suid);
  } else {
    CTG_META_NUM_DEC(tblType);
    (void)atomic_sub_fetch_64(&dbCache->dbCacheSize, sizeof(*pTbCache) + strlen(msg->stbName));
  }

  ctgInfo("stb:%s, stb removed from cache, db:%s, suid:0x%" PRIx64, msg->stbName, msg->dbFName, msg->suid);

  CTG_ERR_JRET(ctgMetaRentRemove(&msg->pCtg->stbRent, msg->suid, ctgStbVersionSortCompare, ctgStbVersionSearchCompare));

  ctgDebug("stb:%s, stb removed from rent, db:%s, suid:0x%" PRIx64, msg->stbName, msg->dbFName, msg->suid);

_return:

  taosMemoryFreeClear(msg);

  CTG_RET(code);
}

int32_t ctgOpDropTbMeta(SCtgCacheOperation *operation) {
  int32_t             code = 0;
  SCtgDropTblMetaMsg *msg = operation->data;
  SCatalog           *pCtg = msg->pCtg;
  int32_t             tblType = 0;

  if (pCtg->stopUpdate) {
    goto _return;
  }

  SCtgDBCache *dbCache = NULL;
  CTG_ERR_JRET(ctgGetDBCache(pCtg, msg->dbFName, &dbCache));
  if (NULL == dbCache) {
    goto _return;
  }

  if ((0 != msg->dbId) && (dbCache->dbId != msg->dbId)) {
    ctgDebug("tb:%s, dbId:0x%" PRIx64 " does not match with curId:0x%" PRIx64 ", db:%s", msg->tbName, msg->dbId,
             dbCache->dbId, msg->dbFName);
    goto _return;
  }

  SCtgTbCache *pTbCache = taosHashGet(dbCache->tbCache, msg->tbName, strlen(msg->tbName));
  if (NULL == pTbCache) {
    ctgDebug("tb:%s, already not in cache", msg->tbName);
    goto _return;
  }

  tblType = pTbCache->pMeta->tableType;
  (void)atomic_sub_fetch_64(&dbCache->dbCacheSize, ctgGetTbMetaCacheSize(pTbCache->pMeta) +
                                                 ctgGetTbIndexCacheSize(pTbCache->pIndex));
  ctgFreeTbCacheImpl(pTbCache, true);

  if (taosHashRemove(dbCache->tbCache, msg->tbName, strlen(msg->tbName))) {
    ctgError("tb:%s, does not exist in cache, db:%s", msg->tbName, msg->dbFName);
    CTG_ERR_JRET(TSDB_CODE_CTG_INTERNAL_ERROR);
  } else {
    (void)atomic_sub_fetch_64(&dbCache->dbCacheSize, sizeof(*pTbCache) + strlen(msg->tbName));
    CTG_META_NUM_DEC(tblType);
  }

  ctgDebug("tb:%s, removed from cache, db:%s", msg->tbName, msg->dbFName);

_return:

  taosMemoryFreeClear(msg);

  CTG_RET(code);
}

int32_t ctgOpUpdateUser(SCtgCacheOperation *operation) {
  int32_t            code = 0;
  SCtgUpdateUserMsg *msg = operation->data;
  SCatalog          *pCtg = msg->pCtg;

  if (pCtg->stopUpdate) {
    goto _return;
  }

  SCtgUserAuth *pUser = (SCtgUserAuth *)taosHashGet(pCtg->userCache, msg->userAuth.user, strlen(msg->userAuth.user));
  if (NULL == pUser) {
    if (msg->userAuth.dropped == 1) {
      goto _return;
    }

    SCtgUserAuth userAuth = {0};

    TAOS_MEMCPY(&userAuth.userAuth, &msg->userAuth, sizeof(msg->userAuth));
    userAuth.userCacheSize = ctgGetUserCacheSize(&userAuth.userAuth);

    if (taosHashPut(pCtg->userCache, msg->userAuth.user, strlen(msg->userAuth.user), &userAuth, sizeof(userAuth))) {
      ctgError("taosHashPut user %s to cache failed", msg->userAuth.user);
      CTG_ERR_JRET(terrno);
    }

    taosMemoryFreeClear(msg);

    CTG_CACHE_NUM_INC(CTG_CI_USER, 1);

    return TSDB_CODE_SUCCESS;
  } else if (msg->userAuth.dropped == 1) {
    if (ctgRemoveCacheUser(pCtg, pUser, msg->userAuth.user) == 0) {
      CTG_CACHE_NUM_DEC(CTG_CI_USER, 1);
    }
    goto _return;
  }

  CTG_LOCK(CTG_WRITE, &pUser->lock);

  // clean up old auth info
  tFreeSGetUserAuthRsp(&pUser->userAuth);
  // copy new auth info
  TAOS_MEMCPY(&pUser->userAuth, &msg->userAuth, sizeof(msg->userAuth));
  // reset pointers to avoid double free
  msg->userAuth.objPrivs = NULL;
  msg->userAuth.selectTbs = NULL;
  msg->userAuth.insertTbs = NULL;
  msg->userAuth.deleteTbs = NULL;
  msg->userAuth.tokens = NULL;
  msg->userAuth.ownedDbs = NULL;

  CTG_UNLOCK(CTG_WRITE, &pUser->lock);

  (void)atomic_store_64(&pUser->userCacheSize, ctgGetUserCacheSize(&pUser->userAuth));

_return:

  tFreeSGetUserAuthRsp(&msg->userAuth);

  taosMemoryFreeClear(msg);

  CTG_RET(code);
}

int32_t ctgOpUpdateEpset(SCtgCacheOperation *operation) {
  int32_t             code = 0;
  SCtgUpdateEpsetMsg *msg = operation->data;
  SCatalog           *pCtg = msg->pCtg;
  SCtgDBCache        *dbCache = NULL;

  if (pCtg->stopUpdate) {
    goto _return;
  }

  CTG_ERR_JRET(ctgGetDBCache(pCtg, msg->dbFName, &dbCache));
  if (NULL == dbCache) {
    ctgDebug("db %s does not exist, ignore epset update", msg->dbFName);
    goto _return;
  }

  CTG_ERR_JRET(ctgWLockVgInfo(pCtg, dbCache));

  SDBVgInfo *vgInfo = dbCache->vgCache.vgInfo;
  if (NULL == vgInfo) {
    ctgDebug("vgroup in db %s not cached, ignore epset update", msg->dbFName);
    goto _return;
  }

  SVgroupInfo *pInfo = taosHashGet(vgInfo->vgHash, &msg->vgId, sizeof(msg->vgId));
  if (NULL == pInfo) {
    ctgDebug("no vgroup %d in db %s vgHash, ignore epset update", msg->vgId, msg->dbFName);
    goto _return;
  }

  SVgroupInfo *pInfo2 = taosArraySearch(vgInfo->vgArray, &msg->vgId, ctgVgInfoIdCompId, TD_EQ);
  if (NULL == pInfo2) {
    ctgDebug("no vgroup %d in db %s vgArray, ignore epset update", msg->vgId, msg->dbFName);
    goto _return;
  }

  SEp *pOrigEp = &pInfo->epSet.eps[pInfo->epSet.inUse];
  SEp *pNewEp = &msg->epSet.eps[msg->epSet.inUse];
  ctgDebug("vgId:%d epset updated from %d/%d=>%s:%d to %d/%d=>%s:%d, db:%s in ctg", pInfo->vgId,
           pInfo->epSet.inUse, pInfo->epSet.numOfEps, pOrigEp->fqdn, pOrigEp->port, msg->epSet.inUse,
           msg->epSet.numOfEps, pNewEp->fqdn, pNewEp->port, msg->dbFName);

  pInfo->epSet = msg->epSet;
  pInfo2->epSet = msg->epSet;

_return:

  if (code == TSDB_CODE_SUCCESS && dbCache) {
    ctgWUnlockVgInfo(dbCache);
  }

  taosMemoryFreeClear(msg);

  CTG_RET(code);
}

int32_t ctgOpUpdateTbIndex(SCtgCacheOperation *operation) {
  int32_t               code = 0;
  SCtgUpdateTbIndexMsg *msg = operation->data;
  SCatalog             *pCtg = msg->pCtg;
  STableIndex          *pIndex = msg->pIndex;
  SCtgDBCache          *dbCache = NULL;

  if (pCtg->stopUpdate) {
    goto _return;
  }

  CTG_ERR_JRET(ctgGetAddDBCache(pCtg, pIndex->dbFName, 0, &dbCache));

  CTG_ERR_JRET(ctgWriteTbIndexToCache(pCtg, dbCache, pIndex->dbFName, pIndex->tbName, &pIndex));

_return:

  if (pIndex) {
    taosArrayDestroyEx(pIndex->pIndex, tFreeSTableIndexInfo);
    taosMemoryFreeClear(pIndex);
  }

  taosMemoryFreeClear(msg);

  CTG_RET(code);
}

int32_t ctgOpDropTbIndex(SCtgCacheOperation *operation) {
  int32_t             code = 0;
  SCtgDropTbIndexMsg *msg = operation->data;
  SCatalog           *pCtg = msg->pCtg;
  SCtgDBCache        *dbCache = NULL;

  if (pCtg->stopUpdate) {
    goto _return;
  }

  CTG_ERR_JRET(ctgGetDBCache(pCtg, msg->dbFName, &dbCache));
  if (NULL == dbCache) {
    return TSDB_CODE_SUCCESS;
  }

  STableIndex *pIndex = taosMemoryCalloc(1, sizeof(STableIndex));
  if (NULL == pIndex) {
    CTG_ERR_JRET(terrno);
  }
  tstrncpy(pIndex->tbName, msg->tbName, sizeof(pIndex->tbName));
  tstrncpy(pIndex->dbFName, msg->dbFName, sizeof(pIndex->dbFName));
  pIndex->version = -1;

  CTG_ERR_JRET(ctgWriteTbIndexToCache(pCtg, dbCache, pIndex->dbFName, pIndex->tbName, &pIndex));

_return:

  if (pIndex) {
    taosArrayDestroyEx(pIndex->pIndex, tFreeSTableIndexInfo);
    taosMemoryFreeClear(pIndex);
  }

  taosMemoryFreeClear(msg);

  CTG_RET(code);
}


int32_t ctgOpUpdateViewMeta(SCtgCacheOperation *operation) {
  int32_t               code = 0;
  SCtgUpdateViewMetaMsg *msg = operation->data;
  SCatalog              *pCtg = msg->pCtg;
  SViewMetaRsp          *pRsp = msg->pRsp;
  SCtgDBCache           *dbCache = NULL;
  SViewMeta             *pMeta = NULL;

  taosMemoryFreeClear(msg);

  if (pCtg->stopUpdate) {
    goto _return;
  }

  CTG_ERR_JRET(ctgGetAddDBCache(pCtg, pRsp->dbFName, pRsp->dbId, &dbCache));
  if (NULL == dbCache) {
    ctgInfo("db:%s, conflict db update, ignore this update, dbId:0x%" PRIx64, pRsp->dbFName, pRsp->dbId);
    CTG_ERR_JRET(TSDB_CODE_CTG_INTERNAL_ERROR);
  }

  pMeta = taosMemoryCalloc(1, sizeof(SViewMeta));
  if (NULL == pMeta) {
    CTG_ERR_JRET(terrno);
  }

  CTG_ERR_JRET(dupViewMetaFromRsp(pRsp, pMeta));

  code = ctgWriteViewMetaToCache(pCtg, dbCache, pRsp->dbFName, pRsp->name, pMeta);
  pMeta = NULL;
  
_return:

  tFreeSViewMetaRsp(pRsp);
  taosMemoryFree(pRsp);
  ctgFreeSViewMeta(pMeta);
  taosMemoryFree(pMeta);

  CTG_RET(code);
}

int32_t ctgOpDropViewMeta(SCtgCacheOperation *operation) {
  int32_t              code = 0;
  SCtgDropViewMetaMsg *msg = operation->data;
  SCatalog            *pCtg = msg->pCtg;
  int32_t              tblType = 0;

  if (pCtg->stopUpdate) {
    goto _return;
  }

  SCtgDBCache *dbCache = NULL;
  CTG_ERR_JRET(ctgGetDBCache(pCtg, msg->dbFName, &dbCache));
  if (NULL == dbCache) {
    goto _return;
  }

  if ((0 != msg->dbId) && (dbCache->dbId != msg->dbId)) {
    ctgDebug("view:%s, dbId:0x%" PRIx64 " does not match with curId:0x%" PRIx64 ", db:%s", msg->viewName, msg->dbId,
             dbCache->dbId, msg->dbFName);
    goto _return;
  }

  SCtgViewCache *pViewCache = taosHashGet(dbCache->viewCache, msg->viewName, strlen(msg->viewName));
  if (NULL == pViewCache) {
    ctgDebug("view:%s, already not in cache", msg->viewName);
    goto _return;
  }

  int64_t viewId = pViewCache->pMeta->viewId;
  if (0 != msg->viewId && viewId != msg->viewId) {
    ctgDebug("view:%s, viewId:0x%" PRIx64 " does not match with curId:0x%" PRIx64, msg->viewName, msg->viewId, viewId);
    goto _return;
  }

  (void)atomic_sub_fetch_64(&dbCache->dbCacheSize, ctgGetViewMetaCacheSize(pViewCache->pMeta));
  ctgFreeViewCacheImpl(pViewCache, true);

  if (taosHashRemove(dbCache->viewCache, msg->viewName, strlen(msg->viewName))) {
    ctgError("view:%s, does not exist in cache, db:%s", msg->viewName, msg->dbFName);
    CTG_ERR_JRET(TSDB_CODE_CTG_INTERNAL_ERROR);
  } else {
    (void)atomic_sub_fetch_64(&dbCache->dbCacheSize, sizeof(SCtgViewCache) + strlen(msg->viewName));
    CTG_DB_NUM_DEC(CTG_CI_VIEW);
  }

  ctgDebug("view:%s, removed from cache, db:%s", msg->viewName, msg->dbFName);

  CTG_ERR_JRET(ctgMetaRentRemove(&msg->pCtg->viewRent, viewId, ctgViewVersionSortCompare, ctgViewVersionSearchCompare));

  ctgDebug("view:%s, removed from rent, db:%s, viewId:0x%" PRIx64, msg->viewName, msg->dbFName, viewId);

_return:

  taosMemoryFreeClear(msg);

  CTG_RET(code);
}


static void ctgClearCacheHandles(SCtgCacheOperation *operation) {
  SCtgClearCacheMsg *msg = operation->data;
  SCatalog          *pCtg = msg->pCtg;

  CTG_LOCK(CTG_WRITE, &gCtgMgmt.lock);
  
  if (pCtg) {
    ctgClearHandle(pCtg, false);
  } else {
    ctgClearAllHandles();
  }
  
  CTG_UNLOCK(CTG_WRITE, &gCtgMgmt.lock);
}

void ctgClearMetaCache(SCtgCacheOperation *operation) {
  SCtgClearCacheMsg *msg = operation->data;
  SCatalog          *pCtg = msg->pCtg;
  int64_t            clearedSize = 0;
  int64_t            clearedNum = 0;
  int64_t            remainSize = 0;
  bool               roundDone = false;

  if (pCtg) {
    ctgClearHandleMeta(pCtg, &clearedSize, &clearedNum, &roundDone);
  } else {
    ctgClearAllHandleMeta(&clearedSize, &clearedNum, &roundDone);
  }

  qDebug("catalog finish one round meta clear, clearedSize:%" PRId64 ", clearedNum:%" PRId64 ", done:%d", clearedSize, clearedNum, roundDone);

  ctgGetGlobalCacheSize(&remainSize);
  int32_t cacheMaxSize = atomic_load_32(&tsMetaCacheMaxSize);
  
  if (CTG_CACHE_LOW(remainSize, cacheMaxSize)) {
    qDebug("catalog finish meta clear, remainSize:%" PRId64 ", cacheMaxSize:%dMB", remainSize, cacheMaxSize);
    ctgResetCacheTimer();
    return;
  }

  if (!roundDone) {
    qDebug("catalog all meta cleared, remainSize:%" PRId64 ", cacheMaxSize:%dMB, to clear handle", remainSize, cacheMaxSize);
    ctgClearCacheHandles(operation);
    ctgResetCacheTimer();
    return;
  }
  
  int32_t code = ctgClearCacheEnqueue(NULL, true, false);
  if (code) {
    qError("clear cache enqueue failed, error:%s", tstrerror(code));
    ctgResetCacheTimer();
  }
}

int32_t ctgOpClearCache(SCtgCacheOperation *operation) {
  int32_t            code = 0;
  SCtgClearCacheMsg *msg = operation->data;

  if (msg->clearMeta) {
    ctgClearMetaCache(operation);
  } else {
    ctgClearCacheHandles(operation);
  }

_return:

  taosMemoryFreeClear(msg);

  CTG_RET(code);
}


int32_t ctgOpDropTbTSMA(SCtgCacheOperation *operation) {
  int32_t             code = 0;
  SCtgDropTbTSMAMsg * msg = operation->data;
  SCatalog           *pCtg = msg->pCtg;
  SCtgDBCache        *dbCache = NULL;

  if (pCtg->stopUpdate) {
    goto _return;
  }

  CTG_ERR_JRET(ctgGetDBCache(pCtg, msg->dbFName, &dbCache));
  if (NULL == dbCache || !dbCache->tsmaCache || (msg->dbId != dbCache->dbId && msg->dbId != 0)) {
    goto _return;
  }

  SCtgTSMACache* pCtgCache = taosHashGet(dbCache->tsmaCache, msg->tbName, strlen(msg->tbName));
  if (!pCtgCache || !pCtgCache->pTsmas || pCtgCache->pTsmas->size == 0) {
    goto _return;
  }

  uint64_t    cacheSize = 0;
  STSMACache *pCache = NULL;
  if (msg->dropAllForTb) {
    CTG_LOCK(CTG_WRITE, &pCtgCache->tsmaLock);
    
    for (int32_t i = 0; i < pCtgCache->pTsmas->size; ++i) {
      pCache = taosArrayGetP(pCtgCache->pTsmas, i);
      if (NULL == pCache) {
        ctgError("fail to the %dth tsma in pTsmas, total:%d", i, (int32_t)pCtgCache->pTsmas->size);
        continue;
      }
      
      cacheSize += ctgGetTbTSMACacheSize(pCache);
      (void)ctgMetaRentRemove(&msg->pCtg->tsmaRent, pCache->tsmaId, ctgTSMAVersionSearchCompare, ctgTSMAVersionSearchCompare);
      
      CTG_DB_NUM_DEC(CTG_CI_TBL_TSMA);
    }
    
    taosArrayDestroyP(pCtgCache->pTsmas, tFreeAndClearTableTSMAInfo);
    pCtgCache->pTsmas = NULL;
    pCtgCache->retryFetch = true;
    
    ctgDebug("tb:%s.%s, all tsmas for table dropped", msg->dbFName, msg->tbName);
    code = taosHashRemove(dbCache->tsmaCache, msg->tbName, TSDB_TABLE_NAME_LEN);
    if (TSDB_CODE_SUCCESS != code) {
      ctgError("tb:%s.%s, remove from tsmaCache failed, error:%s", msg->dbFName, msg->tbName, tstrerror(code));
    }
    
    CTG_UNLOCK(CTG_WRITE, &pCtgCache->tsmaLock);
  } else {
    CTG_LOCK(CTG_WRITE, &pCtgCache->tsmaLock);
    
    pCache = taosArrayGetP(pCtgCache->pTsmas, 0);
    if (NULL == pCache) {
      ctgError("fail to the 0th tsma in pTsmas, total:%d", (int32_t)pCtgCache->pTsmas->size);
      code = TSDB_CODE_CTG_INTERNAL_ERROR;
    } else {
      if (msg->tbId != 0 && pCache->suid != msg->tbId) {
        // table id mismatch, skip drops
        CTG_UNLOCK(CTG_WRITE, &pCtgCache->tsmaLock);
        goto _return;
      }
      
      for (int32_t i = 0; i < pCtgCache->pTsmas->size; ++i) {
        pCache = taosArrayGetP(pCtgCache->pTsmas, i);
        if (NULL == pCache) {
          ctgError("fail to the %dth tsma in pTsmas, total:%d", i, (int32_t)pCtgCache->pTsmas->size);
          code = TSDB_CODE_CTG_INTERNAL_ERROR;
          continue;
        }

        if (pCache->tsmaId != msg->tsmaId) {
          continue;
        }
        
        cacheSize = ctgGetTbTSMACacheSize(pCache);
        (void)ctgMetaRentRemove(&msg->pCtg->tsmaRent, pCache->tsmaId, ctgTSMAVersionSearchCompare, ctgTSMAVersionSearchCompare);
        
        taosArrayRemove(pCtgCache->pTsmas, i);
        tFreeAndClearTableTSMAInfo(pCache);
        
        CTG_DB_NUM_DEC(CTG_CI_TBL_TSMA);
        
        break;
      }
    }
    
    CTG_UNLOCK(CTG_WRITE, &pCtgCache->tsmaLock);
  }
  
  (void)atomic_sub_fetch_64(&dbCache->dbCacheSize, cacheSize);

_return:

  taosMemoryFreeClear(msg);
  
  CTG_RET(code);
}

static int32_t ctgOpUpdateDbRentForTsmaVersion(SCtgDBCache* pDbCache, SCtgUpdateTbTSMAMsg* pMsg) {
  int32_t code = TSDB_CODE_SUCCESS;
  if (pDbCache && pMsg->dbTsmaVersion > 0) {
    pDbCache->tsmaVersion = pMsg->dbTsmaVersion;
    SDbCacheInfo cacheInfo = {0};
    cacheInfo.dbId = pDbCache->dbId;

    if (pDbCache->cfgCache.cfgInfo) {
      cacheInfo.cfgVersion = pDbCache->cfgCache.cfgInfo->cfgVersion;
      tstrncpy(cacheInfo.dbFName, pDbCache->cfgCache.cfgInfo->db, TSDB_DB_FNAME_LEN);
    }

    if (pDbCache->vgCache.vgInfo) {
      cacheInfo.vgVersion = pDbCache->vgCache.vgInfo->vgVersion;
      cacheInfo.numOfTable = pDbCache->vgCache.vgInfo->numOfTable;
      cacheInfo.stateTs = pDbCache->vgCache.vgInfo->stateTs;
    }

    cacheInfo.tsmaVersion = pDbCache->tsmaVersion;
    CTG_ERR_JRET(ctgMetaRentUpdate(&pMsg->pCtg->dbRent, &cacheInfo, cacheInfo.dbId, sizeof(SDbCacheInfo),
                                   ctgDbCacheInfoSortCompare, ctgDbCacheInfoSearchCompare));
  }
_return:
  CTG_RET(code);
}

int32_t ctgOpUpdateTbTSMA(SCtgCacheOperation *operation) {
  int32_t              code = 0;
  SCtgUpdateTbTSMAMsg *msg = operation->data;
  SCatalog *           pCtg = msg->pCtg;
  STableTSMAInfo *     pTsmaInfo = msg->pTsma;
  SCtgDBCache *        dbCache = NULL;

  if (pCtg->stopUpdate) {
    goto _return;
  }

  CTG_ERR_JRET(ctgGetAddDBCache(pCtg, pTsmaInfo->dbFName, pTsmaInfo->dbId, &dbCache));
  CTG_ERR_JRET(ctgWriteTbTSMAToCache(pCtg, dbCache, pTsmaInfo->dbFName, pTsmaInfo->tb, &pTsmaInfo));
  CTG_ERR_JRET(ctgOpUpdateDbRentForTsmaVersion(dbCache, msg));

_return:

  if (pTsmaInfo) {
    tFreeTableTSMAInfo(pTsmaInfo);
    taosMemoryFreeClear(pTsmaInfo);
  }

  taosMemoryFreeClear(msg);
  
  CTG_RET(code);
}

int32_t ctgOpUpdateDbTsmaVersion(SCtgCacheOperation *pOper) {
  int32_t              code = 0;
  SCtgUpdateTbTSMAMsg *pMsg = pOper->data;
  SCatalog            *pCtg = pMsg->pCtg;
  SCtgDBCache         *pDbCache = NULL;

  if (pCtg->stopUpdate) goto _return;

  CTG_ERR_JRET(ctgGetAddDBCache(pCtg, pMsg->dbFName, pMsg->dbId, &pDbCache));
  CTG_ERR_JRET(ctgOpUpdateDbRentForTsmaVersion(pDbCache, pMsg));

_return:
  taosMemoryFreeClear(pMsg);
  CTG_RET(code);
}


static void ctgFreeCacheOperationData(SCtgCacheOperation *op) {
  if (NULL == op->data) return;

  switch (op->opId) {
    case CTG_OP_UPDATE_VGROUP: {
      SCtgUpdateVgMsg *msg = op->data;
      freeVgInfo(msg->dbInfo);
      break;
    }
    case CTG_OP_UPDATE_DB_CFG: {
      SCtgUpdateDbCfgMsg *msg = op->data;
      freeDbCfgInfo(msg->cfgInfo);
      break;
    }
    case CTG_OP_UPDATE_TB_META: {
      SCtgUpdateTbMetaMsg *msg = op->data;
      ctgFreeSTableMetaOutput(msg->pMeta);
      break;
    }
    case CTG_OP_UPDATE_USER: {
      SCtgUpdateUserMsg *msg = op->data;
      tFreeSGetUserAuthRsp(&msg->userAuth);
      break;
    }
    case CTG_OP_UPDATE_TB_INDEX: {
      SCtgUpdateTbIndexMsg *msg = op->data;
      ctgFreeSTableIndex(msg->pIndex);
      taosMemoryFree(msg->pIndex);
      break;
    }
    case CTG_OP_UPDATE_VIEW_META: {
      SCtgUpdateViewMetaMsg *msg = op->data;
      tFreeSViewMetaRsp(msg->pRsp);
      taosMemoryFree(msg->pRsp);
      break;
    }
    case CTG_OP_UPDATE_TB_TSMA: {
      SCtgUpdateTbTSMAMsg *msg = op->data;
      if (msg->pTsma) {
        tFreeTableTSMAInfo(msg->pTsma);
        taosMemoryFree(msg->pTsma);
      }
      break;
    }
    case CTG_OP_UPDATE_EXT_TABLE_META: {
      SCtgUpdateExtTableMetaMsg *msg = op->data;
      extConnectorFreeTableSchema(msg->pMeta);
      break;
    }
    case CTG_OP_UPDATE_EXT_CAPABILITY: {
      SCtgUpdateExtCapMsg *msg = op->data;
      extCapDestroy(&msg->capability);
      break;
    }
    case CTG_OP_REPLACE_EXT_SOURCE_CACHE: {
      SCtgReplaceExtSourceCacheMsg *msg = op->data;
      taosHashCleanup(msg->pNewHash);
      break;
    }
    default:
      // Other operations carry the entire message inline.
      break;
  }
  taosMemoryFreeClear(op->data);
}

static void ctgCleanupCacheQueue(void) {
  // The producer lock and stopQueue fence exclude new nodes.
  while (gCtgMgmt.queue.head->next) {
    SCtgCacheOperation *op = NULL;
    ctgDequeue(&op);
    ctgFreeCacheOperationData(op);
    CTG_STAT_RT_INC(numOfOpAbort, 1);
    if (op->syncOp) {
      int32_t code = tsem_post(&op->rspSem);
      if (code) qError("tsem_post failed when cleanup cache queue, error:%s", tstrerror(code));
    } else {
      taosMemoryFree(op);
    }
  }
  taosMemoryFreeClear(gCtgMgmt.queue.head);
  gCtgMgmt.queue.tail = NULL;

  CTG_LOCK(CTG_WRITE, &gCtgMgmt.lock);
  ctgFreeAllHandles();
  CTG_UNLOCK(CTG_WRITE, &gCtgMgmt.lock);
}

void *ctgUpdateThreadFunc(void *param) {
  setThreadName("catalog");
  taosSetCpuAffinity(THREAD_CAT_MANAGEMENT);
  int32_t code = 0;

  qInfo("catalog update thread started");

  while (true) {
    if (tsem_wait(&gCtgMgmt.queue.reqSem)) {
      qError("catalog tsem_wait failed, error:%s", tstrerror(terrno));
    }

    if (atomic_load_8((int8_t *)&gCtgMgmt.queue.stopQueue)) {
      ctgCleanupCacheQueue();
      break;
    }

    SCtgCacheOperation *operation = NULL;
    ctgDequeue(&operation);
    SCatalog *pCtg = ((SCtgUpdateMsgHeader *)operation->data)->pCtg;

    ctgDebug("process [%s] operation", gCtgCacheOperation[operation->opId].name);

    (void)(*gCtgCacheOperation[operation->opId].func)(operation); // ignore any error

    if (operation->syncOp) {
      code = tsem_post(&operation->rspSem);
      if (code) {
        ctgError("tsem_post failed for syncOp update, error:%s", tstrerror(code));
      }
    } else {
      taosMemoryFreeClear(operation);
    }

    CTG_STAT_RT_INC(numOfOpDequeue, 1);

    (void)ctgdShowCacheInfo();
    (void)ctgdShowStatInfo();
  }

  qInfo("catalog update thread stopped");

  return NULL;
}

int32_t ctgStartUpdateThread() {
  TdThreadAttr thAttr;
  CTG_ERR_RET(taosThreadAttrInit(&thAttr));
  int32_t code = taosThreadAttrSetDetachState(&thAttr, PTHREAD_CREATE_JOINABLE);
#ifdef TD_COMPACT_OS
  if (!code) code = taosThreadAttrSetStackSize(&thAttr, STACK_SIZE_SMALL);
#endif
  if (!code) code = taosThreadCreate(&gCtgMgmt.updateThread, &thAttr, ctgUpdateThreadFunc, NULL);
  (void)taosThreadAttrDestroy(&thAttr);
  CTG_RET(code);
}

int32_t ctgGetTbMetaFromCache(SCatalog *pCtg, SRequestConnInfo *pConn, SCtgTbMetaCtx *ctx, STableMeta **pTableMeta) {
  if (IS_SYS_DBNAME(ctx->pName->dbname)) {
    CTG_FLAG_SET_SYS_DB(ctx->flag);
  }

  CTG_ERR_RET(ctgReadTbMetaFromCache(pCtg, ctx, pTableMeta));

  if (*pTableMeta && ctgIsCachedMetaTouchedByTxn(pConn, ctx->pName, *pTableMeta)) {
    ctgDebug("tb:%s, cached meta is stale for txn:%" PRId64 ", treat as miss", ctx->pName->tname, (int64_t)pConn->txnId);
    queryFreeTableMeta(*pTableMeta);
    *pTableMeta = NULL;
  }

  if (*pTableMeta) {
    if (CTG_FLAG_MATCH_STB(ctx->flag, (*pTableMeta)->tableType) &&
        ((!CTG_FLAG_IS_FORCE_UPDATE(ctx->flag)) || (CTG_FLAG_IS_SYS_DB(ctx->flag)))) {
      return TSDB_CODE_SUCCESS;
    }

    queryFreeTableMeta(*pTableMeta);
    *pTableMeta = NULL;
  }

  if (CTG_FLAG_IS_UNKNOWN_STB(ctx->flag)) {
    CTG_FLAG_SET_STB(ctx->flag, ctx->tbInfo.tbType);
  }

  return TSDB_CODE_SUCCESS;
}

#if 0
int32_t ctgGetTbMetaBFromCache(SCatalog* pCtg, SRequestConnInfo *pConn, SCtgTbMetasCtx* ctx, SArray** pResList) {
  int32_t tbNum = taosArrayGetSize(ctx->pNames);
  SName* fName = taosArrayGet(ctx->pNames, 0);
  int32_t fIdx = 0;
  
  for (int32_t i = 0; i < tbNum; ++i) {
    SName* pName = taosArrayGet(ctx->pNames, i);
    SCtgTbMetaCtx nctx = {0};
    nctx.flag = CTG_FLAG_UNKNOWN_STB;
    nctx.pName = pName;
    
    if (IS_SYS_DBNAME(pName->dbname)) {
      CTG_FLAG_SET_SYS_DB(nctx.flag);
    }

    STableMeta *pTableMeta = NULL;
    CTG_ERR_RET(ctgReadTbMetaFromCache(pCtg, &nctx, &pTableMeta));
    SMetaRes res = {0};
    
    if (pTableMeta) {
      if (CTG_FLAG_MATCH_STB(nctx.flag, pTableMeta->tableType) &&
          ((!CTG_FLAG_IS_FORCE_UPDATE(nctx.flag)) || (CTG_FLAG_IS_SYS_DB(nctx.flag)))) {
        res.pRes = pTableMeta;
      } else {
        taosMemoryFreeClear(pTableMeta);
      }
    }

    if (NULL == res.pRes) {
      if (NULL == ctx->pFetchs) {
        ctx->pFetchs = taosArrayInit(tbNum, sizeof(SCtgFetch));
      }
      
      if (CTG_FLAG_IS_UNKNOWN_STB(nctx.flag)) {
        CTG_FLAG_SET_STB(nctx.flag, nctx.tbInfo.tbType);
      }

      SCtgFetch fetch = {0};
      fetch.tbIdx = i;
      fetch.fetchIdx = fIdx++;
      fetch.flag = nctx.flag;

      taosArrayPush(ctx->pFetchs, &fetch);
    }
    
    taosArrayPush(ctx->pResList, &res);
  }

  if (NULL == ctx->pFetchs) {
    TSWAP(*pResList, ctx->pResList);
  }

  return TSDB_CODE_SUCCESS;
}
#endif

int32_t ctgGetTbMetasFromCache(SCatalog *pCtg, SRequestConnInfo *pConn, SCtgTbMetasCtx *ctx, SCtgJob *pJob,
                               int32_t dbIdx, int32_t *fetchIdx, int32_t baseResIdx, SArray *pList,
                               bool autoCreate) {
  SVtableReferenceExt tmpReferenceExt = {0};
  int32_t     tbNum = taosArrayGetSize(pList);
  char        dbFName[TSDB_DB_FNAME_LEN] = {0};
  char        dbName[TSDB_DB_NAME_LEN] = {0};
  int32_t     flag = CTG_FLAG_UNKNOWN_STB;
  int32_t     code = TSDB_CODE_SUCCESS;
  uint64_t    lastSuid = 0;
  STableMeta *lastTableMeta = NULL;
  SColRef    *tmpRef = NULL;
  SColRef    *tmpTagRef = NULL;
  int32_t     tmpRefNum = 0;
  int32_t     tmpTagRefNum = 0;
  SSchema    *tmpOwnSchemas = NULL;
  SSchemaExt *tmpOwnSchemaExt = NULL;
  SSchema    *tmpOwnTagSchemas = NULL;
  SName      *pName = taosArrayGet(pList, 0);
  if (NULL == pName) {
    ctgError("fail to get the 0th SName from tableList, tableNum:%d", (int32_t)taosArrayGetSize(pList));
    return TSDB_CODE_CTG_INVALID_INPUT;
  }
  
  if (IS_SYS_DBNAME(pName->dbname)) {
    CTG_FLAG_SET_SYS_DB(flag);
    tstrncpy(dbFName, pName->dbname, sizeof(dbFName));
  } else {
    (void)tNameGetFullDbName(pName, dbFName);
  }

  SCtgDBCache *dbCache = NULL;
  SCtgTbCache *pCache = NULL;
  CTG_ERR_RET(ctgAcquireDBCache(pCtg, dbFName, &dbCache));

  if (NULL == dbCache) {
    ctgTrace("db:%s, db not in cache", dbFName);
    if (tsFederatedQueryEnable) {
      SName   db = {0};
      int32_t rc = tNameFromString(&db, dbFName, T_NAME_ACCT | T_NAME_DB);
      if (TSDB_CODE_SUCCESS == rc) {
        CTG_ERR_JRET(tNameGetDbName(&db, dbName));
      } else {
        char* pSep = strchr(dbFName, '.');
        if (NULL != pSep && '\0' != pSep[1]) {
          tstrncpy(dbName, pSep + 1, sizeof(dbName));
        } else {
          tstrncpy(dbName, dbFName, sizeof(dbName));
        }
      }

      SHashObj*             pSrcHash = NULL;
      void*                 pSrcHandle = NULL;
      SExtSourceCacheEntry* pEntry = NULL;
      CTG_ERR_JRET(ctgAcquireExtSource(pCtg, dbName, &pSrcHash, &pSrcHandle, &pEntry));
      if (NULL != pEntry) {
        ctgReleaseExtSource(pCtg, pSrcHash, pSrcHandle);

        for (int32_t i = 0; i < tbNum; ++i) {
          SMetaRes res = {.code = CTG_ERR_CODE_TABLE_NOT_EXIST, .pRes = NULL};
          if (NULL == taosArrayPush(ctx->pResList, &res)) {
            CTG_ERR_JRET(terrno);
          }
        }

        return TSDB_CODE_SUCCESS;
      }
    }

    for (int32_t i = 0; i < tbNum; ++i) {
      CTG_ERR_JRET(ctgAddFetch(&ctx->pFetchs, dbIdx, i, fetchIdx, baseResIdx + i, flag));
      if (NULL == taosArrayPush(ctx->pResList, &(SMetaData){0})) {
        CTG_ERR_JRET(terrno);
      }
    }

    return TSDB_CODE_SUCCESS;
  }

  for (int32_t i = 0; i < tbNum; ++i) {
    pName = taosArrayGet(pList, i);
    if (NULL == pName) {
      ctgError("fail to get the %dth SName from tableList, tableNum:%d", i, (int32_t)taosArrayGetSize(pList));
      CTG_ERR_JRET(TSDB_CODE_CTG_INVALID_INPUT);
    }

    // for auto create, the second table is child table
    if (autoCreate && (i == 1)) {
      CTG_FLAG_SET_STB(flag, TSDB_CHILD_TABLE);
    }

    pCache = taosHashAcquire(dbCache->tbCache, pName->tname, strlen(pName->tname));
    if (NULL == pCache) {
      ctgDebug("tb:%s, tb not in cache, db:%s", pName->tname, dbFName);
      CTG_ERR_JRET(ctgAddFetch(&ctx->pFetchs, dbIdx, i, fetchIdx, baseResIdx + i, flag));
      if (NULL == taosArrayPush(ctx->pResList, &(SMetaData){0})) {
        CTG_ERR_JRET(terrno);
      }
      
      CTG_META_NHIT_INC();

      continue;
    }

    CTG_LOCK(CTG_READ, &pCache->metaLock);
    if (NULL == pCache->pMeta) {
      CTG_UNLOCK(CTG_READ, &pCache->metaLock);
      taosHashRelease(dbCache->tbCache, pCache);
      
      ctgDebug("tb:%s, meta not in cache, db:%s", pName->tname, dbFName);
      
      CTG_ERR_JRET(ctgAddFetch(&ctx->pFetchs, dbIdx, i, fetchIdx, baseResIdx + i, flag));
      if (NULL == taosArrayPush(ctx->pResList, &(SMetaData){0})) {
        CTG_ERR_JRET(terrno);
      }
      
      CTG_META_NHIT_INC();

      continue;
    }

    STableMeta *tbMeta = pCache->pMeta;

    /*
     * A requested column sample makes the meta fetch necessary even when the table meta itself is
     * cached: the same vnode response carries the sample, and the meta write is idempotent.
     */
    STableRangeReq *pRangeReq = ctgFindTableRangeReq(pJob, pName);
    /* A multi-vgroup value-range sort only exists for a super-table; an ordinal table samples
     * its sort bounds at task creation, so do not force a vnode meta fetch for it. */
    bool sortKeyOnRegTable = NULL != pRangeReq &&
                             (pRangeReq->flags & (TABLE_COLUMN_RANGE_FLAG_SORT_KEY |
                                                  TABLE_COLUMN_RANGE_FLAG_TIME_RANGE)) &&
                             TSDB_SUPER_TABLE != tbMeta->tableType;
    if (NULL != pRangeReq && !sortKeyOnRegTable) {
      bool needSample = true;
      if (NULL != pCache->pColumnRanges) {
        int32_t rangeNum = (int32_t)taosArrayGetSize(pCache->pColumnRanges);
        for (int32_t k = 0; k < rangeNum; ++k) {
          SCtgColumnRange *pRange = taosArrayGet(pCache->pColumnRanges, k);
          if (NULL != pRange && 0 == taosStrcasecmp(pRange->colName, pRangeReq->colName) &&
              (taosGetTimestampMs() - pRange->sampledAtMs) <= CTG_COLUMN_RANGE_TTL_MS) {
            needSample = false;
            break;
          }
        }
      }
      if (needSample) {
        int8_t tbType = tbMeta->tableType;
        CTG_UNLOCK(CTG_READ, &pCache->metaLock);
        taosHashRelease(dbCache->tbCache, pCache);
        CTG_FLAG_SET_STB(flag, tbType);
        CTG_ERR_JRET(ctgAddFetch(&ctx->pFetchs, dbIdx, i, fetchIdx, baseResIdx + i, flag));
        if (NULL == taosArrayPush(ctx->pResList, &(SMetaData){0})) {
          CTG_ERR_JRET(terrno);
        }
        CTG_META_NHIT_INC();
        continue;
      }
    }

    if (ctgIsCachedMetaTouchedByTxn(pConn, pName, tbMeta)) {
      // Batch meta txn: the committed meta in the shared cache is stale for this txn, fetch it with the txnId
      CTG_UNLOCK(CTG_READ, &pCache->metaLock);
      taosHashRelease(dbCache->tbCache, pCache);

      ctgDebug("tb:%s, cached meta is stale for txn:%" PRId64 ", treat as miss, db:%s", pName->tname,
               (int64_t)pConn->txnId, dbFName);

      CTG_ERR_JRET(ctgAddFetch(&ctx->pFetchs, dbIdx, i, fetchIdx, baseResIdx + i, flag));
      if (NULL == taosArrayPush(ctx->pResList, &(SMetaData){0})) {
        CTG_ERR_JRET(terrno);
      }

      CTG_META_NHIT_INC();

      continue;
    }

    CTG_META_HIT_INC(tbMeta->tableType);

    SCtgTbMetaCtx nctx = {0};
    nctx.flag = flag;
    nctx.tbInfo.inCache = true;
    nctx.tbInfo.dbId = dbCache->dbId;
    nctx.tbInfo.suid = tbMeta->suid;
    nctx.tbInfo.tbType = tbMeta->tableType;

    SMetaRes    res = {0};
    STableMeta *pTableMeta = NULL;
    if (tbMeta->tableType != TSDB_CHILD_TABLE && tbMeta->tableType != TSDB_VIRTUAL_CHILD_TABLE) {
      int32_t schemaExtSize = 0;
      int32_t colRefSize = 0;
      int32_t tagRefSize = 0;
      int32_t metaSize = CTG_META_SIZE(tbMeta);
      if (withExtSchema(tbMeta->tableType) && tbMeta->schemaExt != NULL) {
        schemaExtSize = tbMeta->tableInfo.numOfColumns * sizeof(SSchemaExt);
      }
      if (hasColRef(tbMeta->tableType) && tbMeta->colRef) {
        colRefSize = tbMeta->numOfColRefs * sizeof(SColRef);
      }
      if (hasTagRef(tbMeta->tableType) && tbMeta->tagRef != NULL && tbMeta->numOfTagRefs > 0) {
        tagRefSize = tbMeta->numOfTagRefs * sizeof(SColRef);
      }
      
      pTableMeta = taosMemoryCalloc(1, metaSize + schemaExtSize + colRefSize + tagRefSize);
      if (NULL == pTableMeta) {
        ctgReleaseTbMetaToCache(pCtg, dbCache, pCache);
        CTG_ERR_RET(terrno);
      }

      TAOS_MEMCPY(pTableMeta, tbMeta, metaSize);
      pTableMeta->seriesEntries = NULL;
      memset(&pTableMeta->referenceExt, 0, sizeof(pTableMeta->referenceExt));
      if (withExtSchema(tbMeta->tableType) && tbMeta->schemaExt != NULL) {
        pTableMeta->schemaExt = (SSchemaExt *)((char *)pTableMeta + metaSize);
        TAOS_MEMCPY(pTableMeta->schemaExt, tbMeta->schemaExt, schemaExtSize);
      } else {
        pTableMeta->schemaExt = NULL;
      }
      if (hasColRef(tbMeta->tableType) && tbMeta->colRef) {
        pTableMeta->colRef = (SColRef *)((char *)pTableMeta + metaSize + schemaExtSize);
        pTableMeta->numOfColRefs = tbMeta->numOfColRefs;
        TAOS_MEMCPY(pTableMeta->colRef, tbMeta->colRef, colRefSize);
        code = queryCloneColRefTagConds(tbMeta->colRef, tbMeta->numOfColRefs, pTableMeta->colRef);
        if (TSDB_CODE_SUCCESS != code) {
          queryFreeTableMeta(pTableMeta);
          CTG_UNLOCK(CTG_READ, &pCache->metaLock);
          taosHashRelease(dbCache->tbCache, pCache);
          CTG_ERR_JRET(code);
        }
      } else {
        pTableMeta->colRef = NULL;
      }
      if (hasTagRef(tbMeta->tableType) && tbMeta->tagRef != NULL && tbMeta->numOfTagRefs > 0) {
        pTableMeta->tagRef = (SColRef *)((char *)pTableMeta + metaSize + schemaExtSize + colRefSize);
        pTableMeta->numOfTagRefs = tbMeta->numOfTagRefs;
        TAOS_MEMCPY(pTableMeta->tagRef, tbMeta->tagRef, tagRefSize);
        code = queryCloneColRefTagConds(tbMeta->tagRef, tbMeta->numOfTagRefs, pTableMeta->tagRef);
        if (TSDB_CODE_SUCCESS != code) {
          queryFreeTableMeta(pTableMeta);
          CTG_UNLOCK(CTG_READ, &pCache->metaLock);
          taosHashRelease(dbCache->tbCache, pCache);
          CTG_ERR_JRET(code);
        }
      } else {
        pTableMeta->tagRef = NULL;
      }

      code = tCloneVtableReferenceExt(&tbMeta->referenceExt, &pTableMeta->referenceExt);
      if (code != TSDB_CODE_SUCCESS) {
        queryFreeTableMeta(pTableMeta);
        CTG_UNLOCK(CTG_READ, &pCache->metaLock);
        taosHashRelease(dbCache->tbCache, pCache);
        CTG_ERR_JRET(code);
      }
      code = queryCloneSeriesEntries(tbMeta->seriesEntries, tbMeta->numOfSeries, &pTableMeta->seriesEntries);
      if (TSDB_CODE_SUCCESS != code) {
        queryFreeTableMeta(pTableMeta);
        CTG_UNLOCK(CTG_READ, &pCache->metaLock);
        taosHashRelease(dbCache->tbCache, pCache);
        CTG_ERR_JRET(code);
      }
      if (NULL == pTableMeta->seriesEntries) {
        pTableMeta->numOfSeries = 0;
      }

      CTG_UNLOCK(CTG_READ, &pCache->metaLock);
      taosHashRelease(dbCache->tbCache, pCache);

      ctgDebug("tb:%s, get meta from cache, type:%d, db:%s", pName->tname, pTableMeta->tableType, dbFName);

      res.pRes = pTableMeta;
      if (NULL == taosArrayPush(ctx->pResList, &res)) {
        queryFreeTableMeta(pTableMeta);
        CTG_ERR_JRET(terrno);
      }

      continue;
    }

    // PROCESS FOR CHILD TABLE

    if (lastSuid && tbMeta->suid == lastSuid && lastTableMeta && tbMeta->tableType != TSDB_VIRTUAL_CHILD_TABLE) {
      code = cloneTableMeta(lastTableMeta, &pTableMeta);
      if (code) {
        CTG_UNLOCK(CTG_READ, &pCache->metaLock);
        taosHashRelease(dbCache->tbCache, pCache);
        CTG_ERR_JRET(code);
      }
      
      TAOS_MEMCPY(pTableMeta, tbMeta, sizeof(SCTableMeta));

      CTG_UNLOCK(CTG_READ, &pCache->metaLock);
      taosHashRelease(dbCache->tbCache, pCache);

      ctgDebug("tb:%s, get meta from cache, type:%d, db:%s", pName->tname, pTableMeta->tableType, dbFName);

      res.pRes = pTableMeta;
      if (NULL == taosArrayPush(ctx->pResList, &res)) {
        CTG_ERR_JRET(terrno);
      }

      continue;
    }

    int32_t metaSize = sizeof(SCTableMeta);
    int32_t colRefSize = 0;
    int32_t tagRefSize = 0;
    int32_t rversion = hasColRef(tbMeta->tableType) ? tbMeta->rversion : 1;
    int32_t colRefNum = 0;
    int32_t tagRefNum = 0;
    int32_t seriesNum = tbMeta->tableType == TSDB_VIRTUAL_CHILD_TABLE ? tbMeta->numOfSeries : 0;
    bool    isVirtualChild = tbMeta->tableType == TSDB_VIRTUAL_CHILD_TABLE;
    int32_t ownColsNum = 0;
    int32_t ownTagsNum = 0;
    SSeriesEntry *tmpSeries = NULL;

    pTableMeta = taosMemoryCalloc(1, metaSize);
    if (NULL == pTableMeta) {
      ctgReleaseTbMetaToCache(pCtg, dbCache, pCache);
      CTG_ERR_RET(terrno);
    }

    if (hasColRef(tbMeta->tableType) && tbMeta->colRef != NULL) {
      colRefSize = tbMeta->numOfColRefs * sizeof(SColRef);
      colRefNum = tbMeta->numOfColRefs;
      tmpRefNum = colRefNum;
      taosMemoryFreeClear(tmpRef);
      tmpRef = taosMemoryMalloc(colRefSize);
      if (NULL == tmpRef) {
        ctgReleaseTbMetaToCache(pCtg, dbCache, pCache);
        CTG_ERR_RET(terrno);
      }
      TAOS_MEMCPY(tmpRef, tbMeta->colRef, colRefSize);
      int32_t cloneCode = queryCloneColRefTagConds(tbMeta->colRef, colRefNum, tmpRef);
      if (TSDB_CODE_SUCCESS != cloneCode) {
        taosMemoryFreeClear(tmpRef);
        ctgReleaseTbMetaToCache(pCtg, dbCache, pCache);
        CTG_ERR_RET(cloneCode);
      }
    }
    if (hasTagRef(tbMeta->tableType) && tbMeta->tagRef != NULL && tbMeta->numOfTagRefs > 0) {
      tagRefSize = tbMeta->numOfTagRefs * sizeof(SColRef);
      tagRefNum = tbMeta->numOfTagRefs;
      tmpTagRefNum = tagRefNum;
      tmpTagRef = taosMemoryMalloc(tagRefSize);
      if (NULL == tmpTagRef) {
        queryFreeColRefTagConds(tmpRef, colRefNum);
        taosMemoryFreeClear(tmpRef);
        ctgReleaseTbMetaToCache(pCtg, dbCache, pCache);
        CTG_ERR_RET(terrno);
      }
      TAOS_MEMCPY(tmpTagRef, tbMeta->tagRef, tagRefSize);
      int32_t cloneCode = queryCloneColRefTagConds(tbMeta->tagRef, tagRefNum, tmpTagRef);
      if (TSDB_CODE_SUCCESS != cloneCode) {
        queryFreeColRefTagConds(tmpRef, colRefNum);
        taosMemoryFreeClear(tmpRef);
        taosMemoryFreeClear(tmpTagRef);
        ctgReleaseTbMetaToCache(pCtg, dbCache, pCache);
        CTG_ERR_RET(cloneCode);
      }
    }

    // vchild own (extension) columns, packed behind colRef/tagRef in the cached block
    if (isVirtualChild && tbMeta->numOfOwnCols > 0 && tbMeta->ownSchemas) {
      ownColsNum = tbMeta->numOfOwnCols;
      taosMemoryFreeClear(tmpOwnSchemas);
      taosMemoryFreeClear(tmpOwnSchemaExt);
      taosMemoryFreeClear(tmpOwnTagSchemas);
      tmpOwnSchemas = taosMemoryMalloc(ownColsNum * sizeof(SSchema));
      if (NULL == tmpOwnSchemas) {
        queryFreeColRefTagConds(tmpRef, colRefNum);
        queryFreeColRefTagConds(tmpTagRef, tagRefNum);
        taosMemoryFreeClear(tmpRef);
        taosMemoryFreeClear(tmpTagRef);
        taosMemoryFreeClear(pTableMeta);
        ctgReleaseTbMetaToCache(pCtg, dbCache, pCache);
        CTG_ERR_RET(terrno);
      }
      TAOS_MEMCPY(tmpOwnSchemas, tbMeta->ownSchemas, ownColsNum * sizeof(SSchema));
    }
    // Own-column ext (decimal typeMod)  -  see ctgCopyTbMeta. Without it the stb-merge drops every own
    // column's typeMod, so a decimal own column read from cache is seen as DECIMAL(0,0) (0x268f).
    if (isVirtualChild && ownColsNum > 0 && tbMeta->ownSchemaExt != NULL) {
      taosMemoryFreeClear(tmpOwnSchemaExt);
      tmpOwnSchemaExt = taosMemoryMalloc(ownColsNum * sizeof(SSchemaExt));
      if (NULL == tmpOwnSchemaExt) {
        queryFreeColRefTagConds(tmpRef, colRefNum);
        queryFreeColRefTagConds(tmpTagRef, tagRefNum);
        taosMemoryFreeClear(tmpRef);
        taosMemoryFreeClear(tmpTagRef);
        taosMemoryFreeClear(tmpOwnSchemas);
        taosMemoryFreeClear(tmpOwnSchemaExt);
        taosMemoryFreeClear(pTableMeta);
        ctgReleaseTbMetaToCache(pCtg, dbCache, pCache);
        CTG_ERR_RET(terrno);
      }
      TAOS_MEMCPY(tmpOwnSchemaExt, tbMeta->ownSchemaExt, ownColsNum * sizeof(SSchemaExt));
    }

    // vchild own (extension) tags, packed behind own columns in the cached block
    if (isVirtualChild && tbMeta->numOfOwnTags > 0 && tbMeta->ownTagSchemas) {
      ownTagsNum = tbMeta->numOfOwnTags;
      taosMemoryFreeClear(tmpOwnTagSchemas);
      tmpOwnTagSchemas = taosMemoryMalloc(ownTagsNum * sizeof(SSchema));
      if (NULL == tmpOwnTagSchemas) {
        queryFreeColRefTagConds(tmpRef, colRefNum);
        queryFreeColRefTagConds(tmpTagRef, tagRefNum);
        taosMemoryFreeClear(tmpRef);
        taosMemoryFreeClear(tmpTagRef);
        taosMemoryFreeClear(tmpOwnSchemas);
        taosMemoryFreeClear(tmpOwnSchemaExt);
        taosMemoryFreeClear(pTableMeta);
        ctgReleaseTbMetaToCache(pCtg, dbCache, pCache);
        CTG_ERR_RET(terrno);
      }
      TAOS_MEMCPY(tmpOwnTagSchemas, tbMeta->ownTagSchemas, ownTagsNum * sizeof(SSchema));
    }

    if (seriesNum > 0 && tbMeta->seriesEntries) {
      int32_t cloneCode = queryCloneSeriesEntries(tbMeta->seriesEntries, seriesNum, &tmpSeries);
      if (TSDB_CODE_SUCCESS != cloneCode) {
        queryFreeColRefTagConds(tmpRef, colRefNum);
        queryFreeColRefTagConds(tmpTagRef, tagRefNum);
        taosMemoryFreeClear(tmpRef);
        taosMemoryFreeClear(tmpTagRef);
        taosMemoryFreeClear(tmpOwnSchemas);
        taosMemoryFreeClear(tmpOwnSchemaExt);
        taosMemoryFreeClear(tmpOwnTagSchemas);
        taosMemoryFreeClear(pTableMeta);
        ctgReleaseTbMetaToCache(pCtg, dbCache, pCache);
        CTG_ERR_RET(cloneCode);
      }
      if (NULL == tmpSeries) {
        seriesNum = 0;
      }
    }

    if (tbMeta->tableType == TSDB_VIRTUAL_CHILD_TABLE) {
      int32_t referenceCode = tCloneVtableReferenceExt(&tbMeta->referenceExt, &tmpReferenceExt);
      if (referenceCode != TSDB_CODE_SUCCESS) {
        queryFreeColRefTagConds(tmpRef, colRefNum);
        queryFreeColRefTagConds(tmpTagRef, tagRefNum);
        taosMemoryFree(tmpRef);
        taosMemoryFree(tmpTagRef);
        taosMemoryFree(tmpOwnSchemas);
        taosMemoryFree(tmpOwnSchemaExt);
        taosMemoryFree(tmpOwnTagSchemas);
        queryFreeSeriesEntries(tmpSeries, seriesNum);
        taosMemoryFree(pTableMeta);
        ctgReleaseTbMetaToCache(pCtg, dbCache, pCache);
        CTG_ERR_RET(referenceCode);
      }
    }
    TAOS_MEMCPY(pTableMeta, tbMeta, metaSize);

    CTG_UNLOCK(CTG_READ, &pCache->metaLock);
    taosHashRelease(dbCache->tbCache, pCache);

    ctgDebug("ctb:%s, get meta from cache, will continue to get its stb meta, type:%d, db:%s", pName->tname,
             nctx.tbInfo.tbType, dbFName);

    char *stName = taosHashAcquire(dbCache->stbCache, &pTableMeta->suid, sizeof(pTableMeta->suid));
    if (NULL == stName) {
      ctgDebug("stb:0x%" PRIx64 ", not in cache, db:%s", pTableMeta->suid, dbFName);
      CTG_ERR_JRET(ctgAddFetch(&ctx->pFetchs, dbIdx, i, fetchIdx, baseResIdx + i, flag));
      if (NULL == taosArrayPush(ctx->pResList, &(SMetaRes){0})) {
        CTG_ERR_JRET(terrno);
      }
      taosMemoryFreeClear(pTableMeta);
      queryFreeColRefTagConds(tmpRef, colRefNum);
      queryFreeColRefTagConds(tmpTagRef, tagRefNum);
      taosMemoryFreeClear(tmpRef);
      taosMemoryFreeClear(tmpTagRef);
      taosMemoryFreeClear(tmpOwnSchemas);
      taosMemoryFreeClear(tmpOwnSchemaExt);
      taosMemoryFreeClear(tmpOwnTagSchemas);
      queryFreeSeriesEntries(tmpSeries, seriesNum);
      tFreeVtableReferenceExt(&tmpReferenceExt);

      CTG_META_NHIT_INC();
      continue;
    }

    pCache = taosHashAcquire(dbCache->tbCache, stName, strlen(stName));
    if (NULL == pCache) {
      ctgDebug("stb:0x%" PRIx64 ", name:%s not in cache, db:%s", pTableMeta->suid, stName, dbFName);
      taosHashRelease(dbCache->stbCache, stName);

      CTG_ERR_JRET(ctgAddFetch(&ctx->pFetchs, dbIdx, i, fetchIdx, baseResIdx + i, flag));
      if (NULL == taosArrayPush(ctx->pResList, &(SMetaRes){0})) {
        CTG_ERR_JRET(terrno);
      }
      taosMemoryFreeClear(pTableMeta);
      queryFreeColRefTagConds(tmpRef, colRefNum);
      queryFreeColRefTagConds(tmpTagRef, tagRefNum);
      taosMemoryFreeClear(tmpRef);
      taosMemoryFreeClear(tmpTagRef);
      taosMemoryFreeClear(tmpOwnSchemas);
      taosMemoryFreeClear(tmpOwnSchemaExt);
      taosMemoryFreeClear(tmpOwnTagSchemas);
      queryFreeSeriesEntries(tmpSeries, seriesNum);
      tFreeVtableReferenceExt(&tmpReferenceExt);

      CTG_META_NHIT_INC();
      
      continue;
    }

    taosHashRelease(dbCache->stbCache, stName);

    CTG_LOCK(CTG_READ, &pCache->metaLock);
    if (NULL == pCache->pMeta) {
      ctgDebug("stb:0x%" PRIx64 ", meta not in cache, db:%s", pTableMeta->suid, dbFName);
      CTG_UNLOCK(CTG_READ, &pCache->metaLock);
      taosHashRelease(dbCache->tbCache, pCache);

      CTG_ERR_JRET(ctgAddFetch(&ctx->pFetchs, dbIdx, i, fetchIdx, baseResIdx + i, flag));
      if (NULL == taosArrayPush(ctx->pResList, &(SMetaRes){0})) {
        CTG_ERR_JRET(terrno);
      }
      
      taosMemoryFreeClear(pTableMeta);
      queryFreeColRefTagConds(tmpRef, colRefNum);
      queryFreeColRefTagConds(tmpTagRef, tagRefNum);
      taosMemoryFreeClear(tmpRef);
      taosMemoryFreeClear(tmpTagRef);
      taosMemoryFreeClear(tmpOwnSchemas);
      taosMemoryFreeClear(tmpOwnSchemaExt);
      taosMemoryFreeClear(tmpOwnTagSchemas);
      queryFreeSeriesEntries(tmpSeries, seriesNum);
      tFreeVtableReferenceExt(&tmpReferenceExt);

      CTG_META_NHIT_INC();
      continue;
    }

    STableMeta *stbMeta = pCache->pMeta;
    if (stbMeta->suid != nctx.tbInfo.suid) {
      CTG_UNLOCK(CTG_READ, &pCache->metaLock);
      taosHashRelease(dbCache->tbCache, pCache);

      ctgError("stb:0x%" PRIx64 ", suid in stbCache mis-match, expected suid:0x%" PRIx64, stbMeta->suid,
               nctx.tbInfo.suid);

      CTG_ERR_JRET(ctgAddFetch(&ctx->pFetchs, dbIdx, i, fetchIdx, baseResIdx + i, flag));
      if (NULL == taosArrayPush(ctx->pResList, &(SMetaRes){0})) {
        CTG_ERR_JRET(terrno);
      }
      
      taosMemoryFreeClear(pTableMeta);
      queryFreeColRefTagConds(tmpRef, colRefNum);
      queryFreeColRefTagConds(tmpTagRef, tagRefNum);
      taosMemoryFreeClear(tmpRef);
      taosMemoryFreeClear(tmpTagRef);
      taosMemoryFreeClear(tmpOwnSchemas);
      taosMemoryFreeClear(tmpOwnSchemaExt);
      taosMemoryFreeClear(tmpOwnTagSchemas);
      queryFreeSeriesEntries(tmpSeries, seriesNum);
      tFreeVtableReferenceExt(&tmpReferenceExt);

      CTG_META_NHIT_INC();
      continue;
    }

    int32_t schemaExtSize = 0;
    if (withExtSchema(stbMeta->tableType) && stbMeta->schemaExt != NULL) {
      schemaExtSize = stbMeta->tableInfo.numOfColumns * sizeof(SSchemaExt);
    }
    metaSize = CTG_META_SIZE(stbMeta);
    // Grow the block to hold the stb head + schema (+ schemaExt) only; for a virtual
    // child the refs and own columns are attached by ctgMergeVctbOwnMeta below.
    STableMeta* pTmp = taosMemoryRealloc(pTableMeta, metaSize + schemaExtSize);
    if (NULL == pTmp) {
      ctgReleaseTbMetaToCache(pCtg, dbCache, pCache);
      queryFreeColRefTagConds(tmpRef, colRefNum);
      queryFreeColRefTagConds(tmpTagRef, tagRefNum);
      taosMemoryFreeClear(tmpRef);
      taosMemoryFreeClear(tmpTagRef);
      taosMemoryFreeClear(tmpOwnSchemas);
      taosMemoryFreeClear(tmpOwnSchemaExt);
      taosMemoryFreeClear(tmpOwnTagSchemas);
      queryFreeSeriesEntries(tmpSeries, seriesNum);
      tFreeVtableReferenceExt(&tmpReferenceExt);
      taosMemoryFreeClear(pTableMeta);
      CTG_ERR_RET(terrno);
    }
    pTableMeta = pTmp;

    TAOS_MEMCPY(&pTableMeta->numOfColRefs, &stbMeta->numOfColRefs, metaSize - sizeof(SCTableMeta));
    if (withExtSchema(stbMeta->tableType) && stbMeta->schemaExt != NULL) {
      pTableMeta->schemaExt = (SSchemaExt *)((char *)pTableMeta + metaSize);
      TAOS_MEMCPY(pTableMeta->schemaExt, stbMeta->schemaExt, schemaExtSize);
    } else {
      pTableMeta->schemaExt = NULL;
    }

    if (isVirtualChild) {
      // Merge the cached vchild data (refs + own columns) into the fresh stb copy. The
      // stack SVCTableMeta only borrows the tmp buffers; ownership of the tagCondJson
      // strings transfers to the merged meta, the tmp buffers themselves are freed below.
      SVCTableMeta vctbMeta = {0};
      vctbMeta.numOfColRefs = colRefNum;
      vctbMeta.colRef = tmpRef;
      vctbMeta.numOfTagRefs = tagRefNum;
      vctbMeta.tagRef = tmpTagRef;
      vctbMeta.rversion = rversion;
      vctbMeta.numOfOwnCols = ownColsNum;
      vctbMeta.ownSchemas = tmpOwnSchemas;
      vctbMeta.ownSchemaExt = tmpOwnSchemaExt;
      vctbMeta.numOfOwnTags = ownTagsNum;
      vctbMeta.ownTagSchemas = tmpOwnTagSchemas;
      code = ctgMergeVctbOwnMeta(&pTableMeta, &vctbMeta);
      if (TSDB_CODE_SUCCESS != code) {
        ctgReleaseTbMetaToCache(pCtg, dbCache, pCache);
        queryFreeColRefTagConds(tmpRef, colRefNum);
        queryFreeColRefTagConds(tmpTagRef, tagRefNum);
        taosMemoryFreeClear(tmpRef);
        taosMemoryFreeClear(tmpTagRef);
        taosMemoryFreeClear(tmpOwnSchemas);
        taosMemoryFreeClear(tmpOwnSchemaExt);
        taosMemoryFreeClear(tmpOwnTagSchemas);
        queryFreeSeriesEntries(tmpSeries, seriesNum);
        tFreeVtableReferenceExt(&tmpReferenceExt);
        taosMemoryFreeClear(pTableMeta);
        CTG_ERR_RET(code);
      }
    } else {
      pTableMeta->colRef = NULL;
      pTableMeta->tagRef = NULL;
      pTableMeta->numOfTagRefs = 0;
      pTableMeta->rversion = rversion;
    }
    taosMemoryFreeClear(tmpRef);
    taosMemoryFreeClear(tmpTagRef);
    taosMemoryFreeClear(tmpOwnSchemas);
    taosMemoryFreeClear(tmpOwnSchemaExt);
    taosMemoryFreeClear(tmpOwnTagSchemas);

    pTableMeta->referenceExt = tmpReferenceExt;
    memset(&tmpReferenceExt, 0, sizeof(tmpReferenceExt));
    // Restore series (saved before merge)
    if (seriesNum > 0 && tmpSeries) {
      pTableMeta->numOfSeries = seriesNum;
      pTableMeta->seriesEntries = tmpSeries;
    } else {
      pTableMeta->numOfSeries = 0;
      pTableMeta->seriesEntries = NULL;
    }

    CTG_UNLOCK(CTG_READ, &pCache->metaLock);
    taosHashRelease(dbCache->tbCache, pCache);

    CTG_META_HIT_INC(pTableMeta->tableType);

    res.pRes = pTableMeta;
    if (NULL == taosArrayPush(ctx->pResList, &res)) {
      CTG_ERR_JRET(terrno);
    }

    lastSuid = pTableMeta->suid;
    lastTableMeta = pTableMeta;
  }

_return:
  tFreeVtableReferenceExt(&tmpReferenceExt);
  queryFreeColRefTagConds(tmpRef, tmpRefNum);
  queryFreeColRefTagConds(tmpTagRef, tmpTagRefNum);
  taosMemoryFreeClear(tmpRef);
  taosMemoryFreeClear(tmpTagRef);
  taosMemoryFreeClear(tmpOwnSchemas);
  taosMemoryFreeClear(tmpOwnSchemaExt);
  taosMemoryFreeClear(tmpOwnTagSchemas);
  ctgReleaseDBCache(pCtg, dbCache);

  return code;
}

int32_t ctgRemoveTbMetaFromCache(SCatalog *pCtg, SName *pTableName, bool syncReq, bool related) {
  int32_t       code = 0;
  STableMeta   *tblMeta = NULL;
  SCtgTbMetaCtx tbCtx = {0};
  tbCtx.flag = CTG_FLAG_UNKNOWN_STB;
  tbCtx.pName = pTableName;

  CTG_ERR_JRET(ctgReadTbMetaFromCache(pCtg, &tbCtx, &tblMeta));

  if (NULL != tblMeta) {
    char dbFName[TSDB_DB_FNAME_LEN];
    (void)tNameGetFullDbName(pTableName, dbFName);

    if (TSDB_SUPER_TABLE == tblMeta->tableType) {
      CTG_ERR_JRET(ctgDropStbMetaEnqueue(pCtg, dbFName, tbCtx.tbInfo.dbId, pTableName->tname, tblMeta->suid, syncReq));
    } else if (TSDB_CHILD_TABLE == tblMeta->tableType || TSDB_VIRTUAL_CHILD_TABLE == tblMeta->tableType) {
      CTG_ERR_JRET(ctgDropTbMetaEnqueue(pCtg, dbFName, tbCtx.tbInfo.dbId, pTableName->tname, syncReq));
      CTG_ERR_JRET(ctgDropStbMetaEnqueue(pCtg, dbFName, tbCtx.tbInfo.dbId, NULL, tblMeta->suid, syncReq));    
    } else {
      CTG_ERR_JRET(ctgDropTbMetaEnqueue(pCtg, dbFName, tbCtx.tbInfo.dbId, pTableName->tname, syncReq));
    }
  } else {
    ctgDebug("table already not in cache, db:%s, tblName:%s", pTableName->dbname, pTableName->tname);
  }

  CTG_ERR_JRET(ctgDropTSMAForTbEnqueue(pCtg, pTableName, syncReq));

_return:

  queryFreeTableMeta(tblMeta);

  CTG_RET(code);
}

int32_t ctgGetTbNamesFromCache(SCatalog *pCtg, SRequestConnInfo *pConn, SCtgTbNamesCtx *ctx, int32_t dbIdx,
                               int32_t *fetchIdx, int32_t baseResIdx, SArray *pList) {
  int32_t     tbNum = taosArrayGetSize(pList);
  char        dbFName[TSDB_DB_FNAME_LEN] = {0};
  int32_t     flag = CTG_FLAG_UNKNOWN_STB;
  int32_t     code = TSDB_CODE_SUCCESS;
  uint64_t    lastSuid = 0;
  STableMeta *lastTableMeta = NULL;
  SName      *pName = taosArrayGet(pList, 0);
  if (NULL == pName) {
    ctgError("fail to get the 0th SName from tableList, tableNum:%d", (int32_t)taosArrayGetSize(pList));
    CTG_ERR_JRET(TSDB_CODE_CTG_INVALID_INPUT);
  }

  if (IS_SYS_DBNAME(pName->dbname)) {
    CTG_FLAG_SET_SYS_DB(flag);
    tstrncpy(dbFName, pName->dbname, sizeof(dbFName));
  } else {
    (void)tNameGetFullDbName(pName, dbFName);
  }

  ctgDebug("db:%s, not in cache", dbFName);
  for (int32_t i = 0; i < tbNum; ++i) {
    CTG_ERR_JRET(ctgAddFetch(&ctx->pFetchs, dbIdx, i, fetchIdx, baseResIdx + i, flag));
    if (NULL == taosArrayPush(ctx->pResList, &(SMetaData){0})) {
      CTG_ERR_JRET(terrno);
    }
  }

_return:
  return code;
}

int32_t ctgGetTbHashVgroupFromCache(SCatalog *pCtg, const SName *pTableName, SVgroupInfo **pVgroup) {
  if (IS_SYS_DBNAME(pTableName->dbname)) {
    ctgError("no valid vgInfo for db, dbname:%s", pTableName->dbname);
    CTG_ERR_RET(TSDB_CODE_CTG_INVALID_INPUT);
  }

  SCtgDBCache *dbCache = NULL;
  int32_t      code = 0;
  char         dbFName[TSDB_DB_FNAME_LEN] = {0};
  (void)tNameGetFullDbName(pTableName, dbFName);

  CTG_ERR_RET(ctgAcquireVgInfoFromCache(pCtg, dbFName, &dbCache));

  if (NULL == dbCache) {
    *pVgroup = NULL;
    return TSDB_CODE_SUCCESS;
  }

  *pVgroup = taosMemoryCalloc(1, sizeof(SVgroupInfo));
  if (NULL == *pVgroup) {
    CTG_ERR_JRET(terrno);
  }
  CTG_ERR_JRET(ctgGetVgInfoFromHashValue(pCtg, NULL, dbCache->vgCache.vgInfo, pTableName, *pVgroup));

_return:

  if (dbCache) {
    ctgReleaseVgInfoToCache(pCtg, dbCache);
  }

  if (code) {
    taosMemoryFreeClear(*pVgroup);
  }

  CTG_RET(code);
}


int32_t ctgGetViewsFromCache(SCatalog *pCtg, SRequestConnInfo *pConn, SCtgViewsCtx *ctx, int32_t dbIdx,
                               int32_t *fetchIdx, int32_t baseResIdx, SArray *pList) {
  int32_t     tbNum = taosArrayGetSize(pList);
  char        dbFName[TSDB_DB_FNAME_LEN] = {0};
  int32_t     flag = CTG_FLAG_UNKNOWN_STB;
  uint64_t    lastSuid = 0;
  STableMeta *lastTableMeta = NULL;
  int32_t     code = TSDB_CODE_SUCCESS;
  SName      *pName = taosArrayGet(pList, 0);
  if (NULL == pName) {
    ctgError("fail to get the 0th SName from viewList, viewNum:%d", (int32_t)taosArrayGetSize(pList));
    return TSDB_CODE_CTG_INVALID_INPUT;
  }

  if (IS_SYS_DBNAME(pName->dbname)) {
    CTG_FLAG_SET_SYS_DB(flag);
    tstrncpy(dbFName, pName->dbname, sizeof(dbFName));
  } else {
    (void)tNameGetFullDbName(pName, dbFName);
  }

  SCtgDBCache *dbCache = NULL;
  SCtgViewCache *pCache = NULL;
  CTG_ERR_RET(ctgAcquireDBCache(pCtg, dbFName, &dbCache));

  if (NULL == dbCache) {
    ctgDebug("db:%s, not in cache", dbFName);
    for (int32_t i = 0; i < tbNum; ++i) {
      CTG_ERR_RET(ctgAddFetch(&ctx->pFetchs, dbIdx, i, fetchIdx, baseResIdx + i, flag));
      if (NULL == taosArrayPush(ctx->pResList, &(SMetaData){0})) {
        CTG_ERR_RET(terrno);
      }
    }

    return TSDB_CODE_SUCCESS;
  }

  for (int32_t i = 0; i < tbNum; ++i) {
    pName = taosArrayGet(pList, i);
    if (NULL == pName) {
      ctgError("fail to get the %dth SName from viewList, viewNum:%d", i, (int32_t)taosArrayGetSize(pList));
      CTG_ERR_JRET(TSDB_CODE_CTG_INVALID_INPUT);
    }

    pCache = taosHashAcquire(dbCache->viewCache, pName->tname, strlen(pName->tname));
    if (NULL == pCache) {
      ctgDebug("view:%s, view not in cache, db:%s", pName->tname, dbFName);
      CTG_ERR_JRET(ctgAddFetch(&ctx->pFetchs, dbIdx, i, fetchIdx, baseResIdx + i, flag));
      if (NULL == taosArrayPush(ctx->pResList, &(SMetaRes){0})) {
        CTG_ERR_JRET(terrno);
      }
      CTG_CACHE_NHIT_INC(CTG_CI_VIEW, 1);

      continue;
    }

    CTG_LOCK(CTG_READ, &pCache->viewLock);
    if (NULL == pCache->pMeta) {
      CTG_UNLOCK(CTG_READ, &pCache->viewLock);
      taosHashRelease(dbCache->viewCache, pCache);
      ctgDebug("view:%s, meta not in cache, db:%s", pName->tname, dbFName);
      CTG_ERR_JRET(ctgAddFetch(&ctx->pFetchs, dbIdx, i, fetchIdx, baseResIdx + i, flag));
      if (NULL == taosArrayPush(ctx->pResList, &(SMetaRes){0})) {
        CTG_ERR_JRET(terrno);
      }
      CTG_CACHE_NHIT_INC(CTG_CI_VIEW, 1);

      continue;
    }

    CTG_CACHE_HIT_INC(CTG_CI_VIEW, 1);

    SMetaRes    res = {0};
    SViewMeta  *pViewMeta = taosMemoryCalloc(1, sizeof(SViewMeta));
    if (NULL == pViewMeta) {
      ctgReleaseViewMetaToCache(pCtg, dbCache, pCache);
      CTG_ERR_RET(terrno);
    }

    TAOS_MEMCPY(pViewMeta, pCache->pMeta, sizeof(*pViewMeta));
    pViewMeta->querySql = tstrdup(pCache->pMeta->querySql);
    pViewMeta->createUser = tstrdup(pCache->pMeta->createUser);
    if (NULL == pViewMeta->querySql || NULL == pViewMeta->createUser) {
      ctgReleaseViewMetaToCache(pCtg, dbCache, pCache);
      pViewMeta->pSchema = NULL;
      taosMemoryFree(pViewMeta->querySql);
      taosMemoryFree(pViewMeta->createUser);
      taosMemoryFree(pViewMeta);
      CTG_ERR_RET(terrno);
    }
    pViewMeta->pSchema = taosMemoryMalloc(pViewMeta->numOfCols * sizeof(SSchema));
    if (pViewMeta->pSchema == NULL) {
      ctgReleaseViewMetaToCache(pCtg, dbCache, pCache);
      ctgFreeSViewMeta(pViewMeta);
      taosMemoryFree(pViewMeta);
      CTG_ERR_RET(terrno);
    }
    TAOS_MEMCPY(pViewMeta->pSchema, pCache->pMeta->pSchema, pViewMeta->numOfCols * sizeof(SSchema));

    CTG_UNLOCK(CTG_READ, &pCache->viewLock);
    taosHashRelease(dbCache->viewCache, pCache);

    ctgDebug("view:%s, get meta from cache, db:%s", pName->tname, dbFName);

    res.pRes = pViewMeta;
    if (NULL == taosArrayPush(ctx->pResList, &res)) {
      CTG_ERR_JRET(terrno);
    }
  }

_return:

  ctgReleaseDBCache(pCtg, dbCache);

  return code;
}

int32_t ctgGetTbTSMAFromCache(SCatalog* pCtg, SCtgTbTSMACtx* pCtx, int32_t dbIdx, int32_t* fetchIdx, int32_t baseResIdx,
                              SArray* pList) {
  int32_t        code = 0;
  SCtgDBCache *  dbCache = NULL;
  SCtgTSMACache *pCache = NULL;
  char           dbFName[TSDB_DB_FNAME_LEN] = {0};
  int32_t        flag = CTG_FLAG_UNKNOWN_STB;
  uint64_t       lastSuid = 0;
  STableMeta *   pTableMeta = NULL;
  int32_t        tbNum = taosArrayGetSize(pList);
  SCtgTbCache *  pTbCache = NULL;
  SName *        pName = taosArrayGet(pList, 0);
  if (NULL == pName) {
    ctgError("fail to get the 0th SName from tbTSMAList, num:%d", (int32_t)taosArrayGetSize(pList));
    return TSDB_CODE_CTG_INVALID_INPUT;
  }

  if (IS_SYS_DBNAME(pName->dbname)) {
    return TSDB_CODE_SUCCESS;
  }
  (void)tNameGetFullDbName(pName, dbFName);

  // get db cache
  CTG_ERR_RET(ctgAcquireDBCache(pCtg, dbFName, &dbCache));
  if (!dbCache) {
    ctgTrace("db:%s, db not in cache", dbFName);
    for (int32_t i = 0; i < tbNum; ++i) {
      CTG_ERR_RET(ctgAddTSMAFetch(&pCtx->pFetches, dbIdx, i, fetchIdx, baseResIdx + i, flag, FETCH_TSMA_SOURCE_TB_META, NULL));
      if (NULL == taosArrayPush(pCtx->pResList, &(SMetaData){0})) {
        CTG_ERR_RET(terrno);
      }
    }
    
    return TSDB_CODE_SUCCESS;
  }

  for (int32_t i = 0; i < tbNum; ++i) {
    // get tb cache
    pName = taosArrayGet(pList, i);
    if (NULL == pName) {
      ctgError("fail to get the %dth SName from tbTSMAList, num:%d", i, (int32_t)taosArrayGetSize(pList));
      CTG_ERR_JRET(TSDB_CODE_CTG_INVALID_INPUT);
    }
    
    pTbCache = taosHashAcquire(dbCache->tbCache, pName->tname, strlen(pName->tname));
    if (!pTbCache) {
      ctgDebug("tb:%s.%s not in cache", dbFName, pName->tname);
      CTG_ERR_JRET(ctgAddTSMAFetch(&pCtx->pFetches, dbIdx, i, fetchIdx, baseResIdx + i, flag, FETCH_TSMA_SOURCE_TB_META, NULL));
      if (NULL == taosArrayPush(pCtx->pResList, &(SMetaRes){0})) {
        CTG_ERR_JRET(terrno);
      }
      
      continue;
    }
    
    CTG_LOCK(CTG_READ, &pTbCache->metaLock);
    if (!pTbCache->pMeta) {
      CTG_UNLOCK(CTG_READ, &pTbCache->metaLock);
      ctgDebug("tb:%s.%s not in cache", dbFName, pName->tname);
      
      CTG_ERR_JRET(ctgAddTSMAFetch(&pCtx->pFetches, dbIdx, i, fetchIdx, baseResIdx + i, flag, FETCH_TSMA_SOURCE_TB_META, NULL));
      if (NULL == taosArrayPush(pCtx->pResList, &(SMetaRes){0})) {
        CTG_ERR_JRET(terrno);
      }
      
      taosHashRelease(dbCache->tbCache, pTbCache);
      
      continue;
    }
    uint64_t suid = pTbCache->pMeta->suid;
    int8_t   tbType = pTbCache->pMeta->tableType;
    CTG_UNLOCK(CTG_READ, &pTbCache->metaLock);
    
    taosHashRelease(dbCache->tbCache, pTbCache);
    SName tsmaSourceTbName = *pName;

    // if child table, get stable name
    if (tbType == TSDB_CHILD_TABLE) {
      char* stbName = taosHashAcquire(dbCache->stbCache, &suid, sizeof(uint64_t));
      if (stbName) {
        (void)snprintf(tsmaSourceTbName.tname, TMIN(TSDB_TABLE_NAME_LEN, strlen(stbName) + 1), "%s", stbName);
        taosHashRelease(dbCache->stbCache, stbName);
      } else {
        ctgDebug("suid:0x%" PRIx64 ", stb not in cache, db:%s", suid, dbFName);
        
        CTG_ERR_JRET(ctgAddTSMAFetch(&pCtx->pFetches, dbIdx, i, fetchIdx, baseResIdx + i, flag, FETCH_TSMA_SOURCE_TB_META, NULL));
        if (NULL == taosArrayPush(pCtx->pResList, &(SMetaRes){0})) {
          CTG_ERR_JRET(terrno);
        }
        
        continue;
      }
    }

    // get tsma cache
    pCache = taosHashAcquire(dbCache->tsmaCache, tsmaSourceTbName.tname, strlen(tsmaSourceTbName.tname));
    if (!pCache) {
      if (NULL == taosArrayPush(pCtx->pResList, &(SMetaRes){0})) {
        ctgReleaseTSMAToCache(pCtg, dbCache, pCache);
        CTG_ERR_RET(terrno);
      }
      continue;
    }
    CTG_LOCK(CTG_READ, &pCache->tsmaLock);
    if ((!pCache->pTsmas || pCache->pTsmas->size == 0) && !pCache->retryFetch) {
      if (NULL == taosArrayPush(pCtx->pResList, &(SMetaRes){0})) {
        ctgReleaseTSMAToCache(pCtg, dbCache, pCache);
        CTG_ERR_RET(terrno);
      }
      CTG_UNLOCK(CTG_READ, &pCache->tsmaLock);
      taosHashRelease(dbCache->tsmaCache, pCache);
      continue;
    }

    if (pCache->retryFetch || hasOutOfDateTSMACache(pCache->pTsmas)) {
      CTG_UNLOCK(CTG_READ, &pCache->tsmaLock);
      
      ctgDebug("tsma for tb:%s.%s not in cache", tsmaSourceTbName.tname, dbFName);
      
      CTG_ERR_JRET(ctgAddTSMAFetch(&pCtx->pFetches, dbIdx, i, fetchIdx, baseResIdx + i, flag, FETCH_TB_TSMA, &tsmaSourceTbName));
      if (NULL == taosArrayPush(pCtx->pResList, &(SMetaRes){0})) {
        taosHashRelease(dbCache->tsmaCache, pCache);
        CTG_ERR_JRET(terrno);
      }
      
      CTG_CACHE_NHIT_INC(CTG_CI_TBL_TSMA, 1);
      CTG_LOCK(CTG_WRITE, &pCache->tsmaLock);
      pCache->retryFetch = false;
      CTG_UNLOCK(CTG_WRITE, &pCache->tsmaLock);
      taosHashRelease(dbCache->tsmaCache, pCache);
      continue;
    }

    CTG_CACHE_HIT_INC(CTG_CI_TBL_TSMA, 1);

    STableTSMAInfoRsp *pRsp = taosMemoryCalloc(1, sizeof(STableTSMAInfoRsp));
    if (!pRsp) {
      ctgReleaseTSMAToCache(pCtg, dbCache, pCache);
      CTG_ERR_RET(terrno);
    }
    
    pRsp->pTsmas = taosArrayInit(pCache->pTsmas->size, POINTER_BYTES);
    if (!pRsp->pTsmas) {
      ctgReleaseTSMAToCache(pCtg, dbCache, pCache);
      taosMemoryFreeClear(pRsp);
      CTG_ERR_RET(terrno);
    }
    
    SMetaRes res = {0};
    for (int32_t i = 0; i < pCache->pTsmas->size; ++i) {
      STSMACache *pTsmaOut = NULL;
      STSMACache *pTsmaCache = taosArrayGetP(pCache->pTsmas, i);
      code = tCloneTbTSMAInfo(pTsmaCache, &pTsmaOut);
      if (TSDB_CODE_SUCCESS != code) {
        ctgReleaseTSMAToCache(pCtg, dbCache, pCache);
        tFreeTableTSMAInfoRsp(pRsp);
        taosMemoryFreeClear(pRsp);
        CTG_ERR_RET(code);
      }
      
      if (NULL == taosArrayPush(pRsp->pTsmas, &pTsmaOut)) {
        ctgReleaseTSMAToCache(pCtg, dbCache, pCache);
        tFreeTableTSMAInfoRsp(pRsp);
        taosMemoryFreeClear(pRsp);
        CTG_ERR_RET(terrno);
      }
    }
    res.pRes = pRsp;
    CTG_UNLOCK(CTG_READ, &pCache->tsmaLock);
    taosHashRelease(dbCache->tsmaCache, pCache);
    if (NULL == taosArrayPush(pCtx->pResList, &res)) {
      CTG_ERR_JRET(terrno);
    }
  }

_return:
  
  ctgReleaseDBCache(pCtg, dbCache);
  
  CTG_RET(code);
}

int32_t ctgGetTSMAFromCache(SCatalog* pCtg, SCtgTbTSMACtx* pCtx, SName* pTsmaName) {
  char         dbFName[TSDB_DB_FNAME_LEN] = {0};
  SCtgDBCache *pDbCache = NULL;
  int32_t      code = TSDB_CODE_SUCCESS;
  SMetaRes     res = {0};
  bool         found = false;
  STSMACache * pTsmaOut = NULL;

  (void)tNameGetFullDbName(pTsmaName, dbFName);

  CTG_ERR_RET(ctgAcquireDBCache(pCtg, dbFName, &pDbCache));
  if (!pDbCache) {
    ctgTrace("db:%s, db not in cache", dbFName);
    CTG_RET(code);
  }

  void *pIter = taosHashIterate(pDbCache->tsmaCache, NULL);

  while (pIter && !found) {
    SCtgTSMACache* pCtgCache = pIter;
    
    CTG_LOCK(CTG_READ, &pCtgCache->tsmaLock);
    int32_t size = pCtgCache ?  (pCtgCache->pTsmas ? pCtgCache->pTsmas->size : 0) : 0;
    for (int32_t i = 0; i < size; ++i) {
      STSMACache* pCache = taosArrayGetP(pCtgCache->pTsmas, i);
      if (NULL == pCache) {
        ctgError("fail to the %dth tsma in pTsmas, total:%d", i, size);
        code = TSDB_CODE_CTG_INTERNAL_ERROR;
        break;
      }
      if (memcmp(pCache->name, pTsmaName->tname, TSDB_TABLE_NAME_LEN) == 0) {
        found = true;
        CTG_CACHE_NHIT_INC(CTG_CI_TBL_TSMA, 1);
        code = tCloneTbTSMAInfo(pCache, &pTsmaOut);
        break;
      }
    }
    CTG_UNLOCK(CTG_READ, &pCtgCache->tsmaLock);

    if (TSDB_CODE_SUCCESS != code) {
      break;
    }
    
    pIter = taosHashIterate(pDbCache->tsmaCache, pIter);
  }
  
  taosHashCancelIterate(pDbCache->tsmaCache, pIter);
  
  if (found && code == TSDB_CODE_SUCCESS) {
    res.pRes = taosMemoryCalloc(1, sizeof(STableTSMAInfoRsp));
    if (!res.pRes) {
      tFreeAndClearTableTSMAInfo(pTsmaOut);
      CTG_ERR_JRET(terrno);
    }
    
    STableTSMAInfoRsp* pRsp = res.pRes;
    pRsp->pTsmas = taosArrayInit(1, POINTER_BYTES);
    if (!pRsp->pTsmas) {
      tFreeAndClearTableTSMAInfo(pTsmaOut);
      CTG_ERR_JRET(terrno);
    }

    if (NULL == taosArrayPush(pRsp->pTsmas, &pTsmaOut)) {
      tFreeAndClearTableTSMAInfo(pTsmaOut);
      CTG_ERR_JRET(terrno);
    }
    
    if (NULL == taosArrayPush(pCtx->pResList, &res)) {
      CTG_ERR_JRET(terrno);
    }
  }

_return:

  ctgReleaseDBCache(pCtg, pDbCache);
  
  CTG_RET(code);
}

// ============================================================
// Federated query: external source cache implementation
// ============================================================

// -- helpers -------------------------------------------------

// Called when no concurrent access to pDb is possible:
//   (a) error path on the write thread  -  pDb was never put into pSrc->pDbHash, invisible to readers.
//   (b) freeFp path  -  triggered by ctgFreeExtSourceCacheEntry when the enclosing
//       SExtSourceCacheEntry's hash-node ref-count drops to 0, meaning all readers
//       have already released their taosHashAcquire ref on pSrc->pDbHash and
//       pDb->pTableHash (inner refs are released before the outer ref, which is the
//       precondition for the outer ref-count to drop to 0).
static void ctgFreeExtDbCache(SExtDbCache* pDb) {
  if (NULL == pDb) return;
  void* p = taosHashIterate(pDb->pTableHash, NULL);
  while (p) {
    SExtTableCacheEntry* pEntry = *(SExtTableCacheEntry**)p;
    if (pEntry) {
      extConnectorFreeTableSchema(pEntry->pMeta);
      taosMemoryFree(pEntry);
    }
    p = taosHashIterate(pDb->pTableHash, p);
  }
  taosHashCleanup(pDb->pTableHash);
  taosMemoryFree(pDb);
}

// Free the contents and the SExtSourceCacheEntry struct itself.
// Called either from error-paths on the write thread (entry never in hash),
// or from the hash's freeFp (ctgExtSourceHashFreeFp) when the hash node's
// ref-count reaches 0  -  at that point no other thread holds a reference.
// No entryLock needed: either the entry was never visible (error path) or
// all readers have already released (freeFp path).
static void ctgFreeExtSourceCacheEntry(SExtSourceCacheEntry* pEntry) {
  if (NULL == pEntry) return;
  extCapDestroy(&pEntry->capability);
  if (pEntry->pDbHash) {
    void* p = taosHashIterate(pEntry->pDbHash, NULL);
    while (p) {
      SExtDbCache* pDb = *(SExtDbCache**)p;
      ctgFreeExtDbCache(pDb);
      p = taosHashIterate(pEntry->pDbHash, p);
    }
    taosHashCleanup(pEntry->pDbHash);
    pEntry->pDbHash = NULL;
  }
  taosMemoryFree(pEntry);
}

// Hash freeFp: called by taosHashReleaseNode / FREE_HASH_NODE when the hash
// node's ref-count drops to 0.  pData is SExtSourceCacheEntry** (pointer to
// the stored pointer value inside the hash node).
// Binding SExtSourceCacheEntry lifetime to the hash node's refCount means:
//   taosHashAcquire (refCount++)  ->  entry cannot be freed while reference held
//   taosHashRelease (refCount--)  ->  frees entry when last reference drops
static void ctgExtSourceHashFreeFp(void* pData) {
  SExtSourceCacheEntry* pEntry = *(SExtSourceCacheEntry**)pData;
  ctgFreeExtSourceCacheEntry(pEntry);
}

// -- init / destroy ------------------------------------------

// Build a brand-new ext-source hash (same structure as pCtg->pExtSourceHash) fully
// populated from pSources.  freeFp is set so each SExtSourceCacheEntry is freed when
// the last taosHashRelease drops the node's ref-count to 0.
// Called on the CALLING THREAD (not write thread) to amortise allocation cost.
static int32_t ctgBuildNewExtSourceHash(SArray* pSources, SHashObj** ppNewHash) {
  int32_t newNum = pSources ? (int32_t)taosArrayGetSize(pSources) : 0;
  *ppNewHash = taosHashInit(newNum > 0 ? (uint32_t)(newNum * 2) : 16u,
                            taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), false, HASH_ENTRY_LOCK);
  if (NULL == *ppNewHash) {
    qError("ctgBuildNewExtSourceHash: taosHashInit failed, error:%s", tstrerror(terrno));
    return terrno;
  }
  // Bind SExtSourceCacheEntry lifetime to the hash node's ref-count (same as live cache).
  taosHashSetFreeFp(*ppNewHash, ctgExtSourceHashFreeFp);

  for (int32_t i = 0; i < newNum; i++) {
    SGetExtSourceRsp* pRsp    = (SGetExtSourceRsp*)taosArrayGet(pSources, i);
    const char*       srcName = pRsp->source_name;
    size_t            nameLen = strlen(srcName);

    SExtSourceCacheEntry* pEntry = (SExtSourceCacheEntry*)taosMemoryCalloc(1, sizeof(SExtSourceCacheEntry));
    if (NULL == pEntry) {
      qError("ctgBuildNewExtSourceHash: calloc entry failed for '%s', error:%s", srcName, tstrerror(terrno));
      taosHashCleanup(*ppNewHash);
      *ppNewHash = NULL;
      return terrno;
    }
    TAOS_MEMCPY(&pEntry->source, pRsp, sizeof(pEntry->source));
    pEntry->pDbHash = taosHashInit(4, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), false, HASH_ENTRY_LOCK);
    if (NULL == pEntry->pDbHash) {
      qError("ctgBuildNewExtSourceHash: taosHashInit pDbHash failed for '%s', error:%s",
             srcName, tstrerror(terrno));
      taosMemoryFree(pEntry);
      taosHashCleanup(*ppNewHash);
      *ppNewHash = NULL;
      return terrno;
    }
    if (taosHashPut(*ppNewHash, srcName, nameLen, &pEntry, POINTER_BYTES) != 0) {
      qError("ctgBuildNewExtSourceHash: taosHashPut failed for '%s', error:%s",
             srcName, tstrerror(terrno));
      ctgFreeExtSourceCacheEntry(pEntry);  // frees pDbHash + struct
      taosHashCleanup(*ppNewHash);
      *ppNewHash = NULL;
      return terrno;
    }
  }
  return TSDB_CODE_SUCCESS;
}

// Two snapshots of the same external source describe the same remote namespace
// only when they refer to the same source instance and every field the
// connector resolves names against is identical.  meta_version is bumped on
// every ALTER / REFRESH, so a changed version always means the remote schema
// really did change.  create_time identifies the instance itself: a DROP
// followed by a CREATE with the same name and connection settings restarts
// meta_version, and the heartbeat push carries no delete event in between, so
// without it cached state would leak from the dropped instance into the new one.
// create_time has millisecond resolution; a collision would require the old
// CREATE, the DROP and the new CREATE to commit inside one millisecond, which
// two separate commitlog transactions make impractical.
static bool ctgExtSourceSameIdentity(const SGetExtSourceRsp* a, const SGetExtSourceRsp* b) {
  return a->sourceInstanceId == b->sourceInstanceId &&
         a->type == b->type && a->port == b->port && a->meta_version == b->meta_version &&
         a->create_time == b->create_time && 0 == strcmp(a->host, b->host) &&
         0 == strcmp(a->user, b->user) && 0 == strcmp(a->database, b->database) &&
         0 == strcmp(a->schema_name, b->schema_name);
}

// Carry the cached table schemas and capability profile of an unchanged source
// instance across a cache replace.
//
// The heartbeat push rebuilds pExtSourceHash from mnode's source list, which
// carries no table metadata.  Without this, a push that lands right after a
// source's first query - CREATE of any source triggers one - drops every cached
// remote schema, so the next statement re-reads the remote catalog.  That is not
// only a latency cost: an ADD/DROP COLUMN performed on the remote table between
// the two reads then shows up in a SELECT * that must still answer from the
// cached schema (the documented ADD COLUMN without REFRESH behaviour).
//
// Ownership of pDbHash and capability moves to the new entry; the old one is
// left empty so the old hash's freeFp only reclaims the entry itself.  Called
// with the extHashLatch WRITE lock held, so no reader references either hash.
static void ctgCarryOverExtSourceState(SHashObj* pOldHash, SHashObj* pNewHash) {
  if (NULL == pOldHash || NULL == pNewHash) return;

  void* p = taosHashIterate(pOldHash, NULL);
  while (p) {
    SExtSourceCacheEntry* pOld = *(SExtSourceCacheEntry**)p;
    if (NULL != pOld) {
      SExtSourceCacheEntry** ppNew =
          (SExtSourceCacheEntry**)taosHashGet(pNewHash, pOld->source.source_name,
                                              strlen(pOld->source.source_name));
      if (NULL != ppNew && NULL != *ppNew && ctgExtSourceSameIdentity(&pOld->source, &(*ppNew)->source)) {
        SExtSourceCacheEntry* pNew = *ppNew;
        taosHashCleanup(pNew->pDbHash);  // freshly allocated by ctgBuildNewExtSourceHash, still empty
        pNew->pDbHash = pOld->pDbHash;   // ownership moves to the new entry
        pOld->pDbHash = NULL;
        extCapDestroy(&pNew->capability);
        pNew->capability = pOld->capability;
        TAOS_MEMSET(&pOld->capability, 0, sizeof(pOld->capability));
        pNew->capFetchedAt = pOld->capFetchedAt;
      }
    }
    p = taosHashIterate(pOldHash, p);
  }
}

int32_t ctgInitExtSourceCache(SCatalog* pCtg) {
  SHashObj* h = taosHashInit(16, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), false, HASH_ENTRY_LOCK);
  if (NULL == h) {
    qError("ctg:%p, taosHashInit ext source cache failed", pCtg);
    CTG_ERR_RET(terrno);
  }
  // Bind SExtSourceCacheEntry lifetime to the hash node's ref-count.
  taosHashSetFreeFp(h, ctgExtSourceHashFreeFp);
  // Set pointer under write latch so concurrent readers see a consistent value.
  CTG_LOCK(CTG_WRITE, &pCtg->extHashLatch);
  pCtg->pExtSourceHash = h;
  CTG_UNLOCK(CTG_WRITE, &pCtg->extHashLatch);
  return TSDB_CODE_SUCCESS;
}

void ctgDestroyExtSourceCache(SCatalog* pCtg) {
  if (NULL == pCtg->pExtSourceHash) return;
  // taosHashCleanup  ->  taosHashClear  ->  FREE_HASH_NODE  ->  freeFp for each entry.
  // By contract, ctgDestroyExtSourceCache is called only when no other threads
  // are accessing this catalog, so no concurrent readers exist.
  taosHashCleanup(pCtg->pExtSourceHash);
  pCtg->pExtSourceHash = NULL;
}

// -- acquire / release ---------------------------------------
//
// Concurrency model (extHashLatch):
//   ctgAcquireExtSource acquires extHashLatch READ LOCK and keeps it held until
//   ctgReleaseExtSource releases it.  ctgOpReplaceExtSourceCache acquires the
//   WRITE LOCK to do the pointer swap.  Because read and write locks are mutually
//   exclusive, the write thread is guaranteed that NO reader is between its
//   taosHashAcquire and taosHashRelease calls when it holds the write lock.
//
// Why the hash must be captured at acquire time (*ppHash):
//   taosHashReleaseNode (called by taosHashRelease) searches pHashObj->hashList for
//   the node by pointer.  If the wrong hash object is passed, the node is never
//   found, refCount is never decremented, and the entry leaks.  By capturing the
//   hash pointer at acquire time and passing it verbatim to ctgReleaseExtSource,
//   we guarantee taosHashRelease is always called on the exact hash that owns the node.

// Safe from any thread.
// On hit:  *ppHash   = hash that was current at acquire time (pass to ctgReleaseExtSource)
//           *ppHandle = raw taosHashAcquire pointer (opaque)
//           *ppEntry  = the live SExtSourceCacheEntry*
//           extHashLatch READ LOCK is kept held  -  caller MUST call ctgReleaseExtSource.
// On miss: *ppHash = NULL (no release needed, read lock NOT held).
int32_t ctgAcquireExtSource(SCatalog* pCtg, const char* sourceName,
                            SHashObj** ppHash, void** ppHandle, SExtSourceCacheEntry** ppEntry) {
  *ppHash = NULL; *ppHandle = NULL; *ppEntry = NULL;
  CTG_LOCK(CTG_READ, &pCtg->extHashLatch);
  SHashObj* pHash = pCtg->pExtSourceHash;
  if (NULL == pHash) {
    CTG_UNLOCK(CTG_READ, &pCtg->extHashLatch);
    CTG_CACHE_NHIT_INC(CTG_CI_EXT_SOURCE, 1);
    return TSDB_CODE_SUCCESS;
  }
  void* pp = taosHashAcquire(pHash, sourceName, strlen(sourceName));
  if (pp) {
    *ppHash   = pHash;                        // capture for ctgReleaseExtSource
    *ppHandle = pp;
    *ppEntry  = *(SExtSourceCacheEntry**)pp;
    CTG_CACHE_HIT_INC(CTG_CI_EXT_SOURCE, 1);
    // extHashLatch READ LOCK intentionally kept held until ctgReleaseExtSource.
  } else {
    CTG_UNLOCK(CTG_READ, &pCtg->extHashLatch);
    CTG_CACHE_NHIT_INC(CTG_CI_EXT_SOURCE, 1);
  }
  return TSDB_CODE_SUCCESS;
}

// pHash MUST be *ppHash from ctgAcquireExtSource (the hash that was current at acquire).
// Releases the taosHashAcquire ref then the extHashLatch READ LOCK.
void ctgReleaseExtSource(SCatalog* pCtg, SHashObj* pHash, void* pHandle) {
  if (NULL == pHandle) return;
  // Release the node ref against the EXACT hash it belongs to.
  // taosHashReleaseNode searches pHashObj->hashList for the node; passing the wrong
  // hash (e.g. the new one after a swap) would silently miss the node.
  taosHashRelease(pHash, pHandle);
  CTG_UNLOCK(CTG_READ, &pCtg->extHashLatch);
}

// -- read (write-thread only, no acquire/release needed) -----
//
// IMPORTANT: This function uses taosHashGet (no refCount increment) and must only
// be called from the serial write thread.  Calling it from any other thread is
// unsafe because the returned pointer has no lifetime guarantee.
// Currently unused  -  kept as a helper for future write-thread read paths.
int32_t ctgReadExtSourceFromCache(SCatalog* pCtg, const char* sourceName, SExtSourceCacheEntry** ppEntry) {
  *ppEntry = NULL;
  if (NULL == pCtg->pExtSourceHash) return TSDB_CODE_SUCCESS;
  SExtSourceCacheEntry** pp =
      (SExtSourceCacheEntry**)taosHashGet(pCtg->pExtSourceHash, sourceName, strlen(sourceName));
  if (pp && *pp) {
    *ppEntry = *pp;
    CTG_CACHE_HIT_INC(CTG_CI_EXT_SOURCE, 1);
  } else {
    CTG_CACHE_NHIT_INC(CTG_CI_EXT_SOURCE, 1);
  }
  return TSDB_CODE_SUCCESS;
}

// -- cache-write op functions (run on the serial write thread) -

int32_t ctgOpUpdateExtSource(SCtgCacheOperation* operation) {
  int32_t                 code = 0;
  SCtgUpdateExtSourceMsg* msg = (SCtgUpdateExtSourceMsg*)operation->data;
  SCatalog*               pCtg = msg->pCtg;
  if (pCtg->stopUpdate) goto _return;

  if (NULL == pCtg->pExtSourceHash) {
    CTG_ERR_JRET(ctgInitExtSourceCache(pCtg));
  }

  SExtSourceCacheEntry** ppExist =
      (SExtSourceCacheEntry**)taosHashGet(pCtg->pExtSourceHash, msg->sourceName, strlen(msg->sourceName));
  SExtSourceCacheEntry* pEntry = NULL;
  if (ppExist && *ppExist) {
    // Update existing entry: hold write lock while mutating source fields so
    // concurrent readers (holding read lock) see a consistent snapshot.
    pEntry = *ppExist;
    CTG_LOCK(CTG_WRITE, &pEntry->entryLock);
    TAOS_MEMCPY(&pEntry->source, &msg->sourceRsp, sizeof(pEntry->source));
    code = extLoadSourceDialectDefaults(msg->sourceRsp.type, msg->sourceRsp.options, &pEntry->capability);
    if (TSDB_CODE_SUCCESS != code) {
      CTG_UNLOCK(CTG_WRITE, &pEntry->entryLock);
      goto _return;
    }
    CTG_UNLOCK(CTG_WRITE, &pEntry->entryLock);
    ctgDebug("ext source '%s' cache updated, ctg:%p", msg->sourceName, pCtg);
  } else {
    pEntry = (SExtSourceCacheEntry*)taosMemoryCalloc(1, sizeof(SExtSourceCacheEntry));
    if (NULL == pEntry) {
      ctgError("ctgOpUpdateExtSource: calloc SExtSourceCacheEntry failed, error:%s", tstrerror(terrno));
      CTG_ERR_JRET(terrno);
    }
    // entryLock is zero-initialised by calloc; no explicit init needed.
    TAOS_MEMCPY(&pEntry->source, &msg->sourceRsp, sizeof(pEntry->source));
    code = extLoadSourceDialectDefaults(msg->sourceRsp.type, msg->sourceRsp.options, &pEntry->capability);
    if (TSDB_CODE_SUCCESS != code) {
      ctgError("ctgOpUpdateExtSource: extLoadDialectDefaults failed for source '%s', error:%s",
               msg->sourceName, tstrerror(code));
      ctgFreeExtSourceCacheEntry(pEntry);
      CTG_ERR_JRET(code);
    }
    pEntry->pDbHash = taosHashInit(4, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), false, HASH_ENTRY_LOCK);
    if (NULL == pEntry->pDbHash) {
      ctgError("ctgOpUpdateExtSource: taosHashInit pDbHash failed, error:%s", tstrerror(terrno));
      // Error path: pEntry was never put in hash, but capability defaults may
      // already be allocated and must be released with the normal helper.
      ctgFreeExtSourceCacheEntry(pEntry);
      CTG_ERR_JRET(terrno);
    }
    if (taosHashPut(pCtg->pExtSourceHash, msg->sourceName, strlen(msg->sourceName), &pEntry, POINTER_BYTES)) {
      ctgError("ctgOpUpdateExtSource: taosHashPut source '%s' failed, error:%s", msg->sourceName, tstrerror(terrno));
      // Error path: pEntry was never successfully put in hash; free directly.
      ctgFreeExtSourceCacheEntry(pEntry);
      CTG_ERR_JRET(terrno);
    }
    CTG_CACHE_NUM_INC(CTG_CI_EXT_SOURCE, 1);
    ctgDebug("ext source '%s' added to cache, ctg:%p", msg->sourceName, pCtg);
  }

_return:
  taosMemoryFreeClear(operation->data);
  CTG_RET(code);
}

int32_t ctgOpDropExtSource(SCtgCacheOperation* operation) {
  int32_t               code = 0;
  SCtgDropExtSourceMsg* msg = (SCtgDropExtSourceMsg*)operation->data;
  SCatalog*             pCtg = msg->pCtg;
  if (pCtg->stopUpdate) goto _return;
  if (NULL == pCtg->pExtSourceHash) goto _return;

  if (0 == taosHashRemove(pCtg->pExtSourceHash, msg->sourceName, strlen(msg->sourceName))) {
    // taosHashRemove decrements the hash node's ref-count.
    // If no reader holds a taosHashAcquire reference (ref-count drops to 0),
    // ctgExtSourceHashFreeFp is called immediately to free the entry.
    // If readers are active (ref-count stays > 0), ctgExtSourceHashFreeFp is
    // called deferred when the last ctgReleaseExtSource drops ref-count to 0.
    // In either case, readers holding entryLock read lock can always complete
    // safely before the entry memory is reclaimed.
    CTG_CACHE_NUM_DEC(CTG_CI_EXT_SOURCE, 1);
    ctgDebug("ext source '%s' removed from cache, ctg:%p", msg->sourceName, pCtg);
  }

_return:
  taosMemoryFreeClear(operation->data);
  CTG_RET(code);
}

int32_t ctgOpUpdateExtTableMeta(SCtgCacheOperation* operation) {
  int32_t                      code = 0;
  SCtgUpdateExtTableMetaMsg*   msg = (SCtgUpdateExtTableMetaMsg*)operation->data;
  SCatalog*                    pCtg = msg->pCtg;
  SExtTableMeta*               pMeta = msg->pMeta;  // take ownership
  msg->pMeta = NULL;
  if (pCtg->stopUpdate) goto _return;
  if (NULL == pCtg->pExtSourceHash) goto _return;

  SExtSourceCacheEntry** ppSrc =
      (SExtSourceCacheEntry**)taosHashGet(pCtg->pExtSourceHash, msg->sourceName, strlen(msg->sourceName));
  if (NULL == ppSrc || NULL == *ppSrc) {
    ctgDebug("ext source '%s' not in cache, skip table meta update, ctg:%p", msg->sourceName, pCtg);
    goto _return;
  }

  SExtSourceCacheEntry* pSrc = *ppSrc;

  // Write thread is serial: no concurrent writes to pSrc->pDbHash / pDb->pTableHash.
  // Readers use taosHashAcquire (HASH_ENTRY_LOCK, fine-grained bucket locks)  -  no entryLock here.
  // entryLock is only for source/capability scalar fields.

  size_t dbKeyLen = sizeof(msg->dbKey);
  if (dbKeyLen == 0) {
    // Empty dbKey is a valid bucket (source-level default DB/schema).
    dbKeyLen = 1;  // include leading '\0' as key payload
  }
  SExtDbCache** ppDb = (SExtDbCache**)taosHashGet(pSrc->pDbHash, msg->dbKey, dbKeyLen);
  SExtDbCache*  pDb  = NULL;
  if (ppDb && *ppDb) {
    pDb = *ppDb;
  } else {
    pDb = (SExtDbCache*)taosMemoryCalloc(1, sizeof(SExtDbCache));
    if (NULL == pDb) {
      ctgError("ctgOpUpdateExtTableMeta: calloc SExtDbCache failed, error:%s", tstrerror(terrno));
      CTG_ERR_JRET(terrno);
    }
    pDb->pTableHash = taosHashInit(8, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), false, HASH_ENTRY_LOCK);
    if (NULL == pDb->pTableHash) {
      ctgError("ctgOpUpdateExtTableMeta: taosHashInit pTableHash failed, error:%s", tstrerror(terrno));
      taosMemoryFree(pDb);
      CTG_ERR_JRET(terrno);
    }
    if (taosHashPut(pSrc->pDbHash, msg->dbKey, dbKeyLen, &pDb, POINTER_BYTES)) {
      ctgError("ctgOpUpdateExtTableMeta: taosHashPut dbKey failed, source:'%s', error:%s",
               msg->sourceName, tstrerror(terrno));
      ctgFreeExtDbCache(pDb);
      CTG_ERR_JRET(terrno);
    }
  }

  // Readers: taosHashAcquire(pTableHash) + CTG_LOCK(READ, metaLock) + clone + UNLOCK + taosHashRelease.
  // Writer (here): taosHashGet + CTG_LOCK(WRITE, metaLock) for existing entries; no lock for new entries
  //                (not visible to readers until after taosHashPut).
  SExtTableCacheEntry** ppTE =
      (SExtTableCacheEntry**)taosHashGet(pDb->pTableHash, msg->tableName, strlen(msg->tableName));
  if (ppTE && *ppTE) {
    SExtTableCacheEntry* pTE = *ppTE;
    CTG_LOCK(CTG_WRITE, &pTE->metaLock);
    extConnectorFreeTableSchema(pTE->pMeta);
    pTE->pMeta     = pMeta;
    pTE->fetchedAt = taosGetTimestampMs();
    pMeta = NULL;
    CTG_UNLOCK(CTG_WRITE, &pTE->metaLock);
  } else {
    SExtTableCacheEntry* pTE = (SExtTableCacheEntry*)taosMemoryCalloc(1, sizeof(SExtTableCacheEntry));
    if (NULL == pTE) {
      ctgError("ctgOpUpdateExtTableMeta: calloc SExtTableCacheEntry failed, error:%s", tstrerror(terrno));
      CTG_ERR_JRET(terrno);
    }
    // metaLock zero-init'd by calloc; no lock needed  -  not yet in hash, invisible to readers.
    pTE->pMeta     = pMeta;
    pTE->fetchedAt = taosGetTimestampMs();
    pMeta = NULL;
    if (taosHashPut(pDb->pTableHash, msg->tableName, strlen(msg->tableName), &pTE, POINTER_BYTES)) {
      ctgError("ctgOpUpdateExtTableMeta: taosHashPut table '%s' failed, source:'%s', error:%s",
               msg->tableName, msg->sourceName, tstrerror(terrno));
      extConnectorFreeTableSchema(pTE->pMeta);
      taosMemoryFree(pTE);
      CTG_ERR_JRET(terrno);
    }
  }

_return:
  taosMemoryFreeClear(operation->data);
  extConnectorFreeTableSchema(pMeta);  // no-op if pMeta == NULL
  CTG_RET(code);
}

int32_t ctgOpUpdateExtCap(SCtgCacheOperation* operation) {
  int32_t                 code = 0;
  SCtgUpdateExtCapMsg*    msg = (SCtgUpdateExtCapMsg*)operation->data;
  SCatalog*               pCtg = msg->pCtg;
  if (pCtg->stopUpdate) goto _return;
  if (NULL == pCtg->pExtSourceHash) goto _return;

  SExtSourceCacheEntry** ppEntry =
      (SExtSourceCacheEntry**)taosHashGet(pCtg->pExtSourceHash, msg->sourceName, strlen(msg->sourceName));
  if (ppEntry && *ppEntry) {
    SExtSourceCacheEntry* pEntry = *ppEntry;
    CTG_LOCK(CTG_WRITE, &pEntry->entryLock);
    extCapDestroy(&pEntry->capability);
    code = extCapClone(&msg->capability, &pEntry->capability);
    if (TSDB_CODE_SUCCESS != code) {
      CTG_UNLOCK(CTG_WRITE, &pEntry->entryLock);
      goto _return;
    }
    pEntry->capFetchedAt = msg->capFetchedAt;
    CTG_UNLOCK(CTG_WRITE, &pEntry->entryLock);
    ctgDebug("ext source '%s' capability updated, ctg:%p", msg->sourceName, pCtg);
  }

_return:
  extCapDestroy(&msg->capability);
  taosMemoryFreeClear(operation->data);
  CTG_RET(code);
}


// -- enqueue helpers -----------------------------------------

int32_t ctgOpReplaceExtSourceCache(SCtgCacheOperation* operation) {
  int32_t                       code     = TSDB_CODE_SUCCESS;
  SCtgReplaceExtSourceCacheMsg* msg      = (SCtgReplaceExtSourceCacheMsg*)operation->data;
  SCatalog*                     pCtg     = msg->pCtg;
  SHashObj*                     pNewHash = msg->pNewHash;  // take ownership
  msg->pNewHash = NULL;
  int64_t                       globalVer = msg->globalVer;
  taosMemoryFreeClear(operation->data);
  if (pCtg->stopUpdate) goto _return;

  {
    // Record counts for cache-stat update (before the swap).
    int32_t oldNum = pCtg->pExtSourceHash ? (int32_t)taosHashGetSize(pCtg->pExtSourceHash) : 0;
    int32_t newNum = pNewHash             ? (int32_t)taosHashGetSize(pNewHash)              : 0;

    // -- Atomic pointer swap under extHashLatch WRITE LOCK ------------------
    //
    // The write lock is exclusive: it can only be acquired once ALL readers that
    // are currently between ctgAcquireExtSource (read-lock acquired) and
    // ctgReleaseExtSource (read-lock released) have finished.
    //
    // After acquiring the write lock we are guaranteed:
    //   - No reader holds a taosHashAcquire ref on pOldHash.
    //   - No new reader can get pOldHash (it is no longer visible after the swap).
    //
    // Therefore taosHashCleanup(pOldHash) immediately after releasing the write lock
    // is safe  -  taosHashClear's unconditional FREE_HASH_NODE calls have no concurrent
    // taosHashRelease races to worry about.
    SHashObj* pOldHash = NULL;
    CTG_LOCK(CTG_WRITE, &pCtg->extHashLatch);
    pOldHash = pCtg->pExtSourceHash;
    // Keep the remote table schemas and capability profiles of unchanged sources;
    // only a real ALTER / REFRESH (meta_version bump) invalidates them.
    ctgCarryOverExtSourceState(pOldHash, pNewHash);
    pCtg->pExtSourceHash = pNewHash;
    pNewHash = NULL;   // pCtg now owns the new hash
    CTG_UNLOCK(CTG_WRITE, &pCtg->extHashLatch);

    // Update approximate cache counters.
    for (int32_t i = 0; i < oldNum; i++) CTG_CACHE_NUM_DEC(CTG_CI_EXT_SOURCE, 1);
    for (int32_t i = 0; i < newNum; i++) CTG_CACHE_NUM_INC(CTG_CI_EXT_SOURCE, 1);

    // Free old hash  -  safe: write lock above guaranteed no outstanding taosHashAcquire refs.
    if (pOldHash) {
      taosHashCleanup(pOldHash);
      ctgDebug("ctgOpReplaceExtSourceCache: old hash freed, ctg:%p", pCtg);
    }
  }

  atomic_store_64(&pCtg->extSrcGlobalVer, globalVer);
  ctgDebug("ctgOpReplaceExtSourceCache: done, globalVer:%" PRId64 ", ctg:%p", globalVer, pCtg);

_return:
  // pNewHash is non-NULL only when stopUpdate fired before the swap; free to avoid leak.
  taosHashCleanup(pNewHash);
  CTG_RET(code);
}

int32_t ctgReplaceExtSourceCacheEnqueue(SCatalog* pCtg, int64_t globalVer, SArray* pSources) {
  int32_t   code     = TSDB_CODE_SUCCESS;
  SHashObj* pNewHash = NULL;

  // Build the complete new hash on the CALLING THREAD (before enqueue).
  // All allocation (SExtSourceCacheEntry, pDbHash, hash nodes) happens here so the
  // serial write thread only does the O(1) pointer swap.
  CTG_ERR_JRET(ctgBuildNewExtSourceHash(pSources, &pNewHash));

  SCtgCacheOperation* op = (SCtgCacheOperation*)taosMemoryCalloc(1, sizeof(SCtgCacheOperation));
  if (NULL == op) {
    ctgError("ctgReplaceExtSourceCacheEnqueue: calloc op failed, error:%s", tstrerror(terrno));
    CTG_ERR_JRET(terrno);
  }
  op->opId   = CTG_OP_REPLACE_EXT_SOURCE_CACHE;
  op->syncOp = false;

  SCtgReplaceExtSourceCacheMsg* msg =
      (SCtgReplaceExtSourceCacheMsg*)taosMemoryCalloc(1, sizeof(SCtgReplaceExtSourceCacheMsg));
  if (NULL == msg) {
    ctgError("ctgReplaceExtSourceCacheEnqueue: calloc msg failed, error:%s", tstrerror(terrno));
    taosMemoryFree(op);
    CTG_ERR_JRET(terrno);
  }
  msg->pCtg      = pCtg;
  msg->globalVer = globalVer;
  msg->pNewHash  = pNewHash;  // ownership transferred to message/write thread
  op->data = msg;

  code = ctgEnqueue(pCtg, op, NULL);
  if (TSDB_CODE_SUCCESS == code) {
    // Write thread now owns pNewHash; do NOT free it.
    return TSDB_CODE_SUCCESS;
  }
  // ctgEnqueue failure: it freed op+msg via flat taosMemoryFree (pNewHash NOT freed).
  // Our local pNewHash still points to valid memory -> free it below.
  ctgError("ctgReplaceExtSourceCacheEnqueue: ctgEnqueue failed, error:%s", tstrerror(code));

_return:
  taosHashCleanup(pNewHash);
  CTG_RET(code);
}

int32_t ctgUpdateExtSourceEnqueue(SCatalog* pCtg, const char* sourceName, SGetExtSourceRsp* pRsp, bool syncOp) {
  int32_t                 code = 0;
  SCtgCacheOperation*     op = (SCtgCacheOperation*)taosMemoryCalloc(1, sizeof(SCtgCacheOperation));
  if (NULL == op) { ctgError("taosMemoryCalloc SCtgCacheOperation failed, op:%p", op); CTG_ERR_RET(terrno); }
  op->opId   = CTG_OP_UPDATE_EXT_SOURCE;
  op->syncOp = syncOp;

  SCtgUpdateExtSourceMsg* msg = (SCtgUpdateExtSourceMsg*)taosMemoryCalloc(1, sizeof(SCtgUpdateExtSourceMsg));
  if (NULL == msg) {
    ctgError("ctgUpdateExtSourceEnqueue: calloc SCtgUpdateExtSourceMsg failed, error:%s", tstrerror(terrno));
    taosMemoryFree(op);
    CTG_ERR_RET(terrno);
  }
  msg->pCtg = pCtg;
  tstrncpy(msg->sourceName, sourceName, TSDB_EXT_SOURCE_NAME_LEN);
  TAOS_MEMCPY(&msg->sourceRsp, pRsp, sizeof(*pRsp));
  op->data = msg;

  code = ctgEnqueue(pCtg, op, NULL);
  if (code) {
    ctgError("ctgUpdateExtSourceEnqueue: ctgEnqueue failed for source:'%s', error:%s", sourceName, tstrerror(code));
    goto _return;
  }
  return TSDB_CODE_SUCCESS;
_return:
  CTG_RET(code);
}

int32_t ctgDropExtSourceEnqueue(SCatalog* pCtg, const char* sourceName, bool syncOp) {
  int32_t               code = 0;
  SCtgCacheOperation*   op = (SCtgCacheOperation*)taosMemoryCalloc(1, sizeof(SCtgCacheOperation));
  if (NULL == op) {
    ctgError("ctgDropExtSourceEnqueue: calloc SCtgCacheOperation failed, error:%s", tstrerror(terrno));
    CTG_ERR_RET(terrno);
  }
  op->opId   = CTG_OP_DROP_EXT_SOURCE;
  op->syncOp = syncOp;

  SCtgDropExtSourceMsg* msg = (SCtgDropExtSourceMsg*)taosMemoryCalloc(1, sizeof(SCtgDropExtSourceMsg));
  if (NULL == msg) {
    ctgError("ctgDropExtSourceEnqueue: calloc SCtgDropExtSourceMsg failed, error:%s", tstrerror(terrno));
    taosMemoryFree(op);
    CTG_ERR_RET(terrno);
  }
  msg->pCtg = pCtg;
  tstrncpy(msg->sourceName, sourceName, TSDB_EXT_SOURCE_NAME_LEN);
  op->data = msg;

  code = ctgEnqueue(pCtg, op, NULL);
  if (code) {
    ctgError("ctgDropExtSourceEnqueue: ctgEnqueue failed for source:'%s', error:%s", sourceName, tstrerror(code));
    goto _return;
  }
  return TSDB_CODE_SUCCESS;
_return:
  CTG_RET(code);
}

int32_t ctgUpdateExtTableMetaEnqueue(SCatalog* pCtg, const char* sourceName, const char* dbKey,
                                     const char* tableName, SExtTableMeta* pMeta, bool syncOp) {
  int32_t                    code = 0;
  SCtgCacheOperation*        op = (SCtgCacheOperation*)taosMemoryCalloc(1, sizeof(SCtgCacheOperation));
  if (NULL == op) {
    ctgError("ctgUpdateExtTableMetaEnqueue: calloc SCtgCacheOperation failed, error:%s", tstrerror(terrno));
    CTG_ERR_RET(terrno);
  }
  op->opId   = CTG_OP_UPDATE_EXT_TABLE_META;
  op->syncOp = syncOp;

  SCtgUpdateExtTableMetaMsg* msg =
      (SCtgUpdateExtTableMetaMsg*)taosMemoryCalloc(1, sizeof(SCtgUpdateExtTableMetaMsg));
  if (NULL == msg) {
    ctgError("ctgUpdateExtTableMetaEnqueue: calloc SCtgUpdateExtTableMetaMsg failed, error:%s", tstrerror(terrno));
    taosMemoryFree(op);
    CTG_ERR_RET(terrno);
  }
  msg->pCtg  = pCtg;
  msg->pMeta = pMeta;
  tstrncpy(msg->sourceName, sourceName, TSDB_EXT_SOURCE_NAME_LEN);
  tstrncpy(msg->tableName,  tableName,  TSDB_TABLE_NAME_LEN);
  // dbKey may contain an embedded '\0'; copy the full buffer
  TAOS_MEMCPY(msg->dbKey, dbKey, TSDB_DB_NAME_LEN * 2 + 2);
  op->data = msg;

  code = ctgEnqueue(pCtg, op, NULL);
  if (code) {
    ctgError("ctgUpdateExtTableMetaEnqueue: ctgEnqueue failed for source:'%s' table:'%s', error:%s",
             sourceName, tableName, tstrerror(code));
    goto _return;
  }
  return TSDB_CODE_SUCCESS;
_return:
  extConnectorFreeTableSchema(pMeta);   // on error, caller's ownership stays here
  CTG_RET(code);
}

int32_t ctgUpdateExtCapEnqueue(SCatalog* pCtg, const char* sourceName, const SExtSourceCapability* pCap,
                               int64_t capFetchedAt, bool syncOp) {
  int32_t               code = 0;
  SCtgCacheOperation*   op = (SCtgCacheOperation*)taosMemoryCalloc(1, sizeof(SCtgCacheOperation));
  if (NULL == op) {
    ctgError("ctgUpdateExtCapEnqueue: calloc SCtgCacheOperation failed, error:%s", tstrerror(terrno));
    CTG_ERR_RET(terrno);
  }
  op->opId   = CTG_OP_UPDATE_EXT_CAPABILITY;
  op->syncOp = syncOp;

  SCtgUpdateExtCapMsg*  msg = (SCtgUpdateExtCapMsg*)taosMemoryCalloc(1, sizeof(SCtgUpdateExtCapMsg));
  if (NULL == msg) {
    ctgError("ctgUpdateExtCapEnqueue: calloc SCtgUpdateExtCapMsg failed, error:%s", tstrerror(terrno));
    taosMemoryFree(op);
    CTG_ERR_RET(terrno);
  }
  msg->pCtg          = pCtg;
  code = extCapClone(pCap, &msg->capability);
  if (TSDB_CODE_SUCCESS != code) {
    ctgError("ctgUpdateExtCapEnqueue: extCapClone failed for source:'%s', error:%s", sourceName, tstrerror(code));
    taosMemoryFree(msg);
    taosMemoryFree(op);
    CTG_ERR_RET(code);
  }
  msg->capFetchedAt  = capFetchedAt;
  tstrncpy(msg->sourceName, sourceName, TSDB_EXT_SOURCE_NAME_LEN);
  op->data = msg;

  code = ctgEnqueue(pCtg, op, NULL);
  if (code) {
    ctgError("ctgUpdateExtCapEnqueue: ctgEnqueue failed for source:'%s', error:%s", sourceName, tstrerror(code));
    goto _return;
  }
  return TSDB_CODE_SUCCESS;
_return:
  extCapDestroy(&msg->capability);
  CTG_RET(code);
}
