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

#include "bse.h"
#include "bseInc.h"
#include "bseSnapshot.h"
#include "bseTable.h"
#include "bseTableMgt.h"
#include "bseUtil.h"
#include "cJSON.h"
#include "tencrypt.h"

#define BSE_FMT_VER 0x1

static void bseCfgSetDefault(SBseCfg *pCfg);

static int32_t bseClear(SBse *pBse);
static int32_t bseInitEnv(SBse *p);
static int32_t bseInitStartSeq(SBse *pBse);
static int32_t bseRecover(SBse *pBse, int8_t rm);
static int32_t bseGenCommitInfo(SBse *pBse, SArray *pInfo);
static int32_t bseCreateTableManager(SBse *p);
static int32_t bseCommitDo(SBse *pBse, SArray *pFileSet);

static int32_t bseDeserialCommitInfo(SBse *pBse, char *pCurrent, SBseCommitInfo *pInfo);
static int32_t bseSerailCommitInfo(SBse *pBse, SArray *fileSet, char **pBuf, int32_t *len);
static int32_t bseReadCurrentFile(SBse *pBse, char **p, int64_t *len);
static int32_t bseListAllFiles(const char *path, SArray *pFiles);
static int32_t bseRemoveUnCommitFile(SBse *p);

static int32_t bseCreateBatchList(SBse *pBse);

static int32_t bseBatchMgtInit(SBatchMgt *pBatchMgt, SBse *pBse);
static int32_t bseBatchMgtGet(SBatchMgt *pBatchMgt, SBseBatch **pBatch);
static int32_t bseBatchMgtRecycle(SBatchMgt *pBatchMgt, SBseBatch *pBatch);
static void    bseBatchMgtCleanup(SBatchMgt *pBatchMgt);

static int32_t bseBatchCreate(SBseBatch **pBatch, int32_t nKeys);
static void    bseBatchClear(SBseBatch *pBatch);
static int32_t bseRecycleBatchImpl(SBatchMgt *pMgt, SBseBatch *pBatch);
static int32_t bseBatchMayResize(SBseBatch *pBatch, int32_t alen);

int32_t bseSerailCommitInfo(SBse *pBse, SArray *fileSet, char **pBuf, int32_t *len) {
  int32_t code = 0;
  // int32_t code = 0;
  int32_t line = 0;

  cJSON *pRoot = cJSON_CreateObject();
  cJSON *pFileSet = cJSON_CreateArray();
  if (pRoot == NULL || pFileSet == NULL) {
    code = terrno;
    TSDB_CHECK_CODE(code, line, _err);
  }

  if (cJSON_AddNumberToObject(pRoot, "fmtVer", pBse->commitInfo.fmtVer) == NULL) {
    TSDB_CHECK_CODE(code = TSDB_CODE_INVALID_CFG, line, _err);
  }
  if (cJSON_AddNumberToObject(pRoot, "vgId", BSE_VGID(pBse)) == NULL) {
    TSDB_CHECK_CODE(code = TSDB_CODE_INVALID_CFG, line, _err);
  }
  if (cJSON_AddNumberToObject(pRoot, "commitVer", pBse->commitInfo.commitVer) == NULL) {
    TSDB_CHECK_CODE(code = TSDB_CODE_INVALID_CFG, line, _err);
  }
  if (cJSON_AddNumberToObject(pRoot, "commitSeq", pBse->commitInfo.lastSeq) == NULL) {
    TSDB_CHECK_CODE(code = TSDB_CODE_INVALID_CFG, line, _err);
  }

  if (!cJSON_AddItemToObject(pRoot, "fileSet", pFileSet)) {
    TSDB_CHECK_CODE(code = TSDB_CODE_INVALID_CFG, line, _err);
  }

  for (int32_t i = 0; i < taosArrayGetSize(fileSet); i++) {
    SBseLiveFileInfo *pInfo = taosArrayGet(fileSet, i);
    cJSON            *pField = cJSON_CreateObject();
    if (cJSON_AddNumberToObject(pField, "startSeq", pInfo->range.sseq) == NULL) {
      TSDB_CHECK_CODE(code = TSDB_CODE_INVALID_CFG, line, _err);
    }
    if (cJSON_AddNumberToObject(pField, "endSeq", pInfo->range.eseq) == NULL) {
      TSDB_CHECK_CODE(code = TSDB_CODE_INVALID_CFG, line, _err);
    }
    if (cJSON_AddNumberToObject(pField, "size", pInfo->size) == NULL) {
      TSDB_CHECK_CODE(code = TSDB_CODE_INVALID_CFG, line, _err);
    }

    if (cJSON_AddNumberToObject(pField, "level", pInfo->level) == NULL) {
      TSDB_CHECK_CODE(code = TSDB_CODE_INVALID_CFG, line, _err);
    }
    if (cJSON_AddNumberToObject(pField, "retention", pInfo->timestamp) == NULL) {
      TSDB_CHECK_CODE(code = TSDB_CODE_INVALID_CFG, line, _err);
    }
    if (!cJSON_AddItemToArray(pFileSet, pField)) {
      TSDB_CHECK_CODE(code = TSDB_CODE_INVALID_CFG, line, _err);
    }
  }

  char   *pSerialized = cJSON_PrintUnformatted(pRoot);
  if (pSerialized == NULL) {
    TSDB_CHECK_CODE(code = TSDB_CODE_INVALID_CFG, line, _err);
  }
  int32_t sz = strlen(pSerialized);

  *pBuf = pSerialized;
  *len = sz;

_err:
  if (code != 0) {
    bseError("vgId:%d failed at line %d since %s", BSE_VGID(pBse), line, tstrerror(code));
    cJSON_Delete(pFileSet);
  }
  cJSON_Delete(pRoot);
  pRoot = NULL;
  return code;
}
int32_t bseDeserialCommitInfo(SBse *pBse, char *pCurrent, SBseCommitInfo *pInfo) {
  int32_t code = 0;
  int32_t lino = 0;
  cJSON  *pRoot = cJSON_Parse(pCurrent);
  if (pRoot == NULL) {
    bseError("vgId:%d, failed to parse current meta", BSE_VGID(pBse));
    code = TSDB_CODE_FILE_CORRUPTED;
    TSDB_CHECK_CODE(code, lino, _error);
  }

  cJSON *item = cJSON_GetObjectItem(pRoot, "fmtVer");
  if (item == NULL) {
    bseError("vgId:%d, failed to get fmtVer from current meta", BSE_VGID(pBse));
    code = TSDB_CODE_FILE_CORRUPTED;
    goto _error;
  }
  pInfo->fmtVer = item->valuedouble;

  item = cJSON_GetObjectItem(pRoot, "vgId");
  if (item == NULL) {
    bseError("vgId:%d, failed to get vgId from current meta", BSE_VGID(pBse));
    code = TSDB_CODE_FILE_CORRUPTED;
    goto _error;
  }
  pInfo->vgId = item->valuedouble;

  item = cJSON_GetObjectItem(pRoot, "commitVer");
  if (item == NULL) {
    bseError("vgId:%d, failed to get commitVer from current meta", BSE_VGID(pBse));
    code = TSDB_CODE_FILE_CORRUPTED;
    goto _error;
  }
  pInfo->commitVer = item->valuedouble;

  item = cJSON_GetObjectItem(pRoot, "commitSeq");
  if (item == NULL) {
    bseError("vgId:%d, failed to get lastSeq from current meta", BSE_VGID(pBse));
    code = TSDB_CODE_FILE_CORRUPTED;
    goto _error;
  }
  pInfo->lastSeq = item->valuedouble;

  cJSON *pFiles = cJSON_GetObjectItem(pRoot, "fileSet");
  cJSON *pField = NULL;
  cJSON_ArrayForEach(pField, pFiles) {
    cJSON *pStartSeq = cJSON_GetObjectItem(pField, "startSeq");
    cJSON *pEndSeq = cJSON_GetObjectItem(pField, "endSeq");
    cJSON *pFileSize = cJSON_GetObjectItem(pField, "size");
    cJSON *pLevel = cJSON_GetObjectItem(pField, "level");
    cJSON *pRetentionTs = cJSON_GetObjectItem(pField, "retention");
    if (pStartSeq == NULL || pEndSeq == NULL || pFileSize == NULL || pLevel == NULL || pRetentionTs == NULL) {
      bseError("vgId:%d, failed to get field from files", BSE_VGID(pBse));
      code = TSDB_CODE_FILE_CORRUPTED;
      goto _error;
    }

    SBseLiveFileInfo info = {0};
    info.range.sseq = pStartSeq->valuedouble;
    info.range.eseq = pEndSeq->valuedouble;
    info.size = pFileSize->valuedouble;
    info.level = pLevel->valuedouble;
    info.timestamp = pRetentionTs->valuedouble;

    if (taosArrayPush(pInfo->pFileList, &info) == NULL) {
      code = terrno;
      goto _error;
    }
  }
_error:
  if (code != 0) {
    bseError("vgId:%d failed to get commit info from current meta since %s", BSE_VGID(pBse), tstrerror(code));
  }
  cJSON_Delete(pRoot);
  return code;
}

int32_t bseReadCurrentFile(SBse *pBse, char **p, int64_t *len) {
  int32_t code = 0;
  int32_t lino = 0;
  char    name[TSDB_FILENAME_LEN] = {0};
  char   *pCurrent = NULL;
  int32_t sz = 0;

  bseBuildCurrentFullName(pBse, name);
  if (taosCheckExistFile(name) == 0) {
    bseInfo("vgId:%d, no current meta file found, skip recover", BSE_VGID(pBse));
    *p = NULL;
    *len = 0;
    return 0;
  }

  // Use taosReadCfgFile for encrypted read
  // Note: taosReadCfgFile uses global tsCfgKey for decryption
  code = taosReadCfgFile(name, &pCurrent, &sz);
  if (code != 0) {
    bseError("vgId:%d failed to read CURRENT file %s since %s", BSE_VGID(pBse), name, tstrerror(code));
    TSDB_CHECK_CODE(code, lino, _error);
  }

  *p = pCurrent;
  *len = (int64_t)sz;

_error:
  if (code != 0) {
    bseError("vgId:%d, failed to read current at line %d since %s", BSE_VGID(pBse), lino, tstrerror(code));
    taosMemoryFree(pCurrent);
  }
  return code;
}

int32_t bseListAllFiles(const char *path, SArray *pFiles) {
  SBseLiveFileInfo info = {0};

  int32_t code = 0;
  int32_t lino = 0;

  TdDirPtr pDir = taosOpenDir(path);
  if (pDir == NULL) {
    TSDB_CHECK_CODE(code = terrno, lino, _error);
  }

  TdDirEntryPtr de = NULL;
  while ((de = taosReadDir(pDir)) != NULL) {
    char *name = taosGetDirEntryName(de);
    if (strcmp(name, ".") == 0 || strcmp(name, "..") == 0) continue;

    if (strstr(name, BSE_DATA_SUFFIX) == NULL) {
      continue;
    }
    SBseLiveFileInfo info = {0};
    memcpy(info.name, name, strlen(name));

    if (taosArrayPush(pFiles, &info) == NULL) {
      code = terrno;
      goto _error;
    }
  }

_error:
  if (code != 0) {
    bseError("failed to list files at line %d since %s", lino, tstrerror(code));
  }
  if ((code = taosCloseDir(&pDir)) != 0) {
    bseError("failed to close dir %s since %s", path, tstrerror(code));
  }
  return code;
}

int32_t removeUnCommitFile(SBse *p, SArray *pCommitedFiles, SArray *pAllFiles) {
  int32_t code = 0;
  for (int32_t i = 0; i < taosArrayGetSize(pAllFiles); i++) {
    SBseLiveFileInfo *pInfo = taosArrayGet(pAllFiles, i);
    int32_t           found = 0;
    for (int32_t j = 0; j < taosArrayGetSize(pCommitedFiles); j++) {
      SBseLiveFileInfo *pCommited = taosArrayGet(pCommitedFiles, j);
      if (strcmp(pInfo->name, pCommited->name) == 0) {
        found = 1;
        break;
      }
    }
    if (found == 0) {
      char buf[TSDB_FILENAME_LEN] = {0};
      bseBuildFullName(p, pInfo->name, buf);

      code = taosRemoveFile(buf);
      if (code != 0) {
        bseError("vgId:%d failed to remove file %s since %s", BSE_VGID(p), pInfo->name, tstrerror(code));
      } else {
        bseInfo("vgId:%d remove file %s", BSE_VGID(p), pInfo->name);
      }
    }
  }

  return code;
}
int32_t bseRemoveUnCommitFile(SBse *p) {
  int32_t code = 0;

  SArray *pFiles = taosArrayInit(64, sizeof(SBseLiveFileInfo));
  if (pFiles == NULL) {
    return terrno;
  }

  code = bseListAllFiles(p->path, pFiles);
  if (code != 0) {
    taosArrayDestroy(pFiles);
    return code;
  }
  code = removeUnCommitFile(p, p->commitInfo.pFileList, pFiles);
  taosArrayDestroy(pFiles);
  return code;
}

int32_t bseInitStartSeq(SBse *pBse) {
  int32_t code = 0;
  int64_t lastSeq = 0;

  SBseLiveFileInfo *pLastFile = taosArrayGetLast(pBse->commitInfo.pFileList);
  if (pLastFile != NULL) {
    lastSeq = pLastFile->range.eseq;
  }

  pBse->seq = lastSeq + 1;
  return code;
}

int32_t bseRecover(SBse *pBse, int8_t rmUnCommited) {
  int32_t code = 0;
  int32_t lino = 0;
  char   *pCurrent = NULL;
  int64_t len = 0;

  code = bseReadCurrentFile(pBse, &pCurrent, &len);
  TSDB_CHECK_CODE(code, lino, _error);

  if (len == 0) {
    bseInfo("vgId:%d, no current meta file found, no need to recover", BSE_VGID(pBse));
  } else {
    code = bseDeserialCommitInfo(pBse, pCurrent, &pBse->commitInfo);
    TSDB_CHECK_CODE(code, lino, _error);

    if (pBse->commitInfo.fmtVer != BSE_FMT_VER) {
      bseError("vgId:%d, current meta file version %d does not match with %d", BSE_VGID(pBse), pBse->commitInfo.fmtVer,
               BSE_FMT_VER);
      code = TSDB_CODE_FILE_CORRUPTED;
      goto _error;
    }

    if (taosArrayGetSize(pBse->commitInfo.pFileList) > 0) {
      SBseLiveFileInfo *pLast = taosArrayGetLast(pBse->commitInfo.pFileList);
      code = bseTableMgtRecoverTable(pBse->pTableMgt, pLast);
      TSDB_CHECK_CODE(code, lino, _error);

      code = bseTableMgtSetLastTableId(pBse->pTableMgt, pLast->timestamp);
    }
  }

  code = bseInitStartSeq(pBse);
  TSDB_CHECK_CODE(code, lino, _error);

_error:
  if (code != 0) {
    bseError("vgId:%d, failed to recover since %s", BSE_VGID(pBse), tstrerror(code));
  }
  taosMemoryFree(pCurrent);
  return code;
}
int32_t bseInitLock(SBse *pBse) {
  TdThreadRwlockAttr attr;
  (void)taosThreadRwlockAttrInit(&attr);
  (void)taosThreadRwlockAttrSetKindNP(&attr, PTHREAD_RWLOCK_PREFER_WRITER_NONRECURSIVE_NP);
  (void)taosThreadRwlockInit(&pBse->rwlock, &attr);
  (void)taosThreadRwlockAttrDestroy(&attr);

  (void)taosThreadMutexInit(&pBse->mutex, NULL);
  (void)taosThreadMutexInit(&pBse->commitMetaMutex, NULL);
  return 0;
}

int32_t bseInitEnv(SBse *p) {
  int32_t code = 0;
  int32_t lino = 0;

  code = bseInitLock(p);
  TSDB_CHECK_CODE(code, lino, _err);

  code = taosMkDir(p->path);
  TSDB_CHECK_CODE(code, lino, _err);
_err:
  if (code != 0) {
    bseError("failed to init bse env at line %d since %s", lino, tstrerror(code));
  }
  return code;
}

int32_t bseCreateTableManager(SBse *p) { return bseTableMgtCreate(p, (void **)&p->pTableMgt); }

int32_t bseCreateCommitInfo(SBse *pBse) {
  SBseCommitInfo *pCommit = &pBse->commitInfo;
  pCommit->pFileList = taosArrayInit(64, sizeof(SBseLiveFileInfo));
  if (pCommit->pFileList == NULL) {
    return terrno;
  }

  pCommit->fmtVer = BSE_FMT_VER;
  return 0;
}

void bseCfgSetDefault(SBseCfg *pCfg) {
  if (pCfg == NULL) {
    return;
  }
  if (pCfg->compressType == 0) {
    pCfg->compressType = kLZ4Compres;
  }
  if (pCfg->blockSize == 0) {
    pCfg->blockSize = BSE_DEFAULT_BLOCK_SIZE;
  }

  if (pCfg->keepDays == 0) {
    pCfg->keepDays = 10;
  }

  if (pCfg->keeps == 0) {
    pCfg->keeps = 365;
  }

  if (pCfg->precision == 0) {
    pCfg->precision = TSDB_TIME_PRECISION_MILLI;  // default precision is 1 second
  }
}

int32_t bseOpen(const char *path, SBseCfg *pCfg, SBse **pBse) {
  int32_t lino = 0;
  int32_t code = 0;

  SBse *p = taosMemoryCalloc(1, sizeof(SBse));
  if (p == NULL) {
    TSDB_CHECK_CODE(code = terrno, lino, _err);
  }

  p->cfg = *pCfg;
  bseCfgSetDefault(&p->cfg);

  tstrncpy(p->path, path, sizeof(p->path));

  code = bseInitEnv(p);
  TSDB_CHECK_CODE(code, lino, _err);

  code = bseCreateTableManager(p);
  TSDB_CHECK_CODE(code, lino, _err);

  code = bseCreateCommitInfo(p);
  TSDB_CHECK_CODE(code, lino, _err);

  code = bseBatchMgtInit(p->batchMgt, p);
  TSDB_CHECK_CODE(code, lino, _err);

  code = bseRecover(p, 1);
  TSDB_CHECK_CODE(code, lino, _err);

  *pBse = p;
_err:
  if (code != 0) {
    bseClose(p);
    bseError("vgId:%d failed to open bse at line %d since %s", pCfg->vgId, lino, tstrerror(code));
  }
  return code;
}

static int32_t bseClear(SBse *pBse) {
  int32_t code = 0;
  int32_t lino = 0;

  code = bseTableMgtClear(pBse->pTableMgt);
  TSDB_CHECK_CODE(code, lino, _error);

_error:
  if (code != 0) {
    bseError("vgId:%d failed to clear bse at line %d since %s", BSE_VGID(pBse), lino, tstrerror(code));
  }
  return code;
}
void bseClose(SBse *pBse) {
  int32_t code;
  if (pBse == NULL) {
    return;
  }
  bseTableMgtCleanup(pBse->pTableMgt);
  bseBatchMgtCleanup(pBse->batchMgt);

  taosArrayDestroy(pBse->commitInfo.pFileList);
  (void)taosThreadMutexDestroy(&pBse->commitMetaMutex);
  (void)taosThreadMutexDestroy(&pBse->mutex);
  (void)taosThreadRwlockDestroy(&pBse->rwlock);

  taosMemoryFree(pBse);
  return;
}

int32_t bseGet(SBse *pBse, uint64_t seq, uint8_t **pValue, int32_t *len) {
  int32_t line = 0;
  int32_t code = 0;

  (void)taosThreadRwlockRdlock(&pBse->rwlock);
  code = bseTableMgtGet(pBse->pTableMgt, seq, pValue, len);
  (void)taosThreadRwlockUnlock(&pBse->rwlock);

  if (code != 0) {
    bseError("vgId:%d failed to get value from seq %" PRId64 " at line %d since %s", BSE_VGID(pBse), seq, line,
             tstrerror(code));
  } else {
    bseDebug("vgId:%d get value from seq %" PRId64 " at line %d", BSE_VGID(pBse), seq, line);
  }
  return code;
}

// the batch is consumed by this call in all cases: recycled back to the batch pool on
// success, destroyed on failure. the caller must not touch pBatch afterwards.
int32_t bseCommitBatch(SBse *pBse, SBseBatch *pBatch) {
  int32_t code = 0;
  int32_t lino = 0;
  (void)taosThreadMutexLock(&pBse->mutex);
  pBatch->commited = 1;

  code = bseTableMgtAppend(pBse->pTableMgt, pBatch);
  if (code != TSDB_CODE_SUCCESS) {
    // the batch data is not reachable any more, destroy it instead of leaving an
    // orphan entry in the batch queue
    bseBatchDestroy(pBatch);
    TSDB_CHECK_CODE(code, lino, _error);
  }

  // bseRecycleBatchImpl consumes the batch in both outcomes: it either queues it back to
  // the pool or destroys it when the queue push fails (bseBatchMgtRecycle). Destroying it
  // here again would double free. The append already deep-copied the rows into the
  // builder memtables (see tableBuilderPut/blockAppendBatch), so nothing else references
  // the batch.
  code = bseRecycleBatchImpl(pBse->batchMgt, pBatch);
  TSDB_CHECK_CODE(code, lino, _error);

_error:
  if (code != 0) {
    bseError("vgId:%d failed to append batch at line %d since %s", BSE_VGID(pBse), lino, tstrerror(code));
  }
  (void)taosThreadMutexUnlock(&pBse->mutex);
  return code;
}

int32_t bseReload(SBse *pBse) {
  int32_t code = 0;

  (void)taosThreadMutexLock(&pBse->mutex);
  // serialize with commit prepare/publish and rotate (same order as rotation:
  // pBse->mutex -> commitMetaMutex -> rwlock)
  (void)taosThreadMutexLock(&pBse->commitMetaMutex);

  // exclude readers while the whole table set and commit info are rebuilt
  (void)taosThreadRwlockWrlock(&pBse->rwlock);
  code = bseClear(pBse);
  if (code == TSDB_CODE_SUCCESS) {
    // the recover path below appends to pFileList, reset it first or every entry
    // duplicates. If bseClear itself fails the old commit info stays intact and the
    // engine keeps serving the pre-reload state. Once bseRecover runs, though, the old
    // state is already gone (tables destroyed, list cleared): a recover failure must not
    // leave an EMPTY list behind - that would silently masquerade as a freshly emptied
    // engine. Destroy the list and leave it NULL instead: bseGetTableIdBySeq and
    // bseGetAliveFileList (hence every commit via bseCommitMeta) fail fast on NULL,
    // bseClose tolerates it, and a later bseReload rebuilds it from CURRENT again.
    if (pBse->commitInfo.pFileList == NULL) {
      // a previous reload failed and marked the engine unusable: rebuild the list before
      // recovering (bseDeserialCommitInfo appends into it)
      pBse->commitInfo.pFileList = taosArrayInit(64, sizeof(SBseLiveFileInfo));
    } else {
      taosArrayClear(pBse->commitInfo.pFileList);
    }
    if (pBse->commitInfo.pFileList == NULL) {
      // array (re)alloc failed: same unusable-engine marking as a recover failure below
      code = terrno != 0 ? terrno : TSDB_CODE_OUT_OF_MEMORY;
      pBse->commitInfoDirty = 1;
    } else {
      code = bseRecover(pBse, 1);
      if (code != TSDB_CODE_SUCCESS) {
        taosArrayDestroy(pBse->commitInfo.pFileList);
        pBse->commitInfo.pFileList = NULL;
        // engine unusable: let the next commit fail in the dirty pre-loop instead of
        // publishing a new meta with no CURRENT file list to serialize
        pBse->commitInfoDirty = 1;
      } else {
        pBse->commitInfoDirty = 0;
      }
    }
  }
  (void)taosThreadRwlockUnlock(&pBse->rwlock);

  if (code != 0) {
    bseError("vgId:%d failed to reload bse since %s", BSE_VGID(pBse), tstrerror(code));
  }
  (void)taosThreadMutexUnlock(&pBse->commitMetaMutex);
  (void)taosThreadMutexUnlock(&pBse->mutex);
  return code;
}
int32_t bseTrim(SBse *pBse) {
  int32_t code = 0;
  return code;
}

int32_t bseRecycleBatch(SBse *pBse, SBseBatch *pBatch) {
  int32_t code = 0;
  if (pBatch == NULL) return code;

  (void)taosThreadMutexLock(&pBse->mutex);
  code = bseRecycleBatchImpl(pBse->batchMgt, pBatch);
  (void)taosThreadMutexUnlock(&pBse->mutex);
  return code;
}

static int32_t bseBatchMgtInit(SBatchMgt *pBatchMgt, SBse *pBse) {
  int32_t code = 0;
  int32_t lino = 0;

  pBatchMgt->pBse = pBse;

  pBatchMgt->pBatchList = taosArrayInit(2, sizeof(SBseBatch *));
  if (pBatchMgt->pBatchList == NULL) {
    TSDB_CHECK_CODE(code = terrno, lino, _error);
  }

  SBseBatch *b = NULL;
  code = bseBatchCreate(&b, 1024);
  TSDB_CHECK_CODE(code, lino, _error);

  if (taosArrayPush(pBatchMgt->pBatchList, &b) == NULL) {
    bseBatchDestroy(b);
    TSDB_CHECK_CODE(code = terrno, lino, _error);
  }

  BSE_QUEUE_INIT(&pBatchMgt->queue);
_error:
  if (code != 0) {
    if (pBatchMgt->pBatchList != NULL) {
      for (int32_t i = 0; i < taosArrayGetSize(pBatchMgt->pBatchList); i++) {
        SBseBatch **p = taosArrayGet(pBatchMgt->pBatchList, i);
        bseBatchDestroy(*p);
      }
      taosArrayDestroy(pBatchMgt->pBatchList);
    }
    bseError("vgId:%d failed to init batch mgt at line %d since %s", BSE_VGID(pBse), lino, tstrerror(code));
  }
  return code;
}

static void bseBatchMgtCleanup(SBatchMgt *pBatchMgt) {
  if (pBatchMgt == NULL) return;

  for (int32_t i = 0; i < taosArrayGetSize(pBatchMgt->pBatchList); i++) {
    SBseBatch **p = taosArrayGet(pBatchMgt->pBatchList, i);
    bseBatchDestroy(*p);
  }

  taosArrayDestroy(pBatchMgt->pBatchList);
}

static int32_t bseBatchMgtRecycle(SBatchMgt *pBatchMgt, SBseBatch *pBatch) {
  int32_t code = 0;
  if (pBatch == NULL) return code;

  bseBatchClear(pBatch);

  if (taosArrayPush(pBatchMgt->pBatchList, &pBatch) == NULL) {
    // owns pBatch on failure too: the batch memory is released here and the caller must
    // not use or destroy it afterwards
    code = (terrno != 0 ? terrno : TSDB_CODE_OUT_OF_MEMORY);
    bseBatchDestroy(pBatch);
  }
  if (code != 0) {
    bseError("vgId:%d failed to recycle batch since %s", BSE_VGID((SBse *)pBatchMgt->pBse), tstrerror(code));
  }
  return code;
}
static int32_t bseBatchMgtGet(SBatchMgt *pBatchMgt, SBseBatch **pBatch) {
  int32_t code = 0;
  int32_t lino = 0;

  SBseBatch **p;

  if (taosArrayGetSize(pBatchMgt->pBatchList) > 0) {
    p = (SBseBatch **)taosArrayPop(pBatchMgt->pBatchList);
  } else {
    SBseBatch *b = NULL;
    code = bseBatchCreate(&b, 1024);
    TSDB_CHECK_CODE(code, lino, _error);

    if (taosArrayPush(pBatchMgt->pBatchList, &b) == NULL) {
      bseBatchDestroy(b);
      TSDB_CHECK_CODE(code = terrno, lino, _error);
    }
    p = (SBseBatch **)taosArrayPop(pBatchMgt->pBatchList);
  }

  BSE_QUEUE_PUSH(&pBatchMgt->queue, &((*p)->node));
  *pBatch = *p;

_error:
  if (code != 0) {
    bseInfo("vgId:%d failed to get bse batch at line %d since %s", BSE_VGID((SBse *)pBatchMgt->pBse), lino,
            tstrerror(code));
  }
  return code;
}

int32_t bseRecycleBatchImpl(SBatchMgt *pMgt, SBseBatch *pBatch) {
  // code
  return bseBatchMgtRecycle(pMgt, pBatch);
}

int32_t bseBatchCreate(SBseBatch **pBatch, int32_t nKeys) {
  int32_t    code = 0;
  int32_t    lino = 0;
  SBseBatch *p = taosMemoryCalloc(1, sizeof(SBseBatch));
  if (p == NULL) {
    TSDB_CHECK_CODE(code = terrno, lino, _error);
  }

  p->len = 0;
  p->seq = 0;
  p->cap = 1024;
  p->buf = taosMemCalloc(1, p->cap);
  if (p->buf == NULL) {
    TSDB_CHECK_CODE(code = terrno, lino, _error);
  }

  p->pSeq = taosArrayInit(nKeys, sizeof(SBlockItemInfo));
  if (p->pSeq == NULL) {
    TSDB_CHECK_CODE(code = terrno, lino, _error);
  }

  BSE_QUEUE_INIT(&p->node);

  *pBatch = p;

_error:
  if (code != 0) {
    bseError("failed to create bse batch since %s at line %d", tstrerror(code), lino);
    bseBatchDestroy(p);
  }
  return code;
}
int32_t bseBatchSetParam(SBseBatch *pBatch, int64_t seq, int32_t cap) {
  pBatch->seq = seq;
  return taosArrayEnsureCap(pBatch->pSeq, cap);
}
int32_t bseBatchInit(SBse *pBse, SBseBatch **pBatch, int32_t nKeys) {
  int32_t    code = 0;
  int32_t    lino = 0;
  SBseBatch *p = NULL;
  uint64_t   sseq = 0;

  // atomic later
  (void)taosThreadMutexLock(&pBse->mutex);
  sseq = pBse->seq;
  pBse->seq += nKeys;

  code = bseBatchMgtGet(pBse->batchMgt, &p);
  (void)taosThreadMutexUnlock(&pBse->mutex);

  bseDebug("vgId:%d bse seq start from: %" PRId64 " to %" PRId64 "", BSE_VGID(pBse), sseq, sseq + nKeys - 1);
  TSDB_CHECK_CODE(code, lino, _error);

  code = bseBatchSetParam(p, sseq, nKeys);
  TSDB_CHECK_CODE(code, lino, _error);

  p->startSeq = sseq;
  p->pBse = pBse;
  *pBatch = p;
_error:
  if (code != 0) {
    bseError("vgId:%d failed to build batch since %s", BSE_VGID(pBse), tstrerror(code));
    bseBatchDestroy(p);
  }
  return code;
}

int32_t bseBatchPut(SBseBatch *pBatch, int64_t *seq, uint8_t *value, int32_t len) {
  int32_t code = 0;
  int32_t lino = 0;
  int32_t offset = 0;

  int64_t lseq = pBatch->seq;

  code = bseBatchMayResize(pBatch, pBatch->len + len);
  TSDB_CHECK_CODE(code, lino, _error);

  uint8_t *p = pBatch->buf + pBatch->len;
  pBatch->len += taosEncodeBinary((void **)&p, value, len);

  SBlockItemInfo info = {.size = len, .seq = lseq};
  if (taosArrayPush(pBatch->pSeq, &info) == NULL) {
    TSDB_CHECK_CODE(code = terrno, lino, _error);
  }

  pBatch->seq++;
  pBatch->num++;

  *seq = lseq;
  bseDebug("succ to put seq %" PRId64 " to batch", lseq);

_error:
  if (code != 0) {
    bseError("vgId:%d failed to put value by seq %" PRId64 " at line %d since %s", BSE_VGID((SBse *)pBatch->pBse), lseq,
             lino, tstrerror(code));
  }
  return code;
}

int32_t bseBatchGetSize(SBseBatch *pBatch, int32_t *sz) {
  int32_t code = 0;

  if (pBatch == NULL) return TSDB_CODE_INVALID_MSG;
  *sz = pBatch->len;

  return code;
}

int32_t bseBatchExccedLimit(SBseBatch *pBatch) {
  if (pBatch == NULL) return 0;
  SBse *pBse = pBatch->pBse;
  if ((pBatch->len + 128) >= (BSE_BLOCK_SIZE(pBse) >> 2)) {
    return 1;
  }
  return 0;
}

int32_t bseBatchGet(SBseBatch *pBatch, uint64_t seq, uint8_t **pValue, int32_t *len) {
  int32_t code = 0;
  return 0;
}
void bseBatchClear(SBseBatch *pBatch) {
  pBatch->len = 0;
  pBatch->num = 0;
  pBatch->seq = 0;
  pBatch->commited = 0;
  BSE_QUEUE_REMOVE(&pBatch->node);
  taosArrayClear(pBatch->pSeq);
}
void bseBatchDestroy(SBseBatch *pBatch) {
  if (pBatch == NULL) return;

  int32_t code = 0;
  taosMemoryFree(pBatch->buf);
  taosArrayDestroy(pBatch->pSeq);
  BSE_QUEUE_REMOVE(&pBatch->node);

  taosMemoryFree(pBatch);
}

int32_t bseBatchMayResize(SBseBatch *pBatch, int32_t alen) {
  int32_t lino = 0;
  int32_t code = 0;
  if (alen > pBatch->cap) {
    int32_t cap = pBatch->cap;
    while (cap < alen) {
      cap <<= 1;
    }

    uint8_t *buf = taosMemRealloc(pBatch->buf, cap);
    if (buf == NULL) {
      TSDB_CHECK_CODE(code = terrno, lino, _error);
    }

    pBatch->cap = cap;
    pBatch->buf = buf;
  } else {
    return code;
  }
_error:
  if (code != 0) {
    bseError("failed to resize batch buffer since %s at line %d", tstrerror(code), lino);
  }
  return code;
}

static int32_t seqComparFunc(const void *p1, const void *p2) {
  uint64_t pu1 = *(const uint64_t *)p1;
  uint64_t pu2 = *(const uint64_t *)p2;
  if (pu1 == pu2) {
    return 0;
  } else {
    return (pu1 < pu2) ? -1 : 1;
  }
}
int32_t bseMultiGet(SBse *pBse, SArray *pKey, SArray *ppValue) {
  int32_t code = 0;
  taosSort(pKey->pData, taosArrayGetSize(pKey), sizeof(int64_t), seqComparFunc);
  (void)taosThreadMutexLock(&pBse->mutex);
  (void)taosThreadMutexUnlock(&pBse->mutex);
  return code;
}
// int32_t bseIterate(SBse *pBse, uint64_t start, uint64_t end, SArray *pValue) {
//   int32_t code = 0;
//   taosThreadMutexLock(&pBse->mutex);
//   taosThreadMutexUnlock(&pBse->mutex);
//   return code;
// }

int32_t bseGenCommitInfo(SBse *pBse, SArray *pFileSet) {
  int32_t code = 0;
  int32_t lino = 0;
  char    buf[TSDB_FILENAME_LEN] = {0};
  char   *pBuf = NULL;
  int32_t len = 0;

  code = bseSerailCommitInfo(pBse, pFileSet, &pBuf, &len);
  TSDB_CHECK_CODE(code, lino, _error);

  bseBuildCurrentFullName(pBse, buf);

  // Use taosWriteCfgFile for encrypted write (atomic with temp file)
  // Note: taosWriteCfgFile uses global tsCfgKey for encryption
  code = taosWriteCfgFile(buf, pBuf, len);
  if (code != 0) {
    bseError("vgId:%d failed to write CURRENT file since %s", BSE_VGID(pBse), tstrerror(code));
    TSDB_CHECK_CODE(code, lino, _error);
  }

  // taosWriteCfgFile renames CURRENT.tmp over CURRENT internally; fsync the directory so
  // the rename itself survives a crash. The rename already took effect, so a dir-fsync
  // failure is a durability concern only - same as the meta commit publish: failing here would
  // wedge every later commit on filesystems where fsync(O_DIRECTORY) returns EINVAL
  // (NFS, some overlay mounts), and vnodeCommit propagates bseCommit failures
  int32_t fsyncCode = taosFsyncDirectory(pBse->path);
  if (fsyncCode != 0 && fsyncCode != TSDB_CODE_OPS_NOT_SUPPORT) {
    bseWarn("vgId:%d failed to fsync dir after CURRENT rename since %s", BSE_VGID(pBse), tstrerror(fsyncCode));
  }

_error:
  if (code != 0) {
    bseError("vgId:%d failed to gen commit info since %s", BSE_VGID(pBse), tstrerror(code));
  }
  taosMemoryFree(pBuf);
  return code;
}

int32_t bseCommitFinish(SBse *pBse) {
  // taosWriteCfgFile already handles atomic write with temp file and rename
  // No additional action needed here
  return 0;
}
int32_t bseCommitDo(SBse *pBse, SArray *pFileSet) {
  int32_t code = 0;
  int32_t lino = 0;

  code = bseGenCommitInfo(pBse, pFileSet);
  TSDB_CHECK_CODE(code, lino, _error);

  code = bseCommitFinish(pBse);
  TSDB_CHECK_CODE(code, lino, _error);
_error:
  if (code != 0) {
    bseError("vgId:%d failed to commit at line %d since %s", BSE_VGID(pBse), lino, tstrerror(code));
  }
  return code;
}

// caller must hold pBse->rwlock (write): the commit file list is guarded by the rwlock so
// that readers (bseGet) can walk it under the read lock without taking pBse->mutex
static int32_t bseUpdateCommitInfoImpl(SBse *pBse, SBseLiveFileInfo *pInfo, SArray **ppResult) {
  int32_t code = 0;
  int32_t lino = 0;

  SBseCommitInfo *pCommit = &pBse->commitInfo;

  if (pCommit->pFileList == NULL) {
    // a failed reload left the commit list unusable: fail fast instead of pushing into NULL
    TSDB_CHECK_CODE(code = TSDB_CODE_INVALID_CFG, lino, _error);
  }

  // update the entry of the committed table in place, and only ever move it forward:
  // bseCommit and table rotation are serialized by commitMetaMutex, but keep the monotonic
  // guard as a defensive check - overwriting a newer entry with an older info would
  // regress the CURRENT file and recovery would truncate live data. Unknown tables are
  // appended.
  SBseLiveFileInfo *pExist = NULL;
  for (int32_t i = 0; i < taosArrayGetSize(pCommit->pFileList); i++) {
    SBseLiveFileInfo *pInfo2 = taosArrayGet(pCommit->pFileList, i);
    if (pInfo2->timestamp == pInfo->timestamp) {
      pExist = pInfo2;
      break;
    }
  }

  if (pExist != NULL) {
    if (pInfo->size >= pExist->size) {
      *pExist = *pInfo;
    } else {
      bseWarn("vgId:%d skip stale commit info of table %" PRId64 ": size %" PRId64 " < %" PRId64, BSE_VGID(pBse),
              pInfo->timestamp, pInfo->size, pExist->size);
    }
  } else if (taosArrayPush(pCommit->pFileList, pInfo) == NULL) {
    TSDB_CHECK_CODE(code = terrno, lino, _error);
  }

  code = bseGetAliveFileList(pBse, ppResult, 0);
  TSDB_CHECK_CODE(code, lino, _error);

_error:
  if (code != 0) {
    bseError("vgId:%d failed to update commit info since %s", BSE_VGID(pBse), tstrerror(code));
  }
  return code;
}

// caller must hold pBse->rwlock (write): update the commit file list and persist the
// CURRENT file atomically wrt table rotation and other committers
int32_t bseCommitMeta(SBse *pBse, SBseLiveFileInfo *pInfo, SArray **ppLiveFile) {
  int32_t code = 0;
  int32_t lino = 0;

  // mark dirty before touching the in-memory list: any failure below leaves CURRENT out
  // of sync with commitInfo and the next commit must rewrite it before preparing again
  pBse->commitInfoDirty = 1;
  code = bseUpdateCommitInfoImpl(pBse, pInfo, ppLiveFile);
  TSDB_CHECK_CODE(code, lino, _error);

  code = bseCommitDo(pBse, *ppLiveFile);
  TSDB_CHECK_CODE(code, lino, _error);
  pBse->commitInfoDirty = 0;

_error:
  if (code != 0) {
    bseError("vgId:%d failed to commit meta at line %d since %s", BSE_VGID(pBse), lino, tstrerror(code));
  }
  return code;
}

// caller must hold pBse->rwlock (write) and pBse->commitMetaMutex
int32_t bseCommitInfoFlushDirty(SBse *pBse) {
  int32_t code = 0;
  int32_t lino = 0;
  SArray *pLiveFile = NULL;

  if (pBse == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  if (!pBse->commitInfoDirty) {
    return 0;
  }

  code = bseGetAliveFileList(pBse, &pLiveFile, 0);
  TSDB_CHECK_CODE(code, lino, _error);

  code = bseCommitDo(pBse, pLiveFile);
  TSDB_CHECK_CODE(code, lino, _error);
  pBse->commitInfoDirty = 0;

_error:
  if (code != 0) {
    bseError("vgId:%d failed to flush dirty commit info since %s", BSE_VGID(pBse), tstrerror(code));
  }
  taosArrayDestroy(pLiveFile);
  return code;
}

int32_t bseGetAliveFileList(SBse *pBse, SArray **pFileList, int8_t lock) {
  int32_t code = 0;
  int32_t lino = 0;

  SArray *p = taosArrayInit(4, sizeof(SBseLiveFileInfo));
  if (p == NULL) {
    // fail BEFORE the lock is taken: the _error path unlocks conditionally on `lock` and
    // would unlock an rwlock this thread never acquired. taosArrayInit's allocation
    // failure path returns NULL WITHOUT setting terrno - default it explicitly or this
    // would return 0 (fake success) with the out-params untouched
    code = (terrno != 0) ? terrno : TSDB_CODE_OUT_OF_MEMORY;
    bseError("vgId:%d failed to init alive file list array since %s", BSE_VGID(pBse), tstrerror(code));
    return code;
  }

  if (lock) {
    (void)taosThreadRwlockRdlock(&pBse->rwlock);
  }

  if (taosArrayAddAll(p, pBse->commitInfo.pFileList) == NULL) {
    // same defaulting as the init branch above: the realloc failure inside AddAll does
    // not set terrno either, and returning 0 here would hand out an empty list as
    // success (serialized into CURRENT it would wipe every data file on restart)
    code = (terrno != 0) ? terrno : TSDB_CODE_OUT_OF_MEMORY;
    TSDB_CHECK_CODE(code, lino, _error);
  }

  *pFileList = p;
_error:
  if (code != 0) {
    // never hand out an empty/partial list as success: callers may serialize it into the
    // CURRENT file, and a restart would then delete every data file not listed in it
    taosArrayDestroy(p);
    bseError("vgId:%d failed to get alive file list since %s", BSE_VGID(pBse), tstrerror(code));
  }
  if (lock) {
    (void)taosThreadRwlockUnlock(&pBse->rwlock);
  }
  return code;
}

int8_t bseSkipCommit(SBse *pBse, SBseLiveFileInfo *info) {
  if (info->size == 0) {
    bseDebug("vgId:%d no data to commit", BSE_VGID(pBse));
    return 1;
  }
  return 0;
}

int32_t bseCommit(SBse *pBse) {
  // Generate static info and footer info;
  int64_t cost = 0;
  int32_t code = 0;
  int32_t line = 0;
  int64_t st = taosGetTimestampMs();
  SArray *pLiveFile = NULL;

  // serialize prepare -> publish with table rotation and other bseCommit calls: the temp
  // meta file is per table and must not be overwritten before it is published
  (void)taosThreadMutexLock(&pBse->commitMetaMutex);

  // finish a dirty CURRENT or a meta commit prepared by an earlier failed bseCommit
  // before a new prepare can overwrite its temp meta file
  if (pBse->commitInfoDirty || bseTableMgtHasPendingMeta(pBse->pTableMgt)) {
    SBseLiveFileInfo pendingInfo = {0};
    int8_t           hasPending = 0;

    (void)taosThreadRwlockWrlock(&pBse->rwlock);
    code = bseCommitInfoFlushDirty(pBse);
    if (code == TSDB_CODE_SUCCESS) {
      code = bseTableMgtPublishPendingMeta(pBse->pTableMgt, &pendingInfo, &hasPending);
    }
    if (code == TSDB_CODE_SUCCESS && hasPending) {
      code = bseTableMgtCommitFinish(pBse->pTableMgt);
      if (code == TSDB_CODE_SUCCESS && !bseSkipCommit(pBse, &pendingInfo)) {
        code = bseCommitMeta(pBse, &pendingInfo, &pLiveFile);
      }
    }
    (void)taosThreadRwlockUnlock(&pBse->rwlock);
    taosArrayDestroy(pLiveFile);
    pLiveFile = NULL;
    TSDB_CHECK_CODE(code, line, _error);
  }

  do {
    int8_t moreData = 0;
    // bseTableMgtCommit fills this, but CURRENT only follows a successfully published
    // pending meta (pendingInfo), never this raw prepare result
    SBseLiveFileInfo unusedInfo = {0};
    SBseLiveFileInfo pendingInfo = {0};
    int8_t hasPending = 0;

    // phase 1/2 under the read lock: flush the immutable memtable, fsync the data file and
    // prepare (write + fsync) the temp meta file. The live meta file is not changed here,
    // so concurrent readers and snapshot file reads keep seeing the old committed state
    (void)taosThreadRwlockRdlock(&pBse->rwlock);
    code = bseTableMgtCommit(pBse->pTableMgt, &unusedInfo, &moreData);
    (void)taosThreadRwlockUnlock(&pBse->rwlock);
    TSDB_CHECK_CODE(code, line, _error);

    // publish under the write lock: rename the prepared meta over the live one and rewrite
    // CURRENT in the same critical section, so a snapshot capture can never observe a new
    // meta with an old CURRENT (or the reverse)
    (void)taosThreadRwlockWrlock(&pBse->rwlock);
    code = bseTableMgtPublishPendingMeta(pBse->pTableMgt, &pendingInfo, &hasPending);
    if (code == TSDB_CODE_SUCCESS) {
      // consume the immutable memtable only after the meta is visible on disk; clearing it
      // earlier would make concurrent readers fall back to a live meta that does not yet
      // contain this commit's data blocks
      code = bseTableMgtCommitFinish(pBse->pTableMgt);
    }
    // publish is the only source of truth: only advance CURRENT when a pending meta was
    // actually renamed into place (a concurrent reload could not clear it without the
    // same rwlock/commitMetaMutex, but keep this structurally safe)
    if (code == TSDB_CODE_SUCCESS && hasPending && !bseSkipCommit(pBse, &pendingInfo)) {
      code = bseCommitMeta(pBse, &pendingInfo, &pLiveFile);
    }
    (void)taosThreadRwlockUnlock(&pBse->rwlock);
    taosArrayDestroy(pLiveFile);
    pLiveFile = NULL;
    TSDB_CHECK_CODE(code, line, _error);

    // a drained immutable memtable leaves the active memtable pending for one more pass
    if (!moreData) {
      break;
    }
  } while (true);

_error:
  cost = taosGetTimestampMs() - st;
  if (cost >= 1000) {
    bseWarn("vgId:%d bse commit cost %" PRId64 " ms", BSE_VGID(pBse), cost);
  }
  if (code != 0) {
    bseError("vgId:%d failed to commit at line %d since %s", BSE_VGID(pBse), line, tstrerror(code));
  }
  taosArrayDestroy(pLiveFile);
  (void)taosThreadMutexUnlock(&pBse->commitMetaMutex);

  return code;
}

int32_t bseRollback(SBse *pBse, int64_t ver) {
  // TODO
  int32_t code = 0;
  return code;
}

int32_t bseRollbackImpl(SBse *pBse) {
  int32_t code = 0;
  return code;
}

int32_t bseCompact(SBse *pBse) {
  // impl later
  int32_t code = 0;
  return code;
}

int32_t bseDelete(SBse *pBse, SSeqRange range) {
  int32_t code = 0;
  return code;
}

int32_t bseUpdateCfg(SBse *pBse, SBseCfg *pCfg) {
  int32_t code = 0;
  if (pCfg == NULL) {
    return TSDB_CODE_INVALID_MSG;
  }

  (void)taosThreadMutexLock(&pBse->mutex);
  if (pCfg->blockSize > 0) {
    pBse->cfg.blockSize = pCfg->blockSize;
  }

  if (pCfg->keepDays > 0) {
    pBse->cfg.keepDays = pCfg->keepDays;
  }

  if (pCfg->compressType >= kNoCompres && pCfg->compressType <= kZxCompress) {
    pBse->cfg.compressType = pCfg->compressType;
  }

  if (pCfg->tableCacheSize >= 0) {
    pBse->cfg.tableCacheSize = pCfg->tableCacheSize;
  }

  if (pCfg->blockCacheSize >= 0) {
    pBse->cfg.blockCacheSize = pCfg->blockCacheSize;
  }
  (void)taosThreadMutexUnlock(&pBse->mutex);
  return code;
}

int32_t bseUpdatCfgNoLock(SBse *pBse, SBseCfg *pCfg) {
  int32_t code = 0;
  if (pCfg == NULL) {
    return TSDB_CODE_INVALID_MSG;
  }
  if (pCfg->blockSize > 0) {
    pBse->cfg.blockSize = pCfg->blockSize;
  }

  if (pCfg->keepDays > 0) {
    pBse->cfg.keepDays = pCfg->keepDays;
  }

  if (pCfg->compressType >= kNoCompres && pCfg->compressType <= kZxCompress) {
    pBse->cfg.compressType = pCfg->compressType;
  }

  if (pCfg->tableCacheSize >= 0) {
    pBse->cfg.tableCacheSize = pCfg->tableCacheSize;
  }

  if (pCfg->blockCacheSize >= 0) {
    pBse->cfg.blockCacheSize = pCfg->blockCacheSize;
  }
  return code;
}
int32_t bseSetCompressType(SBse *pBse, int8_t compressType) {
  int32_t code = 0;
  if (compressType < kNoCompres || compressType > kZxCompress) {
    return TSDB_CODE_INVALID_MSG;
  }
  (void)taosThreadMutexLock(&pBse->mutex);
  pBse->cfg.compressType = compressType;
  (void)taosThreadMutexUnlock(&pBse->mutex);

  return code;
}
int32_t bseSetBlockSize(SBse *pBse, int32_t blockSize) {
  int32_t code = 0;
  if (blockSize <= 0) {
    return TSDB_CODE_INVALID_MSG;
  }
  (void)taosThreadMutexLock(&pBse->mutex);
  pBse->cfg.blockSize = blockSize;
  (void)taosThreadMutexUnlock(&pBse->mutex);

  return code;
}
int32_t bseSetBlockCacheSize(SBse *pBse, int32_t blockCacheSize) {
  int32_t code = 0;
  if (blockCacheSize <= 0) {
    return TSDB_CODE_INVALID_MSG;
  }
  (void)taosThreadMutexLock(&pBse->mutex);
  pBse->cfg.blockCacheSize = blockCacheSize;

  code = bseTableMgtSetBlockCacheSize(pBse->pTableMgt, blockCacheSize);
  (void)taosThreadMutexUnlock(&pBse->mutex);

  return code;
}
int32_t bseSetTableCacheSize(SBse *pBse, int32_t tableCacheSize) {
  int32_t code = 0;
  if (tableCacheSize <= 0) {
    return TSDB_CODE_INVALID_MSG;
  }
  (void)taosThreadMutexLock(&pBse->mutex);

  pBse->cfg.tableCacheSize = tableCacheSize;
  code = bseTableMgtSetTableCacheSize(pBse->pTableMgt, tableCacheSize);
  (void)taosThreadMutexUnlock(&pBse->mutex);

  return code;
}
int32_t bseSetKeepDays(SBse *pBse, int32_t keepDays) {
  int32_t code = 0;
  if (keepDays <= 0) {
    return TSDB_CODE_INVALID_MSG;
  }
  (void)taosThreadMutexLock(&pBse->mutex);
  pBse->cfg.keepDays = keepDays;
  (void)taosThreadMutexUnlock(&pBse->mutex);
  return code;
}
