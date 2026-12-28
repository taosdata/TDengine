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
#include "tencrypt.h"
#include "tjson.h"
#include "vmInt.h"

#define MAX_CONTENT_LEN 2 * 1024 * 1024

int32_t vmOfflineCopyVnode(const char *source, const char *destination) {
  if (source == NULL || destination == NULL) return TSDB_CODE_INVALID_PARA;
  int32_t code = taosCopyDirNoFollow(source, destination);
  if (code != 0) dError("offline vnode copy %s to %s failed since %s; restore from backup if needed", source,
                        destination, tstrerror(code));
  return code;
}

int32_t vmOfflineSplitVnodeList(const char *vnodeDir, int32_t sourceId, int32_t firstId, int32_t secondId) {
  if (vnodeDir == NULL || sourceId <= 0 || firstId <= 0 || secondId <= 0 || sourceId == firstId ||
      sourceId == secondId || firstId == secondId) return TSDB_CODE_INVALID_PARA;
  char path[PATH_MAX] = {0};
  int length = snprintf(path, sizeof(path), "%s%svnodes.json", vnodeDir, TD_DIRSEP);
  if (length < 0 || length >= sizeof(path)) return TSDB_CODE_OUT_OF_RANGE;
  char *content = NULL;
  int32_t contentLen = 0;
  int32_t code = taosReadCfgFile(path, &content, &contentLen);
  if (code != 0) return code;
  if (contentLen > MAX_CONTENT_LEN) {
    taosMemoryFree(content);
    return TSDB_CODE_OUT_OF_RANGE;
  }
  cJSON *root = cJSON_Parse(content);
  taosMemoryFree(content);
  if (root == NULL) return TSDB_CODE_INVALID_JSON_FORMAT;
  cJSON *vnodes = cJSON_GetObjectItem(root, "vnodes");
  if (!cJSON_IsArray(vnodes)) {
    code = TSDB_CODE_INVALID_JSON_FORMAT;
    goto done;
  }
  int sourceIndex = -1;
  int count = cJSON_GetArraySize(vnodes);
  for (int index = 0; index < count; ++index) {
    cJSON *entry = cJSON_GetArrayItem(vnodes, index);
    cJSON *id = cJSON_GetObjectItem(entry, "vgId");
    if (!cJSON_IsNumber(id) || id->valuedouble < 1 || id->valuedouble > INT32_MAX ||
        id->valuedouble != (double)(int32_t)id->valuedouble) {
      code = TSDB_CODE_INVALID_JSON_FORMAT;
      goto done;
    }
    if (id->valueint == firstId || id->valueint == secondId || (id->valueint == sourceId && sourceIndex >= 0)) {
      code = TSDB_CODE_INVALID_PARA;
      goto done;
    }
    if (id->valueint == sourceId) sourceIndex = index;
  }
  if (sourceIndex < 0) {
    code = TSDB_CODE_INVALID_PARA;
    goto done;
  }
  cJSON *sourceEntry = cJSON_GetArrayItem(vnodes, sourceIndex);
  cJSON *first = cJSON_Duplicate(sourceEntry, true);
  cJSON *second = cJSON_Duplicate(sourceEntry, true);
  if (first == NULL || second == NULL) {
    cJSON_Delete(first);
    cJSON_Delete(second);
    code = TSDB_CODE_OUT_OF_MEMORY;
    goto done;
  }
  cJSON_SetNumberValue(cJSON_GetObjectItem(first, "vgId"), firstId);
  cJSON_SetNumberValue(cJSON_GetObjectItem(second, "vgId"), secondId);
  if (!cJSON_ReplaceItemInArray(vnodes, sourceIndex, first)) {
    cJSON_Delete(first);
    cJSON_Delete(second);
    code = TSDB_CODE_OUT_OF_MEMORY;
    goto done;
  }
  if (!cJSON_InsertItemInArray(vnodes, sourceIndex + 1, second)) {
    // The in-memory tree is discarded below; the original file is unchanged because writing happens later.
    cJSON_Delete(second);
    code = TSDB_CODE_OUT_OF_MEMORY;
    goto done;
  }
  content = cJSON_PrintUnformatted(root);
  if (content == NULL) {
    code = TSDB_CODE_OUT_OF_MEMORY;
    goto done;
  }
  if (strlen(content) > MAX_CONTENT_LEN) {
    cJSON_free(content);
    content = NULL;
    code = TSDB_CODE_OUT_OF_RANGE;
    goto done;
  }
  code = taosWriteCfgFile(path, content, strlen(content));
  cJSON_free(content);
done:
  cJSON_Delete(root);
  if (code != 0) dError("offline vnode list split vgId:%d failed since %s; restore from backup if needed", sourceId,
                        tstrerror(code));
  return code;
}

int32_t vmGetAllVnodeListFromHash(SVnodeMgmt *pMgmt, int32_t *numOfVnodes, SVnodeObj ***ppVnodes) {
  int32_t num = 0;
  int32_t size = taosHashGetSize(pMgmt->runngingHash);
  int32_t closedSize = taosHashGetSize(pMgmt->closedHash);
  size += closedSize;
  SVnodeObj **pVnodes = taosMemoryCalloc(size, sizeof(SVnodeObj *));
  if (pVnodes == NULL) {
    return terrno;
  }

  void *pIter = taosHashIterate(pMgmt->runngingHash, NULL);
  while (pIter) {
    SVnodeObj **ppVnode = pIter;
    SVnodeObj  *pVnode = *ppVnode;
    if (pVnode && num < size) {
      int32_t refCount = atomic_add_fetch_32(&pVnode->refCount, 1);
      dTrace("vgId:%d,acquire vnode, vnode:%p, ref:%d", pVnode->vgId, pVnode, refCount);
      pVnodes[num++] = (*ppVnode);
      pIter = taosHashIterate(pMgmt->runngingHash, pIter);
    } else {
      taosHashCancelIterate(pMgmt->runngingHash, pIter);
    }
  }

  pIter = taosHashIterate(pMgmt->closedHash, NULL);
  while (pIter) {
    SVnodeObj **ppVnode = pIter;
    SVnodeObj  *pVnode = *ppVnode;
    if (pVnode && num < size) {
      int32_t refCount = atomic_add_fetch_32(&pVnode->refCount, 1);
      dTrace("vgId:%d, acquire vnode, vnode:%p, ref:%d", pVnode->vgId, pVnode, refCount);
      pVnodes[num++] = (*ppVnode);
      pIter = taosHashIterate(pMgmt->closedHash, pIter);
    } else {
      taosHashCancelIterate(pMgmt->closedHash, pIter);
    }
  }

  *numOfVnodes = num;
  *ppVnodes = pVnodes;

  return 0;
}

int32_t vmGetAllVnodeListFromHashWithCreating(SVnodeMgmt *pMgmt, int32_t *numOfVnodes, SVnodeObj ***ppVnodes) {
  (void)taosThreadRwlockRdlock(&pMgmt->hashLock);

  int32_t num = 0;
  int32_t size = taosHashGetSize(pMgmt->runngingHash);
  int32_t creatingSize = taosHashGetSize(pMgmt->creatingHash);
  size += creatingSize;
  SVnodeObj **pVnodes = taosMemoryCalloc(size, sizeof(SVnodeObj *));
  if (pVnodes == NULL) {
    (void)taosThreadRwlockUnlock(&pMgmt->hashLock);
    return terrno;
  }

  void *pIter = taosHashIterate(pMgmt->runngingHash, NULL);
  while (pIter) {
    SVnodeObj **ppVnode = pIter;
    SVnodeObj  *pVnode = *ppVnode;
    if (pVnode && num < size) {
      int32_t refCount = atomic_add_fetch_32(&pVnode->refCount, 1);
      dTrace("vgId:%d,acquire vnode, vnode:%p, ref:%d", pVnode->vgId, pVnode, refCount);
      pVnodes[num++] = (*ppVnode);
      pIter = taosHashIterate(pMgmt->runngingHash, pIter);
    } else {
      taosHashCancelIterate(pMgmt->runngingHash, pIter);
    }
  }

  pIter = taosHashIterate(pMgmt->creatingHash, NULL);
  while (pIter) {
    SVnodeObj **ppVnode = pIter;
    SVnodeObj  *pVnode = *ppVnode;
    if (pVnode && num < size) {
      int32_t refCount = atomic_add_fetch_32(&pVnode->refCount, 1);
      dTrace("vgId:%d, acquire vnode, vnode:%p, ref:%d", pVnode->vgId, pVnode, refCount);
      pVnodes[num++] = (*ppVnode);
      pIter = taosHashIterate(pMgmt->creatingHash, pIter);
    } else {
      taosHashCancelIterate(pMgmt->creatingHash, pIter);
    }
  }
  (void)taosThreadRwlockUnlock(&pMgmt->hashLock);

  *numOfVnodes = num;
  *ppVnodes = pVnodes;

  return 0;
}

int32_t vmGetVnodeListFromHash(SVnodeMgmt *pMgmt, int32_t *numOfVnodes, SVnodeObj ***ppVnodes) {
  (void)taosThreadRwlockRdlock(&pMgmt->hashLock);

  int32_t     num = 0;
  int32_t     size = taosHashGetSize(pMgmt->runngingHash);
  SVnodeObj **pVnodes = taosMemoryCalloc(size, sizeof(SVnodeObj *));
  if (pVnodes == NULL) {
    (void)taosThreadRwlockUnlock(&pMgmt->hashLock);
    return terrno;
  }

  void *pIter = taosHashIterate(pMgmt->runngingHash, NULL);
  while (pIter) {
    SVnodeObj **ppVnode = pIter;
    SVnodeObj  *pVnode = *ppVnode;
    if (pVnode && num < size) {
      int32_t refCount = atomic_add_fetch_32(&pVnode->refCount, 1);
      dTrace("vgId:%d, acquire vnode, vnode:%p, ref:%d", pVnode->vgId, pVnode, refCount);
      pVnodes[num++] = (*ppVnode);
      pIter = taosHashIterate(pMgmt->runngingHash, pIter);
    } else {
      taosHashCancelIterate(pMgmt->runngingHash, pIter);
    }
  }

  (void)taosThreadRwlockUnlock(&pMgmt->hashLock);
  *numOfVnodes = num;
  *ppVnodes = pVnodes;

  return 0;
}

static int32_t vmDecodeVnodeList(SJson *pJson, SVnodeMgmt *pMgmt, SWrapperCfg **ppCfgs, int32_t *numOfVnodes) {
  int32_t      code = -1;
  SWrapperCfg *pCfgs = NULL;
  *ppCfgs = NULL;

  SJson *vnodes = tjsonGetObjectItem(pJson, "vnodes");
  if (vnodes == NULL) return TSDB_CODE_INVALID_JSON_FORMAT;

  int32_t vnodesNum = cJSON_GetArraySize(vnodes);
  if (vnodesNum > 0) {
    pCfgs = taosMemoryCalloc(vnodesNum, sizeof(SWrapperCfg));
    if (pCfgs == NULL) return terrno;
  }

  for (int32_t i = 0; i < vnodesNum; ++i) {
    SJson *vnode = tjsonGetArrayItem(vnodes, i);
    if (vnode == NULL) {
      code = TSDB_CODE_INVALID_JSON_FORMAT;
      goto _OVER;
    }

    SWrapperCfg *pCfg = &pCfgs[i];
    tjsonGetInt32ValueFromDouble(vnode, "vgId", pCfg->vgId, code);
    if (code != 0) goto _OVER;
    tjsonGetInt32ValueFromDouble(vnode, "dropped", pCfg->dropped, code);
    if (code != 0) goto _OVER;
    tjsonGetInt32ValueFromDouble(vnode, "vgVersion", pCfg->vgVersion, code);
    if (code != 0) goto _OVER;
    tjsonGetInt32ValueFromDouble(vnode, "diskPrimary", pCfg->diskPrimary, code);
    if (code != 0) goto _OVER;
    tjsonGetInt32ValueFromDouble(vnode, "toVgId", pCfg->toVgId, code);
    if (code != 0) goto _OVER;
    if ((code = tjsonGetBigIntValue(vnode, "mountId", &pCfg->mountId)) != 0) goto _OVER;

    snprintf(pCfg->path, sizeof(pCfg->path), "%s%svnode%d", pMgmt->path, TD_DIRSEP, pCfg->vgId);
  }

  code = 0;
  *ppCfgs = pCfgs;
  *numOfVnodes = vnodesNum;

_OVER:
  if (*ppCfgs == NULL) taosMemoryFree(pCfgs);
  return code;
}

int32_t vmGetVnodeListFromFile(SVnodeMgmt *pMgmt, SWrapperCfg **ppCfgs, int32_t *numOfVnodes) {
  int32_t      code = -1;
  char        *pData = NULL;
  int32_t      dataLen = 0;
  SJson       *pJson = NULL;
  char         file[PATH_MAX] = {0};
  SWrapperCfg *pCfgs = NULL;
  snprintf(file, sizeof(file), "%s%svnodes.json", pMgmt->path, TD_DIRSEP);

  if (taosStatFile(file, NULL, NULL, NULL) < 0) {
    code = terrno;
    dInfo("vnode file:%s does not exist, reason:%s", file, tstrerror(code));
    code = 0;
    return code;
  }

  // Use taosReadCfgFile for automatic decryption support (returns null-terminated string)
  code = taosReadCfgFile(file, &pData, &dataLen);
  if (code != 0) {
    dError("failed to read vnode file:%s since %s", file, tstrerror(code));
    goto _OVER;
  }

  pJson = tjsonParse(pData);
  if (pJson == NULL) {
    code = TSDB_CODE_INVALID_JSON_FORMAT;
    goto _OVER;
  }

  if (vmDecodeVnodeList(pJson, pMgmt, ppCfgs, numOfVnodes) < 0) {
    code = TSDB_CODE_INVALID_JSON_FORMAT;
    goto _OVER;
  }

  code = 0;
  dInfo("successfully read vnode file %s", file);

_OVER:
  if (pData != NULL) taosMemoryFree(pData);
  if (pJson != NULL) cJSON_Delete(pJson);

  if (code != 0) {
    dError("failed to read vnode file:%s since %s", file, tstrerror(code));
  }
  return code;
}

static int32_t vmEncodeVnodeList(SJson *pJson, SVnodeObj **ppVnodes, int32_t numOfVnodes) {
  int32_t code = 0;
  SJson  *vnodes = tjsonCreateArray();
  if (vnodes == NULL) {
    return terrno;
  }
  if ((code = tjsonAddItemToObject(pJson, "vnodes", vnodes)) < 0) {
    tjsonDelete(vnodes);
    return code;
  };

  for (int32_t i = 0; i < numOfVnodes; ++i) {
    SVnodeObj *pVnode = ppVnodes[i];
    if (pVnode == NULL) continue;

    SJson *vnode = tjsonCreateObject();
    if (vnode == NULL) return terrno;
    if ((code = tjsonAddDoubleToObject(vnode, "vgId", pVnode->vgId)) < 0) return code;
    if ((code = tjsonAddDoubleToObject(vnode, "dropped", pVnode->dropped)) < 0) return code;
    if ((code = tjsonAddDoubleToObject(vnode, "vgVersion", pVnode->vgVersion)) < 0) return code;
    if ((code = tjsonAddDoubleToObject(vnode, "diskPrimary", pVnode->diskPrimary)) < 0) return code;
    if (pVnode->toVgId) {
      if ((code = tjsonAddDoubleToObject(vnode, "toVgId", pVnode->toVgId)) < 0) return code;
    }
    if (pVnode->mountId) {
      if ((code = tjsonAddIntegerToObject(vnode, "mountId", pVnode->mountId)) < 0) return code;
    }
    if ((code = tjsonAddItemToArray(vnodes, vnode)) < 0) return code;
  }

  return 0;
}

int32_t vmWriteVnodeListToFile(SVnodeMgmt *pMgmt) {
  int32_t     code = -1;
  char       *buffer = NULL;
  SJson      *pJson = NULL;
  SVnodeObj **ppVnodes = NULL;
  char        realfile[PATH_MAX] = {0};
  int32_t     lino = 0;

  int32_t nBytes = snprintf(realfile, sizeof(realfile), "%s%svnodes.json", pMgmt->path, TD_DIRSEP);
  if (nBytes <= 0 || nBytes >= sizeof(realfile)) {
    return TSDB_CODE_OUT_OF_RANGE;
  }

  int32_t numOfVnodes = 0;
  (void)taosThreadRwlockWrlock(&pMgmt->hashLock);
  TAOS_CHECK_GOTO(vmGetAllVnodeListFromHash(pMgmt, &numOfVnodes, &ppVnodes), &lino, _OVER);

  // terrno = TSDB_CODE_OUT_OF_MEMORY;
  pJson = tjsonCreateObject();
  if (pJson == NULL) {
    code = terrno;
    goto _OVER;
  }
  TAOS_CHECK_GOTO(vmEncodeVnodeList(pJson, ppVnodes, numOfVnodes), &lino, _OVER);

  buffer = tjsonToString(pJson);
  if (buffer == NULL) {
    code = TSDB_CODE_INVALID_JSON_FORMAT;
    lino = __LINE__;
    goto _OVER;
  }

  int32_t len = strlen(buffer);
  
  // Use encrypted write if tsCfgKey is enabled
  code = taosWriteCfgFile(realfile, buffer, len);
  if (code != 0) {
    lino = __LINE__;
    goto _OVER;
  }

  dInfo("succeed to write vnodes file:%s, vnodes:%d", realfile, numOfVnodes);

_OVER:
  (void)taosThreadRwlockUnlock(&pMgmt->hashLock);

  if (pJson != NULL) tjsonDelete(pJson);
  if (buffer != NULL) taosMemoryFree(buffer);
  if (ppVnodes != NULL) {
    for (int32_t i = 0; i < numOfVnodes; ++i) {
      SVnodeObj *pVnode = ppVnodes[i];
      if (pVnode != NULL) {
        vmReleaseVnode(pMgmt, pVnode);
      }
    }
    taosMemoryFree(ppVnodes);
  }

  if (code != 0) {
    dError("failed to write vnodes file:%s at line:%d since %s, vnodes:%d", realfile, lino, tstrerror(code),
           numOfVnodes);
  }
  return code;
}

#ifdef USE_MOUNT
static int32_t vmDecodeMountList(SJson *pJson, SVnodeMgmt *pMgmt, SMountCfg **ppCfgs, int32_t *numOfMounts) {
  int32_t    code = 0, lino = 0;
  int32_t    mountsNum = 0;
  SMountCfg *pCfgs = NULL;
  SJson     *mounts = NULL;

  if (!(mounts = tjsonGetObjectItem(pJson, "mounts"))) {
    goto _exit;
  }
  if ((mountsNum = cJSON_GetArraySize(mounts)) > 0) {
    TSDB_CHECK_NULL((pCfgs = taosMemoryMalloc(mountsNum * sizeof(SMountCfg))), code, lino, _exit, terrno);
  }

  for (int32_t i = 0; i < mountsNum; ++i) {
    SJson *mount = tjsonGetArrayItem(mounts, i);
    TSDB_CHECK_NULL(mount, code, lino, _exit, TSDB_CODE_INVALID_JSON_FORMAT);
    SMountCfg *pCfg = &pCfgs[i];
    TAOS_CHECK_EXIT(tjsonGetBigIntValue(mount, "mountId", &pCfg->mountId));
    TAOS_CHECK_EXIT(tjsonGetStringValue2(mount, "name", pCfg->name, sizeof(pCfg->name)));
    TAOS_CHECK_EXIT(tjsonGetStringValue2(mount, "path", pCfg->path, sizeof(pCfg->path)));
  }
_exit:
  if (code) {
    dError("failed to decode mount list at line %d since %s", lino, tstrerror(code));
    if (pCfgs) {
      taosMemoryFree(pCfgs);
      pCfgs = NULL;
    }
  }
  *numOfMounts = mountsNum;
  *ppCfgs = pCfgs;
  return code;
}

int32_t vmGetMountListFromFile(SVnodeMgmt *pMgmt, SMountCfg **ppCfgs, int32_t *numOfMounts) {
  int32_t    code = 0, lino = 0;
  int64_t    size = 0;
  TdFilePtr  pFile = NULL;
  char      *pData = NULL;
  SJson     *pJson = NULL;
  char       file[PATH_MAX] = {0};
  SMountCfg *pCfgs = NULL;
  snprintf(file, sizeof(file), "%s%smounts.json", pMgmt->path, TD_DIRSEP);

  if (!taosCheckExistFile(file)) goto _exit;
  TAOS_CHECK_EXIT(taosStatFile(file, &size, NULL, NULL));
  TSDB_CHECK_NULL((pFile = taosOpenFile(file, TD_FILE_READ)), code, lino, _exit, terrno);
  TSDB_CHECK_NULL((pData = taosMemoryMalloc(size + 1)), code, lino, _exit, terrno);
  if (taosReadFile(pFile, pData, size) != size) {
    TAOS_CHECK_EXIT(terrno);
  }
  pData[size] = '\0';
  TSDB_CHECK_NULL((pJson = tjsonParse(pData)), code, lino, _exit, TSDB_CODE_INVALID_JSON_FORMAT);
  TAOS_CHECK_EXIT(vmDecodeMountList(pJson, pMgmt, ppCfgs, numOfMounts));
  dInfo("successfully read mounts file %s", file);
_exit:
  if (pData != NULL) taosMemoryFree(pData);
  if (pJson != NULL) cJSON_Delete(pJson);
  if (pFile != NULL) taosCloseFile(&pFile);
  if (code != 0) {
    dError("failed to read mounts file:%s since %s", file, tstrerror(code));
  }
  return code;
}

static int32_t vmEncodeMountList(SVnodeMgmt *pMgmt, SJson *pJson) {
  int32_t    code = 0, lino = 0;
  SHashObj  *pTfsHash = pMgmt->mountTfsHash;
  int32_t    numOfMounts = 0;
  SJson     *mounts = NULL;
  SJson     *mount = NULL;
  SMountTfs *pTfs = NULL;

  if ((numOfMounts = taosHashGetSize(pTfsHash)) < 0) {
    goto _exit;
  }
  TSDB_CHECK_NULL((mounts = tjsonCreateArray()), code, lino, _exit, terrno);
  if ((code = tjsonAddItemToObject(pJson, "mounts", mounts))) {
    tjsonDelete(mounts);
    TAOS_CHECK_EXIT(code);
  }
  size_t keyLen = sizeof(int64_t);
  while ((pTfs = taosHashIterate(pTfsHash, pTfs))) {
    TSDB_CHECK_NULL((mount = tjsonCreateObject()), code, lino, _exit, terrno);
    if (!mount) TAOS_CHECK_EXIT(terrno);
    int64_t mountId = *(int64_t *)taosHashGetKey(pTfs, NULL);
    TAOS_CHECK_EXIT(tjsonAddIntegerToObject(mount, "mountId", mountId));
    TAOS_CHECK_EXIT(tjsonAddStringToObject(mount, "name", (*(SMountTfs **)pTfs)->name));
    TAOS_CHECK_EXIT(tjsonAddStringToObject(mount, "path", (*(SMountTfs **)pTfs)->path));
    TAOS_CHECK_EXIT(tjsonAddItemToArray(mounts, mount));
    mount = NULL;
  }
_exit:
  if (code != 0) {
    if (mount) tjsonDelete(mount);
    if (pTfs) taosHashCancelIterate(pTfsHash, pTfs);
    dError("failed to encode mount list at line %d since %s", lino, tstrerror(code));
  }
  TAOS_RETURN(code);
}
#endif

int32_t vmWriteMountListToFile(SVnodeMgmt *pMgmt) {
  int32_t     code = 0, lino = 0, ret = 0;
#ifdef USE_MOUNT
  char       *buffer = NULL;
  SJson      *pJson = NULL;
  TdFilePtr   pFile = NULL;
  SVnodeObj **ppVnodes = NULL;
  char        file[PATH_MAX] = {0};
  char        realfile[PATH_MAX] = {0};
  bool        unlock = false;

  int32_t nBytes = snprintf(file, sizeof(file), "%s%smounts_tmp.json", pMgmt->path, TD_DIRSEP);
  if (nBytes <= 0 || nBytes >= sizeof(file)) {
    TAOS_CHECK_EXIT(TSDB_CODE_OUT_OF_RANGE);
  }
  nBytes = snprintf(realfile, sizeof(realfile), "%s%smounts.json", pMgmt->path, TD_DIRSEP);
  if (nBytes <= 0 || nBytes >= sizeof(realfile)) {
    TAOS_CHECK_EXIT(TSDB_CODE_OUT_OF_RANGE);
  }
  TSDB_CHECK_NULL((pJson = tjsonCreateObject()), code, lino, _exit, terrno);
  TAOS_CHECK_EXIT(vmEncodeMountList(pMgmt, pJson));
  TSDB_CHECK_NULL((buffer = tjsonToString(pJson)), code, lino, _exit, terrno);
  TAOS_CHECK_EXIT(taosThreadMutexLock(&pMgmt->mutex));
  unlock = true;
  TSDB_CHECK_NULL((pFile = taosOpenFile(file, TD_FILE_CREATE | TD_FILE_WRITE | TD_FILE_TRUNC | TD_FILE_WRITE_THROUGH)),
                  code, lino, _exit, terrno);

  int32_t len = strlen(buffer);
  if ((code = taosWriteFile(pFile, buffer, len)) <= 0) {
    TAOS_CHECK_EXIT(code);
  }
  TAOS_CHECK_EXIT(taosFsyncFile(pFile));
  TAOS_CHECK_EXIT(taosCloseFile(&pFile));
  TAOS_CHECK_EXIT(taosRenameFile(file, realfile));
  dInfo("succeed to write mounts file:%s", realfile);
_exit:
  if (unlock && (ret = taosThreadMutexUnlock(&pMgmt->mutex))) {
    dError("failed to unlock at line %d when write mounts file since %s", __LINE__, tstrerror(ret));
  }
  if (pJson) tjsonDelete(pJson);
  if (buffer) taosMemoryFree(buffer);
  if (pFile) taosCloseFile(&pFile);
  if (code != 0) {
    dError("failed to write mounts file:%s at line:%d since %s", realfile, lino, tstrerror(code));
  }
#endif
  TAOS_RETURN(code);
}
#ifdef USE_MOUNT
int32_t vmGetMountDisks(SVnodeMgmt *pMgmt, const char *mountPath, SArray **ppDisks) {
  int32_t   code = 0, lino = 0;
  SArray   *pDisks = NULL;
  TdFilePtr pFile = NULL;
  char     *content = NULL;
  SJson    *pJson = NULL;
  int64_t   size = 0;
  int64_t   clusterId = 0, dropped = 0, encryptScope = 0;
  char      file[TSDB_MOUNT_FPATH_LEN] = {0};

  (void)snprintf(file, sizeof(file), "%s%s%s%sconfig%s%s", mountPath, TD_DIRSEP, dmNodeName(DNODE), TD_DIRSEP,
                 TD_DIRSEP, "local.json");
  TAOS_CHECK_EXIT(taosStatFile(file, &size, NULL, NULL));
  TSDB_CHECK_NULL((pFile = taosOpenFile(file, TD_FILE_READ)), code, lino, _exit, terrno);
  TSDB_CHECK_NULL((content = taosMemoryMalloc(size + 1)), code, lino, _exit, terrno);
  if (taosReadFile(pFile, content, size) != size) {
    TAOS_CHECK_EXIT(terrno);
  }
  content[size] = '\0';
  pJson = tjsonParse(content);
  if (pJson == NULL) {
    TAOS_CHECK_EXIT(TSDB_CODE_INVALID_JSON_FORMAT);
  }
  SJson *pConfigs = tjsonGetObjectItem(pJson, "configs");
  if (pConfigs == NULL) {
    TAOS_CHECK_EXIT(TSDB_CODE_INVALID_JSON_FORMAT);
  }
  int32_t nDataDir = 0;
  SJson  *pDataDir = tjsonGetObjectItem(pConfigs, "dataDir");
  if (pDataDir) {
    nDataDir = tjsonGetArraySize(pDataDir);
  }
  if (!(pDisks = taosArrayInit_s(sizeof(SDiskCfg), nDataDir > 0 ? nDataDir : 1))) {
    TAOS_CHECK_EXIT(TSDB_CODE_OUT_OF_MEMORY);
  }
  for (int32_t i = 0; i < nDataDir; ++i) {
    char   dir[TSDB_MOUNT_PATH_LEN] = {0};
    SJson *pItem = tjsonGetArrayItem(pDataDir, i);
    if (pItem == NULL) {
      TAOS_CHECK_EXIT(TSDB_CODE_INVALID_JSON_FORMAT);
    }
    code = tjsonGetStringValue1(pItem, "dir", dir, sizeof(dir));
    if (code < 0) {
      TAOS_CHECK_EXIT(TSDB_CODE_INVALID_JSON_FORMAT);
    }
    int32_t j = strlen(dir) - 1;
    while (j > 0 && (dir[j] == '/' || dir[j] == '\\')) {
      dir[j--] = '\0';  // remove trailing slashes
    }
    SJson *pLevel = tjsonGetObjectItem(pItem, "level");
    if (!pLevel) {
      TAOS_CHECK_EXIT(TSDB_CODE_INVALID_JSON_FORMAT);
    }
    int32_t level = (int32_t)cJSON_GetNumberValue(pLevel);
    if (level < 0 || level >= TFS_MAX_TIERS) {
      TAOS_CHECK_EXIT(TSDB_CODE_INVALID_JSON_FORMAT);
    }
    SJson *pPrimary = tjsonGetObjectItem(pItem, "primary");
    if (!pPrimary) {
      TAOS_CHECK_EXIT(TSDB_CODE_INVALID_JSON_FORMAT);
    }
    int32_t primary = (int32_t)cJSON_GetNumberValue(pPrimary);
    if ((primary < 0 || primary > 1) || (primary == 1 && level != 0)) {
      dError("mount:%s, invalid primary disk, primary:%d, level:%d", mountPath, primary, level);
      TAOS_CHECK_EXIT(TSDB_CODE_INVALID_JSON_FORMAT);
    }
    int8_t    disable = (int8_t)cJSON_GetNumberValue(pLevel);
    SDiskCfg *pDisk = taosArrayGet(pDisks, i);
    pDisk->level = level;
    pDisk->primary = primary;
    pDisk->disable = disable;
    if (primary == 1 && level == 0) {
      (void)snprintf(pDisk->dir, sizeof(pDisk->dir), "%s", mountPath);
    } else {
      (void)snprintf(pDisk->dir, sizeof(pDisk->dir), "%s", dir);
    }
  }
  if (nDataDir <= 0) {
    SDiskCfg *pDisk = taosArrayGet(pDisks, 0);
    pDisk->level = 0;
    pDisk->primary = 1;
    pDisk->disable = 0;
    (void)snprintf(pDisk->dir, sizeof(pDisk->dir), "%s", mountPath);
  }
_exit:
  if (content != NULL) taosMemoryFreeClear(content);
  if (pJson != NULL) cJSON_Delete(pJson);
  if (pFile != NULL) taosCloseFile(&pFile);
  if (code != 0) {
    dError("failed to get mount disks at line %d since %s, path:%s", lino, tstrerror(code), mountPath);
    taosArrayDestroy(pDisks);
    pDisks = NULL;
  }
  *ppDisks = pDisks;
  TAOS_RETURN(code);
}

#endif
