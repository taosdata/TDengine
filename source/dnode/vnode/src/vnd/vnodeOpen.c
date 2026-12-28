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

#include "sync.h"
#include "tss.h"
#include "tq.h"
#include "tsdb.h"
#include "streamReader.h"
#include "tencrypt.h"
#include "cJSON.h"
#include "vnd.h"

void vnodeGetPrimaryDir(const char *relPath, int32_t diskPrimary, STfs *pTfs, char *buf, size_t bufLen) {
  if (pTfs) {
    SDiskID     diskId = {0};
    diskId.id = diskPrimary;
    // diskPrimary may be stale after a disk-layout change. tfsGetDiskPath
    // returns NULL for a disk that is not mounted locally, so fall back to
    // the current primary disk instead of passing NULL to %s.
    const char *diskPath = tfsGetDiskPath(pTfs, diskId);
    if (diskPath == NULL) {
      // WARNING: this function locates vnode metadata (meta/tsdb current.json/
      // vnode.json ...). Silently switching disks here can open an empty
      // directory (data appears lost) or fork metadata onto the wrong disk.
      // The vnodeOpen path is protected by vnodeCheckDisk; for other callers
      // this fallback is a last-resort recovery and MUST be loud so operators
      // can detect a disk-layout mismatch.
      vError("vnode primary disk id:%d is not mounted, falling back to current primary disk; "
             "verify the vnode directory on the affected disks",
             diskPrimary);
      diskPath = tfsGetPrimaryPath(pTfs);
    }
    snprintf(buf, bufLen - 1, "%s%s%s", diskPath, TD_DIRSEP, relPath);
  } else {
    snprintf(buf, bufLen - 1, "%s", relPath);
  }
  buf[bufLen - 1] = '\0';
}

void vnodeGetPrimaryPath(SVnode *pVnode, bool mount, char *buf, size_t bufLen) {
  if (pVnode->mounted) {
    if (mount) {  // mount path
      SDiskID diskId = {0};
      diskId.id = pVnode->diskPrimary;
      snprintf(buf, bufLen - 1, "%s%svnode%svnode%d", tfsGetDiskPath(pVnode->pMountTfs, diskId), TD_DIRSEP, TD_DIRSEP,
               pVnode->config.mountVgId);
    } else {  // host path
      vnodeGetPrimaryDir(pVnode->path, 0, pVnode->pTfs, buf, bufLen);
    }
    buf[bufLen - 1] = '\0';

  } else {
    vnodeGetPrimaryDir(pVnode->path, pVnode->diskPrimary, pVnode->pTfs, buf, bufLen);
  }
}

static int32_t vnodeMkDir(STfs *pTfs, const char *path) {
  if (pTfs) {
    return tfsMkdirRecur(pTfs, path);
  } else {
    return taosMkDir(path);
  }
}

int32_t vnodeCreate(const char *path, SVnodeCfg *pCfg, int32_t diskPrimary, STfs *pTfs) {
  int32_t    code = 0;
  SVnodeInfo info = {0};
  char       dir[TSDB_PATH_LEN] = {0};

  // check config
  if ((code = vnodeCheckCfg(pCfg)) < 0) {
    vError("vgId:%d, failed to create vnode since:%s", pCfg->vgId, tstrerror(code));
    return code;
  }

  // create vnode env
  if (vnodeMkDir(pTfs, path)) {
    vError("vgId:%d, failed to prepare vnode dir since %s, path: %s", pCfg->vgId, strerror(ERRNO), path);
    return TAOS_SYSTEM_ERROR(ERRNO);
  }
  vnodeGetPrimaryDir(path, diskPrimary, pTfs, dir, TSDB_PATH_LEN);

  if (pCfg) {
    info.config = *pCfg;
  } else {
    info.config = vnodeCfgDefault;
  }
  info.state.committed = -1;
  info.state.applied = -1;
  info.state.commitID = 0;

  SVnodeInfo oldInfo = {0};
  oldInfo.config = vnodeCfgDefault;
  if (vnodeLoadInfo(dir, &oldInfo) == 0) {
    code = (oldInfo.config.dbId == info.config.dbId) ? 0 : TSDB_CODE_VND_ALREADY_EXIST_BUT_NOT_MATCH;
    if (code == 0) {
      vWarn("vgId:%d, vnode config info already exists at %s.", oldInfo.config.vgId, dir);
    } else {
      vError("vgId:%d, vnode config info already exists at %s. oldDbId:%" PRId64 "(%s) at cluster:%" PRId64
             ", newDbId:%" PRId64 "(%s) at cluster:%" PRId64 ", code:%s",
             oldInfo.config.vgId, dir, oldInfo.config.dbId, oldInfo.config.dbname,
             oldInfo.config.syncCfg.nodeInfo[oldInfo.config.syncCfg.myIndex].clusterId, info.config.dbId,
             info.config.dbname, info.config.syncCfg.nodeInfo[info.config.syncCfg.myIndex].clusterId, tstrerror(code));
    }
    return code;
  }

  vInfo("vgId:%d, save config while create", info.config.vgId);
  if ((code = vnodeSaveInfo(dir, &info)) < 0 || (code = vnodeCommitInfo(dir)) < 0) {
    vError("vgId:%d, failed to save vnode config since %s", pCfg ? pCfg->vgId : 0, tstrerror(code));
    return code;
  }

  vInfo("vgId:%d, vnode is created", info.config.vgId);
  return 0;
}

bool vnodeShouldRemoveWal(SVnode *pVnode) { return pVnode->config.walCfg.clearFiles == 1; }

int32_t vnodeAlterReplica(const char *path, SAlterVnodeReplicaReq *pReq, int32_t diskPrimary, STfs *pTfs) {
  SVnodeInfo info = {0};
  char       dir[TSDB_PATH_LEN] = {0};
  int32_t    ret = 0;

  // [TD-SEC-2026-034] the loops below use replica/learnerReplica as bounds on the fixed-size
  // syncCfg.nodeInfo[TSDB_MAX_REPLICA + TSDB_MAX_LEARNER_REPLICA]. Callers in mgmt_vnode already reject
  // out-of-range counters, this is the last line of defense against overflowing nodeInfo.
  if (pReq == NULL || pReq->replica < 1 || pReq->replica > TSDB_MAX_REPLICA || pReq->learnerReplica < 0 ||
      pReq->learnerReplica > TSDB_MAX_LEARNER_REPLICA) {
    vError("vgId:%d, failed to alter replica since invalid replica:%d learnerReplica:%d", pReq ? pReq->vgId : -1,
           pReq ? pReq->replica : -1, pReq ? pReq->learnerReplica : -1);
    terrno = TSDB_CODE_INVALID_MSG;
    return TSDB_CODE_INVALID_MSG;
  }

  vnodeGetPrimaryDir(path, diskPrimary, pTfs, dir, TSDB_PATH_LEN);

  ret = vnodeLoadInfo(dir, &info);
  if (ret < 0) {
    vError("vgId:%d, failed to read vnode config from %s since %s", pReq->vgId, path, tstrerror(terrno));
    return ret;
  }

  SSyncCfg *pCfg = &info.config.syncCfg;

  pCfg->replicaNum = 0;
  pCfg->totalReplicaNum = 0;
  memset(&pCfg->nodeInfo, 0, sizeof(pCfg->nodeInfo));

  for (int i = 0; i < pReq->replica; ++i) {
    SNodeInfo *pNode = &pCfg->nodeInfo[i];
    pNode->nodeId = pReq->replicas[i].id;
    pNode->nodePort = pReq->replicas[i].port;
    tstrncpy(pNode->nodeFqdn, pReq->replicas[i].fqdn, sizeof(pNode->nodeFqdn));
    pNode->nodeRole = TAOS_SYNC_ROLE_VOTER;
    bool ret = tmsgUpdateDnodeInfo(&pNode->nodeId, &pNode->clusterId, pNode->nodeFqdn, &pNode->nodePort);
    vInfo("vgId:%d, replica:%d ep:%s:%u dnode:%d", pReq->vgId, i, pNode->nodeFqdn, pNode->nodePort, pNode->nodeId);
    pCfg->replicaNum++;
  }
  if (pReq->selfIndex != -1) {
    pCfg->myIndex = pReq->selfIndex;
  }
  for (int i = pCfg->replicaNum; i < pReq->replica + pReq->learnerReplica; ++i) {
    SNodeInfo *pNode = &pCfg->nodeInfo[i];
    pNode->nodeId = pReq->learnerReplicas[pCfg->totalReplicaNum].id;
    pNode->nodePort = pReq->learnerReplicas[pCfg->totalReplicaNum].port;
    pNode->nodeRole = TAOS_SYNC_ROLE_LEARNER;
    tstrncpy(pNode->nodeFqdn, pReq->learnerReplicas[pCfg->totalReplicaNum].fqdn, sizeof(pNode->nodeFqdn));
    bool ret = tmsgUpdateDnodeInfo(&pNode->nodeId, &pNode->clusterId, pNode->nodeFqdn, &pNode->nodePort);
    vInfo("vgId:%d, replica:%d ep:%s:%u dnode:%d", pReq->vgId, i, pNode->nodeFqdn, pNode->nodePort, pNode->nodeId);
    pCfg->totalReplicaNum++;
  }
  pCfg->totalReplicaNum += pReq->replica;
  if (pReq->learnerSelfIndex != -1) {
    pCfg->myIndex = pReq->replica + pReq->learnerSelfIndex;
  }
  pCfg->changeVersion = pReq->changeVersion;

  if (info.config.walCfg.clearFiles) {
    info.config.walCfg.clearFiles = 0;

    vInfo("vgId:%d, reset wal clearFiles", pReq->vgId);
  }

  vInfo("vgId:%d, save config while alter, replicas:%d totalReplicas:%d selfIndex:%d changeVersion:%d", pReq->vgId,
        pCfg->replicaNum, pCfg->totalReplicaNum, pCfg->myIndex, pCfg->changeVersion);

  info.config.syncCfg = *pCfg;
  ret = vnodeSaveInfo(dir, &info);
  if (ret < 0) {
    vError("vgId:%d, failed to save vnode config since %s", pReq->vgId, tstrerror(terrno));
    return ret;
  }

  ret = vnodeCommitInfo(dir);
  if (ret < 0) {
    vError("vgId:%d, failed to commit vnode config since %s", pReq->vgId, tstrerror(terrno));
    return ret;
  }

  vInfo("vgId:%d, vnode config is saved", info.config.vgId);
  return 0;
}

static int32_t vnodeVgroupIdLen(int32_t vgId) {
  char tmp[TSDB_PATH_LEN];
  (void)snprintf(tmp, TSDB_PATH_LEN, "%d", vgId);
  return strlen(tmp);
}

static bool vnodeFileMatchesVgroup(const char *name, int32_t vgId) {
  char prefix[64];
  int32_t length = snprintf(prefix, sizeof(prefix), "v%d", vgId);
  if (length < 0 || length >= sizeof(prefix) || strncmp(name, prefix, length) != 0) return false;
  // A following digit belongs to the vgId, not to the filename suffix.
  return name[length] < '0' || name[length] > '9';
}

static int32_t vnodeRenameSingleDiskFiles(const char *srcPath, int32_t srcVgId, int32_t dstVgId,
                                          int32_t diskPrimary, STfs *pTfs) {
  char dir[TSDB_PATH_LEN], tsdbDir[TSDB_PATH_LEN];
  vnodeGetPrimaryDir(srcPath, diskPrimary, pTfs, dir, sizeof(dir));
  int32_t length = snprintf(tsdbDir, sizeof(tsdbDir), "%s%stsdb", dir, TD_DIRSEP);
  if (length < 0 || length >= sizeof(tsdbDir)) return TSDB_CODE_INVALID_PARA;
  terrno = 0;
  TdDirPtr handle = taosOpenDir(tsdbDir);
  if (handle == NULL) return terrno != 0 ? terrno : TSDB_CODE_INVALID_CFG;
  int32_t code = 0;
  TdDirEntryPtr entry;
  while (true) {
    terrno = 0;
    entry = taosReadDir(handle);
    if (entry == NULL) {
      if (terrno != 0) code = terrno;
      break;
    }
    const char *name = taosGetDirEntryName(entry);
    if (!vnodeFileMatchesVgroup(name, srcVgId)) continue;
    char oldName[TSDB_FILENAME_LEN], newName[TSDB_FILENAME_LEN];
    int oldLen = snprintf(oldName, sizeof(oldName), "%s%stsdb%s%s", srcPath, TD_DIRSEP, TD_DIRSEP, name);
    int newLen = snprintf(newName, sizeof(newName), "%s%stsdb%sv%d%s", srcPath, TD_DIRSEP, TD_DIRSEP,
                          dstVgId, name + 1 + vnodeVgroupIdLen(srcVgId));
    if (oldLen < 0 || oldLen >= sizeof(oldName) || newLen < 0 || newLen >= sizeof(newName)) {
      code = TSDB_CODE_OUT_OF_BUFFER;
      break;
    }
    code = tfsRename(pTfs, diskPrimary, oldName, newName);
    if (code != 0) break;
  }
  int32_t closeCode = taosCloseDir(&handle);
  if (code == 0) code = closeCode;
  return code;
}

int32_t vnodeRenameVgroupId(const char *srcPath, const char *dstPath, int32_t srcVgId, int32_t dstVgId,
                            int32_t diskPrimary, STfs *pTfs) {
  int32_t ret = 0;

  if (pTfs != NULL && tfsGetLevel(pTfs) == 1 && tfsGetDisksAtLevel(pTfs, 0) == 1) {
    ret = vnodeRenameSingleDiskFiles(srcPath, srcVgId, dstVgId, diskPrimary, pTfs);
    if (ret != 0) return ret;
    return tfsRename(pTfs, diskPrimary, srcPath, dstPath);
  }

  char oldRname[TSDB_FILENAME_LEN] = {0};
  char newRname[TSDB_FILENAME_LEN] = {0};
  char tsdbPath[TSDB_PATH_LEN] = {0};
  char tsdbFilePrefix[TSDB_PATH_LEN] = {0};
  snprintf(tsdbPath, TSDB_PATH_LEN, "%s%stsdb", srcPath, TD_DIRSEP);
  snprintf(tsdbFilePrefix, TSDB_PATH_LEN, "tsdb%sv", TD_DIRSEP);
  int32_t prefixLen = strlen(tsdbFilePrefix);

  STfsDir *tsdbDir = NULL;
  int32_t  tret = tfsOpendir(pTfs, tsdbPath, &tsdbDir);
  if (tret != 0) {
    vError("vgId:%d, failed to open tsdb directory %s since %s", srcVgId, tsdbPath, tstrerror(tret));
    return tret;
  }
  if (tsdbDir == NULL) {
    vError("vgId:%d, failed to open tsdb directory %s", srcVgId, tsdbPath);
    return TSDB_CODE_INVALID_CFG;
  }

  while (1) {
    const STfsFile *tsdbFile = tfsReaddir(tsdbDir);
    if (tsdbFile == NULL) break;
    if (tsdbFile->rname[0] == '\0') continue;
    tstrncpy(oldRname, tsdbFile->rname, TSDB_FILENAME_LEN);

    char *tsdbFilePrefixPos = strstr(oldRname, tsdbFilePrefix);
    if (tsdbFilePrefixPos == NULL) continue;

    if (vnodeFileMatchesVgroup(tsdbFilePrefixPos + prefixLen - 1, srcVgId)) {
      char *tsdbFileSurfixPos = tsdbFilePrefixPos + prefixLen + vnodeVgroupIdLen(srcVgId);

      tsdbFilePrefixPos[prefixLen] = 0;
      snprintf(newRname, TSDB_FILENAME_LEN, "%s%d%s", oldRname, dstVgId, tsdbFileSurfixPos);
      vInfo("vgId:%d, rename file from %s to %s", dstVgId, tsdbFile->rname, newRname);

      ret = tfsRename(pTfs, diskPrimary, tsdbFile->rname, newRname);
      if (ret != 0) {
        vError("vgId:%d, failed to rename file from %s to %s since %s", dstVgId, tsdbFile->rname, newRname, terrstr());
        tfsClosedir(tsdbDir);
        return ret;
      }
    }
  }

  tfsClosedir(tsdbDir);

  vInfo("vgId:%d, rename dir from %s to %s", dstVgId, srcPath, dstPath);
  ret = tfsRename(pTfs, diskPrimary, srcPath, dstPath);
  if (ret != 0) {
    vError("vgId:%d, failed to rename dir from %s to %s since %s", dstVgId, srcPath, dstPath, terrstr());
  }
  return ret;
}

int32_t vnodeOfflineSplitCheckWalFiles(const char *walDir) {
  if (walDir == NULL) return TSDB_CODE_INVALID_PARA;
  char pendingPath[TSDB_PATH_LEN];
  int32_t length = snprintf(pendingPath, sizeof(pendingPath), "%s%stxn.pending", walDir, TD_DIRSEP);
  if (length < 0 || length >= sizeof(pendingPath)) return TSDB_CODE_INVALID_PARA;
  int64_t size = -1;
  if (taosStatFile(pendingPath, &size, NULL, NULL) != 0 || size != 0) return TSDB_CODE_INVALID_CFG;
  TdDirPtr dir = taosOpenDir(walDir);
  if (dir == NULL) return TSDB_CODE_INVALID_CFG;
  bool found = false;
  TdDirEntryPtr entry;
  terrno = 0;
  while ((entry = taosReadDir(dir)) != NULL) {
    const char *name = taosGetDirEntryName(entry);
    // WAL metadata uses the meta-ver<version> naming rule; meta-ver.tmp is excluded because '.' is not a digit.
    if (strncmp(name, "meta-ver", 8) != 0 || name[8] == '\0') continue;
    const char *digit = name + 8;
    while (*digit >= '0' && *digit <= '9') ++digit;
    if (*digit == '\0') found = true;
  }
  int32_t code = terrno;
  int32_t closeCode = taosCloseDir(&dir);
  if (code != 0) return code;
  if (closeCode != 0) return closeCode;
  return found ? 0 : TSDB_CODE_INVALID_CFG;
}

static int32_t vnodeOfflineSplitCheckRenamedFiles(const char *dstDir, int32_t srcVgId) {
  char path[TSDB_PATH_LEN];
  int32_t length = snprintf(path, sizeof(path), "%s%stsdb", dstDir, TD_DIRSEP);
  if (length < 0 || length >= sizeof(path)) return TSDB_CODE_INVALID_PARA;
  TdDirPtr dir = taosOpenDir(path);
  if (dir == NULL) return terrno != 0 ? terrno : TSDB_CODE_INVALID_CFG;
  int32_t code = 0;
  TdDirEntryPtr entry;
  terrno = 0;
  while ((entry = taosReadDir(dir)) != NULL) {
    if (vnodeFileMatchesVgroup(taosGetDirEntryName(entry), srcVgId)) {
      code = TSDB_CODE_INVALID_CFG;
      break;
    }
  }
  if (code == 0 && terrno != 0) code = terrno;
  int32_t closeCode = taosCloseDir(&dir);
  if (code == 0) code = closeCode;
  if (code != 0) vError("vgId:%d, offline split could not verify renamed tsdb files: %s", srcVgId, tstrerror(code));
  return code;
}

int32_t vnodeOfflineSplitMaterialize(const char *srcPath, const char *dstPath, const SAlterVnodeHashRangeReq *req,
                                     uint32_t expectedBegin, uint32_t expectedEnd, int32_t diskPrimary, STfs *tfs) {
  if (srcPath == NULL || dstPath == NULL || req == NULL || tfs == NULL || diskPrimary != 0 ||
      req->srcVgId <= 1 || req->dstVgId <= 1 || req->srcVgId == req->dstVgId ||
      req->hashBegin > req->hashEnd || expectedBegin > expectedEnd ||
      !tfsIsSingleDiskLayout(tfs)) {
    vError("offline split: invalid arguments or unsupported disk layout");
    return TSDB_CODE_INVALID_PARA;
  }
  if (tsCfgKey[0] != '\0' || tsDataKey[0] != '\0') {
    vError("vgId:%d, offline split does not support encrypted configuration or data", req->srcVgId);
    return TSDB_CODE_OPS_NOT_SUPPORT;
  }
#ifdef TD_ENTERPRISE
  if (tsSsEnabled) {
    vError("vgId:%d, offline split does not support shared storage", req->srcVgId);
    return TSDB_CODE_INVALID_CFG;
  }
#endif
  char expectedSrc[64], expectedDst[64], srcDir[TSDB_PATH_LEN], dstDir[TSDB_PATH_LEN], walDir[TSDB_PATH_LEN];
  snprintf(expectedSrc, sizeof(expectedSrc), "vnode%svnode%d", TD_DIRSEP, req->srcVgId);
  snprintf(expectedDst, sizeof(expectedDst), "vnode%svnode%d", TD_DIRSEP, req->dstVgId);
  if (strcmp(srcPath, expectedSrc) != 0 || strcmp(dstPath, expectedDst) != 0) return TSDB_CODE_INVALID_PARA;
  vnodeGetPrimaryDir(srcPath, diskPrimary, tfs, srcDir, sizeof(srcDir));
  vnodeGetPrimaryDir(dstPath, diskPrimary, tfs, dstDir, sizeof(dstDir));
  char tsdbDir[TSDB_PATH_LEN];
  int32_t tsdbLen = snprintf(tsdbDir, sizeof(tsdbDir), "%s%stsdb", srcDir, TD_DIRSEP);
  if (tsdbLen < 0 || tsdbLen >= sizeof(tsdbDir)) return TSDB_CODE_INVALID_PARA;
  TdDirPtr tsdbHandle = taosOpenDir(tsdbDir);
  if (tsdbHandle == NULL) {
    vError("vgId:%d, offline split cannot open tsdb directory %s: %s", req->srcVgId, tsdbDir, terrstr());
    return terrno != 0 ? terrno : TSDB_CODE_INVALID_CFG;
  }
  int32_t closeCode = taosCloseDir(&tsdbHandle);
  if (closeCode != 0) return closeCode;
  if (taosCheckExistFile(dstDir)) {
    vError("vgId:%d, offline split destination already exists: %s", req->dstVgId, dstDir);
    return TSDB_CODE_INVALID_CFG;
  }
  int32_t len = snprintf(walDir, sizeof(walDir), "%s%swal", srcDir, TD_DIRSEP);
  if (len < 0 || len >= sizeof(walDir)) return TSDB_CODE_INVALID_PARA;
  int32_t code = vnodeOfflineSplitCheckWalFiles(walDir);
  if (code != 0) {
    vError("vgId:%d, offline split rejected WAL files in %s: %s", req->srcVgId, walDir, tstrerror(code));
    return code;
  }
  SVnodeInfo info = {0};
  info.config = vnodeCfgDefault;
  code = vnodeLoadInfo(srcDir, &info);
  if (code != 0) return code;
  if (info.config.vgId != req->srcVgId || info.config.walCfg.vgId != req->srcVgId || info.config.hashChange ||
      info.config.syncCfg.replicaNum != 1 || info.config.syncCfg.totalReplicaNum != 1 ||
      info.config.syncCfg.myIndex != 0 || info.config.mountVgId != 0 || info.config.isTsma || info.config.isRsma ||
      info.config.hashBegin != expectedBegin || info.config.hashEnd != expectedEnd ||
      req->hashBegin < info.config.hashBegin ||
      req->hashEnd > info.config.hashEnd || info.config.walCfg.encryptAlgr ||
      info.config.walCfg.encryptData.encryptAlgrName[0] ||
      info.config.tsdbCfg.encryptAlgr || info.config.tsdbCfg.encryptData.encryptAlgrName[0] ||
      info.config.tdbEncryptAlgr || info.config.tdbEncryptData.encryptAlgrName[0]) {
    vError("vgId:%d, offline split rejected vnode identity, range, replica or encryption configuration", req->srcVgId);
    return TSDB_CODE_INVALID_CFG;
  }
  // walInspect resolves diskId -1 via path and diskId 0 via diskPaths, not
  // walCfg.relDir. Both point to this working copy's WAL directory. The vnode
  // config and WAL vgId were checked above; encrypted data is rejected above.
  const char *disks[] = {walDir};
  // This full WAL scan is for offline split materialization, not normal vnode startup.
  // No replay callback is needed: unknown tail records are unsafe by default,
  // and the version check below rejects any tail, including otherwise safe noops.
  SWalInspectOption option = {.path = walDir, .diskPaths = disks, .numOfDisks = 1, .cfg = info.config.walCfg,
                              .snapshotIndex = info.state.committed, .snapshotTerm = info.state.commitTerm,
                              .inspectAllRecords = true};
  SWalInspectResult result = {0};
  code = walInspect(&option, &result);
  if (code != 0) return code;
  if (result.versions.snapshotVer != info.state.committed || result.versions.commitVer != info.state.committed ||
      result.versions.lastVer != info.state.committed) {
    vError("vgId:%d, offline split rejected WAL versions snapshot:%" PRId64 " commit:%" PRId64 " last:%" PRId64
           " vnode:%" PRId64, req->srcVgId, result.versions.snapshotVer, result.versions.commitVer,
           result.versions.lastVer, info.state.committed);
    return TSDB_CODE_VND_OFFLINE_SPLIT_WAL_VERSION_MISMATCH;
  }
  char raftPath[TSDB_PATH_LEN];
  len = snprintf(raftPath, sizeof(raftPath), "%s%ssync%sraft_store.json", srcDir, TD_DIRSEP, TD_DIRSEP);
  if (len < 0 || len >= sizeof(raftPath)) return TSDB_CODE_INVALID_PARA;
  char *raftData = NULL;
  int32_t raftLen = 0;
  code = taosReadCfgFile(raftPath, &raftData, &raftLen);
  if (code != 0) return code;
  SJson *raft = tjsonParse(raftData);
  taosMemoryFree(raftData);
  if (raft == NULL) return TSDB_CODE_INVALID_JSON_FORMAT;
  if (!cJSON_IsString(tjsonGetObjectItem(raft, "vote_for_addr")) ||
      !cJSON_IsNumber(tjsonGetObjectItem(raft, "vote_for_vgid")) ||
      !cJSON_IsString(tjsonGetObjectItem(raft, "current_term"))) {
    tjsonDelete(raft);
    return TSDB_CODE_INVALID_CFG;
  }
  const char *voteAddr = cJSON_GetStringValue(tjsonGetObjectItem(raft, "vote_for_addr"));
  int64_t term = -1;
  code = taosStr2int64(cJSON_GetStringValue(tjsonGetObjectItem(raft, "current_term")), &term);
  double voteVg = cJSON_GetNumberValue(tjsonGetObjectItem(raft, "vote_for_vgid"));
  bool emptyVote = strcmp(voteAddr, "0") == 0 && voteVg == 0;
  tjsonDelete(raft);
  if (code != 0 || term < 0 || !emptyVote) return TSDB_CODE_INVALID_CFG;
  len = snprintf(raftPath, sizeof(raftPath), "%s%ssync%sraft_config.json", srcDir, TD_DIRSEP, TD_DIRSEP);
  if (len < 0 || len >= sizeof(raftPath)) return TSDB_CODE_INVALID_PARA;
  raftData = NULL;
  code = taosReadCfgFile(raftPath, &raftData, &raftLen);
  if (code != 0) return code;
  raft = tjsonParse(raftData);
  taosMemoryFree(raftData);
  if (raft == NULL) return TSDB_CODE_INVALID_JSON_FORMAT;
  const SJson *raftCfg = tjsonGetObjectItem(raft, "RaftCfg");
  const SJson *syncCfg = raftCfg ? tjsonGetObjectItem(raftCfg, "SSyncCfg") : NULL;
  const SJson *nodes = syncCfg ? tjsonGetObjectItem(syncCfg, "nodeInfo") : NULL;
  const SJson *node = nodes && tjsonGetArraySize(nodes) == 1 ? tjsonGetArrayItem(nodes, 0) : NULL;
  int32_t replica = 0, index = -1, version = -1, nodeId = -1, port = -1;
  int64_t clusterId = -1;
  char fqdn[TSDB_FQDN_LEN] = {0}, role[16] = {0};
  if (node == NULL || !cJSON_IsNumber(tjsonGetObjectItem(syncCfg, "replicaNum")) ||
      !cJSON_IsNumber(tjsonGetObjectItem(syncCfg, "myIndex")) ||
      !cJSON_IsNumber(tjsonGetObjectItem(syncCfg, "changeVersion")) ||
      !cJSON_IsNumber(tjsonGetObjectItem(node, "nodePort")) ||
      !cJSON_IsString(tjsonGetObjectItem(node, "nodeId")) ||
      !cJSON_IsString(tjsonGetObjectItem(node, "clusterId")) ||
      !cJSON_IsString(tjsonGetObjectItem(node, "nodeFqdn")) ||
      !cJSON_IsString(tjsonGetObjectItem(node, "isReplica"))) {
    code = TSDB_CODE_INVALID_CFG;
  }
  int32_t parseCode = code;
  if (parseCode == 0) { tjsonGetInt32ValueFromDouble(syncCfg, "replicaNum", replica, parseCode); }
  if (parseCode == 0) { tjsonGetInt32ValueFromDouble(syncCfg, "myIndex", index, parseCode); }
  if (parseCode == 0) { tjsonGetInt32ValueFromDouble(syncCfg, "changeVersion", version, parseCode); }
  if (parseCode == 0) { tjsonGetInt32ValueFromDouble(node, "nodePort", port, parseCode); }
  int64_t parsedNodeId = -1;
  if (parseCode == 0) parseCode = taosStr2int64(cJSON_GetStringValue(tjsonGetObjectItem(node, "nodeId")), &parsedNodeId);
  if (parseCode == 0) parseCode = taosStr2int64(cJSON_GetStringValue(tjsonGetObjectItem(node, "clusterId")), &clusterId);
  if (parseCode == 0 && (parsedNodeId < 1 || parsedNodeId > INT32_MAX)) parseCode = TSDB_CODE_INVALID_CFG;
  if (parseCode == 0) nodeId = (int32_t)parsedNodeId;
  if (parseCode == 0) parseCode = tjsonGetStringValue1(node, "nodeFqdn", fqdn, sizeof(fqdn));
  if (parseCode == 0) parseCode = tjsonGetStringValue1(node, "isReplica", role, sizeof(role));
  tjsonDelete(raft);
  SNodeInfo *local = &info.config.syncCfg.nodeInfo[0];
  if (parseCode != 0 || replica != 1 || index != 0 || version != info.config.syncCfg.changeVersion ||
      nodeId != local->nodeId || clusterId != local->clusterId || port != local->nodePort ||
      strcmp(fqdn, local->nodeFqdn) != 0 || strcmp(role, "true") != 0) return TSDB_CODE_INVALID_CFG;
  SMsgCb msgCb = {0};
  SVnode *vnode = vnodeOpen(srcPath, diskPrimary, tfs, NULL, msgCb, false);
  if (vnode == NULL) return terrno;
  if (taosHashGetSize(vnode->pTxnHash) != 0 || taosHashGetSize(vnode->pTxnMetaCache) != 0 ||
      vnode->pTxnWalMgr == NULL || taosHashGetSize(vnode->pTxnWalMgr->pTxnHash) != 0 ||
      atomic_load_8(&vnode->vacuumRunning)) {
    code = TSDB_CODE_INVALID_CFG;
    vError("vgId:%d, offline split rejected nonempty transaction state", req->srcVgId);
  }
  vnodeClose(vnode);
  if (code != 0) return code;
  // vnodeOpen can persist endpoint changes to this disposable copy.
  info = (SVnodeInfo){0};
  info.config = vnodeCfgDefault;
  code = vnodeLoadInfo(srcDir, &info);
  if (code != 0) return code;
  info.config.vgId = req->dstVgId;
  info.config.walCfg.vgId = req->dstVgId;
  code = vnodeSaveInfo(srcDir, &info);
  if (code != 0) return code;
  code = vnodeCommitInfo(srcDir);
  if (code != 0) return code;
  code = vnodeRenameVgroupId(srcPath, dstPath, req->srcVgId, req->dstVgId, diskPrimary, tfs);
  if (code != 0) return code;
  code = vnodeOfflineSplitCheckRenamedFiles(dstDir, req->srcVgId);
  if (code != 0) return code;
  vnode = vnodeOpen(dstPath, diskPrimary, tfs, NULL, msgCb, false);
  if (vnode == NULL) return terrno;
  vnode->config.hashBegin = req->hashBegin;
  vnode->config.hashEnd = req->hashEnd;
  vnode->config.hashChange = false;
  code = metaTrimTables(vnode->pMeta, vnode->state.committed);
  // vnodeSyncCommit persists vnode->config together with the trimmed metadata.
  if (code == 0) code = vnodeSyncCommit(vnode);
  vnodeClose(vnode);
  if (code != 0) {
    vError("vgId:%d, offline split materialization failed: %s; discard the working copy", req->dstVgId,
           tstrerror(code));
  } else {
    vInfo("vgId:%d, offline split materialized hash range [%" PRIu32 ", %" PRIu32 "]", req->dstVgId,
          req->hashBegin, req->hashEnd);
  }
  return code;
}

int32_t vnodeAlterHashRange(const char *srcPath, const char *dstPath, SAlterVnodeHashRangeReq *pReq,
                            int32_t diskPrimary, STfs *pTfs) {
  SVnodeInfo info = {0};
  char       dir[TSDB_PATH_LEN] = {0};
  int32_t    ret = 0;

  vnodeGetPrimaryDir(srcPath, diskPrimary, pTfs, dir, TSDB_PATH_LEN);

  ret = vnodeLoadInfo(dir, &info);
  if (ret < 0) {
    vError("vgId:%d, failed to read vnode config from %s since %s", pReq->srcVgId, srcPath, tstrerror(terrno));
    return ret;
  }

  vInfo("vgId:%d, alter hashrange from [%u, %u] to [%u, %u]", pReq->srcVgId, info.config.hashBegin, info.config.hashEnd,
        pReq->hashBegin, pReq->hashEnd);
  info.config.vgId = pReq->dstVgId;
  info.config.hashBegin = pReq->hashBegin;
  info.config.hashEnd = pReq->hashEnd;
  info.config.hashChange = true;
  info.config.walCfg.vgId = pReq->dstVgId;
  info.config.syncCfg.changeVersion = pReq->changeVersion;

  SSyncCfg *pCfg = &info.config.syncCfg;
  pCfg->myIndex = 0;
  pCfg->replicaNum = 1;
  pCfg->totalReplicaNum = 1;
  memset(&pCfg->nodeInfo, 0, sizeof(pCfg->nodeInfo));

  vInfo("vgId:%d, alter vnode replicas to 1", pReq->srcVgId);
  SNodeInfo *pNode = &pCfg->nodeInfo[0];
  pNode->nodePort = tsServerPort;
  tstrncpy(pNode->nodeFqdn, tsLocalFqdn, TSDB_FQDN_LEN);
  bool ret1 = tmsgUpdateDnodeInfo(&pNode->nodeId, &pNode->clusterId, pNode->nodeFqdn, &pNode->nodePort);
  vInfo("vgId:%d, ep:%s:%u dnode:%d", pReq->srcVgId, pNode->nodeFqdn, pNode->nodePort, pNode->nodeId);

  info.config.syncCfg = *pCfg;

  ret = vnodeSaveInfo(dir, &info);
  if (ret < 0) {
    vError("vgId:%d, failed to save vnode config since %s", pReq->dstVgId, tstrerror(terrno));
    return ret;
  }

  ret = vnodeCommitInfo(dir);
  if (ret < 0) {
    vError("vgId:%d, failed to commit vnode config since %s", pReq->dstVgId, tstrerror(terrno));
    return ret;
  }

  vInfo("vgId:%d, rename %s to %s", pReq->dstVgId, srcPath, dstPath);
  ret = vnodeRenameVgroupId(srcPath, dstPath, pReq->srcVgId, pReq->dstVgId, diskPrimary, pTfs);
  if (ret < 0) {
    vError("vgId:%d, failed to rename vnode from %s to %s since %s", pReq->dstVgId, srcPath, dstPath,
           tstrerror(terrno));
    return ret;
  }

  vInfo("vgId:%d, vnode hashrange is altered", info.config.vgId);
  return 0;
}

int32_t vnodeRestoreVgroupId(const char *srcPath, const char *dstPath, int32_t srcVgId, int32_t dstVgId,
                             int32_t diskPrimary, STfs *pTfs) {
  SVnodeInfo info = {0};
  char       dir[TSDB_PATH_LEN] = {0};
  int32_t    code = 0;

  vnodeGetPrimaryDir(dstPath, diskPrimary, pTfs, dir, TSDB_PATH_LEN);
  if (vnodeLoadInfo(dir, &info) == 0) {
    if (info.config.vgId != dstVgId) {
      vError("vgId:%d, unexpected vnode config.vgId:%d", dstVgId, info.config.vgId);
      return TSDB_CODE_FAILED;
    }
    return dstVgId;
  }

  vnodeGetPrimaryDir(srcPath, diskPrimary, pTfs, dir, TSDB_PATH_LEN);
  if ((code = vnodeLoadInfo(dir, &info)) < 0) {
    vError("vgId:%d, failed to read vnode config from %s since %s", srcVgId, srcPath, tstrerror(terrno));
    return code;
  }

  if (info.config.vgId == srcVgId) {
    vInfo("vgId:%d, rollback alter hashrange", srcVgId);
    return srcVgId;
  } else if (info.config.vgId != dstVgId) {
    vError("vgId:%d, unexpected vnode config.vgId:%d", dstVgId, info.config.vgId);
    return TSDB_CODE_FAILED;
  }

  vInfo("vgId:%d, rename %s to %s", dstVgId, srcPath, dstPath);
  if (vnodeRenameVgroupId(srcPath, dstPath, srcVgId, dstVgId, diskPrimary, pTfs) < 0) {
    vError("vgId:%d, failed to rename vnode from %s to %s since %s", dstVgId, srcPath, dstPath, tstrerror(terrno));
    return TSDB_CODE_FAILED;
  }

  return dstVgId;
}

void vnodeDestroy(int32_t vgId, const char *path, STfs *pTfs, int32_t nodeId) {
  vInfo("path:%s is removed while destroy vnode", path);
  if (tfsRmdir(pTfs, path) < 0) {
    vError("failed to remove path:%s since %s", path, tstrerror(terrno));
  }

#ifdef USE_SHARED_STORAGE
  if (nodeId > 0 && vgId > 0 && tsSsEnabled) {
    // we should only do this on the leader node, but it is ok to do this on all nodes
    char prefix[TSDB_PATH_LEN];
    snprintf(prefix, TSDB_PATH_LEN, "vnode%d/", vgId);
    int32_t code = tssDeleteFileByPrefixFromDefault(prefix);
    if (code < 0) {
      vError("vgId:%d, failed to remove vnode files from shared storage since %s", vgId, tstrerror(code));
    } else {
      vInfo("vgId:%d, removed vnode files from shared storage", vgId);
    }
  }
#endif
}

static int32_t vnodeCheckDisk(int32_t diskPrimary, STfs *pTfs) {
  int32_t ndisk = 1;
  if (pTfs) {
    ndisk = tfsGetDisksAtLevel(pTfs, 0);
  }
  if (diskPrimary < 0 || diskPrimary >= ndisk) {
    vError("disk:%d is unavailable from the %d disks mounted at level 0", diskPrimary, ndisk);
    return terrno = TSDB_CODE_FS_INVLD_CFG;
  }
  return 0;
}

SVnode *vnodeOpen(const char *path, int32_t diskPrimary, STfs *pTfs, STfs *pMountTfs, SMsgCb msgCb, bool force) {
  SVnode    *pVnode = NULL;
  SVnodeInfo info = {0};
  char       dir[TSDB_PATH_LEN] = {0};
  char       tdir[TSDB_PATH_LEN * 2] = {0};
  int32_t    ret = 0;
  bool       mounted = pMountTfs != NULL;
  terrno = TSDB_CODE_SUCCESS;

  if (vnodeCheckDisk(diskPrimary, pTfs)) {
    vError("failed to open vnode from %s since %s. diskPrimary:%d", path, terrstr(), diskPrimary);
    return NULL;
  }
  vnodeGetPrimaryDir(path, diskPrimary, pTfs, dir, TSDB_PATH_LEN);

  info.config = vnodeCfgDefault;

  // load vnode info
  vInfo("vgId:%d, start to vnode load info %s", info.config.vgId, dir);
  ret = vnodeLoadInfo(dir, &info);
  if (ret < 0) {
    vError("failed to open vnode from %s since %s", path, tstrerror(terrno));
    terrno = TSDB_CODE_NEED_RETRY;
    return NULL;
  }

  if (!mounted && vnodeMkDir(pTfs, path)) {
    vError("vgId:%d, failed to prepare vnode dir since %s, path: %s", info.config.vgId, strerror(ERRNO), path);
    return NULL;
  }
  // save vnode info on dnode ep changed
  bool      updated = false;
  SSyncCfg *pCfg = &info.config.syncCfg;
  for (int32_t i = 0; i < pCfg->totalReplicaNum; ++i) {
    SNodeInfo *pNode = &pCfg->nodeInfo[i];
    if (tmsgUpdateDnodeInfo(&pNode->nodeId, &pNode->clusterId, pNode->nodeFqdn, &pNode->nodePort)) {
      updated = true;
    }
  }
  if (updated) {
    vInfo("vgId:%d, save vnode info since dnode info changed", info.config.vgId);
    if (vnodeSaveInfo(dir, &info) < 0) {
      vError("vgId:%d, failed to save vnode info since %s", info.config.vgId, tstrerror(terrno));
    }

    if (vnodeCommitInfo(dir) < 0) {
      vError("vgId:%d, failed to commit vnode info since %s", info.config.vgId, tstrerror(terrno));
    }
  }

  // create handle
  pVnode = taosMemoryCalloc(1, sizeof(*pVnode) + strlen(path) + 1);
  if (pVnode == NULL) {
    terrno = TSDB_CODE_OUT_OF_MEMORY;
    vError("vgId:%d, failed to open vnode since %s", info.config.vgId, tstrerror(terrno));
    return NULL;
  }

  pVnode->path = (char *)&pVnode[1];
  memcpy(pVnode->path, path, strlen(path) + 1);
  pVnode->config = info.config;
  pVnode->state.committed = info.state.committed;
  pVnode->state.commitTerm = info.state.commitTerm;
  pVnode->state.commitID = info.state.commitID;
  pVnode->state.applied = info.state.committed;
  pVnode->state.applyTerm = info.state.commitTerm;
  pVnode->pTfs = pTfs;
  pVnode->pMountTfs = pMountTfs;
  pVnode->mounted = mounted;
  pVnode->diskPrimary = diskPrimary;
  pVnode->msgCb = msgCb;
  (void)taosThreadMutexInit(&pVnode->lock, NULL);
  pVnode->blocked = false;
  pVnode->disableWrite = false;
  pVnode->closing = 0;
  pVnode->vacuumRunning = 0;
  (void)taosThreadMutexInit(&pVnode->backupSnapMutex, NULL);

  if (tsem_init(&pVnode->syncSem, 0, 0) != 0) {
    vError("vgId:%d, failed to init semaphore", TD_VID(pVnode));
    goto _err;
  }
  (void)taosThreadMutexInit(&pVnode->mutex, NULL);
  (void)taosThreadCondInit(&pVnode->poolNotEmpty, NULL);

  vInfo("vgId:%d, finished vnode load info %s, vnode committed:%" PRId64, info.config.vgId, dir,
        pVnode->state.committed);

  int8_t rollback = vnodeShouldRollback(pVnode);

  // open buffer pool
  vInfo("vgId:%d, start to open vnode buffer pool", TD_VID(pVnode));
  if (vnodeOpenBufPool(pVnode) < 0) {
    vError("vgId:%d, failed to open vnode buffer pool since %s", TD_VID(pVnode), tstrerror(terrno));
    goto _err;
  }

  // open meta
  (void)taosThreadRwlockInit(&pVnode->metaRWLock, NULL);
  vInfo("vgId:%d, start to open vnode meta", TD_VID(pVnode));
  if (metaOpen(pVnode, &pVnode->pMeta, rollback) < 0) {
    vError("vgId:%d, failed to open vnode meta since %s", TD_VID(pVnode), tstrerror(terrno));
    goto _err;
  }

  vInfo("vgId:%d, start to upgrade meta", TD_VID(pVnode));
  if (!mounted && metaUpgrade(pVnode, &pVnode->pMeta) < 0) {
    vError("vgId:%d, failed to upgrade meta since %s", TD_VID(pVnode), tstrerror(terrno));
  }

  if (pVnode->config.rebuildVTableStats) {
    vInfo("vgId:%d, rebuild virtual table stats since vnode config predates persisted vtable counters",
          TD_VID(pVnode));
    if (metaRebuildVTableStats(pVnode->pMeta) == 0) {
      pVnode->config.rebuildVTableStats = false;
      if (!mounted) {
        info.config.rebuildVTableStats = false;
        info.config.vndStats.numOfVTables = pVnode->config.vndStats.numOfVTables;
        info.config.vndStats.numOfVCTables = pVnode->config.vndStats.numOfVCTables;
        if (vnodeSaveInfo(dir, &info) < 0 || vnodeCommitInfo(dir) < 0) {
          vError("vgId:%d, failed to save vnode info after virtual table stats rebuild since %s", TD_VID(pVnode),
                 tstrerror(terrno));
        }
      }
    } else {
      vError("vgId:%d, failed to rebuild virtual table stats since %s", TD_VID(pVnode), tstrerror(terrno));
    }
  }

  // init txn manager and rebuild in-memory txn state from B+ tree
  vInfo("vgId:%d, start to init vnode txn manager", TD_VID(pVnode));
  if (vnodeTxnInit(pVnode) < 0) {
    vError("vgId:%d, failed to init txn manager since %s", TD_VID(pVnode), tstrerror(terrno));
    goto _err;
  }
  if (vnodeTxnRebuildFromMeta(pVnode) < 0) {
    vError("vgId:%d, failed to rebuild txn state from meta since %s", TD_VID(pVnode), tstrerror(terrno));
    goto _err;
  }

  // open tsdb
  vInfo("vgId:%d, start to open vnode tsdb", TD_VID(pVnode));
  if ((terrno = tsdbOpen(pVnode, &VND_TSDB(pVnode), VNODE_TSDB_DIR, NULL, rollback, force)) < 0) {
    vError("vgId:%d, failed to open vnode tsdb since %s", TD_VID(pVnode), tstrerror(terrno));
    goto _err;
  }

  if (TSDB_CACHE_RESET(pVnode->config)) {
    // flag vnode tsdb cache
    vInfo("vgId:%d, start to flag vnode tsdb cache", TD_VID(pVnode));

    if (metaFlagCache(pVnode) < 0) {
      vError("vgId:%d, failed to flag tsdb cache since %s", TD_VID(pVnode), tstrerror(terrno));
      goto _err;
    }
  }

  // open wal
  (void)snprintf(tdir, sizeof(tdir), "%s%s%s", dir, TD_DIRSEP, VNODE_WAL_DIR);
  ret = taosRealPath(tdir, NULL, sizeof(tdir));
  TAOS_UNUSED(ret);

  vInfo("vgId:%d, start to open vnode wal", TD_VID(pVnode));
  pVnode->config.walCfg.enableTxnFile = 1;  // vnode WAL: enable .txn files for CDC lazy load
  // Bind the dnode-shared tfs handle *before* walOpen() so its one-time repair pass
  // (walCheckAndRepairMeta/walCheckAndRepairIdx) already knows about every mount point a
  // historical segment might live on -- binding after walOpen() returns is too late: that
  // pass would only look under tdir (the primary mount) and drop every segment it can't
  // find there, permanently losing WAL data on the next walSaveMeta(). No-op when
  // pVnode->pTfs is NULL (single mount point).
  // relDir must be the wal directory's path *relative to a mount point root*, i.e.
  // "<path>/wal" (e.g. "vnode/vnode2/wal") -- NOT just VNODE_WAL_DIR ("wal") on its own,
  // otherwise every vnode on this dnode would collide on the same "<mount>/wal/" directory
  // and reuse the same version-numbered segment file names.
  pVnode->config.walCfg.pTfs = pVnode->pTfs;
  if (pVnode->pTfs != NULL) {
    (void)snprintf(pVnode->config.walCfg.relDir, sizeof(pVnode->config.walCfg.relDir), "%s%s%s", path, TD_DIRSEP,
                   VNODE_WAL_DIR);
  }
  pVnode->pWal = walOpen(tdir, &(pVnode->config.walCfg));
  if (pVnode->pWal == NULL) {
    vError("vgId:%d, failed to open vnode wal since %s. wal:%s", TD_VID(pVnode), tstrerror(terrno), tdir);
    goto _err;
  }

  // open tq
  (void)snprintf(tdir, sizeof(tdir), "%s%s%s", dir, TD_DIRSEP, VNODE_TQ_DIR);
  ret = taosRealPath(tdir, NULL, sizeof(tdir));
  TAOS_UNUSED(ret);

  // open query
  if (pVnode->msgCb.mgmt != NULL) {
    vInfo("vgId:%d, start to open vnode query", TD_VID(pVnode));
    if (vnodeQueryOpen(pVnode)) {
      vError("vgId:%d, failed to open vnode query since %s", TD_VID(pVnode), tstrerror(terrno));
      terrno = TSDB_CODE_OUT_OF_MEMORY;
      goto _err;
    }
  }

  // sma required the tq is initialized before the vnode open
  vInfo("vgId:%d, start to open vnode tq", TD_VID(pVnode));
  if (tqOpen(tdir, pVnode)) {
    vError("vgId:%d, failed to open vnode tq since %s", TD_VID(pVnode), tstrerror(terrno));
    goto _err;
  }

  // open txn WAL manager (CDC txn-atomic cache)
  vInfo("vgId:%d, start to open txn WAL manager", TD_VID(pVnode));
  pVnode->pTxnWalMgr = txnMgrOpen(pVnode->pWal, pVnode, info.lastTxnConsumeTs);
  if (pVnode->pTxnWalMgr == NULL) {
    vError("vgId:%d, failed to open txn WAL manager since %s", TD_VID(pVnode), tstrerror(terrno));
    goto _err;
  }
  // Rebuild cache from WAL for any txns that were in-flight before restart.
  {
    int64_t minTxnVer = walGetFirstVer(pVnode->pWal);
    int64_t appliedVer = pVnode->state.applied;
    if (minTxnVer > 0 && minTxnVer <= appliedVer) {
      (void)txnMgrReloadFromWal(pVnode->pTxnWalMgr, pVnode->pWal, minTxnVer, appliedVer);
    }
  }
  // Set initial WAL keep-version based on slots loaded from WAL restart scan.
  txnMgrRefreshWalKeepVersion(pVnode->pTxnWalMgr, pVnode->pWal, pVnode);

  // open blob store engine
  vInfo("vgId:%d, start to open blob store engine", TD_VID(pVnode));
  (void)snprintf(tdir, sizeof(tdir), "%s%s%s", dir, TD_DIRSEP, VNODE_BSE_DIR);

  SBseCfg cfg = {
      .vgId = pVnode->config.vgId,
      .keepDays = pVnode->config.tsdbCfg.days,
      .keeps = pVnode->config.tsdbCfg.keep0,
      .retention = pVnode->config.tsdbCfg.retentions[0],
      .precision = pVnode->config.tsdbCfg.precision,
  };
  tstrncpy(cfg.encryptAlgrName, pVnode->config.tdbEncryptData.encryptAlgrName, TSDB_ENCRYPT_ALGR_NAME_LEN);
  tstrncpy(cfg.encryptKey, tsDataKey, ENCRYPT_KEY_LEN + 1);

  ret = bseOpen(tdir, &cfg, &pVnode->pBse);
  if (ret != 0) {
    vError("vgId:%d, failed to open blob store engine since %s", TD_VID(pVnode), tstrerror(ret));
    terrno = ret;
    goto _err;
  }

  // vnode begin
  vInfo("vgId:%d, start to begin vnode", TD_VID(pVnode));
  if (vnodeBegin(pVnode) < 0) {
    vError("vgId:%d, failed to begin since %s", TD_VID(pVnode), tstrerror(terrno));
    terrno = TSDB_CODE_OUT_OF_MEMORY;
    goto _err;
  }

  // open sync
  if (pVnode->msgCb.mgmt != NULL) {
    vInfo("vgId:%d, start to open sync, changeVersion:%d", TD_VID(pVnode), info.config.syncCfg.changeVersion);
    if (vnodeSyncOpen(pVnode, dir, info.config.syncCfg.changeVersion)) {
      vError("vgId:%d, failed to open sync since %s", TD_VID(pVnode), tstrerror(terrno));
      goto _err;
    }
  }

  if (rollback) {
    vnodeRollback(pVnode);
  }

  snprintf(pVnode->monitor.strClusterId, TSDB_CLUSTER_ID_LEN, "%" PRId64, pVnode->config.syncCfg.nodeInfo[0].clusterId);
  snprintf(pVnode->monitor.strDnodeId, TSDB_NODE_ID_LEN, "%" PRId32, pVnode->config.syncCfg.nodeInfo[0].nodeId);
  snprintf(pVnode->monitor.strVgId, TSDB_VGROUP_ID_LEN, "%" PRId32, pVnode->config.vgId);

  return pVnode;

_err:
  if (pVnode->pQuery) vnodeQueryClose(pVnode);
  if (pVnode->pTq) tqClose(pVnode->pTq);
  if (pVnode->pTxnWalMgr) {
    txnMgrClose(pVnode->pTxnWalMgr);
    pVnode->pTxnWalMgr = NULL;
  }
  if (pVnode->pWal) walClose(pVnode->pWal);
  if (pVnode->pTsdb) tsdbClose(&pVnode->pTsdb);
  vnodeTxnCleanup(pVnode);
  if (pVnode->pMeta) metaClose(&pVnode->pMeta);
  if (pVnode->pBse) {
    bseClose(pVnode->pBse);
    pVnode->pBse = NULL;
  }
  if (pVnode->freeList) vnodeCloseBufPool(pVnode);

  (void)taosThreadRwlockDestroy(&pVnode->metaRWLock);
  taosMemoryFree(pVnode);
  return NULL;
}

void vnodePreClose(SVnode *pVnode) {
  // Raise the closing flag before the dnode drains and joins the write/sync/apply workers (vmCloseVnode), not only in
  // vnodeClose(): loops that wait while writes are disabled (write retry in vnodeHandleWriteMsg/vnodeApplyWriteMsg, the
  // snapshot writer waiting for a meta compact, the meta compact waiting for in-flight writes) run in those workers and
  // give up on this flag. Set only in vnodeClose(), it would come after the join and they could block the close forever.
  atomic_store_8(&pVnode->closing, 1);
  // Wait for a meta compact here, not only in vnodeClose(): vmCloseVnode() may commit the vnode (vgroup split) between
  // the pre-close and vnodeClose(), and must not do so while the compact replaces pMeta. mnode keeps a split away
  // from a database with a compact row, but "kill compact ... force" drops the row while the task is still running.
  // The task sees the closing flag and gives up while it waits or copies, so this does not wait for a whole rebuild.
  vnodeAWait(&pVnode->metaCompactTask);
  streamRemoveVnodeLeader(pVnode->config.vgId);
  vnodeCloseBackupSnap(pVnode);
  vnodeSyncPreClose(pVnode);
  vnodeQueryPreClose(pVnode);
}

void vnodePostClose(SVnode *pVnode) { vnodeSyncPostClose(pVnode); }

void vnodeClose(SVnode *pVnode) {
  if (pVnode) {
    vInfo("start to close vnode");
    atomic_store_8(&pVnode->closing, 1);
    // Release vc_cols caches pinned for this vnode: once it is closing (drop db
    // / migrate away) no further scan re-serves them and their blocks/budget
    // would otherwise leak until process exit.
    stStreamVcColsCacheCleanupVg(pVnode->config.vgId);
    stStreamVtResolveCacheCleanupVg(pVnode->config.vgId);
    vnodeAWait(&pVnode->commitTask2);
    vnodeAWait(&pVnode->commitTask);
    // The meta compact runs in the COMPACT_TASK_ASYNC pool and holds pMeta and pTsdb while it rebuilds them. Before the
    // meta compact became asynchronous it ran in the apply thread, so draining the apply queue used to wait for it;
    // now nothing else does, and closing pMeta/pTsdb under it would leave the task reading freed memory.
    vnodeAWait(&pVnode->metaCompactTask);

    // Vacuum may submit follow-up vacuum tasks (chained submission inside
    // vnodeTxnVacuumExecute when more entries remain). Loop until vacuumRunning
    // settles to 0 with no in-flight task. Bounded by the fact that
    // vnodeTxnSubmitVacuumAsync rejects new submissions once closing==1, so
    // at most one extra task can be queued past the closing barrier.
    vnodeAWait(&pVnode->vacuumTask);
    if (atomic_load_8(&pVnode->vacuumRunning)) {
      vnodeAWait(&pVnode->vacuumTask);
    }
    if (pVnode->sync != 0) {
      vnodeSyncClose(pVnode);
    }
    vnodeQueryClose(pVnode);
    tqClose(pVnode->pTq);
    if (pVnode->pTxnWalMgr) {
      txnMgrClose(pVnode->pTxnWalMgr);
      pVnode->pTxnWalMgr = NULL;
    }
    walClose(pVnode->pWal);
    if (pVnode->pTsdb) tsdbClose(&pVnode->pTsdb);
    vnodeTxnCleanup(pVnode);
    if (pVnode->pMeta) metaClose(&pVnode->pMeta);
    vnodeCloseBufPool(pVnode);

    if (pVnode->pBse) {
      bseClose(pVnode->pBse);
    }

    // destroy handle
    if (tsem_destroy(&pVnode->syncSem) != 0) {
      vError("vgId:%d, failed to destroy semaphore", TD_VID(pVnode));
    }
    (void)taosThreadCondDestroy(&pVnode->poolNotEmpty);
    (void)taosThreadMutexDestroy(&pVnode->backupSnapMutex);
    (void)taosThreadMutexDestroy(&pVnode->mutex);
    (void)taosThreadMutexDestroy(&pVnode->lock);
    taosMemoryFree(pVnode);
  }
}

// start the sync timer after the queue is ready
int32_t vnodeStart(SVnode *pVnode) {
  if (pVnode == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  return vnodeSyncStart(pVnode);
}

int32_t vnodeIsCatchUp(SVnode *pVnode) { return syncIsCatchUp(pVnode->sync); }

ESyncRole vnodeGetRole(SVnode *pVnode) { return syncGetRole(pVnode->sync); }

int32_t vnodeUpdateArbTerm(SVnode *pVnode, int64_t arbTerm) { return syncUpdateArbTerm(pVnode->sync, arbTerm); }
int32_t vnodeGetArbToken(SVnode *pVnode, char *outToken) { return syncGetArbToken(pVnode->sync, outToken); }

int32_t vnodeSetWalKeepVersion(SVnode *pVnode, int64_t keepVersion) {
  if (pVnode == NULL || pVnode->pWal == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  return walSetKeepVersion(pVnode->pWal, keepVersion);
}

void vnodeStop(SVnode *pVnode) {}

int64_t vnodeGetSyncHandle(SVnode *pVnode) { return pVnode->sync; }
