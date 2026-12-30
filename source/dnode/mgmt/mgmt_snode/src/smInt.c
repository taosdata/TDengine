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
#include "libs/function/function.h"
#include "libs/function/tudf.h"
#include "smInt.h"
#include "stream.h"
#include "tencrypt.h"

extern SSnodeInfo gSnode;

static int32_t smRequire(const SMgmtInputOpt *pInput, bool *required) {
  char path[TSDB_FILENAME_LEN];
  snprintf(path, TSDB_FILENAME_LEN, "%s%ssnode%d", pInput->path, TD_DIRSEP, pInput->dnodeId);
  SJson    *pJson = NULL;

  int32_t code = dmReadFileJson(path, pInput->name, &pJson, required);
  if (code) {
    return code;
  }

  SDCreateSnodeReq req = {0};
  code = smBuildCreateReqFromJson(pJson, &req);
  if (code) {
    if (pJson != NULL) cJSON_Delete(pJson);
    return code;
  }

  smUpdateSnodeInfo(&req);

  if (pJson != NULL) cJSON_Delete(pJson);
  return code;
}

static void smInitOption(SSnodeMgmt *pMgmt, SSnodeOpt *pOption) { pOption->msgCb = pMgmt->msgCb; }

static void smClose(SSnodeMgmt *pMgmt) {
  if (pMgmt->pSnode != NULL) {
    sndStop(pMgmt->pSnode);
    smStopWorker(pMgmt);
    sndClose(pMgmt->pSnode);
    pMgmt->pSnode = NULL;
  }

  taosMemoryFree(pMgmt);
}
int32_t sndOpenWrapper(const char *path, SSnodeOpt *pOption, SSnode **pNode) {
  *pNode = sndOpen(path, pOption);
  if (*pNode == NULL) {
    return terrno;
  }
  return 0;
}

// Migrate checkpoints before starting workers, then record completion in the deployment's own configuration.
static int32_t smCheckAndMigrateCheckpoints(const SMgmtInputOpt *input) {
  TAOS_CHECK_RETURN(taosWaitCfgKeyLoaded());
  if (!tsMetaKey[0]) return TSDB_CODE_SUCCESS;

  // smRequire uses this dnode ID. A fresh create can precede local dnode registration;
  // smProcessCreateReq has already stored its assigned snode ID at that point.
  int32_t snodeId = input->pData->dnodeId;
  if (!snodeId) {
    taosRLockLatch(&gSnode.snodeLock);
    snodeId = gSnode.snodeId;
    taosRUnLockLatch(&gSnode.snodeLock);
  }
  char path[PATH_MAX] = {0};
  int32_t len = snprintf(path, sizeof(path), "%s%ssnode%d", input->path, TD_DIRSEP, snodeId);
  if (len < 0 || len >= (int32_t)sizeof(path)) return TSDB_CODE_OUT_OF_BUFFER;
  SJson *config = NULL;
  bool deployed = false, encrypted = false;
  TAOS_CHECK_RETURN(dmReadFileJsonWithEncrypted(path, "snode", &config, &deployed, &encrypted));
  if (!config) return TSDB_CODE_INVALID_JSON_FORMAT;
  int32_t legacyEncrypted = 0;
  if (!encrypted) (void)tjsonGetIntValue(config, "encrypted", &legacyEncrypted);
  if (!encrypted && !legacyEncrypted) {
    int32_t code = streamMigrateCheckpointFiles();
    if (!code) {
      tjsonDeleteItemFromObject(config, "encrypted");
      code = tjsonAddDoubleToObject(config, "encrypted", 1);
    }
    if (code) {
      tjsonDelete(config);
      return code;
    }
    // dmWriteFileJson consumes the full object, preserving snodeId and the leader/replica endpoints.
    TAOS_CHECK_RETURN(dmWriteFileJson(path, "snode", config));
    dInfo("snode:%d checkpoint encryption migration completed", snodeId);
  } else {
    tjsonDelete(config);
  }
  taosWLockLatch(&gSnode.snodeLock);
  gSnode.encrypted = 1;
  taosWUnLockLatch(&gSnode.snodeLock);
  return TSDB_CODE_SUCCESS;
}

int32_t smOpen(SMgmtInputOpt *pInput, SMgmtOutputOpt *pOutput) {
  int32_t     code = 0;
  SSnodeMgmt *pMgmt = taosMemoryCalloc(1, sizeof(SSnodeMgmt));
  if (pMgmt == NULL) {
    code = terrno;
    return code;
  }

  pMgmt->pData = pInput->pData;
  pMgmt->path = pInput->path;
  pMgmt->name = pInput->name;
  pMgmt->msgCb = pInput->msgCb;
  pMgmt->msgCb.mgmt = pMgmt;
  pMgmt->msgCb.putToQueueFp = (PutToQueueFp)smPutMsgToQueue;

  SSnodeOpt option = {0};
  smInitOption(pMgmt, &option);

  code = sndOpenWrapper(pMgmt->path, &option, &pMgmt->pSnode);
  if (code != 0) {
    dError("failed to open snode since %s", tstrerror(code));
    smClose(pMgmt);
    return code;
  }

  tmsgReportStartup("snode-impl", "initialized");

  // Check and migrate checkpoint files to encrypted format if needed
  code = smCheckAndMigrateCheckpoints(pInput);
  if (TSDB_CODE_SUCCESS != code) {
    dError("failed to check and migrate snode checkpoints since %s", tstrerror(code));
    smClose(pMgmt);
    return code;
  }

  if ((code = smStartWorker(pMgmt)) != 0) {
    dError("failed to start snode worker since %s", tstrerror(code));
    smClose(pMgmt);
    return code;
  }
  tmsgReportStartup("snode-worker", "initialized");

  if ((code = udfcOpen()) != 0) {
    dError("failed to open udfc in snode since:%s", tstrerror(code));
    smClose(pMgmt);
    return code;
  }

  pOutput->pMgmt = pMgmt;
  return 0;
}

static int32_t smStartSnodes(SSnodeMgmt *pMgmt) { 
  return sndInit(pMgmt->pSnode); 
}

SMgmtFunc smGetMgmtFunc() {
  SMgmtFunc mgmtFunc = {0};
  mgmtFunc.openFp = smOpen;
  mgmtFunc.startFp = (NodeStartFp)smStartSnodes;
  mgmtFunc.closeFp = (NodeCloseFp)smClose;
  mgmtFunc.createFp = (NodeCreateFp)smProcessCreateReq;
  mgmtFunc.dropFp = (NodeDropFp)smProcessDropReq;
  mgmtFunc.requiredFp = smRequire;
  mgmtFunc.getHandlesFp = smGetMsgHandles;

  return mgmtFunc;
}
