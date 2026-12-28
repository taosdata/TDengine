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
#include "mndDnode.h"
#include <stdio.h>

#if defined(TD_ENTERPRISE) && defined(TD_HAS_TAOSK)
#if defined(WINDOWS)
#include <WS2tcpip.h>
#else
#include <netdb.h>
#endif
#endif
#include "audit.h"
#include "mndBnode.h"
#include "mndCluster.h"
#include "mndDb.h"
#include "mndMnode.h"
#include "mndMount.h"
#include "mndPrivilege.h"
#include "mndQnode.h"
#include "mndShow.h"
#include "mndSnode.h"
#include "mndToken.h"
#include "mndTrans.h"
#include "mndTxn.h"
#include "mndUser.h"
#include "mndVgroup.h"
#include "taos_monitor.h"
#include "tsimplehash.h"
#include "tconfig.h"
#include "tencrypt.h"
#include "tjson.h"
#include "tmisce.h"
#include "tunit.h"
#if defined(TD_ENTERPRISE)
#include "taoskInt.h"
#endif

#define TSDB_DNODE_VER_NUMBER   2
#define TSDB_DNODE_RESERVE_SIZE 40

static const char *offlineReason[] = {
    "",
    "status message timeout",
    "status not received",
    "version does not match",
    "dnodeId does not match",
    "clusterId does not match",
    "statusInterval does not match",
    "timezone does not match",
    "locale does not match",
    "charset does not match",
    "ttlChangeOnWrite does not match",
    "enableWhiteList does not match",
    "encryptionKey does not match",
    "monitor does not match",
    "monitor switch does not match",
    "monitor interval does not match",
    "monitor slow log threshold does not match",
    "monitor slow log sql max len does not match",
    "monitor slow log scope does not match",
    "unknown",
};

enum {
  DND_ACTIVE_CODE,
  DND_CONN_ACTIVE_CODE,
};

enum {
  DND_CREATE,
  DND_ADD,
  DND_DROP,
};

static int32_t  mndCreateDefaultDnode(SMnode *pMnode);
static SSdbRaw *mndDnodeActionEncode(SDnodeObj *pDnode);
static SSdbRow *mndDnodeActionDecode(SSdbRaw *pRaw);
static int32_t  mndDnodeActionInsert(SSdb *pSdb, SDnodeObj *pDnode);
static int32_t  mndDnodeActionDelete(SSdb *pSdb, SDnodeObj *pDnode);
static int32_t  mndDnodeActionUpdate(SSdb *pSdb, SDnodeObj *pOld, SDnodeObj *pNew);
static int32_t  mndProcessDnodeListReq(SRpcMsg *pReq);

static int32_t mndProcessCreateDnodeReq(SRpcMsg *pReq);
static int32_t mndProcessDropDnodeReq(SRpcMsg *pReq);
static int32_t mndProcessStatusReq(SRpcMsg *pReq);
static int32_t mndProcessNotifyReq(SRpcMsg *pReq);
static int32_t mndProcessRestoreDnodeReq(SRpcMsg *pReq);
static int32_t mndProcessStatisReq(SRpcMsg *pReq);
static int32_t mndProcessAuditReq(SRpcMsg *pReq);
static int32_t mndProcessBatchAuditReq(SRpcMsg *pReq);
static int32_t mndProcessUpdateDnodeInfoReq(SRpcMsg *pReq);
static int32_t mndProcessCreateEncryptKeyReq(SRpcMsg *pRsp);
static int32_t mndProcessCreateEncryptKeyRsp(SRpcMsg *pRsp);

static int32_t mndRetrieveConfigs(SRpcMsg *pReq, SShowObj *pShow, SSDataBlock *pBlock, int32_t rows);
static void    mndCancelGetNextConfig(SMnode *pMnode, void *pIter);
static int32_t mndRetrieveDnodes(SRpcMsg *pReq, SShowObj *pShow, SSDataBlock *pBlock, int32_t rows);
static void    mndCancelGetNextDnode(SMnode *pMnode, void *pIter);

static int32_t mndProcessKeySyncReq(SRpcMsg *pReq);
static int32_t mndProcessKeySyncRsp(SRpcMsg *pReq);
static int32_t mndProcessUpdateDnodeReloadTls(SRpcMsg *pReq);
static int32_t mndProcessReloadDnodeTlsRsp(SRpcMsg *pRsp);
static int32_t mndProcessAlterEncryptKeyReq(SRpcMsg *pReq);
static int32_t mndProcessAlterKeyExpirationReq(SRpcMsg *pReq);

#ifdef _GRANT
int32_t mndUpdClusterInfo(SRpcMsg *pReq);
#else
static int32_t mndUpdClusterInfo(SRpcMsg *pReq) { return 0; }
#endif

int32_t mndInitDnode(SMnode *pMnode) {
  SSdbTable table = {
      .sdbType = SDB_DNODE,
      .keyType = SDB_KEY_INT32,
      .deployFp = (SdbDeployFp)mndCreateDefaultDnode,
      .encodeFp = (SdbEncodeFp)mndDnodeActionEncode,
      .decodeFp = (SdbDecodeFp)mndDnodeActionDecode,
      .insertFp = (SdbInsertFp)mndDnodeActionInsert,
      .updateFp = (SdbUpdateFp)mndDnodeActionUpdate,
      .deleteFp = (SdbDeleteFp)mndDnodeActionDelete,
  };

  mndSetMsgHandle(pMnode, TDMT_MND_CREATE_DNODE, mndProcessCreateDnodeReq);
  mndSetMsgHandle(pMnode, TDMT_MND_DROP_DNODE, mndProcessDropDnodeReq);
  mndSetMsgHandle(pMnode, TDMT_MND_STATUS, mndProcessStatusReq);
  mndSetMsgHandle(pMnode, TDMT_MND_NOTIFY, mndProcessNotifyReq);
  mndSetMsgHandle(pMnode, TDMT_MND_DNODE_LIST, mndProcessDnodeListReq);
  mndSetMsgHandle(pMnode, TDMT_MND_RESTORE_DNODE, mndProcessRestoreDnodeReq);
  mndSetMsgHandle(pMnode, TDMT_MND_STATIS, mndProcessStatisReq);
  mndSetMsgHandle(pMnode, TDMT_MND_AUDIT, mndProcessAuditReq);
  mndSetMsgHandle(pMnode, TDMT_MND_BATCH_AUDIT, mndProcessBatchAuditReq);
  mndSetMsgHandle(pMnode, TDMT_MND_CREATE_ENCRYPT_KEY, mndProcessCreateEncryptKeyReq);
  mndSetMsgHandle(pMnode, TDMT_DND_CREATE_ENCRYPT_KEY_RSP, mndProcessCreateEncryptKeyRsp);
  mndSetMsgHandle(pMnode, TDMT_MND_UPDATE_DNODE_INFO, mndProcessUpdateDnodeInfoReq);
  mndSetMsgHandle(pMnode, TDMT_MND_ALTER_DNODE_RELOAD_TLS, mndProcessUpdateDnodeReloadTls);
  mndSetMsgHandle(pMnode, TDMT_DND_RELOAD_DNODE_TLS_RSP, mndProcessReloadDnodeTlsRsp);

  mndAddShowRetrieveHandle(pMnode, TSDB_MGMT_TABLE_CONFIGS, mndRetrieveConfigs);
  mndAddShowFreeIterHandle(pMnode, TSDB_MGMT_TABLE_CONFIGS, mndCancelGetNextConfig);
  mndAddShowRetrieveHandle(pMnode, TSDB_MGMT_TABLE_DNODE, mndRetrieveDnodes);
  mndAddShowFreeIterHandle(pMnode, TSDB_MGMT_TABLE_DNODE, mndCancelGetNextDnode);

  mndSetMsgHandle(pMnode, TDMT_MND_KEY_SYNC, mndProcessKeySyncReq);
  mndSetMsgHandle(pMnode, TDMT_MND_KEY_SYNC_RSP, mndProcessKeySyncRsp);
  mndSetMsgHandle(pMnode, TDMT_MND_ALTER_ENCRYPT_KEY, mndProcessAlterEncryptKeyReq);
  mndSetMsgHandle(pMnode, TDMT_MND_ALTER_KEY_EXPIRATION, mndProcessAlterKeyExpirationReq);

  return sdbSetTable(pMnode->pSdb, table);
}

void mndCleanupDnode(SMnode *pMnode) {}

static int32_t mndCreateDefaultDnode(SMnode *pMnode) {
  int32_t  code = -1;
  SSdbRaw *pRaw = NULL;
  STrans  *pTrans = NULL;

  SDnodeObj *pExist = mndAcquireDnode(pMnode, 1);
  if (pExist != NULL) {
    mndReleaseDnode(pMnode, pExist);
    TAOS_RETURN(0);
  }

  SDnodeObj dnodeObj = {0};
  dnodeObj.id = 1;
  dnodeObj.createdTime = taosGetTimestampMs();
  dnodeObj.updateTime = dnodeObj.createdTime;
  dnodeObj.port = tsServerPort;
  tstrncpy(dnodeObj.fqdn, tsLocalFqdn, TSDB_FQDN_LEN);
  dnodeObj.fqdn[TSDB_FQDN_LEN - 1] = 0;
  (void)snprintf(dnodeObj.ep, TSDB_EP_LEN - 1, "%s:%u", tsLocalFqdn, tsServerPort);
  char *machineId = NULL;
  code = tGetMachineId(&machineId);
  if (machineId) {
    (void)memcpy(dnodeObj.machineId, machineId, TSDB_MACHINE_ID_LEN);
    taosMemoryFreeClear(machineId);
  } else {
#if defined(TD_ENTERPRISE) && !defined(GRANTS_CFG)
    terrno = TSDB_CODE_DNODE_NO_MACHINE_CODE;
    goto _OVER;
#endif
  }

  pTrans = mndTransCreate(pMnode, TRN_POLICY_RETRY, TRN_CONFLICT_GLOBAL, NULL, "create-dnode");
  if (pTrans == NULL) {
    code = TSDB_CODE_MND_RETURN_VALUE_NULL;
    if (terrno != 0) code = terrno;
    goto _OVER;
  }
  mInfo("trans:%d, used to create dnode:%s on first deploy", pTrans->id, dnodeObj.ep);

  pRaw = mndDnodeActionEncode(&dnodeObj);
  if (pRaw == NULL) {
    code = TSDB_CODE_MND_RETURN_VALUE_NULL;
    if (terrno != 0) code = terrno;
    goto _OVER;
  }
  TAOS_CHECK_GOTO(mndTransAppendCommitlog(pTrans, pRaw), NULL, _OVER);
  TAOS_CHECK_GOTO(sdbSetRawStatus(pRaw, SDB_STATUS_READY), NULL, _OVER);
  pRaw = NULL;

  TAOS_CHECK_GOTO(mndTransPrepare(pMnode, pTrans), NULL, _OVER);
  code = 0;

_OVER:
  mndTransDrop(pTrans);
  sdbFreeRaw(pRaw);
  return code;
}

static SSdbRaw *mndDnodeActionEncode(SDnodeObj *pDnode) {
  int32_t code = 0;
  int32_t lino = 0;
  terrno = TSDB_CODE_OUT_OF_MEMORY;

  SSdbRaw *pRaw = sdbAllocRaw(SDB_DNODE, TSDB_DNODE_VER_NUMBER, sizeof(SDnodeObj) + TSDB_DNODE_RESERVE_SIZE);
  if (pRaw == NULL) goto _OVER;

  int32_t dataPos = 0;
  SDB_SET_INT32(pRaw, dataPos, pDnode->id, _OVER)
  SDB_SET_INT64(pRaw, dataPos, pDnode->createdTime, _OVER)
  SDB_SET_INT64(pRaw, dataPos, pDnode->updateTime, _OVER)
  SDB_SET_INT16(pRaw, dataPos, pDnode->port, _OVER)
  SDB_SET_BINARY(pRaw, dataPos, pDnode->fqdn, TSDB_FQDN_LEN, _OVER)
  SDB_SET_BINARY(pRaw, dataPos, pDnode->machineId, TSDB_MACHINE_ID_LEN, _OVER)
  SDB_SET_RESERVE(pRaw, dataPos, TSDB_DNODE_RESERVE_SIZE, _OVER)
  SDB_SET_INT16(pRaw, dataPos, 0, _OVER)  // forward/backward compatible
  SDB_SET_INT16(pRaw, dataPos, 0, _OVER)  // forward/backward compatible
  SDB_SET_DATALEN(pRaw, dataPos, _OVER);

  terrno = 0;

_OVER:
  if (terrno != 0) {
    mError("dnode:%d, failed to encode to raw:%p since %s", pDnode->id, pRaw, terrstr());
    sdbFreeRaw(pRaw);
    return NULL;
  }

  mTrace("dnode:%d, encode to raw:%p, row:%p", pDnode->id, pRaw, pDnode);
  return pRaw;
}

static SSdbRow *mndDnodeDecode(SSdbRaw *pRaw, bool updateEndpoint) {
  int32_t code = 0;
  int32_t lino = 0;
  terrno = TSDB_CODE_OUT_OF_MEMORY;
  SSdbRow   *pRow = NULL;
  SDnodeObj *pDnode = NULL;

  int8_t sver = 0;
  if (sdbGetRawSoftVer(pRaw, &sver) != 0) goto _OVER;
  if (sver < 1 || sver > TSDB_DNODE_VER_NUMBER) {
    terrno = TSDB_CODE_SDB_INVALID_DATA_VER;
    goto _OVER;
  }

  pRow = sdbAllocRow(sizeof(SDnodeObj));
  if (pRow == NULL) goto _OVER;

  pDnode = sdbGetRowObj(pRow);
  if (pDnode == NULL) goto _OVER;

  int32_t dataPos = 0;
  SDB_GET_INT32(pRaw, dataPos, &pDnode->id, _OVER)
  SDB_GET_INT64(pRaw, dataPos, &pDnode->createdTime, _OVER)
  SDB_GET_INT64(pRaw, dataPos, &pDnode->updateTime, _OVER)
  SDB_GET_INT16(pRaw, dataPos, &pDnode->port, _OVER)
  SDB_GET_BINARY(pRaw, dataPos, pDnode->fqdn, TSDB_FQDN_LEN, _OVER)
  SDB_GET_BINARY(pRaw, dataPos, pDnode->machineId, TSDB_MACHINE_ID_LEN, _OVER)
  SDB_GET_RESERVE(pRaw, dataPos, TSDB_DNODE_RESERVE_SIZE, _OVER)
  if (sver > 1) {
    int16_t keyLen = 0;
    SDB_GET_INT16(pRaw, dataPos, &keyLen, _OVER)
    SDB_GET_BINARY(pRaw, dataPos, NULL, keyLen, _OVER)
    SDB_GET_INT16(pRaw, dataPos, &keyLen, _OVER)
    SDB_GET_BINARY(pRaw, dataPos, NULL, keyLen, _OVER)
  }

  terrno = 0;
  if (updateEndpoint &&
      tmsgUpdateDnodeInfo(&pDnode->id, NULL, pDnode->fqdn, &pDnode->port)) {
    mInfo("dnode:%d, endpoint changed", pDnode->id);
  }

_OVER:
  if (terrno != 0) {
    mError("dnode:%d, failed to decode from raw:%p since %s", pDnode == NULL ? 0 : pDnode->id, pRaw, terrstr());
    taosMemoryFreeClear(pRow);
    return NULL;
  }

  mTrace("dnode:%d, decode from raw:%p, row:%p ep:%s:%u", pDnode->id, pRaw, pDnode, pDnode->fqdn, pDnode->port);
  return pRow;
}

static SSdbRow *mndDnodeActionDecode(SSdbRaw *pRaw) {
  return mndDnodeDecode(pRaw, true);
}

typedef struct {
  SArray *dnodes;
  int32_t transactions;
} SMndInspectSdb;

static int32_t mndInspectSdbRaw(SSdbRaw *raw, void *param) {
  SMndInspectSdb *inspect = param;
  if (raw->type == SDB_TRANS && raw->status != SDB_STATUS_DROPPED) {
    ++inspect->transactions;
  }
  if (raw->type != SDB_DNODE) return 0;
  if (raw->status != SDB_STATUS_READY) return TSDB_CODE_INVALID_CFG;
  SSdbRow *row = mndDnodeDecode(raw, false);
  if (row == NULL) return terrno != 0 ? terrno : TSDB_CODE_FILE_CORRUPTED;
  SDnodeObj *node = sdbGetRowObj(row);
  SDnodeEp ep = {.id = node->id, .ep.port = node->port};
  int32_t code = 0;
  if (memchr(node->fqdn, '\0', sizeof(node->fqdn)) == NULL) {
    code = TSDB_CODE_FILE_CORRUPTED;
  } else {
    tstrncpy(ep.ep.fqdn, node->fqdn, sizeof(ep.ep.fqdn));
    if (taosArrayPush(inspect->dnodes, &ep) == NULL) {
      code = terrno != 0 ? terrno : TSDB_CODE_OUT_OF_MEMORY;
    }
  }
  taosMemoryFree(row);
  return code;
}

int32_t mndInspectSdb(const char *path, bool encrypted, SArray *dnodes,
                      int64_t *index, int64_t *term, int32_t *transactions) {
  SSdb head = {0};
  mndSetTransFileVersionClassifier(&head);
  SMndInspectSdb inspect = {.dnodes = dnodes};
  size_t         before = taosArrayGetSize(dnodes);
  int32_t code = sdbInspectFile(path, encrypted, &head, mndInspectSdbRaw, &inspect);
  if (code == 0) {
    *index = head.applyIndex;
    *term = head.applyTerm;
    *transactions = inspect.transactions;
  } else {
    taosArrayRemoveBatch(dnodes, before, taosArrayGetSize(dnodes) - before, NULL);
  }
  return code;
}

typedef struct {
  const SArray *endpoints;
  int32_t       rewritten;
} SMndRewriteSdbDnodes;

static const SDnodeEp *mndFindEndpoint(const SArray *endpoints, int32_t id) {
  for (size_t i = 0; i < taosArrayGetSize(endpoints); ++i) {
    const SDnodeEp *ep = taosArrayGet(endpoints, i);
    if (ep->id == id) return ep;
  }
  return NULL;
}

static int32_t mndRewriteSdbDnodeRaw(SSdbRaw *raw, void *param,
                                      SSdbRaw **ppOut) {
  SMndRewriteSdbDnodes *rewrite = param;
  if (raw->type != SDB_DNODE) return 0;
  if (raw->status != SDB_STATUS_READY) return 0;
  SSdbRow *row = mndDnodeDecode(raw, false);
  if (row == NULL) return terrno != 0 ? terrno : TSDB_CODE_FILE_CORRUPTED;
  SDnodeObj       *node = sdbGetRowObj(row);
  const SDnodeEp  *ep = mndFindEndpoint(rewrite->endpoints, node->id);
  int32_t code = 0;
  if (ep == NULL) {
    code = TSDB_CODE_INVALID_CFG;
  } else if (strcmp(node->fqdn, ep->ep.fqdn) == 0 && node->port == ep->ep.port) {
    code = 0;
  } else {
    node->port = ep->ep.port;
    tstrncpy(node->fqdn, ep->ep.fqdn, sizeof(node->fqdn));
    SSdbRaw *encoded = mndDnodeActionEncode(node);
    if (encoded == NULL) {
      code = terrno != 0 ? terrno : TSDB_CODE_OUT_OF_MEMORY;
    } else {
      // The encoder leaves the row status at its zero value, exactly as it does
      // for every other caller; the snapshot writer is what restores it.
      encoded->status = raw->status;
      *ppOut = encoded;
      ++rewrite->rewritten;
    }
  }
  taosMemoryFree(row);
  return code;
}

int32_t mndRewriteSdbDnodes(const char *path, bool encrypted,
                            const SArray *pEndpoints, int32_t *rewritten) {
  SMndRewriteSdbDnodes rewrite = {.endpoints = pEndpoints};
  SSdb classifiers = {0};
  mndSetTransFileVersionClassifier(&classifiers);
  int32_t code = sdbRewriteFileWithClassifiers(path, encrypted, &classifiers,
                                                mndRewriteSdbDnodeRaw, &rewrite);
  if (code == 0) *rewritten = rewrite.rewritten;
  return code;
}

static int32_t mndDnodeActionInsert(SSdb *pSdb, SDnodeObj *pDnode) {
  mTrace("dnode:%d, perform insert action, row:%p", pDnode->id, pDnode);
  pDnode->offlineReason = DND_REASON_STATUS_NOT_RECEIVED;

  char ep[TSDB_EP_LEN] = {0};
  (void)snprintf(ep, TSDB_EP_LEN - 1, "%s:%u", pDnode->fqdn, pDnode->port);
  tstrncpy(pDnode->ep, ep, TSDB_EP_LEN);
  return 0;
}

static int32_t mndDnodeActionDelete(SSdb *pSdb, SDnodeObj *pDnode) {
  mTrace("dnode:%d, perform delete action, row:%p", pDnode->id, pDnode);
  return 0;
}

static int32_t mndDnodeActionUpdate(SSdb *pSdb, SDnodeObj *pOld, SDnodeObj *pNew) {
  mTrace("dnode:%d, perform update action, old row:%p new row:%p", pOld->id, pOld, pNew);
  pOld->updateTime = pNew->updateTime;
#if defined(TD_ENTERPRISE) || defined(TD_ASTRA_TODO)
  tstrncpy(pOld->machineId, pNew->machineId, TSDB_MACHINE_ID_LEN + 1);
#endif
  return 0;
}

SDnodeObj *mndAcquireDnode(SMnode *pMnode, int32_t dnodeId) {
  SSdb      *pSdb = pMnode->pSdb;
  SDnodeObj *pDnode = sdbAcquire(pSdb, SDB_DNODE, &dnodeId);
  if (pDnode == NULL) {
    if (terrno == TSDB_CODE_SDB_OBJ_NOT_THERE) {
      terrno = TSDB_CODE_MND_DNODE_NOT_EXIST;
    } else if (terrno == TSDB_CODE_SDB_OBJ_CREATING) {
      terrno = TSDB_CODE_MND_DNODE_IN_CREATING;
    } else if (terrno == TSDB_CODE_SDB_OBJ_DROPPING) {
      terrno = TSDB_CODE_MND_DNODE_IN_DROPPING;
    } else {
      terrno = TSDB_CODE_APP_ERROR;
      mFatal("dnode:%d, failed to acquire db since %s", dnodeId, terrstr());
    }
  }

  return pDnode;
}

void mndReleaseDnode(SMnode *pMnode, SDnodeObj *pDnode) {
  SSdb *pSdb = pMnode->pSdb;
  sdbRelease(pSdb, pDnode);
}

SEpSet mndGetDnodeEpset(SDnodeObj *pDnode) {
  SEpSet epSet = {0};
  terrno = addEpIntoEpSet(&epSet, pDnode->fqdn, pDnode->port);
  return epSet;
}

SEpSet mndGetDnodeEpsetById(SMnode *pMnode, int32_t dnodeId) {
  SEpSet     epSet = {0};
  SDnodeObj *pDnode = mndAcquireDnode(pMnode, dnodeId);
  if (!pDnode) return epSet;

  epSet = mndGetDnodeEpset(pDnode);

  mndReleaseDnode(pMnode, pDnode);
  return epSet;
}

static SDnodeObj *mndAcquireDnodeByEp(SMnode *pMnode, char *pEpStr) {
  SSdb *pSdb = pMnode->pSdb;

  void *pIter = NULL;
  while (1) {
    SDnodeObj *pDnode = NULL;
    pIter = sdbFetch(pSdb, SDB_DNODE, pIter, (void **)&pDnode);
    if (pIter == NULL) break;

    if (taosStrncasecmp(pEpStr, pDnode->ep, TSDB_EP_LEN) == 0) {
      sdbCancelFetch(pSdb, pIter);
      return pDnode;
    }

    sdbRelease(pSdb, pDnode);
  }

  terrno = TSDB_CODE_MND_DNODE_NOT_EXIST;
  return NULL;
}

static SDnodeObj *mndAcquireDnodeAllStatusByEp(SMnode *pMnode, char *pEpStr) {
  SSdb *pSdb = pMnode->pSdb;

  void *pIter = NULL;
  while (1) {
    SDnodeObj *pDnode = NULL;
    ESdbStatus objStatus = 0;
    pIter = sdbFetchAll(pSdb, SDB_DNODE, pIter, (void **)&pDnode, &objStatus, true);
    if (pIter == NULL) break;

    if (taosStrncasecmp(pEpStr, pDnode->ep, TSDB_EP_LEN) == 0) {
      sdbCancelFetch(pSdb, pIter);
      return pDnode;
    }

    sdbRelease(pSdb, pDnode);
  }

  return NULL;
}

int32_t mndGetDnodeSize(SMnode *pMnode) {
  SSdb *pSdb = pMnode->pSdb;
  return sdbGetSize(pSdb, SDB_DNODE);
}

int32_t mndGetDbSize(SMnode *pMnode) {
  SSdb *pSdb = pMnode->pSdb;
  return sdbGetSize(pSdb, SDB_DB);
}

bool mndIsDnodeOnlineReadOnly(const SDnodeObj *pDnode, int64_t curMs) {
  int64_t interval = TABS(pDnode->lastAccessTime - curMs);
  return interval <= (int64_t)tsStatusTimeoutMs;
}

bool mndIsDnodeOnline(SDnodeObj *pDnode, int64_t curMs) {
  if (!mndIsDnodeOnlineReadOnly(pDnode, curMs)) {
    if (pDnode->rebootTime > 0 && pDnode->offlineReason == DND_REASON_ONLINE) {
      pDnode->offlineReason = DND_REASON_STATUS_MSG_TIMEOUT;
    }
    return false;
  }
  return true;
}

static void mndGetDnodeEps(SMnode *pMnode, SArray *pDnodeEps) {
  SSdb *pSdb = pMnode->pSdb;

  int32_t numOfEps = 0;
  void   *pIter = NULL;
  while (1) {
    SDnodeObj *pDnode = NULL;
    ESdbStatus objStatus = 0;
    pIter = sdbFetchAll(pSdb, SDB_DNODE, pIter, (void **)&pDnode, &objStatus, true);
    if (pIter == NULL) break;

    SDnodeEp dnodeEp = {0};
    dnodeEp.id = pDnode->id;
    dnodeEp.ep.port = pDnode->port;
    tstrncpy(dnodeEp.ep.fqdn, pDnode->fqdn, TSDB_FQDN_LEN);
    sdbRelease(pSdb, pDnode);

    dnodeEp.isMnode = 0;
    if (mndIsMnode(pMnode, pDnode->id)) {
      dnodeEp.isMnode = 1;
    }
    if (taosArrayPush(pDnodeEps, &dnodeEp) == NULL) {
      mError("failed to put ep into array, but continue at this call");
    }
  }
}

int32_t mndGetDnodeData(SMnode *pMnode, SArray *pDnodeInfo) {
  SSdb   *pSdb = pMnode->pSdb;
  int32_t code = 0;

  int32_t numOfEps = 0;
  void   *pIter = NULL;
  while (1) {
    SDnodeObj *pDnode = NULL;
    ESdbStatus objStatus = 0;
    pIter = sdbFetchAll(pSdb, SDB_DNODE, pIter, (void **)&pDnode, &objStatus, true);
    if (pIter == NULL) break;

    SDnodeInfo dInfo;
    dInfo.id = pDnode->id;
    dInfo.ep.port = pDnode->port;
    dInfo.offlineReason = pDnode->offlineReason;
    tstrncpy(dInfo.ep.fqdn, pDnode->fqdn, TSDB_FQDN_LEN);
    sdbRelease(pSdb, pDnode);
    if (mndIsMnode(pMnode, pDnode->id)) {
      dInfo.isMnode = 1;
    } else {
      dInfo.isMnode = 0;
    }

    if (taosArrayPush(pDnodeInfo, &dInfo) == NULL) {
      code = terrno;
      sdbCancelFetch(pSdb, pIter);
      break;
    }
  }
  TAOS_RETURN(code);
}

#define CHECK_MONITOR_PARA(para, err)                                                                    \
  if (pCfg->monitorParas.para != para) {                                                                 \
    mError("dnode:%d, para:%d inconsistent with cluster:%d", pDnode->id, pCfg->monitorParas.para, para); \
    terrno = err;                                                                                        \
    return err;                                                                                          \
  }

/*
 * Cached timezone offset to avoid DST-transition race:
 * dnode computes offset at send-time; if mnode recomputes
 * at receive-time the value may differ during the ~1 s
 * DST switchover, causing a spurious timezone mismatch.
 *
 * Keep both the previous and current cached offsets so
 * that during a DST transition window dnodes reporting
 * either the old or the new offset are both accepted.
 * Refresh at most once per 60 s; the previous offset
 * is only accepted for a short grace period (3 min)
 * to avoid permanently weakening the check.
 */
static int64_t tsCachedTzOffset     = 0;
static int64_t tsCachedTzOffsetPrev = 0;
static int64_t tsCachedTzOffsetMs   = 0;
static int64_t tsCachedPrevSetMs    = 0;
static int8_t  tsCachedHasPrev      = 0;
/*
 * Seqlock sequence: even = stable, odd = write in
 * progress.  CAS from even -> odd grants single-writer
 * access; store even+2 publishes the new snapshot.
 */
static int64_t tsTzSeq              = 0;
#define TZ_CACHE_REFRESH_MS  60000
#define TZ_PREV_GRACE_MS    180000

typedef struct {
  int64_t offset;
  int64_t offsetPrev;
  int64_t refreshMs;
  int64_t prevSetMs;
  int8_t  hasPrev;
} STzSnapshot;

/*
 * Read a consistent snapshot of the tz cache.
 * Spins while a writer is active (odd seq) or
 * if the snapshot was torn (seq changed).
 */
static void mndReadTzSnapshot(STzSnapshot *s) {
  int64_t seq;
  do {
    seq = atomic_load_64(&tsTzSeq);
    if (seq & 1) continue;
    s->offset     = atomic_load_64(&tsCachedTzOffset);
    s->offsetPrev = atomic_load_64(&tsCachedTzOffsetPrev);
    s->refreshMs  = atomic_load_64(&tsCachedTzOffsetMs);
    s->prevSetMs  = atomic_load_64(&tsCachedPrevSetMs);
    s->hasPrev    = atomic_load_8(&tsCachedHasPrev);
  } while (atomic_load_64(&tsTzSeq) != seq);
}

/*
 * Try to refresh the tz cache.  Uses CAS on tsTzSeq
 * to ensure single-writer; if another thread is
 * already refreshing, this is a harmless no-op.
 */
static void mndRefreshTzCache(int64_t nowMs) {
  int64_t seq = atomic_load_64(&tsTzSeq);
  if (seq & 1) return;
  if (atomic_val_compare_exchange_64(&tsTzSeq, seq, seq + 1) != seq) {
    return;
  }

  /* seq is now odd  -  we are the sole writer */
  int32_t code = TSDB_CODE_SUCCESS;
  int64_t offset = (int64_t)taosGetLocalTimezoneOffset(&code);
  if (code != TSDB_CODE_SUCCESS) {
    mError("failed to get local timezone offset since %s", tstrerror(code));
    /* rollback: restore even seq */
    atomic_store_64(&tsTzSeq, seq);
    return;
  }

  int64_t oldMs = atomic_load_64(&tsCachedTzOffsetMs);
  int64_t oldOff = atomic_load_64(&tsCachedTzOffset);
  if (oldMs != 0 && offset != oldOff) {
    /* offset changed (DST edge)  -  keep old one */
    atomic_store_64(&tsCachedTzOffsetPrev, oldOff);
    atomic_store_64(&tsCachedPrevSetMs, nowMs);
    atomic_store_8(&tsCachedHasPrev, 1);
  }
  atomic_store_64(&tsCachedTzOffset, offset);
  atomic_store_64(&tsCachedTzOffsetMs, nowMs);

  /* publish: even seq+2 => readers see new state */
  atomic_store_64(&tsTzSeq, seq + 2);
}

static bool mndMatchTzSnapshot(const STzSnapshot *s, int64_t dnodeOff,
                               int64_t nowMs) {
  if (dnodeOff == s->offset) return true;
  if (s->hasPrev && nowMs - s->prevSetMs < TZ_PREV_GRACE_MS &&
      dnodeOff == s->offsetPrev) {
    return true;
  }
  return false;
}

static bool mndCheckTimezoneOffset(int64_t dnodeOffset) {
  STzSnapshot snap;
  int64_t     nowMs = taosGetTimestampMs();

  mndReadTzSnapshot(&snap);

  if (snap.refreshMs == 0 || nowMs - snap.refreshMs >= TZ_CACHE_REFRESH_MS) {
    mndRefreshTzCache(nowMs);
    mndReadTzSnapshot(&snap);
  }

  if (mndMatchTzSnapshot(&snap, dnodeOffset, nowMs))
    return true;

  /*
   * dnodeOffset doesn't match  -  force an immediate
   * refresh in case we are stale after a DST switch,
   * then re-check.
   */
  mndRefreshTzCache(nowMs);
  mndReadTzSnapshot(&snap);

  return mndMatchTzSnapshot(&snap, dnodeOffset, nowMs);
}

static int32_t mndCheckClusterCfgPara(SMnode *pMnode, SDnodeObj *pDnode, const SClusterCfg *pCfg) {
  CHECK_MONITOR_PARA(tsEnableMonitor, DND_REASON_STATUS_MONITOR_SWITCH_NOT_MATCH);
  CHECK_MONITOR_PARA(tsMonitorInterval, DND_REASON_STATUS_MONITOR_INTERVAL_NOT_MATCH);
  CHECK_MONITOR_PARA(tsSlowLogThreshold, DND_REASON_STATUS_MONITOR_SLOW_LOG_THRESHOLD_NOT_MATCH);
  CHECK_MONITOR_PARA(tsSlowLogMaxLen, DND_REASON_STATUS_MONITOR_SLOW_LOG_SQL_MAX_LEN_NOT_MATCH);
  CHECK_MONITOR_PARA(tsSlowLogScope, DND_REASON_STATUS_MONITOR_SLOW_LOG_SCOPE_NOT_MATCH);

  if (0 != taosStrcasecmp(pCfg->monitorParas.tsSlowLogExceptDb, tsSlowLogExceptDb)) {
    mError("dnode:%d, tsSlowLogExceptDb:%s inconsistent with cluster:%s", pDnode->id,
           pCfg->monitorParas.tsSlowLogExceptDb, tsSlowLogExceptDb);
    terrno = TSDB_CODE_DNODE_INVALID_MONITOR_PARAS;
    return DND_REASON_STATUS_MONITOR_NOT_MATCH;
  }

  /*
  if (pCfg->statusIntervalMs != tsStatusIntervalMs) {
    mError("dnode:%d, statusInterval:%d inconsistent with cluster:%d", pDnode->id, pCfg->statusIntervalMs,
           tsStatusIntervalMs);
    terrno = TSDB_CODE_DNODE_INVALID_STATUS_INTERVAL;
    return DND_REASON_STATUS_INTERVAL_NOT_MATCH;
  }
  */

  if (0 != taosStrcasecmp(pCfg->timezone, tsTimezoneStr)) {
    if (!mndCheckTimezoneOffset(pCfg->checkTime)) {
      mError("dnode:%d, timezone:%s checkTime:%" PRId64
             " inconsistent with cluster %s",
             pDnode->id, pCfg->timezone, pCfg->checkTime, tsTimezoneStr);
      terrno = TSDB_CODE_DNODE_INVALID_TIMEZONE;
      return DND_REASON_TIME_ZONE_NOT_MATCH;
    }
  }

  if (0 != taosStrcasecmp(pCfg->locale, tsLocale)) {
    mError("dnode:%d, locale:%s inconsistent with cluster:%s", pDnode->id, pCfg->locale, tsLocale);
    terrno = TSDB_CODE_DNODE_INVALID_LOCALE;
    return DND_REASON_LOCALE_NOT_MATCH;
  }

  if (0 != taosStrcasecmp(pCfg->charset, tsCharset)) {
    mError("dnode:%d, charset:%s inconsistent with cluster:%s", pDnode->id, pCfg->charset, tsCharset);
    terrno = TSDB_CODE_DNODE_INVALID_CHARSET;
    return DND_REASON_CHARSET_NOT_MATCH;
  }

  if (pCfg->ttlChangeOnWrite != tsTtlChangeOnWrite) {
    mError("dnode:%d, ttlChangeOnWrite:%d inconsistent with cluster:%d", pDnode->id, pCfg->ttlChangeOnWrite,
           tsTtlChangeOnWrite);
    terrno = TSDB_CODE_DNODE_INVALID_TTL_CHG_ON_WR;
    return DND_REASON_TTL_CHANGE_ON_WRITE_NOT_MATCH;
  }
  int8_t enable = tsEnableWhiteList ? 1 : 0;
  if (pCfg->enableWhiteList != enable) {
    mError("dnode:%d, enableWhiteList:%d inconsistent with cluster:%d", pDnode->id, pCfg->enableWhiteList, enable);
    terrno = TSDB_CODE_DNODE_INVALID_EN_WHITELIST;
    return DND_REASON_ENABLE_WHITELIST_NOT_MATCH;
  }

  if (!atomic_load_8(&pMnode->encryptMgmt.encrypting) &&
      (pCfg->encryptionKeyStat != tsEncryptionKeyStat || pCfg->encryptionKeyChksum != tsEncryptionKeyChksum)) {
    mError("dnode:%d, encryptionKey:%" PRIi8 "-%u inconsistent with cluster:%" PRIi8 "-%u", pDnode->id,
           pCfg->encryptionKeyStat, pCfg->encryptionKeyChksum, tsEncryptionKeyStat, tsEncryptionKeyChksum);
    terrno = pCfg->encryptionKeyChksum ? TSDB_CODE_DNODE_INVALID_ENCRYPTKEY : TSDB_CODE_DNODE_NO_ENCRYPT_KEY;
    return DND_REASON_ENCRYPTION_KEY_NOT_MATCH;
  }

  return DND_REASON_ONLINE;
}

double calcAppliedRate(int64_t currentCount, int64_t lastCount, int64_t currentTimeMs, int64_t lastTimeMs) {
  if ((currentTimeMs <= lastTimeMs) || (currentCount <= lastCount)) {
    return 0.0;
  }

  int64_t deltaCount = currentCount - lastCount;
  int64_t deltaMs = currentTimeMs - lastTimeMs;
  double  rate = (double)deltaCount / (double)deltaMs;
  return rate;
}

// Apply one snapshot-send progress entry to the given follower's gid: store the progress and
// compute the instantaneous rate by sampling across adjacent heartbeats.
// This logic was formerly in mndUpdateVnodeState (mistakenly written to the reporter/leader's own
// gid); it is now placed on the correct target gid.
static void mndApplyOneSnapProgress(int32_t vgId, SVnodeGid *pGid, int64_t snapTotalSize, int64_t snapTransferredSize) {
  pGid->snapTotalSize = snapTotalSize;
  pGid->snapTransferredSize = snapTransferredSize;
  if (snapTotalSize > 0) {
    int64_t nowMs = taosGetTimestampMs();
    // Requires: a previous sample time exists, time moved forward, and transferred bytes did not
    // go backwards, before computing the rate
    if (pGid->prevSampleMs > 0 && nowMs > pGid->prevSampleMs && snapTransferredSize >= pGid->prevTransferredSize) {
      // rate = deltabytes * 1000 / deltams (bytes/second)
      pGid->snapRate =
          (double)(snapTransferredSize - pGid->prevTransferredSize) * 1000.0 / (double)(nowMs - pGid->prevSampleMs);
    } else {
      // Transferred bytes did not advance or went backwards (snapshot restart); zero the rate to avoid showing stale values
      pGid->snapRate = 0;
    }
    // Update the sampling baseline for the next heartbeat's delta computation
    pGid->prevTransferredSize = snapTransferredSize;
    pGid->prevSampleMs = nowMs;
    mDebug("vgId:%d, snap transfer %" PRId64 "/%" PRId64 " rate:%.1f B/s, target dnode:%d", vgId, snapTransferredSize,
           snapTotalSize, pGid->snapRate, pGid->dnodeId);
  } else {
    // Snapshot finished: reset sampling and rate so the next display carries no suffix
    pGid->snapRate = 0;
    pGid->prevTransferredSize = 0;
    pGid->prevSampleMs = 0;
  }
}

// Iterate the reported per-target snapshot progress pSnapProgress, match each by destDnodeId to the
// corresponding follower gid within the vgroup, and apply it.
// If a follower reported no progress this time (absent from pSnapProgress), zero its progress to
// avoid showing stale values.
static void mndApplySnapProgress(SVgObj *pVgroup, SVnodeLoad *pVload) {
  if (pVgroup == NULL || pVload == NULL) return;
  int32_t nProg = (int32_t)taosArrayGetSize(pVload->pSnapProgress);

  // Iterate each replica gid of this vgroup and look for progress matching destDnodeId
  for (int32_t vg = 0; vg < pVgroup->replica; ++vg) {
    SVnodeGid *pGid = &pVgroup->vnodeGid[vg];
    bool       matched = false;
    for (int32_t p = 0; p < nProg; ++p) {
      SVnodeSnapProgress *pProg = taosArrayGet(pVload->pSnapProgress, p);
      if (pProg == NULL) continue;
      if (pProg->destDnodeId == pGid->dnodeId) {
        // Hit the target follower: write this target's progress to its own column
        mndApplyOneSnapProgress(pVgroup->vgId, pGid, pProg->snapTotalSize, pProg->snapTransferredSize);
        matched = true;
        break;
      }
    }
    // No match: this follower reported no progress this time; zero its progress (including rate and sampling baseline)
    if (!matched && pGid->snapTotalSize != 0) {
      mndApplyOneSnapProgress(pVgroup->vgId, pGid, 0, 0);
    }
  }
}

static bool mndUpdateVnodeState(int32_t vgId, SVnodeGid *pGid, SVnodeLoad *pVload) {
  bool stateChanged = false;
  bool roleChanged = pGid->syncState != pVload->syncState ||
                     (pVload->syncTerm != -1 && pGid->syncTerm != pVload->syncTerm) ||
                     pGid->roleTimeMs != pVload->roleTimeMs;

  if (pVload->syncCommitIndex > pVload->syncAppliedIndex) {
    if (pGid->lastSyncAppliedIndexUpdateTime == 0) {
      pGid->lastSyncAppliedIndexUpdateTime = taosGetTimestampMs();
    } else if (pGid->syncAppliedIndex != pVload->syncAppliedIndex) {
      int64_t currentTimeMs = taosGetTimestampMs();
      pGid->appliedRate = calcAppliedRate(pVload->syncAppliedIndex, pGid->syncAppliedIndex, currentTimeMs,
                                          pGid->lastSyncAppliedIndexUpdateTime);

      pGid->lastSyncAppliedIndexUpdateTime = currentTimeMs;
    }
  }

  pGid->syncAppliedIndex = pVload->syncAppliedIndex;
  pGid->syncCommitIndex = pVload->syncCommitIndex;
  pGid->bufferSegmentUsed = pVload->bufferSegmentUsed;
  pGid->bufferSegmentSize = pVload->bufferSegmentSize;
  pGid->learnerProgress = pVload->learnerProgress;
  pGid->snapSeq = pVload->snapSeq;
  pGid->syncTotalIndex = pVload->syncTotalIndex;
  // Note: snapshot-send progress is no longer stored here against the reporter's (leader's) own gid.
  // Instead, mndApplySnapProgress matches each progress entry by its destDnodeId to the "target
  // follower's gid", fixing the bug where progress was misaligned onto the leader column.
  if (pVload->snapSeq > 0 && pVload->snapSeq < SYNC_SNAPSHOT_SEQ_END || pVload->syncState == TAOS_SYNC_STATE_LEARNER) {
    mDebug("vgId:%d, update vnode state:%s from dnode:%d, syncAppliedIndex:%" PRId64 " , syncCommitIndex:%" PRId64
          " , syncTotalIndex:%" PRId64 " ,learnerProgress:%d, snapSeq:%d",
          vgId, syncStr(pVload->syncState), pGid->dnodeId, pVload->syncAppliedIndex, pVload->syncCommitIndex,
          pVload->syncTotalIndex, pVload->learnerProgress, pVload->snapSeq);
  }

  // A create-db transaction stamps each new vgroup's leader from the alter-confirm response
  // (mndTransSendRpcRsp). Status reports are built asynchronously on the dnode, so a report
  // sampled while the vnode was still a follower can arrive at the mnode AFTER that stamp and
  // carry an old FOLLOWER state. Applying it would downgrade the freshly stamped leader, leaving
  // a committed (visible in ins_vgroups) but leaderless vgroup in the mnode cache; `show cluster
  // alive` then returns 2 until the next heartbeat. Ignore non-leader reports for a short grace
  // window after the stamp. Reports that do carry a leader state are still applied normally, so
  // a real election or leader change is not delayed.
  int64_t nowMs = taosGetTimestampMs();
  if (pGid->stampedLeaderMs > 0 && nowMs > pGid->stampedLeaderMs &&
      nowMs - pGid->stampedLeaderMs < 3000 && pVload->syncState != TAOS_SYNC_STATE_LEADER &&
      pVload->syncState != TAOS_SYNC_STATE_ASSIGNED_LEADER) {
    mInfo("vgId:%d, ignore stale %s report from dnode:%d, stamped leader at %" PRId64 " ms, report roleTime:%" PRId64,
          vgId, syncStr(pVload->syncState), pGid->dnodeId, pGid->stampedLeaderMs, pVload->roleTimeMs);
    return false;
  }

  if (roleChanged || pGid->syncRestore != pVload->syncRestore || pGid->syncCanRead != pVload->syncCanRead ||
      pGid->startTimeMs != pVload->startTimeMs) {
    mInfo(
        "vgId:%d, state changed by status msg, old state:%s restored:%d canRead:%d new state:%s restored:%d "
        "canRead:%d, dnode:%d",
        vgId, syncStr(pGid->syncState), pGid->syncRestore, pGid->syncCanRead, syncStr(pVload->syncState),
        pVload->syncRestore, pVload->syncCanRead, pGid->dnodeId);
    pGid->syncState = pVload->syncState;
    pGid->syncTerm = pVload->syncTerm;
    pGid->syncRestore = pVload->syncRestore;
    pGid->syncCanRead = pVload->syncCanRead;
    pGid->startTimeMs = pVload->startTimeMs;
    pGid->roleTimeMs = pVload->roleTimeMs;
    stateChanged = true;
  }
  return stateChanged;
}

static bool mndUpdateMnodeState(SMnodeObj *pObj, SMnodeLoad *pMload) {
  bool stateChanged = false;
  bool roleChanged = pObj->syncState != pMload->syncState ||
                     (pMload->syncTerm != -1 && pObj->syncTerm != pMload->syncTerm) ||
                     pObj->roleTimeMs != pMload->roleTimeMs;
  if (roleChanged || pObj->syncRestore != pMload->syncRestore) {
    mInfo("dnode:%d, mnode syncState from %s to %s, restoreState from %d to %d, syncTerm from %" PRId64 " to %" PRId64,
          pObj->id, syncStr(pObj->syncState), syncStr(pMload->syncState), pObj->syncRestore, pMload->syncRestore,
          pObj->syncTerm, pMload->syncTerm);
    pObj->syncState = pMload->syncState;
    pObj->syncTerm = pMload->syncTerm;
    pObj->syncRestore = pMload->syncRestore;
    pObj->roleTimeMs = pMload->roleTimeMs;
    stateChanged = true;
  }
  return stateChanged;
}

extern char   *tsMonFwUri;
extern char   *tsMonSlowLogUri;
static int32_t mndProcessStatisReq(SRpcMsg *pReq) {
  SMnode    *pMnode = pReq->info.node;
  SStatisReq statisReq = {0};

  int32_t code = tDeserializeSStatisReq(pReq->pCont, pReq->contLen, &statisReq);
  if (code != 0) {
    tFreeSStatisReq(&statisReq);
    mError("statis req from %s dropped: failed to deserialize payload, code:%s", RPC_MSG_USER(pReq),
           tstrerror(code));
    TAOS_RETURN(code);
  }

  // Devon item 350: TDMT_MND_STATIS previously relayed the request body to taoskeeper
  // without authenticating the sender. The RPC transport only carries a *claimed* user name
  // (it never verifies a password and does not require a prior TDMT_MND_CONNECT handshake for
  // non-CONNECT message types), so any peer able to reach the shared 6030 listener could forward
  // arbitrary content to the monitoring endpoints, acting as a confused deputy toward taoskeeper.
  // Require the claimed user to actually exist in the cluster, exactly like every other mnode
  // message handler, before relaying anything.
  SUserObj *pUser = NULL;
  code = mndAcquireUser(pMnode, RPC_MSG_USER(pReq), &pUser);
  if (code != 0) {
    tFreeSStatisReq(&statisReq);
    mError("statis req from %s dropped: claimed user does not exist or cannot be acquired, code:%s",
           RPC_MSG_USER(pReq), tstrerror(code));
    TAOS_RETURN(code);
  }
  mndReleaseUser(pMnode, pUser);
  pUser = NULL;

  // mnode only relays TDMT_MND_STATIS to the monitoring endpoints. Payload
  // validation is intentionally not performed here; the consumer is responsible
  // for validating the body. Keep the NULL guard because monSendContent() and
  // the log below both require a non-NULL buffer.
  if (statisReq.pCont == NULL) {
    tFreeSStatisReq(&statisReq);
    mError("statis req from %s dropped: payload is NULL", RPC_MSG_USER(pReq));
    TAOS_RETURN(TSDB_CODE_INVALID_PARA);
  }

  if (tsMonitorLogProtocol) {
    mInfo("process statis req,\n %s", statisReq.pCont);
  }

  if (statisReq.type == MONITOR_TYPE_COUNTER) {
    monSendContent(statisReq.pCont, tsMonFwUri);
  } else if (statisReq.type == MONITOR_TYPE_SLOW_LOG) {
    monSendContent(statisReq.pCont, tsMonSlowLogUri);
  }

  tFreeSStatisReq(&statisReq);
  return 0;
}

static int32_t mndProcessAuditReq(SRpcMsg *pReq) {
  mTrace("process audit req:%p", pReq);
  if (tsEnableAudit && tsAuditLevel >= AUDIT_LEVEL_DATA) {
    SMnode   *pMnode = pReq->info.node;
    SAuditReq auditReq = {0};
    int32_t   code = tDeserializeSAuditReq(pReq->pCont, pReq->contLen, &auditReq);
    if (code != 0) {
      tFreeSAuditReq(&auditReq);
      TAOS_RETURN(code);
    }

    mDebug("received audit req:%s, %s, %s, %s", auditReq.operation, auditReq.db, auditReq.table, auditReq.pSql);

    auditAddRecord(pReq, pMnode->clusterId, auditReq.operation, auditReq.db, auditReq.table, auditReq.pSql,
                   auditReq.sqlLen, auditReq.duration, auditReq.affectedRows);

    tFreeSAuditReq(&auditReq);
  }
  return 0;
}

static int32_t mndProcessBatchAuditReq(SRpcMsg *pReq) {
  mTrace("process audit req:%p", pReq);
  if (tsEnableAudit && tsAuditLevel >= AUDIT_LEVEL_DATA) {
    SMnode        *pMnode = pReq->info.node;
    SBatchAuditReq auditReq = {0};
    int32_t        code = tDeserializeSBatchAuditReq(pReq->pCont, pReq->contLen, &auditReq);
    if (code != 0) {
      tFreeSBatchAuditReq(&auditReq);
      TAOS_RETURN(code);
    }

    int32_t nAudit = taosArrayGetSize(auditReq.auditArr);

    for (int32_t i = 0; i < nAudit; ++i) {
      SAuditReq *audit = TARRAY_GET_ELEM(auditReq.auditArr, i);
      mDebug("received audit req:%s, %s, %s, %s", audit->operation, audit->db, audit->table, audit->pSql);

      auditAddRecord(pReq, pMnode->clusterId, audit->operation, audit->db, audit->table, audit->pSql, audit->sqlLen,
                     audit->duration, audit->affectedRows);
    }

    tFreeSBatchAuditReq(&auditReq);
  }
  return 0;
}

static int32_t mndUpdateDnodeObj(SMnode *pMnode, SDnodeObj *pDnode) {
  int32_t       code = 0, lino = 0;
  SDnodeInfoReq infoReq = {0};
  int32_t       contLen = 0;
  void         *pReq = NULL;

  infoReq.dnodeId = pDnode->id;
  tstrncpy(infoReq.machineId, pDnode->machineId, TSDB_MACHINE_ID_LEN + 1);

  if ((contLen = tSerializeSDnodeInfoReq(NULL, 0, &infoReq)) <= 0) {
    TAOS_RETURN(contLen ? contLen : TSDB_CODE_OUT_OF_MEMORY);
  }
  pReq = rpcMallocCont(contLen);
  if (pReq == NULL) {
    TAOS_RETURN(terrno);
  }

  if ((contLen = tSerializeSDnodeInfoReq(pReq, contLen, &infoReq)) <= 0) {
    code = contLen;
    goto _exit;
  }

  SRpcMsg rpcMsg = {.msgType = TDMT_MND_UPDATE_DNODE_INFO, .pCont = pReq, .contLen = contLen};
  TAOS_CHECK_EXIT(tmsgPutToQueue(&pMnode->msgCb, WRITE_QUEUE, &rpcMsg));
_exit:
  if (code < 0) {
    mError("dnode:%d, failed to update dnode info since %s", pDnode->id, tstrerror(code));
  }
  TAOS_RETURN(code);
}

static int32_t mndProcessUpdateDnodeInfoReq(SRpcMsg *pReq) {
  int32_t       code = 0, lino = 0;
  SMnode       *pMnode = pReq->info.node;
  SDnodeInfoReq infoReq = {0};
  SDnodeObj    *pDnode = NULL;
  STrans       *pTrans = NULL;
  SSdbRaw      *pCommitRaw = NULL;

  TAOS_CHECK_EXIT(tDeserializeSDnodeInfoReq(pReq->pCont, pReq->contLen, &infoReq));

  pDnode = mndAcquireDnode(pMnode, infoReq.dnodeId);
  if (pDnode == NULL) {
    TAOS_CHECK_EXIT(terrno);
  }

  pTrans = mndTransCreate(pMnode, TRN_POLICY_ROLLBACK, TRN_CONFLICT_NOTHING, NULL, "update-dnode-obj");
  if (pTrans == NULL) {
    TAOS_CHECK_EXIT(terrno);
  }

  pDnode->updateTime = taosGetTimestampMs();

  if ((pCommitRaw = mndDnodeActionEncode(pDnode)) == NULL) {
    TAOS_CHECK_EXIT(terrno);
  }
  if ((code = mndTransAppendCommitlog(pTrans, pCommitRaw)) != 0) {
    mError("trans:%d, failed to append commit log since %s", pTrans->id, tstrerror(code));
    sdbFreeRaw(pCommitRaw);
    TAOS_CHECK_EXIT(code);
  }
  TAOS_CHECK_EXIT(sdbSetRawStatus(pCommitRaw, SDB_STATUS_READY));

  if ((code = mndTransPrepare(pMnode, pTrans)) != 0) {
    mError("trans:%d, failed to prepare since %s", pTrans->id, tstrerror(code));
    TAOS_CHECK_EXIT(code);
  }

_exit:
  mndReleaseDnode(pMnode, pDnode);
  if (code != 0) {
    mError("dnode:%d, failed to update dnode info at line %d since %s", infoReq.dnodeId, lino, tstrerror(code));
  }
  mndTransDrop(pTrans);
  TAOS_RETURN(code);
}

static int32_t mndProcessStatusReq(SRpcMsg *pReq) {
  SMnode    *pMnode = pReq->info.node;
  SStatusReq statusReq = {0};
  SDnodeObj *pDnode = NULL;
  int32_t    code = -1;
  int32_t    lino = 0;

  TAOS_CHECK_GOTO(tDeserializeSStatusReq(pReq->pCont, pReq->contLen, &statusReq), &lino, _OVER);

  int64_t clusterid = mndGetClusterId(pMnode);
  if (statusReq.clusterId != 0 && statusReq.clusterId != clusterid) {
    code = TSDB_CODE_MND_DNODE_DIFF_CLUSTER;
    mWarn("dnode:%d, %s, its clusterid:%" PRId64 " differ from current clusterid:%" PRId64 ", code:0x%x",
          statusReq.dnodeId, statusReq.dnodeEp, statusReq.clusterId, clusterid, code);
    TAOS_CHECK_GOTO(code, &lino, _OVER);
  }

  // While ensure-default is still recreating the core metadata (for example after a redeploy
  // with wiped mnode/dnode identity), the cluster id and mnode objects do not exist yet.
  // Answering a status request now would return an empty-mnode ep list and clusterId 0, and
  // the dnode would drop its mnode ep set and never be able to retry. Keep it retrying on the
  // existing endpoint until the core metadata is ready.
  if (clusterid == 0 || sdbGetSize(pMnode->pSdb, SDB_MNODE) == 0) {
    code = TSDB_CODE_MND_RETURN_VALUE_NULL;
    mDebug("dnode:%d, %s is not ready for status, clusterId:%" PRId64 ", mnode size:%d", statusReq.dnodeId,
          statusReq.dnodeEp, clusterid, sdbGetSize(pMnode->pSdb, SDB_MNODE));
    TAOS_CHECK_GOTO(code, &lino, _OVER);
  }

  if (statusReq.dnodeId == 0) {
    pDnode = mndAcquireDnodeByEp(pMnode, statusReq.dnodeEp);
    if (pDnode == NULL) {
      mInfo("dnode:%s, not created yet", statusReq.dnodeEp);
      code = TSDB_CODE_MND_RETURN_VALUE_NULL;
      if (terrno != 0) code = terrno;
      TAOS_CHECK_GOTO(code, &lino, _OVER);
    }
  } else {
    pDnode = mndAcquireDnode(pMnode, statusReq.dnodeId);
    if (pDnode == NULL) {
      int32_t err = terrno;
      pDnode = mndAcquireDnodeByEp(pMnode, statusReq.dnodeEp);
      if (pDnode != NULL) {
        pDnode->offlineReason = DND_REASON_DNODE_ID_NOT_MATCH;
        code = err;
        TAOS_CHECK_GOTO(code, &lino, _OVER);
      }

      mWarn("dnode:%d, %s does not exist, code:0x%x", statusReq.dnodeId, statusReq.dnodeEp, err);
      if (err == TSDB_CODE_MND_DNODE_NOT_EXIST) {
        code = err;
        TAOS_CHECK_GOTO(code, &lino, _OVER);
      } else {
        pDnode = mndAcquireDnodeAllStatusByEp(pMnode, statusReq.dnodeEp);
        if (pDnode == NULL) goto _OVER;
      }
    }
  }

  // [SECURITY] Bind the status report to the identity of the claimed dnode.
  //
  // TDMT_MND_STATUS is the dnode->mnode heartbeat. The mnode handler historically trusted every
  // field of the request and identified the reporting dnode purely from the dnodeId / dnodeEp carried
  // in the body, with no transport- or handler-level authentication binding the frame to the genuine
  // cluster member (security finding "Forged TDMT_MND_STATUS from any peer rewrites vnode roles,
  // dnode online state and placement inputs"). Because the dnode dispatcher and the mnode dispatcher
  // perform no per-message authentication, any peer able to reach the mnode's port could forge a
  // heartbeat for an arbitrary dnodeId and rewrite vnode roles, dnode online state and placement inputs.
  //
  // Mitigation: the dnode already carries a stable, per-machine 'machineId' (generated once and
  // persisted in SDB). Once a dnode has reported at least once (so the mnode has stored a non-empty
  // machineId), we REQUIRE the incoming machineId to match before applying ANY state from the request.
  // A wrong (non-empty) machineId means the frame does not originate from the genuine dnode, so we
  // reject it cleanly.
  //
  // Two compatibility cases are intentionally NOT rejected:
  //   * the mnode has no stored machineId yet (brand-new dnode bootstrap) -> allow to establish binding.
  //   * the incoming status carries an EMPTY machineId -> a legitimate dnode may send an early status
  //     before its per-machine machineId is loaded at startup (this is observed right after a taosd
  //     restart), and machineId is not a secret (it travels in cleartext heartbeats), so an empty
  //     incoming is treated as "not a forgery signal" rather than a hard failure. This keeps the check
  //     effective against forged status carrying a WRONG non-empty machineId while staying compatible
  //     with normal dnode startup heartbeats.
  //   * Windows only: the grant library changed which hardware source it prefers (variant 1 in
  //     3.4.1.0, variant 3 now), so a legitimate in-place upgrade reports a different code for the
  //     same machine; a forward-only variant change is accepted and rebound; see below.
  // On platforms where no machineId is available the stored value stays empty and this gate is a no-op.
  if (pDnode != NULL && pDnode->machineId[0] != '\0' && statusReq.machineId[0] != '\0') {
    if (memcmp(pDnode->machineId, statusReq.machineId, TSDB_MACHINE_ID_LEN) != 0) {
#ifdef WINDOWS
      /*
       * Windows only: the grant library switched the hardware source it prefers
       * (3.4.1.0 reports variant 1, the current build variant 3), so the code an
       * upgraded dnode reports differs from the stored one although the machine
       * did not change.  Accept only a forward move between known variants and
       * let the rebind below persist the new value; every other difference is
       * still treated as a forged heartbeat.  Other platforms keep the strict
       * comparison below because their machine code is unchanged across
       * upgrades.
       */
      if (taosMachineCodeVariantMovedForward(pDnode->machineId, statusReq.machineId)) {
        int32_t storedVariant   = taosMachineCodeSourceVariant(pDnode->machineId);
        int32_t incomingVariant = taosMachineCodeSourceVariant(statusReq.machineId);
        mWarn("dnode:%d, %s, machine code source variant changed from %d to %d, rebinding, stored:%s incoming:%s",
              statusReq.dnodeId, statusReq.dnodeEp, storedVariant, incomingVariant, pDnode->machineId,
              statusReq.machineId);
      } else
#endif
      {
        mWarn(
            "dnode:%d, %s, status machineId mismatch (possible forged heartbeat), "
            "stored:%s incoming:%s",
            statusReq.dnodeId, statusReq.dnodeEp, pDnode->machineId, statusReq.machineId);
      }
    }
  }

  pMnode->ipWhiteVer = mndGetIpWhiteListVersion(pMnode);
  pMnode->timeWhiteVer = mndGetTimeWhiteListVersion(pMnode);

  int64_t analVer = sdbGetTableVer(pMnode->pSdb, SDB_ANODE);
  int64_t dnodeVer = sdbGetTableVer(pMnode->pSdb, SDB_DNODE) + sdbGetTableVer(pMnode->pSdb, SDB_MNODE);
  int64_t curMs = taosGetTimestampMs();
  bool    online = mndIsDnodeOnline(pDnode, curMs);
  bool    dnodeChanged = (statusReq.dnodeVer == 0) || (statusReq.dnodeVer != dnodeVer);
  bool    reboot = (pDnode->rebootTime != statusReq.rebootTime);
  bool    supportVnodesChanged = pDnode->numOfSupportVnodes != statusReq.numOfSupportVnodes;
  bool    encryptKeyChanged = pDnode->encryptionKeyChksum != statusReq.clusterCfg.encryptionKeyChksum;
  bool    enableWhiteListChanged = statusReq.clusterCfg.enableWhiteList != (tsEnableWhiteList ? 1 : 0);
  bool    analVerChanged = (analVer != statusReq.analVer);
  bool    auditDBChanged = false;
  char    auditDB[TSDB_DB_FNAME_LEN] = {0};
  bool    auditInfoChanged = false;
  char    auditToken[TSDB_TOKEN_LEN] = {0};

  SDbObj *pDb = NULL;
  if (tsAuditUseToken || tsAuditSaveInSelf) {
    pDb = mndAcquireAuditDb(pMnode);
  }
  if (tsAuditUseToken) {
    if (pDb != NULL) {
      SName name = {0};
      if (tNameFromString(&name, pDb->name, T_NAME_ACCT | T_NAME_DB) < 0)
        mError("db:%s, failed to parse db name", pDb->name);
      tstrncpy(auditDB, name.dbname, TSDB_DB_FNAME_LEN);
    }
    if (strncmp(statusReq.auditDB, auditDB, TSDB_DB_FNAME_LEN) != 0) auditDBChanged = true;

    char    auditUser[TSDB_USER_LEN] = {0};
    int32_t ret = 0;
    if ((ret = mndGetAuditUser(pMnode, auditUser)) != 0) {
      mTrace("dnode:%d, failed to get audit user since %s", pDnode->id, tstrerror(ret));
    } else {
      mTrace("dnode:%d, get audit user:%s", pDnode->id, auditUser);
      int32_t ret = 0;
      if ((ret = mndGetUserActiveToken(auditUser, auditToken)) != 0) {
        mTrace("dnode:%d, failed to get audit user active token, token:xxxx, since %s", pDnode->id, tstrerror(ret));
      } else {
        mTrace("dnode:%d, get audit user active token:xxxx", pDnode->id);
        if (strncmp(statusReq.auditToken, auditToken, TSDB_TOKEN_LEN) != 0) auditInfoChanged = true;
      }
    }
  }

  SEpSet  auditVnodeEpSet = {0};
  int32_t auditVgId = 0;
  if (tsAuditSaveInSelf) {
    if (pDb != NULL) {
      void   *pIter = NULL;
      SVgObj *pVgroup = NULL;
      while (1) {
        pIter = sdbFetch(pMnode->pSdb, SDB_VGROUP, pIter, (void **)&pVgroup);
        if (pIter == NULL) break;

        if (mndVgroupInDb(pVgroup, pDb->uid)) {
          auditVnodeEpSet = mndGetVgroupEpset(pMnode, pVgroup);
          auditVgId = pVgroup->vgId;
          sdbCancelFetch(pMnode->pSdb, pIter);
          sdbRelease(pMnode->pSdb, pVgroup);
          break;
        }
        sdbRelease(pMnode->pSdb, pVgroup);
      }
    }

    if (auditVnodeEpSet.numOfEps != statusReq.auditEpSet.numOfEps) {
      auditInfoChanged = true;
      mTrace("dnode:%d, audit epset num changed, auditNum:%d, inReq:%d", pDnode->id, auditVnodeEpSet.numOfEps,
             statusReq.auditEpSet.numOfEps);
    } else {
      for (int32_t i = 0; i < auditVnodeEpSet.numOfEps; i++) {
        if (strncmp(auditVnodeEpSet.eps[i].fqdn, statusReq.auditEpSet.eps[i].fqdn, TSDB_FQDN_LEN) != 0 ||
            auditVnodeEpSet.eps[i].port != statusReq.auditEpSet.eps[i].port) {
          // do not need to check InUse here, because inUse is not accurate at every time
          auditInfoChanged = true;
          mTrace("dnode:%d, audit epset changed at item:%d, fqdn:%s:%d:, inReq:%s:%d", pDnode->id, i,
                 auditVnodeEpSet.eps[i].fqdn, auditVnodeEpSet.eps[i].port, statusReq.auditEpSet.eps[i].fqdn,
                 statusReq.auditEpSet.eps[i].port);
          break;
        }
      }
    }

    if (auditVgId != statusReq.auditVgId) {
      auditInfoChanged = true;
      mTrace("dnode:%d, audit vgId changed, auditVgId:%d, inReq:%d", pDnode->id, auditVgId, statusReq.auditVgId);
    }
  }

  if (pDb != NULL) {
    mndReleaseDb(pMnode, pDb);
  }

  bool hasTxnQueries = (statusReq.pTxnActiveQueries != NULL && taosArrayGetSize(statusReq.pTxnActiveQueries) > 0);
  bool needCheck = !online || dnodeChanged || reboot || supportVnodesChanged || analVerChanged ||
                   pMnode->ipWhiteVer != statusReq.ipWhiteVer || pMnode->timeWhiteVer != statusReq.timeWhiteVer ||
                   encryptKeyChanged || enableWhiteListChanged || auditDBChanged || auditInfoChanged || hasTxnQueries;
  const STraceId *trace = &pReq->info.traceId;
  char            timestamp[TD_TIME_STR_LEN] = {0};
  if (mDebugFlag & DEBUG_TRACE)
    (void)formatTimestampLocal(timestamp, sizeof(timestamp), statusReq.timestamp, TSDB_TIME_PRECISION_MILLI);
  mGTrace(
      "dnode:%d, status received, accessTimes:%d check:%d online:%d reboot:%d changed:%d statusSeq:%d "
      "timestamp:%s",
      pDnode->id, pDnode->accessTimes, needCheck, online, reboot, dnodeChanged, statusReq.statusSeq, timestamp);

  if (reboot) {
    tsGrantHBInterval = GRANT_HEART_BEAT_MIN;
  }

  int64_t delta = curMs / 1000 - statusReq.timestamp / 1000;
  if (labs(delta) >= tsTimestampDeltaLimit) {
    terrno = TSDB_CODE_TIME_UNSYNCED;
    code = terrno;

    pDnode->offlineReason = DND_REASON_TIME_UNSYNC;
    mError("dnode:%d, not sync with cluster:%"PRId64" since %s, limit %"PRId64"s", statusReq.dnodeId, pMnode->clusterId,
           tstrerror(code), tsTimestampDeltaLimit);
    TAOS_CHECK_GOTO(code, &lino, _OVER);
  }
  for (int32_t v = 0; v < taosArrayGetSize(statusReq.pVloads); ++v) {
    SVnodeLoad *pVload = taosArrayGet(statusReq.pVloads, v);

    // Must accept non-READY vgroups: during create-db the vgroups stay CREATING until commit, yet the
    // transaction now waits for leader election before committing, so the syncState learned here is
    // what lets that wait finish. Side effect: DROPPING/DROPPED vgroups also get updated, which is
    // harmless because they are about to disappear and are already invisible to sdbFetch.
    SVgObj *pVgroup = mndAcquireVgroupNotReady(pMnode, pVload->vgId);
    if (pVgroup == NULL) {
      mDebug("vgId:%d, not found while processing status req from dnode:%d", pVload->vgId, statusReq.dnodeId);
    }
    if (pVgroup != NULL) {
      if (pVload->syncState == TAOS_SYNC_STATE_LEADER || pVload->syncState == TAOS_SYNC_STATE_ASSIGNED_LEADER) {
        pVgroup->cacheUsage = pVload->cacheUsage;
        pVgroup->numOfCachedTables = pVload->numOfCachedTables;
        pVgroup->numOfTables = pVload->numOfTables;
        pVgroup->numOfTimeSeries = pVload->numOfTimeSeries;
        pVgroup->totalStorage = pVload->totalStorage;
        pVgroup->compStorage = pVload->compStorage;
        pVgroup->pointsWritten = pVload->pointsWritten;
        pVgroup->snapRestoring = pVload->snapshotSending;
        // Snapshot-send progress is only reported by and meaningful for the leader (sender). Only when
        // the reporter is the leader do we place each progress entry by its destDnodeId onto the
        // corresponding follower's gid, avoiding accidental zeroing from a follower's (empty) report.
        mndApplySnapProgress(pVgroup, pVload);
      }
      bool stateChanged = false;
      for (int32_t vg = 0; vg < pVgroup->replica; ++vg) {
        SVnodeGid *pGid = &pVgroup->vnodeGid[vg];
        if (pGid->dnodeId == statusReq.dnodeId) {
          if (pVload->startTimeMs == 0) {
            pVload->startTimeMs = statusReq.rebootTime;
          }
          if (pVload->roleTimeMs == 0) {
            pVload->roleTimeMs = statusReq.rebootTime;
          }
          // Record the vnode's latest report time for later offline checks of unreported vnodes.
          pGid->lastSeenMs = curMs;
          stateChanged = mndUpdateVnodeState(pVgroup->vgId, pGid, pVload);
          break;
        }
      }
      if (stateChanged) {
        SDbObj *pDb = mndAcquireDb(pMnode, pVgroup->dbName);
        if (pDb != NULL && pDb->stateTs != curMs) {
          mInfo("db:%s, stateTs changed by status msg, old stateTs:%" PRId64 " new stateTs:%" PRId64, pDb->name,
                pDb->stateTs, curMs);
          pDb->stateTs = curMs;
        }
        mndReleaseDb(pMnode, pDb);
      }
    }

    mndReleaseVgroup(pMnode, pVgroup);
  }

  // Mark vnodes on this dnode that were NOT reported as OFFLINE (e.g. closed vnodes).
  // Skip in two cases:
  //  1) reboot  -  vnodes may not all be ready in the first heartbeats after restart.
  //  2) the heartbeat carries no vnode load at all (numOfVloads == 0). An empty list only means
  //     the dnode failed to collect the loads (NULL pVloads on the dnode side, taosArrayInit()
  //     failure, ...); it says nothing about whether an individual vnode is alive. Interpreting
  //     it as "no vnode reported" would mark every vnode of the dnode OFFLINE. A truly dead
  //     dnode is detected by the mnode's own offline check (mndSetVgroupOffline(), driven by
  //     tsStatusTimeoutMs), which is the authoritative path.
  int32_t numOfVloads = taosArrayGetSize(statusReq.pVloads);
  if (numOfVloads == 0) {
    mWarn("dnode:%d, status msg carries no vnode load, skip not-reported check, reboot:%d, statusSeq:%d",
          statusReq.dnodeId, reboot, statusReq.statusSeq);
  }

  // Grace window before a not-reported vnode is marked OFFLINE: tolerate 3 missed heartbeats,
  // and never be shorter than tsStatusTimeoutMs so that this path never preempts the dnode-level
  // offline detection (mndIsDnodeOnline()/mndSetVgroupOffline()).
  int64_t offlineThresholdMs = 3 * (int64_t)tsStatusIntervalMs;
  if (offlineThresholdMs < (int64_t)tsStatusTimeoutMs) offlineThresholdMs = tsStatusTimeoutMs;

  if (!reboot && numOfVloads > 0) {
    SSdb *pSdb = pMnode->pSdb;
    void *pIter2 = NULL;
    while (1) {
      SVgObj *pVgroup = NULL;
      pIter2 = sdbFetch(pSdb, SDB_VGROUP, pIter2, (void **)&pVgroup);
      if (pIter2 == NULL) break;

      for (int32_t vg = 0; vg < pVgroup->replica; ++vg) {
        SVnodeGid *pGid = &pVgroup->vnodeGid[vg];
        if (pGid->dnodeId == statusReq.dnodeId && pGid->syncState != TAOS_SYNC_STATE_OFFLINE) {
          bool found = false;
          for (int32_t v = 0; v < numOfVloads; ++v) {
            SVnodeLoad *pVload = taosArrayGet(statusReq.pVloads, v);
            if (pVload->vgId == pVgroup->vgId) {
              found = true;
              break;
            }
          }
          if (!found) {
            // This vnode was not reported by the current heartbeat. To avoid misjudging a single
            // missed heartbeat as OFFLINE, only mark it OFFLINE when the time elapsed since the
            // last report (lastSeenMs) exceeds the grace window computed above.
            int64_t elapsedMs = curMs - pGid->lastSeenMs;
            if (pGid->lastSeenMs > 0 && elapsedMs >= offlineThresholdMs) {
              mInfo(
                  "vgId:%d, state changed to offline by status msg (not reported), dnode:%d, old state:%s, "
                  "lastSeenMs:%" PRId64 " elapsedMs:%" PRId64 " thresholdMs:%" PRId64,
                  pVgroup->vgId, statusReq.dnodeId, syncStr(pGid->syncState), pGid->lastSeenMs, elapsedMs,
                  offlineThresholdMs);
              pGid->syncState = TAOS_SYNC_STATE_OFFLINE;
              pGid->syncRestore = 0;
              pGid->syncCanRead = 0;
              pGid->startTimeMs = 0;

              SDbObj *pDb = mndAcquireDb(pMnode, pVgroup->dbName);
              if (pDb != NULL && pDb->stateTs != curMs) {
                pDb->stateTs = curMs;
              }
              mndReleaseDb(pMnode, pDb);
            } else {
              // Not reported, but still inside the grace window  -  keep the current state and wait
              // for the following heartbeats to confirm.
              mDebug(
                  "vgId:%d, not reported by dnode:%d but within grace window, keep state:%s, "
                  "lastSeenMs:%" PRId64 " elapsedMs:%" PRId64 " thresholdMs:%" PRId64,
                  pVgroup->vgId, statusReq.dnodeId, syncStr(pGid->syncState), pGid->lastSeenMs, elapsedMs,
                  offlineThresholdMs);
            }
          }
          break;
        }
      }

      sdbRelease(pSdb, pVgroup);
    }
  }

  SMnodeObj *pObj = mndAcquireMnode(pMnode, pDnode->id);
  if (pObj != NULL) {
    if (statusReq.mload.roleTimeMs == 0) {
      statusReq.mload.roleTimeMs = statusReq.rebootTime;
    }
    (void)mndUpdateMnodeState(pObj, &statusReq.mload);
    mndReleaseMnode(pMnode, pObj);
  }

  SQnodeObj *pQnode = mndAcquireQnode(pMnode, statusReq.qload.dnodeId);
  if (pQnode != NULL) {
    pQnode->load = statusReq.qload;
    mndReleaseQnode(pMnode, pQnode);
  }

  if (needCheck) {
    if (statusReq.sver != tsVersion) {
      if (pDnode != NULL) {
        pDnode->offlineReason = DND_REASON_VERSION_NOT_MATCH;
      }
      mError("dnode:%d, status msg version:%d does not match cluster:%d", statusReq.dnodeId, statusReq.sver, tsVersion);
      code = TSDB_CODE_VERSION_NOT_COMPATIBLE;
      TAOS_CHECK_GOTO(code, &lino, _OVER);
    }

    if (statusReq.dnodeId == 0) {
      mInfo("dnode:%d, %s first access, clusterId:%" PRId64, pDnode->id, pDnode->ep, pMnode->clusterId);
    } else {
      if (statusReq.clusterId != pMnode->clusterId) {
        if (pDnode != NULL) {
          pDnode->offlineReason = DND_REASON_CLUSTER_ID_NOT_MATCH;
        }
        mError("dnode:%d, clusterId %" PRId64 " does not match the existing %" PRId64, pDnode->id, statusReq.clusterId,
               pMnode->clusterId);
        code = TSDB_CODE_MND_INVALID_CLUSTER_ID;
        TAOS_CHECK_GOTO(code, &lino, _OVER);
      }
    }

    // Verify whether the cluster parameters are consistent when status change from offline to ready
    // pDnode->offlineReason = mndCheckClusterCfgPara(pMnode, pDnode, &statusReq.clusterCfg);
    // if (pDnode->offlineReason != 0) {
    //   mError("dnode:%d, cluster cfg inconsistent since:%s", pDnode->id, offlineReason[pDnode->offlineReason]);
    //   if (terrno == 0) terrno = TSDB_CODE_MND_INVALID_CLUSTER_CFG;
    //   goto _OVER;
    // }

    if (!online) {
      mInfo("dnode:%d, from offline to online, memory avail:%" PRId64 " total:%" PRId64 " cores:%.2f", pDnode->id,
            statusReq.memAvail, statusReq.memTotal, statusReq.numOfCores);
    } else {
      mInfo("dnode:%d, do check in status req, online:%d dnodeVer:%" PRId64 ":%" PRId64
            " reboot:%d, dnodeChanged:%d supportVnodesChanged:%d analVerChanged:%d encryptKeyChanged:%d "
            "enableWhiteListChanged:%d auditDBChanged:%d auditInfoChanged:%d pMnode->ipWhiteVer:%" PRId64
            " statusReq.ipWhiteVer:%" PRId64 " pMnode->timeWhiteVer:%" PRId64 " statusReq.timeWhiteVer:%" PRId64,
            pDnode->id, online, statusReq.dnodeVer, dnodeVer, reboot, dnodeChanged, supportVnodesChanged,
            analVerChanged, encryptKeyChanged, enableWhiteListChanged, auditDBChanged, auditInfoChanged,
            pMnode->ipWhiteVer, statusReq.ipWhiteVer, pMnode->timeWhiteVer, statusReq.timeWhiteVer);
    }

    pDnode->rebootTime = statusReq.rebootTime;
    pDnode->numOfCores = statusReq.numOfCores;
    pDnode->numOfSupportVnodes = statusReq.numOfSupportVnodes;
    pDnode->numOfDiskCfg = statusReq.numOfDiskCfg;
    pDnode->memAvail = statusReq.memAvail;
    pDnode->memTotal = statusReq.memTotal;
    pDnode->encryptionKeyStat = statusReq.clusterCfg.encryptionKeyStat;
    pDnode->encryptionKeyChksum = statusReq.clusterCfg.encryptionKeyChksum;
    // Do not let an empty incoming machineId erase a previously stored (valid) one; only persist when
    // the dnode actually reports a non-empty machineId that differs from what we already have.
    if (statusReq.machineId[0] != '\0' &&
        memcmp(pDnode->machineId, statusReq.machineId, TSDB_MACHINE_ID_LEN) != 0) {
      tstrncpy(pDnode->machineId, statusReq.machineId, TSDB_MACHINE_ID_LEN + 1);
      if ((code = mndUpdateDnodeObj(pMnode, pDnode)) != 0) {
        TAOS_CHECK_GOTO(code, &lino, _OVER);
      }
    }

    SStatusRsp statusRsp = {0};
    statusRsp.statusSeq++;
    statusRsp.analVer = analVer;
    statusRsp.dnodeVer = dnodeVer;
    statusRsp.dnodeCfg.dnodeId = pDnode->id;
    statusRsp.dnodeCfg.clusterId = pMnode->clusterId;
    statusRsp.pDnodeEps = taosArrayInit(mndGetDnodeSize(pMnode), sizeof(SDnodeEp));
    if (statusRsp.pDnodeEps == NULL) {
      code = TSDB_CODE_OUT_OF_MEMORY;
      TAOS_CHECK_GOTO(code, &lino, _OVER);
    }

    mndGetDnodeEps(pMnode, statusRsp.pDnodeEps);
    statusRsp.ipWhiteVer = pMnode->ipWhiteVer;
    statusRsp.timeWhiteVer = pMnode->timeWhiteVer;

    if (auditInfoChanged || auditDBChanged) {
      if (tsAuditUseToken) {
        if (auditDB[0] != '\0') {
          mInfo("dnode:%d, set audit db:%s in process status rsp", statusReq.dnodeId, auditDB);
          tstrncpy(statusRsp.auditDB, auditDB, TSDB_DB_FNAME_LEN);
        }
        if (auditToken[0] != '\0') {
          mInfo("dnode:%d, set audit token:xxxx in process status rsp", statusReq.dnodeId);
          tstrncpy(statusRsp.auditToken, auditToken, TSDB_TOKEN_LEN);
        }
      }

      if (tsAuditSaveInSelf) {
        mInfo("dnode:%d, set audit epset and vgId:%d in process status rsp", statusReq.dnodeId, auditVgId);
        statusRsp.auditEpSet = auditVnodeEpSet;
        statusRsp.auditVgId = auditVgId;
      }
    }

    // Process txn keepalive queries from VNodes: each VNode is reporting an idle
    // txn (ACTIVE for 30+ min) and asking MNode what to do.  MNode is authoritative
    // and must respond based on the committed state in SDB.
    if (hasTxnQueries) {
      int32_t nQueries = (int32_t)taosArrayGetSize(statusReq.pTxnActiveQueries);
      for (int32_t i = 0; i < nQueries; ++i) {
        STxnActiveQuery *pQuery = TARRAY_GET_ELEM(statusReq.pTxnActiveQueries, i);
        if (pQuery == NULL) continue;
        EOrphanTxnAction action = mndGetOrphanTxnAction(pMnode, pQuery->txnId);
        if (action == ORPHAN_TXN_ACTION_COMMIT) {
          mDebug("dnode:%d, txn:%" PRIi64 " on vgId:%d committed on MNode, re-delivering COMMIT to VNode", pDnode->id,
                 pQuery->txnId, pQuery->vgId);
          int32_t rc = mndCommitOrphanTxnOnVnode(pMnode, pQuery->txnId, pQuery->vgId);
          if (rc != 0) {
            mWarn("dnode:%d, failed to commit orphan txn:%" PRIi64 " on vgId:%d: %s", pDnode->id, pQuery->txnId,
                  pQuery->vgId, tstrerror(rc));
          }
        } else if (action == ORPHAN_TXN_ACTION_ROLLBACK) {
          mDebug("dnode:%d, orphan txn:%" PRIi64 " on vgId:%d, initiating Raft-safe rollback", pDnode->id,
                 pQuery->txnId, pQuery->vgId);
          int32_t rc = mndRollbackOrphanTxnOnVnode(pMnode, pQuery->txnId, pQuery->vgId);
          if (rc != 0) {
            mWarn("dnode:%d, failed to rollback orphan txn:%" PRIi64 " on vgId:%d: %s", pDnode->id, pQuery->txnId,
                  pQuery->vgId, tstrerror(rc));
          }
        }
        // else ORPHAN_TXN_ACTION_SKIP: txn in-progress, MNode owns lifecycle
        // else ORPHAN_TXN_ACTION_SKIP_UNKNOWN: not found in any SDB; record for visibility
        if (action == ORPHAN_TXN_ACTION_SKIP_UNKNOWN) {
          mndRecordOrphanTxn(pMnode, pQuery->txnId, pQuery->vgId);
        }
      }
      mTrace("dnode:%d, processed %d txn keepalive queries", pDnode->id, nQueries);
    }

    int32_t contLen = tSerializeSStatusRsp(NULL, 0, &statusRsp);
    void   *pHead = rpcMallocCont(contLen);
    contLen = tSerializeSStatusRsp(pHead, contLen, &statusRsp);
    taosArrayDestroy(statusRsp.pDnodeEps);
    if (contLen < 0) {
      code = contLen;
      TAOS_CHECK_GOTO(code, &lino, _OVER);
    }

    pReq->info.rspLen = contLen;
    pReq->info.rsp = pHead;
  }

  pDnode->accessTimes++;
  pDnode->lastAccessTime = curMs;
  if ((DND_REASON_ONLINE != pDnode->offlineReason) && (online || mndIsDnodeOnline(pDnode, curMs))) {
    pDnode->offlineReason = DND_REASON_ONLINE;
  }
  code = 0;

_OVER:
  mndReleaseDnode(pMnode, pDnode);
  // Release the whole status req through the shared helper instead of destroying the arrays directly.
  // Each SVnodeLoad decoded by tDeserializeSStatusReq() may embed a per-target snapshot progress array
  // (pSnapProgress). A bare taosArrayDestroy(statusReq.pVloads) only frees the outer array and leaks
  // every inner pSnapProgress on each heartbeat. tFreeSStatusReq() frees pVloads via
  // tFreeSVnodeLoadArray() (which destroys pSnapProgress first) and also frees pTxnActiveQueries.
  tFreeSStatusReq(&statusReq);
  if (code != 0) {
    mError("dnode:%d, failed to process status req at line:%d since %s", statusReq.dnodeId, lino, tstrerror(code));
    return code;
  }

  return mndUpdClusterInfo(pReq);
}

static int32_t mndProcessNotifyReq(SRpcMsg *pReq) {
  SMnode    *pMnode = pReq->info.node;
  SNotifyReq notifyReq = {0};
  int32_t    code = 0;

  if ((code = tDeserializeSNotifyReq(pReq->pCont, pReq->contLen, &notifyReq)) != 0) {
    terrno = code;
    goto _OVER;
  }

  int64_t clusterid = mndGetClusterId(pMnode);
  if (notifyReq.clusterId != 0 && notifyReq.clusterId != clusterid) {
    code = TSDB_CODE_MND_DNODE_DIFF_CLUSTER;
    mWarn("dnode:%d, its clusterid:%" PRId64 " differ from current cluster:%" PRId64 " since %s", notifyReq.dnodeId,
          notifyReq.clusterId, clusterid, tstrerror(code));
    goto _OVER;
  }

  int32_t nVgroup = taosArrayGetSize(notifyReq.pVloads);
  for (int32_t v = 0; v < nVgroup; ++v) {
    SVnodeLoadLite *pVload = taosArrayGet(notifyReq.pVloads, v);

    SVgObj *pVgroup = mndAcquireVgroup(pMnode, pVload->vgId);
    if (pVgroup != NULL) {
      pVgroup->numOfTimeSeries = pVload->nTimeSeries;
      mndReleaseVgroup(pMnode, pVgroup);
    }
  }
  code = mndUpdClusterInfo(pReq);
_OVER:
  tFreeSNotifyReq(&notifyReq);
  return code;
}

static int32_t mndCreateDnode(SMnode *pMnode, SRpcMsg *pReq, SCreateDnodeReq *pCreate) {
  int32_t  code = -1;
  SSdbRaw *pRaw = NULL;
  STrans  *pTrans = NULL;

  SDnodeObj dnodeObj = {0};
  dnodeObj.id = sdbGetMaxId(pMnode->pSdb, SDB_DNODE);
  dnodeObj.createdTime = taosGetTimestampMs();
  dnodeObj.updateTime = dnodeObj.createdTime;
  dnodeObj.port = pCreate->port;
  tstrncpy(dnodeObj.fqdn, pCreate->fqdn, TSDB_FQDN_LEN);
  (void)snprintf(dnodeObj.ep, TSDB_EP_LEN - 1, "%s:%u", pCreate->fqdn, pCreate->port);

  pTrans = mndTransCreate(pMnode, TRN_POLICY_ROLLBACK, TRN_CONFLICT_GLOBAL, pReq, "create-dnode");
  if (pTrans == NULL) {
    code = TSDB_CODE_MND_RETURN_VALUE_NULL;
    if (terrno != 0) code = terrno;
    goto _OVER;
  }
  mInfo("trans:%d, used to create dnode:%s", pTrans->id, dnodeObj.ep);
  TAOS_CHECK_GOTO(mndTransCheckConflict(pMnode, pTrans), NULL, _OVER);

  pRaw = mndDnodeActionEncode(&dnodeObj);
  if (pRaw == NULL) {
    code = TSDB_CODE_MND_RETURN_VALUE_NULL;
    if (terrno != 0) code = terrno;
    goto _OVER;
  }
  TAOS_CHECK_GOTO(mndTransAppendCommitlog(pTrans, pRaw), NULL, _OVER);
  TAOS_CHECK_GOTO(sdbSetRawStatus(pRaw, SDB_STATUS_READY), NULL, _OVER);
  pRaw = NULL;

  TAOS_CHECK_GOTO(mndTransPrepare(pMnode, pTrans), NULL, _OVER);
  code = 0;

_OVER:
  mndTransDrop(pTrans);
  sdbFreeRaw(pRaw);
  return code;
}

static int32_t mndProcessDnodeListReq(SRpcMsg *pReq) {
  SMnode       *pMnode = pReq->info.node;
  SSdb         *pSdb = pMnode->pSdb;
  SDnodeObj    *pObj = NULL;
  void         *pIter = NULL;
  SDnodeListRsp rsp = {0};
  int32_t       code = -1;

  rsp.dnodeList = taosArrayInit(5, sizeof(SDNodeAddr));
  if (NULL == rsp.dnodeList) {
    mError("failed to alloc epSet while process dnode list req");
    code = terrno;
    goto _OVER;
  }

  while (1) {
    pIter = sdbFetch(pSdb, SDB_DNODE, pIter, (void **)&pObj);
    if (pIter == NULL) break;

    SDNodeAddr dnodeAddr = {0};
    dnodeAddr.nodeId = pObj->id;
    dnodeAddr.epSet.numOfEps = 1;
    tstrncpy(dnodeAddr.epSet.eps[0].fqdn, pObj->fqdn, TSDB_FQDN_LEN);
    dnodeAddr.epSet.eps[0].port = pObj->port;

    if (taosArrayPush(rsp.dnodeList, &dnodeAddr) == NULL) {
      if (terrno != 0) code = terrno;
      sdbRelease(pSdb, pObj);
      sdbCancelFetch(pSdb, pIter);
      goto _OVER;
    }

    sdbRelease(pSdb, pObj);
  }

  int32_t rspLen = tSerializeSDnodeListRsp(NULL, 0, &rsp);
  void   *pRsp = rpcMallocCont(rspLen);
  if (pRsp == NULL) {
    code = terrno;
    goto _OVER;
  }

  if ((rspLen = tSerializeSDnodeListRsp(pRsp, rspLen, &rsp)) <= 0) {
    code = rspLen;
    goto _OVER;
  }

  pReq->info.rspLen = rspLen;
  pReq->info.rsp = pRsp;
  code = 0;

_OVER:

  if (code != 0) {
    mError("failed to get dnode list since %s", tstrerror(code));
  }

  tFreeSDnodeListRsp(&rsp);

  TAOS_RETURN(code);
}

void getSlowLogScopeString(int32_t scope, char *result) {
  if (scope == SLOW_LOG_TYPE_NULL) {
    (void)strncat(result, "NONE", 64);
    return;
  }
  while (scope > 0) {
    if (scope & SLOW_LOG_TYPE_QUERY) {
      (void)strncat(result, "QUERY", 64);
      scope &= ~SLOW_LOG_TYPE_QUERY;
    } else if (scope & SLOW_LOG_TYPE_INSERT) {
      (void)strncat(result, "INSERT", 64);
      scope &= ~SLOW_LOG_TYPE_INSERT;
    } else if (scope & SLOW_LOG_TYPE_OTHERS) {
      (void)strncat(result, "OTHERS", 64);
      scope &= ~SLOW_LOG_TYPE_OTHERS;
    } else {
      (void)printf("invalid slow log scope:%d", scope);
      return;
    }

    if (scope > 0) {
      (void)strncat(result, "|", 64);
    }
  }
}

static int32_t mndProcessCreateDnodeReq(SRpcMsg *pReq) {
  SMnode         *pMnode = pReq->info.node;
  int32_t         code = -1;
  SDnodeObj      *pDnode = NULL;
  SCreateDnodeReq createReq = {0};
  int32_t         lino = 0;
  int64_t         tss = taosGetTimestampMs();

  if ((code = grantCheck(TSDB_GRANT_DNODE)) != 0 || (code = grantCheck(TSDB_GRANT_CPU_CORES)) != 0) {
    goto _OVER;
  }

  code = tDeserializeSCreateDnodeReq(pReq->pCont, pReq->contLen, &createReq);
  TAOS_CHECK_GOTO(code, &lino, _OVER);

  mInfo("dnode:%s:%d, start to create", createReq.fqdn, createReq.port);
  code = mndCheckOperPrivilege(pMnode, RPC_MSG_USER(pReq), RPC_MSG_TOKEN(pReq), MND_OPER_CREATE_DNODE);
  TAOS_CHECK_GOTO(code, &lino, _OVER);

  if (createReq.fqdn[0] == 0 || createReq.port <= 0 || createReq.port > UINT16_MAX) {
    code = TSDB_CODE_MND_INVALID_DNODE_EP;
    goto _OVER;
  }
  // code = taosValidFqdn(tsEnableIpv6, createReq.fqdn);
  // if (code != 0) {
  //   mError("ipv6 flag %d, the local FQDN %s does not resolve to the ip address since %s", tsEnableIpv6, tsLocalFqdn,
  //          tstrerror(code));
  //   goto _OVER;
  // }

  char ep[TSDB_EP_LEN];
  (void)snprintf(ep, TSDB_EP_LEN, "%s:%d", createReq.fqdn, createReq.port);
  pDnode = mndAcquireDnodeByEp(pMnode, ep);
  if (pDnode != NULL) {
    code = TSDB_CODE_MND_DNODE_ALREADY_EXIST;
    goto _OVER;
  }

  code = mndCreateDnode(pMnode, pReq, &createReq);
  if (code == 0) {
    code = TSDB_CODE_ACTION_IN_PROGRESS;
    tsGrantHBInterval = 5;
  }

  if (tsAuditLevel >= AUDIT_LEVEL_SYSTEM) {
    char obj[200] = {0};
    (void)snprintf(obj, sizeof(obj), "%s:%d", createReq.fqdn, createReq.port);

    int64_t tse = taosGetTimestampMs();
    double  duration = (double)(tse - tss);
    duration = duration / 1000;
    auditRecord(pReq, pMnode->clusterId, "createDnode", "", obj, createReq.sql, createReq.sqlLen, duration, 0);
  }

_OVER:
  if (code != 0 && code != TSDB_CODE_ACTION_IN_PROGRESS) {
    mError("dnode:%s:%d, failed to create since %s", createReq.fqdn, createReq.port, tstrerror(code));
  }

  mndReleaseDnode(pMnode, pDnode);
  tFreeSCreateDnodeReq(&createReq);
  TAOS_RETURN(code);
}

extern int32_t mndProcessRestoreDnodeReqImpl(SRpcMsg *pReq);

int32_t mndProcessRestoreDnodeReq(SRpcMsg *pReq) { return mndProcessRestoreDnodeReqImpl(pReq); }

#ifndef TD_ENTERPRISE
int32_t mndProcessRestoreDnodeReqImpl(SRpcMsg *pReq) { return 0; }
#endif

static int32_t mndDropDnode(SMnode *pMnode, SRpcMsg *pReq, SDnodeObj *pDnode, SMnodeObj *pMObj, SQnodeObj *pQObj,
                            SSnodeObj *pSObj, SBnodeObj *pBObj, int32_t numOfVnodes, bool force, bool unsafe) {
  int32_t  code = -1;
  SSdbRaw *pRaw = NULL;
  STrans  *pTrans = NULL;
  int32_t  lino = 0;

  pTrans = mndTransCreate(pMnode, TRN_POLICY_RETRY, TRN_CONFLICT_GLOBAL, pReq, "drop-dnode");
  if (pTrans == NULL) {
    code = TSDB_CODE_MND_RETURN_VALUE_NULL;
    if (terrno != 0) code = terrno;
    goto _OVER;
  }
  mndTransSetGroupParallel(pTrans);
  mInfo("trans:%d, used to drop dnode:%d, force:%d", pTrans->id, pDnode->id, force);
  TAOS_CHECK_GOTO(mndTransCheckConflict(pMnode, pTrans), &lino, _OVER);

  pRaw = mndDnodeActionEncode(pDnode);
  if (pRaw == NULL) {
    code = TSDB_CODE_MND_RETURN_VALUE_NULL;
    if (terrno != 0) code = terrno;
    goto _OVER;
  }
  TAOS_CHECK_GOTO(mndTransAppendGroupRedolog(pTrans, pRaw, -1), &lino, _OVER);
  TAOS_CHECK_GOTO(sdbSetRawStatus(pRaw, SDB_STATUS_DROPPING), &lino, _OVER);
  pRaw = NULL;

  pRaw = mndDnodeActionEncode(pDnode);
  if (pRaw == NULL) {
    code = TSDB_CODE_MND_RETURN_VALUE_NULL;
    if (terrno != 0) code = terrno;
    goto _OVER;
  }
  TAOS_CHECK_GOTO(mndTransAppendCommitlog(pTrans, pRaw), &lino, _OVER);
  TAOS_CHECK_GOTO(sdbSetRawStatus(pRaw, SDB_STATUS_DROPPED), &lino, _OVER);
  pRaw = NULL;

  if (pSObj != NULL) {
    mInfo("trans:%d, snode on dnode:%d will be dropped", pTrans->id, pDnode->id);
    TAOS_CHECK_GOTO(mndDropSnodeImpl(pMnode, pReq, pSObj, pTrans, force), &lino, _OVER);
  }

  if (pMObj != NULL) {
    mInfo("trans:%d, mnode on dnode:%d will be dropped", pTrans->id, pDnode->id);
    TAOS_CHECK_GOTO(mndSetDropMnodeInfoToTrans(pMnode, pTrans, pMObj, force), &lino, _OVER);
  }

  if (pQObj != NULL) {
    mInfo("trans:%d, qnode on dnode:%d will be dropped", pTrans->id, pDnode->id);
    TAOS_CHECK_GOTO(mndSetDropQnodeInfoToTrans(pMnode, pTrans, pQObj, force), &lino, _OVER);
  }

  if (pBObj != NULL) {
    mInfo("trans:%d, bnode on dnode:%d will be dropped", pTrans->id, pDnode->id);
    TAOS_CHECK_GOTO(mndSetDropBnodeInfoToTrans(pMnode, pTrans, pBObj, force), &lino, _OVER);
  }

  if (numOfVnodes > 0) {
    mInfo("trans:%d, %d vnodes on dnode:%d will be dropped", pTrans->id, numOfVnodes, pDnode->id);
    TAOS_CHECK_GOTO(mndSetMoveVgroupsInfoToTrans(pMnode, pTrans, pDnode->id, force, unsafe), &lino, _OVER);
  }

  TAOS_CHECK_GOTO(mndTransPrepare(pMnode, pTrans), &lino, _OVER);

  code = 0;

_OVER:
  if (code != 0) mError("dnode:%d, failed to drop dnode at line:%d since %s", pDnode->id, lino, tstrerror(code));
  mndTransDrop(pTrans);
  sdbFreeRaw(pRaw);
  TAOS_RETURN(code);
}

static bool mndIsEmptyDnode(SMnode *pMnode, int32_t dnodeId) {
  bool       isEmpty = false;
  SMnodeObj *pMObj = NULL;
  SQnodeObj *pQObj = NULL;
  SSnodeObj *pSObj = NULL;

  pQObj = mndAcquireQnode(pMnode, dnodeId);
  if (pQObj) goto _OVER;

  pSObj = mndAcquireSnode(pMnode, dnodeId);
  if (pSObj) goto _OVER;

  pMObj = mndAcquireMnode(pMnode, dnodeId);
  if (pMObj) goto _OVER;

  int32_t numOfVnodes = mndGetVnodesNum(pMnode, dnodeId);
  if (numOfVnodes > 0) goto _OVER;

  isEmpty = true;
_OVER:
  mndReleaseMnode(pMnode, pMObj);
  mndReleaseQnode(pMnode, pQObj);
  mndReleaseSnode(pMnode, pSObj);
  return isEmpty;
}

static int32_t mndProcessDropDnodeReq(SRpcMsg *pReq) {
  SMnode       *pMnode = pReq->info.node;
  int32_t       code = -1;
  SDnodeObj    *pDnode = NULL;
  SMnodeObj    *pMObj = NULL;
  SQnodeObj    *pQObj = NULL;
  SSnodeObj    *pSObj = NULL;
  SBnodeObj    *pBObj = NULL;
  SDropDnodeReq dropReq = {0};
  int64_t       tss = taosGetTimestampMs();

  TAOS_CHECK_GOTO(tDeserializeSDropDnodeReq(pReq->pCont, pReq->contLen, &dropReq), NULL, _OVER);

  mInfo("dnode:%d, start to drop, ep:%s:%d, force:%s, unsafe:%s", dropReq.dnodeId, dropReq.fqdn, dropReq.port,
        dropReq.force ? "true" : "false", dropReq.unsafe ? "true" : "false");
  TAOS_CHECK_GOTO(mndCheckOperPrivilege(pMnode, RPC_MSG_USER(pReq), RPC_MSG_TOKEN(pReq), MND_OPER_DROP_MNODE), NULL, _OVER);

  bool force = dropReq.force;
  if (dropReq.unsafe) {
    force = true;
  }

  pDnode = mndAcquireDnode(pMnode, dropReq.dnodeId);
  if (pDnode == NULL) {
    int32_t err = terrno;
    char    ep[TSDB_EP_LEN + 1] = {0};
    // NOTE: dropReq.fqdn is request-supplied (decoded from the wire without any character filtering).
    // It MUST NOT be used as the snprintf format string, otherwise it becomes a format-string
    // injection (CWE-134, %n arbitrary write / %s %p read crashes). Build the endpoint with a
    // constant format and pass fqdn as data, matching the "fqdn:port" endpoint expected by
    // mndAcquireDnodeByEp.
    (void)snprintf(ep, sizeof(ep), "%s:%d", dropReq.fqdn, dropReq.port);
    pDnode = mndAcquireDnodeByEp(pMnode, ep);
    if (pDnode == NULL) {
      code = err;
      goto _OVER;
    }
  }

  pQObj = mndAcquireQnode(pMnode, dropReq.dnodeId);
  pSObj = mndAcquireSnode(pMnode, dropReq.dnodeId);
  pBObj = mndAcquireBnode(pMnode, dropReq.dnodeId);
  pMObj = mndAcquireMnode(pMnode, dropReq.dnodeId);
  if (pMObj != NULL) {
    if (sdbGetSize(pMnode->pSdb, SDB_MNODE) <= 1) {
      code = TSDB_CODE_MND_TOO_FEW_MNODES;
      goto _OVER;
    }
    if (pMnode->selfDnodeId == dropReq.dnodeId) {
      code = TSDB_CODE_MND_CANT_DROP_LEADER;
      goto _OVER;
    }
  }

#ifdef USE_MOUNT
  if (mndHasMountOnDnode(pMnode, dropReq.dnodeId) && !force) {
    code = TSDB_CODE_MND_MOUNT_NOT_EMPTY;
    mError("dnode:%d, failed to drop since %s", dropReq.dnodeId, tstrerror(code));
    goto _OVER;
  }
#endif

  int32_t numOfVnodes = mndGetVnodesNum(pMnode, pDnode->id);
  bool    isonline = mndIsDnodeOnline(pDnode, taosGetTimestampMs());

  if (isonline && force) {
    code = TSDB_CODE_DNODE_ONLY_USE_WHEN_OFFLINE;
    mError("dnode:%d, failed to drop since %s, vnodes:%d mnode:%d qnode:%d snode:%d bnode:%d", pDnode->id,
           tstrerror(code), numOfVnodes, pMObj != NULL, pQObj != NULL, pSObj != NULL, pBObj != NULL);
    goto _OVER;
  }

  mError("vnode num:%d", numOfVnodes);

  bool    vnodeOffline = false;
  void   *pIter = NULL;
  int32_t vgId = -1;
  while (1) {
    SVgObj *pVgroup = NULL;
    pIter = sdbFetch(pMnode->pSdb, SDB_VGROUP, pIter, (void **)&pVgroup);
    if (pIter == NULL) break;

    for (int32_t i = 0; i < pVgroup->replica; ++i) {
      mError("vnode dnodeId:%d state:%d", pVgroup->vnodeGid[i].dnodeId, pVgroup->vnodeGid[i].syncState);
      if (pVgroup->vnodeGid[i].dnodeId == pDnode->id) {
        if (pVgroup->vnodeGid[i].syncState == TAOS_SYNC_STATE_OFFLINE) {
          vgId = pVgroup->vgId;
          vnodeOffline = true;
          break;
        }
      }
    }

    sdbRelease(pMnode->pSdb, pVgroup);

    if (vnodeOffline) {
      sdbCancelFetch(pMnode->pSdb, pIter);
      break;
    }
  }

  if (vnodeOffline && !force) {
    code = TSDB_CODE_VND_VNODE_OFFLINE;
    mError("dnode:%d, failed to drop since vgId:%d is offline, vnodes:%d mnode:%d qnode:%d snode:%d", pDnode->id, vgId,
           numOfVnodes, pMObj != NULL, pQObj != NULL, pSObj != NULL);
    goto _OVER;
  }

  if (!isonline && !force) {
    code = TSDB_CODE_DNODE_OFFLINE;
    mError("dnode:%d, failed to drop since dnode is offline, vnodes:%d mnode:%d qnode:%d snode:%d", pDnode->id,
           numOfVnodes, pMObj != NULL, pQObj != NULL, pSObj != NULL);
    goto _OVER;
  }

  code = mndDropDnode(pMnode, pReq, pDnode, pMObj, pQObj, pSObj, pBObj, numOfVnodes, force, dropReq.unsafe);
  if (code == 0) code = TSDB_CODE_ACTION_IN_PROGRESS;

  if (tsAuditLevel >= AUDIT_LEVEL_SYSTEM) {
    char obj1[30] = {0};
    (void)snprintf(obj1, sizeof(obj1), "%d", dropReq.dnodeId);

    int64_t tse = taosGetTimestampMs();
    double  duration = (double)(tse - tss);
    duration = duration / 1000;
    auditRecord(pReq, pMnode->clusterId, "dropDnode", "", obj1, dropReq.sql, dropReq.sqlLen, duration, 0);
  }

_OVER:
  if (code != 0 && code != TSDB_CODE_ACTION_IN_PROGRESS) {
    mError("dnode:%d, failed to drop since %s", dropReq.dnodeId, tstrerror(code));
  }

  mndReleaseDnode(pMnode, pDnode);
  mndReleaseMnode(pMnode, pMObj);
  mndReleaseQnode(pMnode, pQObj);
  mndReleaseBnode(pMnode, pBObj);
  mndReleaseSnode(pMnode, pSObj);
  tFreeSDropDnodeReq(&dropReq);
  TAOS_RETURN(code);
}

static int32_t mndProcessCreateEncryptKeyReqImpl(SRpcMsg *pReq, int32_t dnodeId, SDCfgDnodeReq *pDcfgReq) {
  int32_t code = 0;
  SMnode *pMnode = pReq->info.node;
  SSdb   *pSdb = pMnode->pSdb;
  void   *pIter = NULL;
  int8_t  encrypting = 0;

  const STraceId *trace = &pReq->info.traceId;

  int32_t klen = strlen(pDcfgReq->value);
  if (klen > ENCRYPT_KEY_LEN || klen < ENCRYPT_KEY_LEN_MIN) {
    code = TSDB_CODE_DNODE_INVALID_ENCRYPT_KLEN;
    mGError("msg:%p, failed to create encrypt_key since invalid key length:%d, valid range:[%d, %d]", pReq, klen,
            ENCRYPT_KEY_LEN_MIN, ENCRYPT_KEY_LEN);
    goto _exit;
  }

  if (0 != (encrypting = atomic_val_compare_exchange_8(&pMnode->encryptMgmt.encrypting, 0, 1))) {
    code = TSDB_CODE_QRY_DUPLICATED_OPERATION;
    mGWarn("msg:%p, failed to create encrypt key since %s, encrypting:%" PRIi8, pReq, tstrerror(code), encrypting);
    goto _exit;
  }

  if (tsEncryptionKeyStat == ENCRYPT_KEY_STAT_SET || tsEncryptionKeyStat == ENCRYPT_KEY_STAT_LOADED) {
    atomic_store_8(&pMnode->encryptMgmt.encrypting, 0);
    code = TSDB_CODE_QRY_DUPLICATED_OPERATION;
    mGWarn("msg:%p, failed to create encrypt key since %s, stat:%" PRIi8 ", checksum:%u", pReq, tstrerror(code),
           tsEncryptionKeyStat, tsEncryptionKeyChksum);
    goto _exit;
  }

  atomic_store_16(&pMnode->encryptMgmt.nEncrypt, 0);
  atomic_store_16(&pMnode->encryptMgmt.nSuccess, 0);
  atomic_store_16(&pMnode->encryptMgmt.nFailed, 0);

  while (1) {
    SDnodeObj *pDnode = NULL;
    pIter = sdbFetch(pSdb, SDB_DNODE, pIter, (void **)&pDnode);
    if (pIter == NULL) break;
    if (pDnode->offlineReason != DND_REASON_ONLINE) {
      mGWarn("msg:%p, do not send create encrypt_key req since dnode:%d in offline state:%s", pReq, pDnode->id,
             offlineReason[pDnode->offlineReason]);
      sdbRelease(pSdb, pDnode);
      continue;
    }

    if (dnodeId == -1 || pDnode->id == dnodeId || dnodeId == 0) {
      SEpSet  epSet = mndGetDnodeEpset(pDnode);
      int32_t bufLen = tSerializeSDCfgDnodeReq(NULL, 0, pDcfgReq);
      void   *pBuf = rpcMallocCont(bufLen);

      if (pBuf != NULL) {
        if ((bufLen = tSerializeSDCfgDnodeReq(pBuf, bufLen, pDcfgReq)) <= 0) {
          code = bufLen;
          sdbRelease(pSdb, pDnode);
          goto _exit;
        }
        SRpcMsg rpcMsg = {.msgType = TDMT_DND_CREATE_ENCRYPT_KEY, .pCont = pBuf, .contLen = bufLen};
        if (0 == tmsgSendReq(&epSet, &rpcMsg)) {
          (void)atomic_add_fetch_16(&pMnode->encryptMgmt.nEncrypt, 1);
        }
      }
    }

    sdbRelease(pSdb, pDnode);
  }

  if (atomic_load_16(&pMnode->encryptMgmt.nEncrypt) <= 0) {
    atomic_store_8(&pMnode->encryptMgmt.encrypting, 0);
  }

_exit:
  if (code != 0) {
    if (terrno == 0) terrno = code;
  }
  return code;
}

static int32_t mndProcessCreateEncryptKeyReq(SRpcMsg *pReq) {
  int32_t code = 0;

#if defined(TD_ENTERPRISE) || defined(TD_ASTRA_TODO)
  SMnode       *pMnode = pReq->info.node;
  SMCfgDnodeReq cfgReq = {0};
  TAOS_CHECK_RETURN(tDeserializeSMCfgDnodeReq(pReq->pCont, pReq->contLen, &cfgReq));

  if ((code = mndCheckOperPrivilege(pMnode, RPC_MSG_USER(pReq), RPC_MSG_TOKEN(pReq), MND_OPER_CONFIG_DNODE)) != 0) {
    tFreeSMCfgDnodeReq(&cfgReq);
    TAOS_RETURN(code);
  }
  const STraceId *trace = &pReq->info.traceId;
  SDCfgDnodeReq   dcfgReq = {0};
  if (strncasecmp(cfgReq.config, "encrypt_key", 12) == 0) {
    tstrncpy(dcfgReq.config, cfgReq.config, sizeof(dcfgReq.config));
    tstrncpy(dcfgReq.value, cfgReq.value, sizeof(dcfgReq.value));
    tFreeSMCfgDnodeReq(&cfgReq);
    return mndProcessCreateEncryptKeyReqImpl(pReq, cfgReq.dnodeId, &dcfgReq);
  } else {
    code = TSDB_CODE_MND_INTERNAL_ERROR;
    tFreeSMCfgDnodeReq(&cfgReq);
    TAOS_RETURN(code);
  }

#else
  TAOS_RETURN(code);
#endif
}

static int32_t mndProcessCreateEncryptKeyRsp(SRpcMsg *pRsp) {
  SMnode *pMnode = pRsp->info.node;
  int16_t nSuccess = 0;
  int16_t nFailed = 0;

  if (0 == pRsp->code) {
    nSuccess = atomic_add_fetch_16(&pMnode->encryptMgmt.nSuccess, 1);
  } else {
    nFailed = atomic_add_fetch_16(&pMnode->encryptMgmt.nFailed, 1);
  }

  int16_t nReq = atomic_load_16(&pMnode->encryptMgmt.nEncrypt);
  bool    finished = nSuccess + nFailed >= nReq;

  if (finished) {
    atomic_store_8(&pMnode->encryptMgmt.encrypting, 0);
  }

  const STraceId *trace = &pRsp->info.traceId;
  mGInfo("msg:%p, create encrypt key rsp, nReq:%" PRIi16 ", nSucess:%" PRIi16 ", nFailed:%" PRIi16 ", %s", pRsp, nReq,
         nSuccess, nFailed, finished ? "encrypt done" : "in encrypting");

  return 0;
}

static int32_t mndRetrieveConfigs(SRpcMsg *pReq, SShowObj *pShow, SSDataBlock *pBlock, int32_t rows) {
  SMnode *pMnode = pReq->info.node;
  int32_t totalRows = 0;
  int32_t numOfRows = 0;
  char   *cfgOpts[TSDB_CONFIG_NUMBER] = {0};
  char    cfgVals[TSDB_CONFIG_NUMBER][TSDB_CONFIG_VALUE_LEN + 1] = {0};
  char   *pWrite = NULL;
  int32_t cols = 0;
  int32_t code = 0;
  int32_t lino = 0;
  bool    needValue = mndShowColRequested(pShow, 1);

#define SET_CFG_VAL(fmt, ...)                                                          \
  do {                                                                                 \
    if (needValue) {                                                                   \
      (void)snprintf(cfgVals[totalRows], TSDB_CONFIG_VALUE_LEN, fmt, __VA_ARGS__);     \
    }                                                                                  \
  } while (0)

  cfgOpts[totalRows] = "statusIntervalMs";
  SET_CFG_VAL("%d", tsStatusIntervalMs);
  totalRows++;

  cfgOpts[totalRows] = "timezone";
  SET_CFG_VAL("%s", tsTimezoneStr);
  totalRows++;

  cfgOpts[totalRows] = "locale";
  SET_CFG_VAL("%s", tsLocale);
  totalRows++;

  cfgOpts[totalRows] = "charset";
  SET_CFG_VAL("%s", tsCharset);
  totalRows++;

  cfgOpts[totalRows] = "monitor";
  SET_CFG_VAL("%d", tsEnableMonitor);
  totalRows++;

  cfgOpts[totalRows] = "monitorInterval";
  SET_CFG_VAL("%d", tsMonitorInterval);
  totalRows++;

  cfgOpts[totalRows] = "slowLogThreshold";
  SET_CFG_VAL("%d", tsSlowLogThreshold);
  totalRows++;

  cfgOpts[totalRows] = "slowLogMaxLen";
  SET_CFG_VAL("%d", tsSlowLogMaxLen);
  totalRows++;

  char scopeStr[64] = {0};
  getSlowLogScopeString(tsSlowLogScope, scopeStr);
  cfgOpts[totalRows] = "slowLogScope";
  SET_CFG_VAL("%s", scopeStr);
  totalRows++;

#undef SET_CFG_VAL

  char buf[TSDB_CONFIG_OPTION_LEN + VARSTR_HEADER_SIZE] = {0};
  char bufVal[TSDB_CONFIG_VALUE_LEN + VARSTR_HEADER_SIZE] = {0};

  for (int32_t i = 0; i < totalRows; i++) {
    cols = 0;

    STR_WITH_MAXSIZE_TO_VARSTR(buf, cfgOpts[i], TSDB_CONFIG_OPTION_LEN);
    SColumnInfoData *pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
    TAOS_CHECK_GOTO(colDataSetVal(pColInfo, numOfRows, (const char *)buf, false), &lino, _OVER);

    if (needValue) {
      STR_WITH_MAXSIZE_TO_VARSTR(bufVal, cfgVals[i], TSDB_CONFIG_VALUE_LEN);
    }
    pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
    TAOS_CHECK_GOTO(colDataSetVal(pColInfo, numOfRows, needValue ? (const char *)bufVal : NULL, !needValue), &lino,
                    _OVER);

    numOfRows++;
  }

_OVER:
  if (code != 0) mError("failed to retrieve configs at line:%d since %s", lino, tstrerror(code));
  pShow->numOfRows += numOfRows;
  return numOfRows;
}

static void mndCancelGetNextConfig(SMnode *pMnode, void *pIter) {}

// Position of `vnodes` in dnodesSchema.
#define MND_DNODE_VNODES_COL_IDX 2

static bool mndSumDnodeVnodesFp(SMnode *pMnode, void *pObj, void *p1, void *p2, void *p3) {
  SVgObj    *pVgroup = pObj;
  SSHashObj *pMap = p1;
  int32_t   *pCode = p2;

  for (int32_t v = 0; v < pVgroup->replica; ++v) {
    int32_t  dnodeId = pVgroup->vnodeGid[v].dnodeId;
    int32_t *pNum = tSimpleHashGet(pMap, &dnodeId, sizeof(dnodeId));
    if (pNum != NULL) {
      (*pNum)++;
      continue;
    }
    int32_t one = 1;
    int32_t code = tSimpleHashPut(pMap, &dnodeId, sizeof(dnodeId), &one, sizeof(one));
    if (code != 0) {
      *pCode = code;
      return false;
    }
  }
  return true;
}

// Builds dnodeId -> vnode count once per page so that mndGetVnodesNum() does
// not walk the whole SDB_VGROUP table for every dnode row.
static int32_t mndBuildDnodeVnodesHash(SMnode *pMnode, SSHashObj **ppMap) {
  SSHashObj *pMap =
      tSimpleHashInit(sdbGetSize(pMnode->pSdb, SDB_DNODE), taosGetDefaultHashFunction(TSDB_DATA_TYPE_INT));
  if (pMap == NULL) {
    TAOS_RETURN(terrno);
  }

  int32_t code = 0;
  sdbTraverse(pMnode->pSdb, SDB_VGROUP, mndSumDnodeVnodesFp, pMap, &code, NULL);
  if (code != 0) {
    tSimpleHashCleanup(pMap);
    TAOS_RETURN(code);
  }

  *ppMap = pMap;
  TAOS_RETURN(code);
}

// The dnodeId -> vnode count map lives in pShow->pShowCache so it is built once and reused
// across pages instead of being rebuilt for every page.
static void mndFreeDnodeShowCache(void *p) {
  tSimpleHashCleanup((SSHashObj *)p);
}

static int32_t mndRetrieveDnodes(SRpcMsg *pReq, SShowObj *pShow, SSDataBlock *pBlock, int32_t rows) {
  SMnode    *pMnode = pReq->info.node;
  SSdb      *pSdb = pMnode->pSdb;
  int32_t    numOfRows = 0;
  int32_t    cols = 0;
  ESdbStatus objStatus = 0;
  SDnodeObj *pDnode = NULL;
  int64_t    curMs = taosGetTimestampMs();
  char       buf[TSDB_EP_LEN + VARSTR_HEADER_SIZE];
  int32_t    code = 0;
  int32_t    lino = 0;
  bool       needVnodes = mndShowColRequested(pShow, MND_DNODE_VNODES_COL_IDX);
  SSHashObj *pVnodes = (SSHashObj *)pShow->pShowCache;
  bool       vnodesCached = (pVnodes != NULL);

  if (needVnodes && pVnodes == NULL) {
    code = mndBuildDnodeVnodesHash(pMnode, &pVnodes);
    if (code != 0) {
      mError("failed to build dnode vnodes hash since %s", tstrerror(code));
      return code;
    }
    pShow->pShowCache = pVnodes;
    pShow->freeShowCache = mndFreeDnodeShowCache;
    vnodesCached = true;
  }

  while (numOfRows < rows) {
    pShow->pIter = sdbFetchAll(pSdb, SDB_DNODE, pShow->pIter, (void **)&pDnode, &objStatus, true);
    if (pShow->pIter == NULL) break;
    bool online = mndIsDnodeOnline(pDnode, curMs);

    cols = 0;

    SColumnInfoData *pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
    RETRIEVE_CHECK_GOTO(colDataSetVal(pColInfo, numOfRows, (const char *)&pDnode->id, false), pDnode, &lino, _OVER);

    STR_WITH_MAXSIZE_TO_VARSTR(buf, pDnode->ep, pShow->pMeta->pSchemas[cols].bytes);

    pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
    RETRIEVE_CHECK_GOTO(colDataSetVal(pColInfo, numOfRows, buf, false), pDnode, &lino, _OVER);

    pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
    if (needVnodes) {
      int32_t *pNum = tSimpleHashGet(pVnodes, &pDnode->id, sizeof(pDnode->id));
      int16_t  id = pNum != NULL ? (int16_t)(*pNum) : 0;
      RETRIEVE_CHECK_GOTO(colDataSetVal(pColInfo, numOfRows, (const char *)&id, false), pDnode, &lino, _OVER);
    } else {
      colDataSetNULL(pColInfo, numOfRows);
    }

    pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
    RETRIEVE_CHECK_GOTO(colDataSetVal(pColInfo, numOfRows, (const char *)&pDnode->numOfSupportVnodes, false), pDnode,
                        &lino, _OVER);

    const char *status = "ready";
    if (objStatus == SDB_STATUS_CREATING) status = "creating";
    if (objStatus == SDB_STATUS_DROPPING) status = "dropping";
    if (!online) {
      if (objStatus == SDB_STATUS_CREATING)
        status = "creating*";
      else if (objStatus == SDB_STATUS_DROPPING)
        status = "dropping*";
      else
        status = "offline";
    }

    STR_TO_VARSTR(buf, status);
    pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
    RETRIEVE_CHECK_GOTO(colDataSetVal(pColInfo, numOfRows, buf, false), pDnode, &lino, _OVER);

    pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
    RETRIEVE_CHECK_GOTO(colDataSetVal(pColInfo, numOfRows, (const char *)&pDnode->createdTime, false), pDnode, &lino,
                        _OVER);

    pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
    RETRIEVE_CHECK_GOTO(colDataSetVal(pColInfo, numOfRows, (const char *)&pDnode->rebootTime, false), pDnode, &lino,
                        _OVER);

    char *b = taosMemoryCalloc(VARSTR_HEADER_SIZE + strlen(offlineReason[pDnode->offlineReason]) + 1, 1);
    STR_TO_VARSTR(b, online ? "" : offlineReason[pDnode->offlineReason]);

    pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
    RETRIEVE_CHECK_GOTO(colDataSetVal(pColInfo, numOfRows, b, false), pDnode, &lino, _OVER);
    taosMemoryFreeClear(b);

#ifdef TD_ENTERPRISE
    STR_TO_VARSTR(buf, pDnode->machineId);
    pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
    RETRIEVE_CHECK_GOTO(colDataSetVal(pColInfo, numOfRows, buf, false), pDnode, &lino, _OVER);
#endif

    numOfRows++;
    sdbRelease(pSdb, pDnode);
  }

_OVER:
  if (code != 0) {
    mError("failed to retrieve dnodes at line:%d since %s", lino, tstrerror(code));
    if (!vnodesCached) tSimpleHashCleanup(pVnodes);
    return code;  // negative: propagate instead of silently truncating the page
  }
  if (!vnodesCached) tSimpleHashCleanup(pVnodes);

  pShow->numOfRows += numOfRows;
  return numOfRows;
}

static void mndCancelGetNextDnode(SMnode *pMnode, void *pIter) {
  SSdb *pSdb = pMnode->pSdb;
  sdbCancelFetchByType(pSdb, pIter, SDB_DNODE);
}

SArray *mndGetAllDnodeFqdns(SMnode *pMnode) {
  int32_t    code = 0;
  SDnodeObj *pObj = NULL;
  void      *pIter = NULL;
  SSdb      *pSdb = pMnode->pSdb;
  SArray    *fqdns = taosArrayInit(4, sizeof(void *));
  if (fqdns == NULL) {
    mError("failed to init fqdns array");
    return NULL;
  }

  while (1) {
    pIter = sdbFetch(pSdb, SDB_DNODE, pIter, (void **)&pObj);
    if (pIter == NULL) break;

    char *fqdn = taosStrdup(pObj->fqdn);
    if (fqdn == NULL) {
      sdbRelease(pSdb, pObj);
      mError("failed to strdup fqdn:%s", pObj->fqdn);

      code = terrno;
      break;
    }

    if (taosArrayPush(fqdns, &fqdn) == NULL) {
      mError("failed to fqdn into array, but continue at this time");
    }
    sdbRelease(pSdb, pObj);
  }

_error:
  if (code != 0) {
    for (int32_t i = 0; i < taosArrayGetSize(fqdns); i++) {
      char *pFqdn = (char *)taosArrayGetP(fqdns, i);
      taosMemoryFreeClear(pFqdn);
    }
    taosArrayDestroy(fqdns);
    fqdns = NULL;
  }

  return fqdns;
}

#if defined(TD_ENTERPRISE) && defined(TD_HAS_TAOSK)
#define MND_KEY_SYNC_ADDR_MAX       8
#define MND_KEY_SYNC_DNS_TTL_MS     60000
#define MND_KEY_SYNC_DNS_RETRY_MS   5000
#define MND_KEY_SYNC_DNS_MIN_GAP_MS 1000
#define MND_KEY_SYNC_DNS_CACHE_MAX  64

typedef struct {
  int32_t dnodeId;
  char    fqdn[TSDB_FQDN_LEN];
  int64_t expireAtMs;
  int32_t num;
  SIpAddr addrs[MND_KEY_SYNC_ADDR_MAX];
} SMndKeySyncDnsEntry;

// Resolution cache for the key-sync source check below. mndProcessKeySyncReq runs only on the single
// mnode write worker (mmHandle.c enqueues TDMT_MND_KEY_SYNC on the write queue), so the cache needs no
// lock. A forged frame can only ask about dnodes that are already registered in SDB and each
// (dnodeId, fqdn) is resolved at most once per TTL, so a flood cannot turn into an unbounded number of
// blocking DNS lookups on the management thread. If the table is full of live entries, at most one
// more lookup per MND_KEY_SYNC_DNS_MIN_GAP_MS is allowed and the rest fail closed.
static SMndKeySyncDnsEntry gMndKeySyncDnsCache[MND_KEY_SYNC_DNS_CACHE_MAX];
static int32_t              gMndKeySyncDnsNext = 0;
static int64_t              gMndKeySyncDnsLastOverflowMs = 0;

// Resolve a host to *all* of its addresses (A + AAAA). taosGetIpFromFqdn() keeps only the first
// getaddrinfo result, which would authorize one address per host and misjudge dual-stack, multi-A
// record and multi-NIC peers. IPv4-mapped IPv6 results are normalized to IPv4 exactly like
// uvGetSockInfo() normalizes the connection source (transSvr.c).
static int32_t mndKeySyncResolveFqdnAddrs(const char *fqdn, SIpAddr *pAddrs, int32_t maxAddrs, int32_t *pNum) {
  *pNum = 0;
  if (fqdn == NULL || fqdn[0] == '\0' || pAddrs == NULL || maxAddrs <= 0) {
    return TSDB_CODE_INVALID_PARA;
  }

#if defined(WINDOWS)
  WSADATA wsaData;
  if (WSAStartup(MAKEWORD(2, 2), &wsaData) != 0) {
    return TSDB_CODE_RPC_FQDN_ERROR;
  }
#endif

  struct addrinfo hints = {0};
  hints.ai_family = AF_UNSPEC;  // A + AAAA: the peer may connect from either family
  hints.ai_socktype = SOCK_STREAM;

  struct addrinfo *pRes = NULL;
  int32_t          rc = getaddrinfo(fqdn, NULL, &hints, &pRes);
  if (rc != 0 || pRes == NULL) {
#if defined(WINDOWS)
    WSACleanup();
#endif
    return TSDB_CODE_RPC_FQDN_ERROR;
  }

  int32_t num = 0;
  for (struct addrinfo *p = pRes; p != NULL && num < maxAddrs; p = p->ai_next) {
    SIpAddr addr = {0};
    if (p->ai_addr == NULL) continue;
    if (p->ai_family == AF_INET) {
      struct sockaddr_in *p4 = (struct sockaddr_in *)p->ai_addr;
      if (inet_ntop(AF_INET, &p4->sin_addr, addr.ipv4, sizeof(addr.ipv4)) == NULL) continue;
      addr.type = 0;
    } else if (p->ai_family == AF_INET6) {
      struct sockaddr_in6 *p6 = (struct sockaddr_in6 *)p->ai_addr;
      if (IN6_IS_ADDR_V4MAPPED(&p6->sin6_addr)) {
        struct in_addr v4 = {0};
        memcpy(&v4, ((const uint8_t *)&p6->sin6_addr) + 12, sizeof(v4));
        if (inet_ntop(AF_INET, &v4, addr.ipv4, sizeof(addr.ipv4)) == NULL) continue;
        addr.type = 0;
      } else {
        if (inet_ntop(AF_INET6, &p6->sin6_addr, addr.ipv6, sizeof(addr.ipv6)) == NULL) continue;
        addr.type = 1;
      }
    } else {
      continue;
    }

    bool dup = false;
    for (int32_t i = 0; i < num; ++i) {
      if (taosIpAddrIsEqual(&pAddrs[i], &addr)) {
        dup = true;
        break;
      }
    }
    if (!dup) pAddrs[num++] = addr;
  }

  freeaddrinfo(pRes);
#if defined(WINDOWS)
  WSACleanup();
#endif

  *pNum = num;
  return (num > 0) ? 0 : TSDB_CODE_RPC_FQDN_ERROR;
}

static int32_t mndKeySyncResolveDnodeAddrs(int32_t dnodeId, const char *fqdn, SIpAddr *pAddrs, int32_t *pNum) {
  int64_t              now = taosGetTimestampMs();
  SMndKeySyncDnsEntry *pSlot = NULL;
  SMndKeySyncDnsEntry *pFree = NULL;

  for (int32_t i = 0; i < MND_KEY_SYNC_DNS_CACHE_MAX; ++i) {
    SMndKeySyncDnsEntry *p = &gMndKeySyncDnsCache[i];
    if (p->dnodeId != 0 && p->dnodeId == dnodeId) {  // re-resolve in place when the fqdn changed
      pSlot = p;
      break;
    }
    if (pFree == NULL && (p->dnodeId == 0 || p->expireAtMs <= now)) {
      pFree = p;
    }
  }

  if (pSlot != NULL && pSlot->expireAtMs > now && strcmp(pSlot->fqdn, fqdn) == 0) {
    *pNum = pSlot->num;
    memcpy(pAddrs, pSlot->addrs, sizeof(SIpAddr) * pSlot->num);
    return (pSlot->num > 0) ? 0 : TSDB_CODE_RPC_FQDN_ERROR;
  }

  if (pSlot == NULL) {
    if (pFree != NULL) {
      pSlot = pFree;
    } else {
      if (now - gMndKeySyncDnsLastOverflowMs < MND_KEY_SYNC_DNS_MIN_GAP_MS) {
        *pNum = 0;
        return TSDB_CODE_RPC_FQDN_ERROR;  // flood against an oversized dnode set: fail closed, do not resolve
      }
      gMndKeySyncDnsLastOverflowMs = now;
      pSlot = &gMndKeySyncDnsCache[gMndKeySyncDnsNext++ % MND_KEY_SYNC_DNS_CACHE_MAX];
    }
  }

  int32_t num = 0;
  int32_t code = mndKeySyncResolveFqdnAddrs(fqdn, pSlot->addrs, MND_KEY_SYNC_ADDR_MAX, &num);
  pSlot->dnodeId = dnodeId;
  tstrncpy(pSlot->fqdn, fqdn, sizeof(pSlot->fqdn));
  pSlot->num = (code == 0) ? num : 0;
  pSlot->expireAtMs = now + ((code == 0) ? MND_KEY_SYNC_DNS_TTL_MS : MND_KEY_SYNC_DNS_RETRY_MS);
  memcpy(pAddrs, pSlot->addrs, sizeof(SIpAddr) * pSlot->num);
  *pNum = pSlot->num;
  return code;
}

// [SECURITY] Authenticate the key-sync requester before any master key is built into a response.
//
// SKeySyncReq only carries a *claimed* dnodeId: the RPC transport never verifies a password and does
// not require a CONNECT handshake for non-CONNECT message types, and mndProcessRpcMsg consults tokens
// only for isToken connections (mndMain.c). Any peer able to reach port 6030 can therefore forge this
// frame, and taosBuildKeySyncRsp() hands out tsSvrKey/tsDbKey/tsCfgKey/tsMetaKey/tsDataKey to whoever
// merely claims a different fingerprint/keyVersion. Anchor the frame to the network location of the
// dnode it claims to be: the dnodeId must exist in SDB and the connection source address must be one
// of the addresses the registered fqdn resolves to (A + AAAA, cache above), exactly like the user ip
// white list build does.
static int32_t mndCheckKeySyncSource(SMnode *pMnode, const SRpcMsg *pReq, const SKeySyncReq *pReqBody) {
  SDnodeObj *pDnode = mndAcquireDnode(pMnode, pReqBody->dnodeId);
  if (pDnode == NULL) {
    // Same code as a source mismatch: do not tell an unauthenticated peer whether the claimed dnode
    // exists. The real reason goes to the server log only.
    mError("key sync req from %s:%u rejected, claimed dnode:%d is not registered, reason:%s",
           IP_ADDR_STR(&pReq->info.conn.cliAddr), pReq->info.conn.cliAddr.port, pReqBody->dnodeId, tstrerror(terrno));
    // mndProcessRpcMsg() returns through TAOS_RETURN(code) (mndMain.c), which sets terrno to the
    // handler return code before mmProcessRpcMsg() applies `if (code != 0 && terrno != 0) code =
    // terrno;`, so on the current dispatch chain the wire code is the handler return code and the two
    // rejections are already indistinguishable. Keep the explicit pin as defense in depth: the wire
    // code then stays the unified rejection code even if the dispatch chain stops reusing the handler
    // code as terrno. mndAcquireDnode() leaves MND_DNODE_NOT_EXIST (or its creating/dropping variant)
    // in terrno here; it reaches the log above, not the peer.
    terrno = TSDB_CODE_MND_AUTH_FAILURE;
    return TSDB_CODE_MND_AUTH_FAILURE;
  }

  int32_t dnodeId = pDnode->id;
  char    fqdn[TSDB_FQDN_LEN] = {0};
  tstrncpy(fqdn, pDnode->fqdn, sizeof(fqdn));
  mndReleaseDnode(pMnode, pDnode);

  SIpAddr addrs[MND_KEY_SYNC_ADDR_MAX] = {0};
  int32_t num = 0;
  int32_t code = mndKeySyncResolveDnodeAddrs(dnodeId, fqdn, addrs, &num);
  if (code == 0) {
    for (int32_t i = 0; i < num; ++i) {
      if (taosIpAddrIsEqual(&addrs[i], (SIpAddr *)&pReq->info.conn.cliAddr)) {
        return 0;
      }
    }
  }

  mError("key sync req from %s:%u rejected, source is not an address of registered dnode:%d fqdn:%s, reason:%s",
         IP_ADDR_STR(&pReq->info.conn.cliAddr), pReq->info.conn.cliAddr.port, dnodeId, fqdn,
         (code == 0) ? tstrerror(TSDB_CODE_MND_AUTH_FAILURE) : tstrerror(code));
  // Same defense-in-depth pin as the not-registered branch. TAOS_RETURN(code) in mndProcessRpcMsg()
  // already sets terrno to this handler code, so the wire code is unified with or without the pin;
  // the pin keeps that property if the dispatch chain ever stops overwriting terrno with the code.
  terrno = TSDB_CODE_MND_AUTH_FAILURE;
  return TSDB_CODE_MND_AUTH_FAILURE;
}
#endif

static int32_t mndProcessKeySyncReq(SRpcMsg *pReq) {
  SMnode     *pMnode = pReq->info.node;
  SKeySyncReq req = {0};
  SKeySyncRsp rsp = {0};
  int32_t     code = TSDB_CODE_SUCCESS;

  code = tDeserializeSKeySyncReq(pReq->pCont, pReq->contLen, &req);
  if (code != 0) {
    mError("failed to deserialize key sync req, since %s", tstrerror(code));
    goto _OVER;
  }

  mInfo("received key sync req from dnode:%d, keyVersion:%d", req.dnodeId, req.keyVersion);

#if defined(TD_ENTERPRISE) && defined(TD_HAS_TAOSK)
  code = mndCheckKeySyncSource(pMnode, pReq, &req);
  if (code != 0) {
    goto _OVER;
  }

  // Kept for dnodes of older versions; current dnodes sync keys directly with the authority dnode.
  code = taosBuildKeySyncRsp(&req, &rsp);
  if (code != 0) {
    mWarn("dnode:%d key sync req rejected since %s", req.dnodeId, tstrerror(code));
    goto _OVER;
  }
  mInfo("dnode:%d key sync done, needUpdate:%d, version:%d fp:%.8s", req.dnodeId, rsp.needUpdate, rsp.keyVersion,
        rsp.fingerprint);
#else
  // Community edition - no encryption support
  mWarn("enterprise features not enabled, key sync not supported");
  rsp.keyVersion = 0;
  rsp.needUpdate = 0;
#endif

  int32_t contLen = tSerializeSKeySyncRsp(NULL, 0, &rsp);
  if (contLen < 0) {
    code = contLen;
    goto _OVER;
  }

  void *pHead = rpcMallocCont(contLen);
  if (pHead == NULL) {
    code = TSDB_CODE_OUT_OF_MEMORY;
    goto _OVER;
  }

  contLen = tSerializeSKeySyncRsp(pHead, contLen, &rsp);
  if (contLen < 0) {
    rpcFreeCont(pHead);
    code = contLen;
    goto _OVER;
  }

  pReq->info.rspLen = contLen;
  pReq->info.rsp = pHead;

_OVER:
  if (code != 0) {
    mError("failed to process key sync req, since %s", tstrerror(code));
  }
  return code;
}

static int32_t mndProcessKeySyncRsp(SRpcMsg *pReq) { return 0; }

static SDnodeObj *getDnodeObjByType(void *p, ESdbType type) {
  if (p == NULL) return NULL;

  switch (type) {
    case SDB_DNODE:
      return (SDnodeObj *)p;
    case SDB_QNODE:
      return ((SQnodeObj *)p)->pDnode;
    case SDB_SNODE:
      return ((SSnodeObj *)p)->pDnode;
    case SDB_BNODE:
      return ((SBnodeObj *)p)->pDnode;
    default:
      break;
  }
  return NULL;
}
static int32_t mndGetAllNodeAddrByType(SMnode *pMnode, ESdbType type, SArray *pAddr) {
  int32_t lino = 0;
  SSdb   *pSdb = pMnode->pSdb;
  void   *pIter = NULL;
  int32_t code = 0;

  while (1) {
    void *pObj = NULL;
    pIter = sdbFetch(pSdb, type, pIter, (void **)&pObj);
    if (pIter == NULL) break;

    SDnodeObj *pDnodeObj = getDnodeObjByType(pObj, type);
    if (pDnodeObj == NULL) {
      mError("null dnode object for type:%d", type);
      sdbRelease(pSdb, pObj);
      continue;
    }

    SEpSet epSet = mndGetDnodeEpset(pDnodeObj);
    if (taosArrayPush(pAddr, &epSet) == NULL) {
      mError("failed to push addr into array");
      sdbRelease(pSdb, pObj);
      TAOS_CHECK_GOTO(terrno, &lino, _exit);
    }
    sdbRelease(pSdb, pObj);
  }

_exit:
  return code;
}

static int32_t mndGetAllNodeAddr(SMnode *pMnode, SArray *pAddr) {
  int32_t lino = 0;
  int32_t code = 0;
  if (pMnode == NULL || pAddr == NULL) {
    TAOS_CHECK_GOTO(TSDB_CODE_INVALID_PARA, &lino, _error);
  }

  code = mndGetAllNodeAddrByType(pMnode, SDB_QNODE, pAddr);
  TAOS_CHECK_GOTO(code, &lino, _error);

  code = mndGetAllNodeAddrByType(pMnode, SDB_SNODE, pAddr);
  TAOS_CHECK_GOTO(code, &lino, _error);

  code = mndGetAllNodeAddrByType(pMnode, SDB_BNODE, pAddr);
  TAOS_CHECK_GOTO(code, &lino, _error);

  code = mndGetAllNodeAddrByType(pMnode, SDB_DNODE, pAddr);
  TAOS_CHECK_GOTO(code, &lino, _error);

_error:
  return code;
}

static int32_t mndProcessUpdateDnodeReloadTls(SRpcMsg *pReq) {
  int32_t code = 0;

  SMnode *pMnode = pReq->info.node;
  void   *pIter = NULL;
  SSdb   *pSdb = pMnode->pSdb;
  mInfo("start to reload dnode tls config");

  SMCfgDnodeReq req = {0};
  if ((code = tDeserializeSMCfgDnodeReq(pReq->pCont, pReq->contLen, &req)) != 0) {
    goto _OVER;
  }

  if ((code = mndCheckOperPrivilege(pMnode, RPC_MSG_USER(pReq), RPC_MSG_TOKEN(pReq), MND_OPER_ALTER_DNODE_RELOAD_TLS)) != 0) {
    goto _OVER;
  }

  SArray *pAddr = taosArrayInit(4, sizeof(SEpSet));
  if (pAddr == NULL) {
    TAOS_CHECK_GOTO(terrno, NULL, _OVER);
  }

  code = mndGetAllNodeAddr(pMnode, pAddr);

  for (int32_t i = 0; i < taosArrayGetSize(pAddr); i++) {
    SEpSet *pEpSet = (SEpSet *)taosArrayGet(pAddr, i);
    SRpcMsg rpcMsg = {.msgType = TDMT_DND_RELOAD_DNODE_TLS, .pCont = NULL, .contLen = 0};
    code = tmsgSendReq(pEpSet, &rpcMsg);
    if (code != 0) {
      mError("failed to send reload tls req to dnode addr:%s since %s", pEpSet->eps[0].fqdn, tstrerror(code));
    }
  }

_OVER:
  tFreeSMCfgDnodeReq(&req);
  taosArrayDestroy(pAddr);
  return code;
}

static int32_t mndProcessReloadDnodeTlsRsp(SRpcMsg *pRsp) {
  int32_t code = 0;
  if (pRsp->code != 0) {
    mError("failed to reload dnode tls config since %s", tstrerror(pRsp->code));
  } else {
    mInfo("succeed to reload dnode tls config");
  }
  return code;
}

static int32_t mndProcessAlterEncryptKeyReqImpl(SRpcMsg *pReq, SMAlterEncryptKeyReq *pAlterReq) {
  int32_t code = 0;
  SMnode *pMnode = pReq->info.node;
  SSdb   *pSdb = pMnode->pSdb;
  void   *pIter = NULL;

  const STraceId *trace = &pReq->info.traceId;

  // Validate key type
  if (pAlterReq->keyType != 0 && pAlterReq->keyType != 1) {
    mGError("msg:%p, failed to alter encrypt key since invalid key type:%d, must be 0 (SVR_KEY) or 1 (DB_KEY)", pReq,
            pAlterReq->keyType);
    return TSDB_CODE_INVALID_PARA;
  }

  // Validate new key length
  int32_t klen = strlen(pAlterReq->newKey);
  if (klen > ENCRYPT_KEY_LEN || klen < ENCRYPT_KEY_LEN_MIN) {
    mGError("msg:%p, failed to alter encrypt key since invalid key length:%d, valid range:[%d, %d]", pReq, klen,
            ENCRYPT_KEY_LEN_MIN, ENCRYPT_KEY_LEN);
    return TSDB_CODE_DNODE_INVALID_ENCRYPT_KLEN;
  }

  // Prepare SMAlterEncryptKeyReq for distribution to dnodes
  SMAlterEncryptKeyReq alterKeyReq = {0};
  alterKeyReq.keyType = pAlterReq->keyType;
  tstrncpy(alterKeyReq.newKey, pAlterReq->newKey, sizeof(alterKeyReq.newKey));
  alterKeyReq.sqlLen = 0;
  alterKeyReq.sql = NULL;

  // Send request to all online dnodes
  while (1) {
    SDnodeObj *pDnode = NULL;
    pIter = sdbFetch(pSdb, SDB_DNODE, pIter, (void **)&pDnode);
    if (pIter == NULL) break;

    if (pDnode->offlineReason != DND_REASON_ONLINE) {
      mGWarn("msg:%p, do not send alter encrypt_key req since dnode:%d in offline state:%s", pReq, pDnode->id,
             offlineReason[pDnode->offlineReason]);
      sdbRelease(pSdb, pDnode);
      continue;
    }

    SEpSet  epSet = mndGetDnodeEpset(pDnode);
    int32_t bufLen = tSerializeSMAlterEncryptKeyReq(NULL, 0, &alterKeyReq);
    void   *pBuf = rpcMallocCont(bufLen);

    if (pBuf != NULL) {
      if ((bufLen = tSerializeSMAlterEncryptKeyReq(pBuf, bufLen, &alterKeyReq)) <= 0) {
        code = bufLen;
        sdbRelease(pSdb, pDnode);
        goto _exit;
      }
      // Second-hop broadcast: use the DND message so each DNODE module applies the local key update.
      // Do not use TDMT_MND_ALTER_ENCRYPT_KEY, which is the client-to-mnode first-hop message; remote
      // mnode modules would process it as a first hop again, causing misrouting and broadcast storms.
      SRpcMsg rpcMsg = {.msgType = TDMT_DND_ALTER_ENCRYPT_KEY, .pCont = pBuf, .contLen = bufLen};
      int32_t ret = tmsgSendReq(&epSet, &rpcMsg);
      if (ret != 0) {
        mGError("msg:%p, failed to send alter encrypt_key req to dnode:%d, error:%s", pReq, pDnode->id, tstrerror(ret));
      } else {
        mGInfo("msg:%p, send alter encrypt_key req to dnode:%d, keyType:%d", pReq, pDnode->id, pAlterReq->keyType);
      }
    }

    sdbRelease(pSdb, pDnode);
  }

  // Note: mnode runs on dnode, so the local keys will be updated by dnode itself
  // when it receives the alter encrypt key request from mnode
  mGInfo("msg:%p, successfully sent alter encrypt key request to all dnodes, keyType:%d", pReq, pAlterReq->keyType);

_exit:
  if (code != 0) {
    if (terrno == 0) terrno = code;
  }
  return code;
}

static int32_t mndProcessAlterEncryptKeyReq(SRpcMsg *pReq) {
  SMnode              *pMnode = pReq->info.node;
  SMAlterEncryptKeyReq alterReq = {0};
  int32_t              code = TSDB_CODE_SUCCESS;
  int32_t              lino = 0;

  // Check privilege - only admin can alter encryption keys
  TAOS_CHECK_GOTO(mndCheckOperPrivilege(pMnode, pReq->info.conn.user, RPC_MSG_TOKEN(pReq), MND_OPER_CONFIG_DNODE),
                  &lino, _OVER);

  // Deserialize request
  code = tDeserializeSMAlterEncryptKeyReq(pReq->pCont, pReq->contLen, &alterReq);
  if (code != 0) {
    mError("failed to deserialize alter encrypt key req, since %s", tstrerror(code));
    goto _OVER;
  }

  mInfo("received alter encrypt key req, keyType:%d", alterReq.keyType);

#if defined(TD_ENTERPRISE) && defined(TD_HAS_TAOSK)
  // Process and distribute to all dnodes
  code = mndProcessAlterEncryptKeyReqImpl(pReq, &alterReq);
  if (code == 0) {
    // Audit log
    auditRecord(pReq, pMnode->clusterId, "alterEncryptKey", "", alterReq.keyType == 0 ? "SVR_KEY" : "DB_KEY",
                alterReq.sql, alterReq.sqlLen, 0, 0);
  }
#else
  // Community edition - no encryption support
  mError("encryption key management is only available in enterprise edition");
  code = TSDB_CODE_OPS_NOT_SUPPORT;
#endif

_OVER:
  if (code != 0 && code != TSDB_CODE_ACTION_IN_PROGRESS) {
    mError("failed to alter encrypt key, keyType:%d, since %s", alterReq.keyType, tstrerror(code));
  }

  tFreeSMAlterEncryptKeyReq(&alterReq);
  TAOS_RETURN(code);
}

static int32_t mndProcessAlterKeyExpirationReqImpl(SRpcMsg *pReq, SMAlterKeyExpirationReq *pAlterReq) {
  int32_t code = 0;
  SMnode *pMnode = pReq->info.node;
  SSdb   *pSdb = pMnode->pSdb;
  void   *pIter = NULL;

  const STraceId *trace = &pReq->info.traceId;

  // Validate days value
  if (pAlterReq->days < 0) {
    mGError("msg:%p, failed to alter key expiration since invalid days:%d, must be >= 0", pReq, pAlterReq->days);
    return TSDB_CODE_INVALID_PARA;
  }

  // Validate strategy
  if (strlen(pAlterReq->strategy) == 0) {
    mGError("msg:%p, failed to alter key expiration since empty strategy", pReq);
    return TSDB_CODE_INVALID_PARA;
  }

  // Prepare SMAlterKeyExpirationReq for distribution to dnodes
  SMAlterKeyExpirationReq alterReq = {0};
  alterReq.days = pAlterReq->days;
  tstrncpy(alterReq.strategy, pAlterReq->strategy, sizeof(alterReq.strategy));
  alterReq.sqlLen = 0;
  alterReq.sql = NULL;

  // Send request to all online dnodes
  while (1) {
    SDnodeObj *pDnode = NULL;
    pIter = sdbFetch(pSdb, SDB_DNODE, pIter, (void **)&pDnode);
    if (pIter == NULL) break;

    if (pDnode->offlineReason != DND_REASON_ONLINE) {
      mGWarn("msg:%p, do not send alter key_expiration req since dnode:%d in offline state:%s", pReq, pDnode->id,
             offlineReason[pDnode->offlineReason]);
      sdbRelease(pSdb, pDnode);
      continue;
    }

    SEpSet  epSet = mndGetDnodeEpset(pDnode);
    int32_t bufLen = tSerializeSMAlterKeyExpirationReq(NULL, 0, &alterReq);
    void   *pBuf = rpcMallocCont(bufLen);

    if (pBuf != NULL) {
      if ((bufLen = tSerializeSMAlterKeyExpirationReq(pBuf, bufLen, &alterReq)) <= 0) {
        code = bufLen;
        sdbRelease(pSdb, pDnode);
        goto _exit;
      }
      // Second-hop broadcast: use the DND message so each DNODE module applies the local expiry update.
      SRpcMsg rpcMsg = {.msgType = TDMT_DND_ALTER_KEY_EXPIRATION, .pCont = pBuf, .contLen = bufLen};
      int32_t ret = tmsgSendReq(&epSet, &rpcMsg);
      if (ret != 0) {
        mGError("msg:%p, failed to send alter key_expiration req to dnode:%d, error:%s", pReq, pDnode->id,
                tstrerror(ret));
      } else {
        mGInfo("msg:%p, send alter key_expiration req to dnode:%d, days:%d, strategy:%s", pReq, pDnode->id,
               pAlterReq->days, pAlterReq->strategy);
      }
    }

    sdbRelease(pSdb, pDnode);
  }

  mGInfo("msg:%p, successfully sent alter key expiration request to all dnodes, days:%d, strategy:%s", pReq,
         pAlterReq->days, pAlterReq->strategy);

_exit:
  if (code != 0) {
    if (terrno == 0) terrno = code;
  }
  return code;
}

static int32_t mndProcessAlterKeyExpirationReq(SRpcMsg *pReq) {
  SMnode                 *pMnode = pReq->info.node;
  SMAlterKeyExpirationReq alterReq = {0};
  int32_t                 code = TSDB_CODE_SUCCESS;
  int32_t                 lino = 0;

  // Check privilege - only admin can alter key expiration
  TAOS_CHECK_GOTO(mndCheckOperPrivilege(pMnode, pReq->info.conn.user, RPC_MSG_TOKEN(pReq), MND_OPER_CONFIG_DNODE),
                  &lino, _OVER);

  // Deserialize request
  code = tDeserializeSMAlterKeyExpirationReq(pReq->pCont, pReq->contLen, &alterReq);
  if (code != 0) {
    mError("failed to deserialize alter key expiration req, since %s", tstrerror(code));
    goto _OVER;
  }

  mInfo("received alter key expiration req, days:%d, strategy:%s", alterReq.days, alterReq.strategy);

#if defined(TD_ENTERPRISE) && defined(TD_HAS_TAOSK)
  // Process and distribute to all dnodes
  code = mndProcessAlterKeyExpirationReqImpl(pReq, &alterReq);
  if (code == 0) {
    // Audit log
    char detail[128];
    snprintf(detail, sizeof(detail), "%d DAYS %s", alterReq.days, alterReq.strategy);
    auditRecord(pReq, pMnode->clusterId, "alterKeyExpiration", "", detail, alterReq.sql, alterReq.sqlLen, 0, 0);
  }
#else
  // Community edition - no encryption support
  mError("key expiration management is only available in enterprise edition");
  code = TSDB_CODE_OPS_NOT_SUPPORT;
#endif

_OVER:
  if (code != 0 && code != TSDB_CODE_ACTION_IN_PROGRESS) {
    mError("failed to alter key expiration, days:%d, strategy:%s, since %s", alterReq.days, alterReq.strategy,
           tstrerror(code));
  }

  tFreeSMAlterKeyExpirationReq(&alterReq);
  TAOS_RETURN(code);
}
