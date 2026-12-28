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
#include "mndCluster.h"
#include "mndCq.h"
#include "mndDb.h"
#include "mndDnode.h"
#include "mndDump.h"
#include "mndInt.h"
#include "mndShow.h"
#include "mndStb.h"
#include "mndSync.h"
#include "mndVgroup.h"
#include "mndArbGroup.h"
#include "mmInt.h"
#include "sdb.h"
#include "tconfig.h"
#include "tjson.h"
#include "tbase64.h"
#include "ttypes.h"

#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wunused-result"

void reportStartup(const char *name, const char *desc) {}
void sendRsp(SRpcMsg *pMsg) { rpcFreeCont(pMsg->pCont); }

int32_t sendReq(const SEpSet *pEpSet, SRpcMsg *pMsg) {
  int32_t code = 0;
  code = TSDB_CODE_INVALID_PTR;
  TAOS_RETURN(code);
}
int32_t sendSyncReq(const SEpSet *pEpSet, SRpcMsg *pMsg) {
  int32_t code = 0;
  code = TSDB_CODE_INVALID_PTR;
  TAOS_RETURN(code);
}

char *i642str(int64_t val) {
  static threadlocal char str[24] = {0};
  (void)snprintf(str, sizeof(str), "%" PRId64, val);
  return str;
}

static void dumpDnodeFields(SDnodeObj *p, SJson *fields) {
  (void)tjsonAddStringToObject(fields, "id", i642str(p->id));
  (void)tjsonAddStringToObject(fields, "createdTime", i642str(p->createdTime));
  (void)tjsonAddStringToObject(fields, "updateTime", i642str(p->updateTime));
  (void)tjsonAddStringToObject(fields, "port", i642str(p->port));
  (void)tjsonAddStringToObject(fields, "fqdn", p->fqdn);
}

static void dumpMnodeFields(SMnodeObj *p, SJson *fields) {
  (void)tjsonAddStringToObject(fields, "id", i642str(p->id));
  (void)tjsonAddStringToObject(fields, "createdTime", i642str(p->createdTime));
  (void)tjsonAddStringToObject(fields, "updateTime", i642str(p->updateTime));
  (void)tjsonAddStringToObject(fields, "role", i642str(p->role));
}

static void dumpClusterFields(SClusterObj *p, SJson *fields) {
  (void)tjsonAddStringToObject(fields, "id", i642str(p->id));
  (void)tjsonAddStringToObject(fields, "createdTime", i642str(p->createdTime));
  (void)tjsonAddStringToObject(fields, "updateTime", i642str(p->updateTime));
  (void)tjsonAddStringToObject(fields, "name", p->name);
  (void)tjsonAddStringToObject(fields, "upTime", i642str(p->upTime));
}

static void dumpVgroupFields(SVgObj *p, SJson *fields) {
  (void)tjsonAddStringToObject(fields, "vgId", i642str(p->vgId));
  (void)tjsonAddStringToObject(fields, "createdTime", i642str(p->createdTime));
  (void)tjsonAddStringToObject(fields, "updateTime", i642str(p->updateTime));
  (void)tjsonAddStringToObject(fields, "version", i642str(p->version));
  (void)tjsonAddStringToObject(fields, "hashBegin", i642str(p->hashBegin));
  (void)tjsonAddStringToObject(fields, "hashEnd", i642str(p->hashEnd));
  (void)tjsonAddStringToObject(fields, "db", p->dbName);
  (void)tjsonAddStringToObject(fields, "dbUid", i642str(p->dbUid));
  (void)tjsonAddStringToObject(fields, "isTsma", i642str(p->isTsma));
  (void)tjsonAddStringToObject(fields, "replica", i642str(p->replica));
  SJson *replicas = tjsonAddArrayToObject(fields, "replicas");
  for (int32_t i = 0; i < p->replica; ++i) {
    SJson *r = tjsonCreateObject();
    (void)tjsonAddItemToArray(replicas, r);
    (void)tjsonAddStringToObject(r, "dnodeId", i642str(p->vnodeGid[i].dnodeId));
  }
  (void)tjsonAddStringToObject(fields, "syncConfChangeVer", i642str(p->syncConfChangeVer));
}

static void dumpConfigFields(SConfigObj *p, SJson *fields) {
  (void)tjsonAddStringToObject(fields, "name", p->name);
  (void)tjsonAddStringToObject(fields, "dtype", i642str(p->dtype));
  switch (p->dtype) {
    case CFG_DTYPE_BOOL:   (void)tjsonAddStringToObject(fields, "value", i642str(p->bval)); break;
    case CFG_DTYPE_INT32:  (void)tjsonAddStringToObject(fields, "value", i642str(p->i32));  break;
    case CFG_DTYPE_INT64:  (void)tjsonAddStringToObject(fields, "value", i642str(p->i64));  break;
    case CFG_DTYPE_FLOAT:
    case CFG_DTYPE_DOUBLE: {
      char buf[32] = {0};
      (void)snprintf(buf, sizeof(buf), "%f", p->fval);
      (void)tjsonAddStringToObject(fields, "value", buf);
      break;
    }
    default: /* STRING/DIR/LOCALE/CHARSET/TIMEZONE */
      (void)tjsonAddStringToObject(fields, "value", p->str ? p->str : "");
      break;
  }
}

static void dumpCompactFields(SCompactObj *p, SJson *fields) {
  (void)tjsonAddStringToObject(fields, "compactId", i642str(p->compactId));
  (void)tjsonAddStringToObject(fields, "dbname", p->dbname);
  (void)tjsonAddStringToObject(fields, "startTime", i642str(p->startTime));
  SJson *details = tjsonAddArrayToObject(fields, "compactDetail");
  int32_t dn = (p->compactDetail != NULL) ? (int32_t)taosArrayGetSize(p->compactDetail) : 0;
  for (int32_t i = 0; i < dn; ++i) {
    SCompactDetailObj *d = taosArrayGet(p->compactDetail, i);
    SJson *dj = tjsonCreateObject();
    (void)tjsonAddItemToArray(details, dj);
    (void)tjsonAddStringToObject(dj, "compactDetailId", i642str(d->compactDetailId));
    (void)tjsonAddStringToObject(dj, "compactId", i642str(d->compactId));
    (void)tjsonAddStringToObject(dj, "vgId", i642str(d->vgId));
    (void)tjsonAddStringToObject(dj, "dnodeId", i642str(d->dnodeId));
    (void)tjsonAddStringToObject(dj, "numberFileset", i642str(d->numberFileset));
    (void)tjsonAddStringToObject(dj, "finished", i642str(d->finished));
    (void)tjsonAddStringToObject(dj, "startTime", i642str(d->startTime));
    (void)tjsonAddStringToObject(dj, "newNumberFileset", i642str(d->newNumberFileset));
    (void)tjsonAddStringToObject(dj, "newFinished", i642str(d->newFinished));
    (void)tjsonAddStringToObject(dj, "progress", i642str(d->progress));
    (void)tjsonAddStringToObject(dj, "remainingTime", i642str(d->remainingTime));
  }
}

static void dumpUserFields(SUserObj *p, SJson *fields) {
  // Scalar, human-readable view ONLY. Privileges live in an opaque encoded
  // blob inside the raw record and are preserved losslessly via rawData;
  // they are intentionally NOT reconstructed from these fields on import.
  (void)tjsonAddStringToObject(fields, "name", p->user);
  (void)tjsonAddStringToObject(fields, "acct", p->acct);
  (void)tjsonAddStringToObject(fields, "createdTime", i642str(p->createdTime));
  (void)tjsonAddStringToObject(fields, "updateTime", i642str(p->updateTime));
  (void)tjsonAddStringToObject(fields, "superUser", i642str(p->superUser));
  (void)tjsonAddStringToObject(fields, "authVersion", i642str(p->authVersion));
  (void)tjsonAddStringToObject(fields, "passVersion", i642str(p->passVersion));
}

static void dumpDbFields(SDbObj *p, SJson *fields) {
  (void)tjsonAddStringToObject(fields, "name", mndGetDbStr(p->name));
  (void)tjsonAddStringToObject(fields, "acct", p->acct);
  (void)tjsonAddStringToObject(fields, "createUser", p->createUser);
  (void)tjsonAddStringToObject(fields, "createdTime", i642str(p->createdTime));
  (void)tjsonAddStringToObject(fields, "updateTime", i642str(p->updateTime));
  (void)tjsonAddStringToObject(fields, "uid", i642str(p->uid));
  (void)tjsonAddStringToObject(fields, "cfgVersion", i642str(p->cfgVersion));
  (void)tjsonAddStringToObject(fields, "vgVersion", i642str(p->vgVersion));
  (void)tjsonAddStringToObject(fields, "numOfVgroups", i642str(p->cfg.numOfVgroups));
  (void)tjsonAddStringToObject(fields, "numOfStables", i642str(p->cfg.numOfStables));
  (void)tjsonAddStringToObject(fields, "buffer", i642str(p->cfg.buffer));
  (void)tjsonAddStringToObject(fields, "pageSize", i642str(p->cfg.pageSize));
  (void)tjsonAddStringToObject(fields, "pages", i642str(p->cfg.pages));
  (void)tjsonAddStringToObject(fields, "cacheLastSize", i642str(p->cfg.cacheLastSize));
  (void)tjsonAddStringToObject(fields, "daysPerFile", i642str(p->cfg.daysPerFile));
  (void)tjsonAddStringToObject(fields, "daysToKeep0", i642str(p->cfg.daysToKeep0));
  (void)tjsonAddStringToObject(fields, "daysToKeep1", i642str(p->cfg.daysToKeep1));
  (void)tjsonAddStringToObject(fields, "daysToKeep2", i642str(p->cfg.daysToKeep2));
  (void)tjsonAddStringToObject(fields, "minRows", i642str(p->cfg.minRows));
  (void)tjsonAddStringToObject(fields, "maxRows", i642str(p->cfg.maxRows));
  (void)tjsonAddStringToObject(fields, "precision", i642str(p->cfg.precision));
  (void)tjsonAddStringToObject(fields, "compression", i642str(p->cfg.compression));
  (void)tjsonAddStringToObject(fields, "encryptAlgorithm", i642str(p->cfg.encryptAlgorithm));
  (void)tjsonAddStringToObject(fields, "replications", i642str(p->cfg.replications));
  (void)tjsonAddStringToObject(fields, "strict", i642str(p->cfg.strict));
  (void)tjsonAddStringToObject(fields, "cacheLast", i642str(p->cfg.cacheLast));
  (void)tjsonAddStringToObject(fields, "hashMethod", i642str(p->cfg.hashMethod));
  (void)tjsonAddStringToObject(fields, "hashPrefix", i642str(p->cfg.hashPrefix));
  (void)tjsonAddStringToObject(fields, "hashSuffix", i642str(p->cfg.hashSuffix));
  (void)tjsonAddStringToObject(fields, "sstTrigger", i642str(p->cfg.sstTrigger));
  (void)tjsonAddStringToObject(fields, "tsdbPageSize", i642str(p->cfg.tsdbPageSize));
  (void)tjsonAddStringToObject(fields, "schemaless", i642str(p->cfg.schemaless));
  (void)tjsonAddStringToObject(fields, "walLevel", i642str(p->cfg.walLevel));
  (void)tjsonAddStringToObject(fields, "walFsyncPeriod", i642str(p->cfg.walFsyncPeriod));
  (void)tjsonAddStringToObject(fields, "walRetentionPeriod", i642str(p->cfg.walRetentionPeriod));
  (void)tjsonAddStringToObject(fields, "walRetentionSize", i642str(p->cfg.walRetentionSize));
  (void)tjsonAddStringToObject(fields, "walRollPeriod", i642str(p->cfg.walRollPeriod));
  (void)tjsonAddStringToObject(fields, "walSegmentSize", i642str(p->cfg.walSegmentSize));
}

// Serialize an SArbGroup into human-readable, editable JSON fields so operators
// can inspect/modify arbgroup state offline (consumed by mndModifySdb's overlay
// path on import). vgId is the sdb primary key; it is intentionally emitted as a
// read-only reference only and is NOT overlaid back on import (see overlayArbGroup).
static void dumpArbGroupFields(SArbGroup *p, SJson *fields) {
  (void)tjsonAddStringToObject(fields, "vgId", i642str(p->vgId));
  (void)tjsonAddStringToObject(fields, "dbUid", i642str(p->dbUid));
  for (int32_t i = 0; i < TSDB_ARB_GROUP_MEMBER_NUM; ++i) {
    char            key[32] = {0};
    SArbGroupMember *m = &p->members[i];
    (void)snprintf(key, sizeof(key), "member%d.dnodeId", i);
    (void)tjsonAddStringToObject(fields, key, i642str(m->info.dnodeId));
    (void)snprintf(key, sizeof(key), "member%d.token", i);
    char tok[TSDB_ARB_TOKEN_SIZE + 1] = {0};
    (void)memcpy(tok, m->state.token, TSDB_ARB_TOKEN_SIZE);
    (void)tjsonAddStringToObject(fields, key, tok);
  }
  (void)tjsonAddStringToObject(fields, "isSync", i642str(p->isSync));
  (void)tjsonAddStringToObject(fields, "code", i642str(p->code));
  (void)tjsonAddStringToObject(fields, "updateTimeMs", i642str(p->updateTimeMs));
  (void)tjsonAddStringToObject(fields, "assignedLeader.assignedDnodeId", i642str(p->assignedLeader.assignedDnodeId));
  char leaderTok[TSDB_ARB_TOKEN_SIZE + 1] = {0};
  (void)memcpy(leaderTok, p->assignedLeader.token, TSDB_ARB_TOKEN_SIZE);
  (void)tjsonAddStringToObject(fields, "assignedLeader.token", leaderTok);
  (void)tjsonAddStringToObject(fields, "assignedLeader.assignAcked", i642str(p->assignedLeader.assignAcked));
  (void)tjsonAddStringToObject(fields, "version", i642str(p->version));
}

static void dumpRecordFields(ESdbType type, void *pObj, SJson *fields) {
  switch (type) {
    case SDB_DNODE:   dumpDnodeFields((SDnodeObj *)pObj, fields); break;
    case SDB_MNODE:   dumpMnodeFields((SMnodeObj *)pObj, fields); break;
    case SDB_CLUSTER: dumpClusterFields((SClusterObj *)pObj, fields); break;
    case SDB_VGROUP:  dumpVgroupFields((SVgObj *)pObj, fields); break;
    case SDB_USER:    dumpUserFields((SUserObj *)pObj, fields); break;
    case SDB_DB:      dumpDbFields((SDbObj *)pObj, fields); break;
    case SDB_CFG:     dumpConfigFields((SConfigObj *)pObj, fields); break;
    case SDB_COMPACT: dumpCompactFields((SCompactObj *)pObj, fields); break;
    case SDB_ARBGROUP: dumpArbGroupFields((SArbGroup *)pObj, fields); break;
    default: break;  // other types: rawData only
  }
}

void dumpHeader(SSdb *pSdb, SJson *json) {
  int32_t code = 0;
  int32_t lino = 0;
  TAOS_CHECK_GOTO(tjsonAddStringToObject(json, "sver", i642str(1)), &lino, _OVER);
  TAOS_CHECK_GOTO(tjsonAddStringToObject(json, "snapshotFileVersion",
                                         i642str(sdbGetRequiredFileVersion(pSdb))),
                  &lino, _OVER);
  TAOS_CHECK_GOTO(tjsonAddStringToObject(json, "applyIndex", i642str(pSdb->applyIndex)), &lino, _OVER);
  TAOS_CHECK_GOTO(tjsonAddStringToObject(json, "applyTerm", i642str(pSdb->applyTerm)), &lino, _OVER);
  TAOS_CHECK_GOTO(tjsonAddStringToObject(json, "applyConfig", i642str(pSdb->applyConfig)), &lino, _OVER);

  SJson *maxIdsJson = tjsonCreateObject();
  TAOS_CHECK_GOTO(tjsonAddItemToObject(json, "maxIds", maxIdsJson), &lino, _OVER);
  for (int32_t i = 0; i < SDB_MAX; ++i) {
    if (i == 5) continue;
    int64_t maxId = 0;
    if (i < SDB_MAX) {
      maxId = pSdb->maxId[i];
    }
    TAOS_CHECK_GOTO(tjsonAddStringToObject(maxIdsJson, sdbTableName(i), i642str(maxId)), &lino, _OVER);
  }

  SJson *tableVersJson = tjsonCreateObject();
  TAOS_CHECK_GOTO(tjsonAddItemToObject(json, "tableVers", tableVersJson), &lino, _OVER);
  for (int32_t i = 0; i < SDB_MAX; ++i) {
    int64_t tableVer = 0;
    if (i < SDB_MAX) {
      tableVer = pSdb->tableVer[i];
    }
    TAOS_CHECK_GOTO(tjsonAddStringToObject(tableVersJson, sdbTableName(i), i642str(tableVer)), &lino, _OVER);
  }

_OVER:
  if (code != 0) mError("failed to dump sdb info at line:%d since %s", lino, tstrerror(code));
}

static SMnode *mndPrepareMnode(const char *mnodePath);

int32_t mndDumpSdb() {
  mInfo("start to dump sdb info to sdb.json");

  SMnode *pMnode = mndPrepareMnode(NULL);
  if (pMnode == NULL) return terrno;

  SSdb  *pSdb = pMnode->pSdb;
  SJson *json = tjsonCreateObject();
  dumpHeader(pSdb, json);

  SJson *records = tjsonAddArrayToObject(json, "records");
  for (int32_t t = 0; t < SDB_MAX; ++t) {
    if (pSdb->hashObjs[t] == NULL || pSdb->encodeFps[t] == NULL) continue;

    void *pIter = NULL;
    while (1) {
      void      *pObj = NULL;
      ESdbStatus status;
      pIter = sdbFetchAll(pSdb, t, pIter, &pObj, &status, false);
      if (pIter == NULL) break;

      SSdbRaw *pRaw = pSdb->encodeFps[t](pObj);
      if (pRaw == NULL) {
        sdbRelease(pSdb, pObj);
        continue;
      }

      SJson *rec = tjsonCreateObject();
      (void)tjsonAddItemToArray(records, rec);
      (void)tjsonAddStringToObject(rec, "type", sdbTableName(t));
      (void)tjsonAddStringToObject(rec, "status", i642str(status));
      (void)tjsonAddStringToObject(rec, "sver", i642str(pRaw->sver));

      SJson *fields = tjsonCreateObject();
      (void)tjsonAddItemToObject(rec, "fields", fields);
      dumpRecordFields(t, pObj, fields);

      char *b64 = NULL;
      if (pRaw->dataLen > 0 && base64_encode((const uint8_t *)pRaw->pData, pRaw->dataLen, &b64) == 0) {
        (void)tjsonAddStringToObject(rec, "rawData", b64);
        taosMemoryFree(b64);
      } else {
        (void)tjsonAddStringToObject(rec, "rawData", "");
      }

      sdbFreeRaw(pRaw);
      sdbRelease(pSdb, pObj);
    }
  }

  char     *pCont = tjsonToString(json);
  int32_t   contLen = strlen(pCont);
  char      file[] = "sdb.json";
  TdFilePtr pFile = taosOpenFile(file, TD_FILE_CREATE | TD_FILE_WRITE | TD_FILE_TRUNC | TD_FILE_WRITE_THROUGH);
  if (pFile == NULL) {
    mError("failed to write %s since %s", file, terrstr());
    return terrno;
  }
  // taosWriteFile returns the number of bytes written (or -1), NOT a TSDB_CODE error code, so it
  // must never be passed through TAOS_CHECK_RETURN -- that treats any non-zero return (i.e. every
  // successful non-empty write) as a failure and aborts before fsync/close, silently leaving the
  // exit code as a byte-count leftover instead of 0 even though the write itself succeeded.
  if (taosWriteFile(pFile, pCont, contLen) != contLen) {
    int32_t code = terrno;
    mError("failed to write %s since %s", file, tstrerror(code));
    (void)taosCloseFile(&pFile);
    return code;
  }
  if (taosWriteFile(pFile, "\n", 1) != 1) {
    int32_t code = terrno;
    mError("failed to write %s since %s", file, tstrerror(code));
    (void)taosCloseFile(&pFile);
    return code;
  }
  TAOS_CHECK_RETURN(taosFsyncFile(pFile));
  TAOS_CHECK_RETURN(taosCloseFile(&pFile));
  tjsonDelete(json);
  taosMemoryFree(pCont);

  mInfo("dump sdb info success");
  return 0;
}

static SMnode *mndPrepareMnodeImpl(const char *mnodePath, bool strictOfflineReplay) {
  int32_t code = 0;
  char    path[PATH_MAX * 2] = {0};
  if (mnodePath == NULL) {
    (void)snprintf(path, sizeof(path), "%s%smnode", tsDataDir, TD_DIRSEP);
    mnodePath = path;
  }

  SMsgCb msgCb = {0};
  msgCb.reportStartupFp = reportStartup;
  msgCb.sendReqFp = sendReq;
  msgCb.sendSyncReqFp = sendSyncReq;
  msgCb.sendRspFp = sendRsp;
  msgCb.mgmt = (SMgmtWrapper *)(&msgCb);  // hack
  tmsgSetDefault(&msgCb);

  if ((code = walInit(NULL)) != 0) {
    terrno = code;
    return NULL;
  }
  if ((code = syncInit()) != 0) {
    terrno = code;
    return NULL;
  }

  SMnodeOpt opt = {.msgCb = msgCb, .strictOfflineReplay = strictOfflineReplay};
  SMnode   *pMnode = mndOpen(mnodePath, &opt);
  if (pMnode != NULL) {
    for (int32_t i = 0; i < taosArrayGetSize(pMnode->pSteps); ++i) {
      SMnodeStep *pStep = taosArrayGet(pMnode->pSteps, i);
      if (strcmp(pStep->name, "mnode-stream") == 0) {
        pStep->cleanupFp = NULL;
        break;
      }
    }
  }

  return pMnode;
}

static SMnode *mndPrepareMnode(const char *mnodePath) { return mndPrepareMnodeImpl(mnodePath, false); }

int32_t mndValidateOfflineSnapshotBoundary(int64_t apply, int64_t last, int64_t committed, int64_t walSnapshot) {
  return last > apply || committed > apply || walSnapshot > apply ? TSDB_CODE_WAL_LOG_INCOMPLETE : 0;
}

typedef struct {
  uint32_t begin;
  uint32_t end;
} SMndOfflineHashRange;

static int32_t mndCompareOfflineHashRanges(const void *first, const void *second) {
  const SMndOfflineHashRange *left = first;
  const SMndOfflineHashRange *right = second;
  return (left->begin > right->begin) - (left->begin < right->begin);
}

int32_t mndValidateOfflineVgroupRanges(const SDbObj *db, const SVgObj *groups, int32_t count) {
  if (db == NULL || groups == NULL || count <= 0 || count != db->cfg.numOfVgroups) return TSDB_CODE_INVALID_CFG;
  SArray *ranges = taosArrayInit(count, sizeof(SMndOfflineHashRange));
  if (ranges == NULL) return terrno;
  int32_t code = 0;
  for (int32_t index = 0; index < count; ++index) {
    const SVgObj *group = &groups[index];
    if (group->dbUid != db->uid || strcmp(group->dbName, db->name) != 0 || group->hashBegin > group->hashEnd) {
      code = TSDB_CODE_INVALID_CFG;
      goto done;
    }
    SMndOfflineHashRange range = {.begin = group->hashBegin, .end = group->hashEnd};
    if (taosArrayPush(ranges, &range) == NULL) {
      code = terrno;
      goto done;
    }
  }
  taosArraySort(ranges, mndCompareOfflineHashRanges);
  uint64_t next = 0;
  for (int32_t index = 0; index < count; ++index) {
    const SMndOfflineHashRange *range = taosArrayGet(ranges, index);
    if (range->begin != next) {
      code = TSDB_CODE_INVALID_CFG;
      goto done;
    }
    next = (uint64_t)range->end + 1;
  }
  if (next != (uint64_t)UINT32_MAX + 1) code = TSDB_CODE_INVALID_CFG;
done:
  taosArrayDestroy(ranges);
  return code;
}

int32_t mndBuildOfflineSplitVgroups(const SVgObj *source, int32_t firstId, SVgObj *left, SVgObj *right) {
  if (source == NULL || left == NULL || right == NULL || source->replica != 1 ||
      source->hashBegin >= source->hashEnd || firstId <= 0 || firstId >= INT32_MAX ||
      source->vgId == firstId || source->vgId == firstId + 1) {
    return TSDB_CODE_INVALID_PARA;
  }
  *left = *source;
  *right = *source;
  left->vgId = firstId;
  right->vgId = firstId + 1;
  left->hashEnd = source->hashBegin + (source->hashEnd - source->hashBegin) / 2;
  right->hashBegin = left->hashEnd + 1;
  return 0;
}

typedef struct {
  int32_t   sourceId;
  SMnodeObj obj;
} SMnodeRestoreMnode;

typedef struct {
  int32_t   sourceId;
  SSnodeObj obj;
} SMnodeRestoreSnode;

int32_t mndRestoreMapDnodeId(const SArray *pDnodes, int32_t sourceId) {
  for (int32_t i = 0; i < taosArrayGetSize(pDnodes); ++i) {
    SMnodeRestoreDnode *pDnode = taosArrayGet(pDnodes, i);
    if (pDnode->sourceId == sourceId) {
      return pDnode->id;
    }
  }
  return -1;
}

static int32_t mndRestoreWriteSdbObject(SMnode *pMnode, ESdbType type, void *pObj, ESdbStatus status) {
  SdbEncodeFp encodeFp = pMnode->pSdb->encodeFps[type];
  SSdbRaw    *pRaw = NULL;
  int32_t     code = TSDB_CODE_SUCCESS;

  if (encodeFp == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  pRaw = encodeFp(pObj);
  if (pRaw == NULL) {
    return terrno;
  }
  if ((code = sdbSetRawStatus(pRaw, status)) != 0) {
    sdbFreeRaw(pRaw);
    return code;
  }
  return sdbWrite(pMnode->pSdb, pRaw);
}

static void mndRestoreFreeSdbRaw(void *param) {
  SSdbRaw *pRaw = *(SSdbRaw **)param;

  if (pRaw != NULL) {
    sdbFreeRaw(pRaw);
  }
}

static int32_t mndRestoreDropMetadata(SMnode *pMnode, ESdbType type) {
  SdbEncodeFp encodeFp = pMnode->pSdb->encodeFps[type];
  SArray     *pRaws = NULL;
  int32_t     code = TSDB_CODE_SUCCESS;
  void       *pIter = NULL;

  if (encodeFp == NULL) {
    return TSDB_CODE_SUCCESS;
  }
  pRaws = taosArrayInit(0, sizeof(SSdbRaw *));
  if (pRaws == NULL) {
    return terrno;
  }
  while (true) {
    ESdbStatus status = SDB_STATUS_INIT;
    SSdbRaw   *pRaw = NULL;
    void      *pObj = NULL;

    pIter = sdbFetchAll(pMnode->pSdb, type, pIter, &pObj, &status, false);
    if (pIter == NULL) {
      break;
    }
    pRaw = encodeFp(pObj);
    sdbRelease(pMnode->pSdb, pObj);
    if (pRaw == NULL) {
      code = terrno;
      goto _exit;
    }
    if (taosArrayPush(pRaws, &pRaw) == NULL) {
      sdbFreeRaw(pRaw);
      code = terrno;
      goto _exit;
    }
  }

  for (int32_t i = 0; i < taosArrayGetSize(pRaws); ++i) {
    SSdbRaw **ppRaw = taosArrayGet(pRaws, i);

    if ((code = sdbSetRawStatus(*ppRaw, SDB_STATUS_DROPPED)) != 0) {
      goto _exit;
    }
    code = sdbWrite(pMnode->pSdb, *ppRaw);
    *ppRaw = NULL;
    if (code != 0) {
      goto _exit;
    }
  }

_exit:
  taosArrayDestroyEx(pRaws, mndRestoreFreeSdbRaw);
  return code;
}

static int32_t mndRestoreDnodeMetadata(SMnode *pMnode, const SArray *pDnodes) {
  SArray *pNewDnodes = taosArrayInit(taosArrayGetSize(pDnodes), sizeof(SDnodeObj));
  int32_t code = TSDB_CODE_SUCCESS;

  if (pNewDnodes == NULL) {
    return terrno;
  }
  for (int32_t i = 0; i < taosArrayGetSize(pDnodes); ++i) {
    SMnodeRestoreDnode *pRestore = taosArrayGet(pDnodes, i);
    SDnodeObj          *pDnode = sdbAcquire(pMnode->pSdb, SDB_DNODE, &pRestore->sourceId);
    SDnodeObj           newDnode = {0};

    if (pDnode == NULL) {
      code = TSDB_CODE_INVALID_DATA_FMT;
      goto _exit;
    }
    newDnode = *pDnode;
    mndReleaseDnode(pMnode, pDnode);
    newDnode.id = pRestore->id;
    tstrncpy(newDnode.fqdn, pRestore->ep.fqdn, sizeof(newDnode.fqdn));
    newDnode.port = pRestore->ep.port;
    if (taosArrayPush(pNewDnodes, &newDnode) == NULL) {
      code = terrno;
      goto _exit;
    }
  }

  for (int32_t i = 0; i < taosArrayGetSize(pDnodes); ++i) {
    SMnodeRestoreDnode *pRestore = taosArrayGet(pDnodes, i);
    SDnodeObj          *pNewDnode = taosArrayGet(pNewDnodes, i);
    SDnodeObj           oldDnode = *pNewDnode;

    oldDnode.id = pRestore->sourceId;
    if ((code = mndRestoreWriteSdbObject(pMnode, SDB_DNODE, &oldDnode, SDB_STATUS_DROPPED)) != 0) {
      goto _exit;
    }
  }
  for (int32_t i = 0; i < taosArrayGetSize(pNewDnodes); ++i) {
    SDnodeObj *pNewDnode = taosArrayGet(pNewDnodes, i);
    if ((code = mndRestoreWriteSdbObject(pMnode, SDB_DNODE, pNewDnode, SDB_STATUS_READY)) != 0) {
      goto _exit;
    }
  }

_exit:
  taosArrayDestroy(pNewDnodes);
  return code;
}

static int32_t mndRestoreMnodeMetadata(SMnode *pMnode, const SArray *pDnodes) {
  SArray *pNewMnodes = taosArrayInit(0, sizeof(SMnodeRestoreMnode));
  int32_t code = TSDB_CODE_SUCCESS;
  void   *pIter = NULL;

  if (pNewMnodes == NULL) {
    return terrno;
  }
  while (true) {
    SMnodeObj *pMnodeObj = NULL;
    pIter = sdbFetch(pMnode->pSdb, SDB_MNODE, pIter, (void **)&pMnodeObj);
    if (pIter == NULL) {
      break;
    }

    SMnodeRestoreMnode newMnode = {0};
    newMnode.sourceId = pMnodeObj->id;
    newMnode.obj.id = mndRestoreMapDnodeId(pDnodes, pMnodeObj->id);
    newMnode.obj.createdTime = pMnodeObj->createdTime;
    newMnode.obj.updateTime = pMnodeObj->updateTime;
    newMnode.obj.role = pMnodeObj->role;
    newMnode.obj.lastIndex = pMnodeObj->lastIndex;
    sdbRelease(pMnode->pSdb, pMnodeObj);
    if (newMnode.obj.id < 0 || taosArrayPush(pNewMnodes, &newMnode) == NULL) {
      code = newMnode.obj.id < 0 ? TSDB_CODE_INVALID_DATA_FMT : terrno;
      goto _exit;
    }
  }

  for (int32_t i = 0; i < taosArrayGetSize(pNewMnodes); ++i) {
    SMnodeRestoreMnode *pNewMnode = taosArrayGet(pNewMnodes, i);
    SMnodeObj           oldMnode = pNewMnode->obj;

    oldMnode.id = pNewMnode->sourceId;
    if ((code = mndRestoreWriteSdbObject(pMnode, SDB_MNODE, &oldMnode, SDB_STATUS_DROPPED)) != 0) {
      goto _exit;
    }
  }
  for (int32_t i = 0; i < taosArrayGetSize(pNewMnodes); ++i) {
    SMnodeRestoreMnode *pNewMnode = taosArrayGet(pNewMnodes, i);
    if ((code = mndRestoreWriteSdbObject(pMnode, SDB_MNODE, &pNewMnode->obj, SDB_STATUS_READY)) != 0) {
      goto _exit;
    }
  }

_exit:
  taosArrayDestroy(pNewMnodes);
  return code;
}

static int32_t mndRestoreSnodeMetadata(SMnode *pMnode, const SArray *pDnodes) {
  SArray *pNewSnodes = taosArrayInit(0, sizeof(SMnodeRestoreSnode));
  int32_t code = TSDB_CODE_SUCCESS;
  void   *pIter = NULL;

  if (pNewSnodes == NULL) {
    return terrno;
  }
  while (true) {
    SSnodeObj *pSnodeObj = NULL;
    pIter = sdbFetch(pMnode->pSdb, SDB_SNODE, pIter, (void **)&pSnodeObj);
    if (pIter == NULL) {
      break;
    }

    SMnodeRestoreSnode newSnode = {0};
    newSnode.sourceId = pSnodeObj->id;
    newSnode.obj.id = mndRestoreMapDnodeId(pDnodes, pSnodeObj->id);
    newSnode.obj.createdTime = pSnodeObj->createdTime;
    newSnode.obj.updateTime = pSnodeObj->updateTime;
    for (int32_t i = 0; i < 2; ++i) {
      int32_t id = pSnodeObj->leadersId[i];
      newSnode.obj.leadersId[i] = id > 0 ? mndRestoreMapDnodeId(pDnodes, id) : id;
    }
    newSnode.obj.replicaId = pSnodeObj->replicaId;
    if (newSnode.obj.replicaId > 0) {
      newSnode.obj.replicaId = mndRestoreMapDnodeId(pDnodes, pSnodeObj->replicaId);
    }
    sdbRelease(pMnode->pSdb, pSnodeObj);
    if (newSnode.obj.id < 0 || newSnode.obj.leadersId[0] < 0 || newSnode.obj.leadersId[1] < 0 ||
        newSnode.obj.replicaId < 0) {
      code = TSDB_CODE_INVALID_DATA_FMT;
      goto _exit;
    }
    if (taosArrayPush(pNewSnodes, &newSnode) == NULL) {
      code = terrno;
      goto _exit;
    }
  }

  for (int32_t i = 0; i < taosArrayGetSize(pNewSnodes); ++i) {
    SMnodeRestoreSnode *pNewSnode = taosArrayGet(pNewSnodes, i);
    SSnodeObj           oldSnode = pNewSnode->obj;

    oldSnode.id = pNewSnode->sourceId;
    if ((code = mndRestoreWriteSdbObject(pMnode, SDB_SNODE, &oldSnode, SDB_STATUS_DROPPED)) != 0) {
      goto _exit;
    }
  }
  for (int32_t i = 0; i < taosArrayGetSize(pNewSnodes); ++i) {
    SMnodeRestoreSnode *pNewSnode = taosArrayGet(pNewSnodes, i);
    if ((code = mndRestoreWriteSdbObject(pMnode, SDB_SNODE, &pNewSnode->obj, SDB_STATUS_READY)) != 0) {
      goto _exit;
    }
  }

_exit:
  taosArrayDestroy(pNewSnodes);
  return code;
}

static int32_t mndRestoreVgroupMetadata(SMnode *pMnode, const SArray *pDnodes) {
  SArray *pVgroups = taosArrayInit(0, sizeof(SVgObj));
  int32_t code = TSDB_CODE_SUCCESS;
  void   *pIter = NULL;

  if (pVgroups == NULL) {
    return terrno;
  }
  while (true) {
    SVgObj *pVgroup = NULL;
    pIter = sdbFetch(pMnode->pSdb, SDB_VGROUP, pIter, (void **)&pVgroup);
    if (pIter == NULL) {
      break;
    }
    SVgObj newVgroup = *pVgroup;
    sdbRelease(pMnode->pSdb, pVgroup);
    for (int32_t i = 0; i < newVgroup.replica; ++i) {
      int32_t targetId = mndRestoreMapDnodeId(pDnodes, newVgroup.vnodeGid[i].dnodeId);
      if (targetId < 0) {
        code = TSDB_CODE_INVALID_DATA_FMT;
        goto _exit;
      }
      newVgroup.vnodeGid[i].dnodeId = targetId;
    }
    if (taosArrayPush(pVgroups, &newVgroup) == NULL) {
      code = terrno;
      goto _exit;
    }
  }

  for (int32_t i = 0; i < taosArrayGetSize(pVgroups); ++i) {
    SVgObj *pVgroup = taosArrayGet(pVgroups, i);
    if ((code = mndRestoreWriteSdbObject(pMnode, SDB_VGROUP, pVgroup, SDB_STATUS_READY)) != 0) {
      goto _exit;
    }
  }

_exit:
  taosArrayDestroy(pVgroups);
  return code;
}

static int32_t mndRestoreStreamMetadata(SMnode *pMnode, const SArray *pDnodes) {
  SArray *pStreams = taosArrayInit(0, sizeof(SStreamObj));
  int32_t code = TSDB_CODE_SUCCESS;
  void   *pIter = NULL;

  if (pStreams == NULL) {
    return terrno;
  }
  while (true) {
    SStreamObj *pStream = NULL;
    pIter = sdbFetch(pMnode->pSdb, SDB_STREAM, pIter, (void **)&pStream);
    if (pIter == NULL) {
      break;
    }
    SStreamObj newStream = *pStream;
    sdbRelease(pMnode->pSdb, pStream);
    if (newStream.mainSnodeId > 0) {
      newStream.mainSnodeId = mndRestoreMapDnodeId(pDnodes, newStream.mainSnodeId);
      if (newStream.mainSnodeId < 0) {
        code = TSDB_CODE_INVALID_DATA_FMT;
        goto _exit;
      }
    }
    if (taosArrayPush(pStreams, &newStream) == NULL) {
      code = terrno;
      goto _exit;
    }
  }

  for (int32_t i = 0; i < taosArrayGetSize(pStreams); ++i) {
    SStreamObj *pStream = taosArrayGet(pStreams, i);
    if ((code = mndRestoreWriteSdbObject(pMnode, SDB_STREAM, pStream, SDB_STATUS_READY)) != 0) {
      goto _exit;
    }
  }

_exit:
  taosArrayDestroy(pStreams);
  return code;
}

int32_t mndRestoreUpdateMetadata(const SArray *pDnodes) {
  SMnodeRestoreDnode *pDnode = NULL;
  int32_t              code = TSDB_CODE_SUCCESS;
  int64_t              clusterId = 0;
  SMnode              *pMnode = NULL;

  if (pDnodes == NULL || taosArrayGetSize(pDnodes) == 0) {
    return TSDB_CODE_INVALID_PARA;
  }
  pDnode = taosArrayGet(pDnodes, 0);
  clusterId = pDnode->clusterId;
  if (clusterId <= 0) {
    return TSDB_CODE_INVALID_PARA;
  }
  pMnode = mndPrepareMnode(NULL);
  if (pMnode == NULL) {
    return terrno;
  }
  if ((code = mndRestoreClusterId(pMnode, clusterId)) != 0) {
    goto _exit;
  }
  if (sdbGetSize(pMnode->pSdb, SDB_DNODE) != taosArrayGetSize(pDnodes)) {
    code = TSDB_CODE_INVALID_DATA_FMT;
    goto _exit;
  }
  if ((code = mndRestoreDropMetadata(pMnode, SDB_ANODE)) != 0) {
    goto _exit;
  }
  if ((code = mndRestoreDropMetadata(pMnode, SDB_BNODE)) != 0) {
    goto _exit;
  }
  if ((code = mndRestoreDropMetadata(pMnode, SDB_QNODE)) != 0) {
    goto _exit;
  }
  if ((code = mndRestoreVgroupMetadata(pMnode, pDnodes)) != 0) {
    goto _exit;
  }
  if ((code = mndRestoreStreamMetadata(pMnode, pDnodes)) != 0) {
    goto _exit;
  }
  if ((code = mndRestoreDnodeMetadata(pMnode, pDnodes)) != 0) {
    goto _exit;
  }
  if ((code = mndRestoreMnodeMetadata(pMnode, pDnodes)) != 0) {
    goto _exit;
  }
  if ((code = mndRestoreSnodeMetadata(pMnode, pDnodes)) != 0) {
    goto _exit;
  }
  code = sdbWriteFileForDump(pMnode->pSdb, -1);

_exit:
  mndClose(pMnode);
  return code;
}

// mndOpen() above only loads the last periodic sdb.data snapshot (sdbReadFile); any raft log
// entries written to the wal after that snapshot -- including ones already committed before
// taosd was killed -- are not yet reflected in pMnode->pSdb. This replays them in, the same
// way a normal online mnode restart catches up before serving traffic. Deliberately NOT folded
// into mndPrepareMnode() itself: for a single-replica mnode (the common case), becoming leader
// to drive the replay appends a new raft noop log entry to the wal as a side effect (standard
// raft "commit an entry from the current term" rule) -- harmless for mndFlushMnode(), which
// immediately snapshots+force-trims the wal right after, but for mndDumpSdb()/mndDeleteTrans()/
// mndModifySdb(), which don't, that stray entry would never get cleaned up and pile up across
// repeated invocations; a second such call was observed to fail wal log-buffer validation
// ("unexpected wal log, index:N, read request index:N+1") and crash. Those three tools are only
// meant to run after the operator has already flushed (FLUSH MNODE/-fMnode), at which point the
// wal is already trimmed and there is nothing left to replay anyway, so they stay on the plain
// mndOpen()-only path above.
static void mndReplayMnodeWal(SMnode *pMnode) {
  // Sync can finish restore more than once, including after a role change.
  // Apply committed entries, but leave pending transactions for the next
  // online start. The mutable restored flag cannot express this mode.
  pMnode->walReplayOnly = true;
  tsDisableStream = true;
  mInfo("-fMnode: replaying WAL without resuming pending transactions");

  // For a single-replica mnode (the common case for -fMnode) syncNodeStart()'s "one replica
  // start" path synchronously becomes leader and replays every wal entry up to the local log's
  // tail before returning -- no wait needed. A multi-replica mnode can only catch up by reaching
  // consensus with peer nodes, which by design are expected to be stopped while -fMnode runs, so
  // there is nothing productive to wait for locally either way.
  mndSyncStart(pMnode);

  // sync is only needed to replay the wal above; stop it now so its timer threads can't race
  // with the wal writes (sdbWriteFileForDump/walBeginSnapshot/walEndSnapshot) mndFlushMnode()
  // performs right after this returns.
  mndCleanupSync(pMnode);
}

struct SMndOfflineSplit {
  SMnode *mnode;
  SVgObj *source;
  SDbObj *db;
  SVgObj left;
  SVgObj right;
  bool attempted;
  bool savedDisableStream;
};

void mndOfflineSplitClose(SMndOfflineSplit *handle) {
  if (handle == NULL) return;
  if (handle->mnode != NULL) {
    if (handle->source != NULL) mndReleaseVgroup(handle->mnode, handle->source);
    if (handle->db != NULL) mndReleaseDb(handle->mnode, handle->db);
    mndClose(handle->mnode);
  }
  tsDisableStream = handle->savedDisableStream;
  taosMemoryFree(handle);
}

int32_t mndOfflineSplitPrepare(const char *path, int32_t vgId, SMndOfflineSplit **out,
                               SMndOfflineSplitPlan *plan) {
  if (path == NULL || vgId <= 0 || out == NULL || plan == NULL) return TSDB_CODE_INVALID_PARA;
  *out = NULL;
  SMnodeOpt diskOptions = {0};
  int32_t diskCode = mmReadFile(path, &diskOptions);
  if (diskCode != 0) return diskCode;
  if (diskOptions.encrypted) return TSDB_CODE_OPS_NOT_SUPPORT;
  char snapshotPath[PATH_MAX * 2];
  char walPath[PATH_MAX * 2];
  int32_t snapshotLen = snprintf(snapshotPath, sizeof(snapshotPath), "%s%sdata%ssdb.data", path, TD_DIRSEP, TD_DIRSEP);
  int32_t walLen = snprintf(walPath, sizeof(walPath), "%s%swal", path, TD_DIRSEP);
  if (snapshotLen < 0 || snapshotLen >= sizeof(snapshotPath) || walLen < 0 || walLen >= sizeof(walPath)) {
    return TSDB_CODE_OUT_OF_BUFFER;
  }
  SArray *dnodes = taosArrayInit(1, sizeof(SDnodeEp));
  if (dnodes == NULL) return terrno;
  int64_t snapshotIndex = -1, snapshotTerm = -1;
  int32_t transactions = 0;
  int32_t inspectCode = mndInspectSdb(snapshotPath, false, dnodes, &snapshotIndex, &snapshotTerm, &transactions);
  taosArrayDestroy(dnodes);
  if (inspectCode != 0) return inspectCode;
  if (transactions != 0) return TSDB_CODE_OPS_NOT_SUPPORT;
  SWalInspectOption inspect = {.path = walPath, .snapshotIndex = snapshotIndex, .snapshotTerm = snapshotTerm,
                               .inspectAllRecords = true, .cfg.vgId = 1};
  SWalInspectResult result = {0};
  inspectCode = walInspect(&inspect, &result);
  if (inspectCode != 0) return inspectCode;
  inspectCode = mndValidateOfflineSnapshotBoundary(snapshotIndex, result.versions.lastVer,
                                                    result.versions.commitVer, result.versions.snapshotVer);
  if (inspectCode != 0) return inspectCode;
  int32_t code = 0;
  SMndOfflineSplit *handle = taosMemoryCalloc(1, sizeof(*handle));
  if (handle == NULL) return terrno;
  handle->savedDisableStream = tsDisableStream;
  tsDisableStream = true;
  handle->mnode = mndPrepareMnodeImpl(path, true);
  if (handle->mnode == NULL) {
    code = terrno;
    goto fail;
  }
  SMnode *mnode = handle->mnode;
  SSdb *sdb = mnode->pSdb;
#if defined(USE_SHARED_STORAGE)
  if (tsSsEnabled) { code = TSDB_CODE_OPS_NOT_SUPPORT; goto fail; }
#endif
  if (mndValidateOfflineSnapshotBoundary(sdb->applyIndex, walGetLastVer(mnode->pWal),
                                         walGetCommittedVer(mnode->pWal), walGetSnapshotVer(mnode->pWal)) != 0) {
    mError("offline split requires a current mnode snapshot, apply:%" PRId64 " last:%" PRId64
           " committed:%" PRId64 " wal-snapshot:%" PRId64, sdb->applyIndex, walGetLastVer(mnode->pWal),
           walGetCommittedVer(mnode->pWal), walGetSnapshotVer(mnode->pWal));
    code = TSDB_CODE_WAL_LOG_INCOMPLETE;
    goto fail;
  }
  ESdbType unsupported[] = {SDB_TRANS, SDB_TXN, SDB_TOPIC, SDB_OFFSET, SDB_SUBSCRIBE, SDB_CONSUMER, SDB_STREAM, SDB_STREAM_CK,
                            SDB_STREAM_SEQ, SDB_COMPACT, SDB_COMPACT_DETAIL, SDB_RETENTION, SDB_RETENTION_DETAIL,
                            SDB_SMA, SDB_RSMA, SDB_INSTANCE, SDB_MOUNT, SDB_MOUNT_LOG, SDB_SSMIGRATE,
                            SDB_SCAN, SDB_SCAN_DETAIL, SDB_ARBGROUP};
  if (sdbGetSize(sdb, SDB_DNODE) != 1 || sdbGetSize(sdb, SDB_MNODE) != 1) {
    code = TSDB_CODE_OPS_NOT_SUPPORT;
    goto fail;
  }
  for (size_t index = 0; index < sizeof(unsupported) / sizeof(unsupported[0]); ++index) {
    if (sdbGetSize(sdb, unsupported[index]) != 0) {
      mError("offline split does not support existing %s records", sdbTableName(unsupported[index]));
      code = TSDB_CODE_OPS_NOT_SUPPORT;
      goto fail;
    }
  }
  handle->source = mndAcquireVgroup(mnode, vgId);
  if (handle->source == NULL) { code = terrno; goto fail; }
  SDnodeObj *dnode = NULL;
  void *dnodeIter = sdbFetch(sdb, SDB_DNODE, NULL, (void **)&dnode);
  if (dnodeIter == NULL || dnode == NULL || dnode->id != handle->source->vnodeGid[0].dnodeId) {
    if (dnode != NULL) sdbRelease(sdb, dnode);
    if (dnodeIter != NULL) sdbCancelFetch(sdb, dnodeIter);
    code = TSDB_CODE_OPS_NOT_SUPPORT;
    goto fail;
  }
  sdbRelease(sdb, dnode);
  sdbCancelFetch(sdb, dnodeIter);
  handle->db = mndAcquireDb(mnode, handle->source->dbName);
  if (handle->db == NULL) { code = terrno; goto fail; }
  if (handle->source->mountVgId != 0 || handle->source->isTsma || handle->db->cfg.replications != 1 ||
      handle->source->dbUid != handle->db->uid ||
      handle->db->cfg.withArbitrator || handle->db->vgVersion > INT32_MAX - 2 ||
      handle->db->cfg.numOfVgroups == INT32_MAX || sdb->maxId[SDB_VGROUP] >= INT32_MAX - 1) {
    code = TSDB_CODE_OPS_NOT_SUPPORT;
    goto fail;
  }
  int64_t maxId = sdb->maxId[SDB_VGROUP];
  SArray *dbVgroups = taosArrayInit(0, sizeof(SVgObj));
  if (dbVgroups == NULL) { code = terrno; goto fail; }
  void *iter = NULL;
  for (;;) {
    SVgObj *vg = NULL;
    ESdbStatus status;
    iter = sdbFetchAll(sdb, SDB_VGROUP, iter, (void **)&vg, &status, true);
    if (iter == NULL) break;
    if (vg->vgId > maxId) maxId = vg->vgId;
    if (vg->dbUid == handle->db->uid || strcmp(vg->dbName, handle->db->name) == 0) {
      if (status != SDB_STATUS_READY || taosArrayPush(dbVgroups, vg) == NULL) {
        code = status != SDB_STATUS_READY ? TSDB_CODE_INVALID_CFG : terrno;
        sdbRelease(sdb, vg);
        sdbCancelFetch(sdb, iter);
        break;
      }
    }
    sdbRelease(sdb, vg);
  }
  int32_t vgroupCount = taosArrayGetSize(dbVgroups);
  if (code == 0 && vgroupCount == 0) code = TSDB_CODE_INVALID_CFG;
  if (code == 0) code = mndValidateOfflineVgroupRanges(handle->db, taosArrayGet(dbVgroups, 0), vgroupCount);
  taosArrayDestroy(dbVgroups);
  if (code != 0) goto fail;
  if (maxId >= INT32_MAX - 1) { code = TSDB_CODE_OPS_NOT_SUPPORT; goto fail; }
  int32_t nextId = (int32_t)(maxId + 1);
  code = mndBuildOfflineSplitVgroups(handle->source, nextId, &handle->left, &handle->right);
  if (code != 0) goto fail;
  plan->leftVgId = handle->left.vgId;
  plan->rightVgId = handle->right.vgId;
  plan->hashBegin = handle->left.hashBegin;
  plan->hashMiddle = handle->left.hashEnd;
  plan->hashEnd = handle->right.hashEnd;
  *out = handle;
  return 0;
fail:
  mndOfflineSplitClose(handle);
  return code != 0 ? code : TSDB_CODE_MND_RETURN_VALUE_NULL;
}

int32_t mndOfflineSplitCommit(SMndOfflineSplit *handle) {
  if (handle == NULL || handle->attempted) return TSDB_CODE_INVALID_PARA;
  handle->attempted = true;
  SMnode *mnode = handle->mnode;
  SDbObj db = *handle->db;
  db.vgVersion += 2;
  db.cfg.numOfVgroups++;
  db.updateTime = taosGetTimestampMs();
  int32_t code = mndRestoreWriteSdbObject(mnode, SDB_VGROUP, &handle->left, SDB_STATUS_READY);
  if (code == 0) code = mndRestoreWriteSdbObject(mnode, SDB_VGROUP, &handle->right, SDB_STATUS_READY);
  if (code == 0) code = mndRestoreWriteSdbObject(mnode, SDB_VGROUP, handle->source, SDB_STATUS_DROPPED);
  if (code == 0) code = mndRestoreWriteSdbObject(mnode, SDB_DB, &db, SDB_STATUS_READY);
  if (code == 0) code = sdbWriteFileForDump(mnode->pSdb, -1);
  if (code == 0) code = taosFsyncDirectory(mnode->pSdb->currDir);
  if (code == 0) code = taosFsyncDirectory(mnode->pSdb->tmpDir);
  if (code == 0) code = walBeginSnapshot(mnode->pWal, mnode->pSdb->applyIndex, 0);
  if (code == 0) code = walEndSnapshot(mnode->pWal, true);
  if (code != 0) mError("offline split metadata commit failed since %s; restore the complete backup", tstrerror(code));
  return code;
}

int32_t mndDeleteTrans() {
  mInfo("start to dump sdb info to sdb.json");

  SMnode *pMnode = mndPrepareMnode(NULL);
  if (pMnode == NULL) return terrno;

  TAOS_CHECK_RETURN(sdbWriteFileForDump(pMnode->pSdb, 0));

  mInfo("dump sdb info success");

  return 0;
}

int32_t mndFlushMnode() {
  mWarn("-fMnode: ensure ALL mnode instances are stopped before proceeding");

  SMnode *pMnode = mndPrepareMnode(NULL);
  if (pMnode == NULL) return terrno;
  mndReplayMnodeWal(pMnode);

  SSdb   *pSdb = pMnode->pSdb;
  int32_t code = sdbWriteFileForDump(pSdb, -1);
  if (code == 0 && pSdb->pWal != NULL) {
    code = walBeginSnapshot(pSdb->pWal, pSdb->applyIndex, 0);
    if (code == 0) code = walEndSnapshot(pSdb->pWal, true);  // forceTrim
  }

  if (code != 0) {
    mError("-fMnode failed at applyIndex:%" PRId64 " since %s", pSdb->applyIndex, tstrerror(code));
  } else {
    mInfo("-fMnode success, applyIndex:%" PRId64, pSdb->applyIndex);
  }

  // NOTE: deliberately not calling mndClose(pMnode) here, matching mndDeleteTrans()/mndModifySdb()
  // above: pMnode was created via mndPrepareMnode(), which never calls the global streamInit(), so
  // gStreamMgmt.vgLeaders etc. are left NULL. mndClose() -> mndCleanupSteps() -> mndCleanupStream()
  // -> msmHandleBecomeNotLeader() -> streamRemoveVnodeLeader() used to dereference that NULL array
  // and segfault (verified via gdb backtrace); that path is now guarded by streamMgmtInited(), but
  // the in-memory teardown still buys this one-shot CLI nothing. The flush (sdb file write + WAL
  // snapshot/trim) is already fsync'd to disk above; this is a one-shot CLI process about to exit
  // via return 0/exit code, so skipping the in-memory teardown is safe and avoids the crash.
  return code;
}

static SJson *mndLoadSdbJson(char *path) {
  int32_t   code = 0;
  TdFilePtr pFile = NULL;
  char     *pData = NULL;
  SJson    *pJson = NULL;

  mInfo("start to load sdb info from sdb.json");
  pFile = taosOpenFile(path, TD_FILE_READ);
  if (pFile == NULL) {
    code = terrno;
    mError("failed to open file:%s since %s", path, tstrerror(code));
    goto _OVER;
  }

  int64_t size = 0;
  code = taosFStatFile(pFile, &size, NULL);
  if (code != 0) {
    mError("failed to fstat file:%s since %s", path, tstrerror(code));
    goto _OVER;
  }

  pData = taosMemoryMalloc(size + 1);
  if (pData == NULL) {
    code = terrno;
    goto _OVER;
  }

  if (taosReadFile(pFile, pData, size) != size) {
    code = terrno;
    mError("failed to read file:%s since %s", path, tstrerror(code));
    goto _OVER;
  }

  pData[size] = '\0';

  pJson = tjsonParse(pData);
  if (pJson == NULL) {
    code = TSDB_CODE_INVALID_JSON_FORMAT;
    goto _OVER;
  }

  terrno = code;
  return pJson;

_OVER:
  if (pFile != NULL) taosCloseFile(&pFile);
  if (pData != NULL) taosMemoryFree(pData);
  mError("failed to load sdb json, since %s", tstrerror(code));
  terrno = code;
  return NULL;
}

ESdbType sdbTypeFromName(const char *name) {
  for (int32_t t = 0; t < SDB_MAX; ++t) {
    const char *n = sdbTableName(t);
    if (n != NULL && strcmp(n, name) == 0) return (ESdbType)t;
  }
  return SDB_MAX;  // unknown
}

static int32_t importRawData(SSdb *pSdb, ESdbType type, int8_t status, int8_t sver, SJson *rec) {
  int32_t  code = 0;
  uint8_t *pData = NULL;
  SSdbRaw *pRaw = NULL;

  SJson      *itemRaw = tjsonGetObjectItem(rec, "rawData");
  const char *b64 = (itemRaw != NULL) ? cJSON_GetStringValue(itemRaw) : NULL;
  if (b64 == NULL || b64[0] == '\0') {
    mError("import: record type:%s has empty rawData", sdbTableName(type));
    return TSDB_CODE_INVALID_JSON_FORMAT;
  }

  int32_t dataLen = 0;
  code = base64_decode(b64, (int32_t)strlen(b64), &dataLen, &pData);
  if (code != 0) return code;

  pRaw = sdbAllocRaw(type, sver, dataLen);
  if (pRaw == NULL) {
    taosMemoryFree(pData);
    return terrno;
  }

  memcpy(pRaw->pData, pData, dataLen);
  if ((code = sdbSetRawDataLen(pRaw, dataLen)) != 0) goto _over;
  if ((code = sdbSetRawStatus(pRaw, (ESdbStatus)status)) != 0) goto _over;

  code = sdbWrite(pSdb, pRaw);  // sdbWrite takes ownership of pRaw
  pRaw = NULL;

_over:
  taosMemoryFree(pData);
  if (pRaw != NULL) sdbFreeRaw(pRaw);
  return code;
}

static void applyOverlay(ESdbType type, void *pObj, SJson *fields);

static int32_t mndValidateSdbRecord(SSdb *pSdb, SJson *rec, int32_t *minimumFileVersion) {
  char typeName[TSDB_TABLE_NAME_LEN] = {0};
  int32_t code = tjsonGetStringValue1(rec, "type", typeName, sizeof(typeName));
  if (code != 0) return code;
  ESdbType type = sdbTypeFromName(typeName);
  if (type >= SDB_MAX) return TSDB_CODE_INVALID_JSON_FORMAT;

  int64_t status = 0;
  int64_t sver = 0;
  tjsonGetNumberValue(rec, "status", status, code);
  if (code != 0) return TSDB_CODE_INVALID_JSON_FORMAT;
  tjsonGetNumberValue(rec, "sver", sver, code);
  if (code != 0 || status < SDB_STATUS_INIT || status > SDB_STATUS_UPDATE || sver < 0 ||
      sver > INT8_MAX) {
    return TSDB_CODE_INVALID_JSON_FORMAT;
  }

  SJson *itemRaw = tjsonGetObjectItem(rec, "rawData");
  const char *encoded = itemRaw != NULL ? cJSON_GetStringValue(itemRaw) : NULL;
  size_t encodedLength = encoded != NULL ? strlen(encoded) : 0;
  int64_t maximumBase64Length = ((int64_t)SDB_CQ_MAX_RAW_BYTES + 2) / 3 * 4 + 4;
  if (encodedLength == 0 || encodedLength > maximumBase64Length) {
    return TSDB_CODE_INVALID_JSON_FORMAT;
  }

  uint8_t *data = NULL;
  int32_t dataLength = 0;
  code = base64_decode(encoded, (int32_t)encodedLength, &dataLength, &data);
  if (code != 0 || data == NULL || dataLength <= 0 || dataLength > SDB_CQ_MAX_RAW_BYTES) {
    taosMemoryFree(data);
    return TSDB_CODE_INVALID_JSON_FORMAT;
  }

  SSdbRaw *raw = sdbAllocRaw(type, (int8_t)sver, dataLength);
  if (raw == NULL) {
    taosMemoryFree(data);
    return terrno;
  }
  memcpy(raw->pData, data, dataLength);
  taosMemoryFree(data);
  code = sdbSetRawStatus(raw, (ESdbStatus)status);
  if (code == 0) {
    int32_t version = SDB_FILE_VERSION_INITIAL;
    code = sdbClassifyRawFileVersion(pSdb, raw, &version);
    if (code == 0 && version > *minimumFileVersion) *minimumFileVersion = version;
  }

  SSdbRow *row = NULL;
  SSdbRaw *replacement = NULL;
  if (code == 0) {
    if (pSdb->decodeFps[type] == NULL || (isOverlayType(type) && pSdb->encodeFps[type] == NULL)) {
      mError("import validation: missing codec for type:%s", sdbTableName(type));
      code = TSDB_CODE_INVALID_JSON_FORMAT;
    } else {
      row = pSdb->decodeFps[type](raw);
      if (row == NULL) {
        code = terrno != 0 ? terrno : TSDB_CODE_INVALID_DATA_FMT;
        mError("import validation: failed to decode type:%s since %s", sdbTableName(type), tstrerror(code));
      } else {
        row->type = type;
        if (isOverlayType(type)) {
          SJson *fields = tjsonGetObjectItem(rec, "fields");
          if (fields != NULL) applyOverlay(type, sdbGetRowObj(row), fields);
          replacement = pSdb->encodeFps[type](sdbGetRowObj(row));
          if (replacement == NULL) {
            code = terrno != 0 ? terrno : TSDB_CODE_INVALID_DATA_FMT;
          } else if ((code = sdbSetRawStatus(replacement, (ESdbStatus)status)) == 0) {
            int32_t version = SDB_FILE_VERSION_INITIAL;
            code = sdbClassifyRawFileVersion(pSdb, replacement, &version);
            if (code == 0 && version > *minimumFileVersion) *minimumFileVersion = version;
          }
        }
      }
    }
  }

  if (row != NULL) sdbFreeRow(pSdb, row, false);
  if (replacement != NULL) sdbFreeRaw(replacement);
  sdbFreeRaw(raw);
  return code;
}

int32_t mndValidateSdbRecords(SSdb *pSdb, SJson *records, int32_t *minimumFileVersion) {
  if (pSdb == NULL || records == NULL || minimumFileVersion == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  int32_t count = tjsonGetArraySize(records);
  if (count < 0) return TSDB_CODE_INVALID_JSON_FORMAT;
  int32_t version = SDB_FILE_VERSION_INITIAL;
  for (int32_t index = 0; index < count; ++index) {
    SJson *record = tjsonGetArrayItem(records, index);
    if (record == NULL) return TSDB_CODE_INVALID_JSON_FORMAT;
    int32_t code = mndValidateSdbRecord(pSdb, record, &version);
    if (code != 0) return code;
  }
  *minimumFileVersion = version;
  return 0;
}

bool isOverlayType(ESdbType t) {
  // NOTE: kept in exact 1:1 sync with applyOverlay()'s switch below -- every type here must have
  // a corresponding overlayXxx()/case, and vice versa, or records would silently decode+re-encode
  // with no overlay effect (harmless but pointless) or worse, be missing an intended overlay.
  return t == SDB_DNODE || t == SDB_CLUSTER || t == SDB_VGROUP || t == SDB_DB || t == SDB_CFG ||
         t == SDB_COMPACT || t == SDB_ARBGROUP;
  // SDB_USER intentionally excluded: privileges live in an opaque blob; rawData round-trip only.
  // SDB_MNODE intentionally excluded: no editable scalar fields (role is sync-managed); rawData round-trip only.
}

// helpers: only overwrite when the JSON key is present
static void ovStr(SJson *f, const char *k, char *dst, int32_t cap) {
  if (tjsonGetObjectItem(f, k) == NULL) return;
  int32_t code = tjsonGetStringValue1(f, k, dst, cap);
  if (code != 0) {
    mError("import: failed to overlay field:%s since %s", k, tstrerror(code));
  }
}
#define OV_NUM(f, k, lval)                          \
  do {                                              \
    if (tjsonGetObjectItem((f), (k)) != NULL) {     \
      int32_t _c = 0;                               \
      tjsonGetNumberValue((f), (k), (lval), _c);    \
      (void)_c;                                     \
    }                                               \
  } while (0)

// Overlay a JSON bool field (must be 0 or 1) onto an int8_t target. Rejects any
// other value so we never silently truncate an out-of-range number into the field.
static int32_t ovBool(SJson *f, const char *k, int8_t *dst) {
  if (tjsonGetObjectItem(f, k) == NULL) return TSDB_CODE_SUCCESS;
  int64_t v = 0;
  int32_t code = 0;
  tjsonGetNumberValue(f, k, v, code);
  if (code != 0) {
    mError("import: failed to overlay field:%s since %s", k, tstrerror(code));
    return code;
  }
  if (v != 0 && v != 1) {
    mError("import: invalid bool value for field:%s, must be 0 or 1", k);
    return TSDB_CODE_INVALID_PARA;
  }
  *dst = (int8_t)v;
  return TSDB_CODE_SUCCESS;
}

void overlayDnode(SDnodeObj *p, SJson *f) {
  ovStr(f, "fqdn", p->fqdn, sizeof(p->fqdn));
  OV_NUM(f, "port", p->port);
}

void overlayVgroup(SVgObj *p, SJson *f) {
  OV_NUM(f, "replica", p->replica);
  SJson *reps = tjsonGetObjectItem(f, "replicas");
  if (reps != NULL) {
    int32_t nr = tjsonGetArraySize(reps);
    for (int32_t i = 0; i < nr && i < TSDB_MAX_REPLICA; ++i) {
      SJson *r = tjsonGetArrayItem(reps, i);
      OV_NUM(r, "dnodeId", p->vnodeGid[i].dnodeId);
    }
  }
}

void overlayCluster(SClusterObj *p, SJson *f) { ovStr(f, "name", p->name, sizeof(p->name)); }

void overlayDb(SDbObj *p, SJson *f) {
  OV_NUM(f, "replications", p->cfg.replications);
  OV_NUM(f, "buffer", p->cfg.buffer);
  OV_NUM(f, "walLevel", p->cfg.walLevel);
}

void overlayConfig(SConfigObj *p, SJson *f) {
  // dtype is fixed by the record; overwrite the value union according to it
  SJson *v = tjsonGetObjectItem(f, "value");
  if (v == NULL) return;
  const char *s = cJSON_GetStringValue(v);
  if (s == NULL) return;
  switch (p->dtype) {
    case CFG_DTYPE_BOOL:  p->bval = (bool)atoll(s); break;
    case CFG_DTYPE_INT32: p->i32 = (int32_t)atoll(s); break;
    case CFG_DTYPE_INT64: p->i64 = (int64_t)atoll(s); break;
    case CFG_DTYPE_FLOAT:
    case CFG_DTYPE_DOUBLE: p->fval = (float)atof(s); break;
    default: /* string-like: point str at a copy owned by the decoded object's arena is unsafe;
                for string configs prefer editing rawData. Skip to stay lossless. */
      break;
  }
}

void overlayCompact(SCompactObj *p, SJson *f) {
  OV_NUM(f, "compactId", p->compactId);
  OV_NUM(f, "startTime", p->startTime);
  ovStr(f, "dbname", p->dbname, sizeof(p->dbname));
  // compactDetail edits: rare; leave nested array from decoded raw untouched for losslessness.
}

// Apply operator-edited JSON fields back onto a decoded SArbGroup during
// mndModifySdb import. Only keys present in the JSON are overwritten (the
// OV_NUM/ovStr helpers no-op when the key is absent), so omitted fields keep
// their decoded value. vgId is deliberately NOT overlaid: it is the sdb primary
// key and editing it would re-key the record and corrupt the table.
void overlayArbGroup(SArbGroup *p, SJson *f) {
  mDebug("arbgroup:%d, overlay import start", p->vgId);
  OV_NUM(f, "dbUid", p->dbUid);
  for (int32_t i = 0; i < TSDB_ARB_GROUP_MEMBER_NUM; ++i) {
    char            key[32] = {0};
    SArbGroupMember *m = &p->members[i];
    (void)snprintf(key, sizeof(key), "member%d.dnodeId", i);
    OV_NUM(f, key, m->info.dnodeId);
    (void)snprintf(key, sizeof(key), "member%d.token", i);
    ovStr(f, key, m->state.token, TSDB_ARB_TOKEN_SIZE);
  }
  ovBool(f, "isSync", &p->isSync);
  OV_NUM(f, "code", p->code);
  OV_NUM(f, "updateTimeMs", p->updateTimeMs);
  OV_NUM(f, "assignedLeader.assignedDnodeId", p->assignedLeader.assignedDnodeId);
  ovStr(f, "assignedLeader.token", p->assignedLeader.token, TSDB_ARB_TOKEN_SIZE);
  ovBool(f, "assignedLeader.assignAcked", &p->assignedLeader.assignAcked);
  OV_NUM(f, "version", p->version);
  mDebug("arbgroup:%d, overlay import done", p->vgId);
}

static void applyOverlay(ESdbType type, void *pObj, SJson *fields) {
  switch (type) {
    case SDB_DNODE:   overlayDnode((SDnodeObj *)pObj, fields); break;
    case SDB_VGROUP:  overlayVgroup((SVgObj *)pObj, fields); break;
    case SDB_CLUSTER: overlayCluster((SClusterObj *)pObj, fields); break;
    case SDB_DB:      overlayDb((SDbObj *)pObj, fields); break;
    case SDB_CFG:     overlayConfig((SConfigObj *)pObj, fields); break;
    case SDB_COMPACT: overlayCompact((SCompactObj *)pObj, fields); break;
    case SDB_ARBGROUP: overlayArbGroup((SArbGroup *)pObj, fields); break;
    default: break;
  }
}

static int32_t overlayImport(SSdb *pSdb, ESdbType type, int8_t status, int8_t sver, SJson *rec) {
  int32_t  code = 0;
  uint8_t *pData = NULL;
  SSdbRaw *pDecRaw = NULL, *pNewRaw = NULL;
  SSdbRow *pRow = NULL;

  if (pSdb->decodeFps[type] == NULL || pSdb->encodeFps[type] == NULL) {
    return importRawData(pSdb, type, status, sver, rec);  // fall back
  }

  SJson      *itemRaw = tjsonGetObjectItem(rec, "rawData");
  const char *b64 = (itemRaw != NULL) ? cJSON_GetStringValue(itemRaw) : NULL;
  if (b64 == NULL || b64[0] == '\0') {
    mError("import: record type:%s has empty rawData", sdbTableName(type));
    return TSDB_CODE_INVALID_JSON_FORMAT;
  }

  int32_t dataLen = 0;
  if ((code = base64_decode(b64, (int32_t)strlen(b64), &dataLen, &pData)) != 0) return code;

  pDecRaw = sdbAllocRaw(type, sver, dataLen);
  if (pDecRaw == NULL) {
    taosMemoryFree(pData);
    return terrno;
  }
  memcpy(pDecRaw->pData, pData, dataLen);
  if ((code = sdbSetRawDataLen(pDecRaw, dataLen)) != 0) goto _over;
  if ((code = sdbSetRawStatus(pDecRaw, (ESdbStatus)status)) != 0) goto _over;

  pRow = pSdb->decodeFps[type](pDecRaw);
  if (pRow == NULL) {
    code = terrno ? terrno : TSDB_CODE_INVALID_DATA_FMT;
    goto _over;
  }
  // decodeFps[type] alone does not set pRow->type (normally done by the sdbWriteWithoutFree
  // wrapper right after decoding, see sdbHash.c). Since we call the decode fp directly here and
  // later free pRow via sdbFreeRow(), which dispatches deleteFps[pRow->type], leaving this unset
  // would misroute to deleteFps[0] (SDB_TRANS) and crash on an unrelated object type.
  pRow->type = type;

  void *pObj = sdbGetRowObj(pRow);
  if (pObj == NULL) {
    code = TSDB_CODE_OUT_OF_MEMORY;
    goto _over;
  }
  SJson *fields = tjsonGetObjectItem(rec, "fields");
  if (fields != NULL) applyOverlay(type, pObj, fields);

  pNewRaw = pSdb->encodeFps[type](pObj);
  if (pNewRaw == NULL) {
    code = terrno;
    goto _over;
  }
  if ((code = sdbSetRawStatus(pNewRaw, (ESdbStatus)status)) != 0) goto _over;

  code = sdbWrite(pSdb, pNewRaw);  // takes ownership
  pNewRaw = NULL;

_over:
  taosMemoryFree(pData);
  if (pDecRaw != NULL) sdbFreeRaw(pDecRaw);
  if (pRow != NULL) sdbFreeRow(pSdb, pRow, false);
  if (pNewRaw != NULL) sdbFreeRaw(pNewRaw);
  return code;
}

static int32_t mndImportRecord(SMnode *pMnode, SJson *rec) {
  char    typeName[TSDB_TABLE_NAME_LEN] = {0};
  int32_t code = tjsonGetStringValue1(rec, "type", typeName, sizeof(typeName));
  if (code != 0) return code;

  ESdbType type = sdbTypeFromName(typeName);
  if (type == SDB_MAX) {
    mError("import: unknown record type:%s", typeName);
    return TSDB_CODE_INVALID_JSON_FORMAT;
  }

  int64_t status = 0, sver = 0;
  tjsonGetNumberValue(rec, "status", status, code);
  tjsonGetNumberValue(rec, "sver", sver, code);

  if (isOverlayType(type)) {
    return overlayImport(pMnode->pSdb, type, (int8_t)status, (int8_t)sver, rec);
  }
  return importRawData(pMnode->pSdb, type, (int8_t)status, (int8_t)sver, rec);
}

int32_t mndModifySdb(char *path) {
  int32_t code = 0;
  int32_t lino = 0;
  SJson  *pJson = NULL;

  mInfo("start to modify sdb from json:%s", path);

  SMnode *pMnode = mndPrepareMnode(NULL);
  if (pMnode == NULL) return terrno;
  SSdb *pSdb = pMnode->pSdb;

  pJson = mndLoadSdbJson(path);
  if (pJson == NULL) return terrno;

  // capture header (JSON is authoritative for cluster version state)
  int64_t applyIndex = pSdb->applyIndex, applyTerm = pSdb->applyTerm, applyConfig = pSdb->applyConfig;
  (void)tjsonGetBigIntValue(pJson, "applyIndex", &applyIndex);
  (void)tjsonGetBigIntValue(pJson, "applyTerm", &applyTerm);
  (void)tjsonGetBigIntValue(pJson, "applyConfig", &applyConfig);
  int64_t snapshotFileVersion = SDB_FILE_VERSION_INITIAL;
  (void)tjsonGetBigIntValue(pJson, "snapshotFileVersion", &snapshotFileVersion);
  if (snapshotFileVersion != SDB_FILE_VERSION_INITIAL &&
      snapshotFileVersion != SDB_FILE_VERSION_CURRENT) {
    code = TSDB_CODE_SDB_INVALID_DATA_VER;
    goto _OVER;
  }

  int64_t maxId[SDB_MAX];
  int64_t tableVer[SDB_MAX];
  for (int32_t t = 0; t < SDB_MAX; ++t) {
    maxId[t] = pSdb->maxId[t];
    tableVer[t] = pSdb->tableVer[t];
  }
  SJson *maxIds = tjsonGetObjectItem(pJson, "maxIds");
  SJson *tableVers = tjsonGetObjectItem(pJson, "tableVers");
  for (int32_t t = 0; t < SDB_MAX; ++t) {
    const char *n = sdbTableName(t);
    if (n == NULL) continue;
    if (maxIds != NULL) (void)tjsonGetBigIntValue(maxIds, n, &maxId[t]);
    if (tableVers != NULL) (void)tjsonGetBigIntValue(tableVers, n, &tableVer[t]);
  }

  SJson *records = tjsonGetObjectItem(pJson, "records");
  int32_t minimumFileVersion = SDB_FILE_VERSION_INITIAL;
  code = mndValidateSdbRecords(pSdb, records, &minimumFileVersion);
  if (code != 0) goto _OVER;
  if (snapshotFileVersion > minimumFileVersion) minimumFileVersion = (int32_t)snapshotFileVersion;
  if (minimumFileVersion == SDB_FILE_VERSION_INITIAL) {
    for (int32_t t = SDB_FILE_V1_LAST_TABLE_INDEX; t < SDB_MAX; ++t) {
      if (maxId[t] != 0 || tableVer[t] != 0) {
        minimumFileVersion = SDB_FILE_VERSION_CURRENT;
        break;
      }
    }
  }
  TAOS_CHECK_GOTO(sdbRequireFileVersion(pSdb, minimumFileVersion), &lino, _OVER);

  // reset: JSON becomes the full desired state; omitted records are dropped
  sdbResetData(pSdb);

  int32_t n = tjsonGetArraySize(records);
  mInfo("import %d records from json", n);

  // Import grouped by type, in descending ESdbType order. This mirrors the
  // on-disk sdb.data record order (see sdbWriteFileImp/sdbReadFileImp, which
  // iterate types from SDB_MAX-1 down to 0), so that a row's insert callback
  // can find types it depends on (e.g. SDB_MNODE looks up its SDB_DNODE)
  // already present, regardless of the record's position in the JSON array.
  for (int32_t t = SDB_MAX - 1; t >= 0; --t) {
    const char *typeName = sdbTableName(t);
    if (typeName == NULL) continue;
    for (int32_t i = 0; i < n; ++i) {
      SJson *rec = tjsonGetArrayItem(records, i);
      char   recType[TSDB_TABLE_NAME_LEN] = {0};
      if (tjsonGetStringValue1(rec, "type", recType, sizeof(recType)) != 0) continue;
      if (strcmp(recType, typeName) != 0) continue;
      TAOS_CHECK_GOTO(mndImportRecord(pMnode, rec), &lino, _OVER);
    }
  }
  TAOS_CHECK_GOTO(mndCqRebuildSubscriptionIndex(pMnode), &lino, _OVER);

  // restore header (sdbResetData zeroed these to -1/0)
  pSdb->applyIndex = applyIndex;
  pSdb->applyTerm = applyTerm;
  pSdb->applyConfig = applyConfig;
  pSdb->commitIndex = applyIndex;
  pSdb->commitTerm = applyTerm;
  pSdb->commitConfig = applyConfig;
  for (int32_t t = 0; t < SDB_MAX; ++t) {
    pSdb->maxId[t] = maxId[t];
    pSdb->tableVer[t] = tableVer[t];
  }

  mInfo("write back to sdb file");
  TAOS_CHECK_GOTO(sdbWriteFileForDump(pSdb, -1), &lino, _OVER);

  mInfo("modify sdb success");

_OVER:
  if (pJson != NULL) cJSON_Delete(pJson);
  if (code != 0) mError("failed to modify sdb, file:%s at line:%d since %s", path, lino, tstrerror(code));
  TAOS_RETURN(code);
}

#pragma GCC diagnostic pop
