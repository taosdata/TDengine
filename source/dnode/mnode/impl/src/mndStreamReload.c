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

#include "cmdnodes.h"
#include "executor.h"
#include "extConnector.h"
#include "functionMgt.h"
#include "mndCluster.h"
#include "mndDb.h"
#include "mndDnode.h"
#include "mndMnode.h"
#include "mndPrivilege.h"
#include "mndSnode.h"
#include "mndStream.h"
#include "mndToken.h"
#include "mndTrans.h"
#include "mndTxn.h"
#include "mndUser.h"
#include "mndView.h"
#include "parser.h"
#include "tconv.h"
#include "tdatablock.h"
#include "tgrant.h"
#include "tname.h"
#include "tsha.h"

static bool sameName(const char *a, const char *b) { return strcmp(a ? a : "", b ? b : "") == 0; }

static int8_t reloadFirstDayOfWeek(const SStreamTimeConfig *config) {
  // Trigger recovery uses Monday for definitions that predate persisted time settings.
  return config->timezone[0] ? config->firstDayOfWeek : 1;
}

static int32_t checkFields(const SArray *saved, const SArray *actual, bool compareTypeMod, char *message,
                           size_t capacity) {
  if (taosArrayGetSize(saved) != taosArrayGetSize(actual)) {
    snprintf(message, capacity, "output field count changed");
    return TSDB_CODE_STREAM_INVALID_OUT_TABLE;
  }
  for (int32_t i = 0; i < taosArrayGetSize(saved); ++i) {
    const SFieldWithOptions *a = taosArrayGet(saved, i);
    const SFieldWithOptions *b = taosArrayGet(actual, i);
    if (!sameName(a->name, b->name) || a->type != b->type || a->bytes != b->bytes ||
        (compareTypeMod && a->typeMod != b->typeMod) || a->flags != b->flags) {
      snprintf(message, capacity, "output mismatch at field %s", a->name);
      return TSDB_CODE_STREAM_INVALID_OUT_TABLE;
    }
  }
  return 0;
}

// Compare the source bindings used to choose an output child. Projection slot numbers belong to the new plan.
static int32_t checkRoutingExpr(SNode *old, SNode *next) {
  SNodeList *saved = NULL, *current = NULL;
  int32_t    code = nodesCollectColumnsFromNode(old, NULL, COLLECT_COL_TYPE_ALL, &saved);
  if (!code) code = nodesCollectColumnsFromNode(next, NULL, COLLECT_COL_TYPE_ALL, &current);
  if (!code && LIST_LENGTH(saved) != LIST_LENGTH(current)) code = TSDB_CODE_STREAM_INVALID_OUT_TABLE;
  if (!code) {
    SNode *left, *right;
    FORBOTH(left, saved, right, current) {
      const SColumnNode *a = (const SColumnNode *)left, *b = (const SColumnNode *)right;
      if (a->tableId != b->tableId || a->colId != b->colId || strcmp(a->colName, b->colName) ||
          a->node.resType.type != b->node.resType.type || a->node.resType.bytes != b->node.resType.bytes ||
          a->node.resType.precision != b->node.resType.precision || a->node.resType.scale != b->node.resType.scale) {
        code = TSDB_CODE_STREAM_INVALID_OUT_TABLE;
        break;
      }
    }
  }
  nodesDestroyList(saved);
  nodesDestroyList(current);
  return code;
}

static int32_t checkRouting(const char *old, const char *next, bool list) {
  if (sameName(old, next)) return 0;
  if (!old || !next) return TSDB_CODE_STREAM_INVALID_OUT_TABLE;
  if (list) {
    SNodeList *saved = NULL, *current = NULL;
    int32_t    code = nodesStringToList(old, &saved);
    if (!code) code = nodesStringToList(next, &current);
    if (!code && LIST_LENGTH(saved) != LIST_LENGTH(current)) code = TSDB_CODE_STREAM_INVALID_OUT_TABLE;
    if (!code) {
      SNode *left, *right;
      FORBOTH(left, saved, right, current) {
        code = checkRoutingExpr(left, right);
        if (code) break;
      }
    }
    nodesDestroyList(saved);
    nodesDestroyList(current);
    return code;
  }
  SNode  *saved = NULL, *current = NULL;
  int32_t code = nodesStringToNode(old, &saved);
  if (!code) code = nodesStringToNode(next, &current);
  if (!code) code = checkRoutingExpr(saved, current);
  nodesDestroyNode(saved);
  nodesDestroyNode(current);
  return code;
}

int32_t mndStreamValidateReloadPlan(const SCMCreateStreamReq *old, const SCMCreateStreamReq *plan, char *message,
                                    size_t capacity) {
  if (old->streamId != plan->streamId || !sameName(old->name, plan->name) ||
      !sameName(old->triggerDB, plan->triggerDB) || !sameName(old->triggerTblName, plan->triggerTblName) ||
      old->triggerTblUid != plan->triggerTblUid || old->triggerTblSuid != plan->triggerTblSuid ||
      old->triggerTblType != plan->triggerTblType || old->triggerType != plan->triggerType ||
      old->triggerPrec != plan->triggerPrec ||
      old->watermark != plan->watermark || old->fillHistory != plan->fillHistory ||
      old->fillHistoryFirst != plan->fillHistoryFirst || old->fillHistoryStartTime != plan->fillHistoryStartTime) {
    snprintf(message, capacity, "stream definition or trigger identity changed");
    return TSDB_CODE_MND_STREAM_NOT_AVAILABLE;
  }
  if (reloadFirstDayOfWeek(&old->timeConfig) != reloadFirstDayOfWeek(&plan->timeConfig) ||
      (old->timeConfig.timezone[0] && !sameName(old->timeConfig.timezone, plan->timeConfig.timezone))) {
    snprintf(message, capacity, "stream timezone or first day of week changed");
    return TSDB_CODE_MND_STREAM_NOT_AVAILABLE;
  }
  // External trigger tables have no local UID. Their remote binding identifies the input to the checkpoint.
  const SStreamExtTriggerSpec *savedTrigger = NULL, *newTrigger = NULL;
  TAOS_CHECK_RETURN(mndStreamGetExtTriggerSpec(old, &savedTrigger));
  TAOS_CHECK_RETURN(mndStreamGetExtTriggerSpec(plan, &newTrigger));
  if ((savedTrigger == NULL) != (newTrigger == NULL) ||
      (savedTrigger && (savedTrigger->sourceType != newTrigger->sourceType ||
                        !sameName(savedTrigger->sourceName, newTrigger->sourceName) ||
                        !sameName(savedTrigger->host, newTrigger->host) || savedTrigger->port != newTrigger->port ||
                        !sameName(savedTrigger->extDb, newTrigger->extDb) ||
                        !sameName(savedTrigger->extSchema, newTrigger->extSchema) ||
                        !sameName(savedTrigger->extTable, newTrigger->extTable) ||
                        !sameName(savedTrigger->tsColumn, newTrigger->tsColumn)))) {
    snprintf(message, capacity, "external trigger source, endpoint, table or timestamp column changed");
    return TSDB_CODE_MND_STREAM_NOT_AVAILABLE;
  }
  if (savedTrigger && savedTrigger->sourceType == EXT_SOURCE_INFLUXDB) {
    EExtSQLDialect savedDialect, newDialect;
    char savedRp[TSDB_EXT_INFLUX_RP_LEN], newRp[TSDB_EXT_INFLUX_RP_LEN];
    int32_t code = extConnectorParseInfluxOptions(savedTrigger->options, savedTrigger->extSchema, &savedDialect, savedRp);
    if (!code) code = extConnectorParseInfluxOptions(newTrigger->options, newTrigger->extSchema, &newDialect, newRp);
    if (code || savedDialect != newDialect || strcmp(savedRp, newRp)) {
      snprintf(message, capacity, "cannot reuse checkpoint for this InfluxDB provider or retention policy");
      return code ? code : TSDB_CODE_MND_STREAM_NOT_AVAILABLE;
    }
  }
  if (!sameName(old->outDB, plan->outDB) || !sameName(old->outTblName, plan->outTblName) ||
      old->outTblType != plan->outTblType || (old->outTableUid && old->outTableUid != plan->outTableUid) ||
      (old->outStbUid && old->outStbUid != plan->outStbUid) || (old->outTblName && !plan->outTblExists)) {
    snprintf(message, capacity, "output table %s no longer exists or its identity changed",
             old->outTblName ? old->outTblName : "");
    return TSDB_CODE_STREAM_INVALID_OUT_TABLE;
  }
  TAOS_CHECK_RETURN(checkFields(old->outCols, plan->outCols, true, message, capacity));
  TAOS_CHECK_RETURN(checkFields(old->outTags, plan->outTags, false, message, capacity));
  int32_t code = checkRouting(old->partitionCols, plan->partitionCols, true);
  if (!code) code = checkRouting(old->rollupTagCols, plan->rollupTagCols, true);
  if (!code) code = checkRouting(old->subTblNameExpr, plan->subTblNameExpr, false);
  if (!code) code = checkRouting(old->tagValueExpr, plan->tagValueExpr, true);
  if (code) {
    snprintf(message, capacity, "output partition key, child name or tag binding changed");
    return code;
  }
  const SArray *saved[] = {old->colCids, old->tagCids};
  const SArray *actual[] = {plan->colCids, plan->tagCids};
  for (int32_t i = 0; i < 2; ++i) {
    size_t count = taosArrayGetSize(saved[i]);
    if (count && (count != taosArrayGetSize(actual[i]) ||
                  memcmp(taosArrayGet(saved[i], 0), taosArrayGet(actual[i], 0), count * sizeof(col_id_t)))) {
      snprintf(message, capacity, "output column or tag identity changed");
      return TSDB_CODE_STREAM_INVALID_OUT_TABLE;
    }
  }
  return 0;
}

static int32_t reloadViewExists(void *param, const SName *name, bool *exists) {
  *exists = false;
#ifdef TD_ENTERPRISE
  char fullName[TSDB_TABLE_FNAME_LEN];
  TAOS_CHECK_RETURN(tNameExtractFullName(name, fullName));
  SViewObj *view = mndAcquireView(param, fullName);
  if (!view) return terrno;  // mndAcquireView returns success for a missing name.
  *exists = true;
  mndReleaseView(param, view);
#endif
  return TSDB_CODE_SUCCESS;
}

static int32_t compileReloadPlan(SMnode *mnode, SUserObj *user, const SCMCreateStreamReq *old, SCMCreateStreamReq *plan,
                                 char *message, size_t capacity) {
  if (old->tsmaId || !old->sql || !old->sql[0]) return TSDB_CODE_MND_STREAM_NO_CREATE_SQL;
  initQueryModuleMsgHandle();
  TAOS_CHECK_RETURN(qInitKeywordsTable());
  TAOS_CHECK_RETURN(fmFuncMgtInit());

  SParseContext ctx = {.acctId = user->acctId,
                       .db = old->parseDb[0] ? old->parseDb : NULL,
                       .pTransporter = mnode->msgCb.clientRpc,
                       .pUser = user->user,
                       .userId = user->uid,
                       .isSuperUser = user->superUser,
                       .enableSysInfo = user->sysInfo,
                       .svrVer = td_version,
                       .pMsg = message,
                       .msgLen = capacity,
                       .minSecLevel = user->minSecLevel,
                       .maxSecLevel = user->maxSecLevel,
                       .sodInitial = mnode->sodPhase == TSDB_SOD_PHASE_INITIAL,
                       .macMode = mnode->macActive == MAC_MODE_MANDATORY,
                       .firstDayOfWeek = reloadFirstDayOfWeek(&old->timeConfig)};
  if (!ctx.db) {
    ctx.reloadStreamDb = mndGetDbStr(old->streamDB);
    ctx.reloadViewExists = reloadViewExists;
    ctx.reloadViewParam = mnode;
  }

  mndGetMnodeEpSet(mnode, &ctx.mgmtEpSet);
  int32_t code = catalogGetStreamReloadHandle(mnode->clusterId, &ctx.pCatalog);
  if (code == TSDB_CODE_CTG_NOT_READY) {
    code = catalogInit(NULL);
    if (code && code != TSDB_CODE_CTG_INVALID_INPUT) return code;
    code = catalogGetStreamReloadHandle(mnode->clusterId, &ctx.pCatalog);
  }
  TAOS_CHECK_RETURN(code);
  if (old->charset[0]) {
    ctx.charsetCxt = taosConvInit(old->charset);
    if (!ctx.charsetCxt) return TSDB_CODE_CHARSET_CONVERT_ERROR;
  }
  if (old->timeConfig.timezone[0]) {
    tstrncpy(ctx.timezoneName, old->timeConfig.timezone, sizeof(ctx.timezoneName));
    ctx.timezone = tzalloc(ctx.timezoneName);
    if (!ctx.timezone) return TSDB_CODE_INVALID_PARA;
  }
  char *sql = taosStrdup(old->sql);
  if (sql) {
    ctx.pSql = sql;
    ctx.sqlLen = strlen(sql);
    code = qCompileStreamForReload(&ctx, old, plan);
    if (!code) code = mndStreamValidateReloadPlan(old, plan, message, capacity);
    if (!code) {
      taosMemoryFree(plan->sql);
      plan->sql = taosStrdup(old->sql);
      if (!plan->sql) code = terrno;
    }
  } else {
    code = terrno;
  }
  taosMemoryFree(sql);
  if (ctx.timezone) tzfree(ctx.timezone);
  return code;
}

typedef struct {
  char    name[TSDB_STREAM_FNAME_LEN];
  int64_t streamId;
} SReloadTarget;

typedef struct {
  SReloadTarget target;
  int64_t       operation;
  int64_t       userId;
  int32_t       parent;
  int32_t       index;
  int32_t       total;
  char          user[TSDB_USER_LEN];
  char          tokenName[TSDB_TOKEN_NAME_LEN];
  uint8_t       tokenDigest[SHA256_DIGEST_SIZE];
  bool          hasTokenDigest;
} SReloadStep;

// The immutable request is followed by a fixed-size receipt. The transaction persists both
// the receipt and actionPos when a serial action completes.
typedef struct {
  uint8_t code[sizeof(int32_t)];
  char    message[TSDB_RESERVE_VALUE_LEN];
} SReloadReceipt;

static int32_t encodeStep(void *buf, int32_t len, const SReloadStep *step) {
  SEncoder e = {0};
  int32_t  code = 0, lino = 0;
  tEncoderInit(&e, buf, len);
  TAOS_CHECK_EXIT(tStartEncode(&e));
  TAOS_CHECK_EXIT(tEncodeI64(&e, step->operation));
  TAOS_CHECK_EXIT(tEncodeI32(&e, step->parent));
  TAOS_CHECK_EXIT(tEncodeI32(&e, step->index));
  TAOS_CHECK_EXIT(tEncodeI32(&e, step->total));
  TAOS_CHECK_EXIT(tEncodeI64(&e, step->target.streamId));
  TAOS_CHECK_EXIT(tEncodeCStr(&e, step->target.name));
  TAOS_CHECK_EXIT(tEncodeI64(&e, step->userId));
  TAOS_CHECK_EXIT(tEncodeCStr(&e, step->user));
  TAOS_CHECK_EXIT(tEncodeCStr(&e, step->tokenName));
  if (step->tokenName[0]) TAOS_CHECK_EXIT(tEncodeFixed(&e, step->tokenDigest, sizeof(step->tokenDigest)));
  tEndEncode(&e);
  code = e.pos;
_exit:
  tEncoderClear(&e);
  return code;
}

static int32_t decodeStep(void *buf, int32_t len, SReloadStep *step) {
  if (len <= (int32_t)sizeof(SReloadReceipt)) return TSDB_CODE_INVALID_MSG;
  int32_t  code = 0, lino = 0;
  SDecoder d = {0};
  tDecoderInit(&d, buf, len - sizeof(SReloadReceipt));
  TAOS_CHECK_EXIT(tStartDecode(&d));
  TAOS_CHECK_EXIT(tDecodeI64(&d, &step->operation));
  TAOS_CHECK_EXIT(tDecodeI32(&d, &step->parent));
  TAOS_CHECK_EXIT(tDecodeI32(&d, &step->index));
  TAOS_CHECK_EXIT(tDecodeI32(&d, &step->total));
  TAOS_CHECK_EXIT(tDecodeI64(&d, &step->target.streamId));
  TAOS_CHECK_EXIT(tDecodeCStrToFixed(&d, step->target.name, sizeof(step->target.name)));
  TAOS_CHECK_EXIT(tDecodeI64(&d, &step->userId));
  TAOS_CHECK_EXIT(tDecodeCStrToFixed(&d, step->user, sizeof(step->user)));
  TAOS_CHECK_EXIT(tDecodeCStrToFixed(&d, step->tokenName, sizeof(step->tokenName)));
  if (step->tokenName[0] && !tDecodeIsEnd(&d)) {
    TAOS_CHECK_EXIT(tDecodeFixed(&d, step->tokenDigest, sizeof(step->tokenDigest)));
    step->hasTokenDigest = true;
  }
  if (!step->operation || !step->target.streamId || !step->target.name[0] || step->index < 0 ||
      step->index >= step->total || !tDecodeIsEnd(&d))
    TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
  tEndDecode(&d);
_exit:
  tDecoderClear(&d);
  return code;
}

static int32_t compareTargets(const void *left, const void *right) {
  return strcmp(((const SReloadTarget *)left)->name, ((const SReloadTarget *)right)->name);
}

static int32_t checkReloadDb(SMnode *mnode, SUserObj *user, const char *token, const char *dbName) {
  SName name = {0};
  TAOS_CHECK_RETURN(tNameFromString(&name, dbName, T_NAME_ACCT | T_NAME_DB));
  if (name.acctId != user->acctId) return TSDB_CODE_MND_NO_RIGHTS;
  SDbObj *db = mndAcquireDb(mnode, dbName);
  if (!db) return terrno;
  int32_t code = mndCheckDbPrivilege(mnode, user->user, token, MND_OPER_USE_DB, db);
  if (!code) code = mndCheckObjPrivilegeRecF(mnode, user, PRIV_STREAM_CREATE, PRIV_OBJ_DB, db->ownerId, dbName, NULL);
  mndReleaseDb(mnode, db);
  return code;
}

static int32_t skipCheckpointEntries(SDecoder *d, uint32_t entryBytes, int32_t *count) {
  int32_t n;
  TAOS_CHECK_RETURN(tDecodeI32(d, &n));
  if (n < 0 || (uint32_t)n > (d->size - d->pos) / entryBytes) return TSDB_CODE_INVALID_MSG;
  if (count) *count = n;
  return tDecodeFixed(d, NULL, (uint32_t)n * entryBytes);
}

// Only UID watermarks and virtual binding cutoffs can resume external input. Mapping a UID to
// a group does not record how far it was consumed. The Trigger matches candidates to its live readers.
static int32_t checkExternalReaderProgress(SDecoder *d, int32_t format, bool virtualTrigger) {
  const uint32_t pairBytes = 2 * sizeof(int64_t);
  int32_t readers;
  TAOS_CHECK_RETURN(tDecodeI32(d, &readers));
  if (readers < 0 || (uint32_t)readers > (d->size - d->pos) / (sizeof(int64_t) + sizeof(int32_t))) {
    return TSDB_CODE_INVALID_MSG;
  }
  for (int32_t i = 0; i < readers; ++i) {
    TAOS_CHECK_RETURN(tDecodeI64(d, NULL));  // reader task ID or registry entry ID
    if (format >= STREAM_TRIGGER_CHECKPOINT_ADD_EXT_REGISTRY_VERSION) {
      TAOS_CHECK_RETURN(tDecodeCStr(d, NULL));
      TAOS_CHECK_RETURN(tDecodeI64(d, NULL));  // generation
      TAOS_CHECK_RETURN(tDecodeI8(d, NULL));   // reader state
    }
    int32_t uids;
    TAOS_CHECK_RETURN(skipCheckpointEntries(d, pairBytes, &uids));
    if (uids) return 0;
    if (format >= STREAM_TRIGGER_CHECKPOINT_ADD_EXT_UID_MAPPING_VERSION) {
      TAOS_CHECK_RETURN(skipCheckpointEntries(d, pairBytes, NULL));
    }
    if (format >= STREAM_TRIGGER_CHECKPOINT_ADD_EXT_BOOTSTRAP_UID_VERSION) {
      TAOS_CHECK_RETURN(skipCheckpointEntries(d, pairBytes, NULL));
    }
  }
  if (virtualTrigger && format >= STREAM_TRIGGER_CHECKPOINT_ADD_EXT_BINDING_VERSION) {
    // virtual UID, group, kind, slot, column ID and timestamp, plus the owning registry from v15.
    uint32_t bindingBytes = 3 * sizeof(int64_t) + sizeof(int8_t) + sizeof(int32_t) + sizeof(int16_t);
    if (format >= STREAM_TRIGGER_CHECKPOINT_ADD_EXT_BINDING_REGISTRY_VERSION) bindingBytes += sizeof(int64_t);
    int32_t bindings;
    TAOS_CHECK_RETURN(skipCheckpointEntries(d, bindingBytes, &bindings));
    if (bindings) return 0;
  }
  return TSDB_CODE_MND_STREAM_NOT_AVAILABLE;
}

// Decode the common checkpoint prefix used by Trigger recovery. The Trigger owns the
// window-specific tail. Never rewrite this buffer or manufacture missing progress.
static int32_t checkProgress(SDecoder *d, const SStreamObj *stream, int32_t size, int32_t *version, bool *behind) {
  int64_t id;
  int32_t format, vgroups;
  TAOS_CHECK_RETURN(tStartDecode(d));
  if (d->size != size - sizeof(int32_t)) return TSDB_CODE_INVALID_MSG;
  TAOS_CHECK_RETURN(tDecodeI32(d, version));
  TAOS_CHECK_RETURN(tDecodeI64(d, &id));
  TAOS_CHECK_RETURN(tDecodeI32(d, &format));
  if (id != stream->pCreate->streamId || *version <= 0 || format < 1 || format > STREAM_TRIGGER_CHECKPOINT_FORMAT_VERSION)
    return TSDB_CODE_MND_STREAM_NOT_AVAILABLE;
  if (*version < atomic_load_32((int32_t *)&stream->reloadCheckpointVersion)) {
    *behind = true;
    return TSDB_CODE_MND_STREAM_NOT_AVAILABLE;
  }
  if (format >= STREAM_TRIGGER_CHECKPOINT_ADD_STATE_REPLAY_VERSION) {
    uint8_t flags;
    TAOS_CHECK_RETURN(tDecodeU8(d, &flags));
    if (flags & ~15 || ((flags & 4) && !(flags & 2))) return TSDB_CODE_INVALID_MSG;
  }
  TAOS_CHECK_RETURN(tDecodeI32(d, &vgroups));
  if (vgroups < 0 || vgroups > size / 12) return TSDB_CODE_INVALID_MSG;
  const SCMCreateStreamReq *create = stream->pCreate;
  // External calculation sources do not replace a local trigger's WAL position.
  bool virtualTrigger = STREAM_IS_VIRTUAL_TABLE(create->triggerTblType, create->flags);
  if (!vgroups && (format < STREAM_TRIGGER_CHECKPOINT_ADD_EXT_PROGRESS_VERSION ||
                   (create->triggerTblUid && !virtualTrigger))) {
    return TSDB_CODE_MND_STREAM_NOT_AVAILABLE;
  }
  for (int32_t i = 0; i < vgroups; ++i) {
    int32_t vg;
    int64_t start, saved, historyStart;
    TAOS_CHECK_RETURN(tDecodeI32(d, &vg));
    TAOS_CHECK_RETURN(tDecodeI64(d, &start));
    saved = start;
    if (format >= STREAM_TRIGGER_CHECKPOINT_ADD_LAST_SCAN_VERSION) TAOS_CHECK_RETURN(tDecodeI64(d, &saved));
    if (vg <= 0 || start < 0 || start > saved) return TSDB_CODE_MND_STREAM_NOT_AVAILABLE;
    if (format >= STREAM_TRIGGER_CHECKPOINT_STATE_SNAPSHOT_VERSION) {
      TAOS_CHECK_RETURN(tDecodeI64(d, &historyStart));
      if (start != saved || historyStart < 0 || historyStart > start) return TSDB_CODE_INVALID_MSG;
    }
  }
  TAOS_CHECK_RETURN(skipCheckpointEntries(d, 2 * sizeof(int64_t), NULL));  // group cutoff times
  int8_t finished = 0;
  if (!tDecodeIsEnd(d)) TAOS_CHECK_RETURN(tDecodeI8(d, &finished));
  if (create->fillHistory || create->fillHistoryFirst) {
    if (finished != 1) return TSDB_CODE_MND_STREAM_NOT_AVAILABLE;
    if (format < STREAM_TRIGGER_CHECKPOINT_STATE_SNAPSHOT_VERSION && stream->pCreate->triggerType == WINDOW_TYPE_STATE) {
      const SStateWinTrigger *state = &stream->pCreate->trigger.stateWin;
      STrueForInfo start = {.trueForType = state->startTrueForType, .count = state->startTrueForCount,
                            .duration = state->startTrueForDuration};
      STrueForInfo end = {.trueForType = state->endTrueForType, .count = state->endTrueForCount,
                          .duration = state->endTrueForDuration};
      if (!isTrueForSatisfied(&start, 0, 0, 0) || !isTrueForSatisfied(&end, 0, 0, 0))
        return TSDB_CODE_MND_STREAM_NOT_AVAILABLE;
    }
  }
  return vgroups ? 0 : checkExternalReaderProgress(d, format, virtualTrigger);
}

static int32_t readReloadCheckpointOnNode(SMnode *mnode, SStreamObj *stream, int32_t node, int32_t *version,
                                          bool *tryReplica, SRpcMsg *contents) {
  *tryReplica = false;
  SEpSet  eps = mndGetDnodeEpsetById(mnode, node);
  if (!eps.numOfEps) return TSDB_CODE_SNODE_NO_AVAILABLE_NODE;
  // The existing sync protocol defines version -1 as a read of the peer's current checkpoint.
  SRpcMsg query = {.msgType = TDMT_STREAM_SYNC_CHECKPOINT, .contLen = sizeof(SMsgHead) + 2 * INT_BYTES + LONG_BYTES};
  query.pCont = rpcMallocCont(query.contLen);
  if (!query.pCont) return terrno;
  SMsgHead *head = query.pCont;
  head->vgId = htonl(SNODE_HANDLE);
  head->contLen = htonl(query.contLen);
  int32_t header[] = {0, -1};
  memcpy(head + 1, header, sizeof(header));
  memcpy((char *)(head + 1) + sizeof(header), &stream->pCreate->streamId, sizeof(int64_t));
  SRpcMsg rsp = {0};
  int32_t code = rpcSendRecvWithTimeout(mnode->msgCb.clientRpc, &eps, &query, &rsp, NULL, tsStatusSRTimeoutMs);
  // A local wait can expire before any reply. A peer's TIMEOUT_ERROR can instead mean its encryption key is unavailable.
  if (code == TSDB_CODE_TIMEOUT_ERROR) *tryReplica = true;
  if (!code) code = rsp.code;
  if (!code) {
    SDecoder d = {0};
    int32_t  savedVersion = 0;
    if (rsp.pCont && rsp.contLen > (int32_t)sizeof(header) + LONG_BYTES) {
      tDecoderInit(&d, rsp.pCont, rsp.contLen);
      code = checkProgress(&d, stream, rsp.contLen, &savedVersion, tryReplica);
      if (!code && version) *version = savedVersion;
    } else if (rsp.pCont && rsp.contLen == (int32_t)sizeof(header) + LONG_BYTES &&
               memcmp(rsp.pCont, header, sizeof(header)) == 0 &&
               memcmp((const char *)rsp.pCont + sizeof(header), &stream->pCreate->streamId, LONG_BYTES) == 0) {
      *tryReplica = true;  // The peer explicitly reports no checkpoint for this stream.
      code = TSDB_CODE_MND_STREAM_NOT_AVAILABLE;
    } else {
      code = TSDB_CODE_INVALID_MSG;
    }
    tDecoderClear(&d);
  }
  if (!code && contents) {
    *contents = rsp;
  } else {
    rpcFreeCont(rsp.pCont);
  }
  return code;
}

static int32_t checkReloadCheckpointOnNode(SMnode *mnode, SStreamObj *stream, int32_t node, int32_t *version,
                                           bool *tryReplica) {
  return readReloadCheckpointOnNode(mnode, stream, node, version, tryReplica, NULL);
}

static int32_t getReloadPairNodes(SMnode *mnode, SStreamObj *stream, int32_t *mainId, int32_t *replicaId) {
  *mainId = atomic_load_32(&stream->mainSnodeId);
  SSnodeObj *snode = mndAcquireSnode(mnode, *mainId);
  if (!snode) return TSDB_CODE_SNODE_NO_AVAILABLE_NODE;
  *replicaId = snode->replicaId;
  mndReleaseSnode(mnode, snode);
  return 0;
}

int32_t mndStreamCheckReloadCheckpoint(SMnode *mnode, SStreamObj *stream, int32_t *version) {
  int32_t mainId = atomic_load_32(&stream->mainSnodeId);
  bool    tryReplica = false;
  int32_t code = checkReloadCheckpointOnNode(mnode, stream, mainId, version, &tryReplica);
  if (!tryReplica && !streamCheckpointPeerUnavailable(code)) return code;
  SSnodeObj *snode = mndAcquireSnode(mnode, mainId);
  if (!snode) return code;
  int32_t replicaId = snode->replicaId;
  mndReleaseSnode(mnode, snode);
  if (replicaId <= 0 || replicaId == mainId) return code;
  return checkReloadCheckpointOnNode(mnode, stream, replicaId, version, &tryReplica);
}

static void setReloadMessage(SStreamObj *stream, const char *phase, const SReloadStep *step) {
  taosWLockLatch(&stream->lock);
  if (step) {
    snprintf(stream->reloadMessage, sizeof(stream->reloadMessage), "%s [%d/%d]", phase, step->index + 1, step->total);
  } else {
    tstrncpy(stream->reloadMessage, phase, sizeof(stream->reloadMessage));
  }
  taosWUnLockLatch(&stream->lock);
}

// RELOAD runs outside the user transaction. Creations are private until commit, while an
// already committed stream with a pending DROP or ALTER remains visible but cannot be reloaded.
static int32_t checkReloadTxnState(SStreamObj *stream) {
  int32_t code = 0;
  taosRLockLatch(&stream->lock);
  if (stream->txnId) {
    code = (stream->txnStatus == META_TXN_PRE_CREATE || stream->txnStatus == META_TXN_PRE_CREATE_DROP)
               ? TSDB_CODE_MND_STREAM_NOT_EXIST
               : TSDB_CODE_TXN_RESOURCE_BUSY;
  }
  taosRUnLockLatch(&stream->lock);
  return code;
}

// Phase numbers are persisted in the transaction actions.
enum {
  HANDOFF_ARM = 1, HANDOFF_STOP, HANDOFF_START, HANDOFF_UNDO_CHECK, HANDOFF_UNDO_STOP, HANDOFF_UNDO_START,
  HANDOFF_ARM_STAGED, HANDOFF_STOP_STAGED, HANDOFF_UNDO_PUBLISH, HANDOFF_UNDO_CHECK_STAGED, HANDOFF_UNDO_DRAIN
};

static bool isUndoHandoffPhase(int32_t phase) {
  return phase == HANDOFF_UNDO_CHECK || phase == HANDOFF_UNDO_STOP || phase == HANDOFF_UNDO_START ||
         phase == HANDOFF_UNDO_PUBLISH || phase == HANDOFF_UNDO_CHECK_STAGED || phase == HANDOFF_UNDO_DRAIN;
}

static int32_t probeReloadNodeWithTimeout(SMnode *mnode, int32_t node, const SStreamReloadProbe *probe,
                                          int32_t *version, int32_t timeoutMs) {
  SEpSet eps = mndGetDnodeEpsetById(mnode, node);
  if (!eps.numOfEps) return TSDB_CODE_SNODE_NOT_FOUND;
  int32_t size = tSerializeStreamReloadProbe(NULL, 0, probe);
  if (size <= 0) return size ? size : TSDB_CODE_INVALID_MSG;
  SRpcMsg req = {.msgType = TDMT_STREAM_RELOAD_PROBE, .contLen = sizeof(SMsgHead) + size}, rsp = {0};
  req.pCont = rpcMallocCont(req.contLen);
  if (!req.pCont) return terrno;
  SMsgHead *head = req.pCont;
  head->vgId = htonl(SNODE_HANDLE);
  head->contLen = htonl(req.contLen);
  int32_t encoded = tSerializeStreamReloadProbe(head + 1, size, probe);
  if (encoded != size) {
    rpcFreeCont(req.pCont);
    return encoded < 0 ? encoded : TSDB_CODE_INVALID_MSG;
  }
  int32_t code = rpcSendRecvWithTimeout(mnode->msgCb.clientRpc, &eps, &req, &rsp, NULL, timeoutMs);
  if (!code) code = rsp.code;
  if (!code) {
    if (!rsp.pCont || rsp.contLen != sizeof(int32_t))
      code = TSDB_CODE_INVALID_MSG;
    else if (version)
      *version = ntohl(*(const int32_t *)rsp.pCont);
  }
  rpcFreeCont(rsp.pCont);
  return code;
}

static int32_t probeReloadNode(SMnode *mnode, int32_t node, const SStreamReloadProbe *probe, int32_t *version) {
  return probeReloadNodeWithTimeout(mnode, node, probe, version, tsStatusSRTimeoutMs);
}

typedef struct {
  bool       normal;
  bool       deployed;
  bool       building;
  int32_t    error;
  SStmTaskId trigger;
  SStmTaskId assignedTrigger;
} SReloadRuntime;

static SReloadRuntime getReloadRuntime(int64_t id, char *runningName) {
  SReloadRuntime state = {0};
  if (runningName) runningName[0] = 0;
  (void)mstWaitLock(&mStreamMgmt.runtimeLock, true);
  (void)mstWaitLock(&mStreamMgmt.actionQLock, true);
  state.normal = atomic_load_8(&mStreamMgmt.active) && mStreamMgmt.state == MND_STM_STATE_NORMAL;
  if (state.normal) {
    SStmStatus *live = taosHashGet(mStreamMgmt.streamMap, &id, sizeof(id));
    state.building = mStreamMgmt.deployingStreamId == id;
    state.deployed = live != NULL;
    if (live) {
      state.error = live->fatalError;
      if (live->triggerTask) state.assignedTrigger = live->triggerTask->id;
      if (runningName && live->streamName && !atomic_load_8(&live->stopped))
        tstrncpy(runningName, live->streamName, TSDB_STREAM_FNAME_LEN);
      if (!atomic_load_8(&live->stopped) && live->triggerTask && live->triggerTask->status == STREAM_STATUS_RUNNING)
        state.trigger = live->triggerTask->id;
    }
  }
  taosRUnLockLatch(&mStreamMgmt.actionQLock);
  taosRUnLockLatch(&mStreamMgmt.runtimeLock);
  return state;
}

// The stage, action position and byte-for-byte action payload are verified against the replicated transaction.
static int32_t appendHandoffAction(SMnode *mnode, STrans *trans, int32_t phase, int32_t node,
                                   const SStreamReloadProbe *probe) {
  int32_t header[3] = {htonl(trans->id), htonl(phase), htonl(node)};
  int32_t size = tSerializeStreamReloadProbe(NULL, 0, probe);
  if (size <= 0) return size ? size : TSDB_CODE_INVALID_MSG;
  STransAction action = {
      .msgType = TDMT_MND_STREAM_HANDOFF, .retryCode = TSDB_CODE_MND_TRANS_CONFLICT, .contLen = sizeof(header) + size};
  if (isUndoHandoffPhase(phase)) action.msgType = TDMT_MND_STREAM_HANDOFF_UNDO;
  if (phase == HANDOFF_UNDO_CHECK || phase == HANDOFF_UNDO_CHECK_STAGED) action.acceptableCode = TSDB_CODE_NOT_FOUND;
  mndGetMnodeEpSet(mnode, &action.epSet);
  action.pCont = taosMemoryMalloc(action.contLen);
  if (!action.pCont) return terrno;
  memcpy(action.pCont, header, sizeof(header));
  int32_t code = tSerializeStreamReloadProbe((char *)action.pCont + sizeof(header), size, probe);
  if (code == size)
    code = isUndoHandoffPhase(phase) ? mndTransAppendUndoAction(trans, &action)
                                       : mndTransAppendRedoAction(trans, &action);
  else if (code >= 0)
    code = TSDB_CODE_INVALID_MSG;
  if (code) taosMemoryFree(action.pCont);
  return code;
}

typedef struct {
  SStreamReloadProbe probe;
  int32_t            node;
} SReloadReservation;

static int32_t buildOnlineReload(SMnode *mnode, SStreamObj *stream, SCMCreateStreamReq *plan, STrans *trans,
                                 int64_t operation, char *detail, size_t cap, SReloadReservation *reservation) {
  int64_t        id = stream->pCreate->streamId;
  SReloadRuntime runtime = getReloadRuntime(id, NULL);
  if (!runtime.trigger.taskId) {
    snprintf(detail, cap, "old trigger is not running");
    return TSDB_CODE_MND_STREAM_NOT_AVAILABLE;
  }
  uint64_t rev = stream->planRevision;
  if (rev >= UINT64_MAX - 2) return TSDB_CODE_OUT_OF_RANGE;
  SStreamReloadProbe p = {.mode = STREAM_RELOAD_OBSERVE,
                          .streamId = id,
                          .taskId = runtime.trigger.taskId,
                          .seriousId = runtime.trigger.seriousId,
                          .operation = operation,
                          .transaction = trans->id};
  if (!p.operation) {
    uint64_t nonce;
    TAOS_CHECK_RETURN(taosGetSystemUUIDU64(&nonce));
    p.operation = (int64_t)nonce;
  }
  int32_t node = runtime.trigger.nodeId;
  int32_t mainId = 0, replicaId = 0;
  TAOS_CHECK_RETURN(getReloadPairNodes(mnode, stream, &mainId, &replicaId));
  int32_t current = 0;
  reservation->probe = p;
  reservation->node = node;
  TAOS_CHECK_RETURN(probeReloadNode(mnode, node, &p, &current));
  if (current < 0 || current == INT32_MAX) return TSDB_CODE_OUT_OF_RANGE;
  int32_t oldFloor = atomic_load_32(&stream->reloadCheckpointVersion);
  if (current < oldFloor) return TSDB_CODE_MND_STREAM_NOT_AVAILABLE;
  p.version = current + 1;
  trans->policy = TRN_POLICY_ROLLBACK;
  mndTransSetSerial(trans);
  mndTransSetBeKilled(trans, false);
  int64_t oldOp = stream->lastReloadOperation;
  bool stagePeers = node != mainId && node != replicaId;
  TAOS_CHECK_RETURN(appendHandoffAction(mnode, trans, stagePeers ? HANDOFF_ARM_STAGED : HANDOFF_ARM, node, &p));
  TAOS_CHECK_RETURN(mndAppendStreamHandoffRow(stream, NULL, rev, oldOp, p.version, true,
                                              MND_STREAM_RAW_HANDOFF_LIFECYCLE, TRN_STAGE_REDO_ACTION, trans));
  TAOS_CHECK_RETURN(appendHandoffAction(mnode, trans, stagePeers ? HANDOFF_STOP_STAGED : HANDOFF_STOP, node, &p));
  TAOS_CHECK_RETURN(mndAppendStreamHandoffRow(stream, plan, rev + 1, oldOp, p.version, true, MND_STREAM_RAW_UPDATE_PLAN,
                                              TRN_STAGE_REDO_ACTION, trans));
  TAOS_CHECK_RETURN(mndAppendStreamHandoffRow(stream, NULL, rev + 1, oldOp, p.version, false,
                                              MND_STREAM_RAW_HANDOFF_LIFECYCLE, TRN_STAGE_REDO_ACTION, trans));
  TAOS_CHECK_RETURN(appendHandoffAction(mnode, trans, HANDOFF_START, node, &p));
  TAOS_CHECK_RETURN(mndAppendStreamHandoffRow(stream, plan, rev + 2, operation ? operation : oldOp, p.version, false,
                                              MND_STREAM_RAW_UPDATE_PLAN, TRN_STAGE_COMMIT_ACTION, trans));

  // The probe and the following guarded STOP form a pair. A negative receipt skips just that row.
  // This also records the final recovery floor if ARM succeeded but its acknowledgement was lost.
  int32_t checkPhase = stagePeers ? HANDOFF_UNDO_CHECK_STAGED : HANDOFF_UNDO_CHECK;
  TAOS_CHECK_RETURN(appendHandoffAction(mnode, trans, checkPhase, node, &p));
  TAOS_CHECK_RETURN(mndAppendStreamHandoffRow(stream, NULL, rev, oldOp, p.version, true,
                                              MND_STREAM_RAW_HANDOFF_LIFECYCLE, TRN_STAGE_UNDO_ACTION, trans));
  // The guarded STOP above runs only if the original deployment must be replaced.
  // Publish its checkpoint before undo can restart that plan on a different node.
  if (stagePeers) TAOS_CHECK_RETURN(appendHandoffAction(mnode, trans, HANDOFF_UNDO_PUBLISH, node, &p));
  // Only stop a candidate that actually replaced the original revision.
  TAOS_CHECK_RETURN(appendHandoffAction(mnode, trans, HANDOFF_UNDO_DRAIN, node, &p));
  TAOS_CHECK_RETURN(mndAppendStreamHandoffRow(stream, NULL, rev + 1, oldOp, oldFloor, true,
                                              MND_STREAM_RAW_HANDOFF_LIFECYCLE, TRN_STAGE_UNDO_ACTION, trans));
  TAOS_CHECK_RETURN(appendHandoffAction(mnode, trans, HANDOFF_UNDO_STOP, node, &p));
  TAOS_CHECK_RETURN(mndAppendStreamHandoffRow(stream, NULL, rev + 2, oldOp, p.version, true,
                                              MND_STREAM_RAW_HANDOFF_ROLLBACK, TRN_STAGE_UNDO_ACTION, trans));
  TAOS_CHECK_RETURN(mndAppendStreamHandoffRow(stream, NULL, UINT64_MAX, oldOp, oldFloor, false,
                                              MND_STREAM_RAW_HANDOFF_LIFECYCLE, TRN_STAGE_UNDO_ACTION, trans));
  return appendHandoffAction(mnode, trans, HANDOFF_UNDO_START, node, &p);
}

// Staged files are private to this handoff until the replicated STOP (redo or undo).
static int32_t sendHandoffCheckpoint(SMnode *mnode, int32_t node, const SStreamReloadProbe *p, int32_t command,
                                     const void *checkpoint, int32_t size) {
  const int32_t prefix = sizeof(SMsgHead) + STREAM_RELOAD_CHECKPOINT_HEADER_SIZE;
  if (size < 0 || size > INT32_MAX - prefix) return TSDB_CODE_OUT_OF_RANGE;
  SEpSet eps = mndGetDnodeEpsetById(mnode, node);
  if (!eps.numOfEps) return TSDB_CODE_SNODE_NO_AVAILABLE_NODE;
  SRpcMsg req = {.msgType = TDMT_STREAM_RELOAD_CHECKPOINT, .contLen = prefix + size}, rsp = {0};
  SMsgHead *head = rpcMallocCont(req.contLen);
  if (!head) return terrno;
  req.pCont = head;
  head->vgId = htonl(SNODE_HANDLE);
  head->contLen = htonl(req.contLen);
  char *body = (char *)(head + 1);
  int32_t header[2] = {0, command};
  memcpy(body, header, sizeof(header));
  memcpy(body + sizeof(header), &p->streamId, LONG_BYTES);
  memcpy(body + sizeof(header) + LONG_BYTES, &p->operation, LONG_BYTES);
  memcpy(body + sizeof(header) + 2 * LONG_BYTES, &p->version, INT_BYTES);
  if (size) memcpy(body + STREAM_RELOAD_CHECKPOINT_HEADER_SIZE, checkpoint, size);
  int32_t code = rpcSendRecvWithTimeout(mnode->msgCb.clientRpc, &eps, &req, &rsp, NULL, tsStatusSRTimeoutMs);
  // A local wait timeout leaves the peer unconfirmed. A timeout returned by the peer can be a storage error.
  if (code == TSDB_CODE_TIMEOUT_ERROR) {
    code = TSDB_CODE_RPC_TIMEOUT;
  } else if (!code) {
    code = rsp.code;
  }
  rpcFreeCont(rsp.pCont);
  return code;
}

static int32_t publishHandoffCheckpoint(SMnode *mnode, SStreamObj *stream, int32_t oldNode,
                                        const SStreamReloadProbe *p, bool rollback) {
  int32_t mainId = 0, replicaId = 0;
  TAOS_CHECK_RETURN(getReloadPairNodes(mnode, stream, &mainId, &replicaId));
  int32_t peers[] = {mainId, replicaId};
  int32_t source = oldNode;
  int32_t copyCommand[2] = {0, 0};
  bool    published = false;
  int32_t unavailable = 0;
  for (int32_t i = 0; i < 2; ++i) {
    if (peers[i] <= 0 || peers[i] == oldNode || (i == 1 && peers[i] == mainId)) continue;
    int32_t code = sendHandoffCheckpoint(mnode, peers[i], p, STREAM_RELOAD_PROMOTE_CHECKPOINT, NULL, 0);
    if (code == TSDB_CODE_NOT_FOUND || code == TSDB_CODE_FILE_CORRUPTED) {
      copyCommand[i] = code == TSDB_CODE_NOT_FOUND ? STREAM_RELOAD_STAGE_CHECKPOINT : STREAM_RELOAD_REPAIR_CHECKPOINT;
    } else if (rollback && streamCheckpointPeerUnavailable(code)) {
      unavailable = code;
    } else if (code) {
      return code;
    } else {
      published = true;
      source = peers[i];
    }
  }
  if (copyCommand[0] || copyCommand[1]) {
    // A replacement peer may have joined after ARM. Copy from an acknowledged
    // member, or the stopped original, and verify the reserved version again.
    SRpcMsg bytes = {0};
    int32_t version = 0;
    bool    behind = false;
    TAOS_CHECK_RETURN(readReloadCheckpointOnNode(mnode, stream, source, &version, &behind, &bytes));
    int32_t code = version == p->version ? 0 : TSDB_CODE_MND_STREAM_NOT_AVAILABLE;
    for (int32_t i = 0; !code && i < 2; ++i) {
      if (!copyCommand[i]) continue;
      code = sendHandoffCheckpoint(mnode, peers[i], p, copyCommand[i], bytes.pCont, bytes.contLen);
      if (!code) code = sendHandoffCheckpoint(mnode, peers[i], p, STREAM_RELOAD_PROMOTE_CHECKPOINT, NULL, 0);
      if (!code) {
        published = true;
      } else if (rollback && streamCheckpointPeerUnavailable(code)) {
        unavailable = code;
        code = 0;
      }
    }
    rpcFreeCont(bytes.pCont);
    if (code) return code;
  }
  if (unavailable && !published) {
    // Undo can restart on one reachable member with the confirmed floor. If
    // the original has become that member, verify its local copy explicitly.
    if (oldNode != mainId && oldNode != replicaId) return unavailable;
    int32_t version = 0;
    bool    behind = false;
    TAOS_CHECK_RETURN(checkReloadCheckpointOnNode(mnode, stream, oldNode, &version, &behind));
    if (version != p->version) return TSDB_CODE_MND_STREAM_NOT_AVAILABLE;
  }
  int32_t currentMain = 0, currentReplica = 0;
  TAOS_CHECK_RETURN(getReloadPairNodes(mnode, stream, &currentMain, &currentReplica));
  return mainId == currentMain && replicaId == currentReplica ? 0 : TSDB_CODE_MND_TRANS_CONFLICT;
}

static int32_t advanceHandoff(SMnode *mnode, SStreamObj *stream, int32_t phase, int32_t node, SStreamReloadProbe p,
                              bool *waitingForSource) {
  SReloadRuntime runtime = getReloadRuntime(p.streamId, NULL);
  if (!runtime.normal) return TSDB_CODE_MND_TRANS_CONFLICT;
  if (phase == HANDOFF_ARM || phase == HANDOFF_ARM_STAGED) {
    if (runtime.trigger.taskId != p.taskId || runtime.trigger.seriousId != p.seriousId ||
        runtime.trigger.nodeId != node)
      return TSDB_CODE_MND_STREAM_NOT_AVAILABLE;
    p.mode = STREAM_RELOAD_ARM;
    int32_t mainId = 0, replicaId = 0;
    TAOS_CHECK_RETURN(getReloadPairNodes(mnode, stream, &mainId, &replicaId));
    if (phase == HANDOFF_ARM && node != mainId && node != replicaId) return TSDB_CODE_MND_STREAM_NOT_AVAILABLE;
    int32_t timeout = streamReloadWaitMs(tsStatusSRTimeoutMs, STREAM_RELOAD_ARM_INTERVALS);
    return probeReloadNodeWithTimeout(mnode, node, &p, NULL, timeout);
  }
  if (phase == HANDOFF_UNDO_CHECK || phase == HANDOFF_UNDO_CHECK_STAGED) {
    if (atomic_load_8(&stream->userStopped) || atomic_load_32(&stream->reloadCheckpointVersion) == p.version) return 0;
    p.mode = STREAM_RELOAD_CLOSED;
    int32_t code = probeReloadNode(mnode, node, &p, NULL);
    // An ordinary checkpoint of the reserved version can precede a failed freeze, or belong to a different
    // deployment. Only the original Trigger's decision or a replicated STOP justifies replacing the old plan.
    if (code != TSDB_CODE_NOT_FOUND) {
      *waitingForSource = streamCheckpointPeerUnavailable(code) || code == TSDB_CODE_TIMEOUT_ERROR;
      return code;
    }
    if (phase == HANDOFF_UNDO_CHECK_STAGED) {
      int32_t mainId = 0, replicaId = 0;
      TAOS_CHECK_RETURN(getReloadPairNodes(mnode, stream, &mainId, &replicaId));
      int32_t peers[] = {mainId, replicaId};
      int32_t cancelCode = 0;
      for (int32_t i = 0; i < 2; ++i) {
        if (peers[i] <= 0 || peers[i] == node || (i && peers[i] == mainId)) continue;
        int32_t ret = sendHandoffCheckpoint(mnode, peers[i], &p, STREAM_RELOAD_CANCEL_CHECKPOINT, NULL, 0);
        if (ret && !cancelCode) cancelCode = ret;
      }
      if (cancelCode) return cancelCode;
    }
    return TSDB_CODE_NOT_FOUND;
  }
  if (phase == HANDOFF_UNDO_DRAIN) {
    if (atomic_load_8(&stream->userStopped) || atomic_load_32(&stream->reloadCheckpointVersion) != p.version) return 0;
    if (!runtime.assignedTrigger.taskId) return runtime.building ? TSDB_CODE_MND_TRANS_CONFLICT : 0;
    p.mode = STREAM_RELOAD_DRAIN_CANDIDATE;
    p.taskId = runtime.assignedTrigger.taskId;
    p.seriousId = runtime.assignedTrigger.seriousId;
    int32_t timeout = streamReloadWaitMs(tsStatusSRTimeoutMs, STREAM_RELOAD_ARM_INTERVALS);
    int32_t code = probeReloadNodeWithTimeout(mnode, runtime.assignedTrigger.nodeId, &p, NULL, timeout);
    return code == TSDB_CODE_STREAM_TASK_NOT_EXIST ? 0 : code;
  }
  if (phase == HANDOFF_STOP || phase == HANDOFF_STOP_STAGED || phase == HANDOFF_UNDO_STOP ||
      phase == HANDOFF_UNDO_PUBLISH) {
    if (!atomic_load_8(&stream->userStopped))
      return isUndoHandoffPhase(phase) ? 0 : TSDB_CODE_INVALID_MSG;
    if (runtime.deployed || runtime.building) {
      msmUndeployStream(mnode, p.streamId, stream->name);
      return TSDB_CODE_MND_TRANS_CONFLICT;
    }
    if (phase == HANDOFF_UNDO_STOP) return 0;
    if (phase == HANDOFF_STOP_STAGED || phase == HANDOFF_UNDO_PUBLISH)
      return publishHandoffCheckpoint(mnode, stream, node, &p, phase == HANDOFF_UNDO_PUBLISH);
    p.mode = STREAM_RELOAD_CLOSED;
    int32_t code = probeReloadNode(mnode, node, &p, NULL);
    if (code) return code == TSDB_CODE_MND_STREAM_NOT_AVAILABLE ? TSDB_CODE_MND_TRANS_CONFLICT : code;
    bool    tryReplica = false;
    int32_t version = 0;
    TAOS_CHECK_RETURN(checkReloadCheckpointOnNode(mnode, stream, node, &version, &tryReplica));
    return version == p.version ? 0 : TSDB_CODE_MND_STREAM_NOT_AVAILABLE;
  }
  if (phase != HANDOFF_START && phase != HANDOFF_UNDO_START) return TSDB_CODE_INVALID_MSG;
  if (atomic_load_8(&stream->userStopped)) return TSDB_CODE_MND_TRANS_CONFLICT;
  if (runtime.error && phase == HANDOFF_START) return runtime.error;
  if (!runtime.trigger.taskId) {
    if (!runtime.deployed && !runtime.building) {
      int32_t code = mstPostStreamCreate(p.streamId, stream->name);
      if (code) return code;
    }
    return TSDB_CODE_MND_TRANS_CONFLICT;
  }
  p.taskId = runtime.trigger.taskId;
  p.seriousId = runtime.trigger.seriousId;
  if (phase == HANDOFF_UNDO_START) p.version = atomic_load_32(&stream->reloadCheckpointVersion);
  p.mode = p.version > 0 ? STREAM_RELOAD_RESTORED : STREAM_RELOAD_OBSERVE;
  if (phase == HANDOFF_UNDO_START && p.version == 0) p.version = -1;  // release only this operation's reservation
  int32_t code = probeReloadNode(mnode, runtime.trigger.nodeId, &p, NULL);
  return code == TSDB_CODE_MND_STREAM_NOT_AVAILABLE || code == TSDB_CODE_STREAM_TASK_NOT_EXIST
             ? TSDB_CODE_MND_TRANS_CONFLICT
             : code;
}

static int32_t relayReloadCheckpointToNode(SMnode *mnode, int32_t node, int64_t streamId, const void *checkpoint,
                                           int32_t size) {
  if (size <= 0 || size > INT32_MAX - (int32_t)sizeof(SMsgHead)) return TSDB_CODE_OUT_OF_RANGE;
  SEpSet eps = mndGetDnodeEpsetById(mnode, node);
  if (!eps.numOfEps) return TSDB_CODE_SNODE_NO_AVAILABLE_NODE;
  SRpcMsg write = {.msgType = TDMT_STREAM_SYNC_CHECKPOINT, .contLen = (int32_t)sizeof(SMsgHead) + size};
  write.pCont = rpcMallocCont(write.contLen);
  if (!write.pCont) return terrno;
  SMsgHead *head = write.pCont;
  head->vgId = htonl(SNODE_HANDLE);
  head->contLen = htonl(write.contLen);
  memcpy(head + 1, checkpoint, size);
  SRpcMsg rsp = {0};
  int32_t code = rpcSendRecvWithTimeout(mnode->msgCb.clientRpc, &eps, &write, &rsp, NULL, tsStatusSRTimeoutMs);
  if (!code) code = rsp.code;
  rpcFreeCont(rsp.pCont);
  if (code) return code;

  // The peer acknowledges a write even when it already holds this version. Read back
  // the exact bytes so a stale or divergent checkpoint cannot satisfy the handoff.
  SRpcMsg query = {.msgType = TDMT_STREAM_SYNC_CHECKPOINT,
                   .contLen = (int32_t)sizeof(SMsgHead) + 2 * INT_BYTES + LONG_BYTES};
  query.pCont = rpcMallocCont(query.contLen);
  if (!query.pCont) return terrno;
  head = query.pCont;
  head->vgId = htonl(SNODE_HANDLE);
  head->contLen = htonl(query.contLen);
  int32_t header[] = {0, -1};
  memcpy(head + 1, header, sizeof(header));
  memcpy((char *)(head + 1) + sizeof(header), &streamId, sizeof(streamId));
  rsp = (SRpcMsg){0};
  code = rpcSendRecvWithTimeout(mnode->msgCb.clientRpc, &eps, &query, &rsp, NULL, tsStatusSRTimeoutMs);
  if (!code) code = rsp.code;
  if (!code && (rsp.contLen != size || !rsp.pCont || memcmp(rsp.pCont, checkpoint, size))) {
    code = TSDB_CODE_MND_STREAM_NOT_AVAILABLE;
  }
  rpcFreeCont(rsp.pCont);
  return code;
}

static bool findUndoingReload(SMnode *mnode, void *obj, void *name, void *blocked, void *unused) {
  const STrans *tx = obj;
  if (!tx->appliedReloadStartBlocked || strcmp(tx->stbname, name)) return true;
  *(bool *)blocked = true;
  return false;
}

static int32_t verifyReloadStart(SMnode *mnode, const SStreamReloadProbe *p) {
  char name[TSDB_STREAM_FNAME_LEN] = {0};
  SReloadRuntime runtime = getReloadRuntime(p->streamId, name);
  if (!name[0] || runtime.assignedTrigger.taskId != p->taskId || runtime.assignedTrigger.seriousId != p->seriousId)
    return TSDB_CODE_MND_TRANS_CONFLICT;

  SStreamObj *row = NULL;
  TAOS_CHECK_RETURN(mndAcquireStream(mnode, name, &row));
  if (!row) return TSDB_CODE_MND_STREAM_NOT_EXIST;
  bool runnable = row->pCreate->streamId == p->streamId && !atomic_load_8(&row->userStopped) &&
                  !atomic_load_8(&row->userDropped) && atomic_load_32(&row->reloadCheckpointVersion) == p->version;
  mndReleaseStream(mnode, row);
  if (!runnable) return TSDB_CODE_MND_STREAM_NOT_AVAILABLE;

  // Read the applied fence under SDB_TRANS's read latch. Do not hold a runtime latch or transaction mutex here.
  bool blocked = false;
  sdbTraverse(mnode->pSdb, SDB_TRANS, findUndoingReload, name, &blocked, NULL);
  if (blocked) return TSDB_CODE_MND_TRANS_CONFLICT;
  runtime = getReloadRuntime(p->streamId, name);
  return name[0] && runtime.assignedTrigger.taskId == p->taskId && runtime.assignedTrigger.seriousId == p->seriousId
             ? 0 : TSDB_CODE_MND_TRANS_CONFLICT;
}

int32_t mndVerifyReloadProbe(SRpcMsg *rpc) {
  // Only the current transaction action may freeze its original or candidate deployment.
  SStreamReloadProbe p = {0};
  TAOS_CHECK_RETURN(tDeserializeStreamReloadProbe(rpc->pCont, rpc->contLen, &p));
  if (p.mode == STREAM_RELOAD_VERIFY_START) {
    if (p.version <= 0 || p.transaction || p.operation || rpc->contLen != tSerializeStreamReloadProbe(NULL, 0, &p))
      return TSDB_CODE_INVALID_MSG;
    return verifyReloadStart(rpc->info.node, &p);
  }
  bool drain = p.mode == STREAM_RELOAD_DRAIN_CANDIDATE;
  if (!drain && p.mode != STREAM_RELOAD_ARM) return TSDB_CODE_INVALID_MSG;
  SMnode *mnode = rpc->info.node;
  STrans *tx = mndAcquireTrans(mnode, p.transaction);
  if (!tx) return TSDB_CODE_MND_NO_RIGHTS;
  int32_t code = TSDB_CODE_MND_NO_RIGHTS;
  int32_t oldNode = 0;
  bool    staged = false;
  char    name[TSDB_STREAM_FNAME_LEN] = {0};
  (void)taosThreadMutexLock(&tx->mutex);
  if (tx->stage == (drain ? TRN_STAGE_UNDO_ACTION : TRN_STAGE_REDO_ACTION)) {
    STransAction *a = taosArrayGet(drain ? tx->undoActions : tx->redoActions, tx->actionPos);
    int32_t       header[3];
    if (a && a->msgType == (drain ? TDMT_MND_STREAM_HANDOFF_UNDO : TDMT_MND_STREAM_HANDOFF) &&
        a->pCont && a->contLen > sizeof(header)) {
      memcpy(header, a->pCont, sizeof(header));
      SStreamReloadProbe saved = {0};
      staged = ntohl(header[1]) == HANDOFF_ARM_STAGED;
      if ((drain ? ntohl(header[1]) == HANDOFF_UNDO_DRAIN : (ntohl(header[1]) == HANDOFF_ARM || staged)) &&
          !tDeserializeStreamReloadProbe((const char *)a->pCont + sizeof(header), a->contLen - sizeof(header),
                                         &saved) &&
          p.streamId == saved.streamId && (drain || (p.taskId == saved.taskId && p.seriousId == saved.seriousId)) &&
          p.operation == saved.operation && p.version == saved.version && saved.transaction == tx->id) {
        tstrncpy(name, tx->stbname, sizeof(name));
        oldNode = ntohl(header[2]);
        code = 0;
      }
    }
  }
  (void)taosThreadMutexUnlock(&tx->mutex);
  mndReleaseTrans(mnode, tx);
  if (code) return code;
  if (drain) {
    SReloadRuntime runtime = getReloadRuntime(p.streamId, NULL);
    if (!runtime.normal || runtime.assignedTrigger.taskId != p.taskId ||
        runtime.assignedTrigger.seriousId != p.seriousId) return TSDB_CODE_MND_TRANS_CONFLICT;
    oldNode = runtime.assignedTrigger.nodeId;
  }
  int32_t headerSize = tSerializeStreamReloadProbe(NULL, 0, &p);
  if (headerSize <= 0 || rpc->contLen < headerSize) return TSDB_CODE_INVALID_MSG;
  if (rpc->contLen == headerSize) return 0;
  SStreamObj *row = NULL;
  TAOS_CHECK_RETURN(mndAcquireStream(mnode, name, &row));
  if (!row) return TSDB_CODE_MND_STREAM_NOT_EXIST;
  int32_t  size = rpc->contLen - headerSize;
  SDecoder decoder = {0};
  tDecoderInit(&decoder, (uint8_t *)rpc->pCont + headerSize, size);
  int32_t version = 0;
  bool    behind = false;
  code = checkProgress(&decoder, row, size, &version, &behind);
  tDecoderClear(&decoder);
  if (!code && (drain ? version > p.version : version == p.version)) {
    int32_t mainId = 0, replicaId = 0;
    code = getReloadPairNodes(mnode, row, &mainId, &replicaId);
    if (!code) {
      const void *checkpoint = (uint8_t *)rpc->pCont + headerSize;
      // An unstaged operation is safe only while the running Trigger is in the pair.
      if (!staged && oldNode != mainId && oldNode != replicaId) code = TSDB_CODE_MND_STREAM_NOT_AVAILABLE;
      int32_t peers[] = {mainId, replicaId};
      for (int32_t i = 0; !code && i < 2; ++i) {
        int32_t peer = peers[i];
        if (peer <= 0 || peer == oldNode || (i == 1 && peer == mainId)) continue;
        code = staged ? sendHandoffCheckpoint(mnode, peer, &p, STREAM_RELOAD_STAGE_CHECKPOINT, checkpoint, size)
                      : relayReloadCheckpointToNode(mnode, peer, p.streamId, checkpoint, size);
      }
      if (!code) {
        int32_t currentMain = 0, currentReplica = 0;
        code = getReloadPairNodes(mnode, row, &currentMain, &currentReplica);
        if (!code && (currentMain != mainId || currentReplica != replicaId))
          code = TSDB_CODE_MND_STREAM_NOT_AVAILABLE;
      }
    }
  }
  mndReleaseStream(mnode, row);
  return !code && (drain ? version <= p.version : version != p.version) ? TSDB_CODE_MND_STREAM_NOT_AVAILABLE : code;
}

static int32_t processHandoff(SRpcMsg *rpc) {
  int32_t header[3];
  if (!rpc->pCont || rpc->contLen <= sizeof(header)) return TSDB_CODE_INVALID_MSG;
  memcpy(header, rpc->pCont, sizeof(header));
  SMnode *mnode = rpc->info.node;
  int32_t phase = ntohl(header[1]);
  STrans *tx = mndAcquireTrans(mnode, ntohl(header[0]));
  if (!tx) return terrno;
  bool    undo = isUndoHandoffPhase(phase);
  int32_t code = TSDB_CODE_INVALID_MSG;
  int64_t created = 0;
  char    name[TSDB_STREAM_FNAME_LEN] = {0};
  (void)taosThreadMutexLock(&tx->mutex);
  if (tx->stage == (undo ? TRN_STAGE_UNDO_ACTION : TRN_STAGE_REDO_ACTION)) {
    STransAction *a = taosArrayGet(undo ? tx->undoActions : tx->redoActions, tx->actionPos);
    if (a && a->msgType == rpc->msgType && a->pCont && a->contLen == rpc->contLen &&
        memcmp(a->pCont, rpc->pCont, a->contLen) == 0) {
      created = tx->createdTime;
      tstrncpy(name, tx->stbname, sizeof(name));
      code = 0;
    }
  }
  (void)taosThreadMutexUnlock(&tx->mutex);
  SStreamReloadProbe p = {0};
  SStreamObj *stream = NULL;
  if (!code)
    code = tDeserializeStreamReloadProbe((char *)rpc->pCont + sizeof(header), rpc->contLen - sizeof(header), &p);
  if (!code) code = mndAcquireStream(mnode, name, &stream);
  if (code || !stream) {
    mndReleaseTrans(mnode, tx);
    return code ? code : TSDB_CODE_MND_STREAM_NOT_EXIST;
  }

  bool waitingForSource = false;
  code = stream->pCreate->streamId == p.streamId
             ? advanceHandoff(mnode, stream, phase, ntohl(header[2]), p, &waitingForSource)
             : TSDB_CODE_MND_STREAM_NOT_EXIST;
  // The rollback decision has already been replicated. Release the batch from this failed step
  // while this child still owns the recovery and conflicts for the stream.
  if (waitingForSource && tx->originRpcType == TDMT_MND_RELOAD_STREAM_STEP)
    atomic_store_32(&tx->reloadUndoSourceError, code);
  mndReleaseTrans(mnode, tx);
  // An offline or stalled candidate must roll back. Undo keeps retrying until the old deployment can run.
  if (!undo && code == TSDB_CODE_MND_TRANS_CONFLICT && taosGetTimestampMs() - created > 120000)
    code = TSDB_CODE_TIMEOUT_ERROR;
  if (phase == HANDOFF_UNDO_START && !code) setReloadMessage(stream, "last reload failed: old plan running", NULL);
  mndReleaseStream(mnode, stream);
  return code;
}

static int32_t reloadOne(SRpcMsg *rpc, SUserObj *user, char *name, const SReloadStep *step, char *detail,
                         size_t capacity, bool *syncStarted) {
  *syncStarted = false;
  SMnode     *mnode = rpc->info.node;
  SStreamObj *stream = NULL;
  TAOS_CHECK_RETURN(mndAcquireStream(mnode, name, &stream));
  if (!stream) return terrno ? terrno : TSDB_CODE_MND_STREAM_NOT_EXIST;
  int32_t            code = 0;
  STrans            *trans = NULL;
  SCMCreateStreamReq plan = {0};
  SReloadReservation reservation = {0};
  if (step && stream->pCreate->streamId != step->target.streamId) {
    code = TSDB_CODE_MND_STREAM_NOT_EXIST;
    goto end;
  }
  if (step && stream->lastReloadOperation == step->operation) goto end;
  code = checkReloadTxnState(stream);
  if (code) goto end;
  if (atomic_load_8(&stream->userDropped) || mndTxnCheckStreamConflict(mnode, name, 0)) {
    code = TSDB_CODE_TXN_RESOURCE_BUSY;
    goto end;
  }
  code = mndStreamCreateTrans(mnode, stream, rpc, TRN_CONFLICT_DB_INSIDE, "reload-stream-plan", &trans);
  if (code) goto end;
  bool    online = !atomic_load_8(&stream->userStopped);
  int64_t id = stream->pCreate->streamId;
  (void)mstWaitLock(&mStreamMgmt.runtimeLock, true);
  (void)mstWaitLock(&mStreamMgmt.actionQLock, true);
  bool stopped = atomic_load_8(&mStreamMgmt.active) && mStreamMgmt.state == MND_STM_STATE_NORMAL &&
                 mStreamMgmt.deployingStreamId != id && !taosHashGet(mStreamMgmt.streamMap, &id, sizeof(id));
  taosRUnLockLatch(&mStreamMgmt.actionQLock);
  taosRUnLockLatch(&mStreamMgmt.runtimeLock);
  if (!online && !stopped) {
    snprintf(detail, capacity, "waiting for the previous stream deployment to stop");
    code = TSDB_CODE_MND_STREAM_NOT_AVAILABLE;
    goto end;
  }
  if (stream->pCreate->triggerType == WINDOW_TYPE_PERIOD) {
    snprintf(detail, capacity, "PERIOD triggers do not restore checkpoint progress");
    code = TSDB_CODE_MND_STREAM_NOT_AVAILABLE;
    goto end;
  }
  if (stream->pCreate->notifyPersist) {
    snprintf(detail, capacity, "NOTIFY_PERSIST streams cannot be reloaded");
    code = TSDB_CODE_MND_STREAM_NOT_AVAILABLE;
    goto end;
  }
  setReloadMessage(stream, "reload: compiling plan", step);
  code = compileReloadPlan(mnode, user, stream->pCreate, &plan, detail, capacity);
  if (!code) code = mndStreamValidateDefinition(mnode, rpc, &plan);
  if (code) goto end;
  int32_t version = 0;
  if (online) {
    setReloadMessage(stream, "reload: preparing online handoff", step);
    code = buildOnlineReload(mnode, stream, &plan, trans, step ? step->operation : 0, detail, capacity, &reservation);
    goto prepare;
  }
  setReloadMessage(stream, "reload: validating checkpoint", step);
  code = mndStreamCheckReloadCheckpoint(mnode, stream, &version);
  if (code) {
    snprintf(detail, capacity, "checkpoint missing, unreadable or insufficient for recovery: %s", tstrerror(code));
    goto end;
  }
  setReloadMessage(stream, "reload: saving new plan", step);
  code = mndStreamTransAppendPlan(stream, &plan, step ? step->operation : 0, version, trans);
prepare:
  if (!code && step) {
    int64_t *operation = taosMemoryMalloc(sizeof(*operation));
    if (!operation) {
      code = terrno;
      goto end;
    }
    *operation = step->operation;
    mndTransSetUserData(trans, operation, sizeof(*operation));
  }
  if (!code) code = mndTransPrepareWithSyncStatus(mnode, trans, syncStarted);
  if (!code) code = TSDB_CODE_ACTION_IN_PROGRESS;
end:
  if (reservation.probe.streamId && code != TSDB_CODE_ACTION_IN_PROGRESS && !*syncStarted) {
    // A transaction that never reached replication has no undo action to release its reservation.
    reservation.probe.version = -1;
    (void)probeReloadNode(mnode, reservation.node, &reservation.probe, NULL);
  }
  if (code && code != TSDB_CODE_ACTION_IN_PROGRESS && *syncStarted) {
    snprintf(detail, capacity, "reload transaction outcome unconfirmed: %s", tstrerror(code));
    setReloadMessage(stream, detail, step);
  } else if (code && code != TSDB_CODE_ACTION_IN_PROGRESS && trans) {
    char message[TSDB_RESERVE_VALUE_LEN];
    snprintf(message, sizeof(message), "last reload failed: %.*s, old plan retained",
             (int)(sizeof(message) - sizeof("last reload failed: , old plan retained")),
             detail[0] ? detail : tstrerror(code));
    setReloadMessage(stream, message, NULL);
    mError("stream:%s id:%" PRIx64 " failed to reload plan: %s", name, stream->pCreate->streamId, message);
  }
  tFreeSCMCreateStreamReq(&plan);
  mndTransDrop(trans);
  mndReleaseStream(mnode, stream);
  return code;
}

static int32_t appendReloadSteps(SMnode *mnode, STrans *parent, const char *db, const SUserObj *user,
                                 const char *token) {
  SArray *targets = taosArrayInit(8, sizeof(SReloadTarget));
  if (!targets) return terrno;
  int32_t     code = 0;
  SStreamObj *stream = NULL;
  void       *iter = NULL;
  while ((iter = sdbFetch(mnode->pSdb, SDB_STREAM, iter, (void **)&stream))) {
    if (sameName(stream->pCreate->streamDB, db) && checkReloadTxnState(stream) != TSDB_CODE_MND_STREAM_NOT_EXIST) {
      SReloadTarget target = {.streamId = stream->pCreate->streamId};
      tstrncpy(target.name, stream->name, sizeof(target.name));
      if (!taosArrayPush(targets, &target)) code = terrno;
    }
    mndReleaseStream(mnode, stream);
    if (code) {
      sdbCancelFetch(mnode->pSdb, iter);
      break;
    }
  }
  taosArraySort(targets, compareTargets);
  SReloadStep step = {.parent = parent->id, .total = taosArrayGetSize(targets), .userId = user->uid};
  if (!code) code = taosGetSystemUUIDU64(&step.operation);
  tstrncpy(step.user, user->user, sizeof(step.user));
#ifdef TD_ENTERPRISE
  if (token) {
    SCachedTokenInfo info = {0};
    if (!mndGetCachedTokenInfo(token, &info) || strcmp(info.user, user->user)) {
      code = TSDB_CODE_MND_TOKEN_NOT_AVAILABLE;
    } else {
      tstrncpy(step.tokenName, info.name, sizeof(step.tokenName));
      sha256((const uint8_t *)token, TSDB_TOKEN_LEN, step.tokenDigest);
    }
  }
#endif
  SEpSet ep = {0};
  mndGetMnodeEpSet(mnode, &ep);
  for (; !code && step.index < step.total; ++step.index) {
    step.target = *(SReloadTarget *)taosArrayGet(targets, step.index);
    int32_t size = encodeStep(NULL, 0, &step);
    if (size < 0) {
      code = size;
      break;
    }
    STransAction action = {
        .epSet = ep, .msgType = TDMT_MND_RELOAD_STREAM_STEP, .contLen = size + sizeof(SReloadReceipt)};
    action.pCont = taosMemoryCalloc(1, action.contLen);
    if (!action.pCont) {
      code = terrno;
      break;
    }
    code = encodeStep(action.pCont, size, &step);
    if (code >= 0) {
      // Force-skipping a transaction action does not acknowledge the corresponding stream plan.
      SReloadReceipt *receipt = (SReloadReceipt *)((char *)action.pCont + size);
      int32_t unknown = htonl(TSDB_CODE_MND_TRANS_UNKNOW_ERROR);
      memcpy(receipt->code, &unknown, sizeof(unknown));
      tstrncpy(receipt->message, "reload outcome unconfirmed", sizeof(receipt->message));
      code = mndTransAppendRedoAction(parent, &action);
    }
    if (code) taosMemoryFree(action.pCont);
  }
  taosArrayDestroy(targets);
  return code;
}

static SReloadReceipt *actionReceipt(const STransAction *action) {
  if (!action || action->msgType != TDMT_MND_RELOAD_STREAM_STEP || !action->pCont ||
      action->contLen <= (int32_t)sizeof(SReloadReceipt))
    return NULL;
  return (SReloadReceipt *)((char *)action->pCont + action->contLen - sizeof(SReloadReceipt));
}

int32_t mndRecordReloadStepResult(STransAction *action, const SRpcMsg *rsp) {
  SReloadReceipt *dst = actionReceipt(action);
  if (!dst || rsp->msgType != TDMT_MND_RELOAD_STREAM_STEP_RSP) return TSDB_CODE_INVALID_MSG;
  if (!rsp->contLen) {
    memset(dst, 0, sizeof(*dst));  // successful plan transaction
    return 0;
  }
  if (rsp->contLen != sizeof(*dst) || !rsp->pCont) return TSDB_CODE_INVALID_MSG;
  const SReloadReceipt *src = rsp->pCont;
  if (!memchr(src->message, 0, sizeof(src->message))) return TSDB_CODE_INVALID_MSG;
  memcpy(dst, src, sizeof(*dst));
  return 0;
}

void mndCopyReloadStepResult(STransAction *old, const STransAction *next) {
  SReloadReceipt *dst = actionReceipt(old);
  SReloadReceipt *src = actionReceipt(next);
  if (src && dst) memcpy(dst, src, sizeof(*dst));
}

int32_t mndGetReloadStepFailure(STrans *trans, bool *rollbackPending) {
  int32_t error = atomic_load_32(&trans->appliedReloadUndoError);
  *rollbackPending = false;
  if (error) return error;
  error = atomic_load_32(&trans->reloadUndoSourceError);
  *rollbackPending = error != 0;
  return error;
}

int32_t mndBuildReloadStepFailure(int32_t error, bool rollbackPending, SRpcMsg *rsp) {
  SReloadReceipt *receipt = rpcMallocCont(sizeof(*receipt));
  if (!receipt) return terrno;
  memset(receipt, 0, sizeof(*receipt));
  int32_t network = htonl(error);
  memcpy(receipt->code, &network, sizeof(network));
  const char *status = rollbackPending ? "rollback pending, waiting for the old sNode's freeze receipt"
                                       : "old plan running";
  snprintf(receipt->message, sizeof(receipt->message), "online reload failed, %s: %s", status, tstrerror(error));
  rsp->pCont = receipt;
  rsp->contLen = sizeof(*receipt);
  return 0;
}

static int32_t completeStep(SRpcMsg *rpc, int32_t code, const char *message) {
  SReloadReceipt *receipt = rpcMallocCont(sizeof(*receipt));
  if (!receipt) return terrno;
  memset(receipt, 0, sizeof(*receipt));
  int32_t networkCode = htonl(code);
  memcpy(receipt->code, &networkCode, sizeof(networkCode));
  tstrncpy(receipt->message, message[0] ? message : tstrerror(code), sizeof(receipt->message));
  rpc->info.rsp = receipt;
  rpc->info.rspLen = sizeof(*receipt);
  return 0;
}

static bool matchesReloadStep(const STrans *child, const SReloadStep *step) {
  return child->originRpcType == TDMT_MND_RELOAD_STREAM_STEP && !strcmp(child->stbname, step->target.name) &&
         child->userData && child->userDataLen == sizeof(step->operation) &&
         memcmp(child->userData, &step->operation, sizeof(step->operation)) == 0;
}

// A child keeps its replicated rollback error until the parent's cursor is durably past that stream.
static bool findUnacknowledgedStep(SMnode *mnode, void *obj, void *arg, void *result, void *unused) {
  const STrans *parent = obj;
  const STrans *child = arg;
  if (parent->conflict != TRN_CONFLICT_RELOAD_BATCH || strcmp(parent->dbname, child->dbname) ||
      parent->appliedReloadStep >= taosArrayGetSize(parent->redoActions)) return true;
  STransAction *action = taosArrayGet(parent->redoActions, parent->appliedReloadStep);
  SReloadStep step = {0};
  if (actionReceipt(action) && (decodeStep(action->pCont, action->contLen, &step) || matchesReloadStep(child, &step))) {
    *(bool *)result = true;
    return false;
  }
  return true;
}

bool mndReloadStepNeedsReceipt(SMnode *mnode, const STrans *child) {
  bool awaiting = false;
  sdbTraverse(mnode->pSdb, SDB_TRANS, findUnacknowledgedStep, (void *)child, &awaiting, NULL);
  return awaiting;
}

typedef struct {
  bool    found;
  bool    rollbackPending;
  int32_t error;
} SReloadStepReplay;

// sdbTraverse holds the SDB_TRANS read lock while inspecting the replicated child marker.
static bool findPendingReloadChild(SMnode *mnode, void *obj, void *arg, void *result, void *unused) {
  STrans            *child = obj;
  const SReloadStep *step = arg;
  SReloadStepReplay *replay = result;
  if (matchesReloadStep(child, step)) {
    replay->found = true;
    replay->error = mndGetReloadStepFailure(child, &replay->rollbackPending);
    return false;
  }
  return true;
}

static bool resolveReloadReplay(SRpcMsg *rpc, SReloadStep *step, int32_t *code) {
  SMnode *mnode = rpc->info.node;
  SReloadStepReplay replay = {0};
  sdbTraverse(mnode->pSdb, SDB_TRANS, findPendingReloadChild, step, &replay, NULL);
  if (replay.found) {
    if (replay.error) {
      SRpcMsg rsp = {0};
      *code = mndBuildReloadStepFailure(replay.error, replay.rollbackPending, &rsp);
      rpc->info.rsp = rsp.pCont;
      rpc->info.rspLen = rsp.contLen;
    } else {
      *code = TSDB_CODE_MND_TRANS_CONFLICT;
    }
    return true;
  }

  SStreamObj *stream = NULL;
  if (mndAcquireStream(mnode, step->target.name, &stream) || !stream) return false;
  bool committed = stream->pCreate->streamId == step->target.streamId && stream->lastReloadOperation == step->operation;
  mndReleaseStream(mnode, stream);
  if (!committed) return false;
  *code = completeStep(rpc, 0, "");
  return true;
}

static int32_t processReloadStreamStep(SRpcMsg *rpc) {
  SReloadStep step = {0};
  TAOS_CHECK_RETURN(decodeStep(rpc->pCont, rpc->contLen, &step));
  SMnode *mnode = rpc->info.node;
  STrans *parent = mndAcquireTrans(mnode, step.parent);
  if (!parent) return TSDB_CODE_MND_TRANS_NOT_EXIST;
  char db[TSDB_DB_FNAME_LEN];
  tstrncpy(db, parent->dbname, sizeof(db));
  int32_t code = TSDB_CODE_INVALID_MSG;
  // Only perform the authenticated operation already recorded by the batch coordinator.
  (void)taosThreadMutexLock(&parent->mutex);
  if (parent->stage == TRN_STAGE_REDO_ACTION && parent->actionPos == step.index &&
      step.total == taosArrayGetSize(parent->redoActions)) {
    STransAction *action = taosArrayGet(parent->redoActions, step.index);
    if (actionReceipt(action) && action->contLen == rpc->contLen &&
        memcmp(action->pCont, rpc->pCont, action->contLen - sizeof(SReloadReceipt)) == 0)
      code = 0;
  }
  (void)taosThreadMutexUnlock(&parent->mutex);
  mndReleaseTrans(mnode, parent);
  if (code) return code;

  // A child already submitted by this batch must settle even if authorization has since changed.
  if (resolveReloadReplay(rpc, &step, &code)) return code;
  char      detail[TSDB_RESERVE_VALUE_LEN] = {0};
  SUserObj *user = NULL;
  code = mndAcquireUser(mnode, step.user, &user);
  if (!code && (!user->enable || user->uid != step.userId)) code = TSDB_CODE_MND_NO_RIGHTS;
  SRpcMsg authorized = *rpc;
  tstrncpy(authorized.info.conn.user, step.user, sizeof(authorized.info.conn.user));
#ifndef TD_ASTRA_RPC
  authorized.info.conn.isToken = 0;
#endif
  // An older pending step names the token but cannot prove which credential authorized it.
  if (!code && step.tokenName[0] && !step.hasTokenDigest) code = TSDB_CODE_MND_TOKEN_NOT_AVAILABLE;
#if defined(TD_ENTERPRISE) && !defined(TD_ASTRA_RPC)
  STokenObj *token = NULL;
  if (!code && step.tokenName[0]) {
    code = mndAcquireToken(mnode, step.tokenName, &token);
    if (!code) {
      taosRLockLatch(&token->lock);
      uint8_t digest[SHA256_DIGEST_SIZE];
      sha256((const uint8_t *)token->token, sizeof(token->token), digest);
      if (memcmp(digest, step.tokenDigest, sizeof(digest)) || strcmp(token->user, step.user) || !token->enabled ||
          (token->expireTime && token->expireTime <= taosGetTimestampSec())) {
        code = TSDB_CODE_MND_TOKEN_NOT_AVAILABLE;
      } else {
        authorized.info.conn.isToken = 1;
        tstrncpy(authorized.info.conn.identifier, token->token, sizeof(authorized.info.conn.identifier));
      }
      taosRUnLockLatch(&token->lock);
      mndReleaseToken(mnode, token);
    }
  }
#else
  if (!code && step.tokenName[0]) code = TSDB_CODE_MND_TOKEN_NOT_AVAILABLE;
#endif
  if (!code) code = checkReloadDb(mnode, user, RPC_MSG_TOKEN(&authorized), db);
  bool syncStarted = false;
  if (!code) code = reloadOne(&authorized, user, step.target.name, &step, detail, sizeof(detail), &syncStarted);
  mndReleaseUser(mnode, user);
  // A failed Raft proposal can still land. An RPC error lets the coordinator retry and check
  // lastReloadOperation; a business receipt would permanently advance the action.
  if (code == TSDB_CODE_ACTION_IN_PROGRESS || (code && syncStarted)) return code;
  // The previous proposal may have become visible during authorization, compilation or conflict checking.
  if (code && resolveReloadReplay(rpc, &step, &code)) return code;
  return completeStep(rpc, code, detail);
}

void mndLogReloadStepResult(const STrans *trans, const STransAction *action) {
  SReloadReceipt *receipt = actionReceipt(action);
  SReloadStep     step = {0};
  if (!receipt || decodeStep(action->pCont, action->contLen, &step)) {
    mError("trans:%d, failed to decode a completed reload step", trans->id);
    return;
  }
  int32_t error = 0;
  memcpy(&error, receipt->code, sizeof(error));
  error = ntohl(error);
  if (error) {
    mError("QID:0x%" PRIx64 " reload stream failed, trans:%d, stream:%s, id:0x%" PRIx64
           ", step:%d/%d, code:0x%x(%s), detail:%s",
           trans->mTraceId, trans->id, mndGetDbStr(step.target.name), step.target.streamId, step.index + 1,
           step.total, error, tstrerror(error), receipt->message);
  } else {
    mInfo("QID:0x%" PRIx64 " reload stream succeeded, trans:%d, stream:%s, id:0x%" PRIx64 ", step:%d/%d",
          trans->mTraceId, trans->id, mndGetDbStr(step.target.name), step.target.streamId, step.index + 1,
          step.total);
  }
}

static int32_t processReloadStream(SRpcMsg *rpc) {
  SMnode           *mnode = rpc->info.node;
  SMReloadStreamReq req = {0};
  TAOS_CHECK_RETURN(tDeserializeSMReloadStreamReq(rpc->pCont, rpc->contLen, &req));
  TAOS_CHECK_RETURN(grantCheck(TSDB_GRANT_STREAMS));
  SUserObj *user = NULL;
  TAOS_CHECK_RETURN(mndAcquireUser(mnode, RPC_MSG_USER(rpc), &user));
  int32_t code = checkReloadDb(mnode, user, RPC_MSG_TOKEN(rpc), req.db);
  STrans *batch = NULL;
  char    detail[TSDB_RESERVE_VALUE_LEN] = {0};
  if (code) goto end;
  if (req.stream[0]) {
    char name[TSDB_STREAM_FNAME_LEN];
    if (snprintf(name, sizeof(name), "%s.%s", req.db, req.stream) >= sizeof(name)) {
      code = TSDB_CODE_INVALID_MSG;
      goto end;
    }
    bool syncStarted = false;
    code = reloadOne(rpc, user, name, NULL, detail, sizeof(detail), &syncStarted);
    if (code != 0 && code != TSDB_CODE_ACTION_IN_PROGRESS && detail[0]) {
      int32_t size = strlen(detail) + 1;
      rpc->info.rsp = rpcMallocCont(size);
      if (rpc->info.rsp) {
        memcpy(rpc->info.rsp, detail, size);
        rpc->info.rspLen = size;
      }
    }
  } else {
    // The batch owns its progress after submission; the client does not wait for its final action.
    batch = mndTransCreate(mnode, TRN_POLICY_RETRY, TRN_CONFLICT_RELOAD_BATCH, NULL, "reload-streams");
    if (!batch) {
      code = terrno;
      goto end;
    }
    mndTransSetDbName(batch, req.db, NULL);
    mndTransSetSerial(batch);
    mndTransSetChangeless(batch);
    batch->originRpcType = TDMT_MND_RELOAD_STREAM;
    if (TRACE_GET_ROOTID(&rpc->info.traceId)) batch->mTraceId = TRACE_GET_ROOTID(&rpc->info.traceId);
    code = appendReloadSteps(mnode, batch, req.db, user, RPC_MSG_TOKEN(rpc));
    if (code) goto end;
    if (!taosArrayGetSize(batch->redoActions)) {
      mInfo("QID:0x%" PRIx64 " reload batch completed, db:%s, streams:0", batch->mTraceId, req.db);
    } else {
      code = mndTransPrepare(mnode, batch);
      if (!code)
        mInfo("QID:0x%" PRIx64 " reload batch accepted, trans:%d, db:%s, streams:%zu", batch->mTraceId,
              batch->id, req.db, taosArrayGetSize(batch->redoActions));
    }
  }
end:
  mndTransDrop(batch);
  mndReleaseUser(mnode, user);
  return code;
}

// The embedded daemon and its client share the catalog, function table and parser keywords.
// Client shutdown drains both incoming RPC types before releasing those resources.
static SRWLatch reloadLifecycleLock;
static bool     reloadStopped;

void mndStopStreamReload(void) {
  taosWWaitLockLatch(&reloadLifecycleLock);
  reloadStopped = true;
  taosWUnLockLatch(&reloadLifecycleLock);
}

static int32_t dispatchReload(SRpcMsg *rpc, MndMsgFp handler) {
  taosRLockLatch(&reloadLifecycleLock);
  int32_t code = reloadStopped ? TSDB_CODE_APP_IS_STOPPING : handler(rpc);
  taosRUnLockLatch(&reloadLifecycleLock);
  return code;
}

int32_t mndProcessStreamHandoff(SRpcMsg *rpc) { return dispatchReload(rpc, processHandoff); }

int32_t mndProcessReloadStream(SRpcMsg *rpc) { return dispatchReload(rpc, processReloadStream); }

int32_t mndProcessReloadStreamStep(SRpcMsg *rpc) { return dispatchReload(rpc, processReloadStreamStep); }
