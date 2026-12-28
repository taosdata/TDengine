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
#include "mndTrans.h"
#include "mndCluster.h"
#include "mndDb.h"
#include "mndPrivilege.h"
#include "mndSecurityPolicy.h"
#include "mndShow.h"
#include "mndStb.h"
#include "mndStream.h"
#include "mndStreamRecalc.h"
#include "mndSubscribe.h"
#include "mndSync.h"
#include "mndToken.h"
#include "mndTxn.h"
#include "mndUser.h"
#include "mndVgroup.h"
#include "mndView.h"
#include "mndXnode.h"
#include "osTime.h"
#include "tlogKeyOp.h"

#define TRANS_VER1_NUMBER    1
#define TRANS_VER2_NUMBER    2
#define TRANS_VER3_NUMBER    3
#define TRANS_VER_USER_DATA  4
#define TRANS_VER_CONFLICT_DBS 5
#define TRANS_VER_CURRENT      TRANS_VER_CONFLICT_DBS
#define TRANS_LEGACY_CONFLICT_DB_COUNT 2

#define TRANS_ARRAY_SIZE     8
#define TRANS_RESERVE_SIZE   35
// sver<=2 records had no groupParallelNum/reload fields: their trailing bytes are pure reserve,
// whose size varied across releases (48 for 3.0-3.3.0 and 3.2, 44 for 3.3.1-3.3.5, 42 for
// 3.3.6.0-3.3.6.12). Decoding them with the current fixed tail leaves at most 48 - 43 = 5 zero
// bytes unread (3 bytes for 3.3.6.0 v2 records, 5 bytes for 3.3.0-3.3.5/3.2 v1 records).
#define TRANS_LEGACY_PADDING_MAX 5
#define TRANS_FLAG_POST_COMMIT_DONE 0x10
#define TRANS_ACTION_TIMEOUT (1000 * 1000 * 60 * 15)

// KEYOP: opername -> canonical "key operation" category for the transactions that are
// either high-impact on overall cluster performance or high-risk (data migration, vgroup
// split/redistribute/replica change, stream lifecycle, subscription rebalance, dnode
// restore, config update, compact kill, etc). See docs/unplanned/engine/ (key-operation log search guide).
//
// pTrans->opername is truncated to TSDB_TRANS_OPER_LEN-1 (15) chars by mndTransCreate's
// tstrncpy() call, so entries whose literal opername exceeds 15 chars are matched against
// only their first 15 characters below instead of a full strcmp - do not "fix" this into a
// plain strcmp. opernameCmpLen is computed at compile time (KEYOP_CMP_LEN) so the lookup below
// never calls strlen() on the table itself.
//
// IMPORTANT: two entries must never end up with the same opernameCmpLen while also sharing
// that many leading characters of their opername - if a future long (>15 char) opername would
// truncate to the exact same 15-char prefix as an existing entry, mndTransCreate has already
// destroyed the information needed to tell them apart (pTrans->opername stores them
// identically), so this table cannot disambiguate them either; picking a new opername that
// doesn't collide on its first 15 characters with an existing entry is the only fix.
#define KEYOP_CMP_LEN(lit) \
  ((int32_t)(sizeof(lit) - 1 > TSDB_TRANS_OPER_LEN - 1 ? TSDB_TRANS_OPER_LEN - 1 : sizeof(lit) - 1))

typedef struct {
  const char *opername;
  int32_t     opernameCmpLen;  // number of leading chars of `opername` to compare against, see KEYOP_CMP_LEN
  const char *category;
} SKeyOpTransEntry;

static const SKeyOpTransEntry KEYOP_TRANS_ALLOWLIST[] = {
    {"split-vgroup", KEYOP_CMP_LEN("split-vgroup"), "split-vgroup"},
    {"red-vgroup", KEYOP_CMP_LEN("red-vgroup"), "redistribute-vgroup"},
    {"balance-vgroup", KEYOP_CMP_LEN("balance-vgroup"), "balance-vgroup"},
    {"balance-vg-leader", KEYOP_CMP_LEN("balance-vg-leader"), "balance-vgroup-leader"},
    {"alter-db", KEYOP_CMP_LEN("alter-db"), "alter-db"},
    {"kill-compact-force", KEYOP_CMP_LEN("kill-compact-force"), "compact-kill-force"},
    {"kill-compact", KEYOP_CMP_LEN("kill-compact"), "compact-kill"},
    {"compact-db", KEYOP_CMP_LEN("compact-db"), "compact-db"},
    {"ssmigrate-db", KEYOP_CMP_LEN("ssmigrate-db"), "ss-migrate"},
    {"update-config-with-dnode", KEYOP_CMP_LEN("update-config-with-dnode"), "update-config"},
    {"update-config", KEYOP_CMP_LEN("update-config"), "update-config"},
    {"restore-dnode", KEYOP_CMP_LEN("restore-dnode"), "restore-dnode"},
    {MND_STREAM_CREATE_NAME, KEYOP_CMP_LEN(MND_STREAM_CREATE_NAME), "stream-create"},
    {MND_STREAM_DROP_NAME, KEYOP_CMP_LEN(MND_STREAM_DROP_NAME), "stream-drop"},
    {"stream-recalc", KEYOP_CMP_LEN("stream-recalc"), "stream-recalc"},
    {"tmq-reb", KEYOP_CMP_LEN("tmq-reb"), "tmq-rebalance"},
    {"drop-cgroup", KEYOP_CMP_LEN("drop-cgroup"), "tmq-drop-cgroup"},
};

static const char *mndKeyOpLookupCategory(const char *opername) {
  if (opername == NULL) return NULL;
  int32_t opernameLen = (int32_t)strlen(opername);
  for (size_t i = 0; i < sizeof(KEYOP_TRANS_ALLOWLIST) / sizeof(KEYOP_TRANS_ALLOWLIST[0]); ++i) {
    const SKeyOpTransEntry *pEntry = &KEYOP_TRANS_ALLOWLIST[i];
    if (opernameLen != pEntry->opernameCmpLen) continue;
    if (strncmp(opername, pEntry->opername, pEntry->opernameCmpLen) == 0) return pEntry->category;
  }
  return NULL;
}

static int32_t mndTransActionInsert(SSdb *pSdb, STrans *pTrans);
static int32_t mndTransActionUpdate(SSdb *pSdb, STrans *OldTrans, STrans *pOld);
static int32_t mndTransDelete(SSdb *pSdb, STrans *pTrans, bool callFunc);

static int32_t mndTransAppendLog(SArray *pArray, SSdbRaw *pRaw);
static int32_t mndTransAppendAction(SArray *pArray, STransAction *pAction);
static void    mndTransDropLogs(SArray *pArray);
static void    mndTransDropActions(SArray *pArray);

static int32_t mndTransExecuteActions(SMnode *pMnode, STrans *pTrans, SArray *pArray, bool topHalf, bool notSend);
static int32_t mndTransExecuteRedoLogs(SMnode *pMnode, STrans *pTrans, bool topHalf);
static int32_t mndTransExecuteUndoLogs(SMnode *pMnode, STrans *pTrans, bool topHalf);
static int32_t mndTransExecuteRedoActionsParallel(SMnode *pMnode, STrans *pTrans, bool topHalf, bool notSend);
static int32_t mndTransExecuteUndoActions(SMnode *pMnode, STrans *pTrans, bool topHalf, bool notSend);
static int32_t mndTransExecuteCommitActions(SMnode *pMnode, STrans *pTrans, bool topHalf, bool hasPostCommit);
static bool    mndTransHasPostCommitActions(const STrans *pTrans);
static bool    mndTransWaitsForVnodeCommit(const STrans *pTrans);
static bool    mndTransPerformRedoLogStage(SMnode *pMnode, STrans *pTrans, bool topHalf);
static bool    mndTransPerformRedoActionStage(SMnode *pMnode, STrans *pTrans, bool topHalf, bool notSend);
static bool    mndTransPerformUndoLogStage(SMnode *pMnode, STrans *pTrans, bool topHalf);
static bool    mndTransPerformUndoActionStage(SMnode *pMnode, STrans *pTrans, bool topHalf, bool notSend);
static bool    mndTransPerformCommitActionStage(SMnode *pMnode, STrans *pTrans, bool topHalf);
static bool    mndTransPerformCommitStage(SMnode *pMnode, STrans *pTrans, bool topHalf);
static bool    mndTransPerformRollbackStage(SMnode *pMnode, STrans *pTrans, bool topHalf);
static bool    mndTransPerformFinishStage(SMnode *pMnode, STrans *pTrans, bool topHalf);
static bool    mndTransIsStreamStopCallback(ETrnFunc stopFunc);
static void    mndTransDropDataImpl(STrans *pTrans, bool destroyMutex);

// This context is set only while the mnode-write worker is consuming an item.
// It is deliberately thread-local and non-persistent: it protects the local
// transaction entry point without adding another distributed lifecycle state.
static threadlocal bool tsMndWriteContext = false;

bool mndWriteContextEnter(void) {
  bool previous = tsMndWriteContext;
  tsMndWriteContext = true;
  return previous;
}

void mndWriteContextLeave(bool previous) { tsMndWriteContext = previous; }

bool mndWriteContextActive(void) { return tsMndWriteContext; }

static bool mndTransIsXnodeOper(EOperType oper) {
  switch (oper) {
    case MND_OPER_CREATE_XNODE:
    case MND_OPER_UPDATE_XNODE:
    case MND_OPER_DROP_XNODE:
    case MND_OPER_DRAIN_XNODE:
    case MND_OPER_CREATE_XNODE_TASK:
    case MND_OPER_START_XNODE_TASK:
    case MND_OPER_STOP_XNODE_TASK:
    case MND_OPER_UPDATE_XNODE_TASK:
    case MND_OPER_DROP_XNODE_TASK:
    case MND_OPER_CREATE_XNODE_JOB:
    case MND_OPER_UPDATE_XNODE_JOB:
    case MND_OPER_REBALANCE_XNODE_JOB:
    case MND_OPER_DROP_XNODE_JOB:
    case MND_OPER_CREATE_XNODE_AGENT:
    case MND_OPER_UPDATE_XNODE_AGENT:
    case MND_OPER_DROP_XNODE_AGENT:
    case MND_OPER_RESTART_XNODE:
    case MND_OPER_UNDRAIN_XNODE:
      return true;
    default:
      return false;
  }
}

// Transactions written before the XNode operation marker was added have oper == 0.
// Keep a compatibility-only fallback for those already-persisted rows; all new XNode
// transactions are marked explicitly by mndXnodeTransCreate in mndXnode.c.
static bool mndTransIsLegacyXnodeName(const char *opername) {
  if (opername == NULL) return false;
  const size_t len = sizeof("xnode") - 1;
  for (size_t pos = 0; pos + len <= TSDB_TRANS_OPER_LEN && opername[pos] != 0; ++pos) {
    if (strncmp(opername + pos, "xnode", len) == 0) return true;
  }
  return false;
}

static bool mndTransIsXnode(const STrans *pTrans) {
  if (pTrans == NULL) return false;
  return mndTransIsXnodeOper(pTrans->oper) ||
         (pTrans->oper == (EOperType)0 && mndTransIsLegacyXnodeName(pTrans->opername));
}

static int32_t mndTransRequireWriteContext(const STrans *pTrans) {
  if (!mndTransIsXnode(pTrans) || mndWriteContextActive()) return TSDB_CODE_SUCCESS;

  mError("xnode transaction:%d operation:%.*s was attempted outside mnode-write", pTrans->id,
         TSDB_TRANS_OPER_LEN, pTrans->opername);
  return TSDB_CODE_INTERNAL_ERROR;
}

// XNode transactions contain only local metadata. Never admit callbacks
// or message actions that would turn a replay into a lifecycle command.
static int32_t mndTransCheckXnodeLogs(const STrans *pTrans) {
  if (!mndTransIsXnode(pTrans)) return TSDB_CODE_SUCCESS;
  if (pTrans->startFunc || pTrans->stopFunc ||
      (pTrans->exec != TRN_EXEC_SERIAL && pTrans->exec != TRN_EXEC_PARALLEL)) {
    return TSDB_CODE_MND_TRANS_INVALID_STAGE;
  }
  SArray *logs[] = {pTrans->prepareActions, pTrans->redoActions, pTrans->undoActions, pTrans->commitActions};
  for (size_t stage = 0; stage < sizeof(logs) / sizeof(logs[0]); ++stage) {
    for (size_t pos = 0; pos < taosArrayGetSize(logs[stage]); ++pos) {
      const STransAction *action = taosArrayGet(logs[stage], pos);
      if (action == NULL || action->actionType != TRANS_ACTION_RAW || action->pRaw == NULL) {
        return TSDB_CODE_MND_TRANS_INVALID_STAGE;
      }
    }
  }
  return TSDB_CODE_SUCCESS;
}

static inline bool mndTransIsInSyncContext(bool topHalf) { return !topHalf; }

static bool mndCannotExecuteTrans(SMnode *pMnode, bool topHalf) {
  bool isLeader = mndIsLeader(pMnode);
  bool ret = (!pMnode->deploy && !isLeader) || mndTransIsInSyncContext(topHalf);
  if (ret) mDebug("cannot execute trans action, deploy:%d, isLeader:%d, topHalf:%d", pMnode->deploy, isLeader, topHalf);
  return ret;
}

static bool mndCannotExecuteTransWithInfo(SMnode *pMnode, bool topHalf, char *str, int32_t size) {
  bool isLeader = mndIsLeader(pMnode);
  bool ret = (!pMnode->deploy && !isLeader) || mndTransIsInSyncContext(topHalf);
  if (ret)
    snprintf(str, size, "deploy:%d, isLeader:%d, context:%s", pMnode->deploy, isLeader,
             topHalf ? "transContext" : "syncContext");
  return ret;
}

static inline char *mndStrExecutionContext(bool topHalf) { return topHalf ? "transContext" : "syncContext"; }

static void    mndTransSendRpcRsp(SMnode *pMnode, STrans *pTrans);
static int32_t mndProcessTransTimer(SRpcMsg *pReq);
static int32_t mndProcessTtl(SRpcMsg *pReq);
static int32_t mndProcessKillTransReq(SRpcMsg *pReq);

static int32_t mndRetrieveTrans(SRpcMsg *pReq, SShowObj *pShow, SSDataBlock *pBlock, int32_t rows);
static void    mndCancelGetNextTrans(SMnode *pMnode, void *pIter);
static int32_t mndRetrieveTransDetail(SRpcMsg *pReq, SShowObj *pShow, SSDataBlock *pBlock, int32_t rows);
static void    mndCancelGetNextTransDetail(SMnode *pMnode, void *pIter);
static int32_t tsMaxTransId = 0;

static int32_t mndTransClassifyFileVersion(const SSdb *pConstSdb, const SSdbRaw *pRaw,
                                           int32_t *fileVersion) {
  if (pConstSdb == NULL || pRaw == NULL || fileVersion == NULL) return TSDB_CODE_INVALID_MSG;
  SSdbRow *pRow = mndTransDecode((SSdbRaw *)pRaw);
  if (pRow == NULL) return terrno;
  STrans *pTrans = sdbGetRowObj(pRow);
  int32_t version = SDB_FILE_VERSION_INITIAL;
  int32_t code = 0;
  SArray *actions[] = {pTrans->prepareActions, pTrans->redoActions, pTrans->undoActions,
                       pTrans->commitActions};
  for (int32_t arrayIndex = 0; code == 0 && arrayIndex < (int32_t)(sizeof(actions) / sizeof(actions[0]));
       ++arrayIndex) {
    for (int32_t actionIndex = 0; code == 0 && actionIndex < taosArrayGetSize(actions[arrayIndex]);
         ++actionIndex) {
      const STransAction *action = taosArrayGet(actions[arrayIndex], actionIndex);
      if (action->actionType != TRANS_ACTION_RAW) continue;
      if (action->pRaw == NULL || action->pRaw->type == SDB_TRANS) {
        code = TSDB_CODE_INVALID_MSG;
        break;
      }
      int32_t actionVersion = SDB_FILE_VERSION_INITIAL;
      code = sdbClassifyRawFileVersion((SSdb *)pConstSdb, action->pRaw, &actionVersion);
      if (actionVersion > version) version = actionVersion;
    }
  }
  mndTransDropDataImpl(pTrans, false);
  taosMemoryFree(pRow);
  if (code != 0) return code;
  *fileVersion = version;
  return 0;
}

void mndSetTransFileVersionClassifier(SSdb *pSdb) {
  if (pSdb != NULL) {
    pSdb->classifyFileVersionFps[SDB_TRANS] = mndTransClassifyFileVersion;
  }
}

int32_t mndInitTrans(SMnode *pMnode) {
  SSdbTable table = {
      .sdbType = SDB_TRANS,
      .keyType = SDB_KEY_INT32,
      .encodeFp = (SdbEncodeFp)mndTransEncode,
      .decodeFp = (SdbDecodeFp)mndTransDecode,
      .insertFp = (SdbInsertFp)mndTransActionInsert,
      .updateFp = (SdbUpdateFp)mndTransActionUpdate,
      .deleteFp = (SdbDeleteFp)mndTransDelete,
      .classifyFileVersionFp = mndTransClassifyFileVersion,
  };

  mndSetMsgHandle(pMnode, TDMT_MND_TRANS_TIMER, mndProcessTransTimer);
  mndSetMsgHandle(pMnode, TDMT_MND_KILL_TRANS, mndProcessKillTransReq);

  mndAddShowRetrieveHandle(pMnode, TSDB_MGMT_TABLE_TRANS, mndRetrieveTrans);
  mndAddShowFreeIterHandle(pMnode, TSDB_MGMT_TABLE_TRANS, mndCancelGetNextTrans);
  mndAddShowRetrieveHandle(pMnode, TSDB_MGMT_TABLE_TRANSACTION_DETAIL, mndRetrieveTransDetail);
  mndAddShowFreeIterHandle(pMnode, TSDB_MGMT_TABLE_TRANSACTION_DETAIL, mndCancelGetNextTransDetail);
  return sdbSetTable(pMnode->pSdb, table);
}

void mndCleanupTrans(SMnode *pMnode) {}

static int32_t mndTransGetActionsSize(SArray *pArray) {
  int32_t actionNum = taosArrayGetSize(pArray);
  int32_t rawDataLen = 0;

  for (int32_t i = 0; i < actionNum; ++i) {
    STransAction *pAction = taosArrayGet(pArray, i);
    if (pAction->actionType == TRANS_ACTION_RAW) {
      rawDataLen += (sizeof(STransAction) + sdbGetRawTotalSize(pAction->pRaw));
    } else if (pAction->actionType == TRANS_ACTION_MSG) {
      rawDataLen += (sizeof(STransAction) + pAction->contLen);
    } else {
      // empty
    }
    rawDataLen += sizeof(int8_t);
  }

  return rawDataLen;
}

static int32_t mndTransEncodeAction(SSdbRaw *pRaw, int32_t *offset, SArray *pActions, int32_t actionsNum,
                                    int32_t sver) {
  int32_t code = 0;
  int32_t lino = 0;
  int32_t dataPos = *offset;
  int8_t  unused = 0;
  int32_t ret = -1;

  for (int32_t i = 0; i < actionsNum; ++i) {
    STransAction *pAction = taosArrayGet(pActions, i);
    SDB_SET_INT32(pRaw, dataPos, pAction->id, _OVER)
    SDB_SET_INT32(pRaw, dataPos, pAction->errCode, _OVER)
    SDB_SET_INT32(pRaw, dataPos, pAction->acceptableCode, _OVER)
    SDB_SET_INT32(pRaw, dataPos, pAction->retryCode, _OVER)
    SDB_SET_INT8(pRaw, dataPos, pAction->actionType, _OVER)
    SDB_SET_INT8(pRaw, dataPos, pAction->stage, _OVER)
    SDB_SET_INT8(pRaw, dataPos, pAction->reserved, _OVER)
    if (sver > TRANS_VER2_NUMBER) {
      SDB_SET_INT32(pRaw, dataPos, pAction->groupId, _OVER)
    }
    if (pAction->actionType == TRANS_ACTION_RAW) {
      int32_t len = sdbGetRawTotalSize(pAction->pRaw);
      SDB_SET_INT8(pRaw, dataPos, unused /*pAction->rawWritten*/, _OVER)
      SDB_SET_INT32(pRaw, dataPos, len, _OVER)
      SDB_SET_BINARY(pRaw, dataPos, (void *)pAction->pRaw, len, _OVER)
    } else if (pAction->actionType == TRANS_ACTION_MSG) {
      SDB_SET_BINARY(pRaw, dataPos, (void *)&pAction->epSet, sizeof(SEpSet), _OVER)
      SDB_SET_INT16(pRaw, dataPos, pAction->msgType, _OVER)
      SDB_SET_INT8(pRaw, dataPos, unused /*pAction->msgSent*/, _OVER)
      SDB_SET_INT8(pRaw, dataPos, unused /*pAction->msgReceived*/, _OVER)
      SDB_SET_INT32(pRaw, dataPos, pAction->contLen, _OVER)
      SDB_SET_BINARY(pRaw, dataPos, pAction->pCont, pAction->contLen, _OVER)
    } else {
      // nothing
    }
  }
  ret = 0;

_OVER:
  *offset = dataPos;
  return ret;
}

SSdbRaw *mndTransEncode(STrans *pTrans) {
  int32_t code = 0;
  int32_t lino = 0;
  terrno = TSDB_CODE_INVALID_MSG;
  size_t  conflictDbCount = taosArrayGetSize(pTrans->pConflictDbs);
  int8_t  sver = conflictDbCount > TRANS_LEGACY_CONFLICT_DB_COUNT ? TRANS_VER_CONFLICT_DBS : TRANS_VER_USER_DATA;
  int64_t conflictDbBytes = 0;
  if (sver == TRANS_VER_CONFLICT_DBS) {
    conflictDbBytes = sizeof(int32_t) + (int64_t)conflictDbCount * TSDB_DB_FNAME_LEN;
  } else if (conflictDbCount > 0) {
    conflictDbBytes = TRANS_LEGACY_CONFLICT_DB_COUNT * TSDB_DB_FNAME_LEN;
  }

  int64_t rawDataLen = sizeof(STrans) + (int64_t)TRANS_RESERVE_SIZE + pTrans->paramLen + pTrans->userDataLen;
  rawDataLen += conflictDbBytes;
  rawDataLen += mndTransGetActionsSize(pTrans->prepareActions);
  rawDataLen += mndTransGetActionsSize(pTrans->redoActions);
  rawDataLen += mndTransGetActionsSize(pTrans->undoActions);
  rawDataLen += mndTransGetActionsSize(pTrans->commitActions);

  if (rawDataLen > INT32_MAX - (int64_t)sizeof(SSdbRaw)) {
    terrno = TSDB_CODE_SDB_INVALID_DATA_LEN;
    mError("trans:%d, encoded transaction exceeds the SDB length limit", pTrans->id);
    return NULL;
  }

  SSdbRaw *pRaw = sdbAllocRaw(SDB_TRANS, sver, (int32_t)rawDataLen);
  if (pRaw == NULL) {
    mError("trans:%d, failed to alloc raw since %s", pTrans->id, terrstr());
    return NULL;
  }

  int32_t dataPos = 0;
  SDB_SET_INT32(pRaw, dataPos, pTrans->id, _OVER)
  SDB_SET_INT8(pRaw, dataPos, pTrans->stage, _OVER)
  SDB_SET_INT8(pRaw, dataPos, pTrans->policy, _OVER)
  SDB_SET_INT8(pRaw, dataPos, pTrans->conflict, _OVER)
  SDB_SET_INT8(pRaw, dataPos, pTrans->exec, _OVER)
  SDB_SET_INT8(pRaw, dataPos, pTrans->oper, _OVER)
  // Preserve the original cancellation bit in transaction records written before recovery stop.
  // Bits 0-3 carry the reload state, bit 4 carries postCommitDone.
  int8_t transFlags = atomic_load_8(&pTrans->reloadCancelRequested) |
                      (atomic_load_8(&pTrans->reloadStopRequested) << 1) |
                      (atomic_load_8(&pTrans->reloadSafeStopped) << 2) | (pTrans->reloadApplyStop << 3) |
                      (pTrans->postCommitDone ? TRANS_FLAG_POST_COMMIT_DONE : 0);
  SDB_SET_INT8(pRaw, dataPos, transFlags, _OVER)
  SDB_SET_INT16(pRaw, dataPos, pTrans->originRpcType, _OVER)
  SDB_SET_INT64(pRaw, dataPos, pTrans->createdTime, _OVER)
  SDB_SET_BINARY(pRaw, dataPos, pTrans->dbname, TSDB_TABLE_FNAME_LEN, _OVER)
  SDB_SET_BINARY(pRaw, dataPos, pTrans->stbname, TSDB_TABLE_FNAME_LEN, _OVER)
  SDB_SET_INT32(pRaw, dataPos, pTrans->actionPos, _OVER)

  int32_t prepareActionNum = taosArrayGetSize(pTrans->prepareActions);
  int32_t redoActionNum = taosArrayGetSize(pTrans->redoActions);
  int32_t undoActionNum = taosArrayGetSize(pTrans->undoActions);
  int32_t commitActionNum = taosArrayGetSize(pTrans->commitActions);

  if (sver > TRANS_VER1_NUMBER) {
    SDB_SET_INT32(pRaw, dataPos, prepareActionNum, _OVER)
  }
  SDB_SET_INT32(pRaw, dataPos, redoActionNum, _OVER)
  SDB_SET_INT32(pRaw, dataPos, undoActionNum, _OVER)
  SDB_SET_INT32(pRaw, dataPos, commitActionNum, _OVER)

  if (mndTransEncodeAction(pRaw, &dataPos, pTrans->prepareActions, prepareActionNum, sver) < 0) goto _OVER;
  if (mndTransEncodeAction(pRaw, &dataPos, pTrans->redoActions, redoActionNum, sver) < 0) goto _OVER;
  if (mndTransEncodeAction(pRaw, &dataPos, pTrans->undoActions, undoActionNum, sver) < 0) goto _OVER;
  if (mndTransEncodeAction(pRaw, &dataPos, pTrans->commitActions, commitActionNum, sver) < 0) goto _OVER;

  SDB_SET_INT32(pRaw, dataPos, pTrans->startFunc, _OVER)
  SDB_SET_INT32(pRaw, dataPos, pTrans->stopFunc, _OVER)
  SDB_SET_INT32(pRaw, dataPos, pTrans->paramLen, _OVER)
  if (pTrans->param != NULL) {
    SDB_SET_BINARY(pRaw, dataPos, pTrans->param, pTrans->paramLen, _OVER)
  }

  SDB_SET_BINARY(pRaw, dataPos, pTrans->opername, TSDB_TRANS_OPER_LEN, _OVER)

  int32_t arbGroupNum = taosHashGetSize(pTrans->arbGroupIds);
  SDB_SET_INT32(pRaw, dataPos, arbGroupNum, _OVER)
  void *pIter = NULL;
  pIter = taosHashIterate(pTrans->arbGroupIds, NULL);
  while (pIter) {
    int32_t arbGroupId = *(int32_t *)pIter;
    SDB_SET_INT32(pRaw, dataPos, arbGroupId, _OVER)
    pIter = taosHashIterate(pTrans->arbGroupIds, pIter);
  }

  if (sver > TRANS_VER1_NUMBER) {
    SDB_SET_INT8(pRaw, dataPos, pTrans->ableToBeKilled, _OVER)
    SDB_SET_INT32(pRaw, dataPos, pTrans->killMode, _OVER)
  }

  if (sver > TRANS_VER2_NUMBER) {
    int32_t groupNum = taosHashGetSize(pTrans->groupActionPos);
    SDB_SET_INT32(pRaw, dataPos, groupNum, _OVER)
    void *pIter = NULL;
    pIter = taosHashIterate(pTrans->groupActionPos, NULL);
    while (pIter) {
      size_t   keysize = 0;
      int32_t *groupId = taosHashGetKey(pIter, &keysize);
      int32_t  groupPos = *(int32_t *)pIter;
      SDB_SET_INT32(pRaw, dataPos, *groupId, _OVER)
      SDB_SET_INT32(pRaw, dataPos, groupPos, _OVER)
      pIter = taosHashIterate(pTrans->groupActionPos, pIter);
    }
  }

  if (sver >= TRANS_VER_USER_DATA) {
    SDB_SET_INT32(pRaw, dataPos, pTrans->userDataLen, _OVER)
    if (pTrans->userDataLen > 0) {
      SDB_SET_BINARY(pRaw, dataPos, pTrans->userData, pTrans->userDataLen, _OVER)
    }
  }

  SDB_SET_INT32(pRaw, dataPos, pTrans->groupParallelNum, _OVER)

  SDB_SET_INT64(pRaw, dataPos, atomic_load_64(&pTrans->reloadRollbackAt), _OVER)
  SDB_SET_INT64(pRaw, dataPos, pTrans->reloadSnodeVersion, _OVER)
  SDB_SET_INT64(pRaw, dataPos, pTrans->reloadDnodeVersion, _OVER)
  SDB_SET_INT32(pRaw, dataPos, pTrans->reloadBatchAccounted, _OVER)
  SDB_SET_RESERVE(pRaw, dataPos, TRANS_RESERVE_SIZE - 3 * sizeof(int64_t) - sizeof(int32_t), _OVER)
  if (sver == TRANS_VER_CONFLICT_DBS) {
    SDB_SET_INT32(pRaw, dataPos, (int32_t)conflictDbCount, _OVER)
  }
  for (size_t i = 0; i < conflictDbCount; ++i) {
    const char *dbname = taosArrayGet(pTrans->pConflictDbs, i);
    SDB_SET_BINARY(pRaw, dataPos, dbname, TSDB_DB_FNAME_LEN, _OVER)
  }
  if (conflictDbCount == 1) {
    const char emptyDb[TSDB_DB_FNAME_LEN] = {0};
    SDB_SET_BINARY(pRaw, dataPos, emptyDb, sizeof(emptyDb), _OVER)
  }
  SDB_SET_DATALEN(pRaw, dataPos, _OVER)

  terrno = 0;

_OVER:
  if (terrno != 0) {
    mError("trans:%d, failed to encode to raw:%p maxlen:%d len:%d since %s", pTrans->id, pRaw, sdbGetRawTotalSize(pRaw),
           dataPos, terrstr());
    sdbFreeRaw(pRaw);
    return NULL;
  }

  mTrace("trans:%d, encode to raw:%p, row:%p len:%d", pTrans->id, pRaw, pTrans, dataPos);
  return pRaw;
}

static int32_t mndTransDecodeGroupRedoAction(SHashObj *redoGroupActions, STransAction *pAction) {
  if (pAction->groupId < 0) return 0;
  SArray **redoAction = taosHashGet(redoGroupActions, &pAction->groupId, sizeof(int32_t));
  if (redoAction == NULL) {
    SArray *array = taosArrayInit(4, sizeof(STransAction *));
    if (array != NULL) {
      if (taosHashPut(redoGroupActions, &pAction->groupId, sizeof(int32_t), &array, sizeof(SArray *)) < 0) {
        mInfo("failed put action into redo group actions");
        taosArrayDestroy(array);
        return TSDB_CODE_INTERNAL_ERROR;
      }
    } else {
      return terrno != 0 ? terrno : TSDB_CODE_OUT_OF_MEMORY;
    }
    redoAction = taosHashGet(redoGroupActions, &pAction->groupId, sizeof(int32_t));
  }
  if (redoAction != NULL) {
    if (taosArrayPush(*redoAction, &pAction) == NULL) return TSDB_CODE_INTERNAL_ERROR;
  }
  return 0;
}

static int32_t mndTransDecodeActionWithGroup(SSdbRaw *pRaw, int32_t *offset, SArray *pActions, int32_t actionNum,
                                             SHashObj *redoGroupActions, int32_t sver) {
  int32_t      code = 0;
  int32_t      lino = 0;
  STransAction action = {0};
  int32_t      dataPos = *offset;
  int8_t       unused = 0;
  int8_t       stage = 0;
  int8_t       actionType = 0;
  int32_t      dataLen = 0;
  int32_t      ret = -1;
  terrno = 0;

  for (int32_t i = 0; i < actionNum; ++i) {
    memset(&action, 0, sizeof(action));
    SDB_GET_INT32(pRaw, dataPos, &action.id, _OVER)
    SDB_GET_INT32(pRaw, dataPos, &action.errCode, _OVER)
    SDB_GET_INT32(pRaw, dataPos, &action.acceptableCode, _OVER)
    SDB_GET_INT32(pRaw, dataPos, &action.retryCode, _OVER)
    SDB_GET_INT8(pRaw, dataPos, &actionType, _OVER)
    action.actionType = actionType;
    SDB_GET_INT8(pRaw, dataPos, &stage, _OVER)
    action.stage = stage;
    SDB_GET_INT8(pRaw, dataPos, &action.reserved, _OVER)
    if (sver > TRANS_VER2_NUMBER) {
      SDB_GET_INT32(pRaw, dataPos, &action.groupId, _OVER)
    }
    if (action.actionType == TRANS_ACTION_RAW) {
      SDB_GET_INT8(pRaw, dataPos, &unused /*&action.rawWritten*/, _OVER)
      SDB_GET_INT32(pRaw, dataPos, &dataLen, _OVER)
      if (dataLen < (int32_t)sizeof(SSdbRaw) || dataPos < 0 ||
          dataLen > pRaw->dataLen - dataPos) {
        terrno = TSDB_CODE_INVALID_MSG;
        goto _OVER;
      }
      action.pRaw = taosMemoryMalloc(dataLen);
      if (action.pRaw == NULL) goto _OVER;
      mTrace("raw:%p, is created", action.pRaw);
      SDB_GET_BINARY(pRaw, dataPos, (void *)action.pRaw, dataLen, _OVER);
      if (action.pRaw->dataLen < 0 ||
          action.pRaw->dataLen != dataLen - sizeof(SSdbRaw)) {
        terrno = TSDB_CODE_INVALID_MSG;
        goto _OVER;
      }
      if (taosArrayPush(pActions, &action) == NULL) goto _OVER;
      action.pRaw = NULL;
      STransAction *pAction = taosArrayGet(pActions, taosArrayGetSize(pActions) - 1);
      if (mndTransDecodeGroupRedoAction(redoGroupActions, pAction) != 0) goto _OVER;
    } else if (action.actionType == TRANS_ACTION_MSG) {
      SDB_GET_BINARY(pRaw, dataPos, (void *)&action.epSet, sizeof(SEpSet), _OVER);
      tmsgUpdateDnodeEpSet(&action.epSet);
      SDB_GET_INT16(pRaw, dataPos, &action.msgType, _OVER)
      SDB_GET_INT8(pRaw, dataPos, &unused /*&action.msgSent*/, _OVER)
      SDB_GET_INT8(pRaw, dataPos, &unused /*&action.msgReceived*/, _OVER)
      SDB_GET_INT32(pRaw, dataPos, &action.contLen, _OVER)
      if (action.contLen < 0 || action.contLen > pRaw->dataLen - dataPos) {
        terrno = TSDB_CODE_SDB_INVALID_DATA_LEN;
        goto _OVER;
      }
      action.pCont = taosMemoryMalloc(action.contLen);
      if (action.pCont == NULL) goto _OVER;
      SDB_GET_BINARY(pRaw, dataPos, action.pCont, action.contLen, _OVER);
      if (taosArrayPush(pActions, &action) == NULL) goto _OVER;
      action.pCont = NULL;
      STransAction *pAction = taosArrayGet(pActions, taosArrayGetSize(pActions) - 1);
      if (mndTransDecodeGroupRedoAction(redoGroupActions, pAction) != 0) goto _OVER;
    } else {
      if (taosArrayPush(pActions, &action) == NULL) goto _OVER;
    }
  }
  ret = 0;

_OVER:
  if (terrno != 0) mError("failed to decode action with group at line:%d, since %s", lino, terrstr());
  *offset = dataPos;
  // Whatever was not handed over to pActions yet is freed here; a pushed action
  // is owned by the array and released by mndTransDropActions().
  taosMemoryFreeClear(action.pCont);
  taosMemoryFreeClear(action.pRaw);
  return ret;
}

static int32_t mndTransDecodeAction(SSdbRaw *pRaw, int32_t *offset, SArray *pActions, int32_t actionNum, int32_t sver) {
  int32_t      code = 0;
  int32_t      lino = 0;
  STransAction action = {0};
  int32_t      dataPos = *offset;
  int8_t       unused = 0;
  int8_t       stage = 0;
  int8_t       actionType = 0;
  int32_t      dataLen = 0;
  int32_t      ret = -1;
  terrno = 0;

  for (int32_t i = 0; i < actionNum; ++i) {
    memset(&action, 0, sizeof(action));
    SDB_GET_INT32(pRaw, dataPos, &action.id, _OVER)
    SDB_GET_INT32(pRaw, dataPos, &action.errCode, _OVER)
    SDB_GET_INT32(pRaw, dataPos, &action.acceptableCode, _OVER)
    SDB_GET_INT32(pRaw, dataPos, &action.retryCode, _OVER)
    SDB_GET_INT8(pRaw, dataPos, &actionType, _OVER)
    action.actionType = actionType;
    SDB_GET_INT8(pRaw, dataPos, &stage, _OVER)
    action.stage = stage;
    SDB_GET_INT8(pRaw, dataPos, &action.reserved, _OVER)
    if (sver > TRANS_VER2_NUMBER) {
      SDB_GET_INT32(pRaw, dataPos, &action.groupId, _OVER)
    }
    if (action.actionType == TRANS_ACTION_RAW) {
      SDB_GET_INT8(pRaw, dataPos, &unused /*&action.rawWritten*/, _OVER)
      SDB_GET_INT32(pRaw, dataPos, &dataLen, _OVER)
      if (dataLen < (int32_t)sizeof(SSdbRaw) || dataPos < 0 ||
          dataLen > pRaw->dataLen - dataPos) {
        terrno = TSDB_CODE_INVALID_MSG;
        goto _OVER;
      }
      action.pRaw = taosMemoryMalloc(dataLen);
      if (action.pRaw == NULL) goto _OVER;
      mTrace("raw:%p, is created", action.pRaw);
      SDB_GET_BINARY(pRaw, dataPos, (void *)action.pRaw, dataLen, _OVER);
      if (action.pRaw->dataLen < 0 ||
          action.pRaw->dataLen != dataLen - sizeof(SSdbRaw)) {
        terrno = TSDB_CODE_INVALID_MSG;
        goto _OVER;
      }
      if (taosArrayPush(pActions, &action) == NULL) goto _OVER;
      action.pRaw = NULL;
    } else if (action.actionType == TRANS_ACTION_MSG) {
      SDB_GET_BINARY(pRaw, dataPos, (void *)&action.epSet, sizeof(SEpSet), _OVER);
      tmsgUpdateDnodeEpSet(&action.epSet);
      SDB_GET_INT16(pRaw, dataPos, &action.msgType, _OVER)
      SDB_GET_INT8(pRaw, dataPos, &unused /*&action.msgSent*/, _OVER)
      SDB_GET_INT8(pRaw, dataPos, &unused /*&action.msgReceived*/, _OVER)
      SDB_GET_INT32(pRaw, dataPos, &action.contLen, _OVER)
      if (action.contLen < 0 || action.contLen > pRaw->dataLen - dataPos) {
        terrno = TSDB_CODE_SDB_INVALID_DATA_LEN;
        goto _OVER;
      }
      action.pCont = taosMemoryMalloc(action.contLen);
      if (action.pCont == NULL) goto _OVER;
      SDB_GET_BINARY(pRaw, dataPos, action.pCont, action.contLen, _OVER);
      if (taosArrayPush(pActions, &action) == NULL) goto _OVER;
      action.pCont = NULL;
    } else {
      if (taosArrayPush(pActions, &action) == NULL) goto _OVER;
    }
  }
  ret = 0;

_OVER:
  if (terrno != 0) mError("failed to decode action at line:%d, since %s", lino, terrstr());
  *offset = dataPos;
  // Whatever was not handed over to pActions yet is freed here; a pushed action
  // is owned by the array and released by mndTransDropActions().
  taosMemoryFreeClear(action.pCont);
  taosMemoryFreeClear(action.pRaw);
  return ret;
}

SSdbRow *mndTransDecode(SSdbRaw *pRaw) {
  terrno = TSDB_CODE_INVALID_MSG;
  int32_t  code = 0;
  int32_t  lino = 0;
  SSdbRow *pRow = NULL;
  STrans  *pTrans = NULL;
  char    *pData = NULL;
  int32_t  dataLen = 0;
  int8_t   sver = 0;
  int32_t  prepareActionNum = 0;
  int32_t  redoActionNum = 0;
  int32_t  undoActionNum = 0;
  int32_t  commitActionNum = 0;
  int32_t  dataPos = 0;
  int32_t  arbgroupIdNum = 0;

  if (sdbGetRawSoftVer(pRaw, &sver) != 0) goto _OVER;

  if (sver > TRANS_VER_CURRENT) {
    terrno = TSDB_CODE_SDB_INVALID_DATA_VER;
    goto _OVER;
  }

  pRow = sdbAllocRow(sizeof(STrans));
  if (pRow == NULL) goto _OVER;

  pTrans = sdbGetRowObj(pRow);
  if (pTrans == NULL) goto _OVER;

  SDB_GET_INT32(pRaw, dataPos, &pTrans->id, _OVER)

  int8_t stage = 0;
  int8_t policy = 0;
  int8_t conflict = 0;
  int8_t exec = 0;
  int8_t oper = 0;
  int8_t reserved = 0;
  int8_t actionType = 0;
  SDB_GET_INT8(pRaw, dataPos, &stage, _OVER)
  SDB_GET_INT8(pRaw, dataPos, &policy, _OVER)
  SDB_GET_INT8(pRaw, dataPos, &conflict, _OVER)
  SDB_GET_INT8(pRaw, dataPos, &exec, _OVER)
  SDB_GET_INT8(pRaw, dataPos, &oper, _OVER)
  SDB_GET_INT8(pRaw, dataPos, &reserved, _OVER)
  pTrans->reloadCancelRequested = (reserved & 1) != 0;
  pTrans->reloadStopRequested = (reserved & 2) != 0;
  pTrans->reloadSafeStopped = (reserved & 4) != 0;
  pTrans->reloadApplyStop = (reserved & 8) != 0;
  pTrans->stage = stage;
  pTrans->policy = policy;
  pTrans->conflict = conflict;
  pTrans->exec = exec;
  pTrans->oper = oper;
  pTrans->postCommitDone = (reserved & TRANS_FLAG_POST_COMMIT_DONE) != 0;
  SDB_GET_INT16(pRaw, dataPos, &pTrans->originRpcType, _OVER)
  SDB_GET_INT64(pRaw, dataPos, &pTrans->createdTime, _OVER)
  SDB_GET_BINARY(pRaw, dataPos, pTrans->dbname, TSDB_TABLE_FNAME_LEN, _OVER)
  SDB_GET_BINARY(pRaw, dataPos, pTrans->stbname, TSDB_TABLE_FNAME_LEN, _OVER)
  SDB_GET_INT32(pRaw, dataPos, &pTrans->actionPos, _OVER)

  if (sver > TRANS_VER1_NUMBER) {
    SDB_GET_INT32(pRaw, dataPos, &prepareActionNum, _OVER)
  }
  SDB_GET_INT32(pRaw, dataPos, &redoActionNum, _OVER)
  SDB_GET_INT32(pRaw, dataPos, &undoActionNum, _OVER)
  SDB_GET_INT32(pRaw, dataPos, &commitActionNum, _OVER)

  pTrans->prepareActions = taosArrayInit(prepareActionNum, sizeof(STransAction));
  pTrans->redoActions = taosArrayInit(redoActionNum, sizeof(STransAction));
  pTrans->undoActions = taosArrayInit(undoActionNum, sizeof(STransAction));
  pTrans->commitActions = taosArrayInit(commitActionNum, sizeof(STransAction));
  if (pTrans->exec == TRN_EXEC_GROUP_PARALLEL) {
    pTrans->redoGroupActions = taosHashInit(16, taosGetDefaultHashFunction(TSDB_DATA_TYPE_INT), false, HASH_ENTRY_LOCK);
    pTrans->groupActionPos = taosHashInit(16, taosGetDefaultHashFunction(TSDB_DATA_TYPE_INT), false, HASH_ENTRY_LOCK);
  }

  if (pTrans->prepareActions == NULL) goto _OVER;
  if (pTrans->redoActions == NULL) goto _OVER;
  if (pTrans->undoActions == NULL) goto _OVER;
  if (pTrans->commitActions == NULL) goto _OVER;

  if (mndTransDecodeAction(pRaw, &dataPos, pTrans->prepareActions, prepareActionNum, sver) < 0) goto _OVER;
  if (pTrans->exec == TRN_EXEC_GROUP_PARALLEL) {
    if (mndTransDecodeActionWithGroup(pRaw, &dataPos, pTrans->redoActions, redoActionNum, pTrans->redoGroupActions,
                                      sver) < 0)
      goto _OVER;
  } else {
    if (mndTransDecodeAction(pRaw, &dataPos, pTrans->redoActions, redoActionNum, sver) < 0) goto _OVER;
  }
  if (mndTransDecodeAction(pRaw, &dataPos, pTrans->undoActions, undoActionNum, sver) < 0) goto _OVER;
  if (mndTransDecodeAction(pRaw, &dataPos, pTrans->commitActions, commitActionNum, sver) < 0) goto _OVER;

  SDB_GET_INT32(pRaw, dataPos, &pTrans->startFunc, _OVER)
  SDB_GET_INT32(pRaw, dataPos, &pTrans->stopFunc, _OVER)
  if (mndTransIsStreamStopCallback(pTrans->stopFunc)) pTrans->stopCbState = TRANS_STOP_CB_PENDING;
  SDB_GET_INT32(pRaw, dataPos, &pTrans->paramLen, _OVER)
  // Fail-closed: an illegal paramLen (negative, or larger than the bytes still available in the
  // raw) must abort the whole trans decode, NOT be silently skipped. Otherwise the object is left
  // in an inconsistent (param == NULL, paramLen == illegal) state that the trans commit/delete
  // callbacks later dereference (e.g. mndTransTestStartFunc formats param with %s) -> null deref.
  if (pTrans->paramLen < 0 || pTrans->paramLen > pRaw->dataLen - dataPos) {
    terrno = TSDB_CODE_SDB_INVALID_DATA_LEN;
    goto _OVER;
  }
  if (pTrans->paramLen > 0) {
    pTrans->param = taosMemoryMalloc(pTrans->paramLen);
    if (pTrans->param == NULL) goto _OVER;
    SDB_GET_BINARY(pRaw, dataPos, pTrans->param, pTrans->paramLen, _OVER);
  }

  SDB_GET_BINARY(pRaw, dataPos, pTrans->opername, TSDB_TRANS_OPER_LEN, _OVER);

  SDB_GET_INT32(pRaw, dataPos, &arbgroupIdNum, _OVER)
  if (arbgroupIdNum > 0) {
    pTrans->arbGroupIds = taosHashInit(16, taosGetDefaultHashFunction(TSDB_DATA_TYPE_INT), false, HASH_ENTRY_LOCK);
    if (pTrans->arbGroupIds == NULL) goto _OVER;
    for (int32_t i = 0; i < arbgroupIdNum; ++i) {
      int32_t arbGroupId = 0;
      SDB_GET_INT32(pRaw, dataPos, &arbGroupId, _OVER)
      if ((terrno = taosHashPut(pTrans->arbGroupIds, &arbGroupId, sizeof(int32_t), NULL, 0)) != 0) goto _OVER;
    }
  }

  int8_t ableKill = 0;
  int32_t killMode = 0;
  if (sver > TRANS_VER1_NUMBER) {
    SDB_GET_INT8(pRaw, dataPos, &ableKill, _OVER)
    SDB_GET_INT32(pRaw, dataPos, &killMode, _OVER)
  }
  pTrans->ableToBeKilled = ableKill;
  pTrans->killMode = (int8_t)killMode;

  if (sver > TRANS_VER2_NUMBER) {
    int32_t groupNum = -1;
    SDB_GET_INT32(pRaw, dataPos, &groupNum, _OVER)
    for (int32_t i = 0; i < groupNum; ++i) {
      int32_t groupId = -1;
      int32_t groupPos = -1;
      SDB_GET_INT32(pRaw, dataPos, &groupId, _OVER)
      SDB_GET_INT32(pRaw, dataPos, &groupPos, _OVER)
      if ((terrno = taosHashPut(pTrans->groupActionPos, &groupId, sizeof(int32_t), &groupPos, sizeof(int32_t))) != 0)
        goto _OVER;
    }
  }

  if (sver >= TRANS_VER_USER_DATA) {
    SDB_GET_INT32(pRaw, dataPos, &pTrans->userDataLen, _OVER)
    // Same fail-closed rule as paramLen: reject the whole trans on a malformed length instead of
    // leaving an inconsistent (userData == NULL, userDataLen == illegal) object for callbacks.
    if (pTrans->userDataLen < 0 || pTrans->userDataLen > pRaw->dataLen - dataPos) {
      terrno = TSDB_CODE_SDB_INVALID_DATA_LEN;
      goto _OVER;
    }
    if (pTrans->userDataLen > 0) {
      pTrans->userData = taosMemoryMalloc(pTrans->userDataLen);
      if (pTrans->userData == NULL) goto _OVER;
      SDB_GET_BINARY(pRaw, dataPos, pTrans->userData, pTrans->userDataLen, _OVER)
    }
  }

  pTrans->groupParallelNum = 0;
  SDB_GET_INT32(pRaw, dataPos, &pTrans->groupParallelNum, _OVER)

  SDB_GET_INT64(pRaw, dataPos, &pTrans->reloadRollbackAt, _OVER)
  SDB_GET_INT64(pRaw, dataPos, &pTrans->reloadSnodeVersion, _OVER)
  SDB_GET_INT64(pRaw, dataPos, &pTrans->reloadDnodeVersion, _OVER)
  SDB_GET_INT32(pRaw, dataPos, &pTrans->reloadBatchAccounted, _OVER)
  SDB_GET_RESERVE(pRaw, dataPos, TRANS_RESERVE_SIZE - 3 * sizeof(int64_t) - sizeof(int32_t), _OVER)
  const char legacyPaddingZero[TRANS_LEGACY_PADDING_MAX] = {0};
  const int32_t tailLen = pRaw->dataLen - dataPos;
  int32_t conflictDbCount = 0;
  if (sver >= TRANS_VER_CONFLICT_DBS) {
    SDB_GET_INT32(pRaw, dataPos, &conflictDbCount, _OVER)
    if (conflictDbCount <= 0 ||
        (int64_t)conflictDbCount * TSDB_DB_FNAME_LEN != pRaw->dataLen - dataPos) {
      terrno = TSDB_CODE_SDB_INVALID_DATA_LEN;
      goto _OVER;
    }
  } else if ((sver == TRANS_VER1_NUMBER || sver == TRANS_VER2_NUMBER) && tailLen > 0 &&
             tailLen <= TRANS_LEGACY_PADDING_MAX &&
             memcmp(pRaw->pData + dataPos, legacyPaddingZero, tailLen) == 0) {
    dataPos += tailLen;
    mDebug("trans:%d, consumed %d bytes of legacy transaction padding", pTrans->id, tailLen);
  } else if (tailLen > 0) {
    if (tailLen != TRANS_LEGACY_CONFLICT_DB_COUNT * TSDB_DB_FNAME_LEN) {
      terrno = TSDB_CODE_SDB_INVALID_DATA_LEN;
      goto _OVER;
    }
    conflictDbCount = TRANS_LEGACY_CONFLICT_DB_COUNT;
  }
  for (int32_t i = 0; i < conflictDbCount; ++i) {
    char dbname[TSDB_DB_FNAME_LEN];
    SDB_GET_BINARY(pRaw, dataPos, dbname, sizeof(dbname), _OVER)
    if (dbname[sizeof(dbname) - 1] != '\0') {
      terrno = TSDB_CODE_INVALID_MSG;
      goto _OVER;
    }
    if (dbname[0] != '\0') {
      terrno = mndTransAddConflictDb(pTrans, dbname);
      if (terrno != TSDB_CODE_SUCCESS) goto _OVER;
    }
  }
  terrno = 0;

_OVER:
  if (terrno != 0 && pTrans != NULL) {
    mError("trans:%d, failed to parse from raw:%p at line:%d dataPos:%d dataLen:%d since %s", pTrans->id, pRaw, lino,
           dataPos, pRaw->dataLen, terrstr());
    mndTransDropDataImpl(pTrans, false);
    taosMemoryFreeClear(pRow);
    return NULL;
  }

  if (pTrans != NULL) {
    mTrace("trans:%d, decode from raw:%p, row:%p", pTrans->id, pRaw, pTrans);
  }
  return pRow;
}

static const char *mndTransStr(ETrnStage stage) {
  switch (stage) {
    case TRN_STAGE_PREPARE:
      return "prepare";
    case TRN_STAGE_REDO_ACTION:
      return "redoAction";
    case TRN_STAGE_ROLLBACK:
      return "rollback";
    case TRN_STAGE_UNDO_ACTION:
      return "undoAction";
    case TRN_STAGE_COMMIT:
      return "commit";
    case TRN_STAGE_COMMIT_ACTION:
      return "commitAction";
    case TRN_STAGE_FINISH:
      return "finished";
    case TRN_STAGE_PRE_FINISH:
      return "pre-finish";
    case TRN_STAGE_POST_COMMIT_ACTION:
      return "postCommitAction";
    default:
      return "invalid";
  }
}

static const char *mndTransTypeStr(ETrnAct actionType) {
  switch (actionType) {
    case TRANS_ACTION_MSG:
      return "msg";
    case TRANS_ACTION_RAW:
      return "sdb";
    default:
      return "invalid";
  }
}

static void mndSetTransLastAction(STrans *pTrans, STransAction *pAction) {
  if (pAction != NULL) {
    if (pAction->errCode != TSDB_CODE_ACTION_IN_PROGRESS) {
      pTrans->lastAction = pAction->id;
      pTrans->lastMsgType = pAction->msgType;
      pTrans->lastEpset = pAction->epSet;
      pTrans->lastErrorNo = pAction->errCode;
    }
  } else {
    pTrans->lastAction = 0;
    pTrans->lastMsgType = 0;
    memset(&pTrans->lastEpset, 0, sizeof(pTrans->lastEpset));
    pTrans->lastErrorNo = 0;
  }
}

static int32_t mndTransGetActionErrCode(SArray *pActions) {
  int32_t numOfActions = taosArrayGetSize(pActions);
  for (int32_t action = 0; action < numOfActions; ++action) {
    STransAction *pAction = taosArrayGet(pActions, action);
    if (pAction->errCode != 0 && pAction->errCode != TSDB_CODE_ACTION_IN_PROGRESS &&
        pAction->errCode != pAction->acceptableCode) {
      return pAction->errCode;
    }
  }

  return 0;
}

static void mndTransTestStartFunc(SMnode *pMnode, void *param, int32_t paramLen) {
  mDebug("test trans start, param:%s, len:%d", (char *)param, paramLen);
}

static void mndTransTestStopFunc(SMnode *pMnode, void *param, int32_t paramLen) {
  mDebug("test trans stop, param:%s, len:%d", (char *)param, paramLen);
}

static TransCbFp mndTransGetCbFp(ETrnFunc ftype) {
  switch (ftype) {
    case TRANS_START_FUNC_TEST:
      return mndTransTestStartFunc;
    case TRANS_STOP_FUNC_TEST:
      return mndTransTestStopFunc;
    case TRANS_START_FUNC_MQ_REB:
      return mndRebCntInc;
    case TRANS_STOP_FUNC_MQ_REB:
      return mndRebCntDec;
    case TRANS_STOP_FUNC_SOD:
      return mndSodTransStop;
    case TRANS_STOP_FUNC_SOD_ROLE_CHECK:
      return mndSodGrantRoleStop;
    case TRANS_STOP_FUNC_STREAM_RECALC:
      return mndStreamRecalcTransStopped;
    case TRANS_STOP_FUNC_STREAM_LIFECYCLE:
      return mndStreamLifecycleTransStopped;
    case TRANS_STOP_FUNC_STREAM_DROP_BATCH:
      return mndStreamDropBatchTransStopped;
    case TRANS_STOP_FUNC_STREAM_CREATE_MARKER:
      return mndStreamCreateMarkerStopped;
    default:
      return NULL;
  }
}

static bool mndTransIsStreamStopCallback(ETrnFunc stopFunc) {
  return stopFunc == TRANS_STOP_FUNC_STREAM_LIFECYCLE || stopFunc == TRANS_STOP_FUNC_STREAM_RECALC ||
         stopFunc == TRANS_STOP_FUNC_STREAM_DROP_BATCH || stopFunc == TRANS_STOP_FUNC_STREAM_CREATE_MARKER;
}

static bool mndTransIsOnlineReload(const STrans *pTrans) {
  return pTrans->policy == TRN_POLICY_ROLLBACK &&
         (pTrans->originRpcType == TDMT_MND_RELOAD_STREAM || pTrans->originRpcType == TDMT_MND_RELOAD_STREAM_STEP);
}

static bool mndTransIsReload(const STrans *trans) {
  return trans->originRpcType == TDMT_MND_RELOAD_STREAM || trans->originRpcType == TDMT_MND_RELOAD_STREAM_STEP;
}

static bool mndTransCanCancelReload(const STrans *trans) {
  return (mndTransIsOnlineReload(trans) || trans->conflict == TRN_CONFLICT_RELOAD_BATCH) &&
         trans->stage <= TRN_STAGE_REDO_ACTION;
}

static void mndTransApplyReloadProgress(STrans *live, STrans *applied) {
  if (mndTransIsReload(applied)) {
    if (applied->reloadCancelRequested) atomic_store_8(&live->reloadCancelRequested, 1);
    if (applied->reloadStopRequested) atomic_store_8(&live->reloadStopRequested, 1);
    if (applied->reloadSafeStopped) atomic_store_8(&live->reloadSafeStopped, 1);
    if (applied->reloadRollbackAt) atomic_store_64(&live->reloadRollbackAt, applied->reloadRollbackAt);
  }
  if (mndTransIsOnlineReload(applied)) {
    // The final undo action starts the restored original plan. Earlier undo steps must prevent a late
    // candidate START even when the negative drain receipt has already advanced the transaction cursor.
    live->appliedReloadStartBlocked = atomic_load_8(&live->reloadStopRequested) ||
        applied->stage == TRN_STAGE_ROLLBACK ||
        (applied->stage == TRN_STAGE_UNDO_ACTION &&
         (int64_t)applied->actionPos + 1 < (int64_t)taosArrayGetSize(applied->undoActions));
  }
  if (applied->conflict == TRN_CONFLICT_RELOAD_BATCH) {
    live->appliedReloadStep = applied->stage <= TRN_STAGE_REDO_ACTION ? applied->actionPos : INT32_MAX;
    live->reloadBatchAccounted = applied->reloadBatchAccounted;
  } else if (applied->originRpcType == TDMT_MND_RELOAD_STREAM_STEP && mndTransIsOnlineReload(applied) &&
             applied->stage == TRN_STAGE_UNDO_ACTION && applied->actionPos == taosArrayGetSize(applied->undoActions)) {
    int32_t error = mndTransGetActionErrCode(applied->redoActions);
    atomic_store_32(&live->appliedReloadUndoError, error ? error : TSDB_CODE_MND_TRANS_UNKNOW_ERROR);
  }
}

static void mndTransPublishStreamBeforeRsp(SSdb *pSdb, STrans *pTrans) {
  TransCbFp fp = NULL;
  void     *param = NULL;
  int32_t   paramLen = 0;
  bool      claimed = false;

  sdbWriteLock(pSdb, SDB_TRANS);
  if (mndTransIsStreamStopCallback(pTrans->stopFunc) && pTrans->stopCbState == TRANS_STOP_CB_PENDING) {
    fp = mndTransGetCbFp(pTrans->stopFunc);
    param = pTrans->param;
    paramLen = pTrans->paramLen;
    pTrans->stopCbState = TRANS_STOP_CB_RUNNING;
    claimed = true;
  }
  sdbUnLock(pSdb, SDB_TRANS);

  if (fp != NULL) (*fp)(pSdb->pMnode, param, paramLen);

  if (claimed) {
    sdbWriteLock(pSdb, SDB_TRANS);
    pTrans->stopCbState = TRANS_STOP_CB_DONE;
    pTrans->stopFunc = 0;
    sdbUnLock(pSdb, SDB_TRANS);
  }
}

static int32_t mndTransActionInsert(SSdb *pSdb, STrans *pTrans) {
  mDebug("trans:%d, perform insert action, row:%p stage:%s, callfunc:1, startFunc:%d", pTrans->id, pTrans,
        mndTransStr(pTrans->stage), pTrans->startFunc);

  (void)taosThreadMutexInit(&pTrans->mutex, NULL);
  TAOS_CHECK_RETURN(mndTransCheckXnodeLogs(pTrans));

  // A delayed handoff wakeup cannot recreate a finished transaction.
  if (pTrans->originRpcType == TDMT_MND_STREAM_HANDOFF) return TSDB_CODE_SDB_OBJ_NOT_THERE;
  mndTransApplyReloadProgress(pTrans, pTrans);

  if (pTrans->startFunc > 0) {
    TransCbFp fp = mndTransGetCbFp(pTrans->startFunc);
    if (fp) {
      (*fp)(pSdb->pMnode, pTrans->param, pTrans->paramLen);
    }
    // pTrans->startFunc = 0;
  }

  if (pTrans->stage == TRN_STAGE_COMMIT) {
    pTrans->stage = TRN_STAGE_COMMIT_ACTION;
    mInfo("trans:%d, stage from commit to commitAction since perform update action", pTrans->id);
  }

  if (pTrans->stage == TRN_STAGE_ROLLBACK) {
    pTrans->stage = TRN_STAGE_UNDO_ACTION;
    mInfo("trans:%d, stage from rollback to undoAction since perform update action", pTrans->id);
  }

  if (pTrans->stage == TRN_STAGE_PRE_FINISH) {
    pTrans->stage = TRN_STAGE_FINISH;
    mInfo("trans:%d, stage from pre-finish to finished since perform update action", pTrans->id);
  }

  return 0;
}

static void mndTransDropDataImpl(STrans *pTrans, bool destroyMutex) {
  if (pTrans->prepareActions != NULL) {
    mndTransDropActions(pTrans->prepareActions);
    pTrans->prepareActions = NULL;
  }
  if (pTrans->redoActions != NULL) {
    mndTransDropActions(pTrans->redoActions);
    pTrans->redoActions = NULL;
  }
  if (pTrans->undoActions != NULL) {
    mndTransDropActions(pTrans->undoActions);
    pTrans->undoActions = NULL;
  }
  if (pTrans->commitActions != NULL) {
    mndTransDropActions(pTrans->commitActions);
    pTrans->commitActions = NULL;
  }
  if (pTrans->redoGroupActions != NULL) {
    void *pIter = taosHashIterate(pTrans->redoGroupActions, NULL);
    while (pIter) {
      SArray **redoActions = pIter;
      taosArrayDestroy(*redoActions);
      pIter = taosHashIterate(pTrans->redoGroupActions, pIter);
    }

    taosHashCleanup(pTrans->redoGroupActions);
    pTrans->redoGroupActions = NULL;
  }
  if (pTrans->groupActionPos != NULL) {
    taosHashCleanup(pTrans->groupActionPos);
    pTrans->groupActionPos = NULL;
  }
  if (pTrans->arbGroupIds != NULL) {
    taosHashCleanup(pTrans->arbGroupIds);
  }
  if (pTrans->pRpcArray != NULL) {
    taosArrayDestroy(pTrans->pRpcArray);
    pTrans->pRpcArray = NULL;
  }
  if (pTrans->rpcRsp != NULL) {
    taosMemoryFree(pTrans->rpcRsp);
    pTrans->rpcRsp = NULL;
    pTrans->rpcRspLen = 0;
  }
  if (pTrans->errRsp != NULL) {
    taosMemoryFree(pTrans->errRsp);
    pTrans->errRsp = NULL;
    pTrans->errRspLen = 0;
    pTrans->errRspCode = 0;
  }
  if (pTrans->param != NULL) {
    taosMemoryFree(pTrans->param);
    pTrans->param = NULL;
    pTrans->paramLen = 0;
  }
  if (pTrans->userData != NULL) {
    taosMemoryFree(pTrans->userData);
    pTrans->userData = NULL;
    pTrans->userDataLen = 0;
  }
  taosArrayDestroy(pTrans->pConflictDbs);
  pTrans->pConflictDbs = NULL;
  if (destroyMutex) (void)taosThreadMutexDestroy(&pTrans->mutex);
}

void mndTransDropData(STrans *pTrans) {
  mndTransDropDataImpl(pTrans, true);
}

void mndTransFreeDecoded(SSdbRow *pRow) {
  if (pRow == NULL) return;
  // Decoding does not initialize the runtime mutex or execute SDB callbacks.
  mndTransDropDataImpl(sdbGetRowObj(pRow), false);
  taosMemoryFree(pRow);
}

static int32_t mndTransDelete(SSdb *pSdb, STrans *pTrans, bool callFunc) {
  mDebug("trans:%d, perform delete action, row:%p stage:%s callfunc:%d, stopFunc:%d", pTrans->id, pTrans,
        mndTransStr(pTrans->stage), callFunc, pTrans->stopFunc);

  if (pTrans->stopFunc > 0 && callFunc && !mndTransIsStreamStopCallback(pTrans->stopFunc)) {
    TransCbFp fp = mndTransGetCbFp(pTrans->stopFunc);
    if (fp) {
      (*fp)(pSdb->pMnode, pTrans->param, pTrans->paramLen);
    }
    // pTrans->stopFunc = 0;
  }

  mndTransDropData(pTrans);
  return 0;
}

// [Security fix for finding item 268] The new array is decoded from an untrusted raw (a
// replicated trans), so it is not guaranteed to be at least as long as the stored one: the
// old code walked the OLD array and dereferenced taosArrayGet(pNewArray, i) unchecked,
// which is a NULL dereference for any replicated trans carrying fewer actions than the
// trans already in sdb. Walk only the common prefix instead; a size mismatch is not
// expected in the legitimate flow (both arrays are encoded from the same trans), so log it.
static void mndTransUpdateActions(SArray *pOldArray, SArray *pNewArray) {
  int32_t oldNum = (int32_t)taosArrayGetSize(pOldArray);
  int32_t newNum = (int32_t)taosArrayGetSize(pNewArray);

  if (oldNum != newNum) {
    mWarn("trans action array size mismatch while updating, old:%d new:%d, only the first %d actions are updated",
          oldNum, newNum, TMIN(oldNum, newNum));
  }

  for (int32_t i = 0; i < TMIN(oldNum, newNum); ++i) {
    STransAction *pOldAction = taosArrayGet(pOldArray, i);
    STransAction *pNewAction = taosArrayGet(pNewArray, i);
    if (pOldAction == NULL || pNewAction == NULL) break;
    pOldAction->rawWritten = pNewAction->rawWritten;
    pOldAction->msgSent = pNewAction->msgSent;
    pOldAction->msgReceived = pNewAction->msgReceived;
    pOldAction->errCode = pNewAction->errCode;
    if (pOldAction->msgType == TDMT_MND_RELOAD_STREAM_STEP) mndCopyReloadStepResult(pOldAction, pNewAction);
  }
}

static int32_t mndTransActionUpdate(SSdb *pSdb, STrans *pOld, STrans *pNew) {
  mDebug("trans:%d, perform update action, old row:%p stage:%s create:%" PRId64 ", new row:%p stage:%s create:%" PRId64,
        pOld->id, pOld, mndTransStr(pOld->stage), pOld->createdTime, pNew, mndTransStr(pNew->stage), pNew->createdTime);

  if (pOld->createdTime != pNew->createdTime) {
    mError("trans:%d, failed to perform update action since createTime does not match, old row:%p stage:%s create:%" PRId64
           ", new row:%p stage:%s create:%" PRId64,
           pOld->id, pOld, mndTransStr(pOld->stage), pOld->createdTime, pNew, mndTransStr(pNew->stage),
           pNew->createdTime);
    // only occured while sync timeout
    TAOS_RETURN(TSDB_CODE_MND_TRANS_SYNC_TIMEOUT);
  }

  if (pNew->originRpcType == TDMT_MND_STREAM_HANDOFF) {
    // Control records carry only the transaction identity. They never replace its action cursor.
    if (pNew->reloadApplyStop) {
      if (!mndCanStopReloadRecovery(pOld) || !atomic_load_8(&pOld->reloadStopRequested))
        return TSDB_CODE_MND_TRANS_INVALID_STAGE;
      return mndApplyReloadRecoveryStop(pSdb->pMnode, pOld);
    }
    if (pNew->reloadStopRequested) {
      TAOS_CHECK_RETURN(mndCheckReloadRecoveryStop(pSdb->pMnode, pOld));
      atomic_store_8(&pOld->reloadStopRequested, 1);
      pOld->appliedReloadStartBlocked = true;
      return 0;
    }
    if (!pNew->reloadCancelRequested) return mndTransIsOnlineReload(pOld) ? 0 : TSDB_CODE_INVALID_MSG;
    if (!mndTransIsReload(pOld) || pOld->stage >= TRN_STAGE_COMMIT_ACTION)
      return TSDB_CODE_MND_TRANS_INVALID_STAGE;
    if (!atomic_load_8(&pOld->reloadCancelRequested)) {
      atomic_store_64(&pOld->reloadRollbackAt, pNew->reloadRollbackAt);
      atomic_store_8(&pOld->reloadCancelRequested, 1);
    }
    return 0;
  }

  // A later commit proposal cannot overtake a cancellation already applied by Raft.
  if (mndTransIsOnlineReload(pOld) && pNew->stage == TRN_STAGE_COMMIT &&
      atomic_load_8(&pOld->reloadCancelRequested)) {
    int32_t count = taosArrayGetSize(pNew->redoActions);
    STransAction *action = count ? taosArrayGet(pNew->redoActions, count - 1) : NULL;
    if (action) action->errCode = TSDB_CODE_STREAM_EXEC_CANCELLED;
    pNew->stage = TRN_STAGE_ROLLBACK;
    pNew->actionPos = 0;
  }
  if (atomic_load_8(&pOld->reloadStopRequested) && !atomic_load_8(&pNew->reloadSafeStopped) &&
      pNew->stage == TRN_STAGE_UNDO_ACTION && pNew->actionPos == taosArrayGetSize(pNew->undoActions))
    return TSDB_CODE_MND_TRANS_CONFLICT;

  bool waitsForVnodeCommit = mndTransWaitsForVnodeCommit(pOld);
  if (pNew->stage == TRN_STAGE_PRE_FINISH && waitsForVnodeCommit && !pNew->postCommitDone &&
      (pOld->stage == TRN_STAGE_COMMIT_ACTION || pOld->stage == TRN_STAGE_POST_COMMIT_ACTION)) {
    mError("trans:%d cannot publish catalog before vnode commit", pOld->id);
    TAOS_RETURN(TSDB_CODE_MND_TRANS_INVALID_STAGE);
  }
  if (pNew->stage == TRN_STAGE_PRE_FINISH &&
      ((waitsForVnodeCommit && pNew->postCommitDone && pOld->stage != TRN_STAGE_FINISH) ||
       (!waitsForVnodeCommit && pOld->stage == TRN_STAGE_COMMIT_ACTION && mndTransHasPostCommitActions(pOld)))) {
    int32_t code = mndTransExecuteCommitActions(pSdb->pMnode, pOld, false, true);
    if (code != TSDB_CODE_SUCCESS) {
      mError("trans:%d cannot finish before applying local commit records, code:%s", pOld->id, tstrerror(code));
      TAOS_RETURN(code);
    }
  }

  mndTransApplyReloadProgress(pOld, pNew);
  mndTransUpdateActions(pOld->prepareActions, pNew->prepareActions);
  mndTransUpdateActions(pOld->redoActions, pNew->redoActions);
  mndTransUpdateActions(pOld->undoActions, pNew->undoActions);
  mndTransUpdateActions(pOld->commitActions, pNew->commitActions);
  pOld->postCommitDone = pNew->postCommitDone;
  pOld->stage = pNew->stage;
  pOld->actionPos = pNew->actionPos;
  TSWAP(pOld->userData, pNew->userData);
  TSWAP(pOld->userDataLen, pNew->userDataLen);

  void *pIter = taosHashIterate(pNew->groupActionPos, NULL);
  while (pIter != NULL) {
    int32_t newActionPos = *(int32_t *)pIter;

    size_t   keylen = 0;
    int32_t *groupId = taosHashGetKey(pIter, &keylen);

    int32_t *oldActionPos = taosHashGet(pOld->groupActionPos, groupId, sizeof(int32_t));
    if (oldActionPos != NULL) {
      *oldActionPos = newActionPos;
    } else
      taosHashPut(pOld->groupActionPos, groupId, sizeof(int32_t), &newActionPos, sizeof(int32_t));

    pIter = taosHashIterate(pNew->groupActionPos, pIter);
  }

  if (pOld->stage == TRN_STAGE_COMMIT) {
    pOld->stage = TRN_STAGE_COMMIT_ACTION;
    mInfo("trans:%d, stage from commit to commitAction since perform update action", pNew->id);
  }

  if (pOld->stage == TRN_STAGE_ROLLBACK) {
    pOld->stage = TRN_STAGE_UNDO_ACTION;
    mInfo("trans:%d, stage from rollback to undoAction since perform update action", pNew->id);
  }

  if (pOld->stage == TRN_STAGE_PRE_FINISH) {
    pOld->stage = TRN_STAGE_FINISH;
    mInfo("trans:%d, stage from pre-finish to finished since perform update action", pNew->id);
  }

  return 0;
}

STrans *mndAcquireTrans(SMnode *pMnode, int32_t transId) {
  STrans *pTrans = sdbAcquire(pMnode->pSdb, SDB_TRANS, &transId);
  if (pTrans == NULL) {
    terrno = TSDB_CODE_MND_TRANS_NOT_EXIST;
  }
  return pTrans;
}

void mndReleaseTrans(SMnode *pMnode, STrans *pTrans) {
  SSdb *pSdb = pMnode->pSdb;
  if (pTrans != NULL) mDebug("vgId:1, trans:%d, release transaction", pTrans->id);
  sdbRelease(pSdb, pTrans);
}

// NOTE: mndTransCreate, and everything that follows it (mndTransPrepare, mndTransCheckConflict, ...), MUST be
// called on the mnode write thread only.
// The trans id is derived from sdbMaxId/tsMaxTransId without any serialization, and sync allows only one
// proposal waiting for confirm at a time. Creating or preparing a trans from any other thread (a private
// thread, a read/query thread, a timer thread, ...) can allocate a duplicated trans id and race with the write
// thread, resulting in errors such as "cannot be proposed since trans:xxx already waiting for confirm",
// "Last Transaction not finished" and "Sync timeout While execute transaction".
// If you are not on the write thread, post a message (e.g. TDMT_MND_CLS_APPLY) to the mnode write queue and
// create the trans in its handler.
STrans *mndTransCreate(SMnode *pMnode, ETrnPolicy policy, ETrnConflct conflict, const SRpcMsg *pReq,
                       const char *opername) {
  if (!mndWriteContextActive() && mndTransIsLegacyXnodeName(opername)) {
    mError("cannot allocate transaction for %s outside mnode-write", opername);
    terrno = TSDB_CODE_INTERNAL_ERROR;
    return NULL;
  }
  STrans *pTrans = taosMemoryCalloc(1, sizeof(STrans));
  if (pTrans == NULL) {
    terrno = TSDB_CODE_OUT_OF_MEMORY;
    mError("failed to create transaction since %s", terrstr());
    return NULL;
  }

  if (opername != NULL) {
    tstrncpy(pTrans->opername, opername, TSDB_TRANS_OPER_LEN);
  }

  int32_t sdbMaxId = sdbGetMaxId(pMnode->pSdb, SDB_TRANS);
  sdbReadLock(pMnode->pSdb, SDB_TRANS);
  pTrans->id = TMAX(sdbMaxId, tsMaxTransId + 1);
  sdbUnLock(pMnode->pSdb, SDB_TRANS);
  pTrans->stage = TRN_STAGE_PREPARE;
  pTrans->policy = policy;
  pTrans->conflict = conflict;
  pTrans->exec = TRN_EXEC_PARALLEL;
  pTrans->stopCbState = TRANS_STOP_CB_PENDING;
  pTrans->ableToBeKilled = false;
  pTrans->createdTime = taosGetTimestampMs();
  pTrans->prepareActions = taosArrayInit(TRANS_ARRAY_SIZE, sizeof(STransAction));
  pTrans->redoActions = taosArrayInit(TRANS_ARRAY_SIZE, sizeof(STransAction));
  pTrans->undoActions = taosArrayInit(TRANS_ARRAY_SIZE, sizeof(STransAction));
  pTrans->commitActions = taosArrayInit(TRANS_ARRAY_SIZE, sizeof(STransAction));
  pTrans->redoGroupActions = taosHashInit(16, taosGetDefaultHashFunction(TSDB_DATA_TYPE_INT), false, HASH_ENTRY_LOCK);
  pTrans->groupActionPos = taosHashInit(16, taosGetDefaultHashFunction(TSDB_DATA_TYPE_INT), false, HASH_ENTRY_LOCK);
  pTrans->arbGroupIds = taosHashInit(16, taosGetDefaultHashFunction(TSDB_DATA_TYPE_INT), false, HASH_ENTRY_LOCK);
  pTrans->pRpcArray = taosArrayInit(1, sizeof(SRpcHandleInfo));
  pTrans->mTraceId = pReq ? TRACE_GET_ROOTID(&pReq->info.traceId) : tGenIdPI64();
  taosInitRWLatch(&pTrans->lockRpcArray);
  (void)taosThreadMutexInit(&pTrans->mutex, NULL);

  if (pTrans->redoActions == NULL || pTrans->undoActions == NULL || pTrans->commitActions == NULL ||
      pTrans->pRpcArray == NULL) {
    terrno = TSDB_CODE_OUT_OF_MEMORY;
    mError("failed to create transaction since %s", terrstr());
    mndTransDrop(pTrans);
    return NULL;
  }

  if (pReq != NULL) {
    if (taosArrayPush(pTrans->pRpcArray, &pReq->info) == NULL) {
      terrno = TSDB_CODE_OUT_OF_MEMORY;
      mndTransDrop(pTrans);
      return NULL;
    }
    pTrans->originRpcType = pReq->msgType;
  }

  mInfo("trans:%d, create transaction:%s, origin:%s", pTrans->id, pTrans->opername, opername);

  const char *keyOpCategory = mndKeyOpLookupCategory(pTrans->opername);
  if (keyOpCategory != NULL) {
    mInfo(KEYOP_TAG_FMT "trans:%d, category:%s, opername:%s", keyOpCategory, KEYOP_PHASE_START, pTrans->id,
          keyOpCategory, pTrans->opername);
  }

  mTrace("trans:%d, local object is created, data:%p", pTrans->id, pTrans);
  return pTrans;
}

static void mndTransDropActions(SArray *pArray) {
  int32_t size = taosArrayGetSize(pArray);
  for (int32_t i = 0; i < size; ++i) {
    STransAction *pAction = taosArrayGet(pArray, i);
    if (pAction->actionType == TRANS_ACTION_RAW) {
      taosMemoryFreeClear(pAction->pRaw);
    } else if (pAction->actionType == TRANS_ACTION_MSG) {
      taosMemoryFreeClear(pAction->pCont);
    } else {
      // nothing
    }
  }

  taosArrayDestroy(pArray);
}

void mndTransDrop(STrans *pTrans) {
  if (pTrans != NULL) {
    mndTransDropData(pTrans);
    mTrace("trans:%d, local object is freed, data:%p", pTrans->id, pTrans);
    taosMemoryFreeClear(pTrans);
  }
}

static int32_t mndTransAppendAction(SArray *pArray, STransAction *pAction) {
  pAction->id = taosArrayGetSize(pArray);

  void *ptr = taosArrayPush(pArray, pAction);
  if (ptr == NULL) {
    TAOS_RETURN(terrno);
  }

  return 0;
}

static int32_t mndTransAddActionToGroup(STrans *pTrans, STransAction *pAction) {
  if (pTrans->exec != TRN_EXEC_GROUP_PARALLEL) return 0;

  SArray **redoAction = taosHashGet(pTrans->redoGroupActions, &pAction->groupId, sizeof(int32_t));
  if (redoAction == NULL) {
    SArray *array = taosArrayInit(4, sizeof(STransAction *));
    if (array != NULL) {
      if (taosHashPut(pTrans->redoGroupActions, &pAction->groupId, sizeof(int32_t), &array, sizeof(SArray *)) < 0) {
        mInfo("failed put action into redo group actions");
        return TSDB_CODE_INTERNAL_ERROR;
      }
      redoAction = taosHashGet(pTrans->redoGroupActions, &pAction->groupId, sizeof(int32_t));
    }
  }
  if (redoAction != NULL) {
    mDebug("trans:%d, append action into group %d, msgType:%s", pTrans->id, pAction->groupId,
          TMSG_INFO(pAction->msgType));
    void *ptr = taosArrayPush(*redoAction, &pAction);
    if (ptr == NULL) {
      TAOS_RETURN(terrno);
    }
  }

  int32_t *actionPos = taosHashGet(pTrans->groupActionPos, &pAction->groupId, sizeof(int32_t));
  if (actionPos == NULL) {
    int32_t pos = 0;
    if (taosHashPut(pTrans->groupActionPos, &pAction->groupId, sizeof(int32_t), &pos, sizeof(int32_t)) < 0) {
      mInfo("failed put action into group action pos");
      return TSDB_CODE_INTERNAL_ERROR;
    }
  }

  return 0;
}

int32_t mndTransAppendRedolog(STrans *pTrans, SSdbRaw *pRaw) {
  STransAction action = {
      .stage = TRN_STAGE_REDO_ACTION, .actionType = TRANS_ACTION_RAW, .pRaw = pRaw, .mTraceId = pTrans->mTraceId};
  if (pTrans->exec == TRN_EXEC_GROUP_PARALLEL && action.groupId == 0) return TSDB_CODE_INTERNAL_ERROR;
  return mndTransAppendAction(pTrans->redoActions, &action);
}

int32_t mndTransAppendGroupRedolog(STrans *pTrans, SSdbRaw *pRaw, int32_t groupId) {
  STransAction action = {.stage = TRN_STAGE_REDO_ACTION,
                         .actionType = TRANS_ACTION_RAW,
                         .pRaw = pRaw,
                         .mTraceId = pTrans->mTraceId,
                         .groupId = groupId};
  if (pTrans->exec == TRN_EXEC_GROUP_PARALLEL && action.groupId == 0) {
    mError("trans:%d, groupid cannot be 0 in TRN_EXEC_GROUP_PARALLEL", pTrans->id);
    return TSDB_CODE_INTERNAL_ERROR;
  }
  if (groupId > 0) TAOS_CHECK_RETURN(mndTransAddActionToGroup(pTrans, &action));
  return mndTransAppendAction(pTrans->redoActions, &action);
}

int32_t mndTransAppendNullLog(STrans *pTrans) {
  STransAction action = {.stage = TRN_STAGE_REDO_ACTION, .actionType = TRANS_ACTION_NULL};
  if (pTrans->exec == TRN_EXEC_GROUP_PARALLEL && action.groupId == 0) {
    mError("trans:%d, groupid cannot be 0 in TRN_EXEC_GROUP_PARALLEL", pTrans->id);
    return TSDB_CODE_INTERNAL_ERROR;
  }
  return mndTransAppendAction(pTrans->redoActions, &action);
}

int32_t mndTransAppendGroupNullLog(STrans *pTrans, int32_t groupId) {
  STransAction action = {.stage = TRN_STAGE_REDO_ACTION, .actionType = TRANS_ACTION_NULL, .groupId = groupId};
  if (pTrans->exec == TRN_EXEC_GROUP_PARALLEL && action.groupId == 0) {
    mError("trans:%d, groupid cannot be 0 in TRN_EXEC_GROUP_PARALLEL", pTrans->id);
    return TSDB_CODE_INTERNAL_ERROR;
  }
  if (groupId > 0) TAOS_CHECK_RETURN(mndTransAddActionToGroup(pTrans, &action));
  return mndTransAppendAction(pTrans->redoActions, &action);
}

int32_t mndTransAppendUndolog(STrans *pTrans, SSdbRaw *pRaw) {
  STransAction action = {.stage = TRN_STAGE_UNDO_ACTION, .actionType = TRANS_ACTION_RAW, .pRaw = pRaw};
  return mndTransAppendAction(pTrans->undoActions, &action);
}

int32_t mndTransAppendCommitlog(STrans *pTrans, SSdbRaw *pRaw) {
  STransAction action = {.stage = TRN_STAGE_COMMIT_ACTION, .actionType = TRANS_ACTION_RAW, .pRaw = pRaw};
  return mndTransAppendAction(pTrans->commitActions, &action);
}

int32_t mndTransAppendCommitAction(STrans *pTrans, STransAction *pAction) {
  pAction->stage = TRN_STAGE_POST_COMMIT_ACTION;
  pAction->actionType = TRANS_ACTION_MSG;
  pAction->mTraceId = pTrans->mTraceId;
  return mndTransAppendAction(pTrans->commitActions, pAction);
}

int32_t mndTransAppendPrepareLog(STrans *pTrans, SSdbRaw *pRaw) {
  STransAction action = {
      .pRaw = pRaw, .stage = TRN_STAGE_PREPARE, .actionType = TRANS_ACTION_RAW, .mTraceId = pTrans->mTraceId};
  return mndTransAppendAction(pTrans->prepareActions, &action);
}

int32_t mndTransAppendRedoAction(STrans *pTrans, STransAction *pAction) {
  pAction->stage = TRN_STAGE_REDO_ACTION;
  pAction->actionType = TRANS_ACTION_MSG;
  pAction->mTraceId = pTrans->mTraceId;
  if (pTrans->exec == TRN_EXEC_GROUP_PARALLEL && pAction->groupId == 0) {
    mError("trans:%d, groupid cannot be 0 in TRN_EXEC_GROUP_PARALLEL", pTrans->id);
    return TSDB_CODE_INTERNAL_ERROR;
  }
  if (pAction->groupId > 0) TAOS_CHECK_RETURN(mndTransAddActionToGroup(pTrans, pAction));
  return mndTransAppendAction(pTrans->redoActions, pAction);
}

int32_t mndTransAppendUndoAction(STrans *pTrans, STransAction *pAction) {
  pAction->stage = TRN_STAGE_UNDO_ACTION;
  pAction->actionType = TRANS_ACTION_MSG;
  return mndTransAppendAction(pTrans->undoActions, pAction);
}

void mndTransSetRpcRsp(STrans *pTrans, void *pCont, int32_t contLen) {
  pTrans->rpcRsp = pCont;
  pTrans->rpcRspLen = contLen;
}

void mndTransSetCb(STrans *pTrans, ETrnFunc startFunc, ETrnFunc stopFunc, void *param, int32_t paramLen) {
  pTrans->startFunc = startFunc;
  pTrans->stopFunc = stopFunc;
  if (mndTransIsStreamStopCallback(stopFunc)) pTrans->stopCbState = TRANS_STOP_CB_PENDING;
  pTrans->param = param;
  pTrans->paramLen = paramLen;
}

int32_t mndSetRpcInfoForDbTrans(SMnode *pMnode, SRpcMsg *pMsg, EOperType oper, const char *dbname) {
  STrans *pTrans = NULL;
  void   *pIter = NULL;
  int32_t code = -1;

  while (1) {
    pIter = sdbFetch(pMnode->pSdb, SDB_TRANS, pIter, (void **)&pTrans);
    if (pIter == NULL) break;

    if (pTrans->oper == oper) {
      if (taosStrcasecmp(dbname, pTrans->dbname) == 0) {
        mDebug("trans:%d, db:%s oper:%d matched with input", pTrans->id, dbname, oper);
        taosWLockLatch(&pTrans->lockRpcArray);
        if (pTrans->pRpcArray == NULL) {
          pTrans->pRpcArray = taosArrayInit(4, sizeof(SRpcHandleInfo));
        }
        if (pTrans->pRpcArray != NULL && taosArrayPush(pTrans->pRpcArray, &pMsg->info) != NULL) {
          code = 0;
        }
        taosWUnLockLatch(&pTrans->lockRpcArray);

        sdbRelease(pMnode->pSdb, pTrans);
        break;
      }
    }

    sdbRelease(pMnode->pSdb, pTrans);
  }
  return code;
}

void mndTransSetDbName(STrans *pTrans, const char *dbname, const char *stbname) {
  if (dbname != NULL) {
    tstrncpy(pTrans->dbname, dbname, TSDB_DB_FNAME_LEN);
  }
  if (stbname != NULL) {
    tstrncpy(pTrans->stbname, stbname, TSDB_TABLE_FNAME_LEN);
  }
}

static bool mndTransHasConflictDb(const STrans *pTrans, const char *dbname) {
  for (size_t i = 0; i < taosArrayGetSize(pTrans->pConflictDbs); ++i) {
    const char *registered = taosArrayGet(pTrans->pConflictDbs, i);
    if (taosStrcasecmp(dbname, registered) == 0) return true;
  }
  return false;
}

int32_t mndTransAddConflictDb(STrans *pTrans, const char *dbname) {
  if (pTrans == NULL || dbname == NULL || dbname[0] == '\0' || strlen(dbname) >= TSDB_DB_FNAME_LEN) {
    return TSDB_CODE_INVALID_PARA;
  }
  if (mndTransHasConflictDb(pTrans, dbname)) return TSDB_CODE_SUCCESS;

  if (pTrans->pConflictDbs == NULL) {
    pTrans->pConflictDbs = taosArrayInit(TRANS_LEGACY_CONFLICT_DB_COUNT, TSDB_DB_FNAME_LEN);
    if (pTrans->pConflictDbs == NULL) return terrno;
  }
  char name[TSDB_DB_FNAME_LEN] = {0};
  tstrncpy(name, dbname, sizeof(name));
  if (taosArrayPush(pTrans->pConflictDbs, name) == NULL) return terrno;
  mDebug("trans:%d registered conflict database:%s", pTrans->id, name);
  return TSDB_CODE_SUCCESS;
}

void mndTransSetUserData(STrans *pTrans, void* data, int32_t dataLen) {
  if (pTrans->userData != NULL) {
    taosMemoryFree(pTrans->userData);
  }
  pTrans->userData = data;
  pTrans->userDataLen = dataLen;
}

void mndTransAddArbGroupId(STrans *pTrans, int32_t groupId) {
  if (taosHashPut(pTrans->arbGroupIds, &groupId, sizeof(int32_t), NULL, 0) != 0) {
    mError("trans:%d, failed to put groupid into hash, groupId:%d", pTrans->id, groupId);
  }
}

void mndTransSetSerial(STrans *pTrans) {
  mInfo("trans:%d, set Serial", pTrans->id);
  pTrans->exec = TRN_EXEC_SERIAL;
}

void mndTransSetGroupParallel(STrans *pTrans) {
  mInfo("trans:%d, set Group Parallel", pTrans->id);
  pTrans->exec = TRN_EXEC_GROUP_PARALLEL;
}

void mndTransSetGroupParallelNum(STrans *pTrans, int32_t parallelNum) {
  pTrans->groupParallelNum = parallelNum;
  mInfo("trans:%d, set group parallel num:%d", pTrans->id, parallelNum);
}

void mndTransSetParallel(STrans *pTrans) {
  mInfo("trans:%d, set Parallel", pTrans->id);
  pTrans->exec = TRN_EXEC_PARALLEL;
}

void mndTransSetBeKilled(STrans *pTrans, bool ableToBeKilled) { pTrans->ableToBeKilled = ableToBeKilled; }

void mndTransSetKillMode(STrans *pTrans, ETrnKillMode killMode) {
  pTrans->ableToBeKilled = true; 
  pTrans->killMode = killMode; 
}

void mndTransSetChangeless(STrans *pTrans) { pTrans->changeless = true; }

void mndTransSetOper(STrans *pTrans, EOperType oper) { pTrans->oper = oper; }

static int32_t mndTransSync(SMnode *pMnode, STrans *pTrans, bool *pSyncStarted) {
  int32_t  code = 0;
  TAOS_CHECK_RETURN(mndTransRequireWriteContext(pTrans));
  SSdbRaw *pRaw = mndTransEncode(pTrans);
  if (pRaw == NULL) {
    code = TSDB_CODE_MND_RETURN_VALUE_NULL;
    if (terrno != 0) code = terrno;
    mError("trans:%d, failed to encode while sync trans since %s", pTrans->id, tstrerror(code));
    TAOS_RETURN(code);
  }
  TAOS_CHECK_RETURN(sdbSetRawStatus(pRaw, SDB_STATUS_READY));

  mInfo("trans:%d, sync to other mnodes, stage:%s createTime:%" PRId64, pTrans->id, mndTransStr(pTrans->stage),
        pTrans->createdTime);
  if (pSyncStarted != NULL) *pSyncStarted = true;
  code = mndSyncPropose(pMnode, pRaw, pTrans->id);
  if (code != 0) {
    mError("trans:%d, failed to sync, errno:%s code:0x%x createTime:%" PRId64 " saved trans:%d", pTrans->id,
           tstrerror(code), code, pTrans->createdTime, pMnode->syncMgmt.transId);
    sdbFreeRaw(pRaw);
    TAOS_RETURN(code);
  }

  sdbFreeRaw(pRaw);
  mInfo("trans:%d, sync to other mnodes finished, createTime:%" PRId64, pTrans->id, pTrans->createdTime);
  TAOS_RETURN(code);
}

static int32_t mndTransDropDatabaseCount(const STrans *pTrans) {
  if (pTrans->originRpcType != TDMT_MND_DROP_STREAM ||
      pTrans->stopFunc != TRANS_STOP_FUNC_STREAM_DROP_BATCH || pTrans->userData == NULL ||
      pTrans->userDataLen <= 0 || pTrans->userDataLen % (2 * TSDB_DB_FNAME_LEN) != 0) {
    return 0;
  }
  return pTrans->userDataLen / TSDB_DB_FNAME_LEN;
}

static bool mndTransIsImplicitNotify(SMnode *pMnode, const STrans *pTrans) {
  if ((pTrans->originRpcType == TDMT_MND_CREATE_STREAM_NOTIFY_PERSIST ||
       pTrans->originRpcType == TDMT_MND_DROP_STREAM) && mndTransWaitsForVnodeCommit(pTrans)) {
    return true;
  }
  if (pTrans->originRpcType != TDMT_MND_DROP_STREAM || pTrans->stopFunc != TRANS_STOP_FUNC_STREAM_DROP_BATCH) {
    return false;
  }
  sdbReadLock(pMnode->pSdb, SDB_TRANS);
  bool hasDropDatabases = mndTransDropDatabaseCount(pTrans) > 0;
  sdbUnLock(pMnode->pSdb, SDB_TRANS);
  return hasDropDatabases;
}

static bool mndCheckDbConflict(const char *conflict, const STrans *pTrans) {
  if (conflict[0] == 0) return false;
  if (taosStrcasecmp(conflict, pTrans->dbname) == 0 || mndTransHasConflictDb(pTrans, conflict)) {
    return true;
  }
  int32_t numOfDbs = mndTransDropDatabaseCount(pTrans);
  if (numOfDbs == 0) return false;
  const char (*names)[TSDB_DB_FNAME_LEN] = pTrans->userData;
  for (int32_t db = 0; db < numOfDbs; ++db) {
    if (taosStrncasecmp(conflict, names[db], TSDB_DB_FNAME_LEN) == 0) return true;
  }
  return false;
}

static bool mndTransDbNamesConflict(const STrans *pNew, const STrans *pTrans) {
  if (mndCheckDbConflict(pNew->dbname, pTrans)) {
    return true;
  }
  for (size_t i = 0; i < taosArrayGetSize(pNew->pConflictDbs); ++i) {
    const char *dbname = taosArrayGet(pNew->pConflictDbs, i);
    if (mndCheckDbConflict(dbname, pTrans)) return true;
  }
  const char (*names)[TSDB_DB_FNAME_LEN] = pNew->userData;
  int32_t numOfDbs = mndTransDropDatabaseCount(pNew);
  for (int32_t db = 0; db < numOfDbs; ++db) {
    if (names[db][TSDB_DB_FNAME_LEN - 1] == 0 && mndCheckDbConflict(names[db], pTrans)) return true;
  }
  return false;
}

static bool mndTransDbConflict(SSdb *pSdb, const STrans *pNew, const STrans *pTrans) {
  sdbReadLock(pSdb, SDB_TRANS);
  bool conflict = mndTransDbNamesConflict(pNew, pTrans);
  sdbUnLock(pSdb, SDB_TRANS);
  return conflict;
}

static bool mndCheckStbConflict(const char *conflict, STrans *pTrans) {
  if (conflict[0] == 0) return false;
  if (taosStrcasecmp(conflict, pTrans->stbname) == 0) return true;
  return false;
}

static void mndTransLogConflict(STrans *pNew, STrans *pTrans, bool conflict, bool *globalConflict) {
  if (conflict) {
    mError("trans:%d, opername:%s db:%s stb:%s type:%d, cannot execute since conflict with trans:%d, opername:%s db:%s "
      "stb:%s type:%d", 
      pNew->id, pNew->opername, pNew->dbname, pNew->stbname, pNew->conflict, pTrans->id, pTrans->opername, 
      pTrans->dbname, pTrans->stbname, pTrans->conflict);
    *globalConflict = true;
  } else {
    mInfo("trans:%d, opername:%s db:%s stb:%s type:%d, not conflict with trans:%d, opername:%s db:%s stb:%s type:%d", 
      pNew->id, pNew->opername, pNew->dbname, pNew->stbname, pNew->conflict, pTrans->id, pTrans->opername, 
      pTrans->dbname, pTrans->stbname, pTrans->conflict);
  }
}

static bool mndCheckTransConflict(SMnode *pMnode, STrans *pNew) {
  STrans *pTrans = NULL;
  void   *pIter = NULL;
  bool    conflict = false;

  if (pNew->conflict == TRN_CONFLICT_NOTHING) return conflict;

  int32_t size = sdbGetSize(pMnode->pSdb, SDB_TRANS);
  mDebug("trans:%d, trans hash size %d", pNew->id, size);

  while (1) {
    pIter = sdbFetch(pMnode->pSdb, SDB_TRANS, pIter, (void **)&pTrans);
    if (pIter == NULL) break;

    if (pNew->conflict == TRN_CONFLICT_GLOBAL) conflict = true;

    if (pNew->conflict == TRN_CONFLICT_RELOAD_BATCH) {
      if (pTrans->conflict == TRN_CONFLICT_GLOBAL) conflict = true;
      if (pTrans->conflict == TRN_CONFLICT_RELOAD_BATCH) {
        mndTransLogConflict(pNew, pTrans, mndCheckDbConflict(pNew->dbname, pTrans), &conflict);
      }
    }

    if (pNew->conflict == TRN_CONFLICT_XNODE_RDB && pTrans->conflict == TRN_CONFLICT_XNODE_RDB) {
      conflict = true;
    }

    if (pNew->conflict == TRN_CONFLICT_DB) {
      if (pTrans->conflict == TRN_CONFLICT_GLOBAL) conflict = true;
      if (pTrans->conflict == TRN_CONFLICT_DB || pTrans->conflict == TRN_CONFLICT_DB_INSIDE) {
        mndTransLogConflict(pNew, pTrans, mndTransDbConflict(pMnode->pSdb, pNew, pTrans), &conflict);
        mndTransLogConflict(pNew, pTrans, mndCheckStbConflict(pNew->stbname, pTrans), &conflict);
      }
    }

    if (pNew->conflict == TRN_CONFLICT_DB_INSIDE) {
      if (pTrans->conflict == TRN_CONFLICT_GLOBAL) conflict = true;
      if (pTrans->conflict == TRN_CONFLICT_DB) {
        mndTransLogConflict(pNew, pTrans, mndTransDbConflict(pMnode->pSdb, pNew, pTrans), &conflict);
        mndTransLogConflict(pNew, pTrans, mndCheckStbConflict(pNew->stbname, pTrans), &conflict);
      }
      if (pTrans->conflict == TRN_CONFLICT_DB_INSIDE) {
        mndTransLogConflict(pNew, pTrans, mndCheckStbConflict(pNew->stbname, pTrans), &conflict);  // for stb
      }
    }

    if (pNew->conflict == TRN_CONFLICT_ARBGROUP) {
      if (pTrans->conflict == TRN_CONFLICT_GLOBAL) conflict = true;
      if (pTrans->conflict == TRN_CONFLICT_ARBGROUP) {
        void *pGidIter = taosHashIterate(pNew->arbGroupIds, NULL);
        while (pGidIter != NULL) {
          int32_t groupId = *(int32_t *)pGidIter;
          if (taosHashGet(pTrans->arbGroupIds, &groupId, sizeof(int32_t)) != NULL) {
            taosHashCancelIterate(pNew->arbGroupIds, pGidIter);
            mndTransLogConflict(pNew, pTrans, true, &conflict);
            break;
          } else {
            mndTransLogConflict(pNew, pTrans, false, &conflict);
          }
          pGidIter = taosHashIterate(pNew->arbGroupIds, pGidIter);
        }
      }
    }

    if (pNew->conflict == TRN_CONFLICT_TSMA) {
      if (pTrans->conflict == TRN_CONFLICT_GLOBAL || pTrans->conflict == TRN_CONFLICT_TSMA) {
        mndTransLogConflict(pNew, pTrans, true, &conflict);
      } else {
        mndTransLogConflict(pNew, pTrans, false, &conflict);
      }
    }

    if (pNew->conflict == TRN_CONFLICT_EXT_SOURCE) {
      if (pTrans->conflict == TRN_CONFLICT_GLOBAL || pTrans->conflict == TRN_CONFLICT_EXT_SOURCE) {
        mndTransLogConflict(pNew, pTrans, true, &conflict);
      } else {
        mndTransLogConflict(pNew, pTrans, false, &conflict);
      }
    }

    sdbRelease(pMnode->pSdb, pTrans);
  }

  return conflict;
}

int32_t mndTransCheckConflict(SMnode *pMnode, STrans *pTrans) {
  int32_t code = 0;
  if (pTrans->conflict == TRN_CONFLICT_DB || pTrans->conflict == TRN_CONFLICT_DB_INSIDE) {
    if (pTrans->dbname[0] == '\0' && pTrans->stbname[0] == '\0' && taosArrayGetSize(pTrans->pConflictDbs) == 0 &&
        mndTransDropDatabaseCount(pTrans) == 0) {
      code = TSDB_CODE_MND_TRANS_CONFLICT;
      mError("trans:%d, failed to check tran conflict since db not set", pTrans->id);
      TAOS_RETURN(code);
    }
  }

  if (mndCheckTransConflict(pMnode, pTrans)) {
    code = TSDB_CODE_MND_TRANS_CONFLICT;
    mError("trans:%d, failed to check tran conflict since %s", pTrans->id, tstrerror(code));
    TAOS_RETURN(code);
  }

  TAOS_RETURN(code);
}

int32_t mndTransCheckConflictWithCompact(SMnode *pMnode, STrans *pTrans) {
  int32_t      code = 0;
  void        *pIter = NULL;
  bool         conflict = false;
  SCompactObj *pCompact = NULL;

  while (1) {
    bool thisConflict = false;
    pIter = sdbFetch(pMnode->pSdb, SDB_COMPACT, pIter, (void **)&pCompact);
    if (pIter == NULL) break;

    if (pTrans->conflict == TRN_CONFLICT_GLOBAL) {
      thisConflict = true;
    }
    if (pTrans->conflict == TRN_CONFLICT_DB || pTrans->conflict == TRN_CONFLICT_DB_INSIDE) {
      if (taosStrcasecmp(pTrans->dbname, pCompact->dbname) == 0) thisConflict = true;
    }

    if (thisConflict) {
      mError("trans:%d, db:%s stb:%s type:%d, cannot execute since conflict with compact:%d db:%s", pTrans->id,
             pTrans->dbname, pTrans->stbname, pTrans->conflict, pCompact->compactId, pCompact->dbname);
      conflict = true;
    } else {
      mInfo("trans:%d, db:%s stb:%s type:%d, not conflict with compact:%d db:%s", pTrans->id, pTrans->dbname,
            pTrans->stbname, pTrans->conflict, pCompact->compactId, pCompact->dbname);
    }
    sdbRelease(pMnode->pSdb, pCompact);
  }

  if (conflict) {
    code = TSDB_CODE_MND_TRANS_CONFLICT_COMPACT;
    mError("trans:%d, failed to check tran conflict with compact since %s", pTrans->id, tstrerror(code));
    TAOS_RETURN(code);
  }

  TAOS_RETURN(code);
}

int32_t mndTransCheckConflictWithRetention(SMnode *pMnode, STrans *pTrans) {
  int32_t        code = 0;
  SSdb          *pSdb = pMnode->pSdb;
  void          *pIter = NULL;
  bool           conflict = false;
  SRetentionObj *pRetention = NULL;

  while ((pIter = sdbFetch(pSdb, SDB_RETENTION, pIter, (void **)&pRetention)) != NULL) {
    conflict = false;

    if (pTrans->conflict == TRN_CONFLICT_GLOBAL) {
      conflict = true;
    }
    if (pTrans->conflict == TRN_CONFLICT_DB || pTrans->conflict == TRN_CONFLICT_DB_INSIDE) {
      if (taosStrcasecmp(pTrans->dbname, pRetention->dbname) == 0) conflict = true;
    }

    if (conflict) {
      mError("trans:%d, db:%s stb:%s type:%d, cannot execute since conflict with retention:%d db:%s", pTrans->id,
             pTrans->dbname, pTrans->stbname, pTrans->conflict, pRetention->id, pRetention->dbname);
      sdbRelease(pSdb, pRetention);
      sdbCancelFetch(pSdb, pIter);
      break;
    } else {
      mInfo("trans:%d, db:%s stb:%s type:%d, not conflict with retention:%d db:%s", pTrans->id, pTrans->dbname,
            pTrans->stbname, pTrans->conflict, pRetention->id, pRetention->dbname);
    }
    sdbRelease(pSdb, pRetention);
  }

  if (conflict) {
    code = TSDB_CODE_MND_TRANS_CONFLICT_RETENTION;
    mError("trans:%d, failed to check tran conflict with retention since %s", pTrans->id, tstrerror(code));
    TAOS_RETURN(code);
  }

  TAOS_RETURN(code);
}

static bool mndTransActionsOfSameType(SArray *pActions) {
  int32_t size = taosArrayGetSize(pActions);
  ETrnAct lastActType = TRANS_ACTION_NULL;
  bool    same = true;
  for (int32_t i = 0; i < size; ++i) {
    STransAction *pAction = taosArrayGet(pActions, i);
    if (i > 0) {
      if (lastActType != pAction->actionType) {
        same = false;
        break;
      }
    }
    lastActType = pAction->actionType;
  }
  return same;
}

static int32_t mndTransCheckParallelActions(SMnode *pMnode, STrans *pTrans) {
  int32_t code = 0;
  if (pTrans->exec == TRN_EXEC_PARALLEL) {
    if (mndTransActionsOfSameType(pTrans->redoActions) == false) {
      code = TSDB_CODE_MND_TRANS_INVALID_STAGE;
      mError("trans:%d, types of parallel redo actions are not the same", pTrans->id);
      TAOS_RETURN(code);
    }

    if (pTrans->policy == TRN_POLICY_ROLLBACK) {
      if (mndTransActionsOfSameType(pTrans->undoActions) == false) {
        code = TSDB_CODE_MND_TRANS_INVALID_STAGE;
        mError("trans:%d, types of parallel undo actions are not the same", pTrans->id);
        TAOS_RETURN(code);
      }
    }
  }

  TAOS_RETURN(code);
}

static int32_t mndTransCheckCommitActions(SMnode *pMnode, STrans *pTrans) {
  int32_t code = 0;
  if (!pTrans->changeless && taosArrayGetSize(pTrans->commitActions) <= 0) {
    code = TSDB_CODE_MND_TRANS_CLOG_IS_NULL;
    mError("trans:%d, commit actions of non-changeless trans are empty", pTrans->id);
    TAOS_RETURN(code);
  }
  for (int32_t i = 0; i < taosArrayGetSize(pTrans->commitActions); ++i) {
    STransAction *pAction = taosArrayGet(pTrans->commitActions, i);
    if (pAction->actionType != TRANS_ACTION_RAW &&
        (pAction->actionType != TRANS_ACTION_MSG || pAction->stage != TRN_STAGE_POST_COMMIT_ACTION)) {
      mError("trans:%d, invalid commit action:%d type:%d stage:%d", pTrans->id, i, pAction->actionType,
             pAction->stage);
      TAOS_RETURN(TSDB_CODE_MND_TRANS_INVALID_STAGE);
    }
  }

  TAOS_RETURN(code);
}

int32_t mndTransPrepare(SMnode *pMnode, STrans *pTrans) { return mndTransPrepareWithSyncStatus(pMnode, pTrans, NULL); }

int32_t mndTransPrepareWithSyncStatus(SMnode *pMnode, STrans *pTrans, bool *pSyncStarted) {
  int32_t code = 0;
  if (pSyncStarted != NULL) *pSyncStarted = false;
  if (pTrans == NULL) {
    TAOS_CHECK_RETURN(TSDB_CODE_INVALID_PARA);
  }
  TAOS_CHECK_RETURN(mndTransRequireWriteContext(pTrans));
  TAOS_CHECK_RETURN(mndTransCheckXnodeLogs(pTrans));

  mDebug("trans:%d, action list:", pTrans->id);
  int32_t index = 0;
  for (int32_t i = 0; i < taosArrayGetSize(pTrans->prepareActions); ++i, ++index) {
    STransAction *pAction = taosArrayGet(pTrans->prepareActions, i);
    mDebug("trans:%d, action:%d, %s:%d sdbType:%s, sdbStatus:%s", pTrans->id, index, mndTransStr(pAction->stage),
          pAction->id, sdbTableName(pAction->pRaw->type), sdbStatusName(pAction->pRaw->status));
  }

  for (int32_t i = 0; i < taosArrayGetSize(pTrans->redoActions); ++i, ++index) {
    STransAction *pAction = taosArrayGet(pTrans->redoActions, i);
    if (pAction->actionType == TRANS_ACTION_MSG) {
      mDebug("trans:%d, action:%d, %s:%d msgType:%s", pTrans->id, index, mndTransStr(pAction->stage), pAction->id,
            TMSG_INFO(pAction->msgType));
      ;
    } else {
      mDebug("trans:%d, action:%d, %s:%d sdbType:%s, sdbStatus:%s", pTrans->id, index, mndTransStr(pAction->stage),
            pAction->id, sdbTableName(pAction->pRaw->type), sdbStatusName(pAction->pRaw->status));
    }
  }

  for (int32_t i = 0; i < taosArrayGetSize(pTrans->commitActions); ++i, ++index) {
    STransAction *pAction = taosArrayGet(pTrans->commitActions, i);
    if (pAction->actionType == TRANS_ACTION_MSG) {
      mDebug("trans:%d, action:%d, %s:%d msgType:%s", pTrans->id, index, mndTransStr(pAction->stage), i,
            TMSG_INFO(pAction->msgType));
    } else {
      mDebug("trans:%d, action:%d, %s:%d sdbType:%s, sdbStatus:%s", pTrans->id, index, mndTransStr(pAction->stage), i,
            sdbTableName(pAction->pRaw->type), sdbStatusName(pAction->pRaw->status));
    }
  }

  for (int32_t i = 0; i < taosArrayGetSize(pTrans->undoActions); ++i, ++index) {
    STransAction *pAction = taosArrayGet(pTrans->undoActions, i);
    if (pAction->actionType == TRANS_ACTION_MSG) {
      mDebug("trans:%d, action:%d, %s:%d msgType:%s", pTrans->id, index, mndTransStr(pAction->stage), pAction->id,
            TMSG_INFO(pAction->msgType));
    } else {
      mDebug("trans:%d, action:%d, %s:%d sdbType:%s, sdbStatus:%s", pTrans->id, index, mndTransStr(pAction->stage),
            pAction->id, sdbTableName(pAction->pRaw->type), sdbStatusName(pAction->pRaw->status));
    }
  }

  TAOS_CHECK_RETURN(mndTransCheckConflict(pMnode, pTrans));

  TAOS_CHECK_RETURN(mndTransCheckParallelActions(pMnode, pTrans));

  TAOS_CHECK_RETURN(mndTransCheckCommitActions(pMnode, pTrans));

  mInfo("trans:%d, prepare transaction", pTrans->id);
  if ((code = mndTransSync(pMnode, pTrans, pSyncStarted)) != 0) {
    mError("trans:%d, failed to prepare since %s", pTrans->id, tstrerror(code));
    sdbWriteLock(pMnode->pSdb, SDB_TRANS);
    tsMaxTransId = TMAX(pTrans->id, tsMaxTransId);
    sdbUnLock(pMnode->pSdb, SDB_TRANS);
    TAOS_RETURN(code);
  }
  mInfo("trans:%d, prepare finished", pTrans->id);

  STrans *pNew = mndAcquireTrans(pMnode, pTrans->id);
  if (pNew == NULL) {
    code = TSDB_CODE_MND_RETURN_VALUE_NULL;
    if (terrno != 0) code = terrno;
    mError("trans:%d, failed to read from sdb since %s", pTrans->id, tstrerror(code));
    TAOS_RETURN(code);
  }

  pNew->pRpcArray = pTrans->pRpcArray;
  pNew->rpcRsp = pTrans->rpcRsp;
  pNew->rpcRspLen = pTrans->rpcRspLen;
  pNew->mTraceId = pTrans->mTraceId;
  pTrans->pRpcArray = NULL;
  pTrans->rpcRsp = NULL;
  pTrans->rpcRspLen = 0;

  mDebug("trans:%d, execute transaction in prepare", pTrans->id);
  mndTransExecute(pMnode, pNew, false);
  mndReleaseTrans(pMnode, pNew);
  // TDOD change to TAOS_RETURN(code);
  TAOS_RETURN(0);
}

static int32_t mndTransCommit(SMnode *pMnode, STrans *pTrans) {
  int32_t code = 0;
  mInfo("trans:%d, commit transaction", pTrans->id);
  if ((code = mndTransSync(pMnode, pTrans, NULL)) != 0) {
    mError("trans:%d, failed to commit since %s", pTrans->id, tstrerror(code));
    TAOS_RETURN(code);
  }
  mInfo("trans:%d, commit finished", pTrans->id);
  TAOS_RETURN(code);
}

static int32_t mndTransRollback(SMnode *pMnode, STrans *pTrans) {
  int32_t code = 0;
  mInfo("trans:%d, rollback transaction", pTrans->id);
  if ((code = mndTransSync(pMnode, pTrans, NULL)) != 0) {
    mError("trans:%d, failed to rollback since %s", pTrans->id, tstrerror(code));
    TAOS_RETURN(code);
  }
  mInfo("trans:%d, rollback finished", pTrans->id);
  TAOS_RETURN(code);
}

static int32_t mndTransPreFinish(SMnode *pMnode, STrans *pTrans) {
  int32_t code = 0;
  mInfo("trans:%d, pre-finish transaction", pTrans->id);
  if ((code = mndTransSync(pMnode, pTrans, NULL)) != 0) {
    mError("trans:%d, failed to pre-finish since %s", pTrans->id, tstrerror(code));
    TAOS_RETURN(code);
  }
  mInfo("trans:%d, pre-finish finished", pTrans->id);
  TAOS_RETURN(code);
}

static void mndTransSendRpcRsp(SMnode *pMnode, STrans *pTrans) {
  // A transient online handoff error must not consume the caller's reply handle.
  bool onlineReload = mndTransIsOnlineReload(pTrans);
  bool rollbackPending = false;
  const int32_t recoveredBatchError = mndGetReloadStepFailure(pTrans, &rollbackPending);
  if (onlineReload && pTrans->stage != TRN_STAGE_FINISH && !recoveredBatchError) return;

  bool    sendRsp = false;
  int32_t code = recoveredBatchError ? recoveredBatchError : pTrans->code;
  if (code == 0) code = mndTransGetActionErrCode(pTrans->redoActions);
  // A duplicate reply handle can acquire a transient routing error below, even after a successful commit.
  const int32_t reloadStepError = onlineReload && pTrans->originRpcType == TDMT_MND_RELOAD_STREAM_STEP ? code : 0;

  if (pTrans->stage == TRN_STAGE_FINISH) {
    bool streamCallbackPending = false;
    sdbReadLock(pMnode->pSdb, SDB_TRANS);
    streamCallbackPending = mndTransIsStreamStopCallback(pTrans->stopFunc) && pTrans->stopCbState != TRANS_STOP_CB_DONE;
    sdbUnLock(pMnode->pSdb, SDB_TRANS);
    if (streamCallbackPending) return;
    sendRsp = true;
  }

  if (pTrans->policy == TRN_POLICY_ROLLBACK) {
    if (!mndTransWaitsForVnodeCommit(pTrans) && pTrans->stopFunc != TRANS_STOP_FUNC_STREAM_CREATE_MARKER &&
        (pTrans->stage == TRN_STAGE_UNDO_ACTION || pTrans->stage == TRN_STAGE_ROLLBACK)) {
      if (code == 0) code = TSDB_CODE_MND_TRANS_UNKNOW_ERROR;
      sendRsp = true;
    }
  } else {
    // A coordinated database drop has already recorded an irreversible
    // decision. Keep its request until the external and source actions finish.
    if (pTrans->stage == TRN_STAGE_REDO_ACTION &&
        !(pTrans->originRpcType == TDMT_MND_DROP_DB && pTrans->exec == TRN_EXEC_SERIAL)) {
      if (code == TSDB_CODE_SYN_NOT_LEADER || code == TSDB_CODE_SYN_RESTORING || code == TSDB_CODE_APP_IS_STARTING ||
          code == TSDB_CODE_SYN_PROPOSE_NOT_READY) {
        if (pTrans->failedTimes > 60) sendRsp = true;
      } else {
        if (pTrans->failedTimes > 6) sendRsp = true;
      }
      if (code == 0) code = TSDB_CODE_MND_TRANS_UNKNOW_ERROR;
    }
  }

  if (!sendRsp) {
    return;
  } else {
    mInfo("vgId:1, trans:%d, start to send rsp, stage:%s failedTimes:%d code:0x%x", pTrans->id,
          mndTransStr(pTrans->stage), pTrans->failedTimes, code);
  }

  mDebug("vgId:1, trans:%d, start to lock rpc array", pTrans->id);
  taosWLockLatch(&pTrans->lockRpcArray);
  int32_t size = taosArrayGetSize(pTrans->pRpcArray);
  if (size <= 0) {
    taosWUnLockLatch(&pTrans->lockRpcArray);
    return;
  }

  for (int32_t i = 0; i < size; ++i) {
    SRpcHandleInfo *pInfo = taosArrayGet(pTrans->pRpcArray, i);
    if (pInfo->handle != NULL) {
      if (code == TSDB_CODE_RPC_NETWORK_UNAVAIL || code == TSDB_CODE_RPC_SOMENODE_NOT_CONNECTED) {
        code = TSDB_CODE_MND_TRANS_NETWORK_UNAVAILL;
      }
      if (code == TSDB_CODE_SYN_TIMEOUT) {
        code = TSDB_CODE_MND_TRANS_SYNC_TIMEOUT;
      }

      if (i != 0 && code == 0) {
        code = TSDB_CODE_MNODE_NOT_FOUND;
      }
      mInfo("vgId:1, trans:%d, client:%d start to send rsp, code:0x%x stage:%s app:%p", pTrans->id, i, code,
            mndTransStr(pTrans->stage), pInfo->ahandle);

      SRpcMsg rspMsg = {.code = code, .info = *pInfo};

      if (pTrans->originRpcType == TDMT_MND_CREATE_DB) {
        mDebug("trans:%d, origin msgtype:%s", pTrans->id, TMSG_INFO(pTrans->originRpcType));

        // Stamp each newly created vgroup's leader immediately after commit, using the leader dnodeId
        // captured from the alter-confirm responses. This closes the heartbeat-lag window during which
        // the vgroup is already visible (committed) but the mnode's cached syncState is still the
        // initial FOLLOWER, which made `show cluster alive` transiently report 2 right after create-db.
        //
        // This MUST run BEFORE the mndIsDbReady wait loop below: test_create_db_alive_from_other_client
        // uses an independent connection that polls `show cluster alive` WHILE create-db is held back by
        // that loop. Stamping afterwards would leave the observer seeing leaderless vgroups during the
        // heartbeat wait and re-open the bug.
        //
        // The stamped value is the GENUINE leader, proven by the alter-confirm sync-write (only the
        // leader applies it). So mndIsDbReady passing immediately is the legitimate "leader is ready"
        // signal, not a fabricated bypass. The next real heartbeat (~1s) re-writes the same leader.
        int32_t nActions = (pTrans->redoActions != NULL) ? taosArrayGetSize(pTrans->redoActions) : 0;
        for (int32_t a = 0; a < nActions; ++a) {
          STransAction *pAct = taosArrayGet(pTrans->redoActions, a);
          if (pAct->msgType != TDMT_VND_ALTER_CONFIRM || pAct->leaderDnodeId <= 0) continue;
          SVgObj *pVg = mndAcquireVgroup(pMnode, pAct->groupId);
          if (pVg == NULL) continue;
          for (int32_t g = 0; g < pVg->replica; ++g) {
            if (pVg->vnodeGid[g].dnodeId == pAct->leaderDnodeId) {
              pVg->vnodeGid[g].syncState = TAOS_SYNC_STATE_LEADER;
              // Record when the stamp happened. mndUpdateVnodeState() checks this to reject a
              // stale status report (generated before the election, arriving after the stamp)
              // that would otherwise downgrade this gid to FOLLOWER and re-open the
              // `show cluster alive = 2` window. This field is runtime-only, like lastSeenMs.
              pVg->vnodeGid[g].stampedLeaderMs = taosGetTimestampMs();
              mInfo("trans:%d, vgId:%d stamp leader dnode:%d (alter-confirm) at %" PRId64
                    " ms to avoid show cluster alive = 2",
                    pTrans->id, pAct->groupId, pAct->leaderDnodeId, pVg->vnodeGid[g].stampedLeaderMs);
              break;
            }
          }
          mndReleaseVgroup(pMnode, pVg);
        }

        SDbObj *pDb = mndAcquireDb(pMnode, pTrans->dbname);
        if (pDb != NULL) {
          for (int32_t j = 0; j < 12; j++) {
            bool ready = mndIsDbReady(pMnode, pDb);
            if (!ready) {
              mInfo("trans:%d, db:%s not ready yet, wait %d times", pTrans->id, pTrans->dbname, j);
              taosMsleep(1000);
            } else {
              break;
            }
          }
        }
        mndReleaseDb(pMnode, pDb);
      } else if (pTrans->originRpcType == TDMT_MND_CREATE_STB) {
        void   *pCont = NULL;
        int32_t contLen = 0;
        if (0 == mndBuildSMCreateStbRsp(pMnode, pTrans->dbname, pTrans->stbname, &pCont, &contLen)) {
          mndTransSetRpcRsp(pTrans, pCont, contLen);
        }
      } else if (pTrans->originRpcType == TDMT_MND_CREATE_INDEX) {
        void   *pCont = NULL;
        int32_t contLen = 0;
        if (0 == mndBuildSMCreateStbRsp(pMnode, pTrans->dbname, pTrans->stbname, &pCont, &contLen)) {
          mndTransSetRpcRsp(pTrans, pCont, contLen);
        }
      }
#ifdef TD_ENTERPRISE
      else if (pTrans->originRpcType == TDMT_MND_CREATE_VIEW) {
        // Return the effective view metadata so the issuing client can update its
        // catalog without evicting the entry and re-fetching it on the next query.
        void   *pCont = NULL;
        int32_t contLen = 0;
        if (0 == mndBuildSCMCreateViewRsp(pMnode, pTrans->stbname, &pCont, &contLen)) {
          mndTransSetRpcRsp(pTrans, pCont, contLen);
        } else {
          mError("trans:%d, failed to build create-view rsp for view:%s", pTrans->id, pTrans->stbname);
        }
      }
#endif
      else if (pTrans->originRpcType == TDMT_MND_DROP_DNODE || pTrans->originRpcType == TDMT_MND_CREATE_DNODE) {
        int32_t code = mndRefreshUserIpWhiteList(pMnode);
        if (code != 0) {
          // Log as error: if the whitelist refresh fails, the new dnode's intra-cluster RPC will be rejected
          // even though CREATE DNODE returned success to the client  -  operators need visibility on this.
          mError("failed to refresh user ip white list since %s", tstrerror(code));
        }
      } else if (pTrans->originRpcType == TDMT_MND_CREATE_TOKEN) {
        void   *pCont = NULL;
        int32_t contLen = 0;
        if (0 == mndBuildSMCreateTokenResp(pTrans, &pCont, &contLen)) {
          mndTransSetRpcRsp(pTrans, pCont, contLen);
        }
      } else if (pTrans->originRpcType == TDMT_MND_CREATE_TOTP_SECRET) {
        void   *pCont = NULL;
        int32_t contLen = 0;
        if (0 == mndBuildSMCreateTotpSecretResp(pTrans, &pCont, &contLen)) {
          mndTransSetRpcRsp(pTrans, pCont, contLen);
        }
      }

      if (reloadStepError) {
        rspMsg.code = mndBuildReloadStepFailure(reloadStepError, rollbackPending,
                                                atomic_load_8(&pTrans->reloadSafeStopped), &rspMsg);
      } else if (onlineReload && code && (rollbackPending || atomic_load_8(&pTrans->reloadSafeStopped))) {
        char detail[TSDB_RESERVE_VALUE_LEN];
        const char *status = rollbackPending ? "old plan recovery pending" : "old plan kept stopped";
        snprintf(detail, sizeof(detail), "reload failed, %s (transaction %d): %s", status, pTrans->id, tstrerror(code));
        rspMsg.pCont = rpcMallocCont(strlen(detail) + 1);
        if (rspMsg.pCont) {
          rspMsg.contLen = strlen(detail) + 1;
          memcpy(rspMsg.pCont, detail, rspMsg.contLen);
        }
      } else if (code != TSDB_CODE_SUCCESS) {
        // failed trans: attach the action's error-detail text when present; the (stale)
        // success rpcRsp built at trans creation must not go out on an error response. Only
        // attach when the final error code is the one that produced the detail, so a later
        // undo/rollback failure cannot pair a different code with stale conflict text.
        if (pTrans->errRspLen > 0 && pTrans->errRsp != NULL && code == pTrans->errRspCode) {
          void *rpcCont = rpcMallocCont(pTrans->errRspLen);
          if (rpcCont != NULL) {
            memcpy(rpcCont, pTrans->errRsp, pTrans->errRspLen);
            rspMsg.pCont = rpcCont;
            rspMsg.contLen = pTrans->errRspLen;
          }
        }
      } else if (pTrans->rpcRspLen != 0) {
        void *rpcCont = rpcMallocCont(pTrans->rpcRspLen);
        if (rpcCont != NULL) {
          memcpy(rpcCont, pTrans->rpcRsp, pTrans->rpcRspLen);
          rspMsg.pCont = rpcCont;
          rspMsg.contLen = pTrans->rpcRspLen;
        } else if (pTrans->originRpcType == TDMT_MND_CQ_GET_SOURCE_BINDING) {
          rspMsg.code = TSDB_CODE_OUT_OF_MEMORY;
          mError("trans:%d, failed to allocate CQ source binding response", pTrans->id);
        }
      }

      tmsgSendRsp(&rspMsg);

      mInfo("vgId:1, trans:%d, client:%d send rsp finished, code:0x%x stage:%s app:%p", pTrans->id, i, code,
            mndTransStr(pTrans->stage), pInfo->ahandle);
    }
  }
  taosArrayClear(pTrans->pRpcArray);
  taosWUnLockLatch(&pTrans->lockRpcArray);
}

// Called by queue admission and completion. Avoid taking SDB or transaction locks on the RPC thread.
int32_t mndTrackReloadUndo(SMnode *pMnode, int64_t msgId, bool pending) {
  if (pending) return taosHashPut(pMnode->pendingReloadUndo, &msgId, sizeof(msgId), &pending, sizeof(pending));
  return taosHashRemove(pMnode->pendingReloadUndo, &msgId, sizeof(msgId));
}

static bool mndReloadUndoPending(SMnode *pMnode, int64_t msgId) {
  return pMnode->pendingReloadUndo && taosHashGet(pMnode->pendingReloadUndo, &msgId, sizeof(msgId));
}

int32_t mndTransProcessRsp(SRpcMsg *pRsp) {
  int32_t code = 0;
  SMnode *pMnode = pRsp->info.node;
#ifndef TD_ASTRA_32
  int64_t signature = (int64_t)(pRsp->info.ahandle);
  int32_t transId = (int32_t)(signature >> 32);
  int32_t action = (int32_t)(uint32_t)signature;
#else
  int32_t transId = (int32_t)(pRsp->info.ahandle);
  int32_t action = (int32_t)(pRsp->info.ahandleEx);
#endif
  STraceId* trace = &(pRsp->info.traceId);
  STrans *pTrans = mndAcquireTrans(pMnode, transId);
  if (pTrans == NULL) {
    code = TSDB_CODE_MND_RETURN_VALUE_NULL;
    if (terrno != 0) code = terrno;
    mError("trans:%d, failed to get transId from vnode rsp since %s", transId, tstrerror(code));
    goto _OVER;
  }

  code = mndTransRequireWriteContext(pTrans);
  if (code != TSDB_CODE_SUCCESS) goto _OVER;

  bool postCommit = action < 0;
  if (postCommit != (pTrans->stage == TRN_STAGE_POST_COMMIT_ACTION)) {
    mDebug("trans:%d, ignored action:%d response from a different stage, stage:%s", transId, action,
           mndTransStr(pTrans->stage));
    goto _OVER;
  }

  // Redo and undo can reuse an action index. Check the reply kind and current position under
  // the transaction mutex so a late ARM or START reply cannot complete rollback.
  bool handoff = pRsp->msgType == TDMT_MND_STREAM_HANDOFF_RSP || pRsp->msgType == TDMT_MND_STREAM_HANDOFF_UNDO_RSP;
  if (handoff) {
    (void)taosThreadMutexLock(&pTrans->mutex);
    ETrnStage     stage = pRsp->msgType == TDMT_MND_STREAM_HANDOFF_RSP ? TRN_STAGE_REDO_ACTION : TRN_STAGE_UNDO_ACTION;
    STransAction *active = NULL;
    if (pTrans->stage == stage && action == pTrans->actionPos && action >= 0)
      active = taosArrayGet(stage == TRN_STAGE_REDO_ACTION ? pTrans->redoActions : pTrans->undoActions, action);
    // Repeated undo probes can legitimately disagree after an in-place THAW. Only the
    // current attempt may decide whether to execute the guarded STOP.
    bool staleUndo = stage == TRN_STAGE_UNDO_ACTION &&
                     (pTrans->reloadUndoMsgId != trace->msgId || mndReloadUndoPending(pMnode, trace->msgId));
    if (staleUndo || !active || active->msgType + 1 != pRsp->msgType || !active->msgSent || active->msgReceived) {
      (void)taosThreadMutexUnlock(&pTrans->mutex);
      goto _OVER;
    }
  }
  SArray *pArray = NULL;
  if (pTrans->stage == TRN_STAGE_REDO_ACTION) {
    pArray = pTrans->redoActions;
  } else if (pTrans->stage == TRN_STAGE_UNDO_ACTION) {
    pArray = pTrans->undoActions;
  } else if (pTrans->stage == TRN_STAGE_POST_COMMIT_ACTION) {
    pArray = pTrans->commitActions;
    action = -(action + 1);
  } else {
    mError("trans:%d, invalid trans stage:%d while recv action rsp", pTrans->id, pTrans->stage);
    if (handoff) (void)taosThreadMutexUnlock(&pTrans->mutex);
    goto _OVER;
  }

  if (pArray == NULL) {
    mError("trans:%d, invalid trans stage:%d", transId, pTrans->stage);
    if (handoff) (void)taosThreadMutexUnlock(&pTrans->mutex);
    goto _OVER;
  }

  int32_t actionNum = taosArrayGetSize(pArray);
  if (action < 0 || action >= actionNum) {
    mError("trans:%d, invalid action:%d", transId, action);
    if (handoff) (void)taosThreadMutexUnlock(&pTrans->mutex);
    goto _OVER;
  }

  STransAction *pAction = taosArrayGet(pArray, action);
  if (pAction != NULL && pAction->actionType == TRANS_ACTION_MSG) {
    bool reloadStep = pAction->msgType == TDMT_MND_RELOAD_STREAM_STEP;
    if (reloadStep) {
      (void)taosThreadMutexLock(&pTrans->mutex);
      // A delayed reply must not change a receipt already accepted by the serial coordinator.
      if (pTrans->stage != TRN_STAGE_REDO_ACTION || action != pTrans->actionPos ||
          (pAction->msgReceived && pAction->errCode == 0)) {
        (void)taosThreadMutexUnlock(&pTrans->mutex);
        goto _OVER;
      }
    }
    if (pAction->msgSent) {
      pAction->msgReceived = 1;
      pAction->errCode = pRsp->code;
      if (!pRsp->code && reloadStep) {
        pAction->errCode = mndRecordReloadStepResult(pAction, pRsp);
      }
      pAction->endTime = taosGetTimestampMs();

      // Capture the alter-confirm leader dnodeId so we can stamp the vgroup leader right after
      // commit (see mndTransSendRpcRsp), closing the heartbeat-lag window where `show cluster
      // alive` transiently reports 2 for a just-created database.
      if (pAction->msgType == TDMT_VND_ALTER_CONFIRM && pRsp->code == 0 && pRsp->pCont != NULL &&
          pRsp->contLen > 0) {
        SAlterVnodeConfirmRsp confirm = {0};
        if (tDeserializeSAlterVnodeConfirmRsp(pRsp->pCont, pRsp->contLen, &confirm) == 0 && confirm.dnodeId > 0) {
          pAction->leaderDnodeId = confirm.dnodeId;
          mInfo("trans:%d, alter-confirm vgId:%d leader dnodeId:%d captured", pTrans->id, pAction->groupId,
                pAction->leaderDnodeId);
        }
      }

      // A failed action response may carry a custom error-detail text payload (e.g. the
      // vstb alter name-conflict check names the conflicting child table, defect 7160321463).
      // Keep a copy on the trans so the final client rsp can attach it alongside the error
      // code. The first error wins; the payload is owned by the rpc layer, hence the copy.
      // Gate tightly: only the exact conflict code carries the text, and only a payload that
      // is NUL-terminated text. A vnode redirect (sync not-leader) answers this same msgType
      // with a serialized SEpSet binary body, which must not be captured as error text.
      if (pRsp->code == TSDB_CODE_VND_COL_ALREADY_EXISTS && pRsp->msgType == TDMT_VND_CHECK_STB_ALTER_NAME_RSP &&
          pRsp->pCont != NULL && pRsp->contLen > 0 && pTrans->errRsp == NULL &&
          memchr(pRsp->pCont, '\0', pRsp->contLen) != NULL) {
        void *pErr = taosMemoryMalloc(pRsp->contLen);
        if (pErr != NULL) {
          memcpy(pErr, pRsp->pCont, pRsp->contLen);
          pTrans->errRsp = pErr;
          pTrans->errRspLen = pRsp->contLen;
          pTrans->errRspCode = pRsp->code;
        }
      }

      // pTrans->lastErrorNo = pRsp->code;
      mndSetTransLastAction(pTrans, pAction);

      mInfo("trans:%d, %s:%d response is received, msgType:%s, QID:0x%" PRIx64 ":0x%" PRIx64 ", received code:0x%x(%s), accept:0x%x(%s) retry:0x%x(%s)", transId,
            mndTransStr(pAction->stage), action, TMSG_INFO(pAction->msgType), trace ? trace->rootId : 0, 
              trace ? trace->msgId : 0, pRsp->code, tstrerror(pRsp->code), pAction->acceptableCode,
            tstrerror(pAction->acceptableCode), pAction->retryCode, tstrerror(pAction->retryCode));
    } else {
      mWarn("trans:%d, %s:%d response is received, but msgSent is false, code:0x%x(%s), accept:0x%x(%s) retry:0x%x", 
            transId, mndTransStr(pAction->stage), action, pRsp->code, tstrerror(pRsp->code),
            pAction->acceptableCode, tstrerror(pAction->acceptableCode), pAction->retryCode);
    }
    // The handoff worker verifies drain and checkpoint progress. Keep the Raft write serialized
    // with other proposals and leave this action pending until the post-stop probe succeeds.
    bool persistStop = handoff && pTrans->reloadStopReady && atomic_load_8(&pTrans->reloadStopRequested) &&
                       mndCanStopReloadRecovery(pTrans);
    if (persistStop) pTrans->reloadStopReady = false;
    if (reloadStep || handoff) (void)taosThreadMutexUnlock(&pTrans->mutex);
    if (persistStop) {
      int32_t stopCode = mndPersistReloadRecoveryStop(pMnode, pTrans);
      if (stopCode) mError("trans:%d, failed to persist reload stop: %s", transId, tstrerror(stopCode));
    }
  } else {
    if (handoff) (void)taosThreadMutexUnlock(&pTrans->mutex);
    mInfo("trans:%d, invalid action, index:%d, code:0x%x", transId, action, pRsp->code);
  }

  mDebug("trans:%d, execute transaction in process response", pTrans->id);
  mndTransExecute(pMnode, pTrans, true);

_OVER:
  mndReleaseTrans(pMnode, pTrans);
  TAOS_RETURN(code);
}

static void mndTransResetAction(SMnode *pMnode, STrans *pTrans, STransAction *pAction) {
  pAction->rawWritten = 0;
  pAction->msgSent = 0;
  pAction->msgReceived = 0;
  if (pAction->errCode == TSDB_CODE_SYN_NEW_CONFIG_ERROR || pAction->errCode == TSDB_CODE_SYN_INTERNAL_ERROR ||
      pAction->errCode == TSDB_CODE_SYN_NOT_LEADER) {
    pAction->epSet.inUse = (pAction->epSet.inUse + 1) % pAction->epSet.numOfEps;
    mInfo("trans:%d, %s:%d execute status is reset and set epset inuse:%d", pTrans->id, mndTransStr(pAction->stage),
          pAction->id, pAction->epSet.inUse);
  } else {
    mInfo("trans:%d, %s:%d execute status is reset", pTrans->id, mndTransStr(pAction->stage), pAction->id);
  }
  //  pAction->errCode = 0;
}

static void mndTransResetActions(SMnode *pMnode, STrans *pTrans, SArray *pArray) {
  int32_t numOfActions = taosArrayGetSize(pArray);

  for (int32_t action = 0; action < numOfActions; ++action) {
    STransAction *pAction = taosArrayGet(pArray, action);
    if (pAction->msgSent && pAction->msgReceived &&
        (pAction->errCode == 0 || pAction->errCode == pAction->acceptableCode))
      continue;
    if (pAction->msgSent && !pAction->msgReceived) {
      int64_t timestamp = taosGetTimestampMs();
      if (timestamp - pAction->startTime <= TRANS_ACTION_TIMEOUT) continue;
    }

    if (pAction->rawWritten && (pAction->errCode == 0 || pAction->errCode == pAction->acceptableCode)) continue;

    mndTransResetAction(pMnode, pTrans, pAction);
    mInfo("trans:%d, %s:%d reset, errCode:%d, startTime:%" PRId64, pTrans->id, mndTransStr(pAction->stage), pAction->id,
          pAction->errCode, pAction->startTime);

    // a retry may fail on a different action; drop the stale error detail so it cannot be
    // paired with a mismatched error code in the eventual client response
    if (pTrans->errRsp != NULL) {
      taosMemoryFree(pTrans->errRsp);
      pTrans->errRsp = NULL;
      pTrans->errRspLen = 0;
      pTrans->errRspCode = 0;
    }
  }
}

// execute in sync context
static int32_t mndTransWriteSingleLog(SMnode *pMnode, STrans *pTrans, STransAction *pAction, bool topHalf) {
  if (pAction->rawWritten) return 0;
  if (topHalf) {
    TAOS_RETURN(TSDB_CODE_MND_TRANS_CTX_SWITCH);
  }

  if (pAction->pRaw->type >= SDB_MAX) {
    pAction->rawWritten = true;
    pAction->errCode = 0;
    mndSetTransLastAction(pTrans, pAction);
    mInfo("skip sdb raw type:%d since it is not supported", pAction->pRaw->type);
    TAOS_RETURN(TSDB_CODE_SUCCESS);
  }

  // TEST: delay stream persist to SDB so that first deploy runs before stream is in SDB -> "ignore deploy",
  // then next deploy only comes from SDB loop after 5*MST_SHORT_ISOLATION_DURATION(10s)=50s -> reproduce 50s wait
  // if (pAction->pRaw->type == SDB_STREAM) {
  //   mInfo("trans:%d, delay 2s before writing stream to sdb for test repro 50s wait", pTrans->id);
  //   taosMsleep(2000);
  // }

  int32_t code = sdbWriteWithoutFree(pMnode->pSdb, pAction->pRaw);
  if (code == 0 || terrno == TSDB_CODE_SDB_OBJ_NOT_THERE) {
    pAction->rawWritten = true;
    pAction->errCode = 0;
    code = 0;
    mDebug("trans:%d, %s:%d write to sdb, type:%s status:%s", pTrans->id, mndTransStr(pAction->stage), pAction->id,
          sdbTableName(pAction->pRaw->type), sdbStatusName(pAction->pRaw->status));

    mndSetTransLastAction(pTrans, pAction);
  } else {
    pAction->errCode = (terrno != 0) ? terrno : code;
    mError("trans:%d, %s:%d failed to write sdb since %s, type:%s status:%s", pTrans->id, mndTransStr(pAction->stage),
           pAction->id, tstrerror(code), sdbTableName(pAction->pRaw->type), sdbStatusName(pAction->pRaw->status));
    mndSetTransLastAction(pTrans, pAction);
  }

  TAOS_RETURN(code);
}

// A vgroup is gone for good when it is no longer in the mnode's SDB, or is DROPPING (DROP DATABASE is
// removing it; that cannot be undone). This is judged on the SDB, not on a vnode's answer: "Vnode is closed
// or removed" (TSDB_CODE_VND_INVALID_VGROUP_ID) is also what an offline / starting / closed / failed vnode
// answers, and such a vnode still holds the txn's uncommitted entries.
bool mndTransVgroupIsGone(SMnode *pMnode, int32_t vgId) {
  SVgObj *pVgroup = mndAcquireVgroup(pMnode, vgId);  // only returns a READY vgroup
  if (pVgroup != NULL) {
    mndReleaseVgroup(pMnode, pVgroup);
    return false;
  }
  return terrno == TSDB_CODE_MND_VGROUP_NOT_EXIST || terrno == TSDB_CODE_SDB_OBJ_DROPPING;
}

// The commit / rollback trans of a user txn (TRN_POLICY_RETRY) sends one action per participant vgroup. If
// the vgroup's database was dropped meanwhile - possibly after the trans was prepared - the action would be
// retried for ever and the txn could never end, although there is nothing left there to commit or roll
// back. Such an action is completed without being sent. Only these two trans are affected (oper is
// persisted with the trans); every other trans, incl. the orphan-txn clean-up ones, is untouched.
static bool mndTransVnodeGoneForUserTxn(SMnode *pMnode, STrans *pTrans, STransAction *pAction) {
  if (pTrans->oper != MND_OPER_COMMIT_TXN && pTrans->oper != MND_OPER_ROLLBACK_TXN) return false;
  if (pAction->msgType != TDMT_VND_TXN_COMMIT && pAction->msgType != TDMT_VND_TXN_ROLLBACK) return false;
  if (pAction->groupId <= 0) return false;
  return mndTransVgroupIsGone(pMnode, pAction->groupId);
}

static int32_t mndTransResolveNotifyCleanup(SMnode *pMnode, const STransAction *pAction, txn_id_t markerTxnId,
                                           int32_t *pVgId, SEpSet *pEpSet) {
  SStreamNotifyObjectReq req = {0};
  SDecoder decoder = {0};
  SSHashObj *pDbVgroups = NULL;
  SDbObj *pDb = NULL;
  void *pIter = NULL;
  ESdbStatus dbStatus = SDB_STATUS_READY;
  int32_t code = TSDB_CODE_INVALID_MSG;
  if (pAction->contLen <= (int32_t)sizeof(SMsgHead)) return code;

  tDecoderInit(&decoder, POINTER_SHIFT(pAction->pCont, sizeof(SMsgHead)), pAction->contLen - sizeof(SMsgHead));
  code = tDecodeSStreamNotifyObjectReq(&decoder, &req);
  if (code != TSDB_CODE_SUCCESS) goto _exit;
  int8_t expectedOp = pAction->stage == TRN_STAGE_UNDO_ACTION ? STREAM_NOTIFY_OP_CREATE : STREAM_NOTIFY_OP_DROP;
  if (req.op != expectedOp || req.dbUid == 0 || (markerTxnId != 0 && markerTxnId != req.txnId)) {
    code = TSDB_CODE_INVALID_MSG;
    goto _exit;
  }

  while ((pIter = sdbFetchAll(pMnode->pSdb, SDB_DB, pIter, (void **)&pDb, &dbStatus, true)) != NULL) {
    if (pDb->uid == req.dbUid) {
      sdbCancelFetch(pMnode->pSdb, pIter);
      break;
    }
    mndReleaseDb(pMnode, pDb);
  }
  if (pDb == NULL || dbStatus == SDB_STATUS_DROPPED) {
    *pVgId = 0;
    mDebug("notify cleanup found no original database, dbUid:%" PRId64 ", vgId:%d", req.dbUid, pAction->groupId);
    goto _exit;
  }
  if (dbStatus != SDB_STATUS_READY) {
    code = dbStatus == SDB_STATUS_DROPPING ? TSDB_CODE_MND_DB_IN_DROPPING : TSDB_CODE_MND_DB_IN_CREATING;
    mDebug("notify cleanup waiting for dbUid:%" PRId64 " status:%s", req.dbUid, sdbStatusName(dbStatus));
    goto _exit;
  }
  code = mstBuildDBVgroupsMap(pMnode, &pDbVgroups);
  if (code == TSDB_CODE_SUCCESS) code = mstGetTableVgId(pDbVgroups, pDb->name, req.ctbName, pVgId);
  if (code == TSDB_CODE_SUCCESS) {
    SVgObj *pVgroup = mndAcquireVgroup(pMnode, *pVgId);
    if (pVgroup == NULL) {
      code = TSDB_CODE_MND_VGROUP_NOT_EXIST;
    } else {
      if (pVgroup->dbUid == req.dbUid) {
        *pEpSet = mndGetVgroupEpset(pMnode, pVgroup);
        mDebug("notify cleanup rerouted from vgId:%d to vgId:%d", pAction->groupId, *pVgId);
      } else {
        code = TSDB_CODE_MND_VGROUP_NOT_EXIST;
      }
      mndReleaseVgroup(pMnode, pVgroup);
    }
  }

_exit:
  if (pDb != NULL) mndReleaseDb(pMnode, pDb);
  if (pDbVgroups != NULL) mstDestroyDbVgroupsHash(pDbVgroups);
  tDecoderClear(&decoder);
  tdDestroySStreamNotifyObjectReq(&req);
  return code;
}

static txn_id_t mndTransDropStreamMarkerTxnId(const STrans *pTrans, const STransAction *pAction) {
  if (pTrans->originRpcType != TDMT_MND_DROP_STREAM ||
      pTrans->userDataLen != sizeof(SMndTxnStreamCreate) || pTrans->userData == NULL ||
      (pAction->stage != TRN_STAGE_REDO_ACTION && pAction->stage != TRN_STAGE_UNDO_ACTION)) {
    return 0;
  }
  SMndTxnStreamCreate marker = {0};
  memcpy(&marker, pTrans->userData, sizeof(marker));
  return marker.txnId;
}

static int32_t mndTransRefreshNotifyDecisionTerm(SMnode *pMnode, const STrans *pTrans, SRpcMsg *pMsg) {
  if ((pMsg->msgType != TDMT_VND_TXN_COMMIT && pMsg->msgType != TDMT_VND_TXN_ROLLBACK) ||
      (pTrans->oper != MND_OPER_COMMIT_TXN && pTrans->oper != MND_OPER_ROLLBACK_TXN &&
       !mndTransIsImplicitNotify(pMnode, pTrans))) {
    return TSDB_CODE_SUCCESS;
  }

  if (pMsg->contLen <= (int32_t)sizeof(SMsgHead)) return TSDB_CODE_INVALID_MSG;
  int64_t term = mndGetTerm(pMnode);
  if (term < 0) return (int32_t)term;
  if (mndCannotExecuteTrans(pMnode, true)) return TSDB_CODE_MND_TRANS_CTX_SWITCH;

  void *body = POINTER_SHIFT(pMsg->pCont, sizeof(SMsgHead));
  int32_t bodyLen = pMsg->contLen - sizeof(SMsgHead);
  int32_t len = 0;
  int64_t txnId = 0;
  if (pMsg->msgType == TDMT_VND_TXN_COMMIT) {
    SVTxnCommitReq req = {0};
    TAOS_CHECK_RETURN(tDeserializeSVTxnCommitReq(body, bodyLen, &req));
    req.term = term;
    txnId = req.txnId;
    len = tSerializeSVTxnCommitReq(body, bodyLen, &req);
  } else {
    SVTxnRollbackReq req = {0};
    TAOS_CHECK_RETURN(tDeserializeSVTxnRollbackReq(body, bodyLen, &req));
    req.term = term;
    txnId = req.txnId;
    len = tSerializeSVTxnRollbackReq(body, bodyLen, &req);
  }
  if (len != bodyLen) return len < 0 ? len : TSDB_CODE_INVALID_MSG;

  mDebug("trans:%d txn:%" PRId64 " sends %s in term:%" PRId64, pTrans->id, txnId,
         TMSG_INFO(pMsg->msgType), term);
  return TSDB_CODE_SUCCESS;
}

// execute in trans context
static int32_t mndTransSendSingleMsg(SMnode *pMnode, STrans *pTrans, STransAction *pAction, bool topHalf,
                                     bool notSend) {
  if (pAction->msgSent) return 0;
  if (mndCannotExecuteTrans(pMnode, topHalf)) {
    TAOS_RETURN(TSDB_CODE_MND_TRANS_CTX_SWITCH);
  }

  bool dropDbNotifyCleanup = pTrans->originRpcType == TDMT_MND_DROP_DB && pAction->stage == TRN_STAGE_REDO_ACTION;
  txn_id_t markerTxnId = mndTransDropStreamMarkerTxnId(pTrans, pAction);
  bool notifyVgroupGone = !notSend &&
                         (dropDbNotifyCleanup || pAction->stage == TRN_STAGE_POST_COMMIT_ACTION || markerTxnId != 0) &&
                         pAction->msgType == TDMT_VND_STREAM_NOTIFY_OBJECT && pAction->groupId > 0 &&
                         mndTransVgroupIsGone(pMnode, pAction->groupId);
  int32_t targetVgId = pAction->groupId;
  SEpSet epSet = pAction->epSet;
  if (notifyVgroupGone) {
    TAOS_CHECK_RETURN(mndTransResolveNotifyCleanup(pMnode, pAction, markerTxnId, &targetVgId, &epSet));
  }
  if ((notifyVgroupGone && targetVgId == 0) || (!notSend && mndTransVnodeGoneForUserTxn(pMnode, pTrans, pAction))) {
    // Record it exactly as a successful round trip, which is what every executor looks at.
    mWarn("trans:%d, %s:%d (%s) skipped: vgId:%d no longer exists, its database was dropped during the txn",
          pTrans->id, mndTransStr(pAction->stage), pAction->id, TMSG_INFO(pAction->msgType), pAction->groupId);
    pAction->msgSent = 1;
    pAction->msgReceived = 1;
    pAction->errCode = 0;
    pAction->startTime = taosGetTimestampMs();
    pAction->endTime = pAction->startTime;
    mndSetTransLastAction(pTrans, pAction);
    return 0;
  }

  if (notSend) {
    mInfo("trans:%d, action:%d skip to execute msg action", pTrans->id, pAction->id);
    return 0;
  }

  int32_t responseActionId = pAction->id;
  if (pAction->stage == TRN_STAGE_POST_COMMIT_ACTION) responseActionId = -pAction->id - 1;
#ifndef TD_ASTRA_32
  uint64_t signature = ((uint64_t)(uint32_t)pTrans->id << 32) | (uint32_t)responseActionId;

  SRpcMsg rpcMsg = {.msgType = pAction->msgType, .contLen = pAction->contLen, .info.ahandle = (void *)signature};
#else
  SRpcMsg rpcMsg = {.msgType = pAction->msgType,
                    .contLen = pAction->contLen,
                    .info.ahandle = (void *)pTrans->id,
                    .info.ahandleEx = (void *)responseActionId};
#endif
  rpcMsg.pCont = rpcMallocCont(pAction->contLen);
  if (rpcMsg.pCont == NULL) {
    terrno = TSDB_CODE_OUT_OF_MEMORY;
    return -1;
  }
  rpcMsg.info.traceId.rootId = pTrans->mTraceId;
  TRACE_SET_MSGID(&(rpcMsg.info.traceId), tGenIdPI64());
  rpcMsg.info.notFreeAhandle = 1;
  STraceId* trace = &(rpcMsg.info.traceId);

  memcpy(rpcMsg.pCont, pAction->pCont, pAction->contLen);
  int32_t code = mndTransRefreshNotifyDecisionTerm(pMnode, pTrans, &rpcMsg);
  if (code != TSDB_CODE_SUCCESS) {
    mDebug("trans:%d could not refresh transaction decision term: %s", pTrans->id, tstrerror(code));
    rpcFreeCont(rpcMsg.pCont);
    return code;
  }
  if (notifyVgroupGone) ((SMsgHead *)rpcMsg.pCont)->vgId = htonl(targetVgId);

  char    detail[1024] = {0};
  int32_t len = snprintf(detail, sizeof(detail), "msgType:%s numOfEps:%d inUse:%d", TMSG_INFO(pAction->msgType),
                         pAction->epSet.numOfEps, pAction->epSet.inUse);
  for (int32_t i = 0; i < pAction->epSet.numOfEps; ++i) {
    len += snprintf(detail + len, sizeof(detail) - len, " ep:%d-%s:%u", i, pAction->epSet.eps[i].fqdn,
                    pAction->epSet.eps[i].port);
  }

  code = tmsgSendReq(&epSet, &rpcMsg);
  if (code == 0) {
    // The transport can assign a new msgId during send. Record the actual wire identity.
    if (pAction->msgType == TDMT_MND_STREAM_HANDOFF_UNDO) pTrans->reloadUndoMsgId = trace->msgId;
    pAction->msgSent = 1;
    // pAction->msgReceived = 0;
    pAction->errCode = TSDB_CODE_ACTION_IN_PROGRESS;
    pAction->startTime = taosGetTimestampMs();
    pAction->endTime = 0;
    mInfo("trans:%d, %s:%d is sent, QID:0x%" PRIx64 ":0x%" PRIx64 ", %s", pTrans->id, mndTransStr(pAction->stage), pAction->id, trace ? trace->rootId : 0, 
              trace ? trace->msgId : 0, detail);

    mndSetTransLastAction(pTrans, pAction);
  } else {
    pAction->msgSent = 0;
    pAction->msgReceived = 0;
    pAction->errCode = (terrno != 0) ? terrno : code;
    mError("trans:%d, %s:%d not send since %s, %s", pTrans->id, mndTransStr(pAction->stage), pAction->id, terrstr(),
           detail);

    mndSetTransLastAction(pTrans, pAction);
  }

  TAOS_RETURN(code);
}

static int32_t mndTransExecNullMsg(SMnode *pMnode, STrans *pTrans, STransAction *pAction, bool topHalf) {
  if (!topHalf) return TSDB_CODE_MND_TRANS_CTX_SWITCH;
  pAction->rawWritten = 0;
  pAction->errCode = 0;
  mDebug("trans:%d, %s:%d confirm action executed", pTrans->id, mndTransStr(pAction->stage), pAction->id);

  mndSetTransLastAction(pTrans, pAction);
  return 0;
}

static int32_t mndTransExecSingleAction(SMnode *pMnode, STrans *pTrans, STransAction *pAction, bool topHalf,
                                        bool notSend) {
  if (pAction->actionType == TRANS_ACTION_RAW) {
    return mndTransWriteSingleLog(pMnode, pTrans, pAction, topHalf);
  } else if (pAction->actionType == TRANS_ACTION_MSG) {
    return mndTransSendSingleMsg(pMnode, pTrans, pAction, topHalf, notSend);
  } else {
    return mndTransExecNullMsg(pMnode, pTrans, pAction, topHalf);
  }
}

static int32_t mndTransExecSingleActions(SMnode *pMnode, STrans *pTrans, SArray *pArray, bool topHalf, bool notSend) {
  int32_t numOfActions = taosArrayGetSize(pArray);
  int32_t code = 0;

  for (int32_t action = 0; action < numOfActions; ++action) {
    STransAction *pAction = taosArrayGet(pArray, action);
    if (pTrans->stage == TRN_STAGE_POST_COMMIT_ACTION && pAction->actionType == TRANS_ACTION_RAW) continue;
    code = mndTransExecSingleAction(pMnode, pTrans, pAction, topHalf, notSend);
    if (code != 0) {
      mInfo("trans:%d, action:%d not executed since %s. numOfActions:%d", pTrans->id, action, tstrerror(code),
            numOfActions);
      break;
    }
  }

  return code;
}

static int32_t mndTransExecuteActions(SMnode *pMnode, STrans *pTrans, SArray *pArray, bool topHalf, bool notSend) {
  int32_t numOfActions = taosArrayGetSize(pArray);
  int32_t code = 0;
  if (numOfActions == 0) return 0;

  if ((code = mndTransExecSingleActions(pMnode, pTrans, pArray, topHalf, notSend)) != 0) {
    return code;
  }

  int32_t       numOfExecuted = 0;
  int32_t       errCode = 0;
  STransAction *pErrAction = NULL;
  for (int32_t action = 0; action < numOfActions; ++action) {
    STransAction *pAction = taosArrayGet(pArray, action);
    if (pTrans->stage == TRN_STAGE_POST_COMMIT_ACTION && pAction->actionType == TRANS_ACTION_RAW) {
      numOfExecuted++;
      continue;
    }
    if (pAction->msgReceived || pAction->rawWritten) {
      numOfExecuted++;
      if (pAction->errCode != 0 && pAction->errCode != pAction->acceptableCode) {
        errCode = pAction->errCode;
        pErrAction = pAction;
      }
    } else {
      pErrAction = pAction;
    }
  }

  mndSetTransLastAction(pTrans, pErrAction);

  if (numOfExecuted == numOfActions) {
    if (errCode == 0) {
      mDebug("trans:%d, all %d actions execute successfully", pTrans->id, numOfActions);
      return 0;
    } else {
      mError("trans:%d, all %d actions executed, code:0x%x", pTrans->id, numOfActions, errCode & 0XFFFF);
      mndTransResetActions(pMnode, pTrans, pArray);
      terrno = errCode;
      return errCode;
    }
  } else {
    mDebug("trans:%d, %d of %d actions executed", pTrans->id, numOfExecuted, numOfActions);

    for (int32_t action = 0; action < numOfActions; ++action) {
      STransAction *pAction = taosArrayGet(pArray, action);
      mDebug("trans:%d, %s:%d Sent:%d, Received:%d, errCode:0x%x, acceptableCode:0x%x, retryCode:0x%x", pTrans->id,
             mndTransStr(pAction->stage), pAction->id, pAction->msgSent, pAction->msgReceived, pAction->errCode,
             pAction->acceptableCode, pAction->retryCode);
      if (pAction->msgSent) {
        bool reset = false;
        if (pAction->msgReceived) {
          if (pAction->errCode != 0 && pAction->errCode != pAction->acceptableCode) reset = true;
        } else {
          int64_t timestamp = taosGetTimestampMs();
          if (timestamp - pAction->startTime > TRANS_ACTION_TIMEOUT) reset = true;
        }
        if (reset) {
          mndTransResetAction(pMnode, pTrans, pAction);
          mInfo("trans:%d, %s:%d reset, errCode:%d, startTime:%" PRId64, pTrans->id, mndTransStr(pAction->stage),
                pAction->id, pAction->errCode, pAction->startTime);
        }
      }
    }
    return TSDB_CODE_ACTION_IN_PROGRESS;
  }
}

static int32_t mndTransExecuteRedoActionsParallel(SMnode *pMnode, STrans *pTrans, bool topHalf, bool notSend) {
  int32_t code = mndTransExecuteActions(pMnode, pTrans, pTrans->redoActions, topHalf, notSend);
  if (code != 0 && code != TSDB_CODE_ACTION_IN_PROGRESS && code != TSDB_CODE_MND_TRANS_CTX_SWITCH) {
    mError("trans:%d, failed to execute redoActions since:%s, code:0x%x, in %s", pTrans->id, terrstr(), terrno,
           mndStrExecutionContext(topHalf));
  }
  return code;
}

static int32_t mndTransExecuteUndoActions(SMnode *pMnode, STrans *pTrans, bool topHalf, bool notSend) {
  int32_t code = mndTransExecuteActions(pMnode, pTrans, pTrans->undoActions, topHalf, notSend);
  if (code != 0 && code != TSDB_CODE_ACTION_IN_PROGRESS && code != TSDB_CODE_MND_TRANS_CTX_SWITCH) {
    mError("trans:%d, failed to execute undoActions since %s. in %s", pTrans->id, terrstr(),
           mndStrExecutionContext(topHalf));
  }
  return code;
}

static int32_t mndTransExecuteCommitActions(SMnode *pMnode, STrans *pTrans, bool topHalf, bool hasPostCommit) {
  if (!hasPostCommit) return mndTransExecuteActions(pMnode, pTrans, pTrans->commitActions, topHalf, true);

  // Raft apply writes the catalog on every replica. The leader then dispatches the durable RPCs
  // from POST_COMMIT_ACTION without reapplying the raw writes, including after snapshot restore.
  int32_t numOfActions = taosArrayGetSize(pTrans->commitActions);
  for (int32_t i = 0; i < numOfActions; ++i) {
    STransAction *pAction = taosArrayGet(pTrans->commitActions, i);
    if (pAction->actionType != TRANS_ACTION_RAW) continue;
    int32_t code = mndTransWriteSingleLog(pMnode, pTrans, pAction, topHalf);
    if (code != TSDB_CODE_SUCCESS) return code;
  }
  return TSDB_CODE_SUCCESS;
}

// Zero is the legacy default for a complete batch. Keep it distinct from
// cancellation before the first dispatch without changing the persisted layout.
#define RELOAD_BATCH_NONE_DISPATCHED (-1)

// A leader can disappear after replicating a cursor but before writing its result log.
// Re-emit the last durable receipt on takeover, without resubmitting that stream.
static void mndTransLogReloadProgress(STrans *trans) {
  int32_t pos = trans->appliedReloadStep;
  int32_t total = taosArrayGetSize(trans->redoActions);
  if (pos <= 0 || pos > total || pos == trans->loggedReloadStep) return;
  int32_t accounted = pos;
  if (pos == total && trans->reloadBatchAccounted != 0) {
    accounted = trans->reloadBatchAccounted == RELOAD_BATCH_NONE_DISPATCHED ? 0 : trans->reloadBatchAccounted;
  }
  if (accounted < 0 || accounted > pos) return;
  if (accounted > trans->loggedReloadStep)
    mndLogReloadStepResult(trans, taosArrayGet(trans->redoActions, accounted - 1));
  if (pos == total) mndLogReloadBatchSummary(trans, accounted);
  trans->loggedReloadStep = pos;
}

static int32_t mndTransExecuteActionsSerial(SMnode *pMnode, STrans *pTrans, SArray *pActions, bool topHalf) {
  int32_t code = 0;
  int32_t numOfActions = taosArrayGetSize(pActions);
  if (numOfActions == 0) return code;

  if (pTrans->actionPos >= numOfActions) {
    return code;
  }

  mDebug("trans:%d, execute %d actions serial, begin at action:%d, stage:%s", pTrans->id, numOfActions,
        pTrans->actionPos, mndTransStr(pTrans->stage));

  for (int32_t action = pTrans->actionPos; action < numOfActions; ++action) {
    STransAction *pAction = taosArrayGet(pActions, action);
    if (pAction->stage == TRN_STAGE_REDO_ACTION && mndTransIsOnlineReload(pTrans) &&
        atomic_load_8(&pTrans->reloadCancelRequested)) return TSDB_CODE_STREAM_EXEC_CANCELLED;

    if (pTrans->exec == TRN_EXEC_GROUP_PARALLEL && pAction->groupId > 0) {
      code = TSDB_CODE_ACTION_IN_PROGRESS;
      break;
    }

    mDebug("trans:%d, current action:%d, stage:%s, actionType(1:msg,2:log):%d, msgSent:%d, msgReceived:%d", pTrans->id,
          pTrans->actionPos, mndTransStr(pAction->stage), pAction->actionType, pAction->msgSent, pAction->msgReceived);

    code = mndTransExecSingleAction(pMnode, pTrans, pAction, topHalf, false);
    if (code == 0) {
      if (pAction->msgSent) {
        bool reset = false;
        if (pAction->msgReceived) {
          if (mndCanStopReloadRecovery(pTrans) && atomic_load_8(&pTrans->reloadStopRequested) &&
              !atomic_load_8(&pTrans->reloadSafeStopped))
            pAction->errCode = TSDB_CODE_MND_TRANS_CONFLICT;
          if (pAction->errCode != 0 && pAction->errCode != pAction->acceptableCode) {
            code = pAction->errCode;
            reset = true;
          } else {
            mDebug("trans:%d, %s:%d execute successfully", pTrans->id, mndTransStr(pAction->stage), pAction->id);
          }
        } else {
          int64_t timestamp = taosGetTimestampMs();
          // Retry the same idempotent undo or batch step on a lost reply. Never advance its cursor here.
          bool undo = pAction->msgType == TDMT_MND_STREAM_HANDOFF_UNDO;
          bool retryReload = undo || pAction->msgType == TDMT_MND_RELOAD_STREAM_STEP;
          int64_t timeout = retryReload ? MND_RELOAD_ACTION_RETRY_MS : TRANS_ACTION_TIMEOUT;
          // The local worker can spend longer than the retry interval draining a Trigger.
          // Give its reply a full delivery interval without queuing duplicate probes.
          int64_t since = undo ? TMAX(pAction->startTime, pAction->endTime) : pAction->startTime;
          if (timestamp - since > timeout && (!undo || !mndReloadUndoPending(pMnode, pTrans->reloadUndoMsgId)))
            reset = true;
          code = TSDB_CODE_ACTION_IN_PROGRESS;
        }
        if (reset) {
          mndTransResetAction(pMnode, pTrans, pAction);
          mInfo("trans:%d, %s:%d reset, errCode:%d, startTime:%" PRId64, pTrans->id, mndTransStr(pAction->stage),
                pAction->id, pAction->errCode, pAction->startTime);
        }
      } else if (pAction->rawWritten) {
        if (pAction->errCode != 0 && pAction->errCode != pAction->acceptableCode) {
          code = pAction->errCode;
        } else {
          mInfo("trans:%d, %s:%d was already written", pTrans->id, mndTransStr(pAction->stage), pAction->id);
        }
      } else {
      }
    }

    if (code == 0) {
      pTrans->failedTimes = 0;
    }
    mndSetTransLastAction(pTrans, pAction);
    if (code == TSDB_CODE_MND_TRANS_CTX_SWITCH || code == TSDB_CODE_ACTION_IN_PROGRESS) {
      mInfo(
          "trans:%d, not able to execute current action:%d since %s, stage:%s, actionType(1:msg,2:log):%d, msgSent:%d, "
          "msgReceived:%d",
          pTrans->id, pTrans->actionPos, tstrerror(code), mndTransStr(pAction->stage), pAction->actionType,
          pAction->msgSent, pAction->msgReceived);
    } else if (code != 0) {
      mError(
          "trans:%d, failed to execute current action:%d since %s, stage:%s, actionType(1:msg,2:log):%d, msgSent:%d, "
          "msgReceived:%d",
          pTrans->id, pTrans->actionPos, tstrerror(code), mndTransStr(pAction->stage), pAction->actionType,
          pAction->msgSent, pAction->msgReceived);
    }

    char str[200] = {0};
    if (mndCannotExecuteTransWithInfo(pMnode, topHalf, str, 200)) {
      pTrans->lastErrorNo = code;
      if (pTrans->code == 0) {
        pTrans->code = code;
      }
      mInfo("trans:%d, %s:%d cannot execute next action, stop execution, %s", pTrans->id, mndTransStr(pAction->stage),
            action, str);
      break;
    }

    if (code == 0) {
      pTrans->code = 0;
      // An absent freeze receipt preserves the running original. Replicate the chosen next action
      // with the receipt so a new leader makes the same rollback decision.
      bool skipHandoffStop = pAction->stage == TRN_STAGE_UNDO_ACTION &&
                             pAction->msgType == TDMT_MND_STREAM_HANDOFF_UNDO &&
                             pAction->acceptableCode == TSDB_CODE_NOT_FOUND && pAction->errCode == TSDB_CODE_NOT_FOUND;
      bool cancelBatch = pTrans->conflict == TRN_CONFLICT_RELOAD_BATCH && atomic_load_8(&pTrans->reloadCancelRequested);
      int32_t accounted = action + 1;
      if (cancelBatch) {
        if (mndReloadStepWasSkipped(pAction)) accounted = action;
        pTrans->reloadBatchAccounted = accounted ? accounted : RELOAD_BATCH_NONE_DISPATCHED;
      }
      pTrans->actionPos = cancelBatch ? numOfActions : action + (skipHandoffStop ? 2 : 1);
      mDebug("trans:%d, %s:%d is executed and need sync to other mnodes", pTrans->id, mndTransStr(pAction->stage),
            pAction->id);
      (void)taosThreadMutexUnlock(&pTrans->mutex);
      code = mndTransSync(pMnode, pTrans, NULL);
      (void)taosThreadMutexLock(&pTrans->mutex);
      if (code != 0) {
        pTrans->actionPos = action;
        pTrans->code = terrno;
        mError("trans:%d, %s:%d is executed and failed to sync to other mnodes since %s", pTrans->id,
               mndTransStr(pAction->stage), pAction->id, terrstr());
        break;
      }
      if (pTrans->conflict == TRN_CONFLICT_RELOAD_BATCH) mndTransLogReloadProgress(pTrans);
      if (cancelBatch) {
        mInfo("trans:%d, reload batch cancelled, accounted:%d skipped:%d", pTrans->id, accounted,
              numOfActions - accounted);
        break;
      }
      if (skipHandoffStop) ++action;
    } else if (code == TSDB_CODE_ACTION_IN_PROGRESS) {
      mDebug("trans:%d, %s:%d is in progress and wait it finish", pTrans->id, mndTransStr(pAction->stage), pAction->id);
      break;
    } else if (code == pAction->retryCode || code == TSDB_CODE_SYN_PROPOSE_NOT_READY ||
               code == TSDB_CODE_SYN_RESTORING || code == TSDB_CODE_SYN_NOT_LEADER) {
      mInfo("trans:%d, %s:%d receive code:0x%x(%s) and retry", pTrans->id, mndTransStr(pAction->stage), pAction->id,
            code, tstrerror(code));
      pTrans->lastErrorNo = code;
      // Release the mnode write worker and transaction mutex between reload attempts.
      // The transaction timer resumes the saved cursor.
      if (mndTransIsReload(pTrans)) return TSDB_CODE_ACTION_IN_PROGRESS;
      taosMsleep(300);
      action--;
      continue;
    } else {
      terrno = code;
      pTrans->lastErrorNo = code;
      pTrans->code = code;
      mInfo("trans:%d, %s:%d receive code:0x%x(%s) and wait another schedule, failedTimes:%d", pTrans->id,
            mndTransStr(pAction->stage), pAction->id, code, tstrerror(code), pTrans->failedTimes);
      break;
    }
  }

  return code;
}

static int32_t mndTransExecuteActionsSerialGroup(SMnode *pMnode, STrans *pTrans, SArray *pActions, bool topHalf,
                                                 int32_t groupId, int32_t currentGroup, int32_t groupCount,
                                                 bool notSend, SHashObj *pHash) {
  int32_t code = 0;
  int32_t numOfActions = taosArrayGetSize(pActions);
  if (numOfActions == 0) return code;

  if (groupId <= 0) {
    mError("trans:%d, failed to execute action in serail group, %d", pTrans->id, groupId);
    return TSDB_CODE_INTERNAL_ERROR;
  }

  int32_t *actionPos = taosHashGet(pTrans->groupActionPos, &groupId, sizeof(int32_t));
  if (actionPos == NULL) {
    mError("trans:%d, failed to execute action in serail group, actionPos is null at group %d", pTrans->id, groupId);
    return TSDB_CODE_INTERNAL_ERROR;
  }

  if (*actionPos >= numOfActions) {
    mDebug("trans:%d, this serial group is finished, actionPos:%d >= numOfActions:%d at group %d", pTrans->id,
          *actionPos, numOfActions, groupId);
    return TSDB_CODE_MND_TRANS_GROUP_FINISHED;
  }

  for (int32_t action = *actionPos; action < numOfActions; ++action) {
    STransAction **ppAction = taosArrayGet(pActions, action);
    STransAction  *pAction = *ppAction;

    if (notSend && !pAction->msgSent) {
      mInfo(
          "trans:%d, %s:%d (%d/%d at group %d) skip to execute, current state(actionType(1:msg,2:log):%d, "
          "msgSent:%d, msgReceived:%d), transaction(action pos:%d)",
          pTrans->id, mndTransStr(pTrans->stage), pAction->id, action, numOfActions, groupId, pAction->actionType,
          pAction->msgSent, pAction->msgReceived, pTrans->actionPos);
      code = TSDB_CODE_ACTION_IN_PROGRESS;
      break;
    }

    mDebug(
        "trans:%d, %s:%d (%d/%d at group %d) begin to execute, current state(actionType(1:msg,2:log):%d, "
        "msgSent:%d, msgReceived:%d), transaction(action pos:%d)",
        pTrans->id, mndTransStr(pTrans->stage), pAction->id, action, numOfActions, groupId, pAction->actionType,
        pAction->msgSent, pAction->msgReceived, pTrans->actionPos);

    code = mndTransExecSingleAction(pMnode, pTrans, pAction, topHalf, false);
    if (code == 0) {
      if (pAction->msgSent) {
        if (pAction->msgReceived) {
          if (pAction->errCode != 0 && pAction->errCode != pAction->acceptableCode) {
            code = pAction->errCode;
            mndTransResetAction(pMnode, pTrans, pAction);
          } else {
            mDebug("trans:%d, %s:%d (%d/%d at group %d) successfully executed", pTrans->id, mndTransStr(pAction->stage),
                  pAction->id, action, numOfActions, groupId);
          }
        } else {
          code = TSDB_CODE_ACTION_IN_PROGRESS;
        }
        int8_t *msgSent = taosHashGet(pHash, &pAction->id, sizeof(int32_t));
        if (msgSent != NULL) {
          *msgSent = pAction->msgSent;
          mDebug("trans:%d, action:%d, set tmp msgSent:%d", pTrans->id, pAction->id, pAction->msgSent);
        } else {
          mWarn("trans:%d, action:%d, failed set tmp msgSent:%d", pTrans->id, pAction->id, pAction->msgSent);
        }
      } else if (pAction->rawWritten) {
        if (pAction->errCode != 0 && pAction->errCode != pAction->acceptableCode) {
          code = pAction->errCode;
        } else {
          mInfo("trans:%d, %s:%d was already written", pTrans->id, mndTransStr(pAction->stage), pAction->id);
        }
      } else {
      }
    }

    if (code == 0) {
      pTrans->failedTimes = 0;
    }
    mndSetTransLastAction(pTrans, pAction);

    char str[200] = {0};
    if (mndCannotExecuteTransWithInfo(pMnode, topHalf, str, 200)) {
      pTrans->lastErrorNo = code;
      if (pTrans->code == 0) {
        pTrans->code = code;
      }
      if (code == TSDB_CODE_MND_TRANS_CTX_SWITCH) {
        mInfo(
            "trans:%d, %s:%d (%d/%d at group %d) not able to execute since %s, current state("
            "actionType(1:msg,2:log):%d, msgSent:%d, msgReceived:%d)",
            pTrans->id, mndTransStr(pAction->stage), pAction->id, action, numOfActions, groupId, tstrerror(code),
            pAction->actionType, pAction->msgSent, pAction->msgReceived);
      } else if (code != 0 && code != TSDB_CODE_ACTION_IN_PROGRESS) {
        mError(
            "trans:%d, %s:%d (%d/%d at group %d) failed to execute since %s, current action("
            "actionType(1:msg,2:log):%d, msgSent:%d, msgReceived:%d)",
            pTrans->id, mndTransStr(pAction->stage), pAction->id, action, numOfActions, groupId, tstrerror(code),
            pAction->actionType, pAction->msgSent, pAction->msgReceived);
      }
      mInfo("trans:%d, %s:%d (%d/%d at group %d) cannot execute next action, stop this group execution, %s", pTrans->id,
            mndTransStr(pAction->stage), pAction->id, action, numOfActions, groupId, str);
      break;
    }

    if (code == 0) {
      pTrans->code = 0;
      pTrans->actionPos++;
      (*actionPos)++;
      mDebug("trans:%d, %s:%d is finished and need sync to other mnodes", pTrans->id, mndTransStr(pAction->stage),
            pAction->id);
      (void)taosThreadMutexUnlock(&pTrans->mutex);
      code = mndTransSync(pMnode, pTrans, NULL);
      (void)taosThreadMutexLock(&pTrans->mutex);
      mDebug("trans:%d, try to reset all action msgSent except:%d", pTrans->id, pAction->id);
      for (int32_t i = 0; i < taosArrayGetSize(pTrans->redoActions); ++i) {
        STransAction *pTmpAction = taosArrayGet(pTrans->redoActions, i);
        int8_t       *msgSent = taosHashGet(pHash, &pTmpAction->id, sizeof(int32_t));
        if (pTmpAction->id != pAction->id && pTmpAction->msgSent != *msgSent) {
          pTmpAction->msgSent = *msgSent;
          mDebug("trans:%d, action:%d, reset msgSent:%d", pTrans->id, pTmpAction->id, *msgSent);
        }
      }
      if (code != 0) {
        pTrans->actionPos--;
        (*actionPos)--;
        pTrans->code = terrno;
        mError("trans:%d, %s:%d is executed and failed to sync to other mnodes since %s", pTrans->id,
               mndTransStr(pAction->stage), pAction->id, terrstr());
        break;
      }
    } else if (code == TSDB_CODE_ACTION_IN_PROGRESS) {
      mDebug("trans:%d, %s:%d is executed and still in progress and wait it finish", pTrans->id,
            mndTransStr(pAction->stage), pAction->id);
      break;
    } else if (code == pAction->retryCode || code == TSDB_CODE_SYN_PROPOSE_NOT_READY ||
               code == TSDB_CODE_SYN_RESTORING || code == TSDB_CODE_SYN_NOT_LEADER) {
      mInfo("trans:%d, %s:%d receive code:0x%x(%s) and retry", pTrans->id, mndTransStr(pAction->stage), pAction->id,
            code, tstrerror(code));
      pTrans->lastErrorNo = code;
      taosMsleep(300);
      action--;
      continue;
    } else {
      terrno = code;
      pTrans->lastErrorNo = code;
      pTrans->code = code;
      mInfo("trans:%d, %s:%d receive code:0x%x(%s) and wait another schedule, failedTimes:%d", pTrans->id,
            mndTransStr(pAction->stage), pAction->id, code, tstrerror(code), pTrans->failedTimes);
      break;
    }
  }

  return code;
}

static int32_t mndTransExecuteRedoActionsSerial(SMnode *pMnode, STrans *pTrans, bool topHalf) {
  int32_t code = TSDB_CODE_ACTION_IN_PROGRESS;
  (void)taosThreadMutexLock(&pTrans->mutex);
  if (pTrans->stage == TRN_STAGE_REDO_ACTION) {
    if (pTrans->conflict == TRN_CONFLICT_RELOAD_BATCH && topHalf && mndIsLeader(pMnode))
      mndTransLogReloadProgress(pTrans);
    code = mndTransExecuteActionsSerial(pMnode, pTrans, pTrans->redoActions, topHalf);
  }
  (void)taosThreadMutexUnlock(&pTrans->mutex);
  return code;
}

static int32_t mndTransExecuteRedoActionGroup(SMnode *pMnode, STrans *pTrans, bool topHalf, bool notSend) {
  int32_t total_code = TSDB_CODE_ACTION_IN_PROGRESS;
  int32_t code = 0;
  int32_t successCount = 0;
  int32_t groupCount = taosHashGetSize(pTrans->redoGroupActions);

  SHashObj *pHash = taosHashInit(16, taosGetDefaultHashFunction(TSDB_DATA_TYPE_INT), false, HASH_ENTRY_LOCK);
  if(pHash == NULL){
    mError("trans:%d, failed to init hash since %s", pTrans->id, terrstr());
    return -1;
  }
  for (int32_t i = 0; i < taosArrayGetSize(pTrans->redoActions); ++i) {
    STransAction *pAction = taosArrayGet(pTrans->redoActions, i);
    int32_t       code = taosHashPut(pHash, &pAction->id, sizeof(int32_t), &pAction->msgSent, sizeof(int8_t));
    if (code != 0) mError("trans:%d, failed to put hash since %s", pTrans->id, tstrerror(code));
  }
  mTrace("trans:%d, temp save all action msgSent", pTrans->id);

  int32_t parallelNum = pTrans->groupParallelNum;
  int32_t activeCount = 0;

  if (parallelNum > 0) {
    void *pCountIter = taosHashIterate(pTrans->redoGroupActions, NULL);
    while (pCountIter) {
      SArray **actions = pCountIter;
      size_t   kLen = 0;
      int32_t *gid = taosHashGetKey(pCountIter, &kLen);
      int32_t  numActions = taosArrayGetSize(*actions);
      int32_t *pos = taosHashGet(pTrans->groupActionPos, gid, sizeof(int32_t));
      int32_t  groupPos = (pos != NULL) ? *pos : 0;

      if (groupPos > 0 && groupPos < numActions) {
        // mInfo("trans:%d, add active1 %d", pTrans->id, activeCount);
        activeCount++;
      } else if (groupPos == 0 && numActions > 0) {
        STransAction **ppFirst = taosArrayGet(*actions, 0);
        if (ppFirst != NULL && (*ppFirst)->msgSent) {
          // mInfo("trans:%d, add active2 %d", pTrans->id, activeCount);
          activeCount++;
        }
      }
      pCountIter = taosHashIterate(pTrans->redoGroupActions, pCountIter);
    }
    // mInfo("trans:%d, execute redo action group, group parallel limit:%d, active groups:%d", pTrans->id, parallelNum,
    //       activeCount);
  }

  mDebug("trans:%d, redo action group begin to execute, total group count:%d, group parallel limit:%d, active groups:%d",
        pTrans->id, groupCount, parallelNum, activeCount);
  void   *pIter = taosHashIterate(pTrans->redoGroupActions, NULL);
  int32_t currentGroup = 1;
  while (pIter) {
    SArray **redoActions = pIter;
    size_t   keyLen = 0;
    int32_t *key = taosHashGetKey(pIter, &keyLen);
    int32_t  actionCount = taosArrayGetSize(*redoActions);

    if (parallelNum > 0) {
      int32_t *pos = taosHashGet(pTrans->groupActionPos, key, sizeof(int32_t));
      int32_t  groupPos = (pos != NULL) ? *pos : 0;
      if (groupPos == 0) {
        STransAction **ppFirst = taosArrayGet(*redoActions, 0);
        if (ppFirst == NULL || !(*ppFirst)->msgSent) {
          // This group is pending (not yet started)
          if (activeCount >= parallelNum) {
            mInfo("trans:%d, group:%d/%d(%d) skipped, parallel limit reached (active:%d, limit:%d)", pTrans->id,
                  currentGroup, groupCount, *key, activeCount, parallelNum);
            currentGroup++;
            pIter = taosHashIterate(pTrans->redoGroupActions, pIter);
            continue;
          }
          // About to start a new group, count it as active
          mDebug("trans:%d, About to start a new group, activeCount:%d", pTrans->id, activeCount);
          activeCount++;
        }
      }
    }

    mDebug("trans:%d, group:%d/%d(%d) begin to execute, current group(action count:%d) transaction(action pos:%d)",
          pTrans->id, currentGroup, groupCount, *key, actionCount, pTrans->actionPos);
    code = mndTransExecuteActionsSerialGroup(pMnode, pTrans, *redoActions, topHalf, *key, currentGroup, groupCount,
                                             notSend, pHash);
    if (code == TSDB_CODE_MND_TRANS_CTX_SWITCH) {
      mInfo("trans:%d, group:%d/%d(%d) not able to execute, code:%s", pTrans->id, currentGroup, groupCount, *key,
            tstrerror(code));
    } else if (code == TSDB_CODE_ACTION_IN_PROGRESS) {
      mDebug("trans:%d, group:%d/%d(%d) is executed and still in progress", pTrans->id, currentGroup, groupCount, *key);
    } else if (code == TSDB_CODE_MND_TRANS_GROUP_FINISHED) {
      successCount++;
      mDebug("trans:%d, group:%d/%d(%d) is finished, successCount:%d, activeCount:%d", pTrans->id, currentGroup,
            groupCount, *key, successCount, activeCount);
      // if (parallelNum > 0 && activeCount > 0) activeCount--;
    } else if (code != 0) {
      mError("trans:%d, group:%d/%d(%d) failed to execute, code:%s", pTrans->id, currentGroup, groupCount, *key,
             tstrerror(code));
    } else {
      successCount++;
      mInfo("trans:%d, group:%d/%d(%d) is finished, successCount:%d, code:%d, activeCount:%d", pTrans->id, currentGroup,
            groupCount, *key, successCount, code, activeCount);
      // if (parallelNum > 0 && activeCount > 0) activeCount--;
    }
    currentGroup++;
    pIter = taosHashIterate(pTrans->redoGroupActions, pIter);

    activeCount = 0;
    if (parallelNum > 0) {
      void *pCountIter = taosHashIterate(pTrans->redoGroupActions, NULL);
      while (pCountIter) {
        SArray **actions = pCountIter;
        size_t   kLen = 0;
        int32_t *gid = taosHashGetKey(pCountIter, &kLen);
        int32_t  numActions = taosArrayGetSize(*actions);
        int32_t *pos = taosHashGet(pTrans->groupActionPos, gid, sizeof(int32_t));
        int32_t  groupPos = (pos != NULL) ? *pos : 0;

        if (groupPos > 0 && groupPos < numActions) {
          // mInfo("trans:%d, add active1 %d", pTrans->id, activeCount);
          activeCount++;
        } else if (groupPos == 0 && numActions > 0) {
          STransAction **ppFirst = taosArrayGet(*actions, 0);
          if (ppFirst != NULL && (*ppFirst)->msgSent) {
            // mInfo("trans:%d, add active2 %d", pTrans->id, activeCount);
            activeCount++;
          }
        }
        pCountIter = taosHashIterate(pTrans->redoGroupActions, pCountIter);
      }
      mDebug("trans:%d, group parallel limit:%d, active groups:%d", pTrans->id, parallelNum, activeCount);
    }
  }

  taosHashCleanup(pHash);

  if (successCount == groupCount) {
    total_code = 0;
  } else {
    mDebug("trans:%d, redo action group is executed, %d of %d groups are executed", pTrans->id, successCount, groupCount);
  }

  return total_code;
}

static int32_t mndTransExecuteRedoActionsGroupParallel(SMnode *pMnode, STrans *pTrans, bool topHalf, bool notSend) {
  int32_t code = TSDB_CODE_ACTION_IN_PROGRESS;
  (void)taosThreadMutexLock(&pTrans->mutex);

  if (pTrans->stage == TRN_STAGE_REDO_ACTION) {
    int32_t numOfActions = taosArrayGetSize(pTrans->redoActions);
    if (numOfActions == 0 || pTrans->actionPos >= numOfActions) {
      code = 0;
    } else {
      STransAction *pAction = taosArrayGet(pTrans->redoActions, pTrans->actionPos);
      if (pAction != NULL && pAction->groupId == -1) {
        code = mndTransExecuteActionsSerial(pMnode, pTrans, pTrans->redoActions, topHalf);
      } else {
        code = mndTransExecuteRedoActionGroup(pMnode, pTrans, topHalf, notSend);
        if (code == 0) {
          if (pTrans->actionPos < numOfActions) {
            code = TSDB_CODE_ACTION_IN_PROGRESS;
          }
        }
      }
    }
  }

  (void)taosThreadMutexUnlock(&pTrans->mutex);

  return code;
}

static int32_t mndTransExecuteUndoActionsSerial(SMnode *pMnode, STrans *pTrans, bool topHalf) {
  int32_t code = TSDB_CODE_ACTION_IN_PROGRESS;
  (void)taosThreadMutexLock(&pTrans->mutex);
  if (pTrans->stage == TRN_STAGE_UNDO_ACTION) {
    code = mndTransExecuteActionsSerial(pMnode, pTrans, pTrans->undoActions, topHalf);
  }
  (void)taosThreadMutexUnlock(&pTrans->mutex);
  return code;
}

bool mndTransPerformPrepareStage(SMnode *pMnode, STrans *pTrans, bool topHalf) {
  bool    continueExec = true;
  int32_t code = 0;
  terrno = 0;

  int32_t numOfActions = taosArrayGetSize(pTrans->prepareActions);
  if (numOfActions == 0) goto _OVER;

  mDebug("trans:%d, execute %d prepare actions.", pTrans->id, numOfActions);

  for (int32_t action = 0; action < numOfActions; ++action) {
    STransAction *pAction = taosArrayGet(pTrans->prepareActions, action);
    code = mndTransExecSingleAction(pMnode, pTrans, pAction, topHalf, true);
    if (code != 0) {
      terrno = code;
      mError("trans:%d, failed to execute prepare action:%d, numOfActions:%d, since %s", pTrans->id, action,
             numOfActions, tstrerror(code));
      return false;
    }
  }

_OVER:
  pTrans->stage = TRN_STAGE_REDO_ACTION;
  mInfo("trans:%d, stage from prepare to redoAction", pTrans->id);
  return continueExec;
}

static bool mndTransPerformRedoActionStage(SMnode *pMnode, STrans *pTrans, bool topHalf, bool notSend) {
  bool    continueExec = true;
  int32_t code = 0;
  terrno = 0;

  if (pTrans->exec == TRN_EXEC_SERIAL) {
    code = mndTransExecuteRedoActionsSerial(pMnode, pTrans, topHalf);
  } else if (pTrans->exec == TRN_EXEC_PARALLEL) {
    code = mndTransExecuteRedoActionsParallel(pMnode, pTrans, topHalf, notSend);
  } else if (pTrans->exec == TRN_EXEC_GROUP_PARALLEL) {
    code = mndTransExecuteRedoActionsGroupParallel(pMnode, pTrans, topHalf, notSend);
  } else {
    code = TSDB_CODE_INTERNAL_ERROR;
  }

  bool onlineReload = mndTransIsOnlineReload(pTrans);
  // A new leader can resume after the final redo cursor was replicated but before COMMIT.
  if (!code && onlineReload && atomic_load_8(&pTrans->reloadCancelRequested)) code = TSDB_CODE_STREAM_EXEC_CANCELLED;
  if (code == TSDB_CODE_STREAM_EXEC_CANCELLED && onlineReload && mndTransIsInSyncContext(topHalf)) return false;

  // The handoff handler normally enforces the same deadline on negative replies.
  // Also time out a forward RPC that never replied, then resolve its outcome in undo.
  if (onlineReload && topHalf && code == TSDB_CODE_ACTION_IN_PROGRESS && pTrans->createdTime > 0 &&
      taosGetTimestampMs() - pTrans->createdTime > MND_RELOAD_FORWARD_WAIT_MS) {
    code = TSDB_CODE_TIMEOUT_ERROR;
  }

  if (code != 0 && code != TSDB_CODE_MND_TRANS_CTX_SWITCH && code != TSDB_CODE_ACTION_IN_PROGRESS &&
      mndTransIsInSyncContext(topHalf)) {
    pTrans->lastErrorNo = code;
    pTrans->code = code;
    mInfo(
        "trans:%d, failed to execute, will retry redo action stage in 100 ms , in %s, "
        "continueExec:%d, code:%s",
        pTrans->id, mndStrExecutionContext(topHalf), continueExec, tstrerror(code));
    taosMsleep(100);
    return true;
  } else {
    if (mndCannotExecuteTrans(pMnode, topHalf)) {
      mInfo("trans:%d, cannot continue to execute redo action stage in %s, continueExec:%d, code:%s", pTrans->id,
            mndStrExecutionContext(topHalf), continueExec, tstrerror(code));
      return false;
    }
  }
  terrno = code;

  if (code == 0) {
    pTrans->code = 0;
    pTrans->stage = TRN_STAGE_COMMIT;
    mInfo("trans:%d, stage from redoAction to commit", pTrans->id);
    continueExec = true;
  } else if (code == TSDB_CODE_ACTION_IN_PROGRESS || code == TSDB_CODE_MND_TRANS_CTX_SWITCH) {
    mInfo("trans:%d, stage keep on redoAction since %s", pTrans->id, tstrerror(code));
    continueExec = false;
  } else {
    pTrans->failedTimes++;
    pTrans->code = terrno;
    if (pTrans->policy == TRN_POLICY_ROLLBACK) {
      // Reload retries already yield to the timer. A stale probe error must not delay cancellation or timeout.
      if (!onlineReload && pTrans->lastAction != 0) {
        STransAction *pAction = taosArrayGet(pTrans->redoActions, pTrans->lastAction);
        if (pAction->retryCode != 0 && pAction->retryCode == pAction->errCode) {
          if (pTrans->failedTimes < 6) {
            mError("trans:%d, stage keep on redoAction since action:%d code:0x%x not 0x%x, failedTimes:%d", pTrans->id,
                   pTrans->lastAction, pTrans->code, pAction->retryCode, pTrans->failedTimes);
            taosMsleep(1000);
            continueExec = true;
            return true;
          }
        }
      }

      if (mndTransIsOnlineReload(pTrans)) {
        // Syncing the next action position can fail after the remote action returned success.
        // Undo clears the transient transaction code; keep the reason in the replicated redo log.
        int32_t pos = pTrans->actionPos;
        if (pos > 0 && pos == taosArrayGetSize(pTrans->redoActions)) --pos;
        STransAction *failed = taosArrayGet(pTrans->redoActions, pos);
        if (failed) failed->errCode = code;
        atomic_store_64(&pTrans->reloadRollbackAt, taosGetTimestampMs());
      }
      pTrans->stage = TRN_STAGE_ROLLBACK;
      pTrans->actionPos = 0;
      mError("trans:%d, stage from redoAction to rollback since %s, and set actionPos to %d", pTrans->id, terrstr(),
             pTrans->actionPos);
      continueExec = true;
    } else {
      mError("trans:%d, stage keep on redoAction since %s, failedTimes:%d", pTrans->id, terrstr(), pTrans->failedTimes);
      continueExec = false;
    }
  }

  return continueExec;
}

// execute in trans context
static bool mndTransPerformCommitStage(SMnode *pMnode, STrans *pTrans, bool topHalf) {
  if (mndCannotExecuteTrans(pMnode, topHalf)) return false;

  bool    continueExec = true;
  int32_t code = mndTransCommit(pMnode, pTrans);

  if (code == 0) {
    // Raft may have applied a cancellation before this commit proposal and redirected it to undo.
    if (mndTransIsOnlineReload(pTrans) && pTrans->stage == TRN_STAGE_UNDO_ACTION) return true;
    pTrans->code = 0;
    if (pTrans->stage == TRN_STAGE_COMMIT) pTrans->stage = TRN_STAGE_COMMIT_ACTION;
    mInfo("trans:%d, stage from commit to commitAction", pTrans->id);
    continueExec = true;
  } else {
    pTrans->code = terrno;
    pTrans->failedTimes++;
    mError("trans:%d, stage keep on commit since %s, failedTimes:%d", pTrans->id, terrstr(), pTrans->failedTimes);
    continueExec = false;
  }

  return continueExec;
}

static bool mndTransHasPostCommitActions(const STrans *pTrans) {
  for (int32_t i = 0; i < taosArrayGetSize(pTrans->commitActions); ++i) {
    STransAction *pAction = taosArrayGet(pTrans->commitActions, i);
    if (pAction->actionType == TRANS_ACTION_MSG) {
      return true;
    }
  }
  return false;
}

static bool mndTransWaitsForVnodeCommit(const STrans *pTrans) {
  for (int32_t i = 0; i < taosArrayGetSize(pTrans->commitActions); ++i) {
    const STransAction *pAction = taosArrayGet(pTrans->commitActions, i);
    if (pAction->actionType == TRANS_ACTION_MSG && pAction->msgType == TDMT_VND_TXN_COMMIT) return true;
  }
  return false;
}

static bool mndTransPerformCommitActionStage(SMnode *pMnode, STrans *pTrans, bool topHalf) {
  if (mndTransWaitsForVnodeCommit(pTrans)) {
    pTrans->stage = TRN_STAGE_POST_COMMIT_ACTION;
    mDebug("trans:%d defers catalog publication until vnode commit", pTrans->id);
    return true;
  }
  bool hasPostCommit = mndTransHasPostCommitActions(pTrans);
  bool continueExec = true;
  int32_t code = mndTransExecuteCommitActions(pMnode, pTrans, topHalf, hasPostCommit);

  if (code == 0) {
    pTrans->code = 0;
    pTrans->stage = hasPostCommit ? TRN_STAGE_POST_COMMIT_ACTION : TRN_STAGE_FINISH;
    mInfo("trans:%d, stage from commitAction to %s", pTrans->id, mndTransStr(pTrans->stage));
    continueExec = true;
  } else if (code == TSDB_CODE_MND_TRANS_CTX_SWITCH && topHalf) {
    pTrans->code = 0;
    pTrans->stage = TRN_STAGE_COMMIT;
    mInfo("trans:%d, back to commit stage", pTrans->id);
    continueExec = true;
  } else {
    pTrans->code = terrno;
    pTrans->failedTimes++;
    mError("trans:%d, stage keep on commitAction since %s, failedTimes:%d", pTrans->id, terrstr(), pTrans->failedTimes);
    continueExec = false;
  }

  return continueExec;
}

static bool mndTransPerformUndoActionStage(SMnode *pMnode, STrans *pTrans, bool topHalf, bool notSend) {
  bool    continueExec = true;
  int32_t code = 0;

  if (pTrans->exec == TRN_EXEC_SERIAL) {
    code = mndTransExecuteUndoActionsSerial(pMnode, pTrans, topHalf);
  } else {
    code = mndTransExecuteUndoActions(pMnode, pTrans, topHalf, notSend);
  }

  if (mndCannotExecuteTrans(pMnode, topHalf)) return false;
  terrno = code;

  if (code == 0) {
    // A lost RPC handle must not erase the only durable copy of a failed batch step.
    if (pTrans->originRpcType == TDMT_MND_RELOAD_STREAM_STEP && mndReloadStepNeedsReceipt(pMnode, pTrans)) return false;
    pTrans->stage = TRN_STAGE_PRE_FINISH;
    mInfo("trans:%d, stage from undoAction to pre-finish", pTrans->id);
    continueExec = true;
  } else if (code == TSDB_CODE_ACTION_IN_PROGRESS || code == TSDB_CODE_MND_TRANS_CTX_SWITCH) {
    mInfo("trans:%d, stage keep on undoAction since %s", pTrans->id, tstrerror(code));
    continueExec = false;
  } else {
    pTrans->failedTimes++;
    mError("trans:%d, stage keep on undoAction since %s, failedTimes:%d", pTrans->id, terrstr(), pTrans->failedTimes);
    continueExec = false;
  }

  return continueExec;
}

static bool mndTransPerformPostCommitActionStage(SMnode *pMnode, STrans *pTrans, bool topHalf, bool notSend) {
  if (mndCannotExecuteTrans(pMnode, topHalf)) return false;

  bool waitsForVnodeCommit = mndTransWaitsForVnodeCommit(pTrans);
  if (waitsForVnodeCommit && notSend) return false;
  if (!notSend && !waitsForVnodeCommit && pTrans->stopFunc == TRANS_STOP_FUNC_STREAM_DROP_BATCH) {
    mndTransPublishStreamBeforeRsp(pMnode->pSdb, pTrans);
  }
  int32_t code = mndTransExecuteActions(pMnode, pTrans, pTrans->commitActions, topHalf, notSend);
  if (code != TSDB_CODE_SUCCESS) {
    if (code != TSDB_CODE_ACTION_IN_PROGRESS && code != TSDB_CODE_MND_TRANS_CTX_SWITCH) {
      pTrans->failedTimes++;
      mWarn("trans:%d, retrying post-commit actions after %s", pTrans->id, tstrerror(code));
    }
    return false;
  }

  pTrans->code = 0;
  pTrans->postCommitDone = waitsForVnodeCommit;
  pTrans->stage = TRN_STAGE_PRE_FINISH;
  mInfo("trans:%d, stage from postCommitAction to pre-finish", pTrans->id);
  return true;
}

// in trans context
static bool mndTransPerformRollbackStage(SMnode *pMnode, STrans *pTrans, bool topHalf) {
  if (mndCannotExecuteTrans(pMnode, topHalf)) return false;

  bool    continueExec = true;
  int32_t code = mndTransRollback(pMnode, pTrans);

  if (code == 0) {
    pTrans->stage = TRN_STAGE_UNDO_ACTION;
    continueExec = true;
  } else {
    pTrans->failedTimes++;
    mError("trans:%d, stage keep on rollback since %s, failedTimes:%d", pTrans->id, terrstr(), pTrans->failedTimes);
    continueExec = false;
  }

  return continueExec;
}

// excute in trans context
static bool mndTransPerformPreFinishStage(SMnode *pMnode, STrans *pTrans, bool topHalf) {
  if (mndCannotExecuteTrans(pMnode, topHalf)) return false;

  bool    continueExec = true;
  int32_t code = mndTransPreFinish(pMnode, pTrans);

  if (code == 0) {
    pTrans->stage = TRN_STAGE_FINISH;
    mInfo("trans:%d, stage from pre-finish to finish", pTrans->id);
    continueExec = true;
  } else {
    pTrans->failedTimes++;
    mError("trans:%d, stage keep on pre-finish since %s, failedTimes:%d", pTrans->id, terrstr(), pTrans->failedTimes);
    continueExec = false;
  }

  return continueExec;
}

static int32_t mndTransRemoveFinished(SMnode *pMnode, STrans *pTrans) {
  SSdbRaw *pRaw = mndTransEncode(pTrans);
  if (pRaw == NULL) {
    mError("trans:%d, failed to encode while finish trans since %s", pTrans->id, terrstr());
    return terrno != 0 ? terrno : TSDB_CODE_MND_RETURN_VALUE_NULL;
  }
  int32_t code = sdbSetRawStatus(pRaw, SDB_STATUS_DROPPED);
  if (code != 0) {
    sdbFreeRaw(pRaw);
    return code;
  }

  code = sdbWrite(pMnode->pSdb, pRaw);
  if (code != 0) {
    mError("trans:%d, failed to write sdb since %s", pTrans->id, terrstr());
  } else if (mndTransIsStreamStopCallback(pTrans->stopFunc)) {
    mndTransPublishStreamBeforeRsp(pMnode->pSdb, pTrans);
  } else if (mndTransIsXnode(pTrans) && pTrans->code == 0) {
    mndXnodeCommitted(pMnode, pTrans->commitActions);
  }

  mInfo("trans:%d, execute finished, code:0x%x, failedTimes:%d createTime:%" PRId64, pTrans->id, pTrans->code,
        pTrans->failedTimes, pTrans->createdTime);

  const char *keyOpCategory = mndKeyOpLookupCategory(pTrans->opername);
  if (keyOpCategory != NULL) {
    const char *keyOpPhase = (pTrans->code == 0) ? KEYOP_PHASE_END : KEYOP_PHASE_FAIL;
    mInfo(KEYOP_TAG_FMT "trans:%d, category:%s, code:0x%x, failedTimes:%d", keyOpCategory, keyOpPhase,
          pTrans->id, keyOpCategory, pTrans->code, pTrans->failedTimes);
  }

  return code;
}

static bool mndTransPerformFinishStage(SMnode *pMnode, STrans *pTrans, bool topHalf) {
  if (!topHalf) (void)mndTransRemoveFinished(pMnode, pTrans);
  return false;
}

static void mndTransExecuteImp(SMnode *pMnode, STrans *pTrans, bool topHalf, bool notSend) {
  bool continueExec = true;

  while (continueExec) {
    mDebug("trans:%d, continue to execute stage:%s in %s, createTime:%" PRId64, pTrans->id,
          mndTransStr(pTrans->stage), mndStrExecutionContext(topHalf), pTrans->createdTime);
    pTrans->lastExecTime = taosGetTimestampMs();
    switch (pTrans->stage) {
      case TRN_STAGE_PREPARE:
        continueExec = mndTransPerformPrepareStage(pMnode, pTrans, topHalf);
        break;
      case TRN_STAGE_REDO_ACTION:
        continueExec = mndTransPerformRedoActionStage(pMnode, pTrans, topHalf, notSend);
        break;
      case TRN_STAGE_COMMIT:
        continueExec = mndTransPerformCommitStage(pMnode, pTrans, topHalf);
        break;
      case TRN_STAGE_COMMIT_ACTION:
        continueExec = mndTransPerformCommitActionStage(pMnode, pTrans, topHalf);
        break;
      case TRN_STAGE_POST_COMMIT_ACTION:
        continueExec = mndTransPerformPostCommitActionStage(pMnode, pTrans, topHalf, notSend);
        break;
      case TRN_STAGE_ROLLBACK:
        continueExec = mndTransPerformRollbackStage(pMnode, pTrans, topHalf);
        break;
      case TRN_STAGE_UNDO_ACTION:
        continueExec = mndTransPerformUndoActionStage(pMnode, pTrans, topHalf, notSend);
        break;
      case TRN_STAGE_PRE_FINISH:
        continueExec = mndTransPerformPreFinishStage(pMnode, pTrans, topHalf);
        break;
      case TRN_STAGE_FINISH:
        continueExec = mndTransPerformFinishStage(pMnode, pTrans, topHalf);
        break;
      default:
        continueExec = false;
        break;
    }
  }

  mndTransSendRpcRsp(pMnode, pTrans);
}

// start trans, pullup, receive rsp, kill
void mndTransExecute(SMnode *pMnode, STrans *pTrans, bool notSend) {
  if (pTrans == NULL || mndTransRequireWriteContext(pTrans) != 0) return;
  mndTransExecuteImp(pMnode, pTrans, true, notSend);
}

void mndTransRefresh(SMnode *pMnode, STrans *pTrans) {
  if (pTrans == NULL || mndTransIsXnode(pTrans)) return;
  mndTransExecuteImp(pMnode, pTrans, false, false);
}

// The committed actionPos selects exactly one serial action. Only the
// writer can advance it by proposing the next position. Prepare and commit
// logs, in contrast, are applied together even for serial transactions.
static int32_t mndTransApplyXnodeLogs(SMnode *pMnode, STrans *pTrans, SArray *logs, bool serial) {
  int32_t first = serial ? pTrans->actionPos : 0;
  int32_t end = taosArrayGetSize(logs);
  if (first < 0 || first > end) return TSDB_CODE_MND_TRANS_INVALID_STAGE;
  if (serial && first < end) end = first + 1;
  for (int32_t pos = first; pos < end; ++pos) {
    STransAction *action = taosArrayGet(logs, pos);
    if (action == NULL || action->actionType != TRANS_ACTION_RAW || action->pRaw == NULL) {
      return TSDB_CODE_MND_TRANS_INVALID_STAGE;
    }
    TAOS_CHECK_RETURN(mndTransWriteSingleLog(pMnode, pTrans, action, false));
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t mndTransApplyXnode(SMnode *pMnode, STrans *pTrans) {
  bool serial = pTrans->exec == TRN_EXEC_SERIAL;
  if (!serial && pTrans->exec != TRN_EXEC_PARALLEL) return TSDB_CODE_MND_TRANS_INVALID_STAGE;
  if (pTrans->stage == TRN_STAGE_PREPARE) {
    TAOS_CHECK_RETURN(mndTransApplyXnodeLogs(pMnode, pTrans, pTrans->prepareActions, false));
    pTrans->stage = TRN_STAGE_REDO_ACTION;
  }
  // SDB insert/update maps committed COMMIT, ROLLBACK and PRE_FINISH
  // records to COMMIT_ACTION, UNDO_ACTION and FINISH respectively.
  switch (pTrans->stage) {
    case TRN_STAGE_REDO_ACTION:
      return mndTransApplyXnodeLogs(pMnode, pTrans, pTrans->redoActions, serial);
    case TRN_STAGE_UNDO_ACTION:
      return mndTransApplyXnodeLogs(pMnode, pTrans, pTrans->undoActions, serial);
    case TRN_STAGE_COMMIT_ACTION:
      TAOS_CHECK_RETURN(mndTransApplyXnodeLogs(pMnode, pTrans, pTrans->commitActions, false));
      break;
    case TRN_STAGE_FINISH:
      break;
    default:
      return TSDB_CODE_MND_TRANS_INVALID_STAGE;
  }

  ETrnStage retry = pTrans->stage == TRN_STAGE_FINISH ? TRN_STAGE_PRE_FINISH : TRN_STAGE_COMMIT;
  pTrans->stage = TRN_STAGE_FINISH;
  int32_t code = mndTransRemoveFinished(pMnode, pTrans);
  if (code != 0) pTrans->stage = retry;
  return code;
}

int32_t mndTransApplySync(SMnode *pMnode, STrans *pTrans) {
  if (pTrans == NULL) return TSDB_CODE_INVALID_PARA;
  if (mndTransIsXnode(pTrans)) return mndTransApplyXnode(pMnode, pTrans);

  if (pTrans->stage == TRN_STAGE_PREPARE && !mndTransPerformPrepareStage(pMnode, pTrans, false)) {
    return terrno != 0 ? terrno : TSDB_CODE_MND_TRANS_INVALID_STAGE;
  }
  mndTransRefresh(pMnode, pTrans);
  return TSDB_CODE_SUCCESS;
}

static int32_t mndProcessTransTimer(SRpcMsg *pReq) {
  mTrace("start to process trans timer");
  mndTransPullup(pReq->info.node);
  mndStreamRecalcPullup(pReq->info.node);
  return 0;
}

int32_t mndPersistReloadRecoveryStop(SMnode *mnode, const STrans *trans) {
  STrans intent = {.id = trans->id, .createdTime = trans->createdTime, .stage = TRN_STAGE_REDO_ACTION,
                   .originRpcType = TDMT_MND_STREAM_HANDOFF, .reloadApplyStop = 1};
  return mndTransSync(mnode, &intent, NULL);
}

int32_t mndRequestReloadCancel(SMnode *pMnode, STrans *pTrans) {
  if (!mndTransCanCancelReload(pTrans)) return TSDB_CODE_MND_TRANS_INVALID_STAGE;
  if (atomic_load_8(&pTrans->reloadCancelRequested)) return 0;
  STrans intent = {.id = pTrans->id, .createdTime = pTrans->createdTime,
                   .stage = TRN_STAGE_REDO_ACTION, .originRpcType = TDMT_MND_STREAM_HANDOFF,
                   .reloadCancelRequested = 1, .reloadRollbackAt = taosGetTimestampMs()};
  return mndTransSync(pMnode, &intent, NULL);
}

int32_t mndKillTrans(SMnode *pMnode, STrans *pTrans) {
  TAOS_CHECK_RETURN(mndTransRequireWriteContext(pTrans));
  if (mndTransIsReload(pTrans)) {
    if (pTrans->stage != TRN_STAGE_UNDO_ACTION && pTrans->stage != TRN_STAGE_ROLLBACK)
      return mndRequestReloadCancel(pMnode, pTrans);
    TAOS_CHECK_RETURN(mndCheckReloadRecoveryStop(pMnode, pTrans));
    if (atomic_load_8(&pTrans->reloadStopRequested)) return 0;
    STrans intent = {.id = pTrans->id, .createdTime = pTrans->createdTime, .stage = TRN_STAGE_REDO_ACTION,
                     .originRpcType = TDMT_MND_STREAM_HANDOFF, .reloadStopRequested = 1};
    return mndTransSync(pMnode, &intent, NULL);
  }
  SArray *pArray = NULL;
  if (pTrans->stage == TRN_STAGE_REDO_ACTION) {
    pArray = pTrans->redoActions;
  } else if (pTrans->stage == TRN_STAGE_UNDO_ACTION) {
    pArray = pTrans->undoActions;
  } else {
    TAOS_RETURN(TSDB_CODE_MND_TRANS_INVALID_STAGE);
  }

  if (mndTransIsImplicitNotify(pMnode, pTrans)) {
    mDebug("trans:%d cannot be killed while coordinating notification objects", pTrans->id);
    return TSDB_CODE_MND_TRANS_NOT_ABLE_TO_kILLED;
  }

  if (!tsForceKillTrans && !pTrans->ableToBeKilled) return TSDB_CODE_MND_TRANS_NOT_ABLE_TO_kILLED;
  
  if(pTrans->killMode == TRN_KILL_MODE_SKIP){
    for (int32_t i = 0; i < taosArrayGetSize(pArray); ++i) {
      STransAction *pAction = taosArrayGet(pArray, i);
      mInfo("trans:%d, %s:%d set processed for kill msg received, errCode from %s to success", pTrans->id,
            mndTransStr(pAction->stage), i, tstrerror(pAction->errCode));
      pAction->msgSent = 1;
      pAction->msgReceived = 1;
      pAction->errCode = 0;
    }
  }
  else if(pTrans->killMode == TRN_KILL_MODE_INTERUPT){
    pTrans->stage = TRN_STAGE_PRE_FINISH;
  }
  else{
    return TSDB_CODE_MND_TRANS_NOT_ABLE_TO_kILLED;
  }

  mInfo("trans:%d, execute transaction in kill trans", pTrans->id);

  const char *keyOpCategory = mndKeyOpLookupCategory(pTrans->opername);
  if (keyOpCategory != NULL) {
    mInfo(KEYOP_TAG_FMT "trans:%d, category:%s, killMode:%d", keyOpCategory, KEYOP_PHASE_KILLED, pTrans->id,
          keyOpCategory, pTrans->killMode);
  }

  mndTransExecute(pMnode, pTrans, true);
  return 0;
}

static int32_t mndProcessKillTransReq(SRpcMsg *pReq) {
  SMnode       *pMnode = pReq->info.node;
  SKillTransReq killReq = {0};
  int32_t       code = -1;
  STrans       *pTrans = NULL;

  if (tDeserializeSKillTransReq(pReq->pCont, pReq->contLen, &killReq) != 0) {
    code = TSDB_CODE_INVALID_MSG;
    goto _OVER;
  }

  mInfo("trans:%" PRIi64 ", start to kill, force:%d", killReq.transId, tsForceKillTrans);
  if ((code = mndCheckOperPrivilege(pMnode, RPC_MSG_USER(pReq), RPC_MSG_TOKEN(pReq), MND_OPER_KILL_TRANS)) != 0) {
    goto _OVER;
  }

  bool isBatchTrans = IS_UTXN_ID(killReq.transId);
  if(isBatchTrans){
    mInfo("trans:%" PRIi64 ", is batch transaction, but kill batch transaction is not supported currently", killReq.transId);
    code = TSDB_CODE_MND_TRANS_NOT_ABLE_TO_kILLED;
    goto _OVER;
  }
  int32_t transId = TRANS_ID(killReq.transId);
    pTrans = mndAcquireTrans(pMnode, transId);
    if (pTrans == NULL) {
      code = TSDB_CODE_MND_RETURN_VALUE_NULL;
      if (terrno != 0) code = terrno;
      goto _OVER;
    }
  
  code = mndKillTrans(pMnode, pTrans);
  if (!code && mndTransIsReload(pTrans)) {
    if (pTrans->conflict == TRN_CONFLICT_RELOAD_BATCH) mndCancelReloadBatchChild(pMnode, pTrans);
    mndTransExecute(pMnode, pTrans, true);
  }

_OVER:
  if (code != 0) {
    mError("trans:%" PRIi64 ", failed to kill since %s", killReq.transId, terrstr());
  }

  mndReleaseTrans(pMnode, pTrans);
  TAOS_RETURN(code);
}

static int32_t mndCompareTransId(int32_t *pTransId1, int32_t *pTransId2) { return *pTransId1 >= *pTransId2 ? 1 : 0; }

static void mndTransResumeHandoffRaw(SMnode *pMnode, STrans *pTrans) {
  if (!mndTransIsOnlineReload(pTrans) || pTrans->exec != TRN_EXEC_SERIAL || !mndIsLeader(pMnode)) return;

  // Serial execution changes rawWritten under the mutex. Replicated updates replace the cursor
  // and action flags under the SDB lock. Release both before the proposal waits for its apply.
  (void)taosThreadMutexLock(&pTrans->mutex);
  sdbReadLock(pMnode->pSdb, SDB_TRANS);
  SArray *actions = NULL;
  if (pTrans->stage == TRN_STAGE_REDO_ACTION) actions = pTrans->redoActions;
  if (pTrans->stage == TRN_STAGE_UNDO_ACTION) actions = pTrans->undoActions;
  int32_t pos = pTrans->actionPos;
  STransAction *action = pos >= 0 && pos < taosArrayGetSize(actions) ? taosArrayGet(actions, pos) : NULL;
  bool resume = action && action->actionType == TRANS_ACTION_RAW && !action->rawWritten;
  sdbUnLock(pMnode->pSdb, SDB_TRANS);
  (void)taosThreadMutexUnlock(&pTrans->mutex);
  if (!resume) return;

  // The stream row may already have been replayed when this proposal is committed. Send only
  // the transaction identity so a delayed proposal never reinstalls stale actions or progress.
  STrans wakeup = {.id = pTrans->id, .stage = TRN_STAGE_REDO_ACTION, .originRpcType = TDMT_MND_STREAM_HANDOFF,
                   .createdTime = pTrans->createdTime};
  int32_t code = mndTransSync(pMnode, &wakeup, NULL);
  if (code) mWarn("trans:%d, failed to resume handoff raw action:%d since %s", pTrans->id, pos, tstrerror(code));
}

void mndTransPullup(SMnode *pMnode) {
  SSdb   *pSdb = pMnode->pSdb;
  SArray *pArray = taosArrayInit(sdbGetSize(pSdb, SDB_TRANS), sizeof(int32_t));
  if (pArray == NULL) return;

  void *pIter = NULL;
  while (1) {
    STrans *pTrans = NULL;
    pIter = sdbFetch(pMnode->pSdb, SDB_TRANS, pIter, (void **)&pTrans);
    if (pIter == NULL) break;
    if (taosArrayPush(pArray, &pTrans->id) == NULL) {
      mError("failed to put trans into array, trans:%d, but pull up will continue", pTrans->id);
    }
    sdbRelease(pSdb, pTrans);
  }

  taosArraySort(pArray, (__compar_fn_t)mndCompareTransId);

  for (int32_t i = 0; i < taosArrayGetSize(pArray); ++i) {
    int32_t *pTransId = taosArrayGet(pArray, i);
    STrans  *pTrans = mndAcquireTrans(pMnode, *pTransId);
    if (pTrans != NULL && mndTransRequireWriteContext(pTrans) == TSDB_CODE_SUCCESS) {
      mDebug("trans:%d, execute transaction in trans pullup", pTrans->id);
      if (pTrans->conflict == TRN_CONFLICT_RELOAD_BATCH) mndCancelReloadBatchChild(pMnode, pTrans);
      // Snapshots omit CREATING rows and rawWritten. Rebuild the local
      // effect at the durable cursor before the writer advances it; a
      // normal in-memory action is already marked and is not reapplied.
      int32_t code = 0;
      if (mndTransIsXnode(pTrans) &&
          (pTrans->stage == TRN_STAGE_REDO_ACTION || pTrans->stage == TRN_STAGE_UNDO_ACTION)) {
        code = mndTransApplyXnode(pMnode, pTrans);
      }
      if (code == 0) {
        mndTransExecute(pMnode, pTrans, false);
        mndTransResumeHandoffRaw(pMnode, pTrans);
      } else {
        mError("trans:%d, failed to restore xnode action:%d since %s",
               pTrans->id, pTrans->actionPos, tstrerror(code));
      }
    }
    mndReleaseTrans(pMnode, pTrans);
  }
  taosArrayDestroy(pArray);
}

static char *formatTimestamp(char *buf, int32_t cap, int64_t val, int precision) {
  time_t tt;
  if (precision == TSDB_TIME_PRECISION_MICRO) {
    tt = (time_t)(val / 1000000);
  }
  if (precision == TSDB_TIME_PRECISION_NANO) {
    tt = (time_t)(val / 1000000000);
  } else {
    tt = (time_t)(val / 1000);
  }

  struct tm tm;
  if (taosLocalTime(&tt, &tm, NULL, 0, NULL) == NULL) {
    mError("failed to get local time");
    return NULL;
  }
  size_t pos = taosStrfTime(buf, 32, "%Y-%m-%d %H:%M:%S", &tm);

  if (precision == TSDB_TIME_PRECISION_MICRO) {
    snprintf(buf + pos, cap - (pos), ".%06d", (int)(val % 1000000));
  } else if (precision == TSDB_TIME_PRECISION_NANO) {
    snprintf(buf + pos, cap - (pos), ".%09d", (int)(val % 1000000000));
  } else {
    snprintf(buf + pos, cap - (pos), ".%03d", (int)(val % 1000));
  }

  return buf;
}

static void mndTransLogAction(STrans *pTrans) {
  char    detail[512] = {0};
  int32_t len = 0;
  int32_t index = 0;

  if (pTrans->stage == TRN_STAGE_PREPARE) {
    for (int32_t i = 0; i < taosArrayGetSize(pTrans->prepareActions); ++i, ++index) {
      len = 0;
      STransAction *pAction = taosArrayGet(pTrans->prepareActions, i);
      len += snprintf(detail + len, sizeof(detail) - len, "action:%d, %s:%d sdbType:%s, sdbStatus:%s\n", index,
                      mndTransStr(pAction->stage), pAction->id, sdbTableName(pAction->pRaw->type),
                      sdbStatusName(pAction->pRaw->status));
      mDebug("trans:%d, show tran action, detail:%s", pTrans->id, detail);
    }
  }

  if (pTrans->stage == TRN_STAGE_REDO_ACTION) {
    for (int32_t i = 0; i < taosArrayGetSize(pTrans->redoActions); ++i, ++index) {
      len = 0;
      STransAction *pAction = taosArrayGet(pTrans->redoActions, i);
      if (pAction->actionType == TRANS_ACTION_MSG) {
        char bufStart[40] = {0};
        (void)formatTimestamp(bufStart, sizeof(bufStart), pAction->startTime, TSDB_TIME_PRECISION_MILLI);

        char endStart[40] = {0};
        (void)formatTimestamp(endStart, sizeof(endStart), pAction->endTime, TSDB_TIME_PRECISION_MILLI);
        len += snprintf(detail + len, sizeof(detail) - len,
                        "action:%d, %s:%d msgType:%s,"
                        "sent:%d, received:%d, startTime:%s, endTime:%s, ",
                        index, mndTransStr(pAction->stage), pAction->id, TMSG_INFO(pAction->msgType), pAction->msgSent,
                        pAction->msgReceived, bufStart, endStart);

        SEpSet epset = pAction->epSet;
        if (epset.numOfEps > 0) {
          len += snprintf(detail + len, sizeof(detail) - len, "numOfEps:%d inUse:%d ", epset.numOfEps, epset.inUse);
          for (int32_t i = 0; i < epset.numOfEps; ++i) {
            len +=
                snprintf(detail + len, sizeof(detail) - len, "ep:%d-%s:%u ", i, epset.eps[i].fqdn, epset.eps[i].port);
          }
        }

        len += snprintf(detail + len, sizeof(detail) - len, ", errCode:0x%x(%s)\n", pAction->errCode & 0xFFFF,
                        tstrerror(pAction->errCode));
      } else {
        len += snprintf(detail + len, sizeof(detail) - len, "action:%d, %s:%d sdbType:%s, sdbStatus:%s, written:%d\n",
                        index, mndTransStr(pAction->stage), pAction->id, sdbTableName(pAction->pRaw->type),
                        sdbStatusName(pAction->pRaw->status), pAction->rawWritten);
      }
      mDebug("trans:%d, show tran action, detail:%s", pTrans->id, detail);
    }
  }

  if (pTrans->stage == TRN_STAGE_COMMIT_ACTION) {
    for (int32_t i = 0; i < taosArrayGetSize(pTrans->commitActions); ++i, ++index) {
      len = 0;
      STransAction *pAction = taosArrayGet(pTrans->commitActions, i);
      if (pAction->actionType == TRANS_ACTION_MSG) {
        len += snprintf(detail + len, sizeof(detail) - len, "action:%d, %s:%d msgType:%s\n", index,
                        mndTransStr(pAction->stage), i, TMSG_INFO(pAction->msgType));
      } else {
        len += snprintf(detail + len, sizeof(detail) - len, "action:%d, %s:%d sdbType:%s, sdbStatus:%s\n", index,
                        mndTransStr(pAction->stage), i, sdbTableName(pAction->pRaw->type),
                        sdbStatusName(pAction->pRaw->status));
      }
      mDebug("trans:%d, show tran action, detail:%s", pTrans->id, detail);
    }

    for (int32_t i = 0; i < taosArrayGetSize(pTrans->undoActions); ++i, ++index) {
      len = 0;
      STransAction *pAction = taosArrayGet(pTrans->undoActions, i);
      if (pAction->actionType == TRANS_ACTION_MSG) {
        len += snprintf(detail + len, sizeof(detail) - len, "action:%d, %s:%d msgType:%s\n", index,
                        mndTransStr(pAction->stage), pAction->id, TMSG_INFO(pAction->msgType));
        ;
      } else {
        len += snprintf(detail + len, sizeof(detail) - len, "action:%d, %s:%d sdbType:%s, sdbStatus:%s\n", index,
                        mndTransStr(pAction->stage), pAction->id, sdbTableName(pAction->pRaw->type),
                        sdbStatusName(pAction->pRaw->status));
      }
      mDebug("trans:%d, show tran action, detail:%s", pTrans->id, detail);
    }
  }
}

typedef struct {
  void *pTransIter;  // SDB_TRANS cursor, occupied by the trans segment
  void *pTxnIter;    // SDB_TXN cursor, occupied by the user-transaction tail
  bool  transDone;   // true once the SDB_TRANS segment has been fully consumed
  bool  txnDone;     // true once the SDB_TXN tail has been fully consumed
} STransShowIter;

static int32_t mndRetrieveTxns(SRpcMsg *pReq, SShowObj *pShow, SSDataBlock *pBlock, int32_t rows, int32_t startRow,
                               STransShowIter *pIter) {
  SMnode  *pMnode = pReq->info.node;
  SSdb    *pSdb = pMnode->pSdb;
  int32_t  numOfRows = startRow;
  STxnObj *pObj = NULL;
  int32_t  cols = 0;
  int32_t  code = 0;
  int32_t  lino = 0;
  char     buf[128] = {0};
  char    *pBuf = &buf[0];

  // The user-transaction tail keeps its own cursor in the show iterator so it
  // resumes across pages instead of restarting from NULL on every page.
  while (numOfRows < startRow + rows) {
    if (pIter->txnDone) break;

    pIter->pTxnIter = sdbFetch(pSdb, SDB_TXN, pIter->pTxnIter, (void **)&pObj);
    if (pIter->pTxnIter == NULL) {
      pIter->txnDone = true;
      break;
    }

    cols = 0;

    SColumnInfoData *pColInfo = taosArrayGet(pBlock->pDataBlock, cols);
    COL_DATA_SET_VAL_GOTO((const char *)&pObj->id, false, pObj, &lino, _exit);

    pColInfo = taosArrayGet(pBlock->pDataBlock, ++cols);
    COL_DATA_SET_VAL_GOTO((const char *)&pObj->createTime, false, pObj, &lino, _exit);

    pColInfo = taosArrayGet(pBlock->pDataBlock, ++cols);
    STR_WITH_MAXSIZE_TO_VARSTR(buf, mndTxnStr(pObj->stage), pShow->pMeta->pSchemas[cols].bytes);
    COL_DATA_SET_VAL_GOTO((const char *)buf, false, pObj, &lino, _exit);

    pColInfo = taosArrayGet(pBlock->pDataBlock, ++cols);
    STR_WITH_MAXSIZE_TO_VARSTR(buf, pObj->createUser, pShow->pMeta->pSchemas[cols].bytes);
    COL_DATA_SET_VAL_GOTO((const char *)buf, false, pObj, &lino, _exit);

    COL_DATA_SET_EMPTY_VARCHAR(pBuf, 3);

    pColInfo = taosArrayGet(pBlock->pDataBlock, ++cols);
    COL_DATA_SET_VAL_GOTO((const char *)NULL, true, pObj, &lino, _exit);

    pColInfo = taosArrayGet(pBlock->pDataBlock, ++cols);
    COL_DATA_SET_VAL_GOTO((const char *)&pObj->lastActiveTime, false, pObj, &lino, _exit);

    COL_DATA_SET_EMPTY_VARCHAR(pBuf, 1);

    pColInfo = taosArrayGet(pBlock->pDataBlock, ++cols);
    STR_WITH_MAXSIZE_TO_VARSTR(buf, "user", pShow->pMeta->pSchemas[cols].bytes);
    COL_DATA_SET_VAL_GOTO((const char *)buf, false, pObj, &lino, _exit);

    numOfRows++;
    sdbRelease(pSdb, pObj);
  }

_exit:
  if (code != 0) {
    if (pIter->pTxnIter != NULL) {
      sdbCancelFetch(pSdb, pIter->pTxnIter);
      pIter->pTxnIter = NULL;
    }
    mError("failed to retrieve txns at line:%d, since %s", lino, tstrerror(code));
    return code;
  }
  return numOfRows - startRow;
}

/* Error path helper for mndRetrieveTrans: pShow->pIter is the STransShowIter
 * cursor, not a plain sdb iterator, so the shared RETRIEVE_CHECK_GOTO macro
 * cannot be used here. The free handle cleans up the cursor when the show is
 * destroyed after an error return. */
#define TRANS_RETRIEVE_CHECK_GOTO(CMD, pObj, LINO, LABEL) \
  do {                                                    \
    code = (CMD);                                         \
    if (code != TSDB_CODE_SUCCESS) {                      \
      if (LINO) {                                         \
        *((int32_t *)(LINO)) = __LINE__;                  \
      }                                                   \
      if (pObj) sdbRelease(pSdb, (pObj));                 \
      goto LABEL;                                         \
    }                                                     \
  } while (0)

static int32_t mndRetrieveTrans(SRpcMsg *pReq, SShowObj *pShow, SSDataBlock *pBlock, int32_t rows) {
  SMnode *pMnode = pReq->info.node;
  SSdb   *pSdb = pMnode->pSdb;
  int32_t numOfRows = 0;
  STrans *pTrans = NULL;
  int32_t cols = 0;
  int32_t code = 0;
  int32_t lino = 0;
  char     buf[128] = {0};
  // last_action_info: transSchema position of the expensive formatted column.
  bool     needLastActionInfo = mndShowColRequested(pShow, 9);

  STransShowIter *pIter = (STransShowIter *)pShow->pIter;
  if (pIter == NULL) {
    pIter = taosMemoryCalloc(1, sizeof(STransShowIter));
    if (pIter == NULL) return TSDB_CODE_OUT_OF_MEMORY;
    pShow->pIter = pIter;
  }

  while (numOfRows < rows) {
    if (pIter->transDone) break;

    pIter->pTransIter = sdbFetch(pSdb, SDB_TRANS, pIter->pTransIter, (void **)&pTrans);
    if (pIter->pTransIter == NULL) {
      pIter->transDone = true;
      break;
    }

    cols = 0;

    SColumnInfoData *pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
    int64_t          transId = (int64_t)pTrans->id;
    TRANS_RETRIEVE_CHECK_GOTO(colDataSetVal(pColInfo, numOfRows, (const char *)&transId, false), pTrans, &lino, _OVER);

    pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
    TRANS_RETRIEVE_CHECK_GOTO(colDataSetVal(pColInfo, numOfRows, (const char *)&pTrans->createdTime, false), pTrans, &lino,
                        _OVER);

    char stage[TSDB_TRANS_STAGE_LEN + VARSTR_HEADER_SIZE] = {0};
    STR_WITH_MAXSIZE_TO_VARSTR(stage, mndTransStr(pTrans->stage), pShow->pMeta->pSchemas[cols].bytes);
    pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
    TRANS_RETRIEVE_CHECK_GOTO(colDataSetVal(pColInfo, numOfRows, (const char *)stage, false), pTrans, &lino, _OVER);

    char opername[TSDB_USER_LEN + VARSTR_HEADER_SIZE] = {0};
    STR_WITH_MAXSIZE_TO_VARSTR(opername, pTrans->opername, pShow->pMeta->pSchemas[cols].bytes);
    pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
    TRANS_RETRIEVE_CHECK_GOTO(colDataSetVal(pColInfo, numOfRows, (const char *)opername, false), pTrans, &lino, _OVER);

    char dbname[TSDB_DB_NAME_LEN + VARSTR_HEADER_SIZE] = {0};
    STR_WITH_MAXSIZE_TO_VARSTR(dbname, mndGetDbStr(pTrans->dbname), pShow->pMeta->pSchemas[cols].bytes);
    pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
    TRANS_RETRIEVE_CHECK_GOTO(colDataSetVal(pColInfo, numOfRows, (const char *)dbname, false), pTrans, &lino, _OVER);

    char stbname[TSDB_TABLE_NAME_LEN + VARSTR_HEADER_SIZE] = {0};
    STR_WITH_MAXSIZE_TO_VARSTR(stbname, mndGetDbStr(pTrans->stbname), pShow->pMeta->pSchemas[cols].bytes);
    pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
    TRANS_RETRIEVE_CHECK_GOTO(colDataSetVal(pColInfo, numOfRows, (const char *)stbname, false), pTrans, &lino, _OVER);

    bool killable = pTrans->ableToBeKilled;
    if (mndTransIsReload(pTrans)) {
      killable = mndTransCanCancelReload(pTrans) ||
                 (mndCanStopReloadRecovery(pTrans) && !mndCheckReloadRecoveryStop(pMnode, pTrans));
    }
    const char *killableStr = killable ? "yes" : "no";
    char        killableVstr[10 + VARSTR_HEADER_SIZE] = {0};
    STR_WITH_MAXSIZE_TO_VARSTR(killableVstr, killableStr, 10 + VARSTR_HEADER_SIZE);
    pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
    TRANS_RETRIEVE_CHECK_GOTO(colDataSetVal(pColInfo, numOfRows, (const char *)killableVstr, false), pTrans, &lino, _OVER);

    /*
    const char *killModeStr = pTrans->killMode == TRN_KILL_MODE_SKIP ? "skip" : "interrupt";
    char        killModeVstr[10 + VARSTR_HEADER_SIZE] = {0};
    STR_WITH_MAXSIZE_TO_VARSTR(killModeVstr, killModeStr, 24);
    pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
    TRANS_RETRIEVE_CHECK_GOTO(colDataSetVal(pColInfo, numOfRows, (const char *)killModeVstr, false), pTrans, &lino, _OVER);
    */

    pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
    TRANS_RETRIEVE_CHECK_GOTO(colDataSetVal(pColInfo, numOfRows, (const char *)&pTrans->failedTimes, false), pTrans, &lino,
                        _OVER);

    pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
    TRANS_RETRIEVE_CHECK_GOTO(colDataSetVal(pColInfo, numOfRows, (const char *)&pTrans->lastExecTime, false), pTrans, &lino,
                        _OVER);

    int32_t lastInfoIdx = cols;
    pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
    if (needLastActionInfo) {
      char    lastInfo[TSDB_TRANS_ERROR_LEN + VARSTR_HEADER_SIZE] = {0};
      char    detail[TSDB_TRANS_ERROR_LEN + 1] = {0};
      int32_t len = snprintf(detail, sizeof(detail), "action:%d code:0x%x(%s) ", pTrans->lastAction,
                             pTrans->lastErrorNo & 0xFFFF, tstrerror(pTrans->lastErrorNo));
      char reloadInfo[420] = {0};
      if (mndTransIsReload(pTrans) && !taosThreadMutexTryLock(&pTrans->mutex)) {
        mndFormatReloadAction(pTrans, reloadInfo, sizeof(reloadInfo));
        (void)taosThreadMutexUnlock(&pTrans->mutex);
      }
      // The serial dispatcher switches queues between steps. This describes the coordinator,
      // not a failed stream. Keep all other errors visible alongside the current batch step.
      if (reloadInfo[0] && pTrans->conflict == TRN_CONFLICT_RELOAD_BATCH &&
          pTrans->lastErrorNo == TSDB_CODE_MND_TRANS_CTX_SWITCH)
        len = snprintf(detail, sizeof(detail), "action:%d %s ", pTrans->lastAction, reloadInfo);
      else if (reloadInfo[0] && len >= 0 && (size_t)len < sizeof(detail))
        len += snprintf(detail + len, sizeof(detail) - len, "%s ", reloadInfo);
      SEpSet epset = pTrans->lastEpset;
      if (epset.numOfEps > 0 && len >= 0 && (size_t)len < sizeof(detail)) {
        len += snprintf(detail + len, sizeof(detail) - len, "msgType:%s numOfEps:%d inUse:%d ",
                        TMSG_INFO(pTrans->lastMsgType), epset.numOfEps, epset.inUse);
        for (int32_t i = 0; i < epset.numOfEps && len >= 0 && (size_t)len < sizeof(detail); ++i) {
          len += snprintf(detail + len, sizeof(detail) - len, "ep:%d-%s:%u ", i, epset.eps[i].fqdn, epset.eps[i].port);
        }
      }
      STR_WITH_MAXSIZE_TO_VARSTR(lastInfo, detail, pShow->pMeta->pSchemas[lastInfoIdx].bytes);
      TRANS_RETRIEVE_CHECK_GOTO(colDataSetVal(pColInfo, numOfRows, (const char *)lastInfo, false), pTrans, &lino, _OVER);
    } else {
      colDataSetNULL(pColInfo, numOfRows);
    }

    mndTransLogAction(pTrans);

    pColInfo = taosArrayGet(pBlock->pDataBlock, cols);
    if (pColInfo) {
      STR_WITH_MAXSIZE_TO_VARSTR(buf, "sys", pShow->pMeta->pSchemas[cols].bytes);
      TRANS_RETRIEVE_CHECK_GOTO(colDataSetVal(pColInfo, numOfRows, (const char *)buf, false), pTrans, &lino, _OVER);
    }
    cols++;

    numOfRows++;
    sdbRelease(pSdb, pTrans);
  }

  int32_t ret = mndRetrieveTxns(pReq, pShow, pBlock, rows - numOfRows, numOfRows, pIter);
  if (ret < 0) {
    code = ret;
    goto _OVER;
  }
  numOfRows += ret;

  // Both segments are drained: release the cross-page cursor so the show is
  // marked complete. If one segment is exhausted but the other has not been
  // attempted yet, keep the cursor for the next page.
  if (pIter->transDone && pIter->txnDone) {
    taosMemoryFree(pIter);
    pShow->pIter = NULL;
  }

_OVER:
  if (code != 0) {
    mError("failed to retrieve trans at line:%d, since %s", lino, tstrerror(code));
    return code;
  }
  pShow->numOfRows += numOfRows;
  return numOfRows;
}

#undef TRANS_RETRIEVE_CHECK_GOTO

static int32_t mndShowTransCommonColumns(SShowObj *pShow, SSDataBlock *pBlock, STransAction *pAction,
                                         int32_t transactionId, int32_t curActionId, int32_t numOfRows, int32_t *cols) {
  int32_t code = 0;
  int32_t lino = 0;
  int32_t len = 0;

  SColumnInfoData *pColInfo = taosArrayGet(pBlock->pDataBlock, (*cols)++);
  TAOS_CHECK_GOTO(colDataSetVal(pColInfo, numOfRows, (const char *)&transactionId, false), &lino, _OVER);

  char action[30 + 1] = {0};
  if (curActionId == pAction->id) {
    len += snprintf(action + len, sizeof(action) - len, "%s:%d(%s)<-last", mndTransStr(pAction->stage), pAction->id,
                    mndTransTypeStr(pAction->actionType));
  } else {
    len += snprintf(action + len, sizeof(action) - len, "%s:%d(%s)", mndTransStr(pAction->stage), pAction->id,
                    mndTransTypeStr(pAction->actionType));
  }
  char actionVStr[30 + VARSTR_HEADER_SIZE] = {0};
  STR_WITH_MAXSIZE_TO_VARSTR(actionVStr, action, pShow->pMeta->pSchemas[*cols].bytes);
  pColInfo = taosArrayGet(pBlock->pDataBlock, (*cols)++);
  TAOS_CHECK_GOTO(colDataSetVal(pColInfo, numOfRows, (const char *)actionVStr, false), &lino, _OVER);
_OVER:
  if (code != 0) mError("failed to retrieve at line:%d, since %s", lino, tstrerror(code));
  return code;
}

static void mndShowTransAction(SShowObj *pShow, SSDataBlock *pBlock, STransAction *pAction, int32_t transactionId,
                               int32_t curActionId, int32_t rows, int32_t numOfRows) {
  int32_t code = 0;
  int32_t lino = 0;
  int32_t len = 0;
  int32_t cols = 0;

  cols = 0;

  if (mndShowTransCommonColumns(pShow, pBlock, pAction, transactionId, curActionId, numOfRows, &cols) != 0) return;

  if (pAction->actionType == TRANS_ACTION_MSG) {
    int32_t len = 0;

    char objType[TSDB_TRANS_OBJTYPE_LEN + 1] = {0};
    len += snprintf(objType + len, sizeof(objType) - len, "%s(s:%d,r:%d)", TMSG_INFO(pAction->msgType),
                    pAction->msgSent, pAction->msgReceived);
    char objTypeVStr[TSDB_TRANS_OBJTYPE_LEN + VARSTR_HEADER_SIZE] = {0};
    STR_WITH_MAXSIZE_TO_VARSTR(objTypeVStr, objType, pShow->pMeta->pSchemas[cols].bytes);
    SColumnInfoData *pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
    TAOS_CHECK_GOTO(colDataSetVal(pColInfo, numOfRows, (const char *)objTypeVStr, false), &lino, _OVER);

    char result[TSDB_TRANS_RESULT_LEN + 1] = {0};
    len = 0;
    len += snprintf(result + len, sizeof(result) - len, "errCode:0x%x(%s)", pAction->errCode & 0xFFFF,
                    tstrerror(pAction->errCode));
    char resultVStr[TSDB_TRANS_RESULT_LEN + VARSTR_HEADER_SIZE] = {0};
    STR_WITH_MAXSIZE_TO_VARSTR(resultVStr, result, pShow->pMeta->pSchemas[cols].bytes);
    pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
    TAOS_CHECK_GOTO(colDataSetVal(pColInfo, numOfRows, (const char *)resultVStr, false), &lino, _OVER);

    char target[TSDB_TRANS_TARGET_LEN] = {0};
    len = 0;
    SEpSet epset = pAction->epSet;
    if (epset.numOfEps > 0) {
      for (int32_t i = 0; i < epset.numOfEps; ++i) {
        len += snprintf(target + len, sizeof(target) - len, "ep:%d-%s:%u,", i, epset.eps[i].fqdn, epset.eps[i].port);
      }
      len += snprintf(target + len, sizeof(target) - len, "(%d:%d) ", epset.numOfEps, epset.inUse);
    }
    char targetVStr[TSDB_TRANS_TARGET_LEN + VARSTR_HEADER_SIZE] = {0};
    STR_WITH_MAXSIZE_TO_VARSTR(targetVStr, target, pShow->pMeta->pSchemas[cols].bytes);
    pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
    TAOS_CHECK_GOTO(colDataSetVal(pColInfo, numOfRows, (const char *)targetVStr, false), &lino, _OVER);

    char detail[TSDB_TRANS_DETAIL_LEN] = {0};
    len = 0;
    char bufStart[40] = {0};
    if (pAction->startTime > 0)
      (void)formatTimestamp(bufStart, sizeof(bufStart), pAction->startTime, TSDB_TIME_PRECISION_MILLI);
    char bufEnd[40] = {0};
    if (pAction->endTime > 0)
      (void)formatTimestamp(bufEnd, sizeof(bufEnd), pAction->endTime, TSDB_TIME_PRECISION_MILLI);

    len += snprintf(detail + len, sizeof(detail) - len, "startTime:%s, endTime:%s, ", bufStart, bufEnd);
    char detailVStr[TSDB_TRANS_DETAIL_LEN + VARSTR_HEADER_SIZE] = {0};
    STR_WITH_MAXSIZE_TO_VARSTR(detailVStr, detail, pShow->pMeta->pSchemas[cols].bytes);
    pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
    TAOS_CHECK_GOTO(colDataSetVal(pColInfo, numOfRows, (const char *)detailVStr, false), &lino, _OVER);

  } else {
    int32_t len = 0;

    char objType[TSDB_TRANS_OBJTYPE_LEN + 1] = {0};
    if (pAction->pRaw->type == SDB_VGROUP) {
      SSdbRow *pRow = mndVgroupActionDecode(pAction->pRaw);
      SVgObj  *pVgroup = sdbGetRowObj(pRow);
      len += snprintf(objType + len, sizeof(objType) - len, "%s(%d)", sdbTableName(pAction->pRaw->type), pVgroup->vgId);
      taosMemoryFreeClear(pRow);
    } else {
      tstrncpy(objType, sdbTableName(pAction->pRaw->type), sizeof(objType));
    }
    char objTypeVStr[TSDB_TRANS_OBJTYPE_LEN + VARSTR_HEADER_SIZE] = {0};
    STR_WITH_MAXSIZE_TO_VARSTR(objTypeVStr, objType, pShow->pMeta->pSchemas[cols].bytes);
    SColumnInfoData *pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
    TAOS_CHECK_GOTO(colDataSetVal(pColInfo, numOfRows, (const char *)objTypeVStr, false), &lino, _OVER);

    char result[TSDB_TRANS_RESULT_LEN + 1] = {0};
    len = 0;
    len += snprintf(result + len, sizeof(result) - len, "rawWritten:%d", pAction->rawWritten);
    char resultVStr[TSDB_TRANS_RESULT_LEN + VARSTR_HEADER_SIZE] = {0};
    STR_WITH_MAXSIZE_TO_VARSTR(resultVStr, result, pShow->pMeta->pSchemas[cols].bytes);
    pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
    TAOS_CHECK_GOTO(colDataSetVal(pColInfo, numOfRows, (const char *)resultVStr, false), &lino, _OVER);

    char target[TSDB_TRANS_TARGET_LEN] = "";
    char targetVStr[TSDB_TRANS_TARGET_LEN + VARSTR_HEADER_SIZE] = {0};
    STR_WITH_MAXSIZE_TO_VARSTR(targetVStr, target, pShow->pMeta->pSchemas[cols].bytes);
    pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
    TAOS_CHECK_GOTO(colDataSetVal(pColInfo, numOfRows, (const char *)targetVStr, false), &lino, _OVER);

    char detail[TSDB_TRANS_DETAIL_LEN] = {0};
    len = 0;
    len += snprintf(detail + len, sizeof(detail) - len, "sdbStatus:%s", sdbStatusName(pAction->pRaw->status));
    char detailVStr[TSDB_TRANS_DETAIL_LEN + VARSTR_HEADER_SIZE] = {0};
    STR_WITH_MAXSIZE_TO_VARSTR(detailVStr, detail, pShow->pMeta->pSchemas[cols].bytes);
    pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
    TAOS_CHECK_GOTO(colDataSetVal(pColInfo, numOfRows, (const char *)detailVStr, false), &lino, _OVER);
  }

_OVER:
  if (code != 0) mError("failed to retrieve at line:%d, since %s", lino, tstrerror(code));
}

static SArray *mndTransGetAction(STrans *pTrans, ETrnStage stage) {
  if (stage == TRN_STAGE_PREPARE) {
    return pTrans->prepareActions;
  }
  if (stage == TRN_STAGE_REDO_ACTION) {
    return pTrans->redoActions;
  }
  if (stage == TRN_STAGE_COMMIT_ACTION || stage == TRN_STAGE_POST_COMMIT_ACTION) {
    return pTrans->commitActions;
  }
  if (stage == TRN_STAGE_UNDO_ACTION) {
    return pTrans->undoActions;
  }
  return NULL;
}

typedef struct STransDetailIter {
  void     *pIter;
  STrans   *pTrans;
  ETrnStage stage;
  int32_t   num;
} STransDetailIter;

static void mndTransShowActions(SSdb *pSdb, STransDetailIter *pShowIter, SShowObj *pShow, SSDataBlock *pBlock,
                                int32_t rows, int32_t *numOfRows, SArray *pActions, int32_t start) {
  int32_t actionNum = taosArrayGetSize(pActions);
  mDebug("stage:%s, Actions num:%d", mndTransStr(pShowIter->stage), actionNum);

  // Track the next action index explicitly so completion does not depend on the
  // page-global row count: several transactions may share one page now.
  int32_t next = start;
  for (; next < actionNum; ++next) {
    // FIX (entry 191): fetch the action from the same stage-selected array `pActions`
    // that bounds this loop, NOT from `pTrans->redoActions`. Indexing `redoActions`
    // here was a NULL-pointer-dereference (CWE-476): when the current stage array
    // (prepareActions / commitActions / undoActions) was longer than redoActions,
    // taosArrayGet(redoActions, i) returned NULL for i >= redoActions->size, and that
    // NULL was dereferenced without a check in mndShowTransCommonColumns.
    STransAction *pAction = taosArrayGet(pActions, next);
    if (pAction == NULL) {
      mError("failed to retrieve transaction action, action is NULL at index:%d, transactionId:%d, stage:%s", next,
             pShowIter->pTrans->id, mndTransStr(pShowIter->stage));
      continue;
    }
    mndShowTransAction(pShow, pBlock, pAction, pShowIter->pTrans->id, pShowIter->pTrans->lastAction, rows, *numOfRows);
    (*numOfRows)++;
    if (*numOfRows >= rows) {
      ++next;  // resume from the next action on the following page
      break;
    }
  }

  if (next >= actionNum) {
    sdbRelease(pSdb, pShowIter->pTrans);
    pShowIter->pTrans = NULL;
    pShowIter->num = 0;
  } else {
    pShowIter->stage = pShowIter->pTrans->stage;
    pShowIter->num = next;
  }
}

static int32_t mndRetrieveTransDetail(SRpcMsg *pReq, SShowObj *pShow, SSDataBlock *pBlock, int32_t rows) {
  SMnode *pMnode = pReq->info.node;
  SSdb   *pSdb = pMnode->pSdb;
  int32_t numOfRows = 0;

  int32_t code = 0;
  int32_t lino = 0;

  mDebug("start to mndRetrieveTransDetail, rows:%d, pShow->numOfRows:%d, pShow->pIter:%p", rows, pShow->numOfRows,
        pShow->pIter);

  if (pShow->pIter == NULL) {
    pShow->pIter = taosMemoryMalloc(sizeof(STransDetailIter));
    if (pShow->pIter == NULL) {
      mError("failed to malloc for pShow->pIter");
      return 0;
    }
    memset(pShow->pIter, 0, sizeof(STransDetailIter));
  }

  STransDetailIter *pShowIter = (STransDetailIter *)pShow->pIter;

  while (numOfRows < rows) {
    if (pShowIter->pTrans == NULL) {
      pShowIter->pIter = sdbFetch(pSdb, SDB_TRANS, pShowIter->pIter, (void **)&(pShowIter->pTrans));
      mDebug("retrieve trans detail from fetch, pShow->pIter:%p, pTrans:%p", pShowIter->pIter, pShowIter->pTrans);
      if (pShowIter->pIter == NULL) break;
      pShowIter->stage = pShowIter->pTrans->stage;
      pShowIter->num = 0;
      mInfo("retrieve trans detail from fetch, id:%d, trans stage:%d, IterNum:%d", pShowIter->pTrans->id,
            pShowIter->pTrans->stage, pShowIter->num);

      SArray *pActions = mndTransGetAction(pShowIter->pTrans, pShowIter->pTrans->stage);

      mndTransShowActions(pSdb, pShowIter, pShow, pBlock, rows, &numOfRows, pActions, 0);
    } else {
      mDebug("retrieve trans detail from iter, id:%d, iterStage:%d, IterNum:%d", pShowIter->pTrans->id, pShowIter->stage,
            pShowIter->num);
      SArray *pActions = mndTransGetAction(pShowIter->pTrans, pShowIter->stage);

      mndTransShowActions(pSdb, pShowIter, pShow, pBlock, rows, &numOfRows, pActions, pShowIter->num);
    }

    // If the transaction was completed and the page still has room, keep fetching
    // the next transaction so a page is filled instead of ending after one
    // transaction. Only stop when no row was produced for an unfinished
    // transaction (the next page resumes it) or the transaction list is drained.
    if (numOfRows == 0 && pShowIter->pTrans != NULL) {
      break;
    }

    // A transaction with an empty action set produces a zero-row page and is
    // released by mndTransShowActions(). Continue with the next transaction
    // instead of treating the empty page as the end of the retrieve.
  }

_OVER:
  pShow->numOfRows += numOfRows;

  if (code != 0) {
    mError("failed to retrieve at line:%d, since %s", lino, tstrerror(code));
  } else {
    mDebug("retrieve trans detail, numOfRows:%d, pShow->numOfRows:%d", numOfRows, pShow->numOfRows)
  }
  if (pShowIter->pIter == NULL) {
    // Iteration exhausted: release the cursor and mark the show complete.
    if (pShowIter->pTrans != NULL) {
      sdbRelease(pSdb, pShowIter->pTrans);
      pShowIter->pTrans = NULL;
    }
    taosMemoryFree(pShow->pIter);
    pShow->pIter = NULL;
  }
  return numOfRows;
}

static void mndCancelGetNextTransDetail(SMnode *pMnode, void *pIter) {
  STransDetailIter *pShowIter = (STransDetailIter *)pIter;
  if (pShowIter == NULL) return;

  SSdb *pSdb = pMnode->pSdb;
  if (pShowIter->pTrans != NULL) {
    sdbRelease(pSdb, pShowIter->pTrans);
    pShowIter->pTrans = NULL;
  }
  if (pShowIter->pIter != NULL) sdbCancelFetchByType(pSdb, pShowIter->pIter, SDB_TRANS);
  taosMemoryFree(pShowIter);
}

static void mndCancelGetNextTrans(SMnode *pMnode, void *pIter) {
  STransShowIter *pCursor = (STransShowIter *)pIter;
  if (pCursor == NULL) return;

  SSdb *pSdb = pMnode->pSdb;
  if (pCursor->pTransIter != NULL) sdbCancelFetchByType(pSdb, pCursor->pTransIter, SDB_TRANS);
  if (pCursor->pTxnIter != NULL) sdbCancelFetchByType(pSdb, pCursor->pTxnIter, SDB_TXN);
  taosMemoryFree(pCursor);
}
