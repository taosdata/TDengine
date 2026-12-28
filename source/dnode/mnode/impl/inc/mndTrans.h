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

#ifndef _TD_MND_TRANS_H_
#define _TD_MND_TRANS_H_

#include "mndInt.h"

#ifdef __cplusplus
extern "C" {
#endif

typedef enum {
  TRANS_START_FUNC_TEST = 1,
  TRANS_STOP_FUNC_TEST = 2,
  TRANS_START_FUNC_MQ_REB = 3,
  TRANS_STOP_FUNC_MQ_REB = 4,
  TRANS_FUNC_RECOVER_STREAM_STEP_NEXT = 5,
  TRANS_STOP_FUNC_SOD = 6,
  TRANS_STOP_FUNC_SOD_ROLE_CHECK = 7,
  TRANS_STOP_FUNC_STREAM_RECALC = 8,
  TRANS_STOP_FUNC_STREAM_LIFECYCLE = 9,
  TRANS_STOP_FUNC_STREAM_DROP_BATCH = 10,
  TRANS_STOP_FUNC_STREAM_CREATE_MARKER = 11,
} ETrnFunc;

typedef enum {
  TRANS_ACTION_NULL = 0,
  TRANS_ACTION_MSG = 1,
  TRANS_ACTION_RAW = 2,
} ETrnAct;

typedef struct {
  int32_t   id;
  int32_t   errCode;
  int32_t   acceptableCode;
  int32_t   retryCode;
  ETrnAct   actionType;
  ETrnStage stage;
  int8_t    reserved;
  int8_t    rawWritten;
  int8_t    msgSent;
  int8_t    msgReceived;
  tmsg_t    msgType;
  SEpSet    epSet;
  int32_t   contLen;
  void     *pCont;
  SSdbRaw  *pRaw;

  int64_t mTraceId;
  int64_t startTime;
  int64_t endTime;
  int32_t groupId;
  // For TDMT_VND_ALTER_CONFIRM actions: dnodeId of the vnode that answered the confirm (the vgroup
  // leader), captured from the response. Stamped onto the vgroup's syncState at finish time so
  // `show cluster alive` reports 1 immediately after commit (see mndTransSendRpcRsp). -1 = unset.
  int32_t leaderDnodeId;
} STransAction;

typedef void (*TransCbFp)(SMnode *pMnode, void *param, int32_t paramLen);

int32_t mndInitTrans(SMnode *pMnode);
void    mndCleanupTrans(SMnode *pMnode);
void    mndSetTransFileVersionClassifier(SSdb *pSdb);
STrans *mndAcquireTrans(SMnode *pMnode, int32_t transId);
void    mndReleaseTrans(SMnode *pMnode, STrans *pTrans);

// The management worker sets this non-persistent thread-local context around every item consumed by
// the single mnode-write worker. XNode transaction entry points use it as a production fail-closed
// guard; it is not an ownership flag and must never be serialized or used as a lifecycle state.
bool mndWriteContextEnter(void);
void mndWriteContextLeave(bool previous);
bool mndWriteContextActive(void);

// NOTE: mndTransCreate (and the following prepare/execute calls) MUST be called on the mnode write thread only.
// From any other thread, post a message to the mnode write queue and create the trans in its handler.
// See the comment at the definition in mndTrans.c for details.
STrans *mndTransCreate(SMnode *pMnode, ETrnPolicy policy, ETrnConflct conflict, const SRpcMsg *pReq,
                       const char *opername);
void    mndTransDrop(STrans *pTrans);

int32_t mndTransAppendPrepareLog(STrans *pTrans, SSdbRaw *pRaw);
int32_t mndTransAppendRedolog(STrans *pTrans, SSdbRaw *pRaw);
int32_t mndTransAppendGroupRedolog(STrans *pTrans, SSdbRaw *pRaw, int32_t groupId);
int32_t mndTransAppendUndolog(STrans *pTrans, SSdbRaw *pRaw);
int32_t mndTransAppendCommitlog(STrans *pTrans, SSdbRaw *pRaw);
int32_t mndTransAppendCommitAction(STrans *pTrans, STransAction *pAction);
int32_t mndTransAppendNullLog(STrans *pTrans);

int32_t mndTransAppendRedoAction(STrans *pTrans, STransAction *pAction);
int32_t mndTransAppendUndoAction(STrans *pTrans, STransAction *pAction);
void    mndTransSetRpcRsp(STrans *pTrans, void *pCont, int32_t contLen);
void    mndTransSetCb(STrans *pTrans, ETrnFunc startFunc, ETrnFunc stopFunc, void *param, int32_t paramLen);
void    mndTransSetDbName(STrans *pTrans, const char *dbname, const char *stbname);
int32_t mndTransAddConflictDb(STrans *pTrans, const char *dbname);
void    mndTransSetUserData(STrans *pTrans, void* data, int32_t dataLen);
void    mndTransAddArbGroupId(STrans *pTrans, int32_t groupId);
void    mndTransSetSerial(STrans *pTrans);
void    mndTransSetGroupParallel(STrans *pTrans);
void    mndTransSetGroupParallelNum(STrans *pTrans, int32_t parallelNum);
void    mndTransSetBeKilled(STrans *pTrans, bool ableToBeKilled);
void    mndTransSetKillMode(STrans *pTrans, ETrnKillMode killMode);
void    mndTransSetParallel(STrans *pTrans);
void    mndTransSetChangeless(STrans *pTrans);
void    mndTransSetOper(STrans *pTrans, EOperType oper);
// True when vgId is no longer in the SDB or is DROPPING, i.e. its database was dropped (not a mere offline vnode).
bool    mndTransVgroupIsGone(SMnode *pMnode, int32_t vgId);
int32_t mndTransCheckConflict(SMnode *pMnode, STrans *pTrans);
int32_t mndTransCheckConflictWithCompact(SMnode *pMnode, STrans *pTrans);
int32_t mndTransCheckConflictWithRetention(SMnode *pMnode, STrans *pTrans);
#ifndef BUILD_NO_CALL
static int32_t mndTrancCheckConflict(SMnode *pMnode, STrans *pTrans) {
    return mndTransCheckConflict(pMnode, pTrans);
}
#endif
int32_t mndTransPrepare(SMnode *pMnode, STrans *pTrans);
// Optional pSyncStarted is false until sync proposal is attempted. True does not imply success.
int32_t mndTransPrepareWithSyncStatus(SMnode *pMnode, STrans *pTrans, bool *pSyncStarted);
int32_t mndTransProcessRsp(SRpcMsg *pRsp);
bool    mndReloadStepWasSkipped(const STransAction *action);
int32_t mndRecordReloadStepResult(STransAction *action, const SRpcMsg *rsp);
void    mndCopyReloadStepResult(STransAction *old, const STransAction *next);
void    mndTransPullup(SMnode *pMnode);
int32_t mndKillTrans(SMnode *pMnode, STrans *pTrans);
#define MND_RELOAD_FORWARD_WAIT_MS 120000
#define MND_RELOAD_ROLLBACK_REPLY_MS 30000
#define MND_RELOAD_ACTION_RETRY_MS 30000
int32_t mndRequestReloadCancel(SMnode *pMnode, STrans *pTrans);
int32_t mndPersistReloadRecoveryStop(SMnode *mnode, const STrans *trans);
void    mndTransExecute(SMnode *pMnode, STrans *pTrans, bool notSend);
void    mndTransRefresh(SMnode *pMnode, STrans *pTrans);
// Apply the committed row locally. Only mnode-write may advance XNode
// decisions or reply to clients. Do not publish an apply index on failure.
int32_t mndTransApplySync(SMnode *pMnode, STrans *pTrans);
int32_t mndSetRpcInfoForDbTrans(SMnode *pMnode, SRpcMsg *pMsg, EOperType oper, const char *dbname);

SSdbRaw *mndTransEncode(STrans *pTrans);
SSdbRow *mndTransDecode(SSdbRaw *pRaw);
// Releases a row returned by mndTransDecode. Such a row was never registered in
// an SDB and its runtime state was never initialized, so it must be freed with
// this function and never handed to mndTransDrop or an SDB: doing so would skip
// the mutex teardown and free memory an SDB still references.
void     mndTransFreeDecoded(SSdbRow *pRow);
void     mndTransDropData(STrans *pTrans);

bool mndTransPerformPrepareStage(SMnode *pMnode, STrans *pTrans, bool topHalf);
#ifdef __cplusplus
}
#endif

#endif /*_TD_MND_TRANS_H_*/
