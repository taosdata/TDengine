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

#ifndef _TD_MND_ARBGROUP_H_
#define _TD_MND_ARBGROUP_H_

#include "mndInt.h"

#ifdef __cplusplus
extern "C" {
#endif

int32_t    mndInitArbGroup(SMnode *pMnode);
void       mndCleanupArbGroup(SMnode *pMnode);
SSdbRaw   *mndArbGroupActionEncode(SArbGroup *pGroup);
SSdbRow   *mndArbGroupActionDecode(SSdbRaw *pRaw);

int32_t mndArbGroupInitFromVgObj(SVgObj *pVgObj, SArbGroup *outGroup);

int32_t mndSetCreateArbGroupRedoLogs(STrans *pTrans, SArbGroup *pGroup);
int32_t mndSetCreateArbGroupUndoLogs(STrans *pTrans, SArbGroup *pGroup);
int32_t mndSetCreateArbGroupCommitLogs(STrans *pTrans, SArbGroup *pGroup);

int32_t mndSetDropArbGroupPrepareLogs(STrans *pTrans, SArbGroup *pGroup);
int32_t mndSetDropArbGroupCommitLogs(STrans *pTrans, SArbGroup *pGroup);

bool mndArbIsNeedUpdateTokenByHeartBeat(SArbGroup *pGroup, SVArbHbRspMember *pRspMember, int64_t nowMs, int32_t dnodeId,
                                 SArbGroup *pNewGroup);
bool mndArbIsNeedUpdateSyncStatusByCheckSync(SArbGroup *pGroup, int32_t vgId, char *member0Token, char *member1Token,
                                  bool newIsSync, SArbGroup *pNewGroup, int32_t code);
bool mndArbIsNeedUpdateAssignedBySetAssignedLeader(SArbGroup *pGroup, int32_t vgId, char *memberToken, int32_t errcode,
                                          SArbGroup *pNewGroup);

int32_t mndGetArbGroupSize(SMnode *pMnode);

typedef enum {
  CHECK_SYNC_NONE = 0,
  CHECK_SYNC_SET_ASSIGNED_LEADER = 1,
  CHECK_SYNC_CHECK_SYNC = 2,
  CHECK_SYNC_UPDATE = 3
} ECheckSyncOp;

void mndArbCheckSync(SArbGroup *pArbGroup, int64_t nowMs, ECheckSyncOp *pOp, SArbGroup *pNewGroup);

// Update an existing arbgroup's member dnode mapping from a (dual-replica) vgroup layout.
// Pure/logic-only: dup pOld, rewrite members[i].info.dnodeId from pVgObj->vnodeGid[i].dnodeId,
// and reset assignedLeader when its dnode is no longer part of the vgroup.
// Returns TSDB_CODE_INVALID_PARA if pVgObj->replica != 2.
int32_t mndArbGroupUpdateDnodeByVgObj(SArbGroup *pOld, SVgObj *pVgObj, SArbGroup *pNew);

// Apply the realigned member dnodeId (from redistribute or drop-dnode vnode migration) onto pOld.
// Exposed for unit testing; the assignedLeader fields and version-gated token/isSync fields are
// left to mndArbGroupActionUpdate.
void mndArbGroupApplyDnodeRealign(SArbGroup *pOld, const SArbGroup *pNew);

// Transactional wrapper: acquire the live arbgroup for pVgObj->vgId, apply
// mndArbGroupUpdateDnodeByVgObj, and append the update as a commit log so it commits
// atomically with the caller's transaction. No-op (returns 0) when replica != 2 or when
// no arbgroup exists for this vgId (e.g. a database without an arbitrator).
int32_t mndSetUpdateArbGroupDnodeByVgObj(SMnode *pMnode, STrans *pTrans, SVgObj *pVgObj);

#ifdef __cplusplus
}
#endif

#endif /*_TD_MND_ARBGROUP_H_*/
