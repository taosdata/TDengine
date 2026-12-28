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

#ifndef _TD_MND_H_
#define _TD_MND_H_

#include "monitor.h"
#include "sync.h"
#include "tmsg.h"
#include "tmsgcb.h"
#include "tqueue.h"
#include "trpc.h"

#ifdef __cplusplus
extern "C" {
#endif

struct SSdb;

/* ------------------------ TYPES EXPOSED ------------------------ */
typedef struct SMnode SMnode;
typedef int32_t (*FMndXnodeWrite)(SMnode *pMnode, void *arg);
typedef int32_t (*FRunXnodeWrite)(void *mgmt, FMndXnodeWrite writeFp, void *arg);

typedef struct {
  int32_t sourceId;
  int32_t id;
  int64_t clusterId;
  SEp     ep;
} SMnodeRestoreDnode;

int32_t mndRestoreMapDnodeId(const SArray *pDnodes, int32_t sourceId);
// Reads the snapshot of a stopped instance, appending one SDnodeEp per dnode to
// `dnodes`, which must already be an SArray of SDnodeEp. `transactions` counts
// unfinished transactions. The out parameters are written only on success, and
// a failure leaves `dnodes` as it was.
int32_t mndInspectSdb(const char *path, bool encrypted, SArray *dnodes,
                      int64_t *index, int64_t *term, int32_t *transactions);
void    mndSetTransFileVersionClassifier(struct SSdb *pSdb);
int32_t mndInspectTxnSeq(const void *body, int32_t len, bool *safe);
// Rewrites the dnode endpoints in the snapshot of a stopped instance, in place.
// `pEndpoints` holds the new endpoint of every dnode. `rewritten` is written
// only on success and counts the dnode rows that changed.
int32_t mndRewriteSdbDnodes(const char *path, bool encrypted,
                            const SArray *pEndpoints, int32_t *rewritten);

typedef struct SMndOfflineSplit SMndOfflineSplit;
typedef struct {
  int32_t leftVgId;
  int32_t rightVgId;
  uint32_t hashBegin;
  uint32_t hashMiddle;
  uint32_t hashEnd;
} SMndOfflineSplitPlan;
int32_t mndOfflineSplitPrepare(const char *path, int32_t vgId, SMndOfflineSplit **handle,
                               SMndOfflineSplitPlan *plan);
int32_t mndOfflineSplitCommit(SMndOfflineSplit *handle);
void mndOfflineSplitClose(SMndOfflineSplit *handle);

typedef struct {
  int32_t  dnodeId;
  bool     deploy;
  int32_t  version;
  int8_t   selfIndex;
  int8_t   numOfReplicas;
  int8_t   numOfTotalReplicas;
  SReplica replicas[TSDB_MAX_REPLICA + TSDB_MAX_LEARNER_REPLICA];
  int32_t  nodeRoles[TSDB_MAX_REPLICA + TSDB_MAX_LEARNER_REPLICA];
  SMsgCb   msgCb;
  int64_t  lastIndex;
  int32_t  encrypted;  // 0: not encrypted, 1: encrypted
  FRunXnodeWrite runXnodeWrite;
  bool     strictOfflineReplay;
} SMnodeOpt;

/* ------------------------ SMnode ------------------------ */
/**
 * @brief Open a mnode.
 *
 * @param path Path of the mnode.
 * @param pOption Option of the mnode.
 * @return SMnode* The mnode object.
 */
SMnode *mndOpen(const char *path, const SMnodeOpt *pOption);

/**
 * @brief Close a mnode.
 *
 * @param pMnode The mnode object to close.
 */
void mndClose(SMnode *pMnode);
void mndPreClose(SMnode *pMnode);

/**
 * @brief Start mnode
 *
 * @param pMnode The mnode object.
 */
int32_t mndStart(SMnode *pMnode);

bool mndNeedUpgrade(SMnode *pMnode, int32_t version);

int32_t mndGetVersion(SMnode *pMnode);
int32_t mndGetEncryptedFlag(SMnode *pMnode);
/**
 * @brief Stop mnode
 *
 * @param pMnode The mnode object.
 */
void mndStop(SMnode *pMnode);
void mndStopStreamReload(void);

int32_t   mndIsCatchUp(SMnode *pMnode);
ESyncRole mndGetRole(SMnode *pMnode);
int64_t   mndGetTerm(SMnode *pMnode);
bool      mndReadyForTest(SMnode *pMnode);

int32_t mndGetArbToken(SMnode *pMnode, char *outToken);

/**
 * @brief Get mnode monitor info.
 *
 * @param pMnode The mnode object.
 * @param pCluster
 * @param pVgroup
 * @param pStbInfo
 * @param pGrant
 * @return int32_t 0 for success, -1 for failure.
 */
int32_t mndGetMonitorInfo(SMnode *pMnode, SMonClusterInfo *pClusterInfo, SMonVgroupInfo *pVgroupInfo,
                          SMonStbInfo *pStbInfo, SMonGrantInfo *pGrantInfo);

/**
 * @brief Get mnode loads for status msg.
 *
 * @param pMnode The mnode object.
 * @param pLoad
 * @return int32_t 0 for success, -1 for failure.
 */
int32_t mndGetLoad(SMnode *pMnode, SMnodeLoad *pLoad);
int32_t mndResetTimer(SMnode *pMnode);
int64_t mndGetRoleTimeMs(SMnode *pMnode);

/**
 * @brief Process the rpc, sync request.
 *
 * @param pMsg The request msg.
 * @return int32_t 0 for success, -1 for failure.
 */
int32_t mndProcessRpcMsg(SRpcMsg *pMsg, SQueueInfo *pQueueInfo);
int32_t mndTrackReloadUndo(SMnode *pMnode, int64_t msgId, bool pending);
int32_t mndProcessSyncMsg(SRpcMsg *pMsg);
int32_t mndPreProcessQueryMsg(SRpcMsg *pMsg, int32_t* qType);
void    mndPostProcessQueryMsg(SRpcMsg *pMsg);

/**
 * @brief Generate machine code
 */
void mndGenerateMachineCode();

int32_t mndDumpSdb();

int32_t mndDeleteTrans();

int32_t mndModifySdb(char *path);
int32_t mndRestoreUpdateMetadata(const SArray *pDnodes);

int32_t mndFlushMnode();

#ifdef __cplusplus
}
#endif

#endif /*_TD_MND_H_*/
