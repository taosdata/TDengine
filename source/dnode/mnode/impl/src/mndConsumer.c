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
#include "mndConsumer.h"
#include "mndCq.h"
#include "mndDb.h"
#include "mndPrivilege.h"
#include "mndShow.h"
#include "mndSubscribe.h"
#include "mndTopic.h"
#include "mndTrans.h"
#include "mndUser.h"
#include "mndVgroup.h"
#include "tcompare.h"
#include "tlogKeyOp.h"
#include "tname.h"

#define MND_CONSUMER_VER_NUMBER   6
#define MND_CONSUMER_RESERVE_SIZE 64

#define MND_MAX_GROUP_PER_TOPIC 100

static int32_t mndConsumerActionInsert(SSdb *pSdb, SMqConsumerObj *pConsumer);
static int32_t mndConsumerActionDelete(SSdb *pSdb, SMqConsumerObj *pConsumer);
static int32_t mndConsumerActionUpdate(SSdb *pSdb, SMqConsumerObj *pOldConsumer, SMqConsumerObj *pNewConsumer);
static int32_t mndRetrieveConsumer(SRpcMsg *pReq, SShowObj *pShow, SSDataBlock *pBlock, int32_t rows);
static void    mndCancelGetNextConsumer(SMnode *pMnode, void *pIter);

static int32_t mndProcessSubscribeReq(SRpcMsg *pMsg);
static int32_t mndProcessAskEpReq(SRpcMsg *pMsg);
static int32_t mndProcessMqHbReq(SRpcMsg *pMsg);

static bool mndConsumerHasCqState(const SMqConsumerObj *consumer) {
  return consumer->cqOpHighWater != 0 || consumer->cqLatestOpId != 0 || consumer->cqLatestRequestSeq != 0 ||
         consumer->cqLastPublishedOpId != 0 || consumer->cqLastPublishedSeq != 0 ||
         consumer->cqLatestStage != 0;
}

static int32_t mndConsumerClassifyFileVersion(const SSdb *sdb, const SSdbRaw *raw, int32_t *fileVersion) {
  (void)sdb;
  if (raw == NULL || fileVersion == NULL) return TSDB_CODE_INVALID_MSG;
  *fileVersion = raw->sver >= 5 ? SDB_FILE_VERSION_CURRENT : SDB_FILE_VERSION_INITIAL;
  return 0;
}

int32_t mndInitConsumer(SMnode *pMnode) {
  SSdbTable table = {
      .sdbType = SDB_CONSUMER,
      .keyType = SDB_KEY_INT64,
      .encodeFp = (SdbEncodeFp)mndConsumerActionEncode,
      .decodeFp = (SdbDecodeFp)mndConsumerActionDecode,
      .insertFp = (SdbInsertFp)mndConsumerActionInsert,
      .updateFp = (SdbUpdateFp)mndConsumerActionUpdate,
      .deleteFp = (SdbDeleteFp)mndConsumerActionDelete,
      .classifyFileVersionFp = mndConsumerClassifyFileVersion,
  };

  if (pMnode == NULL){
    return TSDB_CODE_INVALID_PARA;
  }
  mndSetMsgHandle(pMnode, TDMT_MND_TMQ_SUBSCRIBE, mndProcessSubscribeReq);
  mndSetMsgHandle(pMnode, TDMT_MND_TMQ_HB, mndProcessMqHbReq);
  mndSetMsgHandle(pMnode, TDMT_MND_TMQ_ASK_EP, mndProcessAskEpReq);
  mndSetMsgHandle(pMnode, TDMT_MND_TMQ_LOST_CONSUMER_CLEAR, mndProcessConsumerClearMsg);

  mndAddShowRetrieveHandle(pMnode, TSDB_MGMT_TABLE_CONSUMERS, mndRetrieveConsumer);
  mndAddShowFreeIterHandle(pMnode, TSDB_MGMT_TABLE_CONSUMERS, mndCancelGetNextConsumer);

  return sdbSetTable(pMnode->pSdb, table);
}

void mndCleanupConsumer(SMnode *pMnode) {}

uint64_t mndConsumerTopicsHash(const SArray *topics) {
  uint64_t xorHash = 0;
  uint64_t sumHash = 0;
  for (int32_t i = 0; i < taosArrayGetSize(topics); ++i) {
    const char *name = taosArrayGetP(topics, i);
    uint64_t item = 1469598103934665603ULL;
    for (const unsigned char *p = name == NULL ? (const unsigned char *)"" : (const unsigned char *)name;
         *p != '\0'; ++p) {
      item ^= *p;
      item *= 1099511628211ULL;
    }
    xorHash ^= item;
    sumHash += item * 0x9e3779b97f4a7c15ULL;
  }
  return xorHash ^ (sumHash + 0x9e3779b97f4a7c15ULL + (xorHash << 6) + (xorHash >> 2));
}

int32_t mndSendConsumerClearMsg(SMnode *pMnode, SMqConsumerObj *pConsumer, SRpcHandleInfo *info) {
  if (pMnode == NULL || pConsumer == NULL || info == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  int32_t code = 0;
  int32_t lino = 0;
  PRINT_LOG_START
  SMqConsumerClearMsg *msg = rpcMallocCont(sizeof(SMqConsumerClearMsg));
  MND_TMQ_NULL_CHECK(msg);

  msg->consumerId = pConsumer->consumerId;
  msg->expectedCreateTime = pConsumer->createTime;
  msg->expectedSubscribeTime = pConsumer->subscribeTime;
  msg->expectedStatus = atomic_load_32(&pConsumer->status);
  msg->expectedEpoch = pConsumer->epoch;
  msg->expectedHbStatus = atomic_load_32(&pConsumer->hbStatus);
  msg->expectedPollStatus = atomic_load_32(&pConsumer->pollStatus);
  msg->expectedCurrentTopicCount = taosArrayGetSize(pConsumer->currentTopics);
  msg->expectedCurrentTopicsHash = mndConsumerTopicsHash(pConsumer->currentTopics);
  msg->expectedCqOpHighWater = pConsumer->cqOpHighWater;
  msg->expectedCqLatestOpId = pConsumer->cqLatestOpId;
  msg->expectedCqLatestRequestSeq = pConsumer->cqLatestRequestSeq;
  msg->expectedCqLastPublishedOpId = pConsumer->cqLastPublishedOpId;
  msg->expectedCqLastPublishedSeq = pConsumer->cqLastPublishedSeq;
  msg->expectedCqLatestStage = pConsumer->cqLatestStage;
  SRpcMsg rpcMsg = {
      .msgType = TDMT_MND_TMQ_LOST_CONSUMER_CLEAR,
      .pCont = msg,
      .contLen = sizeof(SMqConsumerClearMsg),
      .info = *info,
  };

  mInfo("mndSendConsumerClearMsg consumer:0x%" PRIx64 ", status:%d, epoch:%d, cq latest:%" PRId64,
        pConsumer->consumerId, msg->expectedStatus, msg->expectedEpoch, msg->expectedCqLatestOpId);
  MND_TMQ_RETURN_CHECK(tmsgPutToQueue(&pMnode->msgCb, WRITE_QUEUE, &rpcMsg));

END:
  PRINT_LOG_END
  return code;
}

static int32_t validateOneTopic(STrans* pTrans,char *pOneTopic, SCMSubscribeReq *subscribe, SMnode *pMnode, const char *user, const char* token) {
  int32_t      code = 0;
  int32_t lino = 0;
  SMqTopicObj *pTopic = NULL;

  PRINT_LOG_START
  MND_TMQ_RETURN_CHECK(mndAcquireTopic(pMnode, pOneTopic, &pTopic));
  taosRLockLatch(&pTopic->lock);
  if (pTopic->subType == TOPIC_SUB_TYPE__CQ) {
    code = TSDB_CODE_TMQ_CQ_NOT_SUPPORTED;
    mWarn("CQ topic:%s rejects legacy subscribe request", pOneTopic);
    goto END;
  }

  MND_TMQ_RETURN_CHECK(mndCheckTopicPrivilege(pMnode, user, token, MND_OPER_SUBSCRIBE, pTopic));
  MND_TMQ_RETURN_CHECK(grantCheckExpire(TSDB_GRANT_SUBSCRIPTION));

  if (subscribe->enableReplay) {
    if (pTopic->subType != TOPIC_SUB_TYPE__COLUMN) {
      code = TSDB_CODE_TMQ_REPLAY_NOT_SUPPORT;
      goto END;
    } 
    if (pTopic->stbName[0] != 0) {
      SDbObj *pDb = mndAcquireDb(pMnode, pTopic->db);
      if (pDb == NULL) {
        code = TSDB_CODE_MND_RETURN_VALUE_NULL;
        goto END;
      }
      if (pDb->cfg.numOfVgroups != 1) {
        mndReleaseDb(pMnode, pDb);
        code = TSDB_CODE_TMQ_REPLAY_NEED_ONE_VGROUP;
        goto END;
      }
      mndReleaseDb(pMnode, pDb);
    }
  }
  char  key[TSDB_CONSUMER_ID_LEN] = {0};
  (void)snprintf(key, TSDB_CONSUMER_ID_LEN, "%"PRIx64, subscribe->consumerId);
  mndTransSetDbName(pTrans, pTopic->db, key);
  MND_TMQ_RETURN_CHECK(mndTransCheckConflict(pMnode, pTrans));

END:
  PRINT_LOG_END
  if (pTopic != NULL) {
    taosRUnLockLatch(&pTopic->lock);
  }
  mndReleaseTopic(pMnode, pTopic);
  return code;
}

static int32_t validateTopics(STrans* pTrans, SCMSubscribeReq *subscribe, SMnode *pMnode, const char *user, const char* token) {
  if (pTrans == NULL || subscribe == NULL || pMnode == NULL || user == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  int32_t      code = 0;
  int32_t lino = 0;

  PRINT_LOG_START
  int32_t numOfTopics = taosArrayGetSize(subscribe->topicNames);
  for (int32_t i = 0; i < numOfTopics; i++) {
    char *pOneTopic = taosArrayGetP(subscribe->topicNames, i);
    MND_TMQ_RETURN_CHECK(validateOneTopic(pTrans, pOneTopic, subscribe, pMnode, user, token));
  }

END:
  PRINT_LOG_END
  return code;
}

bool mndConsumerIsOffLine(int32_t hbStatus, int32_t pollStatus, const SMqConsumerObj *pConsumer) {
  return hbStatus * tsMqRebalanceInterval * 1000 >= pConsumer->sessionTimeoutMs ||
         pollStatus * tsMqRebalanceInterval * 1000 >= pConsumer->maxPollIntervalMs;
}

int32_t mndProcessConsumerClearMsg(SRpcMsg *pMsg) {
  if (pMsg == NULL || pMsg->pCont == NULL ||
      (pMsg->contLen != sizeof(int64_t) && pMsg->contLen < sizeof(SMqConsumerClearMsg))) {
    return TSDB_CODE_INVALID_PARA;
  }
  int32_t              code = 0;
  int32_t              lino = 0;
  SMnode              *pMnode = pMsg->info.node;
  SMqConsumerClearMsg  clearMsg = {0};
  bool                 legacyObservation = pMsg->contLen == sizeof(int64_t);
  if (legacyObservation) {
    clearMsg.consumerId = *(int64_t *)pMsg->pCont;
  } else {
    memcpy(&clearMsg, pMsg->pCont, sizeof(clearMsg));
  }
  SMqConsumerClearMsg *pClearMsg = &clearMsg;
  SMqConsumerObj      *pConsumerNew = NULL;
  STrans              *pTrans = NULL;
  SMqConsumerObj      *pConsumer = NULL;
  bool                 locked = false;

  MND_TMQ_RETURN_CHECK(mndAcquireConsumer(pMnode, pClearMsg->consumerId, &pConsumer));
  taosRLockLatch(&pConsumer->lock);
  locked = true;
  if (legacyObservation && mndConsumerHasCqState(pConsumer)) {
    mInfo("consumer:0x%" PRIx64 " legacy clear ignored for CQ consumer", pClearMsg->consumerId);
    code = 0;
    goto END;
  }
  if (!legacyObservation &&
      (pConsumer->createTime != pClearMsg->expectedCreateTime ||
      pConsumer->subscribeTime != pClearMsg->expectedSubscribeTime ||
      atomic_load_32(&pConsumer->status) != pClearMsg->expectedStatus ||
      pConsumer->epoch != pClearMsg->expectedEpoch ||
      atomic_load_32(&pConsumer->hbStatus) != pClearMsg->expectedHbStatus ||
      atomic_load_32(&pConsumer->pollStatus) != pClearMsg->expectedPollStatus ||
      taosArrayGetSize(pConsumer->currentTopics) != pClearMsg->expectedCurrentTopicCount ||
      mndConsumerTopicsHash(pConsumer->currentTopics) != pClearMsg->expectedCurrentTopicsHash ||
      pConsumer->cqOpHighWater != pClearMsg->expectedCqOpHighWater ||
      pConsumer->cqLatestOpId != pClearMsg->expectedCqLatestOpId ||
      pConsumer->cqLatestRequestSeq != pClearMsg->expectedCqLatestRequestSeq ||
      pConsumer->cqLastPublishedOpId != pClearMsg->expectedCqLastPublishedOpId ||
      pConsumer->cqLastPublishedSeq != pClearMsg->expectedCqLastPublishedSeq ||
      pConsumer->cqLatestStage != pClearMsg->expectedCqLatestStage)) {
    mInfo("consumer:0x%" PRIx64 " stale clear observation ignored", pClearMsg->consumerId);
    code = 0;
    goto END;
  }

  // The clear decision was made on a rebalance tick (checkOneConsumer). This queued message
  // executes later; in between the consumer may have re-subscribed (unsubscribe -> resubscribe),
  // which flips it back to REBALANCE and repopulates topics. Clearing it then would wrongly kill a
  // live consumer and make poll return TSDB_CODE_MND_CONSUMER_NOT_EXIST (0x3e6). Re-check that the
  // consumer is still clear-eligible (offline, or settled unsubscribed) and skip otherwise.
  int32_t status = atomic_load_32(&pConsumer->status);
  int32_t hbStatus = atomic_load_32(&pConsumer->hbStatus);
  int32_t pollStatus = atomic_load_32(&pConsumer->pollStatus);
  mInfo("consumer:0x%" PRIx64 " needs to be cleared, status %s", pClearMsg->consumerId,
        mndConsumerStatusName(status));

  bool settledEmpty = status == MQ_CONSUMER_STATUS_READY && taosArrayGetSize(pConsumer->currentTopics) == 0 &&
                      taosArrayGetSize(pConsumer->rebNewTopics) == 0 &&
                      taosArrayGetSize(pConsumer->rebRemovedTopics) == 0;
  if (!mndConsumerHasCqState(pConsumer) && !mndConsumerIsOffLine(hbStatus, pollStatus, pConsumer) && !settledEmpty) {
    // Log the observed state (status, hb/poll counters, pending topic changes) instead of assuming a
    // re-subscribe: an offline REBALANCE consumer whose heartbeat just reset the counters also lands
    // here, and logging "re-subscribed" would misattribute the skip to a subscribe request.
    mInfo("consumer:0x%" PRIx64 " skip stale clear: status %d(%s), hb:%d, poll:%d, current:%d, new:%d, removed:%d",
          pClearMsg->consumerId, status, mndConsumerStatusName(status), hbStatus, pollStatus,
          (int)taosArrayGetSize(pConsumer->currentTopics), (int)taosArrayGetSize(pConsumer->rebNewTopics),
          (int)taosArrayGetSize(pConsumer->rebRemovedTopics));
    goto END;
  }

  // Ordinary consumer clears serialize only through their own row observations and must not
  // block an unrelated subscribe with a global transaction conflict. CQ clears still need the
  // global conflict scope because they also mutate CQ subscription state tables.
  int32_t conflict = mndConsumerHasCqState(pConsumer) ? TRN_CONFLICT_GLOBAL : TRN_CONFLICT_NOTHING;
  pTrans = mndTransCreate(pMnode, TRN_POLICY_RETRY, conflict, pMsg, "clear-csm");
  MND_TMQ_NULL_CHECK(pTrans);
  MND_TMQ_RETURN_CHECK(mndTransCheckConflict(pMnode, pTrans));

  MND_TMQ_RETURN_CHECK(tNewSMqConsumerObj(pConsumer->consumerId, pConsumer->cgroup, CONSUMER_CLEAR, NULL, NULL, &pConsumerNew));

  MND_TMQ_RETURN_CHECK(mndSetConsumerDropLogs(pMnode, pTrans, pConsumerNew, pConsumer));
  code = mndTransPrepare(pMnode, pTrans);

END:
  PRINT_LOG_END
  if (pConsumer != NULL && locked) {
    taosRUnLockLatch(&pConsumer->lock);
  }
  mndReleaseConsumer(pMnode, pConsumer);
  tDeleteSMqConsumerObj(pConsumerNew);
  mndTransDrop(pTrans);
  return code;
}

static void checkOnePrivilege(const char* topic, SMnode *pMnode, SMqHbRsp *rsp, const char *user, const char* token) {
  int32_t code = 0;
  int32_t lino = 0;
  SMqTopicObj *pTopic = NULL;
  PRINT_LOG_START
  MND_TMQ_RETURN_CHECK(mndAcquireTopic(pMnode, topic, &pTopic));
  taosRLockLatch(&pTopic->lock);
  STopicPrivilege *data = taosArrayReserve(rsp->topicPrivileges, 1);
  MND_TMQ_NULL_CHECK(data);
  tstrncpy(data->topic, topic, TSDB_TOPIC_FNAME_LEN);
  if (mndCheckTopicPrivilege(pMnode, user, token, MND_OPER_SUBSCRIBE, pTopic) != 0 ||
      grantCheckExpire(TSDB_GRANT_SUBSCRIPTION) < 0) {
    data->noPrivilege = 1;
  } else {
    data->noPrivilege = 0;
  }

END:
  PRINT_LOG_END
  if (pTopic != NULL) {
    taosRUnLockLatch(&pTopic->lock);
  }
  mndReleaseTopic(pMnode, pTopic);
}

static int32_t checkPrivilege(SMnode *pMnode, SMqConsumerObj *pConsumer, SMqHbRsp *rsp, const char *user, const char* token) {
  if (pMnode == NULL || pConsumer == NULL || rsp == NULL || user == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  int32_t code = 0;
  int32_t lino = 0;
  PRINT_LOG_START

  rsp->topicPrivileges = taosArrayInit(taosArrayGetSize(pConsumer->currentTopics), sizeof(STopicPrivilege));
  MND_TMQ_NULL_CHECK(rsp->topicPrivileges);
  for (int32_t i = 0; i < taosArrayGetSize(pConsumer->currentTopics); i++) {
    char        *topic = taosArrayGetP(pConsumer->currentTopics, i);
    checkOnePrivilege(topic, pMnode, rsp, user, token);
  }

END:
  PRINT_LOG_END
  return code;
}

// Check whether the requester owns the consumer. This is the single place that logs an owner
// mismatch: callers must not log the same rejection again, since the heartbeat path may repeat it
// every heartbeat interval for a consumer that can never be recovered automatically.
static int32_t validateConsumerOwner(const SRpcMsg *pMsg, const SMqConsumerObj *pConsumer) {
  if (pMsg == NULL || pConsumer == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }

  if (strncmp(RPC_MSG_USER(pMsg), pConsumer->user, TSDB_USER_LEN) != 0) {
    mWarn("consumer:0x%" PRIx64 " owner mismatch, requester:%s, owner:%s, "
          "group:%s, QID:0x%" PRIx64 ":0x%" PRIx64
          "; if this is a legacy token consumer after upgrade, close and "
          "recreate it with the same group and topics; keep the consumer "
          "group to retain committed offsets",
          pConsumer->consumerId, RPC_MSG_USER(pMsg), pConsumer->user,
          pConsumer->cgroup, pMsg->info.traceId.rootId,
          pMsg->info.traceId.msgId);
    return TSDB_CODE_MND_CONSUMER_NOT_EXIST;
  }

  return TSDB_CODE_SUCCESS;
}

static void storeOffsetRows(SMnode *pMnode, SMqHbReq *req, SMqConsumerObj *pConsumer){
  if (pMnode == NULL || req == NULL || pConsumer == NULL){
    return;
  }
  for (int i = 0; i < taosArrayGetSize(req->topics); i++) {
    TopicOffsetRows *data = taosArrayGet(req->topics, i);
    if (data == NULL){
      continue;
    }
    mDebug("heartbeat report offset rows.%s:%s", pConsumer->cgroup, data->topicName);

    SMqTopicObj *topic = NULL;
    int32_t topicCode = mndAcquireTopic(pMnode, data->topicName, &topic);
    bool isCqTopic = topicCode == 0 && topic->subType == TOPIC_SUB_TYPE__CQ;
    mndReleaseTopic(pMnode, topic);
    if (isCqTopic) {
      continue;
    }

    SMqSubscribeObj *pSub = NULL;
    char  key[TSDB_SUBSCRIBE_KEY_LEN] = {0};
    (void)snprintf(key, TSDB_SUBSCRIBE_KEY_LEN, "%s%s%s", pConsumer->cgroup, TMQ_SEPARATOR, data->topicName);
    int32_t code = mndAcquireSubscribeByKey(pMnode, key, &pSub);
    if (code != 0) {
      mError("failed to acquire subscribe by key:%s, code:%d", key, code);
      continue;
    }
    taosWLockLatch(&pSub->lock);
    SMqConsumerEp *pConsumerEp = taosHashGet(pSub->consumerHash, &pConsumer->consumerId, sizeof(int64_t));
    if (pConsumerEp) {
      tDestroyOffsetRows(pConsumerEp->offsetRows);
      pConsumerEp->offsetRows = data->offsetRows;
      data->offsetRows = NULL;
    }
    taosWUnLockLatch(&pSub->lock);

    mndReleaseSubscribe(pMnode, pSub);
  }
}

static int32_t buildMqHbRsp(SRpcMsg *pMsg, SMqHbRsp *rsp){
  if (pMsg == NULL || rsp == NULL){
    return TSDB_CODE_INVALID_PARA;
  }
  int32_t tlen = tSerializeSMqHbRsp(NULL, 0, rsp);
  if (tlen <= 0){
    return TSDB_CODE_TMQ_INVALID_MSG;
  }
  void   *buf = rpcMallocCont(tlen);
  if (buf == NULL) {
    return terrno;
  }

  if(tSerializeSMqHbRsp(buf, tlen, rsp) <= 0){
    rpcFreeCont(buf);
    return TSDB_CODE_TMQ_INVALID_MSG;
  }
  pMsg->info.rsp = buf;
  pMsg->info.rspLen = tlen;
  return 0;
}

static int32_t mndProcessMqHbReq(SRpcMsg *pMsg) {
  if (pMsg == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  int32_t         code = 0;
  int32_t         lino = 0;
  SMnode         *pMnode = pMsg->info.node;
  int64_t         consumerId = 0;
  SMqHbReq        req = {0};
  SMqHbRsp        rsp = {0};
  SMqConsumerObj *pConsumer = NULL;
  bool            ownerRejected = false;
  PRINT_LOG_START

  MND_TMQ_RETURN_CHECK(tDeserializeSMqHbReq(pMsg->pCont, pMsg->contLen, &req));
  consumerId = req.consumerId;
  MND_TMQ_RETURN_CHECK(mndAcquireConsumer(pMnode, consumerId, &pConsumer));
  taosWLockLatch(&pConsumer->lock);
  code = validateConsumerOwner(pMsg, pConsumer);
  if (code != TSDB_CODE_SUCCESS) {
    ownerRejected = true;
    lino = __LINE__;
    goto END;
  }
  MND_TMQ_RETURN_CHECK(checkPrivilege(pMnode, pConsumer, &rsp, RPC_MSG_USER(pMsg), RPC_MSG_TOKEN(pMsg)));
  atomic_store_32(&pConsumer->hbStatus, 0);
  mDebug("consumer:0x%" PRIx64 " receive hb pollFlag:%d pollStatus:%d", consumerId, req.pollFlag, pConsumer->pollStatus);
  if (req.pollFlag == 1){
    atomic_store_32(&pConsumer->pollStatus, 0);
    pConsumer->pollTime = taosGetTimestampMs();
  }

  storeOffsetRows(pMnode, &req, pConsumer);
  mndCqUpdateHeartbeatReports(pMnode, pConsumer, req.cqReports);
  rsp.debugFlag = tqClientDebugFlag;
  code = buildMqHbRsp(pMsg, &rsp);

END:
  if (pConsumer != NULL) {
    taosWUnLockLatch(&pConsumer->lock);
  }
  tDestroySMqHbRsp(&rsp);
  mndReleaseConsumer(pMnode, pConsumer);
  tDestroySMqHbReq(&req);
  if (ownerRejected) {
    // validateConsumerOwner already reported the mismatch with the recovery guidance; a rejected
    // heartbeat repeats on every heartbeat interval, so keep the summary at debug level only.
    mDebug("%s rejected the requester at line:%d since:%s", __func__, lino, tstrerror(code));
  } else if (code == TSDB_CODE_MND_CONSUMER_NOT_EXIST) {
    const STraceId *trace = &pMsg->info.traceId;
    mGDebug("consumer:0x%" PRIx64 " rejected heartbeat since %s", consumerId, tstrerror(code));
  } else if (code == 0) {
    mDebug("%s return success", __func__);
  } else {
    mError("%s failed at line:%d since:%s", __func__, lino, tstrerror(code));
  }
  return code;
}

static int32_t processEachTopicEp(SMnode *pMnode, SMqConsumerObj *pConsumer, char *topic, SMqAskEpRsp *rsp) {
  int32_t         code = 0;
  int32_t         lino = 0;
  SMqSubscribeObj *pSub = NULL;
  SMqSubTopicEp topicEp = {0};
  char  key[TSDB_SUBSCRIBE_KEY_LEN] = {0};
  PRINT_LOG_START
  (void)snprintf(key, TSDB_SUBSCRIBE_KEY_LEN, "%s%s%s", pConsumer->cgroup, TMQ_SEPARATOR, topic);
  if(mndAcquireSubscribeByKey(pMnode, key, &pSub) != 0) {
    mWarn("%s failed to acquire subscribe by key:%s", __func__, key);
    goto END;
  }
  tstrncpy(topicEp.topic, topic, TSDB_TOPIC_FNAME_LEN);

  taosWLockLatch(&pSub->lock);
  // 2.2 iterate all vg assigned to the consumer of that topic
  SMqConsumerEp *pConsumerEp = taosHashGet(pSub->consumerHash, &pConsumer->consumerId, sizeof(int64_t));
  MND_TMQ_NULL_CHECK(pConsumerEp);
  int32_t vgNum = taosArrayGetSize(pConsumerEp->vgs);
  topicEp.vgs = taosArrayInit(vgNum, sizeof(SMqSubVgEp));
  MND_TMQ_NULL_CHECK(topicEp.vgs);

  tstrncpy(topicEp.db, pSub->dbName, TSDB_DB_FNAME_LEN);
  for (int32_t j = 0; j < vgNum; j++) {
    int32_t *vgId = taosArrayGet(pConsumerEp->vgs, j);
    if (vgId == NULL) {
      continue;
    }
    SMqSubVgEp vgEp = {.epSet = {0}, .vgId = *vgId, .offset = -1};
    SVgObj *pVgroup = mndAcquireVgroup(pMnode, *vgId);
    if (pVgroup == NULL) {
      mWarn("failed to acquire vgroup:%d", *vgId);
      code = terrno;
      goto END;
    }
    vgEp.epSet = mndGetVgroupEpset(pMnode, pVgroup);
    mndReleaseVgroup(pMnode, pVgroup);
    MND_TMQ_NULL_CHECK(taosArrayPush(topicEp.vgs, &vgEp));
  }
  MND_TMQ_NULL_CHECK(taosArrayPush(rsp->topics, &topicEp));
  topicEp.vgs = NULL;

END:
  if (pSub != NULL) {
    taosWUnLockLatch(&pSub->lock);
  }
  taosArrayDestroy(topicEp.vgs);
  mndReleaseSubscribe(pMnode, pSub);
  PRINT_LOG_END
  return code;
}

static int32_t addEpSetInfo(SMnode *pMnode, SMqConsumerObj *pConsumer, SMqAskEpRsp *rsp){
  if (pMnode == NULL || pConsumer == NULL || rsp == NULL){
    return TSDB_CODE_INVALID_PARA;
  }
  int32_t code = 0;
  int32_t lino = 0;
  PRINT_LOG_START

  int32_t numOfTopics = taosArrayGetSize(pConsumer->currentTopics);
  rsp->topics = taosArrayInit(numOfTopics, sizeof(SMqSubTopicEp));
  MND_TMQ_NULL_CHECK(rsp->topics);

  // handle all topics subscribed by this consumer
  for (int32_t i = 0; i < numOfTopics; i++) {
    char            *topic = taosArrayGetP(pConsumer->currentTopics, i);
    MND_TMQ_RETURN_CHECK(processEachTopicEp(pMnode, pConsumer, topic, rsp));
  }

END:
  PRINT_LOG_END
  return code;
}

static int32_t buildAskEpRsp(SRpcMsg *pMsg, SMqAskEpRsp *rsp, int32_t serverEpoch, int64_t consumerId){
  if (pMsg == NULL || rsp == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  int32_t code = 0;
  // encode rsp
  int32_t tlen = sizeof(SMqRspHead) + tEncodeSMqAskEpRsp(NULL, rsp);
  void   *buf = rpcMallocCont(tlen);
  if (buf == NULL) {
    return terrno;
  }

  SMqRspHead *pHead = buf;

  pHead->mqMsgType = TMQ_MSG_TYPE__EP_RSP;
  pHead->epoch = serverEpoch;
  pHead->consumerId = consumerId;
  pHead->walsver = 0;
  pHead->walever = 0;

  void *abuf = POINTER_SHIFT(buf, sizeof(SMqRspHead));
  if (tEncodeSMqAskEpRsp(&abuf, rsp) < 0) {
    rpcFreeCont(buf);
    return TSDB_CODE_TSC_INTERNAL_ERROR;
  }

  // send rsp
  pMsg->info.rsp = buf;
  pMsg->info.rspLen = tlen;
  return code;
}

static int32_t mndProcessAskEpReq(SRpcMsg *pMsg) {
  if (pMsg == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  SMnode     *pMnode = pMsg->info.node;
  SMqAskEpReq req = {0};
  SMqAskEpRsp rsp = {0};
  int32_t     code = 0;
  int32_t     lino = 0;
  SMqConsumerObj *pConsumer = NULL;
  bool        ownerRejected = false;
  PRINT_LOG_START

  MND_TMQ_RETURN_CHECK(tDeserializeSMqAskEpReq(pMsg->pCont, pMsg->contLen, &req));
  int64_t consumerId = req.consumerId;
  MND_TMQ_RETURN_CHECK(mndAcquireConsumer(pMnode, consumerId, &pConsumer));
  taosRLockLatch(&pConsumer->lock);
  code = validateConsumerOwner(pMsg, pConsumer);
  if (code != TSDB_CODE_SUCCESS) {
    ownerRejected = true;
    lino = __LINE__;
    goto END;
  }
  if (strncmp(req.cgroup, pConsumer->cgroup, tListLen(pConsumer->cgroup)) != 0) {
    mError("consumer:0x%" PRIx64 " group:%s not consistent with data in sdb, saved cgroup:%s", consumerId, req.cgroup,
           pConsumer->cgroup);
    code = TSDB_CODE_MND_CONSUMER_NOT_EXIST;
    goto END;
  }

  // 1. check consumer status
  int32_t serverEpoch = atomic_load_32(&pConsumer->epoch);
  int32_t status = atomic_load_32(&pConsumer->status);
  if (status != MQ_CONSUMER_STATUS_READY) {
    mInfo("consumer:0x%" PRIx64 " not ready, status: %s", consumerId, mndConsumerStatusName(status));
    rsp.code = TSDB_CODE_MND_CONSUMER_NOT_READY;
  } else {
    int32_t epoch = req.epoch;

    // 2. check epoch, only send ep info when epochs do not match
    if (epoch != serverEpoch) {
      mInfo("process ask ep, consumer:0x%" PRIx64 "(epoch %d) update with server epoch %d",
            consumerId, epoch, serverEpoch);
      MND_TMQ_RETURN_CHECK(addEpSetInfo(pMnode, pConsumer, &rsp));
    }
  }
  code = buildAskEpRsp(pMsg, &rsp, serverEpoch, consumerId);

END:
  if (pConsumer != NULL) {
    taosRUnLockLatch(&pConsumer->lock);
  }
  tDeleteSMqAskEpRsp(&rsp);
  mndReleaseConsumer(pMnode, pConsumer);
  if (ownerRejected) {
    // validateConsumerOwner already reported the mismatch with the recovery guidance
    mDebug("%s rejected the requester at line:%d since:%s", __func__, lino, tstrerror(code));
  } else if (code == TSDB_CODE_MND_CONSUMER_NOT_EXIST) {
    mWarn("%s failed at line:%d since:%s", __func__, lino, tstrerror(code));
  } else if (code == 0) {
    mDebug("%s return success", __func__);
  } else {
    mError("%s failed at line:%d since:%s", __func__, lino, tstrerror(code));
  }
  return code;
}

int32_t mndSetConsumerDropLogs(SMnode *pMnode, STrans *pTrans, SMqConsumerObj *pDropConsumer,
                               const SMqConsumerObj *pCurrentConsumer) {
  if (pMnode == NULL || pDropConsumer == NULL || pTrans == NULL || pCurrentConsumer == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  int32_t  code = 0;
  int32_t lino = 0;
  PRINT_LOG_START
  MND_TMQ_RETURN_CHECK(mndCqRetireConsumer(pMnode, pTrans, pCurrentConsumer));
  SSdbRaw *pCommitRaw = mndConsumerActionEncode(pDropConsumer);
  MND_TMQ_NULL_CHECK(pCommitRaw);
  code = mndTransAppendCommitlog(pTrans, pCommitRaw);
  if (code != 0) {
    sdbFreeRaw(pCommitRaw);
    goto END;
  }
  MND_TMQ_RETURN_CHECK(sdbSetRawStatus(pCommitRaw, SDB_STATUS_DROPPED));

END:
  PRINT_LOG_END
  return code;
}

int32_t mndSetConsumerDropLogsForCqGroup(SMnode *pMnode, STrans *pTrans, SMqConsumerObj *pDropConsumer,
                                         const SMqConsumerObj *pCurrentConsumer, const char *topic,
                                         const char *group) {
  if (pMnode == NULL || pDropConsumer == NULL || pTrans == NULL || pCurrentConsumer == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  int32_t code = mndCqRetireConsumerForGroupDrop(pMnode, pTrans, pCurrentConsumer, topic, group);
  if (code != 0) return code;
  SSdbRaw *pCommitRaw = mndConsumerActionEncode(pDropConsumer);
  if (pCommitRaw == NULL) return terrno;
  code = mndTransAppendCommitlog(pTrans, pCommitRaw);
  if (code != 0) {
    sdbFreeRaw(pCommitRaw);
    return code;
  }
  return sdbSetRawStatus(pCommitRaw, SDB_STATUS_DROPPED);
}

int32_t mndSetConsumerDropLogsForCqTopic(SMnode *pMnode, STrans *pTrans, SMqConsumerObj *pDropConsumer,
                                         const SMqConsumerObj *pCurrentConsumer, const char *topic) {
  if (pMnode == NULL || pDropConsumer == NULL || pTrans == NULL || pCurrentConsumer == NULL || topic == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  int32_t code = mndCqRetireConsumerForTopicDrop(pMnode, pTrans, pCurrentConsumer, topic);
  if (code != 0) return code;
  SSdbRaw *pCommitRaw = mndConsumerActionEncode(pDropConsumer);
  if (pCommitRaw == NULL) return terrno;
  code = mndTransAppendCommitlog(pTrans, pCommitRaw);
  if (code != 0) {
    sdbFreeRaw(pCommitRaw);
    return code;
  }
  return sdbSetRawStatus(pCommitRaw, SDB_STATUS_DROPPED);
}

int32_t mndSetConsumerCommitLogs(STrans *pTrans, SMqConsumerObj *pConsumer) {
  if (pConsumer == NULL || pTrans == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  int32_t  code = 0;
  int32_t lino = 0;
  PRINT_LOG_START
  SSdbRaw *pCommitRaw = mndConsumerActionEncode(pConsumer);
  MND_TMQ_NULL_CHECK(pCommitRaw);
  code = mndTransAppendCommitlog(pTrans, pCommitRaw);
  if (code != 0) {
    sdbFreeRaw(pCommitRaw);
    goto END;
  }
  MND_TMQ_RETURN_CHECK(sdbSetRawStatus(pCommitRaw, SDB_STATUS_READY));
END:

  return code;
}

static void freeItem(void *param) {
  if (param == NULL) {
    return;
  }
  void *pItem = *(void **)param;
  if (pItem != NULL) {
    taosMemoryFree(pItem);
  }
}

#define ADD_TOPIC_TO_ARRAY(element, array) \
char *newTopicCopy = taosStrdup(element); \
MND_TMQ_NULL_CHECK(newTopicCopy);\
if (taosArrayPush(pConsumerNew->array, &newTopicCopy) == NULL){\
  taosMemoryFree(newTopicCopy);\
  code = terrno;\
  goto END;\
}

static int32_t getTopicAddDelete(SMqConsumerObj *pExistedConsumer, SMqConsumerObj *pConsumerNew){
  if (pExistedConsumer == NULL || pConsumerNew == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  int32_t code = 0;
  int32_t lino = 0;
  PRINT_LOG_START
  taosRLockLatch(&pExistedConsumer->lock);

  pConsumerNew->rebNewTopics = taosArrayInit(0, sizeof(void *));
  MND_TMQ_NULL_CHECK(pConsumerNew->rebNewTopics);
  pConsumerNew->rebRemovedTopics = taosArrayInit(0, sizeof(void *));
  MND_TMQ_NULL_CHECK(pConsumerNew->rebRemovedTopics);

  int32_t newTopicNum = taosArrayGetSize(pConsumerNew->assignedTopics);
  int32_t oldTopicNum = taosArrayGetSize(pExistedConsumer->currentTopics);
  int32_t i = 0, j = 0;
  while (i < oldTopicNum || j < newTopicNum) {
    if (i >= oldTopicNum) {
      void* tmp = taosArrayGetP(pConsumerNew->assignedTopics, j);
      MND_TMQ_NULL_CHECK(tmp);
      ADD_TOPIC_TO_ARRAY(tmp, rebNewTopics);
      j++;
      continue;
    } else if (j >= newTopicNum) {
      void* tmp = taosArrayGetP(pExistedConsumer->currentTopics, i);
      MND_TMQ_NULL_CHECK(tmp);
      ADD_TOPIC_TO_ARRAY(tmp, rebRemovedTopics);
      i++;
      continue;
    } else {
      char *oldTopic = taosArrayGetP(pExistedConsumer->currentTopics, i);
      MND_TMQ_NULL_CHECK(oldTopic);
      char *newTopic = taosArrayGetP(pConsumerNew->assignedTopics, j);
      MND_TMQ_NULL_CHECK(newTopic);
      int   comp = strcmp(oldTopic, newTopic);
      if (comp == 0) {
        i++;
        j++;
        continue;
      } else if (comp < 0) {
        ADD_TOPIC_TO_ARRAY(oldTopic, rebRemovedTopics);
        i++;
        continue;
      } else {
        ADD_TOPIC_TO_ARRAY(newTopic, rebNewTopics);
        j++;
        continue;
      }
    }
  }
  // no topics need to be rebalanced
  if (taosArrayGetSize(pConsumerNew->rebNewTopics) == 0 && taosArrayGetSize(pConsumerNew->rebRemovedTopics) == 0) {
    code = TSDB_CODE_TMQ_NO_NEED_REBALANCE;
  }

END:
  taosRUnLockLatch(&pExistedConsumer->lock);
  PRINT_LOG_END
  return code;
}

static int32_t checkAndSortTopic(SMnode *pMnode, SArray *pTopicList){
  if (pTopicList == NULL || pMnode == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  taosArraySort(pTopicList, taosArrayCompareString);
  taosArrayRemoveDuplicate(pTopicList, taosArrayCompareString, freeItem);

  int32_t newTopicNum = taosArrayGetSize(pTopicList);
  for (int i = 0; i < newTopicNum; i++) {
    int32_t gNum = mndGetGroupNumByTopic(pMnode, (const char *)taosArrayGetP(pTopicList, i));
    if (gNum >= MND_MAX_GROUP_PER_TOPIC) {
      return TSDB_CODE_TMQ_GROUP_OUT_OF_RANGE;
    }
  }
  return 0;
}

static int32_t buildSubConsumer(SMnode *pMnode, SCMSubscribeReq *subscribe, const SRpcMsg *pMsg,
                                bool *pOwnerMismatch, SMqConsumerObj **ppConsumer){
  if (pMnode == NULL || subscribe == NULL || pMsg == NULL ||
      pOwnerMismatch == NULL || ppConsumer == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  int64_t         consumerId = subscribe->consumerId;
  char           *cgroup     = subscribe->cgroup;
  SMqConsumerObj *pConsumerNew     = NULL;
  SMqConsumerObj *pExistedConsumer = NULL;
  int32_t lino = 0;
  PRINT_LOG_START
  int32_t code = mndAcquireConsumer(pMnode, consumerId, &pExistedConsumer);
  if (code != 0) {
    mInfo("receive tmq subscribe request from new consumer:0x%" PRIx64
              ",cgroup:%s, numOfTopics:%d", consumerId,
          subscribe->cgroup, (int32_t)taosArrayGetSize(subscribe->topicNames));

    MND_TMQ_RETURN_CHECK(tNewSMqConsumerObj(consumerId, cgroup, CONSUMER_INSERT_SUB, NULL, subscribe, &pConsumerNew));
  } else {
    taosRLockLatch(&pExistedConsumer->lock);
    code = validateConsumerOwner(pMsg, pExistedConsumer);
    int32_t status = atomic_load_32(&pExistedConsumer->status);
    taosRUnLockLatch(&pExistedConsumer->lock);

    if (code != TSDB_CODE_SUCCESS) {
      *pOwnerMismatch = true;
      lino = __LINE__;
      goto END;
    }

    mInfo("receive tmq subscribe request from existed consumer:0x%" PRIx64
              ",cgroup:%s, current status:%d(%s), subscribe topic num: %d",
          consumerId, subscribe->cgroup, status, mndConsumerStatusName(status),
          (int32_t)taosArrayGetSize(subscribe->topicNames));

    if (status != MQ_CONSUMER_STATUS_READY) {
      code = TSDB_CODE_MND_CONSUMER_NOT_READY;
      goto END;
    }
    MND_TMQ_RETURN_CHECK(tNewSMqConsumerObj(consumerId, cgroup, CONSUMER_UPDATE_SUB, NULL, subscribe, &pConsumerNew));
    MND_TMQ_RETURN_CHECK(getTopicAddDelete(pExistedConsumer, pConsumerNew));
  }
  if (ppConsumer){
    *ppConsumer = pConsumerNew;
    pConsumerNew = NULL;
  }

END:
  PRINT_LOG_END
  mndReleaseConsumer(pMnode, pExistedConsumer);
  tDeleteSMqConsumerObj(pConsumerNew);
  return code;
}

int32_t mndBuildCqConsumerUpdate(SRpcMsg *pMsg, SMqConsumerObj *pConsumer, SCMSubscribeReq *subscribe,
                                 SMqConsumerObj **ppConsumerNew) {
  if (pMsg == NULL || pConsumer == NULL || subscribe == NULL || ppConsumerNew == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  int32_t code = 0;
  taosRLockLatch(&pConsumer->lock);
  code = validateConsumerOwner(pMsg, pConsumer);
  if (code == 0 && strcmp(subscribe->cgroup, pConsumer->cgroup) != 0) {
    code = TSDB_CODE_TMQ_CONSUMER_MISMATCH;
  }
  taosRUnLockLatch(&pConsumer->lock);
  if (code != 0) return code;

  SMqConsumerObj *pConsumerNew = NULL;
  code = tNewSMqConsumerObj(subscribe->consumerId, subscribe->cgroup, CONSUMER_UPDATE_SUB, NULL,
                            subscribe, &pConsumerNew);
  if (code == 0) code = getTopicAddDelete(pConsumer, pConsumerNew);
  if (code != 0) {
    tDeleteSMqConsumerObj(pConsumerNew);
    return code;
  }
  *ppConsumerNew = pConsumerNew;
  return 0;
}

int32_t mndProcessSubscribeReq(SRpcMsg *pMsg) {
  if (pMsg == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  SMnode         *pMnode = pMsg->info.node;
  char           *msgStr = pMsg->pCont;
  int32_t         code = 0;
  int32_t         lino = 0;
  SMqConsumerObj *pConsumerNew = NULL;
  STrans         *pTrans = NULL;
  bool            ownerMismatch = false;
  SUserObj       *pUser = NULL;

  PRINT_LOG_START
  SCMSubscribeReq subscribe = {0};
  MND_TMQ_RETURN_CHECK(tDeserializeSCMSubscribeReq(msgStr, &subscribe, pMsg->contLen));
  tstrncpy(subscribe.user, RPC_MSG_USER(pMsg), TSDB_USER_LEN);
  MND_TMQ_RETURN_CHECK(mndAcquireUser(pMnode, subscribe.user, &pUser));
  int64_t cqConsumerId = subscribe.consumerId;
  SCqConsumerIdentity *cqIdentity = sdbAcquire(pMnode->pSdb, SDB_CQ_CONSUMER_IDENTITY, &cqConsumerId);
  if (cqIdentity != NULL) {
    bool retired = cqIdentity->retired;
    bool userMismatch = strcmp(cqIdentity->user, subscribe.user) != 0 ||
                        strcmp(cqIdentity->cgroup, subscribe.cgroup) != 0;
    sdbRelease(pMnode->pSdb, cqIdentity);
    if (retired) MND_TMQ_RETURN_CHECK(TSDB_CODE_TMQ_CONSUMER_CLOSED);
    if (userMismatch) MND_TMQ_RETURN_CHECK(TSDB_CODE_MND_NO_RIGHTS);
    MND_TMQ_RETURN_CHECK(TSDB_CODE_TMQ_CQ_NOT_SUPPORTED);
  }
  int32_t retained = mndCqHasRetainedConsumerOp(pMnode, subscribe.consumerId);
  if (retained < 0) MND_TMQ_RETURN_CHECK(retained);
  if (retained > 0) MND_TMQ_RETURN_CHECK(TSDB_CODE_MND_CONSUMER_NOT_READY);
  for (int32_t i = 0; i < taosArrayGetSize(subscribe.topicNames); ++i) {
    const char *topicName = taosArrayGetP(subscribe.topicNames, i);
    SMqTopicObj *topic = NULL;
    if (mndAcquireTopic(pMnode, topicName, &topic) == 0) {
      int8_t subType = topic->subType;
      mndReleaseTopic(pMnode, topic);
      if (subType == TOPIC_SUB_TYPE__CQ) MND_TMQ_RETURN_CHECK(TSDB_CODE_TMQ_CQ_NOT_SUPPORTED);
    }
  }
  mDebug("consumer:0x%" PRIx64 " subscribe uses authenticated owner:%s, "
         "QID:0x%" PRIx64 ":0x%" PRIx64,
         subscribe.consumerId, subscribe.user, pMsg->info.traceId.rootId,
         pMsg->info.traceId.msgId);
  bool unSubscribe = (taosArrayGetSize(subscribe.topicNames) == 0);
  if(unSubscribe){
    SMqConsumerObj *pConsumerTmp = NULL;
    MND_TMQ_RETURN_CHECK(mndAcquireConsumer(pMnode, subscribe.consumerId, &pConsumerTmp));
    taosRLockLatch(&pConsumerTmp->lock);
    code = validateConsumerOwner(pMsg, pConsumerTmp);
    size_t topicNum = code == TSDB_CODE_SUCCESS ? taosArrayGetSize(pConsumerTmp->assignedTopics) : 0;
    taosRUnLockLatch(&pConsumerTmp->lock);
    mndReleaseConsumer(pMnode, pConsumerTmp);
    if (code != TSDB_CODE_SUCCESS) {
      ownerMismatch = true;
      lino = __LINE__;
      goto END;
    }
    if (topicNum == 0){
      goto END;
    }
  }
  MND_TMQ_RETURN_CHECK(checkAndSortTopic(pMnode, subscribe.topicNames));
  mInfo(KEYOP("tmq-subscribe", "START") "consumer:0x%" PRIx64 " unSubscribe:%d topicNum:%d", subscribe.consumerId,
        unSubscribe, (int32_t)taosArrayGetSize(subscribe.topicNames));
  pTrans = mndTransCreate(pMnode, TRN_POLICY_RETRY,
                          (unSubscribe ? TRN_CONFLICT_NOTHING :TRN_CONFLICT_DB_INSIDE),
                          pMsg, "subscribe");
  MND_TMQ_NULL_CHECK(pTrans);

  MND_TMQ_RETURN_CHECK(validateTopics(pTrans, &subscribe, pMnode, RPC_MSG_USER(pMsg), RPC_MSG_TOKEN(pMsg)));
  MND_TMQ_RETURN_CHECK(buildSubConsumer(pMnode, &subscribe, pMsg, &ownerMismatch, &pConsumerNew));
  pConsumerNew->accountId = pUser->acctId;
  MND_TMQ_RETURN_CHECK(mndSetConsumerCommitLogs(pTrans, pConsumerNew));
  MND_TMQ_RETURN_CHECK(mndTransPrepare(pMnode, pTrans));
  code = TSDB_CODE_ACTION_IN_PROGRESS;

END:
  if (pUser != NULL) mndReleaseUser(pMnode, pUser);
  mndTransDrop(pTrans);
  tDeleteSMqConsumerObj(pConsumerNew);
  taosArrayDestroyP(subscribe.topicNames, NULL);
  code = (code == TSDB_CODE_TMQ_NO_NEED_REBALANCE ||
          (code == TSDB_CODE_MND_CONSUMER_NOT_EXIST && !ownerMismatch))
             ? 0
             : code;
  if (code != 0 && code != TSDB_CODE_ACTION_IN_PROGRESS){
    mError(KEYOP("tmq-subscribe", "FAIL") "tmq subscribe request from consumer:0x%" PRIx64 " failed, code:%d",
           subscribe.consumerId, code);
  } else {
    mInfo(KEYOP("tmq-subscribe", "END") "tmq subscribe request from consumer:0x%" PRIx64 " processed, code:%d",
          subscribe.consumerId, code);
  }
  return code;
}

SSdbRaw *mndConsumerActionEncode(SMqConsumerObj *pConsumer) {
  if (pConsumer == NULL) {
    return NULL;
  }
  int32_t code = 0;
  int32_t lino = 0;
  terrno = TSDB_CODE_OUT_OF_MEMORY;

  void   *buf = NULL;
  int8_t  version = MND_CONSUMER_VER_NUMBER;
  int32_t tlen = tEncodeSMqConsumerObj(NULL, pConsumer, version);
  int32_t size = sizeof(int32_t) + tlen + MND_CONSUMER_RESERVE_SIZE;

  SSdbRaw *pRaw = sdbAllocRaw(SDB_CONSUMER, version, size);
  if (pRaw == NULL) goto CM_ENCODE_OVER;

  buf = taosMemoryMalloc(tlen);
  if (buf == NULL) goto CM_ENCODE_OVER;

  void *abuf = buf;
  if(tEncodeSMqConsumerObj(&abuf, pConsumer, version) < 0){
    goto CM_ENCODE_OVER;
  }

  int32_t dataPos = 0;
  SDB_SET_INT32(pRaw, dataPos, tlen, CM_ENCODE_OVER);
  SDB_SET_BINARY(pRaw, dataPos, buf, tlen, CM_ENCODE_OVER);
  SDB_SET_RESERVE(pRaw, dataPos, MND_CONSUMER_RESERVE_SIZE, CM_ENCODE_OVER);
  SDB_SET_DATALEN(pRaw, dataPos, CM_ENCODE_OVER);

  terrno = TSDB_CODE_SUCCESS;

CM_ENCODE_OVER:
  taosMemoryFreeClear(buf);
  if (terrno != 0) {
    mError("consumer:0x%" PRIx64 " failed to encode to raw:%p since %s", pConsumer->consumerId, pRaw, terrstr());
    sdbFreeRaw(pRaw);
    return NULL;
  }

  mTrace("consumer:0x%" PRIx64 ", encode to raw:%p, row:%p", pConsumer->consumerId, pRaw, pConsumer);
  return pRaw;
}

SSdbRow *mndConsumerActionDecode(SSdbRaw *pRaw) {
  if (pRaw == NULL) {
    return NULL;
  }
  int32_t         code = 0;
  int32_t         lino = 0;
  SSdbRow        *pRow = NULL;
  SMqConsumerObj *pConsumer = NULL;
  void           *buf = NULL;

  terrno = 0;
  int8_t sver = 0;
  if (sdbGetRawSoftVer(pRaw, &sver) != 0) {
    goto CM_DECODE_OVER;
  }

  if (sver < 1 || sver > MND_CONSUMER_VER_NUMBER) {
    terrno = TSDB_CODE_SDB_INVALID_DATA_VER;
    goto CM_DECODE_OVER;
  }

  pRow = sdbAllocRow(sizeof(SMqConsumerObj));
  if (pRow == NULL) {
    goto CM_DECODE_OVER;
  }

  pConsumer = sdbGetRowObj(pRow);
  if (pConsumer == NULL) {
    goto CM_DECODE_OVER;
  }

  int32_t dataPos = 0;
  int32_t len;
  SDB_GET_INT32(pRaw, dataPos, &len, CM_DECODE_OVER);
  buf = taosMemoryMalloc(len);
  if (buf == NULL) {
    terrno = TSDB_CODE_OUT_OF_MEMORY;
    goto CM_DECODE_OVER;
  }

  SDB_GET_BINARY(pRaw, dataPos, buf, len, CM_DECODE_OVER);
  SDB_GET_RESERVE(pRaw, dataPos, MND_CONSUMER_RESERVE_SIZE, CM_DECODE_OVER);

  if (tDecodeSMqConsumerObj(buf, (const void *)((const char *)buf + len), pConsumer, sver) == NULL) {
    terrno = TSDB_CODE_OUT_OF_MEMORY;  // TODO set correct error code
    goto CM_DECODE_OVER;
  }

CM_DECODE_OVER:
  taosMemoryFreeClear(buf);
  if (terrno != TSDB_CODE_SUCCESS) {
    mError("consumer:0x%" PRIx64 " failed to decode from raw:%p since %s",
           pConsumer == NULL ? 0 : pConsumer->consumerId, pRaw, terrstr());
    taosMemoryFreeClear(pRow);
  }

  return pRow;
}

static int32_t mndConsumerActionInsert(SSdb *pSdb, SMqConsumerObj *pConsumer) {
  if (pConsumer == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  mInfo("consumer:0x%" PRIx64 " sub insert, cgroup:%s status:%d(%s) epoch:%d", pConsumer->consumerId, pConsumer->cgroup,
        pConsumer->status, mndConsumerStatusName(pConsumer->status), pConsumer->epoch);
  pConsumer->subscribeTime = pConsumer->createTime;
  return 0;
}

static int32_t mndConsumerActionDelete(SSdb *pSdb, SMqConsumerObj *pConsumer) {
  if (pConsumer == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  mInfo("consumer:0x%" PRIx64 " perform delete action, status:(%d)%s", pConsumer->consumerId, pConsumer->status,
        mndConsumerStatusName(pConsumer->status));
  tClearSMqConsumerObj(pConsumer);
  return 0;
}

// remove from topic list
static void removeFromTopicList(SArray *topicList, const char *pTopic, int64_t consumerId, char *type) {
  if (topicList == NULL || pTopic == NULL) {
    return;
  }
  int32_t size = taosArrayGetSize(topicList);
  for (int32_t i = 0; i < size; i++) {
    char *p = taosArrayGetP(topicList, i);
    if (strcmp(pTopic, p) == 0) {
      taosArrayRemove(topicList, i);
      taosMemoryFree(p);

      mInfo("tmq rebalance consumer:0x%" PRIx64 " remove topic:%s in the %s topic list, remain newTopics:%d",
            consumerId, pTopic, type, (int)taosArrayGetSize(topicList));
      break;
    }
  }
}

static bool existInCurrentTopicList(const SMqConsumerObj *pConsumer, const char *pTopic) {
  if (pConsumer == NULL || pTopic == NULL) {
    return false;
  }
  bool    existing = false;
  int32_t size = taosArrayGetSize(pConsumer->currentTopics);
  for (int32_t i = 0; i < size; i++) {
    char *topic = taosArrayGetP(pConsumer->currentTopics, i);
    if (topic && strcmp(topic, pTopic) == 0) {
      existing = true;
      break;
    }
  }

  return existing;
}

static int32_t mndConsumerActionUpdate(SSdb *pSdb, SMqConsumerObj *pOldConsumer, SMqConsumerObj *pNewConsumer) {
  if (pOldConsumer == NULL || pNewConsumer == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  int32_t lino = 0;
  int32_t code = 0;
  char *pNewTopic = NULL;
  PRINT_LOG_START
  taosWLockLatch(&pOldConsumer->lock);
  mInfo("consumer:0x%" PRIx64 " perform update action, update type:%d, subscribe-time:%" PRId64 ", createTime:%" PRId64,
        pOldConsumer->consumerId, pNewConsumer->updateType, pOldConsumer->subscribeTime, pOldConsumer->createTime);

  if (pNewConsumer->updateType == CONSUMER_UPDATE_SUB) {
    TSWAP(pOldConsumer->rebNewTopics, pNewConsumer->rebNewTopics);
    TSWAP(pOldConsumer->rebRemovedTopics, pNewConsumer->rebRemovedTopics);
    TSWAP(pOldConsumer->assignedTopics, pNewConsumer->assignedTopics);

    pOldConsumer->subscribeTime = taosGetTimestampMs();
    pOldConsumer->status = MQ_CONSUMER_STATUS_REBALANCE;
    atomic_store_32(&pOldConsumer->hbStatus, 0);
    atomic_store_32(&pOldConsumer->pollStatus, 0);
    mInfo("consumer:0x%" PRIx64 " subscribe update, modify existed consumer, reset hb/poll status", pOldConsumer->consumerId);
  } else if (pNewConsumer->updateType == CONSUMER_UPDATE_REB) {
    // A rebalance result is computed from a subscription snapshot and persisted asynchronously
    // (raft proposal + redo actions on all vgroups), so a subscribe/unsubscribe request can be
    // committed in between. Such a request sets the consumer to REBALANCE and moves the changed
    // topics into rebNewTopics/rebRemovedTopics, waiting for the next rebalance round to apply
    // them. Overwriting the status with READY here makes checkOneConsumer() skip those pending
    // changes (the READY branch only handles vgroup split, offline and unsubscribe-all cases), so
    // the never-applied rebRemovedTopics keeps checkConsumer() reporting
    // TSDB_CODE_MND_TOPIC_SUBSCRIBED and `drop topic` keeps failing until the session times out,
    // while currentTopics stays stale as well.
    // Drop the stale result instead and leave the consumer in REBALANCE, so that the next round
    // rebalances the latest state. rebalanceTime is intentionally kept: it still refers to the
    // last accepted rebalance.
    int32_t curStatus = atomic_load_32(&pOldConsumer->status);
    if (curStatus != MQ_CONSUMER_STATUS_READY) {
      mInfo("tmq rebalance consumer:0x%" PRIx64
            " skip stale rebalance update since consumer status is %d(%s), epoch:%d, pending new topics:%d, "
            "pending removed topics:%d, a newer subscribe/unsubscribe request is pending rebalance",
            pOldConsumer->consumerId, curStatus, mndConsumerStatusName(curStatus), pOldConsumer->epoch,
            (int)taosArrayGetSize(pOldConsumer->rebNewTopics), (int)taosArrayGetSize(pOldConsumer->rebRemovedTopics));
    } else {
      (void)atomic_add_fetch_32(&pOldConsumer->epoch, 1);
      pOldConsumer->status = MQ_CONSUMER_STATUS_READY;
      pOldConsumer->rebalanceTime = taosGetTimestampMs();
      mInfo("tmq rebalance consumer:0x%" PRIx64 " rebalance update, only rebalance time", pOldConsumer->consumerId);
    }
  } else if (pNewConsumer->updateType == CONSUMER_ADD_REB) {
    void *tmp = taosArrayGetP(pNewConsumer->rebNewTopics, 0);
    MND_TMQ_NULL_CHECK(tmp);
    char *pNewTopic = taosStrdup(tmp);
    MND_TMQ_NULL_CHECK(pNewTopic);
    removeFromTopicList(pOldConsumer->rebNewTopics, pNewTopic, pOldConsumer->consumerId, "new");
    bool existing = existInCurrentTopicList(pOldConsumer, pNewTopic);
    if (existing) {
      mError("tmq rebalance consumer:0x%" PRIx64 " add new topic:%s should not in currentTopics", pOldConsumer->consumerId, pNewTopic);
    } else {
      MND_TMQ_NULL_CHECK(taosArrayPush(pOldConsumer->currentTopics, &pNewTopic));
      pNewTopic = NULL;
      taosArraySort(pOldConsumer->currentTopics, taosArrayCompareString);
    }

    int32_t status = pOldConsumer->status;
    if (taosArrayGetSize(pOldConsumer->rebNewTopics) == 0 && taosArrayGetSize(pOldConsumer->rebRemovedTopics) == 0) {
      pOldConsumer->status = MQ_CONSUMER_STATUS_READY;
    }

    pOldConsumer->rebalanceTime = taosGetTimestampMs();
    (void)atomic_add_fetch_32(&pOldConsumer->epoch, 1);

    mInfo("tmq rebalance consumer:0x%" PRIx64 " rebalance update add, state (%d)%s -> (%d)%s, new epoch:%d, reb-time:%" PRId64
          ", current topics:%d, newTopics:%d, removeTopics:%d",
          pOldConsumer->consumerId, status, mndConsumerStatusName(status), pOldConsumer->status,
          mndConsumerStatusName(pOldConsumer->status), pOldConsumer->epoch, pOldConsumer->rebalanceTime,
          (int)taosArrayGetSize(pOldConsumer->currentTopics), (int)taosArrayGetSize(pOldConsumer->rebNewTopics),
          (int)taosArrayGetSize(pOldConsumer->rebRemovedTopics));

  } else if (pNewConsumer->updateType == CONSUMER_REMOVE_REB) {
    char *topic = taosArrayGetP(pNewConsumer->rebRemovedTopics, 0);
    MND_TMQ_NULL_CHECK(topic);
    removeFromTopicList(pOldConsumer->rebRemovedTopics, topic, pOldConsumer->consumerId, "remove");
    removeFromTopicList(pOldConsumer->currentTopics, topic, pOldConsumer->consumerId, "current");

    int32_t status = pOldConsumer->status;
    if (taosArrayGetSize(pOldConsumer->rebNewTopics) == 0 && taosArrayGetSize(pOldConsumer->rebRemovedTopics) == 0) {
      pOldConsumer->status = MQ_CONSUMER_STATUS_READY;
    }
    pOldConsumer->rebalanceTime = taosGetTimestampMs();
    (void)atomic_add_fetch_32(&pOldConsumer->epoch, 1);

    mInfo("tmq rebalanceconsumer:0x%" PRIx64 " rebalance update remove, state (%d)%s -> (%d)%s, new epoch:%d, reb-time:%" PRId64
          ", current topics:%d, newTopics:%d, removeTopics:%d",
          pOldConsumer->consumerId, status, mndConsumerStatusName(status), pOldConsumer->status,
          mndConsumerStatusName(pOldConsumer->status), pOldConsumer->epoch, pOldConsumer->rebalanceTime,
          (int)taosArrayGetSize(pOldConsumer->currentTopics), (int)taosArrayGetSize(pOldConsumer->rebNewTopics),
          (int)taosArrayGetSize(pOldConsumer->rebRemovedTopics));
  } else if (pNewConsumer->updateType == CONSUMER_CQ_UPDATE_SUB) {
    code = mndCqValidateConsumerReceiptTransition(pOldConsumer, pNewConsumer);
    if (code == 0) {
      TSWAP(pOldConsumer->rebNewTopics, pNewConsumer->rebNewTopics);
      TSWAP(pOldConsumer->rebRemovedTopics, pNewConsumer->rebRemovedTopics);
      TSWAP(pOldConsumer->assignedTopics, pNewConsumer->assignedTopics);
      pOldConsumer->subscribeTime = taosGetTimestampMs();
      pOldConsumer->status = MQ_CONSUMER_STATUS_REBALANCE;
      atomic_store_32(&pOldConsumer->hbStatus, 0);
      atomic_store_32(&pOldConsumer->pollStatus, 0);
      if (pNewConsumer->sessionTimeoutMs > 0) pOldConsumer->sessionTimeoutMs = pNewConsumer->sessionTimeoutMs;
      if (pNewConsumer->maxPollIntervalMs > 0) pOldConsumer->maxPollIntervalMs = pNewConsumer->maxPollIntervalMs;
      pOldConsumer->cqOpHighWater = pNewConsumer->cqOpHighWater;
      pOldConsumer->cqLatestOpId = pNewConsumer->cqLatestOpId;
      pOldConsumer->cqLatestRequestSeq = pNewConsumer->cqLatestRequestSeq;
      pOldConsumer->cqLastPublishedOpId = pNewConsumer->cqLastPublishedOpId;
      pOldConsumer->cqLastPublishedSeq = pNewConsumer->cqLastPublishedSeq;
      pOldConsumer->cqLatestStage = pNewConsumer->cqLatestStage;
    }
  } else if (pNewConsumer->updateType == CONSUMER_CQ_RECEIPT) {
    code = mndCqValidateConsumerReceiptTransition(pOldConsumer, pNewConsumer);
    if (code == 0) {
      if (pNewConsumer->sessionTimeoutMs > 0) pOldConsumer->sessionTimeoutMs = pNewConsumer->sessionTimeoutMs;
      if (pNewConsumer->maxPollIntervalMs > 0) {
        pOldConsumer->maxPollIntervalMs = pNewConsumer->maxPollIntervalMs;
      }
      pOldConsumer->cqOpHighWater = pNewConsumer->cqOpHighWater;
      pOldConsumer->cqLatestOpId = pNewConsumer->cqLatestOpId;
      pOldConsumer->cqLatestRequestSeq = pNewConsumer->cqLatestRequestSeq;
      pOldConsumer->cqLastPublishedOpId = pNewConsumer->cqLastPublishedOpId;
      pOldConsumer->cqLastPublishedSeq = pNewConsumer->cqLastPublishedSeq;
      pOldConsumer->cqLatestStage = pNewConsumer->cqLatestStage;
      pOldConsumer->subscribeTime = taosGetTimestampMs();
      pOldConsumer->status = MQ_CONSUMER_STATUS_READY;
    }
  }

END:
  taosMemoryFree(pNewTopic);
  taosWUnLockLatch(&pOldConsumer->lock);

  PRINT_LOG_END

  return code;
}

int32_t mndAcquireConsumer(SMnode *pMnode, int64_t consumerId, SMqConsumerObj** pConsumer) {
  if (pMnode == NULL || pConsumer == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  SSdb           *pSdb = pMnode->pSdb;
  *pConsumer = sdbAcquire(pSdb, SDB_CONSUMER, &consumerId);
  if (*pConsumer == NULL) {
    return TSDB_CODE_MND_CONSUMER_NOT_EXIST;
  }
  return 0;
}

void mndReleaseConsumer(SMnode *pMnode, SMqConsumerObj *pConsumer) {
  if (pMnode == NULL || pConsumer == NULL) {
    return;
  }
  SSdb *pSdb = pMnode->pSdb;
  sdbRelease(pSdb, pConsumer);
}

// Positions of the expensive columns in consumerSchema.
#define MND_CONSUMER_TOPICS_COL_IDX     6
#define MND_CONSUMER_PARAMETERS_COL_IDX 10

static int32_t buildResult(SMqConsumerObj *pConsumer, SShowObj *pShow, SSDataBlock *pBlock, int32_t numOfRows, const char* showTopic, bool hasTopic) {
  int32_t         code = 0;
  int32_t         lino = 0;
  SColumnInfoData *pColInfo = NULL;
  int32_t          cols = 0;
  char * parasStr = NULL;
  char           *status = NULL;
  bool             needTopics = mndShowColRequested(pShow, MND_CONSUMER_TOPICS_COL_IDX);
  bool             needParams = mndShowColRequested(pShow, MND_CONSUMER_PARAMETERS_COL_IDX);

  PRINT_LOG_START
  // consumer id
  char consumerIdHex[TSDB_CONSUMER_ID_LEN + VARSTR_HEADER_SIZE] = {0};
  (void)snprintf(varDataVal(consumerIdHex), TSDB_CONSUMER_ID_LEN, "0x%" PRIx64, pConsumer->consumerId);
  varDataSetLen(consumerIdHex, strlen(varDataVal(consumerIdHex)));

  pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
  MND_TMQ_NULL_CHECK(pColInfo);
  MND_TMQ_RETURN_CHECK(colDataSetVal(pColInfo, numOfRows, (const char *)consumerIdHex, false));

  // consumer group
  char cgroup[TSDB_CGROUP_LEN + VARSTR_HEADER_SIZE] = {0};
  STR_TO_VARSTR(cgroup, pConsumer->cgroup);

  pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
  MND_TMQ_NULL_CHECK(pColInfo);
  MND_TMQ_RETURN_CHECK(colDataSetVal(pColInfo, numOfRows, (const char *)cgroup, false));

  // client id
  char clientId[TSDB_CLIENT_ID_LEN + VARSTR_HEADER_SIZE] = {0};
  STR_TO_VARSTR(clientId, pConsumer->clientId);

  pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
  MND_TMQ_NULL_CHECK(pColInfo);
  MND_TMQ_RETURN_CHECK(colDataSetVal(pColInfo, numOfRows, (const char *)clientId, false));

  // user
  char user[TSDB_USER_LEN + VARSTR_HEADER_SIZE] = {0};
  STR_TO_VARSTR(user, pConsumer->user);

  pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
  MND_TMQ_NULL_CHECK(pColInfo);
  MND_TMQ_RETURN_CHECK(colDataSetVal(pColInfo, numOfRows, (const char *)user, false));

  // fqdn
  char fqdn[TSDB_FQDN_LEN + VARSTR_HEADER_SIZE] = {0};
  STR_TO_VARSTR(fqdn, pConsumer->fqdn);

  pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
  MND_TMQ_NULL_CHECK(pColInfo);
  MND_TMQ_RETURN_CHECK(colDataSetVal(pColInfo, numOfRows, (const char *)fqdn, false));

  // status
  const char *pStatusName = mndConsumerStatusName(pConsumer->status);
  status = taosMemoryCalloc(1, pShow->pMeta->pSchemas[cols].bytes);
  MND_TMQ_NULL_CHECK(status);
  STR_TO_VARSTR(status, pStatusName);

  pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
  MND_TMQ_NULL_CHECK(pColInfo);
  MND_TMQ_RETURN_CHECK(colDataSetVal(pColInfo, numOfRows, (const char *)status, false));

  // one subscribed topic
  pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
  MND_TMQ_NULL_CHECK(pColInfo);
  if (!needTopics) {
    colDataSetNULL(pColInfo, numOfRows);
  } else if (hasTopic) {
    char        topic[TSDB_TOPIC_FNAME_LEN + VARSTR_HEADER_SIZE] = {0};
    mndTopicGetShowName(showTopic, topic + VARSTR_HEADER_SIZE);
    *(VarDataLenT *)(topic) = strlen(topic + VARSTR_HEADER_SIZE);
    MND_TMQ_RETURN_CHECK(colDataSetVal(pColInfo, numOfRows, (const char *)topic, false));
  } else {
    MND_TMQ_RETURN_CHECK(colDataSetVal(pColInfo, numOfRows, NULL, true));
  }

  // up time
  pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
  MND_TMQ_NULL_CHECK(pColInfo);
  MND_TMQ_RETURN_CHECK(colDataSetVal(pColInfo, numOfRows, (const char *)&pConsumer->createTime, false));

  // subscribe time
  pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
  MND_TMQ_NULL_CHECK(pColInfo);
  MND_TMQ_RETURN_CHECK(colDataSetVal(pColInfo, numOfRows, (const char *)&pConsumer->subscribeTime, false));

  // rebalance time
  pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
  MND_TMQ_NULL_CHECK(pColInfo);
  MND_TMQ_RETURN_CHECK(colDataSetVal(pColInfo, numOfRows, (const char *)&pConsumer->rebalanceTime, pConsumer->rebalanceTime == 0));

  pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
  MND_TMQ_NULL_CHECK(pColInfo);
  if (needParams) {
    char         buf[TSDB_OFFSET_LEN] = {0};
    STqOffsetVal pVal = {.type = pConsumer->resetOffsetCfg};
    tFormatOffset(buf, TSDB_OFFSET_LEN, &pVal);

    parasStr = taosMemoryCalloc(1, pShow->pMeta->pSchemas[cols - 1].bytes);
    MND_TMQ_NULL_CHECK(parasStr);
    (void)snprintf(varDataVal(parasStr), pShow->pMeta->pSchemas[cols - 1].bytes - VARSTR_HEADER_SIZE,
                   "tbname:%d,commit:%d,interval:%dms,reset:%s", pConsumer->withTbName, pConsumer->autoCommit,
                   pConsumer->autoCommitInterval, buf);
    varDataSetLen(parasStr, strlen(varDataVal(parasStr)));
    MND_TMQ_RETURN_CHECK(colDataSetVal(pColInfo, numOfRows, (const char *)parasStr, false));
  } else {
    colDataSetNULL(pColInfo, numOfRows);
  }

  // rebalance time
  pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
  MND_TMQ_NULL_CHECK(pColInfo);
  MND_TMQ_RETURN_CHECK(colDataSetVal(pColInfo, numOfRows, (const char *)&pConsumer->pollTime, pConsumer->pollTime == 0));

END:
  PRINT_LOG_END
  taosMemoryFreeClear(status);
  taosMemoryFreeClear(parasStr);
  return code;
}

static int32_t retrieveCqConsumerTopics(SRpcMsg *pReq, SMqConsumerObj *pConsumer, SUserObj *pOperUser,
                                        bool showAll, int32_t *numOfRows, SShowObj *pShow,
                                        SSDataBlock *pBlock, int32_t rowsCapacity) {
  SMnode *pMnode = pReq->info.node;
  SSdb *pSdb = pMnode->pSdb;
  SCqSubscribeOp *op = NULL;
  SMqTopicObj *pTopic = NULL;
  int32_t code = 0;
  int32_t lino = 0;
  PRINT_LOG_START

  int64_t opId = pConsumer->cqLastPublishedOpId;
  if (opId == 0) goto END;
  op = sdbAcquire(pSdb, SDB_CQ_SUBSCRIBE_OP, &opId);
  if (op == NULL || op->consumerId != pConsumer->consumerId || op->stage != CQ_SUB_OP_ACTIVE) goto END;

  for (int32_t index = 0; index < taosArrayGetSize(op->newTopics) && *numOfRows < rowsCapacity; ++index) {
    const SCqTopicInstanceRef *ref = taosArrayGet(op->newTopics, index);
    if (ref == NULL || ref->topicType != CQ_SUB_TOPIC_CQ) continue;
    if (mndAcquireTopic(pMnode, ref->topic, &pTopic) != 0 || pTopic->subType != TOPIC_SUB_TYPE__CQ) {
      mndReleaseTopic(pMnode, pTopic);
      pTopic = NULL;
      continue;
    }

    bool showConsumer =
        showAll || strncmp(pConsumer->user, pOperUser->name, TSDB_USER_LEN) == 0 ||
        mndCqCheckTopicPrivilege(pReq, pTopic, PRIV_CONSUMER_SHOW) == 0;
    if (showConsumer) {
      MND_TMQ_RETURN_CHECK(blockDataEnsureCapacity(pBlock, *numOfRows + 1));
      MND_TMQ_RETURN_CHECK(buildResult(pConsumer, pShow, pBlock, *numOfRows, ref->topic, true));
      ++(*numOfRows);
    }

    mndReleaseTopic(pMnode, pTopic);
    pTopic = NULL;
  }

END:
  PRINT_LOG_END
  mndReleaseTopic(pMnode, pTopic);
  sdbRelease(pSdb, op);
  return code;
}

static int32_t retrieveOneConsumer(SRpcMsg *pReq, SMqConsumerObj *pConsumer, SUserObj *pOperUser, bool showAll,
                                   int32_t *numOfRows, SShowObj *pShow, SSDataBlock *pBlock, int32_t rowsCapacity) {
  int32_t code = 0;
  int32_t lino = 0;
  SMnode *pMnode = pReq->info.node;
  PRINT_LOG_START
  taosRLockLatch(&pConsumer->lock);
  mDebug("showing consumer:0x%" PRIx64, pConsumer->consumerId);
  int32_t topicSz = taosArrayGetSize(pConsumer->assignedTopics);

  if (*numOfRows + topicSz > rowsCapacity) {
    MND_TMQ_RETURN_CHECK(blockDataEnsureCapacity(pBlock, *numOfRows + topicSz));
  }

  for (int32_t i = 0; i < topicSz; i++) {
    char *pTopicFName = taosArrayGetP(pConsumer->assignedTopics, i);
    if (!showAll && (strncmp(pOperUser->name, pConsumer->user, TSDB_USER_LEN) != 0)) {
      bool         showConsumer = false;
      SMqTopicObj *pTopic = NULL;
      (void)mndAcquireTopic(pMnode, pTopicFName, &pTopic);
      if (pTopic) {
        if (pTopic->subType == TOPIC_SUB_TYPE__CQ) {
          showConsumer = mndCqCheckTopicPrivilege(pReq, pTopic, PRIV_CONSUMER_SHOW) == 0;
        } else {
          SName name = {0};  // 1.topic1
          if (0 == tNameFromString(&name, pTopic->name, T_NAME_ACCT | T_NAME_DB)) {
            if (0 == mndCheckObjPrivilegeRecF(pMnode, pOperUser, PRIV_CONSUMER_SHOW, PRIV_OBJ_TOPIC,
                                              pTopic->ownerId, pTopic->db, name.dbname)) {
              showConsumer = true;
            }
          }
        }
        mndReleaseTopic(pMnode, pTopic);
      }
      if (!showConsumer) {
        continue;
      }
    }
    // char  topic[TSDB_TOPIC_FNAME_LEN] = {0};
    // mndTopicGetShowName(showTopic, topic);
    MND_TMQ_RETURN_CHECK(buildResult(pConsumer, pShow, pBlock, *numOfRows, pTopicFName, true));
    (*numOfRows)++;
  }
  MND_TMQ_RETURN_CHECK(
      retrieveCqConsumerTopics(pReq, pConsumer, pOperUser, showAll, numOfRows, pShow, pBlock, rowsCapacity));

END:
  taosRUnLockLatch(&pConsumer->lock);
  PRINT_LOG_END
  return code;
}

static int32_t mndRetrieveConsumer(SRpcMsg *pReq, SShowObj *pShow, SSDataBlock *pBlock, int32_t rowsCapacity) {
  if (pReq == NULL || pShow == NULL || pBlock == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  SMnode         *pMnode = pReq->info.node;
  SSdb           *pSdb = pMnode->pSdb;
  int32_t         numOfRows = 0;
  SMqConsumerObj *pConsumer = NULL;
  SUserObj       *pOperUser = NULL;
  int32_t         code = 0;
  int32_t         lino = 0;
  bool            showAll = false;
  char            objFName[TSDB_OBJ_FNAME_LEN + 1] = {0};
  PRINT_LOG_START

  MND_TMQ_RETURN_CHECK(mndAcquireUser(pMnode, RPC_MSG_USER(pReq), &pOperUser));
  (void)snprintf(objFName, sizeof(objFName), "%d.*", pOperUser->acctId);
  showAll = (0 == mndCheckSysObjPrivilege(pMnode, pOperUser, RPC_MSG_TOKEN(pReq), PRIV_CONSUMER_SHOW,
                                          PRIV_OBJ_TOPIC, 0, objFName, "*"));
  while (numOfRows < rowsCapacity) {
    pShow->pIter = sdbFetch(pSdb, SDB_CONSUMER, pShow->pIter, (void **)&pConsumer);
    if (pShow->pIter == NULL) {
      break;
    }
    MND_TMQ_RETURN_CHECK(retrieveOneConsumer(pReq, pConsumer, pOperUser, showAll,  &numOfRows, pShow, pBlock, rowsCapacity));
    
    pBlock->info.rows = numOfRows;
    sdbRelease(pSdb, pConsumer);
    pConsumer = NULL;
  }

  pShow->numOfRows += numOfRows;

END:
  sdbRelease(pSdb, pConsumer);
  if (code != 0) {
    if (pShow->pIter != NULL) {
      sdbCancelFetch(pSdb, pShow->pIter);
      pShow->pIter = NULL;
    }
  }
  mndReleaseUser(pMnode, pOperUser);
  if (code != 0) {
    mError("show consumer failed, code:%d", code);
    return code;
  } else {
    mDebug("show consumer processed, numOfRows:%d", numOfRows);
    return numOfRows;
  }
}

static void mndCancelGetNextConsumer(SMnode *pMnode, void *pIter) {
  if (pMnode == NULL || pIter == NULL) return;
  SSdb *pSdb = pMnode->pSdb;
  sdbCancelFetchByType(pSdb, pIter, SDB_CONSUMER);
}

const char *mndConsumerStatusName(int status) {
  switch (status) {
    case MQ_CONSUMER_STATUS_READY:
      return "ready";
    case MQ_CONSUMER_STATUS_REBALANCE:
      return "rebalancing";
    default:
      return "unknown";
  }
}
