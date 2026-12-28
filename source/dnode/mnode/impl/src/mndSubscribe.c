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
#include "mndSubscribe.h"
#include "mndCq.h"
#include "mndConsumer.h"
#include "mndPrivilege.h"
#include "mndShow.h"
#include "mndTopic.h"
#include "mndTrans.h"
#include "mndUser.h"
#include "mndVgroup.h"
#include "tcompare.h"
#include "tlogKeyOp.h"
#include "tname.h"

#define MND_SUBSCRIBE_VER_NUMBER   5
#define MND_SUBSCRIBE_RESERVE_SIZE 64
#define MND_CQ_SUB_SHOW_ITER_MAGIC UINT64_C(0x4351535542495445)

//#define MND_CONSUMER_LOST_HB_CNT          6

static int32_t mqRebInExecCnt = 0;

static SSdbRaw *mndSubActionEncode(SMqSubscribeObj *);
static SSdbRow *mndSubActionDecode(SSdbRaw *pRaw);
static int32_t  mndSubActionInsert(SSdb *pSdb, SMqSubscribeObj *);
static int32_t  mndSubActionDelete(SSdb *pSdb, SMqSubscribeObj *);
static int32_t  mndSubActionUpdate(SSdb *pSdb, SMqSubscribeObj *pOldSub, SMqSubscribeObj *pNewSub);
static int32_t  mndProcessRebalanceReq(SRpcMsg *pMsg);
static int32_t  mndProcessDropCgroupReq(SRpcMsg *pMsg);
static int32_t  mndRetrieveSubscribe(SRpcMsg *pReq, SShowObj *pShow, SSDataBlock *pBlock, int32_t rows);
static void     mndCancelCqSubscriptionShowIter(SMnode *pMnode, void *pIter);
static int32_t  mndCheckConsumer(SRpcMsg *pMsg, SHashObj *hash, SHashObj *rebSubKeyHash);

typedef struct {
  uint64_t magic;
  void    *subIter;
  void    *cqIter;
  int64_t  cqResumeInstanceId;
  int32_t  cqResumeGroupIndex;
  int8_t   phase;
} SMdCqSubscriptionShowIter;

static SMdCqSubscriptionShowIter *mndAcquireCqSubscriptionShowIter(SShowObj *pShow) {
  if (pShow == NULL) return NULL;
  SMdCqSubscriptionShowIter *iter = (SMdCqSubscriptionShowIter *)pShow->pIter;
  if (iter == NULL) {
    iter = (SMdCqSubscriptionShowIter *)taosMemoryCalloc(1, sizeof(*iter));
    if (iter == NULL) return NULL;
    iter->magic = MND_CQ_SUB_SHOW_ITER_MAGIC;
    pShow->pIter = iter;
  } else if (iter->magic != MND_CQ_SUB_SHOW_ITER_MAGIC) {
    return NULL;
  }
  return iter;
}

static int32_t compareInt32(const void *a, const void *b) {
  int32_t va = *(const int32_t *)a;
  int32_t vb = *(const int32_t *)b;
  if (va < vb) return -1;
  if (va > vb) return 1;
  return 0;
}

static SArray *buildVgroupDnodeIds(const SVgObj *pVgroup) {
  if (pVgroup == NULL || pVgroup->replica <= 0) {
    return NULL;
  }

  SArray *pDnodeIds = taosArrayInit(pVgroup->replica, sizeof(int32_t));
  if (pDnodeIds == NULL) {
    return NULL;
  }

  for (int32_t i = 0; i < pVgroup->replica; ++i) {
    const SVnodeGid *pVgid = &pVgroup->vnodeGid[i];
    if (taosArrayPush(pDnodeIds, &pVgid->dnodeId) == NULL) {
      taosArrayDestroy(pDnodeIds);
      return NULL;
    }
  }

  taosArraySort(pDnodeIds, compareInt32);
  taosArrayRemoveDuplicate(pDnodeIds, compareInt32, NULL);
  return pDnodeIds;
}

static bool checkVgroupDnodeIds(const SArray *pLeft, const SArray *pRight) {
  if (pLeft == NULL || pRight == NULL) {
    return false;
  }

  int32_t leftSize = taosArrayGetSize(pLeft);
  int32_t rightSize = taosArrayGetSize(pRight);
  if (leftSize != rightSize) {
    return true;
  }

  for (int32_t i = 0; i < leftSize; ++i) {
    const int32_t *pLeftId = taosArrayGet(pLeft, i);
    const int32_t *pRightId = taosArrayGet(pRight, i);
    if (pLeftId == NULL || pRightId == NULL || *pLeftId != *pRightId) {
      return true;
    }
  }

  return false;
}

static void formatVgroupDnodeIds(const SArray *pDnodeIds, char *buf, int32_t bufLen) {
  if (buf == NULL || bufLen <= 0) {
    return;
  }

  if (pDnodeIds == NULL) {
    (void)snprintf(buf, bufLen, "null");
    return;
  }

  int32_t dnodeNum = taosArrayGetSize(pDnodeIds);
  int32_t len = snprintf(buf, bufLen, "[");
  for (int32_t i = 0; i < dnodeNum && len >= 0 && len < bufLen; ++i) {
    const int32_t *pDnodeId = taosArrayGet(pDnodeIds, i);
    if (pDnodeId == NULL) {
      continue;
    }
    int32_t remain = bufLen - len;
    int32_t n = snprintf(buf + len, remain, "%s%d", i == 0 ? "" : ",", *pDnodeId);
    if (n < 0) {
      len = n;
      break;
    }
    len += n;
  }
  if (len >= 0 && len < bufLen) {
    (void)snprintf(buf + len, bufLen - len, "]");
  }
}

static int32_t updateSubscribeVgDnodeId(SMnode *pMnode, SMqSubscribeObj *pSub, int32_t vgId) {
  if (pMnode == NULL || pSub == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }

  int32_t code = 0;
  int32_t lino = 0;
  PRINT_LOG_START

  SVgObj *pVgroup = mndAcquireVgroup(pMnode, vgId);
  if (pVgroup == NULL) {
    code = TSDB_CODE_MND_VGROUP_NOT_EXIST;
    goto END;
  }

  SArray *pDnodeIds = buildVgroupDnodeIds(pVgroup);
  if (pDnodeIds == NULL) {
    code = terrno;
    goto END;
  }

  if (taosHashPut(pSub->vgDnodeId, &vgId, sizeof(int32_t), &pDnodeIds, sizeof(SArray *)) != 0) {
    taosArrayDestroy(pDnodeIds);
    code = terrno;
    goto END;
  }

  char    dnodeIdStr[256] = {0};
  int32_t dnodeNum = taosArrayGetSize(pDnodeIds);
  formatVgroupDnodeIds(pDnodeIds, dnodeIdStr, sizeof(dnodeIdStr));

  mDebug("tmq subscribe vg dnode ids updated, sub:%s vgId:%d dnodeNum:%d dnodeIds:%s", pSub->key, vgId, dnodeNum,
         dnodeIdStr);

END:
  if (pVgroup != NULL) {
    mndReleaseVgroup(pMnode, pVgroup);
  }
  PRINT_LOG_END
  return code;
}

static int32_t mndSetSubCommitLogs(STrans *pTrans, SMqSubscribeObj *pSub) {
  if (pTrans == NULL || pSub == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  int32_t code = 0;
  int32_t lino = 0;
  PRINT_LOG_START
  SSdbRaw *pCommitRaw = mndSubActionEncode(pSub);
  MND_TMQ_NULL_CHECK(pCommitRaw);
  code = mndTransAppendCommitlog(pTrans, pCommitRaw);
  if (code != 0) {
    sdbFreeRaw(pCommitRaw);
    goto END;
  }
  code = sdbSetRawStatus(pCommitRaw, SDB_STATUS_READY);

END:
  PRINT_LOG_END
  return code;
}

int32_t mndInitSubscribe(SMnode *pMnode) {
  SSdbTable table = {
      .sdbType = SDB_SUBSCRIBE,
      .keyType = SDB_KEY_BINARY,
      .encodeFp = (SdbEncodeFp)mndSubActionEncode,
      .decodeFp = (SdbDecodeFp)mndSubActionDecode,
      .insertFp = (SdbInsertFp)mndSubActionInsert,
      .updateFp = (SdbUpdateFp)mndSubActionUpdate,
      .deleteFp = (SdbDeleteFp)mndSubActionDelete,
  };

  if (pMnode == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  mndSetMsgHandle(pMnode, TDMT_VND_TMQ_SUBSCRIBE_RSP, mndTransProcessRsp);
  mndSetMsgHandle(pMnode, TDMT_VND_TMQ_DELETE_SUB_RSP, mndTransProcessRsp);
  mndSetMsgHandle(pMnode, TDMT_MND_TMQ_TIMER, mndProcessRebalanceReq);
  mndSetMsgHandle(pMnode, TDMT_MND_TMQ_DROP_CGROUP, mndProcessDropCgroupReq);
  mndSetMsgHandle(pMnode, TDMT_MND_TMQ_DROP_CGROUP_RSP, mndTransProcessRsp);

  mndAddShowRetrieveHandle(pMnode, TSDB_MGMT_TABLE_SUBSCRIPTIONS, mndRetrieveSubscribe);
  mndAddShowFreeIterHandle(pMnode, TSDB_MGMT_TABLE_SUBSCRIPTIONS, mndCancelCqSubscriptionShowIter);

  return sdbSetTable(pMnode->pSdb, table);
}

int32_t mndSchedInitSubEp(SMnode *pMnode, const SMqTopicObj *pTopic, SMqSubscribeObj *pSub) {
  int32_t code = 0;
  SSdb *  pSdb = pMnode->pSdb;
  SVgObj *pVgroup = NULL;

  void *pIter = NULL;
  while (1) {
    pIter = sdbFetch(pSdb, SDB_VGROUP, pIter, (void **)&pVgroup);
    if (pIter == NULL) {
      break;
    }

    if (!mndVgroupInDb(pVgroup, pTopic->dbUid)) {
      sdbRelease(pSdb, pVgroup);
      continue;
    }

    pSub->vgNum++;

    int32_t vgId = pVgroup->vgId;
    if (taosArrayPush(pSub->unassignedVgs, &vgId) == NULL) {
      code = terrno;
      sdbRelease(pSdb, pVgroup);
      sdbCancelFetch(pSdb, pIter);
      goto END;
    }
    mDebug("init subscription %s for topic:%s assign vgId:%d", pSub->key, pTopic->name, vgId);
    sdbRelease(pSdb, pVgroup);
  }

END:
  return code;
}

static int32_t mndCreateSubscription(SMnode *pMnode, const SMqTopicObj *pTopic, const char *subKey,
                                     SMqSubscribeObj **pSub) {
  if (pMnode == NULL || pTopic == NULL || subKey == NULL || pSub == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  int32_t lino = 0;
  int32_t code = 0;
  PRINT_LOG_START
  MND_TMQ_RETURN_CHECK(tNewSubscribeObj(subKey, pSub));
  (*pSub)->dbUid = pTopic->dbUid;
  (*pSub)->stbUid = pTopic->stbUid;
  (*pSub)->subType = pTopic->subType;
  (*pSub)->withMeta = pTopic->withMeta;

  MND_TMQ_RETURN_CHECK(mndSchedInitSubEp(pMnode, pTopic, *pSub));

END:
  PRINT_LOG_END
  return code;
}

static void mndSplitSubscribeKey(const char *key, char *topic, char *cgroup, bool fullName) {
  if (key == NULL || topic == NULL || cgroup == NULL) {
    return;
  }
  int32_t i = 0;
  while (key[i] != TMQ_SEPARATOR_CHAR) {
    i++;
  }
  (void)memcpy(cgroup, key, i);
  cgroup[i] = 0;
  if (fullName) {
    tstrncpy(topic, &key[i + 1], TSDB_TOPIC_FNAME_LEN);
  } else {
    while (key[i] != '.') {
      i++;
    }
    tstrncpy(topic, &key[i + 1], TSDB_CGROUP_LEN);
  }
}

static int32_t mndBuildSubChangeReq(SMnode *pMnode, void **pBuf, int32_t *pLen, SMqSubscribeObj *pSub,
                                    const SMqRebOutputVg *pRebVg) {
  if (pSub == NULL || pRebVg == NULL || pBuf == NULL || pLen == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  SMqRebVgReq  req = {0};
  int32_t      code = 0;
  int32_t      lino = 0;
  SEncoder     encoder = {0};
  SMqTopicObj *pTopic = NULL;
  void *       buf = NULL;

  PRINT_LOG_START
  char topic[TSDB_TOPIC_FNAME_LEN] = {0};
  char cgroup[TSDB_CGROUP_LEN] = {0};
  mndSplitSubscribeKey(pSub->key, topic, cgroup, true);
  MND_TMQ_RETURN_CHECK(mndAcquireTopic(pMnode, topic, &pTopic));
  taosRLockLatch(&pTopic->lock);
  req.oldConsumerId = pRebVg->oldConsumerId;
  req.newConsumerId = pRebVg->newConsumerId;
  req.leftForVer = SMQ_REB_VG_REQ_VERSION;
  req.vgId = pRebVg->vgId;
  req.qmsg = pTopic->physicalPlan;
  req.schema = pTopic->schema;
  req.subType = pSub->subType;
  req.withMeta = pSub->withMeta;
  req.suid = pSub->stbUid;
  tstrncpy(req.subKey, pSub->key, TSDB_SUBSCRIBE_KEY_LEN);

  int32_t tlen = 0;
  tEncodeSize(tEncodeSMqRebVgReq, &req, tlen, code);
  if (code < 0) {
    goto END;
  }

  tlen += sizeof(SMsgHead);
  buf = taosMemoryMalloc(tlen);
  MND_TMQ_NULL_CHECK(buf);
  SMsgHead *pMsgHead = (SMsgHead *)buf;
  pMsgHead->contLen = htonl(tlen);
  pMsgHead->vgId = htonl(pRebVg->vgId);

  tEncoderInit(&encoder, POINTER_SHIFT(buf, sizeof(SMsgHead)), tlen);
  MND_TMQ_RETURN_CHECK(tEncodeSMqRebVgReq(&encoder, &req));
  *pBuf = buf;
  buf = NULL;
  *pLen = tlen;

END:
  PRINT_LOG_END
  taosMemoryFree(buf);
  if (pTopic != NULL) {
    taosRUnLockLatch(&pTopic->lock);
  }
  mndReleaseTopic(pMnode, pTopic);
  tEncoderClear(&encoder);
  return code;
}

static int32_t mndPersistSubChangeVgReq(SMnode *pMnode, STrans *pTrans, SMqSubscribeObj *pSub,
                                        const SMqRebOutputVg *pRebVg) {
  if (pMnode == NULL || pTrans == NULL || pSub == NULL || pRebVg == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  int32_t code = 0;
  int32_t lino = 0;
  void *  buf = NULL;
  PRINT_LOG_START
  if (pRebVg->oldConsumerId == pRebVg->newConsumerId) {
    if (pRebVg->oldConsumerId == -1) return 0;  // drop stream, no consumer, while split vnode,all consumerId is -1
    code = TSDB_CODE_MND_INVALID_SUB_OPTION;
    goto END;
  }

  int32_t tlen = 0;
  MND_TMQ_RETURN_CHECK(mndBuildSubChangeReq(pMnode, &buf, &tlen, pSub, pRebVg));
  int32_t vgId = pRebVg->vgId;
  SVgObj *pVgObj = mndAcquireVgroup(pMnode, vgId);
  if (pVgObj == NULL) {
    code = TSDB_CODE_MND_VGROUP_NOT_EXIST;
    goto END;
  }

  STransAction action = {0};
  action.epSet = mndGetVgroupEpset(pMnode, pVgObj);
  action.pCont = buf;
  action.contLen = tlen;
  action.msgType = TDMT_VND_TMQ_SUBSCRIBE;

  mndReleaseVgroup(pMnode, pVgObj);
  MND_TMQ_RETURN_CHECK(mndTransAppendRedoAction(pTrans, &action));
  buf = NULL;

END:
  PRINT_LOG_END
  taosMemoryFree(buf);
  return code;
}

static void freeRebalanceItem(void *param) {
  if (param == NULL) return;
  SMqRebInfo *pInfo = param;
  taosArrayDestroy(pInfo->newConsumers);
  taosArrayDestroy(pInfo->removedConsumers);
}

static void freeTransformRebalanceItem(void *param) {
  if (param == NULL) return;
  SArray **ppVgIds = param;
  taosArrayDestroy(*ppVgIds);
}

static int32_t mndGetOrCreateRebSub(SHashObj *pHash, const char *key, SMqRebInfo **pReb) {
  if (pHash == NULL || key == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  int32_t code = 0;
  int32_t lino = 0;
  PRINT_LOG_START
  SMqRebInfo *pRebInfo = taosHashGet(pHash, key, strlen(key) + 1);
  if (pRebInfo == NULL) {
    pRebInfo = tNewSMqRebSubscribe(key);
    if (pRebInfo == NULL) {
      code = terrno;
      goto END;
    }
    code = taosHashPut(pHash, key, strlen(key) + 1, pRebInfo, sizeof(SMqRebInfo));
    if (code != 0) {
      freeRebalanceItem(pRebInfo);
      taosMemoryFreeClear(pRebInfo);
      goto END;
    }
    taosMemoryFreeClear(pRebInfo);

    pRebInfo = taosHashGet(pHash, key, strlen(key) + 1);
    MND_TMQ_NULL_CHECK(pRebInfo);
  }
  if (pReb) {
    *pReb = pRebInfo;
  }

END:
  PRINT_LOG_END
  return code;
}

static int32_t pushVgDataToHash(SArray *vgs, SHashObj *pHash, int64_t consumerId, char *key) {
  if (vgs == NULL || pHash == NULL || key == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  int32_t code = 0;
  int32_t lino = 0;
  PRINT_LOG_START
  int32_t *pVgId = (int32_t *)taosArrayPop(vgs);
  MND_TMQ_NULL_CHECK(pVgId);
  SMqRebOutputVg outputVg = {consumerId, -1, *pVgId};
  MND_TMQ_RETURN_CHECK(taosHashPut(pHash, pVgId, sizeof(int32_t), &outputVg, sizeof(SMqRebOutputVg)));
  mInfo("tmq rebalance sub:%s mq rebalance remove vgId:%d from consumer:0x%" PRIx64, key, *pVgId, consumerId);

END:
  PRINT_LOG_END
  return code;
}

static int32_t processRemovedConsumers(SMqRebOutputObj *pOutput, SHashObj *pHash, const SMqRebInputObj *pInput) {
  if (pHash == NULL || pOutput == NULL || pInput == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  int32_t code = 0;
  int32_t lino = 0;
  PRINT_LOG_START
  int32_t numOfRemoved = taosArrayGetSize(pInput->pRebInfo->removedConsumers);
  int32_t actualRemoved = 0;
  for (int32_t i = 0; i < numOfRemoved; i++) {
    int64_t *consumerId = (int64_t *)taosArrayGet(pInput->pRebInfo->removedConsumers, i);
    MND_TMQ_NULL_CHECK(consumerId);
    SMqConsumerEp *pConsumerEp = taosHashGet(pOutput->pSub->consumerHash, consumerId, sizeof(int64_t));
    if (pConsumerEp == NULL) {
      mInfo("tmq rebalance sub:%s consumer:0x%" PRIx64 " not found in consumerHash, cleanup only",
            pOutput->pSub->key, *consumerId);
      MND_TMQ_NULL_CHECK(taosArrayPush(pOutput->removedConsumers, consumerId));
      actualRemoved++;
      continue;
    }

    int32_t consumerVgNum = taosArrayGetSize(pConsumerEp->vgs);
    for (int32_t j = 0; j < consumerVgNum; j++) {
      MND_TMQ_RETURN_CHECK(pushVgDataToHash(pConsumerEp->vgs, pHash, *consumerId, pOutput->pSub->key));
    }

    MND_TMQ_RETURN_CHECK(taosHashRemove(pOutput->pSub->consumerHash, consumerId, sizeof(int64_t)));
    MND_TMQ_NULL_CHECK(taosArrayPush(pOutput->removedConsumers, consumerId));
    actualRemoved++;
  }

  if (numOfRemoved != actualRemoved) {
    mError("tmq rebalance sub:%s mq rebalance removedNum:%d does not match the actual:%d", pOutput->pSub->key,
           numOfRemoved, actualRemoved);
  } else {
    mDebug("tmq rebalance sub:%s removed %d consumers", pOutput->pSub->key, numOfRemoved);
  }
END:
  PRINT_LOG_END
  return code;
}

static int32_t processNewConsumers(SMqRebOutputObj *pOutput, const SMqRebInputObj *pInput) {
  if (pOutput == NULL || pInput == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  int32_t code = 0;
  int32_t lino = 0;
  PRINT_LOG_START
  int32_t numOfNewConsumers = taosArrayGetSize(pInput->pRebInfo->newConsumers);

  for (int32_t i = 0; i < numOfNewConsumers; i++) {
    int64_t *consumerId = (int64_t *)taosArrayGet(pInput->pRebInfo->newConsumers, i);
    MND_TMQ_NULL_CHECK(consumerId);
    SMqConsumerEp newConsumerEp = {0};
    newConsumerEp.consumerId = *consumerId;
    newConsumerEp.vgs = taosArrayInit(0, sizeof(int32_t));
    MND_TMQ_NULL_CHECK(newConsumerEp.vgs);
    if (taosHashPut(pOutput->pSub->consumerHash, consumerId, sizeof(int64_t), &newConsumerEp, sizeof(SMqConsumerEp)) !=
        0) {
      freeSMqConsumerEp(&newConsumerEp);
      code = terrno;
      goto END;
    }
    MND_TMQ_NULL_CHECK(taosArrayPush(pOutput->newConsumers, consumerId));
    mInfo("tmq rebalance sub:%s mq rebalance add new consumer:0x%" PRIx64, pOutput->pSub->key, *consumerId);
  }
END:
  PRINT_LOG_END
  return code;
}

static int32_t processUnassignedVgroups(SMqRebOutputObj *pOutput, SHashObj *pHash) {
  if (pOutput == NULL || pHash == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  int32_t code = 0;
  int32_t lino = 0;
  PRINT_LOG_START
  int32_t numOfVgroups = taosArrayGetSize(pOutput->pSub->unassignedVgs);
  for (int32_t i = 0; i < numOfVgroups; i++) {
    MND_TMQ_RETURN_CHECK(pushVgDataToHash(pOutput->pSub->unassignedVgs, pHash, -1, pOutput->pSub->key));
  }
END:
  PRINT_LOG_END
  return code;
}

static int32_t processModifiedConsumers(SMqRebOutputObj *pOutput, SHashObj *pHash, int32_t minVgCnt,
                                        int32_t remainderVgCnt) {
  if (pOutput == NULL || pHash == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  int32_t code = 0;
  int32_t lino = 0;
  int32_t cnt = 0;
  void *  pIter = NULL;
  PRINT_LOG_START

  while (1) {
    pIter = taosHashIterate(pOutput->pSub->consumerHash, pIter);
    if (pIter == NULL) {
      break;
    }

    SMqConsumerEp *pConsumerEp = (SMqConsumerEp *)pIter;
    int32_t        consumerVgNum = taosArrayGetSize(pConsumerEp->vgs);

    MND_TMQ_NULL_CHECK(taosArrayPush(pOutput->modifyConsumers, &pConsumerEp->consumerId));
    if (consumerVgNum > minVgCnt) {
      if (cnt < remainderVgCnt) {
        while (taosArrayGetSize(pConsumerEp->vgs) > minVgCnt + 1) {  // pop until equal minVg + 1
          MND_TMQ_RETURN_CHECK(pushVgDataToHash(pConsumerEp->vgs, pHash, pConsumerEp->consumerId, pOutput->pSub->key));
        }
        cnt++;
      } else {
        while (taosArrayGetSize(pConsumerEp->vgs) > minVgCnt) {
          MND_TMQ_RETURN_CHECK(pushVgDataToHash(pConsumerEp->vgs, pHash, pConsumerEp->consumerId, pOutput->pSub->key));
        }
      }
    }
  }
END:
  PRINT_LOG_END
  taosHashCancelIterate(pOutput->pSub->consumerHash, pIter);
  return code;
}

static int32_t processRemoveAddVgs(SMnode *pMnode, SMqRebOutputObj *pOutput) {
  if (pMnode == NULL || pOutput == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  int32_t code = 0;
  int32_t lino = 0;
  int32_t totalVgNum = 0;
  SVgObj *pVgroup = NULL;
  void *  pIter = NULL;
  void *  pIterHash = NULL;
  SArray *newVgs = taosArrayInit(0, sizeof(int32_t));
  MND_TMQ_NULL_CHECK(newVgs);
  while (1) {
    pIter = sdbFetch(pMnode->pSdb, SDB_VGROUP, pIter, (void **)&pVgroup);
    if (pIter == NULL) {
      break;
    }
    if (pVgroup->mountVgId) {
      sdbRelease(pMnode->pSdb, pVgroup);
      continue;
    }

    if (!mndVgroupInDb(pVgroup, pOutput->pSub->dbUid)) {
      sdbRelease(pMnode->pSdb, pVgroup);
      continue;
    }

    totalVgNum++;
    int32_t vgId = pVgroup->vgId;
    MND_TMQ_NULL_CHECK(taosArrayPush(newVgs, &vgId));
    sdbRelease(pMnode->pSdb, pVgroup);
  }

  while (1) {
    pIterHash = taosHashIterate(pOutput->pSub->consumerHash, pIterHash);
    if (pIterHash == NULL) break;
    SMqConsumerEp *pConsumerEp = (SMqConsumerEp *)pIterHash;
    int32_t        j = 0;
    while (j < taosArrayGetSize(pConsumerEp->vgs)) {
      int32_t *pVgIdTmp = taosArrayGet(pConsumerEp->vgs, j);
      MND_TMQ_NULL_CHECK(pVgIdTmp);
      bool find = false;
      for (int32_t k = 0; k < taosArrayGetSize(newVgs); k++) {
        int32_t *pnewVgId = taosArrayGet(newVgs, k);
        MND_TMQ_NULL_CHECK(pnewVgId);
        if (*pVgIdTmp == *pnewVgId) {
          taosArrayRemove(newVgs, k);
          find = true;
          break;
        }
      }
      if (!find) {
        mDebug("tmq rebalance processRemoveAddVgs old vgId:%d", *pVgIdTmp);
        taosArrayRemove(pConsumerEp->vgs, j);
        continue;
      }
      j++;
    }
  }

  if (taosArrayGetSize(pOutput->pSub->unassignedVgs) == 0 && taosArrayGetSize(newVgs) != 0) {
    MND_TMQ_NULL_CHECK(taosArrayAddAll(pOutput->pSub->unassignedVgs, newVgs));
    mDebug("tmq rebalance processRemoveAddVgs add new vg num:%d", (int)taosArrayGetSize(newVgs));
  }

END:
  sdbRelease(pMnode->pSdb, pVgroup);
  sdbCancelFetch(pMnode->pSdb, pIter);
  taosHashCancelIterate(pOutput->pSub->consumerHash, pIterHash);
  taosArrayDestroy(newVgs);
  if (code != 0) {
    mError("tmq rebalance processRemoveAddVgs failed, code:%d", code);
    return code;
  } else {
    mDebug("tmq rebalance processRemoveAddVgs completed, total vg num:%d", totalVgNum);
    return totalVgNum;
  }
}

static int32_t processSubOffsetRows(SMnode *pMnode, const SMqRebInputObj *pInput, SMqRebOutputObj *pOutput) {
  if (pMnode == NULL || pInput == NULL || pOutput == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  void *           pIter = NULL;
  SMqSubscribeObj *pSub = NULL;
  int32_t          lino = 0;
  int32_t          code = mndAcquireSubscribeByKey(pMnode, pInput->pRebInfo->key, &pSub);  // put all offset rows
  if (code != 0) {
    return 0;
  }
  taosRLockLatch(&pSub->lock);
  PRINT_LOG_START
  if (pOutput->pSub->offsetRows == NULL) {
    pOutput->pSub->offsetRows = taosArrayInit(4, sizeof(OffsetRows));
    MND_TMQ_NULL_CHECK(pOutput->pSub->offsetRows);
  }
  while (1) {
    pIter = taosHashIterate(pSub->consumerHash, pIter);
    if (pIter == NULL) break;
    SMqConsumerEp *pConsumerEp = (SMqConsumerEp *)pIter;
    SMqConsumerEp *pConsumerEpNew = taosHashGet(pOutput->pSub->consumerHash, &pConsumerEp->consumerId, sizeof(int64_t));

    for (int j = 0; j < taosArrayGetSize(pConsumerEp->offsetRows); j++) {
      OffsetRows *d1 = taosArrayGet(pConsumerEp->offsetRows, j);
      MND_TMQ_NULL_CHECK(d1);
      bool jump = false;
      for (int i = 0; pConsumerEpNew && i < taosArrayGetSize(pConsumerEpNew->vgs); i++) {
        int32_t *pVgId = taosArrayGet(pConsumerEpNew->vgs, i);
        MND_TMQ_NULL_CHECK(pVgId);
        if (*pVgId == d1->vgId) {
          jump = true;
          mInfo("pSub->offsetRows jump, because consumer id:0x%" PRIx64 " and vgId:%d not change",
                pConsumerEp->consumerId, *pVgId);
          break;
        }
      }
      if (jump) continue;
      bool find = false;
      for (int i = 0; i < taosArrayGetSize(pOutput->pSub->offsetRows); i++) {
        OffsetRows *d2 = taosArrayGet(pOutput->pSub->offsetRows, i);
        MND_TMQ_NULL_CHECK(d2);
        if (d1->vgId == d2->vgId) {
          d2->rows += d1->rows;
          MND_TMQ_RETURN_CHECK(tOffsetCopyEx(&d2->offset, &d1->offset));
          d2->ever = d1->ever;
          find = true;
          mDebug("pSub->offsetRows add vgId:%d, after:%" PRId64 ", before:%" PRId64, d2->vgId, d2->rows, d1->rows);
          break;
        }
      }
      if (!find) {
        OffsetRows *d2 = taosArrayReserve(pOutput->pSub->offsetRows, 1);
        MND_TMQ_NULL_CHECK(d2);
        d2->vgId = d1->vgId;
        d2->rows = d1->rows;
        d2->ever = d1->ever;
        MND_TMQ_RETURN_CHECK(tOffsetCopyEx(&d2->offset, &d1->offset));
      }
    }
  }

END:
  taosRUnLockLatch(&pSub->lock);
  taosHashCancelIterate(pSub->consumerHash, pIter);
  mndReleaseSubscribe(pMnode, pSub);
  PRINT_LOG_END
  return code;
}

static void printRebalanceLog(SMqRebOutputObj *pOutput) {
  if (pOutput == NULL) return;
  mDebug("sub:%s mq rebalance calculation completed, re-balanced vg", pOutput->pSub->key);
  for (int32_t i = 0; i < taosArrayGetSize(pOutput->rebVgs); i++) {
    SMqRebOutputVg *pOutputRebVg = taosArrayGet(pOutput->rebVgs, i);
    if (pOutputRebVg == NULL) continue;
    mInfo("sub:%s mq rebalance vgId:%d, moved from consumer:0x%" PRIx64 ", to consumer:0x%" PRIx64, pOutput->pSub->key,
          pOutputRebVg->vgId, pOutputRebVg->oldConsumerId, pOutputRebVg->newConsumerId);
  }

  void *pIter = NULL;
  while (1) {
    pIter = taosHashIterate(pOutput->pSub->consumerHash, pIter);
    if (pIter == NULL) break;
    SMqConsumerEp *pConsumerEp = (SMqConsumerEp *)pIter;
    int32_t        sz = taosArrayGetSize(pConsumerEp->vgs);
    mInfo("sub:%s mq rebalance final cfg: consumer:0x%" PRIx64 " has %d vg", pOutput->pSub->key,
          pConsumerEp->consumerId, sz);
    for (int32_t i = 0; i < sz; i++) {
      int32_t *pVgId = taosArrayGet(pConsumerEp->vgs, i);
      if (pVgId == NULL) continue;
      mInfo("sub:%s mq rebalance final cfg: vg %d to consumer:0x%" PRIx64, pOutput->pSub->key, *pVgId,
            pConsumerEp->consumerId);
    }
  }
}

static void calcVgroupsCnt(const SMqRebInputObj *pInput, int32_t totalVgNum, const char *pSubKey, int32_t *minVgCnt,
                           int32_t *remainderVgCnt) {
  if (pInput == NULL || pSubKey == NULL || minVgCnt == NULL || remainderVgCnt == NULL) {
    return;
  }
  int32_t numOfRemoved = taosArrayGetSize(pInput->pRebInfo->removedConsumers);
  int32_t numOfAdded = taosArrayGetSize(pInput->pRebInfo->newConsumers);
  int32_t numOfFinal = pInput->oldConsumerNum + numOfAdded - numOfRemoved;

  // calc num
  if (numOfFinal != 0) {
    *minVgCnt = totalVgNum / numOfFinal;
    *remainderVgCnt = totalVgNum % numOfFinal;
  } else {
    mDebug("tmq rebalance sub:%s no consumer subscribe this topic", pSubKey);
  }
  mDebug(
      "tmq rebalance sub:%s mq rebalance %d vgroups, existed consumers:%d, added:%d, removed:%d, minVg:%d "
      "remainderVg:%d",
      pSubKey, totalVgNum, pInput->oldConsumerNum, numOfAdded, numOfRemoved, *minVgCnt, *remainderVgCnt);
}

static int32_t assignVgroups(SMqRebOutputObj *pOutput, SHashObj *pHash, int32_t minVgCnt) {
  if (pOutput == NULL || pHash == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  SMqRebOutputVg *pRebVg = NULL;
  void *          pAssignIter = NULL;
  void *          pIter = NULL;
  int32_t         code = 0;
  int32_t         lino = 0;
  PRINT_LOG_START

  while (1) {
    pIter = taosHashIterate(pOutput->pSub->consumerHash, pIter);
    if (pIter == NULL) {
      break;
    }
    SMqConsumerEp *pConsumerEp = (SMqConsumerEp *)pIter;
    while (taosArrayGetSize(pConsumerEp->vgs) < minVgCnt) {
      pAssignIter = taosHashIterate(pHash, pAssignIter);
      if (pAssignIter == NULL) {
        mError("tmq rebalance sub:%s assign iter is NULL, never should reach here", pOutput->pSub->key);
        break;
      }

      pRebVg = (SMqRebOutputVg *)pAssignIter;
      pRebVg->newConsumerId = pConsumerEp->consumerId;
      MND_TMQ_NULL_CHECK(taosArrayPush(pConsumerEp->vgs, &pRebVg->vgId));
      mInfo("tmq rebalance mq rebalance: add vgId:%d to consumer:0x%" PRIx64 " for average", pRebVg->vgId,
            pConsumerEp->consumerId);
    }
  }

  while (1) {
    pIter = taosHashIterate(pOutput->pSub->consumerHash, pIter);
    if (pIter == NULL) {
      break;
    }
    SMqConsumerEp *pConsumerEp = (SMqConsumerEp *)pIter;
    if (taosArrayGetSize(pConsumerEp->vgs) == minVgCnt) {
      pAssignIter = taosHashIterate(pHash, pAssignIter);
      if (pAssignIter == NULL) {
        mDebug("tmq rebalance sub:%s assign iter is used up", pOutput->pSub->key);
        break;
      }

      pRebVg = (SMqRebOutputVg *)pAssignIter;
      pRebVg->newConsumerId = pConsumerEp->consumerId;
      MND_TMQ_NULL_CHECK(taosArrayPush(pConsumerEp->vgs, &pRebVg->vgId));
      mInfo("tmq rebalance mq rebalance: add vgId:%d to consumer:0x%" PRIx64 " for average + 1", pRebVg->vgId,
            pConsumerEp->consumerId);
    }
  }

  if (pAssignIter != NULL) {
    mError("tmq rebalancesub:%s assign iter is not NULL, never should reach here", pOutput->pSub->key);
    code = TSDB_CODE_MND_INTERNAL_ERROR;
    goto END;
  }
  while (1) {
    pAssignIter = taosHashIterate(pHash, pAssignIter);
    if (pAssignIter == NULL) {
      break;
    }

    SMqRebOutputVg *pRebOutput = (SMqRebOutputVg *)pAssignIter;
    MND_TMQ_NULL_CHECK(taosArrayPush(pOutput->rebVgs, pRebOutput));
    if (taosHashGetSize(pOutput->pSub->consumerHash) == 0) {  // if all consumer is removed
      MND_TMQ_NULL_CHECK(
          taosArrayPush(pOutput->pSub->unassignedVgs, &pRebOutput->vgId));  // put all vg into unassigned
    }
  }

END:
  taosHashCancelIterate(pOutput->pSub->consumerHash, pIter);
  taosHashCancelIterate(pHash, pAssignIter);
  PRINT_LOG_END
  return code;
}

static int32_t mndDoRebalance(SMnode *pMnode, const SMqRebInputObj *pInput, SMqRebOutputObj *pOutput) {
  if (pMnode == NULL || pInput == NULL || pOutput == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  int32_t totalVgNum = processRemoveAddVgs(pMnode, pOutput);
  if (totalVgNum < 0) {
    return totalVgNum;
  }
  const char *pSubKey = pOutput->pSub->key;
  int32_t     minVgCnt = 0;
  int32_t     remainderVgCnt = 0;
  int32_t     code = 0;
  int32_t     lino = 0;
  PRINT_LOG_START
  SHashObj *pHash = taosHashInit(64, taosGetDefaultHashFunction(TSDB_DATA_TYPE_INT), false, HASH_NO_LOCK);
  MND_TMQ_NULL_CHECK(pHash);
  MND_TMQ_RETURN_CHECK(processRemovedConsumers(pOutput, pHash, pInput));
  MND_TMQ_RETURN_CHECK(processUnassignedVgroups(pOutput, pHash));
  calcVgroupsCnt(pInput, totalVgNum, pSubKey, &minVgCnt, &remainderVgCnt);
  MND_TMQ_RETURN_CHECK(processModifiedConsumers(pOutput, pHash, minVgCnt, remainderVgCnt));
  MND_TMQ_RETURN_CHECK(processNewConsumers(pOutput, pInput));
  MND_TMQ_RETURN_CHECK(assignVgroups(pOutput, pHash, minVgCnt));
  MND_TMQ_RETURN_CHECK(processSubOffsetRows(pMnode, pInput, pOutput));
  printRebalanceLog(pOutput);

END:
  taosHashCleanup(pHash);
  PRINT_LOG_END
  return code;
}

static int32_t presistConsumerByType(STrans *pTrans, SArray *consumers, int8_t type, char *cgroup, char *topic) {
  if (consumers == NULL) return 0;
  if (pTrans == NULL || cgroup == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  int32_t code = 0;
  int32_t lino = 0;
  PRINT_LOG_START
  SMqConsumerObj *pConsumerNew = NULL;
  int32_t         consumerNum = taosArrayGetSize(consumers);
  for (int32_t i = 0; i < consumerNum; i++) {
    int64_t *consumerId = (int64_t *)taosArrayGet(consumers, i);
    MND_TMQ_NULL_CHECK(consumerId);
    MND_TMQ_RETURN_CHECK(tNewSMqConsumerObj(*consumerId, cgroup, type, topic, NULL, &pConsumerNew));
    MND_TMQ_RETURN_CHECK(mndSetConsumerCommitLogs(pTrans, pConsumerNew));
    tDeleteSMqConsumerObj(pConsumerNew);
  }
  pConsumerNew = NULL;

END:
  PRINT_LOG_END
  tDeleteSMqConsumerObj(pConsumerNew);
  return code;
}

static int32_t mndPresistConsumer(STrans *pTrans, const SMqRebOutputObj *pOutput, char *cgroup, char *topic) {
  if (pTrans == NULL || pOutput == NULL || cgroup == NULL || topic == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  int32_t code = 0;
  int32_t lino = 0;
  PRINT_LOG_START
  MND_TMQ_RETURN_CHECK(presistConsumerByType(pTrans, pOutput->modifyConsumers, CONSUMER_UPDATE_REB, cgroup, NULL));
  MND_TMQ_RETURN_CHECK(presistConsumerByType(pTrans, pOutput->newConsumers, CONSUMER_ADD_REB, cgroup, topic));
  MND_TMQ_RETURN_CHECK(presistConsumerByType(pTrans, pOutput->removedConsumers, CONSUMER_REMOVE_REB, cgroup, topic));
END:
  PRINT_LOG_END
  return code;
}

static int32_t mndPersistRebResult(SMnode *pMnode, SRpcMsg *pMsg, const SMqRebOutputObj *pOutput) {
  if (pMnode == NULL || pMsg == NULL || pOutput == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  int32_t code = 0;
  int32_t lino = 0;
  STrans *pTrans = NULL;
  PRINT_LOG_START

  char topic[TSDB_TOPIC_FNAME_LEN] = {0};
  char cgroup[TSDB_CGROUP_LEN] = {0};
  mndSplitSubscribeKey(pOutput->pSub->key, topic, cgroup, true);

  // Ordinary subscriptions only need per-subscription serialization. CQ subscriptions also share CQ
  // state tables, so they keep the global conflict scope.
  int32_t conflict = pOutput->pSub->subType == TOPIC_SUB_TYPE__CQ ? TRN_CONFLICT_GLOBAL : TRN_CONFLICT_DB_INSIDE;
  pTrans = mndTransCreate(pMnode, TRN_POLICY_RETRY, conflict, pMsg, "tmq-reb");
  if (pTrans == NULL) {
    code = TSDB_CODE_MND_RETURN_VALUE_NULL;
    if (terrno != 0) code = terrno;
    goto END;
  }

  mInfo(KEYOP("tmq-rebalance", "STEP") "trans:%d, rebalance persisting for sub:%s", pTrans->id, pOutput->pSub->key);

  mndTransSetKillMode(pTrans, TRN_KILL_MODE_INTERUPT);
  mndTransSetDbName(pTrans, pOutput->pSub->dbName, pOutput->pSub->key);
  MND_TMQ_RETURN_CHECK(mndTransCheckConflict(pMnode, pTrans));

  // 1. redo action: action to all vg
  const SArray *rebVgs = pOutput->rebVgs;
  int32_t       vgNum = taosArrayGetSize(rebVgs);
  for (int32_t i = 0; i < vgNum; i++) {
    SMqRebOutputVg *pRebVg = taosArrayGet(rebVgs, i);
    MND_TMQ_NULL_CHECK(pRebVg);
    MND_TMQ_RETURN_CHECK(mndPersistSubChangeVgReq(pMnode, pTrans, pOutput->pSub, pRebVg));
    MND_TMQ_RETURN_CHECK(updateSubscribeVgDnodeId(pMnode, pOutput->pSub, pRebVg->vgId));
  }

  // 2. commit log: subscribe and vg assignment
  MND_TMQ_RETURN_CHECK(mndSetSubCommitLogs(pTrans, pOutput->pSub));

  // 3. commit log: consumer to update status and epoch
  MND_TMQ_RETURN_CHECK(mndPresistConsumer(pTrans, pOutput, cgroup, topic));

  // 4. set cb
  mndTransSetCb(pTrans, TRANS_START_FUNC_MQ_REB, TRANS_STOP_FUNC_MQ_REB, NULL, 0);

  // 5. execution
  MND_TMQ_RETURN_CHECK(mndTransPrepare(pMnode, pTrans));

END:
  mndTransDrop(pTrans);
  PRINT_LOG_END
  TAOS_RETURN(code);
}

// type = 0 remove  type = 1 add
static int32_t buildRebInfo(SHashObj *rebSubHash, SArray *topicList, int8_t type, SMqConsumerObj *pConsumer) {
  if (rebSubHash == NULL || topicList == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  int32_t code = 0;
  int32_t lino = 0;
  PRINT_LOG_START
  int32_t topicNum = taosArrayGetSize(topicList);
  for (int32_t i = 0; i < topicNum; i++) {
    char *removedTopic = taosArrayGetP(topicList, i);
    MND_TMQ_NULL_CHECK(removedTopic);
    char key[TSDB_SUBSCRIBE_KEY_LEN] = {0};
    (void)snprintf(key, TSDB_SUBSCRIBE_KEY_LEN, "%s%s%s", pConsumer->cgroup, TMQ_SEPARATOR, removedTopic);
    SMqRebInfo *pRebSub = NULL;
    MND_TMQ_RETURN_CHECK(mndGetOrCreateRebSub(rebSubHash, key, &pRebSub));
    if (type == 0)
      MND_TMQ_NULL_CHECK(taosArrayPush(pRebSub->removedConsumers, &pConsumer->consumerId));
    else if (type == 1)
      MND_TMQ_NULL_CHECK(taosArrayPush(pRebSub->newConsumers, &pConsumer->consumerId));
  }

END:
  PRINT_LOG_END
  return code;
}

static bool mndIsDbAlterInProgress(SMnode *pMnode, const char *dbFName) {
  SSdb   *pSdb   = pMnode->pSdb;
  STrans *pTrans = NULL;
  void   *pIter  = NULL;
  bool    inProgress = false;

  while (1) {
    pIter = sdbFetch(pSdb, SDB_TRANS, pIter, (void **)&pTrans);
    if (pIter == NULL) break;

    if (pTrans->conflict == TRN_CONFLICT_DB &&
        strncmp(pTrans->opername, "alter-db", TSDB_TRANS_OPER_LEN) == 0 &&
        pTrans->dbname[0] != 0 && taosStrcasecmp(pTrans->dbname, dbFName) == 0) {
      inProgress = true;
      sdbRelease(pSdb, pTrans);
      sdbCancelFetch(pSdb, pIter);
      break;
    }
    sdbRelease(pSdb, pTrans);
  }
  return inProgress;
}

static void checkOneTopic(SMnode *pMnode, SMqConsumerObj *pConsumer, SHashObj *rebSubHash, SHashObj *rebSubKeyHash,
                          const char *topic) {
  SMqSubscribeObj *pSub = NULL;
  char             key[TSDB_SUBSCRIBE_KEY_LEN] = {0};
  (void)snprintf(key, TSDB_SUBSCRIBE_KEY_LEN, "%s%s%s", pConsumer->cgroup, TMQ_SEPARATOR, topic);
  int32_t code = 0;
  int32_t lino = 0;

  MND_TMQ_RETURN_CHECK(mndAcquireSubscribeByKey(pMnode, key, &pSub));
  taosRLockLatch(&pSub->lock);
  // iterate all vg assigned to the consumer of that topic
  SMqConsumerEp *pConsumerEp = taosHashGet(pSub->consumerHash, &pConsumer->consumerId, sizeof(int64_t));
  MND_TMQ_NULL_CHECK(pConsumerEp);
  int32_t vgNum = taosArrayGetSize(pConsumerEp->vgs);
  for (int32_t j = 0; j < vgNum; j++) {
    int32_t *pVgId = taosArrayGet(pConsumerEp->vgs, j);
    if (pVgId == NULL) {
      continue;
    }
    SVgObj *pVgroup = mndAcquireVgroup(pMnode, *pVgId);
    if (!pVgroup) {
      code = mndGetOrCreateRebSub(rebSubHash, key, NULL);
      if (code != 0) {
        mError("failed to mndGetOrCreateRebSub vgroup:%d, error:%s", *pVgId, tstrerror(code));
      } else {
        mInfo("vnode split, vgId:%d rebalance will be triggered", *pVgId);
      }
      continue;
    }

    if (mndIsDbAlterInProgress(pMnode, pVgroup->dbName)) {
      mInfo("sub:%s vgId:%d db:%s alter replica in progress, skip rebalance check", key, *pVgId, pVgroup->dbName);
      mndReleaseVgroup(pMnode, pVgroup);
      continue;
    }

    SArray *pCurrentDnodeIds = buildVgroupDnodeIds(pVgroup);
    if (pCurrentDnodeIds == NULL) {
      mndReleaseVgroup(pMnode, pVgroup);
      continue;
    }

    SArray **ppOldDnodeIds = taosHashGet(pSub->vgDnodeId, pVgId, sizeof(int32_t));
    const SArray *pOldDnodeIds = (ppOldDnodeIds != NULL) ? *ppOldDnodeIds : NULL;
    if (checkVgroupDnodeIds(pOldDnodeIds, pCurrentDnodeIds)) {
      char oldDnodeIdStr[256] = {0};
      char currentDnodeIdStr[256] = {0};
      formatVgroupDnodeIds(pOldDnodeIds, oldDnodeIdStr, sizeof(oldDnodeIdStr));
      formatVgroupDnodeIds(pCurrentDnodeIds, currentDnodeIdStr, sizeof(currentDnodeIdStr));

      SArray **ppVgIds = taosHashGet(rebSubKeyHash, key, strlen(key) + 1);
      if (ppVgIds == NULL) {
        SArray *pVgIds = taosArrayInit(0, sizeof(int32_t));
        if (pVgIds == NULL) {
          code = terrno;
          taosArrayDestroy(pCurrentDnodeIds);
          mndReleaseVgroup(pMnode, pVgroup);
          goto END;
        }
        code = taosHashPut(rebSubKeyHash, key, strlen(key) + 1, &pVgIds, sizeof(SArray *));
        if (code != 0) {
          taosArrayDestroy(pVgIds);
          taosArrayDestroy(pCurrentDnodeIds);
          mndReleaseVgroup(pMnode, pVgroup);
          goto END;
        }
        ppVgIds = taosHashGet(rebSubKeyHash, key, strlen(key) + 1);
      }
      if (ppVgIds == NULL || taosArrayPush(*ppVgIds, pVgId) == NULL) {
        code = terrno;
        taosArrayDestroy(pCurrentDnodeIds);
        mndReleaseVgroup(pMnode, pVgroup);
        goto END;
      }
      taosArraySort(*ppVgIds, compareInt32);
      mInfo("vnode transformed, sub:%s vgId:%d oldDnodeIds:%s currentDnodeIds:%s rebalance will be triggered", key,
            *pVgId, oldDnodeIdStr, currentDnodeIdStr);
    }

    taosArrayDestroy(pCurrentDnodeIds);
    mndReleaseVgroup(pMnode, pVgroup);
  }

END:
  if (pSub != NULL) {
    taosRUnLockLatch(&pSub->lock);
  }
  mndReleaseSubscribe(pMnode, pSub);
}

static void checkForVgroupSplitOrTransform(SMnode *pMnode, SMqConsumerObj *pConsumer, SHashObj *rebSubHash,
                                SHashObj *rebSubKeyHash) {
  if (pMnode == NULL || pConsumer == NULL || rebSubHash == NULL || rebSubKeyHash == NULL) {
    return;
  }
  int32_t newTopicNum = taosArrayGetSize(pConsumer->currentTopics);
  for (int32_t i = 0; i < newTopicNum; i++) {
    char *topic = taosArrayGetP(pConsumer->currentTopics, i);
    if (topic == NULL) {
      continue;
    }
    checkOneTopic(pMnode, pConsumer, rebSubHash, rebSubKeyHash, topic);
  }
}

static bool isSessionOffLine(int32_t hbStatus, SMqConsumerObj *pConsumer) {
  return hbStatus * tsMqRebalanceInterval * 1000 >= pConsumer->sessionTimeoutMs;
}

static int32_t checkOneConsumer(SMqConsumerObj *pConsumer, SMnode *pMnode, SRpcMsg *pMsg, SHashObj *rebSubHash,
                                SHashObj *rebSubKeyHash) {
  int32_t code = 0;
  int32_t lino = 0;
  bool cqLive = false;
  bool cqPending = false;
  bool cqActive = false;
  bool consumerLocked = false;
  PRINT_LOG_START
  MND_TMQ_RETURN_CHECK(
      mndCqGetConsumerState(pMnode, pConsumer->consumerId, &cqLive, &cqPending, &cqActive));
  taosRLockLatch(&pConsumer->lock);
  consumerLocked = true;

  int32_t hbStatus = atomic_add_fetch_32(&pConsumer->hbStatus, 1);
  int32_t pollStatus = atomic_add_fetch_32(&pConsumer->pollStatus, 1);
  int32_t status = atomic_load_32(&pConsumer->status);

  mDebug("tmq rebalance check for consumer:0x%" PRIx64 " status:%d(%s), sub-time:%" PRId64 ", createTime:%" PRId64
         ", hbstatus:%d, pollStatus:%d",
         pConsumer->consumerId, status, mndConsumerStatusName(status), pConsumer->subscribeTime, pConsumer->createTime,
         hbStatus, pollStatus);

  if (cqPending) {
    bool expired = cqActive ? mndConsumerIsOffLine(hbStatus, pollStatus, pConsumer)
                            : isSessionOffLine(hbStatus, pConsumer);
    if (!expired) {
      taosRUnLockLatch(&pConsumer->lock);
      return 0;
    }
    MND_TMQ_RETURN_CHECK(mndSendConsumerClearMsg(pMnode, pConsumer, &pMsg->info));
    goto END;
  }

  if (status == MQ_CONSUMER_STATUS_READY) {
    if (taosArrayGetSize(pConsumer->currentTopics) == 0) {  // unsubscribe or close
      if (cqActive && mndConsumerIsOffLine(hbStatus, pollStatus, pConsumer)) {
        MND_TMQ_RETURN_CHECK(mndSendConsumerClearMsg(pMnode, pConsumer, &pMsg->info));
      } else if (cqLive && !isSessionOffLine(hbStatus, pConsumer)) {
        taosRUnLockLatch(&pConsumer->lock);
        return 0;
      } else {
        MND_TMQ_RETURN_CHECK(mndSendConsumerClearMsg(pMnode, pConsumer, &pMsg->info));
      }
    } else if (mndConsumerIsOffLine(hbStatus, pollStatus, pConsumer)) {
      mInfo("tmq rebalance for consumer:0x%" PRIx64 " status:%d(%s), sub-time:%" PRId64 ", createTime:%" PRId64
            ", hb lost cnt:%d, or long time no poll cnt:%d",
            pConsumer->consumerId, status, mndConsumerStatusName(status), pConsumer->subscribeTime,
            pConsumer->createTime, hbStatus, pollStatus);
      MND_TMQ_RETURN_CHECK(buildRebInfo(rebSubHash, pConsumer->currentTopics, 0, pConsumer));
    } else {
      checkForVgroupSplitOrTransform(pMnode, pConsumer, rebSubHash, rebSubKeyHash);
    }
  } else if (status == MQ_CONSUMER_STATUS_REBALANCE && !mndConsumerIsOffLine(hbStatus, pollStatus, pConsumer)) {
    MND_TMQ_RETURN_CHECK(buildRebInfo(rebSubHash, pConsumer->rebNewTopics, 1, pConsumer));
    MND_TMQ_RETURN_CHECK(buildRebInfo(rebSubHash, pConsumer->rebRemovedTopics, 0, pConsumer));
  } else {
    MND_TMQ_RETURN_CHECK(
        mndSendConsumerClearMsg(pMnode, pConsumer, &pMsg->info));
  }

END:
  if (consumerLocked) {
    taosRUnLockLatch(&pConsumer->lock);
  }
  PRINT_LOG_END
  return code;
}

static int32_t mndCheckConsumer(SRpcMsg *pMsg, SHashObj *rebSubHash, SHashObj *rebSubKeyHash) {
  if (pMsg == NULL || rebSubHash == NULL || rebSubKeyHash == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  SMnode *        pMnode = pMsg->info.node;
  SSdb *          pSdb = pMnode->pSdb;
  SMqConsumerObj *pConsumer = NULL;
  void *          pIter = NULL;
  int32_t         code = 0;
  int32_t         lino = 0;
  PRINT_LOG_START

  // iterate all consumers, find all modification
  while (1) {
    pIter = sdbFetch(pSdb, SDB_CONSUMER, pIter, (void **)&pConsumer);
    if (pIter == NULL) {
      break;
    }
    MND_TMQ_RETURN_CHECK(checkOneConsumer(pConsumer, pMnode, pMsg, rebSubHash, rebSubKeyHash));
    mndReleaseConsumer(pMnode, pConsumer);
  }
END:
  PRINT_LOG_END
  sdbCancelFetch(pSdb, pIter);
  mndReleaseConsumer(pMnode, pConsumer);
  return code;
}

bool mndRebTryStart() {
  int32_t old = atomic_val_compare_exchange_32(&mqRebInExecCnt, 0, 1);
  if (old > 0) mDebug("tmq rebalance counter old val:%d", old) return old == 0;
}

void mndRebCntInc() {
  int32_t val = atomic_add_fetch_32(&mqRebInExecCnt, 1);
  if (val > 0) mDebug("tmq rebalance cnt inc, value:%d", val)
}

void mndRebCntDec() {
  int32_t val = atomic_sub_fetch_32(&mqRebInExecCnt, 1);
  if (val > 0) mDebug("tmq rebalance cnt sub, value:%d", val)
}

static void clearRebOutput(SMqRebOutputObj *rebOutput) {
  if (rebOutput == NULL) {
    return;
  }
  taosArrayDestroy(rebOutput->newConsumers);
  rebOutput->newConsumers = NULL;
  taosArrayDestroy(rebOutput->modifyConsumers);
  rebOutput->modifyConsumers = NULL;
  taosArrayDestroy(rebOutput->removedConsumers);
  rebOutput->removedConsumers = NULL;
  taosArrayDestroy(rebOutput->rebVgs);
  rebOutput->rebVgs = NULL;
  tDeleteSubscribeObj(rebOutput->pSub);
  taosMemoryFree(rebOutput->pSub);
  rebOutput->pSub = NULL;
}

static int32_t initRebOutput(SMqRebOutputObj *rebOutput) {
  if (rebOutput == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  int32_t code = 0;
  int32_t lino = 0;
  PRINT_LOG_START
  rebOutput->newConsumers = taosArrayInit(0, sizeof(int64_t));
  MND_TMQ_NULL_CHECK(rebOutput->newConsumers);
  rebOutput->removedConsumers = taosArrayInit(0, sizeof(int64_t));
  MND_TMQ_NULL_CHECK(rebOutput->removedConsumers);
  rebOutput->modifyConsumers = taosArrayInit(0, sizeof(int64_t));
  MND_TMQ_NULL_CHECK(rebOutput->modifyConsumers);
  rebOutput->rebVgs = taosArrayInit(0, sizeof(SMqRebOutputVg));
  MND_TMQ_NULL_CHECK(rebOutput->rebVgs);

END:
  PRINT_LOG_END
  if (code != 0) {
    clearRebOutput(rebOutput);
  }
  return code;
}

static int32_t buildRebOutput(SMnode *pMnode, SMqRebInputObj *rebInput, SMqRebOutputObj *rebOutput) {
  if (pMnode == NULL || rebInput == NULL || rebOutput == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  const char *     key = rebInput->pRebInfo->key;
  SMqSubscribeObj *pSub = NULL;
  SMqTopicObj *    pTopic = NULL;
  int32_t          code = mndAcquireSubscribeByKey(pMnode, key, &pSub);
  int32_t          lino = 0;
  PRINT_LOG_START

  if (code != 0) {
    // split sub key and extract topic
    char topic[TSDB_TOPIC_FNAME_LEN] = {0};
    char cgroup[TSDB_CGROUP_LEN] = {0};
    mndSplitSubscribeKey(key, topic, cgroup, true);
    MND_TMQ_RETURN_CHECK(mndAcquireTopic(pMnode, topic, &pTopic));
    taosRLockLatch(&pTopic->lock);
    rebInput->oldConsumerNum = 0;
    MND_TMQ_RETURN_CHECK(mndCreateSubscription(pMnode, pTopic, key, &rebOutput->pSub));
    (void)memcpy(rebOutput->pSub->dbName, pTopic->db, TSDB_DB_FNAME_LEN);
    mDebug("tmq rebalance sub topic:%s has no consumers sub yet", key);
  } else {
    MND_TMQ_RETURN_CHECK(tCloneSubscribeObj(pSub, &rebOutput->pSub));
    rebInput->oldConsumerNum = taosHashGetSize(rebOutput->pSub->consumerHash);

    mDebug("tmq rebalance sub topic:%s has %d consumers sub till now", key,
          taosHashGetSize(rebOutput->pSub->consumerHash));
  }

END:
  PRINT_LOG_END
  if (pTopic != NULL) {
    taosRUnLockLatch(&pTopic->lock);
  }
  mndReleaseTopic(pMnode, pTopic);
  mndReleaseSubscribe(pMnode, pSub);
  return code;
}

static int32_t collectVgs(SMqRebOutputObj *rebOutput, const SArray *vgIds) {
  int32_t code = 0;
  int32_t lino = 0;

  void *pIterConsumer = NULL;

  PRINT_LOG_START
  rebOutput->rebVgs = taosArrayInit(0, sizeof(SMqRebOutputVg));
  MND_TMQ_NULL_CHECK(rebOutput->rebVgs);

  SMqConsumerEp *pConsumerEp = NULL;

  while (1) {
    pIterConsumer = taosHashIterate(rebOutput->pSub->consumerHash, pIterConsumer);
    if (pIterConsumer == NULL) break;
    pConsumerEp = (SMqConsumerEp *)pIterConsumer;

    for (int32_t i = 0; i < taosArrayGetSize(pConsumerEp->vgs); i++) {
      int32_t *pVgId = taosArrayGet(pConsumerEp->vgs, i);
      MND_TMQ_NULL_CHECK(pVgId);
      if (vgIds != NULL && taosArraySearch(vgIds, pVgId, compareInt32, TD_EQ) == NULL) {
        continue;
      }
      SMqRebOutputVg *vg = taosArrayReserve(rebOutput->rebVgs, 1);
      MND_TMQ_NULL_CHECK(vg);
      vg->vgId = *pVgId;
      vg->oldConsumerId = -1;
      vg->newConsumerId = pConsumerEp->consumerId;
      mDebug("sub:%s reload rebalance vgId:%d remains on consumer:0x%" PRIx64, rebOutput->pSub->key, vg->vgId,
             vg->newConsumerId);
    }
  }
END:
  PRINT_LOG_END
  taosHashCancelIterate(rebOutput->pSub->consumerHash, pIterConsumer);
  return code;
}

static int32_t rebalanceOneSub(SRpcMsg *pMsg, SMqSubscribeObj *pSub, const SArray *vgIds) {
  int32_t code = 0;
  int32_t lino = 0;

  SMnode *        pMnode = pMsg->info.node;
  SMqRebOutputObj rebOutput = {0};

  PRINT_LOG_START
  int64_t transformVgNum = (vgIds == NULL ? INT64_C(-1) : (int64_t)taosArrayGetSize(vgIds));
  mDebug("%s sub:%s transformVgNum:%" PRId64, __func__, pSub->key, transformVgNum);
  MND_TMQ_RETURN_CHECK(tCloneSubscribeObj(pSub, &rebOutput.pSub));
  MND_TMQ_RETURN_CHECK(collectVgs(&rebOutput, vgIds));
  code = mndPersistRebResult(pMnode, pMsg, &rebOutput);
  if (code != 0) {
    mError("%s error,msg:%s", __func__, tstrerror(code))
  }

END:
  clearRebOutput(&rebOutput);
  PRINT_LOG_END
  return code;
}

static int32_t reloadRebalance(SRpcMsg *pMsg) {
  SMnode *pMnode = pMsg->info.node;

  SSdb *           pSdb = pMnode->pSdb;
  SMqSubscribeObj *pSub = NULL;
  int32_t          code = 0;
  int32_t          lino = 0;

  PRINT_LOG_START
  mInfo("reloadRebalance start, total topics to reload:%d", taosHashGetSize(topicsToReload));
  void *pIter = NULL;
  while (1) {
    pIter = sdbFetch(pSdb, SDB_SUBSCRIBE, pIter, (void **)&pSub);
    if (pIter == NULL) {
      break;
    }

    // topic and cgroup
    char topic[TSDB_TOPIC_FNAME_LEN] = {0};
    char cgroup[TSDB_CGROUP_LEN] = {0};
    mndSplitSubscribeKey(pSub->key, topic, cgroup, true);
    if (taosHashGet(topicsToReload, topic, strlen(topic)) == NULL) {
      mDebug("%s topic:%s no need reload rebalance", __func__, topic);
      sdbRelease(pSdb, pSub);
      continue;
    }

    MND_TMQ_RETURN_CHECK(rebalanceOneSub(pMsg, pSub, NULL));
    sdbRelease(pSdb, pSub);
  }
  taosHashClear(topicsToReload);
END:
  sdbCancelFetch(pSdb, pIter);
  sdbRelease(pSdb, pSub);
  PRINT_LOG_END

  return code;
}

static int32_t doNormalRebalanceOne(SMnode *pMnode, SRpcMsg *pMsg, SMqRebInfo *pRebInfo) {
  if (pMnode == NULL || pMsg == NULL || pRebInfo == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }

  int32_t code = 0;
  int32_t lino = 0;
  SMqRebInputObj  rebInput = {0};
  SMqRebOutputObj rebOutput = {0};

  PRINT_LOG_START
  MND_TMQ_RETURN_CHECK(initRebOutput(&rebOutput));
  rebInput.pRebInfo = pRebInfo;

  code = buildRebOutput(pMnode, &rebInput, &rebOutput);
  if (code != 0) {
    mError("mq rebalance buildRebOutput, msg:%s", tstrerror(code));
    goto END;
  }

  code = mndDoRebalance(pMnode, &rebInput, &rebOutput);
  if (code != 0) {
    mError("mq rebalance do rebalance error, msg:%s", tstrerror(code));
    goto END;
  }

  code = mndPersistRebResult(pMnode, pMsg, &rebOutput);
  if (code != 0) {
    mError("mq rebalance persist output error, possibly vnode split or dropped,msg:%s", tstrerror(code));
  }

END:
  clearRebOutput(&rebOutput);
  PRINT_LOG_END
  return code;
}

static int32_t runNormalRebalance(SMnode *pMnode, SRpcMsg *pMsg, SHashObj *rebSubHash) {
  if (pMnode == NULL || pMsg == NULL || rebSubHash == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }

  int32_t code = 0;
  int32_t lino = 0;
  void *  pIter = NULL;

  PRINT_LOG_START

  while (1) {
    pIter = taosHashIterate(rebSubHash, pIter);
    if (pIter == NULL) {
      break;
    }

    code = doNormalRebalanceOne(pMnode, pMsg, (SMqRebInfo *)pIter);
    if (code != 0) {
      goto END;
    }
  }

END:
  taosHashCancelIterate(rebSubHash, pIter);
  PRINT_LOG_END
  return code;
}

static int32_t runTransformOnlyRebalance(SMnode *pMnode, SRpcMsg *pMsg, SHashObj *rebSubKeyHash) {
  if (pMnode == NULL || pMsg == NULL || rebSubKeyHash == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }

  int32_t code = 0;
  int32_t lino = 0;
  void *  pKeyIter = NULL;

  PRINT_LOG_START
  int32_t rebSubKeyNum = taosHashGetSize(rebSubKeyHash);
  if (rebSubKeyNum > 0) {
    mInfo("tmq transform rebalance start, total required transform sub:%d", rebSubKeyNum);
  }

  while (1) {
    pKeyIter = taosHashIterate(rebSubKeyHash, pKeyIter);
    if (pKeyIter == NULL) {
      break;
    }

    char *pKey = (char *)taosHashGetKey(pKeyIter, NULL);
    if (pKey == NULL) {
      continue;
    }

    SMqSubscribeObj *pSub = NULL;
    if (mndAcquireSubscribeByKey(pMnode, pKey, &pSub) != 0) {
      continue;
    }

    SArray **ppVgIds = taosHashGet(rebSubKeyHash, pKey, strlen(pKey) + 1);
    code = rebalanceOneSub(pMsg, pSub, ppVgIds == NULL ? NULL : *ppVgIds);
    mndReleaseSubscribe(pMnode, pSub);
    if (code != 0) {
      goto END;
    }
  }

END:
  taosHashCancelIterate(rebSubKeyHash, pKeyIter);
  PRINT_LOG_END
  return code;
}

static int32_t normalRebalance(SRpcMsg *pMsg) {
  int32_t code = 0;
  int32_t lino = 0;
  SMnode *pMnode = pMsg->info.node;

  PRINT_LOG_START
  SHashObj *rebSubHash = NULL;
  SHashObj *rebSubKeyHash = NULL;

  rebSubHash = taosHashInit(64, MurmurHash3_32, true, HASH_NO_LOCK);
  MND_TMQ_NULL_CHECK(rebSubHash);

  rebSubKeyHash = taosHashInit(64, MurmurHash3_32, true, HASH_NO_LOCK);
  MND_TMQ_NULL_CHECK(rebSubKeyHash);
  taosHashSetFreeFp(rebSubHash, freeRebalanceItem);
  taosHashSetFreeFp(rebSubKeyHash, freeTransformRebalanceItem);

  MND_TMQ_RETURN_CHECK(mndCheckConsumer(pMsg, rebSubHash, rebSubKeyHash));

  mInfo("tmq rebalance mq rebalance start, total required re-balanced trans:%d, %d", taosHashGetSize(rebSubHash), taosHashGetSize(rebSubKeyHash));
  if (taosHashGetSize(rebSubHash) > 0) {
    MND_TMQ_RETURN_CHECK(runNormalRebalance(pMnode, pMsg, rebSubHash));
    mInfo("tmq rebalance mq rebalance completed successfully, wait trans finish");
  } else if (taosHashGetSize(rebSubKeyHash) > 0) {
    MND_TMQ_RETURN_CHECK(runTransformOnlyRebalance(pMnode, pMsg, rebSubKeyHash));
  }

END:
  PRINT_LOG_END
  taosHashCleanup(rebSubHash);
  taosHashCleanup(rebSubKeyHash);
  return code;
}

static int32_t mndProcessRebalanceReq(SRpcMsg *pMsg) {
  if (pMsg == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  int     code = 0;
  int32_t lino = 0;

  void *  pIter = NULL;
  SMnode *pMnode = pMsg->info.node;
  PRINT_LOG_START;
  if (!mndRebTryStart()) {
    mInfo("tmq rebalance mq rebalance already in progress, do nothing");
    goto END;
  }

  if (taosHashGetSize(topicsToReload) > 0) {
    code = reloadRebalance(pMsg);
  } else {
    code = normalRebalance(pMsg);
  }

  mndRebCntDec();

END:
  PRINT_LOG_END
  TAOS_RETURN(code);
}

static int32_t sendDeleteSubToVnode(SMnode *pMnode, SMqSubscribeObj *pSub, STrans *pTrans) {
  if (pMnode == NULL || pSub == NULL || pTrans == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  void *  pIter = NULL;
  SVgObj *pVgObj = NULL;
  int32_t code = 0;
  int32_t lino = 0;
  PRINT_LOG_START
  while (1) {
    pIter = sdbFetch(pMnode->pSdb, SDB_VGROUP, pIter, (void **)&pVgObj);
    if (pIter == NULL) {
      break;
    }
    if (pVgObj->mountVgId) {
      sdbRelease(pMnode->pSdb, pVgObj);
      continue;
    }

    if (!mndVgroupInDb(pVgObj, pSub->dbUid)) {
      sdbRelease(pMnode->pSdb, pVgObj);
      continue;
    }
    SMqVDeleteReq *pReq = taosMemoryCalloc(1, sizeof(SMqVDeleteReq));
    MND_TMQ_NULL_CHECK(pReq);
    pReq->head.vgId = htonl(pVgObj->vgId);
    pReq->vgId = pVgObj->vgId;
    pReq->consumerId = -1;
    (void)memcpy(pReq->subKey, pSub->key, TSDB_SUBSCRIBE_KEY_LEN);

    STransAction action = {0};
    action.epSet = mndGetVgroupEpset(pMnode, pVgObj);
    action.pCont = pReq;
    action.contLen = sizeof(SMqVDeleteReq);
    action.msgType = TDMT_VND_TMQ_DELETE_SUB;
    action.acceptableCode = TSDB_CODE_MND_VGROUP_NOT_EXIST;

    sdbRelease(pMnode->pSdb, pVgObj);
    MND_TMQ_RETURN_CHECK(mndTransAppendRedoAction(pTrans, &action));
  }

END:
  PRINT_LOG_END
  sdbRelease(pMnode->pSdb, pVgObj);
  sdbCancelFetch(pMnode->pSdb, pIter);
  return code;
}

static int32_t checkoutOneConsumer(SMnode *pMnode, STrans *pTrans, SMqConsumerObj *pConsumer,
                                   bool deleteConsumer, char *topicName, char *cgroup) {
  int32_t         code = 0;
  int32_t         lino = 0;
  SMqConsumerObj *pConsumerNew = NULL;

  taosRLockLatch(&pConsumer->lock);

  if (strcmp(cgroup, pConsumer->cgroup) != 0) {
    goto END;
  }

  bool found1 = checkTopic(pConsumer->assignedTopics, topicName);
  bool found2 = checkTopic(pConsumer->rebRemovedTopics, topicName);
  bool found3 = checkTopic(pConsumer->rebNewTopics, topicName);
  if (found1 || found2 || found3) {
    if (deleteConsumer) {
      MND_TMQ_RETURN_CHECK(tNewSMqConsumerObj(pConsumer->consumerId, pConsumer->cgroup, CONSUMER_CLEAR, NULL, NULL, &pConsumerNew));
      MND_TMQ_RETURN_CHECK(mndSetConsumerDropLogs(pMnode, pTrans, pConsumerNew, pConsumer));
      tDeleteSMqConsumerObj(pConsumerNew);
      pConsumerNew = NULL;
    } else {
      mError("topic:%s, failed to drop since subscribed by consumer:0x%" PRIx64 ", in consumer group %s", topicName,
             pConsumer->consumerId, pConsumer->cgroup);
      code = TSDB_CODE_MND_CGROUP_USED;
      goto END;
    }
  }

END:
  tDeleteSMqConsumerObj(pConsumerNew);
  taosRUnLockLatch(&pConsumer->lock);
  return code;
}

static int32_t mndCheckConsumerByGroup(SMnode *pMnode, STrans *pTrans, char *cgroup, char *topic, bool deleteConsumer) {
  if (pMnode == NULL || pTrans == NULL || cgroup == NULL || topic == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  void *          pIter = NULL;
  SMqConsumerObj *pConsumer = NULL;
  int             code = 0;
  int32_t         lino = 0;
  PRINT_LOG_START
  while (1) {
    pIter = sdbFetch(pMnode->pSdb, SDB_CONSUMER, pIter, (void **)&pConsumer);
    if (pIter == NULL) {
      break;
    }
    MND_TMQ_RETURN_CHECK(checkoutOneConsumer(pMnode, pTrans, pConsumer, deleteConsumer, topic, cgroup));
    sdbRelease(pMnode->pSdb, pConsumer);
  }

END:
  sdbRelease(pMnode->pSdb, pConsumer);
  sdbCancelFetch(pMnode->pSdb, pIter);
  return code;
}

static int32_t dropCgroup(SMqSubscribeObj *pSub, SRpcMsg *pMsg, SMDropCgroupReq *dropReq) {
  int32_t code = 0;
  int32_t lino = 0;
  STrans *pTrans = NULL;
  SMnode *pMnode = pMsg->info.node;
  PRINT_LOG_START
  taosRLockLatch(&pSub->lock);
  if (!dropReq->force && taosHashGetSize(pSub->consumerHash) != 0) {
    code = TSDB_CODE_MND_CGROUP_USED;
    mError("cgroup:%s on topic:%s, failed to drop since %s", dropReq->cgroup, dropReq->topic, tstrerror(code));
    goto END;
  }

  pTrans = mndTransCreate(pMnode, TRN_POLICY_RETRY, TRN_CONFLICT_DB, pMsg, "drop-cgroup");
  MND_TMQ_NULL_CHECK(pTrans);
  mInfo("trans:%d, used to drop cgroup:%s on topic %s", pTrans->id, dropReq->cgroup, dropReq->topic);
  mndTransSetDbName(pTrans, pSub->dbName, NULL);
  MND_TMQ_RETURN_CHECK(mndTransCheckConflict(pMnode, pTrans));
  MND_TMQ_RETURN_CHECK(sendDeleteSubToVnode(pMnode, pSub, pTrans));
  MND_TMQ_RETURN_CHECK(mndCheckConsumerByGroup(pMnode, pTrans, dropReq->cgroup, dropReq->topic, dropReq->force));
  MND_TMQ_RETURN_CHECK(mndSetDropSubCommitLogs(pMnode, pTrans, pSub));
  MND_TMQ_RETURN_CHECK(mndTransPrepare(pMnode, pTrans));

END:
  taosRUnLockLatch(&pSub->lock);
  mndTransDrop(pTrans);
  PRINT_LOG_END
  return code;
}

static int32_t mndProcessDropCgroupReq(SRpcMsg *pMsg) {
  if (pMsg == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  SMnode *        pMnode = pMsg->info.node;
  SMDropCgroupReq dropReq = {0};
  int32_t         code = 0;
  int32_t         lino = 0;

  SMqSubscribeObj *pSub = NULL;

  PRINT_LOG_START
  MND_TMQ_RETURN_CHECK(tDeserializeSMDropCgroupReq(pMsg->pCont, pMsg->contLen, &dropReq));
  SMqTopicObj *dropTopic = NULL;
  if (mndAcquireTopic(pMnode, dropReq.topic, &dropTopic) == 0) {
    bool isCqTopic = dropTopic->subType == TOPIC_SUB_TYPE__CQ;
    mndReleaseTopic(pMnode, dropTopic);
    if (isCqTopic) {
      TAOS_RETURN(mndCqDropGroup(pMsg, &dropReq));
    }
  }

  char key[TSDB_SUBSCRIBE_KEY_LEN] = {0};
  (void)snprintf(key, TSDB_SUBSCRIBE_KEY_LEN, "%s%s%s", dropReq.cgroup, TMQ_SEPARATOR, dropReq.topic);
  code = mndAcquireSubscribeByKey(pMnode, key, &pSub);
  if (code != 0) {
    if (dropReq.igNotExists) {
      mInfo("cgroup:%s on topic:%s, does not exist, the ignore-not-exist flag is set", dropReq.cgroup, dropReq.topic);
      mndReleaseSubscribe(pMnode, pSub);
      return 0;
    } else {
      code = TSDB_CODE_MND_SUBSCRIBE_NOT_EXIST;
      goto END;
    }
  }
  MND_TMQ_RETURN_CHECK(dropCgroup(pSub, pMsg, &dropReq));

END:
  mndReleaseSubscribe(pMnode, pSub);
  PRINT_LOG_END

  if (code != 0) {
    TAOS_RETURN(code);
  }
  TAOS_RETURN(TSDB_CODE_ACTION_IN_PROGRESS);
}

void mndCleanupSubscribe(SMnode *pMnode) {}

static SSdbRaw *mndSubActionEncode(SMqSubscribeObj *pSub) {
  if (pSub == NULL) {
    return NULL;
  }
  int32_t code = 0;
  int32_t lino = 0;
  terrno = TSDB_CODE_OUT_OF_MEMORY;
  void *  buf = NULL;
  int32_t tlen = tEncodeSubscribeObj(NULL, pSub);
  if (tlen <= 0) goto SUB_ENCODE_OVER;
  int32_t size = sizeof(int32_t) + tlen + MND_SUBSCRIBE_RESERVE_SIZE;

  SSdbRaw *pRaw = sdbAllocRaw(SDB_SUBSCRIBE, MND_SUBSCRIBE_VER_NUMBER, size);
  if (pRaw == NULL) goto SUB_ENCODE_OVER;

  buf = taosMemoryMalloc(tlen);
  if (buf == NULL) goto SUB_ENCODE_OVER;

  void *abuf = buf;
  if (tEncodeSubscribeObj(&abuf, pSub) < 0) {
    goto SUB_ENCODE_OVER;
  }

  int32_t dataPos = 0;
  SDB_SET_INT32(pRaw, dataPos, tlen, SUB_ENCODE_OVER);
  SDB_SET_BINARY(pRaw, dataPos, buf, tlen, SUB_ENCODE_OVER);
  SDB_SET_RESERVE(pRaw, dataPos, MND_SUBSCRIBE_RESERVE_SIZE, SUB_ENCODE_OVER);
  SDB_SET_DATALEN(pRaw, dataPos, SUB_ENCODE_OVER);

  terrno = TSDB_CODE_SUCCESS;

SUB_ENCODE_OVER:
  taosMemoryFreeClear(buf);
  if (terrno != TSDB_CODE_SUCCESS) {
    mError("subscribe:%s, failed to encode to raw:%p since %s", pSub->key, pRaw, terrstr());
    sdbFreeRaw(pRaw);
    return NULL;
  }

  mDebug("subscribe:%s, encode to raw:%p, row:%p", pSub->key, pRaw, pSub);
  return pRaw;
}

static SSdbRow *mndSubActionDecode(SSdbRaw *pRaw) {
  if (pRaw == NULL) {
    return NULL;
  }
  int32_t code = 0;
  int32_t lino = 0;
  terrno = TSDB_CODE_OUT_OF_MEMORY;
  SSdbRow *        pRow = NULL;
  SMqSubscribeObj *pSub = NULL;
  void *           buf = NULL;

  int8_t sver = 0;
  if (sdbGetRawSoftVer(pRaw, &sver) != 0) goto SUB_DECODE_OVER;

  if (sver > MND_SUBSCRIBE_VER_NUMBER || sver < 1) {
    terrno = TSDB_CODE_SDB_INVALID_DATA_VER;
    goto SUB_DECODE_OVER;
  }

  pRow = sdbAllocRow(sizeof(SMqSubscribeObj));
  if (pRow == NULL) goto SUB_DECODE_OVER;

  pSub = sdbGetRowObj(pRow);
  if (pSub == NULL) goto SUB_DECODE_OVER;

  int32_t dataPos = 0;
  int32_t tlen;
  SDB_GET_INT32(pRaw, dataPos, &tlen, SUB_DECODE_OVER);
  buf = taosMemoryMalloc(tlen);
  if (buf == NULL) goto SUB_DECODE_OVER;
  SDB_GET_BINARY(pRaw, dataPos, buf, tlen, SUB_DECODE_OVER);
  SDB_GET_RESERVE(pRaw, dataPos, MND_SUBSCRIBE_RESERVE_SIZE, SUB_DECODE_OVER);

  if (tDecodeSubscribeObj(buf, (const void *)((const char *)buf + tlen), pSub, sver) == NULL) {
    goto SUB_DECODE_OVER;
  }

  terrno = TSDB_CODE_SUCCESS;

SUB_DECODE_OVER:
  taosMemoryFreeClear(buf);
  if (terrno != TSDB_CODE_SUCCESS) {
    mError("subscribe:%s, failed to decode from raw:%p since %s", pSub == NULL ? "null" : pSub->key, pRaw, terrstr());
    taosMemoryFreeClear(pRow);
    return NULL;
  }

  mDebug("subscribe:%s, decode from raw:%p, row:%p", pSub->key, pRaw, pSub);
  return pRow;
}

static int32_t mndSubActionInsert(SSdb *pSdb, SMqSubscribeObj *pSub) {
  (void)pSdb;
  mDebug("subscribe:%s, perform insert action", pSub != NULL ? pSub->key : "null");
  return 0;
}

static int32_t mndSubActionDelete(SSdb *pSdb, SMqSubscribeObj *pSub) {
  mDebug("subscribe:%s, perform delete action", pSub != NULL ? pSub->key : "null");
  tDeleteSubscribeObj(pSub);
  return 0;
}

static int32_t mndSubActionUpdate(SSdb *pSdb, SMqSubscribeObj *pOldSub, SMqSubscribeObj *pNewSub) {
  if (pOldSub == NULL || pNewSub == NULL) return TSDB_CODE_INVALID_PARA;
  mDebug("subscribe:%s, perform update action", pOldSub->key);

  taosWLockLatch(&pOldSub->lock);
  TSWAP(pOldSub->consumerHash, pNewSub->consumerHash);
  TSWAP(pOldSub->unassignedVgs, pNewSub->unassignedVgs);
  TSWAP(pOldSub->offsetRows, pNewSub->offsetRows);
  TSWAP(pOldSub->vgDnodeId, pNewSub->vgDnodeId);
  taosWUnLockLatch(&pOldSub->lock);

  return 0;
}

int32_t mndAcquireSubscribeByKey(SMnode *pMnode, const char *key, SMqSubscribeObj **pSub) {
  if (pMnode == NULL || key == NULL || pSub == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  SSdb *pSdb = pMnode->pSdb;
  *pSub = sdbAcquire(pSdb, SDB_SUBSCRIBE, key);
  if (*pSub == NULL) {
    return TSDB_CODE_MND_SUBSCRIBE_NOT_EXIST;
  }
  return 0;
}

int32_t mndGetGroupNumByTopic(SMnode *pMnode, const char *topicName) {
  if (pMnode == NULL || topicName == NULL) return 0;
  int32_t num = 0;
  SSdb *  pSdb = pMnode->pSdb;

  void *           pIter = NULL;
  SMqSubscribeObj *pSub = NULL;
  while (1) {
    pIter = sdbFetch(pSdb, SDB_SUBSCRIBE, pIter, (void **)&pSub);
    if (pIter == NULL) break;

    char topic[TSDB_TOPIC_FNAME_LEN] = {0};
    char cgroup[TSDB_CGROUP_LEN] = {0};
    taosRLockLatch(&pSub->lock);
    mndSplitSubscribeKey(pSub->key, topic, cgroup, true);
    taosRUnLockLatch(&pSub->lock);
    if (strcmp(topic, topicName) != 0) {
      sdbRelease(pSdb, pSub);
      continue;
    }

    num++;
    sdbRelease(pSdb, pSub);
  }

  return num;
}

void mndReleaseSubscribe(SMnode *pMnode, SMqSubscribeObj *pSub) {
  if (pMnode == NULL || pSub == NULL) return;
  SSdb *pSdb = pMnode->pSdb;
  sdbRelease(pSdb, pSub);
}

int32_t mndSetDropSubCommitLogs(SMnode *pMnode, STrans *pTrans, SMqSubscribeObj *pSub) {
  if (pMnode == NULL || pTrans == NULL || pSub == NULL) return TSDB_CODE_INVALID_PARA;
  int32_t code = 0;
  int32_t lino = 0;
  PRINT_LOG_START
  SSdbRaw *pCommitRaw = mndSubActionEncode(pSub);
  MND_TMQ_NULL_CHECK(pCommitRaw);
  code = mndTransAppendCommitlog(pTrans, pCommitRaw);
  if (code != 0) {
    sdbFreeRaw(pCommitRaw);
    goto END;
  }
  code = sdbSetRawStatus(pCommitRaw, SDB_STATUS_DROPPED);
END:
  PRINT_LOG_END
  return code;
}

static int32_t dropOneSub(SMqSubscribeObj *pSub, SMnode *pMnode, STrans *pTrans, const char *topicName, bool force) {
  int32_t code = 0;
  int32_t lino = 0;
  char    topic[TSDB_TOPIC_FNAME_LEN] = {0};
  char    cgroup[TSDB_CGROUP_LEN] = {0};
  taosRLockLatch(&pSub->lock);
  mndSplitSubscribeKey(pSub->key, topic, cgroup, true);
  if (strcmp(topic, topicName) != 0) {
    goto END;
  }

  // iter all vnode to delete handle
  if (!force && taosHashGetSize(pSub->consumerHash) != 0) {
    code = TSDB_CODE_MND_IN_REBALANCE;
    goto END;
  }

  MND_TMQ_RETURN_CHECK(sendDeleteSubToVnode(pMnode, pSub, pTrans));
  MND_TMQ_RETURN_CHECK(mndSetDropSubCommitLogs(pMnode, pTrans, pSub));

END:
  taosRUnLockLatch(&pSub->lock);

  return code;
}

int32_t mndDropSubByTopic(SMnode *pMnode, STrans *pTrans, const char *topicName, bool force) {
  if (pMnode == NULL || pTrans == NULL || topicName == NULL) return TSDB_CODE_INVALID_PARA;
  SSdb *           pSdb = pMnode->pSdb;
  int32_t          code = 0;
  int32_t          lino = 0;
  void *           pIter = NULL;
  SMqSubscribeObj *pSub = NULL;
  PRINT_LOG_START
  while (1) {
    pIter = sdbFetch(pSdb, SDB_SUBSCRIBE, pIter, (void **)&pSub);
    if (pIter == NULL) break;

    MND_TMQ_RETURN_CHECK(dropOneSub(pSub, pMnode, pTrans, topicName, force));
    sdbRelease(pSdb, pSub);
  }

END:
  PRINT_LOG_END
  sdbRelease(pSdb, pSub);
  sdbCancelFetch(pSdb, pIter);

  TAOS_RETURN(code);
}

// Positions of the expensive columns in subscriptionSchema.
#define MND_SUB_OFFSET_COL_IDX 6
#define MND_SUB_ROWS_COL_IDX   7

static int32_t buildResult(SSDataBlock *pBlock, int32_t *numOfRows, int64_t consumerId, const char *user,
                           const char *fqdn, const char *topic, const char *cgroup, SArray *vgs, SArray *offsetRows,
                           const SShowObj *pShow) {
  if (pBlock == NULL || numOfRows == NULL || topic == NULL || cgroup == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  int32_t code = 0;
  int32_t lino = 0;
  PRINT_LOG_START
  bool needOffset = mndShowColRequested(pShow, MND_SUB_OFFSET_COL_IDX);
  bool needRows = mndShowColRequested(pShow, MND_SUB_ROWS_COL_IDX);
  // Build vgId -> OffsetRows lookup once per subscription instead of scanning
  // the offsetRows array for every emitted row. Skip it entirely when neither
  // offset nor rows is projected.
  SHashObj *offsetHash = NULL;
  int32_t   offsetNum = offsetRows != NULL ? taosArrayGetSize(offsetRows) : 0;
  if (offsetNum > 0 && (needOffset || needRows)) {
    offsetHash = taosHashInit(offsetNum, taosGetDefaultHashFunction(TSDB_DATA_TYPE_INT), true, HASH_NO_LOCK);
    MND_TMQ_NULL_CHECK(offsetHash);
    for (int32_t i = 0; i < offsetNum; i++) {
      OffsetRows *tmp = taosArrayGet(offsetRows, i);
      if (tmp == NULL) continue;
      MND_TMQ_RETURN_CHECK(taosHashPut(offsetHash, &tmp->vgId, sizeof(tmp->vgId), &tmp, sizeof(tmp)));
    }
  }
  int32_t sz = taosArrayGetSize(vgs);
  for (int32_t j = 0; j < sz; j++) {
    int32_t *pVgId = taosArrayGet(vgs, j);
    MND_TMQ_NULL_CHECK(pVgId);

    SColumnInfoData *pColInfo = NULL;
    int32_t          cols = 0;

    pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
    MND_TMQ_NULL_CHECK(pColInfo);
    MND_TMQ_RETURN_CHECK(colDataSetVal(pColInfo, *numOfRows, (const char *)topic, false));

    pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
    MND_TMQ_NULL_CHECK(pColInfo);
    MND_TMQ_RETURN_CHECK(colDataSetVal(pColInfo, *numOfRows, (const char *)cgroup, false));

    // vg id
    pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
    MND_TMQ_NULL_CHECK(pColInfo);
    MND_TMQ_RETURN_CHECK(colDataSetVal(pColInfo, *numOfRows, (const char *)pVgId, false));

    // consumer id
    char consumerIdHex[TSDB_CONSUMER_ID_LEN + VARSTR_HEADER_SIZE] = {0};
    (void)snprintf(varDataVal(consumerIdHex), TSDB_CONSUMER_ID_LEN, "0x%" PRIx64, consumerId);
    varDataSetLen(consumerIdHex, strlen(varDataVal(consumerIdHex)));

    pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
    MND_TMQ_NULL_CHECK(pColInfo);
    MND_TMQ_RETURN_CHECK(colDataSetVal(pColInfo, *numOfRows, (const char *)consumerIdHex, consumerId == -1));

    char userStr[TSDB_USER_LEN + VARSTR_HEADER_SIZE] = {0};
    if (user) STR_TO_VARSTR(userStr, user);
    pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
    MND_TMQ_NULL_CHECK(pColInfo);
    MND_TMQ_RETURN_CHECK(colDataSetVal(pColInfo, *numOfRows, userStr, user == NULL));

    char fqdnStr[TSDB_FQDN_LEN + VARSTR_HEADER_SIZE] = {0};
    if (fqdn) STR_TO_VARSTR(fqdnStr, fqdn);
    pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
    MND_TMQ_NULL_CHECK(pColInfo);
    MND_TMQ_RETURN_CHECK(colDataSetVal(pColInfo, *numOfRows, fqdnStr, fqdn == NULL));

    mDebug("mnd show subscriptions: topic %s, consumer:0x%" PRIx64 " cgroup %s vgid %d", varDataVal(topic), consumerId,
          varDataVal(cgroup), *pVgId);

    // offset
    OffsetRows *data = NULL;
    if (offsetHash != NULL) {
      OffsetRows **pp = taosHashGet(offsetHash, pVgId, sizeof(*pVgId));
      if (pp != NULL) data = *pp;
    }
    // offset: formatted per row; skip the formatting when the column is not
    // projected (the row itself and all other columns stay unchanged).
    pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
    MND_TMQ_NULL_CHECK(pColInfo);
    if (data != NULL && needOffset) {
      char buf[TSDB_OFFSET_LEN * 2 + VARSTR_HEADER_SIZE] = {0};
      (void)tFormatOffset(varDataVal(buf), TSDB_OFFSET_LEN, &data->offset);
      (void)snprintf(varDataVal(buf) + strlen(varDataVal(buf)),
                     sizeof(buf) - VARSTR_HEADER_SIZE - strlen(varDataVal(buf)), "/%" PRId64, data->ever);
      varDataSetLen(buf, strlen(varDataVal(buf)));
      MND_TMQ_RETURN_CHECK(colDataSetVal(pColInfo, *numOfRows, (const char *)buf, false));
    } else {
      colDataSetNULL(pColInfo, *numOfRows);
    }

    // rows
    pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
    MND_TMQ_NULL_CHECK(pColInfo);
    if (data != NULL && needRows) {
      MND_TMQ_RETURN_CHECK(colDataSetVal(pColInfo, *numOfRows, (const char *)&data->rows, false));
    } else {
      colDataSetNULL(pColInfo, *numOfRows);
    }
    if (data == NULL) {
      mDebug("mnd show subscriptions: do not find vgId:%d in offsetRows", *pVgId);
    }
    (*numOfRows)++;
  }

END:
  if (offsetHash != NULL) taosHashCleanup(offsetHash);
  PRINT_LOG_END
  return code;
}

static const char *cqPrecisionName(int32_t precision) {
  switch (precision) {
    case TSDB_TIME_PRECISION_MILLI:
      return TSDB_TIME_PRECISION_MILLI_STR;
    case TSDB_TIME_PRECISION_MICRO:
      return TSDB_TIME_PRECISION_MICRO_STR;
    case TSDB_TIME_PRECISION_NANO:
      return TSDB_TIME_PRECISION_NANO_STR;
    default:
      return NULL;
  }
}

static int32_t buildCqSubscriptionResult(SSDataBlock *pBlock, int32_t *numOfRows, const char *topic,
                                         const char *cgroup, int64_t instanceId, const SMqConsumerObj *consumer,
                                         const SCqGroupState *group) {
  if (pBlock == NULL || numOfRows == NULL || topic == NULL || cgroup == NULL || consumer == NULL || group == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }

  int32_t code = 0;
  int32_t lino = 0;
  int32_t cols = 0;
  char topicStr[TSDB_TOPIC_FNAME_LEN + VARSTR_HEADER_SIZE] = {0};
  char cgroupStr[TSDB_CGROUP_LEN + VARSTR_HEADER_SIZE] = {0};
  STR_TO_VARSTR(topicStr, topic);
  STR_TO_VARSTR(cgroupStr, cgroup);
  SColumnInfoData *pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
  MND_TMQ_NULL_CHECK(pColInfo);
  MND_TMQ_RETURN_CHECK(colDataSetVal(pColInfo, *numOfRows, topicStr, false));

  pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
  MND_TMQ_NULL_CHECK(pColInfo);
  MND_TMQ_RETURN_CHECK(colDataSetVal(pColInfo, *numOfRows, cgroupStr, false));

  int32_t vgId = 0;
  pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
  MND_TMQ_NULL_CHECK(pColInfo);
  MND_TMQ_RETURN_CHECK(colDataSetVal(pColInfo, *numOfRows, (const char *)&vgId, false));

  char consumerIdHex[TSDB_CONSUMER_ID_LEN + VARSTR_HEADER_SIZE] = {0};
  (void)snprintf(varDataVal(consumerIdHex), TSDB_CONSUMER_ID_LEN, "0x%" PRIx64, consumer->consumerId);
  varDataSetLen(consumerIdHex, strlen(varDataVal(consumerIdHex)));
  pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
  MND_TMQ_NULL_CHECK(pColInfo);
  MND_TMQ_RETURN_CHECK(colDataSetVal(pColInfo, *numOfRows, consumerIdHex, false));

  char userStr[TSDB_USER_LEN + VARSTR_HEADER_SIZE] = {0};
  STR_TO_VARSTR(userStr, consumer->user);
  pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
  MND_TMQ_NULL_CHECK(pColInfo);
  MND_TMQ_RETURN_CHECK(colDataSetVal(pColInfo, *numOfRows, userStr, consumer->user[0] == '\0'));

  char fqdnStr[TSDB_FQDN_LEN + VARSTR_HEADER_SIZE] = {0};
  STR_TO_VARSTR(fqdnStr, consumer->fqdn);
  pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
  MND_TMQ_NULL_CHECK(pColInfo);
  MND_TMQ_RETURN_CHECK(colDataSetVal(pColInfo, *numOfRows, fqdnStr, consumer->fqdn[0] == '\0'));

  pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
  MND_TMQ_NULL_CHECK(pColInfo);
  SCqHbReport report = {0};
  bool hasReport = mndCqGetHeartbeatReport(instanceId, group->group, &report) == 0;
  if (hasReport) {
    const char *precision = cqPrecisionName(report.precision);
    if (precision == NULL) {
      colDataSetNULL(pColInfo, *numOfRows);
    } else {
      char offset[TSDB_OFFSET_LEN + VARSTR_HEADER_SIZE] = {0};
      (void)snprintf(varDataVal(offset), TSDB_OFFSET_LEN, "cq:%" PRId64 "(%s)", report.readOffset, precision);
      varDataSetLen(offset, strlen(varDataVal(offset)));
      MND_TMQ_RETURN_CHECK(colDataSetVal(pColInfo, *numOfRows, offset, false));
    }
  } else {
    colDataSetNULL(pColInfo, *numOfRows);
  }

  pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
  MND_TMQ_NULL_CHECK(pColInfo);
  if (hasReport) {
    MND_TMQ_RETURN_CHECK(colDataSetVal(pColInfo, *numOfRows, (const char *)&report.rows, false));
  } else {
    colDataSetNULL(pColInfo, *numOfRows);
  }
  ++(*numOfRows);

END:
  return code;
}

static int32_t retrieveCqSubscriptions(SRpcMsg *pReq, SMdCqSubscriptionShowIter *showIter, SUserObj *pOperUser,
                                       bool showAll, SSDataBlock *pBlock, int32_t *numOfRows,
                                       int32_t rowsCapacity) {
  SMnode *pMnode = pReq->info.node;
  SSdb *pSdb = pMnode->pSdb;
  SCqTopicState *state = NULL;
  SMqTopicObj *pTopic = NULL;
  SMqConsumerObj *pConsumer = NULL;
  bool stateLocked = false;
  int32_t code = 0;
  int32_t lino = 0;
  PRINT_LOG_START

  while (*numOfRows < rowsCapacity) {
    bool    resumed = showIter->cqResumeInstanceId != 0;
    int32_t groupStart = 0;
    if (resumed) {
      int64_t instanceId = showIter->cqResumeInstanceId;
      state = sdbAcquire(pSdb, SDB_CQ_TOPIC_STATE, &instanceId);
      if (state == NULL) {
        showIter->cqResumeInstanceId = 0;
        showIter->cqResumeGroupIndex = 0;
        continue;
      }
      groupStart = showIter->cqResumeGroupIndex;
    } else {
      showIter->cqIter = sdbFetch(pSdb, SDB_CQ_TOPIC_STATE, showIter->cqIter, (void **)&state);
      if (showIter->cqIter == NULL) {
        showIter->phase = 2;
        break;
      }
    }

    if (state->revoked || mndAcquireTopic(pMnode, state->topic, &pTopic) != 0 ||
        pTopic->subType != TOPIC_SUB_TYPE__CQ) {
      if (resumed) {
        showIter->cqResumeInstanceId = 0;
        showIter->cqResumeGroupIndex = 0;
      }
      mndReleaseTopic(pMnode, pTopic);
      pTopic = NULL;
      sdbRelease(pSdb, state);
      state = NULL;
      continue;
    }

    taosRLockLatch(&state->lock);
    stateLocked = true;
    int32_t groupCount = (int32_t)taosArrayGetSize(state->groups);
    if (groupStart < 0) groupStart = 0;
    if (groupStart > groupCount) groupStart = groupCount;
    for (int32_t index = groupStart; index < groupCount; ++index) {
      const SCqGroupState *group = taosArrayGet(state->groups, index);
      if (group == NULL || !group->active || group->consumerId == 0) continue;

      pConsumer = sdbAcquire(pSdb, SDB_CONSUMER, &group->consumerId);
      if (pConsumer == NULL) continue;
      bool showSubscription =
          showAll || strncmp(pConsumer->user, pOperUser->name, TSDB_USER_LEN) == 0 ||
          mndCqCheckTopicPrivilege(pReq, pTopic, PRIV_SUBSCRIPTION_SHOW) == 0;
      if (showSubscription) {
        if (*numOfRows >= rowsCapacity) {
          sdbRelease(pSdb, pConsumer);
          pConsumer = NULL;
          showIter->cqResumeInstanceId = state->instanceId;
          showIter->cqResumeGroupIndex = index;
          code = TSDB_CODE_SUCCESS;
          taosRUnLockLatch(&state->lock);
          stateLocked = false;
          goto END;
        }
        MND_TMQ_RETURN_CHECK(blockDataEnsureCapacity(pBlock, *numOfRows + 1));
        MND_TMQ_RETURN_CHECK(buildCqSubscriptionResult(pBlock, numOfRows, state->topic, group->group,
                                                       state->instanceId, pConsumer, group));
      }
      sdbRelease(pSdb, pConsumer);
      pConsumer = NULL;
    }
    showIter->cqResumeInstanceId = 0;
    showIter->cqResumeGroupIndex = 0;
    taosRUnLockLatch(&state->lock);
    stateLocked = false;

    mndReleaseTopic(pMnode, pTopic);
    pTopic = NULL;
    sdbRelease(pSdb, state);
    state = NULL;
  }

END:
  PRINT_LOG_END
  if (stateLocked) {
    taosRUnLockLatch(&state->lock);
  }
  mndReleaseTopic(pMnode, pTopic);
  sdbRelease(pSdb, pConsumer);
  sdbRelease(pSdb, state);
  return code;
}

static int32_t retrieveSub(SRpcMsg *pReq, SShowObj *pShow, SMqSubscribeObj *pSub, SUserObj *pOperUser, bool showAll,
                           SSDataBlock *pBlock, int32_t *numOfRows, int32_t rowsCapacity) {
  int32_t        code = 0;
  int32_t        lino = 0;
  SMnode        *pMnode = pReq->info.node;
  SSdb          *pSdb = pMnode->pSdb;
  SMqConsumerEp *pConsumerEp = NULL;
  SMqTopicObj   *pTopic = NULL;
  void          *pIter = NULL;
  bool           showTopic = false;
  PRINT_LOG_START

  taosRLockLatch(&pSub->lock);

  // topic and cgroup
  char topic[TSDB_TOPIC_FNAME_LEN + VARSTR_HEADER_SIZE] = {0};
  char cgroup[TSDB_CGROUP_LEN + VARSTR_HEADER_SIZE] = {0};
  mndSplitSubscribeKey(pSub->key, varDataVal(topic), varDataVal(cgroup), false);
  varDataSetLen(topic, strlen(varDataVal(topic)));
  varDataSetLen(cgroup, strlen(varDataVal(cgroup)));

  if (!showAll) {
    char topicFName[TSDB_TOPIC_FNAME_LEN + 1] = {0};
    (void)snprintf(topicFName, sizeof(topicFName), "%d.%s", pOperUser->acctId, varDataVal(topic));
    (void)mndAcquireTopic(pMnode, topicFName, &pTopic);
    if (pTopic) {
      SName name = {0};  // 1.topic1
      if (0 == tNameFromString(&name, pTopic->name, T_NAME_ACCT | T_NAME_DB)) {
        if (0 == mndCheckObjPrivilegeRecF(pMnode, pOperUser, PRIV_SUBSCRIPTION_SHOW, PRIV_OBJ_TOPIC, pTopic->ownerId,
                                          pTopic->db, name.dbname)) {
          showTopic = true;
        }
      }
    }
  }

  while (1) {
    pIter = taosHashIterate(pSub->consumerHash, pIter);
    if (pIter == NULL) break;
    pConsumerEp = (SMqConsumerEp *)pIter;

    char           *user = NULL;
    char           *fqdn = NULL;
    bool            subscribeOwner = false;
    SMqConsumerObj *pConsumer = sdbAcquire(pSdb, SDB_CONSUMER, &pConsumerEp->consumerId);
    if (pConsumer != NULL) {
      user = pConsumer->user;
      fqdn = pConsumer->fqdn;
      if (strncmp(pConsumer->user, pOperUser->name, TSDB_USER_LEN) == 0) {
        subscribeOwner = true;
      }
      sdbRelease(pSdb, pConsumer);
    }
    if (!showAll && !showTopic && !subscribeOwner) {
      continue;
    }
    int32_t vgNum = taosArrayGetSize(pConsumerEp->vgs);
    MND_TMQ_RETURN_CHECK(blockDataEnsureCapacity(pBlock, *numOfRows + vgNum));
    MND_TMQ_RETURN_CHECK(buildResult(pBlock, numOfRows, pConsumerEp->consumerId, user, fqdn, topic, cgroup,
                                     pConsumerEp->vgs, pConsumerEp->offsetRows, pShow));
  }

  int32_t unassignedVgNum = taosArrayGetSize(pSub->unassignedVgs);
  MND_TMQ_RETURN_CHECK(blockDataEnsureCapacity(pBlock, *numOfRows + unassignedVgNum));
  MND_TMQ_RETURN_CHECK(buildResult(pBlock, numOfRows, -1, NULL, NULL, topic, cgroup, pSub->unassignedVgs,
                                   pSub->offsetRows, pShow));

  pBlock->info.rows = *numOfRows;

END:
  mndReleaseTopic(pMnode, pTopic);
  taosRUnLockLatch(&pSub->lock);
  taosHashCancelIterate(pSub->consumerHash, pIter);
  PRINT_LOG_END
  return code;
}

int32_t mndRetrieveSubscribe(SRpcMsg *pReq, SShowObj *pShow, SSDataBlock *pBlock, int32_t rowsCapacity) {
  if (pReq == NULL || pShow == NULL || pBlock == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  SMnode          *pMnode = pReq->info.node;
  SSdb            *pSdb = pMnode->pSdb;
  int32_t          numOfRows = 0;
  SMqSubscribeObj *pSub = NULL;
  SUserObj        *pOperUser = NULL;
  int32_t          code = 0;
  int32_t          lino = 0;
  bool             showAll = false;
  char             objFName[TSDB_OBJ_FNAME_LEN + 1] = {0};

  mDebug("mnd show subscriptions begin");
  MND_TMQ_RETURN_CHECK(mndAcquireUser(pMnode, RPC_MSG_USER(pReq), &pOperUser));
  (void)snprintf(objFName, sizeof(objFName), "%d.*", pOperUser->acctId);
  showAll = (0 == mndCheckSysObjPrivilege(pMnode, pOperUser, RPC_MSG_TOKEN(pReq), PRIV_SUBSCRIPTION_SHOW,
                                          PRIV_OBJ_TOPIC, 0, objFName, "*"));

  SMdCqSubscriptionShowIter *showIter = mndAcquireCqSubscriptionShowIter(pShow);
  MND_TMQ_NULL_CHECK(showIter);

  if (showIter->phase == 0) {
    while (numOfRows < rowsCapacity) {
      showIter->subIter = sdbFetch(pSdb, SDB_SUBSCRIBE, showIter->subIter, (void **)&pSub);
      if (showIter->subIter == NULL) {
        showIter->phase = 1;
        break;
      }

      MND_TMQ_RETURN_CHECK(retrieveSub(pReq, pShow, pSub, pOperUser, showAll, pBlock, &numOfRows, rowsCapacity));

      sdbRelease(pSdb, pSub);
      pSub = NULL;
    }
  }
  if (showIter->phase == 1 && numOfRows < rowsCapacity) {
    MND_TMQ_RETURN_CHECK(
        retrieveCqSubscriptions(pReq, showIter, pOperUser, showAll, pBlock, &numOfRows, rowsCapacity));
  }
  mDebug("mnd end show subscriptions");
  pBlock->info.rows = numOfRows;
  pShow->numOfRows += numOfRows;

END:
  sdbRelease(pSdb, pSub);
  mndReleaseUser(pMnode, pOperUser);

  if (code != 0) {
    mndCancelCqSubscriptionShowIter(pMnode, pShow->pIter);
    pShow->pIter = NULL;
    mError("mnd show subscriptions failed, msg:%s", tstrerror(code));
    TAOS_RETURN(code);
  } else {
    mDebug("mnd show subscriptions success, rows:%d", numOfRows);
    return numOfRows;
  }
}

static void mndCancelCqSubscriptionShowIter(SMnode *pMnode, void *pIter) {
  if (pMnode == NULL || pIter == NULL) {
    return;
  }
  SSdb *pSdb = pMnode->pSdb;
  SMdCqSubscriptionShowIter *showIter = (SMdCqSubscriptionShowIter *)pIter;
  if (showIter->subIter != NULL) {
    sdbCancelFetch(pSdb, showIter->subIter);
  }
  if (showIter->cqIter != NULL) {
    sdbCancelFetch(pSdb, showIter->cqIter);
  }
  taosMemoryFree(showIter);
}
