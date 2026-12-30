/*
 * Copyright (c) 2019 TAOS Data, Inc. <jhtao@taosdata.com>
 *
 * This program is free software: you can redistribute it and/or modify
 * it under the terms of the GNU Affero General Public License, version 3
 * or later ("AGPL"), as published by the Free Software Foundation.
 */

#include "localmerge.h"
#include "query.h"
#include "taoserror.h"
#include "thash.h"

static SRWLatch  gLocalMergeLock = {0};
static SHashObj* gLocalMergeRegistry = NULL;

#define LOCAL_MERGE_NODE_KEY_LEN          20
#define LOCAL_MERGE_MEMBER_KEY_FIXED_LEN  56
#define LOCAL_MERGE_MEMBER_KEY_EP_MAX_LEN (sizeof(uint32_t) + TSDB_FQDN_LEN + sizeof(uint32_t))
#define LOCAL_MERGE_MEMBER_KEY_MAX_LEN \
  (LOCAL_MERGE_MEMBER_KEY_FIXED_LEN + TSDB_MAX_REPLICA * LOCAL_MERGE_MEMBER_KEY_EP_MAX_LEN)

typedef enum {
  LOCAL_MERGE_MEMBER_EXPECTED = 0,
  LOCAL_MERGE_MEMBER_REGISTERED,
  LOCAL_MERGE_MEMBER_COMPLETED,
} ELocalMergeMemberState;

static void localMergeEncodeU32(uint8_t* pBuf, int32_t* pOffset, uint32_t value) {
  for (int32_t i = (int32_t)sizeof(value) - 1; i >= 0; --i) {
    pBuf[(*pOffset)++] = (uint8_t)(value >> (i * CHAR_BIT));
  }
}

static void localMergeEncodeU64(uint8_t* pBuf, int32_t* pOffset, uint64_t value) {
  for (int32_t i = (int32_t)sizeof(value) - 1; i >= 0; --i) {
    pBuf[(*pOffset)++] = (uint8_t)(value >> (i * CHAR_BIT));
  }
}

static void localMergeBuildNodeKey(const SLocalMergeNodeKey* pKey, uint8_t key[LOCAL_MERGE_NODE_KEY_LEN]) {
  int32_t offset = 0;
  localMergeEncodeU64(key, &offset, pKey->queryId);
  localMergeEncodeU64(key, &offset, pKey->clientId);
  localMergeEncodeU32(key, &offset, (uint32_t)pKey->functionId);
}

static int32_t localMergeNormalizeMemberIdentity(const SLocalMergeMemberIdentity* pIdentity,
                                                 SLocalMergeMemberIdentity* pNormalized) {
  if (NULL == pIdentity || NULL == pNormalized) {
    return TSDB_CODE_INVALID_PARA;
  }

  *pNormalized = (SLocalMergeMemberIdentity){0};
  pNormalized->isTaskPara = pIdentity->isTaskPara;
  pNormalized->paraId = pIdentity->paraId;
  if (pIdentity->isTaskPara) {
    return pIdentity->paraId < 0 ? TSDB_CODE_INVALID_PARA : TSDB_CODE_SUCCESS;
  }

  const SLocalMergeProducerIdentity* pProducer = &pIdentity->producer;
  if (pProducer->addr.epSet.numOfEps < 0 || pProducer->addr.epSet.numOfEps > TSDB_MAX_REPLICA ||
      (0 == pProducer->addr.epSet.numOfEps && 0 != pProducer->addr.epSet.inUse) ||
      (pProducer->addr.epSet.numOfEps > 0 &&
       (pProducer->addr.epSet.inUse < 0 || pProducer->addr.epSet.inUse >= pProducer->addr.epSet.numOfEps))) {
    return TSDB_CODE_INVALID_PARA;
  }
  pNormalized->producer.sId = pProducer->sId;
  pNormalized->producer.queryId = pProducer->queryId;
  pNormalized->producer.clientId = pProducer->clientId;
  pNormalized->producer.taskId = pProducer->taskId;
  pNormalized->producer.refId = pProducer->refId;
  pNormalized->producer.execId = pProducer->execId;
  pNormalized->producer.addr.nodeId = pProducer->addr.nodeId;
  pNormalized->producer.addr.epSet.inUse = pProducer->addr.epSet.inUse;
  pNormalized->producer.addr.epSet.numOfEps = pProducer->addr.epSet.numOfEps;
  for (int32_t i = 0; i < pProducer->addr.epSet.numOfEps; ++i) {
    const SEp* pSrc = &pProducer->addr.epSet.eps[i];
    SEp*       pDst = &pNormalized->producer.addr.epSet.eps[i];
    int32_t    nameLen = (int32_t)strnlen(pSrc->fqdn, sizeof(pSrc->fqdn));
    if (nameLen == (int32_t)sizeof(pSrc->fqdn)) {
      return TSDB_CODE_INVALID_PARA;
    }
    if (nameLen > 0) {
      TAOS_MEMCPY(pDst->fqdn, pSrc->fqdn, nameLen);
    }
    pDst->port = pSrc->port;
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t localMergeBuildMemberKey(const SLocalMergeMemberIdentity* pIdentity,
                                        uint8_t key[LOCAL_MERGE_MEMBER_KEY_MAX_LEN], int32_t* pKeyLen) {
  if (NULL == pIdentity || NULL == key || NULL == pKeyLen) {
    return TSDB_CODE_INVALID_PARA;
  }
  if (pIdentity->isTaskPara) {
    int32_t offset = 0;
    localMergeEncodeU32(key, &offset, (uint32_t)pIdentity->paraId);
    *pKeyLen = offset;
    return TSDB_CODE_SUCCESS;
  }

  const SLocalMergeProducerIdentity* pProducer = &pIdentity->producer;
  int32_t offset = 0;
  localMergeEncodeU64(key, &offset, pProducer->sId);
  localMergeEncodeU64(key, &offset, pProducer->queryId);
  localMergeEncodeU64(key, &offset, pProducer->clientId);
  localMergeEncodeU64(key, &offset, pProducer->taskId);
  localMergeEncodeU64(key, &offset, (uint64_t)pProducer->refId);
  localMergeEncodeU32(key, &offset, (uint32_t)pProducer->execId);
  localMergeEncodeU32(key, &offset, (uint32_t)pProducer->addr.nodeId);
  localMergeEncodeU32(key, &offset, (uint32_t)pProducer->addr.epSet.inUse);
  localMergeEncodeU32(key, &offset, (uint32_t)pProducer->addr.epSet.numOfEps);
  for (int32_t i = 0; i < pProducer->addr.epSet.numOfEps; ++i) {
    const SEp* pEp = &pProducer->addr.epSet.eps[i];
    int32_t    nameLen = (int32_t)strnlen(pEp->fqdn, sizeof(pEp->fqdn));
    if (nameLen == (int32_t)sizeof(pEp->fqdn)) {
      return TSDB_CODE_INVALID_PARA;
    }
    localMergeEncodeU32(key, &offset, (uint32_t)nameLen);
    if (nameLen > 0) {
      TAOS_MEMCPY(key + offset, pEp->fqdn, nameLen);
      offset += nameLen;
    }
    localMergeEncodeU32(key, &offset, (uint32_t)pEp->port);
  }
  if (offset > LOCAL_MERGE_MEMBER_KEY_MAX_LEN) {
    return TSDB_CODE_INVALID_PARA;
  }
  *pKeyLen = offset;
  return TSDB_CODE_SUCCESS;
}

static void localMergeDestroyHeader(void* data) {
  if (data != NULL) {
    SLocalMergeHeader* pHeader = data;
    if (NULL != pHeader->fpFreeState && NULL != pHeader->pReducerState) {
      pHeader->fpFreeState(pHeader->pReducerState);
      pHeader->pReducerState = NULL;
    }
    taosHashCleanup(pHeader->pMembers);
    pHeader->pMembers = NULL;
    if (pHeader->reducerInitSyncInitialized) {
      (void)taosThreadCondDestroy(&pHeader->reducerInitCond);
      (void)taosThreadMutexDestroy(&pHeader->reducerInitMutex);
      pHeader->reducerInitSyncInitialized = false;
    }
  }
}

static int32_t localMergeInitReducerSync(SLocalMergeHeader* pHeader) {
  if (NULL == pHeader) {
    return TSDB_CODE_INVALID_PARA;
  }
  if (pHeader->reducerInitSyncInitialized) {
    return TSDB_CODE_SUCCESS;
  }
  int32_t code = taosThreadMutexInit(&pHeader->reducerInitMutex, NULL);
  if (TSDB_CODE_SUCCESS != code) {
    return TAOS_SYSTEM_ERROR(code);
  }
  code = taosThreadCondInit(&pHeader->reducerInitCond, NULL);
  if (TSDB_CODE_SUCCESS != code) {
    (void)taosThreadMutexDestroy(&pHeader->reducerInitMutex);
    return TAOS_SYSTEM_ERROR(code);
  }
  pHeader->reducerInitSyncInitialized = true;
  return TSDB_CODE_SUCCESS;
}

static int32_t localMergeValidateMemberIdentity(const SLocalMergeHeader* pHeader,
                                                const SLocalMergeMemberIdentity* pIdentity,
                                                SLocalMergeMemberIdentity* pNormalized) {
  int32_t code = localMergeNormalizeMemberIdentity(pIdentity, pNormalized);
  if (TSDB_CODE_SUCCESS != code || NULL == pHeader ||
      (pHeader->scope == LOCAL_MERGE_TASK_PARAS && !pNormalized->isTaskPara) ||
      (pHeader->scope == LOCAL_MERGE_DNODE_VNODE_TASKS && pNormalized->isTaskPara) ||
      (!pNormalized->isTaskPara &&
       (pNormalized->producer.queryId != pHeader->key.queryId || pNormalized->producer.clientId != pHeader->key.clientId))) {
    qError("%s invalid member identity:%p, scope:%d", __func__, pIdentity, NULL == pHeader ? -1 : pHeader->scope);
    return TSDB_CODE_INVALID_PARA;
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t localMergeEnsureRegistry(void) {
  if (gLocalMergeRegistry != NULL) {
    return TSDB_CODE_SUCCESS;
  }
  taosWLockLatch(&gLocalMergeLock);
  if (gLocalMergeRegistry == NULL) {
    gLocalMergeRegistry = taosHashInit(64, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), false, HASH_ENTRY_LOCK);
    if (gLocalMergeRegistry == NULL) {
      int32_t code = terrno;
      taosWUnLockLatch(&gLocalMergeLock);
      qError("%s failed to create registry, code:%s", __func__, tstrerror(code));
      return code;
    }
    taosHashSetFreeFp(gLocalMergeRegistry, localMergeDestroyHeader);
  }
  taosWUnLockLatch(&gLocalMergeLock);
  return TSDB_CODE_SUCCESS;
}

int32_t qBuildLocalMergeMembershipVersion(const SArray* pProducerIds, uint64_t* pVersion) {
  return tBuildLocalMergeMembershipVersion(pProducerIds, pVersion);
}

int32_t qGetNodeLocalMergeState(const SLocalMergeNodeKey* pKey, int32_t expectedMembers,
                                uint64_t membershipVersion, SLocalMergeHeader** ppHeader) {
  if (pKey == NULL || ppHeader == NULL || expectedMembers <= 0 || membershipVersion == 0) {
    qError("%s invalid parameter, key:%p, output:%p, members:%d, version:%" PRIu64, __func__, pKey, ppHeader,
           expectedMembers, membershipVersion);
    return TSDB_CODE_INVALID_PARA;
  }
  *ppHeader = NULL;
  int32_t code = localMergeEnsureRegistry();
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }
  taosWLockLatch(&gLocalMergeLock);
  uint8_t nodeKey[LOCAL_MERGE_NODE_KEY_LEN] = {0};
  localMergeBuildNodeKey(pKey, nodeKey);
  SLocalMergeHeader* pHeader = taosHashGet(gLocalMergeRegistry, nodeKey, sizeof(nodeKey));
  if (pHeader == NULL) {
    SLocalMergeHeader header = {0};
    header.key = *pKey;
    header.scope = LOCAL_MERGE_TASK_PARAS;
    header.functionId = pKey->functionId;
    header.state = LOCAL_MERGE_ACTIVE;
    header.expectedMembers = expectedMembers;
    header.refCount = 1;
    header.membershipVersion = membershipVersion;
    header.pMembers = taosHashInit(expectedMembers, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), false,
                                   HASH_ENTRY_LOCK);
    if (header.pMembers == NULL) {
      taosWUnLockLatch(&gLocalMergeLock);
      return terrno;
    }
    code = taosHashPut(gLocalMergeRegistry, nodeKey, sizeof(nodeKey), &header, sizeof(header));
    if (code != TSDB_CODE_SUCCESS) {
      taosHashCleanup(header.pMembers);
      taosWUnLockLatch(&gLocalMergeLock);
      qError("%s failed to add registry header, code:%s", __func__, tstrerror(code));
      return code;
    }
    pHeader = taosHashGet(gLocalMergeRegistry, nodeKey, sizeof(nodeKey));
    if (pHeader == NULL) {
      taosWUnLockLatch(&gLocalMergeLock);
      qError("%s failed to acquire created header", __func__);
      return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
    }
    code = localMergeInitReducerSync(pHeader);
    if (TSDB_CODE_SUCCESS != code) {
      TAOS_UNUSED(taosHashRemove(gLocalMergeRegistry, nodeKey, sizeof(nodeKey)));
      taosWUnLockLatch(&gLocalMergeLock);
      return code;
    }
  } else if (pHeader->scope != LOCAL_MERGE_TASK_PARAS || pHeader->expectedMembers != expectedMembers ||
             pHeader->membershipVersion != membershipVersion) {
    taosWUnLockLatch(&gLocalMergeLock);
    qError("%s incompatible or cancelled header, queryId:%" PRIu64 ", functionId:%d", __func__, pKey->queryId,
           pKey->functionId);
    return TSDB_CODE_QRY_INVALID_INPUT;
  } else if (pHeader->state == LOCAL_MERGE_CANCELLED || pHeader->retryFenced) {
    taosWUnLockLatch(&gLocalMergeLock);
    return TSDB_CODE_ACTION_IN_PROGRESS;
  } else if (pHeader->state != LOCAL_MERGE_ACTIVE) {
    taosWUnLockLatch(&gLocalMergeLock);
    return TSDB_CODE_QRY_TASK_STATUS_ERROR;
  } else {
    ++pHeader->refCount;
  }
  *ppHeader = pHeader;
  taosWUnLockLatch(&gLocalMergeLock);
  return TSDB_CODE_SUCCESS;
}

int32_t qGetNodeLocalMergeStateByContract(const SLocalMergeRuntimeContract* pContract, int32_t reducerId,
                                          SLocalMergeHeader** ppHeader) {
  if (NULL == pContract || NULL == ppHeader || NULL == pContract->pProducerIds ||
      pContract->registryKey.functionId <= 0 || reducerId <= LOCAL_MERGE_REDUCER_NONE) {
    return TSDB_CODE_INVALID_PARA;
  }
  *ppHeader = NULL;

  uint64_t version = 0;
  int32_t code = qBuildLocalMergeMembershipVersion(pContract->pProducerIds, &version);
  if (TSDB_CODE_SUCCESS != code || version != pContract->membershipVersion) {
    qError("%s invalid local merge contract, code:%s, version:%" PRIu64 ", expected:%" PRIu64, __func__,
           tstrerror(code), pContract->membershipVersion, version);
    return TSDB_CODE_SUCCESS == code ? TSDB_CODE_QRY_INVALID_INPUT : code;
  }

  code = localMergeEnsureRegistry();
  if (TSDB_CODE_SUCCESS != code) {
    return code;
  }
  int32_t expectedMembers = (int32_t)taosArrayGetSize(pContract->pProducerIds);
  for (int32_t i = 0; i < expectedMembers; ++i) {
    SLocalMergeProducerIdentity* pProducer = taosArrayGet(pContract->pProducerIds, i);
    if (NULL == pProducer || pProducer->queryId != pContract->registryKey.queryId ||
        pProducer->clientId != pContract->registryKey.clientId) {
      qError("%s producer does not match local merge registry key, index:%d", __func__, i);
      return TSDB_CODE_QRY_INVALID_INPUT;
    }
  }
  taosWLockLatch(&gLocalMergeLock);
  uint8_t nodeKey[LOCAL_MERGE_NODE_KEY_LEN] = {0};
  localMergeBuildNodeKey(&pContract->registryKey, nodeKey);
  SLocalMergeHeader* pHeader = taosHashGet(gLocalMergeRegistry, nodeKey, sizeof(nodeKey));
  if (NULL == pHeader) {
    SLocalMergeHeader header = {0};
    header.key = pContract->registryKey;
    header.scope = LOCAL_MERGE_DNODE_VNODE_TASKS;
    header.functionId = pContract->registryKey.functionId;
    header.reducerId = reducerId;
    header.state = LOCAL_MERGE_ACTIVE;
    header.expectedMembers = expectedMembers;
    header.refCount = 1;
    header.membershipVersion = version;
    header.pMembers = taosHashInit(expectedMembers, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), false,
                                   HASH_ENTRY_LOCK);
    if (NULL == header.pMembers) {
      taosWUnLockLatch(&gLocalMergeLock);
      return terrno;
    }
    for (int32_t i = 0; i < expectedMembers; ++i) {
      SLocalMergeProducerIdentity* pProducer = taosArrayGet(pContract->pProducerIds, i);
      SLocalMergeMemberIdentity    member = {.isTaskPara = false, .producer = *pProducer};
      SLocalMergeMemberIdentity    normalized = {0};
      code = localMergeNormalizeMemberIdentity(&member, &normalized);
      if (TSDB_CODE_SUCCESS == code) {
        uint8_t state = LOCAL_MERGE_MEMBER_EXPECTED;
        uint8_t memberKey[LOCAL_MERGE_MEMBER_KEY_MAX_LEN] = {0};
        int32_t memberKeyLen = 0;
        code = localMergeBuildMemberKey(&normalized, memberKey, &memberKeyLen);
        if (TSDB_CODE_SUCCESS == code) {
          code = taosHashPut(header.pMembers, memberKey, memberKeyLen, &state, sizeof(state));
        }
      }
      if (TSDB_CODE_SUCCESS != code) {
        taosHashCleanup(header.pMembers);
        taosWUnLockLatch(&gLocalMergeLock);
        return code;
      }
    }
    code = taosHashPut(gLocalMergeRegistry, nodeKey, sizeof(nodeKey), &header, sizeof(header));
    if (TSDB_CODE_SUCCESS != code) {
      taosHashCleanup(header.pMembers);
      taosWUnLockLatch(&gLocalMergeLock);
      return code;
    }
    pHeader = taosHashGet(gLocalMergeRegistry, nodeKey, sizeof(nodeKey));
    if (NULL == pHeader) {
      taosWUnLockLatch(&gLocalMergeLock);
      return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
    }
    code = localMergeInitReducerSync(pHeader);
    if (TSDB_CODE_SUCCESS != code) {
      TAOS_UNUSED(taosHashRemove(gLocalMergeRegistry, nodeKey, sizeof(nodeKey)));
      taosWUnLockLatch(&gLocalMergeLock);
      return code;
    }
  } else {
    taosWLockLatch(&pHeader->lock);
    if (pHeader->scope != LOCAL_MERGE_DNODE_VNODE_TASKS || pHeader->reducerId != reducerId ||
        pHeader->expectedMembers != expectedMembers || pHeader->membershipVersion != version) {
      taosWUnLockLatch(&pHeader->lock);
      taosWUnLockLatch(&gLocalMergeLock);
      return TSDB_CODE_QRY_INVALID_INPUT;
    }
    if (pHeader->retryFenced || pHeader->state == LOCAL_MERGE_CANCELLED) {
      taosWUnLockLatch(&pHeader->lock);
      taosWUnLockLatch(&gLocalMergeLock);
      return TSDB_CODE_ACTION_IN_PROGRESS;
    }
    // The consumer can be created after every producer has completed.  It
    // needs one borrowed reference to read the already-published reducer
    // state, but producers still cannot register against a completed header.
    if (pHeader->state != LOCAL_MERGE_ACTIVE && pHeader->state != LOCAL_MERGE_COMPLETE) {
      taosWUnLockLatch(&pHeader->lock);
      taosWUnLockLatch(&gLocalMergeLock);
      return TSDB_CODE_QRY_TASK_STATUS_ERROR;
    }
    ++pHeader->refCount;
    taosWUnLockLatch(&pHeader->lock);
  }
  *ppHeader = pHeader;
  taosWUnLockLatch(&gLocalMergeLock);
  return TSDB_CODE_SUCCESS;
}

int32_t qRegisterLocalMergeMember(SLocalMergeHeader* pHeader, const SLocalMergeMemberIdentity* pIdentity) {
  SLocalMergeMemberIdentity normalized = {0};
  if (NULL == pHeader || TSDB_CODE_SUCCESS != localMergeValidateMemberIdentity(pHeader, pIdentity, &normalized)) {
    return TSDB_CODE_INVALID_PARA;
  }
  uint8_t key[LOCAL_MERGE_MEMBER_KEY_MAX_LEN] = {0};
  int32_t keyLen = 0;
  int32_t code = localMergeBuildMemberKey(&normalized, key, &keyLen);
  if (TSDB_CODE_SUCCESS != code) {
    return code;
  }
  taosWLockLatch(&pHeader->lock);
  if (pHeader->state != LOCAL_MERGE_ACTIVE || pHeader->registeredMembers >= pHeader->expectedMembers) {
    taosWUnLockLatch(&pHeader->lock);
    qError("%s invalid register state:%d, members:%d/%d", __func__, pHeader->state, pHeader->registeredMembers,
           pHeader->expectedMembers);
    return TSDB_CODE_QRY_INVALID_INPUT;
  }
  uint8_t* pState = taosHashGet(pHeader->pMembers, key, keyLen);
  if (NULL != pState && *pState != LOCAL_MERGE_MEMBER_EXPECTED) {
    taosWUnLockLatch(&pHeader->lock);
    qError("%s duplicate member registration, paraId:%d", __func__, normalized.paraId);
    return TSDB_CODE_QRY_INVALID_INPUT;
  }
  if (NULL == pState && pHeader->scope == LOCAL_MERGE_DNODE_VNODE_TASKS) {
    taosWUnLockLatch(&pHeader->lock);
    qError("%s member is absent from immutable contract", __func__);
    return TSDB_CODE_QRY_INVALID_INPUT;
  }
  uint8_t registered = LOCAL_MERGE_MEMBER_REGISTERED;
  if (NULL != pState) {
    *pState = registered;
  } else {
    code = taosHashPut(pHeader->pMembers, key, keyLen, &registered, sizeof(registered));
  }
  if (code != TSDB_CODE_SUCCESS) {
    taosWUnLockLatch(&pHeader->lock);
    qError("%s failed member registration, paraId:%d, code:%s", __func__, normalized.paraId, tstrerror(code));
    return code;
  }
  ++pHeader->registeredMembers;
  taosWUnLockLatch(&pHeader->lock);
  return TSDB_CODE_SUCCESS;
}

int32_t qCompleteLocalMergeMember(SLocalMergeHeader* pHeader, const SLocalMergeMemberIdentity* pIdentity) {
  SLocalMergeMemberIdentity normalized = {0};
  if (NULL == pHeader || TSDB_CODE_SUCCESS != localMergeValidateMemberIdentity(pHeader, pIdentity, &normalized)) {
    return TSDB_CODE_INVALID_PARA;
  }
  uint8_t key[LOCAL_MERGE_MEMBER_KEY_MAX_LEN] = {0};
  int32_t keyLen = 0;
  int32_t code = localMergeBuildMemberKey(&normalized, key, &keyLen);
  if (TSDB_CODE_SUCCESS != code) {
    return code;
  }
  taosWLockLatch(&pHeader->lock);
  if (pHeader->state != LOCAL_MERGE_ACTIVE || pHeader->completedMembers >= pHeader->expectedMembers ||
      (pHeader->scope == LOCAL_MERGE_TASK_PARAS && pHeader->registeredMembers != pHeader->expectedMembers)) {
    taosWUnLockLatch(&pHeader->lock);
    qError("%s invalid completion state:%d, members:%d/%d", __func__, pHeader->state, pHeader->completedMembers,
           pHeader->expectedMembers);
    return TSDB_CODE_QRY_INVALID_INPUT;
  }
  uint8_t* registered = taosHashGet(pHeader->pMembers, key, keyLen);
  if (registered == NULL || *registered != LOCAL_MERGE_MEMBER_REGISTERED) {
    taosWUnLockLatch(&pHeader->lock);
    qError("%s unknown or completed member, paraId:%d", __func__, normalized.paraId);
    return TSDB_CODE_QRY_INVALID_INPUT;
  }
  if (NULL != pHeader->fpReduceEnd) {
    code = pHeader->fpReduceEnd(pHeader->pReducerState, &normalized);
    if (TSDB_CODE_SUCCESS != code) {
      pHeader->state = LOCAL_MERGE_FAILED;
      pHeader->errCode = code;
      pHeader->errMember = normalized;
      taosWUnLockLatch(&pHeader->lock);
      qError("%s reducer end failed, code:%s", __func__, tstrerror(code));
      return code;
    }
  }
  *registered = LOCAL_MERGE_MEMBER_COMPLETED;
  if (++pHeader->completedMembers == pHeader->expectedMembers) {
    pHeader->state = LOCAL_MERGE_COMPLETE;
  }
  taosWUnLockLatch(&pHeader->lock);
  return TSDB_CODE_SUCCESS;
}

int32_t qFailLocalMerge(SLocalMergeHeader* pHeader, int32_t code) {
  if (pHeader == NULL || code == TSDB_CODE_SUCCESS) {
    qError("%s invalid parameter, header:%p, code:%d", __func__, pHeader, code);
    return TSDB_CODE_INVALID_PARA;
  }
  taosWLockLatch(&pHeader->lock);
  if (pHeader->state == LOCAL_MERGE_ACTIVE) {
    pHeader->state = LOCAL_MERGE_FAILED;
    pHeader->errCode = code;
  }
  taosWUnLockLatch(&pHeader->lock);
  return TSDB_CODE_SUCCESS;
}

int32_t qFailLocalMergeMember(SLocalMergeHeader* pHeader, const SLocalMergeMemberIdentity* pIdentity, int32_t code) {
  SLocalMergeMemberIdentity normalized = {0};
  if (NULL == pHeader || TSDB_CODE_SUCCESS == code ||
      TSDB_CODE_SUCCESS != localMergeValidateMemberIdentity(pHeader, pIdentity, &normalized)) {
    return TSDB_CODE_INVALID_PARA;
  }
  uint8_t key[LOCAL_MERGE_MEMBER_KEY_MAX_LEN] = {0};
  int32_t keyLen = 0;
  int32_t keyCode = localMergeBuildMemberKey(&normalized, key, &keyLen);
  if (TSDB_CODE_SUCCESS != keyCode) {
    return keyCode;
  }
  taosWLockLatch(&pHeader->lock);
  if (NULL == taosHashGet(pHeader->pMembers, key, keyLen)) {
    taosWUnLockLatch(&pHeader->lock);
    return TSDB_CODE_QRY_INVALID_INPUT;
  }
  if (pHeader->state == LOCAL_MERGE_ACTIVE) {
    pHeader->state = LOCAL_MERGE_FAILED;
    pHeader->errCode = code;
    pHeader->errMember = normalized;
  }
  taosWUnLockLatch(&pHeader->lock);
  return TSDB_CODE_SUCCESS;
}

int32_t qCancelLocalMerge(SLocalMergeHeader* pHeader) {
  if (pHeader == NULL) {
    qError("%s received NULL header", __func__);
    return TSDB_CODE_INVALID_PARA;
  }
  taosWLockLatch(&pHeader->lock);
  if (pHeader->state == LOCAL_MERGE_COMPLETE || pHeader->state == LOCAL_MERGE_FAILED ||
      pHeader->state == LOCAL_MERGE_CANCELLED) {
    taosWUnLockLatch(&pHeader->lock);
    return TSDB_CODE_SUCCESS;
  }
  pHeader->state = LOCAL_MERGE_CANCELLED;
  pHeader->errCode = TSDB_CODE_TSC_QUERY_CANCELLED;
  pHeader->cancelRequested = true;
  pHeader->retryFenced = pHeader->scope == LOCAL_MERGE_DNODE_VNODE_TASKS;
  taosWUnLockLatch(&pHeader->lock);
  return TSDB_CODE_SUCCESS;
}

void qReleaseLocalMergeState(SLocalMergeHeader* pHeader) {
  if (pHeader == NULL) {
    qError("%s received NULL header", __func__);
    return;
  }
  taosWLockLatch(&gLocalMergeLock);
  taosWLockLatch(&pHeader->lock);
  if (pHeader->refCount <= 0) {
    int32_t refCount = pHeader->refCount;
    taosWUnLockLatch(&pHeader->lock);
    taosWUnLockLatch(&gLocalMergeLock);
    qError("%s invalid reference count:%d", __func__, refCount);
    return;
  }
  bool remove = --pHeader->refCount == 0 &&
                (pHeader->state == LOCAL_MERGE_COMPLETE || pHeader->state == LOCAL_MERGE_FAILED ||
                 pHeader->state == LOCAL_MERGE_CANCELLED);
  taosWUnLockLatch(&pHeader->lock);
  if (remove) {
    uint8_t nodeKey[LOCAL_MERGE_NODE_KEY_LEN] = {0};
    localMergeBuildNodeKey(&pHeader->key, nodeKey);
    int32_t code = taosHashRemove(gLocalMergeRegistry, nodeKey, sizeof(nodeKey));
    if (code != TSDB_CODE_SUCCESS) {
      qError("%s failed to remove registry header, code:%s", __func__, tstrerror(code));
    }
  }
  taosWUnLockLatch(&gLocalMergeLock);
}

int32_t qCreateTaskParaLocalMerge(uint64_t queryId, uint64_t clientId, int32_t functionId, int32_t memberCount,
                                  void** ppHandle) {
  if (ppHandle == NULL || functionId <= 0 || memberCount <= 0) return TSDB_CODE_INVALID_PARA;
  *ppHandle = NULL;
  SLocalMergeHeader* header = taosMemoryCalloc(1, sizeof(*header));
  if (NULL == header) return terrno;
  header->key = (SLocalMergeNodeKey){.queryId = queryId, .clientId = clientId, .functionId = functionId};
  header->scope = LOCAL_MERGE_TASK_PARAS;
  header->functionId = functionId;
  header->state = LOCAL_MERGE_ACTIVE;
  header->expectedMembers = memberCount;
  header->refCount = 1;
  header->membershipVersion = 1;
  header->pMembers = taosHashInit(memberCount, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), false,
                                  HASH_ENTRY_LOCK);
  if (NULL == header->pMembers) {
    taosMemoryFree(header);
    return terrno;
  }
  int32_t code = localMergeInitReducerSync(header);
  if (TSDB_CODE_SUCCESS != code) {
    localMergeDestroyHeader(header);
    taosMemoryFree(header);
    return code;
  }
  for (int32_t i = 0; i < memberCount; ++i) {
    SLocalMergeMemberIdentity identity = {.isTaskPara = true, .paraId = i};
    code = qRegisterLocalMergeMember(header, &identity);
    if (code != TSDB_CODE_SUCCESS) {
      (void)qCancelLocalMerge(header);
      localMergeDestroyHeader(header);
      taosMemoryFree(header);
      return code;
    }
  }
  *ppHandle = header;
  return TSDB_CODE_SUCCESS;
}

int32_t qCancelTaskParaLocalMerge(void* handle) {
  return qCancelLocalMerge((SLocalMergeHeader*)handle);
}

int32_t qCompleteTaskParaLocalMerge(void* handle, int32_t paraId) {
  SLocalMergeMemberIdentity identity = {.isTaskPara = true, .paraId = paraId};
  return qCompleteLocalMergeMember((SLocalMergeHeader*)handle, &identity);
}

void qFailTaskParaLocalMerge(void* handle, int32_t paraId, int32_t code) {
  if (NULL != handle && TSDB_CODE_SUCCESS != code) {
    SLocalMergeMemberIdentity identity = {.isTaskPara = true, .paraId = paraId};
    (void)qFailLocalMergeMember((SLocalMergeHeader*)handle, &identity, code);
  }
}

void qReleaseTaskParaLocalMerge(void* handle, bool cancel) {
  SLocalMergeHeader* header = handle;
  if (header == NULL) return;
  if (cancel) (void)qCancelLocalMerge(header);
  localMergeDestroyHeader(header);
  taosMemoryFree(header);
}

int32_t qAcquireNodeLocalMergeState(const SLocalMergeRuntimeContract* pContract, int32_t reducerId, void** ppHandle) {
  if (NULL == ppHandle) return TSDB_CODE_INVALID_PARA;
  *ppHandle = NULL;
  SLocalMergeHeader* pHeader = NULL;
  int32_t code = qGetNodeLocalMergeStateByContract(pContract, reducerId, &pHeader);
  if (TSDB_CODE_SUCCESS == code) *ppHandle = pHeader;
  return code;
}

int32_t qCancelNodeLocalMergeState(void* handle) { return qCancelLocalMerge((SLocalMergeHeader*)handle); }

int32_t qRegisterNodeLocalMergeProducer(void* handle, const SLocalMergeMemberIdentity* pIdentity) {
  return qRegisterLocalMergeMember((SLocalMergeHeader*)handle, pIdentity);
}

int32_t qCompleteNodeLocalMergeProducer(void* handle, const SLocalMergeMemberIdentity* pIdentity) {
  return qCompleteLocalMergeMember((SLocalMergeHeader*)handle, pIdentity);
}

void qFailNodeLocalMergeProducer(void* handle, const SLocalMergeMemberIdentity* pIdentity, int32_t code) {
  if (NULL != handle && NULL != pIdentity && TSDB_CODE_SUCCESS != code) {
    (void)qFailLocalMergeMember((SLocalMergeHeader*)handle, pIdentity, code);
  }
}

void qReleaseNodeLocalMergeState(void* handle, bool cancel) {
  SLocalMergeHeader* pHeader = handle;
  if (NULL == pHeader) return;
  if (cancel) (void)qCancelLocalMerge(pHeader);
  qReleaseLocalMergeState(pHeader);
}

int32_t qInitLocalMergeReducer(void* handle, const SLocalMergeReducerOps* pOps, const void* pParam, void** ppPayload) {
  SLocalMergeHeader* pHeader = handle;
  if (NULL == pHeader || NULL == pOps || NULL == ppPayload || pOps->reducerId <= LOCAL_MERGE_REDUCER_NONE ||
      NULL == pOps->fpCreateState || NULL == pOps->fpFreeState) {
    return TSDB_CODE_INVALID_PARA;
  }
  *ppPayload = NULL;

  if (!pHeader->reducerInitSyncInitialized) {
    return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  }
  int32_t lockCode = taosThreadMutexLock(&pHeader->reducerInitMutex);
  if (TSDB_CODE_SUCCESS != lockCode) {
    return TAOS_SYSTEM_ERROR(lockCode);
  }
  while (pHeader->reducerInitializing) {
    lockCode = taosThreadCondWait(&pHeader->reducerInitCond, &pHeader->reducerInitMutex);
    if (TSDB_CODE_SUCCESS != lockCode) {
      (void)taosThreadMutexUnlock(&pHeader->reducerInitMutex);
      return TAOS_SYSTEM_ERROR(lockCode);
    }
  }

  taosWLockLatch(&pHeader->lock);
  if (pHeader->state != LOCAL_MERGE_ACTIVE && pHeader->state != LOCAL_MERGE_COMPLETE) {
    taosWUnLockLatch(&pHeader->lock);
    (void)taosThreadMutexUnlock(&pHeader->reducerInitMutex);
    return TSDB_CODE_QRY_INVALID_INPUT;
  }
  if (pHeader->reducerId == LOCAL_MERGE_REDUCER_NONE) {
    pHeader->reducerId = pOps->reducerId;
  }
  if (pHeader->reducerId != pOps->reducerId) {
    taosWUnLockLatch(&pHeader->lock);
    (void)taosThreadMutexUnlock(&pHeader->reducerInitMutex);
    return TSDB_CODE_QRY_INVALID_INPUT;
  }
  if (NULL != pHeader->pReducerState) {
    bool compatible = pHeader->fpReducePut == pOps->fpReducePut && pHeader->fpReduceEnd == pOps->fpReduceEnd &&
                      pHeader->fpFreeState == pOps->fpFreeState;
    if (compatible) {
      *ppPayload = pHeader->pReducerState;
    }
    taosWUnLockLatch(&pHeader->lock);
    (void)taosThreadMutexUnlock(&pHeader->reducerInitMutex);
    return compatible ? TSDB_CODE_SUCCESS : TSDB_CODE_QRY_INVALID_INPUT;
  }
  if (pHeader->state != LOCAL_MERGE_ACTIVE) {
    taosWUnLockLatch(&pHeader->lock);
    (void)taosThreadMutexUnlock(&pHeader->reducerInitMutex);
    return TSDB_CODE_QRY_TASK_STATUS_ERROR;
  }
  pHeader->reducerInitializing = true;
  taosWUnLockLatch(&pHeader->lock);
  (void)taosThreadMutexUnlock(&pHeader->reducerInitMutex);

  void* pState = NULL;
  int32_t code = pOps->fpCreateState(pParam, &pState);
  if (TSDB_CODE_SUCCESS == code && NULL == pState) {
    code = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  }
  lockCode = taosThreadMutexLock(&pHeader->reducerInitMutex);
  if (TSDB_CODE_SUCCESS != lockCode) {
    if (NULL != pState) {
      pOps->fpFreeState(pState);
    }
    return TAOS_SYSTEM_ERROR(lockCode);
  }
  taosWLockLatch(&pHeader->lock);
  pHeader->reducerInitializing = false;
  int32_t resultCode = code;
  if (TSDB_CODE_SUCCESS == resultCode && pHeader->state == LOCAL_MERGE_ACTIVE && NULL == pHeader->pReducerState) {
    pHeader->pReducerState = pState;
    pHeader->fpReducePut = pOps->fpReducePut;
    pHeader->fpReduceEnd = pOps->fpReduceEnd;
    pHeader->fpFreeState = pOps->fpFreeState;
    *ppPayload = pState;
    pState = NULL;
  } else if (TSDB_CODE_SUCCESS == resultCode) {
    resultCode = pHeader->state == LOCAL_MERGE_CANCELLED ? TSDB_CODE_QRY_TASK_CANCELLED
                                                           : TSDB_CODE_ACTION_IN_PROGRESS;
  }
  taosWUnLockLatch(&pHeader->lock);
  (void)taosThreadCondBroadcast(&pHeader->reducerInitCond);
  (void)taosThreadMutexUnlock(&pHeader->reducerInitMutex);
  if (NULL != pState) {
    pOps->fpFreeState(pState);
  }
  if (TSDB_CODE_SUCCESS != resultCode) {
    qError("%s failed to create reducer state, reducerId:%d, code:%s", __func__, pOps->reducerId,
           tstrerror(resultCode));
  }
  return resultCode;
}

int32_t qPutLocalMergeData(void* handle, const SLocalMergeMemberIdentity* pIdentity, const void* pInput) {
  SLocalMergeHeader* pHeader = handle;
  SLocalMergeMemberIdentity normalized = {0};
  if (NULL == pHeader || NULL == pInput ||
      TSDB_CODE_SUCCESS != localMergeValidateMemberIdentity(pHeader, pIdentity, &normalized)) {
    return TSDB_CODE_INVALID_PARA;
  }

  uint8_t key[LOCAL_MERGE_MEMBER_KEY_MAX_LEN] = {0};
  int32_t keyLen = 0;
  int32_t code = localMergeBuildMemberKey(&normalized, key, &keyLen);
  if (TSDB_CODE_SUCCESS != code) {
    return code;
  }
  taosWLockLatch(&pHeader->lock);
  uint8_t* pState = taosHashGet(pHeader->pMembers, key, keyLen);
  if (pHeader->state != LOCAL_MERGE_ACTIVE || NULL == pState || *pState != LOCAL_MERGE_MEMBER_REGISTERED ||
      NULL == pHeader->pReducerState || NULL == pHeader->fpReducePut) {
    int32_t stateCode = pHeader->state == LOCAL_MERGE_CANCELLED ? TSDB_CODE_QRY_TASK_CANCELLED
                                                                  : TSDB_CODE_QRY_INVALID_INPUT;
    taosWUnLockLatch(&pHeader->lock);
    return stateCode;
  }
  code = pHeader->fpReducePut(pHeader->pReducerState, &normalized, pInput);
  if (TSDB_CODE_SUCCESS != code) {
    pHeader->state = LOCAL_MERGE_FAILED;
    pHeader->errCode = code;
    pHeader->errMember = normalized;
    qError("%s reducer put failed, code:%s", __func__, tstrerror(code));
  }
  taosWUnLockLatch(&pHeader->lock);
  return code;
}

int32_t qReadLocalMergeResult(void* handle, const void** ppPayload) {
  SLocalMergeHeader* pHeader = handle;
  if (NULL == pHeader || NULL == ppPayload) {
    return TSDB_CODE_INVALID_PARA;
  }
  *ppPayload = NULL;
  taosRLockLatch(&pHeader->lock);
  int32_t code = TSDB_CODE_SUCCESS;
  if (pHeader->state == LOCAL_MERGE_ACTIVE) {
    code = TSDB_CODE_ACTION_IN_PROGRESS;
  } else if (pHeader->state == LOCAL_MERGE_FAILED) {
    code = pHeader->errCode;
  } else if (pHeader->state == LOCAL_MERGE_CANCELLED) {
    code = TSDB_CODE_QRY_TASK_CANCELLED;
  } else if (pHeader->completedMembers != pHeader->expectedMembers || NULL == pHeader->pReducerState) {
    code = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  } else {
    *ppPayload = pHeader->pReducerState;
  }
  taosRUnLockLatch(&pHeader->lock);
  return code;
}

int32_t qFenceNodeLocalMergeState(const SLocalMergeRuntimeContract* pContract, bool* pReleased) {
  if (NULL == pContract || NULL == pReleased || NULL == pContract->pProducerIds ||
      pContract->registryKey.functionId <= 0) {
    return TSDB_CODE_INVALID_PARA;
  }
  *pReleased = false;

  uint64_t version = 0;
  int32_t code = qBuildLocalMergeMembershipVersion(pContract->pProducerIds, &version);
  if (TSDB_CODE_SUCCESS != code || version != pContract->membershipVersion) {
    qError("%s invalid local-merge contract, code:%s, version:%" PRIu64 ", expected:%" PRIu64, __func__,
           tstrerror(code), version, pContract->membershipVersion);
    return TSDB_CODE_SUCCESS == code ? TSDB_CODE_QRY_INVALID_INPUT : code;
  }

  int32_t expectedMembers = (int32_t)taosArrayGetSize(pContract->pProducerIds);
  if (expectedMembers <= 0) {
    return TSDB_CODE_QRY_INVALID_INPUT;
  }
  for (int32_t i = 0; i < expectedMembers; ++i) {
    SLocalMergeProducerIdentity* pProducer = taosArrayGet(pContract->pProducerIds, i);
    if (NULL == pProducer || pProducer->queryId != pContract->registryKey.queryId ||
        pProducer->clientId != pContract->registryKey.clientId) {
      qError("%s producer does not match local-merge registry key, index:%d", __func__, i);
      return TSDB_CODE_QRY_INVALID_INPUT;
    }
  }

  if (NULL == gLocalMergeRegistry) {
    *pReleased = true;
    return TSDB_CODE_SUCCESS;
  }

  uint8_t nodeKey[LOCAL_MERGE_NODE_KEY_LEN] = {0};
  localMergeBuildNodeKey(&pContract->registryKey, nodeKey);
  taosWLockLatch(&gLocalMergeLock);
  SLocalMergeHeader* pHeader = taosHashGet(gLocalMergeRegistry, nodeKey, sizeof(nodeKey));
  if (NULL == pHeader) {
    taosWUnLockLatch(&gLocalMergeLock);
    *pReleased = true;
    return TSDB_CODE_SUCCESS;
  }

  taosWLockLatch(&pHeader->lock);
  if (pHeader->scope != LOCAL_MERGE_DNODE_VNODE_TASKS || pHeader->expectedMembers != expectedMembers ||
      pHeader->membershipVersion != version) {
    taosWUnLockLatch(&pHeader->lock);
    taosWUnLockLatch(&gLocalMergeLock);
    qError("%s contract does not match active node local-merge header, queryId:%" PRIu64 ", functionId:%d",
           __func__, pContract->registryKey.queryId, pContract->registryKey.functionId);
    return TSDB_CODE_QRY_INVALID_INPUT;
  }

  pHeader->state = LOCAL_MERGE_CANCELLED;
  pHeader->errCode = TSDB_CODE_TSC_QUERY_CANCELLED;
  pHeader->cancelRequested = true;
  pHeader->retryFenced = true;
  if (pHeader->refCount > 0) {
    taosWUnLockLatch(&pHeader->lock);
    taosWUnLockLatch(&gLocalMergeLock);
    return TSDB_CODE_ACTION_IN_PROGRESS;
  }

  taosWUnLockLatch(&pHeader->lock);
  code = taosHashRemove(gLocalMergeRegistry, nodeKey, sizeof(nodeKey));
  taosWUnLockLatch(&gLocalMergeLock);
  if (TSDB_CODE_SUCCESS != code) {
    qError("%s failed to remove released node local-merge header, code:%s", __func__, tstrerror(code));
    return code;
  }
  *pReleased = true;
  return TSDB_CODE_SUCCESS;
}
