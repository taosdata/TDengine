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
#include "syncRaftStore.h"
#include "syncUtil.h"
#include "tencrypt.h"
#include "tjson.h"

int32_t raftStoreReadFile(SSyncNode *pNode);
int32_t raftStoreWriteFile(SSyncNode *pNode);

static int32_t raftStoreDecode(const SJson *pJson, SRaftStore *pStore) {
  int32_t code = 0;

  tjsonGetNumberValue(pJson, "current_term", pStore->currentTerm, code);
  if (code < 0) TAOS_RETURN(TSDB_CODE_FAILED);
  tjsonGetNumberValue(pJson, "vote_for_addr", pStore->voteFor.addr, code);
  if (code < 0) TAOS_RETURN(TSDB_CODE_FAILED);
  tjsonGetInt32ValueFromDouble(pJson, "vote_for_vgid", pStore->voteFor.vgId, code);
  if (code < 0) TAOS_RETURN(TSDB_CODE_FAILED);

  TAOS_RETURN(TSDB_CODE_SUCCESS);
}

int32_t raftStoreReadFile(SSyncNode *pNode) {
  int32_t     code = -1, lino = 0;
  char       *pData = NULL;
  SJson      *pJson = NULL;
  const char *file = pNode->raftStorePath;
  SRaftStore *pStore = &pNode->raftStore;

  if (taosStatFile(file, NULL, NULL, NULL) < 0) {
    sInfo("vgId:%d, raft store file:%s does not exist, use the default value", pNode->vgId, file);
    pStore->currentTerm = 0;
    pStore->voteFor.addr = 0;
    pStore->voteFor.vgId = 0;
    return raftStoreWriteFile(pNode);
  }

  // Use taosReadCfgFile for automatic decryption support (returns null-terminated string)
  int32_t dataLen = 0;
  code = taosReadCfgFile(file, &pData, &dataLen);
  if (code != 0) {
    sError("vgId:%d, failed to read raft store file:%s since %s", pNode->vgId, file, terrstr());
    TAOS_CHECK_GOTO(code, &lino, _OVER);
  }

  pJson = tjsonParse(pData);
  if (pJson == NULL) {
    TAOS_CHECK_GOTO(TSDB_CODE_INVALID_JSON_FORMAT, &lino, _OVER);
  }

  if (raftStoreDecode(pJson, pStore) < 0) {
    TAOS_CHECK_GOTO(TSDB_CODE_INVALID_JSON_FORMAT, &lino, _OVER);
  }

  code = 0;
  sInfo("vgId:%d, successfully read raft store file %s", pNode->vgId, file);

_OVER:
  if (pData != NULL) taosMemoryFree(pData);
  if (pJson != NULL) cJSON_Delete(pJson);

  if (code != 0) {
    sError("vgId:%d, failed to read raft store file:%s since %s", pNode->vgId, file, terrstr());
  }

  TAOS_RETURN(code);
}

static int32_t raftStoreEncode(SJson *pJson, SRaftStore *pStore) {
  if (tjsonAddIntegerToObject(pJson, "current_term", pStore->currentTerm) < 0) TAOS_RETURN(TSDB_CODE_FAILED);
  if (tjsonAddIntegerToObject(pJson, "vote_for_addr", pStore->voteFor.addr) < 0) TAOS_RETURN(TSDB_CODE_FAILED);
  if (tjsonAddDoubleToObject(pJson, "vote_for_vgid", pStore->voteFor.vgId) < 0) TAOS_RETURN(TSDB_CODE_FAILED);

  TAOS_RETURN(TSDB_CODE_SUCCESS);
}

int32_t raftStoreWriteFile(SSyncNode *pNode) {
  int32_t     code = -1, lino = 0;
  char       *buffer = NULL;
  SJson      *pJson = NULL;
  const char *realfile = pNode->raftStorePath;
  SRaftStore *pStore = &pNode->raftStore;

  pJson = tjsonCreateObject();
  if (pJson == NULL) TAOS_CHECK_GOTO(terrno, &lino, _OVER);
  if (raftStoreEncode(pJson, pStore) != 0) TAOS_CHECK_GOTO(TSDB_CODE_OUT_OF_MEMORY, &lino, _OVER);

  buffer = tjsonToString(pJson);
  if (buffer == NULL) TAOS_CHECK_GOTO(terrno, &lino, _OVER);

  int32_t len = strlen(buffer);
  
  // Use encrypted write if tsCfgKey is enabled
  code = taosWriteCfgFile(realfile, buffer, len);
  if (code != 0) {
    lino = __LINE__;
    TAOS_CHECK_GOTO(code, &lino, _OVER);
  }

  code = 0;
  sInfo("vgId:%d, succeed to write raft store file:%s, term:%" PRId64, pNode->vgId, realfile, pStore->currentTerm);

_OVER:
  if (pJson != NULL) tjsonDelete(pJson);
  if (buffer != NULL) taosMemoryFree(buffer);

  if (code != 0) {
    sError("vgId:%d, failed to write raft store file:%s since %s", pNode->vgId, realfile, terrstr());
  }
  return code;
}

int32_t raftStoreOpen(SSyncNode *pNode) {
  (void)taosThreadMutexInit(&pNode->raftStore.mutex, NULL);
  int32_t code = raftStoreReadFile(pNode);
  if (code != 0) {
    // The store file may be missing or corrupt; log it, but still publish the in-memory
    // term so lock-free readers never see an uninitialized cached value.
    sError("vgId:%d, failed to read raft store since %s, currentTerm:%" PRId64, pNode->vgId, tstrerror(code),
           pNode->raftStore.currentTerm);
  }

  // Initialize the lock-free snapshot after loading on-disk state and before any sync
  // timer (in particular the peer heartbeat timer) can start reading it.
  atomic_store_64(&pNode->raftStore.cachedTerm, pNode->raftStore.currentTerm);
  sInfo("vgId:%d, raft store opened, currentTerm:%" PRId64 ", cachedTerm initialized", pNode->vgId,
        pNode->raftStore.currentTerm);
  return code;
}

void raftStoreClose(SSyncNode *pNode) { (void)taosThreadMutexDestroy(&pNode->raftStore.mutex); }

bool raftStoreHasVoted(SSyncNode *pNode) {
  (void)taosThreadMutexLock(&pNode->raftStore.mutex);
  bool b = syncUtilEmptyId(&pNode->raftStore.voteFor);
  (void)taosThreadMutexUnlock(&pNode->raftStore.mutex);
  return (!b);
}

void raftStoreVote(SSyncNode *pNode, SRaftId *pRaftId) {
  int32_t code = 0;
  SRaftId voteForCopy;
  int32_t vgId;

  (void)taosThreadMutexLock(&pNode->raftStore.mutex);
  pNode->raftStore.voteFor = *pRaftId;
  voteForCopy = *pRaftId;
  vgId = pNode->vgId;
  code = raftStoreWriteFile(pNode);
  (void)taosThreadMutexUnlock(&pNode->raftStore.mutex);
  if (code == 0) {
    sInfo("vgId:%d, succeed to store vote, voteFor:0x%" PRIx64, vgId, voteForCopy.addr);
  } else {
    sError("vgId:%d, failed to store vote since %s", vgId, tstrerror(code));
  }
}

void raftStoreClearVote(SSyncNode *pNode) {
  int32_t code = 0;
  int32_t vgId;

  (void)taosThreadMutexLock(&pNode->raftStore.mutex);
  pNode->raftStore.voteFor = EMPTY_RAFT_ID;
  vgId = pNode->vgId;
  code = raftStoreWriteFile(pNode);
  (void)taosThreadMutexUnlock(&pNode->raftStore.mutex);
  if (code == 0) {
    sInfo("vgId:%d, succeed to clear vote", vgId);
  } else {
    sError("vgId:%d, failed to clear vote since %s", vgId, tstrerror(code));
  }
}

void raftStoreNextTerm(SSyncNode *pNode) {
  (void)taosThreadMutexLock(&pNode->raftStore.mutex);
  SyncTerm oldTerm = pNode->raftStore.currentTerm;
  pNode->raftStore.currentTerm++;
  // Refresh the snapshot inside the store mutex. Readers of the heartbeat term can then
  // never observe a value older than the authoritative in-memory term.
  atomic_store_64(&pNode->raftStore.cachedTerm, pNode->raftStore.currentTerm);
  sDebug("vgId:%d, raft store term advanced, oldTerm:%" PRId64 ", newTerm:%" PRId64, pNode->vgId, oldTerm,
         pNode->raftStore.currentTerm);
  int32_t code = 0;
  if ((code = raftStoreWriteFile(pNode)) != 0) {
    sError("vgId:%d, failed to write raft store file since %s", pNode->vgId, tstrerror(code));
  }
  (void)taosThreadMutexUnlock(&pNode->raftStore.mutex);
}

void raftStoreSetTerm(SSyncNode *pNode, SyncTerm term) {
  (void)taosThreadMutexLock(&pNode->raftStore.mutex);
  if (pNode->raftStore.currentTerm < term) {
    SyncTerm oldTerm = pNode->raftStore.currentTerm;
    pNode->raftStore.currentTerm = term;
    // Keep the lock-free snapshot in step with currentTerm under the same mutex.
    atomic_store_64(&pNode->raftStore.cachedTerm, pNode->raftStore.currentTerm);
    sDebug("vgId:%d, raft store term updated, oldTerm:%" PRId64 ", newTerm:%" PRId64, pNode->vgId, oldTerm, term);
    int32_t code = 0;
    if ((code = raftStoreWriteFile(pNode)) != 0) {
      sError("vgId:%d, failed to write raft store file since %s", pNode->vgId, tstrerror(code));
    }
  }
  (void)taosThreadMutexUnlock(&pNode->raftStore.mutex);
}

SyncTerm raftStoreGetTerm(SSyncNode *pNode) {
  (void)taosThreadMutexLock(&pNode->raftStore.mutex);
  SyncTerm term = pNode->raftStore.currentTerm;
  (void)taosThreadMutexUnlock(&pNode->raftStore.mutex);
  return term;
}

SyncTerm raftStoreTryGetTerm(SSyncNode *pNode) {
  SyncTerm term = 0;
  if (taosThreadMutexTryLock(&pNode->raftStore.mutex) == 0) {
    term = pNode->raftStore.currentTerm;
    (void)taosThreadMutexUnlock(&pNode->raftStore.mutex);
  }

  return term;
}

SyncTerm raftStoreGetTermFast(SSyncNode *pNode) {
  // Lock-free read for hot paths such as peer heartbeat construction. The cached term is
  // written only under the raftStore mutex, so this never blocks on a slow raft-store
  // file write. Unlike raftStoreTryGetTerm, lock contention can never yield a bogus 0.
  SyncTerm term = atomic_load_64(&pNode->raftStore.cachedTerm);
  if (term <= 0) {
    // A non-positive value means no valid term has been published yet; make it visible
    // instead of silently putting term 0 on the wire.
    sDebug("vgId:%d, raft store lock-free term read returned non-positive value:%" PRId64, pNode->vgId, term);
  }
  return term;
}
