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

#include <stdbool.h>
#include <stdint.h>
#include <taos.h>
#include <tdef.h>
#include "executor.h"
#include "meta.h"
#include "nodes.h"
#include "osMemPool.h"
#include "osMemory.h"
#include "osSemaphore.h"
#include "osString.h"
#include "osThread.h"
#include "query.h"
#include "scalar.h"
#include "stream.h"
#include "streamReader.h"
#include "taosdef.h"
#include "taoserror.h"
#include "tarray.h"
#include "tcommon.h"
#include "tcompare.h"
#include "tconv.h"
#include "tdatablock.h"
#include "tdb.h"
#include "tdef.h"
#include "tencode.h"
#include "tglobal.h"
#include "thash.h"
#include "tlist.h"
#include "tlockfree.h"
#include "tmsg.h"
#include "tsimplehash.h"
#include "ttime.h"
#include "ttypes.h"
#include "vnd.h"
#include "vnode.h"
#include "vnodeInt.h"
#include "vnodeStreamVTable.h"

int32_t cacheTag(SVnode* pVnode, SHashObj* metaCache, SExprInfo* pExprInfo, int32_t numOfExpr, SStorageAPI* api,
                 uint64_t uid, col_id_t colId, SRWLatch* lock);
static int32_t cacheTagAtVersion(SVnode* pVnode, SHashObj* metaCache, SExprInfo* pExprInfo, int32_t numOfExpr,
                                 SStorageAPI* api, uint64_t uid, int64_t version, col_id_t colId, SRWLatch* lock);

extern int64_t tsMaxKeyByPrecision[];
extern int     metaGetTableSzNameByUid(void *meta, uint64_t uid, char *tbName);

static SColumnNode* getRollupTagCol(const SStreamTriggerReaderInfo* pInfo) {
  SNode* pNode = nodesListGetNode(pInfo->pRollupTagCols, 0);
  return (pNode != NULL && nodeType(pNode) == QUERY_NODE_COLUMN) ? (SColumnNode*)pNode : NULL;
}

typedef struct {
  int32_t off;
  int32_t len;
} SRollupSegmentRef;

typedef struct {
  const char* input;
  SArray*     segments;
} SRollupPath;

static int32_t streamRollupErrno(void) { return terrno == 0 ? TSDB_CODE_OUT_OF_MEMORY : terrno; }

static int32_t streamRollupSkipped(bool* pSkipped) {
  if (pSkipped != NULL) {
    *pSkipped = true;
  }
  return TSDB_CODE_SUCCESS;
}

static bool isIllegalSegmentByte(char c) {
  unsigned char uc = (unsigned char)c;
  return uc < 0x20;
}

static bool isSegmentEdgeBlank(char c) { return c == ' ' || c == '\t'; }

static void destroyRollupPath(SRollupPath* p) {
  if (p == NULL) {
    return;
  }

  taosArrayDestroy(p->segments);
  p->segments = NULL;
  p->input = NULL;
}

static int32_t parseRollupPath(const char* tagValue, int32_t tagLen, SRollupPath* pOut, bool* pSkipped) {
  if (pOut == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }

  pOut->input = NULL;
  pOut->segments = NULL;
  if (pSkipped != NULL) {
    *pSkipped = false;
  }

  if (tagValue == NULL || tagLen == 0) {
    return streamRollupSkipped(pSkipped);
  }

  if (tagLen < 0 || tagValue[0] == '.' || tagValue[tagLen - 1] == '.') {
    return TSDB_CODE_STREAM_ROLLUP_ILLEGAL_PATH;
  }

  pOut->segments = taosArrayInit(4, sizeof(SRollupSegmentRef));
  if (pOut->segments == NULL) {
    return streamRollupErrno();
  }

  int32_t segStart = 0;
  for (int32_t i = 0; i <= tagLen; ++i) {
    if (i < tagLen && tagValue[i] != '.') {
      if (isIllegalSegmentByte(tagValue[i])) {
        destroyRollupPath(pOut);
        return TSDB_CODE_STREAM_ROLLUP_ILLEGAL_PATH;
      }
      continue;
    }

    int32_t segLen = i - segStart;
    if (segLen <= 0 || isSegmentEdgeBlank(tagValue[segStart]) || isSegmentEdgeBlank(tagValue[i - 1])) {
      destroyRollupPath(pOut);
      return TSDB_CODE_STREAM_ROLLUP_ILLEGAL_PATH;
    }

    SRollupSegmentRef ref = {.off = segStart, .len = segLen};
    if (taosArrayPush(pOut->segments, &ref) == NULL) {
      int32_t code = streamRollupErrno();
      destroyRollupPath(pOut);
      return code;
    }

    segStart = i + 1;
  }

  pOut->input = tagValue;
  return TSDB_CODE_SUCCESS;
}

static int32_t buildRollupPrefixes(const SRollupPath* p, SArray** ppPrefixes) {
  if (ppPrefixes == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }

  *ppPrefixes = NULL;

  if (p == NULL || p->input == NULL || p->segments == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }

  int32_t numOfSegments = (int32_t)taosArrayGetSize(p->segments);
  SArray* prefixes = taosArrayInit(numOfSegments, sizeof(char*));
  if (prefixes == NULL) {
    return streamRollupErrno();
  }

  int32_t totalLen = 0;
  for (int32_t i = 0; i < numOfSegments; ++i) {
    SRollupSegmentRef* ref = taosArrayGet(p->segments, i);
    totalLen += ref->len + (i == 0 ? 0 : 1);

    char* prefix = taosMemoryMalloc(totalLen + 1);
    if (prefix == NULL) {
      taosArrayDestroyP(prefixes, NULL);
      return streamRollupErrno();
    }

    int32_t pos = 0;
    for (int32_t j = 0; j <= i; ++j) {
      SRollupSegmentRef* part = taosArrayGet(p->segments, j);
      if (j > 0) {
        prefix[pos++] = '.';
      }
      memcpy(prefix + pos, p->input + part->off, part->len);
      pos += part->len;
    }
    prefix[pos] = '\0';

    if (taosArrayPush(prefixes, &prefix) == NULL) {
      int32_t code = streamRollupErrno();
      taosMemoryFree(prefix);
      taosArrayDestroyP(prefixes, NULL);
      return code;
    }
  }

  *ppPrefixes = prefixes;
  return TSDB_CODE_SUCCESS;
}

static uint64_t computeRollupGid(uint64_t suid, const char* path) {
  if (path == NULL) {
    return 0;
  }

  int32_t pathLen = (int32_t)strlen(path);
  int32_t keyLen = (int32_t)sizeof(suid) + pathLen;
  char    stackBuf[256] = {0};
  char*   keyBuf = stackBuf;

  if (keyLen > (int32_t)sizeof(stackBuf)) {
    keyBuf = taosMemoryMalloc(keyLen);
    if (keyBuf == NULL) {
      return 0;
    }
  }

  memcpy(keyBuf, &suid, sizeof(suid));
  memcpy(keyBuf + sizeof(suid), path, pathLen);

  _hash_fn_t hashFn = taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY);
  uint64_t   gid = hashFn(keyBuf, keyLen);
  if (gid == 0) {
    gid = 1;
  }

  if (keyBuf != stackBuf) {
    taosMemoryFree(keyBuf);
  }
  return gid;
}

#define BUILD_OPTION(options, _suid, _ver, _order, startTime, endTime, _schemas, _isSchema, _pSlotList)      \
  SStreamOptions                       options = {.suid = _suid,                                                   \
                                                  .ver = _ver,                                                     \
                                                  .order = _order,                                                 \
                                                  .twindows = {.skey = startTime, .ekey = endTime},                \
                                                  .schemas = _schemas,                                             \
                                                  .isSchema = _isSchema,                                           \
                                                  .pSlotList = _pSlotList};

typedef struct WalMetaResult {
  uint64_t    id;
  int64_t     skey;
  int64_t     ekey;
} WalMetaResult;

// Most WAL records match zero or one group. Promote to a hash on the second distinct group.
typedef struct SWalMetaGroups {
  WalMetaResult first;
  bool          hasFirst;
  bool          dataScan;
  SSHashObj*    byId;  // Borrowed from the thread cache only for multi-group records.
} SWalMetaGroups;

/*
 * Reusable per-thread hashes for the WAL submit-data group ids.
 *
 * Only records with multiple groups need a hash. When
 * thousands of readers catch up at the same time, allocating the bucket array
 * for each request dominates allocation churn and inflates the glibc arenas.
 * Keeping one hash per worker thread lets tSimpleHashClear() reuse the bucket
 * array. The hashes are released by a thread-local destructor so a clean
 * shutdown does not report them as leaks.
 */
typedef struct SWalGidHashCache {
  SSHashObj* meta;
  SSHashObj* data;
} SWalGidHashCache;

static TdThreadKey tsWalGidHashKey = 0;
static int8_t      tsWalGidHashKeyInited = 0;

static void stDestroyWalGidHashCache(void* p) {
  SWalGidHashCache* pCache = (SWalGidHashCache*)p;
  if (pCache == NULL) return;
  tSimpleHashCleanup(pCache->meta);
  tSimpleHashCleanup(pCache->data);
  pCache->meta = NULL;
  pCache->data = NULL;
  taosMemoryFree(pCache);
}

static SWalGidHashCache* stGetWalGidHashCache(void) {
  int8_t  old;
  int32_t nLoops = 0;
  while (1) {
    old = atomic_val_compare_exchange_8(&tsWalGidHashKeyInited, 0, 2);
    if (old != 2) break;
    if (++nLoops > 1000) {
      (void)sched_yield();
      nLoops = 0;
    }
  }
  if (old == 0) {
    if (taosThreadKeyCreate(&tsWalGidHashKey, stDestroyWalGidHashCache) != 0) {
      atomic_store_8(&tsWalGidHashKeyInited, 0);
      vError("failed to create WAL gid hash thread key since %s", tstrerror(TAOS_SYSTEM_ERROR(ERRNO)));
      return NULL;
    }
    atomic_store_8(&tsWalGidHashKeyInited, 1);
  }

  SWalGidHashCache* pCache = taosThreadGetSpecific(tsWalGidHashKey);
  if (pCache != NULL) return pCache;

  pCache = taosMemoryCalloc(1, sizeof(*pCache));
  if (pCache == NULL) return NULL;
  if (taosThreadSetSpecific(tsWalGidHashKey, pCache) != 0) {
    taosMemoryFree(pCache);
    vError("failed to set WAL gid hash thread value since %s", tstrerror(TAOS_SYSTEM_ERROR(ERRNO)));
    return NULL;
  }
  return pCache;
}

static SSHashObj* stAcquireGidHash(SSHashObj** ppHash) {
  if (NULL == ppHash) {
    return NULL;
  }
  if (NULL == *ppHash) {
    *ppHash = tSimpleHashInit(64, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT));
    return *ppHash;
  }
  // Both scan paths clear entries on exit, even if the next record never needs a hash.
  return *ppHash;
}

typedef struct SWalDataTarget {
  uint64_t    gid;
  STimeWindow window;
} SWalDataTarget;

typedef struct SWalDataSliceKey {
  int64_t  uid;
  uint64_t gid;
} SWalDataSliceKey;

static void setRollupIllegalPathInfo(SStreamTriggerReaderInfo* sStreamReaderInfo, uint64_t uid, const char* path,
                                     int32_t pathLen) {
  taosMemoryFreeClear(sStreamReaderInfo->extraErrMsg);

  char* sanitized = taosMemoryMalloc(pathLen + 1);
  if (sanitized == NULL) {
    return;
  }

  for (int32_t i = 0; i < pathLen; ++i) {
    unsigned char c = (unsigned char)path[i];
    sanitized[i] = (c < 0x20) ? '?' : path[i];
  }
  sanitized[pathLen] = '\0';

  int32_t len = snprintf(NULL, 0, "invalid tag value: uid=%" PRIu64 " tag='%s'", uid, sanitized);
  if (len < 0) {
    taosMemoryFree(sanitized);
    return;
  }

  char* msg = taosMemoryMalloc(len + 1);
  if (msg == NULL) {
    taosMemoryFree(sanitized);
    return;
  }
  (void)snprintf(msg, len + 1, "invalid tag value: uid=%" PRIu64 " tag='%s'", uid, sanitized);
  taosMemoryFree(sanitized);

  sStreamReaderInfo->extraErrMsg = msg;
}

static void buildExtraErrMsgRsp(SStreamTriggerReaderInfo* sStreamReaderInfo, void** pBuf, size_t* pSize) {
  if (*pBuf != NULL || sStreamReaderInfo == NULL || sStreamReaderInfo->extraErrMsg == NULL) {
    return;
  }

  int32_t len = strlen(sStreamReaderInfo->extraErrMsg) + 1;
  void*   buf = rpcMallocCont(len);
  if (buf == NULL) {
    return;
  }

  memcpy(buf, sStreamReaderInfo->extraErrMsg, len);
  *pBuf = buf;
  *pSize = len;
}

static int32_t buildWalDataRsp(SSTriggerWalNewRsp* resultRsp, bool cacheable, void** ppBuf, size_t* pSize) {
  int32_t encodedLen = tSerializeSStreamWalDataResponse(NULL, 0, resultRsp);
  if (encodedLen <= 0) {
    return encodedLen < 0 ? encodedLen : TSDB_CODE_INVALID_MSG;
  }

  void* buf = cacheable ? taosMemoryMalloc(encodedLen) : rpcMallocCont(encodedLen);
  if (buf == NULL) {
    return terrno != TSDB_CODE_SUCCESS ? terrno : TSDB_CODE_OUT_OF_MEMORY;
  }

  int32_t actualLen = tSerializeSStreamWalDataResponse(buf, encodedLen, resultRsp);
  if (actualLen != encodedLen) {
    if (cacheable) {
      taosMemoryFree(buf);
    } else {
      rpcFreeCont(buf);
    }
    return actualLen < 0 ? actualLen : TSDB_CODE_INVALID_MSG;
  }

  *ppBuf = buf;
  *pSize = (size_t)encodedLen;
  return TSDB_CODE_SUCCESS;
}

static void sendTriggerPullRsp(SRpcMsg* pMsg, SStreamTriggerReaderInfo* sStreamReaderInfo, void* buf, size_t size,
                               int32_t code, SStreamReaderResponseStats* pRspStats) {
  if (code == TSDB_CODE_STREAM_ROLLUP_ILLEGAL_PATH) {
    buildExtraErrMsgRsp(sStreamReaderInfo, &buf, &size);
  }
  if (size > (size_t)INT32_MAX || (buf == NULL && size != 0)) {
    stError("%s invalid response buffer, handle:%p, seqNum:%" PRId64 ", qId:%" PRId64
            ", pCont:%p, size:%" PRIzu ", code:%s",
            __func__, pMsg->info.handle, pMsg->info.seqNum, pMsg->info.qId, buf, size, tstrerror(code));
    rpcFreeCont(buf);
    buf = NULL;
    size = 0;
    if (code == TSDB_CODE_SUCCESS) {
      code = TSDB_CODE_OUT_OF_BUFFER;
    }
  }

  SRpcMsg rsp = {
      .msgType = TDMT_STREAM_TRIGGER_PULL_RSP, .info = pMsg->info, .pCont = buf, .contLen = size, .code = code};
  if (sStreamReaderInfo != NULL && sStreamReaderInfo->pTask != NULL && pRspStats != NULL) {
    taosRLockLatch(&sStreamReaderInfo->timeAlignScanLock);
    pRspStats->activeScanContexts =
        taosHashGetSize(sStreamReaderInfo->streamTaskMap) + taosHashGetSize(sStreamReaderInfo->pTimeAlignScans);
    taosRUnLockLatch(&sStreamReaderInfo->timeAlignScanLock);
    pRspStats->tableCount = qStreamGetTableListNum(sStreamReaderInfo);
    pRspStats->activeScanContextsValid = true;
    pRspStats->tableCountValid = true;
    int64_t nowMonoUs = streamTaskGetMonotonicUs();
    stReaderTaskRecordPullResult((SStreamReaderTask*)sStreamReaderInfo->pTask, pRspStats, code, nowMonoUs,
                                 taosGetTimestampMs());
  }
  tmsgSendRsp(&rsp);
}

// Caller must hold pReader->walMetaBlockLock.
static void clearWalMetaRspCache(SStreamTriggerReaderInfo* pReader) {
  taosMemoryFreeClear(pReader->walMetaRspCache);
  pReader->walMetaRspCacheLen = 0;
  pReader->walMetaRspCacheCode = TSDB_CODE_SUCCESS;
  pReader->walMetaRspCacheType = 0;
  pReader->walMetaRspCacheSessionId = 0;
  pReader->walMetaRspCacheRequestId = 0;
  pReader->walMetaRspCacheRound = 0;
}

static int32_t sendTimeAlignWalRsp(SRpcMsg* msg, SStreamTriggerReaderInfo* reader, const SSTriggerPullRequest* req,
                                   void* buf, size_t size, int32_t code, SStreamReaderResponseStats* stats);

static void discardIdleReaderWalMeta(SStreamTriggerReaderInfo* reader, const SSDataBlock* block, int32_t code);

static int32_t replayWalMetaRspCache(SRpcMsg* pMsg, SStreamTriggerReaderInfo* pReader,
                                     const SSTriggerPullRequest* pReq, uint64_t requestId,
                                     SStreamReaderResponseStats* pRspStats, bool* pReplayed) {
  *pReplayed = false;
  if (pReader->walMetaRspCache == NULL || requestId == 0 || pReader->walMetaRspCacheType != pReq->type ||
      pReader->walMetaRspCacheSessionId != pReq->sessionId || pReader->walMetaRspCacheRequestId != requestId ||
      pReader->walMetaRspCacheRound != pReq->timeAlignWalRound) {
    clearWalMetaRspCache(pReader);
    return TSDB_CODE_SUCCESS;
  }

  // Keep the vtable cache read lock across the terminal-error check and
  // response snapshot so concurrent commits cannot publish NEED_REDEPLOY
  // between those steps. Cache misses return above while only walMetaBlockLock
  // protects the response-cache fields.
  SStreamVTableInfoCache* pCache = pReader->vtbCache;
  if (pCache != NULL) taosRLockLatch(&pCache->lock);
  int32_t terminalError = (pCache != NULL && pCache->valid) ? pCache->terminalError : TSDB_CODE_SUCCESS;
  if (terminalError != TSDB_CODE_SUCCESS) {
    // discardIdleReaderWalMeta only reclaims on NO_DATA; terminal errors are
    // ineligible and Reader teardown frees metaBlock after task failure.
    clearWalMetaRspCache(pReader);
    if (pCache != NULL) taosRUnLockLatch(&pCache->lock);
    int32_t code = sendTimeAlignWalRsp(pMsg, pReader, pReq, NULL, 0, terminalError, pRspStats);
    *pReplayed = true;
    return code == TSDB_CODE_STREAM_NO_DATA ? TSDB_CODE_SUCCESS : code;
  }

  int32_t cacheLen = pReader->walMetaRspCacheLen;
  int32_t cacheCode = pReader->walMetaRspCacheCode;
  void* buf = rpcMallocCont(cacheLen);
  if (buf == NULL) {
    int32_t code = terrno;
    if (pCache != NULL) taosRUnLockLatch(&pCache->lock);
    sendTriggerPullRsp(pMsg, pReader, NULL, 0, code, pRspStats);
    discardIdleReaderWalMeta(pReader, pReader->metaBlock, code);
    *pReplayed = true;
    return code;
  }
  memcpy(buf, pReader->walMetaRspCache, cacheLen);
  if (pCache != NULL) taosRUnLockLatch(&pCache->lock);
  int32_t code = sendTimeAlignWalRsp(pMsg, pReader, pReq, buf, cacheLen, cacheCode, pRspStats);
  discardIdleReaderWalMeta(pReader, pReader->metaBlock, code);
  *pReplayed = true;
  return code == TSDB_CODE_STREAM_NO_DATA ? TSDB_CODE_SUCCESS : code;
}

static int32_t cacheWalMetaRspAndClone(SStreamTriggerReaderInfo* pReader, const SSTriggerPullRequest* pReq,
                                       uint64_t requestId, void** ppBuf, int32_t len, int32_t code) {
  clearWalMetaRspCache(pReader);
  pReader->walMetaRspCache = *ppBuf;
  pReader->walMetaRspCacheLen = len;
  pReader->walMetaRspCacheCode = code;
  pReader->walMetaRspCacheType = pReq->type;
  pReader->walMetaRspCacheSessionId = pReq->sessionId;
  pReader->walMetaRspCacheRequestId = requestId;
  pReader->walMetaRspCacheRound = pReq->timeAlignWalRound;

  void* sendBuf = rpcMallocCont(len);
  *ppBuf = sendBuf;
  if (sendBuf == NULL) {
    return terrno;
  }
  memcpy(sendBuf, pReader->walMetaRspCache, len);
  return TSDB_CODE_SUCCESS;
}

static void addReaderResponseBlock(SStreamReaderResponseStats* pRspStats, const SSDataBlock* pBlock) {
  if (pRspStats == NULL || pBlock == NULL || pBlock->info.rows <= 0) return;

  pRspStats->dataRows += (uint64_t)pBlock->info.rows;
  ++pRspStats->dataBlocks;
}

static void addReaderResponseBlocks(SStreamReaderResponseStats* pRspStats, const SArray* pBlocks) {
  if (pRspStats == NULL || pBlocks == NULL) return;

  for (int32_t i = 0; i < taosArrayGetSize(pBlocks); ++i) {
    addReaderResponseBlock(pRspStats, taosArrayGetP(pBlocks, i));
  }
}

static int8_t getWalDataSliceHashType(SStreamTriggerReaderInfo* sStreamReaderInfo) {
  return isRollupMultiReader(sStreamReaderInfo) ? TSDB_DATA_TYPE_BINARY : TSDB_DATA_TYPE_BIGINT;
}

static void getWalDataSliceKey(SStreamTriggerReaderInfo* sStreamReaderInfo, int64_t uid, uint64_t gid,
                               SWalDataSliceKey* pKeyBuf, const void** ppKey, int32_t* pKeyLen) {
  if (isRollupMultiReader(sStreamReaderInfo)) {
    *pKeyBuf = (SWalDataSliceKey){.uid = uid, .gid = gid};
    *ppKey = pKeyBuf;
    *pKeyLen = sizeof(*pKeyBuf);
  } else {
    pKeyBuf->uid = uid;
    *ppKey = &pKeyBuf->uid;
    *pKeyLen = LONG_BYTES;
  }
}

static int32_t collectWalRollupTargets(SStreamTriggerReaderInfo* sStreamReaderInfo, SSHashObj* ranges, int64_t suid,
                                       int64_t uid, SArray* targets) {
  int32_t code = TSDB_CODE_SUCCESS;

  if (sStreamReaderInfo->tableType == TD_SUPER_TABLE && suid != sStreamReaderInfo->suid) {
    return TSDB_CODE_SUCCESS;
  }

  taosRLockLatch(&sStreamReaderInfo->lock);

  SArray** pElements = taosHashGet(sStreamReaderInfo->tableList.uIdMap, &uid, LONG_BYTES);
  if (pElements == NULL) {
    goto end;
  }

  int32_t numOfElements = taosArrayGetSize(*pElements);
  for (int32_t i = 0; i < numOfElements; ++i) {
    SStreamTableMapElement* element = taosArrayGet(*pElements, i);
    if (element == NULL || element->table == NULL || element->table->markedDeleted) {
      continue;
    }

    SWalDataTarget target = {.gid = element->table->groupId, .window = {.skey = INT64_MIN, .ekey = INT64_MAX}};
    if (ranges != NULL) {
      void* timerange = tSimpleHashGet(ranges, &target.gid, LONG_BYTES);
      if (timerange == NULL) {
        continue;
      }
      int64_t* pRange = (int64_t*)timerange;
      target.window.skey = pRange[0];
      target.window.ekey = pRange[1];
    }

    if (taosArrayPush(targets, &target) == NULL) {
      code = terrno;
      break;
    }
  }

end:
  taosRUnLockLatch(&sStreamReaderInfo->lock);
  return code;
}

static int32_t addWalDataSlice(SStreamTriggerReaderInfo* sStreamReaderInfo, SSTriggerWalNewRsp* rsp, int64_t uid,
                               uint64_t gid, int32_t numOfRows, int64_t ver) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  void*   pTask = sStreamReaderInfo->pTask;

  if (numOfRows <= 0) {
    goto end;
  }

  if (rsp->uidHash != NULL) {
    STREAM_CHECK_RET_GOTO(tSimpleHashPut(rsp->uidHash, &uid, LONG_BYTES, &gid, LONG_BYTES));
    ST_TASK_DLOG("%s put uid into uidHash, uid:%" PRId64 ", gid:%" PRIu64, __func__, uid, gid);
  }

  SWalDataSliceKey keyBuf = {0};
  const void*      pKey = NULL;
  int32_t          keyLen = 0;
  getWalDataSliceKey(sStreamReaderInfo, uid, gid, &keyBuf, &pKey, &keyLen);

  SStreamWalDataSlice* pSlice = (SStreamWalDataSlice*)tSimpleHashGet(rsp->indexHash, pKey, keyLen);
  if (pSlice != NULL) {
    pSlice->uid = uid;
    pSlice->gId = gid;
    pSlice->numRows += numOfRows;
    ST_TASK_DLOG("%s again uid:%" PRId64 ", gid:%" PRIu64 ", total numOfRows:%d, hash:%p %d, ver:%" PRId64, __func__,
                 uid, gid, pSlice->numRows, rsp->indexHash, tSimpleHashGetSize(rsp->indexHash), ver);
  } else {
    SStreamWalDataSlice tmp = {.uid = uid, .gId = gid, .numRows = numOfRows, .currentRowIdx = 0, .startRowIdx = 0};
    ST_TASK_DLOG("%s first uid:%" PRId64 ", gid:%" PRIu64 ", numOfRows:%d, hash:%p %d, ver:%" PRId64, __func__, uid,
                 gid, tmp.numRows, rsp->indexHash, tSimpleHashGetSize(rsp->indexHash), ver);
    STREAM_CHECK_RET_GOTO(tSimpleHashPut(rsp->indexHash, pKey, keyLen, &tmp, sizeof(tmp)));
  }

  rsp->totalRows += numOfRows;
  rsp->totalDataRows += numOfRows;

end:
  return code;
}

static SStreamWalDataSlice* getWalDataSlice(SStreamTriggerReaderInfo* sStreamReaderInfo, SSTriggerWalNewRsp* rsp,
                                            int64_t uid, uint64_t gid) {
  SWalDataSliceKey keyBuf = {0};
  const void*      pKey = NULL;
  int32_t          keyLen = 0;
  getWalDataSliceKey(sStreamReaderInfo, uid, gid, &keyBuf, &pKey, &keyLen);
  return (SStreamWalDataSlice*)tSimpleHashGet(rsp->indexHash, pKey, keyLen);
}

static int32_t putWalMetaResult(SWalMetaGroups* groups, uint64_t id, int64_t skey, int64_t ekey) {
  WalMetaResult meta = {.id = id, .skey = skey, .ekey = ekey};
  if (!groups->hasFirst) {
    groups->first = meta;
    groups->hasFirst = true;
    return TSDB_CODE_SUCCESS;
  }

  if (groups->byId == NULL && id != groups->first.id) {
    SWalGidHashCache* cache = stGetWalGidHashCache();
    if (cache == NULL) return terrno != TSDB_CODE_SUCCESS ? terrno : TSDB_CODE_OUT_OF_MEMORY;
    groups->byId = stAcquireGidHash(groups->dataScan ? &cache->data : &cache->meta);
    if (groups->byId == NULL) return terrno != TSDB_CODE_SUCCESS ? terrno : TSDB_CODE_OUT_OF_MEMORY;
    TAOS_CHECK_RETURN(tSimpleHashPut(groups->byId, &groups->first.id, sizeof(id), &groups->first, sizeof(meta)));
  }

  WalMetaResult* range = groups->byId ? tSimpleHashGet(groups->byId, &id, sizeof(id)) : &groups->first;
  if (range == NULL) {
    return tSimpleHashPut(groups->byId, &id, sizeof(id), &meta, sizeof(meta));
  }
  range->skey = TMIN(range->skey, skey);
  range->ekey = TMAX(range->ekey, ekey);
  return TSDB_CODE_SUCCESS;
}

static int32_t putWalMetaResultForRollupUid(SStreamTriggerReaderInfo* sStreamReaderInfo, SWalMetaGroups* groups,
                                            int64_t suid, int64_t uid, int64_t skey, int64_t ekey) {
  int32_t code = TSDB_CODE_SUCCESS;

  if (sStreamReaderInfo->tableType == TD_SUPER_TABLE && suid != sStreamReaderInfo->suid) {
    return TSDB_CODE_SUCCESS;
  }

  taosRLockLatch(&sStreamReaderInfo->lock);

  SArray** pElements = taosHashGet(sStreamReaderInfo->tableList.uIdMap, &uid, LONG_BYTES);
  if (pElements == NULL) {
    goto end;
  }

  int32_t numOfElements = taosArrayGetSize(*pElements);
  for (int32_t i = 0; i < numOfElements; ++i) {
    SStreamTableMapElement* element = taosArrayGet(*pElements, i);
    if (element == NULL || element->table == NULL || element->table->markedDeleted) {
      continue;
    }
    code = putWalMetaResult(groups, element->table->groupId, skey, ekey);
    if (code != TSDB_CODE_SUCCESS) {
      break;
    }
  }

end:
  taosRUnLockLatch(&sStreamReaderInfo->lock);
  return code;
}

static int64_t getSuid(SStreamTriggerReaderInfo* sStreamReaderInfo, STableKeyInfo* pList) {
  int64_t suid = 0;
  if (!sStreamReaderInfo->isVtableStream) {
    suid = sStreamReaderInfo->suid;
    goto end;
  }

  if (pList == NULL) {
    goto end;
  }

  taosRLockLatch(&sStreamReaderInfo->lock);
  SStreamTableMapElement* element = taosHashGet(sStreamReaderInfo->vSetTableList.uIdMap, &pList->uid, LONG_BYTES);  
  if (element != 0) {
    suid = element->table->groupId;
    taosRUnLockLatch(&sStreamReaderInfo->lock);
    goto end;
  }
  taosRUnLockLatch(&sStreamReaderInfo->lock);

end:
  return suid;
}

static int64_t getSessionKey(int64_t session, int64_t type) { return (session | (type << 32)); }

int32_t sortCid(const void *lp, const void *rp) {
  int16_t* c1 = (int16_t*)lp;
  int16_t* c2 = (int16_t*)rp;

  if (*c1 < *c2) {
    return -1;
  } else if (*c1 > *c2) {
    return 1;
  }

  return 0;
}

static int32_t addColData(SSDataBlock* pResBlock, int32_t index, void* data) {
  SColumnInfoData* pSrc = taosArrayGet(pResBlock->pDataBlock, index);
  if (pSrc == NULL) {
    return terrno;
  }

  memcpy(pSrc->pData + pResBlock->info.rows * pSrc->info.bytes, data, pSrc->info.bytes);
  return 0;
}

static int32_t appendTsdbMetaRow(SStreamTriggerReaderInfo* sStreamReaderInfo, SSDataBlock* pDstBlock,
                                 const SSDataBlock* pSrcBlock, uint64_t gid, int32_t rollupTbCount, int32_t vgId) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  int32_t index = 0;
  void*   pTask = sStreamReaderInfo->pTask;

  STREAM_CHECK_RET_GOTO(blockDataEnsureCapacity(pDstBlock, pDstBlock->info.rows + 1));
  STREAM_CHECK_RET_GOTO(addColData(pDstBlock, index++, (void*)&pSrcBlock->info.window.skey));
  STREAM_CHECK_RET_GOTO(addColData(pDstBlock, index++, (void*)&pSrcBlock->info.window.ekey));
  STREAM_CHECK_RET_GOTO(addColData(pDstBlock, index++, (void*)&pSrcBlock->info.id.uid));
  if (!sStreamReaderInfo->isVtableStream) {
    STREAM_CHECK_RET_GOTO(addColData(pDstBlock, index++, &gid));
  }
  STREAM_CHECK_RET_GOTO(addColData(pDstBlock, index++, (void*)&pSrcBlock->info.rows));

  if (isRollupMultiReader(sStreamReaderInfo)) {
    STREAM_CHECK_RET_GOTO(addColData(pDstBlock, index++, &rollupTbCount));
  }

  ST_TASK_DLOG("vgId:%d get tsdb meta skey:%" PRId64 ", ekey:%" PRId64 ", uid:%" PRId64 ", gId:%" PRIu64
               ", rows:%" PRId64 ", rollupTbCount:%d",
               vgId, pSrcBlock->info.window.skey, pSrcBlock->info.window.ekey, pSrcBlock->info.id.uid, gid,
               pSrcBlock->info.rows, rollupTbCount);
  pDstBlock->info.rows++;

end:
  return code;
}

static void destroyRollupMetaEntries(void* pData) {
  SArray** ppEntries = pData;
  if (ppEntries != NULL) {
    taosArrayDestroy(*ppEntries);
  }
}

static int32_t putRollupMetaCount(SSHashObj* pCountMap, uint64_t gid) {
  int32_t  count = 1;
  int32_t* pCount = tSimpleHashGet(pCountMap, &gid, LONG_BYTES);
  if (pCount != NULL) {
    count = *pCount + 1;
  }

  return tSimpleHashPut(pCountMap, &gid, LONG_BYTES, &count, sizeof(count));
}

static int32_t buildRollupMetaCount(STableKeyInfo* pList, int32_t num, SSHashObj** ppCountMap) {
  int32_t    code = TSDB_CODE_SUCCESS;
  int32_t    lino = 0;
  SSHashObj* pCountMap = NULL;

  *ppCountMap = NULL;
  pCountMap = tSimpleHashInit(TMAX(num, 1), taosGetDefaultHashFunction(TSDB_DATA_TYPE_UBIGINT));
  STREAM_CHECK_NULL_GOTO(pCountMap, terrno);
  for (int32_t i = 0; i < num; ++i) {
    STREAM_CHECK_RET_GOTO(putRollupMetaCount(pCountMap, pList[i].groupId));
  }

  *ppCountMap = pCountMap;
  pCountMap = NULL;

end:
  tSimpleHashCleanup(pCountMap);
  return code;
}

static int32_t buildRollupMetaSnapshot(STableKeyInfo* pList, int32_t num, STableKeyInfo** ppReadList, int32_t* pReadNum,
                                       SSHashObj** ppByUid, SSHashObj** ppCountMap) {
  int32_t        code = TSDB_CODE_SUCCESS;
  int32_t        lino = 0;
  STableKeyInfo* pReadList = NULL;
  SSHashObj*     pByUid = NULL;
  SSHashObj*     pCountMap = NULL;
  SArray*        pNewEntries = NULL;

  *ppReadList = NULL;
  *pReadNum = 0;
  *ppByUid = NULL;
  *ppCountMap = NULL;
  if (num > 0) {
    pReadList = taosMemoryCalloc(num, sizeof(STableKeyInfo));
    STREAM_CHECK_NULL_GOTO(pReadList, terrno);
  }
  pByUid = tSimpleHashInit(TMAX(num, 1), taosGetDefaultHashFunction(TSDB_DATA_TYPE_UBIGINT));
  STREAM_CHECK_NULL_GOTO(pByUid, terrno);
  tSimpleHashSetFreeFp(pByUid, destroyRollupMetaEntries);
  pCountMap = tSimpleHashInit(TMAX(num, 1), taosGetDefaultHashFunction(TSDB_DATA_TYPE_UBIGINT));
  STREAM_CHECK_NULL_GOTO(pCountMap, terrno);

  for (int32_t i = 0; i < num; ++i) {
    SArray** ppEntries = tSimpleHashGet(pByUid, &pList[i].uid, LONG_BYTES);
    if (ppEntries == NULL) {
      pNewEntries = taosArrayInit(1, sizeof(STableKeyInfo));
      STREAM_CHECK_NULL_GOTO(pNewEntries, terrno);
      STREAM_CHECK_RET_GOTO(tSimpleHashPut(pByUid, &pList[i].uid, LONG_BYTES, &pNewEntries, POINTER_BYTES));
      pNewEntries = NULL;
      ppEntries = tSimpleHashGet(pByUid, &pList[i].uid, LONG_BYTES);
      STREAM_CHECK_NULL_GOTO(ppEntries, TSDB_CODE_INTERNAL_ERROR);
      pReadList[*pReadNum] = pList[i];
      (*pReadNum)++;
    }

    STREAM_CHECK_NULL_GOTO(taosArrayPush(*ppEntries, &pList[i]), terrno);
    STREAM_CHECK_RET_GOTO(putRollupMetaCount(pCountMap, pList[i].groupId));
  }

  *ppReadList = pReadList;
  pReadList = NULL;
  *ppByUid = pByUid;
  pByUid = NULL;
  *ppCountMap = pCountMap;
  pCountMap = NULL;

end:
  taosArrayDestroy(pNewEntries);
  taosMemoryFree(pReadList);
  tSimpleHashCleanup(pByUid);
  tSimpleHashCleanup(pCountMap);
  return code;
}

static int32_t getRollupMetaCount(SSHashObj* pCountMap, uint64_t gid) {
  int32_t* pCount = tSimpleHashGet(pCountMap, &gid, LONG_BYTES);
  return pCount == NULL ? 0 : *pCount;
}

static int32_t getTableDataInfo(SStreamReaderTaskInner* pTask, bool* hasNext) {
  int32_t code = pTask->storageApi->tsdReader.tsdNextDataBlock(pTask->pReader, hasNext);
  if (code != TSDB_CODE_SUCCESS) {
    pTask->storageApi->tsdReader.tsdReaderReleaseDataBlock(pTask->pReader);
  }

  return code;
}

static int32_t getTableData(SStreamReaderTaskInner* pTask, SSDataBlock** ppRes) {
  return pTask->storageApi->tsdReader.tsdReaderRetrieveDataBlock(pTask->pReader, ppRes);
}

static int32_t buildOTableInfoRsp(const SSTriggerOrigTableInfoRsp* rsp, void** data, size_t* size) {
  int32_t code = 0;
  int32_t lino = 0;
  void*   buf = NULL;
  int32_t len = tSerializeSTriggerOrigTableInfoRsp(NULL, 0, rsp);
  STREAM_CHECK_CONDITION_GOTO(len <= 0, TSDB_CODE_INVALID_PARA);
  buf = rpcMallocCont(len);
  STREAM_CHECK_NULL_GOTO(buf, terrno);
  int32_t actLen = tSerializeSTriggerOrigTableInfoRsp(buf, len, rsp);
  STREAM_CHECK_CONDITION_GOTO(actLen != len, TSDB_CODE_INVALID_PARA);
  *data = buf;
  *size = len;
  buf = NULL;
end:
  rpcFreeCont(buf);
  return code;
}

static bool ignoreMetaChange(void* pTask, int64_t tableListVer, int64_t ver) {
  ST_TASK_DLOG("%s tableListVer:%" PRId64 " ver:%" PRId64, __func__, tableListVer, ver);
  return tableListVer >= ver;
}

static bool needReLoadTableList(SStreamTriggerReaderInfo* sStreamReaderInfo, int8_t tableType, int64_t suid, int64_t uid, bool isCalc){
  if ((tableType == TD_CHILD_TABLE || tableType == TD_VIRTUAL_CHILD_TABLE) &&
      sStreamReaderInfo->tableType == TD_SUPER_TABLE && 
      suid == sStreamReaderInfo->suid) {
    taosRLockLatch(&sStreamReaderInfo->lock);
    // A no-prefix ROLLUP child is already registered. Replaying its CREATE
    // must not rebase its path on metadata changed after registration.
    bool known = sStreamReaderInfo->tableList.rollupPaths
                     ? taosHashGet(sStreamReaderInfo->tableList.rollupPaths, &uid, sizeof(uid)) != NULL
                     : qStreamGetGroupIdFromOrigin(sStreamReaderInfo, uid) != (uint64_t)-1;
    taosRUnLockLatch(&sStreamReaderInfo->lock);
    return !known;
  }
  return false;
}

static bool matchTriggerTable(SStreamTriggerReaderInfo* sStreamReaderInfo, int64_t suid, int64_t uid) {
  switch (sStreamReaderInfo->tableType) {
    case TD_SUPER_TABLE:
      return suid == sStreamReaderInfo->suid;
    case TD_CHILD_TABLE:
    case TD_VIRTUAL_CHILD_TABLE:
      return suid == sStreamReaderInfo->suid && uid == sStreamReaderInfo->uid;
    case TD_NORMAL_TABLE:
    case TD_VIRTUAL_NORMAL_TABLE:
      return uid == sStreamReaderInfo->uid;
    default:
      return true;
  }
}

// Caller holds the reader latch. A pending pre-filter writer blocks even a nested read.
static bool uidInTableListLocked(SStreamTriggerReaderInfo* sStreamReaderInfo, int64_t suid, int64_t uid, uint64_t* id) {
  int32_t ret = false;
  if (!matchTriggerTable(sStreamReaderInfo, suid, uid)) {
    goto end;
  }
  if (sStreamReaderInfo->tableType == TD_SUPER_TABLE) {
    const StreamTableListInfo* tables =
        sStreamReaderInfo->isVtableStream ? &sStreamReaderInfo->vSetTableList : &sStreamReaderInfo->tableList;
    if (taosArrayGetSize(tables->pTableList) == 0) goto end;
  }
  *id = qStreamGetGroupIdFromOrigin(sStreamReaderInfo, uid);
  if (*id == -1) goto end;
  ret = true;

end:
  stTrace("%s ret:%d %p %p check suid:%" PRId64 " uid:%" PRId64 " gid:%"PRIu64, __func__, ret, sStreamReaderInfo, sStreamReaderInfo->tableList.gIdMap, suid, uid, *id);
  return ret;
}

static bool uidInTableListOrigin(SStreamTriggerReaderInfo* sStreamReaderInfo, int64_t suid, int64_t uid, uint64_t* id) {
  taosRLockLatch(&sStreamReaderInfo->lock);
  bool ret = uidInTableListLocked(sStreamReaderInfo, suid, uid, id);
  taosRUnLockLatch(&sStreamReaderInfo->lock);
  return ret;
}

static bool uidInTableListSet(SStreamTriggerReaderInfo* sStreamReaderInfo, int64_t suid, int64_t uid, uint64_t* id, bool isCalc) {
  bool ret = false;
  taosRLockLatch(&sStreamReaderInfo->lock);
  if (sStreamReaderInfo->isVtableStream) {
    int64_t tmp[2] = {suid, uid};
    if(tSimpleHashGet(isCalc ? sStreamReaderInfo->uidHashCalc : sStreamReaderInfo->uidHashTrigger, tmp, sizeof(tmp)) != NULL) {
      *id = uid;
      ret = true;
    }
  } else {
    ret = uidInTableListLocked(sStreamReaderInfo, suid, uid, id);
  }

end:
  taosRUnLockLatch(&sStreamReaderInfo->lock);
  return ret;
}

static int32_t  qTransformStreamTableList(SStreamTriggerReaderInfo* sStreamReaderInfo, void* pTableListInfo, StreamTableListInfo* tableInfo){
  SArray* pList = qStreamGetTableListArray(pTableListInfo);
  int32_t totalSize = taosArrayGetSize(pList);
  int32_t code = 0;
  void* pTask = sStreamReaderInfo->pTask;
  for (int32_t i = 0; i < totalSize; ++i) {
    STableKeyInfo* info = taosArrayGet(pList, i);
    if (info == NULL) {
      continue;
    }
    code = cacheTag(sStreamReaderInfo->pVnode, sStreamReaderInfo->pTableMetaCacheTrigger,
                    sStreamReaderInfo->pExprInfoTriggerTag, sStreamReaderInfo->numOfExprTriggerTag,
                    &sStreamReaderInfo->storageApi, info->uid, 0, NULL);
    if (code != 0){
      ST_TASK_WLOG("%s cacheTag trigger failed for uid:%" PRId64",code:%d", __func__, info->uid, code);
      TAOS_CHECK_RETURN(qStreamRemoveRegisteredUid(tableInfo->partitionInputs, info->uid));
      continue;
    }
    code = cacheTag(sStreamReaderInfo->pVnode, sStreamReaderInfo->pTableMetaCacheCalc,
                    sStreamReaderInfo->pExprInfoCalcTag, sStreamReaderInfo->numOfExprCalcTag,
                    &sStreamReaderInfo->storageApi, info->uid, 0, NULL);
    if (code != 0){
      ST_TASK_WLOG("%s cacheTag calc failed for uid:%" PRId64",code:%d", __func__, info->uid, code);
      TAOS_CHECK_RETURN(qStreamRemoveRegisteredUid(tableInfo->partitionInputs, info->uid));
      continue;
    }
    code = qStreamSetTableList(tableInfo, info->uid, info->groupId);
    if (code != 0){
      return code;
    }
  }
  return 0;
}

static int32_t readRollupTagPath(SStreamTriggerReaderInfo* sStreamReaderInfo, const void* tags, char** ppPath,
                                 int32_t* pPathLen, bool* pSkipped, SHashObj* registeredPaths, uint64_t uid) {
  int32_t      code = TSDB_CODE_SUCCESS;
  char*        pData = NULL;
  char*        path = NULL;
  SColumnNode* pRollupCol = getRollupTagCol(sStreamReaderInfo);

  *ppPath = NULL;
  *pPathLen = 0;
  if (pSkipped != NULL) {
    *pSkipped = false;
  }

  if (pRollupCol == NULL || nodeType((SNode*)pRollupCol) != QUERY_NODE_COLUMN) {
    return TSDB_CODE_STREAM_INVALID_ROLLUP;
  }

  int8_t type = pRollupCol->node.resType.type;
  if (type != TSDB_DATA_TYPE_VARCHAR && type != TSDB_DATA_TYPE_NCHAR) {
    return TSDB_CODE_STREAM_INVALID_ROLLUP;
  }

  STagVal     tagVal = {.cid = pRollupCol->colId};
  const char* pTagVal = sStreamReaderInfo->storageApi.metaFn.extractTagVal(tags, type, &tagVal);
  if (registeredPaths != NULL) {
    const STagVal* value = (const STagVal*)pTagVal;
    // NULL and empty paths both produce no prefixes. Keep the UID in either case.
    code = taosHashPut(registeredPaths, &uid, sizeof(uid), value ? value->pData : NULL, value ? value->nData : 0);
    if (code) goto end;
  }
  if (pTagVal == NULL) {
    code = streamRollupSkipped(pSkipped);
    goto end;
  }

  pData = tTagValToData((const STagVal*)pTagVal, false);
  if (pData == NULL) {
    code = terrno == 0 ? streamRollupSkipped(pSkipped) : terrno;
    goto end;
  }

  int32_t tagLen = varDataLen(pData);
  if (tagLen == 0) {
    code = streamRollupSkipped(pSkipped);
    goto end;
  }

  if (type == TSDB_DATA_TYPE_NCHAR) {
    // Keep NCHAR paths in UTF-8 while splitting on ASCII dots and forming group prefixes.
    void* utf8 = taosConvInit("UTF-8");
    if (utf8 == NULL) {
      code = TSDB_CODE_CHARSET_CONVERT_ERROR;
      goto end;
    }
    path = taosMemoryCalloc(1, tagLen + 1);
    if (path == NULL) {
      code = terrno;
      goto end;
    }
    int32_t len = taosUcs4ToMbs((TdUcs4*)varDataVal(pData), tagLen, path, utf8);
    if (len < 0) {
      code = len;
      goto end;
    }
    if (len == 0) {
      code = streamRollupSkipped(pSkipped);
      goto end;
    }
    path[len] = '\0';
    *pPathLen = len;
  } else {
    path = taosMemoryMalloc(tagLen + 1);
    if (path == NULL) {
      code = terrno;
      goto end;
    }
    memcpy(path, varDataVal(pData), tagLen);
    path[tagLen] = '\0';
    *pPathLen = tagLen;
  }

  *ppPath = path;
  path = NULL;

end:
  taosMemoryFree(path);
  taosMemoryFree(pData);
  return code;
}

static int32_t setRollupGroupValue(SStreamGroupValue* pValue, const char* path, int32_t pathLen, int8_t type) {
  pValue->data.type = type;
  pValue->isNull = false;

  if (type == TSDB_DATA_TYPE_NCHAR) {
    void* utf8 = taosConvInit("UTF-8");
    if (utf8 == NULL) return TSDB_CODE_CHARSET_CONVERT_ERROR;
    int32_t ucs4Cap = (pathLen + 1) * TSDB_NCHAR_SIZE;
    pValue->data.pData = taosMemoryCalloc(1, ucs4Cap);
    if (pValue->data.pData == NULL) {
      return terrno;
    }
    if (!taosMbsToUcs4(path, pathLen, (TdUcs4*)pValue->data.pData, ucs4Cap, &pValue->data.nData, utf8)) {
      taosMemoryFreeClear(pValue->data.pData);
      return terrno;
    }
  } else {
    pValue->data.pData = taosMemoryMalloc(pathLen + 1);
    if (pValue->data.pData == NULL) {
      return terrno;
    }
    memcpy(pValue->data.pData, path, pathLen);
    ((char*)pValue->data.pData)[pathLen] = '\0';
    pValue->data.nData = pathLen;
  }

  return TSDB_CODE_SUCCESS;
}

static void formatRollupGroupPath(SArray* gInfo, char* buf, int32_t bufLen, void *charsetCxt) {
  if (buf == NULL || bufLen <= 0) {
    return;
  }

  buf[0] = '\0';
  if (gInfo == NULL || taosArrayGetSize(gInfo) <= 0) {
    return;
  }

  SStreamGroupValue* pValue = taosArrayGet(gInfo, 0);
  if (pValue == NULL || pValue->isNull || pValue->data.pData == NULL) {
    return;
  }

  if (pValue->data.type == TSDB_DATA_TYPE_NCHAR) {
    if (charsetCxt == NULL) return;
    if (pValue->data.nData >= bufLen) {
      buf[bufLen - 1] = '\0';
      return;
    }

    int32_t len = taosUcs4ToMbs((TdUcs4*)pValue->data.pData,
                                                  pValue->data.nData, buf, charsetCxt);
    if (len < 0 || len >= bufLen) {
      buf[0] = '\0';
    } else {
      buf[len] = '\0';
    }
  } else {
    int32_t len = TMIN(pValue->data.nData, bufLen - 1);
    memcpy(buf, pValue->data.pData, len);
    buf[len] = '\0';
  }
}

static void logRollupGroupSummary(SStreamTriggerReaderInfo* sStreamReaderInfo) {
  if (!sStreamReaderInfo->isRollupReader || sStreamReaderInfo->groupIdMap == NULL) {
    return;
  }

  void*   pTask = sStreamReaderInfo->pTask;
  int32_t total = taosHashGetSize(sStreamReaderInfo->groupIdMap);
  char    sample[3][TSDB_TABLE_NAME_LEN] = {{0}};
  int32_t sampleNum = 0;

  SArray** ppGroup = taosHashIterate(sStreamReaderInfo->groupIdMap, NULL);
  while (ppGroup != NULL && sampleNum < 3) {
    formatRollupGroupPath(*ppGroup, sample[sampleNum], sizeof(sample[sampleNum]), ((SStreamTask*)pTask)->charsetCxt);
    sampleNum++;
    ppGroup = taosHashIterate(sStreamReaderInfo->groupIdMap, ppGroup);
  }
  if (ppGroup != NULL) {
    taosHashCancelIterate(sStreamReaderInfo->groupIdMap, ppGroup);
  }

  SColumnNode* pRollupCol = getRollupTagCol(sStreamReaderInfo);
  ST_TASK_ILOG("rollup by %s, total_groups=%d, sample_paths=[%s,%s,%s]", pRollupCol == NULL ? "" : pRollupCol->colName,
               total, sample[0], sample[1], sample[2]);
}

static int32_t putRollupGroupValue(SStreamTriggerReaderInfo* sStreamReaderInfo, uint64_t gid, const char* path,
                                   int32_t pathLen) {
  int32_t      code = TSDB_CODE_SUCCESS;
  SArray*      gInfo = NULL;
  SColumnNode* pRollupCol = getRollupTagCol(sStreamReaderInfo);
  void*        pTask = sStreamReaderInfo->pTask;

  if (taosHashGet(sStreamReaderInfo->groupIdMap, &gid, sizeof(gid)) != NULL) {
    return TSDB_CODE_SUCCESS;
  }

  gInfo = taosArrayInit(1, sizeof(SStreamGroupValue));
  if (gInfo == NULL) {
    return terrno;
  }

  SStreamGroupValue* pValue = taosArrayReserve(gInfo, 1);
  if (pValue == NULL) {
    code = terrno;
    goto end;
  }

  code = setRollupGroupValue(pValue, path, pathLen, pRollupCol->node.resType.type);
  if (code != TSDB_CODE_SUCCESS) {
    goto end;
  }

  code = taosHashPut(sStreamReaderInfo->groupIdMap, &gid, sizeof(gid), &gInfo, POINTER_BYTES);
  if (code != TSDB_CODE_SUCCESS) {
    goto end;
  }
  ST_TASK_DLOG("rollup new group gid=%" PRIu64 " path=%.*s", gid, pathLen, path);
  gInfo = NULL;

end:
  taosArrayDestroyEx(gInfo, tDestroySStreamGroupValue);
  return code;
}

static int32_t setRollupPrefixColData(SColumnInfoData* pColData, const char* prefix, int32_t prefixLen) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  char*   ucs4 = NULL;

  if (pColData->info.type == TSDB_DATA_TYPE_NCHAR) {
    void* utf8 = taosConvInit("UTF-8");
    if (utf8 == NULL) return TSDB_CODE_CHARSET_CONVERT_ERROR;
    int32_t ucs4Cap = (prefixLen + 1) * TSDB_NCHAR_SIZE;
    int32_t ucs4Len = 0;

    ucs4 = taosMemoryCalloc(1, ucs4Cap);
    STREAM_CHECK_NULL_GOTO(ucs4, terrno);
    if (!taosMbsToUcs4(prefix, prefixLen, (TdUcs4*)ucs4, ucs4Cap, &ucs4Len, utf8)) {
      code = streamRollupErrno();
      goto end;
    }

    STREAM_CHECK_RET_GOTO(varColSetVarData(pColData, 0, ucs4, ucs4Len, false));
  } else if (pColData->info.type == TSDB_DATA_TYPE_VARCHAR || pColData->info.type == TSDB_DATA_TYPE_BINARY) {
    STREAM_CHECK_RET_GOTO(varColSetVarData(pColData, 0, prefix, prefixLen, false));
  } else {
    code = TSDB_CODE_STREAM_INVALID_ROLLUP;
    lino = __LINE__;
    goto end;
  }

end:
  taosMemoryFree(ucs4);
  STREAM_PRINT_LOG_END(code, lino);
  return code;
}

static int32_t createRollupFilterResult(SScalarParam* pParam) {
  SColumnInfoData* pColumnData = taosMemoryCalloc(1, sizeof(SColumnInfoData));
  if (pColumnData == NULL) {
    return terrno;
  }

  pColumnData->info.type = TSDB_DATA_TYPE_BOOL;
  pColumnData->info.bytes = sizeof(bool);

  int32_t code = colInfoDataEnsureCapacity(pColumnData, 1, true);
  if (code != TSDB_CODE_SUCCESS) {
    colDataDestroy(pColumnData);
    taosMemoryFree(pColumnData);
    return code;
  }

  pParam->columnData = pColumnData;
  pParam->colAlloced = true;
  return TSDB_CODE_SUCCESS;
}

static int32_t appendRollupFilterColInfo(SSDataBlock* pBlock, SArray* pColList) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;

  int32_t numOfCols = taosArrayGetSize(pColList);
  for (int32_t i = 0; i < numOfCols; ++i) {
    SColumnInfo* pInfo = taosArrayGet(pColList, i);
    STREAM_CHECK_NULL_GOTO(pInfo, terrno);

    SColumnInfoData colInfo = {0};
    colInfo.info = *pInfo;
    STREAM_CHECK_RET_GOTO(blockDataAppendColInfo(pBlock, &colInfo));
  }

end:
  STREAM_PRINT_LOG_END(code, lino);
  return code;
}

static bool isRollupFilterTagCol(const SColumnNode* pRollupCol, const SColumnInfoData* pDst) {
  return pRollupCol != NULL && pDst->info.colId == pRollupCol->colId &&
         pDst->info.type == pRollupCol->node.resType.type;
}

static int32_t setRollupFilterTagVal(SStreamTriggerReaderInfo* sStreamReaderInfo, uint64_t uid, const void* tags,
                                     SColumnInfoData* pDst) {
  int32_t      code = TSDB_CODE_SUCCESS;
  int32_t      lino = 0;
  char*        data = NULL;
  const char*  pTagVal = NULL;
  SColumnNode* pRollupCol = getRollupTagCol(sStreamReaderInfo);

  STREAM_CHECK_NULL_GOTO(pRollupCol, TSDB_CODE_STREAM_INVALID_ROLLUP);

  if (pDst->info.colId == -1) {
    char tbname[TSDB_TABLE_FNAME_LEN + VARSTR_HEADER_SIZE] = {0};
    STREAM_CHECK_RET_GOTO(
        sStreamReaderInfo->storageApi.metaFn.getTableNameByUid(sStreamReaderInfo->pVnode, uid, tbname, 0));
    STREAM_CHECK_RET_GOTO(colDataSetVal(pDst, 0, tbname, false));
    goto end;
  }

  if (isRollupFilterTagCol(pRollupCol, pDst)) {
    goto end;
  }

  STagVal tagVal = {.cid = pDst->info.colId};
  pTagVal = sStreamReaderInfo->storageApi.metaFn.extractTagVal(tags, pDst->info.type, &tagVal);
  if (pTagVal != NULL && pDst->info.type != TSDB_DATA_TYPE_JSON) {
    data = tTagValToData((const STagVal*)pTagVal, false);
    STREAM_CHECK_CONDITION_GOTO(data == NULL && IS_VAR_DATA_TYPE(((const STagVal*)pTagVal)->type), terrno);
  } else {
    data = (char*)pTagVal;
  }

  bool isNull = data == NULL || (pDst->info.type == TSDB_DATA_TYPE_JSON && tTagIsJsonNull(data));
  STREAM_CHECK_RET_GOTO(colDataSetVal(pDst, 0, data, isNull));

end:
  if (pTagVal != NULL && pDst->info.type != TSDB_DATA_TYPE_JSON && IS_VAR_DATA_TYPE(((const STagVal*)pTagVal)->type)) {
    taosMemoryFree(data);
  }
  STREAM_PRINT_LOG_END(code, lino);
  return code;
}

static int32_t createRollupPrefixFilterBlock(SStreamTriggerReaderInfo* sStreamReaderInfo, uint64_t uid,
                                             const void* tags, SArray* pColList, SSDataBlock** ppBlock) {
  int32_t      code = TSDB_CODE_SUCCESS;
  int32_t      lino = 0;
  SSDataBlock* pBlock = NULL;

  *ppBlock = NULL;

  STREAM_CHECK_RET_GOTO(createDataBlock(&pBlock));
  STREAM_CHECK_RET_GOTO(appendRollupFilterColInfo(pBlock, pColList));
  STREAM_CHECK_RET_GOTO(blockDataEnsureCapacity(pBlock, 1));
  pBlock->info.rows = 1;

  int32_t numOfCols = taosArrayGetSize(pBlock->pDataBlock);
  for (int32_t i = 0; i < numOfCols; ++i) {
    SColumnInfoData* pDst = taosArrayGet(pBlock->pDataBlock, i);
    STREAM_CHECK_NULL_GOTO(pDst, terrno);
    STREAM_CHECK_RET_GOTO(setRollupFilterTagVal(sStreamReaderInfo, uid, tags, pDst));
  }

  *ppBlock = pBlock;
  pBlock = NULL;

end:
  blockDataDestroy(pBlock);
  STREAM_PRINT_LOG_END(code, lino);
  return code;
}

static int32_t setRollupPrefixFilterTagVals(SStreamTriggerReaderInfo* sStreamReaderInfo, SSDataBlock* pBlock,
                                            const char* prefix, int32_t prefixLen) {
  int32_t      code = TSDB_CODE_SUCCESS;
  int32_t      lino = 0;
  SColumnNode* pRollupCol = getRollupTagCol(sStreamReaderInfo);

  STREAM_CHECK_NULL_GOTO(pRollupCol, TSDB_CODE_STREAM_INVALID_ROLLUP);

  int32_t numOfCols = taosArrayGetSize(pBlock->pDataBlock);
  for (int32_t i = 0; i < numOfCols; ++i) {
    SColumnInfoData* pDst = taosArrayGet(pBlock->pDataBlock, i);
    STREAM_CHECK_NULL_GOTO(pDst, terrno);
    if (isRollupFilterTagCol(pRollupCol, pDst)) {
      STREAM_CHECK_RET_GOTO(setRollupPrefixColData(pDst, prefix, prefixLen));
    }
  }

end:
  STREAM_PRINT_LOG_END(code, lino);
  return code;
}

static int32_t rollupPrefixPassesTagFilter(SStreamTriggerReaderInfo* sStreamReaderInfo, SSDataBlock* pBlock,
                                           SArray* pBlockList, const char* prefix, int32_t prefixLen, bool* pPassed) {
  int32_t      code = TSDB_CODE_SUCCESS;
  int32_t      lino = 0;
  SScalarParam output = {0};

  *pPassed = true;
  if (sStreamReaderInfo->pTagCond == NULL) {
    return TSDB_CODE_SUCCESS;
  }

  STREAM_CHECK_RET_GOTO(setRollupPrefixFilterTagVals(sStreamReaderInfo, pBlock, prefix, prefixLen));
  STREAM_CHECK_RET_GOTO(createRollupFilterResult(&output));

  gTaskScalarExtra.pStreamInfo = NULL;
  gTaskScalarExtra.pStreamRange = NULL;
  STREAM_CHECK_RET_GOTO(scalarCalculate(sStreamReaderInfo->pTagCond, pBlockList, &output, &gTaskScalarExtra));

  *pPassed = output.columnData != NULL && !colDataIsNull_s(output.columnData, 0) && *(bool*)output.columnData->pData;

end:
  colDataDestroy(output.columnData);
  taosMemoryFree(output.columnData);
  STREAM_PRINT_LOG_END(code, lino);
  return code;
}

static int32_t appendRollupGroupsForUid(SStreamTriggerReaderInfo* sStreamReaderInfo, uint64_t uid, SArray* pTableList,
                                        StreamTableListInfo* tableInfo, SArray* pTagFilterCols,
                                        const STUidTagInfo* resolved, SHashObj* registeredPaths) {
  int32_t      code = TSDB_CODE_SUCCESS;
  char*        path = NULL;
  int32_t      pathLen = 0;
  bool         skipped = false;
  const char*  side = "trigger";
  void*        pTask = sStreamReaderInfo->pTask;
  SRollupPath  rollupPath = {0};
  SArray*      prefixes = NULL;
  SSDataBlock* pFilterBlock = NULL;
  SArray*      pFilterBlockList = NULL;
  SMetaReader  mr = {0};
  SStorageAPI* api = &sStreamReaderInfo->storageApi;

  const void* tags = NULL;
  if (resolved != NULL) {
    tags = resolved->pTagVal;
  } else {
    api->metaReaderFn.initReader(&mr, sStreamReaderInfo->pVnode, META_READER_LOCK, &api->metaFn, 0);
    code = api->metaReaderFn.getEntryGetUidCache(&mr, uid);
    api->metaReaderFn.readerReleaseLock(&mr);
    if (code != TSDB_CODE_SUCCESS) goto end;
    tags = mr.me.ctbEntry.pTags;
  }

  code = readRollupTagPath(sStreamReaderInfo, tags, &path, &pathLen, &skipped, registeredPaths, uid);
  if (skipped) {
    goto end;
  }
  if (code != TSDB_CODE_SUCCESS) {
    goto end;
  }

  code = cacheTag(sStreamReaderInfo->pVnode, sStreamReaderInfo->pTableMetaCacheTrigger,
                  sStreamReaderInfo->pExprInfoTriggerTag, sStreamReaderInfo->numOfExprTriggerTag,
                  &sStreamReaderInfo->storageApi, uid, 0, NULL);
  if (code == TSDB_CODE_SUCCESS) {
    side = "calc";
    code =
        cacheTag(sStreamReaderInfo->pVnode, sStreamReaderInfo->pTableMetaCacheCalc, sStreamReaderInfo->pExprInfoCalcTag,
                 sStreamReaderInfo->numOfExprCalcTag, &sStreamReaderInfo->storageApi, uid, 0, NULL);
  }
  if (code != TSDB_CODE_SUCCESS) {
    ST_TASK_WLOG("%s cacheTag %s failed for uid:%" PRId64 ",code:%d", __func__, side, uid, code);
    if (registeredPaths && (code == TSDB_CODE_PAR_TABLE_NOT_EXIST || code == TSDB_CODE_TDB_TABLE_NOT_EXIST)) {
      code = taosHashRemove(registeredPaths, &uid, sizeof(uid));
    } else {
      code = TSDB_CODE_SUCCESS;
    }
    goto end;
  }

  skipped = false;
  code = parseRollupPath(path, pathLen, &rollupPath, &skipped);
  if (skipped) {
    goto end;
  }
  if (code != TSDB_CODE_SUCCESS) {
    if (code == TSDB_CODE_STREAM_ROLLUP_ILLEGAL_PATH) {
      setRollupIllegalPathInfo(sStreamReaderInfo, uid, path, pathLen);
    }
    ST_TASK_ELOG("%s parse rollup tag failed for uid:%" PRId64 ", value:%s, code:%d", __func__, uid, path, code);
    goto end;
  }

  code = buildRollupPrefixes(&rollupPath, &prefixes);
  if (code == TSDB_CODE_SUCCESS && sStreamReaderInfo->pTagCond != NULL) {
    code = createRollupPrefixFilterBlock(sStreamReaderInfo, uid, tags, pTagFilterCols, &pFilterBlock);
  }
  if (code == TSDB_CODE_SUCCESS && sStreamReaderInfo->pTagCond != NULL) {
    pFilterBlockList = taosArrayInit(1, POINTER_BYTES);
    if (pFilterBlockList == NULL) {
      code = terrno;
    } else if (taosArrayPush(pFilterBlockList, &pFilterBlock) == NULL) {
      code = terrno;
    }
  }
  if (code == TSDB_CODE_SUCCESS) {
    int32_t numOfPrefixes = taosArrayGetSize(prefixes);
    for (int32_t j = 0; j < numOfPrefixes; ++j) {
      char* prefix = *(char**)taosArrayGet(prefixes, j);
      bool  passFilter = true;
      code = rollupPrefixPassesTagFilter(sStreamReaderInfo, pFilterBlock, pFilterBlockList, prefix,
                                         (int32_t)strlen(prefix), &passFilter);
      if (code != TSDB_CODE_SUCCESS) {
        break;
      }
      if (!passFilter) {
        continue;
      }
      uint64_t gid = computeRollupGid(sStreamReaderInfo->suid, prefix);
      if (gid == 0) {
        code = TSDB_CODE_OUT_OF_MEMORY;
        break;
      }
      if (tableInfo != NULL) {
        code = qStreamSetTableList(tableInfo, uid, gid);
        if (code != TSDB_CODE_SUCCESS) {
          break;
        }
      }
      if (pTableList != NULL) {
        STableKeyInfo keyInfo = {.uid = uid, .groupId = gid};
        if (taosArrayPush(pTableList, &keyInfo) == NULL) {
          code = terrno;
          break;
        }
      }
      code = putRollupGroupValue(sStreamReaderInfo, gid, prefix, (int32_t)strlen(prefix));
      if (code != TSDB_CODE_SUCCESS) {
        break;
      }
    }
  }

end:
  blockDataDestroy(pFilterBlock);
  taosArrayDestroy(pFilterBlockList);
  taosArrayDestroyP(prefixes, NULL);
  destroyRollupPath(&rollupPath);
  taosMemoryFree(path);
  if (resolved == NULL) api->metaReaderFn.clearReader(&mr);
  return code;
}

static void freeRollupTags(void* item) { taosMemoryFree(((STUidTagInfo*)item)->pTagVal); }

static int32_t appendRollupGroups(SStreamTriggerReaderInfo* reader, SArray* sourceTables, SArray* output,
                                  StreamTableListInfo* tableInfo, SHashObj** paths, SArray* excluded) {
  int32_t code = 0, lino = 0;
  SArray* filterCols = NULL;
  SArray* cids = NULL;
  SArray* resolved = NULL;
  int32_t count = taosArrayGetSize(sourceTables);

  if (reader->requireLocalVtableRefs) {
    *paths = taosHashInit(TMAX(count, 1), taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT), true, HASH_NO_LOCK);
    if (!*paths) return terrno;
  }
  if (count == 0) return 0;
  if (reader->pTagCond != NULL) {
    TAOS_CHECK_EXIT(qGetColumnsFromNodeList(reader->pTagCond, false, &filterCols));
  }
  if (reader->requireLocalVtableRefs) {
    // Resolve the whole candidate list before a NULL path can exclude a child.
    TAOS_CHECK_EXIT(streamCollectTagCidsFromPartitionCols(reader->pRollupTagCols, &cids));
    for (int32_t i = 0; i < taosArrayGetSize(filterCols); ++i) {
      SColumnInfo* col = taosArrayGet(filterCols, i);
      if (col->colId >= 0 && taosArrayPush(cids, &col->colId) == NULL) TAOS_CHECK_EXIT(terrno);
    }
    taosArraySort(cids, compareInt16Val);
    taosArrayRemoveDuplicate(cids, compareInt16Val, NULL);
    resolved = taosArrayInit(count, sizeof(STUidTagInfo));
    if (resolved == NULL) TAOS_CHECK_EXIT(terrno);
    for (int32_t i = 0; i < count; ++i) {
      STableKeyInfo* table = taosArrayGet(sourceTables, i);
      STUidTagInfo   tag = {.uid = table->uid};
      if (taosArrayPush(resolved, &tag) == NULL) TAOS_CHECK_EXIT(terrno);
    }
    TAOS_CHECK_EXIT(reader->storageApi.metaFn.resolveVTableTagChain(reader->pVnode, reader->suid, resolved, cids, 0));
  }

  for (int32_t i = 0; i < count; ++i) {
    STableKeyInfo* table = taosArrayGet(sourceTables, i);
    size_t         before = taosArrayGetSize(output);
    TAOS_CHECK_EXIT(appendRollupGroupsForUid(reader, table->uid, output, tableInfo, filterCols,
                                             resolved ? taosArrayGet(resolved, i) : NULL, *paths));
    if (*paths && excluded && before == taosArrayGetSize(output) && !taosArrayPush(excluded, &table->uid)) {
      TAOS_CHECK_EXIT(terrno);
    }
  }

_exit:
  taosArrayDestroyEx(resolved, freeRollupTags);
  taosArrayDestroy(cids);
  taosArrayDestroy(filterCols);
  STREAM_PRINT_LOG_END(code, lino);
  return code;
}

static SHashObj* createPartitionInputMap(SHashLockTypeE lockType) {
  SHashObj* inputs = taosHashInit(8, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT), true, lockType);
  taosHashSetFreeFp(inputs, qDestroyStreamPartitionInputs);
  return inputs;
}

static int32_t generateTablistForStreamReader(SVnode* pVnode, SStreamTriggerReaderInfo* sStreamReaderInfo) {
  int32_t                   code = 0;
  int32_t                   lino = 0;
  SNodeList* groupNew = NULL;   
  void* pTableListInfo = NULL;

  if (!sStreamReaderInfo->isRollupReader) {
    STREAM_CHECK_RET_GOTO(nodesCloneList(sStreamReaderInfo->partitionCols, &groupNew));
    if (sStreamReaderInfo->requireLocalVtableRefs && streamHasPartitionTagExpr(groupNew, false)) {
      sStreamReaderInfo->tableList.partitionInputs = createPartitionInputMap(HASH_ENTRY_LOCK);
      STREAM_CHECK_NULL_GOTO(sStreamReaderInfo->tableList.partitionInputs, terrno);
    }
  }

  STREAM_CHECK_RET_GOTO(qStreamCreateTableListForReader(
      pVnode, sStreamReaderInfo->suid, sStreamReaderInfo->uid, sStreamReaderInfo->tableType, groupNew, true,
      sStreamReaderInfo->pTagCond, sStreamReaderInfo->pTagIndexCond, &sStreamReaderInfo->storageApi, &pTableListInfo,
      sStreamReaderInfo->isRollupReader ? NULL : sStreamReaderInfo->groupIdMap,
      sStreamReaderInfo->tableList.partitionInputs));

  if (sStreamReaderInfo->isRollupReader) {
    STREAM_CHECK_RET_GOTO(appendRollupGroups(sStreamReaderInfo, qStreamGetTableListArray(pTableListInfo), NULL,
                                             &sStreamReaderInfo->tableList, &sStreamReaderInfo->tableList.rollupPaths,
                                             NULL));
    logRollupGroupSummary(sStreamReaderInfo);
  } else {
    STREAM_CHECK_RET_GOTO(qTransformStreamTableList(sStreamReaderInfo, pTableListInfo, &sStreamReaderInfo->tableList));
  }

  void* pTask = sStreamReaderInfo->pTask;
  ST_TASK_DLOG("vgId:%d %s tablelist size:%" PRIzu, TD_VID(pVnode), __func__, taosArrayGetSize(sStreamReaderInfo->tableList.pTableList));
end:
  nodesDestroyList(groupNew);
  qStreamDestroyTableList(pTableListInfo);
  STREAM_PRINT_LOG_END(code, lino);
  return code;
}

static int32_t buildVTableInfoRsp(const SStreamMsgVTableInfo* rsp, void** data, size_t* size) {
  int32_t code = 0;
  int32_t lino = 0;
  void*   buf = NULL;
  int32_t len = tSerializeSStreamMsgVTableInfo(NULL, 0, rsp);
  STREAM_CHECK_CONDITION_GOTO(len <= 0, TSDB_CODE_INVALID_PARA);
  buf = rpcMallocCont(len);
  STREAM_CHECK_NULL_GOTO(buf, terrno);
  int32_t actLen = tSerializeSStreamMsgVTableInfo(buf, len, rsp);
  STREAM_CHECK_CONDITION_GOTO(actLen != len, TSDB_CODE_INVALID_PARA);
  *data = buf;
  *size = len;
  buf = NULL;
end:
  rpcFreeCont(buf);
  return code;
}

static int32_t buildTsRsp(const SStreamTsResponse* tsRsp, void** data, size_t* size) {
  int32_t code = 0;
  int32_t lino = 0;
  void*   buf = NULL;
  int32_t len = tSerializeSStreamTsResponse(NULL, 0, tsRsp);
  STREAM_CHECK_CONDITION_GOTO(len <= 0, TSDB_CODE_INVALID_PARA);
  buf = rpcMallocCont(len);
  STREAM_CHECK_NULL_GOTO(buf, terrno);
  int32_t actLen = tSerializeSStreamTsResponse(buf, len, tsRsp);
  STREAM_CHECK_CONDITION_GOTO(actLen != len, TSDB_CODE_INVALID_PARA);
  *data = buf;
  *size = len;
  buf = NULL;
end:
  rpcFreeCont(buf);
  return code;
}


static int32_t buildRsp(SSDataBlock* pBlock, void** data, size_t* size) {
  int32_t code = 0;
  int32_t lino = 0;
  void*   buf = NULL;
  STREAM_CHECK_CONDITION_GOTO(pBlock == NULL || pBlock->info.rows == 0, TSDB_CODE_SUCCESS);
  int32_t dataEncodeSize = blockGetEncodeSize(pBlock);
  STREAM_CHECK_CONDITION_GOTO(dataEncodeSize < 0,
                              terrno != TSDB_CODE_SUCCESS ? terrno : TSDB_CODE_INVALID_PARA);
  buf = rpcMallocCont(dataEncodeSize);
  STREAM_CHECK_NULL_GOTO(buf, terrno);
  int32_t actualLen = blockEncode(pBlock, buf, dataEncodeSize, taosArrayGetSize(pBlock->pDataBlock));
  STREAM_CHECK_CONDITION_GOTO(actualLen < 0, terrno);
  *data = buf;
  *size = dataEncodeSize;
  buf = NULL;
end:
  rpcFreeCont(buf);
  return code;
}

static int32_t buildArrayRsp(SArray* pBlockList, void** data, size_t* size) {
  int32_t code = 0;
  int32_t lino = 0;

  void*   buf = NULL;

  int32_t blockNum = 0;
  size_t  dataEncodeBufSize = 0;
  for(size_t i = 0; i < taosArrayGetSize(pBlockList); i++){
    SSDataBlock* pBlock = taosArrayGetP(pBlockList, i);
    if (pBlock == NULL || pBlock->info.rows == 0) continue;
    int32_t blockSize = blockGetEncodeSize(pBlock);
    STREAM_CHECK_CONDITION_GOTO(blockSize < 0,
                                terrno != TSDB_CODE_SUCCESS ? terrno : TSDB_CODE_INVALID_PARA);
    dataEncodeBufSize += blockSize;
    blockNum++;
  }
  buf = rpcMallocCont(INT_BYTES + dataEncodeBufSize);
  STREAM_CHECK_NULL_GOTO(buf, terrno);

  char* dataBuf = (char*)buf;
  *((int32_t*)(dataBuf)) = blockNum;
  dataBuf += INT_BYTES;
  for(size_t i = 0; i < taosArrayGetSize(pBlockList); i++){
    SSDataBlock* pBlock = taosArrayGetP(pBlockList, i);
    if (pBlock == NULL || pBlock->info.rows == 0) continue;
    int32_t actualLen = blockEncode(pBlock, dataBuf, dataEncodeBufSize, taosArrayGetSize(pBlock->pDataBlock));
    STREAM_CHECK_CONDITION_GOTO(actualLen < 0, terrno);
    dataBuf += actualLen;
  }
  *data = buf;
  *size = INT_BYTES + dataEncodeBufSize;
  buf = NULL;
end:
  rpcFreeCont(buf);
  return code;
}

static int32_t buildWalMetaBlock(SSDataBlock* pBlock, int8_t type, int64_t id, bool isVTable, int64_t uid,
                                 int64_t skey, int64_t ekey, int64_t ver, int64_t rows) {
  int32_t code = 0;
  int32_t lino = 0;
  int32_t index = 0;
  STREAM_CHECK_RET_GOTO(addColData(pBlock, index++, &type));
  if (!isVTable) {
    STREAM_CHECK_RET_GOTO(addColData(pBlock, index++, &id));
  }
  STREAM_CHECK_RET_GOTO(addColData(pBlock, index++, &uid));
  STREAM_CHECK_RET_GOTO(addColData(pBlock, index++, &skey));
  STREAM_CHECK_RET_GOTO(addColData(pBlock, index++, &ekey));
  STREAM_CHECK_RET_GOTO(addColData(pBlock, index++, &ver));
  STREAM_CHECK_RET_GOTO(addColData(pBlock, index++, &rows));

end:
  // STREAM_PRINT_LOG_END(code, lino)
  return code;
}

static int32_t buildWalMetaBlockNew(SSDataBlock* pBlock, int64_t id, int64_t skey, int64_t ekey, int64_t ver,
                                    int32_t rollupTbCount) {
  int32_t code = 0;
  int32_t lino = 0;
  STREAM_CHECK_RET_GOTO(addColData(pBlock, STREAM_WAL_META_GID_COL, &id));
  STREAM_CHECK_RET_GOTO(addColData(pBlock, STREAM_WAL_META_SKEY_COL, &skey));
  STREAM_CHECK_RET_GOTO(addColData(pBlock, STREAM_WAL_META_EKEY_COL, &ekey));
  STREAM_CHECK_RET_GOTO(addColData(pBlock, STREAM_WAL_META_VER_COL, &ver));
  if (blockDataGetNumOfCols(pBlock) > STREAM_WAL_META_ROLLUP_TBCOUNT_COL) {
    STREAM_CHECK_RET_GOTO(addColData(pBlock, STREAM_WAL_META_ROLLUP_TBCOUNT_COL, &rollupTbCount));
  }

end:
  return code;
}

static int32_t buildTableBlock(SSDataBlock* pBlock, int64_t id, int64_t ver, ETableBlockType type) {
  int32_t code = 0;
  int32_t lino = 0;
  int32_t index = 0;
  STREAM_CHECK_RET_GOTO(addColData(pBlock, index++, &id));
  STREAM_CHECK_RET_GOTO(addColData(pBlock, index++, &ver));
  STREAM_CHECK_RET_GOTO(addColData(pBlock, index++, &type));

end:
  return code;
}

static void buildTSchema(STSchema* pTSchema, int32_t ver, col_id_t colId, int8_t type, int32_t bytes) {
  pTSchema->numOfCols = 1;
  pTSchema->version = ver;
  pTSchema->columns[0].colId = colId;
  pTSchema->columns[0].type = type;
  pTSchema->columns[0].bytes = bytes;
}

static int32_t scanDeleteDataNew(SStreamTriggerReaderInfo* sStreamReaderInfo, SSTriggerWalNewRsp* rsp, void* data, int32_t len,
                              int64_t ver) {
  int32_t    code = 0;
  int32_t    lino = 0;
  SDecoder   decoder = {0};
  SDeleteRes req = {0};
  void* pTask = sStreamReaderInfo->pTask;

  req.uidList = taosArrayInit(0, sizeof(tb_uid_t));
  tDecoderInit(&decoder, data, len);
  STREAM_CHECK_RET_GOTO(tDecodeDeleteRes(&decoder, &req));
  STREAM_CHECK_CONDITION_GOTO((sStreamReaderInfo->tableType == TSDB_SUPER_TABLE && !sStreamReaderInfo->isVtableStream && req.suid != sStreamReaderInfo->suid), TDB_CODE_SUCCESS);

  for (int32_t i = 0; i < taosArrayGetSize(req.uidList); i++) {
    uint64_t* uid = taosArrayGet(req.uidList, i);
    STREAM_CHECK_NULL_GOTO(uid, terrno);
    uint64_t   id = 0;
    ST_TASK_DLOG("stream reader scan delete start data:uid %" PRIu64 ", skey %" PRIu64 ", ekey %" PRIu64, *uid, req.skey, req.ekey);
    if (!uidInTableListSet(sStreamReaderInfo, req.suid, *uid, &id, false)) continue;
    STREAM_CHECK_RET_GOTO(blockDataEnsureCapacity(rsp->deleteBlock, ((SSDataBlock*)rsp->deleteBlock)->info.rows + 1));
    STREAM_CHECK_RET_GOTO(buildWalMetaBlockNew(rsp->deleteBlock, id, req.skey, req.ekey, ver, 0));
    ((SSDataBlock*)rsp->deleteBlock)->info.rows++;
    rsp->totalRows++;
  }

end:
  taosArrayDestroy(req.uidList);
  tDecoderClear(&decoder);
  return code;
}

static int32_t createBlockForProcessMeta(SSDataBlock** pBlock) {
  int32_t code = 0;
  int32_t lino = 0;
  SArray* schemas = NULL;

  schemas = taosArrayInit(8, sizeof(SSchema));
  STREAM_CHECK_NULL_GOTO(schemas, terrno);

  int32_t index = 0;
  STREAM_CHECK_RET_GOTO(qStreamBuildSchema(schemas, TSDB_DATA_TYPE_BIGINT, LONG_BYTES, index++))  // gid non vtable/uid vtable
  STREAM_CHECK_RET_GOTO(qStreamBuildSchema(schemas, TSDB_DATA_TYPE_BIGINT, LONG_BYTES, index++))  // ver
  STREAM_CHECK_RET_GOTO(qStreamBuildSchema(schemas, TSDB_DATA_TYPE_TINYINT, CHAR_BYTES, index++))  // type

  STREAM_CHECK_RET_GOTO(createDataBlockForStream(schemas, pBlock));

end:
  taosArrayDestroy(schemas);
  return code;
}

static int32_t addOneRow(void** tmp, int64_t id, int64_t ver, ETableBlockType type) {
  int32_t  code = 0;
  int32_t  lino = 0;
  if (*tmp == NULL) {
    STREAM_CHECK_RET_GOTO(createBlockForProcessMeta((SSDataBlock**)tmp));
  }
  STREAM_CHECK_RET_GOTO(blockDataEnsureCapacity(*tmp, ((SSDataBlock*)(*tmp))->info.rows + 1));
  STREAM_CHECK_RET_GOTO(buildTableBlock(*tmp, id, ver, type));
  ((SSDataBlock*)(*tmp))->info.rows++;
  
end:
  return code;
}

int32_t addUidListToBlock(SArray* uidListAdd, void** block, int64_t ver, int32_t* totalRows, ETableBlockType type) {
  for (int32_t i = 0; i < taosArrayGetSize(uidListAdd); ++i) {
    uint64_t* uid = taosArrayGet(uidListAdd, i);
    if (uid == NULL) {
      continue;
    }
    int32_t code = addOneRow(block, *uid, ver, type);
    if (code != 0) {
      return code;
    }
    (*totalRows)++;
  }
  return 0;
}

static int32_t qStreamGetAddTable(SStreamTriggerReaderInfo* sStreamReaderInfo, SArray* tableListAdd, SArray* uidListAdd) {
  int32_t      code = 0;
  int32_t      lino = 0;
  if (uidListAdd == NULL) {
    return 0;
  }
  void* pTask = sStreamReaderInfo->pTask;
  
  taosRLockLatch(&sStreamReaderInfo->lock);
  int32_t totalSize = taosArrayGetSize(tableListAdd);
  for (int32_t i = 0; i < totalSize; ++i) {
    STableKeyInfo* info = taosArrayGet(tableListAdd, i);
    if (info == NULL) {
      continue;
    }
    if (taosHashGet(sStreamReaderInfo->tableList.uIdMap, &info->uid, LONG_BYTES) != NULL) {
      continue;
    }
    STREAM_CHECK_NULL_GOTO(taosArrayPush(uidListAdd, &info->uid), terrno);
    ST_TASK_WLOG("%s real add table to list for uid:%" PRId64, __func__, info->uid);
  }

end:
  taosRUnLockLatch(&sStreamReaderInfo->lock);
  return code;
}

static int32_t qStreamGetDelTable(SStreamTriggerReaderInfo* sStreamReaderInfo, SArray* tableListDel, SArray* uidListDel) {
  int32_t      code = 0;
  int32_t      lino = 0;
  if (uidListDel == NULL) {
    return 0;
  }
  void* pTask = sStreamReaderInfo->pTask;
  
  taosRLockLatch(&sStreamReaderInfo->lock);
  int32_t totalSize = taosArrayGetSize(tableListDel);
  for (int32_t i = 0; i < totalSize; ++i) {
    int64_t* uid = taosArrayGet(tableListDel, i);
    if (uid == NULL) {
      continue;
    }
    
    if (taosHashGet(sStreamReaderInfo->tableList.uIdMap, uid, LONG_BYTES) == NULL) {
      continue;
    }
    STREAM_CHECK_NULL_GOTO(taosArrayPush(uidListDel, uid), terrno);
    ST_TASK_WLOG("%s real del table from list for uid:%" PRId64, __func__, *uid);
  }

end:
  taosRUnLockLatch(&sStreamReaderInfo->lock);
  return code;
}

static int32_t scanDropTableNew(SStreamTriggerReaderInfo* sStreamReaderInfo, SSTriggerWalNewRsp* rsp, void* data, int32_t len,
                             int64_t ver) {
  int32_t  code = 0;
  int32_t  lino = 0;
  SDecoder decoder = {0};
  void* pTask = sStreamReaderInfo->pTask;
  SArray* uidList = NULL;
  SArray* uidListDel = NULL;
  SArray* uidListDelOutTbl = NULL;
  SVDropTbBatchReq req = {0};
  tDecoderInit(&decoder, data, len);
  STREAM_CHECK_RET_GOTO(tDecodeSVDropTbBatchReq(&decoder, &req));

  for (int32_t iReq = 0; iReq < req.nReqs; iReq++) {
    SVDropTbReq* pDropTbReq = req.pReqs + iReq;
    STREAM_CHECK_NULL_GOTO(pDropTbReq, TSDB_CODE_INVALID_PARA);
    uint64_t id = 0;
    if(!uidInTableListOrigin(sStreamReaderInfo, pDropTbReq->suid, pDropTbReq->uid, &id)) {
      continue;
    }

    if (sStreamReaderInfo->deleteOutTbl != 0) {
      if (uidListDelOutTbl == NULL) {
        uidListDelOutTbl = taosArrayInit(8, sizeof(tb_uid_t));
        STREAM_CHECK_NULL_GOTO(uidListDelOutTbl, terrno);
      }
      STREAM_CHECK_NULL_GOTO(taosArrayPush(uidListDelOutTbl, &pDropTbReq->uid), terrno);
    }
    if (sStreamReaderInfo->isVtableStream) {
      if (uidList == NULL) {
        uidList = taosArrayInit(8, sizeof(tb_uid_t));
        STREAM_CHECK_NULL_GOTO(uidList, terrno);
      }
      STREAM_CHECK_NULL_GOTO(taosArrayPush(uidList, &pDropTbReq->uid), terrno);
    }

    ST_TASK_DLOG("stream reader scan drop uid %" PRId64 ", id %" PRIu64, pDropTbReq->uid, id);
  }
  STREAM_CHECK_RET_GOTO(addUidListToBlock(uidListDelOutTbl, &rsp->tableBlock, ver, &rsp->totalRows, TABLE_BLOCK_DROP));

  if (sStreamReaderInfo->isVtableStream) {
    uidListDel = taosArrayInit(8, sizeof(tb_uid_t));
    STREAM_CHECK_NULL_GOTO(uidListDel, terrno);
    STREAM_CHECK_RET_GOTO(qStreamGetDelTable(sStreamReaderInfo, uidList, uidListDel));
    STREAM_CHECK_RET_GOTO(addUidListToBlock(uidListDel, &rsp->tableBlock, ver, &rsp->totalRows, TABLE_BLOCK_RETIRE));
  }

  SHashObj* registrations = sStreamReaderInfo->isRollupReader ? sStreamReaderInfo->tableList.rollupPaths
                                                              : sStreamReaderInfo->tableList.partitionInputs;
  if (registrations && ver > sStreamReaderInfo->tableList.version) {
    // Historical table entries still serve WAL replay. Retire only the live registration and its cached mapping.
    SStreamVTableInfoCache* cache = sStreamReaderInfo->vtbCache;
    if (cache) taosWLockLatch(&cache->lock);
    taosWLockLatch(&sStreamReaderInfo->lock);
    for (int32_t i = 0; i < req.nReqs; ++i) {
      SVDropTbReq* drop = &req.pReqs[i];
      if (matchTriggerTable(sStreamReaderInfo, drop->suid, drop->uid) &&
          taosHashRemove(registrations, &drop->uid, sizeof(drop->uid)) == 0 && cache) {
        (void)streamCacheEvictInactiveGroup(sStreamReaderInfo, drop->uid);
      }
    }
    taosWUnLockLatch(&sStreamReaderInfo->lock);
    if (cache) taosWUnLockLatch(&cache->lock);
  }

end:
  taosArrayDestroy(uidList);
  taosArrayDestroy(uidListDel);
  taosArrayDestroy(uidListDelOutTbl);
  tDecoderClear(&decoder);
  return code;
}

static int32_t qStreamModifyTableList(SStreamTriggerReaderInfo* sStreamReaderInfo, SArray* tableListAdd,
                                      SArray* tableListDel, int64_t version, SHashObj* groupKeys,
                                      SHashObj* partitionInputs) {
  int32_t    code = 0;
  int32_t    lino = 0;
  void*      pTask = sStreamReaderInfo->pTask;
  SSHashObj* removedUidMap = NULL;

  if (isRollupMultiReader(sStreamReaderInfo) ||
      (sStreamReaderInfo->requireLocalVtableRefs && sStreamReaderInfo->isRollupReader)) {
    removedUidMap = tSimpleHashInit(8, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT));
    if (removedUidMap == NULL) {
      return terrno;
    }
  }

  taosWLockLatch(&sStreamReaderInfo->lock);
  int32_t totalSize = tableListDel == NULL ? 0 : taosArrayGetSize(tableListDel);
  for (int32_t i = 0; i < totalSize; ++i) {
    int64_t* uid = taosArrayGet(tableListDel, i);
    if (uid == NULL) {
      continue;
    }
    STREAM_CHECK_RET_GOTO(qStreamRemoveTableListAtVersion(&sStreamReaderInfo->tableList, *uid, version));
    if (sStreamReaderInfo->tableList.rollupPaths && !taosHashGet(groupKeys, uid, sizeof(*uid))) {
      STREAM_CHECK_RET_GOTO(qStreamRemoveRegisteredUid(sStreamReaderInfo->tableList.rollupPaths, *uid));
    }
  }

  totalSize = tableListAdd == NULL ? 0 : taosArrayGetSize(tableListAdd);
  for (int32_t i = 0; i < totalSize; ++i) {
    STableKeyInfo* info = taosArrayGet(tableListAdd, i);
    if (info == NULL) {
      continue;
    }
    int ret = cacheTagAtVersion(sStreamReaderInfo->pVnode, sStreamReaderInfo->pTableMetaCacheTrigger,
                                sStreamReaderInfo->pExprInfoTriggerTag, sStreamReaderInfo->numOfExprTriggerTag,
                                &sStreamReaderInfo->storageApi, info->uid, version, 0, NULL);
    if (ret != 0) {
      ST_TASK_WLOG("%s cacheTag trigger failed for uid:%" PRId64 ",code:%d", __func__, info->uid, ret);
      if (ret == TSDB_CODE_PAR_TABLE_NOT_EXIST) {
        continue;
      }
      code = ret;
      goto end;
    }
    ret = cacheTagAtVersion(sStreamReaderInfo->pVnode, sStreamReaderInfo->pTableMetaCacheCalc,
                            sStreamReaderInfo->pExprInfoCalcTag, sStreamReaderInfo->numOfExprCalcTag,
                            &sStreamReaderInfo->storageApi, info->uid, version, 0, NULL);
    if (ret != 0) {
      ST_TASK_WLOG("%s cacheTag calc failed for uid:%" PRId64 ",code:%d", __func__, info->uid, ret);
      if (ret == TSDB_CODE_PAR_TABLE_NOT_EXIST) {
        continue;
      }
      code = ret;
      goto end;
    }
    if (removedUidMap == NULL) {
      STREAM_CHECK_RET_GOTO(qStreamRemoveTableListAtVersion(&sStreamReaderInfo->tableList, info->uid, version));
    } else if (tSimpleHashGet(removedUidMap, &info->uid, LONG_BYTES) == NULL) {
      STREAM_CHECK_RET_GOTO(qStreamRemoveTableListAtVersion(&sStreamReaderInfo->tableList, info->uid, version));
      STREAM_CHECK_RET_GOTO(tSimpleHashPut(removedUidMap, &info->uid, LONG_BYTES, &info->uid, LONG_BYTES));
    }
    STREAM_CHECK_RET_GOTO(qStreamSetTableList(&sStreamReaderInfo->tableList, info->uid, info->groupId));
    SArray* entries = sStreamReaderInfo->tableList.pTableList;
    SStreamTableKeyInfo* table = taosArrayGetP(entries, taosArrayGetSize(entries) - 1);
    STREAM_CHECK_NULL_GOTO(table, TSDB_CODE_INTERNAL_ERROR);
    table->addedVersion = version;
    if (partitionInputs) {
      SStreamPartitionInputs* saved = taosHashGet(partitionInputs, &info->uid, sizeof(info->uid));
      code = saved ? taosHashPut(sStreamReaderInfo->tableList.partitionInputs, &info->uid, sizeof(info->uid), saved,
                                 sizeof(*saved))
                   : TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
      if (code) {
        (void)qStreamRemoveTableListAtVersion(&sStreamReaderInfo->tableList, info->uid, version);
        goto end;
      }
      *saved = (SStreamPartitionInputs){0};
    }
    if (groupKeys && !sStreamReaderInfo->isRollupReader) {
      SArray** values = taosHashGet(groupKeys, &info->groupId, sizeof(info->groupId));
      code = values ? taosHashPut(sStreamReaderInfo->groupIdMap, &info->groupId, sizeof(info->groupId), values,
                                  sizeof(*values))
                    : TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
      if (code) {
        (void)qStreamRemoveTableListAtVersion(&sStreamReaderInfo->tableList, info->uid, version);
        goto end;
      }
      *values = NULL;  // live groupIdMap owns the values after this point
    }
  }

  void* path = NULL;
  while (sStreamReaderInfo->isRollupReader && (path = taosHashIterate(groupKeys, path))) {
    int64_t* uid = taosHashGetKey(path, NULL);
    code = taosHashPut(sStreamReaderInfo->tableList.rollupPaths, uid, sizeof(*uid), path, taosHashGetValueSize(path));
    if (code) {
      taosHashCancelIterate(groupKeys, path);
      goto end;
    }
    ++sStreamReaderInfo->rollupRegistrationGeneration;
  }

end:
  taosWUnLockLatch(&sStreamReaderInfo->lock);
  // SET TAG can exclude a previously active UID. Recheck its live registration after releasing the
  // reader latch so cacheTagAtVersion and other metadata reads above never hold the cache latch.
  if (taosArrayGetSize(tableListDel) && sStreamReaderInfo->vtbCache &&
      (sStreamReaderInfo->isVtableStream || sStreamReaderInfo->tableList.partitionInputs ||
       sStreamReaderInfo->tableList.rollupPaths)) {
    taosWLockLatch(&sStreamReaderInfo->vtbCache->lock);
    taosRLockLatch(&sStreamReaderInfo->lock);
    for (int32_t i = 0; i < taosArrayGetSize(tableListDel); ++i) {
      int64_t* uid = taosArrayGet(tableListDel, i);
      if (uid) (void)streamCacheEvictInactiveGroup(sStreamReaderInfo, *uid);
    }
    taosRUnLockLatch(&sStreamReaderInfo->lock);
    taosWUnLockLatch(&sStreamReaderInfo->vtbCache->lock);
  }
  tSimpleHashCleanup(removedUidMap);
  return code;
}

#if defined(BUILD_TEST)
int32_t vnodeStreamTestRemoveVtableMember(SStreamTriggerReaderInfo *reader, int64_t uid, int64_t version) {
  if (reader == NULL) return TSDB_CODE_INVALID_PARA;
  SArray *tableListDel = taosArrayInit(1, sizeof(int64_t));
  if (tableListDel == NULL) return terrno;
  int32_t code = taosArrayPush(tableListDel, &uid) == NULL ? terrno : TSDB_CODE_SUCCESS;
  if (code == TSDB_CODE_SUCCESS) {
    code = qStreamModifyTableList(reader, NULL, tableListDel, version, NULL, NULL);
  }
  taosArrayDestroy(tableListDel);
  return code;
}
#endif

static int32_t processTableList(SStreamTriggerReaderInfo* sStreamReaderInfo, SArray* uidList, int64_t version,
                                SArray** tableList, SHashObj** groupKeys, SHashObj** partitionInputs) {
  int32_t code = 0;
  int32_t lino = 0;
  SNodeList* groupNew = NULL;
  SArray*    sourceTableList = NULL;

  if (taosArrayGetSize(uidList) == 0) {
    return 0;
  }

  SHashObj* values = NULL;
  if (!sStreamReaderInfo->isRollupReader) {
    STREAM_CHECK_RET_GOTO(nodesCloneList(sStreamReaderInfo->partitionCols, &groupNew));
    values = sStreamReaderInfo->groupIdMap;
    if (sStreamReaderInfo->tableList.partitionInputs) {
      *partitionInputs = createPartitionInputMap(HASH_NO_LOCK);
      STREAM_CHECK_NULL_GOTO(*partitionInputs, terrno);
    }
    // The UID does not change when a companion key changes. A deferred WAL
    // page must leave the registered values visible until its table-list update.
    if (sStreamReaderInfo->requireLocalVtableRefs && sStreamReaderInfo->groupByTbname && LIST_LENGTH(groupNew) > 1) {
      *groupKeys = qStreamCreateGroupValueMap(HASH_NO_LOCK);
      STREAM_CHECK_NULL_GOTO(*groupKeys, terrno);
      values = *groupKeys;
    }
  }
  STREAM_CHECK_RET_GOTO(qStreamFilterTableListForReader(
      sStreamReaderInfo->pVnode, uidList, version, groupNew, sStreamReaderInfo->pTagCond,
      sStreamReaderInfo->pTagIndexCond, &sStreamReaderInfo->storageApi, values, sStreamReaderInfo->suid,
      sStreamReaderInfo->isRollupReader ? &sourceTableList : tableList, *partitionInputs));
  if (sStreamReaderInfo->isRollupReader) {
    SArray* output = taosArrayInit(taosArrayGetSize(sourceTableList), sizeof(STableKeyInfo));
    STREAM_CHECK_NULL_GOTO(output, terrno);
    code = appendRollupGroups(sStreamReaderInfo, sourceTableList, output, NULL, groupKeys, uidList);
    if (code != 0) {
      taosArrayDestroy(output);
      goto end;
    }
    *tableList = output;
  }

end:
  nodesDestroyList(groupNew);
  taosArrayDestroy(sourceTableList);
  return code;
}

static int32_t scanCreateTableNew(SStreamTriggerReaderInfo* sStreamReaderInfo, SSTriggerWalNewRsp* rsp, void* data, int32_t len,
                             int64_t ver) {
  int32_t  code = 0;
  int32_t  lino = 0;
  SDecoder decoder = {0};
  SArray*  uidList = NULL;
  SArray*  tableList = NULL;
  SHashObj* groupKeys = NULL;
  SHashObj* partitionInputs = NULL;
  SArray*  uidListAdd = NULL;
  void* pTask = sStreamReaderInfo->pTask;

  SVCreateTbBatchReq req = {0};
  tDecoderInit(&decoder, data, len);
  
  STREAM_CHECK_RET_GOTO(tDecodeSVCreateTbBatchReq(&decoder, &req));

  uidList = taosArrayInit(8, sizeof(tb_uid_t));
  STREAM_CHECK_NULL_GOTO(uidList, terrno);

  if (sStreamReaderInfo->isVtableStream) {
    uidListAdd = taosArrayInit(8, sizeof(tb_uid_t));
    STREAM_CHECK_NULL_GOTO(uidListAdd, terrno);
  }

  SVCreateTbReq* pCreateReq = NULL;
  for (int32_t iReq = 0; iReq < req.nReqs; iReq++) {
    pCreateReq = req.pReqs + iReq;
    if (!needReLoadTableList(sStreamReaderInfo, pCreateReq->type, pCreateReq->ctb.suid, pCreateReq->uid, false)) {
      ST_TASK_DLOG("stream reader scan create table jump, %s", pCreateReq->name);
      continue;
    }
    ST_TASK_ILOG("stream reader scan create table %s", pCreateReq->name);
    STREAM_CHECK_NULL_GOTO(taosArrayPush(uidList, &pCreateReq->uid), terrno);
  }

  STREAM_CHECK_RET_GOTO(processTableList(sStreamReaderInfo, uidList, ver, &tableList, &groupKeys, &partitionInputs));
  STREAM_CHECK_RET_GOTO(qStreamGetAddTable(sStreamReaderInfo, tableList, uidListAdd));
  if (sStreamReaderInfo->isVtableStream) {
    STREAM_CHECK_RET_GOTO(addUidListToBlock(uidListAdd, &rsp->tableBlock, ver, &rsp->totalRows, TABLE_BLOCK_ADD));
  }

  STREAM_CHECK_RET_GOTO(qStreamModifyTableList(sStreamReaderInfo, tableList, uidList, ver, groupKeys, partitionInputs));
end:
  taosArrayDestroy(uidList);
  taosArrayDestroy(uidListAdd);
  taosArrayDestroy(tableList);
  taosHashCleanup(groupKeys);
  taosHashCleanup(partitionInputs);
  tDeleteSVCreateTbBatchReq(&req);
  tDecoderClear(&decoder);
  return code;
}

static int32_t processAutoCreateTableNew(SStreamTriggerReaderInfo* sStreamReaderInfo, SVCreateTbReq* pCreateReq,
                                         int64_t ver, bool* pFilteredOut) {
  int32_t  code = 0;
  int32_t  lino = 0;
  void*    pTask = sStreamReaderInfo->pTask;
  SArray*  uidList = NULL;
  SArray*  tableList = NULL;
  SHashObj* groupKeys = NULL;
  SHashObj* partitionInputs = NULL;

  ST_TASK_DLOG("%s start, name:%s uid:%"PRId64, __func__, pCreateReq->name, pCreateReq->uid);
  if (!needReLoadTableList(sStreamReaderInfo, pCreateReq->type, pCreateReq->ctb.suid, pCreateReq->uid, false) ||
      ignoreMetaChange(pTask, sStreamReaderInfo->tableList.version, ver)) {
    ST_TASK_DLOG("stream reader scan auto create table jump, %s", pCreateReq->name);
    goto end;
  }
  uidList = taosArrayInit(8, sizeof(tb_uid_t));
  STREAM_CHECK_NULL_GOTO(uidList, terrno);
  STREAM_CHECK_NULL_GOTO(taosArrayPush(uidList, &pCreateReq->uid), terrno);
  ST_TASK_DLOG("stream reader scan auto create table %s", pCreateReq->name);

  STREAM_CHECK_RET_GOTO(processTableList(sStreamReaderInfo, uidList, ver, &tableList, &groupKeys, &partitionInputs));
  if (pFilteredOut != NULL) {
    *pFilteredOut = sStreamReaderInfo->pTagCond != NULL && !sStreamReaderInfo->isRollupReader &&
                    taosArrayGetSize(tableList) == 0;
  }
  STREAM_CHECK_RET_GOTO(qStreamModifyTableList(sStreamReaderInfo, tableList, uidList, ver, groupKeys, partitionInputs));
end:
  taosArrayDestroy(uidList);
  taosArrayDestroy(tableList);
  taosHashCleanup(groupKeys);
  taosHashCleanup(partitionInputs);
  return code;
}

static int32_t processNotifyTableNew(SStreamTriggerReaderInfo* pReader, SVCreateTbReq* pCreateReq, int64_t ver) {
  if (!needReLoadTableList(pReader, pCreateReq->type, pCreateReq->ctb.suid, pCreateReq->uid, false)) {
    return TSDB_CODE_SUCCESS;
  }
  SVnode* pVnode = pReader->pVnode;
  int64_t generation = atomic_load_64(&pVnode->pMeta->tableEntryGen);
  bool excluded = false;
  taosRLockLatch(&pReader->lock);
  for (size_t slot = 0; slot < ARRAY_SIZE(pReader->excludedNotifyTables); ++slot) {
    if (pReader->excludedNotifyTables[slot].uid == pCreateReq->uid &&
        pReader->excludedNotifyTables[slot].metaGeneration == generation &&
        pReader->excludedNotifyTables[slot].checkedWalVersion <= ver) {
      excluded = true;
      break;
    }
  }
  taosRUnLockLatch(&pReader->lock);
  if (excluded && generation == atomic_load_64(&pVnode->pMeta->tableEntryGen)) return TSDB_CODE_SUCCESS;

  bool filteredOut = false;
  int32_t code = processAutoCreateTableNew(pReader, pCreateReq, ver, &filteredOut);
  SMetaInfo current = {0};
  if (code == TSDB_CODE_SUCCESS && filteredOut &&
      metaGetInfo(pVnode->pMeta, pCreateReq->uid, &current, NULL) == TSDB_CODE_SUCCESS &&
      current.version <= ver && generation == atomic_load_64(&pVnode->pMeta->tableEntryGen)) {
    taosWLockLatch(&pReader->lock);
    size_t slot = pReader->nextExcludedNotifyTable++ % ARRAY_SIZE(pReader->excludedNotifyTables);
    pReader->excludedNotifyTables[slot].uid = pCreateReq->uid;
    pReader->excludedNotifyTables[slot].metaGeneration = generation;
    pReader->excludedNotifyTables[slot].checkedWalVersion = ver;
    taosWUnLockLatch(&pReader->lock);
    void* pTask = pReader->pTask;
    ST_TASK_DLOG("cached notification tag exclusion, uid:%" PRId64 ", version:%" PRId64, pCreateReq->uid, ver);
  }
  return code;
}

static bool isColIdInList(SNodeList* colList, col_id_t cid){
  int32_t  code = 0;
  int32_t  lino = 0;
  SNode*  nodeItem = NULL;
  FOREACH(nodeItem, colList) {
    SNode*           pNode = ((STargetNode*)nodeItem)->pExpr;
    if (nodeType(pNode) == QUERY_NODE_COLUMN) {
      SColumnNode*     valueNode = (SColumnNode*)(pNode);
      if (cid == valueNode->colId) {
        return true;
      }
    }
  }
end:
  return false;
}

static bool isAlteredTable(int8_t action, ETableType tbType) {
  if (action == TSDB_ALTER_TABLE_UPDATE_MULTI_TABLE_TAG_VAL && tbType == TSDB_CHILD_TABLE) {
    return true;
  } else if (action == TSDB_ALTER_TABLE_UPDATE_CHILD_TABLE_TAG_VAL && tbType == TSDB_SUPER_TABLE) {
    return true;
  } else if ((action == TSDB_ALTER_TABLE_ALTER_COLUMN_REF || action == TSDB_ALTER_TABLE_REMOVE_COLUMN_REF) && 
     (tbType == TSDB_VIRTUAL_CHILD_TABLE || tbType == TSDB_VIRTUAL_NORMAL_TABLE)) {
    return true;
  }
  return false;
}

void getAlterColId(void* pVnode, int64_t uid, const char* colName, col_id_t* colId) {
  SSchemaWrapper *pSchema = metaGetTableSchema(((SVnode *)pVnode)->pMeta, uid, -1, 1, NULL, 0, false);
  if (pSchema == NULL) {
    return;
  }
  for (int32_t i = 0; i < pSchema->nCols; i++) {
    if (strncmp(pSchema->pSchema[i].name, colName, TSDB_COL_NAME_LEN) == 0) {
      *colId = pSchema->pSchema[i].colId;
      break;
    }
  }
  tDeleteSchemaWrapper(pSchema);
  return;
}

// Handle TSDB_ALTER_TABLE_ALTER_COLUMN_REF and TSDB_ALTER_TABLE_REMOVE_COLUMN_REF
static int32_t scanAlterTableColumnRef(SStreamTriggerReaderInfo* sStreamReaderInfo, SSTriggerWalNewRsp* rsp, 
                                       SVAlterTbReq* pReq, uint64_t uid, int64_t ver) {
  int32_t code = 0;
  int32_t lino = 0;
  void* pTask = sStreamReaderInfo->pTask;
  SArray* uidListAdd = NULL;

  uidListAdd = taosArrayInit(8, sizeof(tb_uid_t));
  STREAM_CHECK_NULL_GOTO(uidListAdd, terrno);

  uint64_t id = 0;
  STREAM_CHECK_CONDITION_GOTO(!uidInTableListOrigin(sStreamReaderInfo, sStreamReaderInfo->suid, uid, &id), TDB_CODE_SUCCESS);

  col_id_t colId = 0;
  getAlterColId(sStreamReaderInfo->pVnode, uid, pReq->colName, &colId);
  if (atomic_load_8(&sStreamReaderInfo->isVtableOnlyTs) == 0 && !isColIdInList(sStreamReaderInfo->triggerCols, colId)) {
    ST_TASK_ILOG("stream reader scan alter table %s, colId %d not in trigger cols", pReq->tbName, colId);
    goto end;
  }

  STREAM_CHECK_NULL_GOTO(taosArrayPush(uidListAdd, &uid), terrno);
  STREAM_CHECK_RET_GOTO(addUidListToBlock(uidListAdd, &rsp->tableBlock, ver, &rsp->totalRows, TABLE_BLOCK_ADD));

  ST_TASK_DLOG("stream reader scan alter table column ref %s", pReq->tbName);

end:
  taosArrayDestroy(uidListAdd);
  STREAM_PRINT_LOG_END_WITHID(code, lino);
  return code;
}

static int32_t checkAlter(SStreamTriggerReaderInfo* sStreamReaderInfo, char* tbName, int8_t action, uint64_t *uid) {
  int32_t  code = 0;
  int32_t  lino = 0;
  ETableType tbType = 0;
  uint64_t suid = 0;

  STREAM_CHECK_RET_GOTO(metaGetTableTypeSuidByName(sStreamReaderInfo->pVnode, tbName, &tbType, &suid, 0));
  STREAM_CHECK_CONDITION_GOTO(!isAlteredTable(action, tbType), TDB_CODE_SUCCESS);
  STREAM_CHECK_CONDITION_GOTO(suid != sStreamReaderInfo->suid, TDB_CODE_SUCCESS);
  if (action == TSDB_ALTER_TABLE_UPDATE_CHILD_TABLE_TAG_VAL) {
    *uid = suid;
    goto end;
  }
  STREAM_CHECK_RET_GOTO(metaGetTableUidByName(sStreamReaderInfo->pVnode, tbName, uid, 0));

end:
  return code;
}

static SArray* getTableListForAlterSuperTable(SStreamTriggerReaderInfo* sStreamReaderInfo, SVAlterTbReq* pReq,
                                             bool stopAtFirst) {
  int32_t code = 0;
  int32_t lino = 0;
  void* pTask = sStreamReaderInfo->pTask;
  SArray* uidList = taosArrayInit(8, sizeof(tb_uid_t));
  STREAM_CHECK_NULL_GOTO(uidList, terrno);
  if (stopAtFirst && sStreamReaderInfo->tableType == TD_CHILD_TABLE && taosArrayGetSize(pReq->tables) > 1) {
    char sourceName[TSDB_TABLE_NAME_LEN + VARSTR_HEADER_SIZE] = {0};
    if (metaGetTableNameByUid(sStreamReaderInfo->pVnode, sStreamReaderInfo->uid, sourceName, 0) == 0) {
      for (int32_t index = 0; index < taosArrayGetSize(pReq->tables); ++index) {
        SUpdateTableTagVal* table = taosArrayGet(pReq->tables, index);
        if (strlen(table->tbName) != varDataLen(sourceName) ||
            memcmp(table->tbName, varDataVal(sourceName), varDataLen(sourceName)) != 0) continue;
        uint64_t uid = 0;
        if (checkAlter(sStreamReaderInfo, table->tbName, pReq->action, &uid) == 0 && uid == sStreamReaderInfo->uid) {
          STREAM_CHECK_NULL_GOTO(taosArrayPush(uidList, &uid), terrno);
          goto end;
        }
      }
    }
  }
  for (int32_t i = 0; i < taosArrayGetSize(pReq->tables); i++) {
    SUpdateTableTagVal *pTable = taosArrayGet(pReq->tables, i);
    uint64_t uid = 0;
    code = checkAlter(sStreamReaderInfo, pTable->tbName, pReq->action, &uid);
    if (code == TSDB_CODE_PAR_TABLE_NOT_EXIST || uid == 0) {
      code = 0;
      ST_TASK_WLOG("stream reader scan alter ctable table %s does not exist, %s %"PRIu64, pTable->tbName, __func__, uid);
      continue;
    }
    STREAM_CHECK_RET_GOTO(code);
    STREAM_CHECK_NULL_GOTO(taosArrayPush(uidList, (const void *)&uid), terrno);
    if (stopAtFirst && (sStreamReaderInfo->tableType != TD_CHILD_TABLE || uid == sStreamReaderInfo->uid)) break;
  }

end:
  if (code != 0) {
    ST_TASK_ELOG("%s failed,code:%d", __func__, code);
    taosArrayDestroy(uidList);
    uidList = NULL;
  }
  return uidList;
}

static int32_t queueChangedGroupColRefresh(SStreamTriggerReaderInfo* pReader, SArray* tableList) {
  int32_t   code = TSDB_CODE_SUCCESS;
  SHashObj* seenGids = NULL;

  if (pReader->pendingGroupColRefresh == NULL || tableList == NULL) {
    return TSDB_CODE_SUCCESS;
  }

  seenGids = taosHashInit(TMAX(taosArrayGetSize(tableList), 1), taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT),
                          false, HASH_NO_LOCK);
  if (seenGids == NULL) {
    return terrno;
  }

  for (int32_t i = 0; i < taosArrayGetSize(tableList); ++i) {
    STableKeyInfo* pInfo = taosArrayGet(tableList, i);
    if (pInfo != NULL && pReader->tableType == TD_CHILD_TABLE && pInfo->uid != pReader->uid) continue;
    if (pInfo == NULL || taosHashGet(seenGids, &pInfo->groupId, sizeof(pInfo->groupId)) != NULL) {
      continue;
    }
    uint8_t seen = 1;
    code = taosHashPut(seenGids, &pInfo->groupId, sizeof(pInfo->groupId), &seen, sizeof(seen));
    if (code != TSDB_CODE_SUCCESS) {
      goto end;
    }
    if (taosArrayPush(pReader->pendingGroupColRefresh, &pInfo->groupId) == NULL) {
      code = terrno;
      goto end;
    }
  }

end:
  taosHashCleanup(seenGids);
  return code;
}

// Handle TSDB_ALTER_TABLE_UPDATE_CHILD_TABLE_TAG_VAL and TSDB_ALTER_TABLE_UPDATE_MULTI_TABLE_TAG_VAL
static int32_t scanAlterTableTagVal(SStreamTriggerReaderInfo* sStreamReaderInfo, SSTriggerWalNewRsp* rsp,
                                    SArray* uidList, int64_t ver) {
  int32_t code = 0;
  int32_t lino = 0;
  void* pTask = sStreamReaderInfo->pTask;
  SArray* uidListAdd = NULL;
  SArray* uidListDel = NULL;
  SArray* tableList = NULL;
  SHashObj* groupKeys = NULL;
  SHashObj* partitionInputs = NULL;

  if (sStreamReaderInfo->isVtableStream) {
    uidListAdd = taosArrayInit(8, sizeof(tb_uid_t));
    STREAM_CHECK_NULL_GOTO(uidListAdd, terrno);
  }

  uidListDel = taosArrayInit(8, sizeof(tb_uid_t));
  STREAM_CHECK_NULL_GOTO(uidListDel, terrno);

  STREAM_CHECK_RET_GOTO(processTableList(sStreamReaderInfo, uidList, ver, &tableList, &groupKeys, &partitionInputs));
  STREAM_CHECK_RET_GOTO(qStreamGetDelTable(sStreamReaderInfo, uidList, uidListDel));

  if (rsp->checkAlter && taosArrayGetSize(uidListDel) > 0 && rsp->totalDataRows > 0) {
    rsp->needReturn = true;
    rsp->ver--;
    ST_TASK_DLOG("%s stream reader scan alter table need return data", __func__);
    goto end;
  }

  STREAM_CHECK_RET_GOTO(qStreamGetAddTable(sStreamReaderInfo, tableList, uidListAdd));
  if (sStreamReaderInfo->isVtableStream) {
    STREAM_CHECK_RET_GOTO(addUidListToBlock(uidListAdd, &rsp->tableBlock, ver, &rsp->totalRows, TABLE_BLOCK_ADD));
    STREAM_CHECK_RET_GOTO(addUidListToBlock(uidListDel, &rsp->tableBlock, ver, &rsp->totalRows, TABLE_BLOCK_RETIRE));
  }
  STREAM_CHECK_RET_GOTO(qStreamModifyTableList(sStreamReaderInfo, tableList, uidList, ver, groupKeys, partitionInputs));

  int32_t pendingBefore = taosArrayGetSize(sStreamReaderInfo->pendingGroupColRefresh);
  if (pendingBefore == 0) {
    sStreamReaderInfo->groupColRefreshVerTime = rsp->verTime;
  }
  STREAM_CHECK_RET_GOTO(queueChangedGroupColRefresh(sStreamReaderInfo, tableList));

  ST_TASK_DLOG("%s stream reader scan alter table tag val", __func__);

end:
  taosArrayDestroy(uidListAdd);
  taosArrayDestroy(uidListDel);
  taosArrayDestroy(tableList);
  taosHashCleanup(groupKeys);
  taosHashCleanup(partitionInputs);
  STREAM_PRINT_LOG_END_WITHID(code, lino);
  return code;
}

enum { STREAM_GROUP_REFRESH_SCAN_QUANTUM = 256 };

static void closeBulkGroupColRefresh(SStreamTriggerReaderInfo* pReader) {
  if (pReader->groupColRefreshCursor != NULL) {
    metaCloseCtbCursor(pReader->groupColRefreshCursor);
    pReader->groupColRefreshCursor = NULL;
  }
}

static int32_t continueBulkGroupColRefresh(SStreamTriggerReaderInfo* pReader, SSTriggerWalNewRsp* pRsp, bool* pDone) {
  int32_t     code = TSDB_CODE_SUCCESS;
  int32_t     lino = 0;
  void*       pTask = pReader->pTask;
  SArray*     changedUids = NULL;
  SMetaReader metaReader = {0};
  bool        readerInitialized = false;
  bool        done = false;

  *pDone = pReader->groupColRefreshCursor == NULL;
  if (*pDone) {
    return TSDB_CODE_SUCCESS;
  }

  changedUids = taosArrayInit(16, sizeof(tb_uid_t));
  STREAM_CHECK_NULL_GOTO(changedUids, terrno);

  while (!done) {
    taosArrayClear(changedUids);
    if (pReader->groupColRefreshCursor->paused) {
      code = metaResumeCtbCursor(pReader->groupColRefreshCursor, 0);
      if (code != TSDB_CODE_SUCCESS) {
        goto end;
      }
    }
    metaReaderDoInit(&metaReader, ((SVnode*)pReader->pVnode)->pMeta, META_READER_NOLOCK, 0);
    readerInitialized = true;

    for (int32_t scanned = 0; scanned < STREAM_GROUP_REFRESH_SCAN_QUANTUM; ++scanned) {
      tb_uid_t uid = metaCtbCursorNext(pReader->groupColRefreshCursor);
      if (uid == 0) {
        done = true;
        break;
      }
      code = metaGetTableEntryByVersion(&metaReader, pReader->groupColRefreshVer, uid);
      if (code == TSDB_CODE_PAR_TABLE_NOT_EXIST) {
        code = TSDB_CODE_SUCCESS;
        continue;
      }
      STREAM_CHECK_RET_GOTO(code);
      STREAM_CHECK_NULL_GOTO(taosArrayPush(changedUids, &uid), terrno);
    }

    metaReaderClear(&metaReader);
    readerInitialized = false;
    metaPauseCtbCursor(pReader->groupColRefreshCursor);

    if (taosArrayGetSize(changedUids) > 0) {
      code = scanAlterTableTagVal(pReader, pRsp, changedUids, pReader->groupColRefreshVer);
      STREAM_CHECK_RET_GOTO(code);
    }
    if (done || pRsp->needReturn || pRsp->totalRows > 0 || taosArrayGetSize(pReader->pendingGroupColRefresh) > 0) {
      break;
    }
  }

  if (done) {
    closeBulkGroupColRefresh(pReader);
    *pDone = true;
  } else {
    pRsp->needReturn = true;
  }

end:
  if (readerInitialized) {
    metaReaderClear(&metaReader);
  }
  if (code != TSDB_CODE_SUCCESS) {
    closeBulkGroupColRefresh(pReader);
  } else if (pReader->groupColRefreshCursor != NULL) {
    metaPauseCtbCursor(pReader->groupColRefreshCursor);
  }
  taosArrayDestroy(changedUids);
  STREAM_PRINT_LOG_END_WITHID(code, lino);
  return code;
}

static int32_t resumeBulkGroupColRefresh(SStreamTriggerReaderInfo* pReader, SSTriggerWalNewRsp* pRsp,
                                         bool* pDone) {
  if (pReader->groupColRefreshCursor == NULL) {
    pReader->groupColRefreshCursor = metaOpenCtbCursor(pReader->pVnode, pReader->suid, 1, 0);
    if (pReader->groupColRefreshCursor == NULL) {
      return terrno;
    }
  }

  int32_t code = continueBulkGroupColRefresh(pReader, pRsp, pDone);
  pReader->groupColRefreshRestart = code != TSDB_CODE_SUCCESS;
  return code;
}

static int32_t startBulkGroupColRefresh(SStreamTriggerReaderInfo* pReader, SSTriggerWalNewRsp* pRsp, tb_uid_t suid,
                                        int64_t ver) {
  if (pReader->groupColRefreshCursor != NULL) {
    return TSDB_CODE_INTERNAL_ERROR;
  }
  pReader->groupColRefreshCursor = metaOpenCtbCursor(pReader->pVnode, suid, 1, 0);
  if (pReader->groupColRefreshCursor == NULL) {
    return terrno;
  }
  pReader->groupColRefreshVer = ver;
  pReader->groupColRefreshVerTime = pRsp->verTime;
  pReader->groupColRefreshRestart = false;
  bool done = false;
  return continueBulkGroupColRefresh(pReader, pRsp, &done);
}

static bool usesFlatTimeAlignWidths(const SStreamTriggerReaderInfo* reader) {
  return reader->timeAlignConsumer && reader->tableType == TSDB_VIRTUAL_NORMAL_TABLE;
}

typedef struct {
  int64_t  schemaUid;
  col_id_t cid;
  int8_t   type;
  int32_t  bytes;
} STimeAlignInstalledWidth;

static int32_t reportTimeAlignWidthChange(SStreamTriggerReaderInfo* reader, SSTriggerWalNewRsp* rsp, int64_t changedUid,
                                          int64_t ver) {
  int32_t   code = 0, iter = 0;
  SArray*   fields = NULL;
  STSchema* schema = NULL;
  // SET_TABLE may replace the projection while we read metadata. Copy its fields before acquiring any meta lock.
  taosRLockLatch(&reader->lock);
  if (changedUid) {
    int64_t normal[2] = {0, changedUid};
    if (!tSimpleHashGet(reader->uidHashTrigger, normal, sizeof(normal)) &&
        (!reader->vSetTableList.gIdMap ||
         !taosHashGet(reader->vSetTableList.gIdMap, &changedUid, sizeof(changedUid)))) {
      goto unlock;
    }
  }
  SSHashObj**        slots = NULL;
  const SSDataBlock* layout = reader->extendedWalBlock[0] ? reader->extendedWalBlock[0] : reader->triggerBlock;
  while ((slots = tSimpleHashIterate(reader->uidHashTrigger, slots, &iter))) {
    const int64_t* key = tSimpleHashGetKey(slots, NULL);
    int64_t        schemaUid = key[0] ? key[0] : key[1];
    if (changedUid && changedUid != schemaUid) continue;
    int32_t   colIter = 0;
    col_id_t* cid = NULL;
    while ((cid = tSimpleHashIterate(*slots, cid, &colIter))) {
      const int16_t*         slot = tSimpleHashGetKey(cid, NULL);
      const SColumnInfoData* col = taosArrayGet(layout->pDataBlock, *slot);
      if (!col || !IS_VAR_DATA_TYPE(col->info.type)) continue;
      if (!fields) fields = taosArrayInit(4, sizeof(STimeAlignInstalledWidth));
      STimeAlignInstalledWidth field = {schemaUid, *cid, col->info.type, col->info.bytes};
      if (!fields || !taosArrayPush(fields, &field)) {
        code = terrno;
        goto unlock;
      }
    }
  }
unlock:
  taosRUnLockLatch(&reader->lock);
  if (code || !fields) goto end;
  // A transaction may publish widths on several tables. Fetch each distinct normal or parent schema once.
  if (!changedUid) taosArraySort(fields, compareInt64Val);
  int64_t previousUid = 0;
  for (int32_t i = 0; i < taosArrayGetSize(fields); ++i) {
    const STimeAlignInstalledWidth* field = taosArrayGet(fields, i);
    if (field->schemaUid != previousUid) {
      tDestroyTSchema(schema);
      previousUid = field->schemaUid;
      schema = metaGetTbTSchema(((SVnode*)reader->pVnode)->pMeta, previousUid, -1, 1);
      if (!schema && terrno != TSDB_CODE_PAR_TABLE_NOT_EXIST && terrno != TSDB_CODE_NOT_FOUND) {
        code = terrno;
        goto end;
      }
    }
    const STColumn* physical = schema ? tTSchemaSearchColumn(schema, field->cid) : NULL;
    if (physical && physical->type == field->type && physical->bytes > field->bytes) {
      code = addOneRow(&rsp->tableBlock, reader->uid, ver, TABLE_BLOCK_REFRESH_WIDTH);
      if (!code) {
        ++rsp->totalRows;
        rsp->needReturn = true;
      }
      break;
    }
  }
end:
  tDestroyTSchema(schema);
  taosArrayDestroy(fields);
  return code;
}

// A missing BEGIN, discontinuous read, or saturated cache must reconcile the installed projection at COMMIT.
enum { STREAM_WIDTH_MAX_TXNS = 32, STREAM_WIDTH_MAX_SCHEMAS = 8 };
typedef struct {
  txn_id_t id;
  int32_t  count;
  int64_t  schemas[STREAM_WIDTH_MAX_SCHEMAS];
} SStreamWidthTxn;

static int32_t observeTimeAlignWidthWal(SStreamTriggerReaderInfo* reader, const SWalCont* record, txn_id_t alterTxn,
                                        int64_t schemaUid, SSTriggerWalNewRsp* rsp) {
  if (!usesFlatTimeAlignWidths(reader)) return 0;
  txn_id_t        id = walContTxnId(record);
  bool            commit = record->msgType == TDMT_VND_TXN_COMMIT;
  bool            finish = commit || record->msgType == TDMT_VND_TXN_ROLLBACK;
  SStreamWidthTxn result = {.count = -1};

  // Data and non-transactional DDL only advance continuity on the ordinary sequential path.
  if (!id && !alterTxn && !commit &&
      atomic_val_compare_exchange_64(&reader->timeAlignWidthNextVer, record->version, record->version + 1) ==
          record->version)
    return 0;
  taosWLockLatch(&reader->timeAlignScanLock);
  if (record->version != atomic_load_64(&reader->timeAlignWidthNextVer) || (alterTxn && alterTxn != id)) {
    taosArrayClear(reader->timeAlignWidthTxns);
  }
  atomic_store_64(&reader->timeAlignWidthNextVer, record->version + 1);
  if (id && (!alterTxn || alterTxn == id)) {
    SArray* txns = reader->timeAlignWidthTxns;
    int32_t i = 0;
    while (i < taosArrayGetSize(txns) && ((SStreamWidthTxn*)taosArrayGet(txns, i))->id != id) ++i;
    SStreamWidthTxn* txn = i < taosArrayGetSize(txns) ? taosArrayGet(txns, i) : NULL;
    if (!txn && !finish && (walContTxnExtFlags(record) & WAL_TXN_EXT_IS_BEGIN)) {
      if (!txns) reader->timeAlignWidthTxns = txns = taosArrayInit(1, sizeof(SStreamWidthTxn));
      if (txns) {
        if (taosArrayGetSize(txns) == STREAM_WIDTH_MAX_TXNS) taosArrayClear(txns);
        SStreamWidthTxn entry = {.id = id};
        txn = taosArrayPush(txns, &entry);
      }
    }
    if (txn && alterTxn == id && txn->count >= 0) {
      int32_t j = 0;
      while (j < txn->count && txn->schemas[j] != schemaUid) ++j;
      if (!schemaUid || j == STREAM_WIDTH_MAX_SCHEMAS) {
        txn->count = -1;
      } else if (j == txn->count) {
        txn->schemas[txn->count++] = schemaUid;
      }
    }
    if (finish && txn) {
      result = *txn;
      taosArrayRemove(txns, i);
    }
  }
  taosWUnLockLatch(&reader->timeAlignScanLock);

  if (!commit) return 0;
  if (result.count < 0) return reportTimeAlignWidthChange(reader, rsp, 0, record->version);
  for (int32_t i = 0; i < result.count; ++i) {
    TAOS_CHECK_RETURN(reportTimeAlignWidthChange(reader, rsp, result.schemas[i], record->version));
    if (rsp->needReturn) break;
  }
  return 0;
}

static int32_t scanAlterTableNew(SStreamTriggerReaderInfo* sStreamReaderInfo, SSTriggerWalNewRsp* rsp, void* data,
                                 int32_t len, int64_t ver, bool ignore, txn_id_t* alterTxn, int64_t* schemaUid) {
  int32_t  code = 0;
  int32_t  lino = 0;
  SDecoder decoder = {0};
  void* pTask = sStreamReaderInfo->pTask;
  SArray*  uidList = NULL;

  ST_TASK_DLOG("%s start", __func__);

  SVAlterTbReq req = {0};
  tDecoderInit(&decoder, data, len);
  
  STREAM_CHECK_RET_GOTO(tDecodeSVAlterTbReq(&decoder, &req));

  if (req.action == TSDB_ALTER_TABLE_UPDATE_COLUMN_BYTES && usesFlatTimeAlignWidths(sStreamReaderInfo)) {
    if (!ignore || req.txnId) {
      uint64_t uid = 0;
      code = metaGetTableUidByName(sStreamReaderInfo->pVnode, req.tbName, &uid, req.txnId);
      if (code == TSDB_CODE_TDB_TABLE_NOT_EXIST) code = 0;
      if (req.txnId) {
        *alterTxn = req.txnId;
        *schemaUid = uid;
      } else if (!code && uid) {
        code = reportTimeAlignWidthChange(sStreamReaderInfo, rsp, uid, ver);
      }
    }
    goto end;
  }
  if (ignore) goto end;

  STREAM_CHECK_CONDITION_GOTO(req.action != TSDB_ALTER_TABLE_UPDATE_MULTI_TABLE_TAG_VAL && req.action != TSDB_ALTER_TABLE_UPDATE_CHILD_TABLE_TAG_VAL && 
    req.action != TSDB_ALTER_TABLE_ALTER_COLUMN_REF && req.action != TSDB_ALTER_TABLE_REMOVE_COLUMN_REF, TDB_CODE_SUCCESS);

  uint64_t uid = 0;
  if (req.action == TSDB_ALTER_TABLE_ALTER_COLUMN_REF || req.action == TSDB_ALTER_TABLE_REMOVE_COLUMN_REF) {
    STREAM_CHECK_CONDITION_GOTO(!sStreamReaderInfo->isVtableStream, TDB_CODE_SUCCESS);
    code = checkAlter(sStreamReaderInfo, req.tbName, req.action, &uid);
    if (code == TSDB_CODE_PAR_TABLE_NOT_EXIST || uid == 0) {
      ST_TASK_WLOG("stream reader scan alter ref table %s does not exist, %s uid:%" PRIu64, req.tbName, __func__, uid);
      code = 0;
      goto end;
    }
    STREAM_CHECK_RET_GOTO(scanAlterTableColumnRef(sStreamReaderInfo, rsp, &req, uid, ver));
  } else if (req.action == TSDB_ALTER_TABLE_UPDATE_MULTI_TABLE_TAG_VAL) {
    bool splitPage = sStreamReaderInfo->pendingGroupColRefresh != NULL && rsp->totalRows > 0;
    uidList = getTableListForAlterSuperTable(sStreamReaderInfo, &req, splitPage);
    STREAM_CHECK_NULL_GOTO(uidList, terrno);
    if (taosArrayGetSize(uidList) == 0) goto end;
    if (splitPage && (sStreamReaderInfo->tableType != TD_CHILD_TABLE ||
                      *(tb_uid_t*)taosArrayGetLast(uidList) == sStreamReaderInfo->uid)) {
      rsp->needReturn = true;
      rsp->ver--;
      goto end;
    }
    // processTableList rewrites uidList with excluded tables. The returned
    // tableList already limits refreshes to the explicitly requested tables.
    STREAM_CHECK_RET_GOTO(scanAlterTableTagVal(sStreamReaderInfo, rsp, uidList, ver));
  } else if (req.action == TSDB_ALTER_TABLE_UPDATE_CHILD_TABLE_TAG_VAL) {
    code = checkAlter(sStreamReaderInfo, req.tbName, req.action, &uid);
    if (code == TSDB_CODE_PAR_TABLE_NOT_EXIST || uid == 0) {
      ST_TASK_WLOG("stream reader scan alter suid table %s does not exist, %s uid:%" PRIu64, req.tbName, __func__, uid);
      code = 0;
      goto end;
    }
    if (sStreamReaderInfo->pendingGroupColRefresh != NULL && rsp->totalRows > 0) {
      rsp->needReturn = true;
      rsp->ver--;
      goto end;
    }
    if (sStreamReaderInfo->pendingGroupColRefresh != NULL) {
      STREAM_CHECK_RET_GOTO(startBulkGroupColRefresh(sStreamReaderInfo, rsp, uid, ver));
    } else {
      uidList = taosArrayInit(8, sizeof(uint64_t));
      STREAM_CHECK_NULL_GOTO(uidList, terrno);
      STREAM_CHECK_RET_GOTO(vnodeGetCtbIdList(sStreamReaderInfo->pVnode, uid, uidList));
      STREAM_CHECK_RET_GOTO(scanAlterTableTagVal(sStreamReaderInfo, rsp, uidList, ver));
    }
  }

  ST_TASK_DLOG("%s stream reader scan alter table", __func__);

end:
  destroyAlterTbReq(&req);

  taosArrayDestroy(uidList);
  tDecoderClear(&decoder);
  STREAM_PRINT_LOG_END_WITHID(code, lino);
  return code;
}

// static int32_t scanAlterSTableNew(SStreamTriggerReaderInfo* sStreamReaderInfo, void* data, int32_t len) {
//   int32_t  code = 0;
//   int32_t  lino = 0;
//   SDecoder decoder = {0};
//   SMAlterStbReq reqAlter = {0};
//   SVCreateStbReq req = {0};
//   tDecoderInit(&decoder, data, len);
//   void* pTask = sStreamReaderInfo->pTask;
  
//   STREAM_CHECK_RET_GOTO(tDecodeSVCreateStbReq(&decoder, &req));
//   STREAM_CHECK_CONDITION_GOTO(req.suid != sStreamReaderInfo->suid, TDB_CODE_SUCCESS);
//   if (req.alterOriData != 0) {
//     STREAM_CHECK_RET_GOTO(tDeserializeSMAlterStbReq(req.alterOriData, req.alterOriDataLen, &reqAlter));
//     STREAM_CHECK_CONDITION_GOTO(reqAlter.alterType != TSDB_ALTER_TABLE_DROP_TAG && reqAlter.alterType != TSDB_ALTER_TABLE_UPDATE_TAG_NAME, TDB_CODE_SUCCESS);
//   }
  
//   STREAM_CHECK_RET_GOTO(processTableList(sStreamReaderInfo));

//   ST_TASK_DLOG("stream reader scan alter suid %" PRId64, req.suid);
// end:
//   tFreeSMAltertbReq(&reqAlter);
//   tDecoderClear(&decoder);
//   return code;
// }

// static int32_t scanDropSTableNew(SStreamTriggerReaderInfo* sStreamReaderInfo, void* data, int32_t len) {
//   int32_t  code = 0;
//   int32_t  lino = 0;
//   SDecoder decoder = {0};
//   void* pTask = sStreamReaderInfo->pTask;

//   SVDropStbReq req = {0};
//   tDecoderInit(&decoder, data, len);
//   STREAM_CHECK_RET_GOTO(tDecodeSVDropStbReq(&decoder, &req));
//   STREAM_CHECK_CONDITION_GOTO(req.suid != sStreamReaderInfo->suid, TDB_CODE_SUCCESS);

//   ST_TASK_DLOG("stream reader scan drop suid %" PRId64, req.suid);
// end:
//   tDecoderClear(&decoder);
//   return code;
// }

// A WAL column points into the packed submit, including its timestamp column.
static TSKEY walColumnTimestamp(const SColData* times, int32_t row) {
  TSKEY ts;
  memcpy(&ts, times->pData + (size_t)row * sizeof(ts), sizeof(ts));
  return ts;
}

// Even a count-only pass must reject an impossible size before reserving response rows.
static int32_t decodeWalRowCount(SDecoder* decoder, uint64_t* rows) {
  if (tDecodeU64v(decoder, rows) != 0 || decoder->pos > decoder->size ||
      *rows > (decoder->size - decoder->pos) / sizeof(SRow)) {
    return TSDB_CODE_INVALID_MSG;
  }
  return TSDB_CODE_SUCCESS;
}

// WAL metadata is read once, in order. Use a bounded view of each length-prefixed
// submit or table instead of allocating a decoder stack node for every frame.
static int32_t openWalMetaFrame(SDecoder* parent, SDecoder* frame) {
  int32_t  len = 0;
  uint8_t* data = NULL;
  if (tDecodeI32(parent, &len) != 0 || len < 0 || tDecodeBinaryWithSize(parent, (uint32_t)len, &data) != 0) {
    return TSDB_CODE_INVALID_MSG;
  }
  tDecoderInit(frame, data, (uint32_t)len);
  return TSDB_CODE_SUCCESS;
}

static int32_t scanSubmitTbDataForMeta(SDecoder* parent, SStreamTriggerReaderInfo* sStreamReaderInfo,
                                       SWalMetaGroups* groups, int64_t ver, STimeWindow win) {
  int32_t       code = 0;
  int32_t       lino = 0;
  void*         pTask = sStreamReaderInfo->pTask;
  WalMetaResult walMeta = {0};
  SSubmitTbData submitTbData = {0};
  bool          expandRollupGids = isRollupMultiReader(sStreamReaderInfo);
  SDecoder      table;
  SDecoder*     pCoder = &table;
  TAOS_CHECK_RETURN(openWalMetaFrame(parent, pCoder));

  uint8_t version = 0;
  if (tDecodeI32v(pCoder, &submitTbData.flags) < 0) {
    code = TSDB_CODE_INVALID_MSG;
    TSDB_CHECK_CODE(code, lino, end);
  }
  version = (submitTbData.flags >> 8) & 0xff;
  submitTbData.flags = submitTbData.flags & 0xff;

  // STREAM_CHECK_CONDITION_GOTO(version < 2, TDB_CODE_SUCCESS);
  if (submitTbData.flags & SUBMIT_REQ_AUTO_CREATE_TABLE) {
    submitTbData.pCreateTbReq = taosMemoryCalloc(1, sizeof(SVCreateTbReq));
    STREAM_CHECK_NULL_GOTO(submitTbData.pCreateTbReq, terrno);
    STREAM_CHECK_RET_GOTO(tDecodeSVCreateTbReq(pCoder, submitTbData.pCreateTbReq));
    STREAM_CHECK_RET_GOTO(processAutoCreateTableNew(sStreamReaderInfo, submitTbData.pCreateTbReq, ver, NULL));
  }

  // submit data
  if (tDecodeI64(pCoder, &submitTbData.suid) < 0) {
    code = TSDB_CODE_INVALID_MSG;
    TSDB_CHECK_CODE(code, lino, end);
  }
  if (tDecodeI64(pCoder, &submitTbData.uid) < 0) {
    code = TSDB_CODE_INVALID_MSG;
    TSDB_CHECK_CODE(code, lino, end);
  }

  if (submitTbData.flags & SUBMIT_REQ_STREAM_NOTIFY) {
    SVCreateTbReq child = {.type = TSDB_CHILD_TABLE, .uid = submitTbData.uid, .name = "notification"};
    child.ctb.suid = submitTbData.suid;
    STREAM_CHECK_RET_GOTO(processNotifyTableNew(sStreamReaderInfo, &child, ver));
  }
  if (!uidInTableListSet(sStreamReaderInfo, submitTbData.suid, submitTbData.uid, &walMeta.id, false)) {
    goto end;
  }
  if (tDecodeI32v(pCoder, &submitTbData.sver) < 0) {
    code = TSDB_CODE_INVALID_MSG;
    TSDB_CHECK_CODE(code, lino, end);
  }

  if (submitTbData.flags & SUBMIT_REQ_COLUMN_DATA_FORMAT) {
    uint64_t nColData = 0;
    if (tDecodeU64v(pCoder, &nColData) < 0) {
      code = TSDB_CODE_INVALID_MSG;
      TSDB_CHECK_CODE(code, lino, end);
    }
    if (nColData == 0) {
      ST_TASK_WLOG("%s stream reader scan submit data without column data", __func__);
      goto end;
    }

    SColData colData = {0};
    code = tDecodeColData(version, pCoder, &colData, false);
    if (code) {
      code = TSDB_CODE_INVALID_MSG;
      TSDB_CHECK_CODE(code, lino, end);
    }

    if (colData.type != TSDB_DATA_TYPE_TIMESTAMP || colData.flag != HAS_VALUE) {
      code = TSDB_CODE_INVALID_MSG;
      TSDB_CHECK_CODE(code, lino, end);
    }
    if (colData.nVal == 0) {
      ST_TASK_DLOG("%s stream reader scan submit data without rows", __func__);
      goto end;
    }
    walMeta.skey = walColumnTimestamp(&colData, 0);
    walMeta.ekey = walColumnTimestamp(&colData, colData.nVal - 1);

    for (uint64_t i = 1; i < nColData; i++) {
      code = tDecodeColData(version, pCoder, &colData, true);
      if (code) {
        code = TSDB_CODE_INVALID_MSG;
        TSDB_CHECK_CODE(code, lino, end);
      }
    }
  } else {
    uint64_t nRow = 0;
    STREAM_CHECK_RET_GOTO(decodeWalRowCount(pCoder, &nRow));
    if (nRow == 0) {
      ST_TASK_DLOG("%s stream reader scan submit data without rows", __func__);
      goto end;
    }

    for (uint64_t iRow = 0; iRow < nRow; ++iRow) {
      SRow* pRow = NULL;
      STREAM_CHECK_CONDITION_GOTO(tDecodeRow(pCoder, &pRow) != 0, TSDB_CODE_INVALID_MSG);
      if (iRow == 0){
#ifndef NO_UNALIGNED_ACCESS
        walMeta.skey = pRow->ts;
#else
        walMeta.skey = taosGetInt64Aligned(&pRow->ts);
#endif
      }
      if (iRow == nRow - 1) {
#ifndef NO_UNALIGNED_ACCESS
        walMeta.ekey = pRow->ts;
#else
        walMeta.ekey = taosGetInt64Aligned(&pRow->ts);
#endif
      }
    }
  }

  if (walMeta.skey > walMeta.ekey || walMeta.skey < win.skey || walMeta.ekey > win.ekey) {
    ST_TASK_WLOG("%s stream reader scan data invalid, walMeta time:%" PRId64 ",%" PRId64 ". win time:%" PRId64 ",%" PRId64, __func__,
      walMeta.skey, walMeta.ekey, win.skey, win.ekey);
    goto end;
  }

  if (expandRollupGids) {
    STREAM_CHECK_RET_GOTO(putWalMetaResultForRollupUid(sStreamReaderInfo, groups, submitTbData.suid, submitTbData.uid,
                                                       walMeta.skey, walMeta.ekey));
  } else {
    STREAM_CHECK_RET_GOTO(putWalMetaResult(groups, walMeta.id, walMeta.skey, walMeta.ekey));
  }

end:
  tdDestroySVCreateTbReq(submitTbData.pCreateTbReq);
  taosMemoryFreeClear(submitTbData.pCreateTbReq);
  tDecoderClear(pCoder);
  return code;
}

static int32_t appendWalMetaResults(SStreamTriggerReaderInfo* reader, SSTriggerWalNewRsp* rsp,
                                    SWalMetaGroups* groups, int64_t ver, const char* logPrefix) {
  if (!groups->hasFirst) return TSDB_CODE_SUCCESS;

  void*        pTask = reader->pTask;
  SSDataBlock* block = rsp->metaBlock;
  int32_t      count = groups->byId ? tSimpleHashGetSize(groups->byId) : 1;
  TAOS_CHECK_RETURN(blockDataEnsureCapacity(block, block->info.rows + count));
  int32_t        iter = 0;
  WalMetaResult* meta = groups->byId ? tSimpleHashIterate(groups->byId, NULL, &iter) : &groups->first;
  while (meta != NULL) {
    int32_t tableCount = qStreamGetGroupTableCount(reader, meta->id);
    TAOS_CHECK_RETURN(buildWalMetaBlockNew(block, meta->id, meta->skey, meta->ekey, ver, tableCount));
    block->info.rows++;
    rsp->totalRows++;
    ST_TASK_DLOG("%s:skey %" PRId64 ", ekey %" PRId64 ", id %" PRIu64 ", ver:%" PRId64, logPrefix, meta->skey,
                 meta->ekey, meta->id, ver);
    meta = groups->byId ? tSimpleHashIterate(groups->byId, meta, &iter) : NULL;
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t scanSubmitDataForMeta(SStreamTriggerReaderInfo* sStreamReaderInfo, SSTriggerWalNewRsp* rsp,
                                     void* data, int32_t len, int64_t ver, STimeWindow win) {
  int32_t        code = 0;
  int32_t        lino = 0;
  SDecoder       input;
  SDecoder       decoder;
  SWalMetaGroups groups = {0};

  if (len < 0) return TSDB_CODE_INVALID_MSG;
  tDecoderInit(&input, data, (uint32_t)len);
  TAOS_CHECK_RETURN(openWalMetaFrame(&input, &decoder));

  uint64_t nSubmitTbData = 0;
  if (tDecodeU64v(&decoder, &nSubmitTbData) < 0) {
    code = TSDB_CODE_INVALID_MSG;
    TSDB_CHECK_CODE(code, lino, end);
  }

  for (uint64_t i = 0; i < nSubmitTbData; i++) {
    STREAM_CHECK_RET_GOTO(scanSubmitTbDataForMeta(&decoder, sStreamReaderInfo, &groups, ver, win));
  }
  code = appendWalMetaResults(sStreamReaderInfo, rsp, &groups, ver, "stream reader scan submit data");

end:
  if (groups.byId != NULL) tSimpleHashClear(groups.byId);
  tDecoderClear(&decoder);
  return code;
}

static int32_t createBlockForTsdbMeta(SSDataBlock** pBlock, bool isVTable, bool withRollupTbCount, bool withPresence) {
  int32_t code = 0;
  int32_t lino = 0;
  SArray* schemas = taosArrayInit(8, sizeof(SSchema));
  STREAM_CHECK_NULL_GOTO(schemas, terrno);

  int32_t index = 1;
  STREAM_CHECK_RET_GOTO(qStreamBuildSchema(schemas, TSDB_DATA_TYPE_TIMESTAMP, LONG_BYTES, index++))  // skey
  STREAM_CHECK_RET_GOTO(qStreamBuildSchema(schemas, TSDB_DATA_TYPE_TIMESTAMP, LONG_BYTES, index++))  // ekey
  STREAM_CHECK_RET_GOTO(qStreamBuildSchema(schemas, TSDB_DATA_TYPE_BIGINT, LONG_BYTES, index++))  // uid
  if (!isVTable) {
    STREAM_CHECK_RET_GOTO(qStreamBuildSchema(schemas, TSDB_DATA_TYPE_UBIGINT, LONG_BYTES, index++))  // gid
  }
  STREAM_CHECK_RET_GOTO(qStreamBuildSchema(schemas, TSDB_DATA_TYPE_BIGINT, LONG_BYTES, index++))  // nrows
  if (withRollupTbCount) {
    STREAM_CHECK_RET_GOTO(qStreamBuildSchema(schemas, TSDB_DATA_TYPE_INT, INT_BYTES, index++))  // rollupTbCount
  }
  if (withPresence) {
    STREAM_CHECK_RET_GOTO(qStreamBuildSchema(schemas, TSDB_DATA_TYPE_VARBINARY,
        VARSTR_HEADER_SIZE + STREAM_HISTORY_PRESENCE_TIMES_PER_ROW * sizeof(TSKEY), index));
  }

  STREAM_CHECK_RET_GOTO(createDataBlockForStream(schemas, pBlock));

end:
  taosArrayDestroy(schemas);
  return code;
}

static int32_t createBlockForWalMetaNew(SSDataBlock** pBlock, bool withRollupTbCount) {
  int32_t code = 0;
  int32_t lino = 0;
  SArray* schemas = NULL;

  schemas = taosArrayInit(8, sizeof(SSchema));
  STREAM_CHECK_NULL_GOTO(schemas, terrno);

  STREAM_CHECK_RET_GOTO(qStreamBuildSchema(schemas, TSDB_DATA_TYPE_BIGINT, LONG_BYTES,
                                           STREAM_WAL_META_GID_COL))  // gid non vtable/uid vtable
  STREAM_CHECK_RET_GOTO(qStreamBuildSchema(schemas, TSDB_DATA_TYPE_BIGINT, LONG_BYTES, STREAM_WAL_META_SKEY_COL))
  STREAM_CHECK_RET_GOTO(qStreamBuildSchema(schemas, TSDB_DATA_TYPE_BIGINT, LONG_BYTES, STREAM_WAL_META_EKEY_COL))
  STREAM_CHECK_RET_GOTO(qStreamBuildSchema(schemas, TSDB_DATA_TYPE_BIGINT, LONG_BYTES, STREAM_WAL_META_VER_COL))
  if (withRollupTbCount) {
    STREAM_CHECK_RET_GOTO(
        qStreamBuildSchema(schemas, TSDB_DATA_TYPE_INT, INT_BYTES, STREAM_WAL_META_ROLLUP_TBCOUNT_COL))
  }

  STREAM_CHECK_RET_GOTO(createDataBlockForStream(schemas, pBlock));

end:
  taosArrayDestroy(schemas);
  return code;
}

static int32_t processMeta(const SWalCont* record, SStreamTriggerReaderInfo* sStreamReaderInfo, void* data, int32_t len,
                           SSTriggerWalNewRsp* rsp, int64_t ver) {
  int32_t code = 0;
  int32_t lino = 0;
  void* pTask = sStreamReaderInfo->pTask;

  int16_t  msgType = record->msgType;
  txn_id_t alterTxn = 0;
  int64_t  schemaUid = 0;

  ST_TASK_DLOG("%s check meta msg, stream ver:%" PRId64 ", wal ver:%" PRId64, __func__, sStreamReaderInfo->tableList.version, ver);

  SDecoder dcoder = {0};
  tDecoderInit(&dcoder, data, len);
  if (msgType == TDMT_VND_DELETE && sStreamReaderInfo->deleteReCalc != 0) {
    if (rsp->deleteBlock == NULL) {
      STREAM_CHECK_RET_GOTO(createBlockForWalMetaNew((SSDataBlock**)&rsp->deleteBlock, false));
    }
      
    STREAM_CHECK_RET_GOTO(scanDeleteDataNew(sStreamReaderInfo, rsp, data, len, ver));
  } else if (msgType == TDMT_VND_DROP_TABLE &&
             (sStreamReaderInfo->deleteOutTbl != 0 || sStreamReaderInfo->isVtableStream)) {
    STREAM_CHECK_RET_GOTO(scanDropTableNew(sStreamReaderInfo, rsp, data, len, ver));
  // } else if (msgType == TDMT_VND_DROP_STB) {
  //   STREAM_CHECK_RET_GOTO(scanDropSTableNew(sStreamReaderInfo, data, len));
  } else if (msgType == TDMT_VND_CREATE_TABLE && !ignoreMetaChange(pTask, sStreamReaderInfo->tableList.version, ver)) {
    STREAM_CHECK_RET_GOTO(scanCreateTableNew(sStreamReaderInfo, rsp, data, len, ver));
  } else if (msgType == TDMT_VND_ALTER_STB && usesFlatTimeAlignWidths(sStreamReaderInfo)) {
    SVCreateStbReq req = {0};
    STREAM_CHECK_RET_GOTO(tDecodeSVCreateStbReq(&dcoder, &req));
    alterTxn = req.txnId;
    schemaUid = req.suid;
    if (!alterTxn && !ignoreMetaChange(pTask, sStreamReaderInfo->tableList.version, ver)) {
      STREAM_CHECK_RET_GOTO(reportTimeAlignWidthChange(sStreamReaderInfo, rsp, schemaUid, ver));
    }
  } else if (msgType == TDMT_VND_ALTER_TABLE) {
    bool ignore = ignoreMetaChange(pTask, sStreamReaderInfo->tableList.version, ver);
    if (!ignore || usesFlatTimeAlignWidths(sStreamReaderInfo)) {
      STREAM_CHECK_RET_GOTO(scanAlterTableNew(sStreamReaderInfo, rsp, data, len, ver, ignore, &alterTxn, &schemaUid));
    }
  }
  STREAM_CHECK_RET_GOTO(observeTimeAlignWidthWal(sStreamReaderInfo, record, alterTxn, schemaUid, rsp));

end:
  tDecoderClear(&dcoder);
  return code;
}

static bool shouldStopBeforeSubmitAfterTableChange(SStreamTriggerReaderInfo* sStreamReaderInfo,
                                                   SSTriggerWalNewRsp* rsp, bool requireAllVersions) {
  return (requireAllVersions && taosArrayGetSize(sStreamReaderInfo->pendingGroupColRefresh) > 0) ||
         (sStreamReaderInfo->isVtableStream && rsp->tableBlock != NULL &&
          ((SSDataBlock*)rsp->tableBlock)->info.rows > 0);
}

static STimeWindow getDbTimeRange(SVnode* pVnode) {
  TSKEY now = taosGetTimestamp(pVnode->config.tsdbCfg.precision);
  TSKEY minKey = now - tsTickPerMin[pVnode->config.tsdbCfg.precision] * pVnode->config.tsdbCfg.keep2;
  TSKEY maxKey = tsMaxKeyByPrecision[pVnode->config.tsdbCfg.precision];
  return (STimeWindow){minKey, maxKey};
}

static bool streamWalResponseBatchFull(const SStreamTriggerReaderInfo* pReader,
                                       const SSTriggerWalNewRsp* pRsp) {
  // Count queued refreshes before deduplication to also bound repeated SET TAGs.
  // Like data rows, finish the current WAL record before returning its next ver.
  int64_t refreshes = taosArrayGetSize(pReader->pendingGroupColRefresh);
  return (int64_t)pRsp->totalRows + refreshes >= STREAM_RETURN_ROWS_NUM;
}

static bool walRecordUnavailable(int32_t code) {
  return code == TSDB_CODE_WAL_LOG_NOT_EXIST || code == TSDB_CODE_WAL_INVALID_VER || code == TAOS_SYSTEM_ERROR(ENOENT);
}

// Per poll, charge logical bytes even for a prefix read. Finish the crossing record so the cursor always advances.
#define STREAM_WAL_ARCHIVE_SKIP_BYTES     (4 * 1024 * 1024)
#define STREAM_WAL_ARCHIVE_SKIP_MAX_BYTES (STREAM_WAL_ARCHIVE_MAX_PAGES * STREAM_WAL_ARCHIVE_SKIP_BYTES)
#define STREAM_WAL_ARCHIVE_SKIP_SLICE_NS  (2 * NANOSECOND_PER_MSEC)

typedef struct {
  int64_t startNs;
  int64_t skippedBytes;
  int64_t pageBytes;
} SStreamWalArchiveBudget;

static bool walArchiveBudgetExhausted(SStreamWalArchiveBudget* budget, const SWalReader* wal,
                                      const SStreamTriggerReaderInfo* reader, const SSTriggerWalNewRsp* rsp) {
  int32_t bytes = walContBodyLen(&wal->pHead->head);
  budget->skippedBytes += bytes;
  budget->pageBytes += bytes;
  if (budget->skippedBytes < STREAM_WAL_ARCHIVE_SKIP_BYTES) return false;

  const SStreamTask*      task = reader->pTask;
  SStreamWalArchivePages* pages = rsp->archivePages;
  if (!pages || !task || !(task->flags & STREAM_FLAG_EXTEND_ARCHIVE_BUDGET) || !walStreamCanProbeSubmit(wal) ||
      rsp->totalRows > 0 || taosArrayGetSize(reader->pendingGroupColRefresh) > 0) {
    return true;
  }

  // A remote binding change may have no local WAL record. Before extending the first page, keep a real
  // META request per page if streamMaybeRecheckVTableCache can run, even when this check was throttled.
  if (pages->count == 0 && reader->vtbCache != NULL) {
    taosRLockLatch(&reader->vtbCache->lock);
    bool needsRecheck = reader->vtbCache->valid;
    taosRUnLockLatch(&reader->vtbCache->lock);
    if (needsRecheck) return true;
  }

  // Preserve each original page boundary. A crossing record belongs wholly to the page it completes.
  if (budget->pageBytes >= STREAM_WAL_ARCHIVE_SKIP_BYTES) {
    pages->cursors[pages->count][0] = rsp->ver;
    pages->cursors[pages->count][1] = rsp->verTime;
    ++pages->count;
    budget->pageBytes = 0;
  }
  if (pages->count == STREAM_WAL_ARCHIVE_MAX_PAGES || budget->skippedBytes >= STREAM_WAL_ARCHIVE_SKIP_MAX_BYTES) {
    return true;
  }
  int64_t nowNs = taosGetMonoTimestampNs();
  return budget->startNs <= 0 || nowNs < budget->startNs || nowNs - budget->startNs >= STREAM_WAL_ARCHIVE_SKIP_SLICE_NS;
}

// The first page is safe even for a Trigger that ignores the suffix. Do not commit a partial page:
// its remaining budget determines which ordinary rows the next poll can deliver together.
static int32_t fillWalEmptyRsp(void** ppBuf, size_t* pSize, bool cacheable, const SSTriggerWalNewRsp* rsp,
                               bool boundedEmpty) {
  const SStreamWalArchivePages* pages = rsp->archivePages;
  bool   hasPages = !boundedEmpty && pages && pages->count > 0;
  bool   incomplete = rsp->walScanIncomplete || hasPages;
  size_t extra = hasPages ? (pages->count - 1) * sizeof(pages->cursors[0]) : 0;
  size_t payloadSize = boundedEmpty ? sizeof(int64_t) : (incomplete ? 3 : 2) * sizeof(int64_t) + extra;
  size_t replayExtra = rsp->restartReplayResolved ? 2 * sizeof(int64_t) : 0;
  size_t size = payloadSize + replayExtra;
  void*  buf = cacheable ? taosMemoryMalloc(size) : rpcMallocCont(size);
  if (buf == NULL) {
    *ppBuf = NULL;
    *pSize = 0;
    return terrno != TSDB_CODE_SUCCESS ? terrno : TSDB_CODE_OUT_OF_MEMORY;
  }
  int64_t* values = buf;
  values[0] = hasPages ? pages->cursors[0][0] : rsp->ver;
  if (!boundedEmpty) {
    values[1] = hasPages ? pages->cursors[0][1] : rsp->verTime;
    if (incomplete) values[2] = 1;
    if (extra) memcpy(values + 3, pages->cursors + 1, extra);
  }
  if (rsp->restartReplayResolved) {
    size_t replayWord = payloadSize / sizeof(int64_t);
    values[replayWord] = STREAM_WAL_EMPTY_REPLAY_MARKER;
    values[replayWord + 1] = rsp->replayStartVer;
  }
  *ppBuf = buf;
  *pSize = size;
  return TSDB_CODE_SUCCESS;
}

static int32_t finishRestartReplayAtEnd(SWalReader* pWalReader, SSTriggerWalNewRsp* rsp, int64_t endVer,
                                        bool requireAllVersions) {
  if (requireAllVersions && walGetFirstVer(pWalReader->pWal) > endVer) {
    return TSDB_CODE_WAL_LOG_NOT_EXIST;
  }

  rsp->ver = endVer;
  if (walGetAppliedVer(pWalReader->pWal) < endVer) {
    rsp->verTime = taosGetTimestampUs();
    return TSDB_CODE_SUCCESS;
  }

  // Applied WAL exists beyond the checkpoint bound. Preserve a verifiable
  // progress timestamp and ask Trigger to continue the realtime scan promptly.
  rsp->walScanIncomplete = true;
  int32_t code = walFetchHead(pWalReader, endVer);
  if (code == TSDB_CODE_SUCCESS) {
    rsp->verTime = pWalReader->pHead->head.ingestTs;
  } else if (walRecordUnavailable(code)) {
    rsp->verTime = 0;
  } else {
    walReadReset(pWalReader);
    return code;
  }
  walReadReset(pWalReader);
  return TSDB_CODE_SUCCESS;
}

static int32_t resolveRestartReplayStart(SVnode* pVnode, SSTriggerWalNewRsp* rsp, int64_t endVer,
                                         bool requireAllVersions, int64_t cutoffUs) {
  if (endVer <= 0 || rsp->ver >= endVer) return TSDB_CODE_SUCCESS;
  SWalReader* pWalReader = walOpenReader(pVnode->pWal, 0);
  if (pWalReader == NULL) return terrno;

  SWalIngestTsLookupResult replayLookup = {.ver = rsp->ver};
  int32_t                 code = walReaderFindVerByIngestTs(pWalReader, rsp->ver, endVer, cutoffUs, &replayLookup);
  if (code == TSDB_CODE_SUCCESS && requireAllVersions && replayLookup.requiredPrefixMissing) {
    code = TSDB_CODE_WAL_LOG_NOT_EXIST;
  }
  if (code == TSDB_CODE_SUCCESS) {
    int64_t replayStartVer = replayLookup.ver;
    if (replayStartVer > endVer) replayStartVer = endVer;
    rsp->replayStartVer = replayStartVer;
    rsp->restartReplayResolved = true;
    rsp->ver = replayStartVer;
  }
  walCloseReader(pWalReader);
  return code;
}

static int32_t processWalVerMetaNew(SVnode* pVnode, SSTriggerWalNewRsp* rsp,
                                    SStreamTriggerReaderInfo* sStreamReaderInfo, int64_t ctime,
                                    bool requireAllVersions, int64_t restartReplayCutoffUs,
                                    int64_t restartReplayEndVer, bool restartReplayLookup) {
  int32_t code = 0;
  int32_t lino = 0;
  SStreamWalArchiveBudget budget = {.startNs = taosGetMonoTimestampNs()};
  void* pTask = sStreamReaderInfo->pTask;

  SWalReader* pWalReader = walOpenReader(pVnode->pWal, 0);
  STREAM_CHECK_NULL_GOTO(pWalReader, terrno);

  int64_t scanEndVer = 0;
  if (restartReplayEndVer > 0) {
    if (rsp->ver >= restartReplayEndVer) {
      STREAM_CHECK_RET_GOTO(finishRestartReplayAtEnd(pWalReader, rsp, restartReplayEndVer, requireAllVersions));
      code = TSDB_CODE_SUCCESS;
      goto end;
    }
    scanEndVer = restartReplayEndVer;
    if (restartReplayLookup) {
      SWalIngestTsLookupResult replayLookup = {.ver = rsp->ver};
      STREAM_CHECK_RET_GOTO(walReaderFindVerByIngestTs(pWalReader, rsp->ver, scanEndVer,
                                                       restartReplayCutoffUs, &replayLookup));
      STREAM_CHECK_CONDITION_GOTO(requireAllVersions && replayLookup.requiredPrefixMissing,
                                  TSDB_CODE_WAL_LOG_NOT_EXIST);
      int64_t replayStartVer = replayLookup.ver;
      if (replayStartVer > scanEndVer) replayStartVer = scanEndVer;
      rsp->replayStartVer = replayStartVer;
      rsp->restartReplayResolved = true;
      rsp->ver = replayStartVer;
      if (rsp->ver >= scanEndVer) {
        STREAM_CHECK_RET_GOTO(finishRestartReplayAtEnd(pWalReader, rsp, scanEndVer, requireAllVersions));
        code = TSDB_CODE_SUCCESS;
        goto end;
      }
    }
  }

seek:
  STREAM_CHECK_CONDITION_GOTO(requireAllVersions && rsp->ver < walGetFirstVer(pWalReader->pWal),
                              TSDB_CODE_WAL_LOG_NOT_EXIST);
  // Decide normal end before reading: a concurrent append must not turn it into an error.
  if (rsp->ver == walGetLastVer(pWalReader->pWal) + 1) {
    rsp->verTime = taosGetTimestampUs();
    code = TSDB_CODE_SUCCESS;
    goto end;
  }
  code = walReaderSeekVer(pWalReader, rsp->ver);
  if (walRecordUnavailable(code)) {
    int64_t firstVer = walGetFirstVer(pWalReader->pWal);
    if (rsp->ver < firstVer) {
      STREAM_CHECK_CONDITION_GOTO(requireAllVersions, TSDB_CODE_WAL_LOG_NOT_EXIST);
      rsp->ver = firstVer;
      walReadReset(pWalReader);
      goto seek;
    }
  }
  STREAM_CHECK_RET_GOTO(code);

  STREAM_CHECK_RET_GOTO(blockDataEnsureCapacity(rsp->metaBlock, STREAM_RETURN_ROWS_NUM));

  STimeWindow win = getDbTimeRange(pVnode);
  while (1) {
    int64_t nextVer = pWalReader->curVersion;
    if (scanEndVer > 0 && nextVer >= scanEndVer) {
      STREAM_CHECK_RET_GOTO(finishRestartReplayAtEnd(pWalReader, rsp, scanEndVer, requireAllVersions));
      break;
    }
    // Applied versions only advance while this Reader is active. Check before
    // walNextStreamMsg so a later advance cannot misclassify a caught-up result.
    if (nextVer > walGetAppliedVer(pWalReader->pWal)) {
      rsp->verTime = taosGetTimestampUs();
      code = TSDB_CODE_SUCCESS;
      goto end;
    }
    bool archive = false;
    bool archiveOnly = budget.skippedBytes >= STREAM_WAL_ARCHIVE_SKIP_BYTES;
    code = walNextStreamMsg(pWalReader, archiveOnly, &archive);
    if (walRecordUnavailable(code)) {
      int64_t firstVer = walGetFirstVer(pWalReader->pWal);
      if (nextVer < firstVer) {
        STREAM_CHECK_CONDITION_GOTO(requireAllVersions, TSDB_CODE_WAL_LOG_NOT_EXIST);
        if (archiveOnly) {
          rsp->walScanIncomplete = true;
          code = TSDB_CODE_SUCCESS;
          break;
        }
        // Keep rows already read; only the unread reclaimed versions are lost.
        rsp->ver = firstVer;
        walReadReset(pWalReader);
        goto seek;
      }
    }
    STREAM_CHECK_RET_GOTO(code);
    if (archiveOnly && !archive) {
      rsp->walScanIncomplete = true;
      break;
    }
    SWalCont* wCont = &pWalReader->pHead->head;
    rsp->verTime = wCont->ingestTs;
    // The request cutoff is nanoseconds; WAL ingest timestamps are microseconds.
    if (ctime != INT64_MAX && wCont->ingestTs > ctime / 1000) {
      rsp->ver = wCont->version;
      break;
    }
    rsp->ver = pWalReader->curVersion;
    if (archive) {
      rsp->walScanIncomplete = walArchiveBudgetExhausted(&budget, pWalReader, sStreamReaderInfo, rsp);
      ST_TASK_TLOG("vgId:%d stream reader skip archive wal ver:%" PRId64, TD_VID(pVnode), wCont->version);
      if (rsp->walScanIncomplete) break;
      continue;
    }
    void*   data = POINTER_SHIFT(walContBody(wCont), sizeof(SMsgHead));
    int32_t len = walContBodyLen(wCont) - sizeof(SMsgHead);
    int64_t ver = wCont->version;

    ST_TASK_DLOG("vgId:%d stream reader scan wal ver:%" PRId64 "/%" PRId64 ", type:%s, deleteData:%d, deleteTb:%d",
      TD_VID(pVnode), ver, walGetAppliedVer(pWalReader->pWal), TMSG_INFO(wCont->msgType), sStreamReaderInfo->deleteReCalc, sStreamReaderInfo->deleteOutTbl);
    if (wCont->msgType == TDMT_VND_SUBMIT) {
      // return when getting data if there are meta data in vtable scan
      if (shouldStopBeforeSubmitAfterTableChange(sStreamReaderInfo, rsp, requireAllVersions)) {
        rsp->ver--;
        break;
      }
      data = POINTER_SHIFT(walContBody(wCont), sizeof(SSubmitReq2Msg));
      len = walContBodyLen(wCont) - sizeof(SSubmitReq2Msg);
      STREAM_CHECK_RET_GOTO(scanSubmitDataForMeta(sStreamReaderInfo, rsp, data, len, ver, win));
      STREAM_CHECK_RET_GOTO(observeTimeAlignWidthWal(sStreamReaderInfo, wCont, 0, 0, rsp));
    } else {
      STREAM_CHECK_RET_GOTO(processMeta(wCont, sStreamReaderInfo, data, len, rsp, ver));
    }

    if (streamWalResponseBatchFull(sStreamReaderInfo, rsp) || rsp->needReturn) {
      break;
    }
  }

end:
  walCloseReader(pWalReader);
  return code;
}

static int32_t validateStreamTableMember(SMeta* meta, tb_uid_t uid, tb_uid_t suid) {
  if (!metaHasPendingTxnEntries(meta)) return TSDB_CODE_SUCCESS;
  tb_uid_t members[2] = {uid, suid};
  for (int32_t index = 0; index < 2; ++index) {
    if (members[index] == 0) continue;
    void* pending = NULL;
    int32_t pendingSize = 0;
    int32_t code = tdbTbGet(meta->pTxnIdx, &members[index], sizeof(tb_uid_t), &pending, &pendingSize);
    if (code == 0) {
      if (pendingSize != sizeof(STxnIdxVal)) {
        code = TSDB_CODE_FILE_CORRUPTED;
      } else {
        const STxnIdxVal* entry = pending;
        if (entry->txnStatus == META_TXN_PRE_DROP &&
            metaGetTxnMetaStatus(meta, entry->txnId) == TXN_META_COMMITTED) {
          code = TSDB_CODE_PAR_TABLE_NOT_EXIST;
        }
      }
    } else if (code == TSDB_CODE_NOT_FOUND) {
      code = TSDB_CODE_SUCCESS;
    }
    tdbFree(pending);
    TAOS_CHECK_RETURN(code);
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t readStreamTagEntry(SMetaReader* reader, int64_t version, tb_uid_t uid) {
  SMeta* meta = reader->pMeta;
  void* member = NULL;
  int32_t memberSize = 0;
  int32_t code = tdbTbGet(meta->pUidIdx, &uid, sizeof(uid), &member, &memberSize);
  TAOS_CHECK_RETURN(code);
  if (memberSize != sizeof(SUidIdxVal)) {
    tdbFree(member);
    return TSDB_CODE_FILE_CORRUPTED;
  }
  tb_uid_t suid = ((SUidIdxVal*)member)->suid;
  tdbFree(member);
  TAOS_CHECK_RETURN(validateStreamTableMember(meta, uid, suid));
  return metaReaderGetTableEntryByVersionUid(reader, version, uid);
}

static int32_t cacheTagImpl(SVnode* pVnode, SHashObj* metaCache, SExprInfo* pExprInfo, int32_t numOfExpr,
                            SStorageAPI* api, uint64_t uid, int64_t version, bool atVersion, col_id_t colId,
                            SRWLatch* lock, bool strictVersion) {
  int32_t     code = 0;
  int32_t     lino = 0;
  SMetaReader mr = {0};
  SArray* tagCache = NULL;
  char* data = NULL;

  if (lock != NULL) taosWLockLatch(lock);
  STREAM_CHECK_CONDITION_GOTO(numOfExpr == 0, code);
  stDebug("%s start,uid:%"PRIu64, __func__, uid);
  void* uidData = taosHashGet(metaCache, &uid, LONG_BYTES);
  if (atVersion) {
    // Versioned refreshes are stream-only and always replace the complete tag
    // snapshot. Build off-map so allocation/read failures leave the live cache
    // unchanged and a retry can safely start over.
    STREAM_CHECK_CONDITION_GOTO(colId != 0, TSDB_CODE_INVALID_PARA);
    tagCache = taosArrayInit(numOfExpr, POINTER_BYTES);
    STREAM_CHECK_NULL_GOTO(tagCache, terrno);
  } else if (uidData == NULL) {
    tagCache = taosArrayInit(numOfExpr, POINTER_BYTES);
    STREAM_CHECK_NULL_GOTO(tagCache, terrno);
    if(taosHashPut(metaCache, &uid, LONG_BYTES, &tagCache, POINTER_BYTES) != 0) {
      taosArrayDestroy(tagCache);
      code = terrno;
      goto end;
    }
  } else {
    tagCache = *(SArray**)uidData;
    stDebug("%s found tagCache, size:%zu %d, uid:%"PRIu64, __func__, taosArrayGetSize(tagCache), numOfExpr, uid);
    STREAM_CHECK_CONDITION_GOTO(taosArrayGetSize(tagCache) != numOfExpr, TSDB_CODE_INVALID_PARA);
  }
  
  api->metaReaderFn.initReader(&mr, pVnode, META_READER_LOCK, &api->metaFn, 0);
  code = strictVersion ? readStreamTagEntry(&mr, version, uid)
         : atVersion ? api->metaReaderFn.getTableEntryByVersionUid(&mr, version, uid)
                   : api->metaReaderFn.getEntryGetUidCache(&mr, uid);
  int64_t appliedVersion = strictVersion && pVnode->pWal != NULL ? walGetAppliedVer(pVnode->pWal) : INT64_MAX;
  api->metaReaderFn.readerReleaseLock(&mr);
  if (strictVersion && (code == TSDB_CODE_PAR_TABLE_NOT_EXIST || code == TSDB_CODE_TDB_TABLE_NOT_EXIST ||
                        code == TSDB_CODE_NOT_FOUND)) code = TSDB_CODE_WAL_LOG_NOT_EXIST;
  STREAM_CHECK_RET_GOTO(code);
  STREAM_CHECK_CONDITION_GOTO(strictVersion && mr.me.version > appliedVersion, TSDB_CODE_WAL_LOG_NOT_EXIST);
  
  for (int32_t j = 0; j < numOfExpr; ++j) {
    const SExprInfo* pExpr1 = &pExprInfo[j];
    int32_t functionId = pExpr1->pExpr->_function.functionId;
    col_id_t cid = 0;
    // this is to handle the tbname
    if (fmIsScanPseudoColumnFunc(functionId)) {
      int32_t fType = pExpr1->pExpr->_function.functionType;
      if (fType == FUNCTION_TYPE_TBNAME) {
        data = taosMemoryCalloc(1, strlen(mr.me.name) + VARSTR_HEADER_SIZE);
        STREAM_CHECK_NULL_GOTO(data, terrno);
        STR_TO_VARSTR(data, mr.me.name)
      }
      cid = -1;
    } else {  // these are tags
      const char* p = NULL;
      char* pData = NULL;
      int8_t type = pExpr1->base.resSchema.type;
      int32_t len = pExpr1->base.resSchema.bytes;
      STagVal tagVal = {0};
      tagVal.cid = pExpr1->base.pParam[0].pCol->colId;
      cid = tagVal.cid;
      if (colId != 0 && cid != colId) {
        continue;
      }
      p = api->metaFn.extractTagVal(mr.me.ctbEntry.pTags, type, &tagVal);

      if (type != TSDB_DATA_TYPE_JSON && p != NULL) {
        pData = tTagValToData((const STagVal*)p, false);
      } else {
        pData = (char*)p;
      }

      if (pData != NULL && (type == TSDB_DATA_TYPE_JSON || !IS_VAR_DATA_TYPE(type))) {
        if (type == TSDB_DATA_TYPE_JSON) {
          len = getJsonValueLen(pData);
        }
        data = taosMemoryCalloc(1, len);
        STREAM_CHECK_NULL_GOTO(data, terrno);
        (void)memcpy(data, pData, len);
      } else {
        data = pData;
      }
    }
    if (atVersion || uidData == NULL) {
      STREAM_CHECK_NULL_GOTO(taosArrayPush(tagCache, &data), terrno);
    } else {
      void* pre = taosArrayGetP(tagCache, j);
      taosMemoryFree(pre);
      taosArraySet(tagCache, j, &data);
    }
    data = NULL;
  }

  if (atVersion) {
    STREAM_CHECK_RET_GOTO(taosHashPut(metaCache, &uid, LONG_BYTES, &tagCache, POINTER_BYTES));
    tagCache = NULL;
  }

end:
  taosMemoryFree(data);
  if (atVersion) {
    taosArrayDestroyP(tagCache, taosMemFree);
  }
  api->metaReaderFn.clearReader(&mr);
  if (lock != NULL) taosWUnLockLatch(lock);
  return code;
}

int32_t cacheTag(SVnode* pVnode, SHashObj* metaCache, SExprInfo* pExprInfo, int32_t numOfExpr, SStorageAPI* api,
                 uint64_t uid, col_id_t colId, SRWLatch* lock) {
  return cacheTagImpl(pVnode, metaCache, pExprInfo, numOfExpr, api, uid, -1, false, colId, lock, false);
}

static int32_t cacheTagAtVersion(SVnode* pVnode, SHashObj* metaCache, SExprInfo* pExprInfo, int32_t numOfExpr,
                                 SStorageAPI* api, uint64_t uid, int64_t version, col_id_t colId, SRWLatch* lock) {
  return cacheTagImpl(pVnode, metaCache, pExprInfo, numOfExpr, api, uid, version, true, colId, lock, false);
}

static void freeStreamTagSnapshot(void* pData) {
  SArray* tagCache = *(SArray**)pData;
  taosArrayDestroyP(tagCache, taosMemFree);
}

static int64_t streamTagSnapshotDataBytes(const SStreamTriggerReaderInfo* reader, const SArray* tags) {
  if (reader == NULL || tags == NULL) return 0;
  int64_t bytes = sizeof(*tags) + (int64_t)tags->capacity * tags->elemSize;
  int32_t count = TMIN(taosArrayGetSize(tags), reader->numOfExprTriggerTag);
  for (int32_t index = 0; index < count; ++index) {
    char* value = taosArrayGetP(tags, index);
    if (value == NULL) continue;
    const SExprInfo* expression = &reader->pExprInfoTriggerTag[index];
    int32_t valueBytes = IS_VAR_DATA_TYPE(expression->base.resSchema.type)
                             ? calcStrBytesByType(expression->base.resSchema.type, value)
                             : expression->base.resSchema.bytes;
    if (valueBytes > 0 && bytes <= INT64_MAX - valueBytes) bytes += valueBytes;
  }
  return bytes;
}

int32_t fillTag(SHashObj* metaCache, SExprInfo* pExprInfo, int32_t numOfExpr,
                uint64_t uid, SSDataBlock* pBlock, uint32_t currentRow, uint32_t numOfRows, uint32_t numOfBlocks, SRWLatch* lock) {
  int32_t     code = 0;
  int32_t     lino = 0;
  SArray* tagCache = NULL;
  if (numOfExpr == 0) {
    return TSDB_CODE_SUCCESS;
  }

  taosRLockLatch(lock);
  void* uidData = taosHashGet(metaCache, &uid, LONG_BYTES);
  if (uidData == NULL) {
    stError("%s error uidData is null,uid:%"PRIu64, __func__, uid);
  } else {
    tagCache = *(SArray**)uidData;
    if(taosArrayGetSize(tagCache) != numOfExpr) {
      stError("%s numOfExpr:%d,tagCache size:%zu", __func__, numOfExpr, taosArrayGetSize(tagCache));
      tagCache = NULL;
    }
  }
  
  for (int32_t j = 0; j < numOfExpr; ++j) {
    const SExprInfo* pExpr1 = &pExprInfo[j];
    int32_t          dstSlotId = pExpr1->base.resSchema.slotId;

    SColumnInfoData* pColInfoData = taosArrayGet(pBlock->pDataBlock, dstSlotId);
    STREAM_CHECK_NULL_GOTO(pColInfoData, terrno);
    int32_t functionId = pExpr1->pExpr->_function.functionId;

    // this is to handle the tbname
    if (fmIsScanPseudoColumnFunc(functionId)) {
      int32_t fType = pExpr1->pExpr->_function.functionType;
      if (fType == FUNCTION_TYPE_TBNAME) {
        pColInfoData->info.colId = -1;
      }
    } 
    char* data = tagCache == NULL ? NULL : taosArrayGetP(tagCache, j);

    bool isNullVal = (data == NULL) || (pColInfoData->info.type == TSDB_DATA_TYPE_JSON && tTagIsJsonNull(data));
    if (isNullVal) {
      colDataSetNNULL(pColInfoData, currentRow, numOfRows);
    } else {
      if (!IS_VAR_DATA_TYPE(pColInfoData->info.type)) {
        for (uint32_t i = 0; i < numOfRows; i++){
          colDataClearNull_f(pColInfoData->nullbitmap, currentRow + i);
        }
      }
      code = colDataSetNItems(pColInfoData, currentRow, (const char*)data, numOfRows, numOfBlocks, false);
      STREAM_CHECK_RET_GOTO(code);
    }
  }
end:
  taosRUnLockLatch(lock);
  return code;
}

static int32_t processTag(SStreamTriggerReaderInfo* info, bool isCalc, 
  uint64_t uid, SSDataBlock* pBlock, uint32_t currentRow, uint32_t numOfRows, uint32_t numOfBlocks) {
  int32_t     code = 0;
  int32_t     lino = 0;

  void* pTask = info->pTask;
  ST_TASK_DLOG("%s start. rows:%" PRIu32 ",uid:%"PRIu64, __func__,  numOfRows, uid);
  
  SHashObj* metaCache = isCalc ? info->pTableMetaCacheCalc : info->pTableMetaCacheTrigger;
  SExprInfo*   pExprInfo = isCalc ? info->pExprInfoCalcTag : info->pExprInfoTriggerTag;
  int32_t      numOfExpr = isCalc ? info->numOfExprCalcTag : info->numOfExprTriggerTag;
  
  code = fillTag(metaCache, pExprInfo, numOfExpr, uid, pBlock, currentRow, numOfRows, numOfBlocks, &info->lock);
  STREAM_CHECK_RET_GOTO(code);

end:
  return code;
}

static int32_t processHistoryTriggerTag(SStreamTriggerReaderInfo* pReader, int64_t historyVersion,
                                         SSDataBlock* pBlock, SHashObj** ppTags) {
  if (historyVersion == 0) {
    return processTag(pReader, false, pBlock->info.id.uid, pBlock, 0, pBlock->info.rows, 1);
  }
  if (pReader->numOfExprTriggerTag == 0) return TSDB_CODE_SUCCESS;
  if (*ppTags == NULL) {
    *ppTags = taosHashInit(4, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT), false, HASH_NO_LOCK);
    if (*ppTags == NULL) return terrno;
    taosHashSetFreeFp(*ppTags, freeStreamTagSnapshot);
  }
  tb_uid_t uid = pBlock->info.id.uid;
  if (taosHashGet(*ppTags, &uid, sizeof(uid)) == NULL) {
    int64_t tagVersion = 0;
    TAOS_CHECK_RETURN(vnodeGetStateHistoryTagVersion(pReader->pVnode, pReader, historyVersion, uid, &tagVersion));
    TAOS_CHECK_RETURN(cacheTagImpl(pReader->pVnode, *ppTags, pReader->pExprInfoTriggerTag,
                                  pReader->numOfExprTriggerTag, &pReader->storageApi, uid, tagVersion,
                                  true, 0, NULL, true));
  }
  return fillTag(*ppTags, pReader->pExprInfoTriggerTag, pReader->numOfExprTriggerTag, uid,
                 pBlock, 0, pBlock->info.rows, 1, &pReader->lock);
}

int32_t getRowRange(SColData* pCol, STimeWindow* window, int32_t* rowStart, int32_t* rowEnd, int32_t* nRows) {
  int32_t code = 0;
  int32_t lino = 0;
  *nRows = 0;
  *rowStart = 0;
  *rowEnd = pCol->nVal;
  if (window != NULL) {
    SColVal colVal = {0};
    *rowStart = -1;
    *rowEnd = -1;
    for (int32_t k = 0; k < pCol->nVal; k++) {
      STREAM_CHECK_RET_GOTO(tColDataGetValue(pCol, k, &colVal));
      int64_t ts = VALUE_GET_TRIVIAL_DATUM(&colVal.value);
      if (ts >= window->skey && *rowStart == -1) {
        *rowStart = k;
      }
      if (ts > window->ekey && *rowEnd == -1) {
        *rowEnd = k;
      }
    }
    STREAM_CHECK_CONDITION_GOTO(*rowStart == -1 || *rowStart == *rowEnd, TDB_CODE_SUCCESS);

    if (*rowStart != -1 && *rowEnd == -1) {
      *rowEnd = pCol->nVal;
    }
  }
  *nRows = *rowEnd - *rowStart;

end:
  return code;
}

static void initWalNullMasks(SSDataBlock* block, int32_t maskStart, int32_t start, int32_t rows) {
  if (maskStart < 0) return;
  for (int32_t i = 0; i < (maskStart + 63) / 64; ++i) {
    SColumnInfoData* mask = taosArrayGet(block->pDataBlock, maskStart + i);
    memset((uint64_t*)mask->pData + start, 0, rows * sizeof(uint64_t));
  }
}

static void markWalNull(SSDataBlock* block, int32_t maskStart, int32_t slot, int32_t row) {
  if (maskStart < 0) return;
  SColumnInfoData* mask = taosArrayGet(block->pDataBlock, maskStart + slot / 64);
  ((uint64_t*)mask->pData)[row] |= (uint64_t)1 << (slot % 64);
}

static int32_t setColData(int64_t rows, int32_t rowStart, int32_t rowEnd, SColData* colData, SColumnInfoData* pColData,
                          SSDataBlock* block, int32_t maskStart, int32_t slot) {
  int32_t code = 0;
  int32_t lino = 0;
  for (int32_t k = rowStart; k < rowEnd; k++) {
    SColVal colVal = {0};
    STREAM_CHECK_RET_GOTO(tColDataGetValue(colData, k, &colVal));
    if (COL_VAL_IS_NULL(&colVal)) markWalNull(block, maskStart, slot, rows + k - rowStart);
    if (IS_VAR_DATA_TYPE(colVal.value.type)) {
      STREAM_CHECK_RET_GOTO(varColSetVarData(pColData, rows + k - rowStart,
                                             (const char*)colVal.value.pData, colVal.value.nData,
                                             !COL_VAL_IS_VALUE(&colVal)));
    } else {
      STREAM_CHECK_RET_GOTO(colDataSetVal(pColData, rows + k - rowStart, VALUE_GET_DATUM(&colVal.value, colVal.value.type),
                                          !COL_VAL_IS_VALUE(&colVal)));
    }    
  }
  end:
  return code;
  }

static int32_t getColId(int64_t suid, int64_t uid, int16_t i, SStreamTriggerReaderInfo* sStreamReaderInfo, SSTriggerWalNewRsp* rsp, int16_t* colId) {
  int32_t code = 0;
  int32_t lino = 0;
  int64_t id[2] = {suid, uid};
  taosRLockLatch(&sStreamReaderInfo->lock);
  SSHashObj* mapping = rsp->isCalc ? sStreamReaderInfo->uidHashCalc : sStreamReaderInfo->uidHashTrigger;
  void*      px = tSimpleHashGet(mapping, id, sizeof(id));
  STREAM_CHECK_NULL_GOTO(px, TSDB_CODE_INVALID_PARA);
  SSHashObj* uInfo = *(SSHashObj **)px;
  STREAM_CHECK_NULL_GOTO(uInfo, TSDB_CODE_INVALID_PARA);
  int16_t*  tmp = tSimpleHashGet(uInfo, &i, sizeof(i));
  if (tmp != NULL) {
    *colId = *tmp;
  } else {
    *colId = -1;
  }

end:
  taosRUnLockLatch(&sStreamReaderInfo->lock);
  return code;
}

static int32_t getSchemas(SVnode* pVnode, int64_t suid, int64_t uid, int32_t sver, SStreamTriggerReaderInfo* sStreamReaderInfo, STSchema** schema) {
  int32_t code = 0;
  int32_t lino = 0;
  int64_t id = suid != 0 ? suid : uid;
  if (sStreamReaderInfo->isVtableStream) {
    STSchema** schemaTmp = taosHashGet(sStreamReaderInfo->triggerTableSchemaMapVTable, &id, LONG_BYTES);
    if (schemaTmp == NULL || *schemaTmp == NULL || (*schemaTmp)->version != sver) {
      *schema = metaGetTbTSchema(pVnode->pMeta, id, sver, 1);
      STREAM_CHECK_NULL_GOTO(*schema, terrno);
      code = taosHashPut(sStreamReaderInfo->triggerTableSchemaMapVTable, &id, LONG_BYTES, schema, POINTER_BYTES);
      if (code != 0) {
        taosMemoryFree(*schema);
        goto end;
      }
    } else {
      *schema = *schemaTmp;
    }
  } else {
    if (sStreamReaderInfo->triggerTableSchema == NULL || sStreamReaderInfo->triggerTableSchema->version != sver) {
      taosMemoryFree(sStreamReaderInfo->triggerTableSchema);
      sStreamReaderInfo->triggerTableSchema = metaGetTbTSchema(pVnode->pMeta, id, sver, 1);
      STREAM_CHECK_NULL_GOTO(sStreamReaderInfo->triggerTableSchema, terrno);
    }
    *schema = sStreamReaderInfo->triggerTableSchema;
  }
  
end:
  return code;
}

static void freeWalTagVersions(void* pData) {
  taosArrayDestroy(*(SArray**)pData);
}

static int32_t addWalTagVersionTable(SHashObj* pVersions, tb_uid_t uid) {
  if (taosHashGet(pVersions, &uid, sizeof(uid)) != NULL) return TSDB_CODE_SUCCESS;
  SArray* pHistory = taosArrayInit(2, sizeof(int64_t));
  if (pHistory == NULL) return terrno;
  int32_t code = taosHashPut(pVersions, &uid, sizeof(uid), &pHistory, sizeof(pHistory));
  if (code != 0) taosArrayDestroy(pHistory);
  return code;
}

static int32_t buildWalTagVersionHistory(SStreamTriggerReaderInfo* pReader, tb_uid_t uid,
                                        int64_t minVersion, int64_t maxVersion, SHashObj** ppVersions) {
  SHashObj* pVersions = taosHashInit(8, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT), true, HASH_NO_LOCK);
  if (pVersions == NULL) return terrno;
  taosHashSetFreeFp(pVersions, freeWalTagVersions);
  int32_t code = addWalTagVersionTable(pVersions, uid);
  taosRLockLatch(&pReader->lock);
  for (int32_t table = 0; code == 0 && table < taosArrayGetSize(pReader->tableList.pTableList); ++table) {
    SStreamTableKeyInfo* pTable = taosArrayGetP(pReader->tableList.pTableList, table);
    if (pTable != NULL) code = addWalTagVersionTable(pVersions, pTable->uid);
  }
  taosRUnLockLatch(&pReader->lock);
  if (code == 0) {
    code = metaGetTableVersionHistory(((SVnode*)pReader->pVnode)->pMeta, minVersion, maxVersion, pVersions);
  }
  if (code != 0) {
    taosHashCleanup(pVersions);
    return code;
  }
  *ppVersions = pVersions;
  return TSDB_CODE_SUCCESS;
}

int32_t vnodeGetWalTagVersion(SVnode* pVnode, SStreamTriggerReaderInfo* pReader, int64_t version,
                              int64_t firstVersion, tb_uid_t uid, int64_t* pVersion) {
  if (version < 0 || firstVersion < 0 || pVersion == NULL) return TSDB_CODE_INVALID_PARA;
  SMetaInfo info = {0};
  int32_t code = metaGetInfo(pVnode->pMeta, uid, &info, NULL);
  if (code != 0) return code == TSDB_CODE_NOT_FOUND ? TSDB_CODE_PAR_TABLE_NOT_EXIST : code;
  if (info.version <= version) {
    *pVersion = info.version;
    return TSDB_CODE_SUCCESS;
  }
  taosWLockLatch(&pReader->stateHistoryTagLock);
  SArray** ppHistory = taosHashGet(pReader->pWalTagVersions, &uid, sizeof(uid));
  int64_t generation = atomic_load_64(&pVnode->pMeta->tableEntryGen);
  if (ppHistory == NULL || generation != pReader->walTagVersionGeneration ||
      version < pReader->walTagMinVersion || version > pReader->walTagMaxVersion) {
    int64_t minVersion = TMIN(firstVersion, version);
    int64_t maxVersion = TMAX(version, atomic_load_64(&pVnode->state.applied));
    SHashObj* pVersions = NULL;
    code = buildWalTagVersionHistory(pReader, uid, minVersion, maxVersion, &pVersions);
    if (code != 0) goto end;
    taosHashCleanup(pReader->pWalTagVersions);
    pReader->pWalTagVersions = pVersions;
    pReader->walTagVersionDataBytes = 0;
    SArray** history = taosHashIterate(pVersions, NULL);
    while (history != NULL) {
      pReader->walTagVersionDataBytes += sizeof(**history) + (int64_t)(*history)->capacity * (*history)->elemSize;
      history = taosHashIterate(pVersions, history);
    }
    pReader->walTagMinVersion = minVersion;
    pReader->walTagMaxVersion = maxVersion;
    pReader->walTagVersionGeneration = generation;
    ppHistory = taosHashGet(pVersions, &uid, sizeof(uid));
  }
  int32_t first = 0;
  int32_t last = taosArrayGetSize(*ppHistory);
  while (first < last) {
    int32_t middle = first + (last - first) / 2;
    int64_t candidate = *(int64_t*)taosArrayGet(*ppHistory, middle);
    if (candidate > version) first = middle + 1;
    else last = middle;
  }
  if (first == taosArrayGetSize(*ppHistory)) {
    code = TSDB_CODE_PAR_TABLE_NOT_EXIST;
  } else {
    *pVersion = *(int64_t*)taosArrayGet(*ppHistory, first);
  }
end:
  taosWUnLockLatch(&pReader->stateHistoryTagLock);
  return code;
}

static int32_t finishWalDataTarget(SStreamTriggerReaderInfo* sStreamReaderInfo, SSTriggerWalNewRsp* rsp,
                                   SWalMetaGroups* groups, SSDataBlock* pBlock, int64_t uid, int64_t ver,
                                   SWalDataTarget* target, WalMetaResult* walMeta, SStreamWalDataSlice* pSlice,
                                   int32_t blockStart, int32_t numOfRows, bool snapshotTags) {
  int32_t code = 0;
  int32_t lino = 0;
  void*   pTask = sStreamReaderInfo->pTask;
  bool snapshotLocked = false;

  if (numOfRows <= 0) {
    ST_TASK_DLOG("%s no valid data in time range:skey %" PRId64 ", ekey %" PRId64 ", uid:%" PRId64 ", gid:%" PRIu64,
                 __func__, target->window.skey, target->window.ekey, uid, target->gid);
    goto end;
  }

  if (!sStreamReaderInfo->isVtableStream) {
    if (snapshotTags && sStreamReaderInfo->numOfExprTriggerTag > 0) {
      SVnode* pVnode = sStreamReaderInfo->pVnode;
      int64_t generation = atomic_load_64(&pVnode->pMeta->tableEntryGen);
      bool pendingTxn = metaHasPendingTxnEntries(pVnode->pMeta);
      int64_t tagVersion = 0;
      code = vnodeGetWalTagVersion(pVnode, sStreamReaderInfo, ver, walGetFirstVer(pVnode->pWal), uid, &tagVersion);
      if (code == TSDB_CODE_PAR_TABLE_NOT_EXIST) code = TSDB_CODE_WAL_LOG_NOT_EXIST;
      STREAM_CHECK_RET_GOTO(code);
      taosWLockLatch(&sStreamReaderInfo->stateHistoryTagLock);
      snapshotLocked = true;
      if (sStreamReaderInfo->walTagSnapshotGeneration != generation) {
        taosHashClear(sStreamReaderInfo->pWalTagSnapshots);
        taosHashClear(sStreamReaderInfo->pWalTagSnapshotVersions);
        sStreamReaderInfo->walTagSnapshotDataBytes = 0;
        sStreamReaderInfo->walTagSnapshotGeneration = generation;
      }
      if (sStreamReaderInfo->pWalTagSnapshots == NULL) {
        sStreamReaderInfo->pWalTagSnapshots =
            taosHashInit(8, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT), false, HASH_NO_LOCK);
        STREAM_CHECK_NULL_GOTO(sStreamReaderInfo->pWalTagSnapshots, terrno);
        taosHashSetFreeFp(sStreamReaderInfo->pWalTagSnapshots, freeStreamTagSnapshot);
      }
      if (sStreamReaderInfo->pWalTagSnapshotVersions == NULL) {
        sStreamReaderInfo->pWalTagSnapshotVersions =
            taosHashInit(8, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT), false, HASH_NO_LOCK);
        STREAM_CHECK_NULL_GOTO(sStreamReaderInfo->pWalTagSnapshotVersions, terrno);
      }
      const int64_t* cached = taosHashGet(sStreamReaderInfo->pWalTagSnapshotVersions, &uid, sizeof(uid));
      if (pendingTxn || cached == NULL || cached[0] != tagVersion || ver < cached[1]) {
        if (taosHashGet(sStreamReaderInfo->pWalTagSnapshots, &uid, sizeof(uid)) == NULL &&
            (taosHashGetSize(sStreamReaderInfo->pWalTagSnapshots) >= 4096 ||
             sStreamReaderInfo->walTagSnapshotDataBytes >= 64 * 1024 * 1024)) {
          taosHashClear(sStreamReaderInfo->pWalTagSnapshots);
          taosHashClear(sStreamReaderInfo->pWalTagSnapshotVersions);
          sStreamReaderInfo->walTagSnapshotDataBytes = 0;
        }
        SArray** oldTags = taosHashGet(sStreamReaderInfo->pWalTagSnapshots, &uid, sizeof(uid));
        if (oldTags != NULL) {
          int64_t oldBytes = streamTagSnapshotDataBytes(sStreamReaderInfo, *oldTags);
          sStreamReaderInfo->walTagSnapshotDataBytes = TMAX(0, sStreamReaderInfo->walTagSnapshotDataBytes - oldBytes);
        }
        taosHashRemove(sStreamReaderInfo->pWalTagSnapshotVersions, &uid, sizeof(uid));
        taosHashRemove(sStreamReaderInfo->pWalTagSnapshots, &uid, sizeof(uid));
        STREAM_CHECK_RET_GOTO(cacheTagImpl(sStreamReaderInfo->pVnode, sStreamReaderInfo->pWalTagSnapshots,
                                              sStreamReaderInfo->pExprInfoTriggerTag,
                                              sStreamReaderInfo->numOfExprTriggerTag,
                                              &sStreamReaderInfo->storageApi, uid, tagVersion, true, 0, NULL, true));
        SArray** newTags = taosHashGet(sStreamReaderInfo->pWalTagSnapshots, &uid, sizeof(uid));
        if (newTags != NULL) {
          sStreamReaderInfo->walTagSnapshotDataBytes += streamTagSnapshotDataBytes(sStreamReaderInfo, *newTags);
        }
        if (!pendingTxn && !metaHasPendingTxnEntries(pVnode->pMeta)) {
          int64_t versions[2] = {tagVersion, ver};
          STREAM_CHECK_RET_GOTO(taosHashPut(sStreamReaderInfo->pWalTagSnapshotVersions, &uid, sizeof(uid),
                                           versions, sizeof(versions)));
        }
      }
      STREAM_CHECK_RET_GOTO(fillTag(sStreamReaderInfo->pWalTagSnapshots, sStreamReaderInfo->pExprInfoTriggerTag,
                                    sStreamReaderInfo->numOfExprTriggerTag, uid, pBlock, blockStart, numOfRows, 1,
                                    &sStreamReaderInfo->lock));
      if (sStreamReaderInfo->walTagSnapshotDataBytes > 64 * 1024 * 1024) {
        taosHashClear(sStreamReaderInfo->pWalTagSnapshots);
        taosHashClear(sStreamReaderInfo->pWalTagSnapshotVersions);
        sStreamReaderInfo->walTagSnapshotDataBytes = 0;
      }
      taosWUnLockLatch(&sStreamReaderInfo->stateHistoryTagLock);
      snapshotLocked = false;
    } else {
      STREAM_CHECK_RET_GOTO(processTag(sStreamReaderInfo, rsp->isCalc, uid, pBlock, blockStart, numOfRows, 1));
    }
  }

  SColumnInfoData* pColData = taosArrayGetLast(pBlock->pDataBlock);
  STREAM_CHECK_NULL_GOTO(pColData, terrno);
  STREAM_CHECK_RET_GOTO(colDataSetNItems(pColData, blockStart, (const char*)&ver, numOfRows, 1, false));

  STREAM_CHECK_NULL_GOTO(pSlice, TSDB_CODE_INVALID_PARA);
  ST_TASK_DLOG("%s process submit data:skey %" PRId64 ", ekey %" PRId64 ", id %" PRIu64 ", uid:%" PRId64
               ", ver:%" PRId64 ", row index:%d, rows:%d",
               __func__, target->window.skey, target->window.ekey, target->gid, uid, ver, pSlice->currentRowIdx,
               numOfRows);
  pSlice->currentRowIdx += numOfRows;
  pBlock->info.rows += numOfRows;

  if (groups != NULL) {
    STREAM_CHECK_RET_GOTO(putWalMetaResult(groups, target->gid, walMeta->skey, walMeta->ekey));
  }

end:
  if (snapshotLocked) taosWUnLockLatch(&sStreamReaderInfo->stateHistoryTagLock);
  return code;
}

static int32_t scanSubmitTbData(SVnode* pVnode, SDecoder* pCoder, SStreamTriggerReaderInfo* sStreamReaderInfo,
                                SSHashObj* ranges, SWalMetaGroups* groups, SSTriggerWalNewRsp* rsp, int64_t ver,
                                bool snapshotTags) {
  int32_t       code = 0;
  int32_t       lino = 0;
  WalMetaResult walMeta = {0};
  void*         pTask = sStreamReaderInfo->pTask;
  SSDataBlock*  pBlock = (SSDataBlock*)rsp->dataBlock;
  SArray*       targets = NULL;
  int32_t       maskStart = tStreamWalNullMaskSlot(pBlock);
  bool          expandRollupGids = isRollupMultiReader(sStreamReaderInfo);

  if (tStartDecode(pCoder) < 0) {
    ST_TASK_ELOG("vgId:%d %s invalid submit data", TD_VID(pVnode), __func__);
    return TSDB_CODE_INVALID_MSG;
  }

  SSubmitTbData submitTbData = {0};
  uint8_t       version = 0;
  if (tDecodeI32v(pCoder, &submitTbData.flags) < 0) {
    ST_TASK_ELOG("vgId:%d %s invalid submit data flags", TD_VID(pVnode), __func__);
    code = TSDB_CODE_INVALID_MSG;
    TSDB_CHECK_CODE(code, lino, end);
  }
  version = (submitTbData.flags >> 8) & 0xff;
  submitTbData.flags = submitTbData.flags & 0xff;
  // STREAM_CHECK_CONDITION_GOTO(version < 2, TDB_CODE_SUCCESS);
  if (submitTbData.flags & SUBMIT_REQ_AUTO_CREATE_TABLE) {
    if (tStartDecode(pCoder) < 0) {
      ST_TASK_ELOG("vgId:%d %s invalid auto create table data", TD_VID(pVnode), __func__);
      code = TSDB_CODE_INVALID_MSG;
      TSDB_CHECK_CODE(code, lino, end);
    }
    tEndDecode(pCoder);
  }

  if (tDecodeI64(pCoder, &submitTbData.suid) < 0) {
    ST_TASK_ELOG("vgId:%d %s invalid submit data suid", TD_VID(pVnode), __func__);
    code = TSDB_CODE_INVALID_MSG;
    TSDB_CHECK_CODE(code, lino, end);
  }
  if (tDecodeI64(pCoder, &submitTbData.uid) < 0) {
    ST_TASK_ELOG("vgId:%d %s invalid submit data uid", TD_VID(pVnode), __func__);
    code = TSDB_CODE_INVALID_MSG;
    TSDB_CHECK_CODE(code, lino, end);
  }

  ST_TASK_DLOG("%s uid:%" PRId64 ", suid:%" PRId64 ", ver:%" PRId64, __func__, submitTbData.uid, submitTbData.suid,
               ver);

  SWalDataTarget singleTarget = {.gid = 0, .window = {.skey = INT64_MIN, .ekey = INT64_MAX}};
  if (rsp->uidHash != NULL) {
    uint64_t* gid = tSimpleHashGet(rsp->uidHash, &submitTbData.uid, LONG_BYTES);
    STREAM_CHECK_CONDITION_GOTO(gid == NULL, TDB_CODE_SUCCESS);
    ST_TASK_DLOG("%s get uid gid from uidHash, uid:%" PRId64 ", suid:%" PRId64 " gid:%" PRIu64, __func__,
                  submitTbData.uid, submitTbData.suid, *gid);
    singleTarget.gid = *gid;
  }
  if (expandRollupGids) {
    targets = taosArrayInit(4, sizeof(SWalDataTarget));
    STREAM_CHECK_NULL_GOTO(targets, terrno);
    STREAM_CHECK_RET_GOTO(
        collectWalRollupTargets(sStreamReaderInfo, ranges, submitTbData.suid, submitTbData.uid, targets));
    STREAM_CHECK_CONDITION_GOTO(taosArrayGetSize(targets) == 0, TDB_CODE_SUCCESS);
  } else {
    if (singleTarget.gid == 0) {
      STREAM_CHECK_CONDITION_GOTO(
          !uidInTableListSet(sStreamReaderInfo, submitTbData.suid, submitTbData.uid, &singleTarget.gid, rsp->isCalc),
          TDB_CODE_SUCCESS);
    }

    if (ranges != NULL) {
      void* timerange = tSimpleHashGet(ranges, &singleTarget.gid, sizeof(singleTarget.gid));
      if (timerange == NULL) goto end;
      int64_t* pRange = (int64_t*)timerange;
      singleTarget.window.skey = pRange[0];
      singleTarget.window.ekey = pRange[1];
      ST_TASK_DLOG("%s get time range from ranges, uid:%" PRId64 ", suid:%" PRId64 ", gid:%" PRIu64 ", skey:%" PRId64
                   ", ekey:%" PRId64,
                   __func__, submitTbData.uid, submitTbData.suid, singleTarget.gid, singleTarget.window.skey,
                   singleTarget.window.ekey);
    }
  }

  if (tDecodeI32v(pCoder, &submitTbData.sver) < 0) {
    ST_TASK_ELOG("vgId:%d %s invalid submit data sver", TD_VID(pVnode), __func__);
    code = TSDB_CODE_INVALID_MSG;
    TSDB_CHECK_CODE(code, lino, end);
  }

  STSchema* schema = NULL;
  STREAM_CHECK_RET_GOTO(
      getSchemas(pVnode, submitTbData.suid, submitTbData.uid, submitTbData.sver, sStreamReaderInfo, &schema));

  int32_t numOfTargets = expandRollupGids ? taosArrayGetSize(targets) : 1;
  if (submitTbData.flags & SUBMIT_REQ_COLUMN_DATA_FORMAT) {
    uint64_t nColData = 0;
    if (tDecodeU64v(pCoder, &nColData) < 0 || !nColData) {
      ST_TASK_ELOG("vgId:%d %s invalid submit data nColData", TD_VID(pVnode), __func__);
      code = TSDB_CODE_INVALID_MSG;
      TSDB_CHECK_CODE(code, lino, end);
    }

    SColData colData = {0};
    code = tDecodeColData(version, pCoder, &colData, false);
    if (code) {
      ST_TASK_ELOG("vgId:%d %s invalid submit data colData", TD_VID(pVnode), __func__);
      code = TSDB_CODE_INVALID_MSG;
      TSDB_CHECK_CODE(code, lino, end);
    }

    if (colData.type != TSDB_DATA_TYPE_TIMESTAMP || colData.flag != HAS_VALUE) {
      ST_TASK_ELOG("vgId:%d %s invalid submit timestamp column", TD_VID(pVnode), __func__);
      code = TSDB_CODE_INVALID_MSG;
      TSDB_CHECK_CODE(code, lino, end);
    }

    if (colData.nVal == 0) goto end;
    walMeta.skey = walColumnTimestamp(&colData, 0);
    walMeta.ekey = walColumnTimestamp(&colData, colData.nVal - 1);
    int32_t colDataPos = pCoder->pos;

    for (int32_t t = 0; t < numOfTargets; ++t) {
      SWalDataTarget* target = expandRollupGids ? taosArrayGet(targets, t) : &singleTarget;
      STREAM_CHECK_NULL_GOTO(target, terrno);

      int32_t rowStart = 0;
      int32_t rowEnd = 0;
      int32_t numOfRows = 0;
      STREAM_CHECK_RET_GOTO(getRowRange(&colData, &target->window, &rowStart, &rowEnd, &numOfRows));
      if (numOfRows <= 0) {
        ST_TASK_WLOG("%s no valid column data, uid:%" PRId64 ", gid:%" PRIu64, __func__, submitTbData.uid, target->gid);
        continue;
      }

      SStreamWalDataSlice* pSlice = getWalDataSlice(sStreamReaderInfo, rsp, submitTbData.uid, target->gid);
      STREAM_CHECK_NULL_GOTO(pSlice, TSDB_CODE_INVALID_PARA);

      int32_t blockStart = pSlice->currentRowIdx;
      int32_t sliceEnd = pSlice->startRowIdx + pSlice->numRows;
      if (blockStart >= sliceEnd) {
        ST_TASK_WLOG("%s skip column data beyond slice uid:%" PRId64 ", gid:%" PRIu64 ", ver:%" PRId64
                     ", currentRowIdx:%d, sliceEnd:%d",
                     __func__, submitTbData.uid, target->gid, ver, blockStart, sliceEnd);
        continue;
      }
      int32_t availableRows = sliceEnd - blockStart;
      if (numOfRows > availableRows) {
        ST_TASK_WLOG("%s truncate column data to slice uid:%" PRId64 ", gid:%" PRIu64 ", ver:%" PRId64
                     ", sliceRows:%d, inputRows:%d, currentRowIdx:%d",
                     __func__, submitTbData.uid, target->gid, ver, availableRows, numOfRows, blockStart);
        rowEnd = rowStart + availableRows;
        numOfRows = availableRows;
      }
      initWalNullMasks(pBlock, maskStart, blockStart, numOfRows);
      for (int16_t i = 0; i < taosArrayGetSize(pBlock->pDataBlock); i++) {
        SColumnInfoData* pColData = taosArrayGet(pBlock->pDataBlock, i);
        STREAM_CHECK_NULL_GOTO(pColData, terrno);
        if (pColData->info.colId == STREAM_WAL_PHYSICAL_TS_COL_ID) {
          STREAM_CHECK_RET_GOTO(setColData(blockStart, rowStart, rowEnd, &colData, pColData, pBlock, maskStart, i));
          continue;
        }
        if (pColData->info.colId == STREAM_WAL_NULL_MASK_COL_ID) continue;
        if (pColData->info.colId <= -1) {
          pColData->hasNull = true;
          continue;
        }
        if (pColData->info.colId == PRIMARYKEY_TIMESTAMP_COL_ID) {
          STREAM_CHECK_RET_GOTO(setColData(blockStart, rowStart, rowEnd, &colData, pColData, pBlock, maskStart, i));
          continue;
        }

        int16_t colId = 0;
        if (sStreamReaderInfo->isVtableStream) {
          STREAM_CHECK_RET_GOTO(getColId(submitTbData.suid, submitTbData.uid, i, sStreamReaderInfo, rsp, &colId));
          ST_TASK_TLOG("%s vtable colId:%d, i:%d, uid:%" PRId64, __func__, colId, i, submitTbData.uid);
        } else {
          colId = pColData->info.colId;
        }

        if (colId == colData.cid) {
          STREAM_CHECK_RET_GOTO(setColData(blockStart, rowStart, rowEnd, &colData, pColData, pBlock, maskStart, i));
          continue;
        }
        pCoder->pos = colDataPos;
        uint64_t j = 1;
        for (; j < nColData; j++) {
          SColData column = {0};
          if (tDecodeColDataByCid(version, pCoder, colId, &column)) {
            STREAM_CHECK_RET_GOTO(TSDB_CODE_INVALID_MSG);
          }
          if (column.cid == colId) {
            STREAM_CHECK_RET_GOTO(setColData(blockStart, rowStart, rowEnd, &column, pColData, pBlock, maskStart, i));
            break;
          }
        }
        if (j == nColData) {
          colDataSetNNULL(pColData, blockStart, numOfRows);
        }
      }

      STREAM_CHECK_RET_GOTO(finishWalDataTarget(sStreamReaderInfo, rsp, groups, pBlock, submitTbData.uid, ver, target,
                                                &walMeta, pSlice, blockStart, numOfRows, snapshotTags));
    }
  } else {
    uint64_t nRow = 0;
    STREAM_CHECK_RET_GOTO(decodeWalRowCount(pCoder, &nRow));
    int32_t rowsPos = pCoder->pos;

    for (int32_t t = 0; t < numOfTargets; ++t) {
      SWalDataTarget* target = expandRollupGids ? taosArrayGet(targets, t) : &singleTarget;
      STREAM_CHECK_NULL_GOTO(target, terrno);
      SStreamWalDataSlice* pSlice = getWalDataSlice(sStreamReaderInfo, rsp, submitTbData.uid, target->gid);
      if (pSlice == NULL) {
        ST_TASK_WLOG("%s no row data slice, uid:%" PRId64 ", gid:%" PRIu64, __func__, submitTbData.uid, target->gid);
        continue;
      }

      int32_t blockStart = pSlice->currentRowIdx;
      int32_t sliceEnd = pSlice->startRowIdx + pSlice->numRows;
      if (blockStart >= sliceEnd) {
        ST_TASK_WLOG("%s skip row data beyond slice uid:%" PRId64 ", gid:%" PRIu64 ", ver:%" PRId64
                     ", currentRowIdx:%d, sliceEnd:%d",
                     __func__, submitTbData.uid, target->gid, ver, blockStart, sliceEnd);
        continue;
      }
      int32_t availableRows = sliceEnd - blockStart;
      int32_t numOfRows = 0;
      pCoder->pos = rowsPos;
      for (uint64_t iRow = 0; iRow < nRow; ++iRow) {
        SRow* pRow = NULL;
        STREAM_CHECK_CONDITION_GOTO(tDecodeRow(pCoder, &pRow) != 0, TSDB_CODE_INVALID_MSG);

#ifndef NO_UNALIGNED_ACCESS
        TSKEY rowTs = pRow->ts;
#else
        TSKEY rowTs = taosGetInt64Aligned(&pRow->ts);
#endif
        if (iRow == 0) {
          walMeta.skey = rowTs;
        }
        if (iRow == nRow - 1) {
          walMeta.ekey = rowTs;
        }

        if (rowTs < target->window.skey || rowTs > target->window.ekey) {
          continue;
        }

        if (numOfRows >= availableRows) {
          ST_TASK_WLOG("%s truncate row data to slice uid:%" PRId64 ", gid:%" PRIu64 ", ver:%" PRId64
                       ", sliceRows:%d, walRows:%" PRIu64 ", currentRowIdx:%d",
                       __func__, submitTbData.uid, target->gid, ver, availableRows, nRow, blockStart);
          continue;
        }
        initWalNullMasks(pBlock, maskStart, blockStart + numOfRows, 1);
        for (int16_t i = 0; i < taosArrayGetSize(pBlock->pDataBlock); i++) {
          SColumnInfoData* pColData = taosArrayGet(pBlock->pDataBlock, i);
          STREAM_CHECK_NULL_GOTO(pColData, terrno);
          if (pColData->info.colId == STREAM_WAL_PHYSICAL_TS_COL_ID) {
            STREAM_CHECK_RET_GOTO(colDataSetVal(pColData, blockStart + numOfRows, (const char*)&rowTs, false));
            continue;
          }
          if (pColData->info.colId == STREAM_WAL_NULL_MASK_COL_ID) continue;
          if (pColData->info.colId <= -1) {
            pColData->hasNull = true;
            continue;
          }
          int16_t colId = 0;
          if (sStreamReaderInfo->isVtableStream) {
            STREAM_CHECK_RET_GOTO(getColId(submitTbData.suid, submitTbData.uid, i, sStreamReaderInfo, rsp, &colId));
            ST_TASK_TLOG("%s vtable colId:%d, i:%d, uid:%" PRId64, __func__, colId, i, submitTbData.uid);
          } else {
            colId = pColData->info.colId;
          }

          SColVal colVal = {0};
          const STColumn* sourceCol = tTSchemaSearchColumn(schema, colId);
          if (sourceCol) {
            STREAM_CHECK_RET_GOTO(tRowGet(pRow, schema, sourceCol - schema->columns, &colVal));
          }
          if (sourceCol && COL_VAL_IS_VALUE(&colVal)) {
            if (IS_VAR_DATA_TYPE(colVal.value.type)) {
              STREAM_CHECK_RET_GOTO(varColSetVarData(pColData, blockStart + numOfRows, (const char*)colVal.value.pData,
                                                     colVal.value.nData, !COL_VAL_IS_VALUE(&colVal)));
              ST_TASK_TLOG(
                  "%s vtable colId:%d, i:%d, colData:%p, data:%s, len:%d, rowIndex:%d, offset:%d, uid:%" PRId64,
                  __func__, colId, i, pColData, (const char*)colVal.value.pData, colVal.value.nData,
                  blockStart + numOfRows, pColData->varmeta.offset[blockStart + numOfRows], submitTbData.uid);
            } else {
              STREAM_CHECK_RET_GOTO(colDataSetVal(pColData, blockStart + numOfRows,
                                                  VALUE_GET_DATUM(&colVal.value, colVal.value.type), false));
            }
          } else {
            if (sourceCol && COL_VAL_IS_NULL(&colVal)) markWalNull(pBlock, maskStart, i, blockStart + numOfRows);
            colDataSetNULL(pColData, blockStart + numOfRows);
          }
        }

        numOfRows++;
      }

      STREAM_CHECK_RET_GOTO(finishWalDataTarget(sStreamReaderInfo, rsp, groups, pBlock, submitTbData.uid, ver, target,
                                                &walMeta, pSlice, blockStart, numOfRows, snapshotTags));
    }
  }

end:
  if (code != 0) {
    ST_TASK_ELOG("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  taosArrayDestroy(targets);
  tEndDecode(pCoder);
  return code;
}
static int32_t scanSubmitData(SVnode* pVnode, SStreamTriggerReaderInfo* sStreamReaderInfo, void* data, int32_t len,
                               SSHashObj* ranges, SSTriggerWalNewRsp* rsp, int64_t ver, bool snapshotTags) {
  int32_t        code = 0;
  int32_t        lino = 0;
  SDecoder       decoder = {0};
  SWalMetaGroups groups = {.dataScan = true};

  if (len < 0) return TSDB_CODE_INVALID_MSG;
  tDecoderInit(&decoder, data, len);
  if (tStartDecode(&decoder) < 0) {
    code = TSDB_CODE_INVALID_MSG;
    TSDB_CHECK_CODE(code, lino, end);
  }

  uint64_t nSubmitTbData = 0;
  if (tDecodeU64v(&decoder, &nSubmitTbData) < 0) {
    code = TSDB_CODE_INVALID_MSG;
    TSDB_CHECK_CODE(code, lino, end);
  }

  SWalMetaGroups* metaGroups = rsp->metaBlock != NULL ? &groups : NULL;
  for (uint64_t i = 0; i < nSubmitTbData; i++) {
    STREAM_CHECK_RET_GOTO(scanSubmitTbData(pVnode, &decoder, sStreamReaderInfo, ranges, metaGroups, rsp, ver,
                                           snapshotTags));
  }

  tEndDecode(&decoder);
  // Keep the combined data/metadata marker distinct so consumers can track the admitted WAL version.
  code = appendWalMetaResults(sStreamReaderInfo, rsp, &groups, ver, "scanSubmitData process meta data");

end:
  if (groups.byId != NULL) tSimpleHashClear(groups.byId);
  tDecoderClear(&decoder);
  return code;
}

static int32_t scanSubmitTbDataPre(SDecoder *pCoder, SStreamTriggerReaderInfo* sStreamReaderInfo, SSHashObj* ranges, 
  uint64_t* gid, int64_t* uid, int32_t* numOfRows, SSTriggerWalNewRsp* rsp, int64_t ver) {
  int32_t code = 0;
  int32_t lino = 0;
  void* pTask = sStreamReaderInfo->pTask;
  SArray* targets = NULL;
  bool    expandRollupGids = isRollupMultiReader(sStreamReaderInfo);

  if (tStartDecode(pCoder) < 0) return TSDB_CODE_INVALID_MSG;

  SSubmitTbData submitTbData = {0};
  uint8_t       version = 0;
  if (tDecodeI32v(pCoder, &submitTbData.flags) < 0) {
    code = TSDB_CODE_INVALID_MSG;
    TSDB_CHECK_CODE(code, lino, end);
  }
  version = (submitTbData.flags >> 8) & 0xff;
  submitTbData.flags = submitTbData.flags & 0xff;

  // STREAM_CHECK_CONDITION_GOTO(version < 2, TDB_CODE_SUCCESS);
  if (submitTbData.flags & SUBMIT_REQ_AUTO_CREATE_TABLE) {
    submitTbData.pCreateTbReq = taosMemoryCalloc(1, sizeof(SVCreateTbReq));
    STREAM_CHECK_NULL_GOTO(submitTbData.pCreateTbReq, terrno);
    STREAM_CHECK_RET_GOTO(tDecodeSVCreateTbReq(pCoder, submitTbData.pCreateTbReq));
    STREAM_CHECK_RET_GOTO(processAutoCreateTableNew(sStreamReaderInfo, submitTbData.pCreateTbReq, ver, NULL));
  }

  // submit data
  if (tDecodeI64(pCoder, &submitTbData.suid) < 0) {
    code = TSDB_CODE_INVALID_MSG;
    TSDB_CHECK_CODE(code, lino, end);
  }
  if (tDecodeI64(pCoder, uid) < 0) {
    code = TSDB_CODE_INVALID_MSG;
    TSDB_CHECK_CODE(code, lino, end);
  }
  if (submitTbData.flags & SUBMIT_REQ_STREAM_NOTIFY) {
    SVCreateTbReq child = {.type = TSDB_CHILD_TABLE, .uid = *uid, .name = "notification"};
    child.ctb.suid = submitTbData.suid;
    STREAM_CHECK_RET_GOTO(processNotifyTableNew(sStreamReaderInfo, &child, ver));
  }
  ST_TASK_DLOG("%s uid:%" PRId64 ", suid:%" PRId64, __func__, *uid, submitTbData.suid);
  STimeWindow window = {.skey = INT64_MIN, .ekey = INT64_MAX};

  if (expandRollupGids) {
    targets = taosArrayInit(4, sizeof(SWalDataTarget));
    STREAM_CHECK_NULL_GOTO(targets, terrno);
    STREAM_CHECK_RET_GOTO(collectWalRollupTargets(sStreamReaderInfo, ranges, submitTbData.suid, *uid, targets));
    STREAM_CHECK_CONDITION_GOTO(taosArrayGetSize(targets) == 0, TDB_CODE_SUCCESS);
  } else {
    STREAM_CHECK_CONDITION_GOTO(!uidInTableListSet(sStreamReaderInfo, submitTbData.suid, *uid, gid, rsp->isCalc),
                                TDB_CODE_SUCCESS);

    if (ranges != NULL) {
      void* timerange = tSimpleHashGet(ranges, gid, sizeof(*gid));
      if (timerange == NULL) goto end;
      int64_t* pRange = (int64_t*)timerange;
      window.skey = pRange[0];
      window.ekey = pRange[1];
    }
  }

  if (tDecodeI32v(pCoder, &submitTbData.sver) < 0) {
    code = TSDB_CODE_INVALID_MSG;
    TSDB_CHECK_CODE(code, lino, end);
  }

  if (submitTbData.flags & SUBMIT_REQ_COLUMN_DATA_FORMAT) {
    uint64_t nColData = 0;
    if (tDecodeU64v(pCoder, &nColData) < 0 || nColData == 0) {
      code = TSDB_CODE_INVALID_MSG;
      TSDB_CHECK_CODE(code, lino, end);
    }

    SColData colData = {0};
    code = tDecodeColData(version, pCoder, &colData, false);
    if (code) {
      code = TSDB_CODE_INVALID_MSG;
      TSDB_CHECK_CODE(code, lino, end);
    }

    if (colData.type != TSDB_DATA_TYPE_TIMESTAMP || colData.flag != HAS_VALUE) {
      code = TSDB_CODE_INVALID_MSG;
      TSDB_CHECK_CODE(code, lino, end);
    }
    int32_t rowStart = 0;
    int32_t rowEnd = 0;
    if (expandRollupGids) {
      int32_t numOfTargets = taosArrayGetSize(targets);
      for (int32_t i = 0; i < numOfTargets; ++i) {
        SWalDataTarget* target = taosArrayGet(targets, i);
        STREAM_CHECK_NULL_GOTO(target, terrno);
        int32_t targetRows = 0;
        if (target->window.skey != INT64_MIN || target->window.ekey != INT64_MAX) {
          STREAM_CHECK_RET_GOTO(getRowRange(&colData, &target->window, &rowStart, &rowEnd, &targetRows));
        } else {
          targetRows = colData.nVal;
        }
        STREAM_CHECK_RET_GOTO(addWalDataSlice(sStreamReaderInfo, rsp, *uid, target->gid, targetRows, ver));
        *gid = target->gid;
        *numOfRows += targetRows;
      }
    } else if (window.skey != INT64_MIN || window.ekey != INT64_MAX) {
      STREAM_CHECK_RET_GOTO(getRowRange(&colData, &window, &rowStart, &rowEnd, numOfRows));
    } else {
      (*numOfRows) = colData.nVal;
    }
  } else {
    uint64_t nRow = 0;
    STREAM_CHECK_RET_GOTO(decodeWalRowCount(pCoder, &nRow));

    if (expandRollupGids) {
      int32_t rowsPos = pCoder->pos;
      int32_t numOfTargets = taosArrayGetSize(targets);
      for (int32_t i = 0; i < numOfTargets; ++i) {
        SWalDataTarget* target = taosArrayGet(targets, i);
        STREAM_CHECK_NULL_GOTO(target, terrno);
        int32_t targetRows = 0;
        pCoder->pos = rowsPos;
        for (uint64_t iRow = 0; iRow < nRow; ++iRow) {
          SRow* pRow = NULL;
          STREAM_CHECK_CONDITION_GOTO(tDecodeRow(pCoder, &pRow) != 0, TSDB_CODE_INVALID_MSG);
          if ((target->window.skey != INT64_MIN || target->window.ekey != INT64_MAX) &&
              (pRow->ts < target->window.skey || pRow->ts > target->window.ekey)) {
            continue;
          }
          targetRows++;
        }
        STREAM_CHECK_RET_GOTO(addWalDataSlice(sStreamReaderInfo, rsp, *uid, target->gid, targetRows, ver));
        *gid = target->gid;
        *numOfRows += targetRows;
      }
    } else if (window.skey != INT64_MIN || window.ekey != INT64_MAX) {
      for (uint64_t iRow = 0; iRow < nRow; ++iRow) {
        SRow* pRow = NULL;
        STREAM_CHECK_CONDITION_GOTO(tDecodeRow(pCoder, &pRow) != 0, TSDB_CODE_INVALID_MSG);
        if (pRow->ts < window.skey || pRow->ts > window.ekey) {
          continue;
        }
        (*numOfRows)++;
      }
    } else {
      (*numOfRows) = nRow;
    }
  }
  
end:
  taosArrayDestroy(targets);
  tdDestroySVCreateTbReq(submitTbData.pCreateTbReq);
  taosMemoryFreeClear(submitTbData.pCreateTbReq);
  tEndDecode(pCoder);
  return code;
}

static int32_t scanSubmitDataPre(SStreamTriggerReaderInfo* sStreamReaderInfo, void* data, int32_t len, SSHashObj* ranges, SSTriggerWalNewRsp* rsp, int64_t ver) {
  int32_t  code = 0;
  int32_t  lino = 0;
  SDecoder decoder = {0};
  void* pTask = sStreamReaderInfo->pTask;

  if (len < 0) return TSDB_CODE_INVALID_MSG;
  tDecoderInit(&decoder, data, len);
  if (tStartDecode(&decoder) < 0) {
    code = TSDB_CODE_INVALID_MSG;
    TSDB_CHECK_CODE(code, lino, end);
  }

  uint64_t nSubmitTbData = 0;
  if (tDecodeU64v(&decoder, &nSubmitTbData) < 0) {
    code = TSDB_CODE_INVALID_MSG;
    TSDB_CHECK_CODE(code, lino, end);
  }
  ST_TASK_DLOG("%s nSubmitTbData:%" PRIu64 ", ver:%"PRId64 " bodyLen:%d", __func__, nSubmitTbData, ver, len);

  bool expandRollupGids = isRollupMultiReader(sStreamReaderInfo);
  for (int32_t i = 0; i < nSubmitTbData; i++) {
    uint64_t gid = -1;
    int64_t  uid = 0;
    int32_t numOfRows = 0;
    STREAM_CHECK_RET_GOTO(scanSubmitTbDataPre(&decoder, sStreamReaderInfo, ranges, &gid, &uid, &numOfRows, rsp, ver));
    if (numOfRows <= 0) {
      ST_TASK_DLOG("%s no valid data uid:%" PRId64 ", gid:%" PRIu64 ", numOfRows:%d, ver:%"PRId64, __func__, uid, gid, numOfRows, ver);
      continue;
    }
    if (!expandRollupGids) {
      STREAM_CHECK_RET_GOTO(addWalDataSlice(sStreamReaderInfo, rsp, uid, gid, numOfRows, ver));
    }
  }

  tEndDecode(&decoder);

end:
  tDecoderClear(&decoder);
  return code;
}

static void buildIndexHash(SSHashObj* indexHash, void* pTask){
  void*   pe = NULL;
  int32_t iter = 0;
  int32_t index = 0;
  while ((pe = tSimpleHashIterate(indexHash, pe, &iter)) != NULL) {
    SStreamWalDataSlice* pInfo = (SStreamWalDataSlice*)pe;
    pInfo->startRowIdx = index;
    pInfo->currentRowIdx = index;
    index += pInfo->numRows;
    ST_TASK_DLOG("%s uid:%" PRId64 ", gid:%" PRIu64 ", startRowIdx:%d, numRows:%d", __func__, pInfo->uid, pInfo->gId,
                 pInfo->startRowIdx, pInfo->numRows);
  }
}

static void printIndexHash(SSHashObj* indexHash, void* pTask){
  if (qDebugFlag & DEBUG_TRACE) {
    void*   pe = NULL;
    int32_t iter = 0;
    while ((pe = tSimpleHashIterate(indexHash, pe, &iter)) != NULL) {
      SStreamWalDataSlice* pInfo = (SStreamWalDataSlice*)pe;
      ST_TASK_TLOG("%s uid:%" PRId64 ", gid:%" PRIu64 ", startRowIdx:%d, numRows:%d", __func__, pInfo->uid, pInfo->gId,
                   pInfo->startRowIdx, pInfo->numRows);
    }
  }
}

static void filterIndexHash(SSHashObj* indexHash, SColumnInfoData* pRet){
  void*   pe = NULL;
  int32_t iter = 0;
  int32_t index = 0;
  int32_t pIndex = 0;
  int8_t* pIndicator = (int8_t*)pRet->pData;
  while ((pe = tSimpleHashIterate(indexHash, pe, &iter)) != NULL) {
    SStreamWalDataSlice* pInfo = (SStreamWalDataSlice*)pe;
    pInfo->startRowIdx = index;
    int32_t size = pInfo->numRows;
    for (int32_t i = 0; i < pInfo->numRows; i++) {
      if (pIndicator && !pIndicator[pIndex++]) {
        size--;
      }
    }
    pInfo->numRows = size;
    index += pInfo->numRows;
    stTrace("stream reader re build index hash uid:%" PRId64 ", gid:%" PRIu64 ", startRowIdx:%d, numRows:%d",
            pInfo->uid, pInfo->gId, pInfo->startRowIdx, pInfo->numRows);
  }
}

static int32_t prepareIndexMetaData(SWalReader* pWalReader, SStreamTriggerReaderInfo* sStreamReaderInfo,
                                    SSTriggerWalNewRsp* resultRsp, int64_t endVer,
                                    bool requireAllVersions, int64_t* firstDataVer) {
  int32_t      code = 0;
  int32_t      lino = 0;
  void* pTask = sStreamReaderInfo->pTask;

  if (resultRsp->ver == walGetLastVer(pWalReader->pWal) + 1) {
    resultRsp->verTime = taosGetTimestampUs();
    goto end;
  }
  SStreamWalArchiveBudget budget = {.startNs = taosGetMonoTimestampNs()};
  code = walReaderSeekVer(pWalReader, resultRsp->ver);
  if (walRecordUnavailable(code)) {
    int64_t first = walGetFirstVer(pWalReader->pWal);
    if (resultRsp->ver < first) {
      STREAM_CHECK_CONDITION_GOTO(requireAllVersions, TSDB_CODE_WAL_LOG_NOT_EXIST);
      resultRsp->ver = endVer > 0 ? TMIN(first, endVer) : first;
      resultRsp->verTime = 0;
      code = TSDB_CODE_SUCCESS;
      goto end;
    }
  }
  STREAM_CHECK_RET_GOTO(code);

  while (1) {
    int64_t nextVer = pWalReader->curVersion;
    if (endVer > 0 && nextVer >= endVer) break;
    if (nextVer > walGetAppliedVer(pWalReader->pWal)) {
      resultRsp->verTime = taosGetTimestampUs();
      break;
    }
    bool archive = false;
    bool archiveOnly = budget.skippedBytes >= STREAM_WAL_ARCHIVE_SKIP_BYTES;
    code = walNextStreamMsg(pWalReader, archiveOnly, &archive);
    // Retention can race a cross-segment probe. Deliver completed pages and let the next poll seek again.
    if (archiveOnly && !requireAllVersions && walRecordUnavailable(code) &&
        nextVer < walGetFirstVer(pWalReader->pWal)) {
      resultRsp->walScanIncomplete = true;
      code = TSDB_CODE_SUCCESS;
      break;
    }
    STREAM_CHECK_RET_GOTO(code);
    if (archiveOnly && !archive) {
      resultRsp->walScanIncomplete = true;
      break;
    }
    SWalCont* wCont = &pWalReader->pHead->head;
    if (endVer > 0 && wCont->version >= endVer) {
      resultRsp->ver = endVer;
      break;
    }
    resultRsp->ver = pWalReader->curVersion;
    resultRsp->verTime = wCont->ingestTs;
    if (archive) {
      // Retention may remove the archive-only prefix before the data pass. Never skip an unverified version.
      if (*firstDataVer == wCont->version) *firstDataVer = resultRsp->ver;
      resultRsp->walScanIncomplete = walArchiveBudgetExhausted(&budget, pWalReader, sStreamReaderInfo, resultRsp);
      ST_TASK_TLOG("%s skip archive wal ver:%" PRId64, __func__, wCont->version);
      if (resultRsp->walScanIncomplete) break;
      continue;
    }
    void*   data = POINTER_SHIFT(walContBody(wCont), sizeof(SMsgHead));
    int32_t len = walContBodyLen(wCont) - sizeof(SMsgHead);
    int64_t ver = wCont->version;
    ST_TASK_DLOG("%s scan wal ver:%" PRId64 ", type:%s, deleteData:%d, deleteTb:%d, msg len:%d", __func__,
      ver, TMSG_INFO(wCont->msgType), sStreamReaderInfo->deleteReCalc, sStreamReaderInfo->deleteOutTbl, len);
    if (wCont->msgType == TDMT_VND_SUBMIT) {
      // return when getting data if there are meta data in vtable scan
      if (shouldStopBeforeSubmitAfterTableChange(sStreamReaderInfo, resultRsp, requireAllVersions)) {
        resultRsp->ver--;
        break;
      }
      data = POINTER_SHIFT(walContBody(wCont), sizeof(SSubmitReq2Msg));
      len = walContBodyLen(wCont) - sizeof(SSubmitReq2Msg);
      STREAM_CHECK_RET_GOTO(scanSubmitDataPre(sStreamReaderInfo, data, len, NULL, resultRsp, ver));
      STREAM_CHECK_RET_GOTO(observeTimeAlignWidthWal(sStreamReaderInfo, wCont, 0, 0, resultRsp));
    } else {
      STREAM_CHECK_RET_GOTO(processMeta(wCont, sStreamReaderInfo, data, len, resultRsp, ver));
    }

    ST_TASK_DLOG("%s scan wal next ver:%" PRId64 ", totalRows:%d", __func__, resultRsp->ver, resultRsp->totalRows);
    if (streamWalResponseBatchFull(sStreamReaderInfo, resultRsp) || resultRsp->needReturn) {
      break;
    }
  }
  
end:
  STREAM_PRINT_LOG_END(code, lino);
  return code;
}

static int32_t prepareIndexData(SWalReader* pWalReader, SStreamTriggerReaderInfo* sStreamReaderInfo, SArray* versions,
                                SSHashObj* ranges, SSTriggerWalNewRsp* rsp, int64_t firstVer, int64_t* pReadVer) {
  int32_t      code = 0;
  int32_t      lino = 0;
  void* pTask = sStreamReaderInfo->pTask;

  for(int32_t i = 0; i < taosArrayGetSize(versions); i++) {
    int64_t *ver = taosArrayGet(versions, i);
    if (ver == NULL || *ver < firstVer) continue;

    *pReadVer = *ver;
    STREAM_CHECK_RET_GOTO(walFetchHead(pWalReader, *ver));
    if(pWalReader->pHead->head.msgType != TDMT_VND_SUBMIT) {
      TAOS_CHECK_RETURN(walSkipFetchBody(pWalReader));
      ST_TASK_TLOG("%s not data, skip, ver:%"PRId64, __func__, *ver);
      continue;
    }
    STREAM_CHECK_RET_GOTO(walFetchBody(pWalReader));

    SWalCont* wCont = &pWalReader->pHead->head;
    if (walIsArchiveSubmit(wCont)) continue;
    void*   pBody = POINTER_SHIFT(walContBody(wCont), sizeof(SSubmitReq2Msg));
    int32_t bodyLen = walContBodyLen(wCont) - sizeof(SSubmitReq2Msg);

    STREAM_CHECK_RET_GOTO(scanSubmitDataPre(sStreamReaderInfo, pBody, bodyLen, ranges, rsp, *ver));
  }
  
end:
  return code;
}

static int32_t filterReaderBlock(SStreamTriggerReaderInfo* pReader, SSDataBlock* pBlock,
                                 SColumnInfoData** ppRet) {
  if (pReader->pFilterInfo == NULL || pBlock->info.rows == 0) return TSDB_CODE_SUCCESS;
  // qStreamFilter rebinds columns in the shared filter before evaluating them.
  taosWLockLatch(&pReader->lock);
  int32_t code = qStreamFilter(pBlock, pReader->pFilterInfo, ppRet);
  taosWUnLockLatch(&pReader->lock);
  return code;
}

static int32_t filterData(SSTriggerWalNewRsp* resultRsp, SStreamTriggerReaderInfo* pReader) {
  int32_t      code = 0;
  int32_t       lino = 0;
  SColumnInfoData* pRet = NULL;

  int64_t totalRows = ((SSDataBlock*)resultRsp->dataBlock)->info.rows;
  STREAM_CHECK_RET_GOTO(filterReaderBlock(pReader, (SSDataBlock*)resultRsp->dataBlock, &pRet));

  if (((SSDataBlock*)resultRsp->dataBlock)->info.rows < totalRows) {
    filterIndexHash(resultRsp->indexHash, pRet);
  }

end:
  colDataDestroy(pRet);
  taosMemoryFree(pRet);
  return code;
}

static int32_t processWalVerMetaDataNew(SVnode* pVnode, SStreamTriggerReaderInfo* sStreamReaderInfo,
                                        SSTriggerWalNewRsp* resultRsp, int64_t endVer,
                                        bool requireAllVersions, int64_t restartReplayCutoffUs,
                                        int64_t restartReplayEndVer, bool restartReplayLookup) {
  int32_t      code = 0;
  int32_t      lino = 0;
  void* pTask = sStreamReaderInfo->pTask;
                                        
  SWalReader* pWalReader = walOpenReader(pVnode->pWal, 0);
  STREAM_CHECK_NULL_GOTO(pWalReader, terrno);
  blockDataEmpty(resultRsp->dataBlock);
  blockDataEmpty(resultRsp->metaBlock);
  if (restartReplayEndVer > 0 && (endVer <= 0 || restartReplayEndVer < endVer)) {
    endVer = restartReplayEndVer;
  }
  if (endVer > 0 && resultRsp->ver >= endVer) {
    if (restartReplayEndVer > 0) {
      STREAM_CHECK_RET_GOTO(finishRestartReplayAtEnd(pWalReader, resultRsp, endVer, requireAllVersions));
    } else {
      resultRsp->ver = endVer;
      resultRsp->verTime = taosGetTimestampUs();
    }
    code = TSDB_CODE_SUCCESS;
    goto end;
  }
  if (restartReplayLookup && endVer > resultRsp->ver) {
    SWalIngestTsLookupResult replayLookup = {.ver = resultRsp->ver};
    STREAM_CHECK_RET_GOTO(walReaderFindVerByIngestTs(pWalReader, resultRsp->ver, endVer,
                                                     restartReplayCutoffUs, &replayLookup));
    STREAM_CHECK_CONDITION_GOTO(requireAllVersions && replayLookup.requiredPrefixMissing,
                                TSDB_CODE_WAL_LOG_NOT_EXIST);
    int64_t replayStartVer = replayLookup.ver;
    if (replayStartVer > endVer) replayStartVer = endVer;
    resultRsp->replayStartVer = replayStartVer;
    resultRsp->restartReplayResolved = true;
    resultRsp->ver = replayStartVer;
    if (resultRsp->ver >= endVer) {
      STREAM_CHECK_RET_GOTO(finishRestartReplayAtEnd(pWalReader, resultRsp, endVer, requireAllVersions));
      code = TSDB_CODE_SUCCESS;
      goto end;
    }
  }
  int64_t firstDataVer = resultRsp->ver;
  STREAM_CHECK_CONDITION_GOTO(requireAllVersions && resultRsp->ver < walGetFirstVer(pWalReader->pWal),
                              TSDB_CODE_WAL_LOG_NOT_EXIST);
  STREAM_CHECK_RET_GOTO(prepareIndexMetaData(pWalReader, sStreamReaderInfo, resultRsp, endVer,
                                              requireAllVersions, &firstDataVer));
  if (restartReplayEndVer > 0 && resultRsp->ver >= endVer) {
    STREAM_CHECK_RET_GOTO(finishRestartReplayAtEnd(pWalReader, resultRsp, endVer, requireAllVersions));
  }
  STREAM_CHECK_CONDITION_GOTO(resultRsp->totalRows == 0, TDB_CODE_SUCCESS);

  buildIndexHash(resultRsp->indexHash, pTask);
  STREAM_CHECK_RET_GOTO(blockDataEnsureCapacity(((SSDataBlock*)resultRsp->dataBlock), resultRsp->totalRows));
  while (firstDataVer < resultRsp->ver) {
    STREAM_CHECK_RET_GOTO(walFetchHead(pWalReader, firstDataVer++));
    if(pWalReader->pHead->head.msgType != TDMT_VND_SUBMIT) {
      STREAM_CHECK_RET_GOTO(walSkipFetchBody(pWalReader));
      continue;
    }
    // Archive records after the first non-archive version can still be interleaved with live rows.
    bool archive = false;
    STREAM_CHECK_RET_GOTO(walFetchStreamBody(pWalReader, false, &archive));
    if (archive) continue;
    SWalCont* wCont = &pWalReader->pHead->head;
    void*   pBody = POINTER_SHIFT(walContBody(wCont), sizeof(SSubmitReq2Msg));
    int32_t bodyLen = walContBodyLen(wCont) - sizeof(SSubmitReq2Msg);
    ST_TASK_DLOG("process wal ver:%" PRId64 ", type:%d, bodyLen:%d", wCont->version, wCont->msgType, bodyLen);
    STREAM_CHECK_RET_GOTO(scanSubmitData(pVnode, sStreamReaderInfo, pBody, bodyLen, NULL, resultRsp, wCont->version,
                                         requireAllVersions && !sStreamReaderInfo->isVtableStream));
  }

  int32_t metaRows = resultRsp->totalRows - ((SSDataBlock*)resultRsp->dataBlock)->info.rows;
  STREAM_CHECK_RET_GOTO(filterData(resultRsp, sStreamReaderInfo));
  resultRsp->totalRows = ((SSDataBlock*)resultRsp->dataBlock)->info.rows + metaRows;

end:
  ST_TASK_DLOG("vgId:%d %s end, get result totalRows:%d, process:%" PRId64 "/%" PRId64, TD_VID(pVnode), __func__,
               resultRsp->totalRows, resultRsp->ver, walGetAppliedVer(pVnode->pWal));
  walCloseReader(pWalReader);
  return code;
}

typedef struct {
  int32_t scale;
  bool    physicalFiner;
  int8_t  logicalPrecision;
  int8_t  sourcePrecision;
  bool    ordinaryVirtual;
} STimeAlignClock;

// TIME_ALIGN shares the clock binding but reads history in its own rounds.
static bool ordinaryVirtualReader(const SStreamTriggerReaderInfo* reader) {
  return reader->isVtableStream && !reader->requireLocalVtableRefs &&
         !reader->timeAlignConsumer;
}

static STimeAlignClock timeAlignClock(const SVnode* vnode, const SStreamTriggerReaderInfo* reader) {
  int32_t source = vnode->config.tsdbCfg.precision;
  int8_t  binding = atomic_load_8((int8_t*)&reader->timeAlignPrecision);
  int32_t logical = binding ? binding - 1 : source;
  int32_t distance = source > logical ? source - logical : logical - source;
  return (STimeAlignClock){
      .scale = distance == 2 ? 1000000 : distance == 1 ? 1000 : 1,
      .physicalFiner = source > logical,
      .logicalPrecision = logical,
      .sourcePrecision = source,
      .ordinaryVirtual = ordinaryVirtualReader(reader)};
}

static STimeAlignClock virtualClock(const SVnode* vnode,
                                   const SStreamTriggerReaderInfo* reader) {
  if (!ordinaryVirtualReader(reader)) return (STimeAlignClock){.scale = 1};
  return timeAlignClock(vnode, reader);
}

static int64_t scaleTimeAlignTick(int64_t tick, int32_t scale) {
  if (tick < INT64_MIN / scale) return INT64_MIN;
  if (tick > INT64_MAX / scale) return INT64_MAX;
  return tick * scale;
}

static int64_t alignedTick(int64_t physical, STimeAlignClock clock) {
  return clock.physicalFiner ? physical / clock.scale : scaleTimeAlignTick(physical, clock.scale);
}

// Invert the virtual timestamp conversion for an inclusive logical interval. All
// physical rows rounding to either endpoint belong to it, including sub-ms rows.
static STimeWindow physicalTimeAlignWindow(STimeWindow logical, STimeAlignClock clock) {
  int64_t n = clock.scale;
  if (n == 1) return logical;
  if (clock.physicalFiner) {
    if (logical.ekey < INT64_MIN / n || logical.skey > INT64_MAX / n) return (STimeWindow){1, 0};
    int64_t lo = scaleTimeAlignTick(logical.skey, n);
    int64_t hi = scaleTimeAlignTick(logical.ekey, n);
    if (logical.skey <= 0) lo = lo < INT64_MIN + n - 1 ? INT64_MIN : lo - (n - 1);
    if (logical.ekey >= 0) hi = hi > INT64_MAX - n + 1 ? INT64_MAX : hi + (n - 1);
    return (STimeWindow){lo, hi};
  }
  int64_t lo = logical.skey == INT64_MIN ? INT64_MIN : logical.skey / n + (logical.skey % n > 0);
  int64_t hi = logical.ekey == INT64_MAX ? INT64_MAX : logical.ekey / n - (logical.ekey % n < 0);
  return (STimeWindow){lo, hi};
}

static int32_t alignTimeColumn(SSDataBlock* block, int32_t slot,
                               STimeAlignClock clock, bool bounds) {
  if (!block || clock.scale == 1 || slot >= blockDataGetNumOfCols(block)) {
    return TSDB_CODE_SUCCESS;
  }
  SColumnInfoData* col = taosArrayGet(block->pDataBlock, slot);
  if (!col) return TSDB_CODE_SUCCESS;
  if (col->info.type == TSDB_DATA_TYPE_TIMESTAMP) {
    col->info.precision = clock.logicalPrecision;
  }
  if (!col->pData) return TSDB_CODE_SUCCESS;
  for (int32_t row = 0; row < block->info.rows; ++row) {
    if (colDataIsNull_s(col, row)) continue;
    int64_t value;
    memcpy(&value, colDataGetData(col, row), sizeof(value));
    // Only range endpoints may use infinity as a sentinel.
    if ((bounds || !clock.ordinaryVirtual) &&
        (value == TSKEY_MIN || value == TSKEY_MAX)) continue;
    if (clock.ordinaryVirtual) {
      int32_t code =
          convertTimePrecisionChecked(value, clock.sourcePrecision,
                                      clock.logicalPrecision, &value);
      TAOS_CHECK_RETURN(code);
    } else {
      value = alignedTick(value, clock);
    }
    colDataSetInt64(col, row, &value);
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t alignTimeAlignRows(SSDataBlock* block, STimeAlignClock clock) {
  if (!block || clock.scale == 1) return TSDB_CODE_SUCCESS;
  for (int32_t i = 0; i < blockDataGetNumOfCols(block); ++i) {
    SColumnInfoData* col = taosArrayGet(block->pDataBlock, i);
    if (col->info.type == TSDB_DATA_TYPE_TIMESTAMP &&
        col->info.colId != STREAM_WAL_PHYSICAL_TS_COL_ID) {
      TAOS_CHECK_RETURN(alignTimeColumn(block, i, clock, false));
    }
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t alignTimeAlignWal(SSTriggerWalNewRsp* rsp,
                                 STimeAlignClock clock) {
  if (clock.scale == 1) return TSDB_CODE_SUCCESS;
  for (int32_t i = 1; i <= 2; ++i) {
    TAOS_CHECK_RETURN(alignTimeColumn(rsp->metaBlock, i, clock, true));
    TAOS_CHECK_RETURN(alignTimeColumn(rsp->deleteBlock, i, clock, true));
  }
  return alignTimeAlignRows(rsp->dataBlock, clock);
}

static int32_t processWalVerDataWithReader(SVnode* pVnode, SStreamTriggerReaderInfo* sStreamReaderInfo,
                                    SArray* versions, SSHashObj* ranges, SSTriggerWalNewRsp* rsp,
                                    bool requireAllVersions, bool snapshotTags, SWalReader* retainedReader) {
  int32_t      code = 0;
  int32_t      lino = 0;
  int64_t      firstVer = walGetFirstVer(pVnode->pWal);
  int64_t      readVer = firstVer;
  STimeAlignClock clock = timeAlignClock(pVnode, sStreamReaderInfo);
  if (retainedReader == NULL && clock.scale != 1) {
    int32_t      iter = 0;
    STimeWindow* window = NULL;
    while ((window = tSimpleHashIterate(ranges, window, &iter))) *window = physicalTimeAlignWindow(*window, clock);
  }

  void* pTask = sStreamReaderInfo->pTask;
  SWalReader* pWalReader = retainedReader != NULL ? retainedReader : walOpenReader(pVnode->pWal, 0);
  STREAM_CHECK_NULL_GOTO(pWalReader, terrno);
  
  if (taosArrayGetSize(versions) > 0) {
    rsp->ver = *(int64_t*)taosArrayGetLast(versions);
  }

retry:
  if (requireAllVersions) {
    for (int32_t i = 0; i < taosArrayGetSize(versions); ++i) {
      int64_t *pVer = taosArrayGet(versions, i);
      STREAM_CHECK_CONDITION_GOTO(pVer == NULL || *pVer < firstVer, TSDB_CODE_WAL_LOG_NOT_EXIST);
    }
  }
  // Use one retention boundary for both passes so the slice sizes match the rows.
  STREAM_CHECK_RET_GOTO(prepareIndexData(pWalReader, sStreamReaderInfo, versions, ranges, rsp, firstVer, &readVer));
  STREAM_CHECK_CONDITION_GOTO(rsp->totalRows == 0, TDB_CODE_SUCCESS);

  ST_TASK_TLOG("%s index hash:%p %d", __func__, rsp->indexHash, tSimpleHashGetSize(rsp->indexHash));
  buildIndexHash(rsp->indexHash, pTask);

  blockDataEmpty(rsp->dataBlock);
  STREAM_CHECK_RET_GOTO(blockDataEnsureCapacity(rsp->dataBlock, rsp->totalRows));

  for(int32_t i = 0; i < taosArrayGetSize(versions); i++) {
    int64_t *ver = taosArrayGet(versions, i);
    if (ver == NULL || *ver < firstVer) continue;
    ST_TASK_TLOG("vgId:%d %s scan wal process:%"PRId64"/%"PRId64, TD_VID(pVnode), __func__, *ver, walGetAppliedVer(pWalReader->pWal));

    readVer = *ver;
    STREAM_CHECK_RET_GOTO(walFetchHead(pWalReader, *ver));
    if(pWalReader->pHead->head.msgType != TDMT_VND_SUBMIT) {
      STREAM_CHECK_RET_GOTO(walSkipFetchBody(pWalReader));
      continue;
    }
    STREAM_CHECK_RET_GOTO(walFetchBody(pWalReader));
    SWalCont* wCont = &pWalReader->pHead->head;
    if (walIsArchiveSubmit(wCont)) continue;
    void*   pBody = POINTER_SHIFT(walContBody(wCont), sizeof(SSubmitReq2Msg));
    int32_t bodyLen = walContBodyLen(wCont) - sizeof(SSubmitReq2Msg);

    STREAM_CHECK_RET_GOTO(scanSubmitData(pVnode, sStreamReaderInfo, pBody, bodyLen, ranges, rsp, wCont->version,
                                         snapshotTags));
  }
  // printDataBlock(rsp->dataBlock, __func__, "processWalVerDataNew");
  STREAM_CHECK_RET_GOTO(filterData(rsp, sStreamReaderInfo));
  rsp->totalRows = ((SSDataBlock*)rsp->dataBlock)->info.rows;

end:
  if (walRecordUnavailable(code)) {
    int64_t retainedVer = walGetFirstVer(pVnode->pWal);
    if (!requireAllVersions && pWalReader != NULL && retainedVer > firstVer && readVer < retainedVer) {
      // Retention can remove a segment during either pass. Discard the partial
      // result and rebuild it from the remaining requested versions.
      ST_TASK_DLOG("vgId:%d WAL retention advanced from:%" PRId64 " to:%" PRId64 ", restart data read at:%" PRId64,
                   TD_VID(pVnode), firstVer, retainedVer, readVer);
      firstVer = retainedVer;
      walReadReset(pWalReader);
      tSimpleHashClear(rsp->indexHash);
      tSimpleHashClear(rsp->uidHash);
      blockDataEmpty(rsp->dataBlock);
      rsp->totalRows = 0;
      rsp->totalDataRows = 0;
      code = TSDB_CODE_SUCCESS;
      goto retry;
    }
  }
  ST_TASK_DLOG("vgId:%d %s end, get result totalRows:%d, process:%" PRId64 "/%" PRId64, TD_VID(pVnode), __func__,
               rsp->totalRows, rsp->ver, walGetAppliedVer(pVnode->pWal));
  if (retainedReader == NULL) walCloseReader(pWalReader);
  return code;
}

static int32_t processWalVerDataNew(SVnode* pVnode, SStreamTriggerReaderInfo* reader,
                                    SArray* versions, SSHashObj* ranges, SSTriggerWalNewRsp* rsp,
                                    bool requireAllVersions, bool snapshotTags) {
  return processWalVerDataWithReader(pVnode, reader, versions, ranges, rsp, requireAllVersions, snapshotTags, NULL);
}

typedef struct {
  col_id_t cid;
  int32_t  slot;
} SRawScanColumn;

typedef struct {
  int32_t sourceSlot;
  int32_t aliasSlot;
} SRawScanAlias;

static int32_t buildRawScanSchemas(void* pTask, SVnode* pVnode, int64_t uid, SStorageAPI* api,
                                   const SRawScanColumn* projection, int32_t count, SArray* sorted, SArray* requested,
                                   int32_t missingColumnCode) {
  int32_t     code = 0, lino = 0;
  SMetaReader metaReader = {0};
  api->metaReaderFn.initReader(&metaReader, pVnode, META_READER_LOCK, &api->metaFn, 0);
  STREAM_CHECK_RET_GOTO(api->metaReaderFn.getTableEntryByUid(&metaReader, uid));

  SSchemaWrapper* sSchemaWrapper = NULL;
  if (metaReader.me.type == TD_CHILD_TABLE) {
    int64_t suid = metaReader.me.ctbEntry.suid;
    tDecoderClear(&metaReader.coder);
    STREAM_CHECK_RET_GOTO(api->metaReaderFn.getTableEntryByUid(&metaReader, suid));
    sSchemaWrapper = &metaReader.me.stbEntry.schemaRow;
  } else if (metaReader.me.type == TD_NORMAL_TABLE) {
    sSchemaWrapper = &metaReader.me.ntbEntry.schemaRow;
  } else {
    ST_TASK_ELOG("invalid table type:%d for uid:%" PRId64, metaReader.me.type, uid);
    code = TSDB_CODE_INVALID_PARA;
    goto end;
  }

  SSchema* byCid = TARRAY_DATA(sorted);
  SSchema* bySlot = TARRAY_DATA(requested);
  int32_t  matched = 0;
  for (int32_t i = 0; i < sSchemaWrapper->nCols && matched < count; ++i) {
    const SSchema* entry = &sSchemaWrapper->pSchema[i];
    // The request is sorted even if replicated metadata retained cids in a different order.
    const SRawScanColumn* prev =
        taosbsearch(&entry->colId, projection, count, sizeof(*projection), compareInt16Val, TD_LT);
    int32_t pos = prev ? (int32_t)(prev - projection) + 1 : 0;
    // Start at the first alias for this cid. Retain the first schema if the input repeats it.
    while (pos < count && compareInt16Val(&projection[pos].cid, &entry->colId) == 0 && !byCid[pos].type) {
      byCid[pos] = *entry;
      bySlot[projection[pos].slot] = *entry;
      ++pos;
      ++matched;
    }
  }
  STREAM_CHECK_CONDITION_GOTO(matched != count, missingColumnCode);

end:
  api->metaReaderFn.clearReader(&metaReader);
  STREAM_PRINT_LOG_END(code, lino);
  return code;
}

static int32_t createTSAndCondition(int64_t start, int64_t end, SLogicConditionNode** pCond,
                                    STargetNode* pTargetNodeTs) {
  int32_t code = 0;
  int32_t lino = 0;

  SColumnNode*         pCol = NULL;
  SColumnNode*         pCol1 = NULL;
  SValueNode*          pVal = NULL;
  SValueNode*          pVal1 = NULL;
  SOperatorNode*       op = NULL;
  SOperatorNode*       op1 = NULL;
  SLogicConditionNode* cond = NULL;

  STREAM_CHECK_RET_GOTO(nodesMakeNode(QUERY_NODE_COLUMN, (SNode**)&pCol));
  pCol->colId = PRIMARYKEY_TIMESTAMP_COL_ID;
  pCol->node.resType.type = TSDB_DATA_TYPE_TIMESTAMP;
  pCol->node.resType.bytes = LONG_BYTES;
  pCol->slotId = pTargetNodeTs->slotId;
  pCol->dataBlockId = pTargetNodeTs->dataBlockId;

  STREAM_CHECK_RET_GOTO(nodesCloneNode((SNode*)pCol, (SNode**)&pCol1));

  STREAM_CHECK_RET_GOTO(nodesMakeNode(QUERY_NODE_VALUE, (SNode**)&pVal));
  pVal->node.resType.type = TSDB_DATA_TYPE_BIGINT;
  pVal->node.resType.bytes = LONG_BYTES;
  pVal->datum.i = start;
  pVal->typeData = start;

  STREAM_CHECK_RET_GOTO(nodesCloneNode((SNode*)pVal, (SNode**)&pVal1));
  pVal1->datum.i = end;
  pVal1->typeData = end;

  STREAM_CHECK_RET_GOTO(nodesMakeNode(QUERY_NODE_OPERATOR, (SNode**)&op));
  op->opType = OP_TYPE_GREATER_EQUAL;
  op->node.resType.type = TSDB_DATA_TYPE_BOOL;
  op->node.resType.bytes = CHAR_BYTES;
  op->pLeft = (SNode*)pCol;
  op->pRight = (SNode*)pVal;
  pCol = NULL;
  pVal = NULL;

  STREAM_CHECK_RET_GOTO(nodesMakeNode(QUERY_NODE_OPERATOR, (SNode**)&op1));
  op1->opType = OP_TYPE_LOWER_EQUAL;
  op1->node.resType.type = TSDB_DATA_TYPE_BOOL;
  op1->node.resType.bytes = CHAR_BYTES;
  op1->pLeft = (SNode*)pCol1;
  op1->pRight = (SNode*)pVal1;
  pCol1 = NULL;
  pVal1 = NULL;

  STREAM_CHECK_RET_GOTO(nodesMakeNode(QUERY_NODE_LOGIC_CONDITION, (SNode**)&cond));
  cond->condType = LOGIC_COND_TYPE_AND;
  cond->node.resType.type = TSDB_DATA_TYPE_BOOL;
  cond->node.resType.bytes = CHAR_BYTES;
  STREAM_CHECK_RET_GOTO(nodesMakeList(&cond->pParameterList));
  STREAM_CHECK_RET_GOTO(nodesListAppend(cond->pParameterList, (SNode*)op));
  op = NULL;
  STREAM_CHECK_RET_GOTO(nodesListAppend(cond->pParameterList, (SNode*)op1));
  op1 = NULL;

  *pCond = cond;

end:
  if (code != 0) {
    nodesDestroyNode((SNode*)pCol);
    nodesDestroyNode((SNode*)pCol1);
    nodesDestroyNode((SNode*)pVal);
    nodesDestroyNode((SNode*)pVal1);
    nodesDestroyNode((SNode*)op);
    nodesDestroyNode((SNode*)op1);
    nodesDestroyNode((SNode*)cond);
  }
  STREAM_PRINT_LOG_END(code, lino);

  return code;
}

/*
static int32_t createExternalConditions(SStreamRuntimeFuncInfo* data, SLogicConditionNode** pCond, STargetNode* pTargetNodeTs, STimeRangeNode* node) {
  int32_t              code = 0;
  int32_t              lino = 0;
  SLogicConditionNode* pAndCondition = NULL;
  SLogicConditionNode* cond = NULL;

  if (pTargetNodeTs == NULL) {
    vError("stream reader %s no ts column", __func__);
    return TSDB_CODE_STREAM_NOT_TABLE_SCAN_PLAN;
  }
  STREAM_CHECK_RET_GOTO(nodesMakeNode(QUERY_NODE_LOGIC_CONDITION, (SNode**)&cond));
  cond->condType = LOGIC_COND_TYPE_OR;
  cond->node.resType.type = TSDB_DATA_TYPE_BOOL;
  cond->node.resType.bytes = CHAR_BYTES;
  STREAM_CHECK_RET_GOTO(nodesMakeList(&cond->pParameterList));

  for (int i = 0; i < taosArrayGetSize(data->pStreamPesudoFuncVals); ++i) {
    data->curIdx = i;

    SReadHandle handle = {0};
    calcTimeRange(node, data, &handle.winRange, &handle.winRangeValid);
    if (!handle.winRangeValid) {
      stError("stream reader %s invalid time range, skey:%" PRId64 ", ekey:%" PRId64, __func__, handle.winRange.skey,
              handle.winRange.ekey);
      continue;
    }
    STREAM_CHECK_RET_GOTO(createTSAndCondition(handle.winRange.skey, handle.winRange.ekey, &pAndCondition, pTargetNodeTs));
    stDebug("%s create condition skey:%" PRId64 ", eksy:%" PRId64, __func__, handle.winRange.skey, handle.winRange.ekey);
    STREAM_CHECK_RET_GOTO(nodesListAppend(cond->pParameterList, (SNode*)pAndCondition));
    pAndCondition = NULL;
  }

  *pCond = cond;

end:
  if (code != 0) {
    nodesDestroyNode((SNode*)pAndCondition);
    nodesDestroyNode((SNode*)cond);
  }
  STREAM_PRINT_LOG_END(code, lino);

  return code;
}
*/

int32_t vnodeCollectNodeGroupReadRange(const SStreamRuntimeFuncInfo* pRuntime, STimeWindow* pRange) {
  if (pRuntime == NULL || pRange == NULL || taosArrayGetSize(pRuntime->curGrpRead) <= 0) {
    return TSDB_CODE_INVALID_PARA;
  }

  pRange->skey = INT64_MAX;
  pRange->ekey = INT64_MIN;
  for (int32_t i = 0; i < taosArrayGetSize(pRuntime->curGrpRead); ++i) {
    const SSTriggerGroupReadInfo* pRead = taosArrayGet(pRuntime->curGrpRead, i);
    if (pRead == NULL) return TSDB_CODE_INVALID_PARA;
    pRange->skey = TMIN(pRange->skey, pRead->firstParam.wstart);
    pRange->ekey = TMAX(pRange->ekey, pRead->lastParam.wend);
  }
  return TSDB_CODE_SUCCESS;
}

int32_t vnodeCalculateNodeGroupReadRange(STimeRangeNode* node, SStreamRuntimeFuncInfo* pRuntime,
                                         SStreamRuntimeFuncInfo* pTmpRuntime, int32_t actualNodeId, STimeWindow* pRange,
                                         bool* pRangeValid) {
  return vnodeCalculateNodeGroupReadRanges(node, pRuntime, pTmpRuntime, actualNodeId, pRange, pRangeValid, NULL);
}

int32_t vnodeCalculateNodeGroupReadRanges(STimeRangeNode* node, SStreamRuntimeFuncInfo* pRuntime,
                                          SStreamRuntimeFuncInfo* pTmpRuntime, int32_t actualNodeId,
                                          STimeWindow* pRange, bool* pRangeValid, SArray** readRanges) {
  if (readRanges != NULL) *readRanges = NULL;
  if (node == NULL || pRuntime == NULL || pTmpRuntime == NULL || pRange == NULL || pRangeValid == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  *pRangeValid = false;
  const int32_t readCount = taosArrayGetSize(pRuntime->curGrpRead);
  if (readCount <= 0) return TSDB_CODE_INVALID_PARA;

  int32_t                      code = TSDB_CODE_SUCCESS;
  SArray*                      pRanges = NULL;
  STimeWindow                  combined = {.skey = INT64_MAX, .ekey = INT64_MIN};
  bool                         combinedValid = false;
  SStreamReaderCalcProjection* pProjection = NULL;
  if (readRanges != NULL) {
    pRanges = taosArrayInit(readCount, sizeof(SReaderReadRange));
    if (pRanges == NULL) return terrno;
  }
  if (node->needCalc) {
    code = stPrepareReaderCalcProjection(pRuntime, actualNodeId, &pProjection);
    if (code != TSDB_CODE_SUCCESS) goto _exit;
  }
  for (int32_t readInfoIndex = 0; readInfoIndex < readCount; ++readInfoIndex) {
    const SSTriggerGroupReadInfo* pGrp = taosArrayGet(pRuntime->curGrpRead, readInfoIndex);
    if (pGrp == NULL) {
      code = TSDB_CODE_INVALID_PARA;
      goto _exit;
    }
    SReaderReadRange current = {.readInfoIndex = readInfoIndex};
    if (!node->needCalc) {
      current.window.skey = pGrp->firstParam.wstart;
      current.window.ekey = pGrp->lastParam.wend;
      if (current.window.skey > current.window.ekey ||
          (pRuntime->triggerType == STREAM_TRIGGER_SLIDING &&
           (current.window.ekey == INT64_MIN || current.window.skey >= current.window.ekey))) {
        code = TSDB_CODE_INVALID_PARA;
        goto _exit;
      }
      current.valid = true;
      if (pRuntime->triggerType == STREAM_TRIGGER_SLIDING) --current.window.ekey;
    } else {
      code = stProjectPreparedReaderCalcContext(pProjection, readInfoIndex, pTmpRuntime);
      if (code != TSDB_CODE_SUCCESS) goto _exit;
      SSTriggerCalcParam* pTmp = taosArrayGet(pTmpRuntime->pStreamPesudoFuncVals, 0);
      if (pTmp == NULL) {
        code = TSDB_CODE_INVALID_PARA;
        goto _exit;
      }
      memcpy(pTmp, &pGrp->firstParam, sizeof(*pTmp));
      code = streamCalcReaderWinTimeRange(node, pTmpRuntime, &current.window,
                                          &current.valid, 1);
      if (code != TSDB_CODE_SUCCESS) goto _exit;
      if (current.valid) {
        const int64_t skey = current.window.skey;
        memcpy(pTmp, &pGrp->lastParam, sizeof(*pTmp));
        code = streamCalcReaderWinTimeRange(node, pTmpRuntime, &current.window,
                                            &current.valid, 2);
        if (code != TSDB_CODE_SUCCESS) goto _exit;
        if (current.valid) current.window.skey = skey;
      }
      if (!current.valid) {
        code = TSDB_CODE_INVALID_PARA;
        goto _exit;
      }
      current.valid = current.window.skey <= current.window.ekey;
    }
    if (current.valid) {
      // combined remains the effective MAIN range. Per-group reader ranges widen
      // only for predecessor lookup and therefore intentionally keep a different skey.
      combined.skey = TMIN(combined.skey, current.window.skey);
      combined.ekey = TMAX(combined.ekey, current.window.ekey);
      combinedValid = true;
      if (pRanges != NULL && pRuntime->withExternalWindow && pRuntime->externalWindowNeedsPrevRow) {
        current.window.skey = INT64_MIN;
      }
    }
    // Preserve one entry per curGrpRead index. qInstallReaderTableRanges uses
    // valid=false entries as empty bindings and requires positional parity.
    if (pRanges != NULL && taosArrayPush(pRanges, &current) == NULL) {
      code = terrno;
      goto _exit;
    }
  }
  if (combinedValid) *pRange = combined;
  *pRangeValid = combinedValid;
  if (readRanges != NULL) {
    *readRanges = pRanges;
    pRanges = NULL;
  }

_exit:
  taosArrayDestroy(pRanges);
  stDestroyReaderCalcProjection(&pProjection);
  return code;
}

static int32_t processCalaTimeRange(SStreamTriggerReaderCalcInfo* sStreamReaderCalcInfo, SResFetchReq* req,
                                    STimeRangeNode* node, SReadHandle* handle, bool isExtWin, int32_t actualNodeId,
                                    SArray** readRanges) {
  int32_t      code = 0;
  int32_t      lino = 0;
  void*        pTask = sStreamReaderCalcInfo->pTask;
  STimeWindow* pWin = isExtWin ? &handle->extWinRange : &handle->winRange;
  bool*        pValid = isExtWin ? &handle->extWinRangeValid : &handle->winRangeValid;
  bool         halfOpen = false;

  if (req->pStRtFuncInfo->withExternalWindow) {
    sStreamReaderCalcInfo->tmpRtFuncInfo.triggerType = req->pStRtFuncInfo->triggerType;
    sStreamReaderCalcInfo->tmpRtFuncInfo.isWindowTrigger = req->pStRtFuncInfo->isWindowTrigger;
    sStreamReaderCalcInfo->tmpRtFuncInfo.precision = req->pStRtFuncInfo->precision;

    if (req->pStRtFuncInfo->isMultiGroupCalc) {
      STimeWindow combined = {.skey = INT64_MAX, .ekey = INT64_MIN};
      bool        combinedValid = false;
      STREAM_CHECK_RET_GOTO(vnodeCalculateNodeGroupReadRanges(node, req->pStRtFuncInfo,
                                                              &sStreamReaderCalcInfo->tmpRtFuncInfo, actualNodeId,
                                                              &combined, &combinedValid, readRanges));
      if (combinedValid) *pWin = combined;
      *pValid = combinedValid;
    } else {
      SSTriggerCalcParam* pFirst = taosArrayGet(req->pStRtFuncInfo->pStreamPesudoFuncVals, 0);
      SSTriggerCalcParam* pLast = taosArrayGetLast(req->pStRtFuncInfo->pStreamPesudoFuncVals);
      const int32_t       lastParamIndex = taosArrayGetSize(req->pStRtFuncInfo->pStreamPesudoFuncVals) - 1;
      STREAM_CHECK_NULL_GOTO(pFirst, terrno);
      STREAM_CHECK_NULL_GOTO(pLast, terrno);
      if (!node->needCalc) {
        pWin->skey = pFirst->wstart;
        pWin->ekey = pLast->wend;
        *pValid = true;
        halfOpen = req->pStRtFuncInfo->triggerType == STREAM_TRIGGER_SLIDING;
      } else {
        SSTriggerCalcParam* pTmp = taosArrayGet(sStreamReaderCalcInfo->tmpRtFuncInfo.pStreamPesudoFuncVals, 0);
        STREAM_CHECK_NULL_GOTO(pTmp, terrno);
        STREAM_CHECK_RET_GOTO(
            stProjectReaderCalcContext(req->pStRtFuncInfo, actualNodeId, -1, 0, &sStreamReaderCalcInfo->tmpRtFuncInfo));
        memcpy(pTmp, pFirst, sizeof(*pTmp));
        SStreamRuntimeFuncInfo* tmp = &sStreamReaderCalcInfo->tmpRtFuncInfo;
        STREAM_CHECK_RET_GOTO(streamCalcReaderWinTimeRange(node, tmp, pWin,
                                                           pValid, 1));
        if (*pValid) {
          const int64_t skey = pWin->skey;
          STREAM_CHECK_RET_GOTO(stProjectReaderCalcContext(req->pStRtFuncInfo, actualNodeId, -1, lastParamIndex,
                                                           &sStreamReaderCalcInfo->tmpRtFuncInfo));
          memcpy(pTmp, pLast, sizeof(*pTmp));
          STREAM_CHECK_RET_GOTO(streamCalcReaderWinTimeRange(node, tmp, pWin,
                                                             pValid, 2));
          if (*pValid) pWin->skey = skey;
        }
        STREAM_CHECK_CONDITION_GOTO(!*pValid, TSDB_CODE_INVALID_PARA);
      }
    }
  } else {
    if (!node->needCalc) {
      SSTriggerCalcParam* pCurr = taosArrayGet(req->pStRtFuncInfo->pStreamPesudoFuncVals, req->pStRtFuncInfo->curIdx);
      STREAM_CHECK_NULL_GOTO(pCurr, TSDB_CODE_INVALID_PARA);
      pWin->skey = pCurr->wstart;
      pWin->ekey = pCurr->wend;
      *pValid = true;
      halfOpen = req->pStRtFuncInfo->triggerType == STREAM_TRIGGER_SLIDING;
    } else {
      code = streamCalcClosedWinTimeRange(node, req->pStRtFuncInfo, pWin);
      STREAM_CHECK_RET_GOTO(code);
      *pValid = true;
    }
  }

  if (*pValid && halfOpen) {
    STREAM_CHECK_CONDITION_GOTO(pWin->ekey == INT64_MIN,
                                TSDB_CODE_INVALID_PARA);
    --pWin->ekey;
  }

  ST_TASK_DLOG("%s type:%s, withExternalWindow:%d, skey:%" PRId64 ", ekey:%" PRId64 ", validRange:%d", __func__,
               isExtWin ? "interp range" : "scan time range", req->pStRtFuncInfo->withExternalWindow, pWin->skey,
               pWin->ekey, *pValid);

end:

  if (code) {
    ST_TASK_ELOG("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }

  return code;
}

static int32_t createDataBlockTsUid(SSDataBlock** pBlockRet, uint32_t numOfRows) {
  int32_t      code = 0;
  int32_t      lino = 0;
  SSDataBlock* pBlock = NULL;
  STREAM_CHECK_RET_GOTO(createDataBlock(&pBlock));
  SColumnInfoData idata = createColumnInfoData(TSDB_DATA_TYPE_TIMESTAMP, LONG_BYTES, PRIMARYKEY_TIMESTAMP_COL_ID);
  STREAM_CHECK_RET_GOTO(blockDataAppendColInfo(pBlock, &idata));
  idata = createColumnInfoData(TSDB_DATA_TYPE_BIGINT, LONG_BYTES, PRIMARYKEY_TIMESTAMP_COL_ID + 1);
  STREAM_CHECK_RET_GOTO(blockDataAppendColInfo(pBlock, &idata));
  STREAM_CHECK_RET_GOTO(blockDataEnsureCapacity(pBlock, numOfRows));

end:
  STREAM_PRINT_LOG_END(code, lino)
  if (code != TSDB_CODE_SUCCESS) {
    blockDataDestroy(pBlock);
    pBlock = NULL;
  }
  *pBlockRet = pBlock;
  return code;
}

static int32_t processTsOutPutAllTables(SStreamTriggerReaderInfo* sStreamReaderInfo, SStreamTsResponse* tsRsp, SSDataBlock* pResBlock, int32_t order) {
  int32_t code = 0;
  int32_t lino = 0;
  void* pTask = sStreamReaderInfo->pTask;

  tsRsp->tsInfo = taosArrayInit(pResBlock->info.rows, sizeof(STsInfo));
  STREAM_CHECK_NULL_GOTO(tsRsp->tsInfo, terrno);
  SColumnInfoData* pColInfoDataTs = taosArrayGet(pResBlock->pDataBlock, 0);
  SColumnInfoData* pColInfoDataUid = taosArrayGet(pResBlock->pDataBlock, 1);
  for (int32_t j = 0; j < pResBlock->info.rows; j++) {
    if (colDataIsNull_s(pColInfoDataTs, j) || pColInfoDataTs->pData == NULL) {
      continue;
    }
    STsInfo* tsInfo = taosArrayReserve(tsRsp->tsInfo, 1);
    STREAM_CHECK_NULL_GOTO(tsInfo, terrno)
    if (order == TSDB_ORDER_ASC) {
      tsInfo->ts = INT64_MAX;
    } else {
      tsInfo->ts = INT64_MIN;
    }
    int64_t ts = *(int64_t*)colDataGetNumData(pColInfoDataTs, j);
    if (order == TSDB_ORDER_ASC && ts < tsInfo->ts) {
      tsInfo->ts = ts;
    } else if (order == TSDB_ORDER_DESC && ts > tsInfo->ts) {
      tsInfo->ts = ts;
    }
    tsInfo->gId = *(int64_t*)colDataGetNumData(pColInfoDataUid, j);
    ST_TASK_DLOG("%s get ts:%" PRId64 ", gId:%" PRIu64 ", ver:%" PRId64, __func__, tsInfo->ts, tsInfo->gId, tsRsp->ver);
  }

end:
  return code;
}

static int32_t processTsOutPutOneGroup(SStreamTriggerReaderInfo* sStreamReaderInfo, SStreamTsResponse* tsRsp,
                                       SSDataBlock* pResBlock, int32_t order, uint64_t gid) {
  int32_t code = 0;
  int32_t lino = 0;
  void* pTask = sStreamReaderInfo->pTask;

  tsRsp->tsInfo = taosArrayInit(1, sizeof(STsInfo));
  STREAM_CHECK_NULL_GOTO(tsRsp->tsInfo, terrno);
  STsInfo* tsInfo = taosArrayReserve(tsRsp->tsInfo, 1);
  STREAM_CHECK_NULL_GOTO(tsInfo, terrno)
  if (order == TSDB_ORDER_ASC) {
    tsInfo->ts = INT64_MAX;
  } else {
    tsInfo->ts = INT64_MIN;
  }

  SColumnInfoData* pColInfoDataTs = taosArrayGet(pResBlock->pDataBlock, 0);
  SColumnInfoData* pColInfoDataUid = taosArrayGet(pResBlock->pDataBlock, 1);
  for (int32_t j = 0; j < pResBlock->info.rows; j++) {
    if (colDataIsNull_s(pColInfoDataTs, j) || pColInfoDataTs->pData == NULL) {
      continue;
    }
    int64_t ts = *(int64_t*)colDataGetNumData(pColInfoDataTs, j);
    if (order == TSDB_ORDER_ASC && ts < tsInfo->ts) {
      tsInfo->ts = ts;
    } else if (order == TSDB_ORDER_DESC && ts > tsInfo->ts) {
      tsInfo->ts = ts;
    }
  }
  if (gid != 0) {
    tsInfo->gId = gid;
  } else {
    int64_t uid = *(int64_t*)colDataGetNumData(pColInfoDataUid, 0);
    tsInfo->gId = qStreamGetGroupIdFromSet(sStreamReaderInfo, uid);
  }
  ST_TASK_DLOG("%s get ts:%" PRId64 ", gId:%" PRIu64 ", ver:%" PRId64, __func__, tsInfo->ts, tsInfo->gId, tsRsp->ver);

end:
  return code;
}

static int32_t processTsOutPutAllGroups(SStreamTriggerReaderInfo* sStreamReaderInfo, SStreamTsResponse* tsRsp, SSDataBlock* pResBlock, int32_t order) {
  int32_t code = 0;
  int32_t lino = 0;
  STableKeyInfo* pList = NULL;
  StreamTableListInfo     tableInfo = {0};

  void* pTask = sStreamReaderInfo->pTask;
  STREAM_CHECK_RET_GOTO(qStreamCopyTableInfo(sStreamReaderInfo, &tableInfo));

  SSHashObj*   uidTsHash = tSimpleHashInit(pResBlock->info.rows, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT));
  STREAM_CHECK_NULL_GOTO(uidTsHash, terrno);
  SColumnInfoData* pColInfoDataTs = taosArrayGet(pResBlock->pDataBlock, 0);
  SColumnInfoData* pColInfoDataUid = taosArrayGet(pResBlock->pDataBlock, 1);
  for (int32_t j = 0; j < pResBlock->info.rows; j++) {
    if (colDataIsNull_s(pColInfoDataTs, j) || pColInfoDataTs->pData == NULL) {
      continue;
    }
    int64_t ts = *(int64_t*)colDataGetNumData(pColInfoDataTs, j);
    int64_t uid = *(int64_t*)colDataGetNumData(pColInfoDataUid, j);
    STREAM_CHECK_RET_GOTO(tSimpleHashPut(uidTsHash, &uid, LONG_BYTES, &ts, LONG_BYTES));
  }
  tsRsp->tsInfo = taosArrayInit(qStreamGetTableListGroupNum(sStreamReaderInfo), sizeof(STsInfo));
  STREAM_CHECK_NULL_GOTO(tsRsp->tsInfo, terrno);
  while (true) {
    int32_t pNum = 0;
    int64_t gId = 0;
    STREAM_CHECK_RET_GOTO(qStreamIterTableList(&tableInfo, &pList, &pNum, &gId));
    if (pNum == 0) break;

    int64_t ts = (order == TSDB_ORDER_ASC) ? INT64_MAX : INT64_MIN;
    bool    hasTs = false;
    for (int32_t i = 0; i < pNum; i++) {
      int64_t  uid = pList[i].uid;
      int64_t* rowTs = tSimpleHashGet(uidTsHash, &uid, LONG_BYTES);
      if (rowTs == NULL) {
        continue;
      }
      if (!hasTs || (order == TSDB_ORDER_ASC && *rowTs < ts) || (order == TSDB_ORDER_DESC && *rowTs > ts)) {
        ts = *rowTs;
        hasTs = true;
      }
    }
    if (!hasTs) {
      taosMemoryFreeClear(pList);
      continue;
    }

    STsInfo* tsInfo = taosArrayReserve(tsRsp->tsInfo, 1);
    STREAM_CHECK_NULL_GOTO(tsInfo, terrno);
    tsInfo->ts = ts;
    tsInfo->gId = gId;
    ST_TASK_DLOG("%s get ts:%" PRId64 ", gId:%" PRIu64 ", ver:%" PRId64, __func__, tsInfo->ts, tsInfo->gId, tsRsp->ver);
    taosMemoryFreeClear(pList);
  }

end:
  qStreamDestroyTableInfo(&tableInfo);
  taosMemoryFreeClear(pList);
  tSimpleHashCleanup(uidTsHash);
  return code;
}

static int32_t processTsOutPutRollupGroups(SStreamTriggerReaderInfo* sStreamReaderInfo, SStreamTsResponse* tsRsp,
                                           SSDataBlock* pResBlock, int32_t order) {
  int32_t             code = 0;
  int32_t             lino = 0;
  STableKeyInfo*      pList = NULL;
  StreamTableListInfo tableInfo = {0};
  SSHashObj*          uidTsHash = NULL;

  void* pTask = sStreamReaderInfo->pTask;
  STREAM_CHECK_RET_GOTO(qStreamCopyTableInfo(sStreamReaderInfo, &tableInfo));

  uidTsHash = tSimpleHashInit(pResBlock->info.rows, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT));
  STREAM_CHECK_NULL_GOTO(uidTsHash, terrno);
  SColumnInfoData* pColInfoDataTs = taosArrayGet(pResBlock->pDataBlock, 0);
  SColumnInfoData* pColInfoDataUid = taosArrayGet(pResBlock->pDataBlock, 1);
  STREAM_CHECK_NULL_GOTO(pColInfoDataTs, terrno);
  STREAM_CHECK_NULL_GOTO(pColInfoDataUid, terrno);
  for (int32_t j = 0; j < pResBlock->info.rows; j++) {
    if (colDataIsNull_s(pColInfoDataTs, j) || pColInfoDataTs->pData == NULL) {
      continue;
    }
    int64_t  rowTs = *(int64_t*)colDataGetNumData(pColInfoDataTs, j);
    int64_t  rowUid = *(int64_t*)colDataGetNumData(pColInfoDataUid, j);
    int64_t* savedTs = tSimpleHashGet(uidTsHash, &rowUid, LONG_BYTES);
    if (savedTs == NULL || (order == TSDB_ORDER_ASC && rowTs < *savedTs) ||
        (order == TSDB_ORDER_DESC && rowTs > *savedTs)) {
      STREAM_CHECK_RET_GOTO(tSimpleHashPut(uidTsHash, &rowUid, LONG_BYTES, &rowTs, LONG_BYTES));
    }
  }

  tsRsp->tsInfo = taosArrayInit(qStreamGetTableListGroupNum(sStreamReaderInfo), sizeof(STsInfo));
  STREAM_CHECK_NULL_GOTO(tsRsp->tsInfo, terrno);

  while (true) {
    int32_t pNum = 0;
    int64_t gId = 0;
    STREAM_CHECK_RET_GOTO(qStreamIterTableList(&tableInfo, &pList, &pNum, &gId));
    if (pNum == 0) break;

    int64_t          ts = (order == TSDB_ORDER_ASC) ? INT64_MAX : INT64_MIN;
    bool             hasTs = false;
    for (int32_t i = 0; i < pNum; i++) {
      int64_t uid = pList[i].uid;
      int64_t* rowTs = tSimpleHashGet(uidTsHash, &uid, LONG_BYTES);
      if (rowTs == NULL) {
        continue;
      }
      if (!hasTs || (order == TSDB_ORDER_ASC && *rowTs < ts) || (order == TSDB_ORDER_DESC && *rowTs > ts)) {
        ts = *rowTs;
        hasTs = true;
      }
    }
    if (!hasTs) {
      taosMemoryFreeClear(pList);
      continue;
    }

    STsInfo* tsInfo = taosArrayReserve(tsRsp->tsInfo, 1);
    STREAM_CHECK_NULL_GOTO(tsInfo, terrno);
    tsInfo->ts = ts;
    tsInfo->gId = gId;
    ST_TASK_DLOG("%s get ts:%" PRId64 ", gId:%" PRIu64 ", ver:%" PRId64, __func__, tsInfo->ts, tsInfo->gId, tsRsp->ver);
    taosMemoryFreeClear(pList);
  }

end:
  qStreamDestroyTableInfo(&tableInfo);
  taosMemoryFreeClear(pList);
  tSimpleHashCleanup(uidTsHash);
  return code;
}

// static bool stReaderTaskWaitQuit(SStreamTask* pTask) { return taosHasRWWFlag(&pTask->entryLock); }

static int32_t getAllTs(void* pTask, SVnode* pVnode, SSDataBlock* pResBlock, SStreamReaderTaskInner* pTaskInner,
                        STableKeyInfo* pList, int32_t pNum) {
  int32_t code = 0;
  int32_t lino = 0;

  ST_TASK_DLOG("%s getAllTs enter: tables:%d suid:%" PRId64 " order:%d skey:%" PRId64 " ekey:%" PRId64
               " verRange:[%" PRId64 ",%" PRId64 "]",
               pTaskInner->idStr, pNum, pTaskInner->options->suid, pTaskInner->options->order,
               pTaskInner->options->twindows.skey, pTaskInner->options->twindows.ekey, (int64_t)-1,
               pTaskInner->options->ver);
  for (int32_t i = 0; i < pNum; i++) {
    ST_TASK_DLOG("%s getAllTs table[%d]: uid:%" PRId64, pTaskInner->idStr, i, pList[i].uid);
  }

  STREAM_CHECK_RET_GOTO(pTaskInner->storageApi->tsdReader.tsdCreateFirstLastTsIter(pVnode, &pTaskInner->options->twindows, &(SVersionRange){.minVer = -1, .maxVer = pTaskInner->options->ver},
                                                pTaskInner->options->suid, pList, pNum, pTaskInner->options->order, &pTaskInner->pReader, pTaskInner->idStr));
  bool hasNext = true;
  int32_t iterCount = 0;
  while(1){
    STREAM_CHECK_RET_GOTO(pTaskInner->storageApi->tsdReader.tsdNextFirstLastTsBlock(pTaskInner->pReader, pResBlock, &hasNext));
    ST_TASK_DLOG("%s getAllTs iter[%d]: hasNext:%d rows:%" PRId64, pTaskInner->idStr, iterCount++, hasNext,
                 pResBlock->info.rows);
    STREAM_CHECK_CONDITION_GOTO(!hasNext, TDB_CODE_SUCCESS);
  }

end:
  ST_TASK_DLOG("%s getAllTs done: code:%d rows:%" PRId64, pTaskInner->idStr, code,
               pResBlock == NULL ? -1 : pResBlock->info.rows);
  pTaskInner->storageApi->tsdReader.tsdDestroyFirstLastTsIter(pTaskInner->pReader);
  pTaskInner->pReader = NULL;
  return code;
}

static int32_t processTsVTable(SVnode* pVnode, SStreamTsResponse* tsRsp, SStreamTriggerReaderInfo* sStreamReaderInfo,
                                  SStreamReaderTaskInner* pTaskInner) {
  int32_t code = 0;
  int32_t lino = 0;
  STableKeyInfo* pList = NULL;
  StreamTableListInfo     tableInfo = {0};

  void* pTask = sStreamReaderInfo->pTask;
  STREAM_CHECK_RET_GOTO(qStreamCopyTableInfo(sStreamReaderInfo, &tableInfo));

  SSDataBlock*  pResBlock = NULL;
  STREAM_CHECK_RET_GOTO(createDataBlockTsUid(&pResBlock, qStreamGetTableListNum(sStreamReaderInfo)));

  while (true) {
    int32_t        pNum = 0;
    int64_t        suid = 0;
    STREAM_CHECK_RET_GOTO(qStreamIterTableList(&tableInfo, &pList, &pNum, &suid));
    if(pNum == 0) break;
    pTaskInner->options->suid = suid;
    if (suid == 0) {
      // Ordinary source tables share the zero suid, but not their schemas.
      for (int32_t i = 0; i < pNum; ++i) {
        STREAM_CHECK_RET_GOTO(getAllTs(pTask, pVnode, pResBlock, pTaskInner, &pList[i], 1));
      }
    } else {
      STREAM_CHECK_RET_GOTO(getAllTs(pTask, pVnode, pResBlock, pTaskInner, pList, pNum));
    }
    taosMemoryFreeClear(pList);
  }

  STimeAlignClock clock = virtualClock(pVnode, sStreamReaderInfo);
  STREAM_CHECK_RET_GOTO(alignTimeColumn(pResBlock, 0, clock, true));
  STREAM_CHECK_RET_GOTO(processTsOutPutAllTables(sStreamReaderInfo, tsRsp, pResBlock, pTaskInner->options->order));

end:
  qStreamDestroyTableInfo(&tableInfo);
  taosMemoryFreeClear(pList);
  blockDataDestroy(pResBlock);
  STREAM_PRINT_LOG_END_WITHID(code, lino);
  return code;
}

static int32_t processTsNonVTable(SVnode* pVnode, SStreamTsResponse* tsRsp, SStreamTriggerReaderInfo* sStreamReaderInfo,
                                  SStreamReaderTaskInner* pTaskInner) {
  int32_t code = 0;
  int32_t lino = 0;
  STableKeyInfo* pList = NULL;
  void* pTask = sStreamReaderInfo->pTask;

  SSDataBlock*  pResBlock = NULL;

  int32_t        pNum = 0;
  int64_t        suid = 0;
  STREAM_CHECK_RET_GOTO(qStreamGetTableList(sStreamReaderInfo, 0, &pList, &pNum));
  ST_TASK_DLOG("vgId:%d %s qStreamGetTableList returned pNum:%d", TD_VID(pVnode), __func__, pNum);
  STREAM_CHECK_CONDITION_GOTO(pNum == 0, TSDB_CODE_SUCCESS);
  STREAM_CHECK_RET_GOTO(createDataBlockTsUid(&pResBlock, pNum));

  pTaskInner->options->suid = sStreamReaderInfo->suid;
  ST_TASK_DLOG("vgId:%d %s calling getAllTs: suid:%"PRId64" order:%d skey:%"PRId64" ekey:%"PRId64" ver:%"PRId64,
               TD_VID(pVnode), __func__, pTaskInner->options->suid, pTaskInner->options->order,
               pTaskInner->options->twindows.skey, pTaskInner->options->twindows.ekey, pTaskInner->options->ver);
  STREAM_CHECK_RET_GOTO(getAllTs(pTask, pVnode, pResBlock, pTaskInner, pList, pNum));
  ST_TASK_DLOG("vgId:%d %s getAllTs done: pResBlock rows:%"PRId64, TD_VID(pVnode), __func__, pResBlock->info.rows);
  int32_t order = pTaskInner->options->order;
  if (pResBlock->info.rows == 0 && sStreamReaderInfo->groupByTbname) {
    tsRsp->tsInfo = taosArrayInit(pNum, sizeof(STsInfo));
    STREAM_CHECK_NULL_GOTO(tsRsp->tsInfo, terrno);
    for (int32_t i = 0; i < pNum; i++) {
      STsInfo* tsInfo = taosArrayReserve(tsRsp->tsInfo, 1);
      STREAM_CHECK_NULL_GOTO(tsInfo, terrno);
      tsInfo->gId = pList[i].uid;
      // Preserve the group id for output-table creation, but do not encode an
      // empty table as data at the Unix epoch.  The ordering sentinel matches
      // the initial value used by processTsOutPutAllTables.
      tsInfo->ts = order == TSDB_ORDER_ASC ? TSKEY_MAX : TSKEY_MIN;
      ST_TASK_DLOG("%s no data but return gId (uid):%" PRIu64 " for tbname partition", __func__, tsInfo->gId);
    }
    goto end;
  }

  STREAM_CHECK_CONDITION_GOTO(pResBlock->info.rows == 0, TDB_CODE_SUCCESS);

  if (sStreamReaderInfo->groupByTbname) {
    STREAM_CHECK_RET_GOTO(processTsOutPutAllTables(sStreamReaderInfo, tsRsp, pResBlock, order));
  } else if (isRollupMultiReader(sStreamReaderInfo)) {
    STREAM_CHECK_RET_GOTO(processTsOutPutRollupGroups(sStreamReaderInfo, tsRsp, pResBlock, order));
  } else if (sStreamReaderInfo->partitionCols == NULL) {
    STREAM_CHECK_RET_GOTO(processTsOutPutOneGroup(sStreamReaderInfo, tsRsp, pResBlock, order, 0));
  } else {
    STREAM_CHECK_RET_GOTO(processTsOutPutAllGroups(sStreamReaderInfo, tsRsp, pResBlock, order));
  }
end:
  blockDataDestroy(pResBlock);
  taosMemoryFreeClear(pList);
  STREAM_PRINT_LOG_END_WITHID(code, lino);
  return code;
}

static int32_t processTsOnce(SVnode* pVnode, SStreamTsResponse* tsRsp, SStreamTriggerReaderInfo* sStreamReaderInfo,
                                  SStreamReaderTaskInner* pTaskInner, uint64_t gid) {
  int32_t code = 0;
  int32_t lino = 0;
  STableKeyInfo* pList = NULL;
  void* pTask = sStreamReaderInfo->pTask;
  
  SSDataBlock*  pResBlock = NULL;

  int32_t        pNum = 0;
  STREAM_CHECK_RET_GOTO(qStreamGetTableList(sStreamReaderInfo, gid, &pList, &pNum));
  STREAM_CHECK_CONDITION_GOTO(pNum == 0, TSDB_CODE_SUCCESS);
  STREAM_CHECK_RET_GOTO(createDataBlockTsUid(&pResBlock, pNum));

  pTaskInner->options->suid = sStreamReaderInfo->suid;
  STREAM_CHECK_RET_GOTO(getAllTs(pTask, pVnode, pResBlock, pTaskInner, pList, pNum));
  STREAM_CHECK_CONDITION_GOTO(pResBlock->info.rows == 0, TDB_CODE_SUCCESS);
  int32_t order = pTaskInner->options->order;

  STimeAlignClock clock = virtualClock(pVnode, sStreamReaderInfo);
  STREAM_CHECK_RET_GOTO(alignTimeColumn(pResBlock, 0, clock, true));
  STREAM_CHECK_RET_GOTO(processTsOutPutOneGroup(sStreamReaderInfo, tsRsp, pResBlock, order, gid));
end:
  blockDataDestroy(pResBlock);
  taosMemoryFreeClear(pList);
  STREAM_PRINT_LOG_END_WITHID(code, lino);
  return code;
}

static int32_t processTs(SVnode* pVnode, SStreamTsResponse* tsRsp, SStreamTriggerReaderInfo* sStreamReaderInfo,
                                  SStreamReaderTaskInner* pTaskInner) {
  if (sStreamReaderInfo->isVtableStream) {
    return processTsVTable(pVnode, tsRsp, sStreamReaderInfo, pTaskInner);
  }

  return processTsNonVTable(pVnode, tsRsp, sStreamReaderInfo, pTaskInner);
}

static int32_t buildPhysicalWalBlock(const SSDataBlock* base, const SArray* aliases, const SArray* widths,
                                     bool physicalTs, bool cells, SSDataBlock** output) {
  size_t n = taosArrayGetSize(aliases);
  if (!n && !taosArrayGetSize(widths) && !physicalTs && !cells) return 0;
  int32_t width = base ? blockDataGetNumOfCols(base) - 1 : 0;
  int32_t masks = cells ? (width + n + 63) / 64 : 0;
  if (width <= 0 || width + n + physicalTs + masks >= INT16_MAX) return TSDB_CODE_INVALID_MSG;
  TAOS_CHECK_RETURN(createOneDataBlock(base, false, output));
  for (size_t i = 0; i < n; ++i) {
    int16_t slot = *(const int16_t*)taosArrayGet(aliases, i);
    if (slot < 0 || slot >= width) return TSDB_CODE_INVALID_MSG;
    SColumnInfoData* source = taosArrayGet(base->pDataBlock, slot);
    TAOS_CHECK_RETURN(blockDataAppendColInfo(*output, source));
    // Keep the WAL version as the final column of every returned block.
    SColumnInfoData* tail = taosArrayGetLast((*output)->pDataBlock);
    TSWAP(tail[-1], tail[0]);
  }
  for (int32_t i = 0; i < masks; ++i) {
    SColumnInfoData mask = createColumnInfoData(TSDB_DATA_TYPE_UBIGINT, sizeof(uint64_t), STREAM_WAL_NULL_MASK_COL_ID);
    TAOS_CHECK_RETURN(blockDataAppendColInfo(*output, &mask));
    SColumnInfoData* tail = taosArrayGetLast((*output)->pDataBlock);
    TSWAP(tail[-1], tail[0]);
  }
  if (physicalTs) {
    SColumnInfoData key = createColumnInfoData(TSDB_DATA_TYPE_BIGINT, sizeof(int64_t), STREAM_WAL_PHYSICAL_TS_COL_ID);
    TAOS_CHECK_RETURN(blockDataAppendColInfo(*output, &key));
    SColumnInfoData* tail = taosArrayGetLast((*output)->pDataBlock);
    TSWAP(tail[-1], tail[0]);
  }
  for (size_t i = 0; i < taosArrayGetSize(widths); ++i) {
    const SStreamWalSlotWidth* field = taosArrayGet(widths, i);
    if (field->slot < 0 || field->slot >= width + n) return TSDB_CODE_INVALID_MSG;
    SColumnInfoData* col = taosArrayGet((*output)->pDataBlock, field->slot);
    if (!IS_VAR_DATA_TYPE(col->info.type) || field->bytes <= 0) return TSDB_CODE_INVALID_MSG;
    col->info.bytes = TMAX(col->info.bytes, field->bytes);
    (*output)->info.rowSize = 0;  // Recalculate from the published column widths on demand.
  }
  return 0;
}

static int32_t copyPhysicalWalBlock(SStreamTriggerReaderInfo* reader, bool calc, SSDataBlock** output) {
  taosRLockLatch(&reader->lock);
  SSDataBlock* block = reader->extendedWalBlock[calc];
  int32_t code = createOneDataBlock(block ? block : (calc ? reader->calcBlock : reader->triggerBlock), false, output);
  taosRUnLockLatch(&reader->lock);
  return code;
}

static int32_t vnodeProcessStreamSetTableReq(SVnode* pVnode, SRpcMsg* pMsg, SSTriggerPullRequestUnion* req,
                                             SStreamTriggerReaderInfo*   sStreamReaderInfo,
                                             SStreamReaderResponseStats* pRspStats) {
  int32_t code = 0;
  int32_t lino = 0;
  void*   buf = NULL;
  size_t  size = 0;
  void* pTask = sStreamReaderInfo->pTask;

  ST_TASK_DLOG("vgId:%d %s start, trigger hash size:%d, calc hash size:%d, appver:%"PRId64, TD_VID(pVnode), __func__,
                tSimpleHashGetSize(req->setTableReq.uidInfoTrigger), tSimpleHashGetSize(req->setTableReq.uidInfoCalc), pVnode->state.applied);

  taosWLockLatch(&sStreamReaderInfo->timeAlignScanLock);
  taosWLockLatch(&sStreamReaderInfo->lock);
  SSDataBlock* blocks[2] = {0};
  const SSTriggerSetTableRequest* binding = &req->setTableReq;
  STREAM_CHECK_NULL_GOTO(binding->uidInfoCalc, TSDB_CODE_INVALID_PARA);
  bool physicalTs = binding->physicalWalKeys &&
                    binding->timeAlignPrecision !=
                        pVnode->config.tsdbCfg.precision + 1;
  bool hasTrigger = tSimpleHashGetSize(binding->uidInfoTrigger) > 0;
  bool triggerKey = physicalTs && hasTrigger;
  bool cells = binding->physicalWalCells && hasTrigger;
  code = buildPhysicalWalBlock(sStreamReaderInfo->triggerBlock,
                               binding->physicalAliases[0],
                               binding->physicalWidths[0], triggerKey, cells,
                               &blocks[0]);
  STREAM_CHECK_RET_GOTO(code);
  code = buildPhysicalWalBlock(sStreamReaderInfo->calcBlock,
                               binding->physicalAliases[1],
                               binding->physicalWidths[1], false, false,
                               &blocks[1]);
  STREAM_CHECK_RET_GOTO(code);
  atomic_store_8(&sStreamReaderInfo->vTableReady, 0);
  TSWAP(blocks[0], sStreamReaderInfo->extendedWalBlock[0]);
  TSWAP(blocks[1], sStreamReaderInfo->extendedWalBlock[1]);
  atomic_store_8(&sStreamReaderInfo->physicalWalCells, req->setTableReq.physicalWalCells);
  atomic_store_8(&sStreamReaderInfo->timeAlignPrecision, req->setTableReq.timeAlignPrecision);
  TSWAP(sStreamReaderInfo->uidHashTrigger, req->setTableReq.uidInfoTrigger);
  TSWAP(sStreamReaderInfo->uidHashCalc, req->setTableReq.uidInfoCalc);
  STREAM_CHECK_NULL_GOTO(sStreamReaderInfo->uidHashTrigger, TSDB_CODE_INVALID_PARA);
  STREAM_CHECK_NULL_GOTO(sStreamReaderInfo->uidHashCalc, TSDB_CODE_INVALID_PARA);

  qStreamClearTableInfo(&sStreamReaderInfo->vSetTableList);
  STREAM_CHECK_RET_GOTO(initStreamTableListInfo(&sStreamReaderInfo->vSetTableList, UIDMAP_SINGLE));
  STREAM_CHECK_RET_GOTO(qBuildVTableList(sStreamReaderInfo));
  atomic_store_8(&sStreamReaderInfo->vTableReady, 1);
  const SSDataBlock* trigger =
      sStreamReaderInfo->extendedWalBlock[0] ? sStreamReaderInfo->extendedWalBlock[0] : sStreamReaderInfo->triggerBlock;
  const SSDataBlock* calc =
      sStreamReaderInfo->extendedWalBlock[1] ? sStreamReaderInfo->extendedWalBlock[1] : sStreamReaderInfo->calcBlock;
  ST_TASK_DLOG(
      "vgId:%d virtual table reader is ready after set table, triggerWalCols:%zu, calcWalCols:%zu, "
      "triggerSchemaBytes:%zu",
      TD_VID(pVnode), trigger ? blockDataGetNumOfCols(trigger) : 0, calc ? blockDataGetNumOfCols(calc) : 0,
      trigger && trigger->pDataBlock ? (size_t)trigger->pDataBlock->capacity * sizeof(SColumnInfoData) : 0);
end:
  blockDataDestroy(blocks[0]);
  blockDataDestroy(blocks[1]);
  taosWUnLockLatch(&sStreamReaderInfo->lock);
  taosWUnLockLatch(&sStreamReaderInfo->timeAlignScanLock);
  STREAM_PRINT_LOG_END_WITHID(code, lino);
  sendTriggerPullRsp(pMsg, sStreamReaderInfo, buf, size, code, pRspStats);
  return code;
}

static int32_t vnodeProcessStreamLastTsReq(SVnode* pVnode, SRpcMsg* pMsg, SSTriggerPullRequestUnion* req,
                                           SStreamTriggerReaderInfo*   sStreamReaderInfo,
                                           SStreamReaderResponseStats* pRspStats) {
  int32_t                 code = 0;
  int32_t                 lino = 0;
  SStreamReaderTaskInner* pTaskInner = NULL;
  SStreamTsResponse       tsRsp = {0};
  void*                   buf = NULL;
  size_t                  size = 0;

  void* pTask = sStreamReaderInfo->pTask;

  ST_TASK_DLOG("vgId:%d %s start", TD_VID(pVnode), __func__);

  BUILD_OPTION(options, 0, sStreamReaderInfo->tableList.version, TSDB_ORDER_DESC, INT64_MIN, INT64_MAX, NULL, false, NULL);
  STREAM_CHECK_RET_GOTO(createStreamTaskForTs(&options, &pTaskInner, &sStreamReaderInfo->storageApi));

  tsRsp.ver = sStreamReaderInfo->tableList.version + 1;

  STREAM_CHECK_RET_GOTO(processTs(pVnode, &tsRsp, sStreamReaderInfo, pTaskInner));
  
end:
  ST_TASK_DLOG("vgId:%d %s get result size:%"PRIzu", ver:%"PRId64, TD_VID(pVnode), __func__, taosArrayGetSize(tsRsp.tsInfo), tsRsp.ver);
  if (code == TSDB_CODE_SUCCESS) {
    code = buildTsRsp(&tsRsp, &buf, &size);
  }
  STREAM_PRINT_LOG_END_WITHID(code, lino);
  sendTriggerPullRsp(pMsg, sStreamReaderInfo, buf, size, code, pRspStats);
  taosArrayDestroy(tsRsp.tsInfo);
  taosMemoryFree(pTaskInner);
  return code;
}

static int32_t compareMetaTableSchema(const void* left, const void* right, const void* param);

static int32_t copyVtableSourceKeys(SStreamTriggerReaderInfo* reader, const SArray* uids, STableKeyInfo** keys,
                                   int32_t* keyCount) {
  int32_t count = taosArrayGetSize(uids);
  *keys = taosMemoryCalloc(TMAX(count, 1), sizeof(**keys));
  if (*keys == NULL) return terrno;

  *keyCount = 0;
  taosRLockLatch(&reader->lock);
  for (int32_t index = 0; index < count; ++index) {
    const int64_t* uid = taosArrayGet(uids, index);
    const SStreamTableMapElement* entry = taosHashGet(reader->vSetTableList.uIdMap, uid, sizeof(*uid));
    if (entry != NULL && entry->table != NULL && !entry->table->markedDeleted) {
      (*keys)[(*keyCount)++] = (STableKeyInfo){.uid = *uid, .groupId = entry->table->groupId};
    }
  }
  taosRUnLockLatch(&reader->lock);
  return TSDB_CODE_SUCCESS;
}

static int32_t processSelectedVtableFirstTs(SVnode* vnode, SStreamTsResponse* response,
                                           SStreamTriggerReaderInfo* reader, SStreamReaderTaskInner* scan,
                                           const SArray* uids) {
  int32_t code = 0;
  int32_t lino = 0;
  int32_t count = 0;
  STableKeyInfo* keys = NULL;
  SSDataBlock* block = NULL;
  void* pTask = reader->pTask;
  STREAM_CHECK_RET_GOTO(copyVtableSourceKeys(reader, uids, &keys, &count));
  ST_TASK_DLOG("first timestamp source selection, requested:%zu, found:%d", taosArrayGetSize(uids), count);
  if (count == 0) goto end;
  if (count > 1) STREAM_CHECK_RET_GOTO(taosqsort(keys, count, sizeof(*keys), NULL, compareMetaTableSchema));
  STREAM_CHECK_RET_GOTO(createDataBlockTsUid(&block, count));
  for (int32_t start = 0; start < count;) {
    int32_t next = start + 1;
    while (next < count && keys[start].groupId != 0 && keys[next].groupId == keys[start].groupId) {
      ++next;
    }
    scan->options->suid = keys[start].groupId;
    STREAM_CHECK_RET_GOTO(getAllTs(pTask, vnode, block, scan, keys + start, next - start));
    start = next;
  }
  STimeAlignClock clock = virtualClock(vnode, reader);
  STREAM_CHECK_RET_GOTO(alignTimeColumn(block, 0, clock, true));
  STREAM_CHECK_RET_GOTO(processTsOutPutAllTables(reader, response, block, scan->options->order));

end:
  taosMemoryFree(keys);
  blockDataDestroy(block);
  STREAM_PRINT_LOG_END_WITHID(code, lino);
  return code;
}

static int32_t readFirstTsSources(SVnode* vnode, SStreamTriggerReaderInfo* reader, SStreamReaderTaskInner* scan,
                                  const SSTriggerFirstTsRequest* request, SStreamTsResponse* response) {
  if (request->uids != NULL) {
    if (!reader->isVtableStream || request->gid != 0) return TSDB_CODE_INVALID_MSG;
    return processSelectedVtableFirstTs(vnode, response, reader, scan, request->uids);
  }
  if (request->gid != 0) return processTsOnce(vnode, response, reader, scan, request->gid);
  return processTs(vnode, response, reader, scan);
}

static int32_t appendRecalcTails(SArray* tails, const SArray* points, TSKEY end) {
  for (size_t index = 0; index < taosArrayGetSize(points); ++index) {
    const STsInfo* point = taosArrayGet(points, index);
    SStreamRecalcTail tail = {.point = *point, .end = end};
    if (taosArrayPush(tails, &tail) == NULL) return terrno;
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t readRecalcDataBounds(SVnode* vnode, SStreamTriggerReaderInfo* reader, SStreamReaderTaskInner* scan,
                                    const SSTriggerFirstTsRequest* request, SStreamTsResponse* response) {
  SStreamTsResponse first = {.ver = response->ver};
  SStreamTsResponse last = {.ver = response->ver};
  STimeAlignClock clock = virtualClock(vnode, reader);
  STimeWindow physical = physicalTimeAlignWindow(request->recalcBounds, clock);
  if (physical.skey > physical.ekey) {
    response->withRecalcBounds = true;
    return TSDB_CODE_SUCCESS;
  }
  scan->options->twindows = physical;
  int32_t code = readFirstTsSources(vnode, reader, scan, request, &first);
  response->recalcFirst = first.tsInfo;
  if (code != TSDB_CODE_SUCCESS) return code;
  response->recalcLast = taosArrayInit(0, sizeof(SStreamRecalcTail));
  if (response->recalcLast == NULL) return terrno;
  scan->options->order = TSDB_ORDER_DESC;
  code = readFirstTsSources(vnode, reader, scan, request, &last);
  if (code == TSDB_CODE_SUCCESS) {
    code = appendRecalcTails(response->recalcLast, last.tsInfo, request->recalcBounds.ekey);
  }
  SArray* uids = NULL;
  if (code == TSDB_CODE_SUCCESS && request->uids != NULL && taosArrayGetSize(request->recalcEnds) > 0) {
    uids = taosArrayInit(0, sizeof(int64_t));
    if (uids == NULL) code = terrno;
  }
  SSTriggerFirstTsRequest bounded = *request;
  for (size_t index = 0; code == TSDB_CODE_SUCCESS && index < taosArrayGetSize(request->recalcEnds); ++index) {
    TSKEY end = *(const TSKEY*)taosArrayGet(request->recalcEnds, index);
    if (uids != NULL) {
      taosArrayClear(uids);
      for (size_t row = 0; row < taosArrayGetSize(last.tsInfo); ++row) {
        const STsInfo* point = taosArrayGet(last.tsInfo, row);
        if (point->ts > end && taosArrayPush(uids, &point->gId) == NULL) {
          code = terrno;
          break;
        }
      }
      if (code != TSDB_CODE_SUCCESS || taosArrayGetSize(uids) == 0) continue;
      bounded.uids = uids;
    }
    SStreamTsResponse tail = {.ver = response->ver};
    STimeWindow window = {request->recalcBounds.skey, end};
    physical = physicalTimeAlignWindow(window, clock);
    if (physical.skey > physical.ekey) continue;
    scan->options->twindows = physical;
    code = readFirstTsSources(vnode, reader, scan, &bounded, &tail);
    if (code == TSDB_CODE_SUCCESS) code = appendRecalcTails(response->recalcLast, tail.tsInfo, end);
    taosArrayDestroy(tail.tsInfo);
  }
  taosArrayDestroy(uids);
  taosArrayDestroy(last.tsInfo);
  response->withRecalcBounds = code == TSDB_CODE_SUCCESS;
  return code;
}

static int32_t vnodeProcessStreamFirstTsReq(SVnode* pVnode, SRpcMsg* pMsg, SSTriggerPullRequestUnion* req,
                                            SStreamTriggerReaderInfo*   sStreamReaderInfo,
                                            SStreamReaderResponseStats* pRspStats) {
  int32_t                 code = 0;
  int32_t                 lino = 0;
  SStreamReaderTaskInner* pTaskInner = NULL;
  SStreamTsResponse       tsRsp = {0};
  void*                   buf = NULL;
  size_t                  size = 0;

  void* pTask = sStreamReaderInfo->pTask;
  ST_TASK_DLOG("vgId:%d %s start, startTime:%"PRId64" ver:%"PRId64" gid:%"PRId64
               " applied:%"PRId64" tableListNum:%d isVtable:%d groupByTbname:%d partitionCols:%p",
               TD_VID(pVnode), __func__, req->firstTsReq.startTime, req->firstTsReq.ver, req->firstTsReq.gid,
               pVnode->state.applied, qStreamGetTableListNum(sStreamReaderInfo),
               sStreamReaderInfo->isVtableStream, sStreamReaderInfo->groupByTbname, sStreamReaderInfo->partitionCols);
  int32_t        pNum = 0;

  tsRsp.ver = pVnode->state.applied;

  STimeAlignClock clock = virtualClock(pVnode, sStreamReaderInfo);
  STimeWindow window = {req->firstTsReq.startTime, TSKEY_MAX};
  STimeWindow physical = physicalTimeAlignWindow(window, clock);
  if (physical.skey > physical.ekey) goto end;
  BUILD_OPTION(options, 0, req->firstTsReq.ver, TSDB_ORDER_ASC, physical.skey,
               physical.ekey, NULL, false, NULL);
  STREAM_CHECK_RET_GOTO(createStreamTaskForTs(&options, &pTaskInner, &sStreamReaderInfo->storageApi));

  STREAM_CHECK_RET_GOTO(readFirstTsSources(pVnode, sStreamReaderInfo, pTaskInner, &req->firstTsReq, &tsRsp));
  if (req->firstTsReq.withRecalcBounds) {
    STREAM_CHECK_RET_GOTO(readRecalcDataBounds(pVnode, sStreamReaderInfo, pTaskInner, &req->firstTsReq, &tsRsp));
    ST_TASK_DLOG("read recalc data bounds, from:%" PRId64 ", through:%" PRId64 ", first:%zu, last:%zu",
                 req->firstTsReq.recalcBounds.skey, req->firstTsReq.recalcBounds.ekey,
                 taosArrayGetSize(tsRsp.recalcFirst), taosArrayGetSize(tsRsp.recalcLast));
  }

end:
  ST_TASK_DLOG("vgId:%d %s get result size:%"PRIzu", ver:%"PRId64, TD_VID(pVnode), __func__, taosArrayGetSize(tsRsp.tsInfo), tsRsp.ver);
  if (code == TSDB_CODE_SUCCESS) {
    code = buildTsRsp(&tsRsp, &buf, &size);
  }
  STREAM_PRINT_LOG_END_WITHID(code, lino);
  sendTriggerPullRsp(pMsg, sStreamReaderInfo, buf, size, code, pRspStats);
  taosArrayDestroy(tsRsp.tsInfo);
  taosArrayDestroy(tsRsp.recalcFirst);
  taosArrayDestroy(tsRsp.recalcLast);
  taosMemoryFree(pTaskInner);
  return code;
}

static int32_t compareMetaTableSchema(const void* left, const void* right, const void* param) {
  const STableKeyInfo* a = left;
  const STableKeyInfo* b = right;
  if (a->groupId != b->groupId) {
    return a->groupId < b->groupId ? -1 : 1;
  }
  return (a->uid > b->uid) - (a->uid < b->uid);
}

static int32_t metaTableGroupEnd(const STableKeyInfo* tables, int32_t num, int32_t start) {
  if (start >= num) return start;
  int32_t end = start + 1;
  // Ordinary tables all have suid zero but do not share a schema.
  while (tables[start].groupId != 0 && end < num && tables[end].groupId == tables[start].groupId) {
    ++end;
  }
  return end;
}

static int32_t nextTsdbMetaBlock(SVnode* pVnode, SStreamReaderTaskInner* task, bool* hasNext) {
  int32_t code = 0;
  while (true) {
    code = getTableDataInfo(task, hasNext);
    if (code != 0 || *hasNext || task->nextMetaTable >= task->numMetaTables) {
      return code;
    }

    int32_t start = task->nextMetaTable;
    int32_t end = metaTableGroupEnd(task->pMetaTables, task->numMetaTables, start);
    task->storageApi->tsdReader.tsdReaderClose(task->pReader);
    task->pReader = NULL;
    task->cond.suid = task->pMetaTables[start].groupId;
    code = task->storageApi->tsdReader.tsdReaderOpen(pVnode, &task->cond, task->pMetaTables + start, end - start,
                                                     task->pResBlock, &task->pReader, task->idStr, NULL);
    if (code != 0) return code;
    task->nextMetaTable = end;
  }
}

static int32_t metaTimestampSlot(const SSDataBlock* pBlock) {
  if (pBlock == NULL || pBlock->pDataBlock == NULL) return -1;
  for (int32_t i = 0; i < taosArrayGetSize(pBlock->pDataBlock); ++i) {
    const SColumnInfoData* pCol = taosArrayGet(pBlock->pDataBlock, i);
    if (pCol != NULL && pCol->info.colId == PRIMARYKEY_TIMESTAMP_COL_ID &&
        pCol->info.type == TSDB_DATA_TYPE_TIMESTAMP) {
      return i;
    }
  }
  return -1;
}

static int32_t filterTsdbMetaSourceBlock(SStreamReaderTaskInner* cursor, SStreamTriggerReaderInfo* reader,
                                         SHashObj** ppHistoryTags, bool* pEmpty) {
  *pEmpty = false;
  SSDataBlock* src = NULL;
  TAOS_CHECK_RETURN(getTableData(cursor, &src));
  if (src == NULL) return TSDB_CODE_INTERNAL_ERROR;
  if (src->info.rows > 0) {
    // Historical vtable rollup requests use historyTagVersion 0 on both metadata and trigger data paths.
    TAOS_CHECK_RETURN(processHistoryTriggerTag(reader, 0, src, ppHistoryTags));
  }
  TAOS_CHECK_RETURN(filterReaderBlock(reader, src, NULL));
  if (src->info.rows == 0) {
    *pEmpty = true;
    return TSDB_CODE_SUCCESS;
  }
  int32_t tsSlot = metaTimestampSlot(src);
  if (tsSlot < 0) return TSDB_CODE_INVALID_MSG;
  return blockDataUpdateTsWindow(src, tsSlot);
}

static int32_t appendTsdbWindowPresence(SStreamReaderTaskInner* cursor, SStreamTriggerReaderInfo* reader,
                                        uint64_t gid, int32_t vgId, STimeAlignClock clock, int32_t pageRows,
                                        bool sourceDataLoaded) {
  SSDataBlock* dst = cursor->pResBlockDst;
  SSDataBlock* src = cursor->pResBlock;
  SColumnInfoData* presence = taosArrayGetLast(dst->pDataBlock);
  if (cursor->nextMetaRow == 0 && (src->info.rows <= 2 || src->info.window.skey == src->info.window.ekey)) {
    if (!sourceDataLoaded) {
      cursor->storageApi->tsdReader.tsdReaderReleaseDataBlock(cursor->pReader);
    }
    TAOS_CHECK_RETURN(appendTsdbMetaRow(reader, dst, src, gid, 0, vgId));
    return colDataSetVal(presence, dst->info.rows - 1, NULL, true);
  }

  if (cursor->nextMetaRow == 0 && !sourceDataLoaded) {
    TAOS_CHECK_RETURN(getTableData(cursor, &src));
  }
  int32_t tsSlot = metaTimestampSlot(src);
  TAOS_CHECK_RETURN(tsSlot < 0 ? TSDB_CODE_INVALID_MSG : TSDB_CODE_SUCCESS);
  const SColumnInfoData* timestamp = taosArrayGet(src->pDataBlock, tsSlot);
  const TSKEY* times = (const TSKEY*)timestamp->pData;
  SSDataBlock meta = {.info = src->info};
  for (int64_t start = cursor->nextMetaRow; start < src->info.rows;) {
    VarDataLenT payload[1 + STREAM_HISTORY_PRESENCE_TIMES_PER_ROW * sizeof(TSKEY) / sizeof(VarDataLenT)];
    int32_t count = 0;
    int64_t end = start;
    while (end < src->info.rows && count < STREAM_HISTORY_PRESENCE_TIMES_PER_ROW) {
      TSKEY ts = times[end++];
      while (end < src->info.rows && times[end] == ts) ++end;
      // The binary payload must match the converted metadata endpoints.
      if (clock.scale != 1) {
        TAOS_CHECK_RETURN(convertTimePrecisionChecked(
            ts, clock.sourcePrecision, clock.logicalPrecision, &ts));
      }
      memcpy(varDataVal(payload) + count++ * sizeof(ts), &ts, sizeof(ts));
    }
    varDataSetLen(payload, count * sizeof(TSKEY));
    meta.info.window = (STimeWindow){.skey = times[start], .ekey = times[end - 1]};
    meta.info.rows = end - start;
    TAOS_CHECK_RETURN(appendTsdbMetaRow(reader, dst, &meta, gid, 0, vgId));
    TAOS_CHECK_RETURN(colDataSetVal(presence, dst->info.rows - 1, (const char*)payload, false));
    cursor->nextMetaRow = end == src->info.rows ? 0 : end;
    if (dst->info.rows >= pageRows) break;
    start = end;
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t vnodeProcessStreamTsdbMetaReq(SVnode* pVnode, SRpcMsg* pMsg, SSTriggerPullRequestUnion* req,
                                             SStreamTriggerReaderInfo*   sStreamReaderInfo,
                                             SStreamReaderResponseStats* pRspStats) {
  int32_t code = 0;
  int32_t lino = 0;
  void*   buf = NULL;
  size_t  size = 0;
  STableKeyInfo* pList = NULL;
  STableKeyInfo* pReadList = NULL;
  SSHashObj*     pRollupMetaByUid = NULL;
  SSHashObj*     pRollupMetaCount = NULL;
  int32_t        pNum = 0;
  int32_t        readNum = 0;

  void* pTask = sStreamReaderInfo->pTask;
  ST_TASK_DLOG("vgId:%d %s start, ver:%" PRId64 ",skey:%" PRId64 ",ekey:%" PRId64 ",gid:%" PRId64, TD_VID(pVnode),
               __func__, req->tsdbMetaReq.ver, req->tsdbMetaReq.startTime, req->tsdbMetaReq.endTime,
               req->tsdbMetaReq.gid);

  SStreamReaderTaskInner* pTaskInner = NULL;
  bool                    taskInMap = false;
  int64_t                 key = getSessionKey(req->base.sessionId, STRIGGER_PULL_TSDB_META);
  bool                    snapshotRollupMeta = isRollupMultiReader(sStreamReaderInfo);
  bool                    expandRollupMeta = snapshotRollupMeta && req->tsdbMetaReq.gid == 0;
  STimeAlignClock clock = virtualClock(pVnode, sStreamReaderInfo);
  bool                    withPresence = req->tsdbMetaReq.withWindowPresence && !snapshotRollupMeta;
  bool                    batchPresence = withPresence && req->tsdbMetaReq.batchPresencePages;
  int32_t                 pageRows = withPresence ? STREAM_HISTORY_PRESENCE_PAGE_ROWS : STREAM_RETURN_ROWS_NUM;
  // Reader-side pre-filter shortcuts only apply to historical vtable rollups; their metadata and window
  // presence must observe the same filter so skipped trigger rows do not leave stale source ranges.
  bool                    filterMeta = sStreamReaderInfo->isVtableStream && sStreamReaderInfo->isRollupReader &&
                      sStreamReaderInfo->pFilterInfo != NULL && sStreamReaderInfo->triggerCols != NULL &&
                      sStreamReaderInfo->triggerResBlock != NULL;
  SHashObj*               pHistoryTags = NULL;
  if (batchPresence) pageRows = STREAM_HISTORY_PRESENCE_BATCH_ROWS;
  ST_TASK_DLOG("history metadata scan, reader:%d, filter:%d, presence:%d", TD_VID(pVnode), filterMeta, withPresence);

  if (req->base.type == STRIGGER_PULL_TSDB_META) {
    if (req->tsdbMetaReq.uids != NULL) {
      STREAM_CHECK_CONDITION_GOTO(!sStreamReaderInfo->isVtableStream, TSDB_CODE_INVALID_MSG);
      STREAM_CHECK_RET_GOTO(copyVtableSourceKeys(sStreamReaderInfo, req->tsdbMetaReq.uids, &pList, &pNum));
    } else {
      STREAM_CHECK_RET_GOTO(qStreamGetTableList(sStreamReaderInfo, req->tsdbMetaReq.gid, &pList, &pNum));
    }
    STableKeyInfo* pCreateList = pList;
    int32_t        createNum = pNum;
    int64_t        suid = sStreamReaderInfo->suid;
    if (sStreamReaderInfo->isVtableStream) {
      // groupId in this locked copy is the source suid, not the stream group.
      // Compact deleted-table holes before sorting the immutable scan snapshot.
      int32_t count = 0;
      for (int32_t i = 0; i < pNum; ++i) {
        if (pList[i].uid != 0) pList[count++] = pList[i];
      }
      pNum = count;
      if (pNum > 1) {
        STREAM_CHECK_RET_GOTO(taosqsort(pList, pNum, sizeof(*pList), NULL, compareMetaTableSchema));
      }
      createNum = metaTableGroupEnd(pList, pNum, 0);
      suid = pNum > 0 ? pList[0].groupId : 0;
    }
    if (isRollupMultiReader(sStreamReaderInfo)) {
      if (req->tsdbMetaReq.gid == 0){
        STREAM_CHECK_RET_GOTO(buildRollupMetaSnapshot(pList, pNum, &pReadList, &readNum, &pRollupMetaByUid, &pRollupMetaCount));
        pCreateList = pReadList;
        createNum = readNum;
      } else {
        STREAM_CHECK_RET_GOTO(buildRollupMetaCount(pList, pNum, &pRollupMetaCount));
      }
    }
    STimeWindow window = {req->tsdbMetaReq.startTime, req->tsdbMetaReq.endTime};
    STimeWindow physical = physicalTimeAlignWindow(window, clock);
    if (physical.skey > physical.ekey) goto end;
    void*       metaSchemas = filterMeta ? (void*)sStreamReaderInfo->triggerCols : (void*)sStreamReaderInfo->tsSchemas;
    SSDataBlock* metaSourceBlock = filterMeta ? sStreamReaderInfo->triggerResBlock : NULL;
    BUILD_OPTION(options, suid, req->tsdbMetaReq.ver, req->tsdbMetaReq.order,
                 physical.skey, physical.ekey, metaSchemas,
                 !filterMeta, NULL);
    STREAM_CHECK_RET_GOTO(
        createStreamTask(pVnode, &options, &pTaskInner, metaSourceBlock, pCreateList, createNum,
                         &sStreamReaderInfo->storageApi));
    if (sStreamReaderInfo->isVtableStream) {
      pTaskInner->pMetaTables = pList;
      pTaskInner->numMetaTables = pNum;
      pTaskInner->nextMetaTable = createNum;
      pList = NULL;
    }
    if (isRollupMultiReader(sStreamReaderInfo)) {
      pTaskInner->pRollupMetaByUid = pRollupMetaByUid;
      pRollupMetaByUid = NULL;
      pTaskInner->pRollupMetaCount = pRollupMetaCount;
      pRollupMetaCount = NULL;
    }
    STREAM_CHECK_RET_GOTO(
        createBlockForTsdbMeta(&pTaskInner->pResBlockDst, sStreamReaderInfo->isVtableStream,
                               snapshotRollupMeta, withPresence));
    STREAM_CHECK_RET_GOTO(
        taosHashPut(sStreamReaderInfo->streamTaskMap, &key, LONG_BYTES, &pTaskInner, sizeof(pTaskInner)));
    taskInMap = true;
  } else {
    void** tmp = taosHashGet(sStreamReaderInfo->streamTaskMap, &key, LONG_BYTES);
    STREAM_CHECK_NULL_GOTO(tmp, TSDB_CODE_STREAM_NO_CONTEXT);
    pTaskInner = *(SStreamReaderTaskInner**)tmp;
    STREAM_CHECK_NULL_GOTO(pTaskInner, TSDB_CODE_INTERNAL_ERROR);
    taskInMap = true;
  }

  blockDataCleanup(pTaskInner->pResBlockDst);
  STREAM_CHECK_RET_GOTO(blockDataEnsureCapacity(pTaskInner->pResBlockDst, pageRows));
  bool hasNext = true;
  bool metaSourceLoaded = false;
  while (true) {
    if (pTaskInner->nextMetaRow == 0) {
      STREAM_CHECK_RET_GOTO(nextTsdbMetaBlock(pVnode, pTaskInner, &hasNext));
      metaSourceLoaded = false;
      if (hasNext && filterMeta) {
        bool empty = false;
        STREAM_CHECK_RET_GOTO(
            filterTsdbMetaSourceBlock(pTaskInner, sStreamReaderInfo, &pHistoryTags, &empty));
        if (empty) continue;
        metaSourceLoaded = true;
      }
    }
    if (!hasNext) {
      break;
    }
    if (withPresence) {
      uint64_t gid = qStreamGetGroupIdFromSet(sStreamReaderInfo, pTaskInner->pResBlock->info.id.uid);
      STREAM_CHECK_RET_GOTO(
          appendTsdbWindowPresence(pTaskInner, sStreamReaderInfo, gid, TD_VID(pVnode), clock, pageRows,
                                   metaSourceLoaded));
    } else if (!metaSourceLoaded) {
      pTaskInner->storageApi->tsdReader.tsdReaderReleaseDataBlock(pTaskInner->pReader);
    }
    if (snapshotRollupMeta) {
      if (req->tsdbMetaReq.gid != 0) {
        int32_t rollupTbCount = getRollupMetaCount(pTaskInner->pRollupMetaCount, req->tsdbMetaReq.gid);
        STREAM_CHECK_CONDITION_GOTO(rollupTbCount <= 0, TSDB_CODE_INTERNAL_ERROR);
        STREAM_CHECK_RET_GOTO(appendTsdbMetaRow(sStreamReaderInfo, pTaskInner->pResBlockDst, pTaskInner->pResBlock,
                                                req->tsdbMetaReq.gid, rollupTbCount, TD_VID(pVnode)));
      } else {
        SArray** ppEntries =
            tSimpleHashGet(pTaskInner->pRollupMetaByUid, &pTaskInner->pResBlock->info.id.uid, LONG_BYTES);
        STREAM_CHECK_NULL_GOTO(ppEntries, TSDB_CODE_INTERNAL_ERROR);
        int32_t numOfEntries = taosArrayGetSize(*ppEntries);
        for (int32_t i = 0; i < numOfEntries; ++i) {
          STableKeyInfo* pInfo = taosArrayGet(*ppEntries, i);
          STREAM_CHECK_NULL_GOTO(pInfo, TSDB_CODE_INTERNAL_ERROR);
          int32_t rollupTbCount = getRollupMetaCount(pTaskInner->pRollupMetaCount, pInfo->groupId);
          STREAM_CHECK_CONDITION_GOTO(rollupTbCount <= 0, TSDB_CODE_INTERNAL_ERROR);
          STREAM_CHECK_RET_GOTO(appendTsdbMetaRow(sStreamReaderInfo, pTaskInner->pResBlockDst, pTaskInner->pResBlock,
                                                  pInfo->groupId, rollupTbCount, TD_VID(pVnode)));
        }
      }
    } else if (!withPresence) {
      uint64_t gid = qStreamGetGroupIdFromSet(sStreamReaderInfo, pTaskInner->pResBlock->info.id.uid);
      STREAM_CHECK_RET_GOTO(appendTsdbMetaRow(sStreamReaderInfo, pTaskInner->pResBlockDst, pTaskInner->pResBlock, gid,
                                              0, TD_VID(pVnode)));
    }

    if (pTaskInner->pResBlockDst->info.rows >= pageRows) {
      break;
    }
  }

  ST_TASK_DLOG("vgId:%d %s get result rows:%" PRId64 ", window presence:%d",
               TD_VID(pVnode), __func__, pTaskInner->pResBlockDst->info.rows, withPresence);
  STREAM_CHECK_RET_GOTO(alignTimeAlignRows(pTaskInner->pResBlockDst, clock));
  if (batchPresence && pTaskInner->pResBlockDst->info.rows > 0) {
    SSDataBlock* block = pTaskInner->pResBlockDst;
    int32_t encodedSize = blockGetEncodeSize(block);
    STREAM_CHECK_CONDITION_GOTO(encodedSize <= 0 || encodedSize == INT32_MAX, TSDB_CODE_INVALID_MSG);
    buf = rpcMallocCont(encodedSize + 1);
    STREAM_CHECK_NULL_GOTO(buf, terrno);
    int32_t actualSize = blockEncode(block, buf, encodedSize, taosArrayGetSize(block->pDataBlock));
    STREAM_CHECK_CONDITION_GOTO(actualSize != encodedSize, TSDB_CODE_INVALID_MSG);
    ((uint8_t*)buf)[encodedSize] = hasNext;
    size = encodedSize + 1;
    ST_TASK_DLOG("send combined history metadata, reader:%d, rows:%" PRId64 ", hasMore:%d",
                 TD_VID(pVnode), block->info.rows, hasNext);
  } else {
    STREAM_CHECK_RET_GOTO(buildRsp(pTaskInner->pResBlockDst, &buf, &size));
  }
  if (!withPresence) {
    printDataBlock(pTaskInner->pResBlockDst, __func__, "meta", ((SStreamTask *)sStreamReaderInfo->pTask)->streamId,
                   ((SStreamTask*)sStreamReaderInfo->pTask)->charsetCxt);
  }
  if (!hasNext) {
    STREAM_CHECK_RET_GOTO(taosHashRemove(sStreamReaderInfo->streamTaskMap, &key, LONG_BYTES));
    pTaskInner = NULL;
  }

end:
  if (code != 0 && pTaskInner != NULL) {
    if (taskInMap) {
      int32_t removeCode = taosHashRemove(sStreamReaderInfo->streamTaskMap, &key, LONG_BYTES);
      if (removeCode != TSDB_CODE_SUCCESS) {
        ST_TASK_ELOG("vgId:%d %s failed to remove metadata session:%" PRId64 ", code:%d", TD_VID(pVnode), __func__,
                     req->base.sessionId, removeCode);
      }
    } else {
      releaseStreamTask(&pTaskInner);
    }
  }
  STREAM_PRINT_LOG_END_WITHID(code, lino);
  sendTriggerPullRsp(pMsg, sStreamReaderInfo, buf, size, code, pRspStats);
  tSimpleHashCleanup(pRollupMetaByUid);
  tSimpleHashCleanup(pRollupMetaCount);
  taosHashCleanup(pHistoryTags);
  taosMemoryFree(pReadList);
  taosMemoryFree(pList);
  return code;
}

static int32_t vnodeProcessStreamTsdbTsDataReqNonVTable(SVnode* pVnode, SRpcMsg* pMsg, SSTriggerPullRequestUnion* req,
                                                        SStreamTriggerReaderInfo*   sStreamReaderInfo,
                                                        SStreamReaderResponseStats* pRspStats) {
  int32_t                 code = 0;
  int32_t                 lino = 0;
  SStreamReaderTaskInner* pTaskInner = NULL;
  void*                   buf = NULL;
  size_t                  size = 0;
  SSDataBlock*            pBlockRes = NULL;
  SHashObj*               pHistoryTags = NULL;

  void* pTask = sStreamReaderInfo->pTask;
  ST_TASK_DLOG("vgId:%d %s start, ver:%" PRId64 ",skey:%" PRId64 ",ekey:%" PRId64 ",uid:%" PRId64 ",suid:%" PRId64,
               TD_VID(pVnode), __func__, req->tsdbTsDataReq.ver, req->tsdbTsDataReq.skey, req->tsdbTsDataReq.ekey,
               req->tsdbTsDataReq.uid, req->tsdbTsDataReq.suid);

  int32_t       pNum = 1;
  STableKeyInfo pList = {.groupId = qStreamGetGroupIdFromSet(sStreamReaderInfo, req->tsdbTsDataReq.uid),
                         .uid = req->tsdbTsDataReq.uid};
  STREAM_CHECK_CONDITION_GOTO(pList.groupId == -1, TSDB_CODE_INVALID_PARA);
  BUILD_OPTION(options, getSuid(sStreamReaderInfo, &pList), req->tsdbTsDataReq.ver, TSDB_ORDER_ASC,
               req->tsdbTsDataReq.skey, req->tsdbTsDataReq.ekey, sStreamReaderInfo->triggerCols, false, NULL);
  STREAM_CHECK_RET_GOTO(createStreamTask(pVnode, &options, &pTaskInner, sStreamReaderInfo->triggerResBlock, &pList,
                                         pNum, &sStreamReaderInfo->storageApi));
  STREAM_CHECK_RET_GOTO(createOneDataBlock(sStreamReaderInfo->triggerResBlock, false, &pTaskInner->pResBlockDst));
  STREAM_CHECK_RET_GOTO(createOneDataBlock(sStreamReaderInfo->tsBlock, false, &pBlockRes));

  while (1) {
    bool hasNext = false;
    STREAM_CHECK_RET_GOTO(getTableDataInfo(pTaskInner, &hasNext));
    if (!hasNext) {
      break;
    }
    pTaskInner->pResBlock->info.id.groupId = pList.groupId;

    SSDataBlock* pBlock = NULL;
    STREAM_CHECK_RET_GOTO(getTableData(pTaskInner, &pBlock));
    if (pBlock != NULL && pBlock->info.rows > 0) {
      STREAM_CHECK_RET_GOTO(processHistoryTriggerTag(sStreamReaderInfo, req->tsdbTsDataReq.historyTagVersion,
                                                      pBlock, &pHistoryTags));
    }

    STREAM_CHECK_RET_GOTO(filterReaderBlock(sStreamReaderInfo, pBlock, NULL));
    STREAM_CHECK_RET_GOTO(blockDataMerge(pTaskInner->pResBlockDst, pBlock));
    ST_TASK_DLOG("vgId:%d %s get  skey:%" PRId64 ", eksy:%" PRId64 ", uid:%" PRId64 ", gId:%" PRIu64 ", rows:%" PRId64,
                 TD_VID(pVnode), __func__, pTaskInner->pResBlock->info.window.skey,
                 pTaskInner->pResBlock->info.window.ekey, pTaskInner->pResBlock->info.id.uid,
                 pTaskInner->pResBlock->info.id.groupId, pTaskInner->pResBlock->info.rows);
  }

  ST_TASK_DLOG("vgId:%d %s get result rows:%" PRId64, TD_VID(pVnode), __func__, pTaskInner->pResBlockDst->info.rows);
  SSDataBlock* pRspBlock = pTaskInner->pResBlockDst;
  bool         requiresAncestorContext =
      (sStreamReaderInfo->triggerAst != NULL && sStreamReaderInfo->triggerAst->requiresAncestorContext) ||
      (sStreamReaderInfo->calcAst != NULL && sStreamReaderInfo->calcAst->requiresAncestorContext);
  if (!requiresAncestorContext) {
    blockDataTransform(pBlockRes, pTaskInner->pResBlockDst);
    pRspBlock = pBlockRes;
  }
  STREAM_CHECK_RET_GOTO(buildRsp(pRspBlock, &buf, &size));
  addReaderResponseBlock(pRspStats, pRspBlock);

end:
  STREAM_PRINT_LOG_END_WITHID(code, lino);
  sendTriggerPullRsp(pMsg, sStreamReaderInfo, buf, size, code, pRspStats);
  blockDataDestroy(pBlockRes);

  taosHashCleanup(pHistoryTags);
  releaseStreamTask(&pTaskInner);
  return code;
}

static int32_t vnodeProcessStreamTsdbTsDataReqVTable(SVnode* pVnode, SRpcMsg* pMsg, SSTriggerPullRequestUnion* req,
                                                     SStreamTriggerReaderInfo*   sStreamReaderInfo,
                                                     SStreamReaderResponseStats* pRspStats) {
  int32_t                 code = 0;
  int32_t                 lino = 0;
  SStreamReaderTaskInner* pTaskInner = NULL;
  void*                   buf = NULL;
  size_t                  size = 0;
  SSDataBlock*            pBlockRes = NULL;

  void* pTask = sStreamReaderInfo->pTask;
  ST_TASK_DLOG("vgId:%d %s start, ver:%"PRId64",skey:%"PRId64",ekey:%"PRId64",uid:%"PRId64",suid:%"PRId64, TD_VID(pVnode), __func__, req->tsdbTsDataReq.ver, 
                req->tsdbTsDataReq.skey, req->tsdbTsDataReq.ekey, 
                req->tsdbTsDataReq.uid, req->tsdbTsDataReq.suid);

  int32_t        pNum = 1;
  STableKeyInfo  pList = {.groupId = req->tsdbTsDataReq.uid, .uid = req->tsdbTsDataReq.uid};
  STimeAlignClock clock = virtualClock(pVnode, sStreamReaderInfo);
  STimeWindow window = {req->tsdbTsDataReq.skey, req->tsdbTsDataReq.ekey};
  STimeWindow physical = physicalTimeAlignWindow(window, clock);
  if (physical.skey > physical.ekey) goto end;
  int64_t suid = getSuid(sStreamReaderInfo, &pList);
  BUILD_OPTION(options, suid, req->tsdbTsDataReq.ver, TSDB_ORDER_ASC,
               physical.skey, physical.ekey, sStreamReaderInfo->tsSchemas, true,
               NULL);
  STREAM_CHECK_RET_GOTO(createStreamTask(pVnode, &options, &pTaskInner, sStreamReaderInfo->tsBlock, &pList, pNum, &sStreamReaderInfo->storageApi));
  STREAM_CHECK_RET_GOTO(createOneDataBlock(sStreamReaderInfo->tsBlock, false, &pBlockRes));

  while (1) {
    bool hasNext = false;
    STREAM_CHECK_RET_GOTO(getTableDataInfo(pTaskInner, &hasNext));
    if (!hasNext) {
      break;
    }

    SSDataBlock* pBlock = NULL;
    STREAM_CHECK_RET_GOTO(getTableData(pTaskInner, &pBlock));
    STREAM_CHECK_RET_GOTO(blockDataMerge(pBlockRes, pBlock));
    if (clock.scale != 1 && pBlockRes->info.rows >= STREAM_RETURN_ROWS_NUM) {
      blockDataKeepFirstNRows(pBlockRes, STREAM_RETURN_ROWS_NUM);
      break;
    }
    ST_TASK_DLOG("vgId:%d %s get  skey:%" PRId64 ", eksy:%" PRId64 ", uid:%" PRId64 ", gId:%" PRIu64 ", rows:%" PRId64,
            TD_VID(pVnode), __func__, pBlockRes->info.window.skey, pBlockRes->info.window.ekey,
            pBlockRes->info.id.uid, pBlockRes->info.id.groupId, pBlockRes->info.rows);
  }

  ST_TASK_DLOG("vgId:%d %s get result rows:%" PRId64, TD_VID(pVnode), __func__, pBlockRes->info.rows);
  STREAM_CHECK_RET_GOTO(alignTimeAlignRows(pBlockRes, clock));
  STREAM_CHECK_RET_GOTO(buildRsp(pBlockRes, &buf, &size));
  addReaderResponseBlock(pRspStats, pBlockRes);

end:
  STREAM_PRINT_LOG_END_WITHID(code, lino);
  sendTriggerPullRsp(pMsg, sStreamReaderInfo, buf, size, code, pRspStats);
  blockDataDestroy(pBlockRes);

  releaseStreamTask(&pTaskInner);
  return code;
}

static int32_t vnodeProcessStreamTsdbTriggerDataReq(SVnode* pVnode, SRpcMsg* pMsg, SSTriggerPullRequestUnion* req,
                                                    SStreamTriggerReaderInfo*   sStreamReaderInfo,
                                                    SStreamReaderResponseStats* pRspStats) {
  int32_t code = 0;
  int32_t lino = 0;
  void*   buf = NULL;
  size_t  size = 0;
  STableKeyInfo* pList = NULL;
  SArray*        pResList = NULL;
  SSDataBlock*   pBlockTmp = NULL;
  SHashObj*      pHistoryTags = NULL;

  SStreamReaderTaskInner* pTaskInner = NULL;
  void* pTask = sStreamReaderInfo->pTask;
  ST_TASK_DLOG("vgId:%d %s start. ver:%"PRId64",order:%d,startTs:%"PRId64",gid:%"PRId64, TD_VID(pVnode), __func__, req->tsdbTriggerDataReq.ver, req->tsdbTriggerDataReq.order, req->tsdbTriggerDataReq.startTime, req->tsdbTriggerDataReq.gid);
  
  int64_t                 key = getSessionKey(req->base.sessionId, STRIGGER_PULL_TSDB_TRIGGER_DATA);

  if (req->base.type == STRIGGER_PULL_TSDB_TRIGGER_DATA) {
    int32_t        pNum = 0;
    STREAM_CHECK_RET_GOTO(qStreamGetTableList(sStreamReaderInfo, req->tsdbTriggerDataReq.gid, &pList, &pNum));
    BUILD_OPTION(options, getSuid(sStreamReaderInfo, pList), req->tsdbTriggerDataReq.ver, req->tsdbTriggerDataReq.order, req->tsdbTriggerDataReq.startTime, INT64_MAX,
                 sStreamReaderInfo->triggerCols, false, NULL);
    STREAM_CHECK_RET_GOTO(createStreamTask(pVnode, &options, &pTaskInner, sStreamReaderInfo->triggerResBlock, pList, pNum, &sStreamReaderInfo->storageApi));
    STREAM_CHECK_RET_GOTO(taosHashPut(sStreamReaderInfo->streamTaskMap, &key, LONG_BYTES, &pTaskInner, sizeof(pTaskInner)));
  } else {
    void** tmp = taosHashGet(sStreamReaderInfo->streamTaskMap, &key, LONG_BYTES);
    STREAM_CHECK_NULL_GOTO(tmp, TSDB_CODE_STREAM_NO_CONTEXT);
    pTaskInner = *(SStreamReaderTaskInner**)tmp;
    STREAM_CHECK_NULL_GOTO(pTaskInner, TSDB_CODE_INTERNAL_ERROR);
  }

  blockDataCleanup(pTaskInner->pResBlockDst);
  bool hasNext = true;
  int32_t totalRows = 0;
    
  pResList = taosArrayInit(4, POINTER_BYTES);
  STREAM_CHECK_NULL_GOTO(pResList, terrno);
  while (1) {
    STREAM_CHECK_RET_GOTO(getTableDataInfo(pTaskInner, &hasNext));
    if (!hasNext) {
      break;
    }
    pTaskInner->pResBlock->info.id.groupId = qStreamGetGroupIdFromSet(sStreamReaderInfo, pTaskInner->pResBlock->info.id.uid);
    // pTaskInner->pResBlockDst->info.id.groupId = pTaskInner->pResBlock->info.id.groupId;

    SSDataBlock* pBlock = NULL;
    STREAM_CHECK_RET_GOTO(getTableData(pTaskInner, &pBlock));
    if (pBlock != NULL && pBlock->info.rows > 0) {
      STREAM_CHECK_RET_GOTO(
        processHistoryTriggerTag(sStreamReaderInfo, req->tsdbTriggerDataReq.historyTagVersion, pBlock, &pHistoryTags));
    }
    STREAM_CHECK_RET_GOTO(filterReaderBlock(sStreamReaderInfo, pBlock, NULL));
    // STREAM_CHECK_RET_GOTO(blockDataMerge(pTaskInner->pResBlockDst, pBlock));
    ST_TASK_DLOG("vgId:%d %s get result rows:%" PRId64, TD_VID(pVnode), __func__, pBlock->info.rows);
    STREAM_CHECK_RET_GOTO(createOneDataBlock(pBlock, true, &pBlockTmp));
    STREAM_CHECK_NULL_GOTO(taosArrayPush(pResList, &pBlockTmp), terrno);
    totalRows += blockDataGetNumOfRows(pBlockTmp);
    pBlockTmp = NULL;

    ST_TASK_DLOG("vgId:%d %s get skey:%" PRId64 ", eksy:%" PRId64 ", uid:%" PRId64 ", gId:%" PRIu64 ", rows:%" PRId64,
            TD_VID(pVnode), __func__, pTaskInner->pResBlock->info.window.skey, pTaskInner->pResBlock->info.window.ekey,
            pTaskInner->pResBlock->info.id.uid, pTaskInner->pResBlock->info.id.groupId, pTaskInner->pResBlock->info.rows);
    if (totalRows >= STREAM_RETURN_ROWS_NUM) {  //todo optimize send multi blocks in one group
      break;
    }
  }

  STREAM_CHECK_RET_GOTO(buildArrayRsp(pResList, &buf, &size));
  addReaderResponseBlocks(pRspStats, pResList);
  if (!hasNext) {
    STREAM_CHECK_RET_GOTO(taosHashRemove(sStreamReaderInfo->streamTaskMap, &key, LONG_BYTES));
  }

end:
  STREAM_PRINT_LOG_END_WITHID(code, lino);
  sendTriggerPullRsp(pMsg, sStreamReaderInfo, buf, size, code, pRspStats);
  taosMemoryFree(pList);
  blockDataDestroy(pBlockTmp);
  taosArrayDestroyP(pResList, (FDelete)blockDataDestroy);
  taosHashCleanup(pHistoryTags);
  return code;
}

static int32_t vnodeProcessStreamTsdbCalcDataReq(SVnode* pVnode, SRpcMsg* pMsg, SSTriggerPullRequestUnion* req,
                                                 SStreamTriggerReaderInfo*   sStreamReaderInfo,
                                                 SStreamReaderResponseStats* pRspStats) {
  int32_t code = 0;
  int32_t lino = 0;
  void*   buf = NULL;
  size_t  size = 0;
  SSDataBlock*   pBlockRes = NULL;
  STableKeyInfo* pList = NULL;
  SHashObj* pHistoryTags = NULL;


  void* pTask = sStreamReaderInfo->pTask;
  ST_TASK_DLOG("vgId:%d %s start, skey:%"PRId64",ekey:%"PRId64",gid:%"PRId64",ver:%"PRId64, TD_VID(pVnode), __func__, 
    req->tsdbCalcDataReq.skey, req->tsdbCalcDataReq.ekey, req->tsdbCalcDataReq.gid, req->tsdbCalcDataReq.ver);

  STREAM_CHECK_NULL_GOTO(sStreamReaderInfo->triggerCols, TSDB_CODE_STREAM_NOT_TABLE_SCAN_PLAN);

  SStreamReaderTaskInner* pTaskInner = NULL;
  int64_t                 key = getSessionKey(req->base.sessionId, STRIGGER_PULL_TSDB_CALC_DATA);

  if (req->base.type == STRIGGER_PULL_TSDB_CALC_DATA) {
    int32_t        pNum = 0;
    STREAM_CHECK_RET_GOTO(qStreamGetTableList(sStreamReaderInfo, req->tsdbCalcDataReq.gid, &pList, &pNum));
    BUILD_OPTION(options, getSuid(sStreamReaderInfo, pList), req->tsdbCalcDataReq.ver, TSDB_ORDER_ASC, req->tsdbCalcDataReq.skey, req->tsdbCalcDataReq.ekey,
                 sStreamReaderInfo->triggerCols, false, NULL);
    STREAM_CHECK_RET_GOTO(createStreamTask(pVnode, &options, &pTaskInner, sStreamReaderInfo->triggerResBlock, pList, pNum, &sStreamReaderInfo->storageApi));

    STREAM_CHECK_RET_GOTO(taosHashPut(sStreamReaderInfo->streamTaskMap, &key, LONG_BYTES, &pTaskInner, sizeof(pTaskInner)));
    STREAM_CHECK_RET_GOTO(createOneDataBlock(sStreamReaderInfo->triggerResBlock, false, &pTaskInner->pResBlockDst));
  } else {
    void** tmp = taosHashGet(sStreamReaderInfo->streamTaskMap, &key, LONG_BYTES);
    STREAM_CHECK_NULL_GOTO(tmp, TSDB_CODE_STREAM_NO_CONTEXT);
    pTaskInner = *(SStreamReaderTaskInner**)tmp;
    STREAM_CHECK_NULL_GOTO(pTaskInner, TSDB_CODE_INTERNAL_ERROR);
  }

  blockDataCleanup(pTaskInner->pResBlockDst);
  bool hasNext = true;
  while (1) {
    STREAM_CHECK_RET_GOTO(getTableDataInfo(pTaskInner, &hasNext));
    if (!hasNext) {
      break;
    }
    pTaskInner->pResBlock->info.id.groupId = qStreamGetGroupIdFromSet(sStreamReaderInfo, pTaskInner->pResBlock->info.id.uid);

    SSDataBlock* pBlock = NULL;
    STREAM_CHECK_RET_GOTO(getTableData(pTaskInner, &pBlock));
    if (pBlock != NULL && pBlock->info.rows > 0) {
      STREAM_CHECK_RET_GOTO(processHistoryTriggerTag(sStreamReaderInfo, req->tsdbCalcDataReq.historyTagVersion,
                                                      pBlock, &pHistoryTags));
    }
    STREAM_CHECK_RET_GOTO(filterReaderBlock(sStreamReaderInfo, pBlock, NULL));
    STREAM_CHECK_RET_GOTO(blockDataMerge(pTaskInner->pResBlockDst, pBlock));
    if (pTaskInner->pResBlockDst->info.rows >= STREAM_RETURN_ROWS_NUM) {
      break;
    }
  }

  STREAM_CHECK_RET_GOTO(createOneDataBlock(sStreamReaderInfo->calcResBlock, false, &pBlockRes));
  STREAM_CHECK_RET_GOTO(blockDataEnsureCapacity(pBlockRes, pTaskInner->pResBlockDst->info.capacity));
  blockDataTransform(pBlockRes, pTaskInner->pResBlockDst);
  STREAM_CHECK_RET_GOTO(buildRsp(pBlockRes, &buf, &size));
  addReaderResponseBlock(pRspStats, pBlockRes);
  printDataBlock(pBlockRes, __func__, "tsdb_calc_data", ((SStreamTask*)pTask)->streamId, ((SStreamTask*)sStreamReaderInfo->pTask)->charsetCxt);
  ST_TASK_DLOG("vgId:%d %s get result rows:%" PRId64, TD_VID(pVnode), __func__, pBlockRes->info.rows);
  printDataBlock(pBlockRes, __func__, "tsdb_data", ((SStreamTask*)pTask)->streamId, ((SStreamTask*)sStreamReaderInfo->pTask)->charsetCxt);

  if (!hasNext) {
    STREAM_CHECK_RET_GOTO(taosHashRemove(sStreamReaderInfo->streamTaskMap, &key, LONG_BYTES));
  }

end:
  STREAM_PRINT_LOG_END_WITHID(code, lino);
  sendTriggerPullRsp(pMsg, sStreamReaderInfo, buf, size, code, pRspStats);
  blockDataDestroy(pBlockRes);
  taosMemoryFree(pList);
  taosHashCleanup(pHistoryTags);
  return code;
}

static int32_t openRawTableScan(SVnode* pVnode,
                                SStreamTriggerReaderInfo* reader,
                                const SSTriggerTsdbDataRequest* req,
                                STimeAlignClock clock, bool aligned,
                                SStreamReaderTaskInner** result) {
  int32_t                 code = 0, lino = 0;
  void*                   pTask = reader->pTask;
  int32_t*                slotIdList = NULL;
  SRawScanColumn*         projection = NULL;
  SArray*                 aliases = NULL;
  SArray*                 sorted = NULL;
  SArray*                 requested = NULL;
  SSDataBlock*            pBlockRes = NULL;
  SStreamReaderTaskInner* pTaskInner = NULL;

  int32_t nCids = taosArrayGetSize(req->cids);
  STREAM_CHECK_NULL_GOTO(req->cids, TSDB_CODE_INVALID_PARA);
  projection = taosMemoryCalloc(nCids > 0 ? nCids : 1, sizeof(*projection));
  STREAM_CHECK_NULL_GOTO(projection, terrno);
  const col_id_t* cids = TARRAY_DATA(req->cids);
  for (int32_t i = 0; i < nCids; ++i) {
    projection[i] = (SRawScanColumn){.cid = cids[i], .slot = i};
  }
  // The stable sort keeps repeated physical cids in request order.
  if (nCids > 1) {
    STREAM_CHECK_RET_GOTO(taosMergeSort(projection, nCids, sizeof(*projection), compareInt16Val));
  }
  slotIdList = taosMemoryCalloc(nCids > 0 ? nCids : 1, sizeof(*slotIdList));
  STREAM_CHECK_NULL_GOTO(slotIdList, terrno);

  sorted = taosArrayInit_s(sizeof(SSchema), nCids);
  STREAM_CHECK_NULL_GOTO(sorted, terrno);
  requested = taosArrayInit_s(sizeof(SSchema), nCids);
  STREAM_CHECK_NULL_GOTO(requested, terrno);
  STREAM_CHECK_RET_GOTO(buildRawScanSchemas(pTask, pVnode, req->uid, &reader->storageApi, projection, nCids, sorted,
                                            requested, aligned ? TSDB_CODE_STREAM_NO_CONTEXT : TSDB_CODE_INVALID_PARA));
  // The storage reader consumes each physical column once. Fan it out to alias slots after retrieval.
  SSchema* byCid = TARRAY_DATA(sorted);
  int32_t  unique = 0;
  for (int32_t i = 0; i < nCids; ++i) {
    if (i && compareInt16Val(&projection[i].cid, &projection[i - 1].cid) == 0) {
      if (!aliases) {
        aliases = taosArrayInit(2, sizeof(SRawScanAlias));
        STREAM_CHECK_NULL_GOTO(aliases, terrno);
      }
      SRawScanAlias alias = {.sourceSlot = slotIdList[unique - 1], .aliasSlot = projection[i].slot};
      STREAM_CHECK_NULL_GOTO(taosArrayPush(aliases, &alias), terrno);
    } else {
      slotIdList[unique] = projection[i].slot;
      if (unique != i) byCid[unique] = byCid[i];
      ++unique;
    }
  }
  taosArrayPopTailBatch(sorted, nCids - unique);

  if (aligned && clock.scale != 1 && atomic_load_8(&reader->physicalWalCells)) {
    for (int32_t i = 0; i < nCids; ++i) {
      if (cids[i] != PRIMARYKEY_TIMESTAMP_COL_ID) continue;
      if (!aliases) aliases = taosArrayInit(1, sizeof(SRawScanAlias));
      STREAM_CHECK_NULL_GOTO(aliases, terrno);
      SRawScanAlias alias = {.sourceSlot = i, .aliasSlot = nCids};
      STREAM_CHECK_NULL_GOTO(taosArrayPush(aliases, &alias), terrno);
      SSchema key = {
          .type = TSDB_DATA_TYPE_TIMESTAMP, .colId = STREAM_WAL_PHYSICAL_TS_COL_ID, .bytes = sizeof(int64_t)};
      STREAM_CHECK_NULL_GOTO(taosArrayPush(requested, &key), terrno);
      break;
    }
  }
  STREAM_CHECK_RET_GOTO(createDataBlockForStream(requested, &pBlockRes));
  STimeWindow physical = physicalTimeAlignWindow((STimeWindow){req->skey, req->ekey}, clock);
  BUILD_OPTION(options, req->suid, req->ver, req->order, physical.skey, physical.ekey, sorted, true, &slotIdList);
  // Sibling sources share STT file statistics even when each scan has a different window or version.
  options.cacheSttStatis = !aligned && req->suid != 0 && nCids == 1 && cids[0] == PRIMARYKEY_TIMESTAMP_COL_ID;
  STableKeyInfo keyInfo = {.uid = req->uid, .groupId = 0};
  STREAM_CHECK_RET_GOTO(createStreamTask(pVnode, &options, &pTaskInner, pBlockRes, &keyInfo, 1, &reader->storageApi));

  pTaskInner->pResBlockDst = pBlockRes;
  pTaskInner->rawColumnAliases = aliases;
  aliases = NULL;
  pTaskInner->options = NULL;
  pBlockRes = NULL;
  *result = pTaskInner;
  pTaskInner = NULL;
end:
  releaseStreamTask(&pTaskInner);
  if (aligned && (code == TSDB_CODE_PAR_TABLE_NOT_EXIST || code == TSDB_CODE_TDB_TABLE_NOT_EXIST ||
                  code == TSDB_CODE_TDB_INVALID_TABLE_SCHEMA_VER))
    code = TSDB_CODE_STREAM_NO_CONTEXT;
  taosMemFree(slotIdList);
  taosMemFree(projection);
  taosArrayDestroy(aliases);
  taosArrayDestroy(sorted);
  taosArrayDestroy(requested);
  blockDataDestroy(pBlockRes);
  return code;
}

static int32_t readRawTableBatch(SStreamReaderTaskInner* cursor, bool* done,
                                 bool limited) {
  SSDataBlock* result = cursor->pResBlockDst;
  blockDataCleanup(result);
  bool more = true;
  bool full = false;
  while (!full) {
    TAOS_CHECK_RETURN(cursor->storageApi->tsdReader.tsdNextDataBlock(cursor->pReader, &more));
    if (!more) break;
    SSDataBlock* part = NULL;
    TAOS_CHECK_RETURN(getTableData(cursor, &part));
    for (size_t i = 0; i < taosArrayGetSize(cursor->rawColumnAliases); ++i) {
      const SRawScanAlias* alias = TARRAY_GET_ELEM(cursor->rawColumnAliases, i);
      SColumnInfoData*     src = TARRAY_GET_ELEM(part->pDataBlock, alias->sourceSlot);
      SColumnInfoData*     dst = TARRAY_GET_ELEM(part->pDataBlock, alias->aliasSlot);
      TAOS_CHECK_RETURN(colDataAssign(dst, src, part->info.rows, &part->info));
    }
    TAOS_CHECK_RETURN(blockDataMerge(result, part));
    full = result->info.rows >= STREAM_RETURN_ROWS_NUM;
    if (full && limited) {
      blockDataKeepFirstNRows(result, STREAM_RETURN_ROWS_NUM);
    }
  }
  *done = !more;
  return 0;
}

static int32_t vnodeProcessStreamTsdbVirtalDataReq(SVnode* pVnode, SRpcMsg* pMsg, SSTriggerPullRequestUnion* req,
                                                   SStreamTriggerReaderInfo*   sStreamReaderInfo,
                                                   SStreamReaderResponseStats* pRspStats) {
  int32_t code = 0;
  int32_t lino = 0;
  void*   buf = NULL;
  size_t  size = 0;
  void*   pTask = sStreamReaderInfo->pTask;
  ST_TASK_DLOG("vgId:%d %s start, skey:%" PRId64 ",ekey:%" PRId64 ",uid:%" PRId64 ",ver:%" PRId64, TD_VID(pVnode),
               __func__, req->tsdbDataReq.skey, req->tsdbDataReq.ekey, req->tsdbDataReq.uid, req->tsdbDataReq.ver);

  SStreamReaderTaskInner* pTaskInner = NULL;
  int64_t                 key = req->tsdbDataReq.uid;
  STimeAlignClock clock = timeAlignClock(pVnode, sStreamReaderInfo);
  // Ordinary virtual readers reopen the remaining range on every page.
  bool local = clock.ordinaryVirtual &&
               req->base.type == STRIGGER_PULL_TSDB_DATA;

  if (req->base.type == STRIGGER_PULL_TSDB_DATA) {
    code = openRawTableScan(pVnode, sStreamReaderInfo, &req->tsdbDataReq, clock,
                            false, &pTaskInner);
    STREAM_CHECK_RET_GOTO(code);
    if (!local) {
      code = taosHashPut(sStreamReaderInfo->streamTaskMap, &key, LONG_BYTES,
                         &pTaskInner, sizeof(pTaskInner));
      if (code) releaseStreamTask(&pTaskInner);
      STREAM_CHECK_RET_GOTO(code);
    }
  } else {
    void** tmp = taosHashGet(sStreamReaderInfo->streamTaskMap, &key, LONG_BYTES);
    STREAM_CHECK_NULL_GOTO(tmp, TSDB_CODE_STREAM_NO_CONTEXT);
    pTaskInner = *(SStreamReaderTaskInner**)tmp;
    STREAM_CHECK_NULL_GOTO(pTaskInner, TSDB_CODE_INTERNAL_ERROR);
  }

  bool done = false;
  STREAM_CHECK_RET_GOTO(readRawTableBatch(pTaskInner, &done, local));
  STREAM_CHECK_RET_GOTO(alignTimeAlignRows(pTaskInner->pResBlockDst, clock));
  STREAM_CHECK_RET_GOTO(buildRsp(pTaskInner->pResBlockDst, &buf, &size));
  addReaderResponseBlock(pRspStats, pTaskInner->pResBlockDst);
  ST_TASK_DLOG("vgId:%d %s get result rows:%" PRId64, TD_VID(pVnode), __func__, pTaskInner->pResBlockDst->info.rows);
  printDataBlock(pTaskInner->pResBlockDst, __func__, "tsdb_data", ((SStreamTask*)pTask)->streamId, ((SStreamTask*)sStreamReaderInfo->pTask)->charsetCxt);
  if (done && !local) {
    STREAM_CHECK_RET_GOTO(taosHashRemove(sStreamReaderInfo->streamTaskMap, &key, LONG_BYTES));
  }

end:
  if (local) releaseStreamTask(&pTaskInner);
  STREAM_PRINT_LOG_END_WITHID(code, lino);
  sendTriggerPullRsp(pMsg, sStreamReaderInfo, buf, size, code, pRspStats);
  return code;
}

typedef struct {
  SRWLatch                 pageLock;
  uint64_t                 roundId;
  SSTriggerTsdbDataRequest params;
  SStreamReaderTaskInner*  cursor;
  SSDataBlock*             lastBlock;
  uint64_t                 batchId;
  bool                     done;
  int32_t                  readError;
} STimeAlignScan;

static void freeTimeAlignScan(void* item) {
  STimeAlignScan* scan = item;
  releaseStreamTask(&scan->cursor);
  blockDataDestroy(scan->lastBlock);
  taosArrayDestroy(scan->params.cids);
}

static bool sameTimeAlignOpen(const SSTriggerTsdbDataRequest* a, const SSTriggerTimeAlignDataRequest* b) {
  size_t n = taosArrayGetSize(a->cids);
  return a->uid == b->uid && a->suid == b->suid && a->skey == b->skey && a->ekey == b->ekey && a->ver == b->ver &&
         a->order == b->order && n == taosArrayGetSize(b->cids) &&
         memcmp(a->cids->pData, b->cids->pData, n * sizeof(col_id_t)) == 0;
}

typedef struct {
  col_id_t cid;
  int16_t  slot;
} STimeAlignRoundColumn;

typedef struct {
  int64_t uid;
  int64_t suid;
  SArray* columns;
} STimeAlignRoundSource;

typedef struct {
  SRWLatch                lock;
  STimeWindow             window;
  uint64_t                requestId;
  ESTriggerPullType       type;
  size_t                  sourceIndex;
  SArray*                 uids;
  SStreamReaderTaskInner* cursor;
  SSDataBlock*            page;
  int32_t                 error;
} STimeAlignMetaScan;

typedef struct {
  int64_t                sessionId;
  uint64_t               roundId;
  STimeWindow            window;
  int64_t                maxVer;
  SArray*                sources;
  uint64_t               sourceId;
  int32_t                released;
  SArray*                lastTs;
  bool                   readingLastTs;
  bool                   resumeWal;
  uint64_t               walRequest;
  STimeAlignMetaScan     meta;
  SSHashObj*             rangeSelections;  // immutable UID lists owned through this round
} STimeAlignReaderRound;

static void freeTimeAlignRoundSource(void* ptr) {
  STimeAlignRoundSource* source = ptr;
  taosArrayDestroy(source->columns);
}

typedef struct {
  SArray* uids;
  int64_t throughTs, fromTs;
  bool    hasFromTs;
  int64_t first, next, previous;
  bool    complete;
} STimeAlignRangeSelection;

static void freeTimeAlignRangeSelection(void* ptr) { taosArrayDestroy(((STimeAlignRangeSelection*)ptr)->uids); }

static void freeTimeAlignRound(void* ptr) {
  STimeAlignReaderRound* round = ptr;
  tSimpleHashCleanup(round->rangeSelections);
  releaseStreamTask(&round->meta.cursor);
  blockDataDestroy(round->meta.page);
  taosArrayDestroy(round->meta.uids);
  taosArrayDestroyEx(round->sources, freeTimeAlignRoundSource);
  taosArrayDestroy(round->lastTs);
}

static int compareTimeAlignRoundSources(const void* lhs, const void* rhs) {
  const STimeAlignRoundSource* a = lhs;
  const STimeAlignRoundSource* b = rhs;
  return (a->uid > b->uid) - (a->uid < b->uid);
}

static bool timeAlignRoundSourcesValid(const STimeAlignReaderRound* round) {
  return !atomic_load_32((int32_t*)&round->released);
}

static bool timeAlignNeedsLastTs(const STimeAlignReaderRound* round) {
  return round->sessionId == STREAM_TRIGGER_REALTIME_SESSIONID && !round->resumeWal && round->maxVer >= 0 &&
         !round->lastTs;
}

static bool timeAlignRoundValid(const STimeAlignReaderRound* round) {
  return !timeAlignNeedsLastTs(round) && timeAlignRoundSourcesValid(round);
}

static int32_t beginTimeAlignWalRead(SStreamTriggerReaderInfo* reader, const SSTriggerPullRequest* req) {
  int32_t        code = 0, lino = 0;
  const uint64_t id = req->timeAlignWalRound;
  taosWLockLatch(&reader->timeAlignScanLock);
  STimeAlignReaderRound* round = taosHashGet(reader->pTimeAlignRounds, &id, sizeof(id));
  if (!reader->timeAlignConsumer || !round || round->sessionId != req->sessionId || !timeAlignRoundValid(round)) {
    TAOS_CHECK_EXIT(TSDB_CODE_STREAM_EXEC_CANCELLED);
  }
  if (req->timeAlignWalRequest < round->walRequest) TAOS_CHECK_EXIT(TSDB_CODE_STREAM_EXEC_CANCELLED);
  if (req->type == STRIGGER_PULL_TIME_ALIGN_WAL_CHECK) {
    const SSTriggerTimeAlignWalCheckRequest* check = (const SSTriggerTimeAlignWalCheckRequest*)req;
    for (size_t i = 0; i < taosArrayGetSize(check->cells); ++i) {
      const STimeAlignWalProbe*    cell = taosArrayGet(check->cells, i);
      STimeAlignRoundSource        key = {.uid = cell->uid};
      const STimeAlignRoundSource* source = taosArraySearch(round->sources, &key, compareTimeAlignRoundSources, TD_EQ);
      if (!source ||
          (cell->cid != PRIMARYKEY_TIMESTAMP_COL_ID && !taosArraySearch(source->columns, &cell->cid, sortCid, TD_EQ)))
        TAOS_CHECK_EXIT(TSDB_CODE_STREAM_NO_CONTEXT);
    }
  }
  round->walRequest = req->timeAlignWalRequest;
_exit:
  taosWUnLockLatch(&reader->timeAlignScanLock);
  return code;
}

static int32_t sendTimeAlignWalRsp(SRpcMsg* msg, SStreamTriggerReaderInfo* reader, const SSTriggerPullRequest* req,
                                   void* buf, size_t size, int32_t code, SStreamReaderResponseStats* stats) {
  if (req->timeAlignWalRound) {
    taosWLockLatch(&reader->timeAlignScanLock);
    STimeAlignReaderRound* round =
        taosHashGet(reader->pTimeAlignRounds, &req->timeAlignWalRound, sizeof(req->timeAlignWalRound));
    if (!round || round->walRequest != req->timeAlignWalRequest || !timeAlignRoundValid(round)) {
      rpcFreeCont(buf);
      buf = NULL;
      size = 0;
      code = TSDB_CODE_STREAM_EXEC_CANCELLED;
    }
    taosWUnLockLatch(&reader->timeAlignScanLock);
  }
  sendTriggerPullRsp(msg, reader, buf, size, code, stats);
  return code;
}

static int64_t timeAlignSubmitTs(const SSubmitTbData* table, const SColData* times, int32_t index) {
  if (times) return walColumnTimestamp(times, index);
  const SRow* row = taosArrayGetP(table->aRowP, index);
  int64_t     ts;
  memcpy(&ts, &row->ts, sizeof(ts));
  return ts;
}

static int32_t timeAlignSubmitLowerBound(const SSubmitTbData* table, const SColData* times, int32_t rows, int64_t ts) {
  int32_t first = 0;
  while (first < rows) {
    int32_t mid = first + (rows - first) / 2;
    if (timeAlignSubmitTs(table, times, mid) < ts)
      first = mid + 1;
    else
      rows = mid;
  }
  return first;
}

// A WAL version can contain several submits for the same table. NONE means the
// cell was omitted, while both NULL and a value overwrite the consumed cell.
static int32_t matchTimeAlignWalTable(SVnode* vnode, STimeAlignClock clock, const SSubmitTbData* table,
                                      STimeAlignWalProbe* probes, int32_t count) {
  STSchema*  schema = NULL;
  SSHashObj* columns = NULL;
  int32_t    code = 0, lino = 0;
  if (table->flags & SUBMIT_REQ_COLUMN_DATA_FORMAT) {
    const SColData* times = taosArrayGet(table->aCol, 0);
    if (!times || times->type != TSDB_DATA_TYPE_TIMESTAMP || times->flag != HAS_VALUE) return TSDB_CODE_INVALID_MSG;
    for (int32_t i = 0; i < count; ++i) {
      STimeAlignWalProbe* p = &probes[i];
      if (p->written) continue;
      STimeWindow ticks = {p->ts, p->ts};
      if (!p->physical) ticks = physicalTimeAlignWindow(ticks, clock);
      int32_t     match = timeAlignSubmitLowerBound(table, times, times->nVal, ticks.skey);
      if (match == times->nVal || timeAlignSubmitTs(table, times, match) > ticks.ekey) continue;
      if (!columns) {
        columns = tSimpleHashInit(taosArrayGetSize(table->aCol), taosGetDefaultHashFunction(TSDB_DATA_TYPE_SMALLINT));
        TSDB_CHECK_NULL(columns, code, lino, _exit, terrno);
        for (size_t c = 0; c < taosArrayGetSize(table->aCol); ++c) {
          const SColData* col = taosArrayGet(table->aCol, c);
          TAOS_CHECK_EXIT(tSimpleHashPut(columns, &col->cid, sizeof(col->cid), &col, sizeof(col)));
        }
      }
      const SColData* const* col = tSimpleHashGet(columns, &p->cid, sizeof(p->cid));
      if (!col) continue;
      if ((*col)->nVal != times->nVal) TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
      while (match < times->nVal && timeAlignSubmitTs(table, times, match) <= ticks.ekey) {
        if (tColDataGetBitValue(*col, match++) != 0) {
          p->written = true;
          break;
        }
      }
    }
    goto _exit;
  }

  int32_t rows = taosArrayGetSize(table->aRowP);
  for (int32_t i = 0; i < count; ++i) {
    STimeAlignWalProbe* p = &probes[i];
    if (p->written) continue;
    STimeWindow ticks = {p->ts, p->ts};
    if (!p->physical) ticks = physicalTimeAlignWindow(ticks, clock);
    int32_t match = timeAlignSubmitLowerBound(table, NULL, rows, ticks.skey);
    for (; match < rows && timeAlignSubmitTs(table, NULL, match) <= ticks.ekey; ++match) {
      if (!schema) {
        schema = metaGetTbTSchema(vnode->pMeta, table->suid ? table->suid : table->uid, table->sver, 1);
        TSDB_CHECK_NULL(schema, code, lino, _exit, terrno);
      }
      const STColumn* column = tTSchemaSearchColumn(schema, p->cid);
      if (!column) break;
      SColVal value = {0};
      TAOS_CHECK_EXIT(tRowGet(taosArrayGetP(table->aRowP, match), schema, column - schema->columns, &value));
      if (!COL_VAL_IS_NONE(&value)) {
        p->written = true;
        break;
      }
    }
  }
_exit:
  tSimpleHashCleanup(columns);
  taosMemoryFree(schema);
  return code;
}

static int32_t checkTimeAlignSubmit(SVnode* vnode, STimeAlignClock clock, SWalReader* wal, STimeAlignWalProbe* probes,
                                    int32_t n) {
  SDecoder    decoder = {0};
  SSubmitReq2 submit = {0};
  int32_t     code = 0, lino = 0;
  TAOS_CHECK_EXIT(walFetchHead(wal, probes[0].version));
  SWalCont* record = &wal->pHead->head;
  if (record->msgType != TDMT_VND_SUBMIT || record->version != probes[0].version)
    TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
  TAOS_CHECK_EXIT(walFetchBody(wal));
  record = &wal->pHead->head;
  int32_t len = walContBodyLen(record);
  if (len < sizeof(SSubmitReq2Msg)) TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
  // Probes come from versions the reader returned, and archive records are never returned.
  if (walIsArchiveSubmit(record)) TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
  tDecoderInit(&decoder, POINTER_SHIFT(walContBody(record), sizeof(SSubmitReq2Msg)), len - sizeof(SSubmitReq2Msg));
  TAOS_CHECK_EXIT(tDecodeSubmitReq(&decoder, &submit, NULL));
  for (size_t t = 0; t < taosArrayGetSize(submit.aSubmitTbData); ++t) {
    const SSubmitTbData* table = taosArrayGet(submit.aSubmitTbData, t);
    STimeAlignWalProbe   key = {.version = probes[0].version, .uid = table->uid, .ts = INT64_MIN, .cid = INT16_MIN};
    STimeAlignWalProbe*  first = taosbsearch(&key, probes, n, sizeof(*probes), tCompareTimeAlignWalProbe, TD_GE);
    if (!first || first->uid != table->uid) continue;
    STimeAlignWalProbe* end = first + 1;
    while (end < probes + n && end->uid == table->uid) ++end;
    TAOS_CHECK_EXIT(matchTimeAlignWalTable(vnode, clock, table, first, end - first));
  }
_exit:
  tDestroySubmitReq(&submit, TSDB_MSG_FLG_DECODE);
  tDecoderClear(&decoder);
  return code;
}

static int32_t readTimeAlignWalProbes(SVnode* vnode, STimeAlignClock clock, const SArray* probes, uint64_t checkId,
                                      void** buf, int32_t* size) {
  int32_t     code = 0, lino = 0;
  int32_t     n = taosArrayGetSize(probes);
  SWalReader* wal = walOpenReader(vnode->pWal, 0);
  TSDB_CHECK_NULL(wal, code, lino, _exit, terrno);
  STimeAlignWalProbe* cells = TARRAY_DATA(probes);
  for (int32_t i = 0; i < n;) {
    int32_t end = i + 1;
    while (end < n && cells[end].version == cells[i].version) ++end;
    int64_t version = cells[i].version;
    if (version < walGetFirstVer(vnode->pWal)) TAOS_CHECK_EXIT(TSDB_CODE_STREAM_NO_DATA);
    if (version > walGetAppliedVer(vnode->pWal)) TAOS_CHECK_EXIT(TSDB_CODE_WAL_INVALID_VER);
    code = checkTimeAlignSubmit(vnode, clock, wal, cells + i, end - i);
    if (walRecordUnavailable(code) && version < walGetFirstVer(vnode->pWal)) code = TSDB_CODE_STREAM_NO_DATA;
    TAOS_CHECK_EXIT(code);
    i = end;
  }
  *buf = rpcMallocCont(sizeof(checkId) + n);
  TSDB_CHECK_NULL(*buf, code, lino, _exit, terrno);
  memcpy(*buf, &checkId, sizeof(checkId));
  for (int32_t i = 0; i < n; ++i) ((uint8_t*)*buf)[sizeof(checkId) + i] = cells[i].written;
  *size = sizeof(checkId) + n;
_exit:
  walCloseReader(wal);
  return code;
}

static int32_t vnodeCheckTimeAlignWal(SVnode* vnode, SStreamTriggerReaderInfo* reader, SRpcMsg* msg,
                                      const SSTriggerTimeAlignWalCheckRequest* req, SStreamReaderResponseStats* stats) {
  int32_t size = 0;
  void*   buf = NULL;
  int32_t code = readTimeAlignWalProbes(vnode, timeAlignClock(vnode, reader), req->cells, req->base.timeAlignWalRequest,
                                        &buf, &size);
  code = sendTimeAlignWalRsp(msg, reader, &req->base, buf, size, code, stats);
  return code == TSDB_CODE_STREAM_NO_DATA ? TSDB_CODE_SUCCESS : code;
}

// Check the selected tables and timestamps without replaying table-list or binding mutations.
static int32_t timeAlignSubmitInRange(SWalCont* record, const SSTriggerTimeAlignWalRangeRequest* req, bool* changed) {
  SSubmitReq2 submit = {0};
  SDecoder    decoder = {0};
  int32_t     code = 0, lino = 0;
  int32_t     len = walContBodyLen(record);
  if (len < sizeof(SSubmitReq2Msg)) return TSDB_CODE_INVALID_MSG;
  tDecoderInit(&decoder, POINTER_SHIFT(walContBody(record), sizeof(SSubmitReq2Msg)), len - sizeof(SSubmitReq2Msg));
  TAOS_CHECK_EXIT(tDecodeSubmitReq(&decoder, &submit, NULL));
  for (size_t i = 0; i < taosArrayGetSize(submit.aSubmitTbData); ++i) {
    const SSubmitTbData* table = taosArrayGet(submit.aSubmitTbData, i);
    if (!taosArraySearch(req->uids, &table->uid, compareInt64Val, TD_EQ)) continue;
    const SColData* times = NULL;
    int32_t         rows = 0;
    if (table->flags & SUBMIT_REQ_COLUMN_DATA_FORMAT) {
      times = taosArrayGet(table->aCol, 0);
      if (!times || times->cid != PRIMARYKEY_TIMESTAMP_COL_ID || times->type != TSDB_DATA_TYPE_TIMESTAMP ||
          times->flag != HAS_VALUE)
        TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
      rows = times->nVal;
    } else {
      rows = taosArrayGetSize(table->aRowP);
    }
    int32_t first = req->hasFromTs ? timeAlignSubmitLowerBound(table, times, rows, req->fromTs) : 0;
    if (first < rows && timeAlignSubmitTs(table, times, first) <= req->throughTs) {
      *changed = true;
      break;
    }
  }
_exit:
  tDestroySubmitReq(&submit, TSDB_MSG_FLG_DECODE);
  tDecoderClear(&decoder);
  return code;
}

static int32_t timeAlignDeleteBefore(SWalCont* record, const SSTriggerTimeAlignWalRangeRequest* req, bool* changed) {
  SDecoder   decoder = {0};
  SDeleteRes del = {0};
  int32_t    code = 0, lino = 0;
  int32_t    len = walContBodyLen(record);
  if (len < sizeof(SMsgHead)) return TSDB_CODE_INVALID_MSG;
  del.uidList = taosArrayInit(4, sizeof(tb_uid_t));
  if (!del.uidList) return terrno;
  tDecoderInit(&decoder, POINTER_SHIFT(walContBody(record), sizeof(SMsgHead)), len - sizeof(SMsgHead));
  TAOS_CHECK_EXIT(tDecodeDeleteRes(&decoder, &del));
  for (size_t i = 0; del.skey <= req->throughTs && i < taosArrayGetSize(del.uidList); ++i) {
    if (taosArraySearch(req->uids, taosArrayGet(del.uidList, i), compareInt64Val, TD_EQ)) {
      *changed = true;
      break;
    }
  }
_exit:
  tDecoderClear(&decoder);
  taosArrayDestroy(del.uidList);
  return code;
}

static int32_t readTimeAlignWalRange(SVnode* vnode, const STimeAlignReaderRound* round, bool checkDeletes,
                                     const SSTriggerTimeAlignWalRangeRequest* req, SSTriggerTimeAlignWalRangeRsp* rsp) {
  const int32_t byteLimit = 4 * 1024 * 1024;
  int32_t       code = 0, lino = 0;
  int64_t       bytes = 0;
  SWalReader*   wal = NULL;
  if (rsp->nextVer > round->maxVer) goto _exit;
  wal = walOpenReader(vnode->pWal, 0);
  TSDB_CHECK_NULL(wal, code, lino, _exit, terrno);
  for (int32_t n = 0; n < 256 && rsp->nextVer <= round->maxVer && !rsp->changed; ++n, ++rsp->nextVer) {
    if (atomic_load_32((int32_t*)&round->released)) TAOS_CHECK_EXIT(TSDB_CODE_STREAM_EXEC_CANCELLED);
    TAOS_CHECK_EXIT(walFetchHead(wal, rsp->nextVer));
    if (wal->pHead->head.version != rsp->nextVer) TAOS_CHECK_EXIT(TSDB_CODE_WAL_INVALID_VER);
    int16_t type = wal->pHead->head.msgType;
    if (type == TDMT_VND_SUBMIT || (type == TDMT_VND_DELETE && checkDeletes)) {
      // Charge the full stored body before reading it. One oversized record must still advance the cursor.
      bytes += wal->pHead->head.bodyLen;
      if (n && bytes > byteLimit) break;
      TAOS_CHECK_EXIT(walFetchBody(wal));
      if (walIsArchiveSubmit(&wal->pHead->head)) continue;
      TAOS_CHECK_EXIT(type == TDMT_VND_SUBMIT ? timeAlignSubmitInRange(&wal->pHead->head, req, &rsp->changed)
                                              : timeAlignDeleteBefore(&wal->pHead->head, req, &rsp->changed));
    } else {
      TAOS_CHECK_EXIT(walSkipFetchBody(wal));
    }
  }
_exit:
  if (walRecordUnavailable(code)) {
    int64_t first = walGetFirstVer(vnode->pWal);
    if (rsp->nextVer < first) {
      // Missing records cannot prove the range was unchanged. Use the full correction path.
      stWarn("vgId:%d TIME_ALIGN WAL range reclaimed at:%" PRId64 ", first retained:%" PRId64, TD_VID(vnode),
             rsp->nextVer, first);
      rsp->changed = true;
      rsp->nextVer = TMIN(first, round->maxVer + 1);
      code = TSDB_CODE_SUCCESS;
    }
  }
  walCloseReader(wal);
  return code;
}

static int32_t vnodeCheckTimeAlignWalRange(SVnode* vnode, SStreamTriggerReaderInfo* reader, SRpcMsg* msg,
                                           const SSTriggerTimeAlignWalRangeRequest* req,
                                           SStreamReaderResponseStats*              stats) {
  int32_t                       code = 0, lino = 0, len = 0;
  void*                         buf = NULL;
  SSTriggerTimeAlignWalRangeRsp rsp = {.roundId = req->roundId, .firstVer = req->firstVer, .nextVer = req->firstVer};
  taosWLockLatch(&reader->timeAlignScanLock);
  STimeAlignReaderRound* round = taosHashAcquire(reader->pTimeAlignRounds, &req->roundId, sizeof(req->roundId));
  if (!reader->timeAlignConsumer || !round || round->sessionId != STREAM_TRIGGER_HISTORY_SESSIONID ||
      !timeAlignRoundValid(round))
    TAOS_CHECK_EXIT(TSDB_CODE_STREAM_EXEC_CANCELLED);
  if (req->firstVer > round->maxVer + 1) TAOS_CHECK_EXIT(TSDB_CODE_INVALID_PARA);
  STimeAlignRangeSelection* selection =
      tSimpleHashGet(round->rangeSelections, &req->selectionId, sizeof(req->selectionId));
  size_t n = taosArrayGetSize(req->uids);
  if (selection) {
    if (selection->throughTs != req->throughTs || selection->hasFromTs != req->hasFromTs ||
        (req->hasFromTs && selection->fromTs != req->fromTs) ||
        (req->firstVer != selection->previous && (selection->complete || req->firstVer != selection->next)) ||
        (n && (req->firstVer != selection->first || n != taosArrayGetSize(selection->uids) ||
               memcmp(TARRAY_DATA(req->uids), TARRAY_DATA(selection->uids), n * sizeof(int64_t)))))
      TAOS_CHECK_EXIT(TSDB_CODE_STREAM_EXEC_CANCELLED);
  } else {
    if (!n) TAOS_CHECK_EXIT(TSDB_CODE_STREAM_EXEC_CANCELLED);
    for (size_t i = 0; i < n; ++i) {
      STimeAlignRoundSource key = {.uid = *(const int64_t*)taosArrayGet(req->uids, i)};
      if (!taosArraySearch(round->sources, &key, compareTimeAlignRoundSources, TD_EQ))
        TAOS_CHECK_EXIT(TSDB_CODE_STREAM_NO_CONTEXT);
    }
    if (req->selectionId) {
      if (!round->rangeSelections) {
        round->rangeSelections = tSimpleHashInit(4, taosGetDefaultHashFunction(TSDB_DATA_TYPE_UBIGINT));
        TSDB_CHECK_NULL(round->rangeSelections, code, lino, _exit, terrno);
        tSimpleHashSetFreeFp(round->rangeSelections, freeTimeAlignRangeSelection);
      }
      STimeAlignRangeSelection frozen = {.throughTs = req->throughTs,
                                         .fromTs = req->fromTs,
                                         .hasFromTs = req->hasFromTs,
                                         .first = req->firstVer,
                                         .next = req->firstVer,
                                         .previous = -1};
      TAOS_CHECK_EXIT(
          tSimpleHashPut(round->rangeSelections, &req->selectionId, sizeof(req->selectionId), &frozen, sizeof(frozen)));
      selection = tSimpleHashGet(round->rangeSelections, &req->selectionId, sizeof(req->selectionId));
      selection->uids = taosArrayDup(req->uids, NULL);
      if (!selection->uids) {
        code = terrno;
        TAOS_UNUSED(tSimpleHashRemove(round->rangeSelections, &req->selectionId, sizeof(req->selectionId)));
        goto _exit;
      }
    }
  }
  SSTriggerTimeAlignWalRangeRequest page = *req;
  if (selection) page.uids = selection->uids;
  STimeWindow physical = physicalTimeAlignWindow(
      (STimeWindow){req->hasFromTs ? req->fromTs : INT64_MIN, req->throughTs}, timeAlignClock(vnode, reader));
  page.fromTs = physical.skey;
  page.throughTs = physical.ekey;
  bool checkDeletes = reader->deleteReCalc;
  taosWUnLockLatch(&reader->timeAlignScanLock);
  code = readTimeAlignWalRange(vnode, round, checkDeletes, &page, &rsp);
  taosWLockLatch(&reader->timeAlignScanLock);
  if (taosHashGet(reader->pTimeAlignRounds, &req->roundId, sizeof(req->roundId)) != round ||
      !timeAlignRoundValid(round))
    TAOS_CHECK_EXIT(TSDB_CODE_STREAM_EXEC_CANCELLED);
  TAOS_CHECK_EXIT(code);
  if (selection && req->firstVer == selection->next) {
    selection->previous = req->firstVer;
    selection->next = rsp.nextVer;
    selection->complete = rsp.changed || rsp.nextVer > round->maxVer;
  }
  len = tSerializeSTriggerTimeAlignWalRangeRsp(NULL, 0, &rsp);
  if (len < 0) TAOS_CHECK_EXIT(len);
  buf = rpcMallocCont(len);
  TSDB_CHECK_NULL(buf, code, lino, _exit, terrno);
  if (tSerializeSTriggerTimeAlignWalRangeRsp(buf, len, &rsp) != len) TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
_exit:
  taosHashRelease(reader->pTimeAlignRounds, round);
  taosWUnLockLatch(&reader->timeAlignScanLock);
  if (code) {
    rpcFreeCont(buf);
    buf = NULL;
    len = 0;
  }
  sendTriggerPullRsp(msg, reader, buf, len, code, stats);
  return code;
}

static int32_t captureTimeAlignSources(SStreamTriggerReaderInfo* reader, STimeAlignReaderRound* round) {
  int32_t code = 0, lino = 0, iter = 0;
  taosRLockLatch(&reader->lock);
  if (!reader->timeAlignConsumer || !atomic_load_8(&reader->vTableReady)) TAOS_CHECK_EXIT(TSDB_CODE_STREAM_NO_CONTEXT);
  int32_t count = tSimpleHashGetSize(reader->uidHashTrigger);
  round->sources = taosArrayInit(count, sizeof(STimeAlignRoundSource));
  TSDB_CHECK_NULL(round->sources, code, lino, _exit, terrno);
  SSHashObj** slots = NULL;
  while ((slots = tSimpleHashIterate(reader->uidHashTrigger, slots, &iter)) != NULL) {
    size_t         keyLen = 0;
    const int64_t* id = tSimpleHashGetKey(slots, &keyLen);
    if (keyLen != sizeof(int64_t) * 2 || !*slots) TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
    STimeAlignRoundSource* source = taosArrayReserve(round->sources, 1);
    TSDB_CHECK_NULL(source, code, lino, _exit, terrno);
    source->suid = id[0];
    source->uid = id[1];
    source->columns = taosArrayInit(tSimpleHashGetSize(*slots), sizeof(STimeAlignRoundColumn));
    TSDB_CHECK_NULL(source->columns, code, lino, _exit, terrno);
    int32_t   colIter = 0;
    col_id_t* col = NULL;
    while ((col = tSimpleHashIterate(*slots, col, &colIter)) != NULL) {
      size_t         slotSize = 0;
      const int16_t* slot = tSimpleHashGetKey(col, &slotSize);
      if (slotSize != sizeof(*slot)) TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
      STimeAlignRoundColumn binding = {.cid = *col, .slot = *slot};
      TSDB_CHECK_NULL(taosArrayPush(source->columns, &binding), code, lino, _exit, terrno);
    }
    taosArraySort(source->columns, sortCid);
  }
  taosArraySort(round->sources, compareTimeAlignRoundSources);
_exit:
  taosRUnLockLatch(&reader->lock);
  return code;
}

static int32_t collectTimeAlignBoundaryTs(SVnode* vnode, SStreamTriggerReaderInfo* reader, STimeAlignReaderRound* round,
                                          STimeWindow window, int8_t order, SArray** result) {
  int32_t                code = 0, lino = 0;
  SSDataBlock*           block = NULL;
  size_t                 count = taosArrayGetSize(round->sources);
  STimeAlignClock        clock = timeAlignClock(vnode, reader);
  STimeWindow            physical = physicalTimeAlignWindow(window, clock);
  SStreamOptions         options = {.ver = round->maxVer, .order = order, .twindows = physical};
  SStreamReaderTaskInner task = {.options = &options, .storageApi = &reader->storageApi};

  *result = taosArrayInit(count, sizeof(STsInfo));
  TSDB_CHECK_NULL(*result, code, lino, _exit, terrno);
  if (round->maxVer < 0 || window.skey > window.ekey || physical.skey > physical.ekey || count == 0) goto _exit;
  TAOS_CHECK_EXIT(createDataBlockTsUid(&block, 1));
  for (size_t i = 0; i < count; ++i) {
    if (atomic_load_32(&round->released)) TAOS_CHECK_EXIT(TSDB_CODE_STREAM_EXEC_CANCELLED);
    const STimeAlignRoundSource* source = taosArrayGet(round->sources, i);
    STableKeyInfo                table = {.uid = source->uid};
    options.suid = source->suid;
    blockDataCleanup(block);
    TAOS_CHECK_EXIT(getAllTs(reader->pTask, vnode, block, &task, &table, 1));
    if (block->info.rows) {
      const SColumnInfoData* ts = taosArrayGet(block->pDataBlock, 0);
      STsInfo info = {.gId = source->uid, .ts = alignedTick(*(const TSKEY*)colDataGetData(ts, 0), clock)};
      TSDB_CHECK_NULL(taosArrayPush(*result, &info), code, lino, _exit, terrno);
    }
  }
_exit:
  blockDataDestroy(block);
  return code;
}

// Keep the round alive while the ordinary table iterators run without the scan lock.
static int32_t readTimeAlignBoundary(SVnode* vnode, SStreamTriggerReaderInfo* reader, STimeAlignReaderRound* round,
                                     STimeWindow window, int8_t order, SArray** result) {
  uint64_t id = round->roundId;
  if (!taosHashAcquire(reader->pTimeAlignRounds, &id, sizeof(id))) return TSDB_CODE_STREAM_EXEC_CANCELLED;
  taosWUnLockLatch(&reader->timeAlignScanLock);
  int32_t code = collectTimeAlignBoundaryTs(vnode, reader, round, window, order, result);
  taosWLockLatch(&reader->timeAlignScanLock);
  if (order == TSDB_ORDER_DESC) round->readingLastTs = false;
  if (taosHashGet(reader->pTimeAlignRounds, &id, sizeof(id)) != round || !timeAlignRoundSourcesValid(round))
    code = TSDB_CODE_STREAM_EXEC_CANCELLED;
  taosHashRelease(reader->pTimeAlignRounds, round);
  return code;
}

static int32_t readTimeAlignMetaPage(SVnode* vnode, SStreamTriggerReaderInfo* reader, STimeAlignReaderRound* round,
                                     SSTriggerTsdbMetaRequest* req) {
  STimeAlignMetaScan* scan = &round->meta;
  bool                opening = req->base.type == STRIGGER_PULL_TSDB_META;
  if (atomic_load_32(&round->released)) return TSDB_CODE_STREAM_EXEC_CANCELLED;
  if (req->requestId < scan->requestId) return TSDB_CODE_STREAM_EXEC_CANCELLED;
  if (opening &&
      (req->gid || req->order != TSDB_ORDER_ASC || req->startTime > req->endTime || req->ver != round->maxVer))
    return TSDB_CODE_INVALID_MSG;
  if (req->requestId == scan->requestId || !opening) {
    if ((req->uids == NULL) != (scan->uids == NULL) ||
        taosArrayGetSize(req->uids) != taosArrayGetSize(scan->uids) ||
        (taosArrayGetSize(req->uids) > 0 &&
         memcmp(TARRAY_DATA(req->uids), TARRAY_DATA(scan->uids), taosArrayGetSize(req->uids) * sizeof(int64_t)))) {
      return TSDB_CODE_INVALID_MSG;
    }
  }
  if (req->requestId == scan->requestId) {
    if (req->base.type != scan->type ||
        (opening && (req->startTime != scan->window.skey || req->endTime != scan->window.ekey)))
      return TSDB_CODE_INVALID_MSG;
    return scan->error;
  }
  if (opening) {
    SArray* selected = req->uids != NULL ? taosArrayDup(req->uids, NULL) : NULL;
    if (req->uids != NULL && selected == NULL) return terrno;
    taosArrayDestroy(scan->uids);
    scan->uids = selected;
    releaseStreamTask(&scan->cursor);
    scan->cursor = NULL;
    scan->sourceIndex = 0;
    scan->window = (STimeWindow){req->startTime, req->endTime};
  } else if (!scan->requestId || scan->error) {
    return TSDB_CODE_STREAM_NO_CONTEXT;
  }
  scan->requestId = req->requestId;
  scan->type = req->base.type;
  int32_t                  code = 0, lino = 0;
  col_id_t                 tsId = PRIMARYKEY_TIMESTAMP_COL_ID;
  SSTriggerTsdbDataRequest raw = {.skey = TMAX(scan->window.skey, round->window.skey),
                                  .ekey = TMIN(scan->window.ekey, round->window.ekey),
                                  .order = TSDB_ORDER_ASC,
                                  .ver = round->maxVer};
  if (!scan->page) TAOS_CHECK_EXIT(createBlockForTsdbMeta(&scan->page, true, false, false));
  blockDataCleanup(scan->page);
  if (round->maxVer < 0 || raw.skey > raw.ekey) goto _exit;
  STimeAlignClock clock = timeAlignClock(vnode, reader);
  size_t sourceCount = taosArrayGetSize(scan->uids != NULL ? scan->uids : round->sources);
  while (scan->page->info.rows < STREAM_RETURN_ROWS_NUM && scan->sourceIndex < sourceCount) {
    if (atomic_load_32(&round->released)) TAOS_CHECK_EXIT(TSDB_CODE_STREAM_EXEC_CANCELLED);
    STimeAlignRoundSource* source = NULL;
    if (scan->uids != NULL) {
      STimeAlignRoundSource key = {.uid = *(int64_t*)taosArrayGet(scan->uids, scan->sourceIndex)};
      source = taosArraySearch(round->sources, &key, compareTimeAlignRoundSources, TD_EQ);
    } else {
      source = taosArrayGet(round->sources, scan->sourceIndex);
    }
    if (source == NULL) {
      ++scan->sourceIndex;
      continue;
    }
    if (!scan->cursor) {
      if (!raw.cids) {
        raw.cids = taosArrayInit(1, sizeof(tsId));
        TSDB_CHECK_NULL(raw.cids, code, lino, _exit, terrno);
        TSDB_CHECK_NULL(taosArrayPush(raw.cids, &tsId), code, lino, _exit, terrno);
      }
      raw.suid = source->suid;
      raw.uid = source->uid;
      TAOS_CHECK_EXIT(openRawTableScan(vnode, reader, &raw, clock, true,
                                      &scan->cursor));
    }
    bool more = false;
    TAOS_CHECK_EXIT(reader->storageApi.tsdReader.tsdNextDataBlock(scan->cursor->pReader, &more));
    if (!more) {
      releaseStreamTask(&scan->cursor);
      scan->cursor = NULL;
      ++scan->sourceIndex;
      continue;
    }
    SSDataBlock* block = NULL;
    TAOS_CHECK_EXIT(getTableData(scan->cursor, &block));
    if (!block || !block->info.rows) TAOS_CHECK_EXIT(TSDB_CODE_INTERNAL_ERROR);
    const SColumnInfoData* ts = taosArrayGet(block->pDataBlock, 0);
    SSDataBlock            meta = {0};
    meta.info.id.uid = source->uid;
    meta.info.rows = block->info.rows;
    meta.info.window.skey = alignedTick(*(const TSKEY*)colDataGetData(ts, 0), clock);
    meta.info.window.ekey = alignedTick(*(const TSKEY*)colDataGetData(ts, meta.info.rows - 1), clock);
    TAOS_CHECK_EXIT(appendTsdbMetaRow(reader, scan->page, &meta, 0, 0, TD_VID(vnode)));
  }
_exit:
  if (code && scan->cursor) {
    releaseStreamTask(&scan->cursor);
    scan->cursor = NULL;
  }
  taosArrayDestroy(raw.cids);
  scan->error = code;
  return code;
}

static int32_t vnodeProcessTimeAlignHistoryIndex(SVnode* vnode, SRpcMsg* msg, SSTriggerPullRequestUnion* req,
                                                 SStreamTriggerReaderInfo* reader, SStreamReaderResponseStats* stats) {
  int32_t           code = 0, lino = 0;
  void*             buf = NULL;
  size_t            size = 0;
  SStreamTsResponse ts = {0};
  STimeAlignReaderRound* metaRound = NULL;
  bool              first = req->base.type == STRIGGER_PULL_FIRST_TS;
  uint64_t          id = first ? req->firstTsReq.roundId : req->tsdbMetaReq.roundId;
  taosWLockLatch(&reader->timeAlignScanLock);
  STimeAlignReaderRound* round = taosHashGet(reader->pTimeAlignRounds, &id, sizeof(id));
  if (!reader->timeAlignConsumer || !round || round->sessionId != req->base.sessionId || !timeAlignRoundValid(round))
    TAOS_CHECK_EXIT(TSDB_CODE_STREAM_EXEC_CANCELLED);
  if (first) {
    if (req->firstTsReq.ver != round->maxVer || req->firstTsReq.gid) TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
    STimeWindow window = {TMAX(req->firstTsReq.startTime, round->window.skey), round->window.ekey};
    ts.ver = round->maxVer;
    TAOS_CHECK_EXIT(readTimeAlignBoundary(vnode, reader, round, window, TSDB_ORDER_ASC, &ts.tsInfo));
    TAOS_CHECK_EXIT(buildTsRsp(&ts, &buf, &size));
  } else {
    // Requests sharing this metadata cursor serialize while other rounds continue.
    metaRound = taosHashAcquire(reader->pTimeAlignRounds, &id, sizeof(id));
    if (!metaRound) TAOS_CHECK_EXIT(TSDB_CODE_STREAM_EXEC_CANCELLED);
    taosWUnLockLatch(&reader->timeAlignScanLock);
    taosWWaitLockLatch(&metaRound->meta.lock);
    code = readTimeAlignMetaPage(vnode, reader, metaRound, &req->tsdbMetaReq);
    if (!code) code = buildRsp(metaRound->meta.page, &buf, &size);
    taosWUnLockLatch(&metaRound->meta.lock);
    taosWLockLatch(&reader->timeAlignScanLock);
  }
  if (!timeAlignRoundValid(round)) {
    rpcFreeCont(buf);
    buf = NULL;
    size = 0;
    code = TSDB_CODE_STREAM_EXEC_CANCELLED;
  }
_exit:
  taosHashRelease(reader->pTimeAlignRounds, metaRound);
  taosWUnLockLatch(&reader->timeAlignScanLock);
  taosArrayDestroy(ts.tsInfo);
  sendTriggerPullRsp(msg, reader, buf, size, code, stats);
  return code;
}

static int32_t vnodeProcessTimeAlignRound(SVnode* vnode, SRpcMsg* msg, SSTriggerTimeAlignRoundRequest* req,
                                          SStreamTriggerReaderInfo* reader, SStreamReaderResponseStats* stats) {
  int32_t               code = 0, lino = 0;
  void*                 buf = NULL;
  size_t                size = 0;
  STimeAlignReaderRound candidate = {.sessionId = req->base.sessionId, .roundId = req->roundId, .window = req->window};
  candidate.resumeWal = req->resumeWal;
  taosWLockLatch(&reader->timeAlignScanLock);
  if (!reader->timeAlignConsumer || !req->roundId ||
      (req->base.sessionId != STREAM_TRIGGER_REALTIME_SESSIONID &&
       req->base.sessionId != STREAM_TRIGGER_HISTORY_SESSIONID))
    TAOS_CHECK_EXIT(TSDB_CODE_STREAM_NO_CONTEXT);
  uint64_t*              watermark = &reader->timeAlignRoundWatermark[req->base.sessionId - 1];
  STimeAlignReaderRound* round = taosHashGet(reader->pTimeAlignRounds, &req->roundId, sizeof(req->roundId));
  if (round && round->sessionId != req->base.sessionId) TAOS_CHECK_EXIT(TSDB_CODE_STREAM_NO_CONTEXT);
  if (req->base.type == STRIGGER_PULL_TIME_ALIGN_RELEASE) {
    *watermark = TMAX(*watermark, req->roundId);
    if (round) {
      atomic_store_32(&round->released, 1);
      STimeAlignScan* scan = NULL;
      while ((scan = taosHashIterate(reader->pTimeAlignScans, scan)) != NULL) {
        if (scan->roundId == req->roundId) {
          uint64_t id = *(uint64_t*)taosHashGetKey(scan, NULL);
          TAOS_UNUSED(taosHashRemove(reader->pTimeAlignScans, &id, sizeof(id)));
        }
      }
      TAOS_CHECK_EXIT(taosHashRemove(reader->pTimeAlignRounds, &req->roundId, sizeof(req->roundId)));
    }
    goto _exit;
  }
  if (req->base.type == STRIGGER_PULL_TIME_ALIGN_VALIDATE) {
    if (!round || !timeAlignRoundValid(round)) TAOS_CHECK_EXIT(TSDB_CODE_STREAM_EXEC_CANCELLED);
    goto _exit;
  }
  if (!round) {
    if (req->roundId <= *watermark) TAOS_CHECK_EXIT(TSDB_CODE_STREAM_EXEC_CANCELLED);
    if (!reader->pTimeAlignRounds) {
      reader->pTimeAlignRounds =
          taosHashInit(4, taosGetDefaultHashFunction(TSDB_DATA_TYPE_UBIGINT), false, HASH_NO_LOCK);
      TSDB_CHECK_NULL(reader->pTimeAlignRounds, code, lino, _exit, terrno);
      taosHashSetFreeFp(reader->pTimeAlignRounds, freeTimeAlignRound);
    }
    if (!reader->timeAlignSourceId) reader->timeAlignSourceId = tGenIdPI64();
    candidate.sourceId = reader->timeAlignSourceId;
    candidate.maxVer = atomic_load_64(&vnode->state.applied);
    TAOS_CHECK_EXIT(captureTimeAlignSources(reader, &candidate));
    if (candidate.maxVer < -1 || candidate.maxVer == INT64_MAX) TAOS_CHECK_EXIT(TSDB_CODE_INVALID_PARA);
    TAOS_CHECK_EXIT(
        taosHashPut(reader->pTimeAlignRounds, &req->roundId, sizeof(req->roundId), &candidate, sizeof(candidate)));
    *watermark = req->roundId;
    candidate.sources = NULL;
    round = taosHashGet(reader->pTimeAlignRounds, &req->roundId, sizeof(req->roundId));
  }
  if (req->window.skey != round->window.skey || req->window.ekey != round->window.ekey ||
      req->resumeWal != round->resumeWal)
    TAOS_CHECK_EXIT(TSDB_CODE_INVALID_PARA);
  if (!timeAlignRoundSourcesValid(round)) TAOS_CHECK_EXIT(TSDB_CODE_STREAM_EXEC_CANCELLED);
  if (timeAlignNeedsLastTs(round)) {
    if (round->readingLastTs) TAOS_CHECK_EXIT(TSDB_CODE_NEED_RETRY);
    round->readingLastTs = true;
    SArray* last = NULL;
    code = readTimeAlignBoundary(vnode, reader, round, round->window, TSDB_ORDER_DESC, &last);
    if (code) {
      taosArrayDestroy(last);
      goto _exit;
    }
    round->lastTs = last;
  }
  SStreamTsResponse rsp = {.ver = round->maxVer + 1, .tsInfo = round->lastTs, .sourceId = round->sourceId};
  TAOS_CHECK_EXIT(buildTsRsp(&rsp, &buf, &size));
_exit:
  freeTimeAlignRound(&candidate);
  taosWUnLockLatch(&reader->timeAlignScanLock);
  sendTriggerPullRsp(msg, reader, buf, size, code, stats);
  return code;
}

static int32_t openTimeAlignScan(SStreamTriggerReaderInfo* reader, SSTriggerTimeAlignDataRequest* req,
                                 STimeAlignScan** result) {
  if (!req->uid || req->ver < 0 || req->skey > req->ekey || !taosArrayGetSize(req->cids) ||
      (req->order != TSDB_ORDER_ASC && req->order != TSDB_ORDER_DESC))
    return TSDB_CODE_INVALID_PARA;
  STimeAlignReaderRound* round = taosHashGet(reader->pTimeAlignRounds, &req->roundId, sizeof(req->roundId));
  int64_t                ownerSession = req->roundSessionId ? req->roundSessionId : req->base.sessionId;
  if (!reader->timeAlignConsumer || !round || round->sessionId != ownerSession) return TSDB_CODE_STREAM_NO_CONTEXT;
  STimeAlignRoundSource  key = {.uid = req->uid};
  STimeAlignRoundSource* source = taosArraySearch(round->sources, &key, compareTimeAlignRoundSources, TD_EQ);
  if (!source || source->suid != req->suid) return TSDB_CODE_STREAM_NO_CONTEXT;
  if (round->maxVer != req->ver || req->skey < round->window.skey || req->ekey > round->window.ekey)
    return TSDB_CODE_INVALID_PARA;
  for (size_t i = 0; i < taosArrayGetSize(req->cids); ++i) {
    col_id_t* cid = taosArrayGet(req->cids, i);
    if (*cid != PRIMARYKEY_TIMESTAMP_COL_ID && !taosArraySearch(source->columns, cid, sortCid, TD_EQ))
      return TSDB_CODE_STREAM_NO_CONTEXT;
  }
  if (!reader->pTimeAlignScans) {
    reader->pTimeAlignScans = taosHashInit(4, taosGetDefaultHashFunction(TSDB_DATA_TYPE_UBIGINT), false, HASH_NO_LOCK);
    if (!reader->pTimeAlignScans) return terrno;
    taosHashSetFreeFp(reader->pTimeAlignScans, freeTimeAlignScan);
  }
  STimeAlignScan scan = {.roundId = req->roundId,
                         .params = {.base = req->base,
                                    .suid = req->suid,
                                    .uid = req->uid,
                                    .skey = req->skey,
                                    .ekey = req->ekey,
                                    .order = req->order,
                                    .ver = req->ver}};
  scan.params.cids = taosArrayDup(req->cids, NULL);
  if (!scan.params.cids) return terrno;
  int32_t code = taosHashPut(reader->pTimeAlignScans, &req->scanId, sizeof(req->scanId), &scan, sizeof(scan));
  if (code) {
    freeTimeAlignScan(&scan);
    return code;
  }
  *result = taosHashGet(reader->pTimeAlignScans, &req->scanId, sizeof(req->scanId));
  return 0;
}

static int32_t vnodeProcessStreamTimeAlignDataReq(SVnode* vnode, SRpcMsg* msg, SSTriggerPullRequestUnion* request,
                                                  SStreamTriggerReaderInfo* reader, SStreamReaderResponseStats* stats) {
  SSTriggerTimeAlignDataRequest* req = &request->timeAlignDataReq;
  ESTriggerPullType              type = req->base.type;
  int32_t                        code = 0, lino = 0, size = 0;
  void*                          buf = NULL;
  SSDataBlock*                   block = NULL;
  taosWLockLatch(&reader->timeAlignScanLock);
  STimeAlignScan*        scan = taosHashGet(reader->pTimeAlignScans, &req->scanId, sizeof(req->scanId));
  STimeAlignReaderRound* round = NULL;
  bool                   openFailed = false;
  if (scan && (scan->roundId != req->roundId || scan->params.base.sessionId != req->base.sessionId))
    TAOS_CHECK_EXIT(TSDB_CODE_STREAM_NO_CONTEXT);
  if (type == STRIGGER_PULL_TIME_ALIGN_DATA_CLOSE) {
    if (scan) TAOS_CHECK_EXIT(taosHashRemove(reader->pTimeAlignScans, &req->scanId, sizeof(req->scanId)));
    goto _exit;
  }
  if (type == STRIGGER_PULL_TIME_ALIGN_DATA) {
    if (req->batchId || (scan && !sameTimeAlignOpen(&scan->params, req))) TAOS_CHECK_EXIT(TSDB_CODE_INVALID_PARA);
    if (!scan) TAOS_CHECK_EXIT(openTimeAlignScan(reader, req, &scan));
  } else if (!scan) {
    TAOS_CHECK_EXIT(TSDB_CODE_STREAM_NO_CONTEXT);
  }
  round = taosHashAcquire(reader->pTimeAlignRounds, &req->roundId, sizeof(req->roundId));
  if (!round) TAOS_CHECK_EXIT(TSDB_CODE_STREAM_EXEC_CANCELLED);
  scan = taosHashAcquire(reader->pTimeAlignScans, &req->scanId, sizeof(req->scanId));
  taosWUnLockLatch(&reader->timeAlignScanLock);
  taosWWaitLockLatch(&scan->pageLock);
  // Only this cursor's pulls serialize on its storage reader and cached block.
  if (atomic_load_32(&round->released)) TAOS_CHECK_EXIT(TSDB_CODE_STREAM_EXEC_CANCELLED);
  if (scan->readError) TAOS_CHECK_EXIT(TSDB_CODE_STREAM_EXEC_CANCELLED);
  STimeAlignClock clock = timeAlignClock(vnode, reader);
  bool advance = !scan->cursor && !scan->done;
  if (advance) {
    if (type != STRIGGER_PULL_TIME_ALIGN_DATA) TAOS_CHECK_EXIT(TSDB_CODE_STREAM_NO_CONTEXT);
    code = openRawTableScan(vnode, reader, &scan->params, clock, true,
                            &scan->cursor);
    openFailed = code != 0;
    TAOS_CHECK_EXIT(code);
  } else if (req->batchId != scan->batchId) {
    if (type == STRIGGER_PULL_TIME_ALIGN_DATA || scan->done || scan->batchId == UINT64_MAX ||
        req->batchId != scan->batchId + 1)
      TAOS_CHECK_EXIT(TSDB_CODE_INVALID_PARA);
    advance = true;
  }
  if (advance) {
    scan->readError = readRawTableBatch(scan->cursor, &scan->done, false);
    if (!scan->readError) {
      scan->readError = alignTimeAlignRows(scan->cursor->pResBlockDst, clock);
    }
    if (scan->done || scan->readError) {
      if (!scan->readError) {
        scan->lastBlock = scan->cursor->pResBlockDst;
        scan->cursor->pResBlockDst = NULL;
      }
      releaseStreamTask(&scan->cursor);
      scan->cursor = NULL;
    }
    TAOS_CHECK_EXIT(scan->readError);
    scan->batchId = req->batchId;
  }
  block = scan->done ? scan->lastBlock : scan->cursor->pResBlockDst;
  SSTriggerTimeAlignDataRsp rsp = {
      .scanId = req->scanId, .batchId = req->batchId, .done = scan->done, .pBlock = block->info.rows ? block : NULL};
  size = tSerializeSTriggerTimeAlignDataRsp(NULL, 0, &rsp);
  if (size < 0) TAOS_CHECK_EXIT(size);
  buf = rpcMallocCont(size);
  TSDB_CHECK_NULL(buf, code, lino, _exit, terrno);
  int32_t encoded = tSerializeSTriggerTimeAlignDataRsp(buf, size, &rsp);
  if (encoded < 0) TAOS_CHECK_EXIT(encoded);
_exit:
  if (round) {
    taosWLockLatch(&reader->timeAlignScanLock);
    if (taosHashGet(reader->pTimeAlignScans, &req->scanId, sizeof(req->scanId)) != scan ||
        taosHashGet(reader->pTimeAlignRounds, &req->roundId, sizeof(req->roundId)) != round ||
        !timeAlignRoundValid(round)) {
      code = TSDB_CODE_STREAM_EXEC_CANCELLED;
    } else if (openFailed) {
      TAOS_UNUSED(taosHashRemove(reader->pTimeAlignScans, &req->scanId, sizeof(req->scanId)));
    } else if (!code) {
      addReaderResponseBlock(stats, block);
    }
    taosWUnLockLatch(&scan->pageLock);
    taosHashRelease(reader->pTimeAlignScans, scan);
    taosHashRelease(reader->pTimeAlignRounds, round);
  }
  taosWUnLockLatch(&reader->timeAlignScanLock);
  if (code) {
    rpcFreeCont(buf);
    buf = NULL;
    size = 0;
  }
  sendTriggerPullRsp(msg, reader, buf, size, code, stats);
  return code;
}

static void releaseWalMetaGroupInfos(SStreamTriggerReaderInfo* pReader, SArray* pHandles) {
  int32_t size = taosArrayGetSize(pHandles);
  for (int32_t i = 0; i < size; ++i) {
    SArray** ppGroup = *(SArray***)taosArrayGet(pHandles, i);
    taosHashRelease(pReader->groupIdMap, ppGroup);
  }
  taosArrayDestroy(pHandles);
}

static void resetPendingGroupColRefresh(SStreamTriggerReaderInfo* pReader) {
  taosArrayDestroy(pReader->pendingGroupColRefresh);
  pReader->pendingGroupColRefresh = NULL;
  closeBulkGroupColRefresh(pReader);
  pReader->groupColRefreshRestart = false;
}

static int32_t ensurePendingGroupColRefresh(SStreamTriggerReaderInfo* pReader) {
  if (pReader->pendingGroupColRefresh != NULL) {
    return TSDB_CODE_SUCCESS;
  }
  pReader->pendingGroupColRefresh = taosArrayInit(8, sizeof(int64_t));
  return pReader->pendingGroupColRefresh == NULL ? terrno : TSDB_CODE_SUCCESS;
}

static int32_t appendWalMetaGroupColInfo(SStreamTriggerReaderInfo* pReader, int64_t gid, SHashObj* seenGids,
                                         SArray** ppGroupInfos, SArray** ppHandles, bool includeEmptyGroup) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  void*   pTask = pReader->pTask;

  if (taosHashGet(seenGids, &gid, sizeof(gid)) != NULL) {
    return TSDB_CODE_SUCCESS;
  }
  uint8_t seen = 1;
  STREAM_CHECK_RET_GOTO(taosHashPut(seenGids, &gid, sizeof(gid), &seen, sizeof(seen)));

  SArray** ppGroup = taosHashAcquire(pReader->groupIdMap, &gid, sizeof(gid));
  if (ppGroup == NULL) {
    if (includeEmptyGroup) {
      SStreamGroupInfoWithId info = {.gid = gid};
      STREAM_CHECK_CONDITION_GOTO(taosArrayPush(*ppGroupInfos, &info) == NULL, terrno);
    }
    ST_TASK_DLOG("skip group col values for missing gid:%" PRId64, gid);
    goto end;
  }
  if (taosArrayPush(*ppHandles, &ppGroup) == NULL) {
    taosHashRelease(pReader->groupIdMap, ppGroup);
    STREAM_CHECK_RET_GOTO(terrno);
  }
  SStreamGroupInfoWithId info = {.gid = gid, .gInfo = *ppGroup};
  STREAM_CHECK_CONDITION_GOTO(taosArrayPush(*ppGroupInfos, &info) == NULL, terrno);

end:
  return code;
}

static int32_t appendWalMetaGroupColInfos(SStreamTriggerReaderInfo* pReader, SSDataBlock* pMetaBlock,
                                          SArray** ppGroupInfos, SArray** ppHandles, int32_t* pPendingConsumed,
                                          bool includeEmptyGroups) {
  int32_t   code = TSDB_CODE_SUCCESS;
  int32_t   lino = 0;
  void*     pTask = pReader->pTask;
  SArray*   pending = pReader->pendingGroupColRefresh;
  SHashObj* seenGids = NULL;
  int32_t   pendingSize = taosArrayGetSize(pending);
  int32_t   metaRows = pMetaBlock == NULL ? 0 : blockDataGetNumOfRows(pMetaBlock);

  *pPendingConsumed = 0;
  if (pendingSize == 0 && metaRows == 0) {
    return TSDB_CODE_SUCCESS;
  }
  if (pReader->groupIdMap == NULL && !includeEmptyGroups) {
    *pPendingConsumed = pendingSize;
    return TSDB_CODE_SUCCESS;
  }

  int32_t candidateCount = TMIN(pendingSize, STREAM_RETURN_ROWS_NUM);
  candidateCount += TMIN(metaRows, STREAM_RETURN_ROWS_NUM - candidateCount);
  *ppGroupInfos = taosArrayInit(candidateCount, sizeof(SStreamGroupInfoWithId));
  STREAM_CHECK_NULL_GOTO(*ppGroupInfos, terrno);
  *ppHandles = taosArrayInit(candidateCount, POINTER_BYTES);
  STREAM_CHECK_NULL_GOTO(*ppHandles, terrno);
  seenGids = taosHashInit(candidateCount, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT), false, HASH_NO_LOCK);
  STREAM_CHECK_NULL_GOTO(seenGids, terrno);

  for (int32_t i = 0; i < pendingSize; ++i) {
    if (taosArrayGetSize(*ppGroupInfos) >= STREAM_RETURN_ROWS_NUM) {
      break;
    }
    int64_t* pGid = taosArrayGet(pending, i);
    *pPendingConsumed = i + 1;
    if (pGid == NULL) {
      continue;
    }
    STREAM_CHECK_RET_GOTO(appendWalMetaGroupColInfo(pReader, *pGid, seenGids, ppGroupInfos, ppHandles,
                                                   includeEmptyGroups));
  }

  if (pMetaBlock != NULL && taosArrayGetSize(*ppGroupInfos) < STREAM_RETURN_ROWS_NUM) {
    SColumnInfoData* pGidCol = taosArrayGet(pMetaBlock->pDataBlock, STREAM_WAL_META_GID_COL);
    STREAM_CHECK_CONDITION_GOTO(metaRows > 0 && pGidCol == NULL, terrno);
    int64_t* pGids = pGidCol == NULL ? NULL : (int64_t*)pGidCol->pData;
    for (int32_t i = 0; i < metaRows && taosArrayGetSize(*ppGroupInfos) < STREAM_RETURN_ROWS_NUM; ++i) {
      STREAM_CHECK_RET_GOTO(appendWalMetaGroupColInfo(pReader, pGids[i], seenGids, ppGroupInfos, ppHandles, false));
    }
  }

end:
  taosHashCleanup(seenGids);
  return code;
}

static int32_t validateStateHistoryMembers(SVnode* pVnode, SStreamTriggerReaderInfo* pReader,
                                          int64_t version, const SArray* groups, int64_t sessionId) {
  if (version == 0) return TSDB_CODE_SUCCESS;
  if (pReader->isVtableStream) return TSDB_CODE_INVALID_MSG;
  int32_t code = TSDB_CODE_SUCCESS;
  taosWLockLatch(&pReader->stateHistoryTagLock);
  int64_t stamp[4] = {version, atomic_load_64(&pVnode->pMeta->tableEntryGen),
                      metaGetVtableGen(pVnode->pMeta), pReader->tableList.version};
  if (taosArrayGetSize(groups) == 0) {
    if (pReader->stateHistoryGroupsSession != sessionId || pReader->stateHistoryGroupsStamp[0] != version ||
        pReader->pStateHistoryGroups == NULL) {
      code = TSDB_CODE_STREAM_NO_CONTEXT;
      goto end;
    }
    if (memcmp(stamp, pReader->stateHistoryGroupsStamp, sizeof(stamp)) == 0) goto end;
    groups = pReader->pStateHistoryGroups;
  }
  if (pReader->pStateHistoryValidation == NULL) {
    pReader->pStateHistoryValidation =
        taosHashInit(8, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT), true, HASH_NO_LOCK);
    if (pReader->pStateHistoryValidation == NULL) {
      taosWUnLockLatch(&pReader->stateHistoryTagLock);
      return terrno;
    }
  }
  for (int32_t index = 0; index < taosArrayGetSize(groups); ++index) {
    int64_t gid = *(const int64_t*)taosArrayGet(groups, index);
    const int64_t* cached = taosHashGet(pReader->pStateHistoryValidation, &gid, sizeof(gid));
    if (cached != NULL && memcmp(cached, stamp, sizeof(stamp)) == 0) continue;
    STableKeyInfo* tables = NULL;
    int32_t count = 0;
    code = qStreamGetHistoryTableList(pReader, gid, version, &tables, &count);
    if (code == TSDB_CODE_SUCCESS && count == 0) code = TSDB_CODE_WAL_LOG_NOT_EXIST;
    for (int32_t tableIndex = 0; code == TSDB_CODE_SUCCESS && tableIndex < count; ++tableIndex) {
      SMetaReader reader = {0};
      pReader->storageApi.metaReaderFn.initReader(&reader, pVnode, META_READER_LOCK,
                                                 &pReader->storageApi.metaFn, 0);
      code = pReader->storageApi.metaReaderFn.getTableEntryByUid(&reader, tables[tableIndex].uid);
      if (code == TSDB_CODE_SUCCESS) {
        tb_uid_t suid = reader.me.type == TSDB_CHILD_TABLE ? reader.me.ctbEntry.suid : 0;
        code = validateStreamTableMember(reader.pMeta, tables[tableIndex].uid, suid);
      }
      pReader->storageApi.metaReaderFn.clearReader(&reader);
      if (code == TSDB_CODE_PAR_TABLE_NOT_EXIST || code == TSDB_CODE_TDB_TABLE_NOT_EXIST ||
          code == TSDB_CODE_NOT_FOUND) {
        code = TSDB_CODE_WAL_LOG_NOT_EXIST;
      }
    }
    taosMemoryFree(tables);
    if (code != TSDB_CODE_SUCCESS) break;
    if (stamp[1] == atomic_load_64(&pVnode->pMeta->tableEntryGen) &&
        stamp[2] == metaGetVtableGen(pVnode->pMeta) && stamp[3] == pReader->tableList.version) {
      code = taosHashPut(pReader->pStateHistoryValidation, &gid, sizeof(gid), stamp, sizeof(stamp));
      if (code != TSDB_CODE_SUCCESS) break;
    }
  }
  if (code == TSDB_CODE_SUCCESS) {
    if (groups != pReader->pStateHistoryGroups) {
      SArray* saved = taosArrayDup(groups, NULL);
      if (saved == NULL) {
        code = terrno;
        goto end;
      }
      taosArrayDestroy(pReader->pStateHistoryGroups);
      pReader->pStateHistoryGroups = saved;
    }
    pReader->stateHistoryGroupsSession = sessionId;
    memcpy(pReader->stateHistoryGroupsStamp, stamp, sizeof(stamp));
  }
end:
  taosWUnLockLatch(&pReader->stateHistoryTagLock);
  return code;
}

static size_t discardIdleReaderWalMetaAt(SStreamTriggerReaderInfo* reader,
                                         const SSDataBlock* block, int32_t code,
                                         int64_t now) {
  if (reader == NULL || block == NULL || block->info.rows != 0 ||
      code != TSDB_CODE_STREAM_NO_DATA || reader->groupColRefreshCursor != NULL ||
      reader->groupColRefreshRestart ||
      taosArrayGetSize(reader->pendingGroupColRefresh) != 0) {
    if (reader != NULL) reader->idleWalMetaSinceUs = 0;
    return 0;
  }
  int64_t* since = &reader->idleWalMetaSinceUs;
  if (*since < 0) return 0;
  if (*since == 0 || now < *since) *since = now;
  if (now - *since < 60 * MICROSECOND_PER_SECOND) return 0;

  size_t bytes = 0;
  bool   allOk = true;
  size_t columns = taosArrayGetSize(block->pDataBlock);
  for (size_t i = 0; i < columns; ++i) {
    const SColumnInfoData* col = taosArrayGet(block->pDataBlock, i);
    if (col == NULL || col->reassigned || IS_VAR_DATA_TYPE(col->info.type)) continue;
    size_t size = (size_t)block->info.capacity * col->info.bytes;
    size_t discarded = 0;
    if (!stDiscardUnusedBufferPagesEx(col->pData, size, &discarded)) {
      allOk = false;
    }
    bytes += discarded;
  }
  *since = allOk ? -1 : now;
  if (bytes > 0) {
    void* pTask = reader->pTask;
    ST_TASK_ILOG("discarded Reader WAL meta resident bytes, bytes:%zu", bytes);
  }
  return bytes;
}

static void discardIdleReaderWalMeta(SStreamTriggerReaderInfo* reader,
                                     const SSDataBlock* block, int32_t code) {
  (void)discardIdleReaderWalMetaAt(reader, block, code, streamTaskGetMonotonicUs());
}

#ifdef BUILD_TEST
size_t vnodeStreamTestDiscardIdleWalMeta(SStreamTriggerReaderInfo* reader,
                                         const SSDataBlock* block, int32_t code,
                                         int64_t nowUs) {
  return discardIdleReaderWalMetaAt(reader, block, code, nowUs);
}
#endif

static int32_t vnodeProcessStreamWalMetaNewReq(SVnode* pVnode, SRpcMsg* pMsg, SSTriggerPullRequestUnion* req,
                                               SStreamTriggerReaderInfo*   sStreamReaderInfo,
                                               SStreamReaderResponseStats* pRspStats) {
  int32_t      code = 0;
  int32_t      lino = 0;
  void*        buf = NULL;
  size_t       size = 0;
  int64_t      lastVer = 0;
  SSTriggerWalNewRsp     resultRsp = {0};
  SStreamWalArchivePages pages = {0};
  if (req->base.sessionId == STREAM_TRIGGER_REALTIME_SESSIONID && !req->base.timeAlignWalRound &&
      !req->walMetaNewReq.requireAllVersions && req->walMetaNewReq.ctime == INT64_MAX) {
    resultRsp.archivePages = &pages;
  }
  SArray*      pGroupInfoHandles = NULL;
  int32_t            pendingConsumed = 0;
  bool               skipWalScan = false;
  bool               replayed = false;
  bool               withGroupColVals = req->walMetaNewReq.withGroupColVals &&
                                       (!req->walMetaNewReq.requireAllVersions ||
                                        sStreamReaderInfo->tableType != TD_NORMAL_TABLE);
  bool               cacheable = withGroupColVals && req->walMetaNewReq.requestId != 0;
  bool               continuedBulk = false;
  const bool         restartReplayLookup = req->walMetaNewReq.restartReplayLookup;

  void* pTask = sStreamReaderInfo->pTask;
  ST_TASK_DLOG("vgId:%d %s start, request paras lastVer:%" PRId64, TD_VID(pVnode), __func__, req->walMetaNewReq.lastVer);
  if (!restartReplayLookup) {
    STREAM_CHECK_RET_GOTO(validateStateHistoryMembers(pVnode, sStreamReaderInfo, req->walMetaNewReq.historyVersion,
                                                      req->walMetaNewReq.historyGroups, req->base.sessionId));
  }
  code = replayWalMetaRspCache(pMsg, sStreamReaderInfo, &req->base, req->walMetaNewReq.requestId, pRspStats,
                               &replayed);
  if (replayed) {
    return code;
  }
  STREAM_CHECK_RET_GOTO(code);

  if (sStreamReaderInfo->metaBlock == NULL) {
    STREAM_CHECK_RET_GOTO(
        createBlockForWalMetaNew((SSDataBlock**)&sStreamReaderInfo->metaBlock,
                                 isRollupMultiReader(sStreamReaderInfo)));
    STREAM_CHECK_RET_GOTO(blockDataEnsureCapacity(sStreamReaderInfo->metaBlock, STREAM_RETURN_ROWS_NUM));
  }
  blockDataEmpty(sStreamReaderInfo->metaBlock);
  resultRsp.metaBlock = sStreamReaderInfo->metaBlock;
  resultRsp.ver = req->walMetaNewReq.lastVer;
  if (withGroupColVals) {
    STREAM_CHECK_RET_GOTO(ensurePendingGroupColRefresh(sStreamReaderInfo));
    if (taosArrayGetSize(sStreamReaderInfo->pendingGroupColRefresh) > 0) {
      resultRsp.verTime = sStreamReaderInfo->groupColRefreshVerTime;
      skipWalScan = true;
    } else if (sStreamReaderInfo->groupColRefreshCursor != NULL ||
               sStreamReaderInfo->groupColRefreshRestart) {
      bool bulkDone = false;
      resultRsp.ver = sStreamReaderInfo->groupColRefreshVer + 1;
      resultRsp.verTime = sStreamReaderInfo->groupColRefreshVerTime;
      continuedBulk = true;
      STREAM_CHECK_RET_GOTO(resumeBulkGroupColRefresh(sStreamReaderInfo, &resultRsp, &bulkDone));
      skipWalScan =
          !bulkDone || resultRsp.totalRows > 0 || taosArrayGetSize(sStreamReaderInfo->pendingGroupColRefresh) > 0;
    }
  }
  STREAM_CHECK_CONDITION_GOTO(
      !req->walMetaNewReq.restartReplayLookup && req->walMetaNewReq.requireAllVersions &&
          resultRsp.ver < walGetFirstVer(pVnode->pWal),
      TSDB_CODE_WAL_LOG_NOT_EXIST);
  if (restartReplayLookup && !skipWalScan) {
    code = resolveRestartReplayStart(pVnode, &resultRsp, req->walMetaNewReq.restartReplayEndVer,
                                     req->walMetaNewReq.requireAllVersions,
                                     req->walMetaNewReq.restartReplayCutoffUs);
    if (code != TSDB_CODE_SUCCESS) goto end;
  }
  if (restartReplayLookup &&
      (!resultRsp.restartReplayResolved || resultRsp.replayStartVer <= req->walMetaNewReq.lastVer)) {
    // Only a resolved prefix skip may bypass full historical member validation.
    STREAM_CHECK_RET_GOTO(validateStateHistoryMembers(pVnode, sStreamReaderInfo, req->walMetaNewReq.historyVersion,
                                                      req->walMetaNewReq.historyGroups, req->base.sessionId));
  }
  {
    int32_t hookRc = streamMaybeRecheckVTableCache(pVnode, sStreamReaderInfo, resultRsp.ver, &resultRsp);
    ST_TASK_DLOG("vgId:%d %s hook rc=0x%x ver=%" PRId64, TD_VID(pVnode), __func__, hookRc, resultRsp.ver);
    // H2 v0.5: any non-zero hook rc (TAG_CHANGED, REF_TABLE_NOT_EXIST,
    // REF_COL_NOT_EXIST, REF_TOO_DEEP, RPC failure, etc.) is propagated to
    // the trigger via rsp.code so it can fail-fast and request a redeploy.
    if (hookRc != 0) { code = hookRc; goto end; }
    // Do not advance the WAL cursor past records that may use the new vtable
    // layout: return the patch row first and let the next pull scan after the
    // trigger has patched its binding.
    if (resultRsp.tableBlock != NULL && blockDataGetNumOfRows(resultRsp.tableBlock) > 0) {
      skipWalScan = true;
    }
  }
  bool keepRestartReplayEnd =
      !restartReplayLookup ||
      (resultRsp.restartReplayResolved &&
       resultRsp.replayStartVer > req->walMetaNewReq.lastVer);
  // If the lookup resolved to the original cursor, keep the baseline scan.
  if (!skipWalScan) {
    STREAM_CHECK_RET_GOTO(processWalVerMetaNew(
        pVnode, &resultRsp, sStreamReaderInfo, req->walMetaNewReq.ctime, req->walMetaNewReq.requireAllVersions,
        req->walMetaNewReq.restartReplayCutoffUs,
        keepRestartReplayEnd ? req->walMetaNewReq.restartReplayEndVer : 0,
        false));
  }
  if (withGroupColVals) {
    STREAM_CHECK_RET_GOTO(appendWalMetaGroupColInfos(sStreamReaderInfo, resultRsp.metaBlock, &resultRsp.groupInfos,
                                                     &pGroupInfoHandles, &pendingConsumed,
                                                     req->walMetaNewReq.requireAllVersions));
  } else {
    resetPendingGroupColRefresh(sStreamReaderInfo);
  }

  ST_TASK_DLOG("vgId:%d %s get result last ver:%"PRId64" rows:%d", TD_VID(pVnode), __func__, resultRsp.ver, resultRsp.totalRows);
  bool hasGroupInfos = taosArrayGetSize(resultRsp.groupInfos) > 0;
  if (resultRsp.totalRows == 0 && !hasGroupInfos && pendingConsumed > 0) {
    taosArrayPopFrontBatch(sStreamReaderInfo->pendingGroupColRefresh, pendingConsumed);
    pendingConsumed = 0;
  }
  STREAM_CHECK_CONDITION_GOTO(resultRsp.totalRows == 0 && !hasGroupInfos, TDB_CODE_SUCCESS);
  code = alignTimeAlignWal(&resultRsp, timeAlignClock(pVnode,
                                                      sStreamReaderInfo));
  STREAM_CHECK_RET_GOTO(code);
  STREAM_CHECK_RET_GOTO(buildWalDataRsp(&resultRsp, cacheable, &buf, &size));
  if (pendingConsumed > 0) {
    taosArrayPopFrontBatch(sStreamReaderInfo->pendingGroupColRefresh, pendingConsumed);
    pendingConsumed = 0;
  }
  printDataBlock(sStreamReaderInfo->metaBlock, __func__, "meta", ((SStreamTask*)pTask)->streamId, ((SStreamTask*)sStreamReaderInfo->pTask)->charsetCxt);
  printDataBlock(resultRsp.deleteBlock, __func__, "delete", ((SStreamTask*)pTask)->streamId, ((SStreamTask*)sStreamReaderInfo->pTask)->charsetCxt);
  printDataBlock(resultRsp.tableBlock, __func__, "table", ((SStreamTask*)pTask)->streamId, ((SStreamTask*)sStreamReaderInfo->pTask)->charsetCxt);

end:
  if (code == 0 && resultRsp.totalRows == 0 && taosArrayGetSize(resultRsp.groupInfos) == 0) {
    code = TSDB_CODE_STREAM_NO_DATA;
    int32_t emptyCode = fillWalEmptyRsp(&buf, &size, cacheable, &resultRsp, false);
    if (emptyCode != TSDB_CODE_SUCCESS) {
      code = emptyCode;
    }
  }
  if (cacheable && buf != NULL && (code == TSDB_CODE_SUCCESS || code == TSDB_CODE_STREAM_NO_DATA)) {
    int32_t cacheCode = cacheWalMetaRspAndClone(sStreamReaderInfo, &req->base, req->walMetaNewReq.requestId, &buf,
                                                size, code);
    if (cacheCode != TSDB_CODE_SUCCESS) {
      code = cacheCode;
      size = 0;
    }
  } else if (cacheable && buf != NULL) {
    taosMemoryFreeClear(buf);
    size = 0;
  }
  if (continuedBulk && code != TSDB_CODE_SUCCESS && code != TSDB_CODE_STREAM_NO_DATA) {
    closeBulkGroupColRefresh(sStreamReaderInfo);
    sStreamReaderInfo->groupColRefreshRestart = true;
  }
  code = sendTimeAlignWalRsp(pMsg, sStreamReaderInfo, &req->base, buf, size, code, pRspStats);
  discardIdleReaderWalMeta(sStreamReaderInfo, resultRsp.metaBlock, code);
  if (code == TSDB_CODE_STREAM_NO_DATA){
    code = 0;
  }
  STREAM_PRINT_LOG_END_WITHID(code, lino);
  blockDataDestroy(resultRsp.deleteBlock);
  blockDataDestroy(resultRsp.tableBlock);
  releaseWalMetaGroupInfos(sStreamReaderInfo, pGroupInfoHandles);
  taosArrayDestroy(resultRsp.groupInfos);

  return code;
}
static int32_t vnodeProcessStreamWalMetaDataNewReq(SVnode* pVnode, SRpcMsg* pMsg, SSTriggerPullRequestUnion* req,
                                                   SStreamTriggerReaderInfo*   sStreamReaderInfo,
                                                   SStreamReaderResponseStats* pRspStats) {
  int32_t      code = 0;
  int32_t      lino = 0;
  void*        buf = NULL;
  size_t       size = 0;
  SSTriggerWalNewRsp     resultRsp = {0};
  SStreamWalArchivePages pages = {0};
  if (req->base.sessionId == STREAM_TRIGGER_REALTIME_SESSIONID && !req->base.timeAlignWalRound &&
      !req->walMetaDataNewReq.requireAllVersions && req->walMetaDataNewReq.endVer == 0) {
    resultRsp.archivePages = &pages;
  }
  SArray*      pGroupInfoHandles = NULL;
  int32_t            pendingConsumed = 0;
  bool               skipWalScan = false;
  bool               replayed = false;
  bool               withGroupColVals = req->walMetaDataNewReq.withGroupColVals &&
      (!req->walMetaDataNewReq.requireAllVersions || sStreamReaderInfo->tableType != TD_NORMAL_TABLE);
  bool               cacheable = withGroupColVals && req->walMetaDataNewReq.requestId != 0;
  bool               continuedBulk = false;
  const bool         restartReplayLookup = req->walMetaDataNewReq.restartReplayLookup;

  bool boundedEmpty =
      req->base.timeAlignWalRound &&
      ((req->walMetaDataNewReq.endVer > 0 && req->walMetaDataNewReq.endVer == req->walMetaDataNewReq.lastVer) ||
       (req->walMetaDataNewReq.endVer == -1 && !req->walMetaDataNewReq.lastVer));
  void* pTask = sStreamReaderInfo->pTask;
  ST_TASK_DLOG("vgId:%d %s start, request paras lastVer:%" PRId64 ", endVer:%" PRId64, TD_VID(pVnode), __func__,
               req->walMetaDataNewReq.lastVer, req->walMetaDataNewReq.endVer);
  if (!restartReplayLookup) {
    STREAM_CHECK_RET_GOTO(validateStateHistoryMembers(pVnode, sStreamReaderInfo,
                                                      req->walMetaDataNewReq.historyVersion,
                                                      req->walMetaDataNewReq.historyGroups,
                                                      req->base.sessionId));
  }
  code = replayWalMetaRspCache(pMsg, sStreamReaderInfo, &req->base, req->walMetaDataNewReq.requestId, pRspStats,
                               &replayed);
  if (replayed) {
    return code;
  }
  STREAM_CHECK_RET_GOTO(code);

  if (!boundedEmpty &&
      ((req->walMetaDataNewReq.endVer > 0 && req->walMetaDataNewReq.endVer <= req->walMetaDataNewReq.lastVer) ||
       (req->base.timeAlignWalRound && req->walMetaDataNewReq.endVer < 0))) {
    code = TSDB_CODE_INVALID_PARA;
    goto end;
  }

  if (sStreamReaderInfo->metaBlock == NULL) {
    STREAM_CHECK_RET_GOTO(
        createBlockForWalMetaNew((SSDataBlock**)&sStreamReaderInfo->metaBlock,
                                 isRollupMultiReader(sStreamReaderInfo)));
    STREAM_CHECK_RET_GOTO(blockDataEnsureCapacity(sStreamReaderInfo->metaBlock, STREAM_RETURN_ROWS_NUM));
  }

  resultRsp.metaBlock = sStreamReaderInfo->metaBlock;
  blockDataEmpty(sStreamReaderInfo->metaBlock);
  STREAM_CHECK_RET_GOTO(copyPhysicalWalBlock(sStreamReaderInfo, false, (SSDataBlock**)&resultRsp.dataBlock));
  resultRsp.ver = req->walMetaDataNewReq.lastVer;
  resultRsp.checkAlter = true;
  resultRsp.checkedHistoryVersion = req->walMetaDataNewReq.historyVersion;
  if (withGroupColVals) {
    STREAM_CHECK_RET_GOTO(ensurePendingGroupColRefresh(sStreamReaderInfo));
    if (taosArrayGetSize(sStreamReaderInfo->pendingGroupColRefresh) > 0) {
      resultRsp.verTime = sStreamReaderInfo->groupColRefreshVerTime;
      skipWalScan = true;
    } else if (sStreamReaderInfo->groupColRefreshCursor != NULL ||
               sStreamReaderInfo->groupColRefreshRestart) {
      bool bulkDone = false;
      resultRsp.ver = sStreamReaderInfo->groupColRefreshVer + 1;
      resultRsp.verTime = sStreamReaderInfo->groupColRefreshVerTime;
      continuedBulk = true;
      STREAM_CHECK_RET_GOTO(resumeBulkGroupColRefresh(sStreamReaderInfo, &resultRsp, &bulkDone));
      skipWalScan =
          !bulkDone || resultRsp.totalRows > 0 || taosArrayGetSize(sStreamReaderInfo->pendingGroupColRefresh) > 0;
    }
  }
  STREAM_CHECK_CONDITION_GOTO(
      !req->walMetaDataNewReq.restartReplayLookup && req->walMetaDataNewReq.requireAllVersions &&
          resultRsp.ver < walGetFirstVer(pVnode->pWal),
      TSDB_CODE_WAL_LOG_NOT_EXIST);
  if (restartReplayLookup && !skipWalScan && !boundedEmpty) {
    code = resolveRestartReplayStart(pVnode, &resultRsp, req->walMetaDataNewReq.restartReplayEndVer,
                                     req->walMetaDataNewReq.requireAllVersions,
                                     req->walMetaDataNewReq.restartReplayCutoffUs);
    if (code != TSDB_CODE_SUCCESS) goto end;
  }
  if (restartReplayLookup &&
      (!resultRsp.restartReplayResolved || resultRsp.replayStartVer <= req->walMetaDataNewReq.lastVer)) {
    // Only a resolved prefix skip may bypass full historical member validation.
    STREAM_CHECK_RET_GOTO(validateStateHistoryMembers(pVnode, sStreamReaderInfo,
                                                      req->walMetaDataNewReq.historyVersion,
                                                      req->walMetaDataNewReq.historyGroups,
                                                      req->base.sessionId));
  }
  resultRsp.indexHash = tSimpleHashInit(8, taosGetDefaultHashFunction(getWalDataSliceHashType(sStreamReaderInfo)));
  STREAM_CHECK_NULL_GOTO(resultRsp.indexHash, terrno);
  {
    int32_t hookRc = streamMaybeRecheckVTableCache(pVnode, sStreamReaderInfo, resultRsp.ver, &resultRsp);
    ST_TASK_DLOG("vgId:%d %s hook rc=0x%x ver=%" PRId64, TD_VID(pVnode), __func__, hookRc, resultRsp.ver);
    // H2 v0.5: propagate any hook error so trigger fail-fasts.
    if (hookRc != 0) { code = hookRc; goto end; }
    // Do not advance the WAL cursor past records that may use the new vtable
    // layout: return the patch row first and let the next pull scan after the
    // trigger has patched its binding.
    if (resultRsp.tableBlock != NULL && blockDataGetNumOfRows(resultRsp.tableBlock) > 0) {
      skipWalScan = true;
    }
  }

  bool keepRestartReplayEnd =
      !restartReplayLookup ||
      (resultRsp.restartReplayResolved &&
       resultRsp.replayStartVer > req->walMetaDataNewReq.lastVer);
  // If the lookup resolved to the original cursor, keep the baseline scan.
  if (!skipWalScan && !boundedEmpty) {
    STREAM_CHECK_RET_GOTO(processWalVerMetaDataNew(
        pVnode, sStreamReaderInfo, &resultRsp, req->walMetaDataNewReq.endVer,
        req->walMetaDataNewReq.requireAllVersions, req->walMetaDataNewReq.restartReplayCutoffUs,
        keepRestartReplayEnd ? req->walMetaDataNewReq.restartReplayEndVer : 0, false));
  }
  if (withGroupColVals) {
    STREAM_CHECK_RET_GOTO(appendWalMetaGroupColInfos(sStreamReaderInfo, resultRsp.metaBlock, &resultRsp.groupInfos,
                                                     &pGroupInfoHandles, &pendingConsumed,
                                                     req->walMetaDataNewReq.requireAllVersions));
  } else {
    resetPendingGroupColRefresh(sStreamReaderInfo);
  }

  bool hasGroupInfos = taosArrayGetSize(resultRsp.groupInfos) > 0;
  if (resultRsp.totalRows == 0 && !hasGroupInfos && pendingConsumed > 0) {
    taosArrayPopFrontBatch(sStreamReaderInfo->pendingGroupColRefresh, pendingConsumed);
    pendingConsumed = 0;
  }
  STREAM_CHECK_CONDITION_GOTO(resultRsp.totalRows == 0 && !hasGroupInfos, TDB_CODE_SUCCESS);
  code = alignTimeAlignWal(&resultRsp, timeAlignClock(pVnode,
                                                      sStreamReaderInfo));
  STREAM_CHECK_RET_GOTO(code);
  STREAM_CHECK_RET_GOTO(buildWalDataRsp(&resultRsp, cacheable, &buf, &size));
  if (pendingConsumed > 0) {
    taosArrayPopFrontBatch(sStreamReaderInfo->pendingGroupColRefresh, pendingConsumed);
    pendingConsumed = 0;
  }
  printDataBlock(sStreamReaderInfo->metaBlock, __func__, "meta", ((SStreamTask*)pTask)->streamId, ((SStreamTask*)sStreamReaderInfo->pTask)->charsetCxt);
  printDataBlock(resultRsp.dataBlock, __func__, "data", ((SStreamTask*)pTask)->streamId, ((SStreamTask*)sStreamReaderInfo->pTask)->charsetCxt);
  printDataBlock(resultRsp.deleteBlock, __func__, "delete", ((SStreamTask*)pTask)->streamId, ((SStreamTask*)sStreamReaderInfo->pTask)->charsetCxt);
  printDataBlock(resultRsp.tableBlock, __func__, "table", ((SStreamTask*)pTask)->streamId, ((SStreamTask*)sStreamReaderInfo->pTask)->charsetCxt);
  printIndexHash(resultRsp.indexHash, pTask);
  stReaderResponseStatsSetWalData(pRspStats, &resultRsp);
  pRspStats->lastReturnedWalVer = resultRsp.ver;
  pRspStats->lastReturnedWalVerValid = true;

end:
  if (code == 0 && resultRsp.totalRows == 0 && taosArrayGetSize(resultRsp.groupInfos) == 0) {
    code = TSDB_CODE_STREAM_NO_DATA;
    int32_t emptyCode = fillWalEmptyRsp(&buf, &size, cacheable, &resultRsp, boundedEmpty);
    if (emptyCode != TSDB_CODE_SUCCESS) {
      code = emptyCode;
    }
  }
  if (cacheable && buf != NULL && (code == TSDB_CODE_SUCCESS || code == TSDB_CODE_STREAM_NO_DATA)) {
    int32_t cacheCode = cacheWalMetaRspAndClone(sStreamReaderInfo, &req->base, req->walMetaDataNewReq.requestId,
                                                &buf, size, code);
    if (cacheCode != TSDB_CODE_SUCCESS) {
      code = cacheCode;
      size = 0;
    }
  } else if (cacheable && buf != NULL) {
    taosMemoryFreeClear(buf);
    size = 0;
  }
  if (continuedBulk && code != TSDB_CODE_SUCCESS && code != TSDB_CODE_STREAM_NO_DATA) {
    closeBulkGroupColRefresh(sStreamReaderInfo);
    sStreamReaderInfo->groupColRefreshRestart = true;
  }
  code = sendTimeAlignWalRsp(pMsg, sStreamReaderInfo, &req->base, buf, size, code, pRspStats);
  discardIdleReaderWalMeta(sStreamReaderInfo, resultRsp.metaBlock, code);
  if (code == TSDB_CODE_STREAM_NO_DATA){
    code = 0;
  }
  blockDataDestroy(resultRsp.dataBlock);
  blockDataDestroy(resultRsp.deleteBlock);
  blockDataDestroy(resultRsp.tableBlock);
  tSimpleHashCleanup(resultRsp.indexHash);
  releaseWalMetaGroupInfos(sStreamReaderInfo, pGroupInfoHandles);
  taosArrayDestroy(resultRsp.groupInfos);

  STREAM_PRINT_LOG_END_WITHID(code, lino);

  return code;
}

static int32_t vnodeProcessStreamWalDataNewReq(SVnode* pVnode, SRpcMsg* pMsg, SSTriggerPullRequestUnion* req,
                                               SStreamTriggerReaderInfo*   sStreamReaderInfo,
                                               SStreamReaderResponseStats* pRspStats) {
  int32_t      code = 0;
  int32_t      lino = 0;
  void*        buf = NULL;
  size_t       size = 0;
  SSTriggerWalNewRsp resultRsp = {0};

  void* pTask = sStreamReaderInfo->pTask;
  ST_TASK_DLOG("vgId:%d %s start, request paras size:%zu", TD_VID(pVnode), __func__, taosArrayGetSize(req->walDataNewReq.versions));

  STREAM_CHECK_RET_GOTO(copyPhysicalWalBlock(sStreamReaderInfo, false, (SSDataBlock**)&resultRsp.dataBlock));
  resultRsp.indexHash = tSimpleHashInit(8, taosGetDefaultHashFunction(getWalDataSliceHashType(sStreamReaderInfo)));
  STREAM_CHECK_NULL_GOTO(resultRsp.indexHash, terrno);
  resultRsp.uidHash = tSimpleHashInit(8, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT));
  STREAM_CHECK_NULL_GOTO(resultRsp.uidHash, terrno);

  STREAM_CHECK_RET_GOTO(processWalVerDataNew(pVnode, sStreamReaderInfo, req->walDataNewReq.versions,
                                             req->walDataNewReq.ranges, &resultRsp,
                                             req->walDataNewReq.requireAllVersions,
                                             req->walDataNewReq.requireAllVersions && !sStreamReaderInfo->isVtableStream));
  ST_TASK_DLOG("vgId:%d %s get result last ver:%"PRId64" rows:%d", TD_VID(pVnode), __func__, resultRsp.ver, resultRsp.totalRows);

  STREAM_CHECK_CONDITION_GOTO(resultRsp.totalRows == 0, TDB_CODE_SUCCESS);

  code = alignTimeAlignWal(&resultRsp, timeAlignClock(pVnode,
                                                      sStreamReaderInfo));
  STREAM_CHECK_RET_GOTO(code);
  STREAM_CHECK_RET_GOTO(buildWalDataRsp(&resultRsp, false, &buf, &size));
  printDataBlock(resultRsp.dataBlock, __func__, "data", ((SStreamTask*)pTask)->streamId, ((SStreamTask*)sStreamReaderInfo->pTask)->charsetCxt);
  printIndexHash(resultRsp.indexHash, pTask);
  stReaderResponseStatsSetWalData(pRspStats, &resultRsp);
  pRspStats->lastReturnedWalVer = resultRsp.ver;
  pRspStats->lastReturnedWalVerValid = true;

end:
  if (code == 0 && resultRsp.totalRows == 0) {
    buf = rpcMallocCont(sizeof(int64_t));
    *(int64_t *)buf = resultRsp.ver;
    size = sizeof(int64_t);
    code = TSDB_CODE_STREAM_NO_DATA;
  }
  code = sendTimeAlignWalRsp(pMsg, sStreamReaderInfo, &req->base, buf, size, code, pRspStats);
  if (code == TSDB_CODE_STREAM_NO_DATA){
    code = 0;
  }

  blockDataDestroy(resultRsp.dataBlock);
  blockDataDestroy(resultRsp.deleteBlock);
  blockDataDestroy(resultRsp.tableBlock);
  tSimpleHashCleanup(resultRsp.indexHash);
  tSimpleHashCleanup(resultRsp.uidHash);
  STREAM_PRINT_LOG_END_WITHID(code, lino);

  return code;
}

int32_t vnodeGetStateHistoryTagVersion(SVnode* pVnode, SStreamTriggerReaderInfo* pReader,
                                      int64_t historyVersion, tb_uid_t uid, int64_t* pVersion) {
  if (historyVersion < 0 || pVersion == NULL) return TSDB_CODE_INVALID_PARA;
  int32_t code = 0;
  SHashObj* pVersions = NULL;
  int64_t unresolved = -1;
  taosWLockLatch(&pReader->stateHistoryTagLock);
  int64_t generation = atomic_load_64(&pVnode->pMeta->tableEntryGen);
  const int64_t* pCached = pReader->stateHistoryTagVersion == historyVersion &&
                          pReader->stateHistoryTagGeneration == generation
                              ? taosHashGet(pReader->pStateHistoryTagVersions, &uid, sizeof(uid)) : NULL;
  if (pCached == NULL) {
    taosRLockLatch(&pReader->lock);
    StreamTableListInfo* pList = pReader->isVtableStream ? &pReader->vSetTableList : &pReader->tableList;
    int32_t numTables = taosArrayGetSize(pList->pTableList);
    pVersions = taosHashInit(TMAX(numTables, 1), taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT),
                            true, HASH_NO_LOCK);
    if (pVersions == NULL) {
      code = terrno;
      taosRUnLockLatch(&pReader->lock);
      goto end;
    }
    for (int32_t table = 0; table < numTables; ++table) {
      SStreamTableKeyInfo* pTable = taosArrayGetP(pList->pTableList, table);
      if (pTable == NULL) continue;
      code = taosHashPut(pVersions, &pTable->uid, sizeof(pTable->uid), &unresolved, sizeof(unresolved));
      if (code != 0) break;
    }
    taosRUnLockLatch(&pReader->lock);
    if (code != 0) goto end;
    code = taosHashPut(pVersions, &uid, sizeof(uid), &unresolved, sizeof(unresolved));
    if (code != 0) goto end;
    const int32_t maxAttempts = 2;
    for (int32_t attempt = 0; attempt < maxAttempts; ++attempt) {
      generation = atomic_load_64(&pVnode->pMeta->tableEntryGen);
      code = metaGetTableVersionsAllowMissing(pVnode->pMeta, historyVersion, pVersions);
      if (code != 0) goto end;
      int64_t completedGeneration = atomic_load_64(&pVnode->pMeta->tableEntryGen);
      if (generation == completedGeneration) break;
      if (attempt + 1 == maxAttempts) {
        taosHashClear(pVersions);
        code = taosHashPut(pVersions, &uid, sizeof(uid), &unresolved, sizeof(unresolved));
        if (code == 0) code = metaGetTableVersionsAllowMissing(pVnode->pMeta, historyVersion, pVersions);
        const int64_t *resolved = taosHashGet(pVersions, &uid, sizeof(uid));
        if (code == 0 && (resolved == NULL || *resolved < 0)) code = TSDB_CODE_WAL_LOG_NOT_EXIST;
        if (code == 0) *pVersion = *resolved;
        goto end;
      }
    }
    TSWAP(pReader->pStateHistoryTagVersions, pVersions);
    pReader->stateHistoryTagVersion = historyVersion;
    pReader->stateHistoryTagGeneration = generation;
    pCached = taosHashGet(pReader->pStateHistoryTagVersions, &uid, sizeof(uid));
  }
  if (pCached == NULL || *pCached < 0) {
    code = TSDB_CODE_WAL_LOG_NOT_EXIST;
  } else {
    *pVersion = *pCached;
  }
end:
  taosHashCleanup(pVersions);
  taosWUnLockLatch(&pReader->stateHistoryTagLock);
  return code;
}

static int32_t vnodeProcessStreamWalCalcDataNewReq(SVnode* pVnode, SRpcMsg* pMsg, SSTriggerPullRequestUnion* req,
                                                   SStreamTriggerReaderInfo*   sStreamReaderInfo,
                                                   SStreamReaderResponseStats* pRspStats) {
  int32_t      code = 0;
  int32_t      lino = 0;
  void*        buf = NULL;
  size_t       size = 0;
  SSTriggerWalNewRsp resultRsp = {0};
  SSDataBlock* pBlock1 = NULL;
  SSDataBlock* pBlock2 = NULL;
  
  void* pTask = sStreamReaderInfo->pTask;
  ST_TASK_DLOG("vgId:%d %s start, request paras size:%zu", TD_VID(pVnode), __func__, taosArrayGetSize(req->walDataNewReq.versions));

  STREAM_CHECK_RET_GOTO(
      copyPhysicalWalBlock(sStreamReaderInfo, sStreamReaderInfo->isVtableStream, (SSDataBlock**)&resultRsp.dataBlock));
  resultRsp.isCalc = sStreamReaderInfo->isVtableStream ? true : false;
  resultRsp.indexHash = tSimpleHashInit(8, taosGetDefaultHashFunction(getWalDataSliceHashType(sStreamReaderInfo)));
  STREAM_CHECK_NULL_GOTO(resultRsp.indexHash, terrno);
  resultRsp.uidHash = tSimpleHashInit(8, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT));
  STREAM_CHECK_NULL_GOTO(resultRsp.uidHash, terrno);

  STREAM_CHECK_RET_GOTO(processWalVerDataNew(pVnode, sStreamReaderInfo, req->walDataNewReq.versions,
                                             req->walDataNewReq.ranges, &resultRsp,
                                             req->walDataNewReq.requireAllVersions,
                                             req->walDataNewReq.requireAllVersions && !sStreamReaderInfo->isVtableStream));

  if (!sStreamReaderInfo->isVtableStream){
    STREAM_CHECK_RET_GOTO(createOneDataBlock(sStreamReaderInfo->calcBlock, false, &pBlock2));
  
    blockDataTransform(pBlock2, resultRsp.dataBlock);
    blockDataDestroy(resultRsp.dataBlock);
    resultRsp.dataBlock = pBlock2;
    pBlock2 = NULL;
  }

  STREAM_CHECK_CONDITION_GOTO(resultRsp.totalRows == 0, TDB_CODE_SUCCESS);

  code = alignTimeAlignWal(&resultRsp, timeAlignClock(pVnode,
                                                      sStreamReaderInfo));
  STREAM_CHECK_RET_GOTO(code);
  STREAM_CHECK_RET_GOTO(buildWalDataRsp(&resultRsp, false, &buf, &size));
  printDataBlock(resultRsp.dataBlock, __func__, "data", ((SStreamTask*)pTask)->streamId, ((SStreamTask*)sStreamReaderInfo->pTask)->charsetCxt);
  printIndexHash(resultRsp.indexHash, pTask);
  stReaderResponseStatsSetWalData(pRspStats, &resultRsp);
  pRspStats->lastReturnedWalVer = resultRsp.ver;
  pRspStats->lastReturnedWalVerValid = true;

end:
  if (code == 0 && resultRsp.totalRows == 0) {
    buf = rpcMallocCont(sizeof(int64_t));
    *(int64_t *)buf = resultRsp.ver;
    size = sizeof(int64_t);
    code = TSDB_CODE_STREAM_NO_DATA;
  }
  sendTriggerPullRsp(pMsg, sStreamReaderInfo, buf, size, code, pRspStats);
  if (code == TSDB_CODE_STREAM_NO_DATA){
    code = 0;
  }

  blockDataDestroy(pBlock1);
  blockDataDestroy(pBlock2);
  blockDataDestroy(resultRsp.dataBlock);
  blockDataDestroy(resultRsp.deleteBlock);
  blockDataDestroy(resultRsp.tableBlock);
  tSimpleHashCleanup(resultRsp.indexHash);
  tSimpleHashCleanup(resultRsp.uidHash);
  STREAM_PRINT_LOG_END_WITHID(code, lino);

  return code;
}

static int32_t vnodeProcessStreamGroupBatch(SVnode* pVnode, SRpcMsg* pMsg, const SArray* gids,
                                            SStreamTriggerReaderInfo* reader, SStreamReaderResponseStats* stats) {
  int32_t  code = 0, lino = 0, len = 0;
  void*    buf = NULL;
  size_t   count = taosArrayGetSize(gids);
  SArray** refs[STREAM_CREATE_TABLE_BATCH_SIZE] = {0};
  SArray*  groups = NULL;
  STREAM_CHECK_CONDITION_GOTO(!count || count > STREAM_CREATE_TABLE_BATCH_SIZE, TSDB_CODE_INVALID_MSG);
  groups = taosArrayInit_s(sizeof(SStreamCreateGroup), count);
  STREAM_CHECK_NULL_GOTO(groups, terrno);
  // Borrow the group values until both sizing and serialization have finished.
  for (size_t i = 0; i < count; ++i) {
    SStreamCreateGroup* group = taosArrayGet(groups, i);
    group->gid = *(int64_t*)taosArrayGet(gids, i);
    refs[i] = taosHashAcquire(reader->groupIdMap, &group->gid, sizeof(group->gid));
    if (refs[i]) {
      group->groupColVals = *refs[i];
    } else {
      group->code = TSDB_CODE_STREAM_NO_CONTEXT;
    }
  }
  len = tSerializeStreamCreateGroups(NULL, 0, groups, TD_VID(pVnode));
  STREAM_CHECK_CONDITION_GOTO(len < 0, len);
  buf = rpcMallocCont(len);
  STREAM_CHECK_NULL_GOTO(buf, terrno);
  len = tSerializeStreamCreateGroups(buf, len, groups, TD_VID(pVnode));
  STREAM_CHECK_CONDITION_GOTO(len < 0, len);
end:
  for (size_t i = 0; i < taosArrayGetSize(groups); ++i) {
    if (refs[i]) taosHashRelease(reader->groupIdMap, refs[i]);
  }
  taosArrayDestroy(groups);
  if (code) {
    rpcFreeCont(buf);
    buf = NULL;
    len = 0;
  }
  sendTriggerPullRsp(pMsg, reader, buf, len, code, stats);
  return code;
}

static int32_t vnodeProcessStreamGroupColValueReq(SVnode* pVnode, SRpcMsg* pMsg, SSTriggerPullRequestUnion* req,
                                                  SStreamTriggerReaderInfo*   sStreamReaderInfo,
                                                  SStreamReaderResponseStats* pRspStats) {
  int32_t code = 0;
  int32_t lino = 0;
  void*   buf = NULL;
  size_t  size = 0;
  SArray** gInfo = NULL;
  
  void* pTask = sStreamReaderInfo->pTask;
  ST_TASK_DLOG("vgId:%d %s start, request gid:%" PRId64, TD_VID(pVnode), __func__, req->groupColValueReq.gid);

  gInfo = taosHashAcquire(sStreamReaderInfo->groupIdMap, &req->groupColValueReq.gid, POINTER_BYTES);
  STREAM_CHECK_NULL_GOTO(gInfo, TSDB_CODE_STREAM_NO_CONTEXT);
  SStreamGroupInfo pGroupInfo = {0};
  pGroupInfo.gInfo = *gInfo;

  size = tSerializeSStreamGroupInfo(NULL, 0, &pGroupInfo, TD_VID(pVnode));
  STREAM_CHECK_CONDITION_GOTO(size < 0, size);
  buf = rpcMallocCont(size);
  STREAM_CHECK_NULL_GOTO(buf, terrno);
  size = tSerializeSStreamGroupInfo(buf, size, &pGroupInfo, TD_VID(pVnode));
  STREAM_CHECK_CONDITION_GOTO(size < 0, size);
end:
  taosHashRelease(sStreamReaderInfo->groupIdMap, gInfo);
  if (code != 0) {
    rpcFreeCont(buf);
    buf = NULL;
    size = 0;
  }
  STREAM_PRINT_LOG_END_WITHID(code, lino);
  sendTriggerPullRsp(pMsg, sStreamReaderInfo, buf, size, code, pRspStats);

  return code;
}

static int32_t streamCopyColRef(SColRef* pDst, const SColRef* pSrc) {
  // Reject half-initialized sources so a colRef with a dangling length but no payload can never
  // escape the copy.
  if ((pSrc->tagCondLen > 0 && pSrc->tagCondJson == NULL) ||
      (pSrc->filterCondLen > 0 && pSrc->filterCondJson == NULL)) {
    return TSDB_CODE_INVALID_MSG;
  }
  *pDst = *pSrc;
  pDst->tagCondJson = NULL;
  pDst->filterCondJson = NULL;
  if (pSrc->tagCondLen > 0 && pSrc->tagCondJson != NULL) {
    // Same NUL-free length contract as the direct-reference path: drop a trailing NUL that the
    // resolver may have included in the length.
    int32_t tagCondLen = (int32_t)strnlen(pSrc->tagCondJson, (size_t)pSrc->tagCondLen);
    if (tagCondLen <= 0) return TSDB_CODE_INVALID_MSG;
    pDst->tagCondJson = taosMemoryMalloc((size_t)tagCondLen + 1);
    if (pDst->tagCondJson == NULL) {
      return terrno;
    }
    memcpy(pDst->tagCondJson, pSrc->tagCondJson, tagCondLen);
    pDst->tagCondJson[tagCondLen] = '\0';
    pDst->tagCondLen = tagCondLen;
  }
  if (pSrc->filterCondLen > 0 && pSrc->filterCondJson != NULL) {
    int32_t filterCondLen = (int32_t)strnlen(pSrc->filterCondJson, (size_t)pSrc->filterCondLen);
    if (filterCondLen <= 0) {
      // Roll back the already-copied condition so a partially initialized col ref never
      // escapes to a caller that has no failure cleanup for its reserved slot.
      taosMemoryFreeClear(pDst->tagCondJson);
      pDst->tagCondLen = 0;
      return TSDB_CODE_INVALID_MSG;
    }
    pDst->filterCondJson = taosMemoryMalloc((size_t)filterCondLen + 1);
    if (pDst->filterCondJson == NULL) {
      // Roll back the already-copied condition so a partially initialized col ref never
      // escapes to a caller that has no failure cleanup for its reserved slot.
      taosMemoryFreeClear(pDst->tagCondJson);
      pDst->tagCondLen = 0;
      return terrno;
    }
    memcpy(pDst->filterCondJson, pSrc->filterCondJson, filterCondLen);
    pDst->filterCondJson[filterCondLen] = '\0';
    pDst->filterCondLen = filterCondLen;
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t setVtableInfo(SVnode* pVnode, SArray* infos, SArray* cids, int64_t uid, uint64_t gid, int64_t ver, SMetaReader* metaReader, SStreamTriggerReaderInfo* sStreamReaderInfo) {
  int32_t              code = 0;
  int32_t              lino = 0;
  void* pTask = sStreamReaderInfo->pTask;

  VTableInfo* vTable = taosArrayReserve(infos, 1);
  STREAM_CHECK_NULL_GOTO(vTable, terrno);
  memset(vTable, 0, sizeof(*vTable));
  vTable->uid = uid;
  vTable->gId = gid;

  ST_TASK_DLOG("vgId:%d %s put vtable uid:%"PRId64, TD_VID(pVnode), __func__, uid);

  code = sStreamReaderInfo->storageApi.metaReaderFn.getTableEntryByVersionUid(metaReader, ver, uid);
  if (code != 0) {
    ST_TASK_ELOG("vgId:%d %s get table entry by uid:%"PRId64" failed, msg:%s", TD_VID(pVnode), __func__, uid, tstrerror(code));
    goto end;
  }
  tstrncpy(vTable->tbName, metaReader->me.name, sizeof(vTable->tbName));
  if (vTable->tbName[0] == '\0') {
    code = metaGetTableSzNameByUid(pVnode->pMeta, uid, vTable->tbName);
    if (code != 0) {
      ST_TASK_ELOG("vgId:%d %s get table name by uid:%" PRId64 " failed, msg:%s", TD_VID(pVnode), __func__, uid,
                   tstrerror(code));
      goto end;
    }
  }
  ST_TASK_DLOG("vgId:%d %s put vtable uid:%" PRId64 ", gid:%" PRIu64 ", tbname:%s", TD_VID(pVnode), __func__, uid,
               gid, vTable->tbName);
  if (atomic_load_8(&sStreamReaderInfo->isVtableOnlyTs) == 1) {
    vTable->cols.nCols = metaReader->me.colRef.nCols;
    vTable->cols.version = metaReader->me.colRef.version;
    vTable->cols.pColRef = taosMemoryCalloc(metaReader->me.colRef.nCols, sizeof(SColRef));
    STREAM_CHECK_NULL_GOTO(vTable->cols.pColRef, terrno);
    for (size_t j = 0; j < metaReader->me.colRef.nCols; j++) {
      code = streamCopyColRef(&vTable->cols.pColRef[j], &metaReader->me.colRef.pColRef[j]);
      if (code != 0) {
        goto end;
      }
    }
  } else {
    vTable->cols.nCols = taosArrayGetSize(cids);
    vTable->cols.version = metaReader->me.colRef.version;
    vTable->cols.pColRef = taosMemoryCalloc(taosArrayGetSize(cids), sizeof(SColRef));
    STREAM_CHECK_NULL_GOTO(vTable->cols.pColRef, terrno);
    for (size_t i = 0; i < taosArrayGetSize(cids); i++) {
      for (size_t j = 0; j < metaReader->me.colRef.nCols; j++) {
        if (metaReader->me.colRef.pColRef[j].hasRef &&
            metaReader->me.colRef.pColRef[j].id == *(col_id_t*)taosArrayGet(cids, i)) {
          code = streamCopyColRef(&vTable->cols.pColRef[i], &metaReader->me.colRef.pColRef[j]);
          if (code != 0) {
            goto end;
          }
          break;
        }
      }
    }
  }
  tDecoderClear(&metaReader->coder);

end:
  return code;
}

typedef struct {
  SArray* cids;
  int32_t code;
} STimeAlignTagCids;

static EDealRes collectTimeAlignTagCid(SNode* node, void* param) {
  STimeAlignTagCids* tags = param;
  if (tags->code != 0) return DEAL_RES_ERROR;
  if (nodeType(node) == QUERY_NODE_COLUMN) {
    SColumnNode* col = (SColumnNode*)node;
    if (col->colType == COLUMN_TYPE_TAG && !taosArrayPush(tags->cids, &col->colId)) {
      tags->code = terrno;
      return DEAL_RES_ERROR;
    }
  }
  return DEAL_RES_CONTINUE;
}

static int32_t collectTimeAlignTagCids(SStreamTriggerReaderInfo* reader, SArray** result) {
  SArray* cids = taosArrayInit(0, sizeof(col_id_t));
  if (!cids) return terrno;
  *result = cids;
  STimeAlignTagCids tags = {.cids = cids};
  nodesWalkExprs(reader->partitionCols, collectTimeAlignTagCid, &tags);
  nodesWalkExprs(reader->pRollupTagCols, collectTimeAlignTagCid, &tags);
  nodesWalkExprs(reader->triggerPseudoCols, collectTimeAlignTagCid, &tags);
  nodesWalkExpr(reader->pTagCond, collectTimeAlignTagCid, &tags);
  nodesWalkExpr(reader->pTagIndexCond, collectTimeAlignTagCid, &tags);
  nodesWalkExpr(reader->pConditions, collectTimeAlignTagCid, &tags);
  if (tags.code != 0) return tags.code;
  taosArraySort(cids, compareInt16Val);
  taosArrayRemoveDuplicate(cids, compareInt16Val, NULL);
  return 0;
}

static int32_t vnodeProcessStreamVTableInfoReq(SVnode* pVnode, SRpcMsg* pMsg, SSTriggerPullRequestUnion* req,
                                               SStreamTriggerReaderInfo*   sStreamReaderInfo,
                                               SStreamReaderResponseStats* pRspStats) {
  int32_t              code = 0;
  int32_t              lino = 0;
  void*                buf = NULL;
  size_t               size = 0;
  SStreamMsgVTableInfo vTableInfo = {0};
  SMetaReader          metaReader = {0};
  SArray*              tables = NULL;
  SArray              *tagCids   = NULL;
  SSHashObj           *uid2Result = NULL;

  void* pTask = sStreamReaderInfo->pTask;
  ST_TASK_DLOG("vgId:%d %s start, version:%"PRId64, TD_VID(pVnode), __func__, req->virTableInfoReq.ver);

  SArray* cids = req->virTableInfoReq.cids;
  STREAM_CHECK_NULL_GOTO(cids, terrno);

  if (taosArrayGetSize(cids) == 1 && *(col_id_t*)taosArrayGet(cids, 0) == PRIMARYKEY_TIMESTAMP_COL_ID){
    (void)atomic_val_compare_exchange_8(&sStreamReaderInfo->isVtableOnlyTs, 0, 1);
  }

  bool fullScan = req->virTableInfoReq.fetchAllTable
                  || req->virTableInfoReq.uids == NULL
                  || taosArrayGetSize(req->virTableInfoReq.uids) == 0;

  // When the trigger only references the TS column, req->cids carries just the
  // primary-key timestamp, but the response must still describe every column
  // ref of each vtable. Pass cids=NULL into the chain-resolver / formatter to
  // request "all columns of the vtable, per-uid".
  if (atomic_load_8(&sStreamReaderInfo->isVtableOnlyTs) == 1) {
    cids = NULL;
  }

  // Chain-resolver path.
  // NOTE: streamResolveVTableRefChain fires cross-vnode RPCs (TDMT_VND_VTABLE_REF_RESOLVE).
  // Holding META_READER_LOCK across those RPCs risks deadlock if the remote vnode
  // needs to acquire the same lock on this vnode during its own meta read. Delay
  // initReader until after the resolve round-trip completes.
  if (sStreamReaderInfo->requireLocalVtableRefs) {
    STREAM_CHECK_RET_GOTO(collectTimeAlignTagCids(sStreamReaderInfo, &tagCids));
  } else {
    STREAM_CHECK_RET_GOTO(streamCollectTagCidsFromPartitionCols(sStreamReaderInfo->partitionCols, &tagCids));
  }

  int32_t registrationCount = fullScan ? 0 : -1;
  if (fullScan && (sStreamReaderInfo->tableList.rollupPaths || sStreamReaderInfo->tableList.partitionInputs ||
                   (!sStreamReaderInfo->isRollupReader && sStreamReaderInfo->tableList.uIdMap != NULL))) {
    taosRLockLatch(&sStreamReaderInfo->lock);
    registrationCount = taosArrayGetSize(sStreamReaderInfo->tableList.pTableList);
    taosRUnLockLatch(&sStreamReaderInfo->lock);
  }
  int64_t shareSuid = 0, shareGen = 0, shareFloor = 0;
  int64_t (*shareGetRegGen)(void *, int64_t) = NULL;
  streamVtResolveSampleGen(pVnode, sStreamReaderInfo, &shareSuid, &shareGen, &shareFloor, &shareGetRegGen);

  SArray *uidList = fullScan ? NULL : req->virTableInfoReq.uids;
  STREAM_CHECK_RET_GOTO(streamResolveVTableGroupRefs(pVnode, sStreamReaderInfo, req->virTableInfoReq.ver, uidList, cids,
                                                     tagCids, &uid2Result));

  tables = taosArrayInit(tSimpleHashGetSize(uid2Result), sizeof(STableKeyInfo));
  STREAM_CHECK_NULL_GOTO(tables, terrno);
  STREAM_CHECK_RET_GOTO(streamCollectVTableGroups(sStreamReaderInfo, uidList, uid2Result, tables));
  sStreamReaderInfo->storageApi.metaReaderFn.initReader(&metaReader, pVnode, META_READER_LOCK, &sStreamReaderInfo->storageApi.metaFn, 0);
  vTableInfo.infos = taosArrayInit(taosArrayGetSize(tables), sizeof(VTableInfo));
  STREAM_CHECK_NULL_GOTO(vTableInfo.infos, terrno);
  for (int32_t i = 0; i < taosArrayGetSize(tables); ++i) {
    STableKeyInfo*         table = taosArrayGet(tables, i);
    SVTableResolveResult** res = tSimpleHashGet(uid2Result, &table->uid, sizeof(table->uid));
    STREAM_CHECK_RET_GOTO(streamFillVTableInfoFromResolved(pVnode, sStreamReaderInfo, table->uid, table->groupId,
                                                           req->virTableInfoReq.ver, cids, *res, &metaReader,
                                                           vTableInfo.infos));
  }
  sStreamReaderInfo->storageApi.metaReaderFn.readerReleaseLock(&metaReader);

  ST_TASK_DLOG("vgId:%d %s end, size:%"PRIzu, TD_VID(pVnode), __func__, taosArrayGetSize(vTableInfo.infos));
  STREAM_CHECK_RET_GOTO(buildVTableInfoRsp(&vTableInfo, &buf, &size));

  // Intern resolved colMap/tagMap payloads into the vnode sharing registry
  // after releasing META_READER_LOCK and before acquiring vtbCache->lock.
  streamVtResolveShareUidMap(pVnode, sStreamReaderInfo, shareSuid, shareGen, shareFloor, shareGetRegGen, cids, tagCids,
                             uid2Result);

  STREAM_CHECK_RET_GOTO(
      streamCacheCommitResolved(sStreamReaderInfo, registrationCount, cids, tagCids, &uid2Result, shareFloor));

  // A virtual table that maps no source column at all has nothing to be configured by the set table request.
  // Its reader is ready to serve the following pull requests as soon as the (empty) table list is resolved,
  // otherwise every pull request would be rejected and, since the trigger skips the set table request when
  // no orig table is referenced, the stream would never be able to run.
  if (fullScan && !streamVTableInfoHasColumnRef(&vTableInfo)) {
    atomic_store_8(&sStreamReaderInfo->vTableReady, 1);
    ST_TASK_DLOG("vgId:%d virtual table reader is ready, no source table is referenced", TD_VID(pVnode));
  }


end:
  taosArrayDestroy(tables);
  if (tagCids != NULL) taosArrayDestroy(tagCids);
  tSimpleHashCleanup(uid2Result);
  tDestroySStreamMsgVTableInfo(&vTableInfo);
  sStreamReaderInfo->storageApi.metaReaderFn.clearReader(&metaReader);
  STREAM_PRINT_LOG_END_WITHID(code, lino);
  sendTriggerPullRsp(pMsg, sStreamReaderInfo, buf, size, code, pRspStats);
  return code;
}

static int32_t vnodeProcessStreamOTableInfoReq(SVnode* pVnode, SRpcMsg* pMsg, SSTriggerPullRequestUnion* req,
                                               SStreamTriggerReaderInfo*   sStreamReaderInfo,
                                               SStreamReaderResponseStats* pRspStats) {
  int32_t                   code = 0;
  int32_t                   lino = 0;
  void*                     buf = NULL;
  size_t                    size = 0;
  SSTriggerOrigTableInfoRsp oTableInfo = {0};
  SMetaReader               metaReader = {0};
  void*                     pTask = sStreamReaderInfo->pTask;

  ST_TASK_DLOG("vgId:%d %s start, ver:%" PRId64, TD_VID(pVnode), __func__, req->origTableInfoReq.ver);

  SArray* cols = req->origTableInfoReq.cols;
  STREAM_CHECK_NULL_GOTO(cols, terrno);

  oTableInfo.cols = taosArrayInit(taosArrayGetSize(cols), sizeof(OTableInfoRsp));

  STREAM_CHECK_NULL_GOTO(oTableInfo.cols, terrno);

  sStreamReaderInfo->storageApi.metaReaderFn.initReader(&metaReader, pVnode, META_READER_LOCK, &sStreamReaderInfo->storageApi.metaFn, 0);
  for (size_t i = 0; i < taosArrayGetSize(cols); i++) {
    OTableInfo*    oInfo = taosArrayGet(cols, i);
    OTableInfoRsp* vTableInfo = taosArrayReserve(oTableInfo.cols, 1);
    STREAM_CHECK_NULL_GOTO(oInfo, terrno);
    STREAM_CHECK_NULL_GOTO(vTableInfo, terrno);
    code = sStreamReaderInfo->storageApi.metaReaderFn.getTableEntryByVersionName(&metaReader, req->origTableInfoReq.ver, oInfo->refTableName);
    if (code != 0) {
      ST_TASK_ELOG("vgId:%d %s get table entry by name:%s failed, msg:%s", TD_VID(pVnode), __func__, oInfo->refTableName, tstrerror(code));
      code = 0;
      continue;
    }
    vTableInfo->uid = metaReader.me.uid;
    ST_TASK_DLOG("vgId:%d %s get original uid:%"PRId64, TD_VID(pVnode), __func__, vTableInfo->uid);

    SSchemaWrapper* sSchemaWrapper = NULL;
    if (metaReader.me.type == TD_CHILD_TABLE) {
      int64_t suid = metaReader.me.ctbEntry.suid;
      vTableInfo->suid = suid;
      tDecoderClear(&metaReader.coder);
      STREAM_CHECK_RET_GOTO(sStreamReaderInfo->storageApi.metaReaderFn.getTableEntryByVersionUid(&metaReader, req->origTableInfoReq.ver, suid));
      sSchemaWrapper = &metaReader.me.stbEntry.schemaRow;
    } else if (metaReader.me.type == TD_NORMAL_TABLE) {
      vTableInfo->suid = 0;
      sSchemaWrapper = &metaReader.me.ntbEntry.schemaRow;
    } else {
      // super/virtual tables carry no usable schema here, report the column as not found
      ST_TASK_ELOG("vgId:%d %s invalid table type:%d for table:%s", TD_VID(pVnode), __func__, metaReader.me.type,
                   oInfo->refTableName);
      vTableInfo->uid = 0;
      tDecoderClear(&metaReader.coder);
      continue;
    }

    for (size_t j = 0; j < sSchemaWrapper->nCols; j++) {
      SSchema* s = sSchemaWrapper->pSchema + j;
      if (strcmp(s->name, oInfo->refColName) == 0) {
        vTableInfo->cid = s->colId;
        vTableInfo->bytes = s->bytes;
        break;
      }
    }
    if (vTableInfo->cid == 0) {
      ST_TASK_ELOG("vgId:%d %s, column:%s not found in table:%s", TD_VID(pVnode), __func__, oInfo->refColName,
                   oInfo->refTableName);
    }
    tDecoderClear(&metaReader.coder);
  }

  STREAM_CHECK_RET_GOTO(buildOTableInfoRsp(&oTableInfo, &buf, &size));

end:
  tDestroySTriggerOrigTableInfoRsp(&oTableInfo);
  sStreamReaderInfo->storageApi.metaReaderFn.clearReader(&metaReader);
  STREAM_PRINT_LOG_END_WITHID(code, lino);
  sendTriggerPullRsp(pMsg, sStreamReaderInfo, buf, size, code, pRspStats);
  return code;
}

static int32_t vnodeProcessStreamVTableTagInfoReq(SVnode* pVnode, SRpcMsg* pMsg, SSTriggerPullRequestUnion* req,
                                                  SStreamTriggerReaderInfo*   sStreamReaderInfo,
                                                  SStreamReaderResponseStats* pRspStats) {
  int32_t                   code = 0;
  int32_t                   lino = 0;
  void*                     buf = NULL;
  size_t                    size = 0;
  SSDataBlock              *pBlock      = NULL;
  SArray                   *singleUid   = NULL;
  SArray                   *emptyCols   = NULL;
  SArray                   *tagOnly     = NULL;
  SSHashObj                *uid2Result  = NULL;
  SVTableResolveResult     *pRes        = NULL;
  SMetaReader               metaReader  = {0};
  bool                      metaReaderInited = false;
  int8_t                    vtableType = 0;
  char                      vtableName[TSDB_TABLE_NAME_LEN] = {0};
  int64_t streamId = req->base.streamId;
  stsDebug("vgId:%d %s start, ver:%"PRId64" uid:%"PRId64" cols_size:%d", TD_VID(pVnode), __func__,
           req->virTablePseudoColReq.ver, req->virTablePseudoColReq.uid,
           req->virTablePseudoColReq.cids ? (int)taosArrayGetSize(req->virTablePseudoColReq.cids) : -1);

  SArray* cols = req->virTablePseudoColReq.cids;
  STREAM_CHECK_NULL_GOTO(cols, terrno);

  // We still need metaReader for vtable name (cid == -1) and to assert table type.
  sStreamReaderInfo->storageApi.metaReaderFn.initReader(&metaReader, pVnode, META_READER_LOCK, &sStreamReaderInfo->storageApi.metaFn, 0);
  metaReaderInited = true;
  STREAM_CHECK_RET_GOTO(sStreamReaderInfo->storageApi.metaReaderFn.getTableEntryByVersionUid(&metaReader, req->virTablePseudoColReq.ver, req->virTablePseudoColReq.uid));
  STREAM_CHECK_CONDITION_GOTO(metaReader.me.type != TD_VIRTUAL_CHILD_TABLE && metaReader.me.type != TD_VIRTUAL_NORMAL_TABLE, TSDB_CODE_INVALID_PARA);
  vtableType = metaReader.me.type;
  tstrncpy(vtableName, metaReader.me.name, sizeof(vtableName));
  sStreamReaderInfo->storageApi.metaReaderFn.clearReader(&metaReader);
  metaReaderInited = false;

  STREAM_CHECK_RET_GOTO(createDataBlock(&pBlock));

  // A negative version already read the current root. For a single tbname there are no tags to resolve.
  // Versioned child requests still need the resolver's live-root check even when the old name is present.
  bool firstIsName = taosArrayGetSize(cols) > 0 && *(col_id_t*)taosArrayGet(cols, 0) == -1;
  bool latestNameOnly = req->virTablePseudoColReq.ver < 0 && taosArrayGetSize(cols) == 1 && firstIsName;
  if (vtableType == TD_VIRTUAL_NORMAL_TABLE || latestNameOnly) {
    STREAM_CHECK_CONDITION_GOTO(!firstIsName, TSDB_CODE_INVALID_PARA);
    SColumnInfoData idata =
        createColumnInfoData(TSDB_DATA_TYPE_BINARY, TSDB_TABLE_NAME_LEN + VARSTR_HEADER_SIZE, -1);
    STREAM_CHECK_RET_GOTO(blockDataAppendColInfo(pBlock, &idata));
    STREAM_CHECK_RET_GOTO(blockDataEnsureCapacity(pBlock, 1));
    pBlock->info.rows = 1;
    SColumnInfoData* pDst = taosArrayGet(pBlock->pDataBlock, 0);
    STREAM_CHECK_NULL_GOTO(pDst, terrno);
    STREAM_CHECK_RET_GOTO(varColSetVarData(pDst, 0, vtableName, strlen(vtableName), false));
  } else {
    // Virtual child table: resolve tags with shared routing and private ref results.
    singleUid = taosArrayInit(1, sizeof(int64_t));
    STREAM_CHECK_NULL_GOTO(singleUid, terrno);
    int64_t uidVal = req->virTablePseudoColReq.uid;
    STREAM_CHECK_NULL_GOTO(taosArrayPush(singleUid, &uidVal), terrno);

    emptyCols = taosArrayInit(0, sizeof(col_id_t));
    STREAM_CHECK_NULL_GOTO(emptyCols, terrno);

    // The pseudo-column request can carry cid==-1 for the vtable name; the
    // chain resolver only handles real tag cids, so pass a filtered copy.
    tagOnly = taosArrayInit(taosArrayGetSize(cols), sizeof(col_id_t));
    STREAM_CHECK_NULL_GOTO(tagOnly, terrno);
    for (size_t i = 0; i < taosArrayGetSize(cols); i++) {
      col_id_t cid = *(col_id_t *)taosArrayGet(cols, i);
      if (cid == -1) continue;
      STREAM_CHECK_NULL_GOTO(taosArrayPush(tagOnly, &cid), terrno);
    }

    // Share only the reader's db -> vgroup routing map. The resolver uses a
    // private tblRefCache and returns a caller-owned result hash, leaving
    // the reader's tblRefCache and uid2Result untouched. Passing NULL here used
    // to disable that map as well and made every pseudo-column request re-issue
    // TDMT_MND_GET_DB_INFO to mnode for the same db.
    code = streamResolveVTableRefChain(pVnode, sStreamReaderInfo->vtbCache, sStreamReaderInfo,
                                       req->virTablePseudoColReq.ver,
                                       singleUid, emptyCols, tagOnly, &uid2Result, 0);
    taosArrayDestroy(tagOnly); tagOnly = NULL;
    STREAM_CHECK_RET_GOTO(code);

    SVTableResolveResult **pp = (SVTableResolveResult **)tSimpleHashGet(uid2Result, &uidVal, sizeof(uidVal));
    if (pp == NULL || *pp == NULL) {
      // H2 v0.5: A returned 0 but the uid has no entry in uid2Result. This
      // happens only when the top-level uid was missing from local meta
      // (vtable dropped concurrently). PSEUDO_COL is single-uid and has no
      // partial-success semantic, so propagate as REF_TABLE_NOT_EXIST.
      code = TSDB_CODE_STREAM_VTB_REF_TABLE_NOT_EXIST;
      goto end;
    }
    pRes = *pp;

    // Append column metadata according to caller-requested cids.
    for (size_t i = 0; i < taosArrayGetSize(cols); i++){
      col_id_t cid = *(col_id_t*)taosArrayGet(cols, i);
      if (cid == -1) {
        SColumnInfoData idata =
            createColumnInfoData(TSDB_DATA_TYPE_BINARY, TSDB_TABLE_NAME_LEN + VARSTR_HEADER_SIZE, -1);
        STREAM_CHECK_RET_GOTO(blockDataAppendColInfo(pBlock, &idata));
        continue;
      }
      STagValue **ppv = (pRes->tagMap == NULL) ? NULL : (STagValue **)tSimpleHashGet(pRes->tagMap, &cid, sizeof(cid));
      if (ppv == NULL || *ppv == NULL) {
        SColumnInfoData idata = createColumnInfoData(TSDB_DATA_TYPE_NULL, CHAR_BYTES, cid);
        STREAM_CHECK_RET_GOTO(blockDataAppendColInfo(pBlock, &idata));
        continue;
      }
      STagValue *v = *ppv;
      // tDataTypes is indexed by type, so a type carried by a resolve response must be
      // range-checked before it is used as a width source. Report it with its own context:
      // the shared tail log only knows the line, not which cid broke the block.
      if (IS_INVALID_TYPE(v->type)) {
        stsError("vgId:%d pseudo col cid:%d has invalid type:%d nLen:%d", TD_VID(pVnode), (int32_t)cid,
                 (int32_t)v->type, v->nLen);
        code = TSDB_CODE_INVALID_MSG;
        lino = __LINE__;
        goto end;
      }
      // A variable-length column must be able to hold the string header plus the payload:
      // deriving the width from the raw value length alone produced columns narrower than
      // VARSTR_HEADER_SIZE (a 1-byte ref TAG became bytes=1), which the block decoder on the
      // reader side rejects as TSDB_CODE_INVALID_MSG. Reserving exactly header + payload is
      // enough because the decoder never compares the width of a variable-length column
      // against its schema, it only requires bytes >= header.
      int32_t          header = IS_STR_DATA_BLOB(v->type) ? BLOBSTR_HEADER_SIZE : VARSTR_HEADER_SIZE;
      int32_t          bytes  = IS_VAR_DATA_TYPE(v->type) ? (v->nLen > 0 ? v->nLen : 0) + header
                                                          : (v->nLen > 0 ? v->nLen : tDataTypes[v->type].bytes);
      SColumnInfoData  idata  = createColumnInfoData(v->type, bytes, cid);
      stsDebug("vgId:%d pseudo col cid:%d type:%d nLen:%d bytes:%d", TD_VID(pVnode), (int32_t)cid, (int32_t)v->type,
               v->nLen, bytes);
      STREAM_CHECK_RET_GOTO(blockDataAppendColInfo(pBlock, &idata));
    }

    STREAM_CHECK_RET_GOTO(blockDataEnsureCapacity(pBlock, 1));
    pBlock->info.rows = 1;

    for (size_t i = 0; i < taosArrayGetSize(pBlock->pDataBlock); i++){
      SColumnInfoData* pDst = taosArrayGet(pBlock->pDataBlock, i);
      STREAM_CHECK_NULL_GOTO(pDst, terrno);

      if (pDst->info.colId == -1) {
        STREAM_CHECK_RET_GOTO(varColSetVarData(pDst, 0, vtableName, strlen(vtableName), false));
        continue;
      }
      if (pDst->info.type == TSDB_DATA_TYPE_NULL) {
        STREAM_CHECK_RET_GOTO(colDataSetVal(pDst, 0, NULL, true));
        continue;
      }

      STagValue **ppv = (STagValue **)tSimpleHashGet(pRes->tagMap, &pDst->info.colId, sizeof(pDst->info.colId));
      if (ppv == NULL || *ppv == NULL || (*ppv)->pData == NULL) {
        STREAM_CHECK_RET_GOTO(colDataSetVal(pDst, 0, NULL, true));
        continue;
      }
      if (IS_VAR_DATA_TYPE(pDst->info.type) && pDst->info.type != TSDB_DATA_TYPE_JSON) {
        STREAM_CHECK_RET_GOTO(varColSetVarData(pDst, 0, (*ppv)->pData, (*ppv)->nLen, false));
      } else {
        STREAM_CHECK_RET_GOTO(colDataSetVal(pDst, 0, (*ppv)->pData, false));
      }
    }
  }

  stsDebug("vgId:%d %s get result rows:%" PRId64, TD_VID(pVnode), __func__, pBlock->info.rows);
  printDataBlock(pBlock, __func__, "", streamId, ((SStreamTask*)sStreamReaderInfo->pTask)->charsetCxt);
  STREAM_CHECK_RET_GOTO(buildRsp(pBlock, &buf, &size));

end:
  if(size == 0){
    code = TSDB_CODE_STREAM_NO_DATA;
  }
  if (singleUid != NULL) taosArrayDestroy(singleUid);
  if (emptyCols != NULL) taosArrayDestroy(emptyCols);
  if (tagOnly   != NULL) taosArrayDestroy(tagOnly);
  tSimpleHashCleanup(uid2Result);
  if (metaReaderInited) {
    sStreamReaderInfo->storageApi.metaReaderFn.clearReader(&metaReader);
  }
  STREAM_PRINT_LOG_END(code, lino);
  sendTriggerPullRsp(pMsg, sStreamReaderInfo, buf, size, code, pRspStats);
  blockDataDestroy(pBlock);
  return code;
}

static bool vnodeDimensionReaderPlanSupported(const SSubplan* pPlan) {
  if (pPlan == NULL || pPlan->pNode == NULL || pPlan->subplanType != SUBPLAN_TYPE_SCAN || pPlan->dynTbname ||
      pPlan->pVTables != NULL || LIST_LENGTH(pPlan->pSubQ) || LIST_LENGTH(pPlan->pChildren) ||
      nodeType(pPlan->pNode) != QUERY_NODE_PHYSICAL_PLAN_TABLE_SCAN)
    return false;
  const STableScanPhysiNode* pTable = (const STableScanPhysiNode*)pPlan->pNode;
  const SScanPhysiNode*      pScan = &pTable->scan;
  return pScan->uid != 0 &&
         (pScan->tableType == TSDB_SUPER_TABLE || pScan->tableType == TSDB_CHILD_TABLE ||
          pScan->tableType == TSDB_NORMAL_TABLE) &&
         !pScan->virtualStableScan && !pScan->useTriggerTableList && !pScan->node.dynamicOp &&
         !LIST_LENGTH(pScan->node.pChildren) && pScan->node.pLimit == NULL && pScan->node.pSlimit == NULL &&
         LIST_LENGTH(pScan->pScanCols) > 0 && pTable->scanSeq[0] == 1 && pTable->scanSeq[1] == 0 &&
         pTable->ratio == 1 && pTable->scanRange.skey <= pTable->scanRange.ekey && pTable->pTimeRange == NULL &&
         pTable->pExtTimeRange == NULL && pTable->pExtScanRange == NULL && pTable->interval == 0 &&
         pTable->sliding == 0 && pTable->pDynamicScanFuncs == NULL;
}

static int32_t vnodeCompareDimensionGid(const void* lhs, const void* rhs) {
  uint64_t left = *(const uint64_t*)lhs, right = *(const uint64_t*)rhs;
  return left < right ? -1 : left > right;
}

static int32_t vnodeInstallDimensionBatch(SStreamTriggerReaderCalcInfo* pCalc, SResFetchReq* pReq) {
  SStreamReaderDimensionBatch* pBatch = &pCalc->dimensionBatch;
  pBatch->installed = true;
  pBatch->reuseReader = pReq->reuseReader;
  TSWAP(pBatch->runtime, *pReq->pStRtFuncInfo);
  pBatch->pGroupOrder = taosArrayInit(tSimpleHashGetSize(pBatch->runtime.pGroupCalcInfos), sizeof(uint64_t));
  if (pBatch->pGroupOrder == NULL) return terrno;
  int32_t iter = 0;
  void*   pGroup = NULL;
  while ((pGroup = tSimpleHashIterate(pBatch->runtime.pGroupCalcInfos, pGroup, &iter)) != NULL) {
    size_t          keyLen = 0;
    const uint64_t* pGid = tSimpleHashGetKey(pGroup, &keyLen);
    if (pGid == NULL || keyLen != sizeof(*pGid) || *pGid == 0) return TSDB_CODE_INVALID_PARA;
    if (taosArrayPush(pBatch->pGroupOrder, pGid) == NULL) return terrno;
  }
  taosArraySort(pBatch->pGroupOrder, vnodeCompareDimensionGid);
  int32_t code = tProjectStreamCalcContextForAllGroups(pBatch->runtime.pContextPolicy, pBatch->runtime.pAncestorContext,
                                                       &pBatch->pContextViews);
  if (code != TSDB_CODE_SUCCESS) return code;
  // gid is the first member of a group view; use the same unsigned order as Runner.
  taosArraySort(pBatch->pContextViews, vnodeCompareDimensionGid);
  return TSDB_CODE_SUCCESS;
}

static bool vnodeDimensionGroupMissing(int32_t code) {
  return code == TSDB_CODE_PAR_TABLE_NOT_EXIST || code == TSDB_CODE_TDB_TABLE_NOT_EXIST;
}

static int32_t vnodeExecDimensionReaderBatch(SStreamTriggerReaderCalcInfo* pCalc, SReadHandle* handle,
                                             const SResFetchReq* pReq, SArray* pResults, bool* pHasNext) {
  SStreamReaderDimensionBatch* pBatch = &pCalc->dimensionBatch;
  int64_t                      rows = 0, bytes = 0;
  *pHasNext = true;
  while (pBatch->groupIndex < taosArrayGetSize(pBatch->pGroupOrder)) {
    uint64_t gid = *(uint64_t*)taosArrayGet(pBatch->pGroupOrder, pBatch->groupIndex);
    int32_t  code = TSDB_CODE_SUCCESS;
    if (!pBatch->groupStarted) {
      code = stReaderBindDimensionGroup(pCalc, gid);
      if (code != TSDB_CODE_SUCCESS) return code;
      handle->streamRtInfo = &pCalc->rtInfo;
      if (pCalc->pTaskInfo == NULL || !qNeedReset(pCalc->pTaskInfo)) {
        qDestroyTask(pCalc->pTaskInfo);
        pCalc->pTaskInfo = NULL;
        code = qCreateStreamExecTaskInfo(&pCalc->pTaskInfo, pCalc->calcScanPlan, handle, NULL,
                                         pCalc->fetchState.nodeId, pReq->taskId);
      } else {
        qSetStreamGen(pCalc->pTaskInfo, pCalc->rtInfo.funcInfo.streamGen);
        setTaskScalarExtraInfo(pCalc->pTaskInfo);
        code = qResetStreamDimensionScan(
            pCalc->pTaskInfo, handle,
            pBatch->reuseReader ? QUERY_TABLE_SCAN_RESET_REUSE_READER : QUERY_TABLE_SCAN_RESET_FRESH);
      }
      if (code != TSDB_CODE_SUCCESS && !vnodeDimensionGroupMissing(code)) return code;
      if (code == TSDB_CODE_SUCCESS) {
        code = qSetTaskId(pCalc->pTaskInfo, pReq->taskId, pReq->queryId);
        if (code != TSDB_CODE_SUCCESS) return code;
      }
      pBatch->groupStarted = true;
    }
    SSDataBlock* borrowed = NULL;
    if (code == TSDB_CODE_SUCCESS) {
      uint64_t elapsed = 0;
      qSetStreamGen(pCalc->pTaskInfo, pCalc->rtInfo.funcInfo.streamGen);
      setTaskScalarExtraInfo(pCalc->pTaskInfo);
      code = qExecTask(pCalc->pTaskInfo, &borrowed, &elapsed);
    }
    if (code != TSDB_CODE_SUCCESS && !vnodeDimensionGroupMissing(code)) return code;
    bool         eog = vnodeDimensionGroupMissing(code) || borrowed == NULL;
    SSDataBlock* owned = NULL;
    if (eog) {
      code = createDataBlock(&owned);
      if (code == TSDB_CODE_SUCCESS) code = qSetMultiGroupEogBlock(owned, gid);
    } else {
      if (borrowed->info.rows <= 0) return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
      code = createOneDataBlock(borrowed, true, &owned);
      if (code == TSDB_CODE_SUCCESS) owned->info.id.baseGId = gid;
    }
    if (code == TSDB_CODE_SUCCESS) {
      size_t blockBytes = blockDataGetSize(owned);
      if (blockBytes == SIZE_MAX) {
        code = terrno != TSDB_CODE_SUCCESS ? terrno : TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
      } else if (taosArrayPush(pResults, &owned) == NULL) {
        code = terrno;
      } else {
        rows += owned->info.rows;
        if (blockBytes >= (size_t)QUERY_EXEC_FETCH_MAX_BYTES) {
          bytes = QUERY_EXEC_FETCH_MAX_BYTES;
        } else {
          int64_t delta = (int64_t)blockBytes;
          bytes = bytes >= QUERY_EXEC_FETCH_MAX_BYTES - delta
                      ? QUERY_EXEC_FETCH_MAX_BYTES
                      : bytes + delta;
        }
      }
    }
    if (code != TSDB_CODE_SUCCESS) {
      blockDataDestroy(owned);
      return code;
    }
    if (eog) {
      ++pBatch->groupIndex;
      pBatch->groupStarted = false;
      // Broadcast's existing group transition preserves a static Reader's version range.
      pBatch->reuseReader = true;
    }
    if (rows >= QUERY_EXEC_FETCH_MAX_ROWS || bytes >= QUERY_EXEC_FETCH_MAX_BYTES ||
        taosArrayGetSize(pResults) >= QUERY_EXEC_FETCH_MAX_EVENTS)
      break;
  }
  *pHasNext = pBatch->groupIndex < taosArrayGetSize(pBatch->pGroupOrder);
  return TSDB_CODE_SUCCESS;
}

enum { STREAM_READER_RETAINED_FETCH_RESULTS = 64 };

static SArray* vnodeGetStreamFetchResults(SStreamTriggerReaderCalcInfo* owner) {
  if (owner->fetchResults == NULL) {
    owner->fetchResults = taosArrayInit(4, POINTER_BYTES);
    stTrace("created stream reader fetch result array, owner:%p", owner);
  }
  return owner->fetchResults;
}

static int32_t vnodeProcessStreamFetchMsg(SVnode* pVnode, SRpcMsg* pMsg, SQueueInfo* pInfo,
                                          SStreamReaderResponseStats* pRspStats) {
  int32_t                       code = 0;
  int32_t                       lino = 0;
  void*                         buf = NULL;
  size_t                        size = 0;
  void*                         taskAddr = NULL;
  void*                         pTask = NULL;
  SArray*                       pResList = NULL;
  bool                          hasNext = false;
  bool                          opParamTransferred = false;
  bool                          fetchStateTouched = false;
  bool                          dimensionResults = false;
  bool                          preparationClearOwnerRejected = false;
  SArray*                       readRanges = NULL;
  SStreamTriggerReaderCalcInfo  retired = {0};
  SStreamReaderFetchState       candidate = {0};
  SStreamTriggerReaderCalcInfo* sStreamReaderCalcInfo = NULL;
  SStreamTriggerReaderCalcInfo* pFetchOwner = NULL;
  SStreamReaderTask*            pReaderTask = NULL;
  SArray*                       calcInfoList = NULL;

  SResFetchReq req = {0};
  STREAM_CHECK_CONDITION_GOTO(tDeserializeSResFetchReq(pMsg->pCont, pMsg->contLen, &req) < 0,
                              TSDB_CODE_QRY_INVALID_INPUT);
  STREAM_CHECK_NULL_GOTO(req.pStRtFuncInfo, TSDB_CODE_INVALID_PARA);
  req.pStRtFuncInfo->curNodeId = TD_VID(pVnode);
  calcInfoList = (SArray*)qStreamGetReaderInfo(req.queryId, req.taskId, &taskAddr);
  STREAM_CHECK_NULL_GOTO(calcInfoList, terrno);

  STREAM_CHECK_CONDITION_GOTO(req.execId < 0, TSDB_CODE_INVALID_PARA);
  sStreamReaderCalcInfo = taosArrayGetP(calcInfoList, req.execId);
  STREAM_CHECK_NULL_GOTO(sStreamReaderCalcInfo, terrno);
  if (atomic_val_compare_exchange_8(&sStreamReaderCalcInfo->fetchInProgress, 0, 1) != 0) {
    pReaderTask = (SStreamReaderTask*)sStreamReaderCalcInfo->pTask;
    qDestroyOperatorParam(req.pOpParam);
    req.pOpParam = NULL;
    sStreamReaderCalcInfo = NULL;
    STREAM_CHECK_RET_GOTO(TSDB_CODE_QRY_IN_EXEC);
  }
  pFetchOwner = sStreamReaderCalcInfo;
  pReaderTask = (SStreamReaderTask*)sStreamReaderCalcInfo->pTask;
  pTask = pReaderTask;
  if ((stDebugFlag & DEBUG_TRACE) != 0 && req.pStRtFuncInfo->pStreamPesudoFuncVals != NULL) {
    const SSTriggerCalcParam* pParam =
        taosArrayGet(req.pStRtFuncInfo->pStreamPesudoFuncVals, req.pStRtFuncInfo->curIdx);
    if (pParam != NULL) {
      ST_TASK_TLOG("record=time_align_reader_fetch vgId=%d reader_task_id=%" PRIx64
                   " reset=%d window_count=%d window_index=%d "
                   "range_skey=%" PRId64 " range_ekey=%" PRId64,
                   TD_VID(pVnode), pReaderTask->task.taskId, req.reset,
                   (int32_t)taosArrayGetSize(req.pStRtFuncInfo->pStreamPesudoFuncVals),
                   req.pStRtFuncInfo->curIdx, pParam->wstart, pParam->wend);
    }
  }
  bool readerFetch = req.pStRtFuncInfo->isMultiGroupCalc && req.pOpParam == NULL &&
                     (req.readerDimensionBatch || req.pStRtFuncInfo->curGrpRead != NULL);
  bool continuation =
      !req.reset &&
      (req.readerFetchId != 0 || sStreamReaderCalcInfo->fetchState.enabled ||
       (req.pStRtFuncInfo->isMultiGroupCalc && req.pOpParam == NULL && req.pStRtFuncInfo->pGroupCalcInfos == NULL));
  if (continuation) {
    STREAM_CHECK_RET_GOTO(stReaderCheckFetchContinuation(sStreamReaderCalcInfo, &req, TD_VID(pVnode)));
  } else {
    STREAM_CHECK_CONDITION_GOTO(req.readerFetchId != 0 && (!req.reset || !readerFetch), TSDB_CODE_INVALID_MSG);
    STREAM_CHECK_CONDITION_GOTO(req.reset && readerFetch && req.readerFetchId == 0, TSDB_CODE_INVALID_MSG);
    STREAM_CHECK_CONDITION_GOTO(
        req.pStRtFuncInfo->isMultiGroupCalc && req.pOpParam == NULL && req.pStRtFuncInfo->pGroupCalcInfos == NULL,
        TSDB_CODE_INVALID_MSG);
    if (req.readerDimensionBatch) {
      STREAM_CHECK_CONDITION_GOTO(!req.readerGroupMode || req.dynTbname || req.pOpParam != NULL,
                                  TSDB_CODE_INVALID_MSG);
      STREAM_CHECK_RET_GOTO(
          tValidateStreamDimensionReaderContext(req.pStRtFuncInfo, sStreamReaderCalcInfo->requiresContextPolicy));
      STREAM_CHECK_RET_GOTO(stReaderEnsureCalcAst(sStreamReaderCalcInfo));
      STREAM_CHECK_CONDITION_GOTO(!vnodeDimensionReaderPlanSupported(sStreamReaderCalcInfo->calcAst),
                                  TSDB_CODE_INVALID_MSG);
    }
    if (req.pStRtFuncInfo->isMultiGroupCalc && req.pStRtFuncInfo->curGrpRead != NULL) {
      STREAM_CHECK_RET_GOTO(stValidateNodeGroupReadBindings(req.pStRtFuncInfo, TD_VID(pVnode)));
    }
    STREAM_CHECK_RET_GOTO(tAdmitStreamContext(req.pStRtFuncInfo->pContextPolicy, req.pStRtFuncInfo->pAncestorContext,
                                              sStreamReaderCalcInfo->requiresContextPolicy));
  }

  // Invalid or stale FETCH requests must not pay for parsing and retaining a
  // slot-private AST that no physical read will use.
  STREAM_CHECK_RET_GOTO(stReaderEnsureCalcAst(sStreamReaderCalcInfo));
  pReaderTask = (SStreamReaderTask*)sStreamReaderCalcInfo->pTask;
  pTask = pReaderTask;
  ENodeType scanType = nodeType(sStreamReaderCalcInfo->calcAst->pNode);
  bool      reuseReader = req.reuseReader && (scanType == QUERY_NODE_PHYSICAL_PLAN_TABLE_SCAN ||
                                         scanType == QUERY_NODE_PHYSICAL_PLAN_TABLE_MERGE_SCAN);
  ST_TASK_DLOG("vgId:%d %s start, execId:%d, reset:%d, pTaskInfo:%p, scan type:%d", TD_VID(pVnode), __func__,
               req.execId, req.reset, sStreamReaderCalcInfo->pTaskInfo, scanType);

  if (reuseReader && (sStreamReaderCalcInfo->pTaskInfo == NULL || !qNeedReset(sStreamReaderCalcInfo->pTaskInfo))) {
    code = TSDB_CODE_INVALID_PARA;
    goto end;
  }

  if (req.reset && req.readerDimensionBatch) {
    // Owner rejection must leave the previous batch and its runtime intact.
    code = qClearStreamDimensionPreparation(sStreamReaderCalcInfo->pTaskInfo);
    preparationClearOwnerRejected = code == TSDB_CODE_QRY_IN_EXEC;
    STREAM_CHECK_RET_GOTO(code);
  }
  if (req.reset && !req.readerDimensionBatch) qFinishReaderGroupRead(sStreamReaderCalcInfo->pTaskInfo);

  if (req.readerDimensionBatch) {
    dimensionResults = true;
    fetchStateTouched = true;
    if (req.reset) {
      stReaderCaptureFetchState(&candidate, &req, TD_VID(pVnode));
      retired.dimensionBatch = sStreamReaderCalcInfo->dimensionBatch;
      retired.rtInfo.funcInfo = sStreamReaderCalcInfo->rtInfo.funcInfo;
      memset(&sStreamReaderCalcInfo->dimensionBatch, 0, sizeof(sStreamReaderCalcInfo->dimensionBatch));
      memset(&sStreamReaderCalcInfo->rtInfo.funcInfo, 0, sizeof(sStreamReaderCalcInfo->rtInfo.funcInfo));
      sStreamReaderCalcInfo->fetchState = candidate;
      sStreamReaderCalcInfo->readerGroupModeSet = true;
      sStreamReaderCalcInfo->readerGroupRequested = true;
      sStreamReaderCalcInfo->readerGroupAccepted = true;
      sStreamReaderCalcInfo->readerParamsReleased = false;
      sStreamReaderCalcInfo->readerHasPendingOutput = false;
      STREAM_CHECK_RET_GOTO(vnodeInstallDimensionBatch(sStreamReaderCalcInfo, &req));
    }
    sStreamReaderCalcInfo->rtInfo.execId = req.execId;
    SReadHandle handle = {
        .vnode = pVnode, .pMsgCb = &pVnode->msgCb, .pWorkerCb = pInfo->workerCb, .cacheSttStatis = true};
    initStorageAPI(&handle.api);
    pResList = vnodeGetStreamFetchResults(pFetchOwner);
    STREAM_CHECK_NULL_GOTO(pResList, terrno);
    code = vnodeExecDimensionReaderBatch(sStreamReaderCalcInfo, &handle, &req, pResList, &hasNext);
    if (code == TSDB_CODE_SUCCESS && !hasNext) {
      code = qClearStreamDimensionPreparation(sStreamReaderCalcInfo->pTaskInfo);
      preparationClearOwnerRejected = code == TSDB_CODE_QRY_IN_EXEC;
    }
    goto end;
  }

  if (!req.reset) {
    STREAM_CHECK_RET_GOTO(stReaderSetGroupOutputMode(sStreamReaderCalcInfo, &req));
    if (stReaderCanSkipReleasedParams(sStreamReaderCalcInfo, &req)) goto end;
  }

  if (req.reset) {
    stReaderClearDimensionBatch(sStreamReaderCalcInfo);
    sStreamReaderCalcInfo->readerHasPendingOutput = false;
    if (readerFetch) stReaderCaptureFetchState(&candidate, &req, TD_VID(pVnode));
    stReaderInvalidateFetchState(sStreamReaderCalcInfo);
    sStreamReaderCalcInfo->fetchState.enabled = candidate.enabled;
    fetchStateTouched = true;
    sStreamReaderCalcInfo->rtInfo.execId = req.execId;
    sStreamReaderCalcInfo->readerGroupModeSet = false;
    sStreamReaderCalcInfo->readerGroupAccepted = false;
    int64_t uid = 0;
    if (req.dynTbname && !req.pStRtFuncInfo->isMultiGroupCalc) {
      SArray* vals = req.pStRtFuncInfo->pStreamPartColVals;
      for (int32_t i = 0; i < taosArrayGetSize(vals); ++i) {
        SStreamGroupValue* pValue = taosArrayGet(vals, i);
        if (pValue != NULL && pValue->isTbname) {
          uid = pValue->uid;
          break;
        }
      }
    }
    
    SReadHandle handle = {0};
    handle.vnode = pVnode;
    handle.pMsgCb = &pVnode->msgCb;
    handle.pWorkerCb = pInfo->workerCb;
    handle.uid = uid;
    handle.cacheSttStatis = true;

    initStorageAPI(&handle.api);
    SPhysiNode* pScanNode = sStreamReaderCalcInfo->calcAst->pNode;
    // Virtual-table partial aggregates execute with their source scan in one
    // Reader. Evaluate that scan's runtime bounds before creating the task.
    if (QUERY_NODE_PHYSICAL_PLAN_HASH_AGG == scanType && LIST_LENGTH(pScanNode->pChildren) == 1) {
      pScanNode = (SPhysiNode*)nodesListGetNode(pScanNode->pChildren, 0);
    }
    if (QUERY_NODE_PHYSICAL_PLAN_TABLE_SCAN == nodeType(pScanNode) ||
        QUERY_NODE_PHYSICAL_PLAN_TABLE_MERGE_SCAN == nodeType(pScanNode)) {
      STimeRangeNode* node = (STimeRangeNode*)((STableScanPhysiNode*)pScanNode)->pTimeRange;
      if (node && ((STableScanPhysiNode*)pScanNode)->alignSourceRange && !req.pStRtFuncInfo->withExternalWindow) {
        STREAM_CHECK_RET_GOTO(streamCalcClosedWinTimeRange(node, req.pStRtFuncInfo, &handle.winRange));
        handle.winRangeValid = true;
      } else if (node != NULL) {
        STREAM_CHECK_RET_GOTO(processCalaTimeRange(sStreamReaderCalcInfo, &req, node, &handle, false, TD_VID(pVnode),
                                                   req.readerGroupMode ? &readRanges : NULL));
      } else {
        ST_TASK_DLOG("vgId:%d %s no scan time range node", TD_VID(pVnode), __func__);
      }

      node = (STimeRangeNode*)((STableScanPhysiNode*)pScanNode)->pExtTimeRange;
      if (node != NULL) {
        STREAM_CHECK_RET_GOTO(
            processCalaTimeRange(sStreamReaderCalcInfo, &req, node, &handle, true, TD_VID(pVnode), NULL));
      } else {
        ST_TASK_DLOG("vgId:%d %s no interp time range node", TD_VID(pVnode), __func__);
      }
    }

    if (nodeType(pScanNode) == QUERY_NODE_PHYSICAL_PLAN_TABLE_SCAN &&
        ((STableScanPhysiNode*)pScanNode)->alignSeedMode && req.pOpParam && !req.pStRtFuncInfo->isMultiGroupCalc) {
      // A single window interleaves fetches for different source tables. Each fetch resets the Reader task.
      const SStreamRuntimeFuncInfo* prev = &sStreamReaderCalcInfo->rtInfo.funcInfo;
      const SStreamRuntimeFuncInfo* next = req.pStRtFuncInfo;
      handle.keepVtableAlignSeeds = prev->sessionId == next->sessionId && prev->streamGen == next->streamGen &&
                                    prev->curIdx == next->curIdx && prev->groupId == next->groupId;
    }
    TSWAP(sStreamReaderCalcInfo->rtInfo.funcInfo, *req.pStRtFuncInfo);
    sStreamReaderCalcInfo->readerParamsReleased = false;
    sStreamReaderCalcInfo->rtInfo.funcInfo.hasPlaceHolder = sStreamReaderCalcInfo->hasPlaceHolder;
    handle.streamRtInfo = &sStreamReaderCalcInfo->rtInfo;

    if (sStreamReaderCalcInfo->pTaskInfo == NULL || !qNeedReset(sStreamReaderCalcInfo->pTaskInfo)) {
      qDestroyTask(sStreamReaderCalcInfo->pTaskInfo);
      STREAM_CHECK_RET_GOTO(qCreateStreamExecTaskInfo(
          &sStreamReaderCalcInfo->pTaskInfo, sStreamReaderCalcInfo->calcScanPlan, &handle, NULL,
          TD_VID(pVnode), req.taskId));
    } else {
      // Must set scalar extra BEFORE reset: qResetTableScan rebuilds the table
      // list which evaluates TagCond (RemoteValueList scalar subquery).  The
      // thread-local gTaskScalarExtra.pSubJobCtx must point to THIS task's
      // context so that sendFetchRemoteNodeReq uses the correct execId for
      // routing to the right non-topTask exec slot.
      qSetStreamGen(sStreamReaderCalcInfo->pTaskInfo, sStreamReaderCalcInfo->rtInfo.funcInfo.streamGen);
      setTaskScalarExtraInfo(sStreamReaderCalcInfo->pTaskInfo);
      EQueryTableScanResetMode resetMode =
          reuseReader ? QUERY_TABLE_SCAN_RESET_REUSE_READER : QUERY_TABLE_SCAN_RESET_FRESH;
      code = qResetTableScan(sStreamReaderCalcInfo->pTaskInfo, &handle, resetMode);
      STREAM_CHECK_RET_GOTO(code);
    }

    STREAM_CHECK_RET_GOTO(qSetTaskId(sStreamReaderCalcInfo->pTaskInfo, req.taskId, req.queryId));
    STREAM_CHECK_RET_GOTO(stReaderSetGroupOutputMode(sStreamReaderCalcInfo, &req));
    if (sStreamReaderCalcInfo->readerGroupAccepted) {
      STREAM_CHECK_RET_GOTO(qInstallReaderTableRanges(sStreamReaderCalcInfo->pTaskInfo, readRanges));
    }
    sStreamReaderCalcInfo->fetchState = candidate;
    ST_TASK_DLOG("vgId:%d Reader group output requested:%d accepted:%d, scan type:%d execId:%d", TD_VID(pVnode),
                 req.readerGroupMode, sStreamReaderCalcInfo->readerGroupAccepted, scanType, req.execId);
  }

  const bool hasOpParam = req.pOpParam != NULL;
  fetchStateTouched = true;
  sStreamReaderCalcInfo->rtInfo.execId = req.execId;
  if (hasOpParam) {
    qUpdateOperatorParam(sStreamReaderCalcInfo->pTaskInfo, (void*)req.pOpParam);
    // qUpdateOperatorParam() takes ownership or destroys the parameter.
    req.pOpParam = NULL;
  }

  qSetStreamGen(sStreamReaderCalcInfo->pTaskInfo, sStreamReaderCalcInfo->rtInfo.funcInfo.streamGen);

  pResList = vnodeGetStreamFetchResults(pFetchOwner);
  STREAM_CHECK_NULL_GOTO(pResList, terrno);
  uint64_t ts = 0;
  // Stream fetches enter via vnode worker threads that may not have
  // initialized the thread_local gTaskScalarExtra for this task.  Without
  // this, scalar subqueries embedded in the operator (e.g. WHERE ts >=
  // (SELECT last_row(ts) FROM ref)) fail with "no subJob ctx" on whichever
  // event happens to land on a fresh worker thread.
  setTaskScalarExtraInfo(sStreamReaderCalcInfo->pTaskInfo);
  code = qExecTaskOpt(sStreamReaderCalcInfo->pTaskInfo, pResList, &ts, &hasNext, NULL, hasOpParam);
  STREAM_CHECK_RET_GOTO(code);
  if ((stDebugFlag & DEBUG_TRACE) != 0) {
    uint64_t responseRows = 0;
    for (int32_t i = 0; i < taosArrayGetSize(pResList); ++i) {
      SSDataBlock* pBlock = taosArrayGetP(pResList, i);
      if (pBlock != NULL) responseRows += pBlock->info.rows;
    }
    ST_TASK_TLOG("record=time_align_reader_fetch_result reader_task_id=%" PRIx64
                 " reset=%d response_rows=%" PRIu64 " has_next=%d",
                 pReaderTask->task.taskId, req.reset, responseRows, hasNext);
  }
  stReaderRecordFetchResult(sStreamReaderCalcInfo, hasNext);

  for(size_t i = 0; i < taosArrayGetSize(pResList); i++){
    SSDataBlock* pBlock = taosArrayGetP(pResList, i);
    if (pBlock == NULL) continue;
    printDataBlock(pBlock, __func__, "fetch", ((SStreamTask*)pTask)->streamId, ((SStreamTask*)pTask)->charsetCxt);
/*    
    if (sStreamReaderCalcInfo->rtInfo.funcInfo.withExternalWindow) {
      STREAM_CHECK_RET_GOTO(qStreamFilter(pBlock, sStreamReaderCalcInfo->pFilterInfo, NULL));
      printDataBlock(pBlock, __func__, "fetch filter", ((SStreamTask*)sStreamReaderInfo->pTask)->charsetCxt);
    }
*/    
  }

end: {
  bool          grouped = sStreamReaderCalcInfo != NULL && sStreamReaderCalcInfo->readerGroupAccepted;
  const int32_t rspCode =
      grouped ? (code == TSDB_CODE_SUCCESS
                     ? streamBuildGroupFetchRsp(pResList, hasNext, &buf, &size, pVnode->config.tsdbCfg.precision)
                     : code)
              : streamBuildFetchRsp(pResList, hasNext, &buf, &size, pVnode->config.tsdbCfg.precision);
  if (code == TSDB_CODE_SUCCESS) {
    code = rspCode;
    if (code == TSDB_CODE_SUCCESS) {
      addReaderResponseBlocks(pRspStats, pResList);
    }
  }
}

  if (fetchStateTouched && !preparationClearOwnerRejected && (code != TSDB_CODE_SUCCESS || !hasNext)) {
    if (!dimensionResults) qFinishReaderGroupRead(sStreamReaderCalcInfo->pTaskInfo);
    stReaderInvalidateFetchState(sStreamReaderCalcInfo);
  }
  if (fetchStateTouched && !dimensionResults && code == TSDB_CODE_SUCCESS && !hasNext &&
      !sStreamReaderCalcInfo->rtInfo.funcInfo.isMultiGroupCalc &&
      sStreamReaderCalcInfo->rtInfo.funcInfo.pStreamPesudoFuncVals != NULL &&
      qReleaseStreamReaderParams(sStreamReaderCalcInfo->pTaskInfo)) {
    sStreamReaderCalcInfo->readerParamsReleased = true;
    SSTriggerCalcParam* pTmp = taosArrayGet(sStreamReaderCalcInfo->tmpRtFuncInfo.pStreamPesudoFuncVals, 0);
    if (pTmp != NULL) memset(pTmp, 0, sizeof(*pTmp));
  }
  taosArrayDestroy(readRanges);
  if (dimensionResults && code != TSDB_CODE_SUCCESS && !preparationClearOwnerRejected) {
    stReaderClearDimensionBatch(sStreamReaderCalcInfo);
  }
  // Release the previous owner only after the executor has rebound or been destroyed.
  stReaderClearDimensionBatch(&retired);
  tDestroyStRtFuncInfo(&retired.rtInfo.funcInfo);
  if (fetchStateTouched && sStreamReaderCalcInfo->rtInfo.funcInfo.isMultiGroupCalc) {
    sStreamReaderCalcInfo->rtInfo.funcInfo.pStreamPesudoFuncVals = NULL;
    sStreamReaderCalcInfo->rtInfo.funcInfo.pStreamPartColVals = NULL;
  }

  if ((sStreamReaderCalcInfo == NULL || !sStreamReaderCalcInfo->readerGroupAccepted) &&
      (code == TSDB_CODE_PAR_TABLE_NOT_EXIST || code == TSDB_CODE_TDB_TABLE_NOT_EXIST)) {
    code = TDB_CODE_SUCCESS;
  }
  if (pReaderTask != NULL) {
    pRspStats->activeScanContexts = taosArrayGetSize(calcInfoList);
    pRspStats->activeScanContextsValid = true;
    int64_t nowMonoUs = streamTaskGetMonotonicUs();
    stReaderTaskRecordPullResult(pReaderTask, pRspStats, code, nowMonoUs, taosGetTimestampMs());
  }
  if (pResList != NULL) {
    if (dimensionResults) {
      taosArrayClearP(pResList, (FDelete)blockDataDestroy);
    } else {
      taosArrayClear(pResList);
    }
    if (pResList->capacity > STREAM_READER_RETAINED_FETCH_RESULTS) {
      taosArrayDestroy(pResList);
      pFetchOwner->fetchResults = NULL;
    }
  }

  STREAM_PRINT_LOG_END(code, lino);
  SRpcMsg rsp = {.msgType = TDMT_STREAM_FETCH_RSP, .info = pMsg->info, .pCont = buf, .contLen = size, .code = code};
  if (!opParamTransferred && req.pOpParam != NULL) {
    qDestroyOperatorParam(req.pOpParam);
    req.pOpParam = NULL;
  }
  tDestroySResFetchReq(&req);
  if (TDB_CODE_SUCCESS != code) {
    if (pTask != NULL) {
      ST_TASK_ELOG("vgId:%d %s failed, code:%d - %s", TD_VID(pVnode), __func__, code, tstrerror(code));
    } else {
      stError("vgId:%d %s failed, code:%d - %s", TD_VID(pVnode), __func__, code, tstrerror(code));
    }
  }
  if (pFetchOwner != NULL) atomic_store_8(&pFetchOwner->fetchInProgress, 0);
  streamReleaseTask(taskAddr);
  tmsgSendRsp(&rsp);
  return code;
}

#if defined(BUILD_TEST)
bool vnodeTestWalIsArchiveSubmit(const SWalCont* wCont) { return walIsArchiveSubmit(wCont); }

int32_t vnodeTestQueueChangedGroupRefresh(SStreamTriggerReaderInfo* reader, SArray* tables) {
  return queueChangedGroupColRefresh(reader, tables);
}

int32_t vnodeTestAppendWalGroupRefresh(SStreamTriggerReaderInfo* reader, SArray** infos, int32_t* consumed,
                                       bool requireAllVersions) {
  SArray* handles = NULL;
  int32_t code = appendWalMetaGroupColInfos(reader, NULL, infos, &handles, consumed, requireAllVersions);
  releaseWalMetaGroupInfos(reader, handles);
  return code;
}

int32_t vnodeTestValidateStateHistoryMembers(SStreamTriggerReaderInfo* reader, int64_t version,
                                            const SArray* groups, int64_t sessionId) {
  return validateStateHistoryMembers(reader->pVnode, reader, version, groups, sessionId);
}

int32_t vnodeTestReadHistoryTagEntry(SMetaReader* reader, int64_t version, tb_uid_t uid) {
  return readStreamTagEntry(reader, version, uid);
}

int32_t vnodeTestCacheHistoryTags(SStreamTriggerReaderInfo* reader, int64_t uid, int64_t version) {
  SHashObj* tags = taosHashInit(1, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT), false, HASH_NO_LOCK);
  if (tags == NULL) return terrno;
  taosHashSetFreeFp(tags, freeStreamTagSnapshot);
  int32_t code = cacheTagImpl(reader->pVnode, tags, reader->pExprInfoTriggerTag, reader->numOfExprTriggerTag,
                              &reader->storageApi, uid, version, true, 0, NULL, true);
  taosHashCleanup(tags);
  return code;
}

int32_t vnodeTestFillWalTags(SStreamTriggerReaderInfo* reader, int64_t uid, int64_t version,
                             bool strict, SSDataBlock* block) {
  SSTriggerWalNewRsp response = {0};
  SWalDataTarget target = {0};
  WalMetaResult meta = {0};
  SStreamWalDataSlice slice = {0};
  return finishWalDataTarget(reader, &response, NULL, block, uid, version, &target, &meta, &slice, 0, 1, strict);
}

int32_t vnodeTestProcessStreamFetchMsg(int32_t vgId, SRpcMsg* pMsg) {
  SVnode                     vnode = {0};
  SQueueInfo                 queueInfo = {0};
  SStreamReaderResponseStats stats = {0};
  vnode.config.vgId = vgId;
  vnode.config.tsdbCfg.precision = TSDB_TIME_PRECISION_MILLI;
  return vnodeProcessStreamFetchMsg(&vnode, pMsg, &queueInfo, &stats);
}
#endif

static int32_t checkStreamTriggerTable(SVnode* vnode, SStreamTriggerReaderInfo* reader) {
  SMeta* meta = vnode->pMeta;
  if (!meta || reader->uid == 0) return TSDB_CODE_SUCCESS;

  int64_t checked = atomic_load_64(&reader->triggerMetaGeneration);
  if (checked < 0) return TSDB_CODE_SUCCESS;
  // A virtual stream also deploys readers for its sources, potentially in other databases.
  if (!checked && reader->isVtableStream && reader->triggerAst && reader->triggerAst->pNode) {
    const SName* name = &((const STableScanPhysiNode*)reader->triggerAst->pNode)->scan.tableName;
    // The scan name does not include the account prefix in the vnode's database name.
    const char* dot = strchr(vnode->config.dbname, TS_PATH_DELIMITER[0]);
    if (strcmp(name->dbname, dot ? dot + 1 : vnode->config.dbname) != 0 ||
        (reader->tableType != TD_SUPER_TABLE && !vnodeTbNameInHashRange(vnode, name->tname))) {
      atomic_store_64(&reader->triggerMetaGeneration, -1);
      return TSDB_CODE_SUCCESS;
    }
  }

  // A transaction can commit a pending DROP without changing the UID index.
  int64_t generation = atomic_load_64(&meta->tableEntryGen) + 1;
  if (checked == generation && !metaHasPendingTxnEntries(meta)) return TSDB_CODE_SUCCESS;

  metaRLock(meta);
  int32_t code = tdbTbGet(meta->pUidIdx, &reader->uid, sizeof(reader->uid), NULL, NULL);
  if (code == TSDB_CODE_NOT_FOUND) {
    code = TSDB_CODE_STREAM_TRIGGER_TABLE_DROPPED;
  } else if (code == TSDB_CODE_SUCCESS) {
    code = validateStreamTableMember(meta, reader->uid, reader->suid);
    if (code == TSDB_CODE_PAR_TABLE_NOT_EXIST) code = TSDB_CODE_STREAM_TRIGGER_TABLE_DROPPED;
  }
  // An inconclusive read must not suppress the next poll, even at the same generation.
  bool verified = code == TSDB_CODE_SUCCESS && !metaHasPendingTxnEntries(meta);
  metaULock(meta);
  atomic_store_64(&reader->triggerMetaGeneration, verified ? generation : 0);
  return code;
}

static int32_t initTableList(SStreamTriggerReaderInfo* sStreamReaderInfo, SVnode* pVnode) {
  int32_t code = 0;
  void*   pTask = sStreamReaderInfo->pTask;
  taosRLockLatch(&sStreamReaderInfo->lock);
  bool initialized = sStreamReaderInfo->tableList.pTableList != NULL;
  taosRUnLockLatch(&sStreamReaderInfo->lock);
  if (initialized) return 0;
  taosWLockLatch(&sStreamReaderInfo->lock);
  if (sStreamReaderInfo->tableList.pTableList == NULL) {
    sStreamReaderInfo->pVnode = pVnode;
    initStorageAPI(&sStreamReaderInfo->storageApi);
    if (sStreamReaderInfo->requireLocalVtableRefs) {
      sStreamReaderInfo->storageApi.metaFn.resolveVTableTagChain = vnodeResolveLocalVTableTagChain;
    }
    code = initStreamTableListInfo(&sStreamReaderInfo->tableList,
                                   sStreamReaderInfo->isRollupReader ? UIDMAP_MULTI : UIDMAP_SINGLE);
    if (code == 0) {
      code = generateTablistForStreamReader(pVnode, sStreamReaderInfo);
      if (code != 0) {
        qStreamDestroyTableInfo(&sStreamReaderInfo->tableList);
      } else {
        if (sStreamReaderInfo->tableList.rollupPaths) ++sStreamReaderInfo->rollupRegistrationGeneration;
        sStreamReaderInfo->tableList.version = pVnode->state.applied;
        ST_TASK_DLOG("vgId:%d %s initialized table list, tables:%zu, version:%" PRId64, TD_VID(pVnode), __func__,
                     taosArrayGetSize(sStreamReaderInfo->tableList.pTableList), sStreamReaderInfo->tableList.version);
      }
    }
  }
  taosWUnLockLatch(&sStreamReaderInfo->lock);
  return code;
}

int32_t vnodeProcessStreamReaderMsg(SVnode* pVnode, SRpcMsg* pMsg, SQueueInfo *pInfo) {
  int32_t                   code = 0;
  int32_t                   lino = 0;
  SSTriggerPullRequestUnion req = {0};
  void*                     taskAddr = NULL;
  SStreamTriggerReaderInfo* sStreamReaderInfo = NULL;
  bool                      sendRsp = false;
  SStreamReaderResponseStats rspStats = {.requestStartMonoUs = streamTaskGetMonotonicUs()};

  vDebug("vgId:%d, msg:%p in stream reader queue is processing", pVnode->config.vgId, pMsg);
  if (!syncIsReadyForRead(pVnode->sync)) {
    vnodeRedirectRpcMsg(pVnode, pMsg, terrno);
    return 0;
  }

  if (pMsg->msgType == TDMT_STREAM_FETCH) {
    return vnodeProcessStreamFetchMsg(pVnode, pMsg, pInfo, &rspStats);
  } else if (pMsg->msgType == TDMT_STREAM_TRIGGER_PULL) {
    void*   pReq = POINTER_SHIFT(pMsg->pCont, sizeof(SMsgHead));
    int32_t len = pMsg->contLen - sizeof(SMsgHead);
    STREAM_CHECK_RET_GOTO(tDeserializeSTriggerPullRequest(pReq, len, &req));
    sStreamReaderInfo = qStreamGetReaderInfo(req.base.streamId, req.base.readerTaskId, &taskAddr);
    STREAM_CHECK_NULL_GOTO(sStreamReaderInfo, terrno);
    void* pTask = sStreamReaderInfo->pTask;
    ST_TASK_DLOG("vgId:%d %s start, type:%d, requestedStream:%" PRIx64 ", requestedTask:%" PRIx64
                 ", requestedSession:%" PRIx64 ", applied:%" PRIx64,
                 TD_VID(pVnode), __func__, req.base.type, req.base.streamId, req.base.readerTaskId,
                 req.base.sessionId, pVnode->state.applied);
    if (sStreamReaderInfo->isVtableStream && !atomic_load_8(&sStreamReaderInfo->vTableReady)) {
      switch (req.base.type) {
        case STRIGGER_PULL_TIME_ALIGN_RELEASE:
        case STRIGGER_PULL_TIME_ALIGN_DATA_CLOSE:
        case STRIGGER_PULL_SET_TABLE:
        case STRIGGER_PULL_GROUP_COL_VALUE_BATCH:
        case STRIGGER_PULL_GROUP_COL_VALUE:
        case STRIGGER_PULL_VTABLE_INFO:
        case STRIGGER_PULL_VTABLE_PSEUDO_COL:
        case STRIGGER_PULL_OTABLE_INFO:
          break;
        default:
          stWarn("vgId:%d virtual table reader is not ready, type:%d, streamId:%" PRIx64
                 ", readerTaskId:%" PRIx64 ", sessionId:%" PRIx64 ", set table is required",
                 TD_VID(pVnode), req.base.type, req.base.streamId, req.base.readerTaskId, req.base.sessionId);
          // A not-ready reader still exists; report it with a dedicated code so the trigger can
          // republish the binding instead of failing the whole stream as if the task were gone.
          if (req.base.type == STRIGGER_PULL_TIME_ALIGN_BOUND) {
            uint32_t* reason = rpcMallocCont(sizeof(*reason));
            if (reason != NULL) {
              *reason = htonl((uint32_t)TSDB_CODE_STREAM_TASK_NOT_READY);
              sendTriggerPullRsp(pMsg, sStreamReaderInfo, reason, sizeof(*reason), TSDB_CODE_STREAM_TASK_NOT_EXIST,
                                 &rspStats);
              sendRsp = true;
            }
          }
          STREAM_CHECK_RET_GOTO(req.base.supportsTaskNotReady ? TSDB_CODE_STREAM_TASK_NOT_READY
                                                             : TSDB_CODE_STREAM_TASK_NOT_EXIST);
      }
    }
    // Cleanup must finish even if the trigger disappeared after the last read.
    if (req.base.type != STRIGGER_PULL_TIME_ALIGN_RELEASE && req.base.type != STRIGGER_PULL_TIME_ALIGN_DATA_CLOSE) {
      STREAM_CHECK_RET_GOTO(checkStreamTriggerTable(pVnode, sStreamReaderInfo));
    }
    STREAM_CHECK_RET_GOTO(initTableList(sStreamReaderInfo, pVnode));
    if (req.base.timeAlignWalRound) STREAM_CHECK_RET_GOTO(beginTimeAlignWalRead(sStreamReaderInfo, &req.base));
    sendRsp = true;
    switch (req.base.type) {
      case STRIGGER_PULL_SET_TABLE:
        STREAM_CHECK_RET_GOTO(vnodeProcessStreamSetTableReq(pVnode, pMsg, &req, sStreamReaderInfo, &rspStats));
        break;
      case STRIGGER_PULL_LAST_TS:
        STREAM_CHECK_RET_GOTO(vnodeProcessStreamLastTsReq(pVnode, pMsg, &req, sStreamReaderInfo, &rspStats));
        break;
      case STRIGGER_PULL_FIRST_TS:
        if (req.firstTsReq.roundId) {
          STREAM_CHECK_RET_GOTO(vnodeProcessTimeAlignHistoryIndex(pVnode, pMsg, &req, sStreamReaderInfo, &rspStats));
        } else {
          STREAM_CHECK_RET_GOTO(vnodeProcessStreamFirstTsReq(pVnode, pMsg, &req, sStreamReaderInfo, &rspStats));
        }
        break;
      case STRIGGER_PULL_TSDB_META:
      case STRIGGER_PULL_TSDB_META_NEXT:
        if (req.tsdbMetaReq.roundId) {
          STREAM_CHECK_RET_GOTO(vnodeProcessTimeAlignHistoryIndex(pVnode, pMsg, &req, sStreamReaderInfo, &rspStats));
        } else {
          STREAM_CHECK_RET_GOTO(vnodeProcessStreamTsdbMetaReq(pVnode, pMsg, &req, sStreamReaderInfo, &rspStats));
        }
        break;
      case STRIGGER_PULL_TSDB_TS_DATA:
        if (sStreamReaderInfo->isVtableStream) {
          STREAM_CHECK_RET_GOTO(
              vnodeProcessStreamTsdbTsDataReqVTable(pVnode, pMsg, &req, sStreamReaderInfo, &rspStats));
        } else {
          STREAM_CHECK_RET_GOTO(
              vnodeProcessStreamTsdbTsDataReqNonVTable(pVnode, pMsg, &req, sStreamReaderInfo, &rspStats));
        }
        break;
      case STRIGGER_PULL_TSDB_TRIGGER_DATA:
      case STRIGGER_PULL_TSDB_TRIGGER_DATA_NEXT:
        STREAM_CHECK_RET_GOTO(vnodeProcessStreamTsdbTriggerDataReq(pVnode, pMsg, &req, sStreamReaderInfo, &rspStats));
        break;
      case STRIGGER_PULL_TSDB_CALC_DATA:
      case STRIGGER_PULL_TSDB_CALC_DATA_NEXT:
        STREAM_CHECK_RET_GOTO(vnodeProcessStreamTsdbCalcDataReq(pVnode, pMsg, &req, sStreamReaderInfo, &rspStats));
        break;
      case STRIGGER_PULL_TIME_ALIGN_BOUND:
      case STRIGGER_PULL_TIME_ALIGN_RELEASE:
      case STRIGGER_PULL_TIME_ALIGN_VALIDATE:
        STREAM_CHECK_RET_GOTO(
            vnodeProcessTimeAlignRound(pVnode, pMsg, &req.timeAlignRoundReq, sStreamReaderInfo, &rspStats));
        break;
      case STRIGGER_PULL_TIME_ALIGN_DATA:
      case STRIGGER_PULL_TIME_ALIGN_DATA_NEXT:
      case STRIGGER_PULL_TIME_ALIGN_DATA_CLOSE:
        STREAM_CHECK_RET_GOTO(vnodeProcessStreamTimeAlignDataReq(pVnode, pMsg, &req, sStreamReaderInfo, &rspStats));
        break;
      case STRIGGER_PULL_TSDB_DATA:
      case STRIGGER_PULL_TSDB_DATA_NEXT:
        STREAM_CHECK_RET_GOTO(vnodeProcessStreamTsdbVirtalDataReq(pVnode, pMsg, &req, sStreamReaderInfo, &rspStats));
        break;
      case STRIGGER_PULL_GROUP_COL_VALUE_BATCH:
        STREAM_CHECK_RET_GOTO(
            vnodeProcessStreamGroupBatch(pVnode, pMsg, req.groupColValueReq.gids, sStreamReaderInfo, &rspStats));
        break;
      case STRIGGER_PULL_GROUP_COL_VALUE:
        STREAM_CHECK_RET_GOTO(vnodeProcessStreamGroupColValueReq(pVnode, pMsg, &req, sStreamReaderInfo, &rspStats));
        break;
      case STRIGGER_PULL_VTABLE_INFO:
        STREAM_CHECK_RET_GOTO(vnodeProcessStreamVTableInfoReq(pVnode, pMsg, &req, sStreamReaderInfo, &rspStats));
        break;
      case STRIGGER_PULL_VTABLE_PSEUDO_COL:
        STREAM_CHECK_RET_GOTO(vnodeProcessStreamVTableTagInfoReq(pVnode, pMsg, &req, sStreamReaderInfo, &rspStats));
        break;
      case STRIGGER_PULL_OTABLE_INFO:
        STREAM_CHECK_RET_GOTO(vnodeProcessStreamOTableInfoReq(pVnode, pMsg, &req, sStreamReaderInfo, &rspStats));
        break;
      case STRIGGER_PULL_WAL_META_NEW:
      case STRIGGER_PULL_WAL_META_DATA_NEW: {
        // The response buffer and retry cache own their serialized bytes.
        taosWWaitLockLatch(&sStreamReaderInfo->walMetaBlockLock);
        if (req.base.type == STRIGGER_PULL_WAL_META_NEW) {
          code = vnodeProcessStreamWalMetaNewReq(pVnode, pMsg, &req,
                                                 sStreamReaderInfo, &rspStats);
        } else {
          code = vnodeProcessStreamWalMetaDataNewReq(pVnode, pMsg, &req,
                                                     sStreamReaderInfo,
                                                     &rspStats);
        }
        taosWUnLockLatch(&sStreamReaderInfo->walMetaBlockLock);
        STREAM_CHECK_RET_GOTO(code);
        break;
      }
      case STRIGGER_PULL_TIME_ALIGN_WAL_CHECK:
        STREAM_CHECK_RET_GOTO(vnodeCheckTimeAlignWal(pVnode, sStreamReaderInfo, pMsg, &req.walCheckReq, &rspStats));
        break;
      case STRIGGER_PULL_TIME_ALIGN_WAL_RANGE:
        STREAM_CHECK_RET_GOTO(
            vnodeCheckTimeAlignWalRange(pVnode, sStreamReaderInfo, pMsg, &req.walRangeReq, &rspStats));
        break;
      case STRIGGER_PULL_WAL_DATA_NEW:
        STREAM_CHECK_RET_GOTO(vnodeProcessStreamWalDataNewReq(pVnode, pMsg, &req, sStreamReaderInfo, &rspStats));
        break;
      case STRIGGER_PULL_WAL_CALC_DATA_NEW:
        STREAM_CHECK_RET_GOTO(vnodeProcessStreamWalCalcDataNewReq(pVnode, pMsg, &req, sStreamReaderInfo, &rspStats));
        break;
      default:
        ST_TASK_ELOG("unknown inner message type:%d in stream reader queue", req.base.type);
        sendRsp = false;
        STREAM_CHECK_RET_GOTO(TSDB_CODE_APP_ERROR);
    }
  } else {
    vError("unknown msg type:%d in stream reader queue", pMsg->msgType);
    STREAM_CHECK_RET_GOTO(TSDB_CODE_APP_ERROR);
  }
end:
  if (!sendRsp && code != 0 && sStreamReaderInfo != NULL &&
      (req.base.type == STRIGGER_PULL_WAL_META_NEW || req.base.type == STRIGGER_PULL_WAL_META_DATA_NEW)) {
    taosWWaitLockLatch(&sStreamReaderInfo->walMetaBlockLock);
    discardIdleReaderWalMeta(sStreamReaderInfo, sStreamReaderInfo->metaBlock, code);
    taosWUnLockLatch(&sStreamReaderInfo->walMetaBlockLock);
  }
  tDestroySTriggerPullRequest(&req);
  STREAM_PRINT_LOG_END(code, lino);
  if (!sendRsp) {
    if (pMsg->msgType == TDMT_STREAM_TRIGGER_PULL) {
      if (code == TSDB_CODE_STREAM_ROLLUP_ILLEGAL_PATH) {
        sendTriggerPullRsp(pMsg, sStreamReaderInfo, NULL, 0, code, &rspStats);
      } else {
        sendTriggerPullRsp(pMsg, sStreamReaderInfo, pMsg->info.rsp, pMsg->info.rspLen, code, &rspStats);
      }
    } else {
      SRpcMsg rsp = {
          .code = code,
          .pCont = pMsg->info.rsp,
          .contLen = pMsg->info.rspLen,
          .info = pMsg->info,
      };
      tmsgSendRsp(&rsp);
    }
  }
  streamReleaseTask(taskAddr);
  return code;
}
