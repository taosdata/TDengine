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

#ifndef _TD_VNODE_TQ_H_
#define _TD_VNODE_TQ_H_

#include "vnodeInt.h"

#include "executor.h"
#include "os.h"
#include "thash.h"
#include "tmsg.h"
#include "tqueue.h"
#include "trpc.h"
#include "ttimer.h"
#include "wal.h"

#ifdef __cplusplus
extern "C" {
#endif

// clang-format off
#define tqFatal(...) do { if (tqDebugFlag & DEBUG_FATAL) { taosPrintLog("TQ  FATAL ", DEBUG_FATAL, 255,         __VA_ARGS__); }} while(0)
#define tqError(...) do { if (tqDebugFlag & DEBUG_ERROR) { taosPrintLog("TQ  ERROR ", DEBUG_ERROR, 255,         __VA_ARGS__); }} while(0)
#define tqWarn(...)  do { if (tqDebugFlag & DEBUG_WARN)  { taosPrintLog("TQ  WARN  ", DEBUG_WARN,  255,         __VA_ARGS__); }} while(0)
#define tqInfo(...)  do { if (tqDebugFlag & DEBUG_INFO)  { taosPrintLog("TQ  INFO  ", DEBUG_INFO,  255,         __VA_ARGS__); }} while(0)
#define tqDebug(...) do { if (tqDebugFlag & DEBUG_DEBUG) { taosPrintLog("TQ  DEBUG ", DEBUG_DEBUG, tqDebugFlag, __VA_ARGS__); }} while(0)
#define tqTrace(...) do { if (tqDebugFlag & DEBUG_TRACE) { taosPrintLog("TQ  TRACE ", DEBUG_TRACE, tqDebugFlag, __VA_ARGS__); }} while(0)
// clang-format on

#define IS_OFFSET_RESET_TYPE(_t)  ((_t) < 0)

// tqExec handle types
typedef struct {
  char* qmsg;  // SubPlanToString
  SSchemaWrapper pSW;
} STqExecCol;

typedef struct {
  int64_t suid;
  char*   qmsg;  // SubPlanToString
  SNode*  node;
} STqExecTb;

typedef struct {
  int8_t      subType;
  STqReader*  pTqReader;
  qTaskInfo_t task;

  // Failed-poll tracking for the recovery log: the first failure of an episode is logged as ERROR,
  // later failures are rate limited so a handle that keeps failing cannot flood the log.
  uint32_t failCnt;         // consecutive polls that failed, reset when a poll succeeds
  uint32_t failLogSkipped;  // failed polls not logged because of the rate limit
  int64_t  lastFailLogMs;   // last time the failed-poll log was emitted

  union {
    STqExecCol execCol;
    STqExecTb  execTb;
  };
} STqExecHandle;

typedef enum tq_handle_status {
  TMQ_HANDLE_STATUS_IDLE = 0,
  TMQ_HANDLE_STATUS_EXEC = 1,
} tq_handle_status;

typedef struct {
  char        subKey[TSDB_SUBSCRIBE_KEY_LEN];
  int64_t     consumerId;
  int32_t     epoch;
  int8_t      fetchMeta;
  int64_t     snapshotVer;
  SWalReader* pWalReader;
  SWalRef*    pRef;
  STqExecHandle    execHandle;  // exec
  SRpcMsg*         msg;
  tq_handle_status status;

  // for replay
  SSDataBlock* block;
  int64_t      blockTime;
  SHashObj*    tableCreateTimeHash;  // for process create table msg in submit if fetch raw data

  // txn-atomic CDC: when tqFetchLog encounters TXN_COMMIT, the cached message
  // sequence is parked here and consumed one-by-one on subsequent poll iterations.
  // pTxnPendingMsgs is borrowed (pinned) from the STxnWalManager slot identified by
  // pTxnPendingMgr/txnPendingTxnId; the handle must release it via
  // tqHandleClearTxnPending and must never free the array or its elements.
  SArray*          pTxnPendingMsgs;     // SArray<SWalContCopy*>*; NULL when no pending txn
  STxnWalManager*  pTxnPendingMgr;      // manager owning the pinned slot
  txn_id_t         txnPendingTxnId;     // txnId of the pinned slot
  int32_t          txnPendingIdx;       // next index to consume from pTxnPendingMsgs
  int64_t          txnPendingFetchVer;  // fetchVer to advance to after pending queue drains

  // retry tracking for txn cache miss: counts consecutive NOT_READY polls
  // for the same TXN_COMMIT offset.  Reset to 0 whenever offset advances.
  int32_t txnNotReadyRetries;
  int64_t txnNotReadyOffset;   // offset at which retries are being counted
} STqHandle;

struct STQ {
  SVnode*         pVnode;
  char*           path;
  SRWLatch        lock;
  SHashObj*       pHandle;     // subKey -> STqHandle
  SHashObj*       pOffset;     // subKey -> STqOffsetVal
  TDB*            pMetaDB;
  TTB*            pExecStore;
  TTB*            pOffsetStore;
};

// tqMeta - handle encode/decode and lifecycle
int32_t tqEncodeSTqHandle(SEncoder* pEncoder, const STqHandle* pHandle);
int32_t tqDecodeSTqHandle(SDecoder* pDecoder, STqHandle* pHandle);
void    tqDestroySTqHandle(void* data);
// Release the borrowed txn pending msg array (unpin without freeing it).
void    tqHandleClearTxnPending(STqHandle* pHandle);

// tqMeta - meta store operations
int32_t tqMetaOpen(STQ* pTq);
void    tqMetaClose(STQ* pTq);
int32_t tqMetaSaveHandle(STQ* pTq, const char* key, const STqHandle* pHandle);
int32_t tqMetaSaveInfo(STQ* pTq, TTB* ttb, const void* key, uint32_t kLen, const void* value, uint32_t vLen);
int32_t tqMetaDeleteInfo(STQ* pTq, TTB* ttb, const void* key, uint32_t kLen);
int32_t tqMetaCreateHandle(STQ* pTq, SMqRebVgReq* req, STqHandle* handle);
int32_t tqMetaDecodeOffsetInfo(STqOffset *info, void *pVal, uint32_t vLen);
int32_t tqMetaSaveOffset(STQ* pTq, STqOffset* pOffset);
int32_t tqMetaGetHandle(STQ* pTq, const char* key, STqHandle** pHandle);
int32_t tqMetaGetOffset(STQ* pTq, const char* subkey, STqOffset* pOffset);  // copy-out, free with tDeleteSTqOffset

// tqOffset - offset file restore
int32_t tqOffsetRestoreFromFile(STQ* pTq, char* name);

// tqScan - main data extraction entry point (used in tq.c)
int32_t tqExtractDataForMq(STQ* pTq, STqHandle* pHandle, const SMqPollReq* pRequest, SRpcMsg* pMsg);
int32_t tqCheckSchema(STqReader* pReader, SSubmitTbData* pSubmitTbData, bool* pSchemaChanged);

// tqUtil - common response utilities (used across multiple tq source files)
int32_t tqSendDataRsp(STqHandle* pHandle, const SRpcMsg* pMsg, const SMqPollReq* pReq, SMqDataRsp* pRsp,
                      int32_t type, int32_t vgId);
int32_t tqDoSendDataRsp(const SRpcHandleInfo* pRpcHandleInfo, SMqDataRsp* pRsp, int32_t epoch, int64_t consumerId,
                        int32_t type, int64_t sver, int64_t ever);
int32_t tqInitDataRsp(SMqDataRsp* pRsp, STqOffsetVal pOffset);
void    tqInitMqRspHead(SMqRspHead* pMsgHead, int32_t type, int32_t epoch, int64_t consumerId, int64_t sver,
                      int64_t ever);

#define TQ_ERR_GO_TO_END(c)          \
  do {                               \
    code = c;                        \
    if (code != TSDB_CODE_SUCCESS) { \
      goto END;                      \
    }                                \
  } while (0)

#define TQ_NULL_GO_TO_END(c)            \
  do {                                  \
    if (c == NULL) {                    \
      code = (terrno == 0 ? TSDB_CODE_OUT_OF_MEMORY : terrno);                   \
      goto END;                         \
    }                                   \
  } while (0)

#define TQ_SUBSCRIBE_NAME "subscribe"
#define TQ_OFFSET_NAME    "offset-ver0"

#ifdef __cplusplus
}
#endif

#endif /*_TD_VNODE_TQ_H_*/
