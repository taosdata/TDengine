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

// Compile the implementation in this test-only translation unit to use its private state without duplicating layouts.
#ifndef TD_ASTRA_RPC
#include "os.h"
#include "trpc.h"

static int32_t testCliFailThreadCreates = 0;
static int32_t testCliThreadCreate(TdThread* tid, const TdThreadAttr* attr, void* (*start)(void*), void* arg);

static int32_t g_testCliRpcFreeCalls = 0;
static void*   g_testCliRpcFreeLast = NULL;
void testCliRpcFreeContWrapper(void* cont);

#define taosThreadCreate testCliThreadCreate
#define rpcFreeCont testCliRpcFreeContWrapper
#include "../src/transCli.c"
#undef rpcFreeCont
#undef taosThreadCreate

void testCliRpcFreeContWrapper(void* cont) {
  ++g_testCliRpcFreeCalls;
  g_testCliRpcFreeLast = cont;
  rpcFreeCont(cont);
}

static int32_t testCliThreadCreate(TdThread* tid, const TdThreadAttr* attr, void* (*start)(void*), void* arg) {
  if (testCliFailThreadCreates > 0) {
    --testCliFailThreadCreates;
    terrno = TSDB_CODE_OUT_OF_MEMORY;
    return TSDB_CODE_OUT_OF_MEMORY;
  }
  return taosThreadCreate(tid, attr, start, arg);
}

// Returns 0 when a failed first worker creation leaves the pool unavailable and
// cliCrcPoolSubmit reports "not submitted" instead of queueing to a dead pool.
int32_t testCliCrcPoolSubmitAfterThreadCreateFailure(int32_t failCount) {
  testCliFailThreadCreates = failCount;
  g_crcOnce = (TdThreadOnce)PTHREAD_ONCE_INIT;
  g_crcHead = NULL;
  g_crcTail = NULL;
  g_crcStop = 0;
  g_crcWorkers = 0;
  g_crcPoolReady = 0;
  (void)taosThreadOnce(&g_crcOnce, cliCrcPoolInit);
  if (g_crcPoolReady) {
    return -1;
  }
  bool submitted = cliCrcPoolSubmit(NULL, NULL, NULL, NULL, 0, 0, 0);
  if (submitted) {
    return 2;
  }
  return g_crcWorkers == 0 ? 0 : 3;
}

typedef struct {
  STrans   instance;
  SCliThrd thread;
  SCliConn conn;
  int32_t  callbacks;
  int32_t  lastCode;
  void*    lastCont;
  void*    freedCont;
  int32_t  freeCalls;
} SInlineCrcPeer;

static void inlineCrcCallback(void* arg, SRpcMsg* msg, SEpSet* eps) {
  SInlineCrcPeer* peer = arg;
  ++peer->callbacks;
  peer->lastCode = msg->code;
  peer->lastCont = msg->pCont;
}

// Drives a fetch response through cliHandleResp() with the CRC pool unavailable so the inline
// fallback verifies it, and asserts that a failed checksum releases the response buffer.
int32_t testCliInlineCrcFailureReleasesResponse(int32_t* callbacks, int32_t* lastCode, int32_t* contNull,
                                                int32_t* freeCalls, int32_t* freedExpected) {
  if (testCliCrcPoolSubmitAfterThreadCreateFailure(1) != 0) {
    return -1;
  }

  SInlineCrcPeer* peer = taosMemoryCalloc(1, sizeof(SInlineCrcPeer));
  if (peer == NULL) {
    return -2;
  }
  int32_t code = 0;
  peer->instance.cfp = inlineCrcCallback;
  peer->instance.parent = peer;
  peer->thread.pInst = &peer->instance;
  peer->conn.hostThrd = &peer->thread;
  transQueueInit(&peer->conn.reqsToSend, NULL);
  transQueueInit(&peer->conn.reqsSentOut, NULL);
  peer->conn.pQTable = taosHashInit(4, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT), false, HASH_NO_LOCK);
  if (peer->conn.pQTable == NULL) {
    code = terrno;
    goto _exit;
  }
  code = transInitBuffer(&peer->conn.readBuf);
  if (code != 0) {
    goto _exit;
  }
  int64_t   qid = 7;
  STransCtx context = {.st = 12345};
  code = taosHashPut(peer->conn.pQTable, &qid, sizeof(qid), &context, sizeof(context));
  if (code != 0) {
    goto _exit;
  }

  SCliReq* req = taosMemoryCalloc(1, sizeof(*req));
  if (req == NULL) {
    code = terrno;
    goto _exit;
  }
  req->seq = 100;
  req->msg.msgType = TDMT_SCH_FETCH;
  transQueuePush(&peer->conn.reqsSentOut, &req->q);

  STransMsgHead head = {0};
  head.version = TRANS_VER;
  head.msgLen = htonl(sizeof(head));
  head.seqNum = taosHton64(100);
  head.msgType = TDMT_SCH_FETCH_RSP;
  head.code = htonl(0);
  head.magicNum = htonl(0xdeadbeefu);
  code = transConnBufferAppend(&peer->conn.readBuf, (char*)&head, sizeof(head));
  if (code != 0) {
    goto _exit;
  }
  if (!transReadComplete(&peer->conn.readBuf)) {
    code = TSDB_CODE_INVALID_MSG;
    goto _exit;
  }
  void* expectedCont = peer->conn.readBuf.buf + sizeof(STransMsgHead);
  g_testCliRpcFreeCalls = 0;
  g_testCliRpcFreeLast = NULL;

  cliHandleResp(&peer->conn);

  *callbacks = peer->callbacks;
  *lastCode = peer->lastCode;
  *contNull = peer->lastCont == NULL ? 1 : 0;
  *freeCalls = g_testCliRpcFreeCalls;
  *freedExpected = g_testCliRpcFreeLast == expectedCont ? 1 : 0;

_exit:
  while (transQueueSize(&peer->conn.reqsSentOut) > 0) {
    queue* item = transQueuePop(&peer->conn.reqsSentOut);
    destroyReq(QUEUE_DATA(item, SCliReq, q));
  }
  transDestroyBuffer(&peer->conn.readBuf);
  if (peer->conn.pQTable != NULL) {
    taosHashCleanup(peer->conn.pQTable);
  }
  taosMemoryFree(peer);
  return code;
}

int32_t sendOnStoppedNativeQueue(void* client, SEpSet* eps, SRpcMsg* req, SRpcMsg* rsp, int32_t* sendCode) {
  STrans* inst = transInstAcquire(transGetInstMgt(), (int64_t)(intptr_t)client);
  if (!inst) return TSDB_CODE_REF_INVALID_ID;
  SCliThrd* thread = transGetWorkThrd(inst, 0);
  if (thread) {
    atomic_store_8(&thread->asyncPool->stop, 1);
    *sendCode = rpcSendRecvWithTimeout(client, eps, req, rsp, NULL, 1000);
    atomic_store_8(&thread->asyncPool->stop, 0);
  }
  transInstRelease((int64_t)(intptr_t)client);
  return thread ? TSDB_CODE_SUCCESS : TSDB_CODE_INTERNAL_ERROR;
}

typedef struct {
  STrans   instance;
  SCliThrd thread;
  SCliConn conn;
  int32_t  callbacks;
  int32_t  lastCode;
} SHeartbeatTestPeer;

static void heartbeatTestCallback(void* arg, SRpcMsg* msg, SEpSet* eps) {
  SHeartbeatTestPeer* peer = arg;
  ++peer->callbacks;
  peer->lastCode = msg->code;
  rpcFreeCont(msg->pCont);
}

static int32_t heartbeatTestPacket(SHeartbeatTestPeer* peer, int64_t seq, int64_t qid, int32_t msgType, int32_t code) {
  STransMsgHead head = {0};
  head.version = TRANS_VER;
  head.msgLen = htonl(sizeof(head));
  head.seqNum = taosHton64(seq);
  head.qid = taosHton64(qid);
  head.msgType = msgType;
  head.code = htonl(code);
  int32_t result = transDoCrc((char*)&head, sizeof(head));
  if (result != 0) return result;
  result = transConnBufferAppend(&peer->conn.readBuf, (char*)&head, sizeof(head));
  if (result != 0) return result;
  if (!transReadComplete(&peer->conn.readBuf)) return TSDB_CODE_INVALID_MSG;
  cliHandleResp(&peer->conn);
  return 0;
}

int32_t runNativeHeartbeatScenario(int32_t scenario, int32_t* callbacks, int32_t* pending, int32_t* lastCode,
                                   int64_t* contextTime) {
  SHeartbeatTestPeer peer = {0};
  peer.instance.cfp = heartbeatTestCallback;
  peer.instance.parent = &peer;
  peer.thread.pInst = &peer.instance;
  peer.conn.hostThrd = &peer.thread;
  transQueueInit(&peer.conn.reqsToSend, NULL);
  transQueueInit(&peer.conn.reqsSentOut, NULL);
  peer.conn.pQTable = taosHashInit(4, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT), false, HASH_NO_LOCK);
  if (peer.conn.pQTable == NULL) return terrno;
  int32_t code = transInitBuffer(&peer.conn.readBuf);
  if (code != 0) goto _exit;
  int64_t   qid = 7;
  STransCtx context = {.st = 12345};
  code = taosHashPut(peer.conn.pQTable, &qid, sizeof(qid), &context, sizeof(context));
  if (code != 0) goto _exit;
  if (scenario >= 2 && scenario <= 6) {
    SCliReq* req = taosMemoryCalloc(1, sizeof(*req));
    if (req == NULL) {
      code = terrno;
      goto _exit;
    }
    req->ctx = taosMemoryCalloc(1, sizeof(*req->ctx));
    if (req->ctx == NULL) {
      taosMemoryFree(req);
      code = terrno;
      goto _exit;
    }
    req->seq = 100;
    req->msg.msgType = scenario == 3 ? TDMT_MND_STATUS : TDMT_MND_STREAM_HEARTBEAT;
    req->msg.info.qId = qid;
    req->ctx->msgType = req->msg.msgType;
    transQueuePush(&peer.conn.reqsSentOut, &req->q);
  }
  int32_t responseType = scenario == 7 ? TDMT_MND_STATUS_RSP : TDMT_MND_STREAM_HEARTBEAT_RSP;
  code = heartbeatTestPacket(&peer, scenario == 4 ? 101 : 100, scenario == 0 ? 0 : qid, responseType,
                             scenario == 6 ? TSDB_CODE_RPC_BROKEN_LINK : 0);
  if (code == 0 && scenario == 2) code = heartbeatTestPacket(&peer, 100, qid, responseType, 0);
  *callbacks = peer.callbacks;
  *pending = transQueueSize(&peer.conn.reqsSentOut);
  *lastCode = peer.lastCode;
  STransCtx* saved = taosHashGet(peer.conn.pQTable, &qid, sizeof(qid));
  *contextTime = saved == NULL ? 0 : saved->st;
_exit:
  while (transQueueSize(&peer.conn.reqsSentOut) > 0) {
    queue* item = transQueuePop(&peer.conn.reqsSentOut);
    destroyReq(QUEUE_DATA(item, SCliReq, q));
  }
  transDestroyBuffer(&peer.conn.readBuf);
  taosHashCleanup(peer.conn.pQTable);
  return code;
}

// Devon scan item 195: a hasEpSet response whose body is shorter than the canonical serialized
// SEpSet must be rejected instead of driving a negative-length rpcMallocCont/memcpy.
// bodyLen < canonical size  -> return 1 when the response is rejected with INVALID_MSG
// bodyLen == canonical size -> return 2 when the response is accepted (legit traffic unaffected)
// negative                  -> test setup failure
int32_t testCliTryUpdateEpsetShort(int32_t bodyLen, int canonicalLen) {
  SEpSet epset = {0};
  epset.inUse = 0;
  epset.numOfEps = 1;
  epset.eps[0].port = htons(6030);
  (void)snprintf(epset.eps[0].fqdn, sizeof(epset.eps[0].fqdn), "h1");

  int32_t selfLen = tSerializeSEpSet(NULL, 0, &epset);
  if (selfLen <= 0 || selfLen != canonicalLen) return -1;
  if (bodyLen > 4 * 1024) return -1;

  char* body = rpcMallocCont(bodyLen);
  if (body == NULL) return -2;

  int32_t code = 0;
  if (bodyLen < canonicalLen) {
    // attacker shape: a minimal wire form the decoder accepts (variable-length fqdn entries
    // instead of the canonical fixed-width encoding), followed by zero padding
    SEncoder enc = {0};
    tEncoderInit(&enc, body, bodyLen);
    code = tStartEncode(&enc);
    if (code == 0) code = tEncodeI8(&enc, epset.inUse);
    if (code == 0) code = tEncodeI8(&enc, epset.numOfEps);
    for (int32_t i = 0; code == 0 && i < TSDB_MAX_REPLICA; i++) {
      code = tEncodeU16(&enc, epset.eps[i].port);
      if (code == 0) code = tEncodeCStr(&enc, epset.eps[i].fqdn);
    }
    if (code == 0) tEndEncode(&enc);
    tEncoderClear(&enc);
  } else {
    code = tSerializeSEpSet(body, bodyLen, &epset);
  }
  if (code < 0) {
    rpcFreeCont(body);
    return -3;
  }

  SReqCtx   ctx = {0};
  SCliReq   req = {0};
  STransMsg resp = {0};
  req.ctx = &ctx;
  resp.info.hasEpSet = 1;
  resp.pCont = body;
  resp.contLen = bodyLen;

  bool accepted = cliTryUpdateEpset(&req, &resp);
  rpcFreeCont(resp.pCont);
  taosMemoryFree(ctx.epSet);

  if (bodyLen < canonicalLen) {
    return (!accepted && resp.code == TSDB_CODE_INVALID_MSG) ? 1 : 0;
  }
  return accepted ? 2 : 0;
}

// Devon scan item 351: a TDMT_SCH_TASK_RELEASE frame carrying a qId that is not registered on
// the receiving connection must be ignored. Registers registeredQid, releases releaseQid and
// returns 1 while registeredQid is still present; 0 otherwise; negative on setup failure.
int32_t testCliReleaseRespGate(int64_t releaseQid, int64_t registeredQid) {
  STrans   instance = {0};
  SCliThrd thread = {0};
  SCliConn conn = {0};

  thread.pInst = &instance;
  conn.hostThrd = &thread;
  transQueueInit(&conn.reqsToSend, NULL);
  transQueueInit(&conn.reqsSentOut, NULL);
  conn.pQTable = taosHashInit(4, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT), false, HASH_NO_LOCK);
  thread.pIdConnTable = taosHashInit(4, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT), false, HASH_NO_LOCK);
  if (conn.pQTable == NULL || thread.pIdConnTable == NULL) {
    return -1;
  }

  STransCtx ctx = {.st = 4242};
  if (taosHashPut(conn.pQTable, &registeredQid, sizeof(registeredQid), &ctx, sizeof(ctx)) != 0) {
    return -2;
  }

  STransMsgHead head = {0};
  head.version = TRANS_VER;
  head.msgLen = htonl(sizeof(head));
  head.msgType = TDMT_SCH_TASK_RELEASE;
  head.qid = taosHton64(releaseQid);

  (void)cliHandleState_mayHandleReleaseResp(&conn, &head);

  int32_t present = taosHashGet(conn.pQTable, &registeredQid, sizeof(registeredQid)) != NULL;

  while (transQueueSize(&conn.reqsSentOut) > 0) {
    queue* item = transQueuePop(&conn.reqsSentOut);
    destroyReq(QUEUE_DATA(item, SCliReq, q));
  }
  while (transQueueSize(&conn.reqsToSend) > 0) {
    queue* item = transQueuePop(&conn.reqsToSend);
    destroyReq(QUEUE_DATA(item, SCliReq, q));
  }
  taosHashCleanup(conn.pQTable);
  taosHashCleanup(thread.pIdConnTable);
  return present;
}

// TD-SEC-2026-045: when a request is retried over a new connection, cliBatchSend has already
// compressed pCont in place while pReq->contLen still holds the uncompressed size, so the
// caller-passed *msgLen is stale. The user info must still be prepended: the decompression
// boundary is the header-declared frame length, not the stale request length.
// Returns 1 when the user info is accepted and the payload survives intact, 0 when the frame
// is rejected or the rebuilt content is wrong, negative on setup failure.
int32_t testCliConnMayAddUserInfoStaleLen(int32_t contLen) {
  STrans   instance = {0};
  SCliThrd thread = {0};
  SCliConn conn = {0};

  thread.pInst = &instance;
  conn.hostThrd = &thread;
  for (int32_t i = 0; i < (int32_t)sizeof(instance.user); i++) {
    instance.user[i] = (char)('A' + (i % 26));
  }

  int32_t headLen = (int32_t)sizeof(STransMsgHead);
  char*   msg = (char*)taosMemoryCalloc(1, headLen + contLen);
  char*   expected = (char*)taosMemoryMalloc(contLen);
  if (msg == NULL || expected == NULL) {
    taosMemoryFree(msg);
    taosMemoryFree(expected);
    return -1;
  }
  for (int32_t i = 0; i < contLen; i++) {
    expected[i] = (char)('a' + (i % 26));
  }

  char* content = transContFromHead((STransMsgHead*)msg);
  memcpy(content, expected, contLen);
  int32_t compContLen = transCompressMsg(content, contLen);
  if (compContLen <= 0 || compContLen >= contLen) {  // real compression must apply
    taosMemoryFree(msg);
    taosMemoryFree(expected);
    return -2;
  }
  STransMsgHead* head = (STransMsgHead*)msg;
  head->msgLen = (int32_t)htonl((uint32_t)(headLen + compContLen));

  STransMsgHead* pHead = head;
  int32_t        msgLen = headLen + contLen;  // the stale request length, as on the retry path
  if (!cliConnMayAddUserInfo(&conn, &pHead, &msgLen)) {
    taosMemoryFree(msg);
    taosMemoryFree(expected);
    return 0;
  }

  int32_t userLen = (int32_t)sizeof(instance.user);
  int32_t ok = (conn.userInited == 1) && (pHead->withUserInfo == 1) && (pHead != head) &&
               (msgLen == headLen + contLen + userLen) &&
               (memcmp((char*)pHead + TRANS_MSG_OVERHEAD, instance.user, userLen) == 0) &&
               (memcmp((char*)pHead + TRANS_MSG_OVERHEAD + userLen, expected, contLen) == 0);

  if (conn.pInitUserReq != NULL) {
    taosMemoryFree(conn.pInitUserReq);  // the head built by cliConnMayAddUserInfo
  }
  taosMemoryFree(msg);
  taosMemoryFree(expected);
  return ok ? 1 : 0;
}
#else
#include "../src/transComm.c"

static void*   heartbeatBodies[2];
static int32_t heartbeatBodyFrees;
static int32_t heartbeatCallbacks;
static int32_t heartbeatLastCode;

void __real_rpcFreeCont(void* body);
void __wrap_rpcFreeCont(void* body) {
  for (int32_t i = 0; i < 2; ++i) {
    if (body != NULL && body == heartbeatBodies[i]) {
      ++heartbeatBodyFrees;
      heartbeatBodies[i] = NULL;
    }
  }
  __real_rpcFreeCont(body);
}

static void heartbeatTestCallback(void* arg, SRpcMsg* msg, SEpSet* eps) {
  ++heartbeatCallbacks;
  heartbeatLastCode = msg->code;
  rpcFreeCont(msg->pCont);
}

static void keepTestTransport(void* transport) { (void)transport; }

int32_t runAstraCheckpointWait(bool rejectSend, int32_t* waitCode, int32_t* pending, int32_t* lateBodyFrees) {
  STrans             peer = {0};
  STaosQueue*        queue = NULL;
  MultiThreadQhandle queues = {.numOfThread = 1, .qhandle = &queue};
  SRpcMsg            req = {.msgType = TDMT_STREAM_SYNC_CHECKPOINT}, rsp = {0};
  SRpcMsg*           queued = NULL;
  int32_t            savedInst = instMgt, savedSync = transSyncMsgMgt;
  MultiThreadQhandle* savedQueue = multiQ[0];
  int64_t            handle = 0;
  int32_t            code = 0;

  (void)taosThreadMutexInit(&peer.seqMutex, NULL);
  instMgt = taosOpenRef(4, keepTestTransport);
  transSyncMsgMgt = taosOpenRef(4, transDestroySyncMsg);
  peer.seqTable = taosHashInit(4, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT), false, HASH_NO_LOCK);
  if (instMgt < 0 || transSyncMsgMgt < 0 || peer.seqTable == NULL) {
    code = terrno;
    goto end;
  }
  handle = taosAddRef(instMgt, &peer);
  if (handle <= 0) {
    code = terrno;
    goto end;
  }
  code = taosOpenQueue(&queue);
  if (code != 0) goto end;
  multiQ[0] = &queues;
  if (rejectSend) taosSetQueueMemoryCapacity(queue, 1);
  req.contLen = 1;
  req.pCont = rpcMallocCont(req.contLen);
  if (req.pCont == NULL) {
    code = terrno;
    goto end;
  }

  *waitCode = transSendRecvWithTimeout((void*)(intptr_t)handle, NULL, &req, &rsp, NULL, 5);
  *pending = taosHashGetSize(peer.seqTable);
  *lateBodyFrees = 0;
  taosReadQitem(queue, (void**)&queued);
  if (rejectSend != (queued == NULL) || rsp.code != *waitCode) {
    code = TSDB_CODE_INTERNAL_ERROR;
    goto end;
  }
  if (queued != NULL) {
    // Deliver the real queued request's reply after the waiter has returned.
    SRpcMsg late = {.msgType = TDMT_STREAM_SYNC_CHECKPOINT_RSP, .info = queued->info, .contLen = 1};
    late.pCont = rpcMallocCont(late.contLen);
    if (late.pCont == NULL) {
      code = terrno;
      goto end;
    }
    heartbeatBodies[0] = late.pCont;
    heartbeatBodyFrees = 0;
    processAstraClientResponse(&peer, &late);
    *lateBodyFrees = heartbeatBodyFrees;
    rpcFreeCont(heartbeatBodies[0]);
    heartbeatBodies[0] = NULL;
  }
end:
  if (queued != NULL) {
    rpcFreeCont(queued->pCont);
    taosFreeQitem(queued);
  }
  if (queue != NULL) taosCloseQueue(queue);
  if (handle > 0) (void)taosRemoveRef(instMgt, handle);
  if (instMgt >= 0) taosCloseRef(instMgt);
  if (transSyncMsgMgt >= 0) taosCloseRef(transSyncMsgMgt);
  instMgt = savedInst;
  transSyncMsgMgt = savedSync;
  multiQ[0] = savedQueue;
  taosHashCleanup(peer.seqTable);
  (void)taosThreadMutexDestroy(&peer.seqMutex);
  return code;
}

int32_t runAstraInterleavedCheckpointReplies(int32_t delivered[2], int32_t* secondWait, int32_t* discarded,
                                            int32_t* asyncCallbacks) {
  STrans        latest = {.cfp = heartbeatTestCallback};
  STransMsg     responses[2] = {0};
  tsem2_t       sems[2];
  STransSyncMsg waits[2] = {0};
  int64_t       refs[2] = {0};
  int32_t       initialized = 0;
  int32_t       saved = transSyncMsgMgt;
  int64_t       seq = 100;
  int32_t       requestType = TDMT_STREAM_SYNC_CHECKPOINT;
  int32_t       code = 0;

  (void)taosThreadMutexInit(&latest.seqMutex, NULL);
  transSyncMsgMgt = taosOpenRef(4, keepTestTransport);
  latest.seqTable = taosHashInit(4, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT), false, HASH_NO_LOCK);
  if (transSyncMsgMgt < 0 || latest.seqTable == NULL) {
    code = terrno;
    goto end;
  }
  // Two synchronous clients and an async client all used the same instance-local sequence.
  code = taosHashPut(latest.seqTable, &seq, sizeof(seq), &requestType, sizeof(requestType));
  if (code) goto end;
  for (int32_t i = 0; i < 2; i++) {
    code = tsem2_init(&sems[i], 0, 0);
    if (code) goto end;
    ++initialized;
    waits[i] = (STransSyncMsg){.pRsp = &responses[i], .pSem = &sems[i], .seq = seq, .requestType = requestType};
    refs[i] = taosAddRef(transSyncMsgMgt, &waits[i]);
    if (refs[i] <= 0) {
      code = terrno;
      goto end;
    }
  }

  heartbeatCallbacks = heartbeatBodyFrees = 0;
  SRpcMsg mismatch = {.msgType = TDMT_STREAM_SYNC_CHECKPOINT_RSP, .code = -1};
  mismatch.info.syncMsgRef = refs[0];
  mismatch.info.seq = seq + 1;
  processAstraClientResponse(NULL, &mismatch);
  mismatch.info.seq = seq;
  mismatch.msgType = TDMT_MND_STATUS_RSP;
  processAstraClientResponse(NULL, &mismatch);

  for (int32_t i = 0; i < 2; i++) {
    SRpcMsg reply = {.msgType = TDMT_STREAM_SYNC_CHECKPOINT_RSP, .code = i + 1, .contLen = 1};
    reply.info.syncMsgRef = refs[0];
    reply.info.seq = seq;
    reply.pCont = rpcMallocCont(1);
    if (!reply.pCont) {
      code = terrno;
      goto end;
    }
    heartbeatBodies[i] = reply.pCont;
    processAstraClientResponse(&latest, &reply);
  }
  SRpcMsg second = {.msgType = TDMT_STREAM_SYNC_CHECKPOINT_RSP, .code = 3};
  second.info.seq = seq;
  processAstraClientResponse(&latest, &second);  // Async response arrives between the two clients' replies.
  second.info.syncMsgRef = refs[1];
  processAstraClientResponse(NULL, &second);
  for (int32_t i = 0; i < 2; i++) {
    delivered[i] = responses[i].code;
    code = tsem2_timewait(&sems[i], 5);
    if (code) goto end;
  }
  *secondWait = tsem2_timewait(&sems[0], 5);
  *discarded = heartbeatBodyFrees;
  *asyncCallbacks = heartbeatCallbacks;

end:
  for (int32_t i = 0; i < initialized; i++) {
    rpcFreeCont(heartbeatBodies[i]);
    if (refs[i] > 0) (void)taosRemoveRef(transSyncMsgMgt, refs[i]);
    (void)tsem2_destroy(&sems[i]);
  }
  if (transSyncMsgMgt >= 0) taosCloseRef(transSyncMsgMgt);
  transSyncMsgMgt = saved;
  taosHashCleanup(latest.seqTable);
  (void)taosThreadMutexDestroy(&latest.seqMutex);
  return code;
}

int32_t runAstraHeartbeatScenario(int32_t scenario, int32_t* callbacks, int32_t* pending, int32_t* lastCode,
                                  int32_t* bodyFrees) {
  STrans             peer = {0};
  STaosQueue*        queue = NULL;
  STaosQset*         qset = NULL;
  MultiThreadQhandle queues = {.numOfThread = 1, .qhandle = &queue, .qset = &qset};
  TThread            thread = {.idx = 0};
  int32_t            code = 0;
  int64_t            seq = 100;
  int64_t            qid = 7;
  int32_t            requestType = scenario == 3 ? TDMT_MND_STATUS : TDMT_MND_STREAM_HEARTBEAT;
  STransCtx          context = {.st = 12345};
  heartbeatCallbacks = heartbeatBodyFrees = heartbeatLastCode = 0;
  peer.cfp = heartbeatTestCallback;
  taosThreadMutexInit(&peer.seqMutex, NULL);
  taosThreadMutexInit(&tableMutex, NULL);
  taosThreadMutexInit(&mutex[1], NULL);
  peer.seqTable = taosHashInit(4, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT), false, HASH_NO_LOCK);
  peer.sidTable = taosHashInit(4, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT), false, HASH_NO_LOCK);
  hashTable = taosHashInit(2, taosGetDefaultHashFunction(TSDB_DATA_TYPE_UINT), false, HASH_NO_LOCK);
  if (peer.seqTable == NULL || peer.sidTable == NULL || hashTable == NULL) {
    code = terrno;
    goto _exit;
  }
  code = taosHashPut(peer.sidTable, &qid, sizeof(qid), &context, sizeof(context));
  if (code != 0) goto _exit;
  if (scenario >= 2 && scenario <= 6) {
    code = taosHashPut(peer.seqTable, &seq, sizeof(seq), &requestType, sizeof(requestType));
    if (code != 0) goto _exit;
  }
  code = transUpdateCb(TD_ASTRA_DSVR_CLIENT, &peer);
  if (code != 0) goto _exit;
  code = taosOpenQueue(&queue);
  if (code != 0) goto _exit;
  code = taosOpenQset(&qset);
  if (code != 0) goto _exit;
  code = taosAddIntoQset(qset, queue, NULL);
  if (code != 0) goto _exit;
  multiQ[1] = &queues;
  for (int32_t i = 0; i < (scenario == 2 ? 2 : 1); ++i) {
    SRpcMsg msg = {0};
    msg.type = TD_ASTRA_DSVR_CLIENT;
    msg.msgType = scenario == 7 ? TDMT_MND_STATUS_RSP : TDMT_MND_STREAM_HEARTBEAT_RSP;
    msg.info.seq = scenario == 4 ? 101 : seq;
    msg.info.qId = scenario == 0 ? 0 : qid;
    if (scenario == 6) {
      msg.code = TSDB_CODE_RPC_BROKEN_LINK;
    } else {
      msg.contLen = 1;
      msg.pCont = rpcMallocCont(msg.contLen);
      if (msg.pCont == NULL) {
        code = terrno;
        goto _exit;
      }
      heartbeatBodies[i] = msg.pCont;
    }
    code = transSendResp(&msg);
    if (code != 0) goto _exit;
  }
  // The extra wakeup lets the real queue loop exit after consuming its local messages.
  taosQsetThreadResume(qset);
  processSvrMsg(&thread);
  *callbacks = heartbeatCallbacks;
  *bodyFrees = heartbeatBodyFrees;
  *pending = taosHashGetSize(peer.seqTable);
  *lastCode = heartbeatLastCode;
_exit:
  taosCloseQueue(queue);
  if (qset != NULL) taosCloseQset(qset);
  multiQ[1] = NULL;
  for (int32_t i = 0; i < 2; ++i) {
    rpcFreeCont(heartbeatBodies[i]);
    heartbeatBodies[i] = NULL;
  }
  taosHashCleanup(peer.seqTable);
  taosHashCleanup(peer.sidTable);
  taosHashCleanup(hashTable);
  hashTable = NULL;
  taosThreadMutexDestroy(&peer.seqMutex);
  taosThreadMutexDestroy(&tableMutex);
  taosThreadMutexDestroy(&mutex[1]);
  return code;
}
#endif
