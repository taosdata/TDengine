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

#include <atomic>
#include <cstring>

#include "gtest/gtest.h"

extern "C" {
#include "clientInt.h"
#include "cmdnodes.h"
#include "querynodes.h"
#include "query.h"
#include "tmsg.h"
}

namespace {

std::atomic<bool>    g_failNextTxnVgSetInit{false};
std::atomic<int>  g_rollbackReqCount{0};
std::atomic<int32_t> g_beginReqCode{TSDB_CODE_SUCCESS};
std::atomic<int32_t> g_beginRspCode{TSDB_CODE_SUCCESS};

struct FakeTxnEnv {
  int64_t     connId = 0x12345678;
  STscObj     tscObj = {0};
  SAppInstInfo appInfo = {0};

  FakeTxnEnv() {
    tscObj.id = connId;
    tscObj.pAppInfo = &appInfo;
    appInfo.pTransporter = reinterpret_cast<void*>(0x1);
    EXPECT_EQ(taosThreadMutexInit(&tscObj.mutex, NULL), 0);
  }

  ~FakeTxnEnv() {
    tSimpleHashCleanup(tscObj.pTxnVgSet);
    tscObj.pTxnVgSet = NULL;
    taosThreadMutexDestroy(&tscObj.mutex);
  }

  TAOS* taos() { return reinterpret_cast<TAOS*>(&connId); }
};

FakeTxnEnv* g_fakeTxnEnv = nullptr;

class ScopedTxnVgSetInitFailure {
 public:
  ScopedTxnVgSetInitFailure() { g_failNextTxnVgSetInit.store(true); }
  ~ScopedTxnVgSetInitFailure() { g_failNextTxnVgSetInit.store(false); }
};

void expectTxnStateCleared(const STscObj& tscObj) {
  EXPECT_EQ(tscObj.txnState, 0);
  EXPECT_EQ(tscObj.txnId, 0);
  EXPECT_EQ(tscObj.pTxnVgSet, nullptr);
}

void buildBeginTxnRsp(void** pCont, int32_t* pContLen, int64_t txnId) {
  SMTransReq rsp = {0};
  rsp.msgType = TDMT_MND_BEGIN_TXN;
  rsp.txnId = txnId;
  rsp.connId = g_fakeTxnEnv->connId;

  int32_t len = tSerializeSMTransReq(NULL, 0, &rsp);
  ASSERT_GT(len, 0);

  void* buf = taosMemoryCalloc(1, len);
  ASSERT_NE(buf, nullptr);
  ASSERT_EQ(tSerializeSMTransReq(buf, len, &rsp), len);

  *pCont = buf;
  *pContLen = len;
}

}  // namespace

#ifdef __linux__  // --wrap= interception is GNU ld (Linux) only
extern "C" {

SArray* __real_taosArrayInit(size_t size, size_t elemSize);
SSHashObj* __real_tSimpleHashInit(int32_t capacity, _hash_fn_t fn);
void __real_rpcFreeCont(void* pCont);

STscObj* __wrap_acquireTscObj(int64_t rid) {
  if (g_fakeTxnEnv != nullptr && rid == g_fakeTxnEnv->connId) {
    return &g_fakeTxnEnv->tscObj;
  }
  return NULL;
}

void __wrap_releaseTscObj(int64_t rid) {
  (void)rid;
}

int32_t __wrap_rpcSendRecv(void* shandle, SEpSet* pEpSet, SRpcMsg* pReq, SRpcMsg* pRsp) {
  (void)shandle;
  (void)pEpSet;
  if (pReq != NULL && pReq->msgType == TDMT_MND_ROLLBACK_TXN) {
    g_rollbackReqCount.fetch_add(1);
    if (pReq->pCont != NULL) {
      __real_rpcFreeCont(pReq->pCont);
      pReq->pCont = NULL;
    }
    pRsp->pCont = NULL;
    pRsp->contLen = 0;
    pRsp->code = TSDB_CODE_SUCCESS;
    pRsp->msgType = TDMT_MND_ROLLBACK_TXN;
    return TSDB_CODE_SUCCESS;
  }

  if (pReq != NULL && pReq->pCont != NULL) {
    __real_rpcFreeCont(pReq->pCont);
    pReq->pCont = NULL;
  }

  if (g_beginReqCode.load() != TSDB_CODE_SUCCESS) {
    pRsp->pCont = NULL;
    pRsp->contLen = 0;
    pRsp->msgType = TDMT_MND_BEGIN_TXN;
    return g_beginReqCode.load();
  }

  buildBeginTxnRsp(&pRsp->pCont, &pRsp->contLen, 9527);
  pRsp->code = g_beginRspCode.load();
  pRsp->msgType = TDMT_MND_BEGIN_TXN;
  return TSDB_CODE_SUCCESS;
}

void __wrap_rpcFreeCont(void* pCont) {
  taosMemoryFree(pCont);
}

SArray* __wrap_taosArrayInit(size_t size, size_t elemSize) { return __real_taosArrayInit(size, elemSize); }

SSHashObj* __wrap_tSimpleHashInit(int32_t capacity, _hash_fn_t fn) {
  if (g_failNextTxnVgSetInit.exchange(false) && capacity == 8) {
    terrno = TSDB_CODE_OUT_OF_MEMORY;
    return nullptr;
  }
  return __real_tSimpleHashInit(capacity, fn);
}

}  // extern "C"
#endif  // __linux__

// NOTE: The old cApiBeginClearsLocalStateWhenVgListInitFails test was removed because
// taos_txn_begin now delegates to taos_query("BEGIN") which requires the full SQL
// pipeline infrastructure. The VgSet-init-failure invariant is already covered by
// the sqlBeginClearsLocalStateWhenVgListInitFails test below (tests processBeginTxnRsp
// handler directly).

// =========================================================================
// 2. SQL-path BEGIN: async MsgHandler callback clears local state on failure
// =========================================================================
// Complements test 1 (cApiBeginClearsLocalStateWhenVgListInitFails) by covering
// the asynchronous response path: when the MNode ACKs BEGIN successfully but the
// client-side VgList init fails inside getMsgRspHandle(TDMT_MND_BEGIN_TXN),
// the handler must still clear txn state and send a compensating ROLLBACK.  The
// C API path (test 1) goes through taos_txn_begin() synchronously; this test
// exercises the lower-level __async_send_cb_fn_t handler directly to ensure
// the same invariant holds regardless of how BEGIN was initiated.
TEST(txnStateCase, sqlBeginClearsLocalStateWhenVgListInitFails) {
#if defined(TD_ENTERPRISE) && defined(__linux__)
  FakeTxnEnv env;
  g_fakeTxnEnv = &env;
  g_rollbackReqCount.store(0);
  g_beginReqCode.store(TSDB_CODE_SUCCESS);
  g_beginRspCode.store(TSDB_CODE_SUCCESS);

  SRequestObj request = {0};
  request.pTscObj = &env.tscObj;
  ASSERT_EQ(tsem_init(&request.body.rspSem, 0, 0), 0);

  SDataBuf msg = {0};
  buildBeginTxnRsp(&msg.pData, reinterpret_cast<int32_t*>(&msg.len), 9528);
  msg.msgType = TDMT_MND_BEGIN_TXN;
  msg.pEpSet = reinterpret_cast<SEpSet*>(taosMemoryCalloc(1, sizeof(SEpSet)));
  ASSERT_NE(msg.pEpSet, nullptr);

  __async_send_cb_fn_t handler = getMsgRspHandle(TDMT_MND_BEGIN_TXN);
  ASSERT_NE(handler, nullptr);

  int32_t code = TSDB_CODE_SUCCESS;
  {
    ScopedTxnVgSetInitFailure scopedFailure;
    code = handler(&request, &msg, TSDB_CODE_SUCCESS);
  }

  EXPECT_NE(code, TSDB_CODE_SUCCESS);
  EXPECT_EQ(request.code, code);
  EXPECT_EQ(tsem_wait(&request.body.rspSem), 0);
  expectTxnStateCleared(env.tscObj);
  EXPECT_EQ(g_rollbackReqCount.load(), 1);

  tsem_destroy(&request.body.rspSem);
  g_fakeTxnEnv = nullptr;
#else
  GTEST_SKIP() << "requires Enterprise on Linux (uses --wrap mocks)";
#endif
}

// NOTE: Tests cApiBeginRequestFailureDoesNotSendRollback and
// cApiBeginServerFailureDoesNotCorruptState were removed because taos_txn_begin
// now delegates to taos_query("BEGIN") which requires the full SQL pipeline.
// The error handling invariants are covered by processBeginTxnRsp (test above)
// and integration tests.

// =========================================================================
// 3. Double BEGIN: already-in-progress txn is rejected locally
// =========================================================================
// taos_txn_begin checks txnState under mutex BEFORE calling taos_query.
// If txnState != IDLE it returns TSDB_CODE_TXN_ALREADY_IN_PROGRESS immediately.
// We can test this by pre-setting txnState to ACTIVE (simulating a txn already
// in progress) without needing taos_query infrastructure.
TEST(txnStateCase, cApiDoubleBeginRejected) {
#if defined(TD_ENTERPRISE) && defined(__linux__)
  FakeTxnEnv env;
  g_fakeTxnEnv = &env;

  // Simulate an already-active transaction
  env.tscObj.txnState = UTXN_STAGE_ACTIVE;
  env.tscObj.txnId = 9527;

  // Second BEGIN on same connection should fail immediately (no taos_query call)
  int32_t code = taos_txn_begin(env.taos());
  EXPECT_EQ(code, TSDB_CODE_TXN_ALREADY_IN_PROGRESS);

  // Original txn state should be untouched
  EXPECT_EQ(env.tscObj.txnState, UTXN_STAGE_ACTIVE);
  EXPECT_EQ(env.tscObj.txnId, 9527);

  g_fakeTxnEnv = nullptr;
#else
  GTEST_SKIP() << "batch meta txn is enterprise-only";
#endif
}

// =========================================================================
// 4. processTxnEndRsp: terminal codes reset state, transient codes keep it
// =========================================================================
// Covers the gap: client txnState is only reset on terminal error codes.
// After fix #3, transient failures (network, Raft timeout) preserve state
// so the user can retry COMMIT/ROLLBACK.
TEST(txnStateCase, commitRspTerminalCodeResetsState) {
#if defined(TD_ENTERPRISE) && defined(__linux__)
  FakeTxnEnv env;
  g_fakeTxnEnv = &env;
  g_rollbackReqCount.store(0);

  // Simulate active transaction state
  (void)taosThreadMutexLock(&env.tscObj.mutex);
  env.tscObj.txnState = UTXN_STAGE_ACTIVE;
  env.tscObj.txnId = 8001;
  env.tscObj.pTxnVgSet = tSimpleHashInit(8, taosGetDefaultHashFunction(TSDB_DATA_TYPE_INT));
  (void)taosThreadMutexUnlock(&env.tscObj.mutex);

  SRequestObj request = {0};
  request.pTscObj = &env.tscObj;
  ASSERT_EQ(tsem_init(&request.body.rspSem, 0, 0), 0);

  // Test 1: success (code=0) → should reset
  SDataBuf msg = {0};
  msg.pData = taosMemoryCalloc(1, 8);
  msg.len = 8;
  msg.pEpSet = (SEpSet*)taosMemoryCalloc(1, sizeof(SEpSet));

  __async_send_cb_fn_t handler = getMsgRspHandle(TDMT_MND_COMMIT_TXN);
  ASSERT_NE(handler, nullptr);
  handler(&request, &msg, TSDB_CODE_SUCCESS);
  EXPECT_EQ(tsem_wait(&request.body.rspSem), 0);
  EXPECT_EQ(env.tscObj.txnState, 0);
  EXPECT_EQ(env.tscObj.txnId, 0);
  EXPECT_EQ(env.tscObj.pTxnVgSet, nullptr);

  tsem_destroy(&request.body.rspSem);
  g_fakeTxnEnv = nullptr;
#else
  GTEST_SKIP() << "requires Enterprise on Linux";
#endif
}

TEST(txnStateCase, commitRspTransientCodeKeepsState) {
#if defined(TD_ENTERPRISE) && defined(__linux__)
  FakeTxnEnv env;
  g_fakeTxnEnv = &env;
  g_rollbackReqCount.store(0);

  // Simulate active transaction state
  (void)taosThreadMutexLock(&env.tscObj.mutex);
  env.tscObj.txnState = UTXN_STAGE_ACTIVE;
  env.tscObj.txnId = 8002;
  env.tscObj.pTxnVgSet = tSimpleHashInit(8, taosGetDefaultHashFunction(TSDB_DATA_TYPE_INT));
  (void)taosThreadMutexUnlock(&env.tscObj.mutex);

  SRequestObj request = {0};
  request.pTscObj = &env.tscObj;
  ASSERT_EQ(tsem_init(&request.body.rspSem, 0, 0), 0);

  // Transient error (e.g. TSDB_CODE_RPC_NETWORK_UNAVAIL) → should NOT reset
  SDataBuf msg = {0};
  msg.pData = taosMemoryCalloc(1, 8);
  msg.len = 8;
  msg.pEpSet = (SEpSet*)taosMemoryCalloc(1, sizeof(SEpSet));

  __async_send_cb_fn_t handler = getMsgRspHandle(TDMT_MND_COMMIT_TXN);
  ASSERT_NE(handler, nullptr);
  handler(&request, &msg, TSDB_CODE_RPC_NETWORK_UNAVAIL);
  EXPECT_EQ(tsem_wait(&request.body.rspSem), 0);

  // State should be preserved for retry
  EXPECT_EQ(env.tscObj.txnState, UTXN_STAGE_ACTIVE);
  EXPECT_EQ(env.tscObj.txnId, 8002);
  EXPECT_NE(env.tscObj.pTxnVgSet, nullptr);

  // Cleanup
  (void)taosThreadMutexLock(&env.tscObj.mutex);
  tSimpleHashCleanup(env.tscObj.pTxnVgSet);
  env.tscObj.pTxnVgSet = NULL;
  (void)taosThreadMutexUnlock(&env.tscObj.mutex);

  tsem_destroy(&request.body.rspSem);
  g_fakeTxnEnv = nullptr;
#else
  GTEST_SKIP() << "requires Enterprise on Linux";
#endif
}

// COMMIT refused because a participant database was dropped meanwhile (mnode answers
// TSDB_CODE_TXN_NEED_ROLLBACK): the txn is still open on the mnode, so the client must keep its state
// and let the user ROLLBACK. Resetting here would leave the mnode txn orphaned until it times out.
TEST(txnStateCase, commitRspNeedRollbackKeepsState) {
#if defined(TD_ENTERPRISE) && defined(__linux__)
  FakeTxnEnv env;
  g_fakeTxnEnv = &env;
  g_rollbackReqCount.store(0);

  (void)taosThreadMutexLock(&env.tscObj.mutex);
  env.tscObj.txnState = UTXN_STAGE_ACTIVE;
  env.tscObj.txnId = 8004;
  env.tscObj.pTxnVgSet = tSimpleHashInit(8, taosGetDefaultHashFunction(TSDB_DATA_TYPE_INT));
  (void)taosThreadMutexUnlock(&env.tscObj.mutex);

  SRequestObj request = {0};
  request.pTscObj = &env.tscObj;
  ASSERT_EQ(tsem_init(&request.body.rspSem, 0, 0), 0);

  SDataBuf msg = {0};
  msg.pData = taosMemoryCalloc(1, 8);
  msg.len = 8;
  msg.pEpSet = (SEpSet*)taosMemoryCalloc(1, sizeof(SEpSet));

  __async_send_cb_fn_t handler = getMsgRspHandle(TDMT_MND_COMMIT_TXN);
  ASSERT_NE(handler, nullptr);
  handler(&request, &msg, TSDB_CODE_TXN_NEED_ROLLBACK);
  EXPECT_EQ(tsem_wait(&request.body.rspSem), 0);

  // The error reaches the caller, and the txn state is kept so ROLLBACK can still be issued.
  EXPECT_EQ(request.code, TSDB_CODE_TXN_NEED_ROLLBACK);
  EXPECT_EQ(env.tscObj.txnState, UTXN_STAGE_ACTIVE);
  EXPECT_EQ(env.tscObj.txnId, 8004);
  EXPECT_NE(env.tscObj.pTxnVgSet, nullptr);

  (void)taosThreadMutexLock(&env.tscObj.mutex);
  tSimpleHashCleanup(env.tscObj.pTxnVgSet);
  env.tscObj.pTxnVgSet = NULL;
  (void)taosThreadMutexUnlock(&env.tscObj.mutex);

  tsem_destroy(&request.body.rspSem);
  g_fakeTxnEnv = nullptr;
#else
  GTEST_SKIP() << "requires Enterprise on Linux";
#endif
}

TEST(txnStateCase, commitRspTxnNotExistResetsState) {
#if defined(TD_ENTERPRISE) && defined(__linux__)
  FakeTxnEnv env;
  g_fakeTxnEnv = &env;
  g_rollbackReqCount.store(0);

  // Simulate active transaction state
  (void)taosThreadMutexLock(&env.tscObj.mutex);
  env.tscObj.txnState = UTXN_STAGE_ACTIVE;
  env.tscObj.txnId = 8003;
  env.tscObj.pTxnVgSet = tSimpleHashInit(8, taosGetDefaultHashFunction(TSDB_DATA_TYPE_INT));
  (void)taosThreadMutexUnlock(&env.tscObj.mutex);

  SRequestObj request = {0};
  request.pTscObj = &env.tscObj;
  ASSERT_EQ(tsem_init(&request.body.rspSem, 0, 0), 0);

  // TXN_NOT_EXIST → terminal, should reset (txn expired on server)
  SDataBuf msg = {0};
  msg.pData = taosMemoryCalloc(1, 8);
  msg.len = 8;
  msg.pEpSet = (SEpSet*)taosMemoryCalloc(1, sizeof(SEpSet));

  __async_send_cb_fn_t handler = getMsgRspHandle(TDMT_MND_COMMIT_TXN);
  ASSERT_NE(handler, nullptr);
  handler(&request, &msg, TSDB_CODE_TXN_NOT_EXIST);
  EXPECT_EQ(tsem_wait(&request.body.rspSem), 0);

  // State should be reset (txn no longer exists on server)
  EXPECT_EQ(env.tscObj.txnState, 0);
  EXPECT_EQ(env.tscObj.txnId, 0);
  EXPECT_EQ(env.tscObj.pTxnVgSet, nullptr);

  tsem_destroy(&request.body.rspSem);
  g_fakeTxnEnv = nullptr;
#else
  GTEST_SKIP() << "requires Enterprise on Linux";
#endif
}

// ---- statements of a batch meta txn run one at a time on their connection (tscTxnAcquireStmtSlot) ----

namespace {
SRequestObj makeReq(STscObj* pTscObj, int64_t self) {
  SRequestObj req = {0};
  req.pTscObj = pTscObj;
  req.self = self;
  return req;
}
}  // namespace

TEST(txnStateCase, stmtSlotSerializesStatementsOfTxn) {
  FakeTxnEnv env;
  env.tscObj.txnId = 9001;
  SRequestObj reqA = makeReq(&env.tscObj, 101);
  SRequestObj reqB = makeReq(&env.tscObj, 102);
  SRequestObj subA = makeReq(&env.tscObj, 103);  // sub-request run on behalf of reqA
  subA.isSubReq = true;
  subA.relation.userRefId = reqA.self;

  bool acquired = false;
  ASSERT_EQ(tscTxnAcquireStmtSlot(&reqA, 9001, &acquired), TSDB_CODE_SUCCESS);
  EXPECT_TRUE(acquired);
  EXPECT_EQ(env.tscObj.txnStmtOwner, reqA.self);

  // a second statement of the txn while reqA runs: rejected, the slot stays reqA's
  EXPECT_EQ(tscTxnAcquireStmtSlot(&reqB, 9001, &acquired), TSDB_CODE_TXN_CONCURRENT_STMT);
  EXPECT_FALSE(acquired);
  EXPECT_EQ(env.tscObj.txnStmtOwner, reqA.self);

  // a retry of reqA and a sub-request of reqA pass on reqA's claim without taking it again
  EXPECT_EQ(tscTxnAcquireStmtSlot(&reqA, 9001, &acquired), TSDB_CODE_SUCCESS);
  EXPECT_FALSE(acquired);
  EXPECT_EQ(tscTxnAcquireStmtSlot(&subA, 9001, &acquired), TSDB_CODE_SUCCESS);
  EXPECT_FALSE(acquired);

  // only the owner gives the slot back: the sub-request's and reqB's completions leave it alone
  tscTxnReleaseStmtSlot(&subA);
  tscTxnReleaseStmtSlot(&reqB);
  EXPECT_EQ(env.tscObj.txnStmtOwner, reqA.self);
  tscTxnReleaseStmtSlot(&reqA);
  EXPECT_EQ(env.tscObj.txnStmtOwner, 0);
  tscTxnReleaseStmtSlot(&reqA);  // idempotent
  EXPECT_EQ(env.tscObj.txnStmtOwner, 0);

  // once reqA is done the next statement runs
  EXPECT_EQ(tscTxnAcquireStmtSlot(&reqB, 9001, &acquired), TSDB_CODE_SUCCESS);
  EXPECT_TRUE(acquired);
  tscTxnReleaseStmtSlot(&reqB);
  EXPECT_EQ(env.tscObj.txnStmtOwner, 0);
}

TEST(txnStateCase, stmtSlotNotTakenOutsideTxnOrForAnotherTxn) {
  FakeTxnEnv env;
  SRequestObj req = makeReq(&env.tscObj, 201);
  bool        acquired = true;

  // a statement outside any txn takes nothing, even while the connection has one
  env.tscObj.txnId = 9002;
  EXPECT_EQ(tscTxnAcquireStmtSlot(&req, 0, &acquired), TSDB_CODE_SUCCESS);
  EXPECT_FALSE(acquired);
  EXPECT_EQ(env.tscObj.txnStmtOwner, 0);

  // a statement of a txn that is no longer the connection's one never runs against the current txn's state
  EXPECT_EQ(tscTxnAcquireStmtSlot(&req, 9001, &acquired), TSDB_CODE_TXN_NOT_IN_PROGRESS);
  EXPECT_FALSE(acquired);
  EXPECT_EQ(env.tscObj.txnStmtOwner, 0);
}

TEST(txnStateCase, statementTxnIdentityFixedAtStart) {
  FakeTxnEnv env;
  SRequestObj early = makeReq(&env.tscObj, 301);

  // the statement starts before BEGIN completes ...
  env.tscObj.txnId = 0;
  tscReqFixTxnId(&early);
  EXPECT_TRUE(early.txnIdFixed);
  EXPECT_EQ(early.txnId, 0);

  // ... BEGIN completes while it is in flight: it stays a plain statement (a retry keeps the identity too)
  env.tscObj.txnId = 9003;
  tscReqFixTxnId(&early);
  EXPECT_EQ(early.txnId, 0);

#ifdef TD_ENTERPRISE
  // The txn check judges it by that identity. It carries no AST, which a statement of the txn may not do:
  // judged by the connection's current txnId it would be rejected as a txn statement.
  bool handled = false;
  EXPECT_EQ(tscCheckTxnState(&early, NULL, &handled), TSDB_CODE_SUCCESS);
  EXPECT_FALSE(handled);

  // a statement that starts after BEGIN belongs to the txn and is checked as such
  SRequestObj late = makeReq(&env.tscObj, 302);
  EXPECT_EQ(tscCheckTxnState(&late, NULL, &handled), TSDB_CODE_TXN_INVALID_OPERATION);
  EXPECT_TRUE(late.txnIdFixed);
  EXPECT_EQ(late.txnId, 9003);
#endif
}

TEST(txnStateCase, describeCreateStreamDoesNotChargeDdl) {
#ifdef TD_ENTERPRISE
  FakeTxnEnv env;
  env.tscObj.txnId = 9004;
  env.tscObj.txnState = UTXN_STAGE_ACTIVE;
  SDescribeStreamStmt stmt = {};
  stmt.type = QUERY_NODE_DESCRIBE_STREAM_STMT;
  SQuery query = {};
  query.pRoot = reinterpret_cast<SNode*>(&stmt);
  SRequestObj req = makeReq(&env.tscObj, 401);
  req.pQuery = &query;
  bool handled = false;
  ASSERT_EQ(tscCheckTxnState(&req, nullptr, &handled), TSDB_CODE_SUCCESS);
  EXPECT_EQ(env.tscObj.txnDdlCount, 0);
#else
  GTEST_SKIP() << "Enterprise metadata transactions required";
#endif
}

TEST(txnStateCase, ddlChargedOncePerStatement) {
#ifdef TD_ENTERPRISE
  FakeTxnEnv env;
  env.tscObj.txnId = 9004;
  env.tscObj.txnState = UTXN_STAGE_ACTIVE;

  SNode* pRoot = NULL;
  ASSERT_EQ(nodesMakeNode((ENodeType)QUERY_NODE_CREATE_TABLE_STMT, &pRoot), TSDB_CODE_SUCCESS);
  SQuery query = {};
  query.pRoot = pRoot;
  SRequestObj req = makeReq(&env.tscObj, 401);
  req.pQuery = &query;

  bool handled = false;
  ASSERT_EQ(tscCheckTxnState(&req, NULL, &handled), TSDB_CODE_SUCCESS);
  EXPECT_EQ(env.tscObj.txnDdlCount, 1);

  // a retry of the same statement (meta refresh etc.) is checked again but not charged again
  ASSERT_EQ(tscCheckTxnState(&req, NULL, &handled), TSDB_CODE_SUCCESS);
  EXPECT_EQ(env.tscObj.txnDdlCount, 1);

  // the same request object run again as a new statement (STMT reuse) is a new DDL: charged
  tscReqStartStatement(&req);
  EXPECT_FALSE(req.txnChecked);
  EXPECT_FALSE(req.txnIdFixed);
  ASSERT_EQ(tscCheckTxnState(&req, NULL, &handled), TSDB_CODE_SUCCESS);
  EXPECT_EQ(env.tscObj.txnDdlCount, 2);

  // a new statement after the txn ended takes the connection's new identity instead of the old txn's
  env.tscObj.txnId = 0;
  tscReqStartStatement(&req);
  ASSERT_EQ(tscCheckTxnState(&req, NULL, &handled), TSDB_CODE_SUCCESS);
  EXPECT_EQ(req.txnId, 0);
  EXPECT_EQ(env.tscObj.txnDdlCount, 2);

  nodesDestroyNode(pRoot);
#else
  GTEST_SKIP() << "requires Enterprise";
#endif
}

// ---- a statement's response that arrives after its txn ended must not write the txn-local state ----
// tscResetTxnState clears pTxnTableMeta / pTxnSuidMap but keeps them for the connection, so a late write would leave
// an entry of a finished txn behind, which the next txn would take for its own (tscTxnLocalWritable).

namespace {
STableMeta* makeTxnMeta(int8_t tableType, uint64_t uid) {
  STableMeta* p = static_cast<STableMeta*>(taosMemoryCalloc(1, sizeof(STableMeta) + 2 * sizeof(SSchema)));
  p->tableType = tableType;
  p->uid = uid;
  p->tableInfo.numOfColumns = 2;
  return p;
}

void freeTxnHashes(STscObj* pTscObj) {
  if (pTscObj->pTxnTableMeta != NULL) {
    void* pIter = taosHashIterate(pTscObj->pTxnTableMeta, NULL);
    while (pIter != NULL) {
      taosMemoryFreeClear(*(STableMeta**)pIter);
      pIter = taosHashIterate(pTscObj->pTxnTableMeta, pIter);
    }
    taosHashCleanup(pTscObj->pTxnTableMeta);
    pTscObj->pTxnTableMeta = NULL;
  }
  taosHashCleanup(pTscObj->pTxnSuidMap);
  pTscObj->pTxnSuidMap = NULL;
}

bool hasName(STscObj* pTscObj, const char* name) {
  return pTscObj->pTxnTableMeta != NULL && taosHashGet(pTscObj->pTxnTableMeta, name, strlen(name)) != NULL;
}
}  // namespace

TEST(txnStateCase, lateWriteOfFinishedTxnIsDropped) {
  FakeTxnEnv env;
  env.tscObj.txnId = 9101;
  ASSERT_EQ(tscTxnEnsureLocalMetaHashes(&env.tscObj), TSDB_CODE_SUCCESS);

  // the txn's own statement writes as usual
  ASSERT_EQ(tscTxnUpsertTableMeta(&env.tscObj, 9101, "1.db.t1", makeTxnMeta(TSDB_NORMAL_TABLE, 1), "cached"),
            TSDB_CODE_SUCCESS);
  EXPECT_TRUE(hasName(&env.tscObj, "1.db.t1"));
  ASSERT_EQ(tscTxnUpsertTableMeta(&env.tscObj, 9101, "1.db.t0", NULL, "drop"), TSDB_CODE_SUCCESS);
  EXPECT_TRUE(hasName(&env.tscObj, "1.db.t0"));

  // the txn is over (COMMIT / ROLLBACK cleared the hashes, which stay): a response of one of its statements comes
  // back late. The write is dropped and the meta it carried freed (ASAN: no leak), the call still succeeds.
  freeTxnHashes(&env.tscObj);
  env.tscObj.txnId = 0;
  ASSERT_EQ(tscTxnEnsureLocalMetaHashes(&env.tscObj), TSDB_CODE_SUCCESS);
  ASSERT_EQ(tscTxnUpsertTableMeta(&env.tscObj, 9101, "1.db.t2", makeTxnMeta(TSDB_NORMAL_TABLE, 2), "cached"),
            TSDB_CODE_SUCCESS);
  ASSERT_EQ(tscTxnUpsertTableMeta(&env.tscObj, 9101, "1.db.t3", NULL, "drop"), TSDB_CODE_SUCCESS);
  EXPECT_EQ(taosHashGetSize(env.tscObj.pTxnTableMeta), 0);

  // ... or after the next txn began: still not the statement's txn
  env.tscObj.txnId = 9102;
  ASSERT_EQ(tscTxnUpsertTableMeta(&env.tscObj, 9101, "1.db.t4", makeTxnMeta(TSDB_NORMAL_TABLE, 4), "cached"),
            TSDB_CODE_SUCCESS);
  EXPECT_FALSE(hasName(&env.tscObj, "1.db.t4"));

  // a late CREATE TABLE response (child table stub + suid map) and a late CREATE / ALTER STABLE response
  STableMetaRsp ctbRsp = {0};
  tstrncpy(ctbRsp.dbFName, "1.db", sizeof(ctbRsp.dbFName));
  tstrncpy(ctbRsp.tbName, "ct1", sizeof(ctbRsp.tbName));
  tstrncpy(ctbRsp.stbName, "stb", sizeof(ctbRsp.stbName));
  ctbRsp.tableType = TSDB_CHILD_TABLE;
  ctbRsp.tuid = 11;
  ctbRsp.suid = 10;
  ASSERT_EQ(tscTxnCacheCreateTbMeta(&env.tscObj, 9101, &ctbRsp), TSDB_CODE_SUCCESS);
  EXPECT_FALSE(hasName(&env.tscObj, "1.db.ct1"));
  uint64_t suid = 10;
  EXPECT_EQ(taosHashGet(env.tscObj.pTxnSuidMap, &suid, sizeof(suid)), nullptr);

  // the current txn's own statements are unaffected
  ASSERT_EQ(tscTxnCacheCreateTbMeta(&env.tscObj, 9102, &ctbRsp), TSDB_CODE_SUCCESS);
  EXPECT_TRUE(hasName(&env.tscObj, "1.db.ct1"));
  EXPECT_NE(taosHashGet(env.tscObj.pTxnSuidMap, &suid, sizeof(suid)), nullptr);

  freeTxnHashes(&env.tscObj);
}

// The bypass paths (SML / rawBlock / STMT / STMT2) claim the statement slot themselves, so they are serialised with
// the other statements of the txn, and keep COMMIT / ROLLBACK out while they run.
TEST(txnStateCase, bypassPathClaimsStmtSlot) {
  FakeTxnEnv env;
  env.tscObj.txnId = 9201;
  SRequestObj owner = makeReq(&env.tscObj, 501);
  SRequestObj bypass = makeReq(&env.tscObj, 502);
  owner.txnId = bypass.txnId = 9201;
  owner.txnIdFixed = bypass.txnIdFixed = true;

  ASSERT_EQ(tscTxnClaimStmtSlot(&owner), TSDB_CODE_SUCCESS);
  EXPECT_EQ(env.tscObj.txnStmtOwner, owner.self);
  EXPECT_EQ(tscTxnClaimStmtSlot(&bypass), TSDB_CODE_TXN_CONCURRENT_STMT);
  EXPECT_EQ(tscTxnClaimStmtSlot(&owner), TSDB_CODE_SUCCESS);  // retry of the owner (e.g. STMT2 internal retry)
  tscTxnReleaseStmtSlot(&owner);

  ASSERT_EQ(tscTxnClaimStmtSlot(&bypass), TSDB_CODE_SUCCESS);
  EXPECT_EQ(env.tscObj.txnStmtOwner, bypass.self);
  tscTxnReleaseStmtSlot(&bypass);
  EXPECT_EQ(env.tscObj.txnStmtOwner, 0);

  // outside a txn nothing is claimed
  SRequestObj plain = makeReq(&env.tscObj, 503);
  plain.txnIdFixed = true;
  EXPECT_EQ(tscTxnClaimStmtSlot(&plain), TSDB_CODE_SUCCESS);
  EXPECT_EQ(env.tscObj.txnStmtOwner, 0);

  // a statement of a finished txn does not run against the next one's state
  env.tscObj.txnId = 9202;
  EXPECT_EQ(tscTxnClaimStmtSlot(&bypass), TSDB_CODE_TXN_NOT_IN_PROGRESS);
  EXPECT_EQ(env.tscObj.txnStmtOwner, 0);
}
