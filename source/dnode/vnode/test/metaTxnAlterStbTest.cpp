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

/**
 * Regression test for the batch-meta-txn super-table ALTER path.
 *
 * Bug: metaAlterSuperTable() correctly preserved the ORIGINAL pre-txn version in
 * entry.txnOrigVer and wrote it to the B+ tree entry, but the txn.idx upsert was
 * fed pEntry->version (the intermediate in-txn version) instead. On a REPEATED
 * ALTER of the same STB within one txn, txn.idx therefore recorded an intermediate
 * version. The snapshot reader (metaSnapshotReaderOpen -> metaScanTxnEntries) treats
 * txn.idx's txnOrigVer as authoritative for lowering `sver` and building the
 * prev-version rescue map, so a follower catching up via snapshot during a pending
 * txn would get the wrong/missing pre-version rows.
 *
 * This test drives the REAL metaAlterSuperTable twice under one txnId and asserts
 * that metaScanTxnEntries reports the STB's txnOrigVer as the ORIGINAL pre-txn
 * version (V0), not the intermediate. It fails on the pre-fix code and passes after.
 */

#include <cinttypes>
#include <cstdio>
#include <cstring>
#include <initializer_list>
#include <string>

#include "gtest/gtest.h"
#include "stub.h"

extern "C" {
#include "dmRepair.h"
#include "meta.h"
#include "taoserror.h"
#include "tarray.h"
#include "tglobal.h"
#include "tmsg.h"
#include "tmsgcb.h"
#include "vnd.h"
#include "vnodeInt.h"
}

// Referenced by the meta audit-notify path (dmNotifyHdl.state stays 0 => no-op).
SDmNotifyHandle dmNotifyHdl = {};

extern "C" void    vnodeGetMetaPath(SVnode* pVnode, const char* metaDir, char* fname);
extern "C" int32_t metaOpenImpl(SVnode* pVnode, SMeta** ppMeta, const char* metaDir, int8_t rollback);

namespace {

const char* kTestDir = "/tmp/td_meta_txn_alter_stb_test";
const int64_t kSuid = 700001;
const char* kStbName = "stb_txn_alter";
const int64_t kTxnId = 42;

SRpcMsg gDirectMetaRsp = {};
int32_t gDirectMetaRspCount = 0;

void captureDirectMetaRsp(SRpcMsg* pMsg) {
  gDirectMetaRsp = *pMsg;
  ++gDirectMetaRspCount;
}

// Build a minimal 2-column (ts, v) row schema; nCols columns total.
void fillRowSchema(SSchemaWrapper* sw, int32_t nCols, int32_t schemaVer) {
  sw->nCols = nCols;
  sw->version = schemaVer;
  sw->pRsma = nullptr;
  sw->pSchema = (SSchema*)taosMemoryCalloc(nCols, sizeof(SSchema));
  // col 0: ts (timestamp, primary key)
  sw->pSchema[0].type = TSDB_DATA_TYPE_TIMESTAMP;
  sw->pSchema[0].flags = 0;
  sw->pSchema[0].colId = 1;
  sw->pSchema[0].bytes = 8;
  tstrncpy(sw->pSchema[0].name, "ts", TSDB_COL_NAME_LEN);
  for (int32_t i = 1; i < nCols; i++) {
    sw->pSchema[i].type = TSDB_DATA_TYPE_INT;
    sw->pSchema[i].flags = 0;
    sw->pSchema[i].colId = (col_id_t)(i + 1);
    sw->pSchema[i].bytes = 4;
    snprintf(sw->pSchema[i].name, TSDB_COL_NAME_LEN, "c%d", i);
  }
}

void fillTagSchema(SSchemaWrapper* sw, int32_t schemaVer) {
  sw->nCols = 1;
  sw->version = schemaVer;
  sw->pRsma = nullptr;
  sw->pSchema = (SSchema*)taosMemoryCalloc(1, sizeof(SSchema));
  sw->pSchema[0].type = TSDB_DATA_TYPE_INT;
  sw->pSchema[0].flags = 0;
  sw->pSchema[0].colId = 100;
  sw->pSchema[0].bytes = 4;
  tstrncpy(sw->pSchema[0].name, "t1", TSDB_COL_NAME_LEN);
}

void fillColCmpr(SColCmprWrapper* cw, const SSchemaWrapper* row) {
  cw->nCols = row->nCols;
  cw->version = row->version;
  cw->pColCmpr = (SColCmpr*)taosMemoryCalloc(row->nCols, sizeof(SColCmpr));
  for (int32_t i = 0; i < row->nCols; i++) {
    cw->pColCmpr[i].id = row->pSchema[i].colId;
    cw->pColCmpr[i].alg = createDefaultColCmprByType(row->pSchema[i].type);
  }
}

// Build an SVCreateStbReq with `nRowCols` row columns (ts + nRowCols-1 data cols).
void buildStbReq(SVCreateStbReq* req, int32_t nRowCols, int32_t schemaVer, txn_id_t txnId) {
  memset(req, 0, sizeof(*req));
  req->name = (char*)kStbName;
  req->suid = kSuid;
  req->colCmpred = 1;
  req->txnId = txnId;
  fillRowSchema(&req->schemaRow, nRowCols, schemaVer);
  fillTagSchema(&req->schemaTag, schemaVer);
  fillColCmpr(&req->colCmpr, &req->schemaRow);
}

void freeStbReq(SVCreateStbReq* req) {
  taosMemoryFreeClear(req->schemaRow.pSchema);
  taosMemoryFreeClear(req->schemaTag.pSchema);
  taosMemoryFreeClear(req->colCmpr.pColCmpr);
}

// Look up the scanned txn.idx entry for kSuid; returns txnOrigVer or INT64_MIN if absent.
int64_t scanStbTxnOrigVer(SMeta* pMeta, int8_t* pStatusOut) {
  SArray* pArr = nullptr;
  int32_t code = metaScanTxnEntries(pMeta, &pArr);
  if (code != 0 || pArr == nullptr) return INT64_MIN;
  int64_t found = INT64_MIN;
  for (int32_t i = 0; i < (int32_t)taosArrayGetSize(pArr); i++) {
    SMetaTxnScanEntry* e = (SMetaTxnScanEntry*)taosArrayGet(pArr, i);
    if (e->uid == kSuid) {
      found = e->txnOrigVer;
      if (pStatusOut) *pStatusOut = e->txnStatus;
      break;
    }
  }
  taosArrayDestroy(pArr);
  return found;
}

}  // namespace

TEST(VnodeTableMeta, DirectRequestUsesResponseMessageType) {
  SVnode vnode = {};
  vnode.config.vgId = 1;
  vnode.config.szPage = 4096;
  vnode.config.szCache = 256;
  vnode.path = const_cast<char*>(kTestDir);

  taosRemoveDir(kTestDir);
  taosMkDir(kTestDir);

  SMeta* pMeta = nullptr;
  ASSERT_EQ(0, metaOpen(&vnode, &pMeta, 0));
  ASSERT_NE(nullptr, pMeta);
  vnode.pMeta = pMeta;
  ASSERT_EQ(0, metaBegin(pMeta, META_BEGIN_HEAP_OS));
  SVCreateStbReq createReq = {};
  buildStbReq(&createReq, 2, 0, 0);
  int32_t code = metaCreateSuperTable(pMeta, 100, &createReq);
  freeStbReq(&createReq);
  ASSERT_EQ(0, code);
  ASSERT_EQ(0, metaCommit(pMeta, pMeta->txn));

  STableInfoReq infoReq = {};
  infoReq.option = REQ_OPT_TBUID;
  snprintf(infoReq.tbName, sizeof(infoReq.tbName), "%" PRId64, kSuid);
  int32_t reqLen = tSerializeSTableInfoReq(nullptr, 0, &infoReq);
  ASSERT_GT(reqLen, 0);
  void* pReq = taosMemoryMalloc(reqLen);
  ASSERT_NE(nullptr, pReq);
  ASSERT_EQ(reqLen, tSerializeSTableInfoReq(pReq, reqLen, &infoReq));
  SRpcMsg msg = {};
  msg.msgType = TDMT_VND_TABLE_META;
  msg.pCont = pReq;
  msg.contLen = reqLen;

  gDirectMetaRsp = {};
  gDirectMetaRspCount = 0;
  {
    Stub stub;
    stub.set(tmsgSendRsp, captureDirectMetaRsp);
    EXPECT_EQ(TSDB_CODE_SUCCESS, vnodeGetTableMeta(&vnode, &msg, true));
  }
  ASSERT_EQ(1, gDirectMetaRspCount);
  EXPECT_EQ(TDMT_VND_TABLE_META_RSP, gDirectMetaRsp.msgType);
  EXPECT_EQ(TSDB_CODE_SUCCESS, gDirectMetaRsp.code);
  ASSERT_NE(nullptr, gDirectMetaRsp.pCont);

  STableMetaRsp metaRsp = {};
  ASSERT_EQ(TSDB_CODE_SUCCESS, tDeserializeSTableMetaRsp(gDirectMetaRsp.pCont, gDirectMetaRsp.contLen, &metaRsp));
  EXPECT_EQ(kSuid, metaRsp.suid);
  EXPECT_EQ(TSDB_SUPER_TABLE, metaRsp.tableType);
  EXPECT_STREQ(kStbName, metaRsp.tbName);
  tFreeSTableMetaRsp(&metaRsp);
  rpcFreeCont(gDirectMetaRsp.pCont);
  taosMemoryFree(pReq);
  metaClose(&pMeta);
  taosRemoveDir(kTestDir);
}

// ============================================================================
// Repeated STB ALTER within one txn must record the ORIGINAL pre-txn version in
// txn.idx (the snapshot reader's authoritative source), not the intermediate one.
// ============================================================================
TEST(MetaTxnAlterStb, RepeatedAlterRecordsOriginalPrevVerInTxnIdx) {
  // Minimal SVnode: metaOpenImpl needs config.{szPage,szCache,tdbEncryptData};
  // the STB handlers need config.vgId and cacheLast==0 (skip tsdb cache path).
  SVnode vnode;
  memset(&vnode, 0, sizeof(vnode));
  vnode.config.vgId = 1;
  vnode.config.szPage = 4096;
  vnode.config.szCache = 256;
  vnode.config.cacheLast = 0;  // TSDB_CACHE_NO => STB-update skips pTsdb deref
  memset(&vnode.config.tdbEncryptData, 0, sizeof(vnode.config.tdbEncryptData));

  taosRemoveDir(kTestDir);
  taosMkDir(kTestDir);
  vnode.path = (char*)kTestDir;

  SMeta* pMeta = nullptr;
  ASSERT_EQ(metaOpen(&vnode, &pMeta, 0), 0);
  ASSERT_NE(pMeta, nullptr);
  vnode.pMeta = pMeta;

  // ── V100: CREATE the super table (committed baseline, no txn marker) ──
  const int64_t V0 = 100;
  {
    ASSERT_EQ(metaBegin(pMeta, META_BEGIN_HEAP_OS), 0);
    SVCreateStbReq req;
    buildStbReq(&req, /*nRowCols=*/2, /*schemaVer=*/0, /*txnId=*/0);
    int32_t code = metaCreateSuperTable(pMeta, V0, &req);
    freeStbReq(&req);
    ASSERT_EQ(code, 0);
    ASSERT_EQ(metaCommit(pMeta, pMeta->txn), 0);
  }

  // ── V101: first in-txn ALTER (add column c2) → PRE_ALTER, txnOrigVer should be V0 ──
  const int64_t V1 = 101;
  {
    ASSERT_EQ(metaBegin(pMeta, META_BEGIN_HEAP_OS), 0);
    SVCreateStbReq req;
    buildStbReq(&req, /*nRowCols=*/3, /*schemaVer=*/1, /*txnId=*/kTxnId);
    int32_t code = metaAlterSuperTable(pMeta, V1, &req);
    freeStbReq(&req);
    ASSERT_EQ(code, 0);
    ASSERT_EQ(metaCommit(pMeta, pMeta->txn), 0);
  }

  int8_t  st1 = -1;
  int64_t origAfter1 = scanStbTxnOrigVer(pMeta, &st1);
  EXPECT_EQ(st1, META_TXN_PRE_ALTER);
  EXPECT_EQ(origAfter1, V0) << "after 1st ALTER, txn.idx txnOrigVer must be the pre-txn version";

  // ── V102: second in-txn ALTER (add column c3) → still same txn ──
  // pEntry->version is now V1 (intermediate). The buggy code fed V1 to txn.idx;
  // the fix feeds the preserved entry.txnOrigVer (== V0).
  const int64_t V2 = 102;
  {
    ASSERT_EQ(metaBegin(pMeta, META_BEGIN_HEAP_OS), 0);
    SVCreateStbReq req;
    buildStbReq(&req, /*nRowCols=*/4, /*schemaVer=*/2, /*txnId=*/kTxnId);
    int32_t code = metaAlterSuperTable(pMeta, V2, &req);
    freeStbReq(&req);
    ASSERT_EQ(code, 0);
    ASSERT_EQ(metaCommit(pMeta, pMeta->txn), 0);
  }

  int8_t  st2 = -1;
  int64_t origAfter2 = scanStbTxnOrigVer(pMeta, &st2);
  EXPECT_EQ(st2, META_TXN_PRE_ALTER);
  // The core assertion: repeated ALTER must NOT overwrite txn.idx with the
  // intermediate version V1. It must stay the original pre-txn version V0.
  EXPECT_EQ(origAfter2, V0)
      << "REGRESSION: repeated STB ALTER recorded intermediate version in txn.idx "
         "instead of the original pre-txn version (snapshot sync would ship the wrong prev-version)";
  EXPECT_NE(origAfter2, V1) << "txn.idx must not hold the intermediate in-txn version";

  metaClose(&pMeta);
  taosRemoveDir(kTestDir);
}

// ============================================================================
// Security hardening: wire-supplied schemas / suid / colRef strings must be
// rejected instead of being persisted or copied into fixed-size buffers.
// ============================================================================
extern "C" int meteDecodeColRefEntry(SDecoder* pDecoder, SMetaEntry* pME);

namespace {

class MetaStbHardeningTest : public ::testing::Test {
 protected:
  void SetUp() override {
    memset(&vnode_, 0, sizeof(vnode_));
    vnode_.config.vgId = 1;
    vnode_.config.szPage = 4096;
    vnode_.config.szCache = 256;
    vnode_.config.cacheLast = 0;
    taosRemoveDir(kTestDir);
    taosMkDir(kTestDir);
    vnode_.path = (char*)kTestDir;
    ASSERT_EQ(0, metaOpen(&vnode_, &pMeta_, 0));
    ASSERT_NE(nullptr, pMeta_);
    vnode_.pMeta = pMeta_;
    ASSERT_EQ(0, metaBegin(pMeta_, META_BEGIN_HEAP_OS));
  }

  void TearDown() override {
    metaClose(&pMeta_);
    taosRemoveDir(kTestDir);
  }

  int32_t createStb(int32_t nRowCols, int64_t version) {
    SVCreateStbReq req;
    buildStbReq(&req, nRowCols, 0, 0);
    int32_t code = metaCreateSuperTable(pMeta_, version, &req);
    freeStbReq(&req);
    return code;
  }

  SVnode vnode_;
  SMeta* pMeta_ = nullptr;
};

}  // namespace

TEST_F(MetaStbHardeningTest, AlterWithForeignSuidRejected) {
  ASSERT_EQ(0, createStb(2, 100));

  SVCreateStbReq req;
  buildStbReq(&req, 3, 1, 0);
  req.suid = kSuid + 1;  // names the existing table but carries another table's suid
  int32_t code = metaAlterSuperTable(pMeta_, 101, &req);
  freeStbReq(&req);
  EXPECT_EQ(TSDB_CODE_INVALID_MSG, code);

  // the matching suid is still accepted
  buildStbReq(&req, 3, 1, 0);
  code = metaAlterSuperTable(pMeta_, 102, &req);
  freeStbReq(&req);
  EXPECT_EQ(0, code);
}

namespace {

bool gAlterOnStatsUnlock = false;
int32_t gStatsAlterCode = 0;

int32_t twoChildTables(SVnode*, int64_t, int64_t* num) {
  *num = 2;
  return TSDB_CODE_SUCCESS;
}

void alterAtStatsUnlock(SMeta* pMeta) {
  EXPECT_EQ(0, taosThreadRwlockUnlock(&pMeta->lock));
  if (!gAlterOnStatsUnlock) return;
  gAlterOnStatsUnlock = false;

  // Deterministically schedule two ALTERs at the reader's first lock handoff.
  // Before the fix this is after the scan, but before its stale cache upsert.
  for (int32_t schemaVer = 1; schemaVer <= 2; ++schemaVer) {
    SVCreateStbReq req;
    buildStbReq(&req, 2 + schemaVer, schemaVer, 0);
    gStatsAlterCode = metaAlterSuperTable(pMeta, 100 + schemaVer, &req);
    freeStbReq(&req);
    if (gStatsAlterCode != 0) return;
  }
}

}  // namespace

TEST_F(MetaStbHardeningTest, StatsCacheMissDoesNotOverwriteConsecutiveAlters) {
  ASSERT_EQ(0, createStb(2, 100));
  metaWLock(pMeta_);
  int32_t dropCode = metaStatsCacheDrop(pMeta_, kSuid);
  metaULock(pMeta_);
  ASSERT_TRUE(dropCode == 0 || dropCode == TSDB_CODE_NOT_FOUND);

  int64_t childCount = 0;
  int32_t columnCount = 0;
  gStatsAlterCode = 0;
  gAlterOnStatsUnlock = true;
  {
    Stub stub;
    stub.set(vnodeGetCtbNum, twoChildTables);
    stub.set(metaULock, alterAtStatsUnlock);
    ASSERT_EQ(0, metaGetStbStats(&vnode_, kSuid, &childCount, &columnCount, nullptr));
    ASSERT_EQ(0, gStatsAlterCode);
    EXPECT_FALSE(gAlterOnStatsUnlock);
    EXPECT_EQ(2, childCount);
    EXPECT_EQ(4, columnCount);

    // A second lookup must retain both additions, including the cached path.
    ASSERT_EQ(0, metaGetStbStats(&vnode_, kSuid, &childCount, &columnCount, nullptr));
    EXPECT_EQ(4, columnCount);
    int64_t timeseries = 0;
    ASSERT_EQ(0, vnodeGetTimeSeriesNum(&vnode_, &timeseries));
    EXPECT_EQ(6, timeseries);  // Two children * three non-timestamp columns.
  }
}

TEST_F(MetaStbHardeningTest, CreateWithInvalidColumnTypeRejected) {
  const int8_t badTypes[] = {(int8_t)-1, (int8_t)TSDB_DATA_TYPE_MAX, (int8_t)100, (int8_t)-128};
  int64_t      version = 100;
  for (size_t i = 0; i < sizeof(badTypes) / sizeof(badTypes[0]); ++i) {
    SVCreateStbReq req;
    buildStbReq(&req, 3, 0, 0);
    req.schemaRow.pSchema[1].type = badTypes[i];
    EXPECT_EQ(TSDB_CODE_INVALID_MSG, metaCreateSuperTable(pMeta_, version++, &req)) << "row type " << (int)badTypes[i];
    freeStbReq(&req);

    buildStbReq(&req, 3, 0, 0);
    req.schemaTag.pSchema[0].type = badTypes[i];
    EXPECT_EQ(TSDB_CODE_INVALID_MSG, metaCreateSuperTable(pMeta_, version++, &req)) << "tag type " << (int)badTypes[i];
    freeStbReq(&req);
  }

  // an empty row schema is rejected as well
  SVCreateStbReq req;
  buildStbReq(&req, 3, 0, 0);
  req.schemaRow.nCols = 0;
  EXPECT_EQ(TSDB_CODE_INVALID_MSG, metaCreateSuperTable(pMeta_, version++, &req));
  req.schemaRow.nCols = 3;
  freeStbReq(&req);

  // nothing was created: a valid request still succeeds afterwards
  EXPECT_EQ(0, createStb(3, version));
}

TEST_F(MetaStbHardeningTest, AlterWithInvalidColumnTypeRejected) {
  ASSERT_EQ(0, createStb(2, 100));
  SVCreateStbReq req;
  buildStbReq(&req, 3, 1, 0);
  req.schemaRow.pSchema[2].type = 100;
  EXPECT_EQ(TSDB_CODE_INVALID_MSG, metaAlterSuperTable(pMeta_, 101, &req));
  freeStbReq(&req);
}

TEST(MetaColRefDecode, OversizedColRefStringRejected) {
  const int32_t kLen = 600;  // far larger than refDbName[TSDB_DB_NAME_LEN]
  std::string   longStr(kLen, 'x');

  for (int field = 0; field < 3; ++field) {
    uint8_t  buf[4096] = {0};
    SEncoder enc;
    tEncoderInit(&enc, buf, sizeof(buf));
    ASSERT_EQ(0, tEncodeI32v(&enc, 1));  // nCols
    ASSERT_EQ(0, tEncodeI32v(&enc, 1));  // version
    ASSERT_EQ(0, tEncodeI8(&enc, 1));    // hasRef
    ASSERT_EQ(0, tEncodeI16v(&enc, 1));  // id
    ASSERT_EQ(0, tEncodeCStr(&enc, field == 0 ? longStr.c_str() : "db"));
    ASSERT_EQ(0, tEncodeCStr(&enc, field == 1 ? longStr.c_str() : "tb"));
    ASSERT_EQ(0, tEncodeCStr(&enc, field == 2 ? longStr.c_str() : "col"));
    uint32_t len = enc.pos;
    tEncoderClear(&enc);

    SDecoder   dec;
    SMetaEntry entry = {};
    tDecoderInit(&dec, buf, len);
    EXPECT_NE(0, meteDecodeColRefEntry(&dec, &entry)) << "field " << field;
    tDecoderClear(&dec);
  }

  // well-formed strings still decode
  uint8_t  buf[256] = {0};
  SEncoder enc;
  tEncoderInit(&enc, buf, sizeof(buf));
  ASSERT_EQ(0, tEncodeI32v(&enc, 1));
  ASSERT_EQ(0, tEncodeI32v(&enc, 1));
  ASSERT_EQ(0, tEncodeI8(&enc, 1));
  ASSERT_EQ(0, tEncodeI16v(&enc, 1));
  ASSERT_EQ(0, tEncodeCStr(&enc, "db"));
  ASSERT_EQ(0, tEncodeCStr(&enc, "tb"));
  ASSERT_EQ(0, tEncodeCStr(&enc, "col"));
  uint32_t len = enc.pos;
  tEncoderClear(&enc);
  SDecoder   dec;
  SMetaEntry entry = {};
  tDecoderInit(&dec, buf, len);
  EXPECT_EQ(0, meteDecodeColRefEntry(&dec, &entry));
  tDecoderClear(&dec);
}

TEST(MetaColRefDecode, InvalidColRefCountRejected) {
  uint8_t  buf[64] = {0};
  SEncoder enc;
  tEncoderInit(&enc, buf, sizeof(buf));
  ASSERT_EQ(0, tEncodeI32v(&enc, 1 << 30));  // nCols far beyond TSDB_MAX_COLUMNS
  ASSERT_EQ(0, tEncodeI32v(&enc, 1));
  uint32_t len = enc.pos;
  tEncoderClear(&enc);

  SDecoder   dec;
  SMetaEntry entry = {};
  tDecoderInit(&dec, buf, len);
  EXPECT_EQ(TSDB_CODE_INVALID_MSG, meteDecodeColRefEntry(&dec, &entry));
  tDecoderClear(&dec);
}

// ============================================================================
// In-place storage replace (used by "compact ... meta_only"): readers keep the SMeta pointer, its lock and the cache
// container across the swap and only take pMeta->lock before they touch the storage, so none of them may change.
// ============================================================================
TEST(MetaStorageReplace, SMetaLockAndCacheContainerSurviveReopen) {
  SVnode vnode;
  memset(&vnode, 0, sizeof(vnode));
  vnode.config.vgId = 1;
  vnode.config.szPage = 4096;
  vnode.config.szCache = 256;
  vnode.config.cacheLast = 0;
  memset(&vnode.config.tdbEncryptData, 0, sizeof(vnode.config.tdbEncryptData));

  taosRemoveDir(kTestDir);
  taosMkDir(kTestDir);
  vnode.path = (char*)kTestDir;

  SMeta* pMeta = nullptr;
  ASSERT_EQ(0, metaOpen(&vnode, &pMeta, 0));
  ASSERT_NE(nullptr, pMeta);
  vnode.pMeta = pMeta;

  // Committed baseline: one virtual super table.
  {
    ASSERT_EQ(0, metaBegin(pMeta, META_BEGIN_HEAP_OS));
    SVCreateStbReq req;
    buildStbReq(&req, /*nRowCols=*/2, /*schemaVer=*/0, /*txnId=*/0);
    req.virtualStb = 1;
    int32_t code = metaCreateSuperTable(pMeta, 100, &req);
    freeStbReq(&req);
    ASSERT_EQ(0, code);
    // same order as vnodePrepareCommit()/vnodeCommitImpl(): remember the txn, commit and clear pMeta->txn, then finish
    // with the remembered txn. After vnodeSyncCommit() pMeta->txn is NULL when the meta compact starts.
    TXN* txn = pMeta->txn;
    ASSERT_EQ(0, metaPrepareAsyncCommit(pMeta));
    ASSERT_EQ(0, metaFinishCommit(pMeta, txn));
    ASSERT_EQ(nullptr, pMeta->txn);
  }

  // warm the entry cache so the reset has something to drop
  SMetaInfo info = {};
  ASSERT_EQ(0, metaGetInfo(pMeta, kSuid, &info, nullptr));

  SMeta*      pMetaBefore = pMeta;
  void*       pLockBefore = &pMeta->lock;
  SMetaCache* pCacheBefore = pMeta->pCache;
  ASSERT_NE(nullptr, pCacheBefore);
  SHashObj* const pSuidGenBefore = pMeta->vtableSuidGen;
  const int64_t suidGenBefore = metaGetVtableSuidGen(pMeta, kSuid);
  ASSERT_GT(suidGenBefore, 0);
  ASSERT_EQ(1, taosHashGetSize(pSuidGenBefore));
  // generation stamps: stream readers compare them for equality, so they must not restart from a fresh object's value
  int64_t tableGenBefore = atomic_load_64(&pMeta->tableEntryGen);
  int64_t vtableGenBefore = atomic_load_64(&pMeta->vtableGen);
  ASSERT_GT(tableGenBefore, 0);  // the create above bumped it

  metaWLock(pMeta);
  metaCloseStorage(pMeta);
  // storage is gone, but the object, the lock, the cache container, pVnode and path are not
  EXPECT_EQ(nullptr, pMeta->pEnv);
  EXPECT_EQ(nullptr, pMeta->pTbDb);
  EXPECT_EQ(nullptr, pMeta->pUidIdx);
  EXPECT_EQ(pCacheBefore, pMeta->pCache);
  EXPECT_EQ(pSuidGenBefore, pMeta->vtableSuidGen);
  EXPECT_EQ(&vnode, pMeta->pVnode);
  EXPECT_NE(nullptr, pMeta->path);
  EXPECT_EQ(tableGenBefore, atomic_load_64(&pMeta->tableEntryGen));
  EXPECT_EQ(vtableGenBefore, atomic_load_64(&pMeta->vtableGen));

  // reopen from the meta directory and move the fresh storage into the live object, the way the swap does
  SMeta* pReopened = nullptr;
  ASSERT_EQ(0, metaOpenImpl(&vnode, &pReopened, VNODE_META_DIR, 0));
  ASSERT_NE(nullptr, pReopened);
  metaReplaceStorage(pMeta, pReopened);
  metaULock(pMeta);

  EXPECT_EQ(pMetaBefore, pMeta);
  EXPECT_EQ((void*)&pMeta->lock, pLockBefore);
  EXPECT_EQ(pCacheBefore, pMeta->pCache);
  EXPECT_NE(nullptr, pMeta->pEnv);
  EXPECT_NE(nullptr, pMeta->pUidIdx);
  // The reopen itself opens no txn (metaOpenImpl() does not call metaBegin()); the next vnodeBegin() starts one after
  // the swap. Assert the swap left none behind rather than assuming one was started and cleared.
  EXPECT_EQ(nullptr, pMeta->txn);
  // bumped, never reset: every stamp taken before the swap is now stale
  EXPECT_GT(atomic_load_64(&pMeta->tableEntryGen), tableGenBefore);
  EXPECT_GT(atomic_load_64(&pMeta->vtableGen), vtableGenBefore);
  EXPECT_EQ(pSuidGenBefore, pMeta->vtableSuidGen);
  EXPECT_EQ(0, taosHashGetSize(pSuidGenBefore));
  EXPECT_GT(atomic_load_64(&pMeta->vtableGenForAll), vtableGenBefore);
  EXPECT_GT(metaGetVtableSuidGen(pMeta, kSuid), suidGenBefore);

  // the data written before the swap is still there, read through the same SMeta pointer
  SMetaInfo after = {};
  EXPECT_EQ(0, metaGetInfo(pMeta, kSuid, &after, nullptr));
  EXPECT_EQ(info.uid, after.uid);
  EXPECT_EQ(info.version, after.version);

  // the lock still works after the swap
  metaRLock(pMeta);
  metaULock(pMeta);

  metaClose(&pMeta);
  taosRemoveDir(kTestDir);
}

// ============================================================================
// Directory swap of "compact ... meta_only": the compacted meta is written to meta.tmp, opened and closed with
// metaOpenCompacted(), then swapped in with two renames (meta -> meta.backup, meta.tmp -> meta) and opened again from
// its final name. A crash between any two steps must be settled by the next metaOpen().
// ============================================================================
namespace {

class MetaCompactSwapTest : public ::testing::Test {
 protected:
  void SetUp() override {
    memset(&vnode_, 0, sizeof(vnode_));
    vnode_.config.vgId = 1;
    vnode_.config.szPage = 4096;
    vnode_.config.szCache = 256;
    vnode_.config.cacheLast = 0;
    memset(&vnode_.config.tdbEncryptData, 0, sizeof(vnode_.config.tdbEncryptData));
    taosRemoveDir(kTestDir);
    taosMkDir(kTestDir);
    vnode_.path = (char*)kTestDir;
    vnodeGetMetaPath(&vnode_, VNODE_META_DIR, metaDir_);
    vnodeGetMetaPath(&vnode_, VNODE_META_TMP_DIR, tmpDir_);
    vnodeGetMetaPath(&vnode_, VNODE_META_BACKUP_DIR, backupDir_);
  }

  void TearDown() override { taosRemoveDir(kTestDir); }

  // Write a committed meta into metaDir (VNODE_META_DIR or VNODE_META_TMP_DIR). withStb adds the super table kSuid,
  // which tells the two metas apart after the next open.
  void writeMeta(const char* metaDir, bool withStb) {
    SMeta* pMeta = nullptr;
    ASSERT_EQ(0, metaOpenImpl(&vnode_, &pMeta, metaDir, 0));
    vnode_.pMeta = pMeta;
    ASSERT_EQ(0, metaBegin(pMeta, META_BEGIN_HEAP_OS));
    if (withStb) {
      SVCreateStbReq req;
      buildStbReq(&req, /*nRowCols=*/2, /*schemaVer=*/0, /*txnId=*/0);
      int32_t code = metaCreateSuperTable(pMeta, 100, &req);
      freeStbReq(&req);
      ASSERT_EQ(0, code);
    }
    TXN* txn = pMeta->txn;
    ASSERT_EQ(0, metaPrepareAsyncCommit(pMeta));
    ASSERT_EQ(0, metaFinishCommit(pMeta, txn));
    metaClose(&pMeta);
    vnode_.pMeta = nullptr;
  }

  // Open the vnode's meta the way vnodeOpen() does and report whether kSuid is in it.
  bool openHasStb() {
    SMeta* pMeta = nullptr;
    EXPECT_EQ(0, metaOpen(&vnode_, &pMeta, 0));
    if (pMeta == nullptr) return false;
    vnode_.pMeta = pMeta;
    SMetaInfo info = {};
    bool      found = (metaGetInfo(pMeta, kSuid, &info, nullptr) == 0);
    metaClose(&pMeta);
    vnode_.pMeta = nullptr;
    return found;
  }

  // Make a meta dir impossible to open: main.tdb becomes a directory, so tdbOpen() fails cleanly.
  void breakMeta(const char* dir) {
    char mainDb[TSDB_PATH_LEN] = {0};
    snprintf(mainDb, sizeof(mainDb), "%s%smain.tdb", dir, TD_DIRSEP);
    ASSERT_TRUE(taosCheckExistFile(mainDb));
    ASSERT_EQ(0, taosRemoveFile(mainDb));
    ASSERT_EQ(0, taosMkDir(mainDb));
  }

  SVnode vnode_;
  char   metaDir_[TSDB_PATH_LEN] = {0};
  char   tmpDir_[TSDB_PATH_LEN] = {0};
  char   backupDir_[TSDB_PATH_LEN] = {0};
};

}  // namespace

// The open must not reset the meta.tmp a rebuild has just written, and must hand the storage back to the caller.
TEST_F(MetaCompactSwapTest, CheckOpenKeepsTheCompactedMeta) {
  writeMeta(VNODE_META_TMP_DIR, /*withStb=*/true);

  SMeta* pCompacted = nullptr;
  EXPECT_EQ(0, metaOpenCompacted(&vnode_, &pCompacted));
  ASSERT_NE(nullptr, pCompacted);
  ASSERT_TRUE(taosCheckExistFile(tmpDir_));
  metaClose(&pCompacted);  // released before the renames below: an open storage keeps meta.tmp busy

  // the content is still there: swap it in by hand and read it back
  writeMeta(VNODE_META_DIR, /*withStb=*/false);
  ASSERT_EQ(0, taosRenameFile(metaDir_, backupDir_));
  ASSERT_EQ(0, taosRenameFile(tmpDir_, metaDir_));
  EXPECT_TRUE(openHasStb());
}

// An open would create a missing directory and succeed on an empty meta: the check must refuse instead.
TEST_F(MetaCompactSwapTest, CheckOpenRejectsMissingDir) {
  ASSERT_FALSE(taosCheckExistFile(tmpDir_));
  SMeta* pCompacted = nullptr;
  EXPECT_NE(0, metaOpenCompacted(&vnode_, &pCompacted));
  EXPECT_EQ(nullptr, pCompacted);
  EXPECT_FALSE(taosCheckExistFile(tmpDir_));
}

TEST_F(MetaCompactSwapTest, CheckOpenRejectsBrokenMeta) {
  writeMeta(VNODE_META_TMP_DIR, /*withStb=*/true);
  breakMeta(tmpDir_);
  SMeta* pCompacted = nullptr;
  EXPECT_NE(0, metaOpenCompacted(&vnode_, &pCompacted));
  EXPECT_EQ(nullptr, pCompacted);
}

// Crash before the first rename (or after the swap was undone): the old meta stays, meta.tmp is dropped.
TEST_F(MetaCompactSwapTest, OpenKeepsOldMetaBeforeSwap) {
  writeMeta(VNODE_META_DIR, /*withStb=*/true);
  writeMeta(VNODE_META_TMP_DIR, /*withStb=*/false);

  EXPECT_TRUE(openHasStb());
  EXPECT_TRUE(taosCheckExistFile(metaDir_));
  EXPECT_FALSE(taosCheckExistFile(tmpDir_));
  EXPECT_FALSE(taosCheckExistFile(backupDir_));
}

// Crash between the two renames: the checked compacted meta is adopted, the old one is dropped.
TEST_F(MetaCompactSwapTest, OpenAdoptsCompactedMetaBetweenRenames) {
  writeMeta(VNODE_META_DIR, /*withStb=*/false);
  writeMeta(VNODE_META_TMP_DIR, /*withStb=*/true);
  ASSERT_EQ(0, taosRenameFile(metaDir_, backupDir_));

  EXPECT_TRUE(openHasStb());
  EXPECT_TRUE(taosCheckExistFile(metaDir_));
  EXPECT_FALSE(taosCheckExistFile(tmpDir_));
  EXPECT_FALSE(taosCheckExistFile(backupDir_));
}

// Crash after the swap, before the backup was removed (or the reopen failed for lack of resources): the compacted meta
// stays, the backup is dropped.
TEST_F(MetaCompactSwapTest, OpenDropsBackupAfterSwap) {
  writeMeta(VNODE_META_DIR, /*withStb=*/false);
  writeMeta(VNODE_META_TMP_DIR, /*withStb=*/true);
  ASSERT_EQ(0, taosRenameFile(metaDir_, backupDir_));
  ASSERT_EQ(0, taosRenameFile(tmpDir_, metaDir_));

  EXPECT_TRUE(openHasStb());
  EXPECT_TRUE(taosCheckExistFile(metaDir_));
  EXPECT_FALSE(taosCheckExistFile(backupDir_));
}

// ============================================================================
// The hidden receive-time column owns the fixed col id TSDB_RECV_TIME_COL_ID (INT16_MAX - 1). Column and tag ids of a
// normal table come from one counter (ncid) that only grows, so ADD COLUMN and ADD TAG must stop handing out ids
// before that value. The table is created directly with a last column id close to the limit, so no ADD/DROP loop is
// needed to burn ids.
// ============================================================================
namespace {

class MetaRecvTimeColId : public ::testing::Test {
 protected:
  void SetUp() override {
    memset(&vnode_, 0, sizeof(vnode_));
    vnode_.config.vgId = 1;
    vnode_.config.szPage = 4096;
    vnode_.config.szCache = 256;
    vnode_.config.cacheLast = 0;
    taosRemoveDir(kTestDir);
    taosMkDir(kTestDir);
    vnode_.path = (char*)kTestDir;
    ASSERT_EQ(0, metaOpen(&vnode_, &pMeta_, 0));
    ASSERT_NE(nullptr, pMeta_);
    vnode_.pMeta = pMeta_;
    ASSERT_EQ(0, metaBegin(pMeta_, META_BEGIN_HEAP_OS));
  }

  void TearDown() override {
    metaClose(&pMeta_);
    taosRemoveDir(kTestDir);
  }

  // ts(id 1), c1(id 2), c2(id lastColId): the next free id of the table is lastColId + 1
  void createTable(const char* name, int64_t uid, col_id_t lastColId) {
    SSchema cols[3] = {};
    cols[0].type = TSDB_DATA_TYPE_TIMESTAMP;
    cols[0].colId = 1;
    cols[0].bytes = 8;
    tstrncpy(cols[0].name, "ts", TSDB_COL_NAME_LEN);
    cols[1].type = TSDB_DATA_TYPE_INT;
    cols[1].colId = 2;
    cols[1].bytes = 4;
    tstrncpy(cols[1].name, "c1", TSDB_COL_NAME_LEN);
    cols[2].type = TSDB_DATA_TYPE_INT;
    cols[2].colId = lastColId;
    cols[2].bytes = 4;
    tstrncpy(cols[2].name, "c2", TSDB_COL_NAME_LEN);

    SVCreateTbReq req = {};
    req.name = const_cast<char*>(name);
    req.uid = uid;
    req.type = TSDB_NORMAL_TABLE;
    req.ntb.schemaRow.nCols = 3;
    req.ntb.schemaRow.version = 1;
    req.ntb.schemaRow.pSchema = cols;
    ASSERT_EQ(0, metaCreateTable2(pMeta_, ++version_, &req, nullptr));
  }

  // ADD COLUMN / ADD TAG on a normal table; the response must be a real one, the alter path fills it
  int32_t alter(const char* tb, int8_t action, const char* field) {
    SVAlterTbReq req = {};
    req.tbName = const_cast<char*>(tb);
    req.action = action;
    req.colName = const_cast<char*>(field);
    req.type = TSDB_DATA_TYPE_INT;
    req.bytes = 4;
    req.recordRecvTime = -1;
    STableMetaRsp rsp = {};
    int32_t       code = metaAlterTable(pMeta_, ++version_, &req, &rsp);
    tFreeSTableMetaRsp(&rsp);
    return code;
  }

  int32_t addColumn(const char* tb, const char* name) { return alter(tb, TSDB_ALTER_TABLE_ADD_COLUMN, name); }
  int32_t addTag(const char* tb, const char* name) { return alter(tb, TSDB_ALTER_TABLE_ADD_TAG, name); }

  SVnode  vnode_;
  SMeta*  pMeta_ = nullptr;
  int64_t version_ = 100;
};

}  // namespace

// the last id below the hidden column id is still handed out, then the table is full for columns and tags alike
TEST_F(MetaRecvTimeColId, LastIdBelowRecvTimeColIdIsAcceptedThenRejected) {
  createTable("nt_col", 800001, TSDB_RECV_TIME_COL_ID - 2);  // next id: TSDB_RECV_TIME_COL_ID - 1
  ASSERT_EQ(0, addColumn("nt_col", "c3"));
  EXPECT_EQ(TSDB_CODE_VND_EXCEED_MAX_COL_ID, addColumn("nt_col", "c4"));
  EXPECT_EQ(TSDB_CODE_VND_EXCEED_MAX_COL_ID, addTag("nt_col", "t1"));

  createTable("nt_tag", 800002, TSDB_RECV_TIME_COL_ID - 2);
  ASSERT_EQ(0, addTag("nt_tag", "t1"));
  EXPECT_EQ(TSDB_CODE_VND_EXCEED_MAX_COL_ID, addTag("nt_tag", "t2"));
  EXPECT_EQ(TSDB_CODE_VND_EXCEED_MAX_COL_ID, addColumn("nt_tag", "c3"));
}

// a table whose counter already sits on the hidden column id never hands it out
TEST_F(MetaRecvTimeColId, IdEqualToRecvTimeColIdIsRejected) {
  createTable("nt_full", 800003, TSDB_RECV_TIME_COL_ID - 1);  // next id: TSDB_RECV_TIME_COL_ID
  EXPECT_EQ(TSDB_CODE_VND_EXCEED_MAX_COL_ID, addColumn("nt_full", "c3"));
  EXPECT_EQ(TSDB_CODE_VND_EXCEED_MAX_COL_ID, addTag("nt_full", "t1"));
}

namespace {

// Exercise admission against real metadata, and decode the exact payload that
// will enter WAL. The clock is fixed only while preprocessing a request.
class BoundStreamOutputTest : public ::testing::Test {
 protected:
  SVnode vnode_ = {};
  SMeta* meta_ = nullptr;
  STSchema* schema_ = nullptr;
  SRpcMsg msg_ = {};
  const int64_t uid_ = 700002;
  static int32_t clock(int, struct timespec* ts) {
    ts->tv_sec = 1800000000;
    ts->tv_nsec = 750001;
    return 0;
  }
  void SetUp() override {
    vnode_.config.vgId = 1;
    vnode_.config.szPage = 4096;
    vnode_.config.szCache = 256;
    vnode_.config.syncCfg.replicaNum = 1;
    vnode_.config.syncCfg.totalReplicaNum = 1;
    vnode_.config.tsdbCfg.keep2 = 1440;
    vnode_.path = const_cast<char*>(kTestDir);
    taosRemoveDir(kTestDir);
    ASSERT_EQ(0, taosMkDir(kTestDir));
    ASSERT_EQ(0, metaOpen(&vnode_, &meta_, 0));
    vnode_.pMeta = meta_;
    ASSERT_EQ(0, metaBegin(meta_, META_BEGIN_HEAP_OS));
    SVCreateStbReq stb = {};
    buildStbReq(&stb, 2, 1, 0);
    ASSERT_EQ(0, metaCreateSuperTable(meta_, 100, &stb));
    schema_ = tBuildTSchema(stb.schemaRow.pSchema, 2, 1);
    freeStbReq(&stb);
    ASSERT_NE(nullptr, schema_);
    STagVal tagVal = {};
    tagVal.cid = 100;
    tagVal.type = TSDB_DATA_TYPE_INT;
    SArray tags = {};
    tags.pData = &tagVal;
    tags.size = tags.capacity = 1;
    tags.elemSize = sizeof(tagVal);
    STag* tag = nullptr;
    ASSERT_EQ(0, tTagNew(&tags, 1, false, &tag));
    SVCreateTbReq child = {};
    child.name = const_cast<char*>("bound_output");
    child.type = TSDB_CHILD_TABLE;
    child.uid = uid_;
    child.ctb.suid = kSuid;
    child.ctb.stbName = const_cast<char*>(kStbName);
    child.ctb.pTag = reinterpret_cast<uint8_t*>(tag);
    child.ctb.tagNum = 1;
    int32_t code = metaCreateTable2(meta_, 101, &child, nullptr);
    tTagFree(tag);
    ASSERT_EQ(0, code);
  }
  void TearDown() override {
    rpcFreeCont(msg_.pCont);
    taosMemoryFree(schema_);
    metaClose(&meta_);
    taosRemoveDir(kTestDir);
  }
  int64_t cutoff(int8_t precision = 0) {
    int64_t fraction = precision == TSDB_TIME_PRECISION_MICRO ? 750 :
                       (precision == TSDB_TIME_PRECISION_NANO ? 750001 : 0);
    return INT64_C(1800000000000) * (tsTickPerMin[precision] / 60000) + fraction -
           tsTickPerMin[precision] * vnode_.config.tsdbCfg.keep2;
  }
  void request(std::initializer_list<int64_t> timestamps, int8_t precision = 0,
               bool tolerant = true, int64_t uid = 700002, int64_t suid = kSuid,
               int32_t sver = 1) {
    rpcFreeCont(msg_.pCont);
    msg_ = {};
    SSubmitTbData data = {};
    data.flags = SUBMIT_REQ_SCHEMA_RES;
    data.uid = uid;
    data.suid = suid;
    data.sver = sver;
    data.aRowP = taosArrayInit(timestamps.size(), sizeof(SRow*));
    ASSERT_NE(nullptr, data.aRowP);
    for (int64_t ts : timestamps) {
      SValue timestamp = {};
      timestamp.type = TSDB_DATA_TYPE_TIMESTAMP;
      VALUE_SET_TRIVIAL_DATUM(&timestamp, ts);
      SColVal columns[2] = {};
      columns[0].cid = 1;
      columns[0].flag = CV_FLAG_VALUE;
      columns[0].value = timestamp;
      columns[1].cid = 2;
      columns[1].flag = CV_FLAG_NULL;
      columns[1].value.type = TSDB_DATA_TYPE_INT;
      SArray values = {};
      values.pData = columns;
      values.size = values.capacity = 2;
      values.elemSize = sizeof(SColVal);
      SRow* row = nullptr;
      SRowBuildScanInfo scan = {};
      ASSERT_EQ(0, tRowBuild(&values, schema_, &row, &scan));
      ASSERT_NE(nullptr, taosArrayPush(data.aRowP, &row));
    }
    SSubmitReq2 req = {};
    req.aSubmitTbData = taosArrayInit(1, sizeof(data));
    ASSERT_NE(nullptr, taosArrayPush(req.aSubmitTbData, &data));
    int32_t len = 0;
    int32_t code = 0;
    tEncodeSize(tEncodeSubmitReq, &req, len, code);
    ASSERT_EQ(0, code);
    msg_.contLen = sizeof(SSubmitReq2Msg) + len;
    msg_.pCont = rpcMallocCont(msg_.contLen);
    ASSERT_NE(nullptr, msg_.pCont);
    msg_.msgType = TDMT_VND_SUBMIT;
    auto* wire = static_cast<SSubmitReq2Msg*>(msg_.pCont);
    wire->header.vgId = 1;
    wire->header.contLen = msg_.contLen;
    wire->version = htobe64(tolerant ? STREAM_BOUND_OUTPUT_SUBMIT_VERSION + precision : 1);
    SEncoder encoder = {};
    tEncoderInit(&encoder, reinterpret_cast<uint8_t*>(wire->data), len);
    ASSERT_EQ(0, tEncodeSubmitReq(&encoder, &req));
    tEncoderClear(&encoder);
    tDestroySubmitReq(&req, TSDB_MSG_FLG_ENCODE);
  }
  int32_t admit() {
    Stub stub;
    stub.set(taosClockGetTime, clock);
    return vnodePreProcessWriteMsg(&vnode_, &msg_);
  }
  void expectRows(std::initializer_list<int64_t> expected) {
    auto* wire = static_cast<SSubmitReq2Msg*>(msg_.pCont);
    EXPECT_EQ(1, be64toh(wire->version));
    EXPECT_EQ(msg_.contLen, wire->header.contLen);
    SDecoder decoder = {};
    tDecoderInit(&decoder, reinterpret_cast<uint8_t*>(wire->data), msg_.contLen - sizeof(*wire));
    SSubmitReq2 req = {};
    ASSERT_EQ(0, tDecodeSubmitReq(&decoder, &req, nullptr));
    EXPECT_EQ(expected.size() == 0 ? 0u : 1u, taosArrayGetSize(req.aSubmitTbData));
    if (expected.size() > 0 && taosArrayGetSize(req.aSubmitTbData) == 1) {
      auto* data = static_cast<SSubmitTbData*>(taosArrayGet(req.aSubmitTbData, 0));
      EXPECT_EQ(expected.size(), taosArrayGetSize(data->aRowP));
      EXPECT_EQ(uid_, data->uid);
      EXPECT_EQ(kSuid, data->suid);
      EXPECT_EQ(SUBMIT_REQ_SCHEMA_RES, data->flags);
      size_t i = 0;
      for (int64_t ts : expected) {
        ASSERT_LT(i, taosArrayGetSize(data->aRowP));
        auto* row = static_cast<SRow*>(taosArrayGetP(data->aRowP, i++));
        EXPECT_EQ(ts, taosGetInt64Aligned(&row->ts));
      }
    }
    tDestroySubmitReq(&req, TSDB_MSG_FLG_DECODE);
    tDecoderClear(&decoder);
  }
};

TEST_F(BoundStreamOutputTest, UidRepairPreservesStreamCreatesBeforeAndAfterCompaction) {
  // One previously compacted key and one batch that still has its original table.db entries.
  STbDbKey retained = {99, uid_ - 2};
  ASSERT_EQ(0, tdbTbInsert(meta_->pStreamCreateIdx, &retained, sizeof(retained), nullptr, 0, meta_->txn));
  ASSERT_EQ(0, metaTrackStreamCreateBatch(meta_, 101));
  SVDropTbReq drop = {};
  drop.name = const_cast<char*>("bound_output");
  drop.suid = kSuid;
  drop.uid = uid_;
  ASSERT_EQ(0, metaDropTable2(meta_, 102, &drop));
  ASSERT_EQ(0, metaTrackStreamCreateBatch(meta_, 103));  // Nothing was applied.
  TXN* txn = meta_->txn;
  ASSERT_EQ(0, metaPrepareAsyncCommit(meta_));
  ASSERT_EQ(0, metaFinishCommit(meta_, txn));
  metaClose(&meta_);
  vnode_.pMeta = nullptr;

  Stub stub;
  stub.set(dmRepairFlowEnabled, +[]() { return true; });
  stub.set(dmRepairHasBackupPath, +[]() { return true; });
  stub.set(dmRepairBackupPath, +[]() { return kTestDir; });
  stub.set(
      dmRepairGetMetaVnodeOpt, +[](int32_t) -> const SRepairMetaVnodeOpt* {
        static const SRepairMetaVnodeOpt opt = {DM_REPAIR_STRATEGY_META_FROM_UID};
        return &opt;
      });
  ASSERT_EQ(0, metaOpen(&vnode_, &meta_, 0));
  vnode_.pMeta = meta_;
  auto lookup = [&](int64_t version, int64_t uid) {
    STbDbKey key = {version, uid};
    return tdbTbGet(meta_->pStreamCreateIdx, &key, sizeof(key), nullptr, nullptr);
  };
  EXPECT_EQ(0, lookup(retained.version, retained.uid));
  EXPECT_EQ(0, lookup(101, uid_));
  EXPECT_EQ(TSDB_CODE_NOT_FOUND, lookup(101, uid_ + 1));
  EXPECT_EQ(TSDB_CODE_NOT_FOUND, lookup(101, 0));
  EXPECT_EQ(TSDB_CODE_NOT_FOUND, lookup(103, 0));
  SMetaInfo info = {};
  EXPECT_NE(0, metaGetInfo(meta_, uid_, &info, nullptr));
}

TEST_F(BoundStreamOutputTest, KeepsExactBoundaryInEveryPrecision) {
  for (int8_t precision = 0; precision <= 2; ++precision) {
    vnode_.config.tsdbCfg.precision = precision;
    int64_t c = cutoff(precision);
    request({c - 1, c, c + 1}, precision);
    ASSERT_EQ(0, admit());
    expectRows({c, c + 1});
    // A second pass (or WAL replay) cannot activate filtering again.
    ASSERT_EQ(0, admit());
    expectRows({c, c + 1});
  }
}

TEST_F(BoundStreamOutputTest, SubMillisecondBoundaryFiltersEveryExpiredRow) {
  for (int8_t precision : {TSDB_TIME_PRECISION_MICRO, TSDB_TIME_PRECISION_NANO}) {
    vnode_.config.tsdbCfg.precision = precision;
    int64_t ticksPerMs = tsTickPerMin[precision] / 60000;
    int64_t rounded = cutoff(precision) / ticksPerMs * ticksPerMs;
    int64_t expired = rounded + ticksPerMs / 2;
    int64_t valid = rounded + ticksPerMs * 1000;
    request({rounded - 1, expired, valid}, precision);
    ASSERT_EQ(0, admit());
    expectRows({valid});
    // The first row alone must trigger filtering within the same millisecond.
    request({expired, valid}, precision);
    ASSERT_EQ(0, admit());
    expectRows({valid});
  }
}

TEST_F(BoundStreamOutputTest, ValidBatchDoesNotDecodeRowsOrReadMetadataForFiltering) {
  request({cutoff(), cutoff() + 1});
  static int32_t reads;
  static int32_t decodes;
  reads = decodes = 0;
  {
    Stub stub;
    stub.set(metaReaderGetTableEntryByUid, +[](SMetaReader*, tb_uid_t) -> int32_t {
      ++reads;
      return TSDB_CODE_TDB_TABLE_NOT_EXIST;
    });
    stub.set(tDecodeSubmitReq, +[](SDecoder*, SSubmitReq2*, SArray*) -> int32_t {
      ++decodes;
      return TSDB_CODE_INVALID_MSG;
    });
    ASSERT_EQ(0, admit());
    EXPECT_EQ(0, reads);
    EXPECT_EQ(0, decodes);
  }
  expectRows({cutoff(), cutoff() + 1});
}

TEST_F(BoundStreamOutputTest, AllExpiredBecomesEmptyOrdinarySubmit) {
  request({cutoff() - 2, cutoff() - 1});
  ASSERT_EQ(0, admit());
  expectRows({});
  SMetaInfo info = {};
  ASSERT_EQ(0, metaGetInfo(meta_, uid_, &info, nullptr));
  EXPECT_EQ(kSuid, info.suid);
}

TEST_F(BoundStreamOutputTest, NormalSubmitStillRejectsExpiredRows) {
  request({cutoff() - 1, cutoff()}, 0, false);
  EXPECT_EQ(TSDB_CODE_TDB_TIMESTAMP_OUT_OF_RANGE, admit());
}

TEST_F(BoundStreamOutputTest, TopologyAndPrecisionMismatchDisableFiltering) {
  vnode_.config.syncCfg.replicaNum = 3;
  request({cutoff() - 1});
  EXPECT_EQ(TSDB_CODE_TDB_TIMESTAMP_OUT_OF_RANGE, admit());
  vnode_.config.syncCfg.replicaNum = 1;
  vnode_.config.syncCfg.totalReplicaNum = 2;
  request({cutoff() - 1});
  EXPECT_EQ(TSDB_CODE_TDB_TIMESTAMP_OUT_OF_RANGE, admit());
  vnode_.config.syncCfg.totalReplicaNum = 1;
  request({cutoff() - 1}, 1);
  EXPECT_EQ(TSDB_CODE_TDB_TIMESTAMP_OUT_OF_RANGE, admit());
}

TEST_F(BoundStreamOutputTest, MissingUidWrongParentAndStaleSchemaAreNotDiscarded) {
  request({cutoff() - 1}, 0, true, uid_ + 1);
  EXPECT_EQ(TSDB_CODE_TDB_TIMESTAMP_OUT_OF_RANGE, admit());
  request({cutoff() - 1}, 0, true, uid_, kSuid + 1);
  EXPECT_EQ(TSDB_CODE_TDB_TIMESTAMP_OUT_OF_RANGE, admit());
  request({cutoff() - 1}, 0, true, uid_, kSuid, 2);
  EXPECT_EQ(TSDB_CODE_TDB_TIMESTAMP_OUT_OF_RANGE, admit());
  request({cutoff() - 1}, 0, true, uid_, 0);
  EXPECT_EQ(TSDB_CODE_TDB_TIMESTAMP_OUT_OF_RANGE, admit());
}

TEST_F(BoundStreamOutputTest, FutureAndDuplicateKeysStillFailBeforeFiltering) {
  request({cutoff() - 1, INT64_MAX});
  EXPECT_EQ(TSDB_CODE_TDB_TIMESTAMP_OUT_OF_RANGE, admit());
  request({cutoff() - 1, cutoff() - 1});
  EXPECT_NE(0, admit());
  request({cutoff() + 1, cutoff() - 1});
  EXPECT_NE(0, admit());
}

TEST_F(BoundStreamOutputTest, UsesCurrentLocalKeepForEachRequest) {
  int64_t c = cutoff();
  vnode_.config.tsdbCfg.keep2 = 2880;
  request({c - 1, c});
  ASSERT_EQ(0, admit());
  expectRows({c - 1, c});
  vnode_.config.tsdbCfg.keep2 = 720;
  request({c - 1, c});
  ASSERT_EQ(0, admit());
  expectRows({});
}

TEST_F(BoundStreamOutputTest, PendingMetadataTransactionDisablesFiltering) {
  ASSERT_EQ(0, metaTxnIdxUpsert(meta_, uid_, 42, META_TXN_PRE_DROP, -1));
  // The transaction manager owns this counter; this fixture only opens meta.
  atomic_store_32(&vnode_.txnPendingCount, 1);
  request({cutoff() - 1});
  EXPECT_EQ(TSDB_CODE_TDB_TIMESTAMP_OUT_OF_RANGE, admit());
}

}  // namespace
