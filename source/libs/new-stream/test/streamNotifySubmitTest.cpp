/*
 * Copyright (c) 2025 TAOS Data, Inc. <jhtao@taosdata.com>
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

// The fixed sink writes one request per unit straight to the vgroup that owns the notify child
// table: never an auto-create, never a name lookup, and a primary key derived only from the row
// identity so a resend lands on the row that is already stored.

#include <gtest/gtest.h>

#include <cctype>
#include <cstring>
#include <memory>
#include <string>
#include <vector>

extern "C" {
#include "os.h"
#include "streamInt.h"
#include "streamNotifySubmit.h"
#include "taoserror.h"
#include "tdataformat.h"
#include "tdTestSeam.h"
#include "tmsg.h"
#include "trpc.h"
}

namespace {

constexpr int32_t kMsgIdBytes = 38;
constexpr int32_t kMsgBytes = 32770;

// Mirrors the schema mnode assigns to the notify super table.
struct SinkSchema {
  SinkSchema() {
    cols.resize(3);
    memset(cols.data(), 0, sizeof(SSchema) * cols.size());

    cols[0].type = TSDB_DATA_TYPE_TIMESTAMP;
    cols[0].bytes = (int32_t)sizeof(int64_t);
    cols[0].colId = PRIMARYKEY_TIMESTAMP_COL_ID;
    (void)snprintf(cols[0].name, TSDB_COL_NAME_LEN, "ts");

    cols[1].type = TSDB_DATA_TYPE_VARCHAR;
    cols[1].bytes = kMsgIdBytes + VARSTR_HEADER_SIZE;
    cols[1].colId = 2;
    cols[1].flags = COL_IS_KEY;
    (void)snprintf(cols[1].name, TSDB_COL_NAME_LEN, "message_id");

    cols[2].type = TSDB_DATA_TYPE_BINARY;
    cols[2].bytes = kMsgBytes + VARSTR_HEADER_SIZE;
    cols[2].colId = 3;
    (void)snprintf(cols[2].name, TSDB_COL_NAME_LEN, "msg");

    wrap.nCols = (int32_t)cols.size();
    wrap.version = 7;
    wrap.pSchema = cols.data();
  }

  std::vector<SSchema> cols;
  SSchemaWrapper       wrap = {};
};

SStreamNotifyTarget makeTarget() {
  SStreamNotifyTarget target = {};
  (void)snprintf(target.notifyDbFName, sizeof(target.notifyDbFName), "1.notify");
  (void)snprintf(target.ctbName, sizeof(target.ctbName), "stream_notifications_1234");
  target.notifyDbUid = 4;
  target.stbUid = 0x99;
  target.ctbUid = 0x1234;
  target.schemaVer = 7;
  target.vgId = 3;
  target.vgVersion = 1;
  return target;
}

struct Decoded {
  SSubmitReq2    req = {};
  SDecoder       decoder = {};
  const uint8_t *body = nullptr;
  int32_t        bodyLen = 0;

  ~Decoded() {
    if (body != nullptr) {
      tDecoderClear(&decoder);
      tDestroySubmitReq(&req, TSDB_MSG_FLG_DECODE);
    }
  }

  int32_t decode(void *pBuf, int32_t len) {
    body = (const uint8_t *)pBuf + sizeof(SSubmitReq2Msg);
    bodyLen = len - (int32_t)sizeof(SSubmitReq2Msg);
    tDecoderInit(&decoder, (uint8_t *)body, bodyLen);
    return tDecodeSubmitReq(&decoder, &req, nullptr);
  }
};


// The transport is the only thing the submit path cannot own, so the seam above it stands in for a
// vnode: it answers the endpoint lookup and the submit with whatever the case under test needs.
struct FakeTransport {
  std::vector<int32_t> msgTypes;
  std::vector<std::vector<uint8_t>> bodies;
  int32_t                            dbInfoCode = TSDB_CODE_SUCCESS;
  int32_t                            submitCode = TSDB_CODE_SUCCESS;
  int32_t                            sendCode = TSDB_CODE_SUCCESS;
  int64_t                            dbUid = 4;
  int8_t                             dbPrecision = TSDB_TIME_PRECISION_MICRO;
  bool                               dbHasTheVgroup = true;
  bool                               answerSubmit = true;
  bool                               deferSubmit = false;
  SMsgSendInfo                      *deferred = nullptr;
};

FakeTransport *gFake = nullptr;

void fakeGetMnode(void *pDnode, SEpSet *pEpSet) {
  pEpSet->numOfEps = 1;
  pEpSet->inUse = 0;
  (void)snprintf(pEpSet->eps[0].fqdn, TSDB_FQDN_LEN, "mnode-host");
  pEpSet->eps[0].port = 6030;
}

int32_t fakeAsyncSendMsgToServer(void *pTransporter, SEpSet *epSet, int64_t *pTransporterId, SMsgSendInfo *pInfo) {
  (void)pTransporter;
  (void)epSet;
  (void)pTransporterId;

  gFake->msgTypes.push_back(pInfo->msgType);
  gFake->bodies.emplace_back((const uint8_t *)pInfo->msgInfo.pData,
                             (const uint8_t *)pInfo->msgInfo.pData + pInfo->msgInfo.len);

  if (gFake->sendCode != TSDB_CODE_SUCCESS) {
    return gFake->sendCode;  // the caller still owns the request and the send info
  }

  // A deferred submit simulates a response that arrives only after the caller has given up: the
  // transport keeps the send info (and therefore the waiter) alive and answers it later.
  if (pInfo->msgType == TDMT_VND_SUBMIT && gFake->deferSubmit) {
    gFake->deferred = pInfo;
    return TSDB_CODE_SUCCESS;
  }

  if (pInfo->msgType == TDMT_MND_GET_DB_INFO) {
    SUseDbRsp rsp = {};
    rsp.uid = gFake->dbUid;
    rsp.precision = gFake->dbPrecision;
    rsp.pVgroupInfos = taosArrayInit(1, sizeof(SVgroupInfo));
    rsp.vgNum = 1;
    SVgroupInfo vg = {};
    vg.vgId = gFake->dbHasTheVgroup ? 3 : 4;
    vg.hashEnd = UINT32_MAX;
    vg.epSet.numOfEps = 1;
    (void)snprintf(vg.epSet.eps[0].fqdn, TSDB_FQDN_LEN, "vnode-host");
    vg.epSet.eps[0].port = 6030;
    (void)taosArrayPush(rsp.pVgroupInfos, &vg);

    int32_t len = tSerializeSUseDbRsp(nullptr, 0, &rsp);
    SDataBuf rspBuf = {};
    rspBuf.pData = taosMemoryCalloc(1, len);
    rspBuf.len = len;
    EXPECT_EQ(len, tSerializeSUseDbRsp(rspBuf.pData, len, &rsp));
    tFreeSUsedbRsp(&rsp);
    pInfo->fp(pInfo->param, &rspBuf, gFake->dbInfoCode);
  } else if (gFake->answerSubmit) {
    SDataBuf rspBuf = {};
    pInfo->fp(pInfo->param, &rspBuf, gFake->submitCode);
  }

  // The real transport frees the send info (and, through paramFreeFp, the waiter) exactly once,
  // after the callback has run. destroySendMsgInfo mirrors that contract: it frees the request
  // bytes, invokes paramFreeFp, and frees the send info itself, all with the plain-heap allocators
  // the send path uses.
  destroySendMsgInfo(pInfo);
  return TSDB_CODE_SUCCESS;
}

// Answers a submit the transport has held back: the late response the caller no longer waits for.
void fireDeferredSubmit() {
  SMsgSendInfo *pInfo = gFake->deferred;
  gFake->deferred = nullptr;
  ASSERT_NE(nullptr, pInfo);

  SDataBuf rspBuf = {};
  pInfo->fp(pInfo->param, &rspBuf, gFake->submitCode);
  destroySendMsgInfo(pInfo);
}

// Saves and restores the two global hooks the submit path reads.
struct SubmitHooks {
  SMsgCb                   savedMsgCb = gStreamMgmt.msgCb;
  getMnodeEpset_f          savedGetMnode = gStreamMgmt.getMnode;
  void                    *savedSeam = gTdSeam_asyncSendMsgToServer;
  FakeTransport            fake;

  SubmitHooks() {
    gFake = &fake;
    gStreamMgmt.msgCb.clientRpc = reinterpret_cast<void *>(0x1);
    gStreamMgmt.getMnode = fakeGetMnode;
    *tdtestseam::seamSlot(gTdSeam_asyncSendMsgToServer, "gTdSeam_asyncSendMsgToServer") =
        reinterpret_cast<void *>(&fakeAsyncSendMsgToServer);
  }

  ~SubmitHooks() {
    *tdtestseam::seamSlot(gTdSeam_asyncSendMsgToServer, "gTdSeam_asyncSendMsgToServer") = savedSeam;
    gStreamMgmt.msgCb = savedMsgCb;
    gStreamMgmt.getMnode = savedGetMnode;
    gFake = nullptr;
  }
};

SStreamNotifyUnit makeUnit(const SStreamNotifyRow *pRows, int32_t numOfRows) {
  SStreamNotifyUnit unit = {};
  unit.pRows = pRows;
  unit.numOfRows = numOfRows;
  unit.dataLen = 0;
  for (int32_t i = 0; i < numOfRows; ++i) {
    unit.dataLen += pRows[i].len;
  }
  return unit;
}

constexpr char kMessageIdA[] = "11111111-1111-4111-8111-111111111111";
constexpr char kMessageIdB[] = "22222222-2222-4222-8222-222222222222";

void setMessageId(SStreamNotifyRow *pRow, const char *messageId) {
  (void)snprintf(pRow->messageId, sizeof(pRow->messageId), "%s", messageId);
}

}  // namespace

TEST(StreamNotifySubmitTest, BuildReqAddressesTheFixedChildTable) {
  SinkSchema          schema;
  SStreamNotifyTarget target = makeTarget();

  const std::string json1 = "{\"streamName\":\"s1\",\"events\":[{\"a\":1}]}";
  const std::string json2 = "{\"streamName\":\"s1\",\"events\":[{\"a\":2}]}";
  SStreamNotifyRow  rows[2] = {};
  rows[0].ts = 1700000000000;
  setMessageId(&rows[0], kMessageIdA);
  rows[0].len = (int32_t)json1.size();
  rows[0].data = json1.data();
  rows[1].ts = 1700000000000;  // same timestamp, different message ID: both must survive
  setMessageId(&rows[1], kMessageIdB);
  rows[1].len = (int32_t)json2.size();
  rows[1].data = json2.data();

  SStreamNotifyUnit unit = {};
  unit.pRows = rows;
  unit.numOfRows = 2;
  unit.dataLen = rows[0].len + rows[1].len;

  void   *pBuf = nullptr;
  int32_t len = 0;
  ASSERT_EQ(TSDB_CODE_SUCCESS, streamNotifySubmitBuildReq(&target, &schema.wrap, &unit, &pBuf, &len));
  ASSERT_NE(nullptr, pBuf);

  const SSubmitReq2Msg *pMsg = (const SSubmitReq2Msg *)pBuf;
  EXPECT_EQ(target.vgId, (int32_t)ntohl(pMsg->header.vgId));
  EXPECT_EQ(len, (int32_t)ntohl(pMsg->header.contLen));
  EXPECT_EQ(1, (int64_t)be64toh(pMsg->version));

  Decoded decoded;
  ASSERT_EQ(0, decoded.decode(pBuf, len));
  ASSERT_EQ(1, (int32_t)taosArrayGetSize(decoded.req.aSubmitTbData));

  SSubmitTbData *pTb = (SSubmitTbData *)taosArrayGet(decoded.req.aSubmitTbData, 0);
  ASSERT_NE(nullptr, pTb);
  EXPECT_EQ(target.stbUid, pTb->suid);
  EXPECT_EQ(target.ctbUid, pTb->uid);
  EXPECT_EQ(target.schemaVer, pTb->sver);
  EXPECT_EQ(0, pTb->flags & SUBMIT_REQ_AUTO_CREATE_TABLE);
  EXPECT_EQ(nullptr, pTb->pCreateTbReq);
  ASSERT_EQ(2, (int32_t)taosArrayGetSize(pTb->aRowP));

  SRow *pRow0 = (SRow *)taosArrayGetP(pTb->aRowP, 0);
  SRow *pRow1 = (SRow *)taosArrayGetP(pTb->aRowP, 1);
  ASSERT_NE(nullptr, pRow0);
  ASSERT_NE(nullptr, pRow1);
  EXPECT_EQ(rows[0].ts, pRow0->ts);
  EXPECT_EQ(rows[1].ts, pRow1->ts);
  EXPECT_EQ(target.schemaVer, (int32_t)pRow0->sver);
  EXPECT_EQ(1, (int32_t)pRow0->numOfPKs);  // message_id is part of the primary key

  // The row payload carries exactly the JSON the persist layer sealed.
  std::string payload0((const char *)pRow0->data, pRow0->len - sizeof(SRow));
  EXPECT_NE(std::string::npos, payload0.find(json1));
  std::string payload1((const char *)pRow1->data, pRow1->len - sizeof(SRow));
  EXPECT_NE(std::string::npos, payload1.find(json2));

  taosMemoryFree(pBuf);
}

TEST(StreamNotifySubmitTest, BuildReqEmitsCanonicalUuidMessageId) {
  SinkSchema          schema;
  SStreamNotifyTarget target = makeTarget();
  SStreamNotifyRow    row = {};
  const std::string   json = "{\"streamName\":\"s1\",\"events\":[]}";
  row.ts = 1700000000000;
  setMessageId(&row, kMessageIdA);
  row.len = static_cast<int32_t>(json.size());
  row.data = json.data();

  SStreamNotifyUnit unit = makeUnit(&row, 1);
  void              *pBuf = nullptr;
  int32_t            len = 0;
  ASSERT_EQ(TSDB_CODE_SUCCESS, streamNotifySubmitBuildReq(&target, &schema.wrap, &unit, &pBuf, &len));
  ASSERT_NE(nullptr, pBuf);

  Decoded decoded;
  ASSERT_EQ(0, decoded.decode(pBuf, len));
  SSubmitTbData *pTb = static_cast<SSubmitTbData *>(taosArrayGet(decoded.req.aSubmitTbData, 0));
  ASSERT_NE(nullptr, pTb);
  SRow *pEncoded = static_cast<SRow *>(taosArrayGetP(pTb->aRowP, 0));
  ASSERT_NE(nullptr, pEncoded);

  SRowKey key = {};
  tRowGetKey(pEncoded, &key);
  ASSERT_EQ(1, key.numOfPKs);
  const std::string messageId(reinterpret_cast<const char *>(key.pks[0].pData), key.pks[0].nData);
  ASSERT_EQ(STREAM_NOTIFY_MESSAGE_ID_LEN, static_cast<int32_t>(messageId.size()));
  EXPECT_EQ(kMessageIdA, messageId);
  EXPECT_EQ('-', messageId[8]);
  EXPECT_EQ('-', messageId[13]);
  EXPECT_EQ('-', messageId[18]);
  EXPECT_EQ('-', messageId[23]);
  for (int32_t i = 0; i < STREAM_NOTIFY_MESSAGE_ID_LEN; ++i) {
    if (i == 8 || i == 13 || i == 18 || i == 23) {
      continue;
    }
    EXPECT_TRUE(isxdigit(static_cast<unsigned char>(messageId[i]))) << "char " << i << " is not hex";
  }

  taosMemoryFree(pBuf);
}

TEST(StreamNotifySubmitTest, BuildReqRejectsIncompleteTarget) {
  SinkSchema          schema;
  SStreamNotifyTarget target = makeTarget();
  SStreamNotifyRow    row = {};
  row.ts = 1;
  setMessageId(&row, kMessageIdA);
  row.len = 2;
  row.data = "{}";

  SStreamNotifyUnit unit = {};
  unit.pRows = &row;
  unit.numOfRows = 1;
  unit.dataLen = row.len;

  void   *pBuf = nullptr;
  int32_t len = 0;

  SStreamNotifyTarget noVg = target;
  noVg.vgId = 0;
  EXPECT_EQ(TSDB_CODE_INVALID_PARA, streamNotifySubmitBuildReq(&noVg, &schema.wrap, &unit, &pBuf, &len));

  SStreamNotifyTarget noCtb = target;
  noCtb.ctbUid = 0;
  EXPECT_EQ(TSDB_CODE_INVALID_PARA, streamNotifySubmitBuildReq(&noCtb, &schema.wrap, &unit, &pBuf, &len));

  SStreamNotifyUnit empty = {};
  EXPECT_EQ(TSDB_CODE_INVALID_PARA, streamNotifySubmitBuildReq(&target, &schema.wrap, &empty, &pBuf, &len));

  EXPECT_EQ(TSDB_CODE_INVALID_PARA, streamNotifySubmitBuildReq(&target, nullptr, &unit, &pBuf, &len));
  EXPECT_EQ(nullptr, pBuf);
}

TEST(StreamNotifySubmitTest, OpenRejectsATargetItCannotAddress) {
  SinkSchema           schema;
  SStreamNotifyTarget  target = makeTarget();
  void                *ctx = nullptr;

  EXPECT_EQ(TSDB_CODE_INVALID_PARA, streamNotifySubmitOpen(nullptr, &schema.wrap, &ctx));
  EXPECT_EQ(TSDB_CODE_INVALID_PARA, streamNotifySubmitOpen(&target, &schema.wrap, nullptr));

  SStreamNotifyTarget noVg = target;
  noVg.vgId = 0;
  EXPECT_EQ(TSDB_CODE_INVALID_PARA, streamNotifySubmitOpen(&noVg, &schema.wrap, &ctx));

  SStreamNotifyTarget noDb = target;
  noDb.notifyDbFName[0] = '\0';
  EXPECT_EQ(TSDB_CODE_INVALID_PARA, streamNotifySubmitOpen(&noDb, &schema.wrap, &ctx));

  EXPECT_EQ(nullptr, ctx);
}

TEST(StreamNotifySubmitTest, CloseReleasesTheContext) {
  SubmitHooks          hooks;
  SinkSchema           schema;
  SStreamNotifyTarget  target = makeTarget();

  void *ctx = nullptr;
  ASSERT_EQ(TSDB_CODE_SUCCESS, streamNotifySubmitOpen(&target, &schema.wrap, &ctx));
  ASSERT_NE(nullptr, ctx);

  streamNotifySubmitClose(&ctx);
  EXPECT_EQ(nullptr, ctx);
  streamNotifySubmitClose(&ctx);  // and again, on an empty context
  streamNotifySubmitClose(nullptr);
}

TEST(StreamNotifySubmitTest, UnitResolvesTheVgroupOnceThenSubmits) {
  SubmitHooks          hooks;
  SinkSchema           schema;
  SStreamNotifyTarget  target = makeTarget();
  SStreamNotifyRow     row = {};
  row.ts = 1700000000000;
  setMessageId(&row, kMessageIdA);
  row.data = "{\"streamName\":\"s1\",\"events\":[]}";
  row.len = (int32_t)strlen(row.data);
  SStreamNotifyUnit unit = makeUnit(&row, 1);

  void *ctx = nullptr;
  ASSERT_EQ(TSDB_CODE_SUCCESS, streamNotifySubmitOpen(&target, &schema.wrap, &ctx));

  int8_t result = STREAM_NOTIFY_SUBMIT_UNACKED;
  ASSERT_EQ(TSDB_CODE_SUCCESS, streamNotifySubmitUnit(ctx, &unit, &result));
  EXPECT_EQ(STREAM_NOTIFY_SUBMIT_OK, result);

  ASSERT_EQ(2u, hooks.fake.msgTypes.size());
  EXPECT_EQ(TDMT_MND_GET_DB_INFO, hooks.fake.msgTypes[0]);
  EXPECT_EQ(TDMT_VND_SUBMIT, hooks.fake.msgTypes[1]);

  // The submit is addressed to the vgroup the child table lives in, not to a name lookup.
  ASSERT_GE((int32_t)hooks.fake.bodies[1].size(), (int32_t)sizeof(SSubmitReq2Msg));
  const SSubmitReq2Msg *pMsg = (const SSubmitReq2Msg *)hooks.fake.bodies[1].data();
  EXPECT_EQ(target.vgId, (int32_t)ntohl(pMsg->header.vgId));
  EXPECT_EQ((int32_t)hooks.fake.bodies[1].size(), (int32_t)ntohl(pMsg->header.contLen));

  // The endpoint is resolved once per context, so the second unit goes straight to the vnode.
  ASSERT_EQ(TSDB_CODE_SUCCESS, streamNotifySubmitUnit(ctx, &unit, &result));
  ASSERT_EQ(3u, hooks.fake.msgTypes.size());
  EXPECT_EQ(TDMT_VND_SUBMIT, hooks.fake.msgTypes[2]);

  streamNotifySubmitClose(&ctx);
}

TEST(StreamNotifySubmitTest, UnitEncodesTimestampInTargetDatabasePrecision) {
  const struct {
    int8_t precision;
    int64_t timestamp;
  } cases[] = {
      {TSDB_TIME_PRECISION_MILLI, INT64_C(1700000000123)},
      {TSDB_TIME_PRECISION_MICRO, INT64_C(1700000000123456)},
      {TSDB_TIME_PRECISION_NANO, INT64_C(1700000000123456000)},
  };
  for (const auto &test : cases) {
    SCOPED_TRACE(test.precision);
    SubmitHooks hooks;
    hooks.fake.dbPrecision = test.precision;
    SinkSchema schema;
    SStreamNotifyTarget target = makeTarget();
    SStreamNotifyRow row = {};
    row.ts = INT64_C(1700000000123456);
    setMessageId(&row, kMessageIdA);
    row.data = "{}";
    row.len = 2;
    SStreamNotifyUnit unit = makeUnit(&row, 1);

    void *ctx = nullptr;
    ASSERT_EQ(TSDB_CODE_SUCCESS, streamNotifySubmitOpen(&target, &schema.wrap, &ctx));
    int8_t result = STREAM_NOTIFY_SUBMIT_UNACKED;
    const int32_t code = streamNotifySubmitUnit(ctx, &unit, &result);
    streamNotifySubmitClose(&ctx);

    ASSERT_EQ(TSDB_CODE_SUCCESS, code);
    ASSERT_EQ(STREAM_NOTIFY_SUBMIT_OK, result);
    ASSERT_EQ(2u, hooks.fake.bodies.size());
    auto &body = hooks.fake.bodies[1];
    Decoded decoded;
    ASSERT_EQ(TSDB_CODE_SUCCESS, decoded.decode(body.data(), static_cast<int32_t>(body.size())));
    auto *table = static_cast<SSubmitTbData *>(taosArrayGet(decoded.req.aSubmitTbData, 0));
    ASSERT_NE(nullptr, table);
    auto *encoded = static_cast<SRow *>(taosArrayGetP(table->aRowP, 0));
    ASSERT_NE(nullptr, encoded);
    EXPECT_EQ(test.timestamp, encoded->ts);
  }
}

TEST(StreamNotifySubmitTest, UnitOrdersRowsThatShareAMillisecond) {
  SubmitHooks hooks;
  hooks.fake.dbPrecision = TSDB_TIME_PRECISION_MILLI;
  SinkSchema schema;
  SStreamNotifyTarget target = makeTarget();
  SStreamNotifyRow rows[2] = {};
  rows[0].ts = INT64_C(1700000000123001);
  rows[1].ts = INT64_C(1700000000123999);
  setMessageId(&rows[0], kMessageIdB);
  setMessageId(&rows[1], kMessageIdA);
  rows[0].data = "{\"b\":2}";
  rows[1].data = "{\"a\":1}";
  rows[0].len = 7;
  rows[1].len = 7;
  const SStreamNotifyUnit unit = makeUnit(rows, 2);

  void *ctx = nullptr;
  ASSERT_EQ(TSDB_CODE_SUCCESS, streamNotifySubmitOpen(&target, &schema.wrap, &ctx));
  int8_t result = STREAM_NOTIFY_SUBMIT_UNACKED;
  const int32_t code = streamNotifySubmitUnit(ctx, &unit, &result);
  streamNotifySubmitClose(&ctx);

  ASSERT_EQ(TSDB_CODE_SUCCESS, code);
  ASSERT_EQ(STREAM_NOTIFY_SUBMIT_OK, result);
  ASSERT_EQ(2u, hooks.fake.bodies.size());
  auto &body = hooks.fake.bodies[1];
  Decoded decoded;
  ASSERT_EQ(TSDB_CODE_SUCCESS, decoded.decode(body.data(), static_cast<int32_t>(body.size())));
  auto *table = static_cast<SSubmitTbData *>(taosArrayGet(decoded.req.aSubmitTbData, 0));
  ASSERT_NE(nullptr, table);
  ASSERT_EQ(2u, taosArrayGetSize(table->aRowP));

  SRowKey keys[2] = {};
  for (int32_t i = 0; i < 2; ++i) {
    auto *row = static_cast<SRow *>(taosArrayGetP(table->aRowP, i));
    ASSERT_NE(nullptr, row);
    tRowGetKey(row, &keys[i]);
    EXPECT_EQ(INT64_C(1700000000123), keys[i].ts);
    ASSERT_EQ(1, keys[i].numOfPKs);
    EXPECT_EQ(i == 0 ? kMessageIdA : kMessageIdB,
              std::string(reinterpret_cast<const char *>(keys[i].pks[0].pData), keys[i].pks[0].nData));
  }
  EXPECT_LT(tRowKeyCompare(&keys[0], &keys[1]), 0);
}

TEST(StreamNotifySubmitTest, UnitReportsUnackedWhenTheResponseNeverComes) {
  SubmitHooks          hooks;
  SinkSchema           schema;
  SStreamNotifyTarget  target = makeTarget();
  SStreamNotifyRow     row = {};
  row.ts = 1;
  setMessageId(&row, kMessageIdA);
  row.data = "{}";
  row.len = 2;
  SStreamNotifyUnit unit = makeUnit(&row, 1);

  void *ctx = nullptr;
  ASSERT_EQ(TSDB_CODE_SUCCESS, streamNotifySubmitOpen(&target, &schema.wrap, &ctx));

  int8_t result = STREAM_NOTIFY_SUBMIT_OK;
  hooks.fake.submitCode = TSDB_CODE_RPC_TIMEOUT;
  EXPECT_EQ(TSDB_CODE_SUCCESS, streamNotifySubmitUnit(ctx, &unit, &result));
  EXPECT_EQ(STREAM_NOTIFY_SUBMIT_UNACKED, result);

  // A missing response is not an answer from the vnode, so the next attempt looks the endpoint up
  // again instead of trusting an address that may have gone stale.
  size_t before = hooks.fake.msgTypes.size();
  hooks.fake.submitCode = TSDB_CODE_SUCCESS;
  ASSERT_EQ(TSDB_CODE_SUCCESS, streamNotifySubmitUnit(ctx, &unit, &result));
  EXPECT_EQ(STREAM_NOTIFY_SUBMIT_OK, result);
  ASSERT_EQ(before + 2, hooks.fake.msgTypes.size());
  EXPECT_EQ(TDMT_MND_GET_DB_INFO, hooks.fake.msgTypes[before]);

  streamNotifySubmitClose(&ctx);
}

TEST(StreamNotifySubmitTest, UnitToleratesALateResponseAfterTheTimeout) {
  SubmitHooks          hooks;
  SinkSchema           schema;
  SStreamNotifyTarget  target = makeTarget();
  SStreamNotifyRow     row = {};
  row.ts = 1;
  setMessageId(&row, kMessageIdA);
  row.data = "{}";
  row.len = 2;
  SStreamNotifyUnit unit = makeUnit(&row, 1);

  void *ctx = nullptr;
  ASSERT_EQ(TSDB_CODE_SUCCESS, streamNotifySubmitOpen(&target, &schema.wrap, &ctx));

  // The vnode never answers within the wait window: the submit times out and the caller gives up,
  // but the transport still holds the waiter and answers it afterwards.
  hooks.fake.deferSubmit = true;
  int8_t result = STREAM_NOTIFY_SUBMIT_OK;
  EXPECT_EQ(TSDB_CODE_SUCCESS, streamNotifySubmitUnit(ctx, &unit, &result));
  EXPECT_EQ(STREAM_NOTIFY_SUBMIT_UNACKED, result);
  ASSERT_NE(nullptr, hooks.fake.deferred);

  // The late response must not touch a waiter the caller has already freed.
  fireDeferredSubmit();

  streamNotifySubmitClose(&ctx);
}

TEST(StreamNotifySubmitTest, UnitKeepsASchemaMismatchAndTheVgroup) {
  SubmitHooks          hooks;
  SinkSchema           schema;
  SStreamNotifyTarget  target = makeTarget();
  SStreamNotifyRow     row = {};
  row.ts = 1;
  setMessageId(&row, kMessageIdA);
  row.data = "{}";
  row.len = 2;
  SStreamNotifyUnit unit = makeUnit(&row, 1);

  void *ctx = nullptr;
  ASSERT_EQ(TSDB_CODE_SUCCESS, streamNotifySubmitOpen(&target, &schema.wrap, &ctx));

  int8_t result = STREAM_NOTIFY_SUBMIT_OK;
  hooks.fake.submitCode = TSDB_CODE_STREAM_INSERT_SCHEMA_NOT_MATCH;
  EXPECT_EQ(TSDB_CODE_STREAM_INSERT_SCHEMA_NOT_MATCH, streamNotifySubmitUnit(ctx, &unit, &result));
  EXPECT_EQ(STREAM_NOTIFY_SUBMIT_OK, result);

  // The schema will not change under a live stream, so the endpoint is still good: no re-resolve.
  size_t before = hooks.fake.msgTypes.size();
  hooks.fake.submitCode = TSDB_CODE_SUCCESS;
  ASSERT_EQ(TSDB_CODE_SUCCESS, streamNotifySubmitUnit(ctx, &unit, &result));
  ASSERT_EQ(before + 1, hooks.fake.msgTypes.size());
  EXPECT_EQ(TDMT_VND_SUBMIT, hooks.fake.msgTypes[before]);

  streamNotifySubmitClose(&ctx);
}

TEST(StreamNotifySubmitTest, UnitReroutesWhenTheVgroupIsGone) {
  SubmitHooks          hooks;
  SinkSchema           schema;
  SStreamNotifyTarget  target = makeTarget();
  SStreamNotifyRow     row = {};
  row.ts = 1;
  setMessageId(&row, kMessageIdA);
  row.data = "{}";
  row.len = 2;
  SStreamNotifyUnit unit = makeUnit(&row, 1);

  void *ctx = nullptr;
  ASSERT_EQ(TSDB_CODE_SUCCESS, streamNotifySubmitOpen(&target, &schema.wrap, &ctx));

  hooks.fake.dbHasTheVgroup = false;
  int8_t result = STREAM_NOTIFY_SUBMIT_OK;
  ASSERT_EQ(TSDB_CODE_SUCCESS, streamNotifySubmitUnit(ctx, &unit, &result));
  ASSERT_EQ(2u, hooks.fake.msgTypes.size());
  const auto* msg = reinterpret_cast<const SSubmitReq2Msg*>(hooks.fake.bodies[1].data());
  EXPECT_EQ(4u, ntohl(msg->header.vgId));

  streamNotifySubmitClose(&ctx);
}

TEST(StreamNotifySubmitTest, UnitRejectsAReplacedNotifyDatabase) {
  SubmitHooks          hooks;
  SinkSchema           schema;
  SStreamNotifyTarget  target = makeTarget();
  SStreamNotifyRow     row = {};
  row.ts = 1;
  setMessageId(&row, kMessageIdA);
  row.data = "{}";
  row.len = 2;
  SStreamNotifyUnit unit = makeUnit(&row, 1);

  void *ctx = nullptr;
  ASSERT_EQ(TSDB_CODE_SUCCESS, streamNotifySubmitOpen(&target, &schema.wrap, &ctx));

  hooks.fake.dbUid = target.notifyDbUid + 1;
  int8_t result = STREAM_NOTIFY_SUBMIT_OK;
  EXPECT_EQ(TSDB_CODE_STREAM_NOTIFY_DB_INVALID, streamNotifySubmitUnit(ctx, &unit, &result));
  EXPECT_EQ(TSDB_CODE_STREAM_NOTIFY_DB_INVALID, streamNotifySubmitUnit(ctx, &unit, &result));
  streamNotifySubmitClose(&ctx);
  ASSERT_EQ(1u, hooks.fake.msgTypes.size());
  EXPECT_EQ(TDMT_MND_GET_DB_INFO, hooks.fake.msgTypes[0]);
}

TEST(StreamNotifySubmitTest, UnitRejectsBadArguments) {
  SubmitHooks          hooks;
  SinkSchema           schema;
  SStreamNotifyTarget  target = makeTarget();
  SStreamNotifyRow     row = {};
  row.ts = 1;
  setMessageId(&row, kMessageIdA);
  row.data = "{}";
  row.len = 2;
  SStreamNotifyUnit unit = makeUnit(&row, 1);

  void *ctx = nullptr;
  ASSERT_EQ(TSDB_CODE_SUCCESS, streamNotifySubmitOpen(&target, &schema.wrap, &ctx));

  int8_t result = STREAM_NOTIFY_SUBMIT_OK;
  EXPECT_EQ(TSDB_CODE_INVALID_PARA, streamNotifySubmitUnit(nullptr, &unit, &result));
  EXPECT_EQ(TSDB_CODE_INVALID_PARA, streamNotifySubmitUnit(ctx, nullptr, &result));
  EXPECT_EQ(TSDB_CODE_INVALID_PARA, streamNotifySubmitUnit(ctx, &unit, nullptr));
  EXPECT_TRUE(hooks.fake.msgTypes.empty());

  streamNotifySubmitClose(&ctx);
}
