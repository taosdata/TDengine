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

#include <gtest/gtest.h>

#include <array>
#include <cstring>
#include <iostream>
#include <vector>
#include <taoserror.h>
#include <tglobal.h>

#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wwrite-strings"
#pragma GCC diagnostic ignored "-Wunused-function"
#pragma GCC diagnostic ignored "-Wunused-variable"
#pragma GCC diagnostic ignored "-Wsign-compare"

#include "../inc/clientInt.h"
#include "clientRawBlockWrite.h"
#include "clientTmq.h"
#include "clientTmqCursor.h"
#include "taos.h"
#include "tcrc32c.h"
#include "tdatablock.h"

int main(int argc, char** argv) {
  testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}

constexpr size_t kRawBlockFixedLen = sizeof(int32_t) * 5 + sizeof(uint64_t);
constexpr size_t kRawBlockSchemaLen = sizeof(int8_t) + sizeof(int32_t);
constexpr size_t kRawBlockColLenOffset = kRawBlockFixedLen + kRawBlockSchemaLen;
constexpr size_t kRawBlockDataOffset = kRawBlockColLenOffset + sizeof(int32_t);
constexpr size_t kRawBlockLen = kRawBlockDataOffset + sizeof(int32_t) + sizeof(bool);
using RawDataBlock = std::array<char, kRawBlockLen>;

TEST(testCase, driverInit_Test) {
  // taosInitGlobalCfg();
  //  taos_init();
}

static void checkTmqExtSchema(bool withMeta, bool invalidPrecision = false) {
  auto encode = withMeta ? tEncodeSTaosxRsp : tEncodeMqDataRsp;
  auto decode = withMeta ? tDecodeSTaosxRsp : tDecodeMqDataRsp;
  SDataType types[] = {{TSDB_DATA_TYPE_TIMESTAMP, 0, 0, 8},
                       {TSDB_DATA_TYPE_TIMESTAMP, 1, 0, 8},
                       {TSDB_DATA_TYPE_TIMESTAMP, 2, 0, 8},
                       {TSDB_DATA_TYPE_DECIMAL64, 16, 3, 8}};
  SExtSchema ext[4] = {};
  SSchema fields[4] = {};
  for (int i = 0; i < 4; ++i) {
    fields[i].type = types[i].type;
    fields[i].bytes = types[i].bytes;
    ext[i].typeMod = calcTypeMod(&types[i]);
  }
  SSchemaWrapper schema = {};
  schema.nCols = 4;
  schema.pSchema = fields;
  SSchemaWrapper single = schema;
  single.nCols = 1;
  SSchemaWrapper* blockSchemas[] = {&schema, &single};
  SExtSchema* extArrays[] = {ext, &ext[1]};
  SArray extensions = {2, 2, sizeof(extArrays[0]), extArrays};
  SRetrieveTableRspForTmq block;
  std::memset(&block, 0, sizeof(block));
  block.version = RETRIEVE_TABLE_RSP_TMQ_VERSION;
  block.precision = TSDB_TIME_PRECISION_MICRO;
  void* data[] = {&block, &block};
  int32_t sizes[] = {sizeof(block), sizeof(block)};
  SArray schemas = {2, 2, sizeof(blockSchemas[0]), blockSchemas};
  SArray blocks = {2, 2, sizeof(data[0]), data};
  SArray lengths = {2, 2, sizeof(sizes[0]), sizes};
  uint8_t legacy[512] = {};
  int32_t legacyLen = 0;

  for (bool extended : {false, true}) {
    SMqDataRsp rsp = {};
    rsp.reqOffset.type = TMQ_OFFSET__LOG;
    rsp.rspOffset.type = TMQ_OFFSET__LOG;
    rsp.blockNum = 2;
    rsp.withSchema = 1;
    rsp.blockData = &blocks;
    rsp.blockDataLen = &lengths;
    rsp.blockSchema = &schemas;
    rsp.blockExtSchemas = extended ? &extensions : nullptr;
    if (invalidPrecision) ext[0].typeMod = TSDB_TIME_PRECISION_NANO + 1;
    uint8_t buf[512] = {};
    SEncoder encoder = {};
    tEncoderInit(&encoder, buf, sizeof(buf));
    ASSERT_EQ(encode(&encoder, &rsp), 0);
    if (extended) {
      ASSERT_GT(encoder.pos, legacyLen);
      EXPECT_EQ(memcmp(buf, legacy, legacyLen), 0);
    } else {
      legacyLen = encoder.pos;
      memcpy(legacy, buf, legacyLen);
    }
    SDecoder decoder = {};
    tDecoderInit(&decoder, buf, encoder.pos);
    SMqRspObj result = {};
    result.resType = RES_TYPE__TMQ;
    result.resIter = -1;
    if (extended && invalidPrecision) {
      terrno = TSDB_CODE_SUCCESS;
      EXPECT_EQ(decode(&decoder, &result.dataRsp), TSDB_CODE_INVALID_MSG);
      EXPECT_EQ(terrno, TSDB_CODE_INVALID_MSG);
      (withMeta ? tDeleteSTaosxRsp : tDeleteMqDataRsp)(&result.dataRsp);
      tDecoderClear(&decoder);
      tEncoderClear(&encoder);
      return;
    }
    ASSERT_EQ(decode(&decoder, &result.dataRsp), 0);
    SReqResultInfo* info = nullptr;
    for (int blockIndex = 0; blockIndex < rsp.blockNum; ++blockIndex) {
      ASSERT_EQ(tmqGetNextResInfo(&result, false, &info), 0);
      auto* decoded = taos_fetch_fields_e(&result);
      ASSERT_NE(decoded, nullptr);
      if (blockIndex == 1) {
        EXPECT_EQ(taos_num_fields(&result), 1);
        EXPECT_EQ(decoded[0].precision, TSDB_TIME_PRECISION_MICRO);
        EXPECT_EQ(info->hasExtSchema, extended);
        continue;
      }
      for (int i = 0; i < 3; ++i) {
        EXPECT_EQ(decoded[i].precision, extended ? types[i].precision : 1);
      }
      EXPECT_EQ(decoded[3].precision, extended ? 16 : 0);
      EXPECT_EQ(decoded[3].scale, extended ? 3 : 0);
      EXPECT_EQ(taos_result_precision(&result), TSDB_TIME_PRECISION_MICRO);
    }
    doFreeReqResultInfo(info);
    (withMeta ? tDeleteSTaosxRsp : tDeleteMqDataRsp)(&result.dataRsp);
    tDecoderClear(&decoder);
    tEncoderClear(&encoder);
  }
}

TEST(tmqColumnPrecision, readsSchemaForEachDataBlock) {
  checkTmqExtSchema(false);
}

TEST(tmqColumnPrecision, readsSchemaForEachDataBlockWithMetadata) {
  checkTmqExtSchema(true);
}

TEST(tmqColumnPrecision, rejectsInvalidTimestampPrecision) {
  checkTmqExtSchema(false, true);
  checkTmqExtSchema(true, true);
}

TEST(tmqStartTimestamp, acceptsUnixTimestamps) {
  tmq_conf_t* conf = tmq_conf_new();
  ASSERT_NE(conf, nullptr);

  EXPECT_EQ(tmq_conf_set(conf, "msg.consume.start.ts", "0"), TMQ_CONF_OK);
  EXPECT_EQ(conf->startTs, 0);  // 0 disables the filter
  EXPECT_EQ(tmq_conf_set(conf, "msg.consume.start.ts", "1704096000000"), TMQ_CONF_OK);
  EXPECT_EQ(conf->startTs, INT64_C(1704096000000));
  // a later successful update replaces the previous value
  EXPECT_EQ(tmq_conf_set(conf, "msg.consume.start.ts", "1704096000001"), TMQ_CONF_OK);
  EXPECT_EQ(conf->startTs, INT64_C(1704096000001));
  tmq_conf_destroy(conf);
}

TEST(tmqStartTimestamp, rejectsNonUnixTimestamps) {
  tmq_conf_t* conf = tmq_conf_new();
  ASSERT_NE(conf, nullptr);

  // only a non-negative UNIX timestamp in milliseconds is supported; datetime strings are not
  const char* invalidValues[] = {
      "2024-01-01 08:00:00.000",
      "2024-01-01T08:00:00.123Z",
      "2024-01-01 08:00:00.000+00:00",
      "2024-01-01",
      "1704096000000garbage",
      "1704096000000 ",
      "1.5e12",
      "99999999999999999999",
      "not-a-timestamp",
      "",
      "-1",
      "-1000",
      "+",
  };
  for (const char* value : invalidValues) {
    SCOPED_TRACE(value);
    EXPECT_EQ(tmq_conf_set(conf, "msg.consume.start.ts", "1704096000000"), TMQ_CONF_OK);
    EXPECT_EQ(tmq_conf_set(conf, "msg.consume.start.ts", value), TMQ_CONF_INVALID);
    EXPECT_EQ(conf->startTs, INT64_C(1704096000000));  // a rejected value keeps the previous one
  }
  tmq_conf_destroy(conf);
}

TEST(tmqCommitCursorTest, log_roundtrip_codec) {
  SMqCommitCursor input = {0};
  input.consumerId = 0x1234;
  input.vgId = 7;
  input.epoch = 3;
  tstrncpy(input.group, "group_a", sizeof(input.group));
  tstrncpy(input.topic, "1.test_db.topic_a", sizeof(input.topic));
  tqOffsetResetToLog(&input.offset, 42);

  uint8_t* encoded = NULL;
  int32_t  encodedLen = 0;
  ASSERT_EQ(TSDB_CODE_SUCCESS,
            tmqEncodeCommitCursor(&input, &encoded, &encodedLen));
  ASSERT_NE(nullptr, encoded);
  ASSERT_GT(encodedLen, 0);

  SMqCommitCursor decoded = {0};
  ASSERT_EQ(TSDB_CODE_SUCCESS,
            tmqDecodeCommitCursor(encoded, encodedLen, &decoded));
  ASSERT_EQ(input.consumerId, decoded.consumerId);
  ASSERT_EQ(input.vgId, decoded.vgId);
  ASSERT_EQ(input.epoch, decoded.epoch);
  ASSERT_STREQ(input.group, decoded.group);
  ASSERT_STREQ(input.topic, decoded.topic);
  ASSERT_EQ(TMQ_OFFSET__LOG, decoded.offset.type);
  ASSERT_EQ(42, decoded.offset.version);

  tmqDestroyCommitCursor(&decoded);
  taosMemoryFree(encoded);
}

TEST(tmqCommitCursorTest, rejectsTruncatedCursor) {
  SMqCommitCursor input = {0};
  input.consumerId = 0x1234;
  input.vgId = 7;
  input.epoch = 3;
  tstrncpy(input.group, "group_a", sizeof(input.group));
  tstrncpy(input.topic, "1.test_db.topic_a", sizeof(input.topic));
  tqOffsetResetToLog(&input.offset, 42);

  uint8_t* encoded = NULL;
  int32_t  encodedLen = 0;
  ASSERT_EQ(TSDB_CODE_SUCCESS,
            tmqEncodeCommitCursor(&input, &encoded, &encodedLen));
  ASSERT_GT(encodedLen, 1);

  SMqCommitCursor decoded = {0};
  ASSERT_EQ(TSDB_CODE_TMQ_COMMIT_CURSOR_INVALID,
            tmqDecodeCommitCursor(encoded, encodedLen - 1, &decoded));
  tmqDestroyCommitCursor(&decoded);
  taosMemoryFree(encoded);
}

TEST(tmqCommitCursorTest, snapshot_data_with_varchar_key_roundtrip) {
  SMqCommitCursor input = {0};
  input.consumerId = 0x1234;
  input.vgId = 7;
  input.epoch = 3;
  tstrncpy(input.group, "group_a", sizeof(input.group));
  tstrncpy(input.topic, "1.test_db.topic_a", sizeof(input.topic));

  char primaryKey[] = "device-001";
  STqOffsetVal* offset = &input.offset;
  offset->type = TMQ_OFFSET__SNAPSHOT_DATA;
  offset->uid = 99;
  offset->ts = 1700000000000LL;
  offset->primaryKey.type = TSDB_DATA_TYPE_VARCHAR;
  offset->primaryKey.nData = (int32_t)strlen(primaryKey);
  offset->primaryKey.pData = (uint8_t*)primaryKey;

  uint8_t* encoded = NULL;
  int32_t  encodedLen = 0;
  ASSERT_EQ(TSDB_CODE_SUCCESS,
            tmqEncodeCommitCursor(&input, &encoded, &encodedLen));

  SMqCommitCursor decoded = {0};
  ASSERT_EQ(TSDB_CODE_SUCCESS,
            tmqDecodeCommitCursor(encoded, encodedLen, &decoded));
  ASSERT_EQ(TMQ_OFFSET__SNAPSHOT_DATA, decoded.offset.type);
  ASSERT_EQ(99, decoded.offset.uid);
  ASSERT_EQ(1700000000000LL, decoded.offset.ts);
  ASSERT_EQ(TSDB_DATA_TYPE_VARCHAR, decoded.offset.primaryKey.type);
  ASSERT_EQ((int32_t)strlen(primaryKey), decoded.offset.primaryKey.nData);
  ASSERT_EQ(0, memcmp(primaryKey, decoded.offset.primaryKey.pData,
                      decoded.offset.primaryKey.nData));

  tmqDestroyCommitCursor(&decoded);
  taosMemoryFree(encoded);
}

TEST(tmqCommitCursorTest, rejectsBadMagic) {
  SMqCommitCursor input = {0};
  input.consumerId = 0x1234;
  input.vgId = 7;
  input.epoch = 3;
  tstrncpy(input.group, "group_a", sizeof(input.group));
  tstrncpy(input.topic, "1.test_db.topic_a", sizeof(input.topic));
  tqOffsetResetToLog(&input.offset, 42);

  uint8_t* encoded = NULL;
  int32_t  encodedLen = 0;
  ASSERT_EQ(TSDB_CODE_SUCCESS,
            tmqEncodeCommitCursor(&input, &encoded, &encodedLen));
  encoded[0] = 'X';

  SMqCommitCursor decoded = {0};
  ASSERT_EQ(TSDB_CODE_TMQ_COMMIT_CURSOR_INVALID,
            tmqDecodeCommitCursor(encoded, encodedLen, &decoded));
  tmqDestroyCommitCursor(&decoded);
  taosMemoryFree(encoded);
}

TEST(tmqCommitCursorTest, rejectsTrailingBytes) {
  SMqCommitCursor input = {0};
  input.consumerId = 0x1234;
  input.vgId = 7;
  input.epoch = 3;
  tstrncpy(input.group, "group_a", sizeof(input.group));
  tstrncpy(input.topic, "1.test_db.topic_a", sizeof(input.topic));
  tqOffsetResetToLog(&input.offset, 42);

  uint8_t* encoded = NULL;
  int32_t  encodedLen = 0;
  ASSERT_EQ(TSDB_CODE_SUCCESS,
            tmqEncodeCommitCursor(&input, &encoded, &encodedLen));

  uint8_t* extended = (uint8_t*)taosMemoryMalloc(encodedLen + 1);
  ASSERT_NE(nullptr, extended);
  memcpy(extended, encoded, encodedLen);
  extended[encodedLen] = 0x7f;

  SMqCommitCursor decoded = {0};
  ASSERT_EQ(TSDB_CODE_TMQ_COMMIT_CURSOR_INVALID,
            tmqDecodeCommitCursor(extended, encodedLen + 1, &decoded));
  tmqDestroyCommitCursor(&decoded);
  taosMemoryFree(extended);
  taosMemoryFree(encoded);
}

TEST(tmqCommitCursorTest, rejectsUnknownVersionWithValidChecksum) {
  SMqCommitCursor input = {0};
  input.consumerId = 0x1234;
  input.vgId = 7;
  input.epoch = 3;
  tstrncpy(input.group, "group_a", sizeof(input.group));
  tstrncpy(input.topic, "1.test_db.topic_a", sizeof(input.topic));
  tqOffsetResetToLog(&input.offset, 42);

  uint8_t* encoded = NULL;
  int32_t  encodedLen = 0;
  ASSERT_EQ(0, tmqEncodeCommitCursor(&input, &encoded, &encodedLen));
  encoded[4] = 0;
  encoded[5] = 2;
  uint32_t checksum = crc32c_sf(0, encoded, encodedLen - sizeof(uint32_t));
  encoded[encodedLen - 4] = static_cast<uint8_t>(checksum >> 24);
  encoded[encodedLen - 3] = static_cast<uint8_t>(checksum >> 16);
  encoded[encodedLen - 2] = static_cast<uint8_t>(checksum >> 8);
  encoded[encodedLen - 1] = static_cast<uint8_t>(checksum);

  SMqCommitCursor decoded = {0};
  EXPECT_EQ(TSDB_CODE_TMQ_COMMIT_CURSOR_INVALID,
            tmqDecodeCommitCursor(encoded, encodedLen, &decoded));
  tmqDestroyCommitCursor(&decoded);
  taosMemoryFree(encoded);
}

TEST(tmqCommitCursorTest, rejectsBadChecksum) {
  SMqCommitCursor input = {0};
  input.consumerId = 0x1234;
  input.vgId = 7;
  input.epoch = 3;
  tstrncpy(input.group, "group_a", sizeof(input.group));
  tstrncpy(input.topic, "1.test_db.topic_a", sizeof(input.topic));
  tqOffsetResetToLog(&input.offset, 42);

  uint8_t* encoded = NULL;
  int32_t  encodedLen = 0;
  ASSERT_EQ(0, tmqEncodeCommitCursor(&input, &encoded, &encodedLen));
  encoded[encodedLen - 5] ^= 0x01;

  SMqCommitCursor decoded = {0};
  EXPECT_EQ(TSDB_CODE_TMQ_COMMIT_CURSOR_INVALID,
            tmqDecodeCommitCursor(encoded, encodedLen, &decoded));
  tmqDestroyCommitCursor(&decoded);
  taosMemoryFree(encoded);
}

TEST(tmqCommitCursorTest, rejectsOversizedInputBeforeDecode) {
  std::vector<uint8_t> oversized(TMQ_COMMIT_CURSOR_MAX_LEN + 1, 0);
  SMqCommitCursor decoded = {0};
  EXPECT_EQ(TSDB_CODE_TMQ_COMMIT_CURSOR_INVALID,
            tmqDecodeCommitCursor(oversized.data(),
                                 static_cast<int32_t>(oversized.size()),
                                 &decoded));
  tmqDestroyCommitCursor(&decoded);
}

TEST(tmqCommitCursorTest, encodeRejectsCursorBeyondMaximum) {
  SMqCommitCursor input = {0};
  input.consumerId = 0x1234;
  input.vgId = 7;
  input.epoch = 3;
  tstrncpy(input.group, "group_a", sizeof(input.group));
  tstrncpy(input.topic, "1.test_db.topic_a", sizeof(input.topic));
  input.offset.type = TMQ_OFFSET__SNAPSHOT_DATA;
  input.offset.primaryKey.type = TSDB_DATA_TYPE_VARCHAR;
  input.offset.primaryKey.nData = TMQ_COMMIT_CURSOR_MAX_LEN;
  input.offset.primaryKey.pData =
      static_cast<uint8_t*>(taosMemoryMalloc(TMQ_COMMIT_CURSOR_MAX_LEN));
  ASSERT_NE(nullptr, input.offset.primaryKey.pData);

  uint8_t* encoded = reinterpret_cast<uint8_t*>(uintptr_t{1});
  int32_t  encodedLen = -1;
  EXPECT_EQ(TSDB_CODE_TMQ_INVALID_DATA,
            tmqEncodeCommitCursor(&input, &encoded, &encodedLen));
  EXPECT_EQ(nullptr, encoded);
  EXPECT_EQ(0, encodedLen);
  taosMemoryFree(input.offset.primaryKey.pData);
}

TEST(tmqCommitCursorTest, encodeRejectsInvalidSnapshotPrimaryKeyType) {
  SMqCommitCursor input = {0};
  input.consumerId = 0x1234;
  input.vgId = 7;
  input.epoch = 3;
  tstrncpy(input.group, "group_a", sizeof(input.group));
  tstrncpy(input.topic, "1.test_db.topic_a", sizeof(input.topic));
  input.offset.type = TMQ_OFFSET__SNAPSHOT_DATA;
  input.offset.primaryKey.type = 0x7f;

  uint8_t* encoded = reinterpret_cast<uint8_t*>(uintptr_t{1});
  int32_t  encodedLen = -1;
  EXPECT_EQ(TSDB_CODE_TMQ_COMMIT_CURSOR_INVALID,
            tmqEncodeCommitCursor(&input, &encoded, &encodedLen));
  EXPECT_EQ(nullptr, encoded);
  EXPECT_EQ(0, encodedLen);
}

TEST(tmqCommitCursorTest, encodeRejectsUnsupportedSnapshotPrimaryKeyType) {
  SMqCommitCursor input = {0};
  input.consumerId = 0x1234;
  input.vgId = 7;
  input.epoch = 3;
  tstrncpy(input.group, "group_a", sizeof(input.group));
  tstrncpy(input.topic, "1.test_db.topic_a", sizeof(input.topic));
  input.offset.type = TMQ_OFFSET__SNAPSHOT_DATA;
  input.offset.primaryKey.type = TSDB_DATA_TYPE_DECIMAL;

  uint8_t* encoded = reinterpret_cast<uint8_t*>(uintptr_t{1});
  int32_t  encodedLen = -1;
  EXPECT_EQ(TSDB_CODE_TMQ_COMMIT_CURSOR_INVALID,
            tmqEncodeCommitCursor(&input, &encoded, &encodedLen));
  EXPECT_EQ(nullptr, encoded);
  EXPECT_EQ(0, encodedLen);
}

TEST(tmqCommitCursorTest, exports_cursor_from_result) {
  tmq_t tmq = {0};
  taosInitRWLatch(&tmq.lock);
  tmq.consumerId = 0x1234;
  tmq.epoch = 3;
  tstrncpy(tmq.groupId, "group_a", sizeof(tmq.groupId));
  tmq.clientTopics = taosArrayInit(1, sizeof(SMqClientTopic));
  ASSERT_NE(nullptr, tmq.clientTopics);

  SMqClientTopic topic = {0};
  tstrncpy(topic.topicName, "1.test_db.topic_a", sizeof(topic.topicName));
  topic.vgs = taosArrayInit(1, sizeof(SMqClientVg));
  ASSERT_NE(nullptr, topic.vgs);
  SMqClientVg vg = {0};
  vg.vgId = 7;
  ASSERT_NE(nullptr, taosArrayPush(topic.vgs, &vg));
  ASSERT_NE(nullptr, taosArrayPush(tmq.clientTopics, &topic));

  SMqRspObj result = {0};
  result.resType = RES_TYPE__TMQ;
  result.vgId = 7;
  result.head.consumerId = tmq.consumerId;
  result.head.epoch = tmq.epoch;
  tstrncpy(result.topic, "1.test_db.topic_a", sizeof(result.topic));
  tqOffsetResetToLog(&result.rspOffset, 42);

  void*   cursor = NULL;
  int32_t cursorLen = 0;
  ASSERT_EQ(TSDB_CODE_SUCCESS,
            tmq_get_commit_cursor(&tmq, (TAOS_RES*)&result, &cursor,
                                  &cursorLen));

  SMqCommitCursor decoded = {0};
  ASSERT_EQ(TSDB_CODE_SUCCESS,
            tmqDecodeCommitCursor(cursor, cursorLen, &decoded));
  ASSERT_STREQ(tmq.groupId, decoded.group);
  ASSERT_STREQ(result.topic, decoded.topic);
  ASSERT_EQ(TMQ_OFFSET__LOG, decoded.offset.type);
  ASSERT_EQ(42, decoded.offset.version);

  tmqDestroyCommitCursor(&decoded);
  tmq_free_commit_cursor(cursor);
  taosArrayDestroy(((SMqClientTopic*)taosArrayGet(tmq.clientTopics, 0))->vgs);
  taosArrayDestroy(tmq.clientTopics);
}

TEST(tmqCommitCursorTest, cursor_async_requires_callback) {
  tmq_t tmq = {0};
  int32_t code = tmq_commit_cursor_async(&tmq, "bad", 3, NULL, NULL);
  ASSERT_EQ(TSDB_CODE_INVALID_PARA, code);
}

TEST(tmqCommitCursorTest, cursor_sync_rejects_malformed_input) {
  tmq_t tmq = {0};
  int32_t code = tmq_commit_cursor_sync(&tmq, "bad", 3);
  ASSERT_EQ(TSDB_CODE_TMQ_COMMIT_CURSOR_INVALID, code);
}

TEST(tmqCommitCursorTest, offset_copy_deep_copies_variable_key) {
  STqOffsetVal source = {};
  source.type = TMQ_OFFSET__SNAPSHOT_DATA;
  source.primaryKey.type = TSDB_DATA_TYPE_VARCHAR;
  source.primaryKey.nData = 9;
  source.primaryKey.pData = static_cast<uint8_t*>(taosMemoryMalloc(9));
  ASSERT_NE(nullptr, source.primaryKey.pData);
  memcpy(source.primaryKey.pData, "device-01", 9);

  STqOffsetVal dest = {};
  ASSERT_EQ(0, tOffsetCopyEx(&dest, &source));
  ASSERT_NE(source.primaryKey.pData, dest.primaryKey.pData);
  EXPECT_EQ(9, dest.primaryKey.nData);
  EXPECT_EQ(0, memcmp(source.primaryKey.pData, dest.primaryKey.pData, 9));

  source.primaryKey.pData[0] = 'D';
  EXPECT_EQ(0, memcmp("device-01", dest.primaryKey.pData, 9));

  tOffsetDestroy(&source);
  tOffsetDestroy(&dest);
}

TEST(tmqCommitCursorTest, offset_copy_rejects_incomplete_variable_key) {
  STqOffsetVal source = {};
  source.type = TMQ_OFFSET__SNAPSHOT_DATA;
  source.primaryKey.type = TSDB_DATA_TYPE_VARCHAR;
  source.primaryKey.nData = 4;
  source.primaryKey.pData = nullptr;

  STqOffsetVal dest = {};
  EXPECT_EQ(TSDB_CODE_INVALID_PARA, tOffsetCopyEx(&dest, &source));
  EXPECT_EQ(nullptr, dest.primaryKey.pData);
  EXPECT_EQ(0, dest.primaryKey.nData);
}

#ifdef BUILD_TEST_SEAM
struct CursorCommitTestSendState {
  std::vector<SMqCommitRequest*> sent;
  SMqCommitRequest*              inFlight = nullptr;
  int32_t                        failNext = 0;
  bool                           overlap = false;
};

struct CursorCommitTestCallbackState {
  std::vector<int32_t> codes;
};

CursorCommitTestSendState* gCursorCommitTestSendState = nullptr;

int32_t CursorCommitTestSend(tmq_t* tmq, SMqCommitRequest* request) {
  (void)tmq;
  if (gCursorCommitTestSendState == nullptr || request == nullptr) {
    return TSDB_CODE_INVALID_PARA;
  }
  if (gCursorCommitTestSendState->inFlight != nullptr) {
    gCursorCommitTestSendState->overlap = true;
  }
  if (gCursorCommitTestSendState->failNext != 0) {
    int32_t code = gCursorCommitTestSendState->failNext;
    gCursorCommitTestSendState->failNext = 0;
    return code;
  }
  gCursorCommitTestSendState->inFlight = request;
  gCursorCommitTestSendState->sent.push_back(request);
  return TSDB_CODE_SUCCESS;
}

void CursorCommitTestCallback(tmq_t* tmq, int32_t code, void* param) {
  (void)tmq;
  auto* state = static_cast<CursorCommitTestCallbackState*>(param);
  if (state != nullptr) {
    state->codes.push_back(code);
  }
}

class TmqCursorCommitTest : public ::testing::Test {
 protected:
  void SetUp() override {
    savedRsetId = tmqMgmt.rsetId;
    tmqMgmt.rsetId = taosOpenRef(100, [](void*) {});
    ASSERT_GT(tmqMgmt.rsetId, 0);

    tmq.consumerId = 0x1234;
    tmq.epoch = 3;
    tsc.acctId = 1;
    tmq.pTscObj = &tsc;
    tstrncpy(tmq.groupId, "group_a", sizeof(tmq.groupId));
    tmq.status = TMQ_CONSUMER_STATUS__READY;
    taosInitRWLatch(&tmq.lock);
    tmq.clientTopics = taosArrayInit(2, sizeof(SMqClientTopic));
    ASSERT_NE(nullptr, tmq.clientTopics);
    tmq.refId = taosAddRef(tmqMgmt.rsetId, &tmq);
    ASSERT_GT(tmq.refId, 0);

    sendState.inFlight = nullptr;
    sendState.sent.clear();
    sendState.failNext = 0;
    sendState.overlap = false;
    gCursorCommitTestSendState = &sendState;
    tmqSetCommitTestSendFn(CursorCommitTestSend);
  }

  void TearDown() override {
    tmqSetCommitTestSendFn(nullptr);
    gCursorCommitTestSendState = nullptr;
    if (tmq.refId > 0) {
      taosRemoveRef(tmqMgmt.rsetId, tmq.refId);
      tmq.refId = 0;
    }
    taosArrayDestroyEx(tmq.clientTopics, freeClientTopic);
    tmq.clientTopics = nullptr;
    taosCloseRef(tmqMgmt.rsetId);
    tmqMgmt.rsetId = savedRsetId;
  }

  SMqClientTopic* AddTopic(const char* name) {
    SMqClientTopic topic = {};
    tstrncpy(topic.topicName, name, sizeof(topic.topicName));
    topic.vgs = taosArrayInit(2, sizeof(SMqClientVg));
    EXPECT_NE(nullptr, topic.vgs);
    SMqClientTopic* stored = static_cast<SMqClientTopic*>(
        taosArrayPush(tmq.clientTopics, &topic));
    EXPECT_NE(nullptr, stored);
    return stored;
  }

  SMqClientVg* AddVg(SMqClientTopic* topic, int32_t vgId,
                     int64_t committedVersion, int64_t endVersion) {
    SMqClientVg vg = {};
    vg.vgId = vgId;
    tqOffsetResetToLog(&vg.offsetInfo.committedOffset, committedVersion);
    tqOffsetResetToLog(&vg.offsetInfo.endOffset, endVersion);
    return static_cast<SMqClientVg*>(taosArrayPush(topic->vgs, &vg));
  }

  void Complete(SMqCommitRequest* request, int32_t code) {
    sendState.inFlight = nullptr;
    tmqCommitTestComplete(request, code);
  }

  SMqClientTopic* topic = nullptr;
  tmq_t           tmq = {};
  STscObj         tsc = {};
  int32_t         savedRsetId = -1;
  CursorCommitTestSendState sendState;
};

TEST_F(TmqCursorCommitTest, cursorAsyncCompletesAcceptedRequestOnce) {
  topic = AddTopic("1.topic_a");
  ASSERT_NE(nullptr, topic);
  ASSERT_NE(nullptr, AddVg(topic, 7, 0, 0));

  SMqCommitCursor input = {};
  input.consumerId = tmq.consumerId;
  input.vgId = 7;
  input.epoch = tmq.epoch;
  tstrncpy(input.group, tmq.groupId, sizeof(input.group));
  tstrncpy(input.topic, topic->topicName, sizeof(input.topic));
  tqOffsetResetToLog(&input.offset, 4);

  uint8_t* encoded = nullptr;
  int32_t  encodedLen = 0;
  ASSERT_EQ(0, tmqEncodeCommitCursor(&input, &encoded, &encodedLen));

  CursorCommitTestCallbackState callbacks;
  int32_t code = tmq_commit_cursor_async(
      &tmq, encoded, encodedLen, CursorCommitTestCallback, &callbacks);
  tmq_free_commit_cursor(encoded);
  ASSERT_EQ(0, code);
  ASSERT_EQ(1, sendState.sent.size());
  SMqCommitRequest* req = sendState.sent[0];
  Complete(req, 0);
  EXPECT_EQ(std::vector<int32_t>({0}), callbacks.codes);
}

TEST_F(TmqCursorCommitTest, cursorBatchSendsSameVgroupRequestsWithoutWaiting) {
  topic = AddTopic("1.topic_a");
  ASSERT_NE(nullptr, topic);
  SMqClientVg* vg = AddVg(topic, 7, 0, 0);
  ASSERT_NE(nullptr, vg);

  void* cursors[3] = {};
  int32_t cursorLens[3] = {};
  for (int32_t i = 0; i < 3; ++i) {
    SMqCommitCursor input = {};
    input.consumerId = tmq.consumerId;
    input.vgId = 7;
    input.epoch = tmq.epoch;
    tstrncpy(input.group, tmq.groupId, sizeof(input.group));
    tstrncpy(input.topic, topic->topicName, sizeof(input.topic));
    tqOffsetResetToLog(&input.offset, 3 - i);
    ASSERT_EQ(0, tmqEncodeCommitCursor(&input, (uint8_t**)&cursors[i],
                                      &cursorLens[i]));
  }

  CursorCommitTestCallbackState callbacks;
  ASSERT_EQ(0, tmq_commit_cursors_async(&tmq, cursors, cursorLens, 3,
                                        CursorCommitTestCallback, &callbacks));
  for (void* cursor : cursors) {
    tmq_free_commit_cursor(cursor);
  }
  ASSERT_EQ(3, sendState.sent.size());
  EXPECT_TRUE(sendState.overlap);
  EXPECT_TRUE(callbacks.codes.empty());

  Complete(sendState.sent[2], TSDB_CODE_SUCCESS);
  Complete(sendState.sent[0], TSDB_CODE_SUCCESS);
  EXPECT_TRUE(callbacks.codes.empty());
  Complete(sendState.sent[1], TSDB_CODE_SUCCESS);
  EXPECT_EQ(std::vector<int32_t>({TSDB_CODE_SUCCESS}), callbacks.codes);
}

TEST_F(TmqCursorCommitTest, cursorBatchAggregatesErrorsInInputOrder) {
  topic = AddTopic("1.topic_a");
  ASSERT_NE(nullptr, topic);
  ASSERT_NE(nullptr, AddVg(topic, 7, 0, 0));
  ASSERT_NE(nullptr, AddVg(topic, 8, 0, 0));

  void* cursors[2] = {};
  int32_t cursorLens[2] = {};
  const int32_t vgIds[2] = {7, 8};
  for (int32_t i = 0; i < 2; ++i) {
    SMqCommitCursor input = {};
    input.consumerId = tmq.consumerId;
    input.vgId = vgIds[i];
    input.epoch = tmq.epoch;
    tstrncpy(input.group, tmq.groupId, sizeof(input.group));
    tstrncpy(input.topic, topic->topicName, sizeof(input.topic));
    tqOffsetResetToLog(&input.offset, 10 + i);
    ASSERT_EQ(0, tmqEncodeCommitCursor(&input, (uint8_t**)&cursors[i],
                                      &cursorLens[i]));
  }

  CursorCommitTestCallbackState callbacks;
  ASSERT_EQ(0, tmq_commit_cursors_async(&tmq, cursors, cursorLens, 2,
                                        CursorCommitTestCallback, &callbacks));
  for (void* cursor : cursors) {
    tmq_free_commit_cursor(cursor);
  }
  ASSERT_EQ(2, sendState.sent.size());
  SMqCommitRequest* first = sendState.sent[0];
  SMqCommitRequest* second = sendState.sent[1];
  Complete(second, TSDB_CODE_TMQ_INVALID_VGID);
  EXPECT_TRUE(callbacks.codes.empty());
  Complete(first, TSDB_CODE_TMQ_INVALID_TOPIC);
  EXPECT_EQ(std::vector<int32_t>({TSDB_CODE_TMQ_INVALID_TOPIC}),
            callbacks.codes);
}

TEST_F(TmqCursorCommitTest, cursorBatchRejectsAllInputsBeforeSending) {
  topic = AddTopic("1.topic_a");
  ASSERT_NE(nullptr, topic);
  ASSERT_NE(nullptr, AddVg(topic, 7, 0, 0));

  SMqCommitCursor input = {};
  input.consumerId = tmq.consumerId;
  input.vgId = 7;
  input.epoch = tmq.epoch;
  tstrncpy(input.group, tmq.groupId, sizeof(input.group));
  tstrncpy(input.topic, topic->topicName, sizeof(input.topic));
  tqOffsetResetToLog(&input.offset, 4);

  void* cursors[2] = {};
  int32_t cursorLens[2] = {};
  ASSERT_EQ(0, tmqEncodeCommitCursor(&input, (uint8_t**)&cursors[0],
                                    &cursorLens[0]));
  cursors[1] = (void*)"invalid";
  cursorLens[1] = 7;

  CursorCommitTestCallbackState callbacks;
  EXPECT_EQ(TSDB_CODE_TMQ_COMMIT_CURSOR_INVALID,
            tmq_commit_cursors_async(&tmq, cursors, cursorLens, 2,
                                     CursorCommitTestCallback, &callbacks));
  tmq_free_commit_cursor(cursors[0]);
  EXPECT_TRUE(callbacks.codes.empty());
  EXPECT_TRUE(sendState.sent.empty());
}

TEST_F(TmqCursorCommitTest, cursorAsyncRejectsStaleSessionBeforeSending) {
  topic = AddTopic("1.test_db.topic_a");
  ASSERT_NE(nullptr, topic);
  ASSERT_NE(nullptr, AddVg(topic, 7, 0, 0));

  SMqCommitCursor input = {};
  input.consumerId = tmq.consumerId + 1;
  input.vgId = 7;
  input.epoch = tmq.epoch;
  tstrncpy(input.group, tmq.groupId, sizeof(input.group));
  tstrncpy(input.topic, topic->topicName, sizeof(input.topic));
  tqOffsetResetToLog(&input.offset, 4);

  uint8_t* encoded = nullptr;
  int32_t  encodedLen = 0;
  ASSERT_EQ(0, tmqEncodeCommitCursor(&input, &encoded, &encodedLen));

  CursorCommitTestCallbackState callbacks;
  EXPECT_EQ(TSDB_CODE_TMQ_COMMIT_CURSOR_STALE,
            tmq_commit_cursor_async(&tmq, encoded, encodedLen,
                                   CursorCommitTestCallback, &callbacks));
  tmq_free_commit_cursor(encoded);
  EXPECT_TRUE(callbacks.codes.empty());
  EXPECT_TRUE(sendState.sent.empty());
}
#endif

TEST(testCase, supplemental_heartbeat_claim_Test) {
  tmq_t tmq = {0};
  tmq.consumerId = 0x1234;
  tmq.heartBeatIntervalMs = 1000;

  atomic_store_64(&tmq.lastHbReportTimeMs, 10000);
  ASSERT_FALSE(tmqTryClaimSupplementalHb(&tmq, 12000));
  ASSERT_EQ(atomic_load_64(&tmq.lastHbReportTimeMs), 10000);

  ASSERT_TRUE(tmqTryClaimSupplementalHb(&tmq, 12001));
  ASSERT_EQ(atomic_load_64(&tmq.lastHbReportTimeMs), 12001);

  ASSERT_FALSE(tmqTryClaimSupplementalHb(&tmq, 12001));
  ASSERT_EQ(atomic_load_64(&tmq.lastHbReportTimeMs), 12001);
}

TEST(testCase, supplemental_heartbeat_clock_rollback_Test) {
  tmq_t tmq = {0};
  tmq.consumerId = 0x1234;
  tmq.heartBeatIntervalMs = 1000;

  atomic_store_64(&tmq.lastHbReportTimeMs, 10000);
  ASSERT_FALSE(tmqTryClaimSupplementalHb(&tmq, 9000));
  ASSERT_EQ(atomic_load_64(&tmq.lastHbReportTimeMs), 9000);
}

static RawDataBlock buildRawDataBlock(int32_t version) {
  constexpr int32_t payloadLen = sizeof(int32_t);
  constexpr int32_t blockLen = static_cast<int32_t>(kRawBlockLen);

  RawDataBlock block = {};
  int32_t rows = 1;
  int32_t cols = 1;
  int32_t bytes = sizeof(int32_t);
  int32_t colLen = version == BLOCK_VERSION_1 ? htonl(payloadLen) : payloadLen;
  int32_t value = 42;

  std::memcpy(block.data(), &version, sizeof(version));
  std::memcpy(block.data() + sizeof(int32_t), &blockLen, sizeof(blockLen));
  std::memcpy(block.data() + sizeof(int32_t) * 2, &rows, sizeof(rows));
  std::memcpy(block.data() + sizeof(int32_t) * 3, &cols, sizeof(cols));
  block[kRawBlockFixedLen] = TSDB_DATA_TYPE_INT;
  std::memcpy(block.data() + kRawBlockFixedLen + sizeof(int8_t), &bytes, sizeof(bytes));
  std::memcpy(block.data() + kRawBlockColLenOffset, &colLen, sizeof(colLen));
  std::memcpy(block.data() + kRawBlockDataOffset, &value, sizeof(value));
  return block;
}

TEST(testCase, validate_raw_data_block_versions_Test) {
  RawDataBlock version1 = buildRawDataBlock(BLOCK_VERSION_1);
  ASSERT_EQ(tmqValidateRawDataBlock(version1.data(), version1.size()), TSDB_CODE_SUCCESS);

  auto version2 = buildRawDataBlock(BLOCK_VERSION_2);
  ASSERT_EQ(tmqValidateRawDataBlock(version2.data(), version2.size()), TSDB_CODE_SUCCESS);

  int32_t invalidVersion = BLOCK_VERSION_2 + 1;
  std::memcpy(version2.data(), &invalidVersion, sizeof(invalidVersion));
  ASSERT_EQ(tmqValidateRawDataBlock(version2.data(), version2.size()), TSDB_CODE_TMQ_INVALID_MSG);
}

TEST(testCase, invalid_raw_data_response_returns_error_Test) {
  auto invalidBlock = buildRawDataBlock(BLOCK_VERSION_2);
  int32_t invalidVersion = BLOCK_VERSION_2 + 1;
  std::memcpy(invalidBlock.data(), &invalidVersion, sizeof(invalidVersion));

  constexpr size_t kRetrieveLen = sizeof(SRetrieveTableRsp) + kRawBlockLen;
  constexpr size_t kRetrieveWords = (kRetrieveLen + sizeof(uint64_t) - 1) / sizeof(uint64_t);
  std::array<uint64_t, kRetrieveWords> retrieve = {};
  auto* retrieveRsp = reinterpret_cast<SRetrieveTableRsp*>(retrieve.data());
  retrieveRsp->useconds = RETRIEVE_TABLE_RSP_VERSION;
  std::memcpy(retrieveRsp->data, invalidBlock.data(), invalidBlock.size());

  void* rawData = retrieveRsp->data;
  terrno = TSDB_CODE_SUCCESS;
  ASSERT_EQ(tmqGetRawDataFromRes(retrieveRsp, kRetrieveLen, &rawData), TSDB_CODE_TMQ_INVALID_MSG);
  ASSERT_EQ(rawData, nullptr);
  ASSERT_EQ(terrno, TSDB_CODE_SUCCESS);
}

TEST(testCase, fetch_row_distinguishes_block_failure_from_eof_Test) {
  int64_t payload = 0;
  void* blocks[] = {nullptr, &payload};
  void* schemas[] = {nullptr, nullptr};
  const char* tableNames[] = {"first_table", "failed_table"};
  int32_t lengths[] = {0, 1};
  SArray blockData = {2, 2, sizeof(void*), blocks};
  SArray blockSchema = {2, 2, sizeof(void*), schemas};
  SArray blockTableNames = {2, 2, sizeof(const char*), tableNames};
  SArray blockDataLen = {2, 2, sizeof(int32_t), lengths};
  for (auto type : {RES_TYPE__TMQ, RES_TYPE__TMQ_METADATA}) {
    SMqRspObj response = {};
    response.resType = type;
    response.resIter = 0;
    response.resInfo.current = response.resInfo.numOfRows = 1;
    response.dataRsp.blockNum = 1;
    SMqRspObj failed = response;
    failed.dataRsp.blockNum = 2;
    failed.dataRsp.withTbName = true;
    failed.dataRsp.blockData = &blockData;
    failed.dataRsp.blockSchema = &blockSchema;
    failed.dataRsp.blockTbName = &blockTableNames;
    failed.dataRsp.blockDataLen = &blockDataLen;
    for (int attempt = 0; attempt < 2; ++attempt) {
      EXPECT_EQ(taos_fetch_row(&failed), nullptr);
      EXPECT_EQ(taos_errno(&failed), TSDB_CODE_INVALID_MSG);
      EXPECT_STRNE(taos_errstr(&failed), "success");
      EXPECT_STREQ(tmq_get_table_name(&failed), "failed_table");
      EXPECT_EQ(taos_fetch_row(&response), nullptr);
      EXPECT_EQ(taos_errno(&response), TSDB_CODE_SUCCESS);
      EXPECT_STREQ(taos_errstr(&response), "success");
    }
  }
}

TEST(testCase, rejected_poll_response_retains_offset_Test) {
  SMqClientVg vg = {};
  tqOffsetResetToLog(&vg.offsetInfo.beginOffset, 10);
  tqOffsetResetToLog(&vg.offsetInfo.endOffset, 11);
  vg.offsetInfo.walVerBegin = 8;
  vg.offsetInfo.walVerEnd = 20;
  atomic_store_32(&vg.vgStatus, TMQ_VG_STATUS__WAIT);

  STqOffsetVal reqOffset = {};
  STqOffsetVal rspOffset = {};
  tqOffsetResetToLog(&reqOffset, 11);
  tqOffsetResetToLog(&rspOffset, 12);
  tmqUpdateVgInfo(&vg, &reqOffset, &rspOffset, 9, 21, 0x1234, true, false);

  ASSERT_EQ(vg.offsetInfo.beginOffset.version, 10);
  ASSERT_EQ(vg.offsetInfo.endOffset.version, 11);
  ASSERT_EQ(vg.offsetInfo.walVerBegin, 8);
  ASSERT_EQ(vg.offsetInfo.walVerEnd, 20);
  ASSERT_EQ(atomic_load_32(&vg.vgStatus), TMQ_VG_STATUS__IDLE);
}

// A poll response that only carries create-table metadata is still a delivered result, so it must
// advance the consumer position exactly like a data response; a completely empty response must
// advance only the end offset and keep the begin offset for the next poll.
TEST(testCase, metadata_only_response_updates_begin_offset_Test) {
  STqOffsetVal reqOffset = {};
  STqOffsetVal rspOffset = {};
  tqOffsetResetToLog(&reqOffset, 11);
  tqOffsetResetToLog(&rspOffset, 12);

  SMqClientVg metaOnly = {};
  tqOffsetResetToLog(&metaOnly.offsetInfo.beginOffset, 10);
  tqOffsetResetToLog(&metaOnly.offsetInfo.endOffset, 11);
  atomic_store_32(&metaOnly.vgStatus, TMQ_VG_STATUS__WAIT);
  tmqUpdateVgInfo(&metaOnly, &reqOffset, &rspOffset, 9, 21, 0x1234, true, true);

  ASSERT_EQ(metaOnly.offsetInfo.beginOffset.version, 11);
  ASSERT_EQ(metaOnly.offsetInfo.endOffset.version, 12);
  ASSERT_EQ(atomic_load_32(&metaOnly.vgStatus), TMQ_VG_STATUS__IDLE);

  SMqClientVg empty = {};
  tqOffsetResetToLog(&empty.offsetInfo.beginOffset, 10);
  tqOffsetResetToLog(&empty.offsetInfo.endOffset, 11);
  atomic_store_32(&empty.vgStatus, TMQ_VG_STATUS__WAIT);
  tmqUpdateVgInfo(&empty, &reqOffset, &rspOffset, 9, 21, 0x1234, false, true);

  ASSERT_EQ(empty.offsetInfo.beginOffset.version, 10);
  ASSERT_EQ(empty.offsetInfo.endOffset.version, 12);
  ASSERT_EQ(atomic_load_32(&empty.vgStatus), TMQ_VG_STATUS__IDLE);
}

TEST(testCase, response_union_aliases_do_not_report_data_Test) {
  SMqDataRsp rawDataRsp = {};
  rawDataRsp.blockNum = 0;
  rawDataRsp.len = 31;
  ASSERT_EQ(tmqGetDataRspCreateTableNum(TMQ_MSG_TYPE__POLL_RAW_DATA_RSP, &rawDataRsp), 0);

  SMqDataRsp replayDataRsp = {};
  replayDataRsp.blockNum = 0;
  replayDataRsp.sleepTime = 1000;
  ASSERT_EQ(tmqGetDataRspCreateTableNum(TMQ_MSG_TYPE__POLL_DATA_RSP, &replayDataRsp), 0);

  SMqDataRsp metadataRsp = {};
  metadataRsp.blockNum = 0;
  metadataRsp.createTableNum = 1;
  ASSERT_EQ(tmqGetDataRspCreateTableNum(TMQ_MSG_TYPE__POLL_DATA_META_RSP, &metadataRsp), 1);
}

TEST(testCase, empty_rawdata_write_succeeds_Test) {
  std::array<uint8_t, 64> raw = {};
  SEncoder            encoder = {};
  tEncoderInit(&encoder, raw.data(), raw.size());
  ASSERT_EQ(tEncodeI8(&encoder, MQ_DATA_RSP_VERSION), 0);
  ASSERT_EQ(tEncodeI32(&encoder, 0), 0);

  STqOffsetVal reqOffset = {};
  STqOffsetVal rspOffset = {};
  tqOffsetResetToLog(&reqOffset, 10);
  tqOffsetResetToLog(&rspOffset, 11);
  ASSERT_EQ(tEncodeSTqOffsetVal(&encoder, &reqOffset), 0);
  ASSERT_EQ(tEncodeSTqOffsetVal(&encoder, &rspOffset), 0);
  ASSERT_EQ(tEncodeI32(&encoder, 0), 0);
  uint32_t rawLen = encoder.pos;
  tEncoderClear(&encoder);

  int64_t      fakeConnection = 0;
  tmq_raw_data emptyRaw = {};
  emptyRaw.raw = raw.data();
  emptyRaw.raw_len = rawLen;
  emptyRaw.raw_type = RES_TYPE__TMQ_RAWDATA;
  int32_t previousDebugFlag = uDebugFlag;
  uDebugFlag = DEBUG_FILE | DEBUG_TRACE | DEBUG_DEBUG | DEBUG_WARN | DEBUG_ERROR;
  int32_t code = tmq_write_raw((TAOS*)&fakeConnection, emptyRaw);
  uDebugFlag = previousDebugFlag;
  ASSERT_EQ(code, TSDB_CODE_SUCCESS);
}

TEST(testCase, create_topic_ctb_Test) {
  TAOS* pConn = taos_connect("localhost", "root", "taosdata", NULL, 0);
  ASSERT_NE(pConn, nullptr);

  TAOS_RES* pRes = taos_query(pConn, "use abc1");
  if (taos_errno(pRes) != 0) {
    printf("error in use db, reason:%s\n", taos_errstr(pRes));
  }

  TAOS_FIELD* pFields = taos_fetch_fields(pRes);
  ASSERT_TRUE(pFields == nullptr);

  int32_t numOfFields = taos_num_fields(pRes);
  ASSERT_EQ(numOfFields, 0);

  taos_free_result(pRes);

  // char* sql = "select * from tu";
  // pRes = tmq_create_topic(pConn, "test_ctb_topic_1", sql, strlen(sql));
  pRes = taos_query(pConn, "create test_ctb_topic_1 as select * from tu");
  taos_free_result(pRes);
  taos_close(pConn);
}

TEST(testCase, create_topic_stb_Test) {
  TAOS* pConn = taos_connect("localhost", "root", "taosdata", NULL, 0);
  ASSERT_NE(pConn, nullptr);

  TAOS_RES* pRes = taos_query(pConn, "use abc1");
  if (taos_errno(pRes) != 0) {
    printf("error in use db, reason:%s\n", taos_errstr(pRes));
  }
  // taos_free_result(pRes);

  TAOS_FIELD* pFields = taos_fetch_fields(pRes);
  ASSERT_TRUE(pFields == nullptr);

  int32_t numOfFields = taos_num_fields(pRes);
  ASSERT_EQ(numOfFields, 0);

  taos_free_result(pRes);

  // char* sql = "select * from st1";
  // pRes = tmq_create_topic(pConn, "test_stb_topic_1", sql, strlen(sql));
  pRes = taos_query(pConn, "create test_ctb_topic_1 as select * from st1");
  taos_free_result(pRes);
  taos_close(pConn);
}

#if 0
TEST(testCase, tmq_subscribe_ctb_Test) {
  TAOS* pConn = taos_connect("localhost", "root", "taosdata", NULL, 0);
  ASSERT_NE(pConn, NULL);

  TAOS_RES* pRes = taos_query(pConn, "use abc1");
  if (taos_errno(pRes) != 0) {
    printf("error in use db, reason:%s\n", taos_errstr(pRes));
  }
  taos_free_result(pRes);

  tmq_conf_t* conf = tmq_conf_new();
  tmq_conf_set(conf, "group.id", "tg1");
  tmq_t* tmq = tmq_consumer_new(pConn, conf, NULL, 0);

  tmq_list_t* topic_list = tmq_list_new();
  tmq_list_append(topic_list, "test_ctb_topic_1");
  tmq_subscribe(tmq, topic_list);

  while (1) {
    tmq_message_t* msg = tmq_consumer_poll(tmq, 1000);
    taos_free_result(msg);
    //printf("get msg\n");
    //if (msg == NULL) break;
  }
}

TEST(testCase, tmq_subscribe_stb_Test) {
  TAOS* pConn = taos_connect("localhost", "root", "taosdata", NULL, 0);
  ASSERT_NE(pConn, NULL);

  TAOS_RES* pRes = taos_query(pConn, "use abc1");
  if (taos_errno(pRes) != 0) {
    printf("error in use db, reason:%s\n", taos_errstr(pRes));
  }
  taos_free_result(pRes);

  tmq_conf_t* conf = tmq_conf_new();
  tmq_conf_set(conf, "group.id", "tg2");
  tmq_t* tmq = tmq_consumer_new(pConn, conf, NULL, 0);

  tmq_list_t* topic_list = tmq_list_new();
  tmq_list_append(topic_list, "test_stb_topic_1");
  tmq_subscribe(tmq, topic_list);
  
  int cnt = 1;
  while (1) {
    tmq_message_t* msg = tmq_consumer_poll(tmq, 1000);
    if (msg == NULL) continue;
    tmqShowMsg(msg);
    if (cnt++ % 10 == 0){
      tmq_commit(tmq, NULL, 0);
    }
    //tmq_commit(tmq, NULL, 0);
    taos_free_result(msg);
    //printf("get msg\n");
  }
}

TEST(testCase, tmq_consume_Test) {
}

TEST(testCase, tmq_commit_Test) {
}

#endif
