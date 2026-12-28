/*
 * Copyright (c) 2021 TAOS Data, Inc. <jhtao@taosdata.com>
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

#include <cstring>
#include <vector>

#include <gtest/gtest.h>

#include "tmsg.h"

TEST(td_msg_test, smq_commit_token_req_codec) {
  SMqCommitCursorReq input = {0};
  input.version = 1;
  input.consumerId = 0x1234;
  input.vgId = 7;
  input.epoch = 3;
  strcpy(input.group, "group_a");
  strcpy(input.topic, "1.test_db.topic_a");
  strcpy(input.subKey, "group_a.topic_a");
  input.offset.type = TMQ_OFFSET__SNAPSHOT_DATA;
  input.offset.uid = 99;
  input.offset.ts = 1700000000000LL;
  input.offset.primaryKey.type = TSDB_DATA_TYPE_VARCHAR;
  input.offset.primaryKey.nData = 10;
  input.offset.primaryKey.pData = (uint8_t*)taosMemoryMalloc(10);
  ASSERT_NE(nullptr, input.offset.primaryKey.pData);
  memcpy(input.offset.primaryKey.pData, "device-001", 10);

  int32_t size = 0;
  int32_t code = 0;
  tEncodeSize(tEncodeSMqCommitCursorReq, &input, size, code);
  ASSERT_EQ(0, code);
  ASSERT_GT(size, 0);

  std::vector<uint8_t> encoded(size);
  SEncoder encoder = {0};
  tEncoderInit(&encoder, encoded.data(), encoded.size());
  ASSERT_EQ(0, tEncodeSMqCommitCursorReq(&encoder, &input));
  tEncoderClear(&encoder);

  SDecoder decoder = {0};
  tDecoderInit(&decoder, encoded.data(), encoded.size());
  SMqCommitCursorReq decoded = {0};
  ASSERT_EQ(0, tDecodeSMqCommitCursorReq(&decoder, &decoded));
  tDecoderClear(&decoder);

  ASSERT_EQ(input.version, decoded.version);
  ASSERT_EQ(input.consumerId, decoded.consumerId);
  ASSERT_EQ(input.vgId, decoded.vgId);
  ASSERT_EQ(input.epoch, decoded.epoch);
  ASSERT_STREQ(input.group, decoded.group);
  ASSERT_STREQ(input.topic, decoded.topic);
  ASSERT_STREQ(input.subKey, decoded.subKey);
  ASSERT_EQ(input.offset.type, decoded.offset.type);
  ASSERT_EQ(input.offset.uid, decoded.offset.uid);
  ASSERT_EQ(input.offset.ts, decoded.offset.ts);
  ASSERT_EQ(input.offset.primaryKey.type, decoded.offset.primaryKey.type);
  ASSERT_EQ(input.offset.primaryKey.nData, decoded.offset.primaryKey.nData);
  ASSERT_EQ(0, memcmp(input.offset.primaryKey.pData,
                      decoded.offset.primaryKey.pData,
                      decoded.offset.primaryKey.nData));

  tDeleteSMqCommitCursorReq(&decoded);
  taosMemoryFree(input.offset.primaryKey.pData);
}

TEST(td_msg_test, smq_commit_cursor_req_rejects_legacy_offset_version) {
  std::vector<uint8_t> buf(256);
  SEncoder encoder = {0};
  tEncoderInit(&encoder, buf.data(), buf.size());
  ASSERT_EQ(0, tEncodeI32(&encoder, 1));
  ASSERT_EQ(0, tEncodeI64(&encoder, 0x1234));
  ASSERT_EQ(0, tEncodeI32(&encoder, 7));
  ASSERT_EQ(0, tEncodeI32(&encoder, 3));
  ASSERT_EQ(0, tEncodeCStr(&encoder, "group_a"));
  ASSERT_EQ(0, tEncodeCStr(&encoder, "topic_a"));
  ASSERT_EQ(0, tEncodeCStr(&encoder, "group_a:topic_a"));
  // Legacy offset encoding (offset version nibble 0) omits the primary key fields.
  ASSERT_EQ(0, tEncodeI8(&encoder, (int8_t)TMQ_OFFSET__SNAPSHOT_DATA));
  ASSERT_EQ(0, tEncodeI64(&encoder, 99));
  ASSERT_EQ(0, tEncodeI64(&encoder, 1700000000000LL));
  int32_t encodedLen = encoder.pos;
  tEncoderClear(&encoder);

  SDecoder decoder = {0};
  tDecoderInit(&decoder, buf.data(), encodedLen);
  SMqCommitCursorReq decoded = {0};
  EXPECT_EQ(TSDB_CODE_INVALID_MSG, tDecodeSMqCommitCursorReq(&decoder, &decoded));
  tDecoderClear(&decoder);
  tDeleteSMqCommitCursorReq(&decoded);
}

TEST(td_msg_test, smq_hb_req_snapshot_primary_key_ownership) {
  SMqHbReq req = {0};
  req.consumerId = 0x1234;
  req.epoch = 3;
  req.pollFlag = 1;
  req.topics = taosArrayInit(1, sizeof(TopicOffsetRows));
  ASSERT_NE(nullptr, req.topics);
  TopicOffsetRows *topic = (TopicOffsetRows *)taosArrayReserve(req.topics, 1);
  ASSERT_NE(nullptr, topic);
  strcpy(topic->topicName, "topic_a");
  topic->offsetRows = taosArrayInit(1, sizeof(OffsetRows));
  ASSERT_NE(nullptr, topic->offsetRows);
  OffsetRows *row = (OffsetRows *)taosArrayReserve(topic->offsetRows, 1);
  ASSERT_NE(nullptr, row);
  row->vgId = 1;
  row->rows = 3;
  row->ever = 7;
  row->offset.type = TMQ_OFFSET__SNAPSHOT_DATA;
  row->offset.uid = 99;
  row->offset.ts = 1700000000000LL;
  row->offset.primaryKey.type = TSDB_DATA_TYPE_VARCHAR;
  row->offset.primaryKey.nData = 10;
  row->offset.primaryKey.pData = (uint8_t *)taosMemoryMalloc(10);
  ASSERT_NE(nullptr, row->offset.primaryKey.pData);
  memcpy(row->offset.primaryKey.pData, "device-001", 10);

  int32_t size = tSerializeSMqHbReq(NULL, 0, &req);
  ASSERT_GT(size, 0);
  std::vector<uint8_t> encoded(size);
  ASSERT_EQ(size, tSerializeSMqHbReq(encoded.data(), encoded.size(), &req));

  SMqHbReq decoded = {0};
  ASSERT_EQ(0, tDeserializeSMqHbReq(encoded.data(), encoded.size(), &decoded));
  ASSERT_EQ(1, taosArrayGetSize(decoded.topics));
  TopicOffsetRows *decodedTopic = (TopicOffsetRows *)taosArrayGet(decoded.topics, 0);
  ASSERT_NE(nullptr, decodedTopic);
  ASSERT_EQ(1, taosArrayGetSize(decodedTopic->offsetRows));
  OffsetRows *decodedRow = (OffsetRows *)taosArrayGet(decodedTopic->offsetRows, 0);
  ASSERT_NE(nullptr, decodedRow);
  ASSERT_EQ(row->offset.primaryKey.nData, decodedRow->offset.primaryKey.nData);
  ASSERT_EQ(0, memcmp(row->offset.primaryKey.pData, decodedRow->offset.primaryKey.pData,
                      decodedRow->offset.primaryKey.nData));

  tDestroySMqHbReq(&req);
  ASSERT_EQ(0, memcmp("device-001", decodedRow->offset.primaryKey.pData, 10));
  tDestroySMqHbReq(&decoded);
}

TEST(td_msg_test, offset_rows_clone_is_deep_copy) {
  SArray *src = taosArrayInit(1, sizeof(OffsetRows));
  ASSERT_NE(nullptr, src);
  OffsetRows *srcRow = (OffsetRows *)taosArrayReserve(src, 1);
  ASSERT_NE(nullptr, srcRow);
  srcRow->vgId = 5;
  srcRow->rows = 9;
  srcRow->ever = 11;
  srcRow->offset.type = TMQ_OFFSET__SNAPSHOT_DATA;
  srcRow->offset.uid = 21;
  srcRow->offset.ts = 1700000001000LL;
  srcRow->offset.primaryKey.type = TSDB_DATA_TYPE_VARCHAR;
  srcRow->offset.primaryKey.nData = 10;
  srcRow->offset.primaryKey.pData = (uint8_t *)taosMemoryMalloc(10);
  ASSERT_NE(nullptr, srcRow->offset.primaryKey.pData);
  memcpy(srcRow->offset.primaryKey.pData, "device-002", 10);

  SArray *dst = nullptr;
  ASSERT_EQ(0, tCloneOffsetRows(src, &dst));
  ASSERT_NE(nullptr, dst);
  OffsetRows *dstRow = (OffsetRows *)taosArrayGet(dst, 0);
  ASSERT_NE(nullptr, dstRow);
  EXPECT_NE(srcRow->offset.primaryKey.pData, dstRow->offset.primaryKey.pData);
  EXPECT_EQ(srcRow->vgId, dstRow->vgId);
  EXPECT_EQ(srcRow->rows, dstRow->rows);
  EXPECT_EQ(srcRow->ever, dstRow->ever);
  EXPECT_EQ(srcRow->offset.uid, dstRow->offset.uid);
  EXPECT_EQ(srcRow->offset.ts, dstRow->offset.ts);
  EXPECT_EQ(0, memcmp(srcRow->offset.primaryKey.pData, dstRow->offset.primaryKey.pData, 10));

  tDestroyOffsetRows(src);
  EXPECT_EQ(0, memcmp("device-002", dstRow->offset.primaryKey.pData, 10));
  tDestroyOffsetRows(dst);
}
