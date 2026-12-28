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

#include <arpa/inet.h>
#include <gtest/gtest.h>
#include <limits.h>
#include <stub.h>
#include <sys/stat.h>
#include <unistd.h>
#include <algorithm>
#include <cstring>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <memory>
#include <sstream>
#include <string>
#include <unordered_map>
#include <vector>

#include "streamMsg.h"
#include "tcommon.h"
#include "systable.h"
#include "tconfig.h"
#include "tdatablock.h"
#include "tjson.h"
#include "tmsg.h"
#include "tsimplehash.h"

struct SExtColTypeMapping {
  char      extTypeName[64];
  SDataType tdType;
  int8_t    tsPrecision;
  char      colName[65];
};

/* Mirrors streamMsg.c: keep the test-side declaration in sync with plannodes.h. */
#define TMSG_STATIC_ASSERT(cond, name) typedef char name[(cond) ? 1 : -1]
TMSG_STATIC_ASSERT(offsetof(SExtColTypeMapping, tdType) == 64, extMappingTdTypeOffsetAssert);
TMSG_STATIC_ASSERT(offsetof(SExtColTypeMapping, tsPrecision) == 72, extMappingTsPrecOffsetAssert);
TMSG_STATIC_ASSERT(offsetof(SExtColTypeMapping, colName) == 73, extMappingColNameOffsetAssert);

extern "C" {
int32_t tEncodeSStreamReaderDeployMsg(SEncoder* pEncoder, const SStreamReaderDeployMsg* pMsg);
int32_t tDecodeSStreamReaderDeployMsg(SDecoder* pDecoder, SStreamReaderDeployMsg* pMsg);
void    tFreeSStreamReaderDeployMsg(SStreamReaderDeployMsg* pMsg);
}

#undef TD_MSG_NUMBER_
#undef TD_MSG_DICT_
#undef TD_MSG_INFO_
#define TD_MSG_TYPE_INFO_
#undef TD_MSG_RANGE_CODE_
#undef TD_MSG_SEG_CODE_
#include "tmsgdef.h"

#undef getline
#undef close

extern "C" {
int32_t tDecodeStreamTask(SDecoder* pDecoder, SStreamTask* pTask);
int32_t tEncodeSSTriggerRuntimeStatus(SEncoder* pEncoder, const SSTriggerRuntimeStatus* pStatus);
int32_t tDecodeSSTriggerRuntimeStatus(SDecoder* pDecoder, SSTriggerRuntimeStatus* pStatus);
void    tFreeSSTriggerRuntimeStatus(void* param);
}

TEST(td_msg_test, task_notify_para_set_update_round_trip) {
  STaskNotifyReq source = {0};
  source.sId = 1;
  source.queryId = 2;
  source.clientId = 3;
  source.taskId = 4;
  source.refId = 5;
  source.execId = 6;
  source.type = TASK_NOTIFY_PARA_SET_UPDATE;
  source.paraSetVersion = 7;
  source.pNewInputShards = taosArrayInit(1, sizeof(SQueryParaReq));
  source.pRetireParaIds = taosArrayInit(1, sizeof(int32_t));
  ASSERT_NE(nullptr, source.pNewInputShards);
  ASSERT_NE(nullptr, source.pRetireParaIds);

  SQueryParaReq input = {.paraId = 8, .inputShardId = 9};
  input.range.type = PARA_EXEC_TABLE;
  input.range.tableListVersion = 1;
  input.range.range.ordinal.begin = 2;
  input.range.range.ordinal.end = 5;
  ASSERT_EQ(TSDB_CODE_SUCCESS, tBuildQueryParaReqChecksum(&input));
  int32_t retiredParaId = 10;
  ASSERT_NE(nullptr, taosArrayPush(source.pNewInputShards, &input));
  ASSERT_NE(nullptr, taosArrayPush(source.pRetireParaIds, &retiredParaId));

  int32_t size = tSerializeSTaskNotifyReq(nullptr, 0, &source);
  ASSERT_GT(size, 0);
  std::vector<uint8_t> buf(size);
  ASSERT_EQ(size, tSerializeSTaskNotifyReq(buf.data(), size, &source));

  STaskNotifyReq decoded = {0};
  ASSERT_EQ(TSDB_CODE_SUCCESS, tDeserializeSTaskNotifyReq(buf.data(), size, &decoded));
  ASSERT_EQ(TASK_NOTIFY_PARA_SET_UPDATE, decoded.type);
  ASSERT_EQ(7U, decoded.paraSetVersion);
  ASSERT_EQ(1, taosArrayGetSize(decoded.pNewInputShards));
  ASSERT_EQ(1, taosArrayGetSize(decoded.pRetireParaIds));
  const auto* decodedInput = static_cast<const SQueryParaReq*>(taosArrayGet(decoded.pNewInputShards, 0));
  ASSERT_NE(nullptr, decodedInput);
  EXPECT_EQ(8, decodedInput->paraId);
  EXPECT_EQ(2, decodedInput->range.range.ordinal.begin);
  EXPECT_EQ(5, decodedInput->range.range.ordinal.end);
  EXPECT_EQ(input.rangeChecksum, decodedInput->rangeChecksum);
  EXPECT_EQ(10, *static_cast<const int32_t*>(taosArrayGet(decoded.pRetireParaIds, 0)));

  tFreeSTaskNotifyReq(&decoded);
  tFreeSTaskNotifyReq(&source);
}

TEST(td_msg_test, task_notify_para_set_update_rejects_tampered_range_checksum) {
  STaskNotifyReq source = {0};
  source.type = TASK_NOTIFY_PARA_SET_UPDATE;
  source.paraSetVersion = 1;
  source.pNewInputShards = taosArrayInit(1, sizeof(SQueryParaReq));
  source.pRetireParaIds = taosArrayInit(1, sizeof(int32_t));
  ASSERT_NE(nullptr, source.pNewInputShards);
  ASSERT_NE(nullptr, source.pRetireParaIds);

  SQueryParaReq input = {.paraId = 1, .inputShardId = 2};
  input.range.type = PARA_EXEC_TABLE;
  input.range.tableListVersion = 3;
  input.range.range.ordinal.begin = 4;
  input.range.range.ordinal.end = 6;
  ASSERT_EQ(TSDB_CODE_SUCCESS, tBuildQueryParaReqChecksum(&input));
  ASSERT_EQ(TSDB_CODE_SUCCESS, tValidateQueryParaReqChecksum(&input));

  ++input.range.range.ordinal.end;
  EXPECT_EQ(TSDB_CODE_INVALID_MSG, tValidateQueryParaReqChecksum(&input));
  ASSERT_NE(nullptr, taosArrayPush(source.pNewInputShards, &input));
  EXPECT_EQ(TSDB_CODE_INVALID_MSG, tSerializeSTaskNotifyReq(nullptr, 0, &source));

  tFreeSTaskNotifyReq(&source);
}

TEST(td_msg_test, query_table_response_round_trip_parallel_output_shards) {
  SQueryTableRsp source = {0};
  source.code = TSDB_CODE_SUCCESS;
  source.affectedRows = 7;
  source.paraOutputShardsCapable = true;
  source.hasOutputShards = true;
  source.outputShardVersion = 1;
  source.pOutputShards = taosArrayInit(1, sizeof(SOutputShardInfo));
  ASSERT_NE(source.pOutputShards, nullptr);

  SOutputShardInfo shard = {0};
  shard.outputShardId = 3;
  shard.routeId = 8;
  shard.routeVersion = 2;
  shard.sourceRange.type = PARA_EXEC_TABLE;
  shard.sourceRange.tableListVersion = 5;
  shard.sourceRange.range.ordinal.begin = 2;
  shard.sourceRange.range.ordinal.end = 6;
  ASSERT_NE(taosArrayPush(source.pOutputShards, &shard), nullptr);

  int32_t size = tSerializeSQueryTableRsp(nullptr, 0, &source);
  ASSERT_GT(size, 0);
  std::vector<uint8_t> buf(size);
  ASSERT_EQ(size, tSerializeSQueryTableRsp(buf.data(), size, &source));

  SQueryTableRsp decoded = {0};
  ASSERT_EQ(TSDB_CODE_SUCCESS, tDeserializeSQueryTableRsp(buf.data(), size, &decoded));
  ASSERT_TRUE(decoded.paraOutputShardsCapable);
  ASSERT_TRUE(decoded.hasOutputShards);
  ASSERT_EQ(1U, decoded.outputShardVersion);
  ASSERT_EQ(1, taosArrayGetSize(decoded.pOutputShards));
  SOutputShardInfo* decodedShard = static_cast<SOutputShardInfo*>(taosArrayGet(decoded.pOutputShards, 0));
  ASSERT_NE(decodedShard, nullptr);
  ASSERT_EQ(3, decodedShard->outputShardId);
  ASSERT_EQ(PARA_EXEC_TABLE, decodedShard->sourceRange.type);
  ASSERT_EQ(2, decodedShard->sourceRange.range.ordinal.begin);
  ASSERT_EQ(6, decodedShard->sourceRange.range.ordinal.end);
  tFreeSQueryTableRsp(&decoded);
  tFreeSQueryTableRsp(&source);
}

TEST(td_msg_test, query_table_response_rejects_overflowing_exchange_shard_range) {
  SQueryTableRsp source = {0};
  source.code = TSDB_CODE_SUCCESS;
  source.paraOutputShardsCapable = true;
  source.hasOutputShards = true;
  source.outputShardVersion = 1;
  source.pOutputShards = taosArrayInit(1, sizeof(SOutputShardInfo));
  ASSERT_NE(source.pOutputShards, nullptr);

  SOutputShardInfo shard = {0};
  shard.outputShardId = 0;
  shard.routeId = 1;
  shard.routeVersion = 1;
  shard.sourceRange.type = PARA_EXEC_EXCHANGE;
  shard.sourceRange.range.ordinal.begin = INT32_MAX;
  shard.sourceRange.range.ordinal.end = INT32_MIN;
  ASSERT_NE(taosArrayPush(source.pOutputShards, &shard), nullptr);

  EXPECT_EQ(TSDB_CODE_INVALID_MSG, tSerializeSQueryTableRsp(nullptr, 0, &source));
  tFreeSQueryTableRsp(&source);
}

TEST(td_msg_test, explain_response_round_trip_with_empty_parallel_input_range) {
  SExplainRsp source = {0};
  SExplainParaExecInfo info = {.taskId = 1, .paraId = 0, .paraGeneration = 1, .operatorOrdinal = 0};
  source.numOfParaExecInfo = 1;
  source.paraExecInfo = &info;

  const int32_t size = tSerializeSExplainRsp(nullptr, 0, &source);
  ASSERT_GT(size, 0);
  std::vector<uint8_t> buf(size);
  ASSERT_EQ(size, tSerializeSExplainRsp(buf.data(), size, &source));

  SExplainRsp decoded = {0};
  ASSERT_EQ(TSDB_CODE_SUCCESS, tDeserializeSExplainRsp(buf.data(), size, &decoded));
  ASSERT_EQ(1, decoded.numOfParaExecInfo);
  ASSERT_EQ(PARA_EXEC_NONE, decoded.paraExecInfo[0].inputRange.type);
  ASSERT_EQ(0U, decoded.paraExecInfo[0].inputRange.tableListVersion);
  tFreeSExplainRsp(&decoded);
}

TEST(td_msg_test, fetch_request_round_trip_parallel_output_shard_frame) {
  SResFetchReq source = {0};
  source.sId = 1;
  source.queryId = 2;
  source.taskId = 3;
  source.outputShardId = 4;
  source.outputShardVersion = 5;
  int32_t size = tSerializeSResFetchReq(nullptr, 0, &source, false, false);
  ASSERT_GT(size, 0);
  std::vector<uint8_t> buf(size);
  ASSERT_EQ(size, tSerializeSResFetchReq(buf.data(), size, &source, false, false));
  SResFetchReq decoded = {0};
  ASSERT_EQ(TSDB_CODE_SUCCESS, tDeserializeSResFetchReq(buf.data(), size, &decoded));
  ASSERT_EQ(4, decoded.outputShardId);
  ASSERT_EQ(5U, decoded.outputShardVersion);
  tDestroySResFetchReq(&decoded);
}

TEST(td_msg_test, fetch_request_rejects_null_and_short_payloads) {
  SResFetchReq request = {0};
  EXPECT_EQ(TSDB_CODE_INVALID_MSG, tDeserializeSResFetchReq(nullptr, 0, &request));

  std::vector<uint8_t> shortBuffer(sizeof(SMsgHead) - 1, 0);
  EXPECT_EQ(TSDB_CODE_INVALID_MSG,
            tDeserializeSResFetchReq(shortBuffer.data(), static_cast<int32_t>(shortBuffer.size()), &request));
  EXPECT_EQ(nullptr, request.pOpParam);
  EXPECT_EQ(nullptr, request.pStRtFuncInfo);
}

static int32_t appendFetchTailFrame(std::vector<uint8_t>* pBuffer, int32_t messageLen, uint32_t magic,
                                    uint16_t version, uint16_t flags, bool writeShardPayload) {
  if (nullptr == pBuffer || messageLen < static_cast<int32_t>(sizeof(SMsgHead))) {
    return TSDB_CODE_INVALID_PARA;
  }
  pBuffer->resize(messageLen + 64);
  SEncoder encoder = {0};
  tEncoderInit(&encoder, pBuffer->data() + messageLen,
               static_cast<int32_t>(pBuffer->size()) - messageLen);
  int32_t code = tStartEncodeStreamTailFrame(&encoder, magic, version, flags);
  if (TSDB_CODE_SUCCESS == code && writeShardPayload) {
    code = tEncodeI32(&encoder, 9);
  }
  if (TSDB_CODE_SUCCESS == code && writeShardPayload) {
    code = tEncodeU64(&encoder, 1);
  }
  if (TSDB_CODE_SUCCESS == code) {
    tEndEncodeStreamTailFrame(&encoder);
  }
  const int32_t frameLen = encoder.pos;
  tEncoderClear(&encoder);
  if (TSDB_CODE_SUCCESS != code) {
    return code;
  }
  pBuffer->resize(messageLen + frameLen);
  int32_t rootPayloadLen = 0;
  std::memcpy(&rootPayloadLen, pBuffer->data() + sizeof(SMsgHead), sizeof(rootPayloadLen));
  if (rootPayloadLen < 0 || rootPayloadLen != messageLen - static_cast<int32_t>(sizeof(SMsgHead)) -
                                                  static_cast<int32_t>(sizeof(rootPayloadLen))) {
    return TSDB_CODE_INVALID_MSG;
  }
  rootPayloadLen += frameLen;
  std::memcpy(pBuffer->data() + sizeof(SMsgHead), &rootPayloadLen, sizeof(rootPayloadLen));
  reinterpret_cast<SMsgHead*>(pBuffer->data())->contLen = htonl(messageLen + frameLen);
  return messageLen + frameLen;
}

TEST(td_msg_test, fetch_request_accepts_legacy_and_unknown_tail_frames) {
  SResFetchReq source = {.sId = 1, .queryId = 2, .taskId = 3};
  const int32_t messageLen = tSerializeSResFetchReq(nullptr, 0, &source, false, false);
  ASSERT_GT(messageLen, 0);
  std::vector<uint8_t> legacy(messageLen);
  ASSERT_EQ(messageLen, tSerializeSResFetchReq(legacy.data(), messageLen, &source, false, false));

  SResFetchReq decoded = {.outputShardId = 23, .outputShardVersion = 42};
  ASSERT_EQ(TSDB_CODE_SUCCESS, tDeserializeSResFetchReq(legacy.data(), messageLen, &decoded));
  EXPECT_EQ(0, decoded.outputShardId);
  EXPECT_EQ(0U, decoded.outputShardVersion);
  tDestroySResFetchReq(&decoded);

  const int32_t extendedLen = appendFetchTailFrame(&legacy, messageLen, UINT32_C(0x7fffffff), 1, 0, false);
  ASSERT_GT(extendedLen, messageLen);
  ASSERT_EQ(TSDB_CODE_SUCCESS, tDeserializeSResFetchReq(legacy.data(), extendedLen, &decoded));
  EXPECT_EQ(0, decoded.outputShardId);
  EXPECT_EQ(0U, decoded.outputShardVersion);
  tDestroySResFetchReq(&decoded);
}

TEST(td_msg_test, fetch_request_accepts_exchange_id_without_shard_version) {
  SResFetchReq source = {.sId = 1, .queryId = 2, .taskId = 3, .outputShardId = 4, .exchangeId = 9};
  const int32_t messageLen = tSerializeSResFetchReq(nullptr, 0, &source, false, false);
  ASSERT_GT(messageLen, 0);
  std::vector<uint8_t> buffer(messageLen);
  ASSERT_EQ(messageLen, tSerializeSResFetchReq(buffer.data(), messageLen, &source, false, false));

  SResFetchReq decoded = {0};
  ASSERT_EQ(TSDB_CODE_SUCCESS, tDeserializeSResFetchReq(buffer.data(), messageLen, &decoded));
  EXPECT_EQ(4, decoded.outputShardId);
  EXPECT_EQ(9U, decoded.exchangeId);
  EXPECT_EQ(0U, decoded.outputShardVersion);
  tDestroySResFetchReq(&decoded);
}

TEST(td_msg_test, fetch_request_rejects_invalid_parallel_tail_frames) {
  SResFetchReq source = {.sId = 1, .queryId = 2, .taskId = 3, .outputShardId = 4, .outputShardVersion = 5};
  const int32_t messageLen = tSerializeSResFetchReq(nullptr, 0, &source, false, false);
  ASSERT_GT(messageLen, 0);
  std::vector<uint8_t> duplicate(messageLen);
  ASSERT_EQ(messageLen, tSerializeSResFetchReq(duplicate.data(), messageLen, &source, false, false));
  const int32_t duplicateLen = appendFetchTailFrame(&duplicate, messageLen, PARA_FETCH_SHARD_FRAME_MAGIC,
                                                     PARA_FETCH_SHARD_FRAME_VERSION, 0, true);
  ASSERT_GT(duplicateLen, messageLen);
  SResFetchReq decoded = {0};
  EXPECT_EQ(TSDB_CODE_INVALID_MSG, tDeserializeSResFetchReq(duplicate.data(), duplicateLen, &decoded));
  EXPECT_EQ(nullptr, decoded.pOpParam);

  source.outputShardId = 0;
  source.outputShardVersion = 0;
  const int32_t legacyLen = tSerializeSResFetchReq(nullptr, 0, &source, false, false);
  ASSERT_GT(legacyLen, 0);
  std::vector<uint8_t> invalidVersion(legacyLen);
  ASSERT_EQ(legacyLen, tSerializeSResFetchReq(invalidVersion.data(), legacyLen, &source, false, false));
  const int32_t invalidVersionLen =
      appendFetchTailFrame(&invalidVersion, legacyLen, PARA_FETCH_SHARD_FRAME_MAGIC, PARA_FETCH_SHARD_FRAME_VERSION + 1, 0, true);
  ASSERT_GT(invalidVersionLen, legacyLen);
  EXPECT_EQ(TSDB_CODE_INVALID_MSG, tDeserializeSResFetchReq(invalidVersion.data(), invalidVersionLen, &decoded));

  std::vector<uint8_t> malformed(legacyLen);
  ASSERT_EQ(legacyLen, tSerializeSResFetchReq(malformed.data(), legacyLen, &source, false, false));
  const int32_t malformedLen = appendFetchTailFrame(&malformed, legacyLen, PARA_FETCH_SHARD_FRAME_MAGIC,
                                                     PARA_FETCH_SHARD_FRAME_VERSION, 0, false);
  ASSERT_GT(malformedLen, legacyLen);
  EXPECT_NE(TSDB_CODE_SUCCESS, tDeserializeSResFetchReq(malformed.data(), malformedLen, &decoded));
  EXPECT_EQ(nullptr, decoded.pOpParam);
}

TEST(td_msg_test, fetch_request_rejects_invalid_parallel_shard_before_serialization) {
  SResFetchReq request = {.sId = 1, .queryId = 2, .taskId = 3, .outputShardId = -1, .outputShardVersion = 1};
  EXPECT_EQ(TSDB_CODE_INVALID_MSG, tSerializeSResFetchReq(nullptr, 0, &request, false, false));

  // A shard id alone selects a shard: exchange sources carry no version, so version 0 is valid.
  request.outputShardId = 1;
  request.outputShardVersion = 0;
  EXPECT_GT(tSerializeSResFetchReq(nullptr, 0, &request, false, false), 0);
}

TEST(td_msg_test, fetch_request_rejects_invalid_operator_param_count) {
  SResFetchReq source = {.sId = 1, .queryId = 2, .taskId = 3};
  const int32_t messageLen = tSerializeSResFetchReq(nullptr, 0, &source, false, false);
  ASSERT_GT(messageLen, 0);
  std::vector<uint8_t> message(messageLen);
  ASSERT_EQ(messageLen, tSerializeSResFetchReq(message.data(), messageLen, &source, false, false));

  // tEncodeI32 stores its fixed-width payload in host byte order.
  const int32_t invalidParamNum = -1;
  const size_t paramNumOffset = sizeof(SMsgHead) + sizeof(int32_t) + sizeof(uint64_t) * 5 + sizeof(int32_t);
  ASSERT_LE(paramNumOffset + sizeof(invalidParamNum), message.size());
  std::memcpy(message.data() + paramNumOffset, &invalidParamNum, sizeof(invalidParamNum));

  SResFetchReq decoded = {0};
  EXPECT_EQ(TSDB_CODE_INVALID_MSG, tDeserializeSResFetchReq(message.data(), messageLen, &decoded));
  EXPECT_EQ(nullptr, decoded.pOpParam);
  EXPECT_EQ(nullptr, decoded.pStRtFuncInfo);
}

TEST(td_msg_test, query_table_response_rejects_invalid_parallel_output_shards) {
  SQueryTableRsp source = {0};
  SOutputShardInfo shard = {0};
  source.paraOutputShardsCapable = true;
  source.hasOutputShards = true;
  source.outputShardVersion = 1;
  source.pOutputShards = taosArrayInit(2, sizeof(SOutputShardInfo));
  ASSERT_NE(nullptr, source.pOutputShards);

  shard.outputShardId = 1;
  shard.routeVersion = 1;
  shard.sourceRange.type = PARA_EXEC_TABLE;
  shard.sourceRange.tableListVersion = 1;
  shard.sourceRange.range.ordinal.begin = 0;
  shard.sourceRange.range.ordinal.end = 1;
  ASSERT_NE(nullptr, taosArrayPush(source.pOutputShards, &shard));
  ASSERT_NE(nullptr, taosArrayPush(source.pOutputShards, &shard));
  EXPECT_LT(tSerializeSQueryTableRsp(nullptr, 0, &source), 0);

  taosArrayPopTailBatch(source.pOutputShards, 1);
  shard.sourceRange.range.ordinal.begin = 1;
  shard.sourceRange.range.ordinal.end = 0;
  taosArraySet(source.pOutputShards, 0, &shard);
  EXPECT_LT(tSerializeSQueryTableRsp(nullptr, 0, &source), 0);
  tFreeSQueryTableRsp(&source);
}

TEST(td_msg_test, query_table_response_rejects_unnegotiated_parallel_output_shards) {
  SQueryTableRsp source = {0};
  SOutputShardInfo shard = {0};
  source.hasOutputShards = true;
  source.outputShardVersion = 1;
  source.pOutputShards = taosArrayInit(1, sizeof(SOutputShardInfo));
  ASSERT_NE(nullptr, source.pOutputShards);

  shard.outputShardId = 1;
  shard.routeVersion = 1;
  shard.sourceRange.type = PARA_EXEC_TABLE;
  shard.sourceRange.tableListVersion = 1;
  shard.sourceRange.range.ordinal.begin = 0;
  shard.sourceRange.range.ordinal.end = 1;
  ASSERT_NE(nullptr, taosArrayPush(source.pOutputShards, &shard));

  EXPECT_LT(tSerializeSQueryTableRsp(nullptr, 0, &source), 0);
  tFreeSQueryTableRsp(&source);
}

TEST(td_msg_test, query_table_response_frees_partial_parallel_output_shards) {
  SQueryTableRsp source = {0};
  SOutputShardInfo shard = {0};
  source.paraOutputShardsCapable = true;
  source.hasOutputShards = true;
  source.outputShardVersion = 1;
  source.pOutputShards = taosArrayInit(1, sizeof(SOutputShardInfo));
  ASSERT_NE(nullptr, source.pOutputShards);

  shard.outputShardId = 1;
  shard.routeVersion = 1;
  shard.sourceRange.type = PARA_EXEC_TABLE;
  shard.sourceRange.tableListVersion = 1;
  shard.sourceRange.range.ordinal.begin = 0;
  shard.sourceRange.range.ordinal.end = 1;
  ASSERT_NE(nullptr, taosArrayPush(source.pOutputShards, &shard));

  const int32_t size = tSerializeSQueryTableRsp(nullptr, 0, &source);
  ASSERT_GT(size, 1);
  std::vector<uint8_t> buf(size);
  ASSERT_EQ(size, tSerializeSQueryTableRsp(buf.data(), size, &source));

  SQueryTableRsp decoded = {0};
  EXPECT_NE(TSDB_CODE_SUCCESS, tDeserializeSQueryTableRsp(buf.data(), size - 1, &decoded));
  EXPECT_EQ(nullptr, decoded.pOutputShards);
  EXPECT_EQ(nullptr, decoded.tbVerInfo);
  tFreeSQueryTableRsp(&source);
}

TEST(td_msg_test, subquery_message_round_trip_parallel_output_shard_capability) {
  SSubQueryMsg source = {0};
  char         plan[] = "{}";
  source.header.vgId = 1;
  source.sId = 2;
  source.queryId = 3;
  source.clientId = 4;
  source.taskId = 5;
  source.refId = 6;
  source.execId = 7;
  source.msgLen = sizeof(plan) - 1;
  source.msg = plan;
  source.paraOutputShardsCapable = true;
  source.paraPreprocessEnabled = true;

  const int32_t size = tSerializeSSubQueryMsg(nullptr, 0, &source);
  ASSERT_GT(size, 0);
  std::vector<uint8_t> buf(size);
  ASSERT_EQ(size, tSerializeSSubQueryMsg(buf.data(), size, &source));

  SSubQueryMsg decoded = {0};
  ASSERT_EQ(TSDB_CODE_SUCCESS, tDeserializeSSubQueryMsg(buf.data(), size, &decoded));
  EXPECT_TRUE(decoded.paraOutputShardsCapable);
  EXPECT_TRUE(decoded.paraPreprocessEnabled);
  EXPECT_EQ(3U, decoded.queryId);
  EXPECT_EQ(sizeof(plan) - 1, decoded.msgLen);
  tFreeSSubQueryMsg(&decoded);
}

TEST(td_msg_test, subquery_message_parallel_preprocess_defaults_to_false) {
  SSubQueryMsg source = {0};
  char         plan[] = "{}";
  source.header.vgId = 1;
  source.msgLen = sizeof(plan) - 1;
  source.msg = plan;

  const int32_t size = tSerializeSSubQueryMsg(nullptr, 0, &source);
  ASSERT_GT(size, 0);
  std::vector<uint8_t> buf(size);
  ASSERT_EQ(size, tSerializeSSubQueryMsg(buf.data(), size, &source));

  SSubQueryMsg decoded = {0};
  ASSERT_EQ(TSDB_CODE_SUCCESS, tDeserializeSSubQueryMsg(buf.data(), size, &decoded));
  EXPECT_FALSE(decoded.paraPreprocessEnabled);
  tFreeSSubQueryMsg(&decoded);
}

TEST(td_msg_test, subquery_message_capability_tail_preserves_legacy_follower_read_encoding) {
  const bool flagCombinations[][2] = {{false, false}, {true, false}, {false, true}, {true, true}};
  int32_t    baseSizes[2] = {0, 0};

  for (int outputShard = 0; outputShard < 2; ++outputShard) {
    for (const auto& flags : flagCombinations) {
      SSubQueryMsg source = {0};
      char         plan[] = "{}";
      source.header.vgId = 1;
      source.msgLen = sizeof(plan) - 1;
      source.msg = plan;
      source.paraOutputShardsCapable = outputShard != 0;
      source.allowFollowerRead = flags[0];
      source.paraPreprocessEnabled = flags[1];

      const int32_t size = tSerializeSSubQueryMsg(nullptr, 0, &source);
      ASSERT_GT(size, 0);
      std::vector<uint8_t> buf(size);
      ASSERT_EQ(size, tSerializeSSubQueryMsg(buf.data(), size, &source));

      if (flags[0] == false && flags[1] == false) {
        baseSizes[outputShard] = size;
      } else {
        const int32_t expectedDelta = flags[1] ? 2 : 1;
        EXPECT_EQ(size - baseSizes[outputShard], expectedDelta);
      }

      SSubQueryMsg decoded = {0};
      ASSERT_EQ(TSDB_CODE_SUCCESS, tDeserializeSSubQueryMsg(buf.data(), size, &decoded));
      EXPECT_EQ(decoded.allowFollowerRead, flags[0]);
      EXPECT_EQ(decoded.paraPreprocessEnabled, flags[1]);
      EXPECT_EQ(decoded.paraOutputShardsCapable, outputShard != 0);
      tFreeSSubQueryMsg(&decoded);
    }
  }
}

TEST(td_msg_test, subquery_message_old_format_defaults_parallel_preprocess_to_false) {
  SSubQueryMsg source = {0};
  char         plan[] = "{}";
  source.header.vgId = 1;
  source.msgLen = sizeof(plan) - 1;
  source.msg = plan;
  source.paraOutputShardsCapable = true;
  source.paraPreprocessEnabled = true;

  const int32_t size = tSerializeSSubQueryMsg(nullptr, 0, &source);
  ASSERT_GT(size, static_cast<int32_t>(sizeof(SMsgHead) + sizeof(int32_t) + sizeof(bool)));
  std::vector<uint8_t> buf(size);
  ASSERT_EQ(size, tSerializeSSubQueryMsg(buf.data(), size, &source));

  int32_t frameLen = 0;
  memcpy(&frameLen, buf.data() + sizeof(SMsgHead), sizeof(frameLen));
  ASSERT_GT(frameLen, 0);
  --frameLen;
  memcpy(buf.data() + sizeof(SMsgHead), &frameLen, sizeof(frameLen));
  auto* header = reinterpret_cast<SMsgHead*>(buf.data());
  header->contLen = htonl(size - 1);

  SSubQueryMsg decoded = {0};
  ASSERT_EQ(TSDB_CODE_SUCCESS, tDeserializeSSubQueryMsg(buf.data(), size - 1, &decoded));
  EXPECT_TRUE(decoded.paraOutputShardsCapable);
  EXPECT_FALSE(decoded.paraPreprocessEnabled);
  tFreeSSubQueryMsg(&decoded);
}

TEST(td_msg_test, explain_response_round_trip_parallel_input_ranges) {
  SExplainParaExecInfo sourceInfo = {0};
  STableScanAnalyzeInfo scanInfo = {0};
  sourceInfo.taskId = 9;
  sourceInfo.paraId = 2;
  sourceInfo.paraGeneration = 3;
  sourceInfo.operatorOrdinal = 4;
  sourceInfo.operatorType = 1024;
  sourceInfo.inputShardId = 5;
  sourceInfo.inputRange.type = PARA_EXEC_TABLE;
  sourceInfo.inputRange.tableListVersion = 6;
  sourceInfo.inputRange.range.ordinal.begin = 7;
  sourceInfo.inputRange.range.ordinal.end = 8;
  sourceInfo.execInfo.numOfRows = 11;
  sourceInfo.execInfo.vgId = 12;
  scanInfo.totalBlocks = 13;
  scanInfo.fileLoadBlocks = 14;
  scanInfo.memLoadBlocks = 15;
  scanInfo.checkRows = 16;
  sourceInfo.execInfo.verboseLen = sizeof(scanInfo);
  sourceInfo.execInfo.verboseInfo = &scanInfo;

  SExplainRsp source = {.numOfParaExecInfo = 1, .paraExecInfo = &sourceInfo};
  int32_t size = tSerializeSExplainRsp(nullptr, 0, &source);
  ASSERT_GT(size, 0);
  std::vector<uint8_t> buf(size);
  ASSERT_EQ(size, tSerializeSExplainRsp(buf.data(), size, &source));

  SExplainRsp decoded = {0};
  ASSERT_EQ(TSDB_CODE_SUCCESS, tDeserializeSExplainRsp(buf.data(), size, &decoded));
  ASSERT_EQ(1, decoded.numOfParaExecInfo);
  ASSERT_NE(nullptr, decoded.paraExecInfo);
  EXPECT_EQ(9U, decoded.paraExecInfo[0].taskId);
  EXPECT_EQ(2, decoded.paraExecInfo[0].paraId);
  EXPECT_EQ(1024, decoded.paraExecInfo[0].operatorType);
  EXPECT_EQ(5, decoded.paraExecInfo[0].inputShardId);
  EXPECT_EQ(PARA_EXEC_TABLE, decoded.paraExecInfo[0].inputRange.type);
  EXPECT_EQ(6U, decoded.paraExecInfo[0].inputRange.tableListVersion);
  EXPECT_EQ(7, decoded.paraExecInfo[0].inputRange.range.ordinal.begin);
  EXPECT_EQ(8, decoded.paraExecInfo[0].inputRange.range.ordinal.end);
  EXPECT_EQ(11U, decoded.paraExecInfo[0].execInfo.numOfRows);
  ASSERT_EQ(sizeof(STableScanAnalyzeInfo), decoded.paraExecInfo[0].execInfo.verboseLen);
  ASSERT_NE(nullptr, decoded.paraExecInfo[0].execInfo.verboseInfo);
  const auto* decodedScan = static_cast<const STableScanAnalyzeInfo*>(decoded.paraExecInfo[0].execInfo.verboseInfo);
  EXPECT_EQ(13, decodedScan->totalBlocks);
  EXPECT_EQ(14, decodedScan->fileLoadBlocks);
  EXPECT_EQ(15, decodedScan->memLoadBlocks);
  EXPECT_EQ(16U, decodedScan->checkRows);
  tFreeSExplainRsp(&decoded);
}

using namespace std;

enum class ParseStatus {
  Success,
  FileNotExist,
  FileNotOpen,
  ResponseWithoutRequest,
  RequestWithoutResponse
};

typedef struct {
  string name;
  string rspName;
  int32_t type;
  int32_t rspType;
} STestMsgTypeInfo;

string getExecutableDirectory() {
  char result[PATH_MAX];
  ssize_t count = readlink("/proc/self/exe", result, PATH_MAX);
  if (count != -1) {
    result[count] = '\0';
    string path(result);
    size_t pos = path.rfind('/');
    if (pos != string::npos) {
      path.erase(pos + 1);
    }
    return path;
  } else {
    throw std::runtime_error("Failed to get the executable's directory");
  }
}


// parses key-value pairs from strings
pair<string, int32_t> parseKeyValuePair(const string &line, char delim = '=') {
  size_t pos = line.find(delim);
  if (pos == string::npos)
    return make_pair("", 0);

  string key = line.substr(0, pos);

  // remove leading spaces
  size_t firstNotSpace = key.find_first_not_of(" ");
  if (firstNotSpace != string::npos) {
    key = key.substr(firstNotSpace);
  } else {
    key.clear();
  }

  // remove ending spaces
  size_t lastNotSpace = key.find_last_not_of(" ");
  if (lastNotSpace != string::npos) {
    key = key.substr(0, lastNotSpace + 1);
  }

  if (key.front() == '"' && key.back() == '"')
    key = key.substr(1, key.size() - 2);
  
  if (key.front() == '\'' && key.back() == '\'')
    key = key.substr(1, key.size() - 2);

  string valStr = line.substr(pos + 1);
  int32_t val = stoi(valStr);
  return make_pair(key, val);
}

// read the configuration file and parse it into the STestMsgTypeInfo array
ParseStatus readConfig(const string& filePath, vector<STestMsgTypeInfo>& msgTypes) {
  ifstream file(filePath);
  if (!file.is_open()) {
    if (file.fail() && errno == ENOENT) {
      cerr << "Error: The file does not exist, file: " << filePath << endl;
      return ParseStatus::FileNotExist;
    } else {
      cerr << "Error: Could not open the file, file: " << filePath << endl;
      return ParseStatus::FileNotOpen;
    }
  }

  auto endsWith = [](const string& str, const string& suffix) {
    if (str.length() < suffix.length()) {
      return false;
    }
    return equal(str.end() - suffix.length(), str.end(), suffix.begin());
  };


  bool evenLine = true;
  string line;
  string suffix("_RSP");
  pair<string, int32_t> reqKwInfo;
  while (std::getline(file, line)) {
    char delim = '#';
    if (line.find('=') != string::npos) {
      delim = '=';
    } else if (line.find(':') != string::npos) {
      delim = ':';
    } else if (line.find('{') != string::npos || line.find('}') != string::npos) {
      // TODO: parse json format
      continue; 
    } else {
      continue;
    }

    auto curKwInfo = parseKeyValuePair(line, delim);
    evenLine = ! evenLine;

    // check message type
    if (evenLine == false) {                                              // req msg
      reqKwInfo = curKwInfo;
    } else {                                                              // rsp msg
      if (reqKwInfo.first.empty()) {
        cerr << "Error: Found a response message without a matching request, rsp: " << curKwInfo.first << endl;
        return ParseStatus::ResponseWithoutRequest;
      } else if (!endsWith(curKwInfo.first, suffix)) {
        cerr << "Error: A request message was not followed by a matching response, req: " << reqKwInfo.first << endl;
        return ParseStatus::RequestWithoutResponse;
      } else {
        STestMsgTypeInfo msgInfo;
        msgInfo.name      = reqKwInfo.first;
        msgInfo.rspName   = curKwInfo.first;
        msgInfo.type      = reqKwInfo.second;
        msgInfo.rspType   = curKwInfo.second;
        msgTypes.push_back(msgInfo);

        // reset req info
        reqKwInfo    = make_pair("", -1); 
      }
    }
  }

  if (!reqKwInfo.first.empty()) {
    cerr << "Error: A request message was not followed by a matching response, req: " << reqKwInfo.first << endl;
    return ParseStatus::RequestWithoutResponse;
  }

  return ParseStatus::Success;
}

TEST(td_msg_test, msg_type_compatibility_test) {
  // cout << TMSG_INFO(TDMT_VND_DROP_TABLE) << endl;
  // cout << TMSG_INFO(TDMT_MND_DROP_SUPER_TABLE) << endl;
  // cout << TMSG_INFO(TDMT_MND_CREATE_SUPER_TABLE) << endl;

  // int32_t msgSize = sizeof(tMsgTypeInfo) / sizeof(SMsgTypeInfo);
  // for (int32_t i = 0; i < msgSize; ++i) {
  //   SMsgTypeInfo *pInfo = &tMsgTypeInfo[i];
  //   cout << i * 2 + 1 << " " << pInfo->name << " " << pInfo->type << endl;
  //   cout << i * 2 + 2 << " " << pInfo->rspName << " " << pInfo->rspType << endl;
  // }


  // current msgs: to map
  unordered_map<string, const SMsgTypeInfo*> map;
  for (const auto& info : tMsgTypeInfo) {
    map[info.name] = &info;
  }

  string configFileName = "msgTypeTable.ini";
  string execDir = getExecutableDirectory();
  string configFilePath(execDir + configFileName);

  vector<STestMsgTypeInfo> msgTypes;
  ParseStatus status = readConfig(configFilePath, msgTypes);

  switch (status) {
    case ParseStatus::Success:
      for (const auto& stdInfo : msgTypes) {
        auto it = map.find(stdInfo.name);
        if (it == map.end()) {
          FAIL() << "Error: Could not find msg: " << stdInfo.name << ".";
        } else {
          auto newInfo = it->second;

          ASSERT_STREQ(stdInfo.name.c_str(), newInfo->name);
          ASSERT_STREQ(stdInfo.rspName.c_str(), newInfo->rspName);
          ASSERT_EQ(stdInfo.type, newInfo->type) 
              << "Message type mismatch(" << stdInfo.name << "): expected " << stdInfo.type << ", got " << newInfo->type << ".";
          ASSERT_EQ(stdInfo.rspType, newInfo->rspType) 
              << "Message response type mismatch(" << stdInfo.rspName << "): expected " << stdInfo.rspType << ", got " << newInfo->rspType << ".";
        }
      }
      break;
    case ParseStatus::FileNotExist:
      FAIL() << "Error: The file does not exist, file: " << configFileName << ".";
      break;
    case ParseStatus::FileNotOpen:
      FAIL() << "Error: Could not open the file, file: " << configFileName << ".";
      break;
    case ParseStatus::ResponseWithoutRequest:
      FAIL() << "Error: Found a response message without a matching request.";
      break;
    case ParseStatus::RequestWithoutResponse:
      FAIL() << "Error: A request message was not followed by a matching response.";
      break;
    default:
      FAIL() << "Unknown Error.";
      break;
  }
}

size_t maxLengthOfMsgType() {
  size_t maxLen = 0;
  for (const auto& info : tMsgTypeInfo) {
    maxLen = std::max(maxLen, strlen(info.name));
    maxLen = std::max(maxLen, strlen(info.rspName));
  }
  return (maxLen / 4 + 1) * 4;
}


void generateConfigFile(const string& filePath) {
  size_t maxStringLength = maxLengthOfMsgType();
  std::ofstream file(filePath);
  if (!file.is_open()) {
    cerr << "Failed to open file for writing, at: " << filePath << "." << endl;
    return;
  }

  for (const auto& info : tMsgTypeInfo) {
      file << std::left << std::setw(maxStringLength) << info.name << "= " << info.type << endl;
      file << std::left << std::setw(maxStringLength) << info.rspName << "= " << info.rspType << endl;
  }

  if (file.fail()) {
    cerr << "An error occurred while writing to the file." << endl;
  } else {
    cout << "Data successfully written to file: " << filePath << endl;
  }

  file.close();
}

static int32_t serializeOldSVDeleteReq(void* buf, int32_t bufLen, SVDeleteReq* pReq) {
  const int32_t headLen = sizeof(SMsgHead);
  SEncoder      encoder = {0};
  SMsgHead*     pHead = (SMsgHead*)buf;
  int32_t       code = 0;
  int32_t       tlen = -1;
  tEncoderInit(&encoder, (uint8_t*)buf + headLen, bufLen - headLen);

  if ((code = tStartEncode(&encoder)) != 0) goto _exit;
  if ((code = tEncodeU64(&encoder, pReq->sId)) != 0) goto _exit;
  if ((code = tEncodeU64(&encoder, pReq->queryId)) != 0) goto _exit;
  if ((code = tEncodeU64(&encoder, pReq->taskId)) != 0) goto _exit;
  if ((code = tEncodeU32(&encoder, pReq->sqlLen)) != 0) goto _exit;
  if ((code = tEncodeCStr(&encoder, pReq->sql)) != 0) goto _exit;
  if ((code = tEncodeBinary(&encoder, (const uint8_t*)pReq->msg, pReq->phyLen)) != 0) goto _exit;
  if ((code = tEncodeI8(&encoder, pReq->source)) != 0) goto _exit;
  if ((code = tEncodeU64(&encoder, pReq->clientId)) != 0) goto _exit;
  tEndEncode(&encoder);

  tlen = encoder.pos;
  pHead->vgId = htonl(pReq->header.vgId);
  pHead->contLen = htonl(tlen + headLen);
  tlen += headLen;

_exit:
  tEncoderClear(&encoder);
  return code == 0 ? tlen : -1;
}

TEST(td_msg_test, delete_req_codec_secure_delete) {
  SVDeleteReq req = {0};
  req.header.vgId = 123;
  req.sId = 1;
  req.queryId = 2;
  req.taskId = 3;
  req.sql = (char*)"delete from t1";
  req.sqlLen = strlen(req.sql);
  req.msg = (char*)"xyz";
  req.phyLen = 3;
  req.source = 7;
  req.clientId = 9;
  req.secureDelete = 1;

  int32_t size = tSerializeSVDeleteReq(NULL, 0, &req);
  ASSERT_GT(size, 0);
  std::vector<char> buf(size, 0);
  ASSERT_EQ(tSerializeSVDeleteReq(buf.data(), size, &req), size);

  SVDeleteReq out = {0};
  ASSERT_EQ(tDeserializeSVDeleteReq(buf.data(), size, &out), 0);
  ASSERT_EQ(out.sId, req.sId);
  ASSERT_EQ(out.queryId, req.queryId);
  ASSERT_EQ(out.taskId, req.taskId);
  ASSERT_EQ(out.sqlLen, req.sqlLen);
  ASSERT_STREQ(out.sql, req.sql);
  ASSERT_EQ(out.phyLen, req.phyLen);
  ASSERT_EQ(memcmp(out.msg, req.msg, req.phyLen), 0);
  ASSERT_EQ(out.source, req.source);
  ASSERT_EQ(out.clientId, req.clientId);
  ASSERT_EQ(out.secureDelete, req.secureDelete);

  taosMemoryFree(out.sql);
  taosMemoryFree(out.msg);
}

TEST(td_msg_test, delete_req_codec_backward_compat_without_secure_delete) {
  SVDeleteReq req = {0};
  req.header.vgId = 456;
  req.sId = 11;
  req.queryId = 22;
  req.taskId = 33;
  req.sql = (char*)"delete from t2";
  req.sqlLen = strlen(req.sql);
  req.msg = (char*)"abc";
  req.phyLen = 3;
  req.source = 5;
  req.clientId = 7;
  req.secureDelete = 1;

  std::vector<char> oldBuf(512, 0);
  int32_t oldSize = serializeOldSVDeleteReq(oldBuf.data(), (int32_t)oldBuf.size(), &req);
  ASSERT_GT(oldSize, 0);

  SVDeleteReq out = {0};
  ASSERT_EQ(tDeserializeSVDeleteReq(oldBuf.data(), oldSize, &out), 0);
  ASSERT_EQ(out.sId, req.sId);
  ASSERT_EQ(out.queryId, req.queryId);
  ASSERT_EQ(out.taskId, req.taskId);
  ASSERT_EQ(out.sqlLen, req.sqlLen);
  ASSERT_STREQ(out.sql, req.sql);
  ASSERT_EQ(out.phyLen, req.phyLen);
  ASSERT_EQ(memcmp(out.msg, req.msg, req.phyLen), 0);
  ASSERT_EQ(out.source, req.source);
  ASSERT_EQ(out.clientId, req.clientId);
  ASSERT_EQ(out.secureDelete, 0);

  taosMemoryFree(out.sql);
  taosMemoryFree(out.msg);
}

// Encode an SVCreateStbReq the "old" way: stop after ownTagStart, i.e. without the
// appended parentStbFNames[] suffix. Used to prove the decoder is backward compatible
// with WAL entries written before the parent-name suffix existed.
static int32_t encodeOldSVCreateStbReqNoParentNames(SEncoder* pCoder, const SVCreateStbReq* pReq) {
  if (tStartEncode(pCoder) != 0) return -1;
  if (tEncodeCStr(pCoder, pReq->name) != 0) return -1;
  if (tEncodeI64(pCoder, pReq->suid) != 0) return -1;
  if (tEncodeI8(pCoder, pReq->rollup) != 0) return -1;
  if (tEncodeSSchemaWrapper(pCoder, &pReq->schemaRow) != 0) return -1;
  if (tEncodeSSchemaWrapper(pCoder, &pReq->schemaTag) != 0) return -1;
  if (tEncodeI32(pCoder, pReq->alterOriDataLen) != 0) return -1;
  if (tEncodeI8(pCoder, pReq->source) != 0) return -1;
  if (tEncodeI8(pCoder, pReq->colCmpred) != 0) return -1;
  // Inline tEncodeSColCmprWrapper for the nCols==0 case (the symbol is internal to
  // tmsg.c): just the column count and version, no per-column entries.
  if (tEncodeI32v(pCoder, pReq->colCmpr.nCols) != 0) return -1;
  if (tEncodeI32v(pCoder, pReq->colCmpr.version) != 0) return -1;
  if (tEncodeI64(pCoder, pReq->keep) != 0) return -1;
  if (tEncodeI8(pCoder, 0) != 0) return -1;  // no ext schema
  if (tEncodeI8(pCoder, pReq->virtualStb) != 0) return -1;
  if (tEncodeI64v(pCoder, pReq->ownerId) != 0) return -1;
  if (tEncodeI8(pCoder, pReq->secureDelete) != 0) return -1;
  if (tEncodeI8(pCoder, pReq->securityLevel) != 0) return -1;
  // batch-meta-txn: txnId precedes the VST inheritance block in the wire format.
  if (tEncodeU64v(pCoder, pReq->txnId) != 0) return -1;
  // VST inheritance block, but WITHOUT the trailing parentStbFNames[] suffix.
  if (tEncodeI8(pCoder, pReq->numParents) != 0) return -1;
  for (int32_t i = 0; i < pReq->numParents; ++i) {
    if (tEncodeI64(pCoder, pReq->parentSuids[i]) != 0) return -1;
  }
  if (tEncodeI16(pCoder, pReq->ownColStart) != 0) return -1;
  if (tEncodeI16(pCoder, pReq->ownTagStart) != 0) return -1;
  tEndEncode(pCoder);
  return pCoder->pos;
}

TEST(td_msg_test, create_stb_req_codec_vst_base_on_roundtrip) {
  SVCreateStbReq req = {0};
  req.name = (char*)"1.test.vst_child";
  req.suid = 100;
  req.txnId = 42;
  req.preserveTxnAcrossTerms = true;
  req.schemaRow.version = 1;
  req.schemaTag.version = 1;
  req.numParents = 2;
  req.parentSuids[0] = 11;
  req.parentSuids[1] = 22;
  req.ownColStart = 3;
  req.ownTagStart = 1;
  tstrncpy(req.parentStbFNames[0], "1.test.vst_parent_a", TSDB_TABLE_FNAME_LEN);
  tstrncpy(req.parentStbFNames[1], "1.test.vst_parent_b", TSDB_TABLE_FNAME_LEN);

  SEncoder encoder = {0};
  tEncoderInit(&encoder, NULL, 0);
  ASSERT_EQ(tEncodeSVCreateStbReq(&encoder, &req), 0);
  int32_t size = encoder.pos;
  tEncoderClear(&encoder);
  ASSERT_GT(size, 0);

  std::vector<uint8_t> buf(size, 0);
  tEncoderInit(&encoder, buf.data(), size);
  ASSERT_EQ(tEncodeSVCreateStbReq(&encoder, &req), 0);
  tEncoderClear(&encoder);

  SVCreateStbReq out = {0};
  SDecoder       decoder = {0};
  tDecoderInit(&decoder, buf.data(), size);
  ASSERT_EQ(tDecodeSVCreateStbReq(&decoder, &out), 0);

  ASSERT_EQ(out.numParents, req.numParents);
  ASSERT_EQ(out.parentSuids[0], req.parentSuids[0]);
  ASSERT_EQ(out.parentSuids[1], req.parentSuids[1]);
  ASSERT_EQ(out.ownColStart, req.ownColStart);
  ASSERT_EQ(out.ownTagStart, req.ownTagStart);
  ASSERT_STREQ(out.parentStbFNames[0], req.parentStbFNames[0]);
  ASSERT_STREQ(out.parentStbFNames[1], req.parentStbFNames[1]);
  ASSERT_EQ(out.txnId, req.txnId);
  ASSERT_TRUE(out.preserveTxnAcrossTerms);

  tDecoderClear(&decoder);
}

TEST(td_msg_test, create_stb_req_codec_backward_compat_without_parent_names) {
  // An old encoder wrote numParents + suids + own starts, but no parentStbFNames[].
  // The decoder must accept it: parent suids/starts survive, names come back empty.
  SVCreateStbReq req = {0};
  req.name = (char*)"1.test.vst_child";
  req.suid = 200;
  req.schemaRow.version = 1;
  req.schemaTag.version = 1;
  req.numParents = 2;
  req.parentSuids[0] = 33;
  req.parentSuids[1] = 44;
  req.ownColStart = 2;
  req.ownTagStart = 0;
  tstrncpy(req.parentStbFNames[0], "1.test.vst_parent_a", TSDB_TABLE_FNAME_LEN);
  tstrncpy(req.parentStbFNames[1], "1.test.vst_parent_b", TSDB_TABLE_FNAME_LEN);

  std::vector<uint8_t> buf(4096, 0);
  SEncoder encoder = {0};
  tEncoderInit(&encoder, buf.data(), (int32_t)buf.size());
  int32_t size = encodeOldSVCreateStbReqNoParentNames(&encoder, &req);
  tEncoderClear(&encoder);
  ASSERT_GT(size, 0);

  SVCreateStbReq out = {0};
  SDecoder       decoder = {0};
  tDecoderInit(&decoder, buf.data(), size);
  ASSERT_EQ(tDecodeSVCreateStbReq(&decoder, &out), 0);

  ASSERT_EQ(out.numParents, req.numParents);
  ASSERT_EQ(out.parentSuids[0], req.parentSuids[0]);
  ASSERT_EQ(out.parentSuids[1], req.parentSuids[1]);
  ASSERT_EQ(out.ownColStart, req.ownColStart);
  ASSERT_EQ(out.ownTagStart, req.ownTagStart);
  // No names on the wire -> decoder leaves them empty (no garbage, no crash).
  ASSERT_EQ(out.parentStbFNames[0][0], '\0');
  ASSERT_EQ(out.parentStbFNames[1][0], '\0');
  ASSERT_FALSE(out.preserveTxnAcrossTerms);

  tDecoderClear(&decoder);
}

namespace {

struct MetaVarField {
  size_t   offset;
  uint32_t value;
  size_t   width;
};

struct MetaStringField {
  MetaVarField length;
  size_t       dataOffset;
  size_t       dataLength;
  size_t       destinationSize;
};

struct MetaSection {
  size_t start;
  size_t end;
};

struct TableMetaFrameLayout {
  std::vector<MetaVarField>    schemaColIds;
  std::vector<MetaVarField>    schemaExtColIds;
  std::vector<MetaVarField>    schemaBytes;
  std::vector<MetaStringField> topNames;
  std::vector<MetaStringField> schemaNames;
  std::vector<MetaStringField> refNames;
  std::vector<MetaStringField> seriesNames;
  std::vector<MetaStringField> seriesConditions;
  std::vector<size_t>          refPresenceOffsets;
  std::vector<size_t>          refConditionLengthOffsets;
  std::vector<MetaVarField>    refConditionBinaryLengths;
  std::vector<size_t>          seriesConditionLengthOffsets;
  std::vector<MetaVarField>    seriesConditionLengths;
  std::vector<size_t>          compatiblePrefixEnds;
  std::vector<MetaSection>     optionalSections;
  MetaVarField                 firstRefConditionBinaryLength = {};
  MetaVarField                 firstSeriesConditionLength = {};
  MetaVarField                 filterCount = {};
  size_t                       filterSectionOffset = 0;
  size_t                       numTagsOffset = 0;
  size_t                       numColumnsOffset = 0;
  size_t                       tableTypeOffset = 0;
  size_t                       schemasOffset = 0;
  size_t                       numColRefsOffset = 0;
  size_t                       numTagRefsOffset = 0;
  size_t                       numSeriesOffset = 0;
  size_t                       firstRefConditionLengthOffset = 0;
  size_t                       firstSeriesConditionLengthOffset = 0;
  size_t                       firstOptionalOffset = 0;
  size_t                       colExtSectionOffset = 0;
};

class TableMetaFrameCursor {
 public:
  explicit TableMetaFrameCursor(const std::vector<uint8_t>& frame) : frame_(frame), pos_(sizeof(int32_t)) {}

  size_t pos() const { return pos_; }
  void   skip(size_t size) { pos_ += size; }

  int32_t readI32() {
    int32_t value = 0;
    memcpy(&value, frame_.data() + pos_, sizeof(value));
    pos_ += sizeof(value);
    return value;
  }

  uint8_t readU8() { return frame_[pos_++]; }

  MetaVarField readVar() {
    MetaVarField field = {.offset = pos_, .value = 0, .width = 0};
    uint32_t     shift = 0;
    do {
      const uint8_t byte = frame_[pos_++];
      field.value |= static_cast<uint32_t>(byte & 0x7f) << shift;
      ++field.width;
      shift += 7;
      if ((byte & 0x80) == 0) break;
    } while (field.width < 5);
    return field;
  }

  MetaStringField readString(size_t destinationSize) {
    MetaStringField field = {};
    field.length = readVar();
    field.dataOffset = pos_;
    field.dataLength = field.length.value;
    field.destinationSize = destinationSize;
    pos_ += field.dataLength;
    return field;
  }

 private:
  const std::vector<uint8_t>& frame_;
  size_t                      pos_;
};

std::vector<uint8_t> makeProducerTableMetaFrame(bool partialRefs = false) {
  SSchema schemas[4] = {};
  schemas[0] = {.type = TSDB_DATA_TYPE_TIMESTAMP, .colId = PRIMARYKEY_TIMESTAMP_COL_ID, .bytes = 8};
  schemas[1] = {.type = TSDB_DATA_TYPE_INT, .colId = 2, .bytes = 4};
  schemas[2] = {.type = TSDB_DATA_TYPE_VARCHAR, .colId = 3, .bytes = 16};
  schemas[3] = {.type = TSDB_DATA_TYPE_NCHAR, .colId = 4, .bytes = 32};
  tstrncpy(schemas[0].name, "ts", sizeof(schemas[0].name));
  tstrncpy(schemas[1].name, "value", sizeof(schemas[1].name));
  tstrncpy(schemas[2].name, "tag_a", sizeof(schemas[2].name));
  tstrncpy(schemas[3].name, "tag_b", sizeof(schemas[3].name));

  SSchemaExt schemaExt[2] = {};
  schemaExt[0].colId = schemas[0].colId;
  schemaExt[1].colId = schemas[1].colId;

  SColRef colRefs[2] = {};
  SColRef tagRefs[2] = {};
  for (int32_t i = 0; i < 2; ++i) {
    colRefs[i].hasRef = !partialRefs || i == 0;
    colRefs[i].id = schemas[i].colId;
    tstrncpy(colRefs[i].refDbName, i == 0 ? "source_db_a" : "source_db_b", sizeof(colRefs[i].refDbName));
    tstrncpy(colRefs[i].refTableName, i == 0 ? "source_table_a" : "source_table_b", sizeof(colRefs[i].refTableName));
    tstrncpy(colRefs[i].refColName, i == 0 ? "source_col_a" : "source_col_b", sizeof(colRefs[i].refColName));
    colRefs[i].refType = 1;
    tstrncpy(colRefs[i].refSourceName, i == 0 ? "source_a" : "source_b", sizeof(colRefs[i].refSourceName));
    tstrncpy(colRefs[i].refSchemaName, i == 0 ? "schema_a" : "schema_b", sizeof(colRefs[i].refSchemaName));
    colRefs[i].tagCondJson = const_cast<char*>(i == 0 ? "x" : "yz");
    colRefs[i].tagCondLen = static_cast<int32_t>(strlen(colRefs[i].tagCondJson)) + 1;

    tagRefs[i] = colRefs[i];
    tagRefs[i].id = schemas[i + 2].colId;
    colRefs[i].filterCondJson = const_cast<char*>(i == 0 ? "filter_a" : "filter_b");
    colRefs[i].filterCondLen = static_cast<int32_t>(strlen(colRefs[i].filterCondJson));
  }

  SSeriesEntry series[2] = {};
  for (int32_t i = 0; i < 2; ++i) {
    tstrncpy(series[i].alias, i == 0 ? "series_a" : "series_b", sizeof(series[i].alias));
    tstrncpy(series[i].sourceName, i == 0 ? "source_a" : "source_b", sizeof(series[i].sourceName));
    tstrncpy(series[i].dbName, i == 0 ? "db_a" : "db_b", sizeof(series[i].dbName));
    tstrncpy(series[i].measurementName, i == 0 ? "measurement_a" : "measurement_b", sizeof(series[i].measurementName));
    series[i].tagCondJson = const_cast<char*>(i == 0 ? "a" : "bc");
    series[i].tagCondLen = static_cast<int32_t>(strlen(series[i].tagCondJson)) + 1;
  }

  STableMetaRsp meta = {};
  tstrncpy(meta.tbName, "vtable", sizeof(meta.tbName));
  tstrncpy(meta.stbName, "vstb", sizeof(meta.stbName));
  tstrncpy(meta.dbFName, "1.test", sizeof(meta.dbFName));
  meta.dbId = 1;
  meta.numOfTags = 2;
  meta.numOfColumns = 2;
  meta.precision = TSDB_TIME_PRECISION_MILLI;
  meta.tableType = TSDB_VIRTUAL_NORMAL_TABLE;
  meta.suid = 10;
  meta.tuid = 11;
  meta.vgId = 2;
  meta.pSchemas = schemas;
  meta.pSchemaExt = schemaExt;
  meta.virtualStb = 1;
  meta.numOfColRefs = 2;
  meta.pColRefs = colRefs;
  meta.numOfTagRefs = 2;
  meta.pTagRefs = tagRefs;
  meta.numOfSeries = 2;
  meta.pSeries = series;

  const int32_t size = tSerializeSTableMetaRsp(nullptr, 0, &meta);
  EXPECT_GT(size, 0);
  std::vector<uint8_t> frame(size);
  EXPECT_EQ(size, tSerializeSTableMetaRsp(frame.data(), size, &meta));
  return frame;
}

std::vector<uint8_t> makeProducerLargeSeriesTableMetaFrame(int32_t numOfSeries) {
  std::vector<SSeriesEntry> series(static_cast<size_t>(numOfSeries));
  SSchema schema = {.type = TSDB_DATA_TYPE_TIMESTAMP, .colId = PRIMARYKEY_TIMESTAMP_COL_ID, .bytes = 8};
  SSchemaExt schemaExt = {.colId = PRIMARYKEY_TIMESTAMP_COL_ID};
  tstrncpy(schema.name, "ts", sizeof(schema.name));

  STableMetaRsp meta = {};
  tstrncpy(meta.tbName, "series_table", sizeof(meta.tbName));
  tstrncpy(meta.dbFName, "1.test", sizeof(meta.dbFName));
  meta.tableType = TSDB_NORMAL_TABLE;
  meta.numOfColumns = 1;
  meta.pSchemas = &schema;
  meta.pSchemaExt = &schemaExt;
  meta.numOfSeries = numOfSeries;
  meta.pSeries = series.data();

  const int32_t size = tSerializeSTableMetaRsp(nullptr, 0, &meta);
  EXPECT_GT(size, 0);
  std::vector<uint8_t> frame(static_cast<size_t>(size));
  EXPECT_EQ(size, tSerializeSTableMetaRsp(frame.data(), size, &meta));
  return frame;
}

std::vector<uint8_t> makeProducerHistoricalTagRefTableMetaFrame(std::vector<SColRef>& tagRefs) {
  SSchema schemas[2] = {};
  schemas[0] = {.type = TSDB_DATA_TYPE_TIMESTAMP, .colId = PRIMARYKEY_TIMESTAMP_COL_ID, .bytes = 8};
  schemas[1] = {.type = TSDB_DATA_TYPE_INT, .colId = 2, .bytes = 4};
  tstrncpy(schemas[0].name, "ts", sizeof(schemas[0].name));
  tstrncpy(schemas[1].name, "current_tag", sizeof(schemas[1].name));
  SSchemaExt schemaExt = {.colId = schemas[0].colId};

  STableMetaRsp meta = {};
  tstrncpy(meta.tbName, "vtable", sizeof(meta.tbName));
  tstrncpy(meta.stbName, "vstb", sizeof(meta.stbName));
  tstrncpy(meta.dbFName, "1.test", sizeof(meta.dbFName));
  meta.numOfTags = 1;
  meta.numOfColumns = 1;
  meta.tableType = TSDB_VIRTUAL_NORMAL_TABLE;
  meta.pSchemas = schemas;
  meta.pSchemaExt = &schemaExt;
  meta.numOfTagRefs = static_cast<int32_t>(tagRefs.size());
  meta.pTagRefs = tagRefs.data();

  const int32_t size = tSerializeSTableMetaRsp(nullptr, 0, &meta);
  EXPECT_GT(size, 0);
  std::vector<uint8_t> frame(static_cast<size_t>(size));
  EXPECT_EQ(size, tSerializeSTableMetaRsp(frame.data(), size, &meta));
  return frame;
}

TableMetaFrameLayout describeProducerTableMetaFrame(const std::vector<uint8_t>& frame) {
  TableMetaFrameLayout layout = {};
  TableMetaFrameCursor cursor(frame);
  layout.topNames.push_back(cursor.readString(TSDB_TABLE_NAME_LEN));
  layout.topNames.push_back(cursor.readString(TSDB_TABLE_NAME_LEN));
  layout.topNames.push_back(cursor.readString(TSDB_DB_FNAME_LEN));
  cursor.skip(sizeof(int64_t));
  layout.numTagsOffset = cursor.pos();
  const int32_t numTags = cursor.readI32();
  layout.numColumnsOffset = cursor.pos();
  const int32_t numColumns = cursor.readI32();
  cursor.skip(sizeof(int8_t));
  layout.tableTypeOffset = cursor.pos();
  cursor.skip(sizeof(int8_t));
  cursor.skip(sizeof(int32_t) * 2 + sizeof(uint64_t) * 2 + sizeof(int32_t));
  layout.schemasOffset = cursor.pos();
  for (int32_t i = 0; i < numColumns + numTags; ++i) {
    cursor.skip(sizeof(int8_t) * 2);
    layout.schemaBytes.push_back(cursor.readVar());
    layout.schemaColIds.push_back(cursor.readVar());
    layout.schemaNames.push_back(cursor.readString(TSDB_COL_NAME_LEN));
  }
  const size_t schemasEnd = cursor.pos();
  layout.compatiblePrefixEnds.push_back(schemasEnd);
  for (int32_t i = 0; i < numColumns; ++i) {
    layout.schemaExtColIds.push_back(cursor.readVar());
    cursor.skip(sizeof(uint32_t) + sizeof(int32_t));
  }

  layout.firstOptionalOffset = cursor.pos();
  layout.optionalSections.push_back({schemasEnd, layout.firstOptionalOffset});
  layout.compatiblePrefixEnds.push_back(layout.firstOptionalOffset);
  const size_t colRefsStart = cursor.pos();
  cursor.skip(sizeof(int8_t));
  layout.numColRefsOffset = cursor.pos();
  const int32_t     numColRefs = cursor.readI32();
  std::vector<bool> colHasRef;
  for (int32_t i = 0; i < numColRefs; ++i) {
    layout.refPresenceOffsets.push_back(cursor.pos());
    const bool hasRef = cursor.readU8() != 0;
    colHasRef.push_back(hasRef);
    cursor.skip(sizeof(int16_t));
    if (hasRef) {
      layout.refNames.push_back(cursor.readString(TSDB_DB_NAME_LEN));
      layout.refNames.push_back(cursor.readString(TSDB_TABLE_NAME_LEN));
      layout.refNames.push_back(cursor.readString(TSDB_COL_NAME_LEN));
    }
  }
  layout.optionalSections.push_back({colRefsStart, cursor.pos()});
  layout.compatiblePrefixEnds.push_back(cursor.pos());

  for (size_t width : {sizeof(int32_t), sizeof(int64_t), sizeof(uint8_t), sizeof(int8_t)}) {
    const size_t start = cursor.pos();
    cursor.skip(width);
    layout.optionalSections.push_back({start, cursor.pos()});
    layout.compatiblePrefixEnds.push_back(cursor.pos());
  }

  layout.numTagRefsOffset = cursor.pos();
  const size_t      tagRefsStart = cursor.pos();
  const int32_t     numTagRefs = cursor.readI32();
  std::vector<bool> tagHasRef;
  for (int32_t i = 0; i < numTagRefs; ++i) {
    layout.refPresenceOffsets.push_back(cursor.pos());
    const bool hasRef = cursor.readU8() != 0;
    tagHasRef.push_back(hasRef);
    cursor.skip(sizeof(int16_t));
    if (hasRef) {
      layout.refNames.push_back(cursor.readString(TSDB_DB_NAME_LEN));
      layout.refNames.push_back(cursor.readString(TSDB_TABLE_NAME_LEN));
      layout.refNames.push_back(cursor.readString(TSDB_COL_NAME_LEN));
    }
  }
  layout.optionalSections.push_back({tagRefsStart, cursor.pos()});
  layout.compatiblePrefixEnds.push_back(cursor.pos());

  layout.numSeriesOffset = cursor.pos();
  const size_t  seriesStart = cursor.pos();
  const int32_t numSeries = cursor.readI32();
  for (int32_t i = 0; i < numSeries; ++i) {
    layout.seriesNames.push_back(cursor.readString(TSDB_COL_NAME_LEN));
    layout.seriesNames.push_back(cursor.readString(TSDB_EXT_SOURCE_NAME_LEN));
    layout.seriesNames.push_back(cursor.readString(TSDB_DB_NAME_LEN));
    layout.seriesNames.push_back(cursor.readString(TSDB_TABLE_NAME_LEN));
    const size_t    declaredOffset = cursor.pos();
    const int32_t   declaredLength = cursor.readI32();
    MetaStringField condition = cursor.readString(static_cast<size_t>(declaredLength) + 1);
    layout.seriesConditions.push_back(condition);
    layout.seriesConditionLengthOffsets.push_back(declaredOffset);
    layout.seriesConditionLengths.push_back(condition.length);
    if (i == 0) {
      layout.firstSeriesConditionLengthOffset = declaredOffset;
      layout.firstSeriesConditionLength = condition.length;
    }
  }
  layout.optionalSections.push_back({seriesStart, cursor.pos()});
  layout.compatiblePrefixEnds.push_back(cursor.pos());

  const size_t inheritorsStart = cursor.pos();
  cursor.skip(sizeof(int8_t));
  layout.optionalSections.push_back({inheritorsStart, cursor.pos()});
  layout.compatiblePrefixEnds.push_back(cursor.pos());
  layout.colExtSectionOffset = cursor.pos();
  const size_t refExtStart = cursor.pos();
  EXPECT_EQ(numColRefs, cursor.readI32());
  for (int32_t i = 0; i < numColRefs; ++i) {
    if (!colHasRef[i]) continue;
    cursor.skip(sizeof(int8_t));
    layout.refNames.push_back(cursor.readString(TSDB_EXT_SOURCE_NAME_LEN));
    layout.refNames.push_back(cursor.readString(TSDB_EXT_SOURCE_SCHEMA_LEN));
    const size_t declaredOffset = cursor.pos();
    cursor.skip(sizeof(int32_t));
    MetaVarField binaryLength = cursor.readVar();
    cursor.skip(binaryLength.value);
    layout.refConditionLengthOffsets.push_back(declaredOffset);
    layout.refConditionBinaryLengths.push_back(binaryLength);
    if (i == 0) {
      layout.firstRefConditionLengthOffset = declaredOffset;
      layout.firstRefConditionBinaryLength = binaryLength;
    }
  }
  EXPECT_EQ(numTagRefs, cursor.readI32());
  for (int32_t i = 0; i < numTagRefs; ++i) {
    if (!tagHasRef[i]) continue;
    cursor.skip(sizeof(int8_t));
    layout.refNames.push_back(cursor.readString(TSDB_EXT_SOURCE_NAME_LEN));
    layout.refNames.push_back(cursor.readString(TSDB_EXT_SOURCE_SCHEMA_LEN));
    const size_t  declaredOffset = cursor.pos();
    const int32_t declaredLength = cursor.readI32();
    MetaVarField  binaryLength = cursor.readVar();
    EXPECT_EQ(declaredLength, static_cast<int32_t>(binaryLength.value));
    cursor.skip(binaryLength.value);
    layout.refConditionLengthOffsets.push_back(declaredOffset);
    layout.refConditionBinaryLengths.push_back(binaryLength);
  }
  layout.optionalSections.push_back({refExtStart, cursor.pos()});
  layout.compatiblePrefixEnds.push_back(cursor.pos());
  layout.filterSectionOffset = cursor.pos();
  layout.filterCount = cursor.readVar();
  EXPECT_EQ(static_cast<uint32_t>(numColRefs) * 2, layout.filterCount.value);
  for (int32_t i = 0; i < numColRefs; ++i) {
    const size_t lengthOffset = cursor.pos();
    const int32_t length = cursor.readI32();
    if (length == 0) continue;
    EXPECT_TRUE(colHasRef[i]);
    MetaVarField binaryLength = cursor.readVar();
    EXPECT_EQ(length, static_cast<int32_t>(binaryLength.value));
    cursor.skip(binaryLength.value);
    layout.refConditionLengthOffsets.push_back(lengthOffset);
    layout.refConditionBinaryLengths.push_back(binaryLength);
  }
  layout.optionalSections.push_back({layout.filterSectionOffset, cursor.pos()});
  layout.compatiblePrefixEnds.push_back(cursor.pos());
  const size_t referenceExtensionStart = cursor.pos();
  cursor.skip(sizeof(int32_t));  // REFERENCE metadata marker
  EXPECT_EQ(0, cursor.readVar().value);  // reference declarations
  EXPECT_EQ(0, cursor.readVar().value);  // binding links
  EXPECT_EQ(0, cursor.readVar().value);  // declaration order
  layout.optionalSections.push_back({referenceExtensionStart, cursor.pos()});
  layout.compatiblePrefixEnds.push_back(cursor.pos());
  EXPECT_EQ(frame.size(), cursor.pos());
  return layout;
}

void setFrameLength(std::vector<uint8_t>* frame) {
  const int32_t length = static_cast<int32_t>(frame->size() - sizeof(int32_t));
  memcpy(frame->data(), &length, sizeof(length));
}

void replaceBytes(std::vector<uint8_t>* frame, size_t offset, size_t oldWidth,
                  std::initializer_list<uint8_t> replacement) {
  frame->erase(frame->begin() + offset, frame->begin() + offset + oldWidth);
  frame->insert(frame->begin() + offset, replacement);
  setFrameLength(frame);
}

void replaceString(std::vector<uint8_t>* frame, const MetaStringField& field, size_t newLength, bool terminated) {
  ASSERT_LE(newLength, static_cast<size_t>(UINT32_MAX));
  std::vector<uint8_t> replacement;
  uint32_t             value = static_cast<uint32_t>(newLength);
  do {
    uint8_t byte = value & 0x7f;
    value >>= 7;
    if (value != 0) byte |= 0x80;
    replacement.push_back(byte);
  } while (value != 0);
  const size_t prefixLength = replacement.size();
  replacement.resize(prefixLength + newLength, 'x');
  if (terminated && newLength > 0) replacement.back() = '\0';
  frame->erase(frame->begin() + field.length.offset, frame->begin() + field.dataOffset + field.dataLength);
  frame->insert(frame->begin() + field.length.offset, replacement.begin(), replacement.end());
  setFrameLength(frame);
}

void writeMetaI32(std::vector<uint8_t>* frame, size_t offset, int32_t value) {
  if (offset > frame->size() || frame->size() - offset < sizeof(value)) {
    ADD_FAILURE() << "Cannot write an int32_t at offset " << offset << " in a " << frame->size()
                  << "-byte frame";
    return;
  }
  memcpy(frame->data() + offset, &value, sizeof(value));
}

void expectTableMetaDecodeFailure(const std::vector<uint8_t>& frame, int32_t bufLen = -1) {
  STableMetaRsp decoded = {};
  const int32_t length = bufLen < 0 ? static_cast<int32_t>(frame.size()) : bufLen;
  EXPECT_NE(TSDB_CODE_SUCCESS, tDeserializeSTableMetaRsp(const_cast<uint8_t*>(frame.data()), length, &decoded));
  tFreeSTableMetaRsp(&decoded);
}

std::vector<std::vector<uint8_t>> malformedVarints(const std::vector<uint8_t>& valid, const MetaVarField& field,
                                                   bool isU16) {
  std::vector<std::vector<uint8_t>> cases;
  EXPECT_EQ(1U, field.width);
  EXPECT_LT(field.value, 0x80U);
  if (field.width != 1 || field.value >= 0x80U) return cases;

  auto nonMinimal = valid;
  replaceBytes(&nonMinimal, field.offset, field.width, {static_cast<uint8_t>(field.value | 0x80), 0x00});
  cases.push_back(std::move(nonMinimal));

  auto overlong = valid;
  if (isU16) {
    replaceBytes(&overlong, field.offset, field.width, {0x80, 0x80, 0x80, 0x00});
  } else {
    replaceBytes(&overlong, field.offset, field.width, {0x80, 0x80, 0x80, 0x80, 0x80, 0x00});
  }
  cases.push_back(std::move(overlong));

  auto outOfWidth = valid;
  if (isU16) {
    replaceBytes(&outOfWidth, field.offset, field.width, {0x80, 0x80, 0x04});
  } else {
    replaceBytes(&outOfWidth, field.offset, field.width, {0x80, 0x80, 0x80, 0x80, 0x10});
  }
  cases.push_back(std::move(outOfWidth));

  auto unterminated = valid;
  if (isU16) {
    replaceBytes(&unterminated, field.offset, field.width, {0x80, 0x80, 0x80});
  } else {
    replaceBytes(&unterminated, field.offset, field.width, {0x80, 0x80, 0x80, 0x80, 0x80});
  }
  unterminated.resize(field.offset + (isU16 ? 3 : 5));
  setFrameLength(&unterminated);
  cases.push_back(std::move(unterminated));
  return cases;
}

}  // namespace

TEST(td_msg_test, table_meta_rsp_public_decoder_accepts_producer_and_compatible_prefixes) {
  for (const bool partialRefs : {false, true}) {
    SCOPED_TRACE(partialRefs);
    const auto valid = makeProducerTableMetaFrame(partialRefs);
    const auto layout = describeProducerTableMetaFrame(valid);

    STableMetaRsp decoded = {};
    ASSERT_EQ(TSDB_CODE_SUCCESS, tDeserializeSTableMetaRsp(const_cast<uint8_t*>(valid.data()), valid.size(), &decoded));
    EXPECT_EQ(2, decoded.numOfColumns);
    EXPECT_EQ(2, decoded.numOfTags);
    ASSERT_NE(nullptr, decoded.pColRefs);
    EXPECT_STREQ("filter_a", decoded.pColRefs[0].filterCondJson);
    EXPECT_EQ(static_cast<int32_t>(strlen("filter_a")), decoded.pColRefs[0].filterCondLen);
    if (partialRefs) {
      ASSERT_NE(nullptr, decoded.pColRefs);
      ASSERT_NE(nullptr, decoded.pTagRefs);
      EXPECT_FALSE(decoded.pColRefs[1].hasRef);
      EXPECT_FALSE(decoded.pTagRefs[1].hasRef);
      EXPECT_EQ(0, decoded.pColRefs[1].filterCondLen);
      EXPECT_EQ(nullptr, decoded.pColRefs[1].filterCondJson);
    }
    tFreeSTableMetaRsp(&decoded);

    for (const size_t prefixEnd : layout.compatiblePrefixEnds) {
      SCOPED_TRACE(prefixEnd);
      auto prefix = valid;
      prefix.resize(prefixEnd);
      setFrameLength(&prefix);
      STableMetaRsp prefixDecoded = {};
      EXPECT_EQ(TSDB_CODE_SUCCESS,
                tDeserializeSTableMetaRsp(prefix.data(), static_cast<int32_t>(prefix.size()), &prefixDecoded));
      if (prefixEnd <= layout.filterSectionOffset && prefixDecoded.pColRefs != nullptr) {
        EXPECT_EQ(0, prefixDecoded.pColRefs[0].filterCondLen);
        EXPECT_EQ(nullptr, prefixDecoded.pColRefs[0].filterCondJson);
      }
      tFreeSTableMetaRsp(&prefixDecoded);
    }
  }
}

TEST(td_msg_test, table_meta_rsp_public_decoder_accepts_historical_tag_ref_slots) {
  SSchema schemas[5] = {};
  schemas[0] = {.type = TSDB_DATA_TYPE_TIMESTAMP, .colId = PRIMARYKEY_TIMESTAMP_COL_ID, .bytes = 8};
  schemas[1] = {.type = TSDB_DATA_TYPE_VARCHAR, .colId = 2, .bytes = 16};
  schemas[2] = {.type = TSDB_DATA_TYPE_VARCHAR, .colId = 3, .bytes = 16};
  schemas[3] = {.type = TSDB_DATA_TYPE_VARCHAR, .colId = 4, .bytes = 16};
  schemas[4] = {.type = TSDB_DATA_TYPE_INT, .colId = 6, .bytes = 4};
  tstrncpy(schemas[0].name, "ts", sizeof(schemas[0].name));
  tstrncpy(schemas[1].name, "tag_a", sizeof(schemas[1].name));
  tstrncpy(schemas[2].name, "tag_b", sizeof(schemas[2].name));
  tstrncpy(schemas[3].name, "tag_c", sizeof(schemas[3].name));
  tstrncpy(schemas[4].name, "extra2", sizeof(schemas[4].name));

  SSchemaExt schemaExt = {.colId = schemas[0].colId};
  SColRef    tagRefs[5] = {};
  for (int32_t i = 0; i < 5; ++i) tagRefs[i].id = i + 2;
  tagRefs[3].hasRef = true;
  tstrncpy(tagRefs[3].refDbName, "source_db", sizeof(tagRefs[3].refDbName));
  tstrncpy(tagRefs[3].refTableName, "src0", sizeof(tagRefs[3].refTableName));
  tstrncpy(tagRefs[3].refColName, "city", sizeof(tagRefs[3].refColName));
  tagRefs[4].hasRef = true;
  tstrncpy(tagRefs[4].refDbName, "source_db", sizeof(tagRefs[4].refDbName));
  tstrncpy(tagRefs[4].refTableName, "src1", sizeof(tagRefs[4].refTableName));
  tstrncpy(tagRefs[4].refColName, "code", sizeof(tagRefs[4].refColName));

  STableMetaRsp meta = {};
  tstrncpy(meta.tbName, "vtable", sizeof(meta.tbName));
  tstrncpy(meta.stbName, "vstb", sizeof(meta.stbName));
  tstrncpy(meta.dbFName, "1.test", sizeof(meta.dbFName));
  meta.numOfTags = 4;
  meta.numOfColumns = 1;
  meta.tableType = TSDB_VIRTUAL_NORMAL_TABLE;
  meta.pSchemas = schemas;
  meta.pSchemaExt = &schemaExt;
  meta.numOfTagRefs = 5;
  meta.pTagRefs = tagRefs;

  const int32_t size = tSerializeSTableMetaRsp(nullptr, 0, &meta);
  ASSERT_GT(size, 0);
  std::vector<uint8_t> frame(static_cast<size_t>(size));
  ASSERT_EQ(size, tSerializeSTableMetaRsp(frame.data(), size, &meta));

  STableMetaRsp decoded = {};
  ASSERT_EQ(TSDB_CODE_SUCCESS, tDeserializeSTableMetaRsp(frame.data(), static_cast<int32_t>(frame.size()), &decoded));
  EXPECT_EQ(4, decoded.numOfTags);
  EXPECT_EQ(5, decoded.numOfTagRefs);
  ASSERT_NE(nullptr, decoded.pTagRefs);
  EXPECT_EQ(5, decoded.pTagRefs[3].id);
  EXPECT_TRUE(decoded.pTagRefs[3].hasRef);
  EXPECT_STREQ("src0", decoded.pTagRefs[3].refTableName);
  EXPECT_STREQ("city", decoded.pTagRefs[3].refColName);
  EXPECT_EQ(6, decoded.pTagRefs[4].id);
  EXPECT_TRUE(decoded.pTagRefs[4].hasRef);
  EXPECT_STREQ("src1", decoded.pTagRefs[4].refTableName);
  EXPECT_STREQ("code", decoded.pTagRefs[4].refColName);
  tFreeSTableMetaRsp(&decoded);
}

TEST(td_msg_test, table_meta_rsp_public_decoder_rejects_tag_ref_count_beyond_col_id_domain) {
  std::vector<SColRef> tagRefs(static_cast<size_t>(INT16_MAX) + 1);
  const auto           frame = makeProducerHistoricalTagRefTableMetaFrame(tagRefs);

  expectTableMetaDecodeFailure(frame);
}

TEST(td_msg_test, table_meta_rsp_public_decoder_accepts_tag_ref_history_above_live_tag_limit) {
  std::vector<SColRef> tagRefs(TSDB_MAX_TAGS + 1);
  for (size_t i = 0; i < tagRefs.size(); ++i) tagRefs[i].id = static_cast<col_id_t>(i + 2);
  tagRefs.back().hasRef = true;
  tstrncpy(tagRefs.back().refDbName, "source_db", sizeof(tagRefs.back().refDbName));
  tstrncpy(tagRefs.back().refTableName, "source_table", sizeof(tagRefs.back().refTableName));
  tstrncpy(tagRefs.back().refColName, "source_col", sizeof(tagRefs.back().refColName));
  auto frame = makeProducerHistoricalTagRefTableMetaFrame(tagRefs);

  STableMetaRsp decoded = {};
  ASSERT_EQ(TSDB_CODE_SUCCESS, tDeserializeSTableMetaRsp(frame.data(), static_cast<int32_t>(frame.size()), &decoded));
  EXPECT_EQ(1, decoded.numOfTags);
  EXPECT_EQ(TSDB_MAX_TAGS + 1, decoded.numOfTagRefs);
  ASSERT_NE(nullptr, decoded.pTagRefs);
  EXPECT_EQ(2, decoded.pTagRefs[0].id);
  EXPECT_FALSE(decoded.pTagRefs[0].hasRef);
  EXPECT_EQ(TSDB_MAX_TAGS + 2, decoded.pTagRefs[TSDB_MAX_TAGS].id);
  EXPECT_TRUE(decoded.pTagRefs[TSDB_MAX_TAGS].hasRef);
  tFreeSTableMetaRsp(&decoded);
}

TEST(td_msg_test, table_meta_rsp_public_decoder_accepts_producer_series_above_column_limit) {
  const auto frame = makeProducerLargeSeriesTableMetaFrame(TSDB_MAX_COLUMNS + 1);

  STableMetaRsp decoded = {};
  ASSERT_EQ(TSDB_CODE_SUCCESS, tDeserializeSTableMetaRsp(const_cast<uint8_t*>(frame.data()),
                                                         static_cast<int32_t>(frame.size()), &decoded));
  EXPECT_EQ(TSDB_MAX_COLUMNS + 1, decoded.numOfSeries);
  ASSERT_NE(nullptr, decoded.pSeries);
  EXPECT_STREQ("", decoded.pSeries[TSDB_MAX_COLUMNS].alias);
  tFreeSTableMetaRsp(&decoded);
}

TEST(td_msg_test, heartbeat_keeps_index_after_normal_table_record_recv_time) {
  SSchema schema = {};
  schema.type = TSDB_DATA_TYPE_TIMESTAMP;
  schema.bytes = sizeof(int64_t);
  schema.colId = PRIMARYKEY_TIMESTAMP_COL_ID;
  tstrncpy(schema.name, "ts", sizeof(schema.name));
  SSchemaExt schemaExt = {.colId = PRIMARYKEY_TIMESTAMP_COL_ID};

  char         tagCond[] = "x=1";
  SSeriesEntry series = {};
  tstrncpy(series.alias, "se", sizeof(series.alias));
  tstrncpy(series.sourceName, "src", sizeof(series.sourceName));
  tstrncpy(series.dbName, "db", sizeof(series.dbName));
  tstrncpy(series.measurementName, "m", sizeof(series.measurementName));
  series.tagCondJson = tagCond;
  series.tagCondLen = static_cast<int32_t>(sizeof(tagCond));

  STableMetaRsp meta = {};
  tstrncpy(meta.tbName, "t1", sizeof(meta.tbName));
  tstrncpy(meta.stbName, "st1", sizeof(meta.stbName));
  tstrncpy(meta.dbFName, "1.d1", sizeof(meta.dbFName));
  meta.numOfColumns = 1;
  meta.tableType = TSDB_NORMAL_TABLE;
  meta.pSchemas = &schema;
  meta.pSchemaExt = &schemaExt;
  meta.numOfSeries = 1;
  meta.pSeries = &series;
  meta.recordRecvTime = 1;

  SSTbHbRsp input = {};
  input.pMetaRsp = taosArrayInit(1, sizeof(STableMetaRsp));
  input.pIndexRsp = taosArrayInit(1, sizeof(STableIndexRsp));
  ASSERT_NE(nullptr, input.pMetaRsp);
  ASSERT_NE(nullptr, input.pIndexRsp);
  ASSERT_NE(nullptr, taosArrayPush(input.pMetaRsp, &meta));
  STableIndexRsp index = {};
  tstrncpy(index.tbName, "t1", sizeof(index.tbName));
  tstrncpy(index.dbFName, "1.d1", sizeof(index.dbFName));
  index.suid = 9;
  index.version = 3;
  ASSERT_NE(nullptr, taosArrayPush(input.pIndexRsp, &index));

  const int32_t size = tSerializeSSTbHbRsp(nullptr, 0, &input);
  ASSERT_GT(size, 0);
  std::vector<uint8_t> frame(static_cast<size_t>(size));
  ASSERT_EQ(size, tSerializeSSTbHbRsp(frame.data(), size, &input));

  SSTbHbRsp output = {};
  ASSERT_EQ(TSDB_CODE_SUCCESS, tDeserializeSSTbHbRsp(frame.data(), size, &output));
  ASSERT_EQ(1, taosArrayGetSize(output.pMetaRsp));
  ASSERT_EQ(1, taosArrayGetSize(output.pIndexRsp));
  const auto* decodedMeta = static_cast<const STableMetaRsp*>(taosArrayGet(output.pMetaRsp, 0));
  ASSERT_NE(nullptr, decodedMeta);
  EXPECT_EQ(1, decodedMeta->recordRecvTime);
  ASSERT_EQ(1, decodedMeta->numOfSeries);
  ASSERT_NE(nullptr, decodedMeta->pSeries);
  EXPECT_STREQ("x=1", decodedMeta->pSeries[0].tagCondJson);
  const auto* decodedIndex = static_cast<const STableIndexRsp*>(taosArrayGet(output.pIndexRsp, 0));
  ASSERT_NE(nullptr, decodedIndex);
  EXPECT_STREQ("t1", decodedIndex->tbName);
  EXPECT_EQ(9u, decodedIndex->suid);
  EXPECT_EQ(3, decodedIndex->version);

  tFreeSSTbHbRsp(&output);
  taosArrayDestroy(input.pMetaRsp);
  taosArrayDestroy(input.pIndexRsp);
}

TEST(td_msg_test, create_normal_table_rsp_keeps_index_after_record_recv_time) {
  SSchema schema = {};
  schema.type = TSDB_DATA_TYPE_TIMESTAMP;
  schema.bytes = sizeof(int64_t);
  schema.colId = PRIMARYKEY_TIMESTAMP_COL_ID;
  tstrncpy(schema.name, "ts", sizeof(schema.name));
  SSchemaExt schemaExt = {.colId = PRIMARYKEY_TIMESTAMP_COL_ID};

  STableMetaRsp meta = {};
  tstrncpy(meta.tbName, "t1", sizeof(meta.tbName));
  tstrncpy(meta.dbFName, "1.d1", sizeof(meta.dbFName));
  meta.numOfColumns = 1;
  meta.tableType = TSDB_NORMAL_TABLE;
  meta.pSchemas = &schema;
  meta.pSchemaExt = &schemaExt;
  meta.recordRecvTime = 1;

  SVCreateTbRsp source = {};
  source.pMeta = &meta;
  source.index = 7;

  SEncoder encoder = {};
  tEncoderInit(&encoder, nullptr, 0);
  ASSERT_EQ(TSDB_CODE_SUCCESS, tEncodeSVCreateTbRsp(&encoder, &source));
  const int32_t size = encoder.pos;
  tEncoderClear(&encoder);
  ASSERT_GT(size, 0);
  std::vector<uint8_t> frame(static_cast<size_t>(size));
  tEncoderInit(&encoder, frame.data(), size);
  ASSERT_EQ(TSDB_CODE_SUCCESS, tEncodeSVCreateTbRsp(&encoder, &source));
  ASSERT_EQ(size, encoder.pos);
  tEncoderClear(&encoder);

  SDecoder decoder = {};
  tDecoderInit(&decoder, frame.data(), frame.size());
  SVCreateTbRsp output = {};
  ASSERT_EQ(TSDB_CODE_SUCCESS, tDecodeSVCreateTbRsp(&decoder, &output));
  EXPECT_EQ(7, output.index);
  ASSERT_NE(nullptr, output.pMeta);
  EXPECT_EQ(1, output.pMeta->recordRecvTime);
  EXPECT_TRUE(tDecodeIsEnd(&decoder));
  tFreeSVCreateTbRsp(&output);
  tDecoderClear(&decoder);
}

TEST(td_msg_test, table_meta_rsp_accepts_child_create_reply_without_schema) {
  STableMetaRsp source = {};
  tstrncpy(source.tbName, "child", sizeof(source.tbName));
  tstrncpy(source.stbName, "stable", sizeof(source.stbName));
  tstrncpy(source.dbFName, "1.test", sizeof(source.dbFName));
  source.tableType = TSDB_CHILD_TABLE;
  const int32_t size = tSerializeSTableMetaRsp(nullptr, 0, &source);
  ASSERT_GT(size, 0);
  std::vector<uint8_t> frame(size);
  ASSERT_EQ(tSerializeSTableMetaRsp(frame.data(), size, &source), size);

  STableMetaRsp decoded = {};
  ASSERT_EQ(tDeserializeSTableMetaRsp(frame.data(), size, &decoded), TSDB_CODE_SUCCESS);
  EXPECT_EQ(decoded.tableType, TSDB_CHILD_TABLE);
  EXPECT_EQ(decoded.numOfColumns, 0);
  EXPECT_EQ(decoded.numOfTags, 0);
  EXPECT_EQ(decoded.pSchemas, nullptr);
  tFreeSTableMetaRsp(&decoded);
}

TEST(td_msg_test, table_meta_rsp_public_decoder_accepts_system_table_blob_widths) {
  for (const int32_t bytes : {TSDB_XNODE_TASK_PARSER_MAX_LEN + BLOBSTR_HEADER_SIZE,
                              TSDB_XNODE_TASK_JOB_CONFIG_SHOW_MAX_LEN + BLOBSTR_HEADER_SIZE}) {
    SSchema schema = {.type = TSDB_DATA_TYPE_BLOB, .colId = 1, .bytes = bytes};
    tstrncpy(schema.name, "payload", sizeof(schema.name));

    STableMetaRsp meta = {};
    tstrncpy(meta.tbName, "system_table", sizeof(meta.tbName));
    tstrncpy(meta.dbFName, "information_schema", sizeof(meta.dbFName));
    meta.numOfColumns = 1;
    meta.tableType = TSDB_SYSTEM_TABLE;
    meta.pSchemas = &schema;

    const int32_t size = tSerializeSTableMetaRsp(nullptr, 0, &meta);
    ASSERT_GT(size, 0);
    std::vector<uint8_t> frame(static_cast<size_t>(size));
    ASSERT_EQ(size, tSerializeSTableMetaRsp(frame.data(), size, &meta));

    STableMetaRsp decoded = {};
    ASSERT_EQ(TSDB_CODE_SUCCESS, tDeserializeSTableMetaRsp(frame.data(), static_cast<int32_t>(frame.size()), &decoded));
    ASSERT_NE(nullptr, decoded.pSchemas);
    EXPECT_EQ(bytes, decoded.pSchemas[0].bytes);
    tFreeSTableMetaRsp(&decoded);
  }
}

TEST(td_msg_test, table_meta_rsp_public_decoder_rejects_oversized_schema_width) {
  SSchema schema = {.type = TSDB_DATA_TYPE_BLOB, .colId = 1, .bytes = TSDB_MAX_BLOB_LEN + BLOBSTR_HEADER_SIZE + 1};
  tstrncpy(schema.name, "payload", sizeof(schema.name));

  STableMetaRsp meta = {};
  tstrncpy(meta.tbName, "system_table", sizeof(meta.tbName));
  tstrncpy(meta.dbFName, "information_schema", sizeof(meta.dbFName));
  meta.numOfColumns = 1;
  meta.tableType = TSDB_SYSTEM_TABLE;
  meta.pSchemas = &schema;

  const int32_t size = tSerializeSTableMetaRsp(nullptr, 0, &meta);
  ASSERT_GT(size, 0);
  std::vector<uint8_t> frame(static_cast<size_t>(size));
  ASSERT_EQ(size, tSerializeSTableMetaRsp(frame.data(), size, &meta));
  expectTableMetaDecodeFailure(frame);
}

TEST(td_msg_test, table_meta_rsp_public_decoder_rejects_noncanonical_reference_presence) {
  const auto valid = makeProducerTableMetaFrame();
  const auto layout = describeProducerTableMetaFrame(valid);

  ASSERT_FALSE(layout.refPresenceOffsets.empty());
  for (const size_t offset : layout.refPresenceOffsets) {
    auto noncanonical = valid;
    noncanonical[offset] = 2;
    expectTableMetaDecodeFailure(noncanonical);
  }
}

TEST(td_msg_test, table_meta_rsp_public_decoder_rejects_noncanonical_varints) {
  const auto valid = makeProducerTableMetaFrame();
  const auto layout = describeProducerTableMetaFrame(valid);

  size_t                           fieldIndex = 0;
  std::vector<const MetaVarField*> u16Fields;
  for (const auto& field : layout.schemaColIds) u16Fields.push_back(&field);
  for (const auto& field : layout.schemaExtColIds) u16Fields.push_back(&field);
  for (const auto* field : u16Fields) {
    const auto cases = malformedVarints(valid, *field, true);
    for (size_t caseIndex = 0; caseIndex < cases.size(); ++caseIndex) {
      SCOPED_TRACE(testing::Message() << "u16 field " << fieldIndex << " case " << caseIndex);
      expectTableMetaDecodeFailure(cases[caseIndex]);
    }
    ++fieldIndex;
  }

  std::vector<const MetaVarField*> u32Fields;
  for (const auto& field : layout.schemaBytes) u32Fields.push_back(&field);
  for (const auto& field : layout.topNames) u32Fields.push_back(&field.length);
  for (const auto& field : layout.schemaNames) u32Fields.push_back(&field.length);
  for (const auto& field : layout.refNames) u32Fields.push_back(&field.length);
  for (const auto& field : layout.seriesNames) u32Fields.push_back(&field.length);
  for (const auto& field : layout.refConditionBinaryLengths) u32Fields.push_back(&field);
  u32Fields.push_back(&layout.filterCount);
  fieldIndex = 0;
  for (const auto* field : u32Fields) {
    const auto cases = malformedVarints(valid, *field, false);
    for (size_t caseIndex = 0; caseIndex < cases.size(); ++caseIndex) {
      SCOPED_TRACE(testing::Message() << "u32 field " << fieldIndex << " case " << caseIndex);
      expectTableMetaDecodeFailure(cases[caseIndex]);
    }
    ++fieldIndex;
  }
}

TEST(td_msg_test, table_meta_rsp_public_decoder_rejects_unbounded_counts) {
  const auto valid = makeProducerTableMetaFrame();
  const auto layout = describeProducerTableMetaFrame(valid);

  for (size_t offset : {layout.numTagsOffset, layout.numColumnsOffset, layout.numColRefsOffset, layout.numTagRefsOffset,
                        layout.numSeriesOffset}) {
    auto negative = valid;
    writeMetaI32(&negative, offset, -1);
    expectTableMetaDecodeFailure(negative);
  }

  for (size_t offset : {layout.numColRefsOffset, layout.numTagRefsOffset, layout.numSeriesOffset}) {
    auto huge = valid;
    writeMetaI32(&huge, offset, INT32_MAX);
    expectTableMetaDecodeFailure(huge);
  }

  auto sumOverflow = valid;
  writeMetaI32(&sumOverflow, layout.numColumnsOffset, INT32_MAX);
  writeMetaI32(&sumOverflow, layout.numTagsOffset, 2);
  expectTableMetaDecodeFailure(sumOverflow);

  auto oversizedProduct = valid;
  writeMetaI32(&oversizedProduct, layout.numColumnsOffset, TSDB_MAX_COLUMNS);
  writeMetaI32(&oversizedProduct, layout.numTagsOffset, TSDB_MAX_TAGS);
  expectTableMetaDecodeFailure(oversizedProduct);

  auto truncatedCount = valid;
  truncatedCount.resize(layout.numColumnsOffset + sizeof(int32_t) - 1);
  setFrameLength(&truncatedCount);
  expectTableMetaDecodeFailure(truncatedCount);
}

TEST(td_msg_test, table_meta_rsp_public_decoder_rejects_invalid_fixed_strings) {
  const auto valid = makeProducerTableMetaFrame();
  const auto layout = describeProducerTableMetaFrame(valid);

  std::vector<const MetaStringField*> fields;
  for (const auto& field : layout.topNames) fields.push_back(&field);
  for (const auto& field : layout.schemaNames) fields.push_back(&field);
  for (const auto& field : layout.refNames) fields.push_back(&field);
  for (const auto& field : layout.seriesNames) fields.push_back(&field);
  for (const auto* field : fields) {
    auto oversized = valid;
    replaceString(&oversized, *field, field->destinationSize + 1, true);
    expectTableMetaDecodeFailure(oversized);

    auto missingNul = valid;
    missingNul[field->dataOffset + field->dataLength - 1] = 'x';
    expectTableMetaDecodeFailure(missingNul);
  }
}

TEST(td_msg_test, table_meta_rsp_public_decoder_rejects_invalid_reference_conditions) {
  const auto valid = makeProducerTableMetaFrame();
  const auto layout = describeProducerTableMetaFrame(valid);

  ASSERT_EQ(layout.refConditionLengthOffsets.size(), layout.refConditionBinaryLengths.size());
  for (size_t i = 0; i < layout.refConditionLengthOffsets.size(); ++i) {
    SCOPED_TRACE(i);
    const size_t lengthOffset = layout.refConditionLengthOffsets[i];
    const auto&  binaryLength = layout.refConditionBinaryLengths[i];

    auto negative = valid;
    writeMetaI32(&negative, lengthOffset, -1);
    expectTableMetaDecodeFailure(negative);

    auto lengthOverflow = valid;
    writeMetaI32(&lengthOverflow, lengthOffset, INT32_MAX);
    expectTableMetaDecodeFailure(lengthOverflow);

    auto binaryLengthOverflow = valid;
    replaceBytes(&binaryLengthOverflow, binaryLength.offset, binaryLength.width, {0xff, 0xff, 0xff, 0xff, 0x0f});
    expectTableMetaDecodeFailure(binaryLengthOverflow);

    auto mismatch = valid;
    writeMetaI32(&mismatch, lengthOffset, static_cast<int32_t>(binaryLength.value) + 1);
    expectTableMetaDecodeFailure(mismatch);

    auto truncated = valid;
    truncated.resize(binaryLength.offset + binaryLength.width);
    setFrameLength(&truncated);
    expectTableMetaDecodeFailure(truncated);
  }
}

TEST(td_msg_test, table_meta_rsp_public_decoder_rejects_invalid_series_conditions) {
  const auto valid = makeProducerTableMetaFrame();
  const auto layout = describeProducerTableMetaFrame(valid);

  ASSERT_EQ(layout.seriesConditionLengthOffsets.size(), layout.seriesConditionLengths.size());
  ASSERT_EQ(layout.seriesConditionLengthOffsets.size(), layout.seriesConditions.size());
  for (size_t i = 0; i < layout.seriesConditionLengthOffsets.size(); ++i) {
    SCOPED_TRACE(i);
    const size_t lengthOffset = layout.seriesConditionLengthOffsets[i];
    const auto&  encodedLength = layout.seriesConditionLengths[i];
    const auto&  condition = layout.seriesConditions[i];

    const auto malformedLengths = malformedVarints(valid, encodedLength, false);
    for (size_t caseIndex = 0; caseIndex < malformedLengths.size(); ++caseIndex) {
      SCOPED_TRACE(testing::Message() << "condition length case " << caseIndex);
      expectTableMetaDecodeFailure(malformedLengths[caseIndex]);
    }

    auto negative = valid;
    writeMetaI32(&negative, lengthOffset, -1);
    expectTableMetaDecodeFailure(negative);

    auto lengthOverflow = valid;
    writeMetaI32(&lengthOverflow, lengthOffset, INT32_MAX);
    expectTableMetaDecodeFailure(lengthOverflow);

    auto mismatch = valid;
    writeMetaI32(&mismatch, lengthOffset, static_cast<int32_t>(encodedLength.value) + 1);
    expectTableMetaDecodeFailure(mismatch);

    auto missingNul = valid;
    missingNul[condition.dataOffset + condition.dataLength - 1] = 'x';
    expectTableMetaDecodeFailure(missingNul);

    auto truncated = valid;
    truncated.resize(encodedLength.offset + encodedLength.width);
    setFrameLength(&truncated);
    expectTableMetaDecodeFailure(truncated);
  }
}

TEST(td_msg_test, table_meta_rsp_public_decoder_rejects_invalid_frame_and_optional_sections) {
  const auto valid = makeProducerTableMetaFrame();
  const auto layout = describeProducerTableMetaFrame(valid);

  auto negativeFrame = valid;
  negativeFrame.resize(valid.size() + 128, 0);
  writeMetaI32(&negativeFrame, 0, -1);
  expectTableMetaDecodeFailure(negativeFrame);

  auto beyondBufLen = valid;
  beyondBufLen.push_back(0);
  setFrameLength(&beyondBufLen);
  expectTableMetaDecodeFailure(beyondBufLen, static_cast<int32_t>(beyondBufLen.size() - 1));

  auto outerTrailing = valid;
  outerTrailing.push_back(0);
  expectTableMetaDecodeFailure(outerTrailing);

  for (const auto& section : layout.optionalSections) {
    if (section.end - section.start <= 1) continue;
    auto optionalTruncated = valid;
    optionalTruncated.resize(section.start + 1);
    setFrameLength(&optionalTruncated);
    expectTableMetaDecodeFailure(optionalTruncated);
  }

  auto sectionTrailing = valid;
  sectionTrailing.push_back(0);
  setFrameLength(&sectionTrailing);
  expectTableMetaDecodeFailure(sectionTrailing);
}

TEST(td_msg_test, create_stb_req_codec_rejects_overflow_num_parents) {
  // A corrupt/malicious buffer claims more parents than TSDB_MAX_VST_PARENTS.
  // The decoder must reject it rather than writing past parentSuids[]/parentStbFNames[].
  SVCreateStbReq req = {0};
  req.name = (char*)"1.test.vst_child";
  req.suid = 300;
  req.schemaRow.version = 1;
  req.schemaTag.version = 1;

  // Encode a valid req, then overwrite numParents on the wire with an oversized value.
  // Use the old-format encoder (no name suffix) so the layout after numParents is just
  // suids + own starts; we hand-forge a buffer with numParents = MAX+1 and that many suids.
  std::vector<uint8_t> buf(4096, 0);
  SEncoder encoder = {0};
  tEncoderInit(&encoder, buf.data(), (int32_t)buf.size());
  ASSERT_EQ(tStartEncode(&encoder), 0);
  ASSERT_EQ(tEncodeCStr(&encoder, req.name), 0);
  ASSERT_EQ(tEncodeI64(&encoder, req.suid), 0);
  ASSERT_EQ(tEncodeI8(&encoder, req.rollup), 0);
  ASSERT_EQ(tEncodeSSchemaWrapper(&encoder, &req.schemaRow), 0);
  ASSERT_EQ(tEncodeSSchemaWrapper(&encoder, &req.schemaTag), 0);
  ASSERT_EQ(tEncodeI32(&encoder, req.alterOriDataLen), 0);
  ASSERT_EQ(tEncodeI8(&encoder, req.source), 0);
  ASSERT_EQ(tEncodeI8(&encoder, req.colCmpred), 0);
  ASSERT_EQ(tEncodeI32v(&encoder, req.colCmpr.nCols), 0);
  ASSERT_EQ(tEncodeI32v(&encoder, req.colCmpr.version), 0);
  ASSERT_EQ(tEncodeI64(&encoder, req.keep), 0);
  ASSERT_EQ(tEncodeI8(&encoder, 0), 0);  // no ext schema
  ASSERT_EQ(tEncodeI8(&encoder, req.virtualStb), 0);
  ASSERT_EQ(tEncodeI64v(&encoder, req.ownerId), 0);
  ASSERT_EQ(tEncodeI8(&encoder, req.secureDelete), 0);
  ASSERT_EQ(tEncodeI8(&encoder, req.securityLevel), 0);
  int8_t bogusNumParents = TSDB_MAX_VST_PARENTS + 1;
  ASSERT_EQ(tEncodeI8(&encoder, bogusNumParents), 0);
  for (int32_t i = 0; i < bogusNumParents; ++i) {
    ASSERT_EQ(tEncodeI64(&encoder, (int64_t)(1000 + i)), 0);
  }
  ASSERT_EQ(tEncodeI16(&encoder, 1), 0);
  ASSERT_EQ(tEncodeI16(&encoder, 1), 0);
  tEndEncode(&encoder);
  int32_t size = encoder.pos;
  tEncoderClear(&encoder);
  ASSERT_GT(size, 0);

  SVCreateStbReq out = {0};
  SDecoder       decoder = {0};
  tDecoderInit(&decoder, buf.data(), size);
  // Must fail cleanly (non-zero), not corrupt memory.
  ASSERT_NE(tDecodeSVCreateStbReq(&decoder, &out), 0);
  tDecoderClear(&decoder);
}

namespace {

// tStartEncode() on a non-NULL buffer links an SEncoderNode onto encoder.mList, and only
// tEncoderClear() frees it. Tying that cleanup to the encoder's lifetime keeps every early return
// of forgeCheckColRefReq() — including any added later — from leaking a node.
struct EncoderScope {
  SEncoder* pEncoder;

  explicit EncoderScope(SEncoder* pEncoder) : pEncoder(pEncoder) {}
  ~EncoderScope() { tEncoderClear(pEncoder); }

  // Exclusive ownership: tEncoderClear() frees the SEncoderNode and memsets the encoder, so a copy
  // would free the same node a second time (double free). A move is just as unsafe — the moved-from
  // guard keeps the same pEncoder and would clear it again at its own destruction.
  EncoderScope(const EncoderScope&) = delete;
  EncoderScope& operator=(const EncoderScope&) = delete;
  EncoderScope(EncoderScope&&) = delete;
  EncoderScope& operator=(EncoderScope&&) = delete;
};

// Forge an SMndCheckColRefReq buffer carrying an arbitrarily long tbFName/colName.
// tEncodeCStr() writes whatever strlen() reports, so this lets the decoder be exercised with
// input that no well-behaved producer would ever emit.
//
// The buffer is sized from the exact worst-case wire layout, so the helper can never fail on
// capacity regardless of the caller's strings. The encode steps use EXPECT_* (ASSERT_* cannot be
// used in a non-void function) so a codec regression surfaces here instead of silently producing a
// malformed buffer that the decoder test would misread as "correctly rejected".
std::vector<uint8_t> forgeCheckColRefReq(const std::string& tbFName, int16_t colId, const std::string& colName) {
  // Worst case, item by item:
  //  - tStartEncode() reserves a fixed sizeof(int32_t) block-length prefix (not a varint),
  //  - each tEncodeCStr() writes a U32v length prefix of at most 5 bytes plus strlen() + 1 bytes,
  //    the terminating '\0' included,
  //  - tEncodeI16() writes sizeof(int16_t).
  // tEndEncode() rewrites the block prefix in place, so it adds nothing to the total.
  const size_t         cap = tbFName.size() + colName.size() + sizeof(int32_t) + 2 * (5 + 1) + sizeof(int16_t);
  std::vector<uint8_t> buf(cap, 0);
  SEncoder             encoder = {0};
  tEncoderInit(&encoder, buf.data(), (int32_t)buf.size());
  EncoderScope guard(&encoder);
  // Bail out with an empty buffer on failure. The callers guard with ASSERT_FALSE(buf.empty()), so
  // a codec regression still surfaces as a test failure instead of silently producing a malformed
  // buffer that the decoder test would misread as "correctly rejected".
  int32_t rc = tStartEncode(&encoder);
  EXPECT_EQ(rc, 0);
  if (rc != 0) return {};
  rc = tEncodeCStr(&encoder, tbFName.c_str());
  EXPECT_EQ(rc, 0);
  if (rc != 0) return {};
  rc = tEncodeI16(&encoder, colId);
  EXPECT_EQ(rc, 0);
  if (rc != 0) return {};
  rc = tEncodeCStr(&encoder, colName.c_str());
  EXPECT_EQ(rc, 0);
  if (rc != 0) return {};
  tEndEncode(&encoder);
  EXPECT_GT(encoder.pos, 0);  // tEndEncode writes the length prefix, so pos covers it
  if (encoder.pos <= 0) return {};
  buf.resize((size_t)encoder.pos);
  return buf;
}

int32_t decodeForgedCheckColRefReq(const std::vector<uint8_t>& buf) {
  SMndCheckColRefReq out = {0};
  return tDeserializeSMndCheckColRefReq(const_cast<uint8_t*>(buf.data()), (int32_t)buf.size(), &out);
}

}  // namespace

TEST(td_msg_test, check_col_ref_req_codec_roundtrip) {
  SMndCheckColRefReq req = {0};
  tstrncpy(req.tbFName, "1.test.vst_child", sizeof(req.tbFName));
  req.colId = 7;
  tstrncpy(req.colName, "ref_tag", sizeof(req.colName));

  int32_t size = tSerializeSMndCheckColRefReq(NULL, 0, &req);
  ASSERT_GT(size, 0);

  std::vector<uint8_t> buf(size, 0);
  ASSERT_EQ(tSerializeSMndCheckColRefReq(buf.data(), size, &req), size);

  SMndCheckColRefReq out = {0};
  ASSERT_EQ(tDeserializeSMndCheckColRefReq(buf.data(), size, &out), 0);
  ASSERT_STREQ(out.tbFName, req.tbFName);
  ASSERT_EQ(out.colId, req.colId);
  ASSERT_STREQ(out.colName, req.colName);
}

TEST(td_msg_test, check_col_ref_req_codec_accepts_longest_fitting_names) {
  // tbFName[]/colName[] are fixed-size arrays, so the longest encodable name is capacity - 1
  // characters plus the terminating NUL. The capacity check must keep accepting that legitimate
  // maximum: an off-by-one there would silently break RENAME COLUMN/TAG for long names.
  SMndCheckColRefReq req = {0};
  std::string         maxTb(TSDB_TABLE_FNAME_LEN - 1, 't');
  std::string         maxCol(TSDB_COL_NAME_LEN - 1, 'c');
  tstrncpy(req.tbFName, maxTb.c_str(), sizeof(req.tbFName));
  req.colId = 1;
  tstrncpy(req.colName, maxCol.c_str(), sizeof(req.colName));

  int32_t size = tSerializeSMndCheckColRefReq(NULL, 0, &req);
  ASSERT_GT(size, 0);
  std::vector<uint8_t> buf(size, 0);
  ASSERT_EQ(tSerializeSMndCheckColRefReq(buf.data(), size, &req), size);

  SMndCheckColRefReq out = {0};
  ASSERT_EQ(tDeserializeSMndCheckColRefReq(buf.data(), size, &out), 0);
  ASSERT_EQ((int32_t)strlen(out.tbFName), TSDB_TABLE_FNAME_LEN - 1);
  ASSERT_EQ((int32_t)strlen(out.colName), TSDB_COL_NAME_LEN - 1);
}

TEST(td_msg_test, check_col_ref_req_codec_rejects_oversized_col_name) {
  // mndProcessCheckColRefReq builds SMndCheckColRefReq on the stack, so a message whose colName
  // does not fit colName[] must be rejected rather than overflowing the stack frame.
  std::vector<uint8_t> buf = forgeCheckColRefReq("1.test.tb", 1, std::string(TSDB_COL_NAME_LEN + 512, 'x'));
  ASSERT_FALSE(buf.empty());
  ASSERT_NE(decodeForgedCheckColRefReq(buf), 0);
}

TEST(td_msg_test, check_col_ref_req_codec_rejects_oversized_tb_fname) {
  // Same for tbFName[], which is decoded first.
  std::vector<uint8_t> buf = forgeCheckColRefReq(std::string(TSDB_TABLE_FNAME_LEN + 512, 't'), 1, "c");
  ASSERT_FALSE(buf.empty());
  ASSERT_NE(decodeForgedCheckColRefReq(buf), 0);
}

TEST(td_msg_test, check_col_ref_req_codec_rejects_col_name_exactly_at_capacity) {
  // The terminating NUL has to fit too, so a string of exactly sizeof(colName) bytes is still one
  // byte too long. This pins the boundary of the capacity check.
  std::vector<uint8_t> buf = forgeCheckColRefReq("1.test.tb", 1, std::string(TSDB_COL_NAME_LEN, 'y'));
  ASSERT_FALSE(buf.empty());
  ASSERT_NE(decodeForgedCheckColRefReq(buf), 0);
}

namespace {

// Forge a message whose only field carries the empty encoding that tEncodeCStr(NULL) emits: a zero
// U32v length prefix and no payload. One sentinel byte that does not belong to the message is kept
// right after the body, so a decoder that reads the terminator from the one-past-end pointer that
// tDecodeCStrAndLen() used to return for that encoding picks the sentinel up instead of producing
// an empty string. buf.size() - 1 is the message length.
std::vector<uint8_t> forgeEmptyCStrMessage(uint8_t sentinel) {
  // tStartEncode() reserves a fixed sizeof(int32_t) block-length prefix, tEncodeCStr(NULL) writes a
  // single-byte U32v zero, and the last byte is the sentinel the encoder never touches.
  const int32_t        bodyLen = (int32_t)sizeof(int32_t) + 1;
  std::vector<uint8_t> buf((size_t)bodyLen + 1, sentinel);
  SEncoder             encoder = {0};
  tEncoderInit(&encoder, buf.data(), (int32_t)buf.size());
  EncoderScope guard(&encoder);
  int32_t      rc = tStartEncode(&encoder);
  EXPECT_EQ(rc, 0);
  if (rc != 0) return {};
  rc = tEncodeCStr(&encoder, NULL);
  EXPECT_EQ(rc, 0);
  if (rc != 0) return {};
  tEndEncode(&encoder);
  EXPECT_EQ(encoder.pos, bodyLen);
  if (encoder.pos != bodyLen) return {};
  return buf;
}

}  // namespace

TEST(td_msg_test, empty_cstr_encoding_decodes_as_empty_string) {
  // A borrowed pointer or a len + 1 copy must never read the byte that follows the message body.
  std::vector<uint8_t> buf = forgeEmptyCStrMessage(0xAB);
  ASSERT_FALSE(buf.empty());
  const int32_t msgLen = (int32_t)buf.size() - 1;

  {
    SDecoder decoder = {0};
    tDecoderInit(&decoder, buf.data(), msgLen);
    ASSERT_EQ(tStartDecode(&decoder), 0);
    char*    str = NULL;
    uint32_t len = 0;
    ASSERT_EQ(tDecodeCStrAndLen(&decoder, &str, &len), 0);
    ASSERT_EQ(len, 0u);
    ASSERT_NE(str, nullptr);
    ASSERT_EQ(str[0], '\0');  // must not be the 0xAB sentinel
    tDecoderClear(&decoder);
  }

  {
    SDecoder decoder = {0};
    tDecoderInit(&decoder, buf.data(), msgLen);
    ASSERT_EQ(tStartDecode(&decoder), 0);
    char* borrowed = (char*)0x1;
    ASSERT_EQ(tDecodeCStr(&decoder, &borrowed), 0);
    ASSERT_STREQ(borrowed, "");
    tDecoderClear(&decoder);
  }

  {
    SDecoder decoder = {0};
    tDecoderInit(&decoder, buf.data(), msgLen);
    ASSERT_EQ(tStartDecode(&decoder), 0);
    char dst[8];
    memset(dst, 0xCD, sizeof(dst));
    ASSERT_EQ(tDecodeCStrToN(&decoder, dst, sizeof(dst)), 0);
    ASSERT_STREQ(dst, "");
    ASSERT_EQ(dst[0], '\0');  // the sentinel must not leak into the destination
    tDecoderClear(&decoder);
  }
}

TEST(td_msg_test, cstr_alloc_requires_terminator_in_payload) {
  // tDecodeCStrAlloc hands the buffer to strlen/%s consumers, so a payload whose last byte is not
  // '\0' must be rejected instead of decoded into an unterminated allocation (CWE-125).
  std::vector<uint8_t> buf(64, 0);
  SEncoder             encoder = {0};
  tEncoderInit(&encoder, buf.data(), (int32_t)buf.size());
  EncoderScope guard(&encoder);
  ASSERT_EQ(tStartEncode(&encoder), 0);

  const char unterminated[] = {'a', 'b', 'c'};  // wire length 3, no trailing '\0'
  ASSERT_EQ(tEncodeBinary(&encoder, (const uint8_t*)unterminated, 3), 0);
  int32_t rcTerminated = tEncodeCStr(&encoder, "ok");

  ASSERT_EQ(rcTerminated, 0);
  tEndEncode(&encoder);
  const int32_t msgLen = encoder.pos;

  {
    SDecoder decoder = {0};
    tDecoderInit(&decoder, buf.data(), msgLen);
    ASSERT_EQ(tStartDecode(&decoder), 0);
    char* out = (char*)0x1;
    ASSERT_EQ(tDecodeCStrAlloc(&decoder, &out), TSDB_CODE_INVALID_MSG);
    ASSERT_EQ(out, nullptr);  // nothing usable may escape on the rejection path

    // The field itself was consumed; the following, properly terminated blob still decodes.
    char* ok = NULL;
    ASSERT_EQ(tDecodeCStrAlloc(&decoder, &ok), 0);
    ASSERT_NE(ok, nullptr);
    ASSERT_STREQ(ok, "ok");
    taosMemoryFree(ok);
    tDecoderClear(&decoder);
  }
}

TEST(td_msg_test, cstr_alloc_accepts_terminated_payload) {
  std::vector<uint8_t> buf(64, 0);
  SEncoder             encoder = {0};
  tEncoderInit(&encoder, buf.data(), (int32_t)buf.size());
  EncoderScope guard(&encoder);
  ASSERT_EQ(tStartEncode(&encoder), 0);
  ASSERT_EQ(tEncodeCStr(&encoder, "hello"), 0);
  tEndEncode(&encoder);
  const int32_t msgLen = encoder.pos;

  SDecoder decoder = {0};
  tDecoderInit(&decoder, buf.data(), msgLen);
  ASSERT_EQ(tStartDecode(&decoder), 0);
  char* out = NULL;
  ASSERT_EQ(tDecodeCStrAlloc(&decoder, &out), 0);
  ASSERT_NE(out, nullptr);
  ASSERT_STREQ(out, "hello");
  taosMemoryFree(out);
  tDecoderClear(&decoder);
}

TEST(td_msg_test, get_user_whitelist_req_rejects_empty_user) {
  // mndProcessGetUserWhiteListReq logs wlReq.user and looks the user up with it, so the payload has
  // to carry its NUL terminator; the empty encoding (no payload at all) is rejected outright.
  std::vector<uint8_t> buf = forgeEmptyCStrMessage(0xAB);
  ASSERT_FALSE(buf.empty());

  SGetUserWhiteListReq req = {0};
  ASSERT_NE(tDeserializeSGetUserWhiteListReq(buf.data(), (int32_t)buf.size() - 1, &req), 0);
}

TEST(td_msg_test, get_user_auth_rsp_rejects_empty_owned_db_key) {
  // taosHashPut() copies keyLen + 1 bytes; an empty db key would copy the byte after the message.
  SGetUserAuthRsp rsp = {0};
  rsp.ownedDbs =
      taosHashInit(1, taosGetDefaultHashFunction(TSDB_DATA_TYPE_VARCHAR), false, HASH_ENTRY_LOCK);
  ASSERT_NE(rsp.ownedDbs, nullptr);
  const char key[] = "d";
  ASSERT_EQ(taosHashPut(rsp.ownedDbs, key, sizeof(key), NULL, 0), 0);

  std::vector<uint8_t> buf(4096, 0x5A);
  int32_t              len = tSerializeSGetUserAuthRsp(buf.data(), (int32_t)buf.size(), &rsp);
  tFreeSGetUserAuthRsp(&rsp);
  ASSERT_GT(len, 3);
  // The owned-db list is the last section: [nOwnedDbs U32v][keyLen U32v]['d']['\0'].
  ASSERT_EQ(buf[len - 2], 'd');
  ASSERT_EQ(buf[len - 1], '\0');
  // Zero only the keyLen prefix and keep the whole message: shortening the buffer would make
  // tStartDecode() fail with TSDB_CODE_OUT_OF_RANGE before the key length is even inspected.
  // The exact code is asserted below on purpose: this pins that the empty-key guard, and not a
  // later bounds/length check, is what rejects the message.
  buf[len - 3] = 0;

  SGetUserAuthRsp decoded = {0};
  ASSERT_EQ(tDeserializeSGetUserAuthRsp(buf.data(), len, &decoded), TSDB_CODE_INVALID_MSG);
  // Safety property itself: nothing may be inserted into the hash on the rejection path, so no
  // nameless key (and no copy of the byte after the message) ever reaches the map.
  ASSERT_EQ(taosHashGetSize(decoded.ownedDbs), 0);
  tFreeSGetUserAuthRsp(&decoded);
}

class SubmitRawDecodeTest : public testing::Test {
 protected:
  SDecoder    decoder_ = {};
  SSubmitReq2 decoded_ = {};
  SArray*     raw_ = nullptr;

  void TearDown() override {
    tDestroySubmitReq(&decoded_, TSDB_MSG_FLG_DECODE);
    tDecoderClear(&decoder_);
    taosArrayDestroy(raw_);
  }

  void encode(std::vector<uint8_t>& bytes, int32_t flags, bool create) {
    SEncoder encoder = {};
    tEncoderInit(&encoder, bytes.data(), bytes.size());
    ASSERT_EQ(0, tStartEncode(&encoder));
    ASSERT_EQ(0, tEncodeU64v(&encoder, 2));
    for (int i = 0; i < 2; ++i) {
      ASSERT_EQ(0, tStartEncode(&encoder));
      ASSERT_EQ(0, tEncodeI32v(&encoder, i == 0 ? flags : 0));
      if (i == 0 && create) {
        SSchema schema = {};
        schema.type = TSDB_DATA_TYPE_TIMESTAMP;
        schema.bytes = sizeof(int64_t);
        SVCreateTbReq req = {};
        req.name = (char*)"submit_raw";
        req.type = TSDB_NORMAL_TABLE;
        req.ntb.schemaRow.nCols = 1;
        req.ntb.schemaRow.pSchema = &schema;
        ASSERT_EQ(0, tEncodeSVCreateTbReq(&encoder, &req));
      }
      ASSERT_EQ(0, tEncodeI64(&encoder, 123 + i));
      ASSERT_EQ(0, tEncodeI64(&encoder, 456 + i));
      ASSERT_EQ(0, tEncodeI32v(&encoder, 7));
      ASSERT_EQ(0, tEncodeU64v(&encoder, 0));  // Empty row/column array.
      ASSERT_EQ(0, tEncodeI64(&encoder, 987654321));
      tEndEncode(&encoder);
    }
    tEndEncode(&encoder);
    bytes.resize(encoder.pos);
    tEncoderClear(&encoder);
  }
};

TEST_F(SubmitRawDecodeTest, HeaderRewritePreservesFlagsPayloadAndFollowingTable) {
  // Each entry exercises a different valid I32 varint width, including reserved
  // high bits that must survive the raw copy even though flags stores only 8 bits.
  const int32_t flags[] = {1, 0x201, 0x4001, 0x200001, 0x10000001};
  for (bool create : {false, true}) {
    for (bool column : {false, true}) {
      for (int width = 1; width <= 5; ++width) {
        SCOPED_TRACE(testing::Message() << "create=" << create << " column=" << column << " width=" << width);
        int32_t encodedFlags = flags[width - 1];
        if (!create) encodedFlags &= ~SUBMIT_REQ_AUTO_CREATE_TABLE;
        if (column) encodedFlags |= SUBMIT_REQ_COLUMN_DATA_FORMAT;
        std::vector<uint8_t> bytes(1024);
        encode(bytes, encodedFlags, create);
        ASSERT_FALSE(HasFatalFailure());
        const auto original = bytes;
        raw_ = taosArrayInit(2, sizeof(void*));
        ASSERT_NE(nullptr, raw_);
        tDecoderInit(&decoder_, bytes.data(), bytes.size());
        ASSERT_EQ(0, tDecodeSubmitReq(&decoder_, &decoded_, raw_));
        ASSERT_EQ(2u, taosArrayGetSize(raw_));
        ASSERT_EQ(2u, taosArrayGetSize(decoded_.aSubmitTbData));
        auto*    first = static_cast<uint8_t*>(taosArrayGetP(raw_, 0));
        auto*    second = static_cast<uint8_t*>(taosArrayGetP(raw_, 1));
        uint32_t length = 0;
        memcpy(&length, first, sizeof(length));
        EXPECT_EQ(26u + width, length);  // suid + uid + sver + count + ctime + flags.
        EXPECT_EQ(second, first + sizeof(length) + length);
        EXPECT_EQ(0, memcmp(second, original.data() + (second - bytes.data()), 31));
        // Compare the untouched payload, not the removed CREATE TABLE bytes.
        EXPECT_EQ(0, memcmp(first + sizeof(length) + width, original.data() + (second - bytes.data()) - 26, 26));
        SDecoder rawDecoder = {};
        tDecoderInit(&rawDecoder, first + sizeof(length), length);
        int32_t rawFlags = 0;
        EXPECT_EQ(0, tDecodeI32v(&rawDecoder, &rawFlags));
        EXPECT_EQ(encodedFlags, rawFlags);
        tDecoderClear(&rawDecoder);
        if (!create) EXPECT_EQ(original, bytes);
        auto* tb = static_cast<SSubmitTbData*>(taosArrayGet(decoded_.aSubmitTbData, 0));
        EXPECT_EQ(123, tb->suid);
        EXPECT_EQ(456, tb->uid);
        EXPECT_EQ(create, tb->pCreateTbReq != nullptr);
        tDestroySubmitReq(&decoded_, TSDB_MSG_FLG_DECODE);
        tDecoderClear(&decoder_);
        taosArrayDestroy(raw_);
        raw_ = nullptr;
      }
    }
  }
}

TEST_F(SubmitRawDecodeTest, DecodeWithoutRawListLeavesInputUnchanged) {
  std::vector<uint8_t> bytes(1024);
  encode(bytes, SUBMIT_REQ_AUTO_CREATE_TABLE | (SUBMIT_REQUEST_VERSION << 8), true);
  ASSERT_FALSE(HasFatalFailure());
  const auto original = bytes;
  tDecoderInit(&decoder_, bytes.data(), bytes.size());
  ASSERT_EQ(0, tDecodeSubmitReq(&decoder_, &decoded_, nullptr));
  ASSERT_EQ(2u, taosArrayGetSize(decoded_.aSubmitTbData));
  EXPECT_EQ(original, bytes);
}

void processCommandArgs(int argc, char** argv) {
  for (int i = 1; i < argc; ++i) {
    if (string(argv[i]) == "--output-config") {
      string configFile = (i + 1 < argc) ? argv[++i] : "./msgTypeTable.ini";
      generateConfigFile(configFile);
      exit(0);
    }
  }
}

TEST(td_msg_test, destroy_sv_create_tb_req_frees_tag_ref) {
  SVCreateTbReq req = {0};
  req.type = TSDB_VIRTUAL_CHILD_TABLE;
  req.colRef.nCols = 1;
  req.colRef.pColRef = (SColRef*)taosMemoryCalloc(1, sizeof(SColRef));
  ASSERT_NE(req.colRef.pColRef, nullptr);
  req.colRef.pColRef[0].filterCondJson = taosStrdup("FILTER_COND");
  ASSERT_NE(req.colRef.pColRef[0].filterCondJson, nullptr);
  req.colRef.pColRef[0].filterCondLen = (int32_t)strlen(req.colRef.pColRef[0].filterCondJson);
  req.colRef.nTagRefs = 2;
  req.colRef.pTagRef = (SColRef*)taosMemoryCalloc(2, sizeof(SColRef));
  ASSERT_NE(req.colRef.pTagRef, nullptr);

  req.colRef.pTagRef[0].hasRef = true;
  req.colRef.pTagRef[0].id = 1;

  tdDestroySVCreateTbReq(&req);

  ASSERT_EQ(req.colRef.pColRef, nullptr);
  ASSERT_EQ(req.colRef.pTagRef, nullptr);
}

static int32_t encodeCreateTbBatchWithMissingSecondReq(void* buf, int32_t bufLen) {
  SSchema schema = {0};
  schema.type = TSDB_DATA_TYPE_TIMESTAMP;
  schema.bytes = sizeof(int64_t);

  SVCreateTbReq req = {0};
  req.name = (char*)"t0";
  req.type = TSDB_NORMAL_TABLE;
  req.ntb.schemaRow.nCols = 1;
  req.ntb.schemaRow.pSchema = &schema;

  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  len = -1;
  tEncoderInit(&encoder, (uint8_t*)buf, bufLen);

  if ((code = tStartEncode(&encoder)) != 0) goto _exit;
  if ((code = tEncodeI32v(&encoder, 2)) != 0) goto _exit;
  if ((code = tEncodeSVCreateTbReq(&encoder, &req)) != 0) goto _exit;

  tEndEncode(&encoder);
  len = encoder.pos;

_exit:
  tEncoderClear(&encoder);
  return code == 0 ? len : -1;
}

TEST(td_msg_test, decode_sv_create_tb_batch_req_cleans_partial_requests) {
  int32_t capacity = encodeCreateTbBatchWithMissingSecondReq(NULL, 0);
  ASSERT_GT(capacity, 0);

  std::vector<char> buf(capacity, 0);
  int32_t           size = encodeCreateTbBatchWithMissingSecondReq(buf.data(), capacity);
  ASSERT_GT(size, 0);

  SVCreateTbBatchReq req = {0};
  SDecoder            decoder = {0};
  tDecoderInit(&decoder, (uint8_t*)buf.data(), size);
  ASSERT_NE(tDecodeSVCreateTbBatchReq(&decoder, &req), 0);
  tDecoderClear(&decoder);
}

// GHSA-hr67-c6c8-mwpx / TD-SEC-2026-032: tDecoderMalloc must reject sizes that would truncate
// (int32 width) or wrap instead of handing back a small allocation that the caller then writes
// with the original (larger) count -- that is a heap overflow. A negative count (zigzag-decoded
// from the wire) must be rejected too.
TEST(td_msg_test, decoder_malloc_rejects_truncated_and_negative_sizes) {
  SDecoder decoder = {0};
  tDecoderInit(&decoder, (uint8_t*)"", 0);

  // (int64_t)count * sizeof(T) overflowing the int32 width must be rejected.
  ASSERT_EQ(tDecoderMalloc(&decoder, (int64_t)INT32_MAX + 1), nullptr);
  // A negative size must be rejected.
  ASSERT_EQ(tDecoderMalloc(&decoder, -1), nullptr);
  // size == 0 stays accepted (zero-element wrapper) and must not crash.
  ASSERT_NE(tDecoderMalloc(&decoder, 0), nullptr);

  tDecoderClear(&decoder);
}

// GHSA-hr67-c6c8-mwpx / TD-SEC-2026-032: a batch create-table request carrying a huge nReqs must
// fail cleanly (no truncated allocation, no heap overflow). The count is decoded as a zigzag
// variant i32; nReqs * sizeof(SVCreateTbReq) used to overflow int32 and hand back a tiny
// allocation that the per-request loop then overflowed.
TEST(td_msg_test, decode_sv_create_tb_batch_req_rejects_overflowing_n_reqs) {
  // Encode a batch header whose nReqs (zigzag i32) decodes to a huge positive count.
  std::vector<uint8_t> buf(64, 0);
  SEncoder             encoder = {0};
  tEncoderInit(&encoder, buf.data(), (int32_t)buf.size());
  ASSERT_EQ(tStartEncode(&encoder), 0);
  // 2^30 encoded as zigzag i32 (fits the variant form; decodes to 0x40000000 = 2^30).
  int32_t hugeNReqs = (int32_t)(1u << 30);
  ASSERT_EQ(tEncodeI32v(&encoder, hugeNReqs), 0);
  tEndEncode(&encoder);
  int32_t size = encoder.pos;
  tEncoderClear(&encoder);

  SVCreateTbBatchReq req = {0};
  SDecoder           decoder = {0};
  tDecoderInit(&decoder, buf.data(), size);
  // Must fail, not allocate a truncated buffer and overflow.
  ASSERT_NE(tDecodeSVCreateTbBatchReq(&decoder, &req), 0);
  tDecoderClear(&decoder);
}

static int32_t encodeCreateTbReqWithMissingSecondColCmpr(void* buf, int32_t bufLen) {
  SSchema schema[2] = {};
  schema[0].type = TSDB_DATA_TYPE_TIMESTAMP;
  schema[0].bytes = sizeof(int64_t);
  schema[1].type = TSDB_DATA_TYPE_INT;
  schema[1].bytes = sizeof(int32_t);

  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  len = -1;
  tEncoderInit(&encoder, (uint8_t*)buf, bufLen);

  if ((code = tStartEncode(&encoder)) != 0) goto _exit;
  if ((code = tEncodeI32v(&encoder, 0)) != 0) goto _exit;
  if ((code = tEncodeCStr(&encoder, "t0")) != 0) goto _exit;
  if ((code = tEncodeI64(&encoder, 1)) != 0) goto _exit;
  if ((code = tEncodeI64(&encoder, 0)) != 0) goto _exit;
  if ((code = tEncodeI32(&encoder, 0)) != 0) goto _exit;
  if ((code = tEncodeI8(&encoder, TSDB_NORMAL_TABLE)) != 0) goto _exit;
  if ((code = tEncodeI32(&encoder, 0)) != 0) goto _exit;
  if ((code = tEncodeI32v(&encoder, 2)) != 0) goto _exit;
  if ((code = tEncodeI32v(&encoder, 7)) != 0) goto _exit;
  if ((code = tEncodeSSchema(&encoder, schema)) != 0) goto _exit;
  if ((code = tEncodeSSchema(&encoder, schema + 1)) != 0) goto _exit;
  if ((code = tEncodeI32(&encoder, 0)) != 0) goto _exit;
  if ((code = tEncodeI32v(&encoder, 2)) != 0) goto _exit;
  if ((code = tEncodeI32v(&encoder, 1)) != 0) goto _exit;
  if ((code = tEncodeI16v(&encoder, 0)) != 0) goto _exit;
  if ((code = tEncodeU32(&encoder, 1)) != 0) goto _exit;

  tEndEncode(&encoder);
  len = encoder.pos;

_exit:
  tEncoderClear(&encoder);
  return code == 0 ? len : -1;
}

TEST(td_msg_test, decode_sv_create_tb_req_cleans_incomplete_col_cmpr) {
  int32_t capacity = encodeCreateTbReqWithMissingSecondColCmpr(NULL, 0);
  ASSERT_GT(capacity, 0);

  std::vector<char> buf(capacity, 0);
  int32_t           size = encodeCreateTbReqWithMissingSecondColCmpr(buf.data(), capacity);
  ASSERT_GT(size, 0);

  SVCreateTbReq req = {0};
  SDecoder      decoder = {0};
  tDecoderInit(&decoder, (uint8_t*)buf.data(), size);
  ASSERT_NE(tDecodeSVCreateTbReq(&decoder, &req), 0);
  ASSERT_EQ(req.colCmpr.pColCmpr, nullptr);
  tDecoderClear(&decoder);
}

static int32_t encodeOldSColRef(SEncoder* pEncoder, int16_t id, const char* db, const char* tb, const char* col) {
  if (tEncodeI8(pEncoder, true) != 0) return -1;
  if (tEncodeI16v(pEncoder, id) != 0) return -1;
  if (tEncodeCStr(pEncoder, db) != 0) return -1;
  if (tEncodeCStr(pEncoder, tb) != 0) return -1;
  if (tEncodeCStr(pEncoder, col) != 0) return -1;
  return 0;
}

static int32_t encodeOldSColRefWrapper(void* buf, int32_t bufLen) {
  SEncoder encoder = {0};
  tEncoderInit(&encoder, (uint8_t*)buf, bufLen);

  if (tEncodeI32v(&encoder, 2) != 0) return -1;
  if (tEncodeI32v(&encoder, 7) != 0) return -1;
  if (encodeOldSColRef(&encoder, 10, "old_db0", "old_tb0", "old_col0") != 0) return -1;
  if (encodeOldSColRef(&encoder, 11, "old_db1", "old_tb1", "old_col1") != 0) return -1;
  if (tEncodeI32v(&encoder, 1) != 0) return -1;
  if (encodeOldSColRef(&encoder, 12, "old_tag_db", "old_tag_tb", "old_tag") != 0) return -1;

  int32_t len = encoder.pos;
  tEncoderClear(&encoder);
  return len;
}

TEST(td_msg_test, decode_old_scol_ref_wrapper_defaults_federated_fields) {
  int32_t size = encodeOldSColRefWrapper(NULL, 0);
  ASSERT_GT(size, 0);

  std::vector<char> buf(size, 0);
  ASSERT_EQ(encodeOldSColRefWrapper(buf.data(), size), size);

  SColRefWrapper out = {0};
  SDecoder       decoder = {0};
  tDecoderInit(&decoder, (uint8_t*)buf.data(), size);
  ASSERT_EQ(tDecodeSColRefWrapperEx(&decoder, &out), 0);
  tDecoderClear(&decoder);

  ASSERT_EQ(out.nCols, 2);
  ASSERT_EQ(out.version, 7);
  ASSERT_NE(out.pColRef, nullptr);
  ASSERT_EQ(out.pColRef[0].id, 10);
  ASSERT_STREQ(out.pColRef[0].refDbName, "old_db0");
  ASSERT_STREQ(out.pColRef[0].refTableName, "old_tb0");
  ASSERT_STREQ(out.pColRef[0].refColName, "old_col0");
  ASSERT_EQ(out.pColRef[0].refType, 0);
  ASSERT_STREQ(out.pColRef[0].refSourceName, "");
  ASSERT_STREQ(out.pColRef[0].refSchemaName, "");
  ASSERT_EQ(out.pColRef[0].tagCondLen, 0);
  ASSERT_EQ(out.pColRef[0].tagCondJson, nullptr);
  ASSERT_EQ(out.pColRef[0].filterCondLen, 0);
  ASSERT_EQ(out.pColRef[0].filterCondJson, nullptr);

  ASSERT_EQ(out.pColRef[1].id, 11);
  ASSERT_STREQ(out.pColRef[1].refDbName, "old_db1");
  ASSERT_STREQ(out.pColRef[1].refTableName, "old_tb1");
  ASSERT_STREQ(out.pColRef[1].refColName, "old_col1");
  ASSERT_EQ(out.pColRef[1].refType, 0);
  ASSERT_STREQ(out.pColRef[1].refSourceName, "");
  ASSERT_STREQ(out.pColRef[1].refSchemaName, "");

  ASSERT_EQ(out.nTagRefs, 1);
  ASSERT_NE(out.pTagRef, nullptr);
  ASSERT_EQ(out.pTagRef[0].id, 12);
  ASSERT_STREQ(out.pTagRef[0].refDbName, "old_tag_db");
  ASSERT_STREQ(out.pTagRef[0].refTableName, "old_tag_tb");
  ASSERT_STREQ(out.pTagRef[0].refColName, "old_tag");
  ASSERT_EQ(out.pTagRef[0].refType, 0);
  ASSERT_STREQ(out.pTagRef[0].refSourceName, "");
  ASSERT_STREQ(out.pTagRef[0].refSchemaName, "");

  tFreeSColRefArray(out.pColRef, out.nCols);
  tFreeSColRefArray(out.pTagRef, out.nTagRefs);
  taosMemoryFree(out.pColRef);
  taosMemoryFree(out.pTagRef);
}

TEST(td_msg_test, scol_ref_wrapper_roundtrips_federated_fields_at_tail) {
  SColRefWrapper in = {0};
  in.nCols = 1;
  in.version = 9;
  in.pColRef = (SColRef*)taosMemoryCalloc(1, sizeof(SColRef));
  ASSERT_NE(in.pColRef, nullptr);
  in.pColRef[0].hasRef = true;
  in.pColRef[0].id = 20;
  in.pColRef[0].refType = 1;
  tstrncpy(in.pColRef[0].refSourceName, "src0", sizeof(in.pColRef[0].refSourceName));
  tstrncpy(in.pColRef[0].refSchemaName, "schema0", sizeof(in.pColRef[0].refSchemaName));
  tstrncpy(in.pColRef[0].refDbName, "db0", sizeof(in.pColRef[0].refDbName));
  tstrncpy(in.pColRef[0].refTableName, "tb0", sizeof(in.pColRef[0].refTableName));
  tstrncpy(in.pColRef[0].refColName, "col0", sizeof(in.pColRef[0].refColName));
  in.pColRef[0].tagCondJson = (char*)"TAG_COND";
  in.pColRef[0].tagCondLen = (int32_t)strlen(in.pColRef[0].tagCondJson);
  in.pColRef[0].filterCondJson = (char*)"FILTER_COND";
  in.pColRef[0].filterCondLen = (int32_t)strlen(in.pColRef[0].filterCondJson);

  SEncoder encoder = {0};
  tEncoderInit(&encoder, NULL, 0);
  ASSERT_EQ(tEncodeSColRefWrapper(&encoder, &in), 0);
  int32_t size = encoder.pos;
  tEncoderClear(&encoder);
  ASSERT_GT(size, 0);

  std::vector<char> buf(size, 0);
  tEncoderInit(&encoder, (uint8_t*)buf.data(), size);
  ASSERT_EQ(tEncodeSColRefWrapper(&encoder, &in), 0);
  tEncoderClear(&encoder);

  SColRefWrapper out = {0};
  SDecoder       decoder = {0};
  tDecoderInit(&decoder, (uint8_t*)buf.data(), size);
  ASSERT_EQ(tDecodeSColRefWrapperEx(&decoder, &out), 0);
  tDecoderClear(&decoder);

  ASSERT_EQ(out.nCols, 1);
  ASSERT_EQ(out.version, 9);
  ASSERT_EQ(out.pColRef[0].id, 20);
  ASSERT_STREQ(out.pColRef[0].refDbName, "db0");
  ASSERT_STREQ(out.pColRef[0].refTableName, "tb0");
  ASSERT_STREQ(out.pColRef[0].refColName, "col0");
  ASSERT_EQ(out.pColRef[0].refType, 1);
  ASSERT_STREQ(out.pColRef[0].refSourceName, "src0");
  ASSERT_STREQ(out.pColRef[0].refSchemaName, "schema0");
  ASSERT_EQ(out.pColRef[0].tagCondLen, (int32_t)strlen("TAG_COND"));
  ASSERT_STREQ(out.pColRef[0].tagCondJson, "TAG_COND");
  ASSERT_EQ(out.pColRef[0].filterCondLen, (int32_t)strlen("FILTER_COND"));
  ASSERT_STREQ(out.pColRef[0].filterCondJson, "FILTER_COND");

  tFreeSColRefArray(out.pColRef, out.nCols);
  taosMemoryFree(out.pColRef);
  taosMemoryFree(in.pColRef);
}

TEST(td_msg_test, bounded_charset_wire_string) {
  auto check = [](std::vector<uint8_t> field, bool valid, const char* expected) {
    SDecoder decoder = {};
    tDecoderInit(&decoder, field.data(), field.size());
    char* value = nullptr;
    int32_t code = tDecodeBoundedCStr(&decoder, &value, 4);
    EXPECT_EQ(valid, code == 0);
    if (valid) EXPECT_STREQ(expected, value);
    tDecoderClear(&decoder);
  };
  check({0}, true, nullptr);
  check({1, 0}, true, "");
  check({4, 'G', 'B', 'K', 0}, true, "GBK");
  check({1, 'x'}, false, nullptr);
  check({3, 0, 'x', 0}, false, nullptr);
  check({5, 'a', 'b', 'c', 'd', 0}, false, nullptr);
  check({4, 'G'}, false, nullptr);
}

TEST(td_msg_test, alter_column_ref_roundtrips_filter_condition_at_tail) {
  SVAlterTbReq in = {0};
  in.tbName = (char*)"vt";
  in.charset = "GBK";
  in.action = TSDB_ALTER_TABLE_ALTER_COLUMN_REF;
  in.colName = (char*)"value";
  in.refDbName = (char*)"db0";
  in.refTbName = (char*)"tb0";
  in.refColName = (char*)"value";
  in.refSourceName = (char*)"mysql0";
  in.refType = 1;
  in.filterCondJson = (char*)"FILTER_COND";
  in.filterCondLen = (int32_t)strlen(in.filterCondJson);

  SEncoder encoder = {0};
  tEncoderInit(&encoder, NULL, 0);
  ASSERT_EQ(tEncodeSVAlterTbReq(&encoder, &in), 0);
  int32_t size = encoder.pos;
  tEncoderClear(&encoder);
  ASSERT_GT(size, 0);

  std::vector<char> buf(size, 0);
  tEncoderInit(&encoder, (uint8_t*)buf.data(), size);
  ASSERT_EQ(tEncodeSVAlterTbReq(&encoder, &in), 0);
  tEncoderClear(&encoder);

  SVAlterTbReq out = {0};
  SDecoder      decoder = {0};
  tDecoderInit(&decoder, (uint8_t*)buf.data(), size);
  ASSERT_EQ(tDecodeSVAlterTbReq(&decoder, &out), 0);
  tDecoderClear(&decoder);

  ASSERT_EQ(out.filterCondLen, (int32_t)strlen("FILTER_COND"));
  ASSERT_STREQ(out.filterCondJson, "FILTER_COND");
  ASSERT_STREQ(out.charset, "GBK");
  destroyAlterTbReq(&out);
}

TEST(td_msg_test, destroy_sv_submit_create_tb_req_frees_tag_ref) {
  SVCreateTbReq req = {0};
  req.type = TSDB_VIRTUAL_CHILD_TABLE;
  req.colRef.nCols = 0;
  req.colRef.pColRef = nullptr;
  req.colRef.nTagRefs = 1;
  req.colRef.pTagRef = (SColRef*)taosMemoryCalloc(1, sizeof(SColRef));
  ASSERT_NE(req.colRef.pTagRef, nullptr);

  tdDestroySVCreateTbReq(&req);

  ASSERT_EQ(req.colRef.pTagRef, nullptr);
}

static int32_t serializeOldStreamHbMsg(void* buf, int32_t bufLen, const SStreamHbMsg* pReq) {
  SEncoder encoder = {0};
  tEncoderInit(&encoder, (uint8_t*)buf, bufLen);

  if (tStartEncode(&encoder) != 0) return -1;
  if (tEncodeI32(&encoder, pReq->dnodeId) != 0) return -1;
  if (tEncodeI32(&encoder, pReq->streamGId) != 0) return -1;
  if (tEncodeI32(&encoder, pReq->snodeId) != 0) return -1;
  if (tEncodeI32(&encoder, pReq->runnerThreadNum) != 0) return -1;
  if (tEncodeI32(&encoder, 0) != 0) return -1;  // pVgLeaders
  if (tEncodeI32(&encoder, 0) != 0) return -1;  // pStreamStatus
  if (tEncodeI32(&encoder, 0) != 0) return -1;  // pStreamReq
  if (tEncodeI32(&encoder, 0) != 0) return -1;  // pTriggerStatus
  tEndEncode(&encoder);

  int32_t len = encoder.pos;
  tEncoderClear(&encoder);
  return len;
}

static int32_t decodeOldStreamHbMsg(SDecoder* decoder, SStreamHbMsg* msg, uint32_t* tailOffset) {
  if (tStartDecode(decoder) != 0) return -1;
  if (tDecodeI32(decoder, &msg->dnodeId) != 0) return -1;
  if (tDecodeI32(decoder, &msg->streamGId) != 0) return -1;
  if (tDecodeI32(decoder, &msg->snodeId) != 0) return -1;
  if (tDecodeI32(decoder, &msg->runnerThreadNum) != 0) return -1;

  int32_t vgLeaderNum = 0;
  if (tDecodeI32(decoder, &vgLeaderNum) != 0) return -1;
  for (int32_t i = 0; i < vgLeaderNum; ++i) {
    int32_t vgId = 0;
    if (tDecodeI32(decoder, &vgId) != 0) return -1;
  }

  int32_t statusNum = 0;
  if (tDecodeI32(decoder, &statusNum) != 0) return -1;
  for (int32_t i = 0; i < statusNum; ++i) {
    SStmTaskStatusMsg status = {};
    if (tDecodeStreamTask(decoder, &status) != 0) return -1;
  }

  int32_t reqNum = 0;
  if (tDecodeI32(decoder, &reqNum) != 0) return -1;
  for (int32_t i = 0; i < reqNum; ++i) {
    int32_t index = 0;
    if (tDecodeI32(decoder, &index) != 0) return -1;
  }

  int32_t triggerNum = 0;
  if (tDecodeI32(decoder, &triggerNum) != 0) return -1;
  for (int32_t i = 0; i < triggerNum; ++i) {
    SSTriggerRuntimeStatus status = {};
    if (tDecodeSSTriggerRuntimeStatus(decoder, &status) != 0) return -1;
    tFreeSSTriggerRuntimeStatus(&status);
  }

  if (!tDecodeIsEnd(decoder)) {
    int32_t errMsgNum = 0;
    if (tDecodeI32(decoder, &errMsgNum) != 0) return -1;
    for (int32_t i = 0; i < errMsgNum; ++i) {
      char* extraErrMsg = nullptr;
      if (tDecodeCStr(decoder, &extraErrMsg) != 0) return -1;
    }
  }

  if (tailOffset != nullptr) {
    *tailOffset = static_cast<uint32_t>(sizeof(int32_t)) + decoder->pos;
  }
  tEndDecode(decoder);
  return 0;
}

static SStreamHbMsg buildHeartbeatWithTwoTaskStatuses() {
  SStreamHbMsg msg = {};
  msg.dnodeId = 1;
  msg.streamGId = 2;
  msg.snodeId = 3;
  msg.runnerThreadNum = 4;
  msg.pVgLeaders = taosArrayInit(0, sizeof(int32_t));
  msg.pStreamStatus = taosArrayInit(2, sizeof(SStmTaskStatusMsg));
  msg.pStreamReq = taosArrayInit(0, sizeof(int32_t));
  msg.pTriggerStatus = taosArrayInit(0, sizeof(SSTriggerRuntimeStatus));
  SStmTaskStatusMsg task0 = {};
  task0.streamId = 101;
  task0.taskId = 201;
  task0.seriousId = 301;
  SStmTaskStatusMsg task1 = {};
  task1.streamId = 101;
  task1.taskId = 202;
  task1.seriousId = 302;
  EXPECT_NE(taosArrayPush(msg.pStreamStatus, &task0), nullptr);
  EXPECT_NE(taosArrayPush(msg.pStreamStatus, &task1), nullptr);
  return msg;
}

static SStreamTaskMetricsEntry buildTriggerMetricEntry(int32_t index, int64_t streamId, int64_t taskId,
                                                       int64_t seriousId) {
  SStreamTaskMetricsEntry entry = {};
  entry.taskStatusIndex = index;
  entry.streamId = streamId;
  entry.taskId = taskId;
  entry.seriousId = seriousId;
  entry.snapshot.applicableMask =
      STREAM_METRIC_LOGICAL_INPUT | STREAM_METRIC_HISTORY_PROGRESS | STREAM_METRIC_RECALCULATES;
  entry.snapshot.validMask = entry.snapshot.applicableMask;
  entry.snapshot.windowReady = true;
  entry.snapshot.logicalInputRows1m = 600;
  entry.snapshot.historyProgressValid = true;
  entry.snapshot.historyProgressPct = 37;
  return entry;
}

static SStreamTaskMetricsEntry buildEmptyMetricEntry(int32_t index, int64_t streamId, int64_t taskId,
                                                     int64_t seriousId) {
  SStreamTaskMetricsEntry entry = {};
  entry.taskStatusIndex = index;
  entry.streamId = streamId;
  entry.taskId = taskId;
  entry.seriousId = seriousId;
  return entry;
}

static SStreamHbMsg roundTripHeartbeat(const SStreamHbMsg& input) {
  std::vector<char> bytes(16384, 0);
  SEncoder          encoder = {};
  tEncoderInit(&encoder, reinterpret_cast<uint8_t*>(bytes.data()), static_cast<int32_t>(bytes.size()));
  int32_t encoded = tEncodeStreamHbMsg(&encoder, &input);
  EXPECT_GT(encoded, 0);
  SStreamHbMsg output = {};
  SDecoder     decoder = {};
  tDecoderInit(&decoder, reinterpret_cast<uint8_t*>(bytes.data()), encoded);
  EXPECT_EQ(tDecodeStreamHbMsg(&decoder, &output), TSDB_CODE_SUCCESS);
  tDecoderClear(&decoder);
  tEncoderClear(&encoder);
  return output;
}

static std::vector<char> encodeHeartbeat(const SStreamHbMsg& input) {
  SEncoder sizeEncoder = {};
  tEncoderInit(&sizeEncoder, nullptr, 0);
  int32_t encoded = tEncodeStreamHbMsg(&sizeEncoder, &input);
  EXPECT_GT(encoded, 0);
  tEncoderClear(&sizeEncoder);

  std::vector<char> bytes(encoded, 0);
  SEncoder          encoder = {};
  tEncoderInit(&encoder, reinterpret_cast<uint8_t*>(bytes.data()), static_cast<int32_t>(bytes.size()));
  EXPECT_EQ(tEncodeStreamHbMsg(&encoder, &input), encoded);
  tEncoderClear(&encoder);
  return bytes;
}

static uint32_t locateHeartbeatTail(std::vector<char>& bytes) {
  SStreamHbMsg legacy = {};
  SDecoder     decoder = {};
  uint32_t     tailOffset = 0;
  tDecoderInit(&decoder, reinterpret_cast<uint8_t*>(bytes.data()), static_cast<uint32_t>(bytes.size()));
  EXPECT_EQ(decodeOldStreamHbMsg(&decoder, &legacy, &tailOffset), 0);
  tDecoderClear(&decoder);
  return tailOffset;
}

static int32_t readI32(const std::vector<char>& bytes, uint32_t offset) {
  int32_t value = 0;
  EXPECT_LE(offset + sizeof(value), bytes.size());
  memcpy(&value, bytes.data() + offset, sizeof(value));
  return value;
}

static void writeI32(std::vector<char>* bytes, uint32_t offset, int32_t value) {
  ASSERT_NE(bytes, nullptr);
  ASSERT_LE(offset + sizeof(value), bytes->size());
  memcpy(bytes->data() + offset, &value, sizeof(value));
}

static uint32_t recalcDetailOffset(const std::vector<char>& bytes, uint32_t tailOffset, int32_t recalcCount) {
  return tailOffset + 3 * sizeof(int32_t) + sizeof(int32_t) + 3 * sizeof(int64_t) + sizeof(int32_t) +
         7 * sizeof(uint64_t) + 2 * sizeof(int8_t) + sizeof(int64_t) + 2 * sizeof(int32_t) +
         recalcCount * (3 * sizeof(int64_t) + 2 * sizeof(int32_t));
}

static void addRecalcDetail(SStreamTaskMetricsEntry* entry, int64_t recalcId, int32_t retryOrdinal, int32_t errorCode) {
  ASSERT_NE(entry, nullptr);
  if (entry->snapshot.pRecalcDetails == nullptr) {
    entry->snapshot.pRecalcDetails = taosArrayInit(1, sizeof(SStreamRecalcDetail));
    ASSERT_NE(entry->snapshot.pRecalcDetails, nullptr);
  }
  SStreamRecalcDetail detail = {};
  detail.recalcId = recalcId;
  detail.retryOrdinal = retryOrdinal;
  detail.errorCode = errorCode;
  detail.errorText = errorCode == 0 ? nullptr : taosStrdup(tstrerror(errorCode));
  ASSERT_TRUE(errorCode == 0 || detail.errorText != nullptr);
  ASSERT_NE(taosArrayPush(entry->snapshot.pRecalcDetails, &detail), nullptr);
}

static SStreamHbMsg buildHeartbeatWithOneRecalcDetail() {
  SStreamHbMsg input = {};
  input.observabilityVersion = STREAM_HB_OBSERVABILITY_VERSION_V1;
  input.pVgLeaders = taosArrayInit(0, sizeof(int32_t));
  input.pStreamStatus = taosArrayInit(0, sizeof(SStmTaskStatusMsg));
  input.pStreamReq = taosArrayInit(0, sizeof(int32_t));
  input.pTriggerStatus = taosArrayInit(0, sizeof(SSTriggerRuntimeStatus));
  input.pTaskMetrics = taosArrayInit(1, sizeof(SStreamTaskMetricsEntry));
  EXPECT_NE(input.pVgLeaders, nullptr);
  EXPECT_NE(input.pStreamStatus, nullptr);
  EXPECT_NE(input.pStreamReq, nullptr);
  EXPECT_NE(input.pTriggerStatus, nullptr);
  EXPECT_NE(input.pTaskMetrics, nullptr);
  SStreamTaskMetricsEntry entry = buildTriggerMetricEntry(0, 101, 201, 301);
  entry.snapshot.pRecalculates = taosArrayInit(1, sizeof(SStreamRecalcSnapshot));
  SStreamRecalcSnapshot recalc = {.recalcId = 401};
  EXPECT_NE(entry.snapshot.pRecalculates, nullptr);
  EXPECT_NE(taosArrayPush(entry.snapshot.pRecalculates, &recalc), nullptr);
  addRecalcDetail(&entry, 401, 1, TSDB_CODE_OUT_OF_MEMORY);
  EXPECT_NE(taosArrayPush(input.pTaskMetrics, &entry), nullptr);
  return input;
}

static int32_t gRecalcDetailMallocCalls = 0;

static void* failRecalcDetailTextMalloc(int64_t size) {
  if (++gRecalcDetailMallocCalls == 4) {
    terrno = TSDB_CODE_OUT_OF_MEMORY;
    return nullptr;
  }
  return taosMemCalloc(1, size);
}

class RecalcDetailTextMallocFailureGuard {
 public:
  RecalcDetailTextMallocFailureGuard() {
    gRecalcDetailMallocCalls = 0;
    stub_.set(taosMemMalloc, failRecalcDetailTextMalloc);
  }
  ~RecalcDetailTextMallocFailureGuard() { stub_.reset(taosMemMalloc); }

 private:
  Stub stub_;
};

static int64_t gSnapshotArrayGetCalls = 0;
static int64_t gDetailArrayGetCalls = 0;

static void* countRecalcDecodeArrayGet(const SArray* pArray, size_t index) {
  if (pArray == nullptr || index >= pArray->size) return nullptr;
  if (pArray->elemSize == sizeof(SStreamRecalcSnapshot)) ++gSnapshotArrayGetCalls;
  if (pArray->elemSize == sizeof(SStreamRecalcDetail)) ++gDetailArrayGetCalls;
  return TARRAY_GET_ELEM(pArray, index);
}

class RecalcDecodeArrayGetGuard {
 public:
  RecalcDecodeArrayGetGuard() {
    gSnapshotArrayGetCalls = 0;
    gDetailArrayGetCalls = 0;
    stub_.set(taosArrayGet, countRecalcDecodeArrayGet);
  }
  ~RecalcDecodeArrayGetGuard() { stub_.reset(taosArrayGet); }

 private:
  Stub stub_;
};

static SSHashObj* failRecalcSnapshotHashInit(size_t capacity, _hash_fn_t fn) {
  (void)capacity;
  (void)fn;
  terrno = TSDB_CODE_OUT_OF_MEMORY;
  return nullptr;
}

class RecalcSnapshotHashInitFailureGuard {
 public:
  RecalcSnapshotHashInitFailureGuard() { stub_.set(tSimpleHashInit, failRecalcSnapshotHashInit); }
  ~RecalcSnapshotHashInitFailureGuard() { stub_.reset(tSimpleHashInit); }

 private:
  Stub stub_;
};

static Stub*   gRecalcDetailHashStub = nullptr;
static int32_t gRecalcDetailHashPutCalls = 0;
static int32_t gRecalcDetailHashCleanupCalls = 0;

static int32_t failRecalcDetailHashPut(SSHashObj* pHashObj, const void* key, size_t keyLen, const void* data,
                                       size_t dataLen) {
  if (++gRecalcDetailHashPutCalls == 2) {
    terrno = TSDB_CODE_OUT_OF_MEMORY;
    return TSDB_CODE_OUT_OF_MEMORY;
  }
  gRecalcDetailHashStub->reset(tSimpleHashPut);
  int32_t code = tSimpleHashPut(pHashObj, key, keyLen, data, dataLen);
  gRecalcDetailHashStub->set(tSimpleHashPut, failRecalcDetailHashPut);
  return code;
}

static void countRecalcDetailHashCleanup(SSHashObj* pHashObj) {
  ++gRecalcDetailHashCleanupCalls;
  gRecalcDetailHashStub->reset(tSimpleHashCleanup);
  tSimpleHashCleanup(pHashObj);
  gRecalcDetailHashStub->set(tSimpleHashCleanup, countRecalcDetailHashCleanup);
}

class RecalcDetailHashPutFailureGuard {
 public:
  RecalcDetailHashPutFailureGuard() {
    gRecalcDetailHashPutCalls = 0;
    gRecalcDetailHashCleanupCalls = 0;
    gRecalcDetailHashStub = &stub_;
    stub_.set(tSimpleHashPut, failRecalcDetailHashPut);
    stub_.set(tSimpleHashCleanup, countRecalcDetailHashCleanup);
  }
  ~RecalcDetailHashPutFailureGuard() {
    stub_.reset(tSimpleHashPut);
    stub_.reset(tSimpleHashCleanup);
    gRecalcDetailHashStub = nullptr;
  }

 private:
  Stub stub_;
};

static SStreamHbMsg buildHeartbeatWithReverseRecalcDetails(int32_t count) {
  SStreamHbMsg input = buildHeartbeatWithTwoTaskStatuses();
  input.observabilityVersion = STREAM_HB_OBSERVABILITY_VERSION_V1;
  input.pTaskMetrics = taosArrayInit(1, sizeof(SStreamTaskMetricsEntry));
  EXPECT_NE(input.pTaskMetrics, nullptr);
  SStreamTaskMetricsEntry entry = buildTriggerMetricEntry(0, 101, 201, 301);
  entry.snapshot.pRecalculates = taosArrayInit(count, sizeof(SStreamRecalcSnapshot));
  EXPECT_NE(entry.snapshot.pRecalculates, nullptr);
  for (int32_t i = 0; i < count; ++i) {
    SStreamRecalcSnapshot snapshot = {.recalcId = 10000 + i};
    EXPECT_NE(taosArrayPush(entry.snapshot.pRecalculates, &snapshot), nullptr);
  }
  for (int32_t i = count - 1; i >= 0; --i) {
    addRecalcDetail(&entry, 10000 + i, i % 4, TSDB_CODE_OUT_OF_MEMORY);
  }
  EXPECT_NE(taosArrayPush(input.pTaskMetrics, &entry), nullptr);
  return input;
}

TEST(StreamMsgTest, RecalcDetailDecodeUsesLinearArrayAccesses) {
  constexpr int32_t kCount = 1024;
  SStreamHbMsg      input = buildHeartbeatWithReverseRecalcDetails(kCount);
  std::vector<char> bytes = encodeHeartbeat(input);

  SStreamHbMsg output = {};
  SDecoder     decoder = {};
  int32_t      decodeCode = TSDB_CODE_SUCCESS;
  int64_t      arrayGetCalls = 0;
  {
    RecalcDecodeArrayGetGuard guard;
    tDecoderInit(&decoder, reinterpret_cast<uint8_t*>(bytes.data()), static_cast<uint32_t>(bytes.size()));
    decodeCode = tDecodeStreamHbMsg(&decoder, &output);
    arrayGetCalls = gSnapshotArrayGetCalls + gDetailArrayGetCalls;
  }
  EXPECT_EQ(decodeCode, TSDB_CODE_SUCCESS);
  EXPECT_LE(arrayGetCalls, 3 * kCount);
  tDecoderClear(&decoder);
  tCleanupStreamHbMsg(&input, true);
  tCleanupStreamHbMsg(&output, true);
}

TEST(StreamMsgTest, RecalcDetailSnapshotIndexAllocationFailurePropagates) {
  SStreamHbMsg      input = buildHeartbeatWithOneRecalcDetail();
  std::vector<char> bytes = encodeHeartbeat(input);

  SStreamHbMsg output = {};
  SDecoder     decoder = {};
  tDecoderInit(&decoder, reinterpret_cast<uint8_t*>(bytes.data()), static_cast<uint32_t>(bytes.size()));
  int32_t decodeCode = TSDB_CODE_SUCCESS;
  {
    RecalcSnapshotHashInitFailureGuard guard;
    decodeCode = tDecodeStreamHbMsg(&decoder, &output);
  }
  EXPECT_EQ(decodeCode, TSDB_CODE_OUT_OF_MEMORY);
  tDecoderClear(&decoder);
  tCleanupStreamHbMsg(&input, true);
  tCleanupStreamHbMsg(&output, true);
}

TEST(StreamMsgTest, RecalcDetailIndexInsertFailurePropagates) {
  SStreamHbMsg      input = buildHeartbeatWithOneRecalcDetail();
  std::vector<char> bytes = encodeHeartbeat(input);

  SStreamHbMsg output = {};
  SDecoder     decoder = {};
  tDecoderInit(&decoder, reinterpret_cast<uint8_t*>(bytes.data()), static_cast<uint32_t>(bytes.size()));
  int32_t decodeCode = TSDB_CODE_SUCCESS;
  {
    RecalcDetailHashPutFailureGuard guard;
    decodeCode = tDecodeStreamHbMsg(&decoder, &output);
  }
  EXPECT_EQ(decodeCode, TSDB_CODE_OUT_OF_MEMORY);
  EXPECT_EQ(gRecalcDetailHashPutCalls, 2);
  EXPECT_EQ(gRecalcDetailHashCleanupCalls, 2);
  tDecoderClear(&decoder);
  tCleanupStreamHbMsg(&input, true);
  tCleanupStreamHbMsg(&output, true);
}

TEST(StreamMsgTest, RecalcDetailLargeReverseOrderRoundTrips) {
  constexpr int32_t kCount = 1024;
  SStreamHbMsg      input = buildHeartbeatWithReverseRecalcDetails(kCount);

  std::vector<char> bytes = encodeHeartbeat(input);
  SStreamHbMsg      output = {};
  SDecoder          decoder = {};
  tDecoderInit(&decoder, reinterpret_cast<uint8_t*>(bytes.data()), static_cast<uint32_t>(bytes.size()));
  EXPECT_EQ(tDecodeStreamHbMsg(&decoder, &output), TSDB_CODE_SUCCESS);
  tDecoderClear(&decoder);
  const auto* decodedEntry = static_cast<const SStreamTaskMetricsEntry*>(taosArrayGet(output.pTaskMetrics, 0));
  ASSERT_NE(decodedEntry, nullptr);
  ASSERT_EQ(taosArrayGetSize(decodedEntry->snapshot.pRecalculates), kCount);
  ASSERT_EQ(taosArrayGetSize(decodedEntry->snapshot.pRecalcDetails), kCount);
  const auto* firstDetail =
      static_cast<const SStreamRecalcDetail*>(taosArrayGet(decodedEntry->snapshot.pRecalcDetails, 0));
  const auto* lastDetail =
      static_cast<const SStreamRecalcDetail*>(taosArrayGet(decodedEntry->snapshot.pRecalcDetails, kCount - 1));
  ASSERT_NE(firstDetail, nullptr);
  ASSERT_NE(lastDetail, nullptr);
  EXPECT_EQ(firstDetail->recalcId, 10000 + kCount - 1);
  EXPECT_EQ(lastDetail->recalcId, 10000);
  tCleanupStreamHbMsg(&input, true);
  tCleanupStreamHbMsg(&output, true);
}

TEST(StreamMsgTest, HeartbeatObservabilityTailV1RoundTrips) {
  SStreamHbMsg input = buildHeartbeatWithTwoTaskStatuses();
  input.observabilityVersion = STREAM_HB_OBSERVABILITY_VERSION_V1;
  input.pTaskMetrics = taosArrayInit(2, sizeof(SStreamTaskMetricsEntry));
  SStreamTaskMetricsEntry trigger = buildTriggerMetricEntry(0, 101, 201, 301);
  trigger.decodeCode = TSDB_CODE_INVALID_MSG;
  trigger.snapshot.physicalInputRows1m = 500;
  trigger.snapshot.deliveredOutputRows1m = 700;
  trigger.snapshot.resultLatencyUs1m = 800;
  trigger.snapshot.resultLatencySamples1m = 900;
  trigger.snapshot.realtimeLagMs = -17;
  SStreamRecalcSnapshot recalc = {
      .recalcId = 401,
      .start = 1000,
      .end = 2000,
      .progressPct = 42,
      .status = STREAM_RECALC_STATUS_RUNNING,
      .progressTenths = 427,
  };
  trigger.snapshot.pRecalculates = taosArrayInit(1, sizeof(SStreamRecalcSnapshot));
  ASSERT_NE(taosArrayPush(trigger.snapshot.pRecalculates, &recalc), nullptr);
  ASSERT_NE(taosArrayPush(input.pTaskMetrics, &trigger), nullptr);
  SStreamTaskMetricsEntry empty = buildEmptyMetricEntry(1, 101, 202, 302);
  ASSERT_NE(taosArrayPush(input.pTaskMetrics, &empty), nullptr);

  SStreamHbMsg output = roundTripHeartbeat(input);
  ASSERT_EQ(output.observabilityVersion, STREAM_HB_OBSERVABILITY_VERSION_V1);
  ASSERT_EQ(taosArrayGetSize(output.pTaskMetrics), 2);
  const auto* decoded = static_cast<const SStreamTaskMetricsEntry*>(taosArrayGet(output.pTaskMetrics, 0));
  EXPECT_EQ(decoded->decodeCode, TSDB_CODE_SUCCESS);
  EXPECT_EQ(decoded->snapshot.applicableMask, trigger.snapshot.applicableMask);
  EXPECT_EQ(decoded->snapshot.validMask, trigger.snapshot.validMask);
  EXPECT_TRUE(decoded->snapshot.windowReady);
  EXPECT_EQ(decoded->snapshot.physicalInputRows1m, 500);
  EXPECT_EQ(decoded->snapshot.logicalInputRows1m, 600);
  EXPECT_EQ(decoded->snapshot.deliveredOutputRows1m, 700);
  EXPECT_EQ(decoded->snapshot.resultLatencyUs1m, 800);
  EXPECT_EQ(decoded->snapshot.resultLatencySamples1m, 900);
  EXPECT_EQ(decoded->snapshot.realtimeLagMs, -17);
  EXPECT_TRUE(decoded->snapshot.historyProgressValid);
  EXPECT_EQ(decoded->snapshot.historyProgressPct, 37);
  ASSERT_EQ(taosArrayGetSize(decoded->snapshot.pRecalculates), 1);
  const auto* decodedRecalc =
      static_cast<const SStreamRecalcSnapshot*>(taosArrayGet(decoded->snapshot.pRecalculates, 0));
  EXPECT_EQ(decodedRecalc->recalcId, 401);
  EXPECT_EQ(decodedRecalc->start, 1000);
  EXPECT_EQ(decodedRecalc->end, 2000);
  EXPECT_EQ(decodedRecalc->progressPct, 42);
  EXPECT_EQ(decodedRecalc->progressTenths, 427);
  EXPECT_EQ(decodedRecalc->status, STREAM_RECALC_STATUS_RUNNING);
  EXPECT_EQ(decodedRecalc->finishTimeMs, 0);
  const auto* decodedEmpty = static_cast<const SStreamTaskMetricsEntry*>(taosArrayGet(output.pTaskMetrics, 1));
  ASSERT_NE(decodedEmpty, nullptr);
  EXPECT_EQ(decodedEmpty->taskStatusIndex, 1);
  EXPECT_EQ(decodedEmpty->streamId, 101);
  EXPECT_EQ(decodedEmpty->taskId, 202);
  EXPECT_EQ(decodedEmpty->seriousId, 302);
  EXPECT_EQ(decodedEmpty->snapshot.applicableMask, 0);
  EXPECT_EQ(decodedEmpty->snapshot.pRecalculates, nullptr);
  tCleanupStreamHbMsg(&input, true);
  tCleanupStreamHbMsg(&output, true);
}

TEST(StreamMsgTest, RecalcFinishTimesRoundTripWithUntimedRecords) {
  SStreamHbMsg input = buildHeartbeatWithTwoTaskStatuses();
  input.observabilityVersion = STREAM_HB_OBSERVABILITY_VERSION_V1;
  input.pTaskMetrics = taosArrayInit(1, sizeof(SStreamTaskMetricsEntry));
  SStreamTaskMetricsEntry trigger = buildTriggerMetricEntry(0, 101, 201, 301);
  trigger.snapshot.pRecalculates = taosArrayInit(3, sizeof(SStreamRecalcSnapshot));
  const SStreamRecalcSnapshot snapshots[] = {
      {.recalcId = 401, .start = 1000, .end = 2000, .progressPct = 100,
       .status = STREAM_RECALC_STATUS_FINISHED, .finishTimeMs = 1710000000123},
      {.recalcId = 402, .start = 1000, .end = 2000, .progressPct = 42,
       .status = STREAM_RECALC_STATUS_FAILED, .progressTenths = 427, .finishTimeMs = 1710000000456},
      {.recalcId = 403, .start = 1000, .end = 2000, .progressPct = 100,
       .status = STREAM_RECALC_STATUS_FINISHED},
  };
  for (const auto& snapshot : snapshots) {
    ASSERT_NE(taosArrayPush(trigger.snapshot.pRecalculates, &snapshot), nullptr);
  }
  ASSERT_NE(taosArrayPush(input.pTaskMetrics, &trigger), nullptr);

  SStreamHbMsg output = roundTripHeartbeat(input);
  ASSERT_EQ(taosArrayGetSize(output.pTaskMetrics), 1);
  const auto* decoded = static_cast<const SStreamTaskMetricsEntry*>(taosArrayGet(output.pTaskMetrics, 0));
  ASSERT_EQ(decoded->decodeCode, TSDB_CODE_SUCCESS);
  ASSERT_EQ(taosArrayGetSize(decoded->snapshot.pRecalculates), 3);
  for (size_t index = 0; index < 3; ++index) {
    const auto* recalc =
        static_cast<const SStreamRecalcSnapshot*>(taosArrayGet(decoded->snapshot.pRecalculates, index));
    EXPECT_EQ(recalc->recalcId, snapshots[index].recalcId);
    EXPECT_EQ(recalc->status, snapshots[index].status);
    EXPECT_EQ(recalc->progressTenths, snapshots[index].progressTenths);
    EXPECT_EQ(recalc->finishTimeMs, snapshots[index].finishTimeMs);
  }
  tCleanupStreamHbMsg(&input, true);
  tCleanupStreamHbMsg(&output, true);
}

TEST(StreamMsgTest, RecalcDetailV1RoundTripsWithoutMovingFixedSnapshots) {
  SStreamHbMsg input = buildHeartbeatWithTwoTaskStatuses();
  input.observabilityVersion = STREAM_HB_OBSERVABILITY_VERSION_V1;
  input.pTaskMetrics = taosArrayInit(1, sizeof(SStreamTaskMetricsEntry));
  SStreamTaskMetricsEntry entry = buildTriggerMetricEntry(0, 101, 201, 301);
  entry.snapshot.pRecalculates = taosArrayInit(2, sizeof(SStreamRecalcSnapshot));
  ASSERT_NE(entry.snapshot.pRecalculates, nullptr);
  SStreamRecalcSnapshot first = {.recalcId = 401};
  SStreamRecalcSnapshot second = {.recalcId = 402};
  ASSERT_NE(taosArrayPush(entry.snapshot.pRecalculates, &first), nullptr);
  ASSERT_NE(taosArrayPush(entry.snapshot.pRecalculates, &second), nullptr);
  addRecalcDetail(&entry, 401, 2, TSDB_CODE_OUT_OF_MEMORY);
  ASSERT_NE(taosArrayPush(input.pTaskMetrics, &entry), nullptr);

  SStreamHbMsg output = roundTripHeartbeat(input);
  const auto*  decodedEntry = static_cast<const SStreamTaskMetricsEntry*>(taosArrayGet(output.pTaskMetrics, 0));
  ASSERT_NE(decodedEntry, nullptr);
  ASSERT_EQ(taosArrayGetSize(decodedEntry->snapshot.pRecalculates), 2);
  ASSERT_EQ(taosArrayGetSize(decodedEntry->snapshot.pRecalcDetails), 1);
  const auto* decodedDetail =
      static_cast<const SStreamRecalcDetail*>(taosArrayGet(decodedEntry->snapshot.pRecalcDetails, 0));
  ASSERT_NE(decodedDetail, nullptr);
  EXPECT_EQ(decodedDetail->recalcId, 401);
  EXPECT_EQ(decodedDetail->retryOrdinal, 2);
  EXPECT_EQ(decodedDetail->errorCode, TSDB_CODE_OUT_OF_MEMORY);
  EXPECT_STREQ(decodedDetail->errorText, tstrerror(TSDB_CODE_OUT_OF_MEMORY));
  tCleanupStreamHbMsg(&input, true);
  tCleanupStreamHbMsg(&output, true);
}

TEST(StreamMsgTest, MissingRecalcDetailLeavesRetryInformationUnavailable) {
  SStreamHbMsg input = buildHeartbeatWithTwoTaskStatuses();
  input.observabilityVersion = STREAM_HB_OBSERVABILITY_VERSION_V1;
  input.pTaskMetrics = taosArrayInit(1, sizeof(SStreamTaskMetricsEntry));
  SStreamTaskMetricsEntry entry = buildTriggerMetricEntry(0, 101, 201, 301);
  entry.snapshot.pRecalculates = taosArrayInit(1, sizeof(SStreamRecalcSnapshot));
  ASSERT_NE(entry.snapshot.pRecalculates, nullptr);
  SStreamRecalcSnapshot recalc = {.recalcId = 401};
  ASSERT_NE(taosArrayPush(entry.snapshot.pRecalculates, &recalc), nullptr);
  ASSERT_NE(taosArrayPush(input.pTaskMetrics, &entry), nullptr);

  SStreamHbMsg output = roundTripHeartbeat(input);
  const auto*  decodedEntry = static_cast<const SStreamTaskMetricsEntry*>(taosArrayGet(output.pTaskMetrics, 0));
  ASSERT_NE(decodedEntry, nullptr);
  EXPECT_EQ(decodedEntry->decodeCode, TSDB_CODE_SUCCESS);
  EXPECT_EQ(decodedEntry->snapshot.pRecalcDetails, nullptr);
  tCleanupStreamHbMsg(&input, true);
  tCleanupStreamHbMsg(&output, true);
}

TEST(StreamMsgTest, UnknownRecalcDetailVersionSkipsItsDeclaredLength) {
  SStreamHbMsg input = buildHeartbeatWithTwoTaskStatuses();
  input.observabilityVersion = STREAM_HB_OBSERVABILITY_VERSION_V1;
  input.pTaskMetrics = taosArrayInit(1, sizeof(SStreamTaskMetricsEntry));
  SStreamTaskMetricsEntry entry = buildTriggerMetricEntry(0, 101, 201, 301);
  entry.snapshot.pRecalculates = taosArrayInit(1, sizeof(SStreamRecalcSnapshot));
  ASSERT_NE(entry.snapshot.pRecalculates, nullptr);
  SStreamRecalcSnapshot recalc = {.recalcId = 401};
  ASSERT_NE(taosArrayPush(entry.snapshot.pRecalculates, &recalc), nullptr);
  addRecalcDetail(&entry, 401, 1, TSDB_CODE_OUT_OF_MEMORY);
  ASSERT_NE(taosArrayPush(input.pTaskMetrics, &entry), nullptr);
  std::vector<char> bytes = encodeHeartbeat(input);
  uint32_t          tailOffset = locateHeartbeatTail(bytes);
  writeI32(&bytes, recalcDetailOffset(bytes, tailOffset, 1), 99);

  SStreamHbMsg output = {};
  SDecoder     decoder = {};
  tDecoderInit(&decoder, reinterpret_cast<uint8_t*>(bytes.data()), static_cast<uint32_t>(bytes.size()));
  EXPECT_EQ(tDecodeStreamHbMsg(&decoder, &output), TSDB_CODE_SUCCESS);
  const auto* decodedEntry = static_cast<const SStreamTaskMetricsEntry*>(taosArrayGet(output.pTaskMetrics, 0));
  ASSERT_NE(decodedEntry, nullptr);
  EXPECT_EQ(decodedEntry->decodeCode, TSDB_CODE_SUCCESS);
  EXPECT_EQ(decodedEntry->snapshot.pRecalcDetails, nullptr);
  tDecoderClear(&decoder);
  tCleanupStreamHbMsg(&input, true);
  tCleanupStreamHbMsg(&output, true);
}

TEST(StreamMsgTest, DuplicateRecalcDetailIdInvalidatesOnlyTheMetricsEntry) {
  SStreamHbMsg input = buildHeartbeatWithTwoTaskStatuses();
  input.observabilityVersion = STREAM_HB_OBSERVABILITY_VERSION_V1;
  input.pTaskMetrics = taosArrayInit(2, sizeof(SStreamTaskMetricsEntry));
  SStreamTaskMetricsEntry first = buildTriggerMetricEntry(0, 101, 201, 301);
  first.snapshot.pRecalculates = taosArrayInit(2, sizeof(SStreamRecalcSnapshot));
  ASSERT_NE(first.snapshot.pRecalculates, nullptr);
  SStreamRecalcSnapshot recalc1 = {.recalcId = 401};
  SStreamRecalcSnapshot recalc2 = {.recalcId = 402};
  ASSERT_NE(taosArrayPush(first.snapshot.pRecalculates, &recalc1), nullptr);
  ASSERT_NE(taosArrayPush(first.snapshot.pRecalculates, &recalc2), nullptr);
  addRecalcDetail(&first, 401, 1, TSDB_CODE_OUT_OF_MEMORY);
  addRecalcDetail(&first, 402, 2, TSDB_CODE_OUT_OF_MEMORY);
  ASSERT_NE(taosArrayPush(input.pTaskMetrics, &first), nullptr);
  SStreamTaskMetricsEntry second = buildEmptyMetricEntry(1, 101, 202, 302);
  ASSERT_NE(taosArrayPush(input.pTaskMetrics, &second), nullptr);
  std::vector<char> bytes = encodeHeartbeat(input);
  uint32_t          tailOffset = locateHeartbeatTail(bytes);
  uint32_t          detailOffset = recalcDetailOffset(bytes, tailOffset, 2);
  uint32_t          secondDetailId = detailOffset + 3 * sizeof(int32_t) + sizeof(int64_t) + 2 * sizeof(int32_t) +
                            sizeof(uint8_t) + strlen(tstrerror(TSDB_CODE_OUT_OF_MEMORY)) + 1;
  int64_t duplicateId = 401;
  memcpy(bytes.data() + secondDetailId, &duplicateId, sizeof(duplicateId));

  SStreamHbMsg output = {};
  SDecoder     decoder = {};
  tDecoderInit(&decoder, reinterpret_cast<uint8_t*>(bytes.data()), static_cast<uint32_t>(bytes.size()));
  EXPECT_EQ(tDecodeStreamHbMsg(&decoder, &output), TSDB_CODE_SUCCESS);
  EXPECT_EQ(static_cast<SStreamTaskMetricsEntry*>(taosArrayGet(output.pTaskMetrics, 0))->decodeCode,
            TSDB_CODE_INVALID_MSG);
  EXPECT_EQ(static_cast<SStreamTaskMetricsEntry*>(taosArrayGet(output.pTaskMetrics, 1))->decodeCode, TSDB_CODE_SUCCESS);
  tDecoderClear(&decoder);
  tCleanupStreamHbMsg(&input, true);
  tCleanupStreamHbMsg(&output, true);
}

TEST(StreamMsgTest, OrphanRecalcDetailIdInvalidatesOnlyTheMetricsEntry) {
  SStreamHbMsg input = buildHeartbeatWithTwoTaskStatuses();
  input.observabilityVersion = STREAM_HB_OBSERVABILITY_VERSION_V1;
  input.pTaskMetrics = taosArrayInit(2, sizeof(SStreamTaskMetricsEntry));
  SStreamTaskMetricsEntry first = buildTriggerMetricEntry(0, 101, 201, 301);
  first.snapshot.pRecalculates = taosArrayInit(1, sizeof(SStreamRecalcSnapshot));
  ASSERT_NE(first.snapshot.pRecalculates, nullptr);
  SStreamRecalcSnapshot recalc = {.recalcId = 401};
  ASSERT_NE(taosArrayPush(first.snapshot.pRecalculates, &recalc), nullptr);
  addRecalcDetail(&first, 401, 1, TSDB_CODE_OUT_OF_MEMORY);
  ASSERT_NE(taosArrayPush(input.pTaskMetrics, &first), nullptr);
  SStreamTaskMetricsEntry second = buildEmptyMetricEntry(1, 101, 202, 302);
  ASSERT_NE(taosArrayPush(input.pTaskMetrics, &second), nullptr);
  std::vector<char> bytes = encodeHeartbeat(input);
  uint32_t          tailOffset = locateHeartbeatTail(bytes);
  uint32_t          detailOffset = recalcDetailOffset(bytes, tailOffset, 1);
  int64_t           orphanId = 999;
  memcpy(bytes.data() + detailOffset + 3 * sizeof(int32_t), &orphanId, sizeof(orphanId));

  SStreamHbMsg output = {};
  SDecoder     decoder = {};
  tDecoderInit(&decoder, reinterpret_cast<uint8_t*>(bytes.data()), static_cast<uint32_t>(bytes.size()));
  EXPECT_EQ(tDecodeStreamHbMsg(&decoder, &output), TSDB_CODE_SUCCESS);
  EXPECT_EQ(static_cast<SStreamTaskMetricsEntry*>(taosArrayGet(output.pTaskMetrics, 0))->decodeCode,
            TSDB_CODE_INVALID_MSG);
  EXPECT_EQ(static_cast<SStreamTaskMetricsEntry*>(taosArrayGet(output.pTaskMetrics, 1))->decodeCode, TSDB_CODE_SUCCESS);
  tDecoderClear(&decoder);
  tCleanupStreamHbMsg(&input, true);
  tCleanupStreamHbMsg(&output, true);
}

TEST(StreamMsgTest, InvalidRecalcDetailErrorPairInvalidatesOnlyTheMetricsEntry) {
  SStreamHbMsg input = buildHeartbeatWithTwoTaskStatuses();
  input.observabilityVersion = STREAM_HB_OBSERVABILITY_VERSION_V1;
  input.pTaskMetrics = taosArrayInit(2, sizeof(SStreamTaskMetricsEntry));
  SStreamTaskMetricsEntry first = buildTriggerMetricEntry(0, 101, 201, 301);
  first.snapshot.pRecalculates = taosArrayInit(1, sizeof(SStreamRecalcSnapshot));
  ASSERT_NE(first.snapshot.pRecalculates, nullptr);
  SStreamRecalcSnapshot recalc = {.recalcId = 401};
  ASSERT_NE(taosArrayPush(first.snapshot.pRecalculates, &recalc), nullptr);
  addRecalcDetail(&first, 401, 1, TSDB_CODE_OUT_OF_MEMORY);
  ASSERT_NE(taosArrayPush(input.pTaskMetrics, &first), nullptr);
  SStreamTaskMetricsEntry second = buildEmptyMetricEntry(1, 101, 202, 302);
  ASSERT_NE(taosArrayPush(input.pTaskMetrics, &second), nullptr);
  std::vector<char> bytes = encodeHeartbeat(input);
  uint32_t          tailOffset = locateHeartbeatTail(bytes);
  uint32_t          detailOffset = recalcDetailOffset(bytes, tailOffset, 1);
  writeI32(&bytes, detailOffset + 3 * sizeof(int32_t) + sizeof(int64_t) + sizeof(int32_t), 0);

  SStreamHbMsg output = {};
  SDecoder     decoder = {};
  tDecoderInit(&decoder, reinterpret_cast<uint8_t*>(bytes.data()), static_cast<uint32_t>(bytes.size()));
  EXPECT_EQ(tDecodeStreamHbMsg(&decoder, &output), TSDB_CODE_SUCCESS);
  EXPECT_EQ(static_cast<SStreamTaskMetricsEntry*>(taosArrayGet(output.pTaskMetrics, 0))->decodeCode,
            TSDB_CODE_INVALID_MSG);
  EXPECT_EQ(static_cast<SStreamTaskMetricsEntry*>(taosArrayGet(output.pTaskMetrics, 1))->decodeCode, TSDB_CODE_SUCCESS);
  tDecoderClear(&decoder);
  tCleanupStreamHbMsg(&input, true);
  tCleanupStreamHbMsg(&output, true);
}

TEST(StreamMsgTest, RecalcDetailLengthAndCountCannotOverflowEntryBoundary) {
  SStreamHbMsg input = buildHeartbeatWithTwoTaskStatuses();
  input.observabilityVersion = STREAM_HB_OBSERVABILITY_VERSION_V1;
  input.pTaskMetrics = taosArrayInit(2, sizeof(SStreamTaskMetricsEntry));
  SStreamTaskMetricsEntry first = buildTriggerMetricEntry(0, 101, 201, 301);
  first.snapshot.pRecalculates = taosArrayInit(1, sizeof(SStreamRecalcSnapshot));
  ASSERT_NE(first.snapshot.pRecalculates, nullptr);
  SStreamRecalcSnapshot recalc = {.recalcId = 401};
  ASSERT_NE(taosArrayPush(first.snapshot.pRecalculates, &recalc), nullptr);
  addRecalcDetail(&first, 401, 1, TSDB_CODE_OUT_OF_MEMORY);
  ASSERT_NE(taosArrayPush(input.pTaskMetrics, &first), nullptr);
  SStreamTaskMetricsEntry second = buildEmptyMetricEntry(1, 101, 202, 302);
  ASSERT_NE(taosArrayPush(input.pTaskMetrics, &second), nullptr);
  std::vector<char> bytes = encodeHeartbeat(input);
  uint32_t          tailOffset = locateHeartbeatTail(bytes);
  uint32_t          detailOffset = recalcDetailOffset(bytes, tailOffset, 1);
  writeI32(&bytes, detailOffset + sizeof(int32_t), INT32_MAX);

  SStreamHbMsg output = {};
  SDecoder     decoder = {};
  tDecoderInit(&decoder, reinterpret_cast<uint8_t*>(bytes.data()), static_cast<uint32_t>(bytes.size()));
  EXPECT_EQ(tDecodeStreamHbMsg(&decoder, &output), TSDB_CODE_SUCCESS);
  EXPECT_EQ(static_cast<SStreamTaskMetricsEntry*>(taosArrayGet(output.pTaskMetrics, 0))->decodeCode,
            TSDB_CODE_INVALID_MSG);
  EXPECT_EQ(static_cast<SStreamTaskMetricsEntry*>(taosArrayGet(output.pTaskMetrics, 1))->decodeCode, TSDB_CODE_SUCCESS);
  tDecoderClear(&decoder);
  tCleanupStreamHbMsg(&output, true);

  bytes = encodeHeartbeat(input);
  tailOffset = locateHeartbeatTail(bytes);
  detailOffset = recalcDetailOffset(bytes, tailOffset, 1);
  writeI32(&bytes, detailOffset + 2 * sizeof(int32_t), INT32_MAX);
  SStreamHbMsg countOutput = {};
  tDecoderInit(&decoder, reinterpret_cast<uint8_t*>(bytes.data()), static_cast<uint32_t>(bytes.size()));
  EXPECT_EQ(tDecodeStreamHbMsg(&decoder, &countOutput), TSDB_CODE_SUCCESS);
  EXPECT_EQ(static_cast<SStreamTaskMetricsEntry*>(taosArrayGet(countOutput.pTaskMetrics, 0))->decodeCode,
            TSDB_CODE_INVALID_MSG);
  EXPECT_EQ(static_cast<SStreamTaskMetricsEntry*>(taosArrayGet(countOutput.pTaskMetrics, 1))->decodeCode,
            TSDB_CODE_SUCCESS);
  tDecoderClear(&decoder);
  tCleanupStreamHbMsg(&input, true);
  tCleanupStreamHbMsg(&countOutput, true);
}

TEST(StreamMsgTest, CleanupFreesRecalcDetailStrings) {
  SStreamHbMsg msg = buildHeartbeatWithTwoTaskStatuses();
  msg.pTaskMetrics = taosArrayInit(1, sizeof(SStreamTaskMetricsEntry));
  SStreamTaskMetricsEntry entry = buildTriggerMetricEntry(0, 101, 201, 301);
  entry.snapshot.pRecalculates = taosArrayInit(1, sizeof(SStreamRecalcSnapshot));
  ASSERT_NE(entry.snapshot.pRecalculates, nullptr);
  SStreamRecalcSnapshot recalc = {.recalcId = 401};
  ASSERT_NE(taosArrayPush(entry.snapshot.pRecalculates, &recalc), nullptr);
  addRecalcDetail(&entry, 401, 1, TSDB_CODE_OUT_OF_MEMORY);
  ASSERT_NE(taosArrayPush(msg.pTaskMetrics, &entry), nullptr);

  tCleanupStreamHbMsg(&msg, true);
  EXPECT_EQ(msg.pTaskMetrics, nullptr);
  tCleanupStreamHbMsg(&msg, true);
}

TEST(StreamMsgTest, RecalcDetailRejectsEmbeddedNulAndTrailingBytes) {
  SStreamHbMsg      input = buildHeartbeatWithOneRecalcDetail();
  std::vector<char> bytes = encodeHeartbeat(input);
  uint32_t          tailOffset = locateHeartbeatTail(bytes);
  uint32_t          detailOffset = recalcDetailOffset(bytes, tailOffset, 1);
  uint32_t          entryLengthOffset = tailOffset + 3 * sizeof(int32_t) + sizeof(int32_t) + 3 * sizeof(int64_t);
  uint32_t          errorTextLengthOffset = detailOffset + 3 * sizeof(int32_t) + sizeof(int64_t) + 2 * sizeof(int32_t);
  uint32_t          errorTextOffset = errorTextLengthOffset + sizeof(uint8_t);
  const char*       errorText = tstrerror(TSDB_CODE_OUT_OF_MEMORY);
  const char        trailing[] = {'j', 'u', 'n', 'k', '\0'};
  ASSERT_LT(errorTextOffset + strlen(errorText), bytes.size());
  ASSERT_LT(bytes[errorTextLengthOffset], 128);
  bytes.insert(bytes.begin() + errorTextOffset + strlen(errorText) + 1, std::begin(trailing), std::end(trailing));
  bytes[errorTextLengthOffset] += sizeof(trailing);
  writeI32(&bytes, detailOffset + sizeof(int32_t), readI32(bytes, detailOffset + sizeof(int32_t)) + sizeof(trailing));
  writeI32(&bytes, entryLengthOffset, readI32(bytes, entryLengthOffset) + sizeof(trailing));
  writeI32(&bytes, tailOffset + sizeof(int32_t), readI32(bytes, tailOffset + sizeof(int32_t)) + sizeof(trailing));
  writeI32(&bytes, 0, static_cast<int32_t>(bytes.size() - sizeof(int32_t)));

  SStreamHbMsg output = {};
  SDecoder     decoder = {};
  tDecoderInit(&decoder, reinterpret_cast<uint8_t*>(bytes.data()), static_cast<uint32_t>(bytes.size()));
  EXPECT_EQ(tDecodeStreamHbMsg(&decoder, &output), TSDB_CODE_SUCCESS);
  const auto* decoded = static_cast<const SStreamTaskMetricsEntry*>(taosArrayGet(output.pTaskMetrics, 0));
  ASSERT_NE(decoded, nullptr);
  EXPECT_EQ(decoded->decodeCode, TSDB_CODE_INVALID_MSG);
  tDecoderClear(&decoder);
  tCleanupStreamHbMsg(&input, true);
  tCleanupStreamHbMsg(&output, true);
}

TEST(StreamMsgTest, RecalcDetailRejectsUnconsumedEntryBytes) {
  SStreamHbMsg      input = buildHeartbeatWithOneRecalcDetail();
  std::vector<char> bytes = encodeHeartbeat(input);
  uint32_t          tailOffset = locateHeartbeatTail(bytes);
  uint32_t          detailOffset = recalcDetailOffset(bytes, tailOffset, 1);
  writeI32(&bytes, detailOffset + sizeof(int32_t), sizeof(int32_t));
  writeI32(&bytes, detailOffset + 2 * sizeof(int32_t), 0);

  SStreamHbMsg output = {};
  SDecoder     decoder = {};
  tDecoderInit(&decoder, reinterpret_cast<uint8_t*>(bytes.data()), static_cast<uint32_t>(bytes.size()));
  EXPECT_EQ(tDecodeStreamHbMsg(&decoder, &output), TSDB_CODE_SUCCESS);
  const auto* decoded = static_cast<const SStreamTaskMetricsEntry*>(taosArrayGet(output.pTaskMetrics, 0));
  ASSERT_NE(decoded, nullptr);
  EXPECT_EQ(decoded->decodeCode, TSDB_CODE_INVALID_MSG);
  tDecoderClear(&decoder);
  tCleanupStreamHbMsg(&input, true);
  tCleanupStreamHbMsg(&output, true);
}

TEST(StreamMsgTest, RecalcDetailAllocationFailurePropagates) {
  SStreamHbMsg      input = buildHeartbeatWithOneRecalcDetail();
  std::vector<char> bytes = encodeHeartbeat(input);

  SStreamHbMsg output = {};
  SDecoder     decoder = {};
  tDecoderInit(&decoder, reinterpret_cast<uint8_t*>(bytes.data()), static_cast<uint32_t>(bytes.size()));
  {
    RecalcDetailTextMallocFailureGuard guard;
    EXPECT_EQ(tDecodeStreamHbMsg(&decoder, &output), TSDB_CODE_OUT_OF_MEMORY);
  }
  tDecoderClear(&decoder);
  tCleanupStreamHbMsg(&input, true);
  tCleanupStreamHbMsg(&output, true);
}

TEST(StreamMsgTest, OldHeartbeatWithoutTailDecodesWithVersionZero) {
  SStreamHbMsg input = {};
  input.dnodeId = 11;
  input.streamGId = 22;
  input.snodeId = 33;
  input.runnerThreadNum = 44;
  std::vector<char> bytes(256, 0);
  int32_t           len = serializeOldStreamHbMsg(bytes.data(), static_cast<int32_t>(bytes.size()), &input);
  ASSERT_GT(len, 0);

  SStreamHbMsg output = {};
  SDecoder     decoder = {};
  tDecoderInit(&decoder, reinterpret_cast<uint8_t*>(bytes.data()), len);
  EXPECT_EQ(tDecodeStreamHbMsg(&decoder, &output), TSDB_CODE_SUCCESS);
  EXPECT_EQ(output.observabilityVersion, 0);
  EXPECT_EQ(output.pTaskMetrics, nullptr);
  tCleanupStreamHbMsg(&output, true);
  tDecoderClear(&decoder);
}

TEST(StreamMsgTest, LegacyDecoderIgnoresV1Tail) {
  SStreamHbMsg input = buildHeartbeatWithTwoTaskStatuses();
  input.observabilityVersion = STREAM_HB_OBSERVABILITY_VERSION_V1;
  input.pTaskMetrics = taosArrayInit(0, sizeof(SStreamTaskMetricsEntry));
  std::vector<char> bytes = encodeHeartbeat(input);

  SStreamHbMsg legacy = {};
  SDecoder     decoder = {};
  tDecoderInit(&decoder, reinterpret_cast<uint8_t*>(bytes.data()), static_cast<uint32_t>(bytes.size()));
  EXPECT_EQ(decodeOldStreamHbMsg(&decoder, &legacy, nullptr), TSDB_CODE_SUCCESS);
  EXPECT_EQ(decoder.pos, bytes.size());
  EXPECT_EQ(legacy.dnodeId, input.dnodeId);
  EXPECT_EQ(legacy.streamGId, input.streamGId);
  EXPECT_EQ(legacy.snodeId, input.snodeId);
  EXPECT_EQ(legacy.runnerThreadNum, input.runnerThreadNum);
  tDecoderClear(&decoder);
  tCleanupStreamHbMsg(&input, true);
}

TEST(StreamMsgTest, SchemaReplyAckAndReaderEpochKeepLegacyTaskAndMetricsFramesReadable) {
  SStreamHbMsg input = buildHeartbeatWithTwoTaskStatuses();
  input.readerDeployEpoch = INT64_C(0x100000023);
  input.readerRuntime = {29, INT64_C(0x100000024)};
  input.observabilityVersion = STREAM_HB_OBSERVABILITY_VERSION_V1;
  input.pTaskMetrics = taosArrayInit(1, sizeof(SStreamTaskMetricsEntry));
  SStreamTaskMetricsEntry metric = buildTriggerMetricEntry(1, 101, 202, 302);
  ASSERT_NE(taosArrayPush(input.pTaskMetrics, &metric), nullptr);
  auto* first = static_cast<SStmTaskStatusMsg*>(taosArrayGet(input.pStreamStatus, 0));
  first->type = STREAM_TRIGGER_TASK;
  first->ackedSchemaReqId = -1;
  auto* trigger = static_cast<SStmTaskStatusMsg*>(taosArrayGet(input.pStreamStatus, 1));
  trigger->type = STREAM_TRIGGER_TASK;
  trigger->ackedSchemaReqId = INT64_C(0x100000002);
  std::vector<char> bytes = encodeHeartbeat(input);
  SDecoder          decoder = {};
  SStreamHbMsg      legacy = {};
  uint32_t          offset = 0;
  tDecoderInit(&decoder, reinterpret_cast<uint8_t*>(bytes.data()), static_cast<uint32_t>(bytes.size()));
  ASSERT_EQ(decodeOldStreamHbMsg(&decoder, &legacy, &offset), 0);
  EXPECT_EQ(decoder.pos, bytes.size());
  EXPECT_EQ(legacy.streamGId, input.streamGId);
  tDecoderClear(&decoder);

  // The previous V1 encoder ended the outer frame at the end of its length-delimited metrics.
  const size_t legacyEnd = offset + 2 * sizeof(int32_t) + readI32(bytes, offset + sizeof(int32_t));
  ASSERT_LT(legacyEnd, bytes.size());
  for (bool withAck : {true, false}) {
    if (!withAck) {
      bytes.resize(legacyEnd);
      writeI32(&bytes, 0, static_cast<int32_t>(bytes.size() - sizeof(int32_t)));
    }
    SStreamHbMsg output = {};
    tDecoderInit(&decoder, reinterpret_cast<uint8_t*>(bytes.data()), static_cast<uint32_t>(bytes.size()));
    ASSERT_EQ(tDecodeStreamHbMsg(&decoder, &output), 0);
    EXPECT_EQ(decoder.pos, bytes.size());
    const auto* firstReported = static_cast<const SStmTaskStatusMsg*>(taosArrayGet(output.pStreamStatus, 0));
    ASSERT_NE(firstReported, nullptr);
    EXPECT_EQ(firstReported->ackedSchemaReqId, withAck ? -1 : 0);
    EXPECT_EQ(output.readerDeployEpoch, withAck ? input.readerDeployEpoch : 0);
    EXPECT_EQ(output.readerRuntime.id, withAck ? input.readerRuntime.id : 0);
    EXPECT_EQ(output.readerRuntime.challenge, withAck ? input.readerRuntime.challenge : 0);
    const auto* reported = static_cast<const SStmTaskStatusMsg*>(taosArrayGet(output.pStreamStatus, 1));
    ASSERT_NE(reported, nullptr);
    EXPECT_EQ(reported->taskId, trigger->taskId);
    EXPECT_EQ(reported->ackedSchemaReqId, withAck ? trigger->ackedSchemaReqId : 0);
    const auto* entry = static_cast<const SStreamTaskMetricsEntry*>(taosArrayGet(output.pTaskMetrics, 0));
    ASSERT_NE(entry, nullptr);
    EXPECT_EQ(entry->snapshot.logicalInputRows1m, metric.snapshot.logicalInputRows1m);
    tDecoderClear(&decoder);
    tCleanupStreamHbMsg(&output, true);
  }
  tCleanupStreamHbMsg(&input, true);
}

TEST(StreamMsgTest, UnknownReaderEpochVersionPreservesHeartbeatAndZeroEpochIsInvalid) {
  SStreamHbMsg input = {};
  input.observabilityVersion = STREAM_HB_OBSERVABILITY_VERSION_V1;
  input.readerDeployEpoch = 23;
  std::vector<char> bytes = encodeHeartbeat(input);
  // The final v1 frame carries a fixed header followed by one 64-bit epoch.
  const size_t frameSize = 2 * sizeof(uint32_t) + 2 * sizeof(uint16_t) + sizeof(int64_t);
  ASSERT_GE(bytes.size(), frameSize);
  const size_t frame = bytes.size() - frameSize;
  ASSERT_EQ(STREAM_HB_READER_DEPLOY_EPOCH_MAGIC, readI32(bytes, frame));
  for (uint16_t version : {2, 1}) {
    memcpy(bytes.data() + frame + sizeof(uint32_t), &version, sizeof(version));
    memset(bytes.data() + bytes.size() - sizeof(int64_t), 0, sizeof(int64_t));
    SStreamHbMsg output = {};
    SDecoder     decoder = {};
    tDecoderInit(&decoder, reinterpret_cast<uint8_t*>(bytes.data()), static_cast<uint32_t>(bytes.size()));
    EXPECT_EQ(version == 2 ? TSDB_CODE_SUCCESS : TSDB_CODE_INVALID_MSG, tDecodeStreamHbMsg(&decoder, &output));
    EXPECT_EQ(0, output.readerDeployEpoch);
    tDecoderClear(&decoder);
    tCleanupStreamHbMsg(&output, true);
  }
}

TEST(StreamMsgTest, UnknownTailVersionIsSkippedByOuterLength) {
  SStreamHbMsg input = buildHeartbeatWithTwoTaskStatuses();
  input.observabilityVersion = STREAM_HB_OBSERVABILITY_VERSION_V1;
  input.pTaskMetrics = taosArrayInit(1, sizeof(SStreamTaskMetricsEntry));
  SStreamTaskMetricsEntry metric = buildEmptyMetricEntry(0, 101, 201, 301);
  ASSERT_NE(taosArrayPush(input.pTaskMetrics, &metric), nullptr);
  std::vector<char> bytes = encodeHeartbeat(input);
  uint32_t          tailOffset = locateHeartbeatTail(bytes);
  ASSERT_GT(tailOffset, sizeof(int32_t));
  writeI32(&bytes, tailOffset, 99);

  SStreamHbMsg output = {};
  SDecoder     decoder = {};
  tDecoderInit(&decoder, reinterpret_cast<uint8_t*>(bytes.data()), static_cast<uint32_t>(bytes.size()));
  EXPECT_EQ(tDecodeStreamHbMsg(&decoder, &output), TSDB_CODE_SUCCESS);
  EXPECT_EQ(output.observabilityVersion, 99);
  EXPECT_EQ(output.pTaskMetrics, nullptr);
  EXPECT_EQ(taosArrayGetSize(output.pStreamStatus), 2);
  tDecoderClear(&decoder);
  tCleanupStreamHbMsg(&input, true);
  tCleanupStreamHbMsg(&output, true);
}

TEST(StreamMsgTest, MalformedEntryMarksOnlyThatEntryInvalid) {
  SStreamHbMsg input = buildHeartbeatWithTwoTaskStatuses();
  input.observabilityVersion = STREAM_HB_OBSERVABILITY_VERSION_V1;
  input.pTaskMetrics = taosArrayInit(2, sizeof(SStreamTaskMetricsEntry));
  SStreamTaskMetricsEntry first = buildTriggerMetricEntry(0, 101, 201, 301);
  SStreamRecalcSnapshot   recalc = {
        .recalcId = 401,
        .start = 1000,
        .end = 2000,
        .progressPct = 42,
        .status = STREAM_RECALC_STATUS_RUNNING,
  };
  first.snapshot.pRecalculates = taosArrayInit(1, sizeof(SStreamRecalcSnapshot));
  ASSERT_NE(taosArrayPush(first.snapshot.pRecalculates, &recalc), nullptr);
  ASSERT_NE(taosArrayPush(input.pTaskMetrics, &first), nullptr);
  SStreamTaskMetricsEntry second = buildEmptyMetricEntry(1, 101, 202, 302);
  ASSERT_NE(taosArrayPush(input.pTaskMetrics, &second), nullptr);
  std::vector<char> bytes = encodeHeartbeat(input);
  uint32_t          tailOffset = locateHeartbeatTail(bytes);
  uint32_t          firstPayloadOffset =
      tailOffset + 3 * sizeof(int32_t) + sizeof(int32_t) + 3 * sizeof(int64_t) + sizeof(int32_t);
  uint32_t firstRecalcCountOffset = firstPayloadOffset + 2 * sizeof(uint64_t) + sizeof(int8_t) + 5 * sizeof(uint64_t) +
                                    sizeof(int64_t) + sizeof(int8_t) + sizeof(int32_t);
  writeI32(&bytes, firstRecalcCountOffset, -1);

  SStreamHbMsg output = {};
  SDecoder     decoder = {};
  tDecoderInit(&decoder, reinterpret_cast<uint8_t*>(bytes.data()), static_cast<uint32_t>(bytes.size()));
  EXPECT_EQ(tDecodeStreamHbMsg(&decoder, &output), TSDB_CODE_SUCCESS);
  ASSERT_EQ(taosArrayGetSize(output.pTaskMetrics), 2);
  const auto* invalid = static_cast<const SStreamTaskMetricsEntry*>(taosArrayGet(output.pTaskMetrics, 0));
  ASSERT_NE(invalid, nullptr);
  EXPECT_EQ(invalid->taskStatusIndex, 0);
  EXPECT_EQ(invalid->streamId, 101);
  EXPECT_EQ(invalid->taskId, 201);
  EXPECT_EQ(invalid->seriousId, 301);
  EXPECT_EQ(invalid->decodeCode, TSDB_CODE_INVALID_MSG);
  EXPECT_EQ(invalid->snapshot.pRecalculates, nullptr);
  const auto* valid = static_cast<const SStreamTaskMetricsEntry*>(taosArrayGet(output.pTaskMetrics, 1));
  ASSERT_NE(valid, nullptr);
  EXPECT_EQ(valid->taskStatusIndex, 1);
  EXPECT_EQ(valid->taskId, 202);
  EXPECT_EQ(valid->decodeCode, TSDB_CODE_SUCCESS);
  tDecoderClear(&decoder);
  tCleanupStreamHbMsg(&input, true);
  tCleanupStreamHbMsg(&output, true);
}

TEST(StreamMsgTest, TruncatedOuterTailRejectsWholeHeartbeat) {
  SStreamHbMsg input = buildHeartbeatWithTwoTaskStatuses();
  input.observabilityVersion = STREAM_HB_OBSERVABILITY_VERSION_V1;
  input.pTaskMetrics = taosArrayInit(1, sizeof(SStreamTaskMetricsEntry));
  SStreamTaskMetricsEntry metric = buildEmptyMetricEntry(0, 101, 201, 301);
  ASSERT_NE(taosArrayPush(input.pTaskMetrics, &metric), nullptr);
  std::vector<char> bytes = encodeHeartbeat(input);
  ASSERT_GT(bytes.size(), sizeof(int32_t));
  bytes.pop_back();
  writeI32(&bytes, 0, static_cast<int32_t>(bytes.size() - sizeof(int32_t)));

  SStreamHbMsg output = {};
  SDecoder     decoder = {};
  tDecoderInit(&decoder, reinterpret_cast<uint8_t*>(bytes.data()), static_cast<uint32_t>(bytes.size()));
  EXPECT_EQ(tDecodeStreamHbMsg(&decoder, &output), TSDB_CODE_INVALID_MSG);
  tDecoderClear(&decoder);
  tCleanupStreamHbMsg(&input, true);
  tCleanupStreamHbMsg(&output, true);
}

TEST(StreamMsgTest, EntryLengthCannotEscapeTailBoundary) {
  SStreamHbMsg input = buildHeartbeatWithTwoTaskStatuses();
  input.observabilityVersion = STREAM_HB_OBSERVABILITY_VERSION_V1;
  input.pTaskMetrics = taosArrayInit(1, sizeof(SStreamTaskMetricsEntry));
  SStreamTaskMetricsEntry metric = buildEmptyMetricEntry(0, 101, 201, 301);
  ASSERT_NE(taosArrayPush(input.pTaskMetrics, &metric), nullptr);
  std::vector<char> bytes = encodeHeartbeat(input);
  uint32_t          tailOffset = locateHeartbeatTail(bytes);
  int32_t           tailLength = readI32(bytes, tailOffset + sizeof(int32_t));
  uint32_t          entryLengthOffset = tailOffset + 3 * sizeof(int32_t) + sizeof(int32_t) + 3 * sizeof(int64_t);
  writeI32(&bytes, entryLengthOffset, tailLength);

  SStreamHbMsg output = {};
  SDecoder     decoder = {};
  tDecoderInit(&decoder, reinterpret_cast<uint8_t*>(bytes.data()), static_cast<uint32_t>(bytes.size()));
  EXPECT_EQ(tDecodeStreamHbMsg(&decoder, &output), TSDB_CODE_INVALID_MSG);
  tDecoderClear(&decoder);
  tCleanupStreamHbMsg(&input, true);
  tCleanupStreamHbMsg(&output, true);
}

TEST(StreamMsgTest, CleanupFreesNestedRecalculationArrays) {
  SStreamHbMsg msg = {};
  msg.pVgLeaders = taosArrayInit(1, sizeof(int32_t));
  int32_t vgId = 1;
  ASSERT_NE(taosArrayPush(msg.pVgLeaders, &vgId), nullptr);
  msg.pStreamReq = taosArrayInit(0, sizeof(int32_t));
  msg.pStreamStatus = taosArrayInit(1, sizeof(SStmTaskStatusMsg));
  SStmTaskStatusMsg task = {};
  ASSERT_NE(taosArrayPush(msg.pStreamStatus, &task), nullptr);
  msg.pTriggerStatus = taosArrayInit(1, sizeof(SSTriggerRuntimeStatus));
  SSTriggerRuntimeStatus trigger = {};
  trigger.userRecalcs = taosArrayInit(0, sizeof(SSTriggerRecalcProgress));
  ASSERT_NE(taosArrayPush(msg.pTriggerStatus, &trigger), nullptr);
  msg.pTaskMetrics = taosArrayInit(1, sizeof(SStreamTaskMetricsEntry));
  SStreamTaskMetricsEntry entry = buildTriggerMetricEntry(0, 101, 201, 301);
  entry.snapshot.pRecalculates = taosArrayInit(1, sizeof(SStreamRecalcSnapshot));
  SStreamRecalcSnapshot recalc = {
      .recalcId = 401,
      .start = 1000,
      .end = 2000,
      .progressPct = 42,
      .status = STREAM_RECALC_STATUS_RUNNING,
  };
  ASSERT_NE(taosArrayPush(entry.snapshot.pRecalculates, &recalc), nullptr);
  ASSERT_NE(taosArrayPush(msg.pTaskMetrics, &entry), nullptr);

  tCleanupStreamHbMsg(&msg, true);
  EXPECT_EQ(msg.pVgLeaders, nullptr);
  EXPECT_EQ(msg.pStreamReq, nullptr);
  EXPECT_EQ(msg.pStreamStatus, nullptr);
  EXPECT_EQ(msg.pTriggerStatus, nullptr);
  EXPECT_EQ(msg.pTaskMetrics, nullptr);
  tCleanupStreamHbMsg(&msg, true);
}

TEST(StreamMsgTest, HeartbeatEncodedSizeMustFitInt32) {
  SStreamHbMsg input = buildHeartbeatWithTwoTaskStatuses();
  SEncoder     encoder = {};
  tEncoderInit(&encoder, nullptr, 0);
  encoder.pos = INT32_MAX - 1;

  EXPECT_EQ(tEncodeStreamHbMsg(&encoder, &input), TSDB_CODE_OUT_OF_RANGE);

  tEncoderClear(&encoder);
  tCleanupStreamHbMsg(&input, true);
}

TEST(td_msg_test, stream_hb_msg_backward_compat_without_extra_error_messages) {
  SStreamHbMsg req = {0};
  req.dnodeId = 11;
  req.streamGId = 22;
  req.snodeId = 33;
  req.runnerThreadNum = 44;

  std::vector<char> buf(256, 0);
  int32_t           len = serializeOldStreamHbMsg(buf.data(), (int32_t)buf.size(), &req);
  ASSERT_GT(len, 0);

  SStreamHbMsg out = {0};
  SDecoder     decoder = {0};
  tDecoderInit(&decoder, (uint8_t*)buf.data(), len);
  ASSERT_EQ(tDecodeStreamHbMsg(&decoder, &out), 0);
  ASSERT_EQ(out.dnodeId, req.dnodeId);
  ASSERT_EQ(out.streamGId, req.streamGId);
  ASSERT_EQ(out.snodeId, req.snodeId);
  ASSERT_EQ(out.runnerThreadNum, req.runnerThreadNum);
  ASSERT_EQ(taosArrayGetSize(out.pStreamStatus), 0);
  ASSERT_EQ(taosArrayGetSize(out.pTriggerStatus), 0);

  tCleanupStreamHbMsg(&out, true);
  tDecoderClear(&decoder);
}

TEST(StreamMsgTest, TriggerRuntimeStatusKeepsRecalcSessionCount) {
  SSTriggerRuntimeStatus input = {
      .autoRecalcNum = 11,
      .realtimeSessionNum = 22,
      .historySessionNum = 33,
      .recalcSessionNum = 44,
      .histroyProgress = 55,
  };
  input.userRecalcs = taosArrayInit(0, sizeof(SSTriggerRecalcProgress));

  char     buffer[256] = {0};
  SEncoder encoder = {0};
  tEncoderInit(&encoder, reinterpret_cast<uint8_t*>(buffer), sizeof(buffer));
  ASSERT_EQ(tEncodeSSTriggerRuntimeStatus(&encoder, &input), 0);

  SSTriggerRuntimeStatus output = {0};
  SDecoder               decoder = {0};
  tDecoderInit(&decoder, reinterpret_cast<uint8_t*>(buffer), encoder.pos);
  ASSERT_EQ(tDecodeSSTriggerRuntimeStatus(&decoder, &output), 0);
  EXPECT_EQ(output.realtimeSessionNum, 22);
  EXPECT_EQ(output.historySessionNum, 33);
  EXPECT_EQ(output.recalcSessionNum, 44);

  tFreeSSTriggerRuntimeStatus(&input);
  tFreeSSTriggerRuntimeStatus(&output);
}

TEST(td_msg_test, stream_rollup_group_leaf_extracts_last_nchar_segment) {
  TdUcs4            path[] = {'A', '.', 'B', '.', 'C'};
  SStreamGroupValue value = {0};
  value.data.type = TSDB_DATA_TYPE_NCHAR;
  value.data.pData = (uint8_t*)path;
  value.data.nData = sizeof(path);

  const char* leaf = NULL;
  int32_t     leafLen = 0;
  ASSERT_EQ(tGetStreamRollupGroupLeaf(&value, &leaf, &leafLen), 0);
  ASSERT_EQ(leafLen, (int32_t)sizeof(TdUcs4));
  ASSERT_EQ(*(const TdUcs4*)leaf, (TdUcs4)'C');
}

TEST(td_msg_test, trigger_calc_request_preserves_event_condition_path) {
  SArray* params = taosArrayInit(0, sizeof(SSTriggerCalcParam));
  ASSERT_NE(params, nullptr);
  SArray* groupColVals = taosArrayInit(0, sizeof(SStreamGroupValue));
  ASSERT_NE(groupColVals, nullptr);

  const int32_t kEventWindowClose = 1;
  const int32_t kEventWindowOpen = 2;

  SSTriggerCalcParam param = {0};
  param.triggerTime = 100;
  param.notifyType = kEventWindowOpen;
  param.eventConditionPath = (char*)"0.1";
  param.extraNotifyContent = (char*)"{\"event\":\"open\"}";
  ASSERT_NE(taosArrayPush(params, &param), nullptr);

  SSTriggerCalcParam emptyPathParam = {0};
  emptyPathParam.triggerTime = 200;
  emptyPathParam.notifyType = kEventWindowClose;
  ASSERT_NE(taosArrayPush(params, &emptyPathParam), nullptr);

  SSTriggerCalcRequest req = {0};
  req.streamId = 1;
  req.runnerTaskId = 2;
  req.sessionId = 3;
  req.triggerType = STREAM_TRIGGER_EVENT;
  req.gid = 4;
  req.params = params;
  req.groupColVals = groupColVals;

  int32_t len = tSerializeSTriggerCalcRequest(NULL, 0, &req);
  ASSERT_GT(len, 0);
  std::vector<char> buf(len);
  ASSERT_EQ(tSerializeSTriggerCalcRequest(buf.data(), len, &req), len);

  SSTriggerCalcRequest out = {0};
  ASSERT_EQ(tDeserializeSTriggerCalcRequest(buf.data(), len, &out), 0);
  ASSERT_NE(out.params, nullptr);
  ASSERT_EQ(taosArrayGetSize(out.params), 2);

  SSTriggerCalcParam* first = (SSTriggerCalcParam*)taosArrayGet(out.params, 0);
  ASSERT_NE(first, nullptr);
  EXPECT_EQ(first->notifyType, kEventWindowOpen);
  ASSERT_NE(first->eventConditionPath, nullptr);
  EXPECT_STREQ(first->eventConditionPath, "0.1");
  ASSERT_NE(first->extraNotifyContent, nullptr);
  EXPECT_STREQ(first->extraNotifyContent, "{\"event\":\"open\"}");

  SSTriggerCalcParam* second = (SSTriggerCalcParam*)taosArrayGet(out.params, 1);
  ASSERT_NE(second, nullptr);
  EXPECT_EQ(second->notifyType, kEventWindowClose);
  ASSERT_NE(second->eventConditionPath, nullptr);
  EXPECT_STREQ(second->eventConditionPath, "");
  EXPECT_EQ(second->extraNotifyContent, nullptr);

  tDestroySTriggerCalcRequest(&out);
  taosArrayDestroy(groupColVals);
  taosArrayDestroy(params);
}

TEST(td_msg_test, stream_runtime_info_preserves_current_event_condition_path) {
  SArray* params = taosArrayInit(0, sizeof(SSTriggerCalcParam));
  ASSERT_NE(params, nullptr);
  SArray* groupColVals = taosArrayInit(0, sizeof(SStreamGroupValue));
  ASSERT_NE(groupColVals, nullptr);

  SSTriggerCalcParam param = {0};
  param.triggerTime = 100;
  param.notifyType = 2;
  param.eventConditionPath = (char*)"0.1";
  param.extraNotifyContent = (char*)"{\"event\":\"open\"}";
  ASSERT_NE(taosArrayPush(params, &param), nullptr);

  SStreamRuntimeFuncInfo info = {0};
  info.pStreamPesudoFuncVals = params;
  info.pStreamPartColVals = groupColVals;
  info.curEventConditionPath = (char*)"0.1";
  info.groupId = 10;
  info.rollupTbCount = 11;
  info.curWindow = {.skey = 12, .ekey = 13};
  info.curIdx = 0;
  info.sessionId = 14;
  info.triggerType = 15;
  info.isWindowTrigger = true;
  info.precision = TSDB_TIME_PRECISION_MILLI;
  info.streamGen = 16;

  SEncoder encoder = {0};
  tEncoderInit(&encoder, nullptr, 0);
  ASSERT_EQ(tSerializeStRtFuncInfo(&encoder, &info, true, false), 0);
  int32_t len = encoder.pos;
  ASSERT_GT(len, 0);
  tEncoderClear(&encoder);

  std::vector<uint8_t> buf(len);
  tEncoderInit(&encoder, buf.data(), len);
  ASSERT_EQ(tSerializeStRtFuncInfo(&encoder, &info, true, false), 0);
  tEncoderClear(&encoder);

  SDecoder decoder = {0};
  tDecoderInit(&decoder, buf.data(), len);
  SStreamRuntimeFuncInfo out = {0};
  ASSERT_EQ(tDeserializeStRtFuncInfo(&decoder, &out), 0);
  tDecoderClear(&decoder);

  ASSERT_NE(out.pStreamPesudoFuncVals, nullptr);
  ASSERT_EQ(taosArrayGetSize(out.pStreamPesudoFuncVals), 1);
  SSTriggerCalcParam* decoded = (SSTriggerCalcParam*)taosArrayGet(out.pStreamPesudoFuncVals, 0);
  ASSERT_NE(decoded, nullptr);
  EXPECT_EQ(decoded->triggerTime, param.triggerTime);
  EXPECT_EQ(decoded->eventConditionPath, nullptr);
  EXPECT_EQ(decoded->extraNotifyContent, nullptr);
  ASSERT_NE(out.curEventConditionPath, nullptr);
  EXPECT_STREQ(out.curEventConditionPath, "0.1");
  EXPECT_EQ(out.groupId, info.groupId);
  EXPECT_EQ(out.rollupTbCount, info.rollupTbCount);

  tDestroyStRtFuncInfo(&out);
  taosArrayDestroy(groupColVals);
  taosArrayDestroy(params);
}

#include "SClientHbBatchReq.cpp"
#include "SCMSubscribeReq.cpp"
#include "SDeleteRes.cpp"
#include "SMqCommitCursorReq.cpp"
// Verify the encode/decode roundtrip of each vnode's per-target snapshot progress array pSnapProgress in a status req.
// Build 2 SVnodeSnapProgress entries, serialize then deserialize, and assert the group count and each field match.
TEST(td_msg_test, status_req_snap_progress_roundtrip) {
  SStatusReq req = {0};
  req.dnodeId = 1;
  req.pVloads = taosArrayInit(1, sizeof(SVnodeLoad));
  ASSERT_NE(req.pVloads, nullptr);

  SVnodeLoad load = {0};
  load.vgId = 2;
  load.syncState = 2;  // leader (this test only cares about pSnapProgress encode/decode; the exact syncState value is irrelevant)
  // Two per-target progress entries: target dnode 2 and 3
  load.pSnapProgress = taosArrayInit(2, sizeof(SVnodeSnapProgress));
  ASSERT_NE(load.pSnapProgress, nullptr);
  SVnodeSnapProgress p1 = {0};
  p1.destDnodeId = 2;
  p1.snapTotalSize = 1000;
  p1.snapTransferredSize = 400;
  ASSERT_NE(taosArrayPush(load.pSnapProgress, &p1), nullptr);
  SVnodeSnapProgress p2 = {0};
  p2.destDnodeId = 3;
  p2.snapTotalSize = 2000;
  p2.snapTransferredSize = 500;
  ASSERT_NE(taosArrayPush(load.pSnapProgress, &p2), nullptr);
  ASSERT_NE(taosArrayPush(req.pVloads, &load), nullptr);

  int32_t size = tSerializeSStatusReq(NULL, 0, &req);
  ASSERT_GT(size, 0);
  std::vector<char> buf(size, 0);
  ASSERT_EQ(tSerializeSStatusReq(buf.data(), size, &req), size);

  SStatusReq out = {0};
  ASSERT_EQ(tDeserializeSStatusReq(buf.data(), size, &out), 0);
  ASSERT_EQ((int32_t)taosArrayGetSize(out.pVloads), 1);
  SVnodeLoad* pOutLoad = (SVnodeLoad*)taosArrayGet(out.pVloads, 0);
  ASSERT_EQ(pOutLoad->vgId, 2);
  ASSERT_EQ((int32_t)taosArrayGetSize(pOutLoad->pSnapProgress), 2);
  SVnodeSnapProgress* op1 = (SVnodeSnapProgress*)taosArrayGet(pOutLoad->pSnapProgress, 0);
  SVnodeSnapProgress* op2 = (SVnodeSnapProgress*)taosArrayGet(pOutLoad->pSnapProgress, 1);
  ASSERT_EQ(op1->destDnodeId, 2);
  ASSERT_EQ(op1->snapTotalSize, 1000);
  ASSERT_EQ(op1->snapTransferredSize, 400);
  ASSERT_EQ(op2->destDnodeId, 3);
  ASSERT_EQ(op2->snapTotalSize, 2000);
  ASSERT_EQ(op2->snapTransferredSize, 500);

  tFreeSStatusReq(&req);
  tFreeSStatusReq(&out);
}

// Verify the legacy case with no progress group (pSnapProgress=NULL): after decode it should be empty and not crash.
TEST(td_msg_test, status_req_snap_progress_empty) {
  SStatusReq req = {0};
  req.dnodeId = 1;
  req.pVloads = taosArrayInit(1, sizeof(SVnodeLoad));
  ASSERT_NE(req.pVloads, nullptr);
  SVnodeLoad load = {0};
  load.vgId = 5;
  load.pSnapProgress = NULL;  // no progress reported
  ASSERT_NE(taosArrayPush(req.pVloads, &load), nullptr);

  int32_t size = tSerializeSStatusReq(NULL, 0, &req);
  ASSERT_GT(size, 0);
  std::vector<char> buf(size, 0);
  ASSERT_EQ(tSerializeSStatusReq(buf.data(), size, &req), size);

  SStatusReq out = {0};
  ASSERT_EQ(tDeserializeSStatusReq(buf.data(), size, &out), 0);
  ASSERT_EQ((int32_t)taosArrayGetSize(out.pVloads), 1);
  SVnodeLoad* pOutLoad = (SVnodeLoad*)taosArrayGet(out.pVloads, 0);
  ASSERT_EQ(pOutLoad->vgId, 5);
  // No progress: plen encodes as 0, and after decode pSnapProgress stays NULL (size treated as 0)
  ASSERT_EQ((int32_t)taosArrayGetSize(pOutLoad->pSnapProgress), 0);

  tFreeSStatusReq(&req);
  tFreeSStatusReq(&out);
}

int main(int argc, char **argv) {
  processCommandArgs(argc, argv);

  testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}

TEST(td_msg_test, vtb_tag_cond_codec) {
  SVTagCondReq req = {0};
  req.header.vgId = 7;
  tstrncpy(req.dbFName, "1.db_series", sizeof(req.dbFName));
  req.uid = 0x123456789aLL;

  int32_t reqSize = tSerializeSVTagCondReq(NULL, 0, &req);
  ASSERT_GT(reqSize, 0);
  std::vector<char> reqBuf(reqSize, 0);
  ASSERT_EQ(tSerializeSVTagCondReq(reqBuf.data(), reqSize, &req), reqSize);

  SVTagCondReq reqOut = {0};
  ASSERT_EQ(tDeserializeSVTagCondReq(reqBuf.data(), reqSize, &reqOut), 0);
  ASSERT_STREQ(reqOut.dbFName, req.dbFName);
  ASSERT_EQ(reqOut.uid, req.uid);

  SVTagCondRsp rsp = {0};
  rsp.pEntries = taosArrayInit(2, sizeof(SVTagCondEntry));
  ASSERT_NE(rsp.pEntries, nullptr);
  SVTagCondEntry e1 = {0};
  e1.colId = 2;
  e1.tagCondJson = (char*)"COND_JSON_A";
  e1.tagCondLen = (int32_t)strlen(e1.tagCondJson);
  ASSERT_NE(taosArrayPush(rsp.pEntries, &e1), nullptr);
  SVTagCondEntry e2 = {0};
  e2.colId = 5;
  e2.tagCondJson = (char*)"COND_JSON_B2";
  e2.tagCondLen = (int32_t)strlen(e2.tagCondJson);
  ASSERT_NE(taosArrayPush(rsp.pEntries, &e2), nullptr);
  rsp.numOfRefs = 2;

  rsp.pFilterConds = taosArrayInit(2, sizeof(SVtbColFilterCond));
  ASSERT_NE(rsp.pFilterConds, nullptr);
  SVtbColFilterCond f1 = {0};
  f1.colId = 2;
  f1.filterCondJson = (char*)"FILTER_COND_A";
  f1.filterCondLen = (int32_t)strlen(f1.filterCondJson);
  ASSERT_NE(taosArrayPush(rsp.pFilterConds, &f1), nullptr);
  SVtbColFilterCond f2 = {0};
  f2.colId = 7;
  f2.filterCondJson = (char*)"FILTER_COND_B2";
  f2.filterCondLen = (int32_t)strlen(f2.filterCondJson);
  ASSERT_NE(taosArrayPush(rsp.pFilterConds, &f2), nullptr);
  rsp.numOfFilterConds = 2;

  int32_t rspSize = tSerializeSVTagCondRsp(NULL, 0, &rsp);
  ASSERT_GT(rspSize, 0);
  std::vector<char> rspBuf(rspSize, 0);
  ASSERT_EQ(tSerializeSVTagCondRsp(rspBuf.data(), rspSize, &rsp), rspSize);

  SVTagCondRsp rspOut = {0};
  ASSERT_EQ(tDeserializeSVTagCondRsp(rspBuf.data(), rspSize, &rspOut), 0);
  ASSERT_EQ(rspOut.numOfRefs, 2);
  ASSERT_EQ((int32_t)taosArrayGetSize(rspOut.pEntries), 2);
  SVTagCondEntry* p0 = (SVTagCondEntry*)taosArrayGet(rspOut.pEntries, 0);
  SVTagCondEntry* p1 = (SVTagCondEntry*)taosArrayGet(rspOut.pEntries, 1);
  ASSERT_EQ(p0->colId, 2);
  ASSERT_STREQ(p0->tagCondJson, "COND_JSON_A");
  ASSERT_EQ(p1->colId, 5);
  ASSERT_STREQ(p1->tagCondJson, "COND_JSON_B2");

  ASSERT_EQ(rspOut.numOfFilterConds, 2);
  ASSERT_EQ((int32_t)taosArrayGetSize(rspOut.pFilterConds), 2);
  SVtbColFilterCond* pFilter0 = (SVtbColFilterCond*)taosArrayGet(rspOut.pFilterConds, 0);
  SVtbColFilterCond* pFilter1 = (SVtbColFilterCond*)taosArrayGet(rspOut.pFilterConds, 1);
  ASSERT_EQ(pFilter0->colId, 2);
  ASSERT_EQ(pFilter0->filterCondLen, (int32_t)strlen("FILTER_COND_A"));
  ASSERT_STREQ(pFilter0->filterCondJson, "FILTER_COND_A");
  ASSERT_EQ(pFilter1->colId, 7);
  ASSERT_EQ(pFilter1->filterCondLen, (int32_t)strlen("FILTER_COND_B2"));
  ASSERT_STREQ(pFilter1->filterCondJson, "FILTER_COND_B2");

  taosArrayDestroy(rsp.pEntries);   // shallow: e1/e2 json are literals
  taosArrayDestroy(rsp.pFilterConds);  // shallow: f1/f2 json are literals
  tDestroySVTagCondRsp(&rspOut);    // deep free decoded copies
}

TEST(td_msg_test, ext_orig_tbl_reader_management_protocol_roundtrips_and_validates_bindings) {
  SStreamExtOrigTblReaderReq req = {0};
  req.registryEntryId = 1001;
  req.deploymentGeneration = 7;
  req.protocolVersion = STREAM_EXT_ORIGTBL_READER_PROTOCOL_VERSION;
  req.capabilities = STREAM_EXT_ORIGTBL_READER_CAP_CREATE | STREAM_EXT_ORIGTBL_READER_CAP_START |
                     STREAM_EXT_ORIGTBL_READER_CAP_PATCH | STREAM_EXT_ORIGTBL_READER_CAP_RECOVER;
  req.sourceType = EXT_SOURCE_MYSQL;
  req.sourceConfigVersion = 17;
  tstrncpy(req.identity.sourceName, "mysql-source", sizeof(req.identity.sourceName));
  tstrncpy(req.identity.dbName, "metrics", sizeof(req.identity.dbName));
  tstrncpy(req.identity.schemaName, "public", sizeof(req.identity.schemaName));
  tstrncpy(req.identity.tableName, "cpu", sizeof(req.identity.tableName));
  req.tagCondJson = taosStrdup("{\\\"host\\\":\\\"node-a\\\"}");
  ASSERT_NE(req.tagCondJson, nullptr);
  req.tagCondLen = (int32_t)strlen(req.tagCondJson);
  req.bindings = taosArrayInit(2, sizeof(SStreamExtOrigTblReaderBinding));
  ASSERT_NE(req.bindings, nullptr);

  SStreamExtOrigTblReaderBinding binding = {0};
  binding.bindingId = 91;
  binding.virtualUid = 3001;
  binding.virtualGid = 44;
  binding.virtualSlot = 2;
  binding.kind = STREAM_EXT_ORIGTBL_READER_BINDING_TRIGGER;
  tstrncpy(binding.externalColumn, "usage", sizeof(binding.externalColumn));
  binding.expectedType = TSDB_DATA_TYPE_DOUBLE;
  binding.resultColumnSlot = 5;
  ASSERT_NE(taosArrayPush(req.bindings, &binding), nullptr);

  SStreamExtOrigTblReaderBinding calcBinding = {0};
  calcBinding.bindingId = 92;
  calcBinding.virtualUid = 3001;
  calcBinding.virtualGid = 44;
  calcBinding.virtualSlot = 6;
  calcBinding.kind = STREAM_EXT_ORIGTBL_READER_BINDING_CALC;
  tstrncpy(calcBinding.externalColumn, "voltage", sizeof(calcBinding.externalColumn));
  calcBinding.expectedType = TSDB_DATA_TYPE_FLOAT;
  calcBinding.expectedPrecision = 3;
  calcBinding.expectedScale = 4;
  calcBinding.resultColumnSlot = 9;
  ASSERT_NE(taosArrayPush(req.bindings, &calcBinding), nullptr);

  SEncoder encoder = {0};
  tEncoderInit(&encoder, NULL, 0);
  ASSERT_EQ(tEncodeSStreamExtOrigTblReaderReq(&encoder, &req), 0);
  int32_t len = encoder.pos;
  tEncoderClear(&encoder);
  ASSERT_GT(len, 0);

  std::vector<uint8_t> buf(len, 0);
  tEncoderInit(&encoder, buf.data(), len);
  ASSERT_EQ(tEncodeSStreamExtOrigTblReaderReq(&encoder, &req), 0);
  tEncoderClear(&encoder);

  SStreamExtOrigTblReaderReq out = {0};
  SDecoder decoder = {0};
  tDecoderInit(&decoder, buf.data(), len);
  ASSERT_EQ(tDecodeSStreamExtOrigTblReaderReq(&decoder, &out), 0);
  tDecoderClear(&decoder);
  ASSERT_EQ(out.registryEntryId, req.registryEntryId);
  ASSERT_EQ(out.deploymentGeneration, req.deploymentGeneration);
  ASSERT_EQ(out.protocolVersion, STREAM_EXT_ORIGTBL_READER_PROTOCOL_VERSION);
  ASSERT_EQ(out.capabilities, req.capabilities);
  ASSERT_EQ(out.sourceType, EXT_SOURCE_MYSQL);
  ASSERT_EQ(out.sourceConfigVersion, req.sourceConfigVersion);
  ASSERT_STREQ(out.identity.sourceName, "mysql-source");
  ASSERT_STREQ(out.identity.dbName, "metrics");
  ASSERT_EQ((int32_t)taosArrayGetSize(out.bindings), 2);
  ASSERT_STREQ(out.tagCondJson, req.tagCondJson);
  SStreamExtOrigTblReaderBinding* outBinding =
      (SStreamExtOrigTblReaderBinding*)taosArrayGet(out.bindings, 0);
  ASSERT_EQ(outBinding->bindingId, binding.bindingId);
  ASSERT_EQ(outBinding->virtualUid, binding.virtualUid);
  ASSERT_EQ(outBinding->virtualGid, binding.virtualGid);
  ASSERT_EQ(outBinding->virtualSlot, binding.virtualSlot);
  ASSERT_EQ(outBinding->kind, STREAM_EXT_ORIGTBL_READER_BINDING_TRIGGER);
  ASSERT_STREQ(outBinding->externalColumn, "usage");
  ASSERT_EQ(outBinding->expectedType, TSDB_DATA_TYPE_DOUBLE);
  ASSERT_EQ(outBinding->resultColumnSlot, binding.resultColumnSlot);
  SStreamExtOrigTblReaderBinding* outCalcBinding =
      (SStreamExtOrigTblReaderBinding*)taosArrayGet(out.bindings, 1);
  ASSERT_EQ(outCalcBinding->bindingId, calcBinding.bindingId);
  ASSERT_EQ(outCalcBinding->virtualUid, calcBinding.virtualUid);
  ASSERT_EQ(outCalcBinding->virtualGid, calcBinding.virtualGid);
  ASSERT_EQ(outCalcBinding->virtualSlot, calcBinding.virtualSlot);
  ASSERT_EQ(outCalcBinding->kind, STREAM_EXT_ORIGTBL_READER_BINDING_CALC);
  ASSERT_STREQ(outCalcBinding->externalColumn, "voltage");
  ASSERT_EQ(outCalcBinding->expectedType, calcBinding.expectedType);
  ASSERT_EQ(outCalcBinding->expectedPrecision, calcBinding.expectedPrecision);
  ASSERT_EQ(outCalcBinding->expectedScale, calcBinding.expectedScale);
  ASSERT_EQ(outCalcBinding->resultColumnSlot, calcBinding.resultColumnSlot);

  SStreamExtOrigTblReaderReq* clone = NULL;
  ASSERT_EQ(tCloneSStreamExtOrigTblReaderReq(&out, &clone), 0);
  ASSERT_NE(clone, nullptr);
  outBinding->bindingId = 92;
  ASSERT_EQ(((SStreamExtOrigTblReaderBinding*)taosArrayGet(clone->bindings, 0))->bindingId, 91);
  ASSERT_EQ(((SStreamExtOrigTblReaderBinding*)taosArrayGet(clone->bindings, 1))->kind,
            STREAM_EXT_ORIGTBL_READER_BINDING_CALC);

  SStreamExtOrigTblReaderRsp rsp = {0};
  rsp.registryEntryId = req.registryEntryId;
  rsp.deploymentGeneration = req.deploymentGeneration;
  rsp.protocolVersion = req.protocolVersion;
  rsp.capabilities = req.capabilities;
  rsp.identity = req.identity;
  rsp.readerTaskAddr.taskId = 901;
  rsp.readerTaskAddr.nodeId = 7;
  rsp.acceptedTriggerBindingCount = 1;
  rsp.acceptedCalcBindingCount = 1;
  rsp.code = TSDB_CODE_SUCCESS;
  rsp.results = taosArrayInit(1, sizeof(SStreamExtOrigTblReaderResult));
  ASSERT_NE(rsp.results, nullptr);
  SStreamExtOrigTblReaderResult result = {0};
  result.binding = binding;
  result.actualType = TSDB_DATA_TYPE_DOUBLE;
  result.code = TSDB_CODE_SUCCESS;
  ASSERT_NE(taosArrayPush(rsp.results, &result), nullptr);
  SStreamExtOrigTblReaderResult calcResult = {0};
  calcResult.binding = calcBinding;
  calcResult.actualType = TSDB_DATA_TYPE_FLOAT;
  calcResult.code = TSDB_CODE_SUCCESS;
  ASSERT_NE(taosArrayPush(rsp.results, &calcResult), nullptr);

  tEncoderInit(&encoder, NULL, 0);
  ASSERT_EQ(tEncodeSStreamExtOrigTblReaderRsp(&encoder, &rsp), 0);
  len = encoder.pos;
  tEncoderClear(&encoder);
  buf.assign(len, 0);
  tEncoderInit(&encoder, buf.data(), len);
  ASSERT_EQ(tEncodeSStreamExtOrigTblReaderRsp(&encoder, &rsp), 0);
  tEncoderClear(&encoder);

  SStreamExtOrigTblReaderRsp rspOut = {0};
  tDecoderInit(&decoder, buf.data(), len);
  ASSERT_EQ(tDecodeSStreamExtOrigTblReaderRsp(&decoder, &rspOut), 0);
  tDecoderClear(&decoder);
  ASSERT_EQ((int32_t)taosArrayGetSize(rspOut.results), 2);
  ASSERT_EQ(rspOut.readerTaskAddr.taskId, rsp.readerTaskAddr.taskId);
  ASSERT_EQ(rspOut.readerTaskAddr.nodeId, rsp.readerTaskAddr.nodeId);
  ASSERT_EQ(rspOut.acceptedTriggerBindingCount, 1);
  ASSERT_EQ(rspOut.acceptedCalcBindingCount, 1);
  ASSERT_EQ(rspOut.code, TSDB_CODE_SUCCESS);
  SStreamExtOrigTblReaderResult* outResult =
      (SStreamExtOrigTblReaderResult*)taosArrayGet(rspOut.results, 0);
  ASSERT_EQ(outResult->binding.bindingId, binding.bindingId);
  ASSERT_EQ(outResult->binding.virtualUid, binding.virtualUid);
  ASSERT_EQ(outResult->binding.virtualGid, binding.virtualGid);
  ASSERT_EQ(outResult->binding.virtualSlot, binding.virtualSlot);
  ASSERT_EQ(outResult->binding.kind, STREAM_EXT_ORIGTBL_READER_BINDING_TRIGGER);
  ASSERT_STREQ(outResult->binding.externalColumn, "usage");
  ASSERT_EQ(outResult->binding.expectedType, binding.expectedType);
  ASSERT_EQ(outResult->binding.resultColumnSlot, binding.resultColumnSlot);
  ASSERT_EQ(outResult->actualType, TSDB_DATA_TYPE_DOUBLE);
  ASSERT_EQ(outResult->code, TSDB_CODE_SUCCESS);
  SStreamExtOrigTblReaderResult* outCalcResult =
      (SStreamExtOrigTblReaderResult*)taosArrayGet(rspOut.results, 1);
  ASSERT_EQ(outCalcResult->binding.bindingId, calcBinding.bindingId);
  ASSERT_EQ(outCalcResult->binding.virtualUid, calcBinding.virtualUid);
  ASSERT_EQ(outCalcResult->binding.virtualGid, calcBinding.virtualGid);
  ASSERT_EQ(outCalcResult->binding.virtualSlot, calcBinding.virtualSlot);
  ASSERT_EQ(outCalcResult->binding.kind, STREAM_EXT_ORIGTBL_READER_BINDING_CALC);
  ASSERT_STREQ(outCalcResult->binding.externalColumn, "voltage");
  ASSERT_EQ(outCalcResult->binding.expectedType, calcBinding.expectedType);
  ASSERT_EQ(outCalcResult->binding.resultColumnSlot, calcBinding.resultColumnSlot);
  ASSERT_EQ(outCalcResult->actualType, TSDB_DATA_TYPE_FLOAT);
  ASSERT_STREQ(rspOut.identity.sourceName, "mysql-source");
  ASSERT_STREQ(rspOut.identity.dbName, "metrics");
  ASSERT_STREQ(rspOut.identity.schemaName, "public");
  ASSERT_STREQ(rspOut.identity.tableName, "cpu");

  SStreamMgmtReq mgmtReq = {0};
  mgmtReq.reqId = 123;
  mgmtReq.type = STREAM_MGMT_REQ_TRIGGER_EXT_ORIGTBL_READER;
  mgmtReq.cont.pExtOrigTblReader = &req;
  tEncoderInit(&encoder, NULL, 0);
  ASSERT_EQ(tEncodeSStreamMgmtReq(&encoder, &mgmtReq), 0);
  len = encoder.pos;
  tEncoderClear(&encoder);
  buf.assign(len, 0);
  tEncoderInit(&encoder, buf.data(), len);
  ASSERT_EQ(tEncodeSStreamMgmtReq(&encoder, &mgmtReq), 0);
  tEncoderClear(&encoder);
  SStreamMgmtReq mgmtReqOut = {0};
  tDecoderInit(&decoder, buf.data(), len);
  ASSERT_EQ(tDecodeSStreamMgmtReq(&decoder, &mgmtReqOut), 0);
  tDecoderClear(&decoder);
  ASSERT_EQ(mgmtReqOut.reqId, mgmtReq.reqId);
  ASSERT_STREQ(mgmtReqOut.cont.pExtOrigTblReader->identity.sourceName, "mysql-source");
  tFreeSStreamMgmtReq(&mgmtReqOut);

  SStreamMgmtRsp mgmtRsp = {};
  mgmtRsp.header.msgType = STREAM_MSG_EXT_ORIGTBL_READER_INFO;
  mgmtRsp.reqId = mgmtReq.reqId;
  mgmtRsp.cont.pExtOrigTblReader = &rsp;
  tEncoderInit(&encoder, NULL, 0);
  ASSERT_EQ(tEncodeSStreamMgmtRsp(&encoder, &mgmtRsp), 0);
  len = encoder.pos;
  tEncoderClear(&encoder);
  buf.assign(len, 0);
  tEncoderInit(&encoder, buf.data(), len);
  ASSERT_EQ(tEncodeSStreamMgmtRsp(&encoder, &mgmtRsp), 0);
  tEncoderClear(&encoder);
  SStreamMgmtRsp mgmtRspOut = {};
  tDecoderInit(&decoder, buf.data(), len);
  ASSERT_EQ(tDecodeSStreamMgmtRsp(&decoder, &mgmtRspOut), 0);
  tDecoderClear(&decoder);
  ASSERT_EQ(mgmtRspOut.header.msgType, STREAM_MSG_EXT_ORIGTBL_READER_INFO);
  ASSERT_STREQ(mgmtRspOut.cont.pExtOrigTblReader->identity.sourceName, "mysql-source");
  tFreeSStreamMgmtRsp(&mgmtRspOut);

  SStreamMgmtReq mixedReq = {};
  mixedReq.reqId = 124;
  mixedReq.type = STREAM_MGMT_REQ_TRIGGER_MIXED_ORIGTBL_READER;
  mixedReq.cont.pReqs = taosArrayInit(1, sizeof(SStreamDbTableName));
  ASSERT_NE(mixedReq.cont.pReqs, nullptr);
  SStreamDbTableName internal = {};
  tstrncpy(internal.dbFName, "1.db", sizeof(internal.dbFName));
  tstrncpy(internal.tbName, "meters", sizeof(internal.tbName));
  ASSERT_NE(taosArrayPush(mixedReq.cont.pReqs, &internal), nullptr);
  mixedReq.cont.pExtOrigTblReaders = taosArrayInit(1, sizeof(SStreamExtOrigTblReaderReq));
  ASSERT_NE(mixedReq.cont.pExtOrigTblReaders, nullptr);
  ASSERT_NE(taosArrayPush(mixedReq.cont.pExtOrigTblReaders, &req), nullptr);
  tEncoderInit(&encoder, NULL, 0);
  ASSERT_EQ(tEncodeSStreamMgmtReq(&encoder, &mixedReq), 0);
  len = encoder.pos;
  tEncoderClear(&encoder);
  buf.assign(len, 0);
  tEncoderInit(&encoder, buf.data(), len);
  ASSERT_EQ(tEncodeSStreamMgmtReq(&encoder, &mixedReq), 0);
  tEncoderClear(&encoder);
  SStreamMgmtReq mixedOut = {};
  tDecoderInit(&decoder, buf.data(), len);
  ASSERT_EQ(tDecodeSStreamMgmtReq(&decoder, &mixedOut), 0);
  tDecoderClear(&decoder);
  ASSERT_EQ(mixedOut.type, STREAM_MGMT_REQ_TRIGGER_MIXED_ORIGTBL_READER);
  ASSERT_EQ((int32_t)taosArrayGetSize(mixedOut.cont.pReqs), 1);
  ASSERT_EQ((int32_t)taosArrayGetSize(mixedOut.cont.pExtOrigTblReaders), 1);
  ASSERT_STREQ(((SStreamDbTableName*)taosArrayGet(mixedOut.cont.pReqs, 0))->tbName, "meters");
  ASSERT_STREQ(((SStreamExtOrigTblReaderReq*)taosArrayGet(mixedOut.cont.pExtOrigTblReaders, 0))->tagCondJson,
               req.tagCondJson);
  tFreeSStreamMgmtReq(&mixedOut);

  SStreamMgmtReq* mixedClone = nullptr;
  ASSERT_EQ(tCloneSStreamMgmtReq(&mixedReq, &mixedClone), 0);
  ASSERT_NE(mixedClone, nullptr);
  ASSERT_EQ((int32_t)taosArrayGetSize(mixedClone->cont.pExtOrigTblReaders), 1);
  SStreamExtOrigTblReaderReq* clonedExtReq =
      (SStreamExtOrigTblReaderReq*)taosArrayGet(mixedClone->cont.pExtOrigTblReaders, 0);
  ASSERT_NE(clonedExtReq->bindings, req.bindings);
  ASSERT_EQ((int32_t)taosArrayGetSize(clonedExtReq->bindings), 2);
  ASSERT_STREQ(clonedExtReq->tagCondJson, req.tagCondJson);
  tFreeSStreamMgmtReq(mixedClone);
  taosMemoryFree(mixedClone);

  taosArrayDestroy(mixedReq.cont.pReqs);
  taosArrayDestroy(mixedReq.cont.pExtOrigTblReaders);

  SStreamMgmtRsp mixedRsp = {};
  mixedRsp.header.msgType = STREAM_MSG_MIXED_ORIGTBL_READER_INFO;
  mixedRsp.cont.vgIds = taosArrayInit(1, sizeof(int32_t));
  mixedRsp.cont.readerList = taosArrayInit(1, sizeof(SStreamTaskAddr));
  mixedRsp.cont.pExtOrigTblReaders = taosArrayInit(1, sizeof(SStreamExtOrigTblReaderRsp));
  ASSERT_NE(mixedRsp.cont.vgIds, nullptr);
  ASSERT_NE(mixedRsp.cont.readerList, nullptr);
  ASSERT_NE(mixedRsp.cont.pExtOrigTblReaders, nullptr);
  int32_t vgId = 7;
  SStreamTaskAddr internalReader = {.taskId = 101, .nodeId = 8};
  SStreamExtOrigTblReaderRsp externalReader = {};
  externalReader.protocolVersion = STREAM_EXT_ORIGTBL_READER_PROTOCOL_VERSION;
  externalReader.registryEntryId = 99;
  externalReader.readerTaskAddr.taskId = 202;
  externalReader.readerTaskAddr.nodeId = 9;
  externalReader.acceptedTriggerBindingCount = 1;
  externalReader.code = TSDB_CODE_SUCCESS;
  ASSERT_NE(taosArrayPush(mixedRsp.cont.vgIds, &vgId), nullptr);
  ASSERT_NE(taosArrayPush(mixedRsp.cont.readerList, &internalReader), nullptr);
  ASSERT_NE(taosArrayPush(mixedRsp.cont.pExtOrigTblReaders, &externalReader), nullptr);
  tEncoderInit(&encoder, NULL, 0);
  ASSERT_EQ(tEncodeSStreamMgmtRsp(&encoder, &mixedRsp), 0);
  len = encoder.pos;
  tEncoderClear(&encoder);
  buf.assign(len, 0);
  tEncoderInit(&encoder, buf.data(), len);
  ASSERT_EQ(tEncodeSStreamMgmtRsp(&encoder, &mixedRsp), 0);
  tEncoderClear(&encoder);
  SStreamMgmtRsp mixedRspOut = {};
  tDecoderInit(&decoder, buf.data(), len);
  ASSERT_EQ(tDecodeSStreamMgmtRsp(&decoder, &mixedRspOut), 0);
  tDecoderClear(&decoder);
  ASSERT_EQ((int32_t)taosArrayGetSize(mixedRspOut.cont.vgIds), 1);
  ASSERT_EQ(((int32_t*)taosArrayGet(mixedRspOut.cont.vgIds, 0))[0], vgId);
  ASSERT_EQ((int32_t)taosArrayGetSize(mixedRspOut.cont.readerList), 1);
  ASSERT_EQ(((SStreamTaskAddr*)taosArrayGet(mixedRspOut.cont.readerList, 0))->taskId, internalReader.taskId);
  ASSERT_EQ((int32_t)taosArrayGetSize(mixedRspOut.cont.pExtOrigTblReaders), 1);
  ASSERT_EQ(((SStreamExtOrigTblReaderRsp*)taosArrayGet(mixedRspOut.cont.pExtOrigTblReaders, 0))->registryEntryId,
            externalReader.registryEntryId);
  ASSERT_EQ(((SStreamExtOrigTblReaderRsp*)taosArrayGet(mixedRspOut.cont.pExtOrigTblReaders, 0))->readerTaskAddr.taskId,
            externalReader.readerTaskAddr.taskId);
  tFreeSStreamMgmtRsp(&mixedRspOut);
  tFreeSStreamMgmtRsp(&mixedRsp);

  SStreamExtOrigTblReaderReq invalidCloneReq = {};
  memset(invalidCloneReq.identity.sourceName, 'x', sizeof(invalidCloneReq.identity.sourceName));
  SStreamMgmtReq invalidMgmtReq = {0};
  invalidMgmtReq.type = STREAM_MGMT_REQ_TRIGGER_EXT_ORIGTBL_READER;
  invalidMgmtReq.cont.pExtOrigTblReader = &invalidCloneReq;
  SStreamMgmtReq* invalidMgmtClone = NULL;
  ASSERT_NE(tCloneSStreamMgmtReq(&invalidMgmtReq, &invalidMgmtClone), 0);
  ASSERT_EQ(invalidMgmtClone, nullptr);
  ASSERT_EQ(invalidMgmtReq.cont.pExtOrigTblReader, &invalidCloneReq);

  std::vector<uint8_t> invalid(4, 0);
  int32_t invalidCount = STREAM_EXT_ORIGTBL_READER_MAX_BINDINGS + 1;
  memcpy(invalid.data(), &invalidCount, sizeof(invalidCount));
  SStreamExtOrigTblReaderReq invalidOut = {0};
  tDecoderInit(&decoder, invalid.data(), invalid.size());
  ASSERT_NE(tDecodeSStreamExtOrigTblReaderBindings(&decoder, &invalidOut.bindings), 0);
  tDecoderClear(&decoder);

  tFreeSStreamExtOrigTblReaderReq(&req);
  tFreeSStreamExtOrigTblReaderReq(&out);
  tFreeSStreamExtOrigTblReaderReq(clone);
  taosMemoryFree(clone);
  tFreeSStreamExtOrigTblReaderRsp(&rsp);
  tFreeSStreamExtOrigTblReaderRsp(&rspOut);
}

TEST(td_msg_test, ext_orig_reader_many_virtual_bindings_roundtrip) {
  const int32_t virtualCount = TSDB_MAX_COLUMNS_NON_VIRTUAL + 1;
  SStreamExtOrigTblReaderReq request = {};
  request.protocolVersion = STREAM_EXT_ORIGTBL_READER_PROTOCOL_VERSION;
  request.bindings = taosArrayInit(2 * virtualCount, sizeof(SStreamExtOrigTblReaderBinding));
  ASSERT_NE(request.bindings, nullptr);
  SStreamExtOrigTblReaderRsp response = {};
  response.protocolVersion = STREAM_EXT_ORIGTBL_READER_PROTOCOL_VERSION;
  response.results = taosArrayInit(2 * virtualCount, sizeof(SStreamExtOrigTblReaderResult));
  ASSERT_NE(response.results, nullptr);
  for (int32_t virtualIndex = 0; virtualIndex < virtualCount; ++virtualIndex) {
    for (int8_t kind : {STREAM_EXT_ORIGTBL_READER_BINDING_TRIGGER, STREAM_EXT_ORIGTBL_READER_BINDING_CALC}) {
      SStreamExtOrigTblReaderResult result = {};
      result.binding.bindingId = 2 * virtualIndex + kind;
      result.binding.virtualUid = virtualIndex + 1;
      result.binding.virtualGid = virtualIndex + 1;
      result.binding.virtualSlot = 1;
      result.binding.kind = kind;
      result.binding.resultColumnSlot = 1;
      result.binding.expectedType = TSDB_DATA_TYPE_INT;
      tstrncpy(result.binding.externalColumn, "shared_value", sizeof(result.binding.externalColumn));
      ASSERT_NE(taosArrayPush(request.bindings, &result.binding), nullptr);
      ASSERT_NE(taosArrayPush(response.results, &result), nullptr);
    }
  }
  SStreamExtOrigTblReaderReq* requestClone = nullptr;
  ASSERT_EQ(tCloneSStreamExtOrigTblReaderReq(&request, &requestClone), TSDB_CODE_SUCCESS);
  ASSERT_NE(requestClone, nullptr);
  EXPECT_EQ(taosArrayGetSize(requestClone->bindings), 2 * virtualCount);
  tFreeSStreamExtOrigTblReaderReq(requestClone);
  taosMemoryFree(requestClone);
  SStreamExtOrigTblReaderRsp* responseClone = nullptr;
  ASSERT_EQ(tCloneSStreamExtOrigTblReaderRsp(&response, &responseClone), TSDB_CODE_SUCCESS);
  ASSERT_NE(responseClone, nullptr);
  EXPECT_EQ(taosArrayGetSize(responseClone->results), 2 * virtualCount);
  tFreeSStreamExtOrigTblReaderRsp(responseClone);
  taosMemoryFree(responseClone);

  SEncoder encoder = {};
  tEncoderInit(&encoder, nullptr, 0);
  ASSERT_EQ(tEncodeSStreamExtOrigTblReaderReq(&encoder, &request), TSDB_CODE_SUCCESS);
  ASSERT_EQ(tEncodeSStreamExtOrigTblReaderRsp(&encoder, &response), TSDB_CODE_SUCCESS);
  std::vector<uint8_t> buffer(encoder.pos);
  tEncoderClear(&encoder);
  tEncoderInit(&encoder, buffer.data(), buffer.size());
  ASSERT_EQ(tEncodeSStreamExtOrigTblReaderReq(&encoder, &request), TSDB_CODE_SUCCESS);
  ASSERT_EQ(tEncodeSStreamExtOrigTblReaderRsp(&encoder, &response), TSDB_CODE_SUCCESS);
  tEncoderClear(&encoder);

  SDecoder decoder = {};
  SStreamExtOrigTblReaderReq decodedRequest = {};
  SStreamExtOrigTblReaderRsp decodedResponse = {};
  tDecoderInit(&decoder, buffer.data(), buffer.size());
  ASSERT_EQ(tDecodeSStreamExtOrigTblReaderReq(&decoder, &decodedRequest), TSDB_CODE_SUCCESS);
  ASSERT_EQ(tDecodeSStreamExtOrigTblReaderRsp(&decoder, &decodedResponse), TSDB_CODE_SUCCESS);
  ASSERT_EQ(taosArrayGetSize(decodedRequest.bindings), 2 * virtualCount);
  ASSERT_EQ(taosArrayGetSize(decodedResponse.results), 2 * virtualCount);
  for (int32_t bindingIndex = 0; bindingIndex < 2 * virtualCount; ++bindingIndex) {
    auto* binding = static_cast<SStreamExtOrigTblReaderBinding*>(taosArrayGet(decodedRequest.bindings, bindingIndex));
    auto* result = static_cast<SStreamExtOrigTblReaderResult*>(taosArrayGet(decodedResponse.results, bindingIndex));
    EXPECT_EQ(binding->bindingId, bindingIndex);
    EXPECT_EQ(binding->virtualUid, bindingIndex / 2 + 1);
    EXPECT_EQ(result->binding.bindingId, bindingIndex);
    EXPECT_EQ(result->binding.resultColumnSlot, 1);
  }
  tDecoderClear(&decoder);
  tFreeSStreamExtOrigTblReaderReq(&decodedRequest);
  tFreeSStreamExtOrigTblReaderRsp(&decodedResponse);
  tFreeSStreamExtOrigTblReaderReq(&request);
  tFreeSStreamExtOrigTblReaderRsp(&response);
}

TEST(td_msg_test, ext_orig_reader_rejects_truncated_binding_counts) {
  for (int32_t count : {-1, 1, TSDB_MAX_COLUMNS_NON_VIRTUAL + 1,
                        STREAM_EXT_ORIGTBL_READER_MAX_BINDINGS, STREAM_EXT_ORIGTBL_READER_MAX_BINDINGS + 1}) {
    uint8_t buffer[sizeof(int32_t)] = {};
    SEncoder encoder = {};
    tEncoderInit(&encoder, buffer, sizeof(buffer));
    ASSERT_EQ(tEncodeI32(&encoder, count), TSDB_CODE_SUCCESS);
    tEncoderClear(&encoder);
    SDecoder decoder = {};
    SArray* bindings = nullptr;
    tDecoderInit(&decoder, buffer, sizeof(buffer));
    EXPECT_EQ(tDecodeSStreamExtOrigTblReaderBindings(&decoder, &bindings), TSDB_CODE_INVALID_MSG);
    EXPECT_EQ(bindings, nullptr);
    tDecoderClear(&decoder);
  }
}

TEST(td_msg_test, mixed_orig_reader_rejects_excessive_internal_count_before_allocation) {
  for (int32_t count : {-1, static_cast<int32_t>(TSDB_MAX_MSG_SIZE / sizeof(SStreamDbTableName)) + 1, 1}) {
    uint8_t buffer[32] = {};
    SEncoder encoder = {};
    tEncoderInit(&encoder, buffer, sizeof(buffer));
    ASSERT_EQ(tEncodeI64(&encoder, 1), 0);
    ASSERT_EQ(tEncodeI32(&encoder, STREAM_MGMT_REQ_TRIGGER_MIXED_ORIGTBL_READER), 0);
    ASSERT_EQ(tEncodeI32(&encoder, count), 0);
    int32_t length = encoder.pos;
    tEncoderClear(&encoder);

    SDecoder decoder = {};
    SStreamMgmtReq decoded = {};
    tDecoderInit(&decoder, buffer, length);
    EXPECT_EQ(tDecodeSStreamMgmtReq(&decoder, &decoded), TSDB_CODE_INVALID_MSG);
    EXPECT_EQ(decoded.cont.pReqs, nullptr) << "count=" << count;
    tDecoderClear(&decoder);
    tFreeSStreamMgmtReq(&decoded);
  }
}

TEST(td_msg_test, ext_orig_reader_rejects_unsupported_protocol_versions) {
  for (int32_t version : {0, STREAM_EXT_ORIGTBL_READER_PROTOCOL_VERSION - 1,
                          STREAM_EXT_ORIGTBL_READER_PROTOCOL_VERSION,
                          STREAM_EXT_ORIGTBL_READER_PROTOCOL_VERSION + 1}) {
    SStreamExtOrigTblReaderReq request = {};
    request.protocolVersion = version;
    request.capabilities = STREAM_EXT_ORIGTBL_READER_CAP_CREATE | STREAM_EXT_ORIGTBL_READER_CAP_START;
    tstrncpy(request.identity.sourceName, "remote", sizeof(request.identity.sourceName));
    uint8_t buffer[1024] = {};
    SEncoder encoder = {};
    tEncoderInit(&encoder, buffer, sizeof(buffer));
    ASSERT_EQ(tEncodeSStreamExtOrigTblReaderReq(&encoder, &request), 0);
    int32_t length = encoder.pos;
    tEncoderClear(&encoder);

    SDecoder decoder = {};
    SStreamExtOrigTblReaderReq decoded = {};
    tDecoderInit(&decoder, buffer, length);
    int32_t expected = version == STREAM_EXT_ORIGTBL_READER_PROTOCOL_VERSION ? TSDB_CODE_SUCCESS
                                                                           : TSDB_CODE_INVALID_MSG;
    EXPECT_EQ(tDecodeSStreamExtOrigTblReaderReq(&decoder, &decoded), expected) << "version=" << version;
    tDecoderClear(&decoder);
    tFreeSStreamExtOrigTblReaderReq(&decoded);
  }
}

TEST(td_msg_test, mixed_orig_reader_internal_count_budget_preserves_valid_batches) {
  const int32_t maxCount = TSDB_MAX_MSG_SIZE / sizeof(SStreamDbTableName);
  for (int32_t count : {0, 1, TSDB_MAX_COLUMNS_NON_VIRTUAL + 1, maxCount}) {
    SStreamMgmtReq request = {};
    request.type = STREAM_MGMT_REQ_TRIGGER_MIXED_ORIGTBL_READER;
    if (count > 0) {
      request.cont.pReqs = taosArrayInit_s(sizeof(SStreamDbTableName), count);
      ASSERT_NE(request.cont.pReqs, nullptr);
      for (int32_t entryIndex = 0; entryIndex < count; ++entryIndex) {
        auto *name = static_cast<SStreamDbTableName *>(taosArrayGet(request.cont.pReqs, entryIndex));
        tstrncpy(name->dbFName, "1.metrics", sizeof(name->dbFName));
        tstrncpy(name->tbName, "cpu", sizeof(name->tbName));
      }
    }
    SEncoder encoder = {};
    tEncoderInit(&encoder, nullptr, 0);
    ASSERT_EQ(tEncodeSStreamMgmtReq(&encoder, &request), TSDB_CODE_SUCCESS);
    std::vector<uint8_t> buffer(encoder.pos);
    tEncoderClear(&encoder);
    tEncoderInit(&encoder, buffer.data(), buffer.size());
    ASSERT_EQ(tEncodeSStreamMgmtReq(&encoder, &request), TSDB_CODE_SUCCESS);
    tEncoderClear(&encoder);

    SDecoder decoder = {};
    SStreamMgmtReq decoded = {};
    tDecoderInit(&decoder, buffer.data(), buffer.size());
    EXPECT_EQ(tDecodeSStreamMgmtReq(&decoder, &decoded), TSDB_CODE_SUCCESS) << "count=" << count;
    EXPECT_EQ(taosArrayGetSize(decoded.cont.pReqs), count);
    tDecoderClear(&decoder);
    tFreeSStreamMgmtReq(&decoded);
    tFreeSStreamMgmtReq(&request);
  }

  SArray oversized = {};
  oversized.size = maxCount + 1;
  SStreamMgmtReq request = {};
  request.type = STREAM_MGMT_REQ_TRIGGER_MIXED_ORIGTBL_READER;
  request.cont.pReqs = &oversized;
  SEncoder encoder = {};
  tEncoderInit(&encoder, nullptr, 0);
  EXPECT_EQ(tEncodeSStreamMgmtReq(&encoder, &request), TSDB_CODE_INVALID_MSG);
  tEncoderClear(&encoder);
}

TEST(td_msg_test, ext_orig_tbl_reader_string_codec_validates_wire_terminators) {
  SStreamExtOrigTblReaderReq req = {0};
  req.protocolVersion = STREAM_EXT_ORIGTBL_READER_PROTOCOL_VERSION;
  memset(req.identity.sourceName, 's', sizeof(req.identity.sourceName) - 1);
  tstrncpy(req.identity.dbName, "db", sizeof(req.identity.dbName));
  tstrncpy(req.identity.schemaName, "schema", sizeof(req.identity.schemaName));
  tstrncpy(req.identity.tableName, "table", sizeof(req.identity.tableName));

  SEncoder encoder = {0};
  tEncoderInit(&encoder, NULL, 0);
  ASSERT_EQ(tEncodeSStreamExtOrigTblReaderReq(&encoder, &req), 0);
  int32_t len = encoder.pos;
  tEncoderClear(&encoder);

  std::vector<uint8_t> buf(len, 0);
  tEncoderInit(&encoder, buf.data(), len);
  ASSERT_EQ(tEncodeSStreamExtOrigTblReaderReq(&encoder, &req), 0);
  tEncoderClear(&encoder);

  SStreamExtOrigTblReaderReq decoded = {0};
  SDecoder decoder = {0};
  tDecoderInit(&decoder, buf.data(), len);
  ASSERT_EQ(tDecodeSStreamExtOrigTblReaderReq(&decoder, &decoded), 0);
  tDecoderClear(&decoder);
  ASSERT_STREQ(decoded.identity.sourceName, req.identity.sourceName);
  tFreeSStreamExtOrigTblReaderReq(&decoded);

  const char malformed[] = {'x'};
  for (int32_t wireStringLength : {0, 1}) {
    std::vector<uint8_t> malformedBuf(128, 0);
    tEncoderInit(&encoder, malformedBuf.data(), malformedBuf.size());
    ASSERT_EQ(tEncodeI64(&encoder, 0), 0);
    ASSERT_EQ(tEncodeI64(&encoder, 0), 0);
    ASSERT_EQ(tEncodeI32(&encoder, STREAM_EXT_ORIGTBL_READER_PROTOCOL_VERSION), 0);
    ASSERT_EQ(tEncodeI32(&encoder, 0), 0);
    ASSERT_EQ(tEncodeI8(&encoder, EXT_SOURCE_MYSQL), 0);
    ASSERT_EQ(tEncodeI64(&encoder, 0), 0);
    ASSERT_EQ(tEncodeBinary(&encoder, (const uint8_t*)malformed, wireStringLength), 0);
    ASSERT_EQ(tEncodeCStr(&encoder, "db"), 0);
    ASSERT_EQ(tEncodeCStr(&encoder, "schema"), 0);
    ASSERT_EQ(tEncodeCStr(&encoder, "table"), 0);
    ASSERT_EQ(tEncodeI32(&encoder, 0), 0);
    int32_t malformedLen = encoder.pos;
    tEncoderClear(&encoder);

    SStreamExtOrigTblReaderReq malformedDecoded = {0};
    tDecoderInit(&decoder, malformedBuf.data(), malformedLen);
    ASSERT_NE(tDecodeSStreamExtOrigTblReaderReq(&decoder, &malformedDecoded), 0);
    tDecoderClear(&decoder);
    tFreeSStreamExtOrigTblReaderReq(&malformedDecoded);
  }
}

TEST(td_msg_test, ext_source_identity_lookup_roundtrip_preserves_source_type_and_tag_condition) {
  SStreamExtSourceIdentityReq req = {};
  tstrncpy(req.sourceName, "mysql-source", sizeof(req.sourceName));
  tstrncpy(req.schemaName, "public", sizeof(req.schemaName));
  tstrncpy(req.dbName, "metrics", sizeof(req.dbName));
  tstrncpy(req.tableName, "cpu", sizeof(req.tableName));
  const char tagCondition[] = "{\"host\":\"edge-a\"}";
  req.tagCondLen = sizeof(tagCondition) - 1;
  req.tagCondJson = const_cast<char*>(tagCondition);

  SEncoder encoder = {};
  tEncoderInit(&encoder, NULL, 0);
  ASSERT_EQ(tEncodeSStreamExtSourceIdentityReq(&encoder, &req), 0);
  const int32_t len = encoder.pos;
  tEncoderClear(&encoder);
  ASSERT_GT(len, 0);

  std::vector<uint8_t> buf(len, 0);
  tEncoderInit(&encoder, buf.data(), len);
  ASSERT_EQ(tEncodeSStreamExtSourceIdentityReq(&encoder, &req), 0);
  tEncoderClear(&encoder);

  SStreamExtSourceIdentityReq decodedReq = {};
  SDecoder decoder = {};
  tDecoderInit(&decoder, buf.data(), len);
  ASSERT_EQ(tDecodeSStreamExtSourceIdentityReq(&decoder, &decodedReq), 0);
  tDecoderClear(&decoder);
  ASSERT_STREQ(decodedReq.sourceName, req.sourceName);
  ASSERT_STREQ(decodedReq.schemaName, req.schemaName);
  ASSERT_STREQ(decodedReq.dbName, req.dbName);
  ASSERT_STREQ(decodedReq.tableName, req.tableName);
  ASSERT_EQ(decodedReq.tagCondLen, req.tagCondLen);
  ASSERT_EQ(memcmp(decodedReq.tagCondJson, req.tagCondJson, req.tagCondLen), 0);

  SStreamExtSourceIdentityRsp rsp = {};
  rsp.req = req;
  rsp.sourceType = EXT_SOURCE_POSTGRESQL;
  rsp.sourceConfigVersion = 1234;
  rsp.code = TSDB_CODE_SUCCESS;

  tEncoderInit(&encoder, NULL, 0);
  ASSERT_EQ(tEncodeSStreamExtSourceIdentityRsp(&encoder, &rsp), 0);
  const int32_t rspLen = encoder.pos;
  tEncoderClear(&encoder);
  buf.assign(rspLen, 0);
  tEncoderInit(&encoder, buf.data(), rspLen);
  ASSERT_EQ(tEncodeSStreamExtSourceIdentityRsp(&encoder, &rsp), 0);
  tEncoderClear(&encoder);

  SStreamExtSourceIdentityRsp decodedRsp = {};
  tDecoderInit(&decoder, buf.data(), rspLen);
  ASSERT_EQ(tDecodeSStreamExtSourceIdentityRsp(&decoder, &decodedRsp), 0);
  tDecoderClear(&decoder);
  ASSERT_STREQ(decodedRsp.req.sourceName, req.sourceName);
  ASSERT_EQ(decodedRsp.sourceType, EXT_SOURCE_POSTGRESQL);
  ASSERT_EQ(decodedRsp.sourceConfigVersion, rsp.sourceConfigVersion);
  ASSERT_EQ(decodedRsp.code, TSDB_CODE_SUCCESS);

  tFreeSStreamExtSourceIdentityReq(&decodedReq);
  tFreeSStreamExtSourceIdentityRsp(&decodedRsp);
}

TEST(td_msg_test, ext_source_identity_lookup_rejects_invalid_tag_condition) {
  SStreamExtSourceIdentityReq req = {};
  tstrncpy(req.sourceName, "mysql-source", sizeof(req.sourceName));
  tstrncpy(req.schemaName, "public", sizeof(req.schemaName));
  tstrncpy(req.dbName, "metrics", sizeof(req.dbName));
  tstrncpy(req.tableName, "cpu", sizeof(req.tableName));

  SEncoder encoder = {};
  tEncoderInit(&encoder, NULL, 0);
  req.tagCondLen = 1;
  ASSERT_EQ(tEncodeSStreamExtSourceIdentityReq(&encoder, &req), TSDB_CODE_INVALID_MSG);

  req.tagCondLen = STREAM_EXT_SOURCE_IDENTITY_MAX_TAG_COND_LEN + 1;
  req.tagCondJson = const_cast<char*>("x");
  ASSERT_EQ(tEncodeSStreamExtSourceIdentityReq(&encoder, &req), TSDB_CODE_INVALID_MSG);
  tEncoderClear(&encoder);
}

TEST(td_msg_test, ext_source_identity_lookup_management_request_roundtrip) {
  SStreamMgmtReq req = {};
  req.reqId = 42;
  req.type = STREAM_MGMT_REQ_TRIGGER_EXT_SOURCE_IDENTITY;
  req.cont.pExtSourceIdentity = (SStreamExtSourceIdentityReq*)taosMemoryCalloc(1, sizeof(SStreamExtSourceIdentityReq));
  ASSERT_NE(req.cont.pExtSourceIdentity, nullptr);
  tstrncpy(req.cont.pExtSourceIdentity->sourceName, "mysql-source", sizeof(req.cont.pExtSourceIdentity->sourceName));
  tstrncpy(req.cont.pExtSourceIdentity->schemaName, "public", sizeof(req.cont.pExtSourceIdentity->schemaName));
  tstrncpy(req.cont.pExtSourceIdentity->dbName, "metrics", sizeof(req.cont.pExtSourceIdentity->dbName));
  tstrncpy(req.cont.pExtSourceIdentity->tableName, "cpu", sizeof(req.cont.pExtSourceIdentity->tableName));

  SEncoder encoder = {};
  tEncoderInit(&encoder, NULL, 0);
  ASSERT_EQ(tEncodeSStreamMgmtReq(&encoder, &req), 0);
  const int32_t len = encoder.pos;
  tEncoderClear(&encoder);

  std::vector<uint8_t> buf(len, 0);
  tEncoderInit(&encoder, buf.data(), len);
  ASSERT_EQ(tEncodeSStreamMgmtReq(&encoder, &req), 0);
  tEncoderClear(&encoder);

  SStreamMgmtReq decoded = {};
  SDecoder decoder = {};
  tDecoderInit(&decoder, buf.data(), len);
  ASSERT_EQ(tDecodeSStreamMgmtReq(&decoder, &decoded), 0);
  tDecoderClear(&decoder);
  ASSERT_EQ(decoded.reqId, req.reqId);
  ASSERT_EQ(decoded.type, req.type);
  ASSERT_NE(decoded.cont.pExtSourceIdentity, nullptr);
  ASSERT_STREQ(decoded.cont.pExtSourceIdentity->sourceName, "mysql-source");

  tFreeSStreamMgmtReq(&decoded);
  tFreeSStreamMgmtReq(&req);
}

TEST(td_msg_test, vtb_tag_cond_rsp_decodes_legacy_payload_without_filter_extension) {
  std::vector<uint8_t> buf(256, 0);
  SEncoder             encoder = {0};
  tEncoderInit(&encoder, buf.data(), (int32_t)buf.size());
  ASSERT_EQ(tStartEncode(&encoder), 0);
  ASSERT_EQ(tEncodeI32(&encoder, 1), 0);
  ASSERT_EQ(tEncodeI16(&encoder, 3), 0);
  ASSERT_EQ(tEncodeI32(&encoder, 4), 0);
  ASSERT_EQ(tEncodeBinary(&encoder, (const uint8_t*)"COND", 4), 0);
  tEndEncode(&encoder);
  int32_t len = encoder.pos;
  tEncoderClear(&encoder);

  SVTagCondRsp rsp = {0};
  ASSERT_EQ(tDeserializeSVTagCondRsp(buf.data(), len, &rsp), 0);
  ASSERT_EQ(rsp.numOfRefs, 1);
  ASSERT_EQ((int32_t)taosArrayGetSize(rsp.pEntries), 1);
  ASSERT_EQ(rsp.numOfFilterConds, 0);
  ASSERT_EQ(rsp.pFilterConds, nullptr);
  EXPECT_EQ(0, rsp.rversion);
  EXPECT_EQ(0, rsp.numOfBindings);
  EXPECT_EQ(nullptr, rsp.pBindings);
  tDestroySVTagCondRsp(&rsp);
}

TEST(td_msg_test, federated_scan_op_param_codec) {
  SOperatorParam param = {0};
  param.opType = QUERY_NODE_PHYSICAL_PLAN_FEDERATED_SCAN;
  param.downstreamIdx = 1;
  param.reUse = false;
  param.pChildren = NULL;

  SForeignScanOperatorParam fsParam = {FOREIGN_SCAN_PARAM_SINGLE};
  tstrncpy(fsParam.sourceName, "influx1", sizeof(fsParam.sourceName));
  tstrncpy(fsParam.dbName, "extdb", sizeof(fsParam.dbName));
  tstrncpy(fsParam.schemaName, "dbo", sizeof(fsParam.schemaName));
  tstrncpy(fsParam.tableName, "cpu", sizeof(fsParam.tableName));
  fsParam.dstPrecision = 2;
  fsParam.colMap = taosArrayInit(2, sizeof(SColIdNameKV));
  ASSERT_NE(fsParam.colMap, nullptr);
  SColIdNameKV kv1 = {0};
  kv1.colId = 3;
  tstrncpy(kv1.colName, "usage", sizeof(kv1.colName));
  ASSERT_NE(taosArrayPush(fsParam.colMap, &kv1), nullptr);
  SColIdNameKV kv2 = {0};
  kv2.colId = 7;
  tstrncpy(kv2.colName, "idle", sizeof(kv2.colName));
  ASSERT_NE(taosArrayPush(fsParam.colMap, &kv2), nullptr);
  const char* cond = "host='h1' AND region='r2'";
  fsParam.tagCond = (char*)cond;
  fsParam.tagCondLen = (int32_t)strlen(cond);
  const char* filterCond = "device='d1'";
  fsParam.scanParamId = 1001;
  fsParam.filterCondJson = (char*)filterCond;
  fsParam.filterCondLen = (int32_t)strlen(filterCond);
  param.value = &fsParam;

  SEncoder encoder = {0};
  tEncoderInit(&encoder, NULL, 0);
  ASSERT_EQ(tSerializeSOperatorParam(&encoder, &param), 0);
  int32_t len = encoder.pos;
  tEncoderClear(&encoder);
  ASSERT_GT(len, 0);

  std::vector<uint8_t> buf(len, 0);
  tEncoderInit(&encoder, buf.data(), len);
  ASSERT_EQ(tSerializeSOperatorParam(&encoder, &param), 0);
  tEncoderClear(&encoder);

  SDecoder wireDecoder = {0};
  tDecoderInit(&wireDecoder, buf.data(), len);
  int32_t wireOpType = 0;
  int32_t wireDownstreamIdx = 0;
  bool    wireReuse = false;
  char    wireSourceName[TSDB_EXT_SOURCE_NAME_LEN] = {0};
  char    wireDbName[TSDB_DB_NAME_LEN] = {0};
  char    wireSchemaName[TSDB_EXT_SOURCE_SCHEMA_LEN] = {0};
  char    wireTableName[TSDB_TABLE_NAME_LEN] = {0};
  int32_t wireMarker = 0;
  int32_t wireParamType = 0;
  int32_t wireColNum = 0;
  int32_t wireBatchNum = 0;
  ASSERT_EQ(tDecodeI32(&wireDecoder, &wireOpType), 0);
  ASSERT_EQ(tDecodeI32(&wireDecoder, &wireDownstreamIdx), 0);
  ASSERT_EQ(tDecodeBool(&wireDecoder, &wireReuse), 0);
  ASSERT_EQ(tDecodeCStrTo(&wireDecoder, wireSourceName), 0);
  ASSERT_EQ(tDecodeCStrTo(&wireDecoder, wireDbName), 0);
  ASSERT_EQ(tDecodeCStrTo(&wireDecoder, wireTableName), 0);
  ASSERT_EQ(tDecodeI32(&wireDecoder, &wireMarker), 0);
  ASSERT_EQ(tDecodeI32(&wireDecoder, &wireParamType), 0);
  ASSERT_EQ(tDecodeI32(&wireDecoder, &wireColNum), 0);
  ASSERT_EQ(tDecodeI32(&wireDecoder, &wireBatchNum), 0);
  ASSERT_EQ(tDecodeCStrTo(&wireDecoder, wireSchemaName), 0);
  ASSERT_EQ(wireOpType, QUERY_NODE_PHYSICAL_PLAN_FEDERATED_SCAN);
  ASSERT_EQ(wireDownstreamIdx, 1);
  ASSERT_FALSE(wireReuse);
  ASSERT_STREQ(wireSourceName, "influx1");
  ASSERT_STREQ(wireDbName, "extdb");
  ASSERT_STREQ(wireTableName, "cpu");
  ASSERT_EQ(wireMarker, TSDB_MAX_COLUMNS + 2);
  ASSERT_EQ(wireParamType, FOREIGN_SCAN_PARAM_SINGLE);
  ASSERT_EQ(wireColNum, 2);
  ASSERT_EQ(wireBatchNum, 0);
  ASSERT_STREQ(wireSchemaName, "dbo");
  tDecoderClear(&wireDecoder);

  SOperatorParam out = {0};
  SDecoder decoder = {0};
  tDecoderInit(&decoder, buf.data(), len);
  ASSERT_EQ(tDeserializeSOperatorParam(&decoder, &out), 0);
  tDecoderClear(&decoder);

  ASSERT_EQ(out.opType, QUERY_NODE_PHYSICAL_PLAN_FEDERATED_SCAN);
  ASSERT_EQ(out.downstreamIdx, 1);
  SForeignScanOperatorParam* pOut = (SForeignScanOperatorParam*)out.value;
  ASSERT_NE(pOut, nullptr);
  ASSERT_STREQ(pOut->sourceName, "influx1");
  ASSERT_STREQ(pOut->dbName, "extdb");
  ASSERT_STREQ(pOut->tableName, "cpu");
  ASSERT_EQ(pOut->dstPrecision, 2);
  ASSERT_EQ((int32_t)taosArrayGetSize(pOut->colMap), 2);
  SColIdNameKV* o1 = (SColIdNameKV*)taosArrayGet(pOut->colMap, 0);
  SColIdNameKV* o2 = (SColIdNameKV*)taosArrayGet(pOut->colMap, 1);
  ASSERT_EQ(o1->colId, 3);
  ASSERT_STREQ(o1->colName, "usage");
  ASSERT_EQ(o2->colId, 7);
  ASSERT_STREQ(o2->colName, "idle");
  ASSERT_EQ(pOut->tagCondLen, (int32_t)strlen(cond));
  ASSERT_STREQ(pOut->tagCond, cond);
  ASSERT_EQ(pOut->scanParamId, 1001);
  ASSERT_EQ(pOut->filterCondLen, (int32_t)strlen(filterCond));
  ASSERT_STREQ(pOut->filterCondJson, filterCond);

  taosArrayDestroy(fsParam.colMap);
  taosArrayDestroy(pOut->colMap);
  taosMemoryFree(pOut->tagCond);
  taosMemoryFree(pOut->filterCondJson);
  taosMemoryFree(pOut);
}

TEST(td_msg_test, federated_scan_op_param_legacy_single_without_schema) {
  // Exact pre-schema layout: sourceName, dbName, tableName, colNum, body.
  std::vector<uint8_t> buf(512, 0);
  SEncoder encoder = {0};
  tEncoderInit(&encoder, buf.data(), buf.size());
  ASSERT_EQ(tEncodeI32(&encoder, QUERY_NODE_PHYSICAL_PLAN_FEDERATED_SCAN), 0);
  ASSERT_EQ(tEncodeI32(&encoder, 0), 0);
  ASSERT_EQ(tEncodeBool(&encoder, false), 0);
  ASSERT_EQ(tEncodeCStr(&encoder, "mysql1"), 0);
  ASSERT_EQ(tEncodeCStr(&encoder, "db1"), 0);
  ASSERT_EQ(tEncodeCStr(&encoder, "t1"), 0);
  ASSERT_EQ(tEncodeI32(&encoder, 1), 0);
  ASSERT_EQ(tEncodeI16(&encoder, 2), 0);
  ASSERT_EQ(tEncodeCStr(&encoder, "c1"), 0);
  ASSERT_EQ(tEncodeI8(&encoder, TSDB_TIME_PRECISION_MILLI), 0);
  ASSERT_EQ(tEncodeBool(&encoder, false), 0);
  ASSERT_EQ(tEncodeU64(&encoder, 0), 0);
  ASSERT_EQ(tEncodeI32(&encoder, 0), 0);
  ASSERT_EQ(tEncodeI32(&encoder, 0), 0);
  int32_t len = encoder.pos;
  tEncoderClear(&encoder);

  SOperatorParam out = {0};
  SDecoder decoder = {0};
  tDecoderInit(&decoder, buf.data(), len);
  ASSERT_EQ(tDeserializeSOperatorParam(&decoder, &out), 0);
  tDecoderClear(&decoder);

  SForeignScanOperatorParam* pOut = (SForeignScanOperatorParam*)out.value;
  ASSERT_NE(pOut, nullptr);
  ASSERT_EQ(pOut->paramType, FOREIGN_SCAN_PARAM_SINGLE);
  ASSERT_STREQ(pOut->sourceName, "mysql1");
  ASSERT_STREQ(pOut->dbName, "db1");
  ASSERT_STREQ(pOut->schemaName, "");
  ASSERT_STREQ(pOut->tableName, "t1");
  ASSERT_EQ((int32_t)taosArrayGetSize(pOut->colMap), 1);
  ASSERT_STREQ(((SColIdNameKV*)taosArrayGet(pOut->colMap, 0))->colName, "c1");
  taosArrayDestroy(pOut->colMap);
  taosMemoryFree(pOut);
}

TEST(td_msg_test, federated_scan_op_param_without_schema_keeps_legacy_wire) {
  SOperatorParam param = {0};
  param.opType = QUERY_NODE_PHYSICAL_PLAN_FEDERATED_SCAN;
  SForeignScanOperatorParam fsParam = {FOREIGN_SCAN_PARAM_SINGLE};
  tstrncpy(fsParam.sourceName, "mysql1", sizeof(fsParam.sourceName));
  tstrncpy(fsParam.dbName, "db1", sizeof(fsParam.dbName));
  tstrncpy(fsParam.tableName, "t1", sizeof(fsParam.tableName));
  param.value = &fsParam;

  SEncoder encoder = {0};
  tEncoderInit(&encoder, NULL, 0);
  ASSERT_EQ(tSerializeSOperatorParam(&encoder, &param), 0);
  int32_t len = encoder.pos;
  tEncoderClear(&encoder);
  std::vector<uint8_t> buf(len, 0);
  tEncoderInit(&encoder, buf.data(), len);
  ASSERT_EQ(tSerializeSOperatorParam(&encoder, &param), 0);
  tEncoderClear(&encoder);

  SDecoder decoder = {0};
  tDecoderInit(&decoder, buf.data(), len);
  int32_t opType = 0, downstreamIdx = 0, wireHeader = 0;
  bool    reuse = false;
  char    sourceName[TSDB_EXT_SOURCE_NAME_LEN] = {0};
  char    dbName[TSDB_DB_NAME_LEN] = {0};
  char    tableName[TSDB_TABLE_NAME_LEN] = {0};
  ASSERT_EQ(tDecodeI32(&decoder, &opType), 0);
  ASSERT_EQ(tDecodeI32(&decoder, &downstreamIdx), 0);
  ASSERT_EQ(tDecodeBool(&decoder, &reuse), 0);
  ASSERT_EQ(tDecodeCStrTo(&decoder, sourceName), 0);
  ASSERT_EQ(tDecodeCStrTo(&decoder, dbName), 0);
  ASSERT_EQ(tDecodeCStrTo(&decoder, tableName), 0);
  ASSERT_EQ(tDecodeI32(&decoder, &wireHeader), 0);
  ASSERT_EQ(wireHeader, 0);  // a bare colNum, not the V2/V3 marker
  tDecoderClear(&decoder);
}

TEST(td_msg_test, federated_scan_batch_op_param_v2_without_schema) {
  std::vector<uint8_t> buf(512, 0);
  SEncoder encoder = {0};
  tEncoderInit(&encoder, buf.data(), buf.size());
  ASSERT_EQ(tEncodeI32(&encoder, QUERY_NODE_PHYSICAL_PLAN_FEDERATED_SCAN), 0);
  ASSERT_EQ(tEncodeI32(&encoder, 0), 0);
  ASSERT_EQ(tEncodeBool(&encoder, false), 0);
  ASSERT_EQ(tEncodeCStr(&encoder, "pg_prod"), 0);
  ASSERT_EQ(tEncodeCStr(&encoder, ""), 0);
  ASSERT_EQ(tEncodeCStr(&encoder, ""), 0);
  ASSERT_EQ(tEncodeI32(&encoder, TSDB_MAX_COLUMNS + 1), 0);
  ASSERT_EQ(tEncodeI32(&encoder, FOREIGN_SCAN_PARAM_BATCH), 0);
  ASSERT_EQ(tEncodeI32(&encoder, 0), 0);
  ASSERT_EQ(tEncodeI32(&encoder, 1), 0);
  ASSERT_EQ(tEncodeI64(&encoder, 42), 0);
  ASSERT_EQ(tEncodeI8(&encoder, TSDB_TIME_PRECISION_MILLI), 0);
  ASSERT_EQ(tEncodeI32(&encoder, 7), 0);
  ASSERT_EQ(tEncodeI64(&encoder, 1000), 0);
  ASSERT_EQ(tEncodeI64(&encoder, 2000), 0);
  ASSERT_EQ(tEncodeBool(&encoder, true), 0);
  ASSERT_EQ(tEncodeCStr(&encoder, "db1"), 0);
  ASSERT_EQ(tEncodeCStr(&encoder, "t1"), 0);
  ASSERT_EQ(tEncodeI32(&encoder, 0), 0);
  ASSERT_EQ(tEncodeI8(&encoder, TSDB_TIME_PRECISION_MILLI), 0);
  ASSERT_EQ(tEncodeBool(&encoder, false), 0);
  ASSERT_EQ(tEncodeI64(&encoder, 0), 0);
  ASSERT_EQ(tEncodeCStr(&encoder, ""), 0);
  ASSERT_EQ(tEncodeU64(&encoder, 0), 0);
  ASSERT_EQ(tEncodeU64(&encoder, 0), 0);
  ASSERT_EQ(tEncodeI32(&encoder, 0), 0);
  ASSERT_EQ(tEncodeI32(&encoder, 0), 0);
  int32_t len = encoder.pos;
  tEncoderClear(&encoder);

  SOperatorParam out = {0};
  SDecoder decoder = {0};
  tDecoderInit(&decoder, buf.data(), len);
  ASSERT_EQ(tDeserializeSOperatorParam(&decoder, &out), 0);
  tDecoderClear(&decoder);

  SForeignScanOperatorParam* pOut = (SForeignScanOperatorParam*)out.value;
  ASSERT_NE(pOut, nullptr);
  ASSERT_EQ(pOut->paramType, FOREIGN_SCAN_PARAM_BATCH);
  ASSERT_STREQ(pOut->schemaName, "");
  ASSERT_EQ((int32_t)taosArrayGetSize(pOut->pBatchTables), 1);
  SForeignTableInfo* pTable = (SForeignTableInfo*)taosArrayGet(pOut->pBatchTables, 0);
  ASSERT_STREQ(pTable->dbName, "db1");
  ASSERT_STREQ(pTable->schemaName, "");
  ASSERT_STREQ(pTable->tableName, "t1");
  taosArrayDestroy(pTable->colMap);
  taosMemoryFree(pTable->pPushedCondJson);
  taosArrayDestroy(pOut->pBatchTables);
  taosMemoryFree(pOut);
}

TEST(td_msg_test, stream_create_ext_spec_precision_roundtrip) {
  for (int8_t precision : {TSDB_TIME_PRECISION_MILLI, TSDB_TIME_PRECISION_MICRO, TSDB_TIME_PRECISION_NANO}) {
    for (bool legacy : {false, true}) {
      SCOPED_TRACE(::testing::Message() << "precision=" << (int)precision << " legacy=" << legacy);
      SCMCreateStreamReq req = {};
      req.triggerType = WINDOW_TYPE_INTERVAL;
      req.triggerPrec = (precision + 1) % 3;
      SStreamExtTriggerSpec spec = {};
      spec.precision = precision;
      tstrncpy(spec.sourceName, "mysql_a", sizeof(spec.sourceName));
      spec.triggerPrefilterAst = taosStrdup("{\"nodeType\":\"logic\"}");
      ASSERT_NE(spec.triggerPrefilterAst, nullptr);
      SStreamExtTriggerSpec* pSpec = &spec;
      req.extSpecs = taosArrayInit(1, POINTER_BYTES);
      ASSERT_NE(req.extSpecs, nullptr);
      ASSERT_NE(taosArrayPush(req.extSpecs, &pSpec), nullptr);
      req.numOfExtSpecs = 1;

      char* json = nullptr;
      int32_t jsonLen = 0;
      int32_t code = scmCreateStreamReqToJson(&req, false, &json, &jsonLen);
      taosMemoryFree(spec.triggerPrefilterAst);
      spec.triggerPrefilterAst = nullptr;
      taosArrayDestroy(req.extSpecs);
      ASSERT_EQ(code, 0);
      SJson* parsed = tjsonParse(json);
      taosMemoryFree(json);
      ASSERT_NE(parsed, nullptr);
      if (legacy) {
        SJson* item = tjsonGetArrayItem(tjsonGetObjectItem(parsed, "extSpecs"), 0);
        ASSERT_NE(item, nullptr);
        tjsonDeleteItemFromObject(item, "precision");
        tjsonDeleteItemFromObject(item, "triggerPrefilterAst");
      }

      SCMCreateStreamReq decoded = {};
      code = jsonToSCMCreateStreamReq(parsed, &decoded);
      tjsonDelete(parsed);
      EXPECT_EQ(code, 0);
      EXPECT_EQ(taosArrayGetSize(decoded.extSpecs), 1);
      if (code == 0 && taosArrayGetSize(decoded.extSpecs) == 1) {
        auto* actual = *(SStreamExtTriggerSpec**)taosArrayGet(decoded.extSpecs, 0);
        EXPECT_EQ(actual->precision, legacy ? req.triggerPrec : precision);
        if (legacy) {
          EXPECT_EQ(actual->triggerPrefilterAst, nullptr);
        } else {
          EXPECT_STREQ(actual->triggerPrefilterAst, "{\"nodeType\":\"logic\"}");
        }
      }
      tFreeSCMCreateStreamReq(&decoded);
    }
  }
}

TEST(td_msg_test, stream_ext_pull_timestamp_precision_roundtrip) {
  SSTriggerExtPullRsp rsp = {};
  rsp.pullType = STRIGGER_PULL_CALC_DATA_EXT;
  ASSERT_EQ(createDataBlock(&rsp.pMetaBlock), 0);
  ASSERT_EQ(createDataBlock(&rsp.pDataBlock), 0);
  const int8_t types[] = {TSDB_DATA_TYPE_TIMESTAMP, TSDB_DATA_TYPE_BIGINT,
                          TSDB_DATA_TYPE_TIMESTAMP, TSDB_DATA_TYPE_TIMESTAMP};
  const int8_t precisions[] = {TSDB_TIME_PRECISION_MILLI, 0,
                               TSDB_TIME_PRECISION_MICRO, TSDB_TIME_PRECISION_NANO};
  const int64_t values[] = {1740960000000LL, 42, 1740960000000000LL, 1740960000000000000LL};
  for (SSDataBlock* block : {rsp.pMetaBlock, rsp.pDataBlock}) {
    for (int32_t col = 0; col < 4; ++col) {
      SColumnInfoData column = createColumnInfoData(types[col], sizeof(int64_t), col + 1);
      column.info.precision = precisions[col];
      ASSERT_EQ(blockDataAppendColInfo(block, &column), 0);
    }
    ASSERT_EQ(blockDataEnsureCapacity(block, 2), 0);
    for (int32_t col = 0; col < 4; ++col) {
      auto* column = static_cast<SColumnInfoData*>(taosArrayGet(block->pDataBlock, col));
      ASSERT_EQ(colDataSetVal(column, 0, reinterpret_cast<const char*>(&values[col]), false), 0);
      ASSERT_EQ(colDataSetVal(column, 1, nullptr, true), 0);
    }
    block->info.rows = 2;
  }
  const int32_t len = tSerializeSSTriggerExtPullRsp(nullptr, 0, &rsp);
  ASSERT_GT(len, 0);
  std::vector<uint8_t> buf(len);
  ASSERT_EQ(tSerializeSSTriggerExtPullRsp(buf.data(), len, &rsp), len);
  SSTriggerExtPullRsp truncated = {};
  EXPECT_NE(tDeserializeSSTriggerExtPullRsp(buf.data(), len / 2, &truncated), TSDB_CODE_SUCCESS);
  tDestroySSTriggerExtPullRsp(&truncated);
  SSTriggerExtPullRsp decoded = {};
  ASSERT_EQ(tDeserializeSSTriggerExtPullRsp(buf.data(), len, &decoded), 0);
  for (SSDataBlock* block : {decoded.pMetaBlock, decoded.pDataBlock}) {
    ASSERT_NE(block, nullptr);
    ASSERT_EQ(block->info.rows, 2);
    for (int32_t col = 0; col < 4; ++col) {
      SCOPED_TRACE(col);
      auto* column = static_cast<SColumnInfoData*>(taosArrayGet(block->pDataBlock, col));
      EXPECT_EQ(column->info.type, types[col]);
      EXPECT_EQ(column->info.precision, precisions[col]);
      EXPECT_EQ(*reinterpret_cast<const int64_t*>(colDataGetData(column, 0)), values[col]);
      EXPECT_TRUE(colDataIsNull_s(column, 1));
    }
  }
  tDestroySSTriggerExtPullRsp(&decoded);

  SDecoder frameDecoder = {};
  tDecoderInit(&frameDecoder, buf.data(), len);
  int32_t frameLen = 0;
  ASSERT_EQ(tDecodeI32(&frameDecoder, &frameLen), 0);
  tDecoderClear(&frameDecoder);
  // The legacy response has neither six TIMESTAMP precision bytes nor the
  // groupInfos count appended by the newer encoder.
  constexpr int32_t legacyTrailerLen = 6 + sizeof(int32_t);
  const int32_t legacyLen = len - legacyTrailerLen;
  SEncoder frameEncoder = {};
  tEncoderInit(&frameEncoder, buf.data(), legacyLen);
  ASSERT_EQ(tEncodeI32(&frameEncoder, frameLen - legacyTrailerLen), 0);
  tEncoderClear(&frameEncoder);
  decoded = {};
  ASSERT_EQ(tDeserializeSSTriggerExtPullRsp(buf.data(), legacyLen, &decoded), 0);
  for (SSDataBlock* block : {decoded.pMetaBlock, decoded.pDataBlock}) {
    ASSERT_NE(block, nullptr);
    ASSERT_EQ(block->info.rows, 2);
    for (int32_t col = 0; col < 4; ++col) {
      auto* column = static_cast<SColumnInfoData*>(taosArrayGet(block->pDataBlock, col));
      EXPECT_EQ(*reinterpret_cast<const int64_t*>(colDataGetData(column, 0)), values[col]);
    }
  }
  tDestroySSTriggerExtPullRsp(&decoded);
  tDestroySSTriggerExtPullRsp(&rsp);
}

TEST(td_msg_test, stream_reader_deploy_ext_spec_column_mapping_roundtrip) {
  SStreamReaderDeployMsg msg = {};
  msg.triggerReader = 1;
  msg.pExtSpec = (SStreamExtTriggerSpec*)taosMemoryCalloc(1, sizeof(SStreamExtTriggerSpec));
  ASSERT_NE(msg.pExtSpec, nullptr);

  SStreamExtTriggerSpec* spec = msg.pExtSpec;
  tstrncpy(spec->sourceName, "mysql_a", sizeof(spec->sourceName));
  spec->sourceType = 1;
  tstrncpy(spec->extDb, "remote_db", sizeof(spec->extDb));
  tstrncpy(spec->extTable, "same_t", sizeof(spec->extTable));
  tstrncpy(spec->tsColumn, "ts", sizeof(spec->tsColumn));
  spec->precision = TSDB_TIME_PRECISION_MILLI;
  tstrncpy(spec->host, "127.0.0.1", sizeof(spec->host));
  spec->port = 3306;
  tstrncpy(spec->user, "stream_user", sizeof(spec->user));
  spec->connCfgVersion = 7;
  spec->tagCondJson = taosStrdup("{\"region\":\"cn\"}");
  ASSERT_NE(spec->tagCondJson, nullptr);
  spec->tagCondLen = (int32_t)strlen(spec->tagCondJson);

  spec->triggerColumns = taosArrayInit(2, TSDB_COL_NAME_LEN);
  spec->calcColumns = taosArrayInit(3, TSDB_COL_NAME_LEN);
  ASSERT_NE(spec->triggerColumns, nullptr);
  ASSERT_NE(spec->calcColumns, nullptr);
  const char triggerCol0[TSDB_COL_NAME_LEN] = "ts";
  const char triggerCol1[TSDB_COL_NAME_LEN] = "value_a";
  const char calcCol0[TSDB_COL_NAME_LEN] = "ts";
  const char calcCol1[TSDB_COL_NAME_LEN] = "value_a";
  const char calcCol2[TSDB_COL_NAME_LEN] = "value_b";
  ASSERT_NE(taosArrayPush(spec->triggerColumns, triggerCol0), nullptr);
  ASSERT_NE(taosArrayPush(spec->triggerColumns, triggerCol1), nullptr);
  ASSERT_NE(taosArrayPush(spec->calcColumns, calcCol0), nullptr);
  ASSERT_NE(taosArrayPush(spec->calcColumns, calcCol1), nullptr);
  ASSERT_NE(taosArrayPush(spec->calcColumns, calcCol2), nullptr);

  spec->numColMappings = 2;
  spec->numCalcMappings = 3;
  spec->pColMappings = (SExtColTypeMapping*)taosMemoryCalloc(spec->numColMappings, sizeof(SExtColTypeMapping));
  spec->pCalcMappings = (SExtColTypeMapping*)taosMemoryCalloc(spec->numCalcMappings, sizeof(SExtColTypeMapping));
  ASSERT_NE(spec->pColMappings, nullptr);
  ASSERT_NE(spec->pCalcMappings, nullptr);

  tstrncpy(spec->pColMappings[0].extTypeName, "TIMESTAMP", sizeof(spec->pColMappings[0].extTypeName));
  spec->pColMappings[0].tdType.type = TSDB_DATA_TYPE_TIMESTAMP;
  spec->pColMappings[0].tdType.precision = TSDB_TIME_PRECISION_MILLI;
  spec->pColMappings[0].tdType.bytes = 8;
  spec->pColMappings[0].tsPrecision = TSDB_TIME_PRECISION_MILLI;
  tstrncpy(spec->pColMappings[0].colName, "ts", sizeof(spec->pColMappings[0].colName));
  tstrncpy(spec->pColMappings[1].extTypeName, "DOUBLE", sizeof(spec->pColMappings[1].extTypeName));
  spec->pColMappings[1].tdType.type = TSDB_DATA_TYPE_DOUBLE;
  spec->pColMappings[1].tdType.bytes = 8;
  tstrncpy(spec->pColMappings[1].colName, "value_a", sizeof(spec->pColMappings[1].colName));

  memcpy(spec->pCalcMappings, spec->pColMappings, sizeof(SExtColTypeMapping) * spec->numColMappings);
  tstrncpy(spec->pCalcMappings[2].extTypeName, "BIGINT", sizeof(spec->pCalcMappings[2].extTypeName));
  spec->pCalcMappings[2].tdType.type = TSDB_DATA_TYPE_BIGINT;
  spec->pCalcMappings[2].tdType.bytes = 8;
  tstrncpy(spec->pCalcMappings[2].colName, "value_b", sizeof(spec->pCalcMappings[2].colName));

  SEncoder encoder = {};
  tEncoderInit(&encoder, NULL, 0);
  ASSERT_EQ(tEncodeSStreamReaderDeployMsg(&encoder, &msg), 0);
  const int32_t len = encoder.pos;
  tEncoderClear(&encoder);
  ASSERT_GT(len, 0);

  std::vector<uint8_t> buf(len, 0);
  tEncoderInit(&encoder, buf.data(), len);
  ASSERT_EQ(tEncodeSStreamReaderDeployMsg(&encoder, &msg), 0);
  tEncoderClear(&encoder);

  SStreamReaderDeployMsg decoded = {};
  SDecoder decoder = {};
  tDecoderInit(&decoder, buf.data(), len);
  ASSERT_EQ(tDecodeSStreamReaderDeployMsg(&decoder, &decoded), 0);
  tDecoderClear(&decoder);

  ASSERT_NE(decoded.pExtSpec, nullptr);
  ASSERT_EQ((int32_t)taosArrayGetSize(decoded.pExtSpec->triggerColumns), 2);
  ASSERT_EQ((int32_t)taosArrayGetSize(decoded.pExtSpec->calcColumns), 3);
  ASSERT_STREQ((const char*)taosArrayGet(decoded.pExtSpec->triggerColumns, 1), "value_a");
  ASSERT_STREQ((const char*)taosArrayGet(decoded.pExtSpec->calcColumns, 2), "value_b");
  ASSERT_EQ(decoded.pExtSpec->precision, TSDB_TIME_PRECISION_MILLI);
  ASSERT_EQ(decoded.pExtSpec->numColMappings, 2);
  ASSERT_EQ(decoded.pExtSpec->numCalcMappings, 3);
  ASSERT_STREQ(decoded.pExtSpec->tagCondJson, spec->tagCondJson);
  ASSERT_EQ(decoded.pExtSpec->tagCondLen, spec->tagCondLen);
  ASSERT_STREQ(decoded.pExtSpec->pColMappings[1].colName, "value_a");
  ASSERT_EQ(decoded.pExtSpec->pColMappings[1].tdType.type, TSDB_DATA_TYPE_DOUBLE);
  ASSERT_STREQ(decoded.pExtSpec->pCalcMappings[2].colName, "value_b");
  ASSERT_EQ(decoded.pExtSpec->pCalcMappings[2].tdType.type, TSDB_DATA_TYPE_BIGINT);

  tFreeSStreamReaderDeployMsg(&decoded);
  tFreeSStreamReaderDeployMsg(&msg);
}

// The reader deploy messages nested in the heartbeat response have no length frame, so the
// PRE_FILTER AST must not live inside the spec: a trailing spec field would shift every
// following reader and heartbeat section for a peer that predates it.  Encoding therefore
// has to be byte-identical whether the AST is present or not, and the reader-level decoder
// never sees it.
TEST(td_msg_test, stream_reader_deploy_layout_ignores_prefilter_ast) {
  SStreamReaderDeployMsg msg = {};
  msg.triggerReader = 1;
  msg.pExtSpec = (SStreamExtTriggerSpec*)taosMemoryCalloc(1, sizeof(SStreamExtTriggerSpec));
  ASSERT_NE(msg.pExtSpec, nullptr);

  SStreamExtTriggerSpec* spec = msg.pExtSpec;
  tstrncpy(spec->sourceName, "influx_18", sizeof(spec->sourceName));
  spec->sourceType = 1;
  tstrncpy(spec->extTable, "metrics", sizeof(spec->extTable));
  tstrncpy(spec->tsColumn, "time", sizeof(spec->tsColumn));
  spec->triggerPrefilterAst = taosStrdup("{\"nodeType\":\"logic\"}");
  ASSERT_NE(spec->triggerPrefilterAst, nullptr);

  auto encodeInto = [](SStreamReaderDeployMsg* pMsg, std::vector<uint8_t>* pOut) -> int32_t {
    SEncoder encoder = {};
    tEncoderInit(&encoder, NULL, 0);
    if (tEncodeSStreamReaderDeployMsg(&encoder, pMsg) != 0) {
      tEncoderClear(&encoder);
      return -1;
    }
    int32_t len = encoder.pos;
    tEncoderClear(&encoder);
    pOut->assign(len, 0);
    tEncoderInit(&encoder, pOut->data(), len);
    int32_t code = tEncodeSStreamReaderDeployMsg(&encoder, pMsg);
    tEncoderClear(&encoder);
    return code == 0 ? len : -1;
  };

  std::vector<uint8_t> withAst;
  std::vector<uint8_t> withoutAst;
  ASSERT_GT(encodeInto(&msg, &withAst), 0);
  char* savedAst = spec->triggerPrefilterAst;
  spec->triggerPrefilterAst = nullptr;
  ASSERT_GT(encodeInto(&msg, &withoutAst), 0);
  spec->triggerPrefilterAst = savedAst;
  ASSERT_EQ(withAst.size(), withoutAst.size());
  ASSERT_EQ(std::memcmp(withAst.data(), withoutAst.data(), withAst.size()), 0);

  /* Both encodings decode into the spec the reader knows, with no AST: it arrives in the
   * heartbeat tail frame instead. */
  SStreamReaderDeployMsg decoded = {};
  SDecoder                decoder = {};
  tDecoderInit(&decoder, withAst.data(), (uint32_t)withAst.size());
  ASSERT_EQ(tDecodeSStreamReaderDeployMsg(&decoder, &decoded), 0);
  tDecoderClear(&decoder);
  ASSERT_NE(decoded.pExtSpec, nullptr);
  EXPECT_EQ(decoded.pExtSpec->triggerPrefilterAst, nullptr);
  EXPECT_STREQ(decoded.pExtSpec->extTable, "metrics");
  tFreeSStreamReaderDeployMsg(&decoded);

  tFreeSStreamReaderDeployMsg(&msg);
}

namespace {

struct StreamHbReaderSpec {
  int64_t     taskId;
  const char* extTable;
  const char* ast;  // nullptr for a source whose PRE_FILTER is rendered as SQL
};

// One stream holding the given ext readers by value; the caller owns the deploy list.
SArray* streamHbDeployList(int64_t streamId, const std::vector<StreamHbReaderSpec>& readers) {
  SArray* pStreams = taosArrayInit_s(sizeof(SStmStreamDeploy), 1);
  if (pStreams == nullptr) return nullptr;
  SStmStreamDeploy* pStream = (SStmStreamDeploy*)taosArrayGet(pStreams, 0);
  pStream->streamId = streamId;
  pStream->readerTasks = taosArrayInit_s(sizeof(SStmTaskDeploy), readers.size());
  if (pStream->readerTasks == nullptr) {
    taosArrayDestroy(pStreams);
    return nullptr;
  }
  for (size_t i = 0; i < readers.size(); ++i) {
    SStmTaskDeploy* pTask = (SStmTaskDeploy*)taosArrayGet(pStream->readerTasks, (int32_t)i);
    pTask->task.type = STREAM_READER_TASK;
    pTask->task.taskId = readers[i].taskId;
    pTask->msg.reader.triggerReader = 1;
    pTask->msg.reader.pExtSpec = (SStreamExtTriggerSpec*)taosMemoryCalloc(1, sizeof(SStreamExtTriggerSpec));
    if (pTask->msg.reader.pExtSpec == nullptr) return nullptr;
    SStreamExtTriggerSpec* pSpec = pTask->msg.reader.pExtSpec;
    tstrncpy(pSpec->sourceName, "ext_src", sizeof(pSpec->sourceName));
    pSpec->sourceType = 1;
    tstrncpy(pSpec->extTable, readers[i].extTable, sizeof(pSpec->extTable));
    tstrncpy(pSpec->tsColumn, "time", sizeof(pSpec->tsColumn));
    if (readers[i].ast != nullptr) {
      pSpec->triggerPrefilterAst = taosStrdup(readers[i].ast);
      if (pSpec->triggerPrefilterAst == nullptr) return nullptr;
    }
  }
  return pStreams;
}

// Release a deploy list the test built by hand (the decoder's copy is freed by
// tDeepFreeSMStreamHbRspMsg).
void freeStreamHbDeployList(SArray* pStreams) {
  for (int32_t i = 0; i < taosArrayGetSize(pStreams); ++i) {
    SStmStreamDeploy* pStream = (SStmStreamDeploy*)taosArrayGet(pStreams, i);
    for (int32_t j = 0; j < taosArrayGetSize(pStream->readerTasks); ++j) {
      SStmTaskDeploy* pTask = (SStmTaskDeploy*)taosArrayGet(pStream->readerTasks, j);
      tFreeSStreamExtTriggerSpec(pTask->msg.reader.pExtSpec);
    }
    taosArrayDestroy(pStream->readerTasks);
  }
  taosArrayDestroy(pStreams);
}

int32_t encodeStreamHbRsp(SMStreamHbRspMsg* pRsp, std::vector<uint8_t>* pOut) {
  SEncoder sizer = {};
  tEncoderInit(&sizer, nullptr, 0);
  int32_t code = tEncodeStreamHbRsp(&sizer, pRsp);
  int32_t len = sizer.pos;
  tEncoderClear(&sizer);
  if (code != 0 || len <= 0) return code != 0 ? code : TSDB_CODE_INVALID_MSG;

  pOut->assign(len, 0);
  SEncoder encoder = {};
  tEncoderInit(&encoder, pOut->data(), len);
  code = tEncodeStreamHbRsp(&encoder, pRsp);
  tEncoderClear(&encoder);
  return code;
}

int32_t decodeStreamHbRsp(std::vector<uint8_t>* pBuf, SMStreamHbRspMsg* pRsp) {
  SDecoder decoder = {};
  tDecoderInit(&decoder, pBuf->data(), (uint32_t)pBuf->size());
  int32_t code = tDecodeStreamHbRsp(&decoder, pRsp);
  tDecoderClear(&decoder);
  return code;
}

}  // namespace

TEST(td_msg_test, reader_only_heartbeat_keeps_cloned_stream_charset) {
  SCMCreateStreamReq creation = {};
  tstrncpy(creation.charset, "GBK", sizeof(creation.charset));
  SCMCreateStreamReq* status = nullptr;
  ASSERT_EQ(0, tCloneStreamCreateDeployPointers(&creation, &status));
  SMStreamHbRspMsg rsp = {};
  rsp.deploy.streamList = streamHbDeployList(100, {{200, "metrics", nullptr}});
  ASSERT_NE(nullptr, rsp.deploy.streamList);
  auto* stream = (SStmStreamDeploy*)taosArrayGet(rsp.deploy.streamList, 0);
  auto* reader = (SStmTaskDeploy*)taosArrayGet(stream->readerTasks, 0);
  tstrncpy(reader->task.charset, status->charset, sizeof(reader->task.charset));
  tFreeSCMCreateStreamReq(status);
  taosMemoryFree(status);

  std::vector<uint8_t> buf;
  ASSERT_EQ(0, encodeStreamHbRsp(&rsp, &buf));
  freeStreamHbDeployList(rsp.deploy.streamList);
  SMStreamHbRspMsg received = {};
  ASSERT_EQ(0, decodeStreamHbRsp(&buf, &received));
  auto* deployed = (SStmStreamDeploy*)taosArrayGet(received.deploy.streamList, 0);
  ASSERT_NE(nullptr, deployed);
  auto* deployedReader = (SStmTaskDeploy*)taosArrayGet(deployed->readerTasks, 0);
  ASSERT_NE(nullptr, deployedReader);
  EXPECT_STREQ("GBK", deployedReader->task.charset);
  tDeepFreeSMStreamHbRspMsg(&received);
}

// The 1.8 reader picks its PRE_FILTER AST up from a versioned tail frame, so a mixed-version
// deployment keeps the deploy layout intact in both directions: a peer that predates the
// frame skips it, and a heartbeat produced before it decodes with no AST.
TEST(td_msg_test, stream_heartbeat_carries_ext_prefilter_ast_in_a_tail_frame) {
  std::vector<StreamHbReaderSpec> readers = {
      {200, "metrics", "{\"nodeType\":\"logic\"}"},
      {201, "mysql_t", nullptr},
  };
  SMStreamHbRspMsg rsp = {};
  rsp.readerDeployEpoch = INT64_C(0x100000023);
  rsp.readerRuntime = {51, INT64_C(0x100000026)};
  rsp.deploy.streamList = streamHbDeployList(100, readers);
  ASSERT_NE(rsp.deploy.streamList, nullptr);

  std::vector<uint8_t> buf;
  ASSERT_EQ(encodeStreamHbRsp(&rsp, &buf), 0);

  SMStreamHbRspMsg decoded = {};
  ASSERT_EQ(decodeStreamHbRsp(&buf, &decoded), 0);
  ASSERT_EQ((int32_t)taosArrayGetSize(decoded.deploy.streamList), 1);
  EXPECT_EQ(rsp.readerDeployEpoch, decoded.readerDeployEpoch);
  EXPECT_EQ(rsp.readerRuntime.id, decoded.readerRuntime.id);
  EXPECT_EQ(rsp.readerRuntime.challenge, decoded.readerRuntime.challenge);
  auto* pStream = (SStmStreamDeploy*)taosArrayGet(decoded.deploy.streamList, 0);
  ASSERT_NE(pStream, nullptr);
  EXPECT_EQ(pStream->streamId, 100);
  ASSERT_EQ((int32_t)taosArrayGetSize(pStream->readerTasks), 2);
  auto* pFirst = (SStmTaskDeploy*)taosArrayGet(pStream->readerTasks, 0);
  auto* pSecond = (SStmTaskDeploy*)taosArrayGet(pStream->readerTasks, 1);
  ASSERT_NE(pFirst->msg.reader.pExtSpec, nullptr);
  EXPECT_EQ(pFirst->task.taskId, 200);
  EXPECT_STREQ(pFirst->msg.reader.pExtSpec->extTable, "metrics");
  EXPECT_STREQ(pFirst->msg.reader.pExtSpec->triggerPrefilterAst, "{\"nodeType\":\"logic\"}");
  ASSERT_NE(pSecond->msg.reader.pExtSpec, nullptr);
  EXPECT_EQ(pSecond->task.taskId, 201);
  EXPECT_STREQ(pSecond->msg.reader.pExtSpec->extTable, "mysql_t");
  EXPECT_EQ(pSecond->msg.reader.pExtSpec->triggerPrefilterAst, nullptr);
  tDeepFreeSMStreamHbRspMsg(&decoded);

  /* A heartbeat produced before the frame existed carries no AST and must still decode, with
   * both readers and every spec field intact. */
  auto* pOwnStream = (SStmStreamDeploy*)taosArrayGet(rsp.deploy.streamList, 0);
  SStmTaskDeploy* pOwnReader = (SStmTaskDeploy*)taosArrayGet(pOwnStream->readerTasks, 0);
  taosMemoryFreeClear(pOwnReader->msg.reader.pExtSpec->triggerPrefilterAst);
  rsp.readerDeployEpoch = 0;
  rsp.readerRuntime = {};
  buf.clear();
  ASSERT_EQ(encodeStreamHbRsp(&rsp, &buf), 0);
  SMStreamHbRspMsg legacy = {};
  ASSERT_EQ(decodeStreamHbRsp(&buf, &legacy), 0);
  ASSERT_EQ((int32_t)taosArrayGetSize(legacy.deploy.streamList), 1);
  EXPECT_EQ(0, legacy.readerDeployEpoch);
  EXPECT_EQ(0, legacy.readerRuntime.id);
  EXPECT_EQ(0, legacy.readerRuntime.challenge);
  auto* pLegacyStream = (SStmStreamDeploy*)taosArrayGet(legacy.deploy.streamList, 0);
  ASSERT_EQ((int32_t)taosArrayGetSize(pLegacyStream->readerTasks), 2);
  auto* pLegacyReader = (SStmTaskDeploy*)taosArrayGet(pLegacyStream->readerTasks, 0);
  ASSERT_NE(pLegacyReader->msg.reader.pExtSpec, nullptr);
  EXPECT_STREQ(pLegacyReader->msg.reader.pExtSpec->extTable, "metrics");
  EXPECT_EQ(pLegacyReader->msg.reader.pExtSpec->triggerPrefilterAst, nullptr);
  tDeepFreeSMStreamHbRspMsg(&legacy);

  freeStreamHbDeployList(rsp.deploy.streamList);
}

namespace {

// A resolved notification sink owned by the caller. schemaVersion doubles as the SSchemaWrapper
// version; the three columns (ts/messageId/msg) keep the schema realistic without needing the
// full table-meta plumbing.
SStreamNotifyPersistTarget* makeNotifyPersistTarget(const char* dbFName, int64_t dbUid, uint64_t stbUid,
                                                    int32_t schemaVersion, uint64_t ctbUid) {
  SStreamNotifyPersistTarget* pT =
      (SStreamNotifyPersistTarget*)taosMemoryCalloc(1, sizeof(SStreamNotifyPersistTarget));
  if (pT == nullptr) return nullptr;
  pT->config.enabled = 1;
  pT->config.dbFName = taosStrdup(dbFName);
  pT->dbUid = dbUid;
  pT->stbUid = stbUid;
  pT->schemaVersion = schemaVersion;
  pT->ctbUid = ctbUid;
  pT->vgId = 1;
  tstrncpy(pT->ctbName, "stream_notifications_test", sizeof(pT->ctbName));
  pT->pSchema = (SSchemaWrapper*)taosMemoryCalloc(1, sizeof(SSchemaWrapper));
  if (pT->pSchema == nullptr) {
    streamNotifyPersistTargetClear(pT);
    taosMemoryFree(pT);
    return nullptr;
  }
  pT->pSchema->nCols = 3;
  pT->pSchema->version = schemaVersion;
  pT->pSchema->pSchema = (SSchema*)taosMemoryCalloc(3, sizeof(SSchema));
  if (pT->pSchema->pSchema == nullptr) {
    streamNotifyPersistTargetClear(pT);
    taosMemoryFree(pT);
    return nullptr;
  }
  pT->pSchema->pSchema[0] = {TSDB_DATA_TYPE_TIMESTAMP, 0, 1, 8, "ts"};
  pT->pSchema->pSchema[1] = {TSDB_DATA_TYPE_BINARY, 0, 2, 36, "messageId"};
  pT->pSchema->pSchema[2] = {TSDB_DATA_TYPE_BINARY, 0, 3, 32768, "msg"};
  return pT;
}

// One stream with a plain reader (no notification), an interval trigger (notifies) and a runner
// (notifies). The two targets are owned by the returned list and freed with it.
SArray* streamHbMixedDeployList(int64_t streamId, SStreamNotifyPersistTarget* pTriggerTarget,
                                SStreamNotifyPersistTarget* pRunnerTarget) {
  SArray* pStreams = taosArrayInit_s(sizeof(SStmStreamDeploy), 1);
  if (pStreams == nullptr) return nullptr;
  SStmStreamDeploy* pStream = (SStmStreamDeploy*)taosArrayGet(pStreams, 0);
  pStream->streamId = streamId;

  pStream->readerTasks = taosArrayInit_s(sizeof(SStmTaskDeploy), 1);
  if (pStream->readerTasks == nullptr) {
    taosArrayDestroy(pStreams);
    return nullptr;
  }
  SStmTaskDeploy* pReader = (SStmTaskDeploy*)taosArrayGet(pStream->readerTasks, 0);
  pReader->task.type = STREAM_READER_TASK;
  pReader->task.streamId = streamId;
  pReader->task.taskId = 200;
  pReader->msg.reader.triggerReader = 1;
  pReader->msg.reader.pExtSpec = (SStreamExtTriggerSpec*)taosMemoryCalloc(1, sizeof(SStreamExtTriggerSpec));
  if (pReader->msg.reader.pExtSpec == nullptr) {
    taosArrayDestroy(pStream->readerTasks);
    taosArrayDestroy(pStreams);
    return nullptr;
  }
  tstrncpy(pReader->msg.reader.pExtSpec->sourceName, "ext_src", sizeof(pReader->msg.reader.pExtSpec->sourceName));
  pReader->msg.reader.pExtSpec->sourceType = 1;
  tstrncpy(pReader->msg.reader.pExtSpec->extTable, "metrics", sizeof(pReader->msg.reader.pExtSpec->extTable));
  tstrncpy(pReader->msg.reader.pExtSpec->tsColumn, "time", sizeof(pReader->msg.reader.pExtSpec->tsColumn));

  pStream->triggerTask = (SStmTaskDeploy*)taosMemoryCalloc(1, sizeof(SStmTaskDeploy));
  if (pStream->triggerTask == nullptr) {
    taosArrayDestroy(pStream->readerTasks);
    taosArrayDestroy(pStreams);
    return nullptr;
  }
  SStmTaskDeploy* pTrigger = pStream->triggerTask;
  pTrigger->task.type = STREAM_TRIGGER_TASK;
  pTrigger->task.streamId = streamId;
  pTrigger->task.taskId = 300;
  pTrigger->task.seriousId = 1;
  pTrigger->msg.trigger.triggerType = WINDOW_TYPE_INTERVAL;
  pTrigger->msg.trigger.streamName = taosStrdup("st0");
  pTrigger->msg.trigger.addOptions = STREAM_OPTION_NOTIFY_PERSIST;
  pTrigger->pNotifyTarget = pTriggerTarget;

  pStream->runnerTasks = taosArrayInit_s(sizeof(SStmTaskDeploy), 1);
  if (pStream->runnerTasks == nullptr) {
    taosArrayDestroy(pStream->readerTasks);
    taosArrayDestroy(pStreams);
    return nullptr;
  }
  SStmTaskDeploy* pRunner = (SStmTaskDeploy*)taosArrayGet(pStream->runnerTasks, 0);
  pRunner->task.type = STREAM_RUNNER_TASK;
  pRunner->task.streamId = streamId;
  pRunner->task.taskId = 400;
  pRunner->task.seriousId = 2;
  pRunner->msg.runner.streamName = taosStrdup("st0");
  pRunner->msg.runner.addOptions = STREAM_OPTION_NOTIFY_PERSIST;
  pRunner->pNotifyTarget = pRunnerTarget;

  return pStreams;
}

void freeStreamHbMixedDeployList(SArray* pStreams) {
  if (pStreams == nullptr) return;
  for (int32_t i = 0; i < taosArrayGetSize(pStreams); ++i) {
    SStmStreamDeploy* pStream = (SStmStreamDeploy*)taosArrayGet(pStreams, i);
    for (int32_t j = 0; j < taosArrayGetSize(pStream->readerTasks); ++j) {
      SStmTaskDeploy* pTask = (SStmTaskDeploy*)taosArrayGet(pStream->readerTasks, j);
      tFreeSStreamExtTriggerSpec(pTask->msg.reader.pExtSpec);
    }
    taosArrayDestroy(pStream->readerTasks);
    if (pStream->triggerTask != nullptr) {
      tFreeSStmTaskDeploy(pStream->triggerTask);
      taosMemoryFree(pStream->triggerTask);
    }
    taosArrayDestroyEx(pStream->runnerTasks, tFreeSStmTaskDeploy);
  }
  taosArrayDestroy(pStreams);
}

}  // namespace

// The notify-persist deploy extension rides in a tail frame and binds only to the tasks that
// declared the requirement: a plain reader stays NULL while the trigger and runner each receive
// the full sink identity back, schema included.
TEST(td_msg_test, NotifyPersistDeployMixedTasks) {
  SStreamNotifyPersistTarget* pTriggerTarget = makeNotifyPersistTarget("acct.notify_db", 11, 1001, 1, 2001);
  SStreamNotifyPersistTarget* pRunnerTarget = makeNotifyPersistTarget("acct.notify_db", 12, 1002, 1, 2002);
  ASSERT_NE(pTriggerTarget, nullptr);
  ASSERT_NE(pRunnerTarget, nullptr);

  SMStreamHbRspMsg rsp = {};
  rsp.readerDeployEpoch = INT64_C(0x100000023);
  rsp.deploy.streamList = streamHbMixedDeployList(100, pTriggerTarget, pRunnerTarget);
  ASSERT_NE(rsp.deploy.streamList, nullptr);

  std::vector<uint8_t> buf;
  ASSERT_EQ(encodeStreamHbRsp(&rsp, &buf), 0);

  SMStreamHbRspMsg decoded = {};
  ASSERT_EQ(decodeStreamHbRsp(&buf, &decoded), 0);
  ASSERT_EQ((int32_t)taosArrayGetSize(decoded.deploy.streamList), 1);
  auto* pStream = (SStmStreamDeploy*)taosArrayGet(decoded.deploy.streamList, 0);
  ASSERT_NE(pStream, nullptr);
  EXPECT_EQ(pStream->streamId, 100);

  ASSERT_EQ((int32_t)taosArrayGetSize(pStream->readerTasks), 1);
  auto* pReader = (SStmTaskDeploy*)taosArrayGet(pStream->readerTasks, 0);
  EXPECT_EQ(pReader->task.taskId, 200);
  EXPECT_EQ(pReader->pNotifyTarget, nullptr);

  ASSERT_NE(pStream->triggerTask, nullptr);
  EXPECT_EQ(pStream->triggerTask->task.taskId, 300);
  auto* pT = pStream->triggerTask->pNotifyTarget;
  ASSERT_NE(pT, nullptr);
  EXPECT_EQ(pT->config.enabled, 1);
  EXPECT_STREQ(pT->config.dbFName, "acct.notify_db");
  EXPECT_EQ(pT->dbUid, 11);
  EXPECT_EQ(pT->stbUid, 1001u);
  EXPECT_EQ(pT->schemaVersion, 1);
  EXPECT_EQ(pT->ctbUid, 2001u);
  ASSERT_NE(pT->pSchema, nullptr);
  EXPECT_EQ(pT->pSchema->nCols, 3);
  EXPECT_EQ(pT->pSchema->version, 1);
  EXPECT_STREQ(pT->pSchema->pSchema[0].name, "ts");
  EXPECT_EQ(pT->pSchema->pSchema[0].type, TSDB_DATA_TYPE_TIMESTAMP);
  EXPECT_EQ(pT->pSchema->pSchema[1].colId, 2);
  EXPECT_EQ(pT->pSchema->pSchema[1].type, TSDB_DATA_TYPE_BINARY);

  ASSERT_EQ((int32_t)taosArrayGetSize(pStream->runnerTasks), 1);
  auto* pRunner = (SStmTaskDeploy*)taosArrayGet(pStream->runnerTasks, 0);
  EXPECT_EQ(pRunner->task.taskId, 400);
  auto* pR = pRunner->pNotifyTarget;
  ASSERT_NE(pR, nullptr);
  EXPECT_EQ(pR->dbUid, 12);
  EXPECT_EQ(pR->stbUid, 1002u);
  EXPECT_EQ(pR->ctbUid, 2002u);

  tDeepFreeSMStreamHbRspMsg(&decoded);
  freeStreamHbMixedDeployList(rsp.deploy.streamList);
}

// A deploy list that omits a declared task, or that repeats a record, must be rejected before
// anything is published, so a partially described sink can never start.
TEST(td_msg_test, NotifyPersistDeployMissingOrDuplicate) {
  // Missing: the trigger is described but the runner that also declared the requirement is not.
  {
    SStreamNotifyPersistTarget* pTriggerTarget = makeNotifyPersistTarget("acct.notify_db", 11, 1001, 1, 2001);
    SStreamNotifyPersistTarget* pRunnerTarget = makeNotifyPersistTarget("acct.notify_db", 12, 1002, 1, 2002);
    ASSERT_NE(pTriggerTarget, nullptr);
    ASSERT_NE(pRunnerTarget, nullptr);
    SArray* pStreams = streamHbMixedDeployList(100, pTriggerTarget, pRunnerTarget);
    ASSERT_NE(pStreams, nullptr);

    SArray* pDeploys = taosArrayInit(2, sizeof(SStreamNotifyPersistDeploy));
    ASSERT_NE(pDeploys, nullptr);
    SStreamNotifyPersistDeploy deploy = {0};
    deploy.key.streamId = 100;
    deploy.key.taskId = 300;
    deploy.key.seriousId = 1;
    deploy.key.taskType = STREAM_TRIGGER_TASK;
    deploy.protocolVersion = STREAM_NOTIFY_PERSIST_VERSION;
    ASSERT_NE(taosArrayPush(pDeploys, &deploy), nullptr);

    EXPECT_EQ(tBindStreamNotifyPersistDeploys(pStreams, pDeploys), TSDB_CODE_INVALID_MSG);

    taosArrayDestroyEx(pDeploys, tFreeSStreamNotifyPersistDeploy);
    freeStreamHbMixedDeployList(pStreams);
  }

  // Duplicate: the same trigger key appears twice.
  {
    SStreamNotifyPersistTarget* pTriggerTarget = makeNotifyPersistTarget("acct.notify_db", 11, 1001, 1, 2001);
    SStreamNotifyPersistTarget* pRunnerTarget = makeNotifyPersistTarget("acct.notify_db", 12, 1002, 1, 2002);
    ASSERT_NE(pTriggerTarget, nullptr);
    ASSERT_NE(pRunnerTarget, nullptr);
    SArray* pStreams = streamHbMixedDeployList(100, pTriggerTarget, pRunnerTarget);
    ASSERT_NE(pStreams, nullptr);

    SArray* pDeploys = taosArrayInit(2, sizeof(SStreamNotifyPersistDeploy));
    ASSERT_NE(pDeploys, nullptr);
    SStreamNotifyPersistDeploy deploy = {0};
    deploy.key.streamId = 100;
    deploy.key.taskId = 300;
    deploy.key.seriousId = 1;
    deploy.key.taskType = STREAM_TRIGGER_TASK;
    deploy.protocolVersion = STREAM_NOTIFY_PERSIST_VERSION;
    ASSERT_NE(taosArrayPush(pDeploys, &deploy), nullptr);
    ASSERT_NE(taosArrayPush(pDeploys, &deploy), nullptr);

    EXPECT_EQ(tBindStreamNotifyPersistDeploys(pStreams, pDeploys), TSDB_CODE_INVALID_MSG);

    taosArrayDestroyEx(pDeploys, tFreeSStreamNotifyPersistDeploy);
    freeStreamHbMixedDeployList(pStreams);
  }
}

TEST(td_msg_test, NotifyPersistDeployEmptyRejectsRequiredTask) {
  SStreamNotifyPersistTarget* pTriggerTarget = makeNotifyPersistTarget("acct.notify_db", 11, 1001, 1, 2001);
  SStreamNotifyPersistTarget* pRunnerTarget = makeNotifyPersistTarget("acct.notify_db", 12, 1002, 1, 2002);
  ASSERT_NE(pTriggerTarget, nullptr);
  ASSERT_NE(pRunnerTarget, nullptr);
  SArray* pStreams = streamHbMixedDeployList(100, pTriggerTarget, pRunnerTarget);
  ASSERT_NE(pStreams, nullptr);

  SArray* pDeploys = taosArrayInit(1, sizeof(SStreamNotifyPersistDeploy));
  ASSERT_NE(pDeploys, nullptr);
  EXPECT_EQ(tBindStreamNotifyPersistDeploys(pStreams, pDeploys), TSDB_CODE_INVALID_MSG);

  taosArrayDestroyEx(pDeploys, tFreeSStreamNotifyPersistDeploy);
  freeStreamHbMixedDeployList(pStreams);
}

// A truncated notify-persist tail frame must reject the whole heartbeat: the frame header still
// promises a payload longer than what remains.
TEST(td_msg_test, NotifyPersistDeployTruncated) {
  SStreamNotifyPersistTarget* pTriggerTarget = makeNotifyPersistTarget("acct.notify_db", 11, 1001, 1, 2001);
  SStreamNotifyPersistTarget* pRunnerTarget = makeNotifyPersistTarget("acct.notify_db", 12, 1002, 1, 2002);
  ASSERT_NE(pTriggerTarget, nullptr);
  ASSERT_NE(pRunnerTarget, nullptr);

  SMStreamHbRspMsg rsp = {};
  rsp.deploy.streamList = streamHbMixedDeployList(100, pTriggerTarget, pRunnerTarget);
  ASSERT_NE(rsp.deploy.streamList, nullptr);

  std::vector<uint8_t> buf;
  ASSERT_EQ(encodeStreamHbRsp(&rsp, &buf), 0);
  ASSERT_FALSE(buf.empty());

  // Trim one byte from the end and shorten the leading length header to match, so the notify
  // frame header still promises a payload longer than what remains.
  buf.pop_back();
  int32_t payloadLen = 0;
  memcpy(&payloadLen, buf.data(), sizeof(payloadLen));
  payloadLen -= 1;
  memcpy(buf.data(), &payloadLen, sizeof(payloadLen));

  SMStreamHbRspMsg decoded = {};
  EXPECT_EQ(decodeStreamHbRsp(&buf, &decoded), TSDB_CODE_INVALID_MSG);
  tDeepFreeSMStreamHbRspMsg(&decoded);

  freeStreamHbMixedDeployList(rsp.deploy.streamList);
}

TEST(td_msg_test, federated_scan_batch_op_param_codec) {
  SForeignScanOperatorParam fsParam = {FOREIGN_SCAN_PARAM_BATCH};
  tstrncpy(fsParam.sourceName, "pg_prod", sizeof(fsParam.sourceName));
  tstrncpy(fsParam.schemaName, "public", sizeof(fsParam.schemaName));
  fsParam.sourceMetaVersion = 42;
  fsParam.dstPrecision = TSDB_TIME_PRECISION_MILLI;
  fsParam.groupId = 7;
  fsParam.window = {.skey = 1000, .ekey = 2000};
  fsParam.isNewParam = true;
  fsParam.pBatchTables = taosArrayInit(2, sizeof(SForeignTableInfo));
  ASSERT_NE(fsParam.pBatchTables, nullptr);

  SForeignTableInfo table1 = {0};
  tstrncpy(table1.dbName, "metrics", sizeof(table1.dbName));
  tstrncpy(table1.schemaName, "public", sizeof(table1.schemaName));
  tstrncpy(table1.tableName, "sensor_a", sizeof(table1.tableName));
  table1.dstPrecision = TSDB_TIME_PRECISION_MILLI;
  table1.virtualChildUid = 101;
  table1.scanParamId = 1001;
  table1.filterCondJson = (char*)"device='d1'";
  table1.filterCondLen = (int32_t)strlen(table1.filterCondJson);
  table1.pPushedCondJson = taosStrdup("{\"type\":1}");
  ASSERT_NE(table1.pPushedCondJson, nullptr);
  table1.colMap = taosArrayInit(1, sizeof(SColIdNameKV));
  ASSERT_NE(table1.colMap, nullptr);
  SColIdNameKV col1 = {0};
  col1.colId = 2;
  tstrncpy(col1.colName, "value", sizeof(col1.colName));
  ASSERT_NE(taosArrayPush(table1.colMap, &col1), nullptr);
  ASSERT_NE(taosArrayPush(fsParam.pBatchTables, &table1), nullptr);

  SForeignTableInfo table2 = {0};
  tstrncpy(table2.dbName, "archive", sizeof(table2.dbName));
  tstrncpy(table2.schemaName, "archive_schema", sizeof(table2.schemaName));
  tstrncpy(table2.tableName, "sensor_b", sizeof(table2.tableName));
  table2.dstPrecision = TSDB_TIME_PRECISION_MICRO;
  table2.rowLimit = 128;
  table2.virtualChildUid = 202;
  table2.scanParamId = 2002;
  table2.filterCondJson = (char*)"device='d2'";
  table2.filterCondLen = (int32_t)strlen(table2.filterCondJson);
  table2.colMap = taosArrayInit(1, sizeof(SColIdNameKV));
  ASSERT_NE(table2.colMap, nullptr);
  SColIdNameKV col2 = {0};
  col2.colId = 4;
  tstrncpy(col2.colName, "temperature", sizeof(col2.colName));
  ASSERT_NE(taosArrayPush(table2.colMap, &col2), nullptr);
  ASSERT_NE(taosArrayPush(fsParam.pBatchTables, &table2), nullptr);

  SOperatorParam param = {0};
  param.opType = QUERY_NODE_PHYSICAL_PLAN_FEDERATED_SCAN;
  param.downstreamIdx = 3;
  param.value = &fsParam;

  SEncoder encoder = {0};
  tEncoderInit(&encoder, nullptr, 0);
  ASSERT_EQ(tSerializeSOperatorParam(&encoder, &param), 0);
  int32_t len = encoder.pos;
  tEncoderClear(&encoder);
  ASSERT_GT(len, 0);

  std::vector<uint8_t> buf(len, 0);
  tEncoderInit(&encoder, buf.data(), len);

  ASSERT_EQ(tSerializeSOperatorParam(&encoder, &param), 0);
  tEncoderClear(&encoder);

  SDecoder wireDecoder = {0};
  tDecoderInit(&wireDecoder, buf.data(), len);
  int32_t wireOpType = 0;
  int32_t wireDownstreamIdx = 0;
  bool    wireReuse = false;
  char    wireSourceName[TSDB_EXT_SOURCE_NAME_LEN] = {0};
  char    wireDbName[TSDB_DB_NAME_LEN] = {0};
  char    wireSchemaName[TSDB_EXT_SOURCE_SCHEMA_LEN] = {0};
  char    wireTableName[TSDB_TABLE_NAME_LEN] = {0};
  int32_t wireMarker = 0;
  int32_t wireParamType = 0;
  int32_t wireColNum = 0;
  int32_t wireBatchNum = 0;
  ASSERT_EQ(tDecodeI32(&wireDecoder, &wireOpType), 0);
  ASSERT_EQ(tDecodeI32(&wireDecoder, &wireDownstreamIdx), 0);
  ASSERT_EQ(tDecodeBool(&wireDecoder, &wireReuse), 0);
  ASSERT_EQ(tDecodeCStrTo(&wireDecoder, wireSourceName), 0);
  ASSERT_EQ(tDecodeCStrTo(&wireDecoder, wireDbName), 0);
  ASSERT_EQ(tDecodeCStrTo(&wireDecoder, wireTableName), 0);
  ASSERT_EQ(tDecodeI32(&wireDecoder, &wireMarker), 0);
  ASSERT_EQ(tDecodeI32(&wireDecoder, &wireParamType), 0);
  ASSERT_EQ(tDecodeI32(&wireDecoder, &wireColNum), 0);
  ASSERT_EQ(tDecodeI32(&wireDecoder, &wireBatchNum), 0);
  ASSERT_EQ(tDecodeCStrTo(&wireDecoder, wireSchemaName), 0);
  ASSERT_EQ(wireOpType, QUERY_NODE_PHYSICAL_PLAN_FEDERATED_SCAN);
  ASSERT_EQ(wireDownstreamIdx, 3);
  ASSERT_FALSE(wireReuse);
  ASSERT_STREQ(wireSourceName, "pg_prod");
  ASSERT_STREQ(wireDbName, "");
  ASSERT_STREQ(wireTableName, "");
  ASSERT_EQ(wireMarker, TSDB_MAX_COLUMNS + 2);
  ASSERT_EQ(wireParamType, FOREIGN_SCAN_PARAM_BATCH);
  ASSERT_EQ(wireColNum, 0);
  ASSERT_EQ(wireBatchNum, 2);
  ASSERT_STREQ(wireSchemaName, "public");
  tDecoderClear(&wireDecoder);

  SOperatorParam out = {0};
  SDecoder decoder = {0};
  tDecoderInit(&decoder, buf.data(), len);
  ASSERT_EQ(tDeserializeSOperatorParam(&decoder, &out), 0);
  tDecoderClear(&decoder);

  SForeignScanOperatorParam* pOut = (SForeignScanOperatorParam*)out.value;
  ASSERT_NE(pOut, nullptr);
  ASSERT_EQ(pOut->paramType, FOREIGN_SCAN_PARAM_BATCH);
  ASSERT_STREQ(pOut->sourceName, "pg_prod");
  ASSERT_STREQ(pOut->schemaName, "public");
  ASSERT_EQ(pOut->sourceMetaVersion, 42);
  ASSERT_EQ(pOut->groupId, 7);
  ASSERT_EQ(pOut->window.skey, 1000);
  ASSERT_EQ(pOut->window.ekey, 2000);
  ASSERT_EQ((int32_t)taosArrayGetSize(pOut->pBatchTables), 2);
  SForeignTableInfo* pOut1 = (SForeignTableInfo*)taosArrayGet(pOut->pBatchTables, 0);
  SForeignTableInfo* pOut2 = (SForeignTableInfo*)taosArrayGet(pOut->pBatchTables, 1);
  ASSERT_STREQ(pOut1->dbName, "metrics");
  ASSERT_STREQ(pOut1->schemaName, "public");
  ASSERT_STREQ(pOut1->tableName, "sensor_a");
  ASSERT_EQ(pOut1->virtualChildUid, 101);
  ASSERT_EQ(pOut1->scanParamId, 1001);
  ASSERT_EQ(pOut1->filterCondLen, table1.filterCondLen);
  ASSERT_STREQ(pOut1->filterCondJson, table1.filterCondJson);
  ASSERT_STREQ(pOut1->pPushedCondJson, "{\"type\":1}");
  ASSERT_EQ(pOut1->pPushedCond, nullptr);
  ASSERT_STREQ(((SColIdNameKV*)taosArrayGet(pOut1->colMap, 0))->colName, "value");
  ASSERT_STREQ(pOut2->dbName, "archive");
  ASSERT_STREQ(pOut2->schemaName, "archive_schema");
  ASSERT_STREQ(pOut2->tableName, "sensor_b");
  ASSERT_EQ(pOut2->rowLimit, 128);
  ASSERT_EQ(pOut2->virtualChildUid, 202);
  ASSERT_EQ(pOut2->scanParamId, 2002);
  ASSERT_EQ(pOut2->filterCondLen, table2.filterCondLen);
  ASSERT_STREQ(pOut2->filterCondJson, table2.filterCondJson);

  for (int32_t i = 0; i < taosArrayGetSize(fsParam.pBatchTables); ++i) {
    SForeignTableInfo* pTable = (SForeignTableInfo*)taosArrayGet(fsParam.pBatchTables, i);
    taosArrayDestroy(pTable->colMap);
    taosMemoryFree(pTable->pPushedCondJson);
  }
  taosArrayDestroy(fsParam.pBatchTables);
  for (int32_t i = 0; i < taosArrayGetSize(pOut->pBatchTables); ++i) {
    SForeignTableInfo* pTable = (SForeignTableInfo*)taosArrayGet(pOut->pBatchTables, i);
    taosArrayDestroy(pTable->colMap);
    taosMemoryFree(pTable->tagCond);
    taosMemoryFree(pTable->filterCondJson);
    taosMemoryFree(pTable->pPushedCondJson);
  }
  taosArrayDestroy(pOut->pBatchTables);
  taosMemoryFree(pOut);
}

TEST(td_msg_test, federated_scan_batch_op_param_rejects_oversized_count) {
  std::vector<uint8_t> buf(256, 0);
  SEncoder encoder = {0};
  tEncoderInit(&encoder, buf.data(), buf.size());
  ASSERT_EQ(tEncodeI32(&encoder, QUERY_NODE_PHYSICAL_PLAN_FEDERATED_SCAN), 0);
  ASSERT_EQ(tEncodeI32(&encoder, 0), 0);
  ASSERT_EQ(tEncodeBool(&encoder, false), 0);
  ASSERT_EQ(tEncodeCStr(&encoder, "pg_prod"), 0);
  ASSERT_EQ(tEncodeCStr(&encoder, ""), 0);
  ASSERT_EQ(tEncodeCStr(&encoder, ""), 0);
  ASSERT_EQ(tEncodeI32(&encoder, TSDB_MAX_COLUMNS + 1), 0);
  ASSERT_EQ(tEncodeI32(&encoder, FOREIGN_SCAN_PARAM_BATCH), 0);
  ASSERT_EQ(tEncodeI32(&encoder, 0), 0);
  ASSERT_EQ(tEncodeI32(&encoder, INT32_MAX), 0);
  int32_t len = encoder.pos;
  tEncoderClear(&encoder);

  SOperatorParam out = {0};
  SDecoder decoder = {0};
  tDecoderInit(&decoder, buf.data(), len);
  ASSERT_EQ(tDeserializeSOperatorParam(&decoder, &out), TSDB_CODE_INVALID_MSG);
  SForeignScanOperatorParam* pOut =
      static_cast<SForeignScanOperatorParam*>(out.value);
  ASSERT_NE(pOut, nullptr);
  ASSERT_EQ(pOut->pBatchTables, nullptr);
  tDecoderClear(&decoder);
  taosMemoryFree(out.value);
}

TEST(td_msg_test, federated_scan_batch_op_param_cleans_partial_decode) {
  std::vector<uint8_t> buf(512, 0);
  SEncoder encoder = {0};
  tEncoderInit(&encoder, buf.data(), buf.size());
  ASSERT_EQ(tEncodeI32(&encoder, QUERY_NODE_PHYSICAL_PLAN_FEDERATED_SCAN), 0);
  ASSERT_EQ(tEncodeI32(&encoder, 0), 0);
  ASSERT_EQ(tEncodeBool(&encoder, false), 0);
  ASSERT_EQ(tEncodeCStr(&encoder, "pg_prod"), 0);
  ASSERT_EQ(tEncodeCStr(&encoder, ""), 0);
  ASSERT_EQ(tEncodeCStr(&encoder, ""), 0);
  ASSERT_EQ(tEncodeI32(&encoder, TSDB_MAX_COLUMNS + 1), 0);
  ASSERT_EQ(tEncodeI32(&encoder, FOREIGN_SCAN_PARAM_BATCH), 0);
  ASSERT_EQ(tEncodeI32(&encoder, 0), 0);
  ASSERT_EQ(tEncodeI32(&encoder, 2), 0);
  ASSERT_EQ(tEncodeI64(&encoder, 42), 0);
  ASSERT_EQ(tEncodeI8(&encoder, TSDB_TIME_PRECISION_MILLI), 0);
  ASSERT_EQ(tEncodeI32(&encoder, 7), 0);
  ASSERT_EQ(tEncodeI64(&encoder, 1000), 0);
  ASSERT_EQ(tEncodeI64(&encoder, 2000), 0);
  ASSERT_EQ(tEncodeBool(&encoder, true), 0);

  ASSERT_EQ(tEncodeCStr(&encoder, "db1"), 0);
  ASSERT_EQ(tEncodeCStr(&encoder, "table1"), 0);
  ASSERT_EQ(tEncodeI32(&encoder, 1), 0);
  ASSERT_EQ(tEncodeI16(&encoder, 1), 0);
  ASSERT_EQ(tEncodeCStr(&encoder, "value"), 0);
  ASSERT_EQ(tEncodeI8(&encoder, TSDB_TIME_PRECISION_MILLI), 0);
  ASSERT_EQ(tEncodeBool(&encoder, false), 0);
  ASSERT_EQ(tEncodeI64(&encoder, 0), 0);
  ASSERT_EQ(tEncodeCStr(&encoder, ""), 0);
  ASSERT_EQ(tEncodeU64(&encoder, 101), 0);
  ASSERT_EQ(tEncodeU64(&encoder, 1001), 0);
  ASSERT_EQ(tEncodeI32(&encoder, 0), 0);

  // Start the second table but truncate it before tableName is encoded.
  ASSERT_EQ(tEncodeCStr(&encoder, "db2"), 0);
  int32_t len = encoder.pos;
  tEncoderClear(&encoder);

  SOperatorParam out = {0};
  SDecoder decoder = {0};
  tDecoderInit(&decoder, buf.data(), len);
  ASSERT_NE(tDeserializeSOperatorParam(&decoder, &out), TSDB_CODE_SUCCESS);
  SForeignScanOperatorParam* pOut =
      static_cast<SForeignScanOperatorParam*>(out.value);
  ASSERT_NE(pOut, nullptr);
  ASSERT_EQ(pOut->pBatchTables, nullptr);
  tDecoderClear(&decoder);
  taosMemoryFree(out.value);
}

TEST(td_msg_test, table_merge_notify_op_param_codec) {
  STableScanOperatorParam notify = {};
  notify.paramType = NOTIFY_TYPE_SCAN_PARAM;
  notify.groupid = 42;
  notify.notifyToProcess = true;
  notify.notifyTs = 12345;
  notify.notifyPhase = SCAN_PHASE_NEXT;
  notify.notifyScanGroupId = 77;

  SOperatorParam child = {0};
  child.opType = QUERY_NODE_PHYSICAL_PLAN_TABLE_MERGE_SCAN;
  child.value = &notify;

  SOperatorParam root = {0};
  root.opType = QUERY_NODE_PHYSICAL_PLAN_MERGE;
  root.pChildren = taosArrayInit(1, POINTER_BYTES);
  ASSERT_NE(root.pChildren, nullptr);
  SOperatorParam* pChild = &child;
  ASSERT_NE(taosArrayPush(root.pChildren, &pChild), nullptr);

  SEncoder encoder = {0};
  tEncoderInit(&encoder, nullptr, 0);
  ASSERT_EQ(tSerializeSOperatorParam(&encoder, &root), 0);
  int32_t len = encoder.pos;
  tEncoderClear(&encoder);

  std::vector<uint8_t> buf(len, 0);
  tEncoderInit(&encoder, buf.data(), len);
  ASSERT_EQ(tSerializeSOperatorParam(&encoder, &root), 0);
  ASSERT_EQ(encoder.pos, len);
  tEncoderClear(&encoder);

  SOperatorParam out = {0};
  SDecoder decoder = {0};
  tDecoderInit(&decoder, buf.data(), len);
  ASSERT_EQ(tDeserializeSOperatorParam(&decoder, &out), 0);
  tDecoderClear(&decoder);

  ASSERT_NE(out.pChildren, nullptr);
  ASSERT_EQ(taosArrayGetSize(out.pChildren), 1);
  SOperatorParam* pOutChild =
      static_cast<SOperatorParam*>(taosArrayGetP(out.pChildren, 0));
  ASSERT_NE(pOutChild, nullptr);
  EXPECT_EQ(pOutChild->opType,
            QUERY_NODE_PHYSICAL_PLAN_TABLE_MERGE_SCAN);
  STableScanOperatorParam* pOutNotify =
      static_cast<STableScanOperatorParam*>(pOutChild->value);
  ASSERT_NE(pOutNotify, nullptr);
  EXPECT_EQ(pOutNotify->paramType, NOTIFY_TYPE_SCAN_PARAM);
  EXPECT_EQ(pOutNotify->groupid, 42);
  EXPECT_TRUE(pOutNotify->notifyToProcess);
  EXPECT_EQ(pOutNotify->notifyTs, 12345);
  EXPECT_EQ(pOutNotify->notifyPhase, SCAN_PHASE_NEXT);
  EXPECT_EQ(pOutNotify->notifyScanGroupId, 77);

  taosMemoryFree(pOutNotify);
  taosArrayDestroy(pOutChild->pChildren);
  taosMemoryFree(pOutChild);
  taosArrayDestroy(out.pChildren);
  taosArrayDestroy(root.pChildren);
}

TEST(td_msg_test, table_cfg_decode_clears_partial_column_filters) {
  SSchema     schemas[2] = {};
  SSchemaExt  schemaExt[2] = {};
  SColRef     refs[2] = {};
  const char* filters[] = {"FILTER_FIRST", "FILTER_SECOND"};
  for (int32_t i = 0; i < 2; ++i) {
    schemas[i].type = TSDB_DATA_TYPE_INT;
    schemas[i].bytes = sizeof(int32_t);
    schemas[i].colId = i + 1;
    schemaExt[i].colId = schemas[i].colId;
    refs[i].hasRef = true;
    refs[i].id = schemas[i].colId;
    refs[i].filterCondJson = const_cast<char*>(filters[i]);
    refs[i].filterCondLen = strlen(filters[i]);
  }
  STableCfgRsp source = {};
  source.tableType = TSDB_VIRTUAL_NORMAL_TABLE;
  source.numOfColumns = 2;
  source.pSchemas = schemas;
  source.pSchemaExt = schemaExt;
  source.pColRefs = refs;
  int32_t size = tSerializeSTableCfgRsp(nullptr, 0, &source);
  ASSERT_GT(size, 0);
  std::vector<char> frame(size);
  ASSERT_EQ(tSerializeSTableCfgRsp(frame.data(), size, &source), size);

  // The final field contains the second filter. Corrupt its declared length
  // after the decoder has already allocated the first filter's owned string.
  size_t payload = std::string(frame.data(), frame.size()).find(filters[1]);
  ASSERT_NE(payload, std::string::npos);
  ASSERT_GE(payload, sizeof(int32_t) + 1);
  int32_t invalidLength = strlen(filters[1]) + 1;
  memcpy(frame.data() + payload - sizeof(int32_t) - 1, &invalidLength, sizeof(invalidLength));
  STableCfgRsp decoded = {};
  EXPECT_EQ(tDeserializeSTableCfgRsp(frame.data(), frame.size(), &decoded), TSDB_CODE_INVALID_MSG);
  ASSERT_NE(decoded.pColRefs, nullptr);
  for (int32_t i = 0; i < decoded.numOfColumns; ++i) {
    EXPECT_EQ(decoded.pColRefs[i].filterCondJson, nullptr);
    EXPECT_EQ(decoded.pColRefs[i].filterCondLen, 0);
  }
  tFreeSTableCfgRsp(&decoded);
}

TEST(td_msg_test, table_cfg_rejects_invalid_counts_before_allocating_schemas) {
  for (const auto counts : {std::pair<int32_t, int32_t>{-1, 2}, {1, INT32_MAX}, {0, 0}}) {
    uint8_t buf[128] = {};
    SEncoder encoder = {};
    tEncoderInit(&encoder, buf, sizeof(buf));
    ASSERT_EQ(tStartEncode(&encoder), TSDB_CODE_SUCCESS);
    ASSERT_EQ(tEncodeCStr(&encoder, "t"), TSDB_CODE_SUCCESS);
    ASSERT_EQ(tEncodeCStr(&encoder, ""), TSDB_CODE_SUCCESS);
    ASSERT_EQ(tEncodeCStr(&encoder, "1.db"), TSDB_CODE_SUCCESS);
    ASSERT_EQ(tEncodeI32(&encoder, counts.first), TSDB_CODE_SUCCESS);
    ASSERT_EQ(tEncodeI32(&encoder, counts.second), TSDB_CODE_SUCCESS);
    ASSERT_EQ(tEncodeI8(&encoder, TSDB_NORMAL_TABLE), TSDB_CODE_SUCCESS);
    tEndEncode(&encoder);
    int32_t size = encoder.pos;
    tEncoderClear(&encoder);

    STableCfgRsp decoded = {};
    EXPECT_EQ(tDeserializeSTableCfgRsp(buf, size, &decoded), TSDB_CODE_INVALID_MSG);
    tFreeSTableCfgRsp(&decoded);
  }
}

TEST(td_msg_test, table_cfg_rejects_comment_length_mismatch) {
  SSchema schema = {};
  SSchemaExt schemaExt = {};
  schema.type = TSDB_DATA_TYPE_TIMESTAMP;
  schema.bytes = sizeof(int64_t);
  tstrncpy(schema.name, "ts", sizeof(schema.name));
  STableCfgRsp source = {};
  source.tableType = TSDB_NORMAL_TABLE;
  source.numOfColumns = 1;
  source.pSchemas = &schema;
  source.pSchemaExt = &schemaExt;
  source.commentLen = 4;
  char comment[] = "abc";
  source.pComment = comment;
  int32_t size = tSerializeSTableCfgRsp(nullptr, 0, &source);
  ASSERT_GT(size, 0);
  std::vector<char> frame(size);
  ASSERT_EQ(tSerializeSTableCfgRsp(frame.data(), size, &source), size);

  STableCfgRsp decoded = {};
  EXPECT_EQ(tDeserializeSTableCfgRsp(frame.data(), size, &decoded), TSDB_CODE_INVALID_MSG);
  tFreeSTableCfgRsp(&decoded);
}

TEST(td_msg_test, table_cfg_rejects_missing_comment_blob) {
  SSchema schema = {};
  SSchemaExt schemaExt = {};
  schema.type = TSDB_DATA_TYPE_TIMESTAMP;
  schema.bytes = sizeof(int64_t);
  tstrncpy(schema.name, "ts", sizeof(schema.name));
  STableCfgRsp source = {};
  source.tableType = TSDB_NORMAL_TABLE;
  source.numOfColumns = 1;
  source.pSchemas = &schema;
  source.pSchemaExt = &schemaExt;
  source.commentLen = 1;
  source.pComment = nullptr;
  int32_t size = tSerializeSTableCfgRsp(nullptr, 0, &source);
  ASSERT_GT(size, 0);
  std::vector<char> frame(size);
  ASSERT_EQ(tSerializeSTableCfgRsp(frame.data(), size, &source), size);

  STableCfgRsp decoded = {};
  EXPECT_EQ(tDeserializeSTableCfgRsp(frame.data(), size, &decoded), TSDB_CODE_INVALID_MSG);
  tFreeSTableCfgRsp(&decoded);
}

TEST(td_msg_test, table_cfg_rejects_invalid_comment_blob) {
  for (const auto& comment : {std::vector<uint8_t>{'x', 'y'}, std::vector<uint8_t>{'x', '\0', '\0'}}) {
    uint8_t buf[128] = {};
    SEncoder encoder = {};
    tEncoderInit(&encoder, buf, sizeof(buf));
    ASSERT_EQ(tStartEncode(&encoder), TSDB_CODE_SUCCESS);
    ASSERT_EQ(tEncodeCStr(&encoder, "t"), TSDB_CODE_SUCCESS);
    ASSERT_EQ(tEncodeCStr(&encoder, ""), TSDB_CODE_SUCCESS);
    ASSERT_EQ(tEncodeCStr(&encoder, "1.db"), TSDB_CODE_SUCCESS);
    ASSERT_EQ(tEncodeI32(&encoder, 0), TSDB_CODE_SUCCESS);
    ASSERT_EQ(tEncodeI32(&encoder, 1), TSDB_CODE_SUCCESS);
    ASSERT_EQ(tEncodeI8(&encoder, TSDB_NORMAL_TABLE), TSDB_CODE_SUCCESS);
    for (int32_t i = 0; i < 4; ++i) {
      ASSERT_EQ(tEncodeI64(&encoder, 0), TSDB_CODE_SUCCESS);
    }
    ASSERT_EQ(tEncodeI32(&encoder, 0), TSDB_CODE_SUCCESS);  // ttl
    ASSERT_EQ(tEncodeI32(&encoder, 0), TSDB_CODE_SUCCESS);  // numOfFuncs
    ASSERT_EQ(tEncodeI32(&encoder, static_cast<int32_t>(comment.size() - 1)), TSDB_CODE_SUCCESS);  // commentLen
    ASSERT_EQ(tEncodeBinary(&encoder, comment.data(), static_cast<uint32_t>(comment.size())), TSDB_CODE_SUCCESS);
    tEndEncode(&encoder);
    int32_t size = encoder.pos;
    tEncoderClear(&encoder);

    STableCfgRsp decoded = {};
    EXPECT_EQ(tDeserializeSTableCfgRsp(buf, size, &decoded), TSDB_CODE_INVALID_MSG);
    tFreeSTableCfgRsp(&decoded);
  }
}

TEST(td_msg_test, table_cfg_rejects_excessive_tag_reference_count) {
  for (int32_t count : {-1, INT32_MAX}) {
    uint8_t buf[256] = {};
    SEncoder encoder = {};
    tEncoderInit(&encoder, buf, sizeof(buf));
    ASSERT_EQ(tStartEncode(&encoder), TSDB_CODE_SUCCESS);
    ASSERT_EQ(tEncodeCStr(&encoder, "t"), TSDB_CODE_SUCCESS);
    ASSERT_EQ(tEncodeCStr(&encoder, ""), TSDB_CODE_SUCCESS);
    ASSERT_EQ(tEncodeCStr(&encoder, "1.db"), TSDB_CODE_SUCCESS);
    ASSERT_EQ(tEncodeI32(&encoder, 0), TSDB_CODE_SUCCESS);
    ASSERT_EQ(tEncodeI32(&encoder, 1), TSDB_CODE_SUCCESS);
    ASSERT_EQ(tEncodeI8(&encoder, TSDB_VIRTUAL_NORMAL_TABLE), TSDB_CODE_SUCCESS);
    for (int32_t i = 0; i < 4; ++i) {
      ASSERT_EQ(tEncodeI64(&encoder, 0), TSDB_CODE_SUCCESS);
    }
    ASSERT_EQ(tEncodeI32(&encoder, 0), TSDB_CODE_SUCCESS);  // ttl
    ASSERT_EQ(tEncodeI32(&encoder, 0), TSDB_CODE_SUCCESS);  // numOfFuncs
    ASSERT_EQ(tEncodeI32(&encoder, 0), TSDB_CODE_SUCCESS);  // commentLen
    SSchema schema = {};
    schema.type = TSDB_DATA_TYPE_TIMESTAMP;
    schema.bytes = sizeof(int64_t);
    tstrncpy(schema.name, "ts", sizeof(schema.name));
    ASSERT_EQ(tEncodeSSchema(&encoder, &schema), TSDB_CODE_SUCCESS);
    ASSERT_EQ(tEncodeI32(&encoder, 0), TSDB_CODE_SUCCESS);  // tagsLen
    ASSERT_EQ(tEncodeBinary(&encoder, nullptr, 0), TSDB_CODE_SUCCESS);
    SSchemaExt schemaExt = {};
    ASSERT_EQ(tEncodeSSchemaExt(&encoder, &schemaExt), TSDB_CODE_SUCCESS);
    ASSERT_EQ(tEncodeU8(&encoder, 0), TSDB_CODE_SUCCESS);
    SColRef colRef = {};
    ASSERT_EQ(tEncodeSColRef(&encoder, &colRef), TSDB_CODE_SUCCESS);
    ASSERT_EQ(tEncodeI32(&encoder, count), TSDB_CODE_SUCCESS);
    tEndEncode(&encoder);
    int32_t size = encoder.pos;
    tEncoderClear(&encoder);

    STableCfgRsp decoded = {};
    EXPECT_EQ(tDeserializeSTableCfgRsp(buf, size, &decoded), TSDB_CODE_INVALID_MSG);
    EXPECT_EQ(decoded.numOfTagRefs, count);
    EXPECT_EQ(decoded.pTagRefs, nullptr);
    tFreeSTableCfgRsp(&decoded);
  }
}

TEST(td_msg_test, db_cfg_rejects_invalid_retention_count_and_unit) {
  SDbCfgRsp source = {};
  SRetention retention = {.freq = 60000, .keep = 120000, .freqUnit = 'm', .keepUnit = 'm'};
  source.pRetensions = taosArrayInit(1, sizeof(SRetention));
  std::unique_ptr<SArray, decltype(&taosArrayDestroy)> retentions(source.pRetensions, taosArrayDestroy);
  ASSERT_NE(source.pRetensions, nullptr);
  ASSERT_NE(taosArrayPush(source.pRetensions, &retention), nullptr);

  for (int32_t count : {-1, TSDB_RETENTION_MAX + 1}) {
    source.numOfRetensions = count;
    if (count > 0) {
      while (taosArrayGetSize(source.pRetensions) < count) {
        ASSERT_NE(taosArrayPush(source.pRetensions, &retention), nullptr);
      }
    }
    int32_t size = tSerializeSDbCfgRsp(nullptr, 0, &source);
    ASSERT_GT(size, 0);
    std::vector<char> frame(size);
    ASSERT_EQ(tSerializeSDbCfgRsp(frame.data(), size, &source), size);
    SDbCfgRsp decoded = {};
    EXPECT_EQ(tDeserializeSDbCfgRsp(frame.data(), size, &decoded), TSDB_CODE_INVALID_MSG);
    tFreeSDbCfgRsp(&decoded);
  }

  source.numOfRetensions = 1;
  retention.keepUnit = 'x';
  memcpy(taosArrayGet(source.pRetensions, 0), &retention, sizeof(retention));
  int32_t size = tSerializeSDbCfgRsp(nullptr, 0, &source);
  ASSERT_GT(size, 0);
  std::vector<char> frame(size);
  ASSERT_EQ(tSerializeSDbCfgRsp(frame.data(), size, &source), size);
  SDbCfgRsp decoded = {};
  EXPECT_EQ(tDeserializeSDbCfgRsp(frame.data(), size, &decoded), TSDB_CODE_INVALID_MSG);
  tFreeSDbCfgRsp(&decoded);
}
TEST(td_msg_test, retrieve_table_req_xnode_fields_roundtrip) {
  SRetrieveTableReq input = {0};
  input.showId = 7;
  input.xnodeDsnOutputMode = XNODE_DSN_OUTPUT_ENCRYPTED;
  input.xnodeRetrieveFilterType = XNODE_RETRIEVE_FILTER_TASK_ID_EQ;
  input.xnodeRetrieveFilterValue = 42;
  tstrncpy(input.tb, TSDB_INS_TABLE_XNODE_JOBS, sizeof(input.tb));

  int32_t size = tSerializeSRetrieveTableReq(NULL, 0, &input);
  ASSERT_GT(size, 0);
  std::vector<uint8_t> buf(size);
  ASSERT_EQ(tSerializeSRetrieveTableReq(buf.data(), size, &input), size);

  SRetrieveTableReq output = {0};
  ASSERT_EQ(tDeserializeSRetrieveTableReq(buf.data(), size, &output), TSDB_CODE_SUCCESS);
  EXPECT_EQ(output.xnodeDsnOutputMode, XNODE_DSN_OUTPUT_ENCRYPTED);
  EXPECT_EQ(output.xnodeRetrieveFilterType, XNODE_RETRIEVE_FILTER_TASK_ID_EQ);
  EXPECT_EQ(output.xnodeRetrieveFilterValue, 42);
}

TEST(td_msg_test, retrieve_table_req_col_mask_roundtrip) {
  SRetrieveTableReq input = {0};
  input.showId = 3;
  tstrncpy(input.tb, TSDB_INS_TABLE_DATABASES, sizeof(input.tb));
  input.colMaskSet = 1;
  input.colMask[0] = 0x01;
  input.colMask[1] = 0x40;

  int32_t size = tSerializeSRetrieveTableReq(NULL, 0, &input);
  ASSERT_GT(size, 0);
  std::vector<uint8_t> buf(size);
  ASSERT_EQ(tSerializeSRetrieveTableReq(buf.data(), size, &input), size);

  SRetrieveTableReq output = {0};
  ASSERT_EQ(tDeserializeSRetrieveTableReq(buf.data(), size, &output), TSDB_CODE_SUCCESS);
  EXPECT_EQ(output.colMaskSet, 1);
  EXPECT_EQ(memcmp(output.colMask, input.colMask, sizeof(input.colMask)), 0);
}

static int32_t serializeRetrieveTableReqWire(const SRetrieveTableReq& req, void* buf, int32_t bufLen,
                                             bool includeOutputMode, bool includeFilterType, bool includeFilterValue) {
  SEncoder encoder = {0};
  tEncoderInit(&encoder, (uint8_t*)buf, bufLen);
  if (tStartEncode(&encoder) != 0 || tEncodeI64(&encoder, req.showId) != 0 || tEncodeCStr(&encoder, req.db) != 0 ||
      tEncodeCStr(&encoder, req.tb) != 0 || tEncodeCStr(&encoder, req.filterTb) != 0 ||
      tEncodeCStr(&encoder, req.user) != 0 || tEncodeI64(&encoder, req.compactId) != 0 ||
      tEncodeI8(&encoder, req.withFull) != 0 || tEncodeI64(&encoder, req.txnId) != 0) {
    tEncoderClear(&encoder);
    return TSDB_CODE_INVALID_MSG;
  }
  if (includeOutputMode && tEncodeI8(&encoder, req.xnodeDsnOutputMode) != 0) {
    tEncoderClear(&encoder);
    return TSDB_CODE_INVALID_MSG;
  }
  if (includeFilterType && tEncodeI8(&encoder, req.xnodeRetrieveFilterType) != 0) {
    tEncoderClear(&encoder);
    return TSDB_CODE_INVALID_MSG;
  }
  if (includeFilterValue && tEncodeI64(&encoder, req.xnodeRetrieveFilterValue) != 0) {
    tEncoderClear(&encoder);
    return TSDB_CODE_INVALID_MSG;
  }
  tEndEncode(&encoder);
  int32_t size = encoder.pos;
  tEncoderClear(&encoder);
  return size;
}

// A sender that predates the xnode retrieve fields omits them entirely. Such a message must still
// decode -- otherwise every system table retrieve breaks during a rolling upgrade, not just xnode's.
TEST(td_msg_test, retrieve_table_req_xnode_fields_are_optional) {
  struct TruncatedWire {
    const char* name;
    bool        includeOutputMode;
    bool        includeFilterType;
    bool        includeFilterValue;
  } wires[] = {
      {"no xnode fields at all", false, false, false},
      {"output mode only", true, false, false},
      {"output mode and filter type", true, true, false},
  };

  for (const auto& wire : wires) {
    SRetrieveTableReq input = {0};
    input.showId = 11;
    input.compactId = 5;
    input.txnId = 9;
    tstrncpy(input.tb, TSDB_INS_TABLE_XNODE_TASKS, sizeof(input.tb));

    int32_t size = serializeRetrieveTableReqWire(input, NULL, 0, wire.includeOutputMode, wire.includeFilterType,
                                                 wire.includeFilterValue);
    ASSERT_GT(size, 0) << wire.name;
    std::vector<uint8_t> buf(size);
    ASSERT_EQ(serializeRetrieveTableReqWire(input, buf.data(), size, wire.includeOutputMode, wire.includeFilterType,
                                            wire.includeFilterValue),
              size)
        << wire.name;

    // Poison the output so we can tell the decoder actually wrote the defaults.
    SRetrieveTableReq output = {0};
    output.xnodeDsnOutputMode = XNODE_DSN_OUTPUT_ENCRYPTED;
    output.xnodeRetrieveFilterType = XNODE_RETRIEVE_FILTER_ID_EQ;
    output.xnodeRetrieveFilterValue = 123;

    EXPECT_EQ(tDeserializeSRetrieveTableReq(buf.data(), size, &output), TSDB_CODE_SUCCESS) << wire.name;
    EXPECT_EQ(output.showId, 11) << wire.name;
    EXPECT_EQ(output.txnId, 9) << wire.name;
    EXPECT_EQ(output.xnodeDsnOutputMode, XNODE_DSN_OUTPUT_DEFAULT) << wire.name;
    EXPECT_EQ(output.xnodeRetrieveFilterType, XNODE_RETRIEVE_FILTER_NONE) << wire.name;
    EXPECT_EQ(output.xnodeRetrieveFilterValue, 0) << wire.name;
    // Defaults must pass validation, or the tolerant decode buys us nothing.
    EXPECT_EQ(tValidateSRetrieveTableReq(&output), TSDB_CODE_SUCCESS) << wire.name;
  }
}

// The legal combinations matter more than the illegal ones: rejecting a valid request here breaks
// SHOW for every system table, so keep this matrix exhaustive.
TEST(td_msg_test, retrieve_table_req_accepts_valid_xnode_combinations) {
  struct ValidRequest {
    const char* table;
    int8_t      outputMode;
    int8_t      filterType;
    int64_t     filterValue;
  } requests[] = {
      {TSDB_INS_TABLE_XNODE_TASKS, XNODE_DSN_OUTPUT_DEFAULT, XNODE_RETRIEVE_FILTER_NONE, 0},
      {TSDB_INS_TABLE_XNODE_TASKS, XNODE_DSN_OUTPUT_DEFAULT, XNODE_RETRIEVE_FILTER_ID_EQ, 1},
      {TSDB_INS_TABLE_XNODE_TASKS, XNODE_DSN_OUTPUT_DEFAULT, XNODE_RETRIEVE_FILTER_ID_EQ, INT32_MAX},
      {TSDB_INS_TABLE_XNODE_TASKS, XNODE_DSN_OUTPUT_ENCRYPTED, XNODE_RETRIEVE_FILTER_NONE, 0},
      {TSDB_INS_TABLE_XNODE_TASKS, XNODE_DSN_OUTPUT_ENCRYPTED, XNODE_RETRIEVE_FILTER_ID_EQ, 7},
      {TSDB_INS_TABLE_XNODE_JOBS, XNODE_DSN_OUTPUT_DEFAULT, XNODE_RETRIEVE_FILTER_NONE, 0},
      {TSDB_INS_TABLE_XNODE_JOBS, XNODE_DSN_OUTPUT_DEFAULT, XNODE_RETRIEVE_FILTER_TASK_ID_EQ, 1},
      {TSDB_INS_TABLE_XNODE_JOBS, XNODE_DSN_OUTPUT_DEFAULT, XNODE_RETRIEVE_FILTER_TASK_ID_EQ, INT32_MAX},
      {TSDB_INS_TABLE_XNODE_JOBS, XNODE_DSN_OUTPUT_ENCRYPTED, XNODE_RETRIEVE_FILTER_NONE, 0},
      {TSDB_INS_TABLE_XNODE_JOBS, XNODE_DSN_OUTPUT_ENCRYPTED, XNODE_RETRIEVE_FILTER_TASK_ID_EQ, 7},
      {TSDB_INS_TABLE_XNODES, XNODE_DSN_OUTPUT_DEFAULT, XNODE_RETRIEVE_FILTER_NONE, 0},
      {TSDB_INS_TABLE_XNODE_AGENTS, XNODE_DSN_OUTPUT_DEFAULT, XNODE_RETRIEVE_FILTER_NONE, 0},
      // Non-xnode tables: the ordinary SHOW path, which must keep working untouched.
      {TSDB_INS_TABLE_DNODE_VARIABLES, XNODE_DSN_OUTPUT_DEFAULT, XNODE_RETRIEVE_FILTER_NONE, 0},
      {TSDB_INS_TABLE_TABLES, XNODE_DSN_OUTPUT_DEFAULT, XNODE_RETRIEVE_FILTER_NONE, 0},
      {TSDB_INS_TABLE_USERS, XNODE_DSN_OUTPUT_DEFAULT, XNODE_RETRIEVE_FILTER_NONE, 0},
      {"", XNODE_DSN_OUTPUT_DEFAULT, XNODE_RETRIEVE_FILTER_NONE, 0},
  };

  for (const auto& valid : requests) {
    SRetrieveTableReq input = {0};
    tstrncpy(input.tb, valid.table, sizeof(input.tb));
    input.xnodeDsnOutputMode = valid.outputMode;
    input.xnodeRetrieveFilterType = valid.filterType;
    input.xnodeRetrieveFilterValue = valid.filterValue;

    EXPECT_EQ(tValidateSRetrieveTableReq(&input), TSDB_CODE_SUCCESS) << valid.table;

    int32_t size = tSerializeSRetrieveTableReq(NULL, 0, &input);
    ASSERT_GT(size, 0) << valid.table;
    std::vector<uint8_t> buf(size);
    ASSERT_EQ(tSerializeSRetrieveTableReq(buf.data(), size, &input), size) << valid.table;

    SRetrieveTableReq output = {0};
    ASSERT_EQ(tDeserializeSRetrieveTableReq(buf.data(), size, &output), TSDB_CODE_SUCCESS) << valid.table;
    EXPECT_EQ(output.xnodeDsnOutputMode, valid.outputMode) << valid.table;
    EXPECT_EQ(output.xnodeRetrieveFilterType, valid.filterType) << valid.table;
    EXPECT_EQ(output.xnodeRetrieveFilterValue, valid.filterValue) << valid.table;
  }
}

TEST(td_msg_test, retrieve_table_req_rejects_invalid_xnode_combinations) {
  struct InvalidRequest {
    const char* table;
    int8_t      outputMode;
    int8_t      filterType;
    int64_t     filterValue;
  } requests[] = {
      {TSDB_INS_TABLE_XNODE_TASKS, 2, XNODE_RETRIEVE_FILTER_NONE, 0},
      {TSDB_INS_TABLE_XNODE_TASKS, XNODE_DSN_OUTPUT_DEFAULT, 3, 0},
      {TSDB_INS_TABLE_XNODE_TASKS, XNODE_DSN_OUTPUT_DEFAULT, XNODE_RETRIEVE_FILTER_NONE, 1},
      {TSDB_INS_TABLE_XNODE_TASKS, XNODE_DSN_OUTPUT_DEFAULT, XNODE_RETRIEVE_FILTER_ID_EQ, -1},
      {TSDB_INS_TABLE_XNODE_TASKS, XNODE_DSN_OUTPUT_DEFAULT, XNODE_RETRIEVE_FILTER_ID_EQ, (int64_t)INT32_MAX + 1},
      {TSDB_INS_TABLE_XNODE_TASKS, XNODE_DSN_OUTPUT_DEFAULT, XNODE_RETRIEVE_FILTER_TASK_ID_EQ, 1},
      {TSDB_INS_TABLE_XNODE_JOBS, XNODE_DSN_OUTPUT_DEFAULT, XNODE_RETRIEVE_FILTER_ID_EQ, 1},
      {TSDB_INS_TABLE_XNODE_AGENTS, XNODE_DSN_OUTPUT_ENCRYPTED, XNODE_RETRIEVE_FILTER_NONE, 0},
      {TSDB_INS_TABLE_XNODES, XNODE_DSN_OUTPUT_DEFAULT, XNODE_RETRIEVE_FILTER_ID_EQ, 1},
      {TSDB_INS_TABLE_DNODE_VARIABLES, XNODE_DSN_OUTPUT_ENCRYPTED, XNODE_RETRIEVE_FILTER_NONE, 0},
  };

  for (const auto& invalid : requests) {
    SRetrieveTableReq input = {0};
    tstrncpy(input.tb, invalid.table, sizeof(input.tb));
    input.xnodeDsnOutputMode = invalid.outputMode;
    input.xnodeRetrieveFilterType = invalid.filterType;
    input.xnodeRetrieveFilterValue = invalid.filterValue;

    EXPECT_EQ(tValidateSRetrieveTableReq(&input), TSDB_CODE_INVALID_MSG) << invalid.table;
    // Serializing an inconsistent request fails up front, so a well-behaved sender cannot emit one.
    EXPECT_EQ(tSerializeSRetrieveTableReq(NULL, 0, &input), TSDB_CODE_INVALID_MSG) << invalid.table;

    // A hostile sender can still put one on the wire. The codec now decodes it (it no longer
    // second-guesses the payload), so the consumer-side validation is what has to catch it.
    int32_t size = serializeRetrieveTableReqWire(input, NULL, 0, true, true, true);
    ASSERT_GT(size, 0);
    std::vector<uint8_t> buf(size);
    ASSERT_EQ(serializeRetrieveTableReqWire(input, buf.data(), size, true, true, true), size);
    SRetrieveTableReq output = {0};
    ASSERT_EQ(tDeserializeSRetrieveTableReq(buf.data(), size, &output), TSDB_CODE_SUCCESS) << invalid.table;
    EXPECT_EQ(tValidateSRetrieveTableReq(&output), TSDB_CODE_INVALID_MSG) << invalid.table;
  }
}

TEST(td_msg_test, retrieve_table_req_validate_rejects_null) {
  EXPECT_EQ(tValidateSRetrieveTableReq(NULL), TSDB_CODE_INVALID_MSG);
}

TEST(td_msg_test, clone_mixed_stream_management_request_keeps_source_ownership) {
  SStreamMgmtReq source = {};
  source.type = STREAM_MGMT_REQ_TRIGGER_MIXED_ORIGTBL_READER;
  source.cont.pExtOrigTblReaders = taosArrayInit_s(sizeof(SStreamExtOrigTblReaderReq), 0);
  ASSERT_NE(source.cont.pExtOrigTblReaders, nullptr);

  SStreamMgmtReq* clone = nullptr;
  ASSERT_EQ(tCloneSStreamMgmtReq(&source, &clone), TSDB_CODE_SUCCESS);
  ASSERT_NE(clone, nullptr);
  EXPECT_EQ(clone->cont.pReqs, nullptr);
  EXPECT_EQ(clone->cont.pExtOrigTblReaders, nullptr);

  // Freeing the clone must not release the source's empty-but-owned array.
  tFreeSStreamMgmtReq(clone);
  taosMemoryFree(clone);
  EXPECT_EQ(taosArrayGetSize(source.cont.pExtOrigTblReaders), 0);
  tFreeSStreamMgmtReq(&source);
}

static SArray* failMixedRequestArrayDup(const SArray*, __array_item_dup_fn_t) {
  terrno = TSDB_CODE_OUT_OF_MEMORY;
  return nullptr;
}

TEST(td_msg_test, clone_mixed_stream_management_request_failure_keeps_source_ownership) {
  SStreamMgmtReq source = {};
  source.type = STREAM_MGMT_REQ_TRIGGER_MIXED_ORIGTBL_READER;
  source.cont.pReqs = taosArrayInit_s(sizeof(int32_t), 1);
  source.cont.pExtOrigTblReaders = taosArrayInit_s(sizeof(SStreamExtOrigTblReaderReq), 1);
  ASSERT_NE(source.cont.pReqs, nullptr);
  ASSERT_NE(source.cont.pExtOrigTblReaders, nullptr);
  *static_cast<int32_t*>(taosArrayGet(source.cont.pReqs, 0)) = 42;
  auto* external = static_cast<SStreamExtOrigTblReaderReq*>(taosArrayGet(source.cont.pExtOrigTblReaders, 0));
  external->tagCondJson = taosStrdup("{\"device\":1}");
  ASSERT_NE(external->tagCondJson, nullptr);
  external->tagCondLen = strlen(external->tagCondJson);
  SStreamMgmtReq* clone = nullptr;
  {
    Stub stub;
    stub.set(taosArrayDup, failMixedRequestArrayDup);
    EXPECT_EQ(tCloneSStreamMgmtReq(&source, &clone), TSDB_CODE_OUT_OF_MEMORY);
  }
  EXPECT_EQ(clone, nullptr);
  EXPECT_EQ(*static_cast<int32_t*>(taosArrayGet(source.cont.pReqs, 0)), 42);
  EXPECT_EQ(taosArrayGetSize(source.cont.pExtOrigTblReaders), 1);
  EXPECT_STREQ(external->tagCondJson, "{\"device\":1}");
  tFreeSStreamMgmtReq(&source);
}

TEST(tmsgTest, vtable_resolve_response_preserves_empty_strings_and_nulls) {
  SVTableRefResolveRsp source = {};
  source.items = taosArrayInit(6, sizeof(SVTableRefResolveRspItem));
  ASSERT_NE(source.items, nullptr);
  for (int8_t type : {TSDB_DATA_TYPE_BINARY, TSDB_DATA_TYPE_NCHAR}) {
    SVTableRefResolveRspItem item = {};
    item.terminated = true;
    item.nextRef.kind = STREAM_VREF_KIND_TAG;
    item.tagType = type;
    item.tagData = taosStrdup("");
    ASSERT_NE(item.tagData, nullptr);
    ASSERT_NE(taosArrayPush(source.items, &item), nullptr);
    item.tagData = nullptr;
    ASSERT_NE(taosArrayPush(source.items, &item), nullptr);
    const char value[4] = {'x', 0, 0, 0};
    item.tagLen = type == TSDB_DATA_TYPE_BINARY ? 1 : 4;
    item.tagData = static_cast<char*>(taosMemoryMalloc(item.tagLen));
    ASSERT_NE(item.tagData, nullptr);
    memcpy(item.tagData, value, item.tagLen);
    ASSERT_NE(taosArrayPush(source.items, &item), nullptr);
  }
  int32_t size = tSerializeSVTableRefResolveRsp(nullptr, 0, &source);
  ASSERT_GT(size, 0);
  vector<uint8_t> bytes(size);
  ASSERT_EQ(tSerializeSVTableRefResolveRsp(bytes.data(), size, &source), size);
  SVTableRefResolveRsp decoded = {};
  ASSERT_EQ(tDeserializeSVTableRefResolveRsp(bytes.data(), size, &decoded), 0);
  ASSERT_EQ(taosArrayGetSize(decoded.items), 6);
  for (int32_t i = 0; i < 6; ++i) {
    auto* item = static_cast<SVTableRefResolveRspItem*>(taosArrayGet(decoded.items, i));
    EXPECT_EQ(item->tagType, i < 3 ? TSDB_DATA_TYPE_BINARY : TSDB_DATA_TYPE_NCHAR);
    EXPECT_EQ(item->tagLen, i % 3 == 2 ? (i < 3 ? 1 : 4) : 0);
    if (i % 3 != 1) {
      EXPECT_NE(item->tagData, nullptr);
      if (i % 3 == 2 && item->tagData != nullptr) EXPECT_EQ(item->tagData[0], 'x');
    } else {
      EXPECT_EQ(item->tagData, nullptr);
    }
  }
  tFreeSVTableRefResolveRsp(&decoded);
  tFreeSVTableRefResolveRsp(&source);
}

TEST(tmsgTest, vtable_resolve_response_strips_optional_tagcond_tail) {
  // Decoder tolerance test for the optional tagCond tail: rebuild a frame with the SAME item
  // layout but without the extension tail, and verify the decoder accepts it. This is NOT a
  // cross-version compatibility test -- pre-extension frames had a different item layout
  // (3 strings instead of 5) and cannot be decoded by the current format.
  SVTableRefResolveRsp source = {};
  source.items = taosArrayInit(2, sizeof(SVTableRefResolveRspItem));
  ASSERT_NE(source.items, nullptr);
  SVTableRefResolveRspItem item = {};
  item.terminated = true;
  item.nextRef.kind = STREAM_VREF_KIND_COL;
  item.nextRef.hasRef = true;
  item.nextRef.refType = 1;
  strcpy(item.nextRef.refSourceName, "ext_source");
  strcpy(item.nextRef.refTableName, "metrics");
  item.nextRef.tagCondJson = taosStrdup("{\"device\":\"one\"}");
  item.nextRef.tagCondLen = strlen(item.nextRef.tagCondJson);
  ASSERT_NE(taosArrayPush(source.items, &item), nullptr);
  item.nextRef.tagCondJson = nullptr;
  item.nextRef.tagCondLen = 0;
  ASSERT_NE(taosArrayPush(source.items, &item), nullptr);

  int32_t size = tSerializeSVTableRefResolveRsp(nullptr, 0, &source);
  ASSERT_GT(size, 0);
  vector<uint8_t> bytes(size);
  ASSERT_EQ(tSerializeSVTableRefResolveRsp(bytes.data(), size, &source), size);
  SVTableRefResolveRsp decoded = {};
  ASSERT_EQ(tDeserializeSVTableRefResolveRsp(bytes.data(), size, &decoded), 0);
  auto* first = static_cast<SVTableRefResolveRspItem*>(taosArrayGet(decoded.items, 0));
  auto* second = static_cast<SVTableRefResolveRspItem*>(taosArrayGet(decoded.items, 1));
  ASSERT_NE(first, nullptr);
  ASSERT_NE(second, nullptr);
  EXPECT_STREQ(first->nextRef.tagCondJson, "{\"device\":\"one\"}");
  EXPECT_EQ(second->nextRef.tagCondJson, nullptr);
  tFreeSVTableRefResolveRsp(&decoded);

  // Decode the prefix items of the current format, then rebuild a frame without the optional
  // tagCond tail.
  SDecoder decoder = {};
  tDecoderInit(&decoder, bytes.data(), size);
  ASSERT_EQ(tStartDecode(&decoder), 0);
  int32_t count = 0;
  ASSERT_EQ(tDecodeI32(&decoder, &count), 0);
  ASSERT_EQ(count, 2);
  for (int32_t i = 0; i < count; ++i) {
    int32_t value32 = 0;
    int8_t value8 = 0;
    bool flag = false;
    char* value = nullptr;
    ASSERT_EQ(tDecodeI32(&decoder, &value32), 0);
    ASSERT_EQ(tDecodeI8(&decoder, &value8), 0);
    ASSERT_EQ(tDecodeI8(&decoder, &value8), 0);
    ASSERT_EQ(tDecodeBool(&decoder, &flag), 0);
    ASSERT_EQ(tDecodeI8(&decoder, &value8), 0);
    for (int32_t j = 0; j < 5; ++j) ASSERT_EQ(tDecodeCStr(&decoder, &value), 0);
    ASSERT_EQ(tDecodeI8(&decoder, &value8), 0);
    ASSERT_EQ(tDecodeI32(&decoder, &value32), 0);
    EXPECT_EQ(value32, 0);
  }
  int32_t prefixSize = decoder.pos;
  vector<uint8_t> legacy(sizeof(int32_t) + prefixSize);
  memcpy(legacy.data(), &prefixSize, sizeof(prefixSize));
  memcpy(legacy.data() + sizeof(int32_t), decoder.data, prefixSize);

  // An old reader consumes the first extension and skips the new empty-tag
  // tail at tEndDecode. Keep that exact prefix as an old-writer fixture too.
  int8_t extensionVersion = 0;
  ASSERT_EQ(tDecodeI8(&decoder, &extensionVersion), 0);
  ASSERT_EQ(extensionVersion, 1);
  for (int32_t i = 0; i < count; ++i) {
    int32_t length = 0;
    ASSERT_EQ(tDecodeI32(&decoder, &length), 0);
    if (length > 0) {
      uint8_t* value = nullptr;
      uint32_t valueLen = 0;
      ASSERT_EQ(tDecodeBinary(&decoder, &value, &valueLen), 0);
      ASSERT_EQ(valueLen, length);
    }
  }
  int32_t         oldSize = decoder.pos;
  vector<uint8_t> oldFrame(sizeof(int32_t) + oldSize);
  memcpy(oldFrame.data(), &oldSize, sizeof(oldSize));
  memcpy(oldFrame.data() + sizeof(int32_t), decoder.data, oldSize);
  tEndDecode(&decoder);
  tDecoderClear(&decoder);
  ASSERT_EQ(tDeserializeSVTableRefResolveRsp(legacy.data(), legacy.size(), &decoded), 0);
  EXPECT_EQ(taosArrayGetSize(decoded.items), 2);
  EXPECT_EQ(static_cast<SVTableRefResolveRspItem*>(taosArrayGet(decoded.items, 0))->nextRef.tagCondLen, 0);
  tFreeSVTableRefResolveRsp(&decoded);

  ASSERT_EQ(tDeserializeSVTableRefResolveRsp(oldFrame.data(), oldFrame.size(), &decoded), 0);
  EXPECT_STREQ(static_cast<SVTableRefResolveRspItem*>(taosArrayGet(decoded.items, 0))->nextRef.tagCondJson,
               "{\"device\":\"one\"}");
  EXPECT_EQ(static_cast<SVTableRefResolveRspItem*>(taosArrayGet(decoded.items, 1))->tagData, nullptr);
  tFreeSVTableRefResolveRsp(&decoded);

  // An empty-tag flag on a column response is invalid and must not allocate a tag.
  // Use at() instead of back(): GCC 11 -Wstringop-overflow falsely flags back() writes on std::vector.
  ASSERT_FALSE(bytes.empty());
  bytes.at(bytes.size() - 1) = 1;
  EXPECT_LT(tDeserializeSVTableRefResolveRsp(bytes.data(), bytes.size(), &decoded), 0);
  EXPECT_EQ(decoded.items, nullptr);
  bytes.at(bytes.size() - 1) = 0;

  // A truncated extension must fail and release all partially decoded items.
  bytes.pop_back();
  int32_t truncatedSize = bytes.size() - sizeof(int32_t);
  memcpy(bytes.data(), &truncatedSize, sizeof(truncatedSize));
  EXPECT_LT(tDeserializeSVTableRefResolveRsp(bytes.data(), bytes.size(), &decoded), 0);
  EXPECT_EQ(decoded.items, nullptr);
  tFreeSVTableRefResolveRsp(&source);
}

TEST(td_msg_test, explain_correlation_stats_round_trip) {
  SExplainCorrelationStat stats[] = {{.templateId = 3, .inputRows = 5, .calls = 4, .elapsedUs = 12345}};
  SExplainExecInfo info = {};
  info.correlationStatNum = 1;
  info.pCorrelationStats = stats;
  SExplainRsp input = {.numOfPlans = 1, .subplanInfo = &info};
  int32_t size = tSerializeSExplainRsp(nullptr, 0, &input);
  ASSERT_GT(size, 0);
  std::vector<uint8_t> buf(size);
  ASSERT_EQ(tSerializeSExplainRsp(buf.data(), size, &input), size);

  SExplainRsp output = {};
  ASSERT_EQ(tDeserializeSExplainRsp(buf.data(), size, &output), TSDB_CODE_SUCCESS);
  ASSERT_EQ(output.numOfPlans, 1);
  ASSERT_EQ(output.subplanInfo[0].correlationStatNum, 1);
  ASSERT_NE(output.subplanInfo[0].pCorrelationStats, nullptr);
  EXPECT_EQ(output.subplanInfo[0].pCorrelationStats[0].templateId, 3);
  EXPECT_EQ(output.subplanInfo[0].pCorrelationStats[0].inputRows, 5);
  EXPECT_EQ(output.subplanInfo[0].pCorrelationStats[0].calls, 4);
  EXPECT_EQ(output.subplanInfo[0].pCorrelationStats[0].elapsedUs, 12345);
  tFreeSExplainRsp(&output);
}

TEST(td_msg_test, explain_response_accepts_previous_format) {
  uint8_t buf[256] = {};
  SEncoder encoder = {};
  tEncoderInit(&encoder, buf, sizeof(buf));
  ASSERT_EQ(tStartEncode(&encoder), TSDB_CODE_SUCCESS);
  ASSERT_EQ(tEncodeI32(&encoder, 1), TSDB_CODE_SUCCESS);             // numOfPlans
  ASSERT_EQ(tEncodeU64(&encoder, 2), TSDB_CODE_SUCCESS);             // numOfRows
  ASSERT_EQ(tEncodeU32(&encoder, 0), TSDB_CODE_SUCCESS);             // verboseLen
  ASSERT_EQ(tEncodeBinary(&encoder, nullptr, 0), TSDB_CODE_SUCCESS);  // verboseInfo
  // execCreate, execStart, execFirstRow, execLastRow
  for (int32_t i = 0; i < 4; ++i) {
    ASSERT_EQ(tEncodeI64(&encoder, 0), TSDB_CODE_SUCCESS);
  }
  ASSERT_EQ(tEncodeU32(&encoder, 0), TSDB_CODE_SUCCESS);  // execTimes
  // execElapsed, inputWaitElapsed, outputWaitElapsed
  for (int32_t i = 0; i < 3; ++i) {
    ASSERT_EQ(tEncodeI64(&encoder, 0), TSDB_CODE_SUCCESS);
  }
  ASSERT_EQ(tEncodeU64(&encoder, 0), TSDB_CODE_SUCCESS);  // inputRows
  ASSERT_EQ(tEncodeI32(&encoder, 1), TSDB_CODE_SUCCESS);  // vgId
  tEndEncode(&encoder);
  int32_t size = encoder.pos;
  tEncoderClear(&encoder);

  SExplainRsp output = {};
  ASSERT_EQ(tDeserializeSExplainRsp(buf, size, &output), TSDB_CODE_SUCCESS);
  ASSERT_EQ(output.numOfPlans, 1);
  EXPECT_EQ(output.subplanInfo[0].numOfRows, 2);
  EXPECT_EQ(output.subplanInfo[0].correlationStatNum, 0);
  EXPECT_EQ(output.subplanInfo[0].pCorrelationStats, nullptr);
  tFreeSExplainRsp(&output);
}

TEST(td_msg_test, explain_response_rejects_negative_plan_count) {
  uint8_t buf[32] = {};
  SEncoder encoder = {};
  tEncoderInit(&encoder, buf, sizeof(buf));
  ASSERT_EQ(tStartEncode(&encoder), TSDB_CODE_SUCCESS);
  ASSERT_EQ(tEncodeI32(&encoder, -1), TSDB_CODE_SUCCESS);
  tEndEncode(&encoder);
  int32_t size = encoder.pos;
  tEncoderClear(&encoder);

  SExplainRsp output = {};
  EXPECT_EQ(tDeserializeSExplainRsp(buf, size, &output), TSDB_CODE_INVALID_MSG);
  tFreeSExplainRsp(&output);
}

TEST(td_msg_test, explain_response_rejects_negative_buffer_length) {
  uint8_t buf[8] = {};
  SExplainRsp output = {};
  EXPECT_EQ(tDeserializeSExplainRsp(buf, -1, &output), TSDB_CODE_INVALID_MSG);
  tFreeSExplainRsp(&output);
}

TEST(td_msg_test, explain_response_rejects_plan_count_exceeding_payload) {
  uint8_t buf[32] = {};
  SEncoder encoder = {};
  tEncoderInit(&encoder, buf, sizeof(buf));
  ASSERT_EQ(tStartEncode(&encoder), TSDB_CODE_SUCCESS);
  ASSERT_EQ(tEncodeI32(&encoder, 2), TSDB_CODE_SUCCESS);
  tEndEncode(&encoder);
  int32_t size = encoder.pos;
  tEncoderClear(&encoder);

  SExplainRsp output = {};
  EXPECT_EQ(tDeserializeSExplainRsp(buf, size, &output), TSDB_CODE_INVALID_MSG);
  EXPECT_EQ(output.subplanInfo, nullptr);
  tFreeSExplainRsp(&output);
}

TEST(td_msg_test, explain_response_rejects_verbose_length_mismatch) {
  uint8_t buf[128] = {};
  SEncoder encoder = {};
  tEncoderInit(&encoder, buf, sizeof(buf));
  ASSERT_EQ(tStartEncode(&encoder), TSDB_CODE_SUCCESS);
  ASSERT_EQ(tEncodeI32(&encoder, 1), TSDB_CODE_SUCCESS);
  ASSERT_EQ(tEncodeU64(&encoder, 0), TSDB_CODE_SUCCESS);
  ASSERT_EQ(tEncodeU32(&encoder, 2), TSDB_CODE_SUCCESS);
  uint8_t actual[] = {1};
  ASSERT_EQ(tEncodeBinary(&encoder, actual, sizeof(actual)), TSDB_CODE_SUCCESS);
  ASSERT_EQ(tEncodeI64(&encoder, 0), TSDB_CODE_SUCCESS);
  ASSERT_EQ(tEncodeI64(&encoder, 0), TSDB_CODE_SUCCESS);
  ASSERT_EQ(tEncodeI64(&encoder, 0), TSDB_CODE_SUCCESS);
  ASSERT_EQ(tEncodeI64(&encoder, 0), TSDB_CODE_SUCCESS);
  ASSERT_EQ(tEncodeU32(&encoder, 0), TSDB_CODE_SUCCESS);
  ASSERT_EQ(tEncodeI64(&encoder, 0), TSDB_CODE_SUCCESS);
  ASSERT_EQ(tEncodeI64(&encoder, 0), TSDB_CODE_SUCCESS);
  ASSERT_EQ(tEncodeI64(&encoder, 0), TSDB_CODE_SUCCESS);
  ASSERT_EQ(tEncodeU64(&encoder, 0), TSDB_CODE_SUCCESS);
  ASSERT_EQ(tEncodeI32(&encoder, 0), TSDB_CODE_SUCCESS);
  tEndEncode(&encoder);
  int32_t size = encoder.pos;
  tEncoderClear(&encoder);
  ASSERT_GE(size, 80);

  SExplainRsp output = {};
  EXPECT_EQ(tDeserializeSExplainRsp(buf, size, &output), TSDB_CODE_INVALID_MSG);
  tFreeSExplainRsp(&output);
}

/* The CONNECT request is the authentication step itself, so it is decoded on the mnode worker's
 * stack before any credential is examined. Its app/db/user/passwd/sVer/token fields are fixed
 * arrays in SConnectReq, and the decoder must never copy more than the destination holds. */
static int32_t encodeConnectBody(uint8_t *buf, int32_t cap, const char *app, uint32_t appLen,
                                 bool zeroLenSaslToken = false) {
  char    passwd[TSDB_PASSWORD_LEN + 1] = {0};
  uint8_t signature[20] = {0};
  /* the client stores a NUL-terminated password in a TSDB_PASSWORD_LEN byte array */
  strncpy(passwd, "passwd", TSDB_PASSWORD_LEN - 1);

  SEncoder encoder = {0};
  tEncoderInit(&encoder, buf, cap);
  int32_t code = tStartEncode(&encoder);
  if (code < 0) goto _exit;
  if ((code = tEncodeI8(&encoder, 0)) < 0) goto _exit;
  if ((code = tEncodeI32(&encoder, 1234)) < 0) goto _exit;
  if ((code = tEncodeCStrWithLen(&encoder, app, appLen)) < 0) goto _exit;
  if ((code = tEncodeCStr(&encoder, "db")) < 0) goto _exit;
  if ((code = tEncodeCStr(&encoder, "user")) < 0) goto _exit;
  if ((code = tEncodeCStrWithLen(&encoder, passwd, TSDB_PASSWORD_LEN)) < 0) goto _exit;
  if ((code = tEncodeI64(&encoder, 1)) < 0) goto _exit;
  if ((code = tEncodeCStr(&encoder, "3.4.1.6")) < 0) goto _exit;
  if ((code = tEncodeI32(&encoder, 0)) < 0) goto _exit;
  if ((code = tEncodeCStr(&encoder, "")) < 0) goto _exit;
  if ((code = tEncodeI64(&encoder, 2)) < 0) goto _exit;
  if ((code = tEncodeBinary(&encoder, signature, sizeof(signature))) < 0) goto _exit;
  /* saslToken is a fixed-size array used as a NUL-terminated C string, so the wire payload must
   * carry the terminator: the legal encodings are a normal token or an empty string (wireLen
   * 1 + '\0'). zeroLenSaslToken emits the malformed wireLen-0 form that the decoder must refuse. */
  if (zeroLenSaslToken) {
    if ((code = tEncodeBinary(&encoder, nullptr, 0)) < 0) goto _exit;
  } else {
    if ((code = tEncodeCStr(&encoder, "")) < 0) goto _exit;
  }
  tEndEncode(&encoder);
  code = encoder.pos;

_exit:
  tEncoderClear(&encoder);
  return code;
}

TEST(td_msg_test, connect_req_rejects_app_that_does_not_fit) {
  /* TSDB_APP_NAME_LEN characters plus the NUL terminator cannot fit SConnectReq.app */
  std::vector<char> app(TSDB_APP_NAME_LEN + 1, 'A');
  app[TSDB_APP_NAME_LEN] = '\0';
  std::vector<uint8_t> buf(4096);
  int32_t bodyLen = encodeConnectBody(buf.data(), (int32_t)buf.size(), app.data(), TSDB_APP_NAME_LEN);
  ASSERT_GT(bodyLen, 0);

  SConnectReq req = {0};
  EXPECT_EQ(tDeserializeSConnectReq(buf.data(), bodyLen, &req), TSDB_CODE_INVALID_MSG);
}

TEST(td_msg_test, connect_req_rejects_oversized_app) {
  /* the reported attack: a several KiB app string inside a matching frame */
  const int32_t     appLen = 3000;
  std::vector<char> app(appLen + 1, 'A');
  app[appLen] = '\0';
  std::vector<uint8_t> buf(8192);
  int32_t bodyLen = encodeConnectBody(buf.data(), (int32_t)buf.size(), app.data(), appLen);
  ASSERT_GT(bodyLen, 0);

  SConnectReq req = {0};
  EXPECT_EQ(tDeserializeSConnectReq(buf.data(), bodyLen, &req), TSDB_CODE_INVALID_MSG);
}

TEST(td_msg_test, connect_req_accepts_app_that_fits) {
  std::vector<char> app(TSDB_APP_NAME_LEN, 'A');
  app[TSDB_APP_NAME_LEN - 1] = '\0';
  std::vector<uint8_t> buf(4096);
  int32_t bodyLen = encodeConnectBody(buf.data(), (int32_t)buf.size(), app.data(),
                                      TSDB_APP_NAME_LEN - 1);
  ASSERT_GT(bodyLen, 0);

  SConnectReq req = {0};
  ASSERT_EQ(tDeserializeSConnectReq(buf.data(), bodyLen, &req), TSDB_CODE_SUCCESS);
  EXPECT_STREQ(req.app, app.data());
  EXPECT_STREQ(req.db, "db");
  EXPECT_STREQ(req.user, "user");
  EXPECT_STREQ(req.sVer, "3.4.1.6");
  /* passwd is encoded with tEncodeCStrWithLen(x, TSDB_PASSWORD_LEN) by tSerializeSConnectReq,
   * i.e. one byte more than the field holds; that historical encoding must keep working. */
  EXPECT_STREQ(req.passwd, "passwd");
}

TEST(td_msg_test, connect_req_rejects_zero_length_sasl_token) {
  /* A zero-length saslToken prefix leaves the decoder with a one-past-end pointer when the field
   * is last in the message, so the frame must be refused before anything is copied from it. */
  std::vector<char> app(TSDB_APP_NAME_LEN, 'A');
  app[TSDB_APP_NAME_LEN - 1] = '\0';
  std::vector<uint8_t> buf(4096);
  int32_t bodyLen = encodeConnectBody(buf.data(), (int32_t)buf.size(), app.data(),
                                      TSDB_APP_NAME_LEN - 1, true);
  ASSERT_GT(bodyLen, 0);

  SConnectReq req = {0};
  EXPECT_EQ(tDeserializeSConnectReq(buf.data(), bodyLen, &req), TSDB_CODE_INVALID_MSG);
}

TEST(td_msg_test, connect_req_roundtrip) {
  SConnectReq req = {0};
  req.connType = 0;
  req.pid = 42;
  tstrncpy(req.app, "taosdatashell", sizeof(req.app));
  tstrncpy(req.db, "mydb", sizeof(req.db));
  tstrncpy(req.user, "root", sizeof(req.user));
  tstrncpy(req.passwd, "taosdata", sizeof(req.passwd));
  tstrncpy(req.token, "token", sizeof(req.token));
  tstrncpy(req.sVer, "3.4.1.6", sizeof(req.sVer));

  int32_t size = tSerializeSConnectReq(NULL, 0, &req);
  ASSERT_GT(size, 0);
  std::vector<uint8_t> buf(size);
  ASSERT_EQ(tSerializeSConnectReq(buf.data(), size, &req), size);

  SConnectReq decoded = {0};
  ASSERT_EQ(tDeserializeSConnectReq(buf.data(), size, &decoded), TSDB_CODE_SUCCESS);
  EXPECT_EQ(decoded.pid, 42);
  EXPECT_STREQ(decoded.app, "taosdatashell");
  EXPECT_STREQ(decoded.db, "mydb");
  EXPECT_STREQ(decoded.user, "root");
  EXPECT_STREQ(decoded.passwd, "taosdata");
  EXPECT_STREQ(decoded.token, "token");
  EXPECT_STREQ(decoded.sVer, "3.4.1.6");
}

// The xnode and anode create requests carry url/user/pass as an explicit i32 length next
// to a length-prefixed blob. The mnode handlers memcpy exactly the declared number of
// bytes into a buffer of that size and then read the result with strlen/%s, so the
// terminator has to sit inside the declared range: a blob whose last byte is not '\0', or
// one that is longer than the declared length, must be refused.

struct SBlobOnWire {
  int32_t lenFieldOff;  // the i32 the decoder compares the blob length against
  int32_t payloadOff;   // first payload byte
  int32_t binLen;       // real payload size, taken from the varint prefix
};

static int32_t readWireI32(const uint8_t* p) {
  int32_t value = 0;
  memcpy(&value, p, sizeof(value));
  return value;
}

static void writeWireI32(uint8_t* p, int32_t value) { memcpy(p, &value, sizeof(value)); }

// A blob is wire-encoded as <i32 length><varint length><bytes>, so for every value used
// here (< 128 bytes) the two lengths sit exactly five bytes ahead of the payload. Locate
// the triple by its payload text and confirm the two lengths agree before trusting it.
static bool findBlobOnWire(const std::vector<uint8_t>& frame, const char* value, SBlobOnWire* pOut) {
  const int32_t valueLen = static_cast<int32_t>(strlen(value));
  for (size_t i = 5; i + static_cast<size_t>(valueLen) <= frame.size(); ++i) {
    if (memcmp(frame.data() + i, value, static_cast<size_t>(valueLen)) != 0) {
      continue;
    }
    const int32_t binLen = frame[i - 1];
    if (readWireI32(frame.data() + i - 5) != binLen) {
      continue;
    }
    pOut->lenFieldOff = static_cast<int32_t>(i) - 5;
    pOut->payloadOff = static_cast<int32_t>(i);
    pOut->binLen = binLen;
    return true;
  }
  return false;
}

TEST(td_msg_test, create_anode_req_rejects_url_that_is_not_a_c_string) {
  const char* url = "http://localhost:6041";

  SMCreateAnodeReq req = {0};
  req.urlLen = static_cast<int32_t>(strlen(url)) + 1;
  req.url = (char*)taosMemoryCalloc(1, req.urlLen);
  ASSERT_NE(req.url, nullptr);
  tstrncpy(req.url, url, req.urlLen);

  const int32_t size = tSerializeSMCreateAnodeReq(NULL, 0, &req);
  ASSERT_GT(size, 0);
  std::vector<uint8_t> honest(size);
  ASSERT_EQ(tSerializeSMCreateAnodeReq(honest.data(), size, &req), size);

  SBlobOnWire blob = {0};
  ASSERT_TRUE(findBlobOnWire(honest, url, &blob));
  EXPECT_EQ(blob.binLen, req.urlLen);

  SMCreateAnodeReq decoded = {0};
  ASSERT_EQ(tDeserializeSMCreateAnodeReq(honest.data(), size, &decoded), TSDB_CODE_SUCCESS);
  ASSERT_NE(decoded.url, nullptr);
  EXPECT_EQ(decoded.urlLen, req.urlLen);
  EXPECT_STREQ(decoded.url, url);
  tFreeSMCreateAnodeReq(&decoded);

  // Declared length one byte short of the blob: the terminator is the extra byte at index
  // declaredLen, just outside the declaredLen bytes the handler copies, so the copy would
  // not be a C string.
  std::vector<uint8_t> inflated = honest;
  writeWireI32(inflated.data() + blob.lenFieldOff, req.urlLen - 1);
  decoded = SMCreateAnodeReq{0};
  EXPECT_EQ(tDeserializeSMCreateAnodeReq(inflated.data(), size, &decoded), TSDB_CODE_INVALID_MSG);
  EXPECT_EQ(decoded.url, nullptr);

  // As long as declared, but the blob ends with a non-terminator byte.
  std::vector<uint8_t> unterminated = honest;
  unterminated[blob.payloadOff + blob.binLen - 1] = 'X';
  decoded = SMCreateAnodeReq{0};
  EXPECT_EQ(tDeserializeSMCreateAnodeReq(unterminated.data(), size, &decoded), TSDB_CODE_INVALID_MSG);
  EXPECT_EQ(decoded.url, nullptr);

  // Shorter than declared: the handler's memcpy would read past the blob.
  std::vector<uint8_t> truncated = honest;
  writeWireI32(truncated.data() + blob.lenFieldOff, req.urlLen + 16);
  decoded = SMCreateAnodeReq{0};
  EXPECT_EQ(tDeserializeSMCreateAnodeReq(truncated.data(), size, &decoded), TSDB_CODE_INVALID_MSG);
  EXPECT_EQ(decoded.url, nullptr);

  tFreeSMCreateAnodeReq(&req);
}

TEST(td_msg_test, create_xnode_req_rejects_url_user_pass_that_are_not_c_strings) {
  const char* url = "http://localhost:6041";
  const char* user = "xnodeuser";
  const char* pass = "xnodepassword";

  SMCreateXnodeReq req = {0};
  req.urlLen = static_cast<int32_t>(strlen(url)) + 1;
  req.url = (char*)taosMemoryCalloc(1, req.urlLen);
  ASSERT_NE(req.url, nullptr);
  tstrncpy(req.url, url, req.urlLen);
  req.userLen = static_cast<int32_t>(strlen(user)) + 1;
  req.user = (char*)taosMemoryCalloc(1, req.userLen);
  ASSERT_NE(req.user, nullptr);
  tstrncpy(req.user, user, req.userLen);
  req.passLen = static_cast<int32_t>(strlen(pass)) + 1;
  req.pass = (char*)taosMemoryCalloc(1, req.passLen);
  ASSERT_NE(req.pass, nullptr);
  tstrncpy(req.pass, pass, req.passLen);

  const int32_t size = tSerializeSMCreateXnodeReq(NULL, 0, &req);
  ASSERT_GT(size, 0);
  std::vector<uint8_t> honest(size);
  ASSERT_EQ(tSerializeSMCreateXnodeReq(honest.data(), size, &req), size);

  SBlobOnWire blobs[3] = {};
  ASSERT_TRUE(findBlobOnWire(honest, url, &blobs[0]));
  ASSERT_TRUE(findBlobOnWire(honest, user, &blobs[1]));
  ASSERT_TRUE(findBlobOnWire(honest, pass, &blobs[2]));

  SMCreateXnodeReq decoded = {0};
  ASSERT_EQ(tDeserializeSMCreateXnodeReq(honest.data(), size, &decoded), TSDB_CODE_SUCCESS);
  EXPECT_STREQ(decoded.url, url);
  EXPECT_STREQ(decoded.user, user);
  EXPECT_STREQ(decoded.pass, pass);
  tFreeSMCreateXnodeReq(&decoded);

  const int32_t declaredLen[3] = {req.urlLen, req.userLen, req.passLen};
  const char*   fieldName[3] = {"url", "user", "pass"};
  for (int32_t i = 0; i < 3; ++i) {
    // One byte short of the blob: the terminator falls outside the copied range.
    std::vector<uint8_t> inflated = honest;
    writeWireI32(inflated.data() + blobs[i].lenFieldOff, declaredLen[i] - 1);
    decoded = SMCreateXnodeReq{0};
    EXPECT_EQ(tDeserializeSMCreateXnodeReq(inflated.data(), size, &decoded), TSDB_CODE_INVALID_MSG) << fieldName[i];

    // As long as declared, but the blob ends with a non-terminator byte.
    std::vector<uint8_t> unterminated = honest;
    unterminated[blobs[i].payloadOff + blobs[i].binLen - 1] = 'X';
    decoded = SMCreateXnodeReq{0};
    EXPECT_EQ(tDeserializeSMCreateXnodeReq(unterminated.data(), size, &decoded), TSDB_CODE_INVALID_MSG)
        << fieldName[i];
  }

  tFreeSMCreateXnodeReq(&req);
}

// The CREATE XNODE TASK / AGENT handlers return on a decode failure without calling the request's
// free helper (mndProcessCreateXnodeTaskReq / mndProcessCreateXnodeAgentReq both do
// `TAOS_RETURN(code)`), so the decoder has to release what it already allocated. An absent
// mandatory field is the reachable trigger: the NULL guard fires only after the fields decoded
// ahead of it were allocated. A rejected decode leaves the request empty, which is assertable
// without a leak checker.
TEST(td_msg_test, create_xnode_task_req_releases_partial_decode_on_error) {
  SMCreateXnodeTaskReq req = {0};
  const char          *sql = "create xnode task";
  req.xnodeId = 7;
  req.sqlLen = static_cast<int32_t>(strlen(sql));
  req.sql = static_cast<char *>(taosMemoryCalloc(1, req.sqlLen));
  ASSERT_NE(req.sql, nullptr);
  memcpy(req.sql, sql, req.sqlLen);
  req.source = xCreateClonedTaskSource(XNODE_TASK_SOURCE_DSN, (int32_t)strlen("source-dsn"), (char *)"source-dsn");
  req.sink = xCreateClonedTaskSink(XNODE_TASK_SINK_DSN, (int32_t)strlen("sink-dsn"), (char *)"sink-dsn");
  // name stays NULL: the wire carries a zero length and the decoder rejects the request.

  const int32_t size = tSerializeSMCreateXnodeTaskReq(NULL, 0, &req);
  ASSERT_GT(size, 0);
  std::vector<uint8_t> frame(size);
  ASSERT_EQ(tSerializeSMCreateXnodeTaskReq(frame.data(), size, &req), size);
  tFreeSMCreateXnodeTaskReq(&req);

  SMCreateXnodeTaskReq decoded = {0};
  EXPECT_EQ(tDeserializeSMCreateXnodeTaskReq(frame.data(), size, &decoded), TSDB_CODE_MND_XNODE_INVALID_MSG);
  EXPECT_EQ(decoded.sql, nullptr);
  EXPECT_EQ(decoded.name.ptr, nullptr);
  EXPECT_EQ(decoded.source.cstr.ptr, nullptr);
  EXPECT_EQ(decoded.sink.cstr.ptr, nullptr);
}

TEST(td_msg_test, create_xnode_agent_req_releases_partial_decode_on_error) {
  SMCreateXnodeAgentReq req = {0};
  const char           *sql = "create xnode agent";
  req.sqlLen = static_cast<int32_t>(strlen(sql));
  req.sql = static_cast<char *>(taosMemoryCalloc(1, req.sqlLen));
  ASSERT_NE(req.sql, nullptr);
  memcpy(req.sql, sql, req.sqlLen);
  // name stays NULL, so the decoder rejects the request after sql was allocated.

  const int32_t size = tSerializeSMCreateXnodeAgentReq(NULL, 0, &req);
  ASSERT_GT(size, 0);
  std::vector<uint8_t> frame(size);
  ASSERT_EQ(tSerializeSMCreateXnodeAgentReq(frame.data(), size, &req), size);
  tFreeSMCreateXnodeAgentReq(&req);

  SMCreateXnodeAgentReq decoded = {0};
  EXPECT_EQ(tDeserializeSMCreateXnodeAgentReq(frame.data(), size, &decoded), TSDB_CODE_MND_XNODE_INVALID_MSG);
  EXPECT_EQ(decoded.sql, nullptr);
  EXPECT_EQ(decoded.name.ptr, nullptr);
}

// Mirrors tSerializeSBatchReq's layout but lets the caller declare an msgLen that disagrees with
// the embedded binary, which is what a hostile TDMT_SND_BATCH_META frame does.
static std::vector<uint8_t> buildBatchReqFrame(int32_t num, int32_t declaredMsgLen, const std::string &payload) {
  auto encodeBody = [&](uint8_t *buf, int32_t bufLen) -> int32_t {
    SEncoder encoder = {0};
    tEncoderInit(&encoder, buf, static_cast<uint32_t>(bufLen));
    EXPECT_EQ(tStartEncode(&encoder), 0);
    EXPECT_EQ(tEncodeI32(&encoder, num), 0);
    for (int32_t i = 0; i < num; ++i) {
      EXPECT_EQ(tEncodeI32(&encoder, i), 0);
      EXPECT_EQ(tEncodeI32(&encoder, TDMT_MND_GET_STREAM_PROGRESS), 0);
      EXPECT_EQ(tEncodeI32(&encoder, declaredMsgLen), 0);
      EXPECT_EQ(tEncodeBinary(&encoder, reinterpret_cast<const uint8_t *>(payload.data()),
                              static_cast<uint32_t>(payload.size())),
                0);
    }
    tEndEncode(&encoder);
    const int32_t len = static_cast<int32_t>(encoder.pos);
    tEncoderClear(&encoder);
    return len;
  };

  const int32_t bodyLen = encodeBody(nullptr, 0);
  // tDeserializeSBatchReq skips sizeof(SMsgHead) and writes the header back, so the frame needs
  // room for it and must be writable.
  std::vector<uint8_t> frame(sizeof(SMsgHead) + bodyLen, 0);
  encodeBody(frame.data() + sizeof(SMsgHead), bodyLen);
  return frame;
}

TEST(td_msg_test, batch_req_with_zero_messages_yields_no_message_array) {
  // A well-formed frame declaring num <= 0 decodes successfully with pMsgs == NULL. Callers must
  // therefore check the array before indexing it - smDispatchStreamTriggerRsp used to read
  // TARRAY_DATA(pMsgs) unconditionally and segfaulted the whole taosd process.
  std::vector<uint8_t> frame = buildBatchReqFrame(0, 0, "");

  SBatchReq decoded = {0};
  decoded.header.vgId = SNODE_HANDLE;
  EXPECT_EQ(tDeserializeSBatchReq(frame.data(), static_cast<int32_t>(frame.size()), &decoded), 0);
  EXPECT_EQ(decoded.pMsgs, nullptr);
  EXPECT_EQ(taosArrayGetSize(decoded.pMsgs), 0u);
  taosArrayDestroyEx(decoded.pMsgs, tFreeSBatchReqMsg);
}

TEST(td_msg_test, batch_req_rejects_msg_len_larger_than_embedded_binary) {
  // msgLen is an independent wire integer, while msg is sized by the embedded binary. Consumers
  // decode msg bounded by msgLen, so a larger msgLen reads past the heap allocation.
  const std::string    payload = "stream-progress-payload";
  std::vector<uint8_t> frame =
      buildBatchReqFrame(1, static_cast<int32_t>(payload.size()) + 4096, payload);

  SBatchReq decoded = {0};
  decoded.header.vgId = SNODE_HANDLE;
  EXPECT_EQ(tDeserializeSBatchReq(frame.data(), static_cast<int32_t>(frame.size()), &decoded),
            TSDB_CODE_INVALID_MSG);
  taosArrayDestroyEx(decoded.pMsgs, tFreeSBatchReqMsg);
}

TEST(td_msg_test, batch_req_rejects_negative_msg_len) {
  const std::string    payload = "stream-progress-payload";
  std::vector<uint8_t> frame = buildBatchReqFrame(1, -1, payload);

  SBatchReq decoded = {0};
  decoded.header.vgId = SNODE_HANDLE;
  EXPECT_EQ(tDeserializeSBatchReq(frame.data(), static_cast<int32_t>(frame.size()), &decoded),
            TSDB_CODE_INVALID_MSG);
  taosArrayDestroyEx(decoded.pMsgs, tFreeSBatchReqMsg);
}

TEST(td_msg_test, batch_req_accepts_msg_len_matching_embedded_binary) {
  const std::string    payload = "stream-progress-payload";
  std::vector<uint8_t> frame = buildBatchReqFrame(1, static_cast<int32_t>(payload.size()), payload);

  SBatchReq decoded = {0};
  decoded.header.vgId = SNODE_HANDLE;
  ASSERT_EQ(tDeserializeSBatchReq(frame.data(), static_cast<int32_t>(frame.size()), &decoded), 0);
  ASSERT_EQ(taosArrayGetSize(decoded.pMsgs), 1u);
  SBatchMsg *pMsg = static_cast<SBatchMsg *>(taosArrayGet(decoded.pMsgs, 0));
  ASSERT_NE(pMsg, nullptr);
  EXPECT_EQ(pMsg->msgIdx, 0);
  EXPECT_EQ(pMsg->msgType, TDMT_MND_GET_STREAM_PROGRESS);
  EXPECT_EQ(pMsg->msgLen, static_cast<int32_t>(payload.size()));
  ASSERT_NE(pMsg->msg, nullptr);
  EXPECT_EQ(memcmp(pMsg->msg, payload.data(), payload.size()), 0);
  taosArrayDestroyEx(decoded.pMsgs, tFreeSBatchReqMsg);
}

TEST(td_msg_test, cfg_dnode_req_round_trips_alter_type) {
  // The dnode re-runs cfgCheckRangeForDynUpdate with this alterType, so it has to survive the
  // round trip: CFG_ALTER_DNODE is what forbids changing a global item on a single dnode.
  SDCfgDnodeReq req = {0};
  tstrncpy(req.config, "supportVnodes", sizeof(req.config));
  tstrncpy(req.value, "0", sizeof(req.value));
  req.version = 7;
  req.alterType = CFG_ALTER_DNODE;

  const int32_t size = tSerializeSDCfgDnodeReq(NULL, 0, &req);
  ASSERT_GT(size, 0);
  std::vector<uint8_t> frame(size);
  ASSERT_EQ(tSerializeSDCfgDnodeReq(frame.data(), size, &req), size);

  SDCfgDnodeReq decoded = {0};
  ASSERT_EQ(tDeserializeSDCfgDnodeReq(frame.data(), size, &decoded), 0);
  EXPECT_STREQ(decoded.config, "supportVnodes");
  EXPECT_STREQ(decoded.value, "0");
  EXPECT_EQ(decoded.version, 7);
  EXPECT_EQ(decoded.alterType, CFG_ALTER_DNODE);
}

TEST(td_msg_test, cfg_dnode_req_defaults_alter_type_for_pre_upgrade_frame) {
  // A pre-upgrade mnode omits the alterType tail field. The decoder must default to the
  // permissive CFG_ALTER_ALL_DNODES so a rolling upgrade does not start refusing global alters.
  const char *config = "clsRefreshInterval";
  const char *value = "20";

  auto encodeLegacy = [&](uint8_t *buf, int32_t bufLen) -> int32_t {
    SEncoder encoder = {0};
    tEncoderInit(&encoder, buf, static_cast<uint32_t>(bufLen));
    EXPECT_EQ(tStartEncode(&encoder), 0);
    EXPECT_EQ(tEncodeI32(&encoder, 3), 0);
    EXPECT_EQ(tEncodeCStr(&encoder, config), 0);
    EXPECT_EQ(tEncodeCStr(&encoder, value), 0);
    tEndEncode(&encoder);
    const int32_t len = static_cast<int32_t>(encoder.pos);
    tEncoderClear(&encoder);
    return len;
  };

  const int32_t size = encodeLegacy(nullptr, 0);
  ASSERT_GT(size, 0);
  std::vector<uint8_t> frame(size);
  ASSERT_EQ(encodeLegacy(frame.data(), size), size);

  SDCfgDnodeReq decoded = {0};
  ASSERT_EQ(tDeserializeSDCfgDnodeReq(frame.data(), size, &decoded), 0);
  EXPECT_STREQ(decoded.config, config);
  EXPECT_STREQ(decoded.value, value);
  EXPECT_EQ(decoded.version, 3);
  EXPECT_EQ(decoded.alterType, CFG_ALTER_ALL_DNODES);
}

TEST(td_msg_test, msg_type_validity_bounds_segment_and_sequence) {
  // TMSG_INDEX(type) is tMsgDict[(type & 0xff00) >> 8] + (type & 0xff). The segment code comes
  // straight off the wire (0..255) while tMsgDict has one entry per defined segment, so dnode
  // dispatch must reject anything tmsgIsValid() rejects before indexing its handler tables.
  const int32_t numOfSegments = TMSG_SEG_CODE(TDMT_MAX_MSG_MIN);
  ASSERT_GT(numOfSegments, 0);
  ASSERT_LT(numOfSegments, 256);

  // First segment code past the last defined one, and a far-out segment code.
  EXPECT_FALSE(tmsgIsValid(static_cast<tmsg_t>(numOfSegments << 8)));
  EXPECT_FALSE(tmsgIsValid(static_cast<tmsg_t>(0xFF01)));

  // Defined request and response types stay valid.
  EXPECT_TRUE(tmsgIsValid(TDMT_DND_CONFIG_DNODE));
  EXPECT_TRUE(tmsgIsValid(TDMT_DND_CREATE_SNODE));
  EXPECT_TRUE(tmsgIsValid(TDMT_MND_STREAM_HEARTBEAT_RSP));

  // A sequence byte past the end of a defined segment is rejected too.
  const tmsg_t pastDndSegment = static_cast<tmsg_t>(TDMT_DND_MSG_MAX);
  ASSERT_EQ(TMSG_SEG_CODE(pastDndSegment), TMSG_SEG_CODE(TDMT_DND_CONFIG_DNODE));
  EXPECT_FALSE(tmsgIsValid(pastDndSegment));
}

// ============================================================================
// Regression tests for the bounded TMQ ask-ep response decoder (TD-SEC entry 245,
// TDMT_MND_TMQ_ASK_EP_RSP). tDecodeSMqAskEpRsp must reject oversized topic/db/fqdn
// strings, truncated bodies, invalid ep sets and bogus counts without any
// out-of-bounds read or write.
// ============================================================================

namespace {

// Hand-rolled legacy wire writer mirroring tcoding.h so tests can forge arbitrary
// byte streams (a malicious server may send anything; the encoders have no limits).
struct LegacyEnc {
  std::vector<uint8_t> v;

  void varu64(uint64_t val) {
    while (val >= 0x80) {
      v.push_back((uint8_t)(val | 0x80));
      val >>= 7;
    }
    v.push_back((uint8_t)val);
  }
  void str(const char* s) {
    varu64(strlen(s));
    v.insert(v.end(), s, s + strlen(s));
  }
  void i32(int32_t val) {
    uint32_t z = ZIGZAGE(int32_t, val);
    v.push_back((uint8_t)(z & 0xff));
    v.push_back((uint8_t)((z >> 8) & 0xff));
    v.push_back((uint8_t)((z >> 16) & 0xff));
    v.push_back((uint8_t)((z >> 24) & 0xff));
  }
  void i64(int64_t val) {
    uint64_t z = ZIGZAGE(int64_t, val);
    for (int32_t i = 0; i < 8; i++) {
      v.push_back((uint8_t)((z >> (8 * i)) & 0xff));
    }
  }
  void i8(int8_t val) { v.push_back((uint8_t)val); }
  void u16(uint16_t val) {
    v.push_back((uint8_t)(val & 0xff));
    v.push_back((uint8_t)(val >> 8));
  }
  void allEps(const char* fqdn) {
    for (int32_t i = 0; i < TSDB_MAX_REPLICA; i++) {
      u16(6030);
      str(fqdn);
    }
  }
};

}  // namespace

TEST(td_msg_test, askep_rsp_decode_roundtrip) {
  SMqSubVgEp vgEp = {0};
  vgEp.vgId = 3;
  vgEp.offset = 42;
  vgEp.epSet.inUse = 0;
  vgEp.epSet.numOfEps = 1;
  vgEp.epSet.eps[0].port = 6030;
  snprintf(vgEp.epSet.eps[0].fqdn, TSDB_FQDN_LEN, "localhost");

  SMqSubTopicEp topicEp = {0};
  snprintf(topicEp.topic, TSDB_TOPIC_FNAME_LEN, "topic1");
  snprintf(topicEp.db, TSDB_DB_FNAME_LEN, "db1");
  topicEp.vgs = taosArrayInit(1, sizeof(SMqSubVgEp));
  ASSERT_NE(topicEp.vgs, nullptr);
  ASSERT_NE(taosArrayPush(topicEp.vgs, &vgEp), nullptr);

  SMqAskEpRsp rsp = {0};
  rsp.topics = taosArrayInit(1, sizeof(SMqSubTopicEp));
  ASSERT_NE(rsp.topics, nullptr);
  ASSERT_NE(taosArrayPush(rsp.topics, &topicEp), nullptr);

  int32_t tlen = tEncodeSMqAskEpRsp(NULL, &rsp);
  ASSERT_GT(tlen, 0);
  std::vector<uint8_t> frame((size_t)tlen);
  void*              p = frame.data();
  ASSERT_EQ(tEncodeSMqAskEpRsp(&p, &rsp), tlen);
  tDeleteSMqAskEpRsp(&rsp);

  SMqAskEpRsp decoded = {0};
  ASSERT_NE(tDecodeSMqAskEpRsp(frame.data(), (int32_t)frame.size(), &decoded), nullptr);
  EXPECT_EQ(decoded.code, 0);
  ASSERT_EQ(taosArrayGetSize(decoded.topics), 1);
  SMqSubTopicEp* pTopic = (SMqSubTopicEp*)taosArrayGet(decoded.topics, 0);
  EXPECT_STREQ(pTopic->topic, "topic1");
  EXPECT_STREQ(pTopic->db, "db1");
  ASSERT_EQ(taosArrayGetSize(pTopic->vgs), 1);
  SMqSubVgEp* pVg = (SMqSubVgEp*)taosArrayGet(pTopic->vgs, 0);
  EXPECT_EQ(pVg->vgId, 3);
  EXPECT_EQ(pVg->offset, 42);
  EXPECT_EQ(pVg->epSet.inUse, 0);
  EXPECT_EQ(pVg->epSet.numOfEps, 1);
  EXPECT_EQ(pVg->epSet.eps[0].port, 6030);
  EXPECT_STREQ(pVg->epSet.eps[0].fqdn, "localhost");

  tDeleteSMqAskEpRsp(&decoded);
}

TEST(td_msg_test, askep_rsp_decode_empty_topics) {
  LegacyEnc e;
  e.i32(0);  // zero topics
  e.i32(7);  // code
  SMqAskEpRsp rsp = {0};
  ASSERT_NE(tDecodeSMqAskEpRsp(e.v.data(), (int32_t)e.v.size(), &rsp), nullptr);
  EXPECT_EQ(rsp.code, 7);
  EXPECT_EQ(taosArrayGetSize(rsp.topics), 0);
  tDeleteSMqAskEpRsp(&rsp);
}

TEST(td_msg_test, askep_rsp_accept_max_topic_len) {
  std::string topic((size_t)TSDB_TOPIC_FNAME_LEN - 1, 't');
  LegacyEnc   e;
  e.i32(1);
  e.str(topic.c_str());
  e.str("db");
  e.i32(0);
  e.i32(5);
  SMqAskEpRsp rsp = {0};
  ASSERT_NE(tDecodeSMqAskEpRsp(e.v.data(), (int32_t)e.v.size(), &rsp), nullptr);
  EXPECT_EQ(rsp.code, 5);
  ASSERT_EQ(taosArrayGetSize(rsp.topics), 1);
  SMqSubTopicEp* pTopic = (SMqSubTopicEp*)taosArrayGet(rsp.topics, 0);
  EXPECT_STREQ(pTopic->topic, topic.c_str());
  tDeleteSMqAskEpRsp(&rsp);
}

TEST(td_msg_test, askep_rsp_reject_oversized_topic) {
  std::string big((size_t)TSDB_TOPIC_FNAME_LEN, 't');  // dstCap bytes, no room for NUL
  LegacyEnc   e;
  e.i32(1);
  e.str(big.c_str());
  e.str("db");
  e.i32(0);
  e.i32(0);
  SMqAskEpRsp rsp = {0};
  EXPECT_EQ(tDecodeSMqAskEpRsp(e.v.data(), (int32_t)e.v.size(), &rsp), nullptr);
  tDeleteSMqAskEpRsp(&rsp);
}

TEST(td_msg_test, askep_rsp_reject_oversized_db) {
  std::string big((size_t)TSDB_DB_FNAME_LEN, 'd');
  LegacyEnc   e;
  e.i32(1);
  e.str("topic");
  e.str(big.c_str());
  e.i32(0);
  e.i32(0);
  SMqAskEpRsp rsp = {0};
  EXPECT_EQ(tDecodeSMqAskEpRsp(e.v.data(), (int32_t)e.v.size(), &rsp), nullptr);
  tDeleteSMqAskEpRsp(&rsp);
}

TEST(td_msg_test, askep_rsp_reject_oversized_fqdn) {
  std::string big((size_t)TSDB_FQDN_LEN, 'f');
  LegacyEnc   e;
  e.i32(1);
  e.str("topic");
  e.str("db");
  e.i32(1);  // one vgroup
  e.i32(1);  // vgId
  e.i64(0);  // offset
  e.i8(0);   // inUse
  e.i8(1);   // numOfEps
  for (int32_t i = 0; i < TSDB_MAX_REPLICA; i++) {
    e.u16(6030);
    e.str(i == 0 ? big.c_str() : "host");
  }
  e.i32(0);
  SMqAskEpRsp rsp = {0};
  EXPECT_EQ(tDecodeSMqAskEpRsp(e.v.data(), (int32_t)e.v.size(), &rsp), nullptr);
  tDeleteSMqAskEpRsp(&rsp);
}

TEST(td_msg_test, askep_rsp_reject_truncated_string) {
  LegacyEnc e;
  e.i32(1);
  e.varu64(100);                   // topic declares 100 bytes...
  e.v.insert(e.v.end(), 10, 'a');  // ...but only 10 are present
  SMqAskEpRsp rsp = {0};
  EXPECT_EQ(tDecodeSMqAskEpRsp(e.v.data(), (int32_t)e.v.size(), &rsp), nullptr);
  tDeleteSMqAskEpRsp(&rsp);
}

TEST(td_msg_test, askep_rsp_reject_missing_code) {
  LegacyEnc e;
  e.i32(1);
  e.str("topic");
  e.str("db");
  e.i32(0);  // zero vgroups, no trailing code field
  SMqAskEpRsp rsp = {0};
  EXPECT_EQ(tDecodeSMqAskEpRsp(e.v.data(), (int32_t)e.v.size(), &rsp), nullptr);
  tDeleteSMqAskEpRsp(&rsp);
}

TEST(td_msg_test, askep_rsp_reject_huge_topic_count) {
  LegacyEnc e;
  e.i32(0x0FFFFFFF);  // ~2^28 topics, cannot fit in the remaining payload
  e.i32(0);
  SMqAskEpRsp rsp = {0};
  EXPECT_EQ(tDecodeSMqAskEpRsp(e.v.data(), (int32_t)e.v.size(), &rsp), nullptr);
  tDeleteSMqAskEpRsp(&rsp);
}

TEST(td_msg_test, askep_rsp_reject_negative_topic_count) {
  LegacyEnc e;
  e.i32(-1);  // zigzag-encoded -1
  e.i32(0);
  SMqAskEpRsp rsp = {0};
  EXPECT_EQ(tDecodeSMqAskEpRsp(e.v.data(), (int32_t)e.v.size(), &rsp), nullptr);
  tDeleteSMqAskEpRsp(&rsp);
}

TEST(td_msg_test, askep_rsp_reject_invalid_epset) {
  LegacyEnc e;
  e.i32(1);
  e.str("topic");
  e.str("db");
  e.i32(1);  // one vgroup
  e.i32(1);  // vgId
  e.i64(0);  // offset
  e.i8(0);   // inUse
  e.i8(TSDB_MAX_REPLICA + 1);  // numOfEps out of range
  e.allEps("host");
  e.i32(0);
  SMqAskEpRsp rsp = {0};
  EXPECT_EQ(tDecodeSMqAskEpRsp(e.v.data(), (int32_t)e.v.size(), &rsp), nullptr);
  tDeleteSMqAskEpRsp(&rsp);
}

TEST(td_msg_test, askep_rsp_reject_invalid_epset_inuse) {
  for (int8_t numOfEps = 1; numOfEps <= TSDB_MAX_REPLICA; ++numOfEps) {
    for (int8_t inUse : {int8_t(-1), int8_t(numOfEps + 1)}) {
      SCOPED_TRACE(static_cast<int>(numOfEps));
      SCOPED_TRACE(static_cast<int>(inUse));
      LegacyEnc encoded;
      encoded.i32(1);
      encoded.str("topic");
      encoded.str("db");
      encoded.i32(1);
      encoded.i32(1);
      encoded.i64(0);
      encoded.i8(inUse);
      encoded.i8(numOfEps);
      encoded.allEps("host");
      encoded.i32(0);
      SMqAskEpRsp rsp = {0};
      EXPECT_EQ(tDecodeSMqAskEpRsp(encoded.v.data(), (int32_t)encoded.v.size(), &rsp), nullptr);
      tDeleteSMqAskEpRsp(&rsp);
    }
  }
}

TEST(td_msg_test, askep_rsp_accept_epset_inuse_boundary) {
  for (int8_t numOfEps = 0; numOfEps <= TSDB_MAX_REPLICA; ++numOfEps) {
    for (int8_t inUse = 0; inUse <= numOfEps; ++inUse) {
      SCOPED_TRACE(static_cast<int>(numOfEps));
      SCOPED_TRACE(static_cast<int>(inUse));
      LegacyEnc encoded;
      encoded.i32(1);
      encoded.str("topic");
      encoded.str("db");
      encoded.i32(1);
      encoded.i32(1);
      encoded.i64(0);
      encoded.i8(inUse);
      encoded.i8(numOfEps);
      encoded.allEps("host");
      encoded.i32(0);
      SMqAskEpRsp rsp = {0};
      void* end = tDecodeSMqAskEpRsp(encoded.v.data(), (int32_t)encoded.v.size(), &rsp);
      EXPECT_EQ(end, encoded.v.data() + encoded.v.size());
      if (end != nullptr) {
        EXPECT_EQ(rsp.code, 0);
        EXPECT_EQ(taosArrayGetSize(rsp.topics), 1);
        SMqSubTopicEp* topic = (SMqSubTopicEp*)taosArrayGet(rsp.topics, 0);
        EXPECT_EQ(taosArrayGetSize(topic->vgs), 1);
        SMqSubVgEp* vg = (SMqSubVgEp*)taosArrayGet(topic->vgs, 0);
        EXPECT_EQ(vg->epSet.numOfEps, numOfEps);
        EXPECT_EQ(vg->epSet.inUse, inUse == numOfEps ? 0 : inUse);
        EXPECT_EQ(vg->epSet.eps[0].port, 6030);
        EXPECT_STREQ(vg->epSet.eps[0].fqdn, "host");
      }
      tDeleteSMqAskEpRsp(&rsp);
    }
  }
}

static int32_t secBuildBatchReq(std::vector<char> &out, int32_t msgLen, const char *blob, int32_t blobLen) {
  SBatchMsg msg = {0};
  msg.msgIdx = 0;
  msg.msgType = TDMT_VND_TABLE_META;
  msg.msgLen = msgLen;
  msg.msg = (void *)blob;
  SBatchReq req = {0};
  req.pMsgs = taosArrayInit(1, sizeof(SBatchMsg));
  (void)taosArrayPush(req.pMsgs, &msg);
  int32_t cap = tSerializeSBatchReq(NULL, 0, &req);
  out.assign(cap, 0);
  int32_t n = tSerializeSBatchReq(out.data(), cap, &req);
  taosArrayDestroy(req.pMsgs);
  (void)blobLen;
  return n;
}

TEST(td_msg_test, batch_req_rejects_msglen_mismatch) {
  char blob[8] = {1, 2, 3, 4, 5, 6, 7, 8};
  std::vector<char> buf;

  // consistent: accepted
  int32_t n = secBuildBatchReq(buf, 8, blob, 8);
  ASSERT_GT(n, 0);
  {
    // msgLen (offset 24 = head + frame len + num + idx + type) smaller than the real 8-byte blob
    std::vector<char> shrunk(buf);
    int32_t           fakeLen = 4;
    memcpy(shrunk.data() + 24, &fakeLen, sizeof(fakeLen));
    SBatchReq reqBad = {0};
    EXPECT_EQ(tDeserializeSBatchReq(shrunk.data(), n, &reqBad), TSDB_CODE_INVALID_MSG);
    taosArrayDestroy(reqBad.pMsgs);
  }
  SBatchReq req = {0};
  ASSERT_EQ(tDeserializeSBatchReq(buf.data(), n, &req), 0);
  ASSERT_EQ(taosArrayGetSize(req.pMsgs), 1);
  SBatchMsg *pMsg = (SBatchMsg *)taosArrayGet(req.pMsgs, 0);
  EXPECT_EQ(pMsg->msgLen, 8);
  EXPECT_NE(pMsg->msg, nullptr);
  taosMemoryFree(pMsg->msg);
  taosArrayDestroy(req.pMsgs);

  // msgLen larger than the real blob (tEncodeBinary writes only msgLen bytes, so craft via 0-length blob)
  n = secBuildBatchReq(buf, 0, blob, 0);
  ASSERT_GT(n, 0);
  // patch the serialized msgLen field: header + frame len + num + idx + type, then msgLen
  size_t   pos = sizeof(SMsgHead) + 4 + 4 + 4 + 4;
  int32_t  fake = 64;
  std::vector<char> patched(buf);
  // locate msgLen robustly: it is the first int32 == 0 after type; encoding is fixed-width little endian
  memcpy(patched.data() + pos, &fake, sizeof(fake));
  SBatchReq req2 = {0};
  EXPECT_EQ(tDeserializeSBatchReq(patched.data(), n, &req2), TSDB_CODE_INVALID_MSG);
  taosArrayDestroy(req2.pMsgs);

  // empty blob with msgLen == 0 is rejected too (msg would be NULL)
  SBatchReq req3 = {0};
  EXPECT_EQ(tDeserializeSBatchReq(buf.data(), n, &req3), TSDB_CODE_INVALID_MSG);
  taosArrayDestroy(req3.pMsgs);

  // NULL buffer / too short
  SBatchReq req4 = {0};
  EXPECT_EQ(tDeserializeSBatchReq(NULL, 16, &req4), TSDB_CODE_INVALID_MSG);
  EXPECT_EQ(tDeserializeSBatchReq(buf.data(), 4, &req4), TSDB_CODE_INVALID_MSG);
}

// ---- vnode mgmt request bounds (Devon scan items 34/54/272) ----

static void fillVnodeReplicas(SReplica *replicas, int32_t n) {
  for (int32_t i = 0; i < n; ++i) {
    replicas[i].id = i + 1;
    replicas[i].port = 6030;
    snprintf(replicas[i].fqdn, sizeof(replicas[i].fqdn), "host%d", i + 1);
  }
}

static int32_t decodeCreateVnode(int8_t replica, int8_t selfIndex, int8_t learnerReplica, int8_t learnerSelfIndex) {
  SCreateVnodeReq req = {0};
  req.vgId = 2;
  req.replica = replica;
  req.selfIndex = selfIndex;
  req.learnerReplica = learnerReplica;
  req.learnerSelfIndex = learnerSelfIndex;
  fillVnodeReplicas(req.replicas, TSDB_MAX_REPLICA);
  fillVnodeReplicas(req.learnerReplicas, TSDB_MAX_LEARNER_REPLICA);

  std::vector<char> buf(64 * 1024);
  int32_t           len = tSerializeSCreateVnodeReq(buf.data(), (int32_t)buf.size(), &req);
  EXPECT_GT(len, 0);
  if (len <= 0) return len;

  SCreateVnodeReq out = {0};
  int32_t         code = tDeserializeSCreateVnodeReq(buf.data(), len, &out);
  tFreeSCreateVnodeReq(&out);
  return code;
}

TEST(td_msg_test, create_vnode_req_bounds) {
  EXPECT_EQ(decodeCreateVnode(3, 0, 0, -1), 0);
  EXPECT_EQ(decodeCreateVnode(TSDB_MAX_REPLICA, TSDB_MAX_REPLICA - 1, TSDB_MAX_LEARNER_REPLICA,
                              TSDB_MAX_LEARNER_REPLICA - 1),
            0);
  EXPECT_EQ(decodeCreateVnode(3, -1, 1, 0), 0);

  // replica / learnerReplica out of range
  EXPECT_NE(decodeCreateVnode(127, 0, 0, -1), 0);
  EXPECT_NE(decodeCreateVnode(-1, 0, 0, -1), 0);
  EXPECT_NE(decodeCreateVnode(TSDB_MAX_REPLICA + 1, 0, 0, -1), 0);
  EXPECT_NE(decodeCreateVnode(3, 0, 127, -1), 0);
  EXPECT_NE(decodeCreateVnode(3, 0, -1, -1), 0);
  EXPECT_NE(decodeCreateVnode(3, 0, TSDB_MAX_LEARNER_REPLICA + 1, -1), 0);

  // selfIndex / learnerSelfIndex out of range
  EXPECT_NE(decodeCreateVnode(3, 127, 0, -1), 0);
  EXPECT_NE(decodeCreateVnode(3, -128, 0, -1), 0);
  EXPECT_NE(decodeCreateVnode(3, TSDB_MAX_REPLICA, 0, -1), 0);
  EXPECT_NE(decodeCreateVnode(3, 0, 1, 127), 0);
  EXPECT_NE(decodeCreateVnode(3, 0, 1, TSDB_MAX_LEARNER_REPLICA), 0);
}

static int32_t decodeAlterVnodeReplica(int8_t replica, int8_t selfIndex, int8_t learnerReplica,
                                       int8_t learnerSelfIndex) {
  SAlterVnodeReplicaReq req = {0};
  req.vgId = 2;
  req.replica = replica;
  req.selfIndex = selfIndex;
  req.learnerReplica = learnerReplica;
  req.learnerSelfIndex = learnerSelfIndex;
  fillVnodeReplicas(req.replicas, TSDB_MAX_REPLICA);
  fillVnodeReplicas(req.learnerReplicas, TSDB_MAX_LEARNER_REPLICA);

  std::vector<char> buf(64 * 1024);
  int32_t           len = tSerializeSAlterVnodeReplicaReq(buf.data(), (int32_t)buf.size(), &req);
  EXPECT_GT(len, 0);
  if (len <= 0) return len;

  SAlterVnodeReplicaReq out = {0};
  return tDeserializeSAlterVnodeReplicaReq(buf.data(), len, &out);
}

TEST(td_msg_test, alter_vnode_replica_req_bounds) {
  EXPECT_EQ(decodeAlterVnodeReplica(3, 0, 0, -1), 0);
  EXPECT_EQ(decodeAlterVnodeReplica(TSDB_MAX_REPLICA, TSDB_MAX_REPLICA - 1, TSDB_MAX_LEARNER_REPLICA,
                                    TSDB_MAX_LEARNER_REPLICA - 1),
            0);

  EXPECT_NE(decodeAlterVnodeReplica(127, 0, 0, -1), 0);
  EXPECT_NE(decodeAlterVnodeReplica(-1, 0, 0, -1), 0);
  EXPECT_NE(decodeAlterVnodeReplica(3, 127, 0, -1), 0);
  EXPECT_NE(decodeAlterVnodeReplica(3, -128, 0, -1), 0);
  EXPECT_NE(decodeAlterVnodeReplica(3, 0, 127, -1), 0);
  EXPECT_NE(decodeAlterVnodeReplica(3, 0, 1, 127), 0);
}

TEST(td_msg_test, set_keep_version_req_short_buffer) {
  SVndSetKeepVersionReq req = {0};
  req.keepVersion = 123;
  char    buf[64] = {0};
  int32_t len = tSerializeSVndSetKeepVersionReq(buf, sizeof(buf), &req);
  ASSERT_GT(len, 0);

  SVndSetKeepVersionReq out = {0};
  EXPECT_EQ(tDeserializeSVndSetKeepVersionReq(buf, len, &out), 0);
  EXPECT_EQ(out.keepVersion, 123);

  // a truncated body must be rejected by the decoder rather than read past the buffer
  for (int32_t n = 0; n < len; ++n) {
    SVndSetKeepVersionReq tmp = {0};
    EXPECT_NE(tDeserializeSVndSetKeepVersionReq(buf, n, &tmp), 0) << "len:" << n;
  }
}

TEST(td_msg_test, replica_cfg_in_range) {
  EXPECT_TRUE(tsdbReplicaCfgInRange(0, -1, TSDB_MAX_REPLICA));
  EXPECT_TRUE(tsdbReplicaCfgInRange(TSDB_MAX_REPLICA, TSDB_MAX_REPLICA - 1, TSDB_MAX_REPLICA));
  EXPECT_FALSE(tsdbReplicaCfgInRange(TSDB_MAX_REPLICA + 1, 0, TSDB_MAX_REPLICA));
  EXPECT_FALSE(tsdbReplicaCfgInRange(-1, 0, TSDB_MAX_REPLICA));
  EXPECT_FALSE(tsdbReplicaCfgInRange(3, -2, TSDB_MAX_REPLICA));
  EXPECT_FALSE(tsdbReplicaCfgInRange(3, TSDB_MAX_REPLICA, TSDB_MAX_REPLICA));
  EXPECT_TRUE(tsdbReplicaCfgInRange(TSDB_MAX_LEARNER_REPLICA, TSDB_MAX_LEARNER_REPLICA - 1, TSDB_MAX_LEARNER_REPLICA));
  EXPECT_FALSE(tsdbReplicaCfgInRange(1, TSDB_MAX_LEARNER_REPLICA, TSDB_MAX_LEARNER_REPLICA));
}

namespace {

SRefColInfo makeSubTableRef(int16_t colId, const char* db, const char* tb, const char* col, const char* src) {
  SRefColInfo ref = {};
  ref.colId = colId;
  tstrncpy(ref.refDbName, db, sizeof(ref.refDbName));
  tstrncpy(ref.refTableName, tb, sizeof(ref.refTableName));
  tstrncpy(ref.refColName, col, sizeof(ref.refColName));
  if (nullptr != src) {
    tstrncpy(ref.refSourceName, src, sizeof(ref.refSourceName));
  }
  return ref;
}

uint32_t subTableRefArenaBytes(const SRefColInfo* refs, int32_t n) {
  uint32_t bytes = 0;
  for (int32_t i = 0; i < n; ++i) {
    bytes += static_cast<uint32_t>(strlen(refs[i].refDbName)) + 1;
    bytes += static_cast<uint32_t>(strlen(refs[i].refTableName)) + 1;
    bytes += static_cast<uint32_t>(strlen(refs[i].refColName)) + 1;
    if (refs[i].refSourceName[0] != '\0') {
      bytes += static_cast<uint32_t>(strlen(refs[i].refSourceName)) + 1;
    }
    if (refs[i].refSchemaName[0] != '\0') {
      bytes += static_cast<uint32_t>(strlen(refs[i].refSchemaName)) + 1;
    }
  }
  return bytes;
}

}  // namespace

// SVSubTablesRsp is decoded into a compact variable-length layout (header +
// entries + string arena). This pins the roundtrip, the layout arithmetic and
// the wire bytes staying stable across a decode/encode round.
TEST(td_msg_test, vsubtables_rsp_codec_roundtrip_compact_layout) {
  std::string longTb(TSDB_TABLE_NAME_LEN - 1, 't');
  std::string longCol(TSDB_COL_NAME_LEN - 1, 'c');

  SRefColInfo colRefs[3] = {
      makeSubTableRef(2, "db0", "src0", "c0", nullptr),
      makeSubTableRef(3, "db0", longTb.c_str(), longCol.c_str(), "ext_src"),
      makeSubTableRef(4, "db1", "src1", "c1", nullptr),
  };
  SRefColInfo tagRefs[2] = {
      makeSubTableRef(10, "db0", "src0", "t0", nullptr),
      makeSubTableRef(11, "db1", "src1", "t1", "ext_tag"),
  };
  // external-schema and saved-filter flags ride along in the compact layout
  tstrncpy(colRefs[1].refSchemaName, "ext_schema", sizeof(colRefs[1].refSchemaName));
  colRefs[0].hasFilterCond = true;
  tstrncpy(tagRefs[1].refSchemaName, "tag_schema", sizeof(tagRefs[1].refSchemaName));
  SRefColInfo onlyTag[1] = {makeSubTableRef(20, "db2", "src2", "t2", nullptr)};

  SVSubTablesRsp rsp = {};
  rsp.vgId = 7;
  rsp.pTables = taosArrayInit(3, sizeof(SVCTableRefCols*));
  SVCTableRefCols* tbA = tBuildSVCTableRefCols(100, 2, colRefs, 3, tagRefs, 2);
  SVCTableRefCols* tbB = tBuildSVCTableRefCols(101, 1, nullptr, 0, onlyTag, 1);  // tag-only child
  SVCTableRefCols* tbC = tBuildSVCTableRefCols(102, 1, colRefs, 2, nullptr, 0);  // no tag refs
  ASSERT_NE(nullptr, tbA);
  ASSERT_NE(nullptr, tbB);
  ASSERT_NE(nullptr, tbC);
  taosArrayPush(rsp.pTables, &tbA);
  taosArrayPush(rsp.pTables, &tbB);
  taosArrayPush(rsp.pTables, &tbC);

  // The content block is sized by actual string lengths instead of fixed 390B entries.
  EXPECT_EQ(tbA->pContent->bufLen,
            static_cast<int32_t>(sizeof(SVctRefContent) + 5 * sizeof(SRefColEntry) +
                                 subTableRefArenaBytes(colRefs, 3) + subTableRefArenaBytes(tagRefs, 2)));
  EXPECT_LT(static_cast<int32_t>(sizeof(SVCTableRefCols) + tbA->pContent->bufLen),
            static_cast<int32_t>(sizeof(SVCTableRefCols) + 5 * sizeof(SRefColInfo)));

  const int32_t size = tSerializeSVSubTablesRsp(nullptr, 0, &rsp);
  ASSERT_GT(size, 0);
  std::vector<uint8_t> frame(size);
  ASSERT_EQ(size, tSerializeSVSubTablesRsp(frame.data(), size, &rsp));

  SVSubTablesRsp decoded = {};
  ASSERT_EQ(TSDB_CODE_SUCCESS, tDeserializeSVSubTablesRsp(frame.data(), size, &decoded));
  ASSERT_EQ(7, decoded.vgId);
  ASSERT_EQ(3, taosArrayGetSize(decoded.pTables));

  SVCTableRefCols* gotA = *(SVCTableRefCols**)taosArrayGet(decoded.pTables, 0);
  SVCTableRefCols* gotB = *(SVCTableRefCols**)taosArrayGet(decoded.pTables, 1);
  SVCTableRefCols* gotC = *(SVCTableRefCols**)taosArrayGet(decoded.pTables, 2);

  EXPECT_EQ(100, gotA->uid);
  EXPECT_EQ(2, gotA->numOfSrcTbls);
  EXPECT_EQ(3, gotA->numOfColRefs);
  EXPECT_EQ(2, gotA->numOfTagRefs);
  SRefColInfo back = {};
  vctRefColToInfo(gotA, vctColRefAt(gotA, 1), &back);
  EXPECT_EQ(3, back.colId);
  EXPECT_STREQ("db0", back.refDbName);
  EXPECT_STREQ(longTb.c_str(), back.refTableName);
  EXPECT_STREQ(longCol.c_str(), back.refColName);
  EXPECT_STREQ("ext_src", back.refSourceName);
  EXPECT_STREQ("ext_schema", back.refSchemaName);
  EXPECT_FALSE(back.hasFilterCond);
  vctRefColToInfo(gotA, vctColRefAt(gotA, 0), &back);
  EXPECT_EQ(2, back.colId);
  EXPECT_STREQ("", back.refSourceName);
  EXPECT_STREQ("", back.refSchemaName);
  EXPECT_TRUE(back.hasFilterCond);
  vctRefColToInfo(gotA, vctTagRefAt(gotA, 1), &back);
  EXPECT_EQ(11, back.colId);
  EXPECT_STREQ("t1", back.refColName);
  EXPECT_STREQ("ext_tag", back.refSourceName);
  EXPECT_STREQ("tag_schema", back.refSchemaName);

  // A tag-only child must survive the wire: decode used to drop tables with
  // zero col refs before the appended tag-ref section could find them.
  EXPECT_EQ(101, gotB->uid);
  EXPECT_EQ(0, gotB->numOfColRefs);
  ASSERT_EQ(1, gotB->numOfTagRefs);
  vctRefColToInfo(gotB, vctTagRefAt(gotB, 0), &back);
  EXPECT_EQ(20, back.colId);
  EXPECT_STREQ("db2", back.refDbName);
  EXPECT_STREQ("src2", back.refTableName);
  EXPECT_STREQ("t2", back.refColName);

  EXPECT_EQ(102, gotC->uid);
  EXPECT_EQ(2, gotC->numOfColRefs);
  EXPECT_EQ(0, gotC->numOfTagRefs);

  // encode(decode(x)) == encode(x): the codec is byte-stable.
  const int32_t size2 = tSerializeSVSubTablesRsp(nullptr, 0, &decoded);
  ASSERT_EQ(size, size2);
  std::vector<uint8_t> frame2(size2);
  ASSERT_EQ(size2, tSerializeSVSubTablesRsp(frame2.data(), size2, &decoded));
  EXPECT_EQ(0, memcmp(frame.data(), frame2.data(), size));

  tDestroySVSubTablesRsp(&decoded);
  tDestroySVSubTablesRsp(&rsp);
}

// A sender that predates the tag-ref/ref-source-name sections stops right
// after the col-ref section; such frames must keep decoding (rolling upgrade).
TEST(td_msg_test, vsubtables_rsp_decoder_accepts_legacy_frame_without_tag_sections) {
  SEncoder encoder = {0};
  std::vector<uint8_t> buf(256);
  tEncoderInit(&encoder, buf.data(), static_cast<int32_t>(buf.size()));
  ASSERT_EQ(TSDB_CODE_SUCCESS, tStartEncode(&encoder));
  ASSERT_EQ(TSDB_CODE_SUCCESS, tEncodeI32(&encoder, 9));    // vgId
  ASSERT_EQ(TSDB_CODE_SUCCESS, tEncodeI32(&encoder, 1));    // numOfTables
  ASSERT_EQ(TSDB_CODE_SUCCESS, tEncodeU64(&encoder, 555));  // uid
  ASSERT_EQ(TSDB_CODE_SUCCESS, tEncodeI32(&encoder, 1));    // numOfSrcTbls
  ASSERT_EQ(TSDB_CODE_SUCCESS, tEncodeI32(&encoder, 1));    // numOfColRefs
  ASSERT_EQ(TSDB_CODE_SUCCESS, tEncodeI16(&encoder, 2));    // colId
  ASSERT_EQ(TSDB_CODE_SUCCESS, tEncodeCStr(&encoder, "db"));
  ASSERT_EQ(TSDB_CODE_SUCCESS, tEncodeCStr(&encoder, "tb"));
  ASSERT_EQ(TSDB_CODE_SUCCESS, tEncodeCStr(&encoder, "col"));
  tEndEncode(&encoder);
  const int32_t len = encoder.pos;
  tEncoderClear(&encoder);

  SVSubTablesRsp decoded = {};
  ASSERT_EQ(TSDB_CODE_SUCCESS, tDeserializeSVSubTablesRsp(buf.data(), len, &decoded));
  ASSERT_EQ(1, taosArrayGetSize(decoded.pTables));
  SVCTableRefCols* pTb = *(SVCTableRefCols**)taosArrayGet(decoded.pTables, 0);
  ASSERT_NE(nullptr, pTb);
  EXPECT_EQ(555, pTb->uid);
  EXPECT_EQ(1, pTb->numOfSrcTbls);
  EXPECT_EQ(1, pTb->numOfColRefs);
  EXPECT_EQ(0, pTb->numOfTagRefs);
  SRefColInfo back = {};
  vctRefColToInfo(pTb, vctColRefAt(pTb, 0), &back);
  EXPECT_EQ(2, back.colId);
  EXPECT_STREQ("db", back.refDbName);
  EXPECT_STREQ("tb", back.refTableName);
  EXPECT_STREQ("col", back.refColName);
  EXPECT_STREQ("", back.refSourceName);

  tDestroySVSubTablesRsp(&decoded);
}

// A malformed tag-ref section (negative per-table count) must be rejected
// instead of being trusted as an entry count.
TEST(td_msg_test, vsubtables_rsp_decoder_rejects_negative_tagref_count) {
  SEncoder encoder = {0};
  std::vector<uint8_t> buf(256);
  tEncoderInit(&encoder, buf.data(), static_cast<int32_t>(buf.size()));
  ASSERT_EQ(TSDB_CODE_SUCCESS, tStartEncode(&encoder));
  ASSERT_EQ(TSDB_CODE_SUCCESS, tEncodeI32(&encoder, 9));    // vgId
  ASSERT_EQ(TSDB_CODE_SUCCESS, tEncodeI32(&encoder, 1));    // numOfTables
  ASSERT_EQ(TSDB_CODE_SUCCESS, tEncodeU64(&encoder, 555));  // uid
  ASSERT_EQ(TSDB_CODE_SUCCESS, tEncodeI32(&encoder, 1));    // numOfSrcTbls
  ASSERT_EQ(TSDB_CODE_SUCCESS, tEncodeI32(&encoder, 1));    // numOfColRefs
  ASSERT_EQ(TSDB_CODE_SUCCESS, tEncodeI16(&encoder, 2));    // colId
  ASSERT_EQ(TSDB_CODE_SUCCESS, tEncodeCStr(&encoder, "db"));
  ASSERT_EQ(TSDB_CODE_SUCCESS, tEncodeCStr(&encoder, "tb"));
  ASSERT_EQ(TSDB_CODE_SUCCESS, tEncodeCStr(&encoder, "col"));
  ASSERT_EQ(TSDB_CODE_SUCCESS, tEncodeI32(&encoder, 1));    // numTagRefEntries
  ASSERT_EQ(TSDB_CODE_SUCCESS, tEncodeU64(&encoder, 555));  // uid
  ASSERT_EQ(TSDB_CODE_SUCCESS, tEncodeI32(&encoder, -1));   // numOfTagRefs: malformed
  tEndEncode(&encoder);
  const int32_t len = encoder.pos;
  tEncoderClear(&encoder);

  SVSubTablesRsp decoded = {};
  EXPECT_NE(TSDB_CODE_SUCCESS, tDeserializeSVSubTablesRsp(buf.data(), len, &decoded));
  // the decoder released the partially built response on error
  EXPECT_EQ(nullptr, decoded.pTables);
  tDestroySVSubTablesRsp(&decoded);
}

// A tag-ref count larger than the remaining payload must fail cleanly too.
TEST(td_msg_test, vsubtables_rsp_decoder_rejects_truncated_tagref_section) {
  SEncoder encoder = {0};
  std::vector<uint8_t> buf(256);
  tEncoderInit(&encoder, buf.data(), static_cast<int32_t>(buf.size()));
  ASSERT_EQ(TSDB_CODE_SUCCESS, tStartEncode(&encoder));
  ASSERT_EQ(TSDB_CODE_SUCCESS, tEncodeI32(&encoder, 9));    // vgId
  ASSERT_EQ(TSDB_CODE_SUCCESS, tEncodeI32(&encoder, 1));    // numOfTables
  ASSERT_EQ(TSDB_CODE_SUCCESS, tEncodeU64(&encoder, 555));  // uid
  ASSERT_EQ(TSDB_CODE_SUCCESS, tEncodeI32(&encoder, 1));    // numOfSrcTbls
  ASSERT_EQ(TSDB_CODE_SUCCESS, tEncodeI32(&encoder, 0));    // numOfColRefs
  ASSERT_EQ(TSDB_CODE_SUCCESS, tEncodeI32(&encoder, 1));    // numTagRefEntries
  ASSERT_EQ(TSDB_CODE_SUCCESS, tEncodeU64(&encoder, 555));  // uid
  ASSERT_EQ(TSDB_CODE_SUCCESS, tEncodeI32(&encoder, 3));    // numOfTagRefs, but no refs follow
  tEndEncode(&encoder);
  const int32_t len = encoder.pos;
  tEncoderClear(&encoder);

  SVSubTablesRsp decoded = {};
  EXPECT_NE(TSDB_CODE_SUCCESS, tDeserializeSVSubTablesRsp(buf.data(), len, &decoded));
  EXPECT_EQ(nullptr, decoded.pTables);
  tDestroySVSubTablesRsp(&decoded);
}

TEST(td_msg_test, vsubtables_index_borrows_contents_across_resize) {
  constexpr int kPatterns = 96;
  SVSubTablesRsp rsp = {};
  rsp.pTables = taosArrayInit(2 * kPatterns, sizeof(SVCTableRefCols*));
  ASSERT_NE(nullptr, rsp.pTables);
  auto* index = tVctRefIndexCreate();
  ASSERT_NE(nullptr, index);
  const std::string prefix(TSDB_TABLE_NAME_LEN - 4, 'x');
  for (int i = 0; i < 2 * kPatterns; ++i) {
    auto name = prefix + std::to_string(i % kPatterns);
    auto ref = makeSubTableRef(2, "db0", name.c_str(), "c0", nullptr);
    auto* tb = tBuildSVCTableRefCols(1000 + i, 1, &ref, 1, nullptr, 0);
    ASSERT_NE(nullptr, tb);
    ASSERT_NE(nullptr, taosArrayPush(rsp.pTables, &tb));
    auto* first = static_cast<SVCTableRefCols*>(
        taosArrayGetP(rsp.pTables, i % kPatterns));
    if (i >= kPatterns) EXPECT_NE(first->pContent, tb->pContent);
    ASSERT_EQ(TSDB_CODE_SUCCESS, tVctRefContentDedup(index, tb));
    EXPECT_EQ(first->pContent, tb->pContent);
  }
  EXPECT_EQ(kPatterns, taosHashGetSize(index));
  void* it = nullptr;
  while ((it = taosHashIterate(index, it)) != nullptr) {
    size_t len = 0;
    (void)taosHashGetKey(it, &len);
    EXPECT_EQ(sizeof(SVctRefContent*), len);
    EXPECT_EQ(0, taosHashGetValueSize(it));
  }
  taosHashCleanup(index);

  for (int i = 0; i < 2 * kPatterns; ++i) {
    auto* tb = static_cast<SVCTableRefCols*>(taosArrayGetP(rsp.pTables, i));
    SRefColInfo back = {};
    vctRefColToInfo(tb, vctColRefAt(tb, 0), &back);
    EXPECT_EQ(prefix + std::to_string(i % kPatterns), back.refTableName);
  }
  tDestroySVSubTablesRsp(&rsp);
}

static int32_t failVctRefPut(SHashObj*, const void*, size_t, const void*,
                             size_t) {
  return TSDB_CODE_OUT_OF_MEMORY;
}

TEST(td_msg_test, vsubtables_index_failed_insert_keeps_private_block) {
  auto* index = tVctRefIndexCreate();
  ASSERT_NE(nullptr, index);
  SVCTableRefCols table = {};
  auto* content = tVctRefContentAlloc(1, 0, 0);
  ASSERT_NE(nullptr, content);
  table.pContent = content;
  Stub stub;
  stub.set(taosHashPut, failVctRefPut);
  EXPECT_EQ(TSDB_CODE_OUT_OF_MEMORY, tVctRefContentDedup(index, &table));
  stub.reset(taosHashPut);
  EXPECT_EQ(content, table.pContent);
  EXPECT_EQ(0, taosHashGetSize(index));
  EXPECT_EQ(TSDB_CODE_SUCCESS, tVctRefContentDedup(index, &table));
  EXPECT_EQ(1, taosHashGetSize(index));
  taosHashCleanup(index);
  taosMemoryFree(table.pContent);
}

// Children sharing the same ref pattern must decode onto one shared content
// block: N children over few source tables cost O(N) small records plus one
// content block, not N copies of the ref payload.
TEST(td_msg_test, vsubtables_rsp_decoder_shares_identical_ref_patterns) {
  SRefColInfo colRefs[2] = {
      makeSubTableRef(2, "db0", "src0", "c0", nullptr),
      makeSubTableRef(3, "db0", "src0", "c1", "ext"),
  };
  SRefColInfo tagRefs[1] = {makeSubTableRef(9, "db0", "src0", "t0", nullptr)};

  SVSubTablesRsp rsp = {};
  rsp.vgId = 1;
  rsp.pTables = taosArrayInit(3, sizeof(SVCTableRefCols*));
  for (int32_t i = 0; i < 3; ++i) {
    SVCTableRefCols* pTb = tBuildSVCTableRefCols(1000 + i, 1, colRefs, 2, tagRefs, 1);
    ASSERT_NE(nullptr, pTb);
    taosArrayPush(rsp.pTables, &pTb);
  }

  const int32_t size = tSerializeSVSubTablesRsp(nullptr, 0, &rsp);
  ASSERT_GT(size, 0);
  std::vector<uint8_t> frame(size);
  ASSERT_EQ(size, tSerializeSVSubTablesRsp(frame.data(), size, &rsp));

  SVSubTablesRsp decoded = {};
  ASSERT_EQ(TSDB_CODE_SUCCESS, tDeserializeSVSubTablesRsp(frame.data(), size, &decoded));
  ASSERT_EQ(3, taosArrayGetSize(decoded.pTables));
  SVCTableRefCols* t0 = *(SVCTableRefCols**)taosArrayGet(decoded.pTables, 0);
  SVCTableRefCols* t1 = *(SVCTableRefCols**)taosArrayGet(decoded.pTables, 1);
  SVCTableRefCols* t2 = *(SVCTableRefCols**)taosArrayGet(decoded.pTables, 2);
  ASSERT_NE(nullptr, t0->pContent);
  EXPECT_EQ(t0->pContent, t1->pContent);
  EXPECT_EQ(t0->pContent, t2->pContent);
  EXPECT_EQ(1001, t1->uid);  // identity stays per child
  // the shared content still reads back correctly from every record
  SRefColInfo back = {};
  vctRefColToInfo(t2, vctColRefAt(t2, 1), &back);
  EXPECT_EQ(3, back.colId);
  EXPECT_STREQ("src0", back.refTableName);
  EXPECT_STREQ("ext", back.refSourceName);
  vctRefColToInfo(t1, vctTagRefAt(t1, 0), &back);
  EXPECT_EQ(9, back.colId);
  EXPECT_STREQ("t0", back.refColName);

  // encode(decode(x)) == encode(x) even with shared contents
  const int32_t size2 = tSerializeSVSubTablesRsp(nullptr, 0, &decoded);
  ASSERT_EQ(size, size2);
  std::vector<uint8_t> frame2(size2);
  ASSERT_EQ(size2, tSerializeSVSubTablesRsp(frame2.data(), size2, &decoded));
  EXPECT_EQ(0, memcmp(frame.data(), frame2.data(), size));

  tDestroySVSubTablesRsp(&decoded);
  tDestroySVSubTablesRsp(&rsp);
}

namespace {

struct ReferenceCodecFixture {
  SReferenceEntry references[2] = {};
  SVtableBindingLink bindings[2] = {};
  SVtableDeclOrder declarations[3] = {};
  SVtableReferenceExt extension = {};

  ReferenceCodecFixture() {
    const char* aliases[] = {"RefA", "unused"};
    const char* times[] = {"EventTime", "CollectedAt"};
    for (int32_t i = 0; i < 2; ++i) {
      tstrncpy(references[i].alias, aliases[i], sizeof(references[i].alias));
      references[i].sourceType = EXT_SOURCE_SQLSERVER;
      tstrncpy(references[i].sourceName, "sqlsrc", sizeof(references[i].sourceName));
      tstrncpy(references[i].dbName, "telemetry", sizeof(references[i].dbName));
      tstrncpy(references[i].schemaName, "dbo", sizeof(references[i].schemaName));
      tstrncpy(references[i].objectName, "samples_view", sizeof(references[i].objectName));
      tstrncpy(references[i].timeColumn, times[i], sizeof(references[i].timeColumn));
    }
    bindings[0].colId = 2;
    bindings[0].bindingKind = VTABLE_BINDING_REFERENCE;
    tstrncpy(bindings[0].alias, "RefA", sizeof(bindings[0].alias));
    bindings[1].colId = 7;
    bindings[1].bindingKind = VTABLE_BINDING_SERIES;
    tstrncpy(bindings[1].alias, "s1", sizeof(bindings[1].alias));
    declarations[0].bindingKind = VTABLE_BINDING_REFERENCE;
    tstrncpy(declarations[0].alias, "RefA", sizeof(declarations[0].alias));
    declarations[1].bindingKind = VTABLE_BINDING_SERIES;
    tstrncpy(declarations[1].alias, "s1", sizeof(declarations[1].alias));
    declarations[2].bindingKind = VTABLE_BINDING_REFERENCE;
    tstrncpy(declarations[2].alias, "unused", sizeof(declarations[2].alias));
    extension.nReferences = 2;
    extension.pReferences = references;
    extension.nBindings = 2;
    extension.pBindings = bindings;
    extension.nDeclarations = 3;
    extension.pDeclarations = declarations;
  }
};

std::vector<uint8_t> encodeReferenceExtension(const SVtableReferenceExt& extension) {
  SEncoder encoder = {};
  tEncoderInit(&encoder, nullptr, 0);
  EXPECT_EQ(TSDB_CODE_SUCCESS, tEncodeVtableReferenceExt(&encoder, &extension));
  int32_t length = encoder.pos;
  tEncoderClear(&encoder);
  std::vector<uint8_t> frame(length);
  tEncoderInit(&encoder, frame.data(), length);
  EXPECT_EQ(TSDB_CODE_SUCCESS, tEncodeVtableReferenceExt(&encoder, &extension));
  tEncoderClear(&encoder);
  return frame;
}

void expectReferenceExtension(const SVtableReferenceExt& extension) {
  ASSERT_EQ(2, extension.nReferences);
  ASSERT_EQ(3, extension.nDeclarations);
  ASSERT_NE(nullptr, extension.pReferences);
  ASSERT_NE(nullptr, extension.pDeclarations);
  EXPECT_STREQ("RefA", extension.pReferences[0].alias);
  EXPECT_EQ(EXT_SOURCE_SQLSERVER, extension.pReferences[0].sourceType);
  EXPECT_STREQ("sqlsrc", extension.pReferences[0].sourceName);
  EXPECT_STREQ("telemetry", extension.pReferences[0].dbName);
  EXPECT_STREQ("dbo", extension.pReferences[0].schemaName);
  EXPECT_STREQ("samples_view", extension.pReferences[0].objectName);
  EXPECT_STREQ("EventTime", extension.pReferences[0].timeColumn);
  EXPECT_STREQ("unused", extension.pReferences[1].alias);
  EXPECT_STREQ("CollectedAt", extension.pReferences[1].timeColumn);
  EXPECT_EQ(VTABLE_BINDING_SERIES, extension.pDeclarations[1].bindingKind);
  EXPECT_STREQ("s1", extension.pDeclarations[1].alias);
  const SReferenceEntry* selected = tVtableReferenceForColumn(&extension, 2);
  ASSERT_NE(nullptr, selected);
  EXPECT_EQ(&extension.pReferences[0], selected);
  EXPECT_EQ(nullptr, tVtableReferenceForColumn(&extension, 7));
}

std::vector<uint8_t> encodeEmbeddedVtableMetaReply(const SVtableReferenceExt* extension, int32_t trailingValue) {
  auto metaFrame = makeProducerTableMetaFrame(false);
  const auto layout = describeProducerTableMetaFrame(metaFrame);
  const size_t referenceStart = layout.optionalSections.back().start;
  metaFrame.resize(referenceStart + (extension != nullptr ? sizeof(int32_t) : 0));
  if (extension != nullptr) {
    // Retain the producer's marker and replace its empty REFERENCE payload.
    const auto payload = encodeReferenceExtension(*extension);
    metaFrame.insert(metaFrame.end(), payload.begin(), payload.end());
  }
  SEncoder encoder = {};
  tEncoderInit(&encoder, nullptr, 0);
  EXPECT_EQ(TSDB_CODE_SUCCESS, tStartEncode(&encoder));
  EXPECT_EQ(TSDB_CODE_SUCCESS, tEncodeI32(&encoder, TSDB_CODE_SUCCESS));
  EXPECT_EQ(TSDB_CODE_SUCCESS, tEncodeI32(&encoder, 1));
  EXPECT_EQ(TSDB_CODE_SUCCESS, tEncodeFixed(&encoder, metaFrame.data() + sizeof(int32_t),
                                         metaFrame.size() - sizeof(int32_t)));
  EXPECT_EQ(TSDB_CODE_SUCCESS, tEncodeI32(&encoder, trailingValue));
  tEndEncode(&encoder);
  const uint32_t length = encoder.pos;
  tEncoderClear(&encoder);
  std::vector<uint8_t> frame(length);
  tEncoderInit(&encoder, frame.data(), length);
  EXPECT_EQ(TSDB_CODE_SUCCESS, tStartEncode(&encoder));
  EXPECT_EQ(TSDB_CODE_SUCCESS, tEncodeI32(&encoder, TSDB_CODE_SUCCESS));
  EXPECT_EQ(TSDB_CODE_SUCCESS, tEncodeI32(&encoder, 1));
  EXPECT_EQ(TSDB_CODE_SUCCESS, tEncodeFixed(&encoder, metaFrame.data() + sizeof(int32_t),
                                         metaFrame.size() - sizeof(int32_t)));
  EXPECT_EQ(TSDB_CODE_SUCCESS, tEncodeI32(&encoder, trailingValue));
  tEndEncode(&encoder);
  tEncoderClear(&encoder);
  return frame;
}

}  // namespace

TEST(td_msg_test, create_vtable_rsp_keeps_index_after_legacy_and_reference_metadata) {
  ReferenceCodecFixture fixture;
  SVtableReferenceExt empty = {};
  const SVtableReferenceExt* extensions[] = {nullptr, &empty, &fixture.extension};
  for (const auto* extension : extensions) {
    for (const int32_t index : {0, 7, 8192}) {
      SCOPED_TRACE(index);
      auto frame = encodeEmbeddedVtableMetaReply(extension, index);
      SDecoder decoder = {};
      SVCreateTbRsp output = {};
      tDecoderInit(&decoder, frame.data(), frame.size());
      ASSERT_EQ(TSDB_CODE_SUCCESS, tDecodeSVCreateTbRsp(&decoder, &output));
      EXPECT_EQ(index, output.index);
      ASSERT_NE(nullptr, output.pMeta);
      EXPECT_STREQ("filter_a", output.pMeta->pColRefs[0].filterCondJson);
      if (extension == &fixture.extension) {
        expectReferenceExtension(output.pMeta->referenceExt);
      } else {
        EXPECT_EQ(0, output.pMeta->referenceExt.nReferences);
      }
      EXPECT_TRUE(tDecodeIsEnd(&decoder));
      tFreeSVCreateTbRsp(&output);
      tDecoderClear(&decoder);
    }
  }
}

TEST(td_msg_test, alter_vtable_rsp_keeps_touched_count_after_legacy_and_reference_metadata) {
  ReferenceCodecFixture fixture;
  SVtableReferenceExt empty = {};
  const SVtableReferenceExt* extensions[] = {nullptr, &empty, &fixture.extension};
  for (const auto* extension : extensions) {
    for (const int32_t touched : {0, 5}) {
      SCOPED_TRACE(touched);
      auto frame = encodeEmbeddedVtableMetaReply(extension, touched);
      SDecoder decoder = {};
      SVAlterTbRsp output = {};
      tDecoderInit(&decoder, frame.data(), frame.size());
      ASSERT_EQ(TSDB_CODE_SUCCESS, tDecodeSVAlterTbRsp(&decoder, &output));
      EXPECT_EQ(touched, output.numTouched);
      ASSERT_NE(nullptr, output.pMeta);
      if (extension == &fixture.extension) {
        expectReferenceExtension(output.pMeta->referenceExt);
      } else {
        EXPECT_EQ(0, output.pMeta->referenceExt.nReferences);
      }
      EXPECT_TRUE(tDecodeIsEnd(&decoder));
      tFreeSTableMetaRsp(output.pMeta);
      taosMemoryFree(output.pMeta);
      tDecoderClear(&decoder);
    }
  }
}

TEST(td_msg_test, vtable_reference_extension_roundtrip_and_deep_clone) {
  ReferenceCodecFixture fixture;
  std::vector<uint8_t> frame = encodeReferenceExtension(fixture.extension);
  SVtableReferenceExt decoded = {};
  SDecoder decoder = {};
  tDecoderInit(&decoder, frame.data(), frame.size());
  ASSERT_EQ(TSDB_CODE_SUCCESS, tDecodeVtableReferenceExt(&decoder, &decoded));
  EXPECT_EQ(frame.size(), decoder.pos);
  tDecoderClear(&decoder);
  expectReferenceExtension(decoded);
  EXPECT_EQ(2, decoded.nBindings);
  EXPECT_NE(fixture.references, decoded.pReferences);
  EXPECT_NE(fixture.bindings, decoded.pBindings);
  EXPECT_NE(fixture.declarations, decoded.pDeclarations);

  SVtableReferenceExt cloned = {};
  ASSERT_EQ(TSDB_CODE_SUCCESS, tCloneVtableReferenceExt(&decoded, &cloned));
  EXPECT_NE(decoded.pReferences, cloned.pReferences);
  EXPECT_NE(decoded.pBindings, cloned.pBindings);
  EXPECT_NE(decoded.pDeclarations, cloned.pDeclarations);
  tFreeVtableReferenceExt(&decoded);
  expectReferenceExtension(cloned);
  tFreeVtableReferenceExt(&cloned);
  EXPECT_EQ(0, cloned.nReferences);
  EXPECT_EQ(nullptr, cloned.pReferences);
  EXPECT_EQ(nullptr, cloned.pBindings);
  EXPECT_EQ(nullptr, cloned.pDeclarations);
}

TEST(td_msg_test, vtable_reference_extension_rejects_truncated_or_invalid_contents) {
  ReferenceCodecFixture fixture;
  std::vector<uint8_t> frame = encodeReferenceExtension(fixture.extension);
  for (size_t length = 0; length < frame.size(); ++length) {
    SDecoder decoder = {};
    SVtableReferenceExt decoded = {};
    tDecoderInit(&decoder, frame.data(), length);
    EXPECT_NE(TSDB_CODE_SUCCESS, tDecodeVtableReferenceExt(&decoder, &decoded)) << length;
    EXPECT_EQ(nullptr, decoded.pReferences);
    EXPECT_EQ(nullptr, decoded.pBindings);
    EXPECT_EQ(nullptr, decoded.pDeclarations);
    tDecoderClear(&decoder);
    tFreeVtableReferenceExt(&decoded);
  }

  SEncoder encoder = {};
  fixture.bindings[1].colId = fixture.bindings[0].colId;
  tEncoderInit(&encoder, nullptr, 0);
  EXPECT_EQ(TSDB_CODE_INVALID_MSG, tEncodeVtableReferenceExt(&encoder, &fixture.extension));
  tEncoderClear(&encoder);
  fixture.bindings[1].colId = 7;
  tstrncpy(fixture.bindings[0].alias, "missing", sizeof(fixture.bindings[0].alias));
  tEncoderInit(&encoder, nullptr, 0);
  EXPECT_EQ(TSDB_CODE_INVALID_MSG, tEncodeVtableReferenceExt(&encoder, &fixture.extension));
  tEncoderClear(&encoder);
  fixture.extension.nReferences = TSDB_MAX_VTABLE_REFERENCES + 1;
  tEncoderInit(&encoder, nullptr, 0);
  EXPECT_EQ(TSDB_CODE_INVALID_MSG, tEncodeVtableReferenceExt(&encoder, &fixture.extension));
  tEncoderClear(&encoder);
}

TEST(td_msg_test, create_vtable_preserves_reference_extension_after_existing_tails) {
  ReferenceCodecFixture fixture;
  fixture.extension.nBindings = 1;
  SSchema schemas[2] = {};
  schemas[0].type = TSDB_DATA_TYPE_TIMESTAMP;
  schemas[0].bytes = sizeof(int64_t);
  schemas[0].colId = 1;
  tstrncpy(schemas[0].name, "ts", sizeof(schemas[0].name));
  schemas[1].type = TSDB_DATA_TYPE_DOUBLE;
  schemas[1].bytes = sizeof(double);
  schemas[1].colId = 2;
  tstrncpy(schemas[1].name, "reading", sizeof(schemas[1].name));
  SColRef refs[2] = {};
  refs[0].id = 1;
  refs[1].id = 2;
  refs[1].hasRef = true;
  refs[1].refType = 1;
  tstrncpy(refs[1].refSourceName, "sqlsrc", sizeof(refs[1].refSourceName));
  tstrncpy(refs[1].refDbName, "telemetry", sizeof(refs[1].refDbName));
  tstrncpy(refs[1].refSchemaName, "dbo", sizeof(refs[1].refSchemaName));
  tstrncpy(refs[1].refTableName, "samples_view", sizeof(refs[1].refTableName));
  tstrncpy(refs[1].refColName, "reading", sizeof(refs[1].refColName));
  refs[1].filterCondJson = const_cast<char*>("FILTER_JSON");
  refs[1].filterCondLen = strlen(refs[1].filterCondJson);
  SSeriesEntry series = {};
  tstrncpy(series.alias, "s1", sizeof(series.alias));
  tstrncpy(series.sourceName, "influx", sizeof(series.sourceName));
  tstrncpy(series.dbName, "metrics", sizeof(series.dbName));
  tstrncpy(series.measurementName, "cpu", sizeof(series.measurementName));
  SVCreateTbReq input = {};
  input.type = TSDB_VIRTUAL_NORMAL_TABLE;
  input.name = const_cast<char*>("v_ref");
  input.uid = 51;
  input.ntb.schemaRow.nCols = 2;
  input.ntb.schemaRow.version = 3;
  input.ntb.schemaRow.pSchema = schemas;
  input.colRef.nCols = 2;
  input.colRef.version = 7;
  input.colRef.pColRef = refs;
  input.series.nSeries = 1;
  input.series.pSeries = &series;
  input.referenceExt = fixture.extension;
  SEncoder encoder = {};
  tEncoderInit(&encoder, nullptr, 0);
  ASSERT_EQ(TSDB_CODE_SUCCESS, tEncodeSVCreateTbReq(&encoder, &input));
  int32_t length = encoder.pos;
  tEncoderClear(&encoder);
  std::vector<uint8_t> frame(length);
  tEncoderInit(&encoder, frame.data(), length);
  ASSERT_EQ(TSDB_CODE_SUCCESS, tEncodeSVCreateTbReq(&encoder, &input));
  tEncoderClear(&encoder);
  SVCreateTbReq output = {};
  SDecoder decoder = {};
  tDecoderInit(&decoder, frame.data(), length);
  ASSERT_EQ(TSDB_CODE_SUCCESS, tDecodeSVCreateTbReq(&decoder, &output));
  expectReferenceExtension(output.referenceExt);
  EXPECT_EQ(1, output.referenceExt.nBindings);
  EXPECT_EQ(7, output.colRef.version);
  EXPECT_EQ(2, output.ntb.schemaRow.nCols);
  EXPECT_STREQ("FILTER_JSON", output.colRef.pColRef[1].filterCondJson);
  EXPECT_STREQ("dbo", output.colRef.pColRef[1].refSchemaName);
  EXPECT_EQ(1, output.series.nSeries);
  EXPECT_STREQ("s1", output.series.pSeries[0].alias);
  tdDestroySVCreateTbReq(&output);
  tDecoderClear(&decoder);
}

TEST(td_msg_test, alter_vtable_reference_candidate_and_expected_version_roundtrip) {
  ReferenceCodecFixture fixture;
  const int8_t actions[] = {TSDB_ALTER_TABLE_ADD_REFERENCE, TSDB_ALTER_TABLE_MODIFY_REFERENCE,
                            TSDB_ALTER_TABLE_REMOVE_REFERENCE, TSDB_ALTER_TABLE_ALTER_COLUMN_REF};
  for (int8_t action : actions) {
    SVAlterTbReq input = {};
    input.tbName = const_cast<char*>("v_ref");
    input.action = action;
    input.seriesAlias = const_cast<char*>("RefA");
    input.colName = const_cast<char*>("reading");
    input.refType = 1;
    input.refSourceName = const_cast<char*>("sqlsrc");
    input.refDbName = const_cast<char*>("telemetry");
    input.refSchemaName = const_cast<char*>("dbo");
    input.refTbName = const_cast<char*>("samples_view");
    input.refColName = const_cast<char*>("reading");
    input.hasExpectedRversion = true;
    input.expectedRversion = 123;
    input.referenceExt = fixture.extension;
    SEncoder encoder = {};
    tEncoderInit(&encoder, nullptr, 0);
    ASSERT_EQ(TSDB_CODE_SUCCESS, tEncodeSVAlterTbReq(&encoder, &input));
    int32_t length = encoder.pos;
    tEncoderClear(&encoder);
    std::vector<uint8_t> frame(length);
    tEncoderInit(&encoder, frame.data(), length);
    ASSERT_EQ(TSDB_CODE_SUCCESS, tEncodeSVAlterTbReq(&encoder, &input));
    tEncoderClear(&encoder);
    SVAlterTbReq output = {};
    SDecoder decoder = {};
    tDecoderInit(&decoder, frame.data(), length);
    ASSERT_EQ(TSDB_CODE_SUCCESS, tDecodeSVAlterTbReq(&decoder, &output));
    EXPECT_EQ(action, output.action);
    if (action == TSDB_ALTER_TABLE_ADD_REFERENCE || action == TSDB_ALTER_TABLE_MODIFY_REFERENCE ||
        action == TSDB_ALTER_TABLE_REMOVE_REFERENCE) {
      EXPECT_STREQ("RefA", output.seriesAlias);
    }
    EXPECT_TRUE(output.hasExpectedRversion);
    EXPECT_EQ(123, output.expectedRversion);
    expectReferenceExtension(output.referenceExt);
    destroyAlterTbReq(&output);
    tDecoderClear(&decoder);
  }
}

TEST(td_msg_test, vtagcond_rsp_roundtrips_reference_without_filters) {
  SVTagCondRsp input = {};
  input.rversion = 93;
  input.pBindings = taosArrayInit(1, sizeof(SVtableRuntimeBinding));
  ASSERT_NE(nullptr, input.pBindings);
  SVtableRuntimeBinding binding = {};
  binding.colId = TSDB_VCHILD_OWN_COL_ID_BASE;
  binding.bindingKind = VTABLE_BINDING_REFERENCE;
  tstrncpy(binding.referenceAlias, "r1", sizeof(binding.referenceAlias));
  tstrncpy(binding.timeColumn, "CollectedAt", sizeof(binding.timeColumn));
  ASSERT_NE(nullptr, taosArrayPush(input.pBindings, &binding));
  input.numOfBindings = 1;
  int32_t length = tSerializeSVTagCondRsp(nullptr, 0, &input);
  ASSERT_GT(length, 0);
  std::vector<uint8_t> frame(length);
  ASSERT_EQ(length, tSerializeSVTagCondRsp(frame.data(), length, &input));
  SVTagCondRsp output = {};
  ASSERT_EQ(TSDB_CODE_SUCCESS, tDeserializeSVTagCondRsp(frame.data(), length, &output));
  EXPECT_EQ(0, output.numOfRefs);
  EXPECT_EQ(0, output.numOfFilterConds);
  EXPECT_EQ(93, output.rversion);
  ASSERT_EQ(1, output.numOfBindings);
  auto* decoded = static_cast<SVtableRuntimeBinding*>(taosArrayGet(output.pBindings, 0));
  ASSERT_NE(nullptr, decoded);
  EXPECT_EQ(TSDB_VCHILD_OWN_COL_ID_BASE, decoded->colId);
  EXPECT_EQ(VTABLE_BINDING_REFERENCE, decoded->bindingKind);
  EXPECT_STREQ("r1", decoded->referenceAlias);
  EXPECT_STREQ("CollectedAt", decoded->timeColumn);
  tDestroySVTagCondRsp(&output);
  tDestroySVTagCondRsp(&input);
}

TEST(td_msg_test, vsubtables_reference_metadata_preserves_version_and_distinct_time_axes) {
  SRefColInfo reference = makeSubTableRef(2, "telemetry", "samples_view", "reading", "sqlsrc");
  reference.bindingKind = VTABLE_BINDING_REFERENCE;
  tstrncpy(reference.referenceAlias, "r1", sizeof(reference.referenceAlias));
  tstrncpy(reference.timeColumn, "EventTime", sizeof(reference.timeColumn));
  SVSubTablesRsp input = {};
  input.vgId = 7;
  input.pTables = taosArrayInit(3, POINTER_BYTES);
  ASSERT_NE(nullptr, input.pTables);
  for (int32_t i = 0; i < 3; ++i) {
    if (i == 2) tstrncpy(reference.timeColumn, "CollectedAt", sizeof(reference.timeColumn));
    SVCTableRefCols* table = tBuildSVCTableRefCols(100 + i, 1, &reference, 1, nullptr, 0);
    ASSERT_NE(nullptr, table);
    table->rversion = 20 + i;
    ASSERT_NE(nullptr, taosArrayPush(input.pTables, &table));
  }
  int32_t length = tSerializeSVSubTablesRsp(nullptr, 0, &input);
  ASSERT_GT(length, 0);
  std::vector<uint8_t> frame(length);
  ASSERT_EQ(length, tSerializeSVSubTablesRsp(frame.data(), length, &input));
  SVSubTablesRsp output = {};
  ASSERT_EQ(TSDB_CODE_SUCCESS, tDeserializeSVSubTablesRsp(frame.data(), length, &output));
  ASSERT_EQ(3, taosArrayGetSize(output.pTables));
  auto* first = static_cast<SVCTableRefCols*>(taosArrayGetP(output.pTables, 0));
  auto* same = static_cast<SVCTableRefCols*>(taosArrayGetP(output.pTables, 1));
  auto* other = static_cast<SVCTableRefCols*>(taosArrayGetP(output.pTables, 2));
  EXPECT_EQ(first->pContent, same->pContent);
  EXPECT_NE(first->pContent, other->pContent);
  for (int32_t i = 0; i < 3; ++i) {
    auto* table = static_cast<SVCTableRefCols*>(taosArrayGetP(output.pTables, i));
    EXPECT_EQ(20 + i, table->rversion);
    SRefColInfo decoded = {};
    vctRefColToInfo(table, vctColRefAt(table, 0), &decoded);
    EXPECT_EQ(VTABLE_BINDING_REFERENCE, decoded.bindingKind);
    EXPECT_STREQ("r1", decoded.referenceAlias);
    EXPECT_STREQ(i == 2 ? "CollectedAt" : "EventTime", decoded.timeColumn);
  }
  tDestroySVSubTablesRsp(&output);
  tDestroySVSubTablesRsp(&input);
}

TEST(td_msg_test, federated_reference_param_without_schema_preserves_recursive_child_alignment) {
  SForeignScanOperatorParam foreign = {};
  foreign.paramType = FOREIGN_SCAN_PARAM_SINGLE;
  foreign.bindingKind = VTABLE_BINDING_REFERENCE;
  foreign.referenceUid = 7001;
  foreign.expectedRversion = 17;
  foreign.dstPrecision = TSDB_TIME_PRECISION_MILLI;
  tstrncpy(foreign.sourceName, "mysql", sizeof(foreign.sourceName));
  tstrncpy(foreign.dbName, "telemetry", sizeof(foreign.dbName));
  tstrncpy(foreign.tableName, "samples_view", sizeof(foreign.tableName));
  tstrncpy(foreign.referenceAlias, "r1", sizeof(foreign.referenceAlias));
  tstrncpy(foreign.timeColumn, "EventTime", sizeof(foreign.timeColumn));
  STableScanOperatorParam notify = {};
  notify.paramType = NOTIFY_TYPE_SCAN_PARAM;
  notify.groupid = 42;
  notify.notifyToProcess = true;
  notify.notifyTs = 12345;
  notify.notifyPhase = SCAN_PHASE_NEXT;
  notify.notifyScanGroupId = 77;
  SOperatorParam child = {};
  child.opType = QUERY_NODE_PHYSICAL_PLAN_TABLE_MERGE_SCAN;
  child.downstreamIdx = 4;
  child.value = &notify;
  SOperatorParam input = {};
  input.opType = QUERY_NODE_PHYSICAL_PLAN_FEDERATED_SCAN;
  input.downstreamIdx = 3;
  input.value = &foreign;
  input.pChildren = taosArrayInit(1, POINTER_BYTES);
  ASSERT_NE(nullptr, input.pChildren);
  SOperatorParam* childPointer = &child;
  ASSERT_NE(nullptr, taosArrayPush(input.pChildren, &childPointer));
  SEncoder encoder = {};
  tEncoderInit(&encoder, nullptr, 0);
  ASSERT_EQ(TSDB_CODE_SUCCESS, tSerializeSOperatorParam(&encoder, &input));
  int32_t length = encoder.pos;
  tEncoderClear(&encoder);
  std::vector<uint8_t> frame(length);
  tEncoderInit(&encoder, frame.data(), length);
  ASSERT_EQ(TSDB_CODE_SUCCESS, tSerializeSOperatorParam(&encoder, &input));
  tEncoderClear(&encoder);
  SOperatorParam output = {};
  SDecoder decoder = {};
  tDecoderInit(&decoder, frame.data(), length);
  ASSERT_EQ(TSDB_CODE_SUCCESS, tDeserializeSOperatorParam(&decoder, &output));
  EXPECT_EQ(length, decoder.pos);
  tDecoderClear(&decoder);
  auto* decoded = static_cast<SForeignScanOperatorParam*>(output.value);
  ASSERT_NE(nullptr, decoded);
  EXPECT_EQ(VTABLE_BINDING_REFERENCE, decoded->bindingKind);
  EXPECT_EQ(7001, decoded->referenceUid);
  EXPECT_EQ(17, decoded->expectedRversion);
  EXPECT_STREQ("r1", decoded->referenceAlias);
  EXPECT_STREQ("EventTime", decoded->timeColumn);
  EXPECT_STREQ("", decoded->schemaName);
  ASSERT_EQ(1, taosArrayGetSize(output.pChildren));
  auto* decodedChild = static_cast<SOperatorParam*>(taosArrayGetP(output.pChildren, 0));
  ASSERT_NE(nullptr, decodedChild);
  EXPECT_EQ(QUERY_NODE_PHYSICAL_PLAN_TABLE_MERGE_SCAN, decodedChild->opType);
  EXPECT_EQ(4, decodedChild->downstreamIdx);
  auto* decodedNotify = static_cast<STableScanOperatorParam*>(decodedChild->value);
  ASSERT_NE(nullptr, decodedNotify);
  EXPECT_EQ(42, decodedNotify->groupid);
  EXPECT_EQ(12345, decodedNotify->notifyTs);
  EXPECT_EQ(77, decodedNotify->notifyScanGroupId);
  taosMemoryFree(decodedNotify);
  taosArrayDestroy(decodedChild->pChildren);
  taosMemoryFree(decodedChild);
  taosArrayDestroy(output.pChildren);
  taosArrayDestroy(input.pChildren);
  taosArrayDestroy(decoded->colMap);
  taosMemoryFree(decoded->tagCond);
  taosMemoryFree(decoded->filterCondJson);
  taosMemoryFree(decoded);
}

TEST(td_msg_test, federated_reference_batch_preserves_per_leaf_time_axis_and_versions) {
  SForeignScanOperatorParam foreign = {};
  foreign.paramType = FOREIGN_SCAN_PARAM_BATCH;
  foreign.bindingKind = VTABLE_BINDING_LEGACY;
  tstrncpy(foreign.sourceName, "mysql", sizeof(foreign.sourceName));
  foreign.pBatchTables = taosArrayInit(2, sizeof(SForeignTableInfo));
  ASSERT_NE(nullptr, foreign.pBatchTables);
  const char* times[] = {"EventTime", "CollectedAt"};
  for (int32_t i = 0; i < 2; ++i) {
    SForeignTableInfo table = {};
    tstrncpy(table.dbName, "telemetry", sizeof(table.dbName));
    tstrncpy(table.tableName, "samples_view", sizeof(table.tableName));
    table.bindingKind = VTABLE_BINDING_REFERENCE;
    table.referenceUid = 1000 + i;
    table.expectedRversion = 50 + i;
    table.virtualChildUid = 2000 + i;
    table.scanParamId = 3000 + i;
    tstrncpy(table.referenceAlias, "r1", sizeof(table.referenceAlias));
    tstrncpy(table.timeColumn, times[i], sizeof(table.timeColumn));
    ASSERT_NE(nullptr, taosArrayPush(foreign.pBatchTables, &table));
  }
  SOperatorParam input = {};
  input.opType = QUERY_NODE_PHYSICAL_PLAN_FEDERATED_SCAN;
  input.value = &foreign;
  SEncoder encoder = {};
  tEncoderInit(&encoder, nullptr, 0);
  ASSERT_EQ(TSDB_CODE_SUCCESS, tSerializeSOperatorParam(&encoder, &input));
  int32_t length = encoder.pos;
  tEncoderClear(&encoder);
  std::vector<uint8_t> frame(length);
  tEncoderInit(&encoder, frame.data(), length);
  ASSERT_EQ(TSDB_CODE_SUCCESS, tSerializeSOperatorParam(&encoder, &input));
  tEncoderClear(&encoder);
  SOperatorParam output = {};
  SDecoder decoder = {};
  tDecoderInit(&decoder, frame.data(), length);
  ASSERT_EQ(TSDB_CODE_SUCCESS, tDeserializeSOperatorParam(&decoder, &output));
  EXPECT_EQ(length, decoder.pos);
  tDecoderClear(&decoder);
  auto* decoded = static_cast<SForeignScanOperatorParam*>(output.value);
  ASSERT_NE(nullptr, decoded);
  EXPECT_EQ(VTABLE_BINDING_LEGACY, decoded->bindingKind);
  ASSERT_EQ(2, taosArrayGetSize(decoded->pBatchTables));
  for (int32_t i = 0; i < 2; ++i) {
    auto* table = static_cast<SForeignTableInfo*>(taosArrayGet(decoded->pBatchTables, i));
    ASSERT_NE(nullptr, table);
    EXPECT_EQ(VTABLE_BINDING_REFERENCE, table->bindingKind);
    EXPECT_EQ(1000 + i, table->referenceUid);
    EXPECT_EQ(50 + i, table->expectedRversion);
    EXPECT_EQ(2000 + i, table->virtualChildUid);
    EXPECT_EQ(3000 + i, table->scanParamId);
    EXPECT_STREQ("r1", table->referenceAlias);
    EXPECT_STREQ(times[i], table->timeColumn);
    EXPECT_STREQ("", table->schemaName);
    taosArrayDestroy(table->colMap);
    taosMemoryFree(table->tagCond);
    taosMemoryFree(table->filterCondJson);
    taosMemoryFree(table->pPushedCondJson);
  }
  taosArrayDestroy(decoded->colMap);
  taosArrayDestroy(decoded->pBatchTables);
  taosMemoryFree(decoded->tagCond);
  taosMemoryFree(decoded->filterCondJson);
  taosMemoryFree(decoded);
  taosArrayDestroy(output.pChildren);
  taosArrayDestroy(foreign.pBatchTables);
}

TEST(StreamResolvePhysicalIdentity, ResponseRoundTrip) {
  SVTableRefResolveRsp source{};
  source.items = taosArrayInit(2, sizeof(SVTableRefResolveRspItem));
  ASSERT_NE(source.items, nullptr);
  for (int64_t uid : {INT64_C(0), INT64_C(8297642818056307102)}) {
    SVTableRefResolveRspItem item{};
    item.terminated = true;
    item.nextRef.kind = STREAM_VREF_KIND_COL;
    item.nextRef.hasRef = true;
    item.physicalUid = uid;
    if (uid != 0) {
      item.nextRef.kind = STREAM_VREF_KIND_TAG;
      item.nextRef.hasRef = false;
      item.tagType = TSDB_DATA_TYPE_VARCHAR;
      item.tagData = static_cast<char*>(taosMemoryCalloc(1, 1));
      ASSERT_NE(nullptr, item.tagData);
      item.nextRef.tagCondJson = taosStrdup("{\"device\":\"one\"}");
      ASSERT_NE(nullptr, item.nextRef.tagCondJson);
      item.nextRef.tagCondLen = strlen(item.nextRef.tagCondJson);
    }
    ASSERT_NE(taosArrayPush(source.items, &item), nullptr);
  }
  int32_t size = tSerializeSVTableRefResolveRsp(nullptr, 0, &source);
  ASSERT_GT(size, 0);
  vector<uint8_t> bytes(size);
  ASSERT_EQ(tSerializeSVTableRefResolveRsp(bytes.data(), size, &source), size);
  SVTableRefResolveRsp decoded{};
  ASSERT_EQ(tDeserializeSVTableRefResolveRsp(bytes.data(), size, &decoded), 0);
  ASSERT_EQ(taosArrayGetSize(decoded.items), 2);
  for (int32_t i = 0; i < 2; ++i) {
    auto* expected = static_cast<SVTableRefResolveRspItem*>(taosArrayGet(source.items, i));
    auto* actual = static_cast<SVTableRefResolveRspItem*>(taosArrayGet(decoded.items, i));
    EXPECT_EQ(actual->physicalUid, expected->physicalUid);
    EXPECT_EQ(actual->terminated, expected->terminated);
    EXPECT_EQ(actual->nextRef.kind, expected->nextRef.kind);
    EXPECT_EQ(actual->nextRef.hasRef, expected->nextRef.hasRef);
    EXPECT_EQ(actual->tagLen, expected->tagLen);
    EXPECT_EQ(actual->tagType, expected->tagType);
    EXPECT_EQ(actual->tagData == nullptr, expected->tagData == nullptr);
    EXPECT_EQ(actual->nextRef.tagCondLen, expected->nextRef.tagCondLen);
    if (expected->nextRef.tagCondJson) EXPECT_STREQ(actual->nextRef.tagCondJson, expected->nextRef.tagCondJson);
    else EXPECT_EQ(nullptr, actual->nextRef.tagCondJson);
  }
  tFreeSVTableRefResolveRsp(&decoded);
  tFreeSVTableRefResolveRsp(&source);
}

TEST(StreamResolvePhysicalIdentity, AbsentTailLeavesPhysicalIdentityUnknown) {
  SVTableRefResolveRsp source{};
  source.items = taosArrayInit(1, sizeof(SVTableRefResolveRspItem));
  ASSERT_NE(source.items, nullptr);
  SVTableRefResolveRspItem item{};
  item.terminated = true;
  item.nextRef.kind = STREAM_VREF_KIND_COL;
  item.nextRef.hasRef = true;
  ASSERT_NE(taosArrayPush(source.items, &item), nullptr);

  int32_t size = tSerializeSVTableRefResolveRsp(nullptr, 0, &source);
  ASSERT_GT(size, 0);
  vector<uint8_t> bytes(size);
  ASSERT_EQ(tSerializeSVTableRefResolveRsp(bytes.data(), size, &source), size);
  SVTableRefResolveRsp decoded{};
  ASSERT_EQ(tDeserializeSVTableRefResolveRsp(bytes.data(), size, &decoded), 0);
  ASSERT_EQ(taosArrayGetSize(decoded.items), 1);
  auto* actual = static_cast<SVTableRefResolveRspItem*>(taosArrayGet(decoded.items, 0));
  EXPECT_EQ(actual->physicalUid, 0);
  tFreeSVTableRefResolveRsp(&decoded);
  tFreeSVTableRefResolveRsp(&source);
}

TEST(StreamResolvePhysicalIdentity, RejectsUnknownVersionAndTruncatedIdentity) {
  SVTableRefResolveRsp source{};
  source.items = taosArrayInit(1, sizeof(SVTableRefResolveRspItem));
  ASSERT_NE(source.items, nullptr);
  SVTableRefResolveRspItem item{};
  item.terminated = true;
  item.nextRef.kind = STREAM_VREF_KIND_COL;
  item.nextRef.hasRef = true;
  item.physicalUid = 123;
  ASSERT_NE(taosArrayPush(source.items, &item), nullptr);
  const int32_t size = tSerializeSVTableRefResolveRsp(nullptr, 0, &source);
  ASSERT_GT(size, 9);
  vector<uint8_t> bytes(size);
  ASSERT_EQ(size, tSerializeSVTableRefResolveRsp(bytes.data(), size, &source));
  // The final extension is one version byte followed by one fixed-width UID.
  const int32_t tail = size - sizeof(int64_t) - sizeof(int8_t);
  ASSERT_EQ(1, bytes[tail]);
  bytes[tail] = 2;
  SVTableRefResolveRsp decoded{};
  EXPECT_NE(0, tDeserializeSVTableRefResolveRsp(bytes.data(), size, &decoded));
  EXPECT_EQ(nullptr, decoded.items);
  bytes[tail] = 1;
  for (int32_t length = tail + 1; length < size; ++length) {
    vector<uint8_t> truncated(bytes.begin(), bytes.begin() + length);
    int32_t frameLength = length - sizeof(int32_t);
    memcpy(truncated.data(), &frameLength, sizeof(frameLength));
    EXPECT_NE(0, tDeserializeSVTableRefResolveRsp(truncated.data(), length, &decoded));
    EXPECT_EQ(nullptr, decoded.items);
  }
  // Remove the entire identity extension, preserving both preceding extensions.
  bytes.resize(tail);
  int32_t frameLength = tail - sizeof(int32_t);
  memcpy(bytes.data(), &frameLength, sizeof(frameLength));
  static_cast<SVTableRefResolveRspItem*>(taosArrayGet(source.items, 0))->physicalUid = 0;
  const int32_t absentSize = tSerializeSVTableRefResolveRsp(nullptr, 0, &source);
  ASSERT_EQ(tail, absentSize);
  vector<uint8_t> absent(absentSize);
  ASSERT_EQ(absentSize, tSerializeSVTableRefResolveRsp(absent.data(), absentSize, &source));
  EXPECT_EQ(bytes, absent);
  ASSERT_EQ(0, tDeserializeSVTableRefResolveRsp(bytes.data(), tail, &decoded));
  ASSERT_EQ(1, taosArrayGetSize(decoded.items));
  EXPECT_EQ(0, static_cast<SVTableRefResolveRspItem*>(taosArrayGet(decoded.items, 0))->physicalUid);
  tFreeSVTableRefResolveRsp(&decoded);
  tFreeSVTableRefResolveRsp(&source);
}
