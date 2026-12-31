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

#include <algorithm>
#include <memory>
#include <vector>

#include "streamMsg.h"
#include "libs/nodes/querynodes.h"
#include "tdatablock.h"
#include "tjson.h"
#include "tsimplehash.h"

extern "C" {
int32_t tEncodeSStmTaskDeploy(SEncoder*, const SStmTaskDeploy*);
int32_t tDecodeSStmTaskDeploy(SDecoder*, SStmTaskDeploy*);
int32_t tDecodeStreamTask(SDecoder*, SStreamTask*);
void    tFreeSStmTaskDeploy(void*);
int32_t tEncodeSStreamReaderDeployMsg(SEncoder*, const SStreamReaderDeployMsg*);
int32_t tDecodeSStreamReaderDeployMsg(SDecoder*, SStreamReaderDeployMsg*);
void    tFreeSStreamReaderDeployMsg(SStreamReaderDeployMsg*);
int32_t tEncodeSStreamTriggerDeployMsg(SEncoder* pEncoder, const SStreamTriggerDeployMsg* pMsg);
int32_t tDecodeSStreamTriggerDeployMsg(SDecoder* pDecoder, SStreamTriggerDeployMsg* pMsg);
void    tFreeSStreamTriggerDeployMsg(SStreamTriggerDeployMsg* pTrigger);
}

namespace {

struct CreateStreamReqCleanup {
  void operator()(SCMCreateStreamReq* pReq) const { tFreeSCMCreateStreamReq(pReq); }
};

struct TriggerDeployMsgCleanup {
  void operator()(SStreamTriggerDeployMsg* pMsg) const { tFreeSStreamTriggerDeployMsg(pMsg); }
};

struct TaosMemoryCleanup {
  void operator()(char* p) const { taosMemoryFree(p); }
};

}  // namespace

TEST(StreamMsgTest, HistoricalCalculationTagVersionIsOptionalAndPreservedOnContinuation) {
  for (ESTriggerPullType type : {STRIGGER_PULL_TSDB_CALC_DATA, STRIGGER_PULL_TSDB_CALC_DATA_NEXT}) {
    for (int64_t version : {int64_t{0}, int64_t{42}, int64_t{-1}, int64_t{43}}) {
      SSTriggerPullRequestUnion src{};
      src.base.type = type;
      src.base.sessionId = STREAM_TRIGGER_HISTORY_SESSIONID;
      src.tsdbCalcDataReq.ver = 42;
      src.tsdbCalcDataReq.historyTagVersion = version;
      int32_t length = tSerializeSTriggerPullRequest(nullptr, 0, &src.base);
      ASSERT_GT(length, 0);
      std::vector<uint8_t> bytes(length);
      ASSERT_EQ(length, tSerializeSTriggerPullRequest(bytes.data(), length, &src.base));
      SSTriggerPullRequestUnion decoded{};
      decoded.tsdbCalcDataReq.historyTagVersion = 123;
      int32_t code = tDeserializeSTriggerPullRequest(bytes.data(), length, &decoded);
      if (version < 0 || (version == 43 && type == STRIGGER_PULL_TSDB_CALC_DATA)) {
        EXPECT_EQ(TSDB_CODE_INVALID_MSG, code);
      } else {
        ASSERT_EQ(0, code);
        EXPECT_EQ(version, decoded.tsdbCalcDataReq.historyTagVersion);
      }
      tDestroySTriggerPullRequest(&decoded);
    }
  }
}

TEST(StreamMsgTest, HistoricalTriggerTagVersionIsOptionalAndPreservedOnContinuation) {
  for (ESTriggerPullType type : {STRIGGER_PULL_TSDB_TS_DATA, STRIGGER_PULL_TSDB_TRIGGER_DATA,
                               STRIGGER_PULL_TSDB_TRIGGER_DATA_NEXT}) {
    for (int64_t version : {int64_t{0}, int64_t{42}, int64_t{-1}, int64_t{43}}) {
      SSTriggerPullRequestUnion src = {};
      src.base.type = type;
      src.base.sessionId = STREAM_TRIGGER_HISTORY_SESSIONID;
      if (type == STRIGGER_PULL_TSDB_TS_DATA) {
        src.tsdbTsDataReq.ver = 42;
        src.tsdbTsDataReq.uid = 99;
        src.tsdbTsDataReq.historyTagVersion = version;
      } else {
        src.tsdbTriggerDataReq.ver = 42;
        src.tsdbTriggerDataReq.gid = 99;
        src.tsdbTriggerDataReq.historyTagVersion = version;
      }
      int32_t len = tSerializeSTriggerPullRequest(nullptr, 0, &src.base);
      ASSERT_GT(len, 0);
      std::vector<uint8_t> bytes(len);
      ASSERT_EQ(len, tSerializeSTriggerPullRequest(bytes.data(), len, &src.base));
      SSTriggerPullRequestUnion dst = {};
      if (type == STRIGGER_PULL_TSDB_TS_DATA) {
        dst.tsdbTsDataReq.historyTagVersion = 123;
      } else {
        dst.tsdbTriggerDataReq.historyTagVersion = 123;
      }
      int32_t code = tDeserializeSTriggerPullRequest(bytes.data(), len, &dst);
      if (version < 0 || (version == 43 && type != STRIGGER_PULL_TSDB_TRIGGER_DATA_NEXT)) {
        EXPECT_EQ(TSDB_CODE_INVALID_MSG, code);
      } else {
        ASSERT_EQ(TSDB_CODE_SUCCESS, code);
        EXPECT_EQ(version, type == STRIGGER_PULL_TSDB_TS_DATA ? dst.tsdbTsDataReq.historyTagVersion
                                                             : dst.tsdbTriggerDataReq.historyTagVersion);
      }
      tDestroySTriggerPullRequest(&dst);
      // The trailing capability byte is optional on the wire, so dropping only that byte still decodes.
      for (int32_t truncated = 0; truncated < len - 1; ++truncated) {
        SSTriggerPullRequestUnion invalid = {};
        EXPECT_NE(TSDB_CODE_SUCCESS, tDeserializeSTriggerPullRequest(bytes.data(), truncated, &invalid));
        tDestroySTriggerPullRequest(&invalid);
      }
    }
  }
}

TEST(StreamMsgTest, WalRecoveryHistoryMembersAreOptionalAndValidated) {
  for (ESTriggerPullType type : {STRIGGER_PULL_WAL_META_NEW, STRIGGER_PULL_WAL_META_DATA_NEW}) {
    SSTriggerPullRequestUnion src = {};
    src.base.type = type;
    int64_t* version = type == STRIGGER_PULL_WAL_META_NEW ? &src.walMetaNewReq.historyVersion
                                                        : &src.walMetaDataNewReq.historyVersion;
    SArray** groups = type == STRIGGER_PULL_WAL_META_NEW ? &src.walMetaNewReq.historyGroups
                                                       : &src.walMetaDataNewReq.historyGroups;
    bool* strict = type == STRIGGER_PULL_WAL_META_NEW ? &src.walMetaNewReq.requireAllVersions
                                                    : &src.walMetaDataNewReq.requireAllVersions;
    for (bool history : {false, true}) {
      if (history) {
        *version = 41;
        *strict = true;
        *groups = taosArrayInit(2, sizeof(int64_t));
        ASSERT_NE(nullptr, *groups);
        for (int64_t gid : {int64_t{0}, int64_t{123}}) ASSERT_NE(nullptr, taosArrayPush(*groups, &gid));
      }
      int32_t len = tSerializeSTriggerPullRequest(nullptr, 0, &src.base);
      ASSERT_GT(len, 0);
      std::vector<uint8_t> bytes(len);
      ASSERT_EQ(len, tSerializeSTriggerPullRequest(bytes.data(), len, &src.base));
      SSTriggerPullRequestUnion dst = {};
      ASSERT_EQ(0, tDeserializeSTriggerPullRequest(bytes.data(), len, &dst));
      EXPECT_EQ(*version, type == STRIGGER_PULL_WAL_META_NEW ? dst.walMetaNewReq.historyVersion
                                                          : dst.walMetaDataNewReq.historyVersion);
      SArray* decoded = type == STRIGGER_PULL_WAL_META_NEW ? dst.walMetaNewReq.historyGroups
                                                         : dst.walMetaDataNewReq.historyGroups;
      ASSERT_EQ(history ? 2 : 0, taosArrayGetSize(decoded));
      if (history) EXPECT_EQ(123, *static_cast<int64_t*>(taosArrayGet(decoded, 1)));
      tDestroySTriggerPullRequest(&dst);
      // The trailing capability byte is optional on the wire, so dropping only that byte still decodes.
      for (int32_t truncated = 0; truncated < len - 1; ++truncated) {
        SSTriggerPullRequestUnion invalid = {};
        EXPECT_NE(0, tDeserializeSTriggerPullRequest(bytes.data(), truncated, &invalid));
        tDestroySTriggerPullRequest(&invalid);
      }
      if (history) {
        SDecoder decoder = {};
        tDecoderInit(&decoder, bytes.data(), len);
        int32_t frameSize = 0;
        ASSERT_EQ(0, tDecodeI32(&decoder, &frameSize));
        const size_t frameEnd = decoder.pos + frameSize;
        tDecoderClear(&decoder);
        ASSERT_EQ(frameEnd + 1, bytes.size());
        const size_t tailSize = 2 * sizeof(int64_t) + sizeof(int32_t);
        ASSERT_GE(frameEnd, tailSize);
        uint8_t* countField = bytes.data() + frameEnd - tailSize;
        int32_t count = 0;
        memcpy(&count, countField, sizeof(count));
        ASSERT_EQ(2, count);
        count = INT32_MAX;
        memcpy(countField, &count, sizeof(count));
        EXPECT_EQ(TSDB_CODE_INVALID_MSG, tDeserializeSTriggerPullRequest(bytes.data(), len, &dst));
        tDestroySTriggerPullRequest(&dst);
      }
    }
    *strict = false;
    EXPECT_EQ(TSDB_CODE_INVALID_MSG, tSerializeSTriggerPullRequest(nullptr, 0, &src.base));
    *strict = true;
    *version = 0;
    EXPECT_EQ(TSDB_CODE_INVALID_MSG, tSerializeSTriggerPullRequest(nullptr, 0, &src.base));
    *version = -1;
    EXPECT_EQ(TSDB_CODE_INVALID_MSG, tSerializeSTriggerPullRequest(nullptr, 0, &src.base));
    tDestroySTriggerPullRequest(&src);
  }
}

TEST(StreamMsgTest, WalDataRequestStrictReplayFlagIsOptional) {
  for (ESTriggerPullType type : {STRIGGER_PULL_WAL_DATA_NEW, STRIGGER_PULL_WAL_CALC_DATA_NEW}) {
    SSTriggerWalDataNewRequest src = {};
    src.base.type = type;
    src.versions = taosArrayInit(1, sizeof(int64_t));
    src.ranges = tSimpleHashInit(1, taosGetDefaultHashFunction(TSDB_DATA_TYPE_UBIGINT));
    ASSERT_NE(nullptr, src.versions);
    ASSERT_NE(nullptr, src.ranges);
    int64_t version = 42;
    ASSERT_NE(nullptr, taosArrayPush(src.versions, &version));

    for (bool strict : {false, true}) {
      src.requireAllVersions = strict;
      int32_t len = tSerializeSTriggerPullRequest(nullptr, 0, &src.base);
      ASSERT_GT(len, 0);
      std::vector<uint8_t> bytes(len);
      ASSERT_EQ(len, tSerializeSTriggerPullRequest(bytes.data(), len, &src.base));
      SSTriggerPullRequestUnion dst = {};
      ASSERT_EQ(TSDB_CODE_SUCCESS, tDeserializeSTriggerPullRequest(bytes.data(), len, &dst));
      EXPECT_EQ(strict, dst.walDataNewReq.requireAllVersions);
      ASSERT_EQ(1, taosArrayGetSize(dst.walDataNewReq.versions));
      EXPECT_EQ(version, *static_cast<int64_t*>(taosArrayGet(dst.walDataNewReq.versions, 0)));
      tDestroySTriggerPullRequest(&dst);
    }
    taosArrayDestroy(src.versions);
    tSimpleHashCleanup(src.ranges);
  }
}

TEST(StreamMsgTest, WalMetaHistoryMembersRoundTrip) {
  SSTriggerPullRequestUnion src = {};
  src.base.type = STRIGGER_PULL_WAL_META_DATA_NEW;
  src.walMetaDataNewReq.requireAllVersions = true;
  src.walMetaDataNewReq.lastVer = 100;
  src.walMetaDataNewReq.historyVersion = 41;
  src.walMetaDataNewReq.historyGroups = taosArrayInit(2, sizeof(int64_t));
  ASSERT_NE(nullptr, src.walMetaDataNewReq.historyGroups);
  for (int64_t gid : {0, 123}) ASSERT_NE(nullptr, taosArrayPush(src.walMetaDataNewReq.historyGroups, &gid));
  int32_t len = tSerializeSTriggerPullRequest(nullptr, 0, &src.base);
  ASSERT_GT(len, 0);
  std::vector<uint8_t> bytes(len);
  ASSERT_EQ(len, tSerializeSTriggerPullRequest(bytes.data(), len, &src.base));
  SSTriggerPullRequestUnion dst = {};
  ASSERT_EQ(0, tDeserializeSTriggerPullRequest(bytes.data(), len, &dst));
  EXPECT_EQ(41, dst.walMetaDataNewReq.historyVersion);
  ASSERT_EQ(2, taosArrayGetSize(dst.walMetaDataNewReq.historyGroups));
  EXPECT_EQ(0, *static_cast<int64_t*>(taosArrayGet(dst.walMetaDataNewReq.historyGroups, 0)));
  EXPECT_EQ(123, *static_cast<int64_t*>(taosArrayGet(dst.walMetaDataNewReq.historyGroups, 1)));
  tDestroySTriggerPullRequest(&dst);
  // The trailing capability byte is optional on the wire, so dropping only that byte still decodes.
  for (int32_t truncated = len - 28; truncated < len - 1; ++truncated) {
    SSTriggerPullRequestUnion invalid = {};
    EXPECT_NE(0, tDeserializeSTriggerPullRequest(bytes.data(), truncated, &invalid));
    tDestroySTriggerPullRequest(&invalid);
  }
  src.walMetaDataNewReq.requireAllVersions = false;
  EXPECT_LT(tSerializeSTriggerPullRequest(nullptr, 0, &src.base), 0);
  src.walMetaDataNewReq.requireAllVersions = true;
  taosArrayClear(src.walMetaDataNewReq.historyGroups);
  len = tSerializeSTriggerPullRequest(nullptr, 0, &src.base);
  ASSERT_GT(len, 0);
  bytes.resize(len);
  ASSERT_EQ(len, tSerializeSTriggerPullRequest(bytes.data(), len, &src.base));
  SSTriggerPullRequestUnion reused = {};
  ASSERT_EQ(0, tDeserializeSTriggerPullRequest(bytes.data(), len, &reused));
  EXPECT_EQ(src.walMetaDataNewReq.historyVersion, reused.walMetaDataNewReq.historyVersion);
  EXPECT_EQ(0, taosArrayGetSize(reused.walMetaDataNewReq.historyGroups));
  tDestroySTriggerPullRequest(&reused);
  tDestroySTriggerPullRequest(&src);
}

TEST(StreamMsgTest, WalHistoryValidationAcknowledgmentIsOptional) {
  for (int64_t version : {0, 41}) {
    SSTriggerWalNewRsp src = {};
    src.checkedHistoryVersion = version;
    src.ver = 100;
    int32_t len = tSerializeSStreamWalDataResponse(nullptr, 0, &src);
    ASSERT_GT(len, 0);
    std::vector<uint8_t> bytes(len);
    ASSERT_EQ(len, tSerializeSStreamWalDataResponse(bytes.data(), len, &src));
    SSTriggerWalNewRsp dst = {};
    dst.checkedHistoryVersion = -1;
    ASSERT_EQ(0, tDeserializeSStreamWalDataResponse(bytes.data(), len, &dst, nullptr));
    EXPECT_EQ(version, dst.checkedHistoryVersion);
    EXPECT_EQ(100, dst.ver);
    taosArrayDestroy(dst.groupInfos);
  }
}

TEST(StreamMsgTest, WalRestartReplayRequestRoundTrip) {
  for (ESTriggerPullType type : {STRIGGER_PULL_WAL_META_NEW, STRIGGER_PULL_WAL_META_DATA_NEW}) {
    SSTriggerPullRequestUnion src = {};
    src.base.type = type;
    int64_t *lastVer = type == STRIGGER_PULL_WAL_META_NEW ? &src.walMetaNewReq.lastVer
                                                         : &src.walMetaDataNewReq.lastVer;
    int64_t *cutoffUs = type == STRIGGER_PULL_WAL_META_NEW
                            ? &src.walMetaNewReq.restartReplayCutoffUs
                            : &src.walMetaDataNewReq.restartReplayCutoffUs;
    int64_t *endVer = type == STRIGGER_PULL_WAL_META_NEW ? &src.walMetaNewReq.restartReplayEndVer
                                                        : &src.walMetaDataNewReq.restartReplayEndVer;
    bool *lookup = type == STRIGGER_PULL_WAL_META_NEW ? &src.walMetaNewReq.restartReplayLookup
                                                     : &src.walMetaDataNewReq.restartReplayLookup;
    bool *requireAllVersions = type == STRIGGER_PULL_WAL_META_NEW ? &src.walMetaNewReq.requireAllVersions
                                                               : &src.walMetaDataNewReq.requireAllVersions;
    *lastVer = 42;
    *cutoffUs = 123456;
    *endVer = 77;
    for (bool strict : {false, true}) {
      *requireAllVersions = strict;
      for (bool restartLookup : {false, true}) {
        *lookup = restartLookup;
        int32_t len = tSerializeSTriggerPullRequest(nullptr, 0, &src.base);
        ASSERT_GT(len, 0);
        std::vector<uint8_t> bytes(len);
        ASSERT_EQ(len, tSerializeSTriggerPullRequest(bytes.data(), len, &src.base));
        SSTriggerPullRequestUnion dst = {};
        ASSERT_EQ(TSDB_CODE_SUCCESS, tDeserializeSTriggerPullRequest(bytes.data(), len, &dst));
        if (type == STRIGGER_PULL_WAL_META_NEW) {
          EXPECT_EQ(*cutoffUs, dst.walMetaNewReq.restartReplayCutoffUs);
          EXPECT_EQ(*endVer, dst.walMetaNewReq.restartReplayEndVer);
          EXPECT_EQ(restartLookup, dst.walMetaNewReq.restartReplayLookup);
          EXPECT_EQ(strict, dst.walMetaNewReq.requireAllVersions);
        } else {
          EXPECT_EQ(*cutoffUs, dst.walMetaDataNewReq.restartReplayCutoffUs);
          EXPECT_EQ(*endVer, dst.walMetaDataNewReq.restartReplayEndVer);
          EXPECT_EQ(restartLookup, dst.walMetaDataNewReq.restartReplayLookup);
          EXPECT_EQ(strict, dst.walMetaDataNewReq.requireAllVersions);
        }
        tDestroySTriggerPullRequest(&dst);
      }
    }

    *endVer = 0;
    *lookup = true;
    EXPECT_LT(tSerializeSTriggerPullRequest(nullptr, 0, &src.base), 0);
  }
}

TEST(StreamMsgTest, WalRestartReplayDecodeResetsAbsentFieldsOnReuse) {
  auto setReplayFields = [](SSTriggerPullRequestUnion* pReq, int64_t cutoffUs, int64_t endVer, bool lookup) {
    if (pReq->base.type == STRIGGER_PULL_WAL_META_NEW) {
      pReq->walMetaNewReq.restartReplayCutoffUs = cutoffUs;
      pReq->walMetaNewReq.restartReplayEndVer = endVer;
      pReq->walMetaNewReq.restartReplayLookup = lookup;
    } else {
      pReq->walMetaDataNewReq.restartReplayCutoffUs = cutoffUs;
      pReq->walMetaDataNewReq.restartReplayEndVer = endVer;
      pReq->walMetaDataNewReq.restartReplayLookup = lookup;
    }
  };
  auto expectReplayFields = [](const SSTriggerPullRequestUnion& req, int64_t cutoffUs, int64_t endVer, bool lookup) {
    if (req.base.type == STRIGGER_PULL_WAL_META_NEW) {
      EXPECT_EQ(cutoffUs, req.walMetaNewReq.restartReplayCutoffUs);
      EXPECT_EQ(endVer, req.walMetaNewReq.restartReplayEndVer);
      EXPECT_EQ(lookup, req.walMetaNewReq.restartReplayLookup);
    } else {
      EXPECT_EQ(cutoffUs, req.walMetaDataNewReq.restartReplayCutoffUs);
      EXPECT_EQ(endVer, req.walMetaDataNewReq.restartReplayEndVer);
      EXPECT_EQ(lookup, req.walMetaDataNewReq.restartReplayLookup);
    }
  };

  for (ESTriggerPullType type : {STRIGGER_PULL_WAL_META_NEW, STRIGGER_PULL_WAL_META_DATA_NEW}) {
    SCOPED_TRACE(type);
    SSTriggerPullRequestUnion replay{};
    replay.base.type = type;
    setReplayFields(&replay, 123456, 105, true);
    int32_t replayLen = tSerializeSTriggerPullRequest(nullptr, 0, &replay.base);
    ASSERT_GT(replayLen, 0);
    std::vector<uint8_t> replayBytes(replayLen);
    ASSERT_EQ(replayLen, tSerializeSTriggerPullRequest(replayBytes.data(), replayLen, &replay.base));

    SSTriggerPullRequestUnion reused{};
    ASSERT_EQ(TSDB_CODE_SUCCESS, tDeserializeSTriggerPullRequest(replayBytes.data(), replayLen, &reused));
    expectReplayFields(reused, 123456, 105, true);
    tDestroySTriggerPullRequest(&reused);

    SSTriggerPullRequestUnion legacy{};
    legacy.base.type = type;
    int32_t legacyLen = tSerializeSTriggerPullRequest(nullptr, 0, &legacy.base);
    ASSERT_GT(legacyLen, 0);
    std::vector<uint8_t> legacyBytes(legacyLen);
    ASSERT_EQ(legacyLen, tSerializeSTriggerPullRequest(legacyBytes.data(), legacyLen, &legacy.base));

    ASSERT_EQ(TSDB_CODE_SUCCESS, tDeserializeSTriggerPullRequest(legacyBytes.data(), legacyLen, &reused));
    expectReplayFields(reused, 0, 0, false);
    int32_t reencodedLen = tSerializeSTriggerPullRequest(nullptr, 0, &reused.base);
    ASSERT_EQ(legacyLen, reencodedLen);
    std::vector<uint8_t> reencoded(reencodedLen);
    ASSERT_EQ(reencodedLen, tSerializeSTriggerPullRequest(reencoded.data(), reencodedLen, &reused.base));
    SSTriggerPullRequestUnion decoded{};
    ASSERT_EQ(TSDB_CODE_SUCCESS, tDeserializeSTriggerPullRequest(reencoded.data(), reencodedLen, &decoded));
    expectReplayFields(decoded, 0, 0, false);
    tDestroySTriggerPullRequest(&decoded);
    tDestroySTriggerPullRequest(&reused);
  }
}

TEST(StreamMsgTest, WalRestartReplayResponseIsOptional) {
  for (bool resolved : {false, true}) {
    for (int64_t replayStartVer : {int64_t{0}, int64_t{42}}) {
      if (!resolved && replayStartVer != 0) continue;
      SSTriggerWalNewRsp src = {};
      src.ver = 100;
      src.verTime = 1000;
      src.restartReplayResolved = resolved;
      src.replayStartVer = replayStartVer;
      int32_t len = tSerializeSStreamWalDataResponse(nullptr, 0, &src);
      ASSERT_GT(len, 0);
      std::vector<uint8_t> bytes(len);
      ASSERT_EQ(len, tSerializeSStreamWalDataResponse(bytes.data(), len, &src));

      SSTriggerWalNewRsp dst = {};
      ASSERT_EQ(TSDB_CODE_SUCCESS, tDeserializeSStreamWalDataResponse(bytes.data(), len, &dst, nullptr));
      EXPECT_EQ(resolved, dst.restartReplayResolved);
      EXPECT_EQ(replayStartVer, dst.replayStartVer);
      EXPECT_EQ(100, dst.ver);
      EXPECT_EQ(1000, dst.verTime);
      taosArrayDestroy(dst.groupInfos);
    }
  }
}

TEST(StreamMsgTest, WalRestartReplayResponseRejectsUnknownBlockFlags) {
  SSTriggerWalNewRsp src = {};
  src.ver = 100;
  src.verTime = 1000;
  src.restartReplayResolved = true;
  src.replayStartVer = 42;
  int32_t len = tSerializeSStreamWalDataResponse(nullptr, 0, &src);
  ASSERT_GT(len, 0);
  std::vector<uint8_t> bytes(len);
  ASSERT_EQ(len, tSerializeSStreamWalDataResponse(bytes.data(), len, &src));

  for (uint8_t unknown : {uint8_t{0x10}, uint8_t{0x18}, uint8_t{0x80}}) {
    SCOPED_TRACE(unknown);
    std::vector<uint8_t> invalid = bytes;
    invalid[sizeof(int32_t)] = unknown;
    SSTriggerWalNewRsp dst = {};
    EXPECT_EQ(TSDB_CODE_INVALID_MSG,
              tDeserializeSStreamWalDataResponse(invalid.data(), len, &dst, nullptr));
    taosArrayDestroy(dst.groupInfos);
  }
}

TEST(StreamMsgTest, WalDataResponseRejectsBlockSizeOverflow) {
  SSDataBlock* block = nullptr;
  ASSERT_EQ(TSDB_CODE_SUCCESS, createDataBlock(&block));
  SColumnInfoData columns[] = {
      createColumnInfoData(TSDB_DATA_TYPE_BOOL, 1, 1),
      createColumnInfoData(TSDB_DATA_TYPE_TIMESTAMP, sizeof(int64_t), 2),
      createColumnInfoData(TSDB_DATA_TYPE_VARCHAR, 272, 3),
      createColumnInfoData(TSDB_DATA_TYPE_BIGINT, sizeof(int64_t), 4),
  };
  for (size_t i = 0; i < sizeof(columns) / sizeof(columns[0]); ++i) {
    ASSERT_EQ(TSDB_CODE_SUCCESS, blockDataAppendColInfo(block, &columns[i]));
  }
  block->info.rows = 0x17fc485bLL;

  SSTriggerWalNewRsp rsp = {};
  rsp.dataBlock = block;
  rsp.ver = 42;
  EXPECT_EQ(-1, blockGetEncodeSize(block));
  EXPECT_EQ(TSDB_CODE_OUT_OF_BUFFER, tSerializeSStreamWalDataResponse(nullptr, 0, &rsp));
  blockDataDestroy(block);
}

TEST(StreamMsgTest, WalDataResponseRejectsCumulativeSizeOverflow) {
  SSDataBlock* block = nullptr;
  ASSERT_EQ(TSDB_CODE_SUCCESS, createDataBlock(&block));
  SColumnInfoData column = createColumnInfoData(TSDB_DATA_TYPE_BIGINT, sizeof(int64_t), 1);
  ASSERT_EQ(TSDB_CODE_SUCCESS, blockDataAppendColInfo(block, &column));
  block->info.rows = 264305616LL;

  const int32_t blockSize = blockGetEncodeSize(block);
  ASSERT_GT(blockSize, 0);
  ASSERT_LT(blockSize, INT32_MAX);

  SSTriggerWalNewRsp rsp = {};
  rsp.dataBlock = block;
  rsp.ver = 42;
  EXPECT_GT(tSerializeSStreamWalDataResponse(nullptr, 0, &rsp), 0);

  const int64_t fixedBytes = sizeof(int32_t) + sizeof(int8_t) + sizeof(uint32_t) + sizeof(int32_t) +
                             3 * sizeof(int8_t) + 2 * sizeof(int64_t);
  const int64_t entryBytes = sizeof(int64_t) + sizeof(uint64_t) + 2 * sizeof(int32_t);
  const int64_t availableForEntries = (int64_t)INT32_MAX - blockSize - fixedBytes;
  ASSERT_GE(availableForEntries, 0);
  const int32_t entryCount = (int32_t)(availableForEntries / entryBytes) + 1;
  ASSERT_GT(entryCount, 0);
  ASSERT_LE(entryCount, 100);

  SSHashObj* indexHash = tSimpleHashInit(entryCount + 1, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT));
  ASSERT_NE(nullptr, indexHash);
  for (int64_t uid = 1; uid <= entryCount; ++uid) {
    SStreamWalDataSlice slice = {};
    slice.uid = uid;
    slice.gId = (uint64_t)uid;
    slice.numRows = 1;
    EXPECT_EQ(TSDB_CODE_SUCCESS, tSimpleHashPut(indexHash, &uid, sizeof(uid), &slice, sizeof(slice)));
  }
  rsp.indexHash = indexHash;

  terrno = TSDB_CODE_SUCCESS;
  EXPECT_EQ(TSDB_CODE_OUT_OF_BUFFER, tSerializeSStreamWalDataResponse(nullptr, 0, &rsp));
  tSimpleHashCleanup(indexHash);
  blockDataDestroy(block);
}

TEST(StreamMsgTest, BlockEncodeSizeRejectsInvalidRowCount) {
  SSDataBlock* block = nullptr;
  ASSERT_EQ(TSDB_CODE_SUCCESS, createDataBlock(&block));
  SColumnInfoData column = createColumnInfoData(TSDB_DATA_TYPE_BIGINT, sizeof(int64_t), 1);
  ASSERT_EQ(TSDB_CODE_SUCCESS, blockDataAppendColInfo(block, &column));

  block->info.rows = (int64_t)INT32_MAX + 1;
  terrno = TSDB_CODE_SUCCESS;
  EXPECT_EQ(-1, blockGetEncodeSize(block));
  EXPECT_EQ(TSDB_CODE_OUT_OF_BUFFER, terrno);
  EXPECT_EQ(SIZE_MAX, blockDataGetBufSize(block));

  block->info.rows = -1;
  terrno = TSDB_CODE_SUCCESS;
  EXPECT_EQ(-1, blockGetEncodeSize(block));
  EXPECT_EQ(TSDB_CODE_INVALID_PARA, terrno);
  EXPECT_EQ(SIZE_MAX, blockDataGetBufSize(block));

  block->info.rows = 0;
  EXPECT_GT(blockGetEncodeSize(block), 0);
  blockDataDestroy(block);
}

TEST(StreamMsgTest, WalMetaRequestStrictReplayFlagIsOptional) {
  for (ESTriggerPullType type : {STRIGGER_PULL_WAL_META_NEW, STRIGGER_PULL_WAL_META_DATA_NEW}) {
    for (bool withGroupColVals : {false, true}) {
      for (bool strict : {false, true}) {
        SSTriggerPullRequestUnion src = {};
        src.base.type = type;
        if (type == STRIGGER_PULL_WAL_META_NEW) {
          src.walMetaNewReq.lastVer = 42;
          src.walMetaNewReq.ctime = INT64_MAX;
          src.walMetaNewReq.withGroupColVals = withGroupColVals;
          src.walMetaNewReq.requestId = withGroupColVals ? 91 : 0;
          src.walMetaNewReq.requireAllVersions = strict;
        } else {
          src.walMetaDataNewReq.lastVer = 42;
          src.walMetaDataNewReq.endVer = 77;
          src.walMetaDataNewReq.withGroupColVals = withGroupColVals;
          src.walMetaDataNewReq.requestId = withGroupColVals ? 91 : 0;
          src.walMetaDataNewReq.requireAllVersions = strict;
        }
        int32_t len = tSerializeSTriggerPullRequest(nullptr, 0, &src.base);
        ASSERT_GT(len, 0);
        std::vector<uint8_t> bytes(len);
        ASSERT_EQ(len, tSerializeSTriggerPullRequest(bytes.data(), len, &src.base));

        SSTriggerPullRequestUnion dst = {};
        ASSERT_EQ(TSDB_CODE_SUCCESS, tDeserializeSTriggerPullRequest(bytes.data(), len, &dst));
        if (type == STRIGGER_PULL_WAL_META_NEW) {
          EXPECT_EQ(42, dst.walMetaNewReq.lastVer);
          EXPECT_EQ(INT64_MAX, dst.walMetaNewReq.ctime);
          EXPECT_EQ(withGroupColVals, dst.walMetaNewReq.withGroupColVals);
          EXPECT_EQ(withGroupColVals ? 91U : 0U, dst.walMetaNewReq.requestId);
          EXPECT_EQ(strict, dst.walMetaNewReq.requireAllVersions);
        } else {
          EXPECT_EQ(42, dst.walMetaDataNewReq.lastVer);
          EXPECT_EQ(77, dst.walMetaDataNewReq.endVer);
          EXPECT_EQ(withGroupColVals, dst.walMetaDataNewReq.withGroupColVals);
          EXPECT_EQ(withGroupColVals ? 91U : 0U, dst.walMetaDataNewReq.requestId);
          EXPECT_EQ(strict, dst.walMetaDataNewReq.requireAllVersions);
        }
        tDestroySTriggerPullRequest(&dst);
      }
    }
  }
}

namespace {
class StreamTimeAlignWire : public ::testing::Test {
 protected:
  SCMCreateStreamReq req = {};
  void               SetUp() override {
    req.triggerType = WINDOW_TYPE_INTERVAL;
    req.addOptions = STREAM_OPTION_TIME_ALIGN;
    req.pTimeAlign = static_cast<SStreamTimeAlignSpec*>(taosMemoryCalloc(1, sizeof(SStreamTimeAlignSpec)));
    ASSERT_NE(nullptr, req.pTimeAlign);
    auto* spec = req.pTimeAlign;
    spec->outputRaw = false;
    spec->precision = TSDB_TIME_PRECISION_MICRO;
    spec->pRowsetColIds = taosArrayInit(2, sizeof(col_id_t));
    spec->pColumns = taosArrayInit(2, sizeof(SStreamTimeAlignColumn));
    spec->timezone = taosStrdup("Asia/Shanghai");
    ASSERT_NE(nullptr, spec->pRowsetColIds);
    ASSERT_NE(nullptr, spec->pColumns);
    ASSERT_NE(nullptr, spec->timezone);
    for (col_id_t cid = 2; cid <= 3; ++cid) {
      ASSERT_NE(nullptr, taosArrayPush(spec->pRowsetColIds, &cid));
      SStreamTimeAlignColumn col = {};
      col.srcColId = cid;
      col.type.type = TSDB_DATA_TYPE_INT;
      col.type.bytes = sizeof(int32_t);
      tstrncpy(col.outName, cid == 2 ? "a_prev" : "b_prev", sizeof(col.outName));
      col.hasSpan = cid == 2;
      col.amount = col.hasSpan ? 8 : 0;
      col.unit = col.hasSpan ? 's' : 0;
      ASSERT_NE(nullptr, taosArrayPush(spec->pColumns, &col));
    }
  }
  void checkHeartbeat(int firstMode, int endMode, int64_t expectedAmount = 8, int streamCount = 2);
  void TearDown() override { tFreeSCMCreateStreamReq(&req); }
  void check(const SStreamTimeAlignSpec* spec, int64_t expectedAmount = 8, const char* name = "a_prev",
             const char* timezone = "Asia/Shanghai") {
    ASSERT_NE(nullptr, spec);
    EXPECT_FALSE(spec->outputRaw);
    EXPECT_EQ(TSDB_TIME_PRECISION_MICRO, spec->precision);
    ASSERT_EQ(2, taosArrayGetSize(spec->pRowsetColIds));
    EXPECT_EQ(3, *static_cast<col_id_t*>(taosArrayGet(spec->pRowsetColIds, 1)));
    ASSERT_EQ(2, taosArrayGetSize(spec->pColumns));
    auto* a = static_cast<SStreamTimeAlignColumn*>(taosArrayGet(spec->pColumns, 0));
    EXPECT_EQ(2, a->srcColId);
    EXPECT_EQ(TSDB_DATA_TYPE_INT, a->type.type);
    EXPECT_STREQ(name, a->outName);
    EXPECT_TRUE(a->hasSpan);
    EXPECT_EQ(expectedAmount, a->amount);
    EXPECT_EQ('s', a->unit);
    EXPECT_STREQ("b_prev", static_cast<SStreamTimeAlignColumn*>(taosArrayGet(spec->pColumns, 1))->outName);
    EXPECT_STREQ(timezone, spec->timezone);
  }
};
}  // namespace

TEST_F(StreamTimeAlignWire, TimeAlignCreateJsonRoundTrip) {
  char*   json = nullptr;
  int32_t len = 0;
  ASSERT_EQ(0, scmCreateStreamReqToJson(&req, false, &json, &len));
  std::unique_ptr<char, TaosMemoryCleanup>       jsonGuard(json);
  std::unique_ptr<SJson, decltype(&tjsonDelete)> root(tjsonParse(json), tjsonDelete);
  ASSERT_NE(nullptr, root);
  EXPECT_NE(nullptr, tjsonGetObjectItem(root.get(), "timeAlign"));
  SCMCreateStreamReq                                          dst = {};
  std::unique_ptr<SCMCreateStreamReq, CreateStreamReqCleanup> dstGuard(&dst);
  ASSERT_EQ(0, jsonToSCMCreateStreamReq(root.get(), &dst));
  EXPECT_EQ(WINDOW_TYPE_INTERVAL, dst.triggerType);
  SCMCreateStreamReq* clone = nullptr;
  ASSERT_EQ(0, tCloneStreamCreateDeployPointers(&req, &clone));
  ASSERT_NE(nullptr, clone);
  tDestroyStreamTimeAlignSpec(&req.pTimeAlign);
  root.reset();
  jsonGuard.reset();
  check(dst.pTimeAlign);
  check(clone->pTimeAlign);
  tFreeSCMCreateStreamReq(clone);
  taosMemoryFree(clone);
}

TEST_F(StreamTimeAlignWire, OnlyAlignedCreateRequestsUseTheVersionedFrame) {
  for (bool aligned : {false, true}) {
    SCMCreateStreamReq plain = {};
    plain.triggerType = WINDOW_TYPE_INTERVAL;
    auto* source = aligned ? &req : &plain;
    source->txnId = 1234;
    source->outTblExists = 1;
    int32_t size = tSerializeSCMCreateStreamReq(nullptr, 0, source);
    ASSERT_GT(size, 0);
    std::vector<uint8_t> bytes(size);
    ASSERT_EQ(size, tSerializeSCMCreateStreamReq(bytes.data(), size, source));
    SDecoder decoder;
    tDecoderInit(&decoder, bytes.data(), size);
    EXPECT_EQ(aligned ? TSDB_CODE_OUT_OF_RANGE : 0, tStartDecode(&decoder));
    tDecoderClear(&decoder);
    SCMCreateStreamReq                                          dst = {};
    std::unique_ptr<SCMCreateStreamReq, CreateStreamReqCleanup> guard(&dst);
    ASSERT_EQ(0, tDeserializeSCMCreateStreamReq(bytes.data(), size, &dst));
    EXPECT_EQ(source->txnId, dst.txnId);
    EXPECT_EQ(source->outTblExists, dst.outTblExists);
    EXPECT_EQ(WINDOW_TYPE_INTERVAL, dst.triggerType);
    if (aligned)
      check(dst.pTimeAlign);
    else
      EXPECT_EQ(nullptr, dst.pTimeAlign);
  }
}

TEST_F(StreamTimeAlignWire, WideCreateJsonPreservesOrderAndRejectsDuplicate) {
  constexpr int width = 4096;
  auto*         spec = req.pTimeAlign;
  auto          rule = *static_cast<SStreamTimeAlignColumn*>(taosArrayGet(spec->pColumns, 0));
  taosArrayClear(spec->pRowsetColIds);
  taosArrayClear(spec->pColumns);
  for (int i = 0; i < width; ++i) {
    col_id_t cid = width + 1 - i;
    ASSERT_NE(nullptr, taosArrayPush(spec->pRowsetColIds, &cid));
    rule.srcColId = i + 2;
    tsnprintf(rule.outName, sizeof(rule.outName), "prev_%d", i);
    ASSERT_NE(nullptr, taosArrayPush(spec->pColumns, &rule));
  }
  char*   json = nullptr;
  int32_t len = 0;
  ASSERT_EQ(0, scmCreateStreamReqToJson(&req, false, &json, &len));
  std::unique_ptr<char, TaosMemoryCleanup>       jsonGuard(json);
  std::unique_ptr<SJson, decltype(&tjsonDelete)> root(tjsonParse(json), tjsonDelete);
  ASSERT_NE(nullptr, root);
  SCMCreateStreamReq                                          dst = {};
  std::unique_ptr<SCMCreateStreamReq, CreateStreamReqCleanup> guard(&dst);
  ASSERT_EQ(0, jsonToSCMCreateStreamReq(root.get(), &dst));
  ASSERT_NE(nullptr, dst.pTimeAlign);
  ASSERT_EQ(width, taosArrayGetSize(dst.pTimeAlign->pRowsetColIds));
  ASSERT_EQ(width, taosArrayGetSize(dst.pTimeAlign->pColumns));
  for (int i = 0; i < width; ++i) {
    EXPECT_EQ(width + 1 - i, *static_cast<col_id_t*>(taosArrayGet(dst.pTimeAlign->pRowsetColIds, i)));
    auto* col = static_cast<SStreamTimeAlignColumn*>(taosArrayGet(dst.pTimeAlign->pColumns, i));
    EXPECT_EQ(i + 2, col->srcColId);
    EXPECT_EQ("prev_" + std::to_string(i), col->outName);
  }
  SJson* cids = tjsonGetObjectItem(tjsonGetObjectItem(root.get(), "timeAlign"), "RowsetColIds");
  SJson* duplicate = tjsonCreateObject();
  ASSERT_NE(nullptr, duplicate);
  ASSERT_EQ(0, tjsonAddItemToArray(cids, duplicate));
  ASSERT_EQ(0, tjsonAddIntegerToObject(duplicate, "Cid", width + 1));
  SCMCreateStreamReq                                          invalid = {};
  std::unique_ptr<SCMCreateStreamReq, CreateStreamReqCleanup> invalidGuard(&invalid);
  EXPECT_EQ(TSDB_CODE_INVALID_MSG, jsonToSCMCreateStreamReq(root.get(), &invalid));
  EXPECT_EQ(nullptr, invalid.pTimeAlign);
}

TEST_F(StreamTimeAlignWire, JsonRequiresMarkerAndKnownVersion) {
  char*   json = nullptr;
  int32_t len = 0;
  ASSERT_EQ(0, scmCreateStreamReqToJson(&req, false, &json, &len));
  std::unique_ptr<char, TaosMemoryCleanup> jsonGuard(json);
  for (int mode = 0; mode < 6; ++mode) {
    std::unique_ptr<SJson, decltype(&tjsonDelete)> root(tjsonParse(json), tjsonDelete);
    ASSERT_NE(nullptr, root);
    if (mode == 0) tjsonDeleteItemFromObject(root.get(), "timeAlign");
    if (mode == 1 || mode == 2) {
      SJson* spec = tjsonGetObjectItem(root.get(), "timeAlign");
      tjsonDeleteItemFromObject(spec, "Version");
      if (mode == 1) ASSERT_EQ(0, tjsonAddIntegerToObject(spec, "Version", 99));
    }
    if (mode == 3) tjsonDeleteItemFromObject(tjsonGetObjectItem(root.get(), "timeAlign"), "Timezone");
    if (mode == 4) {
      SJson* col = tjsonGetArrayItem(tjsonGetObjectItem(tjsonGetObjectItem(root.get(), "timeAlign"), "Columns"), 0);
      tjsonDeleteItemFromObject(col, "SrcColId");
      ASSERT_EQ(0, tjsonAddIntegerToObject(col, "SrcColId", 65537));
    }
    if (mode == 5) {
      SJson* spec = tjsonGetObjectItem(root.get(), "timeAlign");
      tjsonDeleteItemFromObject(spec, "Version");
      ASSERT_EQ(0, tjsonAddIntegerToObject(spec, "Version", INT64_C(4294967297)));
    }
    SCMCreateStreamReq                                          dst = {};
    std::unique_ptr<SCMCreateStreamReq, CreateStreamReqCleanup> dstGuard(&dst);
    EXPECT_NE(0, jsonToSCMCreateStreamReq(root.get(), &dst)) << mode;
  }
}

TEST_F(StreamTimeAlignWire, InvalidCreateJsonPreservesRpcConversionError) {
  char*   json = nullptr;
  int32_t length = 0;
  ASSERT_EQ(0, scmCreateStreamReqToJson(&req, false, &json, &length));
  std::unique_ptr<char, TaosMemoryCleanup> jsonGuard(json);
  std::string                              malformed(json);
  auto                                     pos = malformed.find("\"OutputRaw\":false");
  ASSERT_NE(std::string::npos, pos);
  malformed.replace(pos, strlen("\"OutputRaw\":false"), "\"OutputRaw\":123");
  std::vector<uint8_t> bytes(malformed.size() + 64);
  SEncoder             encoder = {};
  tEncoderInit(&encoder, bytes.data(), bytes.size());
  ASSERT_EQ(0, tStartEncode(&encoder));
  ASSERT_EQ(0, tEncodeCStr(&encoder, malformed.c_str()));
  ASSERT_EQ(0, tEncodeI64(&encoder, 123));
  tEndEncode(&encoder);
  int32_t size = encoder.pos;
  tEncoderClear(&encoder);
  SCMCreateStreamReq                                          dst = {};
  std::unique_ptr<SCMCreateStreamReq, CreateStreamReqCleanup> guard(&dst);
  EXPECT_NE(0, tDeserializeSCMCreateStreamReq(bytes.data(), size, &dst));
  EXPECT_EQ(0, dst.txnId);
}

TEST_F(StreamTimeAlignWire, HistoryMetadataPresenceUsesTheExistingFlagsByte) {
  for (auto type : {STRIGGER_PULL_TSDB_META, STRIGGER_PULL_TSDB_META_NEXT}) {
    SSTriggerPullRequestUnion request = {};
    request.base.type = type;
    int32_t size = tSerializeSTriggerPullRequest(nullptr, 0, &request.base);
    ASSERT_GT(size, 0);
    std::vector<char> bytes(size);
    ASSERT_EQ(size, tSerializeSTriggerPullRequest(bytes.data(), size, &request.base));
    EXPECT_EQ(1, bytes.back());
    request.tsdbMetaReq.withWindowPresence = true;
    ASSERT_EQ(size, tSerializeSTriggerPullRequest(bytes.data(), size, &request.base));
    EXPECT_EQ(3, bytes.back());
    SSTriggerPullRequestUnion decoded = {};
    ASSERT_EQ(0, tDeserializeSTriggerPullRequest(bytes.data(), size, &decoded));
    EXPECT_TRUE(decoded.base.supportsTaskNotReady);
    EXPECT_TRUE(decoded.tsdbMetaReq.withWindowPresence);
    bytes.back() = 1;
    ASSERT_EQ(0, tDeserializeSTriggerPullRequest(bytes.data(), size, &decoded));
    EXPECT_FALSE(decoded.tsdbMetaReq.withWindowPresence);
  }
}

TEST_F(StreamTimeAlignWire, MetadataUidSelectionRoundTripsLegacyEmptyAndSelectedSources) {
  for (bool aligned : {false, true}) {
    for (int32_t count : {-1, 0, 2}) {
      SSTriggerPullRequestUnion request = {};
      request.base.type = STRIGGER_PULL_TSDB_META;
      request.tsdbMetaReq.roundId = aligned ? 3 : 0;
      request.tsdbMetaReq.requestId = aligned ? 4 : 0;
      if (count >= 0) {
        request.tsdbMetaReq.uids = taosArrayInit(2, sizeof(int64_t));
        ASSERT_NE(nullptr, request.tsdbMetaReq.uids);
        for (int64_t uid = 1; uid <= count; ++uid) ASSERT_NE(nullptr, taosArrayPush(request.tsdbMetaReq.uids, &uid));
      }
      int32_t size = tSerializeSTriggerPullRequest(nullptr, 0, &request.base);
      ASSERT_GT(size, 0);
      std::vector<char> bytes(size);
      ASSERT_EQ(size, tSerializeSTriggerPullRequest(bytes.data(), size, &request.base));
      SSTriggerPullRequestUnion decoded = {};
      ASSERT_EQ(0, tDeserializeSTriggerPullRequest(bytes.data(), size, &decoded));
      EXPECT_EQ(count >= 0, decoded.tsdbMetaReq.uids != nullptr);
      EXPECT_EQ(count > 0 ? count : 0, taosArrayGetSize(decoded.tsdbMetaReq.uids));
      EXPECT_EQ(request.tsdbMetaReq.roundId, decoded.tsdbMetaReq.roundId);
      if (count > 0) EXPECT_EQ(2, *static_cast<int64_t*>(taosArrayGet(decoded.tsdbMetaReq.uids, 1)));
      tDestroySTriggerPullRequest(&decoded);
      tDestroySTriggerPullRequest(&request);
    }
  }
}

TEST_F(StreamTimeAlignWire, WideRowsetAndMultipleRulesPerSource) {
  auto* spec = req.pTimeAlign;
  auto  rule = *static_cast<SStreamTimeAlignColumn*>(taosArrayGet(spec->pColumns, 0));
  for (col_id_t id = 4; id < 4098; ++id) {
    ASSERT_NE(nullptr, taosArrayPush(spec->pRowsetColIds, &id));
    rule.srcColId = id;
    tsnprintf(rule.outName, sizeof(rule.outName), "previous_%d", static_cast<int>(id));
    ASSERT_NE(nullptr, taosArrayPush(spec->pColumns, &rule));
  }
  ASSERT_EQ(0, tValidateStreamTimeAlignSpec(spec));
  auto* last = static_cast<SStreamTimeAlignColumn*>(taosArrayGetLast(spec->pColumns));
  last->srcColId = 2;
  EXPECT_EQ(TSDB_CODE_INVALID_MSG, tValidateStreamTimeAlignSpec(spec));
  spec->outputRaw = true;
  EXPECT_EQ(0, tValidateStreamTimeAlignSpec(spec));
  tstrncpy(last->outName, "a_prev", sizeof(last->outName));
  EXPECT_EQ(TSDB_CODE_INVALID_MSG, tValidateStreamTimeAlignSpec(spec));
}

TEST_F(StreamTimeAlignWire, SetTableRoundTripsLegacyAndWiderBindings) {
  for (int mode = 0; mode < 5; ++mode) {
    SSTriggerPullRequestUnion msg = {};
    msg.base.type = STRIGGER_PULL_SET_TABLE;
    msg.setTableReq.timeAlignPrecision = mode == 0 ? 0 : 1;
    msg.setTableReq.physicalWalKeys = mode >= 3;
    if (mode == 2 || mode == 4) {
      msg.setTableReq.physicalWidths[0] = taosArrayInit(1, sizeof(SStreamWalSlotWidth));
      SStreamWalSlotWidth width = {3, 2050};
      ASSERT_NE(nullptr, taosArrayPush(msg.setTableReq.physicalWidths[0], &width));
    }
    int32_t length = tSerializeSTriggerPullRequest(nullptr, 0, &msg.base);
    ASSERT_GT(length, 0);
    std::vector<uint8_t> bytes(length);
    ASSERT_EQ(length, tSerializeSTriggerPullRequest(bytes.data(), length, &msg.base));
    SSTriggerPullRequestUnion decoded = {};
    ASSERT_EQ(0, tDeserializeSTriggerPullRequest(bytes.data(), length, &decoded));
    EXPECT_EQ(msg.setTableReq.timeAlignPrecision, decoded.setTableReq.timeAlignPrecision);
    EXPECT_EQ(msg.setTableReq.physicalWalKeys, decoded.setTableReq.physicalWalKeys);
    EXPECT_EQ(mode == 2 || mode == 4 ? 1U : 0U, taosArrayGetSize(decoded.setTableReq.physicalWidths[0]));
    if (mode == 2 || mode == 4) {
      const auto* width =
          static_cast<const SStreamWalSlotWidth*>(taosArrayGet(decoded.setTableReq.physicalWidths[0], 0));
      ASSERT_NE(nullptr, width);
      EXPECT_EQ(3, width->slot);
      EXPECT_EQ(2050, width->bytes);
    }
    tDestroySTriggerPullRequest(&decoded);
    tDestroySTriggerPullRequest(&msg);
  }
}

TEST_F(StreamTimeAlignWire, OriginalColumnMetadataAcceptsLegacyAndCurrentWidths) {
  uint8_t bytes[128] = {};
  for (bool withWidth : {false, true}) {
    SEncoder enc = {};
    tEncoderInit(&enc, bytes, sizeof(bytes));
    ASSERT_EQ(0, tStartEncode(&enc));
    ASSERT_EQ(0, tEncodeI32(&enc, 1));
    ASSERT_EQ(0, tEncodeI64(&enc, 0));
    ASSERT_EQ(0, tEncodeI64(&enc, 7));
    ASSERT_EQ(0, tEncodeI16(&enc, 2));
    if (withWidth) ASSERT_EQ(0, tEncodeI32(&enc, 2050));
    tEndEncode(&enc);
    int32_t size = enc.pos;
    tEncoderClear(&enc);
    SSTriggerOrigTableInfoRsp reply = {};
    ASSERT_EQ(0, tDserializeSTriggerOrigTableInfoRsp(bytes, size, &reply));
    const auto* col = static_cast<const OTableInfoRsp*>(taosArrayGet(reply.cols, 0));
    ASSERT_NE(nullptr, col);
    EXPECT_EQ(7, col->uid);
    EXPECT_EQ(2, col->cid);
    EXPECT_EQ(withWidth ? 2050 : 0, col->bytes);
    tDestroySTriggerOrigTableInfoRsp(&reply);
  }
}

TEST_F(StreamTimeAlignWire, BinaryRejectsInvalidTypeAndEveryTruncation) {
  SEncoder size = {};
  tEncoderInit(&size, nullptr, 0);
  ASSERT_EQ(0, tEncodeStreamTimeAlignSpec(&size, req.pTimeAlign));
  std::vector<uint8_t> wire(size.pos);
  tEncoderClear(&size);
  SEncoder encoder = {};
  tEncoderInit(&encoder, wire.data(), wire.size());
  ASSERT_EQ(0, tEncodeStreamTimeAlignSpec(&encoder, req.pTimeAlign));
  tEncoderClear(&encoder);
  for (size_t len = 0; len <= wire.size(); ++len) {
    SDecoder decoder = {};
    tDecoderInit(&decoder, wire.data(), len);
    SStreamTimeAlignSpec* dst = nullptr;
    int32_t               code = tDecodeStreamTimeAlignSpec(&decoder, &dst);
    if (len == wire.size()) {
      ASSERT_EQ(0, code);
      check(dst);
    } else {
      EXPECT_NE(0, code) << len;
      EXPECT_EQ(nullptr, dst);
    }
    tDestroyStreamTimeAlignSpec(&dst);
    tDecoderClear(&decoder);
  }
  auto* col = static_cast<SStreamTimeAlignColumn*>(taosArrayGet(req.pTimeAlign->pColumns, 0));
  col->type.bytes = 0;
  tEncoderInit(&encoder, nullptr, 0);
  EXPECT_NE(0, tEncodeStreamTimeAlignSpec(&encoder, req.pTimeAlign));
  tEncoderClear(&encoder);
}

void StreamTimeAlignWire::checkHeartbeat(int firstMode, int endMode, int64_t expectedAmount, int streamCount) {
  SMStreamHbRspMsg                                                        src = {};
  std::unique_ptr<SMStreamHbRspMsg, decltype(&tDeepFreeSMStreamHbRspMsg)> srcGuard(&src, tDeepFreeSMStreamHbRspMsg);
  src.deploy.streamList = taosArrayInit_s(sizeof(SStmStreamDeploy), streamCount);
  ASSERT_NE(nullptr, src.deploy.streamList);
  for (int i = 0; i < streamCount; ++i) {
    auto* stream = static_cast<SStmStreamDeploy*>(taosArrayGet(src.deploy.streamList, i));
    stream->streamId = 100 + i;
    stream->triggerTask = static_cast<SStmTaskDeploy*>(taosMemoryCalloc(1, sizeof(SStmTaskDeploy)));
    ASSERT_NE(nullptr, stream->triggerTask);
    stream->triggerTask->task.type = STREAM_TRIGGER_TASK;
    stream->triggerTask->task.streamId = stream->streamId;
    stream->triggerTask->task.taskId = 20 + i;
    stream->triggerTask->msg.trigger.streamName = taosStrdup("time_align");
    stream->triggerTask->msg.trigger.triggerType = WINDOW_TYPE_INTERVAL;
    stream->triggerTask->msg.trigger.addOptions = STREAM_OPTION_TIME_ALIGN;
    ASSERT_EQ(0, tCloneStreamTimeAlignSpec(req.pTimeAlign, &stream->triggerTask->msg.trigger.pTimeAlign));
    stream->readerTasks = taosArrayInit_s(sizeof(SStmTaskDeploy), 2);
    stream->runnerTasks = taosArrayInit_s(sizeof(SStmTaskDeploy), 2);
    ASSERT_NE(nullptr, stream->readerTasks);
    ASSERT_NE(nullptr, stream->runnerTasks);
    for (int j = 0; j < 2; ++j) {
      auto* reader = static_cast<SStmTaskDeploy*>(taosArrayGet(stream->readerTasks, j));
      reader->task.type = STREAM_READER_TASK;
      reader->task.taskId = 30 + j;
      if (i == 0 && j == 0 && firstMode == 0) {
        reader->msg.reader.triggerReader = 1;
        auto* spec = static_cast<SStreamExtTriggerSpec*>(taosMemoryCalloc(1, sizeof(SStreamExtTriggerSpec)));
        ASSERT_NE(nullptr, spec);
        reader->msg.reader.pExtSpec = spec;
        spec->sourceType = 1;
        tstrncpy(spec->sourceName, "ext_src", sizeof(spec->sourceName));
        tstrncpy(spec->extTable, "events", sizeof(spec->extTable));
        tstrncpy(spec->tsColumn, "ts", sizeof(spec->tsColumn));
        spec->triggerPrefilterAst = taosStrdup("reader_filter");
      } else {
        reader->msg.reader.msg.calc.calcScanPlan = taosStrdup("reader");
      }
      auto* runner = static_cast<SStmTaskDeploy*>(taosArrayGet(stream->runnerTasks, j));
      runner->task.type = STREAM_RUNNER_TASK;
      runner->task.taskId = 40 + j;
      runner->msg.runner.streamName = taosStrdup("time_align");
      runner->msg.runner.pPlan = taosStrdup("runner");
    }
  }
  auto encode = [&]() {
    SEncoder encoder = {};
    tEncoderInit(&encoder, nullptr, 0);
    EXPECT_EQ(0, tEncodeStreamHbRsp(&encoder, &src));
    std::vector<uint8_t> bytes(encoder.pos);
    tEncoderClear(&encoder);
    tEncoderInit(&encoder, bytes.data(), bytes.size());
    EXPECT_EQ(0, tEncodeStreamHbRsp(&encoder, &src));
    tEncoderClear(&encoder);
    return bytes;
  };
  auto   wire = encode();
  size_t offset = wire.size();
  for (size_t i = 4; i + 4 <= wire.size(); ++i) {
    uint32_t magic = 0;
    memcpy(&magic, wire.data() + i, 4);
    if (magic == STREAM_TIME_ALIGN_FRAME_MAGIC) {
      offset = i;
      break;
    }
  }
  ASSERT_LT(offset, wire.size());
  for (int mode = firstMode; mode < endMode; ++mode) {
    auto bytes = wire;
    if (mode == 1) {
      std::vector<uint8_t> frame(bytes.begin() + offset, bytes.end());
      bytes.insert(bytes.end(), frame.begin(), frame.end());
    } else if (mode == 2) {
      uint16_t version = 99;
      memcpy(bytes.data() + offset + 4, &version, 2);
    } else if (mode == 3) {
      bytes.resize(offset);
    } else if (mode == 4) {
      bytes.pop_back();
    } else if (mode == 5) {
      uint16_t flags = 1;
      memcpy(bytes.data() + offset + 6, &flags, sizeof(flags));
    } else if (mode == 6) {
      int64_t unknownTask = 1234;
      memcpy(bytes.data() + offset + 16 + sizeof(int64_t), &unknownTask, sizeof(unknownTask));
    } else if (mode == 7) {
      // Both entries contain the same configuration, hence have equal encoded length.
      size_t first = offset + 16;
      size_t second = first + (bytes.size() - first) / 2;
      memcpy(bytes.data() + second, bytes.data() + first, 2 * sizeof(int64_t));
    }
    int32_t length = bytes.size() - 4;
    memcpy(bytes.data(), &length, 4);
    SMStreamHbRspMsg                                                        dst = {};
    std::unique_ptr<SMStreamHbRspMsg, decltype(&tDeepFreeSMStreamHbRspMsg)> dstGuard(&dst, tDeepFreeSMStreamHbRspMsg);
    SDecoder                                                                decoder = {};
    tDecoderInit(&decoder, bytes.data(), bytes.size());
    int32_t code = tDecodeStreamHbRsp(&decoder, &dst);
    tDecoderClear(&decoder);
    if (mode != 0) {
      EXPECT_NE(0, code) << mode;
      continue;
    }
    ASSERT_EQ(0, code);
    ASSERT_EQ(streamCount, taosArrayGetSize(dst.deploy.streamList));
    for (int i = 0; i < streamCount; ++i) {
      auto* stream = static_cast<SStmStreamDeploy*>(taosArrayGet(dst.deploy.streamList, i));
      EXPECT_EQ(100 + i, stream->streamId);
      EXPECT_EQ(20 + i, stream->triggerTask->task.taskId);
      check(stream->triggerTask->msg.trigger.pTimeAlign, expectedAmount,
            static_cast<SStreamTimeAlignColumn*>(taosArrayGet(req.pTimeAlign->pColumns, 0))->outName,
            req.pTimeAlign->timezone);
      ASSERT_EQ(2, taosArrayGetSize(stream->readerTasks));
      ASSERT_EQ(2, taosArrayGetSize(stream->runnerTasks));
      auto* reader = static_cast<SStmTaskDeploy*>(taosArrayGet(stream->readerTasks, 1));
      auto* runner = static_cast<SStmTaskDeploy*>(taosArrayGet(stream->runnerTasks, 1));
      if (i == 0) {
        auto* ext = static_cast<SStmTaskDeploy*>(taosArrayGet(stream->readerTasks, 0))->msg.reader.pExtSpec;
        ASSERT_NE(nullptr, ext);
        EXPECT_STREQ("reader_filter", ext->triggerPrefilterAst);
      }
      EXPECT_STREQ("reader", static_cast<char*>(reader->msg.reader.msg.calc.calcScanPlan));
      EXPECT_STREQ("runner", static_cast<char*>(runner->msg.runner.pPlan));
    }
  }
  for (int i = 0; i < streamCount; ++i) {
    auto* trigger = &static_cast<SStmStreamDeploy*>(taosArrayGet(src.deploy.streamList, i))->triggerTask->msg.trigger;
    tDestroyStreamTimeAlignSpec(&trigger->pTimeAlign);
    trigger->addOptions = 0;
  }
  if (firstMode != 8) return;
  auto legacy = encode();
  EXPECT_EQ(offset, legacy.size());
  SMStreamHbRspMsg                                                        dst = {};
  std::unique_ptr<SMStreamHbRspMsg, decltype(&tDeepFreeSMStreamHbRspMsg)> dstGuard(&dst, tDeepFreeSMStreamHbRspMsg);
  SDecoder                                                                decoder = {};
  tDecoderInit(&decoder, legacy.data(), legacy.size());
  EXPECT_EQ(0, tDecodeStreamHbRsp(&decoder, &dst));
  tDecoderClear(&decoder);
  for (int i = 0; i < taosArrayGetSize(dst.deploy.streamList); ++i) {
    EXPECT_EQ(
        nullptr,
        static_cast<SStmStreamDeploy*>(taosArrayGet(dst.deploy.streamList, i))->triggerTask->msg.trigger.pTimeAlign);
  }
}

TEST_F(StreamTimeAlignWire, ZeroSpanSurvivesCreationAndDeployment) {
  auto* rule = static_cast<SStreamTimeAlignColumn*>(taosArrayGet(req.pTimeAlign->pColumns, 0));
  rule->amount = 0;
  char*   json = nullptr;
  int32_t len = 0;
  ASSERT_EQ(0, scmCreateStreamReqToJson(&req, false, &json, &len));
  std::unique_ptr<char, TaosMemoryCleanup>       jsonGuard(json);
  std::unique_ptr<SJson, decltype(&tjsonDelete)> root(tjsonParse(json), tjsonDelete);
  ASSERT_NE(nullptr, root);
  SCMCreateStreamReq                                          dst = {};
  std::unique_ptr<SCMCreateStreamReq, CreateStreamReqCleanup> dstGuard(&dst);
  ASSERT_EQ(0, jsonToSCMCreateStreamReq(root.get(), &dst));
  check(dst.pTimeAlign, 0);
  checkHeartbeat(0, 1, 0);
}

TEST_F(StreamTimeAlignWire, HeartbeatStringBoundaries) {
  auto* rule = static_cast<SStreamTimeAlignColumn*>(taosArrayGet(req.pTimeAlign->pColumns, 0));
  memset(rule->outName, 'a', sizeof(rule->outName) - 1);
  rule->outName[sizeof(rule->outName) - 1] = 0;
  for (size_t length : {size_t{0}, size_t{TD_TIMEZONE_LEN - 1}}) {
    taosMemoryFree(req.pTimeAlign->timezone);
    req.pTimeAlign->timezone = taosStrdup(std::string(length, 'z').c_str());
    ASSERT_NE(nullptr, req.pTimeAlign->timezone);
    checkHeartbeat(0, 1);
  }
}

TEST_F(StreamTimeAlignWire, TimeAlignHeartbeatRoundTrip) { checkHeartbeat(0, 1); }

TEST_F(StreamTimeAlignWire, BatchDeploysAllAlignedTriggers) { checkHeartbeat(0, 1, 8, 512); }

TEST_F(StreamTimeAlignWire, TimeAlignMissingOrDuplicateFrameRejected) { checkHeartbeat(1, 8); }

TEST_F(StreamTimeAlignWire, TimeAlignLegacyAbsent) { checkHeartbeat(8, 8); }

TEST(StreamMsgTest, CreateRequestTimeConfigJsonRoundTrip) {
  SCMCreateStreamReq src = {0};
  src.triggerType = WINDOW_TYPE_INTERVAL;
  tstrncpy(src.charset, "GBK", sizeof(src.charset));
  src.triggerSourceColIds = taosArrayInit(2, sizeof(col_id_t));
  ASSERT_NE(nullptr, src.triggerSourceColIds);
  col_id_t sourceCol = 2;
  ASSERT_NE(nullptr, taosArrayPush(src.triggerSourceColIds, &sourceCol));
  sourceCol = 3;
  ASSERT_NE(nullptr, taosArrayPush(src.triggerSourceColIds, &sourceCol));
  tstrncpy(src.timeConfig.timezone, "Asia/Shanghai", sizeof(src.timeConfig.timezone));
  src.timeConfig.firstDayOfWeek = 1;
  char*   json = nullptr;
  int32_t len = 0;
  ASSERT_EQ(TSDB_CODE_SUCCESS, scmCreateStreamReqToJson(&src, false, &json, &len));
  std::unique_ptr<char, TaosMemoryCleanup>       jsonGuard(json);
  std::unique_ptr<SJson, decltype(&tjsonDelete)> rootGuard(tjsonParse(json), tjsonDelete);
  SJson*                                         root = rootGuard.get();
  ASSERT_NE(nullptr, root);
  SCMCreateStreamReq dst = {0};
  std::unique_ptr<SCMCreateStreamReq, CreateStreamReqCleanup> dstGuard(&dst);
  ASSERT_EQ(TSDB_CODE_SUCCESS, jsonToSCMCreateStreamReq(root, &dst));
  EXPECT_STREQ("Asia/Shanghai", dst.timeConfig.timezone);
  EXPECT_STREQ("GBK", dst.charset);
  EXPECT_EQ(1, dst.timeConfig.firstDayOfWeek);
  ASSERT_NE(nullptr, dst.triggerSourceColIds);
  ASSERT_EQ(2, taosArrayGetSize(dst.triggerSourceColIds));
  EXPECT_EQ(2, *(col_id_t*)taosArrayGet(dst.triggerSourceColIds, 0));
  EXPECT_EQ(3, *(col_id_t*)taosArrayGet(dst.triggerSourceColIds, 1));
}

TEST(StreamMsgTest, OldCreateRequestJsonKeepsEmptyTimeConfig) {
  SCMCreateStreamReq src = {0};
  src.triggerType = WINDOW_TYPE_INTERVAL;
  char*   json = nullptr;
  int32_t len = 0;
  ASSERT_EQ(TSDB_CODE_SUCCESS, scmCreateStreamReqToJson(&src, false, &json, &len));
  std::unique_ptr<char, TaosMemoryCleanup>       jsonGuard(json);
  std::unique_ptr<SJson, decltype(&tjsonDelete)> rootGuard(tjsonParse(json), tjsonDelete);
  SJson*                                         root = rootGuard.get();
  ASSERT_NE(nullptr, root);
  tjsonDeleteItemFromObject(root, "TimeConfig");
  SCMCreateStreamReq dst = {0};
  std::unique_ptr<SCMCreateStreamReq, CreateStreamReqCleanup> dstGuard(&dst);
  ASSERT_EQ(TSDB_CODE_SUCCESS, jsonToSCMCreateStreamReq(root, &dst));
  EXPECT_EQ('\0', dst.timeConfig.timezone[0]);
  EXPECT_EQ(0, dst.timeConfig.firstDayOfWeek);
}

TEST(StreamMsgTest, StateTrueForRoleFieldsSurviveCreateRequestJson) {
  SCMCreateStreamReq src = {0};
  src.triggerType = WINDOW_TYPE_STATE;
  src.trigger.stateWin.startTrueForType = TRUE_FOR_COUNT_ONLY;
  src.trigger.stateWin.startTrueForCount = 2;
  src.trigger.stateWin.endTrueForType = TRUE_FOR_DURATION_ONLY;
  src.trigger.stateWin.endTrueForDuration = 30000;
  char* json = nullptr;
  int32_t len = 0;
  ASSERT_EQ(TSDB_CODE_SUCCESS, scmCreateStreamReqToJson(&src, false, &json, &len));
  std::unique_ptr<char, TaosMemoryCleanup> jsonGuard(json);
  std::unique_ptr<SJson, decltype(&tjsonDelete)> rootGuard(tjsonParse(json), tjsonDelete);
  ASSERT_NE(nullptr, rootGuard.get());
  SCMCreateStreamReq dst = {0};
  std::unique_ptr<SCMCreateStreamReq, CreateStreamReqCleanup> dstGuard(&dst);
  ASSERT_EQ(TSDB_CODE_SUCCESS, jsonToSCMCreateStreamReq(rootGuard.get(), &dst));
  EXPECT_EQ(src.trigger.stateWin.startTrueForType, dst.trigger.stateWin.startTrueForType);
  EXPECT_EQ(src.trigger.stateWin.startTrueForCount, dst.trigger.stateWin.startTrueForCount);
  EXPECT_EQ(src.trigger.stateWin.endTrueForType, dst.trigger.stateWin.endTrueForType);
  EXPECT_EQ(src.trigger.stateWin.endTrueForDuration, dst.trigger.stateWin.endTrueForDuration);

  SJson* trigger = tjsonGetObjectItem(rootGuard.get(), "trigger");
  ASSERT_NE(nullptr, trigger);
  tjsonDeleteItemFromObject(trigger, "startTrueForType");
  tjsonDeleteItemFromObject(trigger, "startTrueForCount");
  tjsonDeleteItemFromObject(trigger, "startTrueForDuration");
  tjsonDeleteItemFromObject(trigger, "endTrueForType");
  tjsonDeleteItemFromObject(trigger, "endTrueForCount");
  tjsonDeleteItemFromObject(trigger, "endTrueForDuration");
  SCMCreateStreamReq legacy = {0};
  std::unique_ptr<SCMCreateStreamReq, CreateStreamReqCleanup> legacyGuard(&legacy);
  ASSERT_EQ(TSDB_CODE_SUCCESS, jsonToSCMCreateStreamReq(rootGuard.get(), &legacy));
  EXPECT_EQ(0, legacy.trigger.stateWin.startTrueForType);
  EXPECT_EQ(0, legacy.trigger.stateWin.startTrueForCount);
  EXPECT_EQ(0, legacy.trigger.stateWin.startTrueForDuration);
  EXPECT_EQ(0, legacy.trigger.stateWin.endTrueForType);
  EXPECT_EQ(0, legacy.trigger.stateWin.endTrueForCount);
  EXPECT_EQ(0, legacy.trigger.stateWin.endTrueForDuration);
}

TEST(StreamMsgTest, StateTrueForRoleFieldsSurviveDeployMessage) {
  SStreamTriggerDeployMsg src = {0};
  std::unique_ptr<SStreamTriggerDeployMsg, TriggerDeployMsgCleanup> srcGuard(&src);
  src.triggerType = WINDOW_TYPE_STATE;
  src.streamName = taosStrdup("s");
  ASSERT_NE(nullptr, src.streamName);
  src.trigger.stateWin.startTrueForType = TRUE_FOR_COUNT_ONLY;
  src.trigger.stateWin.startTrueForCount = 2;
  src.trigger.stateWin.endTrueForType = TRUE_FOR_DURATION_ONLY;
  src.trigger.stateWin.endTrueForDuration = 30000;

  SEncoder sizeEncoder = {};
  tEncoderInit(&sizeEncoder, nullptr, 0);
  ASSERT_EQ(TSDB_CODE_SUCCESS, tEncodeSStreamTriggerDeployMsg(&sizeEncoder, &src));
  std::vector<uint8_t> bytes(sizeEncoder.pos, 0);
  tEncoderClear(&sizeEncoder);
  SEncoder encoder = {};
  tEncoderInit(&encoder, bytes.data(), static_cast<int32_t>(bytes.size()));
  ASSERT_EQ(TSDB_CODE_SUCCESS, tEncodeSStreamTriggerDeployMsg(&encoder, &src));
  tEncoderClear(&encoder);

  SStreamTriggerDeployMsg dst = {0};
  std::unique_ptr<SStreamTriggerDeployMsg, TriggerDeployMsgCleanup> dstGuard(&dst);
  SDecoder decoder = {};
  tDecoderInit(&decoder, bytes.data(), static_cast<uint32_t>(bytes.size()));
  ASSERT_EQ(TSDB_CODE_SUCCESS, tDecodeSStreamTriggerDeployMsg(&decoder, &dst));
  tDecoderClear(&decoder);
  EXPECT_EQ(src.trigger.stateWin.startTrueForType, dst.trigger.stateWin.startTrueForType);
  EXPECT_EQ(src.trigger.stateWin.startTrueForCount, dst.trigger.stateWin.startTrueForCount);
  EXPECT_EQ(src.trigger.stateWin.endTrueForType, dst.trigger.stateWin.endTrueForType);
  EXPECT_EQ(src.trigger.stateWin.endTrueForDuration, dst.trigger.stateWin.endTrueForDuration);

  // Upgrade compatibility is provided by legacy persisted JSON and deployment
  // regeneration. Truncating this standalone buffer does not model an embedded
  // deployment in a heartbeat, which has additional fields after the trigger.

}

TEST(StreamMsgTest, CreateRequestTimeConfigRpcRoundTrip) {
  SCMCreateStreamReq src = {0};
  src.triggerType = WINDOW_TYPE_INTERVAL;
  tstrncpy(src.timeConfig.timezone, "America/New_York", sizeof(src.timeConfig.timezone));
  src.timeConfig.firstDayOfWeek = 0;
  int32_t encoded = tSerializeSCMCreateStreamReq(nullptr, 0, &src);
  ASSERT_GT(encoded, 0);
  std::vector<uint8_t> bytes(encoded, 0);
  ASSERT_EQ(encoded, tSerializeSCMCreateStreamReq(bytes.data(), encoded, &src));
  SCMCreateStreamReq dst = {0};
  std::unique_ptr<SCMCreateStreamReq, CreateStreamReqCleanup> dstGuard(&dst);
  ASSERT_EQ(TSDB_CODE_SUCCESS, tDeserializeSCMCreateStreamReq(bytes.data(), encoded, &dst));
  EXPECT_STREQ("America/New_York", dst.timeConfig.timezone);
  EXPECT_EQ(0, dst.timeConfig.firstDayOfWeek);
}

TEST(StreamMsgTest, TriggerDeployTimeConfigBinaryRoundTrip) {
  SStreamTriggerDeployMsg src = {0};
  std::unique_ptr<SStreamTriggerDeployMsg, TriggerDeployMsgCleanup> srcGuard(&src);
  src.triggerType = WINDOW_TYPE_INTERVAL;
  src.streamName = taosStrdup("s");
  ASSERT_NE(nullptr, src.streamName);
  src.addOptions = STREAM_OPTION_FLUSH_ON_OUTER_CLOSE;
  src.triggerSourceColIds = taosArrayInit(2, sizeof(col_id_t));
  ASSERT_NE(nullptr, src.triggerSourceColIds);
  col_id_t sourceCol = 4;
  ASSERT_NE(nullptr, taosArrayPush(src.triggerSourceColIds, &sourceCol));
  sourceCol = 7;
  ASSERT_NE(nullptr, taosArrayPush(src.triggerSourceColIds, &sourceCol));
  tstrncpy(src.timeConfig.timezone, "UTC+8", sizeof(src.timeConfig.timezone));
  src.timeConfig.firstDayOfWeek = 6;

  SEncoder sizeEncoder = {};
  tEncoderInit(&sizeEncoder, nullptr, 0);
  ASSERT_EQ(TSDB_CODE_SUCCESS, tEncodeSStreamTriggerDeployMsg(&sizeEncoder, &src));
  int32_t encoded = sizeEncoder.pos;
  ASSERT_GT(encoded, 0);
  tEncoderClear(&sizeEncoder);

  std::vector<uint8_t> bytes(encoded, 0);
  SEncoder             encoder = {};
  tEncoderInit(&encoder, bytes.data(), static_cast<int32_t>(bytes.size()));
  ASSERT_EQ(TSDB_CODE_SUCCESS, tEncodeSStreamTriggerDeployMsg(&encoder, &src));
  ASSERT_EQ(encoded, encoder.pos);
  tEncoderClear(&encoder);

  SStreamTriggerDeployMsg dst = {0};
  std::unique_ptr<SStreamTriggerDeployMsg, TriggerDeployMsgCleanup> dstGuard(&dst);
  SDecoder                decoder = {};
  tDecoderInit(&decoder, bytes.data(), static_cast<uint32_t>(bytes.size()));
  ASSERT_EQ(TSDB_CODE_SUCCESS, tDecodeSStreamTriggerDeployMsg(&decoder, &dst));
  tDecoderClear(&decoder);
  EXPECT_STREQ("UTC+8", dst.timeConfig.timezone);
  EXPECT_EQ(6, dst.timeConfig.firstDayOfWeek);
  EXPECT_EQ(src.addOptions, dst.addOptions);
  ASSERT_NE(nullptr, dst.triggerSourceColIds);
  ASSERT_EQ(2, taosArrayGetSize(dst.triggerSourceColIds));
  EXPECT_EQ(4, *(col_id_t*)taosArrayGet(dst.triggerSourceColIds, 0));
  EXPECT_EQ(7, *(col_id_t*)taosArrayGet(dst.triggerSourceColIds, 1));
  EXPECT_EQ(nullptr, dst.pCalcReadVgIds);
}

TEST(StreamMsgTest, HeartbeatPreservesTriggerSourceColumnsCapability) {
  for (bool supportsTriggerSourceCols : {false, true}) {
    SStreamHbMsg source = {};
    source.observabilityVersion = STREAM_HB_OBSERVABILITY_VERSION_V1;
    source.supportsTriggerSourceCols = supportsTriggerSourceCols;
    std::vector<uint8_t> bytes(256);
    SEncoder encoder = {};
    tEncoderInit(&encoder, bytes.data(), bytes.size());
    int32_t encoded = tEncodeStreamHbMsg(&encoder, &source);
    tEncoderClear(&encoder);
    ASSERT_GT(encoded, 0);

    SStreamHbMsg decoded = {};
    SDecoder decoder = {};
    tDecoderInit(&decoder, bytes.data(), encoded);
    int32_t code = tDecodeStreamHbMsg(&decoder, &decoded);
    EXPECT_EQ(TSDB_CODE_SUCCESS, code);
    EXPECT_EQ(STREAM_HB_OBSERVABILITY_VERSION_V1, decoded.observabilityVersion);
    EXPECT_EQ(supportsTriggerSourceCols, decoded.supportsTriggerSourceCols);
    tCleanupStreamHbMsg(&decoded, true);
    tDecoderClear(&decoder);
  }
}

TEST(StreamMsgTest, TriggerDeployCalcReadVgroupsRoundTrip) {
  const int32_t vgIds[] = {7, 11};
  for (size_t count : {0U, 2U}) {
    SStreamTriggerDeployMsg src = {};
    std::unique_ptr<SStreamTriggerDeployMsg, TriggerDeployMsgCleanup> srcGuard(&src);
    src.triggerType = WINDOW_TYPE_INTERVAL;
    src.streamName = taosStrdup("s");
    src.pCalcReadVgIds = taosArrayInit(count, sizeof(int32_t));
    ASSERT_NE(nullptr, src.streamName);
    ASSERT_NE(nullptr, src.pCalcReadVgIds);
    for (size_t idx = 0; idx < count; ++idx) {
      ASSERT_NE(nullptr, taosArrayPush(src.pCalcReadVgIds, &vgIds[idx]));
    }
    const col_id_t sourceColId = 4;
    if (count > 0) {
      src.triggerSourceColIds = taosArrayInit(1, sizeof(col_id_t));
      ASSERT_NE(nullptr, src.triggerSourceColIds);
      ASSERT_NE(nullptr, taosArrayPush(src.triggerSourceColIds, &sourceColId));
    }

    SEncoder sizeEncoder = {};
    tEncoderInit(&sizeEncoder, nullptr, 0);
    ASSERT_EQ(TSDB_CODE_SUCCESS, tEncodeSStreamTriggerDeployMsg(&sizeEncoder, &src));
    std::vector<uint8_t> bytes(sizeEncoder.pos, 0);
    tEncoderClear(&sizeEncoder);
    SEncoder encoder = {};
    tEncoderInit(&encoder, bytes.data(), bytes.size());
    ASSERT_EQ(TSDB_CODE_SUCCESS, tEncodeSStreamTriggerDeployMsg(&encoder, &src));
    tEncoderClear(&encoder);

    SStreamTriggerDeployMsg dst = {};
    std::unique_ptr<SStreamTriggerDeployMsg, TriggerDeployMsgCleanup> dstGuard(&dst);
    SDecoder decoder = {};
    tDecoderInit(&decoder, bytes.data(), bytes.size());
    ASSERT_EQ(TSDB_CODE_SUCCESS, tDecodeSStreamTriggerDeployMsg(&decoder, &dst));
    EXPECT_TRUE(tDecodeIsEnd(&decoder));
    tDecoderClear(&decoder);
    ASSERT_NE(nullptr, dst.pCalcReadVgIds);
    ASSERT_EQ(count, taosArrayGetSize(dst.pCalcReadVgIds));
    for (size_t idx = 0; idx < count; ++idx) {
      EXPECT_EQ(vgIds[idx], *static_cast<int32_t*>(taosArrayGet(dst.pCalcReadVgIds, idx)));
    }
    EXPECT_EQ(src.addOptions, dst.addOptions);
    if (count > 0) {
      ASSERT_NE(nullptr, dst.triggerSourceColIds);
      ASSERT_EQ(1, taosArrayGetSize(dst.triggerSourceColIds));
      EXPECT_EQ(sourceColId, *static_cast<col_id_t*>(taosArrayGet(dst.triggerSourceColIds, 0)));
    } else {
      EXPECT_EQ(nullptr, dst.triggerSourceColIds);
    }
  }
}

// The resolve request carries the caller's metadata txn snapshot across the
// cross-vnode RPC. Losing it on the wire silently downgrades chain resolution
// to the committed snapshot, which is exactly the regression this frame must
// not allow: assert the field survives a full serialize/deserialize cycle.
TEST(StreamMsgTest, VTableRefResolveReqCarriesTxnId) {
  SVTableRefResolveReq req = {0};
  req.ver   = 7;
  req.txnId = 0x0123456789ABCDEFLL;
  req.groups = taosArrayInit(1, sizeof(SVTableRefResolveGroupItem));
  ASSERT_NE(nullptr, req.groups);

  SVTableRefResolveGroupItem g = {0};
  tstrncpy(g.dbName, "db1", TSDB_DB_NAME_LEN);
  tstrncpy(g.tableName, "vt1", TSDB_TABLE_NAME_LEN);
  g.cols = taosArrayInit(2, sizeof(SVTableRefResolveColSpec));
  ASSERT_NE(nullptr, g.cols);

  SVTableRefResolveColSpec c0 = {0};
  tstrncpy(c0.colName, "c1", TSDB_COL_NAME_LEN);
  c0.kind = STREAM_VREF_KIND_COL;
  ASSERT_NE(nullptr, taosArrayPush(g.cols, &c0));

  SVTableRefResolveColSpec c1 = {0};
  tstrncpy(c1.colName, "t1", TSDB_COL_NAME_LEN);
  c1.kind = STREAM_VREF_KIND_TAG;
  ASSERT_NE(nullptr, taosArrayPush(g.cols, &c1));

  ASSERT_NE(nullptr, taosArrayPush(req.groups, &g));

  int32_t encoded = tSerializeSVTableRefResolveReq(nullptr, 0, &req);
  ASSERT_GT(encoded, 0);

  std::vector<char> bytes(encoded, 0);
  ASSERT_EQ(encoded, tSerializeSVTableRefResolveReq(bytes.data(), encoded, &req));

  SVTableRefResolveReq dst = {0};
  ASSERT_EQ(0, tDeserializeSVTableRefResolveReq(bytes.data(), encoded, &dst));

  EXPECT_EQ(req.ver, dst.ver);
  EXPECT_EQ(req.txnId, dst.txnId);
  ASSERT_NE(nullptr, dst.groups);
  ASSERT_EQ(1, taosArrayGetSize(dst.groups));
  SVTableRefResolveGroupItem *gp = static_cast<SVTableRefResolveGroupItem *>(taosArrayGet(dst.groups, 0));
  ASSERT_NE(nullptr, gp);
  EXPECT_STREQ("db1", gp->dbName);
  EXPECT_STREQ("vt1", gp->tableName);
  ASSERT_NE(nullptr, gp->cols);
  ASSERT_EQ(2, taosArrayGetSize(gp->cols));
  SVTableRefResolveColSpec *cp0 = static_cast<SVTableRefResolveColSpec *>(taosArrayGet(gp->cols, 0));
  ASSERT_NE(nullptr, cp0);
  EXPECT_STREQ("c1", cp0->colName);
  EXPECT_EQ(STREAM_VREF_KIND_COL, cp0->kind);
  SVTableRefResolveColSpec *cp1 = static_cast<SVTableRefResolveColSpec *>(taosArrayGet(gp->cols, 1));
  ASSERT_NE(nullptr, cp1);
  EXPECT_STREQ("t1", cp1->colName);
  EXPECT_EQ(STREAM_VREF_KIND_TAG, cp1->kind);

  tFreeSVTableRefResolveReq(&dst);
  tFreeSVTableRefResolveReq(&req);
}

// A peer that predates txn propagation emits the same frame without the trailing
// txnId. Such a frame must still decode (falling back to the committed snapshot)
// instead of failing the RPC, otherwise a mixed-version cluster loses ref resolve.
TEST(StreamMsgTest, VTableRefResolveReqDecodesLegacyFrameWithoutTxnId) {
  const int64_t ver     = 9;
  const int32_t nGroups = 0;

  SEncoder sizeEncoder = {};
  tEncoderInit(&sizeEncoder, nullptr, 0);
  ASSERT_EQ(0, tStartEncode(&sizeEncoder));
  ASSERT_EQ(0, tEncodeI64(&sizeEncoder, ver));
  ASSERT_EQ(0, tEncodeI32(&sizeEncoder, nGroups));
  tEndEncode(&sizeEncoder);
  int32_t encoded = sizeEncoder.pos;
  ASSERT_GT(encoded, 0);
  tEncoderClear(&sizeEncoder);

  std::vector<uint8_t> bytes(encoded, 0);
  SEncoder             encoder = {};
  tEncoderInit(&encoder, bytes.data(), encoded);
  ASSERT_EQ(0, tStartEncode(&encoder));
  ASSERT_EQ(0, tEncodeI64(&encoder, ver));
  ASSERT_EQ(0, tEncodeI32(&encoder, nGroups));
  tEndEncode(&encoder);
  ASSERT_EQ(encoded, encoder.pos);
  tEncoderClear(&encoder);

  SVTableRefResolveReq dst = {0};
  ASSERT_EQ(0, tDeserializeSVTableRefResolveReq(bytes.data(), encoded, &dst));
  EXPECT_EQ(ver, dst.ver);
  EXPECT_EQ(0, dst.txnId);
  EXPECT_EQ(nullptr, dst.groups);
  tFreeSVTableRefResolveReq(&dst);
}

TEST(StreamMsgTest, WalScopeIsOptionalAndVersionZeroIsBounded) {
  for (auto type : {STRIGGER_PULL_WAL_META_NEW, STRIGGER_PULL_WAL_DATA_NEW, STRIGGER_PULL_WAL_META_DATA_NEW}) {
    SSTriggerPullRequestUnion req = {};
    req.base.type = type;
    for (uint64_t round : {0U, 12U}) {
      req.base.timeAlignWalRound = round;
      req.base.timeAlignWalRequest = 19;
      int32_t len = tSerializeSTriggerPullRequest(nullptr, 0, &req.base);
      ASSERT_GT(len, 0);
      std::vector<char> wire(len);
      ASSERT_EQ(len, tSerializeSTriggerPullRequest(wire.data(), len, &req.base));
      SSTriggerPullRequestUnion copy = {};
      ASSERT_EQ(0, tDeserializeSTriggerPullRequest(wire.data(), len, &copy));
      EXPECT_EQ(round, copy.base.timeAlignWalRound);
      EXPECT_EQ(round ? 19U : 0U, copy.base.timeAlignWalRequest);
      tDestroySTriggerPullRequest(&copy);
    }
  }
}

TEST(StreamMsgTest, WalReplayExtensionPreservesAlignmentScope) {
  for (auto type : {STRIGGER_PULL_WAL_META_NEW, STRIGGER_PULL_WAL_DATA_NEW, STRIGGER_PULL_WAL_META_DATA_NEW,
                    STRIGGER_PULL_WAL_CALC_DATA_NEW}) {
    for (uint64_t round : {0U, 12U}) {
      SSTriggerPullRequestUnion req = {};
      req.base.type = type;
      req.base.timeAlignWalRound = round;
      req.base.timeAlignWalRequest = 19;
      if (type == STRIGGER_PULL_WAL_META_NEW) req.walMetaNewReq.requireAllVersions = true;
      else if (type == STRIGGER_PULL_WAL_META_DATA_NEW) req.walMetaDataNewReq.requireAllVersions = true;
      else req.walDataNewReq.requireAllVersions = true;
      int32_t len = tSerializeSTriggerPullRequest(nullptr, 0, &req.base);
      ASSERT_GT(len, 0);
      std::vector<char> wire(len);
      ASSERT_EQ(len, tSerializeSTriggerPullRequest(wire.data(), len, &req.base));
      SSTriggerPullRequestUnion copy = {};
      ASSERT_EQ(0, tDeserializeSTriggerPullRequest(wire.data(), len, &copy));
      EXPECT_EQ(round, copy.base.timeAlignWalRound);
      EXPECT_EQ(round ? 19U : 0U, copy.base.timeAlignWalRequest);
      if (type == STRIGGER_PULL_WAL_META_NEW) EXPECT_TRUE(copy.walMetaNewReq.requireAllVersions);
      else if (type == STRIGGER_PULL_WAL_META_DATA_NEW) EXPECT_TRUE(copy.walMetaDataNewReq.requireAllVersions);
      else EXPECT_TRUE(copy.walDataNewReq.requireAllVersions);
      tDestroySTriggerPullRequest(&copy);
    }
  }
}

TEST(StreamMsgTest, ReaderDeploymentRetainsTimeAlignConsumerAndLegacyKind) {
  for (int kind : {0, 1, 2, 3}) {
    SStreamReaderDeployMsg source = {};
    source.triggerReader = kind != 0;
    if (source.triggerReader) {
      source.msg.trigger.timeAlignConsumer = kind == 2;
      source.msg.trigger.requireLocalVtableRefs = kind >= 2;
    }
    uint8_t  wire[256] = {};
    SEncoder encoder;
    tEncoderInit(&encoder, wire, sizeof(wire));
    ASSERT_EQ(0, tEncodeSStreamReaderDeployMsg(&encoder, &source));
    ASSERT_EQ(kind, wire[0]);
    int32_t length = encoder.pos;
    tEncoderClear(&encoder);

    SDecoder decoder;
    tDecoderInit(&decoder, wire, length);
    SStreamReaderDeployMsg decoded = {};
    ASSERT_EQ(0, tDecodeSStreamReaderDeployMsg(&decoder, &decoded));
    EXPECT_EQ(source.triggerReader, decoded.triggerReader);
    if (decoded.triggerReader) {
      EXPECT_EQ(kind == 2, decoded.msg.trigger.timeAlignConsumer);
      EXPECT_EQ(kind >= 2, decoded.msg.trigger.requireLocalVtableRefs);
    }
    EXPECT_EQ(length, decoder.pos);
    tFreeSStreamReaderDeployMsg(&decoded);
    tDecoderClear(&decoder);
  }
}

TEST(StreamMsgTest, OnlyAlignedReaderDeploymentsUseTheExtendedHeader) {
  for (int kind : {0, 1, 2, 3}) {
    SCOPED_TRACE(kind);
    SStmTaskDeploy source = {};
    source.task.type = STREAM_READER_TASK;
    auto& reader = source.msg.reader;
    reader.triggerReader = kind != 0;
    if (reader.triggerReader) {
      reader.msg.trigger.timeAlignConsumer = kind == 2;
      reader.msg.trigger.requireLocalVtableRefs = kind >= 2;
    }
    uint8_t  wire[256] = {};
    SEncoder encoder;
    tEncoderInit(&encoder, wire, sizeof(wire));
    ASSERT_EQ(0, tEncodeSStmTaskDeploy(&encoder, &source));
    const int length = encoder.pos;
    tEncoderClear(&encoder);

    SDecoder    decoder;
    SStreamTask header = {};
    tDecoderInit(&decoder, wire, length);
    EXPECT_EQ(kind >= 2 ? TSDB_CODE_MSG_DECODE_ERROR : 0, tDecodeStreamTask(&decoder, &header));
    tDecoderClear(&decoder);

    SStmTaskDeploy decoded = {};
    tDecoderInit(&decoder, wire, length);
    ASSERT_EQ(0, tDecodeSStmTaskDeploy(&decoder, &decoded));
    EXPECT_EQ(length, decoder.pos);
    EXPECT_EQ(STREAM_READER_TASK, decoded.task.type);
    EXPECT_EQ(kind != 0, decoded.msg.reader.triggerReader);
    if (decoded.msg.reader.triggerReader) {
      EXPECT_EQ(kind == 2, decoded.msg.reader.msg.trigger.timeAlignConsumer);
      EXPECT_EQ(kind >= 2, decoded.msg.reader.msg.trigger.requireLocalVtableRefs);
    }
    tFreeSStmTaskDeploy(&decoded);
    tDecoderClear(&decoder);
  }
}

TEST(StreamMsgTest, AlignedAndReloadedTriggersRequireAnExtendedDeploymentHeader) {
  for (int kind : {0, 1, 2, 3}) {
    SCOPED_TRACE(kind);
    bool aligned = (kind & 1) != 0;
    bool reloaded = (kind & 2) != 0;
    SStmTaskDeploy source = {};
    source.task.type = STREAM_TRIGGER_TASK;
    source.msg.trigger.streamName = const_cast<char*>("beats");
    source.msg.trigger.triggerType = WINDOW_TYPE_INTERVAL;
    source.msg.trigger.addOptions = aligned ? STREAM_OPTION_TIME_ALIGN : 0;
    source.msg.trigger.reloadCheckpointVersion = reloaded ? 7 : 0;
    uint8_t  wire[1024] = {};
    SEncoder encoder;
    tEncoderInit(&encoder, wire, sizeof(wire));
    ASSERT_EQ(0, tEncodeSStmTaskDeploy(&encoder, &source));
    const int length = encoder.pos;
    tEncoderClear(&encoder);

    SDecoder    decoder;
    SStreamTask header = {};
    tDecoderInit(&decoder, wire, length);
    EXPECT_EQ(aligned || reloaded ? TSDB_CODE_MSG_DECODE_ERROR : 0, tDecodeStreamTask(&decoder, &header));
    tDecoderClear(&decoder);
    SStmTaskDeploy decoded = {};
    tDecoderInit(&decoder, wire, length);
    ASSERT_EQ(0, tDecodeSStmTaskDeploy(&decoder, &decoded));
    EXPECT_EQ(length, decoder.pos);
    EXPECT_EQ(STREAM_TRIGGER_TASK, decoded.task.type);
    EXPECT_EQ(source.msg.trigger.addOptions, decoded.msg.trigger.addOptions);
    EXPECT_EQ(source.msg.trigger.reloadCheckpointVersion, decoded.msg.trigger.reloadCheckpointVersion);
    tFreeSStmTaskDeploy(&decoded);
    tDecoderClear(&decoder);
  }
}

TEST(StreamMsgTest, OnlyAlignedTopRunnersRequireTheExtendedDeploymentHeader) {
  for (bool top : {false, true}) {
    for (bool aligned : {false, true}) {
      SStmTaskDeploy src = {};
      src.task.type = STREAM_RUNNER_TASK;
      src.msg.runner.streamName = const_cast<char*>("beats");
      src.msg.runner.pPlan = const_cast<char*>("runner");
      src.msg.runner.topPlan = top;
      src.msg.runner.addOptions = aligned ? STREAM_OPTION_TIME_ALIGN : 0;
      uint8_t  wire[1024] = {};
      SEncoder encoder;
      tEncoderInit(&encoder, wire, sizeof(wire));
      ASSERT_EQ(0, tEncodeSStmTaskDeploy(&encoder, &src));
      int length = encoder.pos;
      tEncoderClear(&encoder);

      SStreamTask header = {};
      SDecoder    decoder;
      tDecoderInit(&decoder, wire, length);
      EXPECT_EQ(top && aligned ? TSDB_CODE_MSG_DECODE_ERROR : 0, tDecodeStreamTask(&decoder, &header));
      tDecoderClear(&decoder);
      SStmTaskDeploy dst = {};
      tDecoderInit(&decoder, wire, length);
      ASSERT_EQ(0, tDecodeSStmTaskDeploy(&decoder, &dst));
      EXPECT_EQ(length, decoder.pos);
      EXPECT_EQ(STREAM_RUNNER_TASK, dst.task.type);
      EXPECT_EQ(top, dst.msg.runner.topPlan);
      EXPECT_EQ(src.msg.runner.addOptions, dst.msg.runner.addOptions);
      tFreeSStmTaskDeploy(&dst);
      tDecoderClear(&decoder);
    }
  }
}

TEST(StreamMsgTest, TimeAlignFinalEmptyBatchRoundTrip) {
  SSTriggerTimeAlignDataRsp source = {};
  source.scanId = UINT64_MAX;
  source.batchId = UINT64_MAX - 1;
  source.done = true;
  int len = tSerializeSTriggerTimeAlignDataRsp(nullptr, 0, &source);
  ASSERT_GT(len, 0);
  std::vector<char> bytes(len);
  ASSERT_EQ(len, tSerializeSTriggerTimeAlignDataRsp(bytes.data(), len, &source));
  SSTriggerTimeAlignDataRsp decoded = {};
  EXPECT_EQ(0, tDeserializeSTriggerTimeAlignDataRsp(bytes.data(), len, &decoded));
  EXPECT_EQ(source.scanId, decoded.scanId);
  EXPECT_EQ(source.batchId, decoded.batchId);
  EXPECT_TRUE(decoded.done);
  EXPECT_EQ(nullptr, decoded.pBlock);
  tDestroySTriggerTimeAlignDataRsp(&decoded);
  for (int cut = 0; cut < len; ++cut) {
    EXPECT_NE(0, tDeserializeSTriggerTimeAlignDataRsp(bytes.data(), cut, &decoded));
    tDestroySTriggerTimeAlignDataRsp(&decoded);
  }
}

TEST(StreamMsgTest, TimeAlignRawBatchRetainsPhysicalColumnId) {
  SSTriggerTimeAlignDataRsp src = {};
  ASSERT_EQ(0, createDataBlock(&src.pBlock));
  SColumnInfoData col = createColumnInfoData(TSDB_DATA_TYPE_INT, sizeof(int32_t), 72);
  ASSERT_EQ(0, blockDataAppendColInfo(src.pBlock, &col));
  ASSERT_EQ(0, blockDataEnsureCapacity(src.pBlock, 1));
  int32_t value = 80;
  ASSERT_EQ(0, colDataSetVal(static_cast<SColumnInfoData*>(taosArrayGet(src.pBlock->pDataBlock, 0)), 0,
                             reinterpret_cast<const char*>(&value), false));
  src.pBlock->info.rows = 1;
  int len = tSerializeSTriggerTimeAlignDataRsp(nullptr, 0, &src);
  ASSERT_GT(len, 0);
  std::vector<char> bytes(len);
  ASSERT_EQ(len, tSerializeSTriggerTimeAlignDataRsp(bytes.data(), len, &src));
  tDestroySTriggerTimeAlignDataRsp(&src);
  SSTriggerTimeAlignDataRsp decoded = {};
  ASSERT_EQ(0, tDeserializeSTriggerTimeAlignDataRsp(bytes.data(), len, &decoded));
  ASSERT_NE(nullptr, decoded.pBlock);
  EXPECT_EQ(1, decoded.pBlock->info.rows);
  auto* actual = static_cast<SColumnInfoData*>(taosArrayGet(decoded.pBlock->pDataBlock, 0));
  ASSERT_NE(nullptr, actual);
  EXPECT_EQ(72, actual->info.colId);
  EXPECT_EQ(0, memcmp(colDataGetData(actual, 0), &value, sizeof(value)));
  tDestroySTriggerTimeAlignDataRsp(&decoded);
}

TEST(StreamTimeAlignWalCheck, PagesBoundSixteenThousandPhysicalCells) {
  SSTriggerPullRequestUnion request = {};
  request.base.type = STRIGGER_PULL_TIME_ALIGN_WAL_CHECK;
  request.base.timeAlignWalRound = 7;
  request.base.timeAlignWalRequest = 10;
  request.walCheckReq.metaRequest = 9;
  const int                       cells = 1000 * 16;
  std::vector<STimeAlignWalProbe> all(cells);
  int                             pages = 0;
  int                             maxBytes = 0;
  for (int i = 0; i < cells; ++i) {
    all[i].version = 99;
    all[i].uid = i / 16 + 1;
    all[i].cid = static_cast<col_id_t>(i % 16 + 2);
    all[i].ts = 100;
  }
  for (int i = 0; i < cells; i += STREAM_TIME_ALIGN_WAL_CHECK_CELLS) {
    SArray slice = {};
    slice.size = slice.capacity = (std::min)(cells - i, STREAM_TIME_ALIGN_WAL_CHECK_CELLS);
    slice.elemSize = sizeof(all[0]);
    slice.pData = &all[i];
    request.walCheckReq.cells = &slice;
    int bytes = tSerializeSTriggerPullRequest(nullptr, 0, &request.base);
    ASSERT_GT(bytes, 0);
    ASSERT_LT(bytes, 7000);
    maxBytes = (std::max)(maxBytes, bytes);
    ++pages;
    std::vector<char> buf(bytes);
    ASSERT_EQ(bytes, tSerializeSTriggerPullRequest(buf.data(), bytes, &request.base));
    SSTriggerPullRequestUnion copy = {};
    ASSERT_EQ(0, tDeserializeSTriggerPullRequest(buf.data(), bytes, &copy));
    ASSERT_EQ(slice.size, taosArrayGetSize(copy.walCheckReq.cells));
    auto* last = static_cast<STimeAlignWalProbe*>(taosArrayGetLast(copy.walCheckReq.cells));
    EXPECT_EQ(0, tCompareTimeAlignWalProbe(last, &all[i + slice.size - 1]));
    tDestroySTriggerPullRequest(&copy);
  }
  EXPECT_EQ(63, pages);
  RecordProperty("maximum_page_bytes", maxBytes);
  request.base.type = STRIGGER_PULL_WAL_META_NEW;
  request.walMetaNewReq.lastVer = 99;
  request.walMetaNewReq.ctime = INT64_MAX;
  request.walMetaNewReq.withGroupColVals = false;
  request.walMetaNewReq.requestId = 0;
  int metaBytes = tSerializeSTriggerPullRequest(nullptr, 0, &request.base);
  EXPECT_GT(metaBytes, 0);
  EXPECT_LT(metaBytes, 128);
  RecordProperty("metadata_poll_bytes", metaBytes);
}

TEST(StreamTimeAlignWalCheck, MissingStaleAndMalformedPageAreRejected) {
  const uint64_t     id = 99;
  STimeAlignWalProbe cells[2] = {};
  uint8_t            reply[sizeof(id) + 2] = {};
  memcpy(reply, &id, sizeof(id));
  reply[sizeof(id)] = 1;
  EXPECT_NE(0, tDecodeTimeAlignWalCheckRsp(nullptr, 0, id, cells, 2));
  EXPECT_NE(0, tDecodeTimeAlignWalCheckRsp(reply, sizeof(reply) - 1, id, cells, 2));
  EXPECT_NE(0, tDecodeTimeAlignWalCheckRsp(reply, sizeof(reply), id + 1, cells, 2));
  reply[sizeof(id) + 1] = 2;
  EXPECT_NE(0, tDecodeTimeAlignWalCheckRsp(reply, sizeof(reply), id, cells, 2));
  EXPECT_FALSE(cells[0].written);
  reply[sizeof(id) + 1] = 0;
  ASSERT_EQ(0, tDecodeTimeAlignWalCheckRsp(reply, sizeof(reply), id, cells, 2));
  EXPECT_TRUE(cells[0].written);
  EXPECT_FALSE(cells[1].written);
}

TEST(StreamMsgTest, AlignedBoundRequiresReaderIdentity) {
  SStreamTsResponse response = {};
  response.ver = 12;
  uint8_t     buf[128] = {};
  SSDataBlock block = {};
  int32_t     len = tSerializeSStreamTsResponse(buf, sizeof(buf), &response);
  ASSERT_GT(len, 0);
  EXPECT_EQ(0, tDeserializeSStreamTsResponse(buf, len, &block));
  uint64_t sourceId = 0;
  EXPECT_NE(0, tDeserializeTimeAlignBoundRsp(buf, len, &block, &sourceId));
  response.sourceId = 73;
  len = tSerializeSStreamTsResponse(buf, sizeof(buf), &response);
  ASSERT_GT(len, 0);
  EXPECT_EQ(0, tDeserializeTimeAlignBoundRsp(buf, len, &block, &sourceId));
  EXPECT_EQ(response.sourceId, sourceId);
  EXPECT_EQ(12u, block.info.id.groupId);
  blockDataFreeRes(&block);
}

// A client that predates txn support sends the same frame without the trailing txnId.
// It must still decode, and txnId must stay 0 (= not in a txn), or STOP / START from old
// clients would fail the RPC in a mixed-version cluster.
TEST(StreamMsgTest, PauseStreamReqDecodesLegacyFrameWithoutTxnId) {
  const char legacyName[] = "db1.s3";
  const int32_t nameLen = (int32_t)sizeof(legacyName);

  auto build = [&](uint8_t* buf, int32_t cap) {
    SEncoder enc = {};
    tEncoderInit(&enc, buf, cap);
    EXPECT_EQ(0, tStartEncode(&enc));
    EXPECT_EQ(0, tEncodeBinary(&enc, (const uint8_t*)legacyName, nameLen));
    EXPECT_EQ(0, tEncodeI8(&enc, 1));
    tEndEncode(&enc);
    int32_t pos = enc.pos;
    tEncoderClear(&enc);
    return pos;
  };
  int32_t encoded = build(nullptr, 0);
  ASSERT_GT(encoded, 0);
  std::vector<uint8_t> bytes(encoded, 0);
  ASSERT_EQ(encoded, build(bytes.data(), encoded));

  SMPauseStreamReq dst = {0};
  ASSERT_EQ(0, tDeserializeSMPauseStreamReq(bytes.data(), encoded, &dst));
  EXPECT_STREQ(legacyName, dst.name);
  EXPECT_EQ(1, dst.igNotExists);
  EXPECT_EQ(0, dst.txnId);
  tFreeMPauseStreamReq(&dst);
}

TEST(StreamMsgTest, ResumeStreamReqDecodesLegacyFrameWithoutTxnId) {
  const char legacyName[] = "db1.s4";
  const int32_t nameLen = (int32_t)sizeof(legacyName);

  auto build = [&](uint8_t* buf, int32_t cap) {
    SEncoder enc = {};
    tEncoderInit(&enc, buf, cap);
    EXPECT_EQ(0, tStartEncode(&enc));
    EXPECT_EQ(0, tEncodeBinary(&enc, (const uint8_t*)legacyName, nameLen));
    EXPECT_EQ(0, tEncodeI8(&enc, 1));
    EXPECT_EQ(0, tEncodeI8(&enc, 1));
    tEndEncode(&enc);
    int32_t pos = enc.pos;
    tEncoderClear(&enc);
    return pos;
  };
  int32_t encoded = build(nullptr, 0);
  ASSERT_GT(encoded, 0);
  std::vector<uint8_t> bytes(encoded, 0);
  ASSERT_EQ(encoded, build(bytes.data(), encoded));

  SMResumeStreamReq dst = {0};
  ASSERT_EQ(0, tDeserializeSMResumeStreamReq(bytes.data(), encoded, &dst));
  EXPECT_STREQ(legacyName, dst.name);
  EXPECT_EQ(1, dst.igNotExists);
  EXPECT_EQ(1, dst.igUntreated);
  EXPECT_EQ(0, dst.txnId);
  tFreeMResumeStreamReq(&dst);
}

TEST(StreamMsgTest, PauseStreamReqCarriesTxnId) {
  SMPauseStreamReq src = {0};
  char nm5[] = "db1.s5";
  src.name = nm5;
  src.igNotExists = 1;
  src.txnId = 0x0123456789ABCDEFLL;
  int32_t len = tSerializeSMPauseStreamReq(nullptr, 0, &src);
  ASSERT_GT(len, 0);
  std::vector<uint8_t> bytes(len, 0);
  ASSERT_EQ(len, tSerializeSMPauseStreamReq(bytes.data(), len, &src));
  SMPauseStreamReq dst = {0};
  ASSERT_EQ(0, tDeserializeSMPauseStreamReq(bytes.data(), len, &dst));
  EXPECT_STREQ("db1.s5", dst.name);
  EXPECT_EQ(1, dst.igNotExists);
  EXPECT_EQ(src.txnId, dst.txnId);
  tFreeMPauseStreamReq(&dst);
}

TEST(StreamMsgTest, ResumeStreamReqCarriesTxnId) {
  SMResumeStreamReq src = {0};
  char nm6[] = "db1.s6";
  src.name = nm6;
  src.igNotExists = 1;
  src.igUntreated = 1;
  src.txnId = 0x0123456789ABCDEFLL;
  int32_t len = tSerializeSMResumeStreamReq(nullptr, 0, &src);
  ASSERT_GT(len, 0);
  std::vector<uint8_t> bytes(len, 0);
  ASSERT_EQ(len, tSerializeSMResumeStreamReq(bytes.data(), len, &src));
  SMResumeStreamReq dst = {0};
  ASSERT_EQ(0, tDeserializeSMResumeStreamReq(bytes.data(), len, &dst));
  EXPECT_STREQ("db1.s6", dst.name);
  EXPECT_EQ(1, dst.igNotExists);
  EXPECT_EQ(1, dst.igUntreated);
  EXPECT_EQ(src.txnId, dst.txnId);
  tFreeMResumeStreamReq(&dst);
}

TEST(StreamMsgTest, NotifyPersistJsonRoundTrip) {
  SCMCreateStreamReq src = {0};
  src.triggerType = WINDOW_TYPE_INTERVAL;
  src.notifyPersist = 1;
  src.notifyDb = taosStrdup("0.stream_notifydb");
  ASSERT_NE(nullptr, src.notifyDb);
  src.notifyDbUid = 0x0102030405060708LL;
  src.notifyStbSuid = 0x1112131415161718ULL;
  src.notifyStbSver = 7;
  src.notifyStbColVer = 11;
  src.notifyCtbUid = 0x2122232425262728ULL;
  src.notifyVgId = 9;
  std::unique_ptr<SCMCreateStreamReq, CreateStreamReqCleanup> srcGuard(&src);

  int32_t encoded = tSerializeSCMCreateStreamReq(nullptr, 0, &src);
  ASSERT_GT(encoded, 0);
  std::vector<uint8_t> bytes(encoded, 0);
  ASSERT_EQ(encoded, tSerializeSCMCreateStreamReq(bytes.data(), encoded, &src));

  SCMCreateStreamReq dst = {0};
  std::unique_ptr<SCMCreateStreamReq, CreateStreamReqCleanup> dstGuard(&dst);
  ASSERT_EQ(TSDB_CODE_SUCCESS, tDeserializeSCMCreateStreamReq(bytes.data(), encoded, &dst));
  EXPECT_EQ(1, dst.notifyPersist);
  ASSERT_NE(nullptr, dst.notifyDb);
  EXPECT_STREQ("0.stream_notifydb", dst.notifyDb);
  EXPECT_EQ(src.notifyDbUid, dst.notifyDbUid);
  EXPECT_EQ(src.notifyStbSuid, dst.notifyStbSuid);
  EXPECT_EQ(src.notifyStbSver, dst.notifyStbSver);
  EXPECT_EQ(src.notifyStbColVer, dst.notifyStbColVer);
  EXPECT_EQ(src.notifyCtbUid, dst.notifyCtbUid);
  EXPECT_EQ(src.notifyVgId, dst.notifyVgId);

  // a request written before the feature existed carries none of the new keys and must stay disabled
  char*   json = nullptr;
  int32_t jsonLen = 0;
  ASSERT_EQ(TSDB_CODE_SUCCESS, scmCreateStreamReqToJson(&src, false, &json, &jsonLen));
  std::unique_ptr<char, TaosMemoryCleanup>       jsonGuard(json);
  std::unique_ptr<SJson, decltype(&tjsonDelete)> rootGuard(tjsonParse(json), tjsonDelete);
  SJson*                                         root = rootGuard.get();
  ASSERT_NE(nullptr, root);
  tjsonDeleteItemFromObject(root, "notifyPersist");
  tjsonDeleteItemFromObject(root, "notifyDb");
  tjsonDeleteItemFromObject(root, "notifyDbUid");
  tjsonDeleteItemFromObject(root, "notifyStbSuid");
  tjsonDeleteItemFromObject(root, "notifyStbSver");
  tjsonDeleteItemFromObject(root, "notifyStbColVer");
  tjsonDeleteItemFromObject(root, "notifyCtbUid");
  tjsonDeleteItemFromObject(root, "notifyVgId");
  SCMCreateStreamReq legacy = {0};
  std::unique_ptr<SCMCreateStreamReq, CreateStreamReqCleanup> legacyGuard(&legacy);
  ASSERT_EQ(TSDB_CODE_SUCCESS, jsonToSCMCreateStreamReq(root, &legacy));
  EXPECT_EQ(0, legacy.notifyPersist);
  EXPECT_EQ(nullptr, legacy.notifyDb);
  EXPECT_EQ(0, legacy.notifyDbUid);
}

TEST(StreamMsgTest, NotifyPersistIdentityStages) {
  SStreamNotifyPersistTarget target = {0};
  target.config.dbFName = taosStrdup("0.stream_notifydb");
  ASSERT_NE(nullptr, target.config.dbFName);

  // a disabled target must not carry a sink
  EXPECT_EQ(TSDB_CODE_INVALID_PARA, streamNotifyPersistTargetValidate(&target, false));

  target.config.enabled = 1;
  EXPECT_EQ(TSDB_CODE_SUCCESS, streamNotifyPersistTargetValidate(&target, false));
  // creation tolerates unassigned identities, save/deploy and recovery do not
  EXPECT_EQ(TSDB_CODE_INVALID_PARA, streamNotifyPersistTargetValidate(&target, true));

  SSchema         cols[2] = {};
  SSchemaWrapper  wrapper = {0};
  wrapper.nCols = 2;
  wrapper.version = 3;
  wrapper.pSchema = cols;
  target.dbUid = 5;
  target.stbUid = 6;
  target.ctbUid = 7;
  target.schemaVersion = 3;
  target.pSchema = &wrapper;
  EXPECT_EQ(TSDB_CODE_INVALID_PARA, streamNotifyPersistTargetValidate(&target, true));

  // a target without a vgroup cannot be routed, so it is not a usable identity either
  target.vgId = 2;
  EXPECT_EQ(TSDB_CODE_INVALID_PARA, streamNotifyPersistTargetValidate(&target, true));
  tstrncpy(target.ctbName, "stream_notifications_7", sizeof(target.ctbName));
  EXPECT_EQ(TSDB_CODE_SUCCESS, streamNotifyPersistTargetValidate(&target, true));

  target.pSchema = nullptr;
  EXPECT_EQ(TSDB_CODE_INVALID_PARA, streamNotifyPersistTargetValidate(&target, true));
  target.pSchema = &wrapper;
  target.schemaVersion = 0;
  EXPECT_EQ(TSDB_CODE_INVALID_PARA, streamNotifyPersistTargetValidate(&target, true));
  target.schemaVersion = 3;

  target.ctbName[0] = '\0';
  EXPECT_EQ(TSDB_CODE_INVALID_PARA, streamNotifyPersistTargetValidate(&target, true));
  tstrncpy(target.ctbName, "stream_notifications_7", sizeof(target.ctbName));

  target.vgId = 0;
  EXPECT_EQ(TSDB_CODE_INVALID_PARA, streamNotifyPersistTargetValidate(&target, true));
  target.vgId = 2;

  taosMemoryFree(target.config.dbFName);
  target.config.dbFName = nullptr;
  EXPECT_EQ(TSDB_CODE_STREAM_NOTIFY_DB_INVALID, streamNotifyPersistTargetValidate(&target, false));
  target.config.dbFName = taosStrdup("0.stream_notifydb");
  ASSERT_NE(nullptr, target.config.dbFName);

  target.pSchema = nullptr;
  streamNotifyPersistTargetClear(&target);
}

TEST(StreamMsgTest, NotifyPersistCloneFailure) {
  SStreamNotifyPersistTarget src = {0};
  src.config.enabled = 1;
  src.config.dbFName = taosStrdup("0.stream_notifydb");
  ASSERT_NE(nullptr, src.config.dbFName);
  src.dbUid = 5;
  src.stbUid = 6;
  src.ctbUid = 7;
  src.schemaVersion = 3;
  src.vgId = 2;
  tstrncpy(src.ctbName, "stream_notifications_7", sizeof(src.ctbName));

  SSchemaWrapper wrapper = {0};
  wrapper.nCols = 1;
  wrapper.version = 3;
  wrapper.pSchema = nullptr;  // not clonable
  src.pSchema = &wrapper;

  SStreamNotifyPersistTarget dst = {0};
  dst.config.dbFName = taosStrdup("0.stale");
  ASSERT_NE(nullptr, dst.config.dbFName);
  EXPECT_EQ(TSDB_CODE_INVALID_PARA, streamNotifyPersistTargetClone(&src, &dst));
  // a failed clone must leave an empty target behind, not a partially copied one
  EXPECT_EQ(nullptr, dst.config.dbFName);
  EXPECT_EQ(nullptr, dst.pSchema);
  EXPECT_EQ(0, dst.dbUid);

  SSchema cols[1] = {};
  wrapper.pSchema = cols;
  ASSERT_EQ(TSDB_CODE_SUCCESS, streamNotifyPersistTargetClone(&src, &dst));
  ASSERT_NE(nullptr, dst.config.dbFName);
  EXPECT_STREQ("0.stream_notifydb", dst.config.dbFName);
  EXPECT_NE(src.config.dbFName, dst.config.dbFName);
  EXPECT_NE(src.pSchema, dst.pSchema);
  ASSERT_NE(nullptr, dst.pSchema);
  EXPECT_EQ(1, dst.pSchema->nCols);
  EXPECT_EQ(6, dst.stbUid);
  EXPECT_EQ(2, dst.vgId);
  EXPECT_STREQ("stream_notifications_7", dst.ctbName);
  EXPECT_EQ(TSDB_CODE_SUCCESS, streamNotifyPersistTargetValidate(&dst, true));

  streamNotifyPersistTargetClear(&dst);
  EXPECT_EQ(nullptr, dst.config.dbFName);
  EXPECT_EQ(nullptr, dst.pSchema);

  taosMemoryFree(src.config.dbFName);
}

TEST(StreamMsgTest, NotifyPersistDeployTargetFromCreateRequest) {
  SCMCreateStreamReq create = {0};
  create.notifyPersist = 1;
  create.notifyDb = taosStrdup("0.stream_notifydb");
  ASSERT_NE(nullptr, create.notifyDb);
  create.notifyDbUid = 11;
  create.notifyStbSuid = 12;
  create.notifyStbSver = 4;
  create.notifyStbColVer = 8;
  create.notifyCtbUid = 13;
  create.notifyVgId = 17;

  SSchema cols[3] = {};
  cols[0].type = TSDB_DATA_TYPE_TIMESTAMP;
  cols[0].bytes = (int32_t)sizeof(int64_t);
  cols[0].colId = PRIMARYKEY_TIMESTAMP_COL_ID;
  tstrncpy(cols[0].name, "ts", TSDB_COL_NAME_LEN);
  cols[1].type = TSDB_DATA_TYPE_VARCHAR;
  cols[1].bytes = 38;
  cols[1].colId = 2;
  cols[1].flags = COL_IS_KEY;
  tstrncpy(cols[1].name, "messageId", TSDB_COL_NAME_LEN);
  cols[2].type = TSDB_DATA_TYPE_BINARY;
  cols[2].bytes = 32770;
  cols[2].colId = 3;
  tstrncpy(cols[2].name, "msg", TSDB_COL_NAME_LEN);

  SStreamNotifyPersistTarget target = {0};
  ASSERT_EQ(TSDB_CODE_SUCCESS,
            streamNotifyPersistTargetBuildDeploy(&create, "stream_notifications_d", cols, 3, &target));
  EXPECT_EQ(1, target.config.enabled);
  ASSERT_NE(nullptr, target.config.dbFName);
  EXPECT_STREQ("0.stream_notifydb", target.config.dbFName);
  EXPECT_NE(create.notifyDb, target.config.dbFName);
  EXPECT_EQ(11, target.dbUid);
  EXPECT_EQ(12, target.stbUid);
  EXPECT_EQ(8, target.schemaVersion);
  EXPECT_EQ(13, target.ctbUid);
  EXPECT_EQ(17, target.vgId);
  EXPECT_STREQ("stream_notifications_d", target.ctbName);
  ASSERT_NE(nullptr, target.pSchema);
  EXPECT_EQ(3, target.pSchema->nCols);
  EXPECT_EQ(8, target.pSchema->version);
  EXPECT_NE(cols, target.pSchema->pSchema);
  EXPECT_EQ(COL_IS_KEY, target.pSchema->pSchema[1].flags);
  EXPECT_EQ(TSDB_CODE_SUCCESS, streamNotifyPersistTargetValidate(&target, true));
  streamNotifyPersistTargetClear(&target);
  create.notifyStbColVer = 0;
  ASSERT_EQ(TSDB_CODE_SUCCESS,
            streamNotifyPersistTargetBuildDeploy(&create, "stream_notifications_d", cols, 3, &target));
  EXPECT_EQ(4, target.schemaVersion);
  streamNotifyPersistTargetClear(&target);

  // the feature being off builds no sink at all
  SCMCreateStreamReq                off = {0};
  SStreamNotifyPersistTarget        none = {0};
  EXPECT_EQ(TSDB_CODE_SUCCESS, streamNotifyPersistTargetBuildDeploy(&off, "stream_notifications_d", cols, 3, &none));
  EXPECT_EQ(nullptr, none.config.dbFName);
  EXPECT_EQ(nullptr, none.pSchema);
  EXPECT_EQ(0, none.stbUid);

  // enabled without the identity mnode assigns can never persist, so it must be refused
  SCMCreateStreamReq         missing = {0};
  missing.notifyPersist = 1;
  missing.notifyDb = taosStrdup("0.stream_notifydb");
  ASSERT_NE(nullptr, missing.notifyDb);
  SStreamNotifyPersistTarget broken = {0};
  EXPECT_EQ(TSDB_CODE_INVALID_PARA,
            streamNotifyPersistTargetBuildDeploy(&missing, "stream_notifications_d", cols, 3, &broken));
  EXPECT_EQ(nullptr, broken.config.dbFName);
  EXPECT_EQ(nullptr, broken.pSchema);
  EXPECT_EQ(TSDB_CODE_INVALID_PARA, streamNotifyPersistTargetBuildDeploy(&create, nullptr, cols, 3, &broken));
  EXPECT_EQ(TSDB_CODE_INVALID_PARA,
            streamNotifyPersistTargetBuildDeploy(&create, "stream_notifications_d", nullptr, 3, &broken));
  EXPECT_EQ(TSDB_CODE_INVALID_PARA, streamNotifyPersistTargetBuildDeploy(&create, "stream_notifications_d", cols, 0,
                                                                        &broken));
  // an identity without a vgroup cannot be routed, so it is refused like any other half identity
  create.notifyVgId = 0;
  EXPECT_EQ(TSDB_CODE_INVALID_PARA,
            streamNotifyPersistTargetBuildDeploy(&create, "stream_notifications_d", cols, 3, &broken));
  create.notifyVgId = 17;

  taosMemoryFree(missing.notifyDb);
  taosMemoryFree(create.notifyDb);
}
TEST(StreamMsgTest, CreateRequestRejectsExplicitInvalidCharset) {
  SCMCreateStreamReq src = {0};
  src.triggerType = WINDOW_TYPE_INTERVAL;
  tstrncpy(src.charset, "invalid-charset", sizeof(src.charset));
  char *json = nullptr;
  int32_t length = 0;
  ASSERT_EQ(TSDB_CODE_SUCCESS, scmCreateStreamReqToJson(&src, false, &json, &length));
  std::unique_ptr<char, TaosMemoryCleanup> jsonGuard(json);
  std::unique_ptr<SJson, decltype(&tjsonDelete)> root(tjsonParse(json), tjsonDelete);
  ASSERT_NE(nullptr, root.get());
  SCMCreateStreamReq dst = {0};
  std::unique_ptr<SCMCreateStreamReq, CreateStreamReqCleanup> dstGuard(&dst);
  EXPECT_EQ(TSDB_CODE_CHARSET_CONVERT_ERROR, jsonToSCMCreateStreamReq(root.get(), &dst));
  tjsonDeleteItemFromObject(root.get(), "Charset");
  dst = {};
  EXPECT_EQ(TSDB_CODE_SUCCESS, jsonToSCMCreateStreamReq(root.get(), &dst));
  EXPECT_STREQ("", dst.charset);
}

TEST(StreamMsgTest, PrecreateBatchPreservesReaderValuesAndCreateOnlyShape) {
  SSTriggerCalcRequest src = {};
  src.streamId = 1;
  src.runnerTaskId = 2;
  src.sessionId = 3;
  src.triggerType = STREAM_TRIGGER_EVENT;
  src.gid = 4;
  src.createTable = 1;
  src.params = taosArrayInit_s(sizeof(SSTriggerCalcParam), 1);
  int32_t legacy = tSerializeSTriggerCalcRequest(nullptr, 0, &src);
  ASSERT_GT(legacy, 0);
  src.createGroups = taosArrayInit_s(sizeof(SStreamCreateGroup), 2);
  auto* groups = static_cast<SStreamCreateGroup*>(taosArrayGet(src.createGroups, 0));
  groups[0].gid = 4;
  groups[1].gid = 5;
  groups[1].rollupTbCount = 9;
  groups[1].groupColVals = taosArrayInit_s(sizeof(SStreamGroupValue), 2);
  auto* values = static_cast<SStreamGroupValue*>(taosArrayGet(groups[1].groupColVals, 0));
  values[0].isNull = true;
  values[1].isTbname = true;
  values[1].uid = 7;
  values[1].vgId = 11;
  values[1].data.type = TSDB_DATA_TYPE_VARCHAR;
  values[1].data.pData = reinterpret_cast<uint8_t*>(taosStrdup("source"));
  values[1].data.nData = 6;
  int32_t len = tSerializeSTriggerCalcRequest(nullptr, 0, &src);
  ASSERT_GT(len, legacy);
  std::vector<uint8_t> bytes(len);
  ASSERT_EQ(tSerializeSTriggerCalcRequest(bytes.data(), len, &src), len);
  SSTriggerCalcRequest decoded = {};
  ASSERT_EQ(tDeserializeSTriggerCalcRequest(bytes.data(), len, &decoded), TSDB_CODE_SUCCESS);
  EXPECT_EQ(taosArrayGetSize(decoded.params), 1U);
  ASSERT_EQ(taosArrayGetSize(decoded.createGroups), 2U);
  const auto* second = static_cast<SStreamCreateGroup*>(taosArrayGet(decoded.createGroups, 1));
  EXPECT_EQ(second->gid, 5);
  EXPECT_EQ(second->rollupTbCount, 9);
  ASSERT_EQ(taosArrayGetSize(second->groupColVals), 2U);
  const auto* copied = static_cast<SStreamGroupValue*>(taosArrayGet(second->groupColVals, 0));
  EXPECT_TRUE(copied[0].isNull);
  EXPECT_TRUE(copied[1].isTbname);
  EXPECT_EQ(copied[1].uid, 7);
  EXPECT_EQ(copied[1].vgId, 11);
  EXPECT_EQ(copied[1].data.nData, 6);
  EXPECT_EQ(memcmp(copied[1].data.pData, "source", 6), 0);
  tDestroySTriggerCalcRequest(&decoded);
  src.createTable = 0;
  EXPECT_LT(tSerializeSTriggerCalcRequest(nullptr, 0, &src), 0);
  src.createTable = 1;
  groups[1].uid = 42;
  EXPECT_LT(tSerializeSTriggerCalcRequest(nullptr, 0, &src), 0);
  tDestroySTriggerCalcRequest(&src);
}

TEST(StreamMsgTest, PrecreateRepliesRejectEmptyOversizedAndTruncatedBatches) {
  SArray* groups = taosArrayInit_s(sizeof(SStreamCreateGroup), STREAM_CREATE_TABLE_BATCH_SIZE + 1);
  ASSERT_NE(groups, nullptr);
  EXPECT_LT(tSerializeStreamCreateGroups(nullptr, 0, groups, -1), 0);
  taosArrayPop(groups);
  int32_t len = tSerializeStreamCreateGroups(nullptr, 0, groups, -1);
  ASSERT_GT(len, 0);
  std::vector<uint8_t> bytes(len + 1);
  ASSERT_EQ(tSerializeStreamCreateGroups(bytes.data(), len, groups, -1), len);
  SArray* decoded = nullptr;
  EXPECT_NE(tDeserializeStreamCreateGroups(bytes.data(), len - 1, &decoded), TSDB_CODE_SUCCESS);
  EXPECT_EQ(decoded, nullptr);
  EXPECT_NE(tDeserializeStreamCreateGroups(bytes.data(), len + 1, &decoded), TSDB_CODE_SUCCESS);
  EXPECT_EQ(decoded, nullptr);
  taosArrayClear(groups);
  EXPECT_LT(tSerializeStreamCreateGroups(nullptr, 0, groups, -1), 0);
  taosArrayDestroy(groups);
}

TEST(StreamMsgTest, TriggerCalcRequestCarriesVtableRetryProgress) {
  SArray* params = taosArrayInit(0, sizeof(SSTriggerCalcParam));
  ASSERT_NE(params, nullptr);
  for (int32_t i = 0; i < 2; ++i) {
    SSTriggerCalcParam param = {};
    param.wstart = i * 1000;
    param.wend = (i + 1) * 1000;
    param.notifyType = 1;
    ASSERT_NE(taosArrayPush(params, &param), nullptr);
  }

  SSTriggerCalcRequest src = {};
  src.streamId = 1;
  src.runnerTaskId = 2;
  src.sessionId = 3;
  src.triggerType = STREAM_TRIGGER_SLIDING;
  src.gid = 4;
  src.params = params;

  const int32_t initialLen = tSerializeSTriggerCalcRequest(nullptr, 0, &src);
  ASSERT_GT(initialLen, 0);
  src.vtableCompletedWins = 1;
  const int32_t progressLen = tSerializeSTriggerCalcRequest(nullptr, 0, &src);
  ASSERT_GT(progressLen, initialLen);

  std::vector<uint8_t> bytes(progressLen);
  ASSERT_EQ(progressLen, tSerializeSTriggerCalcRequest(bytes.data(), progressLen, &src));
  SSTriggerCalcRequest decoded = {};
  ASSERT_EQ(TSDB_CODE_SUCCESS, tDeserializeSTriggerCalcRequest(bytes.data(), progressLen, &decoded));
  EXPECT_EQ(1, decoded.vtableCompletedWins);

  src.vtableCompletedWins = 3;
  EXPECT_LT(tSerializeSTriggerCalcRequest(nullptr, 0, &src), 0);
  src.vtableCompletedWins = -1;
  EXPECT_LT(tSerializeSTriggerCalcRequest(nullptr, 0, &src), 0);

  tDestroySTriggerCalcRequest(&decoded);
  tDestroySTriggerCalcRequest(&src);
}

TEST(StreamMsgTest, TriggerCalcResponseCarriesVtableRetryProgress) {
  SSTriggerCalcResponse empty = {};
  EXPECT_EQ(0, tSerializeSTriggerCalcResponse(nullptr, 0, &empty));
  SSTriggerCalcResponse decoded = {};
  decoded.vtableCompletedWins = 9;
  EXPECT_EQ(TSDB_CODE_SUCCESS, tDeserializeSTriggerCalcResponse(nullptr, 0, &decoded));
  EXPECT_EQ(0, decoded.vtableCompletedWins);

  SSTriggerCalcResponse src = {};
  src.vtableCompletedWins = 7;
  const int32_t         len = tSerializeSTriggerCalcResponse(nullptr, 0, &src);
  ASSERT_GT(len, 0);
  std::vector<uint8_t> bytes(len);
  ASSERT_EQ(len, tSerializeSTriggerCalcResponse(bytes.data(), len, &src));
  ASSERT_EQ(TSDB_CODE_SUCCESS, tDeserializeSTriggerCalcResponse(bytes.data(), len, &decoded));
  EXPECT_EQ(7, decoded.vtableCompletedWins);

  EXPECT_NE(TSDB_CODE_SUCCESS, tDeserializeSTriggerCalcResponse(bytes.data(), len - 1, &decoded));
  EXPECT_EQ(0, decoded.vtableCompletedWins);
  src.vtableCompletedWins = -1;
  EXPECT_EQ(TSDB_CODE_INVALID_PARA, tSerializeSTriggerCalcResponse(nullptr, 0, &src));
  src.vtableCompletedWins = STREAM_CALC_REQ_MAX_WIN_NUM + 1;
  EXPECT_EQ(TSDB_CODE_INVALID_PARA, tSerializeSTriggerCalcResponse(nullptr, 0, &src));
}

TEST(StreamMsgTest, TriggerCalcRequestCountWindowDefinitionIsOptional) {
  SSTriggerCalcRequest src = {};
  src.streamId = 1;
  src.runnerTaskId = 2;
  src.sessionId = 3;
  src.triggerType = STREAM_TRIGGER_COUNT;
  src.gid = 4;
  src.params = taosArrayInit(2, sizeof(SSTriggerCalcParam));
  ASSERT_NE(src.params, nullptr);
  for (int32_t i = 0; i < 2; ++i) {
    SSTriggerCalcParam param = {};
    param.wstart = i;
    param.wend = i;
    ASSERT_NE(taosArrayPush(src.params, &param), nullptr);
  }

  const int32_t legacyLen = tSerializeSTriggerCalcRequest(nullptr, 0, &src);
  ASSERT_GT(legacyLen, 0);
  src.countWindowSize = 1;
  const int32_t len = tSerializeSTriggerCalcRequest(nullptr, 0, &src);
  ASSERT_GT(len, legacyLen);
  std::vector<uint8_t> bytes(len);
  ASSERT_EQ(len, tSerializeSTriggerCalcRequest(bytes.data(), len, &src));
  SSTriggerCalcRequest decoded = {};
  ASSERT_EQ(TSDB_CODE_SUCCESS, tDeserializeSTriggerCalcRequest(bytes.data(), len, &decoded));
  EXPECT_EQ(decoded.countWindowSize, 1);
  tDestroySTriggerCalcRequest(&decoded);

  src.countWindowSize = 0;
  ASSERT_EQ(legacyLen, tSerializeSTriggerCalcRequest(nullptr, 0, &src));
  bytes.resize(legacyLen);
  ASSERT_EQ(legacyLen, tSerializeSTriggerCalcRequest(bytes.data(), legacyLen, &src));
  decoded.countWindowSize = 9;
  ASSERT_EQ(TSDB_CODE_SUCCESS, tDeserializeSTriggerCalcRequest(bytes.data(), legacyLen, &decoded));
  EXPECT_EQ(decoded.countWindowSize, 0);

  tDestroySTriggerCalcRequest(&decoded);
  tDestroySTriggerCalcRequest(&src);
}
