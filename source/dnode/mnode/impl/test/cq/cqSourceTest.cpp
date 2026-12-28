#include <gtest/gtest.h>

#include <atomic>
#include <cstring>
#include <memory>
#include <thread>

#include "mndExtSource.h"
#include "mndTrans.h"
#include "tcq.h"

namespace {

using RawOwner = std::unique_ptr<SSdbRaw, decltype(&sdbFreeRaw)>;

RawOwner legacySource(const SExtSourceObj &source) {
  RawOwner raw(sdbAllocRaw(SDB_EXT_SOURCE, 1, 10000), sdbFreeRaw);
  int32_t position = 0;
  auto binary = [&](const void *value, int32_t size) {
    EXPECT_EQ(sdbSetRawBinary(raw.get(), position, static_cast<const char *>(value), size), 0);
    position += size;
  };
  binary(source.sourceName, sizeof(source.sourceName));
  EXPECT_EQ(sdbSetRawInt8(raw.get(), position, source.type), 0);
  position += sizeof(source.type);
  binary(source.host, sizeof(source.host));
  EXPECT_EQ(sdbSetRawInt32(raw.get(), position, source.port), 0);
  position += sizeof(source.port);
  binary(source.user, sizeof(source.user));
  binary(source.encryptedPassword, sizeof(source.encryptedPassword));
  binary(source.defaultDatabase, sizeof(source.defaultDatabase));
  binary(source.defaultSchema, sizeof(source.defaultSchema));
  binary(source.options, sizeof(source.options));
  for (int64_t value : {source.createdTime, source.updateTime, source.metaVersion}) {
    EXPECT_EQ(sdbSetRawInt64(raw.get(), position, value), 0);
    position += sizeof(value);
  }
  char reserved[64]{};
  binary(reserved, sizeof(reserved));
  EXPECT_EQ(sdbSetRawDataLen(raw.get(), position), 0);
  return raw;
}

SExtSourceObj sourceFixture() {
  SExtSourceObj source{};
  tstrncpy(source.sourceName, "cq_source", sizeof(source.sourceName));
  tstrncpy(source.host, "snapshot-host", sizeof(source.host));
  tstrncpy(source.options, "{}", sizeof(source.options));
  source.type = EXT_SOURCE_MYSQL;
  source.port = 3306;
  source.metaVersion = 7;
  source.createdTime = 1234;
  source.updateTime = 5678;
  source.sourceInstanceId = 99001;
  return source;
}

}

TEST(CqSourceCodec, WritesVersionTwoForPersistentIdentity) {
  SExtSourceObj source{};
  tstrncpy(source.sourceName, "cq_source", sizeof(source.sourceName));
  source.type = EXT_SOURCE_MYSQL;
  source.metaVersion = 1;
  SSdbRaw *raw = mndExtSourceActionEncode(&source);
  ASSERT_NE(raw, nullptr);
  int8_t version = 0;
  ASSERT_EQ(sdbGetRawSoftVer(raw, &version), 0);
  EXPECT_EQ(version, 2);
  sdbFreeRaw(raw);
}

TEST(CqSourceCodec, NonzeroIdentityAndFullDefinitionSurviveRoundTrip) {
  auto source = sourceFixture();
  RawOwner raw(mndExtSourceActionEncode(&source), sdbFreeRaw);
  ASSERT_NE(raw, nullptr);
  auto *row = mndExtSourceActionDecode(raw.get());
  ASSERT_NE(row, nullptr);
  auto *decoded = static_cast<SExtSourceObj *>(sdbGetRowObj(row));
  EXPECT_EQ(decoded->sourceInstanceId, 99001);
  EXPECT_EQ(decoded->metaVersion, 7);
  EXPECT_EQ(decoded->createdTime, 1234);
  EXPECT_STREQ(decoded->host, "snapshot-host");
  taosMemoryFree(row);
}

TEST(CqSourceCodec, IndependentVersionOneFixtureHasZeroIdentity) {
  auto source = sourceFixture();
  auto raw = legacySource(source);
  auto *row = mndExtSourceActionDecode(raw.get());
  ASSERT_NE(row, nullptr);
  auto *decoded = static_cast<SExtSourceObj *>(sdbGetRowObj(row));
  EXPECT_EQ(decoded->sourceInstanceId, 0);
  EXPECT_EQ(decoded->metaVersion, source.metaVersion);
  EXPECT_STREQ(decoded->host, source.host);
  taosMemoryFree(row);
}

TEST(CqSourceCodec, UpdatePreservesIdentityAndNeverCopiesLiveLatch) {
  auto source = sourceFixture();
  auto update = sourceFixture();
  update.metaVersion = 8;
  tstrncpy(update.host, "updated-host", sizeof(update.host));
  taosRLockLatch(&update.lock);
  ASSERT_EQ(mndExtSourceActionUpdate(nullptr, &source, &update), 0);
  taosRUnLockLatch(&update.lock);
  EXPECT_EQ(source.lock, 0);
  EXPECT_EQ(source.sourceInstanceId, 99001);
  EXPECT_EQ(source.metaVersion, 8);
  EXPECT_STREQ(source.host, "updated-host");
}

TEST(CqSourceCodec, ConcurrentEncodingNeverMixesDefinitionAndIdentity) {
  auto source = sourceFixture();
  source.port = 1;
  source.metaVersion = 1;
  std::thread writer([&] {
    for (int32_t generation = 1; generation <= 2000; ++generation) {
      auto update = sourceFixture();
      update.port = generation;
      update.metaVersion = generation;
      EXPECT_EQ(mndExtSourceActionUpdate(nullptr, &source, &update), 0);
    }
  });
  for (int32_t attempt = 0; attempt < 1000; ++attempt) {
    RawOwner raw(mndExtSourceActionEncode(&source), sdbFreeRaw);
    auto *row = mndExtSourceActionDecode(raw.get());
    EXPECT_NE(row, nullptr);
    if (row != nullptr) {
      auto *decoded = static_cast<SExtSourceObj *>(sdbGetRowObj(row));
      EXPECT_EQ(decoded->sourceInstanceId, 99001);
      EXPECT_EQ(decoded->port, decoded->metaVersion);
      taosMemoryFree(row);
    }
  }
  writer.join();
}

class CqSourceSdb : public testing::Test {
 protected:
  std::unique_ptr<SMnode> mnode;

  void SetUp() override {
    mnode.reset(new SMnode{});
    SSdbOpt options{};
    options.path = TD_TMP_DIR_PATH "cq-source-state";
    options.pMnode = mnode.get();
    mnode->pSdb = sdbInit(&options);
    ASSERT_NE(mnode->pSdb, nullptr);
    ASSERT_EQ(mndInitExtSource(mnode.get()), 0);
    ASSERT_EQ(mndInitTrans(mnode.get()), 0);
  }

  void TearDown() override { sdbCleanup(mnode->pSdb); }

  void write(RawOwner raw, ESdbStatus status = SDB_STATUS_READY) {
    ASSERT_NE(raw, nullptr);
    ASSERT_EQ(sdbSetRawStatus(raw.get(), status), 0);
    ASSERT_EQ(sdbWrite(mnode->pSdb, raw.release()), 0);
  }
};

TEST_F(CqSourceSdb, HeartbeatAndOrdinaryGetPublishLegacyAndPersistentIdentities) {
  auto source = sourceFixture();
  write(legacySource(source));
  SGetExtSourceReq request{};
  tstrncpy(request.source_name, source.sourceName, sizeof(request.source_name));
  SRpcMsg message{};
  message.info.node = mnode.get();
  message.contLen = tSerializeSGetExtSourceReq(nullptr, 0, &request);
  message.pCont = rpcMallocCont(message.contLen);
  ASSERT_EQ(tSerializeSGetExtSourceReq(message.pCont, message.contLen, &request), message.contLen);
  ASSERT_EQ(mndProcessGetExtSourceReqImpl(&message), 0);
  SGetExtSourceRsp result{};
  ASSERT_EQ(tDeserializeSGetExtSourceRsp(message.info.rsp, message.info.rspLen, &result), 0);
  EXPECT_EQ(result.sourceInstanceId, 0);
  rpcFreeCont(message.info.rsp);
  rpcFreeCont(message.pCont);

  auto *stored = mndAcquireExtSource(mnode.get(), source.sourceName);
  ASSERT_NE(stored, nullptr);
  EXPECT_EQ(stored->sourceInstanceId, 0);
  mndReleaseExtSource(mnode.get(), stored);
  for (int64_t identity : {INT64_C(0), INT64_C(99001)}) {
    if (identity != 0) write(RawOwner(mndExtSourceActionEncode(&source), sdbFreeRaw));
    void *buffer = nullptr;
    int32_t length = 0;
    ASSERT_EQ(mndValidateExtSourceInfo(mnode.get(), -1, &buffer, &length), 0);
    SExtSourceHbRsp heartbeat{};
    ASSERT_EQ(tDeserializeSExtSourceHbRsp(buffer, length, &heartbeat), 0);
    ASSERT_EQ(taosArrayGetSize(heartbeat.pSources), 1);
    auto *entry = static_cast<SGetExtSourceRsp *>(taosArrayGet(heartbeat.pSources, 0));
    EXPECT_EQ(entry->sourceInstanceId, identity);
    EXPECT_STREQ(entry->host, "snapshot-host");
    taosMemoryFree(buffer);
    tFreeSExtSourceHbRsp(&heartbeat);
  }
}

TEST_F(CqSourceSdb, GlobalTransactionsConflictInBothDirectionsAgainstDatabaseChanges) {
  for (auto existingConflict : {TRN_CONFLICT_GLOBAL, TRN_CONFLICT_DB}) {
    auto *existing = mndTransCreate(mnode.get(), TRN_POLICY_ROLLBACK, existingConflict, nullptr, "source-test");
    ASSERT_NE(existing, nullptr);
    mndTransSetDbName(existing, "1.cq_db", nullptr);
    write(RawOwner(mndTransEncode(existing), sdbFreeRaw));
    auto incomingConflict = existingConflict == TRN_CONFLICT_GLOBAL ? TRN_CONFLICT_DB : TRN_CONFLICT_GLOBAL;
    auto *incoming = mndTransCreate(mnode.get(), TRN_POLICY_ROLLBACK, incomingConflict, nullptr, "cq-test");
    ASSERT_NE(incoming, nullptr);
    mndTransSetDbName(incoming, "1.other_db", nullptr);
    EXPECT_EQ(mndTransCheckConflict(mnode.get(), incoming), TSDB_CODE_MND_TRANS_CONFLICT);
    mndTransDrop(incoming);
    write(RawOwner(mndTransEncode(existing), sdbFreeRaw), SDB_STATUS_DROPPED);
    mndTransDrop(existing);
  }
}

TEST_F(CqSourceSdb, LogicalDropInvalidatesHeartbeatBeforeLastReferenceIsReleased) {
  auto source = sourceFixture();
  write(RawOwner(mndExtSourceActionEncode(&source), sdbFreeRaw));
  auto *reference = mndAcquireExtSource(mnode.get(), source.sourceName);
  ASSERT_NE(reference, nullptr);
  void *before = nullptr;
  int32_t length = 0;
  ASSERT_EQ(mndValidateExtSourceInfo(mnode.get(), -1, &before, &length), 0);
  SExtSourceHbRsp oldHeartbeat{};
  ASSERT_EQ(tDeserializeSExtSourceHbRsp(before, length, &oldHeartbeat), 0);
  int64_t previousVersion = oldHeartbeat.globalVer;
  taosMemoryFree(before);
  tFreeSExtSourceHbRsp(&oldHeartbeat);

  write(RawOwner(mndExtSourceActionEncode(&source), sdbFreeRaw), SDB_STATUS_DROPPED);
  void *after = nullptr;
  ASSERT_EQ(mndValidateExtSourceInfo(mnode.get(), previousVersion, &after, &length), 0);
  EXPECT_NE(after, nullptr);
  if (after != nullptr) {
    SExtSourceHbRsp newHeartbeat{};
    ASSERT_EQ(tDeserializeSExtSourceHbRsp(after, length, &newHeartbeat), 0);
    EXPECT_GT(newHeartbeat.globalVer, previousVersion);
    EXPECT_EQ(taosArrayGetSize(newHeartbeat.pSources), 0);
    taosMemoryFree(after);
    tFreeSExtSourceHbRsp(&newHeartbeat);
  }
  mndReleaseExtSource(mnode.get(), reference);
}
