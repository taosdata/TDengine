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
 * Unit tests for the sdb.json import field-overlay logic in mndDump.c
 * (FS "支持修改手动修改 sdb"), covering the pure per-type mapping helpers
 * without booting a full mnode. The header also declares production offline-split
 * entry points used by dmMain; the test-only helpers are kept separate below.
 */

#include <gtest/gtest.h>

#include "mndDef.h"
#include "mndCq.h"
#include "mndDump.h"
#include "sdb.h"
#include "tbase64.h"
#include "tjson.h"
#include "mnode.h"
#include "tglobal.h"

TEST(mndOfflineSplit, isolatedDirectoryPreflight) {
  const char *path = getenv("TD_OFFLINE_SPLIT_TEST_MNODE");
  if (path == nullptr) GTEST_SKIP();
  struct GlobalStateGuard {
    bool savedSkip = tsSkipKeyCheckMode;
    bool savedDisableStream = tsDisableStream;
    int32_t savedEncryptStatus = tsEncryptKeysStatus;
    ~GlobalStateGuard() {
      tsSkipKeyCheckMode = savedSkip;
      tsDisableStream = savedDisableStream;
      tsEncryptKeysStatus = savedEncryptStatus;
    }
  } guard;
  tsSkipKeyCheckMode = true;
  tsEncryptKeysStatus = TSDB_ENCRYPT_KEY_STAT_NOT_EXIST;
  SMndOfflineSplit *handle = nullptr;
  SMndOfflineSplitPlan plan = {};
  EXPECT_EQ(mndOfflineSplitPrepare(path, INT32_MAX, &handle, &plan), TSDB_CODE_MND_VGROUP_NOT_EXIST);
  EXPECT_NE(mndOfflineSplitPrepare(path, 0, &handle, &plan), 0);
  EXPECT_NE(mndOfflineSplitPrepare(path, -1, &handle, &plan), 0);
  EXPECT_EQ(handle, nullptr);
  ASSERT_EQ(mndOfflineSplitPrepare(path, 2, &handle, &plan), 0);
  mndOfflineSplitClose(handle);
  handle = nullptr;
  ASSERT_EQ(mndOfflineSplitPrepare(path, 2, &handle, &plan), 0);
  mndOfflineSplitClose(handle);
}

TEST(mndOfflineReplay, detectsMissingCommittedWal) {
  EXPECT_EQ(mndValidateOfflineWalBoundary(10, 11, 15, 14), 0);
  EXPECT_NE(mndValidateOfflineWalBoundary(10, 12, 15, 14), 0);
  EXPECT_NE(mndValidateOfflineWalBoundary(10, 11, 13, 14), 0);
  EXPECT_EQ(mndValidateOfflineWalBoundary(10, -1, -1, 10), 0);
  EXPECT_NE(mndValidateOfflineWalBoundary(10, 12, 15, 10), 0);
  EXPECT_NE(mndValidateOfflineWalBoundary(10, -1, -1, 11), 0);
  EXPECT_NE(mndValidateOfflineWalBoundary(10, 0, 10, 11), 0);
}

TEST(mndOfflineReplay, requiresSnapshotToCoverWalVersions) {
  EXPECT_EQ(mndValidateOfflineSnapshotBoundary(10, 10, 10, 10), 0);
  EXPECT_EQ(mndValidateOfflineSnapshotBoundary(10, -1, -1, 10), 0);
  EXPECT_NE(mndValidateOfflineSnapshotBoundary(10, 11, 10, 10), 0);
  EXPECT_NE(mndValidateOfflineSnapshotBoundary(10, 10, 11, 10), 0);
  EXPECT_NE(mndValidateOfflineSnapshotBoundary(10, 10, 10, 11), 0);
}

TEST(mndOfflineSplit, partitionsInclusiveHashRangeWithDistinctIds) {
  SVgObj source = {};
  source.vgId = 3;
  source.replica = 1;
  source.hashBegin = 0;
  source.hashEnd = UINT32_MAX;
  SVgObj left = {}, right = {};
  ASSERT_EQ(mndBuildOfflineSplitVgroups(&source, 10, &left, &right), 0);
  EXPECT_EQ(left.vgId, 10);
  EXPECT_EQ(right.vgId, 11);
  EXPECT_EQ(left.hashBegin, 0U);
  EXPECT_EQ(left.hashEnd, 2147483647U);
  EXPECT_EQ(right.hashBegin, 2147483648U);
  EXPECT_EQ(right.hashEnd, UINT32_MAX);
  source.hashBegin = source.hashEnd;
  EXPECT_NE(mndBuildOfflineSplitVgroups(&source, 10, &left, &right), 0);
  source.hashBegin = 0;
  EXPECT_NE(mndBuildOfflineSplitVgroups(&source, INT32_MAX, &left, &right), 0);
  source.replica = 2;
  EXPECT_NE(mndBuildOfflineSplitVgroups(&source, 10, &left, &right), 0);
}

TEST(mndOfflineSplit, validatesDatabaseVgroupRanges) {
  SDbObj db = {};
  db.uid = 7;
  strcpy(db.name, "1.test");
  db.cfg.numOfVgroups = 2;
  SVgObj groups[2] = {};
  for (auto &group : groups) {
    group.dbUid = db.uid;
    strcpy(group.dbName, db.name);
  }
  groups[0].hashBegin = 0x80000000;
  groups[0].hashEnd = UINT32_MAX;
  groups[1].hashEnd = 0x7fffffff;
  EXPECT_EQ(mndValidateOfflineVgroupRanges(&db, groups, 2), 0);
  EXPECT_EQ(groups[0].hashBegin, 0x80000000U);
  EXPECT_EQ(groups[1].hashBegin, 0U);
  EXPECT_NE(mndValidateOfflineVgroupRanges(&db, groups, 1), 0);
  groups[1].hashEnd--;
  EXPECT_NE(mndValidateOfflineVgroupRanges(&db, groups, 2), 0);
  groups[1].hashEnd += 2;
  EXPECT_NE(mndValidateOfflineVgroupRanges(&db, groups, 2), 0);
  groups[1].hashEnd--;
  groups[0].dbUid++;
  EXPECT_NE(mndValidateOfflineVgroupRanges(&db, groups, 2), 0);
  groups[0].dbUid--;
  groups[0].hashBegin = 0;
  EXPECT_NE(mndValidateOfflineVgroupRanges(&db, groups, 2), 0);
  groups[0].hashBegin = 0x80000000U;
  groups[0].hashEnd = 0xfffffffeU;
  EXPECT_NE(mndValidateOfflineVgroupRanges(&db, groups, 2), 0);
}

TEST(mndOfflineSplit, rejectsInvalidPrepareAndCommit) {
  SMndOfflineSplit *handle = nullptr;
  SMndOfflineSplitPlan plan = {};
  EXPECT_NE(mndOfflineSplitPrepare(nullptr, 1, &handle, &plan), 0);
  EXPECT_NE(mndOfflineSplitPrepare("unused", 0, &handle, &plan), 0);
  EXPECT_NE(mndOfflineSplitCommit(nullptr), 0);
  EXPECT_EQ(handle, nullptr);
  mndOfflineSplitClose(nullptr);
}

static int32_t deleteCqState(SSdb *sdb, void *obj, bool callFunc) {
  (void)sdb;
  (void)callFunc;
  mndCqDestroyState(static_cast<SCqTopicState *>(obj));
  return 0;
}

static SSdbRow *rejectTransDecode(SSdbRaw *raw) {
  (void)raw;
  terrno = TSDB_CODE_INVALID_DATA_FMT;
  return nullptr;
}

// sdbTypeFromName: every named sdb table round-trips through sdbTableName,
// and an unrecognized name maps to SDB_MAX ("unknown" sentinel used by
// mndImportRecord to reject a record).
TEST(mndDumpOverlay, sdbTypeFromName_roundtrip) {
  int32_t matched = 0;
  for (int32_t t = 0; t < SDB_MAX; ++t) {
    const char *name = sdbTableName((ESdbType)t);
    if (name == nullptr || strcmp(name, "undefine") == 0) continue;
    EXPECT_EQ(sdbTypeFromName(name), (ESdbType)t) << "type index " << t << " name " << name;
    matched++;
  }
  EXPECT_GT(matched, 0);

  EXPECT_EQ(sdbTypeFromName("no-such-sdb-type"), SDB_MAX);
  EXPECT_EQ(sdbTypeFromName(""), SDB_MAX);
}

// isOverlayType: locks in the FS 4.4 table-type classification. dnode/vgroup/
// db/cluster/config/compact/arbgroup support scalar overlay; mnode/user are
// rawData-only (privileges and sync-managed role must never be settable via `fields`).
TEST(mndDumpOverlay, isOverlayType_classification) {
  EXPECT_TRUE(isOverlayType(SDB_DNODE));
  EXPECT_TRUE(isOverlayType(SDB_VGROUP));
  EXPECT_TRUE(isOverlayType(SDB_DB));
  EXPECT_TRUE(isOverlayType(SDB_CLUSTER));
  EXPECT_TRUE(isOverlayType(SDB_CFG));
  EXPECT_TRUE(isOverlayType(SDB_COMPACT));
  EXPECT_TRUE(isOverlayType(SDB_ARBGROUP));

  EXPECT_FALSE(isOverlayType(SDB_MNODE));
  EXPECT_FALSE(isOverlayType(SDB_USER));
  EXPECT_FALSE(isOverlayType(SDB_TRANS));
  EXPECT_FALSE(isOverlayType(SDB_STB));
}

TEST(mndDumpOverlay, validatesCqStatePayloadBeforeResetAndPromotesVersion) {
  SSdb sdb{};
  sdb.decodeFps[SDB_CQ_TOPIC_STATE] = (SdbDecodeFp)mndCqStateActionDecode;
  sdb.deleteFps[SDB_CQ_TOPIC_STATE] = deleteCqState;

  SCqTopicState state{};
  ASSERT_EQ(mndCqInitState(&state, 1234, "1.cq_json", 1234), 0);
  SSdbRaw *raw = mndCqStateActionEncode(&state);
  ASSERT_NE(raw, nullptr);
  char *encoded = nullptr;
  ASSERT_EQ(base64_encode(reinterpret_cast<const uint8_t *>(raw->pData), raw->dataLen, &encoded), 0);

  SJson *records = tjsonCreateArray();
  ASSERT_NE(records, nullptr);
  SJson *record = tjsonCreateObject();
  ASSERT_NE(record, nullptr);
  char version[16] = {0};
  snprintf(version, sizeof(version), "%d", raw->sver);
  ASSERT_EQ(tjsonAddStringToObject(record, "type", sdbTableName(SDB_CQ_TOPIC_STATE)), 0);
  ASSERT_EQ(tjsonAddStringToObject(record, "status", "1"), 0);
  ASSERT_EQ(tjsonAddStringToObject(record, "sver", version), 0);
  ASSERT_EQ(tjsonAddStringToObject(record, "rawData", encoded), 0);
  ASSERT_EQ(tjsonAddItemToArray(records, record), 0);
  int32_t minimumVersion = SDB_FILE_VERSION_INITIAL;
  EXPECT_EQ(mndValidateSdbRecords(&sdb, records, &minimumVersion), 0);
  EXPECT_EQ(minimumVersion, SDB_FILE_VERSION_CURRENT);
  tjsonDelete(records);
  taosMemoryFree(encoded);
  sdbFreeRaw(raw);
  mndCqDestroyState(&state);
}

TEST(mndDumpOverlay, rejectsInvalidCqPayloadBeforeResetWithoutChangingState) {
  SSdb sdb{};
  sdb.decodeFps[SDB_CQ_TOPIC_STATE] = (SdbDecodeFp)mndCqStateActionDecode;
  sdb.deleteFps[SDB_CQ_TOPIC_STATE] = deleteCqState;
  sdb.applyIndex = 77;
  sdb.maxId[SDB_CQ_TOPIC_STATE] = 88;
  sdb.tableVer[SDB_BACKUP] = 99;

  SJson *records = tjsonCreateArray();
  ASSERT_NE(records, nullptr);
  SJson *record = tjsonCreateObject();
  ASSERT_NE(record, nullptr);
  ASSERT_EQ(tjsonAddStringToObject(record, "type", sdbTableName(SDB_CQ_TOPIC_STATE)), 0);
  ASSERT_EQ(tjsonAddStringToObject(record, "status", "1"), 0);
  ASSERT_EQ(tjsonAddStringToObject(record, "sver", "1"), 0);
  ASSERT_EQ(tjsonAddStringToObject(record, "rawData", "YWJjZA=="), 0);
  ASSERT_EQ(tjsonAddItemToArray(records, record), 0);

  int32_t minimumVersion = SDB_FILE_VERSION_CURRENT;
  EXPECT_NE(mndValidateSdbRecords(&sdb, records, &minimumVersion), 0);
  EXPECT_EQ(sdb.applyIndex, 77);
  EXPECT_EQ(sdb.maxId[SDB_CQ_TOPIC_STATE], 88);
  EXPECT_EQ(sdb.tableVer[SDB_BACKUP], 99);
  tjsonDelete(records);
}

TEST(mndDumpOverlay, rejectsNonOverlayDecodeFailureBeforeReset) {
  SSdb sdb{};
  sdb.decodeFps[SDB_TRANS] = rejectTransDecode;
  sdb.applyIndex = 101;

  SJson *records = tjsonCreateArray();
  ASSERT_NE(records, nullptr);
  SJson *record = tjsonCreateObject();
  ASSERT_NE(record, nullptr);
  ASSERT_EQ(tjsonAddStringToObject(record, "type", sdbTableName(SDB_TRANS)), 0);
  ASSERT_EQ(tjsonAddStringToObject(record, "status", "1"), 0);
  ASSERT_EQ(tjsonAddStringToObject(record, "sver", "1"), 0);
  ASSERT_EQ(tjsonAddStringToObject(record, "rawData", "YWJjZA=="), 0);
  ASSERT_EQ(tjsonAddItemToArray(records, record), 0);

  int32_t minimumVersion = SDB_FILE_VERSION_CURRENT;
  EXPECT_EQ(mndValidateSdbRecords(&sdb, records, &minimumVersion), TSDB_CODE_INVALID_DATA_FMT);
  EXPECT_EQ(sdb.applyIndex, 101);
  tjsonDelete(records);
}

TEST(mndDumpOverlay, rejectsUnknownRecordTypeBeforeReset) {
  SSdb sdb{};
  SJson *records = tjsonCreateArray();
  ASSERT_NE(records, nullptr);
  SJson *record = tjsonCreateObject();
  ASSERT_NE(record, nullptr);

  ASSERT_EQ(tjsonAddStringToObject(record, "type", "no-such-sdb-type"), 0);
  ASSERT_EQ(tjsonAddStringToObject(record, "status", "1"), 0);
  ASSERT_EQ(tjsonAddStringToObject(record, "sver", "1"), 0);
  ASSERT_EQ(tjsonAddStringToObject(record, "rawData", "YWJjZA=="), 0);
  ASSERT_EQ(tjsonAddItemToArray(records, record), 0);
  int32_t minimumVersion = SDB_FILE_VERSION_CURRENT;
  EXPECT_EQ(mndValidateSdbRecords(&sdb, records, &minimumVersion),
            TSDB_CODE_INVALID_JSON_FORMAT);
  tjsonDelete(records);
}

TEST(mndDumpOverlay, overlayDnode_fqdnAndPort) {
  SDnodeObj obj = {0};
  tstrncpy(obj.fqdn, "old.example.com", sizeof(obj.fqdn));
  obj.port = 6030;

  SJson *f = tjsonCreateObject();
  ASSERT_EQ(tjsonAddStringToObject(f, "fqdn", "new.example.com"), 0);
  ASSERT_EQ(tjsonAddStringToObject(f, "port", "6040"), 0);
  overlayDnode(&obj, f);
  EXPECT_STREQ(obj.fqdn, "new.example.com");
  EXPECT_EQ(obj.port, 6040);
  tjsonDelete(f);

  // Keys absent from `fields` must leave the decoded value untouched.
  SJson *f2 = tjsonCreateObject();
  overlayDnode(&obj, f2);
  EXPECT_STREQ(obj.fqdn, "new.example.com");
  EXPECT_EQ(obj.port, 6040);
  tjsonDelete(f2);
}

TEST(mndDumpOverlay, overlayVgroup_replicaAndDnodeIds) {
  SVgObj obj = {0};
  obj.replica = 1;
  obj.vnodeGid[0].dnodeId = 1;

  SJson *f = tjsonCreateObject();
  ASSERT_EQ(tjsonAddStringToObject(f, "replica", "2"), 0);
  SJson *reps = tjsonAddArrayToObject(f, "replicas");
  SJson *r0 = tjsonCreateObject();
  ASSERT_EQ(tjsonAddStringToObject(r0, "dnodeId", "3"), 0);
  ASSERT_EQ(tjsonAddItemToArray(reps, r0), 0);
  SJson *r1 = tjsonCreateObject();
  ASSERT_EQ(tjsonAddStringToObject(r1, "dnodeId", "4"), 0);
  ASSERT_EQ(tjsonAddItemToArray(reps, r1), 0);

  overlayVgroup(&obj, f);
  EXPECT_EQ(obj.replica, 2);
  EXPECT_EQ(obj.vnodeGid[0].dnodeId, 3);
  EXPECT_EQ(obj.vnodeGid[1].dnodeId, 4);
  tjsonDelete(f);

  // Absent `replicas` key: existing dnode mapping must survive untouched.
  SJson *f2 = tjsonCreateObject();
  overlayVgroup(&obj, f2);
  EXPECT_EQ(obj.vnodeGid[0].dnodeId, 3);
  EXPECT_EQ(obj.vnodeGid[1].dnodeId, 4);
  tjsonDelete(f2);
}

TEST(mndDumpOverlay, overlayCluster_name) {
  SClusterObj obj = {0};
  tstrncpy(obj.name, "old-cluster-id", sizeof(obj.name));

  SJson *f = tjsonCreateObject();
  ASSERT_EQ(tjsonAddStringToObject(f, "name", "new-cluster-id"), 0);
  overlayCluster(&obj, f);
  EXPECT_STREQ(obj.name, "new-cluster-id");
  tjsonDelete(f);
}

TEST(mndDumpOverlay, overlayDb_replicationsBufferWalLevel) {
  SDbObj obj = {0};
  obj.cfg.replications = 1;
  obj.cfg.buffer = 96;
  obj.cfg.walLevel = 1;
  // A field not in the FS's editable list for `db` must never be touched by overlayDb.
  obj.cfg.pages = 256;

  SJson *f = tjsonCreateObject();
  ASSERT_EQ(tjsonAddStringToObject(f, "replications", "3"), 0);
  ASSERT_EQ(tjsonAddStringToObject(f, "buffer", "256"), 0);
  ASSERT_EQ(tjsonAddStringToObject(f, "walLevel", "2"), 0);
  overlayDb(&obj, f);
  EXPECT_EQ(obj.cfg.replications, 3);
  EXPECT_EQ(obj.cfg.buffer, 256);
  EXPECT_EQ(obj.cfg.walLevel, 2);
  EXPECT_EQ(obj.cfg.pages, 256);  // untouched: not in the FS 4.4 db overlay list
  tjsonDelete(f);
}

// overlayConfig: the FS's most subtle rule -- `fields.value` overlay only takes
// effect for numeric dtypes (bool/int32/int64/float/double); a string-like dtype
// must be left decoding straight from rawData, even if `fields.value` is present.
TEST(mndDumpOverlay, overlayConfig_numericDtypesOverlay) {
  {
    SConfigObj obj = {0};
    obj.dtype = CFG_DTYPE_BOOL;
    obj.bval = false;
    SJson *f = tjsonCreateObject();
    ASSERT_EQ(tjsonAddStringToObject(f, "value", "1"), 0);
    overlayConfig(&obj, f);
    EXPECT_EQ(obj.bval, true);
    tjsonDelete(f);
  }
  {
    SConfigObj obj = {0};
    obj.dtype = CFG_DTYPE_INT32;
    obj.i32 = 10;
    SJson *f = tjsonCreateObject();
    ASSERT_EQ(tjsonAddStringToObject(f, "value", "42"), 0);
    overlayConfig(&obj, f);
    EXPECT_EQ(obj.i32, 42);
    tjsonDelete(f);
  }
  {
    SConfigObj obj = {0};
    obj.dtype = CFG_DTYPE_INT64;
    obj.i64 = 10;
    SJson *f = tjsonCreateObject();
    ASSERT_EQ(tjsonAddStringToObject(f, "value", "4200000000"), 0);
    overlayConfig(&obj, f);
    EXPECT_EQ(obj.i64, 4200000000LL);
    tjsonDelete(f);
  }
  {
    SConfigObj obj = {0};
    obj.dtype = CFG_DTYPE_DOUBLE;
    obj.fval = 1.0f;
    SJson *f = tjsonCreateObject();
    ASSERT_EQ(tjsonAddStringToObject(f, "value", "2.5"), 0);
    overlayConfig(&obj, f);
    EXPECT_FLOAT_EQ(obj.fval, 2.5f);
    tjsonDelete(f);
  }
}

TEST(mndDumpOverlay, overlayConfig_stringDtypeNotOverlaid) {
  SConfigObj      obj = {0};
  static char origStr[] = "/var/lib/original";
  obj.dtype = CFG_DTYPE_STRING;
  obj.str = origStr;

  SJson *f = tjsonCreateObject();
  ASSERT_EQ(tjsonAddStringToObject(f, "value", "/tmp/injected-should-not-apply"), 0);
  overlayConfig(&obj, f);
  // Per FS 4.4: string-typed config value overlay is intentionally a no-op;
  // fixing it requires editing rawData directly.
  EXPECT_STREQ(obj.str, "/var/lib/original");
  tjsonDelete(f);
}

TEST(mndDumpOverlay, overlayConfig_missingValueKeyIsNoop) {
  SConfigObj obj = {0};
  obj.dtype = CFG_DTYPE_INT32;
  obj.i32 = 7;

  SJson *f = tjsonCreateObject();
  overlayConfig(&obj, f);
  EXPECT_EQ(obj.i32, 7);
  tjsonDelete(f);
}

TEST(mndDumpOverlay, overlayCompact_compactIdStartTimeDbname) {
  SCompactObj obj = {0};
  obj.compactId = 1;
  obj.startTime = 1000;
  tstrncpy(obj.dbname, "db1", sizeof(obj.dbname));
  obj.compactDetail = nullptr;  // no detail array in this fixture

  SJson *f = tjsonCreateObject();
  ASSERT_EQ(tjsonAddStringToObject(f, "compactId", "2"), 0);
  ASSERT_EQ(tjsonAddStringToObject(f, "startTime", "2000"), 0);
  ASSERT_EQ(tjsonAddStringToObject(f, "dbname", "db2"), 0);
  overlayCompact(&obj, f);
  EXPECT_EQ(obj.compactId, 2);
  EXPECT_EQ(obj.startTime, 2000);
  EXPECT_STREQ(obj.dbname, "db2");
  // overlayCompact must never touch compactDetail: per FS 4.4 the nested
  // array does not participate in scalar overlay and stays as decoded.
  EXPECT_EQ(obj.compactDetail, nullptr);
  tjsonDelete(f);
}

// overlayArbGroup: the persistable arbgroup state fields (dnodeId/token per member,
// isSync, code, dbUid, and the assignedLeader fields) map through `fields`.
// Runtime-only heartbeat state (nextHbSeq/responsedHbSeq/lastHbMs) is intentionally
// excluded: decode resets it and encode never writes it, so it cannot be edited
// offline. vgId is the sdb primary key and must NEVER be overlaid (even if present
// in `fields`), so an operator cannot re-key the record by accident. A field absent
// from `fields` keeps its decoded value (idempotent re-import of an unmodified record).
TEST(mndDumpOverlay, overlayArbGroup_allStateFields) {
  SArbGroup obj = {0};
  obj.vgId = 100;
  obj.dbUid = 200;
  obj.members[0].info.dnodeId = 1;
  snprintf(obj.members[0].state.token, TSDB_ARB_TOKEN_SIZE, "old0");
  obj.members[1].info.dnodeId = 2;
  snprintf(obj.members[1].state.token, TSDB_ARB_TOKEN_SIZE, "old1");
  obj.isSync = 0;
  obj.code = 0;
  obj.updateTimeMs = 5000;
  obj.assignedLeader.assignedDnodeId = 1;
  snprintf(obj.assignedLeader.token, TSDB_ARB_TOKEN_SIZE, "leader");
  obj.assignedLeader.assignAcked = 0;
  obj.version = 1;

  SJson *f = tjsonCreateObject();
  ASSERT_EQ(tjsonAddStringToObject(f, "dbUid", "300"), 0);
  ASSERT_EQ(tjsonAddStringToObject(f, "member0.dnodeId", "5"), 0);
  ASSERT_EQ(tjsonAddStringToObject(f, "member0.token", "new0"), 0);
  ASSERT_EQ(tjsonAddStringToObject(f, "member1.dnodeId", "6"), 0);
  ASSERT_EQ(tjsonAddStringToObject(f, "member1.token", "new1"), 0);
  ASSERT_EQ(tjsonAddStringToObject(f, "isSync", "1"), 0);
  ASSERT_EQ(tjsonAddStringToObject(f, "code", "7"), 0);
  ASSERT_EQ(tjsonAddStringToObject(f, "updateTimeMs", "8888"), 0);
  ASSERT_EQ(tjsonAddStringToObject(f, "assignedLeader.assignedDnodeId", "9"), 0);
  ASSERT_EQ(tjsonAddStringToObject(f, "assignedLeader.token", "newleader"), 0);
  ASSERT_EQ(tjsonAddStringToObject(f, "assignedLeader.assignAcked", "1"), 0);
  ASSERT_EQ(tjsonAddStringToObject(f, "version", "42"), 0);
  // vgId is intentionally present in fields to prove it is NOT overlaid.
  ASSERT_EQ(tjsonAddStringToObject(f, "vgId", "777"), 0);

  overlayArbGroup(&obj, f);
  EXPECT_EQ(obj.vgId, 100);  // unchanged: primary key must not be overlaid
  EXPECT_EQ(obj.dbUid, 300);
  EXPECT_EQ(obj.members[0].info.dnodeId, 5);
  EXPECT_EQ(0, strncmp(obj.members[0].state.token, "new0", TSDB_ARB_TOKEN_SIZE));
  EXPECT_EQ(obj.members[1].info.dnodeId, 6);
  EXPECT_STREQ(obj.members[1].state.token, "new1");
  EXPECT_EQ(obj.isSync, 1);
  EXPECT_EQ(obj.code, 7);
  EXPECT_EQ(obj.updateTimeMs, 8888);
  EXPECT_EQ(obj.assignedLeader.assignedDnodeId, 9);
  EXPECT_EQ(0, strncmp(obj.assignedLeader.token, "newleader", TSDB_ARB_TOKEN_SIZE));
  EXPECT_EQ(obj.assignedLeader.assignAcked, 1);
  EXPECT_EQ(obj.version, 42);
  tjsonDelete(f);

  // Absent keys must leave decoded values untouched (idempotent re-import).
  SJson *f2 = tjsonCreateObject();
  overlayArbGroup(&obj, f2);
  EXPECT_EQ(obj.dbUid, 300);
  EXPECT_EQ(obj.members[0].info.dnodeId, 5);
  EXPECT_EQ(0, strncmp(obj.members[0].state.token, "new0", TSDB_ARB_TOKEN_SIZE));
  EXPECT_EQ(obj.isSync, 1);
  EXPECT_EQ(obj.version, 42);
  tjsonDelete(f2);
}
