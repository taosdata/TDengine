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

/*
 * Unit tests for the taosk cluster key helpers: fingerprint, confirmed marker, key file backup,
 * the key sync request/response protocol and the confirmed-only key source rule.
 */

#include <gtest/gtest.h>

#include <cstdio>
#include <cstring>
#include <string>
#include <vector>

#include "tencrypt.h"
#include "tglobal.h"
#include "tmsg.h"

namespace {

static void writeFile(const char *path, const char *content) {
  TdFilePtr f = taosOpenFile(path, TD_FILE_WRITE | TD_FILE_CREATE | TD_FILE_TRUNC);
  ASSERT_NE(f, nullptr);
  taosWriteFile(f, content, (int64_t)strlen(content));
  taosCloseFile(&f);
}

class KeySyncTest : public ::testing::Test {
 protected:
  void SetUp() override {
    snprintf(dir_, sizeof(dir_), "/tmp/keySyncTest_%d", (int)getpid());
    char cfg[PATH_MAX];
    snprintf(cfg, sizeof(cfg), "%s/dnode/config", dir_);
    taosMulMkDir(cfg);
    savedDataDir_ = tsDataDir;
    tstrncpy(tsDataDir, dir_, PATH_MAX);
    savedStatus_ = tsEncryptKeysStatus;
    savedVersion_ = tsEncryptKeyVersion;
    savedKeep_ = tsKeySyncBackupKeep;
    setKeys("svr", "db", "cfg", "meta", "data", 1);
  }
  void TearDown() override {
    taosRemoveDir(dir_);
    tstrncpy(tsDataDir, savedDataDir_.c_str(), PATH_MAX);
    tsEncryptKeysStatus = savedStatus_;
    tsEncryptKeyVersion = savedVersion_;
    tsKeySyncBackupKeep = savedKeep_;
  }
  void setKeys(const char *svr, const char *db, const char *cfg, const char *meta, const char *data, int32_t ver) {
    tstrncpy(tsSvrKey, svr, sizeof(tsSvrKey));
    tstrncpy(tsDbKey, db, sizeof(tsDbKey));
    tstrncpy(tsCfgKey, cfg, sizeof(tsCfgKey));
    tstrncpy(tsMetaKey, meta, sizeof(tsMetaKey));
    tstrncpy(tsDataKey, data, sizeof(tsDataKey));
    tsEncryptAlgorithmType = 1;
    tsEncryptKeyVersion = ver;
    tsEncryptKeysStatus = TSDB_ENCRYPT_KEY_STAT_LOADED;
  }
  char        dir_[PATH_MAX];
  std::string savedDataDir_;
  int32_t     savedStatus_, savedVersion_, savedKeep_;
};

TEST_F(KeySyncTest, fingerprintIsStableAndSensitiveToEveryField) {
  char base[KEY_FINGERPRINT_HEX_LEN + 1], again[KEY_FINGERPRINT_HEX_LEN + 1];
  taosCalcKeyFingerprint(base);
  taosCalcKeyFingerprint(again);
  EXPECT_EQ(strlen(base), (size_t)KEY_FINGERPRINT_HEX_LEN);
  EXPECT_STREQ(base, again);

  const char *k[5] = {"svr", "db", "cfg", "meta", "data"};
  for (int i = 0; i < 5; ++i) {
    const char *v[5] = {k[0], k[1], k[2], k[3], k[4]};
    v[i] = "changed";
    char fp[KEY_FINGERPRINT_HEX_LEN + 1];
    taosCalcKeyFingerprintEx(v[0], v[1], v[2], v[3], v[4], 1, 1, fp);
    EXPECT_STRNE(base, fp) << "field " << i;
  }
  char fp[KEY_FINGERPRINT_HEX_LEN + 1];
  taosCalcKeyFingerprintEx("svr", "db", "cfg", "meta", "data", 2, 1, fp);
  EXPECT_STRNE(base, fp);  // algorithm
  taosCalcKeyFingerprintEx("svr", "db", "cfg", "meta", "data", 1, 2, fp);
  EXPECT_STRNE(base, fp);  // keyVersion
  // length prefixes: moving a byte between adjacent keys must change the digest
  char a[KEY_FINGERPRINT_HEX_LEN + 1], b[KEY_FINGERPRINT_HEX_LEN + 1];
  taosCalcKeyFingerprintEx("ab", "c", "", "", "", 1, 1, a);
  taosCalcKeyFingerprintEx("a", "bc", "", "", "", 1, 1, b);
  EXPECT_STRNE(a, b);
}

// the problem this feature fixes: same keyVersion, different key material
TEST_F(KeySyncTest, sameVersionDifferentKeysHaveDifferentFingerprints) {
  char n1[KEY_FINGERPRINT_HEX_LEN + 1], n2[KEY_FINGERPRINT_HEX_LEN + 1];
  taosCalcKeyFingerprintEx("A1", "B1", "C1", "D1", "E1", 1, 1, n1);
  taosCalcKeyFingerprintEx("A2", "B2", "C2", "D2", "E2", 1, 1, n2);
  EXPECT_STRNE(n1, n2);
}

TEST_F(KeySyncTest, confirmedMarkerRoundTrip) {
  char fp[KEY_FINGERPRINT_HEX_LEN + 1], out[KEY_FINGERPRINT_HEX_LEN + 1] = {0};
  taosCalcKeyFingerprint(fp);
  EXPECT_NE(taosReadKeyConfirmed(out), 0);  // none yet
  ASSERT_EQ(taosWriteKeyConfirmed(fp), 0);
  ASSERT_EQ(taosReadKeyConfirmed(out), 0);
  EXPECT_STREQ(fp, out);

  setKeys("svr", "db", "cfg", "meta", "other", 1);
  ASSERT_EQ(taosEnsureKeyConfirmed(), 0);  // stale marker is refreshed
  taosCalcKeyFingerprint(fp);
  ASSERT_EQ(taosReadKeyConfirmed(out), 0);
  EXPECT_STREQ(fp, out);
}

TEST_F(KeySyncTest, corruptMarkerIsRejected) {
  char path[PATH_MAX], out[KEY_FINGERPRINT_HEX_LEN + 1];
  snprintf(path, sizeof(path), "%s/dnode/config/keysync.confirmed", dir_);
  writeFile(path, "not-a-fingerprint\n");
  EXPECT_NE(taosReadKeyConfirmed(out), 0);
}

TEST_F(KeySyncTest, keySourceMustBeConfirmed) {
  SKeySyncReq req = {};
  SKeySyncRsp rsp = {};
  // keys loaded but never confirmed: must not act as a source
  EXPECT_EQ(taosBuildKeySyncRsp(&req, &rsp), TSDB_CODE_DNODE_KEY_NOT_CONFIRMED);

  char fp[KEY_FINGERPRINT_HEX_LEN + 1];
  taosCalcKeyFingerprint(fp);
  ASSERT_EQ(taosWriteKeyConfirmed(fp), 0);

  // same fingerprint: nothing to send
  SKeySyncRsp same = {};
  tstrncpy(req.fingerprint, fp, sizeof(req.fingerprint));
  ASSERT_EQ(taosBuildKeySyncRsp(&req, &same), 0);
  EXPECT_EQ(same.needUpdate, 0);
  EXPECT_EQ(same.confirmed, 1);

  // different fingerprint, same keyVersion: keys are sent
  SKeySyncRsp diff = {};
  req.keyVersion = tsEncryptKeyVersion;
  tstrncpy(req.fingerprint, "00", sizeof(req.fingerprint));
  ASSERT_EQ(taosBuildKeySyncRsp(&req, &diff), 0);
  EXPECT_EQ(diff.needUpdate, 1);
  EXPECT_STREQ(diff.dataKey, "data");

  // legacy requester without a fingerprint: keyVersion decides
  SKeySyncReq legacy = {};
  legacy.keyVersion = tsEncryptKeyVersion;
  SKeySyncRsp legacyRsp = {};
  ASSERT_EQ(taosBuildKeySyncRsp(&legacy, &legacyRsp), 0);
  EXPECT_EQ(legacyRsp.needUpdate, 0);

  // a marker that no longer matches the keys disqualifies the node
  setKeys("svr", "db", "cfg", "meta", "tampered", 1);
  SKeySyncRsp bad = {};
  EXPECT_EQ(taosBuildKeySyncRsp(&req, &bad), TSDB_CODE_DNODE_KEY_NOT_CONFIRMED);
}

TEST_F(KeySyncTest, nodeWithoutKeysNeverPushesEmptyKeys) {
  tsEncryptKeysStatus = TSDB_ENCRYPT_KEY_STAT_DISABLED;
  SKeySyncReq req = {};
  tstrncpy(req.fingerprint, "abc", sizeof(req.fingerprint));
  SKeySyncRsp rsp = {};
  ASSERT_EQ(taosBuildKeySyncRsp(&req, &rsp), 0);
  EXPECT_EQ(rsp.needUpdate, 0);
  EXPECT_NE(rsp.encryptionKeyStatus, TSDB_ENCRYPT_KEY_STAT_LOADED);
}

TEST_F(KeySyncTest, protocolRoundTrip) {
  SKeySyncReq req = {};
  req.dnodeId = 3;
  req.keyVersion = 7;
  req.force = 1;
  tstrncpy(req.fingerprint, "deadbeef", sizeof(req.fingerprint));
  int32_t len = tSerializeSKeySyncReq(NULL, 0, &req);
  ASSERT_GT(len, 0);
  std::vector<char> buf(len);
  ASSERT_EQ(tSerializeSKeySyncReq(buf.data(), len, &req), len);
  SKeySyncReq got = {};
  ASSERT_EQ(tDeserializeSKeySyncReq(buf.data(), len, &got), 0);
  EXPECT_EQ(got.dnodeId, 3);
  EXPECT_EQ(got.keyVersion, 7);
  EXPECT_EQ(got.force, 1);
  EXPECT_STREQ(got.fingerprint, "deadbeef");

  SKeySyncRsp rsp = {};
  rsp.keyVersion = 2;
  rsp.needUpdate = 1;
  rsp.encryptionKeyStatus = TSDB_ENCRYPT_KEY_STAT_LOADED;
  rsp.confirmed = 1;
  tstrncpy(rsp.dataKey, "data", sizeof(rsp.dataKey));
  tstrncpy(rsp.fingerprint, "cafe", sizeof(rsp.fingerprint));
  len = tSerializeSKeySyncRsp(NULL, 0, &rsp);
  ASSERT_GT(len, 0);
  std::vector<char> rb(len);
  ASSERT_EQ(tSerializeSKeySyncRsp(rb.data(), len, &rsp), len);
  SKeySyncRsp rgot = {};
  ASSERT_EQ(tDeserializeSKeySyncRsp(rb.data(), len, &rgot), 0);
  EXPECT_EQ(rgot.confirmed, 1);
  EXPECT_STREQ(rgot.fingerprint, "cafe");
  EXPECT_STREQ(rgot.dataKey, "data");
}

// a peer of an older version sends the messages without the new trailing fields
TEST_F(KeySyncTest, legacyWireFormatStillDecodes) {
  char    buf[256];
  SEncoder enc = {};
  tEncoderInit(&enc, (uint8_t *)buf, sizeof(buf));
  ASSERT_EQ(tStartEncode(&enc), 0);
  ASSERT_EQ(tEncodeI32(&enc, 5), 0);
  ASSERT_EQ(tEncodeI32(&enc, 9), 0);
  tEndEncode(&enc);
  int32_t len = enc.pos;
  tEncoderClear(&enc);

  SKeySyncReq req = {};
  ASSERT_EQ(tDeserializeSKeySyncReq(buf, len, &req), 0);
  EXPECT_EQ(req.dnodeId, 5);
  EXPECT_EQ(req.keyVersion, 9);
  EXPECT_EQ(req.force, 0);
  EXPECT_EQ(req.fingerprint[0], '\0');
}

TEST_F(KeySyncTest, backupKeepsOnlyTheNewestSets) {
  char master[PATH_MAX], derived[PATH_MAX];
  snprintf(master, sizeof(master), "%s/dnode/config/master.bin", dir_);
  snprintf(derived, sizeof(derived), "%s/dnode/config/derived.bin", dir_);
  for (const char *p : {master, derived}) {
    writeFile(p, "x");
  }
  // pre-existing old backups
  for (int i = 1; i <= 4; ++i) {
    for (const char *p : {master, derived}) {
      char old[PATH_MAX + 32];
      snprintf(old, sizeof(old), "%s.bak.2020010100000%d", p, i);
      writeFile(old, "o");
    }
  }
  tsKeySyncBackupKeep = 2;
  ASSERT_EQ(taosBackupKeyFiles(), 0);

  int cnt = 0;
  TdDirPtr pDir = taosOpenDir((std::string(dir_) + "/dnode/config").c_str());
  ASSERT_NE(pDir, nullptr);
  bool oldestKept = false;
  while (TdDirEntryPtr e = taosReadDir(pDir)) {
    std::string n = taosGetDirEntryName(e);
    if (n.find("master.bin.bak.") == 0) {
      cnt++;
      if (n.find("20200101000001") != std::string::npos) oldestKept = true;
    }
  }
  taosCloseDir(&pDir);
  EXPECT_EQ(cnt, 2);
  EXPECT_FALSE(oldestKept);
}

}  // namespace
