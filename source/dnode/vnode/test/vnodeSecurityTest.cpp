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

// Input-validation tests for wire-supplied data handled by the vnode:
// alter-replica counts, sync config node arrays and blob submit descriptors.

#include <cstdint>
#include <cstring>
#include <fstream>
#include <unistd.h>

#include "gtest/gtest.h"

#include "os.h"

extern "C" {
#include "monitor.h"
#include "taoserror.h"
#include "tdef.h"
#include "tjson.h"
#include "tmsg.h"
#include "vnd.h"
#include "vnodeInt.h"
}

SDmNotifyHandle dmNotifyHdl = {};

extern "C" int32_t vnodeRenameVgroupId(const char*, const char*, int32_t, int32_t, int32_t, STfs*);

TEST(VnodeRenameVgroup, RenamesLegacyDeleteAndCurrentFiles) {
  char path[] = "/tmp/vnode-rename-XXXXXX";
  ASSERT_NE(nullptr, mkdtemp(path));
  struct DirectoryGuard {
    const char* path;
    ~DirectoryGuard() { taosRemoveDir(path); }
  } directoryGuard{path};
  std::string root(path);
  ASSERT_EQ(0, mkdir((root + "/vnode").c_str(), 0700));
  ASSERT_EQ(0, mkdir((root + "/vnode/vnode2").c_str(), 0700));
  ASSERT_EQ(0, mkdir((root + "/vnode/vnode2/tsdb").c_str(), 0700));
  { std::ofstream file(root + "/vnode/vnode2/tsdb/v2ver1.del"); file << "deleted"; }
  { std::ofstream file(root + "/vnode/vnode2/tsdb/v2f1ver1.stt"); file << "data"; }
  { std::ofstream file(root + "/vnode/vnode2/tsdb/v2.del"); file << "legacy"; }
  { std::ofstream file(root + "/vnode/vnode2/tsdb/v2foo"); file << "suffix"; }
  { std::ofstream file(root + "/vnode/vnode2/tsdb/v2"); file << "bare"; }
  { std::ofstream file(root + "/vnode/vnode2/tsdb/v20f1ver1.stt"); file << "other"; }
  SDiskCfg disk = {};
  snprintf(disk.dir, sizeof(disk.dir), "%s", path);
  disk.primary = 1;
  STfs* tfs = nullptr;
  ASSERT_EQ(0, tfsOpen(&disk, 1, &tfs));
  struct TfsGuard {
    STfs*& tfs;
    ~TfsGuard() { if (tfs != nullptr) tfsClose(tfs); }
  } tfsGuard{tfs};
  std::string oversizedPath(TSDB_PATH_LEN, 'x');
  EXPECT_EQ(TSDB_CODE_INVALID_PARA, vnodeRenameVgroupId(oversizedPath.c_str(), "vnode/vnode3", 2, 3, 0, tfs));
  EXPECT_TRUE(taosCheckExistFile((root + "/vnode/vnode2/tsdb/v2ver1.del").c_str()));
  EXPECT_EQ(0, vnodeRenameVgroupId("vnode/vnode2", "vnode/vnode3", 2, 3, 0, tfs));
  EXPECT_TRUE(taosCheckExistFile((root + "/vnode/vnode3/tsdb/v3ver1.del").c_str()));
  EXPECT_TRUE(taosCheckExistFile((root + "/vnode/vnode3/tsdb/v3f1ver1.stt").c_str()));
  EXPECT_TRUE(taosCheckExistFile((root + "/vnode/vnode3/tsdb/v3.del").c_str()));
  EXPECT_TRUE(taosCheckExistFile((root + "/vnode/vnode3/tsdb/v3foo").c_str()));
  EXPECT_TRUE(taosCheckExistFile((root + "/vnode/vnode3/tsdb/v3").c_str()));
  EXPECT_TRUE(taosCheckExistFile((root + "/vnode/vnode3/tsdb/v20f1ver1.stt").c_str()));
  tfsClose(tfs);
  tfs = nullptr;
  EXPECT_EQ(0, unlink((root + "/vnode/vnode3/tsdb/v3ver1.del").c_str()));
  EXPECT_EQ(0, unlink((root + "/vnode/vnode3/tsdb/v3f1ver1.stt").c_str()));
  EXPECT_EQ(0, unlink((root + "/vnode/vnode3/tsdb/v3.del").c_str()));
  EXPECT_EQ(0, unlink((root + "/vnode/vnode3/tsdb/v3foo").c_str()));
  EXPECT_EQ(0, unlink((root + "/vnode/vnode3/tsdb/v3").c_str()));
  EXPECT_EQ(0, unlink((root + "/vnode/vnode3/tsdb/v20f1ver1.stt").c_str()));
  EXPECT_EQ(0, rmdir((root + "/vnode/vnode3/tsdb").c_str()));
  EXPECT_EQ(0, rmdir((root + "/vnode/vnode3").c_str()));
  EXPECT_EQ(0, rmdir((root + "/vnode").c_str()));
  EXPECT_EQ(0, rmdir(path));
}

TEST(VnodeRenameVgroup, MultiDiskUsesSameFilenameMatching) {
  char path[] = "/tmp/vnode-rename-multi-XXXXXX";
  ASSERT_NE(nullptr, mkdtemp(path));
  struct DirectoryGuard {
    const char* path;
    ~DirectoryGuard() { taosRemoveDir(path); }
  } directoryGuard{path};
  std::string root(path);
  std::string primary = root + "/primary";
  std::string secondary = root + "/secondary";
  ASSERT_EQ(0, mkdir(primary.c_str(), 0700));
  ASSERT_EQ(0, mkdir(secondary.c_str(), 0700));
  ASSERT_EQ(0, mkdir((primary + "/vnode").c_str(), 0700));
  ASSERT_EQ(0, mkdir((primary + "/vnode/vnode2").c_str(), 0700));
  ASSERT_EQ(0, mkdir((primary + "/vnode/vnode2/tsdb").c_str(), 0700));
  const char* names[] = {"v2ver1.del", "v2f1ver1.stt", "v2.del", "v2foo", "v2", "v20f1ver1.stt"};
  for (const char* name : names) {
    std::ofstream file(primary + "/vnode/vnode2/tsdb/" + name);
    ASSERT_TRUE(file.good());
    file << "data";
  }
  SDiskCfg disks[2] = {};
  snprintf(disks[0].dir, sizeof(disks[0].dir), "%s", primary.c_str());
  disks[0].primary = 1;
  snprintf(disks[1].dir, sizeof(disks[1].dir), "%s", secondary.c_str());
  STfs* tfs = nullptr;
  ASSERT_EQ(0, tfsOpen(disks, 2, &tfs));
  struct TfsGuard {
    STfs* tfs;
    ~TfsGuard() { tfsClose(tfs); }
  } tfsGuard{tfs};
  ASSERT_EQ(0, vnodeRenameVgroupId("vnode/vnode2", "vnode/vnode3", 2, 3, 0, tfs));
  const char* expected[] = {"v3ver1.del", "v3f1ver1.stt", "v3.del", "v3foo", "v3", "v20f1ver1.stt"};
  for (const char* name : expected) {
    EXPECT_TRUE(taosCheckExistFile((primary + "/vnode/vnode3/tsdb/" + name).c_str())) << name;
  }
}

TEST(VnodeOfflineSplitMaterialize, RejectsInvalidArguments) {
  SAlterVnodeHashRangeReq req = {};
  req.srcVgId = 2;
  req.dstVgId = 3;
  req.hashEnd = UINT32_MAX;
  EXPECT_NE(0, vnodeOfflineSplitMaterialize(nullptr, "vnode/vnode3", &req, 0, UINT32_MAX, 0, nullptr));
  EXPECT_NE(0, vnodeOfflineSplitMaterialize("vnode/vnode2", nullptr, &req, 0, UINT32_MAX, 0, nullptr));
  EXPECT_NE(0, vnodeOfflineSplitMaterialize("vnode/vnode2", "vnode/vnode3", nullptr, 0, UINT32_MAX, 0, nullptr));
}


TEST(VnodeOfflineSplitWalFiles, RejectsMissingMetadataAndPendingTransaction) {
  char path[] = "/tmp/vnode-wal-check-XXXXXX";
  ASSERT_NE(nullptr, mkdtemp(path));
  std::string directory(path);
  std::string metadata = directory + "/meta-ver1";
  std::string invalidMetadata = directory + "/meta-ver1invalid";
  std::string pending = directory + "/txn.pending";
  EXPECT_NE(0, vnodeOfflineSplitCheckWalFiles(path));
  { std::ofstream file(invalidMetadata); }
  { std::ofstream file(pending); }
  EXPECT_NE(0, vnodeOfflineSplitCheckWalFiles(path));
  EXPECT_EQ(0, unlink(invalidMetadata.c_str()));
  EXPECT_EQ(0, unlink(pending.c_str()));
  { std::ofstream file(metadata); }
  EXPECT_NE(0, vnodeOfflineSplitCheckWalFiles(path));
  std::ofstream{pending}.put('x');
  EXPECT_NE(0, vnodeOfflineSplitCheckWalFiles(path));
  { std::ofstream file(pending, std::ios::trunc); }
  EXPECT_EQ(0, vnodeOfflineSplitCheckWalFiles(path));
  EXPECT_EQ(0, unlink(pending.c_str()));
  EXPECT_EQ(0, unlink(metadata.c_str()));
  EXPECT_EQ(0, rmdir(path));
}

TEST(VnodeAlterReplicaValidation, OutOfRangeCountsRejectedBeforeAnyUse) {
  // path and tfs are NULL on purpose: validation must fire before either is touched
  SAlterVnodeReplicaReq req = {};
  req.vgId = 2;
  req.replica = 127;
  req.learnerReplica = 0;
  EXPECT_EQ(TSDB_CODE_INVALID_MSG, vnodeAlterReplica(NULL, &req, 0, NULL));

  req.replica = 3;
  req.learnerReplica = 127;
  EXPECT_EQ(TSDB_CODE_INVALID_MSG, vnodeAlterReplica(NULL, &req, 0, NULL));

  req.replica = TSDB_MAX_REPLICA;
  req.learnerReplica = TSDB_MAX_LEARNER_REPLICA + 1;
  EXPECT_EQ(TSDB_CODE_INVALID_MSG, vnodeAlterReplica(NULL, &req, 0, NULL));

  req.replica = 0;
  req.learnerReplica = 0;
  EXPECT_EQ(TSDB_CODE_INVALID_MSG, vnodeAlterReplica(NULL, &req, 0, NULL));

  req.replica = -1;
  EXPECT_EQ(TSDB_CODE_INVALID_MSG, vnodeAlterReplica(NULL, &req, 0, NULL));

  req.replica = 3;
  req.learnerReplica = -5;
  EXPECT_EQ(TSDB_CODE_INVALID_MSG, vnodeAlterReplica(NULL, &req, 0, NULL));

  EXPECT_EQ(TSDB_CODE_INVALID_MSG, vnodeAlterReplica(NULL, NULL, 0, NULL));
}

namespace {

void fillCfg(SVnodeCfg* pCfg, int32_t nNodes) {
  memset(pCfg, 0, sizeof(*pCfg));
  pCfg->vgId = 2;
  tstrncpy(pCfg->dbname, "db", sizeof(pCfg->dbname));
  pCfg->syncCfg.replicaNum = 3;
  pCfg->syncCfg.myIndex = 0;
  pCfg->syncCfg.totalReplicaNum = nNodes;
  for (int32_t i = 0; i < nNodes; ++i) {
    pCfg->syncCfg.nodeInfo[i].nodePort = (uint16_t)(6030 + i);
    pCfg->syncCfg.nodeInfo[i].nodeId = i + 1;
    tstrncpy(pCfg->syncCfg.nodeInfo[i].nodeFqdn, "localhost", sizeof(pCfg->syncCfg.nodeInfo[i].nodeFqdn));
  }
}

}  // namespace

TEST(VnodeDecodeConfigValidation, NodeInfoArrayLargerThanFixedArrayRejected) {
  const int32_t kMax = TSDB_MAX_REPLICA + TSDB_MAX_LEARNER_REPLICA;

  SVnodeCfg cfg;
  fillCfg(&cfg, kMax);

  SJson* pRoot = tjsonCreateObject();
  ASSERT_NE(nullptr, pRoot);
  ASSERT_EQ(0, tjsonAddObject(pRoot, "config", vnodeEncodeConfig, &cfg));

  // a config that fills the array exactly is not rejected by the size check
  {
    SVnodeCfg out;
    memset(&out, 0, sizeof(out));
    EXPECT_NE(TSDB_CODE_INVALID_MSG, tjsonToObject(pRoot, "config", vnodeDecodeConfig, &out));
    EXPECT_EQ(kMax, out.syncCfg.totalReplicaNum);
  }

  // one node more than the fixed array can hold (the 16th entry)
  SJson* pCfgObj = tjsonGetObjectItem(pRoot, "config");
  ASSERT_NE(nullptr, pCfgObj);
  SJson* pNodes = tjsonGetObjectItem(pCfgObj, "syncCfg.nodeInfo");
  ASSERT_NE(nullptr, pNodes);
  SJson* pExtra = tjsonCreateObject();
  ASSERT_NE(nullptr, pExtra);
  ASSERT_EQ(0, tjsonAddItemToArray(pNodes, pExtra));
  ASSERT_EQ(kMax + 1, tjsonGetArraySize(pNodes));

  SVnodeCfg out;
  memset(&out, 0, sizeof(out));
  EXPECT_EQ(TSDB_CODE_INVALID_MSG, tjsonToObject(pRoot, "config", vnodeDecodeConfig, &out));

  tjsonDelete(pRoot);
}

TEST(VnodeDecodeConfigValidation, BadReplicaNumAndMyIndexRejected) {
  SVnodeCfg cfg;
  fillCfg(&cfg, 3);
  cfg.syncCfg.replicaNum = 127;
  SJson* pRoot = tjsonCreateObject();
  ASSERT_NE(nullptr, pRoot);
  ASSERT_EQ(0, tjsonAddObject(pRoot, "config", vnodeEncodeConfig, &cfg));
  SVnodeCfg out;
  memset(&out, 0, sizeof(out));
  EXPECT_EQ(TSDB_CODE_INVALID_MSG, tjsonToObject(pRoot, "config", vnodeDecodeConfig, &out));
  tjsonDelete(pRoot);

  fillCfg(&cfg, 3);
  cfg.syncCfg.myIndex = 100;
  pRoot = tjsonCreateObject();
  ASSERT_NE(nullptr, pRoot);
  ASSERT_EQ(0, tjsonAddObject(pRoot, "config", vnodeEncodeConfig, &cfg));
  memset(&out, 0, sizeof(out));
  EXPECT_EQ(TSDB_CODE_INVALID_MSG, tjsonToObject(pRoot, "config", vnodeDecodeConfig, &out));
  tjsonDelete(pRoot);
}

TEST(VnodeBlobValidation, SequenceSlotMustFitInsideRow) {
  const int64_t seqSize = (int64_t)sizeof(uint64_t);

  EXPECT_EQ(0, vnodeCheckBlobSeqSlot(seqSize, 0));
  EXPECT_EQ(0, vnodeCheckBlobSeqSlot(100, 100 - seqSize));
  EXPECT_EQ(TSDB_CODE_INVALID_MSG, vnodeCheckBlobSeqSlot(100, 100 - seqSize + 1));
  EXPECT_EQ(TSDB_CODE_INVALID_MSG, vnodeCheckBlobSeqSlot(100, 100));
  EXPECT_EQ(TSDB_CODE_INVALID_MSG, vnodeCheckBlobSeqSlot(seqSize - 1, 0));
  EXPECT_EQ(TSDB_CODE_INVALID_MSG, vnodeCheckBlobSeqSlot(0, 0));
  EXPECT_EQ(TSDB_CODE_INVALID_MSG, vnodeCheckBlobSeqSlot(-1, 0));
  EXPECT_EQ(TSDB_CODE_INVALID_MSG, vnodeCheckBlobSeqSlot(100, UINT64_MAX));
}

extern "C" int32_t syncSnapCheckPrepData(const void *data, uint32_t dataLen);

TEST(VnodeRefillMsgBody, GrowsBufferWhenRebuiltBodyIsLarger) {
  const int32_t hdr = (int32_t)sizeof(SMsgHead);
  SRpcMsg       msg = {};
  msg.contLen = hdr + 4;
  msg.pCont = rpcMallocCont(msg.contLen);
  ASSERT_NE(msg.pCont, nullptr);
  SMsgHead *pHead = (SMsgHead *)msg.pCont;
  pHead->vgId = 7;
  pHead->contLen = 99;
  memset(POINTER_SHIFT(msg.pCont, hdr), 0x11, 4);

  uint8_t body[32];
  for (int32_t i = 0; i < (int32_t)sizeof(body); i++) body[i] = (uint8_t)i;
  ASSERT_EQ(0, vnodeRefillMsgBody(&msg, body, sizeof(body)));
  EXPECT_EQ(msg.contLen, hdr + (int32_t)sizeof(body));
  EXPECT_EQ(((SMsgHead *)msg.pCont)->vgId, 7);  // header is carried over
  EXPECT_EQ(0, memcmp(POINTER_SHIFT(msg.pCont, hdr), body, sizeof(body)));
  rpcFreeCont(msg.pCont);
}

TEST(VnodeRefillMsgBody, ShrinksInPlaceWhenRebuiltBodyIsSmaller) {
  const int32_t hdr = (int32_t)sizeof(SMsgHead);
  SRpcMsg       msg = {};
  msg.contLen = hdr + 16;
  msg.pCont = rpcMallocCont(msg.contLen);
  ASSERT_NE(msg.pCont, nullptr);
  void *before = msg.pCont;

  uint8_t body[4] = {1, 2, 3, 4};
  ASSERT_EQ(0, vnodeRefillMsgBody(&msg, body, sizeof(body)));
  EXPECT_EQ(msg.pCont, before);
  EXPECT_EQ(msg.contLen, hdr + (int32_t)sizeof(body));
  EXPECT_EQ(0, memcmp(POINTER_SHIFT(msg.pCont, hdr), body, sizeof(body)));

  ASSERT_EQ(0, vnodeRefillMsgBody(&msg, NULL, 0));  // empty rebuilt body is valid
  EXPECT_EQ(msg.contLen, hdr);
  rpcFreeCont(msg.pCont);
}

TEST(VnodeRefillMsgBody, InvalidArgsRejected) {
  SRpcMsg msg = {};
  uint8_t body[4] = {};
  EXPECT_EQ(TSDB_CODE_INVALID_MSG, vnodeRefillMsgBody(NULL, body, sizeof(body)));
  EXPECT_EQ(TSDB_CODE_INVALID_MSG, vnodeRefillMsgBody(&msg, body, sizeof(body)));  // no content buffer
  msg.contLen = (int32_t)sizeof(SMsgHead) + 4;
  msg.pCont = rpcMallocCont(msg.contLen);
  ASSERT_NE(msg.pCont, nullptr);
  EXPECT_EQ(TSDB_CODE_INVALID_MSG, vnodeRefillMsgBody(&msg, body, -1));
  EXPECT_EQ(TSDB_CODE_INVALID_MSG, vnodeRefillMsgBody(&msg, NULL, 4));
  EXPECT_EQ(TSDB_CODE_INVALID_MSG, vnodeRefillMsgBody(&msg, body, INT32_MAX));
  rpcFreeCont(msg.pCont);
}

TEST(SyncSnapshotPrepData, TlvHeaderMustMatchPayload) {
  // SSyncTLV is {int32 typ; int32 len; char val[]}, build the 8 byte header by hand (flexible array member)
  uint8_t buf[64] = {0};
  struct {
    int32_t typ;
    int32_t len;
  } head = {1, 0};
  static_assert(sizeof(head) == sizeof(SSyncTLV), "SSyncTLV header layout changed");

  EXPECT_EQ(TSDB_CODE_INVALID_DATA_FMT, syncSnapCheckPrepData(NULL, 16));
  EXPECT_EQ(TSDB_CODE_INVALID_DATA_FMT, syncSnapCheckPrepData(buf, 0));
  EXPECT_EQ(TSDB_CODE_INVALID_DATA_FMT, syncSnapCheckPrepData(buf, sizeof(SSyncTLV) - 1));

  head.len = 0;
  memcpy(buf, &head, sizeof(head));
  EXPECT_EQ(0, syncSnapCheckPrepData(buf, sizeof(SSyncTLV)));

  head.len = 16;
  memcpy(buf, &head, sizeof(head));
  EXPECT_EQ(0, syncSnapCheckPrepData(buf, sizeof(SSyncTLV) + 16));
  EXPECT_EQ(TSDB_CODE_INVALID_DATA_FMT, syncSnapCheckPrepData(buf, sizeof(SSyncTLV) + 15));

  head.len = -1;
  memcpy(buf, &head, sizeof(head));
  EXPECT_EQ(TSDB_CODE_INVALID_DATA_FMT, syncSnapCheckPrepData(buf, sizeof(buf)));
  head.len = INT32_MAX;
  memcpy(buf, &head, sizeof(head));
  EXPECT_EQ(TSDB_CODE_INVALID_DATA_FMT, syncSnapCheckPrepData(buf, sizeof(buf)));

  // the payload may sit at an odd address
  head.len = 8;
  memcpy(buf + 1, &head, sizeof(head));
  EXPECT_EQ(0, syncSnapCheckPrepData(buf + 1, sizeof(SSyncTLV) + 8));
}

// Write gate around compact meta_only: the disableWrite check of vnodeProcessWriteMsg and the early exit of the
// snapshot writer while a meta compact holds disableWrite. The SVnode is built by hand: every path checked here
// returns before it touches pMeta, pTsdb or the sync module.
namespace {

class VnodeMetaCompactGateTest : public ::testing::Test {
 protected:
  void SetUp() override {
    pVnode = (SVnode *)taosMemoryCalloc(1, sizeof(SVnode));
    ASSERT_NE(nullptr, pVnode);
    pVnode->config.vgId = 2;
    ASSERT_EQ(0, taosThreadMutexInit(&pVnode->mutex, nullptr));
    ASSERT_EQ(0, taosThreadRwlockInit(&pVnode->metaRWLock, nullptr));
  }

  void TearDown() override {
    (void)taosThreadRwlockDestroy(&pVnode->metaRWLock);
    (void)taosThreadMutexDestroy(&pVnode->mutex);
    taosMemoryFree(pVnode);
  }

  int32_t writing() { return atomic_load_32(&pVnode->writing); }

  SVnode *pVnode = nullptr;
};

}  // namespace

TEST_F(VnodeMetaCompactGateTest, WriteRetriedWhileMetaIsReplaced) {
  pVnode->disableWrite = true;
  pVnode->metaCompacting = true;

  SRpcMsg msg = {};
  SRpcMsg rsp = {};
  // retryable: the caller loops on exactly this code, and nothing is counted as in flight
  EXPECT_EQ(TSDB_CODE_VND_WRITE_DISABLED, vnodeProcessWriteMsg(pVnode, &msg, 1, &rsp));
  EXPECT_EQ(0, writing());
}

// The snapshot writer is opened in the vnode-sync thread: it must refuse at once while a meta compact runs, not wait
// (a wait would stall every other sync message of the vnode). Not closing, so a wait would hang this test.
TEST_F(VnodeMetaCompactGateTest, SnapWriterOpenRefusedAtOnceWhileMetaCompact) {
  pVnode->disableWrite = true;
  pVnode->metaCompacting = true;

  SSnapshotParam param = {};
  SVSnapWriter  *pWriter = (SVSnapWriter *)0x1;
  EXPECT_EQ(TSDB_CODE_VND_WRITE_DISABLED, vnodeSnapWriterOpen(pVnode, &param, &pWriter));
  EXPECT_EQ(nullptr, pWriter);
  EXPECT_TRUE(pVnode->disableWrite);  // belongs to the meta compact, the writer must not clear it
  EXPECT_TRUE(pVnode->metaCompacting);
}
