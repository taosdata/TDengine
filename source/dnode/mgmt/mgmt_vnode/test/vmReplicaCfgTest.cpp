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
 * Regression tests for vnode management lifecycle and request validation.
 *
 * TD-SEC-2026-034 / GHSA-c6c6-fm4m-fj5w:
 * SCreateVnodeReq.replica (an int8 read straight off the wire) was used as a loop bound when filling
 * SSyncCfg.nodeInfo[TSDB_MAX_REPLICA + TSDB_MAX_LEARNER_REPLICA], with no upper-bound check, so a
 * replica value above the array capacity overflowed it (a stack array in vmProcessCreateVnodeReq).
 * The same counters/indexes are reused by the mount and alter-replica handlers.
 */

#include <gtest/gtest.h>

#include <atomic>
#include <limits>
#include <thread>
#include <vector>
#include <fstream>
#include <string>
#include <unistd.h>
#include <sys/stat.h>

extern "C" {
#include "tmsg.h"
#include "tjson.h"
#include "tglobal.h"
#include "vmInt.h"
}

namespace {

extern "C" int32_t vmOfflineCopyVnode(const char *source, const char *destination);
extern "C" int32_t vmOfflineSplitVnodeList(const char *vnodeDir, int32_t sourceId, int32_t leftId, int32_t rightId);

struct TempDirectoryGuard {
  const char *path;
  ~TempDirectoryGuard() { taosRemoveDir(path); }
};

TEST(vmOfflineSplit, copiesIndependentFilesAndRejectsExistingDestination) {
#if defined(__APPLE__)
  char directory[] = "/private/tmp/td-vnode-copy-XXXXXX";
#else
  char directory[] = "/tmp/td-vnode-copy-XXXXXX";
#endif
  ASSERT_NE(mkdtemp(directory), nullptr);
  TempDirectoryGuard directoryGuard{directory};
  std::string source = std::string(directory) + "/source";
  std::string destination = std::string(directory) + "/destination";
  ASSERT_EQ(mkdir(source.c_str(), 0700), 0);
  ASSERT_EQ(mkdir((source + "/nested").c_str(), 0700), 0);
  std::ofstream(source + "/nested/data") << "original";
  ASSERT_EQ(vmOfflineCopyVnode(source.c_str(), destination.c_str()), 0);
  std::ofstream(destination + "/nested/data") << "changed";
  std::ifstream original(source + "/nested/data");
  std::string value;
  original >> value;
  EXPECT_EQ(value, "original");
  EXPECT_NE(vmOfflineCopyVnode(source.c_str(), destination.c_str()), 0);
  unlink((source + "/nested/data").c_str());
  unlink((destination + "/nested/data").c_str());
  rmdir((source + "/nested").c_str());
  rmdir((destination + "/nested").c_str());
  rmdir(source.c_str());
  rmdir(destination.c_str());
  rmdir(directory);
}

TEST(vmOfflineSplit, rejectsSymlinkAndExistingEmptyDestination) {
#if defined(__APPLE__)
  char directory[] = "/private/tmp/td-vnode-links-XXXXXX";
#else
  char directory[] = "/tmp/td-vnode-links-XXXXXX";
#endif
  ASSERT_NE(mkdtemp(directory), nullptr);
  TempDirectoryGuard directoryGuard{directory};
  std::string source = std::string(directory) + "/source";
  std::string destination = std::string(directory) + "/destination";
  ASSERT_EQ(mkdir(source.c_str(), 0700), 0);
  ASSERT_EQ(mkdir(destination.c_str(), 0700), 0);
  EXPECT_NE(vmOfflineCopyVnode(source.c_str(), destination.c_str()), 0);
  ASSERT_EQ(rmdir(destination.c_str()), 0);
  ASSERT_EQ(symlink("/etc/passwd", (source + "/link").c_str()), 0);
  EXPECT_NE(vmOfflineCopyVnode(source.c_str(), destination.c_str()), 0);
  EXPECT_FALSE(taosCheckExistFile((destination + "/link").c_str()));
  unlink((source + "/link").c_str());
  EXPECT_FALSE(taosCheckExistFile(destination.c_str()));
  ASSERT_EQ(symlink(source.c_str(), (std::string(directory) + "/alias").c_str()), 0);
  EXPECT_NE(vmOfflineCopyVnode((std::string(directory) + "/alias").c_str(), destination.c_str()), 0);
  unlink((std::string(directory) + "/alias").c_str());
  rmdir(source.c_str());
  rmdir(directory);
}

TEST(vmOfflineSplit, replacesOneManifestEntryAndPreservesOthers) {
  struct EncryptStatusGuard {
    int32_t saved = tsEncryptKeysStatus;
    ~EncryptStatusGuard() { tsEncryptKeysStatus = saved; }
  } guard;
  tsEncryptKeysStatus = TSDB_ENCRYPT_KEY_STAT_NOT_EXIST;
  char directory[] = "/tmp/td-vnode-list-XXXXXX";
  ASSERT_NE(mkdtemp(directory), nullptr);
  TempDirectoryGuard directoryGuard{directory};
  std::string path = std::string(directory) + "/vnodes.json";
  std::ofstream(path) << R"({"vnodes":[{"vgId":2,"dropped":0,"vgVersion":5,"diskPrimary":0,"future":"keep"},{"vgId":9,"dropped":0,"vgVersion":7,"diskPrimary":0}]})";
  EXPECT_NE(vmOfflineSplitVnodeList(directory, 2, 9, 11), 0);
  EXPECT_NE(vmOfflineSplitVnodeList(directory, 2, 10, 9), 0);
  ASSERT_EQ(vmOfflineSplitVnodeList(directory, 2, 10, 11), 0);
  std::ifstream input(path);
  std::string json((std::istreambuf_iterator<char>(input)), std::istreambuf_iterator<char>());
  SJson *root = tjsonParse(json.c_str());
  ASSERT_NE(root, nullptr);
  SJson *vnodes = tjsonGetObjectItem(root, "vnodes");
  ASSERT_EQ(tjsonGetArraySize(vnodes), 3);
  EXPECT_EQ(cJSON_GetObjectItem(static_cast<cJSON *>(tjsonGetArrayItem(vnodes, 0)), "vgId")->valueint, 10);
  EXPECT_STREQ(cJSON_GetObjectItem(static_cast<cJSON *>(tjsonGetArrayItem(vnodes, 0)), "future")->valuestring, "keep");
  EXPECT_EQ(cJSON_GetObjectItem(static_cast<cJSON *>(tjsonGetArrayItem(vnodes, 1)), "vgId")->valueint, 11);
  EXPECT_EQ(cJSON_GetObjectItem(static_cast<cJSON *>(tjsonGetArrayItem(vnodes, 2)), "vgId")->valueint, 9);
  tjsonDelete(root);
  EXPECT_NE(vmOfflineSplitVnodeList(directory, 2, 12, 13), 0);
  unlink(path.c_str());
  rmdir(directory);
}

TEST(vmOfflineSplit, rejectsOversizedManifestWithoutChangingIt) {
  struct EncryptStatusGuard {
    int32_t saved = tsEncryptKeysStatus;
    ~EncryptStatusGuard() { tsEncryptKeysStatus = saved; }
  } guard;
  tsEncryptKeysStatus = TSDB_ENCRYPT_KEY_STAT_NOT_EXIST;
  char directory[] = "/tmp/td-vnode-large-XXXXXX";
  ASSERT_NE(mkdtemp(directory), nullptr);
  TempDirectoryGuard directoryGuard{directory};
  std::string path = std::string(directory) + "/vnodes.json";
  std::string content = "{\"padding\":\"" + std::string(2 * 1024 * 1024, 'x') + "\",\"vnodes\":[{\"vgId\":2}]}";
  { std::ofstream output(path); output << content; }
  EXPECT_EQ(vmOfflineSplitVnodeList(directory, 2, 10, 11), TSDB_CODE_OUT_OF_RANGE);
  std::ifstream input(path);
  std::string actual((std::istreambuf_iterator<char>(input)), std::istreambuf_iterator<char>());
  EXPECT_EQ(actual, content);
  unlink(path.c_str());
  rmdir(directory);
}

constexpr int32_t kNodeInfoCapacity = TSDB_MAX_REPLICA + TSDB_MAX_LEARNER_REPLICA;

// the four counters/indexes as they reach vmIsReplicaCfgValid from a decoded request
struct ReplicaCfg {
  int32_t replica;
  int32_t selfIndex;
  int32_t learnerReplica;
  int32_t learnerSelfIndex;
};

bool IsValid(const ReplicaCfg &cfg) {
  return vmIsReplicaCfgValid(1, cfg.replica, cfg.selfIndex, cfg.learnerReplica, cfg.learnerSelfIndex);
}

// a voter-only config that the mnode would legitimately produce
ReplicaCfg VoterCfg(int32_t replica, int32_t selfIndex) { return ReplicaCfg{replica, selfIndex, 0, -1}; }

}  // namespace

// The bound enforced by the validator is only meaningful while it matches the capacity of the array the
// counters are used to fill. If someone raises TSDB_MAX_REPLICA without growing SSyncCfg.nodeInfo, the
// overflow comes back - fail here instead.
TEST(vmReplicaCfg, nodeInfoCapacityMatchesReplicaLimits) {
  SSyncCfg cfg = {};
  EXPECT_EQ(sizeof(cfg.nodeInfo) / sizeof(cfg.nodeInfo[0]), static_cast<size_t>(kNodeInfoCapacity));
  EXPECT_EQ(sizeof(((SCreateVnodeReq *)nullptr)->replicas) / sizeof(SReplica), static_cast<size_t>(TSDB_MAX_REPLICA));
  EXPECT_EQ(sizeof(((SCreateVnodeReq *)nullptr)->learnerReplicas) / sizeof(SReplica),
            static_cast<size_t>(TSDB_MAX_LEARNER_REPLICA));
}

TEST(vmReplicaCfg, acceptsConfigsProducedByMnode) {
  for (int32_t replica = 1; replica <= TSDB_MAX_REPLICA; ++replica) {
    for (int32_t selfIndex = 0; selfIndex < replica; ++selfIndex) {
      EXPECT_TRUE(IsValid(VoterCfg(replica, selfIndex))) << "replica:" << replica << " selfIndex:" << selfIndex;
    }
  }

  // this dnode is a learner of the vgroup: selfIndex is -1 and learnerSelfIndex points at the learner slot
  for (int32_t learnerReplica = 1; learnerReplica <= TSDB_MAX_LEARNER_REPLICA; ++learnerReplica) {
    for (int32_t learnerSelfIndex = 0; learnerSelfIndex < learnerReplica; ++learnerSelfIndex) {
      EXPECT_TRUE(IsValid(ReplicaCfg{1, -1, learnerReplica, learnerSelfIndex}))
          << "learnerReplica:" << learnerReplica << " learnerSelfIndex:" << learnerSelfIndex;
    }
  }

  // a fully populated vgroup: voters and learners together exactly fill nodeInfo
  EXPECT_TRUE(IsValid(ReplicaCfg{TSDB_MAX_REPLICA, TSDB_MAX_REPLICA - 1, TSDB_MAX_LEARNER_REPLICA, -1}));
  EXPECT_TRUE(IsValid(ReplicaCfg{TSDB_MAX_REPLICA, -1, TSDB_MAX_LEARNER_REPLICA, TSDB_MAX_LEARNER_REPLICA - 1}));
}

// the finding itself: replica above the nodeInfo capacity must be rejected
TEST(vmReplicaCfg, rejectsReplicaAboveArrayCapacity) {
  const int32_t oversized[] = {TSDB_MAX_REPLICA + 1, kNodeInfoCapacity, kNodeInfoCapacity + 1, 100,
                               std::numeric_limits<int8_t>::max()};
  for (int32_t replica : oversized) {
    EXPECT_FALSE(IsValid(VoterCfg(replica, 0))) << "replica:" << replica;
    EXPECT_FALSE(IsValid(ReplicaCfg{replica, -1, 1, 0})) << "replica:" << replica;
  }
}

TEST(vmReplicaCfg, rejectsNonPositiveReplica) {
  EXPECT_FALSE(IsValid(VoterCfg(0, -1)));
  EXPECT_FALSE(IsValid(ReplicaCfg{0, -1, 1, 0}));
  EXPECT_FALSE(IsValid(VoterCfg(-1, 0)));
  EXPECT_FALSE(IsValid(VoterCfg(std::numeric_limits<int8_t>::min(), 0)));
}

// learnerReplica is the bound of the second nodeInfo fill loop, so it needs the same treatment
TEST(vmReplicaCfg, rejectsLearnerReplicaOutOfRange) {
  const int32_t oversized[] = {TSDB_MAX_LEARNER_REPLICA + 1, kNodeInfoCapacity, 100,
                               std::numeric_limits<int8_t>::max()};
  for (int32_t learnerReplica : oversized) {
    EXPECT_FALSE(IsValid(ReplicaCfg{1, 0, learnerReplica, -1})) << "learnerReplica:" << learnerReplica;
  }
  EXPECT_FALSE(IsValid(ReplicaCfg{1, 0, -1, -1}));
  EXPECT_FALSE(IsValid(ReplicaCfg{1, 0, std::numeric_limits<int8_t>::min(), -1}));
}

// selfIndex indexes replicas[] directly
TEST(vmReplicaCfg, rejectsSelfIndexOutOfRange) {
  EXPECT_FALSE(IsValid(VoterCfg(1, 1)));
  EXPECT_FALSE(IsValid(VoterCfg(3, 3)));
  EXPECT_FALSE(IsValid(VoterCfg(TSDB_MAX_REPLICA, TSDB_MAX_REPLICA)));
  EXPECT_FALSE(IsValid(VoterCfg(1, std::numeric_limits<int8_t>::max())));
  EXPECT_FALSE(IsValid(VoterCfg(1, -2)));
  EXPECT_FALSE(IsValid(VoterCfg(1, std::numeric_limits<int8_t>::min())));
}

// learnerSelfIndex indexes learnerReplicas[] directly
TEST(vmReplicaCfg, rejectsLearnerSelfIndexOutOfRange) {
  EXPECT_FALSE(IsValid(ReplicaCfg{1, -1, 1, 1}));
  EXPECT_FALSE(IsValid(ReplicaCfg{1, -1, TSDB_MAX_LEARNER_REPLICA, TSDB_MAX_LEARNER_REPLICA}));
  EXPECT_FALSE(IsValid(ReplicaCfg{1, -1, 1, std::numeric_limits<int8_t>::max()}));
  EXPECT_FALSE(IsValid(ReplicaCfg{1, -1, 1, -2}));
  // no learners at all: learnerSelfIndex must stay unset
  EXPECT_FALSE(IsValid(ReplicaCfg{1, 0, 0, 0}));
}

// with both indexes unset the handlers would fall through to learnerReplicas[-1]
TEST(vmReplicaCfg, rejectsRequestThatRefersToNoLocalReplica) {
  EXPECT_FALSE(IsValid(ReplicaCfg{1, -1, 0, -1}));
  EXPECT_FALSE(IsValid(ReplicaCfg{TSDB_MAX_REPLICA, -1, TSDB_MAX_LEARNER_REPLICA, -1}));
}

// The decoder bounds the counters to the fixed-size arrays and rejects an oversized request; the handler
// check (vmIsReplicaCfgValid) stays as the second line of defense for values that reach it some other way.
TEST(vmReplicaCfg, oversizedReplicaRejectedByCreateVnodeReqDecoder) {
  SCreateVnodeReq req = {};
  req.vgId = 2;
  req.replica = std::numeric_limits<int8_t>::max();
  req.selfIndex = 0;
  req.learnerReplica = std::numeric_limits<int8_t>::max();
  req.learnerSelfIndex = -1;

  int32_t contLen = tSerializeSCreateVnodeReq(NULL, 0, &req);
  ASSERT_GT(contLen, 0);
  void *pCont = taosMemoryCalloc(1, contLen);
  ASSERT_NE(pCont, nullptr);
  ASSERT_GT(tSerializeSCreateVnodeReq(pCont, contLen, &req), 0);

  SCreateVnodeReq decoded = {};
  EXPECT_NE(tDeserializeSCreateVnodeReq(pCont, contLen, &decoded), 0);

  EXPECT_FALSE(vmIsReplicaCfgValid(req.vgId, req.replica, req.selfIndex, req.learnerReplica, req.learnerSelfIndex));

  (void)tFreeSCreateVnodeReq(&decoded);
  taosMemoryFree(pCont);
}

TEST(vmReplicaCfg, oversizedReplicaRejectedByAlterVnodeReplicaReqDecoder) {
  SAlterVnodeReplicaReq req = {};
  req.vgId = 2;
  req.replica = std::numeric_limits<int8_t>::max();
  req.selfIndex = TSDB_MAX_REPLICA;  // past replicas[], but below the forged replica count
  req.learnerReplica = 0;
  req.learnerSelfIndex = -1;

  int32_t contLen = tSerializeSAlterVnodeReplicaReq(NULL, 0, &req);
  ASSERT_GT(contLen, 0);
  void *pCont = taosMemoryCalloc(1, contLen);
  ASSERT_NE(pCont, nullptr);
  ASSERT_GT(tSerializeSAlterVnodeReplicaReq(pCont, contLen, &req), 0);

  SAlterVnodeReplicaReq decoded = {};
  EXPECT_NE(tDeserializeSAlterVnodeReplicaReq(pCont, contLen, &decoded), 0);

  EXPECT_FALSE(vmIsReplicaCfgValid(req.vgId, req.replica, req.selfIndex, req.learnerReplica, req.learnerSelfIndex));

  taosMemoryFree(pCont);
}

// vnodeAlterReplica() fills nodeInfo with the same unchecked counters; it must refuse an oversized request
// before it even reads the on-disk vnode config.
TEST(vmReplicaCfg, vnodeAlterReplicaRejectsOversizedReplica) {
  SAlterVnodeReplicaReq req = {};
  req.vgId = 2;
  req.replica = std::numeric_limits<int8_t>::max();
  req.selfIndex = 0;

  terrno = 0;
  EXPECT_LT(vnodeAlterReplica("vnode/vnode2", &req, 0, NULL), 0);
  EXPECT_EQ(terrno, TSDB_CODE_INVALID_MSG);

  req.replica = 1;
  req.learnerReplica = std::numeric_limits<int8_t>::max();
  terrno = 0;
  EXPECT_LT(vnodeAlterReplica("vnode/vnode2", &req, 0, NULL), 0);
  EXPECT_EQ(terrno, TSDB_CODE_INVALID_MSG);
}

TEST(vmReplicaCfg, validatesPrimaryDiskIdRange) {
  EXPECT_TRUE(vmIsPrimaryDiskIdValid(0, 1));
  EXPECT_TRUE(vmIsPrimaryDiskIdValid(2, 3));
  EXPECT_TRUE(vmIsPrimaryDiskIdValid(TFS_MAX_DISKS_PER_TIER - 1, TFS_MAX_DISKS_PER_TIER));
  EXPECT_FALSE(vmIsPrimaryDiskIdValid(-1, 3));
  EXPECT_FALSE(vmIsPrimaryDiskIdValid(3, 3));
  EXPECT_FALSE(vmIsPrimaryDiskIdValid(TFS_MAX_DISKS_PER_TIER, TFS_MAX_DISKS_PER_TIER));
  EXPECT_FALSE(vmIsPrimaryDiskIdValid(std::numeric_limits<int32_t>::max(), 3));
  EXPECT_FALSE(vmIsPrimaryDiskIdValid(0, 0));
}

class VnodeCreatingState : public testing::Test {
 protected:
  void SetUp() override {
    ASSERT_EQ(taosThreadRwlockInit(&mgmt_.hashLock, nullptr), 0);
    mgmt_.runngingHash =
        taosHashInit(TSDB_MIN_VNODES, taosGetDefaultHashFunction(TSDB_DATA_TYPE_INT), true, HASH_ENTRY_LOCK);
    ASSERT_NE(mgmt_.runngingHash, nullptr);
    mgmt_.creatingHash =
        taosHashInit(TSDB_MIN_VNODES, taosGetDefaultHashFunction(TSDB_DATA_TYPE_INT), true, HASH_ENTRY_LOCK);
    ASSERT_NE(mgmt_.creatingHash, nullptr);
  }

  void TearDown() override {
    freeVnodeHash(mgmt_.creatingHash);
    freeVnodeHash(mgmt_.runngingHash);
    (void)taosThreadRwlockDestroy(&mgmt_.hashLock);
  }

  void addRunningVnode(int32_t vgId, int32_t diskPrimary, bool failed, SVnode *pImpl = nullptr) {
    SVnodeObj *pVnode = static_cast<SVnodeObj *>(taosMemoryCalloc(1, sizeof(SVnodeObj)));
    ASSERT_NE(pVnode, nullptr);
    pVnode->vgId = vgId;
    pVnode->diskPrimary = diskPrimary;
    pVnode->failed = failed;
    pVnode->pImpl = pImpl;
    ASSERT_EQ(taosHashPut(mgmt_.runngingHash, &vgId, sizeof(int32_t), &pVnode, sizeof(SVnodeObj *)), 0);
  }

  SVnodeMgmt mgmt_ = {};

 private:
  static void freeVnodeHash(SHashObj *pHash) {
    if (pHash != nullptr) {
      void *pIter = taosHashIterate(pHash, nullptr);
      while (pIter != nullptr) {
        SVnodeObj **ppVnode = static_cast<SVnodeObj **>(pIter);
        if (ppVnode != nullptr && *ppVnode != nullptr) {
          taosMemoryFree((*ppVnode)->path);
          taosMemoryFree(*ppVnode);
        }
        pIter = taosHashIterate(pHash, pIter);
      }
      taosHashCleanup(pHash);
    }
  }
};

TEST_F(VnodeCreatingState, keepsFirstReservation) {
  ASSERT_EQ(vmReserveVnodeCreation(&mgmt_, 7, 2, false), 0);
  EXPECT_EQ(vmReserveVnodeCreation(&mgmt_, 7, 5, false), TSDB_CODE_VND_ALREADY_EXIST);

  int32_t    vgId = 7;
  SVnodeObj *pCreating = nullptr;
  ASSERT_EQ(taosHashGetDup(mgmt_.creatingHash, &vgId, sizeof(int32_t), &pCreating), 0);
  ASSERT_NE(pCreating, nullptr);
  EXPECT_EQ(pCreating->diskPrimary, 2);
}

TEST_F(VnodeCreatingState, releasesReservationAfterOwnedCreationFinishes) {
  ASSERT_EQ(vmReserveVnodeCreation(&mgmt_, 9, 3, false), 0);
  vmCleanPrimaryDisk(&mgmt_, 9);
  EXPECT_EQ(taosHashGetSize(mgmt_.creatingHash), 0);

  EXPECT_EQ(vmReserveVnodeCreation(&mgmt_, 9, 4, false), 0);
  int32_t    vgId = 9;
  SVnodeObj *pCreating = nullptr;
  ASSERT_EQ(taosHashGetDup(mgmt_.creatingHash, &vgId, sizeof(int32_t), &pCreating), 0);
  ASSERT_NE(pCreating, nullptr);
  EXPECT_EQ(pCreating->diskPrimary, 4);
}

TEST_F(VnodeCreatingState, allowsOnlyOneConcurrentReservationPerVgId) {
  constexpr int32_t        kThreadCount = 16;
  std::atomic<int32_t>     ready(0);
  std::atomic<bool>        start(false);
  std::atomic<int32_t>     succeeded(0);
  std::atomic<int32_t>     alreadyExists(0);
  std::vector<std::thread> threads;
  threads.reserve(kThreadCount);

  for (int32_t i = 0; i < kThreadCount; ++i) {
    threads.emplace_back([&, i] {
      ready.fetch_add(1);
      while (!start.load()) {
        std::this_thread::yield();
      }

      int32_t code = vmReserveVnodeCreation(&mgmt_, 11, i, false);
      if (code == 0) {
        succeeded.fetch_add(1);
      } else if (code == TSDB_CODE_VND_ALREADY_EXIST) {
        alreadyExists.fetch_add(1);
      }
    });
  }

  while (ready.load() != kThreadCount) {
    std::this_thread::yield();
  }
  start.store(true);
  for (std::thread &thread : threads) {
    thread.join();
  }

  EXPECT_EQ(succeeded.load(), 1);
  EXPECT_EQ(alreadyExists.load(), kThreadCount - 1);
  EXPECT_EQ(taosHashGetSize(mgmt_.creatingHash), 1);
}

TEST_F(VnodeCreatingState, runningVnodeBlocksLateReservation) {
  addRunningVnode(13, 4, false);

  EXPECT_EQ(vmReserveVnodeCreation(&mgmt_, 13, 4, false), TSDB_CODE_VND_ALREADY_EXIST);
  EXPECT_EQ(taosHashGetSize(mgmt_.creatingHash), 0);
}

TEST_F(VnodeCreatingState, liveRunningVnodeBlocksFailedReplacement) {
  addRunningVnode(15, 6, false);

  EXPECT_EQ(vmReserveVnodeCreation(&mgmt_, 15, 6, true), TSDB_CODE_VND_ALREADY_EXIST);
  EXPECT_EQ(taosHashGetSize(mgmt_.creatingHash), 0);
}

TEST_F(VnodeCreatingState, onlyFailedRunningVnodeCanBeReplaced) {
  addRunningVnode(17, 8, true);

  EXPECT_EQ(vmReserveVnodeCreation(&mgmt_, 17, 8, false), TSDB_CODE_VND_ALREADY_EXIST);
  EXPECT_EQ(taosHashGetSize(mgmt_.creatingHash), 0);
  EXPECT_EQ(vmReserveVnodeCreation(&mgmt_, 17, 8, true), 0);
  EXPECT_EQ(taosHashGetSize(mgmt_.creatingHash), 1);
}

TEST_F(VnodeCreatingState, failedCleanupOnlyRemovesTheRequestOwnedRunningEntry) {
  char    requestImplStorage = 0;
  char    otherImplStorage = 0;
  SVnode *pRequestImpl = reinterpret_cast<SVnode *>(&requestImplStorage);
  SVnode *pOtherImpl = reinterpret_cast<SVnode *>(&otherImplStorage);
  addRunningVnode(19, 9, true, pRequestImpl);

  int32_t    vgId = 19;
  SVnodeObj *pVnode = nullptr;
  ASSERT_EQ(taosHashGetDup(mgmt_.runngingHash, &vgId, sizeof(int32_t), &pVnode), 0);
  ASSERT_NE(pVnode, nullptr);

  vmCloseFailedVnode(&mgmt_, vgId, pOtherImpl);
  EXPECT_EQ(taosHashGetSize(mgmt_.runngingHash), 1);

  vmCloseFailedVnode(&mgmt_, vgId, pRequestImpl);
  EXPECT_EQ(taosHashGetSize(mgmt_.runngingHash), 0);
  taosMemoryFree(pVnode->path);
  taosMemoryFree(pVnode);
}

int main(int argc, char **argv) {
  testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
