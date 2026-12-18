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

#include "gtest/gtest.h"

#include <algorithm>
#include <atomic>
#include <cstdlib>
#include <initializer_list>
#include <memory>
#include <vector>

#include "alignstage.h"
#include "functionMgt.h"
#include "ttime.h"
#include "tsort.h"

#include "dynqueryctrl.h"
#include "executor.h"
#include "executorInt.h"
#include "operator.h"
#include "os.h"
#include "query.h"
#include "querytask.h"
#include "streamMsg.h"
#include "systable.h"
#include "../../test/scopedTempDir.h"
#include "taoserror.h"
#include "tarray.h"
#include "thash.h"

// processOrgTbVg() is a file-local entry point of dynqueryctrloperator.c with no public prototype.
// Declare it here so the unit test can drive the scratch-vg-list ownership rules directly instead of
// only through a full executor pipeline.
extern "C" int32_t processOrgTbVg(SVtbScanDynCtrlInfo *pVtbScan, SExecTaskInfo *pTaskInfo, int32_t rversion);
extern "C" int32_t vtbScanNext(SOperatorInfo *pOperator, SSDataBlock **pRes);
extern "C" int32_t buildVirtualNormalChildTableScanChildTableMap(SOperatorInfo *pOperator);
extern "C" void    destroyColRefInfo(void *info);
extern "C" int32_t virtualScanTestClassifySources(SOperatorInfo **ppOperators, int32_t count, bool *pCanBorrow);
extern "C" int32_t virtualScanTestLoadNextBlock(SOperatorInfo *pOperator, bool canBorrow, SSDataBlock **ppBlock);
extern "C" int32_t virtualScanTestLoadNextParamBlock(SOperatorInfo *pOperator, bool canBorrow, int32_t *pOutputSlotIds,
                                                     int32_t numOutputSlotIds, SSDataBlock **ppBlock);
extern "C" int32_t virtualScanTestMergeStableRows(SSortHandle *sort, int32_t outputTsSlot, SSDataBlock *output,
                                                  SArray *refGroups, bool switchChild, int32_t outputOrder);
extern "C" int32_t virtualScanTestReleaseSourceAtLimit(SOperatorInfo *pSource, SSDataBlock *pOutput,
                                                       bool *pReachedEof);
extern "C" int32_t virtualScanTestResolveSourceSlot(bool pruned, int32_t index, int32_t carriedSlot);
extern "C" bool virtualScanTestColumnCompatible(int8_t dstType, int32_t dstBytes, int32_t dstPrecision,
                                                int32_t dstScale, int8_t srcType, int32_t srcBytes,
                                                int32_t srcPrecision, int32_t srcScale);
extern "C" int32_t virtualScanTestMergeColumn(int32_t blockId, int32_t columnIndex, int32_t carriedSlot,
                                              int8_t sourceType, int32_t sourceBytes, int32_t value, int32_t destCount,
                                              const int8_t *destTypes, int32_t mapCount, const int32_t *mapKeys,
                                              const int32_t *mapTargetOffsets, const int32_t *mapTargetCounts,
                                              const int32_t *mapTargets, int32_t *outValues, int32_t *outMismatches);

namespace {

class VirtualScanSortTempDir : public ScopedTestTempDir {
 public:
  VirtualScanSortTempDir() {
    if (code == TSDB_CODE_SUCCESS) {
      tsTempSpace.size.avail = 1024 * 1024 * 1024;
      tstrncpy(tsTempDir, path, PATH_MAX);
    }
  }
  ~VirtualScanSortTempDir() {
    tsTempSpace.size.avail = savedSpace;
    tstrncpy(tsTempDir, savedPath.c_str(), PATH_MAX);
  }

 private:
  const int64_t savedSpace = tsTempSpace.size.avail;
  const std::string savedPath = tsTempDir;
};

int32_t returnVirtualSourceBlock(SOperatorInfo *pOperator, SSDataBlock **ppBlock) {
  *ppBlock = static_cast<SSDataBlock *>(pOperator->info);
  return TSDB_CODE_SUCCESS;
}

int32_t returnParamVirtualSourceBlock(SOperatorInfo *pOperator, SOperatorParam *, SSDataBlock **ppBlock) {
  return returnVirtualSourceBlock(pOperator, ppBlock);
}

SSDataBlock *makeVirtualSourceBlock(int64_t timestamp) {
  SSDataBlock *pBlock = nullptr;
  if (createDataBlock(&pBlock) != TSDB_CODE_SUCCESS) return nullptr;
  SColumnInfoData column = createColumnInfoData(TSDB_DATA_TYPE_TIMESTAMP, sizeof(timestamp), 1);
  SColumnInfoData valueColumn = createColumnInfoData(TSDB_DATA_TYPE_BIGINT, sizeof(timestamp), 2);
  if (blockDataAppendColInfo(pBlock, &column) != TSDB_CODE_SUCCESS ||
      blockDataAppendColInfo(pBlock, &valueColumn) != TSDB_CODE_SUCCESS ||
      blockDataEnsureCapacity(pBlock, 1) != TSDB_CODE_SUCCESS) {
    blockDataDestroy(pBlock);
    return nullptr;
  }
  auto *pColumn = static_cast<SColumnInfoData *>(taosArrayGet(pBlock->pDataBlock, 0));
  auto *pValueColumn = static_cast<SColumnInfoData *>(taosArrayGet(pBlock->pDataBlock, 1));
  int64_t value = timestamp * 10;
  if (colDataSetVal(pColumn, 0, reinterpret_cast<char *>(&timestamp), false) != TSDB_CODE_SUCCESS ||
      colDataSetVal(pValueColumn, 0, reinterpret_cast<char *>(&value), false) != TSDB_CODE_SUCCESS) {
    blockDataDestroy(pBlock);
    return nullptr;
  }
  pColumn->hasNull = false;
  pValueColumn->hasNull = false;
  pBlock->info.rows = 1;
  return pBlock;
}

// Reusable wiring for virtualTableScanCheckNeedRedeploy: a task whose stream
// runtime holds the vtable deploy state plus an operator stub. The vtbScan
// fields are never touched on the pending/timeout paths, and the response
// path only needs existOrgTbVg.
struct RedeployCheckHarness {
  SExecTaskInfo          taskInfo{};
  SStreamRuntimeInfo     runtime{};
  SDynQueryCtrlOperatorInfo dynInfo{};
  SOperatorInfo          op{};
  int8_t                 vtableDeployFlag = 0;

  RedeployCheckHarness() {
    taskInfo.pStreamRuntimeInfo = &runtime;
    runtime.vtableDeployGot = &vtableDeployFlag;
    op.info = &dynInfo;
    op.pTaskInfo = &taskInfo;
  }

  ~RedeployCheckHarness() {
    taosArrayDestroy(runtime.funcInfo.pStreamPartColVals);
    if (dynInfo.vtbScan.existOrgTbVg != nullptr) {
      taosHashCleanup(dynInfo.vtbScan.existOrgTbVg);
    }
    if (dynInfo.vtbScan.curOrgTbVg != nullptr) {
      taosHashCleanup(dynInfo.vtbScan.curOrgTbVg);
    }
    if (dynInfo.vtbScan.newAddedVgInfo != nullptr) {
      taosHashCleanup(dynInfo.vtbScan.newAddedVgInfo);
    }
    SArray *pPendingDeploy = static_cast<SArray *>(atomic_load_ptr(&runtime.vtableDeployInfo.addVgIds));
    if (pPendingDeploy != nullptr) {
      atomic_store_ptr(&runtime.vtableDeployInfo.addVgIds, NULL);
      taosArrayDestroy(pPendingDeploy);
    }
  }
};

SHashObj *makeVgHash(std::initializer_list<int32_t> vgs) {
  SHashObj *pHash = taosHashInit(4, taosGetDefaultHashFunction(TSDB_DATA_TYPE_INT), true, HASH_ENTRY_LOCK);
  if (pHash == nullptr) {
    return nullptr;
  }
  for (int32_t vg : vgs) {
    if (taosHashPut(pHash, &vg, sizeof(vg), NULL, 0) != TSDB_CODE_SUCCESS) {
      taosHashCleanup(pHash);
      return nullptr;
    }
  }
  return pHash;
}

// Fills the baseline/current vg sets processOrgTbVg() diffs.
bool initVgSets(RedeployCheckHarness *h, std::initializer_list<int32_t> exist, std::initializer_list<int32_t> cur) {
  h->dynInfo.vtbScan.existOrgTbVg = makeVgHash(exist);
  h->dynInfo.vtbScan.curOrgTbVg = makeVgHash(cur);
  return h->dynInfo.vtbScan.existOrgTbVg != nullptr && h->dynInfo.vtbScan.curOrgTbVg != nullptr;
}

}  // namespace

static void checkTimeAlignDependencies(bool legacy) {
  // Feed the actual metadata resolver one root row and, for a local first hop, one virtual-table edge.
  struct Source {
    SSDataBlock *block = nullptr;
    bool         indirect = false;
    bool         tag = false;
    const char  *middleCol = nullptr;
    const char  *localRef = nullptr;
    int          reads = 0;
    ~Source() { blockDataDestroy(block); }
  } source;
  source.middleCol = legacy ? "val" : "sensor.val";
  source.localRef = legacy ? "db.middle.val" : "db.middle.sensor.val";
  ASSERT_EQ(0, createDataBlock(&source.block));
  const int8_t types[] = {TSDB_DATA_TYPE_VARCHAR, TSDB_DATA_TYPE_VARCHAR, TSDB_DATA_TYPE_VARCHAR,
                          TSDB_DATA_TYPE_VARCHAR, TSDB_DATA_TYPE_BIGINT,  TSDB_DATA_TYPE_INT,
                          TSDB_DATA_TYPE_VARCHAR, TSDB_DATA_TYPE_INT,     TSDB_DATA_TYPE_INT,
                          TSDB_DATA_TYPE_INT,     TSDB_DATA_TYPE_TINYINT};
  for (int16_t i = 0; i < (legacy ? 10 : 11); ++i) {
    auto col = createColumnInfoData(types[i], types[i] == TSDB_DATA_TYPE_VARCHAR ? 128 : TYPE_BYTES[types[i]], i + 1);
    ASSERT_EQ(0, blockDataAppendColInfo(source.block, &col));
  }
  ASSERT_EQ(0, blockDataEnsureCapacity(source.block, 1));
  SOperatorInfo metadata{};
  metadata.info = &source;
  metadata.fpSet.getNextFn = [](SOperatorInfo *, SSDataBlock **result) {
    *result = nullptr;
    return 0;
  };
  metadata.fpSet.getNextExtFn = [](SOperatorInfo *op, SOperatorParam *param, SSDataBlock **result) {
    auto *src = static_cast<Source *>(op->info);
    bool  root = src->reads++ == 0;
    if (!root) {
      auto *reqs = static_cast<SSysTableScanOperatorParam *>(param->value)->pVtbRefReqs;
      EXPECT_EQ(sizeof(SStreamVtbRefReq), reqs->elemSize);
      auto *lookup = static_cast<const SStreamVtbRefReq *>(taosArrayGet(reqs, 0));
      EXPECT_STREQ("pressure", lookup->virtualColName);
      EXPECT_STREQ("middle", lookup->req.tbName);
      EXPECT_STREQ(src->middleCol, lookup->req.colName);
    }
    freeOperatorParam(param, OP_GET_PARAM);
    const int8_t sourceType = root && src->indirect ? VCTB_SOURCE_LOCAL : VCTB_SOURCE_EXTERNAL;
    const char *names[] = {root ? "input" : "middle",
                           "vst",
                           "db",
                           root ? (src->tag ? "" : "pressure") : src->middleCol,
                           nullptr,
                           nullptr,
                           sourceType == VCTB_SOURCE_LOCAL ? src->localRef : "external.db.readings.v"};
    blockDataCleanup(src->block);
    for (size_t i = 0; i < taosArrayGetSize(src->block->pDataBlock); ++i) {
      auto   *col = static_cast<SColumnInfoData *>(taosArrayGet(src->block->pDataBlock, i));
      int64_t uid = 1;
      int32_t number = i == 5 ? 2 : (i == 9 ? static_cast<int32_t>(src->tag) : 1);
      if (i < 7 && names[i]) {
        char var[128] = {};
        STR_TO_VARSTR(var, names[i]);
        EXPECT_EQ(0, colDataSetVal(col, 0, var, false));
      } else if (i == 10) {
        EXPECT_EQ(0, colDataSetVal(col, 0, reinterpret_cast<const char *>(&sourceType), false));
      } else {
        EXPECT_EQ(0, colDataSetVal(col, 0, i == 4 ? reinterpret_cast<char *>(&uid) : reinterpret_cast<char *>(&number),
                                   false));
      }
    }
    src->block->info.rows = 1;
    *result = src->block;
    return 0;
  };
  for (bool used : {false, true}) {
    for (bool indirect : {false, true}) {
      for (bool tag : {false, true}) {
        RedeployCheckHarness   h;
        SDynQueryCtrlPhysiNode plan{};
        h.op.pPhyNode = &plan;
        h.dynInfo.qType = DYN_QTYPE_VTB_SCAN;
        plan.vtbScan.numValueCols = 1;
        SOperatorInfo *children[] = {nullptr, &metadata};
        h.op.pDownstream = children;
        char db[] = "db", table[] = "input", id[] = "align-test";
        h.taskInfo.id.str = id;
        auto &scan = h.dynInfo.vtbScan;
        scan.dbName = db;
        scan.tbName = table;
        SDBVgInfo   dbInfo{};
        SVgroupInfo vg{};
        vg.hashEnd = UINT32_MAX;
        vg.vgId = 1;
        SUseDbOutput dbUse{};
        dbUse.dbVgroup = &dbInfo;
        auto *cached = &dbUse;
        dbInfo.vgArray = taosArrayInit(1, sizeof(vg));
        ASSERT_NE(nullptr, taosArrayPush(dbInfo.vgArray, &vg));
        scan.dbVgInfoMap = taosHashInit(1, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), true, HASH_NO_LOCK);
        ASSERT_EQ(0, taosHashPut(scan.dbVgInfoMap, db, strlen(db), &cached, sizeof(cached)));
        col_id_t    idToRead = used ? 2 : 3;
        SColumnNode planned{};
        planned.node.type = QUERY_NODE_COLUMN;
        planned.colId = idToRead;
        planned.colType = tag ? COLUMN_TYPE_TAG : COLUMN_TYPE_COLUMN;
        tstrncpy(planned.colName, used ? "pressure" : "unrelated", sizeof(planned.colName));
        SListCell cell{nullptr, nullptr, reinterpret_cast<SNode *>(&planned)};
        SNodeList columns{1, &cell, &cell};
        plan.vtbScan.pScanCols = &columns;
        scan.readColList = taosArrayInit(1, sizeof(idToRead));
        ASSERT_NE(nullptr, taosArrayPush(scan.readColList, &idToRead));
        source.indirect = indirect;
        source.tag = tag;
        source.reads = 0;
        EXPECT_EQ(used ? TSDB_CODE_STREAM_INVALID_QUERY : TSDB_CODE_SUCCESS,
                  buildVirtualNormalChildTableScanChildTableMap(&h.op));
        EXPECT_EQ(used && indirect ? 2 : 1, source.reads);
        if (used)
          EXPECT_NE(nullptr,
                    strstr(h.taskInfo.extErrMsg, "pressure references external source external.db.readings.v"));
        taosArrayDestroyEx(scan.colRefInfo, destroyColRefInfo);
        taosArrayDestroy(scan.readColList);
        taosHashCleanup(scan.dbVgInfoMap);
        taosArrayDestroy(dbInfo.vgArray);
      }
    }
  }
}

TEST(VtbTimeAlignDependencyTest, ChecksOnlyPlannedRootsBeforeOpeningExternalSources) {
  checkTimeAlignDependencies(true);
}

TEST(VtbTimeAlignDependencyTest, FollowsDottedLocalColumnBeforeRejectingExternalLeaf) {
  checkTimeAlignDependencies(false);
}

TEST(VtbSourceBorrowTest, BorrowsExclusiveSourceAndCopiesSharedSource) {
  std::unique_ptr<SSDataBlock, decltype(&blockDataDestroy)> first(makeVirtualSourceBlock(10), blockDataDestroy);
  std::unique_ptr<SSDataBlock, decltype(&blockDataDestroy)> second(makeVirtualSourceBlock(20), blockDataDestroy);
  ASSERT_NE(first, nullptr);
  ASSERT_NE(second, nullptr);

  SOperatorInfo firstOperator = {};
  SOperatorInfo secondOperator = {};
  firstOperator.info = first.get();
  secondOperator.info = second.get();
  firstOperator.fpSet.getNextFn = returnVirtualSourceBlock;
  secondOperator.fpSet.getNextFn = returnVirtualSourceBlock;

  SOperatorInfo *sources[] = {&firstOperator, &secondOperator, &firstOperator};
  bool canBorrow[3] = {};
  ASSERT_EQ(TSDB_CODE_SUCCESS, virtualScanTestClassifySources(sources, 3, canBorrow));
  EXPECT_FALSE(canBorrow[0]);
  EXPECT_TRUE(canBorrow[1]);
  EXPECT_FALSE(canBorrow[2]);

  SSDataBlock *borrowed = nullptr;
  ASSERT_EQ(TSDB_CODE_SUCCESS, virtualScanTestLoadNextBlock(&secondOperator, canBorrow[1], &borrowed));
  ASSERT_EQ(borrowed, second.get());
  auto *borrowedColumn = static_cast<SColumnInfoData *>(taosArrayGet(borrowed->pDataBlock, 0));
  EXPECT_EQ(*reinterpret_cast<int64_t *>(colDataGetData(borrowedColumn, 0)), 20);

  SSDataBlock *copied = nullptr;
  ASSERT_EQ(TSDB_CODE_SUCCESS, virtualScanTestLoadNextBlock(&firstOperator, canBorrow[0], &copied));
  ASSERT_NE(copied, nullptr);
  ASSERT_NE(copied, first.get());
  std::unique_ptr<SSDataBlock, decltype(&blockDataDestroy)> ownedCopy(copied, blockDataDestroy);
  auto *sourceColumn = static_cast<SColumnInfoData *>(taosArrayGet(first->pDataBlock, 0));
  int64_t nextTimestamp = 30;
  ASSERT_EQ(TSDB_CODE_SUCCESS,
            colDataSetVal(sourceColumn, 0, reinterpret_cast<char *>(&nextTimestamp), false));
  auto *copyColumn = static_cast<SColumnInfoData *>(taosArrayGet(copied->pDataBlock, 0));
  EXPECT_EQ(*reinterpret_cast<int64_t *>(colDataGetData(copyColumn, 0)), 10);
  EXPECT_EQ(borrowed, second.get());

  auto *borrowColumn = static_cast<SColumnInfoData *>(taosArrayGet(second->pDataBlock, 0));
  borrowColumn->hasNull = true;
  SSDataBlock *nullFlagCopy = nullptr;
  ASSERT_EQ(TSDB_CODE_SUCCESS, virtualScanTestLoadNextBlock(&secondOperator, canBorrow[1], &nullFlagCopy));
  ASSERT_NE(nullFlagCopy, nullptr);
  ASSERT_NE(nullFlagCopy, second.get());
  std::unique_ptr<SSDataBlock, decltype(&blockDataDestroy)> ownedNullFlagCopy(nullFlagCopy, blockDataDestroy);
}

TEST(VtbSourceBorrowTest, ParamScanMovesOnlyThePrimaryTimestampOnACopy) {
  SSDataBlock *raw = nullptr;
  ASSERT_EQ(TSDB_CODE_SUCCESS, createDataBlock(&raw));
  std::unique_ptr<SSDataBlock, decltype(&blockDataDestroy)> source(raw, blockDataDestroy);
  // The source projects the event first. The primary key belongs to virtual slot zero.
  for (int16_t slot : {1, 0}) {
    auto col = createColumnInfoData(TSDB_DATA_TYPE_TIMESTAMP, sizeof(int64_t), slot);
    ASSERT_EQ(TSDB_CODE_SUCCESS, blockDataAppendColInfo(raw, &col));
  }
  ASSERT_EQ(TSDB_CODE_SUCCESS, blockDataEnsureCapacity(raw, 1));
  raw->info.rows = 1;
  auto column = [](SSDataBlock *block, int index) {
    return static_cast<SColumnInfoData *>(taosArrayGet(block->pDataBlock, index));
  };
  int64_t key = 1000;
  int64_t event = 42;
  ASSERT_EQ(TSDB_CODE_SUCCESS, colDataSetVal(column(raw, 1), 0, reinterpret_cast<char *>(&key), false));
  SOperatorInfo op = {};
  op.info = raw;
  op.fpSet.getNextExtFn = returnParamVirtualSourceBlock;

  for (bool missing : {false, true}) {
    ASSERT_EQ(TSDB_CODE_SUCCESS, colDataSetVal(column(raw, 0), 0, reinterpret_cast<char *>(&event), missing));
    column(raw, 0)->hasNull = missing;
    SSDataBlock *result = nullptr;
    ASSERT_EQ(TSDB_CODE_SUCCESS, virtualScanTestLoadNextParamBlock(&op, true, nullptr, 0, &result));
    ASSERT_NE(result, nullptr);
    ASSERT_NE(result, raw);
    std::unique_ptr<SSDataBlock, decltype(&blockDataDestroy)> copy(result, blockDataDestroy);
    EXPECT_EQ(1, column(raw, 0)->info.slotId);
    EXPECT_EQ(0, column(result, 0)->info.slotId);
    EXPECT_EQ(key, *reinterpret_cast<int64_t *>(colDataGetData(column(result, 0), 0)));
    EXPECT_EQ(1, column(result, 1)->info.slotId);
    EXPECT_EQ(missing, colDataIsNull_s(column(result, 1), 0));
    if (!missing) {
      EXPECT_EQ(event, *reinterpret_cast<int64_t *>(colDataGetData(column(result, 1), 0)));
    }
  }

  // With child-plan slot IDs, only the explicit mapping identifies the key.
  column(raw, 1)->info.slotId = 2;
  SSDataBlock *mapped = nullptr;
  ASSERT_EQ(TSDB_CODE_VTABLE_SCAN_INTERNAL_ERROR, virtualScanTestLoadNextParamBlock(&op, true, nullptr, 0, &mapped));
  ASSERT_EQ(mapped, nullptr);
  int32_t slots[] = {3, 0};
  ASSERT_EQ(TSDB_CODE_SUCCESS, virtualScanTestLoadNextParamBlock(&op, true, slots, 2, &mapped));
  ASSERT_NE(mapped, nullptr);
  ASSERT_NE(mapped, raw);
  std::unique_ptr<SSDataBlock, decltype(&blockDataDestroy)> mappedCopy(mapped, blockDataDestroy);
  EXPECT_EQ(0, column(mapped, 0)->info.slotId);
  EXPECT_EQ(key, *reinterpret_cast<int64_t *>(colDataGetData(column(mapped, 0), 0)));
  EXPECT_EQ(3, column(mapped, 1)->info.slotId);
  EXPECT_TRUE(colDataIsNull_s(column(mapped, 1), 0));
}

TEST(VtbSourceBorrowTest, ParamScanPreservesMappedSourceAndLimitOwnership) {
  VirtualScanSortTempDir directory;
  ASSERT_EQ(TSDB_CODE_SUCCESS, directory.code);

  std::unique_ptr<SSDataBlock, decltype(&blockDataDestroy)> source(makeVirtualSourceBlock(40), blockDataDestroy);
  std::unique_ptr<SSDataBlock, decltype(&blockDataDestroy)> output(makeVirtualSourceBlock(99), blockDataDestroy);
  ASSERT_NE(source, nullptr);
  ASSERT_NE(output, nullptr);

  SOperatorInfo sourceOperator = {};
  sourceOperator.info = source.get();
  sourceOperator.fpSet.getNextFn = returnVirtualSourceBlock;
  sourceOperator.fpSet.getNextExtFn = returnParamVirtualSourceBlock;

  SSDataBlock *borrowed = nullptr;
  ASSERT_EQ(TSDB_CODE_SUCCESS, virtualScanTestLoadNextParamBlock(&sourceOperator, true, nullptr, 0, &borrowed));
  ASSERT_EQ(borrowed, source.get());

  int32_t mappedSlots[] = {0, 9};
  SSDataBlock *mapped = nullptr;
  ASSERT_EQ(TSDB_CODE_SUCCESS, virtualScanTestLoadNextParamBlock(&sourceOperator, true, mappedSlots, 2, &mapped));
  ASSERT_NE(mapped, nullptr);
  ASSERT_NE(mapped, source.get());
  std::unique_ptr<SSDataBlock, decltype(&blockDataDestroy)> ownedMapped(mapped, blockDataDestroy);
  auto *sourceValue = static_cast<SColumnInfoData *>(taosArrayGet(source->pDataBlock, 1));
  auto *mappedValue = static_cast<SColumnInfoData *>(taosArrayGet(mapped->pDataBlock, 1));
  EXPECT_EQ(sourceValue->info.slotId, 2);
  EXPECT_EQ(mappedValue->info.slotId, 9);

  int64_t nextValue = 500;
  ASSERT_EQ(TSDB_CODE_SUCCESS,
            colDataSetVal(sourceValue, 0, reinterpret_cast<char *>(&nextValue), false));
  EXPECT_EQ(*reinterpret_cast<int64_t *>(colDataGetData(mappedValue, 0)), 400);

  ASSERT_EQ(TSDB_CODE_SUCCESS, blockDataEnsureCapacity(source.get(), 2));
  auto *sourceTimestamp = static_cast<SColumnInfoData *>(taosArrayGet(source->pDataBlock, 0));
  int64_t secondTimestamp = 41;
  int64_t secondValue = 410;
  ASSERT_EQ(TSDB_CODE_SUCCESS,
            colDataSetVal(sourceTimestamp, 1, reinterpret_cast<char *>(&secondTimestamp), false));
  ASSERT_EQ(TSDB_CODE_SUCCESS,
            colDataSetVal(sourceValue, 1, reinterpret_cast<char *>(&secondValue), false));
  source->info.rows = 2;

  bool reachedEof = false;
  ASSERT_EQ(TSDB_CODE_SUCCESS, virtualScanTestReleaseSourceAtLimit(&sourceOperator, output.get(), &reachedEof));
  ASSERT_TRUE(reachedEof);
  ASSERT_EQ(output->info.rows, 1);
  auto *outputTimestamp = static_cast<SColumnInfoData *>(taosArrayGet(output->pDataBlock, 0));
  ASSERT_FALSE(colDataIsNull(outputTimestamp, output->info.rows, 0, nullptr));
  ASSERT_EQ(*reinterpret_cast<int64_t *>(colDataGetData(outputTimestamp, 0)), 40);
  EXPECT_EQ(*reinterpret_cast<int64_t *>(colDataGetData(sourceValue, 0)), 500);
}

enum class StableInput { Local, Projected, Raw, SharedColumn, NextChild };

static void checkStableTimestampMerge(StableInput layout) {
  VirtualScanSortTempDir directory;
  ASSERT_EQ(TSDB_CODE_SUCCESS, directory.code);
  // Both inputs are timestamps. The projection requests the secondary timestamp first.
  SSDataBlock *raw = nullptr;
  ASSERT_EQ(0, createDataBlock(&raw));
  std::unique_ptr<SSDataBlock, decltype(&blockDataDestroy)> input(raw, blockDataDestroy);
  for (int16_t i = 0; i < 2; ++i) {
    SColumnInfoData column = createColumnInfoData(TSDB_DATA_TYPE_TIMESTAMP, sizeof(int64_t), i + 1);
    column.info.slotId = 1 - i;
    ASSERT_EQ(0, blockDataAppendColInfo(input.get(), &column));
  }
  ASSERT_EQ(0, blockDataEnsureCapacity(input.get(), 2));
  const int64_t primary[] = {1000, 2000};
  const int64_t secondary = 700;
  auto *primaryCol = static_cast<SColumnInfoData *>(taosArrayGet(input->pDataBlock, 0));
  auto *secondaryCol = static_cast<SColumnInfoData *>(taosArrayGet(input->pDataBlock, 1));
  for (int row = 0; row < 2; ++row) {
    ASSERT_EQ(0, colDataSetVal(primaryCol, row, reinterpret_cast<const char *>(&primary[row]), false));
    ASSERT_EQ(0, colDataSetVal(secondaryCol, row, reinterpret_cast<const char *>(&secondary), false));
  }
  input->info.rows = 2;
  if (layout == StableInput::SharedColumn) secondaryCol->info.precision = TSDB_TIME_PRECISION_MICRO;
  if (layout == StableInput::Projected || layout == StableInput::Raw) {
    // Only normalized federated blocks follow the scan projection.
    bool projected = layout == StableInput::Projected;
    if (projected) std::swap(*primaryCol, *secondaryCol);
    SColumnNode value{};
    value.node.type = QUERY_NODE_COLUMN;
    value.colId = 2;
    SColumnNode key{};
    key.node.type = QUERY_NODE_COLUMN;
    key.colId = PRIMARYKEY_TIMESTAMP_COL_ID;
    key.isPrimTs = true;
    SListCell first{nullptr, nullptr, reinterpret_cast<SNode *>(&value)};
    SListCell last{&first, nullptr, reinterpret_cast<SNode *>(&key)};
    first.pNext = &last;
    SNodeList columns{2, &first, &last};
    SDataBlockDescNode desc{};
    SFederatedScanPhysiNode scan{};
    scan.pScanCols = &columns;
    scan.node.pOutputDataBlockDesc = &desc;
    SArray colMap{};
    SForeignScanOperatorParam active{};
    active.colMap = projected ? &colMap : nullptr;
    SFederatedScanOperatorInfo fed{};
    fed.pActiveVStbParam = &active;
    fed.pFedScanNode = &scan;
    fed.pFetchedBlock = input.get();
    SOperatorInfo sourceOp{};
    sourceOp.operatorType = QUERY_NODE_PHYSICAL_PLAN_FEDERATED_SCAN;
    sourceOp.info = &fed;
    sourceOp.fpSet.getNextExtFn = [](SOperatorInfo *op, SOperatorParam *, SSDataBlock **result) -> int32_t {
      *result = static_cast<SFederatedScanOperatorInfo *>(op->info)->pFetchedBlock;
      return TSDB_CODE_SUCCESS;
    };
    int32_t slots[] = {projected ? 0 : 1, projected ? 1 : 0};
    SSDataBlock *loaded = nullptr;
    ASSERT_EQ(0, virtualScanTestLoadNextParamBlock(&sourceOp, true, slots, 2, &loaded));
    ASSERT_NE(nullptr, loaded);
    ASSERT_NE(input.get(), loaded);
    input.reset(loaded);
  }
  ASSERT_EQ(0, createOneDataBlock(input.get(), false, &raw));
  std::unique_ptr<SSDataBlock, decltype(&blockDataDestroy)> output(raw, blockDataDestroy);
  using ArrayPtr = std::unique_ptr<SArray, decltype(&taosArrayDestroy)>;
  ArrayPtr slotList(nullptr, taosArrayDestroy);
  ArrayPtr groups(nullptr, taosArrayDestroy);
  if (layout == StableInput::SharedColumn || layout == StableInput::NextChild) {
    // The first child maps one source column to two slots. The next child has no such mapping.
    SColumnInfoData duplicate = createColumnInfoData(TSDB_DATA_TYPE_TIMESTAMP, sizeof(int64_t), 3);
    ASSERT_EQ(0, blockDataAppendColInfo(output.get(), &duplicate));
    slotList.reset(taosArrayInit(2, sizeof(int32_t)));
    groups.reset(taosArrayInit(1, sizeof(SRefColIdGroup)));
    ASSERT_NE(nullptr, slotList.get());
    ASSERT_NE(nullptr, groups.get());
    for (int32_t slot : {0, 2}) ASSERT_NE(nullptr, taosArrayPush(slotList.get(), &slot));
    SRefColIdGroup group{slotList.get()};
    ASSERT_NE(nullptr, taosArrayPush(groups.get(), &group));
  }
  ASSERT_EQ(0, blockDataEnsureCapacity(output.get(), 2));
  auto *extra = groups ? static_cast<SColumnInfoData *>(taosArrayGet(output->pDataBlock, 2)) : nullptr;
  if (extra) colDataSetNItemsNull(extra, 0, 2);

  ArrayPtr keys(taosArrayInit(1, sizeof(SBlockOrderInfo)), taosArrayDestroy);
  ASSERT_NE(nullptr, keys.get());
  SBlockOrderInfo order{};
  order.order = TSDB_ORDER_ASC;
  order.slotId = 0;
  ASSERT_NE(nullptr, taosArrayPush(keys.get(), &order));
  SSortHandle *handle = nullptr;
  ASSERT_EQ(0, tsortCreateSortHandle(keys.get(), SORT_MULTISOURCE_TS_MERGE, 1024, 2, input.get(), "vtb-merge",
                                     0, 0, 0, &handle));
  std::unique_ptr<SSortHandle, decltype(&tsortDestroySortHandle)> sort(handle, tsortDestroySortHandle);
  SSDataBlock *next = input.get();
  auto *source = static_cast<SSortSource *>(taosMemoryCalloc(1, sizeof(SSortSource)));
  ASSERT_NE(nullptr, source);
  source->param = &next;
  source->onlyRef = true;
  ASSERT_EQ(0, tsortAddSource(handle, source));
  tsortSetFetchRawDataFp(handle, [](void *param, SSDataBlock **block) -> int32_t {
    auto **pending = static_cast<SSDataBlock **>(param);
    *block = *pending;
    *pending = nullptr;
    return TSDB_CODE_SUCCESS;
  }, nullptr, nullptr);
  ASSERT_EQ(0, tsortOpen(handle));
  ASSERT_EQ(0, virtualScanTestMergeStableRows(handle, 1, output.get(), groups.get(),
                                              layout == StableInput::NextChild, TSDB_ORDER_ASC));
  ASSERT_EQ(2, output->info.rows);
  auto *outSecondary = static_cast<SColumnInfoData *>(taosArrayGet(output->pDataBlock, 0));
  auto *outPrimary = static_cast<SColumnInfoData *>(taosArrayGet(output->pDataBlock, 1));
  for (int row = 0; row < 2; ++row) {
    ASSERT_FALSE(colDataIsNull_s(outSecondary, row));
    ASSERT_FALSE(colDataIsNull_s(outPrimary, row));
    EXPECT_EQ(secondary, *reinterpret_cast<int64_t *>(colDataGetData(outSecondary, row)));
    EXPECT_EQ(primary[row], *reinterpret_cast<int64_t *>(colDataGetData(outPrimary, row)));
    if (layout == StableInput::SharedColumn) {
      ASSERT_FALSE(colDataIsNull_s(extra, row));
      EXPECT_EQ(secondary, *reinterpret_cast<int64_t *>(colDataGetData(extra, row)));
    } else if (layout == StableInput::NextChild) {
      EXPECT_TRUE(colDataIsNull_s(extra, row));
    }
  }
}

TEST(VtbStableMergeTest, RepeatedSecondaryTimestampPreservesDistinctPrimaryRows) {
  checkStableTimestampMerge(StableInput::Local);
}

TEST(VtbStableMergeTest, FederatedSecondaryBeforePrimaryPreservesDistinctRows) {
  checkStableTimestampMerge(StableInput::Projected);
}

TEST(VtbStableMergeTest, RawFederatedBlockKeepsPrimaryFirst) {
  checkStableTimestampMerge(StableInput::Raw);
}

TEST(VtbStableMergeTest, SharedTimestampIgnoresPrecisionInSlotLookup) {
  checkStableTimestampMerge(StableInput::SharedColumn);
}

TEST(VtbStableMergeTest, NextChildDoesNotInheritSharedSlots) {
  checkStableTimestampMerge(StableInput::NextChild);
}

TEST(VtbStableMergeTest, DescendingSameTimestampKeepsNewestNonNullValuePerColumn) {
  VirtualScanSortTempDir directory;
  ASSERT_EQ(TSDB_CODE_SUCCESS, directory.code);

  SSDataBlock *rawInput = nullptr;
  ASSERT_EQ(0, createDataBlock(&rawInput));
  std::unique_ptr<SSDataBlock, decltype(&blockDataDestroy)> input(rawInput, blockDataDestroy);
  SColumnInfoData tsColumn = createColumnInfoData(TSDB_DATA_TYPE_TIMESTAMP, sizeof(int64_t), 1);
  tsColumn.info.slotId = 0;
  ASSERT_EQ(0, blockDataAppendColInfo(input.get(), &tsColumn));
  SColumnInfoData valueColumn = createColumnInfoData(TSDB_DATA_TYPE_INT, sizeof(int32_t), 2);
  valueColumn.info.slotId = 1;
  ASSERT_EQ(0, blockDataAppendColInfo(input.get(), &valueColumn));
  ASSERT_EQ(0, blockDataEnsureCapacity(input.get(), 2));
  auto *timestamps = static_cast<SColumnInfoData *>(taosArrayGet(input->pDataBlock, 0));
  auto *values = static_cast<SColumnInfoData *>(taosArrayGet(input->pDataBlock, 1));
  int64_t timestamp = 1000;
  // DESC precision collapse: the newer source row arrives first and its value
  // must win over the older source row at the same virtual timestamp.
  int32_t newerValue = 200;
  int32_t olderValue = 100;
  ASSERT_EQ(0, colDataSetVal(timestamps, 0, reinterpret_cast<char *>(&timestamp), false));
  ASSERT_EQ(0, colDataSetVal(values, 0, reinterpret_cast<char *>(&newerValue), false));
  ASSERT_EQ(0, colDataSetVal(timestamps, 1, reinterpret_cast<char *>(&timestamp), false));
  ASSERT_EQ(0, colDataSetVal(values, 1, reinterpret_cast<char *>(&olderValue), false));
  input->info.rows = 2;

  SSDataBlock *rawOutput = nullptr;
  ASSERT_EQ(0, createOneDataBlock(input.get(), false, &rawOutput));
  std::unique_ptr<SSDataBlock, decltype(&blockDataDestroy)> output(rawOutput, blockDataDestroy);
  ASSERT_EQ(0, blockDataEnsureCapacity(output.get(), 2));

  using ArrayPtr = std::unique_ptr<SArray, decltype(&taosArrayDestroy)>;
  ArrayPtr keys(taosArrayInit(1, sizeof(SBlockOrderInfo)), taosArrayDestroy);
  ASSERT_NE(nullptr, keys.get());
  SBlockOrderInfo order{};
  order.order = TSDB_ORDER_DESC;
  order.slotId = 0;
  ASSERT_NE(nullptr, taosArrayPush(keys.get(), &order));
  SSortHandle *handle = nullptr;
  ASSERT_EQ(0, tsortCreateSortHandle(keys.get(), SORT_MULTISOURCE_TS_MERGE, 1024, 2, input.get(), "vtb-desc-merge",
                                     0, 0, 0, &handle));
  std::unique_ptr<SSortHandle, decltype(&tsortDestroySortHandle)> sort(handle, tsortDestroySortHandle);
  SSDataBlock *next = input.get();
  auto *source = static_cast<SSortSource *>(taosMemoryCalloc(1, sizeof(SSortSource)));
  ASSERT_NE(nullptr, source);
  source->param = &next;
  source->onlyRef = true;
  ASSERT_EQ(0, tsortAddSource(handle, source));
  tsortSetFetchRawDataFp(handle, [](void *param, SSDataBlock **block) -> int32_t {
    auto **pending = static_cast<SSDataBlock **>(param);
    *block = *pending;
    *pending = nullptr;
    return TSDB_CODE_SUCCESS;
  }, nullptr, nullptr);
  ASSERT_EQ(0, tsortOpen(handle));
  ASSERT_EQ(0, virtualScanTestMergeStableRows(handle, 0, output.get(), nullptr, false, TSDB_ORDER_DESC));
  ASSERT_EQ(1, output->info.rows);
  auto *outValue = static_cast<SColumnInfoData *>(taosArrayGet(output->pDataBlock, 1));
  ASSERT_FALSE(colDataIsNull_s(outValue, 0));
  EXPECT_EQ(newerValue, *reinterpret_cast<int32_t *>(colDataGetData(outValue, 0)));
}

class VtbTimeAlignLifetimeTest : public testing::TestWithParam<bool> {
 protected:
  void SetUp() override {
    ASSERT_EQ(0, nodesMakeNode(QUERY_NODE_PHYSICAL_PLAN_VIRTUAL_TABLE_SCAN, reinterpret_cast<SNode **>(&scan)));
    auto &node = scan->scan.node;
    node.inputTsOrder = node.outputTsOrder = ORDER_ASC;
    ASSERT_EQ(0, nodesMakeNode(QUERY_NODE_DATABLOCK_DESC, reinterpret_cast<SNode **>(&node.pOutputDataBlockDesc)));
    auto *desc = node.pOutputDataBlockDesc;
    desc->totalRowSize = desc->outputRowSize = 24;
    for (int16_t i = 0; i < 3; ++i) {
      SSlotDescNode *slot = nullptr;
      ASSERT_EQ(0, nodesMakeNode(QUERY_NODE_SLOT_DESC, reinterpret_cast<SNode **>(&slot)));
      slot->slotId = i;
      slot->dataType.type = i == 0 ? TSDB_DATA_TYPE_TIMESTAMP : TSDB_DATA_TYPE_BIGINT;
      slot->dataType.bytes = 8;
      slot->output = true;
      ASSERT_EQ(0, nodesListMakeStrictAppend(&desc->pSlots, reinterpret_cast<SNode *>(slot)));
      SColumnNode *column = nullptr;
      ASSERT_EQ(0, nodesMakeNode(QUERY_NODE_COLUMN, reinterpret_cast<SNode **>(&column)));
      column->node.resType = slot->dataType;
      column->colId = i == 0 ? PRIMARYKEY_TIMESTAMP_COL_ID : 2;
      column->colType = COLUMN_TYPE_COLUMN;
      column->slotId = i;
      tstrncpy(column->colName, i == 0 ? "ts" : (i == 1 ? "v" : "v_prev"), sizeof(column->colName));
      ASSERT_EQ(0, nodesListMakeStrictAppend(&scan->pTargets, reinterpret_cast<SNode *>(column)));
      SNode *copy = nullptr;
      ASSERT_EQ(0, nodesCloneNode(reinterpret_cast<SNode *>(column), &copy));
      if (i < 2) {
        ASSERT_EQ(0, nodesListMakeStrictAppend(&scan->scan.pScanCols, copy));
      } else {
        auto *aligned = reinterpret_cast<SColumnNode *>(copy);
        aligned->alignMethod = ALIGN_METHOD_PREV;
        aligned->alignHasSpan = GetParam();
        aligned->alignSpanValue = 8;
        aligned->alignSpanUnit = 's';
        ASSERT_EQ(0, nodesListMakeStrictAppend(&scan->pAlignCols, copy));
      }
    }
  }

  void TearDown() override {
    destroyOperator(op);
    nodesDestroyNode(reinterpret_cast<SNode *>(scan));
  }

  SVirtualScanPhysiNode *scan = nullptr;
  SOperatorInfo         *op = nullptr;
  SExecTaskInfo          task{};
};

TEST_P(VtbTimeAlignLifetimeTest, CreateResetDestroyReleasesGeneratedExpressions) {
  // Exercise real expression construction and teardown; LSan detects detached AST owners.
  ASSERT_EQ(0, createVirtualTableMergeOperatorInfo(nullptr, 0, scan, &task, &op));
  ASSERT_NE(nullptr, op);
  ASSERT_NE(nullptr, op->fpSet.resetStateFn);
  EXPECT_EQ(0, op->fpSet.resetStateFn(op));
}

INSTANTIATE_TEST_SUITE_P(WithAndWithoutDuration, VtbTimeAlignLifetimeTest, testing::Bool());

TEST(VtbScanRedeployCheckTest, NoPendingRedeployReturnsNeedRedeploy) {
  RedeployCheckHarness h;
  EXPECT_EQ(h.runtime.vtableDeployInfo.redeployStartMs, 0);
  EXPECT_EQ(virtualTableScanCheckNeedRedeploy(&h.op), TSDB_CODE_STREAM_VTABLE_NEED_REDEPLOY);
}

TEST(VtbScanRedeployCheckTest, WithinDeadlineKeepsRetryingNeedRedeploy) {
  RedeployCheckHarness h;
  atomic_store_64(&h.runtime.vtableDeployInfo.redeployStartMs, taosGetMonoTimestampMs() - 1000);
  EXPECT_EQ(virtualTableScanCheckNeedRedeploy(&h.op), TSDB_CODE_STREAM_VTABLE_NEED_REDEPLOY);
}

TEST(VtbScanRedeployCheckTest, PastDeadlineReturnsRedeployTimeout) {
  RedeployCheckHarness h;
  atomic_store_64(&h.runtime.vtableDeployInfo.redeployStartMs, taosGetMonoTimestampMs() - 61000);
  EXPECT_EQ(virtualTableScanCheckNeedRedeploy(&h.op), TSDB_CODE_STREAM_VTABLE_REDEPLOY_TIMEOUT);
}

TEST(VtbScanRedeployCheckTest, ArrivedResponseClearsRedeployState) {
  RedeployCheckHarness h;

  h.dynInfo.vtbScan.existOrgTbVg =
      taosHashInit(1, taosGetDefaultHashFunction(TSDB_DATA_TYPE_INT), true, HASH_ENTRY_LOCK);
  ASSERT_NE(h.dynInfo.vtbScan.existOrgTbVg, nullptr);

  SArray *pVgList = taosArrayInit(1, sizeof(SStreamTaskAddr));
  ASSERT_NE(pVgList, nullptr);
  SStreamTaskAddr addr = {1, 7};
  ASSERT_NE(taosArrayPush(pVgList, &addr), nullptr);
  atomic_store_ptr(&h.runtime.vtableDeployInfo.addedVgInfo, pVgList);
  atomic_store_64(&h.runtime.vtableDeployInfo.redeployStartMs, taosGetMonoTimestampMs() - 61000);
  h.dynInfo.vtbScan.needRedeploy = true;

  EXPECT_EQ(virtualTableScanCheckNeedRedeploy(&h.op), TSDB_CODE_SUCCESS);
  EXPECT_FALSE(h.dynInfo.vtbScan.needRedeploy);
  EXPECT_EQ(atomic_load_64(&h.runtime.vtableDeployInfo.redeployStartMs), 0);
  // the consumed response array is owned (and destroyed) by the check itself
  EXPECT_EQ(atomic_load_ptr(&h.runtime.vtableDeployInfo.addedVgInfo), nullptr);
  EXPECT_NE(h.dynInfo.vtbScan.newAddedVgInfo, nullptr);
  EXPECT_NE(taosHashGet(h.dynInfo.vtbScan.existOrgTbVg, &addr.nodeId, sizeof(addr.nodeId)), nullptr);
}

TEST(VtbScanProcessOrgTbVgTest, PublishesNewVgIdsForDeploy) {
  RedeployCheckHarness h;
  ASSERT_TRUE(initVgSets(&h, {1}, {1, 2}));
  h.dynInfo.vtbScan.uid = 0x1234;
  h.dynInfo.vtbScan.suid = 0x5678;
  h.dynInfo.vtbScan.dynTbUid = 0x9abc;

  EXPECT_EQ(processOrgTbVg(&h.dynInfo.vtbScan, &h.taskInfo, 7), TSDB_CODE_STREAM_VTABLE_NEED_REDEPLOY);

  SArray *pAddVgIds = static_cast<SArray *>(atomic_load_ptr(&h.runtime.vtableDeployInfo.addVgIds));
  ASSERT_NE(pAddVgIds, nullptr);
  ASSERT_EQ(static_cast<int32_t>(taosArrayGetSize(pAddVgIds)), 1);
  EXPECT_EQ(*(int32_t *)taosArrayGet(pAddVgIds, 0), 2);
  EXPECT_TRUE(h.dynInfo.vtbScan.needRedeploy);
  EXPECT_EQ(h.dynInfo.vtbScan.rversion, 7);
  EXPECT_EQ(static_cast<int32_t>(taosHashGetSize(h.dynInfo.vtbScan.curOrgTbVg)), 0);
  EXPECT_EQ(atomic_load_8(&h.vtableDeployFlag), 1);
  EXPECT_EQ(atomic_load_64(&h.runtime.vtableDeployInfo.uid), (int64_t)0x1234);
  EXPECT_NE(atomic_load_64(&h.runtime.vtableDeployInfo.redeployStartMs), 0);
}

TEST(VtbScanProcessOrgTbVgTest, SuperTableDeployUsesScanPlanUid) {
  for (uint64_t childUid : {0ULL, 0x1234ULL, 0x5678ULL}) {
    SCOPED_TRACE(childUid);
    RedeployCheckHarness h;
    ASSERT_TRUE(initVgSets(&h, {1}, {1, 2}));
    h.dynInfo.vtbScan.isSuperTable = true;
    h.dynInfo.vtbScan.suid = 0x9abc;
    h.dynInfo.vtbScan.dynTbUid = childUid;

    EXPECT_EQ(processOrgTbVg(&h.dynInfo.vtbScan, &h.taskInfo, 7), TSDB_CODE_STREAM_VTABLE_NEED_REDEPLOY);
    EXPECT_EQ(atomic_load_64(&h.runtime.vtableDeployInfo.uid), static_cast<int64_t>(h.dynInfo.vtbScan.suid));
    EXPECT_EQ(h.dynInfo.vtbScan.dynTbUid, childUid);
  }
}

TEST(VtbScanProcessOrgTbVgTest, ReleasesScratchListWhileDeployRequestPending) {
  RedeployCheckHarness h;
  ASSERT_TRUE(initVgSets(&h, {1}, {1, 2}));

  SArray *pInFlight = taosArrayInit(1, sizeof(int32_t));
  ASSERT_NE(pInFlight, nullptr);
  int32_t pendingVg = 1;
  ASSERT_NE(taosArrayPush(pInFlight, &pendingVg), nullptr);
  atomic_store_ptr(&h.runtime.vtableDeployInfo.addVgIds, pInFlight);

  // The list a deploy request still in flight already carries is left alone, and the scratch list
  // built for this rversion is released instead of leaked (ASAN/LSAN catches a regression here).
  EXPECT_EQ(processOrgTbVg(&h.dynInfo.vtbScan, &h.taskInfo, 3), TSDB_CODE_STREAM_VTABLE_NEED_REDEPLOY);
  EXPECT_EQ(static_cast<SArray *>(atomic_load_ptr(&h.runtime.vtableDeployInfo.addVgIds)), pInFlight);
  EXPECT_EQ(static_cast<int32_t>(taosArrayGetSize(pInFlight)), 1);
  EXPECT_EQ(*(int32_t *)taosArrayGet(pInFlight, 0), 1);
  // existOrgTbVg is the baseline the next rversion diff re-reports against, so it must not absorb the
  // vgroups of the dropped list.
  EXPECT_EQ(static_cast<int32_t>(taosHashGetSize(h.dynInfo.vtbScan.existOrgTbVg)), 1);
  EXPECT_EQ(static_cast<int32_t>(taosHashGetSize(h.dynInfo.vtbScan.curOrgTbVg)), 0);
}

TEST(VtbScanProcessOrgTbVgTest, NoNewVgroupLeavesDeployStateUntouched) {
  RedeployCheckHarness h;
  ASSERT_TRUE(initVgSets(&h, {1, 2}, {1, 2}));

  EXPECT_EQ(processOrgTbVg(&h.dynInfo.vtbScan, &h.taskInfo, 5), TSDB_CODE_SUCCESS);

  EXPECT_EQ(atomic_load_ptr(&h.runtime.vtableDeployInfo.addVgIds), nullptr);
  EXPECT_FALSE(h.dynInfo.vtbScan.needRedeploy);
  EXPECT_EQ(h.dynInfo.vtbScan.rversion, 0);
  EXPECT_EQ(atomic_load_8(&h.vtableDeployFlag), 0);
  EXPECT_EQ(static_cast<int32_t>(taosHashGetSize(h.dynInfo.vtbScan.curOrgTbVg)), 2);
}

TEST(VtbScanPartitionTest, ReopenUsesGroupBoundAfterReset) {
  RedeployCheckHarness h;
  SDynQueryCtrlPhysiNode plan{};
  plan.dynTbname = true;
  h.op.pPhyNode = &plan;
  h.dynInfo.vtbScan.isSuperTable = true;
  h.runtime.funcInfo.pStreamPartColVals = taosArrayInit(2, sizeof(SStreamGroupValue));
  ASSERT_NE(h.runtime.funcInfo.pStreamPartColVals, nullptr);
  SStreamGroupValue other{};
  other.uid = 0x9999;
  ASSERT_NE(taosArrayPush(h.runtime.funcInfo.pStreamPartColVals, &other), nullptr);
  SStreamGroupValue table{};
  table.isTbname = true;
  ASSERT_NE(taosArrayPush(h.runtime.funcInfo.pStreamPartColVals, &table), nullptr);

  h.op.fpSet._openFn = [](SOperatorInfo *op) -> int32_t {
    auto *dyn = static_cast<SDynQueryCtrlOperatorInfo *>(op->info);
    auto *group = static_cast<SStreamGroupValue *>(
        taosArrayGet(op->pTaskInfo->pStreamRuntimeInfo->funcInfo.pStreamPartColVals, 1));
    // The real open builds child/source maps using this UID.
    EXPECT_EQ(dyn->vtbScan.dynTbUid, group->uid);
    OPTR_SET_OPENED(op);
    return TSDB_CODE_SUCCESS;
  };

  // Simulate reset observing the old group, then Runner binding another group.
  // Revisit both children across windows, including reopening the same child.
  for (uint64_t uid : {0x1234ULL, 0x5678ULL, 0x5678ULL, 0x1234ULL}) {
    SCOPED_TRACE(uid);
    auto *group = static_cast<SStreamGroupValue *>(taosArrayGet(h.runtime.funcInfo.pStreamPartColVals, 1));
    group->uid = uid;
    h.op.status = OP_NOT_OPENED;
    SSDataBlock *result = nullptr;
    ASSERT_EQ(vtbScanNext(&h.op, &result), TSDB_CODE_SUCCESS);
    EXPECT_EQ(h.dynInfo.vtbScan.dynTbUid, uid);
    EXPECT_EQ(result, nullptr);
  }
}

TEST(TimeAlignBoundaryStage, SeedsCarryValuesWithoutPublishingBoundaryRows) {
  ASSERT_EQ(0, fmFuncMgtInit());
  SExecTaskInfo task{};
  for (int8_t order : {TSDB_ORDER_ASC, TSDB_ORDER_DESC}) {
    for (int span : {0, 5, 20}) {
      SCOPED_TRACE(::testing::Message() << "order=" << +order << " span=" << span);
      SAlignStageCol cols[2]{};
      for (int i = 0; i < 2; ++i) {
        cols[i].srcSlotId = 1;
        cols[i].outSlotId = i + 2;
        cols[i].method = i == 0 ? ALIGN_METHOD_PREV : ALIGN_METHOD_NEXT;
        cols[i].type.type = TSDB_DATA_TYPE_INT;
        cols[i].type.bytes = sizeof(int32_t);
        cols[i].hasSpan = span != 0;
        cols[i].spanValue = span;
        cols[i].spanUnit = TIME_UNIT_MILLISECOND;
      }
      SAlignStage* rawStage = nullptr;
      ASSERT_EQ(0, alignStageCreate(&rawStage, cols, 2, 0, 0, nullptr, true, order, &task));
      std::unique_ptr<SAlignStage, decltype(&alignStageDestroy)> stage(rawStage, alignStageDestroy);
      SSDataBlock* raw = nullptr;
      ASSERT_EQ(0, createDataBlock(&raw));
      std::unique_ptr<SSDataBlock, decltype(&blockDataDestroy)> block(raw, blockDataDestroy);
      for (int i = 0; i < 4; ++i) {
        auto col = createColumnInfoData(i == 0 ? TSDB_DATA_TYPE_TIMESTAMP : TSDB_DATA_TYPE_INT,
                                        i == 0 ? sizeof(int64_t) : sizeof(int32_t), i + 1);
        ASSERT_EQ(0, blockDataAppendColInfo(raw, &col));
      }
      ASSERT_EQ(0, blockDataEnsureCapacity(raw, 2));
      auto column = [](SSDataBlock* b, int slot) {
        return static_cast<SColumnInfoData*>(taosArrayGet(b->pDataBlock, slot));
      };
      auto setRow = [&](int row, int64_t ts, bool missing) {
        int value = static_cast<int>(ts);
        ASSERT_EQ(0, colDataSetVal(column(raw, 0), row, reinterpret_cast<char*>(&ts), false));
        ASSERT_EQ(0, colDataSetVal(column(raw, 1), row, reinterpret_cast<char*>(&value), missing));
        colDataSetNULL(column(raw, 2), row);
        colDataSetNULL(column(raw, 3), row);
      };
      bool asc = order == TSDB_ORDER_ASC;
      raw->info.rows = 2;
      setRow(0, asc ? 70 : 130, false);
      setRow(1, asc ? 90 : 110, false);
      ASSERT_EQ(0, alignStageSeedForward(rawStage, 42, 0, raw));
      raw->info.rows = 1;
      setRow(0, 100, true);
      SSDataBlock* ready = nullptr;
      ASSERT_EQ(0, alignStageFeed(rawStage, 42, 0, raw, &ready));
      ASSERT_EQ(nullptr, ready);
      ASSERT_TRUE(alignStageSeriesHasPending(rawStage, 42));
      raw->info.rows = 2;
      setRow(0, asc ? 110 : 90, false);
      setRow(1, asc ? 130 : 70, false);
      ASSERT_EQ(0, alignStageResolvePending(rawStage, 42, 0, raw));
      ASSERT_EQ(0, alignStageFlushSeries(rawStage, 42, &ready));
      ASSERT_NE(nullptr, ready);
      ASSERT_EQ(1, ready->info.rows);
      EXPECT_EQ(100, *reinterpret_cast<int64_t*>(colDataGetData(column(ready, 0), 0)));
      for (int slot : {2, 3}) {
        auto* out = column(ready, slot);
        EXPECT_EQ(span == 5, colDataIsNull_s(out, 0));
        if (span != 5) EXPECT_EQ(slot == 2 ? 90 : 110, *reinterpret_cast<int*>(colDataGetData(out, 0)));
      }
      ASSERT_EQ(0, alignStageFlushNext(rawStage, &ready));
      EXPECT_EQ(nullptr, ready);
    }
  }
}

TEST(VtbScanSourceSlotTest, PrunedScanUsesCarriedSlotRegardlessOfOutputWidth) {
  // Full-layout schedules keep position == vtable slot id whatever the column
  // metadata says (the carried slot is not consulted at all).
  EXPECT_EQ(3, virtualScanTestResolveSourceSlot(false, 3, 42));
  EXPECT_EQ(3, virtualScanTestResolveSourceSlot(false, 3, -1));
  // A pruned scan trusts any positive carried slot. It is a vtable slot id
  // (a dataSlotMap key), so it may be larger than the number of output
  // columns when the projection is sparse.
  EXPECT_EQ(3, virtualScanTestResolveSourceSlot(true, 1, 3));
  EXPECT_EQ(500, virtualScanTestResolveSourceSlot(true, 1, 500));
  EXPECT_EQ(0, virtualScanTestResolveSourceSlot(true, 0, 9));
  // Non-positive carriers mean "no slot information": use the source
  // position. Type/identity are decided by the dataSlotMap target.
  EXPECT_EQ(1, virtualScanTestResolveSourceSlot(true, 1, 0));
  EXPECT_EQ(1, virtualScanTestResolveSourceSlot(true, 1, -2));
}

TEST(VtbScanSourceSlotTest, CompatibleCheckUsesTypeAwareWidthRules) {
  // Variable-length source columns carry the source table's defined width
  // while the destination uses the vtable width; a mismatch must not drop the
  // whole column.
  EXPECT_TRUE(virtualScanTestColumnCompatible(TSDB_DATA_TYPE_VARCHAR, 1024, 0, 0, TSDB_DATA_TYPE_VARCHAR, 64, 0, 0));
  EXPECT_TRUE(virtualScanTestColumnCompatible(TSDB_DATA_TYPE_VARCHAR, 64, 0, 0, TSDB_DATA_TYPE_VARCHAR, 1024, 0, 0));
  EXPECT_TRUE(virtualScanTestColumnCompatible(TSDB_DATA_TYPE_NCHAR, 1024, 0, 0, TSDB_DATA_TYPE_NCHAR, 64, 0, 0));

  // Fixed-length widths still have to match.
  EXPECT_FALSE(virtualScanTestColumnCompatible(TSDB_DATA_TYPE_INT, 8, 0, 0, TSDB_DATA_TYPE_INT, 4, 0, 0));

  // Decimals compare precision/scale even when type and bytes agree.
  EXPECT_TRUE(virtualScanTestColumnCompatible(TSDB_DATA_TYPE_DECIMAL64, 8, 18, 2, TSDB_DATA_TYPE_DECIMAL64, 8, 18, 2));
  EXPECT_FALSE(virtualScanTestColumnCompatible(TSDB_DATA_TYPE_DECIMAL64, 8, 18, 2, TSDB_DATA_TYPE_DECIMAL64, 8, 18, 3));
  EXPECT_FALSE(virtualScanTestColumnCompatible(TSDB_DATA_TYPE_DECIMAL64, 8, 18, 2, TSDB_DATA_TYPE_DECIMAL64, 8, 10, 2));

  // The 128-bit DECIMAL variant follows the same precision/scale rule.
  EXPECT_TRUE(virtualScanTestColumnCompatible(TSDB_DATA_TYPE_DECIMAL, 16, 38, 4, TSDB_DATA_TYPE_DECIMAL, 16, 38, 4));
  EXPECT_FALSE(virtualScanTestColumnCompatible(TSDB_DATA_TYPE_DECIMAL, 16, 38, 4, TSDB_DATA_TYPE_DECIMAL, 16, 38, 5));
  EXPECT_FALSE(virtualScanTestColumnCompatible(TSDB_DATA_TYPE_DECIMAL, 16, 38, 4, TSDB_DATA_TYPE_DECIMAL, 16, 20, 4));

  // Different element types are never compatible.
  EXPECT_FALSE(virtualScanTestColumnCompatible(TSDB_DATA_TYPE_INT, 4, 0, 0, TSDB_DATA_TYPE_DOUBLE, 8, 0, 0));
}

namespace {
// Runs one source column through the real dataSlotMap path with a single map
// entry spec (key -> target offsets) and reports destination values.
int32_t mergeOneColumn(int32_t blockId, int32_t columnIndex, int32_t carriedSlot, int8_t sourceType,
                       int32_t sourceBytes, int32_t value, int32_t destCount, const int8_t *destTypes,
                       std::initializer_list<int32_t> keys, std::initializer_list<int32_t> counts,
                       std::initializer_list<int32_t> targets, int32_t *out, int32_t *mismatches) {
  std::vector<int32_t> keyVec(keys);
  std::vector<int32_t> countVec(counts);
  std::vector<int32_t> targetVec(targets);
  std::vector<int32_t> offsets(keyVec.size(), 0);
  for (size_t i = 1; i < offsets.size(); ++i) offsets[i] = offsets[i - 1] + countVec[i - 1];
  return virtualScanTestMergeColumn(blockId, columnIndex, carriedSlot, sourceType, sourceBytes, value, destCount,
                                    destTypes, (int32_t)keyVec.size(), keyVec.data(), offsets.data(),
                                    countVec.data(), targetVec.data(), out, mismatches);
}
}  // namespace

TEST(VtbScanSourceSlotTest, PrunedMergeUsesRealDataSlotMapTargets) {
  const int8_t types[6] = {TSDB_DATA_TYPE_TIMESTAMP, TSDB_DATA_TYPE_INT, TSDB_DATA_TYPE_INT,
                           TSDB_DATA_TYPE_INT,       TSDB_DATA_TYPE_INT, TSDB_DATA_TYPE_INT};
  int32_t      out[6] = {0};
  int32_t      mismatches = 0;

  // The carried slot is a dataSlotMap key (3) whose real destination is index
  // 1, not index 3: the value must land in the mapped target only.
  ASSERT_EQ(0, mergeOneColumn(7, 1, 3, TSDB_DATA_TYPE_INT, 4, 42, 6, types, {3}, {1}, {1}, out, &mismatches));
  EXPECT_EQ(42, out[1]);
  EXPECT_EQ(0, out[0]);
  EXPECT_EQ(0, out[2]);
  EXPECT_EQ(0, out[3]);
  EXPECT_EQ(0, mismatches);

  // Same-type column whose key maps to a farther target still follows the map.
  std::fill(out, out + 6, 0);
  ASSERT_EQ(0, mergeOneColumn(7, 1, 5, TSDB_DATA_TYPE_INT, 4, 7, 6, types, {5}, {1}, {2}, out, &mismatches));
  EXPECT_EQ(7, out[2]);
  EXPECT_EQ(0, out[1]);

  // One key with several compatible targets dispatches the value to each.
  std::fill(out, out + 6, 0);
  ASSERT_EQ(0, mergeOneColumn(7, 1, 2, TSDB_DATA_TYPE_INT, 4, 9, 6, types, {2}, {2}, {1, 3}, out, &mismatches));
  EXPECT_EQ(0, out[0]);
  EXPECT_EQ(9, out[1]);
  EXPECT_EQ(0, out[2]);
  EXPECT_EQ(9, out[3]);
}

TEST(VtbScanSourceSlotTest, PrunedMergeDropsMismatchedTargetsAndFallsBack) {
  const int8_t types[6] = {TSDB_DATA_TYPE_TIMESTAMP, TSDB_DATA_TYPE_INT, TSDB_DATA_TYPE_DOUBLE,
                           TSDB_DATA_TYPE_INT,       TSDB_DATA_TYPE_INT, TSDB_DATA_TYPE_INT};
  int32_t      out[6] = {0};
  int32_t      mismatches = 0;

  // Type mismatch: the map target is DOUBLE while the source is INT. The value
  // is dropped and counted instead of being written into the wrong column.
  ASSERT_EQ(0, mergeOneColumn(7, 1, 2, TSDB_DATA_TYPE_INT, 4, 42, 6, types, {2}, {1}, {2}, out, &mismatches));
  for (int32_t i = 0; i < 6; ++i) EXPECT_EQ(0, out[i]) << i;
  EXPECT_EQ(1, mismatches);

  // Carried key 3 maps to target 2 (DOUBLE) while the source is INT; the
  // carried slot's own destination 3 (INT) must stay untouched as well. This
  // is the case that distinguishes "validate the real target" from the old
  // "validate pOut[lookupSlot]" defect.
  std::fill(out, out + 6, 0);
  mismatches = 0;
  ASSERT_EQ(0, mergeOneColumn(7, 1, 3, TSDB_DATA_TYPE_INT, 4, 42, 6, types, {3}, {1}, {2}, out, &mismatches));
  for (int32_t i = 0; i < 6; ++i) EXPECT_EQ(0, out[i]) << i;
  EXPECT_EQ(1, mismatches);

  // Width mismatch for the same type is also refused.
  mismatches = 0;
  const int8_t intOnly[6] = {TSDB_DATA_TYPE_TIMESTAMP, TSDB_DATA_TYPE_INT, TSDB_DATA_TYPE_INT,
                             TSDB_DATA_TYPE_INT,       TSDB_DATA_TYPE_INT, TSDB_DATA_TYPE_INT};
  ASSERT_EQ(0, mergeOneColumn(7, 1, 2, TSDB_DATA_TYPE_INT, 8, 42, 6, intOnly, {2}, {1}, {1}, out, &mismatches));
  for (int32_t i = 0; i < 6; ++i) EXPECT_EQ(0, out[i]) << i;
  EXPECT_EQ(1, mismatches);

  // Map miss for a valid carried slot is authoritative: there is no
  // positional fallback (that could overwrite a same-type column), so the
  // value is dropped and the caller sees NOT_FOUND.
  mismatches = 0;
  std::fill(out, out + 6, 0);
  ASSERT_EQ(TSDB_CODE_NOT_FOUND,
            mergeOneColumn(7, 1, 4, TSDB_DATA_TYPE_INT, 4, 42, 6, intOnly, {1}, {1}, {3}, out, &mismatches));
  for (int32_t i = 0; i < 6; ++i) EXPECT_EQ(0, out[i]) << i;
  EXPECT_EQ(0, mismatches);

  // Sparse projection: the carried vtable slot id (500) is larger than the
  // number of output columns (3); the map lookup must still use it.
  const int8_t sparse[3] = {TSDB_DATA_TYPE_TIMESTAMP, TSDB_DATA_TYPE_INT, TSDB_DATA_TYPE_INT};
  int32_t      sparseOut[3] = {0};
  mismatches = 0;
  ASSERT_EQ(0, mergeOneColumn(7, 1, 500, TSDB_DATA_TYPE_INT, 4, 42, 3, sparse, {500}, {1}, {2}, sparseOut,
                              &mismatches));
  EXPECT_EQ(0, sparseOut[0]);
  EXPECT_EQ(0, sparseOut[1]);
  EXPECT_EQ(42, sparseOut[2]);
  EXPECT_EQ(0, mismatches);

  // No mapping for either the carried slot or the position: the caller is
  // told, nothing is written.
  std::fill(out, out + 6, 0);
  mismatches = 0;
  ASSERT_EQ(TSDB_CODE_NOT_FOUND,
            mergeOneColumn(7, 1, 4, TSDB_DATA_TYPE_INT, 4, 42, 6, intOnly, {5}, {1}, {0}, out, &mismatches));
  for (int32_t i = 0; i < 6; ++i) EXPECT_EQ(0, out[i]) << i;
}
