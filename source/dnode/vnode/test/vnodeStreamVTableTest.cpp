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

// Unit tests for the small leaf helpers in vnodeStreamVTable.c that have
// previously been exercised only as part of the full streamBatchFanoutDrain
// fan-out path. The helpers were de-static'd and forward-declared in
// vnodeStreamVTable.h so the test binary can invoke them without going through
// SVnode/RPC machinery.

#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdarg>
#include <cstdlib>
#include <cstring>
#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <tuple>
#include <unordered_map>
#include <vector>

#include "functionMgt.h"
#include "meta.h"
#include "query.h"
#include "scalar.h"
#include "streamMsg.h"
#include "streamReader.h"
#include "stub.h"
#include "tarray.h"
#include "tdatablock.h"
#include "thash.h"
#include "tudf.h"
#include "vnodeInt.h"
#include "vnodeStreamVTable.h"

extern "C" int32_t vnodeStreamTestRemoveVtableMember(SStreamTriggerReaderInfo *reader, int64_t uid, int64_t version);
extern "C" int32_t walRollImpl(SWal *pWal);

// Stub: dmNotifyHdl is defined in mgmt_dnode which is not linked in this unit
// test binary. Provide a minimal definition so the vnode object files resolve.
#include "monitor.h"
SDmNotifyHandle dmNotifyHdl = {0};

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

namespace {

SStreamVTableInfoCache *makeEmptyCache() {
  auto *pCache = (SStreamVTableInfoCache *)taosMemoryCalloc(1, sizeof(SStreamVTableInfoCache));
  if (pCache == nullptr) return nullptr;
  pCache->tblRefCache = taosHashInit(16, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY),
                                     false, HASH_NO_LOCK);
  return pCache;
}

void freeCache(SStreamVTableInfoCache *pCache) {
  if (pCache == nullptr) return;
  if (pCache->tblRefCache != nullptr) {
    // Free any tagData payloads we cached during the test.
    void   *p   = nullptr;
    int32_t it  = 0;
    while ((p = taosHashIterate(pCache->tblRefCache, p)) != nullptr) {
      auto *item = (SVTableRefResolveRspItem *)p;
      if (item->tagData != nullptr) taosMemoryFree(item->tagData);
      if (item->nextRef.tagCondJson != nullptr) taosMemoryFree(item->nextRef.tagCondJson);
    }
    (void)it;
    taosHashCleanup(pCache->tblRefCache);
  }
  taosMemoryFree(pCache);
}

SResolveWorkItem mkWorkItem(const char *db, const char *tb, const char *col, int8_t kind = 0) {
  SResolveWorkItem w{};
  w.kind = kind;
  std::snprintf(w.refDbName,    TSDB_DB_NAME_LEN,    "%s", db);
  std::snprintf(w.refTableName, TSDB_TABLE_NAME_LEN, "%s", tb);
  std::snprintf(w.refColName,   TSDB_COL_NAME_LEN,   "%s", col);
  return w;
}

SNode *makeStreamRangePlaceholder(const char *name, int32_t layerIndex = -1) {
  const int32_t funcId = fmGetFuncId(name);
  EXPECT_GE(funcId, 0);
  SFunctionNode *func = nullptr;
  EXPECT_EQ(TSDB_CODE_SUCCESS, nodesMakeNode(QUERY_NODE_FUNCTION, reinterpret_cast<SNode **>(&func)));
  if (func == nullptr) return nullptr;
  func->funcId = funcId;
  func->funcType = fmGetFuncTypeFromId(funcId);
  func->node.resType.type = TSDB_DATA_TYPE_TIMESTAMP;
  func->node.resType.bytes = sizeof(int64_t);

  SValueNode *result = nullptr;
  EXPECT_EQ(TSDB_CODE_SUCCESS, nodesMakeNode(QUERY_NODE_VALUE, reinterpret_cast<SNode **>(&result)));
  if (result == nullptr) {
    nodesDestroyNode(reinterpret_cast<SNode *>(func));
    return nullptr;
  }
  result->node.resType = func->node.resType;
  EXPECT_EQ(TSDB_CODE_SUCCESS, nodesListMakeStrictAppend(&func->pParameterList, reinterpret_cast<SNode *>(result)));
  if (layerIndex >= 0) {
    SValueNode *layer = nullptr;
    EXPECT_EQ(TSDB_CODE_SUCCESS, nodesMakeNode(QUERY_NODE_VALUE, reinterpret_cast<SNode **>(&layer)));
    if (layer == nullptr) {
      nodesDestroyNode(reinterpret_cast<SNode *>(func));
      return nullptr;
    }
    layer->node.resType.type = TSDB_DATA_TYPE_INT;
    layer->node.resType.bytes = sizeof(int32_t);
    layer->datum.i = layerIndex;
    EXPECT_EQ(TSDB_CODE_SUCCESS, nodesListMakeStrictAppend(&func->pParameterList, reinterpret_cast<SNode *>(layer)));
  }
  return reinterpret_cast<SNode *>(func);
}

SNode *makeStreamRangeBound(EOperatorType opType, const char *placeholder, int32_t layerIndex = -1) {
  SColumnNode *column = nullptr;
  EXPECT_EQ(TSDB_CODE_SUCCESS, nodesMakeNode(QUERY_NODE_COLUMN, reinterpret_cast<SNode **>(&column)));
  if (column == nullptr) return nullptr;
  column->node.resType.type = TSDB_DATA_TYPE_TIMESTAMP;
  column->node.resType.bytes = sizeof(int64_t);
  column->colId = PRIMARYKEY_TIMESTAMP_COL_ID;

  SOperatorNode *op = nullptr;
  EXPECT_EQ(TSDB_CODE_SUCCESS, nodesMakeNode(QUERY_NODE_OPERATOR, reinterpret_cast<SNode **>(&op)));
  if (op == nullptr) {
    nodesDestroyNode(reinterpret_cast<SNode *>(column));
    return nullptr;
  }
  op->node.resType.type = TSDB_DATA_TYPE_BOOL;
  op->node.resType.bytes = sizeof(bool);
  op->opType = opType;
  op->pLeft = reinterpret_cast<SNode *>(column);
  op->pRight = makeStreamRangePlaceholder(placeholder, layerIndex);
  if (op->pRight == nullptr) {
    nodesDestroyNode(reinterpret_cast<SNode *>(op));
    return nullptr;
  }
  return reinterpret_cast<SNode *>(op);
}

void setNodeGroupReadRange(SStreamRuntimeFuncInfo *runtime, int32_t index, int64_t gid, int64_t firstStart,
                           int64_t lastEnd) {
  auto *read = static_cast<SSTriggerGroupReadInfo *>(taosArrayGet(runtime->curGrpRead, index));
  ASSERT_NE(nullptr, read);
  read->gid = gid;
  read->firstParam.wstart = firstStart;
  read->lastParam.wend = lastEnd;
}

void appendNodeGroupRangeContext(SStreamRuntimeFuncInfo *runtime, int64_t gid, int32_t readInfoIndex, int64_t start,
                                 int64_t end) {
  if (runtime->pContextPolicy == nullptr) {
    runtime->pContextPolicy = static_cast<SStreamContextPolicy *>(taosMemoryCalloc(1, sizeof(SStreamContextPolicy)));
    ASSERT_NE(nullptr, runtime->pContextPolicy);
    runtime->pContextPolicy->pEntries = taosArrayInit(2, sizeof(SStreamContextPolicyEntry));
    ASSERT_NE(nullptr, runtime->pContextPolicy->pEntries);
  }
  SStreamContextPolicyEntry policy = {};
  policy.gid = gid;
  policy.paramIndex = readInfoIndex;
  policy.contextPolicy = STREAM_CONTEXT_POLICY_ANCESTOR;
  ASSERT_NE(nullptr, taosArrayPush(runtime->pContextPolicy->pEntries, &policy));

  if (runtime->pAncestorContext == nullptr) {
    runtime->pAncestorContext =
        static_cast<SStreamAncestorContext *>(taosMemoryCalloc(1, sizeof(SStreamAncestorContext)));
    ASSERT_NE(nullptr, runtime->pAncestorContext);
    runtime->pAncestorContext->pParamContexts = taosArrayInit(2, sizeof(SStreamAncestorParamContext));
    runtime->pAncestorContext->pReadScopeBindings = taosArrayInit(2, sizeof(SStreamReadScopeBinding));
    ASSERT_NE(nullptr, runtime->pAncestorContext->pParamContexts);
    ASSERT_NE(nullptr, runtime->pAncestorContext->pReadScopeBindings);
  }
  SStreamAncestorParamContext context = {};
  context.paramIndex = readInfoIndex;
  context.leafIdentity.gid = gid;
  context.leafIdentity.triggerType = WINDOW_TYPE_COUNT;
  context.leafIdentity.lineage.pScopes = taosArrayInit(1, sizeof(SScopeInstanceId));
  ASSERT_NE(nullptr, context.leafIdentity.lineage.pScopes);
  SScopeInstanceId scope = {};
  scope.layerIndex = 0;
  scope.triggerType = WINDOW_TYPE_INTERVAL;
  scope.openingTs = start;
  scope.nativeDiscriminator = gid;
  ASSERT_NE(nullptr, taosArrayPush(context.leafIdentity.lineage.pScopes, &scope));
  context.pSnapshots = taosArrayInit(1, sizeof(SWindowAncestorSnapshot));
  ASSERT_NE(nullptr, context.pSnapshots);
  SWindowAncestorSnapshot snapshot = {};
  snapshot.layerIndex = 0;
  snapshot.triggerType = WINDOW_TYPE_INTERVAL;
  snapshot.placeholderMask = PLACE_HOLDER_WSTART | PLACE_HOLDER_WEND;
  snapshot.values.window.start = start;
  snapshot.values.window.end = end;
  ASSERT_NE(nullptr, taosArrayPush(context.pSnapshots, &snapshot));
  ASSERT_NE(nullptr, taosArrayPush(runtime->pAncestorContext->pParamContexts, &context));

  SStreamReadScopeBinding binding = {};
  binding.vgId = 7;
  binding.readInfoIndex = readInfoIndex;
  binding.scope.gid = gid;
  binding.scope.lineage.pScopes = taosArrayDup(context.leafIdentity.lineage.pScopes, nullptr);
  ASSERT_NE(nullptr, binding.scope.lineage.pScopes);
  ASSERT_NE(nullptr, taosArrayPush(runtime->pAncestorContext->pReadScopeBindings, &binding));
}

}  // namespace

class VnodeStreamVTableMetadataTest : public testing::Test {
 protected:
  void SetUp() override {
    readerInfo_.pTask = &task_;
    readerInfo_.storageApi.metaReaderFn.getTableEntryByVersionUid = [](SMetaReader *reader, int64_t, tb_uid_t uid) {
      return uid == 1 ? loadMeta(reader) : TSDB_CODE_PAR_TABLE_NOT_EXIST;
    };
    readerInfo_.storageApi.metaReaderFn.getTableEntryByUid = [](SMetaReader *reader, tb_uid_t uid) {
      return uid == 2 ? loadMeta(reader) : TSDB_CODE_PAR_TABLE_NOT_EXIST;
    };
    cids_ = taosArrayInit(1, sizeof(col_id_t));
    infos_ = taosArrayInit(3, sizeof(VTableInfo));
    result_.colMap = tSimpleHashInit(1, taosGetDefaultHashFunction(TSDB_DATA_TYPE_SMALLINT));
    ASSERT_NE(nullptr, cids_);
    ASSERT_NE(nullptr, infos_);
    ASSERT_NE(nullptr, result_.colMap);
    col_id_t cid = 2;
    ASSERT_NE(nullptr, taosArrayPush(cids_, &cid));
    item_.hasRef = true;
    item_.refType = 1;
    item_.tagCondJson = const_cast<char *>("resolved-series");
    item_.tagCondLen = strlen(item_.tagCondJson);
    SColResolveItem *item = &item_;
    ASSERT_EQ(0, tSimpleHashPut(result_.colMap, &cid, sizeof(cid), &item, sizeof(item)));
  }

  void TearDown() override {
    for (size_t index = 0; index < taosArrayGetSize(infos_); ++index) {
      auto *info = static_cast<VTableInfo *>(taosArrayGet(infos_, index));
      for (int32_t column = 0; column < info->cols.nCols; ++column) {
        taosMemoryFree(info->cols.pColRef[column].tagCondJson);
      }
      taosMemoryFree(info->cols.pColRef);
    }
    taosArrayDestroy(infos_);
    taosArrayDestroy(cids_);
    tSimpleHashCleanup(result_.colMap);
    tDecoderClear(&metaReader_.coder);
  }

  static int32_t loadMeta(SMetaReader *reader) {
    reader->me.name = const_cast<char *>("vtable");
    reader->me.colRef.version = 7;
    reader->me.colRef.nCols = 1;
    reader->me.colRef.pColRef = static_cast<SColRef *>(tDecoderMalloc(&reader->coder, sizeof(SColRef)));
    if (reader->me.colRef.pColRef == nullptr) return TSDB_CODE_OUT_OF_MEMORY;
    reader->me.colRef.pColRef[0].id = 2;
    return TSDB_CODE_SUCCESS;
  }

  int32_t fill(int64_t uid, SArray *cids) {
    return streamFillVTableInfoFromResolved(&vnode_, &readerInfo_, uid, 1, 1, cids, &result_, &metaReader_, infos_);
  }

  SVnode vnode_ = {};
  SStreamTask task_ = {};
  SStreamTriggerReaderInfo readerInfo_ = {};
  SMetaReader metaReader_ = {};
  SVTableResolveResult result_ = {};
  SColResolveItem item_ = {};
  SArray *cids_ = nullptr;
  SArray *infos_ = nullptr;
};

TEST_F(VnodeStreamVTableMetadataTest, TimeAlignIgnoresUnprojectedColumnOwnColumnAndTag) {
  readerInfo_.timeAlignConsumer = true;
  readerInfo_.requireLocalVtableRefs = true;
  item_.refType = 0;
  readerInfo_.storageApi.metaReaderFn.getTableEntryByVersionUid = [](SMetaReader *reader, int64_t, tb_uid_t uid) {
    reader->me = {};
    reader->me.name = const_cast<char *>("child");
    reader->me.type = TSDB_VIRTUAL_CHILD_TABLE;
    auto *ref = static_cast<SColRef *>(tDecoderMalloc(&reader->coder, sizeof(SColRef)));
    if (!ref) return TSDB_CODE_OUT_OF_MEMORY;
    *ref = {};
    ref->id = 3;
    ref->hasRef = true;
    tstrncpy(ref->refSourceName, "external", sizeof(ref->refSourceName));
    if (uid == 1) {
      reader->me.colRef.nCols = 1;
      reader->me.colRef.pColRef = ref;
    } else if (uid == 2) {
      reader->me.own.nOwnCols = 1;
      reader->me.own.pOwnColRefs = ref;
    } else {
      reader->me.colRef.nTagRefs = 1;
      reader->me.colRef.pTagRef = ref;
    }
    return TSDB_CODE_SUCCESS;
  };
  // This stream only requested cid 2; none of the three external references is projected.
  for (tb_uid_t uid : {1, 2, 3}) EXPECT_EQ(TSDB_CODE_SUCCESS, fill(uid, cids_));
  readerInfo_.tableType = TSDB_SUPER_TABLE;
  EXPECT_EQ(TSDB_CODE_SUCCESS, fill(2, cids_));  // A supertable cannot see the child's private column.
}

TEST_F(VnodeStreamVTableMetadataTest, TimeAlignPeriodChecksOnlyProjectedResolvedTerminals) {
  readerInfo_.requireLocalVtableRefs = true;
  *static_cast<col_id_t *>(taosArrayGet(cids_, 0)) = 3;
  // The local view resolves cid 2 to an external terminal; cid 3 stays local.
  EXPECT_EQ(TSDB_CODE_SUCCESS, fill(3, cids_));
  *static_cast<col_id_t *>(taosArrayGet(cids_, 0)) = 2;
  EXPECT_EQ(TSDB_CODE_STREAM_INVALID_TRIGGER, fill(3, cids_));
  item_.refType = 0;
  EXPECT_EQ(TSDB_CODE_SUCCESS, fill(3, cids_));
}

TEST_F(VnodeStreamVTableMetadataTest, MissingMetadataAfterDecoderReleaseUsesOwnedResolvedCondition) {
  ASSERT_EQ(TSDB_CODE_SUCCESS, fill(1, cids_));
  EXPECT_EQ(nullptr, metaReader_.coder.mList);
  ASSERT_EQ(TSDB_CODE_SUCCESS, fill(3, cids_));
  auto *info = static_cast<VTableInfo *>(taosArrayGet(infos_, 1));
  ASSERT_EQ(1, info->cols.nCols);
  EXPECT_EQ(0, info->cols.version);
  EXPECT_STREQ("resolved-series", info->cols.pColRef[0].tagCondJson);
}

TEST_F(VnodeStreamVTableMetadataTest, UidFallbackLoadsVersionAndAllColumnsAndReleasesDecoder) {
  ASSERT_EQ(TSDB_CODE_SUCCESS, fill(2, nullptr));
  auto *info = static_cast<VTableInfo *>(taosArrayGet(infos_, 0));
  ASSERT_EQ(1, info->cols.nCols);
  EXPECT_EQ(7, info->cols.version);
  EXPECT_STREQ("vtable", info->tbName);
  EXPECT_STREQ("resolved-series", info->cols.pColRef[0].tagCondJson);
  EXPECT_EQ(nullptr, metaReader_.coder.mList);
}

// nodesNodeToString() reports the SERIES condition length including the trailing NUL and the
// resolver keeps that length; a multi-layer virtual table without an own condition hits this
// fallback. The filled col ref must follow the direct-reference contract (NUL-free length),
// otherwise stStreamExtCanonicalizeJson rejects the registry identity and the stream cannot start.
TEST_F(VnodeStreamVTableMetadataTest, ResolvedTagConditionDropsTrailingNulFromLength) {
  item_.tagCondJson = const_cast<char *>("nul-terminated-series");
  item_.tagCondLen = (int32_t)(strlen(item_.tagCondJson) + 1);

  ASSERT_EQ(TSDB_CODE_SUCCESS, fill(3, cids_));
  auto *info = static_cast<VTableInfo *>(taosArrayGet(infos_, 0));
  ASSERT_EQ(1, info->cols.nCols);
  EXPECT_STREQ("nul-terminated-series", info->cols.pColRef[0].tagCondJson);
  EXPECT_EQ((int32_t)strlen("nul-terminated-series"), info->cols.pColRef[0].tagCondLen);
  EXPECT_EQ(nullptr, metaReader_.coder.mList);
}

TEST(VnodeStreamVTableHelpers, RejectsExternalWhereBeforeConditionIsDiscarded) {
  SColRef ref = {};
  ref.hasRef = true;
  ref.refType = 1;
  ref.filterCondJson = const_cast<char *>("external-filter");
  ref.filterCondLen = strlen(ref.filterCondJson);
  EXPECT_EQ(TSDB_CODE_OPS_NOT_SUPPORT, streamValidateVTableColRef(&ref));
  ref.filterCondLen = 0;
  EXPECT_EQ(TSDB_CODE_OPS_NOT_SUPPORT, streamValidateVTableColRef(&ref));
  ref.filterCondJson = nullptr;
  ref.filterCondLen = 1;
  EXPECT_EQ(TSDB_CODE_OPS_NOT_SUPPORT, streamValidateVTableColRef(&ref));
}

TEST(VnodeStreamVTableHelpers, AllowsExternalSeriesAndUnfilteredReferences) {
  SColRef ref = {};
  ref.hasRef = true;
  ref.refType = 1;
  EXPECT_EQ(TSDB_CODE_SUCCESS, streamValidateVTableColRef(&ref));
  ref.tagCondJson = const_cast<char *>("series-condition");
  ref.tagCondLen = strlen(ref.tagCondJson);
  EXPECT_EQ(TSDB_CODE_SUCCESS, streamValidateVTableColRef(&ref));
  ref.refType = 0;
  EXPECT_EQ(TSDB_CODE_SUCCESS, streamValidateVTableColRef(&ref));
  EXPECT_EQ(TSDB_CODE_SUCCESS, streamValidateVTableColRef(nullptr));
}

// ---------------------------------------------------------------------------
// tagValueEqual
// ---------------------------------------------------------------------------

TEST(VnodeStreamVTableHelpers, tagValueEqual_BothNullEqual) {
  EXPECT_TRUE(tagValueEqual(nullptr, nullptr));
}

TEST(VnodeStreamGroupReadTest, NodeBatchUnionsRawAndCalculatedReadRanges) {
  SStreamRuntimeFuncInfo runtime = {};
  runtime.isMultiGroupCalc = true;
  runtime.curGrpRead = taosArrayInit_s(sizeof(SSTriggerGroupReadInfo), 2);
  ASSERT_NE(nullptr, runtime.curGrpRead);
  auto *first = static_cast<SSTriggerGroupReadInfo *>(taosArrayGet(runtime.curGrpRead, 0));
  auto *second = static_cast<SSTriggerGroupReadInfo *>(taosArrayGet(runtime.curGrpRead, 1));
  ASSERT_NE(nullptr, first);
  ASSERT_NE(nullptr, second);
  setNodeGroupReadRange(&runtime, 0, 101, 1000, 1080);
  setNodeGroupReadRange(&runtime, 1, 202, 3000, 3050);
  appendNodeGroupRangeContext(&runtime, 101, 0, 100, 180);
  appendNodeGroupRangeContext(&runtime, 202, 1, 300, 350);

  STimeWindow range = {};
  ASSERT_EQ(TSDB_CODE_SUCCESS, vnodeCollectNodeGroupReadRange(&runtime, &range));
  EXPECT_EQ(1000, range.skey);
  EXPECT_EQ(3050, range.ekey);

  STimeRangeNode node = {};
  node.type = QUERY_NODE_TIME_RANGE;
  node.needCalc = true;
  node.pStart = makeStreamRangeBound(OP_TYPE_GREATER_EQUAL, "_twstart", 0);
  node.pEnd = makeStreamRangeBound(OP_TYPE_LOWER_EQUAL, "_twend", 0);
  ASSERT_NE(nullptr, node.pStart);
  ASSERT_NE(nullptr, node.pEnd);
  SStreamRuntimeFuncInfo temporary = {};
  temporary.pStreamPesudoFuncVals = taosArrayInit_s(sizeof(SSTriggerCalcParam), 1);
  ASSERT_NE(nullptr, temporary.pStreamPesudoFuncVals);
  bool calculatedValid = false;
  ASSERT_EQ(TSDB_CODE_SUCCESS,
            vnodeCalculateNodeGroupReadRange(&node, &runtime, &temporary, 7, &range, &calculatedValid));
  EXPECT_TRUE(calculatedValid);
  EXPECT_EQ(100, range.skey);
  EXPECT_EQ(350, range.ekey);

  nodesDestroyNode(node.pStart);
  nodesDestroyNode(node.pEnd);
  tDestroyStRtFuncInfo(&temporary);
  tDestroyStreamContextPolicy(&runtime.pContextPolicy);
  tDestroyStreamAncestorContext(&runtime.pAncestorContext);
  taosArrayDestroy(runtime.curGrpRead);
}

TEST(VnodeStreamGroupReadTest, PreservesReadBindings) {
  SStreamRuntimeFuncInfo runtime = {};
  runtime.isMultiGroupCalc = true;
  runtime.curGrpRead = taosArrayInit_s(sizeof(SSTriggerGroupReadInfo), 3);
  ASSERT_NE(nullptr, runtime.curGrpRead);
  setNodeGroupReadRange(&runtime, 0, 101, 1000, 1080);
  setNodeGroupReadRange(&runtime, 1, 101, 3000, 3050);
  setNodeGroupReadRange(&runtime, 2, 101, 4000, 4050);
  appendNodeGroupRangeContext(&runtime, 101, 0, 10, 20);
  appendNodeGroupRangeContext(&runtime, 101, 1, 100, 110);
  appendNodeGroupRangeContext(&runtime, 101, 2, 30, 40);
  STimeRangeNode node = {};
  node.type = QUERY_NODE_TIME_RANGE;
  node.needCalc = true;
  node.pStart = makeStreamRangeBound(OP_TYPE_GREATER_EQUAL, "_twstart", 0);
  node.pEnd = makeStreamRangeBound(OP_TYPE_LOWER_THAN, "_twend", 0);
  SStreamRuntimeFuncInfo temporary = {};
  temporary.pStreamPesudoFuncVals = taosArrayInit_s(sizeof(SSTriggerCalcParam), 1);
  STimeWindow combined = {};
  bool        valid = false;
  SArray     *ranges = nullptr;
  ASSERT_EQ(0, vnodeCalculateNodeGroupReadRanges(&node, &runtime, &temporary, 7, &combined, &valid, &ranges));
  EXPECT_TRUE(valid);
  EXPECT_EQ(10, combined.skey);
  EXPECT_EQ(109, combined.ekey);
  ASSERT_EQ(3, taosArrayGetSize(ranges));
  const int64_t starts[] = {10, 100, 30};
  const int64_t ends[] = {19, 109, 39};
  for (int i = 0; i < 3; ++i) {
    const auto *range = static_cast<const SReaderReadRange *>(taosArrayGet(ranges, i));
    EXPECT_EQ(i, range->readInfoIndex);
    EXPECT_TRUE(range->valid);
    EXPECT_EQ(starts[i], range->window.skey);
    EXPECT_EQ(ends[i], range->window.ekey);
  }
  taosArrayDestroy(ranges);
  ranges = nullptr;

  runtime.withExternalWindow = true;
  runtime.externalWindowNeedsPrevRow = false;
  ASSERT_EQ(0, vnodeCalculateNodeGroupReadRanges(&node, &runtime, &temporary, 7, &combined, &valid, &ranges));
  ASSERT_EQ(3, taosArrayGetSize(ranges));
  for (int i = 0; i < 3; ++i) {
    const auto *range = static_cast<const SReaderReadRange *>(taosArrayGet(ranges, i));
    EXPECT_EQ(starts[i], range->window.skey);
  }
  taosArrayDestroy(ranges);
  ranges = nullptr;

  runtime.externalWindowNeedsPrevRow = true;
  ASSERT_EQ(0, vnodeCalculateNodeGroupReadRanges(&node, &runtime, &temporary, 7, &combined, &valid, nullptr));
  EXPECT_EQ(10, combined.skey);
  EXPECT_EQ(109, combined.ekey);
  ASSERT_EQ(0, vnodeCalculateNodeGroupReadRanges(&node, &runtime, &temporary, 7, &combined, &valid, &ranges));
  EXPECT_TRUE(valid);
  EXPECT_EQ(10, combined.skey);
  EXPECT_EQ(109, combined.ekey);
  ASSERT_EQ(3, taosArrayGetSize(ranges));
  for (int i = 0; i < 3; ++i) {
    const auto *range = static_cast<const SReaderReadRange *>(taosArrayGet(ranges, i));
    EXPECT_TRUE(range->valid);
    EXPECT_EQ(INT64_MIN, range->window.skey);
    EXPECT_EQ(ends[i], range->window.ekey);
  }
  taosArrayDestroy(ranges);
  nodesDestroyNode(node.pStart);
  nodesDestroyNode(node.pEnd);
  tDestroyStRtFuncInfo(&temporary);
  tDestroyStreamContextPolicy(&runtime.pContextPolicy);
  tDestroyStreamAncestorContext(&runtime.pAncestorContext);
  taosArrayDestroy(runtime.curGrpRead);
}

TEST(VnodeStreamGroupReadTest, EmptyAndEndpointRanges) {
  for (int8_t precision = TSDB_TIME_PRECISION_MILLI; precision <= TSDB_TIME_PRECISION_NANO; ++precision) {
    for (bool calculated : {false, true}) {
      SStreamRuntimeFuncInfo runtime = {};
      runtime.isMultiGroupCalc = true;
      runtime.triggerType = STREAM_TRIGGER_SLIDING;
      runtime.precision = precision;
      runtime.curGrpRead = taosArrayInit_s(sizeof(SSTriggerGroupReadInfo), 2);
      setNodeGroupReadRange(&runtime, 0, 101, 10, calculated ? 10 : 20);
      setNodeGroupReadRange(&runtime, 1, 101, 10, 20);
      STimeRangeNode node = {};
      node.type = QUERY_NODE_TIME_RANGE;
      node.needCalc = calculated;
      node.pStart = makeStreamRangeBound(OP_TYPE_GREATER_EQUAL, "_twstart");
      node.pEnd = makeStreamRangeBound(OP_TYPE_LOWER_THAN, "_twend");
      SStreamRuntimeFuncInfo temporary = {};
      temporary.precision = precision;
      temporary.pStreamPesudoFuncVals = taosArrayInit_s(sizeof(SSTriggerCalcParam), 1);
      STimeWindow combined = {};
      bool        valid = false;
      SArray     *ranges = nullptr;
      ASSERT_EQ(0, vnodeCalculateNodeGroupReadRanges(&node, &runtime, &temporary, 7, &combined, &valid, &ranges));
      ASSERT_EQ(2, taosArrayGetSize(ranges));
      const auto &emptyRange = *static_cast<const SReaderReadRange *>(taosArrayGet(ranges, 0));
      const auto &range = *static_cast<const SReaderReadRange *>(taosArrayGet(ranges, 1));
      EXPECT_EQ(!calculated, emptyRange.valid);
      EXPECT_EQ(0, emptyRange.readInfoIndex);
      EXPECT_TRUE(range.valid);
      EXPECT_EQ(10, range.window.skey);
      EXPECT_EQ(19, range.window.ekey);
      EXPECT_TRUE(valid);
      EXPECT_EQ(10, combined.skey);
      EXPECT_EQ(19, combined.ekey);
      taosArrayDestroy(ranges);
      ranges = nullptr;
      if (calculated) {
        runtime.withExternalWindow = true;
        runtime.externalWindowNeedsPrevRow = true;
        ASSERT_EQ(0, vnodeCalculateNodeGroupReadRanges(&node, &runtime, &temporary, 7, &combined, &valid, &ranges));
        ASSERT_EQ(2, taosArrayGetSize(ranges));
        const auto &emptyPrevRange = *static_cast<const SReaderReadRange *>(taosArrayGet(ranges, 0));
        const auto &prevRange = *static_cast<const SReaderReadRange *>(taosArrayGet(ranges, 1));
        EXPECT_FALSE(emptyPrevRange.valid);
        EXPECT_EQ(0, emptyPrevRange.readInfoIndex);
        EXPECT_NE(INT64_MIN, emptyPrevRange.window.skey);
        EXPECT_TRUE(prevRange.valid);
        EXPECT_EQ(INT64_MIN, prevRange.window.skey);
        EXPECT_EQ(1, prevRange.readInfoIndex);
        taosArrayDestroy(ranges);
        ranges = nullptr;
      }
      setNodeGroupReadRange(&runtime, 1, 101, INT64_MIN, INT64_MIN);
      EXPECT_EQ(TSDB_CODE_INVALID_PARA,
                vnodeCalculateNodeGroupReadRanges(&node, &runtime, &temporary, 7, &combined, &valid, &ranges));
      EXPECT_EQ(nullptr, ranges);
      EXPECT_FALSE(valid);
      nodesDestroyNode(node.pStart);
      nodesDestroyNode(node.pEnd);
      tDestroyStRtFuncInfo(&temporary);
      taosArrayDestroy(runtime.curGrpRead);
    }
  }
}

TEST(VnodeStreamGroupReadTest, RoundsEachGroupBeforeCombiningRanges) {
  SStreamRuntimeFuncInfo runtime = {};
  runtime.isMultiGroupCalc = true;
  runtime.curGrpRead = taosArrayInit_s(sizeof(SSTriggerGroupReadInfo), 2);
  ASSERT_NE(nullptr, runtime.curGrpRead);
  setNodeGroupReadRange(&runtime, 0, 101, 100, 900);
  setNodeGroupReadRange(&runtime, 1, 202, 1100, 2900);
  STimeRangeNode node = {};
  node.type = QUERY_NODE_TIME_RANGE;
  node.needCalc = true;
  node.pStart = makeStreamRangeBound(OP_TYPE_GREATER_EQUAL, "_twstart");
  node.pEnd = makeStreamRangeBound(OP_TYPE_LOWER_EQUAL, "_twend");
  for (auto *bound : {node.pStart, node.pEnd}) {
    ASSERT_NE(nullptr, bound);
    auto *op = reinterpret_cast<SOperatorNode *>(bound);
    op->flag |= OPERATOR_FLAG_TIMESTAMP_COMPARE;
    auto *column = reinterpret_cast<SColumnNode *>(op->pLeft);
    column->node.resType.precision = TSDB_TIME_PRECISION_MILLI;
    auto *func = reinterpret_cast<SFunctionNode *>(op->pRight);
    func->node.resType.precision = TSDB_TIME_PRECISION_MICRO;
    auto *value = nodesListGetNode(func->pParameterList, 0);
    reinterpret_cast<SValueNode *>(value)->node.resType = func->node.resType;
  }
  SStreamRuntimeFuncInfo tmp = {};
  tmp.pStreamPesudoFuncVals = taosArrayInit_s(sizeof(SSTriggerCalcParam), 1);
  ASSERT_NE(nullptr, tmp.pStreamPesudoFuncVals);
  STimeWindow combined = {};
  bool valid = false;
  SArray *ranges = nullptr;
  int32_t code = vnodeCalculateNodeGroupReadRanges(&node, &runtime, &tmp, 7,
                                                   &combined, &valid, &ranges);
  ASSERT_EQ(TSDB_CODE_SUCCESS, code);
  ASSERT_TRUE(valid);
  ASSERT_EQ(2, taosArrayGetSize(ranges));
  auto *rows = static_cast<SReaderReadRange *>(TARRAY_DATA(ranges));
  EXPECT_FALSE(rows[0].valid);
  EXPECT_TRUE(rows[1].valid);
  EXPECT_EQ(2, combined.skey);
  EXPECT_EQ(2, combined.ekey);
  taosArrayDestroy(ranges);

  nodesDestroyNode(node.pEnd);
  node.pEnd = nullptr;
  code = vnodeCalculateNodeGroupReadRange(&node, &runtime, &tmp, 7, &combined,
                                          &valid);
  ASSERT_EQ(TSDB_CODE_SUCCESS, code);
  EXPECT_TRUE(valid);
  EXPECT_EQ(1, combined.skey);
  EXPECT_EQ(INT64_MAX, combined.ekey);
  nodesDestroyNode(node.pStart);
  tDestroyStRtFuncInfo(&tmp);
  taosArrayDestroy(runtime.curGrpRead);
}

TEST(VnodeStreamGroupReadTest, RejectsRawSlidingEqualAndReversedRanges) {
  SStreamRuntimeFuncInfo runtime = {};
  runtime.triggerType = STREAM_TRIGGER_SLIDING;
  runtime.curGrpRead = taosArrayInit_s(sizeof(SSTriggerGroupReadInfo), 2);
  ASSERT_NE(nullptr, runtime.curGrpRead);
  STimeRangeNode         node = {};
  SStreamRuntimeFuncInfo temporary = {};
  for (int8_t precision = TSDB_TIME_PRECISION_MILLI; precision <= TSDB_TIME_PRECISION_NANO; ++precision) {
    runtime.precision = precision;
    for (int64_t end : {10, 9}) {
      setNodeGroupReadRange(&runtime, 0, 101, 1, 2);
      setNodeGroupReadRange(&runtime, 1, 101, 10, end);
      STimeWindow combined = {};
      bool        valid = true;
      SArray     *ranges = nullptr;
      EXPECT_EQ(TSDB_CODE_INVALID_PARA,
                vnodeCalculateNodeGroupReadRanges(&node, &runtime, &temporary, 7, &combined, &valid, &ranges));
      EXPECT_FALSE(valid);
      taosArrayDestroy(ranges);
      valid = true;
      EXPECT_EQ(TSDB_CODE_INVALID_PARA,
                vnodeCalculateNodeGroupReadRange(&node, &runtime, &temporary, 7, &combined, &valid));
      EXPECT_FALSE(valid);
    }
  }
  taosArrayDestroy(runtime.curGrpRead);
}

TEST(VnodeStreamGroupReadTest, RejectsCalculatedHalfOpenUpperAtInt64Min) {
  SStreamRuntimeFuncInfo runtime = {};
  runtime.isMultiGroupCalc = true;
  runtime.curGrpRead = taosArrayInit_s(sizeof(SSTriggerGroupReadInfo), 1);
  ASSERT_NE(nullptr, runtime.curGrpRead);
  setNodeGroupReadRange(&runtime, 0, 101, INT64_MIN, INT64_MIN);

  STimeRangeNode node = {};
  node.type = QUERY_NODE_TIME_RANGE;
  node.needCalc = true;
  node.pStart = makeStreamRangeBound(OP_TYPE_GREATER_EQUAL, "_twstart");
  node.pEnd = makeStreamRangeBound(OP_TYPE_LOWER_THAN, "_twend");
  ASSERT_NE(nullptr, node.pStart);
  ASSERT_NE(nullptr, node.pEnd);
  SStreamRuntimeFuncInfo temporary = {};
  temporary.pStreamPesudoFuncVals = taosArrayInit_s(sizeof(SSTriggerCalcParam), 1);
  ASSERT_NE(nullptr, temporary.pStreamPesudoFuncVals);
  STimeWindow range = {};
  bool        rangeValid = false;

  EXPECT_EQ(TSDB_CODE_INVALID_PARA,
            vnodeCalculateNodeGroupReadRange(&node, &runtime, &temporary, 7, &range, &rangeValid));
  EXPECT_FALSE(rangeValid);

  nodesDestroyNode(node.pStart);
  nodesDestroyNode(node.pEnd);
  tDestroyStRtFuncInfo(&temporary);
  taosArrayDestroy(runtime.curGrpRead);
}

TEST(VnodeStreamGroupReadTest, RejectsCalculatedExclusiveLowerOverflow) {
  SStreamRuntimeFuncInfo runtime = {};
  runtime.isMultiGroupCalc = true;
  runtime.curGrpRead = taosArrayInit_s(sizeof(SSTriggerGroupReadInfo), 1);
  ASSERT_NE(nullptr, runtime.curGrpRead);
  setNodeGroupReadRange(&runtime, 0, 101, INT64_MAX, INT64_MAX);

  STimeRangeNode node = {};
  node.type = QUERY_NODE_TIME_RANGE;
  node.needCalc = true;
  node.pStart = makeStreamRangeBound(OP_TYPE_GREATER_THAN, "_twstart");
  node.pEnd = makeStreamRangeBound(OP_TYPE_LOWER_THAN, "_twend");
  ASSERT_NE(nullptr, node.pStart);
  ASSERT_NE(nullptr, node.pEnd);
  SStreamRuntimeFuncInfo temporary = {};
  temporary.pStreamPesudoFuncVals = taosArrayInit_s(sizeof(SSTriggerCalcParam), 1);
  ASSERT_NE(nullptr, temporary.pStreamPesudoFuncVals);
  STimeWindow range = {};
  bool        rangeValid = false;

  EXPECT_EQ(TSDB_CODE_OUT_OF_RANGE,
            vnodeCalculateNodeGroupReadRange(&node, &runtime, &temporary, 7, &range, &rangeValid));
  EXPECT_FALSE(rangeValid);

  nodesDestroyNode(node.pStart);
  nodesDestroyNode(node.pEnd);
  tDestroyStRtFuncInfo(&temporary);
  taosArrayDestroy(runtime.curGrpRead);
}

TEST(VnodeStreamGroupReadTest, StrictUpperAtMaxIsNotUnbounded) {
  SStreamRuntimeFuncInfo runtime = {};
  runtime.isMultiGroupCalc = true;
  runtime.curGrpRead = taosArrayInit_s(sizeof(SSTriggerGroupReadInfo), 2);
  ASSERT_NE(nullptr, runtime.curGrpRead);
  setNodeGroupReadRange(&runtime, 0, 101, 1, 10);
  setNodeGroupReadRange(&runtime, 1, 102, 10, INT64_MAX);
  STimeRangeNode node = {};
  node.type = QUERY_NODE_TIME_RANGE;
  node.needCalc = true;
  node.pStart = makeStreamRangeBound(OP_TYPE_GREATER_EQUAL, "_twstart");
  node.pEnd = makeStreamRangeBound(OP_TYPE_LOWER_THAN, "_twend");
  ASSERT_NE(nullptr, node.pStart);
  ASSERT_NE(nullptr, node.pEnd);
  SStreamRuntimeFuncInfo tmp = {};
  tmp.pStreamPesudoFuncVals = taosArrayInit_s(sizeof(SSTriggerCalcParam), 1);
  ASSERT_NE(nullptr, tmp.pStreamPesudoFuncVals);
  STimeWindow combined = {};
  SArray *ranges = nullptr;
  bool valid = false;
  ASSERT_EQ(0, vnodeCalculateNodeGroupReadRanges(&node, &runtime, &tmp, 7,
                                                &combined, &valid, &ranges));
  ASSERT_TRUE(valid);
  ASSERT_EQ(2, taosArrayGetSize(ranges));
  auto *groups = static_cast<SReaderReadRange *>(TARRAY_DATA(ranges));
  EXPECT_EQ(9, groups[0].window.ekey);
  EXPECT_EQ(INT64_MAX - 1, groups[1].window.ekey);
  EXPECT_EQ(INT64_MAX - 1, combined.ekey);
  taosArrayDestroy(ranges);
  nodesDestroyNode(node.pStart);
  nodesDestroyNode(node.pEnd);
  tDestroyStRtFuncInfo(&tmp);
  taosArrayDestroy(runtime.curGrpRead);
}

TEST(VnodeStreamGroupReadTest, RejectsCalculatedInclusiveUpperOverflow) {
  SStreamRuntimeFuncInfo runtime = {};
  runtime.isMultiGroupCalc = true;
  runtime.curGrpRead = taosArrayInit_s(sizeof(SSTriggerGroupReadInfo), 1);
  ASSERT_NE(nullptr, runtime.curGrpRead);
  setNodeGroupReadRange(&runtime, 0, 101, INT64_MIN, INT64_MAX);

  STimeRangeNode node = {};
  node.type = QUERY_NODE_TIME_RANGE;
  node.needCalc = true;
  node.pStart = makeStreamRangeBound(OP_TYPE_GREATER_EQUAL, "_twstart");
  node.pEnd = makeStreamRangeBound(OP_TYPE_LOWER_EQUAL, "_twend");
  ASSERT_NE(nullptr, node.pStart);
  ASSERT_NE(nullptr, node.pEnd);
  SStreamRuntimeFuncInfo temporary = {};
  temporary.pStreamPesudoFuncVals = taosArrayInit_s(sizeof(SSTriggerCalcParam), 1);
  ASSERT_NE(nullptr, temporary.pStreamPesudoFuncVals);
  STimeWindow range = {};
  bool        rangeValid = false;

  EXPECT_EQ(TSDB_CODE_OUT_OF_RANGE,
            vnodeCalculateNodeGroupReadRange(&node, &runtime, &temporary, 7, &range, &rangeValid));
  EXPECT_FALSE(rangeValid);

  nodesDestroyNode(node.pStart);
  nodesDestroyNode(node.pEnd);
  tDestroyStRtFuncInfo(&temporary);
  taosArrayDestroy(runtime.curGrpRead);
}

TEST(VnodeStreamGroupReadTest, PreservesCalculatedEmptyReadRange) {
  SStreamRuntimeFuncInfo runtime = {};
  runtime.isMultiGroupCalc = true;
  runtime.curGrpRead = taosArrayInit_s(sizeof(SSTriggerGroupReadInfo), 1);
  ASSERT_NE(nullptr, runtime.curGrpRead);
  setNodeGroupReadRange(&runtime, 0, 101, 300, 200);

  STimeRangeNode node = {};
  node.type = QUERY_NODE_TIME_RANGE;
  node.needCalc = true;
  node.pStart = makeStreamRangeBound(OP_TYPE_GREATER_EQUAL, "_twstart");
  node.pEnd = makeStreamRangeBound(OP_TYPE_LOWER_THAN, "_twend");
  ASSERT_NE(nullptr, node.pStart);
  ASSERT_NE(nullptr, node.pEnd);
  SStreamRuntimeFuncInfo temporary = {};
  temporary.pStreamPesudoFuncVals = taosArrayInit_s(sizeof(SSTriggerCalcParam), 1);
  ASSERT_NE(nullptr, temporary.pStreamPesudoFuncVals);
  STimeWindow range = {};
  bool        rangeValid = false;

  range.skey = 11;
  range.ekey = 22;
  EXPECT_EQ(TSDB_CODE_SUCCESS, vnodeCalculateNodeGroupReadRange(&node, &runtime, &temporary, 7, &range, &rangeValid));
  EXPECT_FALSE(rangeValid);
  EXPECT_EQ(11, range.skey);
  EXPECT_EQ(22, range.ekey);

  nodesDestroyNode(node.pStart);
  nodesDestroyNode(node.pEnd);
  tDestroyStRtFuncInfo(&temporary);
  taosArrayDestroy(runtime.curGrpRead);
}

TEST(VnodeStreamGroupReadTest, SkipsCalculatedEmptySegmentWhenUnioningRanges) {
  SStreamRuntimeFuncInfo runtime = {};
  runtime.isMultiGroupCalc = true;
  runtime.curGrpRead = taosArrayInit_s(sizeof(SSTriggerGroupReadInfo), 2);
  ASSERT_NE(nullptr, runtime.curGrpRead);
  setNodeGroupReadRange(&runtime, 0, 101, 300, 200);
  setNodeGroupReadRange(&runtime, 1, 202, 100, 180);

  STimeRangeNode node = {};
  node.type = QUERY_NODE_TIME_RANGE;
  node.needCalc = true;
  node.pStart = makeStreamRangeBound(OP_TYPE_GREATER_EQUAL, "_twstart");
  node.pEnd = makeStreamRangeBound(OP_TYPE_LOWER_THAN, "_twend");
  ASSERT_NE(nullptr, node.pStart);
  ASSERT_NE(nullptr, node.pEnd);
  SStreamRuntimeFuncInfo temporary = {};
  temporary.pStreamPesudoFuncVals = taosArrayInit_s(sizeof(SSTriggerCalcParam), 1);
  ASSERT_NE(nullptr, temporary.pStreamPesudoFuncVals);
  STimeWindow range = {};
  bool        rangeValid = false;

  EXPECT_EQ(TSDB_CODE_SUCCESS, vnodeCalculateNodeGroupReadRange(&node, &runtime, &temporary, 7, &range, &rangeValid));
  EXPECT_TRUE(rangeValid);
  EXPECT_EQ(100, range.skey);
  EXPECT_EQ(179, range.ekey);

  nodesDestroyNode(node.pStart);
  nodesDestroyNode(node.pEnd);
  tDestroyStRtFuncInfo(&temporary);
  taosArrayDestroy(runtime.curGrpRead);
}

TEST(VnodeStreamGroupReadTest, RejectsRawSlidingHalfOpenUpperAtInt64Min) {
  SStreamRuntimeFuncInfo runtime = {};
  runtime.isMultiGroupCalc = true;
  runtime.triggerType = STREAM_TRIGGER_SLIDING;
  runtime.curGrpRead = taosArrayInit_s(sizeof(SSTriggerGroupReadInfo), 1);
  ASSERT_NE(nullptr, runtime.curGrpRead);
  setNodeGroupReadRange(&runtime, 0, 101, INT64_MIN, INT64_MIN);

  STimeRangeNode node = {};
  node.type = QUERY_NODE_TIME_RANGE;
  node.needCalc = false;
  SStreamRuntimeFuncInfo temporary = {};
  STimeWindow            range = {};
  bool                   rangeValid = false;

  EXPECT_EQ(TSDB_CODE_INVALID_PARA,
            vnodeCalculateNodeGroupReadRange(&node, &runtime, &temporary, 7, &range, &rangeValid));
  EXPECT_FALSE(rangeValid);

  taosArrayDestroy(runtime.curGrpRead);
}

TEST(VnodeStreamGroupReadTest, RejectsInvalidRawRangeAfterValidEntry) {
  SStreamRuntimeFuncInfo runtime = {};
  runtime.isMultiGroupCalc = true;
  runtime.curGrpRead = taosArrayInit_s(sizeof(SSTriggerGroupReadInfo), 2);
  ASSERT_NE(nullptr, runtime.curGrpRead);
  setNodeGroupReadRange(&runtime, 0, 101, 100, 200);
  setNodeGroupReadRange(&runtime, 1, 202, 300, 250);

  STimeRangeNode node = {};
  node.type = QUERY_NODE_TIME_RANGE;
  node.needCalc = false;
  SStreamRuntimeFuncInfo temporary = {};
  STimeWindow            range = {};
  bool                   rangeValid = false;

  EXPECT_EQ(TSDB_CODE_INVALID_PARA,
            vnodeCalculateNodeGroupReadRange(&node, &runtime, &temporary, 7, &range, &rangeValid));
  EXPECT_FALSE(rangeValid);

  taosArrayDestroy(runtime.curGrpRead);
}

TEST(VnodeStreamVTableHelpers, tagValueEqual_OneNullDiffer) {
  STagValue a{};
  EXPECT_FALSE(tagValueEqual(&a, nullptr));
  EXPECT_FALSE(tagValueEqual(nullptr, &a));
}

TEST(VnodeStreamVTableHelpers, tagValueEqual_DiffType) {
  STagValue a{}; a.type = 1;
  STagValue b{}; b.type = 2;
  EXPECT_FALSE(tagValueEqual(&a, &b));
}

TEST(VnodeStreamVTableHelpers, tagValueEqual_DiffLen) {
  char buf[4] = {0};
  STagValue a{}; a.type = 1; a.nLen = 3; a.pData = buf;
  STagValue b{}; b.type = 1; b.nLen = 4; b.pData = buf;
  EXPECT_FALSE(tagValueEqual(&a, &b));
}

TEST(VnodeStreamVTableHelpers, tagValueEqual_ZeroLenEqual) {
  STagValue a{}; a.type = 5; a.nLen = 0;
  STagValue b{}; b.type = 5; b.nLen = 0;
  EXPECT_TRUE(tagValueEqual(&a, &b));
}

TEST(VnodeStreamVTableHelpers, tagValueEqual_EmptyStringDiffersFromNull) {
  char      empty = 0;
  STagValue a{};
  a.type = TSDB_DATA_TYPE_BINARY;
  a.pData = &empty;
  STagValue b{};
  b.type = TSDB_DATA_TYPE_BINARY;
  EXPECT_FALSE(tagValueEqual(&a, &b));
  EXPECT_FALSE(tagValueEqual(&b, &a));
  b.pData = &empty;
  EXPECT_TRUE(tagValueEqual(&a, &b));
}

TEST(VnodeStreamVTableHelpers, tagValueEqual_NullDataPointerCompare) {
  STagValue a{}; a.type = 1; a.nLen = 4; a.pData = nullptr;
  STagValue b{}; b.type = 1; b.nLen = 4; b.pData = nullptr;
  EXPECT_TRUE(tagValueEqual(&a, &b));
  char buf[4] = {0};
  b.pData = buf;
  EXPECT_FALSE(tagValueEqual(&a, &b));
}

TEST(VnodeStreamVTableHelpers, tagValueEqual_ContentEqualAndDiffer) {
  char x[4] = {1, 2, 3, 4};
  char y[4] = {1, 2, 3, 4};
  char z[4] = {1, 2, 3, 9};
  STagValue a{}; a.type = 1; a.nLen = 4; a.pData = x;
  STagValue b{}; b.type = 1; b.nLen = 4; b.pData = y;
  STagValue c{}; c.type = 1; c.nLen = 4; c.pData = z;
  EXPECT_TRUE(tagValueEqual(&a, &b));
  EXPECT_FALSE(tagValueEqual(&a, &c));
}

TEST(VnodeStreamVTableHelpers, PartitionJsonMemberUsesTheOperatorResult) {
  char    before[] = R"({"removed":null,"kind":true,"value":1,"text":"a","same":"x"})";
  char    after[] = R"({"kind":1,"value":2,"text":"b","same":"x"})";
  SArray *entries = taosArrayInit(5, sizeof(STagVal));
  ASSERT_NE(nullptr, entries);
  STag *old = nullptr, *next = nullptr;
  ASSERT_EQ(0, parseJsontoTagData(before, entries, &old, nullptr, nullptr));
  taosArrayClear(entries);
  ASSERT_EQ(0, parseJsontoTagData(after, entries, &next, nullptr, nullptr));
  STagValue current{};
  current.type = TSDB_DATA_TYPE_JSON;
  current.pData = reinterpret_cast<char *>(next);
  current.nLen = next->len;

  EXPECT_TRUE(streamJsonPartitionMemberMatches(old, &current, "missing", OP_TYPE_JSON_GET_VALUE));
  EXPECT_TRUE(streamJsonPartitionMemberMatches(old, &current, "same", OP_TYPE_JSON_GET_VALUE));
  EXPECT_FALSE(streamJsonPartitionMemberMatches(old, &current, "removed", OP_TYPE_JSON_GET_VALUE));
  EXPECT_FALSE(streamJsonPartitionMemberMatches(old, &current, "removed", OP_TYPE_JSON_CONTAINS));
  EXPECT_FALSE(streamJsonPartitionMemberMatches(old, &current, "kind", OP_TYPE_JSON_GET_VALUE));
  EXPECT_TRUE(streamJsonPartitionMemberMatches(old, &current, "kind", OP_TYPE_JSON_CONTAINS));
  EXPECT_FALSE(streamJsonPartitionMemberMatches(old, &current, "value", OP_TYPE_JSON_GET_VALUE));
  EXPECT_FALSE(streamJsonPartitionMemberMatches(old, &current, "text", OP_TYPE_JSON_GET_VALUE));

  tTagFree(next);
  tTagFree(old);
  taosArrayDestroy(entries);
}

// ---------------------------------------------------------------------------
// streamBuildTblColKey
// ---------------------------------------------------------------------------

TEST(VnodeStreamVTableHelpers, streamBuildTblColKey_FormatAndLen) {
  char    out[TSDB_DB_NAME_LEN + TSDB_TABLE_NAME_LEN + TSDB_COL_NAME_LEN + 4];
  int32_t outLen = 0;
  streamBuildTblColKey("mydb", "t1", "voltage", out, &outLen);
  // "mydb\0t1\0voltage"  ->  4 + 1 + 2 + 1 + 7 = 15
  EXPECT_EQ(outLen, 15);
  EXPECT_EQ(0, std::memcmp(out, "mydb", 4));
  EXPECT_EQ(out[4], '\0');
  EXPECT_EQ(0, std::memcmp(out + 5, "t1", 2));
  EXPECT_EQ(out[7], '\0');
  EXPECT_EQ(0, std::memcmp(out + 8, "voltage", 7));
}

TEST(VnodeStreamVTableHelpers, streamBuildTblColKey_DistinctKeysForDistinctInputs) {
  char k1[256]; int32_t l1 = 0;
  char k2[256]; int32_t l2 = 0;
  char k3[256]; int32_t l3 = 0;
  streamBuildTblColKey("d", "t", "c1", k1, &l1);
  streamBuildTblColKey("d", "t", "c2", k2, &l2);
  // db boundary: distinct dbs with concatenation collision must still differ
  streamBuildTblColKey("d", "tx", "1", k3, &l3);
  EXPECT_NE(l1, 0);
  EXPECT_TRUE(l1 != l2 || std::memcmp(k1, k2, l1) != 0);
  EXPECT_TRUE(l1 != l3 || std::memcmp(k1, k3, l1) != 0);
}

TEST(VnodeStreamVTableHelpers, streamBuildRefKey_ExternalSourceIdentityPreventsCollision) {
  SResolveWorkItem sourceA = mkWorkItem("db", "metrics", "value");
  SResolveWorkItem sourceB = mkWorkItem("db", "metrics", "value");
  sourceA.refType = 1;
  sourceB.refType = 1;
  std::snprintf(sourceA.refSourceName, TSDB_EXT_SOURCE_NAME_LEN, "%s", "source_a");
  std::snprintf(sourceB.refSourceName, TSDB_EXT_SOURCE_NAME_LEN, "%s", "source_b");
  std::snprintf(sourceA.refSchemaName, TSDB_EXT_SOURCE_SCHEMA_LEN, "%s", "public");
  std::snprintf(sourceB.refSchemaName, TSDB_EXT_SOURCE_SCHEMA_LEN, "%s", "public");

  char keyA[512] = {0};
  char keyB[512] = {0};
  int32_t lenA = 0;
  int32_t lenB = 0;
  streamBuildRefKey(&sourceA, keyA, &lenA);
  streamBuildRefKey(&sourceB, keyB, &lenB);

  EXPECT_TRUE(lenA != lenB || std::memcmp(keyA, keyB, lenA) != 0);
}

// ---------------------------------------------------------------------------
// streamWriteRspItemDeepCopy
// ---------------------------------------------------------------------------

TEST(VnodeStreamVTableHelpers, streamWriteRspItemDeepCopy_NoTagData) {
  SVTableRefResolveRspItem src{};
  src.code       = 0;
  src.terminated = true;
  src.tagType    = 0;
  src.tagLen     = 0;
  src.tagData    = nullptr;
  SVTableRefResolveRspItem dst{};
  EXPECT_EQ(0, streamWriteRspItemDeepCopy(&src, &dst));
  EXPECT_EQ(dst.code, 0);
  EXPECT_TRUE(dst.terminated);
  EXPECT_EQ(dst.tagLen, 0);
  EXPECT_EQ(dst.tagData, nullptr);
}

TEST(VnodeStreamVTableHelpers, streamWriteRspItemDeepCopy_WithTagData) {
  const char *payload = "abcdef";
  int32_t     n       = (int32_t)std::strlen(payload);
  SVTableRefResolveRspItem src{};
  src.tagType = 7;
  src.tagLen  = n;
  src.tagData = (char *)payload;  // not owned

  SVTableRefResolveRspItem dst{};
  ASSERT_EQ(0, streamWriteRspItemDeepCopy(&src, &dst));
  ASSERT_NE(dst.tagData, nullptr);
  EXPECT_NE(dst.tagData, src.tagData);
  EXPECT_EQ(dst.tagLen, n);
  EXPECT_EQ(0, std::memcmp(dst.tagData, payload, n));
  taosMemoryFree(dst.tagData);
}

TEST(VnodeStreamVTableHelpers, streamWriteRspItemDeepCopy_EmptyString) {
  char                     empty = 0;
  SVTableRefResolveRspItem src{};
  src.terminated = true;
  src.nextRef.kind = STREAM_VREF_KIND_TAG;
  src.tagType = TSDB_DATA_TYPE_NCHAR;
  src.tagData = &empty;
  SVTableRefResolveRspItem dst{};
  ASSERT_EQ(0, streamWriteRspItemDeepCopy(&src, &dst));
  EXPECT_NE(dst.tagData, nullptr);
  EXPECT_NE(dst.tagData, src.tagData);
  EXPECT_EQ(dst.tagLen, 0);
  taosMemoryFree(dst.tagData);
}

TEST(VnodeStreamVTableHelpers, streamWriteRspItemDeepCopy_NullDataNonZeroLenSkipsCopy) {
  SVTableRefResolveRspItem src{};
  src.tagLen  = 8;
  src.tagData = nullptr;
  SVTableRefResolveRspItem dst{};
  EXPECT_EQ(0, streamWriteRspItemDeepCopy(&src, &dst));
  EXPECT_EQ(dst.tagLen, 0);
  EXPECT_EQ(dst.tagData, nullptr);
}

// ---------------------------------------------------------------------------
// streamFanoutSyncCreate / Release / Destroy
// ---------------------------------------------------------------------------

TEST(VnodeStreamVTableHelpers, streamFanoutSyncRelease_NullSafe) {
  EXPECT_FALSE(streamFanoutSyncRelease(nullptr));
  streamFanoutSyncDestroy(nullptr);  // must not crash
}

TEST(VnodeStreamVTableHelpers, streamFanoutSyncCreate_AndDirectDestroy) {
  SStreamFanoutSync *p = streamFanoutSyncCreate();
  ASSERT_NE(p, nullptr);
  streamFanoutSyncDestroy(p);
}

TEST(VnodeStreamVTableHelpers, streamFanoutSyncRelease_RefAboveZeroDoesNotFree) {
  SStreamFanoutSync *p = streamFanoutSyncCreate();
  ASSERT_NE(p, nullptr);
  // Driver bumps refs to 2 (one driver lifetime ref + one fired-cb ref).
  atomic_store_32(&p->refs, 2);
  bool freed = streamFanoutSyncRelease(p);
  EXPECT_FALSE(freed);
  EXPECT_EQ(atomic_load_32(&p->refs), 1);
  // Drain the remaining ref: this time release MUST free.
  freed = streamFanoutSyncRelease(p);
  EXPECT_TRUE(freed);
  // p is freed here; do not touch.
}

// ---------------------------------------------------------------------------
// streamTblRefCacheLookup / Insert
// ---------------------------------------------------------------------------

TEST(VnodeStreamVTableHelpers, streamTblRefCache_NullPathsAreSafe) {
  EXPECT_EQ(nullptr, streamTblRefCacheLookup(nullptr, "d", "t", "c", 0));
  SStreamVTableInfoCache empty{};
  EXPECT_EQ(nullptr, streamTblRefCacheLookup(&empty, "d", "t", "c", 0));
  // Insert into NULL cache and into cache-with-null-hash must be no-op (no crash).
  SVTableRefResolveRspItem item{};
  streamTblRefCacheInsert(nullptr, "d", "t", "c", 0, &item);
  streamTblRefCacheInsert(&empty, "d", "t", "c", 0, &item);
}

TEST(VnodeStreamVTableHelpers, streamTblRefCache_InsertAndLookupNoTag) {
  SStreamVTableInfoCache *pCache = makeEmptyCache();
  ASSERT_NE(pCache, nullptr);

  SVTableRefResolveRspItem item{};
  item.code       = 42;
  item.terminated = true;
  item.tagLen     = 0;
  item.tagData    = nullptr;
  streamTblRefCacheInsert(pCache, "dbX", "tblA", "colY", /*kind*/0, &item);

  auto *got = streamTblRefCacheLookup(pCache, "dbX", "tblA", "colY", /*kind*/0);
  ASSERT_NE(got, nullptr);
  EXPECT_EQ(got->code, 42);
  EXPECT_TRUE(got->terminated);
  EXPECT_EQ(got->tagLen, 0);
  EXPECT_EQ(got->tagData, nullptr);

  // Lookup with different col name must miss.
  EXPECT_EQ(nullptr, streamTblRefCacheLookup(pCache, "dbX", "tblA", "OTHER", 0));
  freeCache(pCache);
}

TEST(VnodeStreamVTableHelpers, streamTblRefCache_InsertDeepCopiesTagData) {
  SStreamVTableInfoCache *pCache = makeEmptyCache();
  ASSERT_NE(pCache, nullptr);

  char       tag[5] = {9, 8, 7, 6, 5};
  SVTableRefResolveRspItem item{};
  item.tagType = 3;
  item.tagLen  = sizeof(tag);
  item.tagData = tag;
  streamTblRefCacheInsert(pCache, "db", "t", "c", /*kind*/1, &item);

  // Mutate the original buffer; the cached copy must NOT change.
  std::memset(tag, 0, sizeof(tag));

  auto *got = streamTblRefCacheLookup(pCache, "db", "t", "c", 1);
  ASSERT_NE(got, nullptr);
  ASSERT_NE(got->tagData, nullptr);
  EXPECT_NE(got->tagData, item.tagData);
  EXPECT_EQ(got->tagLen, (int32_t)sizeof(tag));
  EXPECT_EQ((unsigned char)got->tagData[0], 9);
  EXPECT_EQ((unsigned char)got->tagData[4], 5);
  freeCache(pCache);
}

TEST(VnodeStreamVTableHelpers, streamTblRefCache_PreservesEmptyStringAndNull) {
  SStreamVTableInfoCache *cache = makeEmptyCache();
  ASSERT_NE(cache, nullptr);
  char                     empty = 0;
  SVTableRefResolveRspItem item{};
  item.terminated = true;
  item.nextRef.kind = STREAM_VREF_KIND_TAG;
  item.tagType = TSDB_DATA_TYPE_BINARY;
  item.tagData = &empty;
  streamTblRefCacheInsert(cache, "db", "t", "empty", STREAM_VREF_KIND_TAG, &item);
  item.tagData = nullptr;
  streamTblRefCacheInsert(cache, "db", "t", "null", STREAM_VREF_KIND_TAG, &item);
  auto *emptyValue = streamTblRefCacheLookup(cache, "db", "t", "empty", STREAM_VREF_KIND_TAG);
  auto *nullValue = streamTblRefCacheLookup(cache, "db", "t", "null", STREAM_VREF_KIND_TAG);
  ASSERT_NE(emptyValue, nullptr);
  ASSERT_NE(nullValue, nullptr);
  EXPECT_EQ(emptyValue->tagLen, 0);
  EXPECT_NE(emptyValue->tagData, nullptr);
  EXPECT_NE(emptyValue->tagData, &empty);
  EXPECT_EQ(nullValue->tagLen, 0);
  EXPECT_EQ(nullValue->tagData, nullptr);
  freeCache(cache);
}

TEST(VnodeStreamVTableHelpers, streamTblRefCache_TagAndColShareKey_FirstWriterWins) {
  // Design invariant: within one physical table, a tag and a column cannot
  // share a name, so the cache key intentionally omits `kind`. The underlying
  // taosHashPut does NOT overwrite on duplicate key, so the first writer wins
  // and the second insert is dropped with a stWarn. Pin that behavior here so
  // a future refactor cannot silently regress it.
  SStreamVTableInfoCache *pCache = makeEmptyCache();
  ASSERT_NE(pCache, nullptr);

  SVTableRefResolveRspItem a{}; a.code = 1;
  SVTableRefResolveRspItem b{}; b.code = 2;
  streamTblRefCacheInsert(pCache, "db", "t", "c", /*kind=COL*/0, &a);
  // Second insert with same (db,t,c) hits the dup-key branch in
  // streamTblRefCacheInsert (taosHashPut returns DUP_KEY).
  streamTblRefCacheInsert(pCache, "db", "t", "c", /*kind=TAG*/1, &b);

  // Both lookups resolve to the same slot, carrying the first writer's code.
  auto *byCol = streamTblRefCacheLookup(pCache, "db", "t", "c", 0);
  auto *byTag = streamTblRefCacheLookup(pCache, "db", "t", "c", 1);
  ASSERT_NE(byCol, nullptr);
  EXPECT_EQ(byCol, byTag);
  EXPECT_EQ(byCol->code, 1);
  freeCache(pCache);
}

// ---------------------------------------------------------------------------
// streamBatchTryCacheAndDedup
// ---------------------------------------------------------------------------

TEST(VnodeStreamVTableHelpers, streamBatchTryCacheAndDedup_CacheHitsAndDedup) {
  SStreamVTableInfoCache *pCache = makeEmptyCache();
  ASSERT_NE(pCache, nullptr);

  // Pre-populate cache with one entry for (db1, tA, c1).
  SVTableRefResolveRspItem cached{};
  cached.code = 7;
  streamTblRefCacheInsert(pCache, "db1", "tA", "c1", 0, &cached);

  // Build a batch of 4 items:
  //   0: (db1,tA,c1)  -- cache hit
  //   1: (db1,tA,c2)  -- new, dedup slot 0
  //   2: (db1,tA,c2)  -- duplicate of #1, must NOT add a new dedup slot
  //   3: (db2,tA,c1)  -- different db, dedup slot 1 (cache miss b/c db differs)
  SArray *batch = taosArrayInit(4, sizeof(SResolveWorkItem));
  ASSERT_NE(batch, nullptr);
  SResolveWorkItem w0 = mkWorkItem("db1", "tA", "c1");
  SResolveWorkItem w1 = mkWorkItem("db1", "tA", "c2");
  SResolveWorkItem w2 = mkWorkItem("db1", "tA", "c2");
  SResolveWorkItem w3 = mkWorkItem("db2", "tA", "c1");
  taosArrayPush(batch, &w0);
  taosArrayPush(batch, &w1);
  taosArrayPush(batch, &w2);
  taosArrayPush(batch, &w3);

  SArray *outRspItems = taosArrayInit(4, sizeof(SVTableRefResolveRspItem));
  ASSERT_NE(outRspItems, nullptr);
  for (int i = 0; i < 4; ++i) {
    SVTableRefResolveRspItem zero{};
    taosArrayPush(outRspItems, &zero);
  }
  SHashObj *dedupMap = taosHashInit(8, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY),
                                    false, HASH_NO_LOCK);
  SArray   *dedupItems = taosArrayInit(4, sizeof(SResolveWorkItem));
  int32_t   origToDedupIdx[4] = {0, 0, 0, 0};
  int32_t   cacheHits = 0;

  int32_t rc = streamBatchTryCacheAndDedup(pCache, batch, outRspItems, dedupMap,
                                           dedupItems, origToDedupIdx, &cacheHits);
  EXPECT_EQ(rc, 0);
  EXPECT_EQ(cacheHits, 1);
  EXPECT_EQ(origToDedupIdx[0], -1);  // served from cache
  EXPECT_EQ(origToDedupIdx[1], 0);   // first occurrence -> slot 0
  EXPECT_EQ(origToDedupIdx[2], 0);   // dedup'd to same slot 0
  EXPECT_EQ(origToDedupIdx[3], 1);   // distinct -> slot 1
  EXPECT_EQ(2, (int)taosArrayGetSize(dedupItems));

  // The cache-hit slot must carry the cached code; clean any tagData first.
  auto *out0 = (SVTableRefResolveRspItem *)taosArrayGet(outRspItems, 0);
  EXPECT_EQ(out0->code, 7);

  taosArrayDestroy(batch);
  taosArrayDestroy(outRspItems);
  taosArrayDestroy(dedupItems);
  taosHashCleanup(dedupMap);
  freeCache(pCache);
}

TEST(VnodeStreamVTableHelpers, streamBatchTryCacheAndDedup_PrivateCacheDedupsAcrossUidChunks) {
  // Regression for the tag-only resolve (pCache == NULL) that the resolver
  // slices into uid batches: the call-private ref cache is the only structure
  // that spans batches, so it must exist even without a shared reader cache.
  // Without it the 2nd chunk re-resolves the remote ref the 1st chunk already
  // resolved (N chunks -> N RPCs instead of 1).
  SStreamVTableInfoCache view{};
  ASSERT_EQ(TSDB_CODE_SUCCESS, streamResolveCacheInit(&view, nullptr, /*createRefCache=*/true));
  ASSERT_NE(view.tblRefCache, nullptr);

  // Run one uid chunk exactly like streamCallResolveBatched's phase 1 does.
  auto runChunk = [&](int32_t chunkSize, int32_t *cacheHitsOut, int32_t *dedupN, SArray **outRsp) {
    SArray *batch = taosArrayInit(chunkSize, sizeof(SResolveWorkItem));
    ASSERT_NE(batch, nullptr);
    for (int32_t i = 0; i < chunkSize; ++i) {
      // Every child table of the chunk references the same remote tag.
      SResolveWorkItem w = mkWorkItem("db1", "remoteTb", "remoteTag", /*kind=*/1);
      w.originVtbUid = 1000 + i;
      taosArrayPush(batch, &w);
    }
    *outRsp = taosArrayInit(chunkSize, sizeof(SVTableRefResolveRspItem));
    ASSERT_NE(*outRsp, nullptr);
    for (int32_t i = 0; i < chunkSize; ++i) {
      SVTableRefResolveRspItem zero{};
      taosArrayPush(*outRsp, &zero);
    }
    SHashObj *dedupMap = taosHashInit(8, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), false,
                                      HASH_NO_LOCK);
    ASSERT_NE(dedupMap, nullptr);
    SArray *dedupItems = taosArrayInit(chunkSize, sizeof(SResolveWorkItem));
    ASSERT_NE(dedupItems, nullptr);
    std::vector<int32_t> orig(chunkSize, 0);

    int32_t rc = streamBatchTryCacheAndDedup(&view, batch, *outRsp, dedupMap, dedupItems,
                                            orig.data(), cacheHitsOut);
    EXPECT_EQ(rc, 0);
    *dedupN = (int32_t)taosArrayGetSize(dedupItems);

    taosArrayDestroy(batch);
    taosArrayDestroy(dedupItems);
    taosHashCleanup(dedupMap);
  };

  int32_t cacheHits = 0, dedupN = 0;
  SArray *outRsp1 = nullptr;
  runChunk(STREAM_VTB_RESOLVE_UID_CHUNK, &cacheHits, &dedupN, &outRsp1);
  EXPECT_EQ(cacheHits, 0);
  EXPECT_EQ(dedupN, 1);  // one remote ref for the whole chunk

  // Publish the resolved item, as streamBatchScatterAndPublish does.
  SVTableRefResolveRspItem resolved{};
  resolved.code = 9;
  streamTblRefCacheInsert(&view, "db1", "remoteTb", "remoteTag", /*kind=*/1, &resolved);

  // The next chunk is served entirely from the call-private cache: no dedup
  // items, hence no remote resolve RPC for it.
  SArray *outRsp2 = nullptr;
  runChunk(STREAM_VTB_RESOLVE_UID_CHUNK, &cacheHits, &dedupN, &outRsp2);
  EXPECT_EQ(cacheHits, STREAM_VTB_RESOLVE_UID_CHUNK);
  EXPECT_EQ(dedupN, 0);
  auto *first = (SVTableRefResolveRspItem *)taosArrayGet(outRsp2, 0);
  ASSERT_NE(first, nullptr);
  EXPECT_EQ(first->code, 9);

  taosArrayDestroy(outRsp1);
  taosArrayDestroy(outRsp2);
  streamResolveCacheDestroy(&view);
}

TEST(VnodeStreamVTableHelpers, streamBatchTryCacheAndDedup_PrivateCacheDedupsAcrossHopsForSingleUid) {
  // A single virtual table can reach the same remote column twice: `c1 -> T.x`
  // directly and `c2 -> V1.y -> T.x`. Hop 0 resolves both refs (one RPC to the
  // shared vnode); because T.x is published to the call-private cache, hop 1's
  // T.x is served from it instead of being resolved a second time. Gating the
  // ref cache on the uid count broke exactly this case.
  SStreamVTableInfoCache view{};
  ASSERT_EQ(TSDB_CODE_SUCCESS, streamResolveCacheInit(&view, nullptr, /*createRefCache=*/true));
  ASSERT_NE(view.tblRefCache, nullptr);

  // Run one hop exactly like streamCallResolveBatched's phase 1 does. first* reports
  // the response written into slot 0 (only meaningful when the hop has items).
  auto runHop = [&](const std::vector<SResolveWorkItem> &items, int32_t *cacheHitsOut, int32_t *dedupN,
                    int32_t *firstCode, bool *firstTerminated) {
    SArray *batch = taosArrayInit((int32_t)items.size(), sizeof(SResolveWorkItem));
    ASSERT_NE(batch, nullptr);
    for (const auto &w : items) taosArrayPush(batch, &w);
    SArray *outRsp = taosArrayInit((int32_t)items.size(), sizeof(SVTableRefResolveRspItem));
    ASSERT_NE(outRsp, nullptr);
    for (size_t i = 0; i < items.size(); ++i) {
      SVTableRefResolveRspItem zero{};
      taosArrayPush(outRsp, &zero);
    }
    SHashObj *dedupMap = taosHashInit(8, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), false,
                                      HASH_NO_LOCK);
    ASSERT_NE(dedupMap, nullptr);
    SArray *dedupItems = taosArrayInit((int32_t)items.size(), sizeof(SResolveWorkItem));
    ASSERT_NE(dedupItems, nullptr);
    std::vector<int32_t> orig(items.size(), 0);

    int32_t rc = streamBatchTryCacheAndDedup(&view, batch, outRsp, dedupMap, dedupItems,
                                            orig.data(), cacheHitsOut);
    EXPECT_EQ(rc, 0);
    *dedupN = (int32_t)taosArrayGetSize(dedupItems);

    auto *slot0 = (SVTableRefResolveRspItem *)taosArrayGet(outRsp, 0);
    *firstCode       = slot0->code;
    *firstTerminated = slot0->terminated;

    taosArrayDestroy(batch);
    taosArrayDestroy(outRsp);
    taosArrayDestroy(dedupItems);
    taosHashCleanup(dedupMap);
  };

  // Hop 0: the direct tag/col `T.x` and the indirect `V1.y`.
  std::vector<SResolveWorkItem> hop0 = {mkWorkItem("db1", "T", "x"),
                                        mkWorkItem("db1", "V1", "y")};
  int32_t cacheHits = 0, dedupN = 0, slotCode = 0;
  bool    slotTerminated = false;
  runHop(hop0, &cacheHits, &dedupN, &slotCode, &slotTerminated);
  EXPECT_EQ(cacheHits, 0);
  EXPECT_EQ(dedupN, 2);  // two distinct refs, one fan-out RPC to the shared vnode

  // Publish hop 0 results, as streamBatchScatterAndPublish does: `T.x` resolved,
  // and `V1.y` points at `T.x` for the next hop.
  SVTableRefResolveRspItem tx{};
  tx.code       = 3;
  tx.terminated = true;
  SVTableRefResolveRspItem vy{};
  vy.nextRef.hasRef = true;
  vy.nextRef.kind   = 0;
  std::snprintf(vy.nextRef.refDbName, sizeof(vy.nextRef.refDbName), "%s", "db1");
  std::snprintf(vy.nextRef.refTableName, sizeof(vy.nextRef.refTableName), "%s", "T");
  std::snprintf(vy.nextRef.refColName, sizeof(vy.nextRef.refColName), "%s", "x");
  streamTblRefCacheInsert(&view, "db1", "T", "x", /*kind*/0, &tx);
  streamTblRefCacheInsert(&view, "db1", "V1", "y", /*kind*/0, &vy);

  // Hop 1: `V1.y` resolved to `T.x`, which hop 0 already resolved.
  std::vector<SResolveWorkItem> hop1 = {mkWorkItem("db1", "T", "x")};
  runHop(hop1, &cacheHits, &dedupN, &slotCode, &slotTerminated);
  EXPECT_EQ(cacheHits, 1);
  EXPECT_EQ(dedupN, 0);  // no second resolve RPC for the converged ref
  // The cached entry itself must come back, not just any hit.
  EXPECT_EQ(slotCode, 3);
  EXPECT_TRUE(slotTerminated);

  streamResolveCacheDestroy(&view);
}

// A virtual table that maps no source column at all has nothing to be configured by the set table
// request, so a vtable stream reader treats itself as ready (see vnodeProcessStreamVTableInfoReq).
TEST(VnodeStreamVTableHelpers, streamVTableInfoHasColumnRefOnlyForMappedSources) {
  EXPECT_FALSE(streamVTableInfoHasColumnRef(nullptr));
  SStreamMsgVTableInfo info = {};
  EXPECT_FALSE(streamVTableInfoHasColumnRef(&info));

  info.infos = taosArrayInit(1, sizeof(VTableInfo));
  ASSERT_NE(nullptr, info.infos);
  auto *pInfo = (VTableInfo *)taosArrayReserve(info.infos, 1);
  ASSERT_NE(nullptr, pInfo);
  ASSERT_EQ(TSDB_CODE_SUCCESS, tInitDefaultSColRefWrapperByCols(&pInfo->cols, 2));
  EXPECT_FALSE(streamVTableInfoHasColumnRef(&info));

  pInfo->cols.pColRef[1].hasRef = true;
  EXPECT_TRUE(streamVTableInfoHasColumnRef(&info));
  pInfo->cols.pColRef[1].hasRef = false;

  ASSERT_EQ(TSDB_CODE_SUCCESS, tInitDefaultSColRefWrapperByTags(&pInfo->cols, 1, 100));
  EXPECT_FALSE(streamVTableInfoHasColumnRef(&info));
  pInfo->cols.pTagRef[0].hasRef = true;
  EXPECT_TRUE(streamVTableInfoHasColumnRef(&info));

  tDestroySStreamMsgVTableInfo(&info);
}

namespace {

SStreamTriggerReaderInfo *gPullReaderInfo = nullptr;
int32_t gPullResponseCode = TSDB_CODE_SUCCESS;
int32_t gPullResponseCount = 0;
int32_t gPullResponseContLen = 0;
std::vector<char> gPullResponseBody;
constexpr int32_t kMaxTestResponseBytes = 16 * 1024 * 1024;

bool readyForStreamRead(int64_t) { return true; }

void *getPullReaderInfo(int64_t, int64_t, void **taskAddr) {
  *taskAddr = nullptr;
  return gPullReaderInfo;
}

void capturePullResponse(SRpcMsg *response) {
  gPullResponseCode = response->code;
  ++gPullResponseCount;
  gPullResponseBody.clear();
  if (response->contLen > 0 && response->pCont != nullptr) {
    auto *data = static_cast<char *>(response->pCont);
    gPullResponseBody.assign(data, data + response->contLen);
  }
  rpcFreeCont(response->pCont);
}

int32_t dispatchPull(SVnode *vnode, SSTriggerPullRequestUnion &request, bool legacy = false) {
  int32_t length = tSerializeSTriggerPullRequest(nullptr, 0, &request.base);
  EXPECT_GT(length, 0);
  if (length <= 0) return TSDB_CODE_INVALID_MSG;
  std::vector<char> content(sizeof(SMsgHead) + length);
  EXPECT_EQ(length, tSerializeSTriggerPullRequest(content.data() + sizeof(SMsgHead), length, &request.base));
  if (legacy) content.pop_back();
  SRpcMsg message = {};
  message.msgType = TDMT_STREAM_TRIGGER_PULL;
  message.pCont = content.data();
  message.contLen = static_cast<int32_t>(content.size());
  gPullResponseCode = TSDB_CODE_SUCCESS;
  gPullResponseCount = 0;
  int32_t code = vnodeProcessStreamReaderMsg(vnode, &message, nullptr);
  EXPECT_EQ(1, gPullResponseCount);
  EXPECT_EQ(gPullResponseCode == TSDB_CODE_STREAM_NO_DATA ? 0 : gPullResponseCode, code);
  return code;
}

int32_t failBuildVTableList(SStreamTriggerReaderInfo *) {
  return TSDB_CODE_OUT_OF_MEMORY;
}

int32_t failWalResponseBlockEncode(const SSDataBlock *, char *, size_t, int32_t) {
  terrno = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  return -1;
}

int32_t nearOverflowWalResponseBlockEncodeSize(const SSDataBlock *block) {
  return block != nullptr && block->info.rows > 0 ? INT32_MAX - 512 : 0;
}

class VnodeStreamSetTableTest : public ::testing::Test {
 protected:
  void SetUp() override {
    task_.task.streamId = 101;
    task_.task.taskId = 202;
    reader_.pTask = &task_;
    reader_.isVtableStream = true;
    vnode_.config.vgId = 7;
    gPullReaderInfo = &reader_;
    ASSERT_EQ(TSDB_CODE_SUCCESS, initStreamTableListInfo(&reader_.tableList, UIDMAP_SINGLE));
    stub_.set(syncIsReadyForRead, readyForStreamRead);
    stub_.set(qStreamGetReaderInfo, getPullReaderInfo);
    stub_.set(tmsgSendRsp, capturePullResponse);
  }

  void TearDown() override {
    qStreamDestroyTableInfo(&reader_.tableList);
    qStreamDestroyTableInfo(&reader_.vSetTableList);
    tSimpleHashCleanup(reader_.uidHashTrigger);
    tSimpleHashCleanup(reader_.uidHashCalc);
    gPullReaderInfo = nullptr;
  }

  int32_t pull(int32_t type, SArray *uids = nullptr, bool legacy = false) {
    SSTriggerPullRequestUnion request = {};
    request.base.type = static_cast<decltype(request.base.type)>(type);
    request.base.streamId = task_.task.streamId;
    request.base.readerTaskId = task_.task.taskId;
    if (type == STRIGGER_PULL_TSDB_META || type == STRIGGER_PULL_TSDB_META_NEXT) {
      request.tsdbMetaReq.order = TSDB_ORDER_ASC;
      request.tsdbMetaReq.uids = uids;
    }
    return dispatchPull(&vnode_, request, legacy);
  }

  Stub stub_;
  SVnode vnode_ = {};
  SStreamReaderTask task_ = {};
  SStreamTriggerReaderInfo reader_ = {};
};

TEST_F(VnodeStreamSetTableTest, RejectsLastTimestampBeforeSetTable) {
  EXPECT_EQ(TSDB_CODE_STREAM_TASK_NOT_READY, pull(STRIGGER_PULL_LAST_TS));
}

TEST_F(VnodeStreamSetTableTest, RejectsMetadataContinuationBeforeSetTable) {
  EXPECT_EQ(TSDB_CODE_STREAM_TASK_NOT_READY, pull(STRIGGER_PULL_TSDB_META_NEXT));
}

TEST_F(VnodeStreamSetTableTest, RejectsDataRequestsBeforeSetTable) {
  const int32_t requestTypes[] = {
      STRIGGER_PULL_FIRST_TS, STRIGGER_PULL_TSDB_META, STRIGGER_PULL_TSDB_TS_DATA,
      STRIGGER_PULL_TSDB_TRIGGER_DATA, STRIGGER_PULL_TSDB_TRIGGER_DATA_NEXT,
      STRIGGER_PULL_TSDB_CALC_DATA, STRIGGER_PULL_TSDB_CALC_DATA_NEXT,
      STRIGGER_PULL_TSDB_DATA, STRIGGER_PULL_TSDB_DATA_NEXT,
      STRIGGER_PULL_WAL_META_NEW, STRIGGER_PULL_WAL_DATA_NEW,
      STRIGGER_PULL_WAL_META_DATA_NEW, STRIGGER_PULL_WAL_CALC_DATA_NEW};
  for (int32_t type : requestTypes) {
    SCOPED_TRACE(type);
    EXPECT_EQ(TSDB_CODE_STREAM_TASK_NOT_READY, pull(type));
  }
}

TEST_F(VnodeStreamSetTableTest, AllowsLastTimestampAfterEmptySetTable) {
  ASSERT_EQ(TSDB_CODE_SUCCESS, pull(STRIGGER_PULL_SET_TABLE));
  EXPECT_EQ(TSDB_CODE_SUCCESS, pull(STRIGGER_PULL_LAST_TS));
}

TEST_F(VnodeStreamSetTableTest, FailedSetTableInvalidatesPreviousState) {
  ASSERT_EQ(TSDB_CODE_SUCCESS, pull(STRIGGER_PULL_SET_TABLE));
  stub_.set(qBuildVTableList, failBuildVTableList);
  ASSERT_EQ(TSDB_CODE_OUT_OF_MEMORY, pull(STRIGGER_PULL_SET_TABLE));
  EXPECT_EQ(TSDB_CODE_STREAM_TASK_NOT_READY, pull(STRIGGER_PULL_LAST_TS));
  stub_.reset(qBuildVTableList);
  ASSERT_EQ(TSDB_CODE_SUCCESS, pull(STRIGGER_PULL_SET_TABLE));
  EXPECT_EQ(TSDB_CODE_SUCCESS, pull(STRIGGER_PULL_LAST_TS));
}

// A not-ready reader is a recoverable state: the trigger must be able to tell it apart from a
// missing task and republish the binding instead of failing the whole stream.
TEST_F(VnodeStreamSetTableTest, NotReadyIsDistinctFromMissingTask) {
  const int32_t code = pull(STRIGGER_PULL_TSDB_DATA);
  EXPECT_EQ(TSDB_CODE_STREAM_TASK_NOT_READY, code);
  EXPECT_NE(TSDB_CODE_STREAM_TASK_NOT_EXIST, code);
  EXPECT_EQ(TSDB_CODE_STREAM_TASK_NOT_READY, gPullResponseCode);
}

TEST_F(VnodeStreamSetTableTest, LegacyWalPullReportsMissingTaskBeforeBinding) {
  EXPECT_EQ(TSDB_CODE_STREAM_TASK_NOT_EXIST, pull(STRIGGER_PULL_WAL_META_NEW, nullptr, true));
  EXPECT_EQ(TSDB_CODE_STREAM_TASK_NOT_EXIST, gPullResponseCode);
}

TEST_F(VnodeStreamSetTableTest, NormalTableDoesNotRequireSetTable) {
  reader_.isVtableStream = false;
  EXPECT_EQ(TSDB_CODE_SUCCESS, pull(STRIGGER_PULL_LAST_TS));
}

TEST_F(VnodeStreamSetTableTest, GroupColumnsDoNotRequireSetTable) {
  EXPECT_EQ(TSDB_CODE_STREAM_NO_CONTEXT, pull(STRIGGER_PULL_GROUP_COL_VALUE));
}

// Drive the real metadata request/session code; replace only the storage boundary.
// A TSDB reader accepts one schema identity, even when all schemas have version 1.
class VnodeStreamMetaSchemaTest : public VnodeStreamSetTableTest {
 protected:
  static VnodeStreamMetaSchemaTest *active_;
  struct Reader {
    SSDataBlock               *block;
    std::vector<STableKeyInfo> tables;
    size_t                     position = 0;
    int32_t                    repeats = 0;
  };

  void SetUp() override {
    VnodeStreamSetTableTest::SetUp();
    active_ = this;
    reader_.vTableReady = true;
    ASSERT_EQ(0, initStreamTableListInfo(&reader_.vSetTableList, UIDMAP_SINGLE));
    reader_.tsSchemas = taosArrayInit(1, sizeof(SSchema));
    ASSERT_NE(nullptr, reader_.tsSchemas);
    ASSERT_EQ(0, qStreamBuildSchema(reader_.tsSchemas, TSDB_DATA_TYPE_TIMESTAMP, sizeof(int64_t), 1));
    reader_.streamTaskMap = taosHashInit(8, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT), false, HASH_NO_LOCK);
    ASSERT_NE(nullptr, reader_.streamTaskMap);
    taosHashSetFreeFp(reader_.streamTaskMap, releaseStreamTask);
    reader_.storageApi.tsdReader.tsdReaderOpen = openReader;
    reader_.storageApi.tsdReader.tsdReaderClose = closeReader;
    reader_.storageApi.tsdReader.tsdNextDataBlock = nextBlock;
    reader_.storageApi.tsdReader.tsdReaderReleaseDataBlock = [](void *) {};
    stub_.set(tmsgSendRsp, captureResponse);
  }

  void TearDown() override {
    taosHashCleanup(reader_.streamTaskMap);
    EXPECT_EQ(opens_, closes_);
    taosArrayDestroy(reader_.tsSchemas);
    active_ = nullptr;
    VnodeStreamSetTableTest::TearDown();
  }

  void addTable(uint64_t uid, uint64_t suid) { ASSERT_EQ(0, qStreamSetTableList(&reader_.vSetTableList, uid, suid)); }

  static int32_t openReader(void *, SQueryTableDataCond *cond, void *list, int32_t count, SSDataBlock *block,
                            void **out, const char *, SHashObj **) {
    auto *self = active_;
    *out = nullptr;
    if (self->failOpen_ == self->opens_ + 1) return TSDB_CODE_OUT_OF_MEMORY;
    auto *tables = static_cast<STableKeyInfo *>(list);
    for (int32_t i = 0; i < count; ++i) {
      EXPECT_EQ(tables[i].groupId, cond->suid);
      EXPECT_NE(0, tables[i].uid);
      if (cond->suid == 0) EXPECT_EQ(1, count);
    }
    EXPECT_EQ(TSDB_ORDER_ASC, cond->order);
    EXPECT_EQ(0, cond->endVersion);
    EXPECT_EQ(self->opens_, self->closes_);
    auto *reader = &self->currentReader_;
    *reader = Reader{};
    reader->block = block;
    if (count > 0) reader->tables.assign(tables, tables + count);
    *out = reader;
    ++self->opens_;
    return 0;
  }

  static void closeReader(void *handle) {
    if (handle == nullptr) return;
    EXPECT_EQ(&active_->currentReader_, handle);
    active_->currentReader_.tables.clear();
    ++active_->closes_;
  }

  static int32_t nextBlock(void *handle, bool *hasNext) {
    auto *reader = static_cast<Reader *>(handle);
    if (active_->failRead_) return TSDB_CODE_OUT_OF_MEMORY;
    *hasNext = reader->position < reader->tables.size();
    if (!*hasNext) return 0;
    reader->block->info.id.uid = reader->tables[reader->position].uid;
    reader->block->info.rows = 2;
    reader->block->info.window.skey = 10;
    reader->block->info.window.ekey = 20;
    if (++reader->repeats >= active_->blocksPerTable_) {
      ++reader->position;
      reader->repeats = 0;
    }
    return 0;
  }

  static void captureResponse(SRpcMsg *response) {
    gPullResponseCode = response->code;
    ++gPullResponseCount;
    if (response->code == 0 && response->contLen > 0) {
      SSDataBlock block = {};
      const char *end = nullptr;
      EXPECT_EQ(0, blockDecodeBounded(&block, static_cast<const char *>(response->pCont), response->contLen, &end));
      auto *uids = static_cast<SColumnInfoData *>(taosArrayGet(block.pDataBlock, 2));
      for (int32_t i = 0; i < block.info.rows; ++i) {
        active_->uids_.push_back(*reinterpret_cast<uint64_t *>(colDataGetData(uids, i)));
      }
      blockDataFreeRes(&block);
    }
    rpcFreeCont(response->pCont);
  }

  void mockEmptyFirstLastScan() {
    stub_.set(tmsgSendRsp, capturePullResponse);
    reader_.storageApi.tsdReader.tsdCreateFirstLastTsIter = [](void *, STimeWindow *, SVersionRange *, uint64_t suid,
                                                               void *, int32_t count, int32_t, void **out,
                                                               const char *) -> int32_t {
      EXPECT_EQ(0, suid);
      EXPECT_EQ(1, count);
      *out = active_;
      ++active_->opens_;
      return 0;
    };
    reader_.storageApi.tsdReader.tsdNextFirstLastTsBlock = [](void *, SSDataBlock *, bool *hasNext) -> int32_t {
      *hasNext = false;
      return 0;
    };
    reader_.storageApi.tsdReader.tsdDestroyFirstLastTsIter = [](void *) { ++active_->closes_; };
  }

  int32_t               opens_ = 0;
  int32_t               closes_ = 0;
  int32_t               failOpen_ = 0;
  int32_t               blocksPerTable_ = 1;
  bool                  failRead_ = false;
  Reader                currentReader_;
  std::vector<uint64_t> uids_;
};

VnodeStreamMetaSchemaTest *VnodeStreamMetaSchemaTest::active_ = nullptr;

TEST_F(VnodeStreamMetaSchemaTest, SeparatesSchemasAndKeepsSiblingTablesTogether) {
  addTable(101, 1000);
  addTable(201, 2000);
  addTable(102, 1000);
  ASSERT_EQ(0, pull(STRIGGER_PULL_TSDB_META));
  std::sort(uids_.begin(), uids_.end());
  EXPECT_EQ((std::vector<uint64_t>{101, 102, 201}), uids_);
  EXPECT_EQ(2, opens_);
  EXPECT_EQ(0, taosHashGetSize(reader_.streamTaskMap));
}

TEST_F(VnodeStreamMetaSchemaTest, IsolatesOrdinaryTablesWithZeroSuid) {
  addTable(101, 0);
  addTable(102, 0);
  ASSERT_EQ(0, pull(STRIGGER_PULL_TSDB_META));
  EXPECT_EQ((std::vector<uint64_t>{101, 102}), uids_);
  EXPECT_EQ(2, opens_);
}

TEST_F(VnodeStreamMetaSchemaTest, ContinuationRetainsOriginalTableSnapshot) {
  addTable(101, 1000);
  addTable(201, 2000);
  blocksPerTable_ = STREAM_RETURN_ROWS_NUM;
  ASSERT_EQ(0, pull(STRIGGER_PULL_TSDB_META));
  ASSERT_EQ(STREAM_RETURN_ROWS_NUM, uids_.size());
  EXPECT_EQ(1, taosHashGetSize(reader_.streamTaskMap));
  qStreamClearTableInfo(&reader_.vSetTableList);
  addTable(301, 3000);
  ASSERT_EQ(0, pull(STRIGGER_PULL_TSDB_META_NEXT));
  ASSERT_EQ(2 * STREAM_RETURN_ROWS_NUM, uids_.size());
  EXPECT_EQ(101, uids_.front());
  EXPECT_EQ(201, uids_.back());
  ASSERT_EQ(0, pull(STRIGGER_PULL_TSDB_META_NEXT));
  EXPECT_EQ(0, taosHashGetSize(reader_.streamTaskMap));
  EXPECT_EQ(2, opens_);
}

TEST_F(VnodeStreamMetaSchemaTest, EmptySnapshotFinishesWithoutRows) {
  ASSERT_EQ(0, pull(STRIGGER_PULL_TSDB_META));
  EXPECT_TRUE(uids_.empty());
  EXPECT_EQ(0, taosHashGetSize(reader_.streamTaskMap));
}

TEST_F(VnodeStreamMetaSchemaTest, FilteredRollupMetadataDoesNotReleaseRetrievedBlock) {
  addTable(101, 1000);
  addTable(102, 1000);
  SColumnNode timestamp = {};
  timestamp.node.type = QUERY_NODE_COLUMN;
  timestamp.node.resType.type = TSDB_DATA_TYPE_TIMESTAMP;
  timestamp.node.resType.bytes = sizeof(int64_t);
  timestamp.colId = PRIMARYKEY_TIMESTAMP_COL_ID;
  STargetNode target = {};
  target.pExpr = reinterpret_cast<SNode *>(&timestamp);
  ASSERT_EQ(0, nodesListMakeAppend(&reader_.triggerCols, reinterpret_cast<SNode *>(&target)));
  std::unique_ptr<SNodeList, decltype(&nodesClearList)> columns(reader_.triggerCols, nodesClearList);
  SSDataBlock *templateBlock = nullptr;
  ASSERT_EQ(0, createDataBlock(&templateBlock));
  std::unique_ptr<SSDataBlock, decltype(&blockDataDestroy)> block(templateBlock, blockDataDestroy);
  auto column = createColumnInfoData(TSDB_DATA_TYPE_TIMESTAMP, sizeof(int64_t), PRIMARYKEY_TIMESTAMP_COL_ID);
  ASSERT_EQ(0, blockDataAppendColInfo(block.get(), &column));
  reader_.triggerResBlock = block.get();
  reader_.pFilterInfo = reinterpret_cast<SFilterInfo *>(&reader_);
  reader_.isRollupReader = true;
  stub_.set(qStreamFilter, +[](SSDataBlock *data, void *, SColumnInfoData **) -> int32_t {
    if (data->info.id.uid == 101) data->info.rows = 0;
    return 0;
  });
  reader_.storageApi.tsdReader.tsdReaderRetrieveDataBlock = [](void *handle, SSDataBlock **out) -> int32_t {
    auto *data = static_cast<Reader *>(handle)->block;
    int32_t code = blockDataEnsureCapacity(data, 2);
    if (code != 0) return code;
    auto *col = static_cast<SColumnInfoData *>(taosArrayGet(data->pDataBlock, 0));
    int64_t first = 10;
    int64_t last = 20;
    code = colDataSetVal(col, 0, reinterpret_cast<const char *>(&first), false);
    if (code != 0) return code;
    code = colDataSetVal(col, 1, reinterpret_cast<const char *>(&last), false);
    if (code != 0) return code;
    *out = data;
    return 0;
  };
  reader_.storageApi.tsdReader.tsdReaderReleaseDataBlock = [](void *) {
    ADD_FAILURE() << "Retrieving the block already released the reader";
  };

  for (bool withPresence : {false, true}) {
    SCOPED_TRACE(withPresence);
    uids_.clear();
    SSTriggerPullRequestUnion request = {};
    request.base.type = STRIGGER_PULL_TSDB_META;
    request.base.streamId = task_.task.streamId;
    request.base.readerTaskId = task_.task.taskId;
    request.tsdbMetaReq.order = TSDB_ORDER_ASC;
    request.tsdbMetaReq.withWindowPresence = withPresence;
    ASSERT_EQ(0, dispatchPull(&vnode_, request));
    EXPECT_EQ((std::vector<uint64_t>{102}), uids_);
  }
}

TEST_F(VnodeStreamMetaSchemaTest, PreviewUidSelectionDoesNotScanOtherGroups) {
  addTable(101, 1000);
  addTable(102, 1000);
  for (uint64_t uid = 200; uid < 328; ++uid) addTable(uid, uid * 10);
  SArray *selected = taosArrayInit(2, sizeof(int64_t));
  ASSERT_NE(nullptr, selected);
  std::unique_ptr<SArray, decltype(&taosArrayDestroy)> cleanup(selected, taosArrayDestroy);
  for (int64_t uid : {101, 102}) ASSERT_NE(nullptr, taosArrayPush(selected, &uid));
  ASSERT_EQ(0, pull(STRIGGER_PULL_TSDB_META, selected));
  EXPECT_EQ((std::vector<uint64_t>{101, 102}), uids_);
  EXPECT_EQ(1, opens_);
  taosArrayClear(selected);
  uids_.clear();
  ASSERT_EQ(0, pull(STRIGGER_PULL_TSDB_META, selected));
  EXPECT_TRUE(uids_.empty());
  EXPECT_EQ(0, taosHashGetSize(reader_.streamTaskMap));
}

TEST_F(VnodeStreamMetaSchemaTest, LaterGroupOpenFailureReleasesSession) {
  addTable(101, 1000);
  addTable(201, 2000);
  failOpen_ = 2;
  EXPECT_EQ(TSDB_CODE_OUT_OF_MEMORY, pull(STRIGGER_PULL_TSDB_META));
  EXPECT_EQ(0, taosHashGetSize(reader_.streamTaskMap));
  EXPECT_EQ(opens_, closes_);
}

TEST_F(VnodeStreamMetaSchemaTest, ReadFailureReleasesSession) {
  addTable(101, 1000);
  failRead_ = true;
  EXPECT_EQ(TSDB_CODE_OUT_OF_MEMORY, pull(STRIGGER_PULL_TSDB_META));
  EXPECT_EQ(0, taosHashGetSize(reader_.streamTaskMap));
  EXPECT_EQ(opens_, closes_);
}

TEST_F(VnodeStreamMetaSchemaTest, DeletedSnapshotEntriesAreNotRead) {
  addTable(101, 1000);
  addTable(201, 2000);
  ASSERT_EQ(0, qStreamRemoveTableList(&reader_.vSetTableList, 101));
  ASSERT_EQ(0, pull(STRIGGER_PULL_TSDB_META));
  EXPECT_EQ((std::vector<uint64_t>{201}), uids_);
  EXPECT_EQ(1, opens_);
}

TEST_F(VnodeStreamMetaSchemaTest, LastTimestampAlsoIsolatesOrdinarySchemas) {
  addTable(101, 0);
  addTable(102, 0);
  mockEmptyFirstLastScan();
  ASSERT_EQ(0, pull(STRIGGER_PULL_LAST_TS));
  EXPECT_EQ(2, opens_);
}

TEST_F(VnodeStreamMetaSchemaTest, FirstTimestampReturnsStorageReadError) {
  addTable(101, 0);
  mockEmptyFirstLastScan();
  reader_.storageApi.tsdReader.tsdNextFirstLastTsBlock = [](void *, SSDataBlock *, bool *) -> int32_t {
    return TSDB_CODE_FILE_CORRUPTED;
  };
  EXPECT_EQ(TSDB_CODE_FILE_CORRUPTED, pull(STRIGGER_PULL_FIRST_TS));
  EXPECT_EQ(1, opens_);
}

// Exercise serialized Reader requests against real WAL segments, including
// retention between the index and data passes.
class VnodeStreamWalRecoveryTest : public VnodeStreamSetTableTest {
 protected:
  virtual bool txnFiles() const { return false; }
  static void SetUpTestCase() { ASSERT_EQ(0, walInit(nullptr)); }
  static void TearDownTestCase() { walCleanUp(); }

  void SetUp() override {
    VnodeStreamSetTableTest::SetUp();
    active_ = this;
    reader_.vTableReady = true;
    vnode_.config.tsdbCfg.keep2 = 100 * 365 * 24 * 60;
    path_ = std::string(TD_TMP_DIR_PATH) + "stream-wal-recovery-" + std::to_string(taosGetTimestampUs());
    SWalCfg cfg = {};
    cfg.vgId = 7;
    cfg.enableTxnFile = txnFiles();
    cfg.committed = -1;
    cfg.rollPeriod = -1;
    cfg.segSize = 1;
    cfg.retentionPeriod = 0;
    cfg.retentionSize = 0;
    cfg.level = TAOS_WAL_FSYNC;
    vnode_.pWal = walOpen(path_.c_str(), &cfg);
    ASSERT_NE(nullptr, vnode_.pWal);
    // walOpen converts KB to bytes; force one record per segment without sleeps.
    vnode_.pWal->cfg.segSize = 1;

    reader_.uidHashTrigger = tSimpleHashInit(8, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY));
    reader_.uidHashCalc = tSimpleHashInit(8, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY));
    columns_ = tSimpleHashInit(2, taosGetDefaultHashFunction(TSDB_DATA_TYPE_SMALLINT));
    int16_t slot = 1;
    int16_t colId = 2;
    ASSERT_EQ(0, tSimpleHashPut(columns_, &slot, sizeof(slot), &colId, sizeof(colId)));
    reader_.triggerTableSchemaMapVTable =
        taosHashInit(8, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT), false, HASH_NO_LOCK);
    SSchema schema[2] = {};
    schema[0].colId = PRIMARYKEY_TIMESTAMP_COL_ID;
    schema[0].type = TSDB_DATA_TYPE_TIMESTAMP;
    schema[0].bytes = sizeof(int64_t);
    schema[1].colId = 2;
    schema[1].type = TSDB_DATA_TYPE_BIGINT;
    schema[1].bytes = sizeof(int64_t);
    schema_ = tBuildTSchema(schema, 2, 1);
    ASSERT_NE(nullptr, schema_);
    for (int64_t uid : {101LL, 102LL}) {
      int64_t key[2] = {0, uid};
      ASSERT_EQ(0, tSimpleHashPut(reader_.uidHashTrigger, key, sizeof(key), &columns_, sizeof(columns_)));
      ASSERT_EQ(0, tSimpleHashPut(reader_.uidHashCalc, key, sizeof(key), &columns_, sizeof(columns_)));
      ASSERT_EQ(0, taosHashPut(reader_.triggerTableSchemaMapVTable, &uid, sizeof(uid), &schema_, sizeof(schema_)));
    }
    ASSERT_EQ(0, createDataBlock(&reader_.triggerBlock));
    for (int i = 0; i < 3; ++i) {
      SColumnInfoData column = {};
      column.info.colId = i == 2 ? -1 : schema[i].colId;
      column.info.type = i == 0 ? TSDB_DATA_TYPE_TIMESTAMP : TSDB_DATA_TYPE_BIGINT;
      column.info.bytes = sizeof(int64_t);
      ASSERT_EQ(0, blockDataAppendColInfo(reader_.triggerBlock, &column));
    }
    reader_.calcBlock = reader_.triggerBlock;
    stub_.set(tmsgSendRsp, captureResponse);
  }

  void TearDown() override {
    stub_.reset(walFetchHead);
    stub_.reset(walNextStreamMsg);
    stub_.reset(walReaderSeekVer);
    stub_.reset(taosClockGetTime);
    blockDataDestroy(static_cast<SSDataBlock *>(reader_.metaBlock));
    blockDataDestroy(reader_.triggerBlock);
    taosHashCleanup(reader_.triggerTableSchemaMapVTable);
    taosMemoryFree(schema_);
    tSimpleHashCleanup(columns_);
    walClose(vnode_.pWal);
    taosRemoveDir(path_.c_str());
    active_ = nullptr;
    VnodeStreamSetTableTest::TearDown();
  }

  void append(int64_t ver, int64_t uid = 101, std::initializer_list<int64_t> offsets = {0},
              int8_t dataFlag = CV_FLAG_VALUE, int64_t suid = 0) {
    SSubmitReq2 submit{};
    submit.aSubmitTbData = taosArrayInit(1, sizeof(SSubmitTbData));
    addSubmitTable(submit, ver, uid, offsets, dataFlag, suid);
    appendSubmitRequest(ver, submit);
  }

  void addSubmitTable(SSubmitReq2 &submit, int64_t ver, int64_t uid, std::initializer_list<int64_t> offsets,
                      int8_t dataFlag = CV_FLAG_VALUE, int64_t suid = 0) {
    SSubmitTbData table = {};
    table.uid = uid;
    table.suid = suid;
    table.sver = 1;
    table.flags = SUBMIT_REQ_COLUMN_DATA_FORMAT;
    table.aCol = taosArrayInit(2, sizeof(SColData));
    for (int16_t cid = 1; cid <= 2; ++cid) {
      SColData column = {};
      tColDataInit(&column, cid, cid == 1 ? TSDB_DATA_TYPE_TIMESTAMP : TSDB_DATA_TYPE_BIGINT, 0);
      SColVal value = {};
      value.cid = cid;
      value.flag = cid == 1 ? CV_FLAG_VALUE : dataFlag;
      value.value.type = column.type;
      for (int64_t offset : offsets) {
        value.value.val = (cid == 1 ? 1000 : 2000) + ver + offset;
        ASSERT_EQ(0, tColDataAppendValue(&column, &value));
      }
      ASSERT_NE(nullptr, taosArrayPush(table.aCol, &column));
    }
    ASSERT_NE(nullptr, taosArrayPush(submit.aSubmitTbData, &table));
  }

  void appendRows(int64_t ver, int64_t uid, std::initializer_list<int64_t> timestamps,
                  std::initializer_list<int8_t> flags = {}) {
    SSubmitTbData table{};
    table.uid = uid;
    table.sver = 1;
    table.aRowP = taosArrayInit(timestamps.size(), sizeof(SRow *));
    ASSERT_TRUE(flags.size() == 0 || flags.size() == timestamps.size());
    auto flag = flags.begin();
    for (int64_t ts : timestamps) {
      SColVal vals[2]{};
      vals[0].cid = PRIMARYKEY_TIMESTAMP_COL_ID;
      vals[0].value.type = TSDB_DATA_TYPE_TIMESTAMP;
      vals[0].value.val = ts;
      vals[1].cid = 2;
      if (flag != flags.end()) vals[1].flag = *flag++;
      vals[1].value.type = TSDB_DATA_TYPE_BIGINT;
      vals[1].value.val = ts + 1000;
      SArray cells{};
      cells.size = cells.capacity = 2;
      cells.elemSize = sizeof(SColVal);
      cells.pData = vals;
      SRowBuildScanInfo scan{};
      SRow             *row = nullptr;
      ASSERT_EQ(0, tRowBuild(&cells, schema_, &row, &scan));
      ASSERT_NE(nullptr, taosArrayPush(table.aRowP, &row));
    }
    appendSubmit(ver, table);
  }

  void appendSubmit(int64_t ver, SSubmitTbData &table) {
    SSubmitReq2 submit{};
    submit.aSubmitTbData = taosArrayInit(1, sizeof(SSubmitTbData));
    ASSERT_NE(nullptr, taosArrayPush(submit.aSubmitTbData, &table));
    appendSubmitRequest(ver, submit);
  }

  void appendSubmitRequest(int64_t ver, SSubmitReq2 &submit) {
    int32_t length = 0;
    int32_t code = 0;
    tEncodeSize(tEncodeSubmitReq, &submit, length, code);
    ASSERT_EQ(0, code);
    std::vector<char> body(sizeof(SSubmitReq2Msg) + length);
    SEncoder          encoder = {};
    tEncoderInit(&encoder, reinterpret_cast<uint8_t *>(body.data()) + sizeof(SSubmitReq2Msg), length);
    ASSERT_EQ(0, tEncodeSubmitReq(&encoder, &submit));
    tEncoderClear(&encoder);
    tDestroySubmitReq(&submit, TSDB_MSG_FLG_ENCODE);
    appendSubmitBody(ver, body);
  }

  void appendSubmitBody(int64_t ver, std::vector<char> &body) {
    SWalSyncInfo sync = {};
    ASSERT_EQ(0, walAppendLog(vnode_.pWal, ver, TDMT_VND_SUBMIT, sync, body.data(), body.size(), 0, nullptr));
    ASSERT_EQ(0, walCommit(vnode_.pWal, ver));
    walApplyVer(vnode_.pWal, ver);
  }

  void recycleBefore(int64_t ver) {
    ASSERT_EQ(0, walBeginSnapshot(vnode_.pWal, ver - 1, 0));
    ASSERT_EQ(0, walEndSnapshot(vnode_.pWal, false));
    ASSERT_EQ(ver, walGetFirstVer(vnode_.pWal));
  }

  void appendAt(int64_t ver, int64_t ingestUs) {
    ingestUs_ = ingestUs;
    stub_.set(taosClockGetTime, ingestTime);
    append(ver);
    stub_.reset(taosClockGetTime);
    ASSERT_EQ(ingestUs, vnode_.pWal->writeHead.head.ingestTs);
  }

  void appendEmptySubmitAt(int64_t ver, int64_t ingestUs) {
    ingestUs_ = ingestUs;
    stub_.set(taosClockGetTime, ingestTime);
    SSubmitReq2 submit{};
    submit.aSubmitTbData = taosArrayInit(0, sizeof(SSubmitTbData));
    ASSERT_NE(nullptr, submit.aSubmitTbData);
    appendSubmitRequest(ver, submit);
    stub_.reset(taosClockGetTime);
    ASSERT_EQ(ingestUs, vnode_.pWal->writeHead.head.ingestTs);
  }

  void requestMeta(int64_t cursor, int64_t cutoffNs, int32_t expectedCode, int64_t expectedCursor,
                   std::initializer_list<int64_t> expectedVersions, int64_t widthRefreshVer = -1,
                   bool restartReplayLookup = false, int64_t restartReplayCutoffUs = 0,
                   int64_t restartReplayEndVer = 0, bool expectedReplayStartResolved = false,
                   int64_t expectedReplayStartVer = 0, bool requireAllVersions = false,
                   bool expectedScanIncomplete = false, int64_t expectedVerTime = -1,
                   int64_t historyVersion = 0) {
    SSTriggerPullRequestUnion req = {};
    req.base.type = STRIGGER_PULL_WAL_META_NEW;
    req.base.streamId = task_.task.streamId;
    req.base.readerTaskId = task_.task.taskId;
    req.walMetaNewReq.lastVer = cursor;
    req.walMetaNewReq.ctime = cutoffNs;
    req.walMetaNewReq.requireAllVersions = requireAllVersions;
    req.walMetaNewReq.restartReplayLookup = restartReplayLookup;
    req.walMetaNewReq.restartReplayCutoffUs = restartReplayCutoffUs;
    req.walMetaNewReq.restartReplayEndVer = restartReplayEndVer;
    req.walMetaNewReq.historyVersion = historyVersion;
    int32_t length = tSerializeSTriggerPullRequest(nullptr, 0, &req.base);
    ASSERT_GT(length, 0);
    std::vector<char> content(sizeof(SMsgHead) + length);
    ASSERT_EQ(length, tSerializeSTriggerPullRequest(content.data() + sizeof(SMsgHead), length, &req.base));
    SRpcMsg msg = {};
    msg.msgType = TDMT_STREAM_TRIGGER_PULL;
    msg.pCont = content.data();
    msg.contLen = static_cast<int32_t>(content.size());
    response_.clear();
    gPullResponseCount = 0;
    const int32_t code = vnodeProcessStreamReaderMsg(&vnode_, &msg, nullptr);
    ASSERT_EQ(expectedCode == TSDB_CODE_STREAM_NO_DATA ? 0 : expectedCode, code);
    ASSERT_EQ(1, gPullResponseCount);
    ASSERT_EQ(expectedCode, gPullResponseCode);
    if (expectedCode == TSDB_CODE_STREAM_NO_DATA) {
      int32_t payloadLen = static_cast<int32_t>(response_.size());
      bool    replayStartResolved = false;
      int64_t replayStartVer = 0;
      if (payloadLen >= static_cast<int32_t>(4 * sizeof(int64_t))) {
        int64_t marker = 0;
        memcpy(&marker, response_.data() + payloadLen - 2 * sizeof(int64_t), sizeof(marker));
        if (marker == STREAM_WAL_EMPTY_REPLAY_MARKER) {
          memcpy(&replayStartVer, response_.data() + payloadLen - sizeof(int64_t),
                 sizeof(replayStartVer));
          replayStartResolved = true;
          payloadLen -= 2 * sizeof(int64_t);
        }
      }
      ASSERT_TRUE(payloadLen == static_cast<int32_t>(2 * sizeof(int64_t)) ||
                  payloadLen == static_cast<int32_t>(3 * sizeof(int64_t)));
      int64_t nextVer = -1;
      int64_t verTime = 0;
      memcpy(&nextVer, response_.data(), sizeof(nextVer));
      memcpy(&verTime, response_.data() + sizeof(int64_t), sizeof(verTime));
      bool scanIncomplete = false;
      if (payloadLen == static_cast<int32_t>(3 * sizeof(int64_t))) {
        int64_t flag = 0;
        memcpy(&flag, response_.data() + 2 * sizeof(int64_t), sizeof(flag));
        ASSERT_TRUE(flag == 0 || flag == 1);
        scanIncomplete = flag == 1;
      }
      EXPECT_EQ(expectedCursor, nextVer);
      EXPECT_EQ(expectedScanIncomplete, scanIncomplete);
      if (expectedVerTime >= 0) {
        EXPECT_EQ(expectedVerTime, verTime);
      }
      EXPECT_EQ(expectedReplayStartResolved, replayStartResolved);
      if (expectedReplayStartResolved) {
        EXPECT_EQ(expectedReplayStartVer, replayStartVer);
      }
    } else if (expectedCode == 0) {
      SSDataBlock        meta = {};
      SSDataBlock        deleted = {};
      SSDataBlock        tables = {};
      SSTriggerWalNewRsp rsp = {};
      rsp.metaBlock = &meta;
      rsp.deleteBlock = &deleted;
      rsp.tableBlock = &tables;
      EXPECT_EQ(0, tDeserializeSStreamWalDataResponse(response_.data(), response_.size(), &rsp, nullptr));
      EXPECT_EQ(expectedCursor, rsp.ver);
      EXPECT_EQ(expectedScanIncomplete, rsp.walScanIncomplete);
      if (expectedVerTime >= 0) {
        EXPECT_EQ(expectedVerTime, rsp.verTime);
      }
      EXPECT_EQ(expectedReplayStartResolved, rsp.restartReplayResolved);
      if (expectedReplayStartResolved) {
        EXPECT_EQ(expectedReplayStartVer, rsp.replayStartVer);
      }
      if (widthRefreshVer >= 0) {
        EXPECT_EQ(1, tables.info.rows);
        if (tables.info.rows == 1) {
          auto *version = static_cast<SColumnInfoData *>(taosArrayGet(tables.pDataBlock, 1));
          auto *kind = static_cast<SColumnInfoData *>(taosArrayGet(tables.pDataBlock, 2));
          EXPECT_EQ(widthRefreshVer, *reinterpret_cast<int64_t *>(colDataGetData(version, 0)));
          EXPECT_EQ(TABLE_BLOCK_REFRESH_WIDTH, *reinterpret_cast<int8_t *>(colDataGetData(kind, 0)));
        }
      }
      EXPECT_EQ(expectedVersions.size(), meta.info.rows);
      std::vector<int64_t> actual;
      if (meta.info.rows > 0) {
        auto *versions = static_cast<SColumnInfoData *>(taosArrayGet(meta.pDataBlock, 3));
        for (int32_t i = 0; i < meta.info.rows; ++i) {
          actual.push_back(*reinterpret_cast<int64_t *>(colDataGetData(versions, i)));
        }
      }
      EXPECT_EQ(std::vector<int64_t>(expectedVersions), actual);
      blockDataFreeRes(&meta);
      blockDataFreeRes(&deleted);
      blockDataFreeRes(&tables);
    }
  }

  void requestRestartMetaData(int64_t cursor, int64_t restartEndVer, int64_t restartCutoffUs,
                              int64_t expectedCursor, int64_t expectedReplayStart,
                              std::initializer_list<int64_t> expectedVersions,
                              int32_t expectedCode = TSDB_CODE_SUCCESS, bool requireAllVersions = false,
                              bool expectedScanIncomplete = false, int64_t expectedVerTime = -1) {
    SSTriggerPullRequestUnion req = {};
    req.base.type = STRIGGER_PULL_WAL_META_DATA_NEW;
    req.base.streamId = task_.task.streamId;
    req.base.readerTaskId = task_.task.taskId;
    req.walMetaDataNewReq.lastVer = cursor;
    req.walMetaDataNewReq.requireAllVersions = requireAllVersions;
    req.walMetaDataNewReq.restartReplayLookup = true;
    req.walMetaDataNewReq.restartReplayCutoffUs = restartCutoffUs;
    req.walMetaDataNewReq.restartReplayEndVer = restartEndVer;
    int32_t length = tSerializeSTriggerPullRequest(nullptr, 0, &req.base);
    ASSERT_GT(length, 0);
    std::vector<char> content(sizeof(SMsgHead) + length);
    ASSERT_EQ(length, tSerializeSTriggerPullRequest(content.data() + sizeof(SMsgHead), length, &req.base));
    SRpcMsg msg = {};
    msg.msgType = TDMT_STREAM_TRIGGER_PULL;
    msg.pCont = content.data();
    msg.contLen = static_cast<int32_t>(content.size());
    response_.clear();
    gPullResponseCount = 0;
    const int32_t code = vnodeProcessStreamReaderMsg(&vnode_, &msg, nullptr);
    ASSERT_EQ(expectedCode == TSDB_CODE_STREAM_NO_DATA ? 0 : expectedCode, code);
    ASSERT_EQ(1, gPullResponseCount);
    ASSERT_EQ(expectedCode, gPullResponseCode);
    if (expectedCode == TSDB_CODE_STREAM_NO_DATA) {
      int32_t payloadLen = static_cast<int32_t>(response_.size());
      bool    replayStartResolved = false;
      int64_t replayStartVer = 0;
      ASSERT_GE(payloadLen, static_cast<int32_t>(4 * sizeof(int64_t)));
      int64_t marker = 0;
      memcpy(&marker, response_.data() + payloadLen - 2 * sizeof(int64_t), sizeof(marker));
      ASSERT_EQ(STREAM_WAL_EMPTY_REPLAY_MARKER, marker);
      memcpy(&replayStartVer, response_.data() + payloadLen - sizeof(int64_t), sizeof(replayStartVer));
      replayStartResolved = true;
      payloadLen -= 2 * sizeof(int64_t);
      ASSERT_TRUE(payloadLen == static_cast<int32_t>(2 * sizeof(int64_t)) ||
                  payloadLen == static_cast<int32_t>(3 * sizeof(int64_t)));
      int64_t nextVer = -1;
      int64_t verTime = 0;
      memcpy(&nextVer, response_.data(), sizeof(nextVer));
      memcpy(&verTime, response_.data() + sizeof(int64_t), sizeof(verTime));
      bool scanIncomplete = false;
      if (payloadLen == static_cast<int32_t>(3 * sizeof(int64_t))) {
        int64_t flag = 0;
        memcpy(&flag, response_.data() + 2 * sizeof(int64_t), sizeof(flag));
        ASSERT_TRUE(flag == 0 || flag == 1);
        scanIncomplete = flag == 1;
      }
      EXPECT_EQ(expectedCursor, nextVer);
      EXPECT_EQ(expectedScanIncomplete, scanIncomplete);
      if (expectedVerTime >= 0) {
        EXPECT_EQ(expectedVerTime, verTime);
      }
      EXPECT_TRUE(replayStartResolved);
      EXPECT_EQ(expectedReplayStart, replayStartVer);
      return;
    }
    if (expectedCode != TSDB_CODE_SUCCESS) {
      return;
    }

    SSDataBlock        data = {};
    SSDataBlock        meta = {};
    SSDataBlock        deleted = {};
    SSDataBlock        tables = {};
    SSTriggerWalNewRsp rsp = {};
    rsp.dataBlock = &data;
    rsp.metaBlock = &meta;
    rsp.deleteBlock = &deleted;
    rsp.tableBlock = &tables;
    SArray *slices = taosArrayInit(4, 3 * sizeof(int64_t));
    ASSERT_NE(nullptr, slices);
    ASSERT_EQ(0, tDeserializeSStreamWalDataResponse(response_.data(), response_.size(), &rsp, slices));
    EXPECT_EQ(expectedCursor, rsp.ver);
    EXPECT_EQ(expectedScanIncomplete, rsp.walScanIncomplete);
    if (expectedVerTime >= 0) {
      EXPECT_EQ(expectedVerTime, rsp.verTime);
    }
    EXPECT_TRUE(rsp.restartReplayResolved);
    EXPECT_EQ(expectedReplayStart, rsp.replayStartVer);
    EXPECT_EQ(expectedVersions.size(), meta.info.rows);
    std::vector<int64_t> actual;
    if (meta.info.rows > 0) {
      auto *versions = static_cast<SColumnInfoData *>(taosArrayGet(meta.pDataBlock, 3));
      for (int32_t i = 0; i < meta.info.rows; ++i) {
        actual.push_back(*reinterpret_cast<int64_t *>(colDataGetData(versions, i)));
      }
    }
    EXPECT_EQ(std::vector<int64_t>(expectedVersions), actual);
    blockDataFreeRes(&data);
    blockDataFreeRes(&meta);
    blockDataFreeRes(&deleted);
    blockDataFreeRes(&tables);
    taosArrayDestroy(slices);
  }

  void request(int32_t type, std::initializer_list<int64_t> versions, int32_t expectedCode,
               const std::vector<int64_t> &expectedVersions,
               const std::vector<int64_t> &rangeUids = {101LL, 102LL}) {
    SSTriggerPullRequestUnion req = {};
    req.base.type = static_cast<decltype(req.base.type)>(type);
    req.base.streamId = task_.task.streamId;
    req.base.readerTaskId = task_.task.taskId;
    req.walDataNewReq.versions = taosArrayInit(versions.size(), sizeof(int64_t));
    for (int64_t ver : versions) ASSERT_NE(nullptr, taosArrayPush(req.walDataNewReq.versions, &ver));
    req.walDataNewReq.ranges = tSimpleHashInit(rangeUids.size(), taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT));
    const int64_t range[] = {INT64_MIN, INT64_MAX};
    for (int64_t uid : rangeUids) {
      ASSERT_EQ(0, tSimpleHashPut(req.walDataNewReq.ranges, &uid, sizeof(uid), range, sizeof(range)));
    }
    int32_t length = tSerializeSTriggerPullRequest(nullptr, 0, &req.base);
    ASSERT_GT(length, 0);
    std::vector<char> content(sizeof(SMsgHead) + length);
    ASSERT_EQ(length, tSerializeSTriggerPullRequest(content.data() + sizeof(SMsgHead), length, &req.base));
    taosArrayDestroy(req.walDataNewReq.versions);
    tSimpleHashCleanup(req.walDataNewReq.ranges);
    SRpcMsg msg = {};
    msg.msgType = TDMT_STREAM_TRIGGER_PULL;
    msg.pCont = content.data();
    msg.contLen = content.size();
    response_.clear();
    gPullResponseCount = 0;
    gPullResponseContLen = 0;
    const int32_t code = vnodeProcessStreamReaderMsg(&vnode_, &msg, nullptr);
    ASSERT_EQ(expectedCode == TSDB_CODE_STREAM_NO_DATA ? 0 : expectedCode, code);
    ASSERT_EQ(1, gPullResponseCount);
    ASSERT_EQ(expectedCode, gPullResponseCode);
    if (expectedCode == TSDB_CODE_STREAM_NO_DATA) {
      ASSERT_EQ(sizeof(int64_t), response_.size());
      int64_t lastVer = 0;
      memcpy(&lastVer, response_.data(), sizeof(lastVer));
      EXPECT_EQ(*(versions.end() - 1), lastVer);
    } else if (expectedCode == 0) {
      SSTriggerWalNewRsp rsp = {};
      SSDataBlock       *block = nullptr;
      ASSERT_EQ(0, createOneDataBlock(reader_.triggerBlock, false, &block));
      rsp.dataBlock = block;
      SArray *slices = taosArrayInit(2, 3 * sizeof(int64_t));
      EXPECT_EQ(0, tDeserializeSStreamWalDataResponse(response_.data(), response_.size(), &rsp, slices));
      EXPECT_EQ(expectedVersions.size(), block->info.rows);
      int32_t totalSliceRows = 0;
      for (size_t i = 0; i < taosArrayGetSize(slices); ++i) {
        auto   *slice = static_cast<int64_t *>(taosArrayGet(slices, i));
        int32_t start = slice[2] >> 32;
        int32_t end = static_cast<int32_t>(slice[2]);
        EXPECT_EQ(totalSliceRows, start);
        totalSliceRows += end - start;
      }
      EXPECT_EQ(block->info.rows, totalSliceRows);
      std::vector<int64_t> actual;
      auto                *col = static_cast<SColumnInfoData *>(taosArrayGetLast(block->pDataBlock));
      auto                *ts = static_cast<SColumnInfoData *>(taosArrayGet(block->pDataBlock, 0));
      auto                *value = static_cast<SColumnInfoData *>(taosArrayGet(block->pDataBlock, 1));
      for (int32_t i = 0; i < block->info.rows; ++i) {
        const int64_t ver = *reinterpret_cast<int64_t *>(colDataGetData(col, i));
        actual.push_back(ver);
        EXPECT_EQ(1000 + ver, *reinterpret_cast<int64_t *>(colDataGetData(ts, i)));
        EXPECT_EQ(2000 + ver, *reinterpret_cast<int64_t *>(colDataGetData(value, i)));
      }
      std::sort(actual.begin(), actual.end());
      EXPECT_EQ(std::vector<int64_t>(expectedVersions), actual);
      blockDataDestroy(block);
      taosArrayDestroy(slices);
    }
  }

  static void captureResponse(SRpcMsg *response) {
    gPullResponseCode = response->code;
    gPullResponseContLen = response->contLen;
    ++gPullResponseCount;
    if (response->contLen > kMaxTestResponseBytes) {
      ADD_FAILURE() << "unexpected oversized test response: " << response->contLen;
    } else if (response->contLen > 0) {
      auto *data = static_cast<char *>(response->pCont);
      active_->response_.assign(data, data + response->contLen);
    }
    rpcFreeCont(response->pCont);
  }

  static int32_t fetchWithRetention(SWalReader *reader, int64_t ver) {
    auto *self = active_;
    self->stub_.reset(walFetchHead);
    const bool recycle = ++self->headCalls_ == self->recycleAt_;
    if (recycle) self->recycleBefore(self->recycleToVer_);
    int32_t code = recycle && self->headError_ != 0 ? self->headError_ : walFetchHead(reader, ver);
    self->stub_.set(walFetchHead, fetchWithRetention);
    return code;
  }

  // Simulate retention after a file lookup selected the old segment but before
  // walReadChangeFile reopened it: the old file handles are closed while the
  // reader still records the previously open segment.
  static int32_t fetchStaleSegmentAfterRetention(SWalReader *reader, int64_t ver) {
    auto *self = active_;
    self->stub_.reset(walFetchHead);
    int32_t code = TSDB_CODE_SUCCESS;
    if (++self->headCalls_ == self->recycleAt_) {
      EXPECT_EQ(3, reader->curFileFirstVer);
      (void)taosCloseFile(&reader->pIdxFile);
      (void)taosCloseFile(&reader->pLogFile);
      self->recycleBefore(self->recycleToVer_);
      code = TAOS_SYSTEM_ERROR(ENOENT);
    } else {
      code = walFetchHead(reader, ver);
    }
    self->stub_.set(walFetchHead, fetchStaleSegmentAfterRetention);
    return code;
  }

  // Simulate WAL retention racing the time lookup after a successful probe.
  static int32_t fetchAndRecycleAfter(SWalReader *reader, int64_t ver) {
    auto *self = active_;
    self->stub_.reset(walFetchHead);
    int32_t code = walFetchHead(reader, ver);
    self->stub_.set(walFetchHead, fetchAndRecycleAfter);
    if (code == TSDB_CODE_SUCCESS && ++self->headCalls_ == self->recycleAt_) {
      self->recycleBefore(self->recycleToVer_);
    }
    return code;
  }

  static int32_t checkReadBeforeEnd(SWalReader *reader, bool archiveOnly, bool *archive) {
    if (reader->curVersion >= 1) return TSDB_CODE_WAL_FILE_CORRUPTED;
    active_->stub_.reset(walNextStreamMsg);
    int32_t code = walNextStreamMsg(reader, archiveOnly, archive);
    active_->stub_.set(walNextStreamMsg, checkReadBeforeEnd);
    return code;
  }

  static int32_t readWithOneMsElapsed(SWalReader *reader, bool archiveOnly, bool *archive) {
    active_->stub_.reset(walNextStreamMsg);
    int32_t code = walNextStreamMsg(reader, archiveOnly, archive);
    active_->stub_.set(walNextStreamMsg, readWithOneMsElapsed);
    active_->ingestUs_ += 1000;
    return code;
  }

  static STSchema *replaySchema(SMeta *, tb_uid_t uid, int32_t version, int) {
    if (uid != 101 || version != active_->schema_->version) return nullptr;
    size_t size = sizeof(STSchema) + active_->schema_->numOfCols * sizeof(STColumn);
    auto  *schema = static_cast<STSchema *>(taosMemoryMalloc(size));
    if (schema) memcpy(schema, active_->schema_, size);
    return schema;
  }

  static int32_t failedHead(SWalReader *, int64_t) { return active_->headError_; }

  static int32_t failBodyBeforeReplayStart(SWalReader *reader, bool archiveOnly, bool *archive) {
    auto *self = active_;
    self->stub_.reset(walNextStreamMsg);
    int32_t code = reader->curVersion < self->minBodyVer_
                       ? TSDB_CODE_WAL_FILE_CORRUPTED
                       : walNextStreamMsg(reader, archiveOnly, archive);
    self->stub_.set(walNextStreamMsg, failBodyBeforeReplayStart);
    return code;
  }
  static int32_t advanceAfterCaughtUp(SWalReader *reader, bool archiveOnly, bool *archive) {
    active_->stub_.reset(walNextStreamMsg);
    int32_t code = walNextStreamMsg(reader, archiveOnly, archive);
    if (code == TSDB_CODE_WAL_LOG_NOT_EXIST) walApplyVer(reader->pWal, 1);
    active_->stub_.set(walNextStreamMsg, advanceAfterCaughtUp);
    return code;
  }

  static int32_t appendAfterSeekEnd(SWalReader *reader, int64_t ver) {
    active_->stub_.reset(walReaderSeekVer);
    int32_t code = walReaderSeekVer(reader, ver);
    if (code == TSDB_CODE_WAL_LOG_NOT_EXIST) active_->append(0);
    return code;
  }

  static int32_t ingestTime(int, struct timespec *time) {
    time->tv_sec = active_->ingestUs_ / 1000000;
    time->tv_nsec = (active_->ingestUs_ % 1000000) * 1000;
    return 0;
  }

  static VnodeStreamWalRecoveryTest *active_;
  std::string                        path_;
  std::vector<char>                  response_;
  SSHashObj                         *columns_ = nullptr;
  STSchema                          *schema_ = nullptr;
  int32_t                            headCalls_ = 0;
  int32_t                            recycleAt_ = 0;
  int64_t                            recycleToVer_ = 2;
  int32_t                            headError_ = 0;
  int64_t                            minBodyVer_ = -1;
  int64_t                            ingestUs_ = 0;
};

VnodeStreamWalRecoveryTest *VnodeStreamWalRecoveryTest::active_ = nullptr;

// Exercise the production WAL encoder, reader dispatch, registration, and cache publication.
// The metadata fixture keeps returning the old TAG after DROP so an in-flight resolve can finish.
class VnodeStreamGroupRetirementTest : public VnodeStreamWalRecoveryTest {
 protected:
  void SetUp() override {
    VnodeStreamWalRecoveryTest::SetUp();
    reader_.pVnode = &vnode_;
    reader_.requireLocalVtableRefs = true;
    reader_.tableType = TSDB_SUPER_TABLE;
    reader_.suid = 1234;
    reader_.tableList.version = -1;
    ASSERT_EQ(0, qStreamSetTableList(&reader_.vSetTableList, 10001, 1));
    reader_.groupIdMap = qStreamCreateGroupValueMap(HASH_ENTRY_LOCK);
    ASSERT_NE(nullptr, reader_.groupIdMap);
    ASSERT_EQ(0, streamVTableInfoCacheInit(&cache_));
    reader_.vtbCache = &cache_;
    initStorageAPI(&reader_.storageApi);
    STagVal tag{};
    tag.cid = 4;
    tag.type = TSDB_DATA_TYPE_VARCHAR;
    char path[] = "north.east";
    tag.pData = reinterpret_cast<uint8_t *>(path);
    tag.nData = sizeof(path) - 1;
    SArray values{1, 1, sizeof(tag), &tag};
    ASSERT_EQ(0, tTagNew(&values, 1, false, &tag_));
    tagSchema_.colId = tag.cid;
    tagSchema_.type = tag.type;
    tagSchema_.bytes = 32;
    column_.id = 3;
    ASSERT_EQ(0, nodesMakeNode(QUERY_NODE_COLUMN, reinterpret_cast<SNode **>(&path_)));
    path_->colId = tag.cid;
    path_->colType = COLUMN_TYPE_TAG;
    path_->node.resType.type = tag.type;
    path_->node.resType.bytes = tagSchema_.bytes;
    stub_.set(metaReaderDoInit, +[](SMetaReader *r, SMeta *, int32_t, int64_t) { *r = {}; });
    stub_.set(metaReaderClear, +[](SMetaReader *) {});
    stub_.set(metaReaderReleaseLock, +[](SMetaReader *) {});
    stub_.set(
        metaReaderGetTableEntryByUid, +[](SMetaReader *r, tb_uid_t uid) -> int32_t {
          auto *self = static_cast<VnodeStreamGroupRetirementTest *>(active_);
          r->me = {};
          if (uid == self->republishNullUid_) {
            self->republishNullUid_ = 0;
            self->requestMeta(1, INT64_MAX, TSDB_CODE_STREAM_NO_DATA, 2, {});
            EXPECT_EQ(nullptr, taosHashGet(self->reader_.tableList.rollupPaths, &uid, sizeof(uid)));
            self->appendDdl(2, TDMT_VND_CREATE_TABLE, uid);
            self->requestMeta(2, INT64_MAX, TSDB_CODE_STREAM_NO_DATA, 3, {});
            EXPECT_NE(nullptr, taosHashGet(self->reader_.tableList.rollupPaths, &uid, sizeof(uid)));
            return TSDB_CODE_PAR_TABLE_NOT_EXIST;  // The outer lookup observed the DROP before the new CREATE.
          }
          if (uid == self->reader_.suid) {
            r->me.type = TSDB_SUPER_TABLE;
            TABLE_SET_VIRTUAL(r->me.flags);
            r->me.stbEntry.schemaTag.nCols = 1;
            r->me.stbEntry.schemaTag.pSchema = &self->tagSchema_;
          } else {
            r->me.type = TSDB_VIRTUAL_CHILD_TABLE;
            r->me.name = const_cast<char *>("child");
            r->me.ctbEntry.suid = self->reader_.suid;
            r->me.ctbEntry.pTags = reinterpret_cast<uint8_t *>(self->tag_);
            r->me.colRef.nCols = 1;
            r->me.colRef.pColRef = &self->column_;
          }
          return 0;
        });
    reader_.storageApi.metaFn.resolveVTableTagChain = vnodeResolveLocalVTableTagChain;
    stub_.set(
        qStreamFilterTableListForReader,
        +[](void *, SArray *uids, int64_t, SNodeList *, SNode *, SNode *, SStorageAPI *, SHashObj *, uint64_t,
            SArray **tables, SHashObj *inputs) -> int32_t {
          *tables = taosArrayInit(1, sizeof(STableKeyInfo));
          if (static_cast<VnodeStreamGroupRetirementTest *>(active_)->excludeChildren_) return 0;
          for (size_t i = 0; i < taosArrayGetSize(uids); ++i) {
            STableKeyInfo table{};
            table.uid = *static_cast<int64_t *>(taosArrayGet(uids, i));
            table.groupId = 42;
            if (!taosArrayPush(*tables, &table)) return terrno;
            SStreamPartitionInputs value{};
            if (inputs && taosHashPut(inputs, &table.uid, sizeof(table.uid), &value, sizeof(value))) return terrno;
          }
          taosArrayClear(uids);
          return 0;
        });
  }

  void TearDown() override {
    taosMemoryFree(tag_);
    nodesDestroyList(reader_.pRollupTagCols);
    nodesDestroyList(reader_.partitionCols);
    taosHashCleanup(reader_.groupIdMap);
    streamVTableInfoCacheDestroy(&cache_);
    VnodeStreamWalRecoveryTest::TearDown();
  }

  void appendDdl(int64_t ver, tmsg_t type, int64_t uid) {
    std::vector<char> body(sizeof(SMsgHead) + 512);
    SEncoder          encoder{};
    tEncoderInit(&encoder, reinterpret_cast<uint8_t *>(body.data()) + sizeof(SMsgHead), 512);
    if (type == TDMT_VND_CREATE_TABLE) {
      SVCreateTbReq child{};
      child.uid = uid;
      child.name = const_cast<char *>("child");
      child.type = TSDB_VIRTUAL_CHILD_TABLE;
      child.ctb.suid = reader_.suid;
      child.ctb.stbName = const_cast<char *>("stable");
      child.ctb.pTag = reinterpret_cast<uint8_t *>(tag_);
      SArray             items{1, 1, sizeof(child), &child};
      SVCreateTbBatchReq batch{};
      batch.pArray = &items;
      ASSERT_EQ(0, tEncodeSVCreateTbBatchReq(&encoder, &batch));
    } else if (type == TDMT_VND_ALTER_TABLE) {
      SVAlterTbReq alter{};
      alter.tbName = const_cast<char *>("stable");
      alter.action = TSDB_ALTER_TABLE_UPDATE_CHILD_TABLE_TAG_VAL;
      SUpdatedTagVal value{};
      value.tagName = const_cast<char *>("path");
      value.colId = 4;
      value.tagType = TSDB_DATA_TYPE_VARCHAR;
      value.isNull = true;
      SArray items{1, 1, sizeof(value), &value};
      alter.pMultiTag = &items;
      ASSERT_EQ(0, tEncodeSVAlterTbReq(&encoder, &alter));
    } else {
      SVDropTbReq child{};
      child.uid = uid;
      child.suid = reader_.suid;
      child.name = const_cast<char *>("child");
      child.isVirtual = 1;
      SArray           items{1, 1, sizeof(child), &child};
      SVDropTbBatchReq batch{};
      batch.pArray = &items;
      ASSERT_EQ(0, tEncodeSVDropTbBatchReq(&encoder, &batch));
    }
    size_t length = sizeof(SMsgHead) + encoder.pos;
    tEncoderClear(&encoder);
    ASSERT_EQ(0, walAppendLog(vnode_.pWal, ver, type, {}, body.data(), length, 0, nullptr));
    ASSERT_EQ(0, walCommit(vnode_.pWal, ver));
    walApplyVer(vnode_.pWal, ver);
  }

  void pullMapping(int64_t uid) {
    SArray                    uids{1, 1, sizeof(uid), &uid};
    col_id_t                  ts = PRIMARYKEY_TIMESTAMP_COL_ID;
    SArray                    cols{1, 1, sizeof(ts), &ts};
    SSTriggerPullRequestUnion req{};
    req.base.type = STRIGGER_PULL_VTABLE_INFO;
    req.virTableInfoReq.ver = -1;
    req.virTableInfoReq.fetchAllTable = uid == 0;
    req.virTableInfoReq.cids = &cols;
    req.virTableInfoReq.uids = uid ? &uids : nullptr;
    ASSERT_EQ(0, dispatchPull(&vnode_, req));
    ASSERT_EQ(0, gPullResponseCode);
  }

  // Process DROP A and CREATE B after the in-flight recheck validates A, then pull only B.
  static int32_t retireAfterValidation(SStreamTriggerReaderInfo *r, SArray *ids, SSHashObj *resolved, SArray *tables) {
    auto *self = static_cast<VnodeStreamGroupRetirementTest *>(active_);
    self->stub_.reset(streamCollectVTableGroups);
    int32_t code = streamCollectVTableGroups(r, ids, resolved, tables);
    EXPECT_EQ(1, tSimpleHashGetSize(resolved));
    self->requestMeta(1, INT64_MAX, 0, 3, {});
    EXPECT_EQ(0, tSimpleHashGetSize(self->cache_.uid2Result));
    self->pullMapping(202);
    return code;
  }

  static int32_t addAfterValidation(SStreamTriggerReaderInfo *r, SArray *ids, SSHashObj *resolved, SArray *tables) {
    auto *self = static_cast<VnodeStreamGroupRetirementTest *>(active_);
    self->stub_.reset(streamCollectVTableGroups);
    int32_t code = streamCollectVTableGroups(r, ids, resolved, tables);
    taosWLockLatch(&r->lock);
    code = code ? code : qStreamSetTableList(&r->tableList, 203, 42);
    taosWUnLockLatch(&r->lock);
    return code;
  }

  bool                   excludeChildren_ = false;
  tb_uid_t               republishNullUid_ = 0;
  SStreamVTableInfoCache cache_{};
  STag                  *tag_ = nullptr;
  SColumnNode           *path_ = nullptr;
  SSchema                tagSchema_{};
  SColRef                column_{};
};

TEST_F(VnodeStreamGroupRetirementTest, DropReleasesOnlyLiveExpressionRegistration) {
  SFunctionNode *expr = nullptr;
  ASSERT_EQ(0, nodesMakeNode(QUERY_NODE_FUNCTION, reinterpret_cast<SNode **>(&expr)));
  expr->funcType = FUNCTION_TYPE_LENGTH;
  ASSERT_EQ(0, nodesListMakeAppend(&expr->pParameterList, reinterpret_cast<SNode *>(path_)));
  ASSERT_EQ(0, nodesListMakeAppend(&reader_.partitionCols, reinterpret_cast<SNode *>(expr)));
  reader_.tableList.partitionInputs =
      taosHashInit(4, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT), true, HASH_ENTRY_LOCK);
  ASSERT_NE(nullptr, reader_.tableList.partitionInputs);
  reader_.tableList.version = 0;
  appendDdl(0, TDMT_VND_DROP_TABLE, 201);
  int64_t version = 1;
  for (int64_t uid : {201, 202, 203}) {
    SCOPED_TRACE(uid);
    appendDdl(version, TDMT_VND_CREATE_TABLE, uid);
    requestMeta(version, INT64_MAX, 0, version + 1, {});
    ASSERT_EQ(1, taosHashGetSize(reader_.tableList.partitionInputs));
    if (uid == 201) {
      requestMeta(0, INT64_MAX, 0, version + 1, {});  // DROP at the deployment version is historical.
      ASSERT_EQ(1, taosHashGetSize(reader_.tableList.partitionInputs));
    }
    SArray     uids{1, 1, sizeof(uid), &uid};
    SSHashObj *resolved = nullptr;
    ASSERT_EQ(0, streamResolveVTableGroupRefs(&vnode_, &reader_, -1, &uids, nullptr, nullptr, &resolved));
    ASSERT_EQ(1, tSimpleHashGetSize(resolved));
    appendDdl(version + 1, TDMT_VND_DROP_TABLE, uid);
    requestMeta(version + 1, INT64_MAX, 0, version + 2, {});
    EXPECT_EQ(0, taosHashGetSize(reader_.tableList.partitionInputs));
    EXPECT_EQ(42, qStreamGetGroupIdFromOrigin(&reader_, uid));
    SArray *tables = taosArrayInit(1, sizeof(STableKeyInfo));
    ASSERT_EQ(0, streamCollectVTableGroups(&reader_, &uids, resolved, tables));
    EXPECT_EQ(0, taosArrayGetSize(tables));
    ASSERT_EQ(0, streamCacheCommitResolved(&reader_, -1, nullptr, nullptr, &resolved, 0));
    EXPECT_EQ(0, tSimpleHashGetSize(cache_.uid2Result));
    taosArrayDestroy(tables);
    tSimpleHashCleanup(resolved);
    version += 2;
  }
}

TEST_F(VnodeStreamGroupRetirementTest, RollupDropAndTargetedAddSurviveInFlightPublications) {
  reader_.isRollupReader = true;
  qStreamDestroyTableInfo(&reader_.tableList);
  ASSERT_EQ(0, initStreamTableListInfo(&reader_.tableList, UIDMAP_MULTI));
  reader_.tableList.version = -1;
  ASSERT_EQ(0, nodesListMakeAppend(&reader_.pRollupTagCols, reinterpret_cast<SNode *>(path_)));
  reader_.tableList.rollupPaths =
      taosHashInit(2, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT), true, HASH_NO_LOCK);
  ASSERT_NE(nullptr, reader_.tableList.rollupPaths);
  int64_t a = 201, b = 202;
  appendDdl(0, TDMT_VND_CREATE_TABLE, a);
  requestMeta(0, INT64_MAX, 0, 1, {});
  pullMapping(0);
  auto **entry = static_cast<SVTableResolveResult **>(tSimpleHashGet(cache_.uid2Result, &a, sizeof(a)));
  ASSERT_NE(nullptr, entry);
  ASSERT_EQ(1, tSimpleHashGetSize((*entry)->tagMap));
  ASSERT_EQ(1, tSimpleHashGetSize((*entry)->colMap));

  SArray     uids{1, 1, sizeof(a), &a};
  col_id_t   cid = path_->colId;
  SArray     tags{1, 1, sizeof(cid), &cid};
  int32_t    count = taosArrayGetSize(reader_.tableList.pTableList);
  SSHashObj *full = nullptr, *partial = nullptr;
  ASSERT_EQ(0, streamResolveVTableGroupRefs(&vnode_, &reader_, -1, nullptr, nullptr, &tags, &full));
  ASSERT_EQ(0, streamCollectVTableGroups(&reader_, nullptr, full, nullptr));
  ASSERT_EQ(0, streamResolveVTableGroupRefs(&vnode_, &reader_, -1, &uids, nullptr, &tags, &partial));
  ASSERT_EQ(0, streamCollectVTableGroups(&reader_, &uids, partial, nullptr));
  appendDdl(1, TDMT_VND_DROP_TABLE, a);
  appendDdl(2, TDMT_VND_CREATE_TABLE, b);

  stub_.set(streamCollectVTableGroups, retireAfterValidation);
  cache_.lastCheckMs = 0;
  SSTriggerWalNewRsp rechecked{};
  ASSERT_EQ(0, streamMaybeRecheckVTableCache(&vnode_, &reader_, 3, &rechecked));
  EXPECT_EQ(0, rechecked.totalRows);
  blockDataDestroy(static_cast<SSDataBlock *>(rechecked.tableBlock));
  auto checkCache = [&] {
    EXPECT_EQ(1, taosHashGetSize(reader_.tableList.rollupPaths));
    EXPECT_EQ(1, tSimpleHashGetSize(cache_.uid2Result));
    EXPECT_EQ(nullptr, tSimpleHashGet(cache_.uid2Result, &a, sizeof(a)));
    EXPECT_NE(nullptr, tSimpleHashGet(cache_.uid2Result, &b, sizeof(b)));
  };
  checkCache();
  const int64_t previousGeneration = cache_.genFloorSeen;
  ASSERT_EQ(0, streamCacheCommitResolved(&reader_, count, nullptr, &tags, &full, previousGeneration));
  checkCache();
  ASSERT_EQ(0, streamCacheCommitResolved(&reader_, -1, nullptr, &tags, &partial, previousGeneration + 1));
  EXPECT_EQ(previousGeneration, cache_.genFloorSeen);
  checkCache();
  tSimpleHashCleanup(full);
  tSimpleHashCleanup(partial);

  // A bulk SET TAG excludes the previously cached B from the storage filter.
  stub_.set(
      metaGetTableTypeSuidByName, +[](void *, char *, ETableType *type, uint64_t *suid, int64_t) -> int32_t {
        *type = TSDB_SUPER_TABLE;
        *suid = 1234;
        return 0;
      });
  stub_.set(
      vnodeGetCtbIdList, +[](void *, int64_t, SArray *uids) -> int32_t {
        int64_t uid = 202;
        return taosArrayPush(uids, &uid) ? 0 : terrno;
      });
  excludeChildren_ = true;
  appendDdl(3, TDMT_VND_ALTER_TABLE, b);
  requestMeta(3, INT64_MAX, 0, 4, {});
  EXPECT_EQ(0, taosHashGetSize(reader_.tableList.rollupPaths));
  EXPECT_EQ(0, tSimpleHashGetSize(cache_.uid2Result));
}

TEST_F(VnodeStreamGroupRetirementTest, OrdinaryFullScanSwapsStableMembershipAndFallsBackOnConcurrentAdd) {
  appendDdl(0, TDMT_VND_CREATE_TABLE, 201);
  requestMeta(0, INT64_MAX, 0, 1, {});
  appendDdl(1, TDMT_VND_CREATE_TABLE, 202);
  requestMeta(1, INT64_MAX, 0, 2, {});
  ASSERT_EQ(2, taosArrayGetSize(reader_.tableList.pTableList));
  ASSERT_EQ(2, taosHashGetSize(reader_.tableList.uIdMap));

  // With the same live membership at sample and commit time, the full pull
  // must swap the completed result map into the cache.
  SSHashObj *oldCache = cache_.uid2Result;
  pullMapping(0);
  EXPECT_NE(oldCache, cache_.uid2Result);

  // A registration that appears after the caller samples the full-scan count
  // forces the partial-commit path so the concurrent addition is preserved.
  oldCache = cache_.uid2Result;
  stub_.set(streamCollectVTableGroups, addAfterValidation);
  pullMapping(0);
  EXPECT_EQ(oldCache, cache_.uid2Result);
  EXPECT_EQ(3, taosArrayGetSize(reader_.tableList.pTableList));
  EXPECT_EQ(3, taosHashGetSize(reader_.tableList.uIdMap));
}

TEST_F(VnodeStreamGroupRetirementTest, RecheckKeepsRepublishedNullRollupPath) {
  reader_.isRollupReader = true;
  qStreamDestroyTableInfo(&reader_.tableList);
  ASSERT_EQ(0, initStreamTableListInfo(&reader_.tableList, UIDMAP_MULTI));
  reader_.tableList.version = -1;
  ASSERT_EQ(0, nodesListMakeAppend(&reader_.pRollupTagCols, reinterpret_cast<SNode *>(path_)));
  reader_.tableList.rollupPaths =
      taosHashInit(2, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT), true, HASH_NO_LOCK);
  ASSERT_NE(nullptr, reader_.tableList.rollupPaths);
  taosMemoryFreeClear(tag_);
  STagVal tagSlot{};
  SArray  empty{0, 1, sizeof(tagSlot), &tagSlot};
  ASSERT_EQ(0, tTagNew(&empty, 1, false, &tag_));

  tb_uid_t uid = 201;
  appendDdl(0, TDMT_VND_CREATE_TABLE, uid);
  requestMeta(0, INT64_MAX, TSDB_CODE_STREAM_NO_DATA, 1, {});
  ASSERT_NE(nullptr, taosHashGet(reader_.tableList.rollupPaths, &uid, sizeof(uid)));
  ASSERT_EQ(nullptr, taosHashGet(reader_.tableList.uIdMap, &uid, sizeof(uid)));
  pullMapping(0);
  appendDdl(1, TDMT_VND_DROP_TABLE, uid);
  republishNullUid_ = uid;
  cache_.lastCheckMs = 0;
  SSTriggerWalNewRsp rsp{};
  ASSERT_EQ(0, streamMaybeRecheckVTableCache(&vnode_, &reader_, 3, &rsp));
  EXPECT_EQ(0, republishNullUid_);
  EXPECT_EQ(0, rsp.totalRows);
  blockDataDestroy(static_cast<SSDataBlock *>(rsp.tableBlock));
  auto *path = taosHashGet(reader_.tableList.rollupPaths, &uid, sizeof(uid));
  ASSERT_NE(nullptr, path);
  EXPECT_EQ(0, taosHashGetValueSize(path));
}

TEST_F(VnodeStreamWalRecoveryTest, SuperTableWalLookupDoesNotReenterReaderLatch) {
  reader_.isVtableStream = false;
  reader_.tableType = TSDB_SUPER_TABLE;
  reader_.suid = 123;
  reader_.triggerTableSchema = schema_;
  reader_.pVnode = &vnode_;
  ASSERT_EQ(0, qStreamSetTableList(&reader_.tableList, 101, 101));
  append(0, 101, {0}, CV_FLAG_VALUE, reader_.suid);

  // This request runs on one thread. A second read under the same latch would
  // deadlock if a history pre-filter writer queued between the two reads.
  static int readerLocks;
  readerLocks = 0;
  stub_.set(taosRLockLatch, +[](SRWLatch *latch) {
    if (latch == &gPullReaderInfo->lock) {
      ++readerLocks;
      EXPECT_EQ(0, atomic_load_32(latch));
    }
    while (taosRTryLockLatch(latch) != 0) std::this_thread::yield();
  });
  request(STRIGGER_PULL_WAL_CALC_DATA_NEW, {0}, 0, {0}, {101});
  stub_.reset(taosRLockLatch);
  EXPECT_GT(readerLocks, 0);
}

class VnodeStreamPhysicalTagBatchTest : public VnodeStreamWalRecoveryTest,
                                       public testing::WithParamInterface<int32_t> {};

TEST_P(VnodeStreamPhysicalTagBatchTest, PreservesRelevantTagBoundaries) {
  const bool normalTable = GetParam() == 0;
  const bool fixedChild = GetParam() >= 5;
  const bool multiTable = GetParam() == 2 || GetParam() >= 4;
  const bool related = GetParam() == 3 || GetParam() == 4 || (GetParam() >= 6 && GetParam() != 9);
  const int32_t tableCount = GetParam() >= 8 ? 1 : 128;
  static int32_t tagTypeLookups = 0;
  static int32_t sourceNameLookups = 0;
  static bool sourceNameMissing = false;
  sourceNameMissing = GetParam() == 7;
  reader_.isVtableStream = false;
  reader_.tableType = normalTable ? TD_NORMAL_TABLE : fixedChild ? TD_CHILD_TABLE : TSDB_SUPER_TABLE;
  reader_.suid = normalTable ? 0 : 123;
  reader_.uid = 101;
  reader_.tableList.version = -1;
  reader_.triggerTableSchema = schema_;
  reader_.storageApi.metaReaderFn.clearReader = [](SMetaReader*) {};
  reader_.pVnode = &vnode_;
  ASSERT_EQ(0, qStreamSetTableList(&reader_.tableList, 101, 0));
  stub_.set(metaGetTableNameByUid, +[](void*, uint64_t uid, char* name, int64_t) -> int32_t {
    ++sourceNameLookups;
    EXPECT_EQ(101, uid);
    if (sourceNameMissing) return TSDB_CODE_PAR_TABLE_NOT_EXIST;
    STR_TO_VARSTR(name, "source_child0");
    return 0;
  });
  stub_.set(metaGetTableTypeSuidByName,
            +[](void*, char* name, ETableType* type, uint64_t* suid, txn_id_t) -> int32_t {
              ++tagTypeLookups;
              *type = strstr(name, "child") != nullptr ? TSDB_CHILD_TABLE : TSDB_SUPER_TABLE;
              *suid = strncmp(name, "source", 6) == 0 ? 123 : 999;
              return 0;
            });
  stub_.set(metaGetTableUidByName, +[](void*, char* name, uint64_t* uid, txn_id_t) -> int32_t {
    const char* suffix = strstr(name, "child");
    *uid = 101 + (suffix == nullptr ? 0 : atoi(suffix + 5));
    return 0;
  });
  stub_.set(
      qStreamFilterTableListForReader,
      +[](void *, SArray *uids, int64_t, SNodeList *, SNode *, SNode *, SStorageAPI *, SHashObj *, uint64_t,
          SArray **tables, SHashObj *) -> int32_t {
        *tables = taosArrayInit(taosArrayGetSize(uids), sizeof(STableKeyInfo));
        if (*tables == nullptr) return terrno;
        for (int32_t index = 0; index < taosArrayGetSize(uids); ++index) {
          STableKeyInfo table = {};
          table.uid = *static_cast<tb_uid_t *>(taosArrayGet(uids, index));
          table.groupId = table.uid;
          if (taosArrayPush(*tables, &table) == nullptr) return terrno;
        }
        taosArrayClear(uids);
        return 0;
      });
  for (int64_t version = 0; version < 6; ++version) {
    if (version % 2 == 0) {
      append(version, 101, {0}, CV_FLAG_VALUE, reader_.suid);
    } else {
      SVAlterTbReq alter = {};
      alter.tbName = const_cast<char*>(related ? "source" : "unrelated");
      alter.action = TSDB_ALTER_TABLE_UPDATE_CHILD_TABLE_TAG_VAL;
      SUpdateTableTagVal update = {};
      std::vector<std::string> tableNames;
      if (multiTable) {
        alter.action = TSDB_ALTER_TABLE_UPDATE_MULTI_TABLE_TAG_VAL;
        tableNames.reserve(tableCount);
        alter.tables = taosArrayInit(tableCount, sizeof(update));
        for (int32_t table = 0; table < tableCount; ++table) {
          const int32_t child = fixedChild ? (related && table == tableCount - 1 ? 0 : table + 1) : table;
          tableNames.push_back(std::string(related || fixedChild ? "source_child" : "unrelated_child") +
                               std::to_string(child));
          update.tbName = const_cast<char*>(tableNames.back().c_str());
          ASSERT_NE(nullptr, taosArrayPush(alter.tables, &update));
        }
      }
      std::vector<char> body(sizeof(SMsgHead) + 8192);
      SEncoder encoder = {};
      tEncoderInit(&encoder, reinterpret_cast<uint8_t*>(body.data()) + sizeof(SMsgHead), 8192);
      ASSERT_EQ(0, tEncodeSVAlterTbReq(&encoder, &alter));
      int32_t length = encoder.pos;
      tEncoderClear(&encoder);
      taosArrayDestroy(alter.tables);
      SWalSyncInfo sync = {};
      ASSERT_EQ(0, walAppendLog(vnode_.pWal, version, TDMT_VND_ALTER_TABLE, sync, body.data(),
                               sizeof(SMsgHead) + length, 0, nullptr));
      ASSERT_EQ(0, walCommit(vnode_.pWal, version));
      walApplyVer(vnode_.pWal, version);
    }
  }
  for (int32_t type : {STRIGGER_PULL_WAL_META_NEW, STRIGGER_PULL_WAL_META_DATA_NEW}) {
    for (bool withGroupColVals : {false, true}) {
      if (related && !withGroupColVals) continue;
      SCOPED_TRACE(type);
      SCOPED_TRACE(withGroupColVals);
      SSTriggerPullRequestUnion req = {};
      req.base.type = static_cast<decltype(req.base.type)>(type);
      req.base.streamId = task_.task.streamId;
      req.base.readerTaskId = task_.task.taskId;
      if (type == STRIGGER_PULL_WAL_META_NEW) {
        req.walMetaNewReq.ctime = INT64_MAX;
        req.walMetaNewReq.requireAllVersions = true;
        req.walMetaNewReq.withGroupColVals = withGroupColVals;
        req.walMetaNewReq.requestId = withGroupColVals ? 1 : 0;
      } else {
        req.walMetaDataNewReq.requireAllVersions = true;
        req.walMetaDataNewReq.withGroupColVals = withGroupColVals;
        req.walMetaDataNewReq.requestId = withGroupColVals ? 2 : 0;
      }
      int32_t length = tSerializeSTriggerPullRequest(nullptr, 0, &req.base);
      ASSERT_GT(length, 0);
      std::vector<char> content(sizeof(SMsgHead) + length);
      ASSERT_EQ(length, tSerializeSTriggerPullRequest(content.data() + sizeof(SMsgHead), length, &req.base));
      SRpcMsg msg = {};
      msg.msgType = TDMT_STREAM_TRIGGER_PULL;
      msg.pCont = content.data();
      msg.contLen = static_cast<int32_t>(content.size());
      response_.clear();
      gPullResponseCount = 0;
      tagTypeLookups = 0;
      sourceNameLookups = 0;
      const bool probesRefresh = withGroupColVals || reader_.pendingGroupColRefresh != nullptr;
      ASSERT_EQ(0, vnodeProcessStreamReaderMsg(&vnode_, &msg, nullptr));
      if (related) EXPECT_EQ(sourceNameMissing ? 128 : 1, tagTypeLookups);
      EXPECT_EQ(fixedChild && tableCount > 1 && probesRefresh ? (related ? 1 : 3) : 0, sourceNameLookups);
      if (tableCount == 1) EXPECT_EQ(related ? 1 : 3, tagTypeLookups);
      ASSERT_EQ(1, gPullResponseCount);
      ASSERT_EQ(0, gPullResponseCode);
      SSDataBlock meta = {};
      SSDataBlock* data = nullptr;
      ASSERT_EQ(0, createOneDataBlock(reader_.triggerBlock, false, &data));
      SArray* slices = taosArrayInit(3, 3 * sizeof(int64_t));
      ASSERT_NE(nullptr, slices);
      SSTriggerWalNewRsp rsp = {};
      rsp.metaBlock = &meta;
      rsp.dataBlock = data;
      EXPECT_EQ(0, tDeserializeSStreamWalDataResponse(response_.data(), response_.size(), &rsp, slices));
      EXPECT_EQ(related ? 1 : 6, rsp.ver);
      EXPECT_EQ(related ? 1 : 3, meta.info.rows);
      if (type == STRIGGER_PULL_WAL_META_DATA_NEW) EXPECT_EQ(related ? 1 : 3, data->info.rows);
      if (normalTable || !withGroupColVals) {
        EXPECT_EQ(nullptr, reader_.pendingGroupColRefresh);
        EXPECT_EQ(nullptr, reader_.walMetaRspCache);
      } else {
        ASSERT_NE(nullptr, reader_.pendingGroupColRefresh);
        EXPECT_EQ(0, taosArrayGetSize(reader_.pendingGroupColRefresh));
      }
      blockDataFreeRes(&meta);
      blockDataDestroy(data);
      taosArrayDestroy(slices);
      taosArrayDestroy(rsp.groupInfos);
      if (related && multiTable) {
        if (type == STRIGGER_PULL_WAL_META_NEW) {
          req.walMetaNewReq.lastVer = rsp.ver;
          ++req.walMetaNewReq.requestId;
        } else {
          req.walMetaDataNewReq.lastVer = rsp.ver;
          ++req.walMetaDataNewReq.requestId;
        }
        ASSERT_EQ(length, tSerializeSTriggerPullRequest(content.data() + sizeof(SMsgHead), length, &req.base));
        tagTypeLookups = 0;
        sourceNameLookups = 0;
        response_.clear();
        ASSERT_EQ(0, vnodeProcessStreamReaderMsg(&vnode_, &msg, nullptr));
        EXPECT_EQ(tableCount, tagTypeLookups);
        EXPECT_EQ(0, sourceNameLookups);
        SSDataBlock nextMeta = {};
        SSDataBlock* nextData = nullptr;
        ASSERT_EQ(0, createOneDataBlock(reader_.triggerBlock, false, &nextData));
        SArray* nextSlices = taosArrayInit(3, 3 * sizeof(int64_t));
        ASSERT_NE(nullptr, nextSlices);
        SSTriggerWalNewRsp next = {};
        next.metaBlock = &nextMeta;
        next.dataBlock = nextData;
        ASSERT_EQ(0, tDeserializeSStreamWalDataResponse(response_.data(), response_.size(), &next, nextSlices));
        EXPECT_EQ(2, next.ver);
        std::vector<int64_t> groups;
        for (int32_t index = 0; index < taosArrayGetSize(next.groupInfos); ++index) {
          groups.push_back(static_cast<SStreamGroupInfoWithId*>(taosArrayGet(next.groupInfos, index))->gid);
        }
        std::sort(groups.begin(), groups.end());
        std::vector<int64_t> expected;
        for (int64_t uid = 101; uid < (fixedChild ? 102 : 229); ++uid) expected.push_back(uid);
        EXPECT_EQ(expected, groups);
        blockDataFreeRes(&nextMeta);
        blockDataDestroy(nextData);
        taosArrayDestroy(nextSlices);
        taosArrayDestroy(next.groupInfos);
      }
    }
  }
}

INSTANTIATE_TEST_SUITE_P(PhysicalSources, VnodeStreamPhysicalTagBatchTest, testing::Values(0, 1, 2, 3, 4, 5, 6, 7, 8, 9));

TEST_F(VnodeStreamWalRecoveryTest, TerminalVTableErrorWinsOverCachedWalMetaResponse) {
  SStreamVTableInfoCache cache{};
  ASSERT_EQ(0, streamVTableInfoCacheInit(&cache));
  reader_.vtbCache = &cache;
  reader_.isVtableStream = false;
  reader_.tableType = TD_NORMAL_TABLE;
  reader_.uid = 101;
  reader_.tableList.version = -1;
  reader_.pVnode = &vnode_;
  ASSERT_EQ(0, qStreamSetTableList(&reader_.tableList, 101, 0));
  append(0, 101);

  auto sendWalMetaNew = [&](int64_t lastVer, uint64_t requestId) {
    SSTriggerPullRequestUnion req{};
    req.base.type = STRIGGER_PULL_WAL_META_NEW;
    req.base.streamId = task_.task.streamId;
    req.base.readerTaskId = task_.task.taskId;
    req.walMetaNewReq.lastVer = lastVer;
    req.walMetaNewReq.ctime = INT64_MAX;
    req.walMetaNewReq.requireAllVersions = false;
    req.walMetaNewReq.withGroupColVals = true;
    req.walMetaNewReq.requestId = requestId;
    (void)dispatchPull(&vnode_, req);
    return gPullResponseCode;
  };

  // Cache a real successful WAL_META_NEW response, then simulate a concurrent
  // recheck latching NEED_REDEPLOY before the response is replayed.
  EXPECT_EQ(TSDB_CODE_SUCCESS, sendWalMetaNew(0, 11));
  ASSERT_NE(nullptr, reader_.walMetaRspCache);
  ASSERT_EQ(TSDB_CODE_SUCCESS, reader_.walMetaRspCacheCode);
  cache.valid = true;
  cache.terminalError = TSDB_CODE_STREAM_VTABLE_NEED_REDEPLOY;
  EXPECT_EQ(TSDB_CODE_STREAM_VTABLE_NEED_REDEPLOY, sendWalMetaNew(0, 11));
  EXPECT_EQ(nullptr, reader_.walMetaRspCache);

  // Same replay path for a cached NO_DATA response.
  cache.valid = false;
  cache.terminalError = TSDB_CODE_SUCCESS;
  EXPECT_EQ(TSDB_CODE_STREAM_NO_DATA, sendWalMetaNew(1, 12));
  ASSERT_NE(nullptr, reader_.walMetaRspCache);
  ASSERT_EQ(TSDB_CODE_STREAM_NO_DATA, reader_.walMetaRspCacheCode);
  cache.valid = true;
  cache.terminalError = TSDB_CODE_STREAM_VTABLE_NEED_REDEPLOY;
  EXPECT_EQ(TSDB_CODE_STREAM_VTABLE_NEED_REDEPLOY, sendWalMetaNew(1, 12));
  EXPECT_EQ(nullptr, reader_.walMetaRspCache);

  // WAL_META_DATA_NEW shares replayWalMetaRspCache and must also prefer the
  // terminal error over a cached response for the same request id.
  const int64_t cachedBytes[2] = {0, 0};
  reader_.walMetaRspCache = taosMemoryMalloc(sizeof(cachedBytes));
  ASSERT_NE(nullptr, reader_.walMetaRspCache);
  memcpy(reader_.walMetaRspCache, cachedBytes, sizeof(cachedBytes));
  reader_.walMetaRspCacheLen = sizeof(cachedBytes);
  reader_.walMetaRspCacheCode = TSDB_CODE_STREAM_NO_DATA;
  reader_.walMetaRspCacheType = STRIGGER_PULL_WAL_META_DATA_NEW;
  reader_.walMetaRspCacheSessionId = 0;
  reader_.walMetaRspCacheRequestId = 13;
  reader_.walMetaRspCacheRound = 0;
  SSTriggerPullRequestUnion dataReq{};
  dataReq.base.type = STRIGGER_PULL_WAL_META_DATA_NEW;
  dataReq.base.streamId = task_.task.streamId;
  dataReq.base.readerTaskId = task_.task.taskId;
  dataReq.walMetaDataNewReq.lastVer = 0;
  dataReq.walMetaDataNewReq.endVer = 0;
  dataReq.walMetaDataNewReq.withGroupColVals = true;
  dataReq.walMetaDataNewReq.requestId = 13;
  EXPECT_EQ(TSDB_CODE_STREAM_VTABLE_NEED_REDEPLOY, dispatchPull(&vnode_, dataReq));
  EXPECT_EQ(TSDB_CODE_STREAM_VTABLE_NEED_REDEPLOY, gPullResponseCode);
  EXPECT_EQ(nullptr, reader_.walMetaRspCache);

  taosArrayDestroy(reader_.pendingGroupColRefresh);
  reader_.pendingGroupColRefresh = nullptr;
  reader_.vtbCache = nullptr;
  qStreamDestroyTableInfo(&reader_.tableList);
  streamVTableInfoCacheDestroy(&cache);
}

namespace {
SStreamTriggerReaderInfo *gWalLockProbeReader = nullptr;
int32_t                   gWalLockTryCode = TSDB_CODE_SUCCESS;
bool                      gWalLockProbeCalled = false;

void captureWalReplayResponse(SRpcMsg *response) {
  gWalLockProbeCalled = true;
  gWalLockTryCode = taosWTryLockLatch(&gWalLockProbeReader->walMetaBlockLock);
  if (gWalLockTryCode == TSDB_CODE_SUCCESS) {
    taosWUnLockLatch(&gWalLockProbeReader->walMetaBlockLock);
  }
  capturePullResponse(response);
}
}  // namespace

TEST_F(VnodeStreamWalRecoveryTest, WalMetaReplayRespondsWhileHoldingWalMetaBlockLock) {
  SStreamVTableInfoCache cache{};
  ASSERT_EQ(0, streamVTableInfoCacheInit(&cache));
  reader_.vtbCache = &cache;
  reader_.isVtableStream = false;
  reader_.tableType = TD_NORMAL_TABLE;
  reader_.uid = 101;
  reader_.tableList.version = -1;
  reader_.pVnode = &vnode_;
  ASSERT_EQ(0, qStreamSetTableList(&reader_.tableList, 101, 0));
  append(0, 101);

  SSTriggerPullRequestUnion req{};
  req.base.type = STRIGGER_PULL_WAL_META_NEW;
  req.base.streamId = task_.task.streamId;
  req.base.readerTaskId = task_.task.taskId;
  req.walMetaNewReq.lastVer = 0;
  req.walMetaNewReq.ctime = INT64_MAX;
  req.walMetaNewReq.requireAllVersions = false;
  req.walMetaNewReq.withGroupColVals = true;
  req.walMetaNewReq.requestId = 21;

  ASSERT_EQ(0, dispatchPull(&vnode_, req));
  ASSERT_NE(nullptr, reader_.walMetaRspCache);
  cache.valid = true;
  cache.terminalError = TSDB_CODE_STREAM_VTABLE_NEED_REDEPLOY;

  gWalLockProbeReader = &reader_;
  gWalLockTryCode = TSDB_CODE_SUCCESS;
  gWalLockProbeCalled = false;
  stub_.set(tmsgSendRsp, captureWalReplayResponse);
  int32_t replayCode = dispatchPull(&vnode_, req);
  gWalLockProbeReader = nullptr;
  ASSERT_EQ(TSDB_CODE_STREAM_VTABLE_NEED_REDEPLOY, replayCode);
  EXPECT_TRUE(gWalLockProbeCalled);
  EXPECT_NE(TSDB_CODE_SUCCESS, gWalLockTryCode);

  int32_t lockAfterReplay = taosWTryLockLatch(&reader_.walMetaBlockLock);
  EXPECT_EQ(TSDB_CODE_SUCCESS, lockAfterReplay);
  if (lockAfterReplay == TSDB_CODE_SUCCESS) {
    taosWUnLockLatch(&reader_.walMetaBlockLock);
  }
  EXPECT_EQ(TSDB_CODE_STREAM_VTABLE_NEED_REDEPLOY, gPullResponseCode);
  EXPECT_EQ(nullptr, reader_.walMetaRspCache);

  taosMemoryFreeClear(reader_.walMetaRspCache);
  taosArrayDestroy(reader_.pendingGroupColRefresh);
  reader_.pendingGroupColRefresh = nullptr;
  reader_.vtbCache = nullptr;
  qStreamDestroyTableInfo(&reader_.tableList);
  streamVTableInfoCacheDestroy(&cache);
}

TEST_F(VnodeStreamWalRecoveryTest, WalMetaCacheMissDoesNotWaitForVtableLock) {
  SStreamVTableInfoCache cache{};
  ASSERT_EQ(0, streamVTableInfoCacheInit(&cache));
  reader_.vtbCache = &cache;
  reader_.isVtableStream = false;
  reader_.tableType = TD_NORMAL_TABLE;
  reader_.uid = 101;
  reader_.tableList.version = -1;
  reader_.pVnode = &vnode_;
  ASSERT_EQ(0, qStreamSetTableList(&reader_.tableList, 101, 0));
  append(0, 101);

  SSTriggerPullRequestUnion req{};
  req.base.type = STRIGGER_PULL_WAL_META_NEW;
  req.base.streamId = task_.task.streamId;
  req.base.readerTaskId = task_.task.taskId;
  req.walMetaNewReq.lastVer = 0;
  req.walMetaNewReq.ctime = INT64_MAX;
  req.walMetaNewReq.withGroupColVals = true;
  req.walMetaNewReq.requestId = 21;
  ASSERT_EQ(TSDB_CODE_SUCCESS, dispatchPull(&vnode_, req));
  ASSERT_NE(nullptr, reader_.walMetaRspCache);
  ASSERT_EQ(21U, reader_.walMetaRspCacheRequestId);
  req.walMetaNewReq.requestId = 0;

  std::mutex              doneMutex;
  std::condition_variable doneCv;
  bool                    done = false;
  int32_t                 pullCode = TSDB_CODE_INVALID_MSG;
  taosWLockLatch(&cache.lock);
  std::thread requestThread([&]() {
    pullCode = dispatchPull(&vnode_, req);
    {
      std::lock_guard<std::mutex> lock(doneMutex);
      done = true;
    }
    doneCv.notify_one();
  });

  bool finishedWhileLocked = false;
  {
    std::unique_lock<std::mutex> lock(doneMutex);
    finishedWhileLocked = doneCv.wait_for(lock, std::chrono::seconds(5), [&]() { return done; });
  }
  taosWUnLockLatch(&cache.lock);
  requestThread.join();
  EXPECT_EQ(TSDB_CODE_SUCCESS, pullCode);
  EXPECT_TRUE(finishedWhileLocked);
  EXPECT_EQ(TSDB_CODE_SUCCESS, gPullResponseCode);
  EXPECT_EQ(nullptr, reader_.walMetaRspCache);

  taosMemoryFreeClear(reader_.walMetaRspCache);
  taosArrayDestroy(reader_.pendingGroupColRefresh);
  reader_.pendingGroupColRefresh = nullptr;
  reader_.vtbCache = nullptr;
  qStreamDestroyTableInfo(&reader_.tableList);
  streamVTableInfoCacheDestroy(&cache);
}

namespace {
std::atomic<bool> gWalReplayAllocEntered{false};
std::atomic<bool> gWalReplayAllocRelease{false};

void *blockingWalReplayRpcMalloc(int64_t len) {
  gWalReplayAllocEntered.store(true);
  while (!gWalReplayAllocRelease.load()) std::this_thread::yield();
  return taosMemoryCalloc(1, static_cast<size_t>(len > 0 ? len : 1));
}

void freeTestWalReplayRpcCont(void *p) { taosMemoryFree(p); }
}  // namespace

TEST_F(VnodeStreamWalRecoveryTest, TerminalErrorLatchIsSerializedWithWalReplaySnapshot) {
  SStreamVTableInfoCache cache{};
  ASSERT_EQ(0, streamVTableInfoCacheInit(&cache));
  reader_.vtbCache = &cache;
  reader_.isVtableStream = false;
  reader_.tableType = TD_NORMAL_TABLE;
  reader_.uid = 101;
  reader_.tableList.version = -1;
  reader_.pVnode = &vnode_;
  ASSERT_EQ(0, qStreamSetTableList(&reader_.tableList, 101, 0));
  append(0, 101);

  SSTriggerPullRequestUnion req{};
  req.base.type = STRIGGER_PULL_WAL_META_NEW;
  req.base.streamId = task_.task.streamId;
  req.base.readerTaskId = task_.task.taskId;
  req.walMetaNewReq.lastVer = 0;
  req.walMetaNewReq.ctime = INT64_MAX;
  req.walMetaNewReq.requireAllVersions = false;
  req.walMetaNewReq.withGroupColVals = true;
  req.walMetaNewReq.requestId = 22;

  ASSERT_EQ(0, dispatchPull(&vnode_, req));
  ASSERT_NE(nullptr, reader_.walMetaRspCache);
  cache.valid = true;
  cache.terminalError = TSDB_CODE_SUCCESS;
  std::vector<char> firstResponseBody = gPullResponseBody;

  gWalReplayAllocEntered.store(false);
  gWalReplayAllocRelease.store(false);
  stub_.set(rpcMallocCont, blockingWalReplayRpcMalloc);
  stub_.set(rpcFreeCont, freeTestWalReplayRpcCont);

  std::atomic<bool> replayDone{false};
  std::thread replayThread([&]() {
    (void)dispatchPull(&vnode_, req);
    replayDone.store(true);
  });
  auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
  while (!gWalReplayAllocEntered.load() && !replayDone.load() && std::chrono::steady_clock::now() < deadline) {
    std::this_thread::yield();
  }
  bool enteredSnapshotAllocation = gWalReplayAllocEntered.load();
  int32_t cacheLockTry = TSDB_CODE_SUCCESS;
  if (enteredSnapshotAllocation) {
    cacheLockTry = taosWTryLockLatch(&cache.lock);
    if (cacheLockTry == TSDB_CODE_SUCCESS) {
      cache.terminalError = TSDB_CODE_STREAM_VTABLE_NEED_REDEPLOY;
      taosWUnLockLatch(&cache.lock);
    }
  }
  gWalReplayAllocRelease.store(true);
  replayThread.join();
  ASSERT_TRUE(enteredSnapshotAllocation);
  ASSERT_NE(TSDB_CODE_SUCCESS, cacheLockTry);
  EXPECT_NE(TSDB_CODE_STREAM_VTABLE_NEED_REDEPLOY, gPullResponseCode);
  EXPECT_EQ(firstResponseBody, gPullResponseBody);

  taosWLockLatch(&cache.lock);
  cache.terminalError = TSDB_CODE_STREAM_VTABLE_NEED_REDEPLOY;
  taosWUnLockLatch(&cache.lock);
  ASSERT_EQ(TSDB_CODE_STREAM_VTABLE_NEED_REDEPLOY, dispatchPull(&vnode_, req));
  EXPECT_EQ(TSDB_CODE_STREAM_VTABLE_NEED_REDEPLOY, gPullResponseCode);
  EXPECT_EQ(nullptr, reader_.walMetaRspCache);

  taosMemoryFreeClear(reader_.walMetaRspCache);
  taosArrayDestroy(reader_.pendingGroupColRefresh);
  reader_.pendingGroupColRefresh = nullptr;
  reader_.vtbCache = nullptr;
  qStreamDestroyTableInfo(&reader_.tableList);
  streamVTableInfoCacheDestroy(&cache);
}

class VnodeStreamWidthTxnTest : public VnodeStreamWalRecoveryTest {
 protected:
  bool txnFiles() const override { return true; }
  void TearDown() override {
    RecordProperty("schema_reads", static_cast<int>(schemaUids.size()));
    RecordProperty("name_index_reads", nameReads);
    taosArrayDestroy(reader_.timeAlignWidthTxns);
    VnodeStreamWalRecoveryTest::TearDown();
  }
  void SetUp() override {
    VnodeStreamWalRecoveryTest::SetUp();
    reader_.pVnode = &vnode_;
    reader_.timeAlignConsumer = true;
    reader_.tableType = TSDB_VIRTUAL_NORMAL_TABLE;
    auto *value = static_cast<SColumnInfoData *>(taosArrayGet(reader_.triggerBlock->pDataBlock, 1));
    value->info.type = TSDB_DATA_TYPE_VARCHAR;
    value->info.bytes = 16;
    stub_.set(
        metaGetTbTSchema, +[](SMeta *, tb_uid_t uid, int32_t, int) -> STSchema * {
          auto *self = static_cast<VnodeStreamWidthTxnTest *>(active_);
          self->schemaUids.push_back(uid);
          SSchema cols[2] = {};
          cols[0].colId = 1;
          cols[0].type = TSDB_DATA_TYPE_TIMESTAMP;
          cols[0].bytes = sizeof(int64_t);
          cols[1].colId = 2;
          cols[1].type = TSDB_DATA_TYPE_VARCHAR;
          cols[1].bytes = self->wider && (uid == 102 || uid == 204) ? 64 : 16;
          return tBuildTSchema(cols, 2, 1);
        });
    stub_.set(
        metaGetTableUidByName, +[](void *, char *name, uint64_t *uid, int64_t) -> int {
          auto *self = static_cast<VnodeStreamWidthTxnTest *>(active_);
          ++self->nameReads;
          *uid = strcmp(name, "installed") == 0 ? 102 : 901;
          return 0;
        });
  }

  void appendTxn(int64_t ver, txn_id_t txn, tmsg_t type, const char *name = nullptr, tb_uid_t suid = 204) {
    std::vector<char> body(sizeof(SMsgHead) + 512);
    auto             *payload = reinterpret_cast<uint8_t *>(body.data()) + sizeof(SMsgHead);
    int32_t           length = 0;
    if (type == TDMT_VND_ALTER_TABLE) {
      SVAlterTbReq alter{};
      alter.tbName = const_cast<char *>(name);
      alter.action = TSDB_ALTER_TABLE_UPDATE_COLUMN_BYTES;
      alter.colName = const_cast<char *>("v");
      alter.colModType = TSDB_DATA_TYPE_VARCHAR;
      alter.colModBytes = 64;
      alter.txnId = txn;
      SEncoder encoder{};
      tEncoderInit(&encoder, payload, 512);
      ASSERT_EQ(0, tEncodeSVAlterTbReq(&encoder, &alter));
      length = encoder.pos;
      tEncoderClear(&encoder);
    } else if (type == TDMT_VND_TXN_COMMIT) {
      SVTxnCommitReq req{};
      req.txnId = txn;
      length = tSerializeSVTxnCommitReq(payload, 512, &req);
    } else if (type == TDMT_VND_TXN_ROLLBACK) {
      SVTxnRollbackReq req{};
      req.txnId = txn;
      length = tSerializeSVTxnRollbackReq(payload, 512, &req);
    } else {
      ASSERT_TRUE(type == TDMT_VND_CREATE_STB || type == TDMT_VND_ALTER_STB);
      SVCreateStbReq stable{};
      stable.name = const_cast<char *>("source");
      stable.suid = suid;
      stable.txnId = txn;
      SEncoder encoder{};
      tEncoderInit(&encoder, payload, 512);
      ASSERT_EQ(0, tEncodeSVCreateStbReq(&encoder, &stable));
      length = encoder.pos;
      tEncoderClear(&encoder);
    }
    ASSERT_GE(length, 0);
    SWalSyncInfo sync{};
    ASSERT_EQ(0, walAppendLog(vnode_.pWal, ver, type, sync, body.data(), sizeof(SMsgHead) + length, txn, nullptr));
    ASSERT_EQ(0, walCommit(vnode_.pWal, ver));
    walApplyVer(vnode_.pWal, ver);
  }

  bool                  wider = false;
  int                   nameReads = 0;
  std::vector<tb_uid_t> schemaUids;
};

TEST_F(VnodeStreamWidthTxnTest, UnrelatedCommitAndRollbackDoNotReadInstalledSchemas) {
  appendTxn(0, 10, TDMT_VND_CREATE_STB);
  appendTxn(1, 10, TDMT_VND_TXN_COMMIT);
  requestMeta(0, INT64_MAX, TSDB_CODE_STREAM_NO_DATA, 2, {});
  EXPECT_EQ(0, nameReads);
  EXPECT_TRUE(schemaUids.empty());
  RecordProperty("unrelated_commit_full_schema_reads", static_cast<int>(schemaUids.size()));
  RecordProperty("unrelated_commit_name_index_reads", nameReads);
  appendTxn(2, 11, TDMT_VND_ALTER_TABLE, "installed");
  appendTxn(3, 11, TDMT_VND_TXN_ROLLBACK);
  requestMeta(2, INT64_MAX, TSDB_CODE_STREAM_NO_DATA, 4, {});
  EXPECT_EQ(1, nameReads);
  EXPECT_TRUE(schemaUids.empty());
}

TEST_F(VnodeStreamWidthTxnTest, ResumeChecksOnlyCommittedSourceAgainstCurrentBinding) {
  int64_t key[2] = {0, 102};
  ASSERT_EQ(0, tSimpleHashRemove(reader_.uidHashTrigger, key, sizeof(key)));
  appendTxn(0, 10, TDMT_VND_ALTER_TABLE, "outside");
  appendTxn(1, 11, TDMT_VND_ALTER_TABLE, "installed");
  appendTxn(2, 10, TDMT_VND_TXN_COMMIT);
  requestMeta(0, INT64_MAX, TSDB_CODE_STREAM_NO_DATA, 3, {});
  EXPECT_TRUE(schemaUids.empty());
  EXPECT_EQ(2, nameReads);
  RecordProperty("unbound_widen_commit_full_schema_reads", static_cast<int>(schemaUids.size()));
  wider = true;
  ASSERT_EQ(0, tSimpleHashPut(reader_.uidHashTrigger, key, sizeof(key), &columns_, sizeof(columns_)));
  appendTxn(3, 11, TDMT_VND_TXN_COMMIT);
  requestMeta(3, INT64_MAX, 0, 4, {}, 3);
  EXPECT_EQ(std::vector<tb_uid_t>({102}), schemaUids);
}

TEST_F(VnodeStreamWidthTxnTest, StartingAtCommitReconcilesMissingPrepare) {
  appendTxn(0, 11, TDMT_VND_ALTER_TABLE, "installed");
  appendTxn(1, 11, TDMT_VND_TXN_COMMIT);
  wider = true;
  requestMeta(1, INT64_MAX, 0, 2, {}, 1);
  EXPECT_EQ(std::vector<tb_uid_t>({101, 102}), schemaUids);
}

TEST_F(VnodeStreamWidthTxnTest, GapDropsPreviouslyObservedBegin) {
  appendTxn(0, 10, TDMT_VND_CREATE_STB);
  requestMeta(0, INT64_MAX, TSDB_CODE_STREAM_NO_DATA, 1, {});
  appendTxn(1, 10, TDMT_VND_ALTER_TABLE, "installed");
  appendTxn(2, 10, TDMT_VND_TXN_COMMIT);
  wider = true;
  requestMeta(2, INT64_MAX, 0, 3, {}, 2);
  EXPECT_EQ(std::vector<tb_uid_t>({101, 102}), schemaUids);
}

TEST_F(VnodeStreamWidthTxnTest, ParentSchemaForSeveralChildrenIsReadOnce) {
  ASSERT_EQ(0, initStreamTableListInfo(&reader_.vSetTableList, UIDMAP_SINGLE));
  for (int64_t child : {301LL, 302LL}) {
    int64_t key[2] = {204, child};
    ASSERT_EQ(0, tSimpleHashPut(reader_.uidHashTrigger, key, sizeof(key), &columns_, sizeof(columns_)));
  }
  ASSERT_EQ(0, qBuildVTableList(&reader_));
  appendTxn(0, 11, TDMT_VND_ALTER_STB);
  appendTxn(1, 11, TDMT_VND_ALTER_STB);
  appendTxn(2, 11, TDMT_VND_TXN_COMMIT);
  wider = true;
  requestMeta(0, INT64_MAX, 0, 3, {}, 2);
  EXPECT_EQ(0, nameReads);
  EXPECT_EQ(std::vector<tb_uid_t>({204}), schemaUids);
}

TEST_F(VnodeStreamWidthTxnTest, ReconcilesWhenTransactionExceedsCandidateCapacity) {
  // Greater than the eight distinct schemas retained per transaction.
  for (int i = 0; i < 9; ++i) appendTxn(i, 11, TDMT_VND_ALTER_STB, nullptr, 400 + i);
  appendTxn(9, 11, TDMT_VND_ALTER_TABLE, "installed");
  appendTxn(10, 11, TDMT_VND_TXN_COMMIT);
  wider = true;
  requestMeta(0, INT64_MAX, 0, 11, {}, 10);
  EXPECT_EQ(std::vector<tb_uid_t>({101, 102}), schemaUids);
}

class VnodeStreamTimeAlignWalTest : public VnodeStreamWalRecoveryTest {
 protected:
  void SetUp() override {
    VnodeStreamWalRecoveryTest::SetUp();
    vnode_.pWal->cfg.segSize = 1024 * 1024;
    reader_.timeAlignConsumer = true;
  }

  void TearDown() override {
    taosHashCleanup(reader_.pTimeAlignRounds);
    EXPECT_EQ(0, taosHashGetSize(vnode_.pWal->pRefHash));
    VnodeStreamWalRecoveryTest::TearDown();
  }

  void appendDelete(int64_t ver, std::vector<int64_t> targets, int64_t firstTs, int64_t lastTs) {
    SDeleteRes erased{};
    SArray     uids{};
    uids.size = uids.capacity = targets.size();
    uids.elemSize = sizeof(int64_t);
    uids.pData = targets.data();
    erased.uidList = &uids;
    erased.skey = firstTs;
    erased.ekey = lastTs;
    int32_t len = 0, code = 0;
    tEncodeSize(tEncodeDeleteRes, &erased, len, code);
    ASSERT_EQ(0, code);
    std::vector<char> body(sizeof(SMsgHead) + len);
    SEncoder          enc{};
    tEncoderInit(&enc, reinterpret_cast<uint8_t *>(body.data()) + sizeof(SMsgHead), len);
    ASSERT_EQ(0, tEncodeDeleteRes(&enc, &erased));
    tEncoderClear(&enc);
    SWalSyncInfo sync{};
    ASSERT_EQ(0, walAppendLog(vnode_.pWal, ver, TDMT_VND_DELETE, sync, body.data(), body.size(), 0, nullptr));
    ASSERT_EQ(0, walCommit(vnode_.pWal, ver));
    walApplyVer(vnode_.pWal, ver);
  }

  int32_t request(SSTriggerPullRequestUnion &req) {
    req.base.streamId = task_.task.streamId;
    req.base.readerTaskId = task_.task.taskId;
    if (!req.base.sessionId) req.base.sessionId = STREAM_TRIGGER_HISTORY_SESSIONID;
    int32_t len = tSerializeSTriggerPullRequest(nullptr, 0, &req.base);
    if (len <= 0) return len;
    std::vector<char> wire(sizeof(SMsgHead) + len);
    EXPECT_EQ(len, tSerializeSTriggerPullRequest(wire.data() + sizeof(SMsgHead), len, &req.base));
    SRpcMsg msg{};
    msg.msgType = TDMT_STREAM_TRIGGER_PULL;
    msg.pCont = wire.data();
    msg.contLen = wire.size();
    response_.clear();
    return vnodeProcessStreamReaderMsg(&vnode_, &msg, nullptr);
  }

  void expectRetiredArchiveProbe(ESTriggerPullType type) {
    task_.task.flags |= STREAM_FLAG_EXTEND_ARCHIVE_BUDGET;
    vnode_.pWal->cfg.segSize = 1;
    std::vector<char> body(4 * 1024 * 1024, 0);
    reinterpret_cast<SSubmitReq2Msg *>(body.data())->version = htobe64(SUBMIT_REQ_MSG_VERSION_ARCHIVE);
    appendSubmitBody(0, body);
    appendSubmitBody(1, body);
    append(2, 101);
    ingestUs_ = taosGetTimestampUs();
    stub_.set(taosClockGetTime, ingestTime);
    recycleAt_ = 2;
    stub_.set(walFetchHead, fetchWithRetention);
    SSTriggerPullRequestUnion page{};
    page.base.type = type;
    if (type == STRIGGER_PULL_WAL_META_NEW) page.walMetaNewReq.ctime = INT64_MAX;
    page.base.sessionId = STREAM_TRIGGER_REALTIME_SESSIONID;
    ASSERT_EQ(0, request(page));
    EXPECT_EQ(2, headCalls_);
    ASSERT_EQ(2, walGetFirstVer(vnode_.pWal));
    ASSERT_EQ(TSDB_CODE_STREAM_NO_DATA, gPullResponseCode);
    int64_t values[3]{};
    ASSERT_EQ(sizeof(values), response_.size());
    memcpy(values, response_.data(), sizeof(values));
    EXPECT_EQ(1, values[0]);
    EXPECT_GT(values[1], 0);
    EXPECT_EQ(1, values[2]);
    if (type == STRIGGER_PULL_WAL_META_NEW) {
      requestMeta(values[0], INT64_MAX, 0, 3, {2});
      return;
    }
    page.walMetaDataNewReq.lastVer = values[0];
    ASSERT_EQ(0, request(page));
    ASSERT_EQ(TSDB_CODE_STREAM_NO_DATA, gPullResponseCode);
    ASSERT_EQ(2 * sizeof(int64_t), response_.size());
    memcpy(&page.walMetaDataNewReq.lastVer, response_.data(), sizeof(int64_t));
    ASSERT_EQ(2, page.walMetaDataNewReq.lastVer);
    ASSERT_EQ(0, request(page));
    ASSERT_EQ(0, gPullResponseCode);
    ASSERT_NE(nullptr, reader_.metaBlock);
    ASSERT_EQ(1, static_cast<SSDataBlock *>(reader_.metaBlock)->info.rows);
  }

  void expectArchivePage(int64_t first, int64_t next, bool incomplete, int32_t pages = 1) {
    for (auto type : {STRIGGER_PULL_WAL_META_NEW, STRIGGER_PULL_WAL_META_DATA_NEW}) {
      SCOPED_TRACE(type);
      SSTriggerPullRequestUnion page{};
      page.base.type = type;
      page.base.sessionId = STREAM_TRIGGER_REALTIME_SESSIONID;
      if (type == STRIGGER_PULL_WAL_META_NEW) {
        page.walMetaNewReq.lastVer = first;
        page.walMetaNewReq.ctime = INT64_MAX;
      } else {
        page.walMetaDataNewReq.lastVer = first;
      }
      ASSERT_EQ(0, request(page));
      ASSERT_EQ(TSDB_CODE_STREAM_NO_DATA, gPullResponseCode);
      int64_t values[3] = {};
      ASSERT_EQ((incomplete ? 3 : 2) * sizeof(int64_t) + (pages - 1) * 2 * sizeof(int64_t), response_.size());
      memcpy(values, response_.data(), (incomplete ? 3 : 2) * sizeof(int64_t));
      EXPECT_EQ(next, values[0]);
      for (int32_t i = 1; i < pages; ++i) {
        int64_t boundary[2] = {};
        memcpy(boundary, response_.data() + (1 + 2 * i) * sizeof(int64_t), sizeof(boundary));
        EXPECT_EQ(next + i, boundary[0]);
        EXPECT_GT(boundary[1], 0);
      }
      EXPECT_GT(values[1], 0);
      EXPECT_EQ(incomplete ? 1 : 0, values[2]);
    }
  }
};

TEST_F(VnodeStreamTimeAlignWalTest, ForeignSubmitsDeletesAndLaterRowsDoNotChangeTheFrozenPrefix) {
  for (int64_t ver = 0; ver < 255; ++ver) append(ver, 102);
  appendDelete(255, {101}, 500, 500);
  int64_t uid = 101;
  SArray  uids{};
  uids.size = uids.capacity = 1;
  uids.elemSize = sizeof(uid);
  uids.pData = &uid;
  append(256, 101);
  vnode_.state.applied = 256;
  SSTriggerPullRequestUnion bound{};
  bound.base.type = STRIGGER_PULL_TIME_ALIGN_BOUND;
  bound.timeAlignRoundReq.roundId = 12;
  bound.timeAlignRoundReq.window = {INT64_MIN, INT64_MAX};
  ASSERT_EQ(0, request(bound));
  // A later submit must stay beyond the captured cut even across retries.
  append(257, 101);
  SSTriggerPullRequestUnion probe{};
  probe.base.type = STRIGGER_PULL_TIME_ALIGN_WAL_RANGE;
  probe.walRangeReq.roundId = 12;
  probe.walRangeReq.uids = &uids;
  probe.walRangeReq.throughTs = 1256;
  probe.walRangeReq.selectionId = 17;
  ASSERT_EQ(0, request(probe));
  SSTriggerTimeAlignWalRangeRsp reply{};
  ASSERT_EQ(0, tDeserializeSTriggerTimeAlignWalRangeRsp(response_.data(), response_.size(), &reply));
  EXPECT_FALSE(reply.changed);
  ASSERT_EQ(256, reply.nextVer);
  auto first = response_;
  ASSERT_EQ(0, request(probe));
  EXPECT_EQ(first, response_);
  probe.walRangeReq.uids = nullptr;
  probe.walRangeReq.firstVer = 10;
  EXPECT_EQ(TSDB_CODE_STREAM_EXEC_CANCELLED, request(probe));
  probe.walRangeReq.firstVer = reply.nextVer;
  ASSERT_EQ(0, request(probe));
  ASSERT_EQ(0, tDeserializeSTriggerTimeAlignWalRangeRsp(response_.data(), response_.size(), &reply));
  EXPECT_TRUE(reply.changed);
  EXPECT_EQ(257, reply.nextVer);
  --probe.walRangeReq.throughTs;
  EXPECT_EQ(TSDB_CODE_STREAM_EXEC_CANCELLED, request(probe));
  probe.walRangeReq.uids = &uids;
  probe.walRangeReq.selectionId = 0;
  ASSERT_EQ(0, request(probe));
  ASSERT_EQ(0, tDeserializeSTriggerTimeAlignWalRangeRsp(response_.data(), response_.size(), &reply));
  EXPECT_FALSE(reply.changed);
  EXPECT_EQ(257, reply.nextVer);
  reader_.deleteReCalc = 1;
  probe.walRangeReq.firstVer = 255;
  probe.walRangeReq.hasFromTs = true;
  probe.walRangeReq.fromTs = probe.walRangeReq.throughTs + 1;
  ASSERT_EQ(0, request(probe));
  ASSERT_EQ(0, tDeserializeSTriggerTimeAlignWalRangeRsp(response_.data(), response_.size(), &reply));
  EXPECT_TRUE(reply.changed);
  EXPECT_EQ(256, reply.nextVer);
  uid = 103;
  EXPECT_EQ(TSDB_CODE_STREAM_NO_CONTEXT, request(probe));
  bound.base.type = STRIGGER_PULL_TIME_ALIGN_RELEASE;
  ASSERT_EQ(0, request(bound));
  EXPECT_EQ(TSDB_CODE_STREAM_EXEC_CANCELLED, request(probe));
}

TEST_F(VnodeStreamTimeAlignWalTest, OrdinaryDeleteReportsBoundTablesAfterForeignTargets) {
  appendDelete(0, {104, 102, 103, 101}, 500, 520);
  SSTriggerPullRequestUnion page{};
  page.base.type = STRIGGER_PULL_WAL_META_NEW;
  page.walMetaNewReq.ctime = INT64_MAX;
  ASSERT_EQ(0, request(page));
  ASSERT_EQ(TSDB_CODE_STREAM_NO_DATA, gPullResponseCode);
  reader_.deleteReCalc = 1;
  ASSERT_EQ(0, request(page));
  ASSERT_EQ(0, gPullResponseCode);
  SSDataBlock        meta{}, deleted{}, tables{};
  SSTriggerWalNewRsp rsp{};
  rsp.metaBlock = &meta;
  rsp.deleteBlock = &deleted;
  rsp.tableBlock = &tables;
  ASSERT_EQ(0, tDeserializeSStreamWalDataResponse(response_.data(), response_.size(), &rsp, nullptr));
  std::vector<int64_t> actual;
  for (int32_t r = 0; r < deleted.info.rows; ++r) {
    for (int32_t c = STREAM_WAL_META_GID_COL; c <= STREAM_WAL_META_VER_COL; ++c) {
      const auto *col = static_cast<const SColumnInfoData *>(taosArrayGet(deleted.pDataBlock, c));
      actual.push_back(*reinterpret_cast<const int64_t *>(colDataGetData(col, r)));
    }
  }
  blockDataFreeRes(&meta);
  blockDataFreeRes(&deleted);
  blockDataFreeRes(&tables);
  EXPECT_EQ((std::vector<int64_t>{102, 500, 520, 0, 101, 500, 520, 0}), actual);
}

TEST_F(VnodeStreamTimeAlignWalTest, SubmitRangeChecksActualRowsAtBothEndpoints) {
  append(0, 101, {0, 10, 20});
  appendRows(1, 102, {1000, 1010, 1020});
  vnode_.state.applied = 1;
  SSTriggerPullRequestUnion bound{};
  bound.base.type = STRIGGER_PULL_TIME_ALIGN_BOUND;
  bound.timeAlignRoundReq.roundId = 12;
  bound.timeAlignRoundReq.window = {INT64_MIN, INT64_MAX};
  ASSERT_EQ(0, request(bound));

  int64_t uid = 101;
  SArray  uids{};
  uids.size = uids.capacity = 1;
  uids.elemSize = sizeof(uid);
  uids.pData = &uid;
  SSTriggerPullRequestUnion probe{};
  probe.base.type = STRIGGER_PULL_TIME_ALIGN_WAL_RANGE;
  probe.walRangeReq.roundId = 12;
  probe.walRangeReq.uids = &uids;
  probe.walRangeReq.hasFromTs = true;
  auto expect = [&](int64_t from, int64_t through, bool changed) {
    probe.walRangeReq.fromTs = from;
    probe.walRangeReq.throughTs = through;
    ASSERT_EQ(0, request(probe));
    SSTriggerTimeAlignWalRangeRsp reply{};
    ASSERT_EQ(0, tDeserializeSTriggerTimeAlignWalRangeRsp(response_.data(), response_.size(), &reply));
    EXPECT_EQ(changed, reply.changed) << from << " through " << through;
  };
  for (int64_t target : {101, 102}) {
    uid = target;
    expect(1001, 1009, false);
    expect(1000, 1000, true);
    expect(1001, 1010, true);
    expect(1010, 1019, true);
    expect(1021, 1030, false);
    expect(1005, 1004, false);
  }
  bound.base.type = STRIGGER_PULL_TIME_ALIGN_RELEASE;
  EXPECT_EQ(0, request(bound));
}

TEST_F(VnodeStreamTimeAlignWalTest, LiveCheckReadsSparseCellsAndReportsExpiredVersions) {
  vnode_.state.applied = -1;
  vnode_.pWal->cfg.segSize = 1;
  SSTriggerPullRequestUnion bound{};
  bound.base.type = STRIGGER_PULL_TIME_ALIGN_BOUND;
  bound.base.sessionId = STREAM_TRIGGER_REALTIME_SESSIONID;
  bound.timeAlignRoundReq.roundId = 31;
  bound.timeAlignRoundReq.window = {INT64_MIN, INT64_MAX};
  ASSERT_EQ(0, request(bound));
  append(0, 101, {0, 2, 4});
  appendRows(1, 101, {1000, 1002, 1004}, {CV_FLAG_NONE, CV_FLAG_NULL, CV_FLAG_VALUE});

  SSTriggerPullRequestUnion meta{};
  meta.base.type = STRIGGER_PULL_WAL_META_NEW;
  meta.base.sessionId = STREAM_TRIGGER_REALTIME_SESSIONID;
  meta.base.timeAlignWalRound = 31;
  meta.base.timeAlignWalRequest = 1;
  meta.walMetaNewReq.ctime = INT64_MAX;
  ASSERT_EQ(0, request(meta));
  ASSERT_EQ(0, gPullResponseCode);

  STimeAlignWalProbe probes[] = {{0, 101, 999, 2},  {0, 101, 1000, 2}, {0, 101, 1001, 2}, {0, 101, 1004, 2},
                                 {0, 101, 1005, 2}, {1, 101, 1000, 2}, {1, 101, 1002, 2}, {1, 101, 1004, 2}};
  SArray             cells{};
  cells.size = cells.capacity = sizeof(probes) / sizeof(probes[0]);
  cells.elemSize = sizeof(probes[0]);
  cells.pData = probes;
  SSTriggerPullRequestUnion check{};
  check.base = meta.base;
  check.base.type = STRIGGER_PULL_TIME_ALIGN_WAL_CHECK;
  check.base.timeAlignWalRequest = 2;
  check.walCheckReq.metaRequest = 1;
  check.walCheckReq.cells = &cells;
  stub_.set(metaGetTbTSchema, replaySchema);
  ASSERT_EQ(0, request(check));
  ASSERT_EQ(0, tDecodeTimeAlignWalCheckRsp(response_.data(), response_.size(), 2, probes, cells.size));
  const bool expected[] = {false, true, false, true, false, false, true, true};
  for (size_t i = 0; i < cells.size; ++i) EXPECT_EQ(expected[i], probes[i].written) << i;

  // All eight source row keys round to the same millisecond. Check each exact
  // nanosecond using both submit layouts, including an omitted and a NULL cell.
  vnode_.config.tsdbCfg.precision = TSDB_TIME_PRECISION_NANO;
  reader_.timeAlignPrecision = TSDB_TIME_PRECISION_MILLI + 1;
  for (auto &probe : probes) {
    probe.physical = true;
    probe.written = false;
  }
  check.base.timeAlignWalRequest = 3;
  ASSERT_EQ(0, request(check));
  ASSERT_EQ(0, tDecodeTimeAlignWalCheckRsp(response_.data(), response_.size(), 3, probes, cells.size));
  for (size_t i = 0; i < cells.size; ++i) EXPECT_EQ(expected[i], probes[i].written) << i;
  append(2);
  headError_ = TSDB_CODE_WAL_LOG_NOT_EXIST;
  stub_.set(walFetchHead, failedHead);
  EXPECT_EQ(headError_, request(check));  // Failure within retained WAL must surface.
  stub_.reset(walFetchHead);
  headCalls_ = 0;
  recycleAt_ = 1;
  stub_.set(walFetchHead, fetchWithRetention);
  ASSERT_EQ(0, request(check));
  EXPECT_EQ(TSDB_CODE_STREAM_NO_DATA, gPullResponseCode);
  EXPECT_TRUE(response_.empty());
  stub_.reset(walFetchHead);
  ASSERT_EQ(0, request(check));
  EXPECT_EQ(TSDB_CODE_STREAM_NO_DATA, gPullResponseCode);
  EXPECT_TRUE(response_.empty());
  bound.base.type = STRIGGER_PULL_TIME_ALIGN_RELEASE;
  EXPECT_EQ(0, request(bound));
}

class VnodeLocalWalLayoutTest : public VnodeStreamTimeAlignWalTest, public ::testing::WithParamInterface<bool> {
 protected:
  void TearDown() override {
    blockDataDestroy(reader_.extendedWalBlock[0]);
    blockDataDestroy(reader_.extendedWalBlock[1]);
    VnodeStreamTimeAlignWalTest::TearDown();
  }
};

TEST_P(VnodeLocalWalLayoutTest, SetTableAndWalResponsesUseTheLocalLayout) {
  const bool wide = GetParam();
  vnode_.config.vgId = wide ? 7 : 8;
  const int64_t uid = 101;
  int64_t       table[2] = {0, uid};
  SSchema       schema[4] = {};
  for (int i = 0; i < 4; ++i) {
    schema[i].colId = static_cast<col_id_t>(i + 1);
    schema[i].type = i ? TSDB_DATA_TYPE_BIGINT : TSDB_DATA_TYPE_TIMESTAMP;
    schema[i].bytes = sizeof(int64_t);
  }
  taosHashClear(reader_.triggerTableSchemaMapVTable);
  taosMemoryFree(schema_);
  schema_ = tBuildTSchema(schema, 4, 1);
  ASSERT_NE(nullptr, schema_);
  for (int64_t tableUid : {101, 102})
    ASSERT_EQ(0,
              taosHashPut(reader_.triggerTableSchemaMapVTable, &tableUid, sizeof(tableUid), &schema_, sizeof(schema_)));
  SSTriggerPullRequestUnion install{};
  install.base.type = STRIGGER_PULL_SET_TABLE;
  install.setTableReq.timeAlignPrecision = 1;
  SSHashObj *maps[2]{}, *columns[2]{};
  int16_t    templates[] = {1, 1};
  SArray     aliases{};
  aliases.pData = templates;
  aliases.size = aliases.capacity = 2;
  aliases.elemSize = sizeof(int16_t);
  for (int side = 0; side < 2; ++side) {
    const bool extended = side ? !wide : wide;
    maps[side] = tSimpleHashInit(2, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY));
    columns[side] = tSimpleHashInit(4, taosGetDefaultHashFunction(TSDB_DATA_TYPE_SMALLINT));
    for (int16_t i = 0; i < (extended ? 4 : 2); ++i) {
      const int16_t cid = extended && i ? static_cast<int16_t>(2 + i % 3) : static_cast<int16_t>(i + 1);
      ASSERT_EQ(0, tSimpleHashPut(columns[side], &i, sizeof(i), &cid, sizeof(cid)));
    }
    ASSERT_EQ(0, tSimpleHashPut(maps[side], table, sizeof(table), &columns[side], sizeof(columns[side])));
    install.setTableReq.physicalAliases[side] = extended ? &aliases : nullptr;
  }
  install.setTableReq.uidInfoTrigger = maps[0];
  install.setTableReq.uidInfoCalc = maps[1];
  ASSERT_EQ(0, request(install));
  for (int side = 0; side < 2; ++side) {
    tSimpleHashCleanup(maps[side]);
    tSimpleHashCleanup(columns[side]);
  }

  append(0, uid);
  int64_t version = 0;
  SArray  versions{};
  versions.pData = &version;
  versions.size = versions.capacity = 1;
  versions.elemSize = sizeof(version);
  SSTriggerPullRequestUnion pull{};
  pull.walDataNewReq.versions = &versions;
  pull.walDataNewReq.ranges = tSimpleHashInit(1, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT));
  const int64_t range[] = {INT64_MIN, INT64_MAX};
  ASSERT_EQ(0, tSimpleHashPut(pull.walDataNewReq.ranges, &uid, sizeof(uid), range, sizeof(range)));
  for (int side = 0; side < 2; ++side) {
    pull.base.type = side ? STRIGGER_PULL_WAL_CALC_DATA_NEW : STRIGGER_PULL_WAL_DATA_NEW;
    ASSERT_EQ(0, request(pull));
    ASSERT_EQ(0, gPullResponseCode);
    SSDataBlock        block{};
    SSTriggerWalNewRsp reply{};
    reply.dataBlock = &block;
    SArray *slices = taosArrayInit(1, sizeof(int64_t) * 3);
    ASSERT_EQ(0, tDeserializeSStreamWalDataResponse(response_.data(), response_.size(), &reply, slices));
    const int expected = (side ? !wide : wide) ? 5 : 3;
    ASSERT_EQ(expected, blockDataGetNumOfCols(&block));
    ASSERT_EQ(1, block.info.rows);
    EXPECT_EQ(1U, taosArrayGetSize(slices));
    for (int index : {0, expected - 2, expected - 1}) {
      const auto *col = static_cast<SColumnInfoData *>(taosArrayGet(block.pDataBlock, index));
      ASSERT_FALSE(colDataIsNull_s(col, 0));
      EXPECT_EQ(index == 0              ? 1000
                : index == expected - 2 ? 2000
                                        : 0,
                *reinterpret_cast<const int64_t *>(colDataGetData(col, 0)));
    }
    blockDataFreeRes(&block);
    taosArrayDestroy(slices);
  }
  tSimpleHashCleanup(pull.walDataNewReq.ranges);
}

TEST_P(VnodeLocalWalLayoutTest, MixedPrecisionRowAndColumnSubmitsKeepPhysicalKeysWhenRequested) {
  vnode_.config.tsdbCfg.precision = TSDB_TIME_PRECISION_NANO;
  const int16_t tsSlot = 0, tsCid = PRIMARYKEY_TIMESTAMP_COL_ID;
  ASSERT_EQ(0, tSimpleHashPut(columns_, &tsSlot, sizeof(tsSlot), &tsCid, sizeof(tsCid)));
  append(0, 101, {1000001}, CV_FLAG_NULL);
  appendRows(1, 101, {1001002, 1001003}, {CV_FLAG_NULL, CV_FLAG_NONE});
  appendRows(2, 101, {1001002});
  int64_t versions[] = {0, 1, 2};
  SArray  sequence{};
  sequence.pData = versions;
  sequence.elemSize = sizeof(int64_t);
  sequence.size = sequence.capacity = 3;
  const int64_t             uid = 101, range[] = {1, 1};
  SSTriggerPullRequestUnion pull{};
  pull.base.type = STRIGGER_PULL_WAL_DATA_NEW;
  pull.walDataNewReq.versions = &sequence;
  pull.walDataNewReq.ranges = tSimpleHashInit(1, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT));
  ASSERT_EQ(0, tSimpleHashPut(pull.walDataNewReq.ranges, &uid, sizeof(uid), range, sizeof(range)));
  SArray *slices = taosArrayInit(1, 3 * sizeof(int64_t));
  ASSERT_NE(nullptr, slices);
  SSDataBlock block{};
  for (int layout : {GetParam() ? 1 : 0, GetParam() ? 0 : 1, 2}) {
    bool                      keys = layout != 0;
    bool                      masks = layout == 2;
    SSTriggerPullRequestUnion install{};
    install.base.type = STRIGGER_PULL_SET_TABLE;
    install.setTableReq.timeAlignPrecision = TSDB_TIME_PRECISION_MILLI + 1;
    install.setTableReq.physicalWalKeys = keys;
    install.setTableReq.physicalWalCells = masks;
    install.setTableReq.uidInfoTrigger = reader_.uidHashTrigger;
    install.setTableReq.uidInfoCalc = reader_.uidHashCalc;
    ASSERT_EQ(0, request(install));
    ASSERT_EQ(0, request(pull));
    ASSERT_EQ(0, gPullResponseCode);
    SSTriggerWalNewRsp response{};
    response.dataBlock = &block;
    ASSERT_EQ(0, tDeserializeSStreamWalDataResponse(response_.data(), response_.size(), &response, slices));
    ASSERT_EQ(4, block.info.rows);
    const int keySlot = tStreamWalPhysicalTsSlot(&block);
    ASSERT_EQ(masks ? 3 : keys ? 2 : -1, keySlot);
    ASSERT_EQ(masks ? 2 : -1, tStreamWalNullMaskSlot(&block));
    for (int row = 0; row < 4; ++row) {
      const auto *ts = static_cast<const SColumnInfoData *>(taosArrayGet(block.pDataBlock, 0));
      ASSERT_FALSE(colDataIsNull_s(ts, row));
      EXPECT_EQ(1, *reinterpret_cast<const int64_t *>(colDataGetData(ts, row)));
      if (masks) {
        const auto *mask = static_cast<const SColumnInfoData *>(taosArrayGet(block.pDataBlock, 2));
        EXPECT_EQ(row < 2 ? 2U : 0U, *reinterpret_cast<const uint64_t *>(colDataGetData(mask, row)));
      }
      if (keys) {
        const int64_t raw[] = {1001001, 1001002, 1001003, 1001002};
        const auto   *key = static_cast<const SColumnInfoData *>(taosArrayGet(block.pDataBlock, keySlot));
        ASSERT_FALSE(colDataIsNull_s(key, row));
        EXPECT_EQ(raw[row], *reinterpret_cast<const int64_t *>(colDataGetData(key, row)));
      }
    }
  }
  blockDataFreeRes(&block);
  taosArrayDestroy(slices);
  tSimpleHashCleanup(pull.walDataNewReq.ranges);
}

INSTANTIATE_TEST_SUITE_P(ReaderWidths, VnodeLocalWalLayoutTest, ::testing::Bool());

TEST_F(VnodeStreamTimeAlignWalTest, ArchiveBudgetStopsBeforeLaterInput) {
  task_.task.flags = STREAM_FLAG_TRIGGER_READER;
  std::vector<char> body(4 * 1024 * 1024, 0);
  reinterpret_cast<SSubmitReq2Msg *>(body.data())->version = htobe64(SUBMIT_REQ_MSG_VERSION_ARCHIVE);
  appendSubmitBody(0, body);
  appendSubmitBody(1, body);
  append(2, 101);
  ingestUs_ = taosGetTimestampUs();
  stub_.set(taosClockGetTime, ingestTime);
  expectArchivePage(0, 1, true);
  expectArchivePage(1, 2, true);

  // The extension can combine both archive records, but cannot consume the first live input.
  task_.task.flags |= STREAM_FLAG_EXTEND_ARCHIVE_BUDGET;
  expectArchivePage(0, 1, true, 2);
  requestMeta(2, INT64_MAX, 0, 3, {2});
}

TEST_F(VnodeStreamTimeAlignWalTest, ArchiveReadAheadRequiresNoPeriodicVtableCheck) {
  task_.task.flags |= STREAM_FLAG_EXTEND_ARCHIVE_BUDGET;
  std::vector<char> body(4 * 1024 * 1024, 0);
  reinterpret_cast<SSubmitReq2Msg *>(body.data())->version = htobe64(SUBMIT_REQ_MSG_VERSION_ARCHIVE);
  for (int64_t ver = 0; ver < 3; ++ver) appendSubmitBody(ver, body);
  ingestUs_ = taosGetTimestampUs();
  stub_.set(taosClockGetTime, ingestTime);

  SStreamVTableInfoCache cache{};
  ASSERT_EQ(0, streamVTableInfoCacheInit(&cache));
  reader_.vtbCache = &cache;
  expectArchivePage(0, 1, true, 3);
  // The check is throttled now, but may become due before the next logical page.
  cache.valid = true;
  cache.lastCheckMs = taosGetTimestampMs();
  expectArchivePage(0, 1, true);
  cache.lastCheckMs = 0;
  expectArchivePage(1, 2, true);
  EXPECT_GT(cache.lastCheckMs, 0);
  reader_.vtbCache = nullptr;
  streamVTableInfoCacheDestroy(&cache);
}

TEST_F(VnodeStreamTimeAlignWalTest, ArchiveProbePropagatesRetainedReadErrors) {
  task_.task.flags |= STREAM_FLAG_EXTEND_ARCHIVE_BUDGET;
  std::vector<char> body(4 * 1024 * 1024, 0);
  reinterpret_cast<SSubmitReq2Msg *>(body.data())->version = htobe64(SUBMIT_REQ_MSG_VERSION_ARCHIVE);
  appendSubmitBody(0, body);
  appendSubmitBody(1, body);
  ingestUs_ = taosGetTimestampUs();
  stub_.set(taosClockGetTime, ingestTime);
  stub_.set(walNextStreamMsg, checkReadBeforeEnd);
  for (auto type : {STRIGGER_PULL_WAL_META_NEW, STRIGGER_PULL_WAL_META_DATA_NEW}) {
    SSTriggerPullRequestUnion page{};
    page.base.type = type;
    page.base.sessionId = STREAM_TRIGGER_REALTIME_SESSIONID;
    if (type == STRIGGER_PULL_WAL_META_NEW) page.walMetaNewReq.ctime = INT64_MAX;
    EXPECT_EQ(TSDB_CODE_WAL_FILE_CORRUPTED, request(page));
  }
}

TEST_F(VnodeStreamTimeAlignWalTest, ArchiveProbeReturnsCompletedMetaPageWhenNextSegmentIsRetired) {
  expectRetiredArchiveProbe(STRIGGER_PULL_WAL_META_NEW);
}

TEST_F(VnodeStreamTimeAlignWalTest, ArchiveProbeReturnsCompletedCombinedPageWhenNextSegmentIsRetired) {
  expectRetiredArchiveProbe(STRIGGER_PULL_WAL_META_DATA_NEW);
}

TEST_F(VnodeStreamTimeAlignWalTest, ArchiveBudgetYieldsAtFourMiBOnFastReadsAndMixedPages) {
  task_.task.flags |= STREAM_FLAG_EXTEND_ARCHIVE_BUDGET;
  std::vector<char> body(2 * 1024 * 1024, 0);
  reinterpret_cast<SSubmitReq2Msg *>(body.data())->version = htobe64(SUBMIT_REQ_MSG_VERSION_ARCHIVE);
  appendSubmitBody(0, body);
  appendSubmitBody(1, body);
  append(2, 101);
  ingestUs_ = taosGetTimestampUs();
  stub_.set(taosClockGetTime, ingestTime);
  expectArchivePage(0, 2, true);
  requestMeta(2, INT64_MAX, 0, 3, {2});

  // The combined reader revisits the same versions to materialize live rows on a mixed page.
  appendSubmitBody(3, body);
  appendSubmitBody(4, body);
  SSTriggerPullRequestUnion mixed{};
  mixed.base.type = STRIGGER_PULL_WAL_META_DATA_NEW;
  mixed.walMetaDataNewReq.lastVer = 2;
  ASSERT_EQ(0, request(mixed));
  ASSERT_EQ(0, gPullResponseCode);
  SSDataBlock        meta{}, data{};
  SSTriggerWalNewRsp rsp{};
  rsp.metaBlock = &meta;
  rsp.dataBlock = &data;
  SArray *slices = taosArrayInit(1, 3 * sizeof(int64_t));
  ASSERT_NE(nullptr, slices);
  EXPECT_EQ(0, tDeserializeSStreamWalDataResponse(response_.data(), response_.size(), &rsp, slices));
  EXPECT_EQ(5, rsp.ver);
  EXPECT_TRUE(rsp.walScanIncomplete);
  EXPECT_EQ(1, meta.info.rows);
  EXPECT_EQ(1, data.info.rows);
  blockDataFreeRes(&meta);
  blockDataFreeRes(&data);
  taosArrayDestroy(slices);
  taosArrayDestroy(rsp.groupInfos);
}

TEST_F(VnodeStreamTimeAlignWalTest, StrictReplayDoesNotRereadRetiredArchivePrefix) {
  vnode_.pWal->cfg.segSize = 1;
  std::vector<char> body(64 * 1024, 0);
  reinterpret_cast<SSubmitReq2Msg *>(body.data())->version = htobe64(SUBMIT_REQ_MSG_VERSION_ARCHIVE);
  appendSubmitBody(0, body);
  appendSubmitBody(1, body);
  append(2, 101);
  recycleAt_ = 4;  // Retire versions 0 and 1 on the first read of the data pass.
  stub_.set(walFetchHead, fetchWithRetention);
  SSTriggerPullRequestUnion page{};
  page.base.type = STRIGGER_PULL_WAL_META_DATA_NEW;
  page.walMetaDataNewReq.requireAllVersions = true;
  ASSERT_EQ(0, request(page));
  ASSERT_EQ(0, gPullResponseCode);
  ASSERT_EQ(4, headCalls_);
  ASSERT_EQ(2, walGetFirstVer(vnode_.pWal));
  SSDataBlock        meta{}, data{};
  SSTriggerWalNewRsp rsp{};
  rsp.metaBlock = &meta;
  rsp.dataBlock = &data;
  SArray *slices = taosArrayInit(1, 3 * sizeof(int64_t));
  ASSERT_NE(nullptr, slices);
  EXPECT_EQ(0, tDeserializeSStreamWalDataResponse(response_.data(), response_.size(), &rsp, slices));
  EXPECT_EQ(3, rsp.ver);
  EXPECT_EQ(1, meta.info.rows);
  EXPECT_EQ(1, data.info.rows);
  EXPECT_EQ(1, taosArrayGetSize(slices));
  blockDataFreeRes(&meta);
  blockDataFreeRes(&data);
  taosArrayDestroy(slices);
  taosArrayDestroy(rsp.groupInfos);
}

TEST_F(VnodeStreamTimeAlignWalTest, StrictReplayStillFailsWhenLiveInputIsRetired) {
  vnode_.pWal->cfg.segSize = 1;
  std::vector<char> body(64 * 1024, 0);
  reinterpret_cast<SSubmitReq2Msg *>(body.data())->version = htobe64(SUBMIT_REQ_MSG_VERSION_ARCHIVE);
  appendSubmitBody(0, body);
  append(1, 101);
  append(2, 101);
  recycleAt_ = 4;
  stub_.set(walFetchHead, fetchWithRetention);
  SSTriggerPullRequestUnion page{};
  page.base.type = STRIGGER_PULL_WAL_META_DATA_NEW;
  page.walMetaDataNewReq.requireAllVersions = true;
  EXPECT_EQ(TSDB_CODE_WAL_LOG_NOT_EXIST, request(page));
  EXPECT_EQ(TSDB_CODE_WAL_LOG_NOT_EXIST, gPullResponseCode);
  EXPECT_EQ(2, walGetFirstVer(vnode_.pWal));
}

TEST_F(VnodeStreamTimeAlignWalTest, ArchiveBudgetResetsPerPollAndConsumesCrossingRecord) {
  std::vector<char> body(3 * 1024 * 1024, 0);
  reinterpret_cast<SSubmitReq2Msg *>(body.data())->version = htobe64(SUBMIT_REQ_MSG_VERSION_ARCHIVE);
  for (int64_t ver = 0; ver < 5; ++ver) appendSubmitBody(ver, body);
  expectArchivePage(0, 2, true);
  expectArchivePage(2, 4, true);
  expectArchivePage(4, 5, false);
}

TEST_F(VnodeStreamTimeAlignWalTest, ArchiveBudgetExtendsUntilTimeOrByteLimitAndResetsPerPoll) {
  task_.task.flags |= STREAM_FLAG_EXTEND_ARCHIVE_BUDGET;
  vnode_.pWal->cfg.segSize = 96 * 1024 * 1024;
  std::vector<char> body(4 * 1024 * 1024, 0);
  reinterpret_cast<SSubmitReq2Msg *>(body.data())->version = htobe64(SUBMIT_REQ_MSG_VERSION_ARCHIVE);
  for (int64_t ver = 0; ver < 18; ++ver) appendSubmitBody(ver, body);

  ingestUs_ = taosGetTimestampUs();
  stub_.set(taosClockGetTime, ingestTime);
  stub_.set(walNextStreamMsg, readWithOneMsElapsed);
  expectArchivePage(0, 1, true, 2);  // 8 MiB in 2 ms
  expectArchivePage(2, 3, true, 2);
  stub_.reset(walNextStreamMsg);
  expectArchivePage(0, 1, true, 16);  // 64 MiB even if the clock never advances
  expectArchivePage(16, 17, true, 2);
  expectArchivePage(18, 18, false);
}

TEST_F(VnodeStreamTimeAlignWalTest, ArchiveReadAheadPreservesPartialPageBeforeLiveInput) {
  task_.task.flags |= STREAM_FLAG_EXTEND_ARCHIVE_BUDGET;
  std::vector<char> body(3 * 1024 * 1024, 0);
  reinterpret_cast<SSubmitReq2Msg *>(body.data())->version = htobe64(SUBMIT_REQ_MSG_VERSION_ARCHIVE);
  for (int64_t ver = 0; ver < 3; ++ver) appendSubmitBody(ver, body);
  append(3, 101);
  ingestUs_ = taosGetTimestampUs();
  stub_.set(taosClockGetTime, ingestTime);
  // The first two records finish one page. The third belongs to the page containing the live row.
  expectArchivePage(0, 2, true);
  requestMeta(2, INT64_MAX, 0, 4, {3});
}

TEST_F(VnodeStreamTimeAlignWalTest, FullyReadArchiveBodiesKeepFourMiBBudget) {
  task_.task.flags |= STREAM_FLAG_EXTEND_ARCHIVE_BUDGET;
  vnode_.pWal->cfg.segSize = 8 * 1024 * 1024;
  std::vector<char> body(32 * 1024, 0);
  reinterpret_cast<SSubmitReq2Msg *>(body.data())->version = htobe64(SUBMIT_REQ_MSG_VERSION_ARCHIVE);
  for (int64_t ver = 0; ver < 129; ++ver) appendSubmitBody(ver, body);
  ingestUs_ = taosGetTimestampUs();
  stub_.set(taosClockGetTime, ingestTime);
  expectArchivePage(0, 128, true);
  expectArchivePage(128, 129, false);
}

TEST_F(VnodeStreamTimeAlignWalTest, ArchiveReadAheadKeepsBoundedRequestsOnOriginalPages) {
  task_.task.flags |= STREAM_FLAG_EXTEND_ARCHIVE_BUDGET;
  std::vector<char> body(4 * 1024 * 1024, 0);
  reinterpret_cast<SSubmitReq2Msg *>(body.data())->version = htobe64(SUBMIT_REQ_MSG_VERSION_ARCHIVE);
  ingestUs_ = taosGetTimestampUs();
  stub_.set(taosClockGetTime, ingestTime);
  appendSubmitBody(0, body);
  const int64_t cutoffNs = ingestUs_ * 1000;
  ++ingestUs_;
  appendSubmitBody(1, body);
  SSTriggerPullRequestUnion cutoff{};
  cutoff.base.type = STRIGGER_PULL_WAL_META_NEW;
  cutoff.base.sessionId = STREAM_TRIGGER_REALTIME_SESSIONID;
  cutoff.walMetaNewReq.ctime = cutoffNs;
  ASSERT_EQ(0, request(cutoff));
  ASSERT_EQ(TSDB_CODE_STREAM_NO_DATA, gPullResponseCode);
  ASSERT_EQ(3 * sizeof(int64_t), response_.size());
  int64_t cursor = 0;
  memcpy(&cursor, response_.data(), sizeof(cursor));
  EXPECT_EQ(1, cursor);
  requestMeta(1, cutoffNs, TSDB_CODE_STREAM_NO_DATA, 1, {});

  stub_.set(walNextStreamMsg, checkReadBeforeEnd);
  SSTriggerPullRequestUnion page{};
  page.base.type = STRIGGER_PULL_WAL_META_DATA_NEW;
  page.base.sessionId = STREAM_TRIGGER_REALTIME_SESSIONID;
  page.walMetaDataNewReq.endVer = 1;
  ASSERT_EQ(0, request(page));
  ASSERT_EQ(TSDB_CODE_STREAM_NO_DATA, gPullResponseCode);
  ASSERT_EQ(3 * sizeof(int64_t), response_.size());
  int64_t next = 0;
  memcpy(&next, response_.data(), sizeof(next));
  EXPECT_EQ(1, next);
}

TEST_F(VnodeStreamWalRecoveryTest, ArchiveProbeSkipsTxnPayloadAndPreservesOrdinarySubmit) {
  vnode_.pWal->cfg.segSize = 16 * 1024 * 1024;
  std::vector<char> body(5 * 1024 * 1024, 'x');
  auto *submit = reinterpret_cast<SSubmitReq2Msg *>(body.data());
  submit->version = htobe64(SUBMIT_REQ_MSG_VERSION_ARCHIVE);
  SWalSyncInfo sync = {};
  ASSERT_EQ(0, walAppendLog(vnode_.pWal, 0, TDMT_VND_SUBMIT, sync, body.data(), body.size(), 42, nullptr));
  submit->version = htobe64(1);
  appendSubmitBody(1, body);
  std::unique_ptr<SWalReader, decltype(&walCloseReader)> reader(walOpenReader(vnode_.pWal, 0), walCloseReader);
  ASSERT_NE(nullptr, reader.get());
  ASSERT_EQ(0, walReaderSeekVer(reader.get(), 0));
  bool archive = false;
  ASSERT_EQ(0, walNextStreamMsg(reader.get(), false, &archive));
  EXPECT_TRUE(archive);
  EXPECT_EQ(1, reader->curVersion);
  EXPECT_LT(reader->capacity, static_cast<int64_t>(body.size()));
  ASSERT_EQ(0, walNextStreamMsg(reader.get(), true, &archive));
  ASSERT_FALSE(archive);
  EXPECT_EQ(1, reader->curVersion);
  EXPECT_LT(reader->capacity, static_cast<int64_t>(body.size()));
  ASSERT_EQ(0, walFetchBody(reader.get()));
  EXPECT_EQ(2, reader->curVersion);
  EXPECT_EQ(0, memcmp(walContBody(&reader->pHead->head), body.data(), body.size()));
  ASSERT_EQ(0, walReaderSeekVer(reader.get(), 1));
  ASSERT_EQ(0, walNextStreamMsg(reader.get(), false, &archive));
  ASSERT_FALSE(archive);
  EXPECT_EQ(2, reader->curVersion);
  EXPECT_EQ(0, memcmp(walContBody(&reader->pHead->head), body.data(), body.size()));
  // Other WAL consumers still get the original archive payload.
  ASSERT_EQ(0, walReaderSeekVer(reader.get(), 0));
  ASSERT_EQ(0, walNextValidMsg(reader.get(), false));
  EXPECT_EQ(42, walContTxnId(&reader->pHead->head));
  EXPECT_TRUE(walIsArchiveSubmit(&reader->pHead->head));
  EXPECT_EQ('x', walContBody(&reader->pHead->head)[body.size() - 1]);
}

TEST_F(VnodeStreamWalRecoveryTest, TruncatedArchiveDoesNotAdvanceCursor) {
  std::vector<char> body(1024 * 1024, 0);
  reinterpret_cast<SSubmitReq2Msg *>(body.data())->version = htobe64(SUBMIT_REQ_MSG_VERSION_ARCHIVE);
  appendSubmitBody(0, body);
  ASSERT_EQ(0, taosFtruncateFile(vnode_.pWal->pLogFile, sizeof(SWalCkHead) + body.size() - 1));
  std::unique_ptr<SWalReader, decltype(&walCloseReader)> reader(walOpenReader(vnode_.pWal, 0), walCloseReader);
  ASSERT_NE(nullptr, reader.get());
  ASSERT_EQ(0, walReaderSeekVer(reader.get(), 0));
  bool archive = false;
  EXPECT_EQ(TSDB_CODE_WAL_FILE_CORRUPTED, walNextStreamMsg(reader.get(), false, &archive));
  EXPECT_FALSE(archive);
  EXPECT_EQ(0, reader->curVersion);
}

TEST_F(VnodeStreamTimeAlignWalTest, BoundedBodyNeverReadsTheNextRecord) {
  append(0, 101);
  append(1, 101);
  stub_.set(walNextStreamMsg, checkReadBeforeEnd);
  SSTriggerPullRequestUnion page{};
  page.base.type = STRIGGER_PULL_WAL_META_DATA_NEW;
  page.walMetaDataNewReq.lastVer = 0;
  page.walMetaDataNewReq.endVer = 1;
  ASSERT_EQ(0, request(page));
  EXPECT_EQ(0, gPullResponseCode);
}

TEST_F(VnodeStreamTimeAlignWalTest, BoundedBodyStopsAtEndWhenRetentionPassesIt) {
  vnode_.pWal->cfg.segSize = 1;
  for (int64_t ver = 0; ver < 4; ++ver) append(ver);
  recycleBefore(3);
  SSTriggerPullRequestUnion page{};
  page.base.type = STRIGGER_PULL_WAL_META_DATA_NEW;
  page.walMetaDataNewReq.lastVer = 0;
  page.walMetaDataNewReq.endVer = 2;
  ASSERT_EQ(0, request(page));
  EXPECT_EQ(TSDB_CODE_STREAM_NO_DATA, gPullResponseCode);
  ASSERT_GE(response_.size(), sizeof(int64_t));
  int64_t next = 0;
  memcpy(&next, response_.data(), sizeof(next));
  EXPECT_EQ(2, next);
  page.walMetaDataNewReq.lastVer = 3;
  page.walMetaDataNewReq.endVer = 4;
  headError_ = TSDB_CODE_WAL_LOG_NOT_EXIST;
  stub_.set(walFetchHead, failedHead);
  EXPECT_EQ(headError_, request(page));
}

TEST_F(VnodeStreamTimeAlignWalTest, RangeReportsPossibleChangeWhenItsWalWasReclaimed) {
  vnode_.pWal->cfg.segSize = 1;
  for (int64_t ver = 0; ver < 4; ++ver) append(ver);
  vnode_.state.applied = 3;
  SSTriggerPullRequestUnion bound{};
  bound.base.type = STRIGGER_PULL_TIME_ALIGN_BOUND;
  bound.timeAlignRoundReq.roundId = 12;
  bound.timeAlignRoundReq.window = {INT64_MIN, INT64_MAX};
  ASSERT_EQ(0, request(bound));
  SSTriggerPullRequestUnion probe{};
  probe.base.type = STRIGGER_PULL_TIME_ALIGN_WAL_RANGE;
  probe.walRangeReq.roundId = 12;
  probe.walRangeReq.firstVer = 4;
  int64_t uid = 101;
  SArray  uids{};
  uids.size = uids.capacity = 1;
  uids.elemSize = sizeof(uid);
  uids.pData = &uid;
  probe.walRangeReq.uids = &uids;
  ASSERT_EQ(0, request(probe));
  ASSERT_EQ(0, walBeginSnapshot(vnode_.pWal, 2, 0));
  ASSERT_EQ(0, walEndSnapshot(vnode_.pWal, false));
  ASSERT_EQ(3, walGetFirstVer(vnode_.pWal));
  probe.walRangeReq.firstVer = 1;
  ASSERT_EQ(0, request(probe));
  SSTriggerTimeAlignWalRangeRsp reply{};
  ASSERT_EQ(0, tDeserializeSTriggerTimeAlignWalRangeRsp(response_.data(), response_.size(), &reply));
  EXPECT_TRUE(reply.changed);
  EXPECT_EQ(3, reply.nextVer);
  bound.base.type = STRIGGER_PULL_TIME_ALIGN_RELEASE;
  ASSERT_EQ(0, request(bound));
}

TEST_F(VnodeStreamWalRecoveryTest, MetaExpiredCursorReadsFirstRetainedVersionImmediately) {
  append(0);
  append(1);
  append(2);
  recycleBefore(2);
  requestMeta(0, INT64_MAX, 0, 3, {2});
}

TEST_F(VnodeStreamWalRecoveryTest, MetaCutoffKeepsFirstLaterRecordForNextRequest) {
  appendAt(0, 1000001);
  appendAt(1, 1000002);
  appendAt(2, 1000003);
  requestMeta(0, 1000002000LL, 0, 2, {0, 1});
  requestMeta(2, 1000003000LL, 0, 3, {2});
  requestMeta(3, INT64_MAX, TSDB_CODE_STREAM_NO_DATA, 3, {});
}

TEST_F(VnodeStreamWalRecoveryTest, RestartReplayLookupStartsAtFirstIngestTimeBoundary) {
  for (int64_t ver = 0; ver < 10; ++ver) {
    appendAt(ver, 1000000 + ver * 1000);
  }
  minBodyVer_ = 7;
  stub_.set(walNextStreamMsg, failBodyBeforeReplayStart);
  requestMeta(0, INT64_MAX, 0, 10, {7, 8, 9}, -1, true, 1000000 + 7 * 1000, 10, true, 7);
  stub_.reset(walNextStreamMsg);
  minBodyVer_ = -1;
}

TEST_F(VnodeStreamWalRecoveryTest, RestartReplayLookupBeforeFirstRecordStartsAtStartVer) {
  for (int64_t ver = 0; ver < 4; ++ver) {
    appendAt(ver, 1000000 + ver * 1000);
  }
  requestMeta(0, INT64_MAX, 0, 4, {0, 1, 2, 3}, -1, true, 999999, 4, true, 0);
}

TEST_F(VnodeStreamWalRecoveryTest, RestartReplayLookupSameStartKeepsBaselineScan) {
  for (int64_t ver = 0; ver < 10; ++ver) {
    appendAt(ver, 1000000 + ver * 1000);
  }
  requestMeta(0, INT64_MAX, 0, 10, {0, 1, 2, 3, 4, 5, 6, 7, 8, 9}, -1, true, 1000000, 5, true, 0);
  requestRestartMetaData(0, 5, 1000000, 10, 0, {0, 1, 2, 3, 4, 5, 6, 7, 8, 9});
}

TEST_F(VnodeStreamWalRecoveryTest, RestartReplayLookupSameStartRunsHistoryValidation) {
  for (int64_t ver = 0; ver < 10; ++ver) {
    appendAt(ver, 1000000 + ver * 1000);
  }
  requestMeta(0, INT64_MAX, TSDB_CODE_INVALID_MSG, 0, {}, -1, true, 1000000, 5, true, 0, true, false, -1,
              1);
  requestMeta(0, INT64_MAX, 0, 5, {2, 3, 4}, -1, true, 1000000 + 2 * 1000, 5, true, 2, true, true, -1, 1);
}

TEST_F(VnodeStreamWalRecoveryTest, RestartReplayLookupPastCheckpointReturnsEmptyAtSavedVer) {
  for (int64_t ver = 0; ver < 5; ++ver) {
    appendAt(ver, 1000000 + ver * 1000);
  }
  requestMeta(0, INT64_MAX, TSDB_CODE_STREAM_NO_DATA, 5, {}, -1, true, 1000001 + 5 * 1000, 5, true, 5);
}

TEST_F(VnodeStreamWalRecoveryTest, RestartReplayEmptyPagesCarryResolvedStart) {
  for (int64_t ver = 0; ver < 5; ++ver) {
    appendEmptySubmitAt(ver, 1000000 + ver * 1000);
  }
  const int64_t cutoffUs = 1000000 + 2 * 1000;
  requestMeta(0, INT64_MAX, TSDB_CODE_STREAM_NO_DATA, 5, {}, -1, true, cutoffUs, 5, true, 2);
  requestRestartMetaData(0, 5, cutoffUs, 5, 2, {}, TSDB_CODE_STREAM_NO_DATA);
}

TEST_F(VnodeStreamWalRecoveryTest, RestartReplayEndCapsRecoveryWithoutLookup) {
  for (int64_t ver = 0; ver < 6; ++ver) {
    appendAt(ver, 1000000 + ver * 1000);
  }
  requestMeta(0, INT64_MAX, 0, 4, {0, 1, 2, 3}, -1, false, 0, 4, false, 0, false, true);
}

TEST_F(VnodeStreamWalRecoveryTest, RestartReplayMetaDataUsesCutoffAndCapsAtSaved) {
  for (int64_t ver = 0; ver < 10; ++ver) {
    appendAt(ver, 1000000 + ver * 1000);
  }
  requestRestartMetaData(0, 10, 1000000 + 7 * 1000, 10, 7, {7, 8, 9});
}

TEST_F(VnodeStreamWalRecoveryTest, RestartReplayLookupStrictAllowsRetiredPrefixBeforeResolvedStart) {
  for (int64_t ver = 0; ver < 10; ++ver) {
    appendAt(ver, 1000000 + ver * 1000);
  }
  recycleBefore(5);
  const int64_t cutoffUs = 1000000 + 7 * 1000;
  requestMeta(0, INT64_MAX, 0, 10, {7, 8, 9}, -1, true, cutoffUs, 10, true, 7, true);
  requestRestartMetaData(0, 10, cutoffUs, 10, 7, {7, 8, 9}, TSDB_CODE_SUCCESS, true);
}

TEST_F(VnodeStreamWalRecoveryTest, RestartReplayLookupStrictAcceptsExpiredHistoryBeforeSaved) {
  for (int64_t ver = 0; ver < 10; ++ver) {
    appendAt(ver, 1000000 + ver * 1000);
  }
  recycleBefore(5);
  const int64_t cutoffUs = 1000000 + 10 * 1000;
  requestMeta(0, INT64_MAX, TSDB_CODE_STREAM_NO_DATA, 10, {}, -1, true, cutoffUs, 10, true, 10, true);
  requestRestartMetaData(0, 10, cutoffUs, 10, 10, {}, TSDB_CODE_STREAM_NO_DATA, true);
}

TEST_F(VnodeStreamWalRecoveryTest, RestartReplayLookupStrictRejectsUnprovenRecycledPrefix) {
  for (int64_t ver = 0; ver < 10; ++ver) {
    appendAt(ver, 1000000 + ver * 1000);
  }
  recycleBefore(5);
  const int64_t cutoffUs = 1000000 + 5 * 1000;
  requestMeta(0, INT64_MAX, TSDB_CODE_WAL_LOG_NOT_EXIST, 0, {}, -1, true, cutoffUs, 10, false, 0, true);
  requestRestartMetaData(0, 10, cutoffUs, 0, 0, {}, TSDB_CODE_WAL_LOG_NOT_EXIST, true);
}

TEST_F(VnodeStreamWalRecoveryTest, RestartReplayLookupStrictUsesSavedBoundaryHeaderMeta) {
  const int64_t ingestUs = 1000000 + 10 * 1000;
  for (int64_t ver = 0; ver <= 10; ++ver) {
    appendAt(ver, 1000000 + ver * 1000);
  }
  recycleBefore(10);
  const int64_t cutoffUs = ingestUs + 1;
  requestMeta(0, INT64_MAX, TSDB_CODE_STREAM_NO_DATA, 10, {}, -1, true, cutoffUs, 10, true, 10, true, true,
              ingestUs);
}

TEST_F(VnodeStreamWalRecoveryTest, RestartReplayLookupStrictUsesSavedBoundaryHeaderMetaData) {
  const int64_t ingestUs = 1000000 + 10 * 1000;
  for (int64_t ver = 0; ver <= 10; ++ver) {
    appendAt(ver, 1000000 + ver * 1000);
  }
  recycleBefore(10);
  const int64_t cutoffUs = ingestUs + 1;
  requestRestartMetaData(0, 10, cutoffUs, 10, 10, {}, TSDB_CODE_STREAM_NO_DATA, true, true, ingestUs);
}

TEST_F(VnodeStreamWalRecoveryTest, RestartReplayLookupStrictRejectsUnexpiredSavedHeaderMeta) {
  const int64_t ingestUs = 1000000 + 10 * 1000;
  for (int64_t ver = 0; ver <= 10; ++ver) {
    appendAt(ver, 1000000 + ver * 1000);
  }
  recycleBefore(10);
  requestMeta(0, INT64_MAX, TSDB_CODE_WAL_LOG_NOT_EXIST, 0, {}, -1, true, ingestUs, 10, false, 0, true);
}

TEST_F(VnodeStreamWalRecoveryTest, RestartReplayLookupStrictRejectsUnexpiredSavedHeaderMetaData) {
  const int64_t ingestUs = 1000000 + 10 * 1000;
  for (int64_t ver = 0; ver <= 10; ++ver) {
    appendAt(ver, 1000000 + ver * 1000);
  }
  recycleBefore(10);
  requestRestartMetaData(0, 10, ingestUs, 0, 0, {}, TSDB_CODE_WAL_LOG_NOT_EXIST, true);
}

TEST_F(VnodeStreamWalRecoveryTest, RestartReplayLookupStrictRejectsGapPastSaved) {
  for (int64_t ver = 0; ver < 15; ++ver) {
    appendAt(ver, 1000000 + ver * 1000);
  }
  recycleBefore(11);
  const int64_t cutoffUs = 1000000 + 20 * 1000;
  requestMeta(0, INT64_MAX, TSDB_CODE_WAL_LOG_NOT_EXIST, 10, {}, -1, true, cutoffUs, 10, true, 10, true);
  requestRestartMetaData(0, 10, cutoffUs, 10, 10, {}, TSDB_CODE_WAL_LOG_NOT_EXIST, true);
}

TEST_F(VnodeStreamWalRecoveryTest, RestartReplayEmptyHistoryReportsAppliedBacklogTimestamp) {
  for (int64_t ver = 0; ver < 5; ++ver) {
    appendAt(ver, 1000000 + ver * 1000);
  }
  for (int64_t ver = 5; ver < 10; ++ver) {
    appendAt(ver, 2000000 + ver * 1000);
  }
  const int64_t cutoffUs = 1500000;
  const int64_t backlogVerTime = 2000000 + 5 * 1000;
  requestMeta(0, INT64_MAX, TSDB_CODE_STREAM_NO_DATA, 5, {}, -1, true, cutoffUs, 5, true, 5, false, true,
              backlogVerTime);
  requestRestartMetaData(0, 5, cutoffUs, 5, 5, {}, TSDB_CODE_STREAM_NO_DATA, false, true, backlogVerTime);
}

TEST_F(VnodeStreamWalRecoveryTest, RestartReplayLookupConvergesToRecycledShrunkUpperBound) {
  for (int64_t ver = 0; ver < 10; ++ver) {
    appendAt(ver, 1000000 + ver * 1000);
  }
  const int64_t cutoffUs = 1000000 + 5 * 1000;
  recycleAt_ = 1;
  recycleToVer_ = 5;
  stub_.set(walFetchHead, fetchAndRecycleAfter);
  requestMeta(0, INT64_MAX, 0, 10, {5, 6, 7, 8, 9}, -1, true, cutoffUs, 10, true, 5);
  stub_.reset(walFetchHead);
}

TEST_F(VnodeStreamWalRecoveryTest, RestartReplayLookupStrictRejectsRecycledResolvedCandidateMeta) {
  for (int64_t ver = 0; ver < 10; ++ver) {
    appendAt(ver, 1000000 + ver * 1000);
  }
  const int64_t cutoffUs = 1000000 + 5 * 1000;
  recycleAt_ = 1;
  recycleToVer_ = 8;
  stub_.set(walFetchHead, fetchAndRecycleAfter);
  requestMeta(0, INT64_MAX, TSDB_CODE_WAL_LOG_NOT_EXIST, 0, {}, -1, true, cutoffUs, 10, false, 0, true);
  stub_.reset(walFetchHead);
}

TEST_F(VnodeStreamWalRecoveryTest, RestartReplayLookupStrictRejectsRecycledResolvedCandidateMetaData) {
  for (int64_t ver = 0; ver < 10; ++ver) {
    appendAt(ver, 1000000 + ver * 1000);
  }
  const int64_t cutoffUs = 1000000 + 5 * 1000;
  recycleAt_ = 1;
  recycleToVer_ = 8;
  stub_.set(walFetchHead, fetchAndRecycleAfter);
  requestRestartMetaData(0, 10, cutoffUs, 0, 0, {}, TSDB_CODE_WAL_LOG_NOT_EXIST, true);
  stub_.reset(walFetchHead);
}

TEST_F(VnodeStreamWalRecoveryTest, RestartReplayLookupConvergesBeyondRecycledShrunkUpperBound) {
  for (int64_t ver = 0; ver < 10; ++ver) {
    appendAt(ver, 1000000 + ver * 1000);
  }
  const int64_t cutoffUs = 1000000 + 5 * 1000;
  recycleAt_ = 1;
  recycleToVer_ = 8;
  stub_.set(walFetchHead, fetchAndRecycleAfter);
  requestMeta(0, INT64_MAX, 0, 10, {8, 9}, -1, true, cutoffUs, 10, true, 8);
  stub_.reset(walFetchHead);
}

TEST_F(VnodeStreamWalRecoveryTest, RestartReplayLookupNonStrictConvergesAfterRetentionProbeError) {
  for (int64_t ver = 0; ver < 10; ++ver) {
    appendAt(ver, 1000000 + ver * 1000);
  }
  const int64_t cutoffUs = 1000000 + 5 * 1000;
  recycleAt_ = 2;
  recycleToVer_ = 8;
  stub_.set(walFetchHead, fetchWithRetention);
  requestMeta(0, INT64_MAX, 0, 10, {8, 9}, -1, true, cutoffUs, 10, true, 8);
  stub_.reset(walFetchHead);
}

TEST_F(VnodeStreamWalRecoveryTest, RestartReplayLookupReopensSegmentAfterStaleFileRetentionError) {
  vnode_.pWal->cfg.segSize = 16 * 1024 * 1024;
  for (int64_t ver = 0; ver < 3; ++ver) {
    appendAt(ver, 1000000 + ver * 1000);
  }
  ASSERT_EQ(0, walRollImpl(vnode_.pWal));
  for (int64_t ver = 3; ver < 10; ++ver) {
    appendAt(ver, 1000000 + ver * 1000);
  }

  const int64_t cutoffUs = 1000000 + 5 * 1000;
  recycleAt_ = 2;
  recycleToVer_ = 3;
  stub_.set(walFetchHead, fetchStaleSegmentAfterRetention);
  requestMeta(0, INT64_MAX, 0, 10, {5, 6, 7, 8, 9}, -1, true, cutoffUs, 10, true, 5);
  stub_.reset(walFetchHead);
}

TEST_F(VnodeStreamWalRecoveryTest, MetaKeepsRollupGroupsAcrossNestedAutoCreate) {
  reader_.isVtableStream = false;
  reader_.isRollupReader = true;
  reader_.tableType = TSDB_SUPER_TABLE;
  reader_.suid = 123;
  qStreamDestroyTableInfo(&reader_.tableList);
  ASSERT_EQ(0, initStreamTableListInfo(&reader_.tableList, UIDMAP_MULTI));
  ASSERT_EQ(0, qStreamSetTableList(&reader_.tableList, 101, 0));
  ASSERT_EQ(0, qStreamSetTableList(&reader_.tableList, 101, 42));
  ASSERT_EQ(0, qStreamSetTableList(&reader_.tableList, 102, 0));

  SSubmitReq2 submit{};
  submit.aSubmitTbData = taosArrayInit(2, sizeof(SSubmitTbData));
  addSubmitTable(submit, 0, 101, {2, 4}, CV_FLAG_VALUE, reader_.suid);
  addSubmitTable(submit, 0, 102, {8}, CV_FLAG_VALUE, reader_.suid);
  auto *table = static_cast<SSubmitTbData *>(taosArrayGet(submit.aSubmitTbData, 0));
  table->flags |= SUBMIT_REQ_AUTO_CREATE_TABLE;
  auto *child = static_cast<SVCreateTbReq *>(taosMemoryCalloc(1, sizeof(SVCreateTbReq)));
  ASSERT_NE(nullptr, child);
  table->pCreateTbReq = child;
  child->type = TSDB_CHILD_TABLE;
  child->uid = table->uid;
  child->name = taosStrdup("child");
  child->ctb.suid = reader_.suid;
  child->ctb.stbName = taosStrdup("stable");
  STagVal slot{};
  SArray empty{0, 1, sizeof(slot), &slot};
  STag *tag = nullptr;
  ASSERT_EQ(0, tTagNew(&empty, 1, false, &tag));
  child->ctb.pTag = reinterpret_cast<uint8_t *>(tag);
  appendSubmitRequest(0, submit);
  requestMeta(0, INT64_MAX, 0, 1, {0, 0});

  auto *block = static_cast<SSDataBlock *>(reader_.metaBlock);
  ASSERT_NE(nullptr, block);
  ASSERT_EQ(2, block->info.rows);
  auto *groups = static_cast<SColumnInfoData *>(taosArrayGet(block->pDataBlock, STREAM_WAL_META_GID_COL));
  auto *ends = static_cast<SColumnInfoData *>(taosArrayGet(block->pDataBlock, STREAM_WAL_META_EKEY_COL));
  auto *counts = static_cast<SColumnInfoData *>(taosArrayGet(block->pDataBlock, STREAM_WAL_META_ROLLUP_TBCOUNT_COL));
  ASSERT_NE(nullptr, counts);
  int parent = *reinterpret_cast<int64_t *>(colDataGetData(groups, 0)) == 0 ? 0 : 1;
  EXPECT_EQ(0, *reinterpret_cast<int64_t *>(colDataGetData(groups, parent)));
  EXPECT_EQ(42, *reinterpret_cast<int64_t *>(colDataGetData(groups, 1 - parent)));
  EXPECT_EQ(1008, *reinterpret_cast<int64_t *>(colDataGetData(ends, parent)));
  EXPECT_EQ(1004, *reinterpret_cast<int64_t *>(colDataGetData(ends, 1 - parent)));
  EXPECT_EQ(2, *reinterpret_cast<int32_t *>(colDataGetData(counts, parent)));
  EXPECT_EQ(1, *reinterpret_cast<int32_t *>(colDataGetData(counts, 1 - parent)));
}

TEST_F(VnodeStreamWalRecoveryTest, MetaRejectsTableFrameBeyondSubmitBoundary) {
  std::vector<char> body(sizeof(SSubmitReq2Msg) + 32);
  SEncoder encoder{};
  tEncoderInit(&encoder, reinterpret_cast<uint8_t *>(body.data()) + sizeof(SSubmitReq2Msg), 32);
  ASSERT_EQ(0, tStartEncode(&encoder));
  ASSERT_EQ(0, tEncodeU64v(&encoder, 1));
  ASSERT_EQ(0, tEncodeI32(&encoder, 8));  // Table bytes are outside the declared submit frame.
  tEndEncode(&encoder);
  tEncoderClear(&encoder);
  appendSubmitBody(0, body);
  requestMeta(0, INT64_MAX, TSDB_CODE_INVALID_MSG, 0, {});
  request(STRIGGER_PULL_WAL_DATA_NEW, {0}, TSDB_CODE_INVALID_MSG, {});
}

TEST_F(VnodeStreamWalRecoveryTest, RejectsRowExtendingPastItsTableFrame) {
  std::vector<char> body(sizeof(SSubmitReq2Msg) + 128);
  SEncoder encoder{};
  tEncoderInit(&encoder, reinterpret_cast<uint8_t *>(body.data()) + sizeof(SSubmitReq2Msg), 128);
  ASSERT_EQ(0, tStartEncode(&encoder));
  ASSERT_EQ(0, tEncodeU64v(&encoder, 1));
  ASSERT_EQ(0, tStartEncode(&encoder));
  ASSERT_EQ(0, tEncodeI32v(&encoder, 0));  // Row format.
  ASSERT_EQ(0, tEncodeI64(&encoder, 0));
  ASSERT_EQ(0, tEncodeI64(&encoder, 101));
  ASSERT_EQ(0, tEncodeI32v(&encoder, 1));
  ASSERT_EQ(0, tEncodeU64v(&encoder, 1));
  SRow row{};
  row.ts = 1000;
  row.len = sizeof(row) + 1;
  ASSERT_EQ(0, tEncodeFixed(&encoder, &row, sizeof(row)));
  tEndEncode(&encoder);
  tEndEncode(&encoder);
  tEncoderClear(&encoder);
  appendSubmitBody(0, body);
  requestMeta(0, INT64_MAX, TSDB_CODE_INVALID_MSG, 0, {});
  request(STRIGGER_PULL_WAL_DATA_NEW, {0}, TSDB_CODE_INVALID_MSG, {});
}

TEST_F(VnodeStreamWalRecoveryTest, MetaMergesRangesPerGroupAndResetsAtEachWalVersion) {
  append(0, 999);  // Filtered out by this Reader.
  SSubmitReq2 single{};
  single.aSubmitTbData = taosArrayInit(2, sizeof(SSubmitTbData));
  addSubmitTable(single, 1, 101, {10, 15});
  addSubmitTable(single, 1, 101, {2, 4});
  appendSubmitRequest(1, single);

  SSubmitReq2 multi{};
  multi.aSubmitTbData = taosArrayInit(4, sizeof(SSubmitTbData));
  addSubmitTable(multi, 2, 101, {20, 21});
  addSubmitTable(multi, 2, 101, {10, 11});
  addSubmitTable(multi, 2, 102, {5, 7});
  addSubmitTable(multi, 2, 101, {30});
  appendSubmitRequest(2, multi);
  appendRows(3, 102, {2001, 2002});

  // Reuse the same thread's hash after a single-group record. Neither old range may survive.
  SSubmitReq2 next{};
  next.aSubmitTbData = taosArrayInit(2, sizeof(SSubmitTbData));
  addSubmitTable(next, 4, 102, {40, 41});
  addSubmitTable(next, 4, 101, {50, 51});
  appendSubmitRequest(4, next);
  requestMeta(0, INT64_MAX, 0, 5, {1, 2, 2, 3, 4, 4});

  auto *block = static_cast<SSDataBlock *>(reader_.metaBlock);
  ASSERT_NE(nullptr, block);
  ASSERT_EQ(6, block->info.rows);
  auto value = [block](int32_t column, int32_t row) {
    auto *col = static_cast<SColumnInfoData *>(taosArrayGet(block->pDataBlock, column));
    return *reinterpret_cast<const int64_t *>(colDataGetData(col, row));
  };
  auto check = [&](int row, int64_t gid, int64_t first, int64_t last) {
    EXPECT_EQ(gid, value(STREAM_WAL_META_GID_COL, row));
    EXPECT_EQ(first, value(STREAM_WAL_META_SKEY_COL, row));
    EXPECT_EQ(last, value(STREAM_WAL_META_EKEY_COL, row));
  };
  check(0, 101, 1003, 1016);
  int firstGroup = value(STREAM_WAL_META_GID_COL, 1) == 101 ? 1 : 2;
  check(firstGroup, 101, 1012, 1032);
  check(3 - firstGroup, 102, 1007, 1009);
  check(3, 102, 2001, 2002);
  int nextGroup = value(STREAM_WAL_META_GID_COL, 4) == 101 ? 4 : 5;
  check(nextGroup, 101, 1054, 1055);
  check(9 - nextGroup, 102, 1044, 1045);
}

TEST_F(VnodeStreamWalRecoveryTest, MetaCutoffBeforeFirstRecordDoesNotAdvanceCursor) {
  appendAt(0, 1000001);
  requestMeta(0, 1000000999LL, TSDB_CODE_STREAM_NO_DATA, 0, {});
  requestMeta(0, 1000001000LL, 0, 1, {0});
}

TEST_F(VnodeStreamWalRecoveryTest, MetaRetentionDuringScanContinuesAtNewFirstVersion) {
  append(0);
  append(1);
  append(2);
  recycleAt_ = 2;
  headError_ = TSDB_CODE_WAL_LOG_NOT_EXIST;
  stub_.set(walFetchHead, fetchWithRetention);
  requestMeta(0, INT64_MAX, 0, 3, {0, 2});
}

TEST_F(VnodeStreamWalRecoveryTest, MetaRetainedReadErrorIsNotReportedAsNoData) {
  append(0);
  stub_.set(walFetchHead, failedHead);
  const int32_t errors[] = {TSDB_CODE_WAL_LOG_NOT_EXIST, TSDB_CODE_WAL_INVALID_VER,
                            static_cast<int32_t>(TAOS_SYSTEM_ERROR(ENOENT)), TSDB_CODE_WAL_FILE_CORRUPTED};
  for (int32_t error : errors) {
    headError_ = error;
    requestMeta(0, INT64_MAX, error, 0, {});
  }
}

TEST_F(VnodeStreamWalRecoveryTest, MetaCutoffDoesNotDependOnDatabasePrecision) {
  appendAt(0, 1000001);
  appendAt(1, 1000002);
  for (int8_t precision : {TSDB_TIME_PRECISION_MILLI, TSDB_TIME_PRECISION_MICRO, TSDB_TIME_PRECISION_NANO}) {
    vnode_.config.tsdbCfg.precision = precision;
    requestMeta(0, 1000001000LL, 0, 1, {0});
  }
}

TEST_F(VnodeStreamWalRecoveryTest, MetaExpiredCursorDoesNotPreventLaterInput) {
  append(0);
  append(1);
  recycleBefore(2);
  requestMeta(0, INT64_MAX, TSDB_CODE_STREAM_NO_DATA, 2, {});
  append(2);
  requestMeta(2, INT64_MAX, 0, 3, {2});
}

TEST_F(VnodeStreamWalRecoveryTest, MetaEmptyWalReturnsUnchangedNextCursor) {
  requestMeta(0, INT64_MAX, TSDB_CODE_STREAM_NO_DATA, 0, {});
}

TEST_F(VnodeStreamWalRecoveryTest, MetaFutureCursorIsNotTreatedAsCaughtUp) {
  append(0);
  requestMeta(2, INT64_MAX, TSDB_CODE_WAL_LOG_NOT_EXIST, 2, {});
}

TEST_F(VnodeStreamWalRecoveryTest, MetaAppliedVersionAdvanceAfterCaughtUpDoesNotFailRequest) {
  append(0);
  append(1);
  vnode_.pWal->vers.appliedVer = 0;
  stub_.set(walNextStreamMsg, advanceAfterCaughtUp);
  requestMeta(0, INT64_MAX, 0, 1, {0});
  stub_.reset(walNextStreamMsg);
  walApplyVer(vnode_.pWal, 1);
  requestMeta(1, INT64_MAX, 0, 2, {1});
}

TEST_F(VnodeStreamWalRecoveryTest, MetaAppendAfterSeekingEndDoesNotFailRequest) {
  stub_.set(walReaderSeekVer, appendAfterSeekEnd);
  requestMeta(0, INT64_MAX, TSDB_CODE_STREAM_NO_DATA, 0, {});
  stub_.reset(walReaderSeekVer);
  if (walGetLastVer(vnode_.pWal) < 0) append(0);
  requestMeta(0, INT64_MAX, 0, 1, {0});
}

TEST_F(VnodeStreamWalRecoveryTest, RetainedVersionsRemainReadable) {
  append(0);
  append(1, 102);
  request(STRIGGER_PULL_WAL_DATA_NEW, {0, 1}, 0, {0, 1});
  request(STRIGGER_PULL_WAL_CALC_DATA_NEW, {1, 0}, 0, {0, 1});
}

TEST_F(VnodeStreamWalRecoveryTest, WalDataBlockEncodeFailureIsReportedNotSentAsLength) {
  append(0);
  stub_.set(blockEncode, failWalResponseBlockEncode);
  for (int32_t type : {static_cast<int32_t>(STRIGGER_PULL_WAL_DATA_NEW),
                       static_cast<int32_t>(STRIGGER_PULL_WAL_CALC_DATA_NEW)}) {
    SCOPED_TRACE(type);
    request(type, {0}, TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR, {});
    EXPECT_EQ(0, gPullResponseContLen);
    EXPECT_TRUE(response_.empty());
  }
}

TEST_F(VnodeStreamWalRecoveryTest, WalDataResponseCumulativeOverflowRemainsRetryable) {
  constexpr int32_t kTableCount = 40;
  std::vector<int64_t> rangeUids;
  SSubmitReq2 submit{};
  submit.aSubmitTbData = taosArrayInit(kTableCount, sizeof(SSubmitTbData));
  ASSERT_NE(nullptr, submit.aSubmitTbData);
  for (int32_t i = 0; i < kTableCount; ++i) {
    const int64_t uid = 201 + i;
    rangeUids.push_back(uid);
    int64_t key[2] = {0, uid};
    ASSERT_EQ(0, tSimpleHashPut(reader_.uidHashTrigger, key, sizeof(key), &columns_, sizeof(columns_)));
    ASSERT_EQ(0, tSimpleHashPut(reader_.uidHashCalc, key, sizeof(key), &columns_, sizeof(columns_)));
    ASSERT_EQ(0, taosHashPut(reader_.triggerTableSchemaMapVTable, &uid, sizeof(uid), &schema_, sizeof(schema_)));
    addSubmitTable(submit, 0, uid, {0});
  }
  appendSubmitRequest(0, submit);

  stub_.set(blockGetEncodeSize, nearOverflowWalResponseBlockEncodeSize);
  for (int32_t type : {static_cast<int32_t>(STRIGGER_PULL_WAL_DATA_NEW),
                       static_cast<int32_t>(STRIGGER_PULL_WAL_CALC_DATA_NEW)}) {
    SCOPED_TRACE(type);
    request(type, {0}, TSDB_CODE_OUT_OF_BUFFER, {}, rangeUids);
    EXPECT_EQ(0, gPullResponseContLen);
    EXPECT_TRUE(response_.empty());
  }
  stub_.reset(blockGetEncodeSize);

  const std::vector<int64_t> expectedVersions(kTableCount, 0);
  for (int32_t type : {static_cast<int32_t>(STRIGGER_PULL_WAL_DATA_NEW),
                       static_cast<int32_t>(STRIGGER_PULL_WAL_CALC_DATA_NEW)}) {
    SCOPED_TRACE(type);
    request(type, {0}, 0, expectedVersions, rangeUids);
    EXPECT_GT(gPullResponseContLen, 0);
  }
}

TEST_F(VnodeStreamWalRecoveryTest, ExpiredVersionsDoNotFailTriggerOrCalcReader) {
  append(0);
  append(1, 102);
  append(2);
  recycleBefore(2);
  request(STRIGGER_PULL_WAL_DATA_NEW, {0, 1, 2}, 0, {2});
  request(STRIGGER_PULL_WAL_CALC_DATA_NEW, {2, 0, 1}, 0, {2});
}

TEST_F(VnodeStreamWalRecoveryTest, EmptyRecoveryCanReadSubsequentWrites) {
  append(0);
  append(1);
  recycleBefore(2);
  request(STRIGGER_PULL_WAL_DATA_NEW, {0, 1}, TSDB_CODE_STREAM_NO_DATA, {});
  request(STRIGGER_PULL_WAL_CALC_DATA_NEW, {0, 1}, TSDB_CODE_STREAM_NO_DATA, {});
  append(2);
  request(STRIGGER_PULL_WAL_DATA_NEW, {2}, 0, {2});
}

TEST_F(VnodeStreamWalRecoveryTest, RetentionDuringIndexPassRebuildsResult) {
  append(0, 102);
  append(1);
  append(2);
  recycleAt_ = 2;
  stub_.set(walFetchHead, fetchWithRetention);
  request(STRIGGER_PULL_WAL_DATA_NEW, {0, 1, 2}, 0, {2});
}

TEST_F(VnodeStreamWalRecoveryTest, RetentionDuringDataPassDiscardsPartialRowsAndSlices) {
  append(0, 102);
  append(1);
  append(2);
  recycleAt_ = 5;
  stub_.set(walFetchHead, fetchWithRetention);
  request(STRIGGER_PULL_WAL_DATA_NEW, {0, 1, 2}, 0, {2});
}

TEST_F(VnodeStreamWalRecoveryTest, FileRemovalDuringOpenRebuildsResult) {
  append(0, 102);
  append(1);
  append(2);
  recycleAt_ = 5;
  headError_ = TAOS_SYSTEM_ERROR(ENOENT);
  stub_.set(walFetchHead, fetchWithRetention);
  request(STRIGGER_PULL_WAL_CALC_DATA_NEW, {0, 1, 2}, 0, {2});
}

TEST_F(VnodeStreamWalRecoveryTest, ErrorsInsideRetainedRangeAreStillReported) {
  append(0);
  stub_.set(walFetchHead, failedHead);
  const int32_t errors[] = {TSDB_CODE_WAL_FILE_CORRUPTED, TSDB_CODE_WAL_INVALID_VER, TSDB_CODE_WAL_LOG_NOT_EXIST,
                            static_cast<int32_t>(TAOS_SYSTEM_ERROR(ENOENT))};
  for (int32_t error : errors) {
    SCOPED_TRACE(error);
    headError_ = error;
    request(STRIGGER_PULL_WAL_DATA_NEW, {0}, error, {});
  }
}

TEST_F(VnodeStreamWalRecoveryTest, FutureVersionIsNotTreatedAsRetention) {
  append(0);
  request(STRIGGER_PULL_WAL_DATA_NEW, {1}, TSDB_CODE_FAILED, {});
}

TEST_F(VnodeStreamWalRecoveryTest, RetentionDoesNotHideFailureOfRetainedVersion) {
  append(0);
  append(1);
  append(2);
  recycleAt_ = 2;
  headError_ = TAOS_SYSTEM_ERROR(ENOENT);
  stub_.set(walFetchHead, fetchWithRetention);
  request(STRIGGER_PULL_WAL_DATA_NEW, {0, 2}, static_cast<int32_t>(TAOS_SYSTEM_ERROR(ENOENT)), {});
}
}

int main(int argc, char **argv) {
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}

TEST(VnodeStreamVTableHelpers, SeriesConditionsOwnStorageAndSeparateCacheEntries) {
  auto* cache = makeEmptyCache();
  ASSERT_NE(cache, nullptr);
  SVTableRefResolveRspItem source{};
  source.nextRef.tagCondJson = taosStrdup("{\"device\":1}");
  source.nextRef.tagCondLen = strlen(source.nextRef.tagCondJson);
  source.nextRef.refType = 1;
  source.nextRef.hasRef = true;
  source.terminated = true;
  streamTblRefCacheInsertEx(cache, "db", "vt", "value", STREAM_VREF_KIND_COL, "one", 3, &source);
  streamTblRefCacheInsertEx(cache, "db", "vt", "value", STREAM_VREF_KIND_COL, "two", 3, &source);
  taosMemoryFreeClear(source.nextRef.tagCondJson);
  auto* first = streamTblRefCacheLookupEx(cache, "db", "vt", "value", STREAM_VREF_KIND_COL, "one", 3);
  auto* second = streamTblRefCacheLookupEx(cache, "db", "vt", "value", STREAM_VREF_KIND_COL, "two", 3);
  ASSERT_NE(first, nullptr);
  ASSERT_NE(second, nullptr);
  EXPECT_NE(first->nextRef.tagCondJson, second->nextRef.tagCondJson);
  SVTableRefResolveRspItem copied{};
  ASSERT_EQ(streamWriteRspItemDeepCopy(first, &copied), 0);
  EXPECT_NE(first->nextRef.tagCondJson, copied.nextRef.tagCondJson);
  freeCache(cache);
  EXPECT_STREQ(copied.nextRef.tagCondJson, "{\"device\":1}");
  taosMemoryFreeClear(copied.nextRef.tagCondJson);
}

TEST(VnodeStreamVTableHelpers, ColResolveItemEqualityIncludesSeriesCondition) {
  SColResolveItem first{};
  first.hasRef = true;
  first.refType = 1;
  std::snprintf(first.refSourceName, sizeof(first.refSourceName), "%s", "source");
  std::snprintf(first.refSchemaName, sizeof(first.refSchemaName), "%s", "schema");
  std::snprintf(first.refDbName, sizeof(first.refDbName), "%s", "db");
  std::snprintf(first.refTableName, sizeof(first.refTableName), "%s", "table");
  std::snprintf(first.refColName, sizeof(first.refColName), "%s", "value");
  first.tagCondJson = const_cast<char*>("{\"device\":\"d1\"}");
  first.tagCondLen = static_cast<int32_t>(std::strlen(first.tagCondJson));
  SColResolveItem second = first;
  second.tagCondJson = const_cast<char*>("{\"device\":\"d2\"}");
  EXPECT_FALSE(streamColResolveItemEqual(&first, &second));

  char sameCondition[] = "{\"device\":\"d1\"}";
  second.tagCondJson = sameCondition;
  EXPECT_TRUE(streamColResolveItemEqual(&first, &second));

  second.tagCondJson = nullptr;
  EXPECT_FALSE(streamColResolveItemEqual(&first, &second));
  second.tagCondLen = 0;
  EXPECT_FALSE(streamColResolveItemEqual(&first, &second));
  first.tagCondJson = nullptr;
  first.tagCondLen = 0;
  EXPECT_TRUE(streamColResolveItemEqual(&first, &second));

  first.physicalUid = 101;
  EXPECT_FALSE(streamColResolveItemEqual(&first, &second));
  second.physicalUid = 101;
  EXPECT_TRUE(streamColResolveItemEqual(&first, &second));
  second.physicalUid = 202;
  EXPECT_FALSE(streamColResolveItemEqual(&first, &second));
}

// ---------------------------------------------------------------------------
// streamResolveBatchFull: dual budget (uids / work items)
// ---------------------------------------------------------------------------

TEST(VnodeStreamVTableHelpers, streamResolveBatchFull_UidBudgetClosesBatch) {
  EXPECT_FALSE(streamResolveBatchFull(0, 0));
  EXPECT_FALSE(streamResolveBatchFull(STREAM_VTB_RESOLVE_UID_CHUNK - 1, 0));
  EXPECT_TRUE(streamResolveBatchFull(STREAM_VTB_RESOLVE_UID_CHUNK, 0));
  EXPECT_TRUE(streamResolveBatchFull(STREAM_VTB_RESOLVE_UID_CHUNK + 1, 0));
}

TEST(VnodeStreamVTableHelpers, streamResolveBatchFull_WorkItemBudgetClosesBatch) {
  // One virtual child table can contribute thousands of ref items, so the item
  // budget must be able to close a batch long before the uid budget is reached.
  EXPECT_FALSE(streamResolveBatchFull(1, STREAM_VTB_RESOLVE_MAX_ITEMS - 1));
  EXPECT_TRUE(streamResolveBatchFull(1, STREAM_VTB_RESOLVE_MAX_ITEMS));
  EXPECT_TRUE(streamResolveBatchFull(1, STREAM_VTB_RESOLVE_MAX_ITEMS + 1));
}

// ---------------------------------------------------------------------------
// streamResolveCacheInit / streamResolveCacheDestroy (call-private cache view)
// ---------------------------------------------------------------------------

TEST(VnodeStreamVTableHelpers, streamResolveNeedsRefCache_SparseBatchMatrix) {
  // Empty batches need no ref cache; a nonempty batch must retain its ref
  // whenever more uids remain, even when every batch has only one reference.
  EXPECT_FALSE(streamResolveNeedsRefCache(0, true));
  EXPECT_TRUE(streamResolveNeedsRefCache(1, true));
  EXPECT_FALSE(streamResolveNeedsRefCache(0, false));
  EXPECT_FALSE(streamResolveNeedsRefCache(1, false));
  EXPECT_TRUE(streamResolveNeedsRefCache(2, false));
  EXPECT_TRUE(streamResolveNeedsRefCache(3, false));
}

TEST(VnodeStreamVTableHelpers, streamResolveNeedsPrivateCacheView_SharedCacheOrCachedRefs) {
  // The view is only an adapter around routing + ref caching; either reason
  // alone is enough.
  EXPECT_FALSE(streamResolveNeedsPrivateCacheView(nullptr, false));
  EXPECT_TRUE(streamResolveNeedsPrivateCacheView(nullptr, true));

  // A shared reader cache always needs the view so routing can be borrowed.
  SStreamVTableInfoCache readerCache{};
  EXPECT_TRUE(streamResolveNeedsPrivateCacheView(&readerCache, false));
  EXPECT_TRUE(streamResolveNeedsPrivateCacheView(&readerCache, true));
}

TEST(VnodeStreamVTableHelpers, streamResolveCacheInit_SingleUidSkipsRefCacheAndBorrowsRouting) {
  SHashObj *routing = taosHashInit(8, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), false,
                                   HASH_NO_LOCK);
  ASSERT_NE(routing, nullptr);

  SStreamVTableInfoCache readerCache{};
  readerCache.dbVgInfo = routing;

  // Pre-fill the destination with garbage: init must reset every field, not just
  // set the two it fills in, so a future callee that reads lock/uid2Result sees
  // defined data instead of stack garbage.
  SStreamVTableInfoCache view{};
  view.uid2Result  = (SSHashObj *)0x1;
  view.tblRefCache = (SHashObj *)0x1;

  ASSERT_EQ(TSDB_CODE_SUCCESS, streamResolveCacheInit(&view, &readerCache, /*createRefCache=*/false));
  EXPECT_EQ(view.tblRefCache, nullptr);  // single uid: no hash allocation
  EXPECT_EQ(view.uid2Result, nullptr);
  EXPECT_EQ(view.dbVgInfo, routing);     // borrowed, not copied

  streamResolveCacheDestroy(&view);
  EXPECT_EQ(view.tblRefCache, nullptr);
  EXPECT_EQ(view.dbVgInfo, nullptr);           // cleared ...
  EXPECT_EQ(readerCache.dbVgInfo, routing);    // ... but the owner keeps it
  EXPECT_EQ(0, (int)taosHashGetSize(routing)); // and it is still usable, i.e. not freed

  taosHashCleanup(routing);
}

TEST(VnodeStreamVTableHelpers, streamResolveCacheInit_MultiUidCreatesRefCache) {
  SStreamVTableInfoCache readerCache{};
  SStreamVTableInfoCache view{};

  ASSERT_EQ(TSDB_CODE_SUCCESS, streamResolveCacheInit(&view, &readerCache, /*createRefCache=*/true));
  ASSERT_NE(view.tblRefCache, nullptr);
  EXPECT_EQ(view.dbVgInfo, nullptr);  // no shared routing cache supplied
  EXPECT_EQ(0, (int)taosHashGetSize(view.tblRefCache));

  char                    tag[3] = {1, 2, 3};
  SVTableRefResolveRspItem item{};
  item.tagLen  = (int32_t)sizeof(tag);
  item.tagData = tag;
  streamTblRefCacheInsert(&view, "db", "t", "c", /*kind*/ 0, &item);
  EXPECT_EQ(1, (int)taosHashGetSize(view.tblRefCache));

  // Destroy releases the entry through streamTblRefCacheItemFree; a dropped free
  // callback turns into a leak that ASAN/valgrind reports.
  streamResolveCacheDestroy(&view);
}

TEST(VnodeStreamVTableHelpers, streamResolveCacheInit_NullSharedCreatesRefCacheWithoutRouting) {
  // The tag-only resolve passes no shared cache at all: the view must still be
  // created with a ref cache, otherwise multi-uid resolves lose cross-batch
  // dedup, but it must not try to borrow routing from NULL.
  SStreamVTableInfoCache view{};

  ASSERT_EQ(TSDB_CODE_SUCCESS, streamResolveCacheInit(&view, nullptr, /*createRefCache=*/true));
  EXPECT_EQ(view.dbVgInfo, nullptr);
  ASSERT_NE(view.tblRefCache, nullptr);

  streamResolveCacheDestroy(&view);
  EXPECT_EQ(view.tblRefCache, nullptr);
  EXPECT_EQ(view.dbVgInfo, nullptr);
}

TEST(VnodeStreamVTableHelpers, streamResolveCacheEnableRefCache_IsIdempotentAndNullSafe) {
  EXPECT_EQ(TSDB_CODE_SUCCESS, streamResolveCacheEnableRefCache(nullptr));

  // A view created without the ref cache (single-ref resolve) can be upgraded
  // later when a following batch brings a second ref.
  SStreamVTableInfoCache view{};
  ASSERT_EQ(TSDB_CODE_SUCCESS, streamResolveCacheInit(&view, nullptr, /*createRefCache=*/false));
  EXPECT_EQ(view.tblRefCache, nullptr);

  ASSERT_EQ(TSDB_CODE_SUCCESS, streamResolveCacheEnableRefCache(&view));
  ASSERT_NE(view.tblRefCache, nullptr);
  SHashObj *allocated = view.tblRefCache;

  // Second call must not replace the hash (entries would be lost).
  ASSERT_EQ(TSDB_CODE_SUCCESS, streamResolveCacheEnableRefCache(&view));
  EXPECT_EQ(view.tblRefCache, allocated);

  streamResolveCacheDestroy(&view);
}

TEST(VnodeStreamVTableHelpers, streamResolveCacheDestroy_NullSafe) {
  streamResolveCacheDestroy(nullptr);
  SStreamVTableInfoCache empty{};
  streamResolveCacheDestroy(&empty);  // both tblRefCache and dbVgInfo are NULL
  EXPECT_EQ(empty.tblRefCache, nullptr);
  EXPECT_EQ(empty.dbVgInfo, nullptr);
}

TEST(VnodeStreamVTableHelpers, streamVTableInfoCacheInit_LeavesRefCacheToResolveViews) {
  // The reader-lifetime cache keeps routing but not reference results: the
  // resolver caches refs in a call-private view, so allocating a hash here
  // would only produce a cache that nothing ever writes.
  SStreamVTableInfoCache cache{};
  ASSERT_EQ(TSDB_CODE_SUCCESS, streamVTableInfoCacheInit(&cache));
  EXPECT_NE(nullptr, cache.dbVgInfo);
  EXPECT_NE(nullptr, cache.uid2Result);
  EXPECT_EQ(nullptr, cache.tblRefCache);

  // A NULL ref cache must stay usable: lookup skips it and insert is a no-op.
  EXPECT_EQ(nullptr, streamTblRefCacheLookup(&cache, "db", "t", "c", /*kind*/0));
  SVTableRefResolveRspItem item{};
  streamTblRefCacheInsert(&cache, "db", "t", "c", /*kind*/0, &item);
  EXPECT_EQ(nullptr, cache.tblRefCache);

  streamVTableInfoCacheDestroy(&cache);
}

// Regression: the partial (non-fullScan) commit must accept a uid the reader
// cache does not hold yet. tSimpleHashRemove() reports a missing key as
// TSDB_CODE_INVALID_PARA, which used to be propagated as a hard failure on the
// very first VTABLE_INFO request (empty cache), so the reader never received its
// vtable info and the stream never started.
TEST(VnodeStreamVTableHelpers, streamCacheCommitResolved_FirstPartialCommitAcceptsMissingUid) {
  SStreamVTableInfoCache cache{};
  SStreamTriggerReaderInfo reader{};
  reader.vtbCache = &cache;
  ASSERT_EQ(TSDB_CODE_SUCCESS, streamVTableInfoCacheInit(&cache));
  ASSERT_EQ(0, (int32_t)tSimpleHashGetSize(cache.uid2Result));

  SSHashObj *resolved = tSimpleHashInit(8, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT));
  ASSERT_NE(nullptr, resolved);
  tSimpleHashSetFreeFp(resolved, streamVTableResolveResultDestroy);

  int64_t               uid  = 4580749941641793279LL;
  SVTableResolveResult *pRes = static_cast<SVTableResolveResult *>(taosMemoryCalloc(1, sizeof(SVTableResolveResult)));
  ASSERT_NE(nullptr, pRes);
  ASSERT_EQ(0, tSimpleHashPut(resolved, &uid, sizeof(uid), &pRes, POINTER_BYTES));

  EXPECT_EQ(TSDB_CODE_SUCCESS, streamCacheCommitResolved(&reader, -1, nullptr, nullptr, &resolved, 0));
  EXPECT_TRUE(cache.valid);

  EXPECT_EQ(1, (int32_t)tSimpleHashGetSize(cache.uid2Result));
  auto **ppCached = static_cast<SVTableResolveResult **>(tSimpleHashGet(cache.uid2Result, &uid, sizeof(uid)));
  ASSERT_NE(nullptr, ppCached);
  EXPECT_EQ(pRes, *ppCached);  // ownership moved into the reader cache
  EXPECT_EQ(0, (int32_t)tSimpleHashGetSize(resolved));

  tSimpleHashCleanup(resolved);
  streamVTableInfoCacheDestroy(&cache);
}

// A following partial commit for the same uid replaces the cached result and
// releases the previous one; tSimpleHashPut() alone would leak it.
TEST(VnodeStreamVTableHelpers, streamCacheCommitResolved_PartialRecommitReplacesCachedUid) {
  SStreamVTableInfoCache cache{};
  SStreamTriggerReaderInfo reader{};
  reader.vtbCache = &cache;
  ASSERT_EQ(TSDB_CODE_SUCCESS, streamVTableInfoCacheInit(&cache));

  const int64_t uid = 7;
  for (int32_t round = 0; round < 2; ++round) {
    SSHashObj *resolved = tSimpleHashInit(8, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT));
    ASSERT_NE(nullptr, resolved);
    tSimpleHashSetFreeFp(resolved, streamVTableResolveResultDestroy);

    SVTableResolveResult *pRes = static_cast<SVTableResolveResult *>(taosMemoryCalloc(1, sizeof(SVTableResolveResult)));
    ASSERT_NE(nullptr, pRes);
    ASSERT_EQ(0, tSimpleHashPut(resolved, &uid, sizeof(uid), &pRes, POINTER_BYTES));

    EXPECT_EQ(TSDB_CODE_SUCCESS, streamCacheCommitResolved(&reader, -1, nullptr, nullptr, &resolved, 0));
    auto **ppCached = static_cast<SVTableResolveResult **>(tSimpleHashGet(cache.uid2Result, &uid, sizeof(uid)));
    ASSERT_NE(nullptr, ppCached);
    EXPECT_EQ(pRes, *ppCached);

    tSimpleHashCleanup(resolved);
  }

  EXPECT_EQ(1, (int32_t)tSimpleHashGetSize(cache.uid2Result));
  streamVTableInfoCacheDestroy(&cache);
}

TEST(VnodeStreamVTableHelpers, streamTblRefCacheItemFree_ReleasesBothPayloads) {
  // The single free callback shared by the reader cache and the call-private
  // resolver cache must clear both heap payloads; a miss shows up as a leak.
  SVTableRefResolveRspItem item{};
  item.tagData = static_cast<char *>(taosMemoryMalloc(8));
  ASSERT_NE(item.tagData, nullptr);
  item.nextRef.tagCondJson = taosStrdup("{\"k\":1}");
  ASSERT_NE(item.nextRef.tagCondJson, nullptr);

  streamTblRefCacheItemFree(&item);
  EXPECT_EQ(item.tagData, nullptr);
  EXPECT_EQ(item.nextRef.tagCondJson, nullptr);

  streamTblRefCacheItemFree(nullptr);  // must be a no-op
}

// ---------------------------------------------------------------------------
// streamDbRouteMemo: inline slots for the common case, overflow hash beyond
// ---------------------------------------------------------------------------

namespace {
// Minimal SUseDbRsp holder; pVgroupInfos stays NULL and tFreeSUsedbRsp() is
// NULL-safe, so the memo can take ownership without a real routing payload.
SUseDbRsp *mkRouteRsp() { return static_cast<SUseDbRsp *>(taosMemoryCalloc(1, sizeof(SUseDbRsp))); }
}  // namespace

TEST(VnodeStreamVTableHelpers, streamDbRouteMemo_MemoizesEveryDbBeyondInlineCap) {
  SStreamDbRouteMemo memo;
  streamDbRouteMemoInit(&memo);

  EXPECT_EQ(nullptr, streamDbRouteMemoGet(&memo, "1.db0"));

  // Two dbs past the inline cap: without the overflow hash these would be
  // re-fetched from mnode once per work item, which is the storm the memo
  // exists to remove.
  const int32_t total = STREAM_VTB_LOCAL_DB_ROUTE_MAX + 2;
  std::vector<SUseDbRsp *> rsps;
  char                     name[TSDB_DB_FNAME_LEN];
  for (int32_t i = 0; i < total; ++i) {
    std::snprintf(name, sizeof(name), "1.db%d", i);
    SUseDbRsp *pRsp = mkRouteRsp();
    ASSERT_NE(nullptr, pRsp);
    ASSERT_EQ(TSDB_CODE_SUCCESS, streamDbRouteMemoPut(&memo, name, pRsp));
    rsps.push_back(pRsp);
  }
  ASSERT_EQ(static_cast<int>(STREAM_VTB_LOCAL_DB_ROUTE_MAX), memo.num);
  ASSERT_NE(nullptr, memo.pOverflow);

  for (int32_t i = 0; i < total; ++i) {
    std::snprintf(name, sizeof(name), "1.db%d", i);
    EXPECT_EQ(rsps[i], streamDbRouteMemoGet(&memo, name));
  }
  EXPECT_EQ(nullptr, streamDbRouteMemoGet(&memo, "1.missing"));

  streamDbRouteMemoDestroy(&memo);  // releases every response it owns
  EXPECT_EQ(nullptr, memo.pOverflow);
  EXPECT_EQ(0, memo.num);
}

TEST(VnodeStreamVTableHelpers, streamDbRouteMemo_NullSafe) {
  EXPECT_EQ(nullptr, streamDbRouteMemoGet(nullptr, "1.db"));
  EXPECT_EQ(nullptr, streamDbRouteMemoGet(nullptr, nullptr));
  EXPECT_EQ(TSDB_CODE_INVALID_PARA, streamDbRouteMemoPut(nullptr, "1.db", nullptr));

  SStreamDbRouteMemo memo;
  streamDbRouteMemoInit(&memo);
  EXPECT_EQ(TSDB_CODE_INVALID_PARA, streamDbRouteMemoPut(&memo, "1.db", nullptr));
  EXPECT_EQ(nullptr, streamDbRouteMemoGet(&memo, nullptr));

  streamDbRouteMemoDestroy(&memo);
  streamDbRouteMemoDestroy(nullptr);
}

TEST(VnodeStreamVTableHelpers, streamDbRouteMemoPut_DuplicateKeepsCallerOwnership) {
  // A duplicate put must not free the caller's response: the caller still routes
  // with it and releases it afterwards. Freeing it here and reporting success
  // made streamBatchRouteToVgs route on freed memory.
  SStreamDbRouteMemo memo;
  streamDbRouteMemoInit(&memo);

  // Fill the inline slots so the next insert lands in the overflow hash, which
  // is the only place that can answer DUP_KEY.
  char name[TSDB_DB_FNAME_LEN];
  for (int32_t i = 0; i < STREAM_VTB_LOCAL_DB_ROUTE_MAX; ++i) {
    std::snprintf(name, sizeof(name), "1.db%d", i);
    SUseDbRsp *pRsp = mkRouteRsp();
    ASSERT_NE(nullptr, pRsp);
    ASSERT_EQ(TSDB_CODE_SUCCESS, streamDbRouteMemoPut(&memo, name, pRsp));
  }

  const char *dupDb  = "1.dup";
  SUseDbRsp  *first  = mkRouteRsp();
  SUseDbRsp  *second = mkRouteRsp();
  ASSERT_NE(nullptr, first);
  ASSERT_NE(nullptr, second);
  ASSERT_EQ(TSDB_CODE_SUCCESS, streamDbRouteMemoPut(&memo, dupDb, first));

  EXPECT_EQ(TSDB_CODE_DUP_KEY, streamDbRouteMemoPut(&memo, dupDb, second));
  EXPECT_EQ(first, streamDbRouteMemoGet(&memo, dupDb));

  // The rejected response is still owned by the caller and must be freed here.
  tFreeSUsedbRsp(second);
  taosMemoryFree(second);

  streamDbRouteMemoDestroy(&memo);
}

// Exercise the production seed/batch/cache/RPC/scatter pipeline. Only metadata
// storage and the transport boundary are stubbed; no cache is pre-populated.
// The metadata stub fills only the SMetaEntry fields that today's seeding path
// reads (type, ctbEntry.suid/pTags, colRef.*). If seeding starts reading another
// field, this fixture will silently see zeros: extend readEntry() with it and
// assert on it here rather than relying on the resolve to stay green.
namespace {
int32_t forceTimewaitTimeout(tsem2_t *sem, int64_t millis) {
  (void)sem;
  (void)millis;
  return -1;
}

class VnodeSparseRefResolveTest : public ::testing::Test {
 protected:
  struct SResolveRequestRecord {
    std::vector<std::string> tables;
    std::vector<int32_t> colCounts;
  };
  struct SDeferredResolveRsp {
    SMsgSendInfo *info;
    SDataBuf      response;
  };

  static VnodeSparseRefResolveTest *active_;
  static constexpr col_id_t kTagCid = 2;
  static constexpr tb_uid_t kStableUid = 100000;

  static void initReader(SMetaReader *reader, SMeta *, int32_t, int64_t) {
    memset(reader, 0, sizeof(*reader));
  }
  static void clearReader(SMetaReader *) {}
  static void getMnodeEps(SEpSet *eps) { memset(eps, 0, sizeof(*eps)); }
  static int32_t failFirstMemoPut(SStreamDbRouteMemo *, const char *,
                                  SUseDbRsp *) {
    active_->stub_.reset(streamDbRouteMemoPut);
    return TSDB_CODE_OUT_OF_MEMORY;
  }
  static int32_t lookupTableByName(SMetaReader *, const char *) { return active_->tableLookupError_; }
  static int32_t lookupPhysicalTableByName(SMetaReader *reader, const char *name) {
    auto *self = active_;
    if (self->tableLookupError_ != TSDB_CODE_SUCCESS) return self->tableLookupError_;
    memset(&reader->me, 0, sizeof(reader->me));
    reader->me.type = TSDB_NORMAL_TABLE;
    reader->me.uid = self->physicalTableUid_;
    reader->me.name = const_cast<char *>(name);
    return TSDB_CODE_SUCCESS;
  }
  static int32_t lookupVirtualChildTable(SMetaReader *reader, const char *) {
    auto *self = active_;
    memset(&reader->me, 0, sizeof(reader->me));
    reader->me.type = TSDB_VIRTUAL_CHILD_TABLE;
    reader->me.ctbEntry.suid = kStableUid;
    return self->tableLookupError_;
  }
  static int32_t readVirtualChildParentEntry(SMetaReader *reader, tb_uid_t uid) {
    auto *self = active_;
    if (uid == kStableUid && self->stableLookupError_ != 0) return self->stableLookupError_;
    return readEntry(reader, uid);
  }
  static void captureRpcRsp(SRpcMsg *rsp) {
    auto *self = active_;
    self->rpcRspCode_ = rsp->code;
    self->rpcRsp_.clear();
    if (rsp->contLen > 0 && rsp->pCont != nullptr) {
      auto *data = static_cast<char *>(rsp->pCont);
      self->rpcRsp_.assign(data, data + rsp->contLen);
    }
    rpcFreeCont(rsp->pCont);
  }

  static int32_t readEntry(SMetaReader *reader, tb_uid_t uid) {
    auto *self = active_;
    memset(&reader->me, 0, sizeof(reader->me));
    // Simulates a child that disappears (or whose ref source is dropped) before the
    // resolve batch runs: the seed skips it, so uid2Result ends up without an entry.
    if (uid == self->metaMissingUid_) {
      return TSDB_CODE_TDB_TABLE_NOT_EXIST;
    }
    if (uid == kStableUid) {
      reader->me.type = TSDB_SUPER_TABLE;
      TABLE_SET_VIRTUAL(reader->me.flags);
      reader->me.stbEntry.schemaTag.nCols = 1;
      reader->me.stbEntry.schemaTag.pSchema = &self->schema_;
      reader->me.stbEntry.schemaRow.nCols = 1;
      reader->me.stbEntry.schemaRow.pSchema = &self->dataSchema_;
    } else {
      reader->me.type = TSDB_VIRTUAL_CHILD_TABLE;
      reader->me.ctbEntry.suid = kStableUid;
      reader->me.name = const_cast<char *>("mill1");
      auto refs = self->uidRefs_.find(uid);
      if (refs != self->uidRefs_.end()) {
        reader->me.colRef.nCols = static_cast<int32_t>(refs->second.cols.size());
        reader->me.colRef.pColRef = refs->second.cols.empty() ? nullptr : refs->second.cols.data();
        reader->me.colRef.nTagRefs = static_cast<int32_t>(refs->second.tags.size());
        reader->me.colRef.pTagRef = refs->second.tags.empty() ? nullptr : refs->second.tags.data();
      } else if (!self->columnList_.empty()) {
        reader->me.colRef.nCols = static_cast<int32_t>(self->columnList_.size());
        reader->me.colRef.pColRef = self->columnList_.data();
      } else {
        reader->me.colRef.nCols = self->columnCount_;
        reader->me.colRef.pColRef = &self->column_;
      }
      reader->me.ctbEntry.pTags = reinterpret_cast<uint8_t *>(self->literal_);
      if (self->uidRefs_.find(uid) == self->uidRefs_.end() && self->isRemote(uid)) {
        reader->me.colRef.nTagRefs = 1;
        reader->me.colRef.pTagRef = &self->ref_;
      }
    }
    return TSDB_CODE_SUCCESS;
  }

  static int32_t sendMessage(void *, SEpSet *, int64_t *, SMsgSendInfo *info) {
    auto *self = active_;
    SDataBuf response = {};
    bool     deferCallback = false;
    if (info->msgType == TDMT_MND_GET_DB_INFO) {
      ++self->routeRequests_;
      SUseDbRsp route = {};
      SUseDbReq req = {};
      EXPECT_EQ(0, tDeserializeSUseDbReq(info->msgInfo.pData,
                                         info->msgInfo.len, &req));
      route.precision = self->dbPrecision_[req.db];
      bool       splitRoute = self->splitLocalRemoteRoute_ || self->allRemoteSplit_;
      route.vgNum = splitRoute ? 2 : 1;
      route.pVgroupInfos = taosArrayInit(route.vgNum, sizeof(SVgroupInfo));
      if (splitRoute) {
        const char *pName = "1.db.P";
        const char *vName = "1.db.V";
        uint32_t    hP = (uint32_t)taosGetTbHashVal(pName, (int32_t)strlen(pName), 0, 0, 0);
        uint32_t    hV = (uint32_t)taosGetTbHashVal(vName, (int32_t)strlen(vName), 0, 0, 0);
        EXPECT_NE(hP, hV);
        uint32_t    low = TMIN(hP, hV);
        SVgroupInfo vgLow = {};
        SVgroupInfo vgHigh = {};
        int32_t     lowVgId = self->allRemoteSplit_ ? self->routeVgId_ : TD_VID(&self->vnode_);
        int32_t     highVgId = self->allRemoteSplit_ ? self->routeVgId_ + 1 : self->routeVgId_;
        vgLow.vgId = hP < hV ? lowVgId : highVgId;
        vgLow.hashBegin = 0;
        vgLow.hashEnd = low;
        vgHigh.vgId = hP < hV ? highVgId : lowVgId;
        vgHigh.hashBegin = low + 1;
        vgHigh.hashEnd = UINT32_MAX;
        taosArrayPush(route.pVgroupInfos, &vgLow);
        taosArrayPush(route.pVgroupInfos, &vgHigh);
      } else {
        SVgroupInfo vg = {};
        vg.vgId = self->routeVgId_;
        vg.hashEnd = UINT32_MAX;
        taosArrayPush(route.pVgroupInfos, &vg);
      }
      response.len = tSerializeSUseDbRsp(nullptr, 0, &route);
      response.pData = taosMemoryMalloc(response.len);
      EXPECT_GT(tSerializeSUseDbRsp(response.pData, response.len, &route), 0);
      tFreeSUsedbRsp(&route);
    } else {
      EXPECT_EQ(TDMT_VND_VTABLE_REF_RESOLVE, info->msgType);
      ++self->resolveRequests_;
      if (self->rpcError_ != TSDB_CODE_SUCCESS) {
        ++self->rpcErrorReturns_;
        EXPECT_EQ(self->rpcError_, info->fp(info->param, &response, self->rpcError_));
        destroySendMsgInfo(info);
        return TSDB_CODE_SUCCESS;
      }
      SVTableRefResolveReq request = {};
      EXPECT_EQ(0, tDeserializeSVTableRefResolveReq(
                       static_cast<char *>(info->msgInfo.pData) + sizeof(SMsgHead),
                       info->msgInfo.len - sizeof(SMsgHead), &request));
      int32_t nGroups = static_cast<int32_t>(taosArrayGetSize(request.groups));
      int32_t nCols = 0;
      SResolveRequestRecord record;
      for (int32_t gi = 0; gi < nGroups; ++gi) {
        auto *group = static_cast<SVTableRefResolveGroupItem *>(taosArrayGet(request.groups, gi));
        int32_t groupCols = static_cast<int32_t>(taosArrayGetSize(group->cols));
        record.tables.emplace_back(group->tableName);
        record.colCounts.push_back(groupCols);
        if (!self->deferResolveCallbackTable_.empty() &&
            self->deferResolveCallbackTable_ == group->tableName) {
          deferCallback = true;
        }
        nCols += groupCols;
      }
      self->resolveRequestRecords_.push_back(record);
      EXPECT_GT(nCols, 0);
      if (self->expectedResolveRequests_.empty()) {
        if (!self->allowUnorderedResolveRequests_) {
          EXPECT_EQ((std::vector<std::string>{"remote"}), record.tables);
          EXPECT_EQ((std::vector<int32_t>{1}), record.colCounts);
        }
      } else {
        size_t idx = self->expectedResolveRequestIdx_++;
        if (idx >= self->expectedResolveRequests_.size()) {
          ADD_FAILURE() << "unexpected extra resolve request";
        } else {
          const SResolveRequestRecord &expected = self->expectedResolveRequests_[idx];
          EXPECT_EQ(expected.tables, record.tables);
          EXPECT_EQ(expected.colCounts, record.colCounts);
        }
      }
      if (!self->timeoutResolveTable_.empty()) {
        bool timeout = false;
        for (int32_t gi = 0; gi < nGroups; ++gi) {
          auto *group = static_cast<SVTableRefResolveGroupItem *>(taosArrayGet(request.groups, gi));
          if (self->timeoutResolveTable_ == group->tableName) {
            timeout = true;
            break;
          }
        }
        if (timeout) {
          ++self->resolveTimeoutReturns_;
          tFreeSVTableRefResolveReq(&request);
          response = {};
          EXPECT_EQ(TSDB_CODE_TIMEOUT_ERROR, info->fp(info->param, &response, TSDB_CODE_TIMEOUT_ERROR));
          destroySendMsgInfo(info);
          return TSDB_CODE_SUCCESS;
        }
      }
      SVTableRefResolveRsp reply = {};
      reply.items = taosArrayInit(nCols, sizeof(SVTableRefResolveRspItem));
      int32_t value = self->remoteTagValue_;
      for (int32_t gi = 0; gi < nGroups; ++gi) {
        auto *group = static_cast<SVTableRefResolveGroupItem *>(taosArrayGet(request.groups, gi));
        int32_t groupCols = static_cast<int32_t>(taosArrayGetSize(group->cols));
        for (int32_t ci = 0; ci < groupCols; ++ci) {
          auto *spec = static_cast<SVTableRefResolveColSpec *>(taosArrayGet(group->cols, ci));
          SVTableRefResolveRspItem item = {};
          bool itemMissing = !self->missingTable_.empty() && self->missingTable_ == group->tableName &&
                             (self->missingTableKind_ < 0 || self->missingTableKind_ == spec->kind);
          bool itemTransient = !self->transientErrorTable_.empty() &&
                               self->transientErrorTable_ == group->tableName &&
                               (self->transientErrorKind_ < 0 || self->transientErrorKind_ == spec->kind);
          auto intermediateTarget = self->intermediateTargets_.find(group->tableName);
          bool itemIntermediate = intermediateTarget != self->intermediateTargets_.end() ||
                                  (!self->intermediateTable_.empty() &&
                                   self->intermediateTable_ == group->tableName &&
                                   (self->intermediateKind_ < 0 || self->intermediateKind_ == spec->kind));
          item.code = itemMissing ? self->missingTableCode_
                                  : (itemTransient ? self->transientErrorCode_ : self->itemError_);
          item.terminated = !itemMissing && !itemTransient;
          item.nextRef.kind = spec->kind;
          if (item.code == 0 && itemIntermediate) {
            const std::string &nextTable =
                intermediateTarget == self->intermediateTargets_.end() ? self->intermediateNextTable_
                                                                       : intermediateTarget->second.table;
            const std::string &nextCol =
                intermediateTarget == self->intermediateTargets_.end() ? self->intermediateNextCol_
                                                                       : intermediateTarget->second.col;
            item.terminated = false;
            item.nextRef.hasRef = true;
            const char *db = self->intermediateNextDb_.empty()
                                 ? group->dbName
                                 : self->intermediateNextDb_.c_str();
            tstrncpy(item.nextRef.refDbName, db,
                     sizeof(item.nextRef.refDbName));
            tstrncpy(item.nextRef.refTableName, nextTable.c_str(), sizeof(item.nextRef.refTableName));
            tstrncpy(item.nextRef.refColName, nextCol.c_str(), sizeof(item.nextRef.refColName));
            taosArrayPush(reply.items, &item);
            continue;
          }
          bool external = self->externalTerminal_ ||
                          (!self->externalTable_.empty() && self->externalTable_ == group->tableName &&
                           (self->externalKind_ < 0 || self->externalKind_ == spec->kind));
          if (external) {
            item.nextRef.hasRef = true;
            item.nextRef.refType = 1;
            tstrncpy(item.nextRef.refSourceName, "external", sizeof(item.nextRef.refSourceName));
          }
          if (spec->kind == STREAM_VREF_KIND_COL) {
            item.nextRef.hasRef = true;
            tstrncpy(item.nextRef.refDbName, group->dbName, sizeof(item.nextRef.refDbName));
            tstrncpy(item.nextRef.refTableName, group->tableName, sizeof(item.nextRef.refTableName));
            tstrncpy(item.nextRef.refColName, spec->colName, sizeof(item.nextRef.refColName));
            auto uid = self->physicalUidByTable_.find(group->tableName);
            item.physicalUid = uid == self->physicalUidByTable_.end() ? self->physicalUid_ : uid->second;
          } else {
            item.tagType = TSDB_DATA_TYPE_INT;
            item.tagLen = self->nullTag_ ? 0 : sizeof(value);
            item.tagData = self->nullTag_ ? nullptr : reinterpret_cast<char *>(&value);
            if (self->emptyTag_) {
              item.tagType = TSDB_DATA_TYPE_BINARY;
              item.tagLen = 0;
            }
            if (self->rollupPath_ != nullptr) {
              const char *path = self->resolveRequests_ == 1 ? "north.east" : self->rollupPath_;
              item.tagType = TSDB_DATA_TYPE_VARCHAR;
              item.tagLen = static_cast<int32_t>(strlen(path));
              item.tagData = const_cast<char *>(path);
            }
          }
          taosArrayPush(reply.items, &item);
        }
      }
      response.len = tSerializeSVTableRefResolveRsp(nullptr, 0, &reply);
      response.pData = taosMemoryMalloc(response.len);
      EXPECT_GT(tSerializeSVTableRefResolveRsp(response.pData, response.len, &reply), 0);
      taosArrayDestroy(reply.items);  // The payload above is stack-owned.
      tFreeSVTableRefResolveReq(&request);
      if (self->resolveResponseHook_) {
        std::function<void()> hook = self->resolveResponseHook_;
        self->resolveResponseHook_ = nullptr;
        hook();
      }
    }
    if (deferCallback) {
      SDeferredResolveRsp deferred;
      deferred.info = info;
      deferred.response = response;
      self->deferredResolveRsps_.push_back(deferred);
      return TSDB_CODE_SUCCESS;
    }
    EXPECT_EQ(TSDB_CODE_SUCCESS, info->fp(info->param, &response, TSDB_CODE_SUCCESS));
    destroySendMsgInfo(info);
    return TSDB_CODE_SUCCESS;
  }

  void flushDeferredResolveCallbacks(bool expectSuccess) {
    std::vector<SDeferredResolveRsp> pending;
    pending.swap(deferredResolveRsps_);
    for (auto &deferred : pending) {
      SDataBuf response = deferred.response;
      int32_t  code = deferred.info->fp(deferred.info->param, &response, TSDB_CODE_SUCCESS);
      if (expectSuccess) EXPECT_EQ(TSDB_CODE_SUCCESS, code);
      destroySendMsgInfo(deferred.info);
    }
  }

  void SetUp() override {
    active_ = this;
    resolveRequestRecords_.clear();
    resetResolveRequestExpectations();
    splitLocalRemoteRoute_ = false;
    allRemoteSplit_ = false;
    allowUnorderedResolveRequests_ = false;
    deferResolveCallbackTable_.clear();
    deferredResolveRsps_.clear();
    timeoutResolveTable_.clear();
    resolveTimeoutReturns_ = 0;
    rpcErrorReturns_ = 0;
    vnode_.config.vgId = 7;
    tstrncpy(vnode_.config.dbname, "1.db", sizeof(vnode_.config.dbname));
    vnode_.msgCb.clientRpc = this;
    schema_.colId = kTagCid;
    schema_.type = TSDB_DATA_TYPE_INT;
    schema_.bytes = sizeof(int32_t);
    tstrncpy(schema_.name, "tag", sizeof(schema_.name));
    ref_.id = kTagCid;
    ref_.hasRef = true;
    tstrncpy(ref_.refDbName, "db", sizeof(ref_.refDbName));
    tstrncpy(ref_.refTableName, "remote", sizeof(ref_.refTableName));
    tstrncpy(ref_.refColName, "tag", sizeof(ref_.refColName));
    SArray *values = taosArrayInit(1, sizeof(STagVal));
    ASSERT_NE(nullptr, values);
    STagVal value = {};
    value.cid = kTagCid;
    value.type = TSDB_DATA_TYPE_INT;
    value.i64 = 7;
    taosArrayPush(values, &value);
    int32_t code = tTagNew(values, 1, false, &literal_);
    taosArrayDestroy(values);
    ASSERT_EQ(TSDB_CODE_SUCCESS, code);
    uids_ = taosArrayInit(1, sizeof(int64_t));
    cols_ = taosArrayInit(0, sizeof(col_id_t));
    tags_ = taosArrayInit(1, sizeof(col_id_t));
    ASSERT_NE(nullptr, uids_);
    ASSERT_NE(nullptr, cols_);
    ASSERT_NE(nullptr, tags_);
    col_id_t cid = kTagCid;
    ASSERT_NE(nullptr, taosArrayPush(tags_, &cid));
    ASSERT_EQ(TSDB_CODE_SUCCESS, streamVTableInfoCacheInit(&shared_));
    stub_.set(metaReaderDoInit, initReader);
    stub_.set(metaReaderGetTableEntryByUid, readEntry);
    stub_.set(metaReaderReleaseLock, clearReader);
    stub_.set(metaReaderClear, clearReader);
    stub_.set(streamGetMnodeEpset, getMnodeEps);
    stub_.set(asyncSendMsgToServer, sendMessage);
  }

  void TearDown() override {
    flushDeferredResolveCallbacks(false);
    if (uidTags_ != nullptr) {
      for (size_t i = 0; i < taosArrayGetSize(uidTags_); ++i) {
        auto *entry = static_cast<STUidTagInfo *>(taosArrayGet(uidTags_, i));
        taosMemoryFree(entry->pTagVal);
      }
      taosArrayDestroy(uidTags_);
    }
    if (!expectedResolveRequests_.empty()) {
      EXPECT_EQ(expectedResolveRequests_.size(), expectedResolveRequestIdx_);
    }
    tSimpleHashCleanup(results_);
    streamVTableInfoCacheDestroy(&shared_);
    taosArrayDestroy(uids_);
    taosArrayDestroy(cols_);
    taosArrayDestroy(tags_);
    taosMemoryFree(literal_);
    active_ = nullptr;
  }

  // uid layout of the sparse fixture: uid == kFirstUid + k * CHUNK is the only
  // child in chunk k that references the remote tag; every other child owns a
  // constant tag and contributes no work item. Each 1000-uid batch therefore
  // holds exactly one identical remote ref, the shape a ref cache must span.
  // Column refs cannot produce this shape (a vtable column either references a
  // remote column or fails the resolve), so cols always yield one work item per
  // uid and are covered by the multi-item path instead.
  bool isRemote(tb_uid_t uid) const {
    if (uid == extraRemoteUid_) return true;
    constexpr tb_uid_t kFirstUid = 1;  // uid = kFirstUid + k * CHUNK
    return (uid - kFirstUid) / STREAM_VTB_RESOLVE_UID_CHUNK >= emptyChunks_ &&
           (uid - kFirstUid) % STREAM_VTB_RESOLVE_UID_CHUNK == 0;
  }

  void resolve(int32_t count, bool shared) {
    for (int64_t uid = 1; uid <= count; ++uid) {
      ASSERT_NE(nullptr, taosArrayPush(uids_, &uid));
    }
    ASSERT_EQ(TSDB_CODE_SUCCESS, streamResolveVTableRefChain(
        &vnode_, shared ? &shared_ : nullptr, nullptr, -1, uids_, cols_, tags_, &results_, 0));
    ASSERT_NE(nullptr, results_);
    EXPECT_EQ(count, tSimpleHashGetSize(results_));
    EXPECT_EQ(1, routeRequests_);
    EXPECT_EQ(1, resolveRequests_);
    ASSERT_EQ(1u, resolveRequestRecords_.size());
    EXPECT_EQ((std::vector<std::string>{"remote"}), resolveRequestRecords_[0].tables);
    EXPECT_EQ((std::vector<int32_t>{1}), resolveRequestRecords_[0].colCounts);
    for (int64_t uid = 1; uid <= count; ++uid) {
      auto **result = static_cast<SVTableResolveResult **>(tSimpleHashGet(results_, &uid, sizeof(uid)));
      ASSERT_NE(nullptr, result);
      col_id_t cid = kTagCid;
      auto **tag = static_cast<STagValue **>(tSimpleHashGet((*result)->tagMap, &cid, sizeof(cid)));
      ASSERT_NE(nullptr, tag);
      ASSERT_NE(nullptr, (*tag)->pData);
      ASSERT_EQ(sizeof(int32_t), (*tag)->nLen);
      int32_t value = 0;
      memcpy(&value, (*tag)->pData, sizeof(value));
      EXPECT_EQ(isRemote(uid) ? 42 : 7, value);
      EXPECT_EQ(0, tSimpleHashGetSize((*result)->colMap));
    }
  }

  void expectSingleTagRequest() const {
    ASSERT_EQ(1u, resolveRequestRecords_.size());
    EXPECT_EQ((std::vector<std::string>{"remote"}), resolveRequestRecords_[0].tables);
    EXPECT_EQ((std::vector<int32_t>{1}), resolveRequestRecords_[0].colCounts);
  }

  void resetResolveRequestExpectations() {
    expectedResolveRequests_.clear();
    expectedResolveRequestIdx_ = 0;
  }

  void expectResolveRequest(std::vector<std::string> tables, std::vector<int32_t> colCounts) {
    SResolveRequestRecord expectation;
    expectation.tables = std::move(tables);
    expectation.colCounts = std::move(colCounts);
    expectedResolveRequests_.push_back(std::move(expectation));
  }

  void prepareTagChain() {
    uidTags_ = taosArrayInit(1, sizeof(STUidTagInfo));
    ASSERT_NE(nullptr, uidTags_);
    // Referenced TAGs have no local literal value. Keep that state distinct
    // from a successfully resolved NULL, which still has a result-map entry.
    STUidTagInfo entry = {};
    entry.uid = 1;
    ASSERT_NE(nullptr, taosArrayPush(uidTags_, &entry));
  }

  void prepareSinglePhysicalColumnCache(SStreamTriggerReaderInfo *reader, int64_t uid, int64_t physicalUid) {
    taosArrayClear(tags_);
    columnCount_ = 1;
    column_ = SColRef{};
    column_.id = 1;
    column_.hasRef = true;
    tstrncpy(column_.refDbName, "db", sizeof(column_.refDbName));
    tstrncpy(column_.refTableName, "remote", sizeof(column_.refTableName));
    tstrncpy(column_.refColName, "pressure", sizeof(column_.refColName));
    col_id_t cid = column_.id;
    ASSERT_NE(nullptr, taosArrayPush(cols_, &cid));
    ASSERT_NE(nullptr, taosArrayPush(uids_, &uid));
    physicalUid_ = physicalUid;
    ASSERT_EQ(TSDB_CODE_SUCCESS,
              streamResolveVTableRefChain(&vnode_, &shared_, nullptr, -1, uids_, cols_, tags_, &results_, 0));
    ASSERT_NE(nullptr, results_);
    reader->vtbCache = &shared_;
    ASSERT_EQ(TSDB_CODE_SUCCESS, streamCacheCommitResolved(reader, -1, cols_, tags_, &results_, 0));
  }

  SColResolveItem *cachedPhysicalColumn(int64_t uid, col_id_t cid) {
    auto **ppRes = static_cast<SVTableResolveResult **>(tSimpleHashGet(shared_.uid2Result, &uid, sizeof(uid)));
    if (ppRes == nullptr || *ppRes == nullptr || (*ppRes)->colMap == nullptr) return nullptr;
    auto **ppItem = static_cast<SColResolveItem **>(tSimpleHashGet((*ppRes)->colMap, &cid, sizeof(cid)));
    return ppItem == nullptr ? nullptr : *ppItem;
  }

  static SColRef makePhysicalRef(col_id_t cid, const char *table, const char *col) {
    SColRef ref{};
    ref.id = cid;
    ref.hasRef = true;
    tstrncpy(ref.refDbName, "db", sizeof(ref.refDbName));
    tstrncpy(ref.refTableName, table, sizeof(ref.refTableName));
    tstrncpy(ref.refColName, col, sizeof(ref.refColName));
    return ref;
  }

  struct SIntermediateResolveTarget {
    std::string table;
    std::string col;
  };

  void preparePhysicalAndPartitionTagBatch(int64_t uidA, int64_t uidB) {
    taosArrayClear(uids_);
    taosArrayClear(cols_);
    taosArrayClear(tags_);
    resolveRequestRecords_.clear();
    if (!expectedResolveRequests_.empty()) {
      EXPECT_EQ(expectedResolveRequests_.size(), expectedResolveRequestIdx_);
    }
    resetResolveRequestExpectations();
    rpcErrorReturns_ = 0;
    resolveTimeoutReturns_ = 0;
    uidRefs_.clear();
    physicalUidByTable_.clear();
    missingTable_.clear();
    missingTableCode_ = 0;
    missingTableKind_ = -1;
    externalTable_.clear();
    externalKind_ = -1;
    transientErrorTable_.clear();
    transientErrorKind_ = -1;
    transientErrorCode_ = 0;
    intermediateTable_.clear();
    intermediateNextTable_.clear();
    intermediateNextCol_.clear();
    intermediateKind_ = -1;
    intermediateTargets_.clear();
    routeVgId_ = 8;
    tableLookupError_ = 0;
    uidRefs_[uidA].cols.push_back(makePhysicalRef(1, "Q", "q"));
    uidRefs_[uidA].tags.push_back(makePhysicalRef(kTagCid, "P", "tag"));
    uidRefs_[uidB].cols.push_back(makePhysicalRef(1, "P", "p"));
    physicalUidByTable_["Q"] = 101;
    physicalUidByTable_["P"] = 202;
    remoteTagValue_ = 42;
    EXPECT_NE(nullptr, taosArrayPush(uids_, &uidA));
    EXPECT_NE(nullptr, taosArrayPush(uids_, &uidB));
    col_id_t cid = 1;
    col_id_t tagCid = kTagCid;
    EXPECT_NE(nullptr, taosArrayPush(cols_, &cid));
    EXPECT_NE(nullptr, taosArrayPush(tags_, &tagCid));
  }

  static void appendPartitionTag(SStreamTriggerReaderInfo *reader, SColumnNode *pPartTag) {
    *pPartTag = SColumnNode{};
    pPartTag->node.type = QUERY_NODE_COLUMN;
    pPartTag->colType = COLUMN_TYPE_TAG;
    pPartTag->colId = kTagCid;
    pPartTag->node.resType.type = TSDB_DATA_TYPE_INT;
    pPartTag->node.resType.bytes = sizeof(int32_t);
    EXPECT_EQ(0, nodesListMakeAppend(&reader->partitionCols, reinterpret_cast<SNode *>(pPartTag)));
  }

  void prepareTimeAlignPartitionGroup(SStreamTriggerReaderInfo *reader, SColumnNode *pPartTag, int64_t uidA,
                                      int64_t uidB, uint64_t gid, SArray **ppRegistered) {
    appendPartitionTag(reader, pPartTag);
    ASSERT_EQ(0, qStreamSetTableList(&reader->tableList, uidA, gid));
    ASSERT_EQ(0, qStreamSetTableList(&reader->tableList, uidB, gid));
    reader->groupIdMap = taosHashInit(1, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT), false, HASH_NO_LOCK);
    ASSERT_NE(nullptr, reader->groupIdMap);
    SArray *registered = taosArrayInit(1, sizeof(SStreamGroupValue));
    ASSERT_NE(nullptr, registered);
    auto *value = static_cast<SStreamGroupValue *>(taosArrayReserve(registered, 1));
    ASSERT_NE(nullptr, value);
    value->data.type = TSDB_DATA_TYPE_INT;
    value->data.val = 42;
    ASSERT_EQ(0, taosHashPut(reader->groupIdMap, &gid, sizeof(gid), &registered, sizeof(registered)));
    *ppRegistered = registered;
  }

  Stub stub_;
  SVnode vnode_ = {};
  SSchema schema_ = {};
  SColRef ref_ = {};
  SSchema                dataSchema_ = {};
  SColRef                column_ = {};
  int32_t                columnCount_ = 0;
  STag *literal_ = nullptr;
  SArray *uids_ = nullptr;
  SArray *cols_ = nullptr;
  SArray *tags_ = nullptr;
  SSHashObj *results_ = nullptr;
  SStreamVTableInfoCache shared_ = {};
  struct SUidRefOverride {
    std::vector<SColRef> cols;
    std::vector<SColRef> tags;
  };
  std::unordered_map<tb_uid_t, SUidRefOverride> uidRefs_;
  std::vector<SColRef> columnList_;
  std::unordered_map<std::string, int64_t> physicalUidByTable_;
  std::string missingTable_;
  int32_t missingTableCode_ = 0;
  int8_t missingTableKind_ = -1;
  std::string externalTable_;
  int8_t externalKind_ = -1;
  std::string transientErrorTable_;
  int8_t transientErrorKind_ = -1;
  int32_t transientErrorCode_ = 0;
  std::string intermediateTable_;
  std::string intermediateNextDb_;
  std::unordered_map<std::string, int8_t> dbPrecision_;
  std::string intermediateNextTable_;
  std::string intermediateNextCol_;
  std::unordered_map<std::string, SIntermediateResolveTarget> intermediateTargets_;
  int8_t intermediateKind_ = -1;
  std::vector<SResolveRequestRecord> resolveRequestRecords_;
  std::vector<SResolveRequestRecord> expectedResolveRequests_;
  size_t expectedResolveRequestIdx_ = 0;
  bool splitLocalRemoteRoute_ = false;
  bool allRemoteSplit_ = false;
  bool allowUnorderedResolveRequests_ = false;
  std::string deferResolveCallbackTable_;
  std::vector<SDeferredResolveRsp> deferredResolveRsps_;
  std::string timeoutResolveTable_;
  int32_t resolveTimeoutReturns_ = 0;
  int32_t rpcErrorReturns_ = 0;
  int32_t routeVgId_ = 8;
  int32_t tableLookupError_ = 0;
  int32_t stableLookupError_ = 0;
  std::vector<char> rpcRsp_;
  int32_t rpcRspCode_ = 0;
  int32_t emptyChunks_ = 0;
  int32_t routeRequests_ = 0;
  int32_t resolveRequests_ = 0;
  SArray *uidTags_ = nullptr;
  int32_t rpcError_ = TSDB_CODE_SUCCESS;
  int32_t itemError_ = TSDB_CODE_SUCCESS;
  std::function<void()> resolveResponseHook_;
  bool                   externalTerminal_ = false;
  const char            *rollupPath_ = nullptr;
  bool nullTag_ = false;
  bool                   emptyTag_ = false;
  int32_t                remoteTagValue_ = 42;
  int64_t                physicalUid_ = 0;
  tb_uid_t               physicalTableUid_ = 0;
  tb_uid_t extraRemoteUid_ = 0;
  tb_uid_t metaMissingUid_ = 0;
};

VnodeSparseRefResolveTest *VnodeSparseRefResolveTest::active_ = nullptr;

TEST_F(VnodeSparseRefResolveTest, ChecksDeduplicatedSourceAgainstBothHosts) {
  vnode_.config.tsdbCfg.precision = TSDB_TIME_PRECISION_NANO;
  dbPrecision_["1.coarse"] = TSDB_TIME_PRECISION_MILLI;
  dbPrecision_["1.fine"] = TSDB_TIME_PRECISION_MICRO;
  dbPrecision_["1.source"] = TSDB_TIME_PRECISION_MICRO;
  intermediateNextDb_ = "source";
  int64_t uid = 2;
  ASSERT_NE(nullptr, taosArrayPush(uids_, &uid));
  for (const char *name : {"fine", "coarse"}) {
    SColRef ref = makePhysicalRef(columnList_.size() + 1, name, "v");
    tstrncpy(ref.refDbName, name, sizeof(ref.refDbName));
    columnList_.push_back(ref);
    intermediateTargets_[name] = {"leaf", "v"};
  }
  for (int i = 0; i < 2; ++i) {
    expectResolveRequest({columnList_[0].refTableName,
                          columnList_[1].refTableName}, {1, 1});
    expectResolveRequest({"leaf"}, {1});
    int32_t rc = streamResolveVTableRefChain(&vnode_, &shared_, nullptr, -1,
                                            uids_, nullptr, nullptr, &results_,
                                            0);
    EXPECT_EQ(TSDB_CODE_STREAM_VTB_PRECISION_MISMATCH, rc);
    EXPECT_EQ(nullptr, results_);
    std::swap(columnList_[0], columnList_[1]);
  }
  EXPECT_EQ(6, routeRequests_);
}

TEST_F(VnodeSparseRefResolveTest, RechecksSourceOnAllCachedHop) {
  vnode_.config.tsdbCfg.precision = TSDB_TIME_PRECISION_MICRO;
  dbPrecision_["1.source"] = TSDB_TIME_PRECISION_MICRO;
  dbPrecision_["1.middle"] = TSDB_TIME_PRECISION_MILLI;
  intermediateNextDb_ = "source";
  intermediateTargets_["mid"] = {"leaf", "v"};
  int64_t uid = 2;
  ASSERT_NE(nullptr, taosArrayPush(uids_, &uid));
  for (const char *db : {"source", "middle"}) {
    col_id_t cid = (col_id_t)columnList_.size() + 1;
    auto ref = makePhysicalRef(cid, cid == 1 ? "leaf" : "mid", "v");
    tstrncpy(ref.refDbName, db, sizeof(ref.refDbName));
    columnList_.push_back(ref);
    ASSERT_NE(nullptr, taosArrayPush(cols_, &cid));
  }
  expectResolveRequest({"leaf", "mid"}, {1, 1});
  SStreamTriggerReaderInfo reader{};
  reader.vtbCache = &shared_;
  int32_t rc = streamResolveVTableGroupRefs(&vnode_, &reader, -1, uids_, cols_,
                                           nullptr, &results_);
  EXPECT_EQ(TSDB_CODE_STREAM_VTB_PRECISION_MISMATCH, rc);
  EXPECT_EQ(rc, shared_.terminalError);
  EXPECT_EQ(nullptr, results_);
  EXPECT_EQ(2, routeRequests_);
  EXPECT_EQ(1, resolveRequests_);
}

TEST_F(VnodeSparseRefResolveTest, RechecksCachedSourceAcrossUidBatches) {
  vnode_.config.tsdbCfg.precision = TSDB_TIME_PRECISION_MICRO;
  dbPrecision_["1.source"] = TSDB_TIME_PRECISION_MICRO;
  dbPrecision_["1.middle"] = TSDB_TIME_PRECISION_MILLI;
  intermediateNextDb_ = "source";
  intermediateTargets_["mid"] = {"leaf", "v"};
  int64_t last = STREAM_VTB_RESOLVE_UID_CHUNK + 1;
  for (int64_t uid = 1; uid <= last; ++uid) {
    ASSERT_NE(nullptr, taosArrayPush(uids_, &uid));
  }
  auto direct = makePhysicalRef(1, "leaf", "v");
  auto indirect = makePhysicalRef(1, "mid", "v");
  tstrncpy(direct.refDbName, "source", sizeof(direct.refDbName));
  tstrncpy(indirect.refDbName, "middle", sizeof(indirect.refDbName));
  uidRefs_[1].cols.push_back(direct);
  uidRefs_[last].cols.push_back(indirect);
  expectResolveRequest({"leaf"}, {1});
  expectResolveRequest({"mid"}, {1});
  auto rc = streamResolveVTableRefChain(&vnode_, &shared_, nullptr, -1, uids_,
                                       nullptr, nullptr, &results_, 0);
  EXPECT_EQ(TSDB_CODE_STREAM_VTB_PRECISION_MISMATCH, rc);
  EXPECT_EQ(nullptr, results_);
  EXPECT_EQ(2, routeRequests_);
  EXPECT_EQ(2, resolveRequests_);
}

TEST_F(VnodeSparseRefResolveTest, RouteMemoReusesPrecisionAfterMiss) {
  // The first route is usable even if the memo fails to retain it.
  stub_.set(streamDbRouteMemoPut, failFirstMemoPut);
  vnode_.config.tsdbCfg.precision = TSDB_TIME_PRECISION_MICRO;
  dbPrecision_["1.source"] = TSDB_TIME_PRECISION_MICRO;
  auto ref = makePhysicalRef(1, "leaf", "v");
  tstrncpy(ref.refDbName, "source", sizeof(ref.refDbName));
  int64_t last = STREAM_VTB_RESOLVE_UID_CHUNK + 1;
  for (int64_t uid = 1; uid <= last; ++uid) {
    ASSERT_NE(nullptr, taosArrayPush(uids_, &uid));
  }
  uidRefs_[1].cols.push_back(ref);
  uidRefs_[last].cols.push_back(ref);
  expectResolveRequest({"leaf"}, {1});

  auto rc = streamResolveVTableRefChain(&vnode_, &shared_, nullptr, -1, uids_,
                                       nullptr, nullptr, &results_, 0);
  ASSERT_EQ(TSDB_CODE_SUCCESS, rc);
  EXPECT_NE(nullptr, tSimpleHashGet(results_, &last, sizeof(last)));
  EXPECT_EQ(1, resolveRequests_);
  EXPECT_EQ(2, routeRequests_);
}

TEST_F(VnodeSparseRefResolveTest, RefreshesPrecisionAndIgnoresTagPrecision) {
  vnode_.config.tsdbCfg.precision = TSDB_TIME_PRECISION_MICRO;
  dbPrecision_["1.source"] = TSDB_TIME_PRECISION_MILLI;
  dbPrecision_["1.tags"] = TSDB_TIME_PRECISION_NANO;
  int64_t uid = 1;
  ASSERT_NE(nullptr, taosArrayPush(uids_, &uid));
  column_ = makePhysicalRef(1, "remote", "v");
  columnCount_ = 1;
  tstrncpy(column_.refDbName, "source", sizeof(column_.refDbName));
  tstrncpy(ref_.refDbName, "tags", sizeof(ref_.refDbName));
  auto resolveRefs = [&] {
    expectResolveRequest({"remote", "remote"}, {1, 1});
    return streamResolveVTableRefChain(&vnode_, &shared_, nullptr, -1, uids_,
                                      nullptr, tags_, &results_, 0);
  };
  ASSERT_EQ(0, resolveRefs());
  tSimpleHashCleanup(results_);
  results_ = nullptr;
  dbPrecision_["1.source"] = -1;
  EXPECT_EQ(TSDB_CODE_INVALID_MSG, resolveRefs());
  EXPECT_EQ(nullptr, results_);
  dbPrecision_["1.source"] = TSDB_TIME_PRECISION_NANO;
  EXPECT_EQ(TSDB_CODE_STREAM_VTB_PRECISION_MISMATCH, resolveRefs());
  EXPECT_EQ(nullptr, results_);
}

class VnodeInitialPartitionTest : public VnodeSparseRefResolveTest,
                                  public testing::WithParamInterface<std::tuple<bool, bool>> {
 protected:
  static int32_t listChildren(void *, int64_t, SArray *uids) {
    auto          *self = static_cast<VnodeInitialPartitionTest *>(active_);
    const tb_uid_t candidates[] = {self->dropped_, self->live_, self->nullPath_, self->goneNull_, self->retryNull_};
    return taosArrayAddBatch(uids, candidates, self->reader_.isRollupReader ? 5 : 2) ? 0 : terrno;
  }

  static int32_t readCachedEntry(SMetaReader *r, tb_uid_t uid) {
    auto *self = static_cast<VnodeInitialPartitionTest *>(active_);
    if (uid == self->dropped_) {
      auto &list = self->reader_.tableList;
      EXPECT_NE(nullptr,
                taosHashGet(self->reader_.isRollupReader ? list.rollupPaths : list.partitionInputs, &uid, sizeof(uid)));
      self->metaMissingUid_ = uid;
      ++self->vnode_.state.applied;
      return TSDB_CODE_PAR_TABLE_NOT_EXIST;
    }
    return readEntry(r, uid);
  }

  static void finishInitialList(void *list) {
    auto *self = static_cast<VnodeInitialPartitionTest *>(active_);
    self->stub_.reset(qStreamDestroyTableList);
    qStreamDestroyTableList(list);
    auto *path = taosHashGet(self->reader_.tableList.rollupPaths, &self->goneNull_, sizeof(self->goneNull_));
    ASSERT_NE(nullptr, path);
    EXPECT_EQ(0, taosHashGetValueSize(path));
    ++self->vnode_.state.applied;
    self->goneNullDropped_ = true;
  }

  static int32_t readInitialEntry(SMetaReader *r, tb_uid_t uid) {
    auto *self = static_cast<VnodeInitialPartitionTest *>(active_);
    if (self->goneNullDropped_ && uid == self->goneNull_) return TSDB_CODE_PAR_TABLE_NOT_EXIST;
    return readEntry(r, uid);
  }

  static int32_t readRecheckedEntry(SMetaReader *r, tb_uid_t uid) {
    auto *self = static_cast<VnodeInitialPartitionTest *>(active_);
    if (uid != kStableUid) self->reads_.push_back(uid);
    if (uid == self->retryNull_ && self->readsBeforeRetry_++ == 0) return TSDB_CODE_OUT_OF_MEMORY;
    return readInitialEntry(r, uid);
  }

  void TearDown() override {
    gPullReaderInfo = nullptr;
    blockDataDestroy(static_cast<SSDataBlock *>(reader_.metaBlock));
    qStreamDestroyTableInfo(&reader_.tableList);
    nodesDestroyList(reader_.partitionCols);
    nodesDestroyList(reader_.pRollupTagCols);
    taosHashCleanup(reader_.groupIdMap);
    taosHashCleanup(reader_.pTableMetaCacheTrigger);
    taosHashCleanup(reader_.pTableMetaCacheCalc);
    VnodeSparseRefResolveTest::TearDown();
  }

  SStreamTriggerReaderInfo reader_{};
  const tb_uid_t           dropped_ = 2, live_ = 1, nullPath_ = 3, goneNull_ = 4, retryNull_ = 5;
  bool                     goneNullDropped_ = false;
  int                      readsBeforeRetry_ = 0;
  std::vector<tb_uid_t>    reads_;
};

TEST_P(VnodeInitialPartitionTest, SkippedChildIsAbsentFromConsecutiveRechecks) {
  SStreamReaderTask task{};
  reader_.pTask = &task;
  reader_.isVtableStream = true;
  reader_.isRollupReader = std::get<0>(GetParam());
  reader_.requireLocalVtableRefs = true;
  reader_.tableType = TSDB_SUPER_TABLE;
  reader_.suid = kStableUid;
  reader_.vtbCache = &shared_;
  reader_.groupIdMap = qStreamCreateGroupValueMap(HASH_ENTRY_LOCK);
  ASSERT_NE(nullptr, reader_.groupIdMap);
  SColumnNode *code = nullptr;
  ASSERT_EQ(0, nodesMakeNode(QUERY_NODE_COLUMN, reinterpret_cast<SNode **>(&code)));
  code->colId = kTagCid;
  code->colType = COLUMN_TYPE_TAG;
  if (reader_.isRollupReader) {
    // Both non-NULL children reference the same valid path. Drop one NULL child after all paths were recorded.
    stub_.set(qStreamDestroyTableList, finishInitialList);
    stub_.set(metaReaderGetTableEntryByUid, readInitialEntry);
    extraRemoteUid_ = dropped_;
    rollupPath_ = "north.east";
    schema_.type = TSDB_DATA_TYPE_VARCHAR;
    schema_.bytes = 64;
    taosMemoryFreeClear(literal_);
    ASSERT_EQ(0, nodesListMakeAppend(&reader_.pRollupTagCols, reinterpret_cast<SNode *>(code)));
  } else {
    emptyChunks_ = 1;
    SFunctionNode *abs = nullptr;
    ASSERT_EQ(0, nodesMakeNode(QUERY_NODE_FUNCTION, reinterpret_cast<SNode **>(&abs)));
    ASSERT_EQ(0, nodesListMakeAppend(&reader_.partitionCols, reinterpret_cast<SNode *>(abs)));
    ASSERT_EQ(0, nodesListMakeAppend(&abs->pParameterList, reinterpret_cast<SNode *>(code)));
    tstrncpy(abs->functionName, "abs", sizeof(abs->functionName));
    abs->funcId = fmGetFuncId("abs");
    abs->funcType = FUNCTION_TYPE_ABS;
    abs->node.resType.type = schema_.type;
    abs->node.resType.bytes = schema_.bytes;
  }
  code->node.resType.type = schema_.type;
  code->node.resType.bytes = schema_.bytes;

  // Request a cached pseudo-column on just one side to exercise both admission checks.
  tExprNode name{};
  name._function.functionId = fmGetFuncId("tbname");
  name._function.functionType = FUNCTION_TYPE_TBNAME;
  SExprInfo cached{};
  cached.pExpr = &name;
  const bool trigger = std::get<1>(GetParam());
  (trigger ? reader_.pExprInfoTriggerTag : reader_.pExprInfoCalcTag) = &cached;
  (trigger ? reader_.numOfExprTriggerTag : reader_.numOfExprCalcTag) = 1;
  auto &cache = trigger ? reader_.pTableMetaCacheTrigger : reader_.pTableMetaCacheCalc;
  cache = taosHashInit(2, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT), true, HASH_NO_LOCK);
  ASSERT_NE(nullptr, cache);
  taosHashSetFreeFp(cache, [](void *p) { taosArrayDestroyP(*static_cast<SArray **>(p), taosMemFree); });

  stub_.set(syncIsReadyForRead, readyForStreamRead);
  stub_.set(qStreamGetReaderInfo, getPullReaderInfo);
  stub_.set(tmsgSendRsp, capturePullResponse);
  stub_.set(vnodeGetCtbIdList, listChildren);
  stub_.set(metaGetTableTagsByUidsVersion, +[](void *, int64_t, SArray *, int64_t, int64_t) { return 0; });
  stub_.set(
      metaReaderGetTableEntryByVersionUid, +[](SMetaReader *r, int64_t, tb_uid_t uid) { return readEntry(r, uid); });
  stub_.set(metaReaderGetTableEntryByUidCache, readCachedEntry);
  gPullReaderInfo = &reader_;
  SSTriggerPullRequestUnion req{};
  req.base.type = STRIGGER_PULL_VTABLE_INFO;
  req.virTableInfoReq.ver = -1;
  req.virTableInfoReq.fetchAllTable = true;
  const col_id_t ts = PRIMARYKEY_TIMESTAMP_COL_ID;
  ASSERT_NE(nullptr, taosArrayPush(cols_, &ts));
  req.virTableInfoReq.cids = cols_;
  ASSERT_EQ(0, dispatchPull(&vnode_, req));
  ASSERT_EQ(dropped_, metaMissingUid_);
  ASSERT_EQ(reader_.isRollupReader ? 2 : 1, reader_.tableList.version);
  ASSERT_EQ(reader_.isRollupReader ? 2 : 1, taosArrayGetSize(reader_.tableList.pTableList));
  ASSERT_NE(nullptr, tSimpleHashGet(shared_.uid2Result, &live_, sizeof(live_)));

  SWal wal{};
  wal.vers.lastVer = reader_.tableList.version;
  vnode_.pWal = &wal;
  SSTriggerPullRequestUnion walReq{};
  walReq.base.type = STRIGGER_PULL_WAL_META_NEW;
  walReq.walMetaNewReq.lastVer = wal.vers.lastVer + 1;
  walReq.walMetaNewReq.ctime = INT64_MAX;
  stub_.set(metaReaderGetTableEntryByUid, readRecheckedEntry);
  for (int round = 0; round < 2; ++round) {
    SCOPED_TRACE(round);
    reads_.clear();
    shared_.lastCheckMs = 0;
    ASSERT_EQ(0, dispatchPull(&vnode_, walReq));
    EXPECT_EQ(TSDB_CODE_STREAM_NO_DATA, gPullResponseCode);
    std::vector<tb_uid_t> expected{live_};
    if (reader_.isRollupReader) {
      expected.push_back(nullPath_);
      if (round == 0) expected.push_back(goneNull_);
      expected.push_back(retryNull_);
    }
    std::sort(reads_.begin(), reads_.end());
    EXPECT_EQ(expected, reads_);
  }
}

INSTANTIATE_TEST_SUITE_P(TagCache, VnodeInitialPartitionTest, testing::Combine(testing::Bool(), testing::Bool()));

TEST_F(VnodeSparseRefResolveTest, FirstVTableInfoRejectsRollupPathChangedSinceRegistration) {
  SStreamReaderTask        task{};
  SStreamTriggerReaderInfo reader{};
  reader.pTask = &task;
  reader.isVtableStream = true;
  reader.isRollupReader = true;
  reader.requireLocalVtableRefs = true;
  reader.suid = kStableUid;
  reader.tableType = TSDB_SUPER_TABLE;
  reader.vtbCache = &shared_;
  reader.groupIdMap = taosHashInit(2, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT), false, HASH_NO_LOCK);
  ASSERT_NE(nullptr, reader.groupIdMap);
  taosHashSetFreeFp(
      reader.groupIdMap, +[](void *p) { taosArrayDestroyEx(*static_cast<SArray **>(p), tDestroySStreamGroupValue); });
  schema_.type = TSDB_DATA_TYPE_VARCHAR;
  schema_.bytes = 64;
  SColumnNode *col = nullptr;
  ASSERT_EQ(0, nodesMakeNode(QUERY_NODE_COLUMN, reinterpret_cast<SNode **>(&col)));
  col->colId = kTagCid;
  col->colType = COLUMN_TYPE_TAG;
  col->node.resType.type = schema_.type;
  col->node.resType.bytes = schema_.bytes;
  ASSERT_EQ(0, nodesListMakeAppend(&reader.pRollupTagCols, reinterpret_cast<SNode *>(col)));
  stub_.set(syncIsReadyForRead, readyForStreamRead);
  stub_.set(qStreamGetReaderInfo, getPullReaderInfo);
  stub_.set(tmsgSendRsp, capturePullResponse);
  stub_.set(
      qStreamCreateTableListForReader,
      +[](void *, uint64_t, uint64_t, int8_t, SNodeList *, bool, SNode *, SNode *, SStorageAPI *, void **list,
          SHashObj *, SHashObj *) -> int32_t {
        STableKeyInfo candidate{};
        candidate.uid = 1;
        SArray *tables = taosArrayInit(1, sizeof(candidate));
        *list = tables;
        return taosArrayPush(tables, &candidate) ? 0 : terrno;
      });
  stub_.set(qStreamGetTableListArray, +[](void *list) { return static_cast<SArray *>(list); });
  stub_.set(qStreamDestroyTableList, +[](void *list) { taosArrayDestroy(static_cast<SArray *>(list)); });
  stub_.set(
      metaReaderGetTableEntryByVersionUid,
      +[](SMetaReader *meta, int64_t, tb_uid_t uid) { return readEntry(meta, uid); });
  gPullReaderInfo = &reader;
  SSTriggerPullRequestUnion request{};
  request.base.type = STRIGGER_PULL_VTABLE_INFO;
  request.virTableInfoReq.ver = -1;
  request.virTableInfoReq.fetchAllTable = true;
  request.virTableInfoReq.cids = cols_;
  col_id_t ts = PRIMARYKEY_TIMESTAMP_COL_ID;
  ASSERT_NE(nullptr, taosArrayPush(cols_, &ts));

  // The same remote tag returns north.east at registration and south at the first metadata pull.
  rollupPath_ = "south";
  EXPECT_EQ(TSDB_CODE_STREAM_VTB_TAG_CHANGED, dispatchPull(&vnode_, request));
  EXPECT_EQ(2, resolveRequests_);
  EXPECT_EQ(2, taosHashGetSize(reader.groupIdMap));
  EXPECT_FALSE(reader.vTableReady);
  EXPECT_FALSE(shared_.valid);
  EXPECT_EQ(0, tSimpleHashGetSize(shared_.uid2Result));

  rollupPath_ = "north.east";
  EXPECT_EQ(0, dispatchPull(&vnode_, request));
  EXPECT_TRUE(shared_.valid);
  EXPECT_EQ(1, tSimpleHashGetSize(shared_.uid2Result));
  gPullReaderInfo = nullptr;
  qStreamDestroyTableInfo(&reader.tableList);
  taosHashCleanup(reader.groupIdMap);
  nodesDestroyList(reader.pRollupTagCols);
}

TEST_F(VnodeSparseRefResolveTest, RollupCachesOnlyMembersAcrossPullsAndRechecks) {
  SStreamTriggerReaderInfo reader{};
  reader.requireLocalVtableRefs = true;
  reader.isRollupReader = true;
  reader.tableType = TSDB_SUPER_TABLE;
  reader.tableList.uIdMapMode = UIDMAP_MULTI;
  reader.vtbCache = &shared_;
  SColumnNode col{};
  col.node.type = QUERY_NODE_COLUMN;
  col.colType = COLUMN_TYPE_TAG;
  col.colId = kTagCid;
  col.node.resType.type = TSDB_DATA_TYPE_VARCHAR;
  ASSERT_EQ(0, nodesListMakeAppend(&reader.pRollupTagCols, reinterpret_cast<SNode *>(&col)));
  const int64_t member = 1, candidate = 2;
  const char    path[] = "north.east";
  rollupPath_ = path;
  schema_.type = TSDB_DATA_TYPE_VARCHAR;
  taosMemoryFreeClear(literal_);  // The candidate has no literal path TAG.
  columnCount_ = 1;
  column_.id = 3;
  ASSERT_EQ(0, qStreamSetTableList(&reader.tableList, member, 42));
  auto *paths = taosHashInit(2, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT), true, HASH_NO_LOCK);
  ASSERT_NE(nullptr, paths);
  reader.tableList.rollupPaths = paths;
  ASSERT_EQ(0, taosHashPut(paths, &member, sizeof(member), path, sizeof(path) - 1));
  ASSERT_EQ(0, taosHashPut(paths, &candidate, sizeof(candidate), "", 0));
  ASSERT_NE(nullptr, taosArrayPush(uids_, &candidate));

  auto pull = [&](SArray *uids, size_t members) {
    SSHashObj *resolved = nullptr;
    ASSERT_EQ(0, streamResolveVTableGroupRefs(&vnode_, &reader, -1, uids, nullptr, tags_, &resolved));
    SArray *tables = taosArrayInit(1, sizeof(STableKeyInfo));
    ASSERT_NE(nullptr, tables);
    EXPECT_EQ(0, streamCollectVTableGroups(&reader, uids, resolved, tables));
    EXPECT_EQ(members, taosArrayGetSize(tables));
    EXPECT_EQ(0, streamCacheCommitResolved(
                     &reader, uids ? -1 : static_cast<int32_t>(taosArrayGetSize(reader.tableList.pTableList)), nullptr,
                     tags_, &resolved, 0));
    taosArrayDestroy(tables);
    tSimpleHashCleanup(resolved);
  };
  auto recheck = [&]() {
    shared_.lastCheckMs = 0;
    SSTriggerWalNewRsp rsp{};
    EXPECT_EQ(0, streamMaybeRecheckVTableCache(&vnode_, &reader, 1, &rsp));
    EXPECT_EQ(0, rsp.totalRows);
    blockDataDestroy(static_cast<SSDataBlock *>(rsp.tableBlock));
  };

  pull(nullptr, 1);
  auto **cached = static_cast<SVTableResolveResult **>(tSimpleHashGet(shared_.uid2Result, &member, sizeof(member)));
  ASSERT_NE(nullptr, cached);
  EXPECT_EQ(1, tSimpleHashGetSize((*cached)->colMap));
  EXPECT_EQ(1, tSimpleHashGetSize(shared_.uid2Result));
  pull(uids_, 0);
  EXPECT_EQ(nullptr, tSimpleHashGet(shared_.uid2Result, &candidate, sizeof(candidate)));
  recheck();
  EXPECT_EQ(1, tSimpleHashGetSize(shared_.uid2Result));
  ASSERT_EQ(0, taosHashRemove(paths, &candidate, sizeof(candidate)));
  recheck();
  EXPECT_EQ(1, tSimpleHashGetSize(shared_.uid2Result));
  EXPECT_NE(nullptr, tSimpleHashGet(shared_.uid2Result, &member, sizeof(member)));

  // Losing the last prefix must evict the member's previous columns without publishing a column change.
  ASSERT_EQ(0, qStreamRemoveTableList(&reader.tableList, member));
  recheck();
  EXPECT_EQ(0, tSimpleHashGetSize(shared_.uid2Result));
  taosArrayClear(uids_);
  ASSERT_NE(nullptr, taosArrayPush(uids_, &member));
  ASSERT_EQ(0, qStreamSetTableList(&reader.tableList, member, 42));
  pull(uids_, 1);
  EXPECT_NE(nullptr, tSimpleHashGet(shared_.uid2Result, &member, sizeof(member)));
  ASSERT_EQ(0, qStreamRemoveTableList(&reader.tableList, member));
  pull(uids_, 0);
  EXPECT_EQ(0, tSimpleHashGetSize(shared_.uid2Result));

  qStreamDestroyTableInfo(&reader.tableList);
  nodesClearList(reader.pRollupTagCols);
}

enum class PartitionCall { IntUdf, VarcharUdf, Sleep };

class VnodePartitionCallTest : public VnodeSparseRefResolveTest, public testing::WithParamInterface<PartitionCall> {
 protected:
  static VnodePartitionCallTest *self() { return static_cast<VnodePartitionCallTest *>(active_); }

  static int32_t readCallEntry(SMetaReader *r, tb_uid_t uid) {
    int32_t code = readEntry(r, uid);
    if (!code && uid == kStableUid) {
      r->me.stbEntry.schemaTag.nCols = 2;
      r->me.stbEntry.schemaTag.pSchema = self()->tagSchema_;
    } else if (!code && uid == 3) {
      r->me.ctbEntry.pTags = reinterpret_cast<uint8_t *>(self()->secondTags_);
    }
    return code;
  }

  static int32_t countUdf(char *name, SScalarParam *args, int32_t count, SScalarParam *out) {
    EXPECT_STREQ("udf1", name);
    bool varchar = GetParam() == PartitionCall::VarcharUdf;
    EXPECT_EQ(varchar ? 3 : 1, count);
    const int rows = args[0].numOfRows;
    EXPECT_EQ(varchar && !self()->calls_ ? 2 : 1, rows);
    if (varchar) {
      EXPECT_EQ(1, args[1].numOfRows);
      const char *rule = colDataGetData(args[1].columnData, 0);
      EXPECT_EQ(self()->rule_, std::string(varDataVal(rule), varDataLen(rule)));
      EXPECT_EQ(rows, args[2].numOfRows);
    }
    ++self()->calls_;
    out->columnData = static_cast<SColumnInfoData *>(taosMemoryCalloc(1, sizeof(SColumnInfoData)));
    if (!out->columnData) return terrno;
    out->colAlloced = true;
    out->numOfRows = rows;
    *out->columnData =
        createColumnInfoData(varchar ? TSDB_DATA_TYPE_VARCHAR : TSDB_DATA_TYPE_INT, varchar ? 64 : sizeof(int32_t), 0);
    int32_t code = colInfoDataEnsureCapacity(out->columnData, rows, true);
    if (code) return code;
    if (varchar) {
      // CRC32 in the parent expression consumes the full variable-width return value.
      const char value[] = "registered scalar result";
      for (int row = 0; row < rows; ++row) {
        char *arg = colDataIsNull_s(args[0].columnData, row) ? nullptr : colDataGetData(args[0].columnData, row);
        if (arg && varDataLen(arg) == 4 && memcmp(varDataVal(arg), "null", 4) == 0) {
          colDataSetNULL(out->columnData, row);
        } else {
          code = varColSetVarData(out->columnData, row, value, sizeof(value) - 1, false);
          if (code) return code;
        }
      }
      return 0;
    }
    int32_t value = 42;
    return colDataSetVal(out->columnData, 0, reinterpret_cast<char *>(&value), false);
  }

  static int32_t countSleep(SScalarParam *args, int32_t count, SScalarParam *out) {
    EXPECT_EQ(1, count);
    EXPECT_EQ(1, args[0].numOfRows);
    ++self()->calls_;
    out->numOfRows = 1;
    int32_t zero = 0;
    return colDataSetVal(out->columnData, 0, reinterpret_cast<char *>(&zero), false);
  }

  static SNode *function(const char *name, std::initializer_list<SNode *> args) {
    SFunctionNode *fn = nullptr;
    EXPECT_EQ(0, nodesMakeNode(QUERY_NODE_FUNCTION, reinterpret_cast<SNode **>(&fn)));
    tstrncpy(fn->functionName, name, sizeof(fn->functionName));
    for (SNode *arg : args) EXPECT_EQ(0, nodesListMakeStrictAppend(&fn->pParameterList, arg));
    if (strcmp(name, "udf1") == 0) {
      fn->funcId = FUNC_SCALAR_UDF_ID;
      fn->funcType = FUNCTION_TYPE_UDF;
      fn->node.resType.type = GetParam() == PartitionCall::VarcharUdf ? TSDB_DATA_TYPE_VARCHAR : TSDB_DATA_TYPE_INT;
      fn->node.resType.bytes = GetParam() == PartitionCall::VarcharUdf ? 64 : sizeof(int32_t);
    } else {
      EXPECT_EQ(0, fmGetFuncInfo(fn, nullptr, 0));
    }
    return reinterpret_cast<SNode *>(fn);
  }

  SNode *column(size_t i) {
    SColumnNode *col = nullptr;
    EXPECT_EQ(0, nodesMakeNode(QUERY_NODE_COLUMN, reinterpret_cast<SNode **>(&col)));
    col->colType = COLUMN_TYPE_TAG;
    col->colId = tagSchema_[i].colId;
    col->node.resType.type = tagSchema_[i].type;
    col->node.resType.bytes = tagSchema_[i].bytes;
    return reinterpret_cast<SNode *>(col);
  }

  void SetUp() override {
    VnodeSparseRefResolveTest::SetUp();
    tagSchema_[0] = schema_;
    tagSchema_[0].type = TSDB_DATA_TYPE_VARCHAR;
    tagSchema_[0].bytes = 64;
    tstrncpy(tagSchema_[0].name, "code", sizeof(tagSchema_[0].name));
    tagSchema_[1] = schema_;
    ++tagSchema_[1].colId;
    tstrncpy(tagSchema_[1].name, "peer", sizeof(tagSchema_[1].name));

    SOperatorNode *sum = nullptr;
    ASSERT_EQ(0, nodesMakeNode(QUERY_NODE_OPERATOR, reinterpret_cast<SNode **>(&sum)));
    ASSERT_EQ(0, nodesListMakeStrictAppend(&reader_.partitionCols, reinterpret_cast<SNode *>(sum)));
    sum->opType = OP_TYPE_ADD;
    sum->node.resType.type = TSDB_DATA_TYPE_DOUBLE;
    sum->node.resType.bytes = sizeof(double);
    sum->pRight = function("abs", {column(1)});
    if (GetParam() == PartitionCall::Sleep) {
      sum->pLeft = function("sleep", {function("length", {column(0)})});
    } else if (GetParam() == PartitionCall::VarcharUdf) {
      SValueNode *constant = nullptr;
      ASSERT_EQ(0, nodesMakeValueNodeFromString(&rule_[0], &constant));
      sum->pLeft = function(
          "crc32", {function("udf1", {column(0), reinterpret_cast<SNode *>(constant), function("abs", {column(1)})})});
    } else {
      sum->pLeft = function("udf1", {column(0)});
    }

    reader_.pTask = &task_;
    reader_.suid = kStableUid;
    reader_.isVtableStream = true;
    reader_.requireLocalVtableRefs = true;
    reader_.tableType = TSDB_SUPER_TABLE;
    reader_.vtbCache = &shared_;
    reader_.groupIdMap = qStreamCreateGroupValueMap(HASH_ENTRY_LOCK);
    ASSERT_NE(nullptr, reader_.groupIdMap);
    stub_.set(callUdfScalarFunc, countUdf);
    stub_.set(sleepFunction, countSleep);
    stub_.set(syncIsReadyForRead, readyForStreamRead);
    stub_.set(qStreamGetReaderInfo, getPullReaderInfo);
    stub_.set(tmsgSendRsp, capturePullResponse);
    stub_.set(
        vnodeGetCtbIdList, +[](void *, int64_t, SArray *uids) -> int32_t {
          const tb_uid_t children[] = {2, 3};  // Both TAGs are local literals.
          return taosArrayAddBatch(uids, children, self()->secondTags_ ? 2 : 1) ? 0 : terrno;
        });
    stub_.set(metaGetTableTagsByUidsVersion, +[](void *, int64_t, SArray *, int64_t, int64_t) { return 0; });
    stub_.set(metaReaderGetTableEntryByUid, readCallEntry);
    stub_.set(
        metaReaderGetTableEntryByVersionUid,
        +[](SMetaReader *r, int64_t, tb_uid_t uid) { return readCallEntry(r, uid); });
    gPullReaderInfo = &reader_;
  }

  void TearDown() override {
    gPullReaderInfo = nullptr;
    qStreamDestroyTableInfo(&reader_.tableList);
    taosHashCleanup(reader_.groupIdMap);
    nodesDestroyList(reader_.partitionCols);
    taosMemoryFree(secondTags_);
    VnodeSparseRefResolveTest::TearDown();
  }

  void setTags(const char *code, int32_t peer, tb_uid_t uid = 2) {
    SArray *tags = taosArrayInit(2, sizeof(STagVal));
    ASSERT_NE(nullptr, tags);
    STagVal val{};
    if (code) {
      val.cid = tagSchema_[0].colId;
      val.type = TSDB_DATA_TYPE_VARCHAR;
      val.pData = reinterpret_cast<uint8_t *>(const_cast<char *>(code));
      val.nData = strlen(code);
      ASSERT_NE(nullptr, taosArrayPush(tags, &val));
    }
    val.cid = tagSchema_[1].colId;
    val.type = TSDB_DATA_TYPE_INT;
    val.i64 = peer;
    ASSERT_NE(nullptr, taosArrayPush(tags, &val));
    STag *&dest = uid == 2 ? literal_ : secondTags_;
    taosMemoryFreeClear(dest);
    ASSERT_EQ(0, tTagNew(tags, 1, false, &dest));
    taosArrayDestroy(tags);
  }

  void registerTable() {
    SSTriggerPullRequestUnion req{};
    req.base.type = STRIGGER_PULL_VTABLE_INFO;
    req.virTableInfoReq.ver = -1;
    req.virTableInfoReq.fetchAllTable = true;
    const col_id_t ts = PRIMARYKEY_TIMESTAMP_COL_ID;
    ASSERT_NE(nullptr, taosArrayPush(cols_, &ts));
    req.virTableInfoReq.cids = cols_;
    ASSERT_EQ(0, dispatchPull(&vnode_, req));
    ASSERT_TRUE(shared_.valid);
    ASSERT_EQ(secondTags_ ? 2 : 1, taosArrayGetSize(reader_.tableList.pTableList));
    ASSERT_EQ(1, calls_);
    if (secondTags_) {
      for (tb_uid_t uid : {2, 3}) {
        uint64_t gid = qStreamGetGroupIdFromOrigin(&reader_, uid);
        auto   **group = static_cast<SArray **>(taosHashGet(reader_.groupIdMap, &gid, sizeof(gid)));
        ASSERT_NE(nullptr, group);
        auto *key = static_cast<SStreamGroupValue *>(taosArrayGet(*group, 0));
        ASSERT_NE(nullptr, key);
        ASSERT_EQ(uid == 3, key->isNull);
        if (uid == 2) {
          double value;
          memcpy(&value, &key->data.val, sizeof(value));
          EXPECT_EQ(1909674697.0 + 4, value);  // CRC32("registered scalar result") + ABS(peer)
        }
      }
    }
  }

  void checkSavedArgs(tb_uid_t uid, bool latest) {
    SCOPED_TRACE(testing::Message() << "uid=" << uid << ", latest=" << latest);
    auto *inputs =
        static_cast<SStreamPartitionInputs *>(taosHashGet(reader_.tableList.partitionInputs, &uid, sizeof(uid)));
    ASSERT_NE(nullptr, inputs);
    ASSERT_EQ(1, taosArrayGetSize(inputs->samples));
    auto   *sample = static_cast<SStreamPartitionSample *>(taosArrayGet(inputs->samples, 0));
    SArray *call = latest ? sample->lastCall : sample->call;
    ASSERT_NE(nullptr, call);
    EXPECT_EQ(3, taosArrayGetSize(call));  // result, code, ABS(peer)
    for (size_t i = 1; i < taosArrayGetSize(call); ++i) {
      auto *cell = static_cast<SColumnInfoData *>(taosArrayGet(call, i));
      EXPECT_LT(colDataGetRowLength(cell, 0), rule_.size());
    }
  }

  void recheck(const char *code, int32_t peer, int expectedCalls, int32_t expectedResult = 0) {
    SCOPED_TRACE(testing::Message() << "code=" << (code ? code : "NULL") << ", peer=" << peer);
    setTags(code, peer);
    shared_.lastCheckMs = 0;
    int before = calls_;
    EXPECT_EQ(expectedResult, streamMaybeRecheckVTableCache(&vnode_, &reader_, ++vnode_.state.applied, nullptr));
    EXPECT_EQ(expectedCalls, calls_ - before);
  }

  SStreamReaderTask        task_{};
  SStreamTriggerReaderInfo reader_{};
  SSchema                  tagSchema_[2]{};
  int                      calls_ = 0;
  STag                    *secondTags_ = nullptr;
  std::string              rule_ = std::string(4096, 'r');
};

TEST_P(VnodePartitionCallTest, ReusesResultsOnlyForUnchangedCallArguments) {
  setTags("", 4);
  if (GetParam() == PartitionCall::VarcharUdf) setTags("null", 4, 3);
  ASSERT_NO_FATAL_FAILURE(registerTable());
  if (secondTags_) {
    checkSavedArgs(2, false);
    checkSavedArgs(3, false);
    setTags("null", -4, 3);
  }
  recheck("", -4, 0);
  recheck("bbb", -4, 1);
  if (secondTags_) checkSavedArgs(2, true);
  recheck("bbb", 4, 0);
  // LENGTH('bbb') and LENGTH('ccc') give SLEEP the same argument.
  recheck("ccc", -4, GetParam() == PartitionCall::Sleep ? 0 : 1);
  recheck(nullptr, -4, 1);
  recheck(nullptr, 4, 0);
  recheck("", -4, 0);  // The registered call already supplied this result.
  // The second UDF argument is ABS(peer). Only that UDF gets a changed argument here.
  recheck("", -5, GetParam() == PartitionCall::VarcharUdf ? 1 : 0, TSDB_CODE_STREAM_VTB_TAG_CHANGED);
}

INSTANTIATE_TEST_SUITE_P(Scalar, VnodePartitionCallTest,
                         testing::Values(PartitionCall::IntUdf, PartitionCall::VarcharUdf, PartitionCall::Sleep));

TEST_F(VnodeSparseRefResolveTest, VTableInfoChecksRegisteredPartitionValueOnPartialPull) {
  SStreamTriggerReaderInfo reader{};
  reader.requireLocalVtableRefs = true;
  reader.vtbCache = &shared_;
  SColumnNode col{};
  col.node.type = QUERY_NODE_COLUMN;
  col.colType = COLUMN_TYPE_TAG;
  col.colId = kTagCid;
  col.node.resType.type = TSDB_DATA_TYPE_INT;
  col.node.resType.bytes = sizeof(int32_t);
  ASSERT_EQ(0, nodesListMakeAppend(&reader.partitionCols, reinterpret_cast<SNode *>(&col)));
  const uint64_t gid = 123;
  ASSERT_EQ(0, qStreamSetTableList(&reader.tableList, 1, gid));
  reader.groupIdMap = taosHashInit(1, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT), false, HASH_NO_LOCK);
  SArray *registered = taosArrayInit(1, sizeof(SStreamGroupValue));
  auto   *value = static_cast<SStreamGroupValue *>(taosArrayReserve(registered, 1));
  ASSERT_NE(nullptr, value);
  value->data.type = TSDB_DATA_TYPE_INT;
  value->data.val = 7;
  ASSERT_EQ(0, taosHashPut(reader.groupIdMap, &gid, sizeof(gid), &registered, sizeof(registered)));
  resolve(1, true);  // uid 1 now resolves to 42.
  SArray *tables = taosArrayInit(1, sizeof(STableKeyInfo));
  ASSERT_NE(nullptr, tables);
  EXPECT_EQ(TSDB_CODE_STREAM_VTB_TAG_CHANGED, streamCollectVTableGroups(&reader, uids_, results_, tables));
  EXPECT_EQ(0u, taosArrayGetSize(tables));

  value->data.val = 42;
  EXPECT_EQ(0, streamCollectVTableGroups(&reader, uids_, results_, tables));
  EXPECT_EQ(1u, taosArrayGetSize(tables));
  if (taosArrayGetSize(tables) == 1) {
    EXPECT_EQ(gid, static_cast<STableKeyInfo *>(taosArrayGet(tables, 0))->groupId);
  }
  ASSERT_EQ(0, streamCacheCommitResolved(&reader, -1, cols_, tags_, &results_, 0));
  tSimpleHashCleanup(results_);
  results_ = nullptr;
  ASSERT_EQ(0, qStreamRemoveTableListAtVersion(&reader.tableList, 1, 10));
  ASSERT_EQ(0, qStreamSetTableList(&reader.tableList, 1, gid));
  value->data.val = 7;
  ASSERT_EQ(0, streamResolveVTableRefChain(&vnode_, &shared_, nullptr, -1, uids_, cols_, tags_, &results_, 0));
  taosArrayClear(tables);
  EXPECT_EQ(TSDB_CODE_STREAM_VTB_TAG_CHANGED, streamCollectVTableGroups(&reader, uids_, results_, tables));
  EXPECT_EQ(0u, taosArrayGetSize(tables));
  taosArrayDestroy(tables);
  taosArrayDestroy(registered);
  taosHashCleanup(reader.groupIdMap);
  qStreamDestroyTableInfo(&reader.tableList);
  nodesClearList(reader.partitionCols);
}

TEST_F(VnodeSparseRefResolveTest, TimeAlignTimestampUnionRechecksAddedAndReplacedChildColumns) {
  SStreamTriggerReaderInfo reader{};
  reader.requireLocalVtableRefs = true;
  reader.tableType = TSDB_SUPER_TABLE;
  reader.vtbCache = &shared_;
  SStreamTableKeyInfo key{};
  key.uid = 2;
  auto *pKey = &key;
  reader.tableList.pTableList = taosArrayInit(1, sizeof(pKey));
  ASSERT_NE(nullptr, reader.tableList.pTableList);
  ASSERT_NE(nullptr, taosArrayPush(reader.tableList.pTableList, &pKey));
  ASSERT_NE(nullptr, taosArrayPush(uids_, &key.uid));
  ASSERT_EQ(TSDB_CODE_SUCCESS,
            streamResolveVTableRefChain(&vnode_, &shared_, &reader, -1, uids_, nullptr, nullptr, &results_, 0));
  const int64_t generation = 17;
  ASSERT_EQ(TSDB_CODE_SUCCESS, streamCacheCommitResolved(&reader, 1, nullptr, nullptr, &results_, generation));
  EXPECT_EQ(generation, shared_.genFloorSeen);

  auto recheck = [&](int32_t expectedRows) {
    shared_.lastCheckMs = 0;
    SSTriggerWalNewRsp rsp{};
    EXPECT_EQ(TSDB_CODE_SUCCESS, streamMaybeRecheckVTableCache(&vnode_, &reader, 1, &rsp));
    EXPECT_EQ(expectedRows, rsp.totalRows);
    blockDataDestroy(static_cast<SSDataBlock *>(rsp.tableBlock));
  };
  recheck(0);
  columnCount_ = 1;
  column_.id = 3;
  column_.hasRef = false;
  recheck(1);
  recheck(0);
  column_.id = 4;
  recheck(1);
  columnCount_ = 0;
  recheck(1);
  recheck(0);
  taosArrayDestroy(reader.tableList.pTableList);
}

namespace {
std::string missingSourceLog;
void        captureMissingSourceLog(const char *, int32_t, int32_t, const char *format, ...) {
  if (!strstr(format, "TIME_ALIGN virtual table")) return;
  char    buffer[2048];
  va_list args;
  va_start(args, format);
  vsnprintf(buffer, sizeof(buffer), format, args);
  va_end(args);
  missingSourceLog = buffer;
}
}  // namespace

TEST_F(VnodeSparseRefResolveTest, TimeAlignFailsUsedMissingSourceAndOrdinaryResolverKeepsPartialResults) {
  SStreamTriggerReaderInfo reader{};
  reader.requireLocalVtableRefs = true;
  int64_t uid = 2;
  ASSERT_NE(nullptr, taosArrayPush(uids_, &uid));
  columnCount_ = 1;
  column_ = ref_;
  ASSERT_NE(nullptr, taosArrayPush(cols_, &column_.id));
  itemError_ = TSDB_CODE_STREAM_VTB_REF_TABLE_NOT_EXIST;
  dataSchema_.colId = column_.id;
  tstrncpy(dataSchema_.name, "pressure", sizeof(dataSchema_.name));
  missingSourceLog.clear();
  stub_.set(taosPrintLog, captureMissingSourceLog);

  EXPECT_EQ(itemError_,
            streamResolveVTableRefChain(&vnode_, &shared_, &reader, -1, uids_, cols_, nullptr, &results_, 0));
  EXPECT_EQ(nullptr, results_);
  EXPECT_NE(std::string::npos, missingSourceLog.find("virtual table mill1"));
  EXPECT_NE(std::string::npos, missingSourceLog.find("column=pressure"));
  EXPECT_NE(std::string::npos, missingSourceLog.find("source=db.remote.tag"));
  reader.requireLocalVtableRefs = false;
  EXPECT_EQ(TSDB_CODE_SUCCESS,
            streamResolveVTableRefChain(&vnode_, &shared_, &reader, -1, uids_, cols_, nullptr, &results_, 0));
  EXPECT_NE(nullptr, results_);
}

TEST_F(VnodeSparseRefResolveTest, PhysicalIdentityChangeRequiresRedeploy) {
  taosArrayClear(tags_);
  columnCount_ = 1;
  column_ = SColRef{};
  column_.id = 1;
  column_.hasRef = true;
  tstrncpy(column_.refDbName, "db", sizeof(column_.refDbName));
  tstrncpy(column_.refTableName, "remote", sizeof(column_.refTableName));
  tstrncpy(column_.refColName, "pressure", sizeof(column_.refColName));
  col_id_t cid = column_.id;
  ASSERT_NE(nullptr, taosArrayPush(cols_, &cid));
  int64_t uid = 2;
  ASSERT_NE(nullptr, taosArrayPush(uids_, &uid));
  physicalUid_ = 101;

  ASSERT_EQ(TSDB_CODE_SUCCESS,
            streamResolveVTableRefChain(&vnode_, &shared_, nullptr, -1, uids_, cols_, tags_, &results_, 0));
  ASSERT_NE(nullptr, results_);

  SStreamTriggerReaderInfo reader = {};
  reader.vtbCache = &shared_;
  ASSERT_EQ(TSDB_CODE_SUCCESS, streamCacheCommitResolved(&reader, -1, cols_, tags_, &results_, 0));

  SVTableResolveResult **ppRes =
      static_cast<SVTableResolveResult **>(tSimpleHashGet(shared_.uid2Result, &uid, sizeof(uid)));
  ASSERT_NE(nullptr, ppRes);
  ASSERT_NE(nullptr, *ppRes);
  SColResolveItem **ppItem =
      static_cast<SColResolveItem **>(tSimpleHashGet((*ppRes)->colMap, &cid, sizeof(cid)));
  ASSERT_NE(nullptr, ppItem);
  ASSERT_NE(nullptr, *ppItem);
  ASSERT_EQ(101, (*ppItem)->physicalUid);

  physicalUid_ = 202;
  taosArrayClear(shared_.uidSlice);
  int64_t skip = 0;
  ASSERT_NE(nullptr, taosArrayPush(shared_.uidSlice, &skip));
  ASSERT_NE(nullptr, taosArrayPush(shared_.uidSlice, &uid));
  shared_.sliceCursor = 1;
  shared_.lastCheckMs = 0;

  SSTriggerWalNewRsp rsp = {};
  EXPECT_EQ(TSDB_CODE_STREAM_VTABLE_NEED_REDEPLOY, streamMaybeRecheckVTableCache(&vnode_, &reader, 2, &rsp));
  EXPECT_EQ(0, rsp.totalRows);

  ppRes = static_cast<SVTableResolveResult **>(tSimpleHashGet(shared_.uid2Result, &uid, sizeof(uid)));
  ASSERT_NE(nullptr, ppRes);
  ASSERT_NE(nullptr, *ppRes);
  ppItem = static_cast<SColResolveItem **>(tSimpleHashGet((*ppRes)->colMap, &cid, sizeof(cid)));
  ASSERT_NE(nullptr, ppItem);
  ASSERT_NE(nullptr, *ppItem);
  EXPECT_EQ(101, (*ppItem)->physicalUid);
}

TEST_F(VnodeSparseRefResolveTest, PhysicalIdentityChangeTerminalErrorPersistsAcrossRetries) {
  SStreamTriggerReaderInfo reader = {};
  const int64_t            uid = 2;
  const col_id_t           cid = 1;
  prepareSinglePhysicalColumnCache(&reader, uid, 101);
  physicalUid_ = 202;

  taosArrayClear(shared_.uidSlice);
  int64_t skip = 0;
  ASSERT_NE(nullptr, taosArrayPush(shared_.uidSlice, &skip));
  ASSERT_NE(nullptr, taosArrayPush(shared_.uidSlice, &uid));
  shared_.sliceCursor = 1;
  shared_.lastCheckMs = 0;

  SSTriggerWalNewRsp rsp = {};
  EXPECT_EQ(TSDB_CODE_STREAM_VTABLE_NEED_REDEPLOY, streamMaybeRecheckVTableCache(&vnode_, &reader, 2, &rsp));
  EXPECT_EQ(0, rsp.totalRows);
  EXPECT_EQ(TSDB_CODE_STREAM_VTABLE_NEED_REDEPLOY, shared_.terminalError);
  ASSERT_NE(nullptr, cachedPhysicalColumn(uid, cid));
  EXPECT_EQ(101, cachedPhysicalColumn(uid, cid)->physicalUid);

  // Simulate a lost error response followed by an immediate same-cursor retry.
  // The sticky terminal error must win over both throttle and slice refill.
  shared_.sliceCursor = 0;
  shared_.lastCheckMs = taosGetTimestampMs();
  SSTriggerWalNewRsp retryRsp = {};
  EXPECT_EQ(TSDB_CODE_STREAM_VTABLE_NEED_REDEPLOY,
            streamMaybeRecheckVTableCache(&vnode_, &reader, 3, &retryRsp));
  EXPECT_EQ(0, retryRsp.totalRows);
  ASSERT_NE(nullptr, cachedPhysicalColumn(uid, cid));
  EXPECT_EQ(101, cachedPhysicalColumn(uid, cid)->physicalUid);
}

TEST_F(VnodeSparseRefResolveTest, MissingBoundPhysicalSourceKeepsBaselineAndTerminalError) {
  SStreamTriggerReaderInfo reader = {};
  const int64_t            uid = 2;
  const col_id_t           cid = 1;
  prepareSinglePhysicalColumnCache(&reader, uid, 101);
  itemError_ = TSDB_CODE_STREAM_VTB_REF_TABLE_NOT_EXIST;

  taosArrayClear(shared_.uidSlice);
  int64_t skip = 0;
  ASSERT_NE(nullptr, taosArrayPush(shared_.uidSlice, &skip));
  ASSERT_NE(nullptr, taosArrayPush(shared_.uidSlice, &uid));
  shared_.sliceCursor = 1;
  shared_.lastCheckMs = 0;

  SSTriggerWalNewRsp rsp = {};
  EXPECT_EQ(TSDB_CODE_STREAM_VTABLE_NEED_REDEPLOY, streamMaybeRecheckVTableCache(&vnode_, &reader, 2, &rsp));
  EXPECT_EQ(0, rsp.totalRows);
  ASSERT_NE(nullptr, cachedPhysicalColumn(uid, cid));
  EXPECT_EQ(101, cachedPhysicalColumn(uid, cid)->physicalUid);

  // The recreated source must still fail through the latched terminal error;
  // the missing-source round must not erase the old UID comparison baseline.
  itemError_ = TSDB_CODE_SUCCESS;
  physicalUid_ = 202;
  shared_.sliceCursor = 1;
  shared_.lastCheckMs = 0;
  EXPECT_EQ(TSDB_CODE_STREAM_VTABLE_NEED_REDEPLOY, streamMaybeRecheckVTableCache(&vnode_, &reader, 3, &rsp));
  ASSERT_NE(nullptr, cachedPhysicalColumn(uid, cid));
  EXPECT_EQ(101, cachedPhysicalColumn(uid, cid)->physicalUid);
}

TEST_F(VnodeSparseRefResolveTest, ExplicitPhysicalColumnUnlinkCommitIsAllowed) {
  SStreamTriggerReaderInfo reader = {};
  const int64_t            uid = 2;
  const col_id_t           cid = 1;
  prepareSinglePhysicalColumnCache(&reader, uid, 101);

  column_.hasRef = false;
  tSimpleHashCleanup(results_);
  results_ = nullptr;
  ASSERT_EQ(TSDB_CODE_SUCCESS,
            streamResolveVTableRefChain(&vnode_, &shared_, nullptr, -1, uids_, cols_, tags_, &results_, 0));
  ASSERT_NE(nullptr, results_);
  ASSERT_EQ(TSDB_CODE_SUCCESS, streamCacheCommitResolved(&reader, -1, cols_, tags_, &results_, 0));
  EXPECT_EQ(TSDB_CODE_SUCCESS, shared_.terminalError);
  ASSERT_NE(nullptr, cachedPhysicalColumn(uid, cid));
  EXPECT_FALSE(cachedPhysicalColumn(uid, cid)->hasRef);
}

TEST_F(VnodeSparseRefResolveTest, VTableInfoCommitPhysicalIdentityChangeRequiresRedeploy) {
  SStreamTriggerReaderInfo reader = {};
  const int64_t            uid = 2;
  const col_id_t           cid = 1;
  prepareSinglePhysicalColumnCache(&reader, uid, 101);

  physicalUid_ = 202;
  tSimpleHashCleanup(results_);
  results_ = nullptr;
  ASSERT_EQ(TSDB_CODE_SUCCESS,
            streamResolveVTableRefChain(&vnode_, &shared_, nullptr, -1, uids_, cols_, tags_, &results_, 0));
  ASSERT_NE(nullptr, results_);
  EXPECT_EQ(TSDB_CODE_STREAM_VTABLE_NEED_REDEPLOY,
            streamCacheCommitResolved(&reader, 0, cols_, tags_, &results_, 0));
  EXPECT_EQ(TSDB_CODE_STREAM_VTABLE_NEED_REDEPLOY, shared_.terminalError);
  ASSERT_NE(nullptr, cachedPhysicalColumn(uid, cid));
  EXPECT_EQ(101, cachedPhysicalColumn(uid, cid)->physicalUid);

  // Even if the source later resolves back to the old identity, the same
  // reader cache must stay terminally failed until the task is rebuilt.
  physicalUid_ = 101;
  shared_.lastCheckMs = 0;
  SSTriggerWalNewRsp rsp = {};
  EXPECT_EQ(TSDB_CODE_STREAM_VTABLE_NEED_REDEPLOY, streamMaybeRecheckVTableCache(&vnode_, &reader, 2, &rsp));
  EXPECT_EQ(0, rsp.totalRows);
}

TEST_F(VnodeSparseRefResolveTest, InFlightRecheckCannotSucceedAfterConcurrentTerminalCommit) {
  SStreamTriggerReaderInfo reader = {};
  const int64_t            uid = 2;
  const col_id_t           cid = 1;
  prepareSinglePhysicalColumnCache(&reader, uid, 101);

  taosArrayClear(shared_.uidSlice);
  int64_t skip = 0;
  ASSERT_NE(nullptr, taosArrayPush(shared_.uidSlice, &skip));
  ASSERT_NE(nullptr, taosArrayPush(shared_.uidSlice, &uid));
  shared_.sliceCursor = 1;
  shared_.lastCheckMs = 0;

  int32_t hookResolveCode = TSDB_CODE_SUCCESS;
  int32_t hookCommitCode = TSDB_CODE_SUCCESS;
  resolveResponseHook_ = [&]() {
    // The outer recheck has already serialized its A1 response. While it is in
    // flight between Phase 2 and Phase 3, commit a concurrent A1->A2 result so
    // the cache latches NEED_REDEPLOY before the stale recheck takes the lock.
    physicalUid_ = 202;
    tSimpleHashCleanup(results_);
    results_ = nullptr;
    hookResolveCode = streamResolveVTableRefChain(&vnode_, &shared_, nullptr, -1, uids_, cols_, tags_, &results_, 0);
    if (hookResolveCode == TSDB_CODE_SUCCESS) {
      hookCommitCode = streamCacheCommitResolved(&reader, 0, cols_, tags_, &results_, 0);
    }
    tSimpleHashCleanup(results_);
    results_ = nullptr;
  };

  SSTriggerWalNewRsp rsp = {};
  EXPECT_EQ(TSDB_CODE_STREAM_VTABLE_NEED_REDEPLOY, streamMaybeRecheckVTableCache(&vnode_, &reader, 2, &rsp));
  EXPECT_EQ(TSDB_CODE_SUCCESS, hookResolveCode);
  EXPECT_EQ(TSDB_CODE_STREAM_VTABLE_NEED_REDEPLOY, hookCommitCode);
  EXPECT_EQ(0, rsp.totalRows);
  EXPECT_EQ(TSDB_CODE_STREAM_VTABLE_NEED_REDEPLOY, shared_.terminalError);
  ASSERT_NE(nullptr, cachedPhysicalColumn(uid, cid));
  EXPECT_EQ(101, cachedPhysicalColumn(uid, cid)->physicalUid);
}

TEST_F(VnodeSparseRefResolveTest, SimultaneousPartitionTagAndPhysicalIdentityChangeLatchesRedeploy) {
  SStreamTriggerReaderInfo reader = {};
  const int64_t            uid = 2;
  const col_id_t           cid = 1;
  extraRemoteUid_ = uid;
  columnCount_ = 1;
  column_ = SColRef{};
  column_.id = cid;
  column_.hasRef = true;
  tstrncpy(column_.refDbName, "db", sizeof(column_.refDbName));
  tstrncpy(column_.refTableName, "remote", sizeof(column_.refTableName));
  tstrncpy(column_.refColName, "pressure", sizeof(column_.refColName));
  ASSERT_NE(nullptr, taosArrayPush(cols_, &cid));
  ASSERT_NE(nullptr, taosArrayPush(uids_, &uid));
  expectResolveRequest({"remote"}, {2});
  expectResolveRequest({"remote"}, {2});

  SColumnNode partTag = {};
  partTag.node.type = QUERY_NODE_COLUMN;
  partTag.colType = COLUMN_TYPE_TAG;
  partTag.colId = kTagCid;
  partTag.node.resType.type = TSDB_DATA_TYPE_INT;
  partTag.node.resType.bytes = sizeof(int32_t);
  ASSERT_EQ(0, nodesListMakeAppend(&reader.partitionCols, reinterpret_cast<SNode *>(&partTag)));

  physicalUid_ = 101;
  remoteTagValue_ = 42;
  ASSERT_EQ(TSDB_CODE_SUCCESS,
            streamResolveVTableRefChain(&vnode_, &shared_, nullptr, -1, uids_, cols_, tags_, &results_, 0));
  ASSERT_NE(nullptr, results_);
  reader.vtbCache = &shared_;
  ASSERT_EQ(TSDB_CODE_SUCCESS, streamCacheCommitResolved(&reader, -1, cols_, tags_, &results_, 0));

  physicalUid_ = 202;
  remoteTagValue_ = 43;
  taosArrayClear(shared_.uidSlice);
  int64_t skip = 0;
  ASSERT_NE(nullptr, taosArrayPush(shared_.uidSlice, &skip));
  ASSERT_NE(nullptr, taosArrayPush(shared_.uidSlice, &uid));
  shared_.sliceCursor = 1;
  shared_.lastCheckMs = 0;

  SSTriggerWalNewRsp rsp = {};
  EXPECT_EQ(TSDB_CODE_STREAM_VTABLE_NEED_REDEPLOY, streamMaybeRecheckVTableCache(&vnode_, &reader, 2, &rsp));
  EXPECT_EQ(0, rsp.totalRows);
  EXPECT_EQ(TSDB_CODE_STREAM_VTABLE_NEED_REDEPLOY, shared_.terminalError);

  shared_.sliceCursor = 0;
  shared_.lastCheckMs = taosGetTimestampMs();
  SSTriggerWalNewRsp retryRsp = {};
  EXPECT_EQ(TSDB_CODE_STREAM_VTABLE_NEED_REDEPLOY,
            streamMaybeRecheckVTableCache(&vnode_, &reader, 3, &retryRsp));
  EXPECT_EQ(0, retryRsp.totalRows);
  ASSERT_NE(nullptr, cachedPhysicalColumn(uid, cid));
  EXPECT_EQ(101, cachedPhysicalColumn(uid, cid)->physicalUid);
  nodesClearList(reader.partitionCols);
}

TEST_F(VnodeSparseRefResolveTest, IntermediateVTableMissingDoesNotForceRedeploy) {
  for (int32_t missingCode : {TSDB_CODE_STREAM_VTB_REF_TABLE_NOT_EXIST, TSDB_CODE_STREAM_VTB_REF_COL_NOT_EXIST}) {
    SCOPED_TRACE(missingCode);
    streamVTableInfoCacheDestroy(&shared_);
    ASSERT_EQ(TSDB_CODE_SUCCESS, streamVTableInfoCacheInit(&shared_));
    taosArrayClear(uids_);
    taosArrayClear(cols_);
    taosArrayClear(tags_);
    resetResolveRequestExpectations();
    expectResolveRequest({"remote"}, {1});
    expectResolveRequest({"vt1"}, {1});
    expectResolveRequest({"vt1"}, {1});
    const int64_t  uid = 2;
    const col_id_t cid = 1;
    columnCount_ = 1;
    column_ = SColRef{};
    column_.id = cid;
    column_.hasRef = true;
    tstrncpy(column_.refDbName, "db", sizeof(column_.refDbName));
    tstrncpy(column_.refTableName, "remote", sizeof(column_.refTableName));
    tstrncpy(column_.refColName, "pressure", sizeof(column_.refColName));
    ASSERT_NE(nullptr, taosArrayPush(cols_, &cid));
    ASSERT_NE(nullptr, taosArrayPush(uids_, &uid));
    physicalUid_ = 101;

    ASSERT_EQ(TSDB_CODE_SUCCESS,
              streamResolveVTableRefChain(&vnode_, &shared_, nullptr, -1, uids_, cols_, tags_, &results_, 0));
    SStreamTriggerReaderInfo reader{};
    reader.vtbCache = &shared_;
    ASSERT_EQ(TSDB_CODE_SUCCESS, streamCacheCommitResolved(&reader, -1, cols_, tags_, &results_, 0));
    tSimpleHashCleanup(results_);
    results_ = nullptr;
    ASSERT_NE(nullptr, cachedPhysicalColumn(uid, cid));
    ASSERT_EQ(101, cachedPhysicalColumn(uid, cid)->physicalUid);

    // vt2.v -> vt1.v no longer resolves, while the previously bound physical
    // endpoint db.remote.pressure is still untouched.
    tstrncpy(column_.refTableName, "vt1", sizeof(column_.refTableName));
    tstrncpy(column_.refColName, "v", sizeof(column_.refColName));
    missingTable_ = "vt1";
    missingTableCode_ = missingCode;

    // The VTABLE_INFO path must make the same intermediate-vs-terminal distinction.
    SSHashObj *resolved = nullptr;
    EXPECT_EQ(TSDB_CODE_SUCCESS,
              streamResolveVTableGroupRefs(&vnode_, &reader, -1, uids_, cols_, tags_, &resolved));
    EXPECT_EQ(TSDB_CODE_SUCCESS, shared_.terminalError);
    tSimpleHashCleanup(resolved);

    taosArrayClear(shared_.uidSlice);
    int64_t skip = 0;
    ASSERT_NE(nullptr, taosArrayPush(shared_.uidSlice, &skip));
    ASSERT_NE(nullptr, taosArrayPush(shared_.uidSlice, &uid));
    shared_.sliceCursor = 1;
    shared_.lastCheckMs = 0;

    SSTriggerWalNewRsp rsp{};
    EXPECT_EQ(TSDB_CODE_SUCCESS, streamMaybeRecheckVTableCache(&vnode_, &reader, 2, &rsp));
    EXPECT_EQ(TSDB_CODE_SUCCESS, shared_.terminalError);
    EXPECT_EQ(1, rsp.totalRows);
    EXPECT_EQ(nullptr, cachedPhysicalColumn(uid, cid));
    blockDataDestroy(static_cast<SSDataBlock *>(rsp.tableBlock));
    missingTable_.clear();
    missingTableCode_ = 0;
  }
}

TEST_F(VnodeSparseRefResolveTest, ResolveFailureTargetsDeduplicateSharedAndKeepDistinctTargets) {
  taosArrayClear(uids_);
  taosArrayClear(cols_);
  taosArrayClear(tags_);
  uidRefs_.clear();
  uidRefs_[2].cols.push_back(makePhysicalRef(1, "same", "c"));
  uidRefs_[3].cols.push_back(makePhysicalRef(1, "same", "c"));
  uidRefs_[4].cols.push_back(makePhysicalRef(1, "uniq", "c"));
  for (int64_t uid = 2; uid <= 4; ++uid) ASSERT_NE(nullptr, taosArrayPush(uids_, &uid));
  col_id_t cid = 1;
  ASSERT_NE(nullptr, taosArrayPush(cols_, &cid));
  expectResolveRequest({"same", "uniq"}, {1, 1});
  itemError_ = TSDB_CODE_STREAM_VTB_REF_COL_NOT_EXIST;

  SStreamTriggerReaderInfo reader{};
  reader.vtbCache = &shared_;
  SSHashObj *resolved = nullptr;
  EXPECT_EQ(TSDB_CODE_SUCCESS,
            streamResolveVTableGroupRefs(&vnode_, &reader, -1, uids_, cols_, tags_, &resolved));
  EXPECT_EQ(TSDB_CODE_SUCCESS, shared_.terminalError);
  tSimpleHashCleanup(resolved);

  for (bool forceCollision : {false, true}) {
    SCOPED_TRACE(forceCollision);
    SStreamResolveFailureTargetTestStats stats{};
    ASSERT_EQ(TSDB_CODE_SUCCESS,
              streamTestResolveFailureTargets(TSDB_CODE_STREAM_VTB_REF_COL_NOT_EXIST, forceCollision, &stats));
    EXPECT_EQ(3, stats.failureCount);
    EXPECT_EQ(2, stats.targetCount);
    ASSERT_EQ(0, stats.failureTargetIdx[0]);
    EXPECT_NE(stats.failureTargetIdx[0], stats.failureTargetIdx[1]);
    EXPECT_EQ(stats.failureTargetIdx[0], stats.failureTargetIdx[2]);
    for (int32_t i = 0; i < 3; ++i) EXPECT_TRUE(stats.failureMatchesWork[i]);

    EXPECT_STREQ("db", stats.refDb[0]);
    EXPECT_STREQ("same", stats.refTable[0]);
    EXPECT_STREQ("c", stats.refCol[0]);
    EXPECT_EQ(2, stats.dbLen[0]);
    EXPECT_EQ(4, stats.tableLen[0]);
    EXPECT_EQ(1, stats.colLen[0]);
    EXPECT_TRUE(stats.packedCompact[0]);

    EXPECT_STREQ("db", stats.refDb[1]);
    EXPECT_STREQ("uniq", stats.refTable[1]);
    EXPECT_STREQ("c", stats.refCol[1]);
    EXPECT_EQ(2, stats.dbLen[1]);
    EXPECT_EQ(4, stats.tableLen[1]);
    EXPECT_EQ(1, stats.colLen[1]);
    EXPECT_TRUE(stats.packedCompact[1]);
    if (forceCollision) {
      EXPECT_EQ(-1, stats.targetNextHash[0]);
      EXPECT_EQ(0, stats.targetNextHash[1]);
    }
  }
}

TEST_F(VnodeSparseRefResolveTest, TimestampOnlyRecheckIgnoresDeletedOldColumn) {
  const int64_t  uid = 2;
  const col_id_t firstCid = 1;
  const col_id_t secondCid = 2;
  taosArrayClear(tags_);
  columnList_.resize(2);
  for (int32_t i = 0; i < 2; ++i) {
    columnList_[i] = SColRef{};
    columnList_[i].id = i == 0 ? firstCid : secondCid;
    columnList_[i].hasRef = true;
    tstrncpy(columnList_[i].refDbName, "db", sizeof(columnList_[i].refDbName));
    tstrncpy(columnList_[i].refTableName, "remote", sizeof(columnList_[i].refTableName));
    tstrncpy(columnList_[i].refColName, i == 0 ? "p1" : "p2", sizeof(columnList_[i].refColName));
  }
  ASSERT_NE(nullptr, taosArrayPush(cols_, &firstCid));
  ASSERT_NE(nullptr, taosArrayPush(cols_, &secondCid));
  ASSERT_NE(nullptr, taosArrayPush(uids_, &uid));
  expectResolveRequest({"remote"}, {2});
  expectResolveRequest({"remote"}, {1});
  physicalUid_ = 101;

  ASSERT_EQ(TSDB_CODE_SUCCESS,
            streamResolveVTableRefChain(&vnode_, &shared_, nullptr, -1, uids_, cols_, tags_, &results_, 0));
  SStreamTriggerReaderInfo reader{};
  reader.vtbCache = &shared_;
  ASSERT_EQ(TSDB_CODE_SUCCESS, streamCacheCommitResolved(&reader, -1, cols_, tags_, &results_, 0));
  tSimpleHashCleanup(results_);
  results_ = nullptr;
  ASSERT_NE(nullptr, cachedPhysicalColumn(uid, firstCid));
  ASSERT_NE(nullptr, cachedPhysicalColumn(uid, secondCid));

  // A timestamp-only trigger (reqColCids == NULL) resolves the visible schema
  // only. Dropping the virtual column must stay on the normal column-update path.
  columnList_.resize(1);
  taosArrayDestroy(shared_.reqColCids);
  shared_.reqColCids = nullptr;
  taosArrayClear(shared_.uidSlice);
  int64_t skip = 0;
  ASSERT_NE(nullptr, taosArrayPush(shared_.uidSlice, &skip));
  ASSERT_NE(nullptr, taosArrayPush(shared_.uidSlice, &uid));
  shared_.sliceCursor = 1;
  shared_.lastCheckMs = 0;

  SSTriggerWalNewRsp rsp{};
  EXPECT_EQ(TSDB_CODE_SUCCESS, streamMaybeRecheckVTableCache(&vnode_, &reader, 2, &rsp));
  EXPECT_EQ(TSDB_CODE_SUCCESS, shared_.terminalError);
  EXPECT_EQ(1, rsp.totalRows);
  EXPECT_NE(nullptr, cachedPhysicalColumn(uid, firstCid));
  EXPECT_EQ(nullptr, cachedPhysicalColumn(uid, secondCid));
  blockDataDestroy(static_cast<SSDataBlock *>(rsp.tableBlock));
}

TEST_F(VnodeSparseRefResolveTest, PartitionTagChangeDoesNotMaskPhysicalChangeInSameSlice) {
  const int64_t  uidA = 2;
  const int64_t  uidB = 3;
  const col_id_t cid = 1;
  for (bool aFirst : {true, false}) {
    SCOPED_TRACE(aFirst);
    streamVTableInfoCacheDestroy(&shared_);
    ASSERT_EQ(TSDB_CODE_SUCCESS, streamVTableInfoCacheInit(&shared_));
    preparePhysicalAndPartitionTagBatch(uidA, uidB);
    expectResolveRequest({"Q", "P"}, {1, 2});
    if (aFirst) {
      expectResolveRequest({"Q", "P"}, {1, 2});
    } else {
      expectResolveRequest({"P", "Q"}, {2, 1});
    }

    SStreamTriggerReaderInfo reader{};
    reader.vtbCache = &shared_;
    SColumnNode partTag{};
    appendPartitionTag(&reader, &partTag);

    ASSERT_EQ(TSDB_CODE_SUCCESS,
              streamResolveVTableRefChain(&vnode_, &shared_, nullptr, -1, uids_, cols_, tags_, &results_, 0));
    ASSERT_EQ(TSDB_CODE_SUCCESS, streamCacheCommitResolved(&reader, -1, cols_, tags_, &results_, 0));
    tSimpleHashCleanup(results_);
    results_ = nullptr;
    ASSERT_EQ(1u, resolveRequestRecords_.size());
    EXPECT_EQ((std::vector<std::string>{"Q", "P"}), resolveRequestRecords_[0].tables);
    EXPECT_EQ((std::vector<int32_t>{1, 2}), resolveRequestRecords_[0].colCounts);

    physicalUidByTable_["P"] = 303;
    remoteTagValue_ = 43;
    taosArrayClear(shared_.uidSlice);
    int64_t skip = 0;
    ASSERT_NE(nullptr, taosArrayPush(shared_.uidSlice, &skip));
    ASSERT_NE(nullptr, taosArrayPush(shared_.uidSlice, aFirst ? &uidA : &uidB));
    ASSERT_NE(nullptr, taosArrayPush(shared_.uidSlice, aFirst ? &uidB : &uidA));
    shared_.sliceCursor = 1;
    shared_.lastCheckMs = 0;

    SSTriggerWalNewRsp rsp{};
    EXPECT_EQ(TSDB_CODE_STREAM_VTABLE_NEED_REDEPLOY,
              streamMaybeRecheckVTableCache(&vnode_, &reader, 2, &rsp));
    EXPECT_EQ(0, rsp.totalRows);
    EXPECT_EQ(TSDB_CODE_STREAM_VTABLE_NEED_REDEPLOY, shared_.terminalError);
    ASSERT_NE(nullptr, cachedPhysicalColumn(uidB, cid));
    EXPECT_EQ(202, cachedPhysicalColumn(uidB, cid)->physicalUid);

    shared_.sliceCursor = 0;
    shared_.lastCheckMs = taosGetTimestampMs();
    SSTriggerWalNewRsp retryRsp{};
    EXPECT_EQ(TSDB_CODE_STREAM_VTABLE_NEED_REDEPLOY,
              streamMaybeRecheckVTableCache(&vnode_, &reader, 3, &retryRsp));
    EXPECT_EQ(0, retryRsp.totalRows);
    nodesClearList(reader.partitionCols);
  }
}

TEST_F(VnodeSparseRefResolveTest, TimeAlignGroupTagChangeDoesNotMaskPhysicalChange) {
  const int64_t  uidA = 2;
  const int64_t  uidB = 3;
  const uint64_t gid = 123;
  preparePhysicalAndPartitionTagBatch(uidA, uidB);
  expectResolveRequest({"Q", "P"}, {1, 2});
  expectResolveRequest({"Q", "P"}, {1, 2});

  SStreamTriggerReaderInfo reader{};
  reader.requireLocalVtableRefs = true;
  reader.vtbCache = &shared_;
  SColumnNode partTag{};
  SArray *registered = nullptr;
  prepareTimeAlignPartitionGroup(&reader, &partTag, uidA, uidB, gid, &registered);

  ASSERT_EQ(TSDB_CODE_SUCCESS,
            streamResolveVTableRefChain(&vnode_, &shared_, nullptr, -1, uids_, cols_, tags_, &results_, 0));
  ASSERT_EQ(TSDB_CODE_SUCCESS, streamCacheCommitResolved(&reader, -1, cols_, tags_, &results_, 0));
  tSimpleHashCleanup(results_);
  results_ = nullptr;

  physicalUidByTable_["P"] = 303;
  remoteTagValue_ = 43;
  taosArrayClear(shared_.uidSlice);
  int64_t skip = 0;
  ASSERT_NE(nullptr, taosArrayPush(shared_.uidSlice, &skip));
  ASSERT_NE(nullptr, taosArrayPush(shared_.uidSlice, &uidA));
  ASSERT_NE(nullptr, taosArrayPush(shared_.uidSlice, &uidB));
  shared_.sliceCursor = 1;
  shared_.lastCheckMs = 0;

  SSTriggerWalNewRsp rsp{};
  EXPECT_EQ(TSDB_CODE_STREAM_VTABLE_NEED_REDEPLOY,
            streamMaybeRecheckVTableCache(&vnode_, &reader, 2, &rsp));
  EXPECT_EQ(0, rsp.totalRows);
  EXPECT_EQ(TSDB_CODE_STREAM_VTABLE_NEED_REDEPLOY, shared_.terminalError);

  taosHashCleanup(reader.groupIdMap);
  taosArrayDestroy(registered);
  qStreamDestroyTableInfo(&reader.tableList);
  nodesClearList(reader.partitionCols);
}

TEST_F(VnodeSparseRefResolveTest, TimeAlignVTableInfoPhysicalChangePrecedesGroupValidation) {
  const int64_t  uidA = 2;
  const int64_t  uidB = 3;
  const uint64_t gid = 123;
  preparePhysicalAndPartitionTagBatch(uidA, uidB);
  expectResolveRequest({"Q", "P"}, {1, 2});
  expectResolveRequest({"Q", "P"}, {1, 2});

  SStreamTriggerReaderInfo reader{};
  reader.requireLocalVtableRefs = true;
  reader.vtbCache = &shared_;
  SColumnNode partTag{};
  SArray *registered = nullptr;
  prepareTimeAlignPartitionGroup(&reader, &partTag, uidA, uidB, gid, &registered);

  ASSERT_EQ(TSDB_CODE_SUCCESS,
            streamResolveVTableRefChain(&vnode_, &shared_, nullptr, -1, uids_, cols_, tags_, &results_, 0));
  ASSERT_EQ(TSDB_CODE_SUCCESS, streamCacheCommitResolved(&reader, -1, cols_, tags_, &results_, 0));
  tSimpleHashCleanup(results_);
  results_ = nullptr;

  physicalUidByTable_["P"] = 303;
  remoteTagValue_ = 43;
  SSHashObj *resolved = nullptr;
  EXPECT_EQ(TSDB_CODE_STREAM_VTABLE_NEED_REDEPLOY,
            streamResolveVTableGroupRefs(&vnode_, &reader, -1, uids_, cols_, tags_, &resolved));
  EXPECT_EQ(TSDB_CODE_STREAM_VTABLE_NEED_REDEPLOY, shared_.terminalError);
  tSimpleHashCleanup(resolved);

  taosHashCleanup(reader.groupIdMap);
  taosArrayDestroy(registered);
  qStreamDestroyTableInfo(&reader.tableList);
  nodesClearList(reader.partitionCols);
}

TEST_F(VnodeSparseRefResolveTest, TimeAlignMissingBoundPhysicalSourceLatchesRedeploy) {
  SStreamTriggerReaderInfo reader{};
  const int64_t            uid = 2;
  const col_id_t           cid = 1;
  prepareSinglePhysicalColumnCache(&reader, uid, 101);
  reader.requireLocalVtableRefs = true;
  itemError_ = TSDB_CODE_STREAM_VTB_REF_TABLE_NOT_EXIST;
  taosArrayClear(shared_.uidSlice);
  int64_t skip = 0;
  ASSERT_NE(nullptr, taosArrayPush(shared_.uidSlice, &skip));
  ASSERT_NE(nullptr, taosArrayPush(shared_.uidSlice, &uid));
  shared_.sliceCursor = 1;
  shared_.lastCheckMs = 0;

  SSTriggerWalNewRsp rsp{};
  EXPECT_EQ(TSDB_CODE_STREAM_VTABLE_NEED_REDEPLOY,
            streamMaybeRecheckVTableCache(&vnode_, &reader, 2, &rsp));
  EXPECT_EQ(0, rsp.totalRows);
  EXPECT_EQ(TSDB_CODE_STREAM_VTABLE_NEED_REDEPLOY, shared_.terminalError);
  ASSERT_NE(nullptr, cachedPhysicalColumn(uid, cid));
  EXPECT_EQ(101, cachedPhysicalColumn(uid, cid)->physicalUid);
}

TEST_F(VnodeSparseRefResolveTest, TimeAlignFirstResolveMissingPhysicalSourceKeepsOriginalError) {
  SStreamTriggerReaderInfo reader{};
  reader.requireLocalVtableRefs = true;
  reader.vtbCache = &shared_;
  columnCount_ = 1;
  column_ = SColRef{};
  column_.id = 1;
  column_.hasRef = true;
  tstrncpy(column_.refDbName, "db", sizeof(column_.refDbName));
  tstrncpy(column_.refTableName, "remote", sizeof(column_.refTableName));
  tstrncpy(column_.refColName, "pressure", sizeof(column_.refColName));
  col_id_t cid = column_.id;
  ASSERT_NE(nullptr, taosArrayPush(cols_, &cid));
  int64_t uid = 2;
  ASSERT_NE(nullptr, taosArrayPush(uids_, &uid));
  itemError_ = TSDB_CODE_STREAM_VTB_REF_TABLE_NOT_EXIST;

  SSHashObj *resolved = nullptr;
  EXPECT_EQ(TSDB_CODE_STREAM_VTB_REF_TABLE_NOT_EXIST,
            streamResolveVTableGroupRefs(&vnode_, &reader, -1, uids_, cols_, tags_, &resolved));
  EXPECT_EQ(TSDB_CODE_SUCCESS, shared_.terminalError);
  EXPECT_EQ(nullptr, resolved);
}

TEST_F(VnodeSparseRefResolveTest, TimeAlignVTableInfoMissingBoundPhysicalSourceLatchesRedeploy) {
  SStreamTriggerReaderInfo reader{};
  prepareSinglePhysicalColumnCache(&reader, 2, 101);
  reader.requireLocalVtableRefs = true;
  itemError_ = TSDB_CODE_STREAM_VTB_REF_TABLE_NOT_EXIST;

  SSHashObj *resolved = nullptr;
  EXPECT_EQ(TSDB_CODE_STREAM_VTABLE_NEED_REDEPLOY,
            streamResolveVTableGroupRefs(&vnode_, &reader, -1, uids_, cols_, tags_, &resolved));
  EXPECT_EQ(TSDB_CODE_STREAM_VTABLE_NEED_REDEPLOY, shared_.terminalError);
  EXPECT_EQ(nullptr, resolved);
}

TEST_F(VnodeSparseRefResolveTest, TimeAlignMissingTagDoesNotMaskPhysicalColumnInSameHop) {
  const int64_t uidA = 2;
  const int64_t uidB = 3;
  for (bool useVTableInfo : {false, true}) {
    for (bool aFirst : {true, false}) {
      SCOPED_TRACE(useVTableInfo);
      SCOPED_TRACE(aFirst);
      streamVTableInfoCacheDestroy(&shared_);
      ASSERT_EQ(TSDB_CODE_SUCCESS, streamVTableInfoCacheInit(&shared_));
      preparePhysicalAndPartitionTagBatch(uidA, uidB);
      if (!aFirst) {
        auto *first = static_cast<int64_t *>(taosArrayGet(uids_, 0));
        auto *second = static_cast<int64_t *>(taosArrayGet(uids_, 1));
        std::swap(*first, *second);
      }
      if (aFirst) {
        expectResolveRequest({"Q", "P"}, {1, 2});
        expectResolveRequest({"Q", "P"}, {1, 2});
      } else {
        expectResolveRequest({"P", "Q"}, {2, 1});
        expectResolveRequest({"P", "Q"}, {2, 1});
      }

      SStreamTriggerReaderInfo reader{};
      reader.requireLocalVtableRefs = true;
      reader.vtbCache = &shared_;
      ASSERT_EQ(TSDB_CODE_SUCCESS,
                streamResolveVTableRefChain(&vnode_, &shared_, &reader, -1, uids_, cols_, tags_, &results_, 0));
      ASSERT_EQ(TSDB_CODE_SUCCESS, streamCacheCommitResolved(&reader, -1, cols_, tags_, &results_, 0));
      tSimpleHashCleanup(results_);
      results_ = nullptr;

      missingTable_ = "P";
      missingTableCode_ = TSDB_CODE_STREAM_VTB_REF_TABLE_NOT_EXIST;
      if (useVTableInfo) {
        SSHashObj *resolved = nullptr;
        EXPECT_EQ(TSDB_CODE_STREAM_VTABLE_NEED_REDEPLOY,
                  streamResolveVTableGroupRefs(&vnode_, &reader, -1, uids_, cols_, tags_, &resolved));
        EXPECT_EQ(TSDB_CODE_STREAM_VTABLE_NEED_REDEPLOY, shared_.terminalError);
        EXPECT_EQ(nullptr, resolved);
      } else {
        taosArrayClear(shared_.uidSlice);
        int64_t skip = 0;
        ASSERT_NE(nullptr, taosArrayPush(shared_.uidSlice, &skip));
        ASSERT_NE(nullptr, taosArrayPush(shared_.uidSlice, taosArrayGet(uids_, 0)));
        ASSERT_NE(nullptr, taosArrayPush(shared_.uidSlice, taosArrayGet(uids_, 1)));
        shared_.sliceCursor = 1;
        shared_.lastCheckMs = 0;

        SSTriggerWalNewRsp rsp{};
        EXPECT_EQ(TSDB_CODE_STREAM_VTABLE_NEED_REDEPLOY,
                  streamMaybeRecheckVTableCache(&vnode_, &reader, 2, &rsp));
        EXPECT_EQ(0, rsp.totalRows);
        EXPECT_EQ(TSDB_CODE_STREAM_VTABLE_NEED_REDEPLOY, shared_.terminalError);
      }
    }
  }
}

TEST_F(VnodeSparseRefResolveTest, TimeAlignExternalTagDoesNotMaskLaterPhysicalColumnMissing) {
  const int64_t uidA = 2;
  const int64_t uidB = 3;
  for (bool useVTableInfo : {false, true}) {
    for (bool aFirst : {true, false}) {
      SCOPED_TRACE(useVTableInfo);
      SCOPED_TRACE(aFirst);
      streamVTableInfoCacheDestroy(&shared_);
      ASSERT_EQ(TSDB_CODE_SUCCESS, streamVTableInfoCacheInit(&shared_));
      preparePhysicalAndPartitionTagBatch(uidA, uidB);
      if (!aFirst) {
        auto *first = static_cast<int64_t *>(taosArrayGet(uids_, 0));
        auto *second = static_cast<int64_t *>(taosArrayGet(uids_, 1));
        std::swap(*first, *second);
      }
      if (aFirst) {
        expectResolveRequest({"Q", "P"}, {1, 2});
        expectResolveRequest({"Q", "P"}, {1, 2});
      } else {
        expectResolveRequest({"P", "Q"}, {2, 1});
        expectResolveRequest({"P", "Q"}, {2, 1});
      }

      SStreamTriggerReaderInfo reader{};
      reader.requireLocalVtableRefs = true;
      reader.vtbCache = &shared_;
      ASSERT_EQ(TSDB_CODE_SUCCESS,
                streamResolveVTableRefChain(&vnode_, &shared_, &reader, -1, uids_, cols_, tags_, &results_, 0));
      ASSERT_EQ(TSDB_CODE_SUCCESS, streamCacheCommitResolved(&reader, -1, cols_, tags_, &results_, 0));
      tSimpleHashCleanup(results_);
      results_ = nullptr;

      externalTable_ = "P";
      externalKind_ = STREAM_VREF_KIND_TAG;
      missingTable_ = "P";
      missingTableKind_ = STREAM_VREF_KIND_COL;
      missingTableCode_ = TSDB_CODE_STREAM_VTB_REF_TABLE_NOT_EXIST;
      if (useVTableInfo) {
        SSHashObj *resolved = nullptr;
        EXPECT_EQ(TSDB_CODE_STREAM_VTABLE_NEED_REDEPLOY,
                  streamResolveVTableGroupRefs(&vnode_, &reader, -1, uids_, cols_, tags_, &resolved));
        EXPECT_EQ(TSDB_CODE_STREAM_VTABLE_NEED_REDEPLOY, shared_.terminalError);
        EXPECT_EQ(nullptr, resolved);
      } else {
        taosArrayClear(shared_.uidSlice);
        int64_t skip = 0;
        ASSERT_NE(nullptr, taosArrayPush(shared_.uidSlice, &skip));
        ASSERT_NE(nullptr, taosArrayPush(shared_.uidSlice, taosArrayGet(uids_, 0)));
        ASSERT_NE(nullptr, taosArrayPush(shared_.uidSlice, taosArrayGet(uids_, 1)));
        shared_.sliceCursor = 1;
        shared_.lastCheckMs = 0;

        SSTriggerWalNewRsp rsp{};
        EXPECT_EQ(TSDB_CODE_STREAM_VTABLE_NEED_REDEPLOY,
                  streamMaybeRecheckVTableCache(&vnode_, &reader, 2, &rsp));
        EXPECT_EQ(0, rsp.totalRows);
        EXPECT_EQ(TSDB_CODE_STREAM_VTABLE_NEED_REDEPLOY, shared_.terminalError);
      }
    }
  }
}

TEST_F(VnodeSparseRefResolveTest, TimeAlignMissingTagDoesNotHideResolvedPhysicalUidChange) {
  const int64_t uidA = 2;
  const int64_t uidB = 3;
  for (bool useVTableInfo : {false, true}) {
    for (bool aFirst : {true, false}) {
      SCOPED_TRACE(useVTableInfo);
      SCOPED_TRACE(aFirst);
      streamVTableInfoCacheDestroy(&shared_);
      ASSERT_EQ(TSDB_CODE_SUCCESS, streamVTableInfoCacheInit(&shared_));
      preparePhysicalAndPartitionTagBatch(uidA, uidB);
      if (!aFirst) {
        auto *first = static_cast<int64_t *>(taosArrayGet(uids_, 0));
        auto *second = static_cast<int64_t *>(taosArrayGet(uids_, 1));
        std::swap(*first, *second);
      }
      if (aFirst) {
        expectResolveRequest({"Q", "P"}, {1, 2});
        expectResolveRequest({"Q", "P"}, {1, 2});
      } else {
        expectResolveRequest({"P", "Q"}, {2, 1});
        expectResolveRequest({"P", "Q"}, {2, 1});
      }

      SStreamTriggerReaderInfo reader{};
      reader.requireLocalVtableRefs = true;
      reader.vtbCache = &shared_;
      ASSERT_EQ(TSDB_CODE_SUCCESS,
                streamResolveVTableRefChain(&vnode_, &shared_, nullptr, -1, uids_, cols_, tags_, &results_, 0));
      ASSERT_EQ(TSDB_CODE_SUCCESS, streamCacheCommitResolved(&reader, -1, cols_, tags_, &results_, 0));
      tSimpleHashCleanup(results_);
      results_ = nullptr;
      ASSERT_NE(nullptr, cachedPhysicalColumn(uidB, 1));
      ASSERT_EQ(202, cachedPhysicalColumn(uidB, 1)->physicalUid);

      physicalUidByTable_["P"] = 303;
      missingTable_ = "P";
      missingTableKind_ = STREAM_VREF_KIND_TAG;
      missingTableCode_ = TSDB_CODE_STREAM_VTB_REF_COL_NOT_EXIST;
      if (useVTableInfo) {
        SSHashObj *resolved = nullptr;
        EXPECT_EQ(TSDB_CODE_STREAM_VTABLE_NEED_REDEPLOY,
                  streamResolveVTableGroupRefs(&vnode_, &reader, -1, uids_, cols_, tags_, &resolved));
        tSimpleHashCleanup(resolved);
      } else {
        taosArrayClear(shared_.uidSlice);
        int64_t skip = 0;
        ASSERT_NE(nullptr, taosArrayPush(shared_.uidSlice, &skip));
        ASSERT_NE(nullptr, taosArrayPush(shared_.uidSlice, taosArrayGet(uids_, 0)));
        ASSERT_NE(nullptr, taosArrayPush(shared_.uidSlice, taosArrayGet(uids_, 1)));
        shared_.sliceCursor = 1;
        shared_.lastCheckMs = 0;

        SSTriggerWalNewRsp rsp{};
        EXPECT_EQ(TSDB_CODE_STREAM_VTABLE_NEED_REDEPLOY,
                  streamMaybeRecheckVTableCache(&vnode_, &reader, 2, &rsp));
        blockDataDestroy(static_cast<SSDataBlock *>(rsp.tableBlock));
      }
      EXPECT_EQ(TSDB_CODE_STREAM_VTABLE_NEED_REDEPLOY, shared_.terminalError);
      ASSERT_NE(nullptr, cachedPhysicalColumn(uidB, 1));
      EXPECT_EQ(202, cachedPhysicalColumn(uidB, 1)->physicalUid);
    }
  }
}

TEST_F(VnodeSparseRefResolveTest, TransientNewRefErrorDoesNotRepublishOldPhysicalBinding) {
  const int64_t  uid = 2;
  const col_id_t cid = 1;
  SStreamTriggerReaderInfo reader{};
  SStreamTask               task{};
  reader.pTask = &task;
  reader.vtbCache = &shared_;
  reader.storageApi.metaReaderFn.getTableEntryByVersionUid =
      [](SMetaReader *, int64_t, tb_uid_t) { return TSDB_CODE_PAR_TABLE_NOT_EXIST; };
  reader.storageApi.metaReaderFn.getTableEntryByUid =
      [](SMetaReader *, tb_uid_t) { return TSDB_CODE_PAR_TABLE_NOT_EXIST; };
  taosArrayClear(uids_);
  taosArrayClear(cols_);
  taosArrayClear(tags_);
  columnCount_ = 1;
  column_ = makePhysicalRef(cid, "P", "p");
  ASSERT_NE(nullptr, taosArrayPush(uids_, &uid));
  ASSERT_NE(nullptr, taosArrayPush(cols_, &cid));
  physicalUidByTable_["P"] = 202;
  expectResolveRequest({"P"}, {1});
  expectResolveRequest({"Q"}, {1});
  expectResolveRequest({"Q"}, {1});

  SSHashObj *resolved = nullptr;
  ASSERT_EQ(TSDB_CODE_SUCCESS,
            streamResolveVTableGroupRefs(&vnode_, &reader, -1, uids_, cols_, tags_, &resolved));
  ASSERT_EQ(TSDB_CODE_SUCCESS, streamCacheCommitResolved(&reader, -1, cols_, tags_, &resolved, 0));
  tSimpleHashCleanup(resolved);
  ASSERT_NE(nullptr, cachedPhysicalColumn(uid, cid));
  EXPECT_EQ(202, cachedPhysicalColumn(uid, cid)->physicalUid);

  auto readBackPublishedRef = [&](SColRef *out) {
    SSHashObj *current = nullptr;
    EXPECT_EQ(TSDB_CODE_SUCCESS,
              streamResolveVTableGroupRefs(&vnode_, &reader, -1, uids_, cols_, tags_, &current));
    auto **ppRes = static_cast<SVTableResolveResult **>(tSimpleHashGet(current, &uid, sizeof(uid)));
    EXPECT_NE(nullptr, ppRes);
    EXPECT_NE(nullptr, ppRes == nullptr ? nullptr : *ppRes);
    if (ppRes == nullptr || *ppRes == nullptr) {
      tSimpleHashCleanup(current);
      return;
    }
    SArray *infos = taosArrayInit(1, sizeof(VTableInfo));
    EXPECT_NE(nullptr, infos);
    SMetaReader metaReader{};
    if (infos != nullptr) {
      EXPECT_EQ(TSDB_CODE_SUCCESS,
                streamFillVTableInfoFromResolved(&vnode_, &reader, uid, 0, -1, cols_, *ppRes, &metaReader, infos));
      auto *info = static_cast<VTableInfo *>(taosArrayGet(infos, 0));
      if (info != nullptr && info->cols.nCols == 1) {
        *out = info->cols.pColRef[0];
        out->tagCondJson = nullptr;
        out->tagCondLen = 0;
      }
      for (size_t i = 0; i < taosArrayGetSize(infos); ++i) {
        auto *entry = static_cast<VTableInfo *>(taosArrayGet(infos, i));
        for (int32_t j = 0; j < entry->cols.nCols; ++j) {
          taosMemoryFree(entry->cols.pColRef[j].tagCondJson);
        }
        taosMemoryFree(entry->cols.pColRef);
      }
      taosArrayDestroy(infos);
    }
    EXPECT_EQ(TSDB_CODE_SUCCESS, streamCacheCommitResolved(&reader, -1, cols_, tags_, &current, 0));
    tSimpleHashCleanup(current);
  };

  // The logical source changed from P to Q, but Q's name lookup is temporarily
  // unavailable. The old P binding must remain only as a physical-UID baseline,
  // never as an item that can be published back to the Trigger.
  column_ = makePhysicalRef(cid, "Q", "q");
  transientErrorTable_ = "Q";
  transientErrorKind_ = STREAM_VREF_KIND_COL;
  transientErrorCode_ = TSDB_CODE_FILE_CORRUPTED;
  SColRef published{};
  readBackPublishedRef(&published);
  EXPECT_FALSE(published.hasRef);
  EXPECT_NE(nullptr, cachedPhysicalColumn(uid, cid));
  EXPECT_EQ(202, cachedPhysicalColumn(uid, cid)->physicalUid);

  transientErrorTable_.clear();
  physicalUidByTable_["Q"] = 303;
  readBackPublishedRef(&published);
  EXPECT_TRUE(published.hasRef);
  EXPECT_STREQ("Q", published.refTableName);
  ASSERT_NE(nullptr, cachedPhysicalColumn(uid, cid));
  EXPECT_EQ(303, cachedPhysicalColumn(uid, cid)->physicalUid);
  EXPECT_EQ(TSDB_CODE_SUCCESS, shared_.terminalError);
}

TEST_F(VnodeSparseRefResolveTest, TransientNewRefErrorNotifiesTriggerAndRecovers) {
  const int64_t  uid = 2;
  const col_id_t cid = 1;
  SStreamTriggerReaderInfo reader{};
  SStreamTask               task{};
  reader.pTask = &task;
  reader.vtbCache = &shared_;
  taosArrayClear(uids_);
  taosArrayClear(cols_);
  taosArrayClear(tags_);
  columnCount_ = 1;
  column_ = makePhysicalRef(cid, "P", "p");
  ASSERT_NE(nullptr, taosArrayPush(uids_, &uid));
  ASSERT_NE(nullptr, taosArrayPush(cols_, &cid));
  physicalUidByTable_["P"] = 202;
  expectResolveRequest({"P"}, {1});
  expectResolveRequest({"Q"}, {1});
  expectResolveRequest({"Q"}, {1});
  expectResolveRequest({"Q"}, {1});

  SSHashObj *resolved = nullptr;
  ASSERT_EQ(TSDB_CODE_SUCCESS,
            streamResolveVTableGroupRefs(&vnode_, &reader, -1, uids_, cols_, tags_, &resolved));
  ASSERT_EQ(TSDB_CODE_SUCCESS, streamCacheCommitResolved(&reader, -1, cols_, tags_, &resolved, 0));
  tSimpleHashCleanup(resolved);
  ASSERT_NE(nullptr, cachedPhysicalColumn(uid, cid));
  EXPECT_FALSE(cachedPhysicalColumn(uid, cid)->preserveOnly);
  EXPECT_EQ(202, cachedPhysicalColumn(uid, cid)->physicalUid);

  auto recheck = [&](int64_t ver, SSTriggerWalNewRsp *rsp) {
    taosArrayClear(shared_.uidSlice);
    int64_t skip = 0;
    if (taosArrayPush(shared_.uidSlice, &skip) == nullptr) return TSDB_CODE_OUT_OF_MEMORY;
    if (taosArrayPush(shared_.uidSlice, &uid) == nullptr) return TSDB_CODE_OUT_OF_MEMORY;
    shared_.sliceCursor = 1;
    shared_.lastCheckMs = 0;
    return streamMaybeRecheckVTableCache(&vnode_, &reader, ver, rsp);
  };
  auto expectRecheckRow = [&](SSTriggerWalNewRsp *rsp) {
    EXPECT_EQ(1, rsp->totalRows);
    auto *block = static_cast<SSDataBlock *>(rsp->tableBlock);
    if (block == nullptr) return;
    EXPECT_EQ(1, block->info.rows);
    if (block->info.rows == 1) {
      auto *uids = static_cast<SColumnInfoData *>(taosArrayGet(block->pDataBlock, 0));
      auto *kind = static_cast<SColumnInfoData *>(taosArrayGet(block->pDataBlock, 2));
      EXPECT_EQ(uid, *reinterpret_cast<int64_t *>(colDataGetData(uids, 0)));
      EXPECT_EQ(TABLE_BLOCK_ADD_RECHECK, *reinterpret_cast<int8_t *>(colDataGetData(kind, 0)));
    }
    blockDataDestroy(block);
    rsp->tableBlock = nullptr;
  };

  // The logical source changed from P to Q, but Q's name lookup is temporarily
  // unavailable. Trigger must receive one recheck update instead of silently
  // continuing to use P; the retained P item is baseline-only.
  column_ = makePhysicalRef(cid, "Q", "q");
  physicalUidByTable_["Q"] = 303;
  transientErrorTable_ = "Q";
  transientErrorKind_ = STREAM_VREF_KIND_COL;
  transientErrorCode_ = TSDB_CODE_FILE_CORRUPTED;
  SSTriggerWalNewRsp rsp{};
  EXPECT_EQ(TSDB_CODE_SUCCESS, recheck(2, &rsp));
  EXPECT_EQ(TSDB_CODE_SUCCESS, shared_.terminalError);
  ASSERT_NE(nullptr, cachedPhysicalColumn(uid, cid));
  EXPECT_TRUE(cachedPhysicalColumn(uid, cid)->preserveOnly);
  EXPECT_EQ(202, cachedPhysicalColumn(uid, cid)->physicalUid);
  expectRecheckRow(&rsp);

  // Repeating the unresolved lookup keeps the same baseline and must not emit
  // the same recheck update again.
  SSTriggerWalNewRsp repeated{};
  EXPECT_EQ(TSDB_CODE_SUCCESS, recheck(3, &repeated));
  EXPECT_EQ(0, repeated.totalRows);
  blockDataDestroy(static_cast<SSDataBlock *>(repeated.tableBlock));

  // Once Q becomes readable, the preserved baseline publishes the active Q
  // binding through a second recheck notification.
  transientErrorTable_.clear();
  transientErrorKind_ = -1;
  transientErrorCode_ = 0;
  SSTriggerWalNewRsp recovered{};
  EXPECT_EQ(TSDB_CODE_SUCCESS, recheck(4, &recovered));
  EXPECT_EQ(TSDB_CODE_SUCCESS, shared_.terminalError);
  ASSERT_NE(nullptr, cachedPhysicalColumn(uid, cid));
  EXPECT_FALSE(cachedPhysicalColumn(uid, cid)->preserveOnly);
  EXPECT_STREQ("Q", cachedPhysicalColumn(uid, cid)->refTableName);
  EXPECT_EQ(303, cachedPhysicalColumn(uid, cid)->physicalUid);
  expectRecheckRow(&recovered);
}

TEST_F(VnodeSparseRefResolveTest, TransientSameRefErrorKeepsPublishedBinding) {
  const int64_t  uid = 2;
  const col_id_t cid = 1;
  static const char kTagCond[] = "{\"tag\":1}";
  for (bool useVTableInfo : {false, true}) {
    SCOPED_TRACE(useVTableInfo);
    streamVTableInfoCacheDestroy(&shared_);
    ASSERT_EQ(TSDB_CODE_SUCCESS, streamVTableInfoCacheInit(&shared_));
    taosArrayClear(uids_);
    taosArrayClear(cols_);
    taosArrayClear(tags_);
    columnCount_ = 1;
    column_ = makePhysicalRef(cid, "P", "p");
    column_.tagCondLen = static_cast<int32_t>(sizeof(kTagCond) - 1);
    column_.tagCondJson = const_cast<char *>(kTagCond);
    ASSERT_NE(nullptr, taosArrayPush(uids_, &uid));
    ASSERT_NE(nullptr, taosArrayPush(cols_, &cid));
    physicalUidByTable_.clear();
    physicalUidByTable_["P"] = 202;
    for (int32_t i = 0; i < 3; ++i) expectResolveRequest({"P"}, {1});

    SStreamTriggerReaderInfo reader{};
    SStreamTask               task{};
    reader.pTask = &task;
    reader.vtbCache = &shared_;
    reader.storageApi.metaReaderFn.getTableEntryByVersionUid =
        [](SMetaReader *, int64_t, tb_uid_t) { return TSDB_CODE_PAR_TABLE_NOT_EXIST; };
    reader.storageApi.metaReaderFn.getTableEntryByUid =
        [](SMetaReader *, tb_uid_t) { return TSDB_CODE_PAR_TABLE_NOT_EXIST; };

    ASSERT_EQ(TSDB_CODE_SUCCESS,
              streamResolveVTableRefChain(&vnode_, &shared_, nullptr, -1, uids_, cols_, tags_, &results_, 0));
    ASSERT_EQ(TSDB_CODE_SUCCESS, streamCacheCommitResolved(&reader, -1, cols_, tags_, &results_, 0));
    tSimpleHashCleanup(results_);
    results_ = nullptr;
    ASSERT_NE(nullptr, cachedPhysicalColumn(uid, cid));
    EXPECT_FALSE(cachedPhysicalColumn(uid, cid)->preserveOnly);
    EXPECT_EQ(202, cachedPhysicalColumn(uid, cid)->physicalUid);
    EXPECT_EQ(column_.tagCondLen, cachedPhysicalColumn(uid, cid)->tagCondLen);

    transientErrorTable_ = "P";
    transientErrorKind_ = STREAM_VREF_KIND_COL;
    transientErrorCode_ = TSDB_CODE_FILE_CORRUPTED;

    if (useVTableInfo) {
      SSHashObj *resolved = nullptr;
      ASSERT_EQ(TSDB_CODE_SUCCESS,
                streamResolveVTableGroupRefs(&vnode_, &reader, -1, uids_, cols_, tags_, &resolved));
      auto **ppRes = static_cast<SVTableResolveResult **>(tSimpleHashGet(resolved, &uid, sizeof(uid)));
      ASSERT_NE(nullptr, ppRes);
      ASSERT_NE(nullptr, *ppRes);
      auto **ppItem = static_cast<SColResolveItem **>(tSimpleHashGet((*ppRes)->colMap, &cid, sizeof(cid)));
      ASSERT_NE(nullptr, ppItem);
      ASSERT_NE(nullptr, *ppItem);
      EXPECT_FALSE((*ppItem)->preserveOnly);
      EXPECT_EQ(202, (*ppItem)->physicalUid);

      SArray *infos = taosArrayInit(1, sizeof(VTableInfo));
      ASSERT_NE(nullptr, infos);
      SMetaReader metaReader{};
      EXPECT_EQ(TSDB_CODE_SUCCESS,
                streamFillVTableInfoFromResolved(&vnode_, &reader, uid, 0, -1, cols_, *ppRes, &metaReader, infos));
      ASSERT_EQ(1u, taosArrayGetSize(infos));
      auto *info = static_cast<VTableInfo *>(taosArrayGet(infos, 0));
      ASSERT_NE(nullptr, info);
      ASSERT_EQ(1, info->cols.nCols);
      EXPECT_TRUE(info->cols.pColRef[0].hasRef);
      EXPECT_STREQ("P", info->cols.pColRef[0].refTableName);
      EXPECT_STREQ("p", info->cols.pColRef[0].refColName);
      EXPECT_EQ(column_.tagCondLen, info->cols.pColRef[0].tagCondLen);
      for (size_t i = 0; i < taosArrayGetSize(infos); ++i) {
        auto *entry = static_cast<VTableInfo *>(taosArrayGet(infos, i));
        for (int32_t j = 0; j < entry->cols.nCols; ++j) {
          taosMemoryFree(entry->cols.pColRef[j].tagCondJson);
        }
        taosMemoryFree(entry->cols.pColRef);
      }
      taosArrayDestroy(infos);
      ASSERT_EQ(TSDB_CODE_SUCCESS, streamCacheCommitResolved(&reader, -1, cols_, tags_, &resolved, 0));
      tSimpleHashCleanup(resolved);
    } else {
      int64_t skip = 0;
      taosArrayClear(shared_.uidSlice);
      ASSERT_NE(nullptr, taosArrayPush(shared_.uidSlice, &skip));
      ASSERT_NE(nullptr, taosArrayPush(shared_.uidSlice, &uid));
      shared_.sliceCursor = 1;
      shared_.lastCheckMs = 0;
      SSTriggerWalNewRsp rsp{};
      EXPECT_EQ(TSDB_CODE_SUCCESS, streamMaybeRecheckVTableCache(&vnode_, &reader, 2, &rsp));
      EXPECT_EQ(0, rsp.totalRows);
      blockDataDestroy(static_cast<SSDataBlock *>(rsp.tableBlock));
    }
    ASSERT_NE(nullptr, cachedPhysicalColumn(uid, cid));
    EXPECT_FALSE(cachedPhysicalColumn(uid, cid)->preserveOnly);
    EXPECT_EQ(202, cachedPhysicalColumn(uid, cid)->physicalUid);
    EXPECT_EQ(TSDB_CODE_SUCCESS, shared_.terminalError);

    transientErrorTable_.clear();
    transientErrorKind_ = -1;
    transientErrorCode_ = 0;
    physicalUidByTable_["P"] = 303;
    if (useVTableInfo) {
      SSHashObj *recovered = nullptr;
      EXPECT_EQ(TSDB_CODE_STREAM_VTABLE_NEED_REDEPLOY,
                streamResolveVTableGroupRefs(&vnode_, &reader, -1, uids_, cols_, tags_, &recovered));
      tSimpleHashCleanup(recovered);
    } else {
      int64_t skip = 0;
      taosArrayClear(shared_.uidSlice);
      ASSERT_NE(nullptr, taosArrayPush(shared_.uidSlice, &skip));
      ASSERT_NE(nullptr, taosArrayPush(shared_.uidSlice, &uid));
      shared_.sliceCursor = 1;
      shared_.lastCheckMs = 0;
      SSTriggerWalNewRsp recovered{};
      EXPECT_EQ(TSDB_CODE_STREAM_VTABLE_NEED_REDEPLOY,
                streamMaybeRecheckVTableCache(&vnode_, &reader, 3, &recovered));
      blockDataDestroy(static_cast<SSDataBlock *>(recovered.tableBlock));
    }
    EXPECT_EQ(TSDB_CODE_STREAM_VTABLE_NEED_REDEPLOY, shared_.terminalError);
    ASSERT_NE(nullptr, cachedPhysicalColumn(uid, cid));
    EXPECT_EQ(202, cachedPhysicalColumn(uid, cid)->physicalUid);
  }
}

TEST_F(VnodeSparseRefResolveTest, TimeAlignLaterHopTagFailurePreservesEarlierResolvedPhysicalUidChange) {
  const int64_t uidA = 2;
  const int64_t uidB = 3;
  for (bool timeoutSecondHop : {false, true}) {
    for (bool useVTableInfo : {false, true}) {
      SCOPED_TRACE(timeoutSecondHop);
      SCOPED_TRACE(useVTableInfo);
      rpcError_ = TSDB_CODE_SUCCESS;
      resolveResponseHook_ = nullptr;
      streamVTableInfoCacheDestroy(&shared_);
      ASSERT_EQ(TSDB_CODE_SUCCESS, streamVTableInfoCacheInit(&shared_));
      preparePhysicalAndPartitionTagBatch(uidA, uidB);
      uidRefs_[uidA].tags.clear();
      uidRefs_[uidA].tags.push_back(makePhysicalRef(kTagCid, "V", "tag"));
      intermediateTable_ = "V";
      intermediateKind_ = STREAM_VREF_KIND_TAG;
      intermediateNextTable_ = "P";
      intermediateNextCol_ = "tag";
      expectResolveRequest({"Q", "V", "P"}, {1, 1, 1});
      expectResolveRequest({"P"}, {1});
      expectResolveRequest({"Q", "V", "P"}, {1, 1, 1});
      if (!timeoutSecondHop) {
        expectResolveRequest({"P"}, {1});
      }

      SStreamTriggerReaderInfo reader{};
      reader.requireLocalVtableRefs = true;
      reader.vtbCache = &shared_;
      ASSERT_EQ(TSDB_CODE_SUCCESS,
                streamResolveVTableRefChain(&vnode_, &shared_, nullptr, -1, uids_, cols_, tags_, &results_, 0));
      ASSERT_EQ(TSDB_CODE_SUCCESS, streamCacheCommitResolved(&reader, -1, cols_, tags_, &results_, 0));
      tSimpleHashCleanup(results_);
      results_ = nullptr;
      ASSERT_NE(nullptr, cachedPhysicalColumn(uidB, 1));
      ASSERT_EQ(202, cachedPhysicalColumn(uidB, 1)->physicalUid);
      int32_t requestsBefore = resolveRequests_;
      int32_t timeoutsBefore = rpcErrorReturns_;

      // Hop 0 resolves B's P.p to the recreated physical UID 303 while A's tag
      // follows V -> P. Hop 1 either discovers that P.tag no longer exists or
      // times out before returning per-item results.
      physicalUidByTable_["P"] = 303;
      if (timeoutSecondHop) {
        resolveResponseHook_ = [&]() { rpcError_ = TSDB_CODE_TIMEOUT_ERROR; };
      } else {
        missingTable_ = "P";
        missingTableKind_ = STREAM_VREF_KIND_TAG;
        missingTableCode_ = TSDB_CODE_STREAM_VTB_REF_COL_NOT_EXIST;
      }
      if (useVTableInfo) {
        SSHashObj *resolved = nullptr;
        EXPECT_EQ(TSDB_CODE_STREAM_VTABLE_NEED_REDEPLOY,
                  streamResolveVTableGroupRefs(&vnode_, &reader, -1, uids_, cols_, tags_, &resolved));
        tSimpleHashCleanup(resolved);
      } else {
        taosArrayClear(shared_.uidSlice);
        int64_t skip = 0;
        ASSERT_NE(nullptr, taosArrayPush(shared_.uidSlice, &skip));
        ASSERT_NE(nullptr, taosArrayPush(shared_.uidSlice, &uidA));
        ASSERT_NE(nullptr, taosArrayPush(shared_.uidSlice, &uidB));
        shared_.sliceCursor = 1;
        shared_.lastCheckMs = 0;

        SSTriggerWalNewRsp rsp{};
        EXPECT_EQ(TSDB_CODE_STREAM_VTABLE_NEED_REDEPLOY,
                  streamMaybeRecheckVTableCache(&vnode_, &reader, 2, &rsp));
        blockDataDestroy(static_cast<SSDataBlock *>(rsp.tableBlock));
      }
      EXPECT_EQ(TSDB_CODE_STREAM_VTABLE_NEED_REDEPLOY, shared_.terminalError);
      ASSERT_NE(nullptr, cachedPhysicalColumn(uidB, 1));
      EXPECT_EQ(202, cachedPhysicalColumn(uidB, 1)->physicalUid);
      EXPECT_EQ(2, resolveRequests_ - requestsBefore);
      EXPECT_EQ(timeoutSecondHop ? 1 : 0, rpcErrorReturns_ - timeoutsBefore);
      EXPECT_EQ(expectedResolveRequests_.size(), expectedResolveRequestIdx_);
      rpcError_ = TSDB_CODE_SUCCESS;
      resolveResponseHook_ = nullptr;
    }
  }
}

TEST_F(VnodeSparseRefResolveTest, TimeAlignLaterHopBatchTimeoutKeepsOriginalErrorWithoutPhysicalChange) {
  const int64_t uidA = 2;
  const int64_t uidB = 3;
  for (bool useVTableInfo : {false, true}) {
    SCOPED_TRACE(useVTableInfo);
    rpcError_ = TSDB_CODE_SUCCESS;
    resolveResponseHook_ = nullptr;
    streamVTableInfoCacheDestroy(&shared_);
    ASSERT_EQ(TSDB_CODE_SUCCESS, streamVTableInfoCacheInit(&shared_));
    preparePhysicalAndPartitionTagBatch(uidA, uidB);
    uidRefs_[uidA].tags.clear();
    uidRefs_[uidA].tags.push_back(makePhysicalRef(kTagCid, "V", "tag"));
    intermediateTable_ = "V";
    intermediateKind_ = STREAM_VREF_KIND_TAG;
    intermediateNextTable_ = "P";
    intermediateNextCol_ = "tag";
    expectResolveRequest({"Q", "V", "P"}, {1, 1, 1});
    expectResolveRequest({"P"}, {1});
    expectResolveRequest({"Q", "V", "P"}, {1, 1, 1});

    SStreamTriggerReaderInfo reader{};
    reader.requireLocalVtableRefs = true;
    reader.vtbCache = &shared_;
    ASSERT_EQ(TSDB_CODE_SUCCESS,
              streamResolveVTableRefChain(&vnode_, &shared_, nullptr, -1, uids_, cols_, tags_, &results_, 0));
    ASSERT_EQ(TSDB_CODE_SUCCESS, streamCacheCommitResolved(&reader, -1, cols_, tags_, &results_, 0));
    tSimpleHashCleanup(results_);
    results_ = nullptr;
    ASSERT_NE(nullptr, cachedPhysicalColumn(uidB, 1));
    ASSERT_EQ(202, cachedPhysicalColumn(uidB, 1)->physicalUid);

    int32_t requestsBefore = resolveRequests_;
    int32_t timeoutsBefore = rpcErrorReturns_;
    resolveResponseHook_ = [&]() { rpcError_ = TSDB_CODE_TIMEOUT_ERROR; };
    if (useVTableInfo) {
      SSHashObj *resolved = nullptr;
      EXPECT_EQ(TSDB_CODE_TIMEOUT_ERROR,
                streamResolveVTableGroupRefs(&vnode_, &reader, -1, uids_, cols_, tags_, &resolved));
      tSimpleHashCleanup(resolved);
    } else {
      taosArrayClear(shared_.uidSlice);
      int64_t skip = 0;
      ASSERT_NE(nullptr, taosArrayPush(shared_.uidSlice, &skip));
      ASSERT_NE(nullptr, taosArrayPush(shared_.uidSlice, &uidA));
      ASSERT_NE(nullptr, taosArrayPush(shared_.uidSlice, &uidB));
      shared_.sliceCursor = 1;
      shared_.lastCheckMs = 0;

      SSTriggerWalNewRsp rsp{};
      EXPECT_EQ(TSDB_CODE_TIMEOUT_ERROR, streamMaybeRecheckVTableCache(&vnode_, &reader, 2, &rsp));
      blockDataDestroy(static_cast<SSDataBlock *>(rsp.tableBlock));
    }
    EXPECT_EQ(TSDB_CODE_SUCCESS, shared_.terminalError);
    ASSERT_NE(nullptr, cachedPhysicalColumn(uidB, 1));
    EXPECT_EQ(202, cachedPhysicalColumn(uidB, 1)->physicalUid);
    EXPECT_EQ(2, resolveRequests_ - requestsBefore);
    EXPECT_EQ(1, rpcErrorReturns_ - timeoutsBefore);
    EXPECT_EQ(expectedResolveRequests_.size(), expectedResolveRequestIdx_);
    rpcError_ = TSDB_CODE_SUCCESS;
    resolveResponseHook_ = nullptr;
  }
}

TEST_F(VnodeSparseRefResolveTest, OrdinaryLaterHopTimeoutLatchesCompletedPhysicalUidChange) {
  const int64_t uidA = 2;
  const int64_t uidB = 3;
  for (bool useVTableInfo : {false, true}) {
    SCOPED_TRACE(useVTableInfo);
    rpcError_ = TSDB_CODE_SUCCESS;
    resolveResponseHook_ = nullptr;
    streamVTableInfoCacheDestroy(&shared_);
    ASSERT_EQ(TSDB_CODE_SUCCESS, streamVTableInfoCacheInit(&shared_));
    preparePhysicalAndPartitionTagBatch(uidA, uidB);
    uidRefs_[uidA].tags.clear();
    uidRefs_[uidA].tags.push_back(makePhysicalRef(kTagCid, "V", "tag"));
    intermediateTable_ = "V";
    intermediateKind_ = STREAM_VREF_KIND_TAG;
    intermediateNextTable_ = "P";
    intermediateNextCol_ = "tag";
    expectResolveRequest({"Q", "V", "P"}, {1, 1, 1});
    expectResolveRequest({"P"}, {1});
    expectResolveRequest({"Q", "V", "P"}, {1, 1, 1});

    SStreamTriggerReaderInfo reader{};
    taosInitRWLatch(&reader.lock);
    ASSERT_EQ(TSDB_CODE_SUCCESS, initStreamTableListInfo(&reader.tableList, UIDMAP_SINGLE));
    ASSERT_EQ(TSDB_CODE_SUCCESS, qStreamSetTableList(&reader.tableList, uidA, 0));
    ASSERT_EQ(TSDB_CODE_SUCCESS, qStreamSetTableList(&reader.tableList, uidB, 0));
    reader.vtbCache = &shared_;
    ASSERT_EQ(TSDB_CODE_SUCCESS,
              streamResolveVTableRefChain(&vnode_, &shared_, nullptr, -1, uids_, cols_, tags_, &results_, 0));
    ASSERT_EQ(TSDB_CODE_SUCCESS, streamCacheCommitResolved(&reader, -1, cols_, tags_, &results_, 0));
    tSimpleHashCleanup(results_);
    results_ = nullptr;
    ASSERT_NE(nullptr, cachedPhysicalColumn(uidB, 1));
    ASSERT_EQ(202, cachedPhysicalColumn(uidB, 1)->physicalUid);

    physicalUidByTable_["P"] = 303;
    int32_t requestsBefore = resolveRequests_;
    int32_t timeoutsBefore = rpcErrorReturns_;
    resolveResponseHook_ = [&]() { rpcError_ = TSDB_CODE_TIMEOUT_ERROR; };
    if (useVTableInfo) {
      SSHashObj *resolved = nullptr;
      EXPECT_EQ(TSDB_CODE_STREAM_VTABLE_NEED_REDEPLOY,
                streamResolveVTableGroupRefs(&vnode_, &reader, -1, uids_, cols_, tags_, &resolved));
      tSimpleHashCleanup(resolved);
    } else {
      taosArrayClear(shared_.uidSlice);
      int64_t skip = 0;
      ASSERT_NE(nullptr, taosArrayPush(shared_.uidSlice, &skip));
      ASSERT_NE(nullptr, taosArrayPush(shared_.uidSlice, &uidA));
      ASSERT_NE(nullptr, taosArrayPush(shared_.uidSlice, &uidB));
      shared_.sliceCursor = 1;
      shared_.lastCheckMs = 0;
      SSTriggerWalNewRsp rsp{};
      EXPECT_EQ(TSDB_CODE_STREAM_VTABLE_NEED_REDEPLOY,
                streamMaybeRecheckVTableCache(&vnode_, &reader, 2, &rsp));
      blockDataDestroy(static_cast<SSDataBlock *>(rsp.tableBlock));
    }
    EXPECT_EQ(2, resolveRequests_ - requestsBefore);
    EXPECT_EQ(1, rpcErrorReturns_ - timeoutsBefore);
    EXPECT_EQ(TSDB_CODE_STREAM_VTABLE_NEED_REDEPLOY, shared_.terminalError);
    ASSERT_NE(nullptr, cachedPhysicalColumn(uidB, 1));
    EXPECT_EQ(202, cachedPhysicalColumn(uidB, 1)->physicalUid);
    EXPECT_EQ(expectedResolveRequests_.size(), expectedResolveRequestIdx_);
    rpcError_ = TSDB_CODE_SUCCESS;
    resolveResponseHook_ = nullptr;
    reader.vtbCache = nullptr;
    qStreamDestroyTableInfo(&reader.tableList);
  }
}

TEST_F(VnodeSparseRefResolveTest, OrdinaryLaterHopTimeoutIgnoresRetiredCompletedUid) {
  const int64_t uidA = 2;
  const int64_t uidB = 3;
  for (bool useVTableInfo : {false, true}) {
    SCOPED_TRACE(useVTableInfo);
    rpcError_ = TSDB_CODE_SUCCESS;
    resolveResponseHook_ = nullptr;
    streamVTableInfoCacheDestroy(&shared_);
    ASSERT_EQ(TSDB_CODE_SUCCESS, streamVTableInfoCacheInit(&shared_));
    preparePhysicalAndPartitionTagBatch(uidA, uidB);
    uidRefs_[uidA].tags.clear();
    uidRefs_[uidA].tags.push_back(makePhysicalRef(kTagCid, "V", "tag"));
    intermediateTable_ = "V";
    intermediateKind_ = STREAM_VREF_KIND_TAG;
    intermediateNextTable_ = "P";
    intermediateNextCol_ = "tag";
    expectResolveRequest({"Q", "V", "P"}, {1, 1, 1});
    expectResolveRequest({"P"}, {1});
    expectResolveRequest({"Q", "V", "P"}, {1, 1, 1});

    SStreamTriggerReaderInfo reader{};
    taosInitRWLatch(&reader.lock);
    ASSERT_EQ(TSDB_CODE_SUCCESS, initStreamTableListInfo(&reader.tableList, UIDMAP_SINGLE));
    ASSERT_EQ(TSDB_CODE_SUCCESS, qStreamSetTableList(&reader.tableList, uidA, 0));
    ASSERT_EQ(TSDB_CODE_SUCCESS, qStreamSetTableList(&reader.tableList, uidB, 0));
    reader.vtbCache = &shared_;
    ASSERT_EQ(TSDB_CODE_SUCCESS,
              streamResolveVTableRefChain(&vnode_, &shared_, nullptr, -1, uids_, cols_, tags_, &results_, 0));
    ASSERT_EQ(TSDB_CODE_SUCCESS, streamCacheCommitResolved(&reader, -1, cols_, tags_, &results_, 0));
    tSimpleHashCleanup(results_);
    results_ = nullptr;
    ASSERT_NE(nullptr, cachedPhysicalColumn(uidB, 1));
    ASSERT_EQ(202, cachedPhysicalColumn(uidB, 1)->physicalUid);

    physicalUidByTable_["P"] = 303;
    resolveResponseHook_ = [&]() {
      rpcError_ = TSDB_CODE_TIMEOUT_ERROR;
      taosWLockLatch(&reader.lock);
      EXPECT_EQ(TSDB_CODE_SUCCESS, qStreamRemoveTableListAtVersion(&reader.tableList, uidB, 10));
      taosWUnLockLatch(&reader.lock);
    };
    if (useVTableInfo) {
      SSHashObj *resolved = nullptr;
      EXPECT_EQ(TSDB_CODE_TIMEOUT_ERROR,
                streamResolveVTableGroupRefs(&vnode_, &reader, -1, uids_, cols_, tags_, &resolved));
      tSimpleHashCleanup(resolved);
    } else {
      taosArrayClear(shared_.uidSlice);
      int64_t skip = 0;
      ASSERT_NE(nullptr, taosArrayPush(shared_.uidSlice, &skip));
      ASSERT_NE(nullptr, taosArrayPush(shared_.uidSlice, &uidA));
      ASSERT_NE(nullptr, taosArrayPush(shared_.uidSlice, &uidB));
      shared_.sliceCursor = 1;
      shared_.lastCheckMs = 0;
      SSTriggerWalNewRsp rsp{};
      EXPECT_EQ(TSDB_CODE_TIMEOUT_ERROR, streamMaybeRecheckVTableCache(&vnode_, &reader, 2, &rsp));
      blockDataDestroy(static_cast<SSDataBlock *>(rsp.tableBlock));
    }
    EXPECT_EQ(TSDB_CODE_SUCCESS, shared_.terminalError);
    ASSERT_NE(nullptr, cachedPhysicalColumn(uidB, 1));
    EXPECT_EQ(202, cachedPhysicalColumn(uidB, 1)->physicalUid);
    EXPECT_EQ(expectedResolveRequests_.size(), expectedResolveRequestIdx_);
    rpcError_ = TSDB_CODE_SUCCESS;
    resolveResponseHook_ = nullptr;
    reader.vtbCache = nullptr;
    qStreamDestroyTableInfo(&reader.tableList);
  }
}

TEST_F(VnodeSparseRefResolveTest, TimeAlignSameHopLocalPhysicalUidSurvivesRemoteTimeout) {
  const int64_t uidA = 2;
  const int64_t uidB = 3;
  for (bool useVTableInfo : {false, true}) {
    SCOPED_TRACE(useVTableInfo);
    rpcError_ = TSDB_CODE_SUCCESS;
    resolveResponseHook_ = nullptr;
    splitLocalRemoteRoute_ = true;
    timeoutResolveTable_.clear();
    streamVTableInfoCacheDestroy(&shared_);
    ASSERT_EQ(TSDB_CODE_SUCCESS, streamVTableInfoCacheInit(&shared_));
    preparePhysicalAndPartitionTagBatch(uidA, uidB);
    uidRefs_.clear();
    uidRefs_[uidA].cols.push_back(makePhysicalRef(1, "Q", "q"));
    uidRefs_[uidA].tags.push_back(makePhysicalRef(kTagCid, "V", "tag"));
    uidRefs_[uidB].cols.push_back(makePhysicalRef(1, "P", "p"));
    expectResolveRequest({"V"}, {1});
    expectResolveRequest({"V"}, {1});

    physicalTableUid_ = 202;
    stub_.set(metaGetTableEntryByName, lookupPhysicalTableByName);
    SStreamTriggerReaderInfo reader{};
    reader.requireLocalVtableRefs = true;
    reader.vtbCache = &shared_;
    ASSERT_EQ(TSDB_CODE_SUCCESS,
              streamResolveVTableRefChain(&vnode_, &shared_, nullptr, -1, uids_, cols_, tags_, &results_, 0));
    ASSERT_EQ(TSDB_CODE_SUCCESS, streamCacheCommitResolved(&reader, -1, cols_, tags_, &results_, 0));
    tSimpleHashCleanup(results_);
    results_ = nullptr;
    ASSERT_NE(nullptr, cachedPhysicalColumn(uidB, 1));
    ASSERT_EQ(202, cachedPhysicalColumn(uidB, 1)->physicalUid);

    // A changes reference name, so only B's same-name P.p binding can prove
    // that the second source of the deduplicated P request was inspected.
    uidRefs_[uidA].cols[0] = makePhysicalRef(1, "P", "p");
    physicalTableUid_ = 303;
    timeoutResolveTable_ = "V";
    int32_t requestsBefore = resolveRequests_;
    int32_t timeoutsBefore = resolveTimeoutReturns_;
    if (useVTableInfo) {
      SSHashObj *resolved = nullptr;
      EXPECT_EQ(TSDB_CODE_STREAM_VTABLE_NEED_REDEPLOY,
                streamResolveVTableGroupRefs(&vnode_, &reader, -1, uids_, cols_, tags_, &resolved));
      tSimpleHashCleanup(resolved);
    } else {
      taosArrayClear(shared_.uidSlice);
      int64_t skip = 0;
      ASSERT_NE(nullptr, taosArrayPush(shared_.uidSlice, &skip));
      ASSERT_NE(nullptr, taosArrayPush(shared_.uidSlice, &uidA));
      ASSERT_NE(nullptr, taosArrayPush(shared_.uidSlice, &uidB));
      shared_.sliceCursor = 1;
      shared_.lastCheckMs = 0;
      SSTriggerWalNewRsp rsp{};
      EXPECT_EQ(TSDB_CODE_STREAM_VTABLE_NEED_REDEPLOY,
                streamMaybeRecheckVTableCache(&vnode_, &reader, 2, &rsp));
      blockDataDestroy(static_cast<SSDataBlock *>(rsp.tableBlock));
    }
    EXPECT_EQ(1, resolveRequests_ - requestsBefore);
    EXPECT_EQ(1, resolveTimeoutReturns_ - timeoutsBefore);
    EXPECT_EQ(TSDB_CODE_STREAM_VTABLE_NEED_REDEPLOY, shared_.terminalError);
    ASSERT_NE(nullptr, cachedPhysicalColumn(uidB, 1));
    EXPECT_EQ(202, cachedPhysicalColumn(uidB, 1)->physicalUid);
    EXPECT_EQ(expectedResolveRequests_.size(), expectedResolveRequestIdx_);
    splitLocalRemoteRoute_ = false;
    timeoutResolveTable_.clear();
  }
}

TEST_F(VnodeSparseRefResolveTest, RemotePhysicalUidSurvivesSiblingRemoteTimeout) {
  const int64_t uidA = 2;
  const int64_t uidB = 3;
  for (bool useVTableInfo : {false, true}) {
    for (const char *timeoutTable : {"P", "V"}) {
      SCOPED_TRACE(useVTableInfo);
      SCOPED_TRACE(timeoutTable);
      rpcError_ = TSDB_CODE_SUCCESS;
      resolveResponseHook_ = nullptr;
      timeoutResolveTable_.clear();
      streamVTableInfoCacheDestroy(&shared_);
      ASSERT_EQ(TSDB_CODE_SUCCESS, streamVTableInfoCacheInit(&shared_));
      preparePhysicalAndPartitionTagBatch(uidA, uidB);
      splitLocalRemoteRoute_ = false;
      allRemoteSplit_ = true;
      allowUnorderedResolveRequests_ = true;
      uidRefs_.clear();
      uidRefs_[uidA].cols.push_back(makePhysicalRef(1, "P", "p"));
      uidRefs_[uidB].cols.push_back(makePhysicalRef(1, "V", "p"));
      physicalUidByTable_["P"] = 202;
      physicalUidByTable_["V"] = 202;

      SStreamTriggerReaderInfo reader{};
      reader.requireLocalVtableRefs = useVTableInfo;
      reader.vtbCache = &shared_;
      ASSERT_EQ(TSDB_CODE_SUCCESS,
                streamResolveVTableRefChain(&vnode_, &shared_, nullptr, -1, uids_, cols_, tags_, &results_, 0));
      ASSERT_EQ(TSDB_CODE_SUCCESS, streamCacheCommitResolved(&reader, -1, cols_, tags_, &results_, 0));
      tSimpleHashCleanup(results_);
      results_ = nullptr;
      ASSERT_NE(nullptr, cachedPhysicalColumn(uidA, 1));
      ASSERT_NE(nullptr, cachedPhysicalColumn(uidB, 1));
      EXPECT_EQ(202, cachedPhysicalColumn(uidA, 1)->physicalUid);
      EXPECT_EQ(202, cachedPhysicalColumn(uidB, 1)->physicalUid);

      ASSERT_EQ(2u, resolveRequestRecords_.size());
      std::vector<std::string> requested;
      for (const auto &record : resolveRequestRecords_) {
        ASSERT_EQ(1u, record.tables.size());
        ASSERT_EQ(1u, record.colCounts.size());
        EXPECT_EQ(1, record.colCounts[0]);
        requested.push_back(record.tables[0]);
      }
      std::sort(requested.begin(), requested.end());
      EXPECT_EQ((std::vector<std::string>{"P", "V"}), requested);
      resolveRequestRecords_.clear();

      physicalUidByTable_["P"] = 303;
      physicalUidByTable_["V"] = 303;
      timeoutResolveTable_ = timeoutTable;
      int32_t requestsBefore = resolveRequests_;
      int32_t timeoutsBefore = resolveTimeoutReturns_;
      if (useVTableInfo) {
        SSHashObj *resolved = nullptr;
        EXPECT_EQ(TSDB_CODE_STREAM_VTABLE_NEED_REDEPLOY,
                  streamResolveVTableGroupRefs(&vnode_, &reader, -1, uids_, cols_, tags_, &resolved));
        tSimpleHashCleanup(resolved);
      } else {
        taosArrayClear(shared_.uidSlice);
        int64_t skip = 0;
        ASSERT_NE(nullptr, taosArrayPush(shared_.uidSlice, &skip));
        ASSERT_NE(nullptr, taosArrayPush(shared_.uidSlice, &uidA));
        ASSERT_NE(nullptr, taosArrayPush(shared_.uidSlice, &uidB));
        shared_.sliceCursor = 1;
        shared_.lastCheckMs = 0;
        SSTriggerWalNewRsp rsp{};
        EXPECT_EQ(TSDB_CODE_STREAM_VTABLE_NEED_REDEPLOY,
                  streamMaybeRecheckVTableCache(&vnode_, &reader, 2, &rsp));
        blockDataDestroy(static_cast<SSDataBlock *>(rsp.tableBlock));
      }
      EXPECT_EQ(TSDB_CODE_STREAM_VTABLE_NEED_REDEPLOY, shared_.terminalError);
      EXPECT_EQ(202, cachedPhysicalColumn(uidA, 1)->physicalUid);
      EXPECT_EQ(202, cachedPhysicalColumn(uidB, 1)->physicalUid);
      EXPECT_EQ(2, resolveRequests_ - requestsBefore);
      EXPECT_EQ(1, resolveTimeoutReturns_ - timeoutsBefore);

      ASSERT_EQ(2u, resolveRequestRecords_.size());
      requested.clear();
      for (const auto &record : resolveRequestRecords_) {
        ASSERT_EQ(1u, record.tables.size());
        ASSERT_EQ(1u, record.colCounts.size());
        EXPECT_EQ(1, record.colCounts[0]);
        requested.push_back(record.tables[0]);
      }
      std::sort(requested.begin(), requested.end());
      EXPECT_EQ((std::vector<std::string>{"P", "V"}), requested);
      timeoutResolveTable_.clear();
    }
  }
}

TEST_F(VnodeSparseRefResolveTest, RemotePhysicalUidSurvivesDeferredSiblingCallback) {
  const int64_t uidA = 2;
  const int64_t uidB = 3;
  stub_.set(tsem2_timewait, forceTimewaitTimeout);
  for (bool useVTableInfo : {false, true}) {
    SCOPED_TRACE(useVTableInfo);
    rpcError_ = TSDB_CODE_SUCCESS;
    resolveResponseHook_ = nullptr;
    timeoutResolveTable_.clear();
    streamVTableInfoCacheDestroy(&shared_);
    ASSERT_EQ(TSDB_CODE_SUCCESS, streamVTableInfoCacheInit(&shared_));
    preparePhysicalAndPartitionTagBatch(uidA, uidB);
    splitLocalRemoteRoute_ = false;
    allRemoteSplit_ = true;
    allowUnorderedResolveRequests_ = true;
    uidRefs_.clear();
    uidRefs_[uidA].cols.push_back(makePhysicalRef(1, "P", "p"));
    uidRefs_[uidB].cols.push_back(makePhysicalRef(1, "V", "p"));
    physicalUidByTable_["P"] = 202;
    physicalUidByTable_["V"] = 202;

    SStreamTriggerReaderInfo reader{};
    reader.requireLocalVtableRefs = useVTableInfo;
    reader.vtbCache = &shared_;
    ASSERT_EQ(TSDB_CODE_SUCCESS,
              streamResolveVTableRefChain(&vnode_, &shared_, nullptr, -1, uids_, cols_, tags_, &results_, 0));
    ASSERT_EQ(TSDB_CODE_SUCCESS, streamCacheCommitResolved(&reader, -1, cols_, tags_, &results_, 0));
    tSimpleHashCleanup(results_);
    results_ = nullptr;
    ASSERT_NE(nullptr, cachedPhysicalColumn(uidA, 1));
    ASSERT_NE(nullptr, cachedPhysicalColumn(uidB, 1));
    EXPECT_EQ(202, cachedPhysicalColumn(uidA, 1)->physicalUid);
    EXPECT_EQ(202, cachedPhysicalColumn(uidB, 1)->physicalUid);

    resolveRequestRecords_.clear();
    physicalUidByTable_["P"] = 303;
    physicalUidByTable_["V"] = 303;
    deferResolveCallbackTable_ = "V";
    int32_t requestsBefore = resolveRequests_;
    int32_t timeoutReturnsBefore = resolveTimeoutReturns_;
    if (useVTableInfo) {
      SSHashObj *resolved = nullptr;
      EXPECT_EQ(TSDB_CODE_STREAM_VTABLE_NEED_REDEPLOY,
                streamResolveVTableGroupRefs(&vnode_, &reader, -1, uids_, cols_, tags_, &resolved));
      tSimpleHashCleanup(resolved);
    } else {
      taosArrayClear(shared_.uidSlice);
      int64_t skip = 0;
      ASSERT_NE(nullptr, taosArrayPush(shared_.uidSlice, &skip));
      ASSERT_NE(nullptr, taosArrayPush(shared_.uidSlice, &uidA));
      ASSERT_NE(nullptr, taosArrayPush(shared_.uidSlice, &uidB));
      shared_.sliceCursor = 1;
      shared_.lastCheckMs = 0;
      SSTriggerWalNewRsp rsp{};
      EXPECT_EQ(TSDB_CODE_STREAM_VTABLE_NEED_REDEPLOY,
                streamMaybeRecheckVTableCache(&vnode_, &reader, 2, &rsp));
      blockDataDestroy(static_cast<SSDataBlock *>(rsp.tableBlock));
    }
    EXPECT_EQ(TSDB_CODE_STREAM_VTABLE_NEED_REDEPLOY, shared_.terminalError);
    EXPECT_EQ(202, cachedPhysicalColumn(uidA, 1)->physicalUid);
    EXPECT_EQ(202, cachedPhysicalColumn(uidB, 1)->physicalUid);
    EXPECT_EQ(2, resolveRequests_ - requestsBefore);
    EXPECT_EQ(0, resolveTimeoutReturns_ - timeoutReturnsBefore);
    ASSERT_EQ(1u, deferredResolveRsps_.size());

    // The late callback must release the abandoned handle without changing the
    // latched redeploy decision or replacing the old cache with UID 303.
    flushDeferredResolveCallbacks(true);
    EXPECT_TRUE(deferredResolveRsps_.empty());
    EXPECT_EQ(TSDB_CODE_STREAM_VTABLE_NEED_REDEPLOY, shared_.terminalError);
    EXPECT_EQ(202, cachedPhysicalColumn(uidA, 1)->physicalUid);
    EXPECT_EQ(202, cachedPhysicalColumn(uidB, 1)->physicalUid);
    deferResolveCallbackTable_.clear();
  }
}

TEST_F(VnodeSparseRefResolveTest, SameHopCacheHitPhysicalUidSurvivesSiblingTimeout) {
  const int64_t uidA = 2;
  const int64_t uidB = 3;
  const int64_t uidC = 4;
  for (bool useVTableInfo : {false, true}) {
    SCOPED_TRACE(useVTableInfo);
    rpcError_ = TSDB_CODE_SUCCESS;
    resolveResponseHook_ = nullptr;
    timeoutResolveTable_.clear();
    streamVTableInfoCacheDestroy(&shared_);
    ASSERT_EQ(TSDB_CODE_SUCCESS, streamVTableInfoCacheInit(&shared_));
    preparePhysicalAndPartitionTagBatch(uidA, uidB);
    taosArrayClear(uids_);
    taosArrayClear(cols_);
    taosArrayClear(tags_);
    uidRefs_.clear();
    uidRefs_[uidA].cols.push_back(makePhysicalRef(1, "Q", "q"));
    uidRefs_[uidB].cols.push_back(makePhysicalRef(1, "V", "a"));
    uidRefs_[uidC].cols.push_back(makePhysicalRef(1, "W", "b"));
    ASSERT_NE(nullptr, taosArrayPush(uids_, &uidA));
    ASSERT_NE(nullptr, taosArrayPush(uids_, &uidB));
    ASSERT_NE(nullptr, taosArrayPush(uids_, &uidC));
    col_id_t cid = 1;
    ASSERT_NE(nullptr, taosArrayPush(cols_, &cid));
    intermediateTargets_["V"] = {"P", "p"};
    intermediateTargets_["W"] = {"P", "q"};
    physicalUidByTable_["P"] = 202;
    expectResolveRequest({"Q", "V", "W"}, {1, 1, 1});
    expectResolveRequest({"P"}, {2});

    SStreamTriggerReaderInfo reader{};
    reader.requireLocalVtableRefs = useVTableInfo;
    reader.vtbCache = &shared_;
    ASSERT_EQ(TSDB_CODE_SUCCESS,
              streamResolveVTableRefChain(&vnode_, &shared_, nullptr, -1, uids_, cols_, tags_, &results_, 0));
    ASSERT_EQ(TSDB_CODE_SUCCESS, streamCacheCommitResolved(&reader, -1, cols_, tags_, &results_, 0));
    tSimpleHashCleanup(results_);
    results_ = nullptr;
    ASSERT_NE(nullptr, cachedPhysicalColumn(uidB, 1));
    ASSERT_NE(nullptr, cachedPhysicalColumn(uidC, 1));
    EXPECT_EQ(202, cachedPhysicalColumn(uidB, 1)->physicalUid);
    EXPECT_EQ(202, cachedPhysicalColumn(uidC, 1)->physicalUid);

    uidRefs_[uidA].cols[0] = makePhysicalRef(1, "P", "p");
    physicalUidByTable_["P"] = 303;
    resolveResponseHook_ = [&]() { timeoutResolveTable_ = "P"; };
    expectResolveRequest({"P", "V", "W"}, {1, 1, 1});
    expectResolveRequest({"P"}, {1});
    int32_t requestsBefore = resolveRequests_;
    int32_t timeoutsBefore = resolveTimeoutReturns_;
    if (useVTableInfo) {
      SSHashObj *resolved = nullptr;
      EXPECT_EQ(TSDB_CODE_STREAM_VTABLE_NEED_REDEPLOY,
                streamResolveVTableGroupRefs(&vnode_, &reader, -1, uids_, cols_, tags_, &resolved));
      tSimpleHashCleanup(resolved);
    } else {
      taosArrayClear(shared_.uidSlice);
      int64_t skip = 0;
      ASSERT_NE(nullptr, taosArrayPush(shared_.uidSlice, &skip));
      ASSERT_NE(nullptr, taosArrayPush(shared_.uidSlice, &uidA));
      ASSERT_NE(nullptr, taosArrayPush(shared_.uidSlice, &uidB));
      ASSERT_NE(nullptr, taosArrayPush(shared_.uidSlice, &uidC));
      shared_.sliceCursor = 1;
      shared_.lastCheckMs = 0;
      SSTriggerWalNewRsp rsp{};
      EXPECT_EQ(TSDB_CODE_STREAM_VTABLE_NEED_REDEPLOY,
                streamMaybeRecheckVTableCache(&vnode_, &reader, 2, &rsp));
      blockDataDestroy(static_cast<SSDataBlock *>(rsp.tableBlock));
    }
    EXPECT_EQ(TSDB_CODE_STREAM_VTABLE_NEED_REDEPLOY, shared_.terminalError);
    ASSERT_NE(nullptr, cachedPhysicalColumn(uidB, 1));
    EXPECT_EQ(202, cachedPhysicalColumn(uidB, 1)->physicalUid);
    EXPECT_EQ(2, resolveRequests_ - requestsBefore);
    EXPECT_EQ(1, resolveTimeoutReturns_ - timeoutsBefore);
    EXPECT_EQ(expectedResolveRequests_.size(), expectedResolveRequestIdx_);
    resolveResponseHook_ = nullptr;
    timeoutResolveTable_.clear();
  }
}

TEST_F(VnodeSparseRefResolveTest, OrdinaryRecheckSkipsRetiredUidInOldSlice) {
  const int64_t  uid = 2;
  const col_id_t cid = 1;
  SStreamTriggerReaderInfo reader{};
  taosInitRWLatch(&reader.lock);
  ASSERT_EQ(TSDB_CODE_SUCCESS, initStreamTableListInfo(&reader.tableList, UIDMAP_SINGLE));
  ASSERT_EQ(TSDB_CODE_SUCCESS, qStreamSetTableList(&reader.tableList, uid, 0));
  prepareSinglePhysicalColumnCache(&reader, uid, 202);
  ASSERT_NE(nullptr, cachedPhysicalColumn(uid, cid));

  // The old slice still contains uid 2, but the reader has already retired it.
  ASSERT_EQ(TSDB_CODE_SUCCESS, qStreamRemoveTableList(&reader.tableList, uid));
  ASSERT_EQ(TSDB_CODE_SUCCESS, qStreamSetTableList(&reader.tableList, 3, 0));
  physicalUid_ = 303;
  taosArrayClear(shared_.uidSlice);
  int64_t skip = 0;
  ASSERT_NE(nullptr, taosArrayPush(shared_.uidSlice, &skip));
  ASSERT_NE(nullptr, taosArrayPush(shared_.uidSlice, &uid));
  shared_.sliceCursor = 1;
  shared_.lastCheckMs = 0;

  int32_t requestsBefore = resolveRequests_;
  SSTriggerWalNewRsp rsp{};
  EXPECT_EQ(TSDB_CODE_SUCCESS, streamMaybeRecheckVTableCache(&vnode_, &reader, 2, &rsp));
  EXPECT_EQ(TSDB_CODE_SUCCESS, shared_.terminalError);
  EXPECT_EQ(0, rsp.totalRows);
  EXPECT_EQ(requestsBefore, resolveRequests_);

  reader.vtbCache = nullptr;
  qStreamDestroyTableInfo(&reader.tableList);
}

TEST_F(VnodeSparseRefResolveTest, MembershipUpdateEvictsRetiredVtableCacheWithoutManualCleanup) {
  const int64_t uid = 2;
  const col_id_t cid = 1;
  SStreamTriggerReaderInfo reader{};
  taosInitRWLatch(&reader.lock);
  ASSERT_EQ(TSDB_CODE_SUCCESS, initStreamTableListInfo(&reader.tableList, UIDMAP_SINGLE));
  reader.isVtableStream = true;
  reader.vtbCache = &shared_;
  ASSERT_EQ(TSDB_CODE_SUCCESS, qStreamSetTableList(&reader.tableList, uid, 0));
  prepareSinglePhysicalColumnCache(&reader, uid, 202);
  ASSERT_NE(nullptr, cachedPhysicalColumn(uid, cid));

  ASSERT_EQ(TSDB_CODE_SUCCESS, vnodeStreamTestRemoveVtableMember(&reader, uid, 10));
  EXPECT_EQ(nullptr, cachedPhysicalColumn(uid, cid));

  reader.vtbCache = nullptr;
  qStreamDestroyTableInfo(&reader.tableList);
}

TEST_F(VnodeSparseRefResolveTest, RefResolvePreservesTransientTableLookupError) {
  stub_.set(metaGetTableEntryByName, lookupTableByName);
  stub_.set(tmsgSendRsp, captureRpcRsp);

  auto resolveBatchCode = [&](int32_t lookupError) {
    tableLookupError_ = lookupError;
    SVTableRefResolveReq req = {};
    req.ver = -1;
    req.groups = taosArrayInit(1, sizeof(SVTableRefResolveGroupItem));
    EXPECT_NE(nullptr, req.groups);
    SVTableRefResolveGroupItem group = {};
    tstrncpy(group.dbName, "db", sizeof(group.dbName));
    tstrncpy(group.tableName, "remote", sizeof(group.tableName));
    group.cols = taosArrayInit(1, sizeof(SVTableRefResolveColSpec));
    EXPECT_NE(nullptr, group.cols);
    SVTableRefResolveColSpec col = {};
    tstrncpy(col.colName, "pressure", sizeof(col.colName));
    col.kind = STREAM_VREF_KIND_COL;
    EXPECT_NE(nullptr, taosArrayPush(group.cols, &col));
    EXPECT_NE(nullptr, taosArrayPush(req.groups, &group));

    int32_t len = tSerializeSVTableRefResolveReq(nullptr, 0, &req);
    std::vector<char> body(sizeof(SMsgHead) + len, 0);
    EXPECT_EQ(len, tSerializeSVTableRefResolveReq(body.data() + sizeof(SMsgHead), len, &req));
    SRpcMsg msg = {};
    msg.msgType = TDMT_VND_VTABLE_REF_RESOLVE;
    msg.pCont = body.data();
    msg.contLen = static_cast<int32_t>(body.size());
    rpcRsp_.clear();
    rpcRspCode_ = 0;
    EXPECT_EQ(0, vnodeProcessVTableRefResolveReq(&vnode_, &msg));
    EXPECT_EQ(0, rpcRspCode_);

    SVTableRefResolveRsp rsp = {};
    int32_t itemCode = 0;
    EXPECT_FALSE(rpcRsp_.empty());
    if (!rpcRsp_.empty()) {
      EXPECT_EQ(0, tDeserializeSVTableRefResolveRsp(rpcRsp_.data(), static_cast<int32_t>(rpcRsp_.size()), &rsp));
      EXPECT_EQ(1u, taosArrayGetSize(rsp.items));
      if (taosArrayGetSize(rsp.items) == 1) {
        auto *item = static_cast<SVTableRefResolveRspItem *>(taosArrayGet(rsp.items, 0));
        itemCode = item->code;
      }
    }
    tFreeSVTableRefResolveRsp(&rsp);
    tFreeSVTableRefResolveReq(&req);
    return itemCode;
  };

  EXPECT_EQ(TSDB_CODE_FILE_CORRUPTED, resolveBatchCode(TSDB_CODE_FILE_CORRUPTED));
  EXPECT_EQ(TSDB_CODE_STREAM_VTB_REF_TABLE_NOT_EXIST, resolveBatchCode(TSDB_CODE_PAR_TABLE_NOT_EXIST));

  routeVgId_ = 7;
  taosArrayClear(uids_);
  taosArrayClear(cols_);
  taosArrayClear(tags_);
  columnCount_ = 1;
  column_ = makePhysicalRef(1, "remote", "pressure");
  col_id_t cid = 1;
  int64_t uid = 2;
  ASSERT_NE(nullptr, taosArrayPush(cols_, &cid));
  ASSERT_NE(nullptr, taosArrayPush(uids_, &uid));
  int32_t itemErr = 0;
  tableLookupError_ = TSDB_CODE_FILE_CORRUPTED;
  ASSERT_EQ(TSDB_CODE_SUCCESS,
            streamResolveVTableRefChainWithErr(&vnode_, &shared_, nullptr, -1, uids_, cols_, tags_, &results_,
                                               &itemErr, 0));
  EXPECT_EQ(TSDB_CODE_FILE_CORRUPTED, itemErr);
  tSimpleHashCleanup(results_);
  results_ = nullptr;

  itemErr = 0;
  tableLookupError_ = TSDB_CODE_PAR_TABLE_NOT_EXIST;
  ASSERT_EQ(TSDB_CODE_SUCCESS,
            streamResolveVTableRefChainWithErr(&vnode_, &shared_, nullptr, -1, uids_, cols_, tags_, &results_,
                                               &itemErr, 0));
  EXPECT_EQ(TSDB_CODE_STREAM_VTB_REF_TABLE_NOT_EXIST, itemErr);
  tSimpleHashCleanup(results_);
  results_ = nullptr;
}

TEST_F(VnodeSparseRefResolveTest, PhysicalUidPropagatesFromMetadataToGroupAndLocalResolve) {
  const tb_uid_t expectedUid = 777;
  physicalTableUid_ = expectedUid;
  tableLookupError_ = TSDB_CODE_SUCCESS;
  stub_.set(metaGetTableEntryByName, lookupPhysicalTableByName);
  stub_.set(tmsgSendRsp, captureRpcRsp);

  SVTableRefResolveReq req = {};
  req.ver = -1;
  req.groups = taosArrayInit(1, sizeof(SVTableRefResolveGroupItem));
  ASSERT_NE(nullptr, req.groups);
  SVTableRefResolveGroupItem group = {};
  tstrncpy(group.dbName, "db", sizeof(group.dbName));
  tstrncpy(group.tableName, "physical", sizeof(group.tableName));
  group.cols = taosArrayInit(1, sizeof(SVTableRefResolveColSpec));
  ASSERT_NE(nullptr, group.cols);
  SVTableRefResolveColSpec col = {};
  tstrncpy(col.colName, "pressure", sizeof(col.colName));
  col.kind = STREAM_VREF_KIND_COL;
  ASSERT_NE(nullptr, taosArrayPush(group.cols, &col));
  ASSERT_NE(nullptr, taosArrayPush(req.groups, &group));

  int32_t len = tSerializeSVTableRefResolveReq(nullptr, 0, &req);
  ASSERT_GT(len, 0);
  std::vector<char> body(sizeof(SMsgHead) + len, 0);
  ASSERT_EQ(len, tSerializeSVTableRefResolveReq(body.data() + sizeof(SMsgHead), len, &req));
  SRpcMsg msg = {};
  msg.msgType = TDMT_VND_VTABLE_REF_RESOLVE;
  msg.pCont = body.data();
  msg.contLen = static_cast<int32_t>(body.size());
  rpcRsp_.clear();
  rpcRspCode_ = 0;
  ASSERT_EQ(TSDB_CODE_SUCCESS, vnodeProcessVTableRefResolveReq(&vnode_, &msg));
  ASSERT_EQ(TSDB_CODE_SUCCESS, rpcRspCode_);
  ASSERT_FALSE(rpcRsp_.empty());

  SVTableRefResolveRsp rsp = {};
  ASSERT_EQ(TSDB_CODE_SUCCESS,
            tDeserializeSVTableRefResolveRsp(rpcRsp_.data(), static_cast<int32_t>(rpcRsp_.size()), &rsp));
  ASSERT_EQ(1u, taosArrayGetSize(rsp.items));
  auto *item = static_cast<SVTableRefResolveRspItem *>(taosArrayGet(rsp.items, 0));
  EXPECT_EQ(TSDB_CODE_SUCCESS, item->code);
  EXPECT_TRUE(item->terminated);
  EXPECT_EQ(expectedUid, item->physicalUid);
  tFreeSVTableRefResolveRsp(&rsp);
  tFreeSVTableRefResolveReq(&req);

  routeVgId_ = TD_VID(&vnode_);
  taosArrayClear(uids_);
  taosArrayClear(cols_);
  taosArrayClear(tags_);
  const col_id_t cid = 1;
  const int64_t uid = 2;
  columnCount_ = 1;
  column_ = makePhysicalRef(cid, "physical", "pressure");
  ASSERT_NE(nullptr, taosArrayPush(cols_, &cid));
  ASSERT_NE(nullptr, taosArrayPush(uids_, &uid));
  ASSERT_EQ(TSDB_CODE_SUCCESS,
            streamResolveVTableRefChain(&vnode_, &shared_, nullptr, -1, uids_, cols_, tags_, &results_, 0));
  ASSERT_NE(nullptr, results_);
  auto **ppRes = static_cast<SVTableResolveResult **>(tSimpleHashGet(results_, &uid, sizeof(uid)));
  ASSERT_NE(nullptr, ppRes);
  ASSERT_NE(nullptr, *ppRes);
  auto **ppItem = static_cast<SColResolveItem **>(tSimpleHashGet((*ppRes)->colMap, &cid, sizeof(cid)));
  ASSERT_NE(nullptr, ppItem);
  ASSERT_NE(nullptr, *ppItem);
  EXPECT_EQ(expectedUid, (*ppItem)->physicalUid);
  EXPECT_STREQ("physical", (*ppItem)->refTableName);
  tSimpleHashCleanup(results_);
  results_ = nullptr;
}

TEST_F(VnodeSparseRefResolveTest, ParentStableLookupPreservesTransientError) {
  stub_.set(metaGetTableEntryByName, lookupVirtualChildTable);
  stub_.set(metaReaderGetTableEntryByUid, readVirtualChildParentEntry);
  stub_.set(tmsgSendRsp, captureRpcRsp);

  auto resolveParentError = [&](int32_t lookupError) {
    stableLookupError_ = lookupError;
    SVTableRefResolveReq req = {};
    req.ver = -1;
    req.groups = taosArrayInit(1, sizeof(SVTableRefResolveGroupItem));
    EXPECT_NE(nullptr, req.groups);
    SVTableRefResolveGroupItem group = {};
    tstrncpy(group.dbName, "db", sizeof(group.dbName));
    tstrncpy(group.tableName, "vchild", sizeof(group.tableName));
    group.cols = taosArrayInit(1, sizeof(SVTableRefResolveColSpec));
    EXPECT_NE(nullptr, group.cols);
    SVTableRefResolveColSpec col = {};
    tstrncpy(col.colName, "pressure", sizeof(col.colName));
    col.kind = STREAM_VREF_KIND_COL;
    EXPECT_NE(nullptr, taosArrayPush(group.cols, &col));
    EXPECT_NE(nullptr, taosArrayPush(req.groups, &group));

    int32_t len = tSerializeSVTableRefResolveReq(nullptr, 0, &req);
    std::vector<char> body(sizeof(SMsgHead) + len, 0);
    EXPECT_EQ(len, tSerializeSVTableRefResolveReq(body.data() + sizeof(SMsgHead), len, &req));
    SRpcMsg msg = {};
    msg.msgType = TDMT_VND_VTABLE_REF_RESOLVE;
    msg.pCont = body.data();
    msg.contLen = static_cast<int32_t>(body.size());
    rpcRsp_.clear();
    rpcRspCode_ = 0;
    EXPECT_EQ(0, vnodeProcessVTableRefResolveReq(&vnode_, &msg));
    EXPECT_EQ(0, rpcRspCode_);

    SVTableRefResolveRsp rsp = {};
    int32_t itemCode = 0;
    EXPECT_FALSE(rpcRsp_.empty());
    if (!rpcRsp_.empty()) {
      EXPECT_EQ(0, tDeserializeSVTableRefResolveRsp(rpcRsp_.data(), static_cast<int32_t>(rpcRsp_.size()), &rsp));
      EXPECT_EQ(1u, taosArrayGetSize(rsp.items));
      if (taosArrayGetSize(rsp.items) == 1) {
        auto *item = static_cast<SVTableRefResolveRspItem *>(taosArrayGet(rsp.items, 0));
        itemCode = item->code;
      }
    }
    tFreeSVTableRefResolveRsp(&rsp);
    tFreeSVTableRefResolveReq(&req);
    return itemCode;
  };

  EXPECT_EQ(TSDB_CODE_FILE_CORRUPTED, resolveParentError(TSDB_CODE_FILE_CORRUPTED));
  EXPECT_EQ(TSDB_CODE_STREAM_VTB_REF_TABLE_NOT_EXIST, resolveParentError(TSDB_CODE_PAR_TABLE_NOT_EXIST));
  EXPECT_EQ(TSDB_CODE_STREAM_VTB_REF_TABLE_NOT_EXIST, resolveParentError(TSDB_CODE_TDB_TABLE_NOT_EXIST));

  // Also cover the local one-hop path that opens the virtual child's parent
  // stable on demand instead of preloading it through the grouped resolver.
  routeVgId_ = TD_VID(&vnode_);
  tableLookupError_ = TSDB_CODE_SUCCESS;
  stableLookupError_ = TSDB_CODE_FILE_CORRUPTED;
  taosArrayClear(uids_);
  taosArrayClear(cols_);
  taosArrayClear(tags_);
  columnList_.clear();
  columnList_.push_back(makePhysicalRef(1, "vchild", "pressure"));
  int64_t  uid = 2;
  col_id_t cid = 1;
  ASSERT_NE(nullptr, taosArrayPush(uids_, &uid));
  ASSERT_NE(nullptr, taosArrayPush(cols_, &cid));
  int32_t itemErr = TSDB_CODE_SUCCESS;
  ASSERT_EQ(TSDB_CODE_SUCCESS,
            streamResolveVTableRefChainWithErr(&vnode_, &shared_, nullptr, -1, uids_, cols_, tags_, &results_,
                                               &itemErr, 0));
  EXPECT_EQ(TSDB_CODE_FILE_CORRUPTED, itemErr);
  tSimpleHashCleanup(results_);
  results_ = nullptr;
}

TEST_F(VnodeSparseRefResolveTest, TransientPhysicalTableLookupErrorDoesNotLatchRedeploy) {
  SStreamTriggerReaderInfo reader{};
  const int64_t uid = 2;
  const col_id_t cid = 1;
  prepareSinglePhysicalColumnCache(&reader, uid, 101);
  ASSERT_NE(nullptr, cachedPhysicalColumn(uid, cid));

  itemError_ = TSDB_CODE_FILE_CORRUPTED;
  int64_t skip = 0;
  taosArrayClear(shared_.uidSlice);
  ASSERT_NE(nullptr, taosArrayPush(shared_.uidSlice, &skip));
  ASSERT_NE(nullptr, taosArrayPush(shared_.uidSlice, &uid));
  shared_.sliceCursor = 1;
  shared_.lastCheckMs = 0;
  SSTriggerWalNewRsp rsp{};
  EXPECT_EQ(TSDB_CODE_SUCCESS, streamMaybeRecheckVTableCache(&vnode_, &reader, 2, &rsp));
  EXPECT_EQ(TSDB_CODE_SUCCESS, shared_.terminalError);
  ASSERT_NE(nullptr, cachedPhysicalColumn(uid, cid));
  EXPECT_EQ(101, cachedPhysicalColumn(uid, cid)->physicalUid);
  blockDataDestroy(static_cast<SSDataBlock *>(rsp.tableBlock));

  itemError_ = TSDB_CODE_SUCCESS;
  taosArrayClear(shared_.uidSlice);
  ASSERT_NE(nullptr, taosArrayPush(shared_.uidSlice, &skip));
  ASSERT_NE(nullptr, taosArrayPush(shared_.uidSlice, &uid));
  shared_.sliceCursor = 1;
  shared_.lastCheckMs = 0;
  SSTriggerWalNewRsp recovered{};
  EXPECT_EQ(TSDB_CODE_SUCCESS, streamMaybeRecheckVTableCache(&vnode_, &reader, 3, &recovered));
  EXPECT_EQ(TSDB_CODE_SUCCESS, shared_.terminalError);
  ASSERT_NE(nullptr, cachedPhysicalColumn(uid, cid));
  EXPECT_EQ(101, cachedPhysicalColumn(uid, cid)->physicalUid);
  blockDataDestroy(static_cast<SSDataBlock *>(recovered.tableBlock));
}

TEST_F(VnodeSparseRefResolveTest, TransientPhysicalLookupFailurePreservesBaselineForRedeploy) {
  const int64_t  uid = 2;
  const col_id_t cidP = 1;
  const col_id_t cidQ = 2;
  for (bool useVTableInfo : {false, true}) {
    SCOPED_TRACE(useVTableInfo);
    streamVTableInfoCacheDestroy(&shared_);
    ASSERT_EQ(TSDB_CODE_SUCCESS, streamVTableInfoCacheInit(&shared_));
    taosArrayClear(uids_);
    taosArrayClear(cols_);
    taosArrayClear(tags_);
    resetResolveRequestExpectations();
    expectResolveRequest({"P", "Q"}, {1, 1});
    expectResolveRequest({"P", "Q"}, {1, 1});
    expectResolveRequest({"P", "Q"}, {1, 1});
    columnList_.clear();
    columnList_.push_back(makePhysicalRef(cidP, "P", "p"));
    columnList_.push_back(makePhysicalRef(cidQ, "Q", "q"));
    physicalUidByTable_.clear();
    physicalUidByTable_["P"] = 101;
    physicalUidByTable_["Q"] = 301;
    ASSERT_NE(nullptr, taosArrayPush(cols_, &cidP));
    ASSERT_NE(nullptr, taosArrayPush(cols_, &cidQ));
    ASSERT_NE(nullptr, taosArrayPush(uids_, &uid));

    ASSERT_EQ(TSDB_CODE_SUCCESS,
              streamResolveVTableRefChain(&vnode_, &shared_, nullptr, -1, uids_, cols_, tags_, &results_, 0));
    SStreamTriggerReaderInfo reader{};
    reader.vtbCache = &shared_;
    ASSERT_EQ(TSDB_CODE_SUCCESS, streamCacheCommitResolved(&reader, -1, cols_, tags_, &results_, 0));
    tSimpleHashCleanup(results_);
    results_ = nullptr;
    ASSERT_NE(nullptr, cachedPhysicalColumn(uid, cidP));
    ASSERT_EQ(101, cachedPhysicalColumn(uid, cidP)->physicalUid);

    transientErrorTable_ = "P";
    transientErrorKind_ = STREAM_VREF_KIND_COL;
    transientErrorCode_ = TSDB_CODE_FILE_CORRUPTED;
    if (useVTableInfo) {
      SSHashObj *resolved = nullptr;
      EXPECT_EQ(TSDB_CODE_SUCCESS,
                streamResolveVTableGroupRefs(&vnode_, &reader, -1, uids_, cols_, tags_, &resolved));
      EXPECT_EQ(TSDB_CODE_SUCCESS, shared_.terminalError);
      ASSERT_NE(nullptr, resolved);
      ASSERT_EQ(TSDB_CODE_SUCCESS, streamCacheCommitResolved(&reader, -1, cols_, tags_, &resolved, 0));
      tSimpleHashCleanup(resolved);
    } else {
      int64_t skip = 0;
      taosArrayClear(shared_.uidSlice);
      ASSERT_NE(nullptr, taosArrayPush(shared_.uidSlice, &skip));
      ASSERT_NE(nullptr, taosArrayPush(shared_.uidSlice, &uid));
      shared_.sliceCursor = 1;
      shared_.lastCheckMs = 0;
      SSTriggerWalNewRsp rsp{};
      EXPECT_EQ(TSDB_CODE_SUCCESS, streamMaybeRecheckVTableCache(&vnode_, &reader, 2, &rsp));
      EXPECT_EQ(TSDB_CODE_SUCCESS, shared_.terminalError);
      blockDataDestroy(static_cast<SSDataBlock *>(rsp.tableBlock));
    }
    ASSERT_NE(nullptr, cachedPhysicalColumn(uid, cidP));
    EXPECT_EQ(101, cachedPhysicalColumn(uid, cidP)->physicalUid);
    ASSERT_NE(nullptr, cachedPhysicalColumn(uid, cidQ));
    EXPECT_EQ(301, cachedPhysicalColumn(uid, cidQ)->physicalUid);

    transientErrorTable_.clear();
    physicalUidByTable_["P"] = 202;
    if (useVTableInfo) {
      SSHashObj *resolved = nullptr;
      EXPECT_EQ(TSDB_CODE_STREAM_VTABLE_NEED_REDEPLOY,
                streamResolveVTableGroupRefs(&vnode_, &reader, -1, uids_, cols_, tags_, &resolved));
      tSimpleHashCleanup(resolved);
    } else {
      int64_t skip = 0;
      taosArrayClear(shared_.uidSlice);
      ASSERT_NE(nullptr, taosArrayPush(shared_.uidSlice, &skip));
      ASSERT_NE(nullptr, taosArrayPush(shared_.uidSlice, &uid));
      shared_.sliceCursor = 1;
      shared_.lastCheckMs = 0;
      SSTriggerWalNewRsp rsp{};
      EXPECT_EQ(TSDB_CODE_STREAM_VTABLE_NEED_REDEPLOY,
                streamMaybeRecheckVTableCache(&vnode_, &reader, 3, &rsp));
      blockDataDestroy(static_cast<SSDataBlock *>(rsp.tableBlock));
    }
    EXPECT_EQ(TSDB_CODE_STREAM_VTABLE_NEED_REDEPLOY, shared_.terminalError);
    ASSERT_NE(nullptr, cachedPhysicalColumn(uid, cidP));
    EXPECT_EQ(101, cachedPhysicalColumn(uid, cidP)->physicalUid);
  }
}

TEST_F(VnodeSparseRefResolveTest, TimeAlignRejectsUsedExternalTagAtEitherEndOfChain) {
  SStreamTriggerReaderInfo reader{};
  reader.requireLocalVtableRefs = true;
  int64_t uid = 1;
  ASSERT_NE(nullptr, taosArrayPush(uids_, &uid));
  // An external source name is sufficient even in old metadata without refType.
  tstrncpy(ref_.refSourceName, "external", sizeof(ref_.refSourceName));
  EXPECT_EQ(TSDB_CODE_STREAM_INVALID_TRIGGER,
            streamResolveVTableRefChain(&vnode_, &shared_, &reader, -1, uids_, cols_, tags_, &results_, 0));
  EXPECT_EQ(0, resolveRequests_);
  ref_.refSourceName[0] = 0;
  externalTerminal_ = true;
  EXPECT_EQ(TSDB_CODE_STREAM_INVALID_TRIGGER,
            streamResolveVTableRefChain(&vnode_, &shared_, &reader, -1, uids_, cols_, tags_, &results_, 0));
  EXPECT_EQ(1, resolveRequests_);
}

TEST_F(VnodeSparseRefResolveTest, TimeAlignFilterRejectsExternalTagBeforeItCanExcludeAChild) {
  prepareTagChain();
  externalTerminal_ = true;
  nullTag_ = true;
  EXPECT_EQ(TSDB_CODE_STREAM_INVALID_TRIGGER, vnodeResolveLocalVTableTagChain(&vnode_, kStableUid, uidTags_, tags_, 0));
  auto *entry = static_cast<STUidTagInfo *>(taosArrayGet(uidTags_, 0));
  EXPECT_EQ(nullptr, entry->pTagVal);
  // Preserve the ordinary predicate resolver's handling of the returned NULL tag.
  EXPECT_EQ(TSDB_CODE_SUCCESS, vnodeResolveVTableTagChain(&vnode_, kStableUid, uidTags_, tags_, 0));
  EXPECT_NE(nullptr, entry->pTagVal);
}

TEST_F(VnodeSparseRefResolveTest, TimeAlignRecheckRejectsNewExternalTerminalBeforePublishingMapping) {
  SStreamTriggerReaderInfo reader{};
  reader.requireLocalVtableRefs = true;
  reader.vtbCache = &shared_;
  SStreamTableKeyInfo key{};
  key.uid = 2;
  auto *pKey = &key;
  reader.tableList.pTableList = taosArrayInit(1, sizeof(pKey));
  ASSERT_NE(nullptr, taosArrayPush(reader.tableList.pTableList, &pKey));
  ASSERT_NE(nullptr, taosArrayPush(uids_, &key.uid));
  columnCount_ = 1;
  column_ = ref_;
  ASSERT_NE(nullptr, taosArrayPush(cols_, &column_.id));
  ASSERT_EQ(TSDB_CODE_SUCCESS,
            streamResolveVTableRefChain(&vnode_, &shared_, &reader, -1, uids_, cols_, nullptr, &results_, 0));
  ASSERT_EQ(TSDB_CODE_SUCCESS, streamCacheCommitResolved(&reader, 1, cols_, nullptr, &results_, 0));
  externalTerminal_ = true;
  shared_.lastCheckMs = 0;
  SSTriggerWalNewRsp rsp{};
  EXPECT_EQ(TSDB_CODE_STREAM_INVALID_TRIGGER, streamMaybeRecheckVTableCache(&vnode_, &reader, 1, &rsp));
  EXPECT_EQ(TSDB_CODE_STREAM_INVALID_TRIGGER, streamMaybeRecheckVTableCache(&vnode_, &reader, 1, &rsp));
  EXPECT_EQ(0, rsp.totalRows);
  taosArrayDestroy(reader.tableList.pTableList);
}

TEST_F(VnodeSparseRefResolveTest, SparseTagOnlyChunksReuseRemoteResult) {
  resolve(2 * STREAM_VTB_RESOLVE_UID_CHUNK, false);
}

TEST_F(VnodeSparseRefResolveTest, EmptyChunkThenSparseChunksEnableBorrowedViewCache) {
  emptyChunks_ = 1;
  resolve(3 * STREAM_VTB_RESOLVE_UID_CHUNK, true);
}

TEST_F(VnodeSparseRefResolveTest, EmptyChunkThenSparseChunksCreatePrivateCache) {
  emptyChunks_ = 1;
  resolve(3 * STREAM_VTB_RESOLVE_UID_CHUNK, false);
}

TEST_F(VnodeSparseRefResolveTest, SingleReferenceStillResolves) {
  resolve(1, false);
}

TEST_F(VnodeSparseRefResolveTest, TagChainSkipsNormalTable) {
  prepareTagChain();
  EXPECT_EQ(TSDB_CODE_SUCCESS, vnodeResolveVTableTagChain(&vnode_, 0, uidTags_, tags_, 0));
  EXPECT_EQ(0, resolveRequests_);
  EXPECT_EQ(0, routeRequests_);
}

TEST_F(VnodeSparseRefResolveTest, LiteralTagCacheRespectsBothDisableSettings) {
  prepareTagChain();
  emptyChunks_ = 1;
  SMeta meta = {};
  meta.pVnode = &vnode_;
  ASSERT_EQ(0, taosThreadRwlockInit(&meta.lock, nullptr));
  ASSERT_EQ(0, taosThreadMutexInit(&meta.vtableGenLock, nullptr));
  vnode_.pMeta = &meta;
  const bool savedEnabled = tsStreamVcColsCache;
  const int64_t savedSize = tsStreamVcColsCacheSize;
  const int64_t generation[2] = {0, 0};

  tsStreamVcColsCache = false;
  tsStreamVcColsCacheSize = 4096;
  EXPECT_EQ(0, vnodeResolveStreamVTableFilterTags(&vnode_, kStableUid, uidTags_, tags_, generation));
  EXPECT_EQ(nullptr, meta.pStreamLiteralTagCache);

  tsStreamVcColsCache = true;
  tsStreamVcColsCacheSize = 4096;
  EXPECT_EQ(0, vnodeResolveStreamVTableFilterTags(&vnode_, kStableUid, uidTags_, tags_, generation));
  EXPECT_NE(nullptr, meta.pStreamLiteralTagCache);

  tsStreamVcColsCacheSize = 0;
  metaMissingUid_ = kStableUid;
  EXPECT_EQ(TSDB_CODE_TDB_TABLE_NOT_EXIST,
            vnodeResolveStreamVTableFilterTags(&vnode_, kStableUid, uidTags_, tags_, generation));

  tsStreamVcColsCache = savedEnabled;
  tsStreamVcColsCacheSize = savedSize;
  taosMemoryFree(meta.pStreamLiteralTagCache);
  vnode_.pMeta = nullptr;
  EXPECT_EQ(0, taosThreadMutexDestroy(&meta.vtableGenLock));
  EXPECT_EQ(0, taosThreadRwlockDestroy(&meta.lock));
}

TEST_F(VnodeSparseRefResolveTest, TagChainPropagatesRpcFailure) {
  prepareTagChain();
  rpcError_ = TSDB_CODE_TIMEOUT_ERROR;
  EXPECT_EQ(TSDB_CODE_TIMEOUT_ERROR,
            vnodeResolveVTableTagChain(&vnode_, kStableUid, uidTags_, tags_, 0));
  EXPECT_EQ(1, resolveRequests_);
  auto *entry = static_cast<STUidTagInfo *>(taosArrayGet(uidTags_, 0));
  EXPECT_EQ(nullptr, entry->pTagVal);
}

TEST_F(VnodeSparseRefResolveTest, TagChainRejectsMissingResultAfterItemFailure) {
  // The item error must reach the caller unchanged: the reader/trigger fail fast on
  // TSDB_CODE_STREAM_VTB_REF_TABLE_NOT_EXIST, while a generic INVALID_MSG turned into a
  // reader retry that ended as STREAM_TASK_NOT_EXIST and masked the real cause.
  prepareTagChain();
  itemError_ = TSDB_CODE_STREAM_VTB_REF_TABLE_NOT_EXIST;
  EXPECT_EQ(TSDB_CODE_STREAM_VTB_REF_TABLE_NOT_EXIST,
            vnodeResolveVTableTagChain(&vnode_, kStableUid, uidTags_, tags_, 0));
  EXPECT_EQ(1, resolveRequests_);
  expectSingleTagRequest();
  auto *entry = static_cast<STUidTagInfo *>(taosArrayGet(uidTags_, 0));
  EXPECT_EQ(nullptr, entry->pTagVal);
}

TEST_F(VnodeSparseRefResolveTest, TagChainAcceptsResolvedNull) {
  prepareTagChain();
  nullTag_ = true;
  EXPECT_EQ(TSDB_CODE_SUCCESS,
            vnodeResolveVTableTagChain(&vnode_, kStableUid, uidTags_, tags_, 0));
  EXPECT_EQ(1, resolveRequests_);
  expectSingleTagRequest();
  auto *entry = static_cast<STUidTagInfo *>(taosArrayGet(uidTags_, 0));
  STagVal value = {};
  value.cid = kTagCid;
  // A resolved NULL must not fabricate a value: the child keeps either no STag
  // at all or one that still has no entry for this cid. tTagGet(nullptr) is
  // false, so one assertion covers both shapes.
  EXPECT_FALSE(tTagGet(static_cast<const STag *>(entry->pTagVal), &value));
}

TEST_F(VnodeSparseRefResolveTest, TagChainRebuildsResolvedValue) {
  prepareTagChain();
  ASSERT_EQ(TSDB_CODE_SUCCESS,
            vnodeResolveVTableTagChain(&vnode_, kStableUid, uidTags_, tags_, 0));
  EXPECT_EQ(1, resolveRequests_);
  expectSingleTagRequest();
  auto *entry = static_cast<STUidTagInfo *>(taosArrayGet(uidTags_, 0));
  ASSERT_NE(nullptr, entry->pTagVal);
  STagVal value = {};
  value.cid = kTagCid;
  ASSERT_TRUE(tTagGet(static_cast<const STag *>(entry->pTagVal), &value));
  EXPECT_EQ(TSDB_DATA_TYPE_INT, value.type);
  // STagVal has no i32 member and tTagGet only fills the low tagLen bytes of
  // the i64 slot, so read the value back with the schema width like the
  // production merge path does instead of touching value.i64 directly.
  int32_t rebuilt = 0;
  memcpy(&rebuilt, &value.i64, sizeof(rebuilt));
  EXPECT_EQ(42, rebuilt);
}

TEST_F(VnodeSparseRefResolveTest, TagChainRebuildsEmptyString) {
  prepareTagChain();
  schema_.type = TSDB_DATA_TYPE_BINARY;
  schema_.bytes = 16;
  emptyTag_ = true;
  ASSERT_EQ(TSDB_CODE_SUCCESS, vnodeResolveVTableTagChain(&vnode_, kStableUid, uidTags_, tags_, 0));
  expectSingleTagRequest();
  auto *entry = static_cast<STUidTagInfo *>(taosArrayGet(uidTags_, 0));
  ASSERT_NE(nullptr, entry->pTagVal);
  STagVal value = {};
  value.cid = kTagCid;
  ASSERT_TRUE(tTagGet(static_cast<const STag *>(entry->pTagVal), &value));
  EXPECT_EQ(TSDB_DATA_TYPE_BINARY, value.type);
  EXPECT_EQ(0, value.nData);
}

TEST_F(VnodeSparseRefResolveTest, TagChainPreservesUnrequestedOwnedLiterals) {
  prepareTagChain();
  SArray *values = nullptr;
  ASSERT_EQ(TSDB_CODE_SUCCESS, tTagToValArray(literal_, &values));
  STagVal owned = {};
  owned.cid = 30833;
  owned.type = TSDB_DATA_TYPE_INT;
  owned.i64 = 77;
  ASSERT_NE(nullptr, taosArrayPush(values, &owned));
  STagVal empty = {};
  empty.cid = 30834;
  empty.type = TSDB_DATA_TYPE_BINARY;
  uint8_t emptyData = 0;
  empty.pData = &emptyData;
  ASSERT_NE(nullptr, taosArrayPush(values, &empty));
  STag   *original = nullptr;
  int32_t code = tTagNew(values, 1, false, &original);
  taosArrayDestroy(values);
  ASSERT_EQ(TSDB_CODE_SUCCESS, code);
  auto *entry = static_cast<STUidTagInfo *>(taosArrayGet(uidTags_, 0));
  entry->pTagVal = original;

  ASSERT_EQ(TSDB_CODE_SUCCESS, vnodeResolveVTableTagChain(&vnode_, kStableUid, uidTags_, tags_, 0));
  expectSingleTagRequest();
  const auto *rebuilt = static_cast<const STag *>(entry->pTagVal);
  ASSERT_NE(nullptr, rebuilt);
  EXPECT_EQ(3, rebuilt->nTag);
  ASSERT_TRUE(tTagGet(rebuilt, &owned));
  ASSERT_EQ(TSDB_DATA_TYPE_INT, owned.type);
  int32_t rebuiltValue = 0;
  memcpy(&rebuiltValue, &owned.i64, sizeof(rebuiltValue));
  EXPECT_EQ(77, rebuiltValue);
  ASSERT_TRUE(tTagGet(rebuilt, &empty));
  EXPECT_EQ(0, empty.nData);
  STagVal inherited = {};
  inherited.cid = kTagCid;
  ASSERT_TRUE(tTagGet(rebuilt, &inherited));
  ASSERT_EQ(TSDB_DATA_TYPE_INT, inherited.type);
  memcpy(&rebuiltValue, &inherited.i64, sizeof(rebuiltValue));
  EXPECT_EQ(42, rebuiltValue);
}

TEST_F(VnodeSparseRefResolveTest, TagChainRebuildsOwnedReferenceWithoutInheritedRequest) {
  prepareTagChain();
  col_id_t ownedCid = 30833;
  ref_.id = ownedCid;
  taosArrayClear(tags_);
  ASSERT_NE(nullptr, taosArrayPush(tags_, &ownedCid));
  ASSERT_EQ(TSDB_CODE_SUCCESS, vnodeResolveVTableTagChain(&vnode_, kStableUid, uidTags_, tags_, 0));
  expectSingleTagRequest();
  auto   *entry = static_cast<STUidTagInfo *>(taosArrayGet(uidTags_, 0));
  STagVal value = {};
  value.cid = ownedCid;
  ASSERT_TRUE(tTagGet(static_cast<const STag *>(entry->pTagVal), &value));
  ASSERT_EQ(TSDB_DATA_TYPE_INT, value.type);
  int32_t rebuilt = 0;
  memcpy(&rebuilt, &value.i64, sizeof(rebuilt));
  EXPECT_EQ(42, rebuilt);
}

TEST_F(VnodeSparseRefResolveTest, TagChainResolvedNullReplacesStaleLiteral) {
  prepareTagChain();
  auto *entry = static_cast<STUidTagInfo *>(taosArrayGet(uidTags_, 0));
  entry->pTagVal = taosMemoryMalloc(literal_->len);
  ASSERT_NE(nullptr, entry->pTagVal);
  memcpy(entry->pTagVal, literal_, literal_->len);
  nullTag_ = true;
  ASSERT_EQ(TSDB_CODE_SUCCESS, vnodeResolveVTableTagChain(&vnode_, kStableUid, uidTags_, tags_, 0));
  expectSingleTagRequest();
  STagVal value = {};
  value.cid = kTagCid;
  EXPECT_FALSE(tTagGet(static_cast<const STag *>(entry->pTagVal), &value));
}

TEST_F(VnodeSparseRefResolveTest, TagChainKeepsRebuildingAfterEarlierUidFails) {
  // uid 1 has no resolve result (its ref source is gone), uid 2 resolves fine. The
  // error must reach the caller, but uid 2 must still get its rebuilt STag: leaving
  // it with the unresolved placeholder makes a grouping caller fold unrelated
  // children into one NULL group.
  prepareTagChain();  // uid = 1
  STUidTagInfo second = {};
  second.uid = 2;
  ASSERT_NE(nullptr, taosArrayPush(uidTags_, &second));
  extraRemoteUid_ = 2;
  metaMissingUid_ = 1;

  EXPECT_EQ(TSDB_CODE_INVALID_MSG,
            vnodeResolveVTableTagChain(&vnode_, kStableUid, uidTags_, tags_, 0));
  EXPECT_EQ(1, resolveRequests_);
  expectSingleTagRequest();

  auto *failed = static_cast<STUidTagInfo *>(taosArrayGet(uidTags_, 0));
  EXPECT_EQ(nullptr, failed->pTagVal);

  auto *resolved = static_cast<STUidTagInfo *>(taosArrayGet(uidTags_, 1));
  ASSERT_NE(nullptr, resolved->pTagVal);
  STagVal value = {};
  value.cid = kTagCid;
  ASSERT_TRUE(tTagGet(static_cast<const STag *>(resolved->pTagVal), &value));
  int32_t rebuilt = 0;
  memcpy(&rebuilt, &value.i64, sizeof(rebuilt));
  EXPECT_EQ(42, rebuilt);
}

void vtShareFreeColMap(void *ptr) {
  auto *pItem = *(SColResolveItem **)ptr;
  if (pItem != nullptr) {
    taosMemoryFreeClear(pItem->tagCondJson);
    taosMemoryFree(pItem);
  }
}

void vtShareFreeTagMap(void *ptr) {
  auto **pp = (STagValue **)ptr;
  if (pp && *pp) {
    taosMemoryFreeClear((*pp)->pData);
    taosMemoryFreeClear(*pp);
  }
}

SSHashObj *buildSyntheticUid2Result(int32_t nUids, int32_t nCols, const char *tablePrefix) {
  SSHashObj *uid2Result = tSimpleHashInit(64, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT));
  EXPECT_NE(nullptr, uid2Result);
  tSimpleHashSetFreeFp(uid2Result, streamVTableResolveResultDestroy);
  for (int32_t u = 0; u < nUids; ++u) {
    int64_t uid = 10000 + u;
    auto *pRes = (SVTableResolveResult *)taosMemoryCalloc(1, sizeof(SVTableResolveResult));
    EXPECT_NE(nullptr, pRes);
    pRes->colMap = tSimpleHashInit(8, taosGetDefaultHashFunction(TSDB_DATA_TYPE_SMALLINT));
    pRes->tagMap = tSimpleHashInit(8, taosGetDefaultHashFunction(TSDB_DATA_TYPE_SMALLINT));
    tSimpleHashSetFreeFp(pRes->colMap, vtShareFreeColMap);
    tSimpleHashSetFreeFp(pRes->tagMap, vtShareFreeTagMap);
    for (int32_t c = 1; c <= nCols; ++c) {
      col_id_t cid = (col_id_t)c;
      auto *item = (SColResolveItem *)taosMemoryCalloc(1, sizeof(SColResolveItem));
      item->hasRef = true;
      tstrncpy(item->refDbName, "db_src", sizeof(item->refDbName));
      snprintf(item->refTableName, sizeof(item->refTableName), "%s_%d", tablePrefix, u);
      snprintf(item->refColName, sizeof(item->refColName), "c%d", c);
      EXPECT_EQ(0, tSimpleHashPut(pRes->colMap, &cid, sizeof(cid), &item, sizeof(item)));
    }
    col_id_t tcid = 1000;
    auto *tv = (STagValue *)taosMemoryCalloc(1, sizeof(STagValue));
    tv->type = TSDB_DATA_TYPE_INT;
    tv->nLen = sizeof(int32_t);
    tv->pData = (char *)taosMemoryMalloc(sizeof(int32_t));
    memcpy(tv->pData, &u, sizeof(int32_t));
    EXPECT_EQ(0, tSimpleHashPut(pRes->tagMap, &tcid, sizeof(tcid), &tv, sizeof(tv)));
    EXPECT_EQ(0, tSimpleHashPut(uid2Result, &uid, sizeof(uid), &pRes, sizeof(pRes)));
  }
  return uid2Result;
}

class VnodeStreamVtResolveShareTest : public ::testing::Test {
 protected:
  void SetUp() override {
    savedShare_ = tsStreamVtResolveShare;
    savedSize_ = tsStreamVtResolveShareSize;
    stStreamVtResolveCacheClearAll();
    memset(&vnode_, 0, sizeof(vnode_));
    vnode_.config.vgId = 34;
    curGen_ = 11;
    floorGen_ = 1;
  }
  void TearDown() override {
    stStreamVtResolveCacheClearAll();
    tsStreamVtResolveShare = savedShare_;
    tsStreamVtResolveShareSize = savedSize_;
  }
  static int64_t mockGetSuidGen(void *pVnode, int64_t) {
    return *reinterpret_cast<int64_t *>(static_cast<SVnode *>(pVnode)->pMeta);
  }
  static int64_t mockGetGen(void *pVnode) {
    return *reinterpret_cast<int64_t *>(static_cast<SVnode *>(pVnode)->pMeta);
  }
  static int64_t mockGetFloor(void *, void *) { return 1; }
  static int64_t mockGetGenForAll(void *) { return 1; }

  SVnode  vnode_ = {};
  int64_t curGen_ = 11;
  int64_t floorGen_ = 1;
  bool    savedShare_ = false;
  int64_t savedSize_ = 0;
};

TEST_F(VnodeStreamVtResolveShareTest, MultiReaderSameVstShares513ColPayloadsAndIsolatesTagFilter) {
  tsStreamVtResolveShare = true;
  tsStreamVtResolveShareSize = 512LL * 1024 * 1024;
  vnode_.pMeta = reinterpret_cast<SMeta *>(&curGen_);

  auto initReader = [&](SStreamTriggerReaderInfo &r, uint64_t fp0, uint64_t fp1) {
    memset(&r, 0, sizeof(r));
    taosInitRWLatch(&r.lock);
    r.suid = 88888;
    r.tableType = TSDB_SUPER_TABLE;
    r.isVtableStream = 1;
    r.tagFilterFingerprint[0] = fp0;
    r.tagFilterFingerprint[1] = fp1;
    r.tagFilterFingerprintValid = true;
    r.storageApi.metaFn.getVtableSuidGen = mockGetSuidGen;
    r.storageApi.metaFn.getRegisteredVtableSuidGen = mockGetSuidGen;
    r.storageApi.metaFn.getVtableGenForAll = mockGetGenForAll;
    r.vtbCache = (SStreamVTableInfoCache *)taosMemoryCalloc(1, sizeof(SStreamVTableInfoCache));
    ASSERT_NE(nullptr, r.vtbCache);
    ASSERT_EQ(0, streamVTableInfoCacheInit(r.vtbCache));
  };

  SStreamTriggerReaderInfo r1, r2, rDiffFilter;
  initReader(r1, 0, 0);
  initReader(r2, 0, 0);
  initReader(rDiffFilter, 0x1234, 0x5678);

  constexpr int32_t kUids = 4;
  constexpr int32_t kCols = 513;

  auto populateReader = [&](SStreamTriggerReaderInfo &r) {
    int64_t suid = 0, gen = 0, floor = 0;
    int64_t (*getReg)(void *, int64_t) = nullptr;
    streamVtResolveSampleGen(&vnode_, &r, &suid, &gen, &floor, &getReg);
    ASSERT_EQ(88888, suid);
    ASSERT_EQ(11, gen);
    SSHashObj *uid2Res = buildSyntheticUid2Result(kUids, kCols, "src_mill");
    streamVtResolveShareUidMap(&vnode_, &r, suid, gen, floor, getReg, nullptr, nullptr, uid2Res);
    ASSERT_EQ(0, streamCacheCommitResolved(&r, 0, nullptr, nullptr, &uid2Res, 0));
    tSimpleHashCleanup(uid2Res);
  };

  populateReader(r1);
  populateReader(r2);
  populateReader(rDiffFilter);

  // r1 and r2 share every uid's payload pointer; rDiffFilter does NOT share with r1/r2.
  for (int32_t u = 0; u < kUids; ++u) {
    int64_t uid = 10000 + u;
    auto **pp1 = (SVTableResolveResult **)tSimpleHashGet(r1.vtbCache->uid2Result, &uid, sizeof(uid));
    auto **pp2 = (SVTableResolveResult **)tSimpleHashGet(r2.vtbCache->uid2Result, &uid, sizeof(uid));
    auto **pp3 = (SVTableResolveResult **)tSimpleHashGet(rDiffFilter.vtbCache->uid2Result, &uid, sizeof(uid));
    ASSERT_NE(nullptr, pp1);
    ASSERT_NE(nullptr, pp2);
    ASSERT_NE(nullptr, pp3);
    ASSERT_NE(nullptr, (*pp1)->pShared);
    EXPECT_EQ((*pp1)->pShared, (*pp2)->pShared);
    EXPECT_EQ((*pp1)->colMap, (*pp2)->colMap);
    EXPECT_EQ((*pp1)->tagMap, (*pp2)->tagMap);
    EXPECT_EQ(3, atomic_load_32(&(*pp1)->pShared->refCount));
    EXPECT_NE((*pp1)->pShared, (*pp3)->pShared);
    EXPECT_EQ(2, atomic_load_32(&(*pp3)->pShared->refCount));
  }

  int64_t r1Shared = 0, r1Private = 0;
  stStreamVtResolveEstimateCacheDeepBytes(r1.vtbCache, &r1Shared, &r1Private);
  EXPECT_GT(r1Shared, 4 * 250 * 1024);   // > 1 MiB for 4 uids x 513 cols
  EXPECT_LT(r1Private, 8 * 1024);        // tiny private shell per reader

  SStreamVtResolveShareStats stats = {};
  stStreamVtResolveCacheGetStats(&stats);
  EXPECT_EQ(kUids, stats.hits);          // r2 hit all kUids
  EXPECT_EQ(2 * kUids, stats.misses);    // r1 + rDiffFilter

  // Generation advance invalidates in-flight sampling.
  int64_t suid = 0, sampledGen = 0, floor = 0;
  int64_t (*getReg)(void *, int64_t) = nullptr;
  streamVtResolveSampleGen(&vnode_, &r1, &suid, &sampledGen, &floor, &getReg);
  curGen_ = 12;  // simulated concurrent DDL before intern
  SSHashObj *staleMap = buildSyntheticUid2Result(1, 10, "src_stale");
  streamVtResolveShareUidMap(&vnode_, &r1, suid, sampledGen, floor, getReg, nullptr, nullptr, staleMap);
  int64_t uid0 = 10000;
  auto **ppStale = (SVTableResolveResult **)tSimpleHashGet(staleMap, &uid0, sizeof(uid0));
  ASSERT_NE(nullptr, ppStale);
  EXPECT_EQ(nullptr, (*ppStale)->pShared);  // in-flight stale gen rejected!
  tSimpleHashCleanup(staleMap);

  streamVTableInfoCacheDestroy(r1.vtbCache);
  taosMemoryFree(r1.vtbCache);
  streamVTableInfoCacheDestroy(r2.vtbCache);
  taosMemoryFree(r2.vtbCache);
  streamVTableInfoCacheDestroy(rDiffFilter.vtbCache);
  taosMemoryFree(rDiffFilter.vtbCache);
  stStreamVtResolveCacheCleanupVg(34);
  EXPECT_EQ(0, stStreamVtResolveCacheGetTotalBytes());
}

TEST_F(VnodeStreamVtResolveShareTest, DynamicDisableReleasesRegistryKeepsPinnedPayloadValid) {
  tsStreamVtResolveShare = true;
  tsStreamVtResolveShareSize = 512LL * 1024 * 1024;
  vnode_.pMeta = reinterpret_cast<SMeta *>(&curGen_);

  auto fillReader = [&](SStreamTriggerReaderInfo &r, const char *prefix) {
    memset(&r, 0, sizeof(r));
    taosInitRWLatch(&r.lock);
    r.suid = 88888;
    r.tableType = TSDB_SUPER_TABLE;
    r.isVtableStream = 1;
    r.storageApi.metaFn.getVtableSuidGen = mockGetSuidGen;
    r.storageApi.metaFn.getRegisteredVtableSuidGen = mockGetSuidGen;
    r.storageApi.metaFn.getVtableGenForAll = mockGetGenForAll;
    r.vtbCache = (SStreamVTableInfoCache *)taosMemoryCalloc(1, sizeof(SStreamVTableInfoCache));
    ASSERT_NE(nullptr, r.vtbCache);
    ASSERT_EQ(0, streamVTableInfoCacheInit(r.vtbCache));

    int64_t suid = 0, gen = 0, floor = 0;
    int64_t (*getReg)(void *, int64_t) = nullptr;
    streamVtResolveSampleGen(&vnode_, &r, &suid, &gen, &floor, &getReg);
    ASSERT_EQ(88888, suid);
    ASSERT_EQ(11, gen);
    SSHashObj *uid2Res = buildSyntheticUid2Result(2, 16, prefix);
    streamVtResolveShareUidMap(&vnode_, &r, suid, gen, floor, getReg, nullptr, nullptr, uid2Res);
    ASSERT_EQ(0, streamCacheCommitResolved(&r, 0, nullptr, nullptr, &uid2Res, 0));
    tSimpleHashCleanup(uid2Res);
  };

  auto destroyReader = [](SStreamTriggerReaderInfo &r) {
    streamVTableInfoCacheDestroy(r.vtbCache);
    taosMemoryFree(r.vtbCache);
  };

  // Phase 1: ON fill, then dynamic disable via the bool switch.
  SStreamTriggerReaderInfo r1;
  fillReader(r1, "src_dyn_bool");
  int64_t uid0 = 10000;
  auto **pp1 = (SVTableResolveResult **)tSimpleHashGet(r1.vtbCache->uid2Result, &uid0, sizeof(uid0));
  ASSERT_NE(nullptr, pp1);
  ASSERT_NE(nullptr, *pp1);
  SStreamVtResolvePayload *pPinned = (*pp1)->pShared;
  ASSERT_NE(nullptr, pPinned);
  ASSERT_EQ(2, atomic_load_32(&pPinned->refCount));

  SStreamVtResolveShareStats stats = {};
  stStreamVtResolveCacheGetStats(&stats);
  EXPECT_EQ(2, stats.entryCount);
  EXPECT_GT(stats.totalBytes, 0);
  int64_t pinnedBytes = stats.totalBytes;

  tsStreamVtResolveShare = false;
  int64_t suid = 123, gen = 456, floor = 789;
  int64_t (*getReg)(void *, int64_t) = nullptr;
  streamVtResolveSampleGen(&vnode_, &r1, &suid, &gen, &floor, &getReg);
  EXPECT_EQ(0, suid);
  EXPECT_EQ(0, gen);
  EXPECT_EQ(0, floor);
  // Production entry must clear even when called with no suid/gen/reader map.
  streamVtResolveShareUidMap(&vnode_, &r1, 0, 0, 0, nullptr, nullptr, nullptr, nullptr);

  stStreamVtResolveCacheGetStats(&stats);
  EXPECT_EQ(0, stats.entryCount);
  EXPECT_EQ(pinnedBytes, stats.totalBytes);
  EXPECT_EQ(1, atomic_load_32(&pPinned->refCount));
  // The reader still pins the shared payload: its maps remain valid until released.
  col_id_t cid = 1;
  EXPECT_EQ(16, (int32_t)tSimpleHashGetSize((*pp1)->colMap));
  EXPECT_NE(nullptr, tSimpleHashGet((*pp1)->colMap, &cid, sizeof(cid)));
  destroyReader(r1);
  stStreamVtResolveCacheGetStats(&stats);
  EXPECT_EQ(0, stats.entryCount);
  EXPECT_EQ(0, stats.totalBytes);

  // Phase 2: ON fill again, then dynamic disable via size == 0.
  tsStreamVtResolveShare = true;
  tsStreamVtResolveShareSize = 512LL * 1024 * 1024;
  SStreamTriggerReaderInfo r2;
  fillReader(r2, "src_dyn_size");
  auto **pp2 = (SVTableResolveResult **)tSimpleHashGet(r2.vtbCache->uid2Result, &uid0, sizeof(uid0));
  ASSERT_NE(nullptr, pp2);
  ASSERT_NE(nullptr, *pp2);
  SStreamVtResolvePayload *pPinned2 = (*pp2)->pShared;
  ASSERT_NE(nullptr, pPinned2);

  stStreamVtResolveCacheGetStats(&stats);
  EXPECT_EQ(2, stats.entryCount);
  EXPECT_GT(stats.totalBytes, 0);

  tsStreamVtResolveShareSize = 0;
  // Calling the intern entry with an unrelated uid also clears the registry.
  SVTableResolveResult dummy = {};
  EXPECT_FALSE(stStreamVtResolveCacheIntern(99, 9900, nullptr, 1, 9901, &dummy));
  stStreamVtResolveCacheGetStats(&stats);
  EXPECT_EQ(0, stats.entryCount);
  EXPECT_GT(stats.totalBytes, 0);
  EXPECT_EQ(1, atomic_load_32(&pPinned2->refCount));
  EXPECT_GT(tSimpleHashGetSize((*pp2)->colMap), 0);
  EXPECT_NE(nullptr, tSimpleHashGet((*pp2)->colMap, &cid, sizeof(cid)));
  destroyReader(r2);
  stStreamVtResolveCacheGetStats(&stats);
  EXPECT_EQ(0, stats.entryCount);
  EXPECT_EQ(0, stats.totalBytes);
}

TEST_F(VnodeStreamVtResolveShareTest, SingleVtableReaderKeepsFloorInForAllDimension) {
  tsStreamVtResolveShare = true;
  tsStreamVtResolveShareSize = 512LL * 1024 * 1024;
  vnode_.pMeta = reinterpret_cast<SMeta *>(&curGen_);
  SStreamTriggerReaderInfo r;
  memset(&r, 0, sizeof(r));
  taosInitRWLatch(&r.lock);
  r.suid = 0;
  r.uid = 4242;
  r.tableType = TSDB_NORMAL_TABLE;
  r.isVtableStream = 1;
  r.storageApi.metaFn.getVtableGen = mockGetGen;              // raw vtableGen (11)
  r.storageApi.metaFn.getVtableGenForAll = mockGetGenForAll;  // vtableGenForAll (1)
  int64_t suid = 0, gen = 0, floor = 0;
  int64_t (*getReg)(void *, int64_t) = nullptr;
  streamVtResolveSampleGen(&vnode_, &r, &suid, &gen, &floor, &getReg);
  EXPECT_EQ(4242, suid);
  EXPECT_EQ(curGen_, gen);
  // The per-vgId floor must stay in the vtableGenForAll dimension; using the
  // raw vtableGen here would reject other readers' registered generations.
  EXPECT_EQ(1, floor);
}

TEST_F(VnodeStreamVtResolveShareTest, SuperTableReaderFallbackFloorUsesForAll) {
  tsStreamVtResolveShare = true;
  tsStreamVtResolveShareSize = 512LL * 1024 * 1024;
  vnode_.pMeta = reinterpret_cast<SMeta *>(&curGen_);
  SStreamTriggerReaderInfo r;
  memset(&r, 0, sizeof(r));
  taosInitRWLatch(&r.lock);
  r.suid = 88888;
  r.tableType = TSDB_SUPER_TABLE;
  r.isVtableStream = 1;
  // getVtableSuidGen absent -> fallback getVtableGen path.
  r.storageApi.metaFn.getVtableGen = mockGetGen;
  r.storageApi.metaFn.getVtableGenForAll = mockGetGenForAll;
  int64_t suid = 0, gen = 0, floor = 0;
  int64_t (*getReg)(void *, int64_t) = nullptr;
  streamVtResolveSampleGen(&vnode_, &r, &suid, &gen, &floor, &getReg);
  EXPECT_EQ(88888, suid);
  EXPECT_EQ(curGen_, gen);
  // The fallback floor must also stay in the vtableGenForAll dimension.
  EXPECT_EQ(1, floor);
}
}  // namespace
