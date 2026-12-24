#include <gtest/gtest.h>

#include "executor.h"
#include "localmerge.h"
#include "osMemory.h"

namespace {

struct LocalMergeReducerState {
  int32_t value;
  int32_t ended;
};

int32_t createReducerState(const void* pParam, void** ppState) {
  if (pParam == nullptr || ppState == nullptr) return TSDB_CODE_INVALID_PARA;
  auto* state = static_cast<LocalMergeReducerState*>(taosMemoryCalloc(1, sizeof(LocalMergeReducerState)));
  if (state == nullptr) return terrno;
  state->value = *static_cast<const int32_t*>(pParam);
  *ppState = state;
  return TSDB_CODE_SUCCESS;
}

int32_t putReducerState(void* pState, const SLocalMergeMemberIdentity*, const void* pInput) {
  if (pState == nullptr || pInput == nullptr) return TSDB_CODE_INVALID_PARA;
  static_cast<LocalMergeReducerState*>(pState)->value += *static_cast<const int32_t*>(pInput);
  return TSDB_CODE_SUCCESS;
}

int32_t endReducerState(void* pState, const SLocalMergeMemberIdentity*) {
  if (pState == nullptr) return TSDB_CODE_INVALID_PARA;
  ++static_cast<LocalMergeReducerState*>(pState)->ended;
  return TSDB_CODE_SUCCESS;
}

void freeReducerState(void* pState) { taosMemoryFree(pState); }

}  // namespace

TEST(LocalMergeTest, TaskParaBindsReducerOnFirstInitialization) {
  void* handle = nullptr;
  ASSERT_EQ(TSDB_CODE_SUCCESS, qCreateTaskParaLocalMerge(91, 92, 93, 2, &handle));

  int32_t initial = 10;
  SLocalMergeReducerOps ops = {.reducerId = LOCAL_MERGE_REDUCER_EX_INTERVAL,
                               .fpCreateState = createReducerState,
                               .fpReducePut = putReducerState,
                               .fpReduceEnd = endReducerState,
                               .fpFreeState = freeReducerState};
  void* payload = nullptr;
  ASSERT_EQ(TSDB_CODE_SUCCESS, qInitLocalMergeReducer(handle, &ops, &initial, &payload));
  ASSERT_NE(nullptr, payload);

  SLocalMergeMemberIdentity first = {.isTaskPara = true, .paraId = 0};
  SLocalMergeMemberIdentity second = {.isTaskPara = true, .paraId = 1};
  int32_t firstValue = 2;
  int32_t secondValue = 3;
  ASSERT_EQ(TSDB_CODE_SUCCESS, qPutLocalMergeData(handle, &first, &firstValue));
  ASSERT_EQ(TSDB_CODE_SUCCESS, qPutLocalMergeData(handle, &second, &secondValue));
  ASSERT_EQ(TSDB_CODE_SUCCESS, qCompleteTaskParaLocalMerge(handle, first.paraId));
  ASSERT_EQ(TSDB_CODE_SUCCESS, qCompleteTaskParaLocalMerge(handle, second.paraId));

  const void* result = nullptr;
  ASSERT_EQ(TSDB_CODE_SUCCESS, qReadLocalMergeResult(handle, &result));
  ASSERT_NE(nullptr, result);
  EXPECT_EQ(15, static_cast<const LocalMergeReducerState*>(result)->value);
  EXPECT_EQ(2, static_cast<const LocalMergeReducerState*>(result)->ended);
  qReleaseTaskParaLocalMerge(handle, false);
}

TEST(LocalMergeTest, TaskParaRejectsReducerChangeAfterBinding) {
  void* handle = nullptr;
  ASSERT_EQ(TSDB_CODE_SUCCESS, qCreateTaskParaLocalMerge(94, 95, 96, 1, &handle));

  int32_t initial = 1;
  SLocalMergeReducerOps firstOps = {.reducerId = LOCAL_MERGE_REDUCER_EX_INTERVAL,
                                    .fpCreateState = createReducerState,
                                    .fpReducePut = putReducerState,
                                    .fpReduceEnd = endReducerState,
                                    .fpFreeState = freeReducerState};
  void* payload = nullptr;
  ASSERT_EQ(TSDB_CODE_SUCCESS, qInitLocalMergeReducer(handle, &firstOps, &initial, &payload));
  ASSERT_NE(nullptr, payload);

  SLocalMergeReducerOps secondOps = firstOps;
  secondOps.reducerId = LOCAL_MERGE_REDUCER_NONE + 2;
  payload = nullptr;
  EXPECT_EQ(TSDB_CODE_QRY_INVALID_INPUT, qInitLocalMergeReducer(handle, &secondOps, &initial, &payload));
  EXPECT_EQ(nullptr, payload);
  qReleaseTaskParaLocalMerge(handle, true);
}

TEST(LocalMergeTest, CancelledTaskParaRejectsReducerInitialization) {
  void* handle = nullptr;
  ASSERT_EQ(TSDB_CODE_SUCCESS, qCreateTaskParaLocalMerge(97, 98, 99, 1, &handle));
  ASSERT_EQ(TSDB_CODE_SUCCESS, qCancelTaskParaLocalMerge(handle));

  int32_t initial = 1;
  SLocalMergeReducerOps ops = {.reducerId = LOCAL_MERGE_REDUCER_EX_INTERVAL,
                               .fpCreateState = createReducerState,
                               .fpReducePut = putReducerState,
                               .fpReduceEnd = endReducerState,
                               .fpFreeState = freeReducerState};
  void* payload = nullptr;
  EXPECT_EQ(TSDB_CODE_QRY_INVALID_INPUT, qInitLocalMergeReducer(handle, &ops, &initial, &payload));
  EXPECT_EQ(nullptr, payload);
  qReleaseTaskParaLocalMerge(handle, false);
}

TEST(LocalMergeTest, NodeContractRejectsMissingReducer) {
  SArray* producers = taosArrayInit(1, sizeof(SLocalMergeProducerIdentity));
  ASSERT_NE(nullptr, producers);

  SLocalMergeProducerIdentity producer = {.queryId = 101, .clientId = 102, .taskId = 103};
  ASSERT_NE(nullptr, taosArrayPush(producers, &producer));
  uint64_t version = 0;
  ASSERT_EQ(TSDB_CODE_SUCCESS, qBuildLocalMergeMembershipVersion(producers, &version));

  SLocalMergeRuntimeContract contract = {
      .registryKey = {.queryId = 101, .clientId = 102, .functionId = 104},
      .membershipVersion = version,
      .pProducerIds = producers,
  };
  SLocalMergeHeader* header = nullptr;
  EXPECT_EQ(TSDB_CODE_INVALID_PARA, qGetNodeLocalMergeStateByContract(&contract, LOCAL_MERGE_REDUCER_NONE, &header));
  EXPECT_EQ(nullptr, header);
  ASSERT_EQ(TSDB_CODE_SUCCESS, qGetNodeLocalMergeStateByContract(&contract, LOCAL_MERGE_REDUCER_EX_INTERVAL, &header));
  ASSERT_NE(nullptr, header);
  ASSERT_EQ(TSDB_CODE_SUCCESS, qCancelLocalMerge(header));
  qReleaseLocalMergeState(header);
  taosArrayDestroy(producers);
}
