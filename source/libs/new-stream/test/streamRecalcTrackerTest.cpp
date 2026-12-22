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

#include <climits>
#include <initializer_list>
#include <memory>

#include "streamRecalcTracker.h"
#include "taoserror.h"

namespace {

struct ArrayDeleter {
  void operator()(SArray *pArray) const { taosArrayDestroy(pArray); }
};

struct RecalcDetailArrayDeleter {
  void operator()(SArray *pArray) const {
    for (size_t i = 0; i < taosArrayGetSize(pArray); ++i) {
      auto *detail = static_cast<SStreamRecalcDetail *>(taosArrayGet(pArray, i));
      taosMemoryFreeClear(detail->errorText);
    }
    taosArrayDestroy(pArray);
  }
};

struct TrackerDeleter {
  void operator()(SStreamRecalcTracker *pTracker) const { stRecalcTrackerDestroy(&pTracker); }
};

using ArrayPtr = std::unique_ptr<SArray, ArrayDeleter>;
using RecalcDetailArrayPtr = std::unique_ptr<SArray, RecalcDetailArrayDeleter>;
using TrackerPtr = std::unique_ptr<SStreamRecalcTracker, TrackerDeleter>;

ArrayPtr MakeGroups(std::initializer_list<int64_t> gids) {
  ArrayPtr groups{taosArrayInit(gids.size(), sizeof(int64_t))};
  if (groups == nullptr) return groups;
  for (int64_t gid : gids) {
    if (taosArrayPush(groups.get(), &gid) == nullptr) return nullptr;
  }
  return groups;
}

TrackerPtr MakeTracker() {
  SStreamRecalcTracker *tracker = nullptr;
  if (stRecalcTrackerCreate(&tracker) != TSDB_CODE_SUCCESS) return nullptr;
  return TrackerPtr{tracker};
}

ArrayPtr MakeContributors(SStreamRecalcTracker *tracker, std::initializer_list<SStreamRecalcContributor> values) {
  SArray *contributors = nullptr;
  for (const auto &value : values) {
    if (stRecalcContributorsAdd(tracker, &contributors, value.recalcId, value.requestedRange) != TSDB_CODE_SUCCESS) {
      taosArrayDestroy(contributors);
      return nullptr;
    }
  }
  return ArrayPtr{contributors};
}

void ConfirmNoDataGroups(SStreamRecalcTracker *tracker, int64_t recalcId, SStreamProgressRange requestedRange,
                         const SArray *groupIds) {
  SStreamRecalcNoDataGroups *groups = nullptr;
  ASSERT_EQ(stRecalcTrackerPrepareNoDataGroups(tracker, recalcId, requestedRange, groupIds, &groups),
            TSDB_CODE_SUCCESS);
  ASSERT_EQ(stRecalcTrackerCommitNoDataGroups(tracker, groups), TSDB_CODE_SUCCESS);
  stRecalcTrackerDestroyNoDataGroups(&groups);
}

ArrayPtr CopySnapshots(SStreamRecalcTracker *tracker, bool *historyValid = nullptr, int32_t *historyPct = nullptr) {
  bool    localHistoryValid = false;
  int32_t localHistoryPct = 0;
  SArray *snapshots = nullptr;
  if (stRecalcTrackerCopySnapshot(tracker, historyValid == nullptr ? &localHistoryValid : historyValid,
                                  historyPct == nullptr ? &localHistoryPct : historyPct,
                                  &snapshots) != TSDB_CODE_SUCCESS) {
    return nullptr;
  }
  return ArrayPtr{snapshots};
}

const SStreamRecalcSnapshot *FindSnapshot(const SArray *snapshots, int64_t recalcId) {
  for (size_t i = 0; i < taosArrayGetSize(snapshots); ++i) {
    const auto *snapshot = static_cast<const SStreamRecalcSnapshot *>(taosArrayGet(snapshots, i));
    if (snapshot->recalcId == recalcId) return snapshot;
  }
  return nullptr;
}

const SStreamRecalcDetail *FindDetail(const SArray *details, int64_t recalcId) {
  for (size_t i = 0; i < taosArrayGetSize(details); ++i) {
    const auto *detail = static_cast<const SStreamRecalcDetail *>(taosArrayGet(details, i));
    if (detail->recalcId == recalcId) return detail;
  }
  return nullptr;
}

void CopySnapshotsWithDetails(SStreamRecalcTracker *tracker, ArrayPtr *snapshots, RecalcDetailArrayPtr *details) {
  bool    historyValid = false;
  int32_t historyProgressPct = -1;
  SArray *rawSnapshots = nullptr;
  SArray *rawDetails = nullptr;
  ASSERT_EQ(
      stRecalcTrackerCopySnapshotWithDetails(tracker, &historyValid, &historyProgressPct, &rawSnapshots, &rawDetails),
      TSDB_CODE_SUCCESS);
  snapshots->reset(rawSnapshots);
  details->reset(rawDetails);
}

void ActivateAttempt(SStreamRecalcTracker *tracker, int64_t gid, SStreamProgressRange scanRange,
                     SStreamProgressRange calcRange, const SArray *contributors, SStreamRecalcAttemptRef *attempt) {
  SStreamRecalcAttemptState *prepared = nullptr;
  ASSERT_EQ(stRecalcAttemptCreate(taosArrayGetSize(contributors), &prepared), TSDB_CODE_SUCCESS);
  ASSERT_EQ(stRecalcTrackerActivateAttempt(tracker, &prepared, gid, scanRange, calcRange, contributors, attempt),
            TSDB_CODE_SUCCESS);
  EXPECT_EQ(prepared, nullptr);
  EXPECT_NE(attempt->chainId, 0);
  EXPECT_EQ(attempt->executionOrdinal, 0);
}

void FailAttempt(SStreamRecalcTracker *tracker, SStreamRecalcAttemptRef attempt, int32_t errorCode) {
  SStreamRecalcAttemptOutcome outcome = {};
  ASSERT_EQ(stRecalcTrackerRecordAttemptFailure(tracker, attempt, errorCode, &outcome), TSDB_CODE_SUCCESS);
  EXPECT_EQ(outcome.decision, STREAM_RECALC_ATTEMPT_EXHAUSTED);
  EXPECT_EQ(outcome.attempt.chainId, attempt.chainId);
  EXPECT_EQ(outcome.errorCode, errorCode);
}

struct AttemptFixture {
  TrackerPtr              tracker = MakeTracker();
  ArrayPtr                groups = MakeGroups({10});
  ArrayPtr                contributors;
  SStreamRecalcAttemptRef attempt = {};

  void Activate(int64_t recalcId) {
    ASSERT_NE(tracker, nullptr);
    ASSERT_NE(groups, nullptr);
    ASSERT_EQ(stRecalcTrackerRegisterJob(tracker.get(), recalcId, {100, 200}, groups.get()), TSDB_CODE_SUCCESS);
    contributors = MakeContributors(tracker.get(), {{recalcId, 0, {100, 200}}});
    ASSERT_NE(contributors, nullptr);
    SStreamRecalcAttemptState *prepared = nullptr;
    ASSERT_EQ(stRecalcAttemptCreate(taosArrayGetSize(contributors.get()), &prepared), TSDB_CODE_SUCCESS);
    ASSERT_EQ(stRecalcTrackerActivateAttempt(tracker.get(), &prepared, 10, {90, 210}, {100, 200}, contributors.get(),
                                             &attempt),
              TSDB_CODE_SUCCESS);
    EXPECT_EQ(prepared, nullptr);
    EXPECT_EQ(attempt.executionOrdinal, 0);
  }
};

int64_t ActiveJobCount(SStreamRecalcTracker *tracker) {
  int64_t activeJobCount = -1;
  bool    historyValid = false;
  int32_t historyProgressPct = -1;
  if (stRecalcTrackerGetDebugGauges(tracker, &activeJobCount, &historyValid, &historyProgressPct) !=
      TSDB_CODE_SUCCESS) {
    return -1;
  }
  return activeJobCount;
}

}  // namespace

TEST(StreamRecalcTrackerTest, RecalcProgressCountsCompletedWorkWhileOtherGroupsWait) {
  auto tracker = MakeTracker();
  ASSERT_NE(tracker, nullptr);
  auto groups = MakeGroups({10, 20});
  ASSERT_NE(groups, nullptr);
  ASSERT_EQ(stRecalcTrackerRegisterJob(tracker.get(), 7, {100, 200}, groups.get()), TSDB_CODE_SUCCESS);
  EXPECT_EQ(ActiveJobCount(tracker.get()), 1);
  ASSERT_EQ(stRecalcTrackerMarkJobRunning(tracker.get(), 7), TSDB_CODE_SUCCESS);
  EXPECT_EQ(ActiveJobCount(tracker.get()), 1);
  auto contributors = MakeContributors(tracker.get(), {{7, 0, {100, 200}}});
  ASSERT_NE(contributors, nullptr);

  uint64_t stepId = 0;
  ASSERT_EQ(stRecalcTrackerBeginStep(tracker.get(), 10, {100, 200}, contributors.get(), &stepId), TSDB_CODE_SUCCESS);
  EXPECT_EQ(ActiveJobCount(tracker.get()), 1);
  ASSERT_EQ(stRecalcTrackerSetTriggerDone(tracker.get(), stepId, 0), TSDB_CODE_SUCCESS);
  EXPECT_EQ(ActiveJobCount(tracker.get()), 1);
  auto snapshots = CopySnapshots(tracker.get());
  ASSERT_NE(snapshots, nullptr);
  ASSERT_EQ(taosArrayGetSize(snapshots.get()), 1);
  const auto *first = FindSnapshot(snapshots.get(), 7);
  ASSERT_NE(first, nullptr);
  EXPECT_EQ(first->progressPct, 50);
  EXPECT_EQ(first->progressTenths, 500);
  EXPECT_EQ(first->status, STREAM_RECALC_STATUS_RUNNING);

  ASSERT_EQ(stRecalcTrackerBeginStep(tracker.get(), 20, {100, 150}, contributors.get(), &stepId), TSDB_CODE_SUCCESS);
  ASSERT_EQ(stRecalcTrackerSetTriggerDone(tracker.get(), stepId, 0), TSDB_CODE_SUCCESS);
  snapshots = CopySnapshots(tracker.get());
  ASSERT_NE(FindSnapshot(snapshots.get(), 7), nullptr);
  EXPECT_EQ(FindSnapshot(snapshots.get(), 7)->progressPct, 75);

  ASSERT_EQ(stRecalcTrackerBeginStep(tracker.get(), 20, {150, 200}, contributors.get(), &stepId), TSDB_CODE_SUCCESS);
  ASSERT_EQ(stRecalcTrackerSetTriggerDone(tracker.get(), stepId, 0), TSDB_CODE_SUCCESS);
  EXPECT_EQ(ActiveJobCount(tracker.get()), 0);
  snapshots = CopySnapshots(tracker.get());
  ASSERT_NE(snapshots, nullptr);
  const auto *finished = FindSnapshot(snapshots.get(), 7);
  ASSERT_NE(finished, nullptr);
  EXPECT_EQ(finished->progressPct, 100);
  EXPECT_EQ(finished->status, STREAM_RECALC_STATUS_FINISHED);
}

TEST(StreamRecalcTrackerTest, ConfirmedEmptyPrefixLetsLaterGroupFinish) {
  auto tracker = MakeTracker();
  ASSERT_NE(tracker, nullptr);
  auto groups = MakeGroups({10, 20});
  ASSERT_NE(groups, nullptr);
  ASSERT_EQ(stRecalcTrackerRegisterJob(tracker.get(), 700, {100, 200}, groups.get()), TSDB_CODE_SUCCESS);
  auto contributors = MakeContributors(tracker.get(), {{700, 0, {100, 200}}});
  ASSERT_NE(contributors, nullptr);

  uint64_t stepId = 0;
  ASSERT_EQ(stRecalcTrackerBeginStep(tracker.get(), 10, {100, 200}, contributors.get(), &stepId), TSDB_CODE_SUCCESS);
  ASSERT_EQ(stRecalcTrackerSetTriggerDone(tracker.get(), stepId, 0), TSDB_CODE_SUCCESS);
  ASSERT_EQ(stRecalcTrackerConfirmGroupPrefix(tracker.get(), 20, 120, contributors.get()), TSDB_CODE_SUCCESS);

  auto snapshots = CopySnapshots(tracker.get());
  ASSERT_NE(snapshots, nullptr);
  const auto *prefix = FindSnapshot(snapshots.get(), 700);
  ASSERT_NE(prefix, nullptr);
  EXPECT_EQ(prefix->progressPct, 55);
  EXPECT_EQ(prefix->status, STREAM_RECALC_STATUS_RUNNING);

  ASSERT_EQ(stRecalcTrackerBeginStep(tracker.get(), 20, {120, 200}, contributors.get(), &stepId), TSDB_CODE_SUCCESS);
  ASSERT_EQ(stRecalcTrackerSetTriggerDone(tracker.get(), stepId, 0), TSDB_CODE_SUCCESS);
  snapshots = CopySnapshots(tracker.get());
  ASSERT_NE(snapshots, nullptr);
  const auto *finished = FindSnapshot(snapshots.get(), 700);
  ASSERT_NE(finished, nullptr);
  EXPECT_EQ(finished->progressPct, 100);
  EXPECT_EQ(finished->status, STREAM_RECALC_STATUS_FINISHED);
}

TEST(StreamRecalcTrackerTest, ConfirmedNoDataGroupFinishesWithoutStep) {
  auto tracker = MakeTracker();
  ASSERT_NE(tracker, nullptr);
  auto groups = MakeGroups({10});
  ASSERT_NE(groups, nullptr);
  ASSERT_EQ(stRecalcTrackerRegisterJob(tracker.get(), 701, {100, 200}, groups.get()), TSDB_CODE_SUCCESS);
  auto contributors = MakeContributors(tracker.get(), {{701, 0, {100, 200}}});
  ASSERT_NE(contributors, nullptr);

  ASSERT_EQ(stRecalcTrackerConfirmGroupPrefix(tracker.get(), 10, 200, contributors.get()), TSDB_CODE_SUCCESS);
  auto snapshots = CopySnapshots(tracker.get());
  ASSERT_NE(snapshots, nullptr);
  const auto *finished = FindSnapshot(snapshots.get(), 701);
  ASSERT_NE(finished, nullptr);
  EXPECT_EQ(finished->progressPct, 100);
  EXPECT_EQ(finished->status, STREAM_RECALC_STATUS_FINISHED);
}

TEST(StreamRecalcTrackerTest, ConfirmedPrefixUsesFirstDataAsProgressStart) {
  auto tracker = MakeTracker();
  ASSERT_NE(tracker, nullptr);
  auto groups = MakeGroups({10});
  ASSERT_NE(groups, nullptr);
  ASSERT_EQ(stRecalcTrackerRegisterJob(tracker.get(), 702, {0, 20000}, groups.get()), TSDB_CODE_SUCCESS);
  auto contributors = MakeContributors(tracker.get(), {{702, 0, {0, 20000}}});
  ASSERT_NE(contributors, nullptr);

  ASSERT_EQ(stRecalcTrackerConfirmGroupPrefix(tracker.get(), 10, 10000, contributors.get()), TSDB_CODE_SUCCESS);
  auto snapshots = CopySnapshots(tracker.get());
  ASSERT_NE(snapshots, nullptr);
  const auto *prefix = FindSnapshot(snapshots.get(), 702);
  ASSERT_NE(prefix, nullptr);
  EXPECT_EQ(prefix->progressPct, 0);

  uint64_t stepId = 0;
  ASSERT_EQ(stRecalcTrackerBeginStep(tracker.get(), 10, {10000, 20000}, contributors.get(), &stepId),
            TSDB_CODE_SUCCESS);
  ASSERT_EQ(stRecalcTrackerSetTriggerDone(tracker.get(), stepId, 0), TSDB_CODE_SUCCESS);
  snapshots = CopySnapshots(tracker.get());
  ASSERT_NE(snapshots, nullptr);
  const auto *finished = FindSnapshot(snapshots.get(), 702);
  ASSERT_NE(finished, nullptr);
  EXPECT_EQ(finished->progressPct, 100);
  EXPECT_EQ(finished->status, STREAM_RECALC_STATUS_FINISHED);
}

TEST(StreamRecalcTrackerAttemptTest, UsesActualDataBoundsAndWaitsForCompletion) {
  auto tracker = MakeTracker();
  auto groups = MakeGroups({10});
  ASSERT_NE(tracker, nullptr);
  ASSERT_NE(groups, nullptr);
  constexpr int64_t jobId = 703;
  const SStreamProgressRange requested = {0, 1000000};
  ASSERT_EQ(stRecalcTrackerRegisterJob(tracker.get(), jobId, requested, groups.get()), TSDB_CODE_SUCCESS);
  auto contributors = MakeContributors(tracker.get(), {{jobId, 0, requested}});
  ASSERT_NE(contributors, nullptr);
  SStreamRecalcAttemptRef attempt = {};
  ActivateAttempt(tracker.get(), 10, requested, requested, contributors.get(), &attempt);
  ASSERT_EQ(stRecalcTrackerSetGroupDataRange(tracker.get(), 10, {10000, 20000}, contributors.get()), TSDB_CODE_SUCCESS);

  SStreamRecalcAttemptOutcome outcome = {};
  uint64_t stepId = 0;
  ASSERT_EQ(stRecalcTrackerBeginAttemptStep(tracker.get(), attempt, 10, {10000, 15000}, contributors.get(), &stepId),
            TSDB_CODE_SUCCESS);
  ASSERT_EQ(stRecalcTrackerSetAttemptTriggerDone(tracker.get(), attempt, stepId, 0, TSDB_CODE_SUCCESS, &outcome),
            TSDB_CODE_SUCCESS);
  auto snapshots = CopySnapshots(tracker.get());
  const auto *snapshot = FindSnapshot(snapshots.get(), jobId);
  ASSERT_NE(snapshot, nullptr);
  EXPECT_EQ(snapshot->progressPct, 50);
  EXPECT_EQ(snapshot->start, requested.start);
  EXPECT_EQ(snapshot->end, requested.end);

  ASSERT_EQ(stRecalcTrackerBeginAttemptStep(tracker.get(), attempt, 10, {15000, 20000}, contributors.get(), &stepId),
            TSDB_CODE_SUCCESS);
  ASSERT_EQ(stRecalcTrackerSetAttemptTriggerDone(tracker.get(), attempt, stepId, 0, TSDB_CODE_SUCCESS, &outcome),
            TSDB_CODE_SUCCESS);
  snapshots = CopySnapshots(tracker.get());
  snapshot = FindSnapshot(snapshots.get(), jobId);
  ASSERT_NE(snapshot, nullptr);
  EXPECT_EQ(snapshot->progressPct, 99);
  EXPECT_EQ(snapshot->status, STREAM_RECALC_STATUS_RUNNING);
  ASSERT_EQ(stRecalcTrackerCompleteAttempt(tracker.get(), attempt, &outcome), TSDB_CODE_SUCCESS);
  snapshots = CopySnapshots(tracker.get());
  snapshot = FindSnapshot(snapshots.get(), jobId);
  ASSERT_NE(snapshot, nullptr);
  EXPECT_EQ(snapshot->progressPct, 100);
  EXPECT_EQ(snapshot->status, STREAM_RECALC_STATUS_FINISHED);
}

TEST(StreamRecalcTrackerTest, BatchConfirmedNoDataGroupsRefreshProgressOnce) {
  auto tracker = MakeTracker();
  ASSERT_NE(tracker, nullptr);
  auto groups = MakeGroups({10, 20});
  ASSERT_NE(groups, nullptr);
  ASSERT_EQ(stRecalcTrackerRegisterJob(tracker.get(), 702, {100, 200}, groups.get()), TSDB_CODE_SUCCESS);

  auto firstBatch = MakeGroups({10});
  ASSERT_NE(firstBatch, nullptr);
  ConfirmNoDataGroups(tracker.get(), 702, {100, 200}, firstBatch.get());
  auto snapshots = CopySnapshots(tracker.get());
  ASSERT_NE(snapshots, nullptr);
  const auto *partial = FindSnapshot(snapshots.get(), 702);
  ASSERT_NE(partial, nullptr);
  EXPECT_EQ(partial->progressPct, 50);
  EXPECT_EQ(partial->status, STREAM_RECALC_STATUS_RUNNING);
  ConfirmNoDataGroups(tracker.get(), 702, {100, 200}, firstBatch.get());
  snapshots = CopySnapshots(tracker.get());
  ASSERT_NE(FindSnapshot(snapshots.get(), 702), nullptr);
  EXPECT_EQ(FindSnapshot(snapshots.get(), 702)->progressTenths, 500);

  auto secondBatch = MakeGroups({20});
  ASSERT_NE(secondBatch, nullptr);
  ConfirmNoDataGroups(tracker.get(), 702, {100, 200}, secondBatch.get());
  snapshots = CopySnapshots(tracker.get());
  ASSERT_NE(snapshots, nullptr);
  const auto *finished = FindSnapshot(snapshots.get(), 702);
  ASSERT_NE(finished, nullptr);
  EXPECT_EQ(finished->progressPct, 100);
  EXPECT_EQ(finished->status, STREAM_RECALC_STATUS_FINISHED);
}

TEST(StreamRecalcTrackerTest, OpenEndedNoDataGroupAddsNoProgressWork) {
  auto tracker = MakeTracker();
  ASSERT_NE(tracker, nullptr);
  auto groups = MakeGroups({10, 20});
  ASSERT_NE(groups, nullptr);
  ASSERT_EQ(stRecalcTrackerRegisterJob(tracker.get(), 703, {100, TSKEY_MAX}, groups.get()), TSDB_CODE_SUCCESS);

  auto emptyGroups = MakeGroups({20});
  ASSERT_NE(emptyGroups, nullptr);
  ConfirmNoDataGroups(tracker.get(), 703, {100, TSKEY_MAX}, emptyGroups.get());
  auto snapshots = CopySnapshots(tracker.get());
  ASSERT_NE(snapshots, nullptr);
  const auto *snapshot = FindSnapshot(snapshots.get(), 703);
  ASSERT_NE(snapshot, nullptr);
  EXPECT_EQ(snapshot->progressPct, 0);
  EXPECT_EQ(snapshot->status, STREAM_RECALC_STATUS_RUNNING);
}

TEST(StreamRecalcTrackerTest, EmptyGroupSnapshotFinishesImmediately) {
  auto tracker = MakeTracker();
  ASSERT_NE(tracker, nullptr);
  auto groups = MakeGroups({});
  ASSERT_NE(groups, nullptr);

  ASSERT_EQ(stRecalcTrackerRegisterJob(tracker.get(), 8, {100, 200}, groups.get()), TSDB_CODE_SUCCESS);
  EXPECT_EQ(ActiveJobCount(tracker.get()), 0);
  auto snapshots = CopySnapshots(tracker.get());
  ASSERT_NE(snapshots, nullptr);
  const auto *snapshot = FindSnapshot(snapshots.get(), 8);
  ASSERT_NE(snapshot, nullptr);
  EXPECT_EQ(snapshot->progressPct, 100);
  EXPECT_EQ(snapshot->status, STREAM_RECALC_STATUS_FINISHED);
}

TEST(StreamRecalcTrackerTest, SameIdSameRangeIsIdempotent) {
  auto tracker = MakeTracker();
  ASSERT_NE(tracker, nullptr);
  auto groups = MakeGroups({10});
  ASSERT_NE(groups, nullptr);
  ASSERT_EQ(stRecalcTrackerRegisterJob(tracker.get(), 9, {100, 200}, groups.get()), TSDB_CODE_SUCCESS);

  int64_t laterGroup = 20;
  ASSERT_NE(taosArrayPush(groups.get(), &laterGroup), nullptr);
  ASSERT_EQ(stRecalcTrackerRegisterJob(tracker.get(), 9, {100, 200}, groups.get()), TSDB_CODE_SUCCESS);
  ASSERT_EQ(stRecalcTrackerMarkJobRunning(tracker.get(), 9), TSDB_CODE_SUCCESS);
  auto contributors = MakeContributors(tracker.get(), {{9, 0, {100, 200}}});
  ASSERT_NE(contributors, nullptr);
  uint64_t stepId = 0;
  ASSERT_EQ(stRecalcTrackerBeginStep(tracker.get(), 10, {100, 200}, contributors.get(), &stepId), TSDB_CODE_SUCCESS);
  ASSERT_EQ(stRecalcTrackerSetTriggerDone(tracker.get(), stepId, 0), TSDB_CODE_SUCCESS);

  auto snapshots = CopySnapshots(tracker.get());
  ASSERT_NE(snapshots, nullptr);
  const auto *snapshot = FindSnapshot(snapshots.get(), 9);
  ASSERT_NE(snapshot, nullptr);
  EXPECT_EQ(snapshot->progressPct, 100);
  EXPECT_EQ(snapshot->status, STREAM_RECALC_STATUS_FINISHED);
}

TEST(StreamRecalcTrackerTest, SameIdDifferentRangeIsRejected) {
  auto tracker = MakeTracker();
  ASSERT_NE(tracker, nullptr);
  auto groups = MakeGroups({10});
  ASSERT_NE(groups, nullptr);

  ASSERT_EQ(stRecalcTrackerRegisterJob(tracker.get(), 10, {100, 200}, groups.get()), TSDB_CODE_SUCCESS);
  EXPECT_EQ(stRecalcTrackerRegisterJob(tracker.get(), 10, {100, 201}, groups.get()), TSDB_CODE_INVALID_MSG);
  auto snapshots = CopySnapshots(tracker.get());
  ASSERT_NE(snapshots, nullptr);
  const auto *snapshot = FindSnapshot(snapshots.get(), 10);
  ASSERT_NE(snapshot, nullptr);
  EXPECT_EQ(snapshot->start, 100);
  EXPECT_EQ(snapshot->end, 200);
  EXPECT_EQ(snapshot->status, STREAM_RECALC_STATUS_PENDING);
}

TEST(StreamRecalcTrackerTest, MergedGapDoesNotCountForEitherJob) {
  auto tracker = MakeTracker();
  ASSERT_NE(tracker, nullptr);
  auto groups = MakeGroups({10});
  ASSERT_NE(groups, nullptr);
  ASSERT_EQ(stRecalcTrackerRegisterJob(tracker.get(), 11, {100, 150}, groups.get()), TSDB_CODE_SUCCESS);
  ASSERT_EQ(stRecalcTrackerRegisterJob(tracker.get(), 12, {200, 250}, groups.get()), TSDB_CODE_SUCCESS);
  ASSERT_EQ(stRecalcTrackerMarkJobRunning(tracker.get(), 11), TSDB_CODE_SUCCESS);
  ASSERT_EQ(stRecalcTrackerMarkJobRunning(tracker.get(), 12), TSDB_CODE_SUCCESS);

  auto left = MakeContributors(tracker.get(), {{11, 0, {100, 150}}});
  auto right = MakeContributors(tracker.get(), {{12, 0, {200, 250}}, {12, 0, {200, 250}}});
  ASSERT_NE(left, nullptr);
  ASSERT_NE(right, nullptr);
  SArray *merged = left.get();
  ASSERT_EQ(stRecalcContributorsMerge(&merged, right.get()), TSDB_CODE_SUCCESS);
  ASSERT_EQ(stRecalcContributorsMerge(&merged, right.get()), TSDB_CODE_SUCCESS);
  ASSERT_EQ(merged, left.get());
  ASSERT_EQ(taosArrayGetSize(merged), 2);

  uint64_t stepId = 0;
  ASSERT_EQ(stRecalcTrackerBeginStep(tracker.get(), 10, {100, 225}, merged, &stepId), TSDB_CODE_SUCCESS);
  ASSERT_EQ(stRecalcTrackerSetTriggerDone(tracker.get(), stepId, 0), TSDB_CODE_SUCCESS);
  auto snapshots = CopySnapshots(tracker.get());
  ASSERT_NE(snapshots, nullptr);
  const auto *first = FindSnapshot(snapshots.get(), 11);
  const auto *second = FindSnapshot(snapshots.get(), 12);
  ASSERT_NE(first, nullptr);
  ASSERT_NE(second, nullptr);
  EXPECT_EQ(first->progressPct, 100);
  EXPECT_EQ(second->progressPct, 50);
}

TEST(StreamRecalcTrackerTest, StartedStepCannotGainContributor) {
  auto tracker = MakeTracker();
  ASSERT_NE(tracker, nullptr);
  auto groups = MakeGroups({10});
  ASSERT_NE(groups, nullptr);
  ASSERT_EQ(stRecalcTrackerRegisterJob(tracker.get(), 13, {100, 200}, groups.get()), TSDB_CODE_SUCCESS);
  ASSERT_EQ(stRecalcTrackerRegisterJob(tracker.get(), 14, {100, 200}, groups.get()), TSDB_CODE_SUCCESS);
  ASSERT_EQ(stRecalcTrackerMarkJobRunning(tracker.get(), 13), TSDB_CODE_SUCCESS);

  auto contributors = MakeContributors(tracker.get(), {{13, 0, {100, 200}}});
  ASSERT_NE(contributors, nullptr);
  uint64_t stepId = 0;
  ASSERT_EQ(stRecalcTrackerBeginStep(tracker.get(), 10, {100, 200}, contributors.get(), &stepId), TSDB_CODE_SUCCESS);
  SArray *contributorsRaw = contributors.get();
  ASSERT_EQ(stRecalcContributorsAdd(tracker.get(), &contributorsRaw, 14, {100, 200}), TSDB_CODE_SUCCESS);
  ASSERT_EQ(contributorsRaw, contributors.get());
  ASSERT_EQ(stRecalcTrackerSetTriggerDone(tracker.get(), stepId, 0), TSDB_CODE_SUCCESS);

  auto snapshots = CopySnapshots(tracker.get());
  ASSERT_NE(snapshots, nullptr);
  const auto *started = FindSnapshot(snapshots.get(), 13);
  const auto *late = FindSnapshot(snapshots.get(), 14);
  ASSERT_NE(started, nullptr);
  ASSERT_NE(late, nullptr);
  EXPECT_EQ(started->status, STREAM_RECALC_STATUS_FINISHED);
  EXPECT_EQ(started->progressPct, 100);
  EXPECT_EQ(late->status, STREAM_RECALC_STATUS_PENDING);
  EXPECT_EQ(late->progressPct, 0);
}

TEST(StreamRecalcTrackerTest, BeginStepMarksPendingContributorRunning) {
  auto tracker = MakeTracker();
  ASSERT_NE(tracker, nullptr);
  auto groups = MakeGroups({10});
  ASSERT_NE(groups, nullptr);
  ASSERT_EQ(stRecalcTrackerRegisterJob(tracker.get(), 24, {100, 200}, groups.get()), TSDB_CODE_SUCCESS);
  auto contributors = MakeContributors(tracker.get(), {{24, 0, {100, 200}}});
  ASSERT_NE(contributors, nullptr);

  uint64_t stepId = 0;
  ASSERT_EQ(stRecalcTrackerBeginStep(tracker.get(), 10, {100, 150}, contributors.get(), &stepId), TSDB_CODE_SUCCESS);
  auto snapshots = CopySnapshots(tracker.get());
  ASSERT_NE(snapshots, nullptr);
  const auto *snapshot = FindSnapshot(snapshots.get(), 24);
  ASSERT_NE(snapshot, nullptr);
  EXPECT_EQ(snapshot->status, STREAM_RECALC_STATUS_RUNNING);
  EXPECT_EQ(snapshot->progressPct, 0);
}

TEST(StreamRecalcTrackerTest, ReaderDoneWithoutRunnerDoneDoesNotCommit) {
  auto tracker = MakeTracker();
  ASSERT_NE(tracker, nullptr);
  auto groups = MakeGroups({10});
  ASSERT_NE(groups, nullptr);
  ASSERT_EQ(stRecalcTrackerRegisterJob(tracker.get(), 15, {100, 200}, groups.get()), TSDB_CODE_SUCCESS);
  ASSERT_EQ(stRecalcTrackerMarkJobRunning(tracker.get(), 15), TSDB_CODE_SUCCESS);
  auto contributors = MakeContributors(tracker.get(), {{15, 0, {100, 200}}});
  ASSERT_NE(contributors, nullptr);

  uint64_t stepId = 0;
  ASSERT_EQ(stRecalcTrackerBeginStep(tracker.get(), 10, {100, 200}, contributors.get(), &stepId), TSDB_CODE_SUCCESS);
  ASSERT_EQ(stRecalcTrackerAddReader(tracker.get(), stepId, 11), TSDB_CODE_SUCCESS);
  ASSERT_EQ(stRecalcTrackerAddRunner(tracker.get(), stepId, 22), TSDB_CODE_SUCCESS);
  ASSERT_EQ(stRecalcTrackerSetTriggerDone(tracker.get(), stepId, 0), TSDB_CODE_SUCCESS);
  ASSERT_EQ(stRecalcTrackerCompleteReader(tracker.get(), stepId, 11), TSDB_CODE_SUCCESS);

  auto snapshots = CopySnapshots(tracker.get());
  ASSERT_NE(snapshots, nullptr);
  const auto *waiting = FindSnapshot(snapshots.get(), 15);
  ASSERT_NE(waiting, nullptr);
  EXPECT_EQ(waiting->progressPct, 0);
  EXPECT_EQ(waiting->status, STREAM_RECALC_STATUS_RUNNING);

  ASSERT_EQ(stRecalcTrackerCompleteRunner(tracker.get(), stepId, 22), TSDB_CODE_SUCCESS);
  snapshots = CopySnapshots(tracker.get());
  ASSERT_NE(snapshots, nullptr);
  const auto *finished = FindSnapshot(snapshots.get(), 15);
  ASSERT_NE(finished, nullptr);
  EXPECT_EQ(finished->progressPct, 100);
  EXPECT_EQ(finished->status, STREAM_RECALC_STATUS_FINISHED);
}

TEST(StreamRecalcTrackerTest, GroupedRunnerRequestRegistersOneProgressToken) {
  auto tracker = MakeTracker();
  ASSERT_NE(tracker, nullptr);
  auto groups = MakeGroups({10});
  ASSERT_NE(groups, nullptr);
  ASSERT_EQ(stRecalcTrackerRegisterJob(tracker.get(), 150, {100, 200}, groups.get()), TSDB_CODE_SUCCESS);
  auto contributors = MakeContributors(tracker.get(), {{150, 0, {100, 200}}});
  ASSERT_NE(contributors, nullptr);

  uint64_t stepId = 0;
  ASSERT_EQ(stRecalcTrackerBeginStep(tracker.get(), 10, {100, 200}, contributors.get(), &stepId), TSDB_CODE_SUCCESS);
  ASSERT_EQ(stRecalcTrackerAddRunner(tracker.get(), stepId, 220), TSDB_CODE_SUCCESS);
  EXPECT_EQ(stRecalcTrackerAddRunner(tracker.get(), stepId, 220), TSDB_CODE_SUCCESS);
  ASSERT_EQ(stRecalcTrackerSetTriggerDone(tracker.get(), stepId, 0), TSDB_CODE_SUCCESS);

  auto snapshots = CopySnapshots(tracker.get());
  ASSERT_NE(snapshots, nullptr);
  const auto *waiting = FindSnapshot(snapshots.get(), 150);
  ASSERT_NE(waiting, nullptr);
  EXPECT_EQ(waiting->progressPct, 0);
  EXPECT_EQ(waiting->status, STREAM_RECALC_STATUS_RUNNING);
}

TEST(StreamRecalcTrackerTest, GroupedPendingRunnerDoesNotAdvanceCommittedThrough) {
  auto tracker = MakeTracker();
  ASSERT_NE(tracker, nullptr);
  auto groups = MakeGroups({10});
  ASSERT_NE(groups, nullptr);
  ASSERT_EQ(stRecalcTrackerRegisterJob(tracker.get(), 151, {100, 200}, groups.get()), TSDB_CODE_SUCCESS);
  auto contributors = MakeContributors(tracker.get(), {{151, 0, {100, 200}}});
  ASSERT_NE(contributors, nullptr);

  uint64_t stepId = 0;
  ASSERT_EQ(stRecalcTrackerBeginStep(tracker.get(), 10, {100, 200}, contributors.get(), &stepId), TSDB_CODE_SUCCESS);
  ASSERT_EQ(stRecalcTrackerAddRunner(tracker.get(), stepId, 222), TSDB_CODE_SUCCESS);
  ASSERT_EQ(stRecalcTrackerSetTriggerDone(tracker.get(), stepId, 0), TSDB_CODE_SUCCESS);
  ASSERT_EQ(stRecalcTrackerSetTriggerDone(tracker.get(), stepId, 0), TSDB_CODE_SUCCESS);

  auto snapshots = CopySnapshots(tracker.get());
  ASSERT_NE(snapshots, nullptr);
  const auto *retrying = FindSnapshot(snapshots.get(), 151);
  ASSERT_NE(retrying, nullptr);
  EXPECT_EQ(retrying->progressPct, 0);
  EXPECT_EQ(retrying->status, STREAM_RECALC_STATUS_RUNNING);
}

TEST(StreamRecalcTrackerTest, GroupedCompletionAdvancesEveryContributorTogether) {
  auto tracker = MakeTracker();
  ASSERT_NE(tracker, nullptr);
  auto groups = MakeGroups({10});
  ASSERT_NE(groups, nullptr);
  ASSERT_EQ(stRecalcTrackerRegisterJob(tracker.get(), 152, {100, 200}, groups.get()), TSDB_CODE_SUCCESS);
  ASSERT_EQ(stRecalcTrackerRegisterJob(tracker.get(), 153, {100, 200}, groups.get()), TSDB_CODE_SUCCESS);
  auto contributors = MakeContributors(tracker.get(), {{152, 0, {100, 200}}, {153, 0, {100, 200}}});
  ASSERT_NE(contributors, nullptr);

  uint64_t stepId = 0;
  ASSERT_EQ(stRecalcTrackerBeginStep(tracker.get(), 10, {100, 200}, contributors.get(), &stepId), TSDB_CODE_SUCCESS);
  ASSERT_EQ(stRecalcTrackerAddRunner(tracker.get(), stepId, 223), TSDB_CODE_SUCCESS);
  ASSERT_EQ(stRecalcTrackerSetTriggerDone(tracker.get(), stepId, 0), TSDB_CODE_SUCCESS);

  auto snapshots = CopySnapshots(tracker.get());
  ASSERT_NE(snapshots, nullptr);
  ASSERT_NE(FindSnapshot(snapshots.get(), 152), nullptr);
  ASSERT_NE(FindSnapshot(snapshots.get(), 153), nullptr);
  EXPECT_EQ(FindSnapshot(snapshots.get(), 152)->progressPct, 0);
  EXPECT_EQ(FindSnapshot(snapshots.get(), 153)->progressPct, 0);

  ASSERT_EQ(stRecalcTrackerCompleteRunner(tracker.get(), stepId, 223), TSDB_CODE_SUCCESS);
  snapshots = CopySnapshots(tracker.get());
  ASSERT_NE(snapshots, nullptr);
  const auto *first = FindSnapshot(snapshots.get(), 152);
  const auto *second = FindSnapshot(snapshots.get(), 153);
  ASSERT_NE(first, nullptr);
  ASSERT_NE(second, nullptr);
  EXPECT_EQ(first->progressPct, 100);
  EXPECT_EQ(first->status, STREAM_RECALC_STATUS_FINISHED);
  EXPECT_EQ(second->progressPct, 100);
  EXPECT_EQ(second->status, STREAM_RECALC_STATUS_FINISHED);
}

TEST(StreamRecalcTrackerTest, NoDataStepCommitsAfterTriggerDone) {
  auto tracker = MakeTracker();
  ASSERT_NE(tracker, nullptr);
  auto groups = MakeGroups({10});
  ASSERT_NE(groups, nullptr);
  ASSERT_EQ(stRecalcTrackerRegisterJob(tracker.get(), 16, {100, 200}, groups.get()), TSDB_CODE_SUCCESS);
  ASSERT_EQ(stRecalcTrackerMarkJobRunning(tracker.get(), 16), TSDB_CODE_SUCCESS);
  auto contributors = MakeContributors(tracker.get(), {{16, 0, {100, 200}}});
  ASSERT_NE(contributors, nullptr);

  uint64_t stepId = 0;
  ASSERT_EQ(stRecalcTrackerBeginStep(tracker.get(), 10, {100, 200}, contributors.get(), &stepId), TSDB_CODE_SUCCESS);
  ASSERT_EQ(stRecalcTrackerAddReader(tracker.get(), stepId, 31), TSDB_CODE_SUCCESS);
  ASSERT_EQ(stRecalcTrackerCompleteReader(tracker.get(), stepId, 31), TSDB_CODE_SUCCESS);
  auto snapshots = CopySnapshots(tracker.get());
  ASSERT_NE(snapshots, nullptr);
  ASSERT_EQ(FindSnapshot(snapshots.get(), 16)->progressPct, 0);

  ASSERT_EQ(stRecalcTrackerSetTriggerDone(tracker.get(), stepId, 0), TSDB_CODE_SUCCESS);
  snapshots = CopySnapshots(tracker.get());
  ASSERT_NE(snapshots, nullptr);
  const auto *finished = FindSnapshot(snapshots.get(), 16);
  ASSERT_NE(finished, nullptr);
  EXPECT_EQ(finished->progressPct, 100);
  EXPECT_EQ(finished->status, STREAM_RECALC_STATUS_FINISHED);
}

TEST(StreamRecalcTrackerTest, DuplicateCallbackCommitsOnce) {
  auto tracker = MakeTracker();
  ASSERT_NE(tracker, nullptr);
  auto groups = MakeGroups({10});
  ASSERT_NE(groups, nullptr);
  ASSERT_EQ(stRecalcTrackerRegisterJob(tracker.get(), 17, {100, 200}, groups.get()), TSDB_CODE_SUCCESS);
  ASSERT_EQ(stRecalcTrackerMarkJobRunning(tracker.get(), 17), TSDB_CODE_SUCCESS);
  auto contributors = MakeContributors(tracker.get(), {{17, 0, {100, 200}}});
  ASSERT_NE(contributors, nullptr);

  uint64_t stepId = 0;
  ASSERT_EQ(stRecalcTrackerBeginStep(tracker.get(), 10, {100, 150}, contributors.get(), &stepId), TSDB_CODE_SUCCESS);
  ASSERT_EQ(stRecalcTrackerAddReader(tracker.get(), stepId, 42), TSDB_CODE_SUCCESS);
  ASSERT_EQ(stRecalcTrackerSetTriggerDone(tracker.get(), stepId, 1), TSDB_CODE_SUCCESS);
  ASSERT_EQ(stRecalcTrackerCompleteRunner(tracker.get(), stepId, 41), TSDB_CODE_INVALID_MSG);
  ASSERT_EQ(stRecalcTrackerAddRunner(tracker.get(), stepId, 41), TSDB_CODE_SUCCESS);
  ASSERT_EQ(stRecalcTrackerAddRunner(tracker.get(), stepId, 41), TSDB_CODE_SUCCESS);
  ASSERT_EQ(stRecalcTrackerAddRunner(tracker.get(), stepId, 44), TSDB_CODE_INVALID_MSG);
  ASSERT_EQ(stRecalcTrackerSetTriggerDone(tracker.get(), stepId, 1), TSDB_CODE_SUCCESS);
  ASSERT_EQ(stRecalcTrackerCompleteReader(tracker.get(), stepId, 42), TSDB_CODE_SUCCESS);
  ASSERT_EQ(stRecalcTrackerCompleteReader(tracker.get(), stepId, 42), TSDB_CODE_SUCCESS);
  ASSERT_EQ(stRecalcTrackerCompleteReader(tracker.get(), stepId, 43), TSDB_CODE_INVALID_MSG);
  ASSERT_EQ(stRecalcTrackerCompleteRunner(tracker.get(), stepId, 41), TSDB_CODE_SUCCESS);
  ASSERT_EQ(stRecalcTrackerCompleteRunner(tracker.get(), stepId, 41), TSDB_CODE_SUCCESS);

  auto snapshots = CopySnapshots(tracker.get());
  ASSERT_NE(snapshots, nullptr);
  const auto *snapshot = FindSnapshot(snapshots.get(), 17);
  ASSERT_NE(snapshot, nullptr);
  EXPECT_EQ(snapshot->progressPct, 50);
  EXPECT_EQ(snapshot->status, STREAM_RECALC_STATUS_RUNNING);
}

TEST(StreamRecalcTrackerTest, DynamicReadersWaitForTriggerDoneAndAllRegisteredCallbacks) {
  auto tracker = MakeTracker();
  ASSERT_NE(tracker, nullptr);
  auto groups = MakeGroups({10});
  ASSERT_NE(groups, nullptr);
  ASSERT_EQ(stRecalcTrackerRegisterJob(tracker.get(), 1700, {100, 200}, groups.get()), TSDB_CODE_SUCCESS);
  auto contributors = MakeContributors(tracker.get(), {{1700, 0, {100, 200}}});
  ASSERT_NE(contributors, nullptr);

  uint64_t stepId = 0;
  ASSERT_EQ(stRecalcTrackerBeginStep(tracker.get(), 10, {100, 200}, contributors.get(), &stepId), TSDB_CODE_SUCCESS);
  ASSERT_EQ(stRecalcTrackerAddReader(tracker.get(), stepId, 51), TSDB_CODE_SUCCESS);
  ASSERT_EQ(stRecalcTrackerCompleteReader(tracker.get(), stepId, 51), TSDB_CODE_SUCCESS);
  ASSERT_EQ(stRecalcTrackerAddReader(tracker.get(), stepId, 52), TSDB_CODE_SUCCESS);
  ASSERT_EQ(stRecalcTrackerCompleteReader(tracker.get(), stepId, 52), TSDB_CODE_SUCCESS);

  auto snapshots = CopySnapshots(tracker.get());
  ASSERT_NE(snapshots, nullptr);
  EXPECT_EQ(FindSnapshot(snapshots.get(), 1700)->progressPct, 0);
  EXPECT_EQ(FindSnapshot(snapshots.get(), 1700)->status, STREAM_RECALC_STATUS_RUNNING);

  ASSERT_EQ(stRecalcTrackerSetTriggerDone(tracker.get(), stepId, 0), TSDB_CODE_SUCCESS);
  snapshots = CopySnapshots(tracker.get());
  ASSERT_NE(snapshots, nullptr);
  EXPECT_EQ(FindSnapshot(snapshots.get(), 1700)->progressPct, 100);
  EXPECT_EQ(FindSnapshot(snapshots.get(), 1700)->status, STREAM_RECALC_STATUS_FINISHED);
}

TEST(StreamRecalcTrackerTest, ReaderMustBeRegisteredBeforeCallbackAndTriggerDone) {
  auto tracker = MakeTracker();
  ASSERT_NE(tracker, nullptr);
  uint64_t stepId = 0;
  ASSERT_EQ(stRecalcTrackerBeginStep(tracker.get(), 10, {100, 200}, nullptr, &stepId), TSDB_CODE_SUCCESS);

  EXPECT_EQ(stRecalcTrackerAddReader(tracker.get(), stepId, 0), TSDB_CODE_INVALID_PARA);
  EXPECT_EQ(stRecalcTrackerAddRunner(tracker.get(), stepId, 0), TSDB_CODE_INVALID_PARA);
  EXPECT_EQ(stRecalcTrackerCompleteRunner(tracker.get(), stepId, 0), TSDB_CODE_INVALID_PARA);
  EXPECT_EQ(stRecalcTrackerCompleteReader(tracker.get(), stepId, 61), TSDB_CODE_INVALID_MSG);
  ASSERT_EQ(stRecalcTrackerAddReader(tracker.get(), stepId, 61), TSDB_CODE_SUCCESS);
  ASSERT_EQ(stRecalcTrackerAddReader(tracker.get(), stepId, 61), TSDB_CODE_SUCCESS);
  ASSERT_EQ(stRecalcTrackerSetTriggerDone(tracker.get(), stepId, 0), TSDB_CODE_SUCCESS);
  EXPECT_EQ(stRecalcTrackerAddReader(tracker.get(), stepId, 61), TSDB_CODE_INVALID_MSG);
  EXPECT_EQ(stRecalcTrackerAddReader(tracker.get(), stepId, 62), TSDB_CODE_INVALID_MSG);
  ASSERT_EQ(stRecalcTrackerCompleteReader(tracker.get(), stepId, 61), TSDB_CODE_SUCCESS);
  EXPECT_EQ(stRecalcTrackerAddReader(tracker.get(), stepId, 63), TSDB_CODE_NOT_FOUND);
  EXPECT_EQ(stRecalcTrackerCompleteReader(tracker.get(), stepId, 61), TSDB_CODE_SUCCESS);
}

TEST(StreamRecalcTrackerTest, RetiredStepsKeepLateCallbacksIdempotent) {
  auto tracker = MakeTracker();
  ASSERT_NE(tracker, nullptr);
  uint64_t firstStepId = 0;
  for (int32_t i = 0; i < 512; ++i) {
    uint64_t stepId = 0;
    ASSERT_EQ(stRecalcTrackerBeginStep(tracker.get(), 10, {100, 200}, nullptr, &stepId), TSDB_CODE_SUCCESS);
    if (i == 0) firstStepId = stepId;
    ASSERT_EQ(stRecalcTrackerSetTriggerDone(tracker.get(), stepId, 0), TSDB_CODE_SUCCESS);
  }

  EXPECT_EQ(stRecalcTrackerCompleteReader(tracker.get(), firstStepId, 1), TSDB_CODE_SUCCESS);
  EXPECT_EQ(stRecalcTrackerCompleteRunner(tracker.get(), firstStepId, 2), TSDB_CODE_SUCCESS);
  EXPECT_EQ(stRecalcTrackerFailStep(tracker.get(), firstStepId, TSDB_CODE_INTERNAL_ERROR), TSDB_CODE_SUCCESS);
  EXPECT_EQ(stRecalcTrackerCompleteReader(tracker.get(), 0, 1), TSDB_CODE_NOT_FOUND);
  EXPECT_EQ(stRecalcTrackerCompleteReader(tracker.get(), 513, 1), TSDB_CODE_NOT_FOUND);
}

TEST(StreamRecalcTrackerTest, RetryableFailureDoesNotFailJob) {
  auto tracker = MakeTracker();
  ASSERT_NE(tracker, nullptr);
  auto groups = MakeGroups({10});
  ASSERT_NE(groups, nullptr);
  ASSERT_EQ(stRecalcTrackerRegisterJob(tracker.get(), 18, {100, 200}, groups.get()), TSDB_CODE_SUCCESS);
  ASSERT_EQ(stRecalcTrackerMarkJobRunning(tracker.get(), 18), TSDB_CODE_SUCCESS);
  auto contributors = MakeContributors(tracker.get(), {{18, 0, {100, 200}}});
  ASSERT_NE(contributors, nullptr);

  uint64_t stepId = 0;
  ASSERT_EQ(stRecalcTrackerBeginStep(tracker.get(), 10, {100, 200}, contributors.get(), &stepId), TSDB_CODE_SUCCESS);
  ASSERT_EQ(stRecalcTrackerFailStep(tracker.get(), stepId, TSDB_CODE_NEED_RETRY), TSDB_CODE_SUCCESS);
  auto snapshots = CopySnapshots(tracker.get());
  ASSERT_NE(snapshots, nullptr);
  ASSERT_EQ(FindSnapshot(snapshots.get(), 18)->status, STREAM_RECALC_STATUS_RUNNING);

  ASSERT_EQ(stRecalcTrackerSetTriggerDone(tracker.get(), stepId, 0), TSDB_CODE_SUCCESS);
  snapshots = CopySnapshots(tracker.get());
  ASSERT_NE(snapshots, nullptr);
  EXPECT_EQ(FindSnapshot(snapshots.get(), 18)->status, STREAM_RECALC_STATUS_FINISHED);
}

TEST(StreamRecalcTrackerTest, FatalSharedStepFailsOnlyActiveContributors) {
  auto tracker = MakeTracker();
  ASSERT_NE(tracker, nullptr);
  auto groups = MakeGroups({10});
  ASSERT_NE(groups, nullptr);
  for (int64_t recalcId : {19, 20, 21}) {
    ASSERT_EQ(stRecalcTrackerRegisterJob(tracker.get(), recalcId, {100, 200}, groups.get()), TSDB_CODE_SUCCESS);
    ASSERT_EQ(stRecalcTrackerMarkJobRunning(tracker.get(), recalcId), TSDB_CODE_SUCCESS);
  }

  auto firstOnly = MakeContributors(tracker.get(), {{19, 0, {100, 200}}});
  ASSERT_NE(firstOnly, nullptr);
  uint64_t stepId = 0;
  ASSERT_EQ(stRecalcTrackerBeginStep(tracker.get(), 10, {100, 200}, firstOnly.get(), &stepId), TSDB_CODE_SUCCESS);
  ASSERT_EQ(stRecalcTrackerSetTriggerDone(tracker.get(), stepId, 0), TSDB_CODE_SUCCESS);

  auto shared = MakeContributors(tracker.get(), {{19, 0, {100, 200}}, {20, 0, {100, 200}}});
  ASSERT_NE(shared, nullptr);
  ASSERT_EQ(stRecalcTrackerBeginStep(tracker.get(), 10, {100, 200}, shared.get(), &stepId), TSDB_CODE_SUCCESS);
  ASSERT_EQ(stRecalcTrackerFailStep(tracker.get(), stepId, TSDB_CODE_INTERNAL_ERROR), TSDB_CODE_SUCCESS);
  ASSERT_EQ(stRecalcTrackerFailStep(tracker.get(), stepId, TSDB_CODE_INTERNAL_ERROR), TSDB_CODE_SUCCESS);

  auto snapshots = CopySnapshots(tracker.get());
  ASSERT_NE(snapshots, nullptr);
  EXPECT_EQ(FindSnapshot(snapshots.get(), 19)->status, STREAM_RECALC_STATUS_FINISHED);
  EXPECT_EQ(FindSnapshot(snapshots.get(), 20)->status, STREAM_RECALC_STATUS_FAILED);
  EXPECT_EQ(FindSnapshot(snapshots.get(), 21)->status, STREAM_RECALC_STATUS_RUNNING);
}

TEST(StreamRecalcTrackerTest, TerminalRetentionEvictsOldestAndKeepsActive) {
  auto tracker = MakeTracker();
  ASSERT_NE(tracker, nullptr);
  auto groups = MakeGroups({10});
  ASSERT_NE(groups, nullptr);
  ASSERT_EQ(stRecalcTrackerRegisterJob(tracker.get(), 999, {100, 200}, groups.get()), TSDB_CODE_SUCCESS);
  ASSERT_EQ(stRecalcTrackerRegisterJob(tracker.get(), 1000, {100, 200}, groups.get()), TSDB_CODE_SUCCESS);
  auto failedContributor = MakeContributors(tracker.get(), {{1000, 0, {100, 200}}});
  ASSERT_NE(failedContributor, nullptr);
  uint64_t failedStepId = 0;
  ASSERT_EQ(stRecalcTrackerBeginStep(tracker.get(), 10, {100, 200}, failedContributor.get(), &failedStepId),
            TSDB_CODE_SUCCESS);
  ASSERT_EQ(stRecalcTrackerFailStep(tracker.get(), failedStepId, TSDB_CODE_INTERNAL_ERROR), TSDB_CODE_SUCCESS);
  EXPECT_EQ(ActiveJobCount(tracker.get()), 1);

  for (int64_t recalcId = 1001; recalcId <= 1100; ++recalcId) {
    ASSERT_EQ(stRecalcTrackerRegisterJob(tracker.get(), recalcId, {100, 200}, nullptr), TSDB_CODE_SUCCESS);
  }
  EXPECT_EQ(ActiveJobCount(tracker.get()), 1);

  auto snapshots = CopySnapshots(tracker.get());
  ASSERT_NE(snapshots, nullptr);
  EXPECT_EQ(taosArrayGetSize(snapshots.get()), 101);
  EXPECT_NE(FindSnapshot(snapshots.get(), 999), nullptr);
  EXPECT_EQ(FindSnapshot(snapshots.get(), 1000), nullptr);
  EXPECT_NE(FindSnapshot(snapshots.get(), 1001), nullptr);
  EXPECT_NE(FindSnapshot(snapshots.get(), 1100), nullptr);

  ASSERT_EQ(stRecalcTrackerRegisterJob(tracker.get(), 1000, {100, 200}, groups.get()), TSDB_CODE_SUCCESS);
  EXPECT_EQ(ActiveJobCount(tracker.get()), 2);
  snapshots = CopySnapshots(tracker.get());
  ASSERT_NE(snapshots, nullptr);
  ASSERT_EQ(taosArrayGetSize(snapshots.get()), 102);
  const auto *replayed = FindSnapshot(snapshots.get(), 1000);
  ASSERT_NE(replayed, nullptr);
  EXPECT_EQ(replayed->status, STREAM_RECALC_STATUS_PENDING);
}

TEST(StreamRecalcTrackerTest, EvictedIdReplayIsIsolatedFromOldActiveSteps) {
  auto tracker = MakeTracker();
  ASSERT_NE(tracker, nullptr);
  auto groups = MakeGroups({10});
  ASSERT_NE(groups, nullptr);
  ASSERT_EQ(stRecalcTrackerRegisterJob(tracker.get(), 1200, {100, 200}, groups.get()), TSDB_CODE_SUCCESS);
  auto oldContributor = MakeContributors(tracker.get(), {{1200, 0, {100, 200}}});
  ASSERT_NE(oldContributor, nullptr);

  uint64_t staleCommitStep = 0;
  uint64_t staleFatalStep = 0;
  uint64_t terminalStep = 0;
  ASSERT_EQ(stRecalcTrackerBeginStep(tracker.get(), 10, {100, 200}, oldContributor.get(), &staleCommitStep),
            TSDB_CODE_SUCCESS);
  ASSERT_EQ(stRecalcTrackerBeginStep(tracker.get(), 10, {100, 200}, oldContributor.get(), &staleFatalStep),
            TSDB_CODE_SUCCESS);
  ASSERT_EQ(stRecalcTrackerBeginStep(tracker.get(), 10, {100, 200}, oldContributor.get(), &terminalStep),
            TSDB_CODE_SUCCESS);
  ASSERT_EQ(stRecalcTrackerFailStep(tracker.get(), terminalStep, TSDB_CODE_INTERNAL_ERROR), TSDB_CODE_SUCCESS);

  for (int64_t recalcId = 1201; recalcId <= 1300; ++recalcId) {
    ASSERT_EQ(stRecalcTrackerRegisterJob(tracker.get(), recalcId, {100, 200}, nullptr), TSDB_CODE_SUCCESS);
  }
  ASSERT_EQ(stRecalcTrackerRegisterJob(tracker.get(), 1200, {100, 200}, groups.get()), TSDB_CODE_SUCCESS);

  ASSERT_EQ(stRecalcTrackerSetTriggerDone(tracker.get(), staleCommitStep, 0), TSDB_CODE_SUCCESS);
  ASSERT_EQ(stRecalcTrackerFailStep(tracker.get(), staleFatalStep, TSDB_CODE_INTERNAL_ERROR), TSDB_CODE_SUCCESS);
  auto snapshots = CopySnapshots(tracker.get());
  ASSERT_NE(snapshots, nullptr);
  const auto *replayed = FindSnapshot(snapshots.get(), 1200);
  ASSERT_NE(replayed, nullptr);
  EXPECT_EQ(replayed->status, STREAM_RECALC_STATUS_PENDING);
  EXPECT_EQ(replayed->progressPct, 0);

  auto newContributor = MakeContributors(tracker.get(), {{1200, 0, {100, 200}}});
  ASSERT_NE(newContributor, nullptr);
  uint64_t newStep = 0;
  ASSERT_EQ(stRecalcTrackerBeginStep(tracker.get(), 10, {100, 200}, newContributor.get(), &newStep), TSDB_CODE_SUCCESS);
  ASSERT_EQ(stRecalcTrackerSetTriggerDone(tracker.get(), newStep, 0), TSDB_CODE_SUCCESS);
  snapshots = CopySnapshots(tracker.get());
  ASSERT_NE(snapshots, nullptr);
  replayed = FindSnapshot(snapshots.get(), 1200);
  ASSERT_NE(replayed, nullptr);
  EXPECT_EQ(replayed->status, STREAM_RECALC_STATUS_FINISHED);
  EXPECT_EQ(replayed->progressPct, 100);

  SArray *terminals = nullptr;
  ASSERT_EQ(stRecalcTrackerTakeTerminalEvents(tracker.get(), &terminals), TSDB_CODE_SUCCESS);
  ArrayPtr ownedTerminals{terminals};
  bool     foundCurrentGeneration = false;
  for (size_t i = 0; i < taosArrayGetSize(ownedTerminals.get()); ++i) {
    const auto *terminal = static_cast<const SStreamRecalcDebugSnapshot *>(taosArrayGet(ownedTerminals.get(), i));
    if (terminal->snapshot.recalcId == 1200) foundCurrentGeneration = true;
  }
  EXPECT_TRUE(foundCurrentGeneration);
}

TEST(StreamRecalcTrackerTest, EvictedIdRejectsOldQueuedContributor) {
  auto tracker = MakeTracker();
  ASSERT_NE(tracker, nullptr);
  auto groups = MakeGroups({10});
  ASSERT_NE(groups, nullptr);
  ASSERT_EQ(stRecalcTrackerRegisterJob(tracker.get(), 1400, {100, 200}, groups.get()), TSDB_CODE_SUCCESS);
  auto oldQueued = MakeContributors(tracker.get(), {{1400, 0, {100, 200}}});
  auto terminalContributor = MakeContributors(tracker.get(), {{1400, 0, {100, 200}}});
  ASSERT_NE(oldQueued, nullptr);
  ASSERT_NE(terminalContributor, nullptr);

  uint64_t terminalStep = 0;
  ASSERT_EQ(stRecalcTrackerBeginStep(tracker.get(), 10, {100, 200}, terminalContributor.get(), &terminalStep),
            TSDB_CODE_SUCCESS);
  ASSERT_EQ(stRecalcTrackerFailStep(tracker.get(), terminalStep, TSDB_CODE_INTERNAL_ERROR), TSDB_CODE_SUCCESS);
  for (int64_t recalcId = 1401; recalcId <= 1500; ++recalcId) {
    ASSERT_EQ(stRecalcTrackerRegisterJob(tracker.get(), recalcId, {100, 200}, nullptr), TSDB_CODE_SUCCESS);
  }
  ASSERT_EQ(stRecalcTrackerRegisterJob(tracker.get(), 1400, {100, 200}, groups.get()), TSDB_CODE_SUCCESS);

  uint64_t staleStep = 0;
  EXPECT_EQ(stRecalcTrackerBeginStep(tracker.get(), 10, {100, 200}, oldQueued.get(), &staleStep),
            TSDB_CODE_INVALID_MSG);
  auto snapshots = CopySnapshots(tracker.get());
  ASSERT_NE(snapshots, nullptr);
  const auto *replayed = FindSnapshot(snapshots.get(), 1400);
  ASSERT_NE(replayed, nullptr);
  EXPECT_EQ(replayed->status, STREAM_RECALC_STATUS_PENDING);
  EXPECT_EQ(replayed->progressPct, 0);

  auto current = MakeContributors(tracker.get(), {{1400, 0, {100, 200}}});
  ASSERT_NE(current, nullptr);
  SArray *currentRaw = current.release();
  EXPECT_EQ(stRecalcContributorsMerge(&currentRaw, oldQueued.get()), TSDB_CODE_INVALID_MSG);
  current.reset(currentRaw);
  uint64_t currentStep = 0;
  ASSERT_EQ(stRecalcTrackerBeginStep(tracker.get(), 10, {100, 200}, current.get(), &currentStep), TSDB_CODE_SUCCESS);
  ASSERT_EQ(stRecalcTrackerSetTriggerDone(tracker.get(), currentStep, 0), TSDB_CODE_SUCCESS);
  snapshots = CopySnapshots(tracker.get());
  ASSERT_NE(snapshots, nullptr);
  replayed = FindSnapshot(snapshots.get(), 1400);
  ASSERT_NE(replayed, nullptr);
  EXPECT_EQ(replayed->status, STREAM_RECALC_STATUS_FINISHED);
  EXPECT_EQ(replayed->progressPct, 100);
}

TEST(StreamRecalcTrackerTest, FailPendingJobBeforeStepIsRetainedAndIdempotent) {
  auto tracker = MakeTracker();
  ASSERT_NE(tracker, nullptr);
  auto groups = MakeGroups({10});
  ASSERT_NE(groups, nullptr);
  ASSERT_EQ(stRecalcTrackerRegisterJob(tracker.get(), 1500, {100, 200}, groups.get()), TSDB_CODE_SUCCESS);
  EXPECT_EQ(ActiveJobCount(tracker.get()), 1);

  ASSERT_EQ(stRecalcTrackerFailJob(tracker.get(), 1500, TSDB_CODE_OUT_OF_MEMORY), TSDB_CODE_SUCCESS);
  EXPECT_EQ(ActiveJobCount(tracker.get()), 0);
  ASSERT_EQ(stRecalcTrackerFailJob(tracker.get(), 1500, TSDB_CODE_OUT_OF_MEMORY), TSDB_CODE_SUCCESS);
  EXPECT_EQ(ActiveJobCount(tracker.get()), 0);
  auto snapshots = CopySnapshots(tracker.get());
  ASSERT_NE(snapshots, nullptr);
  ASSERT_EQ(taosArrayGetSize(snapshots.get()), 1);
  const auto *snapshot = static_cast<const SStreamRecalcSnapshot *>(taosArrayGet(snapshots.get(), 0));
  EXPECT_EQ(snapshot->recalcId, 1500);
  EXPECT_EQ(snapshot->status, STREAM_RECALC_STATUS_FAILED);
  EXPECT_EQ(snapshot->progressPct, 0);
}

TEST(StreamRecalcTrackerTest, FailJobRejectsUnknownSuccessAndNonPendingStates) {
  auto tracker = MakeTracker();
  ASSERT_NE(tracker, nullptr);
  auto groups = MakeGroups({10});
  ASSERT_NE(groups, nullptr);

  EXPECT_EQ(stRecalcTrackerFailJob(tracker.get(), 1600, TSDB_CODE_OUT_OF_MEMORY), TSDB_CODE_NOT_FOUND);
  ASSERT_EQ(stRecalcTrackerRegisterJob(tracker.get(), 1600, {100, 200}, groups.get()), TSDB_CODE_SUCCESS);
  EXPECT_EQ(stRecalcTrackerFailJob(tracker.get(), 1600, TSDB_CODE_SUCCESS), TSDB_CODE_INVALID_PARA);
  ASSERT_EQ(stRecalcTrackerMarkJobRunning(tracker.get(), 1600), TSDB_CODE_SUCCESS);
  EXPECT_EQ(stRecalcTrackerFailJob(tracker.get(), 1600, TSDB_CODE_OUT_OF_MEMORY), TSDB_CODE_INVALID_MSG);

  ASSERT_EQ(stRecalcTrackerRegisterJob(tracker.get(), 1601, {100, 100}, groups.get()), TSDB_CODE_SUCCESS);
  EXPECT_EQ(stRecalcTrackerFailJob(tracker.get(), 1601, TSDB_CODE_OUT_OF_MEMORY), TSDB_CODE_INVALID_MSG);
}

TEST(StreamRecalcTrackerTest, UnfinishedProgressIsCappedAtNinetyNine) {
  auto tracker = MakeTracker();
  ASSERT_NE(tracker, nullptr);
  auto groups = MakeGroups({10});
  ASSERT_NE(groups, nullptr);
  ASSERT_EQ(stRecalcTrackerRegisterJob(tracker.get(), 22, {TSKEY_MIN, TSKEY_MAX}, groups.get()), TSDB_CODE_SUCCESS);
  ASSERT_EQ(stRecalcTrackerMarkJobRunning(tracker.get(), 22), TSDB_CODE_SUCCESS);
  auto contributors = MakeContributors(tracker.get(), {{22, 0, {TSKEY_MIN, TSKEY_MAX}}});
  ASSERT_NE(contributors, nullptr);

  uint64_t stepId = 0;
  ASSERT_EQ(stRecalcTrackerBeginStep(tracker.get(), 10, {TSKEY_MIN, TSKEY_MAX - 1}, contributors.get(), &stepId),
            TSDB_CODE_SUCCESS);
  ASSERT_EQ(stRecalcTrackerSetTriggerDone(tracker.get(), stepId, 0), TSDB_CODE_SUCCESS);
  auto snapshots = CopySnapshots(tracker.get());
  ASSERT_NE(snapshots, nullptr);
  const auto *snapshot = FindSnapshot(snapshots.get(), 22);
  ASSERT_NE(snapshot, nullptr);
  EXPECT_EQ(snapshot->progressPct, 99);
  EXPECT_EQ(snapshot->status, STREAM_RECALC_STATUS_RUNNING);
}

TEST(StreamRecalcTrackerTest, WideRangeMathDoesNotOverflow) {
  auto tracker = MakeTracker();
  ASSERT_NE(tracker, nullptr);
  auto groups = MakeGroups({10, 20, 30});
  ASSERT_NE(groups, nullptr);
  ASSERT_EQ(stRecalcTrackerRegisterJob(tracker.get(), 23, {TSKEY_MIN, TSKEY_MAX}, groups.get()), TSDB_CODE_SUCCESS);
  ASSERT_EQ(stRecalcTrackerMarkJobRunning(tracker.get(), 23), TSDB_CODE_SUCCESS);
  auto contributors = MakeContributors(tracker.get(), {{23, 0, {TSKEY_MIN, TSKEY_MAX}}});
  ASSERT_NE(contributors, nullptr);

  uint64_t stepId = 0;
  ASSERT_EQ(stRecalcTrackerBeginStep(tracker.get(), 10, {TSKEY_MIN, TSKEY_MAX}, contributors.get(), &stepId),
            TSDB_CODE_SUCCESS);
  ASSERT_EQ(stRecalcTrackerSetTriggerDone(tracker.get(), stepId, 0), TSDB_CODE_SUCCESS);
  auto snapshots = CopySnapshots(tracker.get());
  ASSERT_NE(snapshots, nullptr);
  ASSERT_EQ(FindSnapshot(snapshots.get(), 23)->progressTenths, 333);

  ASSERT_EQ(stRecalcTrackerBeginStep(tracker.get(), 20, {TSKEY_MIN, TSKEY_MAX}, contributors.get(), &stepId),
            TSDB_CODE_SUCCESS);
  ASSERT_EQ(stRecalcTrackerSetTriggerDone(tracker.get(), stepId, 0), TSDB_CODE_SUCCESS);
  snapshots = CopySnapshots(tracker.get());
  ASSERT_NE(snapshots, nullptr);
  EXPECT_EQ(FindSnapshot(snapshots.get(), 23)->progressTenths, 667);
  EXPECT_EQ(FindSnapshot(snapshots.get(), 23)->status, STREAM_RECALC_STATUS_RUNNING);

  ASSERT_EQ(stRecalcTrackerBeginStep(tracker.get(), 30, {TSKEY_MIN, TSKEY_MAX}, contributors.get(), &stepId),
            TSDB_CODE_SUCCESS);
  ASSERT_EQ(stRecalcTrackerSetTriggerDone(tracker.get(), stepId, 0), TSDB_CODE_SUCCESS);
  snapshots = CopySnapshots(tracker.get());
  ASSERT_NE(snapshots, nullptr);
  EXPECT_EQ(FindSnapshot(snapshots.get(), 23)->progressPct, 100);
  EXPECT_EQ(FindSnapshot(snapshots.get(), 23)->status, STREAM_RECALC_STATUS_FINISHED);
}

TEST(StreamRecalcTrackerTest, DisabledHistoryIsInvalid) {
  auto tracker = MakeTracker();
  ASSERT_NE(tracker, nullptr);
  ASSERT_EQ(stRecalcTrackerInitHistory(tracker.get(), false, {100, 200}, false), TSDB_CODE_SUCCESS);
  ASSERT_EQ(stRecalcTrackerInitHistory(tracker.get(), false, {100, 200}, false), TSDB_CODE_SUCCESS);
  bool    historyValid = true;
  int32_t historyPct = 77;
  auto    snapshots = CopySnapshots(tracker.get(), &historyValid, &historyPct);
  ASSERT_NE(snapshots, nullptr);
  EXPECT_FALSE(historyValid);
  EXPECT_EQ(historyPct, 0);
}

TEST(StreamRecalcTrackerTest, FillHistoryDisabledIsInvalid) {
  auto tracker = MakeTracker();
  ASSERT_NE(tracker, nullptr);
  ASSERT_EQ(stRecalcTrackerInitHistory(tracker.get(), false, {100, 200}, false), TSDB_CODE_SUCCESS);

  bool    historyValid = true;
  int32_t historyPct = -1;
  auto    snapshots = CopySnapshots(tracker.get(), &historyValid, &historyPct);
  ASSERT_NE(snapshots, nullptr);
  EXPECT_FALSE(historyValid);
  EXPECT_EQ(historyPct, 0);
}

TEST(StreamRecalcTrackerTest, FillHistoryStartsAtZero) {
  auto tracker = MakeTracker();
  ASSERT_NE(tracker, nullptr);
  ASSERT_EQ(stRecalcTrackerInitHistory(tracker.get(), true, {100, 200}, false), TSDB_CODE_SUCCESS);

  bool    historyValid = false;
  int32_t historyPct = -1;
  auto    snapshots = CopySnapshots(tracker.get(), &historyValid, &historyPct);
  ASSERT_NE(snapshots, nullptr);
  EXPECT_TRUE(historyValid);
  EXPECT_EQ(historyPct, 0);
}

TEST(StreamRecalcTrackerTest, FirstTsConfirmedPrefixCountsAsComplete) {
  auto tracker = MakeTracker();
  ASSERT_NE(tracker, nullptr);
  ASSERT_EQ(stRecalcTrackerInitHistory(tracker.get(), true, {100, 200}, false), TSDB_CODE_SUCCESS);
  ASSERT_EQ(stRecalcTrackerConfirmHistoryPrefix(tracker.get(), 140), TSDB_CODE_SUCCESS);

  bool    historyValid = false;
  int32_t historyPct = -1;
  auto    snapshots = CopySnapshots(tracker.get(), &historyValid, &historyPct);
  ASSERT_NE(snapshots, nullptr);
  EXPECT_TRUE(historyValid);
  EXPECT_EQ(historyPct, 40);
}

TEST(StreamRecalcTrackerTest, AllReadersNoDataFinishesAtOneHundred) {
  auto tracker = MakeTracker();
  ASSERT_NE(tracker, nullptr);
  ASSERT_EQ(stRecalcTrackerInitHistory(tracker.get(), true, {100, 200}, false), TSDB_CODE_SUCCESS);
  ASSERT_EQ(stRecalcTrackerConfirmHistoryPrefix(tracker.get(), 200), TSDB_CODE_SUCCESS);
  ASSERT_EQ(stRecalcTrackerCommitHistoryThrough(tracker.get(), 200, true), TSDB_CODE_SUCCESS);

  bool    historyValid = false;
  int32_t historyPct = -1;
  auto    snapshots = CopySnapshots(tracker.get(), &historyValid, &historyPct);
  ASSERT_NE(snapshots, nullptr);
  EXPECT_TRUE(historyValid);
  EXPECT_EQ(historyPct, 100);
}

TEST(StreamRecalcTrackerTest, OnePendingGroupKeepsGlobalFrontier) {
  auto tracker = MakeTracker();
  ASSERT_NE(tracker, nullptr);
  ASSERT_EQ(stRecalcTrackerInitHistory(tracker.get(), true, {100, 200}, false), TSDB_CODE_SUCCESS);
  ASSERT_EQ(stRecalcTrackerCommitHistoryThrough(tracker.get(), 150, false), TSDB_CODE_SUCCESS);

  bool    historyValid = false;
  int32_t historyPct = -1;
  auto    snapshots = CopySnapshots(tracker.get(), &historyValid, &historyPct);
  ASSERT_NE(snapshots, nullptr);
  EXPECT_EQ(historyPct, 50);

  snapshots = CopySnapshots(tracker.get(), &historyValid, &historyPct);
  ASSERT_NE(snapshots, nullptr);
  EXPECT_EQ(historyPct, 50);
}

TEST(StreamRecalcTrackerTest, PendingRunnerKeepsStepUncommitted) {
  auto tracker = MakeTracker();
  ASSERT_NE(tracker, nullptr);
  ASSERT_EQ(stRecalcTrackerInitHistory(tracker.get(), true, {100, 200}, false), TSDB_CODE_SUCCESS);
  ASSERT_EQ(stRecalcTrackerCommitHistoryThrough(tracker.get(), 180, false), TSDB_CODE_SUCCESS);

  bool    historyValid = false;
  int32_t historyPct = -1;
  auto    snapshots = CopySnapshots(tracker.get(), &historyValid, &historyPct);
  ASSERT_NE(snapshots, nullptr);
  EXPECT_TRUE(historyValid);
  EXPECT_EQ(historyPct, 80);
}

TEST(StreamRecalcTrackerTest, ForcedTailWindowsKeepProgressAtNinetyNine) {
  auto tracker = MakeTracker();
  ASSERT_NE(tracker, nullptr);
  ASSERT_EQ(stRecalcTrackerInitHistory(tracker.get(), true, {100, 200}, false), TSDB_CODE_SUCCESS);
  ASSERT_EQ(stRecalcTrackerCommitHistoryThrough(tracker.get(), 200, false), TSDB_CODE_SUCCESS);

  bool    historyValid = false;
  int32_t historyPct = -1;
  auto    snapshots = CopySnapshots(tracker.get(), &historyValid, &historyPct);
  ASSERT_NE(snapshots, nullptr);
  EXPECT_TRUE(historyValid);
  EXPECT_EQ(historyPct, 99);
}

TEST(StreamRecalcTrackerTest, UnfinishedRedeployRestartsAtZero) {
  auto first = MakeTracker();
  ASSERT_NE(first, nullptr);
  ASSERT_EQ(stRecalcTrackerInitHistory(first.get(), true, {100, 200}, false), TSDB_CODE_SUCCESS);
  ASSERT_EQ(stRecalcTrackerCommitHistoryThrough(first.get(), 175, false), TSDB_CODE_SUCCESS);

  auto redeployed = MakeTracker();
  ASSERT_NE(redeployed, nullptr);
  ASSERT_EQ(stRecalcTrackerInitHistory(redeployed.get(), true, {100, 200}, false), TSDB_CODE_SUCCESS);
  bool    historyValid = false;
  int32_t historyPct = -1;
  auto    snapshots = CopySnapshots(redeployed.get(), &historyValid, &historyPct);
  ASSERT_NE(snapshots, nullptr);
  EXPECT_TRUE(historyValid);
  EXPECT_EQ(historyPct, 0);
}

TEST(StreamRecalcTrackerTest, CheckpointHistoryFinishedRestoresOneHundred) {
  auto tracker = MakeTracker();
  ASSERT_NE(tracker, nullptr);
  ASSERT_EQ(stRecalcTrackerInitHistory(tracker.get(), true, {100, 200}, true), TSDB_CODE_SUCCESS);

  bool    historyValid = false;
  int32_t historyPct = -1;
  auto    snapshots = CopySnapshots(tracker.get(), &historyValid, &historyPct);
  ASSERT_NE(snapshots, nullptr);
  EXPECT_TRUE(historyValid);
  EXPECT_EQ(historyPct, 100);
}

TEST(StreamRecalcTrackerTest, HistoryConfirmedPrefixAdvancesSafeFrontier) {
  auto tracker = MakeTracker();
  ASSERT_NE(tracker, nullptr);
  ASSERT_EQ(stRecalcTrackerInitHistory(tracker.get(), true, {100, 200}, false), TSDB_CODE_SUCCESS);
  ASSERT_EQ(stRecalcTrackerConfirmHistoryPrefix(tracker.get(), 125), TSDB_CODE_SUCCESS);
  bool    historyValid = false;
  int32_t historyPct = 0;
  auto    snapshots = CopySnapshots(tracker.get(), &historyValid, &historyPct);
  ASSERT_NE(snapshots, nullptr);
  EXPECT_TRUE(historyValid);
  EXPECT_EQ(historyPct, 25);

  ASSERT_EQ(stRecalcTrackerConfirmHistoryPrefix(tracker.get(), 110), TSDB_CODE_SUCCESS);
  snapshots = CopySnapshots(tracker.get(), &historyValid, &historyPct);
  ASSERT_NE(snapshots, nullptr);
  EXPECT_EQ(historyPct, 25);
}

TEST(StreamRecalcTrackerTest, ReinitializingSameHistoryPreservesProgress) {
  auto tracker = MakeTracker();
  ASSERT_NE(tracker, nullptr);
  ASSERT_EQ(stRecalcTrackerInitHistory(tracker.get(), true, {100, 200}, false), TSDB_CODE_SUCCESS);
  ASSERT_EQ(stRecalcTrackerCommitHistoryThrough(tracker.get(), 150, false), TSDB_CODE_SUCCESS);
  ASSERT_EQ(stRecalcTrackerInitHistory(tracker.get(), true, {100, 200}, false), TSDB_CODE_SUCCESS);

  bool    historyValid = false;
  int32_t historyPct = 0;
  auto    snapshots = CopySnapshots(tracker.get(), &historyValid, &historyPct);
  ASSERT_NE(snapshots, nullptr);
  EXPECT_TRUE(historyValid);
  EXPECT_EQ(historyPct, 50);

  EXPECT_EQ(stRecalcTrackerInitHistory(tracker.get(), true, {100, 201}, false), TSDB_CODE_INVALID_MSG);
  EXPECT_EQ(stRecalcTrackerInitHistory(tracker.get(), true, {100, 200}, true), TSDB_CODE_INVALID_MSG);
  EXPECT_EQ(stRecalcTrackerInitHistory(tracker.get(), false, {100, 200}, false), TSDB_CODE_INVALID_MSG);
}

TEST(StreamRecalcTrackerTest, HistoryTerminalBarrierCapsAtNinetyNine) {
  auto tracker = MakeTracker();
  ASSERT_NE(tracker, nullptr);
  ASSERT_EQ(stRecalcTrackerInitHistory(tracker.get(), true, {100, 200}, false), TSDB_CODE_SUCCESS);
  ASSERT_EQ(stRecalcTrackerCommitHistoryThrough(tracker.get(), 200, false), TSDB_CODE_SUCCESS);
  bool    historyValid = false;
  int32_t historyPct = 0;
  auto    snapshots = CopySnapshots(tracker.get(), &historyValid, &historyPct);
  ASSERT_NE(snapshots, nullptr);
  EXPECT_TRUE(historyValid);
  EXPECT_EQ(historyPct, 99);

  ASSERT_EQ(stRecalcTrackerCommitHistoryThrough(tracker.get(), 150, true), TSDB_CODE_SUCCESS);
  snapshots = CopySnapshots(tracker.get(), &historyValid, &historyPct);
  ASSERT_NE(snapshots, nullptr);
  EXPECT_EQ(historyPct, 100);
}

TEST(StreamRecalcTrackerTest, ConfirmedHistoryEndStillNeedsTerminalBarrier) {
  auto tracker = MakeTracker();
  ASSERT_NE(tracker, nullptr);
  ASSERT_EQ(stRecalcTrackerInitHistory(tracker.get(), true, {100, 200}, false), TSDB_CODE_SUCCESS);
  ASSERT_EQ(stRecalcTrackerConfirmHistoryPrefix(tracker.get(), 200), TSDB_CODE_SUCCESS);

  bool    historyValid = false;
  int32_t historyPct = 0;
  auto    snapshots = CopySnapshots(tracker.get(), &historyValid, &historyPct);
  ASSERT_NE(snapshots, nullptr);
  EXPECT_TRUE(historyValid);
  EXPECT_EQ(historyPct, 99);

  ASSERT_EQ(stRecalcTrackerCommitHistoryThrough(tracker.get(), 200, true), TSDB_CODE_SUCCESS);
  snapshots = CopySnapshots(tracker.get(), &historyValid, &historyPct);
  ASSERT_NE(snapshots, nullptr);
  EXPECT_EQ(historyPct, 100);
}

TEST(StreamRecalcTrackerTest, UnboundedHistoryStartsProgressAtFirstTimestamp) {
  auto tracker = MakeTracker();
  ASSERT_NE(tracker, nullptr);
  ASSERT_EQ(stRecalcTrackerInitHistory(tracker.get(), true, {TSKEY_MIN, 200}, false), TSDB_CODE_SUCCESS);
  ASSERT_EQ(stRecalcTrackerConfirmHistoryPrefix(tracker.get(), 100), TSDB_CODE_SUCCESS);

  bool historyValid = false;
  int32_t historyPct = -1;
  ASSERT_NE(CopySnapshots(tracker.get(), &historyValid, &historyPct), nullptr);
  EXPECT_TRUE(historyValid);
  EXPECT_EQ(historyPct, 0);

  ASSERT_EQ(stRecalcTrackerCommitHistoryThrough(tracker.get(), 125, false), TSDB_CODE_SUCCESS);
  ASSERT_NE(CopySnapshots(tracker.get(), &historyValid, &historyPct), nullptr);
  EXPECT_EQ(historyPct, 25);

  ASSERT_EQ(stRecalcTrackerInitHistory(tracker.get(), true, {TSKEY_MIN, 200}, false), TSDB_CODE_SUCCESS);
  ASSERT_EQ(stRecalcTrackerConfirmHistoryPrefix(tracker.get(), 150), TSDB_CODE_SUCCESS);
  ASSERT_NE(CopySnapshots(tracker.get(), &historyValid, &historyPct), nullptr);
  EXPECT_EQ(historyPct, 50);

  ASSERT_EQ(stRecalcTrackerCommitHistoryThrough(tracker.get(), 200, false), TSDB_CODE_SUCCESS);
  ASSERT_NE(CopySnapshots(tracker.get(), &historyValid, &historyPct), nullptr);
  EXPECT_EQ(historyPct, 99);

  ASSERT_EQ(stRecalcTrackerCommitHistoryThrough(tracker.get(), 200, true), TSDB_CODE_SUCCESS);
  ASSERT_NE(CopySnapshots(tracker.get(), &historyValid, &historyPct), nullptr);
  EXPECT_EQ(historyPct, 100);
}

TEST(StreamRecalcTrackerTest, EmptyUnboundedHistoryWaitsForTerminalBarrier) {
  auto tracker = MakeTracker();
  ASSERT_NE(tracker, nullptr);
  ASSERT_EQ(stRecalcTrackerInitHistory(tracker.get(), true, {TSKEY_MIN, 200}, false), TSDB_CODE_SUCCESS);
  ASSERT_EQ(stRecalcTrackerConfirmHistoryPrefix(tracker.get(), 200), TSDB_CODE_SUCCESS);

  bool historyValid = false;
  int32_t historyPct = -1;
  ASSERT_NE(CopySnapshots(tracker.get(), &historyValid, &historyPct), nullptr);
  EXPECT_TRUE(historyValid);
  EXPECT_EQ(historyPct, 0);

  ASSERT_EQ(stRecalcTrackerCommitHistoryThrough(tracker.get(), 200, true), TSDB_CODE_SUCCESS);
  ASSERT_NE(CopySnapshots(tracker.get(), &historyValid, &historyPct), nullptr);
  EXPECT_EQ(historyPct, 100);
}

TEST(StreamRecalcTrackerTest, PartialHistoryFrontierCannotFinish) {
  auto tracker = MakeTracker();
  ASSERT_NE(tracker, nullptr);
  ASSERT_EQ(stRecalcTrackerInitHistory(tracker.get(), true, {100, 200}, false), TSDB_CODE_SUCCESS);
  ASSERT_EQ(stRecalcTrackerCommitHistoryThrough(tracker.get(), 150, true), TSDB_CODE_SUCCESS);
  bool    historyValid = false;
  int32_t historyPct = 0;
  auto    snapshots = CopySnapshots(tracker.get(), &historyValid, &historyPct);
  ASSERT_NE(snapshots, nullptr);
  EXPECT_TRUE(historyValid);
  EXPECT_EQ(historyPct, 50);
}

TEST(StreamRecalcTrackerTest, EmptyAndCheckpointedHistoryAreComplete) {
  auto emptyTracker = MakeTracker();
  ASSERT_NE(emptyTracker, nullptr);
  ASSERT_EQ(stRecalcTrackerInitHistory(emptyTracker.get(), true, {200, 200}, false), TSDB_CODE_SUCCESS);
  bool    historyValid = false;
  int32_t historyPct = 0;
  auto    snapshots = CopySnapshots(emptyTracker.get(), &historyValid, &historyPct);
  ASSERT_NE(snapshots, nullptr);
  EXPECT_TRUE(historyValid);
  EXPECT_EQ(historyPct, 100);

  auto checkpointedTracker = MakeTracker();
  ASSERT_NE(checkpointedTracker, nullptr);
  ASSERT_EQ(stRecalcTrackerInitHistory(checkpointedTracker.get(), true, {100, 200}, true), TSDB_CODE_SUCCESS);
  snapshots = CopySnapshots(checkpointedTracker.get(), &historyValid, &historyPct);
  ASSERT_NE(snapshots, nullptr);
  EXPECT_TRUE(historyValid);
  EXPECT_EQ(historyPct, 100);
}

TEST(StreamRecalcTrackerTest, DebugJobsContainOnlyActiveWithFixedGroupCount) {
  auto tracker = MakeTracker();
  ASSERT_NE(tracker, nullptr);
  auto groups = MakeGroups({10, 20});
  ASSERT_NE(groups, nullptr);
  ASSERT_EQ(stRecalcTrackerRegisterJob(tracker.get(), 901, {100, 200}, groups.get()), TSDB_CODE_SUCCESS);
  ASSERT_EQ(stRecalcTrackerMarkJobRunning(tracker.get(), 901), TSDB_CODE_SUCCESS);
  ASSERT_EQ(stRecalcTrackerRegisterJob(tracker.get(), 902, {100, 100}, nullptr), TSDB_CODE_SUCCESS);

  SArray *jobs = nullptr;
  ASSERT_EQ(stRecalcTrackerCopyDebugJobs(tracker.get(), &jobs), TSDB_CODE_SUCCESS);
  ArrayPtr ownedJobs{jobs};
  ASSERT_NE(ownedJobs, nullptr);
  ASSERT_EQ(taosArrayGetSize(ownedJobs.get()), 1);
  const auto *job = static_cast<const SStreamRecalcDebugSnapshot *>(taosArrayGet(ownedJobs.get(), 0));
  EXPECT_EQ(job->snapshot.recalcId, 901);
  EXPECT_EQ(job->snapshot.status, STREAM_RECALC_STATUS_RUNNING);
  EXPECT_EQ(job->fixedGroupCount, 2);
  EXPECT_EQ(job->terminalAtMs, 0);
  EXPECT_EQ(job->snapshot.finishTimeMs, 0);
}

TEST(StreamRecalcTrackerTest, TerminalEventsAreTakenExactlyOnce) {
  auto tracker = MakeTracker();
  ASSERT_NE(tracker, nullptr);
  ASSERT_EQ(stRecalcTrackerRegisterJob(tracker.get(), 903, {100, 100}, nullptr), TSDB_CODE_SUCCESS);

  SArray *terminals = nullptr;
  ASSERT_EQ(stRecalcTrackerTakeTerminalEvents(tracker.get(), &terminals), TSDB_CODE_SUCCESS);
  ArrayPtr firstTake{terminals};
  ASSERT_NE(firstTake, nullptr);
  ASSERT_EQ(taosArrayGetSize(firstTake.get()), 1);
  const auto *terminal = static_cast<const SStreamRecalcDebugSnapshot *>(taosArrayGet(firstTake.get(), 0));
  EXPECT_EQ(terminal->snapshot.recalcId, 903);
  EXPECT_EQ(terminal->snapshot.status, STREAM_RECALC_STATUS_FINISHED);
  EXPECT_EQ(terminal->snapshot.progressPct, 100);
  EXPECT_GT(terminal->terminalAtMs, 0);
  EXPECT_EQ(terminal->snapshot.finishTimeMs, terminal->terminalAtMs);

  terminals = nullptr;
  ASSERT_EQ(stRecalcTrackerTakeTerminalEvents(tracker.get(), &terminals), TSDB_CODE_SUCCESS);
  ArrayPtr secondTake{terminals};
  ASSERT_NE(secondTake, nullptr);
  EXPECT_EQ(taosArrayGetSize(secondTake.get()), 0);
}

TEST(StreamRecalcTrackerAttemptTest, FirstErrorClosesAllNewRegistration) {
  AttemptFixture fixture;
  fixture.Activate(2001);

  uint64_t stepId = 0;
  ASSERT_EQ(stRecalcTrackerBeginAttemptStep(fixture.tracker.get(), fixture.attempt, 10, {100, 150},
                                            fixture.contributors.get(), &stepId),
            TSDB_CODE_SUCCESS);
  ASSERT_EQ(stRecalcTrackerAddAttemptReader(fixture.tracker.get(), fixture.attempt, stepId, 11), TSDB_CODE_SUCCESS);

  SStreamRecalcAttemptOutcome outcome = {};
  ASSERT_EQ(
      stRecalcTrackerRecordAttemptFailure(fixture.tracker.get(), fixture.attempt, TSDB_CODE_INTERNAL_ERROR, &outcome),
      TSDB_CODE_SUCCESS);
  EXPECT_EQ(outcome.decision, STREAM_RECALC_ATTEMPT_NONE);
  uint64_t rejectedStepId = 99;
  EXPECT_EQ(stRecalcTrackerBeginAttemptStep(fixture.tracker.get(), fixture.attempt, 10, {150, 200},
                                            fixture.contributors.get(), &rejectedStepId),
            TSDB_CODE_INVALID_STATE);
  EXPECT_EQ(rejectedStepId, 0);
  EXPECT_EQ(stRecalcTrackerAddAttemptReader(fixture.tracker.get(), fixture.attempt, stepId, 12),
            TSDB_CODE_INVALID_STATE);
  EXPECT_EQ(stRecalcTrackerAddAttemptRunner(fixture.tracker.get(), fixture.attempt, stepId, 13),
            TSDB_CODE_INVALID_STATE);

  ASSERT_EQ(stRecalcTrackerCompleteAttemptReader(fixture.tracker.get(), fixture.attempt, stepId, 11, TSDB_CODE_SUCCESS,
                                                 &outcome),
            TSDB_CODE_SUCCESS);
  EXPECT_EQ(outcome.decision, STREAM_RECALC_ATTEMPT_NONE);
  ASSERT_EQ(stRecalcTrackerSetAttemptTriggerDone(fixture.tracker.get(), fixture.attempt, stepId, 0, TSDB_CODE_SUCCESS,
                                                 &outcome),
            TSDB_CODE_SUCCESS);
  EXPECT_EQ(outcome.decision, STREAM_RECALC_ATTEMPT_EXHAUSTED);
  EXPECT_EQ(outcome.errorCode, TSDB_CODE_INTERNAL_ERROR);
}

TEST(StreamRecalcTrackerAttemptTest, FirstErrorCancelsUnissuedRunnerReservations) {
  AttemptFixture fixture;
  fixture.Activate(2002);

  uint64_t stepId = 0;
  ASSERT_EQ(stRecalcTrackerBeginAttemptStep(fixture.tracker.get(), fixture.attempt, 10, {100, 200},
                                            fixture.contributors.get(), &stepId),
            TSDB_CODE_SUCCESS);
  SStreamRecalcAttemptOutcome outcome = {};
  ASSERT_EQ(stRecalcTrackerSetAttemptTriggerDone(fixture.tracker.get(), fixture.attempt, stepId, 2, TSDB_CODE_SUCCESS,
                                                 &outcome),
            TSDB_CODE_SUCCESS);
  ASSERT_EQ(stRecalcTrackerAddAttemptRunner(fixture.tracker.get(), fixture.attempt, stepId, 21), TSDB_CODE_SUCCESS);
  ASSERT_EQ(
      stRecalcTrackerRecordAttemptFailure(fixture.tracker.get(), fixture.attempt, TSDB_CODE_OUT_OF_MEMORY, &outcome),
      TSDB_CODE_SUCCESS);
  EXPECT_EQ(outcome.decision, STREAM_RECALC_ATTEMPT_NONE);
  ASSERT_EQ(stRecalcTrackerCompleteAttemptRunner(fixture.tracker.get(), fixture.attempt, stepId, 21, TSDB_CODE_SUCCESS,
                                                 &outcome),
            TSDB_CODE_SUCCESS);
  EXPECT_EQ(outcome.decision, STREAM_RECALC_ATTEMPT_EXHAUSTED);
  EXPECT_EQ(outcome.errorCode, TSDB_CODE_OUT_OF_MEMORY);
}

TEST(StreamRecalcTrackerAttemptTest, ReaderErrorCompletesItsTokenAndWaitsForRunner) {
  AttemptFixture fixture;
  fixture.Activate(2003);

  uint64_t stepId = 0;
  ASSERT_EQ(stRecalcTrackerBeginAttemptStep(fixture.tracker.get(), fixture.attempt, 10, {100, 200},
                                            fixture.contributors.get(), &stepId),
            TSDB_CODE_SUCCESS);
  constexpr uint64_t readerToken = 31;
  constexpr uint64_t runnerToken = 32;
  constexpr uint64_t newRunnerToken = 33;
  ASSERT_EQ(stRecalcTrackerAddAttemptReader(fixture.tracker.get(), fixture.attempt, stepId, readerToken),
            TSDB_CODE_SUCCESS);
  SStreamRecalcAttemptOutcome outcome = {};
  ASSERT_EQ(stRecalcTrackerSetAttemptTriggerDone(fixture.tracker.get(), fixture.attempt, stepId, 1, TSDB_CODE_SUCCESS,
                                                 &outcome),
            TSDB_CODE_SUCCESS);
  ASSERT_EQ(stRecalcTrackerAddAttemptRunner(fixture.tracker.get(), fixture.attempt, stepId, runnerToken),
            TSDB_CODE_SUCCESS);
  ASSERT_EQ(stRecalcTrackerCompleteAttemptReader(fixture.tracker.get(), fixture.attempt, stepId, readerToken,
                                                 TSDB_CODE_RPC_TIMEOUT, &outcome),
            TSDB_CODE_SUCCESS);
  EXPECT_EQ(outcome.decision, STREAM_RECALC_ATTEMPT_NONE);
  EXPECT_EQ(stRecalcTrackerAddAttemptRunner(fixture.tracker.get(), fixture.attempt, stepId, newRunnerToken),
            TSDB_CODE_INVALID_STATE);
  ASSERT_EQ(stRecalcTrackerCompleteAttemptRunner(fixture.tracker.get(), fixture.attempt, stepId, runnerToken,
                                                 TSDB_CODE_SUCCESS, &outcome),
            TSDB_CODE_SUCCESS);
  EXPECT_EQ(outcome.decision, STREAM_RECALC_ATTEMPT_EXHAUSTED);
  EXPECT_EQ(outcome.errorCode, TSDB_CODE_RPC_TIMEOUT);
}

TEST(StreamRecalcTrackerAttemptTest, ReaderErrorBeforeTriggerDoneWaitsForProducer) {
  AttemptFixture fixture;
  fixture.Activate(20031);

  uint64_t stepId = 0;
  ASSERT_EQ(stRecalcTrackerBeginAttemptStep(fixture.tracker.get(), fixture.attempt, 10, {100, 200},
                                            fixture.contributors.get(), &stepId),
            TSDB_CODE_SUCCESS);
  constexpr uint64_t readerToken = 34;
  ASSERT_EQ(stRecalcTrackerAddAttemptReader(fixture.tracker.get(), fixture.attempt, stepId, readerToken),
            TSDB_CODE_SUCCESS);

  SStreamRecalcAttemptOutcome outcome = {};
  ASSERT_EQ(stRecalcTrackerCompleteAttemptReader(fixture.tracker.get(), fixture.attempt, stepId, readerToken,
                                                 TSDB_CODE_RPC_TIMEOUT, &outcome),
            TSDB_CODE_SUCCESS);
  EXPECT_EQ(outcome.decision, STREAM_RECALC_ATTEMPT_NONE);
  EXPECT_EQ(stRecalcTrackerAddAttemptReader(fixture.tracker.get(), fixture.attempt, stepId, 35),
            TSDB_CODE_INVALID_STATE);
  EXPECT_EQ(stRecalcTrackerAddAttemptRunner(fixture.tracker.get(), fixture.attempt, stepId, 36),
            TSDB_CODE_INVALID_STATE);

  ASSERT_EQ(stRecalcTrackerSetAttemptTriggerDone(fixture.tracker.get(), fixture.attempt, stepId, 0, TSDB_CODE_SUCCESS,
                                                 &outcome),
            TSDB_CODE_SUCCESS);
  EXPECT_EQ(outcome.decision, STREAM_RECALC_ATTEMPT_EXHAUSTED);
  EXPECT_EQ(outcome.errorCode, TSDB_CODE_RPC_TIMEOUT);
}

TEST(StreamRecalcTrackerAttemptTest, TimeoutIsAnOrdinaryErrorCompletion) {
  AttemptFixture fixture;
  fixture.Activate(2004);

  uint64_t stepId = 0;
  ASSERT_EQ(stRecalcTrackerBeginAttemptStep(fixture.tracker.get(), fixture.attempt, 10, {100, 200},
                                            fixture.contributors.get(), &stepId),
            TSDB_CODE_SUCCESS);
  ASSERT_EQ(stRecalcTrackerAddAttemptRunner(fixture.tracker.get(), fixture.attempt, stepId, 41), TSDB_CODE_SUCCESS);
  SStreamRecalcAttemptOutcome outcome = {};
  ASSERT_EQ(stRecalcTrackerSetAttemptTriggerDone(fixture.tracker.get(), fixture.attempt, stepId, 0, TSDB_CODE_SUCCESS,
                                                 &outcome),
            TSDB_CODE_SUCCESS);
  ASSERT_EQ(stRecalcTrackerCompleteAttemptRunner(fixture.tracker.get(), fixture.attempt, stepId, 41,
                                                 TSDB_CODE_RPC_TIMEOUT, &outcome),
            TSDB_CODE_SUCCESS);
  EXPECT_EQ(outcome.decision, STREAM_RECALC_ATTEMPT_EXHAUSTED);
  EXPECT_EQ(outcome.errorCode, TSDB_CODE_RPC_TIMEOUT);
}

TEST(StreamRecalcTrackerAttemptTest, DuplicateAndLateTokensCannotCompleteNextStep) {
  AttemptFixture fixture;
  fixture.Activate(2005);

  uint64_t oldStepId = 0;
  ASSERT_EQ(stRecalcTrackerBeginAttemptStep(fixture.tracker.get(), fixture.attempt, 10, {100, 150},
                                            fixture.contributors.get(), &oldStepId),
            TSDB_CODE_SUCCESS);
  ASSERT_EQ(stRecalcTrackerAddAttemptReader(fixture.tracker.get(), fixture.attempt, oldStepId, 51), TSDB_CODE_SUCCESS);
  SStreamRecalcAttemptOutcome outcome = {};
  ASSERT_EQ(stRecalcTrackerSetAttemptTriggerDone(fixture.tracker.get(), fixture.attempt, oldStepId, 0,
                                                 TSDB_CODE_SUCCESS, &outcome),
            TSDB_CODE_SUCCESS);
  ASSERT_EQ(stRecalcTrackerCompleteAttemptReader(fixture.tracker.get(), fixture.attempt, oldStepId, 51,
                                                 TSDB_CODE_SUCCESS, &outcome),
            TSDB_CODE_SUCCESS);
  const SStreamRecalcAttemptRef oldAttempt = fixture.attempt;

  uint64_t newStepId = 0;
  ASSERT_EQ(stRecalcTrackerBeginAttemptStep(fixture.tracker.get(), fixture.attempt, 10, {150, 200},
                                            fixture.contributors.get(), &newStepId),
            TSDB_CODE_SUCCESS);
  ASSERT_EQ(stRecalcTrackerAddAttemptReader(fixture.tracker.get(), fixture.attempt, newStepId, 52), TSDB_CODE_SUCCESS);
  ASSERT_EQ(stRecalcTrackerSetAttemptTriggerDone(fixture.tracker.get(), fixture.attempt, newStepId, 0,
                                                 TSDB_CODE_SUCCESS, &outcome),
            TSDB_CODE_SUCCESS);

  outcome.decision = STREAM_RECALC_ATTEMPT_EXHAUSTED;
  ASSERT_EQ(stRecalcTrackerCompleteAttemptReader(fixture.tracker.get(), oldAttempt, oldStepId, 51, TSDB_CODE_SUCCESS,
                                                 &outcome),
            TSDB_CODE_SUCCESS);
  EXPECT_EQ(outcome.decision, STREAM_RECALC_ATTEMPT_NONE);
  EXPECT_EQ(stRecalcTrackerCompleteAttempt(fixture.tracker.get(), fixture.attempt, &outcome), TSDB_CODE_INVALID_STATE);
  EXPECT_EQ(outcome.decision, STREAM_RECALC_ATTEMPT_NONE);

  SStreamRecalcAttemptRef future = fixture.attempt;
  ++future.executionOrdinal;
  EXPECT_EQ(
      stRecalcTrackerCompleteAttemptReader(fixture.tracker.get(), future, newStepId, 52, TSDB_CODE_SUCCESS, &outcome),
      TSDB_CODE_INVALID_STATE);
  SStreamRecalcAttemptRef wrongChain = fixture.attempt;
  ++wrongChain.chainId;
  EXPECT_EQ(stRecalcTrackerCompleteAttemptReader(fixture.tracker.get(), wrongChain, newStepId, 52, TSDB_CODE_SUCCESS,
                                                 &outcome),
            TSDB_CODE_INVALID_STATE);

  ASSERT_EQ(stRecalcTrackerCompleteAttemptReader(fixture.tracker.get(), fixture.attempt, newStepId, 52,
                                                 TSDB_CODE_SUCCESS, &outcome),
            TSDB_CODE_SUCCESS);
  ASSERT_EQ(stRecalcTrackerCompleteAttempt(fixture.tracker.get(), fixture.attempt, &outcome), TSDB_CODE_SUCCESS);
  EXPECT_EQ(outcome.decision, STREAM_RECALC_ATTEMPT_NONE);
}

TEST(StreamRecalcTrackerAttemptTest, CurrentOrdinalUnknownTokenIsIdempotentNone) {
  AttemptFixture fixture;
  fixture.Activate(20051);

  uint64_t stepId = 0;
  ASSERT_EQ(stRecalcTrackerBeginAttemptStep(fixture.tracker.get(), fixture.attempt, 10, {100, 200},
                                            fixture.contributors.get(), &stepId),
            TSDB_CODE_SUCCESS);
  constexpr uint64_t readerToken = 53;
  ASSERT_EQ(stRecalcTrackerAddAttemptReader(fixture.tracker.get(), fixture.attempt, stepId, readerToken),
            TSDB_CODE_SUCCESS);
  SStreamRecalcAttemptOutcome outcome = {};
  ASSERT_EQ(stRecalcTrackerSetAttemptTriggerDone(fixture.tracker.get(), fixture.attempt, stepId, 0, TSDB_CODE_SUCCESS,
                                                 &outcome),
            TSDB_CODE_SUCCESS);

  outcome.decision = STREAM_RECALC_ATTEMPT_EXHAUSTED;
  ASSERT_EQ(stRecalcTrackerCompleteAttemptReader(fixture.tracker.get(), fixture.attempt, stepId, readerToken + 1,
                                                 TSDB_CODE_RPC_TIMEOUT, &outcome),
            TSDB_CODE_SUCCESS);
  EXPECT_EQ(outcome.decision, STREAM_RECALC_ATTEMPT_NONE);
  EXPECT_EQ(stRecalcTrackerCompleteAttempt(fixture.tracker.get(), fixture.attempt, &outcome), TSDB_CODE_INVALID_STATE);
  EXPECT_EQ(outcome.decision, STREAM_RECALC_ATTEMPT_NONE);

  ASSERT_EQ(stRecalcTrackerCompleteAttemptReader(fixture.tracker.get(), fixture.attempt, stepId, readerToken,
                                                 TSDB_CODE_SUCCESS, &outcome),
            TSDB_CODE_SUCCESS);
  ASSERT_EQ(stRecalcTrackerCompleteAttempt(fixture.tracker.get(), fixture.attempt, &outcome), TSDB_CODE_SUCCESS);
  EXPECT_EQ(outcome.decision, STREAM_RECALC_ATTEMPT_NONE);
}

TEST(StreamRecalcTrackerAttemptTest, RequestFailureEndsAttempt) {
  AttemptFixture fixture;
  fixture.Activate(2007);
  FailAttempt(fixture.tracker.get(), fixture.attempt, TSDB_CODE_RPC_TIMEOUT);

  auto snapshots = CopySnapshots(fixture.tracker.get());
  ASSERT_NE(snapshots, nullptr);
  ASSERT_NE(FindSnapshot(snapshots.get(), 2007), nullptr);
  EXPECT_EQ(FindSnapshot(snapshots.get(), 2007)->status, STREAM_RECALC_STATUS_FAILED);
}

TEST(StreamRecalcTrackerAttemptTest, FailedAttemptKeepsConfirmedProgress) {
  AttemptFixture fixture;
  fixture.Activate(2008);

  uint64_t                    stepId = 0;
  SStreamRecalcAttemptOutcome outcome = {};
  ASSERT_EQ(stRecalcTrackerBeginAttemptStep(fixture.tracker.get(), fixture.attempt, 10, {100, 150},
                                            fixture.contributors.get(), &stepId),
            TSDB_CODE_SUCCESS);
  ASSERT_EQ(stRecalcTrackerSetAttemptTriggerDone(fixture.tracker.get(), fixture.attempt, stepId, 0, TSDB_CODE_SUCCESS,
                                                 &outcome),
            TSDB_CODE_SUCCESS);
  auto snapshots = CopySnapshots(fixture.tracker.get());
  ASSERT_NE(snapshots, nullptr);
  EXPECT_EQ(FindSnapshot(snapshots.get(), 2008)->progressPct, 50);

  ASSERT_EQ(
      stRecalcTrackerRecordAttemptFailure(fixture.tracker.get(), fixture.attempt, TSDB_CODE_INTERNAL_ERROR, &outcome),
      TSDB_CODE_SUCCESS);
  ASSERT_EQ(outcome.decision, STREAM_RECALC_ATTEMPT_EXHAUSTED);
  snapshots = CopySnapshots(fixture.tracker.get());
  ASSERT_NE(snapshots, nullptr);
  EXPECT_EQ(FindSnapshot(snapshots.get(), 2008)->progressPct, 50);

  EXPECT_EQ(FindSnapshot(snapshots.get(), 2008)->status, STREAM_RECALC_STATUS_FAILED);
}

TEST(StreamRecalcTrackerAttemptTest, DestroyEndsTheDeploymentEpoch) {
  AttemptFixture fixture;
  fixture.Activate(2009);
  SStreamRecalcAttemptState *unactivated = nullptr;
  ASSERT_EQ(stRecalcAttemptCreate(1, &unactivated), TSDB_CODE_SUCCESS);
  stRecalcAttemptDestroy(&unactivated);
  EXPECT_EQ(unactivated, nullptr);

  const SStreamRecalcAttemptRef staleAttempt = fixture.attempt;
  fixture.tracker.reset();
  auto redeployed = MakeTracker();
  ASSERT_NE(redeployed, nullptr);
  SStreamRecalcAttemptOutcome outcome = {.decision = STREAM_RECALC_ATTEMPT_EXHAUSTED};
  EXPECT_EQ(stRecalcTrackerRecordAttemptFailure(redeployed.get(), staleAttempt, TSDB_CODE_INTERNAL_ERROR, &outcome),
            TSDB_CODE_INVALID_STATE);
  EXPECT_EQ(outcome.decision, STREAM_RECALC_ATTEMPT_NONE);
}

TEST(StreamRecalcTrackerAttemptTest, SharedExhaustedChainFailsEveryDependentJob) {
  auto tracker = MakeTracker();
  auto groups = MakeGroups({10});
  ASSERT_NE(tracker, nullptr);
  ASSERT_NE(groups, nullptr);
  ASSERT_EQ(stRecalcTrackerRegisterJob(tracker.get(), 2101, {100, 200}, groups.get()), TSDB_CODE_SUCCESS);
  ASSERT_EQ(stRecalcTrackerRegisterJob(tracker.get(), 2102, {100, 200}, groups.get()), TSDB_CODE_SUCCESS);
  auto contributors = MakeContributors(tracker.get(), {{2101, 0, {100, 200}}, {2102, 0, {100, 200}}});
  ASSERT_NE(contributors, nullptr);
  SStreamRecalcAttemptRef attempt = {};
  ActivateAttempt(tracker.get(), 10, {90, 210}, {100, 200}, contributors.get(), &attempt);
  FailAttempt(tracker.get(), attempt, TSDB_CODE_RPC_TIMEOUT);

  auto snapshots = CopySnapshots(tracker.get());
  ASSERT_NE(snapshots, nullptr);
  EXPECT_EQ(FindSnapshot(snapshots.get(), 2101)->status, STREAM_RECALC_STATUS_FAILED);
  EXPECT_EQ(FindSnapshot(snapshots.get(), 2102)->status, STREAM_RECALC_STATUS_FAILED);
}

TEST(StreamRecalcTrackerAttemptTest, UnrelatedJobContinuesAfterAnotherChainExhausts) {
  auto tracker = MakeTracker();
  auto groups = MakeGroups({10});
  ASSERT_NE(tracker, nullptr);
  ASSERT_NE(groups, nullptr);
  constexpr int64_t failedId = 2201;
  constexpr int64_t unrelatedId = 2202;
  ASSERT_EQ(stRecalcTrackerRegisterJob(tracker.get(), failedId, {100, 200}, groups.get()), TSDB_CODE_SUCCESS);
  ASSERT_EQ(stRecalcTrackerRegisterJob(tracker.get(), unrelatedId, {100, 200}, groups.get()), TSDB_CODE_SUCCESS);
  auto failedContributors = MakeContributors(tracker.get(), {{failedId, 0, {100, 200}}});
  auto unrelatedContributors = MakeContributors(tracker.get(), {{unrelatedId, 0, {100, 200}}});
  ASSERT_NE(failedContributors, nullptr);
  ASSERT_NE(unrelatedContributors, nullptr);
  SStreamRecalcAttemptRef failedAttempt = {};
  SStreamRecalcAttemptRef unrelatedAttempt = {};
  ActivateAttempt(tracker.get(), 10, {90, 210}, {100, 200}, failedContributors.get(), &failedAttempt);
  ActivateAttempt(tracker.get(), 10, {90, 210}, {100, 200}, unrelatedContributors.get(), &unrelatedAttempt);

  uint64_t                    stepId = 0;
  SStreamRecalcAttemptOutcome outcome = {};
  ASSERT_EQ(stRecalcTrackerBeginAttemptStep(tracker.get(), unrelatedAttempt, 10, {100, 150},
                                            unrelatedContributors.get(), &stepId),
            TSDB_CODE_SUCCESS);
  ASSERT_EQ(
      stRecalcTrackerSetAttemptTriggerDone(tracker.get(), unrelatedAttempt, stepId, 0, TSDB_CODE_SUCCESS, &outcome),
      TSDB_CODE_SUCCESS);
  FailAttempt(tracker.get(), failedAttempt, TSDB_CODE_INTERNAL_ERROR);

  auto snapshots = CopySnapshots(tracker.get());
  ASSERT_NE(snapshots, nullptr);
  EXPECT_EQ(FindSnapshot(snapshots.get(), failedId)->status, STREAM_RECALC_STATUS_FAILED);
  EXPECT_EQ(FindSnapshot(snapshots.get(), unrelatedId)->status, STREAM_RECALC_STATUS_RUNNING);
  EXPECT_GT(FindSnapshot(snapshots.get(), unrelatedId)->progressPct, 0);
}

TEST(StreamRecalcTrackerAttemptTest, OneJobWaitsForAllRequiredChains) {
  auto tracker = MakeTracker();
  auto groups = MakeGroups({10, 20});
  ASSERT_NE(tracker, nullptr);
  ASSERT_NE(groups, nullptr);
  ASSERT_EQ(stRecalcTrackerRegisterJob(tracker.get(), 2301, {100, 200}, groups.get()), TSDB_CODE_SUCCESS);
  auto contributors = MakeContributors(tracker.get(), {{2301, 0, {100, 200}}});
  ASSERT_NE(contributors, nullptr);
  SStreamRecalcAttemptRef first = {};
  SStreamRecalcAttemptRef second = {};
  ActivateAttempt(tracker.get(), 10, {90, 210}, {100, 200}, contributors.get(), &first);
  ActivateAttempt(tracker.get(), 20, {90, 210}, {100, 200}, contributors.get(), &second);

  SStreamRecalcAttemptOutcome outcome = {};
  uint64_t                    stepId = 0;
  ASSERT_EQ(stRecalcTrackerBeginAttemptStep(tracker.get(), first, 10, {100, 200}, contributors.get(), &stepId),
            TSDB_CODE_SUCCESS);
  ASSERT_EQ(stRecalcTrackerSetAttemptTriggerDone(tracker.get(), first, stepId, 0, TSDB_CODE_SUCCESS, &outcome),
            TSDB_CODE_SUCCESS);
  ASSERT_EQ(stRecalcTrackerCompleteAttempt(tracker.get(), first, &outcome), TSDB_CODE_SUCCESS);
  auto snapshots = CopySnapshots(tracker.get());
  ASSERT_NE(snapshots, nullptr);
  EXPECT_EQ(FindSnapshot(snapshots.get(), 2301)->progressPct, 50);
  EXPECT_EQ(FindSnapshot(snapshots.get(), 2301)->status, STREAM_RECALC_STATUS_RUNNING);

  ASSERT_EQ(stRecalcTrackerBeginAttemptStep(tracker.get(), second, 20, {100, 200}, contributors.get(), &stepId),
            TSDB_CODE_SUCCESS);
  ASSERT_EQ(stRecalcTrackerSetAttemptTriggerDone(tracker.get(), second, stepId, 0, TSDB_CODE_SUCCESS, &outcome),
            TSDB_CODE_SUCCESS);
  snapshots = CopySnapshots(tracker.get());
  ASSERT_NE(snapshots, nullptr);
  EXPECT_EQ(FindSnapshot(snapshots.get(), 2301)->progressTenths, 999);
  EXPECT_EQ(FindSnapshot(snapshots.get(), 2301)->status, STREAM_RECALC_STATUS_RUNNING);
  ASSERT_EQ(stRecalcTrackerCompleteAttempt(tracker.get(), second, &outcome), TSDB_CODE_SUCCESS);
  snapshots = CopySnapshots(tracker.get());
  ASSERT_NE(snapshots, nullptr);
  EXPECT_EQ(FindSnapshot(snapshots.get(), 2301)->progressTenths, 1000);
  EXPECT_EQ(FindSnapshot(snapshots.get(), 2301)->status, STREAM_RECALC_STATUS_FINISHED);
}

TEST(StreamRecalcTrackerAttemptTest, BoundedJobConfirmsUnscannedTailAfterSuccessfulAttempt) {
  auto tracker = MakeTracker();
  auto groups = MakeGroups({10, 20});
  ASSERT_NE(tracker, nullptr);
  ASSERT_NE(groups, nullptr);
  constexpr int64_t jobId = 2305;
  ASSERT_EQ(stRecalcTrackerRegisterJob(tracker.get(), jobId, {100, 200}, groups.get()), TSDB_CODE_SUCCESS);
  auto contributors = MakeContributors(tracker.get(), {{jobId, 0, {100, 200}}});
  ASSERT_NE(contributors, nullptr);
  SStreamRecalcAttemptRef first = {};
  SStreamRecalcAttemptRef second = {};
  ActivateAttempt(tracker.get(), 10, {90, 160}, {100, 200}, contributors.get(), &first);
  ActivateAttempt(tracker.get(), 20, {90, 180}, {100, 200}, contributors.get(), &second);

  SStreamRecalcAttemptOutcome outcome = {};
  uint64_t secondStep = 0;
  ASSERT_EQ(stRecalcTrackerBeginAttemptStep(tracker.get(), second, 20, {90, 180}, contributors.get(), &secondStep),
            TSDB_CODE_SUCCESS);
  ASSERT_EQ(stRecalcTrackerSetAttemptTriggerDone(tracker.get(), second, secondStep, 0, TSDB_CODE_SUCCESS, &outcome),
            TSDB_CODE_SUCCESS);

  uint64_t firstStep = 0;
  ASSERT_EQ(stRecalcTrackerBeginAttemptStep(tracker.get(), first, 10, {90, 160}, contributors.get(), &firstStep),
            TSDB_CODE_SUCCESS);
  ASSERT_EQ(stRecalcTrackerAddAttemptReader(tracker.get(), first, firstStep, 1), TSDB_CODE_SUCCESS);
  ASSERT_EQ(stRecalcTrackerAddAttemptRunner(tracker.get(), first, firstStep, 2), TSDB_CODE_SUCCESS);
  ASSERT_EQ(stRecalcTrackerSetAttemptTriggerDone(tracker.get(), first, firstStep, 0, TSDB_CODE_SUCCESS, &outcome),
            TSDB_CODE_SUCCESS);
  EXPECT_EQ(stRecalcTrackerCompleteAttempt(tracker.get(), first, &outcome), TSDB_CODE_INVALID_STATE);
  ASSERT_EQ(stRecalcTrackerCompleteAttemptReader(tracker.get(), first, firstStep, 1, TSDB_CODE_SUCCESS, &outcome),
            TSDB_CODE_SUCCESS);
  EXPECT_EQ(stRecalcTrackerCompleteAttempt(tracker.get(), first, &outcome), TSDB_CODE_INVALID_STATE);
  ASSERT_EQ(stRecalcTrackerCompleteAttemptRunner(tracker.get(), first, firstStep, 2, TSDB_CODE_SUCCESS, &outcome),
            TSDB_CODE_SUCCESS);

  auto snapshots = CopySnapshots(tracker.get());
  const auto* snapshot = FindSnapshot(snapshots.get(), jobId);
  ASSERT_NE(snapshot, nullptr);
  EXPECT_EQ(snapshot->progressPct, 70);
  EXPECT_EQ(snapshot->status, STREAM_RECALC_STATUS_RUNNING);

  ASSERT_EQ(stRecalcTrackerCompleteAttempt(tracker.get(), first, &outcome), TSDB_CODE_SUCCESS);
  snapshots = CopySnapshots(tracker.get());
  snapshot = FindSnapshot(snapshots.get(), jobId);
  ASSERT_NE(snapshot, nullptr);
  EXPECT_EQ(snapshot->progressPct, 90);
  EXPECT_EQ(snapshot->status, STREAM_RECALC_STATUS_RUNNING);

  ASSERT_EQ(stRecalcTrackerCompleteAttempt(tracker.get(), second, &outcome), TSDB_CODE_SUCCESS);
  snapshots = CopySnapshots(tracker.get());
  snapshot = FindSnapshot(snapshots.get(), jobId);
  ASSERT_NE(snapshot, nullptr);
  EXPECT_EQ(snapshot->progressPct, 100);
  EXPECT_EQ(snapshot->status, STREAM_RECALC_STATUS_FINISHED);
  EXPECT_EQ(snapshot->start, 100);
  EXPECT_EQ(snapshot->end, 200);
  EXPECT_EQ(ActiveJobCount(tracker.get()), 0);
}

TEST(StreamRecalcTrackerAttemptTest, OpenEndedJobUsesScanEndAndWaitsForReadersAndRunners) {
  auto tracker = MakeTracker();
  auto groups = MakeGroups({10});
  ASSERT_NE(tracker, nullptr);
  ASSERT_NE(groups, nullptr);
  ASSERT_EQ(stRecalcTrackerRegisterJob(tracker.get(), 2302, {100, TSKEY_MAX}, groups.get()), TSDB_CODE_SUCCESS);
  auto contributors = MakeContributors(tracker.get(), {{2302, 0, {100, TSKEY_MAX}}});
  ASSERT_NE(contributors, nullptr);
  SStreamRecalcAttemptRef attempt = {};
  ActivateAttempt(tracker.get(), 10, {90, 200}, {100, TSKEY_MAX}, contributors.get(), &attempt);

  uint64_t                    stepId = 0;
  SStreamRecalcAttemptOutcome outcome = {};
  ASSERT_EQ(stRecalcTrackerBeginAttemptStep(tracker.get(), attempt, 10, {90, 150}, contributors.get(), &stepId),
            TSDB_CODE_SUCCESS);
  ASSERT_EQ(stRecalcTrackerSetAttemptTriggerDone(tracker.get(), attempt, stepId, 0, TSDB_CODE_SUCCESS, &outcome),
            TSDB_CODE_SUCCESS);
  auto snapshots = CopySnapshots(tracker.get());
  ASSERT_NE(snapshots, nullptr);
  EXPECT_EQ(FindSnapshot(snapshots.get(), 2302)->progressPct, 50);

  ASSERT_EQ(stRecalcTrackerBeginAttemptStep(tracker.get(), attempt, 10, {150, 200}, contributors.get(), &stepId),
            TSDB_CODE_SUCCESS);
  ASSERT_EQ(stRecalcTrackerAddAttemptReader(tracker.get(), attempt, stepId, 1), TSDB_CODE_SUCCESS);
  ASSERT_EQ(stRecalcTrackerSetAttemptTriggerDone(tracker.get(), attempt, stepId, 1, TSDB_CODE_SUCCESS, &outcome),
            TSDB_CODE_SUCCESS);
  ASSERT_EQ(stRecalcTrackerAddAttemptRunner(tracker.get(), attempt, stepId, 2), TSDB_CODE_SUCCESS);
  ASSERT_EQ(stRecalcTrackerCompleteAttemptReader(tracker.get(), attempt, stepId, 1, TSDB_CODE_SUCCESS, &outcome),
            TSDB_CODE_SUCCESS);
  snapshots = CopySnapshots(tracker.get());
  ASSERT_NE(snapshots, nullptr);
  EXPECT_EQ(FindSnapshot(snapshots.get(), 2302)->progressPct, 50);
  EXPECT_EQ(FindSnapshot(snapshots.get(), 2302)->status, STREAM_RECALC_STATUS_RUNNING);
  ASSERT_EQ(stRecalcTrackerCompleteAttemptRunner(tracker.get(), attempt, stepId, 2, TSDB_CODE_SUCCESS, &outcome),
            TSDB_CODE_SUCCESS);
  snapshots = CopySnapshots(tracker.get());
  ASSERT_NE(snapshots, nullptr);
  EXPECT_EQ(FindSnapshot(snapshots.get(), 2302)->status, STREAM_RECALC_STATUS_RUNNING);
  ASSERT_EQ(stRecalcTrackerCompleteAttempt(tracker.get(), attempt, &outcome), TSDB_CODE_SUCCESS);
  snapshots = CopySnapshots(tracker.get());
  ASSERT_NE(snapshots, nullptr);
  EXPECT_EQ(FindSnapshot(snapshots.get(), 2302)->progressPct, 100);
  EXPECT_EQ(FindSnapshot(snapshots.get(), 2302)->status, STREAM_RECALC_STATUS_FINISHED);
  EXPECT_EQ(FindSnapshot(snapshots.get(), 2302)->start, 100);
  EXPECT_EQ(FindSnapshot(snapshots.get(), 2302)->end, TSKEY_MAX);
  EXPECT_EQ(ActiveJobCount(tracker.get()), 0);
  EXPECT_EQ(stRecalcTrackerRegisterJob(tracker.get(), 2302, {100, TSKEY_MAX}, groups.get()), TSDB_CODE_SUCCESS);
}

TEST(StreamRecalcTrackerAttemptTest, OpenEndedGroupsKeepDistinctScanEnds) {
  auto tracker = MakeTracker();
  auto groups = MakeGroups({10, 20});
  ASSERT_NE(tracker, nullptr);
  ASSERT_NE(groups, nullptr);
  ASSERT_EQ(stRecalcTrackerRegisterJob(tracker.get(), 2303, {100, TSKEY_MAX}, groups.get()), TSDB_CODE_SUCCESS);
  auto contributors = MakeContributors(tracker.get(), {{2303, 0, {100, TSKEY_MAX}}});
  ASSERT_NE(contributors, nullptr);
  SStreamRecalcAttemptRef first = {};
  SStreamRecalcAttemptRef second = {};
  ActivateAttempt(tracker.get(), 10, {90, 200}, {100, TSKEY_MAX}, contributors.get(), &first);
  ActivateAttempt(tracker.get(), 20, {90, 400}, {100, TSKEY_MAX}, contributors.get(), &second);

  uint64_t                    stepId = 0;
  SStreamRecalcAttemptOutcome outcome = {};
  ASSERT_EQ(stRecalcTrackerBeginAttemptStep(tracker.get(), first, 10, {90, 200}, contributors.get(), &stepId),
            TSDB_CODE_SUCCESS);
  ASSERT_EQ(stRecalcTrackerSetAttemptTriggerDone(tracker.get(), first, stepId, 0, TSDB_CODE_SUCCESS, &outcome),
            TSDB_CODE_SUCCESS);
  ASSERT_EQ(stRecalcTrackerCompleteAttempt(tracker.get(), first, &outcome), TSDB_CODE_SUCCESS);
  auto snapshots = CopySnapshots(tracker.get());
  ASSERT_NE(snapshots, nullptr);
  EXPECT_EQ(FindSnapshot(snapshots.get(), 2303)->progressPct, 25);
  EXPECT_EQ(FindSnapshot(snapshots.get(), 2303)->status, STREAM_RECALC_STATUS_RUNNING);
  ASSERT_EQ(stRecalcTrackerBeginAttemptStep(tracker.get(), second, 20, {90, 400}, contributors.get(), &stepId),
            TSDB_CODE_SUCCESS);
  ASSERT_EQ(stRecalcTrackerSetAttemptTriggerDone(tracker.get(), second, stepId, 0, TSDB_CODE_SUCCESS, &outcome),
            TSDB_CODE_SUCCESS);
  ASSERT_EQ(stRecalcTrackerCompleteAttempt(tracker.get(), second, &outcome), TSDB_CODE_SUCCESS);
  snapshots = CopySnapshots(tracker.get());
  ASSERT_NE(snapshots, nullptr);
  EXPECT_EQ(FindSnapshot(snapshots.get(), 2303)->progressPct, 100);
  EXPECT_EQ(FindSnapshot(snapshots.get(), 2303)->status, STREAM_RECALC_STATUS_FINISHED);
  EXPECT_EQ(FindSnapshot(snapshots.get(), 2303)->end, TSKEY_MAX);
}

TEST(StreamRecalcTrackerAttemptTest, OpenEndedEmptyIntersectionWaitsForAttemptCompletion) {
  auto tracker = MakeTracker();
  auto groups = MakeGroups({10});
  ASSERT_NE(tracker, nullptr);
  ASSERT_NE(groups, nullptr);
  ASSERT_EQ(stRecalcTrackerRegisterJob(tracker.get(), 2304, {200, TSKEY_MAX}, groups.get()), TSDB_CODE_SUCCESS);
  auto contributors = MakeContributors(tracker.get(), {{2304, 0, {200, TSKEY_MAX}}});
  ASSERT_NE(contributors, nullptr);
  SStreamRecalcAttemptRef attempt = {};
  ActivateAttempt(tracker.get(), 10, {90, 150}, {200, TSKEY_MAX}, contributors.get(), &attempt);
  auto snapshots = CopySnapshots(tracker.get());
  ASSERT_NE(snapshots, nullptr);
  EXPECT_EQ(FindSnapshot(snapshots.get(), 2304)->status, STREAM_RECALC_STATUS_RUNNING);
  SStreamRecalcAttemptOutcome outcome = {};
  ASSERT_EQ(stRecalcTrackerCompleteAttempt(tracker.get(), attempt, &outcome), TSDB_CODE_SUCCESS);
  snapshots = CopySnapshots(tracker.get());
  ASSERT_NE(snapshots, nullptr);
  EXPECT_EQ(FindSnapshot(snapshots.get(), 2304)->progressPct, 100);
  EXPECT_EQ(FindSnapshot(snapshots.get(), 2304)->status, STREAM_RECALC_STATUS_FINISHED);
  EXPECT_EQ(ActiveJobCount(tracker.get()), 0);
}

TEST(StreamRecalcTrackerAttemptTest, ExhaustedChainWinsOverLateSuccess) {
  auto tracker = MakeTracker();
  auto groups = MakeGroups({10, 20});
  ASSERT_NE(tracker, nullptr);
  ASSERT_NE(groups, nullptr);
  ASSERT_EQ(stRecalcTrackerRegisterJob(tracker.get(), 2501, {100, 200}, groups.get()), TSDB_CODE_SUCCESS);
  auto contributors = MakeContributors(tracker.get(), {{2501, 0, {100, 200}}});
  ASSERT_NE(contributors, nullptr);
  SStreamRecalcAttemptRef exhausted = {};
  SStreamRecalcAttemptRef successful = {};
  ActivateAttempt(tracker.get(), 10, {90, 210}, {100, 200}, contributors.get(), &exhausted);
  ActivateAttempt(tracker.get(), 20, {90, 210}, {100, 200}, contributors.get(), &successful);
  FailAttempt(tracker.get(), exhausted, TSDB_CODE_RPC_TIMEOUT);

  SStreamRecalcAttemptOutcome outcome = {};
  ASSERT_EQ(stRecalcTrackerCompleteAttempt(tracker.get(), successful, &outcome), TSDB_CODE_SUCCESS);
  auto snapshots = CopySnapshots(tracker.get());
  ASSERT_NE(snapshots, nullptr);
  EXPECT_EQ(FindSnapshot(snapshots.get(), 2501)->status, STREAM_RECALC_STATUS_FAILED);
  ArrayPtr             snapshotsWithDetails;
  RecalcDetailArrayPtr details;
  CopySnapshotsWithDetails(tracker.get(), &snapshotsWithDetails, &details);
  ASSERT_NE(FindDetail(details.get(), 2501), nullptr);
  EXPECT_EQ(FindDetail(details.get(), 2501)->retryOrdinal, 0);
  EXPECT_EQ(FindDetail(details.get(), 2501)->errorCode, TSDB_CODE_RPC_TIMEOUT);
}

TEST(StreamRecalcTrackerAttemptTest, ManyTerminalChainsAreCompactedAndOldCallbacksStayIdempotent) {
  auto tracker = MakeTracker();
  auto groups = MakeGroups({10});
  ASSERT_NE(tracker, nullptr);
  ASSERT_NE(groups, nullptr);

  constexpr int32_t       chainCount = 256;
  SStreamRecalcAttemptRef oldestAttempt = {};
  SStreamRecalcAttemptRef newestAttempt = {};
  uint64_t                oldestStepId = 0;
  uint64_t                oldestReaderToken = 0;
  for (int32_t index = 0; index < chainCount; ++index) {
    const int64_t recalcId = 3000 + index;
    ASSERT_EQ(stRecalcTrackerRegisterJob(tracker.get(), recalcId, {100, 200}, groups.get()), TSDB_CODE_SUCCESS);
    auto contributors = MakeContributors(tracker.get(), {{recalcId, 0, {100, 200}}});
    ASSERT_NE(contributors, nullptr);
    SStreamRecalcAttemptRef attempt = {};
    ActivateAttempt(tracker.get(), 10, {90, 210}, {100, 200}, contributors.get(), &attempt);

    uint64_t stepId = 0;
    ASSERT_EQ(stRecalcTrackerBeginAttemptStep(tracker.get(), attempt, 10, {100, 200}, contributors.get(), &stepId),
              TSDB_CODE_SUCCESS);
    const uint64_t readerToken = static_cast<uint64_t>(index) + 1;
    ASSERT_EQ(stRecalcTrackerAddAttemptReader(tracker.get(), attempt, stepId, readerToken), TSDB_CODE_SUCCESS);
    SStreamRecalcAttemptOutcome outcome = {};
    ASSERT_EQ(stRecalcTrackerSetAttemptTriggerDone(tracker.get(), attempt, stepId, 0, TSDB_CODE_SUCCESS, &outcome),
              TSDB_CODE_SUCCESS);
    ASSERT_EQ(
        stRecalcTrackerCompleteAttemptReader(tracker.get(), attempt, stepId, readerToken, TSDB_CODE_SUCCESS, &outcome),
        TSDB_CODE_SUCCESS);
    ASSERT_EQ(stRecalcTrackerCompleteAttempt(tracker.get(), attempt, &outcome), TSDB_CODE_SUCCESS);

    if (index == 0) {
      oldestAttempt = attempt;
      oldestStepId = stepId;
      oldestReaderToken = readerToken;
    }
    newestAttempt = attempt;
  }

  auto snapshots = CopySnapshots(tracker.get());
  ASSERT_NE(snapshots, nullptr);
  EXPECT_EQ(taosArrayGetSize(snapshots.get()), 100);
  EXPECT_EQ(ActiveJobCount(tracker.get()), 0);

  SStreamRecalcAttemptOutcome outcome = {.decision = STREAM_RECALC_ATTEMPT_EXHAUSTED};
  ASSERT_EQ(stRecalcTrackerCompleteAttemptReader(tracker.get(), oldestAttempt, oldestStepId, oldestReaderToken,
                                                 TSDB_CODE_RPC_TIMEOUT, &outcome),
            TSDB_CODE_SUCCESS);
  EXPECT_EQ(outcome.decision, STREAM_RECALC_ATTEMPT_NONE);
  outcome.decision = STREAM_RECALC_ATTEMPT_EXHAUSTED;
  ASSERT_EQ(stRecalcTrackerRecordAttemptFailure(tracker.get(), oldestAttempt, TSDB_CODE_RPC_TIMEOUT, &outcome),
            TSDB_CODE_SUCCESS);
  EXPECT_EQ(outcome.decision, STREAM_RECALC_ATTEMPT_NONE);

  SStreamRecalcAttemptRef futureAttempt = newestAttempt;
  ++futureAttempt.executionOrdinal;
  EXPECT_EQ(stRecalcTrackerRecordAttemptFailure(tracker.get(), futureAttempt, TSDB_CODE_RPC_TIMEOUT, &outcome),
            TSDB_CODE_INVALID_STATE);
  EXPECT_EQ(outcome.decision, STREAM_RECALC_ATTEMPT_NONE);
}

TEST(StreamRecalcTrackerAttemptTest, RetiredMetadataStaysExactBeyondTombstoneCapacity) {
  auto tracker = MakeTracker();
  auto groups = MakeGroups({10});
  ASSERT_NE(tracker, nullptr);
  ASSERT_NE(groups, nullptr);

  constexpr int32_t       chainCount = 101;
  SStreamRecalcAttemptRef oldestAttempt = {};
  SStreamRecalcAttemptRef newestAttempt = {};
  uint64_t                oldestStepId = 0;
  uint64_t                oldestReaderToken = 0;
  uint64_t                lastOldestStepId = 0;
  for (int32_t index = 0; index < chainCount; ++index) {
    const int64_t recalcId = 4000 + index;
    ASSERT_EQ(stRecalcTrackerRegisterJob(tracker.get(), recalcId, {100, 200}, groups.get()), TSDB_CODE_SUCCESS);
    auto contributors = MakeContributors(tracker.get(), {{recalcId, 0, {100, 200}}});
    ASSERT_NE(contributors, nullptr);
    SStreamRecalcAttemptRef attempt = {};
    ActivateAttempt(tracker.get(), 10, {90, 210}, {100, 200}, contributors.get(), &attempt);

    uint64_t stepId = 0;
    ASSERT_EQ(stRecalcTrackerBeginAttemptStep(tracker.get(), attempt, 10, {100, 200}, contributors.get(), &stepId),
              TSDB_CODE_SUCCESS);
    const uint64_t readerToken = static_cast<uint64_t>(index) + 1;
    ASSERT_EQ(stRecalcTrackerAddAttemptReader(tracker.get(), attempt, stepId, readerToken), TSDB_CODE_SUCCESS);
    SStreamRecalcAttemptOutcome outcome = {};
    ASSERT_EQ(stRecalcTrackerSetAttemptTriggerDone(tracker.get(), attempt, stepId, 0, TSDB_CODE_SUCCESS, &outcome),
              TSDB_CODE_SUCCESS);
    ASSERT_EQ(
        stRecalcTrackerCompleteAttemptReader(tracker.get(), attempt, stepId, readerToken, TSDB_CODE_SUCCESS, &outcome),
        TSDB_CODE_SUCCESS);
    if (index == 0) {
      for (int32_t slice = 0; slice < 300; ++slice) {
        ASSERT_EQ(stRecalcTrackerBeginAttemptStep(tracker.get(), attempt, 10, {100, 200}, contributors.get(),
                                                  &lastOldestStepId),
                  TSDB_CODE_SUCCESS);
        ASSERT_EQ(stRecalcTrackerSetAttemptTriggerDone(tracker.get(), attempt, lastOldestStepId, 0,
                                                       TSDB_CODE_SUCCESS, &outcome),
                  TSDB_CODE_SUCCESS);
      }
    }
    ASSERT_EQ(stRecalcTrackerCompleteAttempt(tracker.get(), attempt, &outcome), TSDB_CODE_SUCCESS);

    if (index == 0) {
      oldestAttempt = attempt;
      oldestStepId = stepId;
      oldestReaderToken = readerToken;
    }
    newestAttempt = attempt;
  }

  SStreamRecalcAttemptOutcome outcome = {.decision = STREAM_RECALC_ATTEMPT_EXHAUSTED};
  ASSERT_EQ(stRecalcTrackerCompleteAttemptReader(tracker.get(), oldestAttempt, oldestStepId, oldestReaderToken,
                                                 TSDB_CODE_RPC_TIMEOUT, &outcome),
            TSDB_CODE_SUCCESS);
  EXPECT_EQ(outcome.decision, STREAM_RECALC_ATTEMPT_NONE);

  EXPECT_EQ(stRecalcTrackerCompleteAttemptReader(tracker.get(), oldestAttempt, lastOldestStepId + 1, oldestReaderToken,
                                                 TSDB_CODE_SUCCESS, &outcome),
            TSDB_CODE_INVALID_STATE);

  SStreamRecalcAttemptRef futureAttempt = oldestAttempt;
  ++futureAttempt.executionOrdinal;
  EXPECT_EQ(stRecalcTrackerCompleteAttemptReader(tracker.get(), futureAttempt, oldestStepId, oldestReaderToken,
                                                 TSDB_CODE_SUCCESS, &outcome),
            TSDB_CODE_INVALID_STATE);
  EXPECT_EQ(outcome.decision, STREAM_RECALC_ATTEMPT_NONE);

  EXPECT_EQ(stRecalcTrackerCompleteAttemptReader(tracker.get(), newestAttempt, oldestStepId, oldestReaderToken,
                                                 TSDB_CODE_SUCCESS, &outcome),
            TSDB_CODE_INVALID_STATE);
  EXPECT_EQ(outcome.decision, STREAM_RECALC_ATTEMPT_NONE);

  SStreamRecalcAttemptRef unissuedAttempt = newestAttempt;
  ++unissuedAttempt.chainId;
  EXPECT_EQ(stRecalcTrackerCompleteAttemptReader(tracker.get(), unissuedAttempt, oldestStepId, oldestReaderToken,
                                                 TSDB_CODE_SUCCESS, &outcome),
            TSDB_CODE_INVALID_STATE);
  EXPECT_EQ(outcome.decision, STREAM_RECALC_ATTEMPT_NONE);
}
