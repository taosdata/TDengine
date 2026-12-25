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

#include "streamRecalcTracker.h"

#include "os.h"
#include "taoserror.h"
#include "thash.h"
#include "tlog.h"

#define STREAM_RECALC_MAX_TERMINAL_JOBS 100
#define STREAM_RECALC_RETIRED_BUCKET_COUNT 256
#define STREAM_RECALC_ATTEMPT_STEP_TAG (UINT64_C(1) << 63)
#define STREAM_RECALC_STEP_SEQUENCE_BITS 31
#define STREAM_RECALC_STEP_MAX_SEQUENCE INT32_MAX

typedef struct SStreamWideUInt {
  uint64_t hi;
  uint64_t lo;
} SStreamWideUInt;

typedef struct SStreamRecalcGroupProgress {
  TSKEY   committedThrough;
  TSKEY   progressStart;
  TSKEY   progressEnd;
} SStreamRecalcGroupProgress;

typedef struct SStreamRecalcNoDataGroups {
  int64_t              recalcId;
  uint64_t             generation;
  SStreamProgressRange requestedRange;
  SArray              *pGroups;
} SStreamRecalcNoDataGroups;

typedef enum EStreamRecalcAttemptStatus {
  STREAM_RECALC_ATTEMPT_PREPARED = 0,
  STREAM_RECALC_ATTEMPT_RUNNING,
  STREAM_RECALC_ATTEMPT_DRAINING_FAILED,
  STREAM_RECALC_ATTEMPT_BACKOFF,  // Reserved for compatibility with older enum values.
  STREAM_RECALC_ATTEMPT_STATUS_EXHAUSTED,
  STREAM_RECALC_ATTEMPT_SUCCEEDED,
} EStreamRecalcAttemptStatus;

typedef struct SStreamRecalcRetiredAttempt {
  uint64_t                            chainId;
  uint32_t                            executionOrdinal;
  uint32_t                            issuedSteps;
  struct SStreamRecalcRetiredAttempt *pNext;
} SStreamRecalcRetiredAttempt;

struct SStreamRecalcAttemptState {
  uint64_t                     chainId;
  uint32_t                     executionOrdinal;
  EStreamRecalcAttemptStatus   status;
  int32_t                      firstErrorCode;
  bool                         registrationClosed;
  bool                         limitProgressToScan;
  int64_t                      gid;
  SStreamProgressRange         scanRange;
  SStreamProgressRange         calcRange;
  SArray                      *pContributors;
  SArray                      *pSteps;
  size_t                       contributorCapacity;
  SStreamRecalcRetiredAttempt *pRetired;
  SStreamRecalcAttemptState   *pNext;
};

typedef struct SStreamRecalcJob {
  int64_t              recalcId;
  uint64_t             generation;
  SStreamProgressRange requestedRange;
  SArray              *pGroups;
  SSHashObj           *pGroupIndex;
  SStreamWideUInt      totalWork;
  SStreamWideUInt      completedWork;
  int32_t              progressTenths;
  EStreamRecalcStatus  status;
  int64_t              terminalAtMs;
  uint64_t             terminalAttemptChainId;
  int32_t              terminalErrorCode;
  bool                 terminalDebugEmitted;
} SStreamRecalcJob;

typedef struct SStreamRecalcStep {
  uint64_t                   stepId;
  int64_t                    gid;
  SStreamProgressRange       stepRange;
  SArray                    *pContributors;
  SSHashObj                 *pReaderTokenStates;
  SSHashObj                 *pRunnerTokenStates;
  size_t                     pendingReaders;
  size_t                     pendingRunners;
  bool                       triggerDone;
  int32_t                    declaredPendingCalcParamCount;
  int32_t                    pendingCalcParamCount;
  bool                       committed;
  bool                       failed;
  SStreamRecalcAttemptState *pAttempt;
  uint32_t                   attemptExecutionOrdinal;
} SStreamRecalcStep;

struct SStreamRecalcTracker {
  SRWLatch                     lock;
  SHashObj                    *pJobs;
  SHashObj                    *pSteps;
  int64_t                      terminalJobIds[STREAM_RECALC_MAX_TERMINAL_JOBS];
  uint32_t                     terminalJobStart;
  uint32_t                     terminalJobCount;
  uint64_t                     nextJobGeneration;
  uint64_t                     nextStepId;
  uint64_t                     nextChainId;
  SStreamRecalcAttemptState   *pAttempts;
  SSHashObj                   *pAttemptIndex;
  SStreamRecalcRetiredAttempt *pRetiredAttempts[STREAM_RECALC_RETIRED_BUCKET_COUNT];
  int64_t                      activeJobCount;
  bool                         historyInitialized;
  bool                         historyEnabled;
  bool                         historyCheckpointFinished;
  SStreamProgressRange         historyRange;
  TSKEY                        historyProgressStart;
  TSKEY                        historyCommittedThrough;
  bool                         historyTerminalBarrierDone;
  int32_t                      historyProgressPct;
};

static bool stRangeEquals(SStreamProgressRange lhs, SStreamProgressRange rhs) {
  return lhs.start == rhs.start && lhs.end == rhs.end;
}

static uint64_t stRangeLength(SStreamProgressRange range) {
  if (range.end <= range.start) return 0;
  return (uint64_t)range.end - (uint64_t)range.start;
}

static void stWideAdd(SStreamWideUInt *pValue, uint64_t delta) {
  uint64_t previous = pValue->lo;
  pValue->lo += delta;
  if (pValue->lo < previous) ++pValue->hi;
}

static bool stWideIsZero(SStreamWideUInt value) { return value.hi == 0 && value.lo == 0; }

static void stWideSubtract(SStreamWideUInt *pValue, uint64_t delta) {
  if (pValue->lo < delta) --pValue->hi;
  pValue->lo -= delta;
}

static int32_t stWideCompare(SStreamWideUInt lhs, SStreamWideUInt rhs) {
  if (lhs.hi != rhs.hi) return lhs.hi < rhs.hi ? -1 : 1;
  if (lhs.lo == rhs.lo) return 0;
  return lhs.lo < rhs.lo ? -1 : 1;
}

#if defined(__SIZEOF_INT128__) && !defined(STREAM_RECALC_FORCE_WIDE_FALLBACK)
static int32_t stWideRatio(SStreamWideUInt completed, SStreamWideUInt total, uint32_t scale) {
  unsigned __int128 completedValue = ((unsigned __int128)completed.hi << 64) | completed.lo;
  unsigned __int128 totalValue = ((unsigned __int128)total.hi << 64) | total.lo;
  unsigned __int128 quotient = totalValue / scale;
  uint32_t          remainder = (uint32_t)(totalValue % scale);
  uint32_t          low = 0, high = scale;
  while (low < high) {
    uint32_t units = low + (high - low + 1) / 2;
    unsigned __int128 threshold = quotient * units + (remainder * units + scale - 1) / scale;
    if (completedValue >= threshold) {
      low = units;
    } else {
      high = units - 1;
    }
  }
  return low;
}
#else
static SStreamWideUInt stWideMultiplySmall(SStreamWideUInt value, uint32_t multiplier) {
  uint64_t lowProduct = (value.lo & UINT32_MAX) * multiplier;
  uint64_t highProduct = (value.lo >> 32) * multiplier;
  uint64_t shiftedHigh = highProduct << 32;
  uint64_t low = lowProduct + shiftedHigh;
  uint64_t carry = (highProduct >> 32) + (low < lowProduct ? 1 : 0);
  return (SStreamWideUInt){.hi = value.hi * multiplier + carry, .lo = low};
}

static SStreamWideUInt stWideDivideSmall(SStreamWideUInt value, uint32_t divisor, uint32_t *pRemainder) {
  SStreamWideUInt quotient = {.hi = value.hi / divisor};
  uint32_t        remainder = (uint32_t)(value.hi % divisor);
  for (int32_t bit = 63; bit >= 0; --bit) {
    remainder = remainder * 2 + (uint32_t)((value.lo >> bit) & 1);
    if (remainder >= divisor) {
      remainder -= divisor;
      quotient.lo |= (uint64_t)1 << bit;
    }
  }
  *pRemainder = remainder;
  return quotient;
}

static int32_t stWideRatio(SStreamWideUInt completed, SStreamWideUInt total, uint32_t scale) {
  uint32_t        remainder = 0;
  SStreamWideUInt quotient = stWideDivideSmall(total, scale, &remainder);
  uint32_t        low = 0, high = scale;
  while (low < high) {
    uint32_t units = low + (high - low + 1) / 2;
    SStreamWideUInt threshold = stWideMultiplySmall(quotient, units);
    stWideAdd(&threshold, (remainder * units + scale - 1) / scale);
    if (stWideCompare(completed, threshold) >= 0) {
      low = units;
    } else {
      high = units - 1;
    }
  }
  return low;
}
#endif

static bool stRecalcStatusCanTransition(EStreamRecalcStatus from, EStreamRecalcStatus to) {
  return (from == STREAM_RECALC_STATUS_PENDING &&
          (to == STREAM_RECALC_STATUS_RUNNING || to == STREAM_RECALC_STATUS_FAILED)) ||
         (from == STREAM_RECALC_STATUS_RUNNING &&
          (to == STREAM_RECALC_STATUS_FINISHED || to == STREAM_RECALC_STATUS_FAILED));
}

static int32_t stAddPendingToken(SSHashObj **states, size_t *pending, uint64_t token) {
  if (*states == NULL) {
    *states = tSimpleHashInit(16, taosGetDefaultHashFunction(TSDB_DATA_TYPE_UBIGINT));
    if (*states == NULL) return terrno;
  }
  const bool completed = false;
  int32_t code = tSimpleHashPut(*states, &token, sizeof(token), &completed, sizeof(completed));
  if (code == TSDB_CODE_SUCCESS) ++*pending;
  return code;
}

static SStreamRecalcJob *stGetJob(SStreamRecalcTracker *pTracker, int64_t recalcId) {
  SStreamRecalcJob **ppJob = taosHashGet(pTracker->pJobs, &recalcId, sizeof(recalcId));
  return ppJob == NULL ? NULL : *ppJob;
}

static SStreamRecalcAttemptState *stGetAttempt(const SStreamRecalcTracker *pTracker, uint64_t chainId) {
  SStreamRecalcAttemptState **entry = tSimpleHashGet(pTracker->pAttemptIndex, &chainId, sizeof(chainId));
  return entry == NULL ? NULL : *entry;
}

static uint32_t stRecalcRetiredBucket(uint64_t id) { return (uint32_t)(id % STREAM_RECALC_RETIRED_BUCKET_COUNT); }

static const SStreamRecalcRetiredAttempt *stGetRetiredAttempt(const SStreamRecalcTracker *pTracker, uint64_t chainId) {
  const SStreamRecalcRetiredAttempt *pRetired = pTracker->pRetiredAttempts[stRecalcRetiredBucket(chainId)];
  while (pRetired != NULL && pRetired->chainId != chainId) {
    pRetired = pRetired->pNext;
  }
  return pRetired;
}

static uint64_t stMakeAttemptStepId(uint64_t chainId, uint32_t sequence) {
  return STREAM_RECALC_ATTEMPT_STEP_TAG | (chainId << STREAM_RECALC_STEP_SEQUENCE_BITS) | sequence;
}

static bool stAttemptStepWasIssued(const SStreamRecalcRetiredAttempt *pRecord, uint32_t ordinal, uint64_t stepId) {
  const uint32_t sequence = stepId & STREAM_RECALC_STEP_MAX_SEQUENCE;
  return pRecord != NULL && ordinal == pRecord->executionOrdinal && sequence != 0 &&
         sequence <= pRecord->issuedSteps && stepId == stMakeAttemptStepId(pRecord->chainId, sequence);
}

static bool stRecalcAttemptMatches(const SStreamRecalcAttemptState *pAttempt, SStreamRecalcAttemptRef ref) {
  return pAttempt != NULL && pAttempt->chainId == ref.chainId && pAttempt->executionOrdinal == ref.executionOrdinal;
}

static bool stAttemptContributesToJob(const SStreamRecalcAttemptState *pAttempt, const SStreamRecalcJob *pJob) {
  for (size_t i = 0; i < taosArrayGetSize(pAttempt->pContributors); ++i) {
    const SStreamRecalcContributor *pContributor = taosArrayGet(pAttempt->pContributors, i);
    if (pContributor->recalcId == pJob->recalcId && pContributor->jobToken == pJob->generation &&
        stRangeEquals(pContributor->requestedRange, pJob->requestedRange)) {
      return true;
    }
  }
  return false;
}

static bool stJobAllRequiredChainsSucceeded(const SStreamRecalcTracker *pTracker, const SStreamRecalcJob *pJob) {
  const SStreamRecalcAttemptState *pAttempt = pTracker->pAttempts;
  while (pAttempt != NULL) {
    if (stAttemptContributesToJob(pAttempt, pJob) && pAttempt->status != STREAM_RECALC_ATTEMPT_SUCCEEDED) {
      return false;
    }
    pAttempt = pAttempt->pNext;
  }
  return true;
}

static void stDestroyJob(SStreamRecalcJob *pJob);

static void stRetainTerminalJob(SStreamRecalcTracker *pTracker, int64_t recalcId) {
  if (pTracker->terminalJobCount < STREAM_RECALC_MAX_TERMINAL_JOBS) {
    uint32_t index = (pTracker->terminalJobStart + pTracker->terminalJobCount) % STREAM_RECALC_MAX_TERMINAL_JOBS;
    pTracker->terminalJobIds[index] = recalcId;
    ++pTracker->terminalJobCount;
    return;
  }

  int64_t           evictedId = pTracker->terminalJobIds[pTracker->terminalJobStart];
  SStreamRecalcJob *pEvicted = stGetJob(pTracker, evictedId);
  if (pEvicted == NULL || taosHashRemove(pTracker->pJobs, &evictedId, sizeof(evictedId)) != TSDB_CODE_SUCCESS) return;
  stDestroyJob(pEvicted);
  pTracker->terminalJobIds[pTracker->terminalJobStart] = recalcId;
  pTracker->terminalJobStart = (pTracker->terminalJobStart + 1) % STREAM_RECALC_MAX_TERMINAL_JOBS;
}

static void stRecordJobTerminal(SStreamRecalcTracker *pTracker, SStreamRecalcJob *pJob) {
  pJob->terminalAtMs = taosGetTimestampMs();
  if (pTracker->activeJobCount > 0) --pTracker->activeJobCount;
  stRetainTerminalJob(pTracker, pJob->recalcId);
}

static SStreamRecalcStep *stGetStep(SStreamRecalcTracker *pTracker, uint64_t stepId) {
  SStreamRecalcStep **ppStep = taosHashGet(pTracker->pSteps, &stepId, sizeof(stepId));
  return ppStep == NULL ? NULL : *ppStep;
}

static int32_t stMissingStepCode(const SStreamRecalcTracker *pTracker, uint64_t stepId) {
  if (stepId & STREAM_RECALC_ATTEMPT_STEP_TAG) {
    const uint64_t chainId = (stepId & ~STREAM_RECALC_ATTEMPT_STEP_TAG) >> STREAM_RECALC_STEP_SEQUENCE_BITS;
    const SStreamRecalcAttemptState *pAttempt = stGetAttempt(pTracker, chainId);
    const SStreamRecalcRetiredAttempt *pRecord =
        pAttempt == NULL ? stGetRetiredAttempt(pTracker, chainId) : pAttempt->pRetired;
    return pRecord != NULL && stAttemptStepWasIssued(pRecord, pRecord->executionOrdinal, stepId)
               ? TSDB_CODE_SUCCESS
               : TSDB_CODE_NOT_FOUND;
  }
  return stepId != 0 && stepId < pTracker->nextStepId ? TSDB_CODE_SUCCESS : TSDB_CODE_NOT_FOUND;
}

static SStreamRecalcGroupProgress *stGetGroupProgress(SStreamRecalcJob *pJob, int64_t gid) {
  if (pJob->pGroupIndex == NULL) return NULL;
  size_t *pIndex = tSimpleHashGet(pJob->pGroupIndex, &gid, sizeof(gid));
  return pIndex == NULL ? NULL : taosArrayGet(pJob->pGroups, *pIndex);
}

static void stUpdateGroupProgress(SStreamRecalcJob *pJob, SStreamRecalcGroupProgress *pGroup, TSKEY through, TSKEY end) {
  const TSKEY start = pGroup->progressStart;
  const TSKEY oldThrough = TMIN(pGroup->committedThrough, pGroup->progressEnd);
  const TSKEY newThrough = TMIN(through, end);
  if (end > pGroup->progressEnd) {
    stWideAdd(&pJob->totalWork, stRangeLength((SStreamProgressRange){pGroup->progressEnd, end}));
  } else {
    stWideSubtract(&pJob->totalWork, stRangeLength((SStreamProgressRange){end, pGroup->progressEnd}));
  }
  if (newThrough > oldThrough) {
    stWideAdd(&pJob->completedWork, stRangeLength((SStreamProgressRange){TMAX(start, oldThrough), newThrough}));
  } else {
    stWideSubtract(&pJob->completedWork, stRangeLength((SStreamProgressRange){TMAX(start, newThrough), oldThrough}));
  }
  pGroup->committedThrough = through;
  pGroup->progressEnd = end;
}

static void stRefreshJobProgress(SStreamRecalcTracker *pTracker, SStreamRecalcJob *pJob) {
  if (pJob->status != STREAM_RECALC_STATUS_RUNNING) return;
  int32_t progress = 0;
  if (stWideCompare(pJob->completedWork, pJob->totalWork) == 0 && stJobAllRequiredChainsSucceeded(pTracker, pJob)) {
    progress = STREAM_RECALC_PROGRESS_FULL;
    pJob->status = STREAM_RECALC_STATUS_FINISHED;
    stRecordJobTerminal(pTracker, pJob);
  } else if (!stWideIsZero(pJob->totalWork)) {
    int32_t halfTenths = stWideRatio(pJob->completedWork, pJob->totalWork, 2 * STREAM_RECALC_PROGRESS_FULL);
    progress = TMIN((halfTenths + 1) / 2, STREAM_RECALC_PROGRESS_FULL - 1);
  }
  if (progress > pJob->progressTenths) {
    pJob->progressTenths = progress;
    uDebug("recalc progress advanced, recalcId:%" PRIx64 ", progressTenths:%d, status:%d",
           pJob->recalcId, progress, pJob->status);
  }
}

static void stAdvanceJob(SStreamRecalcTracker *pTracker, SStreamRecalcJob *pJob, int64_t gid,
                         SStreamProgressRange stepRange, SStreamProgressRange contributorRange) {
  if (pJob->status == STREAM_RECALC_STATUS_FINISHED || pJob->status == STREAM_RECALC_STATUS_FAILED) return;
  if (pJob->status == STREAM_RECALC_STATUS_PENDING &&
      stRecalcStatusCanTransition(pJob->status, STREAM_RECALC_STATUS_RUNNING)) {
    pJob->status = STREAM_RECALC_STATUS_RUNNING;
  }

  SStreamRecalcGroupProgress *pGroup = stGetGroupProgress(pJob, gid);
  if (pGroup == NULL) return;

  TSKEY intersectionStart = stepRange.start > contributorRange.start ? stepRange.start : contributorRange.start;
  if (intersectionStart < pJob->requestedRange.start) intersectionStart = pJob->requestedRange.start;
  TSKEY intersectionEnd = stepRange.end < contributorRange.end ? stepRange.end : contributorRange.end;
  if (intersectionEnd > pJob->requestedRange.end) intersectionEnd = pJob->requestedRange.end;
  if (intersectionEnd > intersectionStart && intersectionStart <= pGroup->committedThrough &&
      intersectionEnd > pGroup->committedThrough) {
    stUpdateGroupProgress(pJob, pGroup, intersectionEnd, pGroup->progressEnd);
  }
  stRefreshJobProgress(pTracker, pJob);
}

static bool stStepCanCommit(const SStreamRecalcStep *pStep) {
  return pStep->triggerDone && pStep->pendingCalcParamCount == 0 &&
         pStep->pendingReaders == 0 && pStep->pendingRunners == 0;
}

static void stDestroyStep(SStreamRecalcStep *pStep);

static void stUnlinkAttemptStep(SStreamRecalcStep *pStep) {
  if (pStep->pAttempt == NULL) return;
  for (size_t i = 0; i < taosArrayGetSize(pStep->pAttempt->pSteps); ++i) {
    SStreamRecalcStep *pCurrent = *(SStreamRecalcStep **)taosArrayGet(pStep->pAttempt->pSteps, i);
    if (pCurrent == pStep) {
      taosArrayRemove(pStep->pAttempt->pSteps, i);
      return;
    }
  }
}

static void stRetireStep(SStreamRecalcTracker *pTracker, SStreamRecalcStep *pStep) {
  if (taosHashRemove(pTracker->pSteps, &pStep->stepId, sizeof(pStep->stepId)) == TSDB_CODE_SUCCESS) {
    stUnlinkAttemptStep(pStep);
    stDestroyStep(pStep);
  }
}

static void stCommitStep(SStreamRecalcTracker *pTracker, SStreamRecalcStep *pStep) {
  if (pStep->committed || pStep->failed || !stStepCanCommit(pStep)) return;
  if (pStep->pAttempt != NULL && (pStep->pAttempt->status != STREAM_RECALC_ATTEMPT_RUNNING ||
                                  pStep->attemptExecutionOrdinal != pStep->pAttempt->executionOrdinal)) {
    return;
  }
  pStep->committed = true;
  if (pStep->pReaderTokenStates != NULL || pStep->pRunnerTokenStates != NULL) {
    uDebug("Committed stream progress step, stepId:%" PRIu64 ", readerRequests:%d, runnerRequests:%d",
           pStep->stepId, tSimpleHashGetSize(pStep->pReaderTokenStates), tSimpleHashGetSize(pStep->pRunnerTokenStates));
  }
  for (size_t i = 0; i < taosArrayGetSize(pStep->pContributors); ++i) {
    const SStreamRecalcContributor *pContributor = taosArrayGet(pStep->pContributors, i);
    SStreamRecalcJob               *pJob = stGetJob(pTracker, pContributor->recalcId);
    if (pJob != NULL && pJob->generation == pContributor->jobToken) {
      stAdvanceJob(pTracker, pJob, pStep->gid, pStep->stepRange, pContributor->requestedRange);
    }
  }
  stRetireStep(pTracker, pStep);
}

static void stDestroyJob(SStreamRecalcJob *pJob) {
  if (pJob == NULL) return;
  tSimpleHashCleanup(pJob->pGroupIndex);
  taosArrayDestroy(pJob->pGroups);
  taosMemoryFree(pJob);
}

static void stDestroyStep(SStreamRecalcStep *pStep) {
  if (pStep == NULL) return;
  taosArrayDestroy(pStep->pContributors);
  tSimpleHashCleanup(pStep->pReaderTokenStates);
  tSimpleHashCleanup(pStep->pRunnerTokenStates);
  taosMemoryFree(pStep);
}

static void stDestroyAttempt(SStreamRecalcAttemptState *pAttempt) {
  if (pAttempt == NULL) return;
  taosArrayDestroy(pAttempt->pContributors);
  taosArrayDestroy(pAttempt->pSteps);
  taosMemoryFree(pAttempt->pRetired);
  taosMemoryFree(pAttempt);
}

static bool stRecalcAttemptIsTerminal(const SStreamRecalcAttemptState *pAttempt) {
  return pAttempt->status == STREAM_RECALC_ATTEMPT_STATUS_EXHAUSTED ||
         pAttempt->status == STREAM_RECALC_ATTEMPT_SUCCEEDED;
}

static void stRetainRetiredAttemptLocked(SStreamRecalcTracker *pTracker, SStreamRecalcAttemptState *pAttempt) {
  SStreamRecalcRetiredAttempt *pRetired = pAttempt->pRetired;
  pRetired->executionOrdinal = pAttempt->executionOrdinal;
  uint32_t bucket = stRecalcRetiredBucket(pRetired->chainId);
  pRetired->pNext = pTracker->pRetiredAttempts[bucket];
  pTracker->pRetiredAttempts[bucket] = pRetired;
  pAttempt->pRetired = NULL;
}

static void stCompactTerminalAttemptsLocked(SStreamRecalcTracker *pTracker) {
  SStreamRecalcAttemptState **ppAttempt = &pTracker->pAttempts;
  while (*ppAttempt != NULL) {
    SStreamRecalcAttemptState *pAttempt = *ppAttempt;
    if (!stRecalcAttemptIsTerminal(pAttempt)) {
      ppAttempt = &pAttempt->pNext;
      continue;
    }
    *ppAttempt = pAttempt->pNext;
    TAOS_UNUSED(tSimpleHashRemove(pTracker->pAttemptIndex, &pAttempt->chainId, sizeof(pAttempt->chainId)));
    stRetainRetiredAttemptLocked(pTracker, pAttempt);
    stDestroyAttempt(pAttempt);
  }
}

static void stDestroyAttempts(SStreamRecalcAttemptState *pAttempt) {
  while (pAttempt != NULL) {
    SStreamRecalcAttemptState *pNext = pAttempt->pNext;
    stDestroyAttempt(pAttempt);
    pAttempt = pNext;
  }
}

static void stDestroyRetiredMetadata(SStreamRecalcTracker *pTracker) {
  for (uint32_t bucket = 0; bucket < STREAM_RECALC_RETIRED_BUCKET_COUNT; ++bucket) {
    SStreamRecalcRetiredAttempt *pAttempt = pTracker->pRetiredAttempts[bucket];
    while (pAttempt != NULL) {
      SStreamRecalcRetiredAttempt *pNext = pAttempt->pNext;
      taosMemoryFree(pAttempt);
      pAttempt = pNext;
    }
  }
}

static void stDestroyJobs(SHashObj *pJobs) {
  SStreamRecalcJob **ppJob = taosHashIterate(pJobs, NULL);
  while (ppJob != NULL) {
    stDestroyJob(*ppJob);
    ppJob = taosHashIterate(pJobs, ppJob);
  }
}

static void stDestroySteps(SHashObj *pSteps) {
  SStreamRecalcStep **ppStep = taosHashIterate(pSteps, NULL);
  while (ppStep != NULL) {
    stDestroyStep(*ppStep);
    ppStep = taosHashIterate(pSteps, ppStep);
  }
}

int32_t stRecalcTrackerCreate(SStreamRecalcTracker **ppTracker) {
  if (ppTracker == NULL) return TSDB_CODE_INVALID_PARA;
  *ppTracker = taosMemoryCalloc(1, sizeof(**ppTracker));
  if (*ppTracker == NULL) return terrno;

  taosInitRWLatch(&(*ppTracker)->lock);
  (*ppTracker)->pJobs = taosHashInit(16, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT), false, HASH_NO_LOCK);
  (*ppTracker)->pSteps = taosHashInit(16, taosGetDefaultHashFunction(TSDB_DATA_TYPE_UBIGINT), false, HASH_NO_LOCK);
  if ((*ppTracker)->pJobs == NULL || (*ppTracker)->pSteps == NULL) {
    int32_t code = terrno;
    taosHashCleanup((*ppTracker)->pJobs);
    taosHashCleanup((*ppTracker)->pSteps);
    taosMemoryFreeClear(*ppTracker);
    return code;
  }
  (*ppTracker)->nextJobGeneration = 1;
  (*ppTracker)->nextStepId = 1;
  (*ppTracker)->nextChainId = 1;
  return TSDB_CODE_SUCCESS;
}

void stRecalcTrackerDestroy(SStreamRecalcTracker **ppTracker) {
  if (ppTracker == NULL || *ppTracker == NULL) return;
  SStreamRecalcTracker *pTracker = *ppTracker;
  *ppTracker = NULL;
  stDestroyJobs(pTracker->pJobs);
  stDestroySteps(pTracker->pSteps);
  stDestroyAttempts(pTracker->pAttempts);
  tSimpleHashCleanup(pTracker->pAttemptIndex);
  stDestroyRetiredMetadata(pTracker);
  taosHashCleanup(pTracker->pJobs);
  taosHashCleanup(pTracker->pSteps);
  taosMemoryFree(pTracker);
}

int32_t stRecalcTrackerRegisterJob(SStreamRecalcTracker *pTracker, int64_t recalcId,
                                   SStreamProgressRange requestedRange, const SArray *pGroupIds) {
  if (pTracker == NULL || (pGroupIds != NULL && pGroupIds->elemSize != sizeof(int64_t))) {
    return TSDB_CODE_INVALID_PARA;
  }

  int32_t code = TSDB_CODE_SUCCESS;
  taosWLockLatch(&pTracker->lock);
  SStreamRecalcJob *pExisting = stGetJob(pTracker, recalcId);
  if (pExisting != NULL) {
    code = stRangeEquals(pExisting->requestedRange, requestedRange) ? TSDB_CODE_SUCCESS : TSDB_CODE_INVALID_MSG;
    taosWUnLockLatch(&pTracker->lock);
    return code;
  }
  if (pTracker->nextJobGeneration == UINT64_MAX) {
    code = TSDB_CODE_OUT_OF_RANGE;
    goto _exit;
  }

  SStreamRecalcJob *pJob = taosMemoryCalloc(1, sizeof(*pJob));
  if (pJob == NULL) {
    code = terrno;
    goto _exit;
  }
  pJob->recalcId = recalcId;
  pJob->generation = pTracker->nextJobGeneration;
  pJob->requestedRange = requestedRange;
  pJob->status = STREAM_RECALC_STATUS_PENDING;
  pJob->pGroups =
      taosArrayInit(pGroupIds == NULL ? 0 : taosArrayGetSize(pGroupIds), sizeof(SStreamRecalcGroupProgress));
  if (pJob->pGroups == NULL) {
    code = terrno;
    stDestroyJob(pJob);
    goto _exit;
  }

  if (pGroupIds != NULL) {
    size_t groupCount = taosArrayGetSize(pGroupIds);
    if (groupCount > 0) {
      pJob->pGroupIndex = tSimpleHashInit(groupCount, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT));
      if (pJob->pGroupIndex == NULL) {
        code = terrno;
        stDestroyJob(pJob);
        goto _exit;
      }
    }
    uint64_t groupWork = stRangeLength(requestedRange);
    for (size_t i = 0; i < groupCount; ++i) {
      const int64_t *pGid = taosArrayGet(pGroupIds, i);
      if (stGetGroupProgress(pJob, *pGid) != NULL) continue;
      SStreamRecalcGroupProgress group = {
          .committedThrough = requestedRange.start, .progressStart = requestedRange.start,
          .progressEnd = requestedRange.end};
      size_t index = taosArrayGetSize(pJob->pGroups);
      code = tSimpleHashPut(pJob->pGroupIndex, pGid, sizeof(*pGid), &index, sizeof(index));
      if (code != TSDB_CODE_SUCCESS) {
        stDestroyJob(pJob);
        goto _exit;
      }
      if (taosArrayPush(pJob->pGroups, &group) == NULL) {
        code = terrno;
        stDestroyJob(pJob);
        goto _exit;
      }
      stWideAdd(&pJob->totalWork, groupWork);
    }
  }
  if (stWideIsZero(pJob->totalWork)) {
    pJob->progressTenths = STREAM_RECALC_PROGRESS_FULL;
    pJob->status = STREAM_RECALC_STATUS_FINISHED;
    pJob->terminalAtMs = taosGetTimestampMs();
  }
  code = taosHashPut(pTracker->pJobs, &recalcId, sizeof(recalcId), &pJob, sizeof(pJob));
  if (code != TSDB_CODE_SUCCESS) {
    stDestroyJob(pJob);
  } else {
    ++pTracker->nextJobGeneration;
    if (pJob->status == STREAM_RECALC_STATUS_FINISHED) {
      stRetainTerminalJob(pTracker, recalcId);
    } else {
      ++pTracker->activeJobCount;
    }
  }

_exit:
  taosWUnLockLatch(&pTracker->lock);
  return code;
}

int32_t stRecalcTrackerMarkJobRunning(SStreamRecalcTracker *pTracker, int64_t recalcId) {
  if (pTracker == NULL) return TSDB_CODE_INVALID_PARA;
  int32_t code = TSDB_CODE_SUCCESS;
  taosWLockLatch(&pTracker->lock);
  SStreamRecalcJob *pJob = stGetJob(pTracker, recalcId);
  if (pJob == NULL) {
    code = TSDB_CODE_NOT_FOUND;
  } else if (pJob->status == STREAM_RECALC_STATUS_RUNNING) {
    code = TSDB_CODE_SUCCESS;
  } else if (stRecalcStatusCanTransition(pJob->status, STREAM_RECALC_STATUS_RUNNING)) {
    pJob->status = STREAM_RECALC_STATUS_RUNNING;
  } else {
    code = TSDB_CODE_INVALID_MSG;
  }
  taosWUnLockLatch(&pTracker->lock);
  return code;
}

int32_t stRecalcTrackerFailJob(SStreamRecalcTracker *pTracker, int64_t recalcId, int32_t errorCode) {
  if (pTracker == NULL || errorCode == TSDB_CODE_SUCCESS) return TSDB_CODE_INVALID_PARA;

  int32_t code = TSDB_CODE_SUCCESS;
  taosWLockLatch(&pTracker->lock);
  SStreamRecalcJob *pJob = stGetJob(pTracker, recalcId);
  if (pJob == NULL) {
    code = TSDB_CODE_NOT_FOUND;
  } else if (pJob->status == STREAM_RECALC_STATUS_FAILED) {
    code = TSDB_CODE_SUCCESS;
  } else if (pJob->status != STREAM_RECALC_STATUS_PENDING) {
    code = TSDB_CODE_INVALID_MSG;
  } else {
    pJob->status = STREAM_RECALC_STATUS_FAILED;
    stRecordJobTerminal(pTracker, pJob);
  }
  taosWUnLockLatch(&pTracker->lock);
  return code;
}

int32_t stRecalcContributorsAdd(SStreamRecalcTracker *pTracker, SArray **ppContributors, int64_t recalcId,
                                SStreamProgressRange requestedRange) {
  if (pTracker == NULL || ppContributors == NULL ||
      (*ppContributors != NULL && (*ppContributors)->elemSize != sizeof(SStreamRecalcContributor))) {
    return TSDB_CODE_INVALID_PARA;
  }

  int32_t code = TSDB_CODE_SUCCESS;
  taosRLockLatch(&pTracker->lock);
  SStreamRecalcJob *pJob = stGetJob(pTracker, recalcId);
  if (pJob == NULL || !stRangeEquals(pJob->requestedRange, requestedRange)) {
    code = TSDB_CODE_INVALID_MSG;
    goto _exit;
  }
  if (*ppContributors != NULL) {
    for (size_t i = 0; i < taosArrayGetSize(*ppContributors); ++i) {
      const SStreamRecalcContributor *pContributor = taosArrayGet(*ppContributors, i);
      if (pContributor->recalcId == recalcId && stRangeEquals(pContributor->requestedRange, requestedRange)) {
        code = pContributor->jobToken == pJob->generation ? TSDB_CODE_SUCCESS : TSDB_CODE_INVALID_MSG;
        goto _exit;
      }
    }
  }

  bool created = false;
  if (*ppContributors == NULL) {
    *ppContributors = taosArrayInit(1, sizeof(SStreamRecalcContributor));
    if (*ppContributors == NULL) {
      code = terrno;
      goto _exit;
    }
    created = true;
  }
  SStreamRecalcContributor contributor = {
      .recalcId = recalcId, .jobToken = pJob->generation, .requestedRange = requestedRange};
  if (taosArrayPush(*ppContributors, &contributor) == NULL) {
    code = terrno;
    if (created) {
      taosArrayDestroy(*ppContributors);
      *ppContributors = NULL;
    }
  }

_exit:
  taosRUnLockLatch(&pTracker->lock);
  return code;
}

int32_t stRecalcContributorsMerge(SArray **ppDst, const SArray *pSrc) {
  if (ppDst == NULL || (*ppDst != NULL && (*ppDst)->elemSize != sizeof(SStreamRecalcContributor)) ||
      (pSrc != NULL && pSrc->elemSize != sizeof(SStreamRecalcContributor))) {
    return TSDB_CODE_INVALID_PARA;
  }
  if (pSrc == NULL) return TSDB_CODE_SUCCESS;
  for (size_t i = 0; i < taosArrayGetSize(pSrc); ++i) {
    const SStreamRecalcContributor *pContributor = taosArrayGet(pSrc, i);
    bool                            duplicate = false;
    if (*ppDst != NULL) {
      for (size_t j = 0; j < taosArrayGetSize(*ppDst); ++j) {
        const SStreamRecalcContributor *pExisting = taosArrayGet(*ppDst, j);
        if (pExisting->recalcId == pContributor->recalcId &&
            stRangeEquals(pExisting->requestedRange, pContributor->requestedRange)) {
          if (pExisting->jobToken != pContributor->jobToken) return TSDB_CODE_INVALID_MSG;
          duplicate = true;
          break;
        }
      }
    }
    if (duplicate) continue;
    if (*ppDst == NULL) {
      *ppDst = taosArrayInit(taosArrayGetSize(pSrc), sizeof(SStreamRecalcContributor));
      if (*ppDst == NULL) return terrno;
    }
    if (taosArrayPush(*ppDst, pContributor) == NULL) return terrno;
  }
  return TSDB_CODE_SUCCESS;
}

int32_t stRecalcTrackerSetGroupDataRange(SStreamRecalcTracker *pTracker, int64_t gid, SStreamProgressRange range,
                                         const SArray *pContributors) {
  if (pTracker == NULL || (pContributors != NULL && pContributors->elemSize != sizeof(SStreamRecalcContributor))) {
    return TSDB_CODE_INVALID_PARA;
  }

  int32_t code = TSDB_CODE_SUCCESS;
  taosWLockLatch(&pTracker->lock);
  for (size_t i = 0; i < taosArrayGetSize(pContributors); ++i) {
    const SStreamRecalcContributor *pContributor = taosArrayGet(pContributors, i);
    SStreamRecalcJob               *pJob = stGetJob(pTracker, pContributor->recalcId);
    if (pJob == NULL || !stRangeEquals(pJob->requestedRange, pContributor->requestedRange) ||
        pJob->generation != pContributor->jobToken || stGetGroupProgress(pJob, gid) == NULL) {
      code = TSDB_CODE_INVALID_MSG;
      goto _exit;
    }
  }

  for (size_t i = 0; i < taosArrayGetSize(pContributors); ++i) {
    const SStreamRecalcContributor *pContributor = taosArrayGet(pContributors, i);
    SStreamRecalcJob               *pJob = stGetJob(pTracker, pContributor->recalcId);
    if (pJob->status == STREAM_RECALC_STATUS_PENDING) pJob->status = STREAM_RECALC_STATUS_RUNNING;
    if (pJob->status != STREAM_RECALC_STATUS_RUNNING) continue;
    SStreamRecalcGroupProgress *pGroup = stGetGroupProgress(pJob, gid);
    if (pGroup->committedThrough == pGroup->progressStart) {
      TSKEY end = TMAX(pGroup->progressStart, TMIN(range.end, pGroup->progressEnd));
      TSKEY start = TMIN(end, TMAX(range.start, pGroup->progressStart));
      stUpdateGroupProgress(pJob, pGroup, pGroup->committedThrough, end);
      stWideSubtract(&pJob->totalWork, stRangeLength((SStreamProgressRange){pGroup->progressStart, start}));
      pGroup->progressStart = pGroup->committedThrough = start;
      uDebug("recalc resolved data range, recalcId:%" PRIx64 ", gid:%" PRId64 ", range:[%" PRId64 ",%" PRId64 ")",
             pJob->recalcId, gid, start, end);
    }
    stRefreshJobProgress(pTracker, pJob);
  }

_exit:
  taosWUnLockLatch(&pTracker->lock);
  return code;
}

int32_t stRecalcTrackerConfirmGroupPrefix(SStreamRecalcTracker *pTracker, int64_t gid, TSKEY confirmedThrough,
                                          const SArray *pContributors) {
  return stRecalcTrackerSetGroupDataRange(pTracker, gid, (SStreamProgressRange){confirmedThrough, TSKEY_MAX},
                                          pContributors);
}

void stRecalcTrackerDestroyNoDataGroups(SStreamRecalcNoDataGroups **ppGroups) {
  if (ppGroups == NULL || *ppGroups == NULL) return;
  taosArrayDestroy((*ppGroups)->pGroups);
  taosMemoryFreeClear(*ppGroups);
}

int32_t stRecalcTrackerPrepareNoDataGroups(SStreamRecalcTracker *pTracker, int64_t recalcId,
                                           SStreamProgressRange requestedRange, const SArray *pGroupIds,
                                           SStreamRecalcNoDataGroups **ppGroups) {
  if (ppGroups == NULL) return TSDB_CODE_INVALID_PARA;
  *ppGroups = NULL;
  if (pTracker == NULL || (pGroupIds != NULL && pGroupIds->elemSize != sizeof(int64_t))) {
    return TSDB_CODE_INVALID_PARA;
  }
  if (pGroupIds == NULL || taosArrayGetSize(pGroupIds) == 0) return TSDB_CODE_SUCCESS;

  int32_t                    code = TSDB_CODE_SUCCESS;
  SStreamRecalcNoDataGroups *pGroups = NULL;
  taosWLockLatch(&pTracker->lock);
  SStreamRecalcJob *pJob = stGetJob(pTracker, recalcId);
  if (pJob == NULL || !stRangeEquals(pJob->requestedRange, requestedRange)) {
    code = TSDB_CODE_INVALID_MSG;
    goto _exit;
  }

  pGroups = taosMemoryCalloc(1, sizeof(*pGroups));
  if (pGroups == NULL) {
    code = terrno;
    goto _exit;
  }
  pGroups->pGroups = taosArrayInit(taosArrayGetSize(pGroupIds), sizeof(SStreamRecalcGroupProgress *));
  if (pGroups->pGroups == NULL) {
    code = terrno;
    goto _exit;
  }
  for (size_t i = 0; i < taosArrayGetSize(pGroupIds); ++i) {
    const int64_t *pGid = taosArrayGet(pGroupIds, i);
    SStreamRecalcGroupProgress *pGroup = stGetGroupProgress(pJob, *pGid);
    if (pGroup == NULL || taosArrayPush(pGroups->pGroups, &pGroup) == NULL) {
      code = pGroup == NULL ? TSDB_CODE_INVALID_MSG : terrno;
      goto _exit;
    }
  }

  pGroups->recalcId = recalcId;
  pGroups->generation = pJob->generation;
  pGroups->requestedRange = requestedRange;
  *ppGroups = pGroups;
  pGroups = NULL;

_exit:
  stRecalcTrackerDestroyNoDataGroups(&pGroups);
  taosWUnLockLatch(&pTracker->lock);
  return code;
}

int32_t stRecalcTrackerCommitNoDataGroups(SStreamRecalcTracker *pTracker, const SStreamRecalcNoDataGroups *pGroups) {
  if (pTracker == NULL) return TSDB_CODE_INVALID_PARA;
  if (pGroups == NULL) return TSDB_CODE_SUCCESS;

  int32_t code = TSDB_CODE_SUCCESS;
  taosWLockLatch(&pTracker->lock);
  SStreamRecalcJob *pJob = stGetJob(pTracker, pGroups->recalcId);
  if (pJob == NULL || pJob->generation != pGroups->generation ||
      !stRangeEquals(pJob->requestedRange, pGroups->requestedRange)) {
    code = TSDB_CODE_INVALID_MSG;
    goto _exit;
  }

  if (pJob->status == STREAM_RECALC_STATUS_PENDING &&
      stRecalcStatusCanTransition(pJob->status, STREAM_RECALC_STATUS_RUNNING)) {
    pJob->status = STREAM_RECALC_STATUS_RUNNING;
  }
  if (pJob->status == STREAM_RECALC_STATUS_RUNNING) {
    for (size_t i = 0; i < taosArrayGetSize(pGroups->pGroups); ++i) {
      SStreamRecalcGroupProgress **ppGroup = taosArrayGet(pGroups->pGroups, i);
      TSKEY end = pGroups->requestedRange.end == TSKEY_MAX ? pGroups->requestedRange.start : (*ppGroup)->progressEnd;
      stUpdateGroupProgress(pJob, *ppGroup, TMAX(end, (*ppGroup)->committedThrough), end);
    }
    stRefreshJobProgress(pTracker, pJob);
  }

_exit:
  taosWUnLockLatch(&pTracker->lock);
  return code;
}

int32_t stRecalcAttemptCreate(size_t contributorCapacity, SStreamRecalcAttemptState **ppAttempt) {
  if (ppAttempt == NULL) return TSDB_CODE_INVALID_PARA;
  *ppAttempt = NULL;
  if (contributorCapacity > UINT32_MAX) return TSDB_CODE_OUT_OF_RANGE;

  SStreamRecalcAttemptState *pAttempt = taosMemoryCalloc(1, sizeof(*pAttempt));
  if (pAttempt == NULL) return terrno;
  pAttempt->pRetired = taosMemoryCalloc(1, sizeof(*pAttempt->pRetired));
  pAttempt->pContributors = taosArrayInit(contributorCapacity, sizeof(SStreamRecalcContributor));
  pAttempt->pSteps = taosArrayInit(1, sizeof(SStreamRecalcStep *));
  if (pAttempt->pRetired == NULL || pAttempt->pContributors == NULL || pAttempt->pSteps == NULL) {
    int32_t code = terrno;
    stDestroyAttempt(pAttempt);
    return code;
  }
  pAttempt->status = STREAM_RECALC_ATTEMPT_PREPARED;
  pAttempt->contributorCapacity = contributorCapacity;
  *ppAttempt = pAttempt;
  return TSDB_CODE_SUCCESS;
}

void stRecalcAttemptLimitProgressToScan(SStreamRecalcAttemptState *pAttempt) {
  pAttempt->limitProgressToScan = true;
}

void stRecalcAttemptDestroy(SStreamRecalcAttemptState **ppAttempt) {
  if (ppAttempt == NULL || *ppAttempt == NULL) return;
  SStreamRecalcAttemptState *pAttempt = *ppAttempt;
  *ppAttempt = NULL;
  stDestroyAttempt(pAttempt);
}

static bool stContributorInAttempt(const SStreamRecalcAttemptState *pAttempt,
                                   const SStreamRecalcContributor  *pContributor) {
  for (size_t i = 0; i < taosArrayGetSize(pAttempt->pContributors); ++i) {
    const SStreamRecalcContributor *pExisting = taosArrayGet(pAttempt->pContributors, i);
    if (pExisting->recalcId == pContributor->recalcId && pExisting->jobToken == pContributor->jobToken &&
        stRangeEquals(pExisting->requestedRange, pContributor->requestedRange)) {
      return true;
    }
  }
  return false;
}

int32_t stRecalcTrackerActivateAttempt(SStreamRecalcTracker *pTracker, SStreamRecalcAttemptState **ppAttempt,
                                       int64_t gid, SStreamProgressRange scanRange, SStreamProgressRange calcRange,
                                       const SArray *pContributors, SStreamRecalcAttemptRef *pRef) {
  if (pRef != NULL) *pRef = (SStreamRecalcAttemptRef){0};
  if (pTracker == NULL || ppAttempt == NULL || *ppAttempt == NULL || pRef == NULL || pContributors == NULL ||
      pContributors->elemSize != sizeof(SStreamRecalcContributor)) {
    return TSDB_CODE_INVALID_PARA;
  }

  SStreamRecalcAttemptState *pAttempt = *ppAttempt;
  const size_t               contributorCount = taosArrayGetSize(pContributors);
  if (pAttempt->status != STREAM_RECALC_ATTEMPT_PREPARED || pAttempt->chainId != 0 ||
      taosArrayGetSize(pAttempt->pContributors) != 0 || taosArrayGetSize(pAttempt->pSteps) != 0 ||
      contributorCount > pAttempt->contributorCapacity) {
    return TSDB_CODE_INVALID_STATE;
  }

  int32_t code = TSDB_CODE_SUCCESS;
  taosWLockLatch(&pTracker->lock);
  if (pTracker->nextChainId > UINT32_MAX) {
    code = TSDB_CODE_OUT_OF_RANGE;
    goto _exit;
  }
  for (size_t i = 0; i < contributorCount; ++i) {
    const SStreamRecalcContributor *pContributor = taosArrayGet(pContributors, i);
    SStreamRecalcJob               *pJob = stGetJob(pTracker, pContributor->recalcId);
    if (pJob == NULL || pJob->generation != pContributor->jobToken ||
        !stRangeEquals(pJob->requestedRange, pContributor->requestedRange) || stGetGroupProgress(pJob, gid) == NULL) {
      code = TSDB_CODE_INVALID_MSG;
      goto _exit;
    }
    if (pJob->status == STREAM_RECALC_STATUS_FINISHED || pJob->status == STREAM_RECALC_STATUS_FAILED) {
      code = TSDB_CODE_INVALID_STATE;
      goto _exit;
    }
  }

  if (contributorCount > 0) {
    memcpy(pAttempt->pContributors->pData, pContributors->pData, contributorCount * sizeof(SStreamRecalcContributor));
    pAttempt->pContributors->size = contributorCount;
  }
  if (pTracker->pAttemptIndex == NULL) {
    pTracker->pAttemptIndex = tSimpleHashInit(16, taosGetDefaultHashFunction(TSDB_DATA_TYPE_UBIGINT));
    if (pTracker->pAttemptIndex == NULL) {
      code = terrno;
      goto _exit;
    }
  }
  pAttempt->chainId = pTracker->nextChainId;
  code = tSimpleHashPut(pTracker->pAttemptIndex, &pAttempt->chainId, sizeof(pAttempt->chainId), &pAttempt,
                        sizeof(pAttempt));
  if (code != TSDB_CODE_SUCCESS) goto _exit;
  ++pTracker->nextChainId;
  pAttempt->pRetired->chainId = pAttempt->chainId;
  pAttempt->executionOrdinal = 0;
  pAttempt->status = STREAM_RECALC_ATTEMPT_RUNNING;
  pAttempt->gid = gid;
  pAttempt->scanRange = scanRange;
  pAttempt->calcRange = calcRange;
  pAttempt->pNext = pTracker->pAttempts;
  pTracker->pAttempts = pAttempt;
  for (size_t i = 0; i < contributorCount; ++i) {
    const SStreamRecalcContributor *pContributor = taosArrayGet(pAttempt->pContributors, i);
    SStreamRecalcJob               *pJob = stGetJob(pTracker, pContributor->recalcId);
    if (pJob != NULL && stRecalcStatusCanTransition(pJob->status, STREAM_RECALC_STATUS_RUNNING)) {
      pJob->status = STREAM_RECALC_STATUS_RUNNING;
    }
    if (pJob != NULL && (pJob->requestedRange.end == TSKEY_MAX || pAttempt->limitProgressToScan)) {
      // Keep the original range for contributor identity and snapshots.
      // Retries reuse this attempt and its captured progress end.
      SStreamRecalcGroupProgress *pGroup = stGetGroupProgress(pJob, gid);
      TSKEY progressEnd = TMAX(pJob->requestedRange.start, TMIN(pJob->requestedRange.end, scanRange.end));
      stUpdateGroupProgress(pJob, pGroup, pGroup->committedThrough, progressEnd);
      stRefreshJobProgress(pTracker, pJob);
    }
  }
  *pRef = (SStreamRecalcAttemptRef){.chainId = pAttempt->chainId, .executionOrdinal = 0};
  *ppAttempt = NULL;

_exit:
  taosWUnLockLatch(&pTracker->lock);
  return code;
}

static int32_t stValidateStepContributorsLocked(SStreamRecalcTracker            *pTracker,
                                                const SStreamRecalcAttemptState *pAttempt, int64_t gid,
                                                const SArray *pContributors) {
  if (pContributors != NULL) {
    for (size_t i = 0; i < taosArrayGetSize(pContributors); ++i) {
      const SStreamRecalcContributor *pContributor = taosArrayGet(pContributors, i);
      SStreamRecalcJob               *pJob = stGetJob(pTracker, pContributor->recalcId);
      if (pJob == NULL || !stRangeEquals(pJob->requestedRange, pContributor->requestedRange) ||
          pJob->generation != pContributor->jobToken || stGetGroupProgress(pJob, gid) == NULL ||
          (pAttempt != NULL && !stContributorInAttempt(pAttempt, pContributor))) {
        return TSDB_CODE_INVALID_MSG;
      }
    }
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t stCreateStepLocked(SStreamRecalcTracker *pTracker, SStreamRecalcAttemptState *pAttempt, int64_t gid,
                                  SStreamProgressRange stepRange, const SArray *pContributors, uint64_t *pStepId) {
  uint64_t stepId = pTracker->nextStepId;
  if (pAttempt != NULL) {
    if (pAttempt->pRetired->issuedSteps == STREAM_RECALC_STEP_MAX_SEQUENCE) return TSDB_CODE_OUT_OF_RANGE;
    stepId = stMakeAttemptStepId(pAttempt->chainId, pAttempt->pRetired->issuedSteps + 1);
    int32_t code = taosArrayEnsureCap(pAttempt->pSteps, taosArrayGetSize(pAttempt->pSteps) + 1);
    if (code != TSDB_CODE_SUCCESS) return code;
  } else if (stepId >= STREAM_RECALC_ATTEMPT_STEP_TAG) {
    return TSDB_CODE_OUT_OF_RANGE;
  }

  SStreamRecalcStep *pStep = taosMemoryCalloc(1, sizeof(*pStep));
  if (pStep == NULL) return terrno;
  pStep->stepId = stepId;
  pStep->gid = gid;
  pStep->stepRange = stepRange;
  pStep->pAttempt = pAttempt;
  pStep->attemptExecutionOrdinal = pAttempt == NULL ? 0 : pAttempt->executionOrdinal;
  pStep->pContributors =
      pContributors == NULL ? taosArrayInit(0, sizeof(SStreamRecalcContributor)) : taosArrayDup(pContributors, NULL);
  if (pStep->pContributors == NULL) {
    int32_t code = terrno;
    stDestroyStep(pStep);
    return code;
  }
  int32_t code = taosHashPut(pTracker->pSteps, &pStep->stepId, sizeof(pStep->stepId), &pStep, sizeof(pStep));
  if (code != TSDB_CODE_SUCCESS) {
    stDestroyStep(pStep);
    return code;
  }
  if (pAttempt != NULL && taosArrayPush(pAttempt->pSteps, &pStep) == NULL) {
    code = terrno;
    if (taosHashRemove(pTracker->pSteps, &pStep->stepId, sizeof(pStep->stepId)) == TSDB_CODE_SUCCESS) {
      stDestroyStep(pStep);
    }
    return code;
  }
  if (pAttempt != NULL) {
    ++pAttempt->pRetired->issuedSteps;
    uTrace("registered recalc step, chainId:%" PRIu64 ", ordinal:%u, stepId:%" PRIu64,
           pAttempt->chainId, pAttempt->executionOrdinal, stepId);
  } else {
    ++pTracker->nextStepId;
  }
  *pStepId = stepId;
  for (size_t i = 0; i < taosArrayGetSize(pStep->pContributors); ++i) {
    const SStreamRecalcContributor *pContributor = taosArrayGet(pStep->pContributors, i);
    SStreamRecalcJob               *pJob = stGetJob(pTracker, pContributor->recalcId);
    if (pJob != NULL && stRecalcStatusCanTransition(pJob->status, STREAM_RECALC_STATUS_RUNNING)) {
      pJob->status = STREAM_RECALC_STATUS_RUNNING;
    }
  }
  return TSDB_CODE_SUCCESS;
}

int32_t stRecalcTrackerBeginStep(SStreamRecalcTracker *pTracker, int64_t gid, SStreamProgressRange stepRange,
                                 const SArray *pContributors, uint64_t *pStepId) {
  if (pStepId != NULL) *pStepId = 0;
  if (pTracker == NULL || pStepId == NULL ||
      (pContributors != NULL && pContributors->elemSize != sizeof(SStreamRecalcContributor))) {
    return TSDB_CODE_INVALID_PARA;
  }

  taosWLockLatch(&pTracker->lock);
  int32_t code = stValidateStepContributorsLocked(pTracker, NULL, gid, pContributors);
  if (code == TSDB_CODE_SUCCESS) {
    code = stCreateStepLocked(pTracker, NULL, gid, stepRange, pContributors, pStepId);
  }
  taosWUnLockLatch(&pTracker->lock);
  return code;
}

int32_t stRecalcTrackerAddReader(SStreamRecalcTracker *pTracker, uint64_t stepId, uint64_t requestToken) {
  if (pTracker == NULL || requestToken == 0) return TSDB_CODE_INVALID_PARA;
  int32_t code = TSDB_CODE_SUCCESS;
  taosWLockLatch(&pTracker->lock);
  SStreamRecalcStep *pStep = stGetStep(pTracker, stepId);
  if (pStep == NULL) {
    code = TSDB_CODE_NOT_FOUND;
  } else if (pStep->pAttempt != NULL) {
    code = TSDB_CODE_INVALID_STATE;
  } else if (pStep->triggerDone || pStep->committed || pStep->failed) {
    code = TSDB_CODE_INVALID_MSG;
  } else if (tSimpleHashGet(pStep->pReaderTokenStates, &requestToken, sizeof(requestToken)) == NULL) {
    code = stAddPendingToken(&pStep->pReaderTokenStates, &pStep->pendingReaders, requestToken);
  }
  taosWUnLockLatch(&pTracker->lock);
  return code;
}

int32_t stRecalcTrackerCompleteReader(SStreamRecalcTracker *pTracker, uint64_t stepId, uint64_t requestToken) {
  if (pTracker == NULL || requestToken == 0) return TSDB_CODE_INVALID_PARA;
  int32_t code = TSDB_CODE_SUCCESS;
  taosWLockLatch(&pTracker->lock);
  SStreamRecalcStep *pStep = stGetStep(pTracker, stepId);
  if (pStep == NULL) {
    code = stMissingStepCode(pTracker, stepId);
  } else if (pStep->pAttempt != NULL) {
    code = TSDB_CODE_INVALID_STATE;
  } else {
    bool *completed = pStep->pReaderTokenStates == NULL
                          ? NULL
                          : tSimpleHashGet(pStep->pReaderTokenStates, &requestToken, sizeof(requestToken));
    if (completed == NULL) {
      code = TSDB_CODE_INVALID_MSG;
    } else if (!*completed) {
      *completed = true;
      --pStep->pendingReaders;
      stCommitStep(pTracker, pStep);
    }
  }
  taosWUnLockLatch(&pTracker->lock);
  return code;
}

int32_t stRecalcTrackerSetTriggerDone(SStreamRecalcTracker *pTracker, uint64_t stepId, int32_t pendingCalcParamCount) {
  if (pTracker == NULL || pendingCalcParamCount < 0) return TSDB_CODE_INVALID_PARA;
  int32_t code = TSDB_CODE_SUCCESS;
  taosWLockLatch(&pTracker->lock);
  SStreamRecalcStep *pStep = stGetStep(pTracker, stepId);
  if (pStep == NULL) {
    code = stMissingStepCode(pTracker, stepId);
  } else if (pStep->pAttempt != NULL) {
    code = TSDB_CODE_INVALID_STATE;
  } else if (pStep->triggerDone) {
    code = pStep->declaredPendingCalcParamCount == pendingCalcParamCount ? TSDB_CODE_SUCCESS : TSDB_CODE_INVALID_MSG;
  } else if (pStep->failed) {
    code = TSDB_CODE_INVALID_MSG;
  } else {
    pStep->triggerDone = true;
    pStep->declaredPendingCalcParamCount = pendingCalcParamCount;
    pStep->pendingCalcParamCount = pendingCalcParamCount;
    stCommitStep(pTracker, pStep);
  }
  taosWUnLockLatch(&pTracker->lock);
  return code;
}

int32_t stRecalcTrackerAddRunner(SStreamRecalcTracker *pTracker, uint64_t stepId, uint64_t requestToken) {
  if (pTracker == NULL || requestToken == 0) return TSDB_CODE_INVALID_PARA;
  int32_t code = TSDB_CODE_SUCCESS;
  taosWLockLatch(&pTracker->lock);
  SStreamRecalcStep *pStep = stGetStep(pTracker, stepId);
  if (pStep == NULL) {
    code = stMissingStepCode(pTracker, stepId);
  } else if (pStep->pAttempt != NULL) {
    code = TSDB_CODE_INVALID_STATE;
  } else if (tSimpleHashGet(pStep->pRunnerTokenStates, &requestToken, sizeof(requestToken)) != NULL) {
    code = TSDB_CODE_SUCCESS;
  } else if (pStep->committed || pStep->failed) {
    code = TSDB_CODE_INVALID_MSG;
  } else if (pStep->triggerDone && pStep->pendingCalcParamCount == 0) {
    code = TSDB_CODE_INVALID_MSG;
  } else {
    code = stAddPendingToken(&pStep->pRunnerTokenStates, &pStep->pendingRunners, requestToken);
    if (code == TSDB_CODE_SUCCESS) {
      if (pStep->triggerDone && pStep->pendingCalcParamCount > 0) --pStep->pendingCalcParamCount;
      stCommitStep(pTracker, pStep);
    }
  }
  taosWUnLockLatch(&pTracker->lock);
  return code;
}

int32_t stRecalcTrackerCompleteRunner(SStreamRecalcTracker *pTracker, uint64_t stepId, uint64_t requestToken) {
  if (pTracker == NULL || requestToken == 0) return TSDB_CODE_INVALID_PARA;
  int32_t code = TSDB_CODE_SUCCESS;
  taosWLockLatch(&pTracker->lock);
  SStreamRecalcStep *pStep = stGetStep(pTracker, stepId);
  if (pStep == NULL) {
    code = stMissingStepCode(pTracker, stepId);
  } else if (pStep->pAttempt != NULL) {
    code = TSDB_CODE_INVALID_STATE;
  } else {
    bool *completed = tSimpleHashGet(pStep->pRunnerTokenStates, &requestToken, sizeof(requestToken));
    if (completed == NULL) {
      code = TSDB_CODE_INVALID_MSG;
    } else if (!*completed) {
      *completed = true;
      --pStep->pendingRunners;
      stCommitStep(pTracker, pStep);
    }
  }
  taosWUnLockLatch(&pTracker->lock);
  return code;
}

static int32_t stGetAttemptForRefLocked(SStreamRecalcTracker *pTracker, SStreamRecalcAttemptRef ref,
                                        SStreamRecalcAttemptState **ppAttempt, bool *pOlder) {
  *ppAttempt = NULL;
  *pOlder = false;
  SStreamRecalcAttemptState *pAttempt = stGetAttempt(pTracker, ref.chainId);
  if (pAttempt == NULL) {
    const SStreamRecalcRetiredAttempt *pRetired = stGetRetiredAttempt(pTracker, ref.chainId);
    if (pRetired == NULL || ref.executionOrdinal > pRetired->executionOrdinal) return TSDB_CODE_INVALID_STATE;
    *pOlder = true;
    return TSDB_CODE_SUCCESS;
  }
  if (ref.executionOrdinal > pAttempt->executionOrdinal) return TSDB_CODE_INVALID_STATE;
  if (ref.executionOrdinal < pAttempt->executionOrdinal) {
    *pOlder = true;
    return TSDB_CODE_SUCCESS;
  }
  *ppAttempt = pAttempt;
  return TSDB_CODE_SUCCESS;
}

static SStreamRecalcStep *stGetAttemptStepLocked(SStreamRecalcTracker *pTracker, SStreamRecalcAttemptState *pAttempt,
                                                 uint64_t stepId, int32_t *pCode) {
  SStreamRecalcStep *pStep = stGetStep(pTracker, stepId);
  if (pStep == NULL) {
    *pCode = stAttemptStepWasIssued(pAttempt->pRetired, pAttempt->executionOrdinal, stepId)
                 ? TSDB_CODE_SUCCESS
                 : TSDB_CODE_INVALID_STATE;
    return NULL;
  }
  if (pStep->pAttempt != pAttempt || pStep->attemptExecutionOrdinal != pAttempt->executionOrdinal) {
    *pCode = TSDB_CODE_INVALID_STATE;
    return NULL;
  }
  *pCode = TSDB_CODE_SUCCESS;
  return pStep;
}

static int32_t stValidateLateAttemptStepLocked(SStreamRecalcTracker *pTracker, SStreamRecalcAttemptRef attempt,
                                               uint64_t stepId) {
  SStreamRecalcStep *pStep = stGetStep(pTracker, stepId);
  if (pStep != NULL) {
    return pStep->pAttempt != NULL && pStep->pAttempt->chainId == attempt.chainId &&
                   pStep->attemptExecutionOrdinal == attempt.executionOrdinal
               ? TSDB_CODE_SUCCESS
               : TSDB_CODE_INVALID_STATE;
  }
  const SStreamRecalcAttemptState *pAttempt = stGetAttempt(pTracker, attempt.chainId);
  const SStreamRecalcRetiredAttempt *pRecord =
      pAttempt == NULL ? stGetRetiredAttempt(pTracker, attempt.chainId) : pAttempt->pRetired;
  return stAttemptStepWasIssued(pRecord, attempt.executionOrdinal, stepId)
             ? TSDB_CODE_SUCCESS
             : TSDB_CODE_INVALID_STATE;
}

static void stRetireDrainedAttemptStepsLocked(SStreamRecalcTracker *pTracker, SStreamRecalcAttemptState *pAttempt) {
  size_t index = 0;
  while (index < taosArrayGetSize(pAttempt->pSteps)) {
    SStreamRecalcStep *pStep = *(SStreamRecalcStep **)taosArrayGet(pAttempt->pSteps, index);
    if (stStepCanCommit(pStep)) {
      stRetireStep(pTracker, pStep);
    } else {
      ++index;
    }
  }
}

static void stRecalcCancelUnissuedRunnerReservationsLocked(SStreamRecalcTracker      *pTracker,
                                                           SStreamRecalcAttemptState *pAttempt) {
  for (size_t i = 0; i < taosArrayGetSize(pAttempt->pSteps); ++i) {
    SStreamRecalcStep *pStep = *(SStreamRecalcStep **)taosArrayGet(pAttempt->pSteps, i);
    if (pStep->triggerDone) pStep->pendingCalcParamCount = 0;
  }
  stRetireDrainedAttemptStepsLocked(pTracker, pAttempt);
}

static bool stRecalcAttemptBarrierEmpty(const SStreamRecalcAttemptState *pAttempt) {
  return taosArrayGetSize(pAttempt->pSteps) == 0;
}

static void stFailAttemptJobsLocked(SStreamRecalcTracker *pTracker, SStreamRecalcAttemptState *pAttempt) {
  for (size_t i = 0; i < taosArrayGetSize(pAttempt->pContributors); ++i) {
    const SStreamRecalcContributor *pContributor = taosArrayGet(pAttempt->pContributors, i);
    SStreamRecalcJob               *pJob = stGetJob(pTracker, pContributor->recalcId);
    if (pJob == NULL || pJob->generation != pContributor->jobToken || pJob->status == STREAM_RECALC_STATUS_FAILED ||
        pJob->status == STREAM_RECALC_STATUS_FINISHED) {
      continue;
    }
    pJob->status = STREAM_RECALC_STATUS_FAILED;
    pJob->terminalAttemptChainId = pAttempt->chainId;
    pJob->terminalErrorCode = pAttempt->firstErrorCode;
    stRecordJobTerminal(pTracker, pJob);
  }
}

static void stFinishAttemptJobsLocked(SStreamRecalcTracker *pTracker, SStreamRecalcAttemptState *pAttempt) {
  for (size_t i = 0; i < taosArrayGetSize(pAttempt->pContributors); ++i) {
    const SStreamRecalcContributor *pContributor = taosArrayGet(pAttempt->pContributors, i);
    SStreamRecalcJob               *pJob = stGetJob(pTracker, pContributor->recalcId);
    if (pJob == NULL || pJob->generation != pContributor->jobToken || pJob->status != STREAM_RECALC_STATUS_RUNNING) {
      continue;
    }
    if (pJob->requestedRange.end != TSKEY_MAX && pAttempt->scanRange.end < pJob->requestedRange.end) {
      // The successful scan confirms no work beyond the captured end. Preserve any gap inside the scan.
      SStreamProgressRange tail = {pAttempt->scanRange.end, pJob->requestedRange.end};
      uDebug("recalc attempt succeeded, recalcId:%" PRId64 ", chainId:%" PRIu64 ", gid:%" PRId64
             ", settling tail [%" PRId64 ", %" PRId64 ")",
             pJob->recalcId, pAttempt->chainId, pAttempt->gid, tail.start, tail.end);
      stAdvanceJob(pTracker, pJob, pAttempt->gid, tail, pContributor->requestedRange);
      continue;
    }
    stRefreshJobProgress(pTracker, pJob);
  }
}

static void stRecalcBuildAttemptOutcomeLocked(SStreamRecalcTracker *pTracker, SStreamRecalcAttemptState *pAttempt,
                                              SStreamRecalcAttemptOutcome *pOutcome) {
  *pOutcome = (SStreamRecalcAttemptOutcome){0};
  if (pAttempt->status != STREAM_RECALC_ATTEMPT_DRAINING_FAILED || !stRecalcAttemptBarrierEmpty(pAttempt)) return;

  pOutcome->attempt.chainId = pAttempt->chainId;
  pOutcome->attempt.executionOrdinal = pAttempt->executionOrdinal;
  pOutcome->errorCode = pAttempt->firstErrorCode;
  pOutcome->decision = STREAM_RECALC_ATTEMPT_EXHAUSTED;
  pAttempt->status = STREAM_RECALC_ATTEMPT_STATUS_EXHAUSTED;
  stFailAttemptJobsLocked(pTracker, pAttempt);
}

static void stRecordAttemptFailureLocked(SStreamRecalcTracker *pTracker, SStreamRecalcAttemptState *pAttempt,
                                         int32_t errorCode) {
  if (pAttempt->firstErrorCode != TSDB_CODE_SUCCESS) return;
  pAttempt->firstErrorCode = errorCode;
  pAttempt->registrationClosed = true;
  pAttempt->status = STREAM_RECALC_ATTEMPT_DRAINING_FAILED;
  stRecalcCancelUnissuedRunnerReservationsLocked(pTracker, pAttempt);
}

static void stFinishAttemptStepLocked(SStreamRecalcTracker *pTracker, SStreamRecalcAttemptState *pAttempt,
                                      SStreamRecalcStep *pStep) {
  if (pAttempt->status == STREAM_RECALC_ATTEMPT_RUNNING) {
    stCommitStep(pTracker, pStep);
  } else if (pAttempt->status == STREAM_RECALC_ATTEMPT_DRAINING_FAILED && stStepCanCommit(pStep)) {
    stRetireStep(pTracker, pStep);
  }
}

int32_t stRecalcTrackerBeginAttemptStep(SStreamRecalcTracker *pTracker, SStreamRecalcAttemptRef attempt, int64_t gid,
                                        SStreamProgressRange stepRange, const SArray *pContributors,
                                        uint64_t *pStepId) {
  if (pStepId != NULL) *pStepId = 0;
  if (pTracker == NULL || pStepId == NULL || attempt.chainId == 0 ||
      (pContributors != NULL && pContributors->elemSize != sizeof(SStreamRecalcContributor))) {
    return TSDB_CODE_INVALID_PARA;
  }

  int32_t code = TSDB_CODE_SUCCESS;
  taosWLockLatch(&pTracker->lock);
  SStreamRecalcAttemptState *pAttempt = stGetAttempt(pTracker, attempt.chainId);
  if (!stRecalcAttemptMatches(pAttempt, attempt) || pAttempt->status != STREAM_RECALC_ATTEMPT_RUNNING ||
      pAttempt->registrationClosed || pAttempt->gid != gid) {
    code = TSDB_CODE_INVALID_STATE;
  } else {
    code = stValidateStepContributorsLocked(pTracker, pAttempt, gid, pContributors);
    if (code == TSDB_CODE_SUCCESS) {
      code = stCreateStepLocked(pTracker, pAttempt, gid, stepRange, pContributors, pStepId);
    }
  }
  taosWUnLockLatch(&pTracker->lock);
  return code;
}

static int32_t stAddAttemptToken(SStreamRecalcTracker *pTracker, SStreamRecalcAttemptRef attempt, uint64_t stepId,
                                 uint64_t requestToken, bool reader) {
  if (pTracker == NULL || attempt.chainId == 0 || requestToken == 0) return TSDB_CODE_INVALID_PARA;
  int32_t code = TSDB_CODE_SUCCESS;
  taosWLockLatch(&pTracker->lock);
  SStreamRecalcAttemptState *pAttempt = stGetAttempt(pTracker, attempt.chainId);
  if (!stRecalcAttemptMatches(pAttempt, attempt) || pAttempt->status != STREAM_RECALC_ATTEMPT_RUNNING ||
      pAttempt->registrationClosed) {
    code = TSDB_CODE_INVALID_STATE;
    goto _exit;
  }
  SStreamRecalcStep *pStep = stGetAttemptStepLocked(pTracker, pAttempt, stepId, &code);
  if (pStep == NULL) goto _exit;

  SSHashObj **states = reader ? &pStep->pReaderTokenStates : &pStep->pRunnerTokenStates;
  size_t *pending = reader ? &pStep->pendingReaders : &pStep->pendingRunners;
  if (tSimpleHashGet(*states, &requestToken, sizeof(requestToken)) != NULL) {
    code = TSDB_CODE_SUCCESS;
  } else if ((reader && pStep->triggerDone) || (!reader && pStep->triggerDone && pStep->pendingCalcParamCount == 0)) {
    code = TSDB_CODE_INVALID_STATE;
  } else {
    code = stAddPendingToken(states, pending, requestToken);
    if (code == TSDB_CODE_SUCCESS && !reader && pStep->triggerDone && pStep->pendingCalcParamCount > 0) {
      --pStep->pendingCalcParamCount;
      stCommitStep(pTracker, pStep);
    }
  }

_exit:
  taosWUnLockLatch(&pTracker->lock);
  return code;
}

int32_t stRecalcTrackerSetAttemptStepEnd(SStreamRecalcTracker *pTracker, SStreamRecalcAttemptRef attempt,
                                         uint64_t stepId, TSKEY end) {
  if (pTracker == NULL || attempt.chainId == 0 || stepId == 0) return TSDB_CODE_INVALID_PARA;

  taosWLockLatch(&pTracker->lock);
  int32_t                   code = TSDB_CODE_INVALID_STATE;
  SStreamRecalcAttemptState *pAttempt = stGetAttempt(pTracker, attempt.chainId);
  if (stRecalcAttemptMatches(pAttempt, attempt) && pAttempt->status == STREAM_RECALC_ATTEMPT_RUNNING) {
    SStreamRecalcStep *pStep = stGetAttemptStepLocked(pTracker, pAttempt, stepId, &code);
    if (pStep != NULL && !pStep->triggerDone) {
      pStep->stepRange.end = TMAX(pStep->stepRange.start, end);
    } else {
      code = TSDB_CODE_INVALID_STATE;
    }
  }
  taosWUnLockLatch(&pTracker->lock);
  return code;
}

int32_t stRecalcTrackerAddAttemptReader(SStreamRecalcTracker *pTracker, SStreamRecalcAttemptRef attempt,
                                        uint64_t stepId, uint64_t requestToken) {
  return stAddAttemptToken(pTracker, attempt, stepId, requestToken, true);
}

int32_t stRecalcTrackerAddAttemptRunner(SStreamRecalcTracker *pTracker, SStreamRecalcAttemptRef attempt,
                                        uint64_t stepId, uint64_t requestToken) {
  return stAddAttemptToken(pTracker, attempt, stepId, requestToken, false);
}

static int32_t stCompleteAttemptToken(SStreamRecalcTracker *pTracker, SStreamRecalcAttemptRef attempt, uint64_t stepId,
                                      uint64_t requestToken, int32_t errorCode, bool reader,
                                      SStreamRecalcAttemptOutcome *pOutcome) {
  if (pOutcome != NULL) *pOutcome = (SStreamRecalcAttemptOutcome){0};
  if (pTracker == NULL || attempt.chainId == 0 || requestToken == 0 || pOutcome == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }

  int32_t code = TSDB_CODE_SUCCESS;
  taosWLockLatch(&pTracker->lock);
  SStreamRecalcAttemptState *pAttempt = NULL;
  bool                       older = false;
  code = stGetAttemptForRefLocked(pTracker, attempt, &pAttempt, &older);
  if (code != TSDB_CODE_SUCCESS) goto _exit;
  if (older) {
    code = stValidateLateAttemptStepLocked(pTracker, attempt, stepId);
    goto _exit;
  }

  SStreamRecalcStep *pStep = stGetAttemptStepLocked(pTracker, pAttempt, stepId, &code);
  if (pStep == NULL) goto _exit;
  SSHashObj *states = reader ? pStep->pReaderTokenStates : pStep->pRunnerTokenStates;
  bool *completed = tSimpleHashGet(states, &requestToken, sizeof(requestToken));
  if (completed == NULL) {
    goto _exit;
  }
  if (!*completed) {
    *completed = true;
    size_t *pending = reader ? &pStep->pendingReaders : &pStep->pendingRunners;
    --*pending;
    const bool firstError = errorCode != TSDB_CODE_SUCCESS && pAttempt->firstErrorCode == TSDB_CODE_SUCCESS;
    if (errorCode != TSDB_CODE_SUCCESS) stRecordAttemptFailureLocked(pTracker, pAttempt, errorCode);
    if (!firstError) stFinishAttemptStepLocked(pTracker, pAttempt, pStep);
  }
  stRecalcBuildAttemptOutcomeLocked(pTracker, pAttempt, pOutcome);

_exit:
  stCompactTerminalAttemptsLocked(pTracker);
  taosWUnLockLatch(&pTracker->lock);
  return code;
}

int32_t stRecalcTrackerCompleteAttemptReader(SStreamRecalcTracker *pTracker, SStreamRecalcAttemptRef attempt,
                                             uint64_t stepId, uint64_t requestToken, int32_t errorCode,
                                             SStreamRecalcAttemptOutcome *pOutcome) {
  return stCompleteAttemptToken(pTracker, attempt, stepId, requestToken, errorCode, true, pOutcome);
}

int32_t stRecalcTrackerCompleteAttemptRunner(SStreamRecalcTracker *pTracker, SStreamRecalcAttemptRef attempt,
                                             uint64_t stepId, uint64_t requestToken, int32_t errorCode,
                                             SStreamRecalcAttemptOutcome *pOutcome) {
  return stCompleteAttemptToken(pTracker, attempt, stepId, requestToken, errorCode, false, pOutcome);
}

int32_t stRecalcTrackerSetAttemptTriggerDone(SStreamRecalcTracker *pTracker, SStreamRecalcAttemptRef attempt,
                                             uint64_t stepId, int32_t pendingCalcParamCount, int32_t errorCode,
                                             SStreamRecalcAttemptOutcome *pOutcome) {
  if (pOutcome != NULL) *pOutcome = (SStreamRecalcAttemptOutcome){0};
  if (pTracker == NULL || attempt.chainId == 0 || pendingCalcParamCount < 0 || pOutcome == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }

  int32_t code = TSDB_CODE_SUCCESS;
  taosWLockLatch(&pTracker->lock);
  SStreamRecalcAttemptState *pAttempt = NULL;
  bool                       older = false;
  code = stGetAttemptForRefLocked(pTracker, attempt, &pAttempt, &older);
  if (code != TSDB_CODE_SUCCESS) goto _exit;
  if (older) {
    code = stValidateLateAttemptStepLocked(pTracker, attempt, stepId);
    goto _exit;
  }

  SStreamRecalcStep *pStep = stGetAttemptStepLocked(pTracker, pAttempt, stepId, &code);
  if (pStep == NULL) goto _exit;
  if (pAttempt->status == STREAM_RECALC_ATTEMPT_RUNNING) {
    if (pStep->triggerDone) {
      code = pStep->declaredPendingCalcParamCount == pendingCalcParamCount ? TSDB_CODE_SUCCESS : TSDB_CODE_INVALID_MSG;
      if (code != TSDB_CODE_SUCCESS) goto _exit;
    } else {
      pStep->triggerDone = true;
      pStep->declaredPendingCalcParamCount = pendingCalcParamCount;
      pStep->pendingCalcParamCount = pendingCalcParamCount;
    }
    const bool firstError = errorCode != TSDB_CODE_SUCCESS && pAttempt->firstErrorCode == TSDB_CODE_SUCCESS;
    if (errorCode != TSDB_CODE_SUCCESS) stRecordAttemptFailureLocked(pTracker, pAttempt, errorCode);
    if (!firstError) stFinishAttemptStepLocked(pTracker, pAttempt, pStep);
  } else if (pAttempt->status == STREAM_RECALC_ATTEMPT_DRAINING_FAILED) {
    if (pStep->triggerDone) {
      code = pStep->declaredPendingCalcParamCount == pendingCalcParamCount ? TSDB_CODE_SUCCESS : TSDB_CODE_INVALID_MSG;
      if (code != TSDB_CODE_SUCCESS) goto _exit;
    } else {
      pStep->triggerDone = true;
      pStep->declaredPendingCalcParamCount = pendingCalcParamCount;
      pStep->pendingCalcParamCount = 0;
    }
    stFinishAttemptStepLocked(pTracker, pAttempt, pStep);
  } else {
    code = TSDB_CODE_INVALID_STATE;
    goto _exit;
  }
  stRecalcBuildAttemptOutcomeLocked(pTracker, pAttempt, pOutcome);

_exit:
  stCompactTerminalAttemptsLocked(pTracker);
  taosWUnLockLatch(&pTracker->lock);
  return code;
}

int32_t stRecalcTrackerRecordAttemptFailure(SStreamRecalcTracker *pTracker, SStreamRecalcAttemptRef attempt,
                                            int32_t errorCode, SStreamRecalcAttemptOutcome *pOutcome) {
  if (pOutcome != NULL) *pOutcome = (SStreamRecalcAttemptOutcome){0};
  if (pTracker == NULL || attempt.chainId == 0 || errorCode == TSDB_CODE_SUCCESS || pOutcome == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }

  int32_t code = TSDB_CODE_SUCCESS;
  taosWLockLatch(&pTracker->lock);
  SStreamRecalcAttemptState *pAttempt = NULL;
  bool                       older = false;
  code = stGetAttemptForRefLocked(pTracker, attempt, &pAttempt, &older);
  if (code == TSDB_CODE_SUCCESS && !older) {
    if (pAttempt->status != STREAM_RECALC_ATTEMPT_RUNNING &&
        pAttempt->status != STREAM_RECALC_ATTEMPT_DRAINING_FAILED) {
      code = TSDB_CODE_INVALID_STATE;
    } else {
      stRecordAttemptFailureLocked(pTracker, pAttempt, errorCode);
      stRecalcBuildAttemptOutcomeLocked(pTracker, pAttempt, pOutcome);
    }
  }
  stCompactTerminalAttemptsLocked(pTracker);
  taosWUnLockLatch(&pTracker->lock);
  return code;
}

int32_t stRecalcTrackerCompleteAttempt(SStreamRecalcTracker *pTracker, SStreamRecalcAttemptRef attempt,
                                       SStreamRecalcAttemptOutcome *pOutcome) {
  if (pOutcome != NULL) *pOutcome = (SStreamRecalcAttemptOutcome){0};
  if (pTracker == NULL || attempt.chainId == 0 || pOutcome == NULL) return TSDB_CODE_INVALID_PARA;

  int32_t code = TSDB_CODE_SUCCESS;
  taosWLockLatch(&pTracker->lock);
  SStreamRecalcAttemptState *pAttempt = NULL;
  bool                       older = false;
  code = stGetAttemptForRefLocked(pTracker, attempt, &pAttempt, &older);
  if (code != TSDB_CODE_SUCCESS || older) goto _exit;
  if (pAttempt->status == STREAM_RECALC_ATTEMPT_SUCCEEDED) goto _exit;
  if (pAttempt->status == STREAM_RECALC_ATTEMPT_DRAINING_FAILED) {
    stRecalcBuildAttemptOutcomeLocked(pTracker, pAttempt, pOutcome);
    if (pOutcome->decision == STREAM_RECALC_ATTEMPT_NONE) code = TSDB_CODE_INVALID_STATE;
    goto _exit;
  }
  if (pAttempt->status != STREAM_RECALC_ATTEMPT_RUNNING || pAttempt->firstErrorCode != TSDB_CODE_SUCCESS ||
      !stRecalcAttemptBarrierEmpty(pAttempt)) {
    code = TSDB_CODE_INVALID_STATE;
    goto _exit;
  }
  pAttempt->registrationClosed = true;
  pAttempt->status = STREAM_RECALC_ATTEMPT_SUCCEEDED;
  stFinishAttemptJobsLocked(pTracker, pAttempt);

_exit:
  stCompactTerminalAttemptsLocked(pTracker);
  taosWUnLockLatch(&pTracker->lock);
  return code;
}

int32_t stRecalcTrackerDiscardStep(SStreamRecalcTracker *pTracker, uint64_t stepId) {
  if (!pTracker || !stepId) return TSDB_CODE_INVALID_PARA;
  taosWLockLatch(&pTracker->lock);
  SStreamRecalcStep *step = stGetStep(pTracker, stepId);
  int32_t            code = step ? 0 : stMissingStepCode(pTracker, stepId);
  if (step) stRetireStep(pTracker, step);
  taosWUnLockLatch(&pTracker->lock);
  return code;
}

int32_t stRecalcTrackerFailStep(SStreamRecalcTracker *pTracker, uint64_t stepId, int32_t errorCode) {
  if (pTracker == NULL || errorCode == TSDB_CODE_SUCCESS) return TSDB_CODE_INVALID_PARA;
  int32_t code = TSDB_CODE_SUCCESS;
  taosWLockLatch(&pTracker->lock);
  SStreamRecalcStep *pStep = stGetStep(pTracker, stepId);
  if (pStep == NULL) {
    code = stMissingStepCode(pTracker, stepId);
  } else if (pStep->pAttempt != NULL) {
    code = TSDB_CODE_INVALID_STATE;
  } else if (errorCode == TSDB_CODE_NEED_RETRY || pStep->failed || pStep->committed) {
    code = TSDB_CODE_SUCCESS;
  } else {
    pStep->failed = true;
    for (size_t i = 0; i < taosArrayGetSize(pStep->pContributors); ++i) {
      const SStreamRecalcContributor *pContributor = taosArrayGet(pStep->pContributors, i);
      SStreamRecalcJob               *pJob = stGetJob(pTracker, pContributor->recalcId);
      if (pJob != NULL && pJob->generation == pContributor->jobToken &&
          stRecalcStatusCanTransition(pJob->status, STREAM_RECALC_STATUS_FAILED)) {
        pJob->status = STREAM_RECALC_STATUS_FAILED;
        stRecordJobTerminal(pTracker, pJob);
      }
    }
    stRetireStep(pTracker, pStep);
  }
  taosWUnLockLatch(&pTracker->lock);
  return code;
}

static TSKEY stClampThrough(SStreamProgressRange range, TSKEY through) {
  if (through < range.start) return range.start;
  if (through > range.end) return range.end;
  return through;
}

static void stRefreshHistoryProgress(SStreamRecalcTracker *pTracker) {
  if (!pTracker->historyEnabled) {
    pTracker->historyProgressPct = 0;
    return;
  }
  const bool finished =
      pTracker->historyRange.end <= pTracker->historyRange.start ||
      (pTracker->historyCommittedThrough >= pTracker->historyRange.end && pTracker->historyTerminalBarrierDone);
  if (finished) {
    pTracker->historyProgressPct = 100;
    return;
  }

  TSKEY start = pTracker->historyProgressStart;
  if (start == TSKEY_MIN || start >= pTracker->historyRange.end) return;

  SStreamWideUInt total = {0};
  SStreamWideUInt completed = {0};
  stWideAdd(&total, stRangeLength((SStreamProgressRange){start, pTracker->historyRange.end}));
  stWideAdd(&completed, stRangeLength((SStreamProgressRange){start, pTracker->historyCommittedThrough}));
  int32_t progressPct = stWideRatio(completed, total, 100);
  progressPct = TMIN(progressPct, 99);
  if (progressPct > pTracker->historyProgressPct) pTracker->historyProgressPct = progressPct;
}

int32_t stRecalcTrackerInitHistory(SStreamRecalcTracker *pTracker, bool enabled, SStreamProgressRange originalRange,
                                   bool checkpointFinished) {
  if (pTracker == NULL) return TSDB_CODE_INVALID_PARA;
  int32_t code = TSDB_CODE_SUCCESS;
  taosWLockLatch(&pTracker->lock);
  if (pTracker->historyInitialized) {
    if (pTracker->historyEnabled != enabled || !stRangeEquals(pTracker->historyRange, originalRange) ||
        pTracker->historyCheckpointFinished != checkpointFinished) {
      code = TSDB_CODE_INVALID_MSG;
    }
    taosWUnLockLatch(&pTracker->lock);
    return code;
  }
  pTracker->historyInitialized = true;
  pTracker->historyEnabled = enabled;
  pTracker->historyCheckpointFinished = checkpointFinished;
  pTracker->historyRange = originalRange;
  pTracker->historyProgressStart = originalRange.start;
  pTracker->historyCommittedThrough = originalRange.start;
  pTracker->historyTerminalBarrierDone = false;
  pTracker->historyProgressPct = 0;
  if (enabled && (originalRange.end <= originalRange.start || checkpointFinished)) {
    pTracker->historyCommittedThrough = originalRange.end;
    pTracker->historyTerminalBarrierDone = true;
  }
  stRefreshHistoryProgress(pTracker);
  taosWUnLockLatch(&pTracker->lock);
  return code;
}

int32_t stRecalcTrackerConfirmHistoryPrefix(SStreamRecalcTracker *pTracker, TSKEY confirmedThrough) {
  if (pTracker == NULL) return TSDB_CODE_INVALID_PARA;
  int32_t code = TSDB_CODE_SUCCESS;
  taosWLockLatch(&pTracker->lock);
  if (!pTracker->historyEnabled) {
    code = TSDB_CODE_INVALID_MSG;
  } else {
    TSKEY next = stClampThrough(pTracker->historyRange, confirmedThrough);
    if (pTracker->historyProgressStart == TSKEY_MIN && next != TSKEY_MIN) {
      pTracker->historyProgressStart = next;
      uDebug("resolved fill history progress range [%" PRId64 ", %" PRId64 ")", next, pTracker->historyRange.end);
    }
    if (next > pTracker->historyCommittedThrough) pTracker->historyCommittedThrough = next;
    stRefreshHistoryProgress(pTracker);
  }
  taosWUnLockLatch(&pTracker->lock);
  return code;
}

int32_t stRecalcTrackerCommitHistoryThrough(SStreamRecalcTracker *pTracker, TSKEY committedThrough,
                                            bool terminalBarrierDone) {
  if (pTracker == NULL) return TSDB_CODE_INVALID_PARA;
  int32_t code = TSDB_CODE_SUCCESS;
  taosWLockLatch(&pTracker->lock);
  if (!pTracker->historyEnabled) {
    code = TSDB_CODE_INVALID_MSG;
  } else {
    TSKEY next = stClampThrough(pTracker->historyRange, committedThrough);
    if (next > pTracker->historyCommittedThrough) pTracker->historyCommittedThrough = next;
    pTracker->historyTerminalBarrierDone = pTracker->historyTerminalBarrierDone || terminalBarrierDone;
    stRefreshHistoryProgress(pTracker);
  }
  taosWUnLockLatch(&pTracker->lock);
  return code;
}

static SStreamRecalcSnapshot stBuildRecalcSnapshot(const SStreamRecalcJob *pJob) {
  return (SStreamRecalcSnapshot){
      .recalcId = pJob->recalcId,
      .start = pJob->requestedRange.start,
      .end = pJob->requestedRange.end,
      .progressPct = pJob->progressTenths / STREAM_RECALC_PROGRESS_SCALE,
      .progressTenths = pJob->progressTenths,
      .status = pJob->status,
      .finishTimeMs = pJob->terminalAtMs,
  };
}

int32_t stRecalcTrackerCopySnapshot(SStreamRecalcTracker *pTracker, bool *pHistoryValid, int32_t *pHistoryProgressPct,
                                    SArray **ppRecalculates) {
  if (pHistoryValid != NULL) *pHistoryValid = false;
  if (pHistoryProgressPct != NULL) *pHistoryProgressPct = 0;
  if (ppRecalculates != NULL) *ppRecalculates = NULL;
  if (pTracker == NULL || pHistoryValid == NULL || pHistoryProgressPct == NULL || ppRecalculates == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }

  int32_t code = TSDB_CODE_SUCCESS;
  SArray *pSnapshots = NULL;
  taosRLockLatch(&pTracker->lock);
  pSnapshots = taosArrayInit(taosHashGetSize(pTracker->pJobs), sizeof(SStreamRecalcSnapshot));
  if (pSnapshots == NULL) {
    code = terrno;
    goto _exit;
  }
  SStreamRecalcJob **ppJob = taosHashIterate(pTracker->pJobs, NULL);
  while (ppJob != NULL) {
    const SStreamRecalcJob *pJob = *ppJob;
    SStreamRecalcSnapshot   snapshot = stBuildRecalcSnapshot(pJob);
    if (taosArrayPush(pSnapshots, &snapshot) == NULL) {
      code = terrno;
      taosHashCancelIterate(pTracker->pJobs, ppJob);
      goto _exit;
    }
    ppJob = taosHashIterate(pTracker->pJobs, ppJob);
  }

  *pHistoryValid = pTracker->historyEnabled;
  *pHistoryProgressPct = pTracker->historyProgressPct;
  *ppRecalculates = pSnapshots;
  pSnapshots = NULL;

_exit:
  taosRUnLockLatch(&pTracker->lock);
  taosArrayDestroy(pSnapshots);
  return code;
}

static void stDestroyRecalcDetail(void *pValue) {
  SStreamRecalcDetail *pDetail = pValue;
  taosMemoryFreeClear(pDetail->errorText);
}

int32_t stRecalcTrackerCopySnapshotWithDetails(SStreamRecalcTracker *pTracker, bool *pHistoryValid,
                                               int32_t *pHistoryProgressPct, SArray **ppRecalculates,
                                               SArray **ppRecalcDetails) {
  if (pHistoryValid != NULL) *pHistoryValid = false;
  if (pHistoryProgressPct != NULL) *pHistoryProgressPct = 0;
  if (ppRecalculates != NULL) *ppRecalculates = NULL;
  if (ppRecalcDetails != NULL) *ppRecalcDetails = NULL;
  if (pTracker == NULL || pHistoryValid == NULL || pHistoryProgressPct == NULL || ppRecalculates == NULL ||
      ppRecalcDetails == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }

  int32_t code = TSDB_CODE_SUCCESS;
  SArray *pSnapshots = NULL;
  SArray *pDetails = NULL;
  taosRLockLatch(&pTracker->lock);
  size_t jobCount = taosHashGetSize(pTracker->pJobs);
  pSnapshots = taosArrayInit(jobCount, sizeof(SStreamRecalcSnapshot));
  pDetails = taosArrayInit(jobCount, sizeof(SStreamRecalcDetail));
  if (pSnapshots == NULL || pDetails == NULL) {
    code = terrno;
    goto _exit;
  }

  SStreamRecalcJob **ppJob = taosHashIterate(pTracker->pJobs, NULL);
  while (ppJob != NULL) {
    const SStreamRecalcJob *pJob = *ppJob;
    SStreamRecalcSnapshot   snapshot = stBuildRecalcSnapshot(pJob);
    if (taosArrayPush(pSnapshots, &snapshot) == NULL) {
      code = terrno;
      taosHashCancelIterate(pTracker->pJobs, ppJob);
      goto _exit;
    }

    if (pJob->status == STREAM_RECALC_STATUS_FAILED && pJob->terminalAttemptChainId != 0) {
      int32_t errorCode = pJob->terminalErrorCode;
      SStreamRecalcDetail detail = {
          .recalcId = pJob->recalcId,
          .errorCode = errorCode,
          .errorText = taosStrdup(tstrerror(errorCode)),
      };
      if (detail.errorText == NULL || taosArrayPush(pDetails, &detail) == NULL) {
        code = terrno;
        taosMemoryFree(detail.errorText);
        taosHashCancelIterate(pTracker->pJobs, ppJob);
        goto _exit;
      }
    }
    ppJob = taosHashIterate(pTracker->pJobs, ppJob);
  }

  *pHistoryValid = pTracker->historyEnabled;
  *pHistoryProgressPct = pTracker->historyProgressPct;
  *ppRecalculates = pSnapshots;
  *ppRecalcDetails = pDetails;
  pSnapshots = NULL;
  pDetails = NULL;

_exit:
  taosRUnLockLatch(&pTracker->lock);
  taosArrayDestroy(pSnapshots);
  taosArrayDestroyEx(pDetails, stDestroyRecalcDetail);
  return code;
}

static SStreamRecalcDebugSnapshot stBuildDebugSnapshot(const SStreamRecalcJob *pJob) {
  return (SStreamRecalcDebugSnapshot){
      .snapshot = stBuildRecalcSnapshot(pJob),
      .fixedGroupCount = (int32_t)taosArrayGetSize(pJob->pGroups),
      .terminalAtMs = pJob->terminalAtMs,
  };
}

int32_t stRecalcTrackerCopyDebugJobs(SStreamRecalcTracker *pTracker, SArray **ppJobs) {
  if (pTracker == NULL || ppJobs == NULL) return TSDB_CODE_INVALID_PARA;
  *ppJobs = NULL;

  int32_t code = TSDB_CODE_SUCCESS;
  SArray *pJobs = NULL;
  taosRLockLatch(&pTracker->lock);
  pJobs = taosArrayInit(pTracker->activeJobCount, sizeof(SStreamRecalcDebugSnapshot));
  if (pJobs == NULL) {
    code = terrno;
    goto _exit;
  }
  SStreamRecalcJob **ppJob = taosHashIterate(pTracker->pJobs, NULL);
  while (ppJob != NULL) {
    const SStreamRecalcJob *pJob = *ppJob;
    if (pJob->status == STREAM_RECALC_STATUS_PENDING || pJob->status == STREAM_RECALC_STATUS_RUNNING) {
      SStreamRecalcDebugSnapshot snapshot = stBuildDebugSnapshot(pJob);
      if (taosArrayPush(pJobs, &snapshot) == NULL) {
        code = terrno;
        taosHashCancelIterate(pTracker->pJobs, ppJob);
        goto _exit;
      }
    }
    ppJob = taosHashIterate(pTracker->pJobs, ppJob);
  }
  *ppJobs = pJobs;
  pJobs = NULL;

_exit:
  taosRUnLockLatch(&pTracker->lock);
  taosArrayDestroy(pJobs);
  return code;
}

int32_t stRecalcTrackerTakeTerminalEvents(SStreamRecalcTracker *pTracker, SArray **ppTerminals) {
  if (pTracker == NULL || ppTerminals == NULL) return TSDB_CODE_INVALID_PARA;
  *ppTerminals = NULL;

  int32_t code = TSDB_CODE_SUCCESS;
  SArray *pTerminals = NULL;
  taosWLockLatch(&pTracker->lock);
  pTerminals = taosArrayInit(pTracker->terminalJobCount, sizeof(SStreamRecalcDebugSnapshot));
  if (pTerminals == NULL) {
    code = terrno;
    goto _exit;
  }
  for (uint32_t i = 0; i < pTracker->terminalJobCount; ++i) {
    uint32_t          index = (pTracker->terminalJobStart + i) % STREAM_RECALC_MAX_TERMINAL_JOBS;
    SStreamRecalcJob *pJob = stGetJob(pTracker, pTracker->terminalJobIds[index]);
    if (pJob == NULL || pJob->terminalDebugEmitted) continue;
    SStreamRecalcDebugSnapshot snapshot = stBuildDebugSnapshot(pJob);
    if (taosArrayPush(pTerminals, &snapshot) == NULL) {
      code = terrno;
      goto _exit;
    }
  }
  for (int32_t i = 0; i < TARRAY_SIZE(pTerminals); ++i) {
    const SStreamRecalcDebugSnapshot *pSnapshot = TARRAY_GET_ELEM(pTerminals, i);
    SStreamRecalcJob                 *pJob = stGetJob(pTracker, pSnapshot->snapshot.recalcId);
    if (pJob != NULL) pJob->terminalDebugEmitted = true;
  }
  *ppTerminals = pTerminals;
  pTerminals = NULL;

_exit:
  taosWUnLockLatch(&pTracker->lock);
  taosArrayDestroy(pTerminals);
  return code;
}

int32_t stRecalcTrackerGetDebugGauges(SStreamRecalcTracker *pTracker, int64_t *pActiveJobCount, bool *pHistoryValid,
                                      int32_t *pHistoryProgressPct) {
  if (pTracker == NULL || pActiveJobCount == NULL || pHistoryValid == NULL || pHistoryProgressPct == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  taosRLockLatch(&pTracker->lock);
  *pActiveJobCount = pTracker->activeJobCount;
  *pHistoryValid = pTracker->historyEnabled;
  *pHistoryProgressPct = pTracker->historyProgressPct;
  taosRUnLockLatch(&pTracker->lock);
  return TSDB_CODE_SUCCESS;
}
