/*
 * Copyright (c) 2019 TAOS Data, Inc. <jhtao@taosdata.com>
 *
 * SPDX-License-Identifier: AGPL-3.0-or-later
 *
 * This program is free software: you can use, redistribute, and/or modify
 * it under the terms of the GNU Affero General Public License, version 3
 * or later ("AGPL"), as published by the Free Software Foundation.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.
 *
 * You should have received a copy of the GNU Affero General Public License
 * along with this program. If not, see <http://www.gnu.org/licenses/>.
 */

#ifndef TDENGINE_STREAM_TIME_ALIGN_BATCH_H
#define TDENGINE_STREAM_TIME_ALIGN_BATCH_H

#ifdef __cplusplus
extern "C" {
#endif

#include "operator.h"
#include "querytask.h"

#define STREAM_TIME_ALIGN_BATCH_MAX_CARRY_BYTES (8 * 1024 * 1024)

typedef struct SStreamTimeAlignBatchSlice {
  SSDataBlock* pCarry;
  SSDataBlock* pOut;
  int32_t      carryRow;
  int32_t      carryRows;
  int32_t      tsSlotId;
  STimeWindow  window;
  uint64_t     carryPeakBytes;
  int64_t      lastInputTs;
  bool         windowValid;
  bool         windowDone;
  bool         stopAfterWindow;
  bool         hasLastInputTs;
} SStreamTimeAlignBatchSlice;

void streamTimeAlignBatchSliceInit(SStreamTimeAlignBatchSlice* pSlice, int32_t tsSlotId);
void streamTimeAlignBatchSliceDestroy(SStreamTimeAlignBatchSlice* pSlice);
void streamTimeAlignBatchSliceReset(SStreamTimeAlignBatchSlice* pSlice);

// The returned block is borrowed until the next Step call. The slice owns its
// carry/output buffers and never takes ownership of pAligned.
int32_t streamTimeAlignBatchSliceStep(SStreamTimeAlignBatchSlice* pSlice, SSDataBlock* pAligned, bool sourceEof,
                                      const STimeWindow* pWindow, SSDataBlock** ppOut, bool* pWindowDone);

bool virtualScanTimeAlignBatchProbe(SOperatorInfo* pOperator, int32_t* pTsSlotId);
bool virtualScanTimeAlignBatchStopRequested(const SOperatorInfo* pOperator);
bool virtualScanTimeAlignBatchHasCarry(const SOperatorInfo* pOperator);
uint64_t virtualScanTimeAlignBatchCarryPeak(const SOperatorInfo* pOperator);

bool streamTimeAlignBatchPlanEligible(SExecTaskInfo* pTaskInfo);
// Validates the per-request binding after the static plan check. A virtual
// supertable is reusable only when this request is fixed to one tbname child.
bool streamTimeAlignBatchRequestEligible(const SExecTaskInfo* pTaskInfo);

// The returned view borrows the remaining runtime metadata. *ppParams owns
// one synthetic envelope; the original window array is neither copied nor modified.
int32_t streamTimeAlignBatchBuildFetchView(const SStreamRuntimeFuncInfo* pSrc, const STimeWindow* pEnvelope,
                                           SArray** ppParams, SStreamRuntimeFuncInfo* pView);
void    streamTimeAlignBatchFreeFetchView(SArray* pParams);

#ifdef __cplusplus
}
#endif

#endif  // TDENGINE_STREAM_TIME_ALIGN_BATCH_H
