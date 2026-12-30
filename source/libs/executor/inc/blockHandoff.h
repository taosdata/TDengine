/*
 * Copyright (c) 2026 TAOS Data, Inc. <jhtao@taosdata.com>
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

#ifndef TDENGINE_BLOCK_HANDOFF_H
#define TDENGINE_BLOCK_HANDOFF_H

#ifdef __cplusplus
extern "C" {
#endif

#include "executorInt.h"
#include "operator.h"

/*
 * Local block handoff: refill hooks and the per-task block pool.
 *
 * The one invariant this module exists to protect:
 *
 *   Once an operator hands its output block to a consumer, it must never read, write, clean or
 *   free that block again -- and the block it writes into next must be a different object.
 *
 * Everything else is deliberately content-agnostic. The pool is a single lock-free free list; a
 * block goes in after the consumer is done with it and comes out when the producer needs a new
 * one. Row counts, SMA markers, block-level aggregate attachments, multi-group EOG markers and
 * var-len layouts are the producer's business and are not inspected here.
 *
 * SOptrBlockPool is declared in executorInt.h because SExecTaskInfo embeds one.
 */

/**
 * Put a fresh block into one output field if -- and only if -- it still holds the block that was
 * just handed to the consumer. A field holding some other block is left alone, which is what makes
 * multi-output operators safe: at most one field can own the handed-off pointer.
 *
 * The handed-off block is never read, cleaned or freed; it belongs to the consumer now.
 */
int32_t optrRefillBlockField(SOperatorInfo* pOperator, SSDataBlock** ppField, SSDataBlock* pHandedOff);

/**
 * Generic refill hook for operators that registered their output field. Installed automatically by
 * the first optrRegisterResField() call.
 */
int32_t optrRefillRegisteredRes(SOperatorInfo* pOperator, SSDataBlock* pHandedOff);

/**
 * Refill hooks for the scan family.
 *
 * A scanner's reader writes straight into the output block, so the replacement has to be allocated
 * and re-bound with tsdReaderSetDatablock(). Neither hook reads the handed-off block: they clone a
 * never-published template of the same layout instead.
 */
int32_t optrRefillTableScanRes(SOperatorInfo* pOperator, SSDataBlock* pHandedOff);
int32_t optrRefillTableMergeScanRes(SOperatorInfo* pOperator, SSDataBlock* pHandedOff);

/** Sentinel installed by createOperatorFpSet(); always returns an error. */
int32_t optrRefillUnsupported(SOperatorInfo* pOperator, SSDataBlock* pHandedOff);

/** True when the operator registered a real refill hook. */
static FORCE_INLINE bool optrHasRefillResultFn(const SOperatorInfo* pOperator) {
  return pOperator != NULL && pOperator->fpSet.refillResultFn != NULL &&
         pOperator->fpSet.refillResultFn != optrRefillUnsupported;
}

/** Register a bespoke refill hook, for operators whose block lives outside the info struct. */
static FORCE_INLINE void setOperatorRefillResultFn(SOperatorInfo* pOperator, __optr_refill_res_fn_t fn) {
  pOperator->fpSet.refillResultFn = fn;
}

/**
 * Check that the operator can honour the block handoff mode its plan node asked for. Returns
 * TSDB_CODE_QRY_BLOCK_HANDOFF_UNSUPPORTED when the plan wants TRANSFER and no refill hook was
 * registered, and TSDB_CODE_QRY_BLOCK_HANDOFF_INVALID_PLAN when the plan left the mode UNSET.
 * Never degrades.
 */
int32_t optrVerifyBlockHandoffSupport(SOperatorInfo* pOperator, const SPhysiNode* pPhyNode);

/** True when the operator's plan node asked for ownership transfer. */
static FORCE_INLINE bool optrTransfersResult(const SOperatorInfo* pOperator) {
  return pOperator != NULL && pOperator->blockHandoff == BLOCK_HANDOFF_TRANSFER;
}

#ifdef __cplusplus
}
#endif

#endif  // TDENGINE_BLOCK_HANDOFF_H
