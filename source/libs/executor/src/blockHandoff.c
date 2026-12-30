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

/*
 * Local block handoff: the block pool and the refill hooks.
 *
 * The single invariant this file exists to protect:
 *
 *   A block whose ownership has been handed to a consumer must never be touched again by its
 *   producer, and a block returned to the pool must be indistinguishable from a block that was
 *   just allocated.
 *
 * Everything else -- what the block contains, how many rows it holds, whether it carries SMA
 * markers or multi-group EOG flags -- is irrelevant here. The pool is a bare lock-free free list:
 * it does not look at a block's shape, its capacity or its count. Homogeneity is a property of the
 * plan, not of the pool: setBlockHandoffTree() forces every child of a TRANSFER root to COPY, so a
 * task's pool only ever holds blocks published by that one root operator.
 */

#include "blockHandoff.h"

#include "dataSinkMgt.h"
#include "executorInt.h"
#include "nodes.h"
#include "querytask.h"
#include "tdatablock.h"
#include "tlog.h"

static void optrBlockStripForReuse(SSDataBlock* pBlock);

void optrBlockPoolInit(SOptrBlockPool* pPool) {
  if (pPool == NULL) {
    return;
  }
  atomic_store_ptr(&pPool->pFree, NULL);
  (void)taosThreadMutexInit(&pPool->mutex, NULL);
  pPool->numPuts = 0;
  pPool->numHits = 0;
  pPool->numGets = 0;
}

/*
 * Pop the head. One CAS, no lock, no layout scan: every block in the pool was published by the
 * same root operator, so they all share one output descriptor.
 *
 * The caller may get a block of any capacity -- a pooled block keeps whatever it grew to. It is
 * the caller's job to ensure capacity for its next round, exactly as it would for a fresh block.
 */
SSDataBlock* optrBlockPoolGet(SOptrBlockPool* pPool) {
  if (pPool == NULL) {
    return NULL;
  }

  (void)taosThreadMutexLock(&pPool->mutex);
  SSDataBlock* pBlock = (SSDataBlock*)atomic_load_ptr(&pPool->pFree);
  if (pBlock != NULL) {
    atomic_store_ptr(&pPool->pFree, pBlock->poolNext);
    pBlock->poolNext = NULL;
    atomic_add_fetch_64(&pPool->numHits, 1);
  }
  (void)taosThreadMutexUnlock(&pPool->mutex);

  atomic_add_fetch_64(&pPool->numGets, 1);
  return pBlock;
}

/*
 * Push a block back onto the free list. One CAS, no lock, no size limit: a block is only destroyed
 * here if it cannot be parked, which after this change means never -- the list grows to whatever
 * the in-flight count happens to be and no further, so there is nothing to bound.
 */
void optrBlockPoolPut(SOptrBlockPool* pPool, SSDataBlock* pBlock) {
  if (pBlock == NULL) {
    return;
  }

  if (pPool == NULL) {
    // Reclaimed blocks keep whatever the consumer left in them; strip it before they can be
    // handed to an operator as a "fresh" block.
    optrBlockStripForReuse(pBlock);
    blockDataDestroy(pBlock);
    return;
  }

  // Stripping touches the block's columns; do it under the same lock that publishes the block,
  // so a getter can never observe a half-cleaned block.
  (void)taosThreadMutexLock(&pPool->mutex);
  optrBlockStripForReuse(pBlock);
  pBlock->poolNext = (SSDataBlock*)atomic_load_ptr(&pPool->pFree);
  atomic_store_ptr(&pPool->pFree, pBlock);
  (void)taosThreadMutexUnlock(&pPool->mutex);

  atomic_add_fetch_64(&pPool->numPuts, 1);
}

/*
 * Release everything parked in the pool. Called once from task teardown, after the last producer
 * and consumer are gone, so detaching the whole list at once is safe: no one can be mid-CAS.
 */
void optrBlockPoolDestroy(SOptrBlockPool* pPool) {
  if (pPool == NULL) {
    return;
  }

  (void)taosThreadMutexLock(&pPool->mutex);
  SSDataBlock* pBlock = (SSDataBlock*)atomic_exchange_ptr(&pPool->pFree, NULL);
  while (pBlock != NULL) {
    SSDataBlock* pNext = pBlock->poolNext;
    pBlock->poolNext = NULL;
    blockDataDestroy(pBlock);
    pBlock = pNext;
  }
  (void)taosThreadMutexUnlock(&pPool->mutex);
  (void)taosThreadMutexDestroy(&pPool->mutex);
}

/*
 * Strip everything a consumer may have left on a block, so the block can be handed to an operator
 * as if it had just been allocated. This is deliberately structural, not semantic:
 *
 *  - pBlockAgg is either borrowed from info.pBlockAgg (do not free) or heap-allocated by the block
 *    itself (free). blockDataReset() only NULLs the pointer, so a heap-owned attachment would leak;
 *  - info.pks {0,1} may hold extended primary-key strings. blockDataDestroy() frees them only for
 *    var-len key types, so mirror that rule exactly;
 *  - info.pBlockAgg / smaSourceRows are borrowed views into a source block and must not survive;
 *  - poolNext is cleared: a block taken off the list is owned by the caller alone, and a block put
 *    back is re-linked by optrBlockPoolPut().
 *
 * Rows, columns, SMA state and group ids are handled by blockDataReset() itself.
 */
static void optrBlockStripForReuse(SSDataBlock* pBlock) {
  if (pBlock == NULL) {
    return;
  }

  if (pBlock->pBlockAgg != NULL && pBlock->pBlockAgg != pBlock->pBlockAggBuf) {
    taosMemoryFreeClear(pBlock->pBlockAgg);
  }
  pBlock->pBlockAgg = NULL;

  if (pBlock->info.pBlockAgg != NULL) {
    pBlock->info.pBlockAgg = NULL;
  }
  pBlock->info.smaSourceRows = 0;

  if (IS_VAR_DATA_TYPE(pBlock->info.pks[0].type)) {
    taosMemoryFreeClear(pBlock->info.pks[0].pData);
    taosMemoryFreeClear(pBlock->info.pks[1].pData);
  }
  pBlock->info.pks[0].pData = NULL;
  pBlock->info.pks[1].pData = NULL;
  pBlock->info.pks[0].type = TSDB_DATA_TYPE_NULL;
  pBlock->info.pks[1].type = TSDB_DATA_TYPE_NULL;

  pBlock->info.blankFill = false;
  pBlock->info.hasVarCol = 0;
  pBlock->info.scanFlag = 0;
  pBlock->info.dataLoad = 0;
  pBlock->info.version = 0;
  pBlock->info.childId = 0;
  memset(pBlock->info.parTbName, 0, sizeof(pBlock->info.parTbName));
  // blockDataReset() clears uid and groupId but not baseGId, and a recycled block may have carried
  // an EOG marker's baseGId. Left set, it would pair with a later groupId and make the block look
  // like a multi-group end-of-group marker (qIsMultiGroupEogBlock()).
  pBlock->info.id.baseGId = 0;
  // These two must match what createDataBlockFromDescNode() gives a brand-new block exactly, or
  // an operator's behaviour would depend on whether the pool happened to have a block to hand out.
  // Timeslice, for one, preserves both across copyDataBlock().
  pBlock->info.calWin = (STimeWindow){.skey = INT64_MIN, .ekey = INT64_MAX};
  pBlock->info.watermark = INT64_MIN;

  pBlock->poolNext = NULL;

  blockDataReset(pBlock);
}

void optrRegisterResField(SOperatorInfo* pOperator, SSDataBlock** ppField) {
  if (pOperator == NULL || ppField == NULL) {
    return;
  }

  // Registering the same field twice is a no-op.
  if (pOperator->pResField == ppField || pOperator->pAltResField == ppField) {
    return;
  }

  if (pOperator->pResField == NULL) {
    pOperator->pResField = ppField;
  } else if (pOperator->pAltResField == NULL) {
    pOperator->pAltResField = ppField;
  } else {
    qError("%s operator %s(%d) publishes three output blocks, the third is not tracked for handoff",
           GET_TASKID(pOperator->pTaskInfo), pOperator->name, pOperator->operatorType);
    return;
  }

  pOperator->fpSet.refillResultFn = optrRefillRegisteredRes;
}

void optrRegisterDetachField(SOperatorInfo* pOperator, SSDataBlock** ppField) {
  if (pOperator == NULL || ppField == NULL) {
    return;
  }

  optrRegisterResField(pOperator, ppField);

  if (pOperator->pResField == ppField) {
    pOperator->detachResField = true;
  } else if (pOperator->pAltResField == ppField) {
    pOperator->detachAltResField = true;
  }
}

/*
 * Get a usable output block: one from the task pool if there is one, otherwise a fresh allocation
 * from the operator's own output descriptor.
 *
 * The pool is popped without looking at layout because everything in it came from this task's root
 * operator, and a task has exactly one root. The only thing a pooled block may be short of is
 * capacity, which is grown in place -- a realloc is still cheaper than a block construction, and
 * the alternative (discard and reallocate) would make the pool pointless.
 */
static int32_t optrRefillBlockCapacity(SOperatorInfo* pOperator, SSDataBlock** ppField) {
  const SPhysiNode* pPhyNode = (const SPhysiNode*)pOperator->pPhyNode;
  if (pPhyNode == NULL || pPhyNode->pOutputDataBlockDesc == NULL) {
    qError("%s operator %s(%d) has no output descriptor, cannot refill its result block",
           GET_TASKID(pOperator->pTaskInfo), pOperator->name, pOperator->operatorType);
    return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  }

  int32_t capacity = pOperator->handoffCapacity;
  if (capacity <= 0) {
    capacity = pOperator->resultInfo.capacity;
  }
  if (capacity <= 0) {
    capacity = 1;
  }

  SSDataBlock* pNew = optrBlockPoolGet(pOperator->pBlockPool);  // GET
  if (pNew == NULL) {
    pNew = createDataBlockFromDescNode((void*)pPhyNode->pOutputDataBlockDesc);
    if (pNew == NULL) {
      return terrno != 0 ? terrno : TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
    }
  } else {
    // Same reason a freshly built block gets it: consumers such as dynqueryctrl match columns
    // against the descriptor's block id, and a pooled block may have been stamped by an earlier
    // round of a different query on this task.
    pNew->info.id.blockId = pPhyNode->pOutputDataBlockDesc->dataBlockId;
  }

  int32_t code = blockDataEnsureCapacity(pNew, (uint32_t)capacity);
  if (code != TSDB_CODE_SUCCESS) {
    blockDataDestroy(pNew);
    return code;
  }

  *ppField = pNew;
  return TSDB_CODE_SUCCESS;
}

/*
 * Put a fresh block into one output field if -- and only if -- that field still holds the block
 * that was just handed to the consumer.
 *
 * This is the whole "refill" operation: compare one pointer, drop it, get another. There is no
 * registry to walk and no ownership to swap -- the field is the operator's own pointer, and the
 * block it held now belongs to somebody else.
 */
int32_t optrRefillBlockField(SOperatorInfo* pOperator, SSDataBlock** ppField, SSDataBlock* pHandedOff) {
  if (pOperator == NULL || ppField == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }

  // Only the field that still owns the handed-off block is ours to replace. A field holding a
  // different block belongs to the operator (it is scratch, or a buffer the next round reuses)
  // and must be left exactly as it is.
  if (*ppField != pHandedOff) {
    return TSDB_CODE_SUCCESS;
  }

  // The consumer owns the old pointer now: no reads, no cleanup, no free. Drop the reference
  // first, unconditionally, so no error path below can leave the operator pointing at it.
  *ppField = NULL;

  // Nothing to refill if the operator is finished: it will not produce again, and the field must
  // not keep pointing at a block the consumer now owns.
  if (pOperator->status == OP_EXEC_DONE) {
    return TSDB_CODE_SUCCESS;
  }

  return optrRefillBlockCapacity(pOperator, ppField);
}

/*
 * Detach-only: drop the operator's reference without allocating a replacement. Used for fields the
 * operator keeps its own bookkeeping for (it frees whatever the field points at on the next round),
 * so publishing a fresh block there would be wrong.
 */
static void optrDetachBlockField(SSDataBlock** ppField, SSDataBlock* pHandedOff) {
  if (ppField != NULL && *ppField == pHandedOff) {
    *ppField = NULL;
  }
}

int32_t optrRefillRegisteredRes(SOperatorInfo* pOperator, SSDataBlock* pHandedOff) {
  if (pOperator == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }

  // Two pointer comparisons, in order. At most one field can hold the handed-off block, so the
  // second comparison is a no-op unless this operator published its alternate output this round.
  SSDataBlock** fields[2] = {pOperator->pResField, pOperator->pAltResField};
  bool          detach[2] = {pOperator->detachResField, pOperator->detachAltResField};

  for (int32_t i = 0; i < 2; ++i) {
    if (fields[i] == NULL) {
      continue;
    }

    if (detach[i]) {
      optrDetachBlockField(fields[i], pHandedOff);
      continue;
    }

    int32_t code = optrRefillBlockField(pOperator, fields[i], pHandedOff);
    if (code != TSDB_CODE_SUCCESS) {
      return code;
    }
  }

  return TSDB_CODE_SUCCESS;
}

int32_t optrRefillUnsupported(SOperatorInfo* pOperator, SSDataBlock* pHandedOff) {
  (void)pHandedOff;
  if (pOperator == NULL) {
    return TSDB_CODE_QRY_BLOCK_HANDOFF_UNSUPPORTED;
  }
  qError("%s operator %s(%d) was asked to refill its result block but does not implement block handoff",
         GET_TASKID(pOperator->pTaskInfo), pOperator->name, pOperator->operatorType);
  return TSDB_CODE_QRY_BLOCK_HANDOFF_UNSUPPORTED;
}

/*
 * Scanner refill.
 *
 * A scanner writes through its reader straight into the block it publishes, so unlike every other
 * operator it cannot simply drop the pointer: the next tsdNextDataBlock would fill memory the
 * consumer now owns. The replacement is therefore a fresh block of the same layout -- the scanner
 * keeps a never-published template for exactly this, since the handed-off block may not be read --
 * and the reader is rebound to it.
 *
 * `ppProto` holds that template. It is the only block this helper reads.
 */
static int32_t optrRefillScanBlock(SOperatorInfo* pOperator, SSDataBlock** ppResBlock, SSDataBlock** ppProto,
                                   void** ppReader) {
  if (*ppResBlock == NULL) {
    return TSDB_CODE_SUCCESS;
  }

  /*
   * The block in *ppResBlock belongs to the consumer now. Detach it before any fallible work so
   * an allocation failure cannot leave the operator owning a block it has already handed off.
   */
  *ppResBlock = NULL;

  if (ppProto == NULL || *ppProto == NULL) {
    qError("%s operator %s(%d) has no refill template for its scan block", GET_TASKID(pOperator->pTaskInfo),
           pOperator->name, pOperator->operatorType);
    return TSDB_CODE_QRY_BLOCK_HANDOFF_UNSUPPORTED;
  }

  /*
   * Reuse a block the consumer has already returned before building one from the template.
   * Every block in the task pool came from this root scan, so its layout is the scan's own and
   * it was prepared for the reader in an earlier round. Cloning the template on every handoff
   * would allocate one block per published block: the returned ones are then parked until task
   * teardown, and a long scan's peak memory grows with the data it reads instead of with the
   * blocks in flight. The template stays as the cold-start path.
   */
  SSDataBlock* pNew = optrBlockPoolGet(pOperator->pBlockPool);
  if (pNew != NULL) {
    // A returned block may have belonged to a different layout (an earlier dynamic-schema round
    // or a multi-group marker); only a same-layout block may stand in for the scan's result.
    if (taosArrayGetSize(pNew->pDataBlock) != taosArrayGetSize((*ppProto)->pDataBlock)) {
      blockDataDestroy(pNew);
      pNew = NULL;
    } else {
      pNew->info.id.blockId = (*ppProto)->info.id.blockId;
    }
  }
  int32_t code = TSDB_CODE_SUCCESS;
  if (pNew == NULL) {
    code = createOneDataBlock(*ppProto, false, &pNew);
    if (code != TSDB_CODE_SUCCESS) {
      return code;
    }
  }

  int32_t capacity = pOperator->handoffCapacity > 0 ? pOperator->handoffCapacity : pOperator->resultInfo.capacity;
  code = blockDataEnsureCapacity(pNew, (uint32_t)(capacity > 0 ? capacity : 1));
  if (code != TSDB_CODE_SUCCESS) {
    blockDataDestroy(pNew);
    return code;
  }

  *ppResBlock = pNew;

  // The reader must write into the replacement, not into the block the consumer owns.
  if (ppReader != NULL && *ppReader != NULL && pOperator->pTaskInfo != NULL) {
    pOperator->pTaskInfo->storageAPI.tsdReader.tsdReaderSetDatablock(*ppReader, pNew);
  }

  return TSDB_CODE_SUCCESS;
}

int32_t optrRefillTableScanRes(SOperatorInfo* pOperator, SSDataBlock* pHandedOff) {
  if (pOperator == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }

  STableScanInfo* pInfo = pOperator->info;
  if (pInfo == NULL) {
    return TSDB_CODE_SUCCESS;
  }

  // pResBlock is the block the reader is bound to and the only field this scan refills, so it is
  // the one that needs a replacement plus a reader rebind.
  if (pInfo->pResBlock == pHandedOff) {
    return optrRefillScanBlock(pOperator, &pInfo->pResBlock, &pInfo->pResProto, (void**)&pInfo->base.dataReader);
  }

  // A dense virtual-table block is built fresh on every round from the source block, so the next
  // round would destroy -- not refill -- whatever this field points at. Detaching is therefore the
  // only correct action: allocating a replacement would just leak it.
  if (pInfo->pVstbOutputBlock == pHandedOff) {
    pInfo->pVstbOutputBlock = NULL;
    return TSDB_CODE_SUCCESS;
  }

  // The multi-group EOG marker is a reusable empty block, refilled once per group. The next group
  // needs a marker object of its own, or qSetMultiGroupEogBlock would clean a block the consumer
  // now owns.
  if (pInfo->pGroupEndBlock == pHandedOff) {
    /* The marker now belongs to the consumer; do not leave a dangling owner on failure. */
    pInfo->pGroupEndBlock = NULL;
    SSDataBlock* pNew = NULL;
    int32_t      code = createDataBlock(&pNew);
    if (code != TSDB_CODE_SUCCESS) {
      return code;
    }
    pInfo->pGroupEndBlock = pNew;
    return TSDB_CODE_SUCCESS;
  }

  // Nothing else in this operator is ever published, so the block did not come from here.
  qError("%s operator %s(%d) was handed a block it does not publish", GET_TASKID(pOperator->pTaskInfo),
         pOperator->name, pOperator->operatorType);
  return TSDB_CODE_QRY_BLOCK_HANDOFF_PROTOCOL;
}

int32_t optrRefillTableMergeScanRes(SOperatorInfo* pOperator, SSDataBlock* pHandedOff) {
  if (pOperator == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }

  STableMergeScanInfo* pInfo = pOperator->info;
  if (pInfo == NULL || pInfo->pResBlock != pHandedOff) {
    return TSDB_CODE_SUCCESS;
  }

  // pResBlock is filled by the sort handle rather than by a reader, so there is no reader to
  // rebind; pReaderBlock and pSortInputBlock are internal staging blocks that are never published.
  return optrRefillScanBlock(pOperator, &pInfo->pResBlock, &pInfo->pResProto, NULL);
}


int32_t optrVerifyBlockHandoffSupport(SOperatorInfo* pOperator, const SPhysiNode* pPhyNode) {
  if (pOperator == NULL || pPhyNode == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }

  pOperator->blockHandoff = pPhyNode->blockHandoff;

  if (pPhyNode->blockHandoff == BLOCK_HANDOFF_UNSET) {
    qError("%s operator %s(%d) reached the executor without a block handoff decision", GET_TASKID(pOperator->pTaskInfo),
           pOperator->name, pOperator->operatorType);
    return TSDB_CODE_QRY_BLOCK_HANDOFF_INVALID_PLAN;
  }

  if (pPhyNode->blockHandoff == BLOCK_HANDOFF_TRANSFER && !optrHasRefillResultFn(pOperator)) {
    qError("%s operator %s(%d) is planned for block handoff but does not implement refill",
           GET_TASKID(pOperator->pTaskInfo), pOperator->name, pOperator->operatorType);
    return TSDB_CODE_QRY_BLOCK_HANDOFF_UNSUPPORTED;
  }

  return TSDB_CODE_SUCCESS;
}

void qReturnHandoffBlock(qTaskInfo_t tinfo, SSDataBlock* pBlock) {
  if (pBlock == NULL) {
    return;
  }

  SExecTaskInfo* pTaskInfo = (SExecTaskInfo*)tinfo;
  if (pTaskInfo == NULL) {
    // The producer is gone. Nothing can reuse the block, so release it here.
    blockDataDestroy(pBlock);
    return;
  }

  optrBlockPoolPut(&pTaskInfo->blockPool, pBlock);
}

SSDataBlock* qGetHandoffBlock(qTaskInfo_t tinfo) {
  SExecTaskInfo* pTaskInfo = (SExecTaskInfo*)tinfo;
  if (pTaskInfo == NULL) {
    return NULL;
  }
  return optrBlockPoolGet(&pTaskInfo->blockPool);
}

/*
 * The scheduler's lookup, installed once at start-up. It is the only code that can turn the ids a
 * block carries back into a live producer, and it lives above this library, so it arrives as a
 * function pointer rather than a link-time dependency.
 */
static qBlockOriginReturnFp gBlockOriginReturn = NULL;
static qBlockOriginGetFp    gBlockOriginGet = NULL;

void qSetBlockOriginReturnFn(qBlockOriginReturnFp fp) { gBlockOriginReturn = fp; }
void qSetBlockOriginGetFn(qBlockOriginGetFp fp) { gBlockOriginGet = fp; }

/*
 * Pop one recycled block from the producer's pool. NULL means "allocate fresh": either the pool
 * is empty, the producer is gone, or no resolver is installed.
 */
SSDataBlock* qGetHandoffBlockByIds(const SLocalBlockOrigin* pOrigin) {
  if (pOrigin == NULL || gBlockOriginGet == NULL) {
    return NULL;
  }
  return gBlockOriginGet(pOrigin);
}
static qGrowParaShardsFp gGrowParaShards = NULL;

void qSetGrowParaShardsFn(qGrowParaShardsFp fp) { gGrowParaShards = fp; }

int32_t qGrowParaShards(qTaskInfo_t tinfo, int32_t requestedShardCount) {
  SExecTaskInfo* pTaskInfo = (SExecTaskInfo*)tinfo;
  if (NULL == pTaskInfo || NULL == pTaskInfo->pGrowHandle || NULL == gGrowParaShards ||
      requestedShardCount <= 0) {
    return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  }
  return gGrowParaShards(pTaskInfo->pGrowHandle, requestedShardCount);
}


void qReturnHandoffBlockByIds(const SLocalBlockOrigin* pOrigin, SSDataBlock* pBlock) {
  if (pBlock == NULL) {
    return;
  }
  // The producer is asked first and always: going home costs a pointer swap, while being destroyed
  // forces the next round to allocate again.
  if (pOrigin != NULL && gBlockOriginReturn != NULL &&
      gBlockOriginReturn(pOrigin, pBlock) == TSDB_CODE_SUCCESS) {
    return;
  }

  // No producer to return to: the task is gone, or the block never came from one. Either way the
  // caller is its only holder now, so releasing it here is what keeps it from leaking.
  blockDataDestroy(pBlock);
}
