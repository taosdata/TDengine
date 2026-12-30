/*
 * Copyright (c) 2025 TAOS Data, Inc. <jhtao@taosdata.com>
 *
 * SPDX-License-Identifier: AGPL-3.0-or-later
 */

#ifndef TDENGINE_STREAM_SHARED_PLAN_H
#define TDENGINE_STREAM_SHARED_PLAN_H

#include <stdbool.h>
#include <stdint.h>

#include "nodes.h"
#include "querynodes.h"
#include "tcommon.h"
#include "streamReader.h"

#ifdef __cplusplus
extern "C" {
#endif

/*
 * Dnode-level immutable plan bundles shared by every Reader of the same stream
 * across the vnodes of this dnode.
 *
 * Ownership: the bundle owns the parsed ASTs and the parsed column lists.
 * Readers only borrow them and must never modify or free them. Fields that are
 * rewritten during Reader initialization (the filter condition tree) are cloned
 * per Reader by the caller.
 */

typedef struct SStreamSharedTriggerPlan {
  int64_t   streamId;
  uint64_t  hash;
  int32_t   refs;       // atomic
  int64_t   lastUsedMs; // diagnostics only; the registry has no TTL eviction
  SSubplan* triggerAst;      // owned
  SSubplan* calcCacheAst;    // owned
  SNodeList* partitionCols;  // owned
  SNodeList* rollupTagCols;  // owned
  bool       groupByTbname;
  bool       isRollupReader;
  STimeWindow twindows;
} SStreamSharedTriggerPlan;

typedef struct SStreamSharedCalcPlan {
  int64_t   streamId;
  uint64_t  hash;
  int32_t   refs;       // atomic
  int64_t   lastUsedMs; // diagnostics only; the registry has no TTL eviction
  SSubplan* calcAst;    // owned; the plan text is regenerated on demand
} SStreamSharedCalcPlan;

/* Temporary kill switch: TD_STREAM_SHARED_PLAN=0 falls back to per-Reader
 * parsing. Default is enabled. */
bool stSharedPlanEnabled(void);

int32_t stSharedTriggerPlanAcquire(int64_t streamId, const SStreamReaderDeployMsg* pMsg,
                                   SStreamSharedTriggerPlan** ppPlan);
int32_t stSharedCalcPlanAcquire(int64_t streamId, const SStreamReaderDeployMsg* pMsg,
                                SStreamSharedCalcPlan** ppPlan);
void    stSharedTriggerPlanRelease(SStreamSharedTriggerPlan* pPlan);
void    stSharedCalcPlanRelease(SStreamSharedCalcPlan* pPlan);

#ifdef __cplusplus
}
#endif

#endif /* TDENGINE_STREAM_SHARED_PLAN_H */
