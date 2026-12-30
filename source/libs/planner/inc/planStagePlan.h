/*
 * Copyright (c) 2026 TAOS Data, Inc. <jhtao@taosdata.com>
 *
 * SPDX-License-Identifier: AGPL-3.0-or-later
 */

#ifndef _TD_PLAN_STAGE_PLAN_H_
#define _TD_PLAN_STAGE_PLAN_H_

#include <stdbool.h>
#include <stdint.h>

#include "planCost.h"
#include "tmsg.h"

#ifdef __cplusplus
extern "C" {
#endif

/*
 * Global stage path selection.
 *
 * A query is a chain of parallel stages (scan -> aggregate -> exchange -> sort -> root).
 * For every stage the planner enumerates (dimension, method, output mode, fetch mode, shard
 * count) and picks the combination with the lowest total path cost. The search is a beam DP over
 * the chain: a stage's output mode constrains how the next stage may consume its result, so the
 * locally cheapest stage is not always part of the cheapest path.
 *
 * There is no fixed subplan budget and no active-query based scaling. Capacity is expressed by
 * the per-boundary taskCap (the capability the runtime can actually grant this stage), which is a
 * hard bound for the shard count only, never a planning target.
 */

typedef enum {
  PLAN_STAGE_DIM_TABLE = 0,
  PLAN_STAGE_DIM_GROUP,
  PLAN_STAGE_DIM_TIME_RANGE,
  PLAN_STAGE_DIM_EXCHANGE,
  PLAN_STAGE_DIM_KEY_HASH,
  PLAN_STAGE_DIM_KEY_RANGE,
  PLAN_STAGE_DIM_TAG_VALUE,
  PLAN_STAGE_DIM_TAG_INDEX,
  PLAN_STAGE_DIM_BLOCK_RANGE,
  PLAN_STAGE_DIM_DURATION,
  PLAN_STAGE_DIM_PARTITION_OUTPUT,
  PLAN_STAGE_DIM__COUNT,
} EPlanStageDimension;

enum {
  PLAN_STAGE_POS_SCAN = 1 << 0,
  PLAN_STAGE_POS_AGG = 1 << 1,
  PLAN_STAGE_POS_WINDOW = 1 << 2,
  PLAN_STAGE_POS_JOIN = 1 << 3,
  PLAN_STAGE_POS_SORT = 1 << 4,
  PLAN_STAGE_POS_EXCHANGE = 1 << 5,
  PLAN_STAGE_POS_ROOT = 1 << 6,
  PLAN_STAGE_POS_PARTITION = 1 << 7,
  PLAN_STAGE_POS_ANY = 0x7fffffff,
};

#define PLAN_STAGE_OUTPUT_NONE (1U << OUTPUT_SHARD_NONE)
#define PLAN_STAGE_OUTPUT_KEEP (1U << OUTPUT_SHARD_KEEP_INPUT)
#define PLAN_STAGE_OUTPUT_STATIC_ROUTE (1U << OUTPUT_SHARD_STATIC_ROUTE)
#define PLAN_STAGE_OUTPUT_HASH_GROUP (1U << OUTPUT_SHARD_HASH_GROUP)

typedef struct {
  const char *name;
  uint32_t    positions;    // bit mask of PLAN_STAGE_POS_*
  uint32_t    outputModes;  // bit mask of PLAN_STAGE_OUTPUT_*
  // Whether the executor/protocol path for this dimension exists today. A rule that is not
  // implemented stays in the registry (so EXPLAIN and tests can see it) but the selector never
  // picks it.
  bool implemented;
} SPlanStageDimensionRule;

typedef struct {
  EPlanStageDimension dimension;
  EParaExecMethod     method;
  EOutputShardMode    outputMode;
  EParaFetchMode      fetchMode;
  int32_t             shards;
  double              stageUs;
  double              handoffUs;
  double              downstreamUs;
  double              totalUs;  // stageUs + handoffUs + downstreamUs
} SPlanStageChoice;

typedef struct {
  // One operator boundary that may become a parallel stage. rows/blocks/groups are the
  // cardinality estimates at the input of this operator.
  uint32_t position;  // one PLAN_STAGE_POS_* value
  int32_t  opType;    // ENodeType, used to look up the operator cost coefficient
  double   rows;
  double   blocks;
  double   groups;
  double   skew;
  int32_t  candidateShards;  // total shards the data can be divided into
  int32_t  taskCap;          // simultaneous tasks the runtime can grant this stage
  double   downstreamUs;     // cost after this stage, already estimated by the caller
  uint32_t allowedDimensions;  // bit mask of (1 << EPlanStageDimension); 0 means all
  uint32_t allowedOutputModes;  // bit mask of PLAN_STAGE_OUTPUT_*; 0 means the dimension rule
  // Per-dimension capacity; 0 means "same as candidateShards". Used to expose what the runtime
  // can really divide -- e.g. a single-table scan can only make one TABLE shard while its time
  // axis may hold many FILE_SET shards.
  int32_t  dimensionCaps[PLAN_STAGE_DIM__COUNT];
  bool     orderedOutput;      // caller requires a globally ordered result
} SPlanStageBoundary;

#define PLAN_STAGE_MAX_BOUNDARIES 32
#define PLAN_STAGE_MAX_STATES 24

typedef struct {
  int32_t          count;
  SPlanStageChoice choices[PLAN_STAGE_MAX_BOUNDARIES];
  double           totalUs;
} SPlanStagePath;

/*
 * Selects the cheapest stage path. Returns 0 on success and a negative error code when a boundary
 * has no legal choice. The output is deterministic: equal-cost paths are broken by dimension,
 * output mode, shard count, then method, all in ascending enum order.
 */
int32_t planStageSelectPath(const SPlanCostCoeffs *pCoeffs, const SPlanStageBoundary *pBoundaries,
                            int32_t numOfBoundaries, SPlanStagePath *pPath);

/* Dimension registry, exposed for EXPLAIN and unit tests. */
const SPlanStageDimensionRule *planStageDimensionRule(EPlanStageDimension dimension);
int32_t                        planStageNumDimensions(void);

/* Name helpers used by diagnostics. */
const char *planStageDimensionName(EPlanStageDimension dimension);
const char *planStageOutputName(EOutputShardMode mode);

#ifdef __cplusplus
}
#endif

#endif  // _TD_PLAN_STAGE_PLAN_H_
