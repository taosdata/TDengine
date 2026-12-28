/*
 * Copyright (c) 2026 TAOS Data, Inc. <jhtao@taosdata.com>
 *
 * SPDX-License-Identifier: AGPL-3.0-or-later
 *
 * This program is free software: you can redistribute it and/or modify
 * it under the terms of the GNU Affero General Public License, version 3
 * or later, as published by the Free Software Foundation.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU Affero General Public License for more details.
 *
 * You should have received a copy of the GNU Affero General Public License
 * along with this program.  If not, see <http://www.gnu.org/licenses/>.
 */

#ifndef _TD_QCOST_H_
#define _TD_QCOST_H_

#include <stdbool.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

/*
 * The cost cache is a client-side module, deliberately separate from the catalog's schema cache:
 * it has its own storage, locking, lookup and invalidation. Callers gate access on
 * queryCostCacheEnable; this module only stores and returns what it is given.
 */

typedef enum {
  QCOST_META_UNKNOWN = 0,  // not available
  QCOST_META_ESTIMATE,     // derived from block index / SMA / defaults
  QCOST_META_EXACT         // metadata directly provides the value
} EQCostMetaAccuracy;

typedef struct {
  int32_t            vgId;
  int64_t            numOfTables;
  int64_t            numOfGroups;
  int64_t            numOfRows;
  int64_t            numOfBlocks;
  int64_t            numOfBytes;
  int32_t            avgRowBytes;
  int64_t            minTs;
  int64_t            maxTs;
  int64_t            tagCardinality;  // -1 when unknown
  EQCostMetaAccuracy rowsAccuracy;
  EQCostMetaAccuracy tagAccuracy;
  uint64_t           catalogEpoch;
  uint64_t           blockVersion;
  int64_t            updatedAtMs;     // when the value was acquired; 0 means "now on put"
} SQCostVgroupStats;

/* Returns true when a fresh entry exists; copies it into pOut. */
bool qcostGetVgroupStats(const char *dbFName, int32_t vgId, SQCostVgroupStats *pOut);

/* Stores/replaces one entry. Returns TSDB_CODE_SUCCESS or an error code. */
int32_t qcostPutVgroupStats(const char *dbFName, const SQCostVgroupStats *pStats);

/* Removes one entry, all entries of a database, or everything. */
void qcostInvalidateVgroupStats(const char *dbFName, int32_t vgId);
void qcostInvalidateDbStats(const char *dbFName);
void qcostClearStats(void);

/* Number of cached vgroup entries; useful for diagnostics and tests. */
int32_t qcostStatsSize(void);

/*
 * Long-lived metadata summaries for stage planning.
 *
 * Unlike the vgroup stats above, these entries are not expired by a short TTL. They are refreshed
 * when catalog/table-list/block versions move, and are bounded by an LRU capacity instead. A
 * summary exists at three scopes (vnode, super table, normal table) and may carry per-dimension
 * statistics used to decide how a stage can be divided.
 */
typedef enum {
  QCOST_SUMMARY_SCOPE_UNKNOWN = 0,
  QCOST_SUMMARY_SCOPE_VNODE,
  QCOST_SUMMARY_SCOPE_SUPERTABLE,
  QCOST_SUMMARY_SCOPE_TABLE,
} EQCostSummaryScope;

typedef enum {
  QCOST_DIM_TABLE = 0,
  QCOST_DIM_GROUP,
  QCOST_DIM_TIME_RANGE,
  QCOST_DIM_KEY_HASH,
  QCOST_DIM_KEY_RANGE,
  QCOST_DIM_TAG_VALUE,
  QCOST_DIM_TAG_INDEX,
  QCOST_DIM_BLOCK_RANGE,
  QCOST_DIM_FILE_SET,
  QCOST_DIM_PARTITION_OUTPUT,
  QCOST_DIM__COUNT,
} EQCostDimension;

typedef struct {
  int32_t            dimension;  // EQCostDimension
  int64_t            numOfUnits; // keys, ranges, blocks or files, depending on the dimension
  int64_t            numOfRows;
  int64_t            numOfBlocks;
  int64_t            minValue;   // inclusive lower bound of the dimension's ordering key
  int64_t            maxValue;   // inclusive upper bound; both are 0 when not applicable
  EQCostMetaAccuracy accuracy;
} SQCostDimensionStats;

#define QCOST_SUMMARY_MAX_DIMENSIONS 10

typedef struct {
  int32_t                  scope;  // EQCostSummaryScope
  int32_t                  tableType;
  int32_t                  vgId;
  uint64_t                 tableId;
  uint64_t                 stableId;
  uint64_t                 catalogEpoch;
  uint64_t                 tableListVersion;
  uint64_t                 blockVersion;
  int64_t                  numOfRows;
  int64_t                  numOfBlocks;
  int64_t                  numOfFiles;
  int64_t                  minTs;
  int64_t                  maxTs;
  int64_t                  tagCardinality;
  int64_t                  fileMinFid;
  int64_t                  fileMaxFid;
  EQCostMetaAccuracy       rowsAccuracy;
  EQCostMetaAccuracy       tagAccuracy;
  int32_t                  numOfDimensions;
  SQCostDimensionStats     dimensions[QCOST_SUMMARY_MAX_DIMENSIONS];
  int64_t                  updatedAtMs;  // 0 means "now on put"; no TTL is applied
} SQCostSummary;

/* Stores or refreshes one summary. A write whose epoch/version fields are older than the cached
 * entry is ignored so a late response cannot overwrite newer metadata. */
int32_t qcostPutSummary(const char *dbFName, const SQCostSummary *pSummary);

/* Looks up one scope. Returns false on miss or invalid parameters. */
bool qcostGetSummary(const char *dbFName, uint64_t tableId, int32_t vgId, int32_t scope,
                     SQCostSummary *pOut);

/* Invalidation: one scope, one table across scopes, one database, or everything. */
void qcostInvalidateSummary(const char *dbFName, uint64_t tableId, int32_t vgId, int32_t scope);
void qcostInvalidateTableSummaries(const char *dbFName, uint64_t tableId);
void qcostInvalidateDbSummaries(const char *dbFName);
void qcostClearSummaries(void);
int32_t qcostSummarySize(void);

/* Dimension statistics helpers. Set replaces an existing entry for the same dimension. */
const SQCostDimensionStats *qcostSummaryGetDimension(const SQCostSummary *pSummary, int32_t dimension);
bool qcostSummarySetDimension(SQCostSummary *pSummary, const SQCostDimensionStats *pStats);


/*
 * Manual EXPLAIN ANALYZE calibration cache.
 *
 * A sample is the measurement of one operator instance. Entries are keyed by normalized query
 * signature, plan fingerprint, data epoch and environment fingerprint, so a measurement only
 * replaces static coefficients for the exact plan shape and environment that produced it. All four
 * fields participate in the key; a mismatch is a miss, never a rescale.
 */
typedef struct {
  int32_t opType;
  double  usPerInputRow;
  double  selectivity;
  double  startupUs;
  double  waitRatio;
  int64_t inputRows;
  int64_t outputRows;
} SQCostCalibrationSample;

typedef struct {
  double  usPerInputRow;
  double  selectivity;
  double  startupUs;
  double  waitRatio;
  int32_t sampleCount;
  int64_t inputRows;
} SQCostCalibration;

/* FNV-1a hash of SQL after literals are replaced and irrelevant whitespace is folded. */
uint64_t qcostQuerySignature(const char *sql);
/* Signature of the statement behind an EXPLAIN [ANALYZE] [VERBOSE] prefix. The planner and the
 * client both use this so a measurement recorded by the client is keyed exactly like the plan that
 * produced it. */
uint64_t qcostExplainQuerySignature(const char *sql);
/* Exact FNV-1a hash; used for an already canonical plan/AST fingerprint. */
uint64_t qcostFingerprintText(const char *text);
/* Version + query threads + per-task cap + block-handoff mode, folded into one 64-bit value. */
uint64_t qcostEnvironmentFingerprint(const char *version, int32_t queryThreads, int32_t taskCap,
                                     bool localBlockExchange);

/*
 * Client-side EXPLAIN result extraction.
 *
 * The client sees the textual EXPLAIN/EXPLAIN ANALYZE result and turns the machine-readable
 * fields the server prints (`compute=`, `input_rows_total=`, ...) into operator samples. Parsing is
 * deliberately permissive: unknown lines are ignored, and a sample is only produced when both a
 * timing and an input row count are available. The caller decides whether and where to store them.
 */
typedef struct {
  int32_t opType;
  int64_t inputRows;
  int64_t outputRows;
  double  usPerInputRow;
  double  selectivity;
  double  startupUs;
  double  waitRatio;
} SQCostExplainSample;

/* Returns the number of samples written, or a negative error code. pLines must remain valid for
 * the duration of the call; each line may be indented exactly as the server printed it. */
int32_t qcostExtractExplainSamples(const char *const *pLines, int32_t numOfLines,
                                   SQCostExplainSample *pOut, int32_t capacity);

int32_t qcostPutCalibration(uint64_t querySignature, uint64_t planFingerprint, uint64_t dataEpoch,
                            uint64_t envFingerprint, const SQCostCalibrationSample *pSample);
bool qcostGetCalibration(uint64_t querySignature, uint64_t planFingerprint, uint64_t dataEpoch,
                         uint64_t envFingerprint, int32_t opType, SQCostCalibration *pOut);
void    qcostInvalidateCalibration(uint64_t querySignature);
void    qcostClearCalibrations(void);
int32_t qcostCalibrationSize(void);

#ifdef __cplusplus
}
#endif

#endif  // _TD_QCOST_H_
