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

// extConnector.h  -  public API for the federated query external connector
//
// Location: include/libs/extconnector/extConnector.h
// Included by: include/libs/nodes/querynodes.h

#ifndef _TD_EXT_CONNECTOR_H_
#define _TD_EXT_CONNECTOR_H_

#ifdef __cplusplus
extern "C" {
#endif

#include "tcommon.h"  // SSDataBlock
#include "tmsg.h"   // EExtSourceType, TSDB_* length constants

// ---------------------------------------------------------------------------
// Forward declarations for types defined in other headers
// ---------------------------------------------------------------------------
typedef struct SExtTableNode         SExtTableNode;         // querynodes.h
typedef struct SFederatedScanPhysiNode SFederatedScanPhysiNode;  // plannodes.h
typedef struct SInfluxQLRender       SInfluxQLRender;
typedef struct SExtColTypeMapping    SExtColTypeMapping;    // plannodes.h
typedef struct SNode                 SNode;

// ---------------------------------------------------------------------------
// Opaque handle types
// ---------------------------------------------------------------------------
typedef struct SExtConnectorHandle   SExtConnectorHandle;
typedef struct SExtQueryHandle       SExtQueryHandle;

// ---------------------------------------------------------------------------
// EExtSQLDialect  [DS section 6.2.6, global-interface.md section 1.6]
// Moved to tmsg.h so that nodes/plannodes.h can use it without depending on
// extConnector.h.  tmsg.h is already included above via tcommon.h  ->  tmsg.h.
// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// SExtSourceCapability  [DS section 6.2.2]
// Filled by extConnectorGetCapabilities; stored in SExtTableNode.
// NOTE: The struct is defined in tmsg.h (included above) to avoid a circular
// include between extConnector.h and tmsg.h.
// (SExtSourceCapability is used by SExtSourceInfo in tmsg.h.)

// ---------------------------------------------------------------------------
// SExtConnectorError  [DS section 5.3.11]
// Passed as an output parameter to exec/fetch functions.
// The Connector fills this on failure; the Executor formats it into
// pRequest->msgBuf so that taos_errstr() can surface the remote error.
// ---------------------------------------------------------------------------
typedef struct SExtConnectorError {
  int32_t tdCode;                             // TSDB_CODE_EXT_* mapped error code
  int8_t  sourceType;                         // EExtSourceType
  char    sourceName[TSDB_EXT_SOURCE_NAME_LEN];    // external source name
  int32_t remoteCode;                         // MySQL errno / gRPC status code
  char    remoteSqlstate[8];                  // PG SQLSTATE (5 chars + NUL); empty for others
  int32_t httpStatus;                         // InfluxDB HTTP status; 0 for non-HTTP sources
  char    remoteMessage[TSDB_EXT_PROVIDER_MSG_LEN];  // raw remote error text; provider ABI, keep 512
} SExtConnectorError;

// ---------------------------------------------------------------------------
// SExtColumnDef / SExtTableMeta  [DS section 6.2.6.6]
// Moved to tmsg.h so that nodes/querynodes.h and nodes source files can use
// them without including extConnector.h (avoiding a nodes  ->  extconnector dep).
// tmsg.h is already included above via tcommon.h  ->  tmsg.h.
// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// SExtSourceCfg  [DS section 6.2.6.2]
// Built from SGetExtSourceRsp; passed to extConnectorOpen.
// ---------------------------------------------------------------------------
typedef struct SExtSourceCfg {
  char           source_name[TSDB_EXT_SOURCE_NAME_LEN];
  EExtSourceType source_type;
  char           host[TSDB_EXT_SOURCE_HOST_LEN];
  int32_t        port;
  char           user[TSDB_EXT_SOURCE_USER_LEN];
  char           password[TSDB_EXT_SOURCE_PASSWORD_LEN];
  char           default_database[TSDB_EXT_SOURCE_DATABASE_LEN];
  char           default_schema[TSDB_EXT_SOURCE_SCHEMA_LEN];
  char           options[TSDB_EXT_SOURCE_OPTIONS_LEN];   // JSON string (key-value pairs)
  int64_t        meta_version;    // source meta version (for connection pool invalidation)
  // Per-source timeout overrides (0 = use global SExtConnectorModuleCfg default).
  // Populated by extConnector from options JSON keys connect_timeout_ms / read_timeout_ms.
  int32_t        conn_timeout_ms;
  int32_t        query_timeout_ms;
} SExtSourceCfg;

// Validate a complete configuration after applying ALTER option deletions.
// This performs no network access and is also available in community builds.
// pDialect is optional and receives the selected dialect only on success.
int32_t extConnectorValidateInfluxOptions(const char *options, const char *schema, EExtSQLDialect *pDialect);
// Also returns the configured 1.8 retention policy, or an empty string when the source uses its remote default.
int32_t extConnectorParseInfluxOptions(const char *options, const char *schema, EExtSQLDialect *pDialect,
                                       char retentionPolicy[TSDB_EXT_INFLUX_RP_LEN]);

// One tag equality of a complete InfluxDB 1.8 series binding.  Both strings are
// borrowed for the duration of the call; the provider quotes and escapes the
// value before it reaches InfluxQL.
typedef struct SExtInfluxTagValue {
  const char *pName;
  const char *pValue;
} SExtInfluxTagValue;

// Borrowed inputs to a single prepared 1.8 scan. SERIES positioning belongs
// to virtual references. The render and its outputs are copied during prepare.
typedef struct SExtInfluxScanSpec {
  const SExtTableNode      *pTable;
  const SInfluxQLRender    *pRender; // optional, borrowed only during prepare
  int64_t                  rowLimit; // auxiliary virtual input limit, never OFFSET
  const SExtTableMeta      *pCurrentMeta; // optional schema fetched during this execution attempt
  const SExtColTypeMapping *pColMappings;
  int32_t                  numColMappings;
  const SNode             *pSeriesCondition;
  // SERIES identity constraint attached to a virtual external table.  It is
  // independent from the trigger PRE_FILTER carried by pExtraFilter.
  const SNode             *pSeriesFilter;
  // Complete series binding as tag equalities (stream readers build one from the
  // tag values of the series they fetch).  When virtualScan+hasSeriesBinding are
  // set, every tag column not listed here is bound to '' - the same contract the
  // SNode form implements.  Ignored when numTagBindings is 0.
  const SExtInfluxTagValue *pTagBindings;
  int32_t                   numTagBindings;
  // Optional row predicate (e.g. the stream PRE_FILTER AST) AND-ed into the
  // scan.  Only the comparison/logic subset the 1.8 provider can render to
  // InfluxQL is accepted; anything else is reported as unsupported.
  const SNode             *pExtraFilter;
  bool                     virtualScan;
  bool                     hasSeriesBinding;
  bool                     timeAscending;
  STimeWindow              scanRange;
  int8_t                   rangePrecision;
  bool                     hasRuntimeRange;
  STimeWindow              runtimeRange;  // half-open; scanRange is inclusive
  int32_t                (*fpGetCancelCode)(void *context);
  void                    *pCancelContext; // borrowed until the prepared scan/result is closed
} SExtInfluxScanSpec;

int32_t extConnectorPrepareInfluxV1Scan(SExtConnectorHandle *pHandle, const SExtInfluxScanSpec *pSpec, char **ppSQL);

// Output block: one NCHAR column per pTagNames entry (NULL when the series omits
// that tag), followed by a TIMESTAMP(ns) column named "time" holding the first
// or latest point time selected by `first`.  A measurement without tag keys
// produces one row and no tag columns.  precision is the stream precision used
// for integer literals
// compared with the primary time column.  When no series matches, *ppOut may be
// NULL or an empty block.
int32_t extConnectorInfluxV1SeriesSnapshot(SExtConnectorHandle *pHandle,
                                           const SExtTableNode *pTable,
                                           const SExtTableMeta *pCurrentMeta,
                                           const char *const   *pTagNames,
                                           int32_t              numTags,
                                           const SNode         *pSeriesFilter,
                                           const SNode         *pRowFilter,
                                           bool                 first,
                                           int8_t               precision,
                                           SSDataBlock        **ppOut);
// Same as extConnectorInfluxV1SeriesSnapshot, with an inclusive lower time
// bound in the stream precision.  The batch first-point probe uses this to ask
// once for every series' first point after the common watermark.
int32_t extConnectorInfluxV1SeriesSnapshotAfter(SExtConnectorHandle *pHandle,
                                                const SExtTableNode *pTable,
                                                const SExtTableMeta *pCurrentMeta,
                                                const char *const   *pTagNames,
                                                int32_t              numTags,
                                                const SNode         *pSeriesFilter,
                                                const SNode         *pRowFilter,
                                                bool                 first,
                                                int8_t               precision,
                                                int64_t              timeLower,
                                                SSDataBlock        **ppOut);

// Render from known metadata without opening a connection. The caller owns the returned SQL.
int32_t extConnectorRenderInfluxV1SQL(const SExtInfluxScanSpec *pSpec, const SExtTableMeta *pMeta,
                                     const char *database, const char *rp, bool *pEmpty, char **ppSQL);

// ---------------------------------------------------------------------------
// SExtConnectorModuleCfg  [DS section 6.2.6.1]
// Passed once to extConnectorModuleInit during taosd startup.
// ---------------------------------------------------------------------------
typedef struct SExtConnectorModuleCfg {
  int32_t max_pool_size_per_source;
  int32_t conn_timeout_ms;
  int32_t query_timeout_ms;
  int32_t idle_conn_ttl_s;
  int32_t probe_timeout_ms;
} SExtConnectorModuleCfg;

// ---------------------------------------------------------------------------
// External Connector API  [DS section 6.1.2]
// ---------------------------------------------------------------------------

// Module lifecycle (called once at taosd startup / shutdown)
int32_t extConnectorModuleInit(const SExtConnectorModuleCfg *cfg);
void    extConnectorModuleDestroy(void);
bool    extConnectorIsSourceTypeAvailable(EExtSourceType sourceType);

// Connection handle lifecycle
int32_t extConnectorOpen(const SExtSourceCfg *cfg, SExtConnectorHandle **ppHandle);
void    extConnectorClose(SExtConnectorHandle *pHandle);

// Extended connector entry points: pOutErr (optional) receives the connector
// error with the remote-side code/sqlstate/message captured while handling the
// call.  Callers use it to surface the external source's own diagnostics in the
// client-visible error text.  The legacy entry points above are wrappers that
// pass NULL (error text is not needed for internal/background calls).
int32_t extConnectorOpenEx(const SExtSourceCfg *cfg, SExtConnectorHandle **ppHandle,
                           SExtConnectorError *pOutErr);

// Per-thread snapshot of the detail of the most recent failed connector call.
// The real entry points above record it; the Ex variants read it.  It is empty
// when the call succeeded or when a test stub replaced the entry point.
void    extConnectorClearLastError(void);
int32_t extConnectorGetLastError(SExtConnectorError *pOutErr);

// Metadata
int32_t extConnectorGetTableSchema(SExtConnectorHandle *pHandle,
                                   const SExtTableNode  *pTable,
                                   SExtTableMeta       **ppOut);
int32_t extConnectorGetTableSchemaEx(SExtConnectorHandle *pHandle,
                                     const SExtTableNode  *pTable,
                                     SExtTableMeta       **ppOut,
                                     SExtConnectorError *pOutErr);
void             extConnectorFreeTableSchema(SExtTableMeta *pMeta);
SExtTableMeta*   extConnectorCloneTableSchema(const SExtTableMeta *pMeta);

int32_t extConnectorGetCapabilities(SExtConnectorHandle  *pHandle,
                                    const SExtTableNode  *pTable,
                                    SExtSourceCapability *pOut);

// Namespace check (FS section 3.5.7): verify that dbName/schemaName exists on the remote.
// dbName: database (MySQL/Influx) or schema (PG 2-seg).
// schemaName: schema name for PG 3-seg form; NULL for others.
// Returns TSDB_CODE_SUCCESS, TSDB_CODE_EXT_DB_NOT_EXIST, or TSDB_CODE_OPS_NOT_SUPPORT.
int32_t extConnectorCheckNamespace(SExtConnectorHandle *pHandle,
                                   const char          *dbName,
                                   const char          *schemaName);
int32_t extConnectorCheckNamespaceEx(SExtConnectorHandle *pHandle,
                                     const char          *dbName,
                                     const char          *schemaName,
                                     SExtConnectorError  *pOutErr);

// Check whether the current remote connection can apply the named timezone
// while converting a timezone-naive value. Providers that do not implement
// remote timezone conversion report false without failing the query.
int32_t extConnectorSupportsTimezoneConversion(SExtConnectorHandle *pHandle,
                                               const char          *timezone,
                                               bool                *pSupported);

// Query execution
// pSQL is optional: when non-NULL the Connector uses it directly instead of
// regenerating via nodesRemotePlanToSQL (which has no subquery resolve context).
// The Executor MUST pass the pre-generated SQL when pNode->pConditions contains
// REMOTE_VALUE_LIST nodes (IN subquery pushdown path).
// pNode is optional too: stream readers build their own SQL and have no physi
// node, so they pass an explicit timezoneName instead (NULL/"" -> server
// global timezone). pNode->timezone wins when both are supplied.
int32_t extConnectorExecQuery(SExtConnectorHandle              *pHandle,
                              const SFederatedScanPhysiNode    *pNode,
                              const char                       *timezoneName,
                              const char                       *pSQL,
                              SExtQueryHandle                 **ppQHandle,
                              SExtConnectorError               *pOutErr);

int32_t extConnectorFetchBlock(SExtQueryHandle          *pQHandle,
                               const SExtColTypeMapping *pColMappings,
                               int32_t                   numColMappings,
                               SSDataBlock             **ppOut,
                               SExtConnectorError       *pOutErr);

void extConnectorCloseQuery(SExtQueryHandle *pQHandle);

// Pool management
// Remove and destroy the connection pool for the given source name.
// Called when DROP EXTERNAL SOURCE succeeds to release idle connections immediately.
void extConnectorPoolRemove(const char *sourceName);

// Dynamic config update  -  call after ALTER DNODE SET changes federatedQuery* params.
// Updates the module-level config snapshot so that newly-created pools pick up
// the latest values without requiring a taosd restart.
void extConnectorUpdateModuleCfg(const SExtConnectorModuleCfg *cfg);

// Fault tolerance
bool extConnectorIsRetryable(int32_t errCode);

#ifdef __cplusplus
}
#endif

#endif  // _TD_EXT_CONNECTOR_H_
