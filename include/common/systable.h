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

#ifndef TDENGINE_SYSTABLE_H
#define TDENGINE_SYSTABLE_H

#ifdef __cplusplus
extern "C" {
#endif

#include "os.h"

#define TSDB_INFORMATION_SCHEMA_DB         "information_schema"
#define TSDB_INS_TABLE_DNODES              "ins_dnodes"
#define TSDB_INS_TABLE_MNODES              "ins_mnodes"
#define TSDB_INS_TABLE_MODULES             "ins_modules"
#define TSDB_INS_TABLE_QNODES              "ins_qnodes"
#define TSDB_INS_TABLE_BACKUP_NODES        "ins_backup_nodes"  // no longer used
#define TSDB_INS_TABLE_SNODES              "ins_snodes"
#define TSDB_INS_TABLE_ANODES              "ins_anodes"
#define TSDB_INS_TABLE_ANODES_FULL         "ins_anodes_full"
#define TSDB_INS_TABLE_XNODES              "ins_xnodes"
#define TSDB_INS_TABLE_XNODE_TASKS         "ins_xnode_tasks"
#define TSDB_INS_TABLE_XNODE_AGENTS        "ins_xnode_agents"
#define TSDB_INS_TABLE_XNODE_JOBS          "ins_xnode_jobs"
#define TSDB_INS_TABLE_XNODES_FULL         "ins_xnodes_full"
#define TSDB_INS_TABLE_BNODES              "ins_bnodes"
#define TSDB_INS_TABLE_ARBGROUPS           "ins_arbgroups"
#define TSDB_INS_TABLE_CLUSTER             "ins_cluster"
#define TSDB_INS_TABLE_DATABASES           "ins_databases"
#define TSDB_INS_TABLE_FUNCTIONS           "ins_functions"
#define TSDB_INS_TABLE_INDEXES             "ins_indexes"
#define TSDB_INS_TABLE_STABLES             "ins_stables"
#define TSDB_INS_TABLE_TABLES              "ins_tables"
#define TSDB_INS_TABLE_TAGS                "ins_tags"
#define TSDB_INS_TABLE_COLS                "ins_columns"
#define TSDB_INS_TABLE_VC_COLS             "ins_virtual_child_columns"
#define TSDB_INS_TABLE_TABLE_DISTRIBUTED   "ins_table_distributed"
#define TSDB_INS_TABLE_TABLE_FIXED_DISTRIBUTED "ins_table_fixed_distributed"
#define TSDB_INS_TABLE_USERS               "ins_users"
#define TSDB_INS_TABLE_USERS_FULL          "ins_users_full"
#define TSDB_INS_TABLE_TOKENS              "ins_tokens"
#define TSDB_INS_TABLE_LICENCES            "ins_grants"
#define TSDB_INS_TABLE_VGROUPS             "ins_vgroups"
#define TSDB_INS_TABLE_VNODES              "ins_vnodes"
#define TSDB_INS_TABLE_CONFIGS             "ins_configs"
#define TSDB_INS_TABLE_DNODE_VARIABLES     "ins_dnode_variables"
#define TSDB_INS_TABLE_CPU_ALLOCATION             "ins_cpu_allocation"
#define TSDB_INS_TABLE_SUBSCRIPTIONS       "ins_subscriptions"
#define TSDB_INS_TABLE_TOPICS              "ins_topics"
#define TSDB_INS_TABLE_STREAMS             "ins_streams"
#define TSDB_INS_TABLE_STREAM_TASKS        "ins_stream_tasks"
#define TSDB_INS_TABLE_STREAM_RECALCULATES "ins_stream_recalculates"
#define TSDB_INS_TABLE_USER_PRIVILEGES     "ins_user_privileges"
#define TSDB_INS_TABLE_VIEWS               "ins_views"
#define TSDB_INS_TABLE_COMPACTS            "ins_compacts"
#define TSDB_INS_TABLE_COMPACT_DETAILS     "ins_compact_details"
#define TSDB_INS_TABLE_SSMIGRATES          "ins_ssmigrates"
#define TSDB_INS_TABLE_BACKUPS             "ins_backups"
#define TSDB_INS_TABLE_LAST_CACHE_BUILDS        "ins_last_cache_builds"
#define TSDB_INS_TABLE_LAST_CACHE_BUILD_DETAILS "ins_last_cache_build_details"
#define TSDB_INS_TABLE_GRANTS_FULL         "ins_grants_full"
#define TSDB_INS_TABLE_GRANTS_LOGS         "ins_grants_logs"
#define TSDB_INS_TABLE_MACHINES            "ins_machines"
#define TSDB_INS_TABLE_ENCRYPTIONS         "ins_encryptions"
#define TSDB_INS_TABLE_TSMAS               "ins_tsmas"
#define TSDB_INS_DISK_USAGE                "ins_disk_usage"
#define TSDB_INS_TABLE_LAST_CACHE_STATS    "ins_last_cache_stats"
#define TSDB_INS_TABLE_FILESETS            "ins_filesets"
#define TSDB_INS_TABLE_TRANSACTION_DETAILS "ins_transaction_details"
#define TSDB_INS_TABLE_SNAP_SEND_VNODES     "ins_snap_send_vnodes"
#define TSDB_INS_TABLE_SNAP_SEND_FILESETS   "ins_snap_send_filesets"
#define TSDB_INS_TABLE_MOUNTS              "ins_mounts"
#define TSDB_INS_TABLE_SCANS               "ins_scans"
#define TSDB_INS_TABLE_SCAN_DETAILS        "ins_scan_details"
#define TSDB_INS_TABLE_RSMAS               "ins_rsmas"
#define TSDB_INS_TABLE_RETENTIONS          "ins_retentions"
#define TSDB_INS_TABLE_RETENTION_DETAILS   "ins_retention_details"
#define TSDB_INS_TABLE_ENCRYPT_ALGORITHMS  "ins_encrypt_algorithms"
#define TSDB_INS_TABLE_ENCRYPT_STATUS      "ins_encrypt_status"
#define TSDB_INS_TABLE_ROLES               "ins_roles"
#define TSDB_INS_TABLE_ROLE_PRIVILEGES     "ins_role_privileges"
#define TSDB_INS_TABLE_ROLE_COL_PRIVILEGES "ins_role_column_privileges"
#define TSDB_INS_TABLE_VIRTUAL_TABLES_REFERENCING "ins_virtual_tables_referencing"
#define TSDB_INS_TABLE_VSTABLE_INHERITS "ins_vstable_inherits"
#define TSDB_INS_TABLE_EXT_SOURCES                "ins_ext_sources"  // federated query: external data sources
#define TSDB_INS_TABLE_SECURITY_POLICIES   "ins_security_policies"
#define TSDB_INS_TABLE_TRANSACTIONS        "ins_transactions"
#define TSDB_INS_TABLE_TRANSACTION_LOGS    "ins_transaction_logs"
#define TSDB_INS_TABLE_TRANSACTION_ORPHANS "ins_transaction_orphans"

#define TSDB_PERFORMANCE_SCHEMA_DB     "performance_schema"
#define TSDB_PERFS_TABLE_SMAS          "perf_smas"
#define TSDB_PERFS_TABLE_CONNECTIONS   "perf_connections"
#define TSDB_PERFS_TABLE_QUERIES       "perf_queries"
#define TSDB_PERFS_TABLE_CONSUMERS     "perf_consumers"
#define TSDB_PERFS_TABLE_OFFSETS       "perf_offsets"
#define TSDB_PERFS_TABLE_TRANS         "perf_trans"
#define TSDB_PERFS_TABLE_INSTANCES     "perf_instances"
#define TSDB_PERFS_TABLE_APPS          "perf_apps"
#define TSDB_PERFS_TABLE_WRITE_METRICS "perf_write_metrics"

#define TSDB_AUDIT_DB                "audit"
#define TSDB_AUDIT_STB_OPERATION     "operations"
#define TSDB_AUDIT_CTB_OPERATION     "t_operations_"
#define TSDB_AUDIT_CTB_OPERATION_LEN 13

typedef enum {
  PRIV_CAT_BASIC = 0,
  PRIV_CAT_PRIVILEGED = 1,
  PRIV_CAT_SECURITY = 2,
  PRIV_CAT_AUDIT = 3,
} ESysTblPrivCat;

// ins_virtual_child_columns.source_type describes the prefix of col_source.
typedef enum {
  VCTB_SOURCE_LOCAL = 0,
  VCTB_SOURCE_EXTERNAL = 1,
  VCTB_SOURCE_EXTERNAL_WITH_SCHEMA = 2,
} EVctbSourceType;

typedef struct SSysDbTableSchema {
  const char*   name;
  const int32_t type;
  const int32_t bytes;
  const bool    sysInfo;
} SSysDbTableSchema;

typedef struct SSysTableMeta {
  const char*              name;
  const SSysDbTableSchema* schema;
  const int32_t            colNum;
  const bool               sysInfo;
  const int8_t             privCat;  // ESysTblPrivCat
} SSysTableMeta;

void getInfosDbMeta(const SSysTableMeta** pInfosTableMeta, size_t* size);
void getPerfDbMeta(const SSysTableMeta** pPerfsTableMeta, size_t* size);
void getVisibleInfosTablesNum(bool sysInfo, size_t* size);
bool invisibleColumn(bool sysInfo, int8_t tableType, int8_t flags);

const SSysTableMeta* getSysTableMeta(const char* dbName, const char* tbName);
struct SSchema;
int32_t getXnodeControlColumns(const char* tbName, const struct SSchema** columns);

#ifdef __cplusplus
}
#endif

#endif  // TDENGINE_SYSTABLE_H
